//! `clearpipe format try`: read a file with its format file and show what comes out, without
//! writing anything.

use std::collections::BTreeMap;
use std::sync::Mutex;

use ir::format::FormatFile;
use operators::{BatchStep, Stepped};

use super::*;
use crate::cleaner::Cleaner;

/// The first rows of each kind of record, before and after cleaning.
#[derive(Debug)]
pub(super) struct Sampler {
    cleaner: Arc<Cleaner>,
    /// The name of each kind of record, and what its columns are called after cleaning.
    kinds: Vec<(String, Vec<String>)>,
    most: usize,
    found: Arc<Mutex<Vec<TrialRow>>>,
}

#[derive(Debug, Clone)]
pub struct TrialRow {
    pub record: String,
    /// Names with the text in the file, or the number for packed and binary fields.
    pub before: Vec<(String, String)>,
    /// What comes out, or why the row is refused.
    pub after: Result<Vec<(String, String)>, String>,
}

/// Rows to collect, for the reader of format files.
#[derive(Debug, Clone, Default)]
pub(super) struct Sampling {
    pub most: usize,
    pub found: Arc<Mutex<Vec<TrialRow>>>,
}

impl Sampling {
    pub fn step(&self, cleaner: &Arc<Cleaner>, version: &FormatFile) -> Arc<dyn BatchStep> {
        let columns = |i| version.read_columns(i).into_iter().map(|c| c.seen_as.into_iter().next().unwrap_or(c.name)).collect();
        let kinds = version.records.iter().enumerate().map(|(i, r)| (r.name.clone(), columns(i))).collect();
        Arc::new(Sampler { cleaner: cleaner.clone(), kinds, most: self.most, found: self.found.clone() })
    }
}

fn cells(b: &RecordBatch, row: usize) -> Vec<(String, String)> {
    b.schema().fields().iter().zip(b.columns()).map(|(f, c)| (f.name().clone(), format_cell(c, row))).collect()
}

impl BatchStep for Sampler {
    fn apply(&self, kind: usize, batch: RecordBatch) -> Result<Stepped> {
        let (record, names) = &self.kinds[kind];
        let mut found = self.found.lock().unwrap_or_else(|e| e.into_inner());
        let have = found.iter().filter(|r| r.record == *record).count();
        for i in 0..self.most.saturating_sub(have).min(batch.num_rows()) {
            let mut done = self.cleaner.apply(kind, batch.slice(i, 1))?;
            let after = match done.bad.pop() {
                Some((_, why)) => Err(why),
                None => Ok(cells(&done.valid, 0)),
            };
            let before = names.iter().cloned().zip(cells(&batch, i).into_iter().map(|c| c.1)).collect();
            found.push(TrialRow { record: record.clone(), before, after });
        }
        drop(found);
        self.cleaner.apply(kind, batch)
    }

    fn header(&self, file: &Path, names: &[String]) -> Result<()> {
        self.cleaner.header(file, names)
    }
}

#[derive(Debug, Clone)]
pub struct TrialColumn {
    pub name: String,
    pub empty: u64,
    pub least: String,
    pub most: String,
}

#[derive(Debug, Clone)]
pub struct TrialOutput {
    pub record: String,
    pub rows: u64,
    pub columns: Vec<TrialColumn>,
}

#[derive(Debug, Clone, Default)]
pub struct Trial {
    pub rows: u64,
    pub bad: u64,
    pub samples: Vec<TrialRow>,
    pub outputs: Vec<TrialOutput>,
    /// Each reason, with how many rows have it.
    pub reasons: Vec<(String, u64)>,
    /// The first bad rows: number and reason.
    pub bad_rows: Vec<(String, String)>,
    pub warnings: Vec<String>,
    /// What stops the file besides bad rows, such as a total that does not agree.
    pub problem: Option<String>,
}

/// How a trial is made.
#[derive(Debug, Clone)]
pub struct TrialOptions {
    pub samples: usize,
    pub bad_rows: usize,
    /// For a name without a date, `YYYY-MM-DD`.
    pub day: Option<String>,
}

/// Read `file` with the format file `format`, given as a path from the project's directory.
pub async fn try_format(root: &Path, defaults: &ir::ProjectDefaults, file: &Path, format: &str, how: &TrialOptions) -> Result<Trial> {
    // A JSON text is also one of TOML.
    let text = |s: &str| serde_json::Value::from(s).to_string();
    let day = how.day.as_ref().map_or(String::new(), |d| format!("[params]\nbiz_date = {{ type = \"date\", default = {} }}\n", text(d)));
    let md = format!(
        "~~~~toml pipeline\nid = \"format_try\"\n{day}~~~~\n\n\
         ~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = {}\nformat_file = {}\n~~~~\n\n\
         ~~~~toml node\nid = \"bad\"\ntype = \"sink.file\"\ninput = \"src.reject\"\nuri = \"unused.csv\"\n~~~~\n",
        text(&file.to_string_lossy()),
        text(format)
    );
    let ir = ir::compile_pipeline(&pipemd::parse_pipe_md(&md)?, defaults)?;
    let resolved = ir::resolve_params(root, &[], &ir.params, "dev", &HashMap::new(), None)?;
    let cfg = EngineConfig::default();
    let mut exec = Executor::new(&ir, &resolved, &cfg, true)?;
    let sampling = Sampling { most: how.samples, ..Sampling::default() };
    exec.sampling = Some(sampling.clone());
    // One thread, so that the first rows are the first in the file.
    exec.max_threads = 1;
    let stage = exec.stage("src")?;
    let StageKind::SourceFormat { uri, format, preflight, .. } = &stage.kind else { bail!("not a format file") };
    let ran = exec.run_format_source(stage, uri, format, preflight.as_ref()).await;

    let mut out = Trial { warnings: exec.out.warnings.clone(), ..Trial::default() };
    let secret: Vec<&str> = format.columns().filter(|c| c.pii).map(|c| c.name.as_str()).collect();
    let hide = |row: &mut Vec<(String, String)>| {
        for (_, v) in row.iter_mut().filter(|(n, _)| secret.contains(&n.as_str())) {
            *v = if v == "NULL" { v.clone() } else { "***".to_string() };
        }
    };
    out.samples = std::mem::take(&mut *sampling.found.lock().unwrap_or_else(|e| e.into_inner()));
    for s in &mut out.samples {
        hide(&mut s.before);
        if let Ok(a) = &mut s.after {
            hide(a);
        }
    }
    if let Err(e) = ran {
        if out.samples.is_empty() && !exec.ctx.table_exist("src_reject")? {
            return Err(e);
        }
        out.problem = Some(format!("{e:#}"));
    }
    if let Some(c) = exec.source_counts.get("src") {
        (out.rows, out.bad) = (c.raw_rows, c.reject_rows);
    }
    for o in &format.outputs {
        let table = if o.name.is_empty() { "src".to_string() } else { format!("src_{}", o.name) };
        if !exec.ctx.table_exist(table.as_str())? {
            continue;
        }
        let each: Vec<String> = o.schema.iter().map(|c| format!("count({0}), min({0}), max({0})", quote(&c.name))).collect();
        let got = exec.ctx.sql(&format!("SELECT count(*), {} FROM {}", each.join(", "), quote(&table))).await?.collect().await?;
        let Some(b) = got.iter().find(|b| b.num_rows() > 0) else { continue };
        let cell = |i: usize| format_cell(b.column(i), 0);
        let rows: u64 = cell(0).parse().unwrap_or(0);
        let columns = o.schema.iter().enumerate().map(|(i, c)| {
            let show = |v: String| if c.pii && v != "NULL" { "***".to_string() } else { v };
            TrialColumn {
                name: c.name.clone(),
                empty: rows - cell(1 + i * 3).parse::<u64>().unwrap_or(0),
                least: show(cell(2 + i * 3)),
                most: show(cell(3 + i * 3)),
            }
        });
        out.outputs.push(TrialOutput { record: o.name.clone(), rows, columns: columns.collect() });
    }
    if let Some(bad) = exec.tables.get("src_reject") {
        let mut reasons: BTreeMap<String, u64> = BTreeMap::new();
        for b in bad.read()? {
            let b = b?;
            let text = |name: &str, i: usize| b.column_by_name(name).map(|c| format_cell(c, i)).unwrap_or_default();
            for i in 0..b.num_rows() {
                let why = text("_reject_reason", i);
                if out.bad_rows.len() < how.bad_rows {
                    out.bad_rows.push((text("_source_row", i), why.clone()));
                }
                *reasons.entry(why).or_default() += 1;
            }
        }
        out.reasons = reasons.into_iter().collect();
        out.reasons.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
    }
    Ok(out)
}
