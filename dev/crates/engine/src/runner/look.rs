//! All rows of a node, a dataset or an output file, and one `SELECT` over them, for the pages.
//!
//! [`answer`] runs in a program of its own. It writes the rows as Parquet files into the folder of the
//! session, and [`Status`] beside them says how far it is. [`page`] reads any rows of what is there
//! already, so the first rows can be seen while the rest is still coming.
//!
//! A source in a database is not read as a whole when the `SELECT` has a condition that the server
//! understands. The server may only leave out rows that do not meet the condition, never decide which
//! ones do: databases differ in capitals, blanks and time zones, so every condition is checked again here.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::Write;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};

use async_trait::async_trait;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::csv::WriterBuilder;
use datafusion::arrow::datatypes::{Date32Type, TimeUnit};
use datafusion::catalog::Session;
use datafusion::common::TableReference;
use datafusion::logical_expr::{BinaryExpr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::column::writer::ColumnCloseResult;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::parquet::file::writer::SerializedFileWriter;
use ir::{ColumnSpec, DbKind, ParamSource, ParamValue};
use serde::{Deserialize, Serialize};

use super::overview::needed_for;
use super::parquet::type_words;
use super::*;
use crate::query::{add_tables, covered_note, open_datasets, tables_named, Datasets, Table};
use crate::udf::{shape_and_mark, token_key};

/// Rows of one file; the first ones are smaller, so that there is something to see soon.
const ROWS_OF_A_PART: u64 = 1_000_000;
/// Values in one `IN`; Oracle takes no more than 1,000.
const LISTED: usize = 500;
/// How far an answer is, in its folder. Written again and again, which other machines may see late.
pub const STATUS: &str = "status.json";
/// In the project folder: rows that another machine reads for this one.
pub const SHARED: &str = ".clearpipe/looks";

/// What somebody looks at.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum What {
    /// A node of a pipeline, or one of its outputs.
    Step { file: PathBuf, target: String, params: HashMap<String, String> },
    Dataset { name: String },
    /// A file that a run wrote, known to the `SELECT` as `name`.
    Output { path: PathBuf, name: String, hidden: HashSet<String> },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Ask {
    pub what: What,
    pub env: String,
    pub personal: Personal,
    /// For the marks of covered values, the same in the whole session.
    pub key: String,
    /// Every row of `what` when left out.
    pub sql: Option<String>,
    /// The folder of the session.
    pub dir: PathBuf,
    /// Where the answer goes, a name in `dir`.
    pub to: String,
    pub memory_mb: usize,
    pub most_bytes: u64,
}

/// How far an answer is.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Status {
    /// Where the files with the rows are, in the folder of the session.
    folder: String,
    /// Rows of each file, in order.
    parts: Vec<u64>,
    pub done: bool,
    pub error: Option<String>,
    /// The error is about rows whose personal data was covered already, or about no rows at all.
    pub covered: bool,
    pub notes: Vec<String>,
    /// The node or output that is shown, and the others of the same node.
    pub shown: String,
    pub outputs: Vec<String>,
    /// When the rows were read, in seconds since 1970.
    pub read_at: i64,
    /// What is being computed, and rows read so far.
    pub step: String,
    pub read: u64,
}

impl Status {
    pub fn rows(&self) -> u64 {
        self.parts.iter().sum()
    }
}

/// The folder of a session. It is deleted when this is dropped, or by [`sweep`] after a crash.
#[derive(Debug)]
pub struct Folder(Temporary);

impl Folder {
    pub fn new() -> Result<Self> {
        Ok(Self(Temporary::new("clearpipe-look-").context("there is no place for the rows on this machine")?))
    }

    /// One that the other machines with this project can write to.
    pub fn shared(root: &Path) -> Result<Self> {
        let dir = root.join(SHARED);
        fs::create_dir_all(&dir)?;
        Ok(Self(Temporary::new_in(&dir, "look-").context("there is no place for the rows in the project folder")?))
    }

    pub fn path(&self) -> &Path {
        self.0.path()
    }

    /// Bytes on disk.
    pub fn size(&self) -> u64 {
        fn of(dir: &Path) -> u64 {
            let Ok(all) = fs::read_dir(dir) else { return 0 };
            all.flatten().map(|e| e.metadata().map_or(0, |m| if m.is_dir() { of(&e.path()) } else { m.len() })).sum()
        }
        of(self.path())
    }
}

/// Delete what a program that was killed left behind.
pub fn sweep() {
    sweep_temp_dirs();
}

pub fn status(dir: &Path, to: &str) -> Result<Option<Status>> {
    match fs::read(dir.join(to).join(STATUS)) {
        Ok(text) => Ok(Some(serde_json::from_slice(&text)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Some rows as text, `None` for a missing value.
#[derive(Debug, Default, Serialize)]
pub struct Page {
    /// Names and types.
    pub columns: Vec<(String, String)>,
    pub rows: Vec<Vec<Option<String>>>,
}

/// `count` rows after the first `from`, of those that are there already.
pub fn page(dir: &Path, s: &Status, from: u64, count: usize) -> Result<Page> {
    let mut out = Page::default();
    let mut skip = from;
    for (i, rows) in s.parts.iter().enumerate() {
        let last = i + 1 == s.parts.len();
        if skip >= *rows && !(last && out.columns.is_empty()) {
            skip -= rows;
            continue;
        }
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(part(&dir.join(&s.folder), i))?)?;
        out.columns = reader.schema().fields().iter().map(|f| (f.name().clone(), type_words(f.data_type()))).collect();
        let want = count - out.rows.len();
        for batch in reader.with_offset(skip as usize).with_limit(want).with_batch_size(want.clamp(1, MAX_BATCH_ROWS)).build()? {
            let batch = batch?;
            let cell = |c: &ArrayRef, r: usize| (!c.is_null(r)).then(|| format_cell(c, r));
            out.rows.extend((0..batch.num_rows()).map(|r| batch.columns().iter().map(|c| cell(c, r)).collect()));
        }
        skip = 0;
        if out.rows.len() >= count {
            break;
        }
    }
    Ok(out)
}

/// Every row of an answer as one CSV or Parquet file.
pub fn export(dir: &Path, s: &Status, parquet: bool, out: impl Write + Send) -> Result<()> {
    if !s.done || s.error.is_some() || s.parts.is_empty() {
        bail!("only an answer that is complete can be downloaded");
    }
    let files = (0..s.parts.len()).map(|i| File::open(part(&dir.join(&s.folder), i)).map_err(anyhow::Error::from));
    if !parquet {
        let mut csv = WriterBuilder::new().with_header(true).build(out);
        for f in files {
            let reader = ParquetRecordBatchReaderBuilder::try_new(f?)?;
            csv.write(&RecordBatch::new_empty(reader.schema().clone()))?;
            for batch in reader.build()? {
                csv.write(&batch?)?;
            }
        }
        return Ok(());
    }
    // The pieces are taken over as they are, so it needs hardly any memory.
    let mut out = Some(out);
    let mut all = None;
    for f in files {
        let f = f?;
        let reader = SerializedFileReader::new(f.try_clone()?)?;
        let meta = reader.metadata();
        if let Some(out) = out.take() {
            let props = WriterProperties::builder().set_key_value_metadata(meta.file_metadata().key_value_metadata().cloned()).build();
            all = Some(SerializedFileWriter::new(out, meta.file_metadata().schema_descr().root_schema_ptr(), Arc::new(props))?);
        }
        let to = all.as_mut().context("no file")?;
        for g in meta.row_groups() {
            let mut group = to.next_row_group()?;
            for c in g.columns() {
                let close = ColumnCloseResult { bytes_written: c.compressed_size() as u64, rows_written: g.num_rows() as u64, metadata: c.clone(), bloom_filter: None, column_index: None, offset_index: None };
                group.append_column(&f, close)?;
            }
            group.close()?;
        }
    }
    all.context("no file")?.close()?;
    Ok(())
}

fn part(folder: &Path, i: usize) -> PathBuf {
    folder.join(format!("{i:06}.parquet"))
}

/// Tells the page how far the work is.
struct Teller {
    file: PathBuf,
    now: Mutex<Status>,
    progress: Arc<Progress>,
}

impl Teller {
    fn change(&self, f: impl FnOnce(&mut Status)) {
        f(&mut self.now.lock().unwrap_or_else(|e| e.into_inner()));
    }

    fn tell(&self) -> Result<()> {
        // Held until the file is there, so that an older one cannot come later.
        let mut now = self.now.lock().unwrap_or_else(|e| e.into_inner());
        let p = self.progress.snapshot();
        (now.step, now.read) = (p.stage, p.rows);
        let new = self.file.with_extension("new");
        fs::write(&new, serde_json::to_vec(&*now)?)?;
        // On Windows it cannot be replaced in the moment in which the page reads it.
        for _ in 0..20 {
            if fs::rename(&new, &self.file).is_ok() {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        fs::rename(&new, &self.file).context("cannot write how far the work is")
    }
}

/// Compute what is asked for. What went wrong is in the [`Status`].
pub async fn answer(root: &Path, defaults: &ir::ProjectDefaults, ask: &Ask) -> Result<()> {
    let folder = ask.dir.join(&ask.to);
    fs::create_dir_all(&folder)?;
    let now = Status { folder: ask.to.clone(), read_at: chrono::Utc::now().timestamp(), ..Status::default() };
    let teller = Arc::new(Teller { file: folder.join(STATUS), now: Mutex::new(now), progress: Arc::default() });
    teller.tell()?;
    let often = {
        let t = teller.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(400)).await;
                let _ = t.tell();
            }
        })
    };
    let done = Box::pin(Work { root, defaults, ask, teller: teller.clone(), used: Arc::default() }.answer()).await;
    often.abort();
    let _ = often.await;
    teller.change(|s| {
        s.done = true;
        s.error = done.err().map(|e| words(&e));
    });
    teller.tell()
}

/// The error with its causes; some of DataFusion hold the text of their cause already.
fn words(e: &anyhow::Error) -> String {
    let mut all = String::new();
    for cause in e.chain().map(|c| c.to_string()) {
        if !all.contains(&cause) {
            all += if all.is_empty() { "" } else { ": " };
            all += &cause;
        }
    }
    all
}

struct Work<'a> {
    root: &'a Path,
    defaults: &'a ir::ProjectDefaults,
    ask: &'a Ask,
    teller: Arc<Teller>,
    /// Bytes written so far.
    used: Arc<AtomicU64>,
}

/// A pipeline, ready to be computed.
struct Ready {
    ir: Arc<PipelineIR>,
    resolved: Arc<ResolvedParams>,
    cfg: EngineConfig,
}

/// What is known of rows that were computed before.
#[derive(Serialize, Deserialize)]
struct Kept {
    parts: Vec<u64>,
    notes: Vec<String>,
    read_at: i64,
}

impl Work<'_> {
    async fn answer(&self) -> Result<()> {
        let ready = match &self.ask.what {
            What::Step { file, params, .. } => Some(self.ready(file, params)?),
            _ => None,
        };
        let sql = match (&self.ask.what, &self.ask.sql) {
            (_, Some(sql)) => sql.clone(),
            (What::Step { target, .. }, None) => return self.whole(ready.as_ref().context("no pipeline")?, target).await,
            (What::Dataset { name }, None) => format!("SELECT * FROM {name}"),
            (What::Output { name, .. }, None) => format!("SELECT * FROM {}", crate::relational::quote(name)),
        };
        self.select(ready.as_ref(), &sql).await
    }

    fn ready(&self, file: &Path, params: &HashMap<String, String>) -> Result<Ready> {
        let ir = ir::compile_pipeline(&pipemd::parse_pipe_md(&fs::read_to_string(file)?)?, self.defaults)?;
        let resolved = ir::resolve_params(self.root, &ir.param_sets, &ir.params, &self.ask.env, params, None)?;
        let resolved = with_remembered(&ir, resolved)?;
        let ir = ir.with_formats(&param_texts(&resolved))?.into_owned();
        let cfg = EngineConfig { personal: self.ask.personal, memory_limit_mb: self.ask.memory_mb, progress: self.teller.progress.clone(), ..EngineConfig::default() };
        Ok(Ready { ir: Arc::new(ir), resolved: Arc::new(resolved), cfg })
    }

    /// Every row of a node.
    async fn whole(&self, ready: &Ready, target: &str) -> Result<()> {
        self.covered(false);
        let kept = self.kept(target);
        let shown = match (&kept, self.from_database(ready, target)?) {
            (Some(_), _) => target.to_string(),
            (None, Some(source)) => {
                // Rows can be seen while the others are read.
                let table = source.open(self, ready).await?;
                let mut out = self.writer(&folder_of(target), true)?;
                out.start(&table.schema)?;
                let mut rows = table.read((0..table.schema.fields().len()).collect(), Vec::new());
                while let Some(b) = rows.next().await {
                    out.push(&b?)?;
                }
                self.keep(target, out.finish()?, table.notes())?;
                target.to_string()
            }
            (None, None) => self.compute(ready, &[target.to_string()], true).await?.pop().context("nothing was computed")?,
        };
        let kept = self.kept(&shown).with_context(|| format!("the rows of '{shown}' are gone"))?;
        let mut outputs = ready.ir.named_outputs(&shown);
        let rejects = format!("{}.reject", shown.split('.').next().unwrap_or_default());
        if !outputs.contains(&rejects) && self.kept(&rejects).is_some() {
            if outputs.is_empty() {
                outputs.push(shown.split('.').next().unwrap_or_default().to_string());
            }
            outputs.push(rejects);
        }
        self.teller.change(|s| {
            (s.folder, s.parts, s.read_at) = (folder_of(&shown), kept.parts, kept.read_at);
            (s.notes, s.shown) = (kept.notes, shown);
            s.outputs = if outputs.len() > 1 { outputs } else { Vec::new() };
        });
        Ok(())
    }

    fn covered(&self, yes: bool) {
        self.teller.change(|s| s.covered = yes);
    }

    fn kept(&self, table: &str) -> Option<Kept> {
        serde_json::from_slice(&fs::read(self.ask.dir.join(folder_of(table)).join("kept.json")).ok()?).ok()
    }

    /// From now on these rows are used in place of computing them again.
    fn keep(&self, table: &str, parts: Vec<u64>, notes: Vec<String>) -> Result<()> {
        let kept = Kept { parts, notes, read_at: chrono::Utc::now().timestamp() };
        Ok(fs::write(self.ask.dir.join(folder_of(table)).join("kept.json"), serde_json::to_vec(&kept)?)?)
    }

    /// `seen`: the page may show the rows while they come.
    fn writer(&self, folder: &str, seen: bool) -> Result<Parts> {
        let path = self.ask.dir.join(folder);
        // What a program that was stopped left here.
        if folder != self.ask.to && path.exists() {
            fs::remove_dir_all(&path)?;
        }
        fs::create_dir_all(&path)?;
        if seen {
            self.teller.change(|s| (s.folder, s.parts) = (folder.to_string(), Vec::new()));
        }
        let most = self.ask.most_bytes;
        let used = self.used.clone();
        Ok(Parts { path, teller: seen.then(|| self.teller.clone()), open: None, parts: Vec::new(), now: 0, all: 0, used, most, as_text: Vec::new(), schema: None })
    }

    /// Compute nodes, each only once, and keep their rows. Gives the names of what was kept.
    /// `seen`: the page shows the rows of the first.
    async fn compute(&self, ready: &Ready, targets: &[String], seen: bool) -> Result<Vec<String>> {
        let ir = &*ready.ir;
        let mut exec = Executor::new(ir, &ready.resolved, &ready.cfg, true)?;
        let mut needed: HashSet<&str> = HashSet::new();
        for t in targets {
            let root = root_of(ir.actual_ref(t));
            let kind = &ir.stages.get(root).with_context(|| format!("there is no node '{t}'"))?.kind;
            if kind.is_sink() || matches!(kind, StageKind::ExecDb { .. }) {
                bail!("'{t}' gives no rows to look at; look at the node before it");
            }
            exec.keep_stage_of(root)?;
            needed.extend(needed_for(ir, root));
        }
        for id in &needed {
            changes_nothing(ir, id)?;
        }
        let order: Vec<&String> = ir.topo_order.iter().filter(|s| needed.contains(s.as_str())).collect();
        for (n, id) in order.iter().enumerate() {
            ready.cfg.progress.enter(id, n + 1, order.len())?;
            let stage = exec.stage(id)?;
            Box::pin(exec.run_stage(stage)).await.with_context(|| format!("stage '{id}'"))?;
            exec.check_inputs(id).await?;
            exec.release_inputs(stage);
        }
        let mut names = Vec::new();
        for t in targets {
            let mut actual = ir.actual_ref(t).to_string();
            let mut shown = t.clone();
            if !exec.ctx.table_exist(normalize_table_ref(&actual).as_str())? {
                actual = exec.fullest_output(&actual).await?.with_context(|| format!("'{t}' has no rows to look at"))?;
                shown = actual.clone();
            }
            self.take(&exec, &actual, &shown, seen).await?;
            // Computed anyway, and the first thing somebody wants to see next.
            let root = root_of(&actual);
            let rejects = format!("{root}.reject");
            let table = normalize_table_ref(&rejects);
            if actual != rejects && !ir.stages.contains_key(&table) && exec.ctx.table_exist(table.as_str())? && exec.table_rows(&table).await? > 0 {
                self.take(&exec, &rejects, &rejects, false).await?;
            }
            names.push(shown);
        }
        Ok(names)
    }

    async fn take(&self, exec: &Executor<'_>, actual: &str, shown: &str, seen: bool) -> Result<()> {
        if self.kept(shown).is_some() {
            return Ok(());
        }
        let cover = Cover::new(self.ask, exec.pii.columns_for(actual))?;
        let mut input = exec.open(actual).await?;
        let mut out = self.writer(&folder_of(shown), seen)?;
        let schema = cover.schema(&input.schema());
        out.start(&schema)?;
        while let Some(b) = input.next().await? {
            out.push(&cover.batch(&b)?)?;
        }
        let covered: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).filter(|n| cover.columns.contains(*n)).collect();
        let notes = if covered.is_empty() { Vec::new() } else { vec![covered_note(shown, covered, self.ask.personal, &self.ask.env)] };
        self.keep(shown, out.finish()?, notes)
    }

    /// The settings of `target` when it is a source in a database.
    fn from_database(&self, ready: &Ready, target: &str) -> Result<Option<Source>> {
        let id = ready.ir.actual_ref(target);
        let Some(StageKind::SourceDb { connection, table, sql, schema, .. }) = ready.ir.stages.get(id).map(|s| &s.kind) else { return Ok(None) };
        changes_nothing(&ready.ir, id)?;
        for needed in needed_for(&ready.ir, id) {
            changes_nothing(&ready.ir, needed)?;
        }
        Ok(Some(Source { shown: target.to_string(), id: id.to_string(), connection: connection.clone(), table: table.clone(), sql: sql.clone(), declared: schema.clone() }))
    }

    async fn select(&self, ready: Option<&Ready>, sql: &str) -> Result<()> {
        let config = SessionConfig::new()
            .set_bool("datafusion.execution.parquet.schema_force_view_types", false)
            .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false);
        let pool = datafusion::execution::memory_pool::FairSpillPool::new(self.ask.memory_mb << 20);
        // What does not fit in memory goes to the folder of the session, which is deleted in any case.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(pool))
            .with_temp_file_path(self.ask.dir.join("spill"))
            .with_max_temp_directory_size(self.ask.most_bytes)
            .build()?;
        let ctx = crate::joins::context(config, Arc::new(runtime));
        register_builtin_udfs(&ctx);
        crate::udf::tokens_for(&ctx, &self.ask.env);
        let mut notes = Vec::new();
        let mut from_databases = Vec::new();
        self.covered(true);
        let (mut dotted, mut datasets, mut nodes): (Vec<Table>, Vec<String>, Vec<(String, bool)>) = Default::default();
        for name in tables_named(&ctx, sql, self.ask.personal)? {
            let is_node = ready.is_some_and(|r| r.ir.stages.contains_key(root_of(r.ir.actual_ref(&name.text))));
            match (&self.ask.what, ready) {
                (_, Some(r)) if is_node => {
                    if self.kept(&name.text).is_none() {
                        if let Some(source) = self.from_database(r, &name.text)? {
                            self.covered(false);
                            let table = Arc::new(source.open(self, r).await?);
                            self.covered(true);
                            from_databases.push(table.clone());
                            match name.dotted {
                                true => dotted.push((name.text, table)),
                                false => drop(ctx.register_table(TableReference::bare(name.text), table)?),
                            }
                            continue;
                        }
                    }
                    nodes.push((name.text, name.dotted));
                }
                (What::Output { path, name: own, hidden }, _) if !name.dotted && name.text == *own => {
                    let table = self.output(&ctx, path, hidden).await?;
                    ctx.register_table(TableReference::bare(own.as_str()), table)?;
                    if self.ask.sql.is_some() && path.to_string_lossy().to_ascii_lowercase().contains(".csv") {
                        notes.push(format!("{own}: every column of a CSV file is text; to add up or compare numbers, convert them, for example with amount::decimal(18, 2)"));
                    }
                }
                _ if name.dotted => datasets.push(name.text),
                _ if ctx.table_exist(name.text.as_str())? => {}
                (_, Some(r)) => {
                    let mut known: Vec<&str> = r.ir.topo_order.iter().filter(|s| r.ir.stages.get(*s).is_some_and(|s| !s.kind.is_sink())).map(String::as_str).collect();
                    known.sort();
                    bail!("there is no table '{}'; the nodes of this pipeline are: {}. A dataset is written as prefix.name", name.text, known.join(", "))
                }
                _ => bail!("there is no table '{}'; a dataset is written as prefix.name, such as risk.customer", name.text),
            }
        }
        if let Some(r) = ready {
            let missing: Vec<String> = nodes.iter().map(|(n, _)| n.clone()).filter(|n| self.kept(n).is_none()).collect();
            for t in &missing {
                let actual = r.ir.actual_ref(t);
                let outputs = r.ir.named_outputs(actual);
                if !outputs.is_empty() && !actual.contains('.') {
                    bail!("'{t}' has several outputs; choose one of: {}", outputs.join(", "));
                }
            }
            if !missing.is_empty() {
                self.covered(false);
                self.compute(r, &missing, false).await?;
                self.covered(true);
            }
        }
        for (name, is_dotted) in nodes {
            let kept = self.kept(&name).with_context(|| format!("the rows of '{name}' are gone"))?;
            self.teller.change(|s| s.read_at = s.read_at.min(kept.read_at));
            notes.extend(kept.notes);
            let folder = self.ask.dir.join(folder_of(&name));
            let files: Vec<String> = (0..kept.parts.len()).map(|i| part(&folder, i).to_string_lossy().into_owned()).collect();
            let table = ctx.read_parquet(files, ParquetReadOptions::default()).await?.into_view();
            match is_dotted {
                true => dotted.push((name, table)),
                false => drop(ctx.register_table(TableReference::bare(name), table)?),
            }
        }
        let from = Datasets { root: self.root, defaults: self.defaults, env: &self.ask.env, personal: self.ask.personal };
        let (tables, more) = open_datasets(&from, &datasets, sql, &self.ask.key)?;
        notes.extend(more);
        dotted.extend(tables);
        add_tables(&ctx, dotted)?;

        let only_read = datafusion::execution::context::SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
        let mut rows = ctx.sql_with_options(sql, only_read).await?;
        if !mixes_rows(rows.logical_plan()) {
            // One reader, so that the rows come in the order in which they are kept.
            let (mut state, plan) = rows.into_parts();
            state.config_mut().options_mut().execution.target_partitions = 1;
            rows = DataFrame::new(state, plan);
        }
        let mut out = self.writer(&self.ask.to, true)?;
        self.covered(from_databases.is_empty());
        let mut stream = rows.execute_stream().await?;
        out.start(&stream.schema())?;
        self.teller.change(|s| s.notes = notes.clone());
        while let Some(b) = stream.next().await {
            out.push(&b?)?;
        }
        out.finish()?;
        for t in from_databases {
            notes.extend(t.notes());
        }
        self.teller.change(|s| s.notes = notes);
        Ok(())
    }

    async fn output(&self, ctx: &SessionContext, path: &Path, hidden: &HashSet<String>) -> Result<Arc<dyn TableProvider>> {
        let text = path.to_str().context("non-UTF8 output path")?;
        let name = text.to_ascii_lowercase();
        let as_text = datafusion::prelude::CsvReadOptions::new().has_header(true).schema_infer_max_records(0);
        let df = if name.ends_with(".csv.gz") {
            let packed = datafusion::datasource::file_format::file_compression_type::FileCompressionType::GZIP;
            ctx.read_csv(text, as_text.file_extension(".gz").file_compression_type(packed)).await?
        } else if name.ends_with(".csv") {
            ctx.read_csv(text, as_text).await?
        } else {
            ctx.read_parquet(text, ParquetReadOptions::default()).await?
        };
        let schema = df.schema().as_arrow().clone();
        if let Some(missing) = hidden.iter().find(|h| schema.field_with_name(h).is_err()) {
            // The file has other names than the pipeline, so nothing says which column it is.
            bail!("the file has no column '{missing}', which holds personal data; look at the node instead");
        }
        let hide = crate::udf::shape_udf(&self.ask.key);
        let columns = schema.fields().iter().map(|f| {
            let c = datafusion::prelude::ident(f.name());
            match hidden.contains(f.name()) {
                true => hide.call(vec![datafusion::prelude::cast(c, DataType::Utf8)]).alias(f.name()),
                false => c,
            }
        });
        Ok(df.select(columns.collect::<Vec<_>>())?.into_view())
    }
}

fn root_of(reference: &str) -> &str {
    reference.split('.').next().unwrap_or(reference)
}

/// The name of a node can hold characters that a file cannot, or differ from another only in capitals.
fn folder_of(table: &str) -> String {
    format!("t-{}", hex::encode(table))
}

/// Reading everything takes long, and statements before it would lock what they change all that time.
fn changes_nothing(ir: &PipelineIR, id: &str) -> Result<()> {
    let what = match ir.stages.get(id).map(|s| &s.kind) {
        Some(StageKind::SourceDb { pre_sql, .. }) if !pre_sql.is_empty() => "pre_sql",
        Some(StageKind::ExecDb { .. }) => "exec.db",
        Some(StageKind::SinkDb { .. }) => "sink.db",
        _ => return Ok(()),
    };
    bail!("'{id}' first changes something in a database ({what}), so all rows cannot be shown; Peek still works, because it undoes the change at once")
}

/// Whether the rows come in an order of their own anyway, or none.
fn mixes_rows(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Aggregate(_) | LogicalPlan::Join(_) | LogicalPlan::Sort(_) | LogicalPlan::Window(_) | LogicalPlan::Distinct(_))
        || plan.inputs().iter().any(|p| mixes_rows(p))
}

/// Covers personal data as the page of datasets does.
#[derive(Debug, Clone)]
struct Cover {
    columns: HashSet<String>,
    shape: bool,
    key: String,
}

impl Cover {
    fn new(ask: &Ask, columns: HashSet<String>) -> Result<Self> {
        let shape = ask.personal == Personal::Shape;
        let columns = if ask.personal == Personal::Plain { HashSet::new() } else { columns };
        let key = match shape || columns.is_empty() {
            true => ask.key.clone(),
            false => token_key(&ask.env).map_err(anyhow::Error::msg)?,
        };
        Ok(Self { columns, shape, key })
    }

    fn schema(&self, s: &SchemaRef) -> SchemaRef {
        let field = |f: &Arc<Field>| match self.columns.contains(f.name()) {
            true => Arc::new(Field::new(f.name(), DataType::Utf8, true)),
            false => f.clone(),
        };
        Arc::new(Schema::new(s.fields().iter().map(field).collect::<Vec<_>>()))
    }

    fn batch(&self, b: &RecordBatch) -> Result<RecordBatch> {
        if self.columns.is_empty() {
            return Ok(b.clone());
        }
        let schema = self.schema(&b.schema());
        let mut columns = Vec::with_capacity(b.num_columns());
        for (f, c) in schema.fields().iter().zip(b.columns()) {
            if !self.columns.contains(f.name()) {
                columns.push(c.clone());
                continue;
            }
            let text = cast(c, &DataType::Utf8)?;
            let cover = |v: &str| if self.shape { shape_and_mark(v, &self.key) } else { operators::tokenize_pii_value(v, &self.key) };
            columns.push(Arc::new(text.as_string::<i32>().iter().map(|v| v.map(cover)).collect::<StringArray>()) as ArrayRef);
        }
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

/// Writes rows into files that can be read as soon as each is complete.
struct Parts {
    path: PathBuf,
    teller: Option<Arc<Teller>>,
    open: Option<ArrowWriter<File>>,
    parts: Vec<u64>,
    /// Rows in the file that is open, and in all files.
    now: u64,
    all: u64,
    used: Arc<AtomicU64>,
    most: u64,
    /// Columns that Parquet cannot hold as they are.
    as_text: Vec<bool>,
    schema: Option<SchemaRef>,
}

impl Parts {
    fn start(&mut self, schema: &SchemaRef) -> Result<()> {
        let held = |t: &DataType| {
            t.is_integer() || t.is_floating() || matches!(t, DataType::Boolean | DataType::Decimal128(..) | DataType::Date32 | DataType::Timestamp(..) | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
        };
        self.as_text = schema.fields().iter().map(|f| !held(f.data_type())).collect();
        let fields = schema.fields().iter().zip(&self.as_text).map(|(f, text)| Field::new(f.name(), if *text { DataType::Utf8 } else { f.data_type().clone() }, true));
        self.schema = Some(Arc::new(Schema::new(fields.collect::<Vec<_>>())));
        // Also without rows there are columns to show.
        self.begin()
    }

    fn begin(&mut self) -> Result<()> {
        let schema = self.schema.clone().context("the columns are not known yet")?;
        let props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::default())).set_max_row_group_row_count(Some(128 * 1024)).build();
        self.open = Some(ArrowWriter::try_new(File::create(part(&self.path, self.parts.len()))?, schema, Some(props))?);
        Ok(())
    }

    fn push(&mut self, b: &RecordBatch) -> Result<()> {
        if b.num_rows() == 0 {
            return Ok(());
        }
        if self.open.is_none() {
            self.begin()?;
        }
        let schema = self.schema.clone().context("the columns are not known yet")?;
        let columns = b.columns().iter().zip(schema.fields()).map(|(c, f)| Ok(if c.data_type() == f.data_type() { c.clone() } else { cast(c, f.data_type())? }));
        let b = RecordBatch::try_new(schema.clone(), columns.collect::<Result<Vec<_>>>()?)?;
        let w = self.open.as_mut().context("no file is open")?;
        w.write(&b)?;
        let rows = b.num_rows() as u64;
        self.now += rows;
        self.all += rows;
        if self.used.load(Ordering::Relaxed) + w.bytes_written() as u64 > self.most {
            let gb = self.most as f64 / (1u64 << 30) as f64;
            bail!("TOO_MANY_ROWS: this needs more than the {gb:.1} GB that are left for looking at data; add a WHERE, or name only the columns that you need")
        }
        // Twice as many are there after each file, until they are large.
        if self.now >= self.all.div_ceil(2).min(ROWS_OF_A_PART) {
            self.close()?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        let Some(w) = self.open.take() else { return Ok(()) };
        w.into_inner()?;
        self.used.fetch_add(fs::metadata(part(&self.path, self.parts.len()))?.len(), Ordering::Relaxed);
        self.parts.push(std::mem::take(&mut self.now));
        if let Some(t) = &self.teller {
            t.change(|s| s.parts = self.parts.clone());
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Vec<u64>> {
        self.close()?;
        Ok(self.parts)
    }
}

/// A `source.db` that nobody has read yet.
struct Source {
    shown: String,
    id: String,
    connection: String,
    table: Option<String>,
    sql: Option<String>,
    declared: Vec<ColumnSpec>,
}

/// It as a table that asks the server only for what a query needs.
#[derive(Debug)]
struct DbTable {
    from: Arc<FromDatabase>,
    schema: SchemaRef,
    /// Columns that the server compares like us.
    alike: HashSet<String>,
    covered: Option<String>,
}

struct FromDatabase {
    shown: String,
    ir: Arc<PipelineIR>,
    resolved: Arc<ResolvedParams>,
    connection: String,
    kind: DbKind,
    table: Option<String>,
    sql: Option<String>,
    declared: Vec<ColumnSpec>,
    cover: Cover,
    progress: Arc<Progress>,
    /// Conditions that are only checked here, by the last word of the planner.
    ours: Mutex<BTreeSet<String>>,
    refused: AtomicBool,
    /// The server takes conditions around the SQL of the source.
    wraps: AtomicBool,
}

impl std::fmt::Debug for FromDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} from connection {}", self.shown, self.connection)
    }
}

/// Says that nobody wants more rows.
#[derive(Debug)]
struct Enough;

impl std::fmt::Display for Enough {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("enough rows were read")
    }
}

impl std::error::Error for Enough {}

impl Source {
    async fn open(self, session: &Work<'_>, ready: &Ready) -> Result<DbTable> {
        let kind = connection(&ready.resolved, &self.connection)?.kind;
        let pii = dataset::lineage(&ready.ir, &ready.resolved).columns_for(&self.id);
        let from = FromDatabase {
            shown: self.shown,
            ir: ready.ir.clone(),
            resolved: ready.resolved.clone(),
            connection: self.connection,
            kind,
            table: self.table,
            sql: self.sql,
            declared: self.declared,
            cover: Cover::new(session.ask, pii)?,
            progress: ready.cfg.progress.clone(),
            ours: Mutex::default(),
            refused: AtomicBool::new(false),
            wraps: AtomicBool::new(true),
        };
        from.progress.enter(&self.id, 1, 1)?;
        let schema = match from.columns(true, &from.declared).await {
            Ok(s) => s,
            // Such as a WITH in SQL Server. What is wrong with the SQL itself comes again.
            Err(_) => {
                let s = from.columns(false, &from.declared).await?;
                from.wraps.store(false, Ordering::Relaxed);
                s
            }
        };
        let mut alike = HashSet::new();
        if from.wraps.load(Ordering::Relaxed) {
            // As the server has them, not as the source declares them.
            if let Ok(own) = from.columns(true, &[]).await {
                let number = |t: &DataType| matches!(t, DataType::Int64 | DataType::Decimal128(..));
                let same = |f: &&Arc<Field>| own.field_with_name(f.name()).is_ok_and(|o| o.data_type() == f.data_type() || number(o.data_type()) && number(f.data_type()));
                alike = schema.fields().iter().filter(same).map(|f| f.name().clone()).collect();
            }
            let mut db = open_database(&from.ir, &from.resolved, &from.connection).await?;
            for c in db.text_in_name_only(&from.query(true, None, &[])?).await? {
                alike.remove(&c);
            }
        }
        alike.retain(|c| !from.cover.columns.contains(c));
        let schema = from.cover.schema(&schema);
        let covered: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).filter(|n| from.cover.columns.contains(*n)).collect();
        let covered = (!covered.is_empty()).then(|| covered_note(&from.shown, covered, session.ask.personal, &session.ask.env));
        Ok(DbTable { from: Arc::new(from), schema, alike, covered })
    }
}

/// A condition as SQL, with a [`mark`] where each value goes.
#[derive(Debug, Clone)]
struct Condition {
    sql: String,
    values: Vec<(FieldType, String)>,
}

/// Not something that the name of a column can hold, such as `$1`.
fn mark(n: usize) -> String {
    format!("\u{1}{n}\u{1}")
}

impl Condition {
    fn with(mut self, op: &str, other: Self) -> Self {
        let sql = (0..other.values.len()).rev().fold(other.sql, |sql, n| sql.replace(&mark(n), &mark(n + self.values.len())));
        self.values.extend(other.values);
        Self { sql: format!("({} {op} {sql})", self.sql), values: self.values }
    }
}

impl FromDatabase {
    /// The statement of the source, or one around it that reads only some columns and rows.
    fn query(&self, around: bool, columns: Option<&[String]>, conditions: &[Condition]) -> Result<BoundSql> {
        if !around {
            return database_query(&self.connection, self.table.as_deref(), self.sql.as_deref(), &self.resolved);
        }
        let columns = columns.map_or("*".to_string(), |all| all.iter().map(|c| connectors::db::quoted_shown(self.kind, c)).collect::<Vec<_>>().join(", "));
        let mut params = self.resolved.params.clone();
        let mut all = Vec::new();
        for (i, c) in conditions.iter().enumerate() {
            let mut sql = c.sql.clone();
            for (n, (t, v)) in c.values.iter().enumerate() {
                let name = format!("clearpipe_{i}_{n}");
                sql = sql.replace(&mark(n), &format!("${name}"));
                params.insert(name, ParamValue { value: v.clone(), param_type: t.clone(), source: ParamSource::Runtime });
            }
            all.push(sql);
        }
        let only = if all.is_empty() { String::new() } else { format!(" WHERE {}", all.join(" AND ")) };
        let sql = match (&self.table, &self.sql) {
            (Some(t), _) => format!("{}{only}", select_all(self.kind, &expand_uri_template(t, &self.resolved)?).replacen("SELECT *", &format!("SELECT {columns}"), 1)),
            // The line break ends a trailing `--` comment.
            (None, Some(s)) => format!("SELECT {columns} FROM ({}\n) q{only}", s.trim().trim_end_matches(';')),
            (None, None) => bail!("source.db needs a table or sql"),
        };
        let resolved = ResolvedParams { params, ..(*self.resolved).clone() };
        connectors::db::statement(self.kind, &sql, &resolved)
    }

    /// The columns, without reading rows.
    async fn columns(&self, around: bool, declared: &[ColumnSpec]) -> Result<SchemaRef> {
        let nothing = [Condition { sql: "1 = 0".to_string(), values: Vec::new() }];
        let query = self.query(around, None, if around { &nothing } else { &[] })?;
        let mut db = open_database(&self.ir, &self.resolved, &self.connection).await?;
        let mut schema = None;
        let read = db
            .read_query(&query, declared, false, |b| {
                schema = Some(b.schema());
                Err(Enough.into())
            })
            .await;
        match (schema, read) {
            (Some(s), _) => Ok(s),
            (None, Err(e)) => Err(e),
            (None, Ok(())) => bail!("the database gave no columns"),
        }
    }

    /// Read on this thread until the end, or until nobody listens any more.
    async fn read(&self, columns: &[String], some: bool, conditions: &[Condition], to: &SyncSender<Result<RecordBatch>>) -> Result<()> {
        // Everything is read with the SQL as it stands, so that its ORDER BY counts.
        let mut around = self.wraps.load(Ordering::Relaxed) && (some || !conditions.is_empty());
        loop {
            // Of the columns that are read, the declared types; the others are not there.
            let declared: Vec<ColumnSpec> = self.declared.iter().filter(|d| !around || columns.contains(&d.name)).cloned().collect();
            let mut started = false;
            let query = self.query(around, Some(columns), conditions)?;
            let mut db = open_database(&self.ir, &self.resolved, &self.connection).await?;
            let read = db
                .read_query(&query, &declared, false, |b| {
                    if b.num_rows() == 0 {
                        return Ok(());
                    }
                    started = true;
                    self.progress.add_read(b.num_rows() as u64)?;
                    let at = columns.iter().map(|c| b.schema().index_of(c)).collect::<Result<Vec<_>, _>>()?;
                    to.send(self.cover.batch(&b.project(&at)?)).map_err(|_| Enough.into())
                })
                .await;
            match read {
                Err(e) if e.is::<Enough>() => return Ok(()),
                // Such as a condition on a CLOB, or a column that Oracle has in small letters. If it is
                // something else, it comes again.
                Err(_) if around && !started => {
                    self.refused.fetch_or(!conditions.is_empty(), Ordering::Relaxed);
                    around = false;
                }
                other => return other,
            }
        }
    }
}

impl DbTable {
    fn notes(&self) -> Vec<String> {
        let shown = &self.from.shown;
        let mut notes: Vec<String> = self.covered.iter().cloned().collect();
        let ours = self.from.ours.lock().unwrap_or_else(|e| e.into_inner());
        if self.from.refused.load(Ordering::Relaxed) {
            notes.push(format!("{shown}: the database does not take the condition, so all its rows were read and checked here"));
        } else if !ours.is_empty() {
            let ours: Vec<&str> = ours.iter().map(String::as_str).collect();
            notes.push(format!("{shown}: the database cannot check this for us, so more rows were read and checked here: {}", ours.join("; ")));
        }
        notes
    }

    /// The rows, read while somebody takes them.
    fn read(&self, projection: Vec<usize>, conditions: Vec<Condition>) -> SendableRecordBatchStream {
        // Without a column nobody can count the rows.
        let read: Vec<usize> = if projection.is_empty() { vec![0] } else { projection.clone() };
        let columns: Vec<String> = read.iter().map(|i| self.schema.field(*i).name().clone()).collect();
        let schema = Arc::new(self.schema.project(&projection).expect("columns of this table"));
        let (tx, rx) = sync_channel(4);
        let from = self.from.clone();
        let some = columns.len() < self.schema.fields().len();
        // The clients of the databases call back while they wait, so a full channel needs a thread of its own.
        std::thread::spawn(move || {
            let run = || -> Result<()> {
                tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(from.read(&columns, some, &conditions, &tx))
            };
            if let Err(e) = run() {
                let _ = tx.send(Err(e.context(format!("stage '{}'", from.shown))));
            }
        });
        type From = Receiver<Result<RecordBatch>>;
        let nothing = projection.is_empty();
        let rows = futures::stream::unfold(Some(rx), move |rx: Option<From>| async move {
            let rx = rx?;
            let (rx, next) = tokio::task::spawn_blocking(move || {
                let next = rx.recv();
                (rx, next)
            })
            .await
            .ok()?;
            let next = match next.ok()? {
                Ok(b) if nothing => b.project(&[]).map_err(DataFusionError::from),
                Ok(b) => Ok(b),
                Err(e) => Err(DataFusionError::Execution(words(&e))),
            };
            let go_on = next.is_ok().then_some(rx);
            Some((next, go_on))
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, Box::pin(rows)))
    }

    /// The condition for the server. It lets through every row that meets `e`, and perhaps others.
    fn condition(&self, e: &Expr) -> Option<Condition> {
        match e {
            // Both sides let through too much rather than too little, so together they do too.
            Expr::BinaryExpr(BinaryExpr { left, op: op @ (Operator::And | Operator::Or), right }) => {
                let both = self.condition(left)?.with(&op.to_string(), self.condition(right)?);
                (both.values.len() <= LISTED).then_some(both)
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let (c, op, v) = match (&**left, &**right) {
                    (Expr::Column(c), Expr::Literal(v, _)) => (c, *op, v),
                    (Expr::Literal(v, _), Expr::Column(c)) => (c, op.swap()?, v),
                    _ => return None,
                };
                self.compare(&c.name, op, v)
            }
            Expr::Between(b) if !b.negated => {
                let (Expr::Column(c), Expr::Literal(low, _), Expr::Literal(high, _)) = (&*b.expr, &*b.low, &*b.high) else { return None };
                Some(self.compare(&c.name, Operator::GtEq, low)?.with("AND", self.compare(&c.name, Operator::LtEq, high)?))
            }
            Expr::InList(l) if !l.negated && !l.list.is_empty() && l.list.len() <= LISTED => {
                let Expr::Column(c) = &*l.expr else { return None };
                let mut values = Vec::new();
                for v in &l.list {
                    let Expr::Literal(v, _) = v else { return None };
                    values.push(self.value(&c.name, v)?);
                }
                if matches!(values[0].0, FieldType::Timestamp) {
                    return None;
                }
                let marks: Vec<String> = (0..values.len()).map(mark).collect();
                let t = values[0].0.clone();
                Some(Condition { sql: self.is_one_of(&c.name, &t, &format!("IN ({})", marks.join(", "))), values })
            }
            // Not the other way round: some servers give NULL for a value that they cannot show.
            Expr::IsNotNull(c) => {
                let Expr::Column(c) = &**c else { return None };
                self.alike.contains(&c.name).then(|| Condition { sql: format!("{} IS NOT NULL", self.quoted(&c.name)), values: Vec::new() })
            }
            _ => None,
        }
    }

    fn quoted(&self, column: &str) -> String {
        connectors::db::quoted_shown(self.from.kind, column)
    }

    /// We read a CHAR without the blanks at its end, and some servers do not compare it like that.
    fn is_one_of(&self, column: &str, t: &FieldType, what: &str) -> String {
        let name = self.quoted(column);
        match self.from.kind {
            DbKind::Oracle if *t == FieldType::String => format!("RTRIM({name}) {what}"),
            // The wide blank is left out too.
            DbKind::Db2 if *t == FieldType::String => format!("({name} {what} OR RTRIM({name}) LIKE '%\u{3000}')"),
            _ => format!("{name} {what}"),
        }
    }

    fn compare(&self, column: &str, op: Operator, v: &ScalarValue) -> Option<Condition> {
        use Operator::{Eq, Gt, GtEq, Lt, LtEq};
        let (t, text) = self.value(column, v)?;
        let name = self.quoted(column);
        // Servers put texts in different orders.
        if t == FieldType::String && op != Eq || ![Eq, Lt, LtEq, Gt, GtEq].contains(&op) {
            return None;
        }
        if t != FieldType::Timestamp {
            // With "or equal", because a server may compare rounded values.
            let sql = match op {
                Eq => self.is_one_of(column, &t, &format!("= {}", mark(0))),
                Lt | LtEq => format!("{name} <= {}", mark(0)),
                _ => format!("{name} >= {}", mark(0)),
            };
            return Some(Condition { sql, values: vec![(t, text)] });
        }
        // A day more on each side: the server may have another time zone or round the time.
        let ScalarValue::TimestampMicrosecond(Some(at), None) = v else { return None };
        let moved = |days: i64| -> Option<(FieldType, String)> { Some((FieldType::Timestamp, moment(at.checked_add(days * 86_400_000_000)?)?)) };
        Some(match op {
            Lt | LtEq => Condition { sql: format!("{name} <= {}", mark(0)), values: vec![moved(1)?] },
            Gt | GtEq => Condition { sql: format!("{name} >= {}", mark(0)), values: vec![moved(-1)?] },
            _ => Condition { sql: format!("({name} >= {} AND {name} <= {})", mark(0), mark(1)), values: vec![moved(-1)?, moved(1)?] },
        })
    }

    /// The value as a parameter, when it has the type of the column.
    fn value(&self, column: &str, v: &ScalarValue) -> Option<(FieldType, String)> {
        if !self.alike.contains(column) {
            return None;
        }
        Some(match (self.schema.field_with_name(column).ok()?.data_type(), v) {
            (DataType::Utf8, ScalarValue::Utf8(Some(t)) | ScalarValue::LargeUtf8(Some(t)) | ScalarValue::Utf8View(Some(t))) if t.trim() == t && !t.is_empty() => (FieldType::String, t.clone()),
            (DataType::Int64, ScalarValue::Int64(Some(n))) => (FieldType::Int64, n.to_string()),
            (DataType::Decimal128(..), ScalarValue::Decimal128(Some(_), p, s)) => (FieldType::Decimal { precision: *p, scale: *s }, format_cell(&v.to_array().ok()?, 0)),
            (DataType::Date32, ScalarValue::Date32(Some(d))) => (FieldType::Date, day(Date32Type::to_naive_date_opt(*d)?)?),
            (DataType::Timestamp(TimeUnit::Microsecond, None), ScalarValue::TimestampMicrosecond(Some(at), None)) => (FieldType::Timestamp, moment(*at)?),
            _ => return None,
        })
    }
}

/// Only years that every server knows.
fn day(d: chrono::NaiveDate) -> Option<String> {
    use chrono::Datelike;
    (1800..9999).contains(&d.year()).then(|| d.format("%Y-%m-%d").to_string())
}

fn moment(at: i64) -> Option<String> {
    let t = chrono::DateTime::from_timestamp_micros(at)?.naive_utc();
    day(t.date())?;
    Some(t.format("%Y-%m-%d %H:%M:%S").to_string())
}

#[async_trait]
impl TableProvider for DbTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        let mut ours = BTreeSet::new();
        let answer = filters
            .iter()
            .map(|f| match self.condition(f) {
                Some(_) => TableProviderFilterPushDown::Inexact,
                None => {
                    ours.insert(f.human_display().to_string());
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect();
        *self.from.ours.lock().unwrap_or_else(|e| e.into_inner()) = ours;
        Ok(answer)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let projection = projection.map(<[usize]>::to_vec).unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let part = Rows {
            schema: Arc::new(self.schema.project(&projection)?),
            table: DbTable { from: self.from.clone(), schema: self.schema.clone(), alike: self.alike.clone(), covered: None },
            projection,
            conditions: filters.iter().filter_map(|f| self.condition(f)).collect(),
        };
        StreamingTable::try_new(part.schema.clone(), vec![Arc::new(part)])?.scan(state, None, &[], limit).await
    }
}

#[derive(Debug)]
struct Rows {
    schema: SchemaRef,
    table: DbTable,
    projection: Vec<usize>,
    conditions: Vec<Condition>,
}

impl PartitionStream for Rows {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        self.table.read(self.projection.clone(), self.conditions.clone())
    }
}
