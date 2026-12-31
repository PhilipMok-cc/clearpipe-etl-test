//! Doing a comparison for one day.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use chrono::NaiveDate;
use engine::{EngineConfig, Progress, StageStore};
use ir::{DbKind, PipelineIR, ProjectDefaults, ResolvedParams, StageKind};
use sha2::{Digest, Sha256};

use crate::def::{self, Def, SIDES};
use crate::keep::{Found, Kept, Kind};
use crate::parity::{self, compare_sides, parts_for, Ask, ParityReport, Reading, Rule, Side};

/// The project that a comparison works in.
#[derive(Clone, Copy)]
pub struct Place<'a> {
    /// Where the design files are.
    pub design: &'a Path,
    pub defaults: &'a ProjectDefaults,
    pub env: &'a str,
}

/// What each side may keep in memory before it goes to disk.
const MEMORY: usize = 256 << 20;
/// Parts for a side whose size nobody knows before it is read.
const UNKNOWN: usize = 64;

impl Place<'_> {
    pub fn kept(&self, id: &str) -> Result<Kept> {
        Ok(Kept::of(&ir::state_dir(self.design, self.env)?, id))
    }

    pub fn resolve(&self, ir: &PipelineIR, day: NaiveDate) -> Result<ResolvedParams> {
        let given = HashMap::from([("biz_date".to_string(), day.to_string())]);
        Ok(ir::resolve_params(self.design, &ir.param_sets, &ir.params, self.env, &given, None)?)
    }
}

struct Both {
    old: Side,
    new: Side,
    personal: HashSet<String>,
    empty_is_null: bool,
    warnings: Vec<String>,
}

async fn read(p: Place<'_>, def: &Def, day: NaiveDate, ask: &Ask<'_>, live: &Arc<Progress>, mem_mb: usize) -> Result<Both> {
    let ir = def.compile(p.defaults)?;
    let resolved = p.resolve(&ir, day)?;
    let cfg = EngineConfig { memory_limit_mb: mem_mb, progress: Arc::clone(live), ..EngineConfig::default() };
    let parts = SIDES.iter().map(|id| size_of(&ir, &resolved, id).map_or(UNKNOWN, parts_for)).max().unwrap_or(1);
    let store = StageStore::new(MEMORY)?;
    let mut personal: HashSet<String> = def.personal.iter().cloned().collect();
    let (mut warnings, mut sides) = (Vec::new(), Vec::new());
    for (id, name) in SIDES.iter().zip(["old", "new"]) {
        let mut side = Reading::new(name, ask, parts, &store);
        let done = Box::pin(engine::read_source(&ir, &resolved, &cfg, id, &mut |b| side.push(b))).await;
        let (said, own) = done.with_context(|| format!("the {name} side cannot be read"))?;
        warnings.extend(said.into_iter().map(|w| format!("{name}: {w}")));
        personal.extend(own);
        sides.push(side.finish()?);
    }
    let empty_is_null = SIDES.iter().any(|id| ir.stages.get(*id).is_some_and(|s| cannot_tell_empty(&s.kind, &resolved)));
    let new = sides.pop().context("no side")?;
    Ok(Both { old: sides.pop().context("no side")?, new, personal, empty_is_null, warnings })
}

/// Does this source give the same for an empty text and for no value?
fn cannot_tell_empty(kind: &StageKind, resolved: &ResolvedParams) -> bool {
    match kind {
        StageKind::SourceParquet { .. } | StageKind::SourceTree { xml: false, .. } => false,
        StageKind::SourceDb { connection, .. } => resolved.connections.get(connection).is_some_and(|c| c.kind == DbKind::Oracle),
        _ => true,
    }
}

/// About how much text a side holds, if its files are on this machine.
fn size_of(ir: &PipelineIR, resolved: &ResolvedParams, id: &str) -> Option<u64> {
    let stage = ir.stages.get(id).filter(|s| s.remote.is_none() && s.command.is_none())?;
    let path = PathBuf::from(ir::expand_uri_template(stage.path_templates().first()?, resolved).ok()?);
    // A dataset is a file or a folder with this name.
    let path = [path.clone(), path.with_extension("parquet")].into_iter().find(|p| p.exists());
    let one = |p: &Path| {
        let packed = if p.extension().is_some_and(|e| e == "gz") { 5 } else { 1 };
        parity::text_size(p).ok().map(|n| n.saturating_mul(packed))
    };
    one(&path?)
}

/// Compare and keep the result. A side that cannot be read is a result too: that day has not
/// passed. It is only an error when the comparison itself is written wrongly or was stopped.
pub async fn run(p: Place<'_>, id: &str, day: NaiveDate, live: Arc<Progress>, mem_mb: usize) -> Result<Found> {
    let def = def::load(p.design, id)?;
    def.compile(p.defaults)?;
    let kept = p.kept(id)?;
    let start = Instant::now();
    let explained = kept.explained()?;
    let rules: Vec<Rule> = explained.iter().filter(|e| e.from <= day).map(|e| e.rule.clone()).collect();
    kept.make_day(day)?;
    let run = chrono::Utc::now().format("%Y%m%dT%H%M%S%3f").to_string();
    let rows = kept.rows_file(day, &run)?;
    // Until it is complete it has another name.
    let unfinished = rows.with_file_name(format!(".{run}.part"));
    let done = compare(p, &def, day, &rules, &unfinished, &live, mem_mb).await;
    let mut f = match done {
        Ok(f) => f,
        Err(e) => {
            let _ = fs::remove_file(&unfinished);
            if live.stopped() {
                return Err(e);
            }
            Found { error: Some(format!("{e:#}")), ..Found::default() }
        }
    };
    (f.id, f.day, f.run) = (def.id.clone(), day, run);
    (f.old_from, f.new_from) = (def::place_of(&def.old), def::place_of(&def.new));
    (f.key, f.skip) = (def.key.clone(), def.skip.clone());
    f.finished_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    f.took_ms = start.elapsed().as_millis() as u64;
    f.design = design_stamp(p.design);
    if f.kept_rows > 0 {
        fs::rename(&unfinished, &rows)?;
    } else {
        let _ = fs::remove_file(&unfinished);
    }
    kept.save(&f)?;
    kept.clean(day, &f.run, p.defaults.compare_keep);
    Ok(f)
}

async fn compare(p: Place<'_>, def: &Def, day: NaiveDate, rules: &[Rule], rows: &Path, live: &Arc<Progress>, mem_mb: usize) -> Result<Found> {
    let mut ask = Ask { keys: &def.key, skip: &def.skip, explained: rules, rows: Some(rows), live: Some(live), ..Ask::default() };
    let both = read(p, def, day, &ask, live, mem_mb).await?;
    ask.personal = both.personal.clone();
    let r = compare_sides(both.old, both.new, both.empty_is_null, &ask)?;
    let mut f = found(r, rules);
    (f.empty_is_null, f.warnings) = (both.empty_is_null, both.warnings);
    f.personal = both.personal.into_iter().collect();
    f.personal.sort();
    Ok(f)
}

fn found(r: ParityReport, rules: &[Rule]) -> Found {
    let kinds = r.differences.into_iter().map(|d| Kind {
        text: d.kind.to_string(),
        kind: d.kind.id(),
        only: d.rule.and_then(|at| rules.get(at)?.only.clone()),
        column: d.column,
        rows: d.rows,
        numbers: d.numbers,
        shared: d.shared,
        amounts: d.amounts,
        examples: d.examples,
    });
    Found {
        differences: kinds.collect(),
        old_rows: r.legacy_rows,
        new_rows: r.candidate_rows,
        same_rows: r.matched_keys - r.different_rows,
        duplicate_keys: r.duplicate_keys,
        missing: r.missing_columns,
        extra: r.extra_columns,
        compared: r.compared_columns,
        differing_columns: r.column_mismatches.len(),
        totals: r.totals,
        together: r.together,
        others: r.others,
        old_columns: r.old_columns,
        new_columns: r.new_columns,
        kept_rows: r.kept_rows,
        ..Found::default()
    }
}

/// Changes with every change of a pipeline or of what pipelines use.
fn design_stamp(design: &Path) -> String {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for e in fs::read_dir(dir).into_iter().flatten().flatten() {
            let (path, name) = (e.path(), e.file_name().to_string_lossy().into_owned());
            if name.starts_with('.') || name.ends_with(".layout.json") {
                continue;
            }
            if path.is_dir() { walk(&path, out) } else { out.push(path) }
        }
    }
    let mut files = Vec::new();
    ["pipelines", "formats", "params", "scripts"].iter().for_each(|d| walk(&design.join(d), &mut files));
    files.sort();
    let mut hash = Sha256::new();
    for f in files {
        hash.update(f.strip_prefix(design).unwrap_or(&f).to_string_lossy().as_bytes());
        hash.update(Sha256::digest(fs::read(&f).unwrap_or_default()));
    }
    hex::encode(&hash.finalize()[..8])
}
