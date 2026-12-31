//! The results of the contracts of a day, with the figures of both sides, for their page.

use std::path::Path;

use anyhow::{Context, Result};
use chrono::NaiveDate;
use engine::{checked_days, checked_runs};
use ir::{compile_pipeline, ProjectDefaults, StageKind, TestSpec};
use serde_json::{json, Map, Value};

/// Runs of one day to show; a pipeline that runs every minute has many.
const RUNS: usize = 300;

/// `date` is the date of the data; without one it is the latest that has results.
pub fn day(root: &Path, env: &str, defaults: &ProjectDefaults, date: Option<&str>) -> Result<Value> {
    let state = ir::state_dir(root, env)?;
    let days = checked_days(&state);
    let today = match defaults.timezone.parse::<chrono_tz::Tz>() {
        Ok(z) => chrono::Utc::now().with_timezone(&z).date_naive(),
        Err(_) => chrono::Local::now().date_naive(),
    };
    let day: NaiveDate = match date.filter(|d| !d.is_empty()) {
        Some(d) => d.parse().with_context(|| format!("'{d}' is not a date"))?,
        None => days.keys().next_back().copied().unwrap_or(today),
    };
    let (runs, more) = checked_runs(&state, day, RUNS);
    let with_checks = pipelines(root, defaults);
    let has = |id: &str| more > 0 || runs.iter().any(|r| r.pipeline == id);
    let without: Vec<&String> = with_checks.iter().map(|(id, _)| id).filter(|id| !has(id)).collect();
    let files: Map<String, Value> = with_checks.iter().map(|(id, f)| (id.clone(), json!(f))).collect();
    Ok(json!({
        "date": day, "today": today, "timezone": defaults.timezone, "days": days, "runs": runs, "more": more,
        "without": without, "files": files,
    }))
}

/// The pipelines that have a contract, with their files. Not those that get their rows from another
/// pipeline or a service, because they are not run by themselves.
fn pipelines(root: &Path, defaults: &ProjectDefaults) -> Vec<(String, String)> {
    ir::dataset::remember(|| with_contracts(root, defaults))
}

fn with_contracts(root: &Path, defaults: &ProjectDefaults) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = std::fs::read_dir(root.join("pipelines"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let file = e.file_name().to_str().filter(|n| n.ends_with(".pipe.md"))?.to_string();
            let doc = pipemd::parse_pipe_md(&std::fs::read_to_string(e.path()).ok()?).ok()?;
            let ir = compile_pipeline(&doc, defaults).ok()?;
            let alone = !ir.stages.values().any(|s| matches!(s.kind, StageKind::FlowInput { .. }));
            (alone && ir.tests.iter().any(|t| matches!(t, TestSpec::ContractTest { .. }))).then(|| (ir.id.clone(), format!("pipelines/{file}")))
        })
        .collect();
    out.sort();
    out
}
