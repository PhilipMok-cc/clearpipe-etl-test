//! The results of the contracts of each run, with the figures of both sides, as
//! `state/<env>/checks/<day>/<pipeline>~<run_id>.json`. Also of runs that a contract stopped.

use std::collections::BTreeMap;

use chrono::NaiveDate;
use ir::analyze_pii_lineage;
use operators::audit::Compared;
use serde::{Deserialize, Serialize};

use super::*;

/// Days to keep; the audit bundles next to the outputs are never deleted.
const KEEP_DAYS: i64 = 400;
/// In the name of a file whose run has a check that did not pass, so that a month is counted without
/// opening any.
const UNMET: &str = "~unmet.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckedRun {
    pub pipeline: String,
    pub run_id: String,
    pub finished_at: String,
    pub params: Vec<(String, String)>,
    /// False when the run was stopped, by a check or by something after it.
    pub published: bool,
    pub checks: Vec<Checked>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checked {
    pub id: String,
    pub assertion: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tolerance: Option<String>,
    /// Does it only warn?
    pub warns: bool,
    pub passed: bool,
    pub groups: usize,
    pub unmet: usize,
    /// Some of the groups, those that did not pass first. Empty when `personal`.
    pub compared: Vec<Compared>,
    /// It compares columns with personal data, so its figures are not kept.
    #[serde(default)]
    pub personal: bool,
}

/// How the runs of a day went.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CheckedDay {
    pub passed: usize,
    pub unmet: usize,
}

/// The date that the data is of: `biz_date` when the pipeline has it, else today.
fn day_of(resolved: &ResolvedParams) -> String {
    let given = resolved.params.get("biz_date").map(|p| &p.value).into_iter().chain(resolved.sys.get("today_biz_date"));
    let mut days = given.filter_map(|v| v.parse::<NaiveDate>().ok());
    days.next().unwrap_or_else(|| chrono::Utc::now().date_naive()).to_string()
}

/// Keep the results of a run. A second call for the same run replaces the first.
pub(super) fn save(ir: &PipelineIR, resolved: &ResolvedParams, run_id: &str, outcomes: &[ContractOutcome], published: bool) -> Result<()> {
    if outcomes.is_empty() || resolved.state_dir.as_os_str().is_empty() {
        return Ok(());
    }
    let pii = analyze_pii_lineage(ir);
    let is_personal = |assertion: &str| {
        // Without knowing what is compared, nothing is shown.
        let Ok(c) = parse_contract("", assertion) else { return true };
        let hidden = |t: &ContractTerm| match &t.metric {
            ContractMetric::Sum { group_by, amount } => {
                let pii = pii.columns_for(&t.stage);
                group_by.iter().chain([amount]).any(|c| pii.iter().any(|h| h.eq_ignore_ascii_case(c)))
            }
            _ => false,
        };
        let any = c.terms().any(hidden);
        any
    };
    let checks: Vec<Checked> = contract_checks(ir)
        .into_iter()
        .filter_map(|c| {
            let o = outcomes.iter().find(|o| o.id == c.id)?;
            let personal = is_personal(&c.assertion);
            Some(Checked {
                warns: c.on_fail != "fail_job",
                id: c.id,
                assertion: c.assertion,
                tolerance: c.tolerance,
                passed: o.passed,
                groups: o.groups,
                unmet: o.unmet,
                compared: if personal { Vec::new() } else { o.compared.clone() },
                personal,
            })
        })
        .collect();
    let run = CheckedRun {
        pipeline: ir.id.clone(),
        run_id: run_id.to_string(),
        finished_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        params: audit_params(resolved).into_iter().map(|p| (p.name, p.value)).collect(),
        published,
        checks,
    };
    let all = resolved.state_dir.join("checks");
    let dir = all.join(day_of(resolved));
    fs::create_dir_all(&dir)?;
    let end = if run.checks.iter().all(|c| c.passed) { ".json" } else { UNMET };
    // Whoever reads the folder now must not find half a file.
    let unfinished = dir.join(format!(".{}~{run_id}.part", ir.id));
    fs::write(&unfinished, serde_json::to_string(&run)?)?;
    fs::rename(&unfinished, dir.join(format!("{}~{run_id}{end}", ir.id)))?;
    let oldest = chrono::Utc::now().date_naive() - chrono::Duration::days(KEEP_DAYS);
    for (day, old) in days_in(&all) {
        // Data of a day long ago can be loaded again now; its results are new.
        let written = fs::metadata(&old).and_then(|m| m.modified()).ok().map(|t| chrono::DateTime::<chrono::Utc>::from(t).date_naive());
        if day < oldest && written.is_some_and(|w| w < oldest) {
            let _ = fs::remove_dir_all(old);
        }
    }
    Ok(())
}

fn days_in(checks: &Path) -> Vec<(NaiveDate, PathBuf)> {
    let all = fs::read_dir(checks).into_iter().flatten().flatten();
    all.filter_map(|e| Some((e.file_name().to_str()?.parse().ok()?, e.path()))).collect()
}

fn results_in(day: &Path) -> Vec<PathBuf> {
    let all = fs::read_dir(day).into_iter().flatten().flatten();
    all.map(|e| e.path()).filter(|p| p.extension().is_some_and(|x| x == "json")).collect()
}

/// Every day that has results, with the number of runs.
pub fn checked_days(state: &Path) -> BTreeMap<NaiveDate, CheckedDay> {
    let count = |dir: &Path| {
        let files = results_in(dir);
        let unmet = files.iter().filter(|f| f.to_string_lossy().ends_with(UNMET)).count();
        CheckedDay { passed: files.len() - unmet, unmet }
    };
    days_in(&state.join("checks")).into_iter().map(|(d, p)| (d, count(&p))).filter(|(_, c)| c.passed + c.unmet > 0).collect()
}

/// The runs of a day: those with a check that did not pass first, then the newest first. At most
/// `most`, and how many more there are.
pub fn checked_runs(state: &Path, day: NaiveDate, most: usize) -> (Vec<CheckedRun>, usize) {
    let mut files: Vec<_> = results_in(&state.join("checks").join(day.to_string()))
        .into_iter()
        .map(|p| (!p.to_string_lossy().ends_with(UNMET), std::cmp::Reverse(fs::metadata(&p).and_then(|m| m.modified()).ok()), p))
        .collect();
    files.sort();
    let more = files.len().saturating_sub(most);
    let read = |p: &PathBuf| serde_json::from_str(&fs::read_to_string(p).ok()?).ok();
    (files.iter().take(most).filter_map(|(_, _, p)| read(p)).collect(), more)
}
