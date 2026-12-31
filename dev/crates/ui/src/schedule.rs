//! `/api/schedule…`: the schedule page, and outside systems reporting back.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use scheduler::def::{Param, Schedule};
use scheduler::view::Layout;
use scheduler::Scheduler;
use serde::Deserialize;
use serde_json::{json, Value};

/// One body for every command; each command checks the fields it needs.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Req {
    id: String,
    name: String,
    hash: String,
    schedule: Option<Schedule>,
    section: Option<String>,
    text: String,
    layout: Option<Layout>,
    date: Option<NaiveDate>,
    from: Option<NaiveDate>,
    to: Option<NaiveDate>,
    params: Vec<Param>,
    redo: bool,
    /// Which run of the date, when it has several.
    at: Option<String>,
    batch: Option<i64>,
    job: Option<String>,
    reason: String,
    on: bool,
}

pub fn get(s: &Scheduler, path: &str, query: &HashMap<String, String>) -> Option<Result<Value>> {
    let day = |k: &str| -> Result<Option<NaiveDate>> {
        query.get(k).filter(|v| !v.is_empty()).map(|v| v.parse().with_context(|| format!("Cannot read the date “{v}”"))).transpose()
    };
    match path {
        "/api/schedules" => Some(s.overview()),
        "/api/schedules/month" => Some(day("month").and_then(|m| s.month(m))),
        "/api/schedule/outputs" => Some((|| {
            let batch = query.get("batch").and_then(|b| b.parse().ok()).context("the run is missing")?;
            let mut files = s.outputs(batch, query.get("job").context("choose a job")?)?;
            for f in &mut files {
                // Only what lies in the folder for results can be opened on a page.
                f["here"] = json!(crate::server::resolve_output_file(&s.project().root, f["path"].as_str().unwrap_or_default()).is_ok_and(|p| p.is_file()));
            }
            Ok(json!({ "files": files }))
        })()),
        "/api/schedule" => Some((|| {
            let id = query.get("id").context("id is missing")?;
            s.detail(id, day("month")?, day("date")?, query.get("at").map(String::as_str), query.get("run").and_then(|r| r.parse().ok()))
        })()),
        _ => None,
    }
}

pub fn post(s: &Arc<Scheduler>, path: &str, body: &[u8]) -> Option<Result<Value>> {
    let command = path.strip_prefix("/api/schedule/")?;
    if command == "callback" {
        return Some(
            serde_json::from_slice::<Value>(body)
                .context("invalid JSON")
                .and_then(|v| s.callback(&v))
                .map(|()| json!({ "ok": true })),
        );
    }
    Some(serde_json::from_slice::<Req>(body).context("invalid JSON").and_then(|r| run(s, command, r)))
}

fn run(s: &Scheduler, command: &str, r: Req) -> Result<Value> {
    let date = || r.date.context("choose a date");
    let batch = || r.batch.context("the run is missing");
    let job = || r.job.as_deref().context("choose a job");
    let mut out = json!({ "ok": true });
    match command {
        "save" => match (&r.schedule, &r.section) {
            (Some(m), None) => s.save_model(m, &r.hash)?,
            (None, Some(section)) => s.save_text(&r.id, &r.hash, section, &r.text)?,
            _ => bail!("needs schedule or section"),
        },
        "create" => s.create(&r.id, &r.name)?,
        "layout" => s.save_layout(&r.id, r.layout.as_ref().context("layout is missing")?)?,
        "start" => {
            s.start(&r.id, date()?, r.at.as_deref(), &r.params, r.redo, "Started by hand")?;
        }
        "backfill" => {
            let (from, to) = (r.from.context("choose the first day")?, r.to.context("choose the last day")?);
            out["runs"] = json!(s.backfill(&r.id, from, to, r.at.as_deref(), &r.params, r.redo)?);
        }
        "pause" => s.pause(batch()?)?,
        "stop" => s.stop(batch()?, r.job.as_deref())?,
        "test_alert" => out["sent"] = json!(s.test_alert(&r.id)?),
        "resume" => s.resume(batch()?, r.job.as_deref())?,
        "skip" => s.skip(&r.id, date()?, r.at.as_deref(), &r.reason)?,
        "release" => s.release(batch()?, job()?, &r.reason)?,
        "accept" => s.accept(batch()?, job()?, &r.reason)?,
        "notify" => s.notify(&r.name, date()?)?,
        "enable" => out["from"] = json!(s.enable(&r.id, r.on)?),
        _ => bail!("there is no command “{command}”"),
    }
    Ok(out)
}
