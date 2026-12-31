//! Run state in one SQLite file. Only the machine that runs the master opens it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::NaiveDate;
use engine::NodeTime;
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::runner::Usage;
use crate::when::Slot;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS schedules (
  id TEXT PRIMARY KEY, enabled INTEGER NOT NULL, enabled_from TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS batches (
  id INTEGER PRIMARY KEY AUTOINCREMENT, schedule_id TEXT NOT NULL, biz_date TEXT NOT NULL,
  run_no INTEGER NOT NULL, status TEXT NOT NULL, def_md TEXT NOT NULL, manual TEXT NOT NULL,
  started_by TEXT NOT NULL, created_at INTEGER NOT NULL, started_at INTEGER, ended_at INTEGER,
  UNIQUE (schedule_id, biz_date, run_no));
CREATE INDEX IF NOT EXISTS batches_status ON batches (status);
CREATE TABLE IF NOT EXISTS jobs (
  batch_id INTEGER NOT NULL REFERENCES batches (id), job_id TEXT NOT NULL, status TEXT NOT NULL,
  phase TEXT NOT NULL DEFAULT '', attempt INTEGER NOT NULL DEFAULT 0, tries INTEGER NOT NULL DEFAULT 0,
  ready_at INTEGER, retry_at INTEGER, started_at INTEGER, ended_at INTEGER,
  class TEXT, message TEXT, params TEXT, rows INTEGER, run_id TEXT, audit TEXT,
  mem_mb INTEGER, request_id TEXT, poll_url TEXT, poll_at INTEGER, released TEXT,
  PRIMARY KEY (batch_id, job_id));
CREATE INDEX IF NOT EXISTS jobs_request ON jobs (request_id);
CREATE INDEX IF NOT EXISTS jobs_running ON jobs (status) WHERE status = 'run';
CREATE TABLE IF NOT EXISTS attempts (
  batch_id INTEGER NOT NULL, job_id TEXT NOT NULL, n INTEGER NOT NULL, started_at INTEGER NOT NULL,
  ended_at INTEGER, result TEXT, message TEXT, PRIMARY KEY (batch_id, job_id, n));
CREATE TABLE IF NOT EXISTS conditions (
  batch_id INTEGER NOT NULL, job_id TEXT NOT NULL, n INTEGER NOT NULL, kind TEXT NOT NULL,
  value TEXT NOT NULL, met_at INTEGER, detail TEXT NOT NULL DEFAULT '', PRIMARY KEY (batch_id, job_id, n));
CREATE TABLE IF NOT EXISTS notices (name TEXT NOT NULL, biz_date TEXT NOT NULL, at INTEGER NOT NULL,
  PRIMARY KEY (name, biz_date));
CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL,
  at INTEGER NOT NULL, text TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS events_batch ON events (batch_id);
";

/// Added after version 1.
const VERSION_2: &str = "
ALTER TABLE jobs ADD COLUMN stop INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN progress TEXT;
ALTER TABLE jobs ADD COLUMN told INTEGER NOT NULL DEFAULT -1;
CREATE TABLE alerts (
  id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL, target TEXT NOT NULL,
  subject TEXT NOT NULL, body TEXT NOT NULL, created_at INTEGER NOT NULL, tries INTEGER NOT NULL DEFAULT 0,
  next_at INTEGER NOT NULL, sent_at INTEGER, error TEXT);
CREATE INDEX alerts_batch ON alerts (batch_id);
";

/// Jobs on other machines.
const VERSION_4: &str = "ALTER TABLE jobs ADD COLUMN worker TEXT NOT NULL DEFAULT '';";

/// Where each attempt keeps its unfinished files, one JSON list of folders.
const VERSION_5: &str = "ALTER TABLE attempts ADD COLUMN unfinished TEXT NOT NULL DEFAULT '[]';";

/// How long each node of a pipeline took, as JSON.
const VERSION_6: &str = "ALTER TABLE jobs ADD COLUMN nodes TEXT NOT NULL DEFAULT '[]';";

/// The package whose design a run works with; empty for the files of the project.
const VERSION_7: &str = "ALTER TABLE batches ADD COLUMN release TEXT NOT NULL DEFAULT '';";

/// What a pipeline took of its machine, as JSON; only the size of its files until it is done.
const VERSION_8: &str = "ALTER TABLE jobs ADD COLUMN usage TEXT NOT NULL DEFAULT '{}';";

/// Several runs on one date, and deadlines. `run_no` still counts all runs of a date.
const VERSION_3: &str = "
ALTER TABLE batches ADD COLUMN slot_when TEXT NOT NULL DEFAULT '';
ALTER TABLE batches ADD COLUMN slot_time TEXT NOT NULL DEFAULT '';
ALTER TABLE batches ADD COLUMN deadline_at INTEGER;
ALTER TABLE batches ADD COLUMN warned_at INTEGER;
ALTER TABLE batches ADD COLUMN late_at INTEGER;
ALTER TABLE schedules ADD COLUMN checked_at INTEGER;
";

#[derive(Debug, Clone, Serialize)]
pub struct Batch {
    pub id: i64,
    pub schedule_id: String,
    pub biz_date: NaiveDate,
    pub slot: Slot,
    pub run_no: i64,
    /// `queued`, `running`, `paused`, `done`, `failed` or `skipped`.
    pub status: String,
    #[serde(skip)]
    pub def_md: String,
    /// The package whose design it works with; empty for the files of the project.
    pub release: String,
    pub manual: Vec<crate::def::Param>,
    pub started_by: String,
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub deadline_at: Option<i64>,
    /// When people were told that it would probably miss its deadline.
    pub warned_at: Option<i64>,
    /// When it missed its deadline.
    pub late_at: Option<i64>,
}

/// A parameter as a job received it, and where the value came from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsedParam {
    pub name: String,
    pub value: String,
    pub from: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct JobRow {
    #[serde(skip)]
    pub batch_id: i64,
    pub job_id: String,
    /// `wait`, `run`, `retry`, `done`, `failed` or `skipped`.
    pub status: String,
    /// While running: `starting`, `computing`, `changing`, `publishing`, `appending`, `command`, `calling`,
    /// `callback`, `poll` or `polling`.
    pub phase: String,
    pub attempt: i64,
    /// Automatic retries since a person last started the job.
    pub tries: i64,
    pub ready_at: Option<i64>,
    pub retry_at: Option<i64>,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub class: Option<String>,
    pub message: Option<String>,
    pub params: Vec<UsedParam>,
    pub rows: Option<i64>,
    pub run_id: Option<String>,
    pub audit: Option<String>,
    #[serde(skip)]
    pub mem_mb: Option<i64>,
    pub request_id: Option<String>,
    #[serde(skip)]
    pub poll_url: Option<String>,
    #[serde(skip)]
    pub poll_at: Option<i64>,
    /// Why a person let the job start without its conditions.
    pub released: Option<String>,
    /// A person asked for this running job to be stopped.
    pub stop: bool,
    pub progress: Option<Step>,
    /// The attempt whose failure was last put into an alert; -1 for none.
    #[serde(skip)]
    pub told: i64,
    /// The machine it runs or ran on; empty for the master's.
    pub worker: String,
    pub nodes: Vec<NodeTime>,
    pub usage: Usage,
}

/// How far a pipeline is: node `step` of `steps`, and the rows that node has produced.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    pub stage: String,
    pub step: usize,
    pub steps: usize,
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConditionRow {
    pub job_id: String,
    pub n: i64,
    pub kind: String,
    pub value: String,
    pub met_at: Option<i64>,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Event {
    pub id: i64,
    pub at: i64,
    pub text: String,
}

pub fn open(path: &Path) -> Result<Connection> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).with_context(|| format!("Cannot make the folder {} for the state file", dir.display()))?;
    }
    let mut c = Connection::open(path).with_context(|| format!("Cannot open the state file {}", path.display()))?;
    c.busy_timeout(Duration::from_secs(10))?;
    c.pragma_update(None, "journal_mode", "WAL")?;
    // A power cut must not lose a finished job.
    c.pragma_update(None, "synchronous", "FULL")?;
    // Two processes may open an old file at the same moment.
    let tx = begin(&mut c)?;
    let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version > 8 {
        anyhow::bail!("The state file {} was made by a newer ClearPipe", path.display());
    }
    if version < 2 {
        tx.execute_batch(SCHEMA)?;
        tx.execute_batch(VERSION_2)?;
    }
    if version < 3 {
        tx.execute_batch(VERSION_3)?;
    }
    if version < 4 {
        tx.execute_batch(VERSION_4)?;
    }
    if version < 5 {
        tx.execute_batch(VERSION_5)?;
        tx.pragma_update(None, "user_version", 5)?;
    }
    if version < 6 {
        tx.execute_batch(VERSION_6)?;
        tx.pragma_update(None, "user_version", 6)?;
    }
    if version < 7 {
        tx.execute_batch(VERSION_7)?;
        tx.pragma_update(None, "user_version", 7)?;
    }
    if version < 8 {
        tx.execute_batch(VERSION_8)?;
        tx.pragma_update(None, "user_version", 8)?;
    }
    tx.commit()?;
    Ok(c)
}

/// Put on record where attempt `n` keeps its unfinished files, and return those of the attempts before.
pub fn unfinished_files(c: &Connection, batch: i64, job: &str, n: i64, folders: &[PathBuf]) -> Result<Vec<Vec<PathBuf>>> {
    c.execute(
        "UPDATE attempts SET unfinished = ?4 WHERE batch_id = ?1 AND job_id = ?2 AND n = ?3",
        params![batch, job, n, serde_json::to_string(folders)?],
    )?;
    let mut q = c.prepare("SELECT unfinished FROM attempts WHERE batch_id = ?1 AND job_id = ?2 AND n < ?3 ORDER BY n")?;
    let all = q.query_map(params![batch, job, n], |r| r.get::<_, String>(0))?;
    all.map(|t| Ok(serde_json::from_str(&t?)?)).collect()
}

/// Take the write lock first, so that what is read stays true until the commit.
pub fn begin(c: &mut Connection) -> Result<Transaction<'_>> {
    Ok(c.transaction_with_behavior(TransactionBehavior::Immediate)?)
}

fn json<T: serde::de::DeserializeOwned + Default>(s: Option<String>) -> T {
    s.and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default()
}

fn batch(r: &Row) -> rusqlite::Result<Batch> {
    Ok(Batch {
        id: r.get("id")?,
        schedule_id: r.get("schedule_id")?,
        biz_date: date(r, "biz_date")?,
        slot: Slot { when: r.get("slot_when")?, time: r.get("slot_time")? },
        run_no: r.get("run_no")?,
        status: r.get("status")?,
        def_md: r.get("def_md")?,
        release: r.get("release")?,
        manual: json(r.get("manual")?),
        started_by: r.get("started_by")?,
        created_at: r.get("created_at")?,
        started_at: r.get("started_at")?,
        ended_at: r.get("ended_at")?,
        deadline_at: r.get("deadline_at")?,
        warned_at: r.get("warned_at")?,
        late_at: r.get("late_at")?,
    })
}

fn date(r: &Row, col: &str) -> rusqlite::Result<NaiveDate> {
    let s: String = r.get(col)?;
    s.parse().map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e)))
}

fn job(r: &Row) -> rusqlite::Result<JobRow> {
    Ok(JobRow {
        batch_id: r.get("batch_id")?,
        job_id: r.get("job_id")?,
        status: r.get("status")?,
        phase: r.get("phase")?,
        attempt: r.get("attempt")?,
        tries: r.get("tries")?,
        ready_at: r.get("ready_at")?,
        retry_at: r.get("retry_at")?,
        started_at: r.get("started_at")?,
        ended_at: r.get("ended_at")?,
        class: r.get("class")?,
        message: r.get("message")?,
        params: json(r.get("params")?),
        rows: r.get("rows")?,
        run_id: r.get("run_id")?,
        audit: r.get("audit")?,
        mem_mb: r.get("mem_mb")?,
        request_id: r.get("request_id")?,
        poll_url: r.get("poll_url")?,
        poll_at: r.get("poll_at")?,
        released: r.get("released")?,
        stop: r.get("stop")?,
        progress: json(r.get("progress")?),
        told: r.get("told")?,
        worker: r.get("worker")?,
        nodes: json(r.get("nodes")?),
        usage: json(r.get("usage")?),
    })
}

fn list<T>(
    c: &Connection,
    sql: &str,
    p: impl rusqlite::Params,
    f: impl FnMut(&Row) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    let mut st = c.prepare_cached(sql)?;
    let rows = st.query_map(p, f)?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub fn batch_by_id(c: &Connection, id: i64) -> Result<Batch> {
    c.query_row("SELECT * FROM batches WHERE id = ?1", [id], batch).optional()?.context("this run was not found")
}

/// Of a schedule, the newest run of every start of every business date.
const LATEST: &str = "SELECT * FROM batches b WHERE schedule_id = ?1 AND run_no =
    (SELECT MAX(run_no) FROM batches x WHERE x.schedule_id = b.schedule_id AND x.biz_date = b.biz_date
       AND x.slot_when = b.slot_when AND x.slot_time = b.slot_time)";

/// The newest run of every start of every business date, oldest first. This is the whole history
/// of a schedule; the pages ask for a part of it with the functions below.
pub fn latest_batches(c: &Connection, schedule: &str) -> Result<Vec<Batch>> {
    list(c, &[LATEST, " ORDER BY biz_date, slot_time, id"].concat(), [schedule], batch)
}

/// The same for the business dates from `from` up to, not including, `to`.
pub fn latest_batches_between(c: &Connection, schedule: &str, from: NaiveDate, to: NaiveDate) -> Result<Vec<Batch>> {
    let sql = [LATEST, " AND biz_date >= ?2 AND biz_date < ?3 ORDER BY biz_date, slot_time, id"].concat();
    list(c, &sql, [schedule, &from.to_string(), &to.to_string()], batch)
}

/// The same for the runs in one of these states, whatever their date.
pub fn latest_batches_in(c: &Connection, schedule: &str, states: &[&str]) -> Result<Vec<Batch>> {
    let states: Vec<String> = states.iter().map(|s| format!("'{s}'")).collect();
    let only = format!(" AND status IN ({}) ORDER BY biz_date, slot_time, id", states.join(", "));
    list(c, &[LATEST, &only].concat(), [schedule], batch)
}

/// The last of them; with `done`, the last that is done.
pub fn last_latest_batch(c: &Connection, schedule: &str, done: bool) -> Result<Option<Batch>> {
    let only = if done { " AND status = 'done'" } else { "" };
    let sql = [LATEST, only, " ORDER BY biz_date DESC, slot_time DESC, id DESC LIMIT 1"].concat();
    Ok(c.prepare_cached(&sql)?.query_row([schedule], batch).optional()?)
}

/// The first business date a schedule ever ran for.
pub fn first_date(c: &Connection, schedule: &str) -> Result<Option<NaiveDate>> {
    let d: Option<String> = c.query_row("SELECT MIN(biz_date) FROM batches WHERE schedule_id = ?1", [schedule], |r| r.get(0))?;
    d.map(|d| d.parse().context("a date in the state file cannot be read")).transpose()
}

/// Has this kind of start of a schedule ever run for a date before `d`?
pub fn ran_before(c: &Connection, schedule: &str, when: &str, d: NaiveDate) -> Result<bool> {
    let sql = "SELECT EXISTS (SELECT 1 FROM batches WHERE schedule_id = ?1 AND biz_date < ?2 AND slot_when = ?3)";
    Ok(c.query_row(sql, [schedule, &d.to_string(), when], |r| r.get(0))?)
}

pub fn latest_batch(c: &Connection, schedule: &str, d: NaiveDate, slot: &Slot) -> Result<Option<Batch>> {
    let sql = "SELECT * FROM batches WHERE schedule_id = ?1 AND biz_date = ?2 AND slot_when = ?3 AND slot_time = ?4
        ORDER BY run_no DESC LIMIT 1";
    Ok(c.query_row(sql, params![schedule, d.to_string(), slot.when, slot.time], batch).optional()?)
}

/// All runs of one date, first to last.
pub fn batches_on(c: &Connection, schedule: &str, d: NaiveDate) -> Result<Vec<Batch>> {
    let sql = "SELECT * FROM batches WHERE schedule_id = ?1 AND biz_date = ?2 ORDER BY run_no";
    list(c, sql, [schedule, &d.to_string()], batch)
}

/// Batches whose deadline has just passed.
pub fn at_deadline(c: &Connection, now: i64) -> Result<Vec<Batch>> {
    let sql = "SELECT * FROM batches WHERE deadline_at <= ?1 AND late_at IS NULL
        AND status IN ('queued', 'running', 'paused', 'failed') ORDER BY id";
    list(c, sql, [now], batch)
}

pub fn batches_with(c: &Connection, status: &str) -> Result<Vec<Batch>> {
    list(c, "SELECT * FROM batches WHERE status = ?1 ORDER BY biz_date, id", [status], batch)
}

pub fn jobs(c: &Connection, batch_id: i64) -> Result<Vec<JobRow>> {
    list(c, "SELECT * FROM jobs WHERE batch_id = ?1 ORDER BY rowid", [batch_id], job)
}

pub fn job_by_id(c: &Connection, batch_id: i64, job_id: &str) -> Result<Option<JobRow>> {
    let sql = "SELECT * FROM jobs WHERE batch_id = ?1 AND job_id = ?2";
    Ok(c.query_row(sql, params![batch_id, job_id], job).optional()?)
}

pub fn job_by_request(c: &Connection, request_id: &str) -> Result<Option<JobRow>> {
    Ok(c.query_row("SELECT * FROM jobs WHERE request_id = ?1", [request_id], job).optional()?)
}

pub fn running_jobs(c: &Connection) -> Result<Vec<JobRow>> {
    list(c, "SELECT * FROM jobs WHERE status = 'run'", [], job)
}

pub fn conditions(c: &Connection, batch_id: i64) -> Result<Vec<ConditionRow>> {
    list(c, "SELECT * FROM conditions WHERE batch_id = ?1 ORDER BY job_id, n", [batch_id], |r| {
        Ok(ConditionRow {
            job_id: r.get("job_id")?,
            n: r.get("n")?,
            kind: r.get("kind")?,
            value: r.get("value")?,
            met_at: r.get("met_at")?,
            detail: r.get("detail")?,
        })
    })
}

pub fn events(c: &Connection, batch_id: i64) -> Result<Vec<Event>> {
    list(c, "SELECT id, at, text FROM events WHERE batch_id = ?1 ORDER BY id DESC LIMIT 500", [batch_id], |r| {
        Ok(Event { id: r.get(0)?, at: r.get(1)?, text: r.get(2)? })
    })
}

/// Later events get higher numbers.
pub fn last_event(c: &Connection) -> Result<i64> {
    Ok(c.query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |r| r.get(0))?)
}

pub fn log(c: &Connection, batch_id: i64, at: i64, text: &str) -> Result<()> {
    c.prepare_cached("INSERT INTO events (batch_id, at, text) VALUES (?1, ?2, ?3)")?.execute(params![batch_id, at, text])?;
    Ok(())
}

pub fn set_batch(c: &Connection, id: i64, status: &str, ended_at: Option<i64>) -> Result<()> {
    c.execute("UPDATE batches SET status = ?2, ended_at = ?3 WHERE id = ?1", params![id, status, ended_at])?;
    Ok(())
}

/// Write every changeable column of a job back.
pub fn save_job(c: &Connection, j: &JobRow) -> Result<()> {
    c.prepare_cached(
        "UPDATE jobs SET status=?3, phase=?4, attempt=?5, tries=?6, ready_at=?7, retry_at=?8, started_at=?9,
         ended_at=?10, class=?11, message=?12, params=?13, rows=?14, run_id=?15, audit=?16, mem_mb=?17,
         request_id=?18, poll_url=?19, poll_at=?20, released=?21, stop=?22,
         progress=?23, told=?24, worker=?25, nodes=?26, usage=?27 WHERE batch_id=?1 AND job_id=?2",
    )?
    .execute(params![
        j.batch_id,
        j.job_id,
        j.status,
        j.phase,
        j.attempt,
        j.tries,
        j.ready_at,
        j.retry_at,
        j.started_at,
        j.ended_at,
        j.class,
        j.message,
        serde_json::to_string(&j.params)?,
        j.rows,
        j.run_id,
        j.audit,
        j.mem_mb,
        j.request_id,
        j.poll_url,
        j.poll_at,
        j.released,
        j.stop,
        j.progress.as_ref().map(serde_json::to_string).transpose()?,
        j.told,
        j.worker,
        serde_json::to_string(&j.nodes)?,
        serde_json::to_string(&j.usage)?
    ])?;
    Ok(())
}

/// The automatic start switch: the first business date to run, or `None` when it is off.
pub fn enabled_from(c: &Connection, schedule: &str) -> Result<Option<NaiveDate>> {
    let sql = "SELECT enabled_from FROM schedules WHERE id = ?1 AND enabled = 1";
    Ok(c.query_row(sql, [schedule], |r| date(r, "enabled_from")).optional()?)
}

/// Up to when starts were looked for. A start added later never runs for the time before.
pub fn checked_at(c: &Connection, schedule: &str) -> Result<Option<i64>> {
    Ok(c.query_row("SELECT checked_at FROM schedules WHERE id = ?1", [schedule], |r| r.get(0)).optional()?.flatten())
}

/// The usual time of each node of the jobs of a batch, by job and node, from the runs before it.
pub fn usual_nodes(c: &Connection, b: &Batch) -> Result<HashMap<String, HashMap<String, u64>>> {
    let rows: Vec<(String, String)> = list(
        c,
        "SELECT job_id, nodes FROM jobs WHERE status = 'done' AND nodes <> '[]' AND batch_id IN (
           SELECT id FROM batches WHERE schedule_id = ?1 AND slot_when = ?2 AND status = 'done' AND id < ?3 ORDER BY id DESC LIMIT 15)",
        params![b.schedule_id, b.slot.when, b.id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let mut all: HashMap<String, HashMap<String, Vec<u64>>> = HashMap::new();
    for (job, nodes) in rows {
        for n in json::<Vec<NodeTime>>(Some(nodes)) {
            all.entry(job.clone()).or_default().entry(n.node).or_default().push(n.ms);
        }
    }
    let median = |mut v: Vec<u64>| {
        v.sort_unstable();
        v[v.len() / 2]
    };
    Ok(all.into_iter().map(|(job, nodes)| (job, nodes.into_iter().map(|(n, v)| (n, median(v))).collect())).collect())
}

/// What this job took the last times that it was done, in any run of the schedule.
pub fn past_usage(c: &Connection, schedule: &str, job: &str) -> Result<Vec<Usage>> {
    list(
        c,
        r#"SELECT j.usage FROM batches b CROSS JOIN jobs j ON j.batch_id = b.id
         WHERE b.schedule_id = ?1 AND j.job_id = ?2 AND j.status = 'done' AND j.usage LIKE '%"peak_mb":%' AND j.usage NOT LIKE '%"peak_mb":0,%'
         ORDER BY b.id DESC LIMIT 5"#,
        [schedule, job],
        |r| Ok(json(r.get(0)?)),
    )
}

/// Durations of the last finished runs with this kind of start, for "usually takes".
pub fn usual(c: &Connection, schedule: &str, when: &str) -> Result<(Option<i64>, Vec<(String, i64)>)> {
    let median = |mut v: Vec<i64>| {
        v.sort_unstable();
        v.get(v.len() / 2).copied()
    };
    let recent = "SELECT id FROM batches WHERE schedule_id = ?1 AND slot_when = ?2 AND status = 'done' ORDER BY id DESC LIMIT 15";
    let whole = list(
        c,
        &format!("SELECT ended_at - started_at FROM batches WHERE id IN ({recent}) AND started_at IS NOT NULL"),
        [schedule, when],
        |r| r.get(0),
    )?;
    let rows: Vec<(String, i64)> = list(
        c,
        &format!(
            "SELECT job_id, ended_at - started_at FROM jobs
             WHERE status = 'done' AND started_at IS NOT NULL AND batch_id IN ({recent})"
        ),
        [schedule, when],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let mut by_job: std::collections::BTreeMap<String, Vec<i64>> = Default::default();
    for (id, t) in rows {
        by_job.entry(id).or_default().push(t);
    }
    Ok((median(whole), by_job.into_iter().filter_map(|(id, v)| Some((id, median(v)?))).collect()))
}
