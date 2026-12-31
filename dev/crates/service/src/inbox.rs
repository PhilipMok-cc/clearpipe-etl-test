//! Files that have arrived and what became of them, in `.clearpipe/services.db`.

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::{Context, Result};
use rusqlite::{params, Connection, Row};
use scheduler::runner::{Class, Outcome};
use serde::{Deserialize, Serialize};

use crate::arrive::Found;
use crate::store::now;

pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS watching (service TEXT PRIMARY KEY, since INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS files (
  service TEXT NOT NULL, path TEXT NOT NULL, size INTEGER NOT NULL, modified INTEGER NOT NULL, hash TEXT NOT NULL,
  note TEXT NOT NULL, at INTEGER NOT NULL, told INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (service, path)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS loads (
  id INTEGER PRIMARY KEY AUTOINCREMENT, service TEXT NOT NULL, grp TEXT NOT NULL, label TEXT NOT NULL, params TEXT NOT NULL,
  files TEXT NOT NULL, kind TEXT NOT NULL, state TEXT NOT NULL, rows INTEGER, class TEXT NOT NULL DEFAULT '',
  reason TEXT NOT NULL DEFAULT '', attempt INTEGER NOT NULL DEFAULT 1, next_at INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL, started_at INTEGER, ended_at INTEGER, beat_at INTEGER, phase TEXT NOT NULL DEFAULT '',
  run_id TEXT NOT NULL DEFAULT '', told INTEGER NOT NULL DEFAULT 0, alerted INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS loads_group ON loads (service, grp, id);
CREATE INDEX IF NOT EXISTS loads_state ON loads (state) WHERE state IN ('queued', 'running');
CREATE TABLE IF NOT EXISTS waiting (
  service TEXT NOT NULL, label TEXT NOT NULL, reason TEXT NOT NULL, PRIMARY KEY (service, label)) WITHOUT ROWID;
";

/// A file that was there when the service was switched on for the first time. It is not loaded by
/// itself, but it completes a group.
pub const BEFORE: &str = "before";

/// How often a load is tried when a machine or the network is to blame.
const TRIES: u32 = 3;
const RETRY_MS: i64 = 60_000;

#[derive(Debug, Clone, PartialEq)]
pub struct Seen {
    pub size: u64,
    pub modified: i64,
    pub hash: String,
    /// Empty, [`BEFORE`], or why the file is not loaded.
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LoadFile {
    pub path: String,
    pub hash: String,
}

/// One run of the pipeline for files that belong together.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Load {
    pub id: i64,
    pub service: String,
    #[serde(skip)]
    pub group: String,
    pub label: String,
    pub params: BTreeMap<String, String>,
    pub files: Vec<LoadFile>,
    /// `new`, `corrected` or `again` (somebody asked).
    pub kind: String,
    /// `queued`, `running`, `done` or `failed`.
    pub state: String,
    pub rows: Option<i64>,
    pub class: String,
    /// Why it failed, or the warnings of a good run.
    pub reason: String,
    pub attempt: u32,
    pub next_at: i64,
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    #[serde(skip)]
    pub beat_at: Option<i64>,
    #[serde(skip)]
    pub phase: String,
    pub run_id: String,
}

impl Load {
    pub fn day(&self) -> &str {
        self.params.get("biz_date").map_or("", String::as_str)
    }

    /// The names of the files without their folders.
    pub fn names(&self) -> String {
        let short = |p: &str| p.rsplit('/').next().unwrap_or(p).to_string();
        self.files.iter().map(|f| short(&f.path)).collect::<Vec<_>>().join(", ")
    }
}

const COLUMNS: &str = "id, service, grp, label, params, files, kind, state, rows, class, reason, attempt, next_at, \
                       created_at, started_at, ended_at, beat_at, phase, run_id";

fn read_load(r: &Row) -> rusqlite::Result<Load> {
    let json = |i: usize| r.get::<_, String>(i);
    Ok(Load {
        id: r.get(0)?,
        service: r.get(1)?,
        group: r.get(2)?,
        label: r.get(3)?,
        params: serde_json::from_str(&json(4)?).unwrap_or_default(),
        files: serde_json::from_str(&json(5)?).unwrap_or_default(),
        kind: r.get(6)?,
        state: r.get(7)?,
        rows: r.get(8)?,
        class: r.get(9)?,
        reason: r.get(10)?,
        attempt: r.get(11)?,
        next_at: r.get(12)?,
        created_at: r.get(13)?,
        started_at: r.get(14)?,
        ended_at: r.get(15)?,
        beat_at: r.get(16)?,
        phase: r.get(17)?,
        run_id: r.get(18)?,
    })
}

fn loads(c: &Connection, rest: &str, p: impl rusqlite::Params) -> Result<Vec<Load>> {
    let mut q = c.prepare(&format!("SELECT {COLUMNS} FROM loads WHERE {rest}"))?;
    let all = q.query_map(p, read_load)?.collect::<Result<_, _>>()?;
    Ok(all)
}

pub fn load(c: &Connection, id: i64) -> Result<Load> {
    loads(c, "id = ?1", [id])?.pop().with_context(|| format!("the load number {id} was not found"))
}

pub fn latest(c: &Connection, service: &str, group: &str) -> Result<Option<Load>> {
    Ok(loads(c, "service = ?1 AND grp = ?2 ORDER BY id DESC LIMIT 1", [service, group])?.pop())
}

pub fn recent(c: &Connection, service: &str, limit: usize) -> Result<Vec<Load>> {
    loads(c, "service = ?1 ORDER BY id DESC LIMIT ?2", params![service, limit as i64])
}

pub fn in_state(c: &Connection, service: &str, state: &str) -> Result<Vec<Load>> {
    // The planner only uses the small index when the state is written out.
    let state = if state == "running" { "running" } else { "queued" };
    loads(c, &format!("state = '{state}' AND service = ?1 ORDER BY id"), [service])
}

// ---- files ----

/// Whether the service has looked for files before. Remembers that it does now.
pub fn first_look(c: &Connection, service: &str) -> Result<bool> {
    Ok(c.execute("INSERT OR IGNORE INTO watching (service, since) VALUES (?1, ?2)", params![service, now()])? > 0)
}

pub fn has_looked(c: &Connection, service: &str) -> Result<bool> {
    Ok(c.query_row("SELECT count(*) > 0 FROM watching WHERE service = ?1", [service], |r| r.get(0))?)
}

pub fn seen(c: &Connection, service: &str) -> Result<HashMap<String, Seen>> {
    let mut q = c.prepare("SELECT path, size, modified, hash, note FROM files WHERE service = ?1")?;
    let all = q.query_map([service], |r| {
        let s = Seen { size: r.get::<_, i64>(1)? as u64, modified: r.get(2)?, hash: r.get(3)?, note: r.get(4)? };
        Ok((r.get(0)?, s))
    })?;
    Ok(all.collect::<Result<_, _>>()?)
}

pub fn remember(c: &Connection, service: &str, path: &str, s: &Seen) -> Result<()> {
    c.execute(
        "INSERT OR REPLACE INTO files (service, path, size, modified, hash, note, at, told) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0)",
        params![service, path, s.size as i64, s.modified, s.hash, s.note, now()],
    )?;
    Ok(())
}

/// Files whose name fits nothing, with the reason, that nobody has been told about.
pub fn strange(c: &Connection, service: &str, only_new: bool) -> Result<Vec<(String, String)>> {
    let new = if only_new { "AND told = 0" } else { "" };
    let mut q = c.prepare(&format!(
        "SELECT path, note FROM files WHERE service = ?1 AND note NOT IN ('', '{BEFORE}') {new} ORDER BY at DESC, path LIMIT 1000"
    ))?;
    let all = q.query_map([service], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_, _>>()?;
    Ok(all)
}

pub fn strange_told(c: &Connection, service: &str) -> Result<()> {
    c.execute("UPDATE files SET told = 1 WHERE service = ?1 AND told = 0", [service])?;
    Ok(())
}

/// Groups that cannot be loaded yet, with the reason.
pub fn set_waiting(c: &mut Connection, service: &str, all: &BTreeMap<String, String>) -> Result<()> {
    let t = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    t.execute("DELETE FROM waiting WHERE service = ?1", [service])?;
    for (label, reason) in all {
        t.execute("INSERT INTO waiting (service, label, reason) VALUES (?1, ?2, ?3)", [service, label, reason])?;
    }
    t.commit()?;
    Ok(())
}

pub fn waiting(c: &Connection, service: &str) -> Result<Vec<(String, String)>> {
    let mut q = c.prepare("SELECT label, reason FROM waiting WHERE service = ?1 ORDER BY label LIMIT 1000")?;
    let all = q.query_map([service], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_, _>>()?;
    Ok(all)
}

// ---- loads ----

pub struct NewLoad<'a> {
    pub service: &'a str,
    pub group: &'a str,
    pub label: &'a str,
    pub params: &'a BTreeMap<String, String>,
    pub files: Vec<LoadFile>,
    pub kind: &'a str,
}

/// Queue a load. One of the same group that has not started takes the files over instead.
pub fn enqueue(c: &Connection, n: &NewLoad) -> Result<i64> {
    let (params_text, files) = (serde_json::to_string(n.params)?, serde_json::to_string(&n.files)?);
    if let Some(l) = latest(c, n.service, n.group)?.filter(|l| l.state == "queued") {
        let done = c.execute(
            "UPDATE loads SET files = ?2, params = ?3, next_at = 0 WHERE id = ?1 AND state = 'queued'",
            params![l.id, files, params_text],
        )?;
        if done > 0 {
            return Ok(l.id);
        }
    }
    c.execute(
        "INSERT INTO loads (service, grp, label, params, files, kind, state, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'queued', ?7)",
        params![n.service, n.group, n.label, params_text, files, n.kind, now()],
    )?;
    Ok(c.last_insert_rowid())
}

/// `false` when somebody else has taken it.
pub fn start(c: &Connection, id: i64) -> Result<bool> {
    let n = c.execute(
        "UPDATE loads SET state = 'running', phase = 'starting', started_at = ?2, beat_at = ?2, ended_at = NULL WHERE id = ?1 AND state = 'queued'",
        params![id, now()],
    )?;
    Ok(n > 0)
}

pub fn beat(c: &Connection, id: i64) -> Result<()> {
    c.execute("UPDATE loads SET beat_at = ?2 WHERE id = ?1 AND state = 'running'", params![id, now()])?;
    Ok(())
}

pub fn set_phase(c: &Connection, id: i64, phase: &str) -> Result<()> {
    c.execute("UPDATE loads SET phase = ?2, beat_at = ?3 WHERE id = ?1 AND state = 'running'", params![id, phase, now()])?;
    Ok(())
}

pub fn finish(c: &Connection, l: &Load, outcome: &Outcome) -> Result<()> {
    let at = now();
    match outcome {
        Outcome::Done { rows, run_id, message, .. } => c.execute(
            "UPDATE loads SET state = 'done', rows = ?2, run_id = ?3, reason = ?4, class = '', ended_at = ?5 WHERE id = ?1 AND state = 'running'",
            params![l.id, rows, run_id.clone().unwrap_or_default(), message.clone().unwrap_or_default(), at],
        )?,
        Outcome::Failed { class, message } => {
            let again = l.attempt <= class.retries(TRIES);
            let next = at + (RETRY_MS << l.attempt.min(6)) / 2;
            c.execute(
                "UPDATE loads SET state = ?2, class = ?3, reason = ?4, ended_at = ?5, attempt = attempt + ?6, next_at = ?7 WHERE id = ?1 AND state = 'running'",
                params![l.id, if again { "queued" } else { "failed" }, class.key(), message, at, again, if again { next } else { 0 }],
            )?
        }
        Outcome::Waiting { .. } => 0,
    };
    Ok(())
}

/// The program that ran a load is gone without a word.
pub fn cut_off(c: &Connection, l: &Load) -> Result<()> {
    let o = match l.phase.as_str() {
        "appending" => Outcome::failed(Class::Unsure, "The load program stopped unexpectedly while writing, so the rows may be there already. Check first, then decide whether to load again"),
        "changing" => Outcome::failed(Class::Unsure, "The load program stopped unexpectedly, and the pipeline has SQL that takes effect at once and cannot be undone. Check first, then decide whether to load again"),
        _ => Outcome::failed(Class::Machine, "The load program stopped unexpectedly; memory may have run out or the machine was restarted"),
    };
    finish(c, l, &o)
}

/// Finished loads that the people in `notify` have not heard of.
pub fn untold(c: &Connection, service: &str) -> Result<Vec<Load>> {
    loads(c, "service = ?1 AND told = 0 AND state IN ('done', 'failed') ORDER BY id", [service])
}

pub fn set_told(c: &Connection, all: &[Load]) -> Result<()> {
    for l in all {
        c.execute("UPDATE loads SET told = 1 WHERE id = ?1", [l.id])?;
    }
    Ok(())
}

pub fn unalerted(c: &Connection, service: &str) -> Result<Vec<Load>> {
    loads(c, "service = ?1 AND alerted = 0 AND state = 'failed' ORDER BY id", [service])
}

pub fn set_alerted(c: &Connection, all: &[Load]) -> Result<()> {
    for l in all {
        c.execute("UPDATE loads SET alerted = 1 WHERE id = ?1", [l.id])?;
    }
    Ok(())
}

/// The formats of which a file of this day has been taken, whether it could be loaded or not.
pub fn formats_on(c: &Connection, service: &str, day: &str) -> Result<HashSet<String>> {
    let mut q = c.prepare(
        "SELECT DISTINCT json_extract(params, '$.format') FROM loads WHERE service = ?1 AND json_extract(params, '$.biz_date') = ?2",
    )?;
    let all = q.query_map([service, day], |r| r.get::<_, Option<String>>(0))?.collect::<Result<Vec<_>, _>>()?;
    Ok(all.into_iter().flatten().collect())
}

/// Since a time: loads that are done, that failed, and that are still to do.
pub fn counts(c: &Connection, service: &str, from: i64) -> Result<(u64, u64, u64)> {
    let sql = "SELECT count(*) FILTER (WHERE state = 'done'), count(*) FILTER (WHERE state = 'failed'),
                      count(*) FILTER (WHERE state IN ('queued', 'running')) FROM loads WHERE service = ?1 AND created_at >= ?2";
    let n = |r: &Row, i: usize| r.get::<_, i64>(i).map(|v| v as u64);
    Ok(c.query_row(sql, params![service, from], |r| Ok((n(r, 0)?, n(r, 1)?, n(r, 2)?)))?)
}

pub fn found_as(f: &Found, hash: &str, note: &str) -> Seen {
    Seen { size: f.size, modified: f.modified, hash: hash.to_string(), note: note.to_string() }
}
