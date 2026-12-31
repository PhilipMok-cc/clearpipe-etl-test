//! Which services are on, and how they are doing, in `.clearpipe/services.db`.
//!
//! The program that serves and the master only talk through this file. It holds numbers, times and
//! reasons, never what was sent or answered.

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

pub const FILE: &str = ".clearpipe/services.db";

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS services (id TEXT PRIMARY KEY, enabled INTEGER NOT NULL, changed_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS status (
  id TEXT PRIMARY KEY, state TEXT NOT NULL, message TEXT NOT NULL, version TEXT NOT NULL, biz_date TEXT NOT NULL,
  shared_rows INTEGER NOT NULL, loaded_at INTEGER, at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS process (
  one INTEGER PRIMARY KEY CHECK (one = 1), pid INTEGER NOT NULL, build TEXT NOT NULL, address TEXT NOT NULL,
  started_at INTEGER NOT NULL, beat_at INTEGER NOT NULL, stop INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS minutes (
  service TEXT NOT NULL, caller TEXT NOT NULL, minute INTEGER NOT NULL, ok INTEGER NOT NULL, refused INTEGER NOT NULL,
  failed INTEGER NOT NULL, busy INTEGER NOT NULL, ms_sum INTEGER NOT NULL, ms_max INTEGER NOT NULL, spread TEXT NOT NULL,
  PRIMARY KEY (service, minute, caller)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS problems (
  id INTEGER PRIMARY KEY AUTOINCREMENT, service TEXT NOT NULL, at INTEGER NOT NULL, caller TEXT NOT NULL,
  request TEXT NOT NULL, status INTEGER NOT NULL, code TEXT NOT NULL, detail TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS reading (id TEXT PRIMARY KEY, behind INTEGER, problem TEXT NOT NULL, at INTEGER NOT NULL,
  avro TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS places (id TEXT PRIMARY KEY, places TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS renew (id TEXT PRIMARY KEY, at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS problems_service ON problems (service, id);
";

const KEEP_DAYS: i64 = 90;
const KEEP_PROBLEMS: i64 = 1000;

/// Upper ends of the groups of answer times in milliseconds; one more group holds the rest.
pub const SPREAD: [u64; 9] = [10, 25, 50, 100, 250, 500, 1000, 2500, 5000];

pub fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

pub fn open(root: &Path) -> Result<Connection> {
    open_file(&root.join(FILE))
}

/// A worker has a file of its own.
pub fn open_file(path: &Path) -> Result<Connection> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let c = Connection::open(path).with_context(|| format!("Cannot open {}", path.display()))?;
    c.busy_timeout(Duration::from_secs(10))?;
    c.pragma_update(None, "journal_mode", "WAL")?;
    c.pragma_update(None, "synchronous", "NORMAL")?;
    c.execute_batch(SCHEMA)?;
    c.execute_batch(crate::inbox::SCHEMA)?;
    // Files from before there was Avro.
    if c.prepare("SELECT avro FROM reading").is_err() {
        // Another program may have been faster.
        let _ = c.execute_batch("ALTER TABLE reading ADD COLUMN avro TEXT NOT NULL DEFAULT ''");
    }
    Ok(c)
}

pub fn enabled(c: &Connection) -> Result<Vec<String>> {
    let mut q = c.prepare("SELECT id FROM services WHERE enabled = 1 ORDER BY id")?;
    let ids = q.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
    Ok(ids)
}

pub fn enable(c: &Connection, id: &str, on: bool) -> Result<()> {
    c.execute(
        "INSERT INTO services (id, enabled, changed_at) VALUES (?1, ?2, ?3)
         ON CONFLICT (id) DO UPDATE SET enabled = ?2, changed_at = ?3",
        params![id, on, now()],
    )?;
    Ok(())
}

/// The same as the master says: which ones, and since when.
pub fn enable_as(c: &Connection, on: &[(String, i64)]) -> Result<()> {
    for id in enabled(c)?.iter().filter(|id| !on.iter().any(|(o, _)| o == *id)) {
        enable(c, id, false)?;
    }
    for (id, since) in on {
        c.execute("INSERT OR REPLACE INTO services (id, enabled, changed_at) VALUES (?1, 1, ?2)", params![id, since])?;
    }
    Ok(())
}

/// Somebody chose to use the design as it is now.
pub fn renew(c: &Connection, id: &str) -> Result<()> {
    renew_as(c, &[(id.to_string(), now())])
}

/// The same as the master says: when somebody last chose the new design.
pub fn renew_as(c: &Connection, asked: &[(String, i64)]) -> Result<()> {
    for (id, at) in asked {
        c.execute("INSERT OR REPLACE INTO renew (id, at) VALUES (?1, ?2)", params![id, at])?;
    }
    Ok(())
}

/// When somebody last chose the new design, if ever.
pub fn renewed_at(c: &Connection, id: &str) -> Result<Option<i64>> {
    Ok(c.query_row("SELECT at FROM renew WHERE id = ?1", [id], |r| r.get(0)).optional()?)
}

/// When it was last switched on or off; now, when it never was.
pub fn switched_at(c: &Connection, id: &str) -> Result<i64> {
    let at = c.query_row("SELECT changed_at FROM services WHERE id = ?1", [id], |r| r.get(0));
    Ok(at.optional()?.unwrap_or_else(now))
}

/// How the running program sees one service.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Status {
    pub id: String,
    /// `ready`, `loading` or `failed`. A service that failed to load again is still `ready`, with
    /// the reason in `message`. On workers it is also `stuck`, `part` when only some of them serve,
    /// or `lost` when none is connected.
    pub state: String,
    pub message: String,
    pub version: String,
    pub biz_date: String,
    pub shared_rows: i64,
    pub loaded_at: Option<i64>,
    pub at: i64,
}

pub fn set_status(c: &Connection, s: &Status) -> Result<()> {
    c.execute(
        "INSERT OR REPLACE INTO status (id, state, message, version, biz_date, shared_rows, loaded_at, at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![s.id, s.state, s.message, s.version, s.biz_date, s.shared_rows, s.loaded_at, now()],
    )?;
    Ok(())
}

pub fn statuses(c: &Connection) -> Result<HashMap<String, Status>> {
    let mut q = c.prepare("SELECT id, state, message, version, biz_date, shared_rows, loaded_at, at FROM status")?;
    let all = q.query_map([], |r| {
        Ok(Status {
            id: r.get(0)?,
            state: r.get(1)?,
            message: r.get(2)?,
            version: r.get(3)?,
            biz_date: r.get(4)?,
            shared_rows: r.get(5)?,
            loaded_at: r.get(6)?,
            at: r.get(7)?,
        })
    })?;
    let mut out = HashMap::new();
    for s in all {
        let s = s?;
        out.insert(s.id.clone(), s);
    }
    Ok(out)
}

pub fn clear_status(c: &Connection, id: &str) -> Result<()> {
    c.execute("DELETE FROM status WHERE id = ?1", [id])?;
    c.execute("DELETE FROM reading WHERE id = ?1", [id])?;
    c.execute("DELETE FROM places WHERE id = ?1", [id])?;
    Ok(())
}

/// How a service is doing on one of its workers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Place {
    pub worker: String,
    /// As in [`Status`]; `lost` when it is not connected.
    pub state: String,
    pub message: String,
}

pub fn set_places(c: &Connection, id: &str, places: &[Place]) -> Result<()> {
    c.execute("INSERT OR REPLACE INTO places (id, places) VALUES (?1, ?2)", params![id, serde_json::to_string(places)?])?;
    Ok(())
}

/// Empty for a service that runs here.
pub fn places(c: &Connection, id: &str) -> Result<Vec<Place>> {
    let text: Option<String> = c.query_row("SELECT places FROM places WHERE id = ?1", [id], |r| r.get(0)).optional()?;
    Ok(text.map_or(Ok(Vec::new()), |t| serde_json::from_str(&t))?)
}

/// How a service that reads messages is getting on.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Reading {
    /// Messages that wait in Kafka; `None` when not known yet.
    pub behind: Option<u64>,
    /// Why it has stopped for the moment.
    pub problem: String,
    /// The topics whose messages are Avro.
    pub avro: BTreeSet<String>,
}

pub fn set_reading(c: &Connection, id: &str, r: &Reading) -> Result<()> {
    c.execute(
        "INSERT OR REPLACE INTO reading (id, behind, problem, at, avro) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![id, r.behind.map(|n| n as i64), r.problem, now(), Vec::from_iter(r.avro.iter().map(String::as_str)).join(" ")],
    )?;
    Ok(())
}

pub fn reading(c: &Connection, id: &str) -> Result<Option<Reading>> {
    let one = c.query_row("SELECT behind, problem, avro FROM reading WHERE id = ?1", [id], |r| {
        let avro: String = r.get(2)?;
        Ok(Reading {
            behind: r.get::<_, Option<i64>>(0)?.map(|n| n as u64),
            problem: r.get(1)?,
            avro: avro.split_whitespace().map(str::to_string).collect(),
        })
    });
    Ok(one.optional()?)
}

/// The program that serves.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Process {
    pub pid: u32,
    /// Which executable it is, to see when a new one has been installed.
    pub build: String,
    pub address: String,
    pub started_at: i64,
    pub beat_at: i64,
}

/// A program that has not been heard of for this long is gone.
pub const GONE_MS: i64 = 15_000;

impl Process {
    pub fn alive(&self) -> bool {
        now() - self.beat_at < GONE_MS
    }
}

pub fn process(c: &Connection) -> Result<Option<Process>> {
    let one = c.query_row("SELECT pid, build, address, started_at, beat_at FROM process", [], |r| {
        Ok(Process { pid: r.get(0)?, build: r.get(1)?, address: r.get(2)?, started_at: r.get(3)?, beat_at: r.get(4)? })
    });
    Ok(one.optional()?)
}

/// Take the place of the program that serves. Refused while another one is alive.
pub fn take_over(c: &mut Connection, p: &Process) -> Result<bool> {
    let t = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    if process(&t)?.is_some_and(|q| q.alive()) {
        return Ok(false);
    }
    t.execute(
        "INSERT OR REPLACE INTO process (one, pid, build, address, started_at, beat_at, stop) VALUES (1, ?1, ?2, ?3, ?4, ?5, 0)",
        params![p.pid, p.build, p.address, p.started_at, p.beat_at],
    )?;
    t.execute_batch("DELETE FROM status; DELETE FROM reading; DELETE FROM places;")?;
    t.commit()?;
    Ok(true)
}

/// Say that the program is alive. Returns whether it was asked to stop, or lost its place.
pub fn beat(c: &Connection, pid: u32) -> Result<bool> {
    let n = c.execute("UPDATE process SET beat_at = ?1 WHERE pid = ?2", params![now(), pid])?;
    if n == 0 {
        return Ok(true);
    }
    Ok(c.query_row("SELECT stop FROM process", [], |r| r.get(0))?)
}

pub fn leave(c: &Connection, pid: u32) -> Result<()> {
    c.execute("DELETE FROM process WHERE pid = ?1", [pid])?;
    c.execute_batch("DELETE FROM status; DELETE FROM reading; DELETE FROM places;")?;
    Ok(())
}

pub fn ask_to_stop(c: &Connection) -> Result<()> {
    c.execute("UPDATE process SET stop = 1", [])?;
    Ok(())
}

/// Calls of one caller to one service in one minute.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Counts {
    pub ok: u64,
    /// Wrong data, 4xx.
    pub refused: u64,
    /// Something wrong here, 5xx.
    pub failed: u64,
    pub busy: u64,
    pub ms_sum: u64,
    pub ms_max: u64,
    pub spread: [u64; SPREAD.len() + 1],
}

impl Counts {
    pub fn add(&mut self, status: u16, ms: u64) {
        match status {
            200..=299 => self.ok += 1,
            429 => self.busy += 1,
            400..=499 => self.refused += 1,
            _ => self.failed += 1,
        }
        self.ms_sum += ms;
        self.ms_max = self.ms_max.max(ms);
        self.spread[SPREAD.iter().position(|end| ms <= *end).unwrap_or(SPREAD.len())] += 1;
    }

    pub fn merge(&mut self, o: &Self) {
        self.ok += o.ok;
        self.refused += o.refused;
        self.failed += o.failed;
        self.busy += o.busy;
        self.ms_sum += o.ms_sum;
        self.ms_max = self.ms_max.max(o.ms_max);
        for (a, b) in self.spread.iter_mut().zip(o.spread) {
            *a += b;
        }
    }

    pub fn calls(&self) -> u64 {
        self.ok + self.refused + self.failed + self.busy
    }

    /// The time that `share` of the calls stayed within, as the end of its group.
    pub fn within(&self, share: f64) -> Option<u64> {
        let all: u64 = self.spread.iter().sum();
        let want = (all as f64 * share).ceil() as u64;
        let mut seen = 0;
        for (i, n) in self.spread.iter().enumerate() {
            seen += n;
            if all > 0 && seen >= want {
                return Some(SPREAD.get(i).map_or(self.ms_max, |end| (*end).min(self.ms_max)));
            }
        }
        None
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Problem {
    pub service: String,
    pub at: i64,
    pub caller: String,
    pub request: String,
    pub status: u16,
    pub code: String,
    pub detail: String,
}

pub type Key = (String, String, i64);

/// Write what was collected since the last time.
pub fn save(c: &mut Connection, counts: &HashMap<Key, Counts>, problems: &[Problem]) -> Result<()> {
    let t = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    for ((service, caller, minute), n) in counts {
        let mut all = n.clone();
        let old = t
            .query_row(
                "SELECT ok, refused, failed, busy, ms_sum, ms_max, spread FROM minutes WHERE service = ?1 AND minute = ?2 AND caller = ?3",
                params![service, minute, caller],
                read_counts,
            )
            .optional()?;
        if let Some(old) = old {
            all.merge(&old);
        }
        t.execute(
            "INSERT OR REPLACE INTO minutes (service, caller, minute, ok, refused, failed, busy, ms_sum, ms_max, spread)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                service, caller, minute, all.ok as i64, all.refused as i64, all.failed as i64, all.busy as i64,
                all.ms_sum as i64, all.ms_max as i64, serde_json::to_string(&all.spread)?
            ],
        )?;
    }
    for p in problems {
        t.execute(
            "INSERT INTO problems (service, at, caller, request, status, code, detail) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![p.service, p.at, p.caller, p.request, p.status, p.code, p.detail],
        )?;
    }
    t.commit()?;
    Ok(())
}

pub fn clean(c: &Connection) -> Result<()> {
    c.execute("DELETE FROM minutes WHERE minute < ?1", [now() / 60_000 - KEEP_DAYS * 1440])?;
    c.execute("DELETE FROM problems WHERE id <= (SELECT max(id) FROM problems) - ?1", [KEEP_PROBLEMS])?;
    let old = now() - KEEP_DAYS * 86_400_000;
    // The last load of a group says what has been taken already.
    c.execute(
        "DELETE FROM loads WHERE created_at < ?1 AND state IN ('done', 'failed')
         AND id < (SELECT max(id) FROM loads AS l WHERE l.service = loads.service AND l.grp = loads.grp)",
        [old],
    )?;
    Ok(())
}

fn read_counts(r: &rusqlite::Row) -> rusqlite::Result<Counts> {
    let n = |i: usize| r.get::<_, i64>(i).map(|v| v as u64);
    let spread: String = r.get(6)?;
    let spread = serde_json::from_str(&spread).unwrap_or_default();
    Ok(Counts { ok: n(0)?, refused: n(1)?, failed: n(2)?, busy: n(3)?, ms_sum: n(4)?, ms_max: n(5)?, spread })
}

/// The minutes from `from` on, with all callers together.
pub fn minutes(c: &Connection, service: &str, from: i64) -> Result<Vec<(i64, Counts)>> {
    let mut q = c.prepare(
        "SELECT ok, refused, failed, busy, ms_sum, ms_max, spread, minute FROM minutes WHERE service = ?1 AND minute >= ?2 ORDER BY minute",
    )?;
    let rows = q.query_map(params![service, from], |r| Ok((r.get(7)?, read_counts(r)?)))?;
    let mut out: Vec<(i64, Counts)> = Vec::new();
    for row in rows {
        let (minute, n) = row?;
        match out.last_mut() {
            Some((m, all)) if *m == minute => all.merge(&n),
            _ => out.push((minute, n)),
        }
    }
    Ok(out)
}

/// The latest problems, newest first.
pub fn problems(c: &Connection, service: &str, limit: usize) -> Result<Vec<Problem>> {
    let mut q = c.prepare(
        "SELECT service, at, caller, request, status, code, detail FROM problems WHERE service = ?1 ORDER BY id DESC LIMIT ?2",
    )?;
    let rows = q.query_map(params![service, limit as i64], |r| {
        Ok(Problem {
            service: r.get(0)?,
            at: r.get(1)?,
            caller: r.get(2)?,
            request: r.get(3)?,
            status: r.get(4)?,
            code: r.get(5)?,
            detail: r.get(6)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_of_a_minute_add_up() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = open(dir.path()).unwrap();
        let mut n = Counts::default();
        n.add(200, 8);
        n.add(200, 40);
        n.add(422, 9);
        let key = |caller: &str, m| ("s".to_string(), caller.to_string(), m);
        save(&mut c, &HashMap::from([(key("A", 5), n.clone()), (key("B", 5), n.clone())]), &[]).unwrap();
        save(&mut c, &HashMap::from([(key("A", 5), n.clone()), (key("A", 6), n)]), &[]).unwrap();
        let all = minutes(&c, "s", 0).unwrap();
        assert_eq!(all.iter().map(|(m, n)| (*m, n.ok, n.refused, n.ms_max)).collect::<Vec<_>>(), [(5, 6, 3, 40), (6, 2, 1, 40)]);
        assert_eq!((all[0].1.within(0.5), all[0].1.within(0.95)), (Some(10), Some(40)));
        assert_eq!(minutes(&c, "s", 6).unwrap().len(), 1);
    }

    #[test]
    fn only_one_program_serves() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = open(dir.path()).unwrap();
        let p = |pid, beat_at| Process { pid, build: "b".into(), address: "a".into(), started_at: now(), beat_at };
        assert!(take_over(&mut c, &p(1, now())).unwrap());
        assert!(!take_over(&mut c, &p(2, now())).unwrap());
        assert!(!beat(&c, 1).unwrap());
        ask_to_stop(&c).unwrap();
        assert!(beat(&c, 1).unwrap() && beat(&c, 2).unwrap());
        leave(&c, 1).unwrap();
        assert!(take_over(&mut c, &p(2, now() - GONE_MS)).unwrap());
        assert!(take_over(&mut c, &p(3, now())).unwrap(), "the other one is gone");
    }
}
