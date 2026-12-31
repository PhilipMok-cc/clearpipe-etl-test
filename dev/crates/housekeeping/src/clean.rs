//! Old records: bad rows, logs, the details of finished runs, and the saved inputs of dimensions.
//! Only files whose place and name ClearPipe gave them are touched.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};
use chrono::{Days, Local, NaiveDate};
use engine::dimension;
use rusqlite::{params, Connection};

use crate::{size_text, turn, Place, Status};

/// What is old, or what was deleted.
#[derive(Debug, Default)]
pub struct Report {
    pub kinds: Vec<Kind>,
    pub dimensions: Vec<Dimension>,
    /// What was left alone this time, and why.
    pub skipped: Vec<String>,
}

#[derive(Debug)]
pub struct Kind {
    pub name: &'static str,
    pub keep: Option<u32>,
    pub count: usize,
    pub bytes: u64,
    /// `None` for a count that is not one of files.
    pub oldest: Option<NaiveDate>,
}

#[derive(Debug)]
pub struct Dimension {
    pub dir: PathBuf,
    pub count: usize,
    pub bytes: u64,
    /// The first day that can still be run again afterwards.
    pub from: NaiveDate,
}

impl Report {
    pub fn is_empty(&self) -> bool {
        self.kinds.iter().all(|k| k.count == 0) && self.dimensions.is_empty()
    }

    /// `done`: it has been deleted.
    pub fn lines(&self, done: bool) -> Vec<String> {
        let mut out = Vec::new();
        for k in &self.kinds {
            let keep = k.keep.map_or("kept forever".to_string(), |d| format!("kept for {d} days"));
            out.push(match (k.count, k.oldest) {
                (0, _) => format!("{} ({keep}): nothing {}", k.name, if done { "deleted" } else { "to delete" }),
                (n, Some(oldest)) => format!("{} ({keep}): {n} files, {}, the oldest of {oldest}", k.name, size_text(k.bytes)),
                (n, None) => format!("{} ({keep}): of {n} runs; which day ran when and how it ended is kept", k.name),
            });
        }
        for d in &self.dimensions {
            out.push(format!(
                "  {}: {} days, {}; {} the first day that can be run again {} {}",
                d.dir.display(),
                d.count,
                size_text(d.bytes),
                if done { "now" } else { "after that" },
                if done { "is" } else { "will be" },
                d.from
            ));
        }
        out.extend(self.skipped.iter().map(|s| format!("left alone: {s}")));
        out
    }
}

/// What would be deleted now. Nothing is changed.
pub fn look(p: &Place) -> Result<Report> {
    go(p, false)
}

/// Delete it. When cleaning is automatic in this project, it goes on every day from now on.
pub fn clean(p: &Place) -> Result<Report> {
    let _turn = turn(&p.root)?;
    clean_now(p, true)
}

pub(crate) fn clean_now(p: &Place, confirmed: bool) -> Result<Report> {
    let done = go(p, true)?;
    Status::change(&p.root, |s| {
        s.cleaned_at = Some(Local::now());
        if confirmed && p.settings().enabled {
            s.cleans_since.get_or_insert_with(Local::now);
        }
    })?;
    Ok(done)
}

fn go(p: &Place, delete: bool) -> Result<Report> {
    let keep = &p.settings().keep;
    let mut out = Report::default();

    let mut files = Vec::new();
    if let Some(before) = keep.rejects.and_then(ago) {
        for dir in list(&p.root.join(".clearpipe").join("rejects"), true)? {
            files.extend(old(list(&dir, false)?, before, is_reject));
        }
    }
    out.kinds.push(kind("Bad rows", keep.rejects, files, delete)?);

    let db = p.project.settings.state_file.is_file().then(|| scheduler::state::open(&p.project.settings.state_file)).transpose()?;
    let mut files = Vec::new();
    if let (Some(before), Some(db)) = (keep.logs.and_then(ago), &db) {
        let all = old(list(&p.project.settings.state_file.with_file_name("logs"), false)?, before, |n| batch_of(n).is_some());
        for f in all {
            // Of a run that waits for a person, everything stays.
            if batch_of(&f.name).map_or(Ok(false), |b| is_over(db, b))? {
                files.push(f);
            }
        }
    }
    out.kinds.push(kind("Logs of scripts", keep.logs, files, delete)?);

    let days = shared_log_days(p);
    let mut files = Vec::new();
    if let Some(before) = days.and_then(ago) {
        files = old(list(&p.home.join("logs"), false)?, before, is_program_log);
    }
    out.kinds.push(kind("Logs of ClearPipe", days, files, delete)?);

    let mut runs = Vec::new();
    if let (Some(before), Some(db)) = (keep.run_details.and_then(ago), &db) {
        runs = old_runs(db, before)?;
    }
    out.kinds.push(Kind { name: "Details of finished runs", keep: keep.run_details, count: runs.len(), bytes: 0, oldest: None });
    if let (true, Some(mut db)) = (delete, db) {
        forget(&mut db, &runs)?;
    }

    let mut inputs = Kind { name: "Daily inputs of SCD2 dimensions", keep: keep.scd2_inputs, count: 0, bytes: 0, oldest: None };
    if let Some(days) = keep.scd2_inputs {
        for dir in p.dimensions()?.0 {
            match dimension_inputs(&dir, days, p.today(), delete) {
                Ok(Some((d, oldest))) => {
                    inputs.count += d.count;
                    inputs.bytes += d.bytes;
                    inputs.oldest = Some(inputs.oldest.map_or(oldest, |o| o.min(oldest)));
                    out.dimensions.push(d);
                }
                Ok(None) => {}
                // One that is in use or damaged does not keep the others from being cleaned.
                Err(e) => out.skipped.push(format!("the dimension '{}': {e:#}", dir.display())),
            }
        }
    }
    out.kinds.push(inputs);
    Ok(out)
}

struct Found {
    path: PathBuf,
    name: String,
    bytes: u64,
    changed: SystemTime,
}

fn ago(days: u32) -> Option<SystemTime> {
    SystemTime::now().checked_sub(Duration::from_secs(u64::from(days) * 24 * 3600))
}

/// The files in a folder, or the folders in it. No links.
fn list(dir: &Path, folders: bool) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    match fs::read_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("cannot read '{}'", dir.display())),
        Ok(all) => {
            for e in all {
                let e = e?;
                if e.file_type().is_ok_and(|t| if folders { t.is_dir() } else { t.is_file() }) {
                    out.push(e.path());
                }
            }
        }
    }
    out.sort();
    Ok(out)
}

fn old(files: Vec<PathBuf>, before: SystemTime, ours: impl Fn(&str) -> bool) -> Vec<Found> {
    let look = |path: PathBuf| {
        let name = path.file_name()?.to_str().filter(|n| ours(n))?.to_string();
        let m = fs::symlink_metadata(&path).ok()?;
        let changed = m.modified().ok().filter(|t| *t < before)?;
        Some(Found { path, name, bytes: m.len(), changed })
    };
    files.into_iter().filter_map(look).collect()
}

fn kind(name: &'static str, keep: Option<u32>, files: Vec<Found>, delete: bool) -> Result<Kind> {
    let oldest = files.iter().map(|f| f.changed).min().map(|t| chrono::DateTime::<Local>::from(t).date_naive());
    let k = Kind { name, keep, count: files.len(), bytes: files.iter().map(|f| f.bytes).sum(), oldest };
    if delete {
        for f in files {
            remove(&f.path)?;
        }
    }
    Ok(k)
}

fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e).with_context(|| format!("cannot delete '{}'", path.display())),
        _ => Ok(()),
    }
}

/// `<node>.<run>.csv`
fn is_reject(name: &str) -> bool {
    name.strip_suffix(".csv").and_then(|n| n.split_once('.')).is_some_and(|(a, b)| !a.is_empty() && !b.is_empty())
}

/// `clearpipe-2026-12-31.log`
fn is_program_log(name: &str) -> bool {
    name.strip_prefix("clearpipe-").and_then(|n| n.strip_suffix(".log")).is_some_and(|d| d.len() == 10 && d.parse::<NaiveDate>().is_ok())
}

/// `<run>-<job>-<attempt>.log`
fn batch_of(name: &str) -> Option<i64> {
    let mut parts = name.strip_suffix(".log")?.splitn(2, '-');
    let (run, rest) = (parts.next()?, parts.next()?);
    rest.rsplit_once('-').filter(|(job, n)| !job.is_empty() && n.parse::<u32>().is_ok())?;
    run.parse().ok()
}

fn is_over(db: &Connection, batch: i64) -> Result<bool> {
    Ok(db.query_row("SELECT NOT EXISTS (SELECT 1 FROM batches WHERE id = ?1 AND status NOT IN ('done', 'skipped'))", [batch], |r| r.get(0))?)
}

/// The home folder has one log for all its projects, so the longest time of those that clean counts.
fn shared_log_days(p: &Place) -> Option<u32> {
    let env = &p.project.settings.env;
    let others = p.others.iter().filter(|o| **o != p.root).filter_map(|o| ir::ProjectDefaults::load_from_dir(o).ok());
    let mut most = p.settings().keep.logs?;
    for d in others {
        let own = d.housekeeping.of(env);
        if own.enabled {
            most = most.max(own.keep.logs?);
        }
    }
    Some(most)
}

const DETAILS: [&str; 4] = ["events", "attempts", "conditions", "alerts"];

fn old_runs(db: &Connection, before: SystemTime) -> Result<Vec<i64>> {
    let before = before.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
    let any: Vec<String> = DETAILS.iter().map(|t| format!("EXISTS (SELECT 1 FROM {t} WHERE batch_id = b.id)")).collect();
    let sql = format!("SELECT id FROM batches b WHERE status IN ('done', 'skipped') AND COALESCE(ended_at, created_at) < ?1 AND ({}) ORDER BY id", any.join(" OR "));
    let mut q = db.prepare(&sql)?;
    let all = q.query_map([before], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
    Ok(all)
}

/// A few at a time, so that the scheduler never waits long.
fn forget(db: &mut Connection, runs: &[i64]) -> Result<()> {
    for some in runs.chunks(100) {
        let tx = scheduler::state::begin(db)?;
        for id in some {
            for t in DETAILS {
                // Somebody may have started it again since it was looked at.
                tx.execute(&format!("DELETE FROM {t} WHERE batch_id = ?1 AND EXISTS (SELECT 1 FROM batches WHERE id = ?1 AND status IN ('done', 'skipped'))"), params![id])?;
            }
        }
        tx.commit()?;
    }
    Ok(())
}

/// The inputs from before `days` days before the newest day of the dimension, and the oldest of them.
fn dimension_inputs(dir: &Path, days: u32, today: NaiveDate, delete: bool) -> Result<Option<(Dimension, NaiveDate)>> {
    let _held = match delete {
        true => Some(dimension::hold(dir, Duration::ZERO)?.context("a run is using it; it is tried again the next time")?),
        false => None,
    };
    // A mistyped day in the future must not make everything else old.
    let Some(newest) = dimension::days(dir)?.into_iter().rfind(|d| *d <= today) else { return Ok(None) };
    let Some(first) = newest.checked_sub_days(Days::new(days.into())) else { return Ok(None) };
    let (gone, stays): (Vec<_>, Vec<_>) = dimension::inputs(dir)?.into_iter().partition(|(d, _)| *d < first);
    let Some(oldest) = gone.first().map(|g| g.0) else { return Ok(None) };
    let bytes = gone.iter().filter_map(|(_, f)| f.metadata().ok()).map(|m| m.len()).sum();
    if delete {
        // The oldest first: what is left can then always be run again from some day on.
        for (_, f) in &gone {
            remove(f)?;
        }
    }
    Ok(Some((Dimension { dir: dir.to_path_buf(), count: gone.len(), bytes, from: stays.first().map_or(first, |s| s.0) }, oldest)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_names_that_clearpipe_gives_are_known() {
        assert!(is_reject("src.run_1.csv") && !is_reject("customers.csv") && !is_reject("src.run.csv.gz"));
        assert!(is_program_log("clearpipe-2026-12-31.log") && !is_program_log("clearpipe-old.log") && !is_program_log("nginx.log"));
        assert_eq!(batch_of("12-load-a-2.log"), Some(12));
        assert_eq!([batch_of("notes.log"), batch_of("12-load.log"), batch_of("12-load-x.log"), batch_of("12-a-1.txt")], [None; 4]);
    }
}
