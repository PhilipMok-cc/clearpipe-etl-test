//! The folder of a dimension for whoever copies it or takes old inputs out of it.

use std::collections::BTreeMap;
use std::fs::{self, File, TryLockError};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

/// Is there a dimension in this folder?
pub fn is_there(dir: &Path) -> bool {
    dir.join("active.parquet").is_file()
}

/// Runs of a backfill follow each other at once: to get in between, one has to look often.
const SHORT: Duration = Duration::from_millis(10);

/// No run works with the dimension for as long as this is kept.
pub struct Held(#[allow(dead_code)] File);

/// Wait until no run works with the dimension. `None` when one still does after `most`.
pub fn hold(dir: &Path, most: Duration) -> Result<Option<Held>> {
    let path = dir.join(".lock");
    // Not append: Windows only locks a file that is open for writing anywhere in it.
    let file = File::options().create(true).truncate(false).write(true).open(&path).with_context(|| format!("cannot open '{}'", path.display()))?;
    let start = Instant::now();
    loop {
        match file.try_lock() {
            Ok(()) => break,
            Err(TryLockError::WouldBlock) if start.elapsed() < most => std::thread::sleep(SHORT),
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(e)) => return Err(e).with_context(|| format!("cannot lock '{}'", path.display())),
        }
    }
    // What the next run would do first: a run that was cut off may have changed only some of the files.
    super::undo_unfinished_publish(dir)?;
    Ok(Some(Held(file)))
}

/// The days that were applied, the oldest first. Empty for a dimension from before days were written down.
pub fn days(dir: &Path) -> Result<Vec<NaiveDate>> {
    let path = dir.join("active.parquet");
    let read = || -> Result<Vec<NaiveDate>> {
        let reader = SerializedFileReader::new(File::open(&path)?)?;
        let all = reader.metadata().file_metadata().key_value_metadata();
        let days = all.and_then(|a| a.iter().find(|e| e.key == super::DAYS_META)?.value.clone()).unwrap_or_default();
        days.split(',').filter(|d| !d.is_empty()).map(|d| Ok(d.parse()?)).collect()
    };
    let mut days = read().with_context(|| format!("cannot read '{}'", path.display()))?;
    days.sort();
    Ok(days)
}

/// The files that make up the dimension, without the saved inputs.
pub fn files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut out: Vec<PathBuf> = names(dir)?.into_iter().filter(|n| n == "active.parquet" || dated(n, "history_").is_some()).map(|n| dir.join(n)).collect();
    if !out.contains(&dir.join("active.parquet")) {
        bail!("'{}' has no active.parquet", dir.display());
    }
    out.sort();
    Ok(out)
}

/// The saved input of each day.
pub fn inputs(dir: &Path) -> Result<BTreeMap<NaiveDate, PathBuf>> {
    let dir = dir.join("_inputs");
    Ok(names(&dir)?.into_iter().filter_map(|n| Some((dated(&n, "")?, dir.join(n)))).collect())
}

/// Only names that a run writes.
fn dated(name: &str, start: &str) -> Option<NaiveDate> {
    let day = name.strip_prefix(start)?.strip_suffix(".parquet")?;
    day.parse().ok().filter(|d: &NaiveDate| d.format("%Y-%m-%d").to_string() == day)
}

fn names(dir: &Path) -> Result<Vec<String>> {
    match fs::read_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e).with_context(|| format!("cannot read '{}'", dir.display())),
        Ok(all) => all.map(|e| Ok(e?)).filter_map(|e: Result<fs::DirEntry>| match e {
            Ok(e) if e.file_type().is_ok_and(|t| t.is_file()) => Some(Ok(e.file_name().to_string_lossy().into_owned())),
            Ok(_) => None,
            Err(e) => Some(Err(e)),
        }).collect(),
    }
}
