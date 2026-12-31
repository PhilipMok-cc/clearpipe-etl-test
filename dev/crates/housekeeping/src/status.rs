//! How the backups and the cleaning of a project went, in `.clearpipe/housekeeping.json`. It belongs
//! to this copy of the project, so it is not in a backup.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::{DateTime, Local, NaiveDate};
use serde::{Deserialize, Serialize};

const FILE: &str = ".clearpipe/housekeeping.json";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Status {
    /// Tells the backups of this project from others in the same folder.
    pub id: String,
    /// Since when old records may be deleted without asking.
    pub cleans_since: Option<DateTime<Local>>,
    /// The last time that the automatic work began.
    pub tried_at: Option<DateTime<Local>>,
    /// It has not ended yet, or it was cut off.
    pub at_work: bool,
    pub backup_at: Option<DateTime<Local>>,
    pub backup: Option<PathBuf>,
    pub cleaned_at: Option<DateTime<Local>>,
    /// What went wrong the last time.
    pub problem: Option<String>,
    /// The day on which people were last told about a problem that still exists.
    pub told_on: Option<NaiveDate>,
    /// People were told that the first cleaning waits for them.
    pub told_waiting: bool,
    /// A backup that is not finished. When nobody works on it any more, it is of no use.
    pub writing: Option<PathBuf>,
    /// The folder of the backups, when the last one in it was on another disk than the project.
    pub own_disk: Option<PathBuf>,
}

impl Status {
    pub fn read(root: &Path) -> Result<Self> {
        let path = root.join(FILE);
        match fs::read(&path) {
            Ok(b) => serde_json::from_slice(&b).with_context(|| format!("cannot read '{}'; delete it to begin anew: automatic cleaning then has to be confirmed again", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("cannot read '{}'", path.display())),
        }
    }

    pub(crate) fn write(&self, root: &Path) -> Result<()> {
        let path = root.join(FILE);
        let part = path.with_extension("json.part");
        fs::write(&part, serde_json::to_vec_pretty(self)?).and_then(|_| fs::rename(&part, &path)).with_context(|| format!("cannot write '{}'", path.display()))
    }

    pub(crate) fn change<T>(root: &Path, how: impl FnOnce(&mut Self) -> T) -> Result<T> {
        let mut s = Self::read(root)?;
        let out = how(&mut s);
        s.write(root)?;
        Ok(out)
    }

    /// The number of this copy of the project, made at the first need.
    pub(crate) fn own_id(root: &Path) -> Result<String> {
        let s = Self::read(root)?;
        if !s.id.is_empty() {
            return Ok(s.id);
        }
        let mut b = [0u8; 8];
        getrandom::fill(&mut b).map_err(|e| anyhow::anyhow!("no random number: {e}"))?;
        Self::change(root, |s| {
            s.id = hex::encode(b);
            s.id.clone()
        })
    }
}
