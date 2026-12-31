//! How far a run has got, and a way to ask it to stop. Shared between the run and its watcher.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};

pub(crate) const STOPPED: &str = "STOPPED: the run was stopped on request, nothing was published";

#[derive(Debug, Default)]
pub struct Progress {
    stage: Mutex<String>,
    step: AtomicUsize,
    steps: AtomicUsize,
    rows: AtomicU64,
    /// Rows of a file that is read while this node works on them.
    read: AtomicU64,
    stop: AtomicBool,
    /// Folders with rows that wait on disk, only of use to this run.
    folders: Mutex<Vec<PathBuf>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// The node being computed, its place in the order (from 1) and the number of nodes.
    pub stage: String,
    pub step: usize,
    pub steps: usize,
    /// Rows this node has produced so far, or read if that is more.
    pub rows: u64,
}

impl Progress {
    /// Ask the run to stop. It does so before the next batch of rows; publishing is not affected.
    pub fn stop(&self) {
        self.stop.store(true, Relaxed);
    }

    pub fn stopped(&self) -> bool {
        self.stop.load(Relaxed)
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            stage: self.stage.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            step: self.step.load(Relaxed),
            steps: self.steps.load(Relaxed),
            rows: self.rows.load(Relaxed).max(self.read.load(Relaxed)),
        }
    }

    /// Take over what a run in another program tells.
    pub fn set(&self, s: Snapshot) {
        *self.stage.lock().unwrap_or_else(|e| e.into_inner()) = s.stage;
        self.step.store(s.step, Relaxed);
        self.steps.store(s.steps, Relaxed);
        self.rows.store(s.rows, Relaxed);
    }

    pub(crate) fn uses(&self, folder: &Path) {
        self.folders.lock().unwrap_or_else(|e| e.into_inner()).push(folder.to_path_buf());
    }

    pub(crate) fn folders(&self) -> Vec<PathBuf> {
        self.folders.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn enter(&self, stage: &str, step: usize, steps: usize) -> Result<()> {
        *self.stage.lock().unwrap_or_else(|e| e.into_inner()) = stage.to_string();
        self.step.store(step, Relaxed);
        self.steps.store(steps, Relaxed);
        self.rows.store(0, Relaxed);
        self.read.store(0, Relaxed);
        self.check()
    }

    pub(crate) fn add_rows(&self, n: u64) -> Result<()> {
        self.rows.fetch_add(n, Relaxed);
        self.check()
    }

    pub(crate) fn add_read(&self, n: u64) -> Result<()> {
        self.read.fetch_add(n, Relaxed);
        self.check()
    }

    fn check(&self) -> Result<()> {
        if self.stopped() {
            bail!(STOPPED);
        }
        Ok(())
    }
}
