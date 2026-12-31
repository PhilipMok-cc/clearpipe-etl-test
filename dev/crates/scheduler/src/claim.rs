//! Which master works on a project, written in the project folder. The lock next to the state file
//! keeps out a second master with the same state. Two masters with different state files, on one
//! machine or on two that share the folder, would both run every schedule; this keeps them apart.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

const FILE: &str = "master.json";
const RENEW_EVERY: Duration = Duration::from_secs(3);
/// A claim that did not change for this long belongs to a master that is gone.
const GONE: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Note {
    machine: String,
    state_file: PathBuf,
    /// Changes with every renewal. Clocks of two machines differ, so it is only compared with itself.
    beat: i64,
}

impl Note {
    fn same_master(&self, other: &Note) -> bool {
        self.machine == other.machine && self.state_file == other.state_file
    }
}

/// Another master works on this project.
#[derive(Debug)]
pub struct Taken {
    machine: String,
    state_file: PathBuf,
}

impl std::fmt::Display for Taken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ClearPipe on the machine “{}” is in charge of this project with the state file {}, which is not the one used here. Both together would run schedules twice, so this one stops. Stop the other one first, or use the same state_file in clearpipe.toml [scheduler]",
            self.machine,
            self.state_file.display()
        )
    }
}

impl std::error::Error for Taken {}

/// Held for as long as this is the master.
pub struct Claim(Mine);

struct Mine {
    file: PathBuf,
    note: Note,
    renewed: Instant,
}

impl Claim {
    /// Only while holding the lock of `state_file`. When there is a claim of another master, this
    /// waits to see whether that one is still alive.
    pub fn take(root: &Path, state_file: &Path) -> Result<Self> {
        fs::create_dir_all(root.join(".clearpipe"))?;
        let me = Mine::new(root, state_file);
        loop {
            me.wait()?;
            if me.read().is_some() {
                // What this one left after a crash.
                me.write()?;
                return Ok(Self(me));
            }
            // Two that start together: only one can make the file.
            match fs::File::options().write(true).create_new(true).open(&me.file) {
                Ok(mut f) => {
                    f.write_all(&serde_json::to_vec(&me.note)?)?;
                    return Ok(Self(me));
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e).with_context(|| format!("Cannot write {}", me.file.display())),
            }
        }
    }

    /// Only look whether another master is alive.
    pub fn check(root: &Path, state_file: &Path) -> Result<()> {
        Mine::new(root, state_file).wait()
    }

    /// Say that this master is still there. An error when another one has taken over.
    pub fn renew(&mut self) -> Result<()> {
        let me = &mut self.0;
        if me.renewed.elapsed() < RENEW_EVERY {
            return Ok(());
        }
        if let Some(n) = me.read().filter(|n| !n.same_master(&me.note)) {
            return Err(n.taken().into());
        }
        me.note.beat = beat();
        me.write()?;
        me.renewed = Instant::now();
        Ok(())
    }
}

impl Mine {
    fn new(root: &Path, state_file: &Path) -> Self {
        let state_file = ir::canonical(state_file).unwrap_or_else(|_| state_file.to_path_buf());
        let note = Note { machine: crate::fleet::host_name(), state_file, beat: beat() };
        Self { file: root.join(".clearpipe").join(FILE), note, renewed: Instant::now() }
    }

    /// Until there is no claim, or only one of this master. An error when another master is alive.
    fn wait(&self) -> Result<()> {
        let (first, since) = (self.read(), Instant::now());
        while self.file.exists() {
            match self.read() {
                Some(n) if n.same_master(&self.note) => return Ok(()),
                Some(n) if first.as_ref() != Some(&n) => return Err(n.taken().into()),
                _ if since.elapsed() > GONE => _ = fs::remove_file(&self.file),
                _ => std::thread::sleep(Duration::from_millis(200)),
            }
        }
        Ok(())
    }

    /// `None` as well for one that is being written.
    fn read(&self) -> Option<Note> {
        serde_json::from_slice(&fs::read(&self.file).ok()?).ok()
    }

    fn write(&self) -> Result<()> {
        let part = self.file.with_extension(format!("{}.part", std::process::id()));
        let write = || fs::write(&part, serde_json::to_vec(&self.note)?).and_then(|()| fs::rename(&part, &self.file));
        write().with_context(|| format!("Cannot write {}", self.file.display()))
    }
}

impl Note {
    fn taken(self) -> Taken {
        Taken { machine: self.machine, state_file: self.state_file }
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        if self.0.read().is_some_and(|n| n.same_master(&self.0.note)) {
            let _ = fs::remove_file(&self.0.file);
        }
    }
}

fn beat() -> i64 {
    chrono::Utc::now().timestamp_micros()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_masters_with_different_state_do_not_work_on_one_project() {
        let d = tempfile::tempdir().unwrap();
        let (a, b) = (d.path().join("a.db"), d.path().join("b.db"));
        let mut first = Claim::take(d.path(), &a).unwrap();
        let alive = std::thread::scope(|s| {
            let other = s.spawn(|| Claim::take(d.path(), &b).map(|_| ()));
            while !other.is_finished() {
                first.renew().unwrap();
                std::thread::sleep(Duration::from_millis(50));
            }
            other.join().unwrap()
        });
        assert!(alive.unwrap_err().is::<Taken>());
        // After a crash the same master goes on at once.
        std::mem::forget(first);
        let start = Instant::now();
        let mut first = Claim::take(d.path(), &a).unwrap();
        assert!(start.elapsed() < Duration::from_secs(2));
        // Another one waits until it is sure, and the first notices if it comes back.
        let second = Claim::take(d.path(), &b).unwrap();
        assert!(start.elapsed() >= GONE);
        assert!(first.renew().unwrap_err().is::<Taken>());
        drop(first);
        assert!(second.0.file.exists(), "only its own claim is taken away");
        drop(second);
        assert!(Claim::take(d.path(), &a).is_ok());
    }
}
