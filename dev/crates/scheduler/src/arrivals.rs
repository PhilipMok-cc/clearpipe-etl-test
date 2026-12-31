//! Files that a job waits for on S3 or SFTP. A server can be slow or away, and a round of the
//! master must not wait for it: a round only takes the last answer, and a thread of its own asks
//! for the next one.

use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{anyhow, Result};
use connectors::remote::{Arrival, Remote};
use ir::FileServer;

/// Nobody waits for the file any more; what was seen says nothing about the next one of that name.
const FORGET_MS: i64 = 60_000;
/// "It is there" is about now, and may be used once more by another job, but not later.
const FRESH_MS: i64 = 5_000;
/// The longest pause after a server could not be reached. Too many refused logins can lock a user out.
const LONGEST_PAUSE_MS: i64 = 600_000;
const PATIENCE: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    NotAsked,
    Missing,
    /// It is there, but could still be on its way.
    Growing,
    Here,
}

#[derive(Default)]
struct Server {
    /// A thread is asking this server; there is one at a time.
    busy: bool,
    files: HashMap<String, Seen>,
    /// It could not be reached: why, how often in a row, and when to try again.
    trouble: Option<String>,
    failures: u32,
    next_at: i64,
}

struct Seen {
    asked_at: i64,
    looked_at: Option<i64>,
    /// Size and time of an unmarked file, and since when they have been the same.
    stamp: Option<(String, i64)>,
    answer: Result<Answer, String>,
}

impl Seen {
    fn new(now: i64) -> Self {
        Self { asked_at: now, looked_at: None, stamp: None, answer: Ok(Answer::NotAsked) }
    }

    fn is_due(&self, now: i64, every_ms: i64) -> bool {
        let wait = if self.answer == Ok(Answer::Here) { FRESH_MS } else { every_ms };
        self.looked_at.is_none_or(|at| now - at >= wait)
    }

    fn note(&mut self, found: Result<Arrival>, now: i64, quiet_ms: i64) {
        self.looked_at = Some(now);
        let stamp = self.stamp.take();
        self.answer = match found {
            Err(e) => Err(format!("{e:#}")),
            Ok(Arrival::Missing) => Ok(Answer::Missing),
            Ok(Arrival::Complete) => Ok(Answer::Here),
            // The clock of the server may be wrong, so only what changes between two looks counts.
            Ok(Arrival::Unmarked(seen)) => {
                let since = stamp.filter(|(was, _)| *was == seen).map_or(now, |(_, since)| since);
                self.stamp = Some((seen, since));
                Ok(if now - since >= quiet_ms { Answer::Here } else { Answer::Growing })
            }
        };
    }
}

#[derive(Clone, Default)]
pub struct Arrivals(Arc<Mutex<HashMap<String, Server>>>);

impl Arrivals {
    fn servers(&self) -> MutexGuard<'_, HashMap<String, Server>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// What is known about `path`. Never waits; asks the server again when `every_ms` is over.
    pub fn look(&self, server: &FileServer, path: &str, every_ms: i64, quiet_ms: i64) -> Result<Answer> {
        let now = crate::master::now_ms();
        let mut all = self.servers();
        let s = all.entry(server.name.clone()).or_default();
        s.files.retain(|_, f| now - f.asked_at <= FORGET_MS);
        let f = s.files.entry(path.to_string()).or_insert_with(|| Seen::new(now));
        f.asked_at = now;
        let due = f.is_due(now, every_ms);
        let answer = match &f.answer {
            Ok(Answer::Here) if due => Ok(Answer::NotAsked),
            a => a.clone(),
        };
        if due && !s.busy && now >= s.next_at {
            s.busy = true;
            let (me, server) = (self.clone(), server.clone());
            std::thread::spawn(move || me.ask(&server, every_ms, quiet_ms));
        }
        match &s.trouble {
            Some(e) => Err(anyhow!("{e}")),
            None => answer.map_err(|e| anyhow!("{e}")),
        }
    }

    fn ask(&self, server: &FileServer, every_ms: i64, quiet_ms: i64) {
        let run = || -> Result<()> {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
            rt.block_on(self.ask_all(server, every_ms, quiet_ms))
        };
        let done = catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|_| Err(anyhow!("looking for the file stopped unexpectedly")));
        let mut all = self.servers();
        let s = all.entry(server.name.clone()).or_default();
        s.busy = false;
        match done {
            Ok(()) => (s.trouble, s.failures) = (None, 0),
            Err(e) => {
                s.trouble = Some(format!("{e:#}"));
                s.next_at = crate::master::now_ms() + (every_ms << s.failures.min(10)).min(LONGEST_PAUSE_MS.max(every_ms));
                s.failures += 1;
            }
        }
    }

    /// Everything that is due, over one connection.
    async fn ask_all(&self, server: &FileServer, every_ms: i64, quiet_ms: i64) -> Result<()> {
        let silent = || anyhow!("connection '{}' does not answer", server.name);
        let remote = tokio::time::timeout(PATIENCE, Remote::connect(server)).await.map_err(|_| silent())??;
        loop {
            let now = crate::master::now_ms();
            let next = {
                let mut all = self.servers();
                let files = all.entry(server.name.clone()).or_default().files.iter();
                files.filter(|(_, f)| f.is_due(now, every_ms)).map(|(p, _)| p.clone()).next()
            };
            let Some(path) = next else { return Ok(()) };
            let found = tokio::time::timeout(PATIENCE, remote.arrival(&path)).await.map_err(|_| silent())?;
            if let Some(f) = self.servers().get_mut(&server.name).and_then(|s| s.files.get_mut(&path)) {
                f.note(found, crate::master::now_ms(), quiet_ms);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_without_a_marker_has_to_stay_the_same() {
        let size = |s: &str| Ok(Arrival::Unmarked(s.to_string()));
        let mut f = Seen::new(0);
        assert!(f.is_due(0, 30));
        for (at, found, answer) in [
            (0, size("1"), Answer::Growing),
            (30, size("2"), Answer::Growing),
            (60, Ok(Arrival::Missing), Answer::Missing),
            (90, size("2"), Answer::Growing),
            (110, size("2"), Answer::Growing),
            (120, size("2"), Answer::Here),
            (150, Ok(Arrival::Complete), Answer::Here),
        ] {
            f.note(found, at, 30);
            assert_eq!(f.answer, Ok(answer), "at {at}");
        }
        f.note(Err(anyhow!("away")), 160, 30);
        assert_eq!(f.answer, Err("away".to_string()));
        assert!(!f.is_due(180, 30) && f.is_due(190, 30));
    }

    #[test]
    fn a_server_that_is_away_is_left_alone_for_longer_each_time() {
        // Nothing listens on this port.
        let server = FileServer {
            name: "gone".into(),
            kind: ir::FileServerKind::Sftp { host: "127.0.0.1".into(), port: 1, host_key: None, key_file: None },
            user: Some("u".into()),
            secret_env: "CLEARPIPE_NOT_SET".into(),
            ca_file: None,
            tls: None,
        };
        let a = Arrivals::default();
        assert_eq!(a.look(&server, "x.csv", 20, 0).unwrap(), Answer::NotAsked);
        let failures = || a.servers()["gone"].failures;
        let started = std::time::Instant::now();
        while failures() < 3 && started.elapsed() < Duration::from_secs(20) {
            let _ = a.look(&server, "x.csv", 20, 0);
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(failures() >= 3);
        assert!(started.elapsed() >= Duration::from_millis(20 + 40), "it was asked again too soon");
        assert!(a.look(&server, "x.csv", 20, 0).unwrap_err().to_string().contains("connection 'gone'"));
    }
}
