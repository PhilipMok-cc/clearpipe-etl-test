//! `reserve = "09:00-18:00"`: jobs on the machine of a service give way to it at these times.
//!
//! What a service has loaded is in memory already. What it needs on top is room for a computation,
//! so jobs leave that much memory, and they get the processor only when no service wants it.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Result};
use chrono::{NaiveTime, Timelike, Utc};
use connectors::script::{scripts_step_back, step_back};
use ir::ProjectDefaults;

use crate::def;
use crate::settings::Settings;

const LOOK_EVERY: Duration = Duration::from_secs(30);
/// Memory cannot be taken back from a job that runs, so one that starts shortly before leaves it too.
const AHEAD: u32 = 120;
const DAY: u32 = 24 * 60;

/// Minutes of the day; `to` may be before `from`, over midnight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    from: u32,
    to: u32,
}

impl Window {
    pub fn parse(text: &str) -> Result<Self> {
        let minute = |t: &str| match t.trim() {
            "24:00" => Some(DAY),
            t => NaiveTime::parse_from_str(t, "%H:%M").ok().map(|t| t.num_seconds_from_midnight() / 60),
        };
        match text.split_once('-').and_then(|(a, b)| Some((minute(a)?, minute(b)?))) {
            Some((from, to)) if from != to && from < DAY => Ok(Self { from, to }),
            _ => bail!("cannot read reserve = \"{text}\"; write \"09:00-18:00\", or \"00:00-24:00\" for the whole day"),
        }
    }

    fn holds(&self, minute: u32) -> bool {
        if self.from < self.to { (self.from..self.to).contains(&minute) } else { minute >= self.from || minute < self.to }
    }

    fn is_near(&self, minute: u32) -> bool {
        self.holds(minute) || (self.from + DAY - minute) % DAY <= AHEAD
    }
}

/// What jobs have to leave on a machine.
#[derive(Debug, Default, PartialEq)]
struct Left {
    memory_mb: usize,
    /// Services come first for the processor.
    first: bool,
}

/// `machine` is the name of a worker, or empty for the master's machine. A service counts whether it
/// is on or off: only the master's machine knows that.
fn look(root: &Path, machine: &str, minute: u32) -> Left {
    let here = |s: &def::Service| if machine.is_empty() { s.worker.is_empty() } else { s.worker.iter().any(|w| w == machine) };
    let services = def::load_all(root).into_iter().filter_map(|l| l.parsed.ok()).filter(here);
    let windows: Vec<Window> = services.filter_map(|s| s.reserve).collect();
    let near = windows.iter().any(|w| w.is_near(minute));
    let memory_mb = if near { Settings::load(root).map_or(0, |s| s.memory_mb) } else { 0 };
    Left { memory_mb, first: windows.iter().any(|w| w.holds(minute)) }
}

/// Follow the reservations of this machine for as long as this program runs. `is_job` says that the
/// program itself has to step back, and not only the scripts it starts.
pub fn follow(root: PathBuf, machine: String, is_job: bool) {
    let apply = move || {
        let zone = ProjectDefaults::load_from_dir(&root).unwrap_or_default().timezone.parse().unwrap_or(chrono_tz::UTC);
        let now = Utc::now().with_timezone(&zone);
        let left = look(&root, &machine, now.hour() * 60 + now.minute());
        engine::leave_memory(left.memory_mb << 20);
        scripts_step_back(left.first);
        if is_job && left.first {
            // A job is a process group of its own. On Linux only that reaches all of its threads.
            step_back(0);
        }
    };
    // The first time before anything else begins.
    apply();
    std::thread::spawn(move || loop {
        std::thread::sleep(LOOK_EVERY);
        apply();
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows() {
        let w = |t: &str| Window::parse(t).unwrap();
        let at = |h: u32, m: u32| h * 60 + m;
        assert!(w("09:00-18:00").holds(at(9, 0)) && !w("09:00-18:00").holds(at(18, 0)));
        assert!(w("22:00-06:00").holds(at(23, 0)) && w("22:00-06:00").holds(at(5, 59)) && !w("22:00-06:00").holds(at(6, 0)));
        assert!(w("00:00-24:00").holds(0) && w("00:00-24:00").holds(at(23, 59)));
        assert!(w("09:00-18:00").is_near(at(7, 0)) && !w("09:00-18:00").is_near(at(6, 59)) && !w("09:00-18:00").is_near(at(18, 0)));
        assert!(w("01:00-02:00").is_near(at(23, 0)));
        for t in ["9-18", "09:00", "09:00-09:00", "24:00-01:00", "09:00-25:00"] {
            assert!(Window::parse(t).is_err(), "{t}");
        }
    }

    #[test]
    fn only_services_of_the_machine_count() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("services")).unwrap();
        let write = |id: &str, more: &str| {
            let text = format!("~~~~toml service\nid = \"{id}\"\npipe = \"a.pipe.md\"\nfrom = \"api\"\ncallers = [\"K\"]\n{more}\n~~~~\n");
            std::fs::write(dir.path().join(format!("services/{id}.svc.md")), text).unwrap();
        };
        write("plain", "");
        write("far", "worker = [\"api1\"]\nreserve = \"09:00-18:00\"");
        let look = |machine: &str, hour: u32| look(dir.path(), machine, hour * 60);
        assert_eq!(look("", 10), Left::default());
        assert_eq!(look("api2", 10), Left::default());
        assert_eq!(look("api1", 10), Left { memory_mb: 1024, first: true });
        assert_eq!(look("api1", 8), Left { memory_mb: 1024, first: false });
        assert_eq!(look("api1", 20), Left::default());
    }
}
