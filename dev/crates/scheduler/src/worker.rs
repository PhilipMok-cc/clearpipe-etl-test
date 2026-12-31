//! `clearpipe worker`: does jobs for a master on another machine.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use engine::Progress;

use crate::fleet::{About, Errand, Gauge, Link, Reply, Report, Sync, GIVE_UP};
use crate::program::{broken_off, Apart};
use crate::runner::Outcome;

const TELL_EVERY: Duration = Duration::from_millis(200);
const TRY_AGAIN: Duration = Duration::from_secs(2);

pub struct Options {
    pub name: String,
    /// Only for jobs that name this worker.
    pub reserved: bool,
    /// `host:port`, when the address in the project folder cannot be reached from here.
    pub master: Option<String>,
    /// The executable of ClearPipe.
    pub program: PathBuf,
}

/// A job in hand, shared with the thread that watches it.
#[derive(Default)]
struct Hand {
    live: Arc<Progress>,
    cut: AtomicBool,
    told: Mutex<Told>,
}

#[derive(Default)]
struct Told {
    phase: String,
    noted: String,
    ended: Option<Outcome>,
}

impl Hand {
    fn told(&self) -> std::sync::MutexGuard<'_, Told> {
        self.told.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn cut(&self) {
        self.cut.store(true, Relaxed);
    }

    fn work(&self, job: Apart) {
        let phase = |p: &str| {
            self.told().phase = p.to_string();
            while self.told().noted != p {
                if self.cut.load(Relaxed) {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            true
        };
        let ended = job.run_until(&self.live, &phase, &|| self.cut.load(Relaxed));
        let why = format!("The Worker has not reached the Master for {} seconds and has stopped its jobs", GIVE_UP.as_secs());
        self.told().ended = Some(ended.unwrap_or_else(|phase| broken_off(&phase, &why)));
    }
}

/// Work until `leave` is set and all jobs are done, or the master refuses this worker.
pub fn run(root: &Path, o: Options, leave: &AtomicBool) -> Result<()> {
    let mut about = About::new(o.name, o.reserved);
    let mut gauge = Gauge::new()?;
    let mut hands: BTreeMap<String, Arc<Hand>> = BTreeMap::new();
    let mut link: Option<Link> = None;
    let mut heard = Instant::now();
    let mut said = String::new();
    let mut say = |text: String| {
        if text != said {
            engine::tell!("{text}");
            said = text;
        }
    };
    loop {
        about.leaving = leave.load(Relaxed);
        let idle = hands.values().all(|h| h.told().ended.is_some());
        about.load = gauge.load();
        let started = Instant::now();
        let reply = talk(root, &o.master, &mut link, &mut about, &hands);
        match reply {
            Ok(Reply { refused: Some(why), .. }) => {
                link = None;
                // The one with this name may only just have ended.
                if idle && heard.elapsed() > Duration::from_secs(15) {
                    bail!("The Master does not accept this Worker: {why}");
                }
            }
            Ok(r) => {
                heard = Instant::now();
                say(format!("Worker “{}” is connected to the Master {}", about.name, link.as_ref().map_or("", |l| &l.address)));
                follow(root, &o.program, &about.name, r, &mut hands);
            }
            Err(e) => {
                link = None;
                say(format!("Cannot reach the Master; trying again: {e:#}"));
            }
        }
        // What was done is told until the master has it on record, or cannot be reached.
        if about.leaving && idle && (hands.is_empty() || heard.elapsed() > GIVE_UP) {
            return Ok(());
        }
        if heard.elapsed() > GIVE_UP {
            hands.values().for_each(|h| h.cut());
        }
        let wait = if link.is_some() { TELL_EVERY } else { TRY_AGAIN };
        std::thread::sleep(wait.saturating_sub(started.elapsed()));
    }
}

fn talk(root: &Path, master: &Option<String>, link: &mut Option<Link>, about: &mut About, hands: &BTreeMap<String, Arc<Hand>>) -> Result<Reply> {
    let l = match link {
        Some(l) => l,
        // The master makes a new key each time it starts.
        None => link.insert(Link::open(root, master.as_deref())?),
    };
    about.key.clone_from(&l.key);
    let jobs = hands.iter().map(|(id, h)| {
        let t = h.told();
        let phase = if t.phase.is_empty() { "starting" } else { &t.phase };
        Report { id: id.clone(), phase: phase.into(), at: h.live.snapshot(), ended: t.ended.clone() }
    });
    l.sync(&Sync { about: about.clone(), jobs: jobs.collect() })
}

fn follow(root: &Path, program: &Path, name: &str, r: Reply, hands: &mut BTreeMap<String, Arc<Hand>>) {
    for id in &r.forget {
        if let Some(h) = hands.remove(id) {
            h.cut();
        }
    }
    for (id, phase) in r.noted {
        if let Some(h) = hands.get(&id) {
            h.told().noted = phase;
        }
    }
    for h in r.stop.iter().filter_map(|id| hands.get(id)) {
        h.live.stop();
    }
    for Errand { id, order, unfinished } in r.start {
        if hands.contains_key(&id) {
            continue;
        }
        engine::tell!("Starts {} ({})", order.file, id);
        let hand = Arc::<Hand>::default();
        hands.insert(id, Arc::clone(&hand));
        let job = Apart { program: program.to_path_buf(), root: root.to_path_buf(), order, machine: name.to_string(), unfinished };
        std::thread::spawn(move || hand.work(job));
    }
}
