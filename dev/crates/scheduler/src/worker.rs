//! `clearpipe worker`: does jobs for a master on another machine.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use engine::Progress;

use crate::fleet::{About, Duty, Errand, Gauge, Link, Reply, Report, Sync, GIVE_UP};
use crate::program::{broken_off, Apart};
use crate::runner::{Class, Outcome};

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
    /// Leave after this time without a master, when nobody else would end this program.
    pub alone: Option<Duration>,
}

/// A job in hand, shared with the thread that watches it.
#[derive(Default)]
struct Hand {
    live: Arc<Progress>,
    cut: AtomicBool,
    /// It only reads for a page.
    look: bool,
    told: Mutex<Told>,
}

#[derive(Default)]
struct Told {
    phase: String,
    noted: String,
    ended: Option<Outcome>,
}

impl Hand {
    fn told(&self) -> MutexGuard<'_, Told> {
        lock(&self.told)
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

/// Do what `ask` says with `clearpipe look`. The answer goes to a folder that the master can read.
fn look(root: &Path, program: &Path, ask: &serde_json::Value, env: &str, ends: &dyn Fn() -> bool, tell: &dyn Fn(String)) -> Result<Outcome> {
    let text = |k: &str| ask[k].as_str().unwrap_or_default();
    let status = root.join(text("dir")).join(text("to")).join(engine::look::STATUS);
    let say = || {
        if let Ok(s) = std::fs::read_to_string(&status) {
            tell(s);
        }
    };
    let mut said = Instant::now();
    let mut c = crate::program::at_low_priority(program);
    c.arg("look").arg("--project").arg(root).current_dir(root).env(ir::defaults::ENVIRONMENT, env);
    let mut child = c.stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::piped()).spawn()?;
    // Kept open: the program ends when this one is gone.
    let mut input = child.stdin.take().context("no input")?;
    let mut wrong = child.stderr.take().context("no output")?;
    let words = std::thread::spawn(move || {
        let mut all = Vec::new();
        let _ = wrong.read_to_end(&mut all);
        String::from_utf8_lossy(&all).trim().trim_start_matches("Error: ").to_string()
    });
    // A program that ended early says why itself.
    let _ = input.write_all(format!("{ask}\n").as_bytes());
    let ended = loop {
        if let Some(s) = child.try_wait()? {
            break s;
        }
        if ends() {
            let _ = child.kill();
            child.wait()?;
            // Its own temporary files.
            engine::look::sweep();
            return Ok(Outcome::failed(Class::Machine, "The Worker has stopped the query"));
        }
        if said.elapsed() >= TELL_EVERY {
            say();
            said = Instant::now();
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    say();
    Ok(match ended.success() {
        true => Outcome::done(),
        false => Outcome::failed(Class::Unknown, words.join().unwrap_or_default()),
    })
}

type Hands = Mutex<BTreeMap<String, Arc<Hand>>>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Work until `leave` is set and all jobs are done, or the master refuses this worker.
pub fn run(root: &Path, o: Options, leave: &AtomicBool) -> Result<()> {
    run_until(root, o, leave, GIVE_UP)
}

pub(crate) fn run_until(root: &Path, o: Options, leave: &AtomicBool, give_up: Duration) -> Result<()> {
    let mut about = About::new(o.name, o.reserved);
    let mut gauge = Gauge::new()?;
    let hands: Arc<Hands> = Arc::default();
    let heard = Arc::new(Mutex::new(Instant::now()));
    // In a thread of its own: the one below reads the project folder to find the master, and a network
    // disk that is gone together with the network can keep it waiting for minutes.
    std::thread::spawn({
        let (hands, heard) = (Arc::downgrade(&hands), Arc::clone(&heard));
        move || {
            while let Some(all) = hands.upgrade() {
                if lock(&heard).elapsed() > give_up {
                    lock(&all).values().for_each(|h| h.cut());
                }
                drop(all);
                std::thread::sleep(TELL_EVERY);
            }
        }
    });
    let mut link: Option<Link> = None;
    let mut said = String::new();
    let mut say = |text: String| {
        if text != said {
            engine::tell!("{text}");
            said = text;
        }
    };
    loop {
        about.leaving = leave.load(Relaxed);
        if about.leaving {
            // Another machine can do it at once; a job is finished first.
            lock(&hands).values().filter(|h| h.look).for_each(|h| h.cut());
        }
        let idle = lock(&hands).values().all(|h| h.told().ended.is_some());
        about.load = gauge.load();
        let started = Instant::now();
        let reply = talk(root, &o.master, &mut link, &mut about, &hands);
        match reply {
            Ok(Reply { refused: Some(why), .. }) => {
                link = None;
                // The one with this name may only just have ended.
                if idle && lock(&heard).elapsed() > Duration::from_secs(15) {
                    bail!("The Master does not accept this Worker: {why}");
                }
            }
            Ok(r) => {
                *lock(&heard) = Instant::now();
                say(format!("Worker “{}” is connected to the Master {}", about.name, link.as_ref().map_or("", |l| &l.address)));
                follow(root, &o.program, &about.name, r, &mut lock(&hands));
            }
            Err(e) => {
                link = None;
                say(format!("Cannot reach the Master; trying again: {e:#}"));
            }
        }
        // What was done is told until the master has it on record, or cannot be reached.
        if about.leaving && idle && (lock(&hands).is_empty() || lock(&heard).elapsed() > give_up) {
            return Ok(());
        }
        if idle && o.alone.is_some_and(|t| lock(&heard).elapsed() > t) {
            bail!("The Master has not been reached for too long");
        }
        let wait = if link.is_some() { TELL_EVERY } else { TRY_AGAIN };
        std::thread::sleep(wait.saturating_sub(started.elapsed()));
    }
}

fn talk(root: &Path, master: &Option<String>, link: &mut Option<Link>, about: &mut About, hands: &Hands) -> Result<Reply> {
    let l = match link {
        Some(l) => l,
        // The master makes a new key each time it starts.
        None => link.insert(Link::open(root, master.as_deref())?),
    };
    about.key.clone_from(&l.key);
    let jobs: Vec<Report> = lock(hands).iter().map(|(id, h)| {
        let t = h.told();
        let phase = if t.phase.is_empty() { "starting" } else { &t.phase };
        Report { id: id.clone(), phase: phase.into(), at: h.live.snapshot(), ended: t.ended.clone() }
    }).collect();
    l.sync(&Sync { about: about.clone(), jobs })
}

fn follow(root: &Path, program: &Path, name: &str, r: Reply, hands: &mut BTreeMap<String, Arc<Hand>>) {
    for id in &r.forget {
        if let Some(h) = hands.remove(id) {
            h.cut();
        }
    }
    // Before the phases: a job that may publish begins at once.
    for h in r.stop.iter().filter_map(|id| hands.get(id)) {
        h.live.stop();
    }
    for (id, phase) in r.noted {
        if let Some(h) = hands.get(&id) {
            h.told().noted = phase;
        }
    }
    for Errand { id, what } in r.start {
        if hands.contains_key(&id) {
            continue;
        }
        let hand = Arc::new(Hand { look: matches!(what, Duty::Look { .. }), ..Hand::default() });
        let (program, root) = (program.to_path_buf(), root.to_path_buf());
        match what {
            Duty::Job { order, unfinished } => {
                engine::tell!("Starts {} ({})", order.file, id);
                let job = Apart { program, root, order: *order, machine: name.to_string(), unfinished };
                let hand = Arc::clone(&hand);
                std::thread::spawn(move || hand.work(job));
            }
            Duty::Look { ask, env } => {
                engine::tell!("Starts a query");
                let hand = Arc::clone(&hand);
                std::thread::spawn(move || {
                    let ends = || hand.cut.load(Relaxed) || hand.live.stopped();
                    let ended = look(&root, &program, &ask, &env, &ends, &|s| hand.told().phase = s);
                    hand.told().ended = Some(ended.unwrap_or_else(|e| Outcome::failed(Class::Machine, format!("{e:#}"))));
                });
            }
        }
        hands.insert(id, hand);
    }
}
