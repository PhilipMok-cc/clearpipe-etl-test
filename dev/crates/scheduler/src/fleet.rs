//! The machines that do the work: this one, and those where `clearpipe worker` runs.
//!
//! A worker opens the same project folder, connects to the master and tells five times a second
//! what it has in hand; the answer says what to start, stop or forget. Both sides tell everything
//! each time, so a lost message does no harm. A worker that cannot reach the master for
//! [`GIVE_UP`] ends its jobs; the master waits for [`LOST`] before it gives them to another
//! machine, so that two machines never do the same job at the same time.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use engine::{Progress, Snapshot};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::cluster::{self, End, Need, Pod, Seen, Standing};
use crate::program::{broken_off, Order};
use crate::runner::{Class, Outcome};

pub const GIVE_UP: Duration = Duration::from_secs(60);
pub const LOST: Duration = Duration::from_secs(90);
/// A worker that is silent for this long gets no new jobs.
const SILENT: Duration = Duration::from_secs(5);
/// How long either side waits for the other to read or write.
const NET: Duration = Duration::from_secs(10);
/// A busy machine gets no further job with less free memory than this.
const ROOM_MB: u64 = 1024;
/// Queries of the pages on one machine; a Worker of Kubernetes has one.
const QUERIES_AT_ONCE: usize = 2;
/// Nobody needs to know why a Worker does not start when it does so a moment later.
const WORTH_TELLING: Duration = Duration::from_secs(20);
const MAX_LINE: u64 = 64 << 20;
/// Goes up when master and worker of different versions would misunderstand each other.
const PROTOCOL: u32 = 2;
/// In `.clearpipe` of the project: how a worker finds the master, and proves that it may.
const JOIN_FILE: &str = "worker.json";

/// How busy a machine is.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Load {
    pub cores: usize,
    /// Cores in use, by all programs.
    pub busy: f32,
    pub total_mb: u64,
    /// Memory that a new job could use.
    pub spare_mb: u64,
}

/// Looks at this machine every now and then.
pub struct Gauge {
    system: sysinfo::System,
    seen: Option<Instant>,
    load: Load,
}

impl Gauge {
    pub fn new() -> Result<Self> {
        let system = sysinfo::System::new().map_err(|e| anyhow::anyhow!("{e:?}"))?;
        Ok(Self { system, seen: None, load: Load::default() })
    }

    pub fn load(&mut self) -> Load {
        if self.seen.is_none_or(|t| t.elapsed() > Duration::from_secs(1)) {
            self.system.refresh_cpu_usage();
            self.system.refresh_memory();
            let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
            self.load = Load {
                cores,
                busy: (self.system.global_cpu_usage() / 100.0 * cores as f32).max(0.0),
                total_mb: self.system.total_memory() >> 20,
                spare_mb: engine::memory_to_spare() as u64 >> 20,
            };
            self.seen = Some(Instant::now());
        }
        self.load.clone()
    }
}

pub fn host_name() -> String {
    let name = sysinfo::System::host_name().unwrap_or_default();
    name.split('.').next().filter(|n| !n.is_empty()).unwrap_or("worker").to_string()
}

// ---- what they tell each other ----

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct About {
    pub key: String,
    pub protocol: u32,
    pub version: String,
    /// New for each start of the program.
    pub id: String,
    pub name: String,
    /// Only takes jobs that name it.
    pub reserved: bool,
    /// Finishes what it has and takes nothing new.
    pub leaving: bool,
    pub load: Load,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Report {
    pub id: String,
    /// The phase it is in or wants to enter; it waits until the master has noted it. For a query,
    /// how far it is ([`engine::look::Status`]).
    pub phase: String,
    pub at: Snapshot,
    pub ended: Option<Outcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sync {
    pub about: About,
    pub jobs: Vec<Report>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Errand {
    pub id: String,
    pub what: Duty,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Duty {
    Job { order: Box<Order>, unfinished: Vec<PathBuf> },
    /// What `clearpipe look` reads. It writes only in its folder, so it can be done twice.
    Look { ask: Value, env: String },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Reply {
    pub refused: Option<String>,
    pub start: Vec<Errand>,
    /// Jobs and the last phase that is on record.
    pub noted: Vec<(String, String)>,
    pub stop: Vec<String>,
    /// Finished and on record, or given to another machine. Whatever still runs is ended.
    pub forget: Vec<String>,
}

// ---- the master's side ----

struct Machine {
    about: About,
    seen: Instant,
}

struct Handed {
    /// The program that has it, as [`About::id`].
    to: String,
    errand: Errand,
    report: Option<Report>,
    noted: String,
    stop: bool,
    /// The machine is known to have ended, and how.
    end: Option<End>,
}

#[derive(Default)]
struct State {
    machines: BTreeMap<String, Machine>,
    jobs: HashMap<String, Handed>,
    // Only with Workers that Kubernetes opens.
    pods: BTreeMap<String, Pod>,
    /// What the jobs need that wait for one.
    wants: Vec<Need>,
    /// Pods with files that a job still has to read.
    homes: HashSet<String>,
    /// Pods that are gone for certain, with what was on their disks.
    gone: HashSet<String>,
    /// Why no Pod can be opened.
    trouble: Option<(Instant, String)>,
    /// A new Pod has connected.
    reached: bool,
    /// Machines with a query, by its place.
    looks: HashMap<String, String>,
    /// Queries that found no place, and when they last asked.
    waiting: HashMap<String, Instant>,
}

impl State {
    /// The job is over, and its machine is free for another one.
    fn drop_job(&mut self, id: &str) {
        let Some(j) = self.jobs.remove(id) else { return };
        if let Some(p) = self.machines.get(&j.to).and_then(|m| self.pods.get_mut(&m.about.name)) {
            p.used = Instant::now();
        }
    }

    fn at_work(&self) -> HashSet<String> {
        self.jobs.values().filter_map(|j| self.machines.get(&j.to)).map(|m| m.about.name.clone()).chain(self.looks.values().cloned()).collect()
    }
}

/// What [`Fleet::observe`] has found.
#[derive(Default)]
pub struct News {
    /// Pods that ended before they reached this master.
    pub failed: Vec<(String, End)>,
    /// One has reached it since the last time.
    pub reached: bool,
}

pub struct Fleet {
    key: String,
    since: Instant,
    state: Mutex<State>,
    here: Mutex<Option<Gauge>>,
    /// Does this machine run pipelines too?
    works: bool,
}

/// What a job asks of its machine.
#[derive(Debug, Clone, Default)]
pub struct Wish {
    /// The name in `worker`.
    pub name: Option<String>,
    /// Where the files are that it reads from the machine's own disk; empty for the master's machine.
    pub home: Option<String>,
    /// How large a Worker it needs that Kubernetes opens; `None` when it opens none.
    pub need: Option<Need>,
}

impl Default for Fleet {
    fn default() -> Self {
        Self { key: random(), since: Instant::now(), state: Mutex::default(), here: Mutex::new(Gauge::new().ok()), works: true }
    }
}

pub fn random() -> String {
    // Each `RandomState` has keys of its own from the system.
    use std::hash::{BuildHasher, RandomState};
    let key = rustls::crypto::aws_lc_rs::default_provider().secure_random;
    let mut bytes = [0u8; 16];
    match key.fill(&mut bytes) {
        Ok(()) => bytes.iter().map(|b| format!("{b:02x}")).collect(),
        Err(_) => format!("{:016x}{:016x}", RandomState::new().hash_one(1), RandomState::new().hash_one(2)),
    }
}

impl Fleet {
    /// `works`: the machine of the master runs pipelines too.
    pub fn new(works: bool) -> Self {
        Self { works, ..Self::default() }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn here(&self) -> Load {
        let mut g = self.here.lock().unwrap_or_else(PoisonError::into_inner);
        g.as_mut().map(Gauge::load).unwrap_or_default()
    }

    /// The machine for the next job: `Some("")` is this one, `None` means that it has to wait.
    /// `busy` counts the jobs on each machine, of which it can have `most`.
    pub fn choose(&self, wish: &Wish, busy: &HashMap<String, usize>, most: usize) -> Option<String> {
        let mut state = self.state();
        let jobs = |name: &str| busy.get(name).copied().unwrap_or(0);
        let has_room = |name: &str, l: &Load| jobs(name) < most && (jobs(name) == 0 || l.spare_mb >= ROOM_MB);
        let fits = |name: &str, reserved: bool| {
            let named = wish.name.as_deref() == Some(name);
            (named || (wish.name.is_none() && !reserved)) && wish.home.as_deref().is_none_or(|h| h == name)
        };
        let mut found: Vec<(String, Load)> = Vec::new();
        if self.works && fits("", false) && jobs("") < most {
            // Alone, it needs no measuring.
            let load = if state.machines.is_empty() { Load::default() } else { self.here() };
            if state.machines.is_empty() || has_room("", &load) {
                found.push((String::new(), load));
            }
        }
        for m in state.machines.values().filter(|m| m.seen.elapsed() < SILENT && !m.about.leaving) {
            let (name, load) = (&m.about.name, &m.about.load);
            if state.pods.contains_key(name) {
                continue;
            }
            if fits(name, m.about.reserved) && has_room(name, load) {
                found.push((name.clone(), load.clone()));
            }
        }
        // A job that has just started does not show in the load yet.
        let used = |(name, l): &(String, Load)| (l.busy.max(jobs(name) as f32)) / l.cores.max(1) as f32;
        found.sort_by(|a, b| used(a).total_cmp(&used(b)).then(b.1.spare_mb.cmp(&a.1.spare_mb)).then(a.0.cmp(&b.0)));
        if let Some((name, _)) = found.into_iter().next() {
            return Some(name);
        }
        let need = wish.need.unwrap_or_default();
        let open = |p: &&Pod| {
            let here = state.machines.values().any(|m| m.about.name == p.name && m.seen.elapsed() < SILENT && !m.about.leaving);
            // What is on its disk cannot be read anywhere else, whatever its size.
            let large = p.size.mem_mb >= need.mem_mb && p.size.cores >= need.cores || wish.home.as_ref() == Some(&p.name);
            here && !p.size.queries && !p.closing && p.ended.is_none() && jobs(&p.name) == 0 && large && fits(&p.name, false)
        };
        let name = state.pods.values().filter(open).min_by_key(|p| (p.size.mem_mb, p.size.cores)).map(|p| p.name.clone())?;
        // Not wanted any more, also before the master has looked at all jobs.
        if let Some(i) = state.wants.iter().position(|w| *w == need) {
            state.wants.remove(i);
        }
        if let Some(p) = state.pods.get_mut(&name) {
            p.used = Instant::now();
        }
        Some(name)
    }

    // ---- queries of the pages ----

    /// A machine for a query, until the answer is dropped. `Err` means that it has to wait, and says
    /// why when that is more than others being there first. Who still waits asks again at least every
    /// second, with the same `id`. Queries do not count as jobs, so no job waits for one.
    pub fn place(self: &Arc<Self>, id: &str, opens: Option<&cluster::Settings>) -> Result<Place, Option<String>> {
        let mut s = self.state();
        let looks = |s: &State, name: &str| s.looks.values().filter(|n| *n == name).count();
        let is_here = |m: &Machine| m.seen.elapsed() < SILENT && !m.about.leaving;
        let mut found: Vec<(f32, String)> = Vec::new();
        let used = |l: &Load, n: usize| l.busy.max(n as f32) / l.cores.max(1) as f32;
        if self.works && looks(&s, "") < QUERIES_AT_ONCE {
            let load = if s.machines.is_empty() { Load::default() } else { self.here() };
            found.push((used(&load, looks(&s, "")), String::new()));
        }
        for m in s.machines.values().filter(|m| is_here(m) && !m.about.reserved && !s.pods.contains_key(&m.about.name)) {
            let (n, l) = (looks(&s, &m.about.name), &m.about.load);
            if n < QUERIES_AT_ONCE && l.spare_mb >= ROOM_MB + cluster::QUERY_MB {
                found.push((used(l, n), m.about.name.clone()));
            }
        }
        found.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut memory_mb = cluster::QUERY_MB;
        let mut name = found.into_iter().next().map(|f| f.1);
        if name.is_none() {
            let free = |p: &&Pod| p.size.queries && !p.closing && p.ended.is_none() && looks(&s, &p.name) == 0 && s.machines.values().any(|m| m.about.name == p.name && is_here(m));
            if let Some(p) = s.pods.values().find(free) {
                memory_mb = memory_mb.min(cluster::limit_in(p.size.mem_mb));
                name = Some(p.name.clone());
            }
        }
        let Some(name) = name else {
            s.waiting.insert(id.to_string(), Instant::now());
            let nobody = !self.works && opens.is_none() && !s.machines.values().any(|m| is_here(m) && !m.about.reserved);
            drop(s);
            return Err(if nobody { Some("no Worker is connected".into()) } else { self.why_not() });
        };
        s.waiting.remove(id);
        if let Some(p) = s.pods.get_mut(&name) {
            p.used = Instant::now();
        }
        let id = random();
        s.looks.insert(id.clone(), name.clone());
        Ok(Place { fleet: Arc::clone(self), id, name, memory_mb })
    }

    /// A query waits behind others, but Kubernetes can open a Worker for it already.
    pub fn waits(&self, id: &str) {
        self.state().waiting.insert(id.to_string(), Instant::now());
    }

    // ---- Workers that Kubernetes opens ----

    /// What waits for a Worker now, and which Pods have files that are still needed.
    pub fn want(&self, wants: Vec<Need>, homes: HashSet<String>) {
        let mut s = self.state();
        (s.wants, s.homes) = (wants, homes);
    }

    /// The memory of a Pod, or `None` for any other machine.
    pub fn pod_memory(&self, name: &str) -> Option<u64> {
        self.state().pods.get(name).map(|p| p.size.mem_mb)
    }

    /// Close a Pod although files on it are still needed; they are made again elsewhere.
    pub fn abandon(&self, name: &str) {
        let mut s = self.state();
        if let Some(p) = s.pods.get_mut(name) {
            p.closing = true;
            s.gone.insert(name.to_string());
        }
    }

    pub fn trouble(&self, why: Option<String>) {
        let mut s = self.state();
        let since = s.trouble.as_ref().map_or_else(Instant::now, |t| t.0);
        s.trouble = why.map(|w| (since, w));
    }

    /// Why jobs have to wait for a Worker, when it is more than the time that one takes to start.
    pub fn why_not(&self) -> Option<String> {
        let s = self.state();
        let long = |since: Instant| since.elapsed() > WORTH_TELLING;
        let trouble = s.trouble.as_ref().filter(|t| long(t.0)).map(|t| t.1.clone());
        trouble.or_else(|| s.pods.values().filter(|p| long(p.used)).find_map(|p| p.problem.clone()))
    }

    pub fn opened(&self, p: Pod) {
        self.state().pods.insert(p.name.clone(), p);
    }

    /// Take over what Kubernetes says about all Pods.
    pub fn observe(&self, all: Vec<Seen>) -> News {
        let mut s = self.state();
        let mut news = News { reached: std::mem::take(&mut s.reached), ..News::default() };
        let missing: Vec<String> = s.pods.keys().filter(|n| !all.iter().any(|x| x.name == **n)).cloned().collect();
        for name in missing {
            // Of one that nobody closed it is not certain that it has stopped: its node may only be
            // cut off. It counts as any machine that is not heard from.
            if s.pods.remove(&name).is_some_and(|p| p.closing || p.ended.is_some()) {
                s.gone.insert(name);
            }
        }
        for x in all {
            let p = s.pods.entry(x.name.clone()).or_insert_with(|| Pod { inherited: true, ..Pod::new(x.name.clone(), x.size) });
            p.closing |= x.leaving;
            (p.problem, p.unplaced) = (x.problem, x.unplaced);
            let Some(end) = x.ended.filter(|_| p.ended.is_none()) else { continue };
            p.ended = Some(end.clone());
            if !p.connected && !p.inherited && !p.closing {
                news.failed.push((x.name.clone(), end.clone()));
            }
            // Nobody has to wait until it is lost.
            let ids: Vec<String> = s.machines.values().filter(|m| m.about.name == x.name).map(|m| m.about.id.clone()).collect();
            for j in s.jobs.values_mut().filter(|j| ids.contains(&j.to)) {
                j.end = Some(end.clone());
            }
            ids.iter().for_each(|id| _ = s.machines.remove(id));
            s.gone.insert(x.name);
        }
        news
    }

    /// The Pods to open and to close now. Those to close get no more jobs from here on.
    pub fn arrange(&self, settings: &cluster::Settings) -> (Vec<Need>, Vec<String>) {
        let mut s = self.state();
        let busy = s.at_work();
        s.waiting.retain(|_, asked| asked.elapsed() < SILENT);
        let mut wants = s.wants.clone();
        wants.extend(s.waiting.keys().map(|_| cluster::query_need(settings)));
        let (open, close) = {
            let all: Vec<Standing> = s.pods.values().map(|pod| Standing { pod, busy: busy.contains(&pod.name), kept: s.homes.contains(&pod.name) }).collect();
            cluster::plan(&wants, &all, settings)
        };
        for name in &close {
            if let Some(p) = s.pods.get_mut(name) {
                p.closing = true;
            }
        }
        // One that never got here stays for a while, for whoever wants to read its log.
        let done = |p: &Pod| p.ended.is_some() && (p.connected || p.inherited || !open.is_empty() || p.used.elapsed() > settings.idle);
        let close = s.pods.values().filter(|p| done(p) || (p.closing && p.ended.is_none() && !busy.contains(&p.name))).map(|p| p.name.clone()).collect();
        (open, close)
    }

    pub fn knows(&self, name: &str) -> bool {
        self.state().machines.values().any(|m| m.about.name == name && m.seen.elapsed() < SILENT)
    }

    /// Whether what was on the disk of this machine has to be made again elsewhere.
    pub fn is_lost(&self, name: &str) -> bool {
        if name.is_empty() {
            return !self.works;
        }
        let s = self.state();
        if s.gone.contains(name) {
            return true;
        }
        let seen = s.machines.values().filter(|m| m.about.name == name).map(|m| m.seen).max();
        seen.unwrap_or(self.since).elapsed() > LOST
    }

    /// Have a machine do a job, and wait for the result.
    pub fn run(&self, name: &str, errand: Errand, live: &Progress, phase: &dyn Fn(&str)) -> Outcome {
        let id = errand.id.clone();
        // Two machines may do the same query, so nobody has to wait that long.
        let look = matches!(errand.what, Duty::Look { .. });
        let lost = if look { SILENT * 3 } else { LOST };
        let mut told = String::from("starting");
        {
            let mut s = self.state();
            let to = s.machines.values().filter(|m| m.about.name == name).max_by_key(|m| m.seen).map(|m| m.about.id.clone());
            let Some(to) = to else { return broken_off("starting", &format!("Worker “{name}” has left")) };
            s.jobs.insert(id.clone(), Handed { to, errand, report: None, noted: "starting".into(), stop: false, end: None });
        }
        loop {
            let mut wanted = None;
            {
                let mut s = self.state();
                let seen = s.jobs.get(&id).and_then(|j| s.machines.get(&j.to)).map(|m| m.seen);
                let Some(j) = s.jobs.get_mut(&id) else { return broken_off("starting", "the record of the job is gone") };
                j.stop |= live.stopped();
                let (noted, stop) = (j.noted.clone(), j.stop);
                if let Some(r) = &j.report {
                    if r.at.steps > 0 {
                        live.set(r.at.clone());
                    }
                    let news = look && r.phase != told;
                    if let Some(o) = r.ended.clone().filter(|_| !news) {
                        s.drop_job(&id);
                        return o;
                    }
                    if news || !look && r.phase != noted {
                        wanted = Some(r.phase.clone());
                    }
                }
                if let Some(end) = j.end.clone() {
                    s.drop_job(&id);
                    return ended_with(&end, name, &noted, stop);
                }
                if seen.is_none_or(|t| t.elapsed() > lost) {
                    s.drop_job(&id);
                    return or_stopped(broken_off(&noted, &format!("Worker “{name}” has not been heard from for {} seconds", lost.as_secs())), stop);
                }
            }
            if let Some(p) = wanted {
                // On record first; the worker goes on when it hears of it.
                phase(&p);
                if look {
                    told = p;
                    continue;
                }
                if let Some(j) = self.state().jobs.get_mut(&id) {
                    j.stop |= live.stopped();
                    j.noted = p;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn sync(&self, m: Sync) -> Reply {
        let refuse = |why: String| Reply { refused: Some(why), ..Reply::default() };
        let a = &m.about;
        if a.key != self.key {
            return refuse("The key is wrong; the project folder may not be the same one".into());
        }
        if a.protocol != PROTOCOL || a.version != env!("CARGO_PKG_VERSION") {
            return refuse(format!("The versions differ: the Master is {}, the Worker is {}. Use the same clearpipe", env!("CARGO_PKG_VERSION"), a.version));
        }
        let mut s = self.state();
        if s.machines.values().any(|o| o.about.name == a.name && o.about.id != a.id && o.seen.elapsed() < SILENT) {
            return refuse(format!("There is already a Worker called “{}”. Choose another name with --name", a.name));
        }
        s.machines.retain(|_, m| m.seen.elapsed() < LOST * 10);
        s.machines.insert(a.id.clone(), Machine { about: a.clone(), seen: Instant::now() });
        if let Some(p) = s.pods.get_mut(&a.name).filter(|p| !p.connected) {
            (p.connected, p.used) = (true, Instant::now());
            s.reached = true;
        }
        let mut reply = Reply::default();
        for r in &m.jobs {
            match s.jobs.get_mut(&r.id).filter(|j| j.to == a.id) {
                Some(j) => {
                    j.report = Some(r.clone());
                    reply.noted.push((r.id.clone(), j.noted.clone()));
                }
                None => reply.forget.push(r.id.clone()),
            }
        }
        for (id, j) in s.jobs.iter().filter(|(_, j)| j.to == a.id) {
            if j.stop {
                reply.stop.push(id.clone());
            }
            if !m.jobs.iter().any(|r| r.id == *id) {
                match j.report {
                    None => reply.start.push(j.errand.clone()),
                    // It had the job and does not know it any more, which cannot happen.
                    Some(_) => engine::log!("Worker “{}” does not know the job {id}", a.name),
                }
            }
        }
        reply
    }

    /// For the page: this machine first.
    pub fn list(&self, busy: &HashMap<String, usize>) -> Vec<Value> {
        let row = |name: &str, l: &Load, state: &str| {
            json!({ "name": name, "state": state, "load": l, "jobs": busy.get(name).copied().unwrap_or(0) })
        };
        let s = self.state();
        let row = |name: &str, l: &Load, state: &str| {
            let mut v = row(name, l, state);
            v["queries"] = s.looks.values().filter(|n| *n == name).count().into();
            v
        };
        let mut out = vec![row("", &self.here(), if self.works { "ready" } else { "schedules" })];
        for m in s.machines.values() {
            // Started again: only the new program counts.
            if s.machines.values().any(|o| o.about.name == m.about.name && o.seen > m.seen) {
                continue;
            }
            let state = match m.about {
                // It said goodbye.
                About { leaving: true, .. } if m.seen.elapsed() > SILENT => continue,
                _ if m.seen.elapsed() > LOST => "lost",
                _ if m.seen.elapsed() > SILENT => "silent",
                About { leaving: true, .. } => "leaving",
                About { reserved: true, .. } => "reserved",
                _ => "ready",
            };
            out.push(row(&m.about.name, &m.about.load, state));
        }
        for p in s.pods.values().filter(|p| !p.connected && !p.inherited && !p.closing) {
            let size = Load { cores: p.size.cores, busy: 0.0, total_mb: p.size.mem_mb, spare_mb: p.size.mem_mb };
            out.push(row(&p.name, &size, if p.ended.is_some() { "lost" } else { "starting" }));
        }
        out
    }

    /// Accept workers at `address`, and tell them in the project folder how to get here.
    pub fn listen(self: &Arc<Self>, root: &Path, address: &str) -> Result<()> {
        let (listener, config) = invite(root, JOIN_FILE, address, &self.key)?;
        let me = Arc::clone(self);
        std::thread::spawn(move || {
            for c in listener.incoming().flatten() {
                let (me, config) = (Arc::clone(&me), Arc::clone(&config));
                std::thread::spawn(move || me.serve(c, config));
            }
        });
        Ok(())
    }

    /// One worker, until its connection breaks.
    fn serve(&self, c: TcpStream, config: Arc<ServerConfig>) -> Result<()> {
        c.set_read_timeout(Some(NET))?;
        c.set_write_timeout(Some(NET))?;
        c.set_nodelay(true)?;
        let mut s = BufReader::new(StreamOwned::new(ServerConnection::new(config)?, c));
        while let Some(m) = receive::<Sync>(&mut s)? {
            let reply = self.sync(m);
            let refused = reply.refused.is_some();
            send(s.get_mut(), &reply)?;
            if refused {
                break;
            }
        }
        Ok(())
    }
}

/// A query has this machine until it is dropped.
pub struct Place {
    fleet: Arc<Fleet>,
    id: String,
    /// Empty for this machine.
    pub name: String,
    pub memory_mb: u64,
}

impl Place {
    /// Have the machine read what `ask` says, the input of `clearpipe look`. Blocks until it is done
    /// or `live` is stopped.
    /// `env` is the environment of the master; a worker may have another one.
    /// `tell` gets every [`engine::look::Status`] as JSON: in the shared folder, a file that is written
    /// again can look old to this machine for a long time.
    pub fn look(&self, ask: Value, env: String, live: &Progress, tell: &dyn Fn(&str)) -> Outcome {
        self.fleet.run(&self.name, Errand { id: format!("look/{}", self.id), what: Duty::Look { ask, env } }, live, tell)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut s = self.fleet.state();
        s.looks.remove(&self.id);
        if let Some(p) = s.pods.get_mut(&self.name) {
            p.used = Instant::now();
        }
    }
}

/// The result of a job whose machine has certainly stopped.
fn ended_with(end: &End, name: &str, phase: &str, stop: bool) -> Outcome {
    let why = match end.out_of_memory {
        true => format!("Worker “{name}” was too small: its memory ran out and Kubernetes ended it"),
        false => format!("Worker “{name}” has ended: {}", end.why),
    };
    or_stopped(match broken_off(phase, &why) {
        Outcome::Failed { class: Class::Machine, message } if end.out_of_memory => Outcome::failed(Class::Resource, message),
        o => o,
    }, stop)
}

/// A person wanted it to stop, and it has.
fn or_stopped(o: Outcome, stop: bool) -> Outcome {
    match o {
        Outcome::Failed { class: Class::Machine | Class::Resource, message } if stop => Outcome::failed(Class::Stopped, message),
        o => o,
    }
}

// ---- the connection ----

/// The name in the certificate. The worker trusts only the certificate in the project folder.
const SERVER: &str = "clearpipe";

#[derive(Serialize, Deserialize)]
struct Join {
    address: String,
    key: String,
    cert: String,
    /// Of the master.
    env: String,
}

fn join_file(root: &Path, file: &str) -> PathBuf {
    root.join(".clearpipe").join(file)
}

/// Accept workers at `address`, and say in `file` of the project folder how to get here. `key` is
/// what they have to show.
pub fn invite(root: &Path, file: &str, address: &str, key: &str) -> Result<(TcpListener, Arc<ServerConfig>)> {
    let listener = TcpListener::bind(address).with_context(|| format!("Cannot take Workers at {address}"))?;
    let at = listener.local_addr()?;
    let host = if at.ip().is_unspecified() { sysinfo::System::host_name().unwrap_or_else(|_| "localhost".into()) } else { at.ip().to_string() };
    let made = rcgen::generate_simple_self_signed(vec![SERVER.to_string()])?;
    let cert = made.cert.der().clone();
    let secret = PrivateKeyDer::try_from(made.signing_key.serialize_der()).map_err(|e| anyhow::anyhow!("{e}"))?;
    let config = ServerConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], secret)?;
    let cert = cert.iter().map(|b| format!("{b:02x}")).collect();
    let env = ir::defaults::environment(root).map_err(|e| anyhow::anyhow!(e))?;
    write_private(&join_file(root, file), &serde_json::to_vec(&Join { address: format!("{host}:{}", at.port()), key: key.to_string(), cert, env })?)?;
    Ok((listener, Arc::new(config)))
}

/// What a worker needs to follow an invitation.
pub struct Invited {
    pub address: String,
    pub key: String,
    pub env: String,
    pub config: Arc<ClientConfig>,
    pub server: ServerName<'static>,
}

pub fn invited(root: &Path, file: &str) -> Result<Invited> {
    let raw = std::fs::read(join_file(root, file))?;
    let join: Join = serde_json::from_slice(&raw)?;
    let cert: Option<Vec<u8>> = join.cert.as_bytes().chunks(2).map(|x| u8::from_str_radix(std::str::from_utf8(x).ok()?, 16).ok()).collect();
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(cert.context("the certificate is damaged")?))?;
    let config = ClientConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Invited { address: join.address, key: join.key, env: join.env, config: Arc::new(config), server: ServerName::try_from(SERVER)? })
}

/// Only this user can read it.
fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path.parent().context("no folder")?;
    std::fs::create_dir_all(dir)?;
    // `tempfile` makes files that only the owner can open.
    let mut f = tempfile::NamedTempFile::new_in(dir)?;
    f.write_all(bytes)?;
    f.persist(path).with_context(|| format!("Cannot write {}", path.display()))?;
    Ok(())
}

fn send(to: &mut impl Write, what: &impl Serialize) -> Result<()> {
    let mut line = serde_json::to_vec(what)?;
    line.push(b'\n');
    to.write_all(&line)?;
    Ok(to.flush()?)
}

fn receive<T: for<'a> Deserialize<'a>>(from: &mut impl BufRead) -> Result<Option<T>> {
    let mut line = Vec::new();
    from.take(MAX_LINE).read_until(b'\n', &mut line)?;
    match line.last() {
        None => Ok(None),
        Some(b'\n') => Ok(Some(serde_json::from_slice(&line)?)),
        Some(_) => bail!("the message was cut off"),
    }
}

/// A worker's connection to the master.
pub struct Link {
    stream: BufReader<StreamOwned<ClientConnection, TcpStream>>,
    pub key: String,
    pub address: String,
}

impl Link {
    /// `master` replaces the address in the project folder.
    pub fn open(root: &Path, master: Option<&str>) -> Result<Self> {
        use std::net::ToSocketAddrs;
        let join = invited(root, JOIN_FILE).with_context(|| {
            let path = join_file(root, JOIN_FILE);
            format!("{} was not found. The Master must run in the same project folder, and [scheduler] in clearpipe.toml needs workers", path.display())
        })?;
        let address = master.unwrap_or(&join.address).to_string();
        let to = address.to_socket_addrs().with_context(|| format!("{address} was not found"))?.next().context("there is no such address")?;
        let c = TcpStream::connect_timeout(&to, NET).with_context(|| format!("Cannot reach the Master at {address}"))?;
        c.set_read_timeout(Some(NET))?;
        c.set_write_timeout(Some(NET))?;
        c.set_nodelay(true)?;
        let tls = ClientConnection::new(join.config, join.server)?;
        Ok(Self { stream: BufReader::new(StreamOwned::new(tls, c)), key: join.key, address })
    }

    pub fn sync(&mut self, m: &Sync) -> Result<Reply> {
        send(self.stream.get_mut(), m)?;
        receive(&mut self.stream)?.context("The Master closed the connection")
    }
}

impl About {
    pub fn new(name: String, reserved: bool) -> Self {
        Self {
            key: String::new(),
            protocol: PROTOCOL,
            version: env!("CARGO_PKG_VERSION").into(),
            id: random(),
            name,
            reserved,
            leaving: false,
            load: Load::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn about(f: &Fleet, id: &str, busy: f32, spare_mb: u64) -> About {
        let load = Load { cores: 8, busy, total_mb: 64_000, spare_mb };
        About { key: f.key.clone(), id: id.into(), load, ..About::new(id.into(), false) }
    }

    fn sync(f: &Fleet, a: &About, jobs: Vec<Report>) -> Reply {
        f.sync(Sync { about: a.clone(), jobs })
    }

    fn errand() -> Errand {
        let order = Order { file: "a".into(), compare: None, env: "dev".into(), values: vec![], sys: HashMap::new(), release: String::new(), mem_mb: 0, timeout_ms: None, earlier: vec![] };
        Errand { id: "1/a/1".into(), what: Duty::Job { order: Box::new(order), unfinished: vec![] } }
    }

    fn report(phase: &str) -> Report {
        Report { id: "1/a/1".into(), phase: phase.into(), at: Snapshot::default(), ended: None }
    }

    fn silent_for(f: &Fleet, id: &str, t: Duration) {
        f.state().machines.get_mut(id).unwrap().seen = Instant::now().checked_sub(t).unwrap();
    }

    #[test]
    fn the_freest_machine_that_fits_gets_the_job() {
        let f = Fleet::default();
        let none = HashMap::new();
        let any = Wish::default();
        assert_eq!(f.choose(&any, &none, 4), Some(String::new()));
        assert_eq!(f.choose(&any, &HashMap::from([(String::new(), 4)]), 4), None);
        let full = HashMap::from([(String::new(), 4)]);
        sync(&f, &about(&f, "busy", 6.0, 30_000), vec![]);
        sync(&f, &about(&f, "free", 1.0, 30_000), vec![]);
        assert_eq!(f.choose(&any, &full, 4).unwrap(), "free");
        // Jobs that just started count, although the load does not show them yet.
        assert_eq!(f.choose(&any, &HashMap::from([(String::new(), 9), ("free".into(), 7)]), 9).unwrap(), "busy");
        // No memory left: only for a first job.
        sync(&f, &about(&f, "free", 1.0, 100), vec![]);
        assert_eq!(f.choose(&any, &HashMap::from([(String::new(), 4), ("free".into(), 1)]), 4).unwrap(), "busy");
        let named = Wish { name: Some("busy".into()), home: None, need: None };
        assert_eq!(f.choose(&named, &none, 4).unwrap(), "busy");
        assert_eq!(f.choose(&Wish { home: Some("free".into()), ..named.clone() }, &none, 4), None);
        f.sync(Sync { about: About { reserved: true, ..about(&f, "busy", 0.0, 30_000) }, jobs: vec![] });
        assert_eq!(f.choose(&any, &full, 4).unwrap(), "free");
        assert_eq!(f.choose(&named, &full, 4).unwrap(), "busy");
        silent_for(&f, "free", Duration::from_secs(6));
        assert_eq!(f.choose(&any, &full, 4), None);
        assert!(!f.is_lost("free") && !f.is_lost("") && !f.is_lost("unknown"));
        silent_for(&f, "free", LOST + Duration::from_secs(1));
        assert!(f.is_lost("free"));
    }

    #[test]
    fn a_pod_does_one_job_of_its_size_and_its_end_is_known_at_once() {
        let f = Arc::new(Fleet::new(false));
        let none = HashMap::new();
        let of = |gb: u64| Need { mem_mb: gb * 1024, cores: 1, queries: false };
        let wish = |gb: u64| Wish { need: Some(of(gb)), ..Wish::default() };
        let settings = cluster::Settings { worker: "w".into(), max_workers: 9, max_query_workers: 1, idle: Duration::from_secs(300), max_memory_mb: 9999, max_cores: 1 };
        let seen = |name: &str, gb: u64| Seen { name: name.into(), size: of(gb), leaving: false, ended: None, problem: None, unplaced: false };
        f.opened(Pod::new("a".into(), of(4)));
        f.opened(Pod::new("b".into(), of(2)));
        f.want(vec![of(1), of(1)], HashSet::new());
        assert_eq!(f.choose(&wish(1), &none, 4), None, "they have not connected");
        sync(&f, &about(&f, "a", 0.0, 1), vec![]);
        sync(&f, &about(&f, "b", 0.0, 1), vec![]);
        assert!(f.observe(vec![seen("a", 4), seen("b", 2)]).reached);
        assert_eq!(f.choose(&wish(1), &none, 4).unwrap(), "b", "the smallest that will do");
        assert_eq!(f.state().wants.len(), 1);
        assert_eq!(f.choose(&wish(3), &none, 4).unwrap(), "a");
        assert_eq!(f.choose(&wish(5), &none, 4), None);
        assert_eq!(f.choose(&Wish { home: Some("b".into()), ..wish(5) }, &none, 4).unwrap(), "b");
        let busy = HashMap::from([("b".to_string(), 1)]);
        assert_eq!(f.choose(&wish(1), &busy, 4).unwrap(), "a", "never two at a time");

        let job = std::thread::spawn({
            let f = f.clone();
            move || f.run("b", errand(), &Progress::default(), &|_| {})
        });
        while sync(&f, &about(&f, "b", 0.0, 1), vec![]).start.is_empty() {
            std::thread::sleep(Duration::from_millis(5));
        }
        f.want(vec![], HashSet::new());
        for p in f.state().pods.values_mut() {
            p.used = Instant::now().checked_sub(Duration::from_secs(3600)).unwrap();
        }
        assert_eq!(f.arrange(&settings).1, ["a"], "one with a job stays");
        assert_eq!(f.choose(&wish(1), &none, 4).unwrap(), "b", "one that is being closed gets no job");
        // It is gone for certain, because this master closed it.
        f.observe(vec![seen("b", 2)]);
        assert!(f.is_lost("a") && !f.is_lost("b"));
        let end = Some(End { out_of_memory: true, why: "OOMKilled".into() });
        f.observe(vec![Seen { ended: end, ..seen("b", 2) }]);
        assert!(matches!(job.join().unwrap(), Outcome::Failed { class: Class::Resource, .. }));
        assert!(f.is_lost("b"));
        assert_eq!(f.arrange(&settings).1, ["b"]);
        // One that disappears without a word may still be at work somewhere.
        f.opened(Pod::new("c".into(), of(1)));
        sync(&f, &about(&f, "c", 0.0, 1), vec![]);
        f.observe(vec![]);
        assert!(!f.is_lost("c"));
        let nobody = End { out_of_memory: false, why: String::new() };
        assert!(matches!(ended_with(&nobody, "x", "appending", false), Outcome::Failed { class: Class::Unsure, .. }));
        assert!(matches!(ended_with(&nobody, "x", "computing", true), Outcome::Failed { class: Class::Stopped, .. }));
    }

    #[test]
    fn a_query_takes_no_place_of_a_job() {
        let f = Arc::new(Fleet::default());
        let at = |f: &Arc<Fleet>| f.place("q", None).map(|p| p.name.clone()).map_err(|e| e.unwrap_or_default());
        let one = f.place("q", None).unwrap();
        assert_eq!((one.name.as_str(), one.memory_mb), ("", 1024));
        sync(&f, &about(&f, "w", 1.0, 30_000), vec![]);
        let two = f.place("q", None).unwrap();
        let three = f.place("q", None).unwrap();
        let _four = f.place("q", None).unwrap();
        assert_eq!([&two, &three].iter().filter(|p| p.name == "w").count(), 1 + usize::from(_four.name.is_empty()));
        assert_eq!(at(&f), Err(String::new()), "two on each machine");
        assert_eq!(f.choose(&Wish { name: Some("w".into()), ..Wish::default() }, &HashMap::new(), 1).unwrap(), "w", "a job does not wait");
        drop(one);
        assert_eq!(at(&f), Ok(String::new()));
        let f = Arc::new(Fleet::new(false));
        assert_eq!(at(&f), Err("no Worker is connected".into()));
        sync(&f, &about(&f, "small", 0.0, 1500), vec![]);
        assert_eq!(at(&f), Err(String::new()), "it has too little memory left");

        // In Kubernetes: Workers of their own, that take no jobs.
        let settings = cluster::Settings { worker: "w".into(), max_workers: 1, max_query_workers: 1, idle: Duration::from_secs(300), max_memory_mb: 9999, max_cores: 4 };
        let f = Arc::new(Fleet::new(false));
        assert!(f.place("x", Some(&settings)).is_err() && f.place("y", Some(&settings)).is_err());
        let need = cluster::query_need(&settings);
        assert_eq!(f.arrange(&settings).0, [need]);
        f.opened(Pod::new("q".into(), need));
        sync(&f, &about(&f, "q", 0.0, 1), vec![]);
        let any = Wish { need: Some(Need { mem_mb: 1024, cores: 1, queries: false }), ..Wish::default() };
        assert_eq!(f.choose(&any, &HashMap::new(), 4), None);
        let p = f.place("x", Some(&settings)).unwrap();
        assert_eq!(p.name, "q");
        assert!(f.place("y", Some(&settings)).is_err());
        let long_ago = Instant::now().checked_sub(Duration::from_secs(3600)).unwrap();
        f.state().waiting.clear();
        f.state().pods.get_mut("q").unwrap().used = long_ago;
        assert!(f.arrange(&settings).1.is_empty(), "it is at work");
        drop(p);
        f.state().pods.get_mut("q").unwrap().used = long_ago;
        assert_eq!(f.arrange(&settings).1, ["q"]);
    }

    /// What is read for a page can be read twice, so nobody waits as long as for a job.
    #[test]
    fn a_query_whose_worker_is_silent_is_given_up_soon() {
        let f = Arc::new(Fleet::new(false));
        let a = about(&f, "w", 0.0, 30_000);
        sync(&f, &a, vec![]);
        let p = f.place("q", None).unwrap();
        let look = std::thread::spawn(move || p.look(json!({ "sql": "x" }), "dev".into(), &Progress::default(), &|_| {}));
        while sync(&f, &a, vec![]).start.is_empty() {
            std::thread::sleep(Duration::from_millis(5));
        }
        silent_for(&f, "w", SILENT * 3 + Duration::from_secs(1));
        assert!(matches!(look.join().unwrap(), Outcome::Failed { class: Class::Machine, .. }));
        assert!(f.state().looks.is_empty() && f.state().jobs.is_empty());
    }

    #[test]
    fn only_a_worker_of_this_project_and_version_is_accepted() {
        let f = Fleet::default();
        let a = about(&f, "w", 0.0, 1);
        let refused = |a: About| f.sync(Sync { about: a, jobs: vec![] }).refused.is_some();
        assert!(refused(About { key: "x".into(), ..a.clone() }));
        assert!(refused(About { version: "0".into(), ..a.clone() }));
        assert!(!refused(a.clone()));
        assert!(refused(About { id: "other".into(), ..a.clone() }));
        silent_for(&f, "w", Duration::from_secs(6));
        assert!(!refused(About { id: "other".into(), ..a }));
    }

    #[test]
    fn a_worker_that_was_started_again_is_listed_once() {
        let f = Fleet::default();
        let old = about(&f, "w", 0.0, 1);
        sync(&f, &old, vec![]);
        silent_for(&f, "w", LOST + Duration::from_secs(1));
        let states = |f: &Fleet| f.list(&HashMap::new()).iter().skip(1).map(|m| m["state"].to_string()).collect::<Vec<_>>();
        assert_eq!(states(&f), ["\"lost\""]);
        sync(&f, &About { id: "new".into(), ..old }, vec![]);
        assert_eq!(states(&f), ["\"ready\""]);
    }

    /// Nothing is published before the phase is on record, and never by a machine that was given up.
    #[test]
    fn a_worker_that_comes_back_too_late_may_not_publish() {
        let f = Arc::new(Fleet::default());
        let a = about(&f, "w", 0.0, 30_000);
        sync(&f, &a, vec![]);
        let noted = Arc::new(AtomicUsize::new(0));
        let job = std::thread::spawn({
            let (f, noted) = (f.clone(), noted.clone());
            move || {
                let phase = |_: &str| _ = noted.fetch_add(1, Ordering::SeqCst);
                f.run("w", errand(), &Progress::default(), &phase)
            }
        });
        let until = |ok: &dyn Fn() -> bool| {
            while !ok() {
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        until(&|| sync(&f, &a, vec![]).start.len() == 1);
        // The answer was lost: it is told again.
        assert_eq!(sync(&f, &a, vec![]).start.len(), 1);
        assert_eq!(sync(&f, &a, vec![report("computing")]).noted[0].1, "starting");
        until(&|| sync(&f, &a, vec![report("computing")]).noted[0].1 == "computing");
        assert_eq!(noted.load(Ordering::SeqCst), 1);
        silent_for(&f, "w", LOST + Duration::from_secs(1));
        assert!(matches!(job.join().unwrap(), Outcome::Failed { class: Class::Machine, .. }));
        let r = sync(&f, &a, vec![report("publishing")]);
        assert_eq!((r.forget.len(), r.noted.len()), (1, 0));
    }

    /// A network disk that is gone with the network keeps the worker waiting when it looks for the
    /// master. Here a pipe that nobody writes to stands for the disk.
    #[test]
    #[cfg(unix)]
    fn a_worker_ends_its_jobs_in_time_although_the_project_folder_does_not_answer() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let f = Arc::new(Fleet::default());
        f.listen(&root, "127.0.0.1:0").unwrap();
        let program = root.join("job");
        std::fs::write(&program, "#!/bin/sh\necho $$ > pid.part; mv pid.part pid; exec sleep 100\n").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let until = |what: &str, ok: &dyn Fn() -> bool| {
            let end = Instant::now() + Duration::from_secs(20);
            while !ok() {
                assert!(Instant::now() < end, "never happened: {what}");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        std::thread::spawn({
            let root = root.clone();
            let o = crate::worker::Options { name: "w".into(), reserved: false, master: None, program, alone: None };
            move || crate::worker::run_until(&root, o, &Default::default(), Duration::from_secs(1))
        });
        until("it connects", &|| f.knows("w"));
        std::thread::spawn({
            let f = f.clone();
            move || f.run("w", errand(), &Progress::default(), &|_| {})
        });
        until("the job starts", &|| root.join("pid").exists());
        let pid: i32 = std::fs::read_to_string(root.join("pid")).unwrap().trim().parse().unwrap();
        let alive = || unsafe { libc::kill(pid, 0) } == 0;
        assert!(alive());
        let pipe = root.join("pipe");
        assert!(std::process::Command::new("mkfifo").arg(&pipe).status().unwrap().success());
        std::fs::rename(&pipe, join_file(&root, JOIN_FILE)).unwrap();
        // Refused, so it looks in the project folder for the master again.
        let other = About { id: "other".into(), ..about(&f, "w", 0.0, 1) };
        until("its job is ended", &|| {
            f.state().machines.insert("other".into(), Machine { about: other.clone(), seen: Instant::now() });
            !alive()
        });
    }
}
