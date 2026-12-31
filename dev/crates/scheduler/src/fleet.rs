//! The machines that do the work: this one, and those where `clearpipe worker` runs.
//!
//! A worker opens the same project folder, connects to the master and tells five times a second
//! what it has in hand; the answer says what to start, stop or forget. Both sides tell everything
//! each time, so a lost message does no harm. A worker that cannot reach the master for
//! [`GIVE_UP`] ends its jobs; the master waits for [`LOST`] before it gives them to another
//! machine, so that two machines never do the same job at the same time.

use std::collections::{BTreeMap, HashMap};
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
const MAX_LINE: u64 = 64 << 20;
/// Goes up when master and worker of different versions would misunderstand each other.
const PROTOCOL: u32 = 1;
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
    /// The phase it is in or wants to enter; it waits until the master has noted it.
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
    pub order: Order,
    pub unfinished: Vec<PathBuf>,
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
}

#[derive(Default)]
struct State {
    machines: BTreeMap<String, Machine>,
    jobs: HashMap<String, Handed>,
}

pub struct Fleet {
    key: String,
    since: Instant,
    state: Mutex<State>,
    here: Mutex<Option<Gauge>>,
}

/// What a job asks of its machine.
#[derive(Debug, Clone, Default)]
pub struct Wish {
    /// The name in `worker`.
    pub name: Option<String>,
    /// Where the files are that it reads from the machine's own disk; empty for the master's machine.
    pub home: Option<String>,
}

impl Default for Fleet {
    fn default() -> Self {
        Self { key: random(), since: Instant::now(), state: Mutex::default(), here: Mutex::new(Gauge::new().ok()) }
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
        let state = self.state();
        let jobs = |name: &str| busy.get(name).copied().unwrap_or(0);
        let has_room = |name: &str, l: &Load| jobs(name) < most && (jobs(name) == 0 || l.spare_mb >= ROOM_MB);
        let fits = |name: &str, reserved: bool| {
            let named = wish.name.as_deref() == Some(name);
            (named || (wish.name.is_none() && !reserved)) && wish.home.as_deref().is_none_or(|h| h == name)
        };
        let mut found: Vec<(String, Load)> = Vec::new();
        if fits("", false) && jobs("") < most {
            // Alone, it needs no measuring.
            let load = if state.machines.is_empty() { Load::default() } else { self.here() };
            if state.machines.is_empty() || has_room("", &load) {
                found.push((String::new(), load));
            }
        }
        for m in state.machines.values().filter(|m| m.seen.elapsed() < SILENT && !m.about.leaving) {
            let (name, load) = (&m.about.name, &m.about.load);
            if fits(name, m.about.reserved) && has_room(name, load) {
                found.push((name.clone(), load.clone()));
            }
        }
        // A job that has just started does not show in the load yet.
        let used = |(name, l): &(String, Load)| (l.busy.max(jobs(name) as f32)) / l.cores.max(1) as f32;
        found.sort_by(|a, b| used(a).total_cmp(&used(b)).then(b.1.spare_mb.cmp(&a.1.spare_mb)).then(a.0.cmp(&b.0)));
        found.into_iter().next().map(|x| x.0)
    }

    pub fn knows(&self, name: &str) -> bool {
        self.state().machines.values().any(|m| m.about.name == name && m.seen.elapsed() < SILENT)
    }

    /// Whether what was on the disk of this machine has to be made again elsewhere.
    pub fn is_lost(&self, name: &str) -> bool {
        let seen = self.state().machines.values().filter(|m| m.about.name == name).map(|m| m.seen).max();
        !name.is_empty() && seen.unwrap_or(self.since).elapsed() > LOST
    }

    /// Have a machine do a job, and wait for the result.
    pub fn run(&self, name: &str, errand: Errand, live: &Progress, phase: &dyn Fn(&str)) -> Outcome {
        let id = errand.id.clone();
        {
            let mut s = self.state();
            let to = s.machines.values().filter(|m| m.about.name == name).max_by_key(|m| m.seen).map(|m| m.about.id.clone());
            let Some(to) = to else { return broken_off("starting", &format!("Worker “{name}” has left")) };
            s.jobs.insert(id.clone(), Handed { to, errand, report: None, noted: "starting".into(), stop: false });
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
                    if let Some(o) = r.ended.clone() {
                        s.jobs.remove(&id);
                        return o;
                    }
                    if r.phase != noted {
                        wanted = Some(r.phase.clone());
                    }
                }
                if seen.is_none_or(|t| t.elapsed() > LOST) {
                    s.jobs.remove(&id);
                    return match broken_off(&noted, &format!("Worker “{name}” has not been heard from for {} seconds", LOST.as_secs())) {
                        Outcome::Failed { class: Class::Machine, message } if stop => Outcome::failed(Class::Stopped, message),
                        o => o,
                    };
                }
            }
            if let Some(p) = wanted {
                // On record first; the worker goes on when it hears of it.
                phase(&p);
                if let Some(j) = self.state().jobs.get_mut(&id) {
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
        let mut out = vec![row("", &self.here(), "ready")];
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
        let order = Order { file: "a".into(), env: "dev".into(), values: vec![], sys: HashMap::new(), release: String::new(), mem_mb: 0, timeout_ms: None, earlier: vec![] };
        Errand { id: "1/a/1".into(), order, unfinished: vec![] }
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
        let named = Wish { name: Some("busy".into()), home: None };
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
}
