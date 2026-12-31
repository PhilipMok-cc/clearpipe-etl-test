//! The program that serves: loads the services that are on, notices changes and keeps the records.
//! The master starts it and watches over it.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use rusqlite::Connection;
use scheduler::alert::{self, Mail};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

use crate::away::{Doing, Gate, Note};
use crate::def;
use crate::http::{self, Record, Registry, Site};
use crate::listen::{listen, Listener};
use crate::live::{broken_stamp, Live, Stamp, NO_WORKERS};
use crate::settings::Settings;
use crate::store::{self, Counts, Key, Place, Problem, Process, Status};
use crate::watch::{start_program, watch_folders, Busy, Timing, Watcher};
use crate::work::Outbox;

/// How often it looks for services that are switched on or off, and for changed files. A file must
/// look the same twice in a row, so that one that is still being written is left alone.
pub(crate) const LOOK_EVERY: Duration = Duration::from_secs(1);
/// A design in `dev` is used once its files have not changed for this long.
const QUIET: Duration = Duration::from_secs(3);
/// Told when a service outside `dev` should read its data again while its design waits.
const HELD: &str = "The design has changed since this version was loaded. The service keeps the version and the data it has until you choose “Use the new version” on its page, or give clearpipe service use.";
const TRY_AGAIN: Duration = Duration::from_secs(60);
/// Failed calls are told in groups.
const TELL_EVERY: Duration = Duration::from_secs(600);
const LOAD_LIMIT: Duration = Duration::from_secs(1800);
const PROBLEMS_PER_SAVE: usize = 100;
/// A worker that is started again soon is not worth a message.
const MISSED_AFTER: Duration = Duration::from_secs(30);

/// Tells people; on a worker it leaves that to the master.
#[derive(Clone)]
pub enum Teller {
    Here(Option<Mail>),
    Master(Arc<Mutex<Outbox>>),
}

impl Teller {
    pub fn tell(&self, targets: Vec<String>, subject: String, body: String) {
        match self {
            Self::Here(mail) => tell(mail.clone(), targets, subject, body),
            Self::Master(o) => o.lock().unwrap_or_else(PoisonError::into_inner).note(Note { targets, subject, body }),
        }
    }
}

/// Which executable this is.
pub fn build() -> String {
    let look = || {
        let m = std::fs::metadata(std::env::current_exe().ok()?).ok()?;
        let t = m.modified().ok()?.duration_since(std::time::UNIX_EPOCH).ok()?;
        Some(format!("{:x}-{:x}", m.len(), t.as_millis()))
    };
    look().unwrap_or_default()
}

#[derive(Default)]
struct Watched {
    /// How the files looked at the last look, and since when they look so.
    seen: Option<Stamp>,
    since: Option<Instant>,
    /// Outside `dev`: the choice of a new design that was acted on, when the files are next
    /// looked at, and whether a changed design holds up new data.
    met: bool,
    asked: Option<i64>,
    chosen: bool,
    look_at: Option<Instant>,
    held: bool,
    /// How they looked when loading failed.
    failed: Option<Stamp>,
    retry_at: Option<Instant>,
    /// The failure that people have been told about.
    told: Option<String>,
    calls_told_at: Option<Instant>,
    calls_failed: u64,
}

pub(crate) type LoadResult = (String, Result<Live, String>);

pub(crate) struct Manager {
    root: PathBuf,
    /// Where the state is kept.
    file: PathBuf,
    settings: Settings,
    db: Connection,
    registry: Registry,
    watched: HashMap<String, Watched>,
    loading: HashSet<String>,
    loaded: mpsc::UnboundedSender<LoadResult>,
    /// Services that wait for files, each on a thread of its own: a slow network disk holds up no
    /// other service.
    folders: HashMap<String, (Arc<AtomicBool>, std::thread::JoinHandle<()>)>,
    busy: Busy,
    /// Services that read messages, each on a thread of its own.
    listeners: HashMap<String, (Arc<AtomicBool>, std::thread::JoinHandle<()>)>,
    records: mpsc::UnboundedSender<Record>,
    teller: Teller,
    /// Other machines that run services; `None` when there are none, or when this is one.
    gate: Option<Arc<Gate>>,
    /// How the services on other machines were at the last look.
    away: HashMap<String, (Vec<Place>, Status, Option<store::Reading>)>,
    /// Workers that a service misses: since when, and whether people know.
    missed: HashMap<(String, String), (Instant, bool)>,
}

/// Serve until interrupted or asked to stop by the master.
pub async fn serve(root: PathBuf) -> Result<()> {
    let settings = Settings::load(&root)?;
    let mut db = store::open(&root)?;
    let listener = TcpListener::bind(settings.address)
        .await
        .with_context(|| format!("The address {} cannot be used; another program may be using it. You can change address in clearpipe.toml [service]", settings.address))?;
    let address = listener.local_addr()?;
    let tls = settings.tls.as_ref().map(|(c, k)| http::tls_acceptor(c, k)).transpose()?;
    let shown = format!("{}://{address}", if tls.is_some() { "https" } else { "http" });
    let pid = std::process::id();
    let me = Process { pid, build: build(), address: shown.clone(), started_at: store::now(), beat_at: store::now() };
    if !store::take_over(&mut db, &me)? {
        bail!("Another program already gives the services");
    }
    engine::tell!("ClearPipe services at {shown}");

    let registry = Registry::default();
    let (records, received) = mpsc::unbounded_channel();
    let (failures, mut failed_calls) = mpsc::unbounded_channel();
    let writer = std::thread::spawn({
        let db = store::open(&root)?;
        move || keep_records(db, received, failures)
    });
    let (stop, stopped) = watch::channel(false);
    let (new_tls, tls_now) = match tls {
        Some(t) => Some(watch::channel(t)).unzip(),
        None => (None, None),
    };
    let (notes, mut noted) = mpsc::unbounded_channel();
    let gate = settings.workers.map(|a| Gate::open(&root, &a.to_string(), records.clone(), notes)).transpose()?;
    let site = Site { registry: registry.clone(), records: records.clone(), gate: gate.clone() };
    let server = tokio::spawn(http::serve(listener, tls_now, site, stopped));

    let (loaded, mut results) = mpsc::unbounded_channel();
    let teller = Teller::Here(settings.mail.clone());
    let mut m = Manager::new(root.clone(), root.join(store::FILE), settings, registry, loaded, records, teller, gate)?;
    let mut tick = tokio::time::interval(LOOK_EVERY);
    let mut cert_seen = m.settings.tls.as_ref().map(|(c, k)| modified(&[c, k]));
    let mut interrupted = std::pin::pin!(asked_by_system());
    loop {
        tokio::select! {
            _ = &mut interrupted => break,
            Some((id, r)) = results.recv() => m.finish(&id, r)?,
            Some(n) = noted.recv() => m.teller.tell(n.targets, n.subject, n.body),
            Some((id, detail)) = failed_calls.recv() => m.call_failed(&id, &detail),
            _ = tick.tick() => {
                if store::beat(&m.db, pid)? {
                    break;
                }
                if let Err(e) = m.look() {
                    engine::log!("{e:#}");
                }
                if let (Some((c, k)), Some(send)) = (&m.settings.tls, &new_tls) {
                    let now = modified(&[c, k]);
                    if cert_seen.as_ref() != Some(&now) {
                        // The old certificate stays in use until both new files fit together.
                        if let Ok(t) = http::tls_acceptor(c, k) {
                            let _ = send.send(t);
                            cert_seen = Some(now);
                        }
                    }
                }
            }
        }
    }
    engine::tell!("Stopping: finishing the calls that are running.");
    let _ = stop.send(true);
    m.close().await;
    let _ = tokio::time::timeout(Duration::from_secs(60), server).await;
    m.registry.write().expect("no panic while held").clear();
    store::leave(&m.db, pid)?;
    drop(m);
    let _ = tokio::task::spawn_blocking(move || writer.join()).await;
    Ok(())
}

/// Ctrl+C, or the system or a service manager that ends the program. It listens from the moment it
/// is called, not only once somebody waits for it: until then such a signal ends the program at once.
pub fn asked_by_system() -> impl std::future::Future<Output = ()> {
    #[cfg(unix)]
    let (mut a, mut b) = {
        use tokio::signal::unix::{signal, SignalKind};
        (signal(SignalKind::interrupt()).ok(), signal(SignalKind::terminate()).ok())
    };
    // Closing the window of the program; Windows then waits a few seconds for it to end.
    #[cfg(windows)]
    let (mut a, mut b) = (tokio::signal::windows::ctrl_c().ok(), tokio::signal::windows::ctrl_close().ok());
    async move {
        tokio::select! {
            Some(_) = async { a.as_mut()?.recv().await } => {}
            Some(_) = async { b.as_mut()?.recv().await } => {}
            else => std::future::pending().await,
        }
    }
}

fn modified(files: &[&PathBuf]) -> Vec<Option<std::time::SystemTime>> {
    files.iter().map(|f| std::fs::metadata(f).and_then(|m| m.modified()).ok()).collect()
}

impl Manager {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        root: PathBuf,
        file: PathBuf,
        settings: Settings,
        registry: Registry,
        loaded: mpsc::UnboundedSender<LoadResult>,
        records: mpsc::UnboundedSender<Record>,
        teller: Teller,
        gate: Option<Arc<Gate>>,
    ) -> Result<Self> {
        Ok(Self {
            db: store::open_file(&file)?,
            root,
            file,
            settings,
            registry,
            watched: HashMap::new(),
            loading: HashSet::new(),
            loaded,
            folders: HashMap::new(),
            busy: Busy::default(),
            listeners: HashMap::new(),
            records,
            teller,
            gate,
            away: HashMap::new(),
            missed: HashMap::new(),
        })
    }

    /// Those that read messages finish the batch in hand, so that nothing has to be done twice.
    pub(crate) async fn close(&mut self) {
        let listeners: Vec<_> = self.listeners.drain().map(|(_, (stop, thread))| {
            stop.store(true, Ordering::Relaxed);
            thread
        }).collect();
        let ended = tokio::task::spawn_blocking(move || listeners.into_iter().for_each(|t| drop(t.join())));
        let _ = tokio::time::timeout(Duration::from_secs(60), ended).await;
        self.leave_folders(|_| true);
    }

    fn is_worker(&self) -> bool {
        matches!(self.teller, Teller::Master(_))
    }

    /// Take out the services that run on other machines, and note how they are doing.
    fn look_away(&mut self, on: Vec<String>) -> Result<Vec<String>> {
        let mut away = Vec::new();
        let mut here = Vec::new();
        for id in on {
            match def::load(&self.root, &id) {
                Ok(s) if !s.worker.is_empty() => away.push((s, store::switched_at(&self.db, &id)?)),
                // One that cannot be read stays what it was.
                Err(_) if self.away.contains_key(&id) => {}
                _ => here.push(id),
            }
        }
        let gone: Vec<String> = self.away.keys().filter(|id| !away.iter().any(|(s, _)| s.id == **id)).cloned().collect();
        for id in gone {
            if here.contains(&id) || !store::enabled(&self.db)?.contains(&id) {
                self.away.remove(&id);
                self.missed.retain(|(s, _), _| *s != id);
                store::clear_status(&self.db, &id)?;
            } else if let Some(s) = self.gate.as_ref().and_then(|g| g.wanted(&id)) {
                away.push(s);
            }
        }
        if let Some(g) = &self.gate {
            g.want(&away);
            let mut chosen = Vec::new();
            for (s, _) in &away {
                chosen.extend(store::renewed_at(&self.db, &s.id)?.map(|at| (s.id.clone(), at)));
            }
            g.renew(chosen);
        }
        for (s, _) in away {
            if self.registry.write().expect("no panic while held").remove(&s.id).is_some() {
                self.watched.remove(&s.id);
            }
            let (places, doing) = match &self.gate {
                Some(g) => g.look(&s.id),
                None => {
                    let status = Status { id: s.id.clone(), state: "failed".into(), message: NO_WORKERS.into(), ..Default::default() };
                    (Vec::new(), Doing { status, reading: None })
                }
            };
            self.miss(&s, &places);
            let now = (places, doing.status, doing.reading);
            if self.away.get(&s.id) == Some(&now) {
                continue;
            }
            let t = self.db.unchecked_transaction()?;
            store::clear_status(&t, &s.id)?;
            store::set_places(&t, &s.id, &now.0)?;
            store::set_status(&t, &now.1)?;
            if let Some(r) = &now.2 {
                store::set_reading(&t, &s.id, r)?;
            }
            t.commit()?;
            self.away.insert(s.id, now);
        }
        Ok(here)
    }

    /// Say when a worker stays away, and when it is back.
    fn miss(&mut self, s: &def::Service, places: &[Place]) {
        for p in places {
            let key = (s.id.clone(), p.worker.clone());
            if p.state != "lost" {
                if self.missed.remove(&key).is_some_and(|(_, told)| told) {
                    let subject = format!("Service “{}”: Worker “{}” is connected again", s.name, p.worker);
                    self.teller.tell(s.alert.clone(), subject, "It runs this service again.".to_string());
                }
                continue;
            }
            let (since, told) = self.missed.entry(key).or_insert((Instant::now(), false));
            if *told || since.elapsed() < MISSED_AFTER {
                continue;
            }
            *told = true;
            let left: Vec<&str> = places.iter().filter(|p| p.state == "ready").map(|p| p.worker.as_str()).collect();
            let effect = match (left.is_empty(), s.from) {
                (false, _) => format!("The service goes on, run by {}.", left.join(", ")),
                (true, def::From::Kafka) => "No machine reads messages now. They stay in Kafka and are handled when one is back.".to_string(),
                (true, _) => "Every call gets a 503 now.".to_string(),
            };
            self.teller.tell(s.alert.clone(), format!("Service “{}”: Worker “{}” is lost", s.name, p.worker), effect);
        }
    }

    fn current(&self, id: &str) -> Option<Arc<Live>> {
        self.registry.read().expect("no panic while held").get(id).cloned().flatten()
    }

    pub(crate) fn look(&mut self) -> Result<()> {
        let mut on = store::enabled(&self.db)?;
        if !self.is_worker() {
            on = self.look_away(on)?;
        }
        let off: Vec<String> = {
            let r = self.registry.read().expect("no panic while held");
            r.keys().filter(|id| !on.contains(id)).cloned().collect()
        };
        for id in off {
            // Calls that are running keep their copy until they are done.
            self.registry.write().expect("no panic while held").remove(&id);
            self.watched.remove(&id);
            store::clear_status(&self.db, &id)?;
        }
        let (files, on): (Vec<_>, Vec<_>) = on.into_iter().partition(|id| match def::load(&self.root, id) {
            Ok(s) => s.from == def::From::File,
            // One that cannot be read stays what it was.
            Err(_) => self.folders.contains_key(id),
        });
        self.leave_folders(|id| !files.iter().any(|f| f == id));
        for id in files {
            self.registry.write().expect("no panic while held").remove(&id);
            if self.folders.get(&id).is_some_and(|(_, t)| !t.is_finished()) {
                continue;
            }
            let start = Box::new(start_program);
            let w = Watcher::new(&self.root, &id, Timing::default(), start, self.busy.clone())?;
            let stop = Arc::new(AtomicBool::new(false));
            let thread = std::thread::spawn({
                let stop = stop.clone();
                move || watch_folders(w, &stop)
            });
            self.folders.insert(id, (stop, thread));
        }
        for id in on {
            if !self.loading.contains(&id) && self.should_load(&id)? {
                self.load(&id)?;
            }
        }
        self.listen();
        Ok(())
    }

    /// Start and stop reading messages, as the services that are loaded ask for.
    fn listen(&mut self) {
        let reads = |l: &Option<Arc<Live>>| l.as_ref().is_some_and(|l| l.service.from == def::From::Kafka);
        let wanted: Vec<String> = {
            let r = self.registry.read().expect("no panic while held");
            r.iter().filter(|(_, l)| reads(l)).map(|(id, _)| id.clone()).collect()
        };
        for (id, (stop, _)) in &self.listeners {
            if !wanted.contains(id) {
                stop.store(true, Ordering::Relaxed);
            }
        }
        // One that is ending keeps its place, so that a new one does not get in its way.
        self.listeners.retain(|_, (_, t)| !t.is_finished());
        for id in wanted {
            if self.listeners.contains_key(&id) {
                continue;
            }
            let stop = Arc::new(AtomicBool::new(false));
            let l = Listener {
                root: self.root.clone(),
                id: id.clone(),
                env: self.settings.env.clone(),
                teller: self.teller.clone(),
                db: self.file.clone(),
                registry: self.registry.clone(),
                records: self.records.clone(),
                runtime: tokio::runtime::Handle::current(),
                stop: stop.clone(),
            };
            let thread = std::thread::spawn({
                let id = id.clone();
                move || {
                    if let Err(e) = listen(l) {
                        engine::log!("service {id}: {e:#}");
                    }
                }
            });
            self.listeners.insert(id, (stop, thread));
        }
    }

    /// Stop watching for the services that `which` picks. Loads that are running go on.
    fn leave_folders(&mut self, which: impl Fn(&str) -> bool) {
        self.folders.retain(|id, (stop, _)| {
            let leave = which(id);
            if leave {
                stop.store(true, Ordering::Relaxed);
                let _ = store::clear_status(&self.db, id);
            }
            !leave
        });
    }

    fn should_load(&mut self, id: &str) -> Result<bool> {
        let known = self.registry.read().expect("no panic while held").contains_key(id);
        if !known {
            return Ok(true);
        }
        let live = self.current(id);
        if let Some(l) = live.as_ref().filter(|_| self.settings.env != "dev") {
            return self.should_renew(id, l);
        }
        let now = match &live {
            Some(l) => l.stamp_now(&self.root),
            None => Some(broken_stamp(&self.root, id)),
        };
        let w = self.watched.entry(id.to_string()).or_default();
        if w.seen != now || w.since.is_none() {
            w.seen.clone_from(&now);
            w.since = Some(Instant::now());
        }
        // Somebody who saves several files, or one file several times, is not done yet.
        let quiet = now.is_some() && w.since.is_some_and(|t| t.elapsed() >= QUIET);
        if w.retry_at.is_some_and(|t| Instant::now() >= t) {
            return Ok(true);
        }
        let used = w.failed.as_ref().or(live.as_ref().map(|l| &l.stamp));
        // After a failure, only a new change or the next try can help.
        let old = w.failed.is_none() && live.as_ref().is_some_and(|l| l.is_old(&self.root));
        Ok((quiet && used != now.as_ref()) || old)
    }

    /// Outside `dev` a service that works keeps its design until somebody chooses the new one.
    /// Its files are looked at only as often as it reads its data again, not every second.
    fn should_renew(&mut self, id: &str, live: &Arc<Live>) -> Result<bool> {
        let asked = store::renewed_at(&self.db, id)?;
        let w = self.watched.entry(id.to_string()).or_default();
        let retry = w.retry_at.is_some_and(|t| Instant::now() >= t);
        // What was chosen before it was loaded is in it already.
        if !std::mem::replace(&mut w.met, true) {
            w.asked = asked;
        }
        if w.asked != asked {
            (w.asked, w.chosen) = (asked, true);
            return Ok(true);
        }
        if w.chosen {
            // The new design could not be loaded; it is tried again like any other failure.
            return Ok(retry);
        }
        let now = Instant::now();
        let look_at = *w.look_at.get_or_insert(now + live.service.refresh);
        let due = w.failed.is_none() && !w.held && live.is_old(&self.root);
        if !(retry || due || now >= look_at) {
            return Ok(false);
        }
        w.look_at = Some(now + live.service.refresh);
        let told = w.told.is_some();
        if live.design_changed(&self.root) {
            w.held = true;
            // New data would come with the new design.
            let late = live.is_old(&self.root) || live.stamp_now(&self.root).is_some_and(|s| s != live.stamp);
            if late && !told {
                self.watched.entry(id.to_string()).or_default().told = Some(HELD.to_string());
                self.tell(&live.service.alert, &format!("Service “{}” reads no new data", live.service.name), HELD);
            }
            return Ok(false);
        }
        w.held = false;
        Ok(retry || live.is_old(&self.root) || live.stamp_now(&self.root).is_some_and(|s| s != live.stamp))
    }

    fn load(&mut self, id: &str) -> Result<()> {
        self.loading.insert(id.to_string());
        let first = !self.registry.read().expect("no panic while held").contains_key(id);
        if first {
            self.registry.write().expect("no panic while held").insert(id.to_string(), None);
            store::set_status(&self.db, &Status { id: id.to_string(), state: "loading".into(), ..Default::default() })?;
        }
        let (root, id, done) = (self.root.clone(), id.to_string(), self.loaded.clone());
        let (env, memory) = (self.settings.env.clone(), self.settings.memory_mb);
        tokio::spawn(async move {
            let work = tokio::spawn({
                let id = id.clone();
                async move { tokio::time::timeout(LOAD_LIMIT, Live::load(&root, &id, &env, memory)).await }
            });
            let r = match work.await {
                Ok(Ok(r)) => r.map_err(|e| format!("{e:#}")),
                Ok(Err(_)) => Err(format!("Loading took more than {} minutes", LOAD_LIMIT.as_secs() / 60)),
                Err(e) => Err(format!("the program failed while loading: {e}")),
            };
            let _ = done.send((id, r));
        });
        Ok(())
    }

    pub(crate) fn finish(&mut self, id: &str, result: Result<Live, String>) -> Result<()> {
        self.loading.remove(id);
        // It may have been switched off in the meantime.
        if !self.registry.read().expect("no panic while held").contains_key(id) {
            return Ok(());
        }
        let old = self.current(id);
        match result {
            Ok(live) => {
                let live = Arc::new(live);
                store::set_status(&self.db, &ready(&live, ""))?;
                self.registry.write().expect("no panic while held").insert(id.to_string(), Some(live.clone()));
                let w = self.watched.entry(id.to_string()).or_default();
                (w.failed, w.retry_at, w.held, w.look_at, w.chosen) = (None, None, false, None, false);
                if w.told.take().is_some() {
                    self.tell(&live.service.alert, &format!("Service “{}” is back to normal", live.service.name), "The new data and settings are loaded.");
                }
            }
            Err(e) => {
                let stamp = match &old {
                    Some(l) => l.stamp_now(&self.root),
                    None => Some(broken_stamp(&self.root, id)),
                };
                let w = self.watched.entry(id.to_string()).or_default();
                w.failed = stamp;
                w.retry_at = Some(Instant::now() + TRY_AGAIN);
                let new = w.told.as_ref() != Some(&e);
                w.told = Some(e.clone());
                let status = match &old {
                    Some(l) => ready(l, &e),
                    None => Status { id: id.to_string(), state: "failed".into(), message: e.clone(), ..Default::default() },
                };
                store::set_status(&self.db, &status)?;
                if new {
                    engine::log!("service {id}: {e}");
                    let (name, alert) = match (&old, def::load(&self.root, id)) {
                        (_, Ok(s)) => (s.name, s.alert),
                        (Some(l), _) => (l.service.name.clone(), l.service.alert.clone()),
                        _ => (id.to_string(), Vec::new()),
                    };
                    let (subject, state) = match &old {
                        Some(_) => (format!("Service “{name}” could not update"), "The service goes on, still with the old data and settings."),
                        None if def::load(&self.root, id).is_ok_and(|s| s.from == def::From::Kafka) => {
                            (format!("Service “{name}” cannot start"), "Messages stay in Kafka and are handled after this is put right.")
                        }
                        None if self.is_worker() => (format!("Service “{name}” cannot start"), "This machine takes no calls; other machines that run the service go on."),
                        None => (format!("Service “{name}” cannot start"), "Every call gets a 503 now."),
                    };
                    self.tell(&alert, &subject, &format!("{state}\nReason: {e}\nIt tries again every minute."));
                }
            }
        }
        Ok(())
    }

    fn call_failed(&mut self, id: &str, detail: &str) {
        let Ok(s) = def::load(&self.root, id) else { return };
        let w = self.watched.entry(id.to_string()).or_default();
        w.calls_failed += 1;
        if w.calls_told_at.is_some_and(|t| t.elapsed() < TELL_EVERY) {
            return;
        }
        let n = std::mem::take(&mut w.calls_failed);
        w.calls_told_at = Some(Instant::now());
        let body = format!("{n} calls have failed since the last mail.\nThe latest: {detail}\nNo more mails of this kind for ten minutes.");
        self.tell(&s.alert, &format!("Service “{}” has failed calls", s.name), &body);
    }

    fn tell(&self, targets: &[String], subject: &str, body: &str) {
        self.teller.tell(targets.to_vec(), subject.to_string(), body.to_string());
    }
}

pub(crate) fn tell(mail: Option<Mail>, targets: Vec<String>, subject: String, body: String) {
    std::thread::spawn(move || {
        for t in targets {
            let id = format!("service-{}", store::now());
            if let Err(e) = alert::send(mail.as_ref(), &t, &subject, &body, &id) {
                engine::log!("Could not tell {t}: {e:#}");
            }
        }
    });
}

fn ready(l: &Live, message: &str) -> Status {
    Status {
        id: l.service.id.clone(),
        state: "ready".into(),
        message: message.to_string(),
        version: l.ir.version.clone(),
        biz_date: l.biz_date().unwrap_or_default().to_string(),
        shared_rows: l.shared.rows() as i64,
        loaded_at: l.loaded_at.duration_since(std::time::UNIX_EPOCH).ok().map(|d| d.as_millis() as i64),
        at: 0,
    }
}

/// Collect the records and write them once a second, so that a call never waits for the disk.
fn keep_records(mut db: Connection, mut records: mpsc::UnboundedReceiver<Record>, failures: mpsc::UnboundedSender<(String, String)>) {
    let mut cleaned: Option<Instant> = None;
    let mut open = true;
    while open {
        let mut counts: HashMap<Key, Counts> = HashMap::new();
        let mut problems: Vec<Problem> = Vec::new();
        loop {
            match records.try_recv() {
                Ok(r) => {
                    let at = store::now();
                    counts.entry((r.service.clone(), r.caller.clone(), at / 60_000)).or_default().add(r.status, r.ms);
                    if r.status >= 500 {
                        let _ = failures.send((r.service.clone(), format!("{} ({}) {}", r.status, r.request, r.detail.clone().unwrap_or(r.code.clone()))));
                    }
                    if r.status >= 400 && problems.len() < PROBLEMS_PER_SAVE {
                        problems.push(Problem {
                            service: r.service,
                            at,
                            caller: r.caller,
                            request: r.request,
                            status: r.status,
                            code: r.code,
                            detail: r.detail.unwrap_or_default(),
                        });
                    }
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    open = false;
                    break;
                }
            }
        }
        if !counts.is_empty() {
            if let Err(e) = store::save(&mut db, &counts, &problems) {
                engine::log!("Cannot keep the service log: {e:#}");
            }
        }
        if cleaned.is_none_or(|t| t.elapsed() > Duration::from_secs(3600)) {
            let _ = store::clean(&db);
            cleaned = Some(Instant::now());
        }
        if open {
            std::thread::sleep(Duration::from_secs(1));
        }
    }
}

/// What the master does once a second: keep the program that serves running while any service is on.
pub struct Keeper {
    root: PathBuf,
    program: PathBuf,
    build: String,
    child: Option<Child>,
    start_at: Instant,
    /// Starts in a row that did not last.
    short: u32,
}

impl Keeper {
    pub fn new(root: &Path) -> Result<Self> {
        Ok(Self {
            root: root.to_path_buf(),
            program: std::env::current_exe()?,
            build: build(),
            child: None,
            start_at: Instant::now(),
            short: 0,
        })
    }

    pub fn round(&mut self) -> Result<()> {
        // Without services there is nothing to do, and no reason to make a file.
        if !self.root.join(store::FILE).exists() {
            return Ok(());
        }
        let db = store::open(&self.root)?;
        let wanted = !store::enabled(&db)?.is_empty();
        let running = store::process(&db)?.filter(|p| p.alive());
        if let Some(c) = &mut self.child {
            if let Some(status) = c.try_wait()? {
                self.child = None;
                if !status.success() {
                    self.short += 1;
                    let wait = Duration::from_secs(1 << self.short.min(6));
                    self.start_at = Instant::now() + wait;
                    // A crash leaves its place behind.
                    if let Some(p) = &running {
                        store::leave(&db, p.pid)?;
                    }
                    self.tell_stopped(&db, &status.to_string(), wait);
                    return Ok(());
                }
            } else if self.start_at.elapsed() > Duration::from_secs(60) {
                self.short = 0;
            }
        }
        match running {
            // Another executable has been installed since it started.
            Some(p) if !wanted || p.build != self.build => store::ask_to_stop(&db)?,
            Some(_) => {}
            None if wanted && self.child.is_none() && Instant::now() >= self.start_at => {
                self.start_at = Instant::now();
                let child = Command::new(&self.program).args(["service", "serve"]).current_dir(&self.root).stdin(Stdio::null()).spawn();
                self.child = Some(child.context("Cannot start the service program")?);
            }
            None => {}
        }
        Ok(())
    }

    fn tell_stopped(&self, db: &Connection, status: &str, wait: Duration) {
        engine::log!("The program that serves has ended ({status}); starting it again in {} s", wait.as_secs());
        // Once for a row of failures.
        if self.short != 1 {
            return;
        }
        let on = store::enabled(db).unwrap_or_default();
        let services = on.iter().filter_map(|id| def::load(&self.root, id).ok());
        let mut targets: Vec<String> = services.flat_map(|s| s.alert).collect();
        targets.sort();
        targets.dedup();
        let mail = Settings::load(&self.root).ok().and_then(|s| s.mail);
        tell(mail, targets, "The service program stopped unexpectedly".to_string(), format!("{status}\nIt starts again by itself in {} seconds.", wait.as_secs()));
    }

    /// Before the master ends.
    pub fn stop(&mut self) {
        let Some(mut c) = self.child.take() else { return };
        if let Ok(db) = store::open(&self.root) {
            let _ = store::ask_to_stop(&db);
        }
        for _ in 0..100 {
            if !matches!(c.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let _ = c.kill();
        let _ = c.wait();
    }
}
