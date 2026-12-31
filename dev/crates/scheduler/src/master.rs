//! The master: decides what may run now, starts it, and records what happened.
//!
//! All decisions are made from the state file inside one transaction per round. A person's
//! command only changes the state file; the master picks it up on its next round.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use rusqlite::{params, Connection};
use serde_json::json;

use crate::alert;
use crate::arrivals::{Answer, Arrivals};
use crate::claim::{Claim, Taken};
use crate::cluster::{self, Need};
use crate::def::{self, base_id, parse_span, split_call, Job, Param, Schedule};
use crate::fleet::{Duty, Errand, Fleet, Place, Wish, LOST};
use crate::program::{Apart, Order};
use crate::project::{secret_env, Issue, Project, Run};
use crate::run_if;
use crate::runner::{finished, Call, Class, LocalRunner, Outcome, Runner, Script, Task, Usage, Work};
use crate::state::{self, Batch, JobRow, Step};
use crate::when::Slot;
use connectors::remote::Remote;
use engine::runner::unfinished_folders;
use engine::Progress;

/// Conditions and replies are waited for this long unless the job says otherwise.
const DEFAULT_WAIT: i64 = 12 * 3600;
/// Independent dates of one schedule that may run side by side.
const PARALLEL_DATES: usize = 4;
/// After a first alert, further failures of the same batch are gathered for this long.
const ALERT_EVERY_MS: i64 = 10 * 60_000;
const ALERT_TRIES: i64 = 6;

const NOT_MET: &str = "The condition does not hold: ";
const NEEDS_PERSON: &str = "Someone must confirm before it starts";
const NO_LONGER_WAITING: &str = "Waiting has stopped. The other side may still be at work or may have finished; ask them first";

struct Finished {
    batch_id: i64,
    job_id: String,
    attempt: i64,
    outcome: Outcome,
}

/// A job in progress.
struct Hand {
    live: Arc<Progress>,
    /// See [`crate::project::PipeInfo::shares`].
    shares: Vec<String>,
}

/// What the jobs in progress leave to others.
#[derive(Default)]
struct Room {
    /// The number of jobs on each machine.
    busy: HashMap<String, usize>,
    shares: HashSet<String>,
    /// What jobs need that wait for a Worker, and the Workers whose files are still needed: only when
    /// Kubernetes opens Workers.
    wants: Vec<Need>,
    homes: HashSet<String>,
    /// The reason is the same for every job that waits; once is enough.
    told: bool,
}

type Compared = ((u64, chrono::DateTime<chrono::FixedOffset>, bool), String);

pub struct Scheduler {
    /// With the design that new runs get.
    project: RwLock<Arc<Project>>,
    /// Designs that only runs from before still work with, by the name of their package.
    older: Mutex<HashMap<String, Arc<Project>>>,
    /// What the files and the installation looked like when they were compared, and the result.
    seen: Mutex<Option<Compared>>,
    db: Arc<Mutex<Connection>>,
    runner: Arc<dyn Runner>,
    /// Runs the pipelines, each in a program of its own. Not set: they run in this one.
    program: OnceLock<PathBuf>,
    clock: Box<dyn Fn() -> i64 + Send + Sync>,
    tx: Mutex<Sender<Finished>>,
    rx: Mutex<Receiver<Finished>>,
    /// In this order: the claim goes before the lock.
    lock: Mutex<Option<(Claim, File)>>,
    stop: AtomicBool,
    /// Other machines, once this is the master and accepts them.
    fleet: OnceLock<Arc<Fleet>>,
    /// Set when Kubernetes opens Workers for this master.
    cluster: OnceLock<cluster::Settings>,
    /// How large a Worker a job needs, by batch, job and attempt, and the size of its files in MB.
    needs: Mutex<HashMap<(i64, String, i64), (Need, u64)>>,
    /// Work in progress, by batch, job and attempt.
    live: Mutex<HashMap<(i64, String, i64), Hand>>,
    progress_at: Mutex<Option<Instant>>,
    /// Messages on their way, by alert.
    sending: Mutex<HashMap<i64, JoinHandle<()>>>,
    arrivals: Arrivals,
}

pub(crate) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

impl Project {
    /// The same as `Scheduler::check_alone`, without opening the state file.
    pub fn check_alone(&self) -> Result<()> {
        Claim::check(&self.root, &self.settings.state_file)
    }
}

impl Scheduler {
    pub fn open(root: &Path) -> Result<Arc<Self>> {
        Self::for_project(Project::open(root)?)
    }

    pub fn for_project(project: Project) -> Result<Arc<Self>> {
        Self::with(project, Arc::new(LocalRunner), Box::new(now_ms))
    }

    pub fn with(
        project: Project,
        runner: Arc<dyn Runner>,
        clock: Box<dyn Fn() -> i64 + Send + Sync>,
    ) -> Result<Arc<Self>> {
        let db = state::open(&project.settings.state_file)?;
        let (tx, rx) = channel();
        Ok(Arc::new(Self {
            project: RwLock::new(Arc::new(project)),
            older: Mutex::default(),
            seen: Mutex::default(),
            db: Arc::new(Mutex::new(db)),
            runner,
            program: OnceLock::new(),
            clock,
            tx: Mutex::new(tx),
            rx: Mutex::new(rx),
            lock: Mutex::new(None),
            stop: AtomicBool::new(false),
            fleet: OnceLock::new(),
            cluster: OnceLock::new(),
            needs: Mutex::default(),
            live: Mutex::default(),
            progress_at: Mutex::default(),
            sending: Mutex::default(),
            arrivals: Arrivals::default(),
        }))
    }

    /// Let the executable `program` run the pipelines, so that one that uses up the memory does not
    /// take the master with it.
    pub fn run_apart(&self, program: PathBuf) {
        let _ = self.program.set(program);
    }

    pub fn now(&self) -> i64 {
        (self.clock)()
    }

    pub fn db(&self) -> MutexGuard<'_, Connection> {
        self.db.lock().unwrap_or_else(|e| e.into_inner())
    }

    // ---- which design ----

    /// The project with the design that new runs get.
    pub fn project(&self) -> Arc<Project> {
        Arc::clone(&self.project.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// The files are only compared when something is not as it was.
    fn in_use(&self, root: &Path) -> Result<String> {
        let Some(i) = versions::installed(root)? else { return Ok(String::new()) };
        let now = (versions::stamp(root)?, i.at, i.copying);
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, name)) = seen.as_ref().filter(|(s, _)| *s == now) {
            return Ok(name.clone());
        }
        let name = versions::in_use(root)?;
        *seen = Some((now, name.clone()));
        Ok(name)
    }

    /// Runs that began with the files of the project go on with the copy `kept` of them.
    pub fn go_on_with(&self, kept: &str) -> Result<()> {
        self.db().execute("UPDATE batches SET release = ?1 WHERE release = '' AND status <> 'done'", params![kept])?;
        Ok(())
    }

    /// The designs that runs which are not done began with.
    pub fn designs_needed(&self) -> Result<Vec<String>> {
        let db = self.db();
        let mut q = db.prepare("SELECT DISTINCT release FROM batches WHERE status <> 'done'")?;
        let all = q.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
        Ok(all)
    }

    /// Notice a package that was installed since, or a change after it. What only counts when the program starts, such as
    /// the place of the state file, stays as it was.
    pub fn refresh(&self) -> Result<()> {
        let old = self.project();
        let name = self.in_use(&old.root)?;
        if name == old.release {
            return Ok(());
        }
        let mut new = Project::of_release(&old.root, &name)?;
        new.settings.state_file = old.settings.state_file.clone();
        new.settings.workers = old.settings.workers.clone();
        *self.project.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(new);
        Ok(())
    }

    /// The project with the design that a run began with, also when another package was installed
    /// in the meantime.
    fn of(&self, b: &Batch) -> Arc<Project> {
        let now = self.project();
        if now.release == b.release {
            return now;
        }
        let mut older = self.older.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = older.get(&b.release) {
            return Arc::clone(p);
        }
        match Project::of_release(&now.root, &b.release) {
            Ok(mut p) => {
                p.settings.state_file = now.settings.state_file.clone();
                let p = Arc::new(p);
                older.insert(b.release.clone(), Arc::clone(&p));
                p
            }
            Err(e) => {
                engine::log!("Scheduler: run {} goes on with the present design: {e:#}", b.id);
                now
            }
        }
    }

    // ---- being the master ----

    /// Become the one master of this project. `false` when another process already is.
    pub fn take_over(&self) -> Result<bool> {
        let mut held = self.lock.lock().expect("no panic while held");
        if held.is_some() {
            return Ok(true);
        }
        let f = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.project().settings.state_file.with_extension("lock"))?;
        // The system drops the lock when the process ends, however it ends.
        match f.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
            Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
        }
        // The lock is next to the state file, so a master with another one is not kept out by it.
        let claim = Claim::take(&self.project().root, &self.project().settings.state_file)?;
        *held = Some((claim, f));
        drop(held);
        self.recover()?;
        Ok(true)
    }

    /// Whether this is the master now, and not one that waits to take over.
    pub fn in_charge(&self) -> bool {
        self.lock.lock().expect("no panic while held").is_some()
    }

    /// An error when a master with another state file works on this project: what is asked here would
    /// never reach it.
    pub fn check_alone(&self) -> Result<()> {
        self.project().check_alone()
    }

    /// Settle jobs that were running when the previous master stopped.
    fn recover(&self) -> Result<()> {
        let now = self.now();
        let mut db = self.db();
        let tx = state::begin(&mut db)?;
        for mut j in state::running_jobs(&tx)? {
            let outcome = match j.phase.as_str() {
                // Nothing of ours was running: the other side is working on it.
                "callback" | "poll" => continue,
                "polling" => {
                    j.phase = "poll".into();
                    j.poll_at = Some(now);
                    state::save_job(&tx, &j)?;
                    continue;
                }
                "appending" => Outcome::failed(
                    Class::Unsure,
                    "The program stopped while writing to a table, so the rows may be there already. Check first, then decide whether to resume",
                ),
                "changing" => Outcome::failed(
                    Class::Unsure,
                    "The program stopped, and the pipeline has SQL that takes effect at once and cannot be undone. Check first, then decide whether to resume",
                ),
                "command" => {
                    let b = state::batch_by_id(&tx, j.batch_id)?;
                    if plan(&b)?.job(&j.job_id).is_some_and(can_repeat) {
                        Outcome::failed(Class::Machine, "The program stopped while a command was running")
                    } else {
                        Outcome::failed(Class::Unsure, "The program stopped while a command was running. The command may still be running or may have finished; check before you resume")
                    }
                }
                "calling" => {
                    let b = state::batch_by_id(&tx, j.batch_id)?;
                    let s = plan(&b)?;
                    let again = s.job(&j.job_id).is_some_and(can_repeat);
                    if again {
                        Outcome::failed(Class::Machine, "The program stopped during a call")
                    } else {
                        Outcome::failed(Class::Unsure, "The program stopped during a call, and the other side may have received it. Check before you resume")
                    }
                }
                _ => Outcome::failed(Class::Machine, "The program stopped; results that were not complete are not published"),
            };
            let elsewhere = (!j.worker.is_empty()).then(|| (j.batch_id, j.job_id.clone()));
            self.settle_job(&tx, j, outcome, now, true)?;
            if let Some((batch, job)) = elsewhere {
                // The other machine may still be at it, until it notices that this master is new or gone.
                let then = now + LOST.as_millis() as i64;
                tx.execute("UPDATE jobs SET retry_at = ?3 WHERE batch_id = ?1 AND job_id = ?2 AND status = 'retry'", params![batch, job, then])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Run rounds on a thread of its own until [`Scheduler::shutdown`].
    pub fn spawn(self: &Arc<Self>) -> std::thread::JoinHandle<()> {
        let me = Arc::clone(self);
        std::thread::spawn(move || {
            let (mut waiting, mut told) = (false, false);
            while !me.stop.load(Ordering::Relaxed) {
                match me.take_over() {
                    Ok(true) => {
                        waiting = false;
                        if let Err(e) = me.accept_workers() {
                            if !std::mem::replace(&mut told, true) {
                                engine::log!("Scheduler: {e:#}");
                            }
                        }
                        if let Err(e) = me.round(true) {
                            engine::log!("Scheduler: {e:#}");
                            // Its jobs end with this program, before they do the other one's work again.
                            if e.is::<Taken>() {
                                std::process::exit(1);
                            }
                        }
                    }
                    Ok(false) if !waiting => {
                        waiting = true;
                        engine::log!("Scheduler: another ClearPipe is in charge; this one only shows pages and takes commands.");
                    }
                    Ok(false) => {}
                    Err(e) => engine::log!("Scheduler: {e:#}"),
                }
                me.wait(Duration::from_millis(500));
            }
        })
    }

    /// Once there can be no other master.
    fn accept_workers(&self) -> Result<()> {
        let project = self.project();
        let settings = &project.settings;
        if settings.workers.is_empty() || self.program.get().is_none() || self.fleet.get().is_some() {
            return Ok(());
        }
        let api = settings.kubernetes.as_ref().and_then(|k| Some((cluster::Api::of_this_pod()?, k)));
        // On a machine outside Kubernetes the same project runs without Pods.
        if settings.kubernetes.is_some() && api.is_none() {
            engine::log!("Scheduler: this is not a Pod in Kubernetes, so no Workers are opened");
        }
        let fleet = Arc::new(Fleet::new(settings.master_runs_pipelines.unwrap_or(api.is_none())));
        // Rows that a master before this one kept for the pages.
        let _ = std::fs::remove_dir_all(project.root.join(engine::look::SHARED));
        fleet.listen(&project.root, &settings.workers)?;
        if let Some((api, k)) = api {
            cluster::keep(api?, Arc::clone(&fleet), k.clone());
            let _ = self.cluster.set(k.clone());
        }
        let _ = self.fleet.set(fleet);
        Ok(())
    }

    /// The machines and what they have to spare; empty when this one does everything.
    pub fn machines(&self, c: &Connection) -> Result<Vec<serde_json::Value>> {
        let Some(fleet) = self.fleet.get() else { return Ok(Vec::new()) };
        Ok(fleet.list(&count(&state::running_jobs(c)?)))
    }

    pub fn shutdown(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// Sleep until a job ends, or for `t` at most.
    pub fn wait(&self, t: Duration) {
        let done = self.rx.lock().expect("no panic while held").recv_timeout(t);
        if let Ok(f) = done {
            let _ = self.tx.lock().expect("no panic while held").send(f);
        }
    }

    /// One round. `auto` also starts dates that are due by the clock.
    pub fn round(&self, auto: bool) -> Result<()> {
        self.refresh()?;
        if let Some((claim, _)) = self.lock.lock().expect("no panic while held").as_mut() {
            claim.renew()?;
        }
        let mut ended = Vec::new();
        {
            let rx = self.rx.lock().expect("no panic while held");
            while let Ok(f) = rx.try_recv() {
                ended.push(f);
            }
        }
        let now = self.now();
        let mut db = self.db();
        let tx = state::begin(&mut db)?;
        for f in ended {
            self.live().remove(&(f.batch_id, f.job_id.clone(), f.attempt));
            let Some(j) = state::job_by_id(&tx, f.batch_id, &f.job_id)? else { continue };
            // A result that arrives after the job was given up belongs to nobody.
            if j.status == "run" && j.attempt == f.attempt {
                self.settle_job(&tx, j, f.outcome, now, false)?;
            }
        }
        if auto {
            self.create_due(&tx, now)?;
        }
        self.start_queued(&tx, now)?;
        for b in state::at_deadline(&tx, now)? {
            self.miss_deadline(&tx, &b, now)?;
        }
        let mut tasks = Vec::new();
        let busy = state::running_jobs(&tx)?;
        self.watch(&tx, &busy)?;
        let mut room = Room { busy: count(&busy), ..Room::default() };
        room.shares = self.live().values().flat_map(|h| h.shares.clone()).collect();
        for status in ["running", "paused", "queued"] {
            let some = state::batches_with(&tx, status)?;
            // A batch that has not even started when its deadline passes can still use its backup.
            for b in some.into_iter().filter(|b| status != "queued" || b.late_at.is_some()) {
                self.advance(&tx, &b, now, &mut room, &mut tasks)?;
            }
        }
        if let (Some(fleet), Some(_)) = (self.fleet.get(), self.cluster.get()) {
            fleet.want(room.wants, room.homes);
        }
        tx.commit()?;
        drop(db);
        // Started only after the commit: a crash in between leaves jobs that never ran marked as
        // running, which recovery starts again, never jobs that run without a record.
        for t in tasks {
            self.launch(t);
        }
        self.send_alerts()
    }

    fn live(&self) -> MutexGuard<'_, HashMap<(i64, String, i64), Hand>> {
        self.live.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Pass stop requests on to the running work, and write down how far it is.
    fn watch(&self, c: &Connection, busy: &[JobRow]) -> Result<()> {
        let live = self.live();
        let write = {
            let mut at = self.progress_at.lock().unwrap_or_else(|e| e.into_inner());
            let every = Duration::from_millis(self.project().settings.progress_every_ms);
            let due = at.is_none_or(|t| t.elapsed() >= every);
            if due {
                *at = Some(Instant::now());
            }
            due
        };
        for j in busy {
            let Some(Hand { live: p, .. }) = live.get(&(j.batch_id, j.job_id.clone(), j.attempt)) else { continue };
            if j.stop {
                p.stop();
            }
            let s = p.snapshot();
            let step = (s.steps > 0).then_some(Step { stage: s.stage, step: s.step, steps: s.steps, rows: s.rows });
            if write && step.is_some() && step != j.progress {
                state::save_job(c, &JobRow { progress: step, ..j.clone() })?;
            }
        }
        Ok(())
    }

    fn task(&self, batch_id: i64, job_id: &str, attempt: i64, timeout: Option<Duration>, shares: Vec<String>, work: Work) -> Task {
        let live = Arc::<Progress>::default();
        self.live().insert((batch_id, job_id.to_string(), attempt), Hand { live: Arc::clone(&live), shares });
        Task { batch_id, job_id: job_id.to_string(), attempt, timeout, live, work }
    }

    // ---- telling people ----

    /// Put failures nobody was told about into alerts. The first goes out at once; what follows
    /// within ten minutes goes out together, or when the batch stops.
    fn alert(&self, c: &Connection, b: &Batch, s: &Schedule, now: i64) -> Result<()> {
        if self.of(b).alert(s).value.is_empty() {
            return Ok(());
        }
        let rows = state::jobs(c, b.id)?;
        let news: Vec<&JobRow> = rows
            .iter()
            .filter(|r| r.status == "failed" && r.told != r.attempt && r.class.as_deref() != Some(Class::Stopped.key()))
            .collect();
        let last: Option<i64> =
            c.query_row("SELECT MAX(created_at) FROM alerts WHERE batch_id = ?1", [b.id], |r| r.get(0))?;
        let settled = state::batch_by_id(c, b.id)?.status == "failed";
        if news.is_empty() || (!settled && last.is_some_and(|t| now - t < ALERT_EVERY_MS)) {
            return Ok(());
        }
        let name = |r: &JobRow| s.job(&r.job_id).map_or(r.job_id.clone(), |j| j.name.clone());
        let mut lines: Vec<String> = news
            .iter()
            .take(20)
            .map(|r| {
                let class = r.class.as_deref().and_then(Class::from_key).map_or("failed", Class::text);
                let why: String = r.message.as_deref().unwrap_or_default().chars().take(500).collect();
                format!("{}: {class}: {why}", name(r))
            })
            .collect();
        if news.len() > 20 {
            lines.push(format!("{} more jobs failed.", news.len() - 20));
        }
        let what = if news.len() == 1 { name(news[0]) } else { format!("{} jobs", news.len()) };
        lines.push(if settled { "The run has stopped. After the problem is solved it can be resumed; jobs that are done are not run again." } else { "Other jobs are still running." }.into());
        self.write_alert(c, b, s, &format!("{what} failed"), &lines.join("\n"), now)?;
        for r in news {
            state::save_job(c, &JobRow { told: r.attempt, ..r.clone() })?;
        }
        Ok(())
    }

    fn write_alert(&self, c: &Connection, b: &Batch, s: &Schedule, what: &str, text: &str, now: i64) -> Result<()> {
        let subject = format!("[ClearPipe {}] {} {}{}: {what}", self.project().settings.env, s.name, b.biz_date, run_name(s));
        let link = match self.project().settings.public_url.as_str() {
            "" => String::new(),
            u => format!("\n\n{u}/schedule#{}", s.id),
        };
        for to in &self.of(b).alert(s).value {
            c.execute(
                "INSERT INTO alerts (batch_id, target, subject, body, created_at, next_at) VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
                params![b.id, to, subject, format!("{text}{link}"), now],
            )?;
        }
        Ok(())
    }

    /// Send what is due, each on a thread of its own. The next try is planned before sending, so a
    /// crash can repeat a message but never lose one. While one is on its way it is not sent again,
    /// however long the other side takes to answer.
    fn send_alerts(&self) -> Result<()> {
        let now = self.now();
        let mut sending = self.sending.lock().unwrap_or_else(|e| e.into_inner());
        // Before the query: a message that has just ended has its result in the database.
        sending.retain(|_, t| !t.is_finished());
        let mut db = self.db();
        let due: Vec<(i64, i64, String, String, String, i64)> = {
            let mut q = db.prepare_cached(
                "SELECT id, batch_id, target, subject, body, tries FROM alerts
                 WHERE sent_at IS NULL AND tries < ?1 AND next_at <= ?2 ORDER BY id",
            )?;
            let rows = q.query_map([ALERT_TRIES, now], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
            })?;
            let waiting = rows.filter(|r| r.as_ref().map_or(true, |r| !sending.contains_key(&r.0)));
            waiting.take(10).collect::<rusqlite::Result<_>>()?
        };
        if due.is_empty() {
            return Ok(());
        }
        let tx = state::begin(&mut db)?;
        for (id, _, _, _, _, tries) in &due {
            let next = now + (60_000 << tries);
            tx.execute("UPDATE alerts SET tries = tries + 1, next_at = ?2, error = NULL WHERE id = ?1", [*id, next])?;
        }
        tx.commit()?;
        drop(db);
        for (id, batch, to, subject, body, tries) in due {
            let (db, mail) = (Arc::clone(&self.db), self.project().settings.mail.clone());
            let task = std::thread::spawn(move || {
                let sent = alert::send(mail.as_ref(), &to, &subject, &body, &format!("alert-{id}"));
                let c = db.lock().unwrap_or_else(|e| e.into_inner());
                let _ = match sent {
                    Ok(()) => c
                        .execute("UPDATE alerts SET sent_at = ?2 WHERE id = ?1", [id, now])
                        .map_err(Into::into)
                        .and_then(|_| state::log(&c, batch, now, &format!("Told {to}"))),
                    Err(e) => {
                        let then = if tries + 1 < ALERT_TRIES { "will try again later" } else { "will not try again" };
                        c.execute("UPDATE alerts SET error = ?2 WHERE id = ?1", params![id, format!("{e:#}")])
                            .map_err(Into::into)
                            .and_then(|_| state::log(&c, batch, now, &format!("Could not tell {to}, {then}: {e:#}")))
                    }
                };
            });
            sending.insert(id, task);
        }
        Ok(())
    }

    /// For a master that is about to end: give each message its first try.
    pub fn finish_alerts(&self, limit: Duration) -> Result<()> {
        let end = Instant::now() + limit;
        while Instant::now() < end {
            self.send_alerts()?;
            let open: i64 = self.db().query_row(
                "SELECT COUNT(*) FROM alerts WHERE sent_at IS NULL AND error IS NULL AND tries < ?1",
                [ALERT_TRIES],
                |r| r.get(0),
            )?;
            if open == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    }

    /// Send a message to everybody on the list now, and say what went wrong.
    pub fn test_alert(&self, id: &str) -> Result<Vec<String>> {
        let (s, _) = self.project().schedule(id)?;
        let targets = self.project().alert(&s).value;
        if targets.is_empty() {
            bail!("This schedule does not say whom to tell when it fails");
        }
        let subject = format!("[ClearPipe {}] {}: test message", self.project().settings.env, s.name);
        let project = self.project();
        let mail = project.settings.mail.as_ref();
        let bad: Vec<String> = targets
            .iter()
            .filter_map(|to| {
                let sent = alert::send(mail, to, &subject, "This message shows that you can be told when the schedule fails.", "alert-test");
                sent.err().map(|e| format!("{to}: {e:#}"))
            })
            .collect();
        if !bad.is_empty() {
            bail!("{}", bad.join("\n"));
        }
        Ok(targets)
    }

    fn launch(&self, t: Task) {
        let runner = Arc::clone(&self.runner);
        let db = Arc::clone(&self.db);
        let tx = self.tx.lock().expect("no panic while held").clone();
        std::thread::spawn(move || {
            let (batch_id, job_id, attempt) = (t.batch_id, t.job_id.clone(), t.attempt);
            let live = Arc::clone(&t.live);
            let phase = |p: &str| {
                let c = db.lock().unwrap_or_else(|e| e.into_inner());
                let _ = c.execute(
                    "UPDATE jobs SET phase = ?4 WHERE batch_id = ?1 AND job_id = ?2 AND attempt = ?3 AND status = 'run'",
                    params![batch_id, job_id, attempt, p],
                );
                // Someone was told that it stops, but `watch` has not passed that on yet.
                if state::job_by_id(&c, batch_id, &job_id).is_ok_and(|j| j.is_some_and(|j| j.stop && j.attempt == attempt)) {
                    live.stop();
                }
            };
            let outcome = runner.run(t, &phase);
            let _ = tx.send(Finished { batch_id, job_id: job_id.clone(), attempt, outcome });
        });
    }

    // ---- starting batches ----

    fn create_due(&self, c: &Connection, now: i64) -> Result<()> {
        for l in self.project().load_all() {
            let Ok((s, _)) = &l.parsed else { continue };
            let Some(from) = state::enabled_from(c, &s.id)? else { continue };
            let checked = state::checked_at(c, &s.id)?;
            let from = checked.map_or(from, |t| self.project().today(s, t));
            let from = s.first().map_or(from, |f| from.max(f));
            // With a problem in the holiday table, nothing is marked as looked at, so nothing is missed.
            let Ok(runs) = self.project().runs(s, from, self.project().today(s, now)) else { continue };
            let mut new = false;
            for r in runs.iter().filter(|r| !r.by_hand && r.at <= now && checked.is_none_or(|t| r.at > t)) {
                if state::latest_batch(c, &s.id, r.date, &r.slot)?.is_none() {
                    let by = "Started by itself at its time";
                    match self.project().settle(s, &r.slot, &l.raw) {
                        Ok((one, raw)) => {
                            self.insert_batch(c, &one, &raw, r.date, &[], by, now)?;
                        }
                        Err(e) => {
                            let Some(one) = s.at(&r.slot) else { continue };
                            let id = self.insert_batch(c, &one, &l.raw, r.date, &[], by, now)?;
                            let why = format!("Cannot start: {e:#}");
                            state::log(c, id, now, &why)?;
                            state::set_batch(c, id, "failed", Some(now))?;
                            self.write_alert(c, &state::batch_by_id(c, id)?, &one, "Cannot start", &why, now)?;
                        }
                    }
                    new = true;
                }
            }
            if new || checked.is_none_or(|t| now - t >= 60_000) {
                c.execute("UPDATE schedules SET checked_at = ?2 WHERE id = ?1", params![s.id, now])?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_batch(
        &self,
        c: &Connection,
        s: &Schedule,
        raw: &str,
        d: NaiveDate,
        manual: &[Param],
        by: &str,
        now: i64,
    ) -> Result<i64> {
        let run_no = state::batches_on(c, &s.id, d)?.last().map_or(1, |b| b.run_no + 1);
        // Work that is asked for after the deadline, such as a backfill, has none.
        let deadline = self.project().deadline_at(s, d).filter(|t| *t > now);
        c.execute(
            "INSERT INTO batches (schedule_id, biz_date, run_no, status, def_md, manual, started_by, created_at,
               slot_when, slot_time, deadline_at, release)
             VALUES (?1, ?2, ?3, 'queued', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![s.id, d.to_string(), run_no, raw, serde_json::to_string(manual)?, by, now, s.slot.when, s.slot.time, deadline, self.project().release],
        )?;
        let id = c.last_insert_rowid();
        for j in &s.for_run(manual).jobs {
            c.execute(
                "INSERT INTO jobs (batch_id, job_id, status) VALUES (?1, ?2, 'wait')",
                params![id, j.id],
            )?;
            self.reset_conditions(c, id, j)?;
        }
        Ok(id)
    }

    fn reset_conditions(&self, c: &Connection, batch: i64, j: &Job) -> Result<()> {
        c.execute("DELETE FROM conditions WHERE batch_id = ?1 AND job_id = ?2", params![batch, j.id])?;
        for (n, k) in j.conditions.iter().enumerate() {
            c.execute(
                "INSERT INTO conditions (batch_id, job_id, n, kind, value) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![batch, j.id, n as i64, k.kind, k.value],
            )?;
        }
        Ok(())
    }

    /// The earlier run that this one still has to wait for.
    pub fn blocked_by(&self, c: &Connection, s: &Schedule, d: NaiveDate) -> Result<Option<(NaiveDate, Slot)>> {
        if !s.needs_previous() {
            return Ok(None);
        }
        if s.only_by_hand() {
            // A date that nobody started is not missing; one that was started has to be done.
            let open = state::latest_batches_in(c, &s.id, &["queued", "running", "failed", "paused"])?;
            let before = open.into_iter().filter(|b| b.biz_date < d && b.slot == s.slot).next_back();
            return Ok(before.map(|b| (b.biz_date, b.slot)));
        }
        let (p, slot) = self.project().previous(s, d)?;
        if s.first().is_some_and(|f| p < f) {
            return Ok(None);
        }
        let last = match state::latest_batch(c, &s.id, p, &slot)? {
            Some(b) => Some(b),
            // The times of the schedule were changed since: the last run of that date counts.
            None => {
                let times: Vec<Slot> = s.starts().iter().flat_map(|w| w.slots()).map(|x| x.0).collect();
                let old = state::batches_on(c, &s.id, p)?.into_iter();
                old.filter(|b| b.slot.when == s.slot.when && !times.contains(&b.slot)).next_back()
            }
        };
        Ok(match last {
            Some(b) => !["done", "skipped"].contains(&b.status.as_str()),
            // Nothing before `d` at all: this is where the history begins.
            None => state::ran_before(c, &s.id, &s.slot.when, d)?,
        }
        .then_some((p, slot)))
    }

    fn start_queued(&self, c: &Connection, now: i64) -> Result<()> {
        let mut active: HashMap<String, usize> = HashMap::new();
        // Two runs of one date may write to the same place, so they go one after the other.
        let mut days: HashSet<(String, NaiveDate)> = HashSet::new();
        for b in state::batches_with(c, "running")? {
            days.insert((b.schedule_id.clone(), b.biz_date));
            *active.entry(b.schedule_id).or_default() += 1;
        }
        for b in state::batches_with(c, "queued")? {
            let s = plan(&b)?;
            let n = active.entry(b.schedule_id.clone()).or_default();
            let limit = if s.needs_previous() { 1 } else { PARALLEL_DATES };
            let blocked = match self.blocked_by(c, &s, b.biz_date) {
                Ok(p) => p.is_some(),
                Err(_) => false, // reported below as an issue
            };
            if *n >= limit || blocked || days.contains(&(b.schedule_id.clone(), b.biz_date)) {
                continue;
            }
            c.execute("UPDATE batches SET started_at = ?2 WHERE id = ?1", params![b.id, now])?;
            let whole = def::parse(&b.def_md)?.0;
            let whole = whole.at(&b.slot).unwrap_or(whole);
            if let Some(i) = self.of(&b).issues(&whole).first() {
                let why = format!("Cannot start: {}", issue_text(&whole, i));
                state::log(c, b.id, now, &why)?;
                state::set_batch(c, b.id, "failed", Some(now))?;
                self.write_alert(c, &b, &whole, "Cannot start", &why, now)?;
                continue;
            }
            *n += 1;
            days.insert((b.schedule_id.clone(), b.biz_date));
            let given: String = b.manual.iter().map(|p| format!(", {}={} (given this time)", p.name, p.value)).collect();
            state::log(c, b.id, now, &format!("The run starts, biz_date={}{}{given} ({})", b.biz_date, run_name(&whole), b.started_by))?;
            state::set_batch(c, b.id, "running", None)?;
        }
        Ok(())
    }

    // ---- one batch, one round ----

    fn advance(&self, c: &Connection, b: &Batch, now: i64, room: &mut Room, tasks: &mut Vec<Task>) -> Result<()> {
        let s = plan(b)?;
        let paused = b.status == "paused";
        let mut rows = state::jobs(c, b.id)?;
        self.skip_branches(c, b, &s, &mut rows, now)?;
        if self.cluster.get().is_some() {
            room.homes.extend(self.homes(b, &s, &rows));
        }
        for mut row in rows.clone() {
            let Some(j) = s.job(&row.job_id) else { continue };
            if b.status == "queued" && !j.backup {
                continue;
            }
            match row.status.as_str() {
                "wait" => {
                    let met = self.check_conditions(c, b, &s, j, now)?;
                    // Set by `skip_branches` once everything before the job is settled.
                    if row.ready_at.is_none() {
                        continue;
                    }
                    if met || row.released.is_some() {
                        if !paused && self.place(c, b, &s, j, &mut row, &rows, room, now)? {
                            self.start_job(c, b, &s, j, row, now, tasks)?;
                        }
                    } else if now - row.ready_at.unwrap_or(now) > span(&j.wait_limit) * 1000 {
                        let why = "The conditions were not met within the longest wait";
                        self.settle_job(c, row, Outcome::failed(Class::Late, why), now, false)?;
                    }
                }
                "retry" if row.retry_at.unwrap_or(0) <= now && !paused => {
                    if self.place(c, b, &s, j, &mut row, &rows, room, now)? {
                        self.start_job(c, b, &s, j, row, now, tasks)?;
                    }
                }
                "run" if ["callback", "poll"].contains(&row.phase.as_str()) => {
                    if now - row.started_at.unwrap_or(now) > span(&self.of(b).timeout(&s, Some(j)).value) * 1000 {
                        let why = "No answer from the other side. Ask them, then decide whether to resume";
                        self.settle_job(c, row, Outcome::failed(Class::Late, why), now, false)?;
                    } else if row.phase == "poll" && row.poll_at.unwrap_or(0) <= now {
                        row.phase = "polling".into();
                        state::save_job(c, &row)?;
                        let work = Work::Poll {
                            url: row.poll_url.clone().unwrap_or_default(),
                            token: j.secret.first().and_then(|n| std::env::var(secret_env(n)).ok()),
                            request_id: row.request_id.clone().unwrap_or_default(),
                        };
                        tasks.push(self.task(b.id, &j.id, row.attempt, None, Vec::new(), work));
                    }
                }
                _ => {}
            }
        }
        if b.status != "queued" {
            self.settle_batch(c, b, &s, now)?;
            self.warn_early(c, b, &s, now)?;
        }
        self.alert(c, b, &s, now)
    }

    /// Choose the machine for a job that may start. `false`: it has to wait for one.
    #[allow(clippy::too_many_arguments)]
    fn place(&self, c: &Connection, b: &Batch, s: &Schedule, j: &Job, row: &mut JobRow, rows: &[JobRow], room: &mut Room, now: i64) -> Result<bool> {
        let most = self.project().settings.max_jobs;
        let info = |j: &Job| j.pipeline.as_ref().and_then(|f| self.of(b).pipe(f).ok());
        let pipe = info(j);
        let shares = pipe.as_ref().map(|p| p.shares.clone()).unwrap_or_default();
        if shares.iter().any(|x| room.shares.contains(x)) {
            return Ok(false);
        }
        let to = match (self.fleet.get(), pipe) {
            (Some(fleet), Some(p)) => {
                let mut wish = Wish { name: j.worker.clone(), home: None, need: None };
                let mut group = vec![(j, &*row)];
                if p.at_home {
                    let others = |r: &&JobRow| r.job_id != j.id && s.job(&r.job_id).and_then(info).is_some_and(|p| p.at_home);
                    let others: Vec<&JobRow> = rows.iter().filter(others).collect();
                    let before = |r: &&&JobRow| s.waits_for(&r.job_id).contains(&j.id);
                    if others.iter().filter(before).any(|r| !["done", "skipped"].contains(&r.status.as_str())) {
                        return Ok(false);
                    }
                    wish.home = others.iter().find(|r| ["run", "done"].contains(&r.status.as_str())).map(|r| r.worker.clone());
                    if let Some(home) = wish.home.as_ref().filter(|h| fleet.is_lost(h)) {
                        for r in others.into_iter().filter(|r| r.worker == *home && r.status == "done") {
                            state::save_job(c, &JobRow { status: "retry".into(), retry_at: Some(now), worker: String::new(), ..r.clone() })?;
                            let name = s.job(&r.job_id).map_or(r.job_id.as_str(), |j| &j.name);
                            state::log(c, b.id, now, &format!("{name}: the intermediate files are on Worker “{home}”, which is lost, so it must be done again on another machine"))?;
                        }
                        return Ok(false);
                    }
                    if self.cluster.get().is_some() && wish.home.is_none() {
                        // They all go where the first one goes.
                        group.extend(others.iter().filter_map(|r| Some((s.job(&r.job_id)?, *r))));
                    }
                }
                if self.cluster.get().is_some() && j.worker.is_none() {
                    let all = group.iter().map(|(j, r)| self.need(c, b, s, j, r)).collect::<Result<Vec<_>>>()?;
                    let need = Need { mem_mb: all.iter().map(|n| n.mem_mb).max().unwrap_or(0), cores: all.iter().map(|n| n.cores).max().unwrap_or(0), queries: false };
                    wish.need = Some(need);
                    // It ran out of memory there before.
                    if let Some(home) = wish.home.as_ref().filter(|_| row.mem_mb.is_some()) {
                        let small = fleet.pod_memory(home).is_some_and(|m| m < need.mem_mb);
                        if small && room.busy.get(home).copied().unwrap_or(0) == 0 {
                            fleet.abandon(home);
                            return Ok(false);
                        }
                    }
                }
                let to = fleet.choose(&wish, &room.busy, most);
                if let (None, Some(need), None) = (&to, wish.need, &wish.home) {
                    room.wants.push(need);
                }
                to
            }
            _ => (room.busy.get("").copied().unwrap_or(0) < most).then(String::new),
        };
        let Some(to) = to else {
            let fleet = self.fleet.get();
            let why = match &j.worker {
                Some(name) => (!fleet.is_some_and(|f| f.knows(name))).then(|| format!("Worker “{name}” to connect")),
                None => fleet.and_then(|f| f.why_not()).map(|why| format!("a Worker: {why}")),
            };
            if let Some(why) = why {
                if row.message.as_ref() != Some(&why) {
                    if j.worker.is_some() || !std::mem::replace(&mut room.told, true) {
                        state::log(c, b.id, now, &format!("{}: waits for {why}", j.name))?;
                    }
                    row.message = Some(why);
                    state::save_job(c, row)?;
                }
            }
            return Ok(false);
        };
        *room.busy.entry(to.clone()).or_default() += 1;
        room.shares.extend(shares);
        row.worker = to;
        Ok(true)
    }

    /// How large a Worker the job needs that Kubernetes opens.
    fn need(&self, c: &Connection, b: &Batch, s: &Schedule, j: &Job, row: &JobRow) -> Result<Need> {
        let Some(k) = self.cluster.get() else { return Ok(Need::default()) };
        let key = (b.id, j.id.clone(), row.attempt);
        if let Some((n, _)) = self.needs().get(&key) {
            return Ok(*n);
        }
        // What cannot be prepared fails when it starts, and says why.
        let p = self.of(b).prepare(s, j, b.biz_date, &b.manual, row.attempt + 1).ok();
        let w = p.and_then(|p| Some(engine::weight(p.ir.as_ref()?, &p.resolved))).unwrap_or_default();
        let mut n = cluster::need(&state::past_usage(c, &s.id, &j.id)?, &w, k);
        let fixed = self.project().settings.job_memory_mb as u64;
        // `mem_mb` is that of the attempt before, or more when that was too small.
        n.mem_mb = n.mem_mb.max(row.mem_mb.unwrap_or(0) as u64).min(k.max_memory_mb);
        if let Some(m) = j.memory_mb.map(u64::from).or((fixed > 0).then_some(fixed)) {
            n.mem_mb = m.max(row.mem_mb.unwrap_or(0) as u64);
        }
        n.cores = j.cores.map_or(n.cores, |x| x as usize);
        // Its files may still be on their way when only another job asks.
        if row.ready_at.is_some() {
            self.needs().insert(key, (n, w.sources >> 20));
        }
        Ok(n)
    }

    /// The machines for queries of the pages. `None` when this one is the only one.
    pub fn fleet(&self) -> Option<&Arc<Fleet>> {
        self.fleet.get()
    }

    /// A machine for a query of the pages; see [`Fleet::place`].
    pub fn place_query(&self, fleet: &Arc<Fleet>, id: &str) -> Result<Place, Option<String>> {
        fleet.place(id, self.cluster.get())
    }

    fn needs(&self) -> MutexGuard<'_, HashMap<(i64, String, i64), (Need, u64)>> {
        self.needs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The Workers with files on their own disk that a job of this run still has to read.
    fn homes(&self, b: &Batch, s: &Schedule, rows: &[JobRow]) -> HashSet<String> {
        let at_home = |r: &&JobRow| s.job(&r.job_id).and_then(|j| self.of(b).pipe(j.pipeline.as_ref()?).ok()).is_some_and(|p| p.at_home);
        let all: Vec<&JobRow> = rows.iter().filter(at_home).collect();
        if all.iter().all(|r| ["done", "skipped"].contains(&r.status.as_str())) {
            return HashSet::new();
        }
        all.into_iter().filter(|r| r.status == "done" && !r.worker.is_empty()).map(|r| r.worker.clone()).collect()
    }

    /// Decide for every job whose upstream is settled whether it runs or is skipped. A skipped job
    /// takes along what depends on it alone, up to a job that something else also leads to.
    fn skip_branches(&self, c: &Connection, b: &Batch, s: &Schedule, rows: &mut [JobRow], now: i64) -> Result<()> {
        loop {
            let mut again = false;
            for n in 0..rows.len() {
                let row = &rows[n];
                let Some(j) = s.job(&row.job_id).filter(|_| row.status == "wait" && row.ready_at.is_none()) else { continue };
                if (j.backup && b.late_at.is_none()) || (b.status == "queued" && !j.backup) {
                    continue;
                }
                let Some(ends) = upstream(j, rows) else { continue };
                let skip = match (&j.run_if, ends) {
                    (_, Before::Skipped(up)) => {
                        let up = rows.iter().find(|r| r.job_id == up);
                        let name = up.and_then(|r| s.job(&r.job_id)).map_or("", |j| &j.name);
                        let why = up.and_then(|r| r.message.as_deref()).unwrap_or_default();
                        let root = why.find(NOT_MET).map_or(why, |i| &why[i..]);
                        Ok(Some(format!("Skipped along with “{name}”. {root}")))
                    }
                    (None, Before::Ready) => Ok(None),
                    (Some(text), Before::Ready) => self.run_if(b, s, j, text, rows),
                };
                let mut row = rows[n].clone();
                match skip {
                    Ok(None) => {
                        row.ready_at = Some(now);
                        state::save_job(c, &row)?;
                    }
                    Ok(Some(why)) => {
                        state::log(c, b.id, now, &format!("{}: {}{why}", j.name, if why.starts_with(NOT_MET) { "Skipped. " } else { "" }))?;
                        (row.status, row.message, row.ended_at) = ("skipped".into(), Some(why), Some(now));
                        state::save_job(c, &row)?;
                        again = true;
                    }
                    Err(e) => {
                        self.settle_job(c, row, Outcome::failed(Class::Config, format!("{e:#}")), now, false)?;
                        row = state::job_by_id(c, b.id, &j.id)?.context("no row")?;
                    }
                }
                rows[n] = row;
            }
            if !again {
                return Ok(());
            }
        }
    }

    /// Why the job is not to run, or `None` when it is.
    fn run_if(&self, b: &Batch, s: &Schedule, j: &Job, text: &str, rows: &[JobRow]) -> Result<Option<String>> {
        let values = self.of(b).values(s, j, b.biz_date, &b.manual)?;
        let branch = j.id.split_once(':').map(|x| x.1);
        let result = |job: &str, what: &str| {
            // The same item of the list, a job of its own, or all items together.
            let own = branch.map(|v| format!("{job}:{v}")).unwrap_or_default();
            let mut of: Vec<&JobRow> = rows.iter().filter(|r| r.job_id == own || r.job_id == job).collect();
            if of.is_empty() {
                of = rows.iter().filter(|r| base_id(&r.job_id) == job).collect();
            }
            match what {
                "rows" => Some(of.iter().filter_map(|r| r.rows).sum::<i64>().to_string()),
                _ => ["failed", "done", "skipped"].iter().find(|st| of.iter().any(|r| r.status == **st)).map(|x| x.to_string()),
            }
        };
        let known = |a: &str, b_: &str| match a {
            "param" | "schedule" => self.of(b).known(s, j, &values, b.biz_date, a, b_),
            _ => result(a, b_),
        };
        let (yes, used) = run_if::evaluate(text, known)?;
        Ok((!yes).then(|| match used.is_empty() {
            true => format!("The condition does not hold: {text}"),
            false => format!("The condition does not hold: {text} ({used})"),
        }))
    }

    // ---- deadlines ----

    /// The jobs that a deadline waits for and that are not done.
    fn open_jobs<'a>(s: &'a Schedule, rows: &[JobRow]) -> Vec<&'a Job> {
        let over = |j: &&Job| rows.iter().any(|r| r.job_id == j.id && ["done", "skipped"].contains(&r.status.as_str()));
        s.jobs.iter().filter(|j| !j.backup && !j.late_ok && !over(j)).collect()
    }

    fn miss_deadline(&self, c: &Connection, b: &Batch, now: i64) -> Result<()> {
        let s = plan(b)?;
        let rows = state::jobs(c, b.id)?;
        let open = Self::open_jobs(&s, &rows);
        if open.is_empty() {
            // What is left does not count.
            c.execute("UPDATE batches SET deadline_at = NULL WHERE id = ?1", [b.id])?;
            return Ok(());
        }
        c.execute("UPDATE batches SET late_at = ?2 WHERE id = ?1", params![b.id, now])?;
        let names = some_names(&open);
        let at = self.of(b).local_time(&s, b.deadline_at.unwrap_or(now));
        let backup: Vec<&Job> = s.jobs.iter().filter(|j| j.backup).collect();
        let then = match (backup.is_empty(), b.status.as_str()) {
            (true, "failed") => "The run had stopped earlier and waits for someone.".to_string(),
            (true, _) => "The jobs go on.".into(),
            (false, "paused") => "The run is paused, so the backup jobs have not started either.".into(),
            (false, _) => format!("The backup jobs start now: {}. The original jobs go on.", some_names(&backup)),
        };
        let text = format!("The deadline {at} has passed and these are not done: {names}. {then}");
        state::log(c, b.id, now, &text)?;
        self.write_alert(c, b, &s, "the deadline has passed and it is not done", &text, now)?;
        if b.status == "failed" && !backup.is_empty() {
            state::set_batch(c, b.id, "running", None)?;
        }
        Ok(())
    }

    /// Tell people once, as soon as the usual durations say that the deadline cannot be met.
    fn warn_early(&self, c: &Connection, b: &Batch, s: &Schedule, now: i64) -> Result<()> {
        let Some(end) = b.deadline_at.filter(|t| b.warned_at.is_none() && b.late_at.is_none() && now < *t) else { return Ok(()) };
        let usual: HashMap<String, i64> = state::usual(c, &s.id, &s.slot.when)?.1.into_iter().collect();
        let rows = state::jobs(c, b.id)?;
        let open = Self::open_jobs(s, &rows);
        if usual.is_empty() || open.is_empty() {
            return Ok(());
        }
        let left = time_left(s, &rows, &usual, now);
        let need = open.iter().filter_map(|j| left.get(j.id.as_str())).max().copied().unwrap_or(0);
        if now + need <= end {
            return Ok(());
        }
        let text = format!(
            "By the usual times it will finish at about {}, after the deadline {}. Not done: {}.",
            self.of(b).local_time(s, now + need),
            self.of(b).local_time(s, end),
            some_names(&open)
        );
        c.execute("UPDATE batches SET warned_at = ?2 WHERE id = ?1", params![b.id, now])?;
        state::log(c, b.id, now, &text)?;
        self.write_alert(c, b, s, "May miss the deadline", &text, now)
    }

    fn settle_batch(&self, c: &Connection, b: &Batch, s: &Schedule, now: i64) -> Result<()> {
        let rows = state::jobs(c, b.id)?;
        let backup = |r: &JobRow| s.job(&r.job_id).is_some_and(|j| j.backup);
        let active = |r: &JobRow| ["run", "retry"].contains(&r.status.as_str());
        if rows.iter().all(|r| backup(r) || ["done", "skipped"].contains(&r.status.as_str())) {
            // A backup that is under way finishes; one that is not needed is not started.
            if rows.iter().any(active) {
                return Ok(());
            }
            let why = if b.late_at.is_some() { "the original jobs are done" } else { "the deadline is met" };
            for r in rows.iter().filter(|r| r.status == "wait") {
                let why = Some(format!("The backup jobs are not needed: {why}"));
                state::save_job(c, &JobRow { status: "skipped".into(), message: why, ended_at: Some(now), ..r.clone() })?;
            }
            state::log(c, b.id, now, &format!("The run is done and took {}", clock_text(now - b.started_at.unwrap_or(now))))?;
            return state::set_batch(c, b.id, "done", Some(now));
        }
        let moving = rows.iter().any(|r| match r.status.as_str() {
            "run" | "retry" => true,
            "wait" => s.job(&r.job_id).is_some_and(|j| (!j.backup || b.late_at.is_some()) && upstream(j, &rows).is_some()),
            _ => false,
        });
        if !moving {
            let by_hand = rows.iter().all(|r| r.status != "failed" || r.class.as_deref() == Some(Class::Stopped.key()));
            let why = if by_hand { "The run has stopped and can be resumed" } else { "Some jobs failed. The others that could run are done, and the run has stopped" };
            state::log(c, b.id, now, why)?;
            state::set_batch(c, b.id, "failed", Some(now))?;
        }
        Ok(())
    }

    /// Look at every condition that is not met yet, and record the answer.
    fn check_conditions(&self, c: &Connection, b: &Batch, s: &Schedule, j: &Job, now: i64) -> Result<bool> {
        if j.conditions.is_empty() {
            return Ok(true);
        }
        let mut met = 0;
        for k in state::conditions(c, b.id)?.into_iter().filter(|k| k.job_id == j.id) {
            let mut ok = k.met_at.is_some();
            if !ok {
                let (yes, detail) = match self.condition(c, b, s, j, &k, now) {
                    Ok(x) => x,
                    Err(e) => (false, format!("cannot check: {e:#}")),
                };
                ok = yes;
                if yes || detail != k.detail {
                    c.execute(
                        "UPDATE conditions SET met_at = ?4, detail = ?5 WHERE batch_id = ?1 AND job_id = ?2 AND n = ?3",
                        params![b.id, j.id, k.n, yes.then_some(now), detail],
                    )?;
                }
                if detail != k.detail && detail.ends_with(NEEDS_PERSON) {
                    state::log(c, b.id, now, &format!("{}: {detail}", j.name))?;
                    let text = format!("{}: {detail}. If the last result may be used, press “Release, wait no more”.", j.name);
                    self.write_alert(c, b, s, &format!("{} waits for someone to confirm", j.name), &text, now)?;
                }
                if yes {
                    state::log(c, b.id, now, &format!("{}: the condition is met, {detail}", j.name))?;
                }
            }
            met += usize::from(ok);
        }
        Ok(if j.any { met > 0 } else { met == j.conditions.len() })
    }

    #[allow(clippy::too_many_arguments)]
    fn condition(
        &self,
        c: &Connection,
        b: &Batch,
        s: &Schedule,
        j: &Job,
        k: &state::ConditionRow,
        now: i64,
    ) -> Result<(bool, String)> {
        let value = k.value.as_str();
        match k.kind.as_str() {
            "file" => {
                let values = self.of(b).for_conditions(s, j, b.biz_date, &b.manual)?;
                let uri = ir::expand_uri_template(value, &values)?;
                // The rows of a batch are written from the conditions of the job, in this order.
                if let Some(name) = usize::try_from(k.n).ok().and_then(|n| j.conditions.get(n)?.connection.as_ref()) {
                    let server = self.of(b).file_server(name)?;
                    let set = &self.project().settings;
                    let label = format!("file {}", Remote::address(&server, &uri));
                    return Ok(match self.arrivals.look(&server, &uri, set.poll_every_ms, set.file_quiet_ms)? {
                        Answer::Here => (true, label),
                        Answer::Growing => (false, format!("{label} (until the file is complete)")),
                        Answer::Missing | Answer::NotAsked => (false, label),
                    });
                }
                if uri.contains("://") {
                    bail!("This address is not on this machine; to wait for a file on S3 or SFTP, set connection, and put only the path in the connection in file");
                }
                let path = self.of(b).root.join(&uri);
                if Path::new(&format!("{}.done", path.display())).exists() {
                    return Ok((path.exists(), format!("file {uri}")));
                }
                let Ok(meta) = std::fs::metadata(&path) else { return Ok((false, format!("file {uri}"))) };
                // Without a marker, a file that is still growing must not be read.
                let changed = meta.modified()?.duration_since(std::time::UNIX_EPOCH)?.as_millis() as i64;
                let quiet = now_ms() - changed >= self.project().settings.file_quiet_ms;
                Ok((quiet, if quiet { format!("file {uri}") } else { format!("file {uri} (until the file is complete)") }))
            }
            "schedule" => {
                let (o, _) = self.of(b).schedule(value)?;
                let d = self.of(b).last_date(&o, b.biz_date)?;
                if d != b.biz_date && s.when_off != "latest" {
                    return Ok((false, format!("{} {} is a rest day, {NEEDS_PERSON}", o.name, b.biz_date)));
                }
                // A run of the same name is the counterpart of this one; otherwise the whole date counts.
                let mut runs = self.of(b).runs(&o, d, d)?;
                if let Some(r) = runs.iter().find(|r| r.slot == s.slot).cloned() {
                    runs = vec![r];
                }
                // One that only a person starts counts beside others once somebody has started it.
                let several = runs.len() > 1;
                let mut done = Vec::new();
                for r in &runs {
                    let last = state::latest_batch(c, value, d, &r.slot)?;
                    if last.is_some() || !(several && r.by_hand) {
                        done.push(last.is_some_and(|x| x.status == "done"));
                    }
                }
                let ok = !done.is_empty() && done.iter().all(|x| *x);
                let label = if runs.len() == 1 { format!(" {}", runs[0].label) } else { String::new() };
                Ok((ok, format!("{} {d}{} is done", o.name, label.trim_end())))
            }
            "time" => {
                let at = self.of(b).time_at(s, b.biz_date, value).context("the time is not written correctly")?;
                Ok((now >= at, format!("after {value}")))
            }
            "notify" => {
                let values = self.of(b).for_conditions(s, j, b.biz_date, &b.manual)?;
                let value = &ir::expand_uri_template(value, &values)?;
                let n: i64 = c.query_row(
                    "SELECT COUNT(*) FROM notices WHERE name = ?1 AND biz_date = ?2",
                    params![value, b.biz_date.to_string()],
                    |r| r.get(0),
                )?;
                Ok((n > 0, format!("signal {value}")))
            }
            kind => bail!("unknown condition “{kind}”"),
        }
    }

    // ---- one job ----

    #[allow(clippy::too_many_arguments)]
    fn start_job(
        &self,
        c: &Connection,
        b: &Batch,
        s: &Schedule,
        j: &Job,
        mut row: JobRow,
        now: i64,
        tasks: &mut Vec<Task>,
    ) -> Result<()> {
        row.attempt += 1;
        row.status = "run".into();
        row.phase = "starting".into();
        row.started_at = Some(now);
        (row.ended_at, row.retry_at, row.class, row.message) = (None, None, None, None);
        (row.stop, row.progress) = (false, None);
        row.nodes.clear();
        let sources = self.needs().remove(&(b.id, j.id.clone(), row.attempt - 1)).map_or(0, |n| n.1);
        row.usage = Usage { source_mb: sources, ..Usage::default() };
        c.execute(
            "INSERT INTO attempts (batch_id, job_id, n, started_at) VALUES (?1, ?2, ?3, ?4)",
            params![b.id, j.id, row.attempt, now],
        )?;
        let timeout = self.of(b).timeout(s, Some(j)).value.as_deref().and_then(parse_span).map(|t| Duration::from_secs(t as u64));
        let mut made = self.make_work(b, s, j, &mut row, timeout);
        let job = match &mut made {
            Ok(Work::Apart(a)) => Some((&mut a.order, &a.unfinished)),
            Ok(Work::Elsewhere { errand, .. }) => match &mut errand.what {
                Duty::Job { order, unfinished } => Some((&mut **order, &*unfinished)),
                Duty::Look { .. } => None,
            },
            _ => None,
        };
        if let Some((order, unfinished)) = job {
            order.earlier = state::unfinished_files(c, b.id, &j.id, row.attempt, unfinished)?;
        }
        state::save_job(c, &row)?;
        let nth = if row.attempt > 1 { format!("Attempt {}", row.attempt) } else { "Started".into() };
        match made {
            Ok(work) => {
                let what = match &work {
                    Work::Command { .. } => format!("{}: {nth}, runs {}", j.name, j.command[0]),
                    Work::Call(k) => format!("{}: {nth}, calls {} {}", j.name, k.method, k.url),
                    _ => format!("{}: {nth}", j.name),
                };
                let place = if row.worker.is_empty() { String::new() } else { format!(", on Worker “{}”", row.worker) };
                state::log(c, b.id, now, &format!("{what}{place}"))?;
                let shares = j.pipeline.as_ref().and_then(|f| self.of(b).pipe(f).ok()).map(|p| p.shares).unwrap_or_default();
                tasks.push(self.task(b.id, &j.id, row.attempt, timeout, shares, work));
                Ok(())
            }
            Err(e) => self.settle_job(c, row, Outcome::failed(Class::Config, format!("{e:#}")), now, false),
        }
    }

    fn make_work(&self, b: &Batch, s: &Schedule, j: &Job, row: &mut JobRow, timeout: Option<Duration>) -> Result<Work> {
        let p = self.of(b).prepare(s, j, b.biz_date, &b.manual, row.attempt)?;
        row.params = p.used;
        if let Some(ir) = p.ir {
            let pod = self.fleet.get().and_then(|f| f.pod_memory(&row.worker));
            let mem_mb = match pod {
                Some(m) => cluster::limit_in(m) as usize,
                None => row.mem_mb.or(j.memory_mb.map(i64::from)).unwrap_or(self.project().settings.job_memory_mb as i64) as usize,
            };
            if let Some(m) = pod {
                row.mem_mb = Some(m as i64);
            }
            if let (Some(program), Some(file)) = (self.program.get(), &j.pipeline) {
                let timeout_ms = timeout.map(|t| t.as_millis() as u64);
                let unfinished = unfinished_folders(&ir, &p.resolved);
                let order = Order { file: file.clone(), compare: None, env: self.project().settings.env.clone(), values: row.params.clone(), sys: p.resolved.sys, release: self.of(b).release.clone(), mem_mb, timeout_ms, earlier: vec![] };
                if let (Some(fleet), false) = (self.fleet.get(), row.worker.is_empty()) {
                    let errand = Errand { id: format!("{}/{}/{}", b.id, j.id, row.attempt), what: Duty::Job { order: Box::new(order), unfinished } };
                    return Ok(Work::Elsewhere { fleet: Arc::clone(fleet), worker: row.worker.clone(), errand: Box::new(errand) });
                }
                let (program, root) = (program.clone(), self.of(b).root.clone());
                return Ok(Work::Apart(Box::new(Apart { program, root, order, machine: String::new(), unfinished })));
            }
            return Ok(Work::Pipeline { ir: Box::new(ir), resolved: Box::new(p.resolved), mem_mb });
        }
        if let Some(id) = &j.compare {
            let day = row.params.iter().find(|v| v.name == "biz_date").map_or(Ok(b.biz_date), |v| v.value.parse()).context("biz_date is not a date")?;
            let what = crate::program::Compare { id: id.clone(), day };
            let mem_mb = row.mem_mb.unwrap_or(self.project().settings.job_memory_mb as i64) as usize;
            let env = self.project().settings.env.clone();
            let Some(program) = self.program.get() else {
                return Ok(Work::Compare { design: self.of(b).design.clone(), env, what, mem_mb });
            };
            let order = Order {
                file: String::new(),
                compare: Some(what),
                env,
                values: Vec::new(),
                sys: p.resolved.sys,
                release: self.of(b).release.clone(),
                mem_mb,
                timeout_ms: timeout.map(|t| t.as_millis() as u64),
                earlier: Vec::new(),
            };
            return Ok(Work::Apart(Box::new(Apart { program: program.clone(), root: self.of(b).root.clone(), order, machine: String::new(), unfinished: Vec::new() })));
        }
        if !j.command.is_empty() {
            let mut command = j.command.clone();
            for arg in command.iter_mut().skip(1) {
                *arg = ir::expand_uri_template(arg, &p.resolved)?;
            }
            let mut script = Script::new(&self.of(b).design, &command, &j.secret)?
                .env(ir::defaults::ENVIRONMENT, &self.project().settings.env)
                .env("CLEARPIPE_SCHEDULE", &s.id)
                .env("CLEARPIPE_JOB", &j.id);
            for v in &row.params {
                script = script.param(&v.name, &ir::date_text(&v.value));
            }
            let dir = self.project().settings.state_file.with_file_name("logs");
            fs::create_dir_all(&dir)?;
            let log = dir.join(format!("{}-{}-{}.log", b.id, j.id.replace([':', '/', '\\'], "-"), row.attempt));
            return Ok(Work::Command { script: Box::new(script), log, repeatable: j.repeatable });
        }
        let (method, url) = split_call(j.call.as_deref().unwrap_or_default()).context("call is not written correctly")?;
        // Kept across attempts so that the other side can recognise a repeat.
        let id = row.request_id.get_or_insert_with(|| {
            format!("{}-{}-{}-{}", s.id, b.biz_date, base_id(&j.id), random_hex())
        });
        let fill = |t: &str| ir::expand_uri_template(&t.replace("${call.request_id}", id), &p.resolved);
        let token = match j.secret.first() {
            None => None,
            Some(n) => Some(
                std::env::var(secret_env(n)).with_context(|| format!("The secret is not set; set the environment variable {}", secret_env(n)))?,
            ),
        };
        let values: serde_json::Map<String, serde_json::Value> =
            row.params.iter().map(|v| (v.name.clone(), json!(v.value))).collect();
        let mut body = json!({
            "request_id": id, "schedule": s.id, "job": j.id, "biz_date": b.biz_date, "params": values,
        });
        if !s.slot.key().is_empty() {
            body["run"] = json!(s.slot.key());
        }
        if j.wait == "callback" {
            let project = self.project();
            let base = match project.settings.public_url.as_str() {
                "" => "http://127.0.0.1:7421",
                u => u,
            };
            body["callback_url"] = json!(format!("{base}/api/schedule/callback"));
        }
        Ok(Work::Call(Call {
            method: method.to_string(),
            url: fill(url)?,
            token,
            request_id: id.clone(),
            body,
            repeatable: j.repeatable,
            wait: j.wait.clone(),
            poll: j.poll.as_deref().map(fill).transpose()?,
        }))
    }

    /// Record how an attempt ended and decide what follows.
    fn settle_job(&self, c: &Connection, mut row: JobRow, o: Outcome, now: i64, at_once: bool) -> Result<()> {
        let b = state::batch_by_id(c, row.batch_id)?;
        let s = plan(&b)?;
        let j = s.job(&row.job_id).context("the run has no such job")?;
        let end = |result: &str, message: Option<&str>| {
            c.execute(
                "UPDATE attempts SET ended_at = ?4, result = ?5, message = ?6
                 WHERE batch_id = ?1 AND job_id = ?2 AND n = ?3",
                params![row.batch_id, row.job_id, row.attempt, now, result, message],
            )
        };
        let stopping = std::mem::take(&mut row.stop);
        let o = match o {
            Outcome::Waiting { .. } if stopping => Outcome::failed(Class::Unsure, NO_LONGER_WAITING),
            o => o,
        };
        match o {
            Outcome::Waiting { poll_url } => {
                if row.phase != "polling" {
                    state::log(c, b.id, now, &format!("{}: the other side has received it; waits until it is done", j.name))?;
                }
                row.phase = if poll_url.is_some() { "poll" } else { "callback" }.into();
                row.poll_at = Some(now + self.project().settings.poll_every_ms);
                row.poll_url = poll_url;
            }
            Outcome::Done { rows, run_id, audit, message, nodes, unmet, usage } => {
                end("done", message.as_deref())?;
                (row.rows, row.run_id, row.audit, row.message, row.nodes) = (rows, run_id, audit, message, nodes);
                if let Some(u) = usage {
                    row.usage = Usage { source_mb: row.usage.source_mb, ..u };
                }
                (row.status, row.phase, row.ended_at, row.class) = ("done".into(), String::new(), Some(now), None);
                let took = clock_text(now - row.started_at.unwrap_or(now));
                state::log(c, b.id, now, &format!("{}: done, took {took}", j.name))?;
                for u in &unmet {
                    state::log(c, b.id, now, &format!("{}: {u}", j.name))?;
                }
                if !unmet.is_empty() {
                    let (title, text) = match &j.compare {
                        Some(id) => (format!("{}: old and new are not the same", j.name), format!("{}\n\nSee the comparison {id} on the page Old and new.", unmet.join("\n"))),
                        None => (
                            format!("{} is done, but a check did not pass", j.name),
                            format!("{}\n\nThese checks only warn, so the result was published.", unmet.join("\n")),
                        ),
                    };
                    self.write_alert(c, &b, &s, &title, &text, now)?;
                }
            }
            Outcome::Failed { class, message } => {
                end(class.key(), Some(&message))?;
                row.phase = String::new();
                row.ended_at = Some(now);
                row.class = Some(class.key().into());
                if class == Class::Resource {
                    let was = row.mem_mb.or(j.memory_mb.map(i64::from)).unwrap_or(self.project().settings.job_memory_mb as i64);
                    row.mem_mb = Some(match self.cluster.get() {
                        Some(k) => cluster::larger(was as u64, k) as i64,
                        None => was * 2,
                    });
                }
                let again = !stopping && row.tries < i64::from(class.retries(self.of(&b).retry(&s, Some(j)).value));
                let text = format!("{}: {}. {message}", j.name, class.text());
                if again {
                    // A larger Worker need not wait until another job has given back its memory.
                    let at_once = at_once || (class == Class::Resource && self.cluster.get().is_some());
                    let wait = if at_once { 0 } else { self.project().settings.retry_wait_ms << row.tries.min(6) };
                    row.tries += 1;
                    row.status = "retry".into();
                    row.retry_at = Some(now + wait);
                    state::log(c, b.id, now, &format!("{text}. Tries again{} by itself", if wait > 0 { format!(" in {}", clock_text(wait)) } else { String::new() }))?;
                } else {
                    row.status = "failed".into();
                    let then = if class == Class::Stopped { "" } else { ". No more tries by itself; waits for someone" };
                    state::log(c, b.id, now, &format!("{text}{then}"))?;
                }
                row.message = Some(message);
            }
        }
        state::save_job(c, &row)
    }

    // ---- commands from a person ----

    fn act<T>(&self, f: impl FnOnce(&Connection, i64) -> Result<T>) -> Result<T> {
        let now = self.now();
        let mut db = self.db();
        let tx = state::begin(&mut db)?;
        let out = f(&tx, now)?;
        tx.commit()?;
        Ok(out)
    }

    /// The schedule as it is in the file now, when nothing keeps it from starting.
    fn ready(&self, id: &str) -> Result<(Schedule, String)> {
        let (s, l) = self.project().schedule(id)?;
        if let Some(i) = self.project().issues(&s).first() {
            bail!("Cannot start: {}", issue_text(&s, i));
        }
        Ok((s, l.raw))
    }

    /// Which run of a date a person means. Without a name there must be only one.
    fn choose(&self, s: &Schedule, d: NaiveDate, at: Option<&str>) -> Result<Slot> {
        let runs = self.project().runs(s, d, d)?;
        if runs.is_empty() {
            let last = self.project().last_date(s, d).map_or(String::new(), |l| format!("; the latest before it is {l}"));
            bail!("{d} has no planned start{last}");
        }
        let fits: Vec<&Slot> = match at.map(|a| a.trim().replace(':', "")).filter(|a| !a.is_empty()) {
            None => runs.iter().map(|r| &r.slot).collect(),
            Some(a) => {
                let exact = runs.iter().map(|r| &r.slot).find(|x| x.key() == a);
                match exact {
                    Some(x) => vec![x],
                    None => runs.iter().map(|r| &r.slot).filter(|x| x.when == a || x.time == a).collect(),
                }
            }
        };
        match fits[..] {
            [one] => Ok(one.clone()),
            _ => {
                let all: Vec<String> = runs.iter().map(|r| r.slot.key()).collect();
                let what = if fits.is_empty() { "There is no such run" } else { "There are several runs; say which one" };
                bail!("{d} {what} (at): {}", all.join(", "))
            }
        }
    }

    fn check_date(&self, s: &Schedule, d: NaiveDate, now: i64) -> Result<()> {
        let cal = self.project().calendar(s)?;
        if !cal.is_open(d)? {
            bail!("{d} is a rest day of “{}”", cal.name);
        }
        if d > self.project().today(s, now) {
            bail!("{d} has not come yet");
        }
        if s.first().is_some_and(|f| d < f) {
            bail!("This schedule begins at {}", s.first_date.as_deref().unwrap_or_default());
        }
        Ok(())
    }

    fn check_manual(&self, s: &Schedule, manual: &[Param]) -> Result<()> {
        for p in manual {
            let used = p.name != "biz_date"
                && (s.params.iter().any(|x| x.name == p.name)
                    || s.jobs.iter().any(|j| {
                        j.params.iter().any(|x| x.name == p.name)
                            || j.pipeline.as_ref().is_some_and(|f| {
                                self.project().pipe(f).is_ok_and(|i| i.params.iter().any(|x| x.name == p.name))
                            })
                    }));
            if p.name == "biz_date" {
                bail!("The date cannot be changed with a parameter; choose the day itself");
            }
            if !used {
                bail!("This schedule does not use the parameter “{}”", p.name);
            }
        }
        Ok(())
    }

    /// Run one business date. `redo` allows a date that already has a result.
    /// `at` names the run when the date has several: `1030`, `month_end`.
    pub fn start(&self, id: &str, d: NaiveDate, at: Option<&str>, manual: &[Param], redo: bool, by: &str) -> Result<i64> {
        let (s, raw) = self.ready(id)?;
        self.act(|c, now| {
            self.check_date(&s, d, now)?;
            let slot = self.choose(&s, d, at)?;
            let (s, raw) = self.project().settle(&s, &slot, &raw)?;
            self.check_manual(&s, manual)?;
            match state::latest_batch(c, id, d, &slot)?.map(|b| b.status) {
                Some(st) if ["queued", "running", "paused"].contains(&st.as_str()) => bail!("{d} is running or in the queue"),
                Some(st) if st == "failed" && !redo => bail!("{d} failed last time; resume it (resume), or start over with --redo"),
                Some(st) if st == "done" && !redo => bail!("{d} is done; to run it again use --redo"),
                _ => {}
            }
            if let Some((p, slot)) = self.blocked_by(c, &s, d)? {
                let which = if slot.time.is_empty() { String::new() } else { format!(" {}", slot.key()) };
                bail!("This schedule waits for {p}{which} to finish. You can backfill from {p}");
            }
            self.insert_batch(c, &s, &raw, d, manual, by, now)
        })
    }

    /// Queue every business date in a range that is not finished; with `redo`, finished ones too.
    /// A date that waits in line or runs already is part of the answer, and is not queued twice.
    /// `at` keeps to one kind of start or one time.
    pub fn backfill(
        &self,
        id: &str,
        from: NaiveDate,
        to: NaiveDate,
        at: Option<&str>,
        manual: &[Param],
        redo: bool,
    ) -> Result<Vec<Run>> {
        let (s, raw) = self.ready(id)?;
        let at = at.map(|a| a.trim().replace(':', "")).filter(|a| !a.is_empty());
        if from > to {
            bail!("The start date must be before the end date");
        }
        self.act(|c, now| {
            let mut runs = self.project().runs(&s, from, to)?;
            if let Some(a) = &at {
                runs.retain(|r| r.slot.key() == *a || r.slot.when == *a || r.slot.time == *a);
                if runs.is_empty() {
                    bail!("There is no run “{a}” in these days");
                }
            }
            if runs.len() > 1000 {
                bail!("At most 1000 runs in one backfill");
            }
            let mut out: Vec<Run> = Vec::new();
            for r in runs {
                let d = r.date;
                self.check_date(&s, d, now)?;
                // Later times of today have their own turn.
                if r.at > now && !r.slot.time.is_empty() {
                    continue;
                }
                let one = s.at(&r.slot).context("this run was not found")?;
                self.check_manual(&one, manual)?;
                let (one, raw) = self.project().settle(&s, &r.slot, &raw)?;
                let last = state::latest_batch(c, id, d, &r.slot)?;
                let st = last.as_ref().map(|b| b.status.clone()).unwrap_or_default();
                if !redo && ["done", "skipped"].contains(&st.as_str()) {
                    continue;
                }
                if let Some(b) = last.filter(|_| ["queued", "running", "paused"].contains(&st.as_str())) {
                    if !manual.is_empty() && b.manual != manual {
                        bail!("{d} is running or in the queue; stop it first");
                    }
                    // It has not begun, so corrections made to the schedule since then count.
                    if st == "queued" && b.def_md != raw && !state::jobs(c, b.id)?.iter().any(|j| j.attempt > 0) {
                        remove_queued(c, b.id)?;
                        self.insert_batch(c, &one, &raw, d, &b.manual, &b.started_by, now)?;
                    }
                } else {
                    self.insert_batch(c, &one, &raw, d, manual, "Backfill", now)?;
                }
                out.push(r);
            }
            // Say now, not later, that the first date will never get its turn.
            let mut kinds: Vec<&str> = Vec::new();
            for r in &out {
                if kinds.contains(&r.slot.when.as_str()) {
                    continue;
                }
                kinds.push(&r.slot.when);
                let one = s.at(&r.slot).context("this run was not found")?;
                let Some((p, slot)) = self.blocked_by(c, &one, r.date)? else { continue };
                let st = state::latest_batch(c, id, p, &slot)?.map(|b| b.status).unwrap_or_default();
                if !["queued", "running"].contains(&st.as_str()) {
                    bail!("{p} is not done; backfill from {p}");
                }
            }
            Ok(out)
        })
    }

    /// Continue a stopped batch. Finished jobs stay as they are, unless `from` names a job to run
    /// again together with everything after it.
    pub fn resume(&self, batch: i64, from: Option<&str>) -> Result<()> {
        let b = state::batch_by_id(&self.db(), batch)?;
        let (s, raw) = self.ready(&b.schedule_id)?;
        s.at(&b.slot).with_context(|| format!("the schedule no longer has the start “{}”, so it cannot be resumed", b.slot.key()))?;
        let (s, raw) = self.project().settle(&s, &b.slot, &raw)?;
        let deadline = self.project().deadline_at(&s, b.biz_date).filter(|t| *t > b.created_at);
        let s = s.for_run(&b.manual);
        self.act(|c, now| {
            let b = state::batch_by_id(c, batch)?;
            self.newest(c, &b)?;
            let rows = state::jobs(c, b.id)?;
            let running = rows.iter().any(|r| r.status == "run");
            // Jobs a person stopped start again, so those that are still stopping come first.
            let halted = |r: &JobRow| r.stop || (r.status == "failed" && (!running || r.class.as_deref() == Some("stopped")));
            if b.status == "paused" && from.is_none() && !rows.iter().any(halted) {
                state::log(c, b.id, now, "Goes on")?;
                return state::set_batch(c, b.id, "running", None);
            }
            if !["failed", "done", "paused"].contains(&b.status.as_str()) || (b.status == "done" && from.is_none()) {
                bail!("this run does not need to be resumed now");
            }
            if running {
                bail!("some jobs are still running; resume when they have finished");
            }
            let mut again = match from {
                None => Default::default(),
                Some(id) => {
                    let start: Vec<&Job> = s.jobs.iter().filter(|j| j.id == id || base_id(&j.id) == id).collect();
                    if start.is_empty() {
                        bail!("the schedule has no job “{id}”");
                    }
                    start.iter().flat_map(|j| s.waits_for(&j.id)).collect::<HashSet<String>>()
                }
            };
            // A branch that ran, or was skipped, because this job failed is decided again.
            for r in rows.iter().filter(|r| r.status == "failed") {
                again.extend(s.waits_for(&r.job_id));
            }
            // A person asked to go on, so corrections made to the schedule since then count.
            if raw != b.def_md {
                state::log(c, b.id, now, "The schedule has changed since then; the new version is used from now on")?;
            }
            for gone in rows.iter().filter(|r| s.job(&r.job_id).is_none()) {
                c.execute("DELETE FROM jobs WHERE batch_id = ?1 AND job_id = ?2", params![b.id, gone.job_id])?;
                c.execute("DELETE FROM conditions WHERE batch_id = ?1 AND job_id = ?2", params![b.id, gone.job_id])?;
            }
            for j in &s.jobs {
                let was = rows.iter().find(|r| r.job_id == j.id);
                if was.is_some_and(|r| ["done", "skipped"].contains(&r.status.as_str())) && !again.contains(&j.id) {
                    continue;
                }
                match was.cloned() {
                    None => {
                        c.execute("INSERT INTO jobs (batch_id, job_id, status) VALUES (?1, ?2, 'wait')", params![b.id, j.id])?;
                    }
                    Some(mut r) => {
                        // A new request, not a repeat, when a finished call is asked for again.
                        if r.status == "done" {
                            r.request_id = None;
                        }
                        r.status = "wait".into();
                        r.phase = String::new();
                        r.tries = 0;
                        (r.ready_at, r.retry_at, r.started_at, r.ended_at) = (None, None, None, None);
                        (r.class, r.message, r.rows, r.run_id, r.audit) = (None, None, None, None, None);
                        (r.stop, r.progress, r.told) = (false, None, -1);
                        r.nodes.clear();
                        state::save_job(c, &r)?;
                    }
                }
                self.reset_conditions(c, b.id, j)?;
            }
            c.execute("UPDATE batches SET def_md = ?2, deadline_at = ?3, release = ?4 WHERE id = ?1", params![b.id, raw, deadline, self.project().release])?;
            let what = match from {
                Some(id) => format!("Run again from “{}”", s.job(id).map_or(id, |j| &j.name)),
                None => "Resumed; jobs that are done are not run again".to_string(),
            };
            state::log(c, b.id, now, &what)?;
            state::set_batch(c, b.id, "running", None)
        })
    }

    fn newest(&self, c: &Connection, b: &Batch) -> Result<()> {
        if state::latest_batch(c, &b.schedule_id, b.biz_date, &b.slot)?.is_some_and(|x| x.id != b.id) {
            bail!("{} was run again after this; work on the latest run", b.biz_date);
        }
        Ok(())
    }

    /// Start no more jobs; the ones already running finish.
    pub fn pause(&self, batch: i64) -> Result<()> {
        self.act(|c, now| {
            let b = state::batch_by_id(c, batch)?;
            match b.status.as_str() {
                "running" => {
                    state::log(c, b.id, now, "Paused: no new jobs start, running ones finish")?;
                    state::set_batch(c, b.id, "paused", None)
                }
                "queued" => {
                    if state::jobs(c, b.id)?.iter().any(|r| r.attempt > 0) {
                        bail!("the backup jobs have started, so this run cannot be cancelled");
                    }
                    remove_queued(c, b.id)
                }
                _ => bail!("this run is not running now"),
            }
        })
    }

    /// Stop the jobs that are running now and start no more. With `job`, stop only that one; the
    /// rest of the batch goes on. Nothing half done is published, and a job that is already
    /// publishing finishes.
    pub fn stop(&self, batch: i64, job: Option<&str>) -> Result<()> {
        if job.is_none() && state::batch_by_id(&self.db(), batch)?.status == "queued" {
            return self.pause(batch);
        }
        self.act(|c, now| {
            let b = state::batch_by_id(c, batch)?;
            if !["running", "paused"].contains(&b.status.as_str()) {
                bail!("this run is not running now");
            }
            let rows = match job {
                Some(id) => rows_of(c, batch, id, |r| ["run", "retry"].contains(&r.status.as_str()), "this job is not running now")?,
                None => {
                    state::log(c, b.id, now, "Stopped by hand: no new jobs start and running ones stop")?;
                    state::set_batch(c, b.id, "paused", None)?;
                    state::jobs(c, batch)?.into_iter().filter(|r| ["run", "retry"].contains(&r.status.as_str())).collect()
                }
            };
            let s = plan(&b)?;
            for mut r in rows {
                let name = s.job(&r.job_id).map_or(r.job_id.clone(), |j| j.name.clone());
                match r.phase.as_str() {
                    _ if r.status == "retry" => {
                        (r.status, r.retry_at, r.class) = ("failed".into(), None, Some(Class::Stopped.key().into()));
                        state::save_job(c, &r)?;
                        state::log(c, b.id, now, &format!("{name}: stopped by hand, no more tries"))?;
                    }
                    "callback" | "poll" => {
                        self.settle_job(c, r, Outcome::failed(Class::Unsure, NO_LONGER_WAITING), now, false)?;
                    }
                    "publishing" | "appending" if job.is_some() => bail!("“{name}” is publishing its result and will be done soon; it cannot be stopped halfway"),
                    "publishing" | "appending" => {
                        state::log(c, b.id, now, &format!("{name}: is publishing its result, so it is left to finish"))?;
                    }
                    _ => {
                        r.stop = true;
                        state::save_job(c, &r)?;
                        state::log(c, b.id, now, &format!("{name}: stopping"))?;
                    }
                }
            }
            Ok(())
        })
    }

    /// Mark a date as deliberately not run, so that later dates can go on.
    pub fn skip(&self, id: &str, d: NaiveDate, at: Option<&str>, reason: &str) -> Result<()> {
        let (s, l) = self.project().schedule(id)?;
        let reason = need_reason(reason)?;
        self.act(|c, now| {
            self.check_date(&s, d, now)?;
            let slot = self.choose(&s, d, at)?;
            let s = s.at(&slot).context("this run was not found")?;
            match state::latest_batch(c, id, d, &slot)?.map(|b| b.status).as_deref() {
                Some("queued" | "running" | "paused") => bail!("{d} is running or in the queue; stop it first"),
                Some("done") => bail!("{d} is done, no need to skip it"),
                _ => {}
            }
            let b = self.insert_batch(c, &s, &l.raw, d, &[], "Skipped by hand", now)?;
            state::log(c, b, now, &format!("This day is not run: {reason}"))?;
            state::set_batch(c, b, "skipped", Some(now))
        })
    }

    /// Let one job start without its conditions.
    pub fn release(&self, batch: i64, job: &str, reason: &str) -> Result<()> {
        let reason = need_reason(reason)?;
        self.act(|c, now| {
            for mut j in rows_of(c, batch, job, |r| r.status == "wait", "this job is not waiting for a condition now")? {
                j.released = Some(reason.to_string());
                state::save_job(c, &j)?;
            }
            state::log(c, batch, now, &format!("{job}: released by hand, waits no more. Reason: {reason}"))
        })
    }

    /// A person has checked that a failed job's work is in place, so it is not run again.
    pub fn accept(&self, batch: i64, job: &str, reason: &str) -> Result<()> {
        let reason = need_reason(reason)?;
        self.act(|c, now| {
            let b = state::batch_by_id(c, batch)?;
            self.newest(c, &b)?;
            for mut j in rows_of(c, batch, job, |r| r.status == "failed", "only a failed job can be counted as done")? {
                (j.status, j.class, j.ended_at) = ("done".into(), None, Some(now));
                j.message = Some(format!("Counted as done by hand: {reason}"));
                state::save_job(c, &j)?;
            }
            state::log(c, batch, now, &format!("{job}: counted as done by hand, not run again. Reason: {reason}"))?;
            if b.status == "failed" {
                state::set_batch(c, batch, "running", None)?;
            }
            Ok(())
        })
    }

    /// An outside system says something is ready for a business date.
    pub fn notify(&self, name: &str, d: NaiveDate) -> Result<()> {
        let name = name.trim();
        if name.is_empty() {
            bail!("the name of the signal is missing");
        }
        self.act(|c, now| {
            c.execute("INSERT OR IGNORE INTO notices (name, biz_date, at) VALUES (?1, ?2, ?3)", params![name, d.to_string(), now])?;
            Ok(())
        })
    }

    /// The other side reports the end of a call. Repeats are accepted and change nothing.
    pub fn callback(&self, v: &serde_json::Value) -> Result<()> {
        let id = v["request_id"].as_str().context("request_id is missing")?;
        self.act(|c, now| {
            let j = state::job_by_request(c, id)?.with_context(|| format!("unknown request_id “{id}”"))?;
            let outcome = finished(v).context("status must be \"done\" or \"failed\"")?;
            match j.status.as_str() {
                "done" => Ok(()),
                // The answer may arrive before our own call has returned, or after we gave up.
                "run" | "failed" => {
                    let b = state::batch_by_id(c, j.batch_id)?;
                    let was_failed = j.status == "failed";
                    if was_failed && matches!(outcome, Outcome::Failed { .. }) {
                        return Ok(());
                    }
                    self.newest(c, &b)?;
                    self.settle_job(c, j, outcome, now, false)?;
                    if was_failed && b.status == "failed" {
                        state::log(c, b.id, now, "A late “done” has arrived; the run goes on")?;
                        state::set_batch(c, b.id, "running", None)?;
                    }
                    Ok(())
                }
                _ => bail!("this request is not waiting for a reply now"),
            }
        })
    }

    /// Turn the clock on or off. Turning it on starts with the next due time, never the past.
    pub fn enable(&self, id: &str, on: bool) -> Result<Option<NaiveDate>> {
        let s = if on { self.ready(id)?.0 } else { self.project().schedule(id)?.0 };
        if on && s.only_by_hand() {
            bail!("“{}” has start = \"manual\", so only a person or another system starts it; give it a time to start by itself", s.name);
        }
        self.act(|c, now| {
            let next = match self.project().upcoming(&s, now, 1) {
                Ok(r) => r.first().map(|r| r.date).context("there are no later start dates")?,
                Err(_) if !on => self.project().today(&s, now),
                Err(e) => return Err(e),
            };
            c.execute(
                "INSERT INTO schedules (id, enabled, enabled_from, checked_at) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (id) DO UPDATE SET
                   enabled_from = CASE WHEN enabled = 1 AND excluded.enabled = 1 THEN enabled_from ELSE excluded.enabled_from END,
                   checked_at = CASE WHEN enabled = 1 AND excluded.enabled = 1 THEN checked_at ELSE excluded.checked_at END,
                   enabled = excluded.enabled",
                params![id, on, next.to_string(), now],
            )?;
            Ok(on.then_some(next))
        })
    }

    /// Neither on, nor with a run that is not finished.
    pub fn at_rest(&self, id: &str) -> Result<bool> {
        let c = self.db();
        let open = "SELECT count(*) FROM batches WHERE schedule_id = ?1 AND (ended_at IS NULL OR id IN (SELECT batch_id FROM jobs WHERE status = 'run'))";
        Ok(state::enabled_from(&c, id)?.is_none() && c.query_row(open, [id], |r| r.get::<_, i64>(0))? == 0)
    }

    /// Keep the runs of a schedule whose file has another name now.
    pub fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.act(|c, _| {
            let used: i64 = c.query_row("SELECT count(*) FROM batches WHERE schedule_id = ?1", [to], |r| r.get(0))?;
            if used > 0 {
                bail!("there are runs of an earlier schedule called \"{to}\"; choose another name");
            }
            c.execute("DELETE FROM schedules WHERE id = ?1", [to])?;
            c.execute("UPDATE schedules SET id = ?2 WHERE id = ?1", [from, to])?;
            c.execute("UPDATE batches SET schedule_id = ?2 WHERE schedule_id = ?1", [from, to])?;
            c.execute("UPDATE conditions SET value = ?2 WHERE kind = 'schedule' AND value = ?1", [from, to])?;
            Ok(())
        })
    }

    /// Is a job of these batches running? It can be, although its batch is paused:
    /// leaving then would cut it off.
    pub fn working(&self, ids: &[i64]) -> Result<bool> {
        let busy = state::running_jobs(&self.db())?;
        Ok(busy.iter().any(|j| ids.contains(&j.batch_id) && at_work(j)))
    }

    /// Can none of these batches move, because those that are left wait for a date that has stopped?
    pub fn stuck(&self, ids: &[i64]) -> Result<bool> {
        let c = self.db();
        for id in ids {
            let b = state::batch_by_id(&c, *id)?;
            if b.status == "running" || (b.status == "queued" && self.may_start(&c, b)?) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Will a batch in the queue get its turn, when nobody does anything?
    fn may_start(&self, c: &Connection, mut b: Batch) -> Result<bool> {
        loop {
            let s = plan(&b)?;
            // Without the calendar it starts, and then says what is wrong.
            let Ok(Some((d, slot))) = self.blocked_by(c, &s, b.biz_date) else { return Ok(true) };
            match state::latest_batch(c, &b.schedule_id, d, &slot)? {
                Some(p) if p.status == "running" => return Ok(true),
                Some(p) if p.status == "queued" && p.biz_date <= b.biz_date && p.id != b.id => b = p,
                _ => return Ok(false),
            }
        }
    }

    /// The runs of the same schedules that go on when these are done: dates that waited for them, and
    /// those that have begun meanwhile. Who leaves before them would cut them off. One that waits for
    /// an answer of another system is left out: it goes on without anybody here.
    pub fn next_in_line(&self, ids: &[i64]) -> Result<Vec<i64>> {
        let c = self.db();
        let mut of = HashSet::new();
        for id in ids {
            of.insert(state::batch_by_id(&c, *id)?.schedule_id);
        }
        let mut out = Vec::new();
        for status in ["running", "queued"] {
            for b in state::batches_with(&c, status)? {
                if ids.contains(&b.id) || !of.contains(&b.schedule_id) {
                    continue;
                }
                let id = b.id;
                let goes_on = match status {
                    "running" => !state::jobs(&c, id)?.iter().any(|j| j.status == "run" && !at_work(j)),
                    _ => self.may_start(&c, b)?,
                };
                if goes_on {
                    out.push(id);
                }
            }
        }
        Ok(out)
    }

    /// Is anything still able to move among these batches?
    pub fn active(&self, ids: &[i64]) -> Result<bool> {
        let db = self.db();
        for id in ids {
            if ["queued", "running"].contains(&state::batch_by_id(&db, *id)?.status.as_str()) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Take a run out of the line that has not begun.
fn remove_queued(c: &Connection, id: i64) -> Result<()> {
    c.execute("DELETE FROM jobs WHERE batch_id = ?1", [id])?;
    c.execute("DELETE FROM conditions WHERE batch_id = ?1", [id])?;
    c.execute("DELETE FROM batches WHERE id = ?1", [id])?;
    Ok(())
}

/// The number of jobs on each machine.
fn count(running: &[JobRow]) -> HashMap<String, usize> {
    let mut n = HashMap::new();
    for j in running.iter().filter(|j| at_work(j)) {
        *n.entry(j.worker.clone()).or_default() += 1;
    }
    n
}

/// Does this running job take part of a machine, or does it wait for the other side?
fn at_work(j: &JobRow) -> bool {
    !["callback", "poll", "polling"].contains(&j.phase.as_str())
}

/// The jobs of a batch as they run: one for each value of a list.
fn plan(b: &Batch) -> Result<Schedule> {
    let s = def::parse(&b.def_md)?.0;
    Ok(s.at(&b.slot).unwrap_or(s).for_run(&b.manual))
}

/// What the jobs before a job lead to, once they are all settled.
enum Before {
    Ready,
    /// All of them were skipped; this is one.
    Skipped(String),
}

/// `None` while the job has to wait, or for good when something it needs has failed.
fn upstream(j: &Job, rows: &[JobRow]) -> Option<Before> {
    if j.after_any {
        let of: Vec<&JobRow> = j.after.iter().filter_map(|a| rows.iter().find(|r| r.job_id == *a)).collect();
        if of.iter().any(|r| r.status == "done") {
            return Some(Before::Ready);
        }
        return of.last().filter(|_| of.iter().all(|r| r.status == "skipped")).map(|r| Before::Skipped(r.job_id.clone()));
    }
    let mut skipped = None;
    let mut ready = j.after.is_empty();
    for a in &j.after {
        let r = rows.iter().find(|r| r.job_id == *a)?;
        let asks = j.run_if.as_ref().is_some_and(|c| run_if::asks_status(c, base_id(a)));
        match r.status.as_str() {
            "done" => ready = true,
            "skipped" if !asks => skipped = Some(a.clone()),
            "failed" | "skipped" if asks => ready = true,
            _ => return None,
        }
    }
    Some(match skipped {
        Some(a) if !ready => Before::Skipped(a),
        _ => Before::Ready,
    })
}

/// How long until each job is done if everything takes as long as usual.
fn time_left<'a>(s: &'a Schedule, rows: &[JobRow], usual: &HashMap<String, i64>, now: i64) -> HashMap<&'a str, i64> {
    let mut left: HashMap<&str, i64> = HashMap::new();
    // Each pass settles at least the jobs whose upstream is settled.
    for _ in 0..s.jobs.len() {
        for j in s.jobs.iter().filter(|j| !j.backup) {
            if left.contains_key(j.id.as_str()) || !j.after.iter().all(|a| left.contains_key(a.as_str())) {
                continue;
            }
            let before = j.after.iter().filter_map(|a| left.get(a.as_str()));
            let before = if j.after_any { before.min() } else { before.max() }.copied().unwrap_or(0);
            let takes = usual.get(&j.id).copied().unwrap_or(0);
            let row = rows.iter().find(|r| r.job_id == j.id);
            let t = match row.map_or("", |r| r.status.as_str()) {
                "done" | "skipped" => 0,
                "run" => (takes - (now - row.and_then(|r| r.started_at).unwrap_or(now))).max(0),
                _ => before + takes,
            };
            left.insert(&j.id, t);
        }
    }
    left
}

fn some_names(jobs: &[&Job]) -> String {
    let mut out = jobs.iter().take(5).map(|j| j.name.as_str()).collect::<Vec<_>>().join(", ");
    if jobs.len() > 5 {
        out += &format!(" and others, {} jobs in all", jobs.len());
    }
    out
}

/// ` 10:30` or ` 月底`, for a run that is not the only one of its date.
fn run_name(s: &Schedule) -> String {
    if s.slot_label.is_empty() { String::new() } else { format!(" {}", s.slot_label) }
}

/// The rows of `job` that a command applies to: one, or all values of a list that qualify.
fn rows_of(c: &Connection, batch: i64, job: &str, fit: impl Fn(&JobRow) -> bool, none: &str) -> Result<Vec<JobRow>> {
    let mut rows = state::jobs(c, batch)?;
    rows.retain(|r| r.job_id == job || base_id(&r.job_id) == job);
    if rows.is_empty() {
        bail!("this job was not found");
    }
    rows.retain(fit);
    if rows.is_empty() {
        bail!("{none}");
    }
    Ok(rows)
}

fn issue_text(s: &Schedule, i: &Issue) -> String {
    let at = i.job.as_deref().and_then(|j| s.job(j)).map_or(String::new(), |j| format!("{}:", j.name));
    format!("{at}{}", i.text)
}

fn can_repeat(j: &Job) -> bool {
    j.repeatable || j.call.as_deref().is_some_and(|c| c.starts_with("GET "))
}

fn need_reason(r: &str) -> Result<&str> {
    let r = r.trim();
    if r.is_empty() {
        bail!("give a reason; it is kept in the log");
    }
    Ok(r)
}

fn span(s: &Option<String>) -> i64 {
    s.as_deref().and_then(parse_span).unwrap_or(DEFAULT_WAIT)
}

fn random_hex() -> String {
    use std::hash::{BuildHasher, Hasher};
    // Each `RandomState` is seeded by the system.
    let h = || std::collections::hash_map::RandomState::new().build_hasher().finish();
    format!("{:016x}", h() ^ h().rotate_left(17))
}

/// `4:05`, or `1:04:05` from an hour up.
pub fn clock_text(ms: i64) -> String {
    if (1..500).contains(&ms) {
        return "<0:01".to_string();
    }
    let t = (ms.max(0) + 500) / 1000;
    if t >= 3600 {
        format!("{}:{:02}:{:02}", t / 3600, t / 60 % 60, t % 60)
    } else {
        format!("{}:{:02}", t / 60, t % 60)
    }
}
