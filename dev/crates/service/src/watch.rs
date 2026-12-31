//! Watches the folders of one service, runs the pipeline for every group of files that is
//! complete, and tells people about it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use ir::ProjectDefaults;
use rusqlite::Connection;
use sha2::{Digest, Sha256};

use crate::arrive::{check, more_files, Found, Group, Plan};
use crate::def;
use crate::inbox::{self, found_as, Load, LoadFile, NewLoad, Seen, BEFORE};
use crate::live::{definition_files, stamp, Stamp};
use crate::serve::tell;
use crate::settings::Settings;
use crate::store::{self, now, Status};

#[derive(Debug, Clone)]
pub struct Timing {
    pub look_ms: i64,
    /// A file without a newer `.done` marker is complete once it has not changed for this long.
    pub quiet_ms: i64,
    /// A receipt goes out when nothing has happened for this long, so that it covers many files.
    pub notice_ms: i64,
    /// But no later than this after the first file it is about. Failures are told at most this often.
    pub notice_limit_ms: i64,
    /// A load that has not been heard of for this long is gone.
    pub gone_ms: i64,
}

impl Default for Timing {
    fn default() -> Self {
        Self { look_ms: 5_000, quiet_ms: 30_000, notice_ms: 60_000, notice_limit_ms: 600_000, gone_ms: 60_000 }
    }
}

/// What the running loads of all services write.
pub type Busy = Arc<Mutex<HashMap<i64, Vec<String>>>>;

/// Runs a load that has been marked as running. `None` when it is done already.
pub type Starter = Box<dyn Fn(&Path, i64) -> Result<Option<Child>> + Send>;

/// Each load in a program of its own.
pub fn start_program(root: &Path, id: i64) -> Result<Option<Child>> {
    let program = std::env::current_exe()?;
    let child = Command::new(program)
        .args(["service", "run-load", &id.to_string()])
        .current_dir(root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .context("Cannot start the load program")?;
    Ok(Some(child))
}

pub struct Watcher {
    root: PathBuf,
    id: String,
    db: Connection,
    timing: Timing,
    start: Starter,
    busy: Busy,
    /// `None` while the definition cannot be used.
    ready: Option<(Plan, Settings)>,
    /// How the definition looked at the last look, and when it was read.
    looked: Option<Stamp>,
    used: Option<Stamp>,
    problem: Option<String>,
    seen: HashMap<String, Seen>,
    /// Groups with a new file that has not led to a load yet.
    changed: HashSet<String>,
    waiting: BTreeMap<String, String>,
    children: HashMap<i64, Child>,
    /// The loads of this service in `busy`.
    writing: HashSet<i64>,
    /// What each queued load writes.
    targets: HashMap<i64, Vec<String>>,
    looked_at: i64,
    alerted_at: i64,
}

impl Watcher {
    pub fn new(root: &Path, id: &str, timing: Timing, start: Starter, busy: Busy) -> Result<Self> {
        let db = store::open(root)?;
        let seen = inbox::seen(&db, id)?;
        Ok(Self {
            root: root.to_path_buf(),
            id: id.to_string(),
            db,
            timing,
            start,
            busy,
            ready: None,
            looked: None,
            used: None,
            problem: None,
            seen,
            changed: HashSet::new(),
            waiting: BTreeMap::new(),
            children: HashMap::new(),
            writing: HashSet::new(),
            targets: HashMap::new(),
            looked_at: 0,
            alerted_at: 0,
        })
    }

    /// Called about once a second.
    pub fn round(&mut self) -> Result<()> {
        self.settle()?;
        if now() - self.looked_at >= self.timing.look_ms {
            self.reload()?;
            if self.ready.is_some() {
                self.look()?;
            }
            self.looked_at = now();
        }
        if self.ready.is_some() {
            self.dispatch()?;
            self.tell_people()?;
        }
        Ok(())
    }

    /// Wait, but no longer than until a load ends: hundreds of small files may be waiting for it.
    fn rest(&mut self, limit: Duration) {
        let end = Instant::now() + limit;
        while Instant::now() < end && !self.children.values_mut().any(|c| !matches!(c.try_wait(), Ok(None))) {
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    // ---- the definition ----

    fn definition(&self) -> Stamp {
        let defaults = ProjectDefaults::load_from_dir(&self.root).unwrap_or_default();
        let service = def::load(&self.root, &self.id).ok();
        let ir = self.ready.as_ref().map(|(p, _)| &p.ir);
        let mut files = definition_files(&self.root, &self.id, &defaults, service.as_ref(), ir);
        files.extend(service.iter().flat_map(|s| more_files(&self.root, s)));
        stamp(files)
    }

    fn reload(&mut self) -> Result<()> {
        let seen = self.definition();
        let same = self.looked.as_ref() == Some(&seen);
        self.looked = Some(seen.clone());
        // A file that is still being written is left alone; the first time there is nothing to keep.
        let first = self.used.is_none();
        if self.used.as_ref() == Some(&seen) || (!first && !same) {
            return Ok(());
        }
        let load = || -> Result<(Plan, Settings)> {
            let settings = Settings::load(&self.root)?;
            let defaults = ProjectDefaults::load_from_dir(&self.root)?;
            let service = def::load(&self.root, &self.id)?;
            let wrong = check(&self.root, &service, &defaults, &settings.env)?;
            anyhow::ensure!(wrong.is_empty(), "{}", wrong.join("\n"));
            Ok((Plan::load(&self.root, service, &settings.env)?, settings))
        };
        match load() {
            Ok(r) => {
                self.ready = Some(r);
                self.targets.clear();
                // It may name parameter sets, which are watched from now on.
                self.used = Some(self.definition());
                self.looked = self.used.clone();
                let back = self.problem.take().is_some();
                self.changed.insert(ALL.to_string());
                self.report("ready", "")?;
                if back {
                    self.alert(&format!("Service “{}” is back to normal", self.name()), "The new settings are loaded, and files that arrive are handled.");
                }
            }
            Err(e) => {
                let e = format!("{e:#}");
                self.used = Some(seen);
                if self.problem.as_ref() != Some(&e) {
                    engine::log!("service {}: {e}", self.id);
                    // The old definition goes on: files that arrive are still taken.
                    let (state, text) = match self.ready {
                        Some(_) => ("ready", "The service goes on, still with the old settings."),
                        None => ("failed", "Files that arrive are not loaded for now; they are caught up after this is put right."),
                    };
                    self.report(state, &e)?;
                    self.alert(&format!("The settings of service “{}” have errors", self.name()), &format!("{text}\nReason: {e}"));
                    self.problem = Some(e);
                }
            }
        }
        Ok(())
    }

    fn report(&self, state: &str, message: &str) -> Result<()> {
        let version = self.ready.as_ref().map(|(p, _)| p.ir.version.clone()).unwrap_or_default();
        let s = Status { id: self.id.clone(), state: state.into(), message: message.into(), version, loaded_at: Some(now()), ..Default::default() };
        store::set_status(&self.db, &s)
    }

    fn name(&self) -> String {
        match (&self.ready, def::load(&self.root, &self.id)) {
            (_, Ok(s)) => s.name,
            (Some((p, _)), _) => p.service.name.clone(),
            _ => self.id.clone(),
        }
    }

    // ---- files ----

    fn look(&mut self) -> Result<()> {
        let (plan, _) = self.ready.as_ref().expect("only called when ready");
        let here = plan.scan(&self.root);
        if inbox::first_look(&self.db, &self.id)? {
            for f in here.groups.iter().flat_map(|g| &g.files).chain(here.strange.iter().map(|(f, _)| f)) {
                let s = found_as(f, "", BEFORE);
                inbox::remember(&self.db, &self.id, &f.path, &s)?;
                self.seen.insert(f.path.clone(), s);
            }
            return Ok(());
        }
        let mut waiting: BTreeMap<String, String> = BTreeMap::new();
        for (f, why) in &here.strange {
            if self.is_new(f) || self.seen.get(&f.path).is_some_and(|s| !s.note.is_empty() && s.note != BEFORE && s.note != *why) {
                let s = found_as(f, "", why);
                inbox::remember(&self.db, &self.id, &f.path, &s)?;
                self.seen.insert(f.path.clone(), s);
            }
        }
        for g in &here.groups {
            let mut arriving = Vec::new();
            // A new format may fit a file that nothing did before.
            let strange = |f: &Found| self.seen.get(&f.path).is_some_and(|s| !s.note.is_empty() && s.note != BEFORE);
            let new: Vec<&Found> = g.files.iter().filter(|f| self.is_new(f) || strange(f)).collect();
            for f in new {
                if !self.is_complete(f) {
                    arriving.push(f.path.as_str());
                    continue;
                }
                match self.read(f)? {
                    Some(true) => {
                        self.changed.insert(g.key.clone());
                    }
                    Some(false) => {}
                    None => arriving.push(f.path.as_str()),
                }
            }
            if !arriving.is_empty() {
                self.changed.insert(g.key.clone());
                waiting.insert(g.label.clone(), format!("Waits until the file is complete (loads after {} seconds without a change): {}", (self.timing.quiet_ms + 999) / 1000, arriving.join(", ")));
            } else if self.changed.contains(&g.key) || self.changed.contains(ALL) {
                if !g.missing.is_empty() {
                    if g.files.iter().any(|f| self.seen.get(&f.path).is_some_and(|s| s.note != BEFORE)) {
                        self.changed.insert(g.key.clone());
                        waiting.insert(g.label.clone(), format!("Not here yet: {}", g.missing.join(", ")));
                    }
                } else if self.queue(g)? {
                    self.changed.remove(&g.key);
                } else {
                    // The same group is being loaded; what is new follows it.
                    self.changed.insert(g.key.clone());
                }
            }
        }
        self.changed.remove(ALL);
        if waiting != self.waiting {
            inbox::set_waiting(&mut self.db, &self.id, &waiting)?;
            self.waiting = waiting;
        }
        Ok(())
    }

    fn is_new(&self, f: &Found) -> bool {
        self.seen.get(&f.path).is_none_or(|s| (s.size, s.modified) != (f.size, f.modified))
    }

    fn is_complete(&self, f: &Found) -> bool {
        let marker = fs::metadata(self.root.join(format!("{}.done", f.path))).and_then(|m| m.modified()).ok();
        let marked = marker.and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map(|d| d.as_millis() as i64);
        // A marker that is older than the file belongs to what was sent before.
        marked.is_some_and(|m| m >= f.modified) || now() - f.modified >= self.timing.quiet_ms
    }

    /// Remember a complete file. Returns whether its contents are new, or nothing when it changed
    /// while it was read.
    fn read(&mut self, f: &Found) -> Result<Option<bool>> {
        let Ok(hash) = fingerprint(&self.root.join(&f.path)) else { return Ok(None) };
        let after = fs::metadata(self.root.join(&f.path)).ok();
        if after.is_none_or(|m| m.len() != f.size) {
            return Ok(None);
        }
        let new = self.seen.get(&f.path).is_none_or(|s| s.hash != hash || !s.note.is_empty());
        let s = found_as(f, &hash, "");
        inbox::remember(&self.db, &self.id, &f.path, &s)?;
        self.seen.insert(f.path.clone(), s);
        Ok(Some(new))
    }

    /// Queue a complete group unless it has been loaded as it is. `false`: not now.
    fn queue(&mut self, g: &Group) -> Result<bool> {
        let files: Vec<LoadFile> = g
            .files
            .iter()
            .filter_map(|f| Some(LoadFile { path: f.path.clone(), hash: self.seen.get(&f.path)?.hash.clone() }))
            .collect();
        if g.files.iter().all(|f| self.seen.get(&f.path).is_some_and(|s| s.note == BEFORE)) {
            return Ok(true);
        }
        let last = inbox::latest(&self.db, &self.id, &g.key)?;
        // Files that have been moved away since do not count as a change.
        if last.as_ref().is_some_and(|l| files.iter().all(|f| l.files.contains(f))) {
            return Ok(true);
        }
        if last.as_ref().is_some_and(|l| l.state == "running") {
            return Ok(false);
        }
        let kind = if last.is_some_and(|l| l.state != "queued") { "corrected" } else { "new" };
        inbox::enqueue(&self.db, &NewLoad { service: &self.id, group: &g.key, label: &g.label, params: &g.params, files, kind })?;
        Ok(true)
    }

    // ---- loads ----

    /// Loads that have ended, one way or another.
    fn settle(&mut self) -> Result<()> {
        let running = inbox::in_state(&self.db, &self.id, "running")?;
        let mut ended = Vec::new();
        for (id, child) in &mut self.children {
            if !matches!(child.try_wait(), Ok(None)) {
                ended.push(*id);
            }
        }
        for id in ended {
            self.children.remove(&id);
            // It writes down its result before it ends.
            if let Some(l) = running.iter().find(|l| l.id == id) {
                if inbox::load(&self.db, id)?.state == "running" {
                    inbox::cut_off(&self.db, l)?;
                }
            }
        }
        // Started by a program that has ended since; the load itself may still be at work.
        for l in running.iter().filter(|l| !self.children.contains_key(&l.id)) {
            let l = inbox::load(&self.db, l.id)?;
            if l.state == "running" && now() - l.beat_at.unwrap_or(0) > self.timing.gone_ms {
                inbox::cut_off(&self.db, &l)?;
            }
        }
        let still: HashSet<i64> = inbox::in_state(&self.db, &self.id, "running")?.iter().map(|l| l.id).collect();
        let mut busy = self.busy.lock().unwrap_or_else(|e| e.into_inner());
        self.writing.retain(|id| {
            let on = still.contains(id);
            if !on {
                busy.remove(id);
            }
            on
        });
        Ok(())
    }

    /// Start what may run now, in the order of arrival. What writes to the same place as an earlier
    /// load waits for it.
    fn dispatch(&mut self) -> Result<()> {
        let queued = inbox::in_state(&self.db, &self.id, "queued")?;
        if queued.is_empty() {
            self.targets.clear();
            return Ok(());
        }
        let (plan, settings) = self.ready.as_ref().expect("only called when ready");
        let targets = |l: &Load| plan.resolve(&self.root, &settings.env, &l.params).and_then(|r| plan.targets(&r));
        let running = inbox::in_state(&self.db, &self.id, "running")?;
        let mut places = plan.service.max_running.unwrap_or_else(|| cores().div_ceil(2).min(4)).saturating_sub(running.len());
        let mut before: BTreeSet<String> = BTreeSet::new();
        for l in &queued {
            if places == 0 {
                break;
            }
            // Its own settings are wrong if this fails; the run will say how.
            let writes = self.targets.entry(l.id).or_insert_with(|| targets(l).unwrap_or_default()).clone();
            let free = {
                let mut busy = self.busy.lock().unwrap_or_else(|e| e.into_inner());
                // Loads of a program that has ended are not in there.
                for r in running.iter().filter(|r| !busy.contains_key(&r.id)).collect::<Vec<_>>() {
                    busy.insert(r.id, targets(r).unwrap_or_default());
                    self.writing.insert(r.id);
                }
                let taken = writes.iter().any(|w| before.contains(w) || busy.values().any(|b| b.contains(w)));
                let free = !taken && l.next_at <= now();
                if free {
                    busy.insert(l.id, writes.clone());
                    self.writing.insert(l.id);
                }
                free
            };
            before.extend(writes);
            if !free {
                continue;
            }
            if inbox::start(&self.db, l.id)? {
                places -= 1;
                match (self.start)(&self.root, l.id) {
                    Ok(Some(child)) => {
                        self.children.insert(l.id, child);
                    }
                    Ok(None) => {}
                    Err(e) => {
                        let o = scheduler::runner::Outcome::failed(scheduler::runner::Class::Machine, format!("{e:#}"));
                        inbox::finish(&self.db, l, &o)?;
                    }
                }
            }
        }
        Ok(())
    }

    // ---- messages ----

    fn alert(&self, subject: &str, body: &str) {
        let targets = match (def::load(&self.root, &self.id), &self.ready) {
            (Ok(s), _) => s.alert,
            (_, Some((p, _))) => p.service.alert.clone(),
            _ => Vec::new(),
        };
        let mail = Settings::load(&self.root).ok().and_then(|s| s.mail);
        tell(mail, targets, subject.to_string(), body.to_string());
    }

    fn tell_people(&mut self) -> Result<()> {
        if now() - self.alerted_at >= self.timing.notice_limit_ms {
            let failed = inbox::unalerted(&self.db, &self.id)?;
            let strange = inbox::strange(&self.db, &self.id, true)?;
            if !failed.is_empty() || !strange.is_empty() {
                self.alert(&format!("Service “{}” has files that could not be loaded", self.name()), &alert_text(&failed, &strange));
                inbox::set_alerted(&self.db, &failed)?;
                inbox::strange_told(&self.db, &self.id)?;
                self.alerted_at = now();
            }
        }
        let (plan, settings) = self.ready.as_ref().expect("only called when ready");
        let news = inbox::untold(&self.db, &self.id)?;
        let ended = |l: &Load| l.ended_at.unwrap_or(0);
        let (Some(first), Some(last)) = (news.iter().map(ended).min(), news.iter().map(ended).max()) else { return Ok(()) };
        let busy = !inbox::in_state(&self.db, &self.id, "running")?.is_empty() || !inbox::in_state(&self.db, &self.id, "queued")?.is_empty();
        let quiet = !busy && now() - last >= self.timing.notice_ms;
        if !quiet && now() - first < self.timing.notice_limit_ms {
            return Ok(());
        }
        if !plan.service.notify.is_empty() {
            let daily = plan.daily_formats();
            let mut missing: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for day in news.iter().map(Load::day).filter(|d| !d.is_empty()).collect::<BTreeSet<_>>() {
                let here = inbox::formats_on(&self.db, &self.id, day)?;
                let gone: Vec<String> = daily.iter().filter(|f| !here.contains(**f)).map(|f| f.to_string()).collect();
                missing.insert(day.to_string(), gone);
            }
            let (subject, body) = receipt(&plan.service.name, &news, &missing, &self.waiting);
            tell(settings.mail.clone(), plan.service.notify.clone(), subject, body);
        }
        inbox::set_told(&self.db, &news)
    }
}

/// Every group is looked at once.
const ALL: &str = "\u{1}";

/// No message lists more names than this for one thing.
const NAMES: usize = 50;

fn cores() -> usize {
    std::thread::available_parallelism().map_or(4, |n| n.get())
}

pub fn fingerprint(path: &Path) -> Result<String> {
    let mut f = fs::File::open(path)?;
    let (mut hash, mut buffer) = (Sha256::new(), vec![0u8; 1 << 20]);
    loop {
        match f.read(&mut buffer)? {
            0 => break,
            n => hash.update(&buffer[..n]),
        }
    }
    Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

fn listed(lines: impl ExactSizeIterator<Item = String>) -> String {
    let more = lines.len().saturating_sub(NAMES);
    let mut out: Vec<String> = lines.take(NAMES).collect();
    if more > 0 {
        out.push(format!("…and {more} more"));
    }
    out.join("\n")
}

fn first_line(text: &str) -> &str {
    text.lines().next().unwrap_or_default()
}

fn alert_text(failed: &[Load], strange: &[(String, String)]) -> String {
    let mut parts = Vec::new();
    if !failed.is_empty() {
        let lines = failed.iter().map(|l| format!("{}: {}", l.names(), first_line(&l.reason)));
        parts.push(format!("{} could not be loaded:\n{}", failed.len(), listed(lines)));
        parts.push("When the sender sends a corrected file, it is loaded again by itself.".to_string());
    }
    if !strange.is_empty() {
        let lines = strange.iter().map(|(p, why)| format!("{}: {why}", p.rsplit('/').next().unwrap_or(p)));
        parts.push(format!("{} files were not handled:\n{}", strange.len(), listed(lines)));
    }
    parts.join("\n\n")
}

/// One message for many files.
fn receipt(name: &str, news: &[Load], missing: &BTreeMap<String, Vec<String>>, waiting: &BTreeMap<String, String>) -> (String, String) {
    let good: Vec<&Load> = news.iter().filter(|l| l.state == "done").collect();
    let bad: Vec<&Load> = news.iter().filter(|l| l.state == "failed").collect();
    let gone: usize = missing.values().map(Vec::len).sum();
    let mut subject = format!("{name}: {} loaded", good.len());
    for (n, what) in [(bad.len(), "failed"), (gone + waiting.len(), "not complete")] {
        if n > 0 {
            subject += &format!(", {what} {n}");
        }
    }
    let mut parts = Vec::new();
    if !bad.is_empty() {
        parts.push(format!("Failed:\n{}", listed(bad.iter().map(|l| format!("{}: {}", l.names(), first_line(&l.reason))))));
    }
    for (day, formats) in missing.iter().filter(|(_, f)| !f.is_empty()) {
        parts.push(format!("Not received for {day}:\n{}", listed(formats.iter().cloned())));
    }
    if !waiting.is_empty() {
        parts.push(format!("Not complete:\n{}", listed(waiting.iter().map(|(l, why)| format!("{l}: {why}")))));
    }
    if !good.is_empty() {
        let line = |l: &&Load| {
            let kind = if l.kind == "corrected" { " (corrected)" } else { "" };
            let notes = if l.reason.is_empty() { "" } else { ", with warnings" };
            format!("{}{kind}: {} rows written{notes}", l.names(), thousands(l.rows.unwrap_or(0)))
        };
        parts.push(format!("Received and loaded:\n{}", listed(good.iter().map(line))));
    }
    (subject, parts.join("\n\n"))
}

fn thousands(n: i64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// Load files again, or files that were there before the service was. `what` is a business date, a
/// file name, or the label of a group. Returns what was queued.
pub fn load_again(root: &Path, id: &str, what: &str) -> Result<Vec<String>> {
    let settings = Settings::load(root)?;
    let service = def::load(root, id)?;
    anyhow::ensure!(service.from == def::From::File, "“{id}” is not a service that waits for files");
    let plan = Plan::load(root, service, &settings.env)?;
    let db = store::open(root)?;
    let known = inbox::seen(&db, id)?;
    let mut out = Vec::new();
    let here = plan.scan(root);
    let asked = ir::dates::parse_day(what).map(|d| d.to_string());
    let is_file = |p: &str| p == what || p.rsplit('/').next() == Some(what);
    for g in &here.groups {
        let day = g.params.get("biz_date").is_some_and(|d| Some(d) == asked.as_ref());
        if !(day || g.label == what || g.files.iter().any(|f| is_file(&f.path))) {
            continue;
        }
        anyhow::ensure!(g.missing.is_empty(), "“{}” is not complete; missing: {}", g.label, g.missing.join(", "));
        let mut files = Vec::new();
        for f in &g.files {
            let same = known.get(&f.path).filter(|s| (s.size, s.modified) == (f.size, f.modified) && !s.hash.is_empty());
            let hash = match same {
                Some(s) => s.hash.clone(),
                None => {
                    let hash = fingerprint(&root.join(&f.path)).with_context(|| f.path.clone())?;
                    inbox::remember(&db, id, &f.path, &found_as(f, &hash, ""))?;
                    hash
                }
            };
            files.push(LoadFile { path: f.path.clone(), hash });
        }
        inbox::enqueue(&db, &NewLoad { service: id, group: &g.key, label: &g.label, params: &g.params, files, kind: "again" })?;
        out.push(g.label.clone());
    }
    if let Some((_, why)) = here.strange.iter().find(|(f, _)| is_file(&f.path)) {
        anyhow::bail!("“{what}”: {why}");
    }
    anyhow::ensure!(!out.is_empty(), "“{what}” was not found; give a business day (e.g. 2026-12-22) or a file name");
    Ok(out)
}

/// Watch until asked to stop. Loads that are running go on by themselves.
pub fn watch_folders(mut w: Watcher, stop: &AtomicBool) {
    let mut last = String::new();
    while !stop.load(Ordering::Relaxed) {
        match w.round() {
            Ok(()) => last.clear(),
            Err(e) => {
                let e = format!("{e:#}");
                if e != last {
                    engine::log!("service {}: {e}", w.id);
                    last = e;
                }
            }
        }
        w.rest(Duration::from_secs(1));
    }
}
