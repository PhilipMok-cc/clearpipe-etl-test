//! "All data": every row of a node, a dataset or an output file, and one `SELECT` over them.
//!
//! What somebody looks at is kept in a folder of its own for as long as the window is open, so that
//! nothing is computed twice. The work is done by `clearpipe look`, a program of its own with a low
//! priority, so that it cannot take the memory or the time of the master and its jobs. When there
//! are Workers, one of them can do it; the folder is then in the project folder, where both can
//! reach it.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use engine::look::{self, Ask, Folder, Status, What};
use engine::{Personal, Progress};
use ir::ProjectDefaults;
use serde::Deserialize;
use scheduler::fleet::Place;
use scheduler::runner::{Class, Outcome};
use scheduler::Scheduler;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, Notify, Semaphore};

use crate::access::Sight;

const MEMORY_MB: usize = scheduler::cluster::QUERY_MB as usize;
/// On disk, for one window.
const MOST_BYTES: u64 = 10 << 30;
/// For all windows; those that nobody uses go first.
const ALL_BYTES: u64 = 40 << 30;
const IDLE: Duration = Duration::from_secs(120);
/// Rows of one answer.
const MOST_ROWS: usize = 1000;
/// Programs that work at the same time. The others wait in line, so that jobs are not slowed down.
const AT_ONCE: usize = 2;
const UNUSED: Duration = Duration::from_secs(3600);
/// The page asks how far the work is all the time. When it no longer does, nobody waits.
const NOBODY: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum From {
    Step {
        file: String,
        target: String,
        #[serde(default)]
        params: HashMap<String, String>,
    },
    Dataset { name: String },
    Output { path: String },
}

#[derive(Deserialize)]
struct AskReq {
    /// The window, when it has asked before.
    #[serde(default)]
    id: Option<String>,
    from: From,
    #[serde(default = "dev")]
    env: String,
    #[serde(default)]
    sql: Option<String>,
    /// Read everything once more.
    #[serde(default)]
    again: bool,
}

fn dev() -> String {
    "dev".to_string()
}

#[derive(Deserialize)]
struct RowsReq {
    id: String,
    result: u64,
    #[serde(default)]
    from: u64,
    #[serde(default)]
    count: usize,
}

#[derive(Deserialize)]
struct IdReq {
    id: String,
}

/// One window.
struct Look {
    owner: Option<String>,
    personal: Personal,
    root: PathBuf,
    /// What makes the rows that were kept useless when it changes.
    basis: String,
    folder: Arc<Folder>,
    key: String,
    /// The number of the newest answer.
    result: u64,
    /// Held by the program that writes into the folder.
    turn: Arc<tokio::sync::Mutex<()>>,
    used: Instant,
    /// Set while a program works on the newest answer.
    works: Option<Arc<Notify>>,
    /// Why the program ended without an answer.
    ended: Option<String>,
    /// The Worker that has it, and how often another one had it before.
    machine: String,
    moved: u32,
    /// How far it is, as the Worker tells.
    said: Option<Status>,
    /// Why no machine takes it.
    held: Option<String>,
    /// Names of what is looked at, for the records, and the name of a download.
    about: String,
    called: String,
    /// Answers that are being downloaded, which have to stay.
    taken: Taken,
}

type Taken = Arc<Mutex<Vec<String>>>;

type Looks = HashMap<String, Look>;

static LOOKS: Mutex<Option<Looks>> = Mutex::new(None);
static TURNS: Semaphore = Semaphore::const_new(AT_ONCE);
/// Windows that wait for a turn, in order.
static LINE: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());

fn line() -> MutexGuard<'static, Vec<(String, u64)>> {
    LINE.lock().unwrap_or_else(|e| e.into_inner())
}

struct InLine((String, u64));

impl InLine {
    fn new(id: &str, result: u64) -> Self {
        line().push((id.to_string(), result));
        Self((id.to_string(), result))
    }
}

impl Drop for InLine {
    fn drop(&mut self) {
        line().retain(|w| *w != self.0);
    }
}

fn looks() -> MutexGuard<'static, Option<Looks>> {
    LOOKS.lock().unwrap_or_else(|e| e.into_inner())
}

impl Drop for Look {
    fn drop(&mut self) {
        if let Some(w) = self.works.take() {
            w.notify_one();
        }
    }
}

/// End all of them, when the master ends, and wait until their folders are deleted.
pub async fn end() {
    let folders: Vec<_> = looks().take().into_iter().flatten().map(|(_, l)| Arc::downgrade(&l.folder)).collect();
    for _ in 0..50 {
        if folders.iter().all(|f| f.strong_count() == 0) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub async fn answer(what: &str, scheduler: &Arc<Scheduler>, root: &Path, defaults: &ProjectDefaults, body: &[u8], sight: Sight, me: Option<&str>) -> Result<Value> {
    match what {
        "ask" => {
            let about = crate::access::item("/api/data/ask", &HashMap::new(), body);
            ask(scheduler, root, defaults, serde_json::from_slice(body).context("invalid JSON")?, about, sight, me).await
        }
        "rows" => rows(root, serde_json::from_slice(body).context("invalid JSON")?, sight, me).await,
        "stop" => {
            let r: IdReq = serde_json::from_slice(body).context("invalid JSON")?;
            let mut all = looks();
            if let Some(l) = own(all.as_mut(), &r.id, root, sight, me) {
                if let Some(w) = &l.works {
                    l.ended = Some(STOPPED.to_string());
                    w.notify_one();
                }
            }
            Ok(json!({ "ok": true }))
        }
        _ => {
            let r: IdReq = serde_json::from_slice(body).context("invalid JSON")?;
            let mut all = looks();
            if own(all.as_mut(), &r.id, root, sight, me).is_some() {
                all.as_mut().and_then(|a| a.remove(&r.id));
            }
            Ok(json!({ "ok": true }))
        }
    }
}

const STOPPED: &str = "stopped; the rows that were read so far are shown";

/// Nobody sees the rows of somebody else, nor those from before a right was taken away.
fn own<'a>(all: Option<&'a mut Looks>, id: &str, root: &Path, sight: Sight, me: Option<&str>) -> Option<&'a mut Look> {
    all?.get_mut(id).filter(|l| l.owner.as_deref() == me && l.personal == sight.personal && l.root == root)
}

async fn ask(scheduler: &Arc<Scheduler>, root: &Path, defaults: &ProjectDefaults, r: AskReq, about: String, sight: Sight, me: Option<&str>) -> Result<Value> {
    let (what, basis) = look_at(root, defaults, r.from, &r.env, sight)?;
    let sql = r.sql.map(|s| s.trim().trim_end_matches(';').trim().to_string()).filter(|s| !s.is_empty());
    let called = match (&sql, &what) {
        (Some(_), _) => "query".to_string(),
        (None, What::Step { target: name, .. } | What::Dataset { name }) => name.clone(),
        (None, What::Output { path, .. }) => path.file_stem().map_or("output".into(), |n| n.to_string_lossy().into_owned()),
    };
    let (id, result, folder, key, turn, stop, changed, taken) = {
        let mut all = looks();
        if all.is_none() {
            *all = Some(Looks::new());
            tokio::spawn(tidy());
        }
        let all = all.get_or_insert_default();
        let known = r.id.filter(|id| own(Some(all), id, root, sight, me).is_some());
        let id = match known {
            Some(id) => id,
            None => engine::query::random_key()?,
        };
        let mut changed = false;
        if let Some(l) = all.get(&id) {
            changed = l.basis != basis;
        }
        let fresh = |result| -> Result<Look> {
            Ok(Look {
                owner: me.map(String::from),
                personal: sight.personal,
                root: root.to_path_buf(),
                basis: basis.clone(),
                folder: Arc::new(if scheduler.fleet().is_some() { Folder::shared(root)? } else { Folder::new()? }),
                key: engine::query::random_key()?,
                result,
                turn: Arc::default(),
                used: Instant::now(),
                works: None,
                ended: None,
                machine: String::new(),
                moved: 0,
                said: None,
                held: None,
                about: String::new(),
                called: String::new(),
                taken: Taken::default(),
            })
        };
        let last = all.get(&id).map(|l| l.result);
        if last.is_none() || changed || r.again {
            // The old one is dropped here, which stops its program and deletes its rows.
            let new = fresh(last.unwrap_or(0))?;
            all.insert(id.clone(), new);
        }
        let l = all.get_mut(&id).context("the window is gone")?;
        // A newer question replaces the one that is running.
        if let Some(w) = l.works.take() {
            w.notify_one();
        }
        l.result += 1;
        l.used = Instant::now();
        l.ended = None;
        (l.about, l.called) = (about, called);
        (l.machine, l.moved, l.said, l.held) = (String::new(), 0, None, None);
        let stop = Arc::new(Notify::new());
        l.works = Some(stop.clone());
        (id, l.result, l.folder.clone(), l.key.clone(), l.turn.clone(), stop, changed, l.taken.clone())
    };
    let request = Ask {
        what,
        env: r.env,
        personal: sight.personal,
        key,
        sql,
        dir: folder.path().to_path_buf(),
        to: format!("r{result}"),
        memory_mb: MEMORY_MB,
        most_bytes: 0,
    };
    tokio::spawn(work(scheduler.clone(), root.to_path_buf(), id.clone(), result, folder, request, turn, stop, taken));
    Ok(json!({ "id": id, "result": result, "changed": changed }))
}

/// Check what is asked for, and what its rows depend on.
fn look_at(root: &Path, defaults: &ProjectDefaults, from: From, env: &str, sight: Sight) -> Result<(What, String)> {
    Ok(match from {
        From::Step { file, target, params } => {
            let path = crate::server::resolve_pipeline_file(root, &file)?;
            let text = std::fs::read_to_string(&path)?;
            let ir = ir::compile_pipeline(&pipemd::parse_pipe_md(&text)?, defaults)?;
            let params = crate::server::known_params(&ir, params);
            sight.may_peek(&ir, &params)?;
            let mut given: Vec<_> = params.iter().collect();
            given.sort();
            let basis = format!("{file}\n{env}\n{given:?}\n{text}");
            (What::Step { file: path, target, params }, basis)
        }
        From::Dataset { name } => {
            if !ir::dataset::is_name(&name) {
                bail!("'{name}' is not the name of a dataset, such as risk.customer");
            }
            let basis = format!("dataset {name}\n{env}");
            (What::Dataset { name }, basis)
        }
        From::Output { path } => {
            let file = crate::server::resolve_output_file(root, &path)?;
            let hidden = sight.hidden_in(root, defaults, &file)?;
            // A run can write it again while the window is open; nothing of it is kept.
            (What::Output { path: file, name: "output".to_string(), hidden }, format!("output {path}"))
        }
    })
}

/// Let the program do it, and note how it ended.
#[allow(clippy::too_many_arguments)]
async fn work(scheduler: Arc<Scheduler>, root: PathBuf, id: String, result: u64, folder: Arc<Folder>, mut ask: Ask, turn: Arc<tokio::sync::Mutex<()>>, stop: Arc<Notify>, taken: Taken) {
    // The program before this one has ended.
    let turn = turn.lock().await;
    let mut child = None;
    let mut away = Away::default();
    // Out here, so that it is deleted when nobody writes there any more, not before.
    let mut folder = folder;
    let done = tokio::select! {
        d = Box::pin(async {
            // Until a Worker connects, or in a folder that a Worker does not reach, it is done here.
            let Some(fleet) = scheduler.fleet().filter(|_| folder.path().starts_with(root.join(look::SHARED))) else {
                let waits = InLine::new(&id, result);
                let _turn = TURNS.acquire().await?;
                drop(waits);
                make_room(&id, &folder, &mut ask, &taken).await?;
                return run(&root, &ask, &mut child).await;
            };
            for last in [false, true] {
                let place = find_place(&scheduler, fleet, &id, result).await;
                make_room(&id, &folder, &mut ask, &taken).await?;
                ask.memory_mb = place.memory_mb as usize;
                if place.name.is_empty() {
                    return run(&root, &ask, &mut child).await;
                }
                match away.run(&root, &ask, place, (&id, result)).await? {
                    Outcome::Failed { class: Class::Machine, message } if !last => {
                        engine::log!("A query starts again on another machine: {message}");
                        // The one before may still be writing where it was.
                        folder = Arc::new(Folder::shared(&root)?);
                        ask.dir = folder.path().to_path_buf();
                        let mut all = looks();
                        let Some(l) = own_answer(all.as_mut(), &id, result) else { bail!("{STOPPED}") };
                        l.folder = folder.clone();
                        l.moved += 1;
                        l.said = None;
                    }
                    Outcome::Failed { class: Class::Resource, .. } => bail!("{NO_ANSWER}"),
                    Outcome::Failed { message, .. } => bail!("{}", if message.is_empty() { NO_ANSWER } else { &message }),
                    _ => return seen(&folder, &id, result).await,
                }
            }
            bail!("{NO_ANSWER}")
        }) => d,
        () = stop.notified() => Err(anyhow::anyhow!("{STOPPED}")),
        () = nobody_asks(&id, result) => Err(anyhow::anyhow!("{STOPPED}")),
    };
    if let Some(mut c) = child {
        // Its own temporary files, when it did not come to deleting them.
        if c.kill().await.is_ok() {
            let _ = tokio::task::spawn_blocking(look::sweep).await;
        }
    }
    away.end().await;
    drop(turn);
    let mut all = looks();
    let Some(l) = own_answer(all.as_mut(), &id, result) else { return };
    l.works = None;
    if let (Err(e), None) = (done, &l.ended) {
        l.ended = Some(format!("{e:#}"));
    }
}

const NO_ANSWER: &str = "the program that reads the data ended without an answer; it may have needed too much memory";

fn own_answer<'a>(all: Option<&'a mut Looks>, id: &str, result: u64) -> Option<&'a mut Look> {
    all?.get_mut(id).filter(|l| l.result == result)
}

/// Wait in line for a machine.
async fn find_place(scheduler: &Scheduler, fleet: &Arc<scheduler::fleet::Fleet>, id: &str, result: u64) -> Place {
    let _waits = InLine::new(id, result);
    let own = format!("{id}/{result}");
    loop {
        let first = line().first().is_some_and(|w| (w.0.as_str(), w.1) == (id, result));
        let found = if first {
            scheduler.place_query(fleet, &own)
        } else {
            fleet.waits(&own);
            Err(None)
        };
        if let Some(l) = own_answer(looks().as_mut(), id, result) {
            match &found {
                Ok(p) => (l.machine, l.held) = (p.name.clone(), None),
                Err(why) => l.held.clone_from(why),
            }
        }
        if let Ok(p) = found {
            return p;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A query on another machine. Nobody else may write into the folder before it has ended.
#[derive(Default)]
struct Away(Option<(Arc<Progress>, tokio::task::JoinHandle<Outcome>)>);

impl Away {
    async fn run(&mut self, root: &Path, ask: &Ask, place: Place, (id, result): (&str, u64)) -> Result<Outcome> {
        let env = ir::defaults::environment(root).map_err(|e| anyhow::anyhow!(e))?;
        let ask = for_others(root, serde_json::to_value(ask)?);
        let live = Arc::<Progress>::default();
        let l = live.clone();
        let id = id.to_string();
        let tell = move |text: &str| {
            if let (Ok(s), Some(l)) = (serde_json::from_str(text), own_answer(looks().as_mut(), &id, result)) {
                l.said = Some(s);
            }
        };
        let (_, job) = self.0.insert((live, tokio::task::spawn_blocking(move || place.look(ask, env, &l, &tell))));
        let ended = job.await;
        self.0 = None;
        Ok(ended?)
    }

    async fn end(self) {
        if let Some((live, job)) = self.0 {
            live.stop();
            let _ = job.await;
        }
    }
}

/// The project folder can have another path on another machine.
fn for_others(root: &Path, mut ask: Value) -> Value {
    let real = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    let inside = |v: &mut Value| {
        if let Some(rest) = v.as_str().map(Path::new).and_then(|p| p.strip_prefix(root).or_else(|_| p.strip_prefix(&real)).ok()) {
            *v = rest.to_string_lossy().replace('\\', "/").into();
        }
    };
    inside(&mut ask["dir"]);
    for k in ["file", "path"] {
        if let Some(v) = ask["what"].get_mut(k) {
            inside(v);
        }
    }
    ask
}

/// A network disk can show a file a moment later than the machine that wrote it.
async fn seen(folder: &Arc<Folder>, id: &str, result: u64) -> Result<()> {
    let Some(s) = own_answer(looks().as_mut(), id, result).and_then(|l| l.said.clone()).filter(|s| s.rows() > 0) else { return Ok(()) };
    for _ in 0..300 {
        let (f, s) = (folder.clone(), s.clone());
        if tokio::task::spawn_blocking(move || look::page(f.path(), &s, s.rows() - 1, 1)).await?.is_ok() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("the Worker has read the rows, but they are not in the project folder; is it the same folder on both machines?")
}

async fn nobody_asks(id: &str, result: u64) {
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        if looks().as_ref().and_then(|a| a.get(id)).is_none_or(|l| l.result != result || l.used.elapsed() > NOBODY) {
            return;
        }
    }
}

/// Delete what is not needed any more, and see how much the answer may take.
async fn make_room(id: &str, folder: &Arc<Folder>, ask: &mut Ask, taken: &Taken) -> Result<()> {
    let f = folder.clone();
    let stay: HashSet<String> = taken.lock().unwrap_or_else(|e| e.into_inner()).iter().cloned().collect();
    // Longest unused first.
    let mut others: Vec<_> = looks().iter().flatten().filter(|(i, _)| *i != id).map(|(i, l)| (l.used, l.works.is_none(), i.clone(), l.folder.clone())).collect();
    others.sort_by_key(|o| o.0);
    let left = tokio::task::spawn_blocking(move || -> Result<u64> {
        // Earlier answers, and nodes that were not read to their end. Nodes that were are used again.
        for e in std::fs::read_dir(f.path())?.flatten() {
            if !e.path().join("kept.json").exists() && !stay.contains(&*e.file_name().to_string_lossy()) {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
        let own = f.size();
        let mut all = own + others.iter().map(|o| o.3.size()).sum::<u64>();
        for (used, idle, id, folder) in others {
            if all + MOST_BYTES.saturating_sub(own) <= ALL_BYTES {
                break;
            }
            if idle && used.elapsed() > IDLE {
                all -= folder.size();
                if let Some(a) = looks().as_mut() {
                    a.remove(&id);
                }
            }
        }
        Ok(MOST_BYTES.saturating_sub(own).min(ALL_BYTES.saturating_sub(all)))
    })
    .await??;
    ask.most_bytes = left;
    Ok(())
}

async fn run(root: &Path, ask: &Ask, child: &mut Option<Child>) -> Result<()> {
    let mut program = Command::from(scheduler::program::at_low_priority(&scheduler::program::this_program()?));
    let child = child.insert(program
        .arg("look")
        .arg("--project")
        .arg(root)
        .current_dir(root)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("the program that reads the data could not be started")?);
    // Kept open: the program ends when this one is gone.
    let mut input = child.stdin.take().context("no input")?;
    let mut err = child.stderr.take().context("no output")?;
    let mut request = serde_json::to_vec(ask)?;
    request.push(b'\n');
    // A program that ended early says why itself.
    let _ = input.write_all(&request).await;
    let _ = input.flush().await;
    let mut wrong = Vec::new();
    err.read_to_end(&mut wrong).await?;
    let ended = child.wait().await?;
    drop(input);
    if !ended.success() {
        let text = String::from_utf8_lossy(&wrong);
        let text = text.trim().trim_start_matches("Error: ");
        bail!("{}", if text.is_empty() { NO_ANSWER } else { text });
    }
    Ok(())
}

async fn rows(root: &Path, r: RowsReq, sight: Sight, me: Option<&str>) -> Result<Value> {
    let (folder, works, away, said, ended, on) = {
        let mut all = looks();
        let Some(l) = own(all.as_mut(), &r.id, root, sight, me) else {
            bail!("these rows were deleted, because nobody looked at them for a while; read them again");
        };
        if l.result != r.result {
            bail!("a newer question has replaced this one");
        }
        l.used = Instant::now();
        (l.folder.clone(), l.works.is_some(), l.works.is_some() && !l.machine.is_empty(), l.said.clone(), l.ended.clone(), json!({ "machine": l.machine, "moved": l.moved, "held": l.held }))
    };
    let (s, page) = tokio::task::spawn_blocking(move || -> Result<_> {
        let s = match said {
            Some(s) => s,
            // The file of a Worker can be ahead of what it has told; then the answer would be complete
            // now and not a moment later.
            None if away => Default::default(),
            None => look::status(folder.path(), &format!("r{}", r.result))?.unwrap_or_default(),
        };
        let mut page = look::page(folder.path(), &s, r.from, r.count.min(MOST_ROWS));
        // As in `seen`.
        for _ in 0..20 {
            if page.is_ok() || !folder.path().to_string_lossy().contains(look::SHARED) {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
            page = look::page(folder.path(), &s, r.from, r.count.min(MOST_ROWS));
        }
        Ok((s, page?))
    })
    .await??;
    let stopped = ended.as_deref() == Some(STOPPED) && !s.done;
    let error = s.error.clone().or(ended.filter(|_| !stopped && !s.done));
    // It may hold a value of any column, unless it is only about the SELECT.
    let error = error.map(|e| if s.covered { e } else { sight.words::<()>(Err(anyhow::anyhow!(e))).unwrap_err().to_string() });
    Ok(json!({
        "columns": page.columns, "rows": page.rows, "total": s.rows(),
        "done": !works || s.done, "stopped": stopped, "error": error, "notes": s.notes,
        "on": on, "waiting": line().iter().position(|w| (&w.0, w.1) == (&r.id, r.result)).map(|n| n + 1), "shown": s.shown, "outputs": s.outputs, "read_at": s.read_at, "step": s.step, "read": s.read,
    }))
}

/// The rows of an answer as one file: its name, its type and its pieces as they are made.
pub async fn download(root: &Path, query: &HashMap<String, String>, sight: Sight, me: Option<&str>) -> Result<(String, &'static str, mpsc::Receiver<std::io::Result<Vec<u8>>>)> {
    let text = |k: &str| query.get(k).map(String::as_str).unwrap_or_default();
    let (ending, kind) = match text("format") {
        "csv" => ("csv", "text/csv; charset=utf-8"),
        "parquet" => ("parquet", "application/octet-stream"),
        other => bail!("the format is csv or parquet, not '{other}'"),
    };
    let result: u64 = text("result").parse().context("which answer?")?;
    let to = format!("r{result}");
    let (folder, called, said, stays) = {
        let mut all = looks();
        // What is in the folder is covered already as far as this person may see it.
        let Some(l) = own(all.as_mut(), text("id"), root, sight, me).filter(|l| l.result == result) else {
            bail!("these rows were deleted or replaced by those of a newer question; read them again");
        };
        l.used = Instant::now();
        (l.folder.clone(), l.called.clone(), l.said.clone(), Stays::new(&l.taken, &to))
    };
    let s = match said {
        Some(s) => s,
        None => look::status(folder.path(), &to)?.unwrap_or_default(),
    };
    if !s.done || s.error.is_some() {
        bail!("only an answer that is complete can be downloaded");
    }
    let (send, take) = mpsc::channel(4);
    tokio::task::spawn_blocking(move || {
        let _stays = stays;
        let mut out = std::io::BufWriter::with_capacity(256 * 1024, Pieces(send.clone()));
        let done = look::export(folder.path(), &s, ending == "parquet", &mut out).and_then(|()| Ok(std::io::Write::flush(&mut out)?));
        if let Err(e) = done {
            let _ = send.blocking_send(Err(std::io::Error::other(format!("{e:#}"))));
        }
    });
    Ok((format!("{called}.{ending}"), kind, take))
}

/// Names of what a download is about, for the records.
pub fn about(id: &str) -> String {
    looks().as_ref().and_then(|a| a.get(id)).map(|l| l.about.clone()).unwrap_or_default()
}

/// Keeps an answer from being deleted while it is downloaded.
struct Stays(Taken, String);

impl Stays {
    fn new(taken: &Taken, to: &str) -> Self {
        taken.lock().unwrap_or_else(|e| e.into_inner()).push(to.to_string());
        Self(taken.clone(), to.to_string())
    }
}

impl Drop for Stays {
    fn drop(&mut self) {
        let mut all = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(i) = all.iter().position(|t| *t == self.1) {
            all.remove(i);
        }
    }
}

struct Pieces(mpsc::Sender<std::io::Result<Vec<u8>>>);

impl std::io::Write for Pieces {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.blocking_send(Ok(b.to_vec())).map_err(|_| std::io::ErrorKind::BrokenPipe)?;
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Delete what nobody looks at any more.
async fn tidy() {
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
        let mut all = looks();
        let Some(a) = all.as_mut() else { return };
        a.retain(|_, l| l.used.elapsed() < UNUSED);
        if a.is_empty() {
            *all = None;
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_in_the_project_are_told_without_the_place_of_the_project() {
        let t = tempfile::tempdir().unwrap();
        let real = t.path().canonicalize().unwrap();
        let ask = json!({ "dir": t.path().join(".clearpipe/looks/a"), "what": { "kind": "step", "file": real.join("pipelines/p.pipe.md"), "target": "/x" } });
        let v = for_others(t.path(), ask);
        assert_eq!((&v["dir"], &v["what"]["file"], &v["what"]["target"]), (&json!(".clearpipe/looks/a"), &json!("pipelines/p.pipe.md"), &json!("/x")));
        let v = for_others(t.path(), json!({ "dir": "/y", "what": { "kind": "output", "path": "/elsewhere/o.csv" } }));
        assert_eq!(v["what"]["path"], "/elsewhere/o.csv");
    }
}
