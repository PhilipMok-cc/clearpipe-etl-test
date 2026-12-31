//! Doing one job. The master only decides what to run and when; a worker on another machine can
//! later stand behind the same [`Runner`] interface.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use engine::runner::{changes_at_once, publish_run, stage_pipeline};
use engine::{EngineConfig, NodeTime, Progress};
use ir::{IrError, PipelineIR, ResolvedParams, StageKind};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub use connectors::script::Script;
pub(crate) use connectors::script::problem;
use connectors::script::TRY_AGAIN;

use crate::fleet::{Errand, Fleet};
use crate::program;

/// Decides whether a failure is worth another try.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Class {
    /// Machine, network or service trouble: retried automatically.
    Machine,
    /// Out of memory: retried once with more.
    Resource,
    /// The data is wrong. Trying again gives the same answer.
    Data,
    /// The pipeline or its settings are wrong.
    Config,
    /// A script ended with an error; only its author knows whether another try helps.
    Command,
    /// It may already have taken effect, so a person has to look first.
    Unsure,
    /// Waited longer than allowed.
    Late,
    /// A person stopped it.
    Stopped,
    /// Not recognised: retried once.
    Unknown,
}

impl Class {
    pub fn key(self) -> &'static str {
        match self {
            Self::Machine => "machine",
            Self::Resource => "resource",
            Self::Data => "data",
            Self::Config => "config",
            Self::Command => "command",
            Self::Unsure => "unsure",
            Self::Late => "late",
            Self::Stopped => "stopped",
            Self::Unknown => "unknown",
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        use Class::*;
        [Machine, Resource, Data, Config, Command, Unsure, Late, Stopped, Unknown].into_iter().find(|c| c.key() == key)
    }

    pub fn text(self) -> &'static str {
        match self {
            Self::Machine => "Machine or network problem",
            Self::Resource => "Not enough memory",
            Self::Data => "Problem in the data",
            Self::Config => "Problem in the settings",
            Self::Command => "The command reported a failure",
            Self::Unsure => "It may have taken effect; someone must check",
            Self::Late => "Waited too long",
            Self::Stopped => "Stopped by hand",
            Self::Unknown => "Unknown problem",
        }
    }

    /// Automatic retries allowed for this kind of failure.
    pub fn retries(self, wanted: u32) -> u32 {
        match self {
            Self::Machine => wanted,
            Self::Resource | Self::Unknown => wanted.min(1),
            Self::Data | Self::Config | Self::Command | Self::Unsure | Self::Late | Self::Stopped => 0,
        }
    }
}

pub struct Call {
    pub method: String,
    pub url: String,
    /// Taken from the environment just before the call; never stored.
    pub token: Option<String>,
    pub request_id: String,
    pub body: Value,
    pub repeatable: bool,
    /// `no`, `callback` or `poll`.
    pub wait: String,
    pub poll: Option<String>,
}

pub enum Work {
    Pipeline { ir: Box<PipelineIR>, resolved: Box<ResolvedParams>, mem_mb: usize },
    /// A pipeline in a program of its own: this executable, in this project.
    Apart(Box<program::Apart>),
    /// The same on another machine.
    Elsewhere { fleet: Arc<Fleet>, worker: String, errand: Box<Errand> },
    /// Old and new next to each other, for one day.
    Compare { design: PathBuf, env: String, what: program::Compare, mem_mb: usize },
    Command { script: Box<Script>, log: PathBuf, repeatable: bool },
    Call(Call),
    Poll { url: String, token: Option<String>, request_id: String },
}

pub struct Task {
    pub batch_id: i64,
    pub job_id: String,
    pub attempt: i64,
    pub timeout: Option<Duration>,
    /// The runner reports how far it is here, and looks here whether it should stop.
    pub live: Arc<Progress>,
    pub work: Work,
}

/// What a job took, to know next time what it needs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Usage {
    /// The most memory at any time; 0 when nobody knows.
    pub peak_mb: u64,
    /// What went to disk because the memory was too small.
    pub disk_mb: u64,
    /// Its limit; 0 for none of its own.
    pub limit_mb: u64,
    /// Cores in use on average, and those of the machine.
    pub cores: f32,
    pub had_cores: usize,
    /// The files it read, unpacked; 0 when nobody knows.
    pub source_mb: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Outcome {
    Done {
        rows: Option<i64>,
        run_id: Option<String>,
        audit: Option<String>,
        message: Option<String>,
        /// How long each node of a pipeline took.
        #[serde(default)]
        nodes: Vec<NodeTime>,
        /// The checks that did not pass but only warn. They are in `message` too.
        #[serde(default)]
        unmet: Vec<String>,
        /// What a pipeline in a program of its own took of the machine.
        #[serde(default)]
        usage: Option<Usage>,
    },
    /// The other side has the request and is still working on it.
    Waiting { poll_url: Option<String> },
    Failed { class: Class, message: String },
}

impl Outcome {
    pub fn done() -> Self {
        Self::Done { rows: None, run_id: None, audit: None, message: None, nodes: Vec::new(), unmet: Vec::new(), usage: None }
    }

    pub fn failed(class: Class, message: impl Into<String>) -> Self {
        Self::Failed { class, message: message.into() }
    }
}

pub trait Runner: Send + Sync + 'static {
    /// Runs on its own thread. `phase` records how far the job got, which decides what is safe to
    /// do if this machine stops half way.
    fn run(&self, task: Task, phase: &dyn Fn(&str)) -> Outcome;
}

/// Runs everything on this machine.
pub struct LocalRunner;

impl Runner for LocalRunner {
    fn run(&self, task: Task, phase: &dyn Fn(&str)) -> Outcome {
        let (timeout, live) = (task.timeout, task.live);
        let run = || match task.work {
            Work::Pipeline { ir, resolved, mem_mb } => run_pipeline(&ir, &resolved, mem_mb, timeout, live, phase),
            Work::Apart(job) => job.run(&live, phase),
            Work::Elsewhere { fleet, worker, errand } => fleet.run(&worker, *errand, &live, phase),
            Work::Compare { design, env, what, mem_mb } => {
                phase("computing");
                comparison(&design, &env, &what, mem_mb, timeout, live)
            }
            Work::Command { script, log, repeatable } => {
                phase("command");
                command(&script, &log, repeatable, timeout, &live)
            }
            Work::Call(c) => {
                phase("calling");
                call(&c)
            }
            Work::Poll { url, token, request_id } => poll(&url, token.as_deref(), &request_id),
        };
        catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|p| {
            let text = p.downcast_ref::<String>().cloned().or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()));
            Outcome::failed(Class::Unknown, format!("the program stopped unexpectedly: {}", text.unwrap_or_default()))
        })
    }
}

/// `publishing` when the pipeline may be run again after a stop at an unknown point, `appending`
/// when that could change a table twice: added rows, or someone's own SQL. Files, `truncate`,
/// `replace`, `merge` and `update` end up the same however often they run; a mode not known here counts as unsafe.
pub fn publish_phase(ir: &PipelineIR) -> &'static str {
    let unsafe_again = ir.stages.values().any(|s| match &s.kind {
        StageKind::SinkDb { mode, pre_sql, post_sql, .. } => {
            !matches!(mode.as_str(), "truncate" | "replace" | "merge" | "update") || !pre_sql.is_empty() || !post_sql.is_empty()
        }
        StageKind::SourceDb { pre_sql, post_sql, .. } => !pre_sql.is_empty() || !post_sql.is_empty(),
        StageKind::ExecDb { .. } => true,
        _ => false,
    });
    if unsafe_again { "appending" } else { "publishing" }
}

/// `computing` when everything before publishing is undone by a stop, `changing` when the pipeline
/// has SQL that its database makes permanent at once.
pub fn computing_phase(ir: &PipelineIR, resolved: &ResolvedParams) -> &'static str {
    if changes_at_once(ir, resolved) { "changing" } else { "computing" }
}

fn run_pipeline(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    mem_mb: usize,
    timeout: Option<Duration>,
    live: Arc<Progress>,
    phase: &dyn Fn(&str),
) -> Outcome {
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => return Outcome::failed(Class::Machine, e.to_string()),
    };
    let cfg = EngineConfig { memory_limit_mb: mem_mb, progress: Arc::clone(&live), ..Default::default() };
    let before = computing_phase(ir, resolved);
    let out = rt.block_on(async {
        phase(before);
        // Only this part is interrupted. Publishing is short, and stopping half way helps nobody.
        let staged = tokio::select! {
            r = stage_pipeline(ir, resolved, &cfg) => r,
            () = stop_asked(&live) => return stopped(before),
            () = tokio::time::sleep(timeout.unwrap_or(Duration::MAX)) => {
                let at = live.snapshot();
                return Outcome::failed(
                    Class::Late,
                    format!("Ran longer than timeout and was stopped; nothing was published. It was at step {}/{} {}", at.step, at.steps, at.stage),
                );
            }
        };
        let staged = match staged {
            Ok(s) => s,
            Err(_) if live.stopped() => return stopped(before),
            Err(e) => return failure(&e),
        };
        phase(publish_phase(ir));
        // From here on nobody can ask for it any more, but they could until the phase was on record.
        if live.stopped() {
            return stopped(before);
        }
        match publish_run(ir, resolved, &cfg, staged).await {
            Err(e) => failure(&e),
            Ok(s) => {
                let unmet: Vec<String> =
                    s.contracts.iter().filter(|c| !c.passed).map(|c| format!("RECONCILIATION_CONTRACT_FAILED [{}]: {} (only a warning)", c.id, c.message)).collect();
                let notes: Vec<&str> = unmet.iter().chain(&s.warnings).map(String::as_str).collect();
                Outcome::Done {
                    rows: Some(s.sinks.iter().map(|x| x.rows as i64).sum()),
                    run_id: Some(s.run_id),
                    audit: s.audit_bundle_path,
                    message: (!notes.is_empty()).then(|| notes.join("; ")),
                    nodes: s.nodes,
                    unmet,
                    usage: Some(Usage { disk_mb: s.on_disk as u64 >> 20, limit_mb: mem_mb as u64, ..Usage::default() }),
                }
            }
        }
    });
    rt.shutdown_background();
    match out {
        Outcome::Failed { class, message } if before == "changing" && class.retries(1) > 0 => {
            Outcome::failed(Class::Unsure, format!("{message}. The pipeline has SQL that takes effect at once and cannot be undone"))
        }
        out => out,
    }
}

/// A difference that nobody has explained does not fail the job: the other days have to go on, and
/// whoever is told about failures hears of it in any case. Data that cannot be read does fail it.
fn comparison(design: &Path, env: &str, what: &program::Compare, mem_mb: usize, timeout: Option<Duration>, live: Arc<Progress>) -> Outcome {
    let run = || -> anyhow::Result<Outcome> {
        let defaults = ir::ProjectDefaults::load_from_dir(design)?;
        let place = compare::Place { design, defaults: &defaults, env };
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
        let done = rt.block_on(async {
            tokio::select! {
                r = compare::run(place, &what.id, what.day, Arc::clone(&live), mem_mb) => Some(r),
                () = tokio::time::sleep(timeout.unwrap_or(Duration::MAX)) => None,
            }
        });
        rt.shutdown_background();
        let f = match done {
            None => return Ok(Outcome::failed(Class::Late, "The comparison ran longer than timeout and was stopped")),
            Some(Err(_)) if live.stopped() => return Ok(Outcome::failed(Class::Stopped, "There is no result")),
            Some(r) => r?,
        };
        if let Some(e) = &f.error {
            return Ok(Outcome::failed(classify(&anyhow::anyhow!("{e}")), e));
        }
        let v = f.judge(&place.kept(&what.id)?.explained()?);
        let mut unmet = Vec::new();
        if !f.missing.is_empty() || !f.extra.is_empty() {
            let columns: Vec<&str> = f.missing.iter().chain(&f.extra).map(String::as_str).collect();
            unmet.push(format!("Old and new do not have the same columns; only one side has: {}", columns.join(", ")));
        }
        if v.unexplained_rows > 0 {
            unmet.push(format!("Old and new differ in {} rows that nobody has explained (old {} rows, new {} rows)", v.unexplained_rows, f.old_rows, f.new_rows));
        }
        let mut notes = unmet.clone();
        if v.explained_rows > 0 {
            notes.push(format!("{} rows have only differences that are explained", v.explained_rows));
        }
        Ok(Outcome::Done {
            rows: Some(f.new_rows as i64),
            run_id: None,
            audit: None,
            message: (!notes.is_empty()).then(|| notes.join("; ")),
            nodes: Vec::new(),
            unmet,
            usage: None,
        })
    };
    run().unwrap_or_else(|e| failure(&e))
}

/// The run looks at the request itself with every batch of rows; this is for when it waits for a
/// database.
async fn stop_asked(live: &Progress) {
    while !live.stopped() {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn stopped(before: &str) -> Outcome {
    let left = if before == "changing" { "Nothing was published, but SQL that took effect at once cannot be undone" } else { "Nothing was published" };
    Outcome::failed(Class::Stopped, left)
}

fn failure(e: &anyhow::Error) -> Outcome {
    Outcome::failed(classify(e), format!("{e:#}"))
}

/// What the error number of a database says. `None` when there is no number.
fn database_error(text: &str) -> Option<Class> {
    let number = |before: &str, digits: usize| {
        text.match_indices(before).find_map(|(i, _)| text[i + before.len()..].get(..digits)?.parse::<u32>().ok())
    };
    let class = |n: u32, machine: &[u32], data: &[u32], config: &[u32]| match n {
        n if machine.contains(&n) => Class::Machine,
        n if data.contains(&n) => Class::Data,
        n if config.contains(&n) => Class::Config,
        _ => Class::Unknown,
    };
    // PostgreSQL and MySQL.
    if let Some(state) = text.split("SQLSTATE ").nth(1).and_then(|t| t.get(..5)) {
        match &state[..2] {
            // Connection, resources, deadlock, lock timeout, shutdown.
            "08" | "53" | "40" | "55" | "57" | "58" => return Some(Class::Machine),
            "22" | "23" => return Some(Class::Data),
            "28" | "3D" | "42" => return Some(Class::Config),
            _ => {}
        }
    }
    if let Some(n) = number("ORA-", 5) {
        return Some(class(
            n,
            // Deadlock, busy, sessions used up, starting or stopping, listener, connection lost.
            &[18, 20, 54, 60, 1012, 1033, 1034, 1089, 1090, 3113, 3114, 3135, 8177, 12170, 12514, 12528, 12537, 12541, 30006],
            &[1, 1400, 1407, 1426, 1438, 1476, 1722, 1839, 1843, 1858, 1861, 2290, 2291, 2292, 12899],
            &[900, 903, 904, 907, 911, 913, 923, 933, 936, 942, 1017, 1031, 1950, 6550, 12154, 12505, 28000, 28001],
        ));
    }
    // Db2: SQL0803N, or SQL30081N with five digits.
    let db2 = text.match_indices("SQL").find_map(|(i, _)| {
        let rest = &text[i + 3..];
        let end = rest.find(|c: char| !c.is_ascii_digit())?;
        (end >= 4 && rest[end..].starts_with('N')).then(|| rest[..end].parse::<u32>().ok())?
    });
    if let Some(n) = db2 {
        return Some(class(
            n,
            &[904, 911, 913, 964, 1032, 1040, 1224, 30081],
            &[302, 407, 413, 433, 530, 531, 532, 545, 802, 803],
            &[104, 204, 206, 551, 552, 805, 1013, 1060, 30082],
        ));
    }
    // SQL Server, and MySQL where the state says nothing.
    let end = text.split("(error ").nth(1)?;
    let n = end[..end.find(|c: char| !c.is_ascii_digit())?].parse().ok()?;
    Some(class(
        n,
        &[701, 1020, 1205, 1222, 3960, 9002, 10928, 10929, 40197, 40501, 40613],
        &[220, 232, 245, 515, 547, 2601, 2627, 2628, 8115, 8134, 8152],
        &[102, 156, 207, 208, 229, 230, 262, 4060, 18456, 18470, 18487, 18488],
    ))
}

/// Did another transaction get in the way? The same work is likely to succeed when it is done again.
/// A key that is there already may have been added by somebody else a moment ago.
pub fn is_conflict(e: &anyhow::Error) -> bool {
    let text = format!("{e:#}");
    let marks = [
        "SQLSTATE 40001", "SQLSTATE 40P01", "SQLSTATE 23505", "(error 1020,", "(error 1205", "(error 1213,", "(error 1062,",
        "(error 3960", "(error 2601", "(error 2627", "ORA-00060", "ORA-08177", "ORA-00001", "SQL0911N", "SQL0913N", "SQL0803N",
    ];
    marks.iter().any(|m| text.contains(m))
}

/// The engine reports most problems as text that starts with a code, so this reads the text.
pub fn classify(e: &anyhow::Error) -> Class {
    let text = format!("{e:#}");
    let has = |words: &[&str]| words.iter().any(|w| text.contains(w));
    if has(&["PARTIAL_PUBLISH", "outputs were published"]) {
        return Class::Unsure;
    }
    if has(&["SCD2_BUSY", "KEY_MAP_BUSY", "SEND_BUSY", "NO_TOKEN:"]) {
        return Class::Machine;
    }
    if has(&["Resources exhausted", "ResourcesExhausted", "out of memory"]) {
        return Class::Resource;
    }
    if has(&["KEY_TYPE_MISMATCH", "UNION_", "JOIN_CARDINALITY_UNCHECKED", "UNMAPPED_COLUMNS", "KEY_MAP_CHANGED", "LOGIN_REFUSED", "WRONG_SERVER", "SEND_NOT_ACCEPTED", "TOKEN_REFUSED", "REPLACE_TOO_WIDE",
        "authentication failed"])
        || e.chain().any(|c| c.is::<IrError>())
    {
        return Class::Config;
    }
    if has(&[
        "RECONCILIATION_CONTRACT_FAILED", "CIRCUIT_BREAKER", "PREFLIGHT_FAILED", "BAD_SOURCE_ROW", "TRUNCATED_RECORD",
        "TRAILER_COUNT_MISMATCH", "JOIN_CARDINALITY_VIOLATION", "DUPLICATE_KEYS", "NULL_KEYS", "NULL_NOT_ALLOWED",
        "INVALID_", "CSV_PARSE_ERROR", "COPYBOOK_", "COLUMN_COUNT_MISMATCH", "LOOKUP_MISS", "RANGE_OVERLAP", "SCD2_",
        "FSM_MAX_STEPS", "BAD_TARGET_ROW", "UNKNOWN_RECORD_TYPE", "RECORD_TOO_", "WRONG_COUNT", "TRAILER_", "NO_HEADER", "PIVOT_",
        "KEY_", "XML_PARSE_ERROR", "JSON_PARSE_ERROR", "SEVERAL_VALUES", "NOT_A_SINGLE_VALUE", "ROWS_NOT_FOUND",
        "CHECK_FAILED", "STOPPED_BY_RULE", "EMPTY_FILE", "MISSING_COLUMN", "WRONG_FILE", "INCOMPLETE_FILE", "SOAP_FAULT", "NOT_SOAP", "SEND_UNKNOWN", "SEND_REFUSED", "EXCEL_CANNOT_HOLD",
    ]) {
        return Class::Data;
    }
    if let Some(class) = database_error(&text) {
        return class;
    }
    if has(&["does not exist", "has no column '", "files match '"]) {
        return Class::Data;
    }
    for c in e.chain() {
        if let Some(io) = c.downcast_ref::<std::io::Error>() {
            use std::io::ErrorKind::*;
            return match io.kind() {
                NotFound | PermissionDenied | InvalidInput => Class::Config,
                InvalidData => Class::Data,
                _ => Class::Machine,
            };
        }
    }
    let lower = text.to_lowercase();
    if ["connection '", "connection closed", "connection refused", "connection reset", "timed out", "no space left"]
        .iter()
        .any(|w| lower.contains(w))
    {
        return Class::Machine;
    }
    Class::Unknown
}

// ---- a person's own script ----

fn command(script: &Script, log: &Path, repeatable: bool, timeout: Option<Duration>, live: &Progress) -> Outcome {
    let run = || -> anyhow::Result<Outcome> {
        let file = std::fs::File::create(log)?;
        let copy = file.try_clone()?;
        let mut r = script.start(Stdio::null(), Stdio::piped(), Stdio::piped())?;
        let out = r.child.stdout.take().map(|p| script.record(p, file));
        let err = r.child.stderr.take().map(|p| script.record(p, copy));
        let end = timeout.map(|t| Instant::now() + t);
        let ended = loop {
            if let Some(s) = r.ended()? {
                break Ok(s);
            }
            if live.stopped() {
                break Err((Class::Stopped, "The command was stopped. What it had half done is not undone"));
            }
            if end.is_some_and(|e| Instant::now() >= e) {
                break Err((Class::Late, "The command ran longer than timeout and was stopped. What it had half done is not undone"));
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        if ended.is_err() {
            r.stop();
        }
        // Something the script left running may keep the output open; do not wait for that.
        let limit = Instant::now() + Duration::from_secs(2);
        let last = |t: Option<std::thread::JoinHandle<String>>| {
            let t = t?;
            while !t.is_finished() && Instant::now() < limit {
                std::thread::sleep(Duration::from_millis(10));
            }
            t.is_finished().then(|| t.join().ok()).flatten().filter(|x| !x.is_empty())
        };
        let (out, err) = (last(out), last(err));
        let kept = std::fs::metadata(log).is_ok_and(|m| m.len() > 0);
        if !kept {
            let _ = std::fs::remove_file(log);
        }
        let place = if kept { format!("The whole output is in {}", log.display()) } else { String::new() };
        let status = match ended {
            Ok(s) => s,
            Err((class, why)) => return Ok(Outcome::failed(class, [why, &place].join(". ").trim_end_matches('.').to_string())),
        };
        let Some(why) = problem(status) else {
            return Ok(Outcome::Done { rows: None, run_id: None, audit: None, message: kept.then_some(place), nodes: Vec::new(), unmet: Vec::new(), usage: None });
        };
        let class = if repeatable || status.code() == Some(TRY_AGAIN) { Class::Machine } else { Class::Command };
        let said = err.or(out).unwrap_or_else(|| "the command printed nothing".into());
        Ok(Outcome::failed(class, [why, said, place].into_iter().filter(|x| !x.is_empty()).collect::<Vec<_>>().join(". ")))
    };
    run().unwrap_or_else(|e| Outcome::failed(Class::Config, format!("{e:#}")))
}

// ---- outside systems ----

const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_REPLY: u64 = 1024 * 1024;

fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(HTTP_TIMEOUT))
        .timeout_connect(Some(Duration::from_secs(10)))
        .http_status_as_error(false)
        // A redirect would send the token somewhere the schedule does not name.
        .max_redirects(0)
        .max_redirects_will_error(false)
        .build()
        .into()
}

pub(crate) struct Reply {
    pub(crate) status: u16,
    location: Option<String>,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or(Value::Null)
    }

    pub(crate) fn brief(&self) -> String {
        let text: String = self.body.trim().chars().take(300).collect();
        if text.is_empty() { format!("HTTP {}", self.status) } else { format!("HTTP {}: {text}", self.status) }
    }
}

pub(crate) fn send(method: &str, url: &str, token: Option<&str>, request_id: &str, body: &str) -> Result<Reply, ureq::Error> {
    let a = agent();
    let auth = token.map(|t| format!("Bearer {t}"));
    let mut res = if method == "GET" {
        let mut r = a.get(url).header("Idempotency-Key", request_id);
        if let Some(h) = &auth {
            r = r.header("Authorization", h);
        }
        r.call()?
    } else {
        let mut r = if method == "PUT" { a.put(url) } else { a.post(url) };
        r = r.header("Idempotency-Key", request_id).header("Content-Type", "application/json");
        if let Some(h) = &auth {
            r = r.header("Authorization", h);
        }
        r.send(body)?
    };
    let location = res.headers().get("location").and_then(|v| v.to_str().ok()).map(String::from);
    // The status alone already says whether the request was taken.
    let body = res.body_mut().with_config().limit(MAX_REPLY).read_to_string().unwrap_or_default();
    Ok(Reply { status: res.status().as_u16(), location, body })
}

/// Trouble before the request left this machine: the other side cannot have acted on it.
fn never_sent(e: &ureq::Error) -> bool {
    match e {
        ureq::Error::HostNotFound | ureq::Error::ConnectionFailed => true,
        ureq::Error::Timeout(t) => matches!(t, ureq::Timeout::Resolve | ureq::Timeout::Connect),
        ureq::Error::Io(e) => e.kind() == std::io::ErrorKind::ConnectionRefused,
        _ => false,
    }
}

fn call(c: &Call) -> Outcome {
    let repeat = c.repeatable || c.method == "GET";
    let unclear = |why: String| {
        if repeat {
            Outcome::failed(Class::Machine, why)
        } else {
            Outcome::failed(Class::Unsure, format!("{why}. The other side may have handled it; check before you resume"))
        }
    };
    let r = match send(&c.method, &c.url, c.token.as_deref(), &c.request_id, &c.body.to_string()) {
        Ok(r) => r,
        Err(e) if never_sent(&e) => return Outcome::failed(Class::Machine, format!("Cannot reach the other side: {e}")),
        Err(e @ (ureq::Error::BadUri(_) | ureq::Error::Http(_))) => {
            return Outcome::failed(Class::Config, format!("The address or the content is wrong: {e}"))
        }
        Err(e) => return unclear(format!("The other side did not answer: {e}")),
    };
    match r.status {
        200..=299 => {}
        300..=399 => return Outcome::failed(Class::Config, format!("The other side sends us to another address; change call ({})", r.brief())),
        // The other side says it did not take the request.
        408 | 425 | 429 | 503 => return Outcome::failed(Class::Machine, format!("The other side cannot handle it for now ({})", r.brief())),
        401 | 403 | 404 | 405 => return Outcome::failed(Class::Config, format!("The other side refused the request ({})", r.brief())),
        400..=499 => return Outcome::failed(Class::Data, format!("The other side says that the data has a problem ({})", r.brief())),
        _ => return unclear(format!("The other side failed ({})", r.brief())),
    }
    match c.wait.as_str() {
        "callback" => Outcome::Waiting { poll_url: None },
        "poll" => {
            let given = r.json()["status_url"].as_str().map(String::from).or(r.location.clone());
            match c.poll.clone().or(given) {
                Some(u) if same_host(&u, &c.url) || c.poll.is_some() => Outcome::Waiting { poll_url: Some(u) },
                Some(u) => Outcome::failed(Class::Config, format!("The progress address {u} from the other side belongs to another system; write it in poll")),
                None => Outcome::failed(Class::Config, "The other side gave no progress address; write poll in the settings of the job"),
            }
        }
        _ => Outcome::done(),
    }
}

fn same_host(a: &str, b: &str) -> bool {
    let host = |u: &str| u.split('/').take(3).collect::<Vec<_>>().join("/").to_ascii_lowercase();
    host(a) == host(b)
}

fn poll(url: &str, token: Option<&str>, request_id: &str) -> Outcome {
    let again = || Outcome::Waiting { poll_url: Some(url.to_string()) };
    match send("GET", url, token, request_id, "") {
        // Asking again is harmless, so a missed answer only means "not yet".
        Err(_) => again(),
        Ok(r) if r.status == 202 || r.status == 429 || r.status >= 500 => again(),
        Ok(r) if (200..300).contains(&r.status) => finished(&r.json()).unwrap_or_else(again),
        Ok(r) => Outcome::failed(Class::Config, format!("The other side refused to tell the progress ({})", r.brief())),
    }
}

/// Read `{"status": "done" | "failed" | …, "message": …}`. `None` means it is still going.
pub fn finished(v: &Value) -> Option<Outcome> {
    let message = v["message"].as_str().map(String::from);
    match v["status"].as_str().unwrap_or_default() {
        "done" | "ok" | "success" | "succeeded" | "completed" => {
            Some(Outcome::Done { rows: v["rows"].as_i64(), run_id: None, audit: None, message, nodes: Vec::new(), unmet: Vec::new(), usage: None })
        }
        "failed" | "error" | "rejected" => {
            Some(Outcome::failed(Class::Data, format!("The other side says it failed: {}", message.unwrap_or_else(|| json!(v).to_string()))))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;

    #[test]
    fn failures_are_told_apart() {
        let c = |t: &str| classify(&anyhow!(t.to_string()).context("sink 's'"));
        // Trying again does not make a file better.
        for t in ["CHECK_FAILED: 'a.csv' does not meet", "EMPTY_FILE: 'a.csv'", "MISSING_COLUMN: 'a.csv'", "WRONG_FILE: a.csv", "INCOMPLETE_FILE: 'a'", "SOAP_FAULT: s:Server: no", "NOT_SOAP: x", "writing 'a.xlsx': EXCEL_CANNOT_HOLD: row 1, column 'pd': 0.1234567890123456"] {
            assert_eq!(c(t), Class::Data, "{t}");
        }
        assert_eq!(c("REPLACE_TOO_WIDE: keys"), Class::Config);
        assert_eq!(c("RECONCILIATION_CONTRACT_FAILED [x]: 1 != 2"), Class::Data);
        assert_eq!(c("CSV '/a.csv' has no column 'id' (header: x)"), Class::Data);
        // A file that is not there is the same with its whole name and with `*`, here and on a server.
        for t in ["source file 'in/a.csv' does not exist", "no source files match 'in/a*.csv'; a schedule", "reading bank:in/a*.csv: no files match 'in/a*.csv'", "reading bank:in/a.csv: 'in/a.csv' does not exist"] {
            assert_eq!(c(t), Class::Data, "{t}");
        }
        assert_eq!(c("Resources exhausted: Failed to allocate"), Class::Resource);
        assert_eq!(c("KEY_TYPE_MISMATCH: 'a'"), Class::Config);
        assert_eq!(c("PARTIAL_PUBLISH: committing connection 'x' failed"), Class::Unsure);
        assert_eq!(c("connection 'dwh' (h:5432/d): error connecting"), Class::Machine);
        assert_eq!(c("connection 'dwh' (h:5432/d): password authentication failed"), Class::Config);
        let sql = |code: &str| c(&format!("connection 'dwh' (h:5432/d): text (SQLSTATE {code})"));
        assert_eq!([sql("40P01"), sql("23505"), sql("42P01")], [Class::Machine, Class::Data, Class::Config]);
        for (text, class) in [
            ("ORA-00060: deadlock detected", Class::Machine),
            ("ORA-00001: unique constraint (A.B) violated", Class::Data),
            ("ORA-01017: invalid username/password", Class::Config),
            ("SQL0911N The current transaction has been rolled back", Class::Machine),
            ("SQL0803N One or more values are not valid", Class::Data),
            ("SQL30082N Security processing failed", Class::Config),
            ("Transaction was deadlocked (error 1205)", Class::Machine),
            ("Violation of UNIQUE KEY (error 2627)", Class::Data),
            ("Login failed for user (error 18456)", Class::Config),
            ("Duplicate entry (error 1062, SQLSTATE 23000)", Class::Data),
            ("Lock wait timeout exceeded (error 1205, SQLSTATE HY000)", Class::Machine),
        ] {
            assert_eq!(c(&format!("connection 'dwh' (h:1/d): {text}")), class, "{text}");
        }
        assert_eq!(c("SCD2_BUSY: another run has used it"), Class::Machine);
        assert_eq!(c("SCD2_RERUN_INCOMPLETE: 5 of the 9 keys"), Class::Data);
        assert_eq!(c("something else"), Class::Unknown);
        assert_eq!(c("connection 'crm': TOKEN_REFUSED: https://x/token gives no token: invalid_client"), Class::Config);
        assert_eq!(c("NO_TOKEN: https://x/token gives no token now: the server answers 503"), Class::Machine);
        let io = |k| classify(&anyhow::Error::from(std::io::Error::from(k)).context("reading"));
        assert_eq!(io(std::io::ErrorKind::NotFound), Class::Config);
        assert_eq!(io(std::io::ErrorKind::Interrupted), Class::Machine);
    }

    /// The tables are already committed then, so another run would add the rows again.
    #[test]
    fn a_problem_after_publishing_is_not_retried() {
        let full = anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::StorageFull));
        assert_eq!(classify(&full), Class::Machine);
        let e = full.context("outputs were published, but the audit bundle could not be written");
        assert_eq!(classify(&e), Class::Unsure);
    }

    #[test]
    fn retries_follow_the_kind_of_failure() {
        assert_eq!([Class::Machine, Class::Resource, Class::Data, Class::Unsure].map(|c| c.retries(3)), [3, 1, 0, 0]);
        assert_eq!(Class::Unknown.retries(0), 0);
    }
}
