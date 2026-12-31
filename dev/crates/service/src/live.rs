//! A service that is ready to be called: the compiled file, its parameters and what all calls share.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use chrono::{NaiveDate, Utc};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Field, Schema};
use engine::convert::field_type_to_arrow;
use engine::runner::call::{call, prepare, reads_elsewhere, shared_files, without_writes, Reply, Shared};
use engine::{output_types, param_texts, EngineConfig, Progress};
use ir::{compile_outline, compile_pipeline, resolve_params, FlowInput, KafkaServer, PipelineIR, ProjectDefaults, ResolvedParams, StageKind};
use pipemd::parse_pipe_md;
use scheduler::calendar::load_calendars;
use scheduler::runner::{classify, is_conflict, Class};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use crate::arrive;
use crate::def::{self, From, Service, Topics};
use crate::form::{Body, Form};
use crate::json::{read_body, write_outputs, Refused};
use crate::mapping::{self, sample_of, Leftover, Maps, Placed};
use crate::settings::Settings;

/// Calls that wait for their turn, for each one that is being computed.
const WAITING_PER_RUNNING: usize = 4;
/// Calls that change the same rows at the same time get in each other's way.
const CONFLICT_RETRIES: u64 = 4;
const MIN_KEY_LENGTH: usize = 16;

/// The answer to a call.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    pub status: u16,
    /// `ok`, or what went wrong in one word.
    pub code: String,
    /// JSON; [`Form::write`] makes of it what the caller gets.
    pub body: Vec<u8>,
    pub form: Form,
    /// For the people who run the service, not for the caller.
    pub detail: Option<String>,
}

impl Answer {
    pub fn error(status: u16, code: &str, message: &str) -> Self {
        let body = serde_json::json!({ "error": { "code": code, "message": message } });
        Self { status, code: code.to_string(), body: body.to_string().into_bytes(), form: Form::Json, detail: None }
    }
}

impl std::convert::From<Refused> for Answer {
    fn from(r: Refused) -> Self {
        Self::error(400, r.code, &r.message)
    }
}

#[derive(Debug)]
pub struct Live {
    pub service: Service,
    pub ir: PipelineIR,
    pub inputs: Vec<Placed>,
    pub resolved: ResolvedParams,
    pub shared: Shared,
    pub loaded_at: SystemTime,
    /// How the files looked that this was made from.
    pub stamp: Stamp,
    keys: Vec<(String, [u8; 32])>,
    cfg: EngineConfig,
    zone: chrono_tz::Tz,
    running: Semaphore,
    waiting: Semaphore,
    refresh_at: Option<Instant>,
}

/// Take a body apart. Messages of Kafka are not XML.
fn read(s: &Service, body: &[u8], content_type: Option<&str>) -> (Form, Result<Body, Refused>) {
    match s.from {
        From::Kafka => (Form::Json, read_body(body).map(Body::json)),
        _ => Form::read(body, content_type),
    }
}

fn zone(name: &str) -> Result<chrono_tz::Tz> {
    name.parse().ok().with_context(|| format!("unknown time zone “{name}”"))
}

/// Files with their time and size.
pub type Stamp = Vec<(PathBuf, Option<(SystemTime, u64)>)>;

/// The day a service works with: today, or the last business day before it.
pub fn biz_date(root: &Path, s: &Service, defaults: &ProjectDefaults) -> Result<Option<NaiveDate>> {
    let Some(id) = &s.calendar else { return Ok(None) };
    let calendar = match load_calendars(root).remove(id) {
        Some(Ok(c)) => c,
        Some(Err(e)) => bail!("{e}"),
        None => bail!("the calendar calendars/{id}.toml was not found"),
    };
    let zone = zone(&defaults.timezone)?;
    Ok(Some(calendar.on_or_before(Utc::now().with_timezone(&zone).date_naive())?))
}

/// The `.pipe.md` files of a service, with those that they use.
fn pipe_files(root: &Path, defaults: &ProjectDefaults, pipe: &str) -> Vec<PathBuf> {
    let mut found: BTreeSet<String> = BTreeSet::new();
    let mut todo = vec![pipe.to_string()];
    while let Some(p) = todo.pop() {
        if !found.insert(p.clone()) {
            continue;
        }
        let outline = fs::read_to_string(root.join(&p)).ok().and_then(|raw| parse_pipe_md(&raw).ok());
        let Some(ir) = outline.and_then(|d| compile_outline(&d, defaults).ok()) else { continue };
        todo.extend(ir.stages.values().filter_map(|s| match &s.kind {
            StageKind::Subflow { call, .. } => Some(call.pipe.clone()),
            _ => None,
        }));
    }
    found.into_iter().map(|p| root.join(p)).collect()
}

pub(crate) fn stamp(files: impl IntoIterator<Item = PathBuf>) -> Stamp {
    let look = |p: &PathBuf| fs::metadata(p).ok().map(|m| (m.modified().unwrap_or(UNIX_EPOCH), m.len()));
    let mut all: Vec<_> = files.into_iter().map(|p| (look(&p), p)).map(|(m, p)| (p, m)).collect();
    all.sort();
    all
}

/// Everything that decides what a service does, apart from its reference data.
pub(crate) fn definition_files(root: &Path, id: &str, defaults: &ProjectDefaults, service: Option<&Service>, ir: Option<&PipelineIR>) -> Vec<PathBuf> {
    let mut files = vec![root.join("services").join(format!("{id}.svc.md"))];
    files.extend(["clearpipe.toml", "connections.toml", "formats/common.md"].map(|f| root.join(f)));
    if let Some(s) = service {
        files.extend(pipe_files(root, defaults, &s.pipe));
        files.extend(s.calendar.iter().map(|c| root.join("calendars").join(format!("{c}.toml"))));
    }
    if let Some(ir) = ir {
        files.extend(ir.param_sets.iter().map(|p| root.join("params").join(format!("{p}.toml"))));
    }
    files
}

/// Was a file of the design written after `since`, in milliseconds? For the page, which has no
/// loaded service to compare with.
pub fn design_changed_since(root: &Path, id: &str, since: i64) -> bool {
    let defaults = ProjectDefaults::load_from_dir(root).unwrap_or_default();
    let service = def::load(root, id).ok();
    let ir = service.as_ref().and_then(|s| compile(root, s, &defaults).ok());
    let written = |p: &PathBuf| fs::metadata(p).and_then(|m| m.modified()).ok()?.duration_since(UNIX_EPOCH).ok();
    let files = definition_files(root, id, &defaults, service.as_ref(), ir.as_ref());
    files.iter().filter_map(written).any(|t| t.as_millis() as i64 > since)
}

/// How the files of a service look when it cannot be loaded, to see when somebody mends it.
pub fn broken_stamp(root: &Path, id: &str) -> Stamp {
    let defaults = ProjectDefaults::load_from_dir(root).unwrap_or_default();
    let service = def::load(root, id).ok();
    stamp(definition_files(root, id, &defaults, service.as_ref(), None))
}

pub(crate) fn compile(root: &Path, s: &Service, defaults: &ProjectDefaults) -> Result<PipelineIR> {
    let raw = fs::read_to_string(root.join(&s.pipe)).with_context(|| format!("the pipeline {} was not found", s.pipe))?;
    compile_pipeline(&parse_pipe_md(&raw)?, defaults).with_context(|| format!("the pipeline {} has errors", s.pipe))
}

fn inputs_of(ir: &PipelineIR) -> Vec<FlowInput> {
    let one = |id: &String| match ir.stages.get(id).map(|s| &s.kind) {
        Some(StageKind::FlowInput { schema }) => Some(FlowInput { name: id.clone(), columns: schema.clone() }),
        _ => None,
    };
    let mut all: Vec<_> = ir.topo_order.iter().filter_map(one).collect();
    all.sort_by(|a, b| a.name.cmp(&b.name));
    all
}

fn readers(s: &Service, ir: &PipelineIR) -> Result<Vec<Placed>> {
    mapping::readers(s.from, &s.map, inputs_of(ir)).map_err(|w| anyhow::anyhow!(w.join("\n")))
}

/// The inputs of a service, from the files as they are now.
pub(crate) fn inputs(root: &Path, s: &Service) -> Result<Vec<FlowInput>> {
    Ok(inputs_of(&compile(root, s, &ProjectDefaults::load_from_dir(root)?)?))
}

/// What the rules would get from a body.
#[derive(Debug)]
pub struct Tried {
    /// The rows of each input as JSON, with the names of the pipeline.
    pub rows: Vec<u8>,
    pub leftover: Leftover,
}

/// Turn a body into rows and stop there: nothing is computed, read or written. `map` is used
/// instead of the one in the file, to try it before it is saved.
pub fn try_body(root: &Path, id: &str, map: Option<Maps>, body: &[u8]) -> Result<Result<Tried, Refused>> {
    let mut s = def::load(root, id)?;
    if s.from == From::File {
        bail!("“{id}” waits for files and cannot be called");
    }
    if let Some(m) = map {
        s.map = m;
    }
    let readers = mapping::readers(s.from, &s.map, inputs(root, &s)?).map_err(|w| anyhow::anyhow!(w.join("\n")))?;
    let zone = zone(&ProjectDefaults::load_from_dir(root)?.timezone)?;
    let rows = || {
        let body = read(&s, body, None).1?;
        Ok((body.inputs(&readers, zone)?, body.leftover(&readers)))
    };
    Ok(match rows() {
        Err(r) => Err(r),
        Ok((rows, leftover)) => {
            let rows: Vec<_> = rows.into_iter().map(|(n, b)| (n, vec![b])).collect();
            Ok(Tried { rows: write_outputs(&rows)?, leftover })
        }
    })
}

/// The answer to a body, computed without writing.
#[derive(Debug)]
pub struct TriedReply {
    /// As the caller would get it.
    pub body: Vec<u8>,
    /// Nodes that were left out because they write.
    pub writes: Vec<String>,
    /// Outputs that depend on what the database answers to these nodes.
    pub unknown: Vec<String>,
}

/// Is this a mistake in the design, which no data can put right: a column or a function that
/// does not exist, or values that do not fit together?
fn is_design_error(e: &anyhow::Error) -> bool {
    let text = format!("{e:#}");
    text.contains("Schema error:") || text.contains("Error during planning:") || text.contains("No field named") || text.contains("Invalid function")
}

/// The files of a service, ready to compute.
fn ready(root: &Path, s: &Service, env: &str) -> Result<(PipelineIR, ResolvedParams)> {
    if s.from == From::File {
        bail!("“{}” waits for files and cannot be called", s.id);
    }
    let defaults = ProjectDefaults::load_from_dir(root)?;
    let ir = compile(root, s, &defaults)?;
    let resolved = resolve(root, s, &ir, &defaults, env)?;
    let ir = ir.with_formats(&param_texts(&resolved))?.into_owned();
    Ok((ir, resolved))
}

/// Compute the answer to a body and write nothing: the nodes that write are taken out first, so no
/// connection is made for them. Reference tables are read. `map` as for [`try_body`].
pub async fn try_reply(root: &Path, id: &str, map: Option<Maps>, body: &[u8], env: &str, memory_mb: usize) -> Result<Result<TriedReply, Refused>> {
    let mut s = def::load(root, id)?;
    if let Some(m) = map {
        s.map = m;
    }
    let (ir, resolved) = ready(root, &s, env)?;
    let wrong = problems(&s, &ir);
    if !wrong.is_empty() {
        bail!("{}", wrong.join("\n"));
    }
    let zone = zone(&ProjectDefaults::load_from_dir(root)?.timezone)?;
    let places = readers(&s, &ir)?;
    let (form, taken) = read(&s, body, None);
    let inputs = match taken.and_then(|b| b.inputs(&places, zone)) {
        Ok(rows) => rows,
        Err(r) => return Ok(Err(r)),
    };
    let dry = without_writes(&ir);
    let cfg = EngineConfig { memory_limit_mb: memory_mb, emit_audit_bundle: false, target_partitions: 1, ..EngineConfig::default() };
    let work = async {
        let shared = Box::pin(prepare(&dry.ir, &resolved, &cfg)).await?;
        Box::pin(call(&dry.ir, &resolved, &cfg, &shared, inputs)).await
    };
    let done = tokio::time::timeout(s.timeout.max(Duration::from_secs(60)), work).await;
    let reply = match done.context("it took too long and was stopped")? {
        Ok(r) => r,
        Err(e) if matches!(classify(&e), Class::Data) => return Ok(Err(Refused { code: "refused_by_rules", message: refusal(&e) })),
        Err(e) => return Err(e),
    };
    let answer = Answer { status: 200, code: "ok".to_string(), body: write_outputs(&reply.outputs)?, form, detail: None };
    Ok(Ok(TriedReply { body: answer.form.write(&answer).body, writes: dry.writes, unknown: dry.unknown }))
}

/// The columns of each output, in the order of the reply. No rows are read.
pub async fn reply_columns(root: &Path, id: &str, env: &str) -> Result<serde_json::Value> {
    let s = def::load(root, id)?;
    let (ir, resolved) = ready(root, &s, env)?;
    let types = output_types(&ir, &resolved).await?;
    let known = ir::lineage::lineage_across(&ir);
    let pii = ir::analyze_pii_lineage(&ir);
    let outputs = ir.outputs.iter().map(|(name, from)| {
        let mut found: BTreeMap<&String, &String> = types.get(from).into_iter().flatten().collect();
        let personal = pii.columns_for(from);
        let mut columns: Vec<(String, String)> = Vec::new();
        for c in known.ports.get(from).into_iter().flat_map(|p| &p.columns) {
            columns.push((c.name.clone(), found.remove(&c.name).cloned().unwrap_or_default()));
        }
        columns.extend(found.into_iter().map(|(n, t)| (n.clone(), t.clone())));
        let columns: Vec<_> = columns.into_iter().map(|(n, t)| serde_json::json!({ "pii": personal.contains(&n), "name": n, "type": t })).collect();
        serde_json::json!({ "name": name, "from": from, "columns": columns })
    });
    Ok(serde_json::json!({ "outputs": outputs.collect::<Vec<_>>() }))
}

/// What keeps a file from being used by a service.
fn problems(s: &Service, ir: &PipelineIR) -> Vec<String> {
    let mut out = Vec::new();
    let inputs = inputs_of(ir);
    if inputs.is_empty() {
        out.push(format!("{} has no inputs. A service needs a subflow file: list the columns of each input under [input.<name>] in the pipeline block", s.pipe));
    }
    for i in inputs.iter().filter(|i| i.columns.is_empty()) {
        out.push(format!("the columns of the input “{}” are not listed; change inputs = [\"{0}\"] to [input.{0}] and write the columns line by line", i.name));
    }
    if !inputs.is_empty() && inputs.iter().all(|i| !i.columns.is_empty()) {
        out.extend(mapping::readers(s.from, &s.map, inputs).err().unwrap_or_default());
    }
    for t in s.topics.iter().flat_map(|t| &t.send) {
        if !ir.outputs.iter().any(|(n, _)| *n == t.output) {
            let known: Vec<&str> = ir.outputs.iter().map(|(n, _)| n.as_str()).collect();
            out.push(format!("“{}” in [send] is not an output of {}; it can be: {}", t.output, s.pipe, known.join(", ")));
        }
    }
    let writes = ir.stages.values().any(|x| matches!(x.kind, StageKind::SinkDb { .. }));
    if s.topics.as_ref().is_some_and(|t| t.send.is_empty()) && !writes {
        out.push(format!("the messages would lead to nothing: add [send] to say which output goes to which topic, or write to a database with sink.db in {}", s.pipe));
    } else if ir.outputs.is_empty() && !writes {
        out.push(format!("{} has no outputs and writes to no database, so a call would lead to nothing", s.pipe));
    }
    for id in &ir.topo_order {
        let kind = &ir.stages[id].kind;
        let own_sql = match kind {
            StageKind::SourceDb { pre_sql, post_sql, .. } | StageKind::SinkDb { pre_sql, post_sql, .. } => !(pre_sql.is_empty() && post_sql.is_empty()),
            StageKind::ExecDb { .. } => true,
            _ => false,
        };
        if own_sql {
            out.push(format!("“{id}”: a service cannot use exec.db, pre_sql or post_sql, because the same data may be sent again and the SQL would run again"));
        }
        match kind {
            StageKind::SinkDb { mode, .. } if mode != "merge" => {
                out.push(format!("“{id}”: a service writes to a database with mode = \"merge\", so that the same data sent twice does not double; it is \"{mode}\""));
            }
            StageKind::SinkDb { keys, .. } if keys.is_empty() => {
                out.push(format!("“{id}”: a service that writes to a database needs keys, e.g. keys = [\"id\"], to know which rows to change when data is sent again"));
            }
            StageKind::TransformScd2 { .. } | StageKind::TransformSurrogateKey { .. } | StageKind::TransformChangeCapture { .. } => {
                out.push(format!("“{id}”: {} needs the data of a whole day, so it is only for batch runs", kind.type_name()));
            }
            StageKind::SinkDb { .. } => {}
            StageKind::SinkCall { .. } => out.push(format!("“{id}”: a service does not send rows to other systems, because the same data may be sent to it again; do this in a scheduled pipeline")),
            k if k.is_sink() => out.push(format!("“{id}”: a service writes no files; reply with outputs, or write to a database with sink.db")),
            _ => {}
        }
    }
    let known = |n: &str| ir.params.iter().any(|p| p.name == n);
    for (name, _) in s.params.iter().filter(|(n, _)| !known(n)) {
        out.push(format!("“{name}” in [params] is not a parameter of {}", s.pipe));
    }
    let given = |n: &str| s.params.iter().any(|(k, _)| k == n);
    if known("biz_date") && !given("biz_date") && s.calendar.is_none() {
        out.push("the pipeline has biz_date; set a calendar such as calendar = \"hkg\", and the service uses the business day of today".to_string());
    }
    for p in ir.params.iter().filter(|p| p.from.is_some() && !given(&p.name)) {
        out.push(format!("the parameter “{}” takes its value from an earlier day, which is only for batch runs; give it a value in [params]", p.name));
    }
    for p in ir.params.iter().filter(|p| p.required && p.is_open() && p.name != "biz_date" && !given(&p.name)) {
        out.push(format!("the pipeline needs the parameter “{}”; put it in [params]", p.name));
    }
    out
}

/// The keys of the callers, as fingerprints.
fn keys(s: &Service) -> Result<Vec<(String, [u8; 32])>> {
    let mut out: Vec<(String, [u8; 32])> = Vec::new();
    for name in &s.callers {
        let key = std::env::var(name).unwrap_or_default();
        if key.trim().is_empty() {
            bail!("there is no key for “{name}”; set the environment variable {name}");
        }
        if key.trim().len() < MIN_KEY_LENGTH {
            bail!("the key in the environment variable {name} is too short; it needs at least {MIN_KEY_LENGTH} characters");
        }
        let hash: [u8; 32] = Sha256::digest(key.trim().as_bytes()).into();
        if let Some((other, _)) = out.iter().find(|(_, h)| *h == hash) {
            bail!("{other} and {name} have the same key; every caller needs its own");
        }
        out.push((name.clone(), hash));
    }
    Ok(out)
}

pub(crate) const NO_WORKERS: &str =
    "worker names other machines, but [service] in clearpipe.toml has no workers. Add workers = \"0.0.0.0:7424\" and restart the Master";

/// The problems of a service that can be seen without starting it. The keys are left out: they may
/// only be known to the program that serves.
pub fn check(root: &Path, id: &str, env: &str) -> Vec<String> {
    let found = || -> Result<Vec<String>> {
        let defaults = ProjectDefaults::load_from_dir(root)?;
        let s = def::load(root, id)?;
        if s.from == From::File {
            return arrive::check(root, &s, &defaults, env);
        }
        if !s.worker.is_empty() && Settings::load(root)?.workers.is_none() {
            bail!("{NO_WORKERS}");
        }
        let ir = compile(root, &s, &defaults)?;
        if let Some(t) = &s.topics {
            kafka_server(root, t, env)?;
        }
        let all = problems(&s, &ir);
        if all.is_empty() {
            let resolved = resolve(root, &s, &ir, &defaults, env)?;
            ir.with_formats(&param_texts(&resolved))?;
            engine::check_env(root, &ir, env)?;
        }
        Ok(all)
    };
    found().unwrap_or_else(|e| vec![format!("{e:#}")])
}

/// The connection of a service that reads messages.
pub fn kafka_server(root: &Path, t: &Topics, env: &str) -> Result<KafkaServer> {
    let mut all = ir::load_kafka_servers(root, env)?;
    let mut names: Vec<String> = all.keys().cloned().collect();
    names.sort();
    let name = match (&t.connection, names.as_slice()) {
        (Some(n), _) => n,
        (None, [one]) => one,
        (None, []) => bail!("[{env}.…] in connections.toml has no connection with type = \"kafka\""),
        (None, _) => bail!("there are several Kafka connections; name one in connection: {}", names.join(", ")),
    };
    all.remove(name).with_context(|| format!("connections.toml has no Kafka connection “{name}” (environment {env}); it can be: {}", names.join(", ")))
}

/// What is missing in the environment of this process. Other machines have their own.
pub fn missing_keys(s: &Service) -> Option<String> {
    if !s.worker.is_empty() {
        return None;
    }
    keys(s).err().map(|e| format!("{e:#}"))
}

fn resolve(root: &Path, s: &Service, ir: &PipelineIR, defaults: &ProjectDefaults, env: &str) -> Result<ResolvedParams> {
    resolve_with(root, s, ir, env, &BTreeMap::new(), biz_date(root, s, defaults)?)
}

/// The parameters of a run: `given` comes before the service's own. `day` is the business date.
pub(crate) fn resolve_with(
    root: &Path,
    s: &Service,
    ir: &PipelineIR,
    env: &str,
    given: &BTreeMap<String, String>,
    day: Option<NaiveDate>,
) -> Result<ResolvedParams> {
    let mut over: HashMap<String, String> = s.params.iter().cloned().collect();
    over.extend(given.iter().map(|(k, v)| (k.clone(), v.clone())));
    let mut sys = ResolvedParams::default_sys(&ProjectDefaults::load_from_dir(root)?.timezone);
    if let Some(c) = &s.calendar {
        sys.insert("calendar".into(), c.clone());
    }
    if let Some(d) = day {
        sys.insert("today_biz_date".into(), d.to_string());
        if ir.params.iter().any(|p| p.name == "biz_date") {
            over.entry("biz_date".to_string()).or_insert_with(|| d.to_string());
        }
    }
    Ok(resolve_params(root, &ir.param_sets, &ir.params, env, &over, Some(sys))?)
}

impl Live {
    /// Read and check everything, and compute what all calls share.
    pub async fn load(root: &Path, id: &str, env: &str, memory_mb: usize) -> Result<Self> {
        let service = def::load(root, id)?;
        let keys = keys(&service)?;
        Self::with_keys(root, service, env, memory_mb, keys).await
    }

    /// For a single call on this machine, which needs no key.
    pub async fn load_without_keys(root: &Path, id: &str, env: &str, memory_mb: usize) -> Result<Self> {
        Self::with_keys(root, def::load(root, id)?, env, memory_mb, Vec::new()).await
    }

    async fn with_keys(root: &Path, service: Service, env: &str, memory_mb: usize, keys: Vec<(String, [u8; 32])>) -> Result<Self> {
        if service.from == From::File {
            bail!("“{}” waits for files and cannot be called; to load a file now, use clearpipe service load", service.id);
        }
        let defaults = ProjectDefaults::load_from_dir(root)?;
        let ir = compile(root, &service, &defaults)?;
        let wrong = problems(&service, &ir);
        if !wrong.is_empty() {
            bail!("{}", wrong.join("\n"));
        }
        let resolved = resolve(root, &service, &ir, &defaults, env)?;
        // Calls and the list of files to watch must see the same formats as a run would use.
        let ir = ir.with_formats(&param_texts(&resolved))?.into_owned();
        let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
        let cfg = EngineConfig { memory_limit_mb: memory_mb, emit_audit_bundle: false, ..EngineConfig::default() };
        let look = || -> Result<Stamp> {
            let mut files = definition_files(root, &service.id, &defaults, Some(&service), Some(&ir));
            files.extend(shared_files(&ir, &resolved, &cfg)?);
            Ok(stamp(files))
        };
        // Taken first: a file that changes while it is read is then seen as changed afterwards.
        let loaded_at = SystemTime::now();
        let stamp = look()?;
        let shared = Box::pin(prepare(&ir, &resolved, &cfg)).await?;
        // A design that names something that does not exist would fail every call. It is worked
        // out once without rows and without writing, before it takes the place of one that works.
        let dry = without_writes(&ir);
        let empty = inputs_of(&ir).into_iter().map(|i| {
            let fields: Vec<Field> = i.columns.iter().map(|c| Field::new(&c.name, field_type_to_arrow(&c.field_type), true)).collect();
            (i.name, RecordBatch::new_empty(Arc::new(Schema::new(fields))))
        });
        let trial = EngineConfig { target_partitions: 1, ..cfg.clone() };
        if let Err(e) = Box::pin(call(&dry.ir, &resolved, &trial, &shared, empty.collect())).await {
            // Rules may well refuse a call without rows; that says nothing about the design.
            if is_design_error(&e) {
                return Err(e.context("the rules cannot be worked out"));
            }
        }
        let running = service.max_running.unwrap_or(cores);
        Ok(Self {
            inputs: readers(&service, &ir)?,
            keys,
            zone: zone(&defaults.timezone)?,
            running: Semaphore::new(running),
            waiting: Semaphore::new(running * (1 + WAITING_PER_RUNNING)),
            refresh_at: reads_elsewhere(&ir).then(|| Instant::now() + service.refresh),
            loaded_at,
            // A call is small; more threads would only get in the way of other calls.
            cfg: EngineConfig { target_partitions: 1, ..cfg },
            service,
            ir,
            resolved,
            shared,
            stamp,
        })
    }

    pub fn biz_date(&self) -> Option<&str> {
        self.resolved.params.get("biz_date").map(|p| p.value.as_str())
    }

    /// How its files look now, or `None` when they cannot be listed at the moment.
    pub fn stamp_now(&self, root: &Path) -> Option<Stamp> {
        let defaults = ProjectDefaults::load_from_dir(root).ok()?;
        let mut files = definition_files(root, &self.service.id, &defaults, Some(&self.service), Some(&self.ir));
        files.extend(shared_files(&self.ir, &self.resolved, &self.cfg).ok()?);
        Some(stamp(files))
    }

    /// Has anything that decides what it does changed since it was loaded? Its reference data
    /// does not count.
    pub fn design_changed(&self, root: &Path) -> bool {
        let Ok(defaults) = ProjectDefaults::load_from_dir(root) else { return true };
        let now = stamp(definition_files(root, &self.service.id, &defaults, Some(&self.service), Some(&self.ir)));
        now.iter().any(|f| !self.stamp.contains(f))
    }

    /// Is it time to read databases again, or has a new business day begun?
    pub fn is_old(&self, root: &Path) -> bool {
        let defaults = ProjectDefaults::load_from_dir(root).unwrap_or_default();
        let day = biz_date(root, &self.service, &defaults).ok().flatten().map(|d| d.to_string());
        self.refresh_at.is_some_and(|t| Instant::now() >= t)
            || day.is_some_and(|d| self.resolved.sys.get("today_biz_date").is_some_and(|x| *x != d))
    }

    /// Who has this key? Compares fingerprints of all keys, so the time says nothing about them.
    pub fn caller(&self, key: &str) -> Option<&str> {
        let given: [u8; 32] = Sha256::digest(key.trim().as_bytes()).into();
        let mut found = None;
        for (name, k) in &self.keys {
            if k.iter().zip(&given).fold(0u8, |d, (a, b)| d | (a ^ b)) == 0 {
                found = Some(name.as_str());
            }
        }
        found
    }

    /// What a caller has to send and gets back.
    pub fn describe(&self) -> serde_json::Value {
        describe(&self.service, &self.ir)
    }

    /// Run one call. `request` marks it in messages and in the names of temporary tables.
    /// `content_type` is what the caller says about the body, if anything.
    pub async fn call(&self, body: &[u8], content_type: Option<&str>, request: &str) -> Answer {
        let (form, taken) = read(&self.service, body, content_type);
        let answer = match taken.and_then(|b| b.inputs(&self.inputs, self.zone)) {
            Ok(inputs) => self.answer(inputs, request).await,
            Err(r) => r.into(),
        };
        Answer { form, ..answer }
    }

    async fn answer(&self, inputs: Vec<(String, RecordBatch)>, request: &str) -> Answer {
        let Ok(_place) = self.waiting.try_acquire() else {
            return Answer::error(429, "busy", "too many calls at the moment; try again in a second");
        };
        match self.run(inputs, request).await {
            Ok(reply) => match write_outputs(&reply.outputs) {
                Ok(body) => Answer { status: 200, code: "ok".to_string(), body, form: Form::Json, detail: None },
                Err(e) => failed(&e),
            },
            Err(e) => match e.downcast_ref::<TooSlow>() {
                Some(t) => {
                    let limit = t.limit.as_secs();
                    let mut a = Answer::error(504, "timeout", &format!("not finished within {limit} s; it is safe to send the same call again"));
                    a.detail = Some(t.to_string());
                    a
                }
                None => failed(&e),
            },
        }
    }

    /// Compute the rules once, as soon as there is a place.
    pub async fn run(&self, inputs: Vec<(String, RecordBatch)>, request: &str) -> Result<Reply> {
        let progress = Arc::new(Progress::default());
        let work = async {
            let _turn = self.running.acquire().await;
            let mut resolved = self.resolved.clone();
            resolved.sys.insert("run_id".into(), request.to_string());
            let cfg = EngineConfig { progress: progress.clone(), ..self.cfg.clone() };
            let mut tries = 0;
            loop {
                match Box::pin(call(&self.ir, &resolved, &cfg, &self.shared, inputs.clone())).await {
                    // Everything is undone, and a merge may be repeated.
                    Err(e) if tries < CONFLICT_RETRIES && is_conflict(&e) => {
                        tries += 1;
                        tokio::time::sleep(Duration::from_millis(20 * tries)).await;
                    }
                    done => return done,
                }
            }
        };
        match tokio::time::timeout(self.service.timeout, work).await {
            Err(_) => {
                progress.stop();
                Err(TooSlow { limit: self.service.timeout, stage: progress.snapshot().stage.to_string() }.into())
            }
            Ok(done) => done,
        }
    }
}

/// Not finished within the time limit of the service.
#[derive(Debug)]
pub struct TooSlow {
    limit: Duration,
    stage: String,
}

impl std::fmt::Display for TooSlow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "more than {} seconds, stopped at “{}”", self.limit.as_secs(), self.stage)
    }
}

impl std::error::Error for TooSlow {}

fn describe(s: &Service, ir: &PipelineIR) -> serde_json::Value {
    let inputs = inputs_of(ir).into_iter().map(|i| {
        let columns: serde_json::Map<_, _> = i.columns.iter().map(|c| (c.name.clone(), column_text(c).into())).collect();
        (i.name, columns.into())
    });
    let outputs: Vec<&str> = ir.outputs.iter().map(|(n, _)| n.as_str()).collect();
    let body = readers(s, ir).map(|r| sample_of(s.from, &r)).unwrap_or_default();
    serde_json::json!({
        "id": s.id, "name": s.name, "version": ir.version,
        "inputs": inputs.collect::<serde_json::Map<_, _>>(), "outputs": outputs,
        // What has to be sent, with the names of the other system.
        "body": body,
    })
}

/// What a caller has to send and gets back, from the files as they are now.
pub fn interface(root: &Path, s: &Service) -> Result<serde_json::Value> {
    Ok(describe(s, &compile(root, s, &ProjectDefaults::load_from_dir(root)?)?))
}

pub(crate) fn column_text(c: &ir::ColumnSpec) -> String {
    let t = match &c.field_type {
        ir::FieldType::Decimal { precision, scale } => format!("decimal({precision}, {scale})"),
        t => format!("{t:?}").to_lowercase(),
    };
    format!("{t}{}{}", if c.nullable { "?" } else { "!" }, if c.pii { " pii" } else { "" })
}

/// Why the rules refuse what was sent. A rule that says it with `fail` speaks to the caller.
fn refusal(e: &anyhow::Error) -> String {
    let text = format!("{e:#}");
    engine::stop::message(&text).map(str::to_string).unwrap_or(text)
}

/// The caller hears about its own data; what is wrong on this side stays in the records.
fn failed(e: &anyhow::Error) -> Answer {
    let text = format!("{e:#}");
    match classify(e) {
        Class::Data => {
            let mut a = Answer::error(422, "refused_by_rules", &refusal(e));
            // The message may show values that were sent.
            a.detail = Some(e.to_string());
            a
        }
        Class::Machine | Class::Resource => {
            let mut a = Answer::error(503, "unavailable", "a system this service needs does not answer; try again later");
            a.detail = Some(text);
            a
        }
        _ => {
            let mut a = Answer::error(500, "failed", "the service failed; its operators can find this call by its X-Request-Id");
            a.detail = Some(text);
            a
        }
    }
}

/// Unique on this machine, and in order of time.
pub fn request_id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO).as_millis();
    format!("c{now:x}_{:x}_{:x}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed))
}
