//! Definitions of one project: schedules, calendars, pipelines, and how parameters reach a job.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Datelike, Days, Months, NaiveDate, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use ir::defaults::{CALENDAR, RETRY};
use ir::{compile_pipeline, resolve_params, FileServer, FileServerKind, StageKind, ParamSource, ParamValue, PipelineIR, ProjectDefaults, ResolvedParams};
use pipemd::parse_pipe_md;
use serde::Serialize;

use crate::alert::{self, Mail};
use crate::calendar::{load_calendars, Calendar, DayWord, Workdays};
use crate::def::{self, base_id, Document, Job, Param, Schedule};
use crate::program::Order;
use crate::run_if;
use crate::state::UsedParam;
use crate::when::{Rhythm, Slot};
use connectors::script;

pub use connectors::script::secret_env;

const NO_SECRET: &str = "The secret is not set";

/// `[scheduler]` in `clearpipe.toml`.
#[derive(Debug, Clone)]
pub struct Settings {
    pub env: String,
    pub max_jobs: usize,
    /// 0: the running jobs share what the machine has to spare.
    pub job_memory_mb: usize,
    /// Address outside systems use to report back; empty means the page's own address.
    pub public_url: String,
    /// Where workers on other machines connect to; empty: this machine does everything.
    pub workers: String,
    /// Does this machine run pipelines too when there can be workers? `None`: unless Kubernetes opens them.
    pub master_runs_pipelines: Option<bool>,
    /// `[kubernetes]`
    pub kubernetes: Option<crate::cluster::Settings>,
    pub state_file: PathBuf,
    /// First wait before a retry in milliseconds; it doubles every time.
    pub retry_wait_ms: i64,
    pub poll_every_ms: i64,
    /// A file without a `.done` marker counts as complete once it has not changed for this long.
    pub file_quiet_ms: i64,
    /// Progress of running jobs is written down this often.
    pub progress_every_ms: u64,
    pub mail: Option<Mail>,
}

impl Settings {
    pub fn load(root: &Path) -> Result<Self> {
        let raw = fs::read_to_string(root.join("clearpipe.toml")).unwrap_or_default();
        let doc: toml_edit::DocumentMut = raw.parse().context("clearpipe.toml")?;
        let t = doc.get("scheduler");
        let known = ["env", "max_jobs", "job_memory_mb", "public_url", "workers", "master_runs_pipelines", "state_file"];
        if let Some(t) = t.and_then(|t| t.as_table_like()) {
            if let Some((k, _)) = t.iter().find(|(k, _)| !known.contains(k)) {
                bail!("clearpipe.toml [scheduler]: unknown setting “{k}”; it can be {}", known.join(", "));
            }
        }
        let text = |k: &str, d: &str| t.and_then(|t| t.get(k)).and_then(|v| v.as_str()).unwrap_or(d).to_string();
        let number = |k: &str, d: usize| -> Result<usize> {
            match t.and_then(|t| t.get(k)) {
                None => Ok(d),
                Some(v) => v
                    .as_integer()
                    .and_then(|n| usize::try_from(n).ok())
                    .filter(|n| *n > 0)
                    .with_context(|| format!("clearpipe.toml [scheduler]: {k} must be a number above 0")),
            }
        };
        let master_runs_pipelines = match t.and_then(|t| t.get("master_runs_pipelines")) {
            None => None,
            Some(v) => Some(v.as_bool().context("clearpipe.toml [scheduler]: master_runs_pipelines must be true or false")?),
        };
        let kubernetes = crate::cluster::Settings::read(&doc)?;
        let workers = text("workers", "");
        if workers.is_empty() && (kubernetes.is_some() || master_runs_pipelines == Some(false)) {
            bail!("clearpipe.toml [scheduler]: write workers too, the address where the Master takes Workers, such as \"0.0.0.0:7423\"");
        }
        Ok(Self {
            env: ir::defaults::environment(root).map_err(|e| anyhow::anyhow!(e))?,
            max_jobs: number("max_jobs", 4)?,
            job_memory_mb: number("job_memory_mb", 0)?,
            public_url: text("public_url", "").trim_end_matches('/').to_string(),
            workers,
            master_runs_pipelines,
            kubernetes,
            state_file: ir::project_of(root).join(text("state_file", ".clearpipe/scheduler.db")),
            retry_wait_ms: 60_000,
            poll_every_ms: 30_000,
            file_quiet_ms: 30_000,
            progress_every_ms: 1000,
            mail: Mail::read(&doc)?,
        })
    }
}

/// What the scheduler needs to know about a pipeline file.
#[derive(Debug, Clone, Serialize)]
pub struct PipeInfo {
    pub file: String,
    pub id: String,
    pub params: Vec<PipeParam>,
    /// Where a run replaces what was there: files, and tables that are emptied first.
    #[serde(skip)]
    pub replaces: Vec<String>,
    /// It reads or writes files on the machine's own disk.
    #[serde(skip)]
    pub at_home: bool,
    /// Dimensions and key maps, which only one job at a time may change.
    #[serde(skip)]
    pub shares: Vec<String>,
    #[serde(skip)]
    ir: Arc<PipelineIR>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PipeParam {
    pub name: String,
    pub default: Option<String>,
    pub required: bool,
    /// A date, so that words such as `last_month_end_business` stand for a day.
    pub date: bool,
    /// An earlier day of a dataset gives the value.
    pub earlier: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Issue {
    pub job: Option<String>,
    pub text: String,
    /// Only this machine lacks something; the schedule itself is right.
    #[serde(skip)]
    pub here: bool,
}

/// A schedule file as found on disk. A broken one still shows up, with its error.
/// A setting with the place that it comes from: the nearest one where it is written, or the
/// convention when it is written nowhere.
#[derive(Debug, Clone, Serialize)]
pub struct Chosen<T> {
    pub value: T,
    pub from: String,
}

impl<T> Chosen<T> {
    fn first(schedule: Option<T>, job: Option<T>, project: Option<(T, String)>, convention: T) -> Self {
        if let Some(value) = job {
            return Self { value, from: "job".into() };
        }
        if let Some(value) = schedule {
            return Self { value, from: "schedule".into() };
        }
        match project {
            Some((value, at)) => Self { value, from: format!("project {at}") },
            None => Self { value: convention, from: "usual".into() },
        }
    }
}

pub struct Loaded {
    pub id: String,
    pub raw: String,
    pub parsed: Result<(Schedule, Document), String>,
}

/// What a file held when it was last looked at, and until when that holds.
struct Known {
    stamp: (SystemTime, u64),
    until: Option<SystemTime>,
    info: Result<PipeInfo, String>,
}

type PipeCache = HashMap<String, Known>;

pub struct Project {
    /// Where the data is.
    pub root: PathBuf,
    /// Where the design files are: the project itself, or the package that is installed in it.
    pub design: PathBuf,
    /// The name of that package, or empty.
    pub release: String,
    pub settings: Settings,
    pub defaults: ProjectDefaults,
    pipes: Mutex<PipeCache>,
}

/// `[defaults]` of the project, with a check of the addresses.
pub fn defaults(root: &Path) -> Result<ProjectDefaults> {
    let d = ProjectDefaults::load_from_dir(root)?;
    if let Some(a) = d.targets().find(|a| !alert::is_target(a)) {
        bail!("clearpipe.toml [defaults]: “{a}” in alert must be a mail address, or a name (letters, digits and _) whose address is in the environment variable of the same name");
    }
    Ok(d)
}

impl Project {
    pub fn open(root: &Path) -> Result<Self> {
        Self::of_release(root, &versions::in_use(root)?)
    }

    /// With the design of the package `release`, or of the project itself when that is empty.
    pub fn of_release(root: &Path, release: &str) -> Result<Self> {
        let design = if release.is_empty() { root.to_path_buf() } else { versions::release_folder(root, release) };
        if !release.is_empty() && !design.is_dir() {
            bail!("the package {release} is not in '{}' any more", design.display());
        }
        Ok(Self { release: release.to_string(), ..Self::of_design(&design)? })
    }

    /// The design files of a folder, which may be a package.
    pub fn of_design(design: &Path) -> Result<Self> {
        Ok(Self {
            root: ir::project_of(design),
            design: design.to_path_buf(),
            release: String::new(),
            settings: Settings::load(design)?,
            defaults: defaults(design)?,
            pipes: Mutex::default(),
        })
    }

    pub fn schedule_path(&self, id: &str) -> Result<PathBuf> {
        if !def::is_id(id) {
            bail!("the schedule id “{id}” can only have letters, digits and _");
        }
        Ok(self.design.join("schedules").join(format!("{id}.sched.md")))
    }

    pub fn load(&self, id: &str) -> Result<Loaded> {
        let path = self.schedule_path(id)?;
        let raw = match fs::read_to_string(&path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => bail!("the schedule “{id}” was not found"),
            r => r.with_context(|| format!("the schedule “{id}” cannot be read"))?,
        };
        let parsed = def::parse(&raw)
            .and_then(|x| if x.0.id == id { Ok(x) } else { bail!("The file is {id}.sched.md but the id in it is “{}”", x.0.id) })
            .map_err(|e| format!("{e:#}"));
        Ok(Loaded { id: id.to_string(), raw, parsed })
    }

    pub fn schedule(&self, id: &str) -> Result<(Schedule, Loaded)> {
        let l = self.load(id)?;
        match &l.parsed {
            Ok((s, _)) => Ok((s.clone(), l)),
            Err(e) => bail!("{e}"),
        }
    }

    pub fn load_all(&self) -> Vec<Loaded> {
        let Ok(dir) = fs::read_dir(self.design.join("schedules")) else { return Vec::new() };
        let mut ids: Vec<String> = dir
            .flatten()
            .filter_map(|e| e.file_name().to_string_lossy().strip_suffix(".sched.md").map(String::from))
            .collect();
        ids.sort();
        ids.iter().filter_map(|id| self.load(id).ok()).collect()
    }

    pub fn calendars(&self) -> BTreeMap<String, Result<Calendar, String>> {
        load_calendars(&self.design)
    }

    pub fn calendar(&self, s: &Schedule) -> Result<Calendar> {
        let id = self.calendar_id(s);
        match self.calendars().remove(&id.value) {
            Some(Ok(c)) => Ok(c),
            Some(Err(e)) => bail!("{e}"),
            None => bail!("the calendar calendars/{}.toml was not found ({})", id.value, id.from),
        }
    }

    // ---- settings that a schedule may leave to the project ----

    pub fn calendar_id(&self, s: &Schedule) -> Chosen<String> {
        let own = Some(s.calendar.clone()).filter(|c| !c.is_empty());
        let project = self.defaults.calendar.clone().map(|c| (c, "[defaults]".to_string()));
        Chosen::first(own, None, project, CALENDAR.to_string())
    }

    pub fn alert(&self, s: &Schedule) -> Chosen<Vec<String>> {
        let (care, at) = self.defaults.care(&self.settings.env);
        Chosen::first(s.alert.clone(), None, care.alert.zip(at.alert), Vec::new())
    }

    /// Without a job: for the jobs that do not say it themselves.
    pub fn retry(&self, s: &Schedule, j: Option<&Job>) -> Chosen<u32> {
        let (care, at) = self.defaults.care(&self.settings.env);
        Chosen::first(s.retry, j.and_then(|j| j.retry), care.retry.zip(at.retry), RETRY)
    }

    pub fn timeout(&self, s: &Schedule, j: Option<&Job>) -> Chosen<Option<String>> {
        let (care, at) = self.defaults.care(&self.settings.env);
        let job = j.and_then(|j| j.timeout.clone());
        Chosen::first(s.timeout.clone().map(Some), job.map(Some), care.timeout.map(Some).zip(at.timeout), None)
    }

    fn compile(&self, file: &str) -> Result<PipelineIR> {
        let raw = fs::read_to_string(self.design.join("pipelines").join(file))
            .with_context(|| format!("the pipeline pipelines/{file} was not found"))?;
        let ir = compile_pipeline(&parse_pipe_md(&raw)?, &self.defaults).with_context(|| format!("the pipeline {file} has errors"))?;
        if ir.stages.values().any(|s| matches!(s.kind, StageKind::FlowInput { .. })) {
            bail!("{file} is a subflow: other pipelines use it, and it cannot run on its own");
        }
        Ok(ir)
    }

    /// The ids of the comparisons with their titles.
    pub fn comparisons(&self) -> Vec<(String, String)> {
        let title = |id: &str, d: Result<compare::Def>| d.ok().map(|d| d.title).filter(|t| !t.is_empty()).unwrap_or_else(|| id.to_string());
        compare::def::load_all(&self.design).into_iter().map(|(id, d)| (id.clone(), title(&id, d))).collect()
    }

    /// Both sides of a comparison as sources, when they can be read in this environment.
    fn comparison(&self, id: &str) -> Result<PipelineIR> {
        let ir = compare::def::load(&self.design, id)?.compile(&self.defaults)?;
        engine::check_env(&self.design, &ir, &self.settings.env)?;
        Ok(ir)
    }

    pub fn pipe(&self, file: &str) -> Result<PipeInfo, String> {
        let meta = fs::metadata(self.design.join("pipelines").join(file))
            .map_err(|_| format!("the pipeline pipelines/{file} was not found"))?;
        let stamp = (meta.modified().unwrap_or(SystemTime::UNIX_EPOCH), meta.len());
        let mut cache = self.pipes.lock().expect("no panic while held");
        let now = SystemTime::now();
        if let Some(k) = cache.get(file).filter(|k| k.stamp == stamp && k.until.is_none_or(|t| now < t)) {
            return k.info.clone();
        }
        // The files it uses can change while this one stays the same.
        let nested = fs::read_to_string(self.design.join("pipelines").join(file)).is_ok_and(|t| ["subflow", "format_file", "dataset", "source.db"].iter().any(|w| t.contains(w)));
        let until = nested.then(|| now + Duration::from_secs(2));
        let info = self.compile(file).map_err(|e| format!("{e:#}")).map(|ir| PipeInfo {
            file: file.to_string(),
            id: ir.id.clone(),
            replaces: ir
                .stages
                .values()
                .filter_map(|s| match &s.kind {
                    StageKind::SinkCsv { uri, .. }
                    | StageKind::SinkFixed { uri, .. }
                    | StageKind::SinkParquet { uri, .. }
                    | StageKind::SinkTree { uri, .. }
                    | StageKind::SinkExcel { uri, .. }
                    | StageKind::TransformScd2 { target_uri: uri, .. } => Some(uri.clone()),
                    StageKind::SinkDb { table, mode, .. } if mode == "truncate" => Some(table.clone()),
                    _ => None,
                })
                .collect(),
            params: ir
                .params
                .iter()
                .map(|p| PipeParam { name: p.name.clone(), default: p.default.clone(), required: p.required, date: p.param_type == ir::FieldType::Date, earlier: p.from.is_some() })
                .collect(),
            at_home: ir.stages.values().flat_map(|s| s.path_templates()).any(|t| t.contains("${env.work_dir}")),
            shares: ir
                .stages
                .values()
                .filter_map(|s| match &s.kind {
                    StageKind::TransformScd2 { target_uri, .. } => Some(target_uri.clone()),
                    StageKind::TransformSurrogateKey { key_map: Some(name), .. } => Some(format!("key map {name}")),
                    _ => None,
                })
                .collect(),
            ir: Arc::new(ir),
        });
        cache.insert(file.to_string(), Known { stamp, until, info: info.clone() });
        info
    }

    pub fn pipes(&self) -> Vec<PipeInfo> {
        let Ok(dir) = fs::read_dir(self.design.join("pipelines")) else { return Vec::new() };
        let mut files: Vec<String> = dir
            .flatten()
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".pipe.md"))
            .collect();
        files.sort();
        files.iter().filter_map(|f| self.pipe(f).ok()).collect()
    }

    /// Hand a list in the schedule's own parameters to every job that uses the parameter and has no
    /// value of its own. These jobs run once per value; the others run once, after all of them.
    pub fn share_lists(&self, s: &Schedule) -> Schedule {
        let mut s = s.clone();
        let lists: Vec<Param> = s.params.extract_if(.., |p| !p.list.is_empty()).collect();
        for j in &mut s.jobs {
            for p in &lists {
                if !j.params.iter().any(|x| x.name == p.name) && self.uses(j, &p.name) {
                    j.params.push(p.clone());
                }
            }
            j.one_by_one &= j.each().is_some();
        }
        s
    }

    fn uses(&self, j: &Job, param: &str) -> bool {
        let texts = j.conditions.iter().map(|c| &c.value).chain(&j.call).chain(&j.poll).chain(&j.command);
        let declares = |f: &String| self.pipe(f).is_ok_and(|p| p.params.iter().any(|x| x.name == param));
        let asks = |c: &String| run_if::names(c).contains(&("param", param));
        texts.into_iter().any(|t| names_param(t, param)) || j.run_if.as_ref().is_some_and(asks) || j.pipeline.as_ref().is_some_and(declares)
    }

    /// One run of a schedule and the definition that its batch keeps. Which jobs split is settled
    /// here, so that a pipeline edited half way does not change the jobs of a batch that is running.
    /// The text still has every kind of start, because conditions and the run itself name them.
    pub fn settle(&self, s: &Schedule, slot: &Slot, raw: &str) -> Result<(Schedule, String)> {
        let one = s.at(slot).with_context(|| format!("the schedule has no run “{}”", slot.key()))?;
        if one.params.iter().all(|p| p.list.is_empty()) {
            return Ok((one, raw.to_string()));
        }
        let one = self.share_lists(&one);
        let given = |p: &Param| one.params.iter().any(|x| x.name == p.name);
        let mut whole = Schedule { jobs: one.jobs.clone(), ..s.clone() };
        whole.params.retain(given);
        for w in &mut whole.whens {
            w.params.retain(given);
        }
        let text = def::render(&whole, &def::parse(raw)?.1);
        let kept = def::parse(&text).context("the list could not be given to the jobs, so nothing started")?.0;
        if kept.at(slot).is_none_or(|k| k.jobs.iter().map(Job::each).ne(one.jobs.iter().map(Job::each))) {
            bail!("the list could not be given to the jobs, so nothing started");
        }
        Ok((one, text))
    }

    /// Everything that keeps a schedule from starting. An empty list means it is ready.
    pub fn issues(&self, s: &Schedule) -> Vec<Issue> {
        if s.whens.is_empty() {
            return self.issues_of(s);
        }
        let mut out: Vec<Issue> = Vec::new();
        for (slot, _) in s.starts().iter().filter_map(|w| w.slots().into_iter().next()) {
            let found = s.at(&slot).map(|s| self.issues_of(&s)).unwrap_or_default();
            out.extend(found.into_iter().filter(|i| !out.iter().any(|x| x.job == i.job && x.text == i.text)).collect::<Vec<_>>());
        }
        out
    }

    fn issues_of(&self, s: &Schedule) -> Vec<Issue> {
        let s = &self.share_lists(s);
        let mut out = Vec::new();
        let mut add = |job: Option<&Job>, text: String| {
            let here = text.starts_with(NO_SECRET);
            out.push(Issue { job: job.map(|j| j.id.clone()), text, here });
        };
        if let Err(e) = self.calendar(s) {
            add(None, format!("{e:#}"));
        }
        if s.run_on != "local" {
            add(None, format!("run_on = \"{}\" is not ready yet; only \"local\" can be used for now", s.run_on));
        }
        for j in &s.jobs {
            let mut texts: Vec<&str> = j.conditions.iter().map(|c| c.value.as_str()).collect();
            texts.extend(j.call.as_deref());
            texts.extend(j.poll.as_deref());
            texts.extend(j.command.iter().skip(1).map(String::as_str));
            let mut declared: Option<Vec<PipeParam>> = None;
            let mut replaces = Vec::new();
            if let Some(file) = &j.pipeline {
                match self.pipe(file) {
                    Err(e) => add(Some(j), e),
                    Ok(p) => {
                        if let Err(e) = engine::check_env(&self.design, &p.ir, &self.settings.env) {
                            add(Some(j), format!("The pipeline {file} cannot run in the environment “{}”: {e:#}", self.settings.env));
                        }
                        (declared, replaces) = (Some(p.params), p.replaces);
                    }
                }
            }
            if let Some(Err(e)) = j.compare.as_ref().map(|id| self.comparison(id)) {
                add(Some(j), format!("The comparison {id} cannot run in the environment “{}”: {e:#}", self.settings.env, id = j.compare.as_deref().unwrap_or_default()));
            }
            if let Some(Err(e)) = j.command.first().map(|f| script::locate(&self.design, f)) {
                add(Some(j), format!("{e:#}"));
            }
            if j.worker.is_some() && self.settings.workers.is_empty() {
                add(Some(j), "worker needs workers in [scheduler] of clearpipe.toml, the address where the Master takes other machines".into());
            }
            for name in j.secret.iter().filter(|n| std::env::var(secret_env(n)).is_err()) {
                add(Some(j), format!("{NO_SECRET}; set the environment variable {}", secret_env(name)));
            }
            if let Some(c) = &j.run_if {
                let today = chrono::Utc::now().date_naive();
                let params = self.values(s, j, today, &[]).unwrap_or_default();
                let sample = |a: &str, b: &str| match (a, b) {
                    (_, "status") if a != "param" => Some("done".into()),
                    (_, "rows") if a != "param" => Some("1".into()),
                    _ => self.known(s, j, &params, today, a, b),
                };
                if let Err(e) = run_if::evaluate(c, sample) {
                    add(Some(j), format!("{e:#}"));
                }
            }
            for p in declared.iter().flatten() {
                if p.default.is_none() && !p.earlier && given(s, j, &p.name).is_none() {
                    add(Some(j), format!("the parameter {} is missing; neither the job nor the schedule sets it", p.name));
                }
            }
            if let Some(known) = &declared {
                for p in j.params.iter().filter(|p| !known.iter().any(|k| k.name == p.name)) {
                    add(Some(j), format!("the pipeline has no parameter “{}”", p.name));
                }
            }
            let lists: Vec<&str> = j.params.iter().filter(|p| !p.list.is_empty()).map(|p| p.name.as_str()).collect();
            if lists.len() > 1 {
                add(Some(j), format!("uses the {} lists together, but only one is allowed; give one of these parameters a value", lists.join(" and ")));
            }
            // The values run apart from each other, so the last one would wipe out the rest.
            if let Some(p) = j.each() {
                let own = format!("${{param.{}}}", p.name);
                if let Some(r) = replaces.iter().find(|r| !names_param(r, &p.name)) {
                    add(Some(j), format!("every item of the list writes to {r} and replaces the others. Add {own} to the path or table name; for a dataset add part = \"{own}\""));
                }
            }
            for name in texts.iter().flat_map(|t| def::placeholders(t)) {
                // `param.biz_date:yyyyMM` is still `param.biz_date`.
                let ok = match name.split(':').next().unwrap_or(name).split_once('.') {
                    Some(("param", p)) => {
                        given(s, j, p).is_some() || declared.iter().flatten().any(|k| k.name == p && (k.default.is_some() || k.earlier))
                    }
                    Some(("env", _)) => j.pipeline.is_some() || j.compare.is_some(),
                    _ => false,
                };
                if !ok {
                    add(Some(j), format!("uses ${{{name}}}, which has no value"));
                }
            }
            if j.backup {
                let own = self.targets(s, |x| base_id(&x.id) == j.id);
                let rest = self.targets(s, |x| !x.backup);
                if let Some((t, by)) = own.iter().find_map(|(t, _)| rest.iter().find(|r| r.0 == *t)) {
                    add(Some(j), format!("the backup job and “{by}” both write to {t} and would replace each other when late; write to another place"));
                }
            }
            for c in &j.conditions {
                let Some(name) = &c.connection else {
                    // It would wait for a file with a star in its name, and nobody would know why.
                    if c.kind == "file" && c.value.contains('*') {
                        add(Some(j), format!("the file to wait for must be the full name of one file, without *: {}", c.value));
                    }
                    continue;
                };
                if let Err(e) = self.file_server(name) {
                    add(Some(j), format!("{e:#}"));
                } else if c.value.contains('*') || c.value.ends_with('/') {
                    add(Some(j), format!("the file to wait for in “{name}” must be the full name of one file, not * or a folder: {}", c.value));
                }
            }
            for c in j.conditions.iter().filter(|c| c.kind == "schedule") {
                if !self.schedule_path(&c.value).is_ok_and(|p| p.exists()) {
                    add(Some(j), format!("the schedule “{}” was not found", c.value));
                } else if self.waits_for(&c.value, &s.id, 0) {
                    add(Some(j), format!("it and the schedule “{}” wait for each other", c.value));
                }
            }
        }
        if let Some((job, text)) = self.reads_earlier_dates(s) {
            out.push(Issue { job: Some(job), text, here: false });
        }
        out
    }

    /// A job that reads what this schedule wrote on an earlier date, as a running total does. With
    /// `previous = "independent"` several dates of a backfill run at the same time, so it could read
    /// those files before they are written, and nobody would notice.
    fn reads_earlier_dates(&self, s: &Schedule) -> Option<(String, String)> {
        if s.needs_previous() {
            return None;
        }
        // In the middle of a month, so that a folder or a pattern for one month holds both dates.
        let day = chrono::Utc::now().date_naive().with_day(15)?;
        let before = self.calendar(s).ok()?.prev(day).ok()?;
        let s = self.share_lists(s).for_run(&[]);
        // Days further back that a job asks for, such as the last month end.
        let asked = std::cell::RefCell::new(BTreeSet::from([before]));
        let files = |d: NaiveDate, reads: bool| -> Vec<(&Job, String, String)> {
            let mut out = Vec::new();
            for j in &s.jobs {
                let Some(Ok(p)) = j.pipeline.as_ref().map(|f| self.pipe(f)) else { continue };
                let mut sys = ResolvedParams::default_sys(&self.defaults.timezone);
                sys.insert("today_biz_date".into(), d.to_string());
                sys.insert("calendar".into(), self.calendar_id(&s).value);
                let resolved = self.values(&s, j, d, &[]).and_then(|v| {
                    let known: Vec<UsedParam> = v.into_iter().filter(|v| p.ir.params.iter().any(|x| x.name == v.name)).collect();
                    self.fill_in(&p.ir, &known, sys)
                });
                let Ok(resolved) = resolved else { continue };
                if reads {
                    let dates = resolved.params.values().filter(|v| v.param_type == ir::FieldType::Date).filter_map(|v| ir::dates::parse_day(&v.value));
                    // `date` of a dataset is such a placeholder too.
                    let paths = p.ir.stages.values().flat_map(|x| x.path_templates());
                    let words = paths.flat_map(|t| t.split("${sys.").skip(1)).filter_map(|t| DayWord::parse(t.split(['}', ':']).next()?));
                    let days = resolved.workdays.as_ref().map(|w| words.filter_map(|x| w.day(x).ok()).collect::<Vec<_>>());
                    asked.borrow_mut().extend(dates.chain(days.unwrap_or_default()).filter(|x| *x < d));
                }
                for stage in p.ir.stages.values() {
                    let kind = stage.kind.type_name();
                    if kind != if reads { "source.file" } else { "sink.file" } {
                        continue;
                    }
                    let Some(raw) = stage.path_templates().first().copied() else { continue };
                    let Ok(path) = ir::expand_uri_template(raw, &resolved) else { continue };
                    let place = stage.remote.as_ref().map(|r| r.connection.as_str()).unwrap_or_default();
                    let path = path.split('/').filter(|x| !x.is_empty() && *x != ".").collect::<Vec<_>>().join("/");
                    out.push((j, format!("{place}:{path}"), raw.to_string()));
                }
            }
            out
        };
        let (today, read) = (files(day, false), files(day, true));
        let days = asked.borrow().clone();
        let earlier: Vec<_> = days.into_iter().flat_map(|d| files(d, false)).collect();
        let mut wrong: Vec<(String, String)> = Vec::new();
        for (j, path, raw) in read {
            // A file that every date replaces is not the output of an earlier date.
            let writer = earlier.iter().find(|w| covers(&path, &w.1) && !today.iter().any(|t| t.1 == w.1));
            if let Some((by, ..)) = writer {
                wrong.push((
                    base_id(&j.id).to_string(),
                    format!(
                        "{raw} reads what “{}” wrote on earlier days. Set previous = \"required\" in the schedule settings, or a backfill runs several days together and running totals miss days that are not written yet. If you need only the file of the day, put the date in uri",
                        by.name
                    ),
                ));
            }
        }
        for j in &s.jobs {
            let Some(Ok(p)) = j.pipeline.as_ref().map(|f| self.pipe(f)) else { continue };
            for (name, from) in p.ir.params.iter().filter_map(|x| Some((&x.name, x.from.as_ref()?))).filter(|(n, _)| given(&s, j, n).is_none()) {
                let writes = |w: &&Job| {
                    let Some(Ok(w)) = w.pipeline.as_ref().map(|f| self.pipe(f)) else { return false };
                    let any = w.ir.stages.values().any(|x| x.kind.is_sink() && x.dataset.as_ref().is_some_and(|d| d.name == from.dataset));
                    any
                };
                if let Some(w) = s.jobs.iter().find(writes) {
                    wrong.push((
                        base_id(&j.id).to_string(),
                        format!(
                            "the parameter {name} takes what “{}” wrote on earlier days. Set previous = \"required\" in the schedule settings, or a backfill runs several days together and the value of the day before is not written yet",
                            w.name
                        ),
                    ));
                }
            }
        }
        // The nodes of a pipeline have no fixed order.
        wrong.into_iter().min()
    }

    /// Things that do not keep a schedule from starting but that somebody should know about.
    pub fn warnings(&self, s: &Schedule) -> Vec<Issue> {
        let mail = self.settings.mail.as_ref();
        let targets = self.alert(s).value;
        let mut out: Vec<String> = targets.iter().filter_map(|a| alert::problem(mail, a)).collect();
        out.dedup();
        if s.has_deadline() && targets.is_empty() {
            out.push("there is a deadline but no alert, so a missed deadline is only shown on the pages".into());
        }
        let today = chrono::Utc::now().date_naive();
        if let Err(e) = self.runs(s, today, today + Days::new(14)) {
            out.push(format!("the start dates of the next two weeks could not be worked out: {e:#}"));
        }
        out.extend(self.same_day_overlap(s));
        out.extend(self.reads_before_written(s));
        out.into_iter().map(|text| Issue { job: None, text, here: false }).collect()
    }

    /// Jobs that read a dataset of the same date without waiting for the job that writes it.
    fn reads_before_written(&self, s: &Schedule) -> Vec<String> {
        let uses = |j: &Job, writes: bool| -> Vec<String> {
            let ir = match (&j.pipeline, &j.compare) {
                (Some(f), _) => self.pipe(f).ok().map(|p| p.ir),
                (_, Some(id)) => self.comparison(id).ok().map(Arc::new),
                _ => None,
            };
            let Some(ir) = ir else { return Vec::new() };
            let found = ir.stages.values().filter(|x| x.kind.is_sink() == writes);
            let mut names: Vec<String> = found.filter_map(|x| x.dataset.as_ref().filter(|d| d.date.is_none()).map(|d| d.name.clone())).collect();
            names.sort();
            names.dedup();
            names
        };
        let mut out = Vec::new();
        for w in &s.jobs {
            let written = uses(w, true);
            if written.is_empty() {
                continue;
            }
            let later = s.waits_for(&w.id);
            for r in s.jobs.iter().filter(|r| r.id != w.id && !later.contains(&r.id)) {
                for d in uses(r, false).iter().filter(|d| written.contains(d)) {
                    out.push(format!("“{}” reads the dataset {d}, which “{}” writes, but does not wait for it. Add to “{}”: after = [\"{}\"]", r.name, w.name, r.name, w.id));
                }
            }
        }
        out
    }

    /// What the jobs of a run replace, with the parameters filled in as far as they are known.
    fn targets(&self, s: &Schedule, which: impl Fn(&Job) -> bool) -> Vec<(String, String)> {
        let day = chrono::Utc::now().date_naive();
        let mut out = Vec::new();
        for j in self.share_lists(s).for_run(&[]).jobs.iter().filter(|j| which(j)) {
            let Some(Ok(p)) = j.pipeline.as_ref().map(|f| self.pipe(f)) else { continue };
            let values = self.values(s, j, day, &[]).unwrap_or_default();
            for t in p.replaces {
                let t = ir::fill_params(&t, |name| values.iter().find(|v| v.name == name).map(|v| v.value.clone()));
                out.push((t, j.name.clone()));
            }
        }
        out
    }

    /// Two runs of one date that write to the same place: only the last result stays.
    fn same_day_overlap(&self, s: &Schedule) -> Option<String> {
        if s.starts().iter().map(|w| w.slots().len()).sum::<usize>() < 2 {
            return None;
        }
        let today = chrono::Utc::now().date_naive();
        let mut days: BTreeMap<NaiveDate, Vec<Slot>> = BTreeMap::new();
        for r in self.runs(s, today, today + Days::new(62)).unwrap_or_default() {
            days.entry(r.date).or_default().push(r.slot);
        }
        let mut seen: HashMap<String, String> = HashMap::new();
        let mut groups: Vec<Vec<Slot>> = Vec::new();
        for slots in days.into_values().filter(|x| x.len() > 1) {
            if groups.contains(&slots) {
                continue;
            }
            seen.clear();
            for slot in &slots {
                let run = s.at(slot)?;
                for (t, job) in self.targets(&run, |j| !j.backup) {
                    if let Some(first) = seen.get(&t).filter(|f| **f != slot.key()) {
                        return Some(format!(
                            "on the same day “{first}” and “{}” both write to {t} ({job}), so only the last result stays. To keep both, add ${{param.run_time}} to the path",
                            slot.key()
                        ));
                    }
                    seen.insert(t, slot.key());
                }
            }
            groups.push(slots);
        }
        None
    }

    /// The names of the servers a job can wait for files on. What is wrong with them, `issues` tells.
    pub fn file_servers(&self) -> Vec<String> {
        let all = ir::load_file_servers(&self.design, &self.settings.env).unwrap_or_default();
        let mut names: Vec<String> = all.into_iter().filter(|(_, s)| !matches!(s.kind, FileServerKind::Http { .. })).map(|(n, _)| n).collect();
        names.sort();
        names
    }

    /// The S3 or SFTP server of this name in the environment of the master.
    pub fn file_server(&self, name: &str) -> Result<FileServer> {
        let env = &self.settings.env;
        let found = ir::load_file_servers(&self.design, env)?.remove(name);
        let found = found.with_context(|| format!("connections.toml has no S3 or SFTP connection “{name}” in the environment “{env}”"))?;
        if matches!(found.kind, FileServerKind::Http { .. }) {
            bail!("“{name}” is a REST API and has no files to wait for; use S3 or SFTP");
        }
        Ok(found)
    }

    /// Does schedule `from` wait, directly or not, for `target`?
    fn waits_for(&self, from: &str, target: &str, depth: usize) -> bool {
        if from == target || depth > 20 {
            return true;
        }
        let Ok((s, _)) = self.schedule(from) else { return false };
        s.jobs
            .iter()
            .flat_map(|j| &j.conditions)
            .filter(|c| c.kind == "schedule")
            .any(|c| self.waits_for(&c.value, target, depth + 1))
    }

    pub fn zone(&self, s: &Schedule) -> Tz {
        let name = s.timezone.as_deref().unwrap_or(&self.defaults.timezone);
        name.parse().unwrap_or(chrono_tz::Asia::Hong_Kong)
    }

    /// The moment a business date is due to start.
    pub fn start_at(&self, s: &Schedule, d: NaiveDate) -> i64 {
        local_ms(self.zone(s), d.and_time(s.start_time()))
    }

    /// Every start in a range of business dates, in the order in which they come.
    pub fn runs(&self, s: &Schedule, from: NaiveDate, to: NaiveDate) -> Result<Vec<Run>> {
        self.runs_with(&self.calendar(s)?, s, from, to)
    }

    pub fn runs_with(&self, cal: &Calendar, s: &Schedule, from: NaiveDate, to: NaiveDate) -> Result<Vec<Run>> {
        let zone = self.zone(s);
        let mut out = Vec::new();
        for w in s.starts() {
            let slots = w.slots();
            for (date, stands_for) in Rhythm::new(cal, &w).dates(from, to)? {
                out.extend(slots.iter().map(|(slot, t)| Run {
                    date,
                    at: local_ms(zone, date.and_time(*t)),
                    label: w.label(slot),
                    slot: slot.clone(),
                    moved_from: (stands_for != date).then_some(stands_for),
                    by_hand: w.by_hand(),
                }));
            }
        }
        out.sort_by_key(|r| r.at);
        Ok(out)
    }

    /// The next `n` starts after `now`. Fewer when the holiday table ends before that.
    pub fn upcoming(&self, s: &Schedule, now: i64, n: usize) -> Result<Vec<Run>> {
        if s.only_by_hand() {
            return Ok(Vec::new());
        }
        let mut out: Vec<Run> = Vec::new();
        let mut from = s.first().map_or(self.today(s, now), |f| f.max(self.today(s, now)));
        for _ in 0..14 {
            let to = from + Days::new(31);
            match self.runs(s, from, to) {
                Ok(r) => out.extend(r.into_iter().filter(|r| r.at > now && !r.by_hand)),
                Err(e) if out.is_empty() => {
                    // The month in which the table ends may still have some.
                    let mut day = from;
                    while let Ok(r) = self.runs(s, day, day) {
                        out.extend(r.into_iter().filter(|r| r.at > now && !r.by_hand));
                        day = day + Days::new(1);
                        if out.len() >= n || day > to {
                            break;
                        }
                    }
                    if out.is_empty() {
                        return Err(e);
                    }
                    break;
                }
                Err(_) => break,
            }
            if out.len() >= n {
                break;
            }
            from = to + Days::new(1);
        }
        out.truncate(n);
        Ok(out)
    }

    /// The last business date with a start, `d` itself included.
    pub fn last_date(&self, s: &Schedule, d: NaiveDate) -> Result<NaiveDate> {
        let cal = self.calendar(s)?;
        let mut last = Err(anyhow::anyhow!("there is no start date"));
        for w in s.starts() {
            let r = Rhythm::new(&cal, &w);
            match if r.is_open(d)? { Ok(d) } else { r.prev(d) } {
                Ok(x) if last.as_ref().is_ok_and(|l| *l >= x) => {}
                other => last = other.or(last),
            }
        }
        last
    }

    /// The run before this one, of the same kind of start.
    pub fn previous(&self, s: &Schedule, d: NaiveDate) -> Result<(NaiveDate, Slot)> {
        let w = s.starts().into_iter().find(|w| w.id == s.slot.when).context("this start was not found")?;
        let slots = w.slots();
        let n = slots.iter().position(|x| x.0 == s.slot).unwrap_or(0);
        if n > 0 {
            return Ok((d, slots[n - 1].0.clone()));
        }
        let p = Rhythm::new(&self.calendar(s)?, &w).prev(d)?;
        Ok((p, slots.last().map(|x| x.0.clone()).unwrap_or_default()))
    }

    /// When the jobs of this run have to be done.
    pub fn deadline_at(&self, s: &Schedule, d: NaiveDate) -> Option<i64> {
        let text = s.deadline.as_ref()?;
        match def::parse_span(text) {
            Some(span) => Some(self.start_at(s, d) + span * 1000),
            None => self.time_at(s, d, text),
        }
    }

    pub fn local_time(&self, s: &Schedule, at: i64) -> String {
        utc(at).with_timezone(&self.zone(s)).format("%H:%M").to_string()
    }

    pub fn today(&self, s: &Schedule, now: i64) -> NaiveDate {
        utc(now).with_timezone(&self.zone(s)).date_naive()
    }

    /// The date where the project is, for a project without schedules.
    pub fn today_here(&self, now: i64) -> NaiveDate {
        utc(now).with_timezone(&self.defaults.timezone.parse().unwrap_or(chrono_tz::Asia::Hong_Kong)).date_naive()
    }

    /// `time = "01:30"` on a schedule that starts at 22:00 means the next morning.
    pub fn time_at(&self, s: &Schedule, d: NaiveDate, hhmm: &str) -> Option<i64> {
        let t = def::parse_time(hhmm)?;
        let day = if t < s.start_time() { d.checked_add_days(Days::new(1))? } else { d };
        Some(local_ms(self.zone(s), day.and_time(t)))
    }

    /// The values that reach a job, from the schedule, the job and the person who started it.
    pub fn values(&self, s: &Schedule, j: &Job, d: NaiveDate, manual: &[Param]) -> Result<Vec<UsedParam>> {
        let cal = self.calendar(s)?;
        let time = s.start_time().format("%H%M").to_string();
        let fill = |t: &str| variables(t, d, &time, &cal);
        let mut values: Vec<UsedParam> = Vec::new();
        let mut set = |name: &str, value: String, from: &str| match values.iter_mut().find(|v| v.name == name) {
            Some(v) => (v.value, v.from) = (value, from.to_string()),
            None => values.push(UsedParam { name: name.to_string(), value, from: from.to_string() }),
        };
        // Lowest priority first; a later one replaces an earlier one.
        set("biz_date", d.to_string(), "schedule");
        if !s.slot.time.is_empty() {
            set("run_time", time.clone(), "schedule");
        }
        for (from, params) in [("schedule", &s.params[..]), ("job", &j.params), ("manual", manual)] {
            for p in params {
                set(&p.name, fill(&p.value)?, from);
            }
        }
        Ok(values)
    }

    /// The value of `param.x`, `schedule.x` in a `run_if`.
    pub fn known(&self, s: &Schedule, j: &Job, values: &[UsedParam], d: NaiveDate, group: &str, name: &str) -> Option<String> {
        match (group, name) {
            ("schedule", "when") => Some(s.slot.when.clone()),
            ("schedule", v) => {
                let time = s.start_time().format("%H%M").to_string();
                variables(&format!("${{schedule.{v}}}"), d, &time, &self.calendar(s).ok()?).ok()
            }
            ("param", p) => {
                let given = |p: &str| values.iter().find(|v| v.name == p).map(|v| v.value.clone());
                let declared = j.pipeline.as_ref().and_then(|f| self.pipe(f).ok()?.params.into_iter().find(|x| x.name == p));
                // What an earlier day left is only known when the job starts.
                let value = given(p).or_else(|| declared.as_ref().filter(|x| !x.earlier)?.default.clone())?;
                match DayWord::parse(&value).filter(|_| declared.is_some_and(|x| x.date)) {
                    None => Some(value),
                    Some(word) => {
                        let day = given("biz_date").and_then(|v| ir::dates::parse_day(&v)).unwrap_or(d);
                        Workdays::with(self.calendar(s).ok()?, day).day(word).ok().map(|d| d.to_string())
                    }
                }
            }
            _ => None,
        }
    }

    /// Everything a job needs to run, plus a record of each value and where it came from.
    pub fn prepare(&self, s: &Schedule, j: &Job, d: NaiveDate, manual: &[Param], attempt: i64) -> Result<Prepared> {
        let mut values = self.values(s, j, d, manual)?;
        let sys = || {
            let mut sys = ResolvedParams::default_sys(&self.defaults.timezone);
            sys.insert("calendar".into(), self.calendar_id(s).value);
            sys.insert("today_biz_date".into(), d.to_string());
            sys
        };
        if let Some(id) = &j.compare {
            // Its conditions can name what the environment has, such as a folder.
            let ir = compare::def::load(&self.design, id)?.compile(&self.defaults)?;
            values.retain(|v| v.name == "biz_date");
            let resolved = self.fill_in(&ir, &values, sys())?;
            return Ok(Prepared { ir: None, resolved, used: values });
        }
        let Some(file) = &j.pipeline else {
            let mut resolved = ResolvedParams { sys: ResolvedParams::default_sys(&self.defaults.timezone), ..Default::default() };
            resolved.params.extend(values.iter().map(|v| (v.name.clone(), untyped(v))));
            return Ok(Prepared { ir: None, resolved, used: values });
        };
        let ir = self.compile(file)?;
        values.retain(|v| ir.params.iter().any(|p| p.name == v.name));
        let mut sys = sys();
        sys.insert("attempt_id".into(), attempt.to_string());
        let resolved = engine::with_remembered(&ir, self.fill_in(&ir, &values, sys)?)?;
        // The record names the day, and a second try works with the same one.
        for v in values.iter_mut().filter(|v| DayWord::parse(&v.value).is_some()) {
            v.value = resolved.params.get(&v.name).map_or(std::mem::take(&mut v.value), |p| p.value.clone());
        }
        for p in &ir.params {
            if let (false, Some(v)) = (values.iter().any(|v| v.name == p.name), resolved.params.get(&p.name)) {
                values.push(UsedParam { name: p.name.clone(), value: v.value.clone(), from: "pipeline".into() });
            }
        }
        Ok(Prepared { ir: Some(ir), resolved, used: values })
    }

    /// What a condition of the job may name: also values that its pipeline has no use for, such as
    /// the date in the name of a file it only waits for.
    pub fn for_conditions(&self, s: &Schedule, j: &Job, d: NaiveDate, manual: &[Param]) -> Result<ResolvedParams> {
        let mut resolved = self.prepare(s, j, d, manual, 1)?.resolved;
        for v in self.values(s, j, d, manual)? {
            resolved.params.entry(v.name.clone()).or_insert_with(|| untyped(&v));
        }
        Ok(resolved)
    }

    fn fill_in(&self, ir: &PipelineIR, values: &[UsedParam], sys: HashMap<String, String>) -> Result<ResolvedParams> {
        let over = values.iter().map(|v| (v.name.clone(), v.value.clone())).collect();
        let mut resolved = resolve_params(&self.design, &ir.param_sets, &ir.params, &self.settings.env, &over, Some(sys))?;
        for v in values {
            if let Some(p) = resolved.params.get_mut(&v.name) {
                p.source = source(&v.from);
            }
        }
        Ok(resolved)
    }

    /// The same as [`Self::prepare`] gave to the master, in the program that does the job.
    pub fn resolve(&self, o: &Order) -> Result<(PipelineIR, ResolvedParams)> {
        let ir = self.compile(&o.file)?;
        // The pipeline fills in its own defaults, and the records say so.
        let given: Vec<UsedParam> = o.values.iter().filter(|v| v.from != "pipeline").cloned().collect();
        let resolved = engine::with_remembered(&ir, self.fill_in(&ir, &given, o.sys.clone())?)?;
        Ok((ir, resolved))
    }
}

/// No pipeline says what the type is; only a date is written differently in a text.
fn untyped(v: &UsedParam) -> ParamValue {
    let is_day = v.value.len() == 10 && ir::dates::parse_day(&v.value).is_some();
    let param_type = if is_day { ir::FieldType::Date } else { ir::FieldType::String };
    ParamValue { value: v.value.clone(), param_type, source: source(&v.from) }
}

pub struct Prepared {
    pub ir: Option<PipelineIR>,
    pub resolved: ResolvedParams,
    pub used: Vec<UsedParam>,
}

fn source(from: &str) -> ParamSource {
    if from == "manual" { ParamSource::Runtime } else { ParamSource::Sequence }
}

/// Would reading `read` (a file, a folder, or a name with `*`) take the file `path`?
fn covers(read: &str, path: &str) -> bool {
    // A dataset is read by its day, which can be a file or a folder.
    if path.strip_prefix(read).is_some_and(|rest| rest.is_empty() || rest == ".parquet" || rest.starts_with('/') && !rest[1..].contains('/')) {
        return true;
    }
    let (Some((dir, pattern)), Some((folder, name))) = (read.rsplit_once('/'), path.rsplit_once('/')) else { return false };
    dir == folder && pattern.contains('*') && connectors::remote::name_filter(pattern).is_ok_and(|fits| fits(name))
}

/// Does the text use this parameter, with or without a date pattern after it?
fn names_param(text: &str, name: &str) -> bool {
    def::placeholders(text).iter().any(|p| p.split(':').next().and_then(|p| p.strip_prefix("param.")) == Some(name))
}

fn given(s: &Schedule, j: &Job, name: &str) -> Option<()> {
    let auto = name == "biz_date" || (name == "run_time" && s.starts().iter().any(|w| w.slots().len() > 1));
    (auto || j.params.iter().chain(&s.params).any(|p| p.name == name)).then_some(())
}

/// One start on one business date.
#[derive(Debug, Clone, Serialize)]
pub struct Run {
    pub date: NaiveDate,
    pub at: i64,
    pub slot: Slot,
    pub label: String,
    /// The day that a holiday moved.
    pub moved_from: Option<NaiveDate>,
    /// Nobody expects it until somebody starts it.
    pub by_hand: bool,
}

/// Replace `${schedule.*}`.
pub fn variables(text: &str, d: NaiveDate, time: &str, cal: &Calendar) -> Result<String> {
    let mut out = text.replace("${schedule.run_time}", time);
    if out.contains("${schedule.biz_date}") {
        out = out.replace("${schedule.biz_date}", &d.to_string());
    }
    if out.contains("${schedule.prev_biz_date}") {
        out = out.replace("${schedule.prev_biz_date}", &cal.prev(d)?.to_string());
    }
    if out.contains("${schedule.month_end}") {
        let end = d.with_day(1).and_then(|f| f.checked_add_months(Months::new(1))).and_then(|n| n.pred_opt());
        out = out.replace("${schedule.month_end}", &end.context("the date is out of range")?.to_string());
    }
    Ok(out)
}

pub fn utc(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or_default()
}

/// A local time that a clock change skips moves an hour later; a doubled one takes the first.
fn local_ms(tz: Tz, t: NaiveDateTime) -> i64 {
    let at = tz.from_local_datetime(&t).earliest();
    at.or_else(|| tz.from_local_datetime(&(t + chrono::Duration::hours(1))).earliest())
        .map_or_else(|| t.and_utc().timestamp_millis(), |x| x.timestamp_millis())
}
