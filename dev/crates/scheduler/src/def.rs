//! `schedules/<id>.sched.md`: reading, checking and writing back.
//!
//! The file is written in one fixed layout. Notes, TOML comments and extra sections that a person
//! typed survive an edit made on the diagram; headings, numbering and the overview table are
//! regenerated.

use std::collections::{BTreeMap, HashSet};

use anyhow::{bail, Context, Result};
use chrono::{NaiveDate, NaiveTime};
pub use ir::defaults::parse_span;
use ir::defaults::MOST_RETRIES;
use serde::{Deserialize, Serialize};
use toml_edit::{DocumentMut, InlineTable, Item, Table, Value};

use crate::run_if;
use crate::when::{Slot, When};

pub const VARIABLES: [&str; 4] = ["biz_date", "prev_biz_date", "month_end", "run_time"];
const CONDITION_KINDS: [&str; 4] = ["file", "schedule", "time", "notify"];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Param {
    pub name: String,
    #[serde(default)]
    pub value: String,
    /// `region = ["HK", "JP"]`: a job runs once for every value. On a schedule this holds for all
    /// jobs that use the parameter. `value` is empty then.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub list: Vec<String>,
}

impl Param {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self { name: name.into(), value: value.into(), list: Vec::new() }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Condition {
    pub kind: String,
    pub value: String,
    /// For a file: the server in `connections.toml` that it comes to. Not set: this machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Job {
    pub id: String,
    pub name: String,
    pub note: String,
    /// File name under `pipelines/`. Exactly one of `pipeline`, `compare`, `call` and `command` is set.
    pub pipeline: Option<String>,
    /// The id of a comparison under `compares/`.
    pub compare: Option<String>,
    /// `POST https://…`
    pub call: Option<String>,
    /// A file under `scripts/`, then its arguments.
    pub command: Vec<String>,
    /// Names only. A call has one at most.
    pub secret: Vec<String>,
    /// `no`, `callback` or `poll`.
    pub wait: String,
    pub poll: Option<String>,
    /// The other side recognises a repeated request id, so an unclear failure may be sent again.
    pub repeatable: bool,
    pub after: Vec<String>,
    /// The first job in `after` that is done lets this one start; the others are not waited for.
    pub after_any: bool,
    pub any: bool,
    pub conditions: Vec<Condition>,
    pub params: Vec<Param>,
    /// With a list in `params`: each value waits for the one before it.
    pub one_by_one: bool,
    /// The name of the machine that has to do it.
    pub worker: Option<String>,
    /// Memory for this job. With Workers that Kubernetes opens: that of its Worker.
    pub memory_mb: Option<u32>,
    /// Cores of the Worker that Kubernetes opens for it.
    pub cores: Option<u32>,
    pub retry: Option<u32>,
    pub timeout: Option<String>,
    pub wait_limit: Option<String>,
    /// An SQL condition, such as `param.report = 'monthly'`. When it is false the job is skipped.
    pub run_if: Option<String>,
    /// Only runs when the deadline has passed and the others are not done.
    pub backup: bool,
    /// The deadline does not wait for this job.
    pub late_ok: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Schedule {
    pub id: String,
    pub name: String,
    pub note: String,
    /// Empty: that of the project.
    pub calendar: String,
    /// How this schedule starts; empty when `whens` says it.
    pub start: Vec<String>,
    pub days: String,
    pub holiday: String,
    pub deadline: Option<String>,
    pub whens: Vec<When>,
    /// The run this definition was made ready for by [`Schedule::at`].
    #[serde(skip)]
    pub slot: Slot,
    /// That run in words; empty when a date has only one.
    #[serde(skip)]
    pub slot_label: String,
    /// `required` or `independent`.
    pub previous: String,
    pub run_on: String,
    pub timezone: Option<String>,
    pub first_date: Option<String>,
    /// What to do when a schedule that is waited for rests that day: `ask` a person, or go on
    /// with its `latest` business date.
    pub when_off: String,
    /// Who hears about a failure: mail addresses, or names of chat channels.
    /// `None`: those of the project. An empty list: nobody.
    pub alert: Option<Vec<String>>,
    /// For jobs that do not say it themselves; `None`: as in the project.
    pub retry: Option<u32>,
    pub timeout: Option<String>,
    pub params: Vec<Param>,
    pub jobs: Vec<Job>,
}

impl Job {
    /// The parameter that has a list, when this job runs once per value.
    pub fn each(&self) -> Option<&Param> {
        self.params.iter().find(|p| !p.list.is_empty())
    }
}

/// The job as written in the file that a job of a run belongs to: `load` for `load:HK`.
pub fn base_id(id: &str) -> &str {
    id.split_once(':').map_or(id, |x| x.0)
}

impl Schedule {
    pub fn job(&self, id: &str) -> Option<&Job> {
        self.jobs.iter().find(|j| j.id == id)
    }

    /// The jobs of one run: a job with a list becomes one ordinary job per value, `load:HK`,
    /// `load:JP` and so on. Jobs with the same list form branches: `load:HK` waits for `extract:HK`
    /// only. Any other job waits for all values. A value given for this run only takes the place of
    /// the list.
    pub fn for_run(&self, manual: &[Param]) -> Schedule {
        let values = |j: &Job| {
            j.each().map(|p| match manual.iter().find(|m| m.name == p.name) {
                Some(m) => (p.name.clone(), vec![m.value.clone()]),
                None => (p.name.clone(), p.list.clone()),
            })
        };
        let same = |a: &(String, Vec<String>), b: &(String, Vec<String>)| {
            a.0 == b.0 && a.1.len() == b.1.len() && a.1.iter().all(|v| b.1.contains(v))
        };
        // What a job, or one value of it, waits for.
        let after = |j: &Job, own: Option<(&(String, Vec<String>), &str)>| -> Vec<String> {
            let up = j.after.iter().filter_map(|a| self.job(a));
            up.flat_map(|a| match (values(a), own) {
                (None, _) => vec![a.id.clone()],
                (Some(v), Some((mine, value))) if same(&v, mine) => vec![format!("{}:{value}", a.id)],
                (Some((_, list)), _) => list.iter().map(|x| format!("{}:{x}", a.id)).collect(),
            })
            .collect()
        };
        let mut jobs: Vec<Job> = Vec::new();
        for j in &self.jobs {
            let Some(mine) = values(j) else {
                jobs.push(Job { after: after(j, None), ..j.clone() });
                continue;
            };
            for (n, value) in mine.1.iter().enumerate() {
                let mut one = Job {
                    id: format!("{}:{value}", j.id),
                    name: format!("{} {value}", j.name),
                    after: after(j, Some((&mine, value))),
                    ..j.clone()
                };
                if let Some(p) = one.params.iter_mut().find(|p| p.name == mine.0) {
                    *p = Param::new(&mine.0, value);
                }
                if j.one_by_one && n > 0 {
                    one.after.extend(jobs.last().map(|x| x.id.clone()));
                }
                jobs.push(one);
            }
        }
        Schedule { jobs, ..self.clone() }
    }

    pub fn needs_previous(&self) -> bool {
        self.previous == "required"
    }

    /// Every kind of start this schedule has.
    pub fn starts(&self) -> Vec<When> {
        if !self.whens.is_empty() {
            let own = |w: &When| When { deadline: w.deadline.clone().or(self.deadline.clone().filter(|_| !w.by_hand())), ..w.clone() };
            return self.whens.iter().map(own).collect();
        }
        vec![When {
            id: self.slot.when.clone(),
            days: self.days.clone(),
            holiday: self.holiday.clone(),
            start: self.start.clone(),
            deadline: self.deadline.clone(),
            ..Default::default()
        }]
    }

    /// The schedule as one of its runs sees it: with that start's own parameters and deadline.
    pub fn at(&self, slot: &Slot) -> Option<Schedule> {
        let me = Schedule { slot: Slot { when: slot.when.clone(), ..Default::default() }, ..self.clone() };
        let w = me.starts().into_iter().find(|w| w.id == slot.when)?;
        // A batch keeps its name when somebody later adds or removes other times.
        let all = w.slots();
        all.iter().find(|x| x.0 == *slot).or(all.first().filter(|_| slot.time.is_empty() || all.len() == 1))?;
        let slot_label = w.label(slot);
        let mut params = self.params.clone();
        for p in &w.params {
            match params.iter_mut().find(|x| x.name == p.name) {
                Some(x) => *x = p.clone(),
                None => params.push(p.clone()),
            }
        }
        Some(Schedule {
            start: w.start,
            days: w.days,
            holiday: w.holiday,
            deadline: w.deadline,
            params,
            whens: Vec::new(),
            slot: slot.clone(),
            slot_label,
            ..self.clone()
        })
    }

    pub fn start_time(&self) -> NaiveTime {
        let all: Vec<_> = self.starts().iter().flat_map(|w| w.slots()).collect();
        let mine = all.iter().find(|x| x.0 == self.slot).or(all.iter().min_by_key(|x| x.1));
        mine.map_or(NaiveTime::MIN, |x| x.1)
    }

    /// Nothing of it starts by itself.
    pub fn only_by_hand(&self) -> bool {
        self.starts().iter().all(When::by_hand)
    }

    pub fn has_deadline(&self) -> bool {
        self.starts().iter().any(|w| w.deadline.is_some())
    }

    pub fn first(&self) -> Option<NaiveDate> {
        self.first_date.as_ref().and_then(|d| d.parse().ok())
    }

    /// `id` and every job that depends on it, directly or not.
    pub fn downstream(&self, id: &str) -> HashSet<String> {
        let mut out = HashSet::from([id.to_string()]);
        loop {
            let more: Vec<String> = self
                .jobs
                .iter()
                .filter(|j| !out.contains(&j.id) && j.after.iter().any(|a| out.contains(a)))
                .map(|j| j.id.clone())
                .collect();
            if more.is_empty() {
                return out;
            }
            out.extend(more);
        }
    }
}

impl Schedule {
    /// The jobs that can only start when `id` is done. Unlike [`Schedule::downstream`] it leaves
    /// out a job that another one can start too.
    pub fn waits_for(&self, id: &str) -> HashSet<String> {
        let mut out = HashSet::from([id.to_string()]);
        loop {
            let held = |j: &&Job| match j.after_any {
                true => j.after.iter().all(|a| out.contains(a)),
                false => j.after.iter().any(|a| out.contains(a)),
            };
            let more: Vec<String> =
                self.jobs.iter().filter(|j| !out.contains(&j.id) && !j.after.is_empty()).filter(held).map(|j| j.id.clone()).collect();
            if more.is_empty() {
                return out;
            }
            out.extend(more);
        }
    }
}

pub fn parse_time(s: &str) -> Option<NaiveTime> {
    (s.len() == 5).then(|| NaiveTime::parse_from_str(s, "%H:%M").ok()).flatten()
}

pub fn is_id(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_alphabetic()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

// ---- text layout ----

/// One job section or the schedule section, as written in the file.
#[derive(Debug, Clone, Default)]
struct Block {
    name: String,
    note: String,
    toml: String,
    tail: String,
}

/// A schedule file split into its parts.
#[derive(Debug, Clone, Default)]
pub struct Document {
    head: Block,
    intro: String,
    whens: Vec<(String, Block)>,
    jobs: Vec<(String, Block)>,
    extra: String,
}

/// A piece of the file as the page shows it.
#[derive(Debug, Clone, Serialize)]
pub struct Section {
    pub key: String,
    pub label: String,
    pub auto: bool,
    pub text: String,
}

const SCHEDULE_TITLE: &str = "## 1. Schedule settings";
const LIST_TITLE: &str = "## 2. Jobs";
const JOBS_TITLE: &str = "## 3. Job definitions";
/// What older files have in the places that are written anew: headings, and lines above the settings.
const OLD_TITLES: [&str; 2] = ["## 2. 工作一覽", "## 3. 工作定義"];
const WRITTEN: [&str; 4] = ["> **After**", "> **Starts**", "> **上游**", "> **開始**"];

fn heading_name(h: &str) -> String {
    let t = h.trim_start_matches('#').trim();
    let t = match t.split_once(' ') {
        Some((n, rest)) if n.starts_with(|c: char| c.is_ascii_digit()) && n.bytes().all(|b| b.is_ascii_digit() || b == b'.') => rest,
        _ => t,
    };
    // Drop the generated "(`id` · pipeline)" suffix. Older files have it in Chinese.
    for (open, close) in [(" (`", ')'), ("（`", '）')] {
        if let Some(i) = t.rfind(open).filter(|_| t.ends_with(close)) {
            return t[..i].trim().to_string();
        }
    }
    t.trim().to_string()
}

/// Split the file. Every heading outside a fence starts a new part.
pub fn parse(raw: &str) -> Result<(Schedule, Document)> {
    let raw = raw.replace('\r', "");
    let mut parts: Vec<(String, Vec<String>)> = vec![(String::new(), Vec::new())];
    let mut fence: Option<(&str, usize)> = None;
    for (n, line) in raw.lines().enumerate() {
        if let Some((mark, _)) = fence {
            if line.starts_with(mark) {
                fence = None;
            }
        } else if line.starts_with("~~~~") || line.starts_with("```") {
            fence = Some((if line.starts_with('~') { "~~~~" } else { "```" }, n + 1));
        } else if ["# ", "## ", "### "].iter().any(|h| line.starts_with(h)) {
            parts.push((line.to_string(), Vec::new()));
            continue;
        }
        parts.last_mut().expect("never empty").1.push(line.to_string());
    }
    if let Some((_, n)) = fence {
        bail!("The settings that begin on line {n} do not end with ~~~~");
    }

    let mut doc = Document::default();
    let mut schedule: Option<Schedule> = None;
    let mut jobs: Vec<Job> = Vec::new();
    let mut whens: Vec<When> = Vec::new();
    for (heading, body) in parts {
        let fences: Vec<usize> = (0..body.len()).filter(|i| body[*i].starts_with("~~~~toml ")).collect();
        let kind = fences.first().map(|i| body[*i]["~~~~toml ".len()..].trim().to_string());
        let name = heading_name(&heading);
        match kind.as_deref() {
            None if heading.starts_with("# ") => {
                doc.head.name = name;
                doc.intro = body.join("\n").trim().to_string();
            }
            None if heading == LIST_TITLE || heading == JOBS_TITLE || OLD_TITLES.contains(&heading.as_str()) => {
                let note: Vec<&String> = body.iter().filter(|l| !l.starts_with('|')).collect();
                let note = note.iter().map(|l| l.as_str()).collect::<Vec<_>>().join("\n");
                push_text(&mut doc.extra, note.trim());
            }
            None => push_text(&mut doc.extra, format!("{heading}\n{}", body.join("\n")).trim()),
            Some(kind @ ("schedule" | "job" | "when")) => {
                let at = if kind == "schedule" { "Schedule settings".to_string() } else { name.clone() };
                if fences.len() > 1 {
                    bail!("{at}: only one block of settings under each heading; every job and every start needs its own ### heading");
                }
                let open = fences[0];
                let close = (open + 1..body.len()).find(|i| body[*i].starts_with("~~~~")).expect("fences are closed");
                let note: Vec<&str> =
                    body[..open].iter().map(|l| l.as_str()).filter(|l| !WRITTEN.iter().any(|w| l.starts_with(w))).collect();
                let block = Block {
                    name,
                    note: note.join("\n").trim().to_string(),
                    toml: body[open + 1..close].join("\n"),
                    tail: body[close + 1..].join("\n").trim().to_string(),
                };
                if kind == "schedule" {
                    if schedule.is_some() {
                        bail!("there can be only one block of schedule settings");
                    }
                    schedule = Some(read_schedule(&block)?);
                    // The settings may stand right under the title of the file.
                    let title = if heading.starts_with("# ") { block.name.clone() } else { std::mem::take(&mut doc.head.name) };
                    doc.head = Block { name: title, ..block };
                } else if kind == "when" {
                    let w = read_when(&block)?;
                    doc.whens.push((w.id.clone(), block));
                    whens.push(w);
                } else {
                    let j = read_job(&block)?;
                    doc.jobs.push((j.id.clone(), block));
                    jobs.push(j);
                }
            }
            Some(other) => bail!("unknown block “{other}”; a schedule file has only schedule, when and job"),
        }
    }
    let mut s = schedule.context("the schedule settings (~~~~toml schedule) were not found")?;
    s.name = if doc.head.name.is_empty() { s.id.clone() } else { doc.head.name.clone() };
    s.jobs = jobs;
    s.whens = whens;
    check(&s)?;
    Ok((s, doc))
}

fn push_text(to: &mut String, text: &str) {
    if !text.is_empty() {
        if !to.is_empty() {
            to.push_str("\n\n");
        }
        to.push_str(text);
    }
}

// ---- TOML in ----

struct Reader<'a> {
    at: &'a str,
    doc: DocumentMut,
}

impl<'a> Reader<'a> {
    fn new(at: &'a str, toml: &str, known: &[&str]) -> Result<Self> {
        let doc: DocumentMut = toml.parse().map_err(|e: toml_edit::TomlError| {
            anyhow::anyhow!("{at}: the settings are not written correctly: {}", e.to_string().trim())
        })?;
        for (k, _) in doc.iter() {
            if !known.contains(&k) {
                bail!("{at}: unknown setting “{k}”; it can be {}", known.join(", "));
            }
        }
        Ok(Self { at, doc })
    }

    fn text(&self, k: &str) -> Result<Option<String>> {
        match self.doc.get(k) {
            None => Ok(None),
            Some(v) => match v.as_str() {
                Some(s) => Ok(Some(s.trim().to_string()).filter(|s| !s.is_empty())),
                None => bail!("{}: {k} must be text in quotes", self.at),
            },
        }
    }

    fn retry(&self) -> Result<Option<u32>> {
        let Some(v) = self.doc.get("retry") else { return Ok(None) };
        let n = v.as_integer().and_then(|n| u32::try_from(n).ok()).filter(|n| *n <= MOST_RETRIES);
        n.map(Some).with_context(|| format!("{}: retry must be a number from 0 to {MOST_RETRIES}", self.at))
    }

    fn above_0(&self, k: &str) -> Result<Option<u32>> {
        let Some(v) = self.doc.get(k) else { return Ok(None) };
        let n = v.as_integer().and_then(|n| u32::try_from(n).ok()).filter(|n| *n > 0);
        n.map(Some).with_context(|| format!("{}: {k} must be a number above 0", self.at))
    }

    fn need(&self, k: &str) -> Result<String> {
        self.text(k)?.with_context(|| format!("{}: “{k}” is missing", self.at))
    }

    fn choice(&self, k: &str, default: &str, allowed: &[&str]) -> Result<String> {
        let v = self.text(k)?.unwrap_or_else(|| default.to_string());
        if !allowed.contains(&v.as_str()) {
            bail!("{}: {k} can only be {}", self.at, allowed.join(", "));
        }
        Ok(v)
    }

    /// A list of texts. With `ones`, a single text will do as well.
    fn list(&self, k: &str, like: &str, ones: bool) -> Result<Vec<String>> {
        let how = || format!("{}: write {k} as {like}", self.at);
        let mut out = Vec::new();
        if let Some(v) = self.doc.get(k) {
            if let Some(one) = v.as_str().filter(|x| ones && !x.trim().is_empty()) {
                return Ok(vec![one.trim().to_string()]);
            }
            for x in v.as_array().with_context(how)? {
                let x = x.as_str().with_context(how)?.trim().to_string();
                if !out.contains(&x) {
                    out.push(x);
                }
            }
        }
        Ok(out)
    }

    /// A list in which the same text may stand twice.
    fn words(&self, k: &str, like: &str) -> Result<Vec<String>> {
        let how = || format!("{}: write {k} as {like}", self.at);
        let Some(v) = self.doc.get(k) else { return Ok(Vec::new()) };
        let all = v.as_array().with_context(how)?.iter().map(plain_text).collect::<Option<Vec<_>>>().with_context(how)?;
        if all.first().is_none_or(|f| f.trim().is_empty()) {
            bail!(how());
        }
        Ok(all)
    }

    /// `20` may be written without quotes.
    fn days(&self) -> Result<String> {
        match self.doc.get("days").and_then(|v| v.as_integer()) {
            Some(n) => Ok(n.to_string()),
            None => Ok(self.text("days")?.unwrap_or_default()),
        }
    }

    fn flag(&self, k: &str) -> Result<bool> {
        match self.doc.get(k) {
            None => Ok(false),
            Some(v) => v.as_bool().with_context(|| format!("{}: {k} must be true or false", self.at)),
        }
    }

    fn params(&self) -> Result<Vec<Param>> {
        let Some(item) = self.doc.get("params") else { return Ok(Vec::new()) };
        let t = item.as_table_like().with_context(|| format!("{}: write params as {{ region = \"HK\" }}", self.at))?;
        let mut out = Vec::new();
        for (k, v) in t.iter() {
            if !is_id(k) {
                bail!("{}: the parameter “{k}” can only have letters, digits and _", self.at);
            }
            if let Some(Value::Array(a)) = v.as_value() {
                let list: Option<Vec<String>> = a.iter().map(plain_text).collect();
                let list = list.with_context(|| format!("{}: the list of the parameter {k} can only have text or numbers", self.at))?;
                if list.is_empty() {
                    bail!("{}: the list of the parameter {k} is empty", self.at);
                }
                out.push(Param { list, ..Param::new(k, "") });
                continue;
            }
            let value = v.as_value().and_then(plain_text);
            let value = value.with_context(|| format!("{}: the parameter {k} must be one value", self.at))?;
            check_variables(self.at, &value)?;
            out.push(Param::new(k, value));
        }
        Ok(out)
    }
}

fn plain_text(v: &Value) -> Option<String> {
    Some(match v {
        Value::String(s) => s.value().clone(),
        Value::Integer(n) => n.value().to_string(),
        Value::Float(n) => n.display_repr().trim().to_string(),
        Value::Boolean(b) => b.value().to_string(),
        Value::Datetime(d) => d.value().to_string(),
        Value::Array(_) | Value::InlineTable(_) => return None,
    })
}

fn check_variables(at: &str, text: &str) -> Result<()> {
    for name in placeholders(text) {
        let known = name.strip_prefix("schedule.").is_some_and(|v| VARIABLES.contains(&v));
        if !known {
            let list: Vec<String> = VARIABLES.iter().map(|v| format!("${{schedule.{v}}}")).collect();
            bail!("{at}: unknown variable “${{{name}}}”; it can be {}", list.join(", "));
        }
    }
    Ok(())
}

/// The names inside `${…}`.
pub fn placeholders(text: &str) -> Vec<&str> {
    text.split("${").skip(1).filter_map(|p| p.split_once('}').map(|x| x.0)).collect()
}

fn read_schedule(b: &Block) -> Result<Schedule> {
    let at = "Schedule settings";
    let r = Reader::new(
        at,
        &b.toml,
        &[
            "id", "calendar", "start", "days", "holiday", "deadline", "previous", "run_on", "timezone", "first_date",
            "when_off", "alert", "retry", "timeout", "params",
        ],
    )?;
    let s = Schedule {
        id: r.need("id")?,
        name: String::new(),
        note: b.note.clone(),
        calendar: r.text("calendar")?.unwrap_or_default(),
        start: r.list("start", START_LIKE, true)?,
        days: r.days()?,
        holiday: r.text("holiday")?.unwrap_or_default(),
        deadline: r.text("deadline")?,
        whens: Vec::new(),
        slot: Slot::default(),
        slot_label: String::new(),
        previous: r.choice("previous", "independent", &["required", "independent"])?,
        run_on: r.choice("run_on", "local", &["local", "cluster", "kubernetes"])?,
        timezone: r.text("timezone")?,
        first_date: r.text("first_date")?,
        when_off: r.choice("when_off", "ask", &["ask", "latest"])?,
        alert: r.doc.contains_key("alert").then(|| r.list("alert", "[\"ops@example.com\"]", false)).transpose()?,
        retry: r.retry()?,
        timeout: r.text("timeout")?,
        params: r.params()?,
        jobs: Vec::new(),
    };
    if s.params.iter().any(|p| p.name == "biz_date") {
        bail!("{at}: the scheduler gives biz_date by itself, so leave it out; a job that needs another day can set its own");
    }
    Ok(s)
}

const START_LIKE: &str = "\"22:00\", [\"10:00\", \"14:00\"] or \"manual\"";

fn read_when(b: &Block) -> Result<When> {
    let at = if b.name.is_empty() { "Start" } else { b.name.as_str() };
    let r = Reader::new(at, &b.toml, &["id", "days", "holiday", "start", "deadline", "params"])?;
    let w = When {
        id: r.need("id")?,
        name: b.name.clone(),
        note: b.note.clone(),
        days: r.days()?,
        holiday: r.text("holiday")?.unwrap_or_default(),
        start: r.list("start", START_LIKE, true)?,
        deadline: r.text("deadline")?,
        params: r.params()?,
    };
    if w.params.iter().any(|p| p.name == "biz_date") {
        bail!("{at}: the scheduler gives biz_date by itself, so leave it out");
    }
    Ok(w)
}

fn read_job(b: &Block) -> Result<Job> {
    let at = if b.name.is_empty() { "job" } else { b.name.as_str() };
    let r = Reader::new(
        at,
        &b.toml,
        &[
            "id", "pipeline", "compare", "call", "command", "secret", "wait", "poll", "repeatable", "after", "require", "params", "one_by_one",
            "worker", "memory_mb", "cores", "retry", "timeout", "wait_limit", "run_if", "backup", "late_ok",
        ],
    )?;
    let id = r.need("id")?;
    let like = "[\"job id\"], or { any = [\"job id\", \"job id\"] } to start when the first of them is done";
    let (after, after_any) = match r.doc.get("after").and_then(|v| v.as_table_like()) {
        None => (r.list("after", like, false)?, false),
        Some(t) => {
            let how = || format!("{at}: write after as {like}");
            let (key, list) = t.iter().next().with_context(how)?;
            if t.len() != 1 || !["any", "all"].contains(&key) {
                bail!(how());
            }
            let mut ids: Vec<String> = Vec::new();
            for x in list.as_array().with_context(how)? {
                let x = x.as_str().with_context(how)?.trim().to_string();
                if !ids.contains(&x) {
                    ids.push(x);
                }
            }
            // With one job there is nothing to choose from.
            let any = key == "any" && ids.len() > 1;
            (ids, any)
        }
    };
    let (mut any, mut conditions) = (false, Vec::new());
    if let Some(v) = r.doc.get("require") {
        let how = || format!("{at}: write require as {{ all = [ {{ file = \"a.csv\" }} ] }}, or with any");
        let t = v.as_table_like().with_context(how)?;
        let (key, list) = t.iter().next().with_context(how)?;
        if t.len() != 1 || !["any", "all"].contains(&key) {
            bail!(how());
        }
        any = key == "any";
        for c in list.as_array().with_context(how)? {
            let c = c.as_inline_table().with_context(how)?;
            let connection = match c.get("connection") {
                None => None,
                Some(v) if c.contains_key("file") => {
                    let name = v.as_str().map(str::trim).filter(|v| !v.is_empty());
                    Some(name.with_context(|| format!("{at}: connection must be a name in connections.toml"))?.to_string())
                }
                Some(_) => bail!("{at}: only a file condition can have connection"),
            };
            if c.len() != 1 + usize::from(connection.is_some()) {
                bail!(how());
            }
            let (kind, value) = c.iter().find(|(k, _)| *k != "connection").with_context(how)?;
            let value = value.as_str().with_context(how)?.trim().to_string();
            if !CONDITION_KINDS.contains(&kind) {
                bail!("{at}: unknown condition “{kind}”; it can be {}", CONDITION_KINDS.join(", "));
            }
            if value.is_empty() {
                bail!("{at}: the condition “{kind}” is empty");
            }
            if kind == "time" && parse_time(&value).is_none() {
                bail!("{at}: write a time as \"22:30\"");
            }
            conditions.push(Condition { kind: kind.to_string(), value, connection });
        }
    }
    Ok(Job {
        id,
        name: b.name.clone(),
        note: b.note.clone(),
        pipeline: r.text("pipeline")?,
        compare: r.text("compare")?,
        call: r.text("call")?,
        command: r.words("command", "[\"unload.sh\", \"${param.biz_date}\"]")?,
        secret: r.list("secret", "[\"DB_PASSWORD\"]", true)?,
        wait: r.choice("wait", "no", &["no", "callback", "poll"])?,
        poll: r.text("poll")?,
        repeatable: r.flag("repeatable")?,
        after,
        after_any,
        any,
        conditions,
        params: r.params()?,
        one_by_one: r.flag("one_by_one")?,
        worker: r.text("worker")?,
        memory_mb: r.above_0("memory_mb")?,
        cores: r.above_0("cores")?,
        retry: r.retry()?,
        timeout: r.text("timeout")?,
        wait_limit: r.text("wait_limit")?,
        run_if: r.text("run_if")?,
        backup: r.flag("backup")?,
        late_ok: r.flag("late_ok")?,
    })
}

/// `POST https://…` into method and address.
pub fn split_call(call: &str) -> Option<(&str, &str)> {
    let (m, url) = call.split_once(' ')?;
    let url = url.trim();
    let ok = ["GET", "POST", "PUT"].contains(&m)
        && (url.starts_with("https://") || url.starts_with("http://"))
        && !url.contains(char::is_whitespace);
    ok.then_some((m, url))
}

/// Rules that must hold before a file is saved. Things that can be fixed later, such as a
/// pipeline that does not exist yet, are reported as issues instead.
pub fn check(s: &Schedule) -> Result<()> {
    let at = "Schedule settings";
    if !is_id(&s.id) {
        bail!("{at}: an id has only letters, digits and _, and begins with a letter");
    }
    let own = !(s.start.is_empty() && s.days.is_empty() && s.holiday.is_empty());
    if own && !s.whens.is_empty() {
        bail!("{at}: there are when blocks, so start, days and holiday go in each of them");
    }
    let mut seen = HashSet::new();
    for w in s.starts() {
        let at = if w.name.is_empty() { at } else { w.name.as_str() };
        w.check().map_err(|e| anyhow::anyhow!("{at}: {e:#}"))?;
        if !s.whens.is_empty() && !is_id(&w.id) {
            bail!("{at}: an id has only letters, digits and _, and begins with a letter");
        }
        if w.name.contains('\n') || w.note.contains("~~~~") {
            bail!("{at}: no line breaks in a name, and no ~~~~ in a description");
        }
        for p in &w.params {
            check_list(at, p)?;
        }
        // `a_1000` could also be the ten o'clock run of `a`.
        for (slot, _) in w.slots() {
            if !seen.insert(slot.key()) {
                bail!("{at}: two starts are called “{}”", slot.key());
            }
        }
    }
    if let Some(d) = &s.first_date {
        d.parse::<NaiveDate>().ok().with_context(|| format!("{at}: write first_date as \"2026-12-01\""))?;
    }
    if let Some(z) = &s.timezone {
        z.parse::<chrono_tz::Tz>().ok().with_context(|| format!("{at}: unknown time zone “{z}”"))?;
    }
    if s.timeout.as_ref().is_some_and(|t| parse_span(t).is_none()) {
        bail!("{at}: write timeout as \"30m\" or \"2h\"");
    }
    if let Some(a) = s.alert.iter().flatten().find(|a| !crate::alert::is_target(a)) {
        bail!("{at}: “{a}” in alert must be a mail address, or a name (letters, digits and _) whose address is in the environment variable of the same name");
    }
    for p in &s.params {
        check_list(at, p)?;
    }
    let lists = s.params.iter().chain(s.whens.iter().flat_map(|w| &w.params)).any(|p| !p.list.is_empty());
    if s.jobs.is_empty() {
        bail!("there must be at least one job");
    }
    let mut seen = HashSet::new();
    for j in &s.jobs {
        let at = if j.name.is_empty() { &j.id } else { &j.name };
        if !is_id(&j.id) {
            bail!("{at}: an id has only letters, digits and _, and begins with a letter");
        }
        if !seen.insert(&j.id) {
            bail!("two jobs are called “{}”", j.id);
        }
        if j.name.contains('\n') || j.note.contains("~~~~") {
            bail!("{at}: no line breaks in a name, and no ~~~~ in a description");
        }
        if [j.pipeline.is_some(), j.compare.is_some(), j.call.is_some(), !j.command.is_empty()].iter().filter(|x| **x).count() != 1 {
            bail!("{at}: needs one of pipeline, compare, call or command");
        }
        if let Some(file) = j.command.first() {
            if file.contains("..") || file.starts_with(['/', '-']) || file.contains(['\\', '$']) {
                bail!("{at}: the first item of command must be a file in the scripts folder, without variables; the others are its arguments");
            }
            if j.wait != "no" || j.poll.is_some() {
                bail!("{at}: wait and poll are only for an outside API");
            }
        }
        if j.call.is_some() && j.secret.len() > 1 {
            bail!("{at}: an outside API can have only one secret");
        }
        if let Some(c) = &j.run_if {
            run_if::check(s, j, c).map_err(|e| anyhow::anyhow!("{at}: {e:#}"))?;
        }
        if j.after_any && j.one_by_one {
            bail!("{at}: one_by_one waits for the item before it, so it does not go with after = {{ any = … }}");
        }
        if j.backup && j.late_ok {
            bail!("{at}: a backup job does not count for the deadline, so leave out late_ok");
        }
        if (j.backup || j.late_ok) && !s.has_deadline() {
            bail!("{at}: backup and late_ok go with deadline; add a deadline to the schedule settings");
        }
        if let Some(a) = j.after.iter().filter_map(|a| s.job(a)).find(|a| a.backup != j.backup) {
            let why = if j.backup { "a backup job can only wait for other backup jobs" } else { "it is a backup job, which usually does not run, so no job can come after it" };
            bail!("{at}: cannot wait for “{}”: {why}", a.name);
        }
        if let Some(p) = &j.pipeline {
            if !p.ends_with(".pipe.md") || p.contains("..") || p.starts_with('/') || p.contains('\\') {
                bail!("{at}: pipeline must be a .pipe.md file in the pipelines folder");
            }
            if !j.secret.is_empty() || j.wait != "no" || j.poll.is_some() || j.repeatable {
                bail!("{at}: secret, wait, poll and repeatable are only for an outside API or a command");
            }
        }
        if let Some(id) = &j.compare {
            if !is_id(id) {
                bail!("{at}: compare must be the id of a comparison, without folder and ending");
            }
            if !j.secret.is_empty() || j.wait != "no" || j.poll.is_some() || j.repeatable {
                bail!("{at}: secret, wait, poll and repeatable are only for an outside API or a command");
            }
            if j.params.iter().any(|p| p.name != "biz_date") {
                bail!("{at}: a comparison has only the parameter biz_date");
            }
        }
        if j.worker.is_some() && j.pipeline.is_none() {
            bail!("{at}: worker is only for pipelines; the Master runs API calls, commands and comparisons");
        }
        if (j.memory_mb.is_some() || j.cores.is_some()) && j.pipeline.is_none() {
            bail!("{at}: memory_mb and cores are only for pipelines");
        }
        if let Some(c) = &j.call {
            split_call(c).with_context(|| format!("{at}: write call as \"POST https://address\""))?;
        }
        if let Some(p) = &j.poll {
            if j.wait != "poll" {
                bail!("{at}: with a poll address, wait must be \"poll\"");
            }
            split_call(&format!("GET {p}")).with_context(|| format!("{at}: poll must be an address"))?;
        }
        if j.params.iter().filter(|p| !p.list.is_empty()).count() > 1 {
            bail!("{at}: a job can have only one list");
        }
        match j.each() {
            None if j.one_by_one && !lists => bail!("{at}: one_by_one goes with a list of parameters, e.g. params = {{ region = [\"HK\", \"JP\"] }}"),
            Some(p) if p.name == "biz_date" => bail!("{at}: a date cannot be a list; use a backfill"),
            Some(p) => check_list(at, p)?,
            None => {}
        }
        for (k, v) in [("timeout", &j.timeout), ("wait_limit", &j.wait_limit)] {
            if v.as_ref().is_some_and(|v| parse_span(v).is_none()) {
                bail!("{at}: write {k} as \"30m\" or \"2h\"");
            }
        }
        for a in &j.after {
            if s.job(a).is_none() {
                bail!("{at}: the job “{a}” it comes after was not found");
            }
        }
    }
    for j in &s.jobs {
        if j.after.iter().any(|a| s.downstream(&j.id).contains(a)) {
            bail!("{}: the jobs would wait for each other", j.name);
        }
    }
    Ok(())
}

fn check_list(at: &str, p: &Param) -> Result<()> {
    let mut seen = HashSet::new();
    for v in &p.list {
        if v.trim().is_empty() || v.contains(['\n', '$']) {
            bail!("{at}: the list of the parameter {} can only have fixed values, not empty ones or variables", p.name);
        }
        if !seen.insert(v) {
            bail!("{at}: the list of the parameter {} has “{v}” twice", p.name);
        }
    }
    Ok(())
}

// ---- TOML out ----

fn text_value(s: &str) -> Value {
    Value::from(s)
}

fn list_value(items: &[String]) -> Value {
    Value::Array(items.iter().map(|s| s.as_str()).collect())
}

fn after_value(j: &Job) -> Value {
    if !j.after_any || j.after.len() < 2 {
        return list_value(&j.after);
    }
    let mut t = InlineTable::new();
    t.insert("any", list_value(&j.after));
    Value::InlineTable(t)
}

fn require_value(j: &Job) -> Value {
    let mut list = toml_edit::Array::new();
    for c in &j.conditions {
        let mut t = InlineTable::new();
        t.insert(&c.kind, text_value(&c.value));
        if let Some(name) = &c.connection {
            t.insert("connection", text_value(name));
        }
        let mut v = Value::InlineTable(t);
        v.decor_mut().set_prefix("\n  ");
        list.push_formatted(v);
    }
    list.set_trailing_comma(true);
    list.set_trailing("\n");
    let mut t = InlineTable::new();
    t.insert(if j.any { "any" } else { "all" }, Value::Array(list));
    Value::InlineTable(t)
}

/// A comparable form of a value, blind to spacing and comments.
fn canon(item: &Item) -> String {
    if let Some(t) = item.as_table_like() {
        let m: BTreeMap<&str, String> = t.iter().map(|(k, v)| (k, canon(v))).collect();
        return format!("{m:?}");
    }
    match item.as_value() {
        Some(Value::Array(a)) => format!("{:?}", a.iter().map(|v| canon(&Item::Value(v.clone()))).collect::<Vec<_>>()),
        Some(Value::String(s)) => format!("{:?}", s.value()),
        Some(v) => v.to_string().trim().to_string(),
        None => String::new(),
    }
}

/// Change only the settings whose meaning changed, so that comments and spacing stay.
fn patch(old: &str, want: Vec<(&str, Option<Value>)>) -> DocumentMut {
    let mut doc: DocumentMut = old.parse().unwrap_or_default();
    for (k, v) in want {
        match v {
            None => {
                doc.remove(k);
            }
            Some(mut v) => {
                let same = doc.get(k).is_some_and(|o| canon(o) == canon(&Item::Value(v.clone())));
                if same {
                    continue;
                }
                if let Some(suffix) = doc.get(k).and_then(|o| o.as_value()).and_then(|o| o.decor().suffix().cloned()) {
                    v.decor_mut().set_suffix(suffix);
                }
                doc.insert(k, Item::Value(v));
            }
        }
    }
    doc
}

/// Settings equal to the default are written only if they were already there.
fn unless(old: &str, key: &str, is_default: bool, v: Value) -> Option<Value> {
    let had = old.parse::<DocumentMut>().is_ok_and(|d| d.contains_key(key));
    (!is_default || had).then_some(v)
}

fn write_schedule(s: &Schedule, old: &str) -> String {
    let mut doc = patch(
        old,
        vec![
            ("id", Some(text_value(&s.id))),
            ("calendar", (!s.calendar.is_empty()).then(|| text_value(&s.calendar))),
            ("start", one_or_list(&s.start)),
            ("days", days_value(old, &s.days)),
            ("holiday", (!s.holiday.is_empty()).then(|| text_value(&s.holiday))),
            ("deadline", s.deadline.as_deref().map(text_value)),
            ("previous", Some(text_value(&s.previous))),
            ("run_on", Some(text_value(&s.run_on))),
            ("timezone", s.timezone.as_deref().map(text_value)),
            ("first_date", s.first_date.as_deref().map(text_value)),
            ("when_off", unless(old, "when_off", s.when_off != "latest", text_value(&s.when_off))),
            ("alert", s.alert.as_deref().map(list_value)),
            ("retry", s.retry.map(|n| i64::from(n).into())),
            ("timeout", s.timeout.as_deref().map(text_value)),
        ],
    );
    if s.params.is_empty() {
        doc.remove("params");
    } else {
        if !doc.get("params").is_some_and(|p| p.is_table_like()) {
            let mut t = Table::new();
            t.decor_mut().set_prefix("\n");
            doc.insert("params", Item::Table(t));
        }
        let t = doc["params"].as_table_like_mut().expect("just made a table");
        let gone: Vec<String> = old_names(t).into_iter().filter(|k| !s.params.iter().any(|p| p.name == *k)).collect();
        for k in gone {
            t.remove(&k);
        }
        for p in &s.params {
            let mut v = param_value(t.get(&p.name), p);
            if t.get(&p.name).map(canon) == Some(canon(&Item::Value(v.clone()))) {
                continue;
            }
            if let Some(note) = t.get(&p.name).and_then(|o| o.as_value()).and_then(|o| o.decor().suffix().cloned()) {
                v.decor_mut().set_suffix(note);
            }
            t.insert(&p.name, Item::Value(v));
        }
    }
    doc.to_string().trim().to_string()
}

fn old_names(t: &dyn toml_edit::TableLike) -> Vec<String> {
    t.iter().map(|(k, _)| k.to_string()).collect()
}

/// Keep a number a number when only its text is compared.
fn param_value(old: Option<&Item>, new: &Param) -> Value {
    if !new.list.is_empty() {
        return list_param(old, &new.list);
    }
    let new = new.value.as_str();
    if let Some(v) = old.and_then(|o| o.as_value()) {
        if !v.is_str() && v.to_string().trim() == new {
            return v.clone();
        }
    }
    text_value(new)
}

fn list_param(old: Option<&Item>, new: &[String]) -> Value {
    if let Some(Value::Array(a)) = old.and_then(|o| o.as_value()) {
        let was: Option<Vec<String>> = a.iter().map(plain_text).collect();
        if was.as_deref() == Some(new) {
            return Value::Array(a.clone());
        }
    }
    list_value(new)
}

/// `None` for nothing, a text for one, otherwise a list.
fn one_or_list(items: &[String]) -> Option<Value> {
    match items {
        [] => None,
        [one] => Some(text_value(one)),
        all => Some(list_value(all)),
    }
}

fn days_value(old: &str, days: &str) -> Option<Value> {
    let was = old.parse::<DocumentMut>().ok().and_then(|d| d.get("days")?.as_value().cloned());
    match was {
        _ if days.is_empty() => None,
        Some(v) if v.to_string().trim() == days => Some(v),
        _ => Some(text_value(days)),
    }
}

fn inline_params(params: &[Param], old: &str) -> Option<Value> {
    let old_doc: DocumentMut = old.parse().unwrap_or_default();
    let mut out = InlineTable::new();
    for p in params {
        let was = old_doc.get("params").and_then(|t| t.as_table_like()).and_then(|t| t.get(&p.name));
        let mut v = param_value(was, p);
        v.decor_mut().clear();
        out.insert(&p.name, v);
    }
    (!params.is_empty()).then_some(Value::InlineTable(out))
}

fn write_when(w: &When, old: &str) -> String {
    let doc = patch(
        old,
        vec![
            ("id", Some(text_value(&w.id))),
            ("days", days_value(old, &w.days)),
            ("holiday", (!w.holiday.is_empty()).then(|| text_value(&w.holiday))),
            ("start", one_or_list(&w.start)),
            ("deadline", w.deadline.as_deref().map(text_value)),
            ("params", inline_params(&w.params, old)),
        ],
    );
    doc.to_string().trim().to_string()
}

fn write_job(j: &Job, old: &str) -> String {
    let opt = |v: &Option<String>| v.as_deref().map(text_value);
    patch(
        old,
        vec![
            ("id", Some(text_value(&j.id))),
            ("pipeline", opt(&j.pipeline)),
            ("compare", opt(&j.compare)),
            ("call", opt(&j.call)),
            ("command", (!j.command.is_empty()).then(|| list_value(&j.command))),
            ("secret", one_or_list(&j.secret)),
            ("wait", j.call.as_ref().and_then(|_| unless(old, "wait", j.wait == "no", text_value(&j.wait)))),
            ("poll", opt(&j.poll)),
            ("repeatable", unless(old, "repeatable", !j.repeatable, j.repeatable.into()).filter(|_| j.pipeline.is_none() && j.compare.is_none())),
            ("after", (!j.after.is_empty()).then(|| after_value(j))),
            ("run_if", opt(&j.run_if)),
            ("require", (!j.conditions.is_empty()).then(|| require_value(j))),
            ("params", inline_params(&j.params, old)),
            ("one_by_one", unless(old, "one_by_one", !j.one_by_one, j.one_by_one.into())),
            ("worker", opt(&j.worker)),
            ("memory_mb", j.memory_mb.map(|n| i64::from(n).into())),
            ("cores", j.cores.map(|n| i64::from(n).into())),
            ("retry", j.retry.map(|n| i64::from(n).into())),
            ("timeout", opt(&j.timeout)),
            ("wait_limit", opt(&j.wait_limit)),
            ("backup", j.backup.then(|| true.into())),
            ("late_ok", j.late_ok.then(|| true.into())),
        ],
    )
    .to_string()
    .trim()
    .to_string()
}

fn kind_name(j: &Job) -> &'static str {
    match (&j.call, j.command.is_empty()) {
        (Some(_), _) => "outside API",
        (_, false) => "command",
        _ if j.compare.is_some() => "comparison",
        _ => "pipeline",
    }
}

pub fn condition_text(c: &Condition) -> String {
    match c.kind.as_str() {
        "file" => match &c.connection {
            Some(name) => format!("file {} from {name}", c.value),
            None => format!("file {}", c.value),
        },
        "schedule" => format!("schedule {}", c.value),
        "time" => format!("after {}", c.value),
        _ => format!("signal {}", c.value),
    }
}

fn join_parts(parts: &[&str]) -> String {
    parts.iter().filter(|p| !p.is_empty()).copied().collect::<Vec<_>>().join("\n\n")
}

/// The file as sections. `old` supplies comments and extra text to keep.
pub fn sections(s: &Schedule, old: &Document) -> Vec<Section> {
    let cell = |t: &str| t.replace('|', "\\|");
    let names = |ids: &[String], between: &str| match ids {
        [] => "none".to_string(),
        _ => ids
            .iter()
            .map(|i| format!("{} (`{i}`)", s.job(i).map_or(i.as_str(), |j| &j.name)))
            .collect::<Vec<_>>()
            .join(between),
    };
    let fence = |kind: &str, toml: &str| format!("~~~~toml {kind}\n{toml}\n~~~~");
    let mut out = vec![Section {
        key: "head".into(),
        label: "Schedule settings".into(),
        auto: false,
        text: join_parts(&[
            &format!("# {} (`{}`)", s.name, s.id),
            &old.intro,
            SCHEDULE_TITLE,
            &s.note,
            &fence("schedule", &write_schedule(s, &old.head.toml)),
            &old.head.tail,
        ]),
    }];
    for (n, w) in s.whens.iter().enumerate() {
        let was = old.whens.iter().find(|(id, _)| *id == w.id).map(|x| &x.1);
        let name = if w.name.is_empty() { &w.id } else { &w.name };
        out.push(Section {
            key: format!("when:{}", w.id),
            label: format!("Start: {name}"),
            auto: false,
            text: join_parts(&[
                &format!("### 1.{} {name} (`{}` · start)", n + 1, w.id),
                &format!("> **Starts**: {}", w.describe()),
                &w.note,
                &fence("when", &write_when(w, was.map_or("", |b| &b.toml))),
                was.map_or("", |b| &b.tail),
            ]),
        });
    }
    let mut list = String::from("| Job | Kind | Comes after | Waits for |\n| --- | --- | --- | --- |");
    for j in &s.jobs {
        let up: Vec<&str> = j.after.iter().map(|i| s.job(i).map_or(i.as_str(), |u| u.name.as_str())).collect();
        let mut wait: Vec<String> = j.conditions.iter().map(condition_text).collect();
        if let Some(c) = &j.run_if {
            wait.push(format!("only if `{c}`"));
        }
        if j.backup {
            wait.push("the deadline has passed and it is not done".into());
        }
        let or_none = |t: String| if t.is_empty() { "none".to_string() } else { cell(&t) };
        list.push_str(&format!(
            "\n| {} | {} | {} | {} |",
            cell(&j.name),
            kind_name(j),
            or_none(up.join(if j.after_any { " or " } else { ", " })),
            or_none(wait.join(if j.any { " or " } else { " and " }))
        ));
    }
    out.push(Section {
        key: "list".into(),
        label: "Jobs".into(),
        auto: true,
        text: join_parts(&[LIST_TITLE, &list, JOBS_TITLE]),
    });
    for (n, j) in s.jobs.iter().enumerate() {
        let was = old.jobs.iter().find(|(id, _)| *id == j.id).map(|x| &x.1);
        let down: Vec<String> = s.jobs.iter().filter(|x| x.after.contains(&j.id)).map(|x| x.id.clone()).collect();
        out.push(Section {
            key: j.id.clone(),
            label: j.name.clone(),
            auto: false,
            text: join_parts(&[
                &format!("### 3.{} {} (`{}` · {})", n + 1, j.name, j.id, kind_name(j)),
                &format!("> **After**: {} | **Before**: {}", names(&j.after, if j.after_any { " or " } else { ", " }), names(&down, ", ")),
                &j.note,
                &fence("job", &write_job(j, was.map_or("", |b| &b.toml))),
                was.map_or("", |b| &b.tail),
            ]),
        });
    }
    if !old.extra.is_empty() {
        out.push(Section { key: "extra".into(), label: "Other notes".into(), auto: false, text: old.extra.clone() });
    }
    out
}

pub fn render(s: &Schedule, old: &Document) -> String {
    let all = sections(s, old);
    let texts: Vec<&str> = all.iter().map(|x| x.text.as_str()).collect();
    join_parts(&texts) + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    const RAW: &str = r#"# 香港日終（`hk_eod`）

一句介紹。

## 1. 排程設定

每晚收市後執行。

~~~~toml schedule
id = "hk_eod"
calendar = "hkg"   # 香港假期
start = "22:00"
previous = "required"
run_on = "local"

[params]
region = "HK" # 地區
last_day = "${schedule.prev_biz_date}"
~~~~

## 2. 工作一覽

| 舊表 |

## 3. 工作定義

### 3.1 載入（`load` · 流程）

~~~~toml job
id = "load"
pipeline = "a.pipe.md"
memory_mb = 8192
cores = 2
params = { rate = 0.50 }
~~~~

### 3.2 通知總帳（`gl` · 外部 API）

> **上游**：舊

交檔後等回覆。

~~~~toml job
id = "gl"
# 對方要求用 POST
call = "POST https://example.com/${param.region}"
wait = "callback"
after = ["load"]
require = { any = [
  { file = "x_${param.biz_date}.csv" },
  { file = "in/y.csv", connection = "bank" },
  { schedule = "fx" },
] }
~~~~

## 4. 備註

有事找小明。
"#;

    fn err(from: &str, to: &str) -> String {
        assert!(RAW.contains(from), "{from}");
        parse(&RAW.replacen(from, to, 1)).unwrap_err().to_string()
    }

    #[test]
    fn a_connection_belongs_to_a_file() {
        let was = "{ file = \"in/y.csv\", connection = \"bank\" }";
        for (wrong, says) in [
            ("{ schedule = \"y\", connection = \"bank\" }", "only a file condition"),
            ("{ connection = \"bank\" }", "only a file condition"),
            ("{ file = \"y\", connection = \"\" }", "connections.toml"),
            ("{ file = \"y\", conection = \"bank\" }", "write require as"),
        ] {
            let e = err(was, wrong);
            assert!(e.contains(says), "{wrong}: {e}");
        }
    }

    #[test]
    fn a_file_survives_being_written_back() {
        let (s, doc) = parse(RAW).unwrap();
        assert_eq!((s.name.as_str(), s.jobs.len(), s.jobs[1].any), ("香港日終", 2, true));
        assert_eq!(s.jobs[0].params[0].value, "0.50");
        assert_eq!((s.jobs[0].memory_mb, s.jobs[0].cores), (Some(8192), Some(2)));
        let from: Vec<_> = s.jobs[1].conditions.iter().map(|c| c.connection.as_deref()).collect();
        assert_eq!(from, [None, Some("bank"), None]);
        let once = render(&s, &doc);
        for kept in ["# 香港假期", "# 地區", "# 對方要求用 POST", "一句介紹", "交檔後等回覆", "有事找小明", "0.50"] {
            assert!(once.contains(kept), "lost {kept}\n{once}");
        }
        assert!(!once.contains("舊"));
        let (s2, doc2) = parse(&once).unwrap();
        assert_eq!(s2, s);
        assert_eq!(render(&s2, &doc2), once);
    }

    #[test]
    fn the_first_of_several_jobs_can_be_enough() {
        let job = |id: &str, more: &str| format!("### {id}\n\n~~~~toml job\nid = \"{id}\"\npipeline = \"{id}.pipe.md\"\n{more}\n~~~~\n\n");
        let file = |jobs: &[String]| format!("# x\n\n~~~~toml schedule\nid = \"x\"\nstart = \"22:00\"\n~~~~\n\n{}", jobs.concat());
        let with = |c: &str| parse(&file(&[job("a", ""), job("b", ""), job("c", c), job("e", "after = [\"c\"]"), job("f", "after = [\"a\", \"c\"]")]));
        let (s, doc) = with("after = { any = [\"a\", \"b\"] }").unwrap();
        assert!(s.jobs[2].after_any && !s.jobs[3].after_any);
        let sorted = |x: HashSet<String>| {
            let mut x: Vec<String> = x.into_iter().collect();
            x.sort();
            x.concat()
        };
        assert_eq!((sorted(s.downstream("a")), sorted(s.waits_for("a")), sorted(s.waits_for("b")), sorted(s.waits_for("c"))), ("acef".into(), "af".into(), "b".into(), "cef".into()));
        let once = render(&s, &doc);
        assert!(once.contains("after = { any = [\"a\", \"b\"] }") && once.contains("**After**: a (`a`) or b (`b`)"), "{once}");
        assert_eq!(parse(&once).unwrap().0, s);
        assert!(!with("after = { all = [\"a\", \"b\"] }").unwrap().0.jobs[2].after_any);
        assert!(!with("after = { any = [\"a\"] }").unwrap().0.jobs[2].after_any);
        for (wrong, says) in [
            ("after = { some = [\"a\"] }", "write after as"),
            ("after = { any = \"a\" }", "write after as"),
            ("after = \"a\"", "{ any = "),
            ("after = { any = [\"a\", \"x\"] }", "“x”"),
            ("after = { any = [\"a\", \"e\"] }", "wait for each other"),
            ("after = { any = [\"a\", \"b\"] }\nrun_if = \"a.rows > 0\"", "may still be running"),
            ("after = { any = [\"a\", \"b\"] }\none_by_one = true\nparams = { r = [\"1\", \"2\"] }", "one_by_one"),
        ] {
            let e = with(wrong).unwrap_err().to_string();
            assert!(e.contains(says), "{wrong}: {e}");
        }
    }

    #[test]
    fn a_diagram_edit_touches_only_what_changed() {
        let (mut s, doc) = parse(RAW).unwrap();
        s.start = vec!["21:30".into()];
        s.params[0].value = "JP".into();
        s.params.push(Param::new("lang", "ja"));
        s.jobs[1].conditions.clear();
        s.jobs[1].any = false;
        s.jobs[1].after.clear();
        let out = render(&s, &doc);
        let (back, _) = parse(&out).unwrap();
        assert_eq!(back, Schedule { ..s });
        assert!(out.contains("# 香港假期") && out.contains("# 對方要求用 POST") && !out.contains("require = "));
    }

    #[test]
    fn a_list_and_the_people_to_tell_are_kept() {
        let raw = RAW
            .replace("params = { rate = 0.50 }", "params = { rate = [1, 2], x = \"a\" } # 兩種")
            .replace("run_on = \"local\"", "alert = [ \"ops@example.com\", \"ops_chat\" ] # 值班");
        let (mut s, doc) = parse(&raw).unwrap();
        assert_eq!(s.jobs[0].each().unwrap().list, ["1", "2"]);
        let once = render(&s, &doc);
        assert!(once.contains("rate = [1, 2]") && once.contains("# 兩種") && once.contains("# 值班"), "{once}");
        s.jobs[0].params[0].list.push("3".into());
        s.jobs[0].one_by_one = true;
        s.alert = Some(Vec::new());
        (s.retry, s.timeout) = (Some(0), Some("2h".into()));
        let (back, _) = parse(&render(&s, &doc)).unwrap();
        assert_eq!(back, s);
        let run = s.for_run(&[]);
        assert_eq!(run.jobs.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(), ["load:1", "load:2", "load:3", "gl"]);
        assert_eq!((run.jobs[2].after.clone(), run.jobs[3].after.len()), (vec!["load:2".to_string()], 3));
        let e = |to: &str| parse(&RAW.replacen("params = { rate = 0.50 }", to, 1)).unwrap_err().to_string();
        assert!(e("params = { rate = [] }").contains("is empty"));
        assert!(e("params = { rate = [1, 1] }").contains("has “1” twice"));
        assert!(e("params = { a = [1], b = [2] }").contains("only one list"));
        assert!(e("params = { biz_date = [\"2026-12-01\"] }").contains("use a backfill"));
        assert!(e("one_by_one = true").contains("goes with a list"));
        assert!(err("region = \"HK\"", "region = [\"HK\", \"\"]").contains("not empty ones"));
        assert!(err("run_on = \"local\"", "alert = [\"https://hooks.example.com/x\"]").contains("environment variable"));
    }

    #[test]
    fn a_list_on_the_schedule_is_kept_too() {
        let raw = RAW.replace("region = \"HK\"", "region = [\"HK\", \"JP\"]");
        let (mut s, doc) = parse(&raw).unwrap();
        assert!(render(&s, &doc).contains("region = [\"HK\", \"JP\"] # 地區"));
        s.params[0].list.push("SG".into());
        let out = render(&s, &doc);
        assert!(out.contains("region = [\"HK\", \"JP\", \"SG\"] # 地區"), "{out}");
        assert_eq!(parse(&out).unwrap().0, s);
    }

    #[test]
    fn mistakes_are_explained() {
        assert!(err("\"22:00\"", "\"25:00\"").contains("as \"22:00\""));
        assert!(err("${schedule.prev_biz_date}", "${schedule.yesterday}").contains("unknown variable"));
        assert!(err("[params]", "[params]\nbiz_date = \"x\"").contains("gives biz_date by itself"));
        assert!(err("after = [\"load\"]", "after = [\"nope\"]").contains("was not found"));
        assert!(err("pipeline = \"a.pipe.md\"", "pipeline = \"a.pipe.md\"\nafter = [\"gl\"]").contains("wait for each other"));
        assert!(err("{ schedule = \"fx\" }", "{ moon = \"full\" }").contains("unknown condition"));
        assert!(err("id = \"gl\"", "id = \"load\"").contains("two jobs are called"));
        assert!(err("wait = \"callback\"", "wiat = \"callback\"").contains("unknown setting “wiat”"));
        assert!(err("POST https", "SEND https").contains("write call as"));
        assert!(err("] }\n~~~~", "] }").contains("do not end with ~~~~"));
        assert!(err("after = [\"load\"]", "after = [\"load\"]\nmemory_mb = 9").contains("only for pipelines"));
        assert!(err("cores = 2", "cores = 0").contains("above 0"));
        assert!(err("pipeline = \"a.pipe.md\"", "pipeline = \"../a.pipe.md\"").contains("in the pipelines folder"));
    }
}
