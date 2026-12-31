//! Old against new, for its page: every comparison, one day of one of them, its rows, and what a
//! person does with them.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use accounts::Account;
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use compare::keep::in_a_row;
use compare::{def, Asked, Def, Found, Kept, Place, Rule, Verdict, Words};
use engine::Progress;
use scheduler::def::Condition;
use scheduler::{Project, Scheduler};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use toml_edit::{DocumentMut, Item, Table};

use crate::access::Sight;

/// Days that are looked at for a comparison.
const DAYS: usize = 90;

// ---- a comparison that is running because somebody asked for it here ----

struct Now {
    day: NaiveDate,
    live: Arc<Progress>,
    /// Set at the end: the error, if there is one that is not in a result.
    ended: Mutex<Option<Option<String>>>,
}

static NOW: LazyLock<Mutex<HashMap<(PathBuf, String), Arc<Now>>>> = LazyLock::new(Mutex::default);

fn now(p: &Project, id: &str) -> Option<Arc<Now>> {
    NOW.lock().unwrap_or_else(PoisonError::into_inner).get(&(p.root.clone(), id.to_string())).cloned()
}

impl Now {
    fn is_over(&self) -> bool {
        self.ended.lock().unwrap_or_else(PoisonError::into_inner).is_some()
    }
}

fn start(p: &Arc<Project>, id: &str, day: NaiveDate) -> Result<()> {
    def::load(&p.design, id)?.compile(&p.defaults)?;
    let me = Arc::new(Now { day, live: Arc::default(), ended: Mutex::default() });
    {
        let mut all = NOW.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (p.root.clone(), id.to_string());
        if all.get(&key).is_some_and(|n| !n.is_over()) {
            bail!("this comparison is running already");
        }
        all.insert(key, Arc::clone(&me));
    }
    let (p, id) = (Arc::clone(p), id.to_string());
    std::thread::spawn(move || {
        let work = || -> Result<()> {
            let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
            rt.block_on(compare::run(place(&p), &id, day, Arc::clone(&me.live), 0)).map(|_| ())
        };
        let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
        let error = match done {
            Ok(Ok(())) => None,
            Ok(Err(_)) if me.live.stopped() => Some("The comparison was stopped; there is no result".to_string()),
            Ok(Err(e)) => Some(format!("{e:#}")),
            Err(_) => Some("the program stopped unexpectedly".to_string()),
        };
        *me.ended.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
    });
    Ok(())
}

fn running(s: &Scheduler, query: &HashMap<String, String>, sight: Sight) -> Result<Value> {
    let p = s.project();
    let Some(n) = now(&p, get(query, "id")) else { return Ok(json!({ "running": false })) };
    let ended = n.ended.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let at = n.live.snapshot();
    Ok(json!({ "running": ended.is_none(), "day": n.day, "rows": at.rows, "error": ended.flatten().map(|e| shown(&e, sight)) }))
}

/// Everything about one comparison: the kind of content, and the content.
pub async fn answer(
    s: &Scheduler,
    method: &str,
    path: &str,
    query: &HashMap<String, String>,
    body: &[u8],
    sight: Sight,
    me: Option<&Account>,
) -> Result<(&'static str, Vec<u8>)> {
    let what = path.strip_prefix("/api/compare").unwrap_or_default().trim_start_matches('/');
    let said = || serde_json::from_slice::<Value>(body).context("invalid JSON");
    let v = match (method, what) {
        ("GET", "") => one(s, query, sight)?,
        ("GET", "running") => running(s, query, sight)?,
        ("GET", "rows") => rows(s, query).await?,
        ("POST", "suggest") => suggest(s, said()?).await?,
        ("POST", "excel") => {
            let book = serde_json::from_slice(body).context("invalid JSON")?;
            return Ok(("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", excel(s, book).await?));
        }
        ("POST", _) => act(s, what, said()?, me)?,
        _ => bail!("not found: {path}"),
    };
    Ok(("application/json; charset=utf-8", serde_json::to_vec(&v)?))
}

// ---- looking ----

fn place(p: &Project) -> Place<'_> {
    Place { design: &p.design, defaults: &p.defaults, env: &p.settings.env }
}

fn get<'a>(query: &'a HashMap<String, String>, k: &str) -> &'a str {
    query.get(k).map(String::as_str).unwrap_or_default()
}

/// A message of a source can hold a value of the data.
fn shown(error: &str, sight: Sight) -> String {
    match sight.words(Err::<(), _>(anyhow::anyhow!("{error}"))) {
        Err(e) => format!("{e:#}"),
        Ok(()) => String::new(),
    }
}

/// The schedule that does this comparison every day, and the days on which it should have.
fn schedule_of(s: &Scheduler, p: &Project, id: &str) -> (Option<Value>, Option<scheduler::def::Schedule>) {
    let found = p.load_all().into_iter().filter_map(|l| l.parsed.ok()).map(|x| x.0).find(|x| x.jobs.iter().any(|j| j.compare.as_deref() == Some(id)));
    let about = found.as_ref().map(|f| json!({ "id": f.id, "name": f.name, "on": scheduler::state::enabled_from(&s.db(), &f.id).ok().flatten().is_some() }));
    (about, found)
}

struct Past {
    days: BTreeMap<NaiveDate, (Found, Verdict)>,
    expected: Vec<NaiveDate>,
}

impl Past {
    fn of(p: &Project, id: &str, schedule: Option<&scheduler::def::Schedule>) -> Result<Self> {
        let days = place(p).kept(id)?.history(DAYS)?;
        let ends = days.keys().next().zip(days.keys().next_back());
        let expected: BTreeSet<NaiveDate> = match (schedule, ends) {
            (Some(s), Some((from, to))) => p.runs(s, *from, *to).unwrap_or_default().into_iter().filter(|r| !r.by_hand).map(|r| r.date).collect(),
            _ => BTreeSet::new(),
        };
        Ok(Self { days, expected: expected.into_iter().collect() })
    }

    fn in_a_row(&self) -> usize {
        in_a_row(&self.days.iter().map(|(d, (_, v))| (*d, v.passed)).collect(), &self.expected)
    }

    /// The last `most` days, those without a result too.
    fn short(&self, most: usize) -> Vec<Value> {
        let all: BTreeSet<NaiveDate> = self.days.keys().chain(&self.expected).copied().collect();
        let all: Vec<NaiveDate> = all.into_iter().collect();
        let mut before: Option<&str> = None;
        let mut out = Vec::new();
        for d in all {
            let Some((f, v)) = self.days.get(&d) else {
                out.push(json!({ "day": d, "state": "none" }));
                continue;
            };
            let changed = before.is_some_and(|b| b != f.design);
            before = Some(&f.design);
            let state = if f.error.is_some() { "error" } else if v.passed { "ok" } else { "differs" };
            out.push(json!({ "day": d, "state": state, "unexplained": v.unexplained_rows, "explained": v.explained_rows, "changed": changed }));
        }
        out.split_off(out.len().saturating_sub(most))
    }
}

fn facts(f: &Found, v: &Verdict, sight: Sight) -> Value {
    json!({
        "day": f.day, "error": f.error.as_ref().map(|e| shown(e, sight)), "passed": v.passed,
        "old_rows": f.old_rows, "new_rows": f.new_rows, "columns": f.missing.len() + f.extra.len(),
        "totals": f.totals.len(), "wrong_totals": f.totals.iter().filter(|t| t.old != t.new).count(),
        "unexplained": v.unexplained_rows, "explained": v.explained_rows,
    })
}

pub fn list(s: &Scheduler, sight: Sight) -> Result<Value> {
    let p = s.project();
    let mut out = Vec::new();
    for (id, d) in def::load_all(&p.design) {
        let d = match d.and_then(|d| d.compile(&p.defaults).map(|_| d)) {
            Ok(d) => d,
            Err(e) => {
                out.push(json!({ "id": id, "problem": format!("{e:#}") }));
                continue;
            }
        };
        let (about, schedule) = schedule_of(s, &p, &id);
        let past = Past::of(&p, &id, schedule.as_ref())?;
        out.push(json!({
            "id": id, "title": d.title, "key": d.key, "old": def::place_of(&d.old), "new": def::place_of(&d.new),
            "schedule": about, "in_a_row": past.in_a_row(), "days": past.short(10),
            "last": past.days.values().next_back().map(|(f, v)| facts(f, v, sight)),
        }));
    }
    Ok(json!({ "env": p.settings.env, "today": p.today_here(chrono::Utc::now().timestamp_millis()), "all": out }))
}

fn one(s: &Scheduler, query: &HashMap<String, String>, sight: Sight) -> Result<Value> {
    let p = s.project();
    let id = get(query, "id");
    let d = def::load(&p.design, id)?;
    let (about, schedule) = schedule_of(s, &p, id);
    let past = Past::of(&p, id, schedule.as_ref())?;
    let kept = place(&p).kept(id)?;
    let explained = kept.explained()?;
    let day = match get(query, "day") {
        "" => past.days.keys().next_back().copied(),
        d => Some(d.parse::<NaiveDate>().with_context(|| format!("'{d}' is not a date"))?),
    };
    let runs = day.map(|d| kept.runs(d)).unwrap_or_default();
    let found = match (day, get(query, "run")) {
        (Some(d), "") => kept.last(d),
        (Some(d), run) => Some(kept.read(d, run)?),
        _ => None,
    };
    let result = found.as_ref().map(|f| {
        let v = f.judge(&explained);
        let mut x = json!(f);
        x["error"] = json!(f.error.as_ref().map(|e| shown(e, sight)));
        // Only this program needs them, and there can be many.
        if let Some(o) = x.as_object_mut() {
            ["together", "old_columns", "new_columns"].iter().for_each(|k| _ = o.remove(*k));
        }
        for (k, by) in x["differences"].as_array_mut().into_iter().flatten().zip(&v.by) {
            k["explained"] = json!(by.map(|i| &explained[i]));
        }
        x["rows_there"] = json!(f.kept_rows > 0 && kept.rows_file(f.day, &f.run).is_ok_and(|p| p.exists()));
        x["different_rows"] = json!(v.unexplained_rows + v.explained_rows);
        json!({ "found": x, "verdict": v })
    });
    let started = now(&p, id).filter(|n| !n.is_over()).map(|n| n.day);
    Ok(json!({
        "id": id, "title": d.title, "key": d.key, "skip": d.skip, "personal": d.personal,
        "old": def::place_of(&d.old), "new": def::place_of(&d.new), "old_side": side_out(&d.old), "new_side": side_out(&d.new),
        "schedule": about, "in_a_row": past.in_a_row(), "days": past.short(DAYS), "day": day, "runs": runs,
        "result": result, "running": started, "keep": p.defaults.compare_keep, "env": p.settings.env,
        "today": p.today_here(chrono::Utc::now().timestamp_millis()), "text": std::fs::read_to_string(def::path(&p.design, id)?)?,
    }))
}

fn result_of(p: &Project, id: &str, day: &str, run: &str) -> Result<(Kept, Found, PathBuf)> {
    def::path(&p.design, id)?;
    let kept = place(p).kept(id)?;
    let f = kept.read(day.parse().with_context(|| format!("'{day}' is not a date"))?, run)?;
    let rows = kept.rows_file(f.day, &f.run)?;
    Ok((kept, f, rows))
}

async fn rows(s: &Scheduler, query: &HashMap<String, String>) -> Result<Value> {
    let p = s.project();
    let (_, f, file) = result_of(&p, get(query, "id"), get(query, "day"), get(query, "run"))?;
    let asked = Asked { kind: get(query, "kind").parse().ok(), find: get(query, "find").to_string(), from: get(query, "from").parse().unwrap_or(0), most: 50 };
    let page = compare::rows(&f, &file, &asked).await?;
    let kinds: Vec<Value> = f.differences.iter().map(|k| json!({ "column": k.column, "kind": k.kind, "text": k.text, "rows": k.rows })).collect();
    let all = f.judge(&[]).unexplained_rows;
    Ok(json!({ "page": page, "kinds": kinds, "skip": f.skip, "key": f.key, "kept": f.kept_rows, "all": all }))
}

#[derive(Deserialize)]
pub struct Book {
    id: String,
    day: String,
    run: String,
    kind: Option<usize>,
    words: Words,
}

async fn excel(s: &Scheduler, r: Book) -> Result<Vec<u8>> {
    let p = s.project();
    let (kept, f, file) = result_of(&p, &r.id, &r.day, &r.run)?;
    compare::workbook(&f, &kept.explained()?, &file, r.kind, &r.words).await
}

// ---- a side as the form shows it ----

/// The settings that have a field of their own; the others stay as text.
const FIELDS: [&str; 7] = ["uri", "connection", "table", "sql", "dataset", "format_file", "sheet"];

fn side_out(t: &Table) -> Value {
    let mut out = Map::new();
    let mut more = Table::new();
    for (k, v) in t.iter() {
        match v.as_str().filter(|_| FIELDS.contains(&k)) {
            Some(text) => _ = out.insert(k.into(), json!(text)),
            None => _ = more.insert(k, v.clone()),
        }
    }
    let mut doc = DocumentMut::new();
    more.iter().for_each(|(k, v)| doc[k] = v.clone());
    out.insert("more".into(), json!(doc.to_string().trim()));
    Value::Object(out)
}

fn side_in(name: &str, v: &Value) -> Result<Table> {
    let more = v["more"].as_str().unwrap_or_default();
    let doc: DocumentMut = more.parse().with_context(|| format!("the other settings of the {name} side"))?;
    let mut t = Table::new();
    for k in FIELDS {
        if let Some(text) = v[k].as_str().map(str::trim).filter(|x| !x.is_empty()) {
            t.insert(k, toml_edit::value(text));
        }
    }
    for (k, x) in doc.iter() {
        if t.contains_key(k) {
            bail!("the other settings of the {name} side have {k}, which has a field of its own");
        }
        t.insert(k, x.clone());
    }
    Ok(t)
}

fn def_in(r: &Value) -> Result<Def> {
    let list = |k: &str| -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for x in r[k].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::trim).filter(|x| !x.is_empty()) {
            if !out.iter().any(|o| o == x) {
                out.push(x.to_string());
            }
        }
        out
    };
    Ok(Def {
        id: r["id"].as_str().unwrap_or_default().trim().to_string(),
        title: r["title"].as_str().unwrap_or_default().trim().to_string(),
        key: list("key"),
        skip: list("skip"),
        personal: list("personal"),
        old: side_in("old", &r["old"])?,
        new: side_in("new", &r["new"])?,
    })
}

fn day_in(r: &Value) -> Result<NaiveDate> {
    r["day"].as_str().and_then(|d| d.parse().ok()).context("choose the business date")
}

async fn suggest(s: &Scheduler, r: Value) -> Result<Value> {
    let p = s.project();
    let day = day_in(&r)?;
    let mut d = def_in(&r)?;
    // The name comes last on the form.
    d.id = "looking".into();
    let mut found = json!(compare::suggest(place(&p), &d, day).await?);
    found["day"] = json!(day);
    Ok(found)
}

// ---- doing ----

fn act(s: &Scheduler, what: &str, r: Value, me: Option<&Account>) -> Result<Value> {
    let p = s.project();
    let text = |k: &str| r[k].as_str().unwrap_or_default();
    let id = text("id").trim();
    let path = def::path(&p.design, id)?;
    match what {
        "run" => start(&p, id, day_in(&r)?)?,
        "stop" => _ = now(&p, id).map(|n| n.live.stop()),
        "explain" => {
            let (kept, f, _) = result_of(&p, id, text("day"), text("run"))?;
            let kind = r["kind"].as_u64().context("which difference is it")? as usize;
            kept.explain(&f, kind, r["only_shared"].as_bool().unwrap_or(false), text("reason"), me.map(|a| a.name.clone()))?;
        }
        "unexplain" => {
            let rule: Rule = serde_json::from_value(r["rule"].clone()).context("which explanation is it")?;
            place(&p).kept(id)?.unexplain(&rule)?;
        }
        "save" => return save(s, &p, &path, &r),
        "delete" => {
            if let (Some(x), _) = schedule_of(s, &p, id) {
                bail!("the schedule “{}” does this comparison; delete the schedule or its job first", x["id"].as_str().unwrap_or_default());
            }
            if now(&p, id).is_some_and(|n| !n.is_over()) {
                bail!("this comparison is running; stop it first");
            }
            std::fs::remove_file(&path).with_context(|| format!("there is no comparison \"{id}\""))?;
        }
        _ => bail!("not found: {what}"),
    }
    Ok(json!({ "ok": true }))
}

fn save(s: &Scheduler, p: &Arc<Project>, path: &std::path::Path, r: &Value) -> Result<Value> {
    let d = def_in(r)?;
    d.compile(&p.defaults)?;
    let was = std::fs::read_to_string(path).ok();
    if was.as_deref().unwrap_or_default() != r["was"].as_str().unwrap_or_default() {
        bail!(if r["was"].is_string() { "the file was changed elsewhere since you opened it; load the page again" } else { "there is already a comparison with this name" });
    }
    let text = d.render(was.as_deref())?;
    std::fs::create_dir_all(path.parent().context("no folder")?)?;
    crate::server::atomic_write(path, text.as_bytes())?;
    let mut schedule = None;
    if let Some(at) = r["daily"].as_str().filter(|_| schedule_of(s, p, &d.id).0.is_none()) {
        let name = format!("compare_{}", d.id);
        let title = if d.title.is_empty() { &d.id } else { &d.title };
        s.create_comparison(&name, title, at, &d.id, waits(p, &d))?;
        schedule = Some(name);
    }
    if r["day"].is_string() {
        start(p, &d.id, day_in(r)?)?;
    }
    Ok(json!({ "ok": true, "id": d.id, "schedule": schedule }))
}

/// What the daily comparison has to wait for: the files, and the schedules that write the datasets.
fn waits(p: &Project, d: &Def) -> Vec<Condition> {
    let nodes = ir::dataset::dataset_nodes(&p.defaults);
    let mut out: Vec<Condition> = Vec::new();
    for side in [&d.old, &d.new] {
        let text = |k: &str| side.get(k).and_then(Item::as_str);
        let c = if let Some(name) = text("dataset") {
            let writers: Vec<&String> = nodes.get(name).into_iter().flat_map(|n| &n.writers).map(|w| &w.file).collect();
            let by = p.load_all().into_iter().filter_map(|l| l.parsed.ok()).find(|(s, _)| s.jobs.iter().any(|j| j.pipeline.as_ref().is_some_and(|f| writers.contains(&f))));
            by.map(|(s, _)| Condition { kind: "schedule".into(), value: s.id, connection: None })
        } else {
            // Without the date in its name, yesterday's file would do as well.
            let named = |u: &&str| u.contains("${param.biz_date") && !u.contains('*') && !u.ends_with('/');
            text("uri").filter(named).map(|u| Condition { kind: "file".into(), value: u.into(), connection: text("connection").map(String::from) })
        };
        out.extend(c.filter(|c| !out.contains(c)));
    }
    out
}
