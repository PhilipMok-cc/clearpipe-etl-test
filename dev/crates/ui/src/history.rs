//! The page of the versions: what changed when, how a pipeline looked then, and putting it back.
//! The versions themselves are kept by the crate `versions`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use ir::ProjectDefaults;
use pipemd::{parse_pipe_md, BlockKind, PipeDocument};
use scheduler::Scheduler;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{Mutex, MutexGuard};
use versions::{diff, layout_only, Change, File, How, LeftOut, Line, State, Store, Version};

use crate::model::{build_pipeline_graph, GraphEdgeDto, GraphNodeDto};

const CONNECTIONS: &str = "connections.toml";
const PROJECT: &str = "clearpipe.toml";
/// Versions in one answer.
const PAGE: usize = 60;

/// One change at a time, so that each has a version of its own.
static TURN: Mutex<()> = Mutex::const_new(());

pub async fn turn() -> MutexGuard<'static, ()> {
    TURN.lock().await
}

/// Does this call to the API change design files? One that is missing here is still kept, but later
/// and as a change from outside.
pub fn is_edit(path: &str, body: &[u8]) -> bool {
    match path {
        "/api/new" | "/api/source" | "/api/rename" | "/api/copy" | "/api/delete" | "/api/config" | "/api/params" | "/api/calendar" | "/api/service/map" | "/api/compare/save" | "/api/compare/delete" => true,
        "/api/schedule/save" | "/api/schedule/create" | "/api/schedule/layout" => true,
        // The others only read.
        "/api/pipeline/tests" => serde_json::from_slice::<Value>(body).is_ok_and(|v| !v["change"].is_null()),
        "/api/pipeline/run" | "/api/pipeline/test" | "/api/pipeline/peek" | "/api/pipeline/overview" | "/api/pipeline/columns" | "/api/pipeline/dates" => false,
        p => p.starts_with("/api/pipeline/"),
    }
}

/// The versions of a project. What is added is the work of whoever is signed in.
pub fn store(root: &Path) -> Result<Store> {
    Ok(Store::open(root)?.by(crate::signin::me()))
}

/// Keep the files as they are. A save goes on when this fails; the page of the versions says why.
pub fn keep(root: &Path, how: &How) {
    if let Err(e) = store(root).and_then(|s| s.record(how)) {
        engine::log!("history: {e:#}");
    }
}

/// Keep what is changed with an editor or another program, once it has been left alone for a moment.
pub fn watch(root: &Path, stopped: &Receiver<()>) {
    let (mut kept, mut before) = (None, None);
    loop {
        let now = versions::stamp(root).ok();
        if now.is_some() && now != kept && (now == before || kept.is_none()) {
            let _turn = TURN.blocking_lock();
            keep(root, &How::Outside);
            kept = now;
        }
        before = now;
        if !matches!(stopped.recv_timeout(Duration::from_secs(5)), Err(RecvTimeoutError::Timeout)) {
            return;
        }
    }
}

// ---- which thing a file belongs to ----

/// `kind:id`, as in the list at the left; `file:path` for what is not in it.
pub(crate) fn key_of(file: &str) -> String {
    let (folder, rest) = file.split_once('/').unwrap_or(("", file));
    let cut = |ends: &[&str]| ends.iter().find_map(|e| rest.strip_suffix(e));
    let found = match folder {
        "pipelines" => cut(&[".pipe.md", ".pipe.layout.json"]).map(|n| format!("pipeline:pipelines/{n}.pipe.md")),
        "schedules" => cut(&[".sched.md", ".sched.layout.json"]).map(|n| format!("schedule:{n}")),
        "services" => cut(&[".svc.md"]).map(|n| format!("service:{n}")),
        "compares" => cut(&[".compare.md"]).map(|n| format!("compare:{n}")),
        "params" => cut(&[".toml"]).map(|n| format!("params:{n}")),
        "calendars" => cut(&[".toml"]).map(|n| format!("calendar:{n}")),
        // `cust.20270401.format.md` is a version of `cust.format.md`.
        "formats" => cut(&[".format.md"]).map(|n| {
            let first = n.rsplit_once('.').filter(|(_, d)| d.len() == 8 && d.bytes().all(|b| b.is_ascii_digit())).map_or(n, |x| x.0);
            format!("format:formats/{first}.format.md")
        }),
        _ if file == PROJECT => Some("project:".to_string()),
        _ => None,
    };
    found.unwrap_or_else(|| format!("file:{file}"))
}

/// The file without which the thing is not there.
pub(crate) fn main_file(key: &str) -> String {
    let (kind, id) = key.split_once(':').unwrap_or(("file", key));
    match kind {
        "schedule" => format!("schedules/{id}.sched.md"),
        "service" => format!("services/{id}.svc.md"),
        "compare" => format!("compares/{id}.compare.md"),
        "params" => format!("params/{id}.toml"),
        "calendar" => format!("calendars/{id}.toml"),
        "connection" => CONNECTIONS.to_string(),
        "project" => PROJECT.to_string(),
        _ => id.to_string(),
    }
}

fn name_of(key: &str) -> String {
    let id = key.split_once(':').map_or(key, |x| x.1);
    let last = id.rsplit('/').next().unwrap_or(id);
    match key.split(':').next() {
        Some("file") => id.to_string(),
        Some("project") => PROJECT.to_string(),
        _ => [".pipe.md", ".format.md"].iter().find_map(|e| last.strip_suffix(e)).unwrap_or(last).to_string(),
    }
}

/// The connections of a file, each with its own part of the text.
fn connections(text: &str) -> BTreeMap<String, String> {
    let doc: toml_edit::DocumentMut = text.parse().unwrap_or_default();
    let names: BTreeSet<String> = doc.iter().filter_map(|(_, env)| env.as_table_like()).flat_map(|e| e.iter().filter(|(_, c)| c.is_table_like()).map(|(n, _)| n.to_string()).collect::<Vec<_>>()).collect();
    names.into_iter().filter_map(|n| Some((n.clone(), crate::names::split_connection(text, &n).ok()?.1.trim_start().to_string()))).collect()
}

/// Everything there is in a version.
fn keys_at(s: &Store, id: &str) -> Result<BTreeSet<String>> {
    let paths = s.paths(id)?;
    let mut out: BTreeSet<String> = paths.keys().map(|p| key_of(p)).filter(|k| paths.contains_key(&main_file(k))).collect();
    out.extend(connections(&s.text(id, CONNECTIONS)?.unwrap_or_default()).into_keys().map(|n| format!("connection:{n}")));
    Ok(out)
}

/// The texts of a thing in a version, by file, without the places of its nodes.
fn texts(s: &Store, id: Option<&str>, key: &str) -> Result<BTreeMap<String, String>> {
    let Some(id) = id else { return Ok(BTreeMap::new()) };
    if let Some(name) = key.strip_prefix("connection:") {
        let part = connections(&s.text(id, CONNECTIONS)?.unwrap_or_default()).remove(name);
        return Ok(part.into_iter().map(|t| (CONNECTIONS.to_string(), t)).collect());
    }
    let mine = s.paths(id)?.into_keys().filter(|p| key_of(p) == key && !p.ends_with(".layout.json"));
    mine.map(|p| Ok((p.clone(), s.text(id, &p)?.unwrap_or_default()))).collect()
}

// ---- what changed ----

#[derive(Debug, Default, Serialize)]
struct Parts {
    added: Vec<String>,
    changed: Vec<String>,
    removed: Vec<String>,
    /// The settings, parameters, inputs or outputs of the pipeline itself.
    settings: bool,
    tests: bool,
}

#[derive(Debug, Serialize)]
struct Item {
    key: String,
    name: String,
    /// Its key before, when it got another name.
    was: Option<String>,
    state: State,
    /// Only the picture: nodes stand elsewhere.
    moved: bool,
    parts: Option<Parts>,
}

fn node_ids(doc: &PipeDocument) -> Vec<&str> {
    doc.blocks_of_kind(BlockKind::Node).filter_map(|b| b.id()).collect()
}

fn parts(old: &str, new: &str) -> Option<Parts> {
    let (a, b) = (parse_pipe_md(old).ok()?, parse_pipe_md(new).ok()?);
    let mut out = Parts::default();
    for id in node_ids(&b) {
        match a.node_text(id) {
            None => out.added.push(id.to_string()),
            Some(t) if Some(t) != b.node_text(id) => out.changed.push(id.to_string()),
            _ => {}
        }
    }
    out.removed = node_ids(&a).into_iter().filter(|id| b.find_node(id).is_none()).map(String::from).collect();
    let of = |d: &PipeDocument, kinds: &[BlockKind]| d.blocks.iter().filter(|b| kinds.contains(&b.kind)).map(|b| b.raw_toml.clone()).collect::<Vec<_>>();
    let rows = |d: &PipeDocument| d.tables.iter().filter(|t| matches!(t.kind, pipemd::TableAnchorKind::Cases | pipemd::TableAnchorKind::Input | pipemd::TableAnchorKind::Expect)).map(|t| d.raw[t.span.start..t.span.end].to_string()).collect::<Vec<_>>();
    out.settings = of(&a, &[BlockKind::Pipeline]) != of(&b, &[BlockKind::Pipeline]);
    out.tests = of(&a, &[BlockKind::Test]) != of(&b, &[BlockKind::Test]) || rows(&a) != rows(&b);
    Some(out)
}

/// The changed files put together to the things that people know.
fn items(s: &Store, old: Option<&str>, new: &str, changes: &[Change]) -> Result<Vec<Item>> {
    let mut out: BTreeMap<String, Item> = BTreeMap::new();
    for c in changes {
        if c.file == CONNECTIONS {
            let get = |id: Option<&str>| -> Result<_> { Ok(connections(&id.map(|i| s.text(i, CONNECTIONS)).transpose()?.flatten().unwrap_or_default())) };
            let (a, b) = (get(old)?, get(Some(new))?);
            let before = out.len();
            // With another name it still has the same settings, and perhaps the variable of its password.
            let settings = |t: &str| t.lines().filter(|l| l.contains('=')).map(|l| l.trim().to_string()).collect::<BTreeSet<_>>();
            let was: BTreeMap<&String, &String> = b.iter().filter(|(n, _)| !a.contains_key(*n)).filter_map(|(n, y)| Some((n, a.iter().find(|(o, x)| !b.contains_key(*o) && settings(x).is_subset(&settings(y)))?.0))).collect();
            for n in a.keys().chain(b.keys()).filter(|n| !was.values().any(|w| w == n)).collect::<BTreeSet<_>>() {
                let state = match (a.get(n), b.get(n)) {
                    (None, _) if was.contains_key(n) => State::Changed,
                    (None, _) => State::Added,
                    (_, None) => State::Removed,
                    (x, y) if x != y => State::Changed,
                    _ => continue,
                };
                let key = format!("connection:{n}");
                out.insert(key.clone(), Item { name: n.clone(), key, was: was.get(n).map(|w| format!("connection:{w}")), state, moved: false, parts: None });
            }
            if out.len() > before {
                continue;
            }
        }
        let key = key_of(&c.file);
        let is_main = c.file == main_file(&key);
        let picture = layout_only(std::slice::from_ref(c));
        let e = out.entry(key.clone()).or_insert_with(|| Item { name: name_of(&key), key, was: None, state: State::Changed, moved: true, parts: None });
        e.moved &= picture;
        if is_main {
            e.state = c.state;
            e.was = c.was.as_deref().map(key_of);
            if e.key.starts_with("pipeline:") && c.state == State::Changed {
                let before = old.map(|o| s.text(o, c.was.as_deref().unwrap_or(&c.file))).transpose()?.flatten().unwrap_or_default();
                e.parts = parts(&before, &s.text(new, &c.file)?.unwrap_or_default());
            }
        }
    }
    let mut out: Vec<Item> = out.into_values().collect();
    // Pipelines are what people look for.
    out.sort_by_key(|i| (i.moved, !i.key.starts_with("pipeline:")));
    Ok(out)
}

/// What a version changed. The first one has everything in it, which is no news.
fn news(s: &Store, v: &Version) -> Result<Vec<Item>> {
    if v.before.is_none() {
        return Ok(Vec::new());
    }
    items(s, v.before.as_deref(), &v.id, &v.changes)
}

fn said(v: &Version, items: &[Item]) -> Value {
    let mut out = json!({ "id": v.id, "before": v.before, "at": v.at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string(), "by": v.by, "items": items });
    if let Value::Object(how) = serde_json::to_value(&v.how).unwrap_or_default() {
        how.into_iter().for_each(|(k, x)| out[k] = x);
    }
    out
}

/// The latest state is kept first. When that fails, the older versions are shown all the same.
fn up_to_date(root: &Path) -> Result<(Store, Vec<LeftOut>, Option<String>)> {
    let s = store(root)?;
    let (left_out, problem) = match s.record(&How::Outside) {
        Ok(l) => (l, None),
        Err(e) => (Vec::new(), Some(format!("{e:#}"))),
    };
    Ok((s, left_out, problem))
}

/// The versions, the newest first: of one thing with `item`, from the version `from` on.
pub fn list(root: &Path, query: &HashMap<String, String>) -> Result<Value> {
    let get = |k: &str| query.get(k).map(String::as_str).filter(|v| !v.is_empty());
    let (s, left_out, problem) = up_to_date(root)?;
    let mut item = get("item").map(str::to_string);
    let (mut out, mut next) = (Vec::new(), None);
    let baselines = s.baselines()?;
    let said = |v: &Version, items: &[Item]| {
        let mut row = said(v, items);
        row["baselines"] = json!(baselines.iter().filter(|b| b.id == v.id).map(|b| &b.name).collect::<Vec<_>>());
        row
    };
    for v in s.list(get("from"))? {
        let v = v?;
        if out.len() == PAGE {
            next = Some(v.id);
            break;
        }
        let mut all = news(&s, &v)?;
        if let Some(key) = &item {
            // The first version counts when the thing was there from the beginning.
            let first = v.before.is_none() && keys_at(&s, &v.id)?.contains(key);
            all.retain(|i| i.key == *key);
            if all.is_empty() && !first {
                continue;
            }
            // Before that it had another name.
            if let Some(was) = all.first().and_then(|i| i.was.clone()) {
                let mut row = said(&v, &all);
                row["item"] = json!(key);
                out.push(row);
                item = Some(was);
                continue;
            }
        }
        let mut row = said(&v, &all);
        row["item"] = json!(item);
        out.push(row);
    }
    Ok(json!({ "versions": out, "next": next, "item": item, "left_out": left_out, "problem": problem }))
}

/// Things that are not there any more, each with the last version that has it.
pub fn gone(root: &Path) -> Result<Value> {
    let (s, _, problem) = up_to_date(root)?;
    let mut seen = s.latest()?.map(|id| keys_at(&s, &id)).transpose()?.unwrap_or_default();
    let mut out = Vec::new();
    for v in s.list(None)? {
        let v = v?;
        if v.changes.iter().all(|c| c.state != State::Removed && c.file != CONNECTIONS && c.was.is_none()) {
            continue;
        }
        for i in news(&s, &v)? {
            // Under its new name it is still there.
            seen.extend(i.was.clone());
            if i.state == State::Removed && seen.insert(i.key.clone()) {
                out.push(json!({ "key": i.key, "name": i.name, "at": v.at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string(), "id": v.before }));
            }
        }
    }
    Ok(json!({ "gone": out, "problem": problem }))
}

/// The older and the newer version of a comparison: with the one before, or with the files now.
fn sides(s: &Store, v: &Version, against: &str) -> Result<(Option<String>, String)> {
    Ok(if against == "now" { (Some(v.id.clone()), s.latest()?.context("there are no versions yet")?) } else { (v.before.clone(), v.id.clone()) })
}

/// One version: everything in it, and what differs.
pub fn at(root: &Path, query: &HashMap<String, String>) -> Result<Value> {
    let get = |k: &str| query.get(k).map(String::as_str).unwrap_or_default();
    let s = store(root)?;
    let v = s.get(get("id"))?;
    let (old, new) = sides(&s, &v, get("against"))?;
    let changed = match &old {
        Some(o) => items(&s, Some(o), &new, &s.between(o, &new)?)?,
        None => Vec::new(),
    };
    let all: Vec<_> = keys_at(&s, &v.id)?.into_iter().map(|k| json!({ "key": k, "name": name_of(&k) })).collect();
    let mut out = said(&v, &changed);
    out["all"] = json!(all);
    out["latest"] = json!(s.latest()?.as_deref() == Some(v.id.as_str()));
    Ok(out)
}

#[derive(Serialize)]
struct Node {
    id: String,
    #[serde(rename = "type")]
    kind: String,
    summary: String,
    x: f64,
    y: f64,
    state: Option<State>,
    /// Not in the version that is shown, only in the one it is compared with.
    ghost: bool,
    lines: Vec<Line>,
}

#[derive(Serialize)]
struct Edge {
    from: String,
    to: String,
    state: Option<State>,
    ghost: bool,
}

/// The nodes and lines of a pipeline as they were, with the other files of that version.
fn picture(s: &Store, id: &str, file: &str) -> Result<(Vec<GraphNodeDto>, Vec<GraphEdgeDto>, Option<String>)> {
    let tmp = tempfile::tempdir()?;
    s.write_out(id, tmp.path())?;
    let defaults = ProjectDefaults::load_from_dir(tmp.path()).unwrap_or_default();
    let g = build_pipeline_graph(tmp.path(), file, &tmp.path().join(file), &defaults)?;
    let (mut nodes, mut edges) = (g.nodes, g.edges);
    // What a subflow gives back stands at the right.
    let right = nodes.iter().map(|n| n.x).fold(0.0, f64::max) + 300.0;
    let blank = nodes.first().cloned();
    for (i, e) in g.exits.unwrap_or_default().into_iter().enumerate() {
        let Some(mut n) = blank.clone() else { break };
        let source = e.from.split('.').next().unwrap_or_default().to_string();
        let y = nodes.iter().find(|n| n.id == source).map_or(i as f64 * 110.0, |n| n.y);
        (n.id, n.stage_type, n.summary) = (format!("outputs.{}", e.name), "output".into(), String::new());
        (n.x, n.y) = e.position.map_or((right, y), |p| (p.x, p.y));
        edges.push(GraphEdgeDto { id: n.id.clone(), source, source_port: None, target: n.id.clone(), target_alias: None, label: String::new(), carries_pii: false });
        nodes.push(n);
    }
    Ok((nodes, edges, g.parse_error))
}

/// A thing in a version: its text against the other one, and for a pipeline its picture.
pub fn show(root: &Path, query: &HashMap<String, String>) -> Result<Value> {
    let get = |k: &str| query.get(k).map(String::as_str).unwrap_or_default();
    let s = store(root)?;
    let v = s.get(get("id"))?;
    let key = get("item");
    let now = get("against") == "now";
    let (old, new) = sides(&s, &v, get("against"))?;
    let changed = match &old {
        Some(o) => items(&s, Some(o), &new, &s.between(o, &new)?)?,
        None => Vec::new(),
    };
    // Its key on either side, when it got another name in between.
    let renamed = changed.iter().find(|i| if now { i.was.as_deref() == Some(key) } else { i.key == key && i.was.is_some() });
    let (old_key, new_key) = renamed.map_or((key, key), |i| (i.was.as_deref().unwrap_or(key), i.key.as_str()));
    let (a, b) = (texts(&s, old.as_deref(), old_key)?, texts(&s, Some(&new), new_key)?);
    if a.is_empty() && b.is_empty() {
        bail!("\"{}\" was not there at that time", name_of(key));
    }
    let mut files = Vec::new();
    if let ([(f, x)], [(g, y)]) = (&a.iter().collect::<Vec<_>>()[..], &b.iter().collect::<Vec<_>>()[..]) {
        files.push(json!({ "file": g, "was": (f != g).then_some(f), "lines": diff(x, y)?, "text": if now { x } else { y } }));
    } else {
        for f in a.keys().chain(b.keys()).collect::<BTreeSet<_>>() {
            let (x, y) = (a.get(f), b.get(f));
            // Nothing to compare with is not the same as nothing there before.
            let lines = if old.is_none() { Vec::new() } else { diff(x.map_or("", |t| t), y.map_or("", |t| t))? };
            files.push(json!({ "file": f, "was": null, "lines": lines, "text": if now { x } else { y } }));
        }
    }
    let graph = if key.starts_with("pipeline:") { graph(&s, &a, &b, (old.as_deref(), &main_file(old_key)), (&new, &main_file(new_key)), now)? } else { Value::Null };
    Ok(json!({ "key": key, "name": name_of(key), "was": renamed.map(|_| name_of(if now { new_key } else { old_key })), "files": files, "graph": graph }))
}

fn graph(s: &Store, a: &BTreeMap<String, String>, b: &BTreeMap<String, String>, old: (Option<&str>, &str), new: (&str, &str), now: bool) -> Result<Value> {
    let there = |t: &BTreeMap<String, String>, id: Option<&str>, file: &str| match id {
        Some(id) if t.contains_key(file) => picture(s, id, file).map(Some),
        _ => Ok(None),
    };
    let (before, after) = (there(a, old.0, old.1)?, there(b, Some(new.0), new.1)?);
    // The very first version has nothing to be compared with.
    let compared = old.0.is_some();
    let text = |t: &BTreeMap<String, String>, file: &str| t.get(file).and_then(|t| parse_pipe_md(t).ok());
    let (doc_a, doc_b) = (text(a, old.1), text(b, new.1));
    let about = |d: &Option<PipeDocument>, id: &str| d.as_ref().and_then(|d| d.node_text(id)).map(String::from);
    let (shown, other, shown_is_new) = if now { (before, after, false) } else { (after, before, true) };
    // A pipeline that was deleted by this version is shown as it was before.
    let (shown, other, shown_is_new, only_ghosts) = match (shown, other) {
        (Some(x), y) => (x, y, shown_is_new, false),
        (None, Some(y)) => (y, None, !shown_is_new, true),
        (None, None) => return Ok(Value::Null),
    };
    let ids = |g: &(Vec<GraphNodeDto>, Vec<GraphEdgeDto>, Option<String>)| g.0.iter().map(|n| n.id.clone()).collect::<BTreeSet<_>>();
    let lines_of = |g: &(Vec<GraphNodeDto>, Vec<GraphEdgeDto>, Option<String>)| g.1.iter().map(edge).collect::<BTreeSet<_>>();
    let (mine, theirs) = (ids(&shown), other.as_ref().map(ids).unwrap_or_default());
    let (my_lines, their_lines) = (lines_of(&shown), other.as_ref().map(lines_of).unwrap_or_default());
    // Only on the shown side: it came with the newer version, or went with it.
    let alone = |on_shown: bool| if on_shown == shown_is_new { State::Added } else { State::Removed };
    let node = |n: &GraphNodeDto, ghost: bool| -> Result<Node> {
        let (x, y) = (about(&doc_a, &n.id), about(&doc_b, &n.id));
        let state = match () {
            _ if !compared => None,
            _ if ghost && !only_ghosts => Some(alone(false)),
            _ if !theirs.contains(&n.id) => Some(alone(true)),
            _ => (x != y).then_some(State::Changed),
        };
        let lines = if compared && state.is_some() { diff(x.as_deref().unwrap_or(""), y.as_deref().unwrap_or(""))? } else { x.or(y).unwrap_or_default().lines().map(|t| Line { k: ' ', t: t.to_string() }).collect() };
        Ok(Node { id: n.id.clone(), kind: n.stage_type.clone(), summary: n.summary.clone(), x: n.x, y: n.y, state, ghost, lines })
    };
    let mut nodes = shown.0.iter().map(|n| node(n, only_ghosts)).collect::<Result<Vec<_>>>()?;
    let mut edges: Vec<Edge> = my_lines.iter().map(|(f, t)| Edge { from: f.clone(), to: t.clone(), state: (compared && !their_lines.contains(&(f.clone(), t.clone()))).then(|| alone(true)), ghost: only_ghosts }).collect();
    if let Some(o) = &other {
        for n in o.0.iter().filter(|n| !mine.contains(&n.id)) {
            nodes.push(node(n, true)?);
        }
        edges.extend(their_lines.difference(&my_lines).map(|(f, t)| Edge { from: f.clone(), to: t.clone(), state: Some(alone(false)), ghost: true }));
    }
    Ok(json!({ "nodes": nodes, "edges": edges, "error": shown.2 }))
}

fn edge(e: &GraphEdgeDto) -> (String, String) {
    (e.source.clone(), e.target.clone())
}

// ---- putting back ----

#[derive(Debug, Deserialize)]
pub struct Back {
    id: String,
    /// One thing, or the whole project when it is empty.
    #[serde(default)]
    item: String,
    /// What the person has seen and agreed to. Without it nothing is changed, only said.
    #[serde(default)]
    plan: Option<Value>,
}

type Files = BTreeMap<String, Option<File>>;

/// What happens to one file, for a person who has to agree.
pub(crate) fn change(path: &str, old: Option<&File>, new: Option<&File>) -> Result<(State, Value)> {
    let state = match (old, new) {
        (None, _) => State::Added,
        (_, None) => State::Removed,
        _ => State::Changed,
    };
    let picture = path.ends_with(".layout.json");
    let text = |f: Option<&File>| f.map(|f| String::from_utf8_lossy(&f.bytes).into_owned()).unwrap_or_default();
    let lines = if picture || state != State::Changed { Vec::new() } else { diff(&text(old), &text(new))? };
    Ok((state, json!({ "file": path, "state": state, "picture": picture, "lines": lines })))
}

pub fn restore(scheduler: &Scheduler, r: Back) -> Result<Value> {
    let project = scheduler.project();
    let root = &project.root;
    let s = store(root)?;
    let left_out = s.record(&How::Outside)?;
    let latest = s.latest()?.context("there are no versions yet")?;
    let (files, mut notes) = wanted(&s, &r, &latest, &left_out)?;
    if files.is_empty() {
        bail!("nothing differs from now");
    }
    if let Some(f) = [CONNECTIONS, PROJECT].iter().find(|f| files.contains_key(**f)) {
        if !crate::signin::may(accounts::Role::Admin) {
            bail!("this would change {f}, which needs the role admin; put back single items instead");
        }
    }
    let mut changes = Vec::new();
    for (path, f) in &files {
        let (state, said) = change(path, s.file(&latest, path)?.as_ref(), f.as_ref())?;
        changes.push(said);
        let key = key_of(path);
        let Some((kind, id)) = key.split_once(':').filter(|(k, _)| ["schedule", "service"].contains(k) && *path == main_file(&key)) else { continue };
        match state {
            State::Removed => crate::names::at_rest(scheduler, kind, id)?,
            State::Added if crate::names::at_rest(scheduler, kind, id).is_err() => notes.push(format!("\"{id}\" is still switched on, so it works again as soon as it is back.")),
            State::Added => notes.push(format!("\"{id}\" comes back switched off. Runs and loaded files are not part of the versions, so look at them before you switch it on.")),
            State::Changed => {}
        }
    }
    let said = json!({ "latest": latest, "files": changes, "notes": notes });
    let Some(agreed) = r.plan else { return Ok(said) };
    if !crate::names::same_plan(&agreed, &said) {
        bail!("something was changed in the meantime; look again");
    }
    let before = broken(scheduler)?;
    s.put(&files, &How::Restored(r.id))?;
    Ok(json!({ "done": files.len(), "id": s.latest()?, "broken": broken(scheduler)?.difference(&before).collect::<Vec<_>>() }))
}

fn broken(scheduler: &Scheduler) -> Result<BTreeSet<String>> {
    let defaults = ProjectDefaults::load_from_dir(&scheduler.project().root).unwrap_or_default();
    Ok(crate::objects::list(&scheduler.project(), &defaults)?.items.into_iter().filter(|i| i.error.is_some()).map(|i| i.name).collect())
}

/// The files to write, and what to say about them.
fn wanted(s: &Store, r: &Back, latest: &str, left_out: &[LeftOut]) -> Result<(Files, Vec<String>)> {
    let mut out = Files::new();
    let mut notes = Vec::new();
    let item = r.item.as_str();
    if !item.is_empty() && !keys_at(s, &r.id)?.contains(item) {
        bail!("\"{}\" was not there at that time", name_of(item));
    }
    if let Some(name) = item.strip_prefix("connection:") {
        let old = s.text(&r.id, CONNECTIONS)?.unwrap_or_default();
        let part = crate::names::split_connection(&old, name)?.1;
        let now = s.text(latest, CONNECTIONS)?.unwrap_or_default();
        if connections(&now).get(name) != connections(&old).get(name) {
            let rest = crate::names::split_connection(&now, name)?.0;
            let text = crate::names::with_connection(&rest, &part)?;
            out.insert(CONNECTIONS.to_string(), Some(File { bytes: text.into_bytes(), program: false }));
        }
    } else {
        let (then, now) = (s.paths(&r.id)?, s.paths(latest)?);
        for path in then.keys().chain(now.keys()).collect::<BTreeSet<_>>() {
            if then.get(path) != now.get(path) && (item.is_empty() || key_of(path) == item) {
                out.insert(path.clone(), s.file(&r.id, path)?);
            }
        }
    }
    for l in left_out {
        if item.is_empty() {
            out.remove(&l.file);
            notes.push(format!("{} stays as it is, because no version can be made of it: {}", l.file, l.why));
        } else if out.contains_key(&l.file) {
            bail!("{} would be lost, because no version can be made of it: {}", l.file, l.why);
        }
    }
    Ok((out, notes))
}
