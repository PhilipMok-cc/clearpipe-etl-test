//! Give a thing of the project another name, or take it out. Everything that names it is found
//! first: a new name is written there too, and nothing is taken out while something needs it.

use std::collections::BTreeSet;
use std::fs;
use std::ops::Range;
use std::path::Path;

use anyhow::{bail, Context, Result};
use ir::ProjectDefaults;
use scheduler::def::is_id;
use scheduler::Scheduler;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use toml_edit::{Document, DocumentMut, Item, Table};

use crate::objects;

const PIPE: &str = ".pipe.md";
const LAYOUT: &str = ".pipe.layout.json";
const FORMAT: &str = ".format.md";
const SCHEDULE: &str = ".sched.md";
const SERVICE: &str = ".svc.md";
const COMPARE: &str = ".compare.md";
const PROJECT: &str = "clearpipe.toml";
const CONNECTIONS: &str = "connections.toml";
const KINDS: [&str; 8] = ["pipeline", "subflow", "format", "schedule", "service", "params", "calendar", "connection"];

#[derive(Debug, Deserialize)]
pub struct Which {
    kind: String,
    id: String,
    /// The new name.
    #[serde(default)]
    name: String,
    /// What the person has seen and agreed to. Without it nothing is changed, only said.
    #[serde(default)]
    plan: Option<Value>,
}

#[derive(Debug, Default, Serialize)]
struct Plan {
    /// Files that change, each with the lines before and after.
    files: Vec<Changed>,
    moves: Vec<(String, String)>,
    notes: Vec<String>,
}

#[derive(Debug, Serialize)]
struct Changed {
    file: String,
    lines: Vec<Line>,
    #[serde(skip)]
    text: String,
}

#[derive(Debug, Serialize)]
struct Line {
    n: usize,
    before: String,
    after: String,
}

// ---- where a name stands ----

/// A text in a settings block: the kind of block (`pipeline`, `node`, …), its key, and its value.
type Look<'a> = dyn FnMut(&str, &str, &str) -> Option<String> + 'a;

/// Ask `look` about every text in the settings blocks of a file, or in a whole `.toml` file, and
/// give the places where it wants another one. Everything else stays as it is, to the letter.
fn places(file: &str, raw: &str, look: &mut Look) -> Vec<(Range<usize>, String)> {
    let mut out = Vec::new();
    let mut read = |tag: &str, from: usize, to: usize| {
        if let Ok(doc) = Document::parse(&raw[from..to]) {
            for (k, item) in doc.iter() {
                walk(item, k, &mut |k, v, at| {
                    if let Some(new) = look(tag, k, v) {
                        out.push((from + at.start..from + at.end, toml_edit::Value::from(new).to_string()));
                    }
                });
            }
        }
    };
    if file.ends_with(".toml") {
        read("", 0, raw.len());
        return out;
    }
    let (mut at, mut open) = (0, None);
    for line in raw.split_inclusive('\n') {
        let next = at + line.len();
        match open {
            None => {
                if let Some(tag) = line.strip_prefix("~~~~toml") {
                    open = Some((tag.trim().to_string(), next));
                }
            }
            Some((ref tag, from)) if line.starts_with("~~~~") => {
                read(tag, from, at);
                open = None;
            }
            _ => {}
        }
        at = next;
    }
    out
}

fn walk(item: &Item, key: &str, f: &mut dyn FnMut(&str, &str, Range<usize>)) {
    if let Some(v) = item.as_value() {
        walk_value(v, key, f);
    } else if let Some(t) = item.as_table_like() {
        t.iter().for_each(|(k, i)| walk(i, k, f));
    } else if let Some(list) = item.as_array_of_tables() {
        list.iter().flat_map(|t| t.iter()).for_each(|(k, i)| walk(i, k, f));
    }
}

fn walk_value(v: &toml_edit::Value, key: &str, f: &mut dyn FnMut(&str, &str, Range<usize>)) {
    if let (Some(s), Some(at)) = (v.as_str(), v.span()) {
        f(key, s, at);
    } else if let Some(a) = v.as_array() {
        a.iter().for_each(|v| walk_value(v, key, f));
    } else if let Some(t) = v.as_inline_table() {
        t.iter().for_each(|(k, v)| walk_value(v, k, f));
    }
}

/// Does this text name the thing? The result is how it is written there with another name.
fn names_it(kind: &str, id: &str, file: &str, key: &str, value: &str, new: &str) -> Option<String> {
    let v = value.trim();
    let in_file = |all: &[&str]| all.iter().any(|e| file.ends_with(e));
    let short = |s: &str| s.strip_prefix("pipelines/").unwrap_or(s).to_string();
    let same = match kind {
        "pipeline" | "subflow" if file.ends_with(SCHEDULE) => return (key == "pipeline" && v == short(id)).then(|| short(new)),
        "pipeline" | "subflow" => in_file(&[PIPE, SERVICE]) && key == "pipe" && v == id,
        "format" => in_file(&[PIPE, COMPARE]) && key == "format_file" && v == id,
        "params" => file.ends_with(PIPE) && key == "param_sets" && v == id,
        "calendar" => in_file(&[SCHEDULE, SERVICE, PROJECT]) && key == "calendar" && v == id,
        "connection" => in_file(&[PIPE, SCHEDULE, SERVICE, COMPARE, FORMAT]) && key == "connection" && v == id,
        "schedule" => file.ends_with(SCHEDULE) && key == "schedule" && v == id,
        _ => false,
    };
    same.then(|| new.to_string())
}

/// Every file that may name something.
fn all_files(root: &Path) -> Vec<String> {
    let mut out: Vec<String> = [PROJECT.to_string()].into_iter().filter(|f| root.join(f).exists()).collect();
    for (folder, end) in [("pipelines", PIPE), ("schedules", SCHEDULE), ("services", SERVICE), ("compares", COMPARE), ("formats", FORMAT)] {
        find(root, folder, end, &mut out);
    }
    out.sort();
    out
}

fn find(root: &Path, folder: &str, end: &str, out: &mut Vec<String>) {
    for e in fs::read_dir(root.join(folder)).into_iter().flatten().flatten() {
        let path = format!("{folder}/{}", e.file_name().to_string_lossy());
        match e.file_type() {
            Ok(t) if t.is_dir() => find(root, &path, end, out),
            Ok(t) if t.is_file() && path.ends_with(end) => out.push(path),
            _ => {}
        }
    }
}

/// The files of a thing: a format has its versions next to it, a pipeline the places of its nodes.
fn own_files(root: &Path, kind: &str, id: &str) -> Result<Vec<String>> {
    if kind == "connection" {
        return match crate::model::connection_names(root).iter().any(|n| n == id) {
            true => Ok(Vec::new()),
            false => bail!("there is no connection \"{id}\""),
        };
    }
    let main = match kind {
        "pipeline" | "subflow" | "format" => {
            let (folder, end) = if kind == "format" { ("formats", FORMAT) } else { ("pipelines", PIPE) };
            let mut all = Vec::new();
            find(root, folder, end, &mut all);
            all.into_iter().find(|f| f == id)
        }
        "schedule" => Some(format!("schedules/{id}{SCHEDULE}")),
        "service" => Some(format!("services/{id}{SERVICE}")),
        "params" => Some(format!("params/{id}.toml")),
        "calendar" => Some(format!("calendars/{id}.toml")),
        _ => bail!("cannot do this for '{kind}'"),
    };
    let plain = kind == "format" || kind == "pipeline" || kind == "subflow" || is_id(id);
    let main = main.filter(|f| plain && root.join(f).is_file()).with_context(|| format!("cannot find \"{id}\""))?;
    let mut out = vec![main.clone()];
    if let Some(stem) = main.strip_suffix(PIPE) {
        out.extend(Some(format!("{stem}{LAYOUT}")).filter(|f| root.join(f).is_file()));
    }
    if let Some(stem) = main.strip_suffix(FORMAT) {
        let mut all = Vec::new();
        find(root, "formats", FORMAT, &mut all);
        all.sort();
        // `cust.20270401.format.md` is a version of `cust.format.md`.
        let version = |f: &String| f.strip_prefix(stem).and_then(|r| r.strip_prefix('.')?.strip_suffix(FORMAT)).is_some_and(|d| d.bytes().all(|b| b.is_ascii_digit()));
        out.extend(all.into_iter().filter(version));
    }
    Ok(out)
}

/// A schedule or service that is on, or at work, stays as it is.
pub fn at_rest(scheduler: &Scheduler, kind: &str, id: &str) -> Result<()> {
    let busy = match kind {
        "schedule" => scheduler.at_rest(id)?,
        "service" => service::view::at_rest(&scheduler.project().root, id)?,
        _ => true,
    };
    if !busy {
        bail!("\"{id}\" is switched on or still at work. Switch it off in Monitor first, and wait until it is done");
    }
    Ok(())
}

fn known(r: &Which) -> Result<()> {
    if r.kind == "dataset" {
        bail!("a dataset gets its name from the node that writes it; change it there. The data that is already written stays under the old name");
    }
    if !KINDS.contains(&r.kind.as_str()) {
        bail!("cannot do this for '{}'", r.kind);
    }
    Ok(())
}

// ---- another name ----

pub fn rename(scheduler: &Scheduler, defaults: &ProjectDefaults, r: Which) -> Result<Value> {
    known(&r)?;
    let project = scheduler.project();
    let root = &project.root;
    let plan = plan(scheduler, defaults, &r)?;
    let said = serde_json::to_value(&plan)?;
    let Some(agreed) = r.plan else { return Ok(said) };
    if !same_plan(&agreed, &said) {
        bail!("something was changed in the meantime; look at the list again");
    }

    let broken = |s: &Scheduler| -> Result<usize> { Ok(objects::list(&s.project(), defaults)?.items.iter().filter(|i| i.error.is_some()).count()) };
    let before = broken(scheduler)?;
    let old: Vec<(String, String)> = plan.files.iter().map(|f| Ok((f.file.clone(), fs::read_to_string(root.join(&f.file)).or_else(|e| if e.kind() == std::io::ErrorKind::NotFound { Ok(String::new()) } else { Err(e) })?))).collect::<Result<_>>()?;
    let back = || {
        for (from, to) in &plan.moves {
            if root.join(to).exists() && !root.join(from).exists() {
                let _ = fs::rename(root.join(to), root.join(from));
            }
        }
        for (file, text) in &old {
            let _ = crate::tables::write(&root.join(file), text);
        }
    };
    let work = || -> Result<()> {
        for f in &plan.files {
            crate::tables::write(&root.join(&f.file), &f.text)?;
        }
        for (from, to) in &plan.moves {
            fs::rename(root.join(from), root.join(to)).with_context(|| format!("cannot rename {from}"))?;
        }
        if broken(scheduler)? > before {
            bail!("with the new name something would no longer work, so everything is as it was");
        }
        match r.kind.as_str() {
            "schedule" => scheduler.rename(&r.id, r.name.trim()),
            "service" => service::view::rename(root, &r.id, r.name.trim()),
            _ => Ok(()),
        }
    };
    if let Err(e) = work() {
        back();
        return Err(e);
    }
    let id = plan.moves.first().filter(|_| ["pipeline", "subflow", "format"].contains(&r.kind.as_str()));
    Ok(json!({ "kind": r.kind, "id": id.map_or(r.name.trim(), |(_, to)| to.as_str()) }))
}

/// Is this what the person has seen? The notes may come back in the language of the page.
pub fn same_plan(agreed: &Value, said: &Value) -> bool {
    let bare = |v: &Value| {
        let mut v = v.clone();
        v.as_object_mut().map(|o| o.remove("notes"));
        v
    };
    bare(agreed) == bare(said)
}

/// A second pipeline or subflow with the same content. What uses the first one stays with it.
pub fn copy(root: &Path, r: Which) -> Result<Value> {
    let (kind, name) = (r.kind.as_str(), r.name.trim());
    if !["pipeline", "subflow"].contains(&kind) {
        bail!("cannot do this for '{kind}'");
    }
    if !is_id(name) {
        bail!("\"{name}\" cannot be a name: use letters, digits and _, starting with a letter");
    }
    let own = own_files(root, kind, &r.id)?;
    let folder = r.id.rsplit_once('/').context("no folder")?.0;
    let to = |end: &str| format!("{folder}/{name}{end}");
    if let Some(there) = [PIPE, LAYOUT].map(to).iter().find(|f| root.join(f).exists()) {
        bail!("there is already a file {there}");
    }
    let raw = fs::read_to_string(root.join(&r.id))?;
    let found = places(&r.id, &raw, &mut |tag, key, _| (tag == "pipeline" && key == "id").then(|| name.to_string()));
    let mut text = raw;
    for (at, new) in found.into_iter().rev() {
        text.replace_range(at, &new);
    }
    if own.len() > 1 {
        fs::copy(root.join(&own[1]), root.join(to(LAYOUT)))?;
    }
    crate::tables::write(&root.join(to(PIPE)), &text)?;
    Ok(json!({ "kind": kind, "id": to(PIPE) }))
}

fn plan(scheduler: &Scheduler, defaults: &ProjectDefaults, r: &Which) -> Result<Plan> {
    let project = scheduler.project();
    let root = &project.root;
    let (kind, id, name) = (r.kind.as_str(), r.id.as_str(), r.name.trim());
    let free = ["format", "connection"].contains(&kind) && name.starts_with(|c: char| c.is_ascii_alphanumeric());
    if !(is_id(name) || (free && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)))) {
        bail!("\"{name}\" cannot be a name: use letters, digits and _, starting with a letter");
    }
    let own = own_files(root, kind, id)?;
    at_rest(scheduler, kind, id)?;
    let mut plan = Plan::default();
    let mut new = name.to_string();
    if let Some(main) = own.first() {
        let (folder, file) = main.rsplit_once('/').context("no folder")?;
        let end = [PIPE, FORMAT, SCHEDULE, SERVICE, ".toml"].into_iter().find(|e| file.ends_with(e)).context("no ending")?;
        let stem = &file[..file.len() - end.len()];
        for f in &own {
            let rest = &f[folder.len() + 1 + stem.len()..];
            plan.moves.push((f.clone(), format!("{folder}/{name}{rest}")));
        }
        if plan.moves.iter().any(|(a, b)| a == b) {
            bail!("that is its name already");
        }
        // On some disks a name that differs only in capitals is the same file.
        if let Some((_, to)) = plan.moves.iter().find(|(_, to)| root.join(to).exists()) {
            bail!("there is already a file {to}");
        }
        if ["pipeline", "subflow", "format"].contains(&kind) {
            new = plan.moves[0].1.clone();
        }
    } else if crate::model::connection_names(root).iter().any(|n| n == name) {
        bail!("there is already a connection called \"{name}\"");
    }

    for file in all_files(root) {
        let raw = fs::read_to_string(root.join(&file))?;
        let mine = own.first() == Some(&file);
        let found = places(&file, &raw, &mut |tag, key, value| {
            let head = mine && key == "id" && ["pipeline", "schedule", "service"].contains(&tag);
            (head && value != name).then(|| name.to_string()).or_else(|| names_it(kind, id, &file, key, value, &new))
        });
        plan.files.extend(changed(&file, &raw, found));
    }
    if kind == "connection" {
        let raw = fs::read_to_string(root.join(CONNECTIONS))?;
        plan.files.push(compared(CONNECTIONS, &raw, connection_text(root, &raw, id, name)?));
        plan.notes.push("The password stays in the same environment variable.".into());
    }
    // A schedule without a calendar uses the one called `daily`.
    if kind == "calendar" && id == "daily" && defaults.calendar.is_none() {
        let raw = fs::read_to_string(root.join(PROJECT)).unwrap_or_default();
        let mut doc: DocumentMut = raw.parse()?;
        doc.entry("defaults").or_insert(Item::Table(Table::new())).as_table_like_mut().context("[defaults]")?.insert("calendar", toml_edit::value(name));
        plan.files.push(compared(PROJECT, &raw, doc.to_string()));
    }
    if kind == "format" {
        for (file, text) in patterns(root, defaults, id) {
            plan.notes.push(format!("{file} finds this format by a pattern, {text}. Look whether the new name still fits."));
        }
    }
    if kind == "service" {
        let s = service::def::load(root, id);
        if let Some(t) = s.as_ref().ok().and_then(|s| s.topics.as_ref()) {
            // The place in the topic is kept under the name of the group.
            let raw = fs::read_to_string(root.join(&own[0]))?;
            if t.group == format!("clearpipe-{id}") && !raw.lines().any(|l| l.trim_start().starts_with("group")) {
                let at = plan.files.iter_mut().find(|f| f.file == own[0]).context("its own file")?;
                let text = at.text.replacen("~~~~toml service\n", &format!("~~~~toml service\ngroup = \"{}\"\n", t.group), 1);
                *at = compared(&own[0], &raw, text);
            }
        } else if s.is_ok_and(|s| s.from == service::def::From::Api) {
            plan.notes.push("The address of the service changes with its name. Whoever calls it has to use the new one.".into());
        }
    }
    Ok(plan)
}

fn changed(file: &str, raw: &str, found: Vec<(Range<usize>, String)>) -> Option<Changed> {
    if found.is_empty() {
        return None;
    }
    let mut text = String::with_capacity(raw.len());
    let mut at = 0;
    for (place, new) in found {
        text += &raw[at..place.start];
        text += &new;
        at = place.end;
    }
    text += &raw[at..];
    Some(compared(file, raw, text))
}

/// The lines that differ. A line that is new has nothing before.
fn compared(file: &str, raw: &str, text: String) -> Changed {
    let (a, b): (Vec<_>, Vec<_>) = (raw.lines().collect(), text.lines().collect());
    let mut lines = Vec::new();
    let mut i = 0;
    let more = b.len().saturating_sub(a.len());
    let mut added = 0;
    for (n, new) in b.iter().enumerate() {
        if a.get(i) == Some(new) {
            i += 1;
        } else if added < more && b.get(n + 1).is_none_or(|x| Some(x) == a.get(i) || a.get(i).is_none()) {
            added += 1;
            lines.push(Line { n: n + 1, before: String::new(), after: new.to_string() });
        } else {
            lines.push(Line { n: n + 1, before: a.get(i).unwrap_or(&"").to_string(), after: new.to_string() });
            i += 1;
        }
    }
    Changed { file: file.to_string(), lines, text }
}

/// The same connections with one renamed. Its password stays where it is, which the name decides
/// when the file does not say it.
fn connection_text(root: &Path, raw: &str, id: &str, name: &str) -> Result<String> {
    let mut doc: DocumentMut = raw.parse()?;
    let envs: Vec<String> = doc.iter().filter(|(_, v)| v.is_table_like()).map(|(k, _)| k.to_string()).collect();
    let mut keep: BTreeSet<(String, &str, String)> = BTreeSet::new();
    let mut need = |env: &String, key: &'static str, var: &String, end: &str| {
        if *var == format!("{}_{end}", id.replace('-', "_").to_ascii_uppercase()) {
            keep.insert((env.clone(), key, var.clone()));
        }
    };
    for env in &envs {
        if let Some(s) = crate::config::secrets(root, env).get(id).and_then(|s| s["name"].as_str()) {
            need(env, "password_env", &s.to_string(), "PASSWORD");
        }
        if let Some(k) = ir::load_kafka_servers(root, env)?.get(id).and_then(|k| k.registry.clone()).filter(|r| r.user.is_some()) {
            need(env, "registry_password_env", &k.password_env, "REGISTRY_PASSWORD");
        }
    }
    for env in &envs {
        let t = doc[env.as_str()].as_table_like_mut().context("not a table")?;
        let Some(mut own) = t.remove(id) else { continue };
        if let Some(c) = own.as_table_like_mut().filter(|c| c.contains_key("type")) {
            for (_, key, var) in keep.iter().filter(|k| k.0 == *env) {
                if !c.contains_key(key) {
                    c.insert(key, toml_edit::value(var));
                }
            }
        }
        t.insert(name, own);
    }
    Ok(doc.to_string())
}

/// Nodes that find a format by a text with `${…}` in it.
fn patterns(root: &Path, defaults: &ProjectDefaults, id: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for file in all_files(root).into_iter().filter(|f| f.ends_with(PIPE)) {
        let raw = fs::read_to_string(root.join(&file)).unwrap_or_default();
        places(&file, &raw, &mut |_, key, v| {
            let fits = key == "format_file" && v.contains("${") && ir::format::FormatFiles::fitting(v, defaults).is_ok_and(|all| all.iter().any(|f| f == id));
            if fits {
                out.push((file.clone(), v.to_string()));
            }
            None
        });
    }
    out
}

// ---- taking out ----

/// Who needs it, as `kind:id`.
fn users(scheduler: &Scheduler, defaults: &ProjectDefaults, r: &Which) -> Result<BTreeSet<String>> {
    let project = scheduler.project();
    let root = &project.root;
    let kind = if r.kind == "subflow" { "pipeline" } else { &r.kind };
    let me = format!("{kind}:{}", r.id);
    let all = objects::list(&scheduler.project(), defaults)?.links;
    let mut out: BTreeSet<String> = all.iter().filter(|(_, used)| *used == me).map(|(user, _)| user.clone()).collect();
    if kind == "pipeline" {
        // A dataset is only gone when nobody else writes it.
        let written: Vec<&String> = all.iter().filter(|(d, w)| d.starts_with("dataset:") && *w == me).map(|(d, _)| d).collect();
        out.retain(|u| !u.starts_with("dataset:"));
        for d in written {
            if all.iter().filter(|(x, w)| x == d && *w != me && w.starts_with("pipeline:")).count() == 0 {
                out.extend(all.iter().filter(|(u, x)| x == d && *u != me).map(|(u, _)| u.clone()));
            }
        }
    }
    for file in all_files(root) {
        let raw = fs::read_to_string(root.join(&file))?;
        if !places(&file, &raw, &mut |_, key, value| names_it(&r.kind, &r.id, &file, key, value, "")).is_empty() {
            let id = file.rsplit('/').next().unwrap_or(&file);
            out.insert(if file == PROJECT {
                "project:".to_string()
            } else if let Some(s) = id.strip_suffix(SCHEDULE) {
                format!("schedule:{s}")
            } else if let Some(s) = id.strip_suffix(SERVICE) {
                format!("service:{s}")
            } else {
                format!("pipeline:{file}")
            });
        }
    }
    out.remove(&me);
    Ok(out)
}

pub fn delete(scheduler: &Scheduler, defaults: &ProjectDefaults, r: Which) -> Result<Value> {
    known(&r)?;
    let project = scheduler.project();
    let root = &project.root;
    let files = own_files(root, &r.kind, &r.id)?;
    let users = users(scheduler, defaults, &r)?;
    at_rest(scheduler, &r.kind, &r.id)?;
    let said = json!({ "users": users, "files": if r.kind == "connection" { vec![CONNECTIONS.to_string()] } else { files.clone() } });
    let Some(agreed) = r.plan else { return Ok(said) };
    if agreed != said {
        bail!("something was changed in the meantime; look again");
    }
    if !users.is_empty() {
        bail!("it is still used");
    }
    // The versions are the only way back, so what they do not have stays.
    let kept: BTreeSet<String> = if r.kind == "connection" { [CONNECTIONS.to_string()].into() } else { files.iter().cloned().collect() };
    let store = crate::history::store(root)?;
    let left_out = store.record(&versions::How::Outside)?;
    if let Some(l) = left_out.iter().find(|l| kept.contains(&l.file)) {
        bail!("{} would be lost, because no version can be made of it: {}", l.file, l.why);
    }
    if !store.is_kept(&kept)? {
        bail!("something was changed in the meantime; look again");
    }
    if r.kind == "connection" {
        let raw = fs::read_to_string(root.join(CONNECTIONS))?;
        crate::tables::write(&root.join(CONNECTIONS), &split_connection(&raw, &r.id)?.0)?;
    }
    for f in &files {
        fs::remove_file(root.join(f)).with_context(|| format!("cannot take away {f}"))?;
    }
    Ok(json!({ "deleted": r.id }))
}

/// The text without a connection, and only that connection.
pub fn split_connection(raw: &str, id: &str) -> Result<(String, String)> {
    let mut doc: DocumentMut = raw.parse()?;
    let mut part = DocumentMut::new();
    let envs: Vec<String> = doc.iter().filter(|(_, v)| v.is_table_like()).map(|(k, _)| k.to_string()).collect();
    for env in envs {
        let t = doc[env.as_str()].as_table_like_mut().context("not a table")?;
        if let Some(c) = t.remove(id) {
            let mut above = Table::new();
            above.set_implicit(true);
            above.insert(id, c);
            part.insert(&env, Item::Table(above));
        }
        if t.is_empty() {
            doc.remove(&env);
        }
    }
    Ok((doc.to_string(), part.to_string()))
}

/// The text with the connections of `part` as well.
pub fn with_connection(raw: &str, part: &str) -> Result<String> {
    let part: DocumentMut = part.parse()?;
    let mut doc: DocumentMut = raw.parse()?;
    for (env, t) in part.iter() {
        for (name, c) in t.as_table_like().into_iter().flat_map(|t| t.iter()) {
            let mut above = Table::new();
            above.set_implicit(true);
            let to = doc.entry(env).or_insert(Item::Table(above)).as_table_like_mut().context("not a table")?;
            let mut c = c.clone();
            if let Some(t) = c.as_table_mut() {
                t.set_position(None);
            }
            to.insert(name, c);
        }
    }
    Ok(doc.to_string())
}
