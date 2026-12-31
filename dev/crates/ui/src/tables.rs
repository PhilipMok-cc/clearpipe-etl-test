//! The pages of `params/*.toml`, a value for each environment, and `calendars/*.toml`, the holidays
//! of each year. Only what changed is written: remarks and the order of the rest stay.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use ir::{param_text, ProjectDefaults};
use pipemd::{parse_pipe_md, BlockKind};
use scheduler::calendar::Calendar;
use scheduler::def::is_id;
use serde::Deserialize;
use serde_json::{json, Value};
use toml_edit::{Array, DocumentMut, Item, Table};

/// The names of the `.toml` files of a folder, sorted.
pub fn names(root: &Path, folder: &str) -> Vec<String> {
    let mut out: Vec<String> = fs::read_dir(root.join(folder))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().to_string_lossy().strip_suffix(".toml").map(String::from))
        .collect();
    out.sort();
    out
}

fn path_of(root: &Path, folder: &str, name: &str) -> Result<PathBuf> {
    if !names(root, folder).iter().any(|n| n == name) {
        bail!("cannot find {folder}/{name}.toml");
    }
    Ok(root.join(folder).join(format!("{name}.toml")))
}

/// The text of the file, when it is still the one that the page shows.
fn unchanged(path: &Path, was: &str) -> Result<()> {
    if fs::read_to_string(path)? != was {
        bail!("the file was changed elsewhere since you opened it; load the page again");
    }
    Ok(())
}

pub fn write(path: &Path, text: &str) -> Result<()> {
    let tmp = path.with_extension("toml.tmp");
    fs::write(&tmp, text)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// The parameter files that a pipeline names.
pub fn param_sets(doc: &pipemd::PipeDocument) -> Vec<String> {
    let block = doc.blocks_of_kind(BlockKind::Pipeline).next();
    let list = block.and_then(|b| b.doc.get("param_sets")?.as_array());
    list.into_iter().flatten().filter_map(|v| v.as_str().map(String::from)).collect()
}

// ---- something new ----

pub fn create(root: &Path, kind: &str, name: &str, from: &str, env: &str) -> Result<Value> {
    if !is_id(name) {
        bail!("\"{name}\" cannot be a name: use letters, digits and _, starting with a letter");
    }
    let folder = if kind == "params" { "params" } else { "calendars" };
    let path = root.join(folder).join(format!("{name}.toml"));
    if path.exists() {
        bail!("there is already a file {folder}/{name}.toml");
    }
    let text = if kind == "params" {
        let mut doc = DocumentMut::new();
        doc.insert(env, Item::Table(Table::new()));
        doc.to_string()
    } else if let Some(other) = from.strip_prefix("copy:") {
        fs::read_to_string(path_of(root, folder, other)?)?
    } else if from == "daily" {
        "every_day = true\n".to_string()
    } else {
        let year = chrono::Local::now().format("%Y");
        format!("rest = [\"sat\", \"sun\"]\n\n[holidays]\n{year} = []\n")
    };
    fs::create_dir_all(path.parent().context("no folder")?)?;
    write(&path, &text)?;
    Ok(json!({ "kind": kind, "id": name, "remarks": [] }))
}

// ---- parameters ----

pub fn params(root: &Path, defaults: &ProjectDefaults, name: &str) -> Result<Value> {
    let text = fs::read_to_string(path_of(root, "params", name)?)?;
    let doc = match text.parse::<DocumentMut>() {
        Ok(doc) => doc,
        Err(e) => return Ok(json!({ "id": name, "text": text, "error": e.to_string() })),
    };
    let envs: Vec<Value> = doc
        .iter()
        .filter_map(|(env, item)| {
            let t = item.as_table()?;
            let values: Vec<_> = t.iter().filter(|(k, _)| *k != "extends").map(|(k, v)| json!([k, param_text(v)])).collect();
            Some(json!({ "name": env, "extends": t.get("extends").and_then(|e| e.as_str()), "values": values }))
        })
        .collect();
    // Which pipelines ask for each value.
    let mut used: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for p in crate::model::list_pipelines(root, defaults)? {
        let raw = fs::read_to_string(root.join(&p.file)).unwrap_or_default();
        if !parse_pipe_md(&raw).is_ok_and(|d| param_sets(&d).iter().any(|s| s == name)) {
            continue;
        }
        for rest in raw.split("${env.").skip(1) {
            let key = rest.split(['}', ':']).next().unwrap_or_default();
            used.entry(key.to_string()).or_default().insert(p.file.clone());
        }
    }
    let error = problem(name, &text).err().map(|e| format!("{e:#}"));
    Ok(json!({ "id": name, "text": text, "envs": envs, "used": used, "error": error }))
}

/// Every environment can be read, with what it takes from another one.
fn problem(name: &str, text: &str) -> Result<()> {
    let doc: DocumentMut = text.parse()?;
    for (env, _) in doc.iter().filter(|(_, v)| v.is_table()) {
        ir::param_set_values(text, name, env).with_context(|| format!("[{env}]"))?;
    }
    Ok(())
}

pub fn params_error(root: &Path, name: &str) -> Option<String> {
    let text = fs::read_to_string(root.join("params").join(format!("{name}.toml"))).map_err(Into::into);
    text.and_then(|t| problem(name, &t)).err().map(|e| format!("{e:#}"))
}

#[derive(Deserialize)]
pub struct Env {
    name: String,
    extends: Option<String>,
    values: Vec<(String, String)>,
}

#[derive(Deserialize)]
pub struct ParamsChange {
    id: String,
    /// The text that the change was made to.
    was: String,
    /// The whole file as text, or all its environments.
    text: Option<String>,
    envs: Option<Vec<Env>>,
}

pub fn change_params(root: &Path, defaults: &ProjectDefaults, r: ParamsChange) -> Result<Value> {
    let path = path_of(root, "params", &r.id)?;
    unchanged(&path, &r.was)?;
    let text = match (r.text, r.envs) {
        (Some(text), _) => text,
        (None, Some(envs)) => with_envs(&r.was, &envs)?,
        _ => bail!("nothing to change"),
    };
    problem(&r.id, &text)?;
    write(&path, &text)?;
    params(root, defaults, &r.id)
}

fn with_envs(raw: &str, envs: &[Env]) -> Result<String> {
    let mut doc: DocumentMut = raw.parse()?;
    let plain = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    let gone: Vec<String> = doc.iter().filter(|(k, v)| v.is_table() && !envs.iter().any(|e| e.name == *k)).map(|(k, _)| k.to_string()).collect();
    for k in &gone {
        doc.remove(k);
    }
    for (n, env) in envs.iter().enumerate() {
        if envs[..n].iter().any(|e| e.name == env.name) {
            bail!("there are two environments called \"{}\"", env.name);
        }
        if !doc.contains_key(&env.name) {
            if !plain(&env.name) {
                bail!("\"{}\" cannot be the name of an environment: use letters, digits and _", env.name);
            }
            let mut t = Table::new();
            if !doc.is_empty() {
                t.decor_mut().set_prefix("\n");
            }
            doc.insert(&env.name, Item::Table(t));
        }
        let t = doc[env.name.as_str()].as_table_mut().with_context(|| format!("\"{}\" is not a table [{}]", env.name, env.name))?;
        let gone: Vec<String> = t.iter().map(|(k, _)| k.to_string()).filter(|k| k != "extends" && !env.values.iter().any(|(v, _)| v == k)).collect();
        for k in &gone {
            t.remove(k);
        }
        match env.extends.as_deref().filter(|e| !e.is_empty()) {
            Some(e) => set(t, "extends", e),
            None => drop(t.remove("extends")),
        }
        for (m, (k, v)) in env.values.iter().enumerate() {
            if env.values[..m].iter().any(|(o, _)| o == k) {
                bail!("\"{k}\" is there twice");
            }
            if !t.contains_key(k) && (!plain(k) || k == "extends") {
                bail!("\"{k}\" cannot be the name of a value: use letters, digits and _");
            }
            set(t, k, v);
        }
    }
    Ok(doc.to_string())
}

/// Write it as the kind of value that is there, when the text says the same; `007` stays text.
fn set(t: &mut Table, key: &str, text: &str) {
    let old = t.get(key);
    if old.is_some_and(|o| param_text(o) == text) {
        return;
    }
    let same = |v: Option<toml_edit::Value>| v.filter(|_| old.is_some());
    let mut new = same(match old.and_then(|o| o.as_value()) {
        Some(toml_edit::Value::Integer(_)) => text.parse::<i64>().ok().filter(|i| i.to_string() == text).map(toml_edit::Value::from),
        Some(toml_edit::Value::Boolean(_)) => text.parse::<bool>().ok().map(toml_edit::Value::from),
        _ => None,
    })
    .unwrap_or_else(|| toml_edit::Value::from(text));
    match t.get_mut(key).and_then(|i| i.as_value_mut()) {
        Some(v) => {
            *new.decor_mut() = v.decor().clone();
            *v = new;
        }
        None => drop(t.insert(key, toml_edit::value(new))),
    }
}

// ---- calendars ----

pub fn calendar(root: &Path, id: &str) -> Result<Value> {
    let text = fs::read_to_string(path_of(root, "calendars", id)?)?;
    if let Err(e) = Calendar::parse(id, &text) {
        return Ok(json!({ "id": id, "text": text, "error": format!("{e:#}") }));
    }
    let doc: DocumentMut = text.parse()?;
    let list = |i: Option<&Item>| i.and_then(|i| i.as_array()).into_iter().flatten().filter_map(|v| v.as_str().map(String::from)).collect::<Vec<_>>();
    let years: BTreeMap<String, Vec<String>> = doc
        .get("holidays")
        .and_then(|h| h.as_table_like())
        .into_iter()
        .flat_map(|t| t.iter().map(|(y, d)| (y.to_string(), list(Some(d)))).collect::<Vec<_>>())
        .collect();
    let rest: Vec<String> = list(doc.get("rest")).iter().filter_map(|d| d.parse().ok().map(day_name)).collect();
    Ok(json!({
        "id": id, "text": text, "error": null, "years": years, "rest": rest,
        "name": doc.get("name").and_then(|n| n.as_str()).unwrap_or_default(),
        "every_day": doc.get("every_day").and_then(|e| e.as_bool()).unwrap_or(false),
    }))
}

fn day_name(d: chrono::Weekday) -> String {
    d.to_string().to_ascii_lowercase()
}

#[derive(Deserialize)]
pub struct CalendarChange {
    id: String,
    was: String,
    /// The whole file as text, or all of the others.
    text: Option<String>,
    #[serde(default)]
    name: String,
    #[serde(default)]
    every_day: bool,
    #[serde(default)]
    rest: Vec<String>,
    #[serde(default)]
    years: BTreeMap<i32, BTreeSet<NaiveDate>>,
}

pub fn change_calendar(root: &Path, r: CalendarChange) -> Result<Value> {
    let path = path_of(root, "calendars", &r.id)?;
    unchanged(&path, &r.was)?;
    let text = match &r.text {
        Some(text) => text.clone(),
        None => with_days(&r)?,
    };
    Calendar::parse(&r.id, &text)?;
    write(&path, &text)?;
    calendar(root, &r.id)
}

fn with_days(r: &CalendarChange) -> Result<String> {
    let mut doc: DocumentMut = r.was.parse()?;
    let name = r.name.trim();
    if name.is_empty() {
        doc.remove("name");
    } else {
        set(doc.as_table_mut(), "name", name);
    }
    if r.every_day {
        doc.remove("rest");
        doc.remove("holidays");
        if doc.get("every_day").and_then(|e| e.as_bool()) != Some(true) {
            doc["every_day"] = toml_edit::value(true);
        }
        return Ok(doc.to_string());
    }
    doc.remove("every_day");
    let day = |s: &str| s.parse::<chrono::Weekday>().ok().map(day_name);
    let now: Vec<_> = doc.get("rest").and_then(|v| v.as_array()).into_iter().flatten().filter_map(|v| day(v.as_str()?)).collect();
    if now.iter().collect::<BTreeSet<_>>() != r.rest.iter().collect() {
        if r.rest.is_empty() {
            doc.remove("rest");
        } else {
            doc["rest"] = toml_edit::value(r.rest.iter().map(String::as_str).collect::<Array>());
        }
    }
    if doc.get("holidays").and_then(|h| h.as_table_like()).is_none() {
        let mut t = Table::new();
        t.decor_mut().set_prefix("\n");
        doc["holidays"] = Item::Table(t);
    }
    let t = doc["holidays"].as_table_like_mut().expect("made above");
    let gone: Vec<String> = t.iter().map(|(y, _)| y.to_string()).filter(|y| !y.parse().is_ok_and(|y: i32| r.years.contains_key(&y))).collect();
    for y in &gone {
        t.remove(y);
    }
    for (year, days) in &r.years {
        let key = year.to_string();
        let old = t.get(&key).and_then(|v| v.as_array());
        let same = old.is_some_and(|a| a.iter().filter_map(|v| v.as_str()?.parse().ok()).collect::<BTreeSet<NaiveDate>>() == *days);
        if !same {
            let list = days_text(days, &old.map(|a| a.to_string()).unwrap_or_default());
            let value: toml_edit::Value = list.parse().context("the dates")?;
            match t.get_mut(&key).and_then(|i| i.as_value_mut()) {
                Some(v) => {
                    let mut value = value;
                    *value.decor_mut() = v.decor().clone();
                    *v = value;
                }
                None => drop(t.insert(&key, toml_edit::value(value))),
            }
        }
    }
    Ok(doc.to_string())
}

/// Six dates on a line; one on a line where the old list has a remark next to a date.
fn days_text(days: &BTreeSet<NaiveDate>, old: &str) -> String {
    if days.is_empty() {
        return "[]".to_string();
    }
    let mut remarks: BTreeMap<String, &str> = BTreeMap::new();
    for line in old.lines() {
        if let Some((before, remark)) = line.split_once('#') {
            if let [_, date, _] = before.split('"').collect::<Vec<_>>()[..] {
                remarks.insert(date.to_string(), remark.trim());
            }
        }
    }
    let days: Vec<String> = days.iter().map(|d| d.to_string()).collect();
    let mut out = String::from("[\n");
    if remarks.is_empty() {
        for line in days.chunks(6) {
            out += &format!("  {},\n", line.iter().map(|d| format!("\"{d}\"")).collect::<Vec<_>>().join(", "));
        }
    } else {
        for d in &days {
            out += &format!("  \"{d}\",{}\n", remarks.get(d).map(|r| format!(" # {r}")).unwrap_or_default());
        }
    }
    out + "]"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_change_in_place() {
        let raw = "# storage\n[dev]\ndir = \"data\"\nthreads = 4    # at most\non = true\n\n[prod]\nextends = \"dev\"\ndir = \"s3://p\" # bucket\n";
        let env = |name: &str, extends: Option<&str>, values: &[(&str, &str)]| Env {
            name: name.into(),
            extends: extends.map(String::from),
            values: values.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        };
        let dev = || env("dev", None, &[("dir", "data"), ("threads", "4"), ("on", "true")]);
        let prod = || env("prod", Some("dev"), &[("dir", "s3://p")]);
        assert_eq!(with_envs(raw, &[dev(), prod()]).unwrap(), raw);
        let new = with_envs(raw, &[env("dev", None, &[("dir", "data"), ("threads", "8"), ("on", "false")]), prod()]).unwrap();
        assert_eq!(new, raw.replace("threads = 4 ", "threads = 8 ").replace("on = true", "on = false"));
        // Not a number any more, and one that only looks like a number.
        let new = with_envs(raw, &[env("dev", None, &[("dir", "data"), ("threads", "008"), ("code", "7")])]).unwrap();
        assert_eq!(new, "# storage\n[dev]\ndir = \"data\"\nthreads = \"008\"    # at most\ncode = \"7\"\n");
        let new = with_envs(raw, &[dev(), prod(), env("uat", Some("prod"), &[("dir", "")])]).unwrap();
        assert_eq!(new, format!("{raw}\n[uat]\nextends = \"prod\"\ndir = \"\"\n"));
        assert!(problem("p", &new).is_ok());
        let half = ir::param_set_values("[dev]\nrate = 0.50 # half\n", "p", "dev").unwrap();
        assert_eq!(half["rate"], "0.50");
        assert!(problem("p", &with_envs(raw, &[prod()]).unwrap()).is_err(), "prod takes from dev");
        for bad in [env("a b", None, &[]), env("x", None, &[("a.b", "1")]), env("x", None, &[("a", "1"), ("a", "2")]), env("dev", None, &[])] {
            assert!(with_envs(raw, &[dev(), bad]).is_err());
        }
    }

    #[test]
    fn holidays_change_in_place() {
        let raw = "# from the government\nname = \"HK\"\nrest = [\"Sat\", \"sun\"]\n\n[holidays]\n2026 = [\"2026-01-01\"] # done\n2027 = [\n  \"2027-01-01\", # New Year\n  \"2027-12-25\", # Christmas\n]\n";
        let d = |s: &str| s.parse::<NaiveDate>().unwrap();
        let mut c = CalendarChange {
            id: "hk".into(),
            was: raw.into(),
            text: None,
            name: "HK".into(),
            every_day: false,
            rest: vec!["sat".into(), "sun".into()],
            years: BTreeMap::from([(2026, BTreeSet::from([d("2026-01-01")])), (2027, BTreeSet::from([d("2027-01-01"), d("2027-12-25")]))]),
        };
        assert_eq!(with_days(&c).unwrap(), raw);
        c.years.get_mut(&2027).unwrap().insert(d("2027-05-01"));
        assert_eq!(with_days(&c).unwrap(), raw.replace("  \"2027-12-25\"", "  \"2027-05-01\",\n  \"2027-12-25\""));
        c.years.insert(2028, BTreeSet::from([d("2028-01-01")]));
        c.years.remove(&2026);
        let new = with_days(&c).unwrap();
        assert!(!new.contains("2026") && new.ends_with("2028 = [\n  \"2028-01-01\",\n]\n"), "{new}");
        assert!(Calendar::parse("hk", &new).is_ok());
        c.every_day = true;
        let new = with_days(&c).unwrap();
        assert!(Calendar::parse("hk", &new).is_ok() && new.contains("every_day = true") && new.contains("# from the government"), "{new}");
        // And back again.
        c.was = new;
        c.every_day = false;
        assert!(Calendar::parse("hk", &with_days(&c).unwrap()).is_ok());
    }
}
