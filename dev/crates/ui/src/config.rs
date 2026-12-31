//! The pages of `clearpipe.toml` and `connections.toml`. Only the settings that changed are
//! written, and only when everything that reads the file accepts it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use ir::{load_connections, load_file_servers, load_kafka_servers, HttpAuth, FileServerKind};
use scheduler::Project;
use serde::Deserialize;
use serde_json::{json, Value};
use toml_edit::{Array, DocumentMut, InlineTable, Item, Table, TableLike};

const PROJECT: &str = "clearpipe.toml";
const CONNECTIONS: &str = "connections.toml";

fn text_of(root: &Path, file: &str) -> Result<String> {
    if ![PROJECT, CONNECTIONS].contains(&file) {
        bail!("'{file}' has no page");
    }
    let path = root.join(file);
    if path.exists() { Ok(fs::read_to_string(path)?) } else { Ok(String::new()) }
}

pub fn get(project: &Project, file: &str) -> Result<Value> {
    let root = &project.root;
    let text = text_of(root, file)?;
    let error = check(root, file, &text).err().map(|e| format!("{e:#}"));
    let env = &project.settings.env;
    let mut envs = BTreeSet::from([env.clone()]);
    let mut add = |doc: &DocumentMut| envs.extend(doc.iter().filter(|(_, v)| v.is_table_like()).map(|(k, _)| k.to_string()));
    for name in crate::tables::names(root, "params") {
        fs::read_to_string(root.join("params").join(format!("{name}.toml"))).ok().and_then(|t| t.parse().ok()).iter().for_each(&mut add);
    }
    text_of(root, CONNECTIONS)?.parse().iter().for_each(&mut add);
    let doc = text.parse::<DocumentMut>().ok();
    let own = doc.as_ref().filter(|_| file == PROJECT).and_then(|d| d.get("defaults")?.as_table_like());
    envs.extend(own.into_iter().flat_map(|t| t.iter().filter(|(_, v)| v.is_table_like()).map(|(k, _)| k.to_string()).collect::<Vec<_>>()));
    Ok(json!({
        "file": file, "text": text, "error": error, "env": env, "envs": envs,
        "doc": doc.map(|d| crate::model::toml_to_json(d.as_item())),
        "secrets": if file == CONNECTIONS { json!(secrets(root, env)) } else { Value::Null },
    }))
}

/// The environment variables that the connections of this environment need, and which are there.
/// Never what they hold.
pub fn secrets(root: &Path, env: &str) -> BTreeMap<String, Value> {
    let mut need: Vec<(String, String)> = Vec::new();
    need.extend(load_connections(root, env).unwrap_or_default().into_values().map(|c| (c.name, c.password_env)));
    for s in load_file_servers(root, env).unwrap_or_default().into_values() {
        let wanted = match &s.kind {
            FileServerKind::S3 { .. } => s.user.is_some(),
            FileServerKind::Sftp { key_file, .. } => key_file.is_none(),
            FileServerKind::Http { auth, .. } => *auth != HttpAuth::None,
        };
        need.extend(wanted.then_some((s.name, s.secret_env)));
    }
    need.extend(load_kafka_servers(root, env).unwrap_or_default().into_values().filter(|s| s.user.is_some()).map(|s| (s.name, s.password_env)));
    need.into_iter().map(|(name, var)| (name, { let at = connectors::secrets::place(root, &var); json!({ "set": at.is_some(), "at": at, "name": var }) })).collect()
}

/// Keep the password of a connection on this machine, or take it away again.
/// Which one is meant comes from the connection, so nothing else can be written from a page.
pub async fn change_password(project: &Project, name: &str, password: Option<String>) -> Result<Value> {
    let (root, env) = (project.root.clone(), &project.settings.env);
    let secrets = secrets(&root, env);
    let Some(var) = secrets.get(name).and_then(|s| s["name"].as_str()).map(String::from) else {
        bail!("'{name}' needs no password in the environment '{env}'");
    };
    tokio::task::spawn_blocking(move || match password {
        Some(p) => connectors::secrets::keep(&root, &var, &p),
        None => connectors::secrets::forget(&root, &var),
    })
    .await??;
    Ok(json!({}))
}

pub fn connections_error(root: &Path) -> Option<String> {
    text_of(root, CONNECTIONS).and_then(|t| check(root, CONNECTIONS, &t)).err().map(|e| format!("{e:#}"))
}

/// Everything that reads the file accepts it.
fn check(root: &Path, file: &str, text: &str) -> Result<()> {
    let doc: DocumentMut = text.parse()?;
    let tmp = tempfile::tempdir()?;
    fs::write(tmp.path().join(file), text)?;
    if file == PROJECT {
        let d = scheduler::project::defaults(tmp.path())?;
        scheduler::project::Settings::load(tmp.path())?;
        service::settings::Settings::load(tmp.path())?;
        if let Some(c) = d.calendar.filter(|c| c != "daily" && !root.join("calendars").join(format!("{c}.toml")).exists()) {
            bail!("there is no calendar '{c}'");
        }
    } else {
        for (env, _) in doc.iter() {
            load_connections(tmp.path(), env)?;
            load_file_servers(tmp.path(), env)?;
            load_kafka_servers(tmp.path(), env)?;
        }
    }
    Ok(())
}

#[derive(Deserialize)]
pub struct Set {
    path: Vec<String>,
    /// `null` takes it out.
    value: Value,
}

#[derive(Deserialize)]
pub struct Change {
    file: String,
    /// The text that the change was made to.
    was: String,
    /// The whole file as text, or the settings that change.
    text: Option<String>,
    #[serde(default)]
    set: Vec<Set>,
}

pub fn change(project: &Project, r: Change) -> Result<Value> {
    let root = &project.root;
    if text_of(root, &r.file)? != r.was {
        bail!("the file was changed elsewhere since you opened it; load the page again");
    }
    let text = match r.text {
        Some(text) => text,
        None => with(&r.was, &r.set)?,
    };
    check(root, &r.file, &text).map_err(|e| {
        // The copy that was checked is in a folder of its own.
        let e = format!("{e:#}");
        anyhow::anyhow!(e.split_once(&format!("{}': ", r.file)).map_or(e.clone(), |(_, m)| m.to_string()))
    })?;
    crate::tables::write(&root.join(&r.file), &text)?;
    get(project, &r.file)
}

fn with(raw: &str, set: &[Set]) -> Result<String> {
    let mut doc: DocumentMut = raw.parse()?;
    for s in set {
        let (key, above) = s.path.split_last().context("no setting")?;
        if s.path.iter().any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))) {
            bail!("\"{}\" cannot be a name: use letters, digits, _ and -", s.path.join("."));
        }
        put(doc.as_table_mut(), above, key, &s.value).with_context(|| s.path.join("."))?;
    }
    Ok(doc.to_string())
}

fn put(t: &mut dyn TableLike, above: &[String], key: &str, value: &Value) -> Result<()> {
    if let Some((first, rest)) = above.split_first() {
        if !t.contains_key(first) {
            if value.is_null() {
                return Ok(());
            }
            let mut new = Table::new();
            // [dev] itself is only written when it has something of its own.
            new.set_implicit(true);
            t.insert(first, Item::Table(new));
        }
        let below = t.get_mut(first).and_then(|i| i.as_table_like_mut()).with_context(|| format!("{first} is not a table"))?;
        put(below, rest, key, value)?;
        if value.is_null() && below.is_empty() {
            t.remove(first);
        }
        return Ok(());
    }
    if value.is_null() {
        t.remove(key);
        return Ok(());
    }
    let mut new = value_of(value).context("cannot be written")?;
    match t.get_mut(key).and_then(|i| i.as_value_mut()) {
        Some(old) => {
            *new.decor_mut() = old.decor().clone();
            *old = new;
        }
        None => drop(t.insert(key, toml_edit::value(new))),
    }
    Ok(())
}

fn value_of(v: &Value) -> Option<toml_edit::Value> {
    Some(match v {
        Value::String(s) => s.as_str().into(),
        Value::Bool(b) => (*b).into(),
        Value::Number(n) => n.as_i64()?.into(),
        Value::Array(a) => a.iter().map(|x| x.as_str()).collect::<Option<Array>>()?.into(),
        Value::Object(o) => {
            let mut t = InlineTable::new();
            for (k, v) in o {
                t.insert(k, v.as_str()?.into());
            }
            t.into()
        }
        Value::Null => return None,
    })
}

/// Sign in, look, and leave again. Nothing is written there.
pub async fn try_connection(project: &Project, name: &str) -> Result<Value> {
    let (root, env) = (&project.root, &project.settings.env);
    let work = async {
        if let Some(c) = load_connections(root, env)?.get(name) {
            connectors::db::Database::connect(c, &project.defaults.timezone).await?;
        } else if let Some(s) = load_file_servers(root, env)?.get(name) {
            connectors::remote::Remote::connect(s).await?.reach().await?;
        } else if let Some(s) = load_kafka_servers(root, env)?.remove(name) {
            tokio::task::spawn_blocking(move || connectors::kafka::reach(&s)).await??;
        } else {
            bail!("'{name}' is not set up for the environment '{env}'");
        }
        Ok(())
    };
    match tokio::time::timeout(Duration::from_secs(20), work).await {
        Ok(done) => done?,
        Err(_) => bail!("no answer within 20 seconds"),
    }
    Ok(json!({ "ok": true }))
}

/// Tables to offer; the name of another can still be typed.
const TABLES: usize = 5000;

/// The databases that are set up for this environment.
pub fn databases(project: &Project) -> Result<Value> {
    let all: BTreeSet<String> = load_connections(&project.root, &project.settings.env)?.into_keys().collect();
    Ok(json!({ "databases": all }))
}

/// Only what the catalog of the database says; nothing of a row.
async fn ask<T>(project: &Project, name: &str, work: impl AsyncFnOnce(&mut connectors::db::Database) -> Result<T>) -> Result<T> {
    let env = &project.settings.env;
    let all = load_connections(&project.root, env)?;
    let c = all.get(name).with_context(|| format!("'{name}' is not a database that is set up for the environment '{env}'"))?;
    let asked = async { work(&mut connectors::db::Database::connect(c, &project.defaults.timezone).await?).await };
    match tokio::time::timeout(Duration::from_secs(20), asked).await {
        Ok(done) => done,
        Err(_) => bail!("no answer within 20 seconds"),
    }
}

pub async fn tables(project: &Project, name: &str) -> Result<Value> {
    let (tables, more) = ask(project, name, async |db| db.tables(TABLES).await).await?;
    let tables: Vec<Value> = tables.iter().map(|t| json!({ "name": t.name, "view": t.is_view })).collect();
    Ok(json!({ "tables": tables, "more": more }))
}

/// `untyped`: columns whose type a pipeline has no name for. They are read all the same.
pub async fn table_columns(project: &Project, name: &str, table: &str) -> Result<Value> {
    if table.trim().is_empty() || table.contains("${") {
        bail!("choose a table first");
    }
    let found = ask(project, name, async |db| engine::table_columns(db, table.trim()).await).await?;
    // `?` because a type alone says that there is always a value.
    let columns: Vec<Value> = found.iter().filter_map(|(n, t)| Some(json!([n, format!("{}?", t.as_ref()?)]))).collect();
    let untyped: Vec<&String> = found.iter().filter(|(_, t)| t.is_none()).map(|(n, _)| n).collect();
    Ok(json!({ "columns": columns, "untyped": untyped }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(path: &str, value: Value) -> Set {
        Set { path: path.split('.').map(String::from).collect(), value }
    }

    #[test]
    fn only_what_changed_is_written() {
        let raw = "# of the bank\n[dev.dwh]\ntype = \"postgres\"\nhost = \"localhost\" # here\ndatabase = \"dwh\"\nuser = \"etl\"\n";
        assert_eq!(with(raw, &[]).unwrap(), raw);
        assert_eq!(with(raw, &[set("dev.dwh.host", json!("db"))]).unwrap(), raw.replace("localhost", "db"));
        let new = with(raw, &[set("prod.extends", json!("dev")), set("prod.dwh.host", json!("p")), set("prod.dwh.port", json!(5433)), set("uat.dwh.tls", json!(false))]).unwrap();
        assert_eq!(new, format!("{raw}\n[prod]\nextends = \"dev\"\n\n[prod.dwh]\nhost = \"p\"\nport = 5433\n\n[uat.dwh]\ntls = false\n"));
        // The last setting of a connection takes its heading with it.
        let new = with(&new, &[set("prod.dwh.host", Value::Null), set("prod.dwh.port", Value::Null), set("uat.dwh.tls", Value::Null), set("sit.x.y", Value::Null)]).unwrap();
        assert_eq!(new, format!("{raw}\n[prod]\nextends = \"dev\"\n"));
        assert!(with(raw, &[set("dev.a b.host", json!("x"))]).is_err());
    }

    #[test]
    fn a_file_that_does_not_work_is_refused() {
        let root = Path::new("/nowhere");
        for (file, text) in [
            (PROJECT, "[defaults]\nretry = 1000\n"),
            (PROJECT, "[defaults]\ncalendar = \"x\"\n"),
            (PROJECT, "[defaults.prod]\nnullable = true\n"),
            (PROJECT, "[service]\naddress = \"0.0.0.0:7422\"\n"),
            (PROJECT, "[mail]\nserver = \"smtp.example.com\"\n"),
            (CONNECTIONS, "[dev.a]\ntype = \"postgres\"\nhost = \"x\"\n"),
            (CONNECTIONS, "[dev.a]\ntype = \"s3\"\nbucket = \"x\"\npassword = \"p\"\n"),
            (CONNECTIONS, "[dev.a]\ntype = \"ftp\"\n"),
            (CONNECTIONS, "[prod]\nextends = \"dev\"\n"),
        ] {
            assert!(check(root, file, text).is_err(), "{text}");
        }
        assert!(check(root, PROJECT, "[defaults]\nretry = 2\n[defaults.prod]\nretry = 5\n[dataset]\nkeep = \"90d\"\n").is_ok());
    }
}
