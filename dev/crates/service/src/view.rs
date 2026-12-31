//! What the page and `clearpipe service list` show.

use std::path::Path;

use anyhow::{bail, Result};
use serde::Serialize;
use serde_json::{json, Value};

use crate::arrive::Plan;
use crate::def::{self, From};
use crate::inbox;
use crate::live::{self, check, missing_keys};
use crate::settings::Settings;
use crate::store::{self, Counts, Place, Status};

#[derive(Debug, Clone, Serialize)]
pub struct Row {
    pub id: String,
    pub name: String,
    pub pipe: String,
    /// `api`, `file` or `kafka`.
    pub from: String,
    pub on: bool,
    /// `off`, `waiting` (on, but no program serves), `loading`, `ready`, `failed`,
    /// `part` and `lost` (see [`Status`]),
    /// or `stuck`: it reads messages and has stopped until something else works again.
    pub state: String,
    pub message: String,
    /// The design has changed since it was loaded, and it waits for somebody to choose the new
    /// one. Never in `dev`, where it takes the new design by itself.
    pub changed: bool,
    pub status: Option<Status>,
    /// How it is doing on each of its workers; empty when it runs here.
    pub places: Vec<Place>,
    /// The last 60 minutes.
    pub calls: u64,
    pub failed: u64,
    pub ms_middle: Option<u64>,
    pub ms_95: Option<u64>,
    /// Of the last 24 hours, for a service that takes files.
    pub loaded: u64,
    pub not_loaded: u64,
    pub to_load: u64,
    /// Messages that wait in Kafka.
    pub behind: Option<u64>,
}

const DAY_MS: i64 = 86_400_000;

pub fn list(root: &Path) -> Result<Vec<Row>> {
    let files = def::load_all(root);
    if files.is_empty() {
        return Ok(Vec::new());
    }
    let db = store::open(root)?;
    let on = store::enabled(&db)?;
    let statuses = store::statuses(&db)?;
    let serving = store::process(&db)?.is_some_and(|p| p.alive());
    let hour_ago = store::now() / 60_000 - 59;
    let waits = Settings::load(root).is_ok_and(|s| s.env != "dev");
    let mut out = Vec::new();
    for f in files {
        let status = statuses.get(&f.id).filter(|_| serving).cloned();
        let is_on = on.contains(&f.id);
        let (name, pipe, from, wrong) = match &f.parsed {
            Ok(s) => (s.name.clone(), s.pipe.clone(), s.from.name(), String::new()),
            Err(e) => (f.id.clone(), String::new(), "", e.clone()),
        };
        let found = store::reading(&db, &f.id)?.filter(|_| serving);
        let connecting = from == From::Kafka.name() && found.is_none();
        let reading = found.unwrap_or_default();
        let stuck = status.is_some() && !reading.problem.is_empty();
        let state = match (&status, is_on) {
            (_, false) => "off".to_string(),
            (Some(_), true) if stuck => "stuck".to_string(),
            (Some(s), true) if connecting && s.state == "ready" => "loading".to_string(),
            (Some(s), true) => s.state.clone(),
            (None, true) => "waiting".to_string(),
        };
        let message = match &status {
            _ if stuck => reading.problem.clone(),
            Some(s) if !s.message.is_empty() => s.message.clone(),
            _ => wrong,
        };
        let mut all = Counts::default();
        for (_, c) in store::minutes(&db, &f.id, hour_ago)? {
            all.merge(&c);
        }
        let loaded_at = status.as_ref().and_then(|s| s.loaded_at).filter(|_| waits && is_on && from != From::File.name());
        let changed = loaded_at.is_some_and(|t| live::design_changed_since(root, &f.id, t));
        let (loaded, not_loaded, to_load) = inbox::counts(&db, &f.id, store::now() - DAY_MS)?;
        let places = if serving { store::places(&db, &f.id)? } else { Vec::new() };
        out.push(Row {
            id: f.id,
            name,
            pipe,
            from: from.to_string(),
            on: is_on,
            state,
            message,
            changed,
            status,
            places,
            calls: all.calls(),
            failed: all.failed + all.busy,
            ms_middle: all.within(0.5),
            ms_95: all.within(0.95),
            loaded,
            not_loaded,
            to_load,
            behind: reading.behind,
        });
    }
    Ok(out)
}

/// The page: all services, and the address they are called at.
pub fn overview(root: &Path) -> Result<Value> {
    let services = list(root)?;
    let settings = Settings::load(root);
    // The page shows times in the zone of the project, as the schedule page does.
    let timezone = ir::ProjectDefaults::load_from_dir(root).map(|d| d.timezone).unwrap_or_default();
    let process = if services.is_empty() { None } else { store::process(&store::open(root)?)?.filter(|p| p.alive()) };
    Ok(json!({
        "services": services,
        "process": process,
        "timezone": timezone,
        "address": settings.as_ref().ok().map(|s| {
            format!("{}://{}", if s.tls.is_some() { "https" } else { "http" }, s.address)
        }),
        "problem": settings.err().map(|e| format!("{e:#}")),
    }))
}

pub fn detail(root: &Path, id: &str) -> Result<Value> {
    let Some(row) = list(root)?.into_iter().find(|r| r.id == id) else { bail!("the service “{id}” was not found") };
    let settings = Settings::load(root)?;
    let db = store::open(root)?;
    let from = store::now() / 60_000 - 59;
    let minutes: Vec<Value> = store::minutes(&db, id, from)?
        .into_iter()
        .map(|(m, c)| {
            json!({ "minute": m, "ok": c.ok, "refused": c.refused, "failed": c.failed, "busy": c.busy,
                    "ms_95": c.within(0.95), "ms_max": c.ms_max })
        })
        .collect();
    let service = def::load(root, id).ok();
    let files = match service.as_ref().filter(|s| s.from == From::File) {
        Some(s) => Some(json!({
            "places": Plan::load(root, s.clone(), &settings.env).map(|p| p.places()).unwrap_or_default(),
            "notify": s.notify,
            "loads": inbox::recent(&db, id, 200)?,
            "waiting": inbox::waiting(&db, id)?,
            "strange": inbox::strange(&db, id, false)?,
        })),
        None => None,
    };
    let avro = store::reading(&db, id)?.unwrap_or_default().avro;
    let topics = service.as_ref().and_then(|s| s.topics.as_ref()).map(|t| {
        let send: Vec<Value> = t.send.iter().map(|s| json!({ "output": s.output, "topic": s.topic, "key": s.key, "avro": avro.contains(&s.topic) })).collect();
        json!({ "read": t.read, "bad": t.bad(), "group": t.group, "send": send, "avro": avro.contains(&t.read) })
    });
    let interface = service.as_ref().filter(|s| s.from != From::File).and_then(|s| crate::live::interface(root, s).ok());
    Ok(json!({
        "service": row,
        "callers": service.as_ref().map(|s| &s.callers),
        "timeout": service.as_ref().filter(|s| s.from != From::File).map(|s| s.timeout.as_secs()),
        "issues": check(root, id, &settings.env),
        "keys": service.as_ref().and_then(missing_keys),
        "interface": interface,
        "map": service.as_ref().map(|s| &s.map),
        "files": files,
        "topics": topics,
        "from": from,
        "minutes": minutes,
        "problems": store::problems(&db, id, 50)?,
    }))
}

/// Switch a service on or off. One that cannot work is not switched on. `keys_are_here` says that
/// this program has the same environment as the one that serves.
/// Neither on, nor loading a file.
pub fn at_rest(root: &Path, id: &str) -> Result<bool> {
    let c = store::open(root)?;
    Ok(!store::enabled(&c)?.iter().any(|s| s == id) && crate::inbox::in_state(&c, id, "running")?.is_empty())
}

/// Keep what is known about a service whose file has another name now: above all which files it has
/// loaded already.
pub fn rename(root: &Path, from: &str, to: &str) -> Result<()> {
    let mut c = store::open(root)?;
    let t = c.transaction()?;
    let used: i64 = t.query_row("SELECT (SELECT count(*) FROM loads WHERE service = ?1) + (SELECT count(*) FROM files WHERE service = ?1)", [to], |r| r.get(0))?;
    if used > 0 {
        bail!("there are files of an earlier service called \"{to}\"; choose another name");
    }
    for (table, column) in [
        ("services", "id"), ("status", "id"), ("reading", "id"), ("places", "id"), ("minutes", "service"), ("problems", "service"),
        ("watching", "service"), ("files", "service"), ("loads", "service"), ("waiting", "service"),
    ] {
        t.execute(&format!("DELETE FROM {table} WHERE {column} = ?1"), [to])?;
        t.execute(&format!("UPDATE {table} SET {column} = ?2 WHERE {column} = ?1"), [from, to])?;
    }
    t.commit()?;
    Ok(())
}

/// Have a service that is on use the design as it is now. Outside `dev` this is the only way it
/// takes a new one while it works.
pub fn use_new(root: &Path, id: &str) -> Result<()> {
    let s = Settings::load(root)?;
    let db = store::open(root)?;
    if !store::enabled(&db)?.iter().any(|s| s == id) {
        bail!("the service “{id}” is not on");
    }
    let wrong = check(root, id, &s.env);
    if !wrong.is_empty() {
        bail!("{}", wrong.join("\n"));
    }
    if def::load(root, id)?.from == From::File {
        bail!("“{id}” waits for files; each file is loaded with the design of that moment");
    }
    store::renew(&db, id)
}

pub fn switch(root: &Path, id: &str, on: bool, keys_are_here: bool) -> Result<()> {
    if on {
        let s = Settings::load(root)?;
        let wrong = check(root, id, &s.env);
        if !wrong.is_empty() {
            bail!("{}", wrong.join("\n"));
        }
        if let Some(k) = missing_keys(&def::load(root, id)?).filter(|_| keys_are_here) {
            bail!("{k}");
        }
    } else if !def::load_all(root).iter().any(|s| s.id == id) && !store::enabled(&store::open(root)?)?.iter().any(|s| s == id) {
        bail!("the service “{id}” was not found");
    }
    store::enable(&store::open(root)?, id, on)
}
