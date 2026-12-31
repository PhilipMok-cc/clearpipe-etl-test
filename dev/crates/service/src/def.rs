//! `services/<id>.svc.md`: what a service runs, and what sets it off.
//!
//! ```toml
//! id = "credit_score"
//! pipe = "pipelines/credit_rules.pipe.md"
//! from = "api"
//! callers = ["BRANCH_KEY"]
//! ```
//!
//! ```toml
//! id = "receive_txn"
//! pipe = "pipelines/load_txn.pipe.md"
//! from = "file"
//! input = ["src_txn"]
//! notify = ["ops@bank.com"]
//! ```
//!
//! ```toml
//! id = "txn_check"
//! pipe = "pipelines/txn_rules.pipe.md"
//! from = "kafka"
//! read = "txn.in"
//!
//! [send]
//! ok = "txn.checked"
//! ```

use std::fs;
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use scheduler::alert::is_target;
use scheduler::def::{is_id, parse_span};
use toml_edit::{DocumentMut, Item, Value};

use crate::mapping::{self, Maps};
use crate::reserve::Window;

const COMMON: [&str; 7] = ["id", "pipe", "from", "timeout", "calendar", "alert", "params"];

/// What sets a service off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum From {
    Api,
    /// Files that arrive in a folder.
    File,
    /// Messages of a Kafka topic.
    Kafka,
}

impl From {
    /// The settings that only this kind has.
    fn settings(self) -> &'static [&'static str] {
        match self {
            Self::Api => &["callers", "refresh", "max_running", "worker", "reserve", "map"],
            Self::File => &["input", "folder", "formats", "notify", "max_running"],
            Self::Kafka => &["connection", "read", "send", "batch", "wait", "group", "start", "refresh", "worker", "reserve", "map"],
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::File => "file",
            Self::Kafka => "kafka",
        }
    }
}

/// What a service reads from Kafka and writes there.
#[derive(Debug, Clone, PartialEq)]
pub struct Topics {
    /// A name in `connections.toml`; `None` when there is only one for Kafka.
    pub connection: Option<String>,
    pub read: String,
    pub send: Vec<Send>,
    /// Messages that are computed together, and how long to wait for them.
    pub batch: usize,
    pub wait: Duration,
    /// The name under which Kafka remembers how far this service has read.
    pub group: String,
    /// Also take messages that were there before the service was first switched on.
    pub from_beginning: bool,
}

/// Each row of an output becomes a message.
#[derive(Debug, Clone, PartialEq)]
pub struct Send {
    pub output: String,
    pub topic: String,
    /// The column that becomes the key of the message.
    pub key: Option<String>,
}

impl Topics {
    /// Where messages go that cannot be used.
    pub fn bad(&self) -> String {
        format!("{}.bad", self.read)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Service {
    pub from: From,
    pub id: String,
    /// The title of the file.
    pub name: String,
    /// A path from the project's directory. For calls it is a file with `[input.…]` tables, for
    /// files an ordinary pipeline.
    pub pipe: String,
    /// Names of environment variables; each holds the key of one caller.
    pub callers: Vec<String>,
    /// The machines that run it, by the names of their workers; empty for the master's machine.
    pub worker: Vec<String>,
    /// When jobs on the same machine have to give way to it.
    pub reserve: Option<Window>,
    pub timeout: Duration,
    /// The `source.file` nodes whose files are awaited. Files of the same day belong together.
    pub input: Vec<String>,
    /// Where files of many formats arrive, and the folder of their format files.
    pub folder: Option<String>,
    pub formats: Option<String>,
    /// Who hears about files that were loaded.
    pub notify: Vec<String>,
    pub topics: Option<Topics>,
    /// How often reference tables of databases and servers are read again. Files are read again
    /// when they change.
    pub refresh: Duration,
    /// Calls or loads that are computed at the same time; `None` decides by the CPU cores.
    pub max_running: Option<usize>,
    /// The holiday table that gives `biz_date`.
    pub calendar: Option<String>,
    /// Those of the project when the service names nobody itself.
    pub alert: Vec<String>,
    own_alert: bool,
    pub params: Vec<(String, String)>,
    /// Where the inputs are in the JSON that comes in, when the names are not the same.
    pub map: Maps,
}

/// A service file as found on disk. A broken one still shows up, with its error.
#[derive(Debug, Clone)]
pub struct Loaded {
    pub id: String,
    pub parsed: Result<Service, String>,
}

pub fn parse(raw: &str) -> Result<Service> {
    let raw = raw.replace('\r', "");
    let mut toml: Option<String> = None;
    let mut name = String::new();
    let mut lines = raw.lines();
    while let Some(line) = lines.next() {
        if let Some(kind) = line.strip_prefix("~~~~toml") {
            if kind.trim() != "service" {
                bail!("unknown block “{}”; a service file has only one ~~~~toml service block", kind.trim());
            }
            if toml.is_some() {
                bail!("a service file has only one ~~~~toml service block; put another service in another file");
            }
            let mut text = String::new();
            loop {
                match lines.next() {
                    Some(l) if l.starts_with("~~~~") => break,
                    Some(l) => text = text + l + "\n",
                    None => bail!("the ~~~~toml service block does not end with ~~~~"),
                }
            }
            toml = Some(text);
        } else if let (true, Some(title)) = (name.is_empty(), line.strip_prefix("# ")) {
            name = title.trim().to_string();
        }
    }
    let doc: DocumentMut = toml.context("the service settings (~~~~toml service) were not found")?.parse().context("Service settings")?;
    let mut s = read(&doc)?;
    s.name = if name.is_empty() { s.id.clone() } else { name };
    Ok(s)
}

fn read(doc: &DocumentMut) -> Result<Service> {
    let text = |k: &str| -> Result<Option<String>> {
        match doc.get(k) {
            None => Ok(None),
            Some(v) => match v.as_str().map(str::trim) {
                Some(t) if !t.is_empty() => Ok(Some(t.to_string())),
                _ => bail!("{k} must be text in quotes"),
            },
        }
    };
    let need = |k: &str| text(k)?.with_context(|| format!("{k} is missing"));
    let list = |k: &str| -> Result<Vec<String>> {
        let Some(v) = doc.get(k) else { return Ok(Vec::new()) };
        let items = v.as_array().with_context(|| format!("write {k} as [\"…\"]"))?;
        items.iter().map(|x| x.as_str().map(String::from).with_context(|| format!("everything in {k} must be text in quotes"))).collect()
    };
    let span = |k: &str, default: u64| -> Result<Duration> {
        let Some(t) = text(k)? else { return Ok(Duration::from_secs(default)) };
        let s = parse_span(&t).with_context(|| format!("cannot read {k} = \"{t}\"; write \"2s\", \"10m\" or \"1h\""))?;
        Ok(Duration::from_secs(s.unsigned_abs()))
    };

    let id = need("id")?;
    if !is_id(&id) {
        bail!("the service id “{id}” can only have letters, digits and _, and begins with a letter");
    }
    let from = match need("from")?.as_str() {
        "api" => From::Api,
        "file" => From::File,
        "kafka" => From::Kafka,
        other => bail!("from = \"{other}\" is wrong; it can be \"api\", \"file\" or \"kafka\""),
    };
    if let Some((k, _)) = doc.iter().find(|(k, _)| !COMMON.contains(k) && !from.settings().contains(k)) {
        bail!("unknown setting “{k}”; it can be {}", COMMON.iter().chain(from.settings()).copied().collect::<Vec<_>>().join(", "));
    }
    let pipe = need("pipe")?;
    let up = pipe.split(['/', '\\']).any(|s| s == "..");
    if up || Path::new(&pipe).is_absolute() || !pipe.ends_with(".pipe.md") {
        bail!("pipe must be a .pipe.md file from the project folder, e.g. \"pipelines/credit_rules.pipe.md\"");
    }
    let callers = list("callers")?;
    if from == From::Api && callers.is_empty() {
        bail!("callers is missing: the name of an environment variable for each system that calls, e.g. callers = [\"BRANCH_KEY\"]; the key goes in that variable");
    }
    for (i, c) in callers.iter().enumerate() {
        if !is_id(c) {
            bail!("“{c}” in callers must be the name of an environment variable: only letters, digits and _. Never write the key itself in the file");
        }
        if callers[..i].contains(c) {
            bail!("callers has “{c}” twice");
        }
    }
    let worker = match doc.get("worker").map(|v| v.as_str()) {
        Some(Some(one)) => vec![one.to_string()],
        _ => list("worker")?,
    };
    if let Some((i, w)) = worker.iter().enumerate().find(|(i, w)| w.trim().is_empty() || worker[..*i].contains(w)) {
        bail!("name {} in worker, “{w}”, is empty or there twice", i + 1);
    }
    let (alert, notify) = (list("alert")?, list("notify")?);
    for (k, targets) in [("alert", &alert), ("notify", &notify)] {
        if let Some(t) = targets.iter().find(|t| !is_target(t)) {
            bail!("“{t}” in {k} is neither a mail address nor the name of a channel");
        }
    }
    let (input, folder, formats) = (list("input")?, text("folder")?, text("formats")?);
    if from == From::File {
        match (input.is_empty(), &folder, &formats) {
            (false, None, None) | (true, Some(_), Some(_)) => {}
            (true, None, None) => bail!(
                "input is missing: the source.file nodes whose files it waits for, e.g. input = [\"src_txn\"]; for many kinds of files, use folder and formats instead"
            ),
            (false, ..) => bail!("input cannot go with folder and formats"),
            (true, ..) => bail!("folder (where files arrive) and formats (the folder of format files) go together"),
        }
    }
    let topics = if from == From::Kafka { Some(read_topics(doc, &id, text("connection")?, need("read")?, text("group")?)?) } else { None };
    let max_running = match doc.get("max_running") {
        None => None,
        Some(v) => {
            let n = v.as_integer().and_then(|n| usize::try_from(n).ok()).filter(|n| (1..=1000).contains(n));
            Some(n.context("max_running must be a number from 1 to 1000")?)
        }
    };
    let mut params = Vec::new();
    if let Some(p) = doc.get("params") {
        let t = p.as_table_like().context("params must be a [params] section")?;
        for (k, v) in t.iter() {
            let v = match v {
                Item::Value(Value::String(s)) => s.value().clone(),
                Item::Value(v @ (Value::Integer(_) | Value::Boolean(_) | Value::Float(_))) => v.to_string().trim().to_string(),
                _ => bail!("{k} in [params] must be one value"),
            };
            params.push((k.to_string(), v));
        }
    }
    Ok(Service {
        from,
        name: String::new(),
        pipe,
        input,
        folder,
        formats: formats.map(|f| f.trim_end_matches('/').to_string()),
        notify,
        topics,
        callers,
        worker,
        reserve: text("reserve")?.as_deref().map(Window::parse).transpose()?,
        // A load takes as long as it takes.
        timeout: match (from, doc.get("timeout")) {
            (From::File, None) => Duration::MAX,
            (From::Kafka, None) => Duration::from_secs(60),
            _ => span("timeout", 5)?,
        },
        refresh: span("refresh", 600)?,
        max_running,
        calendar: text("calendar")?,
        alert,
        own_alert: doc.contains_key("alert"),
        params,
        map: mapping::read(doc)?,
        id,
    })
}

fn read_topics(doc: &DocumentMut, id: &str, connection: Option<String>, read: String, group: Option<String>) -> Result<Topics> {
    let topic = |k: &str, t: &str| -> Result<String> {
        let t = t.trim();
        let plain = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
        if t.is_empty() || t.len() > 245 || !t.chars().all(plain) {
            bail!("“{t}” in {k} is not the name of a topic: only letters, digits, dots, _ and -");
        }
        Ok(t.to_string())
    };
    let read = topic("read", &read)?;
    let mut send = Vec::new();
    if let Some(v) = doc.get("send") {
        let t = v.as_table_like().context("send must be a [send] section, with <output> = \"<topic>\" on each line")?;
        for (output, v) in t.iter() {
            let (name, key) = match (v.as_str(), v.as_table_like()) {
                (Some(name), _) => (name, None),
                (_, Some(t)) if t.iter().all(|(k, v)| ["topic", "key"].contains(&k) && v.is_str()) && t.contains_key("topic") => {
                    let one = |k: &str| t.get(k).and_then(Item::as_str);
                    (one("topic").unwrap_or_default(), one("key").map(String::from))
                }
                _ => bail!("write {output} in [send] as \"<topic>\", or {{ topic = \"<topic>\", key = \"<column>\" }}"),
            };
            send.push(Send { output: output.to_string(), topic: topic("[send]", name)?, key });
        }
    }
    if let Some(s) = send.iter().find(|s| s.topic == read) {
        bail!("{} in [send] writes to “{read}”, the topic it reads, and would never end", s.output);
    }
    let batch = match doc.get("batch") {
        None => 1000,
        Some(v) => v.as_integer().and_then(|n| usize::try_from(n).ok()).filter(|n| (1..=100_000).contains(n)).context("batch must be a number from 1 to 100000")?,
    };
    let wait = match doc.get("wait") {
        None => Duration::from_millis(200),
        Some(v) => v.as_str().and_then(short_span).context("write wait as \"200ms\", \"0.5s\" or \"2s\", at most 60 seconds")?,
    };
    let from_beginning = match doc.get("start").map(|v| v.as_str()) {
        None => false,
        Some(Some("beginning")) => true,
        Some(_) => bail!("start can only be \"beginning\", which also handles messages from before it was first turned on; without it, it begins when turned on"),
    };
    let group = group.unwrap_or_else(|| format!("clearpipe-{id}"));
    Ok(Topics { connection, read, send, batch, wait, group, from_beginning })
}

fn short_span(t: &str) -> Option<Duration> {
    let t = t.trim();
    let seconds = match t.strip_suffix("ms") {
        Some(n) => n.trim().parse::<f64>().ok()? / 1000.0,
        None => t.strip_suffix('s')?.trim().parse::<f64>().ok()?,
    };
    (0.0..=60.0).contains(&seconds).then(|| Duration::from_secs_f64(seconds))
}

pub fn load(root: &Path, id: &str) -> Result<Service> {
    if !is_id(id) {
        bail!("the service id “{id}” can only have letters, digits and _");
    }
    let raw = fs::read_to_string(root.join("services").join(format!("{id}.svc.md")))
        .with_context(|| format!("the service services/{id}.svc.md was not found"))?;
    let mut s = parse(&raw).with_context(|| format!("services/{id}.svc.md"))?;
    if s.id != id {
        bail!("The file is {id}.svc.md but the id in it is “{}”", s.id);
    }
    if !s.own_alert {
        let env = ir::defaults::environment(root).map_err(|e| anyhow::anyhow!(e))?;
        s.alert = scheduler::project::defaults(root)?.care(&env).0.alert.unwrap_or_default();
    }
    Ok(s)
}

pub fn load_all(root: &Path) -> Vec<Loaded> {
    let Ok(dir) = fs::read_dir(root.join("services")) else { return Vec::new() };
    let mut ids: Vec<String> = dir
        .flatten()
        .filter_map(|e| e.file_name().to_string_lossy().strip_suffix(".svc.md").map(String::from))
        .collect();
    ids.sort();
    ids.into_iter().map(|id| Loaded { parsed: load(root, &id).map_err(|e| format!("{e:#}")), id }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: &str = "# 信用評分\n\n說明。\n\n~~~~toml service\nid = \"score\"\npipe = \"pipelines/rules.pipe.md\"\nfrom = \"api\"\ncallers = [\"A_KEY\", \"B_KEY\"]\ntimeout = \"2s\"\n\n[params]\nlimit = 5\n~~~~\n";

    #[test]
    fn without_people_to_tell_those_of_the_project_are_told() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("services")).unwrap();
        let file = d.path().join("services/score.svc.md");
        std::fs::write(d.path().join("clearpipe.toml"), "[scheduler]\nenv = \"prod\"\n[defaults]\nalert = [\"team\"]\n[defaults.prod]\nalert = [\"ops\"]\n").unwrap();
        std::fs::write(&file, GOOD).unwrap();
        assert_eq!(load(d.path(), "score").unwrap().alert, ["ops"]);
        std::fs::write(&file, GOOD.replace("timeout =", "alert = []\ntimeout =")).unwrap();
        assert!(load(d.path(), "score").unwrap().alert.is_empty());
    }

    #[test]
    fn reads_a_file() {
        let s = parse(GOOD).unwrap();
        assert_eq!((s.id.as_str(), s.name.as_str(), s.callers.len()), ("score", "信用評分", 2));
        assert_eq!((s.timeout, s.refresh), (Duration::from_secs(2), Duration::from_secs(600)));
        assert_eq!(s.params, [("limit".to_string(), "5".to_string())]);
    }

    #[test]
    fn reads_a_file_service() {
        let text = |body: &str| format!("# 收檔\n\n~~~~toml service\nid = \"r\"\npipe = \"pipelines/l.pipe.md\"\nfrom = \"file\"\n{body}\n~~~~\n");
        let s = parse(&text("input = [\"src_a\", \"src_b\"]\nnotify = [\"ops@bank.com\"]")).unwrap();
        assert_eq!((s.from, s.input.len(), s.notify.len(), s.timeout), (From::File, 2, 1, Duration::MAX));
        let s = parse(&text("folder = \"in\"\nformats = \"formats/master/\"")).unwrap();
        assert_eq!(s.formats.as_deref(), Some("formats/master"));
        let e = |body: &str| format!("{:#}", parse(&text(body)).unwrap_err());
        assert!(e("").contains("input is missing"));
        assert!(e("formats = \"f\"").contains("go together"));
        assert!(e("input = [\"a\"]\nformats = \"f\"").contains("cannot go with"));
        assert!(e("input = [\"a\"]\ncallers = [\"K\"]").contains("unknown setting “callers”"));
        assert!(e("input = [\"a\"]\nnotify = [\"a b\"]").contains("“a b” in notify"));
    }

    #[test]
    fn reads_a_kafka_service() {
        let text = |body: &str| format!("# 交易\n\n~~~~toml service\nid = \"t\"\npipe = \"pipelines/l.pipe.md\"\nfrom = \"kafka\"\n{body}\n~~~~\n");
        let s = parse(&text("read = \"txn.in\"\nwait = \"0.5s\"\n[send]\nok = \"txn.ok\"\nhit = { topic = \"txn.hit\", key = \"txn_id\" }")).unwrap();
        let t = s.topics.unwrap();
        assert_eq!((t.bad().as_str(), t.group.as_str(), t.batch, t.wait), ("txn.in.bad", "clearpipe-t", 1000, Duration::from_millis(500)));
        assert_eq!((t.send[0].key.as_deref(), t.send[1].key.as_deref(), t.send[1].topic.as_str()), (None, Some("txn_id"), "txn.hit"));
        let e = |body: &str| format!("{:#}", parse(&text(body)).unwrap_err());
        assert!(e("").contains("read is missing"));
        assert!(e("read = \"a b\"").contains("is not the name of a topic"));
        assert!(e("read = \"a\"\n[send]\nok = \"a\"").contains("would never end"));
        assert!(e("read = \"a\"\n[send]\nok = 1").contains("key ="));
        assert!(e("read = \"a\"\nwait = \"2m\"").contains("60 seconds"));
        assert!(e("read = \"a\"\nmax_running = 2").contains("unknown setting"));
    }

    #[test]
    fn names_what_is_wrong() {
        let e = |from: &str, to: &str| {
            assert!(GOOD.contains(from), "{from}");
            format!("{:#}", parse(&GOOD.replace(from, to)).unwrap_err())
        };
        assert!(e("timeout", "time_out").contains("unknown setting “time_out”"));
        assert!(e("\"2s\"", "\"2\"").contains("\"10m\""));
        assert!(e("\"api\"", "\"mq\"").contains("\"kafka\""));
        assert!(e("callers = [\"A_KEY\", \"B_KEY\"]\n", "").contains("environment variable"));
        assert!(e("\"A_KEY\"", "\"s3cret-key\"").contains("Never write the key itself"));
        assert!(e("\"B_KEY\"", "\"A_KEY\"").contains("twice"));
        assert!(e("pipelines/", "../").contains("from the project folder"));
        assert!(e("\n~~~~\n", "\n").contains("does not end with ~~~~"));
        assert!(e("~~~~toml service", "~~~~toml job").contains("unknown block “job”"));
    }
}
