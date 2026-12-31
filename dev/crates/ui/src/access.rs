//! What each role may do. Every address of the API stands in one list here; one that does not is
//! refused, so that a new address cannot be forgotten. The pages hide what a role cannot do, but
//! only this decides.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use accounts::{Account, Role};
use anyhow::{bail, Result};
use engine::Personal;
use ir::{analyze_pii_lineage, compile_pipeline, PipelineIR, ProjectDefaults, StageKind};
use scheduler::runner::Class;
use serde_json::{json, Value};

use crate::signin::Answer;

/// Who may call this address. `Some(None)`: everybody who is signed in. `None`: it is not in the list.
pub fn needs(method: &str, path: &str, body: &[u8]) -> Option<Option<Role>> {
    use Role::*;
    if method == "GET" && !path.starts_with("/api/") {
        // The pages themselves hold nothing of the project.
        return Some(None);
    }
    let role = match (method, path) {
        // How the work goes. For somebody who may not see data, `conceal` goes over the answer.
        ("GET", "/api/me" | "/api/alive" | "/api/objects" | "/api/schedules" | "/api/schedules/month" | "/api/schedule" | "/api/services" | "/api/service" | "/api/sent") => return Some(None),
        ("POST", "/api/password") => return Some(None),

        ("GET", "/api/databases") => Builder,
        ("GET", "/api/pipelines" | "/api/pipeline" | "/api/source" | "/api/config" | "/api/params" | "/api/calendar" | "/api/format" | "/api/dictionary" | "/api/checks" | "/api/compares" | "/api/compare" | "/api/compare/rows" | "/api/compare/running" | "/api/datasets" | "/api/service/reply" | "/api/schedule/outputs") => Viewer,
        ("GET", "/api/history" | "/api/history/gone" | "/api/history/at" | "/api/history/show" | "/api/release") => Viewer,
        ("GET", "/api/output/download" | "/api/data/download") => Viewer,
        ("POST", "/api/output/preview" | "/api/pipeline/peek" | "/api/pipeline/overview" | "/api/pipeline/columns" | "/api/pipeline/dates") => Viewer,
        ("POST", "/api/data/ask" | "/api/data/rows" | "/api/data/stop" | "/api/data/close") => Viewer,
        // The words of the headings come with it.
        ("POST", "/api/compare/excel") => Viewer,
        // Only the list; the others work on a test.
        ("POST", "/api/pipeline/tests") if ["start", "result", "change"].iter().all(|k| read(body)[k].is_null()) => Viewer,

        ("POST", "/api/service/switch" | "/api/service/use" | "/api/service/load" | "/api/sent/arrived" | "/api/sent/again" | "/api/compare/run" | "/api/compare/stop" | "/api/compare/explain" | "/api/compare/unexplain") => Operator,
        ("POST", p) if p.strip_prefix("/api/schedule/").is_some_and(|c| ["start", "backfill", "pause", "stop", "resume", "skip", "release", "accept", "notify", "enable", "test_alert"].contains(&c)) => Operator,

        // A connection says where data goes and which password is used.
        ("POST", "/api/rename" | "/api/delete") if read(body)["kind"] == "connection" => Admin,
        ("POST", "/api/new" | "/api/source" | "/api/rename" | "/api/copy" | "/api/delete" | "/api/params" | "/api/calendar" | "/api/connection/try" | "/api/connection/tables" | "/api/connection/columns" | "/api/connection/overview") => Builder,
        ("POST", "/api/file" | "/api/file/look" | "/api/file/overview" | "/api/file/columns" | "/api/service/map" | "/api/service/try" | "/api/service/try-reply") => Builder,
        ("POST", "/api/compare/save" | "/api/compare/delete" | "/api/compare/suggest") => Builder,
        ("POST", "/api/schedule/save" | "/api/schedule/create" | "/api/schedule/layout") => Builder,
        ("POST", "/api/pipeline/save" | "/api/pipeline/layout" | "/api/pipeline/auto-layout" | "/api/pipeline/patch-node" | "/api/pipeline/patch-settings" | "/api/pipeline/outputs") => Builder,
        ("POST", "/api/pipeline/patch-mapping" | "/api/pipeline/patch-fsm" | "/api/pipeline/connect" | "/api/pipeline/add-node" | "/api/pipeline/delete-node") => Builder,
        ("POST", "/api/pipeline/add-checks" | "/api/pipeline/rename-node" | "/api/pipeline/disconnect" | "/api/pipeline/tests" | "/api/pipeline/test" | "/api/pipeline/run") => Builder,
        // Putting back connections.toml or clearpipe.toml needs more: see `history::restore`.
        ("POST", "/api/history/restore" | "/api/baseline") | ("GET", "/api/baseline/package") => Builder,

        ("POST", "/api/config" | "/api/connection/password" | "/api/package/install" | "/api/package/use" | "/api/accounts" | "/api/quit") | ("GET", "/api/accounts" | "/api/records") => Admin,
        _ => return None,
    };
    Some(Some(role))
}

/// The answer to somebody who may not do this.
pub fn refusal(me: &Account, method: &str, path: &str, body: &[u8]) -> Option<Answer> {
    let role = match needs(method, path, body) {
        Some(None) => return None,
        Some(Some(role)) if me.may(role) => return None,
        Some(Some(role)) => role.name(),
        None => "none",
    };
    let why = if role == "none" { "nobody may do this".to_string() } else { format!("your account may not do this; it needs the role {role}") };
    Some(Answer { status: "403 Forbidden", headers: String::new(), body: json!({ "error": why }).to_string().into_bytes() })
}

/// What the pages have to know about whoever is signed in.
/// `quit`: ClearPipe was started from the desktop, where a page is the only way to stop it.
pub fn rights(me: Option<&Account>, quit: bool) -> Value {
    let Some(me) = me else { return json!({ "name": null, "quit": quit, "version": *crate::VERSION }) };
    json!({ "name": me.name, "version": *crate::VERSION, "quit": quit && me.may(Role::Admin), "look": me.may(Role::Viewer), "operate": me.may(Role::Operator), "build": me.may(Role::Builder), "admin": me.may(Role::Admin), "personal": me.sees_personal() })
}

/// Whether [`conceal`] has something to do with this answer.
pub fn is_about_work(path: &str) -> bool {
    ["/api/schedule", "/api/service", "/api/sent"].iter().any(|p| path.starts_with(p))
}

/// What somebody may see of the data.
#[derive(Clone, Copy)]
pub struct Sight {
    pub personal: Personal,
    /// May look, but not change anything.
    only_looks: bool,
}

impl Sight {
    /// Without accounts it is as it always was: personal data is hidden from everybody.
    pub fn of(me: Option<&Account>) -> Self {
        let personal = match me {
            None => Personal::Hidden,
            Some(a) if a.sees_personal() => Personal::Plain,
            Some(_) => Personal::Shape,
        };
        Self { personal, only_looks: me.is_some_and(|a| !a.may(Role::Builder)) }
    }

    /// A message can hold a value of any column.
    pub fn sees_messages(self) -> bool {
        self.personal != Personal::Shape
    }

    /// The result of reading data, whose error may hold a value.
    pub fn words<T>(self, done: Result<T>) -> Result<T> {
        done.map_err(|e| if self.sees_messages() { e } else { anyhow::anyhow!("{}", hidden(&format!("{e:#}"))) })
    }

    pub fn may_peek(self, ir: &PipelineIR, params: &HashMap<String, String>) -> Result<()> {
        if !self.only_looks {
            return Ok(());
        }
        if !only_reads(ir) {
            bail!("this pipeline runs SQL of its own in a database, so looking at its nodes needs the role builder");
        }
        self.may_set(params)
    }

    /// A parameter can be part of the path of a file that is read.
    pub fn may_set(self, params: &HashMap<String, String>) -> Result<()> {
        if let Some((name, _)) = params.iter().find(|(_, v)| self.only_looks && !stays_in_place(v)) {
            bail!("the parameter '{name}' may not lead to another folder here");
        }
        Ok(())
    }

    /// The columns of an output file that have to be covered.
    pub fn hidden_in(self, root: &Path, defaults: &ProjectDefaults, file: &Path) -> Result<HashSet<String>> {
        if self.personal != Personal::Shape {
            return Ok(HashSet::new());
        }
        match personal_columns(root, defaults, file) {
            Some(columns) => Ok(columns),
            None => bail!("no pipeline says what is in this file, and it could hold personal data; seeing that needs a right of its own"),
        }
    }

    /// A file is given as it is or not at all.
    pub fn may_download(self, root: &Path, defaults: &ProjectDefaults, path: &str) -> Result<()> {
        if self.personal != Personal::Shape {
            return Ok(());
        }
        let file = crate::server::resolve_output_file(root, path)?;
        if !self.hidden_in(root, defaults, &file)?.is_empty() {
            bail!("this file holds personal data; downloading it needs a right of its own");
        }
        Ok(())
    }
}

/// The columns with personal data of a file that a pipeline writes; `None` when none writes it.
fn personal_columns(root: &Path, defaults: &ProjectDefaults, file: &Path) -> Option<HashSet<String>> {
    ir::dataset::remember(|| writers_personal_columns(root, defaults, file))
}

fn writers_personal_columns(root: &Path, defaults: &ProjectDefaults, file: &Path) -> Option<HashSet<String>> {
    let (root, file) = (ir::canonical(root).ok()?, ir::canonical(file).ok()?);
    let mut found: Option<HashSet<String>> = None;
    for f in std::fs::read_dir(root.join("pipelines")).ok()?.flatten() {
        if !f.file_name().to_string_lossy().ends_with(".pipe.md") {
            continue;
        }
        let Some(ir) = std::fs::read_to_string(f.path()).ok().and_then(|t| pipemd::parse_pipe_md(&t).ok()).and_then(|d| compile_pipeline(&d, defaults).ok()) else { continue };
        let mut pii = None;
        for s in ir.stages.values() {
            let (StageKind::SinkCsv { uri, .. } | StageKind::SinkFixed { uri, .. } | StageKind::SinkTree { uri, .. } | StageKind::SinkExcel { uri, .. } | StageKind::SinkParquet { uri, .. }) = &s.kind else { continue };
            if is_from(&root, uri, &file) {
                found.get_or_insert_default().extend(pii.get_or_insert_with(|| analyze_pii_lineage(&ir)).columns_for(&s.id));
            }
        }
    }
    found
}

/// Whether an address with parameters can have become this file.
fn is_from(root: &Path, uri: &str, file: &Path) -> bool {
    let mut parts = vec![String::new()];
    let mut rest = uri;
    while let Some((before, (_, after))) = rest.split_once("${").and_then(|(b, r)| Some((b, r.split_once('}')?))) {
        parts.last_mut().expect("never empty").push_str(before);
        parts.push(String::new());
        rest = after;
    }
    parts.last_mut().expect("never empty").push_str(rest);
    if !uri.starts_with("${") && !Path::new(uri).is_absolute() {
        parts[0] = format!("{}/{}", root.display(), parts[0].trim_start_matches("./"));
    }
    // On Windows a file has many names: `\\` and `/` are the same there, and so are `A` and `a`.
    let same = |t: &str| if cfg!(windows) { t.replace('\\', "/") } else { t.to_string() };
    let case = if cfg!(windows) { "(?i)" } else { "" };
    let pattern = parts.iter().map(|p| regex::escape(&same(p))).collect::<Vec<_>>().join(".*");
    regex::Regex::new(&format!("{case}^{pattern}$")).is_ok_and(|r| r.is_match(&same(&file.to_string_lossy())))
}

fn read(body: &[u8]) -> Value {
    serde_json::from_slice(body).unwrap_or_default()
}

/// Whether somebody who only looks may look at a node of this pipeline: not when the look itself
/// runs statements in a database, even though these are undone.
pub fn only_reads(ir: &PipelineIR) -> bool {
    ir.stages.values().all(|s| match &s.kind {
        StageKind::ExecDb { .. } => false,
        StageKind::SourceDb { pre_sql, post_sql, .. } | StageKind::SinkDb { pre_sql, post_sql, .. } => pre_sql.is_empty() && post_sql.is_empty(),
        _ => true,
    })
}

/// A parameter may be part of the path of a file. Somebody who may not change the pipeline must not
/// lead it to another folder.
pub fn stays_in_place(value: &str) -> bool {
    // On Windows, `D:a.csv` is a file on another drive.
    let drive = cfg!(windows) && value.as_bytes().get(1) == Some(&b':') && value.starts_with(|c: char| c.is_ascii_alphabetic());
    !value.contains(['/', '\\']) && !value.contains("..") && !drive
}

// ---- what an operator may read ----

/// Codes at the start of our own messages. They say what went wrong without a value from the data.
const CODES: &[&str] = &[
    "BAD_GZIP", "BAD_SOURCE_ROW", "BAD_TARGET_ROW", "CHECK_FAILED", "CIRCUIT_BREAKER_TRIPPED", "COLUMN_COUNT_MISMATCH", "COPYBOOK_TRAILER_ERROR", "CSV_PARSE_ERROR", "DUPLICATE_KEYS", "EMPTY_FILE", "ENDLESS_PAGES",
    "FORMULA_WITHOUT_RESULT", "FROM_FAILED", "FSM_MAX_STEPS_EXCEEDED", "INCOMPLETE_FILE", "INVALID_BOOL", "INVALID_DATE", "INVALID_DECIMAL", "INVALID_DOUBLE", "INVALID_INT", "INVALID_TEXT", "INVALID_TIMESTAMP",
    "JOIN_CARDINALITY_UNCHECKED", "JOIN_CARDINALITY_VIOLATION", "JSON_PARSE_ERROR", "KEY_FORMAT_EMPTY", "KEY_MAP_BUSY", "KEY_MAP_CHANGED", "KEY_MAP_INCOMPLETE", "KEY_NOT_UNIQUE", "KEY_NUMBERS_USED_UP", "KEY_SENT_WITH_OTHER_CONTENT", "KEY_TYPE_MISMATCH",
    "LOGIN_REFUSED", "LOOKUP_MISS", "MISSING_COLUMN", "NOT_A_SINGLE_VALUE", "NO_HEADER", "NO_TOKEN", "NO_TOKEN_KEY", "NO_VALUE", "NULL_KEYS", "NULL_NOT_ALLOWED", "PARTIAL_PUBLISH", "PIVOT_DUPLICATE_ROWS", "PIVOT_UNLISTED_VALUE", "PREFLIGHT_FAILED",
    "RANGE_LOOKUP_MISS", "RANGE_OVERLAP", "RECONCILIATION_CONTRACT_FAILED", "RECORD_TOO_LONG", "RECORD_TOO_SHORT", "REPLACE_TOO_WIDE", "ROWS_NOT_FOUND", "SAME_PAGE_AGAIN", "SCD2_BUSY", "SCHEMA_MISMATCH", "SCRIPT_FAILED", "SEND_BUSY", "SEND_NOT_ACCEPTED", "SEND_REFUSED", "SEND_UNKNOWN", "SEVERAL_VALUES", "STOPPED_BY_RULE", "TOKEN_REFUSED", "TOO_MANY_ROWS",
    "TRAILER_COUNT_MISMATCH", "TRAILER_EMPTY", "TRAILER_MISSING", "TRAILER_UNREADABLE", "TRUNCATED_RECORD", "UNION_COLUMN_MISMATCH", "UNION_TYPE_MISMATCH", "UNKNOWN_RECORD_TYPE", "UNKNOWN_SERVER", "UNMAPPED_COLUMNS", "WRONG_COUNT",
    "WRONG_FILE", "WRONG_SERVER", "XML_PARSE_ERROR",
];

/// The kinds of trouble whose messages are about machines and time, not about rows.
fn is_plain(class: Class) -> bool {
    matches!(class, Class::Machine | Class::Resource | Class::Late | Class::Stopped)
}

/// What is left of a message that may hold values from the data: the node and the codes. A message
/// of a database or of a script can hold anything, so nothing else of it is kept.
fn hidden(text: &str) -> String {
    let mut known: Vec<String> = Vec::new();
    let node = ["stage '", "sink '"].iter().find_map(|w| text.strip_prefix(w)?.split_once('\'')).map(|x| x.0);
    known.extend(node.map(|n| format!("'{n}'")));
    for word in text.split(|c: char| !(c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')) {
        if CODES.contains(&word) && !known.iter().any(|k| k == word) {
            known.push(word.to_string());
        }
    }
    if known.is_empty() {
        return "The details are not shown, because they may hold data".to_string();
    }
    format!("{}: the details are not shown, because they may hold data", known.join(", "))
}

/// A line of the log of a run: `Load: Problem in the data. stage 'src': …. Tries again in 0:30 by itself`.
fn hidden_line(text: &str) -> Option<String> {
    let failed = [Class::Data, Class::Config, Class::Command, Class::Unsure, Class::Unknown].iter().filter_map(|c| {
        let what = format!(": {}. ", c.text());
        text.find(&what).map(|at| at + what.len())
    });
    if let Some(at) = failed.min() {
        let (start, message) = text.split_at(at);
        let then = [". Tries again", ". No more tries by itself"].iter().filter_map(|t| message.rfind(t)).max().map_or("", |i| &message[i..]);
        // A value could hold these words too, so only the exact endings count.
        let then = if then == ". No more tries by itself; waits for someone" || is_again(then) { then } else { "" };
        return Some(format!("{start}{}{then}", hidden(message)));
    }
    (CODES.iter().any(|c| text.contains(c))).then(|| hidden(text))
}

fn is_again(then: &str) -> bool {
    then.strip_prefix(". Tries again").and_then(|t| t.strip_suffix(" by itself")).is_some_and(|t| t.is_empty() || t.strip_prefix(" in ").is_some_and(|t| t.chars().all(|c| c.is_ascii_digit() || ":<".contains(c))))
}

/// Take out of an answer about the work what may hold values from the data.
pub fn conceal(v: &mut Value) {
    match v {
        Value::Array(a) => a.iter_mut().for_each(conceal),
        Value::Object(o) => {
            let word = |k: &str| o.get(k).and_then(Value::as_str).unwrap_or_default().to_string();
            let (class, status) = (word("class"), word("status"));
            let plain = Class::from_key(&class).is_some_and(is_plain) || status == "skipped";
            let problem = o.contains_key("code") && o.contains_key("caller");
            let line = o.contains_key("at") && o.contains_key("text");
            for (k, x) in o.iter_mut() {
                match (k.as_str(), &*x) {
                    ("message" | "reason", Value::String(t)) if !t.is_empty() && !plain => *x = hidden(t).into(),
                    ("detail", Value::String(t)) if !t.is_empty() && problem => *x = hidden(t).into(),
                    ("text", Value::String(t)) if line => {
                        if let Some(t) = hidden_line(t) {
                            *x = t.into();
                        }
                    }
                    _ => conceal(x),
                }
            }
        }
        _ => {}
    }
}

// ---- what goes into the records ----

/// Is this worth a line in the records? Looking at the design is not; looking at data is.
pub fn is_recorded(method: &str, path: &str) -> bool {
    match (method, path) {
        ("GET", "/api/output/download" | "/api/data/download" | "/api/baseline/package") => true,
        ("POST", "/api/data/rows" | "/api/data/stop" | "/api/data/close" | "/api/file/look" | "/api/file/overview" | "/api/file/columns" | "/api/connection/tables" | "/api/connection/columns" | "/api/pipeline/columns" | "/api/pipeline/dates" | "/api/pipeline/outputs" | "/api/pipeline/tests" | "/api/schedule/callback" | "/api/service/try" | "/api/accounts" | "/api/password") => false,
        ("POST", p) => p.starts_with("/api/") && !p.ends_with("layout"),
        _ => false,
    }
}

/// What was worked on. Never a text that somebody typed, which could hold data: of a query only the
/// names of its datasets.
pub fn item(path: &str, query: &std::collections::HashMap<String, String>, body: &[u8]) -> String {
    let b = if ["/api/package/install", "/api/file"].contains(&path) { Value::Null } else { read(body) };
    let word = |k: &str| b[k].as_str().filter(|t| t.len() <= 200).map(String::from);
    if path == "/api/data/ask" {
        let mut out: Vec<String> = ["file", "target", "name", "path"].iter().filter_map(|k| b["from"][k].as_str()).filter(|t| t.len() <= 200).map(String::from).collect();
        out.extend(datasets(b["sql"].as_str().unwrap_or_default()));
        return out.join(" ");
    }
    let mut out: Vec<String> = ["kind", "file", "path", "id"].iter().filter_map(|k| word(k)).collect();
    out.extend(["path", "name"].iter().filter_map(|k| query.get(*k).cloned()));
    out.extend(b["schedule"]["id"].as_str().map(String::from));
    out.extend(["node_id", "target", "name", "job", "date", "number"].iter().filter_map(|k| word(k)));
    out.join(" ")
}

fn datasets(sql: &str) -> Vec<String> {
    let words: Vec<&str> = sql.split(|c: char| c.is_whitespace() || "(),;".contains(c)).filter(|w| !w.is_empty()).collect();
    let mut out: Vec<String> = words
        .windows(2)
        .filter(|w| ["from", "join"].iter().any(|k| w[0].eq_ignore_ascii_case(k)))
        .map(|w| w[1].replace('"', ""))
        .filter(|n| n.len() <= 200 && n.contains('.') && n.chars().all(|c| c.is_ascii_alphanumeric() || "._".contains(c)))
        .collect();
    out.sort();
    out.dedup();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The same file, in all the ways that a pipeline on Windows can name it.
    #[cfg(windows)]
    #[test]
    fn a_file_on_windows_is_known_by_all_its_names() {
        let root = Path::new(r"C:\Users\amy\我的專案");
        let file = root.join(r"data\out\pay_1.csv");
        for uri in [r"data\out\pay_${param.n}.csv", "data/out/pay_1.csv", r"Data\Out\PAY_1.csv", r"C:\Users\amy\我的專案\data\out\pay_1.csv", "c:/users/amy/我的專案/data/out/pay_1.csv", r"${env.out}\pay_1.csv"] {
            assert!(is_from(root, uri, &file), "{uri}");
        }
        assert!(!is_from(root, r"data\out\pay_2.csv", &file) && !is_from(root, r"D:\data\out\pay_1.csv", &file));
        assert!(!stays_in_place("D:a.csv") && !stays_in_place(r"..\a.csv") && stays_in_place("10:30:00"));
    }

    #[test]
    fn some_calls_depend_on_what_they_are_about() {
        let of = |path: &str, body: &str| needs("POST", path, body.as_bytes()).unwrap().unwrap();
        assert_eq!(of("/api/delete", r#"{"kind":"connection","id":"dwh"}"#), Role::Admin);
        assert_eq!(of("/api/delete", r#"{"kind":"format","id":"x"}"#), Role::Builder);
        assert_eq!(of("/api/pipeline/tests", r#"{"file":"a"}"#), Role::Viewer);
        assert_eq!(of("/api/connection/password", "{}"), Role::Admin);
        for k in ["start", "result", "change"] {
            assert_eq!(of("/api/pipeline/tests", &format!(r#"{{"file":"a","{k}":{{}}}}"#)), Role::Builder);
        }
        assert_eq!(needs("POST", "/api/schedule/something_new", b"{}"), None);
        assert_eq!(needs("DELETE", "/api/objects", b""), None);
        assert_eq!(needs("POST", "/", b""), None);
    }

    #[test]
    fn an_operator_reads_what_failed_but_no_value() {
        let secret = "stage 'calc': Arrow error: Cast error: Cannot cast string 'SECRETNAME' to value of Int32 type";
        let mut v = json!({ "batch": {
            "jobs": [
                { "job_id": "a", "class": "data", "message": secret },
                { "job_id": "b", "class": "machine", "message": "connection refused" },
                { "job_id": "c", "class": null, "status": "skipped", "message": "The condition does not hold: load.rows > 0" },
                { "job_id": "d", "class": null, "message": "DUPLICATE_KEYS: 1 keys appear more than once in ref, such as 'SECRETNAME'" }],
            "events": [
                { "id": 1, "at": 5, "text": format!("Load: Problem in the data. {secret}. Tries again in 0:30 by itself") },
                { "id": 2, "at": 5, "text": "Load: The command reported a failure. SECRETNAME. Tries again SECRETNAME by itself. No more tries by itself; waits for someone" },
                { "id": 3, "at": 6, "text": "Load: done, took 0:03" },
                { "id": 4, "at": 6, "text": "Load: RECONCILIATION_CONTRACT_FAILED [c]: amount mismatch: SECRETNAME: lhs=1 vs rhs=2 (diff=1) (only a warning)" }],
        }, "problems": [{ "caller": "x", "code": "refused_by_rules", "detail": "SECRETNAME" }], "loads": [{ "class": "unknown", "reason": "SECRETNAME" }] });
        conceal(&mut v);
        let text = v.to_string();
        assert!(!text.contains("SECRETNAME"), "{text}");
        assert_eq!(v["batch"]["jobs"][0]["message"], "'calc': the details are not shown, because they may hold data");
        assert_eq!(v["batch"]["jobs"][1]["message"], "connection refused");
        assert!(v["batch"]["jobs"][2]["message"].as_str().unwrap().contains("load.rows"));
        assert!(v["batch"]["jobs"][3]["message"].as_str().unwrap().starts_with("DUPLICATE_KEYS: "));
        assert_eq!(v["batch"]["events"][0]["text"], "Load: Problem in the data. 'calc': the details are not shown, because they may hold data. Tries again in 0:30 by itself");
        assert!(v["batch"]["events"][1]["text"].as_str().unwrap().ends_with("data. No more tries by itself; waits for someone"));
        assert_eq!(v["batch"]["events"][2]["text"], "Load: done, took 0:03");
    }

    #[test]
    fn the_records_hold_names_and_no_data() {
        let none = std::collections::HashMap::new();
        let q = r#"{"from":{"kind":"dataset","name":"risk.x"},"sql":"SELECT * FROM risk.cust c JOIN \"risk\".acct a ON a.id = c.id WHERE c.name = 'Chan.Tai'"}"#;
        assert_eq!(item("/api/data/ask", &none, q.as_bytes()), "risk.x risk.acct risk.cust");
        assert_eq!(item("/api/pipeline/peek", &none, br#"{"file":"pipelines/a.pipe.md","target":"calc","params":{"x":"secret"}}"#), "pipelines/a.pipe.md calc");
        assert!(is_recorded("POST", "/api/connection/password"));
        assert_eq!(item("/api/connection/password", &none, br#"{"id":"dwh","password":"hunter2"}"#), "dwh");
        assert!(is_recorded("POST", "/api/data/ask") && !is_recorded("POST", "/api/data/rows"));
        assert_eq!(item("/api/data/ask", &none, br#"{"from":{"kind":"step","file":"pipelines/a.pipe.md","target":"q"},"sql":"SELECT * FROM risk.customer WHERE name = 'SECRETNAME'"}"#), "pipelines/a.pipe.md q risk.customer");
        assert_eq!(item("/api/package/use", &[("name".to_string(), "v1".to_string())].into(), b""), "v1");
    }

    #[test]
    fn a_parameter_leads_to_no_other_folder() {
        assert!(stays_in_place("2026-12-22") && stays_in_place("HK"));
        assert!(!stays_in_place("../../etc") && !stays_in_place("/etc/x") && !stays_in_place(r"a\b"));
    }
}
