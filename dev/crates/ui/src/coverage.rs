//! Whether the screen has every setting that the engine takes. What the engine takes is asked of the
//! engine itself: a node with a wrong setting is refused with the list of the right ones.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use ir::{compile_pipeline, ProjectDefaults};
use pipemd::parse_pipe_md;

const COMPILER: &str = include_str!("../../ir/src/compiler.rs");
const FORMS: &str = include_str!("../../../web/settings.js");
const SCHEDULE: &str = include_str!("../../../web/schedule.js");
const FORMATS: [&str; 6] = ["csv", "fixed", "json", "xml", "parquet", "excel"];

/// The node types that the compiler tells apart. `source.csv` and its like are written `source.file`.
fn types() -> BTreeSet<String> {
    let mut out = BTreeSet::from(["source.file".to_string(), "sink.file".to_string()]);
    for line in COMPILER.lines().map(str::trim).filter(|l| l.contains("=>")) {
        let left = line.split("=>").next().unwrap_or_default();
        for t in left.split('|').map(|t| t.trim().trim_matches('"')) {
            let known = ["source.", "transform.", "sink.", "exec."].iter().any(|p| t.starts_with(p)) || t == "subflow";
            let format = t.split_once('.').is_some_and(|(_, f)| FORMATS.contains(&f) || f == "copybook");
            if known && left.contains('"') && !format && t.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b".__".contains(&b)) {
                out.insert(t.to_string());
            }
        }
    }
    out
}

/// What the engine says it takes in the place of a setting it does not know.
fn asked(ty: &str, more: &str) -> Vec<String> {
    let text = format!("~~~~toml pipeline\nid = \"p\"\n~~~~\n\n~~~~toml node\nid = \"n\"\ntype = \"{ty}\"\n{more}\n~~~~\n");
    let doc = parse_pipe_md(&text).unwrap();
    let e = compile_pipeline(&doc, &ProjectDefaults::default()).unwrap_err().to_string();
    let list = ["this node has: ", "expected one of: "].iter().find_map(|m| e.split_once(m)).map(|(_, l)| l.to_string());
    let list = list.unwrap_or_else(|| panic!("{ty}: {e}"));
    let list = list.replace(". ", ", ").replace(" and ", ", ").replace(';', ",");
    list.split(',').map(|s| s.trim().trim_matches(|c| c == '\'' || c == '.').to_string()).filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_lowercase() || b"_.".contains(&b))).collect()
}

fn split(list: &str) -> Vec<String> {
    list.split([',', '、']).map(|s| s.trim().trim_matches('\'').to_string()).filter(|s| !s.is_empty()).collect()
}

/// Settings that the form of a node, a pipeline, a format or a service does not have, and why.
/// Add to it only what people set in another place, or do not need to set.
const ELSEWHERE: &[(&str, &[&str], &str)] = &[
    ("*", &["input", "inputs", "left", "right", "main", "ref", "before", "after", "supply", "demand", "links"], "drawn as a line on the canvas"),
    ("transform.map", &["routing"], "`first_match` is the only value"),
    ("transform.join", &["more"], "each further input has its own part of the form"),
    ("transform.lookup", &["more"], "each further input has its own part of the form"),
    ("transform.fsm", &["pools", "transitions"], "in the FSM editor"),
    ("source.file", &["records"], "one layout for each kind of record; written in the source, or in a format on its page"),
    ("pipeline", &["outputs"], "on the canvas, as Output nodes"),
    ("pipeline", &["inputs"], "the older way to write `input`, without columns; written in the source"),
    ("pipeline", &["name", "description", "tags", "sla", "priority"], "notes that nothing reads"),
    ("service", &["id"], "the name of the file"),
    ("service", &["map"], "the input map on the page of the service"),
    ("schedule", &["id"], "given when it is made"),
    ("schedule", &["run_on"], "`local` is the only one that works so far"),
];

fn elsewhere(form: &str, key: &str) -> bool {
    ELSEWHERE.iter().any(|(f, keys, _)| (*f == "*" && (form.contains('.') || form == "subflow") || *f == form) && keys.contains(&key))
}

/// The keys of the fields in each form of `settings.js`. A name before a dot counts as well.
fn on_screen() -> BTreeMap<String, BTreeSet<String>> {
    let mut shared: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let keys = |line: &str| -> Vec<String> {
        // Columns of a table inside the form belong to the table.
        let line = line.split("cols: [").next().unwrap_or_default();
        line.split("key: \"").skip(1).filter_map(|r| r.split('"').next()).map(String::from).collect()
    };
    let (mut constant, mut form, mut sides, mut inner) = (None, None::<String>, ["source.file", "sink.file"].to_vec(), false);
    for line in FORMS.lines() {
        let l = line.trim();
        if line == "  };" || line == "  ];" {
            (constant, form) = (None, None);
        } else if let Some(name) = line.strip_prefix("  const ").and_then(|r| r.split(" = ").next()) {
            (constant, form) = (Some(name), None);
            if name == "fileForm" {
                form = Some(String::new());
            }
        } else if let Some(name) = line.strip_prefix("    ").filter(|r| r.ends_with(": [") && !r.starts_with(' ')).map(|r| r.trim_end_matches(": [").trim_matches('"')) {
            form = Some(name.to_string());
        }
        let mut found = keys(l);
        // `cols: [` over several lines.
        if inner {
            found.clear();
        }
        inner = (inner || l.ends_with("cols: [")) && l != "],";
        for (name, more) in &shared {
            if l.contains(&format!("...{name}")) || l.starts_with(&format!("{name}(")) || l == format!("{name},") {
                found.extend(more.clone());
            }
        }
        match (&form, constant) {
            (Some(f), _) if f.is_empty() => {
                let one = l.starts_with("...(reading") && l.ends_with("),");
                let now = match l {
                    _ if l.starts_with("...(reading ? [] : [") => vec!["sink.file"],
                    _ if l.starts_with("...(reading ? [") => vec!["source.file"],
                    _ if l.starts_with("] : [") && !l.starts_with("] : []") => vec!["sink.file"],
                    _ if l.starts_with("] : []") || l == "])," => vec!["source.file", "sink.file"],
                    _ => sides.clone(),
                };
                for s in &now {
                    out.entry(s.to_string()).or_default().extend(found.clone());
                }
                if !one {
                    sides = now;
                }
            }
            (Some(f), _) => out.entry(f.clone()).or_default().extend(found),
            (None, Some(name)) => shared.entry(name).or_default().extend(found),
            _ => {}
        }
    }
    for of in out.values_mut() {
        let tables: Vec<String> = of.iter().filter_map(|k| k.split_once('.')).map(|(t, _)| t.to_string()).collect();
        of.extend(tables);
    }
    out
}

/// Everything the engine takes, by the form that should have it.
fn taken() -> BTreeMap<String, BTreeSet<String>> {
    let mut all: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for t in types() {
        let mut of = BTreeSet::new();
        let formats: Vec<String> = if t.ends_with(".file") { FORMATS.iter().map(|f| format!("format = \"{f}\"\n")).collect() } else { vec![String::new()] };
        for f in formats {
            of.extend(asked(&t, &format!("{f}zzz = 1")));
        }
        if t == "source.file" {
            of.extend(asked(&t, "format_file = \"formats/a.format.md\"\nzzz = 1"));
        }
        if t.ends_with(".file") {
            of.insert("format".to_string()); // taken out before the others are checked
        }
        for table in ["preflight", "circuit_breaker", "on_parse_error"].into_iter().filter(|k| of.contains(*k)).collect::<Vec<_>>() {
            let before = if t.ends_with(".file") { "format = \"csv\"\n" } else { "" };
            let mut own = asked(&t, &format!("{before}[{table}]\nzzz = 1"));
            // The settings of the node itself may follow in the same message.
            own.retain(|k| !of.contains(k));
            of.extend(own.into_iter().map(|k| format!("{table}.{}", k.trim_start_matches(&format!("{table}.")))));
        }
        all.insert(t, of);
    }

    let doc = parse_pipe_md("~~~~toml pipeline\nid = \"p\"\nzzz = 1\n~~~~\n").unwrap();
    let e = compile_pipeline(&doc, &ProjectDefaults::default()).unwrap_err().to_string();
    let list = e.split_once("expected one of: ").unwrap_or_else(|| panic!("{e}")).1;
    all.insert("pipeline".into(), split(list).into_iter().filter(|k| k != "id").collect());

    let d = tempfile::tempdir().unwrap();
    let defaults = ProjectDefaults { root: d.path().to_path_buf(), ..ProjectDefaults::default() };
    let format = all.entry("format".into()).or_default();
    for (kind, column) in [("csv", "type"), ("fixed", "layout")] {
        let text = format!("~~~~toml format\nformat = \"{kind}\"\nzzz = 1\n~~~~\n\n#### Columns\n\n| column | {column} |\n| --- | --- |\n| a | string(1) |\n");
        fs::write(d.path().join("a.format.md"), text).unwrap();
        let e = ir::format::FormatFiles::load("a.format.md", &defaults, "a").unwrap_err().to_string();
        format.extend(split(e.split_once(" has: ").unwrap_or_else(|| panic!("{e}")).1));
    }
    let e = ir::rules::Rules::parse("~~~~toml format\ndataset = \"a.b\"\nzzz = 1\n~~~~\n", "a", &defaults).unwrap_err().to_string();
    all.insert("rules".into(), split(e.split_once(" have: ").unwrap_or_else(|| panic!("{e}")).1).into_iter().collect());
    let service = all.entry("service".into()).or_default();
    for kind in ["api", "file", "kafka"] {
        let text = format!("~~~~toml service\nid = \"a\"\npipe = \"pipelines/a.pipe.md\"\nfrom = \"{kind}\"\nzzz = 1\n~~~~\n");
        let e = format!("{:#}", service::def::parse(&text).unwrap_err());
        service.extend(split(e.split_once("can be").unwrap_or_else(|| panic!("{e}")).1));
    }
    all
}

#[test]
fn every_setting_is_on_the_screen() {
    let (taken, screen) = (taken(), on_screen());
    assert!(taken.len() > 20, "{taken:?}");
    let none = BTreeSet::new();
    let mut wrong = Vec::new();
    for (form, keys) in &taken {
        let has = screen.get(form).unwrap_or(&none);
        wrong.extend(keys.iter().filter(|k| !has.contains(*k) && !elsewhere(form, k)).map(|k| format!("{form}: '{k}' is not on the screen; add it to settings.js, or to ELSEWHERE with the reason")));
        // `@place` is only for the form.
        wrong.extend(has.iter().filter(|k| !keys.contains(*k) && !k.starts_with('@')).map(|k| format!("{form}: the screen has '{k}', which the engine does not take")));
    }
    for (form, keys, _) in ELSEWHERE.iter().filter(|(f, ..)| *f != "*" && *f != "schedule") {
        wrong.extend(keys.iter().filter(|k| !taken[*form].contains(**k)).map(|k| format!("{form}: '{k}' in ELSEWHERE is no setting any more")));
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The schedule page sends back whole definitions, so nothing is lost there; here it is about
/// whether each part can be changed.
#[test]
fn every_part_of_a_schedule_is_on_the_screen() {
    let keys = |v: serde_json::Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    let schedule = keys(serde_json::to_value(scheduler::def::Schedule::default()).unwrap());
    let job = keys(serde_json::to_value(scheduler::def::Job::default()).unwrap());
    let named = |k: &str| {
        SCHEDULE.match_indices(k).any(|(at, _)| {
            let word = |c: Option<char>| c.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
            !word(SCHEDULE[..at].chars().next_back()) && !word(SCHEDULE[at + k.len()..].chars().next())
        })
    };
    let missing: Vec<String> = schedule.into_iter().chain(job).filter(|k| !elsewhere("schedule", k) && !named(k)).collect();
    assert!(missing.is_empty(), "not on the schedule page: {missing:?}");
}
