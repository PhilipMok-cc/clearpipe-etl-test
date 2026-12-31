//! Everything a project has, for the list at the left of every page, and which items use which.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use anyhow::{bail, Result};
use ir::dictionary::Asset;
use ir::format::FormatFiles;
use ir::rules::{About, Rules};
use ir::ProjectDefaults;
use pipemd::{parse_format_md, parse_pipe_md, BlockKind};
use scheduler::Project;
use serde::Serialize;
use serde_json::json;

use crate::model::list_pipelines;

const FORMAT: &str = ".format.md";

#[derive(Debug, Serialize)]
pub struct Item {
    /// `pipeline`, `subflow`, `format`, `dataset`, `schedule`, `service`, `params`, `calendar` or
    /// `connection`.
    pub kind: &'static str,
    /// What the address of its page takes: a file for pipelines and formats, a name for the others.
    pub id: String,
    pub name: String,
    pub title: String,
    /// Why it cannot be used. It is listed all the same, so that it can be repaired.
    pub error: Option<String>,
    /// A file in `formats/` that holds rules for data whose columns are known.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub rules: bool,
}

#[derive(Debug, Default, Serialize)]
pub struct Objects {
    pub env: String,
    /// The package that was installed last, and whether something was changed since.
    pub installed: Option<String>,
    pub changed: bool,
    /// This machine only takes packages.
    pub locked: bool,
    pub items: Vec<Item>,
    /// `(user, used)`, each as `kind:id`. A subflow counts as a pipeline here.
    /// A dataset is used by its readers and uses its writers.
    pub links: BTreeSet<(String, String)>,
}

pub fn list(project: &Project, defaults: &ProjectDefaults) -> Result<Objects> {
    let root = &project.root;
    let mut out = Objects { env: project.settings.env.clone(), changed: false, locked: ir::defaults::deploy_only(), installed: versions::installed(root)?.map(|i| i.name), ..Objects::default() };
    out.changed = out.installed.as_ref().is_some_and(|i| versions::changed(root, i).map_or(true, |c| !c.is_empty()));
    let pipe = |file: &str| format!("pipeline:{file}");

    for p in list_pipelines(root, defaults)? {
        let me = pipe(&p.file);
        if let Ok(doc) = parse_pipe_md(&fs::read_to_string(root.join(&p.file)).unwrap_or_default()) {
            out.links.extend(crate::tables::param_sets(&doc).into_iter().map(|s| (me.clone(), format!("params:{s}"))));
            for b in doc.blocks_of_kind(BlockKind::Node) {
                let text = |k: &str| b.doc.get(k).and_then(|v| v.as_str()).map(str::trim);
                if let Some(used) = text("pipe").filter(|_| text("type") == Some("subflow")) {
                    out.links.insert((me.clone(), pipe(used)));
                }
                out.links.extend(text("connection").map(|c| (me.clone(), format!("connection:{c}"))));
                if let Some(used) = text("format_file") {
                    // `formats/${param.format}.format.md` may be any of them.
                    let fit = if used.contains("${") { FormatFiles::fitting(used, defaults).unwrap_or_default() } else { vec![used.to_string()] };
                    out.links.extend(fit.into_iter().map(|f| (me.clone(), format!("format:{f}"))));
                }
            }
        }
        out.items.push(Item {
            kind: if p.subflow { "subflow" } else { "pipeline" },
            id: p.file,
            name: p.id,
            title: p.title,
            error: p.error,
            rules: false,
        });
    }

    let mut formats = Vec::new();
    find_formats(root, "formats", &mut formats);
    formats.sort();
    formats.dedup();
    for id in formats {
        let raw = fs::read_to_string(root.join(&id)).unwrap_or_default();
        let name = id.rsplit('/').next().unwrap_or(&id).trim_end_matches(FORMAT).to_string();
        let error = wrong(&id, defaults);
        let me = format!("format:{id}");
        let rules = match Rules::load(&id, defaults) {
            Ok(Some(r)) => {
                if let About::Named(asset) = &r.about {
                    out.links.extend(ir::dataset::readers_of(asset, defaults).iter().map(|f| (pipe(&format!("pipelines/{f}")), me.clone())));
                    if let Asset::Table { connection, .. } = asset {
                        out.links.insert((me.clone(), format!("connection:{connection}")));
                    }
                }
                true
            }
            _ => false,
        };
        out.items.push(Item { kind: "format", name, title: heading(&raw), error, id, rules });
    }

    let used = ir::dataset::dataset_nodes(defaults);
    let env = &project.settings.env;
    let mut names: BTreeSet<String> = used.keys().cloned().collect();
    let mut error = None;
    match engine::query::dataset_names(&engine::query::Datasets { root, defaults, env, personal: Default::default() }) {
        Ok(found) => names.extend(found),
        Err(e) => error = Some(format!("{e:#}")),
    }
    for name in names {
        let me = format!("dataset:{name}");
        for n in used.get(&name).into_iter().flat_map(|u| &u.writers) {
            out.links.insert((me.clone(), pipe(&format!("pipelines/{}", n.file))));
        }
        for n in used.get(&name).into_iter().flat_map(|u| &u.readers) {
            out.links.insert((pipe(&format!("pipelines/{}", n.file)), me.clone()));
        }
        out.items.push(Item { kind: "dataset", id: name.clone(), title: String::new(), error: error.clone(), name, rules: false });
    }

    for l in project.load_all() {
        let (title, error) = match &l.parsed {
            Ok((s, _)) => {
                for file in s.jobs.iter().filter_map(|j| j.pipeline.as_ref()) {
                    out.links.insert((format!("schedule:{}", l.id), pipe(&format!("pipelines/{file}"))));
                }
                out.links.insert((format!("schedule:{}", l.id), format!("calendar:{}", project.calendar_id(s).value)));
                for c in s.jobs.iter().flat_map(|j| &j.conditions) {
                    out.links.extend(c.connection.iter().map(|c| (format!("schedule:{}", l.id), format!("connection:{c}"))));
                }
                (s.name.clone(), None)
            }
            Err(e) => (String::new(), Some(e.to_string())),
        };
        out.items.push(Item { kind: "schedule", id: l.id.clone(), name: l.id, title, error, rules: false });
    }

    for l in service::def::load_all(root) {
        let (title, error) = match &l.parsed {
            Ok(s) => {
                out.links.insert((format!("service:{}", l.id), pipe(&s.pipe)));
                out.links.extend(s.calendar.iter().map(|c| (format!("service:{}", l.id), format!("calendar:{c}"))));
                if let Some(t) = &s.topics {
                    // Without a name it is the only one for Kafka.
                    let only = || ir::load_kafka_servers(root, env).unwrap_or_default().into_keys().collect();
                    let to: Vec<String> = t.connection.clone().map_or_else(only, |c| vec![c]);
                    out.links.extend(to.into_iter().map(|c| (format!("service:{}", l.id), format!("connection:{c}"))));
                }
                (s.name.clone(), None)
            }
            Err(e) => (String::new(), Some(e.to_string())),
        };
        out.items.push(Item { kind: "service", id: l.id.clone(), name: l.id, title, error, rules: false });
    }

    for name in crate::tables::names(root, "params") {
        let error = crate::tables::params_error(root, &name);
        out.items.push(Item { kind: "params", id: name.clone(), name, title: String::new(), error, rules: false });
    }
    for (id, c) in project.calendars() {
        let (title, error) = match c {
            Ok(c) => (if c.name == id { String::new() } else { c.name }, None),
            Err(e) => (String::new(), Some(e)),
        };
        out.items.push(Item { kind: "calendar", name: id.clone(), id, title, error, rules: false });
    }
    let error = crate::config::connections_error(root);
    for name in crate::model::connection_names(root) {
        out.items.push(Item { kind: "connection", id: name.clone(), name, title: String::new(), error: error.clone(), rules: false });
    }
    Ok(out)
}

/// Each format once: `cust.20270401.format.md` is a version of `cust.format.md`.
fn find_formats(root: &Path, folder: &str, out: &mut Vec<String>) {
    for e in fs::read_dir(root.join(folder)).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let path = format!("{folder}/{name}");
        if e.file_type().is_ok_and(|t| t.is_dir()) {
            find_formats(root, &path, out);
        } else if let Some(stem) = name.strip_suffix(FORMAT) {
            let digits = |d: &str| d.len() == 8 && d.bytes().all(|b| b.is_ascii_digit());
            let first = stem.rsplit_once('.').filter(|(_, d)| digits(d)).map_or(stem, |(n, _)| n);
            out.push(format!("{folder}/{first}{FORMAT}"));
        }
    }
}

/// A format file for its page: the settings and tables of each version, as they are written.
pub fn format(root: &Path, defaults: &ProjectDefaults, id: &str) -> Result<serde_json::Value> {
    let mut known = Vec::new();
    find_formats(root, "formats", &mut known);
    if !known.iter().any(|k| k == id) {
        bail!("cannot find the format '{id}'");
    }
    let (folder, file) = id.rsplit_once('/').unwrap_or(("", id));
    let name = file.trim_end_matches(FORMAT);
    let mut files: Vec<String> = fs::read_dir(root.join(folder))?
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|f| f == file || f.strip_prefix(name).and_then(|v| v.strip_prefix('.')).is_some_and(|v| v.len() == 8 + FORMAT.len() && v.ends_with(FORMAT)))
        .collect();
    // `cust.format.md`, the first version, then by date.
    files.sort_by_key(|f| (f != file, f.clone()));
    let versions = files
        .iter()
        .map(|f| {
            let raw = fs::read_to_string(root.join(folder).join(f))?;
            let from = f[name.len()..].trim_start_matches('.').get(..8).filter(|d| d.bytes().all(|b| b.is_ascii_digit()));
            let doc = match parse_format_md(&raw) {
                Ok(doc) => doc,
                Err(e) => return Ok(json!({ "file": format!("{folder}/{f}"), "from": from, "error": e.to_string() })),
            };
            let mut settings = Vec::new();
            for b in doc.blocks_of_kind(BlockKind::Format) {
                flatten("", b.doc.as_table(), &mut settings);
            }
            let tables: Vec<_> = doc.tables.iter().map(|t| json!({ "name": t.key, "headers": t.table.headers, "rows": t.table.rows })).collect();
            let from = from.map(|d| format!("{}-{}-{}", &d[..4], &d[4..6], &d[6..]));
            Ok(json!({ "file": format!("{folder}/{f}"), "from": from, "text": intro(&raw), "settings": settings, "tables": tables }))
        })
        .collect::<Result<Vec<_>>>()?;
    let about = match Rules::load(id, defaults) {
        Ok(Some(r)) => match &r.about {
            About::Named(Asset::Table { connection, .. }) => json!({ "table": { "connection": connection, "name": asset_name(&r.about) } }),
            About::Named(_) => json!({ "dataset": asset_name(&r.about) }),
            About::Kind(k) => json!({ "kind": k }),
        },
        _ => serde_json::Value::Null,
    };
    Ok(json!({ "id": id, "error": wrong(id, defaults), "versions": versions, "rules": about }))
}

fn asset_name(about: &About) -> String {
    match about {
        About::Named(a) => a.name().to_string(),
        About::Kind(k) => k.clone(),
    }
}

/// Why a file in `formats/` cannot be used.
fn wrong(id: &str, defaults: &ProjectDefaults) -> Option<String> {
    match engine::check_rules_file(id, defaults) {
        Some(r) => r.err().map(|e| format!("{e:#}")),
        None => FormatFiles::load(id, defaults, id).err().map(|e| e.to_string()),
    }
}

fn flatten(before: &str, table: &dyn toml_edit::TableLike, out: &mut Vec<(String, String)>) {
    for (k, v) in table.iter() {
        let key = if before.is_empty() { k.to_string() } else { format!("{before}.{k}") };
        match v {
            toml_edit::Item::Table(t) => flatten(&key, t, out),
            _ => out.push((key, v.as_str().map_or_else(|| v.to_string().trim().to_string(), String::from))),
        }
    }
}

/// The words between the heading and the first block or section.
fn intro(md: &str) -> String {
    let rest = md.lines().skip_while(|l| !l.starts_with("# ")).skip(1);
    rest.take_while(|l| !l.starts_with('#') && !l.starts_with("~~~") && !l.starts_with("```")).collect::<Vec<_>>().join("\n").trim().to_string()
}

/// The first `# ` line.
pub fn heading(md: &str) -> String {
    md.lines().find_map(|l| l.strip_prefix("# ")).unwrap_or_default().trim().to_string()
}
