//! New pipelines, subflows, formats, datasets and services, and changes to the files of formats
//! and services. Pipelines and schedules have their own editors.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use ir::ProjectDefaults;
use pipemd::{parse_format_md, parse_pipe_md, BlockKind, TableAnchorKind};
use scheduler::def::is_id;
use scheduler::Project;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::model::toml_to_json;

#[derive(Deserialize)]
pub struct New {
    kind: String,
    name: String,
    #[serde(default)]
    title: String,
    /// The pipeline that writes a dataset, or that a service runs.
    #[serde(default)]
    pipe: String,
    /// Whose rows a dataset holds: `node` or `node.port`.
    #[serde(default)]
    input: String,
    /// What sets a service off: `api`, `file` or `kafka`. What a calendar starts as: `days`,
    /// `daily` or `copy:<another>`.
    #[serde(default)]
    from: String,
    /// `csv` or `fixed`.
    #[serde(default)]
    format: String,
    /// A file of the project to take the columns of a format from.
    #[serde(default)]
    sample: String,
}

/// Make it and say where it is: its kind and id for the address of its page.
pub fn create(project: &Project, defaults: &ProjectDefaults, r: New) -> Result<Value> {
    let root = &project.root;
    let name = r.name.trim();
    let title = if r.title.trim().is_empty() { name } else { r.title.trim() }.replace(['\r', '\n'], " ");
    if r.kind == "dataset" {
        return dataset(root, defaults, &r, name);
    }
    if r.kind == "params" || r.kind == "calendar" {
        return crate::tables::create(root, &r.kind, name, &r.from, &project.settings.env);
    }
    let format_name = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b));
    if !(is_id(name) || (r.kind == "format" && format_name)) {
        bail!("\"{name}\" cannot be a name: use letters, digits and _, starting with a letter");
    }
    let mut remarks = Vec::new();
    let (id, text) = match r.kind.as_str() {
        "pipeline" => (format!("pipelines/{name}.pipe.md"), pipeline(root, name, &title)),
        "subflow" => (format!("pipelines/{name}.pipe.md"), subflow(name, &title)),
        "format" => (format!("formats/{name}.format.md"), format(root, name, &title, &r, &mut remarks)?),
        "service" => (format!("services/{name}.svc.md"), service(root, defaults, name, &title, &r)?),
        other => bail!("cannot make a '{other}' here"),
    };
    let path = root.join(&id);
    // Two names that differ only in capitals are one file on some disks.
    if path.exists() {
        bail!("there is already a {} called \"{name}\"", if r.kind == "subflow" { "pipeline or subflow" } else { &r.kind });
    }
    fs::create_dir_all(path.parent().context("no folder")?)?;
    write(&path, &text)?;
    Ok(json!({ "kind": r.kind, "id": if r.kind == "service" { name.to_string() } else { id }, "remarks": remarks }))
}

fn pipeline(root: &Path, name: &str, title: &str) -> String {
    // With one file of parameters there is no doubt which one is meant.
    let sets = crate::tables::names(root, "params");
    let sets = if let [one] = &sets[..] { format!("param_sets = [\"{one}\"]\n") } else { String::new() };
    format!("# {title}\n\n~~~~toml pipeline\nid = \"{name}\"\n{sets}~~~~\n")
}

/// The text of a pipeline, with the parameter `biz_date` once one of its nodes needs a business
/// date. A new pipeline has none, because most first ones do not.
pub fn with_date(root: &Path, defaults: &ProjectDefaults, text: String) -> Result<String> {
    let doc = parse_pipe_md(&text)?;
    let Some(meta) = doc.pipeline_meta() else { return Ok(text) };
    let mut params = match meta.get("params") {
        None => toml_edit::Table::new(),
        Some(p) => match p.clone().into_table() {
            Ok(t) => t,
            Err(_) => return Ok(text),
        },
    };
    // The one who calls a subflow gives it its values.
    if params.contains_key("biz_date") || meta.contains_key("input") || meta.contains_key("outputs") {
        return Ok(text);
    }
    let datasets = ir::dataset::dataset_nodes(defaults);
    // The expressions of a map stand in a table outside its block.
    let named = ["param.biz_date", "$biz_date"].iter().any(|w| text.contains(w));
    let needs = named || doc.blocks_of_kind(BlockKind::Node).any(|b| {
        let word = |k: &str| b.doc.get(k).and_then(|v| v.as_str());
        let kind = word("type").unwrap_or_default();
        kind == "transform.scd2" && b.doc.get("biz_date_param").is_none()
            || word("format_file").is_some_and(|f| fs::read_to_string(root.join(f)).is_ok_and(|t| t.contains("{biz_date}")))
            || kind == "source.file" && word("date").is_none() && word("dataset").and_then(|d| datasets.get(d)).is_some_and(|d| d.writers.iter().any(|w| w.dated))
    });
    if !needs {
        return Ok(text);
    }
    let mut date = toml_edit::InlineTable::new();
    date.insert("type", "date".into());
    date.insert("default", chrono::Local::now().date_naive().to_string().into());
    params.insert("biz_date", toml_edit::value(date));
    Ok(doc.patch_pipeline_settings(vec![("params".to_string(), Some(toml_edit::Item::Table(params)))])?)
}

fn subflow(name: &str, title: &str) -> String {
    format!(
        "# {title}\n\n~~~~toml pipeline\nid = \"{name}\"\n\n[input.rows]\nid = \"string!\"\n\n[outputs]\nresult = \"step_1\"\n~~~~\n\n\
         ### `step_1` · `transform.sql`\n\n~~~~toml node\nid = \"step_1\"\ntype = \"transform.sql\"\nsql = '''\nSELECT *\nFROM r\n'''\n\n[inputs]\nr = \"rows\"\n~~~~\n"
    )
}

fn format(root: &Path, name: &str, title: &str, r: &New, remarks: &mut Vec<String>) -> Result<String> {
    use devx::format_draft::{from_csv, from_layout_text};
    let sample = r.sample.trim();
    if !sample.is_empty() {
        let path = inside(root, sample)?;
        let file = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        let plain = file.strip_suffix(".gz").unwrap_or(&file).to_ascii_lowercase();
        let mut draft = match plain.rsplit_once('.').map_or("", |(_, e)| e) {
            "xlsx" | "xls" | "json" | "xml" | "parquet" => bail!("formats are for CSV and fixed-width files; '{file}' is read by a File node with its own columns"),
            "csv" | "tsv" | "txt" | "dat" => from_csv(&path, title)?,
            _ => from_layout_text(&String::from_utf8_lossy(&fs::read(&path)?), &file, title)?,
        };
        remarks.append(&mut draft.remarks);
        return Ok(draft.render());
    }
    Ok(match r.format.as_str() {
        "fixed" => format!("# {title}\n\n~~~~toml format\nname = \"{name}_{{biz_date}}.dat\"\nformat = \"fixed\"\n~~~~\n\n#### Columns\n\n| column | layout | type | from | clean | check | note |\n| --- | --- | --- | --- | --- | --- | --- |\n| id | string(10) | | | | | |\n"),
        _ => format!("# {title}\n\n~~~~toml format\nname = \"{name}_{{biz_date}}.csv\"\n~~~~\n\n#### Columns\n\n| column | type | from | clean | check | note |\n| --- | --- | --- | --- | --- | --- |\n| id | string! | | | | |\n"),
    })
}

fn service(root: &Path, defaults: &ProjectDefaults, name: &str, title: &str, r: &New) -> Result<String> {
    let all = crate::model::list_pipelines(root, defaults)?;
    let pipe = all.iter().find(|p| p.file == r.pipe).context("choose the pipeline that the service runs")?;
    let own = match r.from.as_str() {
        "file" => {
            let doc = parse_pipe_md(&fs::read_to_string(root.join(&pipe.file))?)?;
            let files: Vec<String> = doc
                .blocks_of_kind(BlockKind::Node)
                .filter(|b| b.doc.get("type").and_then(|t| t.as_str()) == Some("source.file"))
                .filter_map(|b| b.doc.get("id")?.as_str().map(|i| format!("\"{i}\"")))
                .collect();
            if files.is_empty() {
                bail!("\"{}\" has no File node that reads, so there is no file to wait for", pipe.id);
            }
            format!("input = [{}]\n", files.join(", "))
        }
        "kafka" => format!("read = \"{name}.in\"\n"),
        "api" => format!("callers = [\"{}_KEY\"]\n", name.to_ascii_uppercase()),
        _ => bail!("choose what sets the service off"),
    };
    if (r.from == "file") == pipe.subflow {
        bail!(if pipe.subflow { "a service that waits for files runs a pipeline, not a subflow" } else { "a service that answers calls or reads messages runs a subflow, which has inputs" });
    }
    let text = format!("# {title}\n\n~~~~toml service\nid = \"{name}\"\npipe = \"{}\"\nfrom = \"{}\"\n{own}~~~~\n", pipe.file, r.from);
    service::def::parse(&text)?;
    Ok(text)
}

/// A dataset is there once a pipeline writes it, so this adds the node that does.
fn dataset(root: &Path, defaults: &ProjectDefaults, r: &New, name: &str) -> Result<Value> {
    let part = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !ir::dataset::is_name(name) {
        bail!("\"{name}\" cannot be a name: use letters, digits and _, with dots between groups, such as risk.customer");
    }
    if let Some(w) = ir::dataset::dataset_nodes(defaults).get(name).and_then(|n| n.writers.first()) {
        bail!("\"{name}\" is already written by {} ({})", w.file, w.node);
    }
    let file = crate::model::list_pipelines(root, defaults)?.into_iter().find(|p| p.file == r.pipe).context("choose the pipeline that writes the dataset")?.file;
    let path = root.join(&file);
    let doc = parse_pipe_md(&fs::read_to_string(&path)?)?;
    let stem = format!("snk_{}", name.rsplit('.').next().unwrap_or(name));
    let id = (1..).map(|n| if n == 1 { stem.clone() } else { format!("{stem}_{n}") }).find(|i| doc.find_node(i).is_none()).expect("a free name");
    let input = r.input.trim();
    if !input.split('.').all(part) && !input.is_empty() {
        bail!("\"{input}\" is not a node");
    }
    let text = doc.append_node_block(&format!("### `{id}` · `sink.file`\n\n~~~~toml node\nid = \"{id}\"\ntype = \"sink.file\"\ninput = \"{input}\"\ndataset = \"{name}\"\n~~~~"))?;
    write(&path, &text)?;
    Ok(json!({ "kind": "pipeline", "id": file, "node": id, "remarks": [] }))
}

/// A path below the project, and not through a link that leads out of it.
fn inside(root: &Path, rel: &str) -> Result<PathBuf> {
    let path = ir::canonical(&root.join(rel)).with_context(|| format!("cannot find '{rel}' in the project"))?;
    if !path.starts_with(ir::canonical(root)?) || !path.is_file() {
        bail!("'{rel}' is not a file of the project");
    }
    Ok(path)
}

fn write(path: &Path, text: &str) -> Result<()> {
    let tmp = path.with_extension("md.tmp");
    fs::write(&tmp, text)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

// ---- changing the file of a format or a service ----

#[derive(Deserialize)]
pub struct Change {
    kind: String,
    file: String,
    /// The text that the change was made to.
    was: String,
    /// One of these three.
    text: Option<String>,
    /// `null` removes a setting.
    settings: Option<serde_json::Map<String, Value>>,
    table: Option<Table>,
}

#[derive(Deserialize)]
struct Table {
    name: String,
    headers: Vec<String>,
    /// `null` is the word NULL.
    rows: Vec<Vec<Option<String>>>,
}

fn path_of(root: &Path, kind: &str, file: &str) -> Result<PathBuf> {
    let (folder, ending) = match kind {
        "format" => ("formats/", ".format.md"),
        "service" => ("services/", ".svc.md"),
        _ => bail!("only formats and services are changed here"),
    };
    if !file.starts_with(folder) || !file.ends_with(ending) || file.split(['/', '\\']).any(|s| s == "..") {
        bail!("'{file}' is not a {kind} of this project");
    }
    inside(root, file)
}

pub fn read(root: &Path, kind: &str, file: &str) -> Result<Value> {
    let text = fs::read_to_string(path_of(root, kind, file)?)?;
    let config = lines_of(&text, kind).and_then(|(a, b)| Some(toml_to_json(text[a..b].parse::<toml_edit::DocumentMut>().ok()?.as_item())));
    Ok(json!({ "file": file, "text": text, "config": config }))
}

/// Where the settings are, between `~~~~toml <kind>` and `~~~~`.
fn lines_of(text: &str, kind: &str) -> Option<(usize, usize)> {
    let (mut at, mut start) = (0, None);
    for line in text.split_inclusive('\n') {
        match start {
            None if line.strip_prefix("~~~~toml").is_some_and(|k| k.trim() == kind) => start = Some(at + line.len()),
            Some(s) if line.starts_with("~~~~") => return Some((s, at)),
            _ => {}
        }
        at += line.len();
    }
    None
}

pub fn change(root: &Path, r: Change) -> Result<Value> {
    let path = path_of(root, &r.kind, &r.file)?;
    let raw = fs::read_to_string(&path)?;
    if raw != r.was {
        bail!("the file was changed elsewhere since you opened it; load the page again");
    }
    let text = if let Some(text) = r.text {
        text
    } else if let Some(settings) = r.settings {
        let (a, b) = lines_of(&raw, &r.kind).context("the settings are missing; edit the file itself")?;
        // The same rules as for the settings of a node: remarks stay.
        let doc = parse_format_md(&format!("~~~~toml format\n{}~~~~\n", &raw[a..b]))?;
        let settings = settings.iter().map(|(k, v)| Ok((k.clone(), crate::server::json_to_toml(v)?))).collect::<Result<Vec<_>>>()?;
        let new = doc.patch_block_settings(BlockKind::Format, settings)?;
        let (c, d) = lines_of(&new, "format").context("the settings are missing")?;
        format!("{}{}{}", &raw[..a], &new[c..d], &raw[b..])
    } else if let Some(t) = r.table {
        parse_format_md(&raw)?.patch_table(TableAnchorKind::Columns, &t.name, &render(&t))?
    } else {
        bail!("nothing to change");
    };
    // What cannot be read any more is not saved. Other mistakes are shown on the page.
    if r.kind == "service" {
        let id = r.file.trim_start_matches("services/").trim_end_matches(".svc.md");
        if service::def::parse(&text)?.id != id {
            bail!("the id must stay \"{id}\", as in the name of the file");
        }
    } else {
        parse_format_md(&text)?;
    }
    write(&path, &text)?;
    read(root, &r.kind, &r.file)
}

fn render(t: &Table) -> String {
    let line = |cells: Vec<String>| format!("| {} |\n", cells.join(" | "));
    let cell = |c: Option<&Option<String>>| match c {
        Some(None) => "NULL".to_string(),
        Some(Some(c)) => c.trim().replace(['\r', '\n'], " ").replace('|', "\\|"),
        None => String::new(),
    };
    let mut out = line(t.headers.clone()) + &line(t.headers.iter().map(|_| "---".to_string()).collect());
    for r in &t.rows {
        out += &line((0..t.headers.len()).map(|i| cell(r.get(i))).collect());
    }
    out
}
