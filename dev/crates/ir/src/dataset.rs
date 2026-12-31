//! Datasets: Parquet files that one pipeline writes for others, by name instead of by path.
//!
//! `dataset = "risk.customer"` becomes the path of an ordinary Parquet node here, so everything that
//! works with paths works with datasets too. What the reader knows beforehand about the columns
//! comes from the pipeline that writes them.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use pipemd::{parse_pipe_md, BlockKind};
use toml_edit::{DocumentMut, Item};

use crate::compiler::{parse_frontmatter, Frontmatter, PipelineIR, StageKind};
use crate::dates::parse_day;
use crate::dictionary::Asset;
use crate::lineage::{lineage, lineage_across, Lineage, Place, Port};
use crate::defaults::ProjectDefaults;
use crate::pii::analyze_pii_lineage;
use crate::schema::FieldType;
use crate::sql_columns::Seen;

/// The file, without its extension, of a dataset that does not have one copy for each business date.
pub const LATEST: &str = "latest";

/// `[dataset]` in `clearpipe.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetSettings {
    pub dir: String,
    /// Days to keep before the newest business date; `None`: nothing is ever deleted.
    pub keep: Option<u32>,
}

impl Default for DatasetSettings {
    fn default() -> Self {
        Self { dir: "datasets".to_string(), keep: None }
    }
}

impl DatasetSettings {
    pub(crate) fn read(doc: &DocumentMut) -> Result<Self, String> {
        let mut out = Self::default();
        let Some(item) = doc.get("dataset") else { return Ok(out) };
        let table = item.as_table_like().ok_or("[dataset] must be a table")?;
        for (key, value) in table.iter() {
            match (key, value.as_str().map(str::trim)) {
                ("dir", Some(dir)) if !dir.is_empty() => out.dir = dir.trim_end_matches('/').to_string(),
                ("dir", _) => return Err("[dataset] dir must be the path of a folder in quotes".to_string()),
                ("keep", text) => {
                    let days = text.and_then(|t| t.strip_suffix('d')).and_then(|n| n.trim().parse().ok()).filter(|n| *n > 0);
                    out.keep = Some(days.ok_or("[dataset] keep must be a number of days, such as \"90d\"")?);
                }
                (other, _) => return Err(format!("[dataset] has no setting '{other}'; it has: dir, keep")),
            }
        }
        Ok(out)
    }
}

/// What a file node says about its dataset.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DatasetUse {
    pub name: String,
    pub part: Option<String>,
    /// `date` as written; only a source has it.
    pub date: Option<String>,
    /// The columns that the writing pipeline is known to give, with their types as far as known.
    pub columns: Vec<(String, Option<FieldType>)>,
    pub pii: Vec<String>,
}

/// `prefix.name` of lower-case letters, digits and `_`.
pub fn is_name(name: &str) -> bool {
    let word = |w: &str| {
        w.starts_with(|c: char| c.is_ascii_lowercase()) && w.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    };
    name.split_once('.').is_some_and(|(a, b)| word(a) && word(b))
}

fn text(doc: &DocumentMut, key: &str) -> Result<Option<String>, String> {
    match doc.get(key) {
        None => Ok(None),
        Some(v) => match v.as_str().map(str::trim) {
            Some("") => Ok(None),
            Some(t) => Ok(Some(t.to_string())),
            None => Err(format!("'{key}' must be text in quotes")),
        },
    }
}

/// The folder of a dataset as a path template.
fn folder(name: &str, defaults: &ProjectDefaults) -> String {
    let dir = &defaults.dataset.dir;
    let dir = match dir.starts_with("${") || defaults.root.as_os_str().is_empty() {
        true => dir.clone(),
        false => crate::project_of(&defaults.root).join(dir).to_string_lossy().into_owned(),
    };
    format!("{dir}/${{sys.env}}/{}", name.replace('.', "/"))
}

/// Give a node with `dataset` its `uri`. `day` is the parameter that holds the business date.
pub(crate) fn fill_in_path(doc: &mut DocumentMut, day: Option<&str>, defaults: &ProjectDefaults) -> Result<(), String> {
    let ty = text(doc, "type")?.unwrap_or_default();
    let writes = ty == "sink.file";
    if !writes && ty != "source.file" {
        return Ok(());
    }
    let Some(name) = text(doc, "dataset")? else {
        return match ["dataset", "part", "date"].iter().find(|k| doc.contains_key(k)) {
            Some(&"dataset") if text(doc, "uri")?.is_some() => Ok(()),
            Some(&"dataset") => Err("'dataset' is not filled in".to_string()),
            Some(k) => Err(format!("'{k}' goes with 'dataset'")),
            None => Ok(()),
        };
    };
    if !is_name(&name) {
        return Err(format!("dataset = \"{name}\" must be a prefix and a name in lower-case letters, digits and _, such as \"risk.customer\""));
    }
    if text(doc, "uri")?.is_some() {
        return Err("give either 'uri' or 'dataset', not both".to_string());
    }
    if text(doc, "format")?.is_some_and(|f| f != "parquet") {
        return Err("a dataset is always a Parquet file; leave out 'format', or give a 'uri' for another format".to_string());
    }
    for key in ["connection", "command", "format_file", "query", "pages", "body", "soap"] {
        if doc.contains_key(key) {
            return Err(format!("'{key}' is not possible with 'dataset'; use 'uri' for files of other systems"));
        }
    }
    if text(doc, "commit_protocol")?.as_deref() == Some("direct") {
        return Err("commit_protocol = \"direct\" is not possible with 'dataset': its readers could get half a file".to_string());
    }
    let date = text(doc, "date")?;
    let part = text(doc, "part")?;
    if let Some(p) = part.as_deref().filter(|p| !p.contains("${") && !is_part(p)) {
        return Err(format!("part = \"{p}\" becomes the name of a file; use letters, digits, - and _"));
    }
    let today = day.map(|d| format!("${{param.{d}}}"));
    let at = match date.as_deref() {
        None => today.unwrap_or_else(|| LATEST.to_string()),
        Some(_) if writes => return Err("'date' is for reading; a dataset is written for the business date of the run".to_string()),
        Some("previous") => "${sys.prev_biz_date}".to_string(),
        Some(d) if d.starts_with("${") && d.ends_with('}') && d.matches("${").count() == 1 && !d.contains(':') => d.to_string(),
        Some(d) => match parse_day(d) {
            Some(d) => d.format("%Y%m%d").to_string(),
            None => return Err(format!("date = \"{d}\" must be \"previous\", a date such as \"2026-12-22\", or one parameter such as \"${{param.base_date}}\"")),
        },
    };
    let base = format!("{}/{at}", folder(&name, defaults));
    // A source without `part` takes the whole day, whether that is one file or several.
    let uri = match (&part, writes) {
        (Some(p), _) => format!("{base}/{p}.parquet"),
        (None, true) => format!("{base}.parquet"),
        (None, false) => base,
    };
    doc["uri"] = toml_edit::value(uri);
    doc["format"] = toml_edit::value("parquet");
    Ok(())
}

/// May this text be the name of a part?
pub fn is_part(p: &str) -> bool {
    p.starts_with(char::is_alphanumeric) && p.chars().all(|c| c.is_alphanumeric() || c == '-' || c == '_') && p != LATEST
}

/// Take the settings about the dataset out of a file node that [`fill_in_path`] has seen.
pub(crate) fn take_dataset(doc: &mut DocumentMut) -> Option<DatasetUse> {
    if !["source.file", "sink.file"].contains(&doc.get("type").and_then(Item::as_str)?) {
        return None;
    }
    let mut take = |key: &str| doc.remove(key).and_then(|v| v.as_str().map(|s| s.trim().to_string())).filter(|v| !v.is_empty());
    let (name, part, date) = (take("dataset"), take("part"), take("date"));
    Some(DatasetUse { name: name?, part, date, ..DatasetUse::default() })
}

/// The parameter with the business date, if a file has one.
pub(crate) fn day_param(fm: &Frontmatter) -> Option<String> {
    fm.params.iter().find(|p| p.name == "biz_date" && p.param_type == FieldType::Date).map(|p| p.name.clone())
}

/// A node that writes or reads a dataset, as found in the files of `pipelines/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetNode {
    /// Name of the file in `pipelines/`.
    pub file: String,
    pub pipeline: String,
    pub node: String,
    pub part: Option<String>,
    pub date: Option<String>,
    /// There is one copy for each business date.
    pub dated: bool,
}

#[derive(Debug, Clone, Default)]
pub struct DatasetNodes {
    pub writers: Vec<DatasetNode>,
    pub readers: Vec<DatasetNode>,
}

/// The nodes of one file in `pipelines/` as they are written, before it is compiled.
#[derive(Debug, Default)]
struct Outline {
    pipeline: String,
    /// It has a business date.
    dated: bool,
    nodes: Vec<OutlineNode>,
}

#[derive(Debug)]
struct OutlineNode {
    id: String,
    writes: bool,
    asset: Asset,
    part: Option<String>,
    date: Option<String>,
}

/// When the file was changed and its size, with what it holds.
type KnownOutline = (Option<SystemTime>, u64, Arc<Outline>);

/// Every pipeline is compared with all others, so the files are only read again when they change.
static OUTLINES: Mutex<BTreeMap<PathBuf, KnownOutline>> = Mutex::new(BTreeMap::new());

fn outlines(defaults: &ProjectDefaults) -> Vec<(String, Arc<Outline>)> {
    let dir = defaults.root.join("pipelines");
    let mut out = Vec::new();
    for file in pipeline_files(&dir) {
        let path = dir.join(&file);
        let Ok(meta) = fs::metadata(&path) else { continue };
        let now = (meta.modified().ok(), meta.len());
        let known = OUTLINES.lock().unwrap_or_else(|e| e.into_inner()).get(&path).filter(|k| (k.0, k.1) == now).map(|k| k.2.clone());
        let outline = known.unwrap_or_else(|| {
            let found = Arc::new(fs::read_to_string(&path).ok().and_then(|raw| outline(&raw, defaults)).unwrap_or_default());
            OUTLINES.lock().unwrap_or_else(|e| e.into_inner()).insert(path, (now.0, now.1, found.clone()));
            found
        });
        out.push((file, outline));
    }
    out
}

/// `None` for a file that cannot be read.
fn outline(raw: &str, defaults: &ProjectDefaults) -> Option<Outline> {
    let doc = parse_pipe_md(raw).ok()?;
    let fm = parse_frontmatter(&doc, defaults).ok()?;
    let mut nodes = Vec::new();
    for block in doc.blocks_of_kind(BlockKind::Node) {
        let get = |k: &str| block.doc.get(k).and_then(Item::as_str).map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        let ty = get("type").unwrap_or_default();
        let asset = match ty.as_str() {
            "sink.file" | "source.file" => match (get("dataset"), get("uri")) {
                (Some(name), _) => Asset::Dataset(name),
                (None, Some(uri)) => Asset::file(get("connection"), &uri),
                _ => continue,
            },
            "sink.db" | "source.db" => match (get("connection"), get("table")) {
                (Some(c), Some(t)) => Asset::table(&c, &t),
                _ => continue,
            },
            _ => continue,
        };
        nodes.push(OutlineNode { id: get("id").unwrap_or_default(), writes: ty.starts_with("sink"), asset, part: get("part"), date: get("date") });
    }
    Some(Outline { pipeline: fm.id().to_string(), dated: day_param(&fm).is_some(), nodes })
}

/// Who writes and reads each dataset of the project. Files that cannot be read are left out.
pub fn dataset_nodes(defaults: &ProjectDefaults) -> BTreeMap<String, DatasetNodes> {
    let mut out: BTreeMap<String, DatasetNodes> = BTreeMap::new();
    for (file, o) in outlines(defaults) {
        for n in &o.nodes {
            let Asset::Dataset(name) = &n.asset else { continue };
            let node = DatasetNode {
                file: file.clone(),
                pipeline: o.pipeline.clone(),
                node: n.id.clone(),
                part: n.part.clone(),
                date: n.date.clone(),
                dated: o.dated,
            };
            let all = out.entry(name.clone()).or_default();
            if n.writes { all.writers.push(node) } else { all.readers.push(node) }
        }
    }
    out
}

/// Personal data is marked where it is read first. Sources of what another pipeline writes, be it
/// a file or a table, take over the marks of that pipeline, and its columns for the dictionary.
pub(crate) fn take_over(ir: &mut PipelineIR, own: &[String]) {
    let mut sources: Vec<String> = ir.stages.iter().filter(|(_, s)| s.kind.is_source() && s.dataset.is_none()).map(|(id, _)| id.clone()).collect();
    if sources.is_empty() || ir.defaults.root.as_os_str().is_empty() {
        return;
    }
    sources.sort();
    let mut writers: BTreeMap<Asset, Vec<String>> = BTreeMap::new();
    for (file, o) in outlines(&ir.defaults) {
        if own.contains(&o.pipeline) {
            continue;
        }
        for n in o.nodes.iter().filter(|n| n.writes && !matches!(n.asset, Asset::Dataset(_))) {
            writers.entry(n.asset.clone()).or_default().push(file.clone());
        }
    }
    for id in sources {
        let node = &ir.stages[&id];
        let mut marked: BTreeSet<String> = BTreeSet::new();
        let mut columns = Vec::new();
        for (_, port) in Lineage::default().source(node).iter().filter(|(k, _)| !k.ends_with(".reject")) {
            let upstream = |place: &str| {
                let asset = match (Place::of(place), &node.kind) {
                    (Place::Table(t), StageKind::SourceDb { connection, .. }) => Some(Asset::table(connection, t)),
                    _ => Asset::of(node),
                };
                let files = asset.as_ref().and_then(|a| writers.get(a));
                asset.as_ref().zip(files).map(|(a, f)| known(a, f, &ir.defaults)).unwrap_or_default()
            };
            let pii = |place: &str| upstream(place).pii;
            for c in &port.columns {
                let raw = c.from.iter().filter(|(_, seen)| **seen == Seen::Raw);
                if raw.into_iter().any(|((place, name), _)| pii(place).iter().any(|p| p.eq_ignore_ascii_case(name))) {
                    marked.insert(c.name.clone());
                }
            }
            marked.extend(port.rest.iter().flat_map(|place| pii(place)));
            if let [place] = port.rest.as_slice() {
                columns = upstream(place).all;
            }
        }
        if !ir.defaults.pii_propagation {
            marked.clear();
        }
        let node = ir.stages.get_mut(&id).expect("taken from there");
        node.inherited_pii = marked.into_iter().collect();
        node.upstream_columns = columns;
    }
}

pub(crate) fn pipeline_files(dir: &Path) -> Vec<String> {
    let mut files: Vec<String> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".pipe.md"))
        .collect();
    files.sort();
    files
}

#[derive(Debug, Clone, Default)]
struct Known {
    columns: Vec<(String, Option<FieldType>)>,
    /// Also those that come from files and tables of other pipelines, as they are written.
    all: Vec<(String, Option<FieldType>)>,
    pii: Vec<String>,
}

thread_local! {
    /// What was found while one pipeline is compiled: its datasets come from pipelines that may
    /// read datasets themselves. `None`: being looked at now, further up.
    static FOUND: RefCell<HashMap<Asset, Option<Known>>> = RefCell::default();
}

/// Tell the sources what their datasets hold, and stop when names and dates do not fit together.
/// `own` are the ids of the pipeline and of the files it uses.
pub(crate) fn connect(ir: &mut PipelineIR, own: &[String]) -> Result<(), (String, String)> {
    let mut used: Vec<(String, bool)> = Vec::new();
    for (id, s) in &ir.stages {
        if s.dataset.is_some() {
            used.push((id.clone(), s.kind.is_sink()));
        }
    }
    if used.is_empty() {
        return Ok(());
    }
    used.sort();
    let all = dataset_nodes(&ir.defaults);
    let mut written: BTreeMap<(String, Option<String>), String> = BTreeMap::new();
    let mut plain: BTreeSet<String> = BTreeSet::new();
    for (id, sink) in used {
        let d = ir.stages[&id].dataset.clone().expect("chosen above");
        let writers = all.get(&d.name).map_or(&[][..], |n| &n.writers);
        if sink {
            if let Some(w) = writers.iter().find(|w| !own.contains(&w.pipeline)) {
                return Err((id, format!("dataset '{}' is written by '{}' (pipelines/{}) already; one dataset has one writer", d.name, w.pipeline, w.file)));
            }
            let twice = written.insert((d.name.clone(), d.part.clone()), id.clone());
            let whole = if d.part.is_none() { !plain.insert(d.name.clone()) } else { plain.contains(&d.name) };
            let mixed = written.keys().any(|(n, p)| *n == d.name && p.is_none() != d.part.is_none());
            if twice.is_some() || whole || mixed {
                return Err((id, format!("dataset '{}' is written twice here; give each its own 'part'", d.name)));
            }
            continue;
        }
        let dated = !matches!(&ir.stages[&id].kind, StageKind::SourceParquet { uri, .. } if uri.contains(&format!("/{LATEST}")));
        if !dated && d.date.is_none() && writers.iter().any(|w| w.dated) {
            return Err((
                id,
                format!("dataset '{}' has one copy for each business date and this pipeline has no biz_date; write which one in 'date', such as date = \"previous\"", d.name),
            ));
        }
        let known = known_dataset(&d.name, writers, &ir.defaults);
        if let Some(d) = ir.stages.get_mut(&id).and_then(|s| s.dataset.as_mut()) {
            (d.columns, d.pii) = (known.columns, known.pii);
        }
    }
    Ok(())
}

/// Columns with personal data, as far as the pipelines that write the dataset tell.
pub fn known_pii(name: &str, writers: &[DatasetNode], defaults: &ProjectDefaults) -> Vec<String> {
    known_dataset(name, writers, defaults).pii
}

fn known_dataset(name: &str, writers: &[DatasetNode], defaults: &ProjectDefaults) -> Known {
    let mut files: Vec<String> = writers.iter().map(|w| w.file.clone()).collect();
    files.dedup();
    known(&Asset::Dataset(name.to_string()), &files, defaults)
}

/// `files` in `pipelines/` write it.
fn known(asset: &Asset, files: &[String], defaults: &ProjectDefaults) -> Known {
    let (before, first) = FOUND.with_borrow_mut(|f| {
        let first = f.is_empty();
        let before = f.get(asset).cloned();
        if before.is_none() {
            f.insert(asset.clone(), None);
        }
        (before, first)
    });
    if let Some(k) = before {
        return k.unwrap_or_default();
    }
    let mut out = Known::default();
    for file in files {
        let raw = fs::read_to_string(defaults.root.join("pipelines").join(file)).unwrap_or_default();
        let Some(ir) = parse_pipe_md(&raw).ok().and_then(|d| crate::compile_pipeline(&d, defaults).ok()) else { continue };
        let writes = |s: &&crate::StageNode| s.kind.is_sink() && Asset::of(s).as_ref() == Some(asset);
        let mut sinks: Vec<_> = ir.stages.values().filter(writes).collect();
        sinks.sort_by_key(|s| &s.id);
        let (columns, across, pii) = (lineage(&ir), lineage_across(&ir), analyze_pii_lineage(&ir));
        for s in sinks {
            let input = s.kind.sink_input().unwrap_or_default();
            for c in pii.columns_for(&s.id) {
                if !out.pii.contains(&c) {
                    out.pii.push(c);
                }
            }
            let sure = |p: &&Port| p.is_complete() && !p.columns.iter().any(|c| c.nameless);
            if let (true, Some(p)) = (out.columns.is_empty(), columns.get(input).filter(sure)) {
                out.columns = p.columns.iter().map(|c| (c.name.clone(), c.kind.clone())).collect();
                out.columns.sort_by(|a, b| a.0.cmp(&b.0));
            }
            for c in across.get(input).filter(sure).into_iter().flat_map(|p| &p.columns) {
                if !out.all.iter().any(|(n, _)| n.eq_ignore_ascii_case(&c.name)) {
                    out.all.push((c.name.clone(), c.kind.clone()));
                }
            }
        }
    }
    out.pii.sort();
    FOUND.with_borrow_mut(|f| match first {
        true => f.clear(),
        false => {
            f.insert(asset.clone(), Some(out.clone()));
        }
    });
    out
}
