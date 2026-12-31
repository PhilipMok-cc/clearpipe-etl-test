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

use crate::calendar::DayWord;
use crate::compiler::{parse_frontmatter, Frontmatter, PipelineIR, StageKind};
use crate::dates::parse_day;
use crate::dictionary::Asset;
use crate::lineage::{lineage, lineage_across, Lineage, Place, Port};
use crate::defaults::ProjectDefaults;
use crate::params::ParamFrom;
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
    /// `[dataset.risk]`: what is different for the datasets with one prefix.
    pub own: BTreeMap<String, OwnSettings>,
}

/// What is `None` is as for all datasets.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OwnSettings {
    pub dir: Option<String>,
    pub keep: Option<Option<u32>>,
}

/// Where datasets are when nobody says it.
pub const DIR: &str = "datasets";
/// `keep` for datasets of which nothing is deleted.
const FOREVER: &str = "forever";

impl Default for DatasetSettings {
    fn default() -> Self {
        Self { dir: DIR.to_string(), keep: None, own: BTreeMap::new() }
    }
}

impl DatasetSettings {
    pub(crate) fn read(doc: &DocumentMut) -> Result<Self, String> {
        let mut out = Self::default();
        let Some(item) = doc.get("dataset") else { return Ok(out) };
        let table = item.as_table_like().ok_or("[dataset] must be a table")?;
        for (key, value) in table.iter() {
            if let Some(own) = value.as_table_like() {
                if !is_word(key) {
                    return Err(format!("[dataset.{key}] must have the prefix of datasets as its name: lower-case letters, digits and _"));
                }
                out.own.insert(key.to_string(), OwnSettings::read(own.iter(), &format!("[dataset.{key}]"))?);
            }
        }
        let all = OwnSettings::read(table.iter().filter(|(_, v)| !v.is_table_like()), "[dataset]")?;
        out.dir = all.dir.unwrap_or(out.dir);
        out.keep = all.keep.flatten();
        Ok(out)
    }

    /// `name` is a dataset, `risk.customer`, or only its prefix.
    fn own(&self, name: &str) -> Option<&OwnSettings> {
        self.own.get(name.split('.').next().unwrap_or_default())
    }

    pub fn dir_of(&self, name: &str) -> &str {
        self.own(name).and_then(|o| o.dir.as_deref()).unwrap_or(&self.dir)
    }

    pub fn keep_of(&self, name: &str) -> Option<u32> {
        self.own(name).and_then(|o| o.keep).unwrap_or(self.keep)
    }

    /// Every folder that is written down.
    pub fn dirs(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.dir.as_str()).chain(self.own.values().filter_map(|o| o.dir.as_deref()))
    }
}

impl OwnSettings {
    fn read<'a>(settings: impl Iterator<Item = (&'a str, &'a Item)>, at: &str) -> Result<Self, String> {
        let mut out = Self::default();
        for (key, value) in settings {
            match (key, value.as_str().map(str::trim)) {
                ("dir", Some(dir)) if !dir.trim_end_matches('/').is_empty() => out.dir = Some(dir.trim_end_matches('/').to_string()),
                ("dir", _) => return Err(format!("{at} dir must be the path of a folder in quotes")),
                ("keep", Some(FOREVER)) => out.keep = Some(None),
                ("keep", text) => {
                    let days = text.and_then(|t| t.strip_suffix('d')).and_then(|n| n.trim().parse().ok()).filter(|n| *n > 0);
                    out.keep = Some(Some(days.ok_or(format!("{at} keep must be a number of days, such as \"90d\", or \"forever\""))?));
                }
                (other, _) => return Err(format!("{at} has no setting '{other}'; it has: dir, keep")),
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
    name.split_once('.').is_some_and(|(a, b)| is_word(a) && is_word(b))
}

fn is_word(w: &str) -> bool {
    w.starts_with(|c: char| c.is_ascii_lowercase()) && w.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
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
    let dir = defaults.dataset.dir_of(name);
    let dir = match dir.starts_with("${") || defaults.root.as_os_str().is_empty() {
        true => dir.to_string(),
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
    if doc.contains_key("format_file") {
        return Err(format!("leave out 'format_file': a file in formats/ with dataset = \"{name}\" holds the rules of the dataset, for every pipeline that reads it"));
    }
    for key in ["connection", "command", "query", "pages", "body", "soap"] {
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
        Some(d) if d.starts_with("${") && d.ends_with('}') && d.matches("${").count() == 1 && !d.contains(':') => d.to_string(),
        Some(d) => match (DayWord::parse(d), parse_day(d)) {
            (Some(word), _) => format!("${{sys.{}}}", word.key()),
            (None, Some(d)) => d.format("%Y%m%d").to_string(),
            (None, None) => {
                let words = DayWord::EXAMPLES;
                return Err(format!("date = \"{d}\" must be {words}, a date such as \"2026-12-22\", or one parameter such as \"${{param.base_date}}\""));
            }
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

/// `from = "state.load_orders.last_ts"` of a parameter, and its `part`.
pub(crate) fn param_from(settings: &toml_edit::Table) -> Result<Option<ParamFrom>, String> {
    let text = |key: &str| match settings.get(key) {
        None => Ok(None),
        Some(v) => v.as_str().map(|t| Some(t.trim().to_string())).ok_or(format!("'{key}' must be text in quotes")),
    };
    let part = text("part")?;
    let Some(from) = text("from")? else {
        return if part.is_some() { Err("'part' goes with 'from'".to_string()) } else { Ok(None) };
    };
    let Some((dataset, column)) = from.rsplit_once('.').filter(|(d, c)| is_name(d) && !c.trim().is_empty()) else {
        return Err(format!("from = \"{from}\" must be a dataset and one of its columns, such as \"state.load_orders.last_ts\""));
    };
    if let Some(p) = part.as_deref().filter(|p| !p.contains("${") && !is_part(p)) {
        return Err(format!("part = \"{p}\" becomes the name of a file; use letters, digits, - and _"));
    }
    Ok(Some(ParamFrom { dataset: dataset.to_string(), column: column.to_string(), part, day: "biz_date".to_string() }))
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
    for (p, from) in fm.params.iter().filter_map(|p| Some((p, p.from.as_ref()?))) {
        let asset = Asset::Dataset(from.dataset.clone());
        nodes.push(OutlineNode { id: format!("params.{}", p.name), writes: false, asset, part: from.part.clone(), date: Some("previous".to_string()) });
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

/// The files in `pipelines/` with a node that reads `asset`.
pub fn readers_of(asset: &Asset, defaults: &ProjectDefaults) -> Vec<String> {
    let reads = |o: &Outline| o.nodes.iter().any(|n| !n.writes && n.asset == *asset);
    outlines(defaults).into_iter().filter(|(_, o)| reads(o)).map(|(file, _)| file).collect()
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
            let ask = |place: &str| {
                let asset = match (Place::of(place), &node.kind) {
                    (Place::Table(t), StageKind::SourceDb { connection, .. }) => Some(Asset::table(connection, t)),
                    _ => Asset::of(node),
                };
                let files = asset.as_ref().and_then(|a| writers.get(a));
                asset.as_ref().zip(files).map(|(a, f)| known(a, f, &ir.defaults)).unwrap_or_default()
            };
            // A wide table asks about one place for each of its columns.
            let asked: RefCell<HashMap<String, Arc<Known>>> = RefCell::default();
            let upstream = |place: &str| {
                let before = asked.borrow().get(place).cloned();
                before.unwrap_or_else(|| {
                    let k = ask(place);
                    asked.borrow_mut().insert(place.to_string(), k.clone());
                    k
                })
            };
            for c in &port.columns {
                let raw = c.from.iter().filter(|(_, seen)| **seen == Seen::Raw);
                if raw.into_iter().any(|((place, name), _)| upstream(place).pii.iter().any(|p| p.eq_ignore_ascii_case(name))) {
                    marked.insert(c.name.clone());
                }
            }
            marked.extend(port.rest.iter().flat_map(|place| upstream(place).pii.clone()));
            if let [place] = port.rest.as_slice() {
                columns = upstream(place).all.clone();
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

#[derive(Debug, Clone, Default, PartialEq)]
struct Known {
    columns: Vec<(String, Option<FieldType>)>,
    /// Also those that come from files and tables of other pipelines, as they are written.
    all: Vec<(String, Option<FieldType>)>,
    pii: Vec<String>,
}

/// An asset, the files that write it, and what was said about it.
type Question = (Asset, Vec<String>, Arc<Known>);

/// What compiling the writers of an asset gave. It depends on nothing but the answers that they were
/// given about the assets that they read, so the same answers in the same order give it again.
/// In a circle the answers depend on where the walk began; without this, every walk around it
/// compiled every pipeline in it once more.
#[derive(Clone)]
struct Worked {
    asked: Vec<Question>,
    gave: Arc<Known>,
}

thread_local! {
    /// What was found while one pipeline is compiled: its datasets come from pipelines that may
    /// read datasets themselves. `None`: being looked at now, further up. The flag says that the
    /// answer does not depend on where the walk began, so that it holds for other questions too.
    static FOUND: RefCell<HashMap<Asset, Option<(Arc<Known>, bool)>>> = RefCell::default();
    /// How many questions are being answered, one inside the other.
    static ASKING: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// An answer that depends on where the walk began was used since this was last set to false.
    static UNSURE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The questions that each answer being worked out has asked so far, the outermost first.
    static ASKED: RefCell<Vec<Vec<Question>>> = RefCell::default();
    /// See [`Worked`].
    static WORKED: RefCell<HashMap<Asset, Vec<Worked>>> = RefCell::default();
    /// How many callers want the answers kept: see [`remember`].
    static KEEPING: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Do `work`, which compiles many pipelines of one project, and keep what is found out about the
/// pipelines above them until it is done. Without this, each pipeline of a chain compiles the whole
/// chain above it again: for a list of 100 pipelines in a row that was a second, now it is a few
/// milliseconds. The files must not change meanwhile, so `work` must not wait for anything.
pub fn remember<T>(work: impl FnOnce() -> T) -> T {
    let _keep = Keep::new();
    work()
}

/// As long as one of these lives, the answers are kept: see [`remember`].
pub(crate) struct Keep(());

impl Keep {
    pub(crate) fn new() -> Self {
        KEEPING.set(KEEPING.get() + 1);
        Self(())
    }
}

impl Drop for Keep {
    fn drop(&mut self) {
        if KEEPING.replace(KEEPING.get() - 1) == 1 && ASKING.get() == 0 {
            FOUND.with_borrow_mut(HashMap::clear);
            WORKED.with_borrow_mut(HashMap::clear);
        }
    }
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
            (d.columns, d.pii) = (known.columns.clone(), known.pii.clone());
        }
    }
    Ok(())
}

/// Columns with personal data, as far as the pipelines that write the dataset tell.
pub fn known_pii(name: &str, writers: &[DatasetNode], defaults: &ProjectDefaults) -> Vec<String> {
    known_dataset(name, writers, defaults).pii.clone()
}

/// All columns, where the pipelines that write the dataset tell them; otherwise none.
pub fn known_columns(name: &str, writers: &[DatasetNode], defaults: &ProjectDefaults) -> Vec<(String, Option<FieldType>)> {
    known_dataset(name, writers, defaults).columns.clone()
}

fn known_dataset(name: &str, writers: &[DatasetNode], defaults: &ProjectDefaults) -> Arc<Known> {
    let mut files: Vec<String> = writers.iter().map(|w| w.file.clone()).collect();
    files.dedup();
    known(&Asset::Dataset(name.to_string()), &files, defaults)
}

/// `files` in `pipelines/` write it.
fn known(asset: &Asset, files: &[String], defaults: &ProjectDefaults) -> Arc<Known> {
    let answer = answer(asset, files, defaults);
    ASKED.with_borrow_mut(|a| {
        if let Some(a) = a.last_mut() {
            // Asked again meanwhile, it is the same.
            if !a.iter().any(|q| q.0 == *asset) {
                a.push((asset.clone(), files.to_vec(), answer.clone()));
            }
        }
    });
    answer
}

fn answer(asset: &Asset, files: &[String], defaults: &ProjectDefaults) -> Arc<Known> {
    let before = FOUND.with_borrow_mut(|f| {
        let before = f.get(asset).cloned();
        if before.is_none() {
            f.insert(asset.clone(), None);
        }
        before
    });
    if let Some(k) = before {
        // Pipelines that read each other in a circle: what is known of one depends on where the
        // walk began, and so does everything that is worked out from it.
        if !matches!(k, Some((_, true))) {
            UNSURE.set(true);
        }
        return k.map(|k| k.0).unwrap_or_default();
    }
    /// The count goes down also when compiling panics.
    struct Asked;
    impl Drop for Asked {
        fn drop(&mut self) {
            ASKING.set(ASKING.get() - 1);
            ASKED.with_borrow_mut(Vec::pop);
        }
    }
    ASKING.set(ASKING.get() + 1);
    ASKED.with_borrow_mut(|a| a.push(Vec::new()));
    let asked = Asked;
    let unsure_before = UNSURE.replace(false);
    let out = worked_before(asset, defaults).unwrap_or_else(|| {
        let gave = Arc::new(work_out(asset, files, defaults));
        let asked = ASKED.with_borrow(|a| a.last().cloned()).unwrap_or_default();
        WORKED.with_borrow_mut(|w| w.entry(asset.clone()).or_default().push(Worked { asked, gave: gave.clone() }));
        gave
    });
    drop(asked);
    let sure = !UNSURE.get();
    UNSURE.set(unsure_before || !sure);
    FOUND.with_borrow_mut(|f| {
        f.insert(asset.clone(), Some((out.clone(), sure)));
        // The outermost question is answered. Without a caller that keeps them, the answers go; with
        // one, those stay that hold wherever the walk begins.
        if ASKING.get() == 0 {
            match KEEPING.get() {
                0 => {
                    f.clear();
                    WORKED.with_borrow_mut(HashMap::clear);
                }
                _ => f.retain(|_, k| matches!(k, Some((_, true)))),
            }
        }
    });
    out
}

/// What the writers of `asset` gave before, if they get the same answers now. The questions are
/// asked again, which is what compiling would do: up to the first other answer they are the same.
fn worked_before(asset: &Asset, defaults: &ProjectDefaults) -> Option<Arc<Known>> {
    let all = WORKED.with_borrow(|w| w.get(asset).cloned())?;
    let same = |(asset, files, said): &Question| {
        let now = known(asset, files, defaults);
        Arc::ptr_eq(&now, said) || now == *said
    };
    all.iter().find(|w| w.asked.iter().all(same)).map(|w| w.gave.clone())
}

fn work_out(asset: &Asset, files: &[String], defaults: &ProjectDefaults) -> Known {
    let mut out = Known::default();
    for file in files {
        let raw = fs::read_to_string(defaults.root.join("pipelines").join(file)).unwrap_or_default();
        let Some((ir, _)) = parse_pipe_md(&raw).ok().and_then(|d| crate::compiler::compile_to_follow(&d, defaults).ok()) else { continue };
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
    out
}
