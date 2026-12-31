//! The data dictionary of a project: every table and file that its pipelines write, with where each
//! column comes from in the end, through as many pipelines as it takes.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;

use pipemd::parse_pipe_md;

use crate::compiler::{compile_to_follow, PipelineIR, StageKind, StageNode};
use crate::dataset::pipeline_files;
use crate::lineage::{lineage_across, table_place, Column, Lineage, Place, Port};
use crate::defaults::ProjectDefaults;
use crate::sql_columns::{script_writes, Relation, Seen};

/// Something that pipelines write or read, by which two of them can be connected. Paths and tables
/// are as written, so `${env.out_dir}/a.csv` is the same file in every pipeline.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Asset {
    Table { connection: String, name: String },
    File { connection: Option<String>, path: String },
    Dataset(String),
}

impl Asset {
    /// What a source reads or a sink writes. A query names its tables itself.
    pub fn of(node: &StageNode) -> Option<Self> {
        if let Some(d) = &node.dataset {
            return Some(Self::Dataset(d.name.clone()));
        }
        match &node.kind {
            StageKind::SourceDb { connection, table: Some(t), .. } | StageKind::SinkDb { connection, table: t, .. } => Some(Self::table(connection, t)),
            StageKind::SourceDb { .. } | StageKind::ExecDb { .. } => None,
            k if k.is_source() || k.is_sink() || matches!(k, StageKind::TransformScd2 { .. }) => {
                Some(Self::file(node.remote.as_ref().map(|r| r.connection.clone()), node.path_templates().first()?))
            }
            _ => None,
        }
    }

    pub fn file(connection: Option<String>, uri: &str) -> Self {
        Self::File { connection, path: uri.trim_start_matches("./").to_string() }
    }

    pub fn table(connection: &str, name: &str) -> Self {
        // Databases take names without quotes in any case.
        let name = if name.contains(['"', '`', '[']) { name.to_string() } else { name.to_lowercase() };
        Self::Table { connection: connection.to_string(), name }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Table { name, .. } | Self::Dataset(name) => name,
            Self::File { path, .. } => path,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Table { .. } => "table",
            Self::File { .. } => "file",
            Self::Dataset(_) => "dataset",
        }
    }

    pub fn connection(&self) -> Option<&str> {
        match self {
            Self::Table { connection, .. } => Some(connection),
            Self::File { connection, .. } => connection.as_deref(),
            Self::Dataset(_) => None,
        }
    }
}

/// `pipeline` and `node`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct At {
    pub pipeline: String,
    pub node: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Personal {
    #[default]
    No,
    Masked,
    Yes,
}

/// A column of an [`Asset`] that this project only reads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Origin {
    pub asset: Asset,
    pub column: String,
}

#[derive(Debug, Clone, Default)]
pub struct Entry {
    pub name: String,
    /// Such as `decimal(18, 2)`; empty where it is not known.
    pub kind: String,
    pub note: String,
    pub origins: BTreeSet<Origin>,
    /// Formulas on the way, the last one first.
    pub steps: Vec<(At, String)>,
    /// What it is called in files, tables and datasets between two pipelines, the last one first.
    pub via: Vec<Origin>,
    pub unclear: Vec<String>,
    pub personal: Personal,
}

/// A table, file or dataset that the project writes.
#[derive(Debug, Clone)]
pub struct Output {
    pub asset: Asset,
    pub writers: Vec<At>,
    pub readers: Vec<At>,
    pub columns: Vec<Entry>,
    /// Why there may be more columns, or others.
    pub open: Vec<String>,
}

/// A table or file that the project reads and does not write.
#[derive(Debug, Clone)]
pub struct Input {
    pub asset: Asset,
    pub readers: Vec<At>,
    pub columns: Vec<Entry>,
}

/// What a run really read and wrote, where the pipeline alone does not tell.
#[derive(Debug, Clone, Default)]
pub struct Observed {
    pub at_read: Vec<(At, String)>,
    pub at_write: Vec<(At, String)>,
}

#[derive(Debug, Clone, Default)]
pub struct Dictionary {
    pub outputs: Vec<Output>,
    pub inputs: Vec<Input>,
    /// What nobody can look into, such as a stored procedure, and pipelines with errors.
    pub unclear: Vec<(At, String)>,
}

struct Flow {
    ir: PipelineIR,
    lineage: Lineage,
    /// Types that only the engine can work out, for `node` or `node.output` and column.
    types: HashMap<String, HashMap<String, String>>,
}

/// One place that writes an asset.
struct Writer {
    at: At,
    /// In the lineage of its pipeline.
    port: String,
}

/// The pipelines of a project with all their columns.
pub struct Project {
    flows: BTreeMap<String, Flow>,
    writers: BTreeMap<Asset, Vec<Writer>>,
    readers: BTreeMap<Asset, Vec<At>>,
    /// Sources whose asset another pipeline was seen to write under another text.
    linked: BTreeMap<At, Asset>,
    unclear: Vec<(At, String)>,
}

/// The columns that were followed for one entry, each with how much of its value still comes through.
type Followed = HashMap<(String, String, String), Seen>;

impl Project {
    /// Every pipeline of the project. Those with errors are told in [`Dictionary::unclear`].
    pub fn load(defaults: &ProjectDefaults) -> Self {
        crate::dataset::remember(|| Self::read(defaults))
    }

    fn read(defaults: &ProjectDefaults) -> Self {
        let mut out = Self { flows: BTreeMap::new(), writers: BTreeMap::new(), readers: BTreeMap::new(), linked: BTreeMap::new(), unclear: Vec::new() };
        for file in pipeline_files(&defaults.root.join("pipelines")) {
            let at = |node: &str| At { pipeline: file.trim_end_matches(".pipe.md").to_string(), node: node.to_string() };
            let raw = match fs::read_to_string(defaults.root.join("pipelines").join(&file)) {
                Ok(r) => r,
                Err(e) => {
                    out.unclear.push((at(""), format!("the pipeline cannot be read: {e}")));
                    continue;
                }
            };
            let ir = parse_pipe_md(&raw).map_err(|e| e.to_string()).and_then(|d| compile_to_follow(&d, defaults).map_err(|e| e.to_string()));
            match ir {
                // A file for `type = "subflow"` is part of the pipelines that use it.
                Ok((ir, _)) if ir.stages.values().any(|s| matches!(s.kind, StageKind::FlowInput { .. })) => {}
                Ok((ir, open)) => {
                    for t in open {
                        out.unclear.push((at(&t.node.unwrap_or_default()), format!("unfinished, so the pipeline does not run yet: {}", t.text)));
                    }
                    out.add(ir);
                }
                Err(e) => out.unclear.push((at(""), format!("the pipeline has an error and is left out: {}", e.lines().next().unwrap_or_default()))),
            }
        }
        out
    }

    pub fn pipelines(&self) -> impl Iterator<Item = &PipelineIR> {
        self.flows.values().map(|f| &f.ir)
    }

    /// Types that the engine found for the outputs of a pipeline.
    pub fn set_types(&mut self, pipeline: &str, types: HashMap<String, HashMap<String, String>>) {
        if let Some(f) = self.flows.get_mut(pipeline) {
            f.types = types;
        }
    }

    fn add(&mut self, ir: PipelineIR) {
        let mut lineage = lineage_across(&ir);
        let id = ir.id.clone();
        let at = |node: &str| At { pipeline: id.clone(), node: node.to_string() };
        for (p, from) in ir.params.iter().filter_map(|p| Some((p, p.from.as_ref()?))) {
            self.readers.entry(Asset::Dataset(from.dataset.clone())).or_default().push(at(&format!("params.{}", p.name)));
        }
        for node_id in &ir.topo_order {
            let node = &ir.stages[node_id];
            if let Some(asset) = Asset::of(node) {
                if node.kind.is_source() {
                    self.readers.entry(asset).or_default().push(at(node_id));
                } else {
                    self.writers.entry(asset).or_default().push(Writer { at: at(node_id), port: node_id.clone() });
                }
            }
            for (setting, connection, sql) in scripts(node) {
                let outside = |t: &str| Relation { rest: vec![table_place(t)], ..Relation::default() };
                for (n, text) in sql.iter().enumerate() {
                    let (writes, unclear) = script_writes(text, &outside);
                    for u in unclear {
                        self.unclear.push((at(node_id), format!("{setting}: cannot be followed: {u}")));
                    }
                    for (m, w) in writes.into_iter().enumerate() {
                        // The script gets a place of its own in the lineage, as if it were a node.
                        let port = format!("{node_id}.{setting}.{n}.{m}");
                        for (_, t) in w.gives.columns.iter().flat_map(|c| &c.from).map(|((t, _), s)| (s, t)) {
                            if let Place::Table(t) = Place::of(t) {
                                let readers = self.readers.entry(Asset::table(connection, t)).or_default();
                                if !readers.contains(&at(node_id)) {
                                    readers.push(at(node_id));
                                }
                            }
                        }
                        lineage.ports.insert(port.clone(), Port::of(w.gives));
                        self.writers.entry(Asset::table(connection, &w.table)).or_default().push(Writer { at: at(node_id), port });
                    }
                }
            }
            if let StageKind::SourceDb { connection, table: None, .. } = &node.kind {
                let port = lineage.get(node_id).cloned().unwrap_or_default();
                let places = port.columns.iter().flat_map(|c| c.from.keys().map(|(t, _)| t)).chain(&port.rest);
                for t in places.filter_map(|p| if let Place::Table(t) = Place::of(p) { Some(t) } else { None }) {
                    let readers = self.readers.entry(Asset::table(connection, t)).or_default();
                    if !readers.contains(&at(node_id)) {
                        readers.push(at(node_id));
                    }
                }
            }
            if node.command.is_some() {
                self.unclear.push((at(node_id), format!("the script '{}' may change the file", node.command.as_ref().map_or("", |c| c.command[0].as_str()))));
            }
        }
        self.flows.insert(ir.id.clone(), Flow { ir, lineage, types: HashMap::new() });
    }

    /// Connect a source with the pipeline that was seen to write what it was seen to read.
    pub fn link(&mut self, seen: &Observed) {
        let mut written: HashMap<&str, &At> = HashMap::new();
        for (at, name) in &seen.at_write {
            written.insert(name, at);
        }
        for (reader, name) in &seen.at_read {
            let Some(writer) = written.get(name.as_str()) else { continue };
            let Some(node) = self.flows.get(&reader.pipeline).and_then(|f| f.ir.stages.get(&reader.node)) else { continue };
            if Asset::of(node).is_some_and(|a| self.writers.contains_key(&a)) {
                continue;
            }
            let found = self.writers.iter().find_map(|(a, w)| Some((a.clone(), w.iter().find(|w| w.at == **writer)?.port.clone())));
            if let Some((a, port)) = found {
                let own = Asset::of(node);
                let given = self.flows.get(&writer.pipeline).and_then(|f| f.lineage.get(&port)).filter(|p| p.is_complete());
                let given: Vec<_> = given.into_iter().flat_map(|p| &p.columns).map(|c| (c.name.clone(), c.kind.clone())).collect();
                if let Some(f) = self.flows.get_mut(&reader.pipeline) {
                    f.ir.stages.get_mut(&reader.node).expect("looked up above").upstream_columns = given;
                    // Scripts have places of their own, which stay.
                    let before = std::mem::replace(&mut f.lineage, lineage_across(&f.ir));
                    for (k, p) in before.ports {
                        f.lineage.ports.entry(k).or_insert(p);
                    }
                }
                self.readers.entry(a.clone()).or_default().push(reader.clone());
                if let Some(own) = own {
                    if let Some(all) = self.readers.get_mut(&own) {
                        all.retain(|r| r != reader);
                    }
                }
                self.linked.insert(reader.clone(), a);
            }
        }
        self.readers.retain(|_, r| !r.is_empty());
        self.readers.values_mut().for_each(|r| {
            r.sort();
            r.dedup();
        });
    }

    /// Columns that any pipeline marks as personal data where it reads them. The others may have
    /// forgotten to, and the data is the same.
    fn marked(&self) -> BTreeSet<(Asset, String)> {
        let mut out = BTreeSet::new();
        for (asset, readers) in &self.readers {
            for r in readers {
                for c in self.source_columns(r).filter(|c| c.pii) {
                    let own = c.from.keys().filter(|(place, _)| self.asset_of(r, place).as_ref() == Some(asset));
                    out.extend(own.map(|(_, name)| (asset.clone(), name.to_lowercase())));
                }
            }
        }
        out
    }

    /// The columns that a source, or the script of another node, gives.
    fn source_columns<'a>(&'a self, r: &'a At) -> impl Iterator<Item = &'a Column> {
        let ports = self.flows.get(&r.pipeline).into_iter().flat_map(|f| &f.lineage.ports);
        let own = |k: &str| k.strip_prefix(r.node.as_str()).is_some_and(|x| x.is_empty() || x.starts_with('.')) && !k.ends_with(".reject");
        ports.filter(move |(k, _)| own(k)).flat_map(|(_, p)| &p.columns)
    }

    pub fn dictionary(&self) -> Dictionary {
        let marked = self.marked();
        let mut out = Dictionary { unclear: self.unclear.clone(), ..Dictionary::default() };
        for (asset, writers) in &self.writers {
            let mut columns: Vec<Entry> = Vec::new();
            let mut open: Vec<String> = Vec::new();
            for w in writers {
                let flow = &self.flows[&w.at.pipeline];
                let Some(port) = flow.lineage.get(&w.port) else { continue };
                if let Some(u) = &port.unclear {
                    open.push(format!("{u} ({})", w.at.pipeline));
                }
                for place in &port.rest {
                    open.push(format!("and the other columns of {} ({})", self.far_end(&w.at.pipeline, &w.port, place), w.at.pipeline));
                }
                for c in &port.columns {
                    let e = match columns.iter_mut().find(|e| e.name.eq_ignore_ascii_case(&c.name)) {
                        Some(e) => e,
                        None => {
                            columns.push(Entry { name: c.name.clone(), ..Entry::default() });
                            columns.last_mut().expect("just added")
                        }
                    };
                    self.follow(asset, &w.at.pipeline, &w.port, &c.name, Seen::Raw, &marked, &mut Followed::new(), e);
                    if e.kind.is_empty() {
                        e.kind = self.kind(&w.at.pipeline, &w.port, &c.name);
                    }
                    if e.note.is_empty() {
                        e.note = self.note(&w.at.pipeline, &w.port, &c.name, &mut HashSet::new());
                    }
                }
            }
            open.sort();
            open.dedup();
            let mut at: Vec<At> = writers.iter().map(|w| w.at.clone()).collect();
            at.sort();
            at.dedup();
            out.outputs.push(Output { asset: asset.clone(), writers: at, readers: self.readers.get(asset).cloned().unwrap_or_default(), columns, open });
        }
        for (asset, readers) in &self.readers {
            if self.writers.contains_key(asset) {
                continue;
            }
            let mut columns: BTreeMap<String, Entry> = BTreeMap::new();
            for r in readers {
                for c in self.source_columns(r) {
                    for (_, name) in c.from.keys().filter(|(place, _)| self.asset_of(r, place).as_ref() == Some(asset)) {
                        let e = columns.entry(name.to_lowercase()).or_insert_with(|| Entry { name: name.clone(), ..Entry::default() });
                        if c.how.is_none() || c.from.len() == 1 {
                            if e.kind.is_empty() {
                                e.kind = c.kind.as_ref().map(|k| k.to_string()).unwrap_or_default();
                            }
                            if e.note.is_empty() {
                                e.note = c.note.clone();
                            }
                        }
                        if c.pii {
                            e.personal = Personal::Yes;
                        }
                    }
                }
            }
            // Columns that are only used under their own names, further on.
            for o in out.outputs.iter().flat_map(|o| &o.columns).flat_map(|c| &c.origins).filter(|o| o.asset == *asset) {
                columns.entry(o.column.to_lowercase()).or_insert_with(|| Entry { name: o.column.clone(), ..Entry::default() });
            }
            out.inputs.push(Input { asset: asset.clone(), readers: readers.clone(), columns: columns.into_values().collect() });
        }
        out.unclear.sort();
        out.unclear.dedup();
        out
    }

    fn asset_of(&self, reader: &At, place: &str) -> Option<Asset> {
        let node = self.flows.get(&reader.pipeline)?.ir.stages.get(&reader.node)?;
        match (Place::of(place), &node.kind) {
            (Place::File, _) => self.linked.get(reader).cloned().or_else(|| Asset::of(node)),
            (Place::Table(t), StageKind::SourceDb { connection, table, .. }) => {
                let linked = self.linked.get(reader).filter(|_| table.is_some());
                Some(linked.cloned().unwrap_or_else(|| Asset::table(connection, t)))
            }
            (Place::Table(t), StageKind::ExecDb { connection, .. } | StageKind::SinkDb { connection, .. }) => Some(Asset::table(connection, t)),
            _ => None,
        }
    }

    /// The table or file from which columns pass that no pipeline names.
    fn far_end(&self, pipeline: &str, port: &str, place: &str) -> String {
        let (mut port, mut place) = (port.to_string(), place.to_string());
        for _ in 0..100 {
            let Place::Port(p) = Place::of(&place) else { break };
            let Some(next) = self.flows[pipeline].lineage.get(p).and_then(|p| p.rest.first()) else { return p.to_string() };
            (port, place) = (p.to_string(), next.clone());
        }
        let node = port.split('.').next().unwrap_or(&port).to_string();
        let asset = self.asset_of(&At { pipeline: pipeline.to_string(), node: node.clone() }, &place);
        asset.map_or(node, |a| a.name().to_string())
    }

    fn follow(&self, start: &Asset, pipeline: &str, port: &str, column: &str, state: Seen, marked: &BTreeSet<(Asset, String)>, done: &mut Followed, out: &mut Entry) {
        let Some(flow) = self.flows.get(pipeline) else { return };
        // Pipelines may read each other in a circle, and many ways may lead to one column. Once is
        // enough, unless more of the value comes through this time.
        let here = (pipeline.to_string(), port.to_string(), column.to_lowercase());
        if done.get(&here).is_some_and(|before| *before >= state) {
            return;
        }
        done.insert(here, state);
        let t = flow.lineage.trace(port, column);
        for (node, how) in t.steps {
            let step = (At { pipeline: pipeline.to_string(), node }, how);
            if !out.steps.contains(&step) {
                out.steps.push(step);
            }
        }
        for u in t.unclear {
            let u = format!("{u} ({pipeline})");
            if !out.unclear.contains(&u) {
                out.unclear.push(u);
            }
        }
        for (root, (seen, pii)) in t.roots {
            let reader = At { pipeline: pipeline.to_string(), node: root.node.clone() };
            let Some(asset) = self.asset_of(&reader, &root.place) else { continue };
            let pii = pii || marked.contains(&(asset.clone(), root.column.to_lowercase()));
            let now = state.min(seen);
            let here = Origin { asset: asset.clone(), column: root.column.clone() };
            let writers = self.writers.get(&asset).map_or(&[][..], Vec::as_slice);
            let personal = match (pii, now) {
                (true, Seen::Raw) => Personal::Yes,
                (true, Seen::Masked) => Personal::Masked,
                _ => Personal::No,
            };
            out.personal = out.personal.max(personal);
            if writers.is_empty() {
                out.origins.insert(here);
                continue;
            }
            // A pipeline that reads what it wrote the day before does not pass through another place.
            if asset != *start && !out.via.contains(&here) {
                out.via.push(here);
            }
            for w in writers {
                self.follow(start, &w.at.pipeline, &w.port, &root.column, now, marked, done, out);
            }
        }
    }

    /// The type of a column: as written down, as the engine works it out, or as the pipeline before
    /// gives it.
    fn kind(&self, pipeline: &str, port: &str, column: &str) -> String {
        let flow = &self.flows[pipeline];
        let written = flow.lineage.get(port).and_then(|p| p.column(column)?.kind.as_ref().map(|k| k.to_string()));
        let input = flow.ir.stages.get(port).and_then(|s| s.kind.sink_input()).unwrap_or(port);
        let found = || flow.types.get(input)?.iter().find(|(n, _)| n.eq_ignore_ascii_case(column)).map(|(_, t)| t.clone());
        written.or_else(found).unwrap_or_default()
    }

    /// What somebody wrote about the column, here or where it is taken over from unchanged.
    fn note(&self, pipeline: &str, port: &str, column: &str, seen: &mut HashSet<(String, String, String)>) -> String {
        // What was asked before had nothing to say.
        let new = seen.insert((pipeline.to_string(), port.to_string(), column.to_lowercase()));
        let Some(flow) = self.flows.get(pipeline).filter(|_| new) else { return String::new() };
        let Some(here) = flow.lineage.get(port) else { return String::new() };
        // A source that does not name its columns passes them on as they are.
        let passed = here.rest.first().filter(|_| here.rest.len() == 1).map(|place| Column {
            name: column.to_string(),
            from: [((place.clone(), column.to_string()), Seen::Raw)].into(),
            ..Column::default()
        });
        let Some(c) = here.column(column).or(passed.as_ref()) else { return String::new() };
        if !c.note.is_empty() || c.how.is_some() || c.from.len() != 1 {
            return c.note.clone();
        }
        let ((place, name), _) = c.from.first_key_value().expect("just counted");
        if let Place::Port(p) = Place::of(place) {
            return self.note(pipeline, p, name, seen);
        }
        let reader = At { pipeline: pipeline.to_string(), node: port.split('.').next().unwrap_or(port).to_string() };
        let writers = self.asset_of(&reader, place).and_then(|a| self.writers.get(&a));
        let notes = writers.into_iter().flatten().map(|w| self.note(&w.at.pipeline, &w.port, name, seen));
        notes.into_iter().find(|n| !n.is_empty()).unwrap_or_default()
    }
}

/// The SQL of a node that is not a query: setting, connection and statements.
pub fn scripts(node: &StageNode) -> Vec<(&'static str, &str, &[String])> {
    match &node.kind {
        StageKind::ExecDb { connection, sql, .. } => vec![("sql", connection, sql)],
        StageKind::SinkDb { connection, pre_sql, post_sql, .. } | StageKind::SourceDb { connection, pre_sql, post_sql, .. } => {
            vec![("pre_sql", connection, pre_sql), ("post_sql", connection, post_sql)]
        }
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A project with these pipelines: name and nodes.
    fn project(name: &str, flows: &[(&str, &str)]) -> (std::path::PathBuf, Project) {
        let root = std::env::temp_dir().join(format!("clearpipe-dictionary-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("pipelines")).unwrap();
        for (id, nodes) in flows {
            let nodes: String = nodes.split("---").map(|n| format!("~~~~toml node\n{}\n~~~~\n\n", n.trim())).collect();
            let text = format!("~~~~toml pipeline\nid = \"{id}\"\nversion = \"1.0.0\"\n~~~~\n\n{nodes}");
            fs::write(root.join("pipelines").join(format!("{id}.pipe.md")), text).unwrap();
        }
        let defaults = ProjectDefaults { root: root.clone(), ..ProjectDefaults::default() };
        (root, Project::load(&defaults))
    }

    fn output<'a>(d: &'a Dictionary, name: &str) -> &'a Output {
        d.outputs.iter().find(|o| o.asset.name() == name).unwrap_or_else(|| panic!("no {name} in {d:#?}"))
    }

    fn origins(o: &Output, column: &str) -> Vec<String> {
        let c = o.columns.iter().find(|c| c.name == column).unwrap_or_else(|| panic!("no {column} in {o:#?}"));
        c.origins.iter().map(|o| format!("{}.{}", o.asset.name(), o.column)).collect()
    }

    const FIRST: &str = r#"
id = "src"
type = "source.file"
format = "csv"
uri = "in/a.csv"
[schema]
cust = "string! pii"  # who it is
amt = "decimal(18, 2)"
---
id = "ren"
type = "transform.sql"
inputs = { src = "src" }
sql = "SELECT cust AS customer, amt FROM src"
"#;

    #[test]
    fn follows_a_column_through_a_table_and_a_file_without_datasets() {
        let first = format!("{FIRST}---\nid = \"out\"\ntype = \"sink.db\"\ninput = \"ren\"\nconnection = \"dw\"\ntable = \"STG.Customer\"\n");
        let second = r#"
id = "t"
type = "source.db"
connection = "dw"
table = "stg.customer"
---
id = "names"
type = "transform.sql"
inputs = { t = "t" }
sql = "SELECT customer AS customer_name, MASK_PII(customer) AS shown, SUM(amt) AS total FROM t GROUP BY customer"
---
id = "out"
type = "sink.file"
format = "parquet"
input = "names"
uri = "./out/b.parquet"
"#;
        let third = r#"
id = "f"
type = "source.file"
format = "parquet"
uri = "out/b.parquet"
---
id = "out"
type = "sink.file"
format = "parquet"
input = "f"
uri = "out/c.parquet"
"#;
        let (root, p) = project("chain", &[("a1", &first), ("a2", second), ("a3", third)]);
        let d = p.dictionary();
        assert!(d.unclear.is_empty(), "{:?}", d.unclear);
        let b = output(&d, "out/b.parquet");
        assert_eq!(origins(b, "customer_name"), ["in/a.csv.cust"]);
        assert_eq!(origins(b, "total"), ["in/a.csv.amt"]);
        let get = |n: &str| b.columns.iter().find(|c| c.name == n).unwrap();
        assert_eq!((get("customer_name").personal, get("shown").personal, get("total").personal), (Personal::Yes, Personal::Masked, Personal::No));
        assert_eq!(get("customer_name").note, "who it is");
        assert_eq!(b.readers, [At { pipeline: "a3".into(), node: "f".into() }]);
        let c = output(&d, "out/c.parquet");
        assert_eq!(c.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(), ["customer_name", "shown", "total"]);
        assert_eq!((origins(c, "customer_name"), &c.open), (vec!["in/a.csv.cust".to_string()], &vec![]));
        // Only the file at the start is a source.
        assert_eq!(d.inputs.iter().map(|i| i.asset.name()).collect::<Vec<_>>(), ["in/a.csv"]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_script_that_cannot_be_read_is_told_and_one_that_can_is_followed() {
        let flow = r#"
id = "load"
type = "exec.db"
connection = "dw"
sql = ["INSERT INTO mart.sales (id, amount) SELECT s.sid, s.qty * s.price FROM stg.sales s", "CALL refresh_all()"]
"#;
        let (root, p) = project("script", &[("s1", flow)]);
        let d = p.dictionary();
        let o = output(&d, "mart.sales");
        assert_eq!(origins(o, "id"), ["stg.sales.sid"]);
        assert_eq!(origins(o, "amount"), ["stg.sales.price", "stg.sales.qty"]);
        assert_eq!(d.unclear.len(), 1, "{:?}", d.unclear);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_run_shows_that_two_paths_are_the_same_file() {
        let first = format!("{FIRST}---\nid = \"out\"\ntype = \"sink.file\"\nformat = \"parquet\"\ninput = \"ren\"\nuri = \"out/b_1.parquet\"\n");
        let second = r#"
id = "f"
type = "source.file"
format = "parquet"
uri = "out/b_*.parquet"
---
id = "s"
type = "transform.sql"
inputs = { f = "f" }
sql = "SELECT customer FROM f"
---
id = "out"
type = "sink.file"
format = "parquet"
input = "s"
uri = "out/c.parquet"
"#;
        let (root, mut p) = project("seen", &[("r1", &first), ("r2", second)]);
        assert_eq!(origins(output(&p.dictionary(), "out/c.parquet"), "customer"), ["out/b_*.parquet.customer"]);
        let at = |p: &str, n: &str| At { pipeline: p.into(), node: n.into() };
        p.link(&Observed { at_read: vec![(at("r2", "f"), "/x/out/b_1.parquet".into())], at_write: vec![(at("r1", "out"), "/x/out/b_1.parquet".into())] });
        let d = p.dictionary();
        assert_eq!(origins(output(&d, "out/c.parquet"), "customer"), ["in/a.csv.cust"]);
        assert_eq!(output(&d, "out/c.parquet").columns[0].personal, Personal::Yes);
        fs::remove_dir_all(root).unwrap();
    }

    /// Thirty pipelines that each read what five others wrote, so that there are more ways round than
    /// anybody can walk. Every column is followed once.
    #[test]
    fn pipelines_that_read_each_other_in_a_circle_are_followed_once() {
        let n = 30;
        let flow = |i: usize| {
            let mut nodes: Vec<String> = Vec::new();
            for k in 1..=5 {
                nodes.push(format!("id = \"s{k}\"\ntype = \"source.file\"\nuri = \"f{}.csv\"\n[schema]\na = \"string\"\nb = \"string\"", (i + k) % n));
            }
            if i == 7 {
                nodes.push("id = \"s6\"\ntype = \"source.file\"\nuri = \"in.csv\"\n[schema]\na = \"string pii\"\nb = \"string\"".to_string());
            }
            let last = if i == 7 { 6 } else { 5 };
            let sql: Vec<String> = (1..=last).map(|k| format!("SELECT a, b FROM s{k}")).collect();
            let inputs: Vec<String> = (1..=last).map(|k| format!("s{k} = \"s{k}\"")).collect();
            nodes.push(format!("id = \"q\"\ntype = \"transform.sql\"\nsql = \"{}\"\ninputs = {{ {} }}", sql.join(" UNION ALL "), inputs.join(", ")));
            nodes.push(format!("id = \"out\"\ntype = \"sink.file\"\ninput = \"q\"\nuri = \"f{i}.csv\""));
            (format!("p{i}"), nodes.join("\n---\n"))
        };
        let flows: Vec<(String, String)> = (0..n).map(flow).collect();
        let flows: Vec<(&str, &str)> = flows.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        let (root, p) = project("circle", &flows);
        let d = p.dictionary();
        assert_eq!(d.outputs.len(), n);
        for o in &d.outputs {
            assert_eq!((origins(o, "a"), origins(o, "b")), (vec!["in.csv.a".to_string()], vec!["in.csv.b".to_string()]));
            assert_eq!((o.columns[0].personal, o.columns[1].personal), (Personal::Yes, Personal::No));
            assert_eq!(o.columns[0].via.len(), n - 1, "every other file is passed once");
        }
        fs::remove_dir_all(root).unwrap();
    }

    /// The day after, one column of a file becomes another one of the same file.
    #[test]
    fn a_column_that_was_another_column_the_day_before_is_followed() {
        let flow = r#"
id = "before"
type = "source.file"
uri = "state.csv"
[schema]
today = "string"
yesterday = "string"
---
id = "src"
type = "source.file"
uri = "in.csv"
[schema]
name = "string pii"
---
id = "q"
type = "transform.sql"
inputs = { b = "before", s = "src" }
sql = "SELECT s.name AS today, b.today AS yesterday FROM s CROSS JOIN b"
---
id = "out"
type = "sink.file"
input = "q"
uri = "state.csv"
"#;
        let (root, p) = project("day", &[("d1", flow)]);
        let d = p.dictionary();
        let o = output(&d, "state.csv");
        assert_eq!((origins(o, "today"), origins(o, "yesterday")), (vec!["in.csv.name".to_string()], vec!["in.csv.name".to_string()]));
        assert!(o.columns.iter().all(|c| c.personal == Personal::Yes && c.via.is_empty()), "{o:#?}");
        fs::remove_dir_all(root).unwrap();
    }

    /// A pipeline that somebody still has to finish does not run, but its columns can be followed, also
    /// through a function that stands for what was not converted.
    #[test]
    fn an_unfinished_pipeline_is_followed_and_told() {
        let first = |mark: &str, more: &str| {
            format!("{FIRST}---\nid = \"tr\"\ntype = \"transform.sql\"\n{mark}inputs = {{ r = \"ren\" }}\nsql = \"SELECT customer, NOT_CONVERTED('routine FxRate', amt) AS hkd FROM r\"\n---\nid = \"out\"\ntype = \"sink.file\"\ninput = \"tr\"\ndataset = \"stg.cust\"\n{more}")
        };
        let second = "id = \"f\"\ntype = \"source.file\"\ndataset = \"stg.cust\"\n---\nid = \"out\"\ntype = \"sink.file\"\ninput = \"f\"\nuri = \"out/c.parquet\"\n";
        let mark = "unfinished = [\"which rate?\", \"ask risk\"]\n";
        for mark in ["", mark] {
            let (root, p) = project(if mark.is_empty() { "whole" } else { "open" }, &[("u1", &first(mark, "")), ("u2", second)]);
            let d = p.dictionary();
            for o in ["stg.cust", "out/c.parquet"] {
                let o = output(&d, o);
                assert_eq!((origins(o, "customer"), origins(o, "hkd")), (vec!["in/a.csv.cust".to_string()], vec!["in/a.csv.amt".to_string()]), "{mark}");
                assert!(o.open.is_empty() && o.columns[0].personal == Personal::Yes, "{o:#?}");
            }
            let said: Vec<String> = d.unclear.iter().map(|(at, why)| format!("{} {}: {why}", at.pipeline, at.node)).collect();
            let want = ["u1 tr: unfinished, so the pipeline does not run yet: ask risk", "u1 tr: unfinished, so the pipeline does not run yet: which rate?"];
            assert_eq!(said, if mark.is_empty() { &want[..0] } else { &want[..] });

            // Whoever reads the dataset knows its columns; the pipeline itself still does not compile.
            let defaults = ProjectDefaults { root: root.clone(), ..ProjectDefaults::default() };
            let compile = |f: &str| crate::compile_pipeline(&parse_pipe_md(&fs::read_to_string(root.join("pipelines").join(f)).unwrap()).unwrap(), &defaults);
            let known = compile("u2.pipe.md").unwrap().stages["f"].dataset.clone().unwrap();
            assert_eq!((known.columns.len(), known.pii), (2, vec!["customer".to_string()]), "{mark}");
            assert_eq!(compile("u1.pipe.md").is_err(), !mark.is_empty());
            fs::remove_dir_all(root).unwrap();
        }
        // With another mistake there is nothing to follow, and the mistake is said.
        let (root, p) = project("wrong", &[("u1", &first(mark, "date = \"previous\"\n"))]);
        let d = p.dictionary();
        assert!(d.outputs.is_empty() && d.unclear.len() == 1 && d.unclear[0].1.contains("'date' is for reading"), "{:?}", d.unclear);
        fs::remove_dir_all(root).unwrap();
    }
}
