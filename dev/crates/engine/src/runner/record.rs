//! What each run read and wrote, as `state/<env>/runs/<pipeline>/<run_id>.json`. The data dictionary
//! uses it where a pipeline alone does not tell which file or table is meant.

use std::sync::Mutex;

use ir::dictionary::{scripts, Asset, At, Observed};
use ir::lineage::{lineage, Place};
use ir::sql_columns::{script_writes, Relation};
use serde::{Deserialize, Serialize};

use super::*;
use super::parquet::type_words;

/// Records to keep for each pipeline; the audit bundles next to the outputs are never deleted.
const KEEP: usize = 200;
/// Files of one source to name.
const NAMED: usize = 100;

/// A file, folder or table that a node read or wrote.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Used {
    pub node: String,
    /// `file`, `table` or `dataset`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    /// The path, with its parameters filled in, or the table.
    pub name: String,
    /// The files behind a folder or a pattern.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    /// Name and type.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub pipeline: String,
    pub run_id: String,
    pub finished_at: String,
    pub params: Vec<(String, String)>,
    pub read: Vec<Used>,
    pub written: Vec<Used>,
    #[serde(default)]
    pub nodes: Vec<NodeTime>,
}

/// Collected while the pipeline is computed.
#[derive(Debug, Default)]
pub(super) struct Reads(Mutex<std::collections::BTreeMap<String, Vec<String>>>);

impl Reads {
    pub fn add(&self, node: &str, files: &[PathBuf]) {
        let mut all = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let named = files.iter().take(NAMED).map(|f| f.to_string_lossy().into_owned());
        all.insert(node.to_string(), named.chain((files.len() > NAMED).then(|| format!("and {} more", files.len() - NAMED))).collect());
    }

    fn of(&self, node: &str) -> Vec<String> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).get(node).cloned().unwrap_or_default()
    }
}

/// The columns of a table with their types.
pub(super) fn columns_of(schema: &Schema) -> Vec<(String, String)> {
    schema.fields().iter().map(|f| (f.name().clone(), type_words(f.data_type()))).collect()
}

fn used(node: &StageNode, resolved: &ResolvedParams) -> Option<Used> {
    let asset = Asset::of(node)?;
    let name = match &asset {
        Asset::Dataset(n) => n.clone(),
        _ => expand_uri_template(node.path_templates().first()?, resolved).ok()?,
    };
    Some(Used { node: node.id.clone(), kind: asset.kind().to_string(), connection: asset.connection().map(String::from), name, ..Used::default() })
}

/// What the pipeline reads, once everything has been read.
pub(super) fn read_by(ir: &PipelineIR, resolved: &ResolvedParams, reads: &Reads) -> Vec<Used> {
    let mut out: Vec<Used> = Vec::new();
    for node in ir.topo_order.iter().filter_map(|id| ir.stages.get(id)).filter(|n| n.kind.is_source()) {
        if let Some(mut u) = used(node, resolved) {
            u.files = reads.of(&node.id);
            if u.files == [u.name.clone()] {
                u.files.clear();
            }
            out.push(u);
        } else if let StageKind::SourceDb { connection, .. } = &node.kind {
            // The tables that the query names.
            let one = PipelineIR { stages: HashMap::from([(node.id.clone(), node.clone())]), topo_order: vec![node.id.clone()], ..ir.clone() };
            let l = lineage(&one);
            let places = l.ports.values().flat_map(|p| p.columns.iter().flat_map(|c| c.from.keys().map(|(t, _)| t)).chain(&p.rest));
            let mut tables: Vec<&str> = places.filter_map(|p| if let Place::Table(t) = Place::of(p) { Some(t) } else { None }).collect();
            tables.sort();
            tables.dedup();
            out.extend(tables.iter().map(|t| table_used(&node.id, connection, t)));
        }
    }
    out
}

fn table_used(node: &str, connection: &str, table: &str) -> Used {
    Used { node: node.to_string(), kind: "table".to_string(), connection: Some(connection.to_string()), name: table.to_string(), ..Used::default() }
}

/// `columns` holds the columns of each sink.
pub(super) fn written_by(ir: &PipelineIR, resolved: &ResolvedParams, sinks: &[SinkOutputSummary], columns: &HashMap<String, Vec<(String, String)>>) -> Vec<Used> {
    let mut out: Vec<Used> = Vec::new();
    for node in ir.topo_order.iter().filter_map(|id| ir.stages.get(id)) {
        if node.kind.is_sink() || matches!(node.kind, StageKind::TransformScd2 { .. }) {
            if let Some(mut u) = used(node, resolved) {
                u.rows = sinks.iter().find(|s| s.stage_id == node.id).map(|s| s.rows as u64);
                u.columns = columns.get(&node.id).cloned().unwrap_or_default();
                out.push(u);
            }
        }
        for (_, connection, sql) in scripts(node) {
            let none = |_: &str| Relation::default();
            for w in sql.iter().flat_map(|s| script_writes(s, &none).0) {
                let u = table_used(&node.id, connection, &w.table);
                if !out.iter().any(|o| o.kind == u.kind && o.connection == u.connection && o.name == u.name) {
                    out.push(u);
                }
            }
        }
    }
    out
}

fn folder(state: &Path, pipeline: &str) -> PathBuf {
    state.join("runs").join(pipeline)
}

/// Keep what a run read and wrote, and delete the oldest records of its pipeline.
pub(super) fn save(state: &Path, record: &RunRecord) -> Result<()> {
    let dir = folder(state, &record.pipeline);
    fs::create_dir_all(&dir)?;
    let to = dir.join(format!("{}.json", record.run_id));
    // Whoever reads the folder now must not find half a record.
    let unfinished = dir.join(format!(".{}.part", record.run_id));
    fs::write(&unfinished, serde_json::to_string_pretty(record)?)?;
    fs::rename(&unfinished, &to)?;
    let mut all = files_in(&dir);
    all.sort();
    for (_, old) in all.iter().rev().skip(KEEP) {
        let _ = fs::remove_file(old);
    }
    Ok(())
}

fn files_in(dir: &Path) -> Vec<(std::time::SystemTime, PathBuf)> {
    let all = fs::read_dir(dir).into_iter().flatten().flatten();
    all.map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .filter_map(|p| Some((fs::metadata(&p).ok()?.modified().ok()?, p)))
        .collect()
}

/// The last `most` records of each pipeline in the state folder of an environment, the newest first.
pub fn run_records(state: &Path, most: usize) -> Vec<RunRecord> {
    let mut out = Vec::new();
    let mut dirs: Vec<PathBuf> = fs::read_dir(state.join("runs")).into_iter().flatten().flatten().map(|e| e.path()).filter(|p| p.is_dir()).collect();
    dirs.sort();
    for d in dirs {
        let mut files = files_in(&d);
        files.sort();
        let read = |p: &PathBuf| serde_json::from_str::<RunRecord>(&fs::read_to_string(p).ok()?).ok();
        out.extend(files.iter().rev().take(most).filter_map(|(_, p)| read(p)));
    }
    out
}

/// The records as the data dictionary takes them: one text for each file or table.
pub fn observed(root: &Path, records: &[RunRecord]) -> Observed {
    let names = |used: &[Used], pipeline: &str| -> Vec<(At, String)> {
        let one = |u: &Used| {
            let at = At { pipeline: pipeline.to_string(), node: u.node.clone() };
            let name = |n: &str| match (u.kind.as_str(), &u.connection) {
                ("file", None) => root.join(n.trim_start_matches("./")).to_string_lossy().into_owned(),
                (kind, c) => format!("{kind}:{}:{}", c.as_deref().unwrap_or_default(), if kind == "table" { n.to_lowercase() } else { n.to_string() }),
            };
            std::iter::once(&u.name).chain(&u.files).map(|n| (at.clone(), name(n))).collect::<Vec<_>>()
        };
        used.iter().flat_map(one).collect()
    };
    Observed {
        at_read: records.iter().flat_map(|r| names(&r.read, &r.pipeline)).collect(),
        at_write: records.iter().flat_map(|r| names(&r.written, &r.pipeline)).collect(),
    }
}
