use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use indexmap::IndexSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::Result;
use ir::sql_columns::{query_columns, Relation, SqlColumn};
use pipemd::{named_input, named_inputs, parse_pipe_md, BlockKind, PipeDocument, TableAnchorKind};
use ir::{
    analyze_pii_lineage, compile_outline, compile_pipeline, compile_ready_nodes, lint_pipeline, FieldType, JoinKey,
    LintSeverity, LookupRangeIr, PipelineIR, ProjectDefaults, StageKind, StageNode, UnmappedPolicy, RIGHT_SUFFIX,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodePosition {
    pub x: f64,
    pub y: f64,
}

/// The same places are the same text, so that only a move makes another version of the file.
fn in_order<S: serde::Serializer>(all: &HashMap<String, NodePosition>, s: S) -> std::result::Result<S::Ok, S::Error> {
    all.iter().collect::<BTreeMap<_, _>>().serialize(s)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LayoutFile {
    #[serde(serialize_with = "in_order")]
    pub positions: HashMap<String, NodePosition>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PipelineListItem {
    pub file: String,
    pub id: String,
    pub version: String,
    pub stages: usize,
    pub tests: usize,
    pub title: String,
    /// It takes rows from its caller or gives rows back.
    pub subflow: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LintDto {
    pub code: String,
    pub severity: String,
    pub stage: String,
    pub message: String,
    pub suggestion: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct UpstreamColDto {
    pub name: String,
    pub is_pii: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct MappingRowDto {
    pub target: String,
    pub col_type: String,
    pub expr: String,
    pub note: String,
    pub is_pii: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct MapOutputDto {
    pub port: String,
    pub when: Option<String>,
    pub otherwise: bool,
    pub unmapped: String,
    pub pii_policy: Option<String>,
    pub mapping: Vec<MappingRowDto>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FsmTransitionDto {
    pub state: String,
    pub when: String,
    pub target: String,
    pub score_delta: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct GraphNodeDto {
    pub id: String,
    pub stage_type: String,
    pub category: String,
    pub summary: String,
    pub uri: Option<String>,
    pub sql: Option<String>,
    pub input: Option<String>,
    pub inputs: HashMap<String, String>,
    pub stage_vars: Vec<(String, String)>,
    pub outputs: Vec<MapOutputDto>,
    pub fsm_initial_state: Option<String>,
    pub fsm_pools: Vec<String>,
    pub fsm_base_score: Option<i64>,
    pub fsm_transitions: Vec<FsmTransitionDto>,
    pub upstream_columns: Vec<UpstreamColDto>,
    pub pii_columns: Vec<String>,
    /// `"origin"` | `"passthrough"` | `"protected"` | `"none"`
    pub pii_role: String,
    pub pii_protection: Option<String>,
    pub lint_count: usize,
    pub lint_error: bool,
    pub x: f64,
    pub y: f64,
    /// The node's settings as written in the file, for the settings form.
    pub config: serde_json::Value,
    /// Known columns of each input, by input name (`input` where there is only one).
    pub input_columns: HashMap<String, Vec<String>>,
    /// What the file of a `subflow` node asks for.
    pub subflow: Option<SubflowDto>,
    /// The file with the rules that a source follows.
    pub rules: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SubflowDto {
    pub inputs: Vec<String>,
    /// Name and default.
    pub params: Vec<(String, String)>,
}

/// A parameter that a person can give when the pipeline is run.
#[derive(Debug, Clone, Serialize)]
pub struct ParamDto {
    pub name: String,
    pub param_type: String,
    pub required: bool,
    pub default: Option<String>,
    /// `state.load_orders.last_ts`, when an earlier day gives the value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GraphEdgeDto {
    pub id: String,
    pub source: String,
    pub source_port: Option<String>,
    pub target: String,
    pub target_alias: Option<String>,
    pub label: String,
    pub carries_pii: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct PipelineGraphResponse {
    pub file: String,
    pub id: String,
    pub version: String,
    pub owner: Option<String>,
    pub deterministic: bool,
    pub raw_md: String,
    pub nodes: Vec<GraphNodeDto>,
    pub edges: Vec<GraphEdgeDto>,
    pub lint: Vec<LintDto>,
    pub pii_enabled: bool,
    pub pii_lineage: HashMap<String, Vec<String>>,
    pub layout_exists: bool,
    pub parse_error: Option<String>,
    pub params: Vec<ParamDto>,
    /// Names in `connections.toml`, over all environments.
    pub connections: Vec<String>,
    /// What the file gives back, when it is made to be used as a subflow.
    pub exits: Option<Vec<ExitDto>>,
    /// The `pipeline` block as written in the file, for its settings form.
    pub config: serde_json::Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct ExitDto {
    pub name: String,
    /// `node` or `node.output`, as in the file.
    pub from: String,
    /// Where a person put it.
    pub position: Option<NodePosition>,
}

/// Whether a file is made to be used as a subflow.
fn is_subflow(meta: Option<&toml_edit::DocumentMut>) -> bool {
    meta.is_some_and(|m| ["input", "inputs", "outputs"].iter().any(|k| m.contains_key(k)))
}

fn exits_of(doc: &PipeDocument, layout: &LayoutFile) -> Option<Vec<ExitDto>> {
    let meta = doc.pipeline_meta();
    is_subflow(meta).then(|| {
        let table = meta.and_then(|m| m.get("outputs")).and_then(|v| v.as_table_like());
        let one = |(name, v): (&str, &toml_edit::Item)| ExitDto {
            name: name.to_string(),
            from: v.as_str().unwrap_or_default().trim().to_string(),
            position: layout.positions.get(&format!("outputs.{name}")).cloned(),
        };
        table.into_iter().flat_map(|t| t.iter().map(one).collect::<Vec<_>>()).collect()
    })
}

/// Compute the sidecar layout file path (`foo.pipe.md` -> `foo.pipe.layout.json`).
pub fn layout_path_for(flow_file: &Path) -> PathBuf {
    let name = flow_file
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("pipeline.pipe.md");
    let new_name = if let Some(stem) = name.strip_suffix(".pipe.md") {
        format!("{stem}.pipe.layout.json")
    } else {
        format!("{name}.layout.json")
    };
    flow_file.with_file_name(new_name)
}

/// Load a `.pipe.layout.json` file if it exists.
pub fn load_layout(flow_file: &Path) -> (LayoutFile, bool) {
    let lp = layout_path_for(flow_file);
    if !lp.exists() {
        return (LayoutFile::default(), false);
    }
    match fs::read_to_string(&lp)
        .ok()
        .and_then(|raw| serde_json::from_str::<LayoutFile>(&raw).ok())
    {
        Some(layout) => (layout, true),
        None => (LayoutFile::default(), false),
    }
}

/// Persist `.pipe.layout.json` independently without touching `.pipe.md`.
pub fn save_layout(flow_file: &Path, layout: &LayoutFile) -> Result<()> {
    let lp = layout_path_for(flow_file);
    let json = serde_json::to_string_pretty(layout)?;
    let tmp = lp.with_extension("json.tmp");
    fs::write(&tmp, json)?;
    fs::rename(&tmp, &lp)?;
    Ok(())
}

/// List all `.pipe.md` pipelines under `<project_root>/pipelines`.
pub fn list_pipelines(project_root: &Path, defaults: &ProjectDefaults) -> Result<Vec<PipelineListItem>> {
    ir::dataset::remember(|| all_pipelines(project_root, defaults))
}

fn all_pipelines(project_root: &Path, defaults: &ProjectDefaults) -> Result<Vec<PipelineListItem>> {
    let dir = project_root.join("pipelines");
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut items = Vec::new();
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let Some(fname) = p.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !fname.ends_with(".pipe.md") {
            continue;
        }
        let rel = format!("pipelines/{fname}");
        let raw = fs::read_to_string(&p).unwrap_or_default();
        let doc = parse_pipe_md(&raw);
        let subflow = is_subflow(doc.as_ref().ok().and_then(|d| d.pipeline_meta()));
        let title = crate::objects::heading(&raw);
        items.push(match doc.map_err(|e| e.to_string()).and_then(|d| compile_pipeline(&d, defaults).map_err(|e| e.to_string())) {
            Ok(ir) => PipelineListItem {
                file: rel,
                id: ir.id,
                version: ir.version,
                stages: ir.stages.len(),
                tests: ir.tests.len(),
                title,
                subflow,
                error: None,
            },
            Err(e) => PipelineListItem {
                file: rel,
                id: fname.trim_end_matches(".pipe.md").to_string(),
                version: "error".to_string(),
                stages: 0,
                tests: 0,
                title,
                subflow,
                error: Some(e),
            },
        });
    }
    items.sort_by(|a, b| a.file.cmp(&b.file));
    Ok(items)
}

/// Build the complete graph, PII lineage, lint diagnostics, and raw `.pipe.md` payload for the UI.
pub fn build_pipeline_graph(
    project_root: &Path,
    rel_file: &str,
    flow_path: &Path,
    defaults: &ProjectDefaults,
) -> Result<PipelineGraphResponse> {
    let raw_md = fs::read_to_string(flow_path)?;
    let mut graph = build_graph(rel_file, flow_path, defaults, raw_md)?;
    graph.connections = connection_names(project_root);
    if let Ok(doc) = parse_pipe_md(&graph.raw_md) {
        add_settings(flow_path, &mut graph.nodes, &doc, defaults);
        if let Some(b) = doc.blocks_of_kind(BlockKind::Pipeline).next() {
            graph.config = toml_to_json(b.doc.as_item());
        }
    }
    Ok(graph)
}

fn node_type(block: &pipemd::TomlBlock) -> &str {
    block.doc.get("type").and_then(|t| t.as_str()).unwrap_or_default()
}

pub(crate) fn connection_names(project_root: &Path) -> Vec<String> {
    let raw = fs::read_to_string(project_root.join("connections.toml")).unwrap_or_default();
    let doc: toml_edit::DocumentMut = raw.parse().unwrap_or_default();
    let envs = doc.iter().filter_map(|(_, env)| env.as_table_like());
    // `extends = "dev"` is not a connection.
    let names: BTreeSet<String> =
        envs.flat_map(|e| e.iter().filter(|(_, c)| c.is_table_like()).map(|(name, _)| name.to_string()).collect::<Vec<_>>()).collect();
    names.into_iter().collect()
}

/// Fill in what the settings form shows. Works on unfinished pipelines too: column names come from
/// the nodes that are complete.
fn add_settings(flow_path: &Path, nodes: &mut [GraphNodeDto], doc: &PipeDocument, defaults: &ProjectDefaults) {
    let columns = compile_ready_nodes(doc, defaults).map(|ir| infer_stage_columns(flow_path, &ir)).unwrap_or_default();
    for n in nodes {
        let Some(block) = doc.find_node(&n.id) else { continue };
        n.config = toml_to_json(block.doc.as_item());
        if n.stage_type == "subflow" {
            if let Ok(file) = ir::subflow::interface(&block.doc, defaults) {
                n.outputs = file.outputs.iter().map(|o| plain_port(o)).collect();
                n.subflow = Some(SubflowDto {
                    inputs: file.inputs.into_iter().map(|i| i.name).collect(),
                    params: file.params.into_iter().map(|p| (p.name, p.default.unwrap_or_default())).collect(),
                });
            }
        }
        let mut refs: Vec<(String, String)> = named_inputs(&n.stage_type, &block.doc)
            .into_iter()
            .chain(std::iter::once("input".to_string()))
            .filter_map(|k| Some((k.clone(), named_input(&block.doc, &k)?.to_string())))
            .collect();
        if let Some(list) = block.doc.get("inputs").and_then(|v| v.as_array()) {
            refs.extend(list.iter().filter_map(|v| v.as_str()).map(|r| (r.to_string(), r.to_string())));
        }
        n.input_columns = refs
            .into_iter()
            .filter_map(|(name, r)| {
                let cols = columns.get(&r).or_else(|| columns.get(split_ref(&r).0))?;
                Some((name, cols.iter().cloned().collect()))
            })
            .collect();
        // Whether a right-hand column got a new name is only known with the columns at hand.
        if let Some(out) = columns.get(&n.id) {
            n.pii_columns.retain(|c| !c.ends_with(RIGHT_SUFFIX) || out.contains(c));
        }
    }
}

pub(crate) fn toml_to_json(item: &toml_edit::Item) -> serde_json::Value {
    use serde_json::Value as Json;
    if let Some(t) = item.as_table_like() {
        return Json::Object(t.iter().map(|(k, v)| (k.to_string(), toml_to_json(v))).collect());
    }
    if let Some(a) = item.as_array_of_tables() {
        return a.iter().map(|t| toml_to_json(&toml_edit::Item::Table(t.clone()))).collect();
    }
    match item.as_value() {
        Some(toml_edit::Value::String(s)) => Json::from(s.value().as_str()),
        Some(toml_edit::Value::Integer(i)) => Json::from(*i.value()),
        Some(toml_edit::Value::Float(f)) => Json::from(*f.value()),
        Some(toml_edit::Value::Boolean(b)) => Json::from(*b.value()),
        Some(toml_edit::Value::Array(a)) => {
            a.iter().map(|v| toml_to_json(&toml_edit::Item::Value(v.clone()))).collect()
        }
        _ => Json::Null,
    }
}

fn build_graph(
    rel_file: &str,
    flow_path: &Path,
    defaults: &ProjectDefaults,
    raw_md: String,
) -> Result<PipelineGraphResponse> {
    let (layout, layout_exists) = load_layout(flow_path);

    let doc = match parse_pipe_md(&raw_md) {
        Ok(d) => d,
        Err(e) => return Ok(error_response(rel_file, raw_md, layout_exists, e.to_string())),
    };
    let ir = match compile_pipeline(&doc, defaults) {
        Ok(i) => i,
        Err(e) => {
            return Ok(build_draft_graph_from_doc(
                rel_file,
                raw_md,
                &doc,
                &layout,
                layout_exists,
                e.to_string(),
            ));
        }
    };

    let pii = analyze_pii_lineage(&ir);
    let diags = lint_pipeline(&ir);

    let mut pii_map: HashMap<String, Vec<String>> = HashMap::new();
    for (k, cols) in &pii.stage_pii {
        if !cols.is_empty() {
            let mut sorted: Vec<String> = cols.iter().cloned().collect();
            sorted.sort();
            pii_map.insert(k.clone(), sorted);
        }
    }

    let lint_dtos: Vec<LintDto> = diags
        .iter()
        .map(|d| LintDto {
            code: d.code.clone(),
            severity: d.severity.to_string(),
            stage: d.stage.clone(),
            message: d.message.clone(),
            suggestion: d.suggestion.clone(),
        })
        .collect();

    let inferred_cols = infer_stage_columns(flow_path, &ir);
    // From here on a subflow is one node again, as in the file.
    let ir = if doc.blocks_of_kind(BlockKind::Node).any(|b| node_type(b) == "subflow") { compile_outline(&doc, defaults)? } else { ir };
    let auto_pos = compute_auto_layout(&ir);

    let mut nodes = Vec::with_capacity(ir.topo_order.len());
    let mut edges = Vec::new();
    let mut edge_idx = 0usize;

    for stage_id in &ir.topo_order {
        let stage = &ir.stages[stage_id];
        let pos = layout
            .positions
            .get(stage_id)
            .cloned()
            .unwrap_or_else(|| {
                auto_pos
                    .get(stage_id)
                    .cloned()
                    .unwrap_or(NodePosition { x: 60.0, y: 70.0 })
            });

        let stage_lint: Vec<_> = diags
            .iter()
            .filter(|d| {
                let rest = d.stage.strip_prefix(stage_id.as_str());
                rest.is_some_and(|r| r.is_empty() || r.starts_with('.') || (r.starts_with("__") && matches!(stage.kind, StageKind::Subflow { .. })))
            })
            .collect();
        let lint_count = stage_lint.len();
        let lint_error = stage_lint.iter().any(|d| d.severity == LintSeverity::Error);

        let mut pii_columns: Vec<String> = pii.columns_for(stage_id).into_iter().collect();
        pii_columns.sort();
        let pii_protection = pii.protection_for(stage_id).map(String::from);
        let pii_role = if pii_protection.is_some() {
            "protected".to_string()
        } else if pii.pii_sources.contains(stage_id) {
            "origin".to_string()
        } else if !pii_columns.is_empty() {
            "passthrough".to_string()
        } else {
            "none".to_string()
        };

        let mut fsm_initial_state: Option<String> = None;
        let mut fsm_pools: Vec<String> = Vec::new();
        let mut fsm_base_score: Option<i64> = None;
        let mut fsm_transitions: Vec<FsmTransitionDto> = Vec::new();
        if let StageKind::TransformFsm {
            initial_state,
            pools,
            base_score,
            transitions,
            ..
        } = &stage.kind
        {
            fsm_initial_state = Some(initial_state.clone());
            fsm_pools = pools.clone();
            fsm_base_score = Some(*base_score);
            fsm_transitions = transitions
                .iter()
                .map(|t| FsmTransitionDto {
                    state: t.state.clone(),
                    when: t.when.clone(),
                    target: t.target.clone(),
                    score_delta: t.score_delta,
                })
                .collect();
        }

        for first in stage.kind.waits_for() {
            push_simple_edge(&mut edges, &mut edge_idx, first, stage_id, &pii);
            edges.last_mut().expect("just added").target_alias = Some(first.clone());
        }

        let (stage_type, category, summary, uri, sql, input, inputs, stage_vars, outputs, upstream_ref) =
            match &stage.kind {
                StageKind::FlowInput { .. } => (
                    "input",
                    "source",
                    "given by the pipeline that uses this file".to_string(),
                    None,
                    None,
                    None,
                    HashMap::new(),
                    Vec::new(),
                    Vec::new(),
                    None,
                ),
                StageKind::Subflow { call, outputs } => {
                    for (alias, src_ref) in &call.inputs {
                        push_simple_edge(&mut edges, &mut edge_idx, src_ref, stage_id, &pii);
                        let edge = edges.last_mut().expect("just added");
                        edge.target_alias = Some(alias.clone());
                        edge.label = alias.clone();
                    }
                    (
                        "subflow",
                        "subflow",
                        call.pipe.rsplit('/').next().unwrap_or_default().to_string(),
                        None,
                        None,
                        None,
                        call.inputs.iter().cloned().collect(),
                        Vec::new(),
                        outputs.iter().map(|o| plain_port(o)).collect(),
                        None,
                    )
                }
                StageKind::SourceCsv {
                    uri,
                    on_parse_error_route,
                    schema,
                    ..
                } => (
                    "source.file",
                    "source",
                    match on_parse_error_route {
                        Some(_) => format!("{} columns, bad rows go to their own output", schema.len()),
                        None => format!("{} columns", schema.len()),
                    },
                    Some(uri.clone()),
                    None,
                    None,
                    HashMap::new(),
                    Vec::new(),
                    Vec::new(),
                    None,
                ),
                StageKind::SourceParquet { uri, schema, .. } => (
                    "source.file",
                    "source",
                    match &stage.dataset {
                        Some(d) => format!("{} columns of {}", if schema.is_empty() { d.columns.len() } else { schema.len() }, d.name),
                        None => match inferred_cols.get(stage_id).map_or(0, IndexSet::len) {
                            0 => "columns are in the file".to_string(),
                            n => format!("{n} columns"),
                        },
                    },
                    Some(uri.clone()),
                    None,
                    None,
                    HashMap::new(),
                    Vec::new(),
                    Vec::new(),
                    None,
                ),
                StageKind::SourceFixed { uri, encoding, has_header_trailer, records, .. } => (
                    "source.file",
                    "source",
                    format!(
                        "{}{}",
                        encoding.as_deref().unwrap_or("auto"),
                        if *has_header_trailer { " · HDR/TRL" } else { "" }
                    ),
                    Some(uri.clone()),
                    None,
                    None,
                    HashMap::new(),
                    Vec::new(),
                    records.iter().filter(|r| r.layout.is_some()).map(|r| plain_port(&r.name)).collect(),
                    None,
                ),
                StageKind::SourceFormat { uri, format, .. } => (
                    stage.kind.type_name(),
                    "source",
                    format.path.rsplit('/').next().unwrap_or(&format.path).trim_end_matches(".format.md").to_string(),
                    Some(uri.clone()),
                    None,
                    None,
                    HashMap::new(),
                    Vec::new(),
                    format.outputs.iter().filter(|o| !o.name.is_empty()).map(|o| plain_port(&o.name)).collect(),
                    None,
                ),
                StageKind::SourceTree { uri, rows, input, .. } => (
                    {
                        if let Some(i) = input {
                            push_simple_edge(&mut edges, &mut edge_idx, i, stage_id, &pii);
                        }
                        stage.kind.type_name()
                    },
                    "source",
                    if rows.is_empty() { "rows".to_string() } else { rows.join("/") },
                    Some(uri.clone()),
                    None,
                    None,
                    HashMap::new(),
                    Vec::new(),
                    Vec::new(),
                    None,
                ),
                StageKind::SourceExcel { uri, sheets, .. } => (
                    stage.kind.type_name(),
                    "source",
                    if *sheets == ir::excel::ExcelSheets::Only { "Excel".to_string() } else { sheets.to_string() },
                    Some(uri.clone()),
                    None,
                    None,
                    HashMap::new(),
                    Vec::new(),
                    Vec::new(),
                    None,
                ),
                StageKind::SourceDb { connection, table, sql, .. } => (
                    "source.db",
                    "source",
                    format!("{connection} · {}", table.as_deref().unwrap_or("SQL")),
                    None,
                    sql.clone(),
                    None,
                    HashMap::new(),
                    Vec::new(),
                    Vec::new(),
                    None,
                ),
                StageKind::ExecDb { connection, sql, .. } => (
                    "exec.db",
                    "exec",
                    format!("{connection} · {} SQL", sql.len()),
                    None,
                    None,
                    None,
                    HashMap::new(),
                    Vec::new(),
                    Vec::new(),
                    None,
                ),
                kind @ (StageKind::TransformJoin { .. }
                | StageKind::TransformLookup { .. }
                | StageKind::TransformChangeCapture { .. }
                | StageKind::TransformSurrogateKey { .. }
                | StageKind::TransformAggregate { .. }
                | StageKind::TransformPivot { .. }
                | StageKind::TransformUnpivot { .. }
                | StageKind::TransformUnion { .. }
                | StageKind::SinkDb { .. }) => {
                    let refs = kind.inputs();
                    for (alias, src_ref) in &refs {
                        push_simple_edge(&mut edges, &mut edge_idx, src_ref, stage_id, &pii);
                        let edge = edges.last_mut().expect("just added");
                        match alias {
                            Some(a) => {
                                edge.target_alias = Some(a.to_string());
                                edge.label = a.to_string();
                            }
                            // Inputs of a union have no name; the reference says which one it is.
                            None if refs.len() > 1 => edge.target_alias = Some(src_ref.to_string()),
                            None => {}
                        }
                    }
                    let list = |keys: &[JoinKey]| {
                        keys.iter().map(|k| k.left.as_str()).collect::<Vec<_>>().join(",")
                    };
                    let (category, summary) = match kind {
                        StageKind::TransformJoin { steps, .. } => (
                            "sql",
                            if steps.len() == 1 {
                                format!("{} join · {}", steps[0].how, list(&steps[0].keys))
                            } else if steps.iter().all(|s| s.how == steps[0].how) {
                                format!("{} join · {} inputs", steps[0].how, steps.len() + 1)
                            } else {
                                format!("join · {} inputs", steps.len() + 1)
                            },
                        ),
                        StageKind::TransformLookup { steps, .. } => (
                            "lookup",
                            if steps.len() == 1 {
                                format!("{}{}", list(&steps[0].keys), if steps[0].range.is_some() { " · range" } else { "" })
                            } else {
                                format!(
                                    "{} inputs{}",
                                    steps.len() + 1,
                                    if steps.iter().any(|s| s.range.is_some()) { " · range" } else { "" }
                                )
                            },
                        ),
                        StageKind::TransformChangeCapture { keys, .. } => ("sql", format!("changes · {}", keys.join(","))),
                        StageKind::TransformSurrogateKey { output, key_map, .. } => {
                            ("sql", format!("{output} · {}", key_map.as_deref().unwrap_or("temp")))
                        }
                        StageKind::TransformPivot { names_from, values, .. } => {
                            ("sql", format!("{names_from} → {} columns", values.len()))
                        }
                        StageKind::TransformUnpivot { values, .. } => {
                            ("sql", format!("{} columns → rows", values.iter().map(|(_, l)| l.len()).sum::<usize>()))
                        }
                        StageKind::TransformAggregate { group_by, results, .. } => {
                            ("sql", format!("by {} · {} results", group_by.join(","), results.len()))
                        }
                        StageKind::TransformUnion { inputs, distinct, .. } => (
                            "sql",
                            format!("{} inputs · {}", inputs.len(), if *distinct { "UNION" } else { "UNION ALL" }),
                        ),
                        StageKind::SinkDb { connection, table, mode, .. } => {
                            ("sink", format!("{connection} · {table} · {mode}"))
                        }
                        _ => unreachable!("listed above"),
                    };
                    let main = refs.first().map(|(_, r)| r.to_string());
                    (
                        kind.type_name(),
                        category,
                        summary,
                        None,
                        None,
                        main.clone(),
                        HashMap::new(),
                        Vec::new(),
                        Vec::new(),
                        main,
                    )
                }
                StageKind::TransformSql {
                    inputs,
                    join_contracts,
                    sql,
                    ..
                } => {
                    let mut pairs: Vec<_> = inputs.iter().collect();
                    pairs.sort_by_key(|(a, _)| *a);
                    for (alias, src_ref) in pairs {
                        let (src, port) = split_ref(src_ref);
                        let carries_pii = !pii.columns_for(src_ref).is_empty();
                        edges.push(GraphEdgeDto {
                            id: format!("e_{edge_idx}"),
                            source: src.to_string(),
                            source_port: port.map(String::from),
                            target: stage_id.clone(),
                            target_alias: Some(alias.clone()),
                            label: alias.clone(),
                            carries_pii,
                        });
                        edge_idx += 1;
                    }
                    let summary = if join_contracts.is_empty() {
                        format!("{} inputs · SQL", inputs.len())
                    } else {
                        format!("{} inputs · {} checks", inputs.len(), join_contracts.len())
                    };
                    (
                        "transform.sql",
                        "sql",
                        summary,
                        None,
                        Some(sql.clone()),
                        None,
                        inputs.clone(),
                        Vec::new(),
                        Vec::new(),
                        inputs.get("main").cloned(),
                    )
                }
                StageKind::TransformMap {
                    input,
                    stage_vars,
                    outputs,
                    ..
                } => {
                    let (src, port) = split_ref(input);
                    let carries_pii = !pii.columns_for(input).is_empty();
                    edges.push(GraphEdgeDto {
                        id: format!("e_{edge_idx}"),
                        source: src.to_string(),
                        source_port: port.map(String::from),
                        target: stage_id.clone(),
                        target_alias: None,
                        label: port.unwrap_or("").to_string(),
                        carries_pii,
                    });
                    edge_idx += 1;

                    let out_dtos: Vec<MapOutputDto> = outputs
                        .iter()
                        .map(|o| {
                            let port_pii = pii.columns_for(&format!("{stage_id}.{}", o.port));
                            let rows: Vec<MappingRowDto> = o
                                .mapping
                                .iter()
                                .map(|m| MappingRowDto {
                                    target: m.target.clone(),
                                    col_type: field_type_shorthand(&m.field_type, m.nullable),
                                    // Show original unexpanded expression (e.g. `calc_risk_tier(...)`)
                                    // so saving from the 3-column mapper preserves custom fn calls!
                                    expr: m.raw_expr.clone(),
                                    note: m.note.clone(),
                                    is_pii: port_pii.contains(&m.target),
                                })
                                .collect();
                            MapOutputDto {
                                port: o.port.clone(),
                                when: o.when.clone(),
                                otherwise: o.otherwise,
                                unmapped: match o.unmapped {
                                    UnmappedPolicy::Drop => "drop".to_string(),
                                    UnmappedPolicy::Passthrough => "passthrough".to_string(),
                                    UnmappedPolicy::Error => "error".to_string(),
                                },
                                pii_policy: o.pii_policy.clone(),
                                mapping: rows,
                            }
                        })
                        .collect();
                    (
                        "transform.map",
                        "map",
                        format!("{} values · {} outputs", stage_vars.len(), outputs.len()),
                        None,
                        None,
                        Some(input.clone()),
                        HashMap::new(),
                        stage_vars.clone(),
                        out_dtos,
                        Some(input.clone()),
                    )
                }
                StageKind::TransformDedup {
                    input,
                    keys,
                    keep,
                    ..
                } => {
                    push_simple_edge(&mut edges, &mut edge_idx, input, stage_id, &pii);
                    (
                        "transform.dedup",
                        "sql",
                        format!("keys={} · keep={keep}", keys.join(",")),
                        None,
                        None,
                        Some(input.clone()),
                        HashMap::new(),
                        Vec::new(),
                        Vec::new(),
                        Some(input.clone()),
                    )
                }
                StageKind::TransformScd2 {
                    input,
                    business_keys,
                    target_uri,
                    ..
                } => {
                    push_simple_edge(&mut edges, &mut edge_idx, input, stage_id, &pii);
                    (
                        "transform.scd2",
                        "sql",
                        format!("active/hist · bk={}", business_keys.join(",")),
                        Some(target_uri.clone()),
                        None,
                        Some(input.clone()),
                        HashMap::new(),
                        Vec::new(),
                        Vec::new(),
                        Some(input.clone()),
                    )
                }
                StageKind::TransformFsm {
                    input,
                    transitions,
                    ..
                } => {
                    push_simple_edge(&mut edges, &mut edge_idx, input, stage_id, &pii);
                    let state_set: HashSet<&str> =
                        transitions.iter().map(|t| t.state.as_str()).collect();
                    (
                        "transform.fsm",
                        "fsm",
                        format!("{} states · {} rules", state_set.len(), transitions.len()),
                        None,
                        None,
                        Some(input.clone()),
                        HashMap::new(),
                        Vec::new(),
                        Vec::new(),
                        Some(input.clone()),
                    )
                }
                StageKind::TransformWaterfall {
                    supply,
                    demand,
                    links,
                    passes,
                    ..
                } => {
                    for (alias, src_ref) in [("supply", supply), ("demand", demand), ("links", links)] {
                        let (src, port) = split_ref(src_ref);
                        let carries_pii = !pii.columns_for(src_ref).is_empty();
                        edges.push(GraphEdgeDto {
                            id: format!("e_{edge_idx}"),
                            source: src.to_string(),
                            source_port: port.map(String::from),
                            target: stage_id.clone(),
                            target_alias: Some(alias.to_string()),
                            label: alias.to_string(),
                            carries_pii,
                        });
                        edge_idx += 1;
                    }
                    let wf_outputs: Vec<MapOutputDto> = ["allocations", "demand_residuals", "supply_residuals"]
                        .iter()
                        .map(|p| plain_port(p))
                        .collect();
                    let modes: Vec<&str> = passes.iter().map(|p| p.mode.as_str()).collect();
                    (
                        "transform.waterfall",
                        "waterfall",
                        format!("{} passes · {}", passes.len(), modes.join("→")),
                        None,
                        None,
                        Some(supply.clone()),
                        HashMap::new(),
                        Vec::new(),
                        wf_outputs,
                        Some(supply.clone()),
                    )
                }
                StageKind::SinkCsv { input, uri, .. }
                | StageKind::SinkFixed { input, uri, .. }
                | StageKind::SinkTree { input, uri, .. }
                | StageKind::SinkExcel { input, uri, .. } => {
                    for (sheet, src_ref) in stage.kind.inputs() {
                        push_simple_edge(&mut edges, &mut edge_idx, src_ref, stage_id, &pii);
                        if let Some(sheet) = sheet {
                            let edge = edges.last_mut().expect("just added");
                            (edge.target_alias, edge.label) = (Some(sheet.to_string()), sheet.to_string());
                        }
                    }
                    (
                        stage.kind.type_name(),
                        "sink",
                        // What is written, not how.
                        uri.clone(),
                        Some(uri.clone()),
                        None,
                        Some(input.clone()),
                        HashMap::new(),
                        Vec::new(),
                        Vec::new(),
                        Some(input.clone()),
                    )
                }
                StageKind::SinkCall { input, uri, keys, .. } => {
                    push_simple_edge(&mut edges, &mut edge_idx, input, stage_id, &pii);
                    (
                        "sink.file",
                        "sink",
                        keys.join(","),
                        Some(uri.clone()),
                        None,
                        Some(input.clone()),
                        HashMap::new(),
                        Vec::new(),
                        Vec::new(),
                        Some(input.clone()),
                    )
                }
                StageKind::SinkParquet { input, uri, .. } => {
                    push_simple_edge(&mut edges, &mut edge_idx, input, stage_id, &pii);
                    (
                        "sink.file",
                        "sink",
                        stage.dataset.as_ref().map_or_else(|| uri.clone(), |d| d.name.clone()),
                        Some(uri.clone()),
                        None,
                        Some(input.clone()),
                        HashMap::new(),
                        Vec::new(),
                        Vec::new(),
                        Some(input.clone()),
                    )
                }
            };

        let upstream_columns = if let Some(up_ref) = upstream_ref {
            let up_pii = pii.columns_for(&up_ref);
            inferred_cols
                .get(&up_ref)
                .or_else(|| inferred_cols.get(up_ref.split('.').next().unwrap_or(&up_ref)))
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|name| {
                    let is_pii = up_pii.contains(&name);
                    UpstreamColDto { name, is_pii }
                })
                .collect()
        } else {
            Vec::new()
        };

        let summary = match &stage.remote {
            Some(r) => format!("{} · {summary}", r.connection),
            None => summary,
        };
        let summary = match &stage.command {
            Some(c) => format!("{summary} · {}", c.command[0]),
            None => summary,
        };
        nodes.push(GraphNodeDto {
            id: stage_id.clone(),
            stage_type: stage_type.to_string(),
            category: category.to_string(),
            summary,
            uri,
            sql,
            input,
            inputs,
            stage_vars,
            outputs,
            fsm_initial_state,
            fsm_pools,
            fsm_base_score,
            fsm_transitions,
            upstream_columns,
            pii_columns,
            pii_role,
            pii_protection,
            lint_count,
            lint_error,
            x: pos.x,
            y: pos.y,
            config: serde_json::Value::Null,
            input_columns: HashMap::new(),
            subflow: None,
            rules: stage.rules.as_ref().map(|r| r.path.clone()),
        });
    }

    Ok(PipelineGraphResponse {
        file: rel_file.to_string(),
        id: ir.id,
        version: ir.version,
        owner: ir.owner,
        deterministic: ir.deterministic,
        raw_md,
        nodes,
        edges,
        lint: lint_dtos,
        pii_enabled: pii.enabled,
        pii_lineage: pii_map,
        layout_exists,
        parse_error: None,
        params: ir
            .params
            .into_iter()
            .map(|p| ParamDto {
                name: p.name,
                param_type: field_type_shorthand(&p.param_type, false),
                required: p.required,
                default: p.default,
                from: p.from.map(|f| format!("{}.{}", f.dataset, f.column)),
            })
            .collect(),
        connections: Vec::new(),
        exits: exits_of(&doc, &layout),
        config: serde_json::Value::Null,
    })
}

fn push_simple_edge(
    edges: &mut Vec<GraphEdgeDto>,
    idx: &mut usize,
    src_ref: &str,
    target_id: &str,
    pii: &ir::PiiLineageReport,
) {
    let (src, port) = split_ref(src_ref);
    let carries_pii = !pii.columns_for(src_ref).is_empty();
    edges.push(GraphEdgeDto {
        id: format!("e_{}", *idx),
        source: src.to_string(),
        source_port: port.map(String::from),
        target: target_id.to_string(),
        target_alias: None,
        label: port.unwrap_or("").to_string(),
        carries_pii,
    });
    *idx += 1;
}

fn split_ref(src_ref: &str) -> (&str, Option<&str>) {
    match src_ref.split_once('.') {
        Some((s, p)) => (s, Some(p)),
        None => (src_ref, None),
    }
}

/// Sugiyama crossing-minimizing layered layout:
/// 1. Longest-path layer assignment (sources on left, sinks on right).
/// 2. Reverse seed + 6 forward/backward barycenter sweeps (honoring `transform.map` port indices).
/// 3. Local adjacent-exchange polish to eliminate remaining edge crossings.
/// 4. Vertical alignment by predecessor average `y` with minimum gap `Y_GAP`.
pub fn compute_auto_layout(ir: &PipelineIR) -> HashMap<String, NodePosition> {
    const X_MARGIN: f64 = 60.0;
    const Y_MARGIN: f64 = 70.0;
    const X_GAP: f64 = 290.0;
    const Y_GAP: f64 = 165.0;
    const NODE_W: f64 = 224.0;

    if ir.topo_order.is_empty() {
        return HashMap::new();
    }

    // Build typed directed edges `(source, source_port_idx, target)`.
    let mut port_index_map: HashMap<(String, String), usize> = HashMap::new();
    for (id, node) in &ir.stages {
        match &node.kind {
            StageKind::TransformMap { outputs, .. } => {
                for (idx, o) in outputs.iter().enumerate() {
                    port_index_map.insert((id.clone(), o.port.clone()), idx);
                }
            }
            StageKind::SourceFixed { records, .. } => {
                for (idx, r) in records.iter().filter(|r| r.layout.is_some()).enumerate() {
                    port_index_map.insert((id.clone(), r.name.clone()), idx);
                }
            }
            StageKind::SourceFormat { format, .. } => {
                for (idx, o) in format.outputs.iter().enumerate() {
                    port_index_map.insert((id.clone(), o.name.clone()), idx);
                }
            }
            StageKind::Subflow { outputs, .. } => {
                for (idx, p) in outputs.iter().enumerate() {
                    port_index_map.insert((id.clone(), p.clone()), idx);
                }
            }
            StageKind::TransformWaterfall { .. } => {
                for (idx, p) in ["allocations", "demand_residuals", "supply_residuals"].iter().enumerate() {
                    port_index_map.insert((id.clone(), (*p).to_string()), idx);
                }
            }
            _ => {}
        }
    }

    let mut preds: HashMap<String, Vec<(String, usize)>> = HashMap::new();
    let mut succs: HashMap<String, Vec<(String, usize)>> = HashMap::new();
    let mut raw_edges: Vec<(String, usize, String)> = Vec::new();
    for id in &ir.topo_order {
        preds.insert(id.clone(), Vec::new());
        succs.insert(id.clone(), Vec::new());
    }

    for id in &ir.topo_order {
        let refs: Vec<String> =
            ir.stages[id].kind.inputs().into_iter().map(|(_, r)| r.to_string()).collect();
        let refs = refs.into_iter().chain(ir.stages[id].kind.waits_for().iter().cloned());

        for src_ref in refs {
            let (src, port) = split_ref(&src_ref);
            if !ir.stages.contains_key(src) {
                continue;
            }
            let pidx = port
                .and_then(|p| port_index_map.get(&(src.to_string(), p.to_string())).copied())
                .unwrap_or(0);
            preds.get_mut(id).unwrap().push((src.to_string(), pidx));
            succs.get_mut(src).unwrap().push((id.clone(), pidx));
            raw_edges.push((src.to_string(), pidx, id.clone()));
        }
    }

    // 1. Longest-path topological layer assignment.
    let mut depth: HashMap<String, usize> = HashMap::new();
    for id in &ir.topo_order {
        let d = preds[id]
            .iter()
            .filter_map(|(p, _)| depth.get(p))
            .max()
            .map(|m| m + 1)
            .unwrap_or(0);
        depth.insert(id.clone(), d);
    }
    let max_layer = depth.values().copied().max().unwrap_or(0);

    let mut layers: Vec<Vec<String>> = vec![Vec::new(); max_layer + 1];
    for id in &ir.topo_order {
        layers[depth[id]].push(id.clone());
    }
    for layer in &mut layers {
        layer.sort();
    }

    let build_pos = |layers: &[Vec<String>]| -> HashMap<String, usize> {
        let mut p = HashMap::new();
        for layer in layers {
            for (i, id) in layer.iter().enumerate() {
                p.insert(id.clone(), i);
            }
        }
        p
    };

    // 2. Seed layers right-to-left so nodes feeding the same downstream target stay grouped.
    for l in (0..max_layer).rev() {
        let pos = build_pos(&layers);
        let mut keys: Vec<(f64, String)> = layers[l]
            .iter()
            .map(|id| {
                let s = &succs[id];
                let avg = if s.is_empty() {
                    pos[id] as f64
                } else {
                    s.iter().map(|(t, pidx)| pos[t] as f64 + *pidx as f64 * 0.2).sum::<f64>()
                        / s.len() as f64
                };
                (avg, id.clone())
            })
            .collect();
        keys.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        layers[l] = keys.into_iter().map(|(_, id)| id).collect();
    }

    // Also try ordering sinks/targets on the right by their predecessor's port & position.
    let assign_coords = |layers: &[Vec<String>]| -> HashMap<String, NodePosition> {
        let mut out: HashMap<String, NodePosition> = HashMap::new();
        if let Some(first) = layers.first() {
            for (row, id) in first.iter().enumerate() {
                out.insert(
                    id.clone(),
                    NodePosition {
                        x: X_MARGIN,
                        y: Y_MARGIN + row as f64 * Y_GAP,
                    },
                );
            }
        }
        for (l, layer) in layers.iter().enumerate().skip(1) {
            let x = X_MARGIN + l as f64 * X_GAP;
            let mut desired: Vec<(f64, String)> = layer
                .iter()
                .map(|id| {
                    let ps = &preds[id];
                    let ideal_y = if ps.is_empty() {
                        Y_MARGIN
                    } else {
                        ps.iter()
                            .filter_map(|(p, pidx)| {
                                out.get(p).map(|np| np.y + *pidx as f64 * 35.0)
                            })
                            .sum::<f64>()
                            / ps.len() as f64
                    };
                    (ideal_y, id.clone())
                })
                .collect();
            // Preserve the layer's crossing-minimized order while shifting y toward predecessors.
            let mut prev_y: Option<f64> = None;
            for (ideal_y, id) in desired.drain(..) {
                let mut y = ideal_y.max(Y_MARGIN);
                if let Some(py) = prev_y {
                    if y < py + Y_GAP {
                        y = py + Y_GAP;
                    }
                }
                prev_y = Some(y);
                out.insert(id, NodePosition { x, y });
            }
        }
        out
    };

    let count_raw_crossings = |coords: &HashMap<String, NodePosition>| -> usize {
        let segs: Vec<((f64, f64), (f64, f64), &str, &str)> = raw_edges
            .iter()
            .filter_map(|(src, pidx, dst)| {
                let sp = coords.get(src)?;
                let dp = coords.get(dst)?;
                let sy = if matches!(
                    ir.stages[src].kind,
                    StageKind::TransformMap { .. } | StageKind::TransformWaterfall { .. } | StageKind::Subflow { .. }
                ) {
                    sp.y + 40.0 + *pidx as f64 * 24.0
                } else {
                    sp.y + 46.0
                };
                Some(((sp.x + NODE_W, sy), (dp.x, dp.y + 46.0), src.as_str(), dst.as_str()))
            })
            .collect();

        let mut cross = 0usize;
        for i in 0..segs.len() {
            for j in (i + 1)..segs.len() {
                if segs[i].2 == segs[j].2 || segs[i].3 == segs[j].3 {
                    continue;
                }
                if segments_intersect(segs[i].0, segs[i].1, segs[j].0, segs[j].1) {
                    cross += 1;
                }
            }
        }
        cross
    };

    // 3. Multi-pass forward/backward barycenter sweeps + adjacent-exchange polish.
    for _ in 0..6 {
        // Forward sweep.
        for l in 1..=max_layer {
            let pos = build_pos(&layers);
            let mut keys: Vec<(f64, String)> = layers[l]
                .iter()
                .map(|id| {
                    let ps = &preds[id];
                    let avg = if ps.is_empty() {
                        pos[id] as f64
                    } else {
                        ps.iter().map(|(p, pidx)| pos[p] as f64 + *pidx as f64 * 0.25).sum::<f64>()
                            / ps.len() as f64
                    };
                    (avg, id.clone())
                })
                .collect();
            keys.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            layers[l] = keys.into_iter().map(|(_, id)| id).collect();
        }
        // Backward sweep.
        for l in (0..max_layer).rev() {
            let pos = build_pos(&layers);
            let mut keys: Vec<(f64, String)> = layers[l]
                .iter()
                .map(|id| {
                    let s = &succs[id];
                    let avg = if s.is_empty() {
                        pos[id] as f64
                    } else {
                        s.iter().map(|(t, pidx)| pos[t] as f64 + *pidx as f64 * 0.25).sum::<f64>()
                            / s.len() as f64
                    };
                    (avg, id.clone())
                })
                .collect();
            keys.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            layers[l] = keys.into_iter().map(|(_, id)| id).collect();
        }
        // Adjacent-exchange polish across every layer (using actual rendered coordinates including long edges!).
        let mut improved = true;
        while improved {
            improved = false;
            for l in 0..=max_layer {
                if layers[l].len() < 2 {
                    continue;
                }
                for i in 0..(layers[l].len() - 1) {
                    let before = count_raw_crossings(&assign_coords(&layers));
                    if before == 0 {
                        return assign_coords(&layers);
                    }
                    layers[l].swap(i, i + 1);
                    let after = count_raw_crossings(&assign_coords(&layers));
                    if after < before {
                        improved = true;
                    } else {
                        layers[l].swap(i, i + 1);
                    }
                }
            }
        }
    }

    // 4. Special anti-crossing nudge for skip-layer edges (e.g. `src_txn -> snk_src_reject`
    // passing above/below intermediate layers without touching their node cards!).
    let mut coords = assign_coords(&layers);
    if count_raw_crossings(&coords) > 0 {
        for (src, _, dst) in &raw_edges {
            let dl = depth[dst];
            let sl = depth[src];
            if dl > sl + 1 {
                let target_is_reject = dst.contains("reject");
                if target_is_reject {
                    // Place direct parse-error sink cleanly in its own bottom lane beneath src layer.
                    let max_y = coords
                        .values()
                        .map(|p| p.y)
                        .fold(Y_MARGIN, f64::max);
                    if let Some(sp) = coords.get(src).cloned() {
                        coords.insert(
                            dst.clone(),
                            NodePosition {
                                x: sp.x + X_GAP,
                                y: max_y + Y_GAP,
                            },
                        );
                    }
                }
            }
        }
    }

    coords
}

/// Count geometric edge crossings between non-shared-endpoint edges using rendered port coordinates.
pub fn count_layout_crossings(edges: &[GraphEdgeDto], nodes: &[GraphNodeDto]) -> usize {
    const NODE_W: f64 = 224.0;
    let by_id: HashMap<&str, &GraphNodeDto> = nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    let segs: Vec<((f64, f64), (f64, f64), &str, &str)> = edges
        .iter()
        .filter_map(|e| {
            let s = by_id.get(e.source.as_str())?;
            let t = by_id.get(e.target.as_str())?;
            let mut sy = s.y + 46.0;
            if s.stage_type == "transform.map" {
                if let Some(port) = &e.source_port {
                    if let Some(idx) = s.outputs.iter().position(|o| o.port == *port) {
                        sy = s.y + 40.0 + idx as f64 * 24.0;
                    }
                }
            }
            Some(((s.x + NODE_W, sy), (t.x, t.y + 46.0), s.id.as_str(), t.id.as_str()))
        })
        .collect();

    let mut crossings = 0usize;
    for i in 0..segs.len() {
        for j in (i + 1)..segs.len() {
            if segs[i].2 == segs[j].2 || segs[i].3 == segs[j].3 {
                continue;
            }
            if segments_intersect(segs[i].0, segs[i].1, segs[j].0, segs[j].1) {
                crossings += 1;
            }
        }
    }
    crossings
}

fn segments_intersect(a: (f64, f64), b: (f64, f64), c: (f64, f64), d: (f64, f64)) -> bool {
    let ccw = |p1: (f64, f64), p2: (f64, f64), p3: (f64, f64)| -> f64 {
        (p3.1 - p1.1) * (p2.0 - p1.0) - (p2.1 - p1.1) * (p3.0 - p1.0)
    };
    let d1 = ccw(a, c, d);
    let d2 = ccw(b, c, d);
    let d3 = ccw(a, b, c);
    let d4 = ccw(a, b, d);
    (d1 > 0.0) != (d2 > 0.0) && (d3 > 0.0) != (d4 > 0.0)
}

/// Columns read from sources that declare no `[schema]`, by pipeline file and stage. The source's
/// settings are kept with them, so an edited source is read again.
static SOURCE_COLUMNS: Mutex<BTreeMap<(PathBuf, String), (String, Vec<String>)>> = Mutex::new(BTreeMap::new());

/// An output that has a name and nothing else to set.
fn plain_port(name: &str) -> MapOutputDto {
    MapOutputDto {
        port: name.to_string(),
        when: None,
        otherwise: false,
        unmapped: "drop".to_string(),
        pii_policy: None,
        mapping: Vec::new(),
    }
}

fn known_source_columns(flow_path: &Path, stage: &StageNode) -> Option<Vec<String>> {
    let known = SOURCE_COLUMNS.lock().ok()?;
    let (settings, cols) = known.get(&(flow_path.to_path_buf(), stage.id.clone()))?;
    (*settings == format!("{:?}", (&stage.kind, &stage.command))).then(|| cols.clone())
}

pub fn remember_source_columns(flow_path: &Path, stage: &StageNode, columns: Vec<String>) {
    if let Ok(mut known) = SOURCE_COLUMNS.lock() {
        known.insert((flow_path.to_path_buf(), stage.id.clone()), (format!("{:?}", (&stage.kind, &stage.command)), columns));
    }
}

/// Parquet files of this computer whose columns are not known yet. Only the end of such a file has to
/// be read, so a page may do it by itself.
pub fn parquet_without_columns(flow_path: &Path, ir: &PipelineIR) -> Vec<String> {
    let here = |s: &StageNode| s.dataset.is_none() && s.remote.is_none() && s.command.is_none() && matches!(s.kind, StageKind::SourceParquet { .. });
    sources_without_columns(flow_path, ir).into_iter().filter(|id| here(&ir.stages[id])).collect()
}

/// Sources whose columns are neither declared nor read yet.
pub fn sources_without_columns(flow_path: &Path, ir: &PipelineIR) -> Vec<String> {
    let unknown = |s: &StageNode| match &s.kind {
        StageKind::SourceCsv { schema, .. }
        | StageKind::SourceParquet { schema, .. }
        | StageKind::SourceDb { schema, .. } => schema.is_empty() && known_source_columns(flow_path, s).is_none(),
        StageKind::SourceFixed { layout, schema, .. } => {
            layout.is_some() && schema.is_empty() && known_source_columns(flow_path, s).is_none()
        }
        _ => false,
    };
    ir.topo_order.iter().filter(|id| unknown(&ir.stages[*id])).cloned().collect()
}

/// The columns of each stage, in the order of its rows.
fn infer_stage_columns(flow_path: &Path, ir: &PipelineIR) -> HashMap<String, IndexSet<String>> {
    let mut map: HashMap<String, IndexSet<String>> = HashMap::new();
    for id in &ir.topo_order {
        let node = &ir.stages[id];
        match &node.kind {
            StageKind::SourceCsv { schema, .. }
            | StageKind::SourceParquet { schema, .. }
            | StageKind::SourceDb { schema, .. }
            | StageKind::SourceTree { schema, .. }
            | StageKind::SourceExcel { schema, .. }
            | StageKind::SourceFixed { schema, .. } => {
                if let StageKind::SourceFixed { records, .. } = &node.kind {
                    for r in records {
                        let own = r.layout.iter().flat_map(|l| l.columns.iter().map(|c| c.name.clone()));
                        let carried = r.carry.iter().map(|(_, c)| c.clone());
                        let lineage = ["_source_file", "_source_row"].map(String::from);
                        map.insert(format!("{id}.{}", r.name), own.chain(carried).chain(lineage).collect());
                    }
                }
                let cols = match known_source_columns(flow_path, node) {
                    Some(c) if schema.is_empty() => c.into_iter().collect(),
                    None if schema.is_empty() => node.dataset.iter().flat_map(|d| &d.columns).map(|(n, _)| n.clone()).collect(),
                    _ => schema.iter().map(|c| c.name.clone()).collect(),
                };
                map.insert(id.clone(), cols);
            }
            StageKind::SourceFormat { format, .. } => {
                for o in &format.outputs {
                    let cols = o.schema.iter().map(|c| c.name.clone()).collect();
                    map.insert(if o.name.is_empty() { id.clone() } else { format!("{id}.{}", o.name) }, cols);
                }
            }
            StageKind::TransformSql { inputs, sql, .. } => {
                let of = |r: &str| map.get(r).or_else(|| map.get(split_ref(r).0));
                let table = |name: &str| {
                    let known = inputs.get(name).and_then(|r| of(r)).filter(|c| !c.is_empty());
                    let columns = known.into_iter().flatten().map(|c| SqlColumn::plain(c, name)).collect();
                    Relation { columns, rest: if known.is_none() { vec![name.to_string()] } else { Vec::new() }, unclear: None }
                };
                let cols = match query_columns(sql, &table) {
                    Ok(r) if r.is_complete() => r.columns.into_iter().map(|c| c.name).collect(),
                    _ => IndexSet::new(),
                };
                map.insert(id.clone(), cols);
            }
            StageKind::TransformMap { outputs, input, .. } => {
                let above = map.get(input).or_else(|| map.get(split_ref(input).0)).cloned().unwrap_or_default();
                let mut union = IndexSet::new();
                for o in outputs {
                    let mut p_cols: IndexSet<String> = o.mapping.iter().map(|m| m.target.clone()).collect();
                    if o.unmapped == UnmappedPolicy::Passthrough {
                        p_cols.extend(above.iter().filter(|c| !o.drop_cols.contains(c)).cloned());
                    }
                    union.extend(p_cols.iter().cloned());
                    map.insert(format!("{id}.{}", o.port), p_cols);
                }
                map.insert(id.clone(), union);
            }
            StageKind::TransformDedup { input, .. } | StageKind::TransformScd2 { input, .. } => {
                if let Some(c) = map
                    .get(input)
                    .or_else(|| map.get(input.split('.').next().unwrap_or(input)))
                {
                    map.insert(id.clone(), c.clone());
                }
            }
            StageKind::TransformFsm {
                input,
                pool_col,
                score_col,
                path_col,
                reasons_col,
                ..
            } => {
                let mut cols = map
                    .get(input)
                    .or_else(|| map.get(input.split('.').next().unwrap_or(input)))
                    .cloned()
                    .unwrap_or_default();
                cols.insert(pool_col.clone());
                cols.insert(score_col.clone());
                cols.insert(path_col.clone());
                if let Some(rc) = reasons_col {
                    cols.insert(rc.clone());
                }
                map.insert(id.clone(), cols);
            }
            StageKind::TransformWaterfall {
                supply_key,
                demand_key,
                ..
            } => {
                let alloc_cols: IndexSet<String> = [
                    "group_id",
                    "pass_name",
                    demand_key.as_str(),
                    supply_key.as_str(),
                    "supply_used",
                    "demand_covered",
                    "efficiency",
                    "alloc_seq",
                ]
                .into_iter()
                .map(String::from)
                .collect();
                let d_cols: IndexSet<String> = [
                    "group_id",
                    demand_key.as_str(),
                    "orig_amt",
                    "covered_amt",
                    "remaining_amt",
                ]
                .into_iter()
                .map(String::from)
                .collect();
                let s_cols: IndexSet<String> = [
                    "group_id",
                    supply_key.as_str(),
                    "orig_amt",
                    "used_amt",
                    "remaining_amt",
                ]
                .into_iter()
                .map(String::from)
                .collect();
                map.insert(id.clone(), alloc_cols.clone());
                map.insert(format!("{id}.allocations"), alloc_cols);
                map.insert(format!("{id}.demand_residuals"), d_cols);
                map.insert(format!("{id}.supply_residuals"), s_cols);
            }
            StageKind::TransformJoin { left, .. }
            | StageKind::TransformLookup { main: left, .. } => {
                let of = |r: &str| map.get(r).or_else(|| map.get(split_ref(r).0)).cloned().unwrap_or_default();
                let main_cols = of(left);
                let mut cols = main_cols.clone();
                let steps: Vec<(&str, &[JoinKey], &[String], Option<&LookupRangeIr>)> = match &node.kind {
                    StageKind::TransformJoin { steps, .. } => {
                        steps.iter().map(|s| (s.right.as_str(), s.keys.as_slice(), s.select.as_slice(), None)).collect()
                    }
                    StageKind::TransformLookup { steps, .. } => {
                        steps.iter().map(|s| (s.ref_stage.as_str(), s.keys.as_slice(), s.select.as_slice(), s.range.as_ref())).collect()
                    }
                    _ => unreachable!(),
                };
                for (right, keys, select, range) in steps {
                    let range: Vec<&String> = match range {
                        Some(r) => [Some(&r.from), r.to.as_ref()].into_iter().flatten().collect(),
                        None => Vec::new(),
                    };
                    let added: Vec<String> = if select.is_empty() {
                        of(right)
                            .into_iter()
                            .filter(|c| !keys.iter().any(|k| k.left == *c && k.right == *c) && !range.contains(&c))
                            .collect()
                    } else {
                        select.to_vec()
                    };
                    let left_cols = cols.clone();
                    cols.extend(added.into_iter().map(|c| match left_cols.contains(&c) {
                        true => format!("{c}{RIGHT_SUFFIX}"),
                        false => c,
                    }));
                }
                if let StageKind::TransformLookup { .. } = &node.kind {
                    let mut reject = main_cols;
                    reject.insert("_reject_reason".to_string());
                    map.insert(format!("{id}.reject"), reject);
                }
                map.insert(id.clone(), cols);
            }
            StageKind::TransformPivot { .. } => {
                map.insert(id.clone(), node.kind.pivot_columns().into_iter().map(|(n, ..)| n).collect());
            }
            StageKind::TransformUnpivot { input, values, name_to, index_to, .. } => {
                let mut cols = map.get(input).or_else(|| map.get(split_ref(input).0)).cloned().unwrap_or_default();
                cols.retain(|c| !values.iter().any(|(_, from)| from.contains(c)));
                cols.extend(values.iter().map(|(n, _)| n).chain(name_to).chain(index_to).cloned());
                map.insert(id.clone(), cols);
            }
            StageKind::TransformAggregate { group_by, results, .. } => {
                map.insert(id.clone(), group_by.iter().chain(results.iter().map(|r| &r.name)).cloned().collect());
            }
            StageKind::TransformChangeCapture { after, .. } => {
                let mut cols = map.get(after).or_else(|| map.get(split_ref(after).0)).cloned().unwrap_or_default();
                cols.extend(["change_type", "changed_columns"].map(String::from));
                map.insert(id.clone(), cols);
            }
            StageKind::TransformSurrogateKey { input, output, .. } => {
                let mut cols = map.get(input).or_else(|| map.get(split_ref(input).0)).cloned().unwrap_or_default();
                cols.insert(output.clone());
                map.insert(id.clone(), cols);
            }
            StageKind::TransformUnion { inputs, .. } => {
                let cols = inputs
                    .iter()
                    .filter_map(|r| map.get(r).or_else(|| map.get(split_ref(r).0)))
                    .flatten()
                    .cloned()
                    .collect();
                map.insert(id.clone(), cols);
            }
            StageKind::SinkCsv { .. }
            | StageKind::SinkFixed { .. }
            | StageKind::SinkTree { .. }
            | StageKind::SinkExcel { .. }
            | StageKind::SinkCall { .. }
            | StageKind::SinkParquet { .. }
            | StageKind::ExecDb { .. } => {}
            StageKind::SinkDb { input, .. } => {
                let mut cols = map.get(input).or_else(|| map.get(split_ref(input).0)).cloned().unwrap_or_default();
                cols.insert("_reject_reason".to_string());
                map.insert(format!("{id}.reject"), cols);
            }
            // Empty when the file only names the input: then its columns are known where it is used.
            StageKind::FlowInput { schema } => {
                if !schema.is_empty() {
                    map.insert(id.clone(), schema.iter().map(|c| c.name.clone()).collect());
                }
            }
            StageKind::Subflow { .. } => {}
        }
    }
    for (name, actual) in &ir.aliases {
        let root = actual.split('.').next().unwrap_or(actual);
        if let Some(cols) = map.get(actual).or_else(|| map.get(root)).cloned() {
            map.insert(name.clone(), cols);
        }
    }
    map
}

fn field_type_shorthand(ft: &FieldType, nullable: bool) -> String {
    let base = match ft {
        FieldType::String => "string".to_string(),
        FieldType::Int64 => "int64".to_string(),
        FieldType::Boolean => "boolean".to_string(),
        FieldType::Date => "date".to_string(),
        FieldType::Timestamp => "timestamp".to_string(),
        FieldType::Decimal { precision, scale } => format!("decimal({precision}, {scale})"),
        FieldType::Double => "double".to_string(),
    };
    if nullable {
        format!("{base}?")
    } else {
        base
    }
}

fn build_draft_graph_from_doc(
    rel_file: &str,
    raw_md: String,
    doc: &PipeDocument,
    layout: &LayoutFile,
    layout_exists: bool,
    compile_err: String,
) -> PipelineGraphResponse {
    let meta = doc.pipeline_meta();
    let id = meta
        .and_then(|m| m.get("id"))
        .and_then(|v| v.as_str())
        .unwrap_or(rel_file)
        .to_string();
    let version = meta
        .and_then(|m| m.get("version"))
        .and_then(|v| v.as_str())
        .unwrap_or("0.1.0")
        .to_string();
    let owner = meta
        .and_then(|m| m.get("owner"))
        .and_then(|v| v.as_str())
        .map(String::from);
    let deterministic = meta
        .and_then(|m| m.get("deterministic"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let stage_blocks: Vec<_> = doc.blocks_of_kind(BlockKind::Node).collect();
    let given = meta.and_then(|m| m.get("inputs")).and_then(|v| v.as_array());
    let mut given: Vec<String> = given.map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect()).unwrap_or_default();
    let with_columns = meta.and_then(|m| m.get("input")).and_then(|v| v.as_table_like());
    given.extend(with_columns.iter().flat_map(|t| t.iter().map(|(name, _)| name.to_string())));
    let stage_ids: HashSet<String> = stage_blocks
        .iter()
        .filter_map(|b| b.id().map(String::from))
        .chain(given.iter().cloned())
        .collect();

    let mut nodes = Vec::with_capacity(stage_blocks.len());
    for (i, name) in given.into_iter().enumerate() {
        let pos = layout.positions.get(&name).cloned().unwrap_or(NodePosition { x: -230.0, y: 70.0 + i as f64 * 165.0 });
        nodes.push(GraphNodeDto {
            id: name,
            stage_type: "input".to_string(),
            category: "source".to_string(),
            summary: "given by the pipeline that uses this file".to_string(),
            uri: None,
            sql: None,
            input: None,
            inputs: HashMap::new(),
            stage_vars: Vec::new(),
            outputs: Vec::new(),
            fsm_initial_state: None,
            fsm_pools: Vec::new(),
            fsm_base_score: None,
            fsm_transitions: Vec::new(),
            upstream_columns: Vec::new(),
            pii_columns: Vec::new(),
            pii_role: "none".to_string(),
            pii_protection: None,
            lint_count: 0,
            lint_error: false,
            x: pos.x,
            y: pos.y,
            config: serde_json::Value::Null,
            input_columns: HashMap::new(),
            subflow: None,
            rules: None,
        });
    }
    let mut edges = Vec::new();
    let mut edge_idx = 0usize;

    for (idx, block) in stage_blocks.iter().enumerate() {
        let Some(stage_id) = block.id().map(String::from) else {
            continue;
        };
        let stage_type = block
            .doc
            .get("type")
            .and_then(|v| v.as_str())
            .unwrap_or("transform.sql")
            .to_string();
        let category = if stage_type.starts_with("source.") {
            "source"
        } else if stage_type.starts_with("sink.") {
            "sink"
        } else if stage_type == "exec.db" {
            "exec"
        } else if stage_type == "subflow" {
            "subflow"
        } else if stage_type == "transform.map" {
            "map"
        } else if stage_type == "transform.fsm" {
            "fsm"
        } else if stage_type == "transform.waterfall" {
            "waterfall"
        } else if stage_type == "transform.lookup" {
            "lookup"
        } else {
            "sql"
        };

        let uri = block.doc.get("uri").and_then(|v| v.as_str()).map(String::from);
        let sql = block.doc.get("sql").and_then(|v| v.as_str()).map(String::from);
        let input = block.doc.get("input").and_then(|v| v.as_str()).map(String::from);
        let mut inputs = HashMap::new();
        let mut connected = stage_type.starts_with("source.") || stage_type == "exec.db";

        if let Some(tbl) = block.doc.get("inputs").and_then(|v| v.as_table()) {
            for (alias, item) in tbl.iter() {
                if let Some(src_ref) = item.as_str() {
                    if !src_ref.is_empty() {
                        inputs.insert(alias.to_string(), src_ref.to_string());
                        let (src, port) = split_ref(src_ref);
                        if stage_ids.contains(src) {
                            connected = true;
                            edges.push(GraphEdgeDto {
                                id: format!("e_{edge_idx}"),
                                source: src.to_string(),
                                source_port: port.map(String::from),
                                target: stage_id.clone(),
                                target_alias: Some(alias.to_string()),
                                label: alias.to_string(),
                                carries_pii: false,
                            });
                            edge_idx += 1;
                        }
                    }
                }
            }
        }
        // `after` is the name of an input elsewhere.
        let list = if ["exec.db", "source.db"].contains(&stage_type.as_str()) { "after" } else { "inputs" };
        let list_refs: Vec<String> = block
            .doc
            .get(list)
            .and_then(|v| v.as_array())
            .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
            .unwrap_or_default();
        let named: Vec<(String, String)> = named_inputs(&stage_type, &block.doc)
            .into_iter()
            .filter_map(|a| {
                let r = named_input(&block.doc, &a)?.to_string();
                Some((a, r))
            })
            .chain(list_refs.into_iter().map(|r| (r.clone(), r)))
            .collect();
        if !named.is_empty() {
            for (alias, src_ref) in named {
                let (src, port) = split_ref(&src_ref);
                if !src.is_empty() && stage_ids.contains(src) {
                    connected = true;
                    edges.push(GraphEdgeDto {
                        id: format!("e_{edge_idx}"),
                        source: src.to_string(),
                        source_port: port.map(String::from),
                        target: stage_id.clone(),
                        label: if alias == src_ref { String::new() } else { alias.clone() },
                        target_alias: Some(alias),
                        carries_pii: false,
                    });
                    edge_idx += 1;
                }
            }
        } else if let Some(ref src_ref) = input {
            let (src, port) = split_ref(src_ref);
            if !src.is_empty() && stage_ids.contains(src) {
                connected = true;
                edges.push(GraphEdgeDto {
                    id: format!("e_{edge_idx}"),
                    source: src.to_string(),
                    source_port: port.map(String::from),
                    target: stage_id.clone(),
                    target_alias: None,
                    label: port.unwrap_or("").to_string(),
                    carries_pii: false,
                });
                edge_idx += 1;
            }
        }

        for (sheet, item) in block.doc.get("more_sheets").and_then(|v| v.as_table_like()).into_iter().flat_map(|t| t.iter()) {
            let (src, port) = split_ref(item.as_str().unwrap_or_default());
            if stage_ids.contains(src) {
                edges.push(GraphEdgeDto {
                    id: format!("e_{edge_idx}"),
                    source: src.to_string(),
                    source_port: port.map(String::from),
                    target: stage_id.clone(),
                    target_alias: Some(sheet.to_string()),
                    label: sheet.to_string(),
                    carries_pii: false,
                });
                edge_idx += 1;
            }
        }

        let mut outputs = Vec::new();
        if stage_type == "transform.waterfall" {
            for p in ["allocations", "demand_residuals", "supply_residuals"] {
                outputs.push(plain_port(p));
            }
        }
        if let Some(records) = block.doc.get("records").and_then(|r| r.as_table_like()) {
            let has_layout = |i: &toml_edit::Item| {
                let t = i.as_table_like();
                t.is_some_and(|t| t.contains_key("columns"))
            };
            outputs.extend(records.iter().filter(|(_, i)| has_layout(i)).map(|(name, _)| plain_port(name)));
        }
        if stage_type == "transform.map" {
            if let Some(out_tbl) = block.doc.get("outputs").and_then(|v| v.as_table()) {
                for (port, item) in out_tbl.iter() {
                    let sub = item.as_table();
                    let anchor_key = format!("{stage_id}.{port}");
                    let mapping = doc
                        .find_table(TableAnchorKind::Mapping, &anchor_key)
                        .map(|t| {
                            let ti = t.table.col_index("target").unwrap_or(0);
                            let tyi = t.table.col_index("type").unwrap_or(1);
                            let ei = t.table.col_index("expr").unwrap_or(2);
                            let ni = t.table.col_index("note");
                            t.table
                                .rows
                                .iter()
                                .map(|r| MappingRowDto {
                                    target: r.get(ti).and_then(|v| v.clone()).unwrap_or_default(),
                                    col_type: r.get(tyi).and_then(|v| v.clone()).unwrap_or_default(),
                                    expr: r.get(ei).and_then(|v| v.clone()).unwrap_or_default(),
                                    note: ni.and_then(|i| r.get(i)).and_then(|v| v.clone()).unwrap_or_default(),
                                    is_pii: false,
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    outputs.push(MapOutputDto {
                        port: port.to_string(),
                        when: sub.and_then(|t| t.get("when")).and_then(|v| v.as_str()).map(String::from),
                        otherwise: sub.and_then(|t| t.get("otherwise")).and_then(|v| v.as_bool()).unwrap_or(false),
                        unmapped: sub
                            .and_then(|t| t.get("unmapped"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("drop")
                            .to_string(),
                        pii_policy: sub
                            .and_then(|t| t.get("pii_policy"))
                            .and_then(|v| v.as_str())
                            .map(String::from),
                        mapping,
                    });
                }
            }
        }

        let pos = layout.positions.get(&stage_id).cloned().unwrap_or(NodePosition {
            x: 60.0 + (idx % 4) as f64 * 290.0,
            y: 70.0 + (idx / 4) as f64 * 165.0,
        });

        let summary = if !connected {
            "Draft: connect an earlier step".to_string()
        } else {
            stage_type.clone()
        };

        let mut fsm_initial_state = None;
        let mut fsm_pools = Vec::new();
        let mut fsm_base_score = None;
        let mut fsm_transitions = Vec::new();
        if stage_type == "transform.fsm" {
            fsm_initial_state = block
                .doc
                .get("initial_state")
                .and_then(|v| v.as_str())
                .map(String::from)
                .or_else(|| Some("START".to_string()));
            if let Some(arr) = block.doc.get("pools").and_then(|v| v.as_array()) {
                for item in arr.iter() {
                    if let Some(s) = item.as_str() {
                        fsm_pools.push(s.to_string());
                    }
                }
            }
            fsm_base_score = block
                .doc
                .get("base_score")
                .and_then(|v| v.as_integer())
                .or(Some(0));
            if let Some(tbl) = doc.find_table(TableAnchorKind::Transitions, &stage_id) {
                let si = tbl.table.col_index("state").unwrap_or(0);
                let wi = tbl.table.col_index("when").unwrap_or(1);
                let ti = tbl.table.col_index("target");
                let ni = tbl.table.col_index("next_state");
                let di = tbl.table.col_index("score_delta").or_else(|| tbl.table.col_index("delta"));
                let pi = tbl.table.col_index("pool");
                for r in &tbl.table.rows {
                    let target = if let Some(idx) = ti {
                        r.get(idx).and_then(|v| v.clone()).unwrap_or_default()
                    } else {
                        let ns = ni
                            .and_then(|idx| r.get(idx))
                            .and_then(|v| v.clone())
                            .unwrap_or_default();
                        let p = pi
                            .and_then(|idx| r.get(idx))
                            .and_then(|v| v.clone())
                            .unwrap_or_default();
                        if ns.eq_ignore_ascii_case("END") && !p.is_empty() {
                            p
                        } else {
                            ns
                        }
                    };
                    fsm_transitions.push(FsmTransitionDto {
                        state: r.get(si).and_then(|v| v.clone()).unwrap_or_default(),
                        when: r.get(wi).and_then(|v| v.clone()).unwrap_or_default(),
                        target,
                        score_delta: di
                            .and_then(|i| r.get(i))
                            .and_then(|v| v.clone())
                            .and_then(|s| s.trim().replace('+', "").parse().ok())
                            .unwrap_or(0),
                    });
                }
            }
        }

        nodes.push(GraphNodeDto {
            id: stage_id,
            stage_type,
            category: category.to_string(),
            summary,
            uri,
            sql,
            input,
            inputs,
            stage_vars: Vec::new(),
            outputs,
            fsm_initial_state,
            fsm_pools,
            fsm_base_score,
            fsm_transitions,
            upstream_columns: Vec::new(),
            pii_columns: Vec::new(),
            pii_role: "none".to_string(),
            pii_protection: None,
            lint_count: if !connected { 1 } else { 0 },
            lint_error: false,
            x: pos.x,
            y: pos.y,
            config: serde_json::Value::Null,
            input_columns: HashMap::new(),
            subflow: None,
            rules: None,
        });
    }

    // What is marked `unfinished` shows on its node, with its text.
    let open = ir::unfinished::unfinished(doc).unwrap_or_default();
    let lint: Vec<LintDto> = open
        .iter()
        .map(|t| LintDto {
            code: "UNFINISHED".to_string(),
            severity: "ERROR".to_string(),
            stage: t.node.clone().unwrap_or_else(|| "pipeline".to_string()),
            message: t.text.clone(),
            suggestion: "When it is done, delete the setting 'unfinished'".to_string(),
        })
        .collect();
    for n in &mut nodes {
        let count = open.iter().filter(|t| t.node.as_deref() == Some(n.id.as_str())).count();
        n.lint_count += count;
        n.lint_error |= count > 0;
    }

    PipelineGraphResponse {
        file: rel_file.to_string(),
        id,
        version,
        owner,
        deterministic,
        raw_md,
        nodes,
        edges,
        lint,
        pii_enabled: true,
        pii_lineage: HashMap::new(),
        layout_exists,
        parse_error: Some(if open.is_empty() { format!("Draft mode — {compile_err}") } else { compile_err }),
        params: Vec::new(),
        connections: Vec::new(),
        exits: exits_of(doc, layout),
        config: serde_json::Value::Null,
    }
}

fn error_response(
    rel_file: &str,
    raw_md: String,
    layout_exists: bool,
    err: String,
) -> PipelineGraphResponse {
    PipelineGraphResponse {
        file: rel_file.to_string(),
        id: rel_file.to_string(),
        version: "0.0.0".to_string(),
        owner: None,
        deterministic: false,
        raw_md,
        nodes: Vec::new(),
        edges: Vec::new(),
        lint: Vec::new(),
        pii_enabled: true,
        pii_lineage: HashMap::new(),
        layout_exists,
        parse_error: Some(err),
        params: Vec::new(),
        connections: Vec::new(),
        exits: None,
        config: serde_json::Value::Null,
    }
}
