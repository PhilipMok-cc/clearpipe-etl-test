//! One call of a service: a file with `[input.…]` tables runs on rows that arrive with the call and
//! gives its `outputs` back.
//!
//! Whatever does not depend on the inputs, such as reference tables, is computed once by
//! [`prepare`] and shared by all calls. A call only computes the rest.

use super::*;

/// Results that all calls share. It stays valid for calls that are running when a newer one takes
/// its place.
#[derive(Debug)]
pub struct Shared {
    stages: HashSet<String>,
    tables: HashMap<String, StageData>,
    row_counts: HashMap<String, u64>,
    source_counts: HashMap<String, SourceCounts>,
    pii: PiiLineageReport,
    pub warnings: Vec<String>,
    /// Copies with a row number that joins read, made by the first call that needs them.
    copies: Mutex<HashMap<String, (SchemaRef, StageData)>>,
    /// Reference rows by key, by the stage that looks them up.
    indexes: Mutex<HashMap<String, Arc<KeyIndex>>>,
    /// Answers of checks on one table, such as whether a key appears twice, by table and SQL.
    answers: Mutex<HashMap<(String, String), Vec<String>>>,
}

fn table_of(reference: &str) -> String {
    normalize_table_ref(reference).to_ascii_lowercase()
}

impl Shared {
    pub(super) fn has(&self, reference: &str) -> bool {
        self.tables.contains_key(&table_of(reference))
    }

    pub(super) fn copy_of(&self, reference: &str) -> Option<(SchemaRef, StageData)> {
        self.copies.lock().unwrap().get(&table_of(reference)).cloned()
    }

    pub(super) fn keep_copy(&self, reference: &str, schema: SchemaRef, copy: StageData) {
        self.copies.lock().unwrap().insert(table_of(reference), (schema, copy));
    }

    pub(super) fn index_of(&self, stage: &str) -> Option<Arc<KeyIndex>> {
        self.indexes.lock().unwrap().get(stage).cloned()
    }

    pub(super) fn keep_index(&self, stage: &str, index: Arc<KeyIndex>) {
        self.indexes.lock().unwrap().insert(stage.to_string(), index);
    }

    pub(super) fn answer(&self, reference: &str, sql: &str) -> Option<Vec<String>> {
        self.answers.lock().unwrap().get(&(table_of(reference), sql.to_string())).cloned()
    }

    pub(super) fn keep_answer(&self, reference: &str, sql: &str, row: Vec<String>) {
        self.answers.lock().unwrap().insert((table_of(reference), sql.to_string()), row);
    }

    pub fn rows(&self) -> u64 {
        self.tables.values().map(StageData::rows).sum()
    }

    pub fn bytes(&self) -> usize {
        self.tables.values().map(StageData::bytes).sum()
    }
}

/// What a call gives back.
#[derive(Debug, Default)]
pub struct Reply {
    /// Rows of each output, in the order the file names them.
    pub outputs: Vec<(String, Vec<RecordBatch>)>,
    /// Rows written, by table.
    pub written: Vec<(String, usize)>,
    pub warnings: Vec<String>,
}

/// The stages whose rows are the same for every call: no input of the file goes into them.
pub fn shared_stages(ir: &PipelineIR) -> Vec<String> {
    let mut own: HashSet<&str> = HashSet::new();
    let mut shared = Vec::new();
    for id in &ir.topo_order {
        let Some(s) = ir.stages.get(id) else { continue };
        let changes = matches!(s.kind, StageKind::FlowInput { .. } | StageKind::ExecDb { .. }) || s.kind.is_sink();
        if changes || s.dependencies.iter().any(|d| own.contains(d.as_str())) {
            own.insert(id);
        } else {
            shared.push(id.clone());
        }
    }
    shared
}

/// Compute what all calls share.
pub async fn prepare(ir: &PipelineIR, resolved: &ResolvedParams, cfg: &EngineConfig) -> Result<Shared> {
    let mut exec = Executor::new(ir, resolved, cfg, false)?;
    keep_results(&mut exec)?;
    let stages = shared_stages(ir);
    for (n, id) in stages.iter().enumerate() {
        cfg.progress.enter(id, n + 1, stages.len())?;
        let stage = exec.stage(id)?;
        Box::pin(exec.run_stage(stage)).await.with_context(|| format!("stage '{id}'"))?;
        exec.check_inputs(id).await?;
        // DataFusion would read the file again for every call.
        if !exec.tables.contains_key(id) && exec.ctx.table_exist(id.as_str())? {
            let mut out = exec.store.writer();
            let mut rows = exec.open(id).await?;
            out.push(RecordBatch::new_empty(rows.schema()))?;
            while let Some(b) = rows.next().await? {
                out.push(b)?;
            }
            exec.register(id, out.finish()?)?;
        }
        exec.release_inputs(stage);
    }
    Ok(Shared {
        stages: stages.into_iter().collect(),
        tables: std::mem::take(&mut exec.tables),
        row_counts: std::mem::take(&mut exec.row_counts),
        source_counts: std::mem::take(&mut exec.source_counts),
        pii: exec.pii.clone(),
        warnings: std::mem::take(&mut exec.out.warnings),
        copies: Mutex::default(),
        indexes: Mutex::default(),
        answers: Mutex::default(),
    })
}

/// Outputs and stages named in contracts are read at the end.
fn keep_results(exec: &mut Executor<'_>) -> Result<()> {
    for (name, reference) in &exec.ir.outputs {
        exec.keep_stage_of(reference).with_context(|| format!("output '{name}'"))?;
    }
    for c in contract_checks(exec.ir) {
        for t in parse_contract(&c.id, &c.assertion)?.terms() {
            exec.keep_stage_of(&t.stage).with_context(|| format!("contract '{}'", c.id))?;
        }
    }
    Ok(())
}

/// Run the file on `inputs`, by name, and write what its `sink.db` nodes write. Each input must have
/// the columns that `[input.…]` asks for, in that order.
pub async fn call(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    shared: &Shared,
    inputs: Vec<(String, RecordBatch)>,
) -> Result<Reply> {
    let done: HashSet<String> = inputs.iter().map(|(n, _)| n.clone()).collect();
    call_with(ir, resolved, cfg, shared, inputs, done, HashMap::new(), true).await
}

/// Run a flow test in memory: never publishes anything, checks subflow inputs, and records
/// source row counts so `RAW_COUNT()` contracts include any provided reject rows.
pub(crate) async fn call_test(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    shared: &Shared,
    inputs: Vec<(String, RecordBatch)>,
    done_stages: HashSet<String>,
    source_counts: HashMap<String, SourceCounts>,
) -> Result<Reply> {
    call_with(ir, resolved, cfg, shared, inputs, done_stages, source_counts, false).await
}

#[allow(clippy::too_many_arguments)]
async fn call_with(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    shared: &Shared,
    inputs: Vec<(String, RecordBatch)>,
    done_stages: HashSet<String>,
    source_counts: HashMap<String, SourceCounts>,
    allow_publish: bool,
) -> Result<Reply> {
    let mut exec = Executor::with_lineage(ir, resolved, cfg, false, shared.pii.clone())?;
    keep_results(&mut exec)?;
    exec.shared = Some(shared);
    exec.done.clone_from(&shared.stages);
    exec.source_counts.clone_from(&shared.source_counts);
    exec.source_counts.extend(source_counts);
    for (table, data) in &shared.tables {
        exec.register(table, data.clone())?;
    }
    // Also of tables that no call reads.
    exec.row_counts.clone_from(&shared.row_counts);
    for (name, rows) in inputs {
        let data = exec.write_all(vec![rows])?;
        exec.register(&name, data)?;
        exec.done.insert(name);
    }
    for stage_id in &done_stages {
        exec.done.insert(stage_id.clone());
    }
    // `stage_all` skips stages already in `done`, so subflow input checks on them run here.
    for stage_id in ir.topo_order.iter().filter(|id| done_stages.contains(*id)) {
        exec.check_inputs(stage_id).await?;
    }
    Box::pin(stage_all(&mut exec, ir, resolved)).await?;
    let mut outputs = Vec::with_capacity(ir.outputs.len());
    for (name, reference) in &ir.outputs {
        let rows = exec.load(reference).await.with_context(|| format!("output '{name}'"))?;
        outputs.push((name.clone(), rows));
    }
    let staged = exec.out;
    if !allow_publish || staged.database_steps.is_empty() {
        return Ok(Reply { outputs, written: Vec::new(), warnings: staged.warnings.clone() });
    }
    let done = publish_run(ir, resolved, &EngineConfig { emit_audit_bundle: false, ..cfg.clone() }, staged).await?;
    let written = done.sinks.into_iter().map(|s| (s.uri, s.rows)).collect();
    Ok(Reply { outputs, written, warnings: done.warnings })
}

/// A pipeline to try without writing anything.
#[derive(Debug)]
pub struct Dry {
    pub ir: PipelineIR,
    /// Nodes that are left out because they change a database or a file.
    pub writes: Vec<String>,
    /// Outputs that need the answer of such a node, so they cannot be told.
    pub unknown: Vec<String>,
}

/// Leave out what writes, and what comes after it.
pub fn without_writes(ir: &PipelineIR) -> Dry {
    let mut ir = ir.clone();
    let (mut gone, mut writes) = (HashSet::new(), Vec::new());
    for id in &ir.topo_order {
        let s = &ir.stages[id];
        let changes = s.kind.is_sink() || matches!(s.kind, StageKind::ExecDb { .. });
        if changes {
            writes.push(id.clone());
        }
        if changes || s.dependencies.iter().any(|d| gone.contains(d)) {
            gone.insert(id.clone());
        }
    }
    let lost = |reference: &str| gone.contains(reference.split('.').next().unwrap_or(reference));
    let unknown = ir.outputs.iter().filter(|(_, r)| lost(r)).map(|(n, _)| n.clone()).collect();
    ir.outputs.retain(|(_, r)| !lost(r));
    ir.tests.retain(|t| match t {
        TestSpec::ContractTest { id, assertion, .. } => {
            parse_contract(id, assertion).map_or(true, |c| !c.terms().any(|t| lost(&t.stage)))
        }
        _ => true,
    });
    ir.stages.retain(|id, _| !gone.contains(id));
    ir.topo_order.retain(|id| !gone.contains(id));
    Dry { ir, writes, unknown }
}

/// Files that [`prepare`] reads, to see when they change. A folder or a pattern gives the files that
/// are there now.
pub fn shared_files(ir: &PipelineIR, resolved: &ResolvedParams, cfg: &EngineConfig) -> Result<Vec<PathBuf>> {
    // With a progress of its own: a service asks this every second with the same `cfg`, and every
    // Executor adds its folders to the progress it is given, which nothing takes out again.
    let cfg = &EngineConfig { progress: Arc::default(), ..cfg.clone() };
    let exec = Executor::with_lineage(ir, resolved, cfg, true, PiiLineageReport::default())?;
    let mut out = Vec::new();
    for id in shared_stages(ir) {
        let stage = exec.stage(&id)?;
        if stage.remote.is_some() {
            continue;
        }
        let (uri, ext) = match &stage.kind {
            StageKind::SourceCsv { uri, .. } => (uri, "csv"),
            StageKind::SourceParquet { uri, .. } => (uri, "parquet"),
            StageKind::SourceFixed { uri, .. } => (uri, "dat"),
            StageKind::SourceFormat { uri, .. } => (uri, if stage.kind.file_format() == Some("fixed") { "dat" } else { "csv" }),
            StageKind::SourceTree { uri, xml, .. } => (uri, if *xml { "xml" } else { "json" }),
            StageKind::SourceExcel { uri, .. } => (uri, "xlsx"),
            _ => continue,
        };
        if let StageKind::SourceFormat { format, .. } = &stage.kind {
            out.extend(format.versions.iter().flat_map(|v| v.code_tables().into_iter().chain([v.path.clone()])).map(PathBuf::from));
        }
        out.extend(exec.source_files(&id, uri, ext, None).with_context(|| format!("stage '{id}'"))?);
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// Does [`prepare`] read something whose changes cannot be seen from here, such as a database?
pub fn reads_elsewhere(ir: &PipelineIR) -> bool {
    shared_stages(ir).iter().filter_map(|id| ir.stages.get(id)).any(|s| {
        s.remote.is_some() || matches!(s.kind, StageKind::SourceDb { .. })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A service asks for these files every second, for as long as it is loaded.
    #[test]
    fn listing_the_shared_files_leaves_nothing_behind() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("a.csv"), "k\nx\n").unwrap();
        let md = format!("~~~~toml pipeline\nid = \"p\"\n~~~~\n\n~~~~toml node\nid = \"src\"\ntype = \"source.file\"\nuri = \"{}/a.csv\"\n[schema]", d.path().display().to_string().replace('\\', "/"))
            + "\nk = \"string\"\n~~~~\n\n~~~~toml node\nid = \"out\"\ntype = \"sink.file\"\ninput = \"src\"\nuri = \"o.csv\"\n~~~~\n";
        let ir = ir::compile_pipeline(&pipemd::parse_pipe_md(&md).unwrap(), &ir::ProjectDefaults::default()).unwrap();
        let resolved = ir::resolve_params(std::path::Path::new("."), &[], &[], "dev", &HashMap::new(), None).unwrap();
        let cfg = EngineConfig::default();
        for _ in 0..3 {
            shared_files(&ir, &resolved, &cfg).unwrap();
        }
        assert!(cfg.progress.folders().is_empty(), "{:?}", cfg.progress.folders());
    }
}
