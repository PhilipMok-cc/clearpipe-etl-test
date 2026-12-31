//! Runs a compiled pipeline in two steps.
//!
//! 1. [`stage_pipeline`] computes every stage and writes all outputs to staging paths, then checks
//!    contracts and circuit breakers. Nothing a consumer can see has changed yet.
//! 2. [`publish_run`] moves the staged outputs to their targets and writes the audit bundle.
//!
//! A stage is computed once. Its output goes through [`StageStore`], so a large result spills to
//! disk instead of filling memory. Only the reference side of a [range] in `transform.lookup`, the keys and the
//! largest group of `transform.waterfall` and one key partition of dedup / SCD2 are held in memory whole.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::{bail, Context, Result};
use connectors::rules::TableRules;
use connectors::db::{bind_named, controls_transaction, delete_part, ends_transaction, select_all, statement, BoundSql, Database, TableWrite, WriteMode};
use connectors::{stream_excel, stream_tree, ExcelSpec, FileScript, NvmeCache, TextEncoding, TreeSpec};
use datafusion::arrow::array::{Array, AsArray, Date32Array, Decimal128Array, RecordBatch, RecordBatchOptions, StringArray, UInt32Array, UInt64Array};
use datafusion::arrow::compute::{cast, concat_batches, filter_record_batch, max, not, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, Int64Type, SchemaRef, UInt64Type};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::TableProvider;
use datafusion::common::config::ConfigNonZeroUsize;
use datafusion::common::hash_utils::{create_hashes, RandomState};
use datafusion::common::{Column, DataFusionError, ScalarValue};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::provider_as_source;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::type_coercion::binary::comparison_coercion;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::metadata::KeyValue;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::prelude::{
    CsvReadOptions, DataFrame, ParquetReadOptions, SessionConfig, SessionContext,
};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{execute_stream, execute_stream_partitioned, ExecutionPlan};
use futures::{Future, StreamExt};
use connectors::FixedWriteSpec;
use ir::format::{FormatFiles, FormatFolder};
use ir::output::CsvOutput;
use ir::rules::Rules;
use ir::{
    analyze_pii_lineage, expand_uri_template, fill_names, normalize_table_ref, CircuitBreakerConfig, ColumnSpec, Connection, FieldType,
    JoinContractIr, JoinKey, LookupRangeIr, MapOutput, ParamSource, ParamValue, PiiLineageReport, PipelineIR, PreflightConfig,
    ResolvedParams,
    StageKind, StageNode, TestSpec, UnmappedPolicy,
};
use operators::{
    apply_pii_to_batches, build_composite_key, check_circuit_breaker, check_min_rows,
    check_preflight, discard_staging, evaluate_contract, execute_decision_fsm, execute_dedup,
    execute_scd2_from, continue_alloc_seq, execute_waterfall, WaterfallPlanner, has_null_key, max_surrogate_key, parse_contract,
    parse_naive_date_to_days, prepare_staging_path, publish_staging_barrier, release_staging,
    staging_folder, sweep_staging, split_batch_by_port_id, stream_csv, write_signed_audit_bundle, AuditBundleContract,
    AuditBundleInput, AuditBundleParam, AuditBundleTable, Cardinality, CircuitBreakerSpec, ContractCheck,
    ContractMetric, ContractOutcome, ContractTerm, CsvFormat, CsvReadSpec, FsmConfig, FsmTransitionSpec,
    MissPolicy, OverlapPolicy, PiiTransformMode, PreflightSpec, RangeIndex, RangeLookupConfig,
    RangeMode, RowSink, Scd2Config, SourceCounts, StageAuditStats, StagingArtifact,
    ViolationPolicy, WaterfallConfig, WaterfallMode, WaterfallOrderSpec, WaterfallPassSpec,
};
use operators::text_file::{is_gzip, OutputFile, Through};
use regex::Regex;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

pub mod call;
mod calls;
mod checks;
mod dataset;
mod done;
mod each;
mod early;
mod files;
mod fixed;
pub(crate) mod format;
mod live;
pub mod look;
mod overview;
pub(crate) mod parquet;
mod pivot;
mod record;
mod remembered;
mod remote;
pub(crate) mod rules;
mod scd2;
pub use scd2::upkeep as dimension;
mod sent;
mod trial;
mod tree;
mod weight;
pub use whole::read_source;
pub use checks::{checked_days, checked_runs, Checked, CheckedDay, CheckedRun};
pub use times::NodeTime;
pub use record::{observed, run_records, RunRecord, Used};
pub use types::{check_expressions, output_types};
pub use weight::{weight, Weight};
pub use overview::{source_overview, Overview, OverviewColumn, SuggestedCheck, OVERVIEW_ROWS};
pub use trial::{try_format, Trial, TrialColumn, TrialOptions, TrialOutput, TrialRow};
mod surrogate;
mod times;
mod target;
mod totals;
mod types;
mod whole;
pub use sent::{list_sent, sent_from, settle_sent, SentAs, SentRow, SentTo, Service};
pub use surrogate::{find_key, list_key_maps, KeyMapInfo};
use early::{EarlySink, Flow};
use live::{Closing, Live, ReadEnd};
pub use remembered::with_remembered;
pub use dataset::{dataset_days, DatasetDay, DatasetPlaces};
pub(crate) use dataset::{expected_columns, marks_in};
use surrogate::{lock_shared_files, KeyMap};

use crate::progress::STOPPED;
use crate::order::{in_turn as in_turn_plan, settle};
use crate::convert::{format_cell, param_to_scalar};
use crate::relational::{
    aggregate_sql, align, changes_sql, column, compared_columns, distinct_sql, duplicate_keys_sql, filtered,
    join_sql, keep_first, count_each_sql, key_with_nulls, plan_keys, quote, right_columns, sums_floats, union_schema,
    KeyPlan, KeyRisk, CHANGE_TYPE, SEQ,
};
use crate::key_index::{KeyIndex, KeyReader, Keys, Miss, Probed};
use crate::memory::{Memory, QueryPool};
use crate::progress::Progress;
use crate::store::{columns_named, rows_size, sweep_temp_dirs, BatchReader, StageData, StageStore, StageWriter, Temporary, MAX_BATCH_ROWS};
use crate::udf::register_builtin_udfs;

const DEV_PII_KEY: &str = crate::udf::DEV_TOKEN_KEY;

/// How personal data is shown to whoever looks at rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Personal {
    /// Hidden from everybody: `C***0` in a node, tokens in a query.
    #[default]
    Hidden,
    /// Only the shape of a value, which does not let itself be found out by trying.
    Shape,
    /// As it is.
    Plain,
}

impl Personal {
    pub fn name(self) -> &'static str {
        ["hidden", "shape", "plain"][self as usize]
    }
}

impl std::str::FromStr for Personal {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        [Self::Hidden, Self::Shape, Self::Plain].into_iter().find(|p| p.name() == s).ok_or_else(|| "use hidden, shape or plain".to_string())
    }
}

#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Only for looking at a node; what a run writes does not depend on it.
    pub personal: Personal,
    /// 0: what the machine has to spare, shared with the other runs of this program.
    pub memory_limit_mb: usize,
    pub target_partitions: usize,
    pub broadcast_threshold_mb: usize,
    pub cache_dir: Option<PathBuf>,
    pub pii_key: String,
    pub emit_audit_bundle: bool,
    /// Watch this to see how far a run is, or to stop it.
    pub progress: Arc<Progress>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            personal: Personal::Hidden,
            memory_limit_mb: 0,
            target_partitions: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4),
            broadcast_threshold_mb: 128,
            cache_dir: None,
            pii_key: std::env::var(crate::udf::TOKEN_KEY).ok().filter(|k| !k.trim().is_empty()).unwrap_or_else(|| DEV_PII_KEY.to_string()),
            emit_audit_bundle: true,
            progress: Arc::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SinkOutputSummary {
    pub stage_id: String,
    pub uri: String,
    pub rows: usize,
    /// How a database sink was loaded, such as `COPY`; `None` for files.
    pub method: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RunSummary {
    pub pipeline_id: String,
    pub run_id: String,
    pub sinks: Vec<SinkOutputSummary>,
    /// In the order in which they were computed.
    pub nodes: Vec<NodeTime>,
    pub contracts: Vec<ContractOutcome>,
    pub audit_bundle_path: Option<String>,
    pub pii_tainted_stages: HashMap<String, Vec<String>>,
    /// Things that did not stop the run but that someone should look at.
    pub warnings: Vec<String>,
    /// Bytes that went to disk because the memory was too small.
    pub on_disk: usize,
}

#[derive(Debug, Clone)]
pub struct PeekResult {
    /// The output that is shown.
    pub stage_id: String,
    /// All outputs of the node, when it has more than one.
    pub outputs: Vec<String>,
    pub masked_columns: Vec<String>,
    pub columns: Vec<String>,
    /// Nothing for a type that a file cannot declare.
    pub types: Vec<Option<ir::FieldType>>,
    pub rows: Vec<Vec<String>>,
    pub total_rows: usize,
}

/// Build a DataFusion `SessionContext` that keeps to the memory limit and can write to disk.
pub fn build_session_context(cfg: &EngineConfig) -> Result<SessionContext> {
    let temp = Temporary::new("clearpipe-sort-").context("failed to create sort spill directory")?;
    session_context(cfg.target_partitions, Arc::new(QueryPool::with_temp(memory_of(cfg), temp)))
}

fn session_context(threads: usize, pool: Arc<QueryPool>) -> Result<SessionContext> {
    let disk = match pool.temp_path() {
        Some(dir) => DiskManagerBuilder::default().with_mode(DiskManagerMode::Directories(vec![dir.to_path_buf()])),
        None => DiskManagerBuilder::default(),
    };
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .with_disk_manager_builder(disk)
        .build()?;
    // Plain Utf8 everywhere: rows read back from Parquet must have the same types as fresh ones.
    let session_cfg = SessionConfig::new()
        .with_target_partitions(threads.max(1))
        .set_bool("datafusion.execution.parquet.schema_force_view_types", false)
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false);
    let ctx = crate::joins::context(session_cfg, Arc::new(runtime_env));
    register_builtin_udfs(&ctx);
    Ok(ctx)
}

/// The columns as `c0`, `c1` and so on: a query may return two columns of one name.
fn numbered(b: &RecordBatch) -> Result<RecordBatch> {
    let schema = b.schema();
    let fields: Vec<_> = schema.fields().iter().enumerate().map(|(i, f)| f.as_ref().clone().with_name(format!("c{i}"))).collect();
    let options = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
    Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), b.columns().to_vec(), &options)?)
}

/// `max_threads` in a parameter set is a ceiling: it never asks for more threads than cores.
fn max_threads(cfg: &EngineConfig, resolved: &ResolvedParams) -> Result<usize> {
    let cores = cfg.target_partitions.max(1);
    match resolved.env.get("max_threads") {
        None => Ok(cores),
        Some(v) => match v.trim().parse::<usize>() {
            Ok(n) if n > 0 => Ok(n.min(cores)),
            _ => bail!("max_threads must be a whole number of 1 or more, not '{v}'"),
        },
    }
}

fn memory_of(cfg: &EngineConfig) -> Arc<Memory> {
    match cfg.memory_limit_mb {
        0 => Memory::of_this_machine(),
        mb => Memory::of(mb.max(64) << 20),
    }
}

/// Bind only `$param` placeholders actually referenced in `sql` to strongly-typed `ScalarValue`s.
pub fn bind_sql_params(
    sql: &str,
    params: &HashMap<String, ir::ParamValue>,
) -> Result<HashMap<String, ScalarValue>> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"\$([A-Za-z_][A-Za-z0-9_]*)").expect("valid param regex"));

    let mut bound = HashMap::new();
    for caps in re.captures_iter(sql) {
        let name = &caps[1];
        if bound.contains_key(name) {
            continue;
        }
        let val = params
            .get(name)
            .with_context(|| format!("SQL references unknown parameter '${name}'"))?;
        bound.insert(name.to_string(), param_to_scalar(val)?);
    }
    Ok(bound)
}

/// Execute a compiled `PipelineIR` with default engine config.
pub async fn run_pipeline(ir: &PipelineIR, resolved: &ResolvedParams) -> Result<RunSummary> {
    run_pipeline_with_config(ir, resolved, &EngineConfig::default()).await
}

/// Compute, check, then publish. An error before publishing leaves every target untouched.
pub async fn run_pipeline_with_config(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
) -> Result<RunSummary> {
    let staged = stage_pipeline(ir, resolved, cfg).await?;
    publish_run(ir, resolved, cfg, staged).await
}

/// How long a run may take to end by itself after it was asked to stop.
const TIME_TO_STOP: Duration = Duration::from_secs(3);

/// The same, but when `stop` completes before publishing begins, the run ends with an error.
/// Publishing is short and always done to the end. A run that fails leaves no files behind, even
/// when the program ends right after it.
pub async fn run_pipeline_until(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    stop: impl Future<Output = ()>,
) -> Result<RunSummary> {
    match stage_until(ir, resolved, cfg, stop).await {
        Ok(staged) => publish_run(ir, resolved, cfg, staged).await,
        Err(e) => {
            // A thread that reads a file notices only after its present block that the run is over,
            // and until then it would keep these.
            for d in cfg.progress.folders().iter().chain(&unfinished_folders(ir, resolved)) {
                delete(d).await;
            }
            Err(e)
        }
    }
}

async fn stage_until(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    stop: impl Future<Output = ()>,
) -> Result<StagedRun> {
    let mut stage = std::pin::pin!(stage_pipeline(ir, resolved, cfg));
    tokio::select! {
        // Looked at first: a run that is asked to stop when it is just ready does not publish.
        biased;
        () = stop => cfg.progress.stop(),
        r = &mut stage => return r,
    }
    // It looks between two batches of rows. A long sort has none for a while.
    if let Ok(r) = tokio::time::timeout(TIME_TO_STOP, &mut stage).await {
        r?;
    }
    if changes_at_once(ir, resolved) {
        bail!("{STOPPED}, but its SQL that the database makes permanent at once cannot be undone");
    }
    bail!(STOPPED)
}

/// Delete a folder that another thread may still be writing to.
async fn delete(folder: &Path) {
    release_staging(folder);
    for _ in 0..100 {
        match fs::remove_dir_all(folder) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => tokio::time::sleep(Duration::from_millis(10)).await,
            _ => return,
        }
    }
}

/// Everything a run produced that is not visible to consumers yet. Dropping it without calling
/// [`publish_run`] deletes the staged files.
#[derive(Debug)]
pub struct StagedRun {
    pub run_id: String,
    pub attempt_id: u64,
    pub sinks: Vec<SinkOutputSummary>,
    /// Sink outputs first, then SCD2 dimension files.
    pub artifacts: Vec<StagingArtifact>,
    dimension_artifacts: Vec<StagingArtifact>,
    pub contracts: Vec<ContractOutcome>,
    pub warnings: Vec<String>,
    on_disk: usize,
    database_steps: Vec<DatabaseStep>,
    /// `post_sql` of sources, run after everything else.
    last_steps: Vec<DatabaseStep>,
    databases: OpenDatabases,
    /// Files for servers, kept in `outbox` until they are sent.
    outgoing: Vec<remote::Outgoing>,
    /// Rows for services.
    calls: Vec<calls::Calls>,
    outbox: Option<Temporary>,
    /// Held until the run has ended, so that no other run gives out the same numbers or changes the
    /// same dimension.
    key_locks: Vec<fs::File>,
    pii_tainted_stages: HashMap<String, Vec<String>>,
    /// For the conditions of the next load.
    totals: Vec<totals::NewTotals>,
    /// Abandoned staging folders from earlier runs cut off while publishing.
    cut_off: Vec<PathBuf>,
    read: Vec<record::Used>,
    times: times::Times,
    /// The columns of each sink.
    columns: HashMap<String, Vec<(String, String)>>,
}

/// Something the publish step does in a database.
#[derive(Debug)]
struct DatabaseStep {
    stage_id: String,
    connection: String,
    action: DatabaseAction,
}

#[derive(Debug)]
enum DatabaseAction {
    /// The setting the statements come from, and the statements.
    Sql(&'static str, Vec<BoundSql>),
    Write { mode: String, write: TableWrite, data: StageData },
}

/// Connections with an open transaction, by name. Everything a run changes in one database is one
/// transaction, from the first `pre_sql` or `exec.db` to the end of the run. Dropping them undoes it.
#[derive(Default)]
struct OpenDatabases {
    clients: HashMap<String, Database>,
    /// Statements that made their changes permanent at once.
    permanent: Vec<String>,
}

impl std::fmt::Debug for OpenDatabases {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.clients.keys()).finish()
    }
}

impl OpenDatabases {
    async fn get(&mut self, ir: &PipelineIR, resolved: &ResolvedParams, name: &str) -> Result<&mut Database> {
        if !self.clients.contains_key(name) {
            let mut client = open_database(ir, resolved, name).await?;
            client.begin().await?;
            self.clients.insert(name.to_string(), client);
        }
        Ok(self.clients.get_mut(name).expect("just added"))
    }

    async fn run(
        &mut self,
        ir: &PipelineIR,
        resolved: &ResolvedParams,
        name: &str,
        key: &str,
        sql: &[BoundSql],
    ) -> Result<()> {
        let kind = connection(resolved, name)?.kind;
        for s in sql {
            let client = self.get(ir, resolved, name).await?;
            let done = client.run_sql(s).await.context(key.to_string());
            // Even when it fails: what came before it is permanent by then.
            if ends_transaction(kind, &s.sql) {
                self.permanent.push(first_line(&s.sql));
            }
            done?;
        }
        Ok(())
    }

    /// What a failed run leaves behind.
    fn outcome(&self) -> String {
        match self.permanent.last() {
            None => "nothing was changed".to_string(),
            Some(s) => format!("cannot be undone: everything up to '{s}', which this database makes permanent at once"),
        }
    }
}

fn first_line(sql: &str) -> String {
    let line = sql.trim().lines().next().unwrap_or_default();
    match line.char_indices().nth(80) {
        Some((at, _)) => format!("{}…", &line[..at]),
        None => line.to_string(),
    }
}

impl StagedRun {
    fn keep_checks(&mut self, ir: &PipelineIR, resolved: &ResolvedParams, cfg: &EngineConfig, published: bool) {
        if !cfg.emit_audit_bundle {
            return;
        }
        if let Err(e) = checks::save(ir, resolved, &self.run_id, &self.contracts, published) {
            self.warnings.push(format!("the results of the checks could not be recorded in '{}': {e:#}", resolved.state_dir.display()));
        }
    }
}

impl Drop for StagedRun {
    fn drop(&mut self) {
        for a in self.artifacts.iter().chain(&self.dimension_artifacts) {
            if let Some(dir) = Path::new(&a.target_uri).parent() {
                discard_staging(dir, &self.run_id, self.attempt_id);
            }
        }
    }
}

/// Step 1: compute all stages into staging files and verify contracts and circuit breakers.
pub async fn stage_pipeline(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
) -> Result<StagedRun> {
    remembered::check_read(ir, resolved)?;
    let ir = &*ir.with_formats(&param_texts(resolved))?;
    sweep_temp_dirs();
    let cut_off = sweep_staging(&output_dirs(ir, resolved));
    let mut exec = Executor::new(ir, resolved, cfg, false)?;
    exec.out.cut_off = cut_off;
    let done = Box::pin(stage_all(&mut exec, ir, resolved)).await;
    if done.is_err() {
        exec.stop_sinks().await;
    }
    match done {
        Err(e) if !exec.out.databases.permanent.is_empty() => Err(e.context(exec.out.databases.outcome())),
        Err(e) => Err(e),
        Ok(()) => {
            exec.tell_about_disk();
            Ok(exec.out)
        }
    }
}

async fn stage_all(exec: &mut Executor<'_>, ir: &PipelineIR, resolved: &ResolvedParams) -> Result<()> {
    exec.out.key_locks = lock_shared_files(ir, resolved).await?;
    let checks = contract_checks(ir);
    let mut contracts = Vec::with_capacity(checks.len());
    for c in &checks {
        let contract = parse_contract(&c.id, &c.assertion)?;
        for t in contract.terms() {
            exec.keep_stage_of(&t.stage)
                .with_context(|| format!("contract '{}'", c.id))?;
        }
        contracts.push(contract);
    }

    exec.flow = Flow::plan(ir, &exec.kept);
    let mut breakers: Vec<(&str, u64, &CircuitBreakerConfig)> = Vec::new();
    let order = exec.flow.order.clone();
    for (n, stage_id) in order.iter().enumerate() {
        if exec.done.contains(stage_id) {
            continue;
        }
        exec.cfg.progress.enter(stage_id, n + 1, order.len())?;
        let since = Instant::now();
        let stage = exec.stage(stage_id)?;
        exec.prepare_sinks(stage)?;
        let mut written = None;
        let done = match stage.kind.is_sink() {
            true => {
                let sink = match &stage.kind {
                    StageKind::SinkDb { .. } => exec.stage_database_write(stage).await,
                    StageKind::SinkCall { .. } => Box::pin(exec.prepare_calls(stage)).await,
                    _ => exec.write_sink(stage).await,
                };
                sink.map(|rows| written = Some(rows)).map_err(crate::stop::plain).with_context(|| format!("sink '{stage_id}'"))
            }
            false => exec.run_stage(stage).await.map_err(crate::stop::plain).with_context(|| format!("stage '{stage_id}'")),
        };
        exec.after_reading(stage, done).await?;
        if let Some(input) = stage.kind.sink_input() {
            if let Ok((_, schema)) = exec.input_schema(input).await {
                exec.out.columns.entry(stage.id.clone()).or_insert_with(|| record::columns_of(&schema));
            }
        }
        if let (Some(rows), Some(cb)) = (written, circuit_breaker(&stage.kind)) {
            breakers.push((&stage.id, rows, cb));
        }
        exec.check_inputs(stage_id).await?;
        exec.note_time(stage, since, written);
        exec.release_inputs(stage);
    }
    // The nodes may have been computed in another order.
    let place = |id: &str| ir.topo_order.iter().position(|t| t == id);
    exec.out.sinks.sort_by_key(|s| place(&s.stage_id));

    // All of them, so that whoever looks for the reason sees everything that does not agree.
    let mut broken = None;
    for (c, contract) in checks.iter().zip(&contracts) {
        match exec.check_contract(c, contract).await {
            Ok(outcome) => {
                if !outcome.passed && c.on_fail == "fail_job" && broken.is_none() {
                    broken = Some(format!("RECONCILIATION_CONTRACT_FAILED [{}]: {} (staged outputs NOT published)", outcome.id, outcome.message));
                }
                exec.out.contracts.push(outcome);
            }
            Err(e) if broken.is_none() => return Err(e),
            Err(_) => {}
        }
    }
    // Nothing is published yet; `publish_all` says so once it is.
    exec.out.keep_checks(ir, resolved, exec.cfg, false);
    if let Some(why) = broken {
        bail!(why);
    }

    for (stage_id, rows, cb) in &breakers {
        let (source_rows, reject_rows) = exec.upstream_counts(stage_id).await?;
        check_circuit_breaker(
            stage_id,
            *rows,
            reject_rows,
            source_rows,
            &CircuitBreakerSpec {
                max_reject_rate: cb.max_reject_rate,
                max_row_drop_pct: cb.max_row_drop_pct,
            },
        )?;
    }
    exec.out.read = record::read_by(ir, resolved, &exec.reads);
    exec.out.artifacts.append(&mut exec.out.dimension_artifacts);
    let mut last = std::mem::take(&mut exec.out.last_steps);
    exec.out.database_steps.append(&mut last);
    Ok(())
}

/// The rows of a sink while they are divided; no stage can have these names.
const TO_MERGE: &str = "__to_merge";
const TO_DELETE: &str = "__to_delete";

fn only_columns(schema: &Schema, names: &[String]) -> Result<Schema> {
    let list = names.iter().map(|n| Ok(schema.index_of(n)?)).collect::<Result<Vec<_>>>()?;
    Ok(schema.project(&list)?)
}

fn circuit_breaker(k: &StageKind) -> Option<&CircuitBreakerConfig> {
    match k {
        StageKind::SinkParquet { circuit_breaker, .. }
        | StageKind::SinkTree { circuit_breaker, .. }
        | StageKind::SinkFixed { circuit_breaker, .. }
        | StageKind::SinkExcel { circuit_breaker, .. }
        | StageKind::SinkCsv { circuit_breaker, .. }
        | StageKind::SinkCall { circuit_breaker, .. }
        | StageKind::SinkDb { circuit_breaker, .. } => circuit_breaker.as_ref(),
        _ => None,
    }
}

/// Step 2: make the staged outputs visible and write the audit bundle.
///
/// All tables of one connection are written in one transaction. The transactions are committed
/// last, after the files are in place, so any error before that leaves tables and files as they
/// were.
///
/// Files for servers are sent first, under other names, because that takes longest and fails most.
/// They get their names after the tables are written and before the local files are in place.
///
/// Rows for services cannot be taken back. They are sent when the tables are written but not
/// permanent, so whatever stops the sending leaves everything else as it was.
pub async fn publish_run(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    staged: StagedRun,
) -> Result<RunSummary> {
    let mut uploads = remote::Uploads::default();
    let mut sent = 0;
    let done = Box::pin(publish_all(ir, resolved, cfg, staged, &mut uploads, &mut sent)).await;
    if done.is_err() {
        uploads.discard().await;
    }
    match sent {
        0 => done,
        n => done.with_context(|| format!("{n} rows had been sent to the service by then; the next run leaves them out")),
    }
}

async fn publish_all(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    mut staged: StagedRun,
    uploads: &mut remote::Uploads,
    sent: &mut usize,
) -> Result<RunSummary> {
    uploads.send(resolved, &staged.outgoing, &staged.run_id, &mut staged.times).await?;
    let steps = std::mem::take(&mut staged.database_steps);
    let mut databases = std::mem::take(&mut staged.databases);
    let mut names: Vec<String> = databases.clients.keys().cloned().collect();
    names.sort();
    for s in &steps {
        if !names.contains(&s.connection) {
            names.push(s.connection.clone());
        }
    }
    // Find out that a server is down before writing to another one.
    for n in &names {
        databases.get(ir, resolved, n).await?;
    }
    let mut tables = Vec::new();
    for name in &names {
        for s in steps.iter().filter(|s| s.connection == *name) {
            let id = &s.stage_id;
            let since = Instant::now();
            match &s.action {
                DatabaseAction::Sql(key, sql) => {
                    let done = databases.run(ir, resolved, name, key, sql).await;
                    done.with_context(|| format!("stage '{id}' ({})", databases.outcome()))?;
                }
                DatabaseAction::Write { mode, write, data } => {
                    let client = databases.get(ir, resolved, name).await?;
                    let done = client.write_table(write, data.schema(), data.read()?).await;
                    let done = done.with_context(|| {
                        format!("sink '{id}': writing '{}' ({})", write.table, databases.outcome())
                    })?;
                    let mut rows = done.rows;
                    if let Some(m) = &done.missing {
                        let found = format!("{} rows are not in '{}', such as the key '{}'", m.rows, write.table, m.example);
                        if !matches!(ir.stages.get(id).map(|s| &s.kind), Some(StageKind::SinkDb { ignore_missing: true, .. })) {
                            bail!(
                                "sink '{id}': ROWS_NOT_FOUND: {found}. mode = \"update\" adds no rows ({}); use mode = \"merge\" to add them, \
                                 or on_miss = \"ignore\" to leave them out",
                                databases.outcome()
                            );
                        }
                        rows -= m.rows;
                        staged.warnings.push(format!("sink '{id}': {found}; they were left out"));
                    }
                    if let Some(s) = staged.sinks.iter_mut().find(|s| s.stage_id == *id) {
                        s.method = Some(match (&s.method, write.mode) {
                            (_, WriteMode::Delete) => format!("{} rows deleted", done.rows),
                            (Some(before), _) => format!("{before}, {}", done.method),
                            (None, _) => done.method.clone(),
                        });
                    }
                    tables.push(AuditBundleTable {
                        stage_id: id.clone(),
                        target: database_uri(name, &write.table),
                        mode: mode.clone(),
                        method: done.method,
                        rows,
                    });
                }
            }
            staged.times.later(id, since);
        }
        let checked = databases.get(ir, resolved, name).await?.check_constraints().await;
        checked.with_context(|| format!("connection '{name}' ({})", databases.outcome()))?;
    }

    calls::send_all(resolved, &staged.run_id, &mut staged.calls, &mut staged.sinks, sent)
        .await
        .with_context(|| format!("apart from the rows that were sent, {}", databases.outcome()))?;

    let mut marks = done::Marks::new(ir, &staged.artifacts, &staged.outgoing);
    marks.take_away(&uploads.servers).await?;
    if let Err(e) = uploads.publish(&staged.outgoing).await {
        marks.put_back(&uploads.servers, uploads.published() == 0).await;
        return Err(e);
    }
    let mut published: HashSet<PathBuf> = HashSet::new();
    if !staged.artifacts.is_empty() {
        let done = publish_staging_barrier(&staged.artifacts, &staged.run_id, staged.attempt_id);
        if done.is_err() {
            marks.put_back(&uploads.servers, uploads.published() == 0).await;
        }
        published.extend(done.with_context(|| uploads.outcome())?);
    }
    let mut committed: Vec<&str> = Vec::new();
    for name in &names {
        let Some(client) = databases.clients.remove(name) else { continue };
        client.commit().await.with_context(|| {
            format!(
                "PARTIAL_PUBLISH: committing connection '{name}' failed after {} files and these connections \
                 were published: [{}]",
                staged.artifacts.len() + uploads.published(),
                committed.join(", ")
            )
        })?;
        committed.push(name);
    }

    marks.write(&uploads.servers).await.context("PARTIAL_PUBLISH: all outputs are complete, but a .done file could not be written")?;

    settle_cut_off(ir, resolved, std::mem::take(&mut staged.cut_off), &published, &mut staged.warnings);

    for t in &staged.totals {
        if let Err(e) = t.write(&staged.run_id) {
            staged.warnings.push(format!("the totals for the next load to compare with could not be written: {e:#}"));
        }
    }

    let datasets = || ir.stages.values().filter_map(|s| Some((s.dataset.as_ref().filter(|_| s.kind.is_sink())?, *s.path_templates().first()?)));
    for (d, path) in datasets() {
        let Some(keep) = ir.defaults.dataset.keep_of(&d.name) else { continue };
        let done = expand_uri_template(path, resolved).map_err(anyhow::Error::from).and_then(|p| dataset::delete_old_days(d, &p, keep));
        if let Err(e) = done {
            staged.warnings.push(format!("old days of dataset '{}' could not be deleted: {e:#}", d.name));
        }
    }

    if datasets().next().is_some() {
        if let Err(e) = dataset::remember_folders(ir, resolved) {
            staged.warnings.push(format!("the folders of the datasets could not be noted in '{}': {e:#}", resolved.state_dir.display()));
        }
        let places = DatasetPlaces::new(&ir.defaults, resolved);
        let names: std::collections::BTreeSet<&str> = datasets().map(|(d, _)| d.name.as_str()).collect();
        staged.warnings.extend(names.into_iter().filter_map(|n| places.left_behind_note(n)));
    }

    staged.keep_checks(ir, resolved, cfg, true);
    let nodes = staged.times.take();
    let written = record::written_by(ir, resolved, &staged.sinks, &staged.columns);
    if cfg.emit_audit_bundle && !resolved.state_dir.as_os_str().is_empty() {
        let kept = record::RunRecord {
            pipeline: ir.id.clone(),
            run_id: staged.run_id.clone(),
            finished_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            params: audit_params(resolved).into_iter().map(|p| (p.name, p.value)).collect(),
            read: staged.read.clone(),
            written,
            nodes: nodes.clone(),
        };
        if let Err(e) = record::save(&resolved.state_dir, &kept) {
            staged.warnings.push(format!("what the run read and wrote could not be recorded in '{}': {e:#}", resolved.state_dir.display()));
        }
    }

    let mut audit_bundle_path = None;
    if cfg.emit_audit_bundle && !(staged.artifacts.is_empty() && staged.outgoing.is_empty() && tables.is_empty()) {
        // Next to the first local output file; a run without one uses the output folder.
        let places = DatasetPlaces::new(&ir.defaults, resolved);
        let roots: Vec<&Path> = datasets().filter_map(|(d, _)| places.root(&d.name).ok()).collect();
        let data = roots.first();
        let output = staged.artifacts.iter().map(|a| Path::new(&a.target_uri)).find(|p| {
            (resolved.state_dir.as_os_str().is_empty() || !p.starts_with(&resolved.state_dir)) && !roots.iter().any(|d| p.starts_with(d))
        });
        let dir = match output.and_then(Path::parent) {
            Some(d) => Some(d.to_path_buf()),
            None => resolved.env.get("out_dir").filter(|d| !d.contains("://")).map(PathBuf::from),
        };
        // One place for all datasets, and not among their files.
        let dir = dir.or_else(|| Some(data?.join("_audit")));
        if dir.is_none() {
            staged.warnings.push("no audit bundle: the pipeline has no output file and no env.out_dir".to_string());
        }
        if let Some(dir) = dir {
            let bundle = write_signed_audit_bundle(
                &dir,
                &AuditBundleInput {
                    pipeline_id: ir.id.clone(),
                    pipeline_version: ir.version.clone(),
                    run_id: staged.run_id.clone(),
                    attempt_id: staged.attempt_id,
                    epoch: staged.attempt_id,
                    git_commit: detect_git_commit(),
                    binary_version: env!("CARGO_PKG_VERSION").to_string(),
                    params: audit_params(resolved),
                    artifacts: staged.artifacts.iter().chain(staged.outgoing.iter().map(|o| &o.artifact)).cloned().collect(),
                    inputs: serde_json::to_value(&staged.read)?,
                    tables,
                    contracts: staged
                        .contracts
                        .iter()
                        .map(|c| AuditBundleContract {
                            id: c.id.clone(),
                            passed: c.passed,
                            message: c.message.clone(),
                        })
                        .collect(),
                    pii_tainted_stages: staged.pii_tainted_stages.clone(),
                },
            )
            .context("outputs were published, but the audit bundle could not be written")?;
            audit_bundle_path = Some(bundle.to_string_lossy().to_string());
        }
    }

    Ok(RunSummary {
        pipeline_id: ir.id.clone(),
        run_id: staged.run_id.clone(),
        sinks: std::mem::take(&mut staged.sinks),
        nodes,
        contracts: std::mem::take(&mut staged.contracts),
        audit_bundle_path,
        pii_tainted_stages: std::mem::take(&mut staged.pii_tainted_stages),
        warnings: std::mem::take(&mut staged.warnings),
        on_disk: staged.on_disk,
    })
}

/// The values of the parameters as text.
pub fn param_texts(resolved: &ResolvedParams) -> HashMap<String, String> {
    resolved.params.iter().map(|(n, v)| (n.clone(), v.value.clone())).collect()
}

/// Check every format file that a source with parameters in `format_file` can use.
pub fn check_formats(p: &PipelineIR) -> Result<()> {
    for s in p.stages.values() {
        let Some((path, _)) = s.kind.format_files() else { continue };
        if !path.contains("${") {
            continue;
        }
        for file in FormatFiles::fitting(path, &p.defaults).map_err(anyhow::Error::msg)? {
            let format = FormatFiles::load(&file, &p.defaults, &s.id)?;
            format::check_expressions(&format).with_context(|| format!("stage '{}'", s.id))?;
        }
    }
    Ok(())
}

/// Check the format files of a folder: each by itself, and that no two take the same file. Returns
/// the names of the good ones and what is wrong with the others.
pub fn check_format_folder(folder: &str, defaults: &ir::ProjectDefaults) -> Result<(Vec<String>, Vec<(String, anyhow::Error)>)> {
    let all = FormatFolder::load(folder, defaults)?;
    let mut wrong: Vec<(String, anyhow::Error)> = Vec::new();
    let mut good = Vec::new();
    for (name, f) in &all.formats {
        match format::check_expressions(f) {
            Ok(()) => good.push(name.clone()),
            Err(e) => wrong.push((name.clone(), e)),
        }
    }
    for (file, names) in all.clashes() {
        good.retain(|n| !names.contains(&n.as_str()));
        wrong.push((names.join(", "), anyhow::anyhow!("they all fit '{file}'; make 'name' more exact, so that a file fits one format")));
    }
    wrong.extend(all.broken.into_iter().map(|(n, e)| (n, e.into())));
    Ok((good, wrong))
}

/// Check the files of rules directly in `folder`. For each its name, and what it is for or what is
/// wrong with it.
pub fn check_rules_folder(folder: &str, defaults: &ir::ProjectDefaults) -> Vec<(String, Result<String>)> {
    let folder = folder.trim_end_matches('/');
    let mut out = Vec::new();
    for path in ir::rules::format_paths(&defaults.root, folder) {
        let name = path[folder.len() + 1..].trim_end_matches(".format.md");
        // Those of folders below are checked with them, and mistakes in others with the formats.
        if name.contains('/') {
            continue;
        }
        if let Some(found) = check_rules_file(&path, defaults).filter(|f| f.as_ref().map_or_else(|e| !e.is::<ir::IrError>(), |_| true)) {
            out.push((name.to_string(), found));
        }
    }
    out
}

/// What a file of rules is for, or what is wrong with it; `None` when it describes a file.
pub fn check_rules_file(path: &str, defaults: &ir::ProjectDefaults) -> Option<Result<String>> {
    match Rules::load(path, defaults) {
        Ok(r) => r.map(|r| rules::check_file(&r, defaults)),
        Err(e) => Some(Err(e.into())),
    }
}

/// A value for each parameter that is only known when the pipeline runs.
fn stand_ins(p: &PipelineIR) -> HashMap<String, String> {
    let later = p.params.iter().filter(|d| d.default.is_none());
    // Any value of the right type will do.
    let later = later.map(|d| {
        let value = match d.param_type {
            ir::FieldType::String => "x",
            ir::FieldType::Int64 | ir::FieldType::Decimal { .. } | ir::FieldType::Double => "0",
            ir::FieldType::Boolean => "true",
            ir::FieldType::Date => "2000-01-01",
            ir::FieldType::Timestamp => "2000-01-01 00:00:00",
        };
        (d.name.clone(), value.to_string())
    });
    later.collect()
}

/// The values of a pipeline before anybody runs it.
pub fn resolve_stand_ins(root: &Path, p: &PipelineIR, env: &str) -> std::result::Result<ResolvedParams, ir::IrError> {
    let mut sys = ResolvedParams::default_sys(&p.defaults.timezone);
    // The calendar need not have the year of a date that only stands in.
    sys.insert("calendar".into(), String::new());
    ir::resolve_params(root, &p.param_sets, &p.params, env, &stand_ins(p), Some(sys))
}

/// Fails when the environment lacks something the pipeline names. Values that can only be given
/// at run time are not asked for.
pub fn check_env(root: &Path, p: &PipelineIR, env: &str) -> Result<()> {
    let resolved = resolve_stand_ins(root, p, env)?;
    for s in p.stages.values() {
        for t in s.path_templates().into_iter().chain(s.frame.lines().map(|l| l.text.as_str())) {
            match expand_uri_template(t, &resolved) {
                // Secrets are often known only where the pipeline runs.
                Ok(_) | Err(ir::IrError::MissingSecret { .. }) => {}
                Err(e) => return Err(e).with_context(|| format!("stage '{}'", s.id)),
            }
        }
        let connection = s.kind.database();
        for (key, sql) in ir::sql_names::statements(s) {
            let kind = connection.and_then(|c| resolved.connections.get(c)).map(|c| c.kind);
            fill_names(sql, &resolved, kind).with_context(|| format!("stage '{}', {key}", s.id))?;
        }
        if let Some(c) = &s.command {
            connectors::script::locate(root, &c.command[0]).with_context(|| format!("stage '{}'", s.id))?;
        }
        if let Some((_, format)) = s.kind.format_files() {
            format::check_expressions(format).with_context(|| format!("stage '{}'", s.id))?;
        }
        rules::check_rules(s, root).with_context(|| format!("stage '{}'", s.id))?;
    }
    remembered::check_from(p, &resolved)?;
    dataset::check_datasets(p, &resolved)
}

/// Where a run keeps its unfinished files until they are published. Whoever sees the run end without
/// cleaning up can delete these folders, but not when it was already publishing: then they hold the
/// files from before.
pub fn unfinished_folders(ir: &PipelineIR, resolved: &ResolvedParams) -> Vec<PathBuf> {
    let run_id = resolved.sys.get("run_id").map_or("run_local", String::as_str);
    let attempt = resolved.sys.get("attempt_id").and_then(|s| s.parse().ok()).unwrap_or(1);
    let local = ir.stages.values().filter(|s| s.remote.is_none());
    let mut out = Vec::new();
    for s in local {
        if let StageKind::TransformSurrogateKey { key_map: Some(name), .. } = &s.kind {
            if !resolved.state_dir.as_os_str().is_empty() {
                out.push(staging_folder(&resolved.state_dir.join("keys").join(name), run_id, attempt));
            }
        }
        for t in s.path_templates().into_iter().filter_map(|t| expand_uri_template(t, resolved).ok()) {
            let t = Path::new(&t);
            // A dimension is a folder of its own, with another one for the rows of each day.
            let dirs = match &s.kind {
                StageKind::TransformScd2 { .. } => vec![t.to_path_buf(), t.join("_inputs")],
                _ => t.parent().map(Path::to_path_buf).into_iter().collect(),
            };
            out.extend(dirs.iter().map(|d| staging_folder(d, run_id, attempt)));
        }
    }
    out.sort();
    out.dedup();
    out
}

fn output_dirs(ir: &PipelineIR, resolved: &ResolvedParams) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = unfinished_folders(ir, resolved)
        .into_iter()
        .filter_map(|p| p.parent()?.parent().map(Path::to_path_buf))
        .collect();
    dirs.sort();
    dirs.dedup();
    dirs
}

fn dimension_dirs(ir: &PipelineIR, resolved: &ResolvedParams) -> HashSet<PathBuf> {
    let mut out = HashSet::new();
    for s in ir.stages.values() {
        if let StageKind::TransformScd2 { target_uri, .. } = &s.kind {
            if let Ok(dir) = expand_uri_template(target_uri, resolved) {
                if !dir.is_empty() && !dir.contains("://") {
                    let dir = PathBuf::from(dir);
                    out.insert(dir.join("_inputs"));
                    out.insert(dir);
                }
            }
        }
    }
    out
}

/// After a successful publish, remove earlier cut-off folders whose `.previous` files were all
/// just replaced by this run; warn for any others except SCD2 dimensions (which restore themselves).
fn settle_cut_off(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cut_off: Vec<PathBuf>,
    published: &HashSet<PathBuf>,
    warnings: &mut Vec<String>,
) {
    if cut_off.is_empty() {
        return;
    }
    let dims = dimension_dirs(ir, resolved);
    for folder in cut_off {
        if !folder.exists() {
            continue;
        }
        let Some(dir) = folder.parent().and_then(Path::parent) else { continue };
        let Ok(entries) = fs::read_dir(&folder) else { continue };
        let mut targets = Vec::new();
        let mut ok = true;
        for entry in entries {
            let Ok(entry) = entry else {
                ok = false;
                break;
            };
            let p = entry.path();
            if p.extension().is_some_and(|e| e == "previous") {
                match p.file_stem() {
                    Some(stem) => targets.push(dir.join(stem)),
                    None => {
                        ok = false;
                        break;
                    }
                }
            }
        }
        if !ok {
            continue;
        }
        if targets.iter().all(|t| published.contains(t)) {
            if operators::owner::abandoned(&folder) {
                let _ = fs::remove_dir_all(&folder);
            }
        } else if !dims.contains(dir) {
            warnings.push(format!(
                "an earlier run was cut off while publishing; the files from before are kept in '{}'",
                folder.display()
            ));
        }
    }
}

/// Does the pipeline contain SQL that its database makes permanent before the run ends? Such a run
/// leaves something behind when it stops half way.
pub fn changes_at_once(ir: &PipelineIR, resolved: &ResolvedParams) -> bool {
    ir.stages.values().any(|s| {
        let (connection, sql) = match &s.kind {
            StageKind::SourceDb { connection, pre_sql, post_sql, .. }
            | StageKind::SinkDb { connection, pre_sql, post_sql, .. } => (connection, vec![pre_sql, post_sql]),
            StageKind::ExecDb { connection, sql, .. } => (connection, vec![sql]),
            _ => return false,
        };
        let Some(c) = resolved.connections.get(connection) else { return false };
        sql.into_iter().flatten().any(|q| ends_transaction(c.kind, &fill_names(q, resolved, Some(c.kind)).unwrap_or_else(|_| q.clone())))
    })
}

async fn open_database(ir: &PipelineIR, resolved: &ResolvedParams, name: &str) -> Result<Database> {
    Database::connect(connection(resolved, name)?, &ir.defaults.timezone).await
}

fn connection<'a>(resolved: &'a ResolvedParams, name: &str) -> Result<&'a Connection> {
    if let Some(s) = resolved.file_servers.get(name) {
        bail!("connection '{name}' holds files (type {}); use source.file or sink.file for it", s.type_name());
    }
    resolved.connections.get(name).with_context(|| {
        let mut known: Vec<&str> = resolved.connections.keys().map(String::as_str).collect();
        known.sort();
        format!("connections.toml has no connection '{name}' for this environment; it has: [{}]", known.join(", "))
    })
}

fn database_query(
    name: &str,
    table: Option<&str>,
    sql: Option<&str>,
    resolved: &ResolvedParams,
) -> Result<BoundSql> {
    let kind = connection(resolved, name)?.kind;
    match (table, sql) {
        (Some(t), _) => Ok(BoundSql { sql: select_all(kind, &expand_uri_template(t, resolved)?), values: Vec::new() }),
        (None, Some(s)) => statement(kind, s, resolved),
        (None, None) => bail!("source.db needs a table or sql"),
    }
}

/// The columns of a table with the types that `schema` of a source can give them; nothing for a type
/// that it cannot name.
pub async fn table_columns(db: &mut Database, table: &str) -> Result<Vec<(String, Option<FieldType>)>> {
    let schema = db.table_columns(table).await?;
    Ok(schema.fields().iter().map(|f| (f.name().clone(), field_type_of(f.data_type()))).collect())
}

/// The type in `[schema]` that holds such values.
pub(crate) fn field_type_of(t: &DataType) -> Option<FieldType> {
    Some(match t {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => FieldType::String,
        t if t.is_integer() => FieldType::Int64,
        DataType::Boolean => FieldType::Boolean,
        DataType::Date32 => FieldType::Date,
        DataType::Timestamp(..) => FieldType::Timestamp,
        DataType::Decimal128(p, s) => FieldType::Decimal { precision: *p, scale: *s },
        DataType::Float32 | DataType::Float64 => FieldType::Double,
        _ => return None,
    })
}

fn database_uri(connection: &str, table: &str) -> String {
    format!("db://{connection}/{table}")
}

fn audit_params(resolved: &ResolvedParams) -> Vec<AuditBundleParam> {
    let mut out: Vec<AuditBundleParam> = resolved
        .params
        .iter()
        .map(|(k, pv)| {
            let lower = k.to_ascii_lowercase();
            let hide = ["secret", "password", "token"].iter().any(|w| lower.contains(w));
            AuditBundleParam {
                name: k.clone(),
                value: if hide { "***".to_string() } else { pv.value.clone() },
                source: pv.source.to_string(),
            }
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn contract_checks(ir: &PipelineIR) -> Vec<ContractCheck> {
    ir.tests
        .iter()
        .filter_map(|t| match t {
            TestSpec::ContractTest { id, assertion, tolerance, on_fail } => Some(ContractCheck {
                id: id.clone(),
                assertion: assertion.clone(),
                tolerance: tolerance.clone(),
                on_fail: on_fail.clone(),
            }),
            _ => None,
        })
        .collect()
}

/// Preview rows at any intermediate stage or output port (`stage` or `stage.port`). A stage that has
/// only named outputs shows the one with the most rows, rejects aside. Runs only the
/// stages the target depends on, writes nothing, and masks PII-tainted columns
/// as `cfg.personal` says.
pub async fn peek_pipeline_stage(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    target: &str,
    limit: usize,
) -> Result<PeekResult> {
    let ir = &*ir.with_formats(&param_texts(resolved))?;
    let mut exec = Executor::new(ir, resolved, cfg, true)?;
    let mut outputs = ir.named_outputs(target);
    let mut shown = ir.actual_ref(target).to_string();
    let target = &*shown.clone();
    let mut target_ref = target;
    let mut root = target.split('.').next().unwrap_or(target);
    // A sink shows what it would write.
    if let Some(
        StageKind::SinkCsv { input, .. }
        | StageKind::SinkFixed { input, .. }
        | StageKind::SinkTree { input, .. }
        | StageKind::SinkExcel { input, .. }
        | StageKind::SinkCall { input, .. }
        | StageKind::SinkParquet { input, .. }
        | StageKind::SinkDb { input, .. },
    ) =
        ir.stages.get(root).filter(|_| !target.ends_with(".reject")).map(|s| &s.kind)
    {
        target_ref = input;
        root = input.split('.').next().unwrap_or(input);
    }
    // `stage_port` names work too; without a matching stage, run everything.
    let mut needed: HashSet<&str> = HashSet::new();
    let mut todo: Vec<&str> = match ir.stages.contains_key(root) {
        true => vec![root],
        false => ir.topo_order.iter().map(String::as_str).collect(),
    };
    while let Some(id) = todo.pop() {
        if needed.insert(id) {
            if let Some(s) = ir.stages.get(id) {
                todo.extend(s.dependencies.iter().map(String::as_str));
            }
        }
    }
    for stage_id in ir.topo_order.iter().filter(|s| needed.contains(s.as_str())) {
        let stage = exec.stage(stage_id)?;
        if !stage.kind.is_sink() {
            exec.run_stage(stage)
                .await
                .with_context(|| format!("stage '{stage_id}'"))?;
            exec.check_inputs(stage_id).await?;
        } else if let StageKind::SinkDb { .. } = stage.kind {
            // Somebody looks at the rows it rejects. Nothing is written.
            exec.stage_database_write(stage).await.with_context(|| format!("sink '{stage_id}'"))?;
        }
    }

    if let Some(StageKind::ExecDb { .. }) = ir.stages.get(root).map(|s| &s.kind) {
        bail!("'{root}' only runs SQL and has no rows to show");
    }
    let mut table = normalize_table_ref(target_ref);
    let busiest;
    if !exec.ctx.table_exist(table.as_str())? && !target_ref.contains('.') {
        if let Some(o) = exec.fullest_output(target_ref).await? {
            table = normalize_table_ref(&o);
            busiest = o;
            target_ref = &busiest;
            shown = target_ref.to_string();
        }
    }
    if !exec.ctx.table_exist(table.as_str())? {
        bail!("peek target '{target}' (table '{table}') not found");
    }
    // The rows that were turned away can be looked at too.
    if ir.stages.get(root).is_some_and(|s| !s.kind.is_sink()) {
        let rejects = format!("{root}_reject");
        if !outputs.contains(&format!("{root}.reject")) && !ir.stages.contains_key(&rejects) && exec.ctx.table_exist(rejects.as_str())? && exec.table_rows(&rejects).await? > 0 {
            if outputs.is_empty() {
                outputs.push(root.to_string());
            }
            outputs.push(format!("{root}.reject"));
        }
    }
    if outputs.len() < 2 {
        outputs.clear();
    }
    let total_rows = exec.table_rows(&table).await? as usize;
    let mut input = exec.open(&table).await?;
    let columns = input.schema().fields().iter().map(|f| f.name().clone()).collect();
    let types = input.schema().fields().iter().map(|f| field_type_of(f.data_type())).collect();
    let (mut pii_cols, mode) = match cfg.personal {
        Personal::Plain => (HashSet::new(), PiiTransformMode::Mask),
        Personal::Hidden => (exec.pii.columns_for(target_ref), PiiTransformMode::Mask),
        Personal::Shape => (exec.pii.columns_for(target_ref), PiiTransformMode::Shape),
    };
    // The words of a database about a row can hold its values.
    if cfg.personal == Personal::Shape && !pii_cols.is_empty() && matches!(ir.stages.get(root).map(|s| &s.kind), Some(StageKind::SinkDb { .. })) {
        pii_cols.insert("_reject_reason".to_string());
    }
    let mut masked_columns: Vec<String> = pii_cols.iter().cloned().collect();
    masked_columns.sort();

    let mut rows = Vec::new();
    while rows.len() < limit {
        let Some(batch) = input.next().await? else {
            break;
        };
        let batch = batch.slice(0, batch.num_rows().min(limit - rows.len()));
        for b in apply_pii_to_batches(&[batch], &pii_cols, mode, "")? {
            for r in 0..b.num_rows() {
                rows.push(b.columns().iter().map(|c| format_cell(c, r)).collect());
            }
        }
    }
    Ok(PeekResult {
        stage_id: shown,
        outputs,
        masked_columns,
        columns,
        types,
        rows,
        total_rows,
    })
}

/// The column names of a source, read from the file header or the database without loading rows.
pub async fn source_columns(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    cfg: &EngineConfig,
    stage_id: &str,
) -> Result<Vec<String>> {
    let ir = &*ir.with_formats(&param_texts(resolved))?;
    let mut exec = Executor::new(ir, resolved, cfg, true)?;
    let stage = exec.stage(stage_id)?;
    match &stage.kind {
        StageKind::SourceDb { connection, table, sql, pre_sql, after, .. } => {
            let query = database_query(connection, table.as_deref(), sql.as_deref(), resolved)?;
            let found = open_database(ir, resolved, connection).await?.query_columns(&query).await;
            found.map_err(|e| match pre_sql.is_empty() && after.is_empty() {
                true => e,
                false => e.context("the SQL that runs before this query may be needed first; preview the node instead"),
            })
        }
        // DataFusion only opens the file here; nothing is read until the table is queried.
        StageKind::SourceCsv { schema, .. } | StageKind::SourceParquet { schema, .. } if schema.is_empty() => {
            exec.without_rules = true;
            // On the heap: with every node in it, this is too large for the stack of a thread.
            Box::pin(exec.run_stage(stage)).await?;
            let table = exec.ctx.table(stage_id).await?;
            Ok(table.schema().fields().iter().map(|f| f.name().clone()).collect())
        }
        _ => bail!("the columns of '{stage_id}' are not known before it runs"),
    }
}

enum FileFormat {
    Csv(CsvOutput, files::Frame),
    Fixed(FixedWriteSpec, files::Frame),
    Excel { sheet: Option<String>, has_header: bool },
    /// With the columns that hold personal data, for a dataset.
    Parquet { pii: Vec<String> },
    Tree(ir::tree::TreeOutput),
}

/// Where a file sink writes, and where the file is going to be.
struct SinkTarget {
    path: String,
    uri: String,
    /// Its place in the artifacts, if it is staged.
    artifact: Option<usize>,
}

/// Several threads would write the rows in another order on every run.
fn on_one_thread(df: DataFrame) -> DataFrame {
    let (mut state, plan) = df.into_parts();
    state.config_mut().options_mut().execution.target_partitions = 1;
    DataFrame::new(state, plan)
}

/// Write the rows into a file, which is there even if there are none. `more`: further sheets of an
/// Excel file. Gives the number of rows, without those of further sheets.
async fn write_file(
    df: DataFrame,
    more: Vec<(String, DataFrame)>,
    path: &str,
    format: &FileFormat,
    threads: usize,
    through: Option<&dyn Through>,
) -> std::result::Result<u64, DataFusionError> {
    let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
    let special = is_gzip(Path::new(path)) || through.is_some();
    let create = || OutputFile::create(Path::new(path), threads, through);
    let options = DataFrameWriteOptions::new().with_single_file_output(true);
    Ok(match format {
        // DataFusion writes an ordinary CSV file, several parts at a time.
        FileFormat::Csv(c, f) if *c != CsvOutput::default() || special || !f.is_empty() => {
            files::write_csv(df.execute_stream().await?, create()?, c, f).await?
        }
        FileFormat::Fixed(c, f) => files::write_fixed(df.execute_stream().await?, create()?, c, f).await?,
        FileFormat::Csv(..) => {
            let rows = written_rows(&df.write_csv(path, options, None).await?);
            if rows == 0 {
                // DataFusion may skip the file; consumers still expect one.
                datafusion::arrow::csv::Writer::new(fs::File::create(path)?).write(&RecordBatch::new_empty(schema))?;
            }
            rows
        }
        FileFormat::Parquet { pii } => {
            let (marks, marked) = dataset::marked(pii).unzip();
            let rows = written_rows(&df.write_parquet(path, options, marked).await?);
            if rows == 0 {
                let mut w = ArrowWriter::try_new(fs::File::create(path)?, schema, None)?;
                if let Some(m) = marks {
                    w.append_key_value_metadata(dataset::key_value(m));
                }
                w.close()?;
            }
            rows
        }
        FileFormat::Tree(t) => tree::write_tree(df.execute_stream().await?, create()?, t).await?,
        FileFormat::Excel { sheet, has_header } => {
            files::write_excel(df.execute_stream().await?, more, path, sheet.as_deref(), *has_header).await?
        }
    })
}

fn written_rows(result: &[RecordBatch]) -> u64 {
    let counts = result.iter().filter_map(|b| b.column(0).as_any().downcast_ref::<UInt64Array>());
    counts.flat_map(|a| a.iter().flatten()).sum()
}

/// May a column of type `have` go where a subflow asks for `want`? Calculations must give the same
/// results as with the exact type.
fn fits(have: &DataType, want: &ir::FieldType) -> bool {
    match (have, want) {
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, ir::FieldType::String) => true,
        (DataType::Timestamp(_, None), ir::FieldType::Timestamp) => true,
        (DataType::Decimal128(p, s), ir::FieldType::Decimal { precision, scale }) => s == scale && p <= precision,
        (have, ir::FieldType::Int64) => have.is_integer(),
        (have, want) => *have == crate::convert::field_type_to_arrow(want),
    }
}

/// Batches of one stage output, in the order they were written.
enum Input {
    Stage(SchemaRef, crate::store::BatchReader),
    Stream(SendableRecordBatchStream),
}

impl Input {
    fn schema(&self) -> SchemaRef {
        match self {
            Self::Stage(s, _) => s.clone(),
            Self::Stream(s) => s.schema(),
        }
    }

    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        match self {
            Self::Stage(_, r) => r.next().transpose(),
            Self::Stream(s) => Ok(s.next().await.transpose()?),
        }
    }
}

/// Runs stages one after another. `run` and `peek` share it, so a preview shows what a run does.
struct Executor<'a> {
    ir: &'a PipelineIR,
    resolved: &'a ResolvedParams,
    cfg: &'a EngineConfig,
    peek: bool,
    ctx: SessionContext,
    memory: Arc<Memory>,
    queries: Arc<QueryPool>,
    store: StageStore,
    /// The most that queries had on disk at one time.
    queries_on_disk: AtomicU64,
    /// CPU cores, or `max_threads` of the environment if that is lower.
    max_threads: usize,
    /// For the queries of the current stage.
    threads: usize,
    pii: PiiLineageReport,
    /// Computed outputs by SQL table name. Sources read directly by DataFusion are not in here.
    tables: HashMap<String, StageData>,
    /// Row counts outlive the data, for the checks at the end of the run.
    row_counts: HashMap<String, u64>,
    source_counts: HashMap<String, SourceCounts>,
    /// Sinks that were written while another node was computed.
    alongside: HashMap<String, String>,
    /// How many stages still have to read each stage; stages named in contracts are never freed.
    readers_left: HashMap<String, usize>,
    /// Files copied from servers, by stage. The folders live as long as the run reads.
    fetched: HashMap<String, (Temporary, Vec<PathBuf>)>,
    reads: record::Reads,
    /// Key maps as this run leaves them, by name.
    key_maps: HashMap<String, KeyMap>,
    flow: Flow,
    /// Sources that are being read, and what remains to be done with them.
    live: HashMap<String, (Live, Closing)>,
    /// Files that are written while the table is computed, by table.
    writing: HashMap<String, Vec<Arc<EarlySink>>>,
    /// The same by sink, with the place of the file.
    targets: HashMap<String, (Arc<EarlySink>, SinkTarget)>,
    /// Stages that are read at the end of the run.
    kept: HashSet<String>,
    /// Stages whose rows are here already.
    done: HashSet<String>,
    /// What all calls of a service share.
    shared: Option<&'a call::Shared>,
    /// For `try_format`.
    sampling: Option<trial::Sampling>,
    /// Bad rows are counted and never stop anything, for an overview.
    collect_bad: bool,
    /// Sources are only opened to see their columns.
    without_rules: bool,
    /// CSV files that nobody has described are read as text: guessing would turn `00123` into 123.
    as_text: bool,
    out: StagedRun,
}

impl<'a> Executor<'a> {
    fn new(
        ir: &'a PipelineIR,
        resolved: &'a ResolvedParams,
        cfg: &'a EngineConfig,
        peek: bool,
    ) -> Result<Self> {
        Self::with_lineage(ir, resolved, cfg, peek, dataset::lineage(ir, resolved))
    }

    fn with_lineage(
        ir: &'a PipelineIR,
        resolved: &'a ResolvedParams,
        cfg: &'a EngineConfig,
        peek: bool,
        pii: PiiLineageReport,
    ) -> Result<Self> {
        let pii_tainted_stages = pii
            .stage_pii
            .iter()
            .map(|(k, cols)| {
                let mut sorted: Vec<String> = cols.iter().cloned().collect();
                sorted.sort();
                (k.clone(), sorted)
            })
            .collect();
        let mut readers_left: HashMap<String, usize> = HashMap::new();
        for s in ir.stages.values() {
            for d in &s.dependencies {
                *readers_left.entry(d.clone()).or_default() += 1;
            }
        }
        let sys = |k: &str| resolved.sys.get(k).cloned();
        let max_threads = max_threads(cfg, resolved)?;
        let memory = memory_of(cfg);
        let sort_dir = Temporary::new("clearpipe-sort-").context("failed to create sort spill directory")?;
        cfg.progress.uses(sort_dir.path());
        let queries = Arc::new(QueryPool::with_temp(memory.clone(), sort_dir));
        let ctx = session_context(max_threads, queries.clone())?;
        let env = resolved.sys.get("env").map_or("dev", String::as_str);
        crate::udf::tokens_for(&ctx, env);
        let mut warnings = Vec::new();
        // In `dev` the key in the program will do, but nobody should take such tokens for protection.
        let in_sql = ir.stages.values().any(|s| format!("{:?}", s.kind).to_ascii_lowercase().contains("tokenize_pii("));
        if in_sql && env == "dev" && crate::udf::token_key_is_built_in() {
            warnings.push(format!("TOKENIZE_PII uses the built-in development key; set {} before using real data", crate::udf::TOKEN_KEY));
        }
        Ok(Self {
            ir,
            resolved,
            cfg,
            peek,
            ctx,
            queries,
            store: StageStore::sharing(memory.clone(), cfg.progress.clone())?,
            memory,
            queries_on_disk: AtomicU64::new(0),
            pii,
            tables: HashMap::new(),
            row_counts: HashMap::new(),
            source_counts: HashMap::new(),
            alongside: HashMap::new(),
            readers_left,
            max_threads,
            threads: max_threads,
            fetched: HashMap::new(),
            reads: record::Reads::default(),
            key_maps: HashMap::new(),
            flow: Flow::default(),
            live: HashMap::new(),
            writing: HashMap::new(),
            targets: HashMap::new(),
            kept: HashSet::new(),
            done: HashSet::new(),
            shared: None,
            sampling: None,
            collect_bad: false,
            without_rules: false,
            as_text: false,
            out: StagedRun {
                run_id: sys("run_id").unwrap_or_else(|| "run_local".to_string()),
                attempt_id: sys("attempt_id").and_then(|s| s.parse().ok()).unwrap_or(1),
                sinks: Vec::new(),
                artifacts: Vec::new(),
                dimension_artifacts: Vec::new(),
                contracts: Vec::new(),
                on_disk: 0,
                warnings,
                database_steps: Vec::new(),
                last_steps: Vec::new(),
                databases: OpenDatabases::default(),
                outgoing: Vec::new(),
                calls: Vec::new(),
                totals: Vec::new(),
                outbox: None,
                key_locks: Vec::new(),
                pii_tainted_stages,
                cut_off: Vec::new(),
                read: Vec::new(),
                times: times::Times::default(),
                columns: HashMap::new(),
            },
        })
    }

    /// Say so if the memory was too small, because it costs much time.
    fn tell_about_disk(&mut self) {
        let bytes = self.store.spilled() + self.queries_on_disk.load(Ordering::Relaxed) as usize;
        self.out.on_disk = bytes;
        if bytes >= WORTH_TELLING {
            let gb = |b: usize| b as f64 / (1u64 << 30) as f64;
            self.out.warnings.push(format!(
                "the memory was too small, so {:.1} GB went to disk, which is slower (the limit was {:.1} GB)",
                gb(bytes),
                gb(self.memory.limit())
            ));
        }
    }

    fn stage(&self, id: &str) -> Result<&'a StageNode> {
        self.ir.stages.get(id).with_context(|| format!("missing stage '{id}'"))
    }

    // --- Tables ---------------------------------------------------------------------------

    fn register(&mut self, table: &str, data: StageData) -> Result<()> {
        let provider = data.table(self.threads_for(data.bytes()))?;
        self.ctx.deregister_table(table)?;
        self.ctx.register_table(table, provider)?;
        self.row_counts.insert(table.to_string(), data.rows());
        self.tables.insert(table.to_string(), data);
        Ok(())
    }

    /// Does what a subflow is given have the columns it asks for? Called once `stage` is done.
    async fn check_inputs(&self, stage: &str) -> Result<()> {
        for c in self.ir.input_checks.iter().filter(|c| c.reference.split('.').next() == Some(stage)) {
            let (_, schema) = self.input_schema(&c.reference).await?;
            let what = format!("'{}' as input '{}' of subflow '{}'", c.reference, c.input.name, c.subflow);
            for want in &c.input.columns {
                let Some(have) = schema.fields().iter().find(|f| f.name().eq_ignore_ascii_case(&want.name)) else {
                    let known: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
                    bail!("{what} has no column '{}' (columns: {})", want.name, known.join(", "));
                };
                if !fits(have.data_type(), &want.field_type) {
                    bail!(
                        "{what}: column '{}' is {}, but the subflow asks for {}; convert it first, for example in a \
                         transform.map",
                        want.name,
                        have.data_type(),
                        want.field_type.to_sql_type()
                    );
                }
            }
        }
        Ok(())
    }

    /// Never free the outputs of the stage that `reference` (`stage` or `stage.port`) points to.
    fn keep_stage_of(&mut self, reference: &str) -> Result<()> {
        let root = reference.split('.').next().unwrap_or(reference);
        let id = match self.ir.stages.get(root).map(|s| &s.kind) {
            None => bail!("refers to unknown stage '{reference}'"),
            Some(kind) => match kind.sink_input() {
                Some(input) => {
                    // `sink.db` also keeps the rows that fit the table.
                    *self.readers_left.entry(root.to_string()).or_default() += 1;
                    input.split('.').next().unwrap_or(input)
                }
                None => root,
            },
        };
        *self.readers_left.entry(id.to_string()).or_default() += 1;
        self.kept.extend([root.to_string(), id.to_string()]);
        Ok(())
    }

    /// Free outputs that no later stage reads.
    fn release_inputs(&mut self, stage: &StageNode) {
        for dep in &stage.dependencies {
            let left = self.readers_left.entry(dep.clone()).or_default();
            *left = left.saturating_sub(1);
            if *left > 0 {
                continue;
            }
            let prefix = format!("{dep}_");
            let others: Vec<String> = self
                .ir
                .stages
                .keys()
                .filter(|k| k.starts_with(&prefix))
                .cloned()
                .collect();
            let done: Vec<String> = self
                .tables
                .keys()
                .filter(|t| *t == dep || t.starts_with(&prefix))
                // `a_b` may be another stage rather than port `b` of stage `a`.
                .filter(|t| !others.iter().any(|o| *t == o || t.starts_with(&format!("{o}_"))))
                .cloned()
                .collect();
            for t in done {
                self.ctx.deregister_table(t.as_str()).ok();
                self.tables.remove(&t);
            }
        }
    }

    async fn open(&self, reference: &str) -> Result<Input> {
        let table = normalize_table_ref(reference);
        if let Some(d) = self.tables.get(&table) {
            return Ok(Input::Stage(d.schema().clone(), d.read()?));
        }
        let df = self
            .ctx
            .table(table.as_str())
            .await
            .with_context(|| format!("missing input '{reference}'"))?;
        // One partition, so rows arrive in file order.
        let (mut state, plan) = df.into_parts();
        state.config_mut().options_mut().execution.target_partitions = 1;
        Ok(Input::Stream(DataFrame::new(state, plan).execute_stream().await?))
    }

    /// Some columns of an input, stored so that they can be read more than once.
    async fn stored_columns(&self, reference: &str, names: &[&str]) -> Result<StageData> {
        if let Some(d) = self.tables.get(&normalize_table_ref(reference)) {
            return Ok(d.clone());
        }
        let mut input = self.open(reference).await?;
        let schema = input.schema();
        let keep = columns_named(&schema, names);
        let mut w = self.store.writer();
        w.push(RecordBatch::new_empty(Arc::new(schema.project(&keep)?)))?;
        while let Some(b) = input.next().await? {
            w.push(b.project(&keep)?)?;
        }
        w.finish()
    }

    /// Read a whole input into memory. Always at least one batch, so the schema is known.
    async fn load(&self, reference: &str) -> Result<Vec<RecordBatch>> {
        let mut input = self.open(reference).await?;
        let mut out = Vec::new();
        while let Some(b) = input.next().await? {
            out.push(b);
        }
        if out.is_empty() {
            out.push(RecordBatch::new_empty(input.schema()));
        }
        Ok(out)
    }

    /// Of a stage that has only named outputs, the one with the most rows.
    async fn fullest_output(&self, stage: &str) -> Result<Option<String>> {
        let mut most = None;
        for o in self.ir.named_outputs(stage) {
            // Good rows first, however few they are.
            let rows = (!o.ends_with(".reject"), self.table_rows(&normalize_table_ref(&o)).await?);
            if most.as_ref().is_none_or(|(n, _)| rows > *n) {
                most = Some((rows, o));
            }
        }
        Ok(most.map(|(_, o)| o))
    }

    async fn table_rows(&self, table: &str) -> Result<u64> {
        match self.row_counts.get(table) {
            Some(n) => Ok(*n),
            None => Ok(self.ctx.table(table).await?.count().await? as u64),
        }
    }

    /// Threads worth using for this much input: one per [`BYTES_PER_THREAD`], up to `max_threads`.
    /// Queries that then run out of memory continue with fewer.
    fn threads_for(&self, bytes: usize) -> usize {
        bytes.div_ceil(BYTES_PER_THREAD).clamp(1, self.max_threads)
    }

    /// Input size of a stage, or `None` if it reads a file that is not loaded yet.
    fn input_bytes(&self, stage: &StageNode) -> Option<usize> {
        let inputs = stage.kind.inputs();
        inputs.iter().map(|(_, i)| Some(self.tables.get(&normalize_table_ref(i))?.bytes())).sum()
    }

    // --- SQL ------------------------------------------------------------------------------

    /// Run a query and hand its batches to `each`. The first call is always an empty batch that
    /// carries the schema.
    async fn stream_sql<S>(
        &self,
        sql: &str,
        start: impl FnMut() -> S,
        each: impl FnMut(&mut S, RecordBatch) -> Result<()>,
    ) -> Result<S> {
        self.stream_sql_on(self.threads, sql, start, each).await
    }

    /// As [`Self::stream_sql`], on a given number of threads.
    async fn stream_sql_on<S>(
        &self,
        partitions: usize,
        sql: &str,
        start: impl FnMut() -> S,
        each: impl FnMut(&mut S, RecordBatch) -> Result<()>,
    ) -> Result<S> {
        self.stream_query(partitions, sql, false, start, each).await
    }

    /// With `settled`, the rows come in the order that [`crate::order`] gives them.
    async fn stream_query<S>(
        &self,
        mut partitions: usize,
        sql: &str,
        settled: bool,
        mut start: impl FnMut() -> S,
        mut each: impl FnMut(&mut S, RecordBatch) -> Result<()>,
    ) -> Result<S> {
        let params = bind_sql_params(sql, &self.resolved.params)?;
        let state = self.ctx.state();
        let plan = state.create_logical_plan(sql).await.with_context(|| format!("SQL error in:\n{sql}"))?;
        let mut df = DataFrame::new(state, plan);
        if !params.is_empty() {
            df = df.with_param_values(params)?;
        }
        let (_, mut plan) = df.into_parts();
        if settled {
            let query = settle(plan)?;
            if query.in_turn {
                partitions = 1;
            }
            plan = query.plan;
        }
        if let (LogicalPlan::Sort(sort), true) = (&plan, partitions > 1) {
            if let Ok(done) = self.stream_plan(partitions, &plan, &[Attempt::HashJoin], &mut start, &mut each).await? {
                return Ok(done);
            }
            // A sort at the end holds as much memory as it can get while the joins and sorts before
            // it still need theirs. So let those finish first, then sort with all of the memory.
            let rows = self
                .stream_plan(partitions, &sort.input, &ANY_QUERY, &mut || self.store.writer(), &mut |w, b| w.push(numbered(&b)?))
                .await??
                .finish()?;
            let scan = LogicalPlanBuilder::scan("rows", provider_as_source(rows.table(partitions)?), None)?;
            let names = sort.input.schema().iter().enumerate().map(|(i, (table, field))| {
                Expr::Column(Column::new(Some("rows"), format!("c{i}"))).alias_qualified(table.cloned(), field.name())
            });
            let mut sort = sort.clone();
            sort.input = Arc::new(scan.project(names.collect::<Vec<_>>())?.build()?);
            let attempts = [Attempt::SortAlone { bytes_per_thread: 96 << 20 }, Attempt::SortAlone { bytes_per_thread: usize::MAX }];
            return Ok(self.stream_plan(partitions, &LogicalPlan::Sort(sort), &attempts, &mut start, &mut each).await??);
        }
        Ok(self.stream_plan(partitions, &plan, &ANY_QUERY, &mut start, &mut each).await??)
    }

    /// Run a query, in another way each time the memory is not enough. The inner error says that it
    /// was not enough for the last one either.
    async fn stream_plan<S>(
        &self,
        partitions: usize,
        plan: &LogicalPlan,
        attempts: &[Attempt],
        start: &mut impl FnMut() -> S,
        each: &mut impl FnMut(&mut S, RecordBatch) -> Result<()>,
    ) -> Result<Result<S, DataFusionError>> {
        let held_before = self.ctx.runtime_env().memory_pool.reserved();
        let mut left = attempts.iter();
        let mut attempt = left.next().expect("at least one");
        loop {
            let mut state = self.ctx.state();
            state.config_mut().options_mut().optimizer.prefer_hash_join = matches!(attempt, Attempt::HashJoin);
            state.config_mut().options_mut().execution.target_partitions = partitions.max(1);
            match attempt {
                Attempt::HashJoin | Attempt::MergeJoin => {}
                Attempt::LittleMemory => {
                    self.use_little_memory(&mut state)?;
                    let threads = &mut state.config_mut().options_mut().execution.target_partitions;
                    // With one thread DataFusion always uses a hash join, which cannot spill.
                    *threads = partitions.clamp(1, (*threads).max(2));
                }
                Attempt::SortAlone { bytes_per_thread } => {
                    let pool = self.queries.sure();
                    let threads = (pool / bytes_per_thread).clamp(1, partitions.max(1));
                    let options = &mut state.config_mut().options_mut().execution;
                    options.target_partitions = threads;
                    options.batch_size = ConfigNonZeroUsize::try_new(1024)?;
                    // Every thread keeps a third of its share for merging what it wrote to disk.
                    // Without that, threads that still collect rows leave nothing for the others.
                    options.sort_spill_reservation_bytes = pool / threads / 3;
                }
            }
            let df = DataFrame::new(state, plan.clone());
            let mut acc = start();
            let task_ctx = Arc::new(df.task_ctx());
            let made = df.create_physical_plan().await.and_then(|p| crate::order::fill_batches(p, MAX_BATCH_ROWS));
            let started = match made {
                Ok(p) if partitions <= 1 => in_turn_plan(p).and_then(|p| execute_stream(p, task_ctx)),
                Ok(p) => execute_stream(p, task_ctx),
                Err(e) => Err(e),
            };
            let mut failed = None;
            match started {
                Err(e) => failed = Some(e),
                Ok(mut stream) => {
                    each(&mut acc, RecordBatch::new_empty(stream.schema()))?;
                    while let Some(b) = stream.next().await {
                        let on_disk = self.ctx.runtime_env().disk_manager.used_disk_space();
                        self.queries_on_disk.fetch_max(on_disk, Ordering::Relaxed);
                        match b {
                            Ok(b) => {
                                each(&mut acc, b)?;
                                self.sinks_have_room().await;
                            }
                            Err(e) => {
                                failed = Some(e);
                                break;
                            }
                        }
                    }
                }
            }
            let Some(e) = failed else { return Ok(Ok(acc)) };
            if !out_of_memory(&e) {
                return Err(e.into());
            }
            drop(acc);
            self.wait_for_memory(held_before).await;
            match left.next() {
                Some(next) => attempt = next,
                None => return Ok(Err(e)),
            }
        }
    }

    /// Wait until a query that was given up has returned its memory. Its tasks end in the background,
    /// and the next attempt would otherwise have to do with what is left.
    async fn wait_for_memory(&self, held_before: usize) {
        let pool = &self.ctx.runtime_env().memory_pool;
        for _ in 0..2000 {
            if pool.reserved() <= held_before {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// Run a query that computes columns from the rows of `table`, and `work` on each result batch,
    /// on all threads. `each` receives the results in the order of the input rows.
    ///
    /// Input batch `i` goes to thread `i % threads`. As every batch gives exactly one result,
    /// taking the results from the threads in turn puts them back in order.
    async fn map_in_order<T: Send + 'static, S>(
        &self,
        table: &str,
        sql: &str,
        work: impl Fn(RecordBatch) -> Result<T> + Send + Sync + 'static,
        mut start: impl FnMut() -> S,
        mut each: impl FnMut(&mut S, T) -> Result<()>,
    ) -> Result<S> {
        let stored = self.tables.get(table);
        let live = self.live.get(table).filter(|_| stored.is_none()).map(|(live, _)| live);
        if stored.is_some() || live.is_some() {
            let threads = match stored {
                Some(data) => {
                    // A thread holds a few batches at a time, before and after the calculation.
                    let batches = data.rows().div_ceil(MAX_BATCH_ROWS as u64).max(1) as usize;
                    let per_thread = data.bytes() / batches * 2 * BATCHES_PER_THREAD;
                    self.threads_for(data.bytes()).min(self.store.budget() / per_thread.max(1)).max(1)
                }
                None => self.max_threads,
            };
            // Batch `i` in partition `i % partitions`.
            let rows_in = |partitions| match (stored, live) {
                (Some(data), _) => data.table_by_batch(partitions),
                (_, Some(live)) => Ok(live.table(Some(partitions))),
                _ => unreachable!("one of them is there"),
            };
            self.ctx.deregister_table(table)?;
            self.ctx.register_table(table, rows_in(threads)?)?;
            let mut state = self.ctx.state();
            state.config_mut().options_mut().execution.target_partitions = threads;
            let plan = state.create_logical_plan(sql).await.with_context(|| format!("SQL error in:\n{sql}"))?;
            let mut df = DataFrame::new(state, plan);
            let params = bind_sql_params(sql, &self.resolved.params)?;
            if !params.is_empty() {
                df = df.with_param_values(params)?;
            }
            let task_ctx = Arc::new(df.task_ctx());
            let plan = df.create_physical_plan().await?;
            if works_row_by_row(plan.as_ref()) {
                let mut acc = start();
                each(&mut acc, work(RecordBatch::new_empty(plan.schema()))?)?;
                let streams = execute_stream_partitioned(plan, task_ctx)?;
                let rows = in_turn(streams, work, |t| each(&mut acc, t), || self.sinks_have_room()).await?;
                if let Some(data) = stored.filter(|d| d.rows() != rows) {
                    bail!("internal error: {} rows went in and {rows} came out", data.rows());
                }
                return Ok(acc);
            }
            self.ctx.deregister_table(table)?;
            self.ctx.register_table(table, rows_in(1)?)?;
        }
        // An expression looks beyond its own row, or DataFusion reads the source itself: one thread
        // keeps the order.
        self.stream_sql_on(1, sql, start, |acc, b| each(acc, work(b)?)).await
    }

    fn use_little_memory(&self, state: &mut SessionState) -> Result<()> {
        let pool = self.queries.sure();
        let threads = self.max_threads.min(pool / LOW_MEMORY_BYTES_PER_THREAD).max(1);
        let options = state.config_mut().options_mut();
        options.set("datafusion.execution.target_partitions", &threads.to_string())?;
        options.set("datafusion.execution.batch_size", "1024")?;
        options.set("datafusion.execution.sort_spill_reservation_bytes", "1048576")?;
        Ok(())
    }

    async fn sql_to_stage(&self, sql: &str) -> Result<StageData> {
        self.stream_sql(sql, || self.store.writer(), |w, b| w.push(b)).await?.finish()
    }

    // --- Stages ---------------------------------------------------------------------------

    async fn run_stage(&mut self, stage: &'a StageNode) -> Result<()> {
        let Some(rules) = stage.rules.as_ref().filter(|_| !self.without_rules) else { return self.run_kind(stage).await };
        Box::pin(self.run_kind(stage)).await?;
        Box::pin(self.apply_rules(stage, rules)).await
    }

    async fn run_kind(&mut self, stage: &'a StageNode) -> Result<()> {
        let id = stage.id.as_str();
        self.threads = match self.input_bytes(stage) {
            Some(bytes) => self.threads_for(bytes),
            None => self.max_threads,
        };
        let mut asked = None;
        match (&stage.kind, &stage.remote) {
            (StageKind::SourceTree { input: Some(input), .. }, Some(from)) => asked = Some(Box::pin(self.ask_each(stage, from, input)).await?),
            (_, Some(from)) => Box::pin(self.fetch_files(stage, from)).await?,
            _ => {}
        }
        match &stage.kind {
            StageKind::FlowInput { .. } | StageKind::Subflow { .. } => {
                bail!("'{id}' is an input of this file, which has no rows of its own; run a pipeline that uses the file as a subflow")
            }
            StageKind::SinkCsv { .. } | StageKind::SinkFixed { .. } | StageKind::SinkTree { .. } | StageKind::SinkExcel { .. } | StageKind::SinkCall { .. } | StageKind::SinkParquet { .. } | StageKind::SinkDb { .. } => Ok(()),
            StageKind::ExecDb { connection, sql, .. } => {
                let sql = self.bind_statements(id, connection, sql)?;
                if !ir::runs_after_writing(&self.ir.stages, id) {
                    return self.run_statements(connection, "sql", &sql).await;
                }
                self.out.database_steps.push(DatabaseStep {
                    stage_id: id.to_string(),
                    connection: connection.clone(),
                    action: DatabaseAction::Sql("sql", sql),
                });
                Ok(())
            }
            StageKind::SourceDb { connection, table, sql, pre_sql, post_sql, schema, preflight, .. } => {
                let before = self.bind_statements(id, connection, pre_sql)?;
                self.run_statements(connection, "pre_sql", &before).await?;
                self.read_database(id, connection, table.as_deref(), sql.as_deref(), schema)
                    .await?;
                if !post_sql.is_empty() {
                    let after = self.bind_statements(id, connection, post_sql)?;
                    self.out.last_steps.push(DatabaseStep {
                        stage_id: id.to_string(),
                        connection: connection.clone(),
                        action: DatabaseAction::Sql("post_sql", after),
                    });
                }
                self.check_source_rows(id, preflight.as_ref()).await
            }
            StageKind::TransformJoin { left, steps } => {
                let mut left_ref = left.clone();
                let mut prev_step: Option<String> = None;
                for (i, step) in steps.iter().enumerate() {
                    let last = i + 1 == steps.len();
                    let left_label = match i {
                        0 => format!("left input '{left}'"),
                        _ => "the result so far".to_string(),
                    };
                    let right_label = format!("{} input '{}'", step.alias, step.right);
                    let mut join = self
                        .prepare_join(
                            (&left_ref, &left_label),
                            (&step.right, &right_label),
                            &step.keys,
                            step.right_filter.as_deref(),
                            step.trim_keys,
                        )
                        .await?;
                    if let Some(t) = prev_step.take() {
                        self.drop_table(&t);
                    }
                    let right_keys = join.right_keys();
                    join.right_from = self
                        .settle_duplicates(
                            id,
                            &step.right,
                            (&join.right_from, &join.right_schema),
                            right_keys,
                            &step.on_duplicate,
                            &step.order_by,
                            &right_label,
                            "set on_duplicate = \"keep_first\" with order_by to use one row per key, or \"keep_all\" if one row \
                             may match several",
                        )
                        .await?;
                    let right_side = format!("{} input", step.alias);
                    join.columns = right_columns(
                        &join.left_schema,
                        &join.right_schema,
                        &step.keys,
                        &step.select,
                        &[SEQ],
                        &right_side,
                    )?;
                    let cache_key = if i == 0 { id.to_string() } else { format!("{id}.{}", step.alias) };
                    let next_table = if last { id.to_string() } else { format!("__step_{}", i + 1) };
                    let target = StepOut {
                        stage_id: id,
                        cache_key: &cache_key,
                        out_table: &next_table,
                        reject_table: None,
                        miss_reason: "LOOKUP_MISS",
                    };
                    let (out, _, hits) = self.run_join(&target, &join, &step.keys, &step.how, false).await?;
                    self.finish_join(id, &join, hits);
                    self.register(&next_table, out)?;
                    if !last {
                        left_ref = next_table.clone();
                        prev_step = Some(next_table);
                    }
                }
                Ok(())
            }
            StageKind::TransformLookup { .. } => self.run_lookup(stage).await,
            StageKind::TransformChangeCapture { .. } => self.run_change_capture(stage).await,
            StageKind::TransformSurrogateKey { .. } => self.run_surrogate_key(stage).await,
            StageKind::TransformPivot { .. } => self.run_pivot(stage).await,
            StageKind::TransformUnpivot { .. } => self.run_unpivot(stage).await,
            StageKind::TransformAggregate { input, group_by, results } => {
                let (table, schema) = self.input_schema(input).await?;
                let sql = aggregate_sql(&table, &schema, group_by, results)?;
                // Adding floating-point numbers in another order can change the last digit.
                let in_order = sums_floats(&schema, results);
                let data = self.tables.get(&table).filter(|_| in_order).cloned();
                if let Some(d) = &data {
                    self.ctx.deregister_table(table.as_str())?;
                    self.ctx.register_table(table.as_str(), d.table(1)?)?;
                }
                if in_order {
                    self.threads = 1;
                }
                let out = self.sql_to_stage(&sql).await?;
                if let Some(d) = data {
                    self.register(&table, d)?;
                }
                self.register(id, out)
            }
            StageKind::TransformUnion { inputs, distinct, fill_missing } => {
                let mut schemas = Vec::with_capacity(inputs.len());
                for i in inputs {
                    schemas.push(self.input_schema(i).await?.1);
                }
                let named: Vec<_> = inputs.iter().map(String::as_str).zip(schemas.iter().map(|s| &**s)).collect();
                let target = Arc::new(union_schema(&named, *fill_missing)?);
                let mut out = self.store.writer();
                out.push(RecordBatch::new_empty(target.clone()))?;
                for i in inputs {
                    let mut input = self.open(i).await?;
                    while let Some(b) = input.next().await? {
                        out.push(align(&b, &target)?)?;
                    }
                }
                self.register(id, out.finish()?)?;
                if *distinct {
                    let out = self.sql_to_stage(&distinct_sql(&id.to_ascii_lowercase(), &target)).await?;
                    self.register(id, out)?;
                }
                Ok(())
            }
            StageKind::SourceCsv {
                uri, has_header, keep_text, schema, delimiter, encoding, on_parse_error_route, preflight,
            } => {
                let paths = self.source_files(id, uri, "csv", preflight.as_ref())?;
                let through = self.through(stage)?;
                let encoding = encoding.as_deref().map(TextEncoding::parse).transpose()?.and_then(TextEncoding::for_reading);
                let format = CsvFormat { delimiter: *delimiter, encoding, through: through.as_deref(), ..CsvFormat::default() };
                let described = match schema.is_empty() && self.as_text {
                    true => Some(files::all_text(&paths, *has_header, &format).with_context(|| format!("source '{id}'"))?),
                    false => None,
                };
                let schema = described.as_ref().unwrap_or(schema);
                if schema.is_empty() && (encoding.is_some() || through.is_some() || paths.iter().any(|p| is_gzip(p))) {
                    files::read_undescribed(&paths, *has_header, &format, self)
                        .and_then(|d| self.register(id, d))
                        .with_context(|| format!("source '{id}'"))?;
                    return self.check_source_rows(id, preflight.as_ref()).await;
                }
                if schema.is_empty() {
                    let opts = CsvReadOptions::new().has_header(*has_header).delimiter(delimiter.unwrap_or(b','));
                    let df = self.ctx.read_csv(path_strings(&paths)?, opts).await?;
                    self.ctx.register_table(id, df.into_view())?;
                    return self.check_source_rows(id, preflight.as_ref()).await;
                }
                let exact = *keep_text || described.is_some();
                let routed = on_parse_error_route.is_some();
                let (has_header, schema, delimiter) = (*has_header, schema.clone(), *delimiter);
                let threads = self.max_threads;
                let read = move |sink: &mut RowSink| {
                    let format = CsvFormat { exact, delimiter, encoding, through: through.as_deref(), ..CsvFormat::default() };
                    let spec = CsvReadSpec { has_header, schema: &schema, lineage: routed, format, step: None, threads };
                    Ok(ReadEnd { counts: stream_csv(&paths, &spec, sink)?, notes: Vec::new() })
                };
                let lost = self.bad_rows_are_lost(id, routed);
                self.read_rows(id, lost, Closing { explain_bad: false, preflight: preflight.clone() }, Box::new(read)).await
            }
            StageKind::SourceFixed { .. } => self.run_fixed_source(stage).await,
            StageKind::SourceFormat { uri, format, preflight, .. } => {
                self.run_format_source(stage, uri, format, preflight.as_ref()).await
            }
            StageKind::SourceTree {
                xml, uri, rows, lines, encoding, schema, columns, on_parse_error_route, preflight, ..
            } => {
                let paths = match &asked {
                    Some(a) => vec![a.path.clone()],
                    None => self.source_files(id, uri, if *xml { "xml" } else { "json" }, preflight.as_ref())?,
                };
                let (rows, columns) = asked.as_ref().map_or((rows, columns), |a| (&a.rows, &a.columns));
                let routed = on_parse_error_route.is_some();
                let through = self.through(stage)?;
                let spec = TreeSpec {
                    xml: *xml,
                    rows,
                    lines: if asked.is_some() { Some(true) } else { *lines },
                    // Answers were decoded one by one.
                    encoding: encoding.as_deref().filter(|_| asked.is_none()),
                    schema,
                    columns,
                    lineage: routed,
                    timezone: &self.ir.defaults.timezone,
                    threads: self.threads,
                    through: through.as_deref(),
                };
                let mut notes = Vec::new();
                self.read_source(id, routed, |sink| {
                    let (counts, n) = stream_tree(&paths, &spec, sink)?;
                    notes = n;
                    // Said about the questions already.
                    notes.retain(|n| asked.is_none() || !n.contains("has no rows at"));
                    Ok(counts)
                })?;
                self.out.warnings.extend(notes.into_iter().map(|n| format!("source '{id}': {n}")));
                self.check_source_rows(id, preflight.as_ref()).await
            }
            StageKind::SourceExcel { uri, sheets, range, has_header, header_left, schema, columns, on_parse_error_route, preflight } => {
                let paths = self.source_files(id, uri, "xlsx", preflight.as_ref())?;
                let routed = on_parse_error_route.is_some();
                let spec = ExcelSpec {
                    sheets,
                    range: *range,
                    has_header: *has_header,
                    header_left: *header_left,
                    schema,
                    columns,
                    lineage: routed,
                };
                let mut notes = Vec::new();
                self.read_source(id, routed, |sink| {
                    let (counts, n) = stream_excel(&paths, &spec, sink)?;
                    notes = n;
                    Ok(counts)
                })?;
                self.out.warnings.extend(notes.into_iter().map(|n| format!("source '{id}': {n}")));
                self.check_source_rows(id, preflight.as_ref()).await
            }
            StageKind::SourceParquet { uri, schema, preflight } => {
                let files = self.source_files(id, uri, "parquet", preflight.as_ref())?;
                let mut paths = files.clone();
                if let (Some(root), false) = (&self.cfg.cache_dir, self.peek || stage.remote.is_some()) {
                    let cache = NvmeCache::new(root.clone());
                    for p in paths.iter_mut().filter(|p| p.is_file()) {
                        *p = cache.get_or_populate(p)?.path;
                    }
                }
                let schema = self.with_rule_columns(stage, &files, schema)?;
                let df = self.read_parquet_files(id, &files, &paths, &schema).await?;
                self.ctx.register_table(id, df.into_view())?;
                self.check_source_rows(id, preflight.as_ref()).await
            }
            StageKind::TransformSql { inputs, join_contracts, compiled_sql, .. } => {
                self.run_sql_stage(id, inputs, join_contracts, compiled_sql).await
            }
            StageKind::TransformMap { input, outputs, classify_sql, .. } => {
                let table = normalize_table_ref(input);
                self.run_map(id, &table, outputs, classify_sql).await?;
                match self.tables.get(&table).cloned() {
                    Some(d) => self.register(&table, d),
                    None => Ok(()),
                }
            }
            StageKind::TransformDedup { input, keys, order_by, keep } => {
                let data = self.whole_input(input).await?;
                let keep_last = keep != "first";
                let mut out = self.store.writer();
                if !data.is_spilled() {
                    for b in execute_dedup(&data.load()?, keys, order_by, keep_last)? {
                        out.push(b)?;
                    }
                    return self.register(id, out.finish()?);
                }
                // Each part keeps the numbers of its rows, to put them back in their places.
                let mut kept = Vec::new();
                for part in self.split_by_key(&data, keys, self.partitions_for(data.bytes()), true)? {
                    let mut w = self.store.writer();
                    for b in execute_dedup(&part.load()?, keys, order_by, keep_last)? {
                        w.push(b)?;
                    }
                    kept.push(w.finish()?);
                }
                let columns: Vec<usize> = (0..data.schema().fields().len()).collect();
                merge_by_order(&kept, |b| out.push(b.project(&columns)?))?;
                self.register(id, out.finish()?)
            }
            StageKind::TransformScd2 { .. } => self.run_scd2(stage).await,
            StageKind::TransformFsm { input, .. } => {
                let fsm = fsm_config(&stage.kind);
                let mut input = self.open(input).await?;
                let mut out = self.store.writer();
                let empty = RecordBatch::new_empty(input.schema());
                let mut next = Some(empty);
                while let Some(b) = next {
                    for b in execute_decision_fsm(&[b], &fsm)? {
                        out.push(b)?;
                    }
                    next = input.next().await?;
                }
                self.register(id, out.finish()?)
            }
            StageKind::TransformWaterfall {
                supply, demand, links, supply_key, supply_amt, demand_key, demand_amt, link_supply_key,
                link_demand_key, link_cap_col, link_eff_col, link_weight_col, link_pass_col, passes, ..
            } => {
                // The rest of the columns would stay in memory for nothing.
                let order = || passes.iter().flat_map(|p| &p.order_by).map(|(col, _)| col.as_str());
                let of_supply: Vec<&str> = [supply_key, supply_amt].into_iter().map(String::as_str).chain(order()).collect();
                let of_demand: Vec<&str> = [demand_key, demand_amt].into_iter().map(String::as_str).chain(order()).collect();
                let of_links: Vec<&str> = [link_supply_key, link_demand_key]
                    .into_iter()
                    .chain([link_cap_col, link_eff_col, link_weight_col, link_pass_col].into_iter().flatten())
                    .map(String::as_str)
                    .chain(order())
                    .collect();
                let sides = [
                    (self.stored_columns(supply, &of_supply).await?, of_supply),
                    (self.stored_columns(demand, &of_demand).await?, of_demand),
                    (self.stored_columns(links, &of_links).await?, of_links),
                ];
                self.run_waterfall(stage, sides)
            }
        }
    }

    /// Allocate in one go if that fits in the memory, else in parts with whole groups, by way of the
    /// disk. The rows and their order are the same.
    fn run_waterfall(&mut self, stage: &StageNode, sides: [(StageData, Vec<&str>); 3]) -> Result<()> {
        let id = stage.id.as_str();
        let empty = sides.iter().map(|(d, names)| Ok(vec![RecordBatch::new_empty(Arc::new(d.schema().project(&columns_named(d.schema(), names))?))]));
        let empty: Vec<Vec<RecordBatch>> = empty.collect::<Result<_>>()?;
        let cfg = WaterfallConfig {
            max_threads: Some(self.max_threads),
            ..waterfall_config(&stage.kind, &empty[0], &empty[1], &empty[2])?
        };
        let mut costs = [0; 3];
        let mut whole = 0;
        for ((cost, own), (d, names)) in costs.iter_mut().zip(WATERFALL_ROW).zip(&sides) {
            let first = d.read_columns(names)?.next().transpose()?;
            let row = first.filter(|b| b.num_rows() > 0).map_or(0, |b| rows_size(&b) / b.num_rows());
            *cost = own + 2 * row;
            whole += *cost * d.rows() as usize;
        }
        let pool = self.ctx.runtime_env().memory_pool.clone();
        let mut memory = MemoryConsumer::new("waterfall").register(&pool);
        let mut out: [StageWriter; 3] = std::array::from_fn(|_| self.store.writer());
        let unmatched = if memory.try_grow(whole).is_ok() {
            let [s, d, l] = &sides;
            let load = |(d, names): &(StageData, Vec<&str>)| d.load_columns(names);
            let res = execute_waterfall(&load(s)?, &load(d)?, &load(l)?, &cfg)?;
            for (w, b) in out.iter_mut().zip([res.allocations, res.demand_residuals, res.supply_residuals]) {
                b.into_iter().try_for_each(|b| w.push(b))?;
            }
            res.unmatched_links
        } else {
            self.waterfall_in_parts(&sides, costs, &cfg, &mut memory, &mut out)?
        };
        drop(memory);
        if unmatched > 0 {
            self.warn(format!(
                "{id}: {unmatched} links point to a supply or demand key that does not exist and were ignored"
            ));
        }
        let [allocations, demand, supply] = out;
        let allocations = allocations.finish()?;
        self.register(id, allocations.clone())?;
        self.register(&format!("{id}_allocations"), allocations)?;
        self.register(&format!("{id}_demand_residuals"), demand.finish()?)?;
        self.register(&format!("{id}_supply_residuals"), supply.finish()?)
    }

    fn waterfall_in_parts(
        &self,
        sides: &[(StageData, Vec<&str>); 3],
        costs: [usize; 3],
        cfg: &WaterfallConfig,
        memory: &mut MemoryReservation,
        out: &mut [StageWriter; 3],
    ) -> Result<u64> {
        let [supply, demand, links] = sides;
        // Not refused: without the keys nothing can be divided.
        memory.grow((supply.0.rows() + demand.0.rows()) as usize * WATERFALL_KEY + links.0.rows() as usize * 4);
        let supply_keys = supply.0.load_columns(&[&cfg.supply_key])?;
        let demand_keys = demand.0.load_columns(&[&cfg.demand_key])?;
        let mut planner = WaterfallPlanner::new(&supply_keys, &demand_keys, cfg)?;
        for b in links.0.read_columns(&[&cfg.link_supply_key, &cfg.link_demand_key])? {
            planner.add_links(&b?, cfg)?;
        }
        let most = (self.memory.limit() / 4).min(self.queries.unused() + memory.size()).max(WATERFALL_PART);
        let parts = planner.divide(costs[0], costs[1], costs[2], most);
        drop((supply_keys, demand_keys));
        memory.resize((parts.supply.len() + parts.demand.len() + parts.links.len()) * 4);

        let supply = self.divide_rows(supply, &parts.supply, parts.count)?;
        let demand = self.divide_rows(demand, &parts.demand, parts.count)?;
        let links = self.divide_rows(links, &parts.links, parts.count)?;
        let unmatched = parts.unmatched_links;
        let largest = parts.largest;
        drop(parts);
        memory.resize(0);
        // One group can be larger than the limit. Going on is better than ending the run.
        memory.grow(largest);
        let mut allocated = 0;
        for ((s, d), l) in supply.into_iter().zip(demand).zip(links) {
            let res = execute_waterfall(&s.load()?, &d.load()?, &l.load()?, cfg)?;
            let [allocations, demand, supply] = out;
            for b in res.allocations {
                allocations.push(continue_alloc_seq(&b, allocated)?)?;
                allocated += b.num_rows() as i64;
            }
            res.demand_residuals.into_iter().try_for_each(|b| demand.push(b))?;
            res.supply_residuals.into_iter().try_for_each(|b| supply.push(b))?;
        }
        Ok(unmatched)
    }

    /// Write each row to the part that `part_of` gives for it, in the same order. A row whose part does
    /// not exist is left out.
    fn divide_rows(&self, (data, names): &(StageData, Vec<&str>), part_of: &[u32], parts: usize) -> Result<Vec<StageData>> {
        let schema = Arc::new(data.schema().project(&columns_named(data.schema(), names))?);
        let mut writers = self.store.spill_writers(parts);
        for w in &mut writers {
            w.push(RecordBatch::new_empty(schema.clone()))?;
        }
        // Small pieces are collected first: tiny batches are slow to write and to read back.
        let mut waiting: Vec<(Vec<RecordBatch>, usize)> = vec![(Vec::new(), 0); parts];
        let mut write = |part: usize, (batches, rows): &mut (Vec<RecordBatch>, usize)| {
            *rows = 0;
            writers[part].push(concat_batches(&schema, &std::mem::take(batches))?)
        };
        let mut at = 0;
        for b in data.read_columns(names)? {
            let b = b?;
            let mut rows: Vec<Vec<u32>> = vec![Vec::new(); parts];
            for (r, part) in part_of[at..at + b.num_rows()].iter().enumerate() {
                if let Some(rows) = rows.get_mut(*part as usize) {
                    rows.push(r as u32);
                }
            }
            at += b.num_rows();
            for (part, r) in rows.into_iter().enumerate().filter(|(_, r)| !r.is_empty()) {
                let wait = &mut waiting[part];
                wait.1 += r.len();
                wait.0.push(take_record_batch(&b, &UInt32Array::from(r))?);
                if wait.1 >= MAX_BATCH_ROWS / 4 {
                    write(part, wait)?;
                }
            }
        }
        for (part, wait) in waiting.iter_mut().enumerate().filter(|(_, w)| w.1 > 0) {
            write(part, wait)?;
        }
        writers.into_iter().map(StageWriter::finish).collect()
    }

    fn warn(&mut self, message: String) {
        self.out.warnings.push(message);
    }

    fn write_all(&self, batches: Vec<RecordBatch>) -> Result<StageData> {
        let mut w = self.store.writer();
        for b in batches {
            w.push(b)?;
        }
        w.finish()
    }

    // --- Sources --------------------------------------------------------------------------

    fn preflight(&self, path: &str, spec: Option<&PreflightConfig>) -> Result<()> {
        let Some(pf) = spec else {
            return Ok(());
        };
        check_preflight(
            path,
            &PreflightSpec { require_done_file: pf.require_done_file, min_rows: pf.min_rows },
        )
    }

    /// Expand a source URI: one file (with the other pieces of it that a format file describes), a directory of `*.ext` files, or `*` in the file name.
    fn source_files(
        &self,
        id: &str,
        uri: &str,
        ext: &str,
        preflight: Option<&PreflightConfig>,
    ) -> Result<Vec<PathBuf>> {
        let files = self.find_files(id, uri, ext, preflight)?;
        self.reads.add(id, &files);
        Ok(files)
    }

    fn find_files(&self, id: &str, uri: &str, ext: &str, preflight: Option<&PreflightConfig>) -> Result<Vec<PathBuf>> {
        if let Some((_, files)) = self.fetched.get(id) {
            return Ok(files.clone());
        }
        let expanded = expand_uri_template(uri, self.resolved)?;
        refuse_remote_uri(&expanded)?;
        if let Some(d) = self.ir.stages.get(id).and_then(|s| s.dataset.as_ref()) {
            return dataset::files_of(d, &expanded).map_err(|e| {
                let note = DatasetPlaces::new(&self.ir.defaults, self.resolved).left_behind_note(&d.name);
                note.map_or_else(|| anyhow::anyhow!("{e:#}"), |n| anyhow::anyhow!("{e:#}. {n}"))
            });
        }
        let path = PathBuf::from(&expanded);
        if path.is_file() {
            self.preflight(&expanded, preflight)?;
            return self.with_pieces(id, path);
        }
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("").to_string();
        let (dir, pattern) = if path.is_dir() {
            (path.clone(), format!("*.{ext}"))
        } else if name.contains('*') {
            (path.parent().unwrap_or(Path::new("")).to_path_buf(), name)
        } else {
            bail!("source file '{expanded}' does not exist");
        };
        self.preflight(&dir.to_string_lossy(), preflight)?;
        let wanted = connectors::remote::name_filter(&pattern)?;
        let mut files: Vec<PathBuf> = fs::read_dir(if dir.as_os_str().is_empty() { Path::new(".") } else { &dir })
            .with_context(|| format!("cannot list '{}'", dir.display()))?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_file())
            .filter(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(&wanted))
            .collect();
        files.sort();
        if files.is_empty() {
            bail!("no source files match '{expanded}'; a schedule only waits for files with 'require', which takes the whole name of a file");
        }
        Ok(files)
    }

    /// Read a source with row-level checks. Without a reject route, a bad row fails the job:
    /// dropping it silently would lose data.
    fn read_source(
        &mut self,
        id: &str,
        routed: bool,
        read: impl FnOnce(&mut RowSink) -> Result<SourceCounts>,
    ) -> Result<()> {
        let mut valid = self.store.writer();
        let mut reject = self.store.writer();
        let lost = self.bad_rows_are_lost(id, routed);
        let counts = read(&mut |v, r| {
            if let (Some(hint), true) = (&lost, r.num_rows() > 0) {
                bail!("BAD_SOURCE_ROW: {} ({hint})", describe_rejects(&r));
            }
            valid.push(v)?;
            reject.push(r)
        })?;
        self.source_counts.insert(id.to_string(), counts);
        self.register(id, valid.finish()?)?;
        self.register(&format!("{id}_reject"), reject.finish()?)
    }

    /// Why a bad row cannot be collected, or `None` when it can.
    fn bad_rows_are_lost(&self, id: &str, routed: bool) -> Option<String> {
        if self.collect_bad {
            None
        } else if !routed {
            Some("set on_parse_error to collect such rows".to_string())
        } else if !self.peek && !self.ir.rejects_are_read(id) {
            Some(format!("on_parse_error is set, but no node reads '{id}.reject'; connect a sink to it"))
        } else {
            None
        }
    }

    fn warn_unread_misses(&mut self, id: &str, missed: u64) {
        if missed > 0 && !self.ir.rejects_are_read(id) {
            self.warn(format!("{id}: {missed} rows found no match and are lost, because no node reads '{id}.reject'"));
        }
    }

    async fn check_source_rows(&self, id: &str, preflight: Option<&PreflightConfig>) -> Result<()> {
        match preflight.and_then(|p| p.min_rows) {
            Some(min) if !self.peek => check_min_rows(id, self.raw_rows(id).await?, Some(min)),
            _ => Ok(()),
        }
    }

    /// Rows read by a source, including rejected ones.
    async fn raw_rows(&self, id: &str) -> Result<u64> {
        match self.source_counts.get(id) {
            Some(c) => Ok(c.raw_rows),
            None => self.table_rows(id).await,
        }
    }

    /// Copy a table or query result into the store. The source is read once, in one snapshot.
    async fn read_database(
        &mut self,
        id: &str,
        connection: &str,
        table: Option<&str>,
        sql: Option<&str>,
        schema: &[ColumnSpec],
    ) -> Result<()> {
        let query = database_query(connection, table, sql, self.resolved)?;
        let mut out = self.store.writer();
        // What this run has already changed there can only be seen from inside its transaction.
        match self.out.databases.clients.get_mut(connection) {
            Some(c) => c.read_query(&query, schema, true, |b| out.push(b)).await?,
            None => {
                let mut c = open_database(self.ir, self.resolved, connection).await?;
                c.read_query(&query, schema, false, |b| out.push(b)).await?
            }
        }
        self.register(id, out.finish()?)
    }

    fn bind_statements(&mut self, id: &str, connection: &str, sql: &[String]) -> Result<Vec<BoundSql>> {
        let kind = self::connection(self.resolved, connection)?.kind;
        for s in sql {
            let s = &fill_names(s, self.resolved, Some(kind))?;
            if controls_transaction(s) {
                bail!(
                    "'{}': the run commits or undoes everything together at its end; leave COMMIT, ROLLBACK and \
                     BEGIN out",
                    first_line(s)
                );
            }
            if ends_transaction(kind, s) {
                self.out.warnings.push(format!(
                    "'{id}': this database makes '{}' and everything before it permanent at once; it is not undone if \
                     the run fails",
                    first_line(s)
                ));
            }
        }
        sql.iter().map(|s| statement(kind, s, self.resolved)).collect()
    }

    /// Run statements now; a preview undoes them when it is done.
    async fn run_statements(&mut self, connection: &str, key: &str, sql: &[BoundSql]) -> Result<()> {
        let kind = self::connection(self.resolved, connection)?.kind;
        if let Some(s) = sql.iter().find(|s| self.peek && ends_transaction(kind, &s.sql)) {
            bail!("no preview: '{}' would really be carried out, and this database cannot undo it", first_line(&s.sql));
        }
        self.out.databases.run(self.ir, self.resolved, connection, key, sql).await
    }

    // --- Transforms -----------------------------------------------------------------------

    async fn run_sql_stage(
        &mut self,
        id: &str,
        inputs: &HashMap<String, String>,
        join_contracts: &[JoinContractIr],
        sql: &str,
    ) -> Result<()> {
        // Resolve every input before registering any alias: an alias may equal a stage name.
        let mut aliases: Vec<(&str, Arc<dyn TableProvider>)> = Vec::with_capacity(inputs.len());
        for (alias, source) in inputs {
            let table = normalize_table_ref(source);
            if !self.ctx.table_exist(table.as_str())? {
                bail!("missing input '{source}'");
            }
            let provider = match join_contracts.iter().find(|c| c.alias == *alias) {
                Some(c) => self
                    .enforce_join_contract(&table, c)
                    .await
                    .with_context(|| format!("join_contracts.{alias}"))?,
                None => self.ctx.table_provider(table.as_str()).await?,
            };
            aliases.push((alias, provider));
        }
        let mut shadowed = Vec::new();
        for (alias, provider) in aliases {
            let previous = self.ctx.deregister_table(alias)?;
            shadowed.push((alias, previous));
            self.ctx.register_table(alias, provider)?;
        }
        let plan = match shadowed.as_slice() {
            [(alias, _)] => self.row_plan(alias, sql).await?,
            _ => None,
        };
        let result = match plan {
            Some(_) => None,
            None => {
                let result = self.stream_query(self.threads, sql, true, || self.output(id), |w, b| w.push(b)).await;
                Some(result.and_then(StageWriter::finish))
            }
        };
        for (alias, previous) in shadowed {
            self.ctx.deregister_table(alias)?;
            if let Some(p) = previous {
                self.ctx.register_table(alias, p)?;
            }
        }
        let result = match (result, plan, inputs.values().next()) {
            (Some(result), ..) => result?,
            (None, Some(plan), Some(source)) => {
                let table = normalize_table_ref(source);
                let all = format!("SELECT * FROM {}", quote(&table.to_ascii_lowercase()));
                let work = move |b| apply(plan.as_ref(), &b);
                let done = self.map_in_order(&table, &all, work, || self.output(id), |w, b| w.push(b)).await?.finish()?;
                if let Some(d) = self.tables.get(&table).cloned() {
                    self.register(&table, d)?;
                }
                done
            }
            _ => unreachable!("a query of rows has one input"),
        };
        self.register(id, result)
    }

    /// The plan of a query that only selects, computes and filters the rows of `table`. It can be
    /// carried out for every batch by itself, so on all threads.
    async fn row_plan(&self, table: &str, sql: &str) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let provider = self.ctx.table_provider(table).await?;
        self.ctx.deregister_table(table)?;
        self.ctx.register_table(table, schema_only_table(provider.schema())?)?;
        // An error in the query is reported when it is run as usual.
        let plan = self.physical_plan(sql).await;
        self.ctx.deregister_table(table)?;
        self.ctx.register_table(table, provider)?;
        Ok(plan.ok().filter(|p| works_batch_by_batch(p.as_ref())))
    }

    /// Check that the join keys are unique on this side, so the join cannot multiply rows.
    async fn enforce_join_contract(
        &self,
        table: &str,
        c: &JoinContractIr,
    ) -> Result<Arc<dyn TableProvider>> {
        let provider = self.ctx.table_provider(table).await?;
        if Cardinality::parse(&c.cardinality)? == Cardinality::ManyToMany {
            return Ok(provider);
        }
        let schema = provider.schema();
        let keys = c
            .keys
            .iter()
            .map(|k| {
                schema
                    .fields()
                    .iter()
                    .position(|f| f.name() == k)
                    .or_else(|| schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(k)))
                    .with_context(|| format!("no key column '{k}'"))
            })
            .collect::<Result<Vec<usize>>>()?;
        if keys.is_empty() {
            bail!("no join keys");
        }
        let cols: Vec<String> = keys.iter().map(|&i| quote(schema.field(i).name())).collect();
        let sql = format!(
            "SELECT count(*) FROM (SELECT 1 FROM {} WHERE {} GROUP BY {} HAVING count(*) > 1)",
            quote(&table.to_ascii_lowercase()),
            cols.iter().map(|c| format!("{c} IS NOT NULL")).collect::<Vec<_>>().join(" AND "),
            cols.join(", ")
        );
        let duplicates = self.count_sql(&sql).await?;
        if duplicates == 0 {
            return Ok(provider);
        }
        if ViolationPolicy::parse(&c.on_violation)? == ViolationPolicy::FailJob {
            bail!(
                "JOIN_CARDINALITY_VIOLATION: {duplicates} keys ({}) appear more than once; expected {}",
                c.keys.join(", "),
                c.cardinality
            );
        }
        // take_first: keep the first row of each key.
        let mut seen: HashSet<String> = HashSet::new();
        let mut input = self.open(table).await?;
        let mut out = self.store.writer();
        out.push(RecordBatch::new_empty(input.schema()))?;
        while let Some(b) = input.next().await? {
            let rows: UInt32Array = (0..b.num_rows())
                .filter(|&r| {
                    has_null_key(&b, &keys, r) || seen.insert(build_composite_key(&b, &keys, r))
                })
                .map(|r| r as u32)
                .collect::<Vec<_>>()
                .into();
            out.push(take_record_batch(&b, &rows)?)?;
        }
        out.finish()?.table(self.max_threads)
    }

    async fn count_sql(&self, sql: &str) -> Result<u64> {
        Ok(self.first_row(sql).await?[0].parse()?)
    }

    /// The first row of a small result, as text.
    async fn first_row(&self, sql: &str) -> Result<Vec<String>> {
        let row = self
            .stream_sql(sql, || None, |row, b| {
                if row.is_none() && b.num_rows() > 0 {
                    *row = Some(b.columns().iter().map(|c| format_cell(c, 0)).collect());
                }
                Ok(())
            })
            .await?;
        row.context("query returned no row")
    }

    /// Like [`Self::first_row`], for a query that reads `reference` only. A service asks once.
    async fn first_row_of(&self, reference: &str, sql: &str) -> Result<Vec<String>> {
        let Some(shared) = self.shared.filter(|s| s.has(reference)) else { return self.first_row(sql).await };
        if let Some(row) = shared.answer(reference, sql) {
            return Ok(row);
        }
        let row = self.first_row(sql).await?;
        shared.keep_answer(reference, sql, row.clone());
        Ok(row)
    }

    /// SQL table name and columns of an input.
    async fn input_schema(&self, reference: &str) -> Result<(String, SchemaRef)> {
        let table = normalize_table_ref(reference).to_ascii_lowercase();
        if !self.ctx.table_exist(quote(&table).as_str())? {
            bail!("missing input '{reference}'");
        }
        let schema = self.ctx.table_provider(quote(&table).as_str()).await?.schema();
        Ok((table, schema))
    }

    // --- Join and lookup ------------------------------------------------------------------

    /// Copy an input, adding each row's position, so that a join can restore the order. `target`
    /// converts it to another schema on the way.
    async fn numbered(&mut self, reference: &str, table: &str, target: Option<&SchemaRef>) -> Result<SchemaRef> {
        let shared = self.shared.filter(|s| target.is_none() && s.has(reference));
        if let Some((plain, copy)) = shared.and_then(|s| s.copy_of(reference)) {
            self.register(table, copy)?;
            return Ok(plain);
        }
        let mut input = self.open(reference).await?;
        let plain = target.cloned().unwrap_or_else(|| input.schema());
        let mut fields: Vec<_> = plain.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(SEQ, DataType::UInt64, false)));
        let schema = Arc::new(Schema::new(fields));
        let mut out = self.store.writer();
        out.push(RecordBatch::new_empty(schema.clone()))?;
        let mut next = 0u64;
        while let Some(b) = input.next().await? {
            let b = if target.is_some() { align(&b, &plain)? } else { b };
            let end = next + b.num_rows() as u64;
            let mut columns = b.columns().to_vec();
            columns.push(Arc::new(UInt64Array::from_iter_values(next..end)));
            out.push(RecordBatch::try_new(schema.clone(), columns)?)?;
            next = end;
        }
        let copy = out.finish()?;
        if let Some(s) = shared {
            s.keep_copy(reference, plain.clone(), copy.clone());
        }
        self.register(table, copy)?;
        Ok(plain)
    }

    async fn prepare_join(
        &mut self,
        left: (&str, &str),
        right: (&str, &str),
        keys: &[JoinKey],
        right_filter: Option<&str>,
        trim: bool,
    ) -> Result<PreparedJoin> {
        // Names that no stage can have.
        let (left_table, right_table) = ("__join_left".to_string(), "__join_right".to_string());
        let (left_ref, left_label) = left;
        let (right_ref, right_label) = right;
        let main = normalize_table_ref(left_ref);
        let left_schema = match self.live.get(&main).filter(|_| !self.tables.contains_key(&main)) {
            Some((live, _)) => {
                let live = live.clone();
                self.ctx.deregister_table(left_table.as_str())?;
                self.ctx.register_table(left_table.as_str(), live.table(None))?;
                let schema = live.schema();
                self.live.insert(left_table.clone(), (live, Closing { explain_bad: false, preflight: None }));
                schema
            }
            None => {
                let main = self.whole_input(left_ref).await?;
                let schema = main.schema().clone();
                self.register(&left_table, main)?;
                schema
            }
        };
        let right_schema = self.numbered(right_ref, &right_table, None).await?;
        let sides = (left_label.to_string(), right_label.to_string());
        let plans = plan_keys(keys, &left_schema, &right_schema, trim, (&sides.0, &sides.1))?;
        let right_from = filtered(&right_table, right_filter);
        let risky: Vec<&str> = plans.iter().filter_map(|p| Some(p.risky()?.1)).collect();
        let right_risks = self.count_each(right_ref, &risky, &right_from).await?;
        let join = PreparedJoin {
            left_table,
            left_schema,
            right_table,
            right_schema,
            right_from,
            right_risks,
            right_name: right_ref.to_string(),
            sides,
            plans,
            columns: Vec::new(),
        };
        Ok(join)
    }

    /// How many rows of `from`, which holds rows of `reference` only, meet each condition.
    async fn count_each(&self, reference: &str, conditions: &[&str], from: &str) -> Result<Vec<u64>> {
        if conditions.is_empty() {
            return Ok(Vec::new());
        }
        self.first_row_of(reference, &count_each_sql(conditions, from)).await?.iter().map(|n| Ok(n.parse()?)).collect()
    }

    /// Warn about key values that the join silently fails to match, given their number on the left.
    fn warn_risky_keys(&mut self, id: &str, join: &PreparedJoin, left_risks: &[u64]) {
        let (left_name, right_name) = &join.sides;
        let risky = join.plans.iter().filter(|p| p.risk != KeyRisk::None);
        for ((p, l), r) in risky.zip(left_risks).zip(&join.right_risks) {
            match p.risk {
                // Padding on both sides is the same padding, such as fixed-width text.
                KeyRisk::Spaces(..) if (*l == 0) != (*r == 0) => self.warn(format!(
                    "{id}: key '{}' has spaces around it in {l} rows of {left_name} and {r} rows of {right_name}, \
                     so these do not match; set trim_keys = true to ignore the spaces",
                    p.label
                )),
                KeyRisk::Unreadable(..) if l + r > 0 => self.warn(format!(
                    "{id}: key '{}' cannot be converted in {l} rows of {left_name} and {r} rows of {right_name}; \
                     they match nothing",
                    p.label
                )),
                _ => {}
            }
        }
    }

    /// Apply `on_duplicate` to keys that appear more than once in `from`. Returns what to read
    /// instead of it. `from` holds rows of the input `reference` only.
    #[allow(clippy::too_many_arguments)]
    async fn settle_duplicates(
        &mut self,
        id: &str,
        reference: &str,
        (from, schema): (&str, &Schema),
        keys: Vec<String>,
        on_duplicate: &str,
        order_by: &[(String, bool)],
        side: &str,
        advice: &str,
    ) -> Result<String> {
        if on_duplicate == "keep_all" {
            return Ok(from.to_string());
        }
        // Checks the column names even on days without duplicates.
        let (first, undecided) = match on_duplicate {
            "keep_first" => keep_first(&keys, from, schema, order_by, side)?,
            _ => Default::default(),
        };
        let found = self.first_row_of(reference, &duplicate_keys_sql(&keys, from)).await?;
        if found[0] == "0" {
            return Ok(from.to_string());
        }
        let what = format!("{} keys appear more than once in {side}, such as '{}'", found[0], found[1]);
        if on_duplicate != "keep_first" {
            bail!("DUPLICATE_KEYS: {what}; {advice}");
        }
        let open = self.first_row_of(reference, &undecided).await?;
        let sorted: Vec<String> =
            order_by.iter().map(|(c, d)| format!("{c} {}", if *d { "desc" } else { "asc" })).collect();
        self.warn(format!("{id}: {what}; kept the first row by {}", sorted.join(", ")));
        if open[0] != "0" {
            self.warn(format!(
                "{id}: for {} of these keys several rows come first in that order, so the other columns decided; \
                 add a column to order_by to choose yourself",
                open[0]
            ));
        }
        Ok(first)
    }

    /// Returns the joined rows, the main rows without a partner (only when `split`) and how many
    /// rows found one. Rows keep the order of the left input, then of the right.
    async fn run_join(&mut self, target: &StepOut<'_>, join: &PreparedJoin, keys: &[JoinKey], how: &str, split: bool) -> Result<Joined> {
        // The rows that only the right has would have to be found afterwards.
        if how != "full" {
            if let Some(index) = self.index_right(target.cache_key, join, how).await? {
                let miss = match (split, how) {
                    (true, _) => Miss::Split,
                    (_, "inner") => Miss::Drop,
                    _ => Miss::Fill,
                };
                let width = join.left_schema.fields().len();
                let reason = target.miss_reason.to_string();
                let probe = move |b: &RecordBatch| {
                    let rows = b.project(&(0..width).collect::<Vec<_>>())?;
                    let mut found = index.probe(&rows, &b.columns()[width..], miss)?;
                    found.missed = with_reason(&found.missed, &reason)?;
                    Ok(found)
                };
                return self.look_up(target, join, probe).await;
            }
        }
        self.settle_live(&join.left_table).await?;
        let risky: Vec<&str> = join.plans.iter().filter_map(|p| Some(p.risky()?.0)).collect();
        let risks = self.count_each(&join.left_table, &risky, &quote(&join.left_table)).await?;
        self.warn_risky_keys(target.stage_id, join, &risks);
        if self.tables[&join.left_table].schema().column_with_name(SEQ).is_none() {
            self.numbered(&join.left_table, &join.left_table, None).await?;
        }
        self.join_sorted(join, &join.sql(keys, how), split, target.miss_reason).await
    }

    /// Hold the right side in memory, found by key. `None` if it is too large for that.
    async fn index_right(&self, cache_key: &str, join: &PreparedJoin, how: &str) -> Result<Option<Arc<KeyIndex>>> {
        let shared = self.shared.filter(|s| s.has(&join.right_name));
        if let Some(index) = shared.and_then(|s| s.index_of(cache_key)) {
            return Ok(Some(index));
        }
        let types = self.common_key_types(join, &join.right_from).await?;
        // Whether 0 and -0 are equal is left to the SQL engine.
        if types.iter().any(DataType::is_floating) {
            return Ok(None);
        }
        let reader = Arc::new(KeyReader::new(types)?);
        let read = reader.clone();
        let width = join.columns.len();
        let added: Vec<Field> = join
            .columns
            .iter()
            .map(|(c, out)| Ok(join.right_schema.field_with_name(c)?.clone().with_name(out)))
            .collect::<Result<_>>()?;
        // Half, because the result needs a place too.
        let most = self.queries.unused() / 2;
        let whole = join.right_from == quote(&join.right_table);
        let stored = self.tables.get(&join.right_table).is_some_and(|t| !t.is_spilled());
        let index = move |b: RecordBatch| {
            let keys = read.read(&b.columns()[width..])?;
            let columns = b.project(&(0..width).collect::<Vec<_>>())?;
            // Rows of a stage that is in memory anyway are not copied.
            let size = keys.size() + if whole && stored { 0 } else { rows_size(&columns) };
            Ok((columns, keys, size))
        };
        let start = || (Vec::<(RecordBatch, Keys)>::new(), Some(MemoryConsumer::new("lookup").register(&self.ctx.runtime_env().memory_pool)));
        let collect = |(batches, memory): &mut (Vec<_>, Option<MemoryReservation>), (b, keys, size): (RecordBatch, Keys, usize)| {
            let fits = memory.as_mut().is_some_and(|m| m.size() + size <= most && m.try_grow(size).is_ok());
            match fits {
                true => batches.push((b, keys)),
                false => {
                    batches.clear();
                    *memory = None;
                }
            }
            Ok(())
        };
        let columns: String =
            join.columns.iter().map(|(c, out)| format!("{} AS {}, ", quote(c), quote(out))).collect();
        let sql = format!("SELECT {columns}{} FROM {}", numbered_columns(&join.right_keys()), join.right_from);
        let (batches, memory) = match whole {
            true => self.map_in_order(&join.right_table, &sql, index, start, collect).await?,
            false => {
                self.stream_sql(&format!("{sql} ORDER BY {SEQ}"), start, |acc, b| collect(acc, index(b)?)).await?
            }
        };
        let Some(memory) = memory else { return Ok(None) };
        let mut fields: Vec<_> = join.left_schema.fields().iter().cloned().collect();
        fields.extend(added.into_iter().map(|f| match how {
            "inner" => Arc::new(f),
            _ => Arc::new(f.with_nullable(true)),
        }));
        let schema = Arc::new(Schema::new(fields));
        let index = Arc::new(KeyIndex::build(reader, batches, schema, self.max_threads, memory)?);
        if let Some(s) = shared {
            s.keep_index(cache_key, index.clone());
        }
        Ok(Some(index))
    }

    /// Hand the rows of the left input to `probe`, on all threads. Their keys follow as `__k0`, `__k1`, …
    async fn look_up(
        &mut self,
        target: &StepOut<'_>,
        join: &PreparedJoin,
        probe: impl Fn(&RecordBatch) -> Result<Probed> + Send + Sync + 'static,
    ) -> Result<Joined> {
        let main: Vec<String> = join.left_schema.fields().iter().map(|f| quote(f.name())).collect();
        let keys: Vec<String> = join.plans.iter().map(|p| p.left.clone()).collect();
        let risky: Vec<String> = join
            .plans
            .iter()
            .filter_map(|p| p.risky())
            .enumerate()
            .map(|(i, (l, _))| format!(", ({l}) AS __risk{i}"))
            .collect();
        let key_cols = if keys.is_empty() {
            String::new()
        } else {
            format!(", {}", numbered_columns(&keys))
        };
        let sql = format!(
            "SELECT {}{key_cols}{} FROM {}",
            main.join(", "),
            risky.concat(),
            quote(&join.left_table)
        );
        let last = main.len() + keys.len();
        let work = move |b: RecordBatch| {
            let risks: Vec<u64> = b.columns()[last..].iter().map(|c| c.as_boolean().true_count() as u64).collect();
            Ok((b.num_rows() as u64, probe(&b.project(&(0..last).collect::<Vec<_>>())?)?, risks))
        };
        let (out, missed, rows, hits, risks) = self
            .map_in_order(
                &join.left_table,
                &sql,
                work,
                || {
                    let missed = match target.reject_table {
                        Some(t) => self.output(t),
                        None => self.store.writer(),
                    };
                    (self.output(target.out_table), missed, 0u64, 0u64, vec![0u64; risky.len()])
                },
                |(out, missed, rows, hits, risks), (n, found, more)| {
                    *rows += n;
                    *hits += found.hits;
                    risks.iter_mut().zip(more).for_each(|(n, m)| *n += m);
                    found.rows.into_iter().try_for_each(|b| out.push(b))?;
                    missed.push(found.missed)
                },
            )
            .await?;
        self.row_counts.insert(join.left_table.clone(), rows);
        self.warn_risky_keys(target.stage_id, join, &risks);
        Ok((out.finish()?, missed.finish()?, hits))
    }

    /// Join by sorting, for inputs that are both large and for rows that only the right has. Both
    /// tables are numbered.
    ///
    /// Inputs that are large for the memory are first divided by key. Each part is joined on its
    /// own, and the results are merged back into the order of the input.
    async fn join_sorted(
        &mut self,
        join: &PreparedJoin,
        sql: &str,
        split: bool,
        miss_reason: &str,
    ) -> Result<Joined> {
        let main: Vec<usize> = (0..join.left_schema.fields().len()).collect();
        let start = || (self.store.writer(), self.store.writer(), 0u64);
        let take = |(out, missed, hits): &mut (StageWriter, StageWriter, u64), b: RecordBatch| {
            let last = b.num_columns() - 2;
            let hit = b.column(last).as_boolean().clone();
            *hits += hit.true_count() as u64;
            let rows = b.project(&(0..last).collect::<Vec<_>>())?;
            if !split {
                return out.push(rows);
            }
            out.push(filter_record_batch(&rows, &hit)?)?;
            missed.push(with_reason(&filter_record_batch(&rows.project(&main)?, &not(&hit)?)?, miss_reason)?)
        };
        let bytes = |t: &str| self.tables.get(t).map_or(0, StageData::bytes);
        let total = bytes(&join.left_table) + bytes(&join.right_table);
        let parts = match self.queries.unused() {
            // Dividing means writing both sides to disk, so not without need.
            unused if total * JOIN_TAKES + JOIN_SPARE <= unused => 1,
            _ => (total / (self.memory.limit() / JOIN_PART_SHARE) + 1).min(256),
        };
        let (out, missed, hits) = if parts == 1 {
            self.stream_sql(sql, start, take).await?
        } else {
            let mut acc = start();
            let joined = self.join_parts(join, sql, parts).await?;
            merge_by_order(&joined, |b| take(&mut acc, b))?;
            acc
        };
        let missed = match split {
            true => missed.finish()?,
            // Nothing is rejected, but a connected reject port still needs its columns.
            false => {
                let none = RecordBatch::new_empty(join.left_schema.clone());
                self.write_all(vec![with_reason(&none, miss_reason)?])?
            }
        };
        Ok((out.finish()?, missed, hits))
    }

    /// Join inputs that are too large for the memory part by part. Rows with equal keys are in the
    /// same part, and every result is sorted by [`ORDER`](crate::relational::ORDER).
    async fn join_parts(&mut self, join: &PreparedJoin, sql: &str, parts: usize) -> Result<Vec<StageData>> {
        let (left, right): (Vec<_>, Vec<_>) =
            join.plans.iter().map(|p| (p.left.clone(), p.right.clone())).unzip();
        // Equal keys must land in the same part, so both sides are hashed as the same type.
        let types = self.common_key_types(join, &quote(&join.right_table)).await?;
        let counts = [&join.left_table, &join.right_table].map(|t| (t.clone(), self.row_counts[t]));
        let lefts = self.divide(&join.left_table, &left, &types, parts).await?;
        self.tables.remove(&join.left_table);
        self.ctx.deregister_table(join.left_table.as_str())?;
        let rights = self.divide(&join.right_table, &right, &types, parts).await?;

        let threads = self.threads;
        let mut joined = Vec::with_capacity(parts);
        for (l, r) in lefts.into_iter().zip(rights) {
            self.threads = self.threads_for(l.bytes() + r.bytes());
            self.register(&join.left_table, l)?;
            self.register(&join.right_table, r)?;
            // The merge holds one batch of every part.
            let share = self.store.budget() / parts;
            let part = self
                .stream_sql(
                    sql,
                    || self.store.writer(),
                    |w, b| {
                        w.push(b.slice(0, 0))?;
                        let step = batch_rows(&b, share);
                        (0..b.num_rows()).step_by(step).try_for_each(|at| w.push(b.slice(at, step.min(b.num_rows() - at))))
                    },
                )
                .await?;
            joined.push(part.finish()?);
        }
        self.threads = threads;
        self.row_counts.extend(counts);
        Ok(joined)
    }

    /// The type in which the keys of both sides are compared.
    async fn common_key_types(&self, join: &PreparedJoin, right_from: &str) -> Result<Vec<DataType>> {
        let types = async |exprs: Vec<String>, from: &str| {
            let sql = format!("SELECT {} FROM {from}", numbered_columns(&exprs));
            let plan = self.ctx.state().create_logical_plan(&sql).await?;
            anyhow::Ok(plan.schema().fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>())
        };
        let left = types(join.plans.iter().map(|p| p.left.clone()).collect(), &quote(&join.left_table)).await?;
        let right = types(join.right_keys(), right_from).await?;
        left.iter()
            .zip(&right)
            .map(|(l, r)| comparison_coercion(l, r).with_context(|| format!("cannot compare {l} with {r}")))
            .collect()
    }

    /// Divide a table into parts by the hash of its keys, keeping the order within each part.
    async fn divide(&self, table: &str, exprs: &[String], types: &[DataType], parts: usize) -> Result<Vec<StageData>> {
        let types = types.to_vec();
        let work = move |b: RecordBatch| {
            let width = b.num_columns() - types.len();
            let keys = b.columns()[width..]
                .iter()
                .zip(&types)
                .map(|(c, t)| Ok(cast(c, t)?))
                .collect::<Result<Vec<_>>>()?;
            let mut hashes = vec![0; b.num_rows()];
            // Not the seed that the join uses, or its own hash table would see similar hashes only.
            create_hashes(&keys, &RandomState::with_seed(0x636c_6561_7270), &mut hashes)?;
            let mut rows = vec![Vec::new(); parts];
            for (i, h) in hashes.iter().enumerate() {
                rows[(h % parts as u64) as usize].push(i as u32);
            }
            let plain = b.project(&(0..width).collect::<Vec<_>>())?;
            let pieces = rows
                .into_iter()
                .map(|r| Ok(take_record_batch(&plain, &UInt32Array::from(r))?))
                .collect::<Result<Vec<_>>>()?;
            Ok(pieces)
        };
        let share = self.store.budget() / parts;
        // Small pieces are collected first: tiny batches are slow to write and to read back.
        let writers = self
            .map_in_order(
                table,
                &format!("SELECT *, {} FROM {}", numbered_columns(exprs), quote(table)),
                work,
                || self.store.spill_writers(parts).into_iter().map(|w| (w, Vec::new(), 0)).collect::<Vec<_>>(),
                |writers, pieces| {
                    for ((w, waiting, rows), piece) in writers.iter_mut().zip(pieces) {
                        if piece.num_rows() == 0 {
                            w.push(piece)?;
                            continue;
                        }
                        *rows += piece.num_rows();
                        let full = *rows >= batch_rows(&piece, share);
                        waiting.push(piece);
                        if full {
                            w.push(concat_batches(&waiting[0].schema(), waiting.iter())?)?;
                            waiting.clear();
                            *rows = 0;
                        }
                    }
                    Ok(())
                },
            )
            .await?;
        writers
            .into_iter()
            .map(|(mut w, waiting, _): (StageWriter, Vec<RecordBatch>, usize)| {
                if let Some(first) = waiting.first() {
                    w.push(concat_batches(&first.schema(), waiting.iter())?)?;
                }
                w.finish()
            })
            .collect()
    }

    /// Warn about a join without any match, and free its copies of the inputs.
    fn finish_join(&mut self, id: &str, join: &PreparedJoin, hits: u64) {
        let rows = |t: &str| self.row_counts.get(t).copied().unwrap_or(0);
        if hits == 0 && rows(&join.left_table) > 0 && rows(&join.right_table) > 0 {
            self.warn(format!("{id}: not a single key matched; check the key columns"));
        }
        self.drop_join_tables(join);
    }

    fn drop_table(&mut self, table: &str) {
        self.ctx.deregister_table(table).ok();
        self.tables.remove(table);
        self.row_counts.remove(table);
        self.live.remove(table);
    }

    fn drop_join_tables(&mut self, join: &PreparedJoin) {
        self.drop_table(&join.left_table);
        self.drop_table(&join.right_table);
    }

    async fn run_lookup(&mut self, stage: &StageNode) -> Result<()> {
        let StageKind::TransformLookup { main, steps } = &stage.kind else {
            unreachable!("called for transform.lookup only");
        };
        let id = stage.id.as_str();
        let multi = steps.len() > 1;
        let reject_table = format!("{id}_reject");
        let mut left_ref = main.clone();
        let mut prev_step: Option<String> = None;
        let mut main_schema: Option<SchemaRef> = None;
        let mut all_missed: Option<StageWriter> = None;
        let mut total_missed = 0u64;

        for (i, step) in steps.iter().enumerate() {
            let last = i + 1 == steps.len();
            let left_label = match i {
                0 => format!("main input '{main}'"),
                _ => "the result so far".to_string(),
            };
            let right_label = format!("{} input '{}'", step.alias, step.ref_stage);
            let mut join = self
                .prepare_join(
                    (&left_ref, &left_label),
                    (&step.ref_stage, &right_label),
                    &step.keys,
                    step.ref_filter.as_deref(),
                    step.trim_keys,
                )
                .await?;
            if let Some(t) = prev_step.take() {
                self.drop_table(&t);
            }
            if i == 0 {
                main_schema = Some(join.left_schema.clone());
                if multi {
                    let mut w = self.store.writer();
                    w.push(with_reason(&RecordBatch::new_empty(join.left_schema.clone()), "")?)?;
                    all_missed = Some(w);
                }
            }
            let mut unique = join.right_keys();
            let advice = "set on_duplicate = \"keep_first\" with order_by to use one row per key";
            let mut leave_out = vec![SEQ];
            if let Some(r) = &step.range {
                leave_out.push(r.from.as_str());
                leave_out.extend(r.to.as_deref());
            }
            let right_side = format!("{} input", step.alias);
            join.columns = right_columns(
                &join.left_schema,
                &join.right_schema,
                &step.keys,
                &step.select,
                &leave_out,
                &right_side,
            )?;
            let split = step.on_miss != "null_fill";
            let cache_key = if i == 0 { id.to_string() } else { format!("{id}.{}", step.alias) };
            let next_table = if last { id.to_string() } else { format!("__step_{}", i + 1) };
            let miss_reason = match multi {
                true => format!("LOOKUP_MISS: {}", step.ref_stage),
                false => "LOOKUP_MISS".to_string(),
            };
            let target = StepOut {
                stage_id: id,
                cache_key: &cache_key,
                out_table: &next_table,
                reject_table: (!multi).then_some(reject_table.as_str()),
                miss_reason: &miss_reason,
            };
            let (out, missed, hits) = match &step.range {
                None => {
                    join.right_from = self
                        .settle_duplicates(
                            id,
                            &step.ref_stage,
                            (&join.right_from, &join.right_schema),
                            unique,
                            &step.on_duplicate,
                            &step.order_by,
                            &right_label,
                            advice,
                        )
                        .await?;
                    self.run_join(&target, &join, &step.keys, "left", split).await?
                }
                Some(r) => {
                    check_range_types(&join, r)?;
                    if r.to.is_none() {
                        // Two rows that start together leave open which is the latest.
                        unique.push(quote(&r.from));
                        join.right_from = self
                            .settle_duplicates(
                                id,
                                &step.ref_stage,
                                (&join.right_from, &join.right_schema),
                                unique,
                                &step.on_duplicate,
                                &step.order_by,
                                &right_label,
                                advice,
                            )
                            .await?;
                    }
                    self.run_range(&target, &join, r, split).await?
                }
            };
            if step.on_miss == "fail_job" && missed.rows() > 0 {
                bail!("LOOKUP_MISS: {} rows of '{main}' have no match in '{}'", missed.rows(), step.ref_stage);
            }
            self.finish_join(id, &join, hits);
            self.register(&next_table, out)?;
            if multi {
                if split && missed.rows() > 0 {
                    let schema = main_schema.as_ref().expect("set at step 0");
                    let w = all_missed.as_mut().expect("set at step 0");
                    for b in missed.read()? {
                        let b = b?;
                        if b.num_rows() == 0 {
                            continue;
                        }
                        let columns: Vec<_> = (0..schema.fields().len()).map(|c| b.column(c).clone()).collect();
                        let plain = RecordBatch::try_new(schema.clone(), columns)?;
                        w.push(with_reason(&plain, &miss_reason)?)?;
                    }
                    total_missed += missed.rows();
                }
            } else {
                total_missed = missed.rows();
                self.register(&reject_table, missed)?;
            }
            if !last {
                left_ref = next_table.clone();
                prev_step = Some(next_table);
            }
        }
        if let Some(w) = all_missed {
            self.register(&reject_table, w.finish()?)?;
        }
        self.warn_unread_misses(id, total_missed);
        Ok(())
    }

    /// Compare pairs of columns or expressions of the same type, where empty equals empty.
    async fn plans_with_nulls(&self, keys: &[(String, String)], left: &str, right: &str) -> Result<Vec<KeyPlan>> {
        let mut plans = Vec::new();
        for (l, r) in keys {
            let count = |k: &str, t: &str| format!("SELECT count(*) AS n FROM {} WHERE {k} IS NULL", quote(t));
            let nulls = format!("SELECT sum(n) FROM ({} UNION ALL {})", count(l, left), count(r, right));
            match self.count_sql(&nulls).await? {
                0 => plans.push(KeyPlan { label: r.clone(), left: l.clone(), right: r.clone(), risk: KeyRisk::None }),
                _ => plans.extend(key_with_nulls(l, r)),
            }
        }
        Ok(plans)
    }

    async fn run_change_capture(&mut self, stage: &StageNode) -> Result<()> {
        let StageKind::TransformChangeCapture { before, after, keys, compare, ignore, keep_unchanged, on_duplicate, order_by } =
            &stage.kind
        else {
            unreachable!("called for transform.change_capture only");
        };
        let id = stage.id.as_str();
        let (new, old) = (self.input_schema(after).await?.1, self.input_schema(before).await?.1);
        let sides = [("after", after), ("before", before)].map(|(s, r)| format!("{s} input '{r}'"));
        let schema = Arc::new(
            union_schema(&[(sides[0].as_str(), &*new), (sides[1].as_str(), &*old)], false)
                .context("before and after must have the same columns")?,
        );
        let compared = compared_columns(&schema, keys, compare, ignore)?;
        let (left_table, right_table) = ("__join_left".to_string(), "__join_right".to_string());
        self.numbered(after, &left_table, Some(&schema)).await?;
        self.numbered(before, &right_table, Some(&schema)).await?;

        let pairs: Vec<_> = keys.iter().map(|k| (quote(k), quote(k))).collect();
        let plans = self.plans_with_nulls(&pairs, &left_table, &right_table).await?;
        let exprs: Vec<String> = plans.iter().map(|p| p.left.clone()).collect();
        let advice = "set on_duplicate = \"keep_first\" with order_by to use one row per key, or add a column to keys";
        let mut from = Vec::new();
        for ((table, reference), side) in [(&left_table, after), (&right_table, before)].into_iter().zip(&sides) {
            let from_table = quote(table);
            from.push(
                self.settle_duplicates(id, reference, (&from_table, &schema), exprs.clone(), on_duplicate, order_by, side, advice)
                    .await?,
            );
        }
        let sql = changes_sql(&from[0], &from[1], &schema, &plans, &compared, *keep_unchanged);
        let join = PreparedJoin {
            left_table,
            left_schema: schema.clone(),
            right_table,
            right_schema: schema,
            right_from: from.remove(1),
            right_risks: Vec::new(),
            right_name: String::new(),
            sides: Default::default(),
            plans,
            columns: Vec::new(),
        };
        let (rows_after, rows_before) = (self.row_counts[&join.left_table], self.row_counts[&join.right_table]);
        let (out, _, _) = self.join_sorted(&join, &sql, false, "LOOKUP_MISS").await?;
        self.drop_join_tables(&join);
        self.register(id, out)?;
        if rows_before > 0 {
            let deleted = self
                .count_sql(&format!("SELECT count(*) FROM {} WHERE {CHANGE_TYPE} = 'delete'", quote(&id.to_ascii_lowercase())))
                .await?;
            // An incomplete file looks the same as many deletions.
            if rows_after == 0 || deleted * 2 > rows_before {
                self.warn(format!(
                    "{id}: {deleted} of {rows_before} rows in '{before}' are missing from '{after}'; check that '{after}' is complete"
                ));
            }
        }
        Ok(())
    }

    /// Equality keys plus a range, through a sorted index.
    async fn run_range(&mut self, target: &StepOut<'_>, join: &PreparedJoin, range: &LookupRangeIr, split: bool) -> Result<Joined> {
        let (from, to) = ("__from", "__to");
        // Marks a match; like the keys, it is dropped from the output.
        let found = "__kfound";
        let key_list = |exprs: Vec<String>| -> String {
            exprs.iter().enumerate().map(|(i, e)| format!(", {e} AS __k{i}")).collect()
        };
        let columns: String =
            join.columns.iter().map(|(c, out)| format!(", {} AS {}", quote(c), quote(out))).collect();
        let ref_sql = format!(
            "SELECT 1 AS {found}, {} AS {from}{}{}{columns} FROM {} ORDER BY {SEQ}",
            quote(&range.from),
            range.to.as_ref().map(|t| format!(", {} AS {to}", quote(t))).unwrap_or_default(),
            key_list(join.right_keys()),
            join.right_from,
        );
        let refs = self.sql_to_stage(&ref_sql).await?.load()?;
        let cfg = RangeLookupConfig {
            eq_keys: (0..join.plans.len()).map(|i| format!("__k{i}")).collect(),
            mode: if range.to.is_some() { RangeMode::Interval } else { RangeMode::AsOf },
            probe_col: range.value.clone(),
            range_from: from.to_string(),
            range_to: range.to.as_ref().map(|_| to.to_string()),
            inclusive_to: range.include_to,
            non_overlapping: true,
            on_overlap: if range.take_latest { OverlapPolicy::TakeLatest } else { OverlapPolicy::FailJob },
            on_miss: if split { MissPolicy::Reject } else { MissPolicy::NullFill },
            select: join.columns.iter().map(|(_, out)| out.clone()).chain([found.to_string()]).collect(),
        };
        let probe_type = join.left_schema.field_with_name(&range.value)?.data_type();
        let index = RangeIndex::build(concat_batches(&refs[0].schema(), &refs)?, probe_type, &cfg)?;
        self.look_up(target, join, move |rows| {
            let (matched, rejected) = index.probe(rows)?;
            let mark = matched.column_by_name(found).context("no match marker")?;
            let hits = (matched.num_rows() - mark.null_count()) as u64;
            Ok(Probed { rows: vec![without_keys(&matched)?], missed: without_keys(&rejected)?, hits })
        })
        .await
    }

    async fn run_map(
        &mut self,
        id: &str,
        input: &str,
        outputs: &[MapOutput],
        classify_sql: &str,
    ) -> Result<()> {
        let ports = outputs.len();
        let classified = self.physical_plan(classify_sql).await?.schema();
        let input_cols: Vec<String> =
            classified.fields().iter().map(|f| f.name().clone()).filter(|n| n != "_port_id").collect();
        let steps: Vec<PortStep> = outputs.iter().map(|o| self.port_step(id, o)).collect::<Result<_>>()?;
        // The columns of every port are computed as soon as a batch is classified. Only an
        // expression that looks beyond its own row has to wait for all rows of its port.
        let mut plans = Vec::with_capacity(ports);
        for (i, out) in outputs.iter().enumerate() {
            let tmp = format!("__map_{i}");
            self.ctx.register_table(tmp.as_str(), schema_only_table(classified.clone())?)?;
            let sql = build_port_projection_sql(id, out, &tmp, &input_cols)?;
            let plan = self.physical_plan(&sql).await.with_context(|| format!("output '{}'", out.port))?;
            self.ctx.deregister_table(tmp.as_str())?;
            plans.push((sql, works_row_by_row(plan.as_ref()).then_some(plan)));
        }
        let ready: Vec<_> = steps.iter().cloned().zip(plans.iter().map(|(_, p)| p.clone())).collect();
        let split = move |b: RecordBatch| {
            let port_col = b.schema().index_of("_port_id")?;
            let parts = split_batch_by_port_id(&b, port_col, ports)?;
            let none = b.slice(0, 0);
            let parts = parts
                .into_iter()
                .zip(&ready)
                .map(|(part, (step, plan))| match (part, plan) {
                    // The first batch is empty and carries the columns.
                    (None, _) if b.num_rows() > 0 => Ok((Vec::new(), Vec::new())),
                    (part, Some(plan)) => step.finish(apply(plan.as_ref(), &part.unwrap_or_else(|| none.clone()))?),
                    (part, None) => Ok((vec![part.unwrap_or_else(|| none.clone())], Vec::new())),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((b.num_rows() as u64, parts))
        };
        let tables: Vec<String> = outputs.iter().map(|o| format!("{id}_{}", o.port)).collect();
        let start = || {
            let writers = tables.iter().zip(&plans).map(|(t, (_, plan))| match plan {
                Some(_) => self.output(t),
                None => self.store.writer(),
            });
            (writers.map(|w| (w, HashMap::new())).collect::<Vec<_>>(), 0u64, 0u64)
        };
        let keep = |(w, nulls): &mut (StageWriter, HashMap<String, usize>), (batches, found): Finished| {
            for (col, n) in found {
                *nulls.entry(col).or_default() += n;
            }
            batches.into_iter().try_for_each(|b| w.push(b))
        };
        let (results, total, routed) = self
            .map_in_order(input, classify_sql, split, start, |(writers, total, routed), (rows, parts)| {
                *total += rows;
                for (w, part) in writers.iter_mut().zip(parts) {
                    *routed += part.0.iter().map(|b| b.num_rows() as u64).sum::<u64>();
                    keep(w, part)?;
                }
                Ok(())
            })
            .await?;
        if routed < total {
            self.warn(format!(
                "{id}: {} rows match no output and were dropped; add an output with otherwise = true to keep them",
                total - routed
            ));
        }
        for (i, ((out, step), ((writer, nulls), (sql, plan)))) in
            outputs.iter().zip(steps).zip(results.into_iter().zip(plans)).enumerate()
        {
            let (writer, nulls) = match plan {
                Some(_) => (writer, nulls),
                None => {
                    let tmp = format!("__map_{i}");
                    self.register(&tmp, writer.finish()?)?;
                    let done = self
                        .map_in_order(&tmp, &sql, move |b| step.finish(b), || (self.output(&tables[i]), HashMap::new()), &keep)
                        .await
                        .with_context(|| format!("output '{}'", out.port))?;
                    self.ctx.deregister_table(tmp.as_str())?;
                    self.tables.remove(&tmp);
                    done
                }
            };
            let mut nulls: Vec<_> = nulls.into_iter().collect();
            nulls.sort();
            for (col, n) in nulls {
                self.warn(format!(
                    "{id}.{}: {n} NULLs in '{col}', which the mapping declares as not null",
                    out.port
                ));
            }
            self.register(&tables[i], writer.finish()?)?;
        }
        Ok(())
    }

    /// What remains to be done with the computed columns of a port.
    fn port_step(&mut self, id: &str, out: &MapOutput) -> Result<PortStep> {
        let mode = match out.pii_policy.as_deref() {
            Some("tokenize") => Some(PiiTransformMode::Tokenize),
            Some("mask") => Some(PiiTransformMode::Mask),
            _ => None,
        };
        let pii_cols = match mode.is_some() && self.pii.enabled {
            true => self.protected_columns(id, out),
            false => HashSet::new(),
        };
        if mode == Some(PiiTransformMode::Tokenize) && !pii_cols.is_empty() && self.cfg.pii_key == DEV_PII_KEY {
            // Outside `dev` the work stops here: see `token_key`.
            let env = self.resolved.sys.get("env").map_or("dev", String::as_str);
            crate::udf::token_key(env).map_err(|e| anyhow::anyhow!("{id}.{}: {e}", out.port))?;
            self.warn(format!(
                "{id}.{}: tokens use the built-in development key; set CLEARPIPE_PII_KEY before using real data",
                out.port
            ));
        }
        let required =
            out.mapping.iter().filter(|m| !m.nullable).map(|m| m.target.to_ascii_lowercase()).collect();
        Ok(PortStep { required, mode, pii_cols, key: self.cfg.pii_key.clone() })
    }

    async fn physical_plan(&self, sql: &str) -> Result<Arc<dyn ExecutionPlan>> {
        let state = self.ctx.state();
        let plan = state.create_logical_plan(sql).await.with_context(|| format!("SQL error in:\n{sql}"))?;
        let mut df = DataFrame::new(state, plan);
        let params = bind_sql_params(sql, &self.resolved.params)?;
        if !params.is_empty() {
            df = df.with_param_values(params)?;
        }
        Ok(df.create_physical_plan().await?)
    }

    /// Columns `pii_policy` has to protect. Lineage reports a protected port as clean, so work it
    /// out as if the policy were not there.
    fn protected_columns(&self, id: &str, out: &MapOutput) -> HashSet<String> {
        let mut ir = self.ir.clone();
        if let Some(StageKind::TransformMap { outputs, .. }) =
            ir.stages.get_mut(id).map(|s| &mut s.kind)
        {
            for o in outputs.iter_mut() {
                o.pii_policy = None;
            }
        }
        let report = analyze_pii_lineage(&ir);
        report.stage_pii.get(&format!("{id}.{}", out.port)).cloned().unwrap_or_default()
    }

    /// Split an input by key so that each part fits in memory and holds all rows of its keys.
    async fn partition_by_key(&self, reference: &str, keys: &[String]) -> Result<Vec<StageData>> {
        let data = self.whole_input(reference).await?;
        if !data.is_spilled() {
            return Ok(vec![data]);
        }
        self.split_by_key(&data, keys, self.partitions_for(data.bytes()), false)
    }

    /// An input that can be read more than once.
    async fn whole_input(&self, reference: &str) -> Result<StageData> {
        if let Some(d) = self.tables.get(&normalize_table_ref(reference)) {
            return Ok(d.clone());
        }
        let mut input = self.open(reference).await?;
        let mut w = self.store.writer();
        w.push(RecordBatch::new_empty(input.schema()))?;
        while let Some(b) = input.next().await? {
            w.push(b)?;
        }
        w.finish()
    }

    fn partitions_for(&self, bytes: usize) -> usize {
        (bytes / (self.store.budget() / 2).max(1) + 1).min(256)
    }

    /// With `number`, a last column tells the place of each row in `data`.
    fn split_by_key(&self, data: &StageData, keys: &[String], parts: usize, number: bool) -> Result<Vec<StageData>> {
        let idx = keys
            .iter()
            .map(|k| data.schema().index_of(k).with_context(|| format!("missing key column '{k}'")))
            .collect::<Result<Vec<_>>>()?;
        let mut fields: Vec<_> = data.schema().fields().iter().cloned().collect();
        if number {
            fields.push(Arc::new(Field::new(SEQ, DataType::UInt64, false)));
        }
        let schema = Arc::new(Schema::new(fields));
        let mut writers = self.store.spill_writers(parts);
        for w in &mut writers {
            w.push(RecordBatch::new_empty(schema.clone()))?;
        }
        let mut next = 0u64;
        for b in data.read()? {
            let mut b = b?;
            if number {
                let end = next + b.num_rows() as u64;
                let mut columns = b.columns().to_vec();
                columns.push(Arc::new(UInt64Array::from_iter_values(next..end)));
                b = RecordBatch::try_new(schema.clone(), columns)?;
                next = end;
            }
            let mut rows: Vec<Vec<u32>> = vec![Vec::new(); parts];
            for r in 0..b.num_rows() {
                let mut h = DefaultHasher::new();
                build_composite_key(&b, &idx, r).hash(&mut h);
                rows[(h.finish() % parts as u64) as usize].push(r as u32);
            }
            for (w, r) in writers.iter_mut().zip(rows) {
                if !r.is_empty() {
                    w.push(take_record_batch(&b, &UInt32Array::from(r))?)?;
                }
            }
        }
        writers.into_iter().map(StageWriter::finish).collect()
    }

    // --- Sinks ----------------------------------------------------------------------------

    fn file_format(&self, stage: &StageNode) -> Result<FileFormat> {
        Ok(match &stage.kind {
            StageKind::SinkCsv { csv, .. } => FileFormat::Csv(csv.clone(), self.frame(stage)?),
            StageKind::SinkFixed { fixed, .. } => FileFormat::Fixed(self.fixed_output(fixed)?, self.frame(stage)?),
            StageKind::SinkTree { output, .. } => FileFormat::Tree(output.clone()),
            StageKind::SinkExcel { sheet, has_header, .. } => {
                FileFormat::Excel { sheet: sheet.clone(), has_header: *has_header }
            }
            _ if stage.dataset.is_some() => {
                let mut pii: Vec<String> = self.pii.columns_for(&stage.id).into_iter().collect();
                pii.sort();
                FileFormat::Parquet { pii }
            }
            _ => FileFormat::Parquet { pii: Vec::new() },
        })
    }

    /// Everything goes through staging so a failed contract really publishes nothing.
    fn sink_target(&mut self, stage: &StageNode) -> Result<SinkTarget> {
        let (StageKind::SinkCsv { uri, commit_protocol, .. }
        | StageKind::SinkFixed { uri, commit_protocol, .. }
        | StageKind::SinkTree { uri, commit_protocol, .. }
        | StageKind::SinkExcel { uri, commit_protocol, .. }
        | StageKind::SinkParquet { uri, commit_protocol, .. }) = &stage.kind
        else {
            unreachable!("called for file sinks only");
        };
        let uri = expand_uri_template(uri, self.resolved)?;
        if let Some(to) = &stage.remote {
            let (path, address) = self.outgoing(&stage.id, to, &uri)?;
            return Ok(SinkTarget { path: path.to_string_lossy().to_string(), uri: address, artifact: None });
        }
        refuse_remote_uri(&uri)?;
        if let Some(d) = &stage.dataset {
            dataset::check_target(d, &uri)?;
        }
        if commit_protocol.as_deref() == Some("direct") {
            if let Some(dir) = Path::new(&uri).parent() {
                fs::create_dir_all(dir)?;
            }
            return Ok(SinkTarget { path: uri.clone(), uri, artifact: None });
        }
        let staging_path = prepare_staging_path(&uri, &self.out.run_id, self.out.attempt_id)?;
        let path = staging_path.to_string_lossy().to_string();
        self.out.artifacts.push(StagingArtifact {
            stage_id: stage.id.clone(),
            target_uri: uri.clone(),
            staging_path,
            rows: 0,
        });
        Ok(SinkTarget { path, uri, artifact: Some(self.out.artifacts.len() - 1) })
    }

    async fn write_sink(&mut self, stage: &StageNode) -> Result<u64> {
        let id = stage.id.as_str();
        // It may have been written while its rows were computed.
        let (target, rows) = match self.targets.remove(id) {
            Some((early, target)) => match early.result().await {
                Some(written) => {
                    let written = written?;
                    self.out.warnings.extend(written.notes);
                    if let Some(from) = stage.dependencies.first() {
                        self.alongside.insert(id.to_string(), from.clone());
                    }
                    (target, written.rows)
                }
                None => {
                    let rows = self.write_stored(stage, &target.path, &early.format).await?;
                    (target, rows)
                }
            },
            None => {
                let format = self.file_format(stage)?;
                let target = self.sink_target(stage)?;
                let rows = self.write_stored(stage, &target.path, &format).await?;
                (target, rows)
            }
        };
        if let Some(a) = target.artifact {
            self.out.artifacts[a].rows = rows;
        } else if let (Some(_), Some(o)) = (&stage.remote, self.out.outgoing.last_mut()) {
            o.artifact.rows = rows;
        }
        self.out.sinks.push(SinkOutputSummary {
            stage_id: id.to_string(),
            uri: target.uri,
            rows: rows as usize,
            method: match &stage.remote {
                Some(r) => Some(remote::file_server(self.resolved, &r.connection)?.type_name().to_uppercase()),
                None => None,
            },
        });
        Ok(rows)
    }

    async fn write_stored(&mut self, stage: &StageNode, path: &str, format: &FileFormat) -> Result<u64> {
        let mut frames = Vec::new();
        for (name, input) in stage.kind.inputs() {
            let table = normalize_table_ref(input);
            let df = match self.tables.get(&table) {
                Some(d) => self.ctx.read_table(d.table(1)?)?,
                None => self
                    .ctx
                    .table(table.as_str())
                    .await
                    .with_context(|| format!("missing input '{input}'"))?,
            };
            let df = if self.ir.deterministic { sort_deterministically(df)? } else { on_one_thread(df) };
            frames.push((name.unwrap_or_default().to_string(), df));
        }
        let (_, df) = frames.remove(0);
        let more = frames;
        if let FileFormat::Fixed(f, _) = format {
            let notes = files::check_fixed_output(&stage.id, df.schema().as_arrow(), f)?;
            self.out.warnings.extend(notes);
        }
        let through = self.through(stage)?;
        let write = |df, more| write_file(df, more, path, format, self.max_threads, through.as_deref());
        let held_before = self.ctx.runtime_env().memory_pool.reserved();
        match write(df.clone(), more.clone()).await {
            // Only the sort needs memory, and it runs before the first row is written.
            Err(e) if out_of_memory(&e) => {
                let frugal = |df: DataFrame| -> Result<DataFrame> {
                    let (mut state, plan) = df.into_parts();
                    self.use_little_memory(&mut state)?;
                    Ok(DataFrame::new(state, plan))
                };
                let df = frugal(df)?;
                let more = more.into_iter().map(|(n, d)| Ok((n, frugal(d)?))).collect::<Result<Vec<_>>>()?;
                self.wait_for_memory(held_before).await;
                write(df, more).await
            }
            other => other,
        }
        .with_context(|| format!("writing '{path}'"))
    }

    /// Keep the rows for a database sink and check that they will fit. The table is only written
    /// by [`publish_run`].
    async fn stage_database_write(&mut self, stage: &StageNode) -> Result<u64> {
        let StageKind::SinkDb { input, connection, table, mode, keys, delete_when, pre_sql, post_sql, .. } = &stage.kind
        else {
            unreachable!("called for sink.db only");
        };
        let (source, schema) = self.input_schema(input).await?;
        let table = expand_uri_template(table, self.resolved)?;
        let before = self.bind_statements(&stage.id, connection, pre_sql)?;
        let after = self.bind_statements(&stage.id, connection, post_sql)?;
        let replace = mode == "replace";
        let by_key = mode == "merge" || mode == "update";
        let mut write = TableWrite {
            table: table.clone(),
            mode: match mode.as_str() {
                "truncate" => WriteMode::Truncate,
                "merge" if !keys.is_empty() => WriteMode::Merge,
                "update" => WriteMode::Update,
                _ => WriteMode::Insert,
            },
            keys: if replace { Vec::new() } else { keys.clone() },
        };
        let mut own = None;
        let schema = match delete_when {
            Some(when) => self.columns_to_write(stage, when, (&source, &schema), &table, !before.is_empty()).await?,
            None => schema,
        };
        let client = match self.out.databases.clients.get_mut(connection) {
            Some(c) => c,
            None => own.insert(open_database(self.ir, self.resolved, connection).await?),
        };
        let mut checked = client.check_target(&write, &schema).await;
        if by_key && keys.is_empty() {
            let Some(primary) = checked?.primary else {
                bail!(
                    "{mode} without 'keys' goes by the primary key, but '{table}' has none or the input lacks a column of it; \
                     add keys = [...] for the columns that tell rows apart"
                );
            };
            (write.mode, write.keys) = (if mode == "update" { WriteMode::Update } else { WriteMode::Merge }, primary);
            checked = client.check_target(&write, &schema).await;
        }
        let delete = delete_when.as_ref().map(|_| TableWrite { mode: WriteMode::Delete, ..write.clone() });
        if let (Some(d), Ok(_)) = (&delete, &checked) {
            client.check_target(d, &only_columns(&schema, &d.keys)?).await?;
        }
        drop(own);
        // `pre_sql` may still create or change the table; it is checked again when writing.
        let routed = self.rejects_are_wanted(&stage.id);
        let rules = match checked {
            Ok(rules) => Some(rules),
            Err(e) if before.is_empty() => return Err(e),
            Err(e) if routed => {
                return Err(e.context(format!("'{}.reject' needs the table to exist before 'pre_sql' runs", stage.id)));
            }
            Err(_) => None,
        };
        let (data, gone, source) = match delete_when {
            Some(when) => {
                let (data, gone) = self.rows_to_delete(when, &source, &schema, &write.keys).await?;
                self.register(TO_MERGE, data.clone())?;
                (data, Some(gone), TO_MERGE.to_string())
            }
            None => (self.whole_input(input).await?, None, source),
        };
        let data = match &rules {
            Some(r) => {
                let fit = self.rows_that_fit(&stage.id, data, r, routed).await;
                fit.map_err(|e| if gone.is_some() { e.context("counted without the rows that 'delete_when' takes") } else { e })?
            }
            None => data,
        };
        let read = source.clone();
        let source = if routed { stage.id.clone() } else { source };
        let mut deletes = Vec::new();
        if replace {
            let names: Vec<String> = keys.iter().map(|k| quote(k)).collect();
            // Oracle keeps an empty text as NULL, which no DELETE would find again.
            let oracle = self::connection(self.resolved, connection)?.kind == ir::DbKind::Oracle;
            let is_empty = |(k, name): (&String, &String)| match schema.field_with_name(k) {
                Ok(f) if oracle && f.data_type().is_string() => format!("NULLIF({name}, '') IS NULL"),
                _ => format!("{name} IS NULL"),
            };
            let empty: Vec<String> = keys.iter().zip(&names).map(is_empty).collect();
            let nulls = self.count_sql(&format!("SELECT count(*) FROM {} WHERE {}", quote(&source), empty.join(" OR "))).await?;
            if nulls > 0 {
                bail!("NULL_KEYS: {nulls} rows have an empty key ({}); it is not known which rows of the table they replace", keys.join(", "));
            }
            // Rows that do not fit still say which part of the table the input is about.
            deletes = self.replaced_parts(connection, &table, (keys, rules.as_ref()), &quote(&read)).await?;
            if deletes.is_empty() {
                self.warn(format!("sink '{}': the input has no rows, so nothing in '{table}' was replaced", stage.id));
            }
        }
        if by_key {
            let keys = &write.keys;
            let exprs: Vec<String> = keys.iter().map(|k| quote(k)).collect();
            let from = quote(&source);
            let found = self.first_row(&duplicate_keys_sql(&exprs, &from)).await?;
            if found[0] != "0" {
                bail!(
                    "DUPLICATE_KEYS: {} keys appear more than once in the input, such as '{}'; \
                     it is not known which row should win",
                    found[0],
                    found[1]
                );
            }
            let empty: Vec<String> = exprs.iter().map(|k| format!("{k} IS NULL")).collect();
            let nulls =
                self.count_sql(&format!("SELECT count(*) FROM {from} WHERE {}", empty.join(" OR "))).await?;
            if nulls > 0 && mode == "update" {
                bail!("NULL_KEYS: {nulls} rows have an empty key ({}); it is not known which rows of the table they mean", keys.join(", "));
            }
            if nulls > 0 {
                bail!("NULL_KEYS: {nulls} rows have an empty key ({}); a merge would insert them again on every run", keys.join(", "));
            }
        }
        let mut rows = data.rows();
        let mut deleted = None;
        if let (Some(gone), Some(delete)) = (gone, delete) {
            rows += gone.rows();
            self.register(TO_DELETE, gone)?;
            if routed {
                // Contracts count what the sink took care of.
                let list = schema.fields().iter().map(|f| quote(f.name())).collect::<Vec<_>>().join(", ");
                let all = self.sql_to_stage(&format!("SELECT {list} FROM {} UNION ALL SELECT {list} FROM {TO_DELETE}", quote(&stage.id))).await?;
                self.register(&stage.id, all)?;
            }
            let keys = delete.keys.iter().map(|k| quote(k)).collect::<Vec<_>>().join(", ");
            let data = self.sql_to_stage(&format!("SELECT DISTINCT {keys} FROM {TO_DELETE}")).await?;
            self.drop_table(TO_DELETE);
            self.drop_table(TO_MERGE);
            deleted = Some(DatabaseAction::Write { mode: "delete".to_string(), write: delete, data });
            self.out.columns.insert(stage.id.clone(), record::columns_of(&schema));
        }
        self.out.sinks.push(SinkOutputSummary {
            stage_id: stage.id.clone(),
            uri: database_uri(connection, &table),
            rows: rows as usize,
            method: None,
        });
        let steps = [DatabaseAction::Sql("pre_sql", before), DatabaseAction::Sql("replace", deletes)].into_iter();
        let last = [DatabaseAction::Write { mode: mode.clone(), write, data }, DatabaseAction::Sql("post_sql", after)];
        for action in steps.chain(deleted).chain(last) {
            self.out.database_steps.push(DatabaseStep {
                stage_id: stage.id.clone(),
                connection: connection.clone(),
                action,
            });
        }
        Ok(rows)
    }

    /// The input without the columns that only say what to do with a row: those of `delete_when` and
    /// of a change capture, as far as the table does not have them.
    async fn columns_to_write(
        &mut self,
        stage: &StageNode,
        when: &str,
        (source, schema): (&str, &SchemaRef),
        table: &str,
        made_later: bool,
    ) -> Result<SchemaRef> {
        let StageKind::SinkDb { connection, keys, .. } = &stage.kind else { unreachable!("called for sink.db only") };
        let input = self.ctx.table(quote(source).as_str()).await?;
        let expr = input.parse_sql_expr(when).with_context(|| format!("'delete_when': {when}"))?;
        let captured = stage.dependencies.iter().any(|d| self.ir.stages.get(d).is_some_and(|s| matches!(s.kind, StageKind::TransformChangeCapture { .. })));
        let mut extra: HashSet<String> = expr.column_refs().iter().map(|c| c.name.clone()).collect();
        if captured {
            extra.extend(ir::CHANGE_COLUMNS.map(String::from));
        }
        let kind = self::connection(self.resolved, connection)?.kind;
        let query = BoundSql { sql: select_all(kind, table), values: Vec::new() };
        let mut own = None;
        let client = match self.out.databases.clients.get_mut(connection) {
            Some(c) => c,
            None => own.insert(open_database(self.ir, self.resolved, connection).await?),
        };
        // Whether the table exists at all is checked next, with a better message.
        let there = match client.query_columns(&query).await {
            Ok(c) => c,
            Err(_) if made_later || own.is_some() => Vec::new(),
            Err(e) => return Err(e),
        };
        let keep: Vec<String> = schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| !extra.contains(n) || keys.contains(n) || there.iter().any(|t| t.eq_ignore_ascii_case(n)))
            .collect();
        Ok(Arc::new(only_columns(schema, &keep)?))
    }

    /// The rows to merge and the rows to delete.
    async fn rows_to_delete(&mut self, when: &str, source: &str, schema: &SchemaRef, keys: &[String]) -> Result<(StageData, StageData)> {
        let list = schema.fields().iter().map(|f| quote(f.name())).collect::<Vec<_>>().join(", ");
        let from = quote(source);
        let part = |is: &str| format!("SELECT {list} FROM {from} WHERE ({when}) {is} TRUE");
        let keep = self.sql_to_stage(&part("IS NOT")).await.context("'delete_when'")?;
        let gone = self.sql_to_stage(&part("IS")).await.context("'delete_when'")?;
        self.register(TO_DELETE, gone.clone())?;
        self.register(TO_MERGE, keep.clone())?;
        let names: Vec<String> = keys.iter().map(|k| quote(k)).collect();
        let empty: Vec<String> = names.iter().map(|k| format!("{k} IS NULL")).collect();
        let nulls = self.count_sql(&format!("SELECT count(*) FROM {TO_DELETE} WHERE {}", empty.join(" OR "))).await?;
        if nulls > 0 {
            bail!("NULL_KEYS: {nulls} rows to delete have an empty key ({}); it is not known which rows of the table they mean", keys.join(", "));
        }
        let on: Vec<String> = names.iter().map(|k| format!("k.{k} = g.{k}")).collect();
        let both = self.count_sql(&format!("SELECT count(*) FROM {TO_MERGE} k JOIN {TO_DELETE} g ON {}", on.join(" AND "))).await?;
        if both > 0 {
            bail!("DUPLICATE_KEYS: {both} keys ({}) are both to be deleted and to be written; it is not known which row is right", keys.join(", "));
        }
        self.drop_table(TO_DELETE);
        Ok((keep, gone))
    }

    /// One DELETE for each part of the table that the rows in `from` are about.
    async fn replaced_parts(
        &self,
        connection: &str,
        table: &str,
        (keys, rules): (&[String], Option<&TableRules>),
        from: &str,
    ) -> Result<Vec<BoundSql>> {
        /// Parts are days, regions and the like. More means that the keys tell rows apart instead.
        const MOST: usize = 1000;
        let kind = self::connection(self.resolved, connection)?.kind;
        let names: Vec<String> = keys.iter().map(|k| quote(k)).collect();
        let given: Vec<String> = names.iter().map(|k| format!("{k} IS NOT NULL")).collect();
        let list = names.join(", ");
        let sql = format!("SELECT DISTINCT {list} FROM {from} WHERE {} ORDER BY {list} LIMIT {}", given.join(" AND "), MOST + 1);
        let mut out = Vec::new();
        for b in self.ctx.sql(&sql).await?.collect().await? {
            for row in 0..b.num_rows() {
                let mut values = HashMap::new();
                for (i, c) in b.columns().iter().enumerate() {
                    let param_type = field_type_of(c.data_type())
                        // Two servers may not agree that two such numbers are equal.
                        .filter(|t| *t != FieldType::Double)
                        .with_context(|| format!("column '{}' cannot be a key of mode = \"replace\"", keys[i]))?;
                    values.insert(format!("k{i}"), ParamValue { value: format_cell(c, row), param_type, source: ParamSource::Runtime });
                }
                out.push(bind_named(kind, &delete_part(kind, table, keys, rules), &values)?);
            }
        }
        if out.len() > MOST {
            bail!(
                "REPLACE_TOO_WIDE: keys ({}) have more than {MOST} different values in the input; for mode = \"replace\" they are \
                 the part of the table that the input covers, such as [\"biz_date\"], and not what tells rows apart",
                keys.join(", ")
            );
        }
        Ok(out)
    }

    fn rejects_are_wanted(&self, id: &str) -> bool {
        self.peek || self.ir.rejects_are_read(id)
    }

    // --- Checks ---------------------------------------------------------------------------

    async fn check_contract(&self, c: &ContractCheck, contract: &operators::Contract) -> Result<ContractOutcome> {
        let of = || format!("contract '{}'", c.id);
        let left = self.term_stats(&contract.left.terms).await.with_context(of)?;
        let right = self.term_stats(&contract.right.terms).await.with_context(of)?;
        evaluate_contract(c, contract, &left, &right)
    }

    async fn term_stats(&self, terms: &[ContractTerm]) -> Result<Vec<StageAuditStats>> {
        let mut out = Vec::with_capacity(terms.len());
        for t in terms {
            let mut st = StageAuditStats::default();
            let sink = self.out.sinks.iter().find(|s| s.stage_id == t.stage);
            let table = match self.ir.stages.get(&t.stage).and_then(|s| s.kind.sink_input()) {
                _ if self.tables.contains_key(&t.stage) => t.stage.clone(),
                Some(input) => normalize_table_ref(input),
                None => normalize_table_ref(&t.stage),
            };
            if !self.ctx.table_exist(table.as_str())? {
                bail!("'{}' has no single output; name one as stage.port", t.stage);
            }
            match &t.metric {
                ContractMetric::RawCount => st.raw_count = self.raw_rows(&table).await?,
                ContractMetric::Count => {
                    st.row_count = match sink {
                        Some(s) => s.rows as u64,
                        None => self.table_rows(&table).await?,
                    }
                }
                ContractMetric::Sum { group_by, amount } => {
                    let schema = self.ctx.table_provider(table.as_str()).await?.schema();
                    let find = |name: &str| {
                        schema
                            .fields()
                            .iter()
                            .find(|f| f.name().eq_ignore_ascii_case(name))
                            .with_context(|| format!("'{}' has no column '{name}'", t.stage))
                    };
                    let amount = find(amount)?;
                    st.decimal_scale = match amount.data_type() {
                        DataType::Decimal128(_, s) => *s,
                        t if t.is_integer() => 0,
                        other => bail!("cannot reconcile '{}' exactly: it is {other}", amount.name()),
                    };
                    let keys = group_by
                        .iter()
                        .map(|g| Ok(quote(find(g)?.name())))
                        .collect::<Result<Vec<_>>>()?
                        .join(", ");
                    let sql = format!(
                        "SELECT SUM(CAST({} AS DECIMAL(38, {}))), {keys} FROM {} GROUP BY {keys}",
                        quote(amount.name()),
                        st.decimal_scale,
                        quote(&table.to_ascii_lowercase())
                    );
                    for b in self.ctx.sql(&sql).await?.collect().await? {
                        for r in 0..b.num_rows() {
                            let key: Vec<String> =
                                b.columns()[1..].iter().map(|c| format_cell(c, r)).collect();
                            if !b.column(0).is_null(r) {
                                let sum = b
                                    .column(0)
                                    .as_any()
                                    .downcast_ref::<Decimal128Array>()
                                    .context("unexpected SUM type")?
                                    .value(r);
                                *st.currency_sums.entry(key.join("|")).or_default() += sum;
                            }
                        }
                    }
                }
            }
            out.push(st);
        }
        Ok(out)
    }

    /// `(source rows, rejected rows)` along the main input of every stage above a sink.
    /// Reference tables do not count: their size says nothing about dropped rows.
    async fn upstream_counts(&self, sink: &str) -> Result<(u64, u64)> {
        let (mut sources, mut rejected) = (0, 0);
        // Stages the sink's rows come through, with the ports they leave by.
        let mut used: HashMap<&str, HashSet<&str>> = HashMap::from([(sink, HashSet::from([""]))]);
        for id in self.ir.topo_order.iter().rev().map(String::as_str) {
            let Some(ports) = used.remove(id) else { continue };
            let stage = self.stage(id)?;
            let kinds: Vec<&str> = match &stage.kind {
                StageKind::SourceFixed { records, .. } => records.iter().map(|r| r.name.as_str()).collect(),
                StageKind::SourceFormat { format, .. } if format.has_kinds() => {
                    format.outputs.iter().map(|o| o.name.as_str()).collect()
                }
                _ => Vec::new(),
            };
            let mains: Vec<&str> = match &stage.kind {
                StageKind::SourceFixed { .. } | StageKind::SourceFormat { .. } if !kinds.is_empty() => {
                    // Headers and trailers were never meant to arrive.
                    for name in kinds.iter().filter(|n| ports.contains(*n)) {
                        sources += self.table_rows(&format!("{id}_{name}")).await?;
                    }
                    let bad = self.source_counts.get(id).map_or(0, |c| c.reject_rows);
                    sources += bad;
                    if !ports.contains("reject") {
                        rejected += bad;
                    }
                    continue;
                }
                StageKind::SourceCsv { .. }
                | StageKind::FlowInput { .. }
                | StageKind::SourceFixed { .. }
                | StageKind::SourceFormat { .. }
                | StageKind::SourceTree { .. }
                | StageKind::SourceExcel { .. }
                | StageKind::SourceParquet { .. }
                | StageKind::SourceDb { .. } => {
                    if !ports.contains("reject") {
                        rejected += self.source_counts.get(id).map_or(0, |c| c.reject_rows);
                    }
                    sources += self.raw_rows(id).await?;
                    continue;
                }
                StageKind::TransformSql { inputs, sql, .. } => {
                    main_sql_input(inputs, sql).into_iter().map(String::as_str).collect()
                }
                StageKind::TransformLookup { main, .. } => {
                    if !ports.contains("reject") {
                        rejected += self.table_rows(&format!("{id}_reject")).await?;
                    }
                    vec![main]
                }
                StageKind::TransformMap { input, outputs, .. } => {
                    for o in outputs.iter().filter(|o| o.port.contains("reject")) {
                        if !ports.contains(o.port.as_str()) {
                            rejected += self.table_rows(&format!("{id}_{}", o.port)).await?;
                        }
                    }
                    vec![input]
                }
                StageKind::TransformWaterfall { demand, .. } => vec![demand],
                StageKind::TransformJoin { left, .. } => vec![left],
                StageKind::TransformChangeCapture { after, .. } => vec![after],
                StageKind::TransformUnion { inputs, .. } => inputs.iter().map(String::as_str).collect(),
                StageKind::TransformSurrogateKey { input, .. }
                | StageKind::TransformAggregate { input, .. }
                | StageKind::TransformPivot { input, .. }
                | StageKind::TransformUnpivot { input, .. }
                | StageKind::TransformDedup { input, .. }
                | StageKind::TransformScd2 { input, .. }
                | StageKind::TransformFsm { input, .. }
                | StageKind::SinkCsv { input, .. }
                | StageKind::SinkFixed { input, .. }
                | StageKind::SinkTree { input, .. }
                | StageKind::SinkExcel { input, .. }
                | StageKind::SinkCall { input, .. }
                | StageKind::SinkParquet { input, .. } => vec![input],
                StageKind::SinkDb { input, .. } => {
                    if !ports.contains("reject") {
                        rejected += self.row_counts.get(&format!("{id}_reject")).copied().unwrap_or(0);
                    }
                    vec![input]
                }
                StageKind::ExecDb { .. } | StageKind::Subflow { .. } => continue,
            };
            if mains.is_empty() {
                bail!("cannot tell the main input of '{id}'; name it 'main'");
            }
            for main in mains {
                let (root, port) = main.split_once('.').unwrap_or((main, ""));
                used.entry(root).or_default().insert(port);
            }
        }
        Ok((sources, rejected))
    }
}

/// Run one stage on given inputs, for the tests written in a pipeline file. Returns its outputs by
/// port, with `out` for the main one.
pub(crate) async fn run_single_stage(
    ir: &PipelineIR,
    resolved: &ResolvedParams,
    stage: &StageNode,
    inputs: Vec<(String, RecordBatch)>,
) -> Result<HashMap<String, Vec<RecordBatch>>> {
    let cfg = EngineConfig::default();
    let mut exec = Executor::new(ir, resolved, &cfg, true)?;
    for (reference, batch) in inputs {
        let data = exec.write_all(vec![batch])?;
        exec.register(&normalize_table_ref(&reference), data)?;
    }
    exec.run_stage(exec.stage(&stage.id)?).await?;
    let mut out = HashMap::from([("out".to_string(), exec.load(&stage.id).await?)]);
    let reject = format!("{}_reject", stage.id);
    if exec.tables.contains_key(&reject) {
        out.insert("reject".to_string(), exec.load(&reject).await?);
    }
    Ok(out)
}


/// Both sides of a join, copied, checked and ready for SQL.
/// Protects personal data and counts the empty values that a mapping rules out.
#[derive(Clone)]
struct PortStep {
    required: HashSet<String>,
    mode: Option<PiiTransformMode>,
    pii_cols: HashSet<String>,
    key: String,
}

/// Rows of a port, and the empty values found in its columns.
type Finished = (Vec<RecordBatch>, Vec<(String, usize)>);

impl PortStep {
    fn finish(&self, b: RecordBatch) -> Result<Finished> {
        let mut nulls = Vec::new();
        for (f, c) in b.schema().fields().iter().zip(b.columns()) {
            if c.null_count() > 0 && self.required.contains(&f.name().to_ascii_lowercase()) {
                nulls.push((f.name().clone(), c.null_count()));
            }
        }
        let batches = match self.mode {
            Some(m) => apply_pii_to_batches(&[b], &self.pii_cols, m, &self.key)?,
            None => vec![b],
        };
        Ok((batches, nulls))
    }
}

/// Joined rows, main rows without a partner, and the number of matches.
type Joined = (StageData, StageData, u64);

/// Where one join or lookup step sends its rows, warnings and cached index.
pub(super) struct StepOut<'a> {
    pub stage_id: &'a str,
    pub cache_key: &'a str,
    /// Passed to `Executor::output`: only the node's own id taps waiting sinks.
    pub out_table: &'a str,
    /// Passed to `Executor::output` for rejected rows, or `None` to keep them in the store.
    pub reject_table: Option<&'a str>,
    pub miss_reason: &'a str,
}

struct PreparedJoin {
    left_table: String,
    left_schema: SchemaRef,
    right_table: String,
    right_schema: SchemaRef,
    /// The right table, or a subquery that applies the filter to it.
    right_from: String,
    /// Rows with a risky key, for every key that may have some.
    right_risks: Vec<u64>,
    /// The right input as the stage names it.
    right_name: String,
    /// Both inputs, for messages.
    sides: (String, String),
    plans: Vec<KeyPlan>,
    /// Right-hand columns to add, with their output names.
    columns: Vec<(String, String)>,
}

impl PreparedJoin {
    fn sql(&self, keys: &[JoinKey], how: &str) -> String {
        let left = quote(&self.left_table);
        join_sql((&left, &self.left_schema), &self.right_from, keys, &self.plans, &self.columns, how)
    }

    fn right_keys(&self) -> Vec<String> {
        self.plans.iter().map(|p| p.right.clone()).collect()
    }
}

fn check_range_types(join: &PreparedJoin, range: &LookupRangeIr) -> Result<()> {
    let is_time = |schema: &SchemaRef, name: &str, side: &str| -> Result<bool> {
        let f = schema.field_with_name(name).with_context(|| format!("{side} has no column '{name}'"))?;
        match f.data_type() {
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => Ok(true),
            DataType::Decimal128(_, _) => Ok(false),
            t if t.is_integer() => Ok(false),
            t => bail!("range column '{name}' must be a date, a timestamp or an exact number, not {t}"),
        }
    };
    let value = is_time(&join.left_schema, &range.value, &join.sides.0)?;
    for c in [Some(&range.from), range.to.as_ref()].into_iter().flatten() {
        if is_time(&join.right_schema, c, &join.sides.1)? != value {
            bail!("cannot compare '{}' with '{c}': one is a date or time, the other a number", range.value);
        }
    }
    Ok(())
}

fn with_reason(b: &RecordBatch, reason: &str) -> Result<RecordBatch> {
    with_reasons(b, &vec![reason; b.num_rows()])
}

fn with_reasons<S: AsRef<str>>(b: &RecordBatch, reasons: &[S]) -> Result<RecordBatch> {
    let mut fields: Vec<_> = b.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("_reject_reason", DataType::Utf8, false)));
    let mut columns = b.columns().to_vec();
    columns.push(Arc::new(StringArray::from_iter_values(reasons)));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

fn without_keys(b: &RecordBatch) -> Result<RecordBatch> {
    let keep: Vec<usize> =
        (0..b.num_columns()).filter(|&i| !b.schema().field(i).name().starts_with("__k")).collect();
    Ok(b.project(&keep)?)
}

/// The input that drives a SQL stage: `main`, or the first input named after FROM.
fn main_sql_input<'s>(inputs: &'s HashMap<String, String>, sql: &str) -> Option<&'s String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"(?i)\bFROM\s+([A-Za-z_][A-Za-z0-9_]*)").expect("valid regex"));
    inputs
        .get("main")
        .or_else(|| re.captures_iter(sql).find_map(|c| inputs.get(&c[1])))
        .or_else(|| (inputs.len() == 1).then(|| inputs.values().next()).flatten())
}

fn incoming_whole(parts: &[StageData], exec: &Executor) -> Result<StageData> {
    let mut w = exec.store.writer();
    for p in parts {
        w.push(RecordBatch::new_empty(p.schema().clone()))?;
        for b in p.read()? {
            w.push(b?)?;
        }
    }
    w.finish()
}

/// Several sorts and a join may share one thread's part of the pool.
/// With less input than this, another thread costs more than it saves.
const BYTES_PER_THREAD: usize = 4 << 20;

/// One being read, one being calculated, two waiting and one being written.
const BATCHES_PER_THREAD: usize = 5;

/// Less than this on disk takes no time worth mentioning.
const WORTH_TELLING: usize = 100 << 20;

/// Joins are divided into parts of this fraction of the memory limit: room for a hash table and for
/// sorting the result.
const JOIN_PART_SHARE: usize = 8;

/// A join in one piece takes this many times its input, and something for each thread.
const JOIN_TAKES: usize = 3;
const JOIN_SPARE: usize = 1 << 30;

/// A way to run a query.
enum Attempt {
    /// The fastest, but one side of each join must fit in memory.
    HashJoin,
    /// Joins sort both sides, which can go to disk.
    MergeJoin,
    /// The same with few threads and small batches, so that each sort gets a workable share.
    LittleMemory,
    /// For a sort and nothing else.
    SortAlone { bytes_per_thread: usize },
}

const ANY_QUERY: [Attempt; 3] = [Attempt::HashJoin, Attempt::MergeJoin, Attempt::LittleMemory];

const LOW_MEMORY_BYTES_PER_THREAD: usize = 96 << 20;

fn out_of_memory(e: &DataFusionError) -> bool {
    matches!(e.find_root(), DataFusionError::ResourcesExhausted(_))
}

fn path_strings(paths: &[PathBuf]) -> Result<Vec<String>> {
    paths
        .iter()
        .map(|p| Ok(p.to_str().context("non-UTF8 source path")?.to_string()))
        .collect()
}

fn describe_rejects(r: &RecordBatch) -> String {
    let cell = |name: &str, i: usize| r.column_by_name(name).map(|c| format_cell(c, i)).unwrap_or_default();
    (0..r.num_rows().min(3))
        .map(|i| format!("{} row {}: {}", cell("_source_file", i), cell("_source_row", i), cell("_reject_reason", i)))
        .collect::<Vec<_>>()
        .join("; ")
}

fn fsm_config(kind: &StageKind) -> FsmConfig {
    let StageKind::TransformFsm {
        initial_state, pools, base_score, pool_col, score_col, path_col, reasons_col, max_steps,
        transitions, ..
    } = kind
    else {
        unreachable!("called for transform.fsm only");
    };
    FsmConfig {
        initial_state: initial_state.clone(),
        pools: pools.clone(),
        base_score: *base_score,
        pool_col: pool_col.clone(),
        score_col: score_col.clone(),
        path_col: path_col.clone(),
        reasons_col: reasons_col.clone(),
        max_steps: *max_steps,
        transitions: transitions
            .iter()
            .map(|t| FsmTransitionSpec {
                state: t.state.clone(),
                when: t.when.clone(),
                target: t.target.clone(),
                score_delta: t.score_delta,
                reason: t.reason.clone(),
            })
            .collect(),
    }
}

// The memory that `transform.waterfall` takes: for a supply, a demand and a link beside twice its
// columns, for the key of a supply or demand while the groups are found, and at least for one part.
const WATERFALL_ROW: [usize; 3] = [160, 160, 200];
const WATERFALL_KEY: usize = 75;
const WATERFALL_PART: usize = 16 << 20;

/// The widest amount column of `supply`, `demand` and the caps, and at least 2, so that no digit
/// is rounded away without notice.
fn waterfall_scale(columns: [(&str, &[RecordBatch]); 3]) -> Result<i8> {
    let mut scale = 2;
    for (name, side) in columns {
        let Some(field) = side.first().and_then(|b| b.schema().field_with_name(name).ok().cloned()) else { continue };
        let (DataType::Decimal128(_, s) | DataType::Decimal256(_, s)) = field.data_type() else { continue };
        if *s > 9 {
            bail!("transform.waterfall: '{name}' has {s} decimal places but amounts can have at most 9; round it first, or set 'scale'");
        }
        scale = scale.max(*s);
    }
    Ok(scale)
}

pub(crate) fn waterfall_config(
    kind: &StageKind,
    supply: &[RecordBatch],
    demand: &[RecordBatch],
    links: &[RecordBatch],
) -> Result<WaterfallConfig> {
    let StageKind::TransformWaterfall {
        supply_key, supply_amt, demand_key, demand_amt, link_supply_key, link_demand_key,
        link_cap_col, link_eff_col, link_weight_col, link_pass_col, scale, passes, ..
    } = kind
    else {
        unreachable!("called for transform.waterfall only");
    };
    let scale = match scale {
        Some(s) => *s,
        None => waterfall_scale([
            (supply_amt, supply),
            (demand_amt, demand),
            (link_cap_col.as_deref().unwrap_or_default(), links),
        ])?,
    };
    Ok(WaterfallConfig {
        max_threads: None,
        supply_key: supply_key.clone(),
        supply_amt: supply_amt.clone(),
        demand_key: demand_key.clone(),
        demand_amt: demand_amt.clone(),
        link_supply_key: link_supply_key.clone(),
        link_demand_key: link_demand_key.clone(),
        link_cap_col: link_cap_col.clone(),
        link_eff_col: link_eff_col.clone(),
        link_weight_col: link_weight_col.clone(),
        link_pass_col: link_pass_col.clone(),
        scale,
        passes: passes
            .iter()
            .map(|p| WaterfallPassSpec {
                name: p.name.clone(),
                mode: match p.mode.as_str() {
                    "pro_rata" => WaterfallMode::ProRata,
                    _ => WaterfallMode::Priority,
                },
                filter_value: p.filter_value.clone(),
                order_by: p
                    .order_by
                    .iter()
                    .map(|(col, desc)| WaterfallOrderSpec { col: col.clone(), desc: *desc })
                    .collect(),
                max_rounds: p.max_rounds,
            })
            .collect(),
    })
}

fn detect_git_commit() -> String {
    Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string())
}

fn numbered_columns(exprs: &[String]) -> String {
    exprs.iter().enumerate().map(|(i, e)| format!("{e} AS __k{i}")).collect::<Vec<_>>().join(", ")
}

/// Rows of this batch that fit in `bytes`, within reason.
fn batch_rows(b: &RecordBatch, bytes: usize) -> usize {
    let row = rows_size(b) / b.num_rows().max(1);
    (bytes / row.max(1)).clamp(256, MAX_BATCH_ROWS)
}

/// Merge parts that are each sorted by their last column, [`ORDER`](crate::relational::ORDER).
/// Rows with the same value must all be in one part.
fn merge_by_order(parts: &[StageData], mut each: impl FnMut(RecordBatch) -> Result<()> + Send) -> Result<()> {
    struct Cursor {
        rest: BatchReader,
        batch: RecordBatch,
        order: UInt64Array,
    }
    let load = |mut rest: BatchReader| -> Result<Option<Cursor>> {
        let Some(batch) = rest.next().transpose()? else { return Ok(None) };
        let order = batch.column(batch.num_columns() - 1).as_primitive::<UInt64Type>().clone();
        Ok(Some(Cursor { rest, batch, order }))
    };
    each(RecordBatch::new_empty(parts[0].schema().clone()))?;
    let mut open = Vec::with_capacity(parts.len());
    for p in parts {
        open.extend(load(p.read()?)?);
    }
    // Everything up to the first batch end is in memory, so that much is complete.
    while let Some(limit) = open.iter().map(|c| c.order.value(c.order.len() - 1)).min() {
        let mut ready = Vec::new();
        let mut next = Vec::with_capacity(open.len());
        for mut c in open {
            let n = c.order.values().partition_point(|v| *v <= limit);
            if n > 0 {
                ready.push(c.batch.slice(0, n));
            }
            if n < c.order.len() {
                c.batch = c.batch.slice(n, c.order.len() - n);
                c.order = c.order.slice(n, c.order.len() - n);
                next.push(c);
            } else {
                next.extend(load(c.rest)?);
            }
        }
        open = next;
        let rows = concat_batches(&ready[0].schema(), &ready)?;
        let order = rows.column(rows.num_columns() - 1).as_primitive::<UInt64Type>();
        let mut place: Vec<(u64, u32)> = order.values().iter().copied().zip(0..).collect();
        place.sort_unstable();
        let place = UInt32Array::from_iter_values(place.into_iter().map(|(_, i)| i));
        each(take_record_batch(&rows, &place)?)?;
    }
    Ok(())
}

/// Schema-only partition that yields no rows; DataFusion indexes `partitions[0]` when pushing a projection into `StreamingTableExec`.
#[derive(Debug)]
struct EmptyPartition(SchemaRef);

impl PartitionStream for EmptyPartition {
    fn schema(&self) -> &SchemaRef {
        &self.0
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(self.0.clone(), futures::stream::empty()))
    }
}

fn schema_only_table(schema: SchemaRef) -> Result<Arc<dyn TableProvider>> {
    let part: Arc<dyn PartitionStream> = Arc::new(EmptyPartition(schema.clone()));
    Ok(Arc::new(StreamingTable::try_new(schema, vec![part])?))
}

/// Whether each input batch gives exactly one output batch, in the same partition.
fn works_row_by_row(plan: &dyn ExecutionPlan) -> bool {
    match plan.name() {
        "ProjectionExec" | "CooperativeExec" => plan.children().iter().all(|c| works_row_by_row(c.as_ref())),
        "StreamingTableExec" => true,
        _ => false,
    }
}

/// Like [`works_row_by_row`], but some rows may be left out.
fn works_batch_by_batch(plan: &dyn ExecutionPlan) -> bool {
    let this = match plan.name() {
        "ProjectionExec" | "CooperativeExec" => true,
        "FilterExec" => plan.downcast_ref::<FilterExec>().is_some_and(|f| f.fetch().is_none()),
        "StreamingTableExec" => return plan.downcast_ref::<StreamingTableExec>().is_some_and(|t| t.limit().is_none()),
        _ => false,
    };
    this && plan.children().iter().all(|c| works_batch_by_batch(c.as_ref()))
}

/// Compute the result of a plan that [`works_batch_by_batch`] for one batch of its table.
fn apply(plan: &dyn ExecutionPlan, batch: &RecordBatch) -> Result<RecordBatch> {
    if let Some(table) = plan.downcast_ref::<StreamingTableExec>() {
        return Ok(match table.projection() {
            Some(columns) => batch.project(columns)?,
            None => batch.clone(),
        });
    }
    let input = apply(plan.children()[0].as_ref(), batch)?;
    if let Some(f) = plan.downcast_ref::<FilterExec>() {
        let keep = f.predicate().evaluate(&input)?.into_array(input.num_rows())?;
        let rows = filter_record_batch(&input, keep.as_boolean())?;
        return Ok(match f.projection() {
            Some(columns) => rows.project(columns)?,
            None => rows,
        });
    }
    let Some(p) = plan.downcast_ref::<ProjectionExec>() else { return Ok(input) };
    let columns = p
        .expr()
        .iter()
        .map(|e| Ok(e.expr.evaluate(&input)?.into_array(input.num_rows())?))
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(input.num_rows()));
    Ok(RecordBatch::try_new_with_options(plan.schema(), columns, &options)?)
}

/// Run every stream and `work` on its own task, and hand over the results one stream after the
/// other: the first batch of each, then the second of each, and so on. Returns the number of rows.
async fn in_turn<T: Send + 'static, F: Future<Output = ()>>(
    streams: Vec<SendableRecordBatchStream>,
    work: impl Fn(RecordBatch) -> Result<T> + Send + Sync + 'static,
    mut each: impl FnMut(T) -> Result<()>,
    room: impl Fn() -> F,
) -> Result<u64> {
    let work = Arc::new(work);
    // Dropping the set stops the tasks.
    let mut tasks = JoinSet::new();
    let mut results = Vec::with_capacity(streams.len());
    for mut stream in streams {
        // Little is kept waiting, so a slow writer does not fill the memory.
        let (tx, rx) = mpsc::channel(2);
        results.push(rx);
        let work = work.clone();
        tasks.spawn(async move {
            while let Some(b) = stream.next().await {
                let result = b.map_err(anyhow::Error::from).and_then(|b| Ok((b.num_rows() as u64, work(b)?)));
                let failed = result.is_err();
                if tx.send(result).await.is_err() || failed {
                    break;
                }
            }
        });
    }
    let mut rows = 0;
    'all: loop {
        for rx in &mut results {
            // The first stream without a next batch is where the input ended.
            let Some(result) = rx.recv().await else { break 'all };
            let (n, t) = result?;
            rows += n;
            each(t)?;
            room().await;
        }
    }
    drop(results);
    while let Some(done) = tasks.join_next().await {
        done.context("a worker thread failed")?;
    }
    Ok(rows)
}

fn build_port_projection_sql(
    stage_id: &str,
    out: &MapOutput,
    tmp_table: &str,
    input_cols: &[String],
) -> Result<String> {
    let mapped_targets: HashSet<&str> = out.mapping.iter().map(|m| m.target.as_str()).collect();
    let drop_set: HashSet<&str> = out.drop_cols.iter().map(|s| s.as_str()).collect();

    let mut items: Vec<String> = out
        .mapping
        .iter()
        .map(|m| format!("CAST(({}) AS {}) AS {}", m.expr, m.field_type.to_sql_type(), quote(&m.target)))
        .collect();

    match out.unmapped {
        UnmappedPolicy::Drop => {}
        UnmappedPolicy::Passthrough => {
            for col in input_cols {
                if !mapped_targets.contains(col.as_str())
                    && !drop_set.contains(col.as_str())
                    && !col.starts_with("sv_")
                {
                    items.push(quote(col));
                }
            }
        }
        UnmappedPolicy::Error => {
            let unmapped: Vec<&String> = input_cols
                .iter()
                .filter(|c| {
                    !mapped_targets.contains(c.as_str())
                        && !drop_set.contains(c.as_str())
                        && !c.starts_with("sv_")
                        && !c.starts_with("_source_")
                })
                .collect();
            if !unmapped.is_empty() {
                bail!(
                    "UNMAPPED_COLUMNS in stage '{}.{}': {:?}",
                    stage_id,
                    out.port,
                    unmapped
                );
            }
        }
    }

    Ok(format!("SELECT {} FROM {tmp_table}", items.join(", ")))
}

fn sort_deterministically(df: DataFrame) -> Result<DataFrame> {
    let exprs: Vec<_> = df
        .schema()
        .fields()
        .iter()
        .map(|f| Expr::Column(Column::from_name(f.name())).sort(true, true))
        .collect();
    if exprs.is_empty() {
        return Ok(df);
    }
    Ok(df.sort(exprs)?)
}

/// A folder would otherwise be made with the name `s3:`.
fn refuse_remote_uri(uri: &str) -> Result<()> {
    match uri.split_once("://") {
        Some((scheme, _)) if !scheme.contains(['/', '\\']) => bail!(
            "'{uri}' is not on this machine; describe the server in connections.toml (type s3, sftp or http), name it in \
             'connection', and let 'uri' be the path there"
        ),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    /// Without the wait, the next attempt of a query has to do with what the last one still holds.
    #[tokio::test]
    async fn a_retry_waits_until_the_memory_is_back() {
        use datafusion::execution::memory_pool::MemoryConsumer;
        let doc = pipemd::parse_pipe_md("~~~~toml pipeline\nid = \"p\"\n~~~~\n").unwrap();
        let ir = ir::compile_pipeline(&doc, &ir::ProjectDefaults::default()).unwrap();
        let (resolved, cfg) = (ResolvedParams::default(), EngineConfig::default());
        let exec = Executor::new(&ir, &resolved, &cfg, false).unwrap();
        let pool = exec.ctx.runtime_env().memory_pool.clone();
        let held = MemoryConsumer::new("abandoned query").register(&pool);
        held.try_grow(1000).unwrap();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            drop(held);
        });
        exec.wait_for_memory(0).await;
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn max_threads_of_the_environment_is_a_ceiling() {
        let cfg = EngineConfig { target_partitions: 8, ..Default::default() };
        let with = |v: &str| {
            let mut r = ResolvedParams::default();
            r.env.insert("max_threads".to_string(), v.to_string());
            max_threads(&cfg, &r)
        };
        assert_eq!(max_threads(&cfg, &ResolvedParams::default()).unwrap(), 8);
        assert_eq!(with("4").unwrap(), 4);
        assert_eq!(with("16").unwrap(), 8);
        for bad in ["0", "-1", "four", "2.5"] {
            assert!(with(bad).unwrap_err().to_string().contains(bad));
        }
    }

    #[tokio::test]
    async fn plain_expressions_run_on_all_threads_and_keep_their_order() {
        for budget in [0, 1 << 30] {
            let mut w = StageStore::new(budget).unwrap().writer();
            for i in 0..50 {
                let ids = Int64Array::from_iter_values(i * 100..(i + 1) * 100);
                w.push(RecordBatch::try_from_iter([("id", Arc::new(ids) as _)]).unwrap()).unwrap();
            }
            let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
            ctx.register_table("t", w.finish().unwrap().table_by_batch(4).unwrap()).unwrap();
            let plan = |sql: &'static str| {
                let ctx = ctx.clone();
                async move { ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap() }
            };
            let simple = plan("SELECT id * 2 AS x, CASE WHEN id > 5 THEN 'a' END AS y FROM t").await;
            assert!(works_row_by_row(simple.as_ref()));
            assert!(!works_row_by_row(plan("SELECT row_number() OVER (ORDER BY id) AS x FROM t").await.as_ref()));
            assert!(!works_row_by_row(plan("SELECT id - (SELECT min(id) FROM t) AS x FROM t").await.as_ref()));

            // The first streams are the slowest here, so an unordered merge would show.
            let work = |b: RecordBatch| {
                let x = b.column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().values().to_vec();
                std::thread::sleep(std::time::Duration::from_micros(if (x[0] / 200) % 4 == 0 { 3000 } else { 10 }));
                Ok(x)
            };
            let streams = execute_stream_partitioned(simple, ctx.task_ctx()).unwrap();
            let mut got = Vec::new();
            let rows = in_turn(streams, work, |x| {
                got.extend(x);
                Ok(())
            }, || async {});
            assert_eq!(rows.await.unwrap(), 5000);
            assert_eq!(got, (0..5000).map(|i| i * 2).collect::<Vec<_>>());
        }
    }
}
