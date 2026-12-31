//! One `SELECT` over result files and datasets, for the command line and the dataset page.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use datafusion::arrow::array::{new_null_array, ArrayRef, BooleanArray, Date32Array, RecordBatch, StringArray};
use datafusion::arrow::csv::WriterBuilder;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider, Session, TableProvider};
use datafusion::common::{DFSchema, DataFusionError, ScalarValue, TableReference};
use datafusion::execution::context::{SQLOptions, SessionState};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::{Expr, ScalarUDF, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
use datafusion::prelude::{cast, ident, lit, CsvReadOptions, DataFrame, ParquetReadOptions, SessionConfig, SessionContext};
use futures::StreamExt;
use ir::dataset::{dataset_nodes, known_pii, LATEST};
use ir::ProjectDefaults;

use crate::convert::format_cell;
use crate::runner::parquet::{type_words, Footer};
use crate::runner::{dataset_days, marks_in, DatasetPlaces, Personal};
use crate::udf::{register_builtin_udfs, shape_udf};

/// The business date and the part of each row, taken from the name of its file.
const BIZ_DATE: &str = "_biz_date";
const PART: &str = "_part";

/// Where the datasets of a query are.
pub struct Datasets<'a> {
    pub root: &'a Path,
    pub defaults: &'a ProjectDefaults,
    pub env: &'a str,
    pub personal: Personal,
}

/// Where the datasets of an environment are, without a pipeline that names its settings.
pub fn dataset_places<'a>(root: &Path, defaults: &'a ProjectDefaults, env: &str) -> Result<DatasetPlaces<'a>> {
    let mut sets = Vec::new();
    if defaults.dataset.dirs().any(|d| d.contains("${env.")) {
        for f in fs::read_dir(root.join("params")).into_iter().flatten().flatten() {
            sets.extend(f.file_name().to_string_lossy().strip_suffix(".toml").map(String::from));
        }
        sets.retain(|s| ir::load_param_set(root, s, env).is_ok());
        sets.sort();
    }
    Ok(DatasetPlaces::new(defaults, &ir::resolve_params(root, &sets, &[], env, &HashMap::new(), None)?))
}

/// One dataset, for a list.
#[derive(Debug, serde::Serialize)]
pub struct Listed {
    pub name: String,
    /// Pipeline and node.
    pub writers: Vec<(String, String)>,
    pub readers: Vec<(String, String)>,
    /// Where its files are.
    pub folder: String,
    /// Other folders with the number of days that are only there, and so are not read.
    pub left_behind: Vec<(String, usize)>,
    /// Newest first; `latest` for a dataset without dates.
    pub days: Vec<String>,
    /// Of the newest day.
    pub parts: Vec<String>,
    pub columns: Vec<ListedColumn>,
    /// Why the columns are not known.
    pub problem: Option<String>,
}

#[derive(Debug, serde::Serialize)]
pub struct ListedColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub pii: bool,
}

/// The datasets that have files.
pub fn dataset_names(from: &Datasets<'_>) -> Result<BTreeSet<String>> {
    Ok(dataset_places(from.root, from.defaults, from.env)?.names()?.into_iter().collect())
}

/// All datasets that a pipeline names or that have files.
pub fn list_datasets(from: &Datasets<'_>) -> Result<Vec<Listed>> {
    let places = dataset_places(from.root, from.defaults, from.env)?;
    let nodes = dataset_nodes(from.defaults);
    let names: BTreeSet<String> = places.names()?.into_iter().chain(nodes.keys().cloned()).collect();
    let mut out = Vec::new();
    for name in names {
        let used = nodes.get(&name).cloned().unwrap_or_default();
        let folder = places.folder(&name)?;
        let days = dataset_days(&folder)?;
        let list = |all: &[ir::DatasetNode]| all.iter().map(|n| (n.pipeline.clone(), n.node.clone())).collect();
        let (mut columns, mut problem) = (Vec::new(), None);
        if !days.is_empty() {
            match DatasetTable::open(&days, known_pii(&name, &used.writers, from.defaults), Personal::Hidden, "") {
                Ok(t) => {
                    let column = |f: &Arc<Field>| ListedColumn { name: f.name().clone(), kind: type_words(f.data_type()), pii: t.masked.contains(f.name()) };
                    columns = t.schema.fields().iter().map(column).collect();
                }
                Err(e) => problem = Some(format!("{e:#}")),
            }
        }
        out.push(Listed {
            writers: list(&used.writers),
            readers: list(&used.readers),
            parts: days.last().iter().flat_map(|d| &d.files).filter_map(|(p, _)| p.clone()).collect(),
            days: days.iter().rev().map(|d| ir::dates::parse_day(&d.day).map_or(d.day.clone(), |x| x.to_string())).collect(),
            left_behind: places.left_behind(&name).into_iter().map(|(p, days)| (p.display().to_string(), days.len())).collect(),
            folder: folder.display().to_string(),
            name,
            columns,
            problem,
        });
    }
    Ok(out)
}

/// What a query may use up.
#[derive(Debug, Clone, Copy, Default)]
pub struct Limits {
    /// 0: every row.
    pub rows: usize,
    /// 0: as much as it asks for.
    pub memory_mb: usize,
}

/// The first rows of a query, for a page.
#[derive(Debug, serde::Serialize)]
pub struct Answer {
    /// Names and types.
    pub columns: Vec<(String, String)>,
    /// `null` for a missing value.
    pub rows: Vec<Vec<Option<String>>>,
    /// There are more rows than these.
    pub more: bool,
    pub notes: Vec<String>,
}

/// Run `sql` on `tables` (name and Parquet or CSV file, or a folder of Parquet files) and on datasets,
/// and write the rows to `out` as CSV. Every column of a CSV file is text, so an amount never becomes
/// floating point. Returns what the user should know.
pub async fn query_files(
    tables: &[(String, PathBuf)],
    datasets: Option<&Datasets<'_>>,
    sql: &str,
    params: &HashMap<String, String>,
    limits: Limits,
    out: impl Write,
) -> Result<Vec<String>> {
    let (rows, notes) = open(tables, datasets, sql, params, limits).await?;
    let rows = if limits.rows > 0 { rows.limit(0, Some(limits.rows))? } else { rows };
    let mut stream = rows.execute_stream().await?;
    let mut csv = WriterBuilder::new().with_header(true).build(out);
    csv.write(&RecordBatch::new_empty(stream.schema()))?;
    while let Some(batch) = stream.next().await {
        csv.write(&batch?)?;
    }
    Ok(notes)
}

/// The same, with the rows as text in memory.
pub async fn query_rows(datasets: &Datasets<'_>, sql: &str, limits: Limits) -> Result<Answer> {
    let (rows, notes) = open(&[], Some(datasets), sql, &HashMap::new(), limits).await?;
    let max = limits.rows.max(1);
    let mut stream = rows.limit(0, Some(max + 1))?.execute_stream().await?;
    let columns = stream.schema().fields().iter().map(|f| (f.name().clone(), type_words(f.data_type()))).collect();
    let mut out = Answer { columns, rows: Vec::new(), more: false, notes };
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        for r in 0..batch.num_rows() {
            if out.rows.len() == max {
                out.more = true;
                return Ok(out);
            }
            let cell = |c: &ArrayRef| (!c.is_null(r)).then(|| format_cell(c, r));
            out.rows.push(batch.columns().iter().map(cell).collect());
        }
    }
    Ok(out)
}

async fn open(
    tables: &[(String, PathBuf)],
    datasets: Option<&Datasets<'_>>,
    sql: &str,
    params: &HashMap<String, String>,
    limits: Limits,
) -> Result<(DataFrame, Vec<String>)> {
    let mut runtime = RuntimeEnvBuilder::new();
    if limits.memory_mb > 0 {
        runtime = runtime.with_memory_pool(Arc::new(FairSpillPool::new(limits.memory_mb << 20)));
    }
    let config = SessionConfig::new()
        .set_bool("datafusion.execution.parquet.schema_force_view_types", false)
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false);
    let ctx = crate::joins::context(config, Arc::new(runtime.build()?));
    register_builtin_udfs(&ctx);
    for (name, path) in tables {
        let shown = path.display();
        if !path.exists() {
            bail!("table '{name}': there is no file {shown}");
        }
        let text = path.to_str().with_context(|| format!("table '{name}': {shown} is not valid text"))?;
        let extension = path.extension().and_then(|e| e.to_str()).unwrap_or_default().to_ascii_lowercase();
        let done = match extension.as_str() {
            "csv" => ctx.register_csv(name.as_str(), text, CsvReadOptions::new().schema_infer_max_records(0)).await,
            _ if path.is_dir() || extension == "parquet" => {
                ctx.register_parquet(name.as_str(), text, ParquetReadOptions::default()).await
            }
            _ => bail!("table '{name}': {shown} must be a .parquet or .csv file, or a folder of .parquet files"),
        };
        done.with_context(|| format!("table '{name}': cannot read {shown}"))?;
    }
    let notes = match datasets {
        Some(d) => {
            crate::udf::tokens_for(&ctx, d.env);
            register_datasets(&ctx, d, sql)?
        }
        None => Vec::new(),
    };
    // Nothing but a SELECT: no files or tables may change.
    let only_read = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    let mut rows = ctx.sql_with_options(sql, only_read).await?;
    if !params.is_empty() {
        let values: HashMap<String, ScalarValue> =
            params.iter().map(|(k, v)| (k.clone(), ScalarValue::from(v.as_str()))).collect();
        rows = rows.with_param_values(values)?;
    }
    Ok((rows, notes))
}

/// Make the datasets that the query names known as `prefix.name`.
fn register_datasets(ctx: &SessionContext, from: &Datasets<'_>, sql: &str) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for name in tables_named(ctx, sql, from.personal)? {
        if name.dotted {
            names.push(name.text);
        } else if !ctx.table_exist(name.text.as_str())? {
            bail!("there is no table '{}'; a dataset is written as prefix.name, such as risk.customer", name.text);
        }
    }
    let (tables, notes) = open_datasets(from, &names, sql, &random_key()?)?;
    add_tables(ctx, tables)?;
    Ok(notes)
}

/// A key that nobody can work out, for the marks of covered values.
pub fn random_key() -> Result<String> {
    let mut key = [0u8; 16];
    getrandom::fill(&mut key).map_err(|e| anyhow::anyhow!("no random numbers: {e}"))?;
    Ok(hex::encode(key))
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Named {
    pub text: String,
    /// Written as `prefix.name`.
    pub dotted: bool,
}

/// The tables that a query reads. Refuses everything but one `SELECT`.
pub(crate) fn tables_named(ctx: &SessionContext, sql: &str, personal: Personal) -> Result<Vec<Named>> {
    let state = ctx.state();
    let dialect = state.config_options().sql_parser.dialect;
    let statement = state.sql_to_statement(sql, &dialect)?;
    // Its answer can hold the smallest and largest value of a column.
    let explains = matches!(&statement, Statement::Explain(_)) || matches!(&statement, Statement::Statement(s) if !matches!(**s, SqlStatement::Query(_)));
    let select = match &statement {
        Statement::Statement(s) => matches!(**s, SqlStatement::Query(_) | SqlStatement::Explain { .. }),
        Statement::Explain(_) => true,
        _ => false,
    };
    if !select {
        bail!("only a SELECT is allowed here; nothing was changed");
    }
    if explains && personal == Personal::Shape {
        bail!("EXPLAIN needs the right to see personal data");
    }
    let mut names = Vec::new();
    for t in state.resolve_table_references(&statement)? {
        match t {
            TableReference::Partial { schema, table } if &*schema != "information_schema" => names.push(Named { text: format!("{schema}.{table}"), dotted: true }),
            TableReference::Bare { table } => names.push(Named { text: table.to_string(), dotted: false }),
            _ => {}
        }
    }
    names.sort();
    names.dedup();
    Ok(names)
}

pub(crate) type Table = (String, Arc<dyn TableProvider>);

/// Tables with a name such as `risk.customer`.
pub(crate) fn add_tables(ctx: &SessionContext, tables: Vec<Table>) -> Result<()> {
    let mut schemas: BTreeMap<String, Arc<MemorySchemaProvider>> = BTreeMap::new();
    for (name, table) in tables {
        let (prefix, short) = name.split_once('.').with_context(|| format!("'{name}' has no prefix"))?;
        schemas.entry(prefix.to_string()).or_default().register_table(short.to_string(), table)?;
    }
    let state = ctx.state();
    let catalog = ctx.catalog(&state.config_options().catalog.default_catalog).context("no catalog")?;
    for (prefix, schema) in schemas {
        catalog.register_schema(&prefix, schema)?;
    }
    Ok(())
}

/// The datasets `names`, with what the user should know. Values that are covered carry a mark made with `key`.
pub(crate) fn open_datasets(from: &Datasets<'_>, names: &[String], sql: &str, key: &str) -> Result<(Vec<Table>, Vec<String>)> {
    if names.is_empty() {
        return Ok(Default::default());
    }
    let places = dataset_places(from.root, from.defaults, from.env)?;
    let writers = dataset_nodes(from.defaults);
    let mut tables: Vec<Table> = Vec::new();
    let mut notes = Vec::new();
    for name in names {
        // Only a real name may become a path.
        let real = ir::dataset::is_name(name);
        let days = if real { dataset_days(&places.folder(name)?)? } else { Vec::new() };
        let left_behind = if real { places.left_behind_note(name) } else { None };
        if let (true, Some(note)) = (days.is_empty(), &left_behind) {
            bail!("{note}");
        }
        notes.extend(left_behind);
        if days.is_empty() {
            let known = places.names()?;
            let known = if known.is_empty() { "none".to_string() } else { known.join(", ") };
            bail!("dataset '{name}' has no data in environment '{}'; those with data: {known}", from.env);
        }
        let known = writers.get(name).map_or_else(Vec::new, |n| known_pii(name, &n.writers, from.defaults));
        let table = DatasetTable::open(&days, known, from.personal, key)?;
        if !table.masked.is_empty() {
            notes.push(covered_note(name, table.masked.iter().map(String::as_str).collect(), from.personal, from.env));
        }
        if days.len() > 1 && !sql.to_ascii_lowercase().contains(BIZ_DATE) {
            notes.push(format!("{name}: all {} days were read; add WHERE {BIZ_DATE} = '2026-12-22' to read one", days.len()));
        }
        tables.push((name.clone(), Arc::new(table)));
    }
    Ok((tables, notes))
}

/// How the personal data in `columns` of a table is shown.
pub(crate) fn covered_note(name: &str, mut columns: Vec<&str>, personal: Personal, env: &str) -> String {
    columns.sort();
    let columns = columns.join(", ");
    match personal {
        Personal::Shape => format!("{name}: personal data is covered in {columns}; what follows ~ is the same for equal values in this query and does not belong to the value"),
        _ if env == "dev" && crate::udf::token_key_is_built_in() => {
            format!("{name}: personal data is replaced by tokens in {columns}; they are made with the built-in development key, so set {} before using real data", crate::udf::TOKEN_KEY)
        }
        _ => format!("{name}: personal data is replaced by tokens in {columns}"),
    }
}

struct DatasetFile {
    path: PathBuf,
    /// Days since 1970; `None` for a dataset without dates.
    day: Option<i32>,
    part: Option<String>,
}

/// All days of a dataset as one table. Only the files that the conditions on `_biz_date` and `_part`
/// leave are opened, and personal data is replaced before anything else sees it.
struct DatasetTable {
    files: Vec<DatasetFile>,
    schema: SchemaRef,
    masked: HashSet<String>,
    personal: Personal,
    hide: ScalarUDF,
}

impl std::fmt::Debug for DatasetTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "dataset of {} files", self.files.len())
    }
}

impl DatasetTable {
    /// The newest file tells the columns.
    fn open(days: &[crate::runner::DatasetDay], known_pii: Vec<String>, personal: Personal, key: &str) -> Result<Self> {
        let mut files = Vec::new();
        for d in days {
            let day = match d.day.as_str() {
                LATEST => None,
                text => {
                    let date = ir::dates::parse_day(text).with_context(|| format!("'{text}' is not a date"))?;
                    Some((date - chrono::NaiveDate::default()).num_days() as i32)
                }
            };
            files.extend(d.files.iter().map(|(part, path)| DatasetFile { path: path.clone(), day, part: part.clone() }));
        }
        let newest = Footer::read(&files.last().context("no files")?.path)?;
        let mut masked: HashSet<String> = known_pii.into_iter().collect();
        masked.extend(marks_in(&newest));
        masked.retain(|m| personal != Personal::Plain && newest.schema.field_with_name(m).is_ok());
        let mut fields: Vec<Field> = Vec::new();
        for f in newest.schema.fields().iter().filter(|f| ![BIZ_DATE, PART].contains(&f.name().as_str())) {
            let kind = match f.data_type() {
                _ if masked.contains(f.name()) => DataType::Utf8,
                // Other days may reach the year 9999, which nanoseconds do not.
                DataType::Timestamp(TimeUnit::Nanosecond, None) => DataType::Timestamp(TimeUnit::Microsecond, None),
                t => t.clone(),
            };
            fields.push(Field::new(f.name(), kind, true));
        }
        fields.push(Field::new(BIZ_DATE, DataType::Date32, true));
        fields.push(Field::new(PART, DataType::Utf8, true));
        Ok(Self { files, schema: Arc::new(Schema::new(fields)), masked, personal, hide: shape_udf(key) })
    }

    /// The files that can hold rows for these conditions.
    fn chosen(&self, state: &SessionState, filters: &[Expr]) -> datafusion::common::Result<Vec<&DatasetFile>> {
        let names = Arc::new(Schema::new(vec![Field::new(BIZ_DATE, DataType::Date32, true), Field::new(PART, DataType::Utf8, true)]));
        let days: Date32Array = self.files.iter().map(|f| f.day).collect();
        let parts: StringArray = self.files.iter().map(|f| f.part.as_deref()).collect();
        let batch = RecordBatch::try_new(names.clone(), vec![Arc::new(days), Arc::new(parts)])?;
        let mut keep = vec![true; self.files.len()];
        for f in filters.iter().filter(|f| f.column_refs().iter().all(|c| [BIZ_DATE, PART].contains(&c.name.as_str()))) {
            if f.is_volatile() {
                continue;
            }
            let plan = state.create_physical_expr(f.clone(), &DFSchema::try_from(names.clone())?)?;
            let result = plan.evaluate(&batch)?.into_array(batch.num_rows())?;
            let Some(result) = result.as_any().downcast_ref::<BooleanArray>() else { continue };
            for (k, r) in keep.iter_mut().zip(result) {
                *k &= r == Some(true);
            }
        }
        Ok(self.files.iter().zip(keep).filter_map(|(f, k)| k.then_some(f)).collect())
    }

    /// The rows of one file with the columns of the table.
    async fn rows(&self, ctx: &SessionContext, f: &DatasetFile) -> datafusion::common::Result<DataFrame> {
        let wrong = |e: anyhow::Error| DataFusionError::Execution(format!("{e:#}"));
        let footer = Footer::read(&f.path).map_err(wrong)?;
        let marks = marks_in(&footer);
        let path = f.path.to_str().ok_or_else(|| DataFusionError::Execution("non-UTF8 path".to_string()))?;
        let df = ctx.read_parquet(path, ParquetReadOptions::default()).await?;
        let mut out = Vec::new();
        for field in self.schema.fields() {
            let name = field.name().as_str();
            let nothing = || -> datafusion::common::Result<Expr> {
                Ok(lit(ScalarValue::try_from_array(&new_null_array(field.data_type(), 1), 0)?))
            };
            let value = if name == BIZ_DATE {
                lit(ScalarValue::Date32(f.day))
            } else if name == PART {
                lit(ScalarValue::Utf8(f.part.clone()))
            } else if footer.schema.field_with_name(name).is_err() {
                nothing()?
            } else if self.masked.contains(name) || self.personal != Personal::Plain && marks.iter().any(|m| m == name) {
                // Marked in this older file only: a token does not fit into a number.
                match field.data_type() {
                    DataType::Utf8 if self.personal == Personal::Shape => self.hide.call(vec![cast(ident(name), DataType::Utf8)]),
                    DataType::Utf8 => ctx.udf("tokenize_pii")?.call(vec![cast(ident(name), DataType::Utf8)]),
                    _ => nothing()?,
                }
            } else {
                cast(ident(name), field.data_type().clone())
            };
            out.push(value.alias(name));
        }
        df.select(out)
    }
}

#[async_trait]
impl TableProvider for DatasetTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let state = state.as_any().downcast_ref::<SessionState>().ok_or_else(|| DataFusionError::Internal("unexpected session".to_string()))?;
        let ctx = SessionContext::new_with_state(state.clone());
        let columns: Vec<Expr> = match projection {
            Some(p) => p.iter().map(|i| ident(self.schema.field(*i).name())).collect(),
            None => self.schema.fields().iter().map(|f| ident(f.name())).collect(),
        };
        let mut all: Option<DataFrame> = None;
        for f in self.chosen(state, filters)? {
            let mut rows = self.rows(&ctx, f).await?;
            for c in filters {
                rows = rows.filter(unqualified(c)?)?;
            }
            all = Some(match all {
                None => rows,
                Some(before) => before.union(rows)?,
            });
        }
        let rows = match all {
            Some(rows) => rows,
            None => {
                let empty = LogicalPlanBuilder::empty(false).build()?;
                let none = |f: &Arc<Field>| -> datafusion::common::Result<Expr> {
                    Ok(lit(ScalarValue::try_from(f.data_type())?).alias(f.name()))
                };
                DataFrame::new(state.clone(), empty).select(self.schema.fields().iter().map(none).collect::<datafusion::common::Result<Vec<_>>>()?)?
            }
        };
        rows.select(columns)?.limit(0, limit)?.create_physical_plan().await
    }
}

/// The condition without the name of the table in front of its columns.
fn unqualified(e: &Expr) -> datafusion::common::Result<Expr> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    let done = e.clone().transform(|e| {
        Ok(match e {
            Expr::Column(c) if c.relation.is_some() => Transformed::yes(ident(c.name)),
            e => Transformed::no(e),
        })
    })?;
    Ok(done.data)
}
