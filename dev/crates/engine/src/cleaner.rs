//! Cleaning by a format file: from the values as they are in the file to the columns it gives.
//!
//! For each batch the reader hands over: added columns are worked out (`from`), then `clean`, then
//! the conversion to `type`, then `check`. Nothing is kept between batches, so several threads can
//! work on one file.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, RecordBatchOptions, StringArray, UInt32Array};
use datafusion::arrow::compute::{cast, concat, filter_record_batch, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::Expr;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use ir::format::{replace_dotted_names, replace_last, ColumnOutput, ColumnSource, FormatFile, FormatFiles, FormatRecord, ReadColumn};
use ir::{ColumnSpec, FieldType};
use crate::regexp::TOO_SLOW;
use crate::tree_get;
use crate::codes::NOT_FOUND;
use operators::{parse_value, BatchStep, RowBuilder, Stepped};

/// `file.region` and the like as SQL literals.
pub(crate) type FileValues = HashMap<String, String>;

/// The steps for one version of a format and one file.
#[derive(Debug)]
pub(crate) struct Cleaner {
    /// One per kind of record; `None` for those that are not loaded.
    kinds: Vec<Option<Kind>>,
    headers: Headers,
    notes: Mutex<Vec<String>>,
}

/// What the header of a CSV file is compared with.
#[derive(Debug)]
struct Headers {
    path: String,
    needed: Vec<String>,
    skipped: Vec<String>,
    /// The other versions with what they need.
    others: Vec<(String, Vec<String>)>,
}

#[derive(Debug)]
struct Kind {
    /// Positions in the reader's batches of what expressions can see.
    seen: Vec<usize>,
    raw: SchemaRef,
    added: Vec<Step>,
    columns: Vec<Out>,
    converted: SchemaRef,
    checks: Vec<Step>,
    /// For each column of the output its position in `converted`, unless this version lacks it.
    from: Vec<Option<usize>>,
    out: SchemaRef,
}

#[derive(Debug)]
struct Step {
    /// The column it belongs to; empty for a check of the whole row.
    column: String,
    text: String,
    expr: Arc<dyn PhysicalExpr>,
}

#[derive(Debug)]
struct Out {
    /// Position in `raw`, with the added columns behind.
    at: usize,
    clean: Option<Arc<dyn PhysicalExpr>>,
    output: ColumnOutput,
}

/// Reasons why rows are refused, by row.
type Reasons = BTreeMap<usize, Vec<String>>;

impl Cleaner {
    pub fn new(ctx: &SessionContext, format: &FormatFiles, version: &FormatFile, file: &FileValues) -> Result<Self> {
        let mut kinds = Vec::new();
        for (i, r) in version.records.iter().enumerate() {
            let Some(out) = format.read.iter().find(|o| o.name == r.name && !r.columns.is_empty()) else {
                kinds.push(None);
                continue;
            };
            let whose = || if r.name.is_empty() { version.path.clone() } else { format!("{}, Columns: `{}`", version.path, r.name) };
            let checks = version.check.iter().filter(|c| c.record == i);
            let checks: Vec<_> = checks.map(|c| (c.text.as_str(), c.sql.as_str())).collect();
            kinds.push(Some(Kind::new(ctx, r, &checks, &out.schema, file, &version.read_columns(i)).with_context(whose)?));
        }
        let owned = |names: Vec<&str>| names.into_iter().map(String::from).collect::<Vec<_>>();
        let (needed, skipped) = version.headers();
        let others = format.versions.iter().filter(|v| v.path != version.path);
        let headers = Headers {
            path: version.path.clone(),
            needed: owned(needed),
            skipped: owned(skipped),
            others: others.map(|v| (v.path.clone(), owned(v.headers().0))).collect(),
        };
        Ok(Self { kinds, headers, notes: Mutex::default() })
    }

    /// Things about the file that did not stop it but that someone should look at.
    pub fn notes(&self) -> Vec<String> {
        std::mem::take(&mut self.notes.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

impl BatchStep for Cleaner {
    fn apply(&self, kind: usize, batch: RecordBatch) -> Result<Stepped> {
        match self.kinds.get(kind) {
            Some(Some(k)) => k.apply(&batch),
            _ => bail!("a record without columns was read"),
        }
    }

    fn header(&self, file: &Path, names: &[String]) -> Result<()> {
        let has = |list: &[String], name: &str| list.iter().any(|n| n.eq_ignore_ascii_case(name));
        let h = &self.headers;
        let file = file.file_name().unwrap_or_default().to_string_lossy();
        let missing: Vec<_> = h.needed.iter().filter(|n| !has(names, n)).map(String::as_str).collect();
        let extra = names.iter().filter(|n| !n.is_empty() && !has(&h.needed, n) && !has(&h.skipped, n));
        let extra: Vec<_> = extra.map(String::as_str).collect();
        if !missing.is_empty() {
            let mut m = format!("MISSING_COLUMN: '{file}' has no column [{}], which '{}' describes", missing.join(", "), h.path);
            if !extra.is_empty() {
                m += &format!("; the file also has [{}]", extra.join(", "));
            }
            for (path, _) in h.others.iter().filter(|(_, needed)| needed.iter().all(|n| has(names, n))) {
                m += &format!("; the columns fit '{path}'");
            }
            bail!("{m}");
        }
        if !extra.is_empty() {
            let m = format!("'{file}' has columns that '{}' does not describe, and they are not loaded: {}", h.path, extra.join(", "));
            self.notes.lock().unwrap_or_else(|e| e.into_inner()).push(m);
        }
        Ok(())
    }
}

/// The columns after conversion, as `check` sees them. A value may be missing until the end.
fn converted_fields(r: &FormatRecord) -> Vec<Field> {
    let outputs = r.columns.iter().filter_map(|c| c.output.as_ref());
    outputs.map(|o| Field::new(&o.spec.name, data_type(&o.spec.field_type), true)).collect()
}

pub(crate) fn output_schema(columns: &[ColumnSpec]) -> SchemaRef {
    Arc::new(Schema::new(columns.iter().map(|c| Field::new(&c.name, data_type(&c.field_type), c.nullable)).collect::<Vec<_>>()))
}

pub(crate) fn data_type(t: &FieldType) -> DataType {
    use datafusion::arrow::datatypes::TimeUnit;
    match t {
        FieldType::String => DataType::Utf8,
        FieldType::Int64 => DataType::Int64,
        FieldType::Boolean => DataType::Boolean,
        FieldType::Date => DataType::Date32,
        FieldType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        FieldType::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale),
        FieldType::Double => DataType::Float64,
    }
}

/// `file.x` becomes its value, a column of the record itself its plain name, and one of another
/// record a name with a dot in it.
pub(crate) fn bind(sql: &str, record: &str, file: &FileValues) -> String {
    replace_dotted_names(sql, |prefix, name| match prefix {
        "file" => file.get(name).cloned(),
        // See `replace_last`.
        "last" => None,
        p if p == record => Some(name.to_string()),
        p => Some(format!("\"{p}.{name}\"")),
    })
}

/// Whether an expression looks at the whole file, as `count(*)` does.
pub(crate) fn has_aggregate(expr: &Expr) -> bool {
    let mut found = false;
    let _ = expr.apply(|e| {
        found |= matches!(e, Expr::AggregateFunction(_));
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    found
}

/// The checks of a version that need the whole file, for one kind of record.
pub(crate) fn parse_check(ctx: &SessionContext, r: &FormatRecord, sql: &str, file: &FileValues) -> Result<Expr> {
    let schema = DFSchema::try_from(Schema::new(converted_fields(r)))?;
    // The totals of the load before have the types of those of this one.
    let sql = &replace_last(sql, str::to_string).map_err(anyhow::Error::msg)?;
    Ok(ctx.parse_sql_expr(&bind(sql, &r.name, file), &schema)?)
}

fn compile(ctx: &SessionContext, sql: &str, schema: &Schema) -> Result<(Arc<dyn PhysicalExpr>, DataType)> {
    let df = DFSchema::try_from(schema.clone())?;
    let expr = ctx.parse_sql_expr(sql, &df)?;
    if has_aggregate(&expr) {
        bail!("'{sql}' looks at the whole file; write it into the 'check' setting at the top");
    }
    // fail() never gives a value at all.
    if expr.exists(|e| Ok(e.is_volatile_node() && !crate::stop::is_fail(e)))? {
        bail!("'{sql}' gives another value every time");
    }
    // Functions such as coalesce only exist in their simplified form.
    let context = SimplifyContext::builder().with_schema(Arc::new(df.clone())).with_config_options(ctx.state().config_options().clone()).with_current_time().build();
    let simplifier = ExprSimplifier::new(context);
    let expr = crate::moments::dates_and_times(expr, &df)?;
    let expr = simplifier.simplify(simplifier.coerce(expr, &df)?)?;
    let expr = ctx.create_physical_expr(expr, &df)?;
    let to = expr.data_type(schema)?;
    Ok((expr, to))
}

impl Kind {
    fn new(ctx: &SessionContext, r: &FormatRecord, checks: &[(&str, &str)], out: &[ColumnSpec], file: &FileValues, given: &[ReadColumn]) -> Result<Self> {
        let mut seen = Vec::new();
        let mut fields: Vec<Field> = Vec::new();
        for (i, c) in given.iter().enumerate() {
            for n in &c.seen_as {
                seen.push(i);
                fields.push(Field::new(n, data_type(&c.field_type), true));
            }
        }
        let raw = Arc::new(Schema::new(fields.clone()));
        let mut added = Vec::new();
        for c in &r.columns {
            let ColumnSource::Added(sql) = &c.source else { continue };
            let (expr, to) = compile(ctx, &bind(sql, &r.name, file), &raw).with_context(|| format!("column '{}', from", c.name))?;
            fields.push(Field::new(&c.name, to, true));
            added.push(Step { column: c.name.clone(), text: sql.clone(), expr });
        }
        let all = Schema::new(fields);
        let mut columns = Vec::new();
        for c in &r.columns {
            let Some(output) = &c.output else { continue };
            let at = all.index_of(&c.name).with_context(|| format!("column '{}' is not read", c.name))?;
            let mut from = all.field(at).data_type().clone();
            let clean = match &c.clean {
                None => None,
                Some(sql) => {
                    let (expr, to) = compile(ctx, &bind(sql, &r.name, file), &all).with_context(|| format!("column '{}', clean", c.name))?;
                    from = to;
                    Some(expr)
                }
            };
            if from.is_floating() && c.output.as_ref().is_some_and(|o| o.spec.field_type != FieldType::Double) {
                bail!(
                    "column '{}' becomes a floating-point number, which cannot hold amounts exactly; write numbers with decimals as cast('0.01' as decimal(5, 2))",
                    c.name
                );
            }
            columns.push(Out { at, clean, output: output.clone() });
        }
        let mut fields = converted_fields(r);
        fields.extend(raw.fields().iter().filter(|f| f.name().contains('.')).map(|f| f.as_ref().clone()));
        let converted = Arc::new(Schema::new(fields));
        let mut steps = Vec::new();
        let own = r.columns.iter().filter_map(|c| c.check.as_ref().map(|t| (c.name.as_str(), c.check_text.as_str(), t.as_str())));
        let whole = checks.iter().map(|(text, sql)| ("", *text, *sql));
        for (column, text, sql) in own.chain(whole) {
            let place = || if column.is_empty() { format!("check \"{text}\"") } else { format!("column '{column}', check") };
            if column.is_empty() && has_aggregate(&parse_check(ctx, r, sql, file).with_context(place)?) {
                continue;
            }
            let (expr, to) = compile(ctx, &bind(sql, &r.name, file), &converted).with_context(place)?;
            if to != DataType::Boolean {
                return Err(anyhow::anyhow!("it must be a condition, such as {} > 0", if column.is_empty() { "amount" } else { column })).with_context(place);
            }
            steps.push(Step { column: column.to_string(), text: text.to_string(), expr });
        }
        let from = out.iter().map(|o| converted.fields().iter().position(|f| f.name().eq_ignore_ascii_case(&o.name))).collect();
        Ok(Self { seen, raw, added, columns, converted, checks: steps, from, out: output_schema(out) })
    }

    fn apply(&self, batch: &RecordBatch) -> Result<Stepped> {
        let rows = batch.num_rows();
        let mut bad = Reasons::new();
        let table = |schema: &SchemaRef, columns: Vec<ArrayRef>| {
            RecordBatch::try_new_with_options(schema.clone(), columns, &RecordBatchOptions::new().with_row_count(Some(rows)))
        };
        let mut raw: Vec<ArrayRef> = self.seen.iter().map(|i| batch.column(*i).clone()).collect();
        if !self.added.is_empty() {
            let b = table(&self.raw, raw.clone())?;
            for s in &self.added {
                raw.push(evaluate(&s.expr, &b, &mut bad, &s.column, || format!("FROM_FAILED:{}", s.column))?);
            }
        }
        let mut done = Vec::with_capacity(self.converted.fields().len());
        // What `clean` sees; its schema only matters for the positions of the columns.
        let fields: Vec<Field> = raw.iter().enumerate().map(|(i, a)| Field::new(format!("c{i}"), a.data_type().clone(), true)).collect();
        let all = table(&Arc::new(Schema::new(fields)), raw.clone())?;
        for c in &self.columns {
            let name = &c.output.spec.name;
            let value = match &c.clean {
                Some(e) => evaluate(e, &all, &mut bad, name, || format!("CLEAN_FAILED:{name}"))?,
                None => raw[c.at].clone(),
            };
            done.push(convert(&value, &c.output, &mut bad)?);
        }
        for (i, f) in self.raw.fields().iter().enumerate() {
            if f.name().contains('.') {
                done.push(raw[i].clone());
            }
        }
        let converted = table(&self.converted, done)?;
        run_checks(&self.checks, &converted, &mut bad)?;
        let good = match bad.is_empty() {
            true => converted,
            false => filter_record_batch(&converted, &(0..rows).map(|i| Some(!bad.contains_key(&i))).collect::<BooleanArray>())?,
        };
        let columns = self.from.iter().zip(self.out.fields()).map(|(from, f)| match from {
            Some(i) if good.column(*i).data_type() == f.data_type() => Ok(good.column(*i).clone()),
            Some(i) => cast(good.column(*i), f.data_type()),
            None => Ok(datafusion::arrow::array::new_null_array(f.data_type(), good.num_rows())),
        });
        let options = RecordBatchOptions::new().with_row_count(Some(good.num_rows()));
        let valid = RecordBatch::try_new_with_options(self.out.clone(), columns.collect::<Result<_, _>>()?, &options)?;
        Ok(Stepped { valid, bad: bad.into_iter().map(|(i, why)| (i, why.join("; "))).collect() })
    }
}

/// The rules for a source whose columns have their types already: `clean`, back to the type of the
/// column, then `check`.
#[derive(Debug)]
pub(crate) struct RuleStep {
    /// The columns under the names that expressions use, before and after cleaning.
    seen: Schema,
    /// Position, expression, and how its result becomes a value of the column.
    clean: Vec<(usize, Arc<dyn PhysicalExpr>, Back)>,
    checks: Vec<Step>,
    conditions: Vec<String>,
    output: SchemaRef,
}

#[derive(Debug)]
enum Back {
    Same,
    /// A number for a column of floating-point numbers.
    Float,
    To(ColumnOutput),
}

impl RuleStep {
    /// `names` are those that expressions use for the columns of `given`; `clean` has a position and
    /// an expression.
    pub fn new(ctx: &SessionContext, given: &SchemaRef, names: &[String], clean: Vec<(usize, String)>) -> Result<Self> {
        let fields = given.fields().iter().zip(names).map(|(f, n)| Field::new(n, f.data_type().clone(), true));
        let seen = Schema::new(fields.collect::<Vec<_>>());
        let mut out: Vec<Field> = given.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut steps = Vec::new();
        for (at, sql) in clean {
            let name = &names[at];
            let (expr, from) = compile(ctx, &sql, &seen).with_context(|| format!("column '{name}', clean"))?;
            let own = given.field(at).data_type();
            let zoned = |t: &DataType| matches!(t, DataType::Timestamp(_, Some(_)));
            let back = match crate::runner::field_type_of(own) {
                _ if from == *own && !matches!(own, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => Back::Same,
                _ if own.is_floating() && (from.is_numeric() || from == DataType::Null) => Back::Float,
                own if from.is_floating() && own != Some(FieldType::Double) => bail!(
                    "column '{name}' becomes a floating-point number, which cannot hold amounts exactly; write numbers with decimals as cast('0.01' as decimal(5, 2))"
                ),
                Some(field_type) if !zoned(own) => {
                    Back::To(ColumnOutput { spec: ColumnSpec { name: name.clone(), field_type, nullable: true, pii: false }, pattern: None, keep_text: false })
                }
                _ => bail!("column '{name}', clean: it gives {from}, but the column is {own}"),
            };
            out[at] = out[at].clone().with_nullable(true);
            steps.push((at, expr, back));
        }
        let output = Arc::new(Schema::new_with_metadata(out, given.metadata().clone()));
        Ok(Self { seen, clean: steps, checks: Vec::new(), conditions: Vec::new(), output })
    }

    /// Add conditions about single rows: the column they belong to, as written, and as SQL.
    pub fn check(&mut self, ctx: &SessionContext, checks: Vec<(String, String, String)>) -> Result<()> {
        for (column, text, sql) in checks {
            let place = || if column.is_empty() { format!("check \"{text}\"") } else { format!("column '{column}', check") };
            let (expr, to) = compile(ctx, &sql, &self.seen).with_context(place)?;
            if to != DataType::Boolean {
                return Err(anyhow::anyhow!("it must be a condition, such as {} > 0", if column.is_empty() { "amount" } else { &column })).with_context(place);
            }
            self.checks.push(Step { column, text, expr });
            self.conditions.push(sql);
        }
        Ok(())
    }

    pub fn seen(&self) -> &Schema {
        &self.seen
    }

    pub fn output(&self) -> &SchemaRef {
        &self.output
    }

    pub fn cleans(&self) -> bool {
        !self.clean.is_empty()
    }

    pub fn has_work(&self) -> bool {
        self.cleans() || !self.checks.is_empty()
    }

    pub fn conditions(&self) -> impl Iterator<Item = &str> {
        self.conditions.iter().map(String::as_str)
    }

    pub fn apply(&self, batch: &RecordBatch) -> Result<Stepped> {
        let rows = batch.num_rows();
        let mut bad = Reasons::new();
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let given = RecordBatch::try_new_with_options(Arc::new(self.seen.clone()), batch.columns().to_vec(), &options)?;
        let mut columns = batch.columns().to_vec();
        for (at, expr, back) in &self.clean {
            let name = self.seen.field(*at).name();
            let value = evaluate(expr, &given, &mut bad, name, || format!("CLEAN_FAILED:{name}"))?;
            let own = batch.column(*at).data_type();
            let value = match back {
                Back::Same => value,
                Back::Float => cast(&value, own)?,
                Back::To(to) => {
                    let exact = convert(&value, to, &mut bad)?;
                    let own = cast(&exact, own)?;
                    // Such as a number that is too large for a smaller kind of integer.
                    for i in (0..rows).filter(|i| own.is_null(*i) && exact.is_valid(*i)) {
                        bad.entry(i).or_default().push(format!("CLEAN_FAILED:{name}"));
                    }
                    own
                }
            };
            columns[*at] = value;
        }
        let cleaned = RecordBatch::try_new_with_options(given.schema(), columns.clone(), &options)?;
        run_checks(&self.checks, &cleaned, &mut bad)?;
        let all = RecordBatch::try_new_with_options(self.output.clone(), columns, &options)?;
        let valid = match bad.is_empty() {
            true => all,
            false => filter_record_batch(&all, &(0..rows).map(|i| Some(!bad.contains_key(&i))).collect::<BooleanArray>())?,
        };
        Ok(Stepped { valid, bad: bad.into_iter().map(|(i, why)| (i, why.join("; "))).collect() })
    }
}

fn run_checks(checks: &[Step], rows: &RecordBatch, bad: &mut Reasons) -> Result<()> {
    for s in checks {
        let reason = || if s.column.is_empty() { format!("CHECK: {}", s.text) } else { format!("CHECK:{}: {}", s.column, s.text) };
        let ok = evaluate(&s.expr, rows, bad, &s.column, reason)?;
        let ok = ok.as_boolean();
        // As in SQL, a condition on a missing value is not broken.
        for i in (0..rows.num_rows()).filter(|i| ok.is_valid(*i) && !ok.value(*i)) {
            bad.entry(i).or_default().push(reason());
        }
    }
    Ok(())
}

/// `rows = "items"`: the rows of one kind of record with a row for each item of the list, and the
/// other columns repeated.
pub(crate) fn expand(format: &FormatFiles, output: usize, batch: RecordBatch) -> Result<RecordBatch> {
    let Some(rows) = format.rows.as_ref().filter(|r| r.output == output) else { return Ok(batch) };
    let lists = batch.column(rows.column).as_string::<i32>();
    let mut items = RowBuilder::new(&rows.items, None);
    let mut whose = Vec::new();
    for i in (0..batch.num_rows()).filter(|i| lists.is_valid(*i)) {
        let list: Vec<serde_json::Map<String, serde_json::Value>> = serde_json::from_str(lists.value(i))?;
        for item in &list {
            let cells = rows.items.iter().map(|c| {
                let text = match item.get(&c.name) {
                    None | Some(serde_json::Value::Null) => None,
                    Some(serde_json::Value::String(t)) => Some(t.clone()),
                    Some(v) => Some(v.to_string()),
                };
                parse_value(text.as_deref(), c, None).map_err(|m| anyhow::anyhow!("an item of '{}': {m}", batch.schema().field(rows.column).name()))
            });
            items.push(cells.collect::<Result<Vec<_>>>()?, 0);
            whose.push(i as u32);
        }
    }
    let whose = UInt32Array::from(whose);
    let mut columns = batch.columns().iter().map(|c| take(c, &whose, None)).collect::<Result<Vec<_>, _>>()?;
    let own = items.take_batch()?;
    columns.splice(rows.column..=rows.column, own.columns()[..rows.items.len()].iter().cloned());
    Ok(RecordBatch::try_new(output_schema(&format.outputs[output].schema), columns)?)
}

/// One value that an expression cannot take fails the whole batch; then row by row shows which.
fn evaluate(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch, bad: &mut Reasons, column: &str, reason: impl Fn() -> String) -> Result<ArrayRef> {
    let rows = batch.num_rows();
    if let Ok(a) = expr.evaluate(batch).and_then(|v| v.into_array(rows)) {
        return Ok(a);
    }
    let missing = ScalarValue::try_from(expr.data_type(&batch.schema())?)?.to_array()?;
    let mut parts: Vec<ArrayRef> = vec![missing.slice(0, 0)];
    for i in 0..rows {
        match expr.evaluate(&batch.slice(i, 1)).and_then(|v| v.into_array(1)) {
            Ok(a) => parts.push(a),
            Err(e) => {
                let e = e.to_string();
                let code = e.split_once(NOT_FOUND).map(|(_, file)| format!("{NOT_FOUND}{}:{column}", file.lines().next().unwrap_or("")));
                // Nobody knows whether the value fits, so it must not look like one that does not.
                let slow = || e.contains(TOO_SLOW).then(|| format!("{TOO_SLOW}:{column}"));
                let tree = || tree_get::CODES.iter().find(|c| e.contains(**c)).map(|c| format!("{c}:{column}").trim_end_matches(':').to_string());
                let own = || crate::stop::message(&e).map(|m| format!("{}:{column}: {m}", crate::stop::STOPPED));
                bad.entry(i).or_default().push(code.or_else(slow).or_else(tree).or_else(own).unwrap_or_else(&reason));
                parts.push(missing.clone());
            }
        }
    }
    let parts: Vec<&dyn Array> = parts.iter().map(|a| a.as_ref()).collect();
    Ok(concat(&parts)?)
}

/// Convert to the type of the column. What cannot be converted exactly is a bad row.
fn convert(value: &ArrayRef, to: &ColumnOutput, bad: &mut Reasons) -> Result<ArrayRef> {
    let spec = &to.spec;
    let wanted = data_type(&spec.field_type);
    let known = |bad: &Reasons, i: usize| bad.get(&i).is_some_and(|r| r.iter().any(|r| r.ends_with(&format!(":{}", spec.name))));
    let out: ArrayRef = if *value.data_type() == wanted && wanted != DataType::Utf8 {
        value.clone()
    } else if wanted == DataType::Float64 && value.data_type().is_floating() {
        cast(value, &wanted)?
    } else {
        let number = value.data_type().is_numeric();
        let text = match value.data_type() {
            DataType::Utf8 => value.clone(),
            _ => cast(value, &DataType::Utf8)?,
        };
        let text = text.as_string::<i32>();
        let blank = |t: &str| if to.keep_text && wanted == DataType::Utf8 { t.is_empty() } else { t.trim().is_empty() };
        let filled = |i: usize| (text.is_valid(i) && !blank(text.value(i))).then(|| text.value(i));
        if wanted == DataType::Utf8 {
            match (0..text.len()).any(|i| text.is_valid(i) && filled(i).is_none()) {
                true => Arc::new((0..text.len()).map(filled).collect::<StringArray>()),
                false => Arc::new(text.clone()),
            }
        } else {
            let plain = [ColumnSpec { nullable: true, ..spec.clone() }];
            let mut b = RowBuilder::new(&plain, None);
            let width = to.pattern.as_ref().and_then(|p| p.width());
            for i in 0..text.len() {
                let mut held = String::new();
                let raw = filled(i).and_then(|t| match (number, width) {
                    // A date kept as a number has lost its leading zeros, and zero is no date.
                    (true, Some(w)) => {
                        held = format!("{t:0>w$}");
                        (!t.bytes().all(|b| b"0.".contains(&b))).then_some(held.as_str())
                    }
                    (true, None) if t.contains('.') => Some(t.trim_end_matches('0').trim_end_matches('.')),
                    _ => Some(t),
                });
                let cell = match raw.map(|t| parse_value(Some(t), &plain[0], to.pattern.as_ref())) {
                    Some(Ok(c)) => c,
                    Some(Err(why)) => {
                        bad.entry(i).or_default().push(why);
                        nothing(&plain[0])
                    }
                    None => nothing(&plain[0]),
                };
                // An array, not a Vec: this runs for every cell, and a Vec would ask for memory each time.
                b.push([cell], 0);
            }
            b.take_batch()?.column(0).clone()
        }
    };
    if !spec.nullable {
        for i in (0..out.len()).filter(|i| out.is_null(*i)) {
            if !known(bad, i) {
                bad.entry(i).or_default().push(format!("NULL_NOT_ALLOWED:{}", spec.name));
            }
        }
    }
    Ok(out)
}

fn nothing(spec: &ColumnSpec) -> operators::ParsedCell {
    parse_value(None, spec, None).expect("the column may be empty")
}
