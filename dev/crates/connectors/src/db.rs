//! What every database has in common: the settings of a write, reading rows into batches, and the
//! check that a value fits its column unchanged. [`Database`] picks the right server's code.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{
    AsArray,
    Array, ArrayRef, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder, Int64Builder, RecordBatch,
    StringBuilder, TimestampMicrosecondBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use ir::{ColumnSpec, Connection, DbKind, FieldType, ParamValue, ResolvedParams};
use regex::Regex;

use crate::rules::{ColumnRule, Limit, TableRules};
use crate::{db2, mssql, mysql, oracle, postgres};

pub(crate) const BATCH_ROWS: usize = 8192;

/// A statement with positional parameters, sent as text and cast by the server.
#[derive(Debug, Clone)]
pub struct BoundSql {
    pub sql: String,
    pub values: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    Insert,
    /// Empty the table first.
    Truncate,
    /// Insert new keys, update existing ones.
    Merge,
    /// Change the rows with the given keys and add none.
    Update,
    /// Delete the rows with the given keys; the input has only the key columns.
    Delete,
}

impl WriteMode {
    /// Are rows of the table found by their key?
    pub fn by_key(self) -> bool {
        matches!(self, Self::Merge | Self::Update | Self::Delete)
    }

    /// Are rows of the table changed? Then each key must mean one row.
    pub(crate) fn changes_rows(self) -> bool {
        matches!(self, Self::Merge | Self::Update)
    }

    /// The setting that asks for it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Truncate => "truncate",
            Self::Merge => "merge",
            Self::Update => "update",
            Self::Delete => "delete_when",
        }
    }
}

#[derive(Debug, Clone)]
pub struct TableWrite {
    pub table: String,
    pub mode: WriteMode,
    pub keys: Vec<String>,
}

impl TableWrite {
    /// Are rows changed by known keys? Without keys the table is only asked for its primary key.
    pub(crate) fn goes_by_key(&self) -> bool {
        self.mode.changes_rows() && !self.keys.is_empty()
    }
}

/// What a write did, for the run record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Written {
    /// Of the input; for [`WriteMode::Delete`] the rows that were in the table.
    pub rows: u64,
    pub method: String,
    /// With [`WriteMode::Update`]: rows of the input whose key the table does not have.
    pub missing: Option<Missing>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Missing {
    pub rows: u64,
    /// The key of one of them.
    pub example: String,
}

impl Missing {
    pub(crate) fn of(rows: u64, example: String) -> Option<Self> {
        (rows > 0).then_some(Self { rows, example })
    }
}

/// The first of `rows` rows that a statement finds no row for, when it found fewer than it was sent.
/// `found` runs it again for some of them, which changes nothing any more.
pub(crate) fn first_missing(rows: usize, mut found: impl FnMut(Range<usize>) -> Result<u64>) -> Result<usize> {
    let (mut from, mut to) = (0, rows);
    while to - from > 1 {
        let half = from + (to - from) / 2;
        if found(from..half)? < (half - from) as u64 { to = half } else { from = half }
    }
    Ok(from)
}

/// The key of a row, for a message.
pub(crate) fn key_of(b: &RecordBatch, keys: &[String], row: usize) -> Result<String> {
    let options = FormatOptions::default();
    let mut out = Vec::new();
    for c in keys.iter().filter_map(|k| b.column_by_name(k)) {
        out.push(ArrayFormatter::try_new(c.as_ref(), &options)?.value(row).to_string());
    }
    Ok(out.join(", "))
}

/// An open connection. Dropping it without [`Database::commit`] undoes what was written.
pub enum Database {
    Postgres(postgres::Client),
    MySql(Box<mysql::Session>),
    SqlServer(Box<mssql::Session>),
    Oracle(oracle::Session),
    Db2(db2::Session),
}

impl Database {
    /// Connect with the password from the environment. `timezone` decides how a timestamp with a
    /// time zone turns into a local one.
    pub async fn connect(c: &Connection, timezone: &str) -> Result<Self> {
        crate::choose_tls();
        Ok(match c.kind {
            DbKind::Postgres => Self::Postgres(postgres::connect(c, timezone).await?),
            DbKind::MySql => Self::MySql(Box::new(mysql::Session::connect(c, timezone).await?)),
            DbKind::SqlServer => Self::SqlServer(Box::new(mssql::Session::connect(c, timezone).await?)),
            DbKind::Oracle => Self::Oracle(oracle::Session::connect(c, timezone).await?),
            DbKind::Db2 => Self::Db2(db2::Session::connect(c).await?),
        })
    }

    /// The columns a query returns, without running it.
    pub async fn query_columns(&mut self, query: &BoundSql) -> Result<Vec<String>> {
        match self {
            Self::Postgres(c) => postgres::query_columns(c, query).await,
            Self::MySql(c) => c.query_columns(query).await,
            Self::SqlServer(c) => c.query_columns(query).await,
            Self::Oracle(c) => c.query_columns(query).await,
            Self::Db2(c) => c.query_columns(query).await,
        }
    }

    /// Columns that are read as text but are not equal to that text for the server.
    pub async fn text_in_name_only(&mut self, query: &BoundSql) -> Result<Vec<String>> {
        match self {
            Self::MySql(c) => c.json_columns(query).await,
            _ => Ok(Vec::new()),
        }
    }

    /// Run a query that may not change anything and hand its rows over in batches. The first batch
    /// is empty and carries the schema. `declared` columns must exist and have the declared type.
    /// `inside` says that a transaction is open, which then stays open.
    pub async fn read_query(
        &mut self,
        query: &BoundSql,
        declared: &[ColumnSpec],
        inside: bool,
        each: impl FnMut(RecordBatch) -> Result<()> + Send,
    ) -> Result<()> {
        match self {
            Self::Postgres(c) => postgres::read_query(c, query, declared, inside, each).await,
            Self::MySql(c) => c.read_query(query, declared, inside, each).await,
            Self::SqlServer(c) => c.read_query(query, declared, inside, each).await,
            Self::Oracle(c) => c.read_query(query, declared, inside, each).await,
            Self::Db2(c) => c.read_query(query, declared, inside, each).await,
        }
    }

    /// Check table, columns, types, keys and permissions without changing anything. Returns what the table
    /// allows in each column.
    pub async fn check_target(&mut self, w: &TableWrite, input: &Schema) -> Result<TableRules> {
        match self {
            Self::Postgres(c) => postgres::check_target(c, w, input).await,
            Self::MySql(c) => c.check_target(w, input).await,
            Self::SqlServer(c) => c.check_target(w, input).await,
            Self::Oracle(c) => c.check_target(w, input).await,
            Self::Db2(c) => c.check_target(w, input).await,
        }
    }

    pub async fn begin(&mut self) -> Result<()> {
        match self {
            Self::Postgres(_) => self.execute("BEGIN").await,
            // Some statements end the transaction; the next one then starts a new one by itself.
            Self::MySql(c) => c.begin().await,
            Self::SqlServer(_) => self.execute("BEGIN TRANSACTION").await,
            // The first statement starts one.
            Self::Oracle(_) | Self::Db2(_) => Ok(()),
        }
    }

    /// Run a statement without parameters.
    pub async fn execute(&mut self, sql: &str) -> Result<()> {
        match self {
            Self::Postgres(c) => postgres::batch(c, sql).await,
            Self::MySql(c) => c.run(sql).await,
            Self::SqlServer(c) => c.run(sql).await,
            Self::Oracle(c) => c.run(sql).await,
            Self::Db2(c) => c.run(sql).await,
        }
    }

    /// Run a statement of the user inside the open transaction.
    pub async fn run_sql(&mut self, sql: &BoundSql) -> Result<()> {
        match self {
            Self::Postgres(c) => postgres::run_bound(c, sql).await,
            Self::MySql(c) => c.run_bound(sql).await,
            Self::SqlServer(c) => c.run_bound(sql).await,
            Self::Oracle(c) => c.run_bound(sql).await,
            Self::Db2(c) => c.run_bound(sql).await,
        }
    }

    /// Write inside the open transaction; nothing is visible to others until [`Self::commit`].
    pub async fn write_table(
        &mut self,
        w: &TableWrite,
        schema: &Schema,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<Written> {
        match self {
            Self::Postgres(c) => postgres::write_table(c, w, schema, batches).await,
            Self::MySql(c) => c.write_table(w, schema, batches).await,
            Self::SqlServer(c) => c.write_table(w, schema, batches).await,
            Self::Oracle(c) => c.write_table(w, schema, batches).await,
            Self::Db2(c) => c.write_table(w, schema, batches).await,
        }
    }

    /// Find violations now rather than at commit, when the files are already out.
    pub async fn check_constraints(&mut self) -> Result<()> {
        match self {
            Self::Postgres(_) => self.execute("SET CONSTRAINTS ALL IMMEDIATE").await,
            Self::Oracle(_) => self.execute("SET CONSTRAINTS ALL IMMEDIATE").await,
            // These check every row as it is written.
            Self::MySql(_) | Self::SqlServer(_) | Self::Db2(_) => Ok(()),
        }
    }

    pub async fn commit(mut self) -> Result<()> {
        self.execute("COMMIT").await
    }
}

/// `SELECT * FROM table`.
pub fn select_all(kind: DbKind, table: &str) -> String {
    match kind {
        DbKind::Postgres => postgres::select_all(table),
        DbKind::MySql => mysql::select_all(table),
        DbKind::SqlServer => mssql::select_all(table),
        DbKind::Oracle | DbKind::Db2 => crate::upper::select_all(table),
    }
}

/// The name of a column as the statements of this server need it.
fn quoted(kind: DbKind, column: &str) -> String {
    match kind {
        DbKind::Postgres => postgres::quote(column),
        DbKind::MySql => mysql::quote(column),
        DbKind::SqlServer => mssql::quote(column),
        DbKind::Oracle | DbKind::Db2 => crate::upper::quote(column),
    }
}

/// The same for a column that was read before, by the name that it got in the pipeline.
pub fn quoted_shown(kind: DbKind, column: &str) -> String {
    match kind {
        DbKind::Oracle | DbKind::Db2 => crate::upper::quote_shown(column),
        _ => quoted(kind, column),
    }
}

/// Only the first rows of a query that starts with `SELECT *` and has no limit of its own, so that
/// the database can stop as well.
pub fn first_rows(kind: DbKind, select: &str, most: u64) -> String {
    // The line break ends a trailing `--` comment.
    match kind {
        DbKind::Postgres | DbKind::MySql => format!("{select}\nLIMIT {most}"),
        DbKind::SqlServer => select.replacen("SELECT *", &format!("SELECT TOP ({most}) *"), 1),
        DbKind::Oracle | DbKind::Db2 => format!("{select}\nFETCH FIRST {most} ROWS ONLY"),
    }
}

/// The statement that deletes the rows of `table` whose `columns` are `$k0`, `$k1` and so on.
pub fn delete_part(kind: DbKind, table: &str, columns: &[String], rules: Option<&TableRules>) -> String {
    let name = |c: &String| rules.and_then(|r| r.quoted(c)).cloned().unwrap_or_else(|| quoted(kind, c));
    let each: Vec<String> = columns.iter().enumerate().map(|(i, c)| format!("{} = $k{i}", name(c))).collect();
    let from = select_all(kind, table).replacen("SELECT *", "DELETE", 1);
    format!("{from} WHERE {}", each.join(" AND "))
}

/// The first words of each statement in `sql`, in capitals and without comments. The body of a
/// procedure is part of the statement that creates it.
fn statements(sql: &str) -> Vec<String> {
    static COMMENT: OnceLock<Regex> = OnceLock::new();
    let comment = COMMENT.get_or_init(|| Regex::new(r"(?s)/\*.*?\*/|--[^\n]*").expect("valid regex"));
    let plain = comment.replace_all(sql, " ").to_ascii_uppercase();
    let heads = plain.split(';').map(|s| s.split_whitespace().take(5).collect::<Vec<_>>().join(" "));
    let mut heads: Vec<String> = heads.filter(|h| !h.is_empty()).collect();
    if heads.first().is_some_and(|h| creates_procedure(h)) {
        heads.truncate(1);
    }
    heads
}

/// Whether a statement that starts with these words has statements inside, which run later.
pub(crate) fn creates_procedure(head: &str) -> bool {
    let body = ["PROCEDURE", "PROC", "FUNCTION", "TRIGGER", "PACKAGE", "BODY"];
    (head.starts_with("CREATE") || head.starts_with("ALTER")) && head.split(' ').any(|w| body.contains(&w))
}

/// Whether `sql` opens or ends a transaction itself. The run decides that, for all its statements.
pub fn controls_transaction(sql: &str) -> bool {
    let ends = |h: &String| {
        let first = h.split(' ').next().unwrap_or_default();
        ["COMMIT", "ROLLBACK"].contains(&first) || h.starts_with("BEGIN TRAN") || h.starts_with("START TRANSACTION")
    };
    statements(sql).iter().any(ends)
}

/// Whether the server makes everything before `sql`, and `sql` itself, permanent at once.
pub fn ends_transaction(kind: DbKind, sql: &str) -> bool {
    let ends = |h: &String| {
        let words: Vec<&str> = h.split(' ').collect();
        match kind {
            DbKind::Postgres | DbKind::SqlServer => false,
            DbKind::Oracle => {
                let at_once = [
                    "ALTER", "ANALYZE", "AUDIT", "COMMENT", "CREATE", "DROP", "FLASHBACK", "GRANT", "NOAUDIT", "PURGE",
                    "RENAME", "REVOKE", "TRUNCATE",
                ];
                let stays_open = |w: &&str| ["PRIVATE", "SESSION", "SYSTEM"].contains(w) || w.starts_with("ORA$PTT_");
                at_once.contains(&words[0]) && !words.iter().any(stays_open)
            }
            DbKind::Db2 => words[0] == "TRUNCATE",
            DbKind::MySql => {
                let at_once = [
                    "ALTER", "ANALYZE", "CREATE", "DROP", "FLUSH", "GRANT", "LOCK", "OPTIMIZE", "RENAME", "REPAIR",
                    "REVOKE", "TRUNCATE",
                ];
                at_once.contains(&words[0]) && !(words.contains(&"TEMPORARY") && words[0] != "ALTER")
            }
        }
    };
    // These packages commit by themselves.
    let commits = |package: &str| kind == DbKind::Oracle && sql.to_ascii_uppercase().contains(package);
    statements(sql).iter().any(ends) || commits("DBMS_STATS.") || commits("DBMS_MVIEW.")
}

/// A statement of the user, with its `$values` and the `${env.names}` of the run.
pub fn statement(kind: DbKind, sql: &str, resolved: &ResolvedParams) -> Result<BoundSql> {
    // The names come last, so that nothing in them is taken for a value.
    let bound = bind_named(kind, sql, &resolved.params)?;
    Ok(BoundSql { sql: ir::fill_names(&bound.sql, resolved, Some(kind))?, ..bound })
}

/// Replace `$name` with a parameter that has the declared type. Values never become SQL text.
pub fn bind_named(kind: DbKind, sql: &str, params: &HashMap<String, ParamValue>) -> Result<BoundSql> {
    let numbered = matches!(kind, DbKind::Postgres | DbKind::SqlServer);
    let mut names: Vec<String> = Vec::new();
    let mut values = Vec::new();
    let places = ir::sql_names::values(sql);
    for (_, name) in &places {
        let name = *name;
        let p = params.get(name).with_context(|| format!("SQL references unknown parameter '${name}'"))?;
        // Servers whose placeholders have no number need the value again each time.
        if !numbered || !names.iter().any(|n| n == name) {
            names.push(name.to_string());
            values.push(match (kind, &p.param_type) {
                (DbKind::MySql | DbKind::Oracle, FieldType::Boolean) => (p.value.trim().eq_ignore_ascii_case("true") as u8).to_string(),
                _ => p.value.trim().to_string(),
            });
        }
    }
    let at = |name: &str| names.iter().position(|n| n == name).unwrap_or_default() + 1;
    let mut out = String::with_capacity(sql.len());
    let mut last = 0;
    for (i, (place, name)) in places.iter().enumerate() {
        out.push_str(&sql[last..place.start]);
        let ty = &params[*name].param_type;
        out.push_str(&match kind {
            DbKind::Postgres => {
                // PostgreSQL has no type DOUBLE.
                let shown = if *ty == FieldType::Double { "DOUBLE PRECISION".to_string() } else { ty.to_sql_type() };
                format!("CAST(${}::text AS {shown})", at(name))
            }
            DbKind::SqlServer => mssql::placeholder(at(name), ty),
            DbKind::MySql => mysql::placeholder(ty),
            DbKind::Oracle => oracle::placeholder(i + 1, ty, &values[i]),
            DbKind::Db2 => db2::placeholder(ty, &values[i]),
        });
        last = place.end;
    }
    out.push_str(&sql[last..]);
    Ok(BoundSql { sql: out.trim().trim_end_matches(';').to_string(), values })
}

// --- Reading ------------------------------------------------------------------------------------

/// One value from a database, already in the form Arrow stores.
#[derive(Debug, PartialEq)]
pub(crate) enum Value<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(Cow<'a, str>),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01.
    Time(i64),
    /// Scaled to the column's scale.
    Decimal(i128),
}

enum Builder {
    Bool(BooleanBuilder),
    Int(Int64Builder),
    Float(Float64Builder),
    Text(StringBuilder),
    Date(Date32Builder),
    Time(TimestampMicrosecondBuilder),
    Decimal(Decimal128Builder),
}

/// Collects rows into batches.
pub(crate) struct Rows<'a> {
    pub schema: SchemaRef,
    required: Vec<bool>,
    builders: Vec<Builder>,
    count: usize,
    column: usize,
    each: &'a mut (dyn FnMut(RecordBatch) -> Result<()> + Send),
}

impl<'a> Rows<'a> {
    pub fn new(
        fields: Vec<Field>,
        declared: &[ColumnSpec],
        each: &'a mut (dyn FnMut(RecordBatch) -> Result<()> + Send),
    ) -> Result<Self> {
        check_columns(&fields, declared)?;
        let required = fields.iter().map(|f| declared.iter().any(|d| d.name == *f.name() && !d.nullable)).collect();
        let schema = Arc::new(Schema::new(fields));
        each(RecordBatch::new_empty(schema.clone()))?;
        let builders = schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                DataType::Boolean => Builder::Bool(BooleanBuilder::new()),
                DataType::Int64 => Builder::Int(Int64Builder::new()),
                DataType::Float64 => Builder::Float(Float64Builder::new()),
                DataType::Date32 => Builder::Date(Date32Builder::new()),
                DataType::Timestamp(_, _) => Builder::Time(TimestampMicrosecondBuilder::new()),
                t @ DataType::Decimal128(_, _) => Builder::Decimal(Decimal128Builder::new().with_data_type(t.clone())),
                _ => Builder::Text(StringBuilder::new()),
            })
            .collect();
        Ok(Self { schema, required, builders, count: 0, column: 0, each })
    }

    /// Add the next value of the current row; after the last column the row is complete.
    pub fn push(&mut self, v: Value) -> Result<()> {
        let i = self.column;
        let name = || self.schema.field(i).name();
        if self.required[i] && v == Value::Null {
            bail!("'{}' is declared not null, but the database returned NULL", name());
        }
        match (&mut self.builders[i], v) {
            (Builder::Bool(b), Value::Bool(v)) => b.append_value(v),
            (Builder::Bool(b), Value::Null) => b.append_null(),
            (Builder::Int(b), Value::Int(v)) => b.append_value(v),
            (Builder::Int(b), Value::Null) => b.append_null(),
            (Builder::Float(b), Value::Float(v)) => b.append_value(v),
            (Builder::Float(b), Value::Null) => b.append_null(),
            (Builder::Text(b), Value::Text(v)) => b.append_value(v),
            (Builder::Text(b), Value::Null) => b.append_null(),
            (Builder::Date(b), Value::Date(v)) => b.append_value(v),
            (Builder::Date(b), Value::Null) => b.append_null(),
            (Builder::Time(b), Value::Time(v)) => b.append_value(v),
            (Builder::Time(b), Value::Null) => b.append_null(),
            (Builder::Decimal(b), Value::Decimal(v)) => b.append_value(v),
            (Builder::Decimal(b), Value::Null) => b.append_null(),
            (_, v) => bail!("column '{}' is {}, but the database sent {v:?}", name(), self.schema.field(i).data_type()),
        }
        self.column += 1;
        if self.column == self.builders.len() {
            self.column = 0;
            self.count += 1;
            if self.count == BATCH_ROWS {
                self.flush()?;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        let columns = self
            .builders
            .iter_mut()
            .map(|b| -> ArrayRef {
                match b {
                    Builder::Bool(b) => Arc::new(b.finish()),
                    Builder::Int(b) => Arc::new(b.finish()),
                    Builder::Float(b) => Arc::new(b.finish()),
                    Builder::Text(b) => Arc::new(b.finish()),
                    Builder::Date(b) => Arc::new(b.finish()),
                    Builder::Time(b) => Arc::new(b.finish()),
                    Builder::Decimal(b) => Arc::new(b.finish()),
                }
            })
            .collect();
        self.count = 0;
        (self.each)(RecordBatch::try_new(self.schema.clone(), columns)?)
    }

    pub fn finish(mut self) -> Result<()> {
        if self.count > 0 {
            self.flush()?;
        }
        Ok(())
    }
}

/// Column names must differ, and what `[schema]` declares must be there.
pub(crate) fn check_columns(fields: &[Field], declared: &[ColumnSpec]) -> Result<()> {
    if fields.is_empty() {
        bail!("the query returns no columns");
    }
    for (i, f) in fields.iter().enumerate() {
        if fields[..i].iter().any(|o| o.name() == f.name()) {
            bail!("the query returns two columns called '{}'; name one of them with AS", f.name());
        }
    }
    if let Some(d) = declared.iter().find(|d| !fields.iter().any(|f| *f.name() == d.name)) {
        let have: Vec<&str> = fields.iter().map(|f| f.name().as_str()).collect();
        bail!("[schema] declares '{}', which the database does not return; it has: {}", d.name, have.join(", "));
    }
    Ok(())
}

/// The type to read a column as: its own, unless `[schema]` declares another that holds the same.
pub(crate) fn declared_type(name: &str, natural: DataType, spec: Option<&ColumnSpec>, may_be_bool: bool) -> Result<DataType> {
    let Some(spec) = spec else { return Ok(natural) };
    Ok(match (&spec.field_type, &natural) {
        (FieldType::String, _) => DataType::Utf8,
        (FieldType::Int64, DataType::Decimal128(_, 0) | DataType::Int64) => DataType::Int64,
        (FieldType::Decimal { precision, scale }, DataType::Decimal128(_, _) | DataType::Int64) => {
            DataType::Decimal128(*precision, *scale)
        }
        (FieldType::Boolean, _) if may_be_bool => DataType::Boolean,
        (FieldType::Double, DataType::Float64) | (FieldType::Date, DataType::Date32) | (FieldType::Timestamp, DataType::Timestamp(_, _)) => natural,
        (other, found) => bail!(
            "[schema] declares '{name}' as {}, but in the database it is {found}; convert it in the SQL",
            format!("{other:?}").to_ascii_lowercase()
        ),
    })
}

/// The number in `text`, scaled, without rounding.
pub(crate) fn exact(text: &str, precision: u8, scale: i8) -> Result<i128> {
    let (negative, t) = match text.strip_prefix('-') {
        Some(t) => (true, t),
        None => (false, text),
    };
    let (whole, part) = t.split_once('.').unwrap_or((t, ""));
    let (kept, rest) = part.split_at(part.len().min(scale.max(0) as usize));
    if rest.bytes().any(|b| b != b'0') {
        bail!("value has more than {scale} decimal places; cast the column in the SQL, for example to decimal(18, 6)");
    }
    let mut v = 0i128;
    let zeros = std::iter::repeat_n(b'0', scale.max(0) as usize - kept.len());
    for b in whole.bytes().chain(kept.bytes()).chain(zeros) {
        if !b.is_ascii_digit() {
            bail!("'{text}' is not an exact number");
        }
        v = v
            .checked_mul(10)
            .and_then(|v| v.checked_add((b - b'0') as i128))
            .filter(|v| *v < 10i128.pow(precision as u32))
            .with_context(|| format!("value does not fit decimal({precision}, {scale})"))?;
    }
    Ok(if negative { -v } else { v })
}

// --- Writing ------------------------------------------------------------------------------------

/// What a target column can hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Holds {
    Text,
    Int,
    Float,
    /// Exact numbers with this many decimals; `None` for any number of them.
    Decimal(Option<i32>),
    Date,
    Timestamp,
    Bool,
    /// Something the server has to check itself.
    Other,
}

/// Why values of an Arrow type cannot go into a column unchanged. The server itself refuses text
/// that is not a number, but it rounds amounts and cuts times to dates without a word.
pub(crate) fn cannot_store(from: &DataType, to: Holds, shown_type: &str) -> Option<String> {
    let no = |what: &str| Some(format!("{what} cannot go into {shown_type} unchanged; convert it first"));
    match (from, to) {
        (DataType::Null, _) | (_, Holds::Text) => None,
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, Holds::Other) => None,
        (DataType::Boolean, Holds::Bool) => None,
        (DataType::Date32 | DataType::Date64, Holds::Date | Holds::Timestamp) => None,
        (DataType::Timestamp(_, _), Holds::Timestamp) => None,
        (DataType::Decimal128(_, s), Holds::Decimal(Some(ts))) if *s as i32 > ts => {
            no(&format!("an amount with {s} decimal places"))
        }
        (DataType::Decimal128(_, _), Holds::Decimal(_)) | (DataType::Decimal128(_, 0), Holds::Int) => None,
        (DataType::Float32 | DataType::Float64, Holds::Float) => None,
        (t, Holds::Int | Holds::Decimal(_)) if t.is_integer() => None,
        (t, _) => no(&match t {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "text".to_string(),
            DataType::Timestamp(_, _) => "a timestamp".to_string(),
            DataType::Date32 | DataType::Date64 => "a date".to_string(),
            DataType::Boolean => "true/false".to_string(),
            DataType::Decimal128(p, s) => format!("decimal({p}, {s})"),
            t if t.is_integer() => "a whole number".to_string(),
            t if t.is_floating() => "a floating-point number".to_string(),
            t => t.to_string(),
        }),
    }
}

/// Servers round a time to what the column keeps, without a word. `kept` is the number of decimals
/// of a second per input column, `None` for all of them.
pub(crate) fn check_fractions(b: &RecordBatch, kept: &[Option<u32>]) -> Result<()> {
    for (i, digits) in kept.iter().enumerate() {
        let (Some(digits), DataType::Timestamp(_, _)) = (digits, b.column(i).data_type()) else { continue };
        let times = cast(b.column(i), &DataType::Timestamp(TimeUnit::Microsecond, None))?;
        let unit = 10i64.pow(6 - digits.min(&6));
        if times.as_primitive::<TimestampMicrosecondType>().iter().flatten().any(|t| t % unit != 0) {
            bail!(
                "'{}' holds fractions of a second that the table's column would round; make it TIMESTAMP(6) or cut them first",
                b.schema().field(i).name()
            );
        }
    }
    Ok(())
}

/// The same values in one of few types: text, 64-bit numbers, decimal, boolean or timestamp. For a
/// text column everything becomes text, written the way it is elsewhere.
pub(crate) fn simple(a: &ArrayRef, to: Holds) -> Result<ArrayRef> {
    let to = match a.data_type() {
        DataType::Null | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        _ if to == Holds::Text => DataType::Utf8,
        t if to == Holds::Float && t.is_numeric() => DataType::Float64,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::UInt64 => DataType::Decimal128(20, 0),
        t if t.is_integer() => DataType::Int64,
        t if t.is_floating() => DataType::Float64,
        _ => return Ok(a.clone()),
    };
    Ok(cast(a, &to)?)
}

/// A column of the table to write to.
pub(crate) struct TargetColumn {
    pub name: String,
    pub holds: Holds,
    pub shown_type: String,
    /// Must be given a value.
    pub required: bool,
    /// Refuses NULL when the input has it, whatever the default is.
    pub not_null: bool,
    pub limit: Limit,
    pub generated: bool,
}

/// Compare the input with the table. `same` says whether two names mean the same column.
pub(crate) fn compare_columns(
    w: &TableWrite,
    input: &Schema,
    columns: &[TargetColumn],
    same: fn(&str, &str) -> bool,
) -> Result<TableRules> {
    let mut rules = TableRules::default();
    let mut problems = Vec::new();
    for f in input.fields() {
        match columns.iter().find(|c| same(&c.name, f.name())) {
            None => problems.push(format!("the table has no column '{}'", f.name())),
            Some(c) if c.generated => problems.push(format!("'{}' is calculated by the database", c.name)),
            Some(c) => {
                // A column of single precision keeps 7 digits, which is too few for exact numbers.
                let single = matches!(c.limit, Limit::Float { max, .. } if max == f32::MAX as f64);
                let whole_digits = match f.data_type() {
                    _ if c.holds != Holds::Float || single => None,
                    DataType::Decimal128(_, s) => Some(15 - (*s as i32).clamp(0, 2)),
                    t => t.is_integer().then_some(15),
                };
                if let Some(why) = cannot_store(f.data_type(), c.holds, &c.shown_type).filter(|_| whole_digits.is_none()) {
                    problems.push(format!("'{}': {why}", c.name));
                }
                rules.columns.push(ColumnRule {
                    name: f.name().clone(),
                    shown_type: match whole_digits {
                        Some(_) => format!("the 15 digits of {}", c.shown_type),
                        None => c.shown_type.clone(),
                    },
                    not_null: c.not_null || (w.mode.by_key() && w.keys.contains(f.name())),
                    // A double keeps 15 digits: more would lose cents, or whole units.
                    limit: whole_digits.map_or_else(|| c.limit.clone(), |digits| Limit::Amount { digits, negative: true }),
                });
            }
        }
    }
    let given = |c: &TargetColumn| input.fields().iter().any(|f| same(&c.name, f.name()));
    for c in columns.iter().filter(|c| !matches!(w.mode, WriteMode::Delete | WriteMode::Update) && c.required && !given(c)) {
        problems.push(format!("'{}' must have a value, but the input has no such column", c.name));
    }
    for k in w.keys.iter().filter(|k| input.column_with_name(k).is_none()) {
        problems.push(format!("the input has no key column '{k}'"));
    }
    if w.mode == WriteMode::Update && input.fields().iter().all(|f| w.keys.contains(f.name())) {
        problems.push("the input has no column to change, only the keys".to_string());
    }
    if !problems.is_empty() {
        bail!("{}", problems.join("; "));
    }
    Ok(rules)
}

/// Column types for a suggested table: boolean, date, timestamp, integer, float, text.
pub(crate) struct TypeNames {
    pub boolean: &'static str,
    pub date: &'static str,
    pub timestamp: &'static str,
    pub decimal: &'static str,
    pub integer: &'static str,
    pub float: &'static str,
    pub text: &'static str,
    /// Text in a primary key, where the server wants a length.
    pub key_text: &'static str,
    /// What follows the closing bracket.
    pub options: &'static str,
}

/// A suggestion to show when the table does not exist.
pub(crate) fn create_table(w: &TableWrite, input: &Schema, types: &TypeNames, quote: fn(&str) -> String) -> String {
    let mut lines: Vec<String> = input
        .fields()
        .iter()
        .map(|f| {
            let key = w.keys.contains(f.name());
            let t = match f.data_type() {
                DataType::Boolean => types.boolean.to_string(),
                DataType::Date32 | DataType::Date64 => types.date.to_string(),
                DataType::Timestamp(_, _) => types.timestamp.to_string(),
                DataType::Decimal128(p, s) => format!("{}({p}, {s})", types.decimal),
                t if t.is_integer() => types.integer.to_string(),
                t if t.is_floating() => types.float.to_string(),
                _ if key => types.key_text.to_string(),
                _ => types.text.to_string(),
            };
            format!("  {} {t}{}", quote(f.name()), if key { " NOT NULL" } else { "" })
        })
        .collect();
    if !w.keys.is_empty() {
        let keys: Vec<String> = w.keys.iter().map(|k| quote(k)).collect();
        lines.push(format!("  PRIMARY KEY ({})", keys.join(", ")));
    }
    let table: Vec<String> = w.table.split('.').map(quote).collect();
    format!("CREATE TABLE {} (\n{}\n){};", table.join("."), lines.join(",\n"), types.options)
}

/// Append rows as tab-separated text with backslash escapes, which both PostgreSQL's COPY and
/// MySQL's LOAD DATA read. The server parses values into the column types.
pub(crate) fn tab_text(b: &RecordBatch, booleans: (&'static str, &'static str), buf: &mut String) -> Result<()> {
    let options = FormatOptions::default();
    let columns = b
        .columns()
        .iter()
        .map(|c| {
            let text = matches!(c.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
            Ok((ArrayFormatter::try_new(c.as_ref(), &options)?, text, c.as_boolean_opt()))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut cell = String::new();
    for r in 0..b.num_rows() {
        for (i, (c, is_text, is_bool)) in columns.iter().enumerate() {
            if i > 0 {
                buf.push('\t');
            }
            if b.column(i).is_null(r) || matches!(b.column(i).data_type(), DataType::Null) {
                buf.push_str("\\N");
            } else if let Some(v) = is_bool {
                buf.push_str(if v.value(r) { booleans.0 } else { booleans.1 });
            } else if *is_text {
                cell.clear();
                write!(cell, "{}", c.value(r))?;
                escape(&cell, buf);
            } else {
                write!(buf, "{}", c.value(r))?;
            }
        }
        buf.push('\n');
    }
    Ok(())
}

fn escape(s: &str, out: &mut String) {
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod first_rows_tests {
    use super::*;

    #[test]
    fn a_missing_row_is_found_by_halves() {
        for n in 1..40usize {
            for gone in 0..n {
                let mut asked = 0;
                let at = first_missing(n, |r| {
                    asked += 1;
                    Ok(r.filter(|i| *i != gone && (i * 7) % 11 != 3).count() as u64)
                });
                let first = (0..n).find(|i| *i == gone || (i * 7) % 11 == 3).unwrap();
                assert_eq!(at.unwrap(), first);
                assert!(asked <= 6);
            }
        }
    }

    #[test]
    fn each_database_is_told_how_many_rows() {
        let ask = |kind| first_rows(kind, &format!("{}\nWHERE a = 1 -- note", select_all(kind, "t")), 101);
        assert_eq!(ask(DbKind::Postgres), "SELECT * FROM \"t\"\nWHERE a = 1 -- note\nLIMIT 101");
        assert_eq!(ask(DbKind::MySql), "SELECT * FROM `t`\nWHERE a = 1 -- note\nLIMIT 101");
        assert_eq!(ask(DbKind::SqlServer), "SELECT TOP (101) * FROM [t]\nWHERE a = 1 -- note");
        for kind in [DbKind::Oracle, DbKind::Db2] {
            assert_eq!(ask(kind), "SELECT * FROM \"T\"\nWHERE a = 1 -- note\nFETCH FIRST 101 ROWS ONLY");
        }
    }
}
