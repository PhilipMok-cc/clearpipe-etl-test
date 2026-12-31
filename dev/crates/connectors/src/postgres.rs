//! Reading from and writing to PostgreSQL.
//!
//! Types are carried over exactly or the run stops: an amount is never rounded and a time of day is
//! never dropped on the way in or out.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder, Int64Builder,
    RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use futures::{pin_mut, SinkExt, StreamExt};
use ir::{ColumnSpec, Connection, FieldType};
use tokio_postgres::types::{FromSql, Kind, ToSql, Type};
pub use tokio_postgres::Client;
use tokio_postgres::{NoTls, Row};

use crate::rules::{EmptyKeys, Limit, TableRules, TextUnit, TimeRange};
use crate::db::{
    check_columns, compare_columns, create_table, tab_text, BoundSql, Holds, TableWrite, TargetColumn, TypeNames,
    Missing, WriteMode, Written, BATCH_ROWS,
};

const COPY_CHUNK_BYTES: usize = 1 << 20;
/// Days and microseconds between 1970-01-01 and PostgreSQL's epoch, 2000-01-01.
const EPOCH_DAYS: i32 = 10_957;
const EPOCH_MICROS: i64 = EPOCH_DAYS as i64 * 86_400_000_000;

fn refs(q: &BoundSql) -> Vec<&(dyn ToSql + Sync)> {
    q.values.iter().map(|v| v as &(dyn ToSql + Sync)).collect()
}

pub(crate) fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// `schema.table` with both parts quoted.
fn quote_table(name: &str) -> String {
    name.split('.').map(quote).collect::<Vec<_>>().join(".")
}

/// `SELECT * FROM table`.
pub fn select_all(table: &str) -> String {
    format!("SELECT * FROM {}", quote_table(table))
}

/// Server errors without their detail read just "db error".
fn explain(e: tokio_postgres::Error) -> anyhow::Error {
    match e.as_db_error() {
        Some(d) => {
            let mut m = format!("{} (SQLSTATE {})", d.message(), d.code().code());
            for extra in [d.detail(), d.hint(), d.where_()].into_iter().flatten() {
                let _ = write!(m, "; {extra}");
            }
            anyhow!(m)
        }
        None => anyhow::Error::new(e),
    }
}

/// Connect with the password from the environment. `timezone` decides how a timestamp with a time
/// zone turns into a local one.
pub async fn connect(c: &Connection, timezone: &str) -> Result<Client> {
    let at = format!("connection '{}' ({}:{}/{})", c.name, c.host, c.port, c.database);
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&c.host)
        .port(c.port)
        .dbname(&c.database)
        .user(&c.user)
        .application_name("clearpipe")
        // Without parallel or shared scans, an unchanged table is read in the same order every time.
        .options(format!(
            "-c timezone={timezone} -c synchronize_seqscans=off -c max_parallel_workers_per_gather=0"
        ))
        .connect_timeout(Duration::from_secs(15));
    let (password, missing) = crate::secrets::password(&c.password_env);
    if let Some(p) = &password {
        cfg.password(p);
    }
    let client = if c.tls {
        cfg.ssl_mode(tokio_postgres::config::SslMode::Require);
        let tls = tokio_postgres_rustls::MakeRustlsConnect::new(tls_config(c)?);
        let (client, conn) =
            cfg.connect(tls).await.map_err(explain).with_context(|| format!("{at}{missing}"))?;
        tokio::spawn(conn);
        client
    } else {
        cfg.ssl_mode(tokio_postgres::config::SslMode::Disable);
        let (client, conn) =
            cfg.connect(NoTls).await.map_err(explain).with_context(|| format!("{at}{missing}"))?;
        tokio::spawn(conn);
        client
    };
    Ok(client)
}

fn tls_config(c: &Connection) -> Result<rustls::ClientConfig> {
    use rustls::pki_types::{pem::PemObject, CertificateDer};
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    if let Some(path) = &c.ca_file {
        for cert in CertificateDer::pem_file_iter(path).with_context(|| format!("cannot read ca_file '{path}'"))? {
            roots.add(cert.with_context(|| format!("bad certificate in '{path}'"))?)?;
        }
    }
    // Deprecated only for lacking post-quantum key exchange; the alternative needs a C toolchain.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

// --- Reading ------------------------------------------------------------------------------------

/// Unconstrained `numeric` columns, such as the result of `sum()`, get this many decimal places.
const OPEN_NUMERIC_SCALE: i8 = 10;

/// The columns a query returns, without running it.
pub async fn query_columns(client: &Client, query: &BoundSql) -> Result<Vec<String>> {
    let plan = client.prepare(&query.sql).await.map_err(explain)?;
    Ok(plan.columns().iter().map(|c| c.name().to_string()).collect())
}

/// Run a query in a read-only transaction and hand its rows over in batches. The first batch is
/// empty and carries the schema. `declared` columns must exist and have the declared type.
pub async fn read_query(
    client: &mut Client,
    query: &BoundSql,
    declared: &[ColumnSpec],
    inside: bool,
    each: impl FnMut(RecordBatch) -> Result<()> + Send,
) -> Result<()> {
    if inside {
        return read_rows(client, query, declared, each).await;
    }
    let tx = client.build_transaction().read_only(true).start().await.map_err(explain)?;
    read_rows(tx.client(), query, declared, each).await
}

async fn read_rows(
    tx: &Client,
    query: &BoundSql,
    declared: &[ColumnSpec],
    mut each: impl FnMut(RecordBatch) -> Result<()> + Send,
) -> Result<()> {
    let plain = tx.prepare(&query.sql).await.map_err(explain).with_context(|| format!("in SQL:\n{}", query.sql))?;
    let mut fields = Vec::new();
    let mut items = Vec::new();
    for c in plain.columns() {
        let spec = declared.iter().find(|d| d.name == c.name());
        let (arrow, cast) = column_type(c.name(), c.type_(), c.type_modifier(), spec)?;
        fields.push(Field::new(c.name(), arrow, true));
        items.push(format!("{}{}", quote(c.name()), cast.map(|t| format!("::{t}")).unwrap_or_default()));
    }
    check_columns(&fields, declared)?;
    let schema = Arc::new(Schema::new(fields));
    // The line break ends a trailing `--` comment.
    let sql = format!("SELECT {} FROM ({}\n) q", items.join(", "), query.sql);
    let rows = tx.query_raw(&sql, query.values.iter()).await.map_err(explain)?;
    pin_mut!(rows);

    each(RecordBatch::new_empty(schema.clone()))?;
    let required: Vec<bool> = schema
        .fields()
        .iter()
        .map(|f| declared.iter().any(|d| d.name == *f.name() && !d.nullable))
        .collect();
    let mut columns: Vec<Builder> = schema.fields().iter().map(|f| Builder::new(f.data_type())).collect();
    let mut count = 0;
    while let Some(row) = rows.next().await {
        let row = row.map_err(explain)?;
        for (i, b) in columns.iter_mut().enumerate() {
            let filled = b.append(&row, i).with_context(|| format!("column '{}'", schema.field(i).name()))?;
            if required[i] && !filled {
                bail!("'{}' is declared not null, but the database returned NULL", schema.field(i).name());
            }
        }
        count += 1;
        if count == BATCH_ROWS {
            each(finish(&schema, &mut columns)?)?;
            count = 0;
        }
    }
    if count > 0 {
        each(finish(&schema, &mut columns)?)?;
    }
    Ok(())
}

fn finish(schema: &SchemaRef, columns: &mut [Builder]) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(schema.clone(), columns.iter_mut().map(Builder::finish).collect())?)
}

/// Arrow type of a column, and the type the server has to cast it to first, if any.
fn column_type(
    name: &str,
    t: &Type,
    typmod: i32,
    spec: Option<&ColumnSpec>,
) -> Result<(DataType, Option<&'static str>)> {
    let wrong = |want: &str| {
        format!("[schema] declares '{name}' as {want}, but in the database it is {t}; convert it in the SQL")
    };
    let is_int = [Type::INT2, Type::INT4, Type::INT8].contains(t);
    let is_time = [Type::TIMESTAMP, Type::TIMESTAMPTZ].contains(t);
    let local = (*t == Type::TIMESTAMPTZ).then_some("timestamp");
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    match spec.map(|s| &s.field_type) {
        None => {}
        // Any type has a text form.
        Some(FieldType::String) => return Ok((DataType::Utf8, Some("text"))),
        Some(FieldType::Int64) if is_int => return Ok((DataType::Int64, Some("int8"))),
        Some(FieldType::Decimal { precision, scale }) if *t == Type::NUMERIC || is_int => {
            return Ok((DataType::Decimal128(*precision, *scale), Some("numeric")));
        }
        Some(FieldType::Boolean) if *t == Type::BOOL => {}
        Some(FieldType::Date) if *t == Type::DATE => {}
        Some(FieldType::Double) if [Type::FLOAT4, Type::FLOAT8].contains(t) => {}
        Some(FieldType::Timestamp) if is_time => {}
        Some(other) => bail!(wrong(&format!("{other:?}").to_ascii_lowercase())),
    }
    Ok(match *t {
        Type::BOOL => (DataType::Boolean, None),
        Type::INT8 => (DataType::Int64, None),
        Type::INT2 | Type::INT4 => (DataType::Int64, Some("int8")),
        Type::FLOAT8 => (DataType::Float64, None),
        Type::FLOAT4 => (DataType::Float64, Some("float8")),
        Type::DATE => (DataType::Date32, None),
        Type::TIMESTAMP | Type::TIMESTAMPTZ => (timestamp, local),
        Type::NUMERIC => (numeric_type(typmod), None),
        Type::TEXT | Type::VARCHAR => (DataType::Utf8, None),
        // Includes char(n), whose padding the cast removes.
        _ => (DataType::Utf8, Some("text")),
    })
}

fn numeric_type(typmod: i32) -> DataType {
    match numeric_size(typmod) {
        Some((p, s)) if s >= 0 && s <= p && p <= 38 => DataType::Decimal128(p as u8, s as i8),
        Some((_, s)) if (0..=38).contains(&s) => DataType::Decimal128(38, s as i8),
        _ => DataType::Decimal128(38, OPEN_NUMERIC_SCALE),
    }
}

/// `(precision, scale)` of `numeric(p, s)`; `None` for plain `numeric`.
fn numeric_size(typmod: i32) -> Option<(i32, i32)> {
    (typmod >= 4).then(|| {
        let v = typmod - 4;
        // The scale is an 11-bit signed number.
        (v >> 16 & 0xffff, ((v & 0x7ff) ^ 1024) - 1024)
    })
}

enum Builder {
    Bool(BooleanBuilder),
    Int(Int64Builder),
    Float(Float64Builder),
    Text(StringBuilder),
    Date(Date32Builder),
    Time(TimestampMicrosecondBuilder),
    Decimal(Decimal128Builder, u8, i8),
}

/// Raw binary value, decoded by [`Builder::append`].
struct Raw<'a>(&'a [u8]);

impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Raw(raw))
    }
    fn accepts(_: &Type) -> bool {
        true
    }
}

impl Builder {
    fn new(t: &DataType) -> Self {
        match t {
            DataType::Boolean => Self::Bool(BooleanBuilder::new()),
            DataType::Int64 => Self::Int(Int64Builder::new()),
            DataType::Float64 => Self::Float(Float64Builder::new()),
            DataType::Date32 => Self::Date(Date32Builder::new()),
            DataType::Timestamp(_, _) => Self::Time(TimestampMicrosecondBuilder::new()),
            DataType::Decimal128(p, s) => {
                Self::Decimal(Decimal128Builder::new().with_data_type(t.clone()), *p, *s)
            }
            _ => Self::Text(StringBuilder::new()),
        }
    }

    /// Returns whether the value was not NULL.
    fn append(&mut self, row: &Row, i: usize) -> Result<bool> {
        match self {
            Self::Bool(b) => put(row.try_get::<_, Option<bool>>(i)?, |v| b.append_option(v)),
            Self::Int(b) => put(row.try_get::<_, Option<i64>>(i)?, |v| b.append_option(v)),
            Self::Float(b) => put(row.try_get::<_, Option<f64>>(i)?, |v| b.append_option(v)),
            Self::Text(b) => put(row.try_get::<_, Option<&str>>(i)?, |v| b.append_option(v)),
            Self::Date(b) => {
                let v = row.try_get::<_, Option<Raw>>(i)?.map(|r| date_days(r.0)).transpose()?;
                put(v, |v| b.append_option(v))
            }
            Self::Time(b) => {
                let v = row.try_get::<_, Option<Raw>>(i)?.map(|r| timestamp_micros(r.0)).transpose()?;
                put(v, |v| b.append_option(v))
            }
            Self::Decimal(b, p, s) => {
                let v = row.try_get::<_, Option<Raw>>(i)?.map(|r| numeric(r.0, *p, *s)).transpose()?;
                put(v, |v| b.append_option(v))
            }
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Int(b) => Arc::new(b.finish()),
            Self::Float(b) => Arc::new(b.finish()),
            Self::Text(b) => Arc::new(b.finish()),
            Self::Date(b) => Arc::new(b.finish()),
            Self::Time(b) => Arc::new(b.finish()),
            Self::Decimal(b, _, _) => Arc::new(b.finish()),
        }
    }
}

fn put<T>(v: Option<T>, append: impl FnOnce(Option<T>)) -> Result<bool> {
    let filled = v.is_some();
    append(v);
    Ok(filled)
}

const NO_INFINITY: &str = "'infinity' has no equivalent here; replace it in the SQL, for example with NULL or 9999-12-31";

fn date_days(raw: &[u8]) -> Result<i32> {
    let v = i32::from_be_bytes(raw.try_into()?);
    if v == i32::MAX || v == i32::MIN {
        bail!(NO_INFINITY);
    }
    v.checked_add(EPOCH_DAYS).context("date out of range")
}

fn timestamp_micros(raw: &[u8]) -> Result<i64> {
    let v = i64::from_be_bytes(raw.try_into()?);
    if v == i64::MAX || v == i64::MIN {
        bail!(NO_INFINITY);
    }
    v.checked_add(EPOCH_MICROS).context("timestamp out of range")
}

/// Decode PostgreSQL's binary `numeric` (base-10000 digits) without rounding.
fn numeric(raw: &[u8], precision: u8, scale: i8) -> Result<i128> {
    let word = |i: usize| -> Result<i16> {
        Ok(i16::from_be_bytes(raw.get(2 * i..2 * i + 2).context("truncated numeric")?.try_into()?))
    };
    let (digits, weight, sign) = (word(0)?, word(1)?, word(2)? as u16);
    if sign != 0 && sign != 0x4000 {
        bail!("NaN or infinity cannot be stored as an exact number");
    }
    let too_large = || format!("value does not fit decimal({precision}, {scale})");
    let mut value: i128 = 0;
    for i in 0..digits {
        let d = word(4 + i as usize)? as i128;
        // This digit counts d * 10^(4 * (weight - i)), and the result is scaled by 10^scale.
        let exp = 4 * (weight as i32 - i as i32) + scale as i32;
        let part = if exp >= 0 {
            10i128.checked_pow(exp as u32).and_then(|m| d.checked_mul(m)).with_context(too_large)?
        } else {
            let m = 10i128.pow((-exp).min(4) as u32);
            if d % m != 0 {
                bail!(
                    "value has more than {scale} decimal places; cast the column in the SQL, for example ::numeric(18, 6)"
                );
            }
            d / m
        };
        value = value.checked_add(part).with_context(too_large)?;
    }
    if value >= 10i128.pow(precision as u32) {
        bail!(too_large());
    }
    Ok(if sign == 0x4000 { -value } else { value })
}

// --- Writing ------------------------------------------------------------------------------------

/// How the target has to be written; found out from the table itself.
struct Target {
    /// Rows go to a temporary table first, then into the target with `INSERT ... SELECT`.
    via_temp: bool,
    delete_instead_of_truncate: bool,
    rules: TableRules,
}

/// Check table, columns, types, keys and permissions without changing anything.
pub async fn check_target(client: &Client, w: &TableWrite, input: &Schema) -> Result<TableRules> {
    inspect(client, w, input).await.map(|t| t.rules).with_context(|| format!("table '{}'", w.table))
}

async fn inspect(client: &Client, w: &TableWrite, input: &Schema) -> Result<Target> {
    let q = quote_table(&w.table);
    let found = client
        .query_one("SELECT to_regclass($1)::oid", &[&q])
        .await
        .map_err(explain)?
        .get::<_, Option<u32>>(0);
    let Some(oid) = found else {
        bail!("does not exist, or this user cannot see it. A table for this data:\n{}", create_table(w, input, &TYPES, quote));
    };
    let r = client
        .query_one(
            "SELECT c.relkind::text, row_security_active(c.oid), \
                    has_table_privilege(c.oid, 'INSERT'), has_table_privilege(c.oid, 'TRUNCATE'), \
                    has_table_privilege(c.oid, 'DELETE'), has_table_privilege(c.oid, 'UPDATE'), \
                    EXISTS (SELECT 1 FROM pg_constraint f WHERE f.contype = 'f' AND f.confrelid = c.oid AND f.conrelid <> c.oid) \
             FROM pg_class c WHERE c.oid = $1",
            &[&oid],
        )
        .await
        .map_err(explain)?;
    let kind: String = r.get(0);
    let is_table = kind == "r" || kind == "p";
    let (may_insert, may_truncate, may_delete, may_update): (bool, bool, bool, bool) =
        (r.get(2), r.get(3), r.get(4), r.get(5));
    let referenced: bool = r.get(6);
    if w.mode == WriteMode::Update {
        // It adds no rows.
    } else if w.mode == WriteMode::Delete {
        if !may_delete {
            bail!("this user has no DELETE permission, which delete_when needs");
        }
    } else if !may_insert {
        bail!("this user has no INSERT permission");
    }
    let delete_instead_of_truncate = !is_table || referenced || !may_truncate;
    if w.mode == WriteMode::Truncate && delete_instead_of_truncate && !may_delete {
        bail!("this user may neither TRUNCATE nor DELETE");
    }
    if w.mode.changes_rows() && !may_update {
        bail!("this user has no UPDATE permission, which mode = \"{}\" needs", w.mode.name());
    }

    let columns: Vec<TargetColumn> = client
        .query(
            "SELECT attname::text, CASE typtype WHEN 'd' THEN typbasetype ELSE atttypid END, \
                    format_type(atttypid, atttypmod), \
                    CASE typtype WHEN 'd' THEN typtypmod ELSE atttypmod END, \
                    attnotnull AND NOT atthasdef AND attidentity = '', attgenerated <> '', attnotnull \
             FROM pg_attribute JOIN pg_type t ON t.oid = atttypid WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
            &[&oid],
        )
        .await
        .map_err(explain)?
        .iter()
        .map(|r| {
            // Types of extensions are left to the server to check.
            let ty = Type::from_oid(r.get(1))
                .unwrap_or_else(|| Type::new("other".into(), r.get(1), Kind::Simple, String::new()));
            TargetColumn {
                name: r.get(0),
                holds: holds(&ty, r.get(3)),
                shown_type: r.get(2),
                required: r.get(4),
                generated: r.get(5),
                not_null: r.get(6),
                limit: limit(&ty, r.get(3)),
            }
        })
        .collect();
    let rules = compare_columns(w, input, &columns, |a, b| a == b)?;
    // Not every version has `indnullsnotdistinct`.
    let unique = client
        .query(
            "SELECT array_agg(a.attname::text ORDER BY a.attnum), i.indimmediate, \
                    coalesce(to_jsonb(i) ->> 'indnullsnotdistinct', 'false') = 'true', i.indisprimary \
             FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY ((i.indkey::int2[])[0:i.indnkeyatts - 1]) \
             WHERE i.indrelid = $1 AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL \
             GROUP BY i.indexrelid, i.indimmediate, 3, i.indisprimary ORDER BY i.indexrelid",
            &[&oid],
        )
        .await
        .map_err(explain)?;
    let primary = unique.iter().find(|r| r.get(3)).map(|r| r.get(0));
    let unique: Vec<(Vec<String>, bool, bool)> = unique.iter().map(|r| (r.get(0), r.get(1), r.get(2))).collect();
    if w.goes_by_key() {
        let mut keys = w.keys.clone();
        keys.sort();
        let is_key = |c: &[String]| {
            let mut c = c.to_vec();
            c.sort();
            c == keys
        };
        // ON CONFLICT does not take a constraint that is checked later.
        if !unique.iter().any(|(c, at_once, _)| *at_once && is_key(c)) {
            let cols: Vec<String> = w.keys.iter().map(|k| quote(k)).collect();
            bail!(
                "{} needs a primary key or unique index on exactly ({}), for example: CREATE UNIQUE INDEX ON {q} ({})",
                w.mode.name(),
                w.keys.join(", "),
                cols.join(", ")
            );
        }
    }
    Ok(Target {
        // COPY does not work on views and on tables with row-level security.
        via_temp: w.mode.by_key() || !is_table || r.get::<_, bool>(1),
        delete_instead_of_truncate,
        rules: rules.with_unique(
            unique.into_iter().map(|(c, _, same)| (c, if same { EmptyKeys::Same } else { EmptyKeys::Differ })),
            |a, b| a == b,
        ).with_primary(primary, |a, b| a == b),
    })
}

fn holds(t: &Type, typmod: i32) -> Holds {
    match *t {
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => Holds::Text,
        Type::INT2 | Type::INT4 | Type::INT8 => Holds::Int,
        Type::FLOAT4 | Type::FLOAT8 => Holds::Float,
        Type::NUMERIC => Holds::Decimal(numeric_size(typmod).map(|(_, s)| s)),
        Type::DATE => Holds::Date,
        Type::TIMESTAMP | Type::TIMESTAMPTZ => Holds::Timestamp,
        Type::BOOL => Holds::Bool,
        _ => Holds::Other,
    }
}

/// The largest values; the driver's own types tell nothing about lengths.
fn limit(t: &Type, typmod: i32) -> Limit {
    let whole = |min: i64, max: i64| Limit::Whole { min: min.into(), max: max.into() };
    match *t {
        Type::VARCHAR | Type::BPCHAR if typmod >= 4 => Limit::text(Some(typmod as usize - 4), TextUnit::Chars),
        Type::INT2 => whole(i16::MIN.into(), i16::MAX.into()),
        Type::INT4 => whole(i32::MIN.into(), i32::MAX.into()),
        Type::INT8 => whole(i64::MIN, i64::MAX),
        Type::NUMERIC => match numeric_size(typmod) {
            Some((p, s)) => Limit::Amount { digits: p - s, negative: true },
            None => Limit::None,
        },
        Type::FLOAT4 => Limit::Float { max: f32::MAX as f64, special: true },
        Type::TIMESTAMP | Type::TIMESTAMPTZ if (0..6).contains(&typmod) => Limit::Time(TimeRange::digits(typmod as u32)),
        _ => Limit::None,
    }
}

const TYPES: TypeNames = TypeNames {
    boolean: "boolean",
    date: "date",
    timestamp: "timestamp",
    decimal: "numeric",
    integer: "bigint",
    float: "double precision",
    text: "text",
    key_text: "text",
    options: "",
};

pub(crate) async fn batch(client: &Client, sql: &str) -> Result<()> {
    client.batch_execute(sql).await.map_err(explain)
}

/// Write everything inside the open transaction; nothing is visible to others until the caller commits.
pub async fn write_table(
    tx: &Client,
    w: &TableWrite,
    schema: &Schema,
    batches: impl Iterator<Item = Result<RecordBatch>>,
) -> Result<Written> {
    // The user's own SQL may have changed the table, so look again.
    let target = inspect(tx, w, schema).await?;
    let table = quote_table(&w.table);
    let mut method = String::new();
    if w.mode == WriteMode::Truncate {
        let verb = if target.delete_instead_of_truncate { "DELETE FROM" } else { "TRUNCATE" };
        tx.batch_execute(&format!("{verb} {table}")).await.map_err(explain)?;
        method = format!("{} + ", verb.trim_end_matches(" FROM"));
    }
    let columns: Vec<String> = schema.fields().iter().map(|f| quote(f.name())).collect();
    let columns = columns.join(", ");
    let rows;
    if target.via_temp {
        tx.batch_execute(&format!(
            "CREATE TEMP TABLE _clearpipe_load ON COMMIT DROP AS SELECT {columns} FROM {table} WITH NO DATA"
        ))
        .await
        .map_err(explain)?;
        rows = copy(tx, "_clearpipe_load", &columns, batches).await?;
        if w.mode == WriteMode::Delete {
            batch(tx, "ANALYZE _clearpipe_load").await?;
            let on: Vec<String> = w.keys.iter().map(|k| format!("t.{0} = l.{0}", quote(k))).collect();
            let sql = format!("DELETE FROM {table} AS t USING _clearpipe_load l WHERE {}", on.join(" AND "));
            let rows = tx.execute(&sql, &[]).await.map_err(explain)?;
            batch(tx, "DROP TABLE _clearpipe_load").await?;
            return Ok(Written { rows, method: "COPY + DELETE".to_string(), missing: None });
        }
        if w.mode == WriteMode::Update {
            batch(tx, "ANALYZE _clearpipe_load").await?;
            let missing = update(tx, w, schema, &table).await?;
            batch(tx, "DROP TABLE _clearpipe_load").await?;
            return Ok(Written { rows, method: "COPY + UPDATE".to_string(), missing });
        }
        let conflict = if w.mode == WriteMode::Merge { merge_clause(w, schema) } else { String::new() };
        tx.batch_execute(&format!(
            "ANALYZE _clearpipe_load; \
             INSERT INTO {table} AS t ({columns}) SELECT {columns} FROM _clearpipe_load{conflict}; \
             DROP TABLE _clearpipe_load"
        ))
        .await
        .map_err(explain)?;
        method += if conflict.is_empty() { "COPY + INSERT" } else { "COPY + merge" };
    } else {
        rows = copy(tx, &table, &columns, batches).await?;
        method += "COPY";
    }
    Ok(Written { rows, method, missing: None })
}

pub(crate) async fn run_bound(tx: &Client, s: &BoundSql) -> Result<()> {
    let done = if s.values.is_empty() {
        tx.batch_execute(&s.sql).await
    } else {
        tx.execute(&s.sql, &refs(s)).await.map(|_| ())
    };
    done.map_err(explain).with_context(|| format!("in SQL: {}", s.sql))
}

/// Change the rows of the table that are in the temporary one, where they really differ.
async fn update(tx: &Client, w: &TableWrite, schema: &Schema, table: &str) -> Result<Option<Missing>> {
    let keys: Vec<String> = w.keys.iter().map(|k| quote(k)).collect();
    let on = keys.iter().map(|k| format!("t.{k} = l.{k}")).collect::<Vec<_>>().join(" AND ");
    let shown = keys.iter().map(|k| format!("l.{k}::text")).collect::<Vec<_>>().join(", ");
    // Asked before the update: a row that somebody adds in between is then rather reported than missed.
    let r = tx
        .query_one(
            &format!("SELECT count(*), coalesce(min(concat_ws(', ', {shown})), '') FROM _clearpipe_load l WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE {on})"),
            &[],
        )
        .await
        .map_err(explain)?;
    let values: Vec<String> = schema.fields().iter().filter(|f| !w.keys.contains(f.name())).map(|f| quote(f.name())).collect();
    let set: Vec<String> = values.iter().map(|c| format!("{c} = l.{c}")).collect();
    let differs: Vec<String> = values.iter().map(|c| format!("t.{c} IS DISTINCT FROM l.{c}")).collect();
    batch(tx, &format!("UPDATE {table} AS t SET {} FROM _clearpipe_load l WHERE {on} AND ({})", set.join(", "), differs.join(" OR "))).await?;
    Ok(Missing::of(r.get::<_, i64>(0) as u64, r.get(1)))
}

/// Update only rows that really differ, so triggers and history see no empty changes.
fn merge_clause(w: &TableWrite, schema: &Schema) -> String {
    let keys: Vec<String> = w.keys.iter().map(|k| quote(k)).collect();
    let values: Vec<String> =
        schema.fields().iter().filter(|f| !w.keys.contains(f.name())).map(|f| quote(f.name())).collect();
    if values.is_empty() {
        return format!(" ON CONFLICT ({}) DO NOTHING", keys.join(", "));
    }
    let set: Vec<String> = values.iter().map(|c| format!("{c} = EXCLUDED.{c}")).collect();
    let differs: Vec<String> = values.iter().map(|c| format!("t.{c} IS DISTINCT FROM EXCLUDED.{c}")).collect();
    format!(
        " ON CONFLICT ({}) DO UPDATE SET {} WHERE {}",
        keys.join(", "),
        set.join(", "),
        differs.join(" OR ")
    )
}

async fn copy(
    tx: &Client,
    table: &str,
    columns: &str,
    batches: impl Iterator<Item = Result<RecordBatch>>,
) -> Result<u64> {
    let sink = tx.copy_in(&format!("COPY {table} ({columns}) FROM STDIN")).await.map_err(explain)?;
    pin_mut!(sink);
    let mut sent = 0u64;
    let mut buf = String::new();
    for b in batches {
        let b = b?;
        tab_text(&b, ("t", "f"), &mut buf)?;
        sent += b.num_rows() as u64;
        if buf.len() >= COPY_CHUNK_BYTES {
            sink.send(Bytes::from(std::mem::take(&mut buf))).await.map_err(explain)?;
        }
    }
    if !buf.is_empty() {
        sink.send(Bytes::from(buf)).await.map_err(explain)?;
    }
    let stored = sink.finish().await.map_err(explain)?;
    if stored != sent {
        bail!("sent {sent} rows, but the database stored {stored}; a trigger or rule may drop some");
    }
    Ok(stored)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use ir::{DbKind, ParamValue};

    use super::*;
    use crate::db::bind_named;

    /// `numeric` as the server sends it.
    fn wire(weight: i16, sign: u16, digits: &[i16]) -> Vec<u8> {
        let mut out = Vec::new();
        for v in [digits.len() as i16, weight, sign as i16, 0].iter().chain(digits) {
            out.extend(v.to_be_bytes());
        }
        out
    }

    #[test]
    fn numeric_is_decoded_exactly_or_refused() {
        // 12345.67 = 1 * 10^4 + 2345 + 6700 / 10^4
        let v = wire(1, 0, &[1, 2345, 6700]);
        assert_eq!(numeric(&v, 18, 2).unwrap(), 1_234_567);
        assert_eq!(numeric(&v, 18, 4).unwrap(), 123_456_700);
        assert!(numeric(&v, 18, 1).is_err(), "would lose a digit");
        assert!(numeric(&v, 6, 2).is_err(), "too large");
        assert_eq!(numeric(&wire(0, 0x4000, &[5]), 5, 0).unwrap(), -5);
        assert_eq!(numeric(&wire(-2, 0, &[1]), 38, 10).unwrap(), 100);
        assert!(numeric(&wire(-3, 0, &[1]), 38, 10).is_err());
        assert_eq!(numeric(&wire(0, 0, &[]), 5, 2).unwrap(), 0);
        assert!(numeric(&wire(0, 0xC000, &[]), 5, 2).is_err(), "NaN");
    }

    #[test]
    fn numeric_type_comes_from_the_column() {
        assert_eq!(numeric_size(((18 << 16) | 2) + 4), Some((18, 2)));
        assert_eq!(numeric_type(-1), DataType::Decimal128(38, 10));
    }

    #[test]
    fn named_parameters_become_typed_placeholders() {
        let p = |t, v: &str| ParamValue { value: v.into(), param_type: t, source: ir::ParamSource::Default };
        let params = HashMap::from([
            ("d".to_string(), p(FieldType::Date, "2026-12-23")),
            ("n".to_string(), p(FieldType::Int64, "5")),
            ("r".to_string(), p(FieldType::Double, "0.5")),
        ]);
        let b = bind_named(DbKind::Postgres, "SELECT $n, $d, $n;", &params).unwrap();
        assert_eq!(b.sql, "SELECT CAST($1::text AS BIGINT), CAST($2::text AS DATE), CAST($1::text AS BIGINT)");
        assert_eq!(b.values, ["5", "2026-12-23"]);
        let b = bind_named(DbKind::Postgres, "SELECT $r", &params).unwrap();
        assert_eq!(b.sql, "SELECT CAST($1::text AS DOUBLE PRECISION)");
        assert!(bind_named(DbKind::Postgres, "SELECT $x", &params).is_err());
    }
}
