//! Reading from and writing to Db2 for Linux, UNIX and Windows.
//!
//! IBM publishes no description of the protocol that another program could rely on, only a free
//! client library. It is loaded when a Db2 connection is first used, so a machine without it runs
//! everything else.

mod cli;

use std::borrow::Cow;
use std::ffi::c_void;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Datelike, NaiveDate, Timelike};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, Float64Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use ir::{ColumnSpec, Connection, FieldType};

use self::cli::{Date, Len, Link, Stmt, Time};
use crate::rules::{EmptyKeys, Limit, TableRules, TextUnit, TimeRange};
use crate::blocking::{Batches, Each, Worker};
use crate::db::{
    check_fractions, compare_columns, create_table, declared_type, exact, simple, BoundSql, Holds, Rows, TableWrite,
    TargetColumn, TypeNames, Value, first_missing, key_of, Missing, WriteMode, Written, BATCH_ROWS,
};
use crate::upper::{quote, quote_exact, same, shown, split, split_table};

/// `decfloat` columns get this many decimal places.
const OPEN_NUMBER_SCALE: i8 = 10;
/// The longest `varchar`, in bytes.
const LONGEST_VARCHAR: usize = 32_672;
/// Memory for one exchange with the server.
const BLOCK_BYTES: usize = 16 << 20;
const NULL: Len = -1;

pub struct Session(Worker<Link>);

/// A parameter of the declared type, sent as text.
pub(crate) fn placeholder(t: &FieldType, value: &str) -> String {
    match t {
        FieldType::String => format!("CAST(? AS VARCHAR({}))", value.len().max(1)),
        FieldType::Timestamp => "CAST(? AS TIMESTAMP(6))".to_string(),
        // A DECIMAL has at most 31 digits.
        FieldType::Decimal { precision: 32.., .. } => "CAST(? AS DECFLOAT(34))".to_string(),
        t => format!("CAST(? AS {})", t.to_sql_type()),
    }
}

impl Session {
    pub(crate) async fn connect(c: &Connection) -> Result<Self> {
        let c = c.clone();
        Ok(Self(Worker::start(move || open(&c)).await?))
    }

    pub(crate) async fn run(&mut self, sql: &str) -> Result<()> {
        let sql = sql.to_string();
        self.0
            .call(move |l| match sql.as_str() {
                // These are not statements here.
                "COMMIT" => l.end(true),
                "ROLLBACK" => l.end(false),
                _ => run(l, &sql, &[]),
            })
            .await
    }

    /// One statement, or several without parameters.
    pub(crate) async fn run_bound(&mut self, q: &BoundSql) -> Result<()> {
        let q = q.clone();
        self.0.call(move |l| run_bound(l, &q)).await
    }

    pub(crate) async fn query_columns(&mut self, q: &BoundSql) -> Result<Vec<String>> {
        let q = q.clone();
        self.0.call(move |l| Ok(prepare_query(l, &q.sql)?.1.into_iter().map(|c| shown(&c.name)).collect())).await
    }

    pub(crate) async fn read_query(
        &mut self,
        q: &BoundSql,
        declared: &[ColumnSpec],
        inside: bool,
        each: impl FnMut(RecordBatch) -> Result<()> + Send,
    ) -> Result<()> {
        let (q, declared) = (q.clone(), declared.to_vec());
        self.0
            .read(
                move |l, each| {
                    let done = read_query(l, &q, &declared, each);
                    // Db2 has no read-only transactions; this undoes what a query may have changed.
                    if inside { done } else { done.and(l.end(false)) }
                },
                each,
            )
            .await
    }

    pub(crate) async fn check_target(&mut self, w: &TableWrite, input: &Schema) -> Result<TableRules> {
        let (w, input) = (w.clone(), input.clone());
        self.0.call(move |l| inspect(l, &w, &input).map(|(_, rules)| rules).with_context(|| format!("table '{}'", w.table))).await
    }

    pub(crate) async fn write_table(
        &mut self,
        w: &TableWrite,
        schema: &Schema,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<Written> {
        let (w, schema) = (w.clone(), schema.clone());
        self.0.write(move |l, batches| write_table(l, &w, &schema, batches), batches).await
    }
}

fn open(c: &Connection) -> Result<Link> {
    let at = || format!("connection '{}' ({}:{}/{})", c.name, c.host, c.port, c.database);
    let (password, missing) = crate::secrets::password(&c.password_env);
    let mut settings = vec![
        ("DATABASE", c.database.clone()),
        ("HOSTNAME", c.host.clone()),
        // Otherwise a statement is only sent, and a missing table or permission found, when it runs.
        ("DeferredPrepare", "0".to_string()),
        ("PORT", c.port.to_string()),
        ("PROTOCOL", "TCPIP".to_string()),
        ("UID", c.user.clone()),
        ("PWD", password.unwrap_or_default()),
        ("ConnectTimeout", "15".to_string()),
    ];
    if c.tls {
        settings.push(("Security", "SSL".to_string()));
        settings.push(("SSLClientHostnameValidation", "Basic".to_string()));
        if let Some(f) = &c.ca_file {
            settings.push(("SSLServerCertificate", f.clone()));
        }
    }
    let mut text = String::new();
    for (k, v) in settings {
        if v.contains(['{', '}', ';']) {
            bail!("{}: {} contains one of {{ }} ;, which the Db2 client cannot take", at(), if k == "PWD" { "the password" } else { k });
        }
        text += &format!("{k}={v};");
    }
    let hint = if c.tls { "; the connection is encrypted unless tls = false, and Db2 usually has a separate port for that, such as 50001" } else { "" };
    Link::open(&text).map_err(|e| e.context(format!("{}{missing}{hint}", at())))
}

// --- Statements ---------------------------------------------------------------------------------

/// Values the client reads from or writes to, one per row.
enum Data {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Bit(Vec<u8>),
    Date(Vec<Date>),
    Time(Vec<Time>),
    /// UTF-16, this many units per row.
    Text(Vec<u16>, usize),
}

/// A column with the length of each value, or [`NULL`].
struct Buffer {
    data: Data,
    lengths: Vec<Len>,
}

impl Buffer {
    fn new(kind: Kind, units: usize, rows: usize) -> Self {
        let data = match kind {
            Kind::Int => Data::Int(vec![0; rows]),
            Kind::Float => Data::Float(vec![0.0; rows]),
            Kind::Bool => Data::Bit(vec![0; rows]),
            Kind::Date => Data::Date(vec![Date::default(); rows]),
            Kind::Time => Data::Time(vec![Time::default(); rows]),
            Kind::Number | Kind::Text | Kind::Char | Kind::Long => Data::Text(vec![0; units * rows], units),
        };
        Self { data, lengths: vec![0; rows] }
    }

    /// The client's code for the type, address and bytes per row.
    fn raw(&mut self) -> (i16, *mut c_void, Len) {
        match &mut self.data {
            Data::Int(v) => (cli::C_BIGINT, v.as_mut_ptr().cast(), 8),
            Data::Float(v) => (cli::C_DOUBLE, v.as_mut_ptr().cast(), 8),
            Data::Bit(v) => (cli::C_BIT, v.as_mut_ptr().cast(), 1),
            Data::Date(v) => (cli::C_DATE, v.as_mut_ptr().cast(), size_of::<Date>() as Len),
            Data::Time(v) => (cli::C_TIMESTAMP, v.as_mut_ptr().cast(), size_of::<Time>() as Len),
            Data::Text(v, units) => (cli::C_WCHAR, v.as_mut_ptr().cast(), 2 * *units as Len),
        }
    }

    fn text(&self, r: usize) -> Result<String> {
        let Data::Text(v, units) = &self.data else { bail!("not a text") };
        let n = usize::try_from(self.lengths[r]).unwrap_or(usize::MAX) / 2;
        // One unit is for the zero at the end.
        if n >= *units {
            bail!("value is longer than the database announced");
        }
        decode(&v[r * units..r * units + n])
    }
}

fn decode(units: &[u16]) -> Result<String> {
    String::from_utf16(units).context("not valid text")
}

/// Texts as a parameter, and the most bytes one has in UTF-8.
fn text_buffer(values: &[Option<Cow<str>>]) -> (Buffer, usize) {
    let bytes = values.iter().flatten().map(|v| v.len()).max().unwrap_or(0);
    // Never fewer units than needed: a unit takes at least one byte.
    let units = bytes + 1;
    let mut out = Buffer::new(Kind::Text, units, values.len());
    if let Data::Text(data, _) = &mut out.data {
        for (r, v) in values.iter().enumerate() {
            let mut n = 0;
            for (to, unit) in data[r * units..].iter_mut().zip(v.as_deref().unwrap_or_default().encode_utf16()) {
                *to = unit;
                n += 1;
            }
            out.lengths[r] = if v.is_some() { 2 * n } else { NULL };
        }
    }
    (out, bytes)
}

fn run(l: &Link, sql: &str, values: &[String]) -> Result<()> {
    let s = l.prepare(sql)?;
    let _kept = bind_values(&s, values)?;
    s.execute()?;
    Ok(())
}

fn run_bound(l: &Link, q: &BoundSql) -> Result<()> {
    let parts = split(&q.sql);
    if parts.len() > 1 && !q.values.is_empty() {
        bail!("a statement with $parameters must stand alone, in SQL: {}", q.sql);
    }
    for (part, head) in parts {
        // It must come first in its transaction, where so far only catalog tables may have been read.
        if head.starts_with("TRUNCATE") && !l.changed.get() {
            l.end(false)?;
        }
        l.changed.set(true);
        run(l, part, &q.values).with_context(|| format!("in SQL: {part}"))?;
    }
    Ok(())
}

/// The buffers must live until the statement has run.
fn bind_values(s: &Stmt, values: &[String]) -> Result<Vec<Buffer>> {
    let mut kept = Vec::with_capacity(values.len());
    for (i, v) in values.iter().enumerate() {
        let (mut b, bytes) = text_buffer(&[Some(Cow::Borrowed(v))]);
        let (c_type, at, width) = b.raw();
        s.bind_parameter(i, c_type, cli::VARCHAR, bytes.max(1), 0, at, width, b.lengths.as_mut_ptr())?;
        kept.push(b);
    }
    Ok(kept)
}

/// Rows of a catalog query, as text.
fn catalog(l: &Link, sql: &str, values: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
    let s = l.prepare(sql)?;
    let values: Vec<String> = values.iter().map(|v| v.to_string()).collect();
    let _kept = bind_values(&s, &values)?;
    let columns = s.columns()?.len();
    s.execute()?;
    let mut out = Vec::new();
    while s.fetch()? {
        out.push((0..columns).map(|i| long_text(&s, i)).collect::<Result<Vec<_>>>()?);
    }
    Ok(out)
}

/// Fetch a text of any length, piece by piece.
fn long_text(s: &Stmt, i: usize) -> Result<Option<String>> {
    let mut all = Vec::new();
    let mut part = vec![0u16; 4096];
    loop {
        let (more, length) = s.get_data(i, cli::C_WCHAR, part.as_mut_ptr().cast(), 2 * part.len() as Len)?;
        if length == NULL {
            return Ok(None);
        }
        if !more {
            all.extend_from_slice(&part[..usize::try_from(length)? / 2]);
            return decode(&all).map(Some);
        }
        all.extend_from_slice(&part[..part.len() - 1]);
        if part.len() < 1 << 20 {
            part.resize(part.len() * 4, 0);
        }
    }
}

// --- Reading ------------------------------------------------------------------------------------

/// How a result column is fetched.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Int,
    Float,
    Bool,
    Date,
    Time,
    /// Exact numbers, as text.
    Number,
    Text,
    /// Filled up with blanks.
    Char,
    /// Of any length, fetched one by one.
    Long,
}

fn prepare_query<'a>(l: &'a Link, sql: &str) -> Result<(Stmt<'a>, Vec<cli::Column>)> {
    let s = l.prepare(sql)?;
    let columns = s.columns()?;
    if columns.is_empty() {
        bail!("only a query can be read");
    }
    Ok((s, columns))
}

/// Arrow type of a result column, and how to fetch it.
fn column_type(name: &str, c: &cli::Column, spec: Option<&ColumnSpec>) -> Result<(DataType, Kind)> {
    use cli::*;
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let (natural, kind) = match c.sql_type {
        SMALLINT | INTEGER | BIGINT => (DataType::Int64, Kind::Int),
        REAL | FLOAT | DOUBLE => (DataType::Float64, Kind::Float),
        BOOLEAN | BIT => (DataType::Boolean, Kind::Bool),
        DECIMAL | NUMERIC => (DataType::Decimal128(c.size.clamp(1, 38) as u8, c.digits as i8), Kind::Number),
        DECFLOAT => (DataType::Decimal128(38, OPEN_NUMBER_SCALE), Kind::Number),
        TYPE_DATE => (DataType::Date32, Kind::Date),
        TYPE_TIMESTAMP if c.digits > 9 => {
            bail!("column '{name}' is more exact than a microsecond; use CAST({name} AS TIMESTAMP(6)) in the SQL")
        }
        TYPE_TIMESTAMP => (timestamp, Kind::Time),
        CHAR | WCHAR | GRAPHIC => (DataType::Utf8, Kind::Char),
        TYPE_TIME | VARCHAR | WVARCHAR | VARGRAPHIC => (DataType::Utf8, Kind::Text),
        LONGVARCHAR | WLONGVARCHAR | LONGVARGRAPHIC | CLOB | DBCLOB | XML => (DataType::Utf8, Kind::Long),
        BINARY | VARBINARY | LONGVARBINARY | BLOB => {
            bail!("column '{name}' holds binary data; convert it in the SQL, for example with HEX({name})")
        }
        other => bail!("column '{name}' has the unknown type {other}; cast it in the SQL"),
    };
    // Each value is checked.
    if c.sql_type == DECFLOAT && spec.is_some_and(|s| s.field_type == FieldType::Int64) {
        return Ok((DataType::Int64, kind));
    }
    Ok((declared_type(name, natural, spec, c.sql_type == SMALLINT || c.sql_type == BOOLEAN)?, kind))
}

fn read_query(l: &Link, q: &BoundSql, declared: &[ColumnSpec], each: Each) -> Result<()> {
    let text = || format!("in SQL:\n{}", q.sql);
    let (s, columns) = prepare_query(l, &q.sql).with_context(text)?;
    let mut fields = Vec::with_capacity(columns.len());
    let mut kinds = Vec::with_capacity(columns.len());
    for c in &columns {
        let name = shown(&c.name);
        let (t, kind) = column_type(&name, c, declared.iter().find(|d| d.name == name))?;
        fields.push(Field::new(name, t, true));
        kinds.push(kind);
    }
    let types: Vec<DataType> = fields.iter().map(|f| f.data_type().clone()).collect();
    let mut rows = Rows::new(fields, declared, each)?;
    let _kept = bind_values(&s, &q.values)?;

    // A character can take two units where the size counts characters. Numbers have a sign, a
    // point and perhaps an exponent.
    let units = |c: &cli::Column, k: Kind| if k == Kind::Number { 64 } else { 2 * c.size.max(16) + 1 };
    let any_long = kinds.contains(&Kind::Long);
    let row_bytes: usize = columns.iter().zip(&kinds).map(|(c, k)| 16 + 2 * units(c, *k)).sum();
    let block = if any_long { 1 } else { (BLOCK_BYTES / row_bytes).clamp(1, BATCH_ROWS) };
    let mut buffers: Vec<Buffer> = columns
        .iter()
        .zip(&kinds)
        .map(|(c, k)| Buffer::new(*k, if *k == Kind::Long { 1 } else { units(c, *k) }, block))
        .collect();
    let mut fetched = Box::new(0);
    if !any_long {
        s.set_block(block, &mut fetched)?;
        for (i, b) in buffers.iter_mut().enumerate() {
            let (c_type, at, width) = b.raw();
            s.bind_column(i, c_type, at, width, b.lengths.as_mut_ptr())?;
        }
    }
    s.execute().with_context(text)?;
    while s.fetch()? {
        let mut long = vec![None; if any_long { columns.len() } else { 0 }];
        if any_long {
            *fetched = 1;
            for (i, b) in buffers.iter_mut().enumerate() {
                if kinds[i] == Kind::Long {
                    long[i] = long_text(&s, i)?;
                    b.lengths[0] = if long[i].is_some() { 0 } else { NULL };
                } else {
                    let (c_type, at, width) = b.raw();
                    b.lengths[0] = s.get_data(i, c_type, at, width)?.1;
                }
            }
        }
        for r in 0..*fetched as usize {
            for (i, b) in buffers.iter().enumerate() {
                let v = if b.lengths[r] == NULL {
                    Value::Null
                } else if kinds[i] == Kind::Long {
                    Value::Text(long[i].take().unwrap_or_default().into())
                } else {
                    value(b, r, kinds[i], &types[i])
                        .with_context(|| format!("column '{}'", rows.schema.field(i).name()))?
                };
                rows.push(v)?;
            }
        }
    }
    rows.finish()
}

fn value(b: &Buffer, r: usize, kind: Kind, t: &DataType) -> Result<Value<'static>> {
    Ok(match &b.data {
        Data::Int(v) => match t {
            DataType::Int64 => Value::Int(v[r]),
            DataType::Decimal128(p, s) => Value::Decimal(exact(&v[r].to_string(), *p, *s)?),
            DataType::Boolean if v[r] == 0 || v[r] == 1 => Value::Bool(v[r] == 1),
            DataType::Boolean => bail!("{} is neither true (1) nor false (0)", v[r]),
            _ => Value::Text(v[r].to_string().into()),
        },
        Data::Float(v) if *t == DataType::Float64 => Value::Float(v[r]),
        Data::Float(v) => Value::Text(v[r].to_string().into()),
        Data::Bit(v) if *t == DataType::Boolean => Value::Bool(v[r] != 0),
        Data::Bit(v) => Value::Text((v[r] != 0).to_string().into()),
        Data::Date(v) => {
            let d = v[r].to_date()?;
            match t {
                DataType::Date32 => Value::Date(d.num_days_from_ce() - 719_163),
                _ => Value::Text(d.format("%Y-%m-%d").to_string().into()),
            }
        }
        Data::Time(v) => {
            let micros = v[r].to_micros()?;
            match t {
                DataType::Timestamp(_, _) => Value::Time(micros),
                _ => {
                    let at = DateTime::from_timestamp_micros(micros).context("timestamp out of range")?.naive_utc();
                    let whole_day = at.time() == Default::default();
                    let format = if whole_day { "%Y-%m-%d" } else { "%Y-%m-%d %H:%M:%S%.f" };
                    Value::Text(at.format(format).to_string().into())
                }
            }
        }
        Data::Text(..) => {
            let mut text = b.text(r)?;
            match t {
                DataType::Decimal128(p, s) => Value::Decimal(exact(&text, *p, *s)?),
                DataType::Int64 => Value::Int(
                    i64::try_from(exact(&text, 38, 0).with_context(|| format!("{text} is not a whole number"))?)
                        .context("number does not fit in 64 bits")?,
                ),
                _ => {
                    if kind == Kind::Char {
                        text.truncate(text.trim_end_matches([' ', '\u{3000}']).len());
                    }
                    Value::Text(text.into())
                }
            }
        }
    })
}

impl Date {
    fn to_date(self) -> Result<NaiveDate> {
        NaiveDate::from_ymd_opt(self.year as i32, self.month as u32, self.day as u32).context("not a date")
    }
}

impl Time {
    fn to_micros(self) -> Result<i64> {
        if !self.nanos.is_multiple_of(1000) {
            bail!("the time is more exact than a microsecond; use CAST(... AS TIMESTAMP(6)) in the SQL");
        }
        let day = Date { year: self.year, month: self.month, day: self.day }.to_date()?;
        // Db2 knows 24:00:00, which is the start of the next day.
        let seconds = (day.num_days_from_ce() - 719_163) as i64 * 86_400
            + self.hour as i64 * 3600
            + self.minute as i64 * 60
            + self.second as i64;
        Ok(seconds * 1_000_000 + self.nanos as i64 / 1000)
    }
}

// --- Writing ------------------------------------------------------------------------------------

const TYPES: TypeNames = TypeNames {
    boolean: "BOOLEAN",
    date: "DATE",
    timestamp: "TIMESTAMP(6)",
    decimal: "DECIMAL",
    integer: "BIGINT",
    float: "DOUBLE",
    text: "VARCHAR(4000)",
    key_text: "VARCHAR(255)",
    options: "",
};

/// How an input column is written.
struct Target {
    /// Quoted name.
    name: String,
    is_key: bool,
    /// `TYPENAME` in the catalog.
    type_name: String,
    shown_type: String,
    /// Decimals of a second the column keeps.
    digits: Option<u32>,
}

impl Target {
    fn holds(&self) -> Holds {
        holds(&self.type_name, None, None)
    }

    fn is_text(&self) -> bool {
        self.holds() == Holds::Text
    }

    fn is_lob(&self) -> bool {
        self.type_name.ends_with("CLOB")
    }

    /// A parameter that cuts nothing off: too long a text is refused when it reaches the column.
    fn cast(&self) -> String {
        let t = match self.type_name.as_str() {
            "CLOB" | "DBCLOB" => format!("{}(1G)", self.type_name),
            t if t.ends_with("GRAPHIC") => format!("VARGRAPHIC({})", LONGEST_VARCHAR / 2),
            _ if self.is_text() => format!("VARCHAR({LONGEST_VARCHAR})"),
            _ => self.shown_type.clone(),
        };
        format!("CAST(? AS {t})")
    }
}

fn holds(t: &str, scale: Option<i32>, input: Option<&DataType>) -> Holds {
    match t {
        "SMALLINT" if input == Some(&DataType::Boolean) => Holds::Bool,
        "SMALLINT" | "INTEGER" | "BIGINT" => Holds::Int,
        "DECIMAL" => Holds::Decimal(scale),
        "DECFLOAT" => Holds::Decimal(None),
        "REAL" | "DOUBLE" => Holds::Float,
        "BOOLEAN" => Holds::Bool,
        "DATE" => Holds::Date,
        "TIMESTAMP" => Holds::Timestamp,
        "CHARACTER" | "VARCHAR" | "LONG VARCHAR" | "CLOB" | "GRAPHIC" | "VARGRAPHIC" | "DBCLOB" => Holds::Text,
        _ => Holds::Other,
    }
}

/// What fits a column that is not text.
fn limit(t: &str, length: i32, scale: i32) -> Limit {
    let days = |r: TimeRange| Limit::Time(r.between((1, 1, 1), (9999, 12, 31)));
    let whole = |min: i64, max: i64| Limit::Whole { min: min.into(), max: max.into() };
    match t {
        "SMALLINT" => whole(i16::MIN.into(), i16::MAX.into()),
        "INTEGER" => whole(i32::MIN.into(), i32::MAX.into()),
        "BIGINT" => whole(i64::MIN, i64::MAX),
        "DECIMAL" => Limit::Amount { digits: length - scale, negative: true },
        // The length is in bytes.
        "DECFLOAT" => Limit::Significant(if length == 8 { 16 } else { 34 }),
        "REAL" => Limit::Float { max: f32::MAX as f64, special: false },
        "DOUBLE" => Limit::Float { max: f64::MAX, special: false },
        "DATE" => days(TimeRange::ALL),
        "TIMESTAMP" => days(TimeRange::digits(scale as u32)),
        _ => Limit::None,
    }
}

fn quote_table(name: &str) -> String {
    name.split('.').map(quote).collect::<Vec<_>>().join(".")
}

fn inspect(l: &Link, w: &TableWrite, input: &Schema) -> Result<(Vec<Target>, TableRules)> {
    let (schema, table) = split_table(&w.table);
    let schema = match schema {
        Some(s) => s,
        None => catalog(l, "VALUES CURRENT SCHEMA", &[])?.pop().and_then(|mut r| r.pop()?).unwrap_or_default(),
    };
    let mut at = (schema.trim_end().to_string(), table);
    loop {
        let found = catalog(
            l,
            "SELECT TYPE, BASE_TABSCHEMA, BASE_TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA = ? AND TABNAME = ?",
            &[&at.0, &at.1],
        )?;
        let Some([kind, base_schema, base_table]) = found.into_iter().next().and_then(|r| <[_; 3]>::try_from(r).ok())
        else {
            let example = create_table(w, input, &TYPES, quote);
            bail!("does not exist, or this user cannot see it. A table for this data:\n{example}");
        };
        match kind.as_deref().unwrap_or_default().trim() {
            "T" | "U" => break,
            "A" => at = (base_schema.unwrap_or_default().trim_end().to_string(), base_table.unwrap_or_default()),
            "V" | "W" => bail!("is a view; write to the table behind it"),
            "S" => bail!("is a materialized query table; write to the table behind it"),
            other => bail!("is not an ordinary table (type {other})"),
        }
    }
    let at = [at.0.as_str(), at.1.as_str()];

    let mut columns = Vec::new();
    let mut kinds = Vec::new();
    for r in catalog(
        l,
        "SELECT COLNAME, TYPENAME, LENGTH, SCALE, NULLS, CASE WHEN DEFAULT IS NULL THEN 'N' ELSE 'Y' END, GENERATED, CODEPAGE, \
                STRINGUNITSLENGTH, TYPESTRINGUNITS \
         FROM SYSCAT.COLUMNS WHERE TABSCHEMA = ? AND TABNAME = ? ORDER BY COLNO",
        &at,
    )? {
        let mut r = r.into_iter().map(Option::unwrap_or_default);
        let mut next = || r.next().unwrap_or_default();
        let (name, type_name, length, scale) = (next(), next(), next(), next());
        let (nulls, default, generated, codepage) = (next(), next(), next(), next());
        let (units, unit) = (next(), next());
        let scale = scale.parse::<i32>().ok();
        // Counted in what the column was declared with, not always in bytes.
        let size = if unit.is_empty() { &length } else { &units };
        let binary = codepage == "0" && matches!(type_name.as_str(), "CHARACTER" | "VARCHAR" | "LONG VARCHAR");
        let field = input.fields().iter().find(|f| same(f.name(), &name));
        let shown_type = match type_name.as_str() {
            "DECIMAL" => format!("DECIMAL({length}, {})", scale.unwrap_or_default()),
            "TIMESTAMP" => format!("TIMESTAMP({})", scale.unwrap_or_default()),
            "CHARACTER" | "VARCHAR" | "GRAPHIC" | "VARGRAPHIC" | "CLOB" => match unit.as_str() {
                "CODEUNITS32" => format!("{type_name}({size} {unit})"),
                _ => format!("{type_name}({size})"),
            },
            // The length is in bytes.
            "DECFLOAT" => format!("DECFLOAT({})", if length == "8" { 16 } else { 34 }),
            _ => type_name.clone(),
        };
        if binary && field.is_some() {
            bail!("'{name}' holds binary data, which cannot be written");
        }
        columns.push(TargetColumn {
            name: shown(&name),
            holds: holds(&type_name, scale, field.map(|f| f.data_type())),
            shown_type: shown_type.clone(),
            required: nulls == "N" && default == "N" && generated.trim().is_empty(),
            not_null: nulls == "N",
            limit: match (type_name.as_str(), unit.as_str()) {
                ("CHARACTER" | "VARCHAR" | "CLOB" | "GRAPHIC" | "VARGRAPHIC" | "DBCLOB", unit) => match unit {
                    "OCTETS" if codepage == "1208" => Limit::text(size.parse().ok(), TextUnit::Bytes),
                    "CODEUNITS16" => Limit::text(size.parse().ok(), TextUnit::Utf16),
                    "CODEUNITS32" => Limit::text(size.parse().ok(), TextUnit::Chars),
                    _ => Limit::None,
                },
                (t, _) => limit(t, length.parse().unwrap_or_default(), scale.unwrap_or_default()),
            },
            generated: generated == "A",
        });
        let digits = scale.map(|s| s as u32).filter(|s| type_name == "TIMESTAMP" && *s < 6);
        kinds.push((name, type_name, shown_type, digits));
    }
    let mut rules = compare_columns(w, input, &columns, same)?;
    let mut targets = Vec::with_capacity(input.fields().len());
    for f in input.fields() {
        let (name, type_name, shown_type, digits) =
            kinds.iter().find(|(n, ..)| same(n, f.name())).context("column disappeared")?.clone();
        targets.push(Target { name: quote_exact(&name), is_key: w.keys.contains(f.name()), type_name, shown_type, digits });
    }
    rules.quoted = targets.iter().map(|t| t.name.clone()).collect();
    let unique = catalog(
            l,
            "SELECT LISTAGG(CAST(c.COLNAME AS VARCHAR(4000)), X'0A') WITHIN GROUP (ORDER BY c.COLSEQ), MAX(i.NULLKEYS), MAX(i.UNIQUERULE) FROM SYSCAT.INDEXES i \
             JOIN SYSCAT.INDEXCOLUSE c ON c.INDSCHEMA = i.INDSCHEMA AND c.INDNAME = i.INDNAME AND c.COLORDER <> 'I' \
             WHERE i.TABSCHEMA = ? AND i.TABNAME = ? AND i.UNIQUERULE IN ('P', 'U') GROUP BY i.INDSCHEMA, i.INDNAME",
            &at,
        )?;
    let mut primary = None;
    let unique: Vec<(Vec<String>, EmptyKeys)> = unique
        .into_iter()
        .filter_map(|r| <[_; 3]>::try_from(r).ok())
        .map(|[cols, empty, rule]| {
            let list: Vec<String> = cols.unwrap_or_default().split('\n').map(String::from).collect();
            if rule.as_deref() == Some("P") {
                primary = Some(list.clone());
            }
            // Without EXCLUDE NULL KEYS, an empty value equals an empty value.
            let empty = if empty.as_deref() == Some("N") { EmptyKeys::AllEmptyDiffer } else { EmptyKeys::Same };
            (list, empty)
        })
        .collect();
    if w.goes_by_key() {
        let is_key = |cols: &[String]| {
            cols.len() == w.keys.len() && w.keys.iter().all(|k| cols.iter().any(|c| same(c, k)))
        };
        if !unique.iter().any(|(c, _)| is_key(c)) {
            let cols: Vec<&str> = targets.iter().filter(|t| t.is_key).map(|t| t.name.as_str()).collect();
            bail!(
                "{} needs a primary key or unique index on exactly ({}), for example: CREATE UNIQUE INDEX ... ON {} ({})",
                w.mode.name(),
                w.keys.join(", "),
                quote_table(&w.table),
                cols.join(", ")
            );
        }
        if targets.iter().any(|t| t.is_key && t.is_text()) {
            let loose = catalog(l, "SELECT 1 FROM SYSIBM.SYSDUMMY1 WHERE 'a' = 'A' OR 'e' = 'é'", &[])?;
            if !loose.is_empty() {
                bail!("this database treats texts such as 'a' and 'A' as the same, so changing rows by a text key could change the wrong row");
            }
        }
    }
    // Preparing also checks what this user may do.
    if !w.mode.changes_rows() || w.goes_by_key() {
        l.prepare(&write_sql(w, &targets))?;
    }
    if w.mode == WriteMode::Truncate {
        l.prepare(&format!("DELETE FROM {}", quote_table(&w.table)))?;
    }
    Ok((targets, rules.with_unique(unique, same).with_primary(primary, same)))
}

/// The statement that writes one row; it is sent with many rows at once.
fn write_sql(w: &TableWrite, targets: &[Target]) -> String {
    let table = quote_table(&w.table);
    let names: Vec<&str> = targets.iter().map(|t| t.name.as_str()).collect();
    if w.mode == WriteMode::Delete {
        let on: Vec<String> = targets.iter().map(|t| format!("{} = {}", t.name, t.cast())).collect();
        return format!("DELETE FROM {table} WHERE {}", on.join(" AND "));
    }
    if !w.mode.changes_rows() {
        return format!("INSERT INTO {table} ({}) VALUES ({})", names.join(", "), vec!["?"; names.len()].join(", "));
    }
    let given: Vec<String> = targets.iter().map(Target::cast).collect();
    let on: Vec<String> = targets.iter().filter(|t| t.is_key).map(|t| format!("t.{0} = l.{0}", t.name)).collect();
    let rest: Vec<&Target> = targets.iter().filter(|t| !t.is_key).collect();
    let mut update = String::new();
    if !rest.is_empty() {
        let set: Vec<String> = rest.iter().map(|t| format!("{0} = l.{0}", t.name)).collect();
        let differs: Vec<String> = rest
            .iter()
            .map(|t| {
                let n = &t.name;
                match t {
                    t if t.is_lob() => format!(
                        "NVL2(t.{n}, 1, 0) <> NVL2(l.{n}, 1, 0) OR DBMS_LOB.COMPARE(t.{n}, l.{n}) <> 0"
                    ),
                    // Blanks at the end do not count in a comparison.
                    t if t.type_name.starts_with("VAR") => {
                        format!("t.{n} IS DISTINCT FROM l.{n} OR LENGTH(t.{n}) <> LENGTH(l.{n})")
                    }
                    _ => format!("t.{n} IS DISTINCT FROM l.{n}"),
                }
            })
            .collect();
        // An update has to count the rows that it finds, also those that stay the same.
        let which = if w.mode == WriteMode::Update { String::new() } else { format!(" AND ({})", differs.join(" OR ")) };
        update = format!(" WHEN MATCHED{which} THEN UPDATE SET {}", set.join(", "));
    }
    let using = format!("MERGE INTO {table} t USING (VALUES ({})) l ({}) ON {}{update}", given.join(", "), names.join(", "), on.join(" AND "));
    if w.mode == WriteMode::Update {
        return using;
    }
    let from: Vec<String> = names.iter().map(|n| format!("l.{n}")).collect();
    format!(
        "{using} WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})",
        names.join(", "),
        from.join(", ")
    )
}

fn write_table(l: &Link, w: &TableWrite, schema: &Schema, batches: Batches) -> Result<Written> {
    l.changed.set(true);
    // The user's own SQL may have changed the table, so look again.
    let (targets, _) = inspect(l, w, schema)?;
    let mut method = String::new();
    if w.mode == WriteMode::Truncate {
        // TRUNCATE cannot be undone here.
        run(l, &format!("DELETE FROM {}", quote_table(&w.table)), &[])?;
        method += "DELETE + ";
    }
    method += match w.mode {
        WriteMode::Merge => "array merge",
        WriteMode::Update => "array UPDATE",
        WriteMode::Delete => "array DELETE",
        _ => "array INSERT",
    };
    let kept: Vec<Option<u32>> = targets.iter().map(|t| t.digits).collect();
    let s = l.prepare(&write_sql(w, &targets))?;
    let (mut rows, mut deleted) = (0, 0);
    let mut missing: Option<Missing> = None;
    for b in batches {
        let b = b?;
        check_fractions(&b, &kept)?;
        let columns = b.columns().iter().zip(&targets).map(|(a, t)| simple(a, t.holds())).collect::<Result<Vec<_>>>()?;
        let mut from = 0;
        while from < b.num_rows() {
            let n = block_rows(&columns, from, b.num_rows() - from);
            let parts: Vec<ArrayRef> = columns.iter().map(|c| c.slice(from, n)).collect();
            let stored = write_block(&s, &parts, &targets, w.mode, n)?;
            deleted += u64::try_from(stored).unwrap_or(0);
            if !w.mode.by_key() && stored != n as Len {
                bail!("sent {n} rows, but the database stored {stored}");
            }
            if w.mode == WriteMode::Update && stored < n as Len {
                let gone = (n as Len - stored) as u64;
                if let Some(m) = &mut missing {
                    m.rows += gone;
                } else {
                    let row = first_missing(n, |r| {
                        let some: Vec<ArrayRef> = parts.iter().map(|c| c.slice(r.start, r.len())).collect();
                        Ok(u64::try_from(write_block(&s, &some, &targets, w.mode, r.len())?).unwrap_or(0))
                    })?;
                    missing = Missing::of(gone, key_of(&b, &w.keys, from + row)?);
                }
            }
            from += n;
        }
        rows += b.num_rows() as u64;
    }
    drop(s);
    if w.mode == WriteMode::Delete {
        rows = deleted;
    }
    Ok(Written { rows, method, missing })
}

/// How many rows to send at once: every text takes as much room as the longest one.
fn block_rows(columns: &[ArrayRef], from: usize, left: usize) -> usize {
    let mut n = left;
    loop {
        let longest = |c: &ArrayRef| {
            c.as_string_opt::<i32>().map_or(0, |s| (from..from + n).map(|r| s.value_length(r) as usize).max().unwrap_or(0))
        };
        let row: usize = columns.iter().map(|c| 16 + 2 * longest(c)).sum();
        if n == 1 || row * n <= BLOCK_BYTES {
            return n;
        }
        n /= 2;
    }
}

fn write_block(s: &Stmt, columns: &[ArrayRef], targets: &[Target], mode: WriteMode, rows: usize) -> Result<Len> {
    let mut buffers = Vec::with_capacity(columns.len());
    for (a, t) in columns.iter().zip(targets) {
        let (buffer, sql_type, size, digits) = parameter(a, t, mode)?;
        buffers.push((buffer, sql_type, size, digits));
    }
    s.set_rows(rows)?;
    for (i, (b, sql_type, size, digits)) in buffers.iter_mut().enumerate() {
        let (c_type, at, width) = b.raw();
        s.bind_parameter(i, c_type, *sql_type, *size, *digits, at, width, b.lengths.as_mut_ptr())?;
    }
    s.execute()?;
    s.changed_rows()
}

/// One column as a parameter: values, type in the database, size and decimals.
fn parameter(a: &ArrayRef, t: &Target, mode: WriteMode) -> Result<(Buffer, i16, usize, i16)> {
    let rows = a.len();
    let lengths: Vec<Len> = (0..rows).map(|r| if a.is_null(r) { NULL } else { 0 }).collect();
    let fixed = |data| Buffer { data, lengths: lengths.clone() };
    Ok(match a.data_type() {
        DataType::Int64 => (fixed(Data::Int(a.as_primitive::<Int64Type>().values().to_vec())), cli::BIGINT, 19, 0),
        DataType::Float64 => (fixed(Data::Float(a.as_primitive::<Float64Type>().values().to_vec())), cli::DOUBLE, 53, 0),
        DataType::Boolean if t.type_name == "SMALLINT" => {
            let v = a.as_boolean();
            (fixed(Data::Int((0..rows).map(|r| v.value(r) as i64).collect())), cli::SMALLINT, 5, 0)
        }
        DataType::Boolean if t.type_name == "BOOLEAN" => {
            let v = a.as_boolean();
            (fixed(Data::Bit((0..rows).map(|r| v.value(r) as u8).collect())), cli::BOOLEAN, 1, 0)
        }
        DataType::Timestamp(_, _) => {
            let times = a.as_primitive::<TimestampMicrosecondType>();
            let mut out = vec![Time::default(); rows];
            for (r, micros) in times.iter().enumerate() {
                if let Some(m) = micros {
                    out[r] = Time::from_micros(m)?;
                }
            }
            match t.type_name.as_str() {
                "DATE" => {
                    let days = out.iter().map(|t| Date { year: t.year, month: t.month, day: t.day }).collect();
                    (fixed(Data::Date(days)), cli::TYPE_DATE, 10, 0)
                }
                _ => (fixed(Data::Time(out)), cli::TYPE_TIMESTAMP, 26, 6),
            }
        }
        DataType::Decimal128(p, scale) => {
            let d = a.as_primitive::<Decimal128Type>();
            let texts: Vec<Option<Cow<str>>> =
                (0..rows).map(|r| d.is_valid(r).then(|| d.value_as_string(r).into())).collect();
            match *p {
                // A DECIMAL has at most 31 digits.
                32.. => (text_buffer(&texts).0, cli::DECFLOAT, 34, 0),
                p => (text_buffer(&texts).0, cli::DECIMAL, p as usize, *scale as i16),
            }
        }
        DataType::Utf8 => {
            let texts: Vec<Option<Cow<str>>> = a.as_string::<i32>().iter().map(|v| v.map(Cow::Borrowed)).collect();
            if mode.by_key() && t.is_key {
                if let Some(v) = texts.iter().flatten().find(|v| v.ends_with(' ')) {
                    bail!("the key '{v}' of {} ends with a blank, but Db2 treats 'a' and 'a ' as the same; trim it first", t.name);
                }
            }
            text_parameter(&texts, t)
        }
        other => bail!("{} cannot hold {other}", t.name),
    })
}

fn text_parameter(texts: &[Option<Cow<str>>], t: &Target) -> (Buffer, i16, usize, i16) {
    let (b, bytes) = text_buffer(texts);
    let sql_type = if t.is_lob() || bytes > LONGEST_VARCHAR { cli::CLOB } else { cli::VARCHAR };
    (b, sql_type, bytes.max(1), 0)
}

impl Time {
    fn from_micros(micros: i64) -> Result<Self> {
        let t = DateTime::from_timestamp_micros(micros).context("timestamp out of range")?.naive_utc();
        let year = i16::try_from(t.year()).ok().filter(|y| (1..=9999).contains(y));
        Ok(Self {
            year: year.with_context(|| format!("the year {} does not fit; Db2 ends at 9999", t.year()))?,
            month: t.month() as u16,
            day: t.day() as u16,
            hour: t.hour() as u16,
            minute: t.minute() as u16,
            second: t.second() as u16,
            nanos: t.nanosecond(),
        })
    }
}
