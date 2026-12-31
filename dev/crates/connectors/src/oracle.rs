//! Reading from and writing to Oracle Database, with Oracle's own driver for Rust. It is part of
//! the program; no Oracle client has to be installed.
//!
//! Oracle has no empty text: it stores NULL instead. That cannot be avoided, so a write reports
//! how many values it happened to, and an empty key stops a merge.

use std::borrow::Cow;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Timelike};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, Float64Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use ir::{ColumnSpec, Connection, FieldType};
use oracledb::{ErrorKind, Metadata, OracleNumber, OracleTimestamp, Row, ToDbValue};

use crate::rules::{EmptyKeys, Limit, TableRules, TextUnit, TimeRange};
use crate::blocking::{Batches, Each, Worker};
use crate::db::{
    check_fractions, compare_columns, create_table, declared_type, exact, simple, BoundSql, Holds, Rows, TableWrite,
    TargetColumn, TypeNames, Value, first_missing, key_of, Missing, WriteMode, Written,
};
use crate::upper::{is_block, quote, quote_exact, same, shown, split, split_table};

/// Plain `NUMBER` columns, such as the result of `sum()`, get this many decimal places.
const OPEN_NUMBER_SCALE: i8 = 10;
const FETCH_ROWS: u32 = 4096;
/// Text longer than this many bytes cannot be compared or cast in every version.
const SHORT_TEXT: usize = 4000;
/// The longest `CHAR`.
const LONGEST_CHAR: usize = 2000;

pub struct Session(Worker<Link>);

/// The connection, on its own thread.
struct Link {
    conn: oracledb::Connection,
    timezone: String,
    /// The server knows the pipeline's time zone.
    knows_timezone: bool,
}

/// A parameter of the declared type, sent as text.
pub(crate) fn placeholder(n: usize, t: &FieldType, value: &str) -> String {
    match t {
        // Like text in quotes: 'ab' then also finds 'ab' in a CHAR(5) column.
        FieldType::String if (1..=LONGEST_CHAR).contains(&value.len()) => {
            format!("CAST(:p{n} AS CHAR({} CHAR))", value.chars().count())
        }
        FieldType::String => format!(":p{n}"),
        FieldType::Int64 | FieldType::Boolean => format!("CAST(:p{n} AS NUMBER(19))"),
        FieldType::Date => format!("TO_DATE(:p{n}, 'YYYY-MM-DD')"),
        FieldType::Timestamp => format!("TO_TIMESTAMP(REPLACE(:p{n}, 'T', ' '), 'YYYY-MM-DD HH24:MI:SS.FF')"),
        FieldType::Decimal { precision, scale } => format!("CAST(:p{n} AS NUMBER({precision}, {scale}))"),
        FieldType::Double => format!("CAST(:p{n} AS BINARY_DOUBLE)"),
    }
}

impl Session {
    pub(crate) async fn connect(c: &Connection, timezone: &str) -> Result<Self> {
        let (c, timezone) = (c.clone(), timezone.to_string());
        Ok(Self(Worker::start(move || Link::open(&c, timezone)).await?))
    }

    pub(crate) async fn run(&mut self, sql: &str) -> Result<()> {
        let sql = sql.to_string();
        self.0.call(move |l| l.run(&sql, &[])).await
    }

    /// One statement, or several without parameters.
    pub(crate) async fn run_bound(&mut self, q: &BoundSql) -> Result<()> {
        let q = q.clone();
        self.0.call(move |l| l.run_bound(&q)).await
    }

    pub(crate) async fn query_columns(&mut self, q: &BoundSql) -> Result<Vec<String>> {
        let q = q.clone();
        self.0.call(move |l| Ok(l.prepare_query(&q.sql)?.out_metadata().iter().map(|m| shown(m.name())).collect())).await
    }

    pub(crate) async fn read_query(
        &mut self,
        q: &BoundSql,
        declared: &[ColumnSpec],
        inside: bool,
        each: impl FnMut(RecordBatch) -> Result<()> + Send,
    ) -> Result<()> {
        let (q, declared) = (q.clone(), declared.to_vec());
        self.0.read(move |l, each| l.read_query(&q, &declared, inside, each), each).await
    }

    pub(crate) async fn check_target(&mut self, w: &TableWrite, input: &Schema) -> Result<TableRules> {
        let (w, input) = (w.clone(), input.clone());
        self.0.call(move |l| l.inspect(&w, &input).map(|(_, rules)| rules).with_context(|| format!("table '{}'", w.table))).await
    }

    pub(crate) async fn write_table(
        &mut self,
        w: &TableWrite,
        schema: &Schema,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<Written> {
        let (w, schema) = (w.clone(), schema.clone());
        self.0.write(move |l, batches| l.write_table(&w, &schema, batches), batches).await
    }
}

/// How an input column is written.
struct Target {
    /// Quoted name.
    name: String,
    is_key: bool,
    /// `data_type` in the catalog.
    data_type: String,
    /// Decimals of a second the column keeps.
    digits: Option<u32>,
}

impl Target {
    fn is_char(&self) -> bool {
        matches!(self.data_type.as_str(), "CHAR" | "NCHAR")
    }

    fn holds(&self) -> Holds {
        holds(&self.data_type, None)
    }

    fn is_lob(&self) -> bool {
        self.data_type.ends_with("CLOB")
    }
}

impl Link {
    fn open(c: &Connection, timezone: String) -> Result<Self> {
        let at = format!("connection '{}' ({}:{}/{})", c.name, c.host, c.port, c.database);
        let (password, missing) = crate::secrets::password(&c.password_env);
        let host = if c.host.contains(':') { format!("[{}]", c.host) } else { c.host.clone() };
        let address = format!("{}://{host}:{}/{}", if c.tls { "tcps" } else { "tcp" }, c.port, c.database);
        let mut config = oracledb::Config::default()
            .set_credentials(&c.user, &password.unwrap_or_default())
            .set_transport_connect_timeout(Some(Duration::from_secs(15)))
            .set_connect_string(&address)
            .map_err(explain)
            .with_context(|| at.clone())?;
        // The driver only looks for certificates in a folder, under this name.
        let wallet = c.ca_file.as_ref().filter(|_| c.tls).map(|f| -> Result<_> {
            let dir = tempfile::tempdir()?;
            std::fs::copy(f, dir.path().join("ewallet.pem")).with_context(|| format!("cannot read ca_file '{f}'"))?;
            Ok(dir)
        });
        let wallet = wallet.transpose()?;
        if let Some(dir) = &wallet {
            config = config.set_wallet_location(dir.path().to_string_lossy());
        }
        let conn = oracledb::connect(config).map_err(|e| {
            let hint = match e.db_error_code() {
                None if c.tls => {
                    "; the connection is encrypted unless tls = false, and Oracle usually has a separate port for that, such as 2484"
                }
                _ => "",
            };
            explain(e).context(format!("{at}{missing}{hint}"))
        })?;
        let mut link = Self { conn, timezone, knows_timezone: false };
        // Conversions must not depend on the language of this machine or the server.
        link.run(
            "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS' \
             NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF' NLS_NUMERIC_CHARACTERS = '.,' \
             NLS_COMP = BINARY NLS_SORT = BINARY",
            &[],
        )?;
        let zone = link.timezone.replace('\'', "''");
        link.knows_timezone = link.run(&format!("ALTER SESSION SET TIME_ZONE = '{zone}'"), &[]).is_ok();
        Ok(link)
    }

    fn run(&mut self, sql: &str, values: &[String]) -> Result<()> {
        let parts = split(sql);
        if parts.len() > 1 && !values.is_empty() {
            bail!("a statement with $parameters must stand alone");
        }
        for (part, head) in parts {
            // A block needs the semicolon that ends every other statement.
            let end = if is_block(&head) && !part.trim_end().ends_with(';') { ";" } else { "" };
            self.conn.execute(&format!("{part}{end}"), &params(values)).map_err(explain)?;
        }
        Ok(())
    }

    fn run_bound(&mut self, q: &BoundSql) -> Result<()> {
        self.run(&q.sql, &q.values).with_context(|| format!("in SQL: {}", q.sql))
    }

    /// Rows of a catalog query.
    fn catalog(&self, sql: &str, values: &[&str]) -> Result<Vec<Row>> {
        let values: Vec<&dyn ToDbValue> = values.iter().map(|v| v as &dyn ToDbValue).collect();
        self.conn.query(sql, &values).map_err(explain)?.map(|r| r.map_err(explain)).collect()
    }

    fn prepare(&self, sql: &str) -> Result<oracledb::Statement> {
        let s = self.conn.statement(sql).map_err(explain)?;
        s.fetch_array_size(FETCH_ROWS).prefetch_rows(FETCH_ROWS).exclude_from_cache().build().map_err(explain)
    }

    fn prepare_query(&self, sql: &str) -> Result<oracledb::Statement> {
        let mut s = self.prepare(sql)?;
        // Checked first, because the server carries out a CREATE or DROP while parsing it.
        if !s.is_query() {
            bail!("only a query can be read");
        }
        s.ensure_fully_parsed().map_err(explain)?;
        Ok(s)
    }

    fn read_query(&mut self, q: &BoundSql, declared: &[ColumnSpec], inside: bool, each: Each) -> Result<()> {
        let text = || format!("in SQL:\n{}", q.sql);
        // One query sees one moment. A read-only transaction would add nothing, and refuses tables
        // that were created a few seconds ago.
        let s = self.prepare_query(&q.sql).with_context(text)?;
        let mut fields = Vec::with_capacity(s.out_metadata().len());
        for m in s.out_metadata() {
            let name = shown(m.name());
            let t = column_type(&name, m, declared.iter().find(|d| d.name == name))?;
            fields.push(Field::new(name, t, true));
        }
        let types: Vec<DataType> = fields.iter().map(|f| f.data_type().clone()).collect();
        let sources: Vec<Source> = s.out_metadata().iter().map(source).collect();
        let zone: chrono_tz::Tz = match self.timezone.parse() {
            Ok(z) => z,
            Err(_) if !sources.contains(&Source::Time) => chrono_tz::UTC,
            Err(_) => bail!("the time zone '{}' is not known", self.timezone),
        };
        let mut rows = Rows::new(fields, declared, each)?;
        // A new statement: after only parsing it, this driver cannot fetch CLOB columns (ORA-01002).
        drop(s);
        for row in self.prepare(&q.sql)?.query(&params(&q.values)).map_err(explain).with_context(text)? {
            let row = row.map_err(explain)?;
            for (i, t) in types.iter().enumerate() {
                let v = value(&row, i, sources[i], t, zone)
                    .with_context(|| format!("column '{}'", rows.schema.field(i).name()))?;
                rows.push(v)?;
            }
        }
        rows.finish()?;
        if !inside {
            self.run("ROLLBACK", &[])?;
        }
        Ok(())
    }

    fn inspect(&mut self, w: &TableWrite, input: &Schema) -> Result<(Vec<Target>, TableRules)> {
        let (schema, table) = split_table(&w.table);
        let schema = match schema {
            Some(s) => s,
            None => text(&self.catalog("SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM DUAL", &[])?[0], 0)?,
        };
        let (owner, table) = self.find_table(&schema, &table)?.with_context(|| {
            let example = create_table(w, input, &TYPES, quote);
            format!("does not exist, or this user cannot see it. A table for this data:\n{example}")
        })?;
        let at = [owner.as_str(), table.as_str()];

        let always = self.catalog(
            "SELECT column_name FROM all_tab_identity_cols WHERE owner = :1 AND table_name = :2 AND generation_type = 'ALWAYS'",
            &at,
        )?;
        let always = always.iter().map(|r| text(r, 0)).collect::<Result<Vec<_>>>()?;
        let mut sets = [String::new(), String::new()];
        for r in self.catalog("SELECT parameter, value FROM nls_database_parameters WHERE parameter LIKE 'NLS%CHARACTERSET'", &[])? {
            sets[(text(&r, 0)? == "NLS_NCHAR_CHARACTERSET") as usize] = text(&r, 1)?;
        }
        let [charset, national] = &sets;
        let mut columns = Vec::new();
        let mut kinds = Vec::new();
        for r in self.catalog(
            "SELECT column_name, data_type, data_precision, data_scale, nullable, \
                    CASE WHEN default_length > 0 THEN 'Y' ELSE 'N' END, virtual_column, char_length, char_used \
             FROM all_tab_cols WHERE owner = :1 AND table_name = :2 AND hidden_column = 'NO' ORDER BY column_id",
            &at,
        )? {
            let name = text(&r, 0)?;
            let data_type = text(&r, 1)?;
            let number = |i: usize| r.get::<Option<i64>>(i).map_err(explain);
            let (precision, scale, length) = (number(2)?, number(3)?, number(7)?);
            let in_chars = r.get::<Option<String>>(8).map_err(explain)?.as_deref() == Some("C");
            let field = input.fields().iter().find(|f| same(f.name(), &name));
            let holds = match field.map(|f| f.data_type()) {
                // The usual way to keep true and false before Oracle 23.
                Some(DataType::Boolean) if (precision, scale) == (Some(1), Some(0)) => Holds::Bool,
                _ => holds(&data_type, scale),
            };
            columns.push(TargetColumn {
                holds,
                shown_type: match (data_type.as_str(), precision, scale) {
                    ("NUMBER", Some(p), Some(s)) => format!("NUMBER({p}, {s})"),
                    ("CHAR" | "NCHAR" | "VARCHAR2" | "NVARCHAR2", ..) => {
                        let unit = if in_chars && !data_type.starts_with('N') { " CHAR" } else { "" };
                        format!("{data_type}({}{unit})", length.unwrap_or_default())
                    }
                    _ => data_type.clone(),
                },
                required: text(&r, 4)? == "N" && text(&r, 5)? == "N",
                not_null: text(&r, 4)? == "N",
                limit: match data_type.as_str() {
                    "NCHAR" | "NVARCHAR2" if national == "AL16UTF16" => Limit::text(length.map(|l| l as usize), TextUnit::Utf16),
                    // Characters outside other character sets have no certain length.
                    "CHAR" | "VARCHAR2" if charset == "AL32UTF8" => {
                        Limit::text(length.map(|l| l as usize), if in_chars { TextUnit::Chars } else { TextUnit::Bytes })
                    }
                    t => limit(t, precision, scale),
                },
                generated: text(&r, 6)? == "YES" || always.contains(&name),
                name: shown(&name),
            });
            let digits = match data_type.as_str() {
                "DATE" => Some(0),
                t if t.starts_with("TIMESTAMP") => scale.map(|s| s as u32).filter(|s| *s < 6),
                _ => None,
            };
            kinds.push((name, data_type, digits));
        }
        let mut rules = compare_columns(w, input, &columns, same)?;
        rules.empty_is_null = true;
        let mut targets = Vec::with_capacity(input.fields().len());
        for f in input.fields() {
            let (name, data_type, digits) =
                kinds.iter().find(|(n, ..)| same(n, f.name())).context("column disappeared")?.clone();
            if data_type.ends_with("TIME ZONE") && !self.knows_timezone {
                bail!("column '{name}' is a time with a zone, but the server does not know the time zone '{}'", self.timezone);
            }
            targets.push(Target { name: quote_exact(&name), is_key: w.keys.contains(f.name()), data_type, digits });
        }
        rules.quoted = targets.iter().map(|t| t.name.clone()).collect();
        let unique = self.catalog(
                "SELECT LISTAGG(c.column_name, CHR(10)) WITHIN GROUP (ORDER BY c.column_position), 'I' \
                 FROM all_indexes i JOIN all_ind_columns c ON c.index_owner = i.owner AND c.index_name = i.index_name \
                 WHERE i.table_owner = :1 AND i.table_name = :2 AND i.uniqueness = 'UNIQUE' GROUP BY i.owner, i.index_name \
                 UNION ALL \
                 SELECT LISTAGG(c.column_name, CHR(10)) WITHIN GROUP (ORDER BY c.position), MAX(k.constraint_type) \
                 FROM all_constraints k JOIN all_cons_columns c ON c.owner = k.owner AND c.constraint_name = k.constraint_name \
                 WHERE k.owner = :1 AND k.table_name = :2 AND k.constraint_type IN ('P', 'U') AND k.status = 'ENABLED' \
                 GROUP BY k.owner, k.constraint_name",
                &[at[0], at[1], at[0], at[1]],
            )?;
        let mut primary = None;
        for r in &unique {
            if text(r, 1)? == "P" {
                primary = Some(text(r, 0)?.split('\n').map(String::from).collect());
            }
        }
        let unique = unique
            .iter()
            .map(|r| Ok(text(r, 0)?.split('\n').map(String::from).collect()))
            .collect::<Result<Vec<Vec<String>>>>()?;
        if w.goes_by_key() {
            let is_key = |cols: &Vec<String>| cols.len() == w.keys.len() && w.keys.iter().all(|k| cols.iter().any(|c| same(c, k)));
            if !unique.iter().any(is_key) {
                let cols: Vec<&str> = targets.iter().filter(|t| t.is_key).map(|t| t.name.as_str()).collect();
                bail!(
                    "{} needs a primary key or unique index on exactly ({}), for example: ALTER TABLE {} ADD UNIQUE ({})",
                    w.mode.name(),
                    w.keys.join(", "),
                    quote_table(&w.table),
                    cols.join(", ")
                );
            }
        }
        // Parsing also checks what this user may do.
        let mut statements = Vec::new();
        if !w.mode.changes_rows() || w.goes_by_key() {
            statements.push(write_sql(w, &targets));
        }
        if w.mode == WriteMode::Truncate {
            statements.push(format!("DELETE FROM {}", quote_table(&w.table)));
        }
        for sql in statements {
            self.prepare(&sql)?.ensure_fully_parsed().map_err(explain)?;
        }
        Ok((targets, rules.with_unique(unique.into_iter().map(|c| (c, EmptyKeys::AllEmptyDiffer)), same).with_primary(primary, same)))
    }

    /// Owner and name of the table, also behind a synonym.
    fn find_table(&self, schema: &str, table: &str) -> Result<Option<(String, String)>> {
        let mut at = (schema.to_string(), table.to_string());
        for _ in 0..5 {
            let kinds = self.catalog(
                "SELECT object_type FROM all_objects WHERE owner = :1 AND object_name = :2 \
                 AND object_type IN ('TABLE', 'VIEW', 'MATERIALIZED VIEW')",
                &[&at.0, &at.1],
            )?;
            let kinds = kinds.iter().map(|r| text(r, 0)).collect::<Result<Vec<_>>>()?;
            if let Some(other) = kinds.iter().find(|k| *k != "TABLE") {
                bail!("is a {}; write to the table behind it", other.to_ascii_lowercase());
            }
            if !kinds.is_empty() {
                return Ok(Some(at));
            }
            let next = self.catalog(
                "SELECT table_owner, table_name, db_link FROM all_synonyms WHERE owner IN (:1, 'PUBLIC') AND synonym_name = :2 \
                 ORDER BY CASE owner WHEN 'PUBLIC' THEN 1 ELSE 0 END",
                &[&at.0, &at.1],
            )?;
            let Some(r) = next.first() else { return Ok(None) };
            if r.get::<Option<String>>(2).map_err(explain)?.is_some() {
                bail!("is in another database; connect to that one");
            }
            at = (text(r, 0)?, text(r, 1)?);
        }
        Ok(None)
    }

    fn write_table(&mut self, w: &TableWrite, schema: &Schema, batches: Batches) -> Result<Written> {
        // The user's own SQL may have changed the table, so look again.
        let (targets, _) = self.inspect(w, schema)?;
        let table = quote_table(&w.table);
        let mut method = String::new();
        if w.mode == WriteMode::Truncate {
            // TRUNCATE cannot be undone here: it ends the transaction.
            self.run(&format!("DELETE FROM {table}"), &[])?;
            method += "DELETE + ";
        }
        method += match w.mode {
            WriteMode::Merge => "array merge",
            WriteMode::Update => "array UPDATE",
            WriteMode::Delete => "array DELETE",
            _ => "array INSERT",
        };
        let kept: Vec<Option<u32>> = targets.iter().map(|t| t.digits).collect();
        let sql = write_sql(w, &targets);
        let mut s = self.prepare(&sql)?;
        let (mut rows, mut empty) = (0u64, 0u64);
        let mut missing: Option<Missing> = None;
        for b in batches {
            let b = b?;
            if b.num_rows() == 0 {
                continue;
            }
            check_fractions(&b, &kept)?;
            let arrays = b.columns().iter().zip(&targets).map(|(a, t)| simple(a, t.holds())).collect::<Result<Vec<_>>>()?;
            let mut cells = Vec::with_capacity(arrays.len());
            // Long texts that a merge cannot take: column, row.
            let mut long = Vec::new();
            for (i, (a, t)) in arrays.iter().zip(&targets).enumerate() {
                let c = Cells::new(a, t)?;
                if let Cells::Text(texts) = &c {
                    empty += check_texts(texts, t, w.mode)?;
                    if w.mode.changes_rows() && t.is_lob() {
                        let is_long = |v: &Option<&str>| v.is_some_and(|v| v.len() > SHORT_TEXT);
                        long.extend(texts.iter().enumerate().filter(|(_, v)| is_long(v)).map(|(r, _)| (i, r)));
                    }
                }
                cells.push(c);
            }
            let full = &cells;
            let short: Vec<Short> = full.iter().enumerate().map(|(i, c)| c.without(&long, i)).collect();
            let flat: Vec<&dyn ToDbValue> =
                (0..b.num_rows()).flat_map(|r| short.iter().map(move |c| c.at(r))).collect();
            let list: Vec<&[&dyn ToDbValue]> = flat.chunks(short.len()).collect();
            let done = s.execute_batch(list.as_slice()).map_err(explain)?;
            if w.mode == WriteMode::Delete {
                rows += done.rows_affected();
                continue;
            }
            if w.mode == WriteMode::Update && done.rows_affected() < b.num_rows() as u64 {
                let n = b.num_rows() as u64 - done.rows_affected();
                if let Some(m) = &mut missing {
                    m.rows += n;
                } else {
                    let row = first_missing(b.num_rows(), |r| Ok(s.execute_batch(&list[r]).map_err(explain)?.rows_affected()))?;
                    missing = Missing::of(n, key_of(&b, &w.keys, row)?);
                }
            }
            if !w.mode.changes_rows() && done.rows_affected() != b.num_rows() as u64 {
                bail!("sent {} rows, but the database stored {}", b.num_rows(), done.rows_affected());
            }
            for (i, r) in long {
                let keys = targets.iter().zip(full).filter(|(t, _)| t.is_key);
                let on: Vec<String> = keys.clone().enumerate().map(|(n, (t, _))| key_equals(t, "", &format!(":k{n}"))).collect();
                let mut values = vec![full[i].at(r)];
                values.extend(keys.map(|(_, c)| c.at(r)));
                let sql = format!("UPDATE {table} SET {} = :v WHERE {}", targets[i].name, on.join(" AND "));
                self.conn.execute(&sql, &values).map_err(explain)?;
            }
            rows += b.num_rows() as u64;
        }
        if empty > 0 {
            method += &format!("; {empty} empty texts became NULL, because Oracle has no empty text");
        }
        Ok(Written { rows, method, missing })
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        let _ = self.conn.rollback();
    }
}

fn quote_table(name: &str) -> String {
    name.split('.').map(quote).collect::<Vec<_>>().join(".")
}

/// The statement that writes one row; it is sent with many rows at once.
fn write_sql(w: &TableWrite, targets: &[Target]) -> String {
    let table = quote_table(&w.table);
    let names: Vec<&str> = targets.iter().map(|t| t.name.as_str()).collect();
    if w.mode == WriteMode::Delete {
        let given = |i: usize, t: &Target| match t.data_type.as_str() {
            "DATE" => format!("CAST(:{} AS DATE)", i + 1),
            _ => format!(":{}", i + 1),
        };
        let on: Vec<String> = targets.iter().enumerate().map(|(i, t)| key_equals(t, "", &given(i, t))).collect();
        return format!("DELETE FROM {table} WHERE {}", on.join(" AND "));
    }
    if !w.mode.changes_rows() {
        let marks: Vec<String> = (1..=targets.len()).map(|i| format!(":{i}")).collect();
        return format!("INSERT INTO {table} ({}) VALUES ({})", names.join(", "), marks.join(", "));
    }
    let given: Vec<String> = targets
        .iter()
        .enumerate()
        .map(|(i, t)| match t.data_type.as_str() {
            // Compared as another type, a key would not use its index.
            "DATE" => format!("CAST(:{} AS DATE) AS {}", i + 1, t.name),
            _ => format!(":{} AS {}", i + 1, t.name),
        })
        .collect();
    let on: Vec<String> =
        targets.iter().filter(|t| t.is_key).map(|t| key_equals(t, "t.", &format!("l.{}", t.name))).collect();
    let mut update = String::new();
    let rest: Vec<&Target> = targets.iter().filter(|t| !t.is_key).collect();
    if !rest.is_empty() {
        let set: Vec<String> = rest.iter().map(|t| format!("t.{0} = l.{0}", t.name)).collect();
        let differs: Vec<String> = rest
            .iter()
            .map(|t| match t.name.as_str() {
                n if t.is_lob() => format!(
                    "DECODE(NVL2(t.{n}, 1, 0), NVL2(l.{n}, 1, 0), 0, 1) = 1 OR DBMS_LOB.COMPARE(t.{n}, TO_CLOB(l.{n})) <> 0"
                ),
                n if t.is_char() => format!("DECODE(RTRIM(t.{n}), RTRIM(l.{n}), 0, 1) = 1"),
                n => format!("DECODE(t.{n}, l.{n}, 0, 1) = 1"),
            })
            .collect();
        update = format!(" WHEN MATCHED THEN UPDATE SET {}", set.join(", "));
        // An update has to count the rows that it finds, also those that stay the same.
        if w.mode == WriteMode::Merge {
            update += &format!(" WHERE {}", differs.join(" OR "));
        }
    }
    let using = format!("MERGE INTO {table} t USING (SELECT {} FROM DUAL) l ON ({}){update}", given.join(", "), on.join(" AND "));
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

/// CHAR columns are filled up with blanks, which only another CHAR ignores.
fn key_equals(t: &Target, table: &str, given: &str) -> String {
    match t.is_char() {
        // The longest of each type; the server fills the shorter side up with blanks.
        true if t.data_type == "NCHAR" => format!("{table}{} = CAST({given} AS NCHAR({}))", t.name, LONGEST_CHAR / 2),
        true => format!("{table}{} = CAST({given} AS CHAR({LONGEST_CHAR}))", t.name),
        false => format!("{table}{} = {given}", t.name),
    }
}

/// Counts empty texts; stops at what would be changed without a word.
fn check_texts(texts: &[Option<&str>], t: &Target, mode: WriteMode) -> Result<u64> {
    let mut empty = 0;
    for v in texts.iter().flatten() {
        empty += v.is_empty() as u64;
        if !mode.by_key() || !t.is_key {
            continue;
        }
        if v.is_empty() {
            bail!("NULL_KEYS: the key {} is an empty text, which Oracle stores as NULL, so no row of the table is found by it", t.name);
        }
        if t.is_char() && (v.ends_with(' ') || v.len() > LONGEST_CHAR) {
            bail!("the key {} is a {} column, where 'a' and 'a ' are the same; trim the input's '{v}' first", t.name, t.data_type);
        }
    }
    Ok(empty)
}

/// One input column in the form the driver sends.
enum Cells<'a> {
    Text(Vec<Option<&'a str>>),
    Int(Vec<Option<i64>>),
    Number(Vec<Option<OracleNumber>>),
    Float(Vec<Option<f64>>),
    Time(Vec<Option<OracleTimestamp>>),
    Bool(Vec<Option<bool>>),
}

impl<'a> Cells<'a> {
    fn new(a: &'a dyn Array, t: &Target) -> Result<Self> {
        Ok(match a.data_type() {
            DataType::Utf8 => Self::Text(a.as_string::<i32>().iter().collect()),
            DataType::Int64 => Self::Int(a.as_primitive::<Int64Type>().iter().collect()),
            DataType::Float64 => Self::Float(a.as_primitive::<Float64Type>().iter().collect()),
            DataType::Boolean if t.data_type == "BOOLEAN" => Self::Bool(a.as_boolean().iter().collect()),
            DataType::Boolean if t.data_type == "NUMBER" => {
                Self::Int(a.as_boolean().iter().map(|v| v.map(|v| v as i64)).collect())
            }
            DataType::Decimal128(_, _) => {
                let d = a.as_primitive::<Decimal128Type>();
                let number = |r| d.value_as_string(r).parse::<OracleNumber>().map_err(explain);
                Self::Number((0..d.len()).map(|r| d.is_valid(r).then(|| number(r)).transpose()).collect::<Result<_>>()?)
            }
            DataType::Timestamp(_, _) => {
                let times = a.as_primitive::<TimestampMicrosecondType>().iter();
                Self::Time(times.map(|v| v.map(timestamp).transpose()).collect::<Result<_>>()?)
            }
            other => bail!("{} cannot hold {other}", t.name),
        })
    }

    fn at(&self, r: usize) -> &dyn ToDbValue {
        match self {
            Self::Text(v) => &v[r],
            Self::Int(v) => &v[r],
            Self::Number(v) => &v[r],
            Self::Float(v) => &v[r],
            Self::Time(v) => &v[r],
            Self::Bool(v) => &v[r],
        }
    }

    /// The same with something short in place of the long texts of this column.
    fn without<'b>(&'b self, long: &[(usize, usize)], column: usize) -> Short<'b, 'a> {
        match self {
            Self::Text(v) if long.iter().any(|(c, _)| *c == column) => {
                let mut v = v.clone();
                for (_, r) in long.iter().filter(|(c, _)| *c == column) {
                    v[*r] = Some("-");
                }
                Short::Changed(Self::Text(v))
            }
            _ => Short::Same(self),
        }
    }
}

enum Short<'b, 'a> {
    Same(&'b Cells<'a>),
    Changed(Cells<'a>),
}

impl Short<'_, '_> {
    fn at(&self, r: usize) -> &dyn ToDbValue {
        match self {
            Self::Same(c) => c.at(r),
            Self::Changed(c) => c.at(r),
        }
    }
}

fn timestamp(micros: i64) -> Result<OracleTimestamp> {
    let t = DateTime::from_timestamp_micros(micros).context("timestamp out of range")?.naive_utc();
    let year = i16::try_from(t.year()).ok().filter(|y| (1..=9999).contains(y));
    let year = year.with_context(|| format!("the year {} does not fit; Oracle ends at 9999", t.year()))?;
    let (month, day, hour) = (t.month() as u8, t.day() as u8, t.hour() as u8);
    OracleTimestamp::new_timestamp(year, month, day, hour, t.minute() as u8, t.second() as u8, t.nanosecond()).map_err(explain)
}

fn params(values: &[String]) -> Vec<&dyn ToDbValue> {
    values.iter().map(|v| v as &dyn ToDbValue).collect()
}

fn text(r: &Row, i: usize) -> Result<String> {
    Ok(r.get::<Option<String>>(i).map_err(explain)?.unwrap_or_default())
}

fn explain(e: oracledb::Error) -> anyhow::Error {
    match e.kind() {
        // Without the link to the manual.
        ErrorKind::DbError(d) => anyhow!("{}", d.message()),
        _ => anyhow::Error::new(e),
    }
}

const TYPES: TypeNames = TypeNames {
    boolean: "NUMBER(1)",
    date: "DATE",
    timestamp: "TIMESTAMP(6)",
    decimal: "NUMBER",
    integer: "NUMBER(19)",
    float: "BINARY_DOUBLE",
    text: "VARCHAR2(4000)",
    key_text: "VARCHAR2(255 CHAR)",
    options: "",
};

fn holds(t: &str, scale: Option<i64>) -> Holds {
    match t {
        "CHAR" | "NCHAR" | "VARCHAR2" | "NVARCHAR2" | "CLOB" | "NCLOB" | "LONG" => Holds::Text,
        // With a negative scale the server rounds whole numbers.
        "NUMBER" if scale.is_some_and(|s| s < 0) => Holds::Other,
        "NUMBER" => Holds::Decimal(scale.map(|s| s as i32)),
        "FLOAT" | "BINARY_FLOAT" | "BINARY_DOUBLE" => Holds::Float,
        "DATE" => Holds::Timestamp,
        "BOOLEAN" => Holds::Bool,
        t if t.starts_with("TIMESTAMP") => Holds::Timestamp,
        _ => Holds::Other,
    }
}

/// What fits a column that is not text.
fn limit(t: &str, precision: Option<i64>, scale: Option<i64>) -> Limit {
    let days = |r: TimeRange| Limit::Time(r.between((-4712, 1, 1), (9999, 12, 31)));
    match t {
        // An INTEGER has a scale only.
        "NUMBER" => match scale {
            Some(s) if s >= 0 => Limit::Amount { digits: precision.unwrap_or(38) as i32 - s as i32, negative: true },
            _ => Limit::None,
        },
        "FLOAT" => Limit::Float { max: 9.9e125, special: false },
        "BINARY_FLOAT" => Limit::Float { max: f32::MAX as f64, special: true },
        "DATE" => days(TimeRange::digits(0)),
        t if t.starts_with("TIMESTAMP") => days(TimeRange::digits(scale.unwrap_or(6) as u32)),
        _ => Limit::None,
    }
}

/// What the driver returns for a column.
#[derive(Clone, Copy, PartialEq)]
enum Source {
    Number,
    Float,
    Double,
    Time,
    Bool,
    /// Filled up with blanks.
    Char,
    Text,
}

fn source(m: &Metadata) -> Source {
    let t = m.data_type();
    match t.split('(').next().unwrap_or_default() {
        "NUMBER" | "FLOAT" => Source::Number,
        "BINARY_FLOAT" => Source::Float,
        "BINARY_DOUBLE" => Source::Double,
        "BOOLEAN" => Source::Bool,
        "CHAR" | "NCHAR" => Source::Char,
        "DATE" => Source::Time,
        t if t.starts_with("TIMESTAMP") => Source::Time,
        _ => Source::Text,
    }
}

/// Arrow type of a result column.
fn column_type(name: &str, m: &Metadata, spec: Option<&ColumnSpec>) -> Result<DataType> {
    let shown_type = m.data_type();
    let base = shown_type.split('(').next().unwrap_or_default();
    let (p, s) = (m.precision() as i32, m.scale() as i32);
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let natural = match source(m) {
        Source::Float | Source::Double => DataType::Float64,
        Source::Bool => DataType::Boolean,
        Source::Time if base == "DATE" && spec.is_some_and(|s| s.field_type == FieldType::Date) => {
            return Ok(DataType::Date32);
        }
        Source::Time => timestamp,
        // FLOAT counts binary digits.
        Source::Number if base == "FLOAT" => DataType::Float64,
        Source::Number if p == 0 => DataType::Decimal128(38, OPEN_NUMBER_SCALE),
        Source::Number if s <= 0 && p - s <= 18 => DataType::Int64,
        Source::Number if s <= 0 => DataType::Decimal128((p - s).min(38) as u8, 0),
        Source::Number if s <= 38 => DataType::Decimal128(p.max(s) as u8, s as i8),
        Source::Number => bail!("column '{name}' has {s} decimal places; cast it in the SQL"),
        Source::Char => DataType::Utf8,
        Source::Text if ["VARCHAR2", "NVARCHAR2", "LONG", "CLOB", "NCLOB", "ROWID", "UROWID"].contains(&base)
            || base.starts_with("LONG") && !base.contains("RAW") => DataType::Utf8,
        Source::Text => {
            bail!("column '{name}' is {shown_type}; convert it in the SQL, for example with TO_CHAR({name}) or RAWTOHEX({name})")
        }
    };
    if let (Some(FieldType::Decimal { precision, scale }), Source::Number) = (spec.map(|s| &s.field_type), source(m)) {
        return Ok(DataType::Decimal128(*precision, *scale));
    }
    // Plain NUMBER is often used for whole numbers; each value is checked.
    if spec.is_some_and(|s| s.field_type == FieldType::Int64) && source(m) == Source::Number {
        return Ok(DataType::Int64);
    }
    declared_type(name, natural, spec, p == 1 && s == 0)
}

fn value<'a>(row: &'a Row, i: usize, source: Source, t: &DataType, zone: chrono_tz::Tz) -> Result<Value<'a>> {
    fn get<'a, T: oracledb::FromDbValue<'a>>(row: &'a Row, i: usize) -> Result<Option<T>> {
        row.get::<Option<T>>(i).map_err(explain)
    }
    let float = |f: f64| match t {
        DataType::Float64 => Value::Float(f),
        _ => Value::Text(f.to_string().into()),
    };
    Ok(match source {
        Source::Text => get::<&str>(row, i)?.map_or(Value::Null, |s| Value::Text(Cow::Borrowed(s))),
        Source::Char => get::<&str>(row, i)?.map_or(Value::Null, |s| Value::Text(Cow::Borrowed(s.trim_end_matches(' ')))),
        Source::Float => get::<f32>(row, i)?.map_or(Value::Null, |f| float(f as f64)),
        Source::Double => get::<f64>(row, i)?.map_or(Value::Null, float),
        Source::Bool => match (get::<bool>(row, i)?, t) {
            (None, _) => Value::Null,
            (Some(b), DataType::Boolean) => Value::Bool(b),
            (Some(b), _) => Value::Text(b.to_string().into()),
        },
        Source::Number => {
            let Some(n) = get::<OracleNumber>(row, i)? else { return Ok(Value::Null) };
            let n = n.to_string();
            match t {
                DataType::Int64 => Value::Int(
                    i64::try_from(exact(&n, 38, 0).with_context(|| format!("{n} is not a whole number"))?)
                        .context("number does not fit in 64 bits")?,
                ),
                DataType::Decimal128(p, s) => Value::Decimal(exact(&n, *p, *s)?),
                DataType::Float64 => Value::Float(n.parse()?),
                DataType::Boolean if n == "0" || n == "1" => Value::Bool(n == "1"),
                DataType::Boolean => bail!("{n} is neither true (1) nor false (0)"),
                _ => Value::Text(n.into()),
            }
        }
        Source::Time => {
            let Some(v) = get::<OracleTimestamp>(row, i)? else { return Ok(Value::Null) };
            let at = local(&v, zone)?;
            match t {
                DataType::Date32 if at.time() != Default::default() => {
                    bail!("{at} has a time of day; declare the column as timestamp, or cut it with TRUNC in the SQL")
                }
                DataType::Date32 => Value::Date(at.date().num_days_from_ce() - 719_163),
                DataType::Timestamp(_, _) => Value::Time(at.and_utc().timestamp_micros()),
                _ if at.time() == Default::default() => Value::Text(at.format("%Y-%m-%d").to_string().into()),
                _ => Value::Text(at.format("%Y-%m-%d %H:%M:%S%.f").to_string().into()),
            }
        }
    })
}

/// A time with a zone arrives as UTC.
fn local(v: &OracleTimestamp, zone: chrono_tz::Tz) -> Result<NaiveDateTime> {
    if !v.nanoseconds().is_multiple_of(1000) {
        bail!("{v} is more exact than a microsecond; use CAST(... AS TIMESTAMP(6)) in the SQL");
    }
    let at = NaiveDate::from_ymd_opt(v.year() as i32, v.month() as u32, v.day() as u32)
        .and_then(|d| d.and_hms_nano_opt(v.hour() as u32, v.minute() as u32, v.second() as u32, v.nanoseconds()))
        .with_context(|| format!("{v} is not a date"))?;
    Ok(if v.is_utc() { at.and_utc().with_timezone(&zone).naive_local() } else { at })
}
