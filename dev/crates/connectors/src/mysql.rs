//! Reading from and writing to MySQL and MariaDB.
//!
//! Left to itself, MySQL turns a load error into a warning and stores something else. Every load is
//! therefore checked for warnings, and a run with any of them stops.

use std::borrow::Cow;

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use chrono::{Datelike, NaiveDate, Offset, TimeZone};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit, TimestampMicrosecondType};
use futures::StreamExt;
use ir::{ColumnSpec, Connection, FieldType};
use mysql_async::consts::{ColumnFlags, ColumnType};
use mysql_async::prelude::Queryable;
use mysql_async::{Column, Conn, OptsBuilder, Params, Row, SslOpts, Value as Raw};

use crate::rules::{Charset, EmptyKeys, Limit, TableRules, TextUnit, TimeRange};
use crate::db::{
    compare_columns, create_table, declared_type, exact, tab_text, BoundSql, Holds, Rows, TableWrite, TargetColumn, TypeNames, Value,
    Missing, WriteMode, Written,
};

const LOAD: &str = "_clearpipe_load";
const CHUNK_BYTES: usize = 1 << 20;

pub struct Session {
    conn: Conn,
    /// The server accepts `LOAD DATA LOCAL`.
    may_load: bool,
    /// Why times with a zone cannot be converted, if they cannot.
    no_timezone: Option<String>,
}

pub(crate) fn quote(ident: &str) -> String {
    format!("`{}`", ident.replace('`', "``"))
}

fn quote_table(name: &str) -> String {
    name.split('.').map(quote).collect::<Vec<_>>().join(".")
}

pub(crate) fn select_all(table: &str) -> String {
    format!("SELECT * FROM {}", quote_table(table))
}

/// A parameter of the declared type, sent as text.
pub(crate) fn placeholder(t: &FieldType) -> String {
    match t {
        // A cast would bring a collation of its own into comparisons.
        FieldType::String => "?".to_string(),
        FieldType::Int64 | FieldType::Boolean => "CAST(? AS SIGNED)".to_string(),
        FieldType::Date => "CAST(? AS DATE)".to_string(),
        FieldType::Timestamp => "CAST(? AS DATETIME(6))".to_string(),
        FieldType::Decimal { precision, scale } => format!("CAST(? AS DECIMAL({precision}, {scale}))"),
        // Older servers have no CAST to DOUBLE.
        FieldType::Double => "(? + 0e0)".to_string(),
    }
}

fn values(q: &BoundSql) -> Params {
    if q.values.is_empty() {
        return Params::Empty;
    }
    Params::Positional(q.values.iter().map(|v| Raw::Bytes(v.clone().into_bytes())).collect())
}

fn same(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

impl Session {
    pub(crate) async fn connect(c: &Connection, timezone: &str) -> Result<Self> {
        let at = format!("connection '{}' ({}:{}/{})", c.name, c.host, c.port, c.database);
        let (password, missing) = crate::secrets::password(&c.password_env);
        let mut opts = OptsBuilder::default()
            .ip_or_hostname(c.host.clone())
            .tcp_port(c.port)
            .user(Some(c.user.clone()))
            .pass(password)
            .db_name(Some(c.database.clone()))
            // Otherwise a server on this machine is asked for its socket file.
            .prefer_socket(false);
        if c.host.starts_with('/') {
            opts = opts.socket(Some(c.host.clone()));
        }
        if c.tls {
            let mut ssl = SslOpts::default();
            if let Some(f) = &c.ca_file {
                ssl = ssl.with_root_certs(vec![std::path::PathBuf::from(f).into()]);
            }
            opts = opts.ssl_opts(Some(ssl));
        }
        let connecting = tokio::time::timeout(std::time::Duration::from_secs(15), Conn::new(opts));
        let mut conn = connecting
            .await
            .map_err(|_| anyhow!("no answer within 15 seconds"))
            .and_then(|r| r.map_err(explain))
            .with_context(|| format!("{at}{missing}"))?;
        // Strict for every engine, whatever the server's default.
        conn.query_drop("SET SESSION sql_mode = CONCAT(@@sql_mode, ',STRICT_ALL_TABLES'), NAMES utf8mb4")
            .await
            .map_err(explain)?;
        let may_load: Option<Option<i64>> = conn.query_first("SELECT @@local_infile").await.map_err(explain)?;
        let no_timezone = set_timezone(&mut conn, timezone).await?;
        Ok(Self { conn, may_load: may_load.flatten() == Some(1), no_timezone })
    }

    pub(crate) async fn run(&mut self, sql: &str) -> Result<()> {
        self.conn.query_drop(sql).await.map_err(explain)
    }

    pub(crate) async fn run_bound(&mut self, q: &BoundSql) -> Result<()> {
        let done = if q.values.is_empty() {
            self.conn.query_drop(&q.sql).await
        } else {
            self.conn.exec_drop(&q.sql, values(q)).await
        };
        done.map_err(explain).with_context(|| format!("in SQL: {}", q.sql))
    }

    /// Every statement sees what others have committed by then. With one view for the whole
    /// transaction, MariaDB refuses to change a row that somebody else has changed since (error
    /// 1020), and new keys lock the gaps around them.
    pub(crate) async fn begin(&mut self) -> Result<()> {
        // Such a server cannot write its log with this level.
        let old_log: Option<Option<bool>> =
            self.conn.query_first("SELECT @@log_bin AND @@binlog_format = 'STATEMENT'").await.unwrap_or_default();
        if old_log.flatten() != Some(true) {
            self.run("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED").await?;
        }
        self.run("SET autocommit = 0").await
    }

    pub(crate) async fn query_columns(&mut self, q: &BoundSql) -> Result<Vec<String>> {
        let s = self.conn.prep(&q.sql).await.map_err(explain)?;
        Ok(s.columns().iter().map(|c| c.name_str().into_owned()).collect())
    }

    /// MySQL compares JSON with a text as if the text were a JSON string, so nothing is ever equal.
    pub(crate) async fn json_columns(&mut self, q: &BoundSql) -> Result<Vec<String>> {
        let s = self.conn.prep(&q.sql).await.map_err(explain)?;
        let json = |c: &&Column| c.column_type() == ColumnType::MYSQL_TYPE_JSON;
        Ok(s.columns().iter().filter(json).map(|c| c.name_str().into_owned()).collect())
    }

    pub(crate) async fn read_query(
        &mut self,
        q: &BoundSql,
        declared: &[ColumnSpec],
        inside: bool,
        mut each: impl FnMut(RecordBatch) -> Result<()> + Send,
    ) -> Result<()> {
        if !inside {
            self.run("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY").await?;
        }
        let s = self.conn.prep(&q.sql).await.map_err(explain).with_context(|| format!("in SQL:\n{}", q.sql))?;
        let mut fields = Vec::with_capacity(s.columns().len());
        for c in s.columns().iter() {
            let name = c.name_str().into_owned();
            if let (ColumnType::MYSQL_TYPE_TIMESTAMP, Some(why)) = (c.column_type(), &self.no_timezone) {
                bail!("column '{name}' is a time with a zone, but {why}");
            }
            let t = column_type(&name, c, declared.iter().find(|d| d.name == name))?;
            fields.push(Field::new(name, t, true));
        }
        let types: Vec<DataType> = fields.iter().map(|f| f.data_type().clone()).collect();
        let mut rows = Rows::new(fields, declared, &mut each)?;
        let mut stream = self.conn.exec_stream::<Row, _, _>(&s, values(q)).await.map_err(explain)?;
        while let Some(row) = stream.next().await {
            for (i, v) in row.map_err(explain)?.unwrap().into_iter().enumerate() {
                let v = value(&v, &types[i]).with_context(|| format!("column '{}'", rows.schema.field(i).name()))?;
                rows.push(v)?;
            }
        }
        drop(stream);
        rows.finish()?;
        if !inside {
            self.run("ROLLBACK").await?;
        }
        Ok(())
    }

    pub(crate) async fn check_target(&mut self, w: &TableWrite, input: &Schema) -> Result<TableRules> {
        self.inspect(w, input).await.map(|(_, rules)| rules).with_context(|| format!("table '{}'", w.table))
    }

    /// Check the target; returns how many decimals of a second each input column keeps, and its rules.
    async fn inspect(&mut self, w: &TableWrite, input: &Schema) -> Result<(Vec<Option<u32>>, TableRules)> {
        let (db, table) = match w.table.split_once('.') {
            Some((d, t)) => (Some(d.to_string()), t.to_string()),
            None => (None, w.table.clone()),
        };
        let found: Option<(String, Option<String>)> = self
            .conn
            .exec_first(
                "SELECT TABLE_TYPE, ENGINE FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ?",
                (&db, &table),
            )
            .await
            .map_err(explain)?;
        let Some((kind, engine)) = found else {
            let example = create_table(w, input, &TYPES, quote);
            bail!("does not exist, or this user cannot see it. A table for this data:\n{example}");
        };
        if kind != "BASE TABLE" {
            bail!("is a {}; write to the table behind it", kind.to_ascii_lowercase());
        }
        let engine = engine.unwrap_or_default();
        if engine != "InnoDB" {
            bail!("uses the engine {engine}, which cannot undo a failed write; use InnoDB");
        }
        type ColumnRow = (
            String, String, String, Option<i64>, Option<i64>, String,
            Option<String>, String, Option<String>, Option<u64>, Option<String>, Option<i64>,
        );
        let columns: Vec<ColumnRow> = self
            .conn
            .exec(
                "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, NUMERIC_SCALE, DATETIME_PRECISION, IS_NULLABLE, \
                        COLUMN_DEFAULT, EXTRA, GENERATION_EXPRESSION, \
                        IF(DATA_TYPE IN ('char', 'varchar'), CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH), \
                        CHARACTER_SET_NAME, NUMERIC_PRECISION \
                 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ? \
                 ORDER BY ORDINAL_POSITION",
                (&db, &table),
            )
            .await
            .map_err(explain)?;
        let digits: Vec<(String, u32)> =
            columns.iter().filter_map(|c| Some((c.0.clone(), c.4.filter(|_| c.1 != "date")? as u32))).collect();
        let zoned: Vec<String> = columns.iter().filter(|c| c.1 == "timestamp").map(|c| c.0.clone()).collect();
        let columns: Vec<TargetColumn> = columns
            .into_iter()
            .map(|(name, ty, shown_type, scale, digits, nullable, default, extra, formula, length, charset, precision)| TargetColumn {
                name,
                // An empty number in a counting column asks for the next one.
                not_null: nullable == "NO" && !extra.to_ascii_lowercase().contains("auto_increment"),
                limit: limit(&ty, &shown_type, length, charset.as_deref(), precision.zip(scale), digits),
                holds: holds(&ty, &shown_type, scale),
                shown_type,
                required: nullable == "NO" && default.is_none() && !extra.to_ascii_lowercase().contains("auto_increment"),
                generated: formula.is_some_and(|f| !f.is_empty()),
            })
            .collect();
        let rules = compare_columns(w, input, &columns, same)?;
        if let (Some(why), Some(f)) =
            (&self.no_timezone, input.fields().iter().find(|f| zoned.iter().any(|z| same(z, f.name()))))
        {
            bail!("column '{}' is a time with a zone, but {why}", f.name());
        }
        let unique: Vec<(String, String)> = self
                .conn
                .exec(
                    "SELECT INDEX_NAME, GROUP_CONCAT(IF(SUB_PART IS NULL, COLUMN_NAME, NULL) ORDER BY SEQ_IN_INDEX SEPARATOR '\\n') \
                     FROM information_schema.STATISTICS \
                     WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ? AND NON_UNIQUE = 0 \
                     GROUP BY INDEX_NAME HAVING SUM(SUB_PART IS NOT NULL OR COLUMN_NAME IS NULL) = 0",
                    (&db, &table),
                )
                .await
                .map_err(explain)?;
        if matches!(w.mode, WriteMode::Delete | WriteMode::Truncate) {
            // Deletes nothing, but the server checks what this user may do.
            self.run(&format!("EXPLAIN DELETE FROM {} WHERE 1 = 0", quote_table(&w.table))).await?;
        }
        if w.goes_by_key() {
            let is_key = |cols: &str| {
                let cols: Vec<&str> = cols.split('\n').collect();
                cols.len() == w.keys.len() && w.keys.iter().all(|k| cols.iter().any(|c| same(c, k)))
            };
            if !unique.iter().any(|(_, cols)| is_key(cols)) {
                let cols: Vec<String> = w.keys.iter().map(|k| quote(k)).collect();
                bail!(
                    "{} needs a primary key or unique index on exactly ({}), for example: ALTER TABLE {} ADD UNIQUE ({})",
                    w.mode.name(),
                    w.keys.join(", "),
                    quote_table(&w.table),
                    cols.join(", ")
                );
            }
        }
        let kept = |f: &Field| digits.iter().find(|(n, _)| same(n, f.name())).map(|d| d.1).filter(|d| *d < 6);
        let primary = unique.iter().find(|(n, _)| n == "PRIMARY").map(|(_, c)| c.split('\n').map(String::from).collect());
        let unique = unique.iter().map(|(_, c)| (c.split('\n').map(String::from).collect(), EmptyKeys::Differ));
        Ok((input.fields().iter().map(|f| kept(f)).collect(), rules.with_unique(unique, same).with_primary(primary, same)))
    }

    pub(crate) async fn write_table(
        &mut self,
        w: &TableWrite,
        schema: &Schema,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<Written> {
        // The user's own SQL may have changed the table, so look again.
        let (kept, _) = self.inspect(w, schema).await?;
        let table = quote_table(&w.table);
        let mut method = String::new();
        if w.mode == WriteMode::Truncate {
            // TRUNCATE cannot be undone here: it ends the transaction.
            self.run(&format!("DELETE FROM {table}")).await?;
            method += "DELETE + ";
        }
        let list: Vec<String> = schema.fields().iter().map(|f| quote(f.name())).collect();
        let columns = list.join(", ");
        method += if self.may_load { "LOAD DATA" } else { "INSERT" };
        let rows;
        let mut missing = None;
        if w.mode.by_key() {
            self.run(&format!("CREATE TEMPORARY TABLE {LOAD} AS SELECT {columns} FROM {table} LIMIT 0")).await?;
            let sent = self.load(LOAD, &columns, &kept, batches).await?;
            rows = match w.mode {
                WriteMode::Delete => {
                    let on: Vec<String> = list.iter().map(|k| format!("t.{k} = l.{k}")).collect();
                    self.run(&format!("DELETE t FROM {LOAD} l STRAIGHT_JOIN {table} t ON {}", on.join(" AND "))).await?;
                    method += " + DELETE";
                    self.conn.affected_rows()
                }
                _ => {
                    missing = self.merge(w, schema, &table, &list).await?;
                    method += if w.mode == WriteMode::Update { " + UPDATE" } else { " + merge" };
                    sent
                }
            };
            self.run(&format!("DROP TEMPORARY TABLE {LOAD}")).await?;
        } else {
            rows = self.load(&table, &columns, &kept, batches).await?;
        }
        Ok(Written { rows, method, missing })
    }

    /// Update rows that differ, then insert the missing ones, or count them for an update. `ON DUPLICATE KEY UPDATE` would also
    /// act on any other unique index and change the wrong row.
    async fn merge(&mut self, w: &TableWrite, schema: &Schema, table: &str, list: &[String]) -> Result<Option<Missing>> {
        let keys: Vec<String> = w.keys.iter().map(|k| quote(k)).collect();
        // The input has been checked, but the server may treat 'a' and 'A' as one key.
        let twice: Option<Row> = self
            .conn
            .query_first(format!("SELECT {0} FROM {LOAD} GROUP BY {0} HAVING COUNT(*) > 1 LIMIT 1", keys.join(", ")))
            .await
            .map_err(explain)?;
        if let Some(r) = twice {
            let shown: Vec<String> =
                r.unwrap().iter().map(|v| v.as_sql(true).trim_matches('\'').to_string()).collect();
            bail!(
                "DUPLICATE_KEYS: this table's collation treats some keys of the input as the same, such as '{}'; \
                 a merge cannot tell which row should win",
                shown.join(", ")
            );
        }
        let on = keys.iter().map(|k| format!("t.{k} = l.{k}")).collect::<Vec<_>>().join(" AND ");
        let rest: Vec<&String> = schema
            .fields()
            .iter()
            .zip(list)
            .filter(|(f, _)| !w.keys.contains(f.name()))
            .map(|(_, q)| q)
            .collect();
        let mut missing = None;
        if w.mode == WriteMode::Update {
            let shown = keys.iter().map(|k| format!("CAST(l.{k} AS CHAR)")).collect::<Vec<_>>().join(", ");
            // Before the update, and with locks: otherwise the server answers with the rows of when the
            // transaction began.
            let found: Option<(u64, Option<String>)> = self
                .conn
                .query_first(format!(
                    "SELECT COUNT(*), MIN(CONCAT_WS(', ', {shown})) FROM {LOAD} l LEFT JOIN {table} t ON {on} WHERE t.{} IS NULL FOR UPDATE",
                    keys[0]
                ))
                .await
                .map_err(explain)?;
            missing = found.and_then(|(n, key)| Missing::of(n, key.unwrap_or_default()));
        }
        if !rest.is_empty() {
            let set: Vec<String> = rest.iter().map(|c| format!("t.{c} = l.{c}")).collect();
            // Byte by byte: a change of case or accent is a change too.
            let differs: Vec<String> =
                rest.iter().map(|c| format!("NOT (BINARY t.{c} <=> BINARY l.{c})")).collect();
            self.run(&format!(
                "UPDATE {LOAD} l STRAIGHT_JOIN {table} t ON {on} SET {} WHERE {}",
                set.join(", "),
                differs.join(" OR ")
            ))
            .await?;
        }
        if w.mode == WriteMode::Update {
            return Ok(missing);
        }
        let from: Vec<String> = list.iter().map(|c| format!("l.{c}")).collect();
        self.run(&format!(
            "INSERT INTO {table} ({}) SELECT {} FROM {LOAD} l LEFT JOIN {table} t ON {on} WHERE t.{} IS NULL",
            list.join(", "),
            from.join(", "),
            keys[0]
        ))
        .await?;
        Ok(None)
    }

    async fn load(
        &mut self,
        table: &str,
        columns: &str,
        kept: &[Option<u32>],
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<u64> {
        let batches = batches.map(|b| b.and_then(|b| check_seconds(&b, kept).map(|()| b)));
        match self.may_load {
            true => self.load_data(table, columns, batches).await,
            false => self.insert(table, columns, batches).await,
        }
    }

    async fn load_data(
        &mut self,
        table: &str,
        columns: &str,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<u64> {
        let (send, receive) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
        self.conn.set_infile_handler(async move {
            Ok(futures::stream::unfold(receive, |mut r| async move { r.recv().await.map(|b| (b, r)) }).boxed())
        });
        // Hexadecimal, because a server setting can change what a backslash in a text means.
        let sql = format!(
            "LOAD DATA LOCAL INFILE 'clearpipe' INTO TABLE {table} CHARACTER SET utf8mb4 \
             FIELDS TERMINATED BY 0x09 ESCAPED BY 0x5C LINES TERMINATED BY 0x0A ({columns})"
        );
        let mut sent = 0u64;
        let mut failed = None;
        let feed = async {
            let mut buf = String::new();
            for b in batches {
                let step = b.and_then(|b| {
                    sent += b.num_rows() as u64;
                    tab_text(&b, ("1", "0"), &mut buf)
                });
                if let Err(e) = step {
                    // Breaks off the load; the transaction is rolled back by the caller.
                    let _ = send.send(Err(std::io::Error::other("stopped"))).await;
                    failed = Some(e);
                    break;
                }
                // The receiver is gone when the server has refused the statement.
                if buf.len() >= CHUNK_BYTES && send.send(Ok(Bytes::from(std::mem::take(&mut buf)))).await.is_err() {
                    break;
                }
            }
            if failed.is_none() && !buf.is_empty() {
                let _ = send.send(Ok(Bytes::from(buf))).await;
            }
            drop(send);
        };
        let (done, ()) = tokio::join!(self.conn.query_drop(sql), feed);
        if let Some(e) = failed {
            return Err(e);
        }
        done.map_err(explain)?;
        let (stored, warnings) = (self.conn.affected_rows(), self.conn.get_warnings());
        if warnings > 0 {
            let first: Vec<(String, u32, String)> =
                self.conn.query("SHOW WARNINGS LIMIT 3").await.map_err(explain)?;
            let first: Vec<String> = first.into_iter().map(|(_, code, m)| format!("{m} (error {code})")).collect();
            bail!("{warnings} values do not fit the table: {}", first.join("; "));
        }
        if stored != sent {
            bail!("sent {sent} rows, but the database stored {stored}");
        }
        Ok(stored)
    }

    /// For servers that do not allow `LOAD DATA LOCAL`: many rows per statement.
    async fn insert(
        &mut self,
        table: &str,
        columns: &str,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<u64> {
        let mut stored = 0;
        for b in batches {
            let b = b?;
            let width = b.num_columns();
            // A statement has at most 65535 parameters.
            let step = (60_000 / width).clamp(1, 2_000);
            for from in (0..b.num_rows()).step_by(step) {
                let part = b.slice(from, step.min(b.num_rows() - from));
                let row = format!("({})", vec!["?"; width].join(","));
                let sql = format!("INSERT INTO {table} ({columns}) VALUES {}", vec![row; part.num_rows()].join(","));
                self.conn.exec_drop(sql, Params::Positional(cells(&part)?)).await.map_err(explain)?;
                stored += self.conn.affected_rows();
            }
        }
        Ok(stored)
    }
}

/// Every value as text, row by row; the server parses it.
fn cells(b: &RecordBatch) -> Result<Vec<Raw>> {
    let options = datafusion::arrow::util::display::FormatOptions::default();
    let columns = b
        .columns()
        .iter()
        .map(|c| {
            let c: &dyn Array = c.as_ref();
            Ok((datafusion::arrow::util::display::ArrayFormatter::try_new(c, &options)?, c.as_boolean_opt(), c))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut out = Vec::with_capacity(b.num_rows() * b.num_columns());
    for r in 0..b.num_rows() {
        for (c, is_bool, array) in &columns {
            out.push(match is_bool {
                _ if array.is_null(r) || *array.data_type() == DataType::Null => Raw::NULL,
                Some(v) => Raw::Int(v.value(r) as i64),
                None => Raw::Bytes(c.value(r).to_string().into_bytes()),
            });
        }
    }
    Ok(out)
}

/// The server rounds a time to what the column keeps, without a word.
fn check_seconds(b: &RecordBatch, kept: &[Option<u32>]) -> Result<()> {
    for (i, digits) in kept.iter().enumerate() {
        let (Some(digits), DataType::Timestamp(_, _)) = (digits, b.column(i).data_type()) else { continue };
        let times = cast(b.column(i), &DataType::Timestamp(TimeUnit::Microsecond, None))?;
        let unit = 10i64.pow(6 - digits);
        if times.as_primitive::<TimestampMicrosecondType>().iter().flatten().any(|t| t % unit != 0) {
            bail!(
                "'{}' holds fractions of a second that the table's column would round; make it DATETIME(6) or cut them first",
                b.schema().field(i).name()
            );
        }
    }
    Ok(())
}

/// Use the pipeline's time zone. Servers often have no table of zone names; then a fixed offset
/// does the same, as long as the zone has had only one. Returns why neither works.
async fn set_timezone(conn: &mut Conn, timezone: &str) -> Result<Option<String>> {
    if conn.exec_drop("SET time_zone = ?", (timezone,)).await.is_ok() {
        return Ok(None);
    }
    let Ok(tz) = timezone.parse::<chrono_tz::Tz>() else {
        return Ok(Some(format!("the time zone '{timezone}' is not known")));
    };
    let offset = |y: i32, m: u32| {
        let day = NaiveDate::from_ymd_opt(y, m, 1).unwrap_or_default();
        tz.offset_from_utc_date(&day).fix().local_minus_utc()
    };
    let first = offset(1990, 1);
    if (1990..2038).any(|y| (1..=12).any(|m| offset(y, m) != first)) {
        return Ok(Some(format!(
            "'{timezone}' changes with the seasons and this server has no time zone names; load them with mysql_tzinfo_to_sql"
        )));
    }
    let shown = format!("{}{:02}:{:02}", if first < 0 { '-' } else { '+' }, first.abs() / 3600, first.abs() / 60 % 60);
    conn.exec_drop("SET time_zone = ?", (shown,)).await.map_err(explain)?;
    Ok(None)
}

fn explain(e: mysql_async::Error) -> anyhow::Error {
    match e {
        mysql_async::Error::Server(s) => anyhow!("{} (error {}, SQLSTATE {})", s.message, s.code, s.state),
        e => anyhow::Error::new(e),
    }
}

const TYPES: TypeNames = TypeNames {
    boolean: "tinyint(1)",
    date: "date",
    timestamp: "datetime(6)",
    decimal: "decimal",
    integer: "bigint",
    float: "double",
    text: "longtext",
    key_text: "varchar(255)",
    options: " DEFAULT CHARSET=utf8mb4",
};

fn holds(t: &str, shown: &str, scale: Option<i64>) -> Holds {
    match t {
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => Holds::Text,
        "tinyint" if shown.starts_with("tinyint(1)") => Holds::Bool,
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" | "year" => Holds::Int,
        "float" | "double" => Holds::Float,
        "decimal" => Holds::Decimal(scale.map(|s| s as i32)),
        "date" => Holds::Date,
        "datetime" | "timestamp" => Holds::Timestamp,
        _ => Holds::Other,
    }
}

fn limit(
    t: &str,
    shown: &str,
    length: Option<u64>,
    charset: Option<&str>,
    amount: Option<(i64, i64)>,
    digits: Option<i64>,
) -> Limit {
    let unsigned = shown.contains("unsigned");
    let whole = |bits: u32| match unsigned {
        true => Limit::Whole { min: 0, max: (1i128 << bits) - 1 },
        false => Limit::Whole { min: -(1i128 << (bits - 1)), max: (1i128 << (bits - 1)) - 1 },
    };
    let max = length.map(|l| l as usize);
    match t {
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
            let only = match charset {
                Some("latin1") => Charset::Encoded(encoding_rs::WINDOWS_1252),
                Some("utf8" | "utf8mb3") => Charset::ThreeBytes,
                _ => Charset::Any,
            };
            let unit = if t.ends_with("text") { TextUnit::Bytes } else { TextUnit::Chars };
            Limit::Text { max, unit, only }
        }
        "tinyint" if shown.starts_with("tinyint(1)") => Limit::None,
        "tinyint" => whole(8),
        "smallint" => whole(16),
        "mediumint" => whole(24),
        "int" => whole(32),
        "bigint" => whole(64),
        "decimal" => match amount {
            Some((p, s)) => Limit::Amount { digits: (p - s) as i32, negative: !unsigned },
            None => Limit::None,
        },
        "float" => Limit::Float { max: f32::MAX as f64, special: false },
        "double" => Limit::Float { max: f64::MAX, special: false },
        "date" | "datetime" => {
            let range = digits.map_or(TimeRange::ALL, |d| TimeRange::digits(d as u32));
            Limit::Time(range.between((1, 1, 1), (9999, 12, 31)))
        }
        // Its range depends on the server; it refuses other times.
        "timestamp" => Limit::Time(TimeRange::digits(digits.unwrap_or(0) as u32)),
        _ => Limit::None,
    }
}

const BINARY_CHARSET: u16 = 63;

/// Arrow type of a result column.
fn column_type(name: &str, c: &Column, spec: Option<&ColumnSpec>) -> Result<DataType> {
    use ColumnType::*;
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let unsigned = c.flags().contains(ColumnFlags::UNSIGNED_FLAG);
    let t = c.column_type();
    let natural = match t {
        MYSQL_TYPE_TINY | MYSQL_TYPE_SHORT | MYSQL_TYPE_INT24 | MYSQL_TYPE_LONG | MYSQL_TYPE_YEAR => DataType::Int64,
        MYSQL_TYPE_LONGLONG if unsigned => DataType::Decimal128(20, 0),
        MYSQL_TYPE_LONGLONG => DataType::Int64,
        MYSQL_TYPE_FLOAT | MYSQL_TYPE_DOUBLE => DataType::Float64,
        MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => {
            // The length counts the sign and the point.
            let scale = c.decimals() as u32;
            let digits = c.column_length() - (!unsigned) as u32 - (scale > 0) as u32;
            if scale > 38 {
                bail!("column '{name}' has {scale} decimal places; cast it in the SQL");
            }
            DataType::Decimal128(digits.clamp(1, 38) as u8, scale as i8)
        }
        MYSQL_TYPE_DATE | MYSQL_TYPE_NEWDATE => DataType::Date32,
        MYSQL_TYPE_DATETIME | MYSQL_TYPE_TIMESTAMP => timestamp.clone(),
        MYSQL_TYPE_BIT | MYSQL_TYPE_GEOMETRY => {
            bail!("column '{name}' holds binary data; convert it in the SQL, for example with {name} + 0 or HEX({name})")
        }
        MYSQL_TYPE_TIME | MYSQL_TYPE_JSON => DataType::Utf8,
        _ if c.character_set() == BINARY_CHARSET && t != MYSQL_TYPE_NULL => {
            bail!("column '{name}' holds binary data; convert it in the SQL, for example with HEX({name})")
        }
        _ => DataType::Utf8,
    };
    declared_type(name, natural, spec, t == MYSQL_TYPE_TINY)
}

fn value<'a>(v: &'a Raw, t: &DataType) -> Result<Value<'a>> {
    let text = |b: &'a [u8]| std::str::from_utf8(b).context("not valid utf-8 text");
    let whole = |n: i128| -> Result<Value<'a>> {
        Ok(match t {
            DataType::Int64 => Value::Int(i64::try_from(n).context("number does not fit in 64 bits")?),
            DataType::Boolean if n == 0 || n == 1 => Value::Bool(n == 1),
            DataType::Boolean => bail!("{n} is neither true (1) nor false (0)"),
            DataType::Decimal128(p, s) => Value::Decimal(exact(&n.to_string(), *p, *s)?),
            _ => Value::Text(n.to_string().into()),
        })
    };
    Ok(match v {
        Raw::NULL => Value::Null,
        Raw::Int(n) => whole(*n as i128)?,
        Raw::UInt(n) => whole(*n as i128)?,
        Raw::Float(f) if *t == DataType::Float64 => Value::Float(*f as f64),
        Raw::Double(f) if *t == DataType::Float64 => Value::Float(*f),
        Raw::Float(f) => Value::Text(f.to_string().into()),
        Raw::Double(f) => Value::Text(f.to_string().into()),
        Raw::Bytes(b) => match t {
            DataType::Decimal128(p, s) => Value::Decimal(exact(text(b)?, *p, *s)?),
            DataType::Int64 => Value::Int(text(b)?.parse().context("not a whole number")?),
            _ => Value::Text(Cow::Borrowed(text(b)?)),
        },
        Raw::Date(y, m, d, hh, mi, ss, us) => {
            let at = NaiveDate::from_ymd_opt(*y as i32, *m as u32, *d as u32)
                .and_then(|x| x.and_hms_micro_opt(*hh as u32, *mi as u32, *ss as u32, *us))
                .with_context(|| {
                    format!("{y:04}-{m:02}-{d:02} is not a date; replace it in the SQL, for example with NULLIF")
                })?;
            match t {
                DataType::Date32 => Value::Date(at.date().num_days_from_ce() - 719_163),
                DataType::Timestamp(_, _) => Value::Time(at.and_utc().timestamp_micros()),
                _ if (*hh, *mi, *ss, *us) == (0, 0, 0, 0) => Value::Text(at.format("%Y-%m-%d").to_string().into()),
                _ => Value::Text(at.format("%Y-%m-%d %H:%M:%S%.f").to_string().into()),
            }
        }
        Raw::Time(negative, days, h, m, s, us) => {
            let sign = if *negative { "-" } else { "" };
            let part = if *us > 0 { format!(".{us:06}") } else { String::new() };
            Value::Text(format!("{sign}{:02}:{m:02}:{s:02}{part}", days * 24 + *h as u32).into())
        }
    })
}
