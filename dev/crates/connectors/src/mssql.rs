//! Reading from and writing to Microsoft SQL Server.
//!
//! Rows go in through the bulk interface that `bcp` uses. It takes values in the column's own type,
//! so they are converted here, where a value that would change can be refused.

use std::borrow::Cow;

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Offset, TimeZone};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, Float64Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::StreamExt;
use ir::{ColumnSpec, Connection, FieldType};
use tiberius::numeric::Numeric;
use tiberius::time::{Date, DateTime as OldDateTime, DateTime2, DateTimeOffset, Time};
use tiberius::{
    AuthMethod, Client, ColumnData, Config, EncryptionLevel, Query, QueryItem, Row, SqlBulkCopyOption, TokenRow, Uuid,
};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

use crate::rules::{code_page, Charset, EmptyKeys, Limit, TableRules, TextUnit, TimeRange};
use crate::db::{
    compare_columns, create_table, declared_type, exact, BoundSql, Holds, Rows, TableWrite, TargetColumn, TypeNames,
    Value, Missing, WriteMode, Written,
};

const LOAD: &str = "[#_clearpipe_load]";
/// Days from 0001-01-01 and from 1900-01-01 to 1970-01-01.
const DAYS_FROM_YEAR_1: i64 = 719_162;
const DAYS_FROM_1900: i64 = 25_567;
const DAY: i64 = 86_400_000_000;

pub struct Session {
    client: Client<Compat<TcpStream>>,
    zone: chrono_tz::Tz,
}

pub(crate) fn quote(ident: &str) -> String {
    format!("[{}]", ident.replace(']', "]]"))
}

fn quote_table(name: &str) -> String {
    name.split('.').map(quote).collect::<Vec<_>>().join(".")
}

pub(crate) fn select_all(table: &str) -> String {
    format!("SELECT * FROM {}", quote_table(table))
}

/// Parameter `at` (from 1) in the declared type, sent as text.
pub(crate) fn placeholder(at: usize, t: &FieldType) -> String {
    match t {
        FieldType::String => format!("@P{at}"),
        FieldType::Int64 => format!("CAST(@P{at} AS bigint)"),
        FieldType::Boolean => format!("CAST(@P{at} AS bit)"),
        FieldType::Date => format!("CAST(@P{at} AS date)"),
        FieldType::Timestamp => format!("CAST(@P{at} AS datetime2(6))"),
        FieldType::Decimal { precision, scale } => format!("CAST(@P{at} AS decimal({precision}, {scale}))"),
        FieldType::Double => format!("CAST(@P{at} AS float)"),
    }
}

fn same(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// The type of a column, as `sys.columns` and `sp_describe_first_result_set` give it.
#[derive(Debug, Clone)]
struct SqlType {
    name: String,
    /// In bytes; -1 for `(max)`.
    length: i32,
    precision: u8,
    scale: u8,
    /// Set for text in another character set than the database's own. The driver cannot tell the
    /// server about it, so such text is sent as Unicode and converted by the server.
    foreign: Option<&'static encoding_rs::Encoding>,
}

impl SqlType {
    fn is_text(&self) -> bool {
        matches!(self.name.as_str(), "char" | "varchar" | "nchar" | "nvarchar" | "text" | "ntext")
    }

    fn holds(&self) -> Holds {
        match self.name.as_str() {
            _ if self.is_text() => Holds::Text,
            "bit" => Holds::Bool,
            "tinyint" | "smallint" | "int" | "bigint" => Holds::Int,
            "float" | "real" => Holds::Float,
            "decimal" | "numeric" => Holds::Decimal(Some(self.scale as i32)),
            "money" | "smallmoney" => Holds::Decimal(Some(4)),
            "date" => Holds::Date,
            "datetime" | "smalldatetime" | "datetime2" | "datetimeoffset" => Holds::Timestamp,
            _ => Holds::Other,
        }
    }

    /// `page` is the code page of the column's collation.
    fn limit(&self, page: i32) -> Limit {
        let whole = |min: i64, max: i64| Limit::Whole { min: min.into(), max: max.into() };
        let max = usize::try_from(self.length).ok();
        let digits = TimeRange::digits(self.scale as u32);
        Limit::Time(match self.name.as_str() {
            "nchar" | "nvarchar" => return Limit::text(max.map(|m| m / 2), TextUnit::Utf16),
            "char" | "varchar" | "text" => {
                let only = match (page, code_page(page)) {
                    (65001, _) => Charset::Any,
                    (_, Some(e)) => Charset::Encoded(e),
                    _ => return Limit::None,
                };
                return Limit::Text { max: max.filter(|_| self.name != "text"), unit: TextUnit::Bytes, only };
            }
            "tinyint" => return whole(0, 255),
            "smallint" => return whole(i16::MIN.into(), i16::MAX.into()),
            "int" => return whole(i32::MIN.into(), i32::MAX.into()),
            "bigint" => return whole(i64::MIN, i64::MAX),
            "decimal" | "numeric" => return Limit::Amount { digits: self.precision as i32 - self.scale as i32, negative: true },
            "real" => return Limit::Float { max: f32::MAX as f64, special: false },
            "float" => return Limit::Float { max: f64::MAX, special: false },
            "date" => TimeRange::ALL.between((1, 1, 1), (9999, 12, 31)),
            "datetime2" | "datetimeoffset" => digits.between((1, 1, 1), (9999, 12, 31)),
            "datetime" => TimeRange { thirds: true, ..TimeRange::digits(3) }.between((1753, 1, 1), (9999, 12, 31)),
            "smalldatetime" => TimeRange { step: 60_000_000, ..TimeRange::ALL }.between((1900, 1, 1), (2079, 6, 6)),
            _ => return Limit::None,
        })
    }

    /// The type to load through a temporary table, for types the driver cannot announce to the server.
    fn detour(&self) -> Option<SqlType> {
        let (name, scale) = match self.name.as_str() {
            "time" | "datetimeoffset" if self.scale < 7 => (self.name.as_str(), 7),
            "smalldatetime" => ("datetime2", 0),
            "xml" => ("nvarchar", 0),
            "char" | "varchar" | "text" if self.foreign.is_some() => {
                let length = if (0..=4000).contains(&self.length) && self.name != "text" { self.length * 2 } else { -1 };
                return Some(SqlType { name: "nvarchar".into(), length, precision: 0, scale: 0, foreign: None });
            }
            _ => return None,
        };
        Some(SqlType { name: name.into(), length: -1, precision: 0, scale, foreign: None })
    }

    fn shown(&self) -> String {
        let n = &self.name;
        match n.as_str() {
            "decimal" | "numeric" => format!("{n}({}, {})", self.precision, self.scale),
            "datetime2" | "datetimeoffset" => format!("{n}({})", self.scale),
            "char" | "varchar" | "nchar" | "nvarchar" if self.length < 0 => format!("{n}(max)"),
            "char" | "varchar" => format!("{n}({})", self.length),
            "nchar" | "nvarchar" => format!("{n}({})", self.length / 2),
            _ => n.clone(),
        }
    }

    /// Whether the column keeps this time exactly.
    fn keeps(&self, micros: i64) -> bool {
        match self.name.as_str() {
            "smalldatetime" => micros % 60_000_000 == 0,
            // Stored in 1/300 of a second and shown as .000, .003 and .007.
            "datetime" => micros % 1_000 == 0 && matches!(micros.rem_euclid(10_000) / 1_000, 0 | 3 | 7),
            _ => micros % 10i64.pow(6 - self.scale.min(6) as u32) == 0,
        }
    }
}

struct Target {
    /// Name and type for each input column, in the order of the input.
    columns: Vec<(String, SqlType)>,
    /// The input gives values for an identity column.
    keep_identity: bool,
    may_truncate: bool,
    rules: TableRules,
}

impl Session {
    pub(crate) async fn connect(c: &Connection, timezone: &str) -> Result<Self> {
        let at = format!("connection '{}' ({}:{}/{})", c.name, c.host, c.port, c.database);
        let zone = timezone.parse().map_err(|_| anyhow!("the time zone '{timezone}' is not known"))?;
        let (password, missing) = crate::secrets::password(&c.password_env);
        let mut config = Config::new();
        config.host(&c.host);
        config.port(c.port);
        config.database(&c.database);
        config.application_name("ClearPipe");
        config.authentication(AuthMethod::sql_server(&c.user, password.unwrap_or_default()));
        if c.tls {
            config.encryption(EncryptionLevel::Required);
            if let Some(f) = &c.ca_file {
                config.trust_cert_ca(f);
            }
        } else {
            // The login is still encrypted, with whatever certificate the server made for itself.
            config.encryption(EncryptionLevel::Off);
            config.trust_cert();
        }
        let connecting = async {
            let tcp = TcpStream::connect(config.get_addr()).await?;
            tcp.set_nodelay(true)?;
            Client::connect(config, tcp.compat_write()).await.map_err(explain)
        };
        let client = tokio::time::timeout(std::time::Duration::from_secs(15), connecting)
            .await
            .map_err(|_| anyhow!("no answer within 15 seconds"))
            .and_then(|r| r)
            .with_context(|| format!("{at}{missing}"))?;
        let mut me = Self { client, zone };
        // Any error undoes everything, and text that is too long is an error.
        me.run("SET XACT_ABORT, ANSI_WARNINGS, ANSI_NULLS, ANSI_PADDING, ARITHABORT, QUOTED_IDENTIFIER, CONCAT_NULL_YIELDS_NULL ON; SET NUMERIC_ROUNDABORT OFF")
            .await?;
        Ok(me)
    }

    pub(crate) async fn run(&mut self, sql: &str) -> Result<()> {
        self.client.simple_query(sql).await.map_err(explain)?.into_results().await.map_err(explain)?;
        Ok(())
    }

    pub(crate) async fn run_bound(&mut self, q: &BoundSql) -> Result<()> {
        self.rows(&q.sql, &q.values).await.map(|_| ()).with_context(|| format!("in SQL: {}", q.sql))
    }

    /// The rows of a small result.
    async fn rows(&mut self, sql: &str, values: &[String]) -> Result<Vec<Row>> {
        let results = if values.is_empty() {
            self.client.simple_query(sql).await.map_err(explain)?.into_results().await
        } else {
            let mut q = Query::new(sql);
            values.iter().for_each(|v| q.bind(v.as_str()));
            q.query(&mut self.client).await.map_err(explain)?.into_results().await
        };
        Ok(results.map_err(explain)?.into_iter().next().unwrap_or_default())
    }

    /// Names and types of what a query returns, without running it.
    async fn describe(&mut self, q: &BoundSql) -> Result<Vec<(String, SqlType)>> {
        let params: Vec<String> = (1..=q.values.len()).map(|i| format!("@P{i} nvarchar(4000)")).collect();
        let args = vec![q.sql.clone(), params.join(", ")];
        let rows = self
            .rows("EXEC sp_describe_first_result_set @tsql = @P1, @params = @P2, @browse_information_mode = 0", &args)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for (i, r) in rows.iter().enumerate() {
            let name = text(r, "name");
            if name.is_empty() {
                bail!("column {} of the query has no name; give it one with AS", i + 1);
            }
            let full = text(r, "system_type_name");
            let base = full.split('(').next().unwrap_or_default().trim().to_string();
            out.push((
                name,
                SqlType {
                    foreign: None,
                    // CLR types have no system name.
                    name: if base.is_empty() { text(r, "user_type_name") } else { base },
                    length: r.get::<i16, _>("max_length").unwrap_or_default() as i32,
                    precision: r.get::<u8, _>("precision").unwrap_or_default(),
                    scale: r.get::<u8, _>("scale").unwrap_or_default(),
                },
            ));
        }
        Ok(out)
    }

    /// As [`Self::describe`], for queries on temporary tables, which the server does not describe.
    async fn describe_by_example(&mut self, q: &BoundSql) -> Result<Vec<(String, SqlType)>> {
        let shape = |end: &str| {
            format!(
                "SELECT TOP 0 * INTO #_clearpipe_shape FROM ({}\n{end}) q; \
                 SELECT c.name, t.name AS type, c.max_length, c.precision, c.scale FROM tempdb.sys.columns c \
                 LEFT JOIN sys.types t ON t.user_type_id = c.system_type_id \
                 WHERE c.object_id = OBJECT_ID('tempdb..#_clearpipe_shape') ORDER BY c.column_id; \
                 DROP TABLE #_clearpipe_shape",
                q.sql
            )
        };
        // An ORDER BY may only stand inside another query with an OFFSET.
        let sorted = q.sql.to_ascii_uppercase().contains("ORDER BY");
        let rows = self.rows(&shape(if sorted { "OFFSET 0 ROWS" } else { "" }), &q.values).await?;
        Ok(rows.iter().map(|r| (text(r, "name"), sql_type(r))).collect())
    }

    pub(crate) async fn query_columns(&mut self, q: &BoundSql) -> Result<Vec<String>> {
        Ok(self.describe(q).await?.into_iter().map(|(n, _)| n).collect())
    }

    pub(crate) async fn read_query(
        &mut self,
        q: &BoundSql,
        declared: &[ColumnSpec],
        inside: bool,
        mut each: impl FnMut(RecordBatch) -> Result<()> + Send,
    ) -> Result<()> {
        let columns = match self.describe(q).await {
            Err(e) if inside => self.describe_by_example(q).await.map_err(|_| e),
            other => other,
        }
        .with_context(|| format!("in SQL:\n{}", q.sql))?;
        let mut fields = Vec::with_capacity(columns.len());
        for (name, t) in &columns {
            let natural = arrow_type(name, t)?;
            let t = declared_type(name, natural, declared.iter().find(|d| d.name == *name), t.name == "bit")?;
            fields.push(Field::new(name, t, true));
        }
        let types: Vec<DataType> = fields.iter().map(|f| f.data_type().clone()).collect();
        let mut rows = Rows::new(fields, declared, &mut each)?;
        if !inside {
            // One moment in time for the whole query, where the database keeps old versions of rows.
            let sql = "SELECT snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID()";
            if self.rows(sql, &[]).await?.first().and_then(|r| r.get::<u8, _>(0)) == Some(1) {
                self.run("SET TRANSACTION ISOLATION LEVEL SNAPSHOT").await?;
            }
            self.run("BEGIN TRANSACTION").await?;
        }
        let mut stream = if q.values.is_empty() {
            self.client.simple_query(q.sql.as_str()).await
        } else {
            let mut query = Query::new(q.sql.as_str());
            q.values.iter().for_each(|v| query.bind(v.as_str()));
            query.query(&mut self.client).await
        }
        .map_err(explain)?;
        while let Some(item) = stream.next().await {
            let QueryItem::Row(row) = item.map_err(explain)? else { continue };
            if row.result_index() > 0 {
                break;
            }
            for (i, v) in row.into_iter().enumerate() {
                let v = value(v, &types[i], &columns[i].1, self.zone)
                    .with_context(|| format!("column '{}'", rows.schema.field(i).name()))?;
                rows.push(v)?;
            }
        }
        drop(stream);
        rows.finish()?;
        if !inside {
            self.run("ROLLBACK; SET TRANSACTION ISOLATION LEVEL READ COMMITTED").await?;
        }
        Ok(())
    }

    pub(crate) async fn check_target(&mut self, w: &TableWrite, input: &Schema) -> Result<TableRules> {
        self.inspect(w, input).await.map(|t| t.rules).with_context(|| format!("table '{}'", w.table))
    }

    async fn inspect(&mut self, w: &TableWrite, input: &Schema) -> Result<Target> {
        let name = vec![quote_table(&w.table)];
        let found = self
            // NOLOCK: these look through every object, and must not wait for others who are creating tables.
            .rows(
                "SELECT o.type_desc AS kind, \
                        HAS_PERMS_BY_NAME(@P1, 'OBJECT', 'INSERT') AS ins, HAS_PERMS_BY_NAME(@P1, 'OBJECT', 'UPDATE') AS upd, \
                        HAS_PERMS_BY_NAME(@P1, 'OBJECT', 'DELETE') AS del, HAS_PERMS_BY_NAME(@P1, 'OBJECT', 'ALTER') AS alt, \
                        HAS_PERMS_BY_NAME('sys.sql_expression_dependencies', 'OBJECT', 'SELECT') AS deps \
                 FROM sys.objects o WHERE o.object_id = OBJECT_ID(@P1)",
                &name,
            )
            .await?;
        let Some(o) = found.first() else {
            let example = create_table(w, input, &TYPES, quote);
            bail!("does not exist, or this user cannot see it. A table for this data:\n{example}");
        };
        let kind = text(o, "kind");
        if kind != "USER_TABLE" {
            bail!("is a {}; write to the table behind it", kind.to_ascii_lowercase().replace('_', " "));
        }
        let yes = |column: &str| o.get::<i32, _>(column) == Some(1);
        // Only a truncate asks what else uses the table. Few users may see that; the others delete.
        let mut may_truncate = w.mode == WriteMode::Truncate && yes("alt") && yes("deps");
        if may_truncate {
            let used = self
                .rows(
                    "SELECT CASE WHEN EXISTS (SELECT 1 FROM sys.foreign_keys f WITH (NOLOCK) WHERE f.referenced_object_id = OBJECT_ID(@P1)) \
                                   OR EXISTS (SELECT 1 FROM sys.tables t WHERE t.object_id = OBJECT_ID(@P1) AND t.temporal_type <> 0) \
                                   OR EXISTS (SELECT 1 FROM sys.sql_expression_dependencies d WITH (NOLOCK) JOIN sys.indexes i WITH (NOLOCK) ON i.object_id = d.referencing_id \
                                              WHERE d.referenced_id = OBJECT_ID(@P1)) \
                                 THEN 1 ELSE 0 END AS used",
                    &name,
                )
                .await?;
            may_truncate = used.first().and_then(|r| r.get::<i32, _>("used")) == Some(0);
        }
        if w.mode == WriteMode::Update {
            // It adds no rows.
        } else if w.mode == WriteMode::Delete {
            if !yes("del") {
                bail!("this user has no DELETE permission, which delete_when needs");
            }
        } else if !yes("ins") {
            bail!("this user has no INSERT permission");
        }
        if w.mode == WriteMode::Truncate && !may_truncate && !yes("del") {
            bail!("this user may neither TRUNCATE nor DELETE");
        }
        if w.mode.changes_rows() && !yes("upd") {
            bail!("this user has no UPDATE permission, which mode = \"{}\" needs", w.mode.name());
        }

        let rows = self
            .rows(
                "SELECT c.name, t.name AS type, c.max_length, c.precision, c.scale, c.is_identity, \
                        CAST(CASE WHEN c.is_computed = 1 OR c.generated_always_type <> 0 OR t.name = 'timestamp' THEN 1 ELSE 0 END AS bit) AS made, \
                        CAST(CASE WHEN c.is_nullable = 0 AND c.default_object_id = 0 AND c.is_identity = 0 THEN 1 ELSE 0 END AS bit) AS must, \
                        CAST(1 - c.is_nullable AS bit) AS filled, \
                        CAST(COLLATIONPROPERTY(c.collation_name, 'CodePage') AS int) AS page, \
                        CAST(COLLATIONPROPERTY(CAST(DATABASEPROPERTYEX(DB_NAME(), 'Collation') AS nvarchar(128)), 'CodePage') AS int) AS own_page \
                 FROM sys.columns c LEFT JOIN sys.types t ON t.user_type_id = c.system_type_id \
                 WHERE c.object_id = OBJECT_ID(@P1) ORDER BY c.column_id",
                &name,
            )
            .await?;
        let on = |r: &Row, c: &str| r.get::<bool, _>(c) == Some(true);
        let types: Vec<(String, SqlType, bool)> = rows
            .iter()
            .map(|r| {
                let mut t = sql_type(r);
                let (page, own) = (r.get::<i32, _>("page").unwrap_or_default(), r.get::<i32, _>("own_page").unwrap_or_default());
                // `nchar` and `nvarchar` are Unicode, whatever their collation is.
                if t.is_text() && !t.name.starts_with('n') && (page != own || page == 65001) {
                    t.foreign = if page == 65001 { Some(encoding_rs::UTF_8) } else { code_page(page) };
                }
                (text(r, "name"), t, on(r, "is_identity"))
            })
            .collect();
        let columns: Vec<TargetColumn> = rows
            .iter()
            .zip(&types)
            .map(|(r, (name, t, identity))| TargetColumn {
                name: name.clone(),
                holds: t.holds(),
                shown_type: t.shown(),
                not_null: on(r, "filled"),
                limit: t.limit(r.get::<i32, _>("page").unwrap_or_default()),
                required: on(r, "must") && !on(r, "made"),
                // The number of an existing row cannot be changed.
                generated: on(r, "made")
                    || (*identity && w.goes_by_key() && !w.keys.iter().any(|k| same(k, name))),
            })
            .collect();
        let rules = compare_columns(w, input, &columns, same)?;
        let columns: Vec<(String, SqlType, bool)> = input
            .fields()
            .iter()
            .filter_map(|f| types.iter().find(|(n, ..)| same(n, f.name())).cloned())
            .collect();
        if let Some((n, t, _)) = columns.iter().find(|(_, t, _)| t.holds() == Holds::Other && !may_be_sent(t)) {
            bail!("column '{n}' has the type {}, which cannot be loaded", t.shown());
        }

        let indexes = self
                .rows(
                    "SELECT i.index_id, c.name, i.is_primary_key FROM sys.indexes i \
                     JOIN sys.index_columns x ON x.object_id = i.object_id AND x.index_id = i.index_id AND x.is_included_column = 0 \
                     JOIN sys.columns c ON c.object_id = x.object_id AND c.column_id = x.column_id \
                     WHERE i.object_id = OBJECT_ID(@P1) AND i.is_unique = 1 AND i.has_filter = 0 AND i.is_disabled = 0",
                    &name,
                )
                .await?;
            let mut unique: Vec<(i32, Vec<String>)> = Vec::new();
            let mut primary: Vec<String> = Vec::new();
            for r in &indexes {
                if r.get::<bool, _>(2) == Some(true) {
                    primary.push(text(r, "name"));
                }
                let (id, column) = (r.get::<i32, _>(0).unwrap_or_default(), text(r, "name"));
                match unique.iter_mut().find(|(i, _)| *i == id) {
                    Some((_, list)) => list.push(column),
                    None => unique.push((id, vec![column])),
                }
            }
        if w.goes_by_key() {
            let is_key = |cols: &[String]| {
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
        Ok(Target {
            keep_identity: columns.iter().any(|c| c.2),
            columns: columns.into_iter().map(|(n, t, _)| (n, t)).collect(),
            may_truncate,
            // An empty value equals an empty value here.
            rules: rules.with_unique(unique.into_iter().map(|(_, c)| (c, EmptyKeys::Same)), same).with_primary(Some(primary), same),
        })
    }

    pub(crate) async fn write_table(
        &mut self,
        w: &TableWrite,
        schema: &Schema,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<Written> {
        // The user's own SQL may have changed the table, so look again.
        let target = self.inspect(w, schema).await?;
        let table = quote_table(&w.table);
        let mut method = String::new();
        if w.mode == WriteMode::Truncate {
            let verb = if target.may_truncate { "TRUNCATE" } else { "DELETE" };
            self.run(&format!("{verb} {} {table}", if target.may_truncate { "TABLE" } else { "FROM" })).await?;
            method = format!("{verb} + ");
        }
        method += "BULK INSERT";
        let rows;
        let mut missing = None;
        if w.mode.by_key() || target.columns.iter().any(|(_, t)| t.detour().is_some()) {
            let column = |(n, t): &(String, SqlType)| match t.detour() {
                Some(t) => format!("CAST({0} AS {1}) AS {0}", quote(n), t.shown()),
                None => quote(n),
            };
            let list = target.columns.iter().map(column).collect::<Vec<_>>().join(", ");
            // UNION ALL keeps the types but not the identity property.
            let none = format!("SELECT {list} FROM {table} WHERE 1 = 0");
            self.run(&format!("SELECT * INTO {LOAD} FROM ({none} UNION ALL {none}) x")).await?;
            let sent = self.load(LOAD, &target, true, batches).await?;
            rows = match w.mode {
                WriteMode::Delete => {
                    let on: Vec<String> = target.columns.iter().map(|(n, _)| format!("t.{0} = l.{0}", quote(n))).collect();
                    // Counted first: a trigger on the table could answer with a count of its own.
                    let found = format!("FROM {table} t WITH (UPDLOCK, HOLDLOCK) WHERE EXISTS (SELECT 1 FROM {LOAD} l WHERE {})", on.join(" AND "));
                    let count = self.rows(&format!("SELECT COUNT_BIG(*) AS n {found}"), &[]).await?;
                    self.run(&format!("DELETE t {found}")).await?;
                    method += " + DELETE";
                    count.first().and_then(|r| r.get::<i64, _>("n")).unwrap_or_default() as u64
                }
                WriteMode::Merge | WriteMode::Update => {
                    missing = self.merge(w, &table, &target).await?;
                    method += if w.mode == WriteMode::Update { " + UPDATE" } else { " + merge" };
                    sent
                }
                _ => {
                    self.insert(&table, &target, "").await?;
                    method += " + INSERT";
                    sent
                }
            };
            self.run(&format!("DROP TABLE {LOAD}")).await?;
        } else {
            rows = self.load(&table, &target, w.mode == WriteMode::Truncate, batches).await?;
        }
        Ok(Written { rows, method, missing })
    }

    /// Update rows that differ, then insert the missing ones, or count them for an update.
    async fn merge(&mut self, w: &TableWrite, table: &str, target: &Target) -> Result<Option<Missing>> {
        let is_key = |n: &str| w.keys.iter().any(|k| same(k, n));
        let keys: Vec<String> = target.columns.iter().filter(|(n, _)| is_key(n)).map(|(n, _)| quote(n)).collect();
        // The input has been checked, but the server may treat 'a' and 'A' as one key.
        let shown: Vec<String> = keys.iter().map(|k| format!("CAST({k} AS nvarchar(200))")).collect();
        let twice = self
            .rows(
                &format!(
                    "SELECT TOP 1 CONCAT({}, '') AS k FROM {LOAD} GROUP BY {} HAVING COUNT(*) > 1",
                    shown.join(", ', ', "),
                    keys.join(", ")
                ),
                &[],
            )
            .await?;
        if let Some(r) = twice.first() {
            bail!(
                "DUPLICATE_KEYS: this table's collation treats some keys of the input as the same, such as '{}'; \
                 a merge cannot tell which row should win",
                text(r, "k")
            );
        }
        let on = keys.iter().map(|k| format!("t.{k} = l.{k}")).collect::<Vec<_>>().join(" AND ");
        let mut missing = None;
        if w.mode == WriteMode::Update {
            let shown = keys.iter().map(|k| format!("CAST(l.{k} AS nvarchar(200))")).collect::<Vec<_>>().join(", ', ', ");
            // Before the update, and the rows that are found stay until then.
            let found = self
                .rows(
                    &format!(
                        "SELECT COUNT_BIG(*) AS n, MIN(CONCAT({shown}, '')) AS k FROM {LOAD} l \
                         WHERE NOT EXISTS (SELECT 1 FROM {table} t WITH (UPDLOCK, HOLDLOCK) WHERE {on})"
                    ),
                    &[],
                )
                .await?;
            missing = found.first().and_then(|r| Missing::of(r.get::<i64, _>("n").unwrap_or_default() as u64, text(r, "k")));
        }
        let rest: Vec<&(String, SqlType)> = target.columns.iter().filter(|(n, _)| !is_key(n)).collect();
        if !rest.is_empty() {
            let set: Vec<String> = rest.iter().map(|(n, _)| format!("{0} = l.{0}", quote(n))).collect();
            // A change of case, accent or trailing blanks is a change too.
            let exact = |from: &str| {
                let one = |(n, t): &&(String, SqlType)| {
                    let c = format!("{from}.{}", quote(n));
                    match t.name.as_str() {
                        // Written the way the server writes it.
                        "xml" => format!("CAST(CAST({c} AS xml) AS nvarchar(max)) COLLATE Latin1_General_100_BIN2"),
                        // As Unicode: with another collation, characters could turn into question marks.
                        "char" | "varchar" | "text" | "ntext" => {
                            let size = if (0..=4000).contains(&t.length) && !t.name.ends_with("text") { t.length.to_string() } else { "max".into() };
                            let c = format!("CAST({c} AS nvarchar({size}))");
                            // Blanks at the end of a `char` only fill it up.
                            let c = if t.name == "char" { format!("RTRIM({c})") } else { c };
                            format!("{c} COLLATE Latin1_General_100_BIN2, DATALENGTH({c})")
                        }
                        _ if t.is_text() => format!("{c} COLLATE Latin1_General_100_BIN2, DATALENGTH({c})"),
                        _ => c,
                    }
                };
                rest.iter().map(one).collect::<Vec<_>>().join(", ")
            };
            self.run(&format!(
                "UPDATE t SET {} FROM {table} t JOIN {LOAD} l ON {on} WHERE EXISTS (SELECT {} EXCEPT SELECT {})",
                set.join(", "),
                exact("l"),
                exact("t")
            ))
            .await?;
        }
        if w.mode == WriteMode::Update {
            return Ok(missing);
        }
        // In a fixed order, so that numbers the table gives out are the same every time.
        let missing = format!("WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE {on}) ORDER BY {}", keys.join(", "));
        self.insert(table, target, &missing).await?;
        Ok(None)
    }

    /// Copy rows from the temporary table.
    async fn insert(&mut self, table: &str, target: &Target, which: &str) -> Result<()> {
        let list = target.columns.iter().map(|(n, _)| quote(n)).collect::<Vec<_>>().join(", ");
        let insert = format!("INSERT INTO {table} ({list}) SELECT {list} FROM {LOAD} l {which}");
        self.run(&match target.keep_identity {
            true => format!("SET IDENTITY_INSERT {table} ON; {insert}; SET IDENTITY_INSERT {table} OFF"),
            false => insert,
        })
        .await
    }

    /// `alone` says that nobody else can be using the table, so it may be locked as a whole.
    async fn load(
        &mut self,
        table: &str,
        target: &Target,
        alone: bool,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<u64> {
        // Otherwise a bulk load skips them.
        let mut options = SqlBulkCopyOption::CheckConstraints
            | SqlBulkCopyOption::FireTriggers
            // Otherwise an empty value silently becomes the default of the column.
            | SqlBulkCopyOption::KeepNulls;
        if alone {
            options |= SqlBulkCopyOption::TableLock;
        }
        if target.keep_identity {
            options |= SqlBulkCopyOption::KeepIdentity;
        }
        let names: Vec<String> = target.columns.iter().map(|(n, _)| quote(n)).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let detours: Vec<Option<SqlType>> = target.columns.iter().map(|(_, t)| t.detour()).collect();
        let mut sent = 0u64;
        let zone = self.zone;
        let mut bulk = self.client.bulk_insert_with_options(table, &names, options, &[]).await.map_err(explain)?;
        for b in batches {
            let b = b?;
            let columns = b
                .columns()
                .iter()
                .zip(&target.columns)
                .map(|(c, (name, t))| Source::new(c.as_ref(), name, t))
                .collect::<Result<Vec<_>>>()?;
            for r in 0..b.num_rows() {
                let mut row = TokenRow::with_capacity(columns.len());
                for ((c, (name, t)), detour) in columns.iter().zip(&target.columns).zip(&detours) {
                    row.push(c.get(r, t, detour.as_ref().unwrap_or(t), zone).with_context(|| format!("row {}, column '{name}'", sent + 1))?);
                }
                sent += 1;
                bulk.send(row).await.map_err(explain).with_context(|| format!("row {sent}"))?;
            }
        }
        let stored = bulk.finalize().await.map_err(explain)?.total();
        if stored != sent {
            bail!("sent {sent} rows, but the database stored {stored}");
        }
        Ok(stored)
    }
}

fn text(r: &Row, column: &str) -> String {
    r.get::<&str, _>(column).unwrap_or_default().to_string()
}

fn sql_type(r: &Row) -> SqlType {
    SqlType {
        name: text(r, "type"),
        length: r.get::<i16, _>("max_length").unwrap_or_default() as i32,
        precision: r.get::<u8, _>("precision").unwrap_or_default(),
        scale: r.get::<u8, _>("scale").unwrap_or_default(),
        foreign: None,
    }
}

fn may_be_sent(t: &SqlType) -> bool {
    matches!(t.name.as_str(), "uniqueidentifier" | "xml" | "time")
}

/// One input column, in a form from which values are quickly taken.
enum Source {
    Bool(datafusion::arrow::array::BooleanArray),
    Int(datafusion::arrow::array::Int64Array),
    Float(datafusion::arrow::array::Float64Array),
    Decimal(datafusion::arrow::array::Decimal128Array, u8),
    Date(datafusion::arrow::array::Date32Array),
    Time(datafusion::arrow::array::TimestampMicrosecondArray),
    Text(datafusion::arrow::array::StringArray),
    Null,
}

impl Source {
    fn new(c: &dyn Array, name: &str, to: &SqlType) -> Result<Self> {
        let as_type = |t: DataType| cast(c, &t).with_context(|| format!("column '{name}'"));
        let from = c.data_type();
        Ok(match from {
            DataType::Null => Self::Null,
            // Whatever goes into a text column is written the way a CSV file would show it.
            _ if to.is_text() && !from.is_string() => {
                let show = ArrayFormatter::try_new(c, &FormatOptions::default())?;
                let cell = |i| if c.is_null(i) { Ok(None) } else { show.value(i).try_to_string().map(Some) };
                Self::Text((0..c.len()).map(cell).collect::<std::result::Result<_, _>>()?)
            }
            DataType::Boolean => Self::Bool(c.as_boolean().clone()),
            DataType::Date32 | DataType::Date64 if to.name == "date" => {
                Self::Date(as_type(DataType::Date32)?.as_primitive::<Date32Type>().clone())
            }
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => Self::Time(
                as_type(DataType::Timestamp(TimeUnit::Microsecond, None))?.as_primitive::<TimestampMicrosecondType>().clone(),
            ),
            t if t.is_numeric() && to.holds() == Holds::Float => Self::Float(as_type(DataType::Float64)?.as_primitive::<Float64Type>().clone()),
            DataType::Decimal128(_, s) => Self::Decimal(c.as_primitive::<Decimal128Type>().clone(), *s as u8),
            t if t.is_integer() => match to.holds() {
                // UInt64 may not fit 64 signed bits; a decimal holds it.
                Holds::Decimal(_) => Self::Decimal(
                    as_type(DataType::Decimal128(20, 0))?.as_primitive::<Decimal128Type>().clone(),
                    0,
                ),
                _ => {
                    let n = as_type(DataType::Int64)?;
                    if n.null_count() > c.null_count() {
                        bail!("column '{name}' has a number that does not fit {}", to.shown());
                    }
                    Self::Int(n.as_primitive::<Int64Type>().clone())
                }
            },
            _ => Self::Text(as_type(DataType::Utf8)?.as_string::<i32>().clone()),
        })
    }

    fn is_null(&self, r: usize) -> bool {
        match self {
            Self::Bool(a) => a.is_null(r),
            Self::Int(a) => a.is_null(r),
            Self::Float(a) => a.is_null(r),
            Self::Decimal(a, _) => a.is_null(r),
            Self::Date(a) => a.is_null(r),
            Self::Time(a) => a.is_null(r),
            Self::Text(a) => a.is_null(r),
            Self::Null => true,
        }
    }

    /// `to` is the column's type, `via` the type it is sent as.
    fn get(&self, r: usize, to: &SqlType, via: &SqlType, zone: chrono_tz::Tz) -> Result<ColumnData<'static>> {
        if self.is_null(r) {
            return Ok(null(via));
        }
        let too_big = |v: &dyn std::fmt::Display| anyhow!("{v} does not fit {}", to.shown());
        Ok(match (self, to.name.as_str()) {
            (Self::Bool(a), _) => ColumnData::Bit(Some(a.value(r))),
            (Self::Int(a), _) => whole(a.value(r) as i128, to).ok_or_else(|| too_big(&a.value(r)))?,
            (Self::Decimal(a, 0), "tinyint" | "smallint" | "int" | "bigint") => {
                whole(a.value(r), to).ok_or_else(|| too_big(&a.value(r)))?
            }
            (Self::Decimal(a, scale), _) => {
                let (precision, wanted) = match to.name.as_str() {
                    "money" | "smallmoney" => (19, 4),
                    _ => (to.precision, to.scale),
                };
                // Never fewer decimals: that has been checked before.
                let v = 10i128
                    .checked_pow(wanted.saturating_sub(*scale) as u32)
                    .and_then(|f| a.value(r).checked_mul(f))
                    .filter(|v| v.unsigned_abs() < 10u128.pow(precision as u32))
                    .ok_or_else(|| too_big(&a.value_as_string(r)))?;
                ColumnData::Numeric(Some(Numeric::new_with_scale(v, wanted)))
            }
            (Self::Float(a), "real") => ColumnData::F32(Some(a.value(r) as f32)),
            (Self::Float(a), _) => ColumnData::F64(Some(a.value(r))),
            (Self::Date(a), _) => ColumnData::Date(Some(date(a.value(r) as i64)?)),
            (Self::Time(a), _) => time(a.value(r), to, via.scale, zone)?,
            (Self::Text(a), "uniqueidentifier") => {
                ColumnData::Guid(Some(a.value(r).trim().parse::<Uuid>().map_err(|_| too_big(&a.value(r)))?))
            }
            (Self::Text(a), "time") => {
                let t: chrono::NaiveTime = a.value(r).trim().parse().map_err(|_| anyhow!("'{}' is not a time", a.value(r)))?;
                let micros = (t - chrono::NaiveTime::MIN).num_microseconds().unwrap_or_default();
                if !to.keeps(micros) {
                    bail!("{} has more decimals of a second than {} keeps", a.value(r), to.shown());
                }
                ColumnData::Time(Some(clock(micros, via.scale)))
            }
            (Self::Text(a), _) => {
                let v = a.value(r);
                let limit = to.length / 2;
                if to.name.starts_with('n') && to.length >= 0 && to.name != "ntext" && v.encode_utf16().count() > limit as usize {
                    bail!("text of {} characters does not fit {}", v.encode_utf16().count(), to.shown());
                }
                // The server would write a question mark.
                if to.foreign.is_some_and(|e| !v.is_ascii() && e.encode(v).2) {
                    bail!("a text cannot be written in the character set of {}; use nvarchar for it", to.shown());
                }
                ColumnData::String(Some(Cow::Owned(v.to_string())))
            }
            (Self::Null, _) => null(via),
        })
    }
}

fn whole(v: i128, to: &SqlType) -> Option<ColumnData<'static>> {
    Some(match to.name.as_str() {
        "tinyint" => ColumnData::U8(Some(v.try_into().ok()?)),
        "smallint" => ColumnData::I16(Some(v.try_into().ok()?)),
        "int" => ColumnData::I32(Some(v.try_into().ok()?)),
        _ => ColumnData::I64(Some(v.try_into().ok()?)),
    })
}

fn null(to: &SqlType) -> ColumnData<'static> {
    match to.name.as_str() {
        "bit" => ColumnData::Bit(None),
        "tinyint" => ColumnData::U8(None),
        "smallint" => ColumnData::I16(None),
        "int" => ColumnData::I32(None),
        "bigint" => ColumnData::I64(None),
        "real" => ColumnData::F32(None),
        "float" => ColumnData::F64(None),
        "decimal" | "numeric" | "money" | "smallmoney" => ColumnData::Numeric(None),
        "date" => ColumnData::Date(None),
        "datetime" => ColumnData::DateTime(None),
        "datetime2" => ColumnData::DateTime2(None),
        "datetimeoffset" => ColumnData::DateTimeOffset(None),
        "time" => ColumnData::Time(None),
        "uniqueidentifier" => ColumnData::Guid(None),
        _ => ColumnData::String(None),
    }
}

/// From days since 1970.
fn date(days: i64) -> Result<Date> {
    // 9999-12-31 is the last day the server knows.
    match days + DAYS_FROM_YEAR_1 {
        d @ 0..=3_652_058 => Ok(Date::new(d as u32)),
        _ => bail!("dates must be between the years 1 and 9999"),
    }
}

fn clock(micros: i64, scale: u8) -> Time {
    let n = micros as u64;
    Time::new(if scale > 6 { n * 10 } else { n / 10u64.pow(6 - scale as u32) }, scale)
}

fn time(micros: i64, to: &SqlType, scale: u8, zone: chrono_tz::Tz) -> Result<ColumnData<'static>> {
    let shown = || DateTime::from_timestamp_micros(micros).map(|t| t.naive_utc().to_string()).unwrap_or_default();
    if !to.keeps(micros) {
        bail!("{} has more decimals of a second than {} keeps; make the column datetime2(6) or cut them first", shown(), to.shown());
    }
    let (days, rest) = (micros.div_euclid(DAY), micros.rem_euclid(DAY));
    let out_of_range = || anyhow!("{} is outside the range of {}", shown(), to.shown());
    Ok(match to.name.as_str() {
        "datetime" => {
            // The year 1753 is the first.
            let d = i32::try_from(days + DAYS_FROM_1900).ok().filter(|d| *d >= -53_690).ok_or_else(out_of_range)?;
            ColumnData::DateTime(Some(OldDateTime::new(d, ((rest / 1_000 * 3 + 5) / 10) as u32)))
        }
        "datetimeoffset" => {
            let local = DateTime::from_timestamp_micros(micros).ok_or_else(out_of_range)?.naive_utc();
            let at = zone
                .from_local_datetime(&local)
                .earliest()
                .ok_or_else(|| anyhow!("{local} does not exist in {zone}, where the clock was put forward"))?;
            let utc = at.timestamp_micros();
            let moment = DateTime2::new(date(utc.div_euclid(DAY))?, clock(utc.rem_euclid(DAY), scale));
            ColumnData::DateTimeOffset(Some(DateTimeOffset::new(moment, (at.offset().fix().local_minus_utc() / 60) as i16)))
        }
        // Up to 2079-06-06.
        "smalldatetime" if u16::try_from(days + DAYS_FROM_1900).is_err() => return Err(out_of_range()),
        _ => ColumnData::DateTime2(Some(DateTime2::new(date(days)?, clock(rest, scale)))),
    })
}

fn explain(e: tiberius::error::Error) -> anyhow::Error {
    match e {
        tiberius::error::Error::Server(s) => anyhow!("{} (error {})", s.message().trim_end(), s.code()),
        tiberius::error::Error::BulkInput(m) => anyhow!("a value does not fit its column: {m}"),
        tiberius::error::Error::Encoding(m) => {
            anyhow!("a text cannot be written in the column's character set ({m}); use nvarchar for it")
        }
        e => anyhow::Error::new(e),
    }
}

const TYPES: TypeNames = TypeNames {
    boolean: "bit",
    date: "date",
    timestamp: "datetime2(6)",
    decimal: "decimal",
    integer: "bigint",
    float: "float",
    text: "nvarchar(max)",
    key_text: "nvarchar(255)",
    options: "",
};

fn arrow_type(name: &str, t: &SqlType) -> Result<DataType> {
    Ok(match t.name.as_str() {
        "bit" => DataType::Boolean,
        "tinyint" | "smallint" | "int" | "bigint" => DataType::Int64,
        "float" | "real" => DataType::Float64,
        "decimal" | "numeric" => DataType::Decimal128(t.precision, t.scale as i8),
        "money" => DataType::Decimal128(19, 4),
        "smallmoney" => DataType::Decimal128(10, 4),
        "date" => DataType::Date32,
        "datetime" | "smalldatetime" | "datetime2" | "datetimeoffset" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "time" | "uniqueidentifier" | "xml" => DataType::Utf8,
        _ if t.is_text() => DataType::Utf8,
        other => bail!(
            "column '{name}' has the type {other}; convert it in the SQL, for example with CONVERT(varchar(max), {}, 2)",
            quote(name)
        ),
    })
}

fn value(v: ColumnData<'static>, t: &DataType, from: &SqlType, zone: chrono_tz::Tz) -> Result<Value<'static>> {
    let n = |n: i128| -> Result<Value<'static>> {
        Ok(match t {
            DataType::Int64 => Value::Int(i64::try_from(n).context("number does not fit in 64 bits")?),
            DataType::Decimal128(p, s) => Value::Decimal(exact(&n.to_string(), *p, *s)?),
            _ => Value::Text(n.to_string().into()),
        })
    };
    let exact_number = |v: i128, scale: usize| -> Result<Value<'static>> {
        let digits = format!("{:0>1$}", v.unsigned_abs(), scale + 1);
        let (whole, part) = digits.split_at(digits.len() - scale);
        let shown = format!("{}{whole}{}{part}", if v < 0 { "-" } else { "" }, if scale > 0 { "." } else { "" });
        Ok(match t {
            DataType::Decimal128(p, s) => Value::Decimal(exact(&shown, *p, *s)?),
            DataType::Int64 => Value::Int(shown.parse().context("number does not fit in 64 bits")?),
            _ => Value::Text(shown.into()),
        })
    };
    let moment = |days: i64, micros: i64| -> Result<Value<'static>> {
        let at = days * DAY + micros;
        Ok(match t {
            DataType::Date32 => Value::Date(days as i32),
            DataType::Timestamp(_, _) => Value::Time(at),
            _ => {
                let shown = DateTime::from_timestamp_micros(at).context("time out of range")?.naive_utc();
                Value::Text(shown.format("%Y-%m-%d %H:%M:%S%.f").to_string().into())
            }
        })
    };
    // The server keeps up to seven decimals of a second; the seventh is cut off.
    let micros = |t: Time| {
        let i = t.increments() as i64;
        if t.scale() > 6 { i / 10i64.pow(t.scale() as u32 - 6) } else { i * 10i64.pow(6 - t.scale() as u32) }
    };
    Ok(match v {
        ColumnData::U8(Some(v)) => n(v as i128)?,
        ColumnData::I16(Some(v)) => n(v as i128)?,
        ColumnData::I32(Some(v)) => n(v as i128)?,
        ColumnData::I64(Some(v)) => n(v as i128)?,
        ColumnData::Bit(Some(v)) if *t == DataType::Boolean => Value::Bool(v),
        ColumnData::Bit(Some(v)) => n(v as i128)?,
        // The driver gives money as a floating-point number, which is exact up to 2^53.
        ColumnData::F64(Some(v)) if from.name.ends_with("money") => {
            let scaled = (v * 1e4).round();
            if scaled.abs() >= 9_007_199_254_740_992.0 {
                bail!("this amount is too large to read as money without rounding; use CAST(… AS decimal(19, 4)) in the SQL");
            }
            exact_number(scaled as i128, 4)?
        }
        ColumnData::F32(Some(v)) if *t == DataType::Float64 => Value::Float(v as f64),
        ColumnData::F64(Some(v)) if *t == DataType::Float64 => Value::Float(v),
        ColumnData::F32(Some(v)) => Value::Text(v.to_string().into()),
        ColumnData::F64(Some(v)) => Value::Text(v.to_string().into()),
        ColumnData::Numeric(Some(v)) => exact_number(v.value(), v.scale() as usize)?,
        // The blanks that fill up a char column are not part of the value.
        ColumnData::String(Some(s)) if from.name == "char" || from.name == "nchar" => {
            Value::Text(s.trim_end_matches(' ').to_string().into())
        }
        ColumnData::String(Some(s)) => Value::Text(s),
        ColumnData::Guid(Some(u)) => Value::Text(u.to_string().into()),
        ColumnData::Xml(Some(x)) => Value::Text(x.into_owned().into_string().into()),
        ColumnData::Date(Some(d)) if *t == DataType::Utf8 => {
            let at = DateTime::from_timestamp_micros((d.days() as i64 - DAYS_FROM_YEAR_1) * DAY).context("date out of range")?;
            Value::Text(at.format("%Y-%m-%d").to_string().into())
        }
        ColumnData::Date(Some(d)) => moment(d.days() as i64 - DAYS_FROM_YEAR_1, 0)?,
        ColumnData::DateTime(Some(d)) => {
            // Back to the milliseconds the server shows.
            moment(d.days() as i64 - DAYS_FROM_1900, (d.seconds_fragments() as i64 * 10 + 1) / 3 * 1_000)?
        }
        ColumnData::SmallDateTime(Some(d)) => {
            moment(d.days() as i64 - DAYS_FROM_1900, d.seconds_fragments() as i64 * 60_000_000)?
        }
        ColumnData::DateTime2(Some(d)) => moment(d.date().days() as i64 - DAYS_FROM_YEAR_1, micros(d.time()))?,
        ColumnData::DateTimeOffset(Some(d)) => {
            let d = d.datetime2();
            let utc = (d.date().days() as i64 - DAYS_FROM_YEAR_1) * DAY + micros(d.time());
            let local = DateTime::from_timestamp_micros(utc).context("time out of range")?.with_timezone(&zone).naive_local();
            let local = local.and_utc().timestamp_micros();
            moment(local.div_euclid(DAY), local.rem_euclid(DAY))?
        }
        ColumnData::Time(Some(v)) => {
            let at = DateTime::from_timestamp_micros(micros(v)).context("time out of range")?;
            Value::Text(at.format("%H:%M:%S%.f").to_string().into())
        }
        ColumnData::Binary(Some(_)) => bail!("binary data cannot be read"),
        _ => Value::Null,
    })
}
