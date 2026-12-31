//! What is in a database, for choosing a table instead of typing its name.

use anyhow::{bail, Result};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use ir::DbKind;

use crate::db::{select_all, BoundSql, Database};
use crate::upper;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableName {
    /// As `table` of a node takes it.
    pub name: String,
    pub is_view: bool,
}

/// Schema, table, `view` or `table`, and `1` for the schema that a name without one is looked up in;
/// `most` rows. Without the tables of the server itself, and unless `all` without those that this user
/// may not read.
fn list_sql(kind: DbKind, most: usize, all: bool) -> String {
    match kind {
        DbKind::Postgres => format!(
            "SELECT n.nspname::text AS s, c.relname::text AS t, CASE WHEN c.relkind IN ('v', 'm') THEN 'view' ELSE 'table' END::text AS k, '0'::text AS own \
             FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' \
             AND has_schema_privilege(n.oid, 'USAGE') AND has_table_privilege(c.oid, 'SELECT') ORDER BY 1, 2 LIMIT {most}"
        ),
        DbKind::MySql => format!(
            "SELECT TABLE_SCHEMA AS s, TABLE_NAME AS t, CASE WHEN TABLE_TYPE = 'VIEW' THEN 'view' ELSE 'table' END AS k, \
             CASE WHEN TABLE_SCHEMA = DATABASE() THEN '1' ELSE '0' END AS own FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys') ORDER BY 4 DESC, 1, 2 LIMIT {most}"
        ),
        DbKind::SqlServer => format!(
            "SELECT TOP ({most}) s.name AS s, o.name AS t, CASE WHEN o.type = 'V' THEN 'view' ELSE 'table' END AS k, '0' AS own \
             FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id \
             WHERE o.type IN ('U', 'V') AND o.is_ms_shipped = 0 ORDER BY s.name, o.name"
        ),
        // A materialized view is also listed as a table.
        DbKind::Oracle => format!(
            "SELECT s, t, k, own FROM (SELECT owner AS s, object_name AS t, \
             CASE WHEN MAX(CASE WHEN object_type = 'TABLE' THEN 0 ELSE 1 END) = 1 THEN 'view' ELSE 'table' END AS k, \
             CASE WHEN owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') THEN '1' ELSE '0' END AS own \
             FROM all_objects WHERE object_type IN ('TABLE', 'VIEW', 'MATERIALIZED VIEW') AND object_name NOT LIKE 'BIN$%' \
             AND owner NOT IN (SELECT username FROM all_users WHERE oracle_maintained = 'Y') \
             GROUP BY owner, object_name ORDER BY 4 DESC, 1, 2) WHERE ROWNUM <= {most}"
        ),
        DbKind::Db2 => {
            let (me, may_read) = if all { ("", "") } else { DB2_MAY_READ };
            format!(
                "{me} SELECT RTRIM(TABSCHEMA) AS S, TABNAME AS T, CASE WHEN TYPE = 'V' THEN 'view' ELSE 'table' END AS K, \
                 CASE WHEN TABSCHEMA = CURRENT SCHEMA THEN '1' ELSE '0' END AS OWN FROM SYSCAT.TABLES O \
                 WHERE TYPE IN ('T', 'V', 'S', 'A', 'N') AND TABSCHEMA NOT LIKE 'SYS%' {may_read} ORDER BY 4 DESC, 1, 2 FETCH FIRST {most} ROWS ONLY"
            )
        }
    }
}

/// Db2 shows every user the names of all tables. A right can come through a group or a role, or hold for
/// a whole schema or database. An alias has no rights of its own.
const DB2_MAY_READ: (&str, &str) = (
    "WITH ME (NAME, KIND) AS (SELECT USER, 'U' FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT 'PUBLIC', 'G' FROM SYSIBM.SYSDUMMY1 \
     UNION ALL SELECT G.\"GROUP\", 'G' FROM TABLE(SYSPROC.AUTH_LIST_GROUPS_FOR_AUTHID(USER)) G \
     UNION ALL SELECT R.ROLENAME, 'R' FROM TABLE(SYSPROC.AUTH_LIST_ROLES_FOR_AUTHID(USER, 'U')) R)",
    "AND (TYPE = 'A' \
     OR EXISTS (SELECT 1 FROM SYSCAT.TABAUTH A JOIN ME ON A.GRANTEE = ME.NAME AND A.GRANTEETYPE = ME.KIND \
     WHERE A.TABSCHEMA = O.TABSCHEMA AND A.TABNAME = O.TABNAME AND (A.SELECTAUTH <> 'N' OR A.CONTROLAUTH = 'Y')) \
     OR EXISTS (SELECT 1 FROM SYSCAT.SCHEMAAUTH A JOIN ME ON A.GRANTEE = ME.NAME AND A.GRANTEETYPE = ME.KIND \
     WHERE A.SCHEMANAME = O.TABSCHEMA AND (A.SELECTINAUTH <> 'N' OR A.DATAACCESSAUTH = 'Y')) \
     OR EXISTS (SELECT 1 FROM SYSCAT.DBAUTH A JOIN ME ON A.GRANTEE = ME.NAME AND A.GRANTEETYPE = ME.KIND WHERE A.DATAACCESSAUTH = 'Y'))",
);

/// The name as a node has to give it, or nothing when no node can: a point divides schema and table.
fn name_of(kind: DbKind, schema: &str, table: &str, own: bool) -> Option<String> {
    if [schema, table].iter().any(|n| n.contains('.')) {
        return None;
    }
    let one = |n: &str| match kind {
        DbKind::Oracle | DbKind::Db2 => upper::named(n),
        _ => n.to_string(),
    };
    // Its own schema can have another name in another environment.
    Some(if own { one(table) } else { format!("{}.{}", one(schema), one(table)) })
}

impl Database {
    fn kind(&self) -> DbKind {
        match self {
            Self::Postgres(_) => DbKind::Postgres,
            Self::MySql(_) => DbKind::MySql,
            Self::SqlServer(_) => DbKind::SqlServer,
            Self::Oracle(_) => DbKind::Oracle,
            Self::Db2(_) => DbKind::Db2,
        }
    }

    /// The tables and views that this user can see, at most `most`, and whether there are more.
    pub async fn tables(&mut self, most: usize) -> Result<(Vec<TableName>, bool)> {
        match self.list(most, false).await {
            // Older versions have no rights for a whole schema, and the functions can be closed to users.
            Err(_) if self.kind() == DbKind::Db2 => self.list(most, true).await,
            done => done,
        }
    }

    async fn list(&mut self, most: usize, all: bool) -> Result<(Vec<TableName>, bool)> {
        let kind = self.kind();
        let (mut out, mut rows) = (Vec::new(), 0);
        let q = BoundSql { sql: list_sql(kind, most + 1, all), values: Vec::new() };
        self.read_query(&q, &[], false, |b| {
            let columns = b.columns().iter().map(|c| cast(c, &DataType::Utf8)).collect::<Result<Vec<_>, _>>()?;
            let [s, t, k, own] = columns.as_slice() else { bail!("the list of tables has {} columns", columns.len()) };
            let (s, t, k, own) = (s.as_string::<i32>(), t.as_string::<i32>(), k.as_string::<i32>(), own.as_string::<i32>());
            for r in 0..b.num_rows() {
                rows += 1;
                if rows <= most {
                    out.extend(name_of(kind, s.value(r), t.value(r), own.value(r).trim() == "1").map(|name| TableName { name, is_view: k.value(r).trim() == "view" }));
                }
            }
            Ok(())
        })
        .await?;
        Ok((out, rows > most))
    }

    /// The columns of a table with the types they are read as. No row is read.
    pub async fn table_columns(&mut self, table: &str) -> Result<SchemaRef> {
        let mut schema = None;
        let q = BoundSql { sql: format!("{} WHERE 1 = 0", select_all(self.kind(), table)), values: Vec::new() };
        self.read_query(&q, &[], false, |b| {
            schema.get_or_insert(b.schema());
            Ok(())
        })
        .await?;
        schema.ok_or_else(|| anyhow::anyhow!("the database did not say which columns '{table}' has"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chosen_name_is_the_one_that_a_node_takes() {
        use DbKind::*;
        for (kind, schema, table, own, want) in [
            (Postgres, "public", "Customer", false, Some("public.Customer")),
            (MySql, "dwh", "txn", true, Some("txn")),
            (MySql, "ref", "fx", false, Some("ref.fx")),
            (SqlServer, "dbo", "txn", false, Some("dbo.txn")),
            (Oracle, "ETL", "FACT_TXN", true, Some("fact_txn")),
            (Oracle, "RISK", "Mixed", false, Some("risk.\"Mixed\"")),
            (Db2, "DWH", "A.B", true, None),
        ] {
            assert_eq!(name_of(kind, schema, table, own).as_deref(), want, "{kind:?} {schema} {table}");
        }
        // What is chosen has to be found again.
        for name in ["FACT_TXN", "Mixed", "A B"] {
            assert_eq!(upper::stored(&upper::named(name)), name);
        }
    }
}
