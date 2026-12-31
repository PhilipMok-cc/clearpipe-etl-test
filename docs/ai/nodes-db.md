# Database node

Supports PostgreSQL, MySQL, MariaDB, SQL Server, Oracle, Db2. The node syntax is the same, only the connection `type` is different: `postgres`, `mysql`, `mariadb`, `sqlserver`, `oracle`, `db2`. For Db2, place an IBM `clidriver` folder separately, see [NODES.md](../NODES.md). All options are in [NODES.md](../NODES.md).

## Set up connection first

1. `cp connections.toml.example connections.toml`, then change to the real host and name.
2. **Do not write passwords into any file.** Users type passwords on the page of the connection, or set them in environment variables; the default name is `<connection_name>_PASSWORD`, for example `DWH_PASSWORD`. AI must not ask for or display passwords.
3. `clearpipe debug <pipeline> --peek <source.db id> --limit 5` can be used to test the connection. If the pipeline has `pre_sql` or `exec.db`, the preview might execute them before reverting, so do not test in production.

## Examples

This line can be `validate`ed, but a database is required to execute.

~~~~toml pipeline
id = "guide_nodes_db"

[params]
biz_date = { type = "date", default = "2026-12-22" }
~~~~

~~~~toml node
id = "src_acct"
type = "source.db"
connection = "dwh"
sql = "SELECT acct_no, balance, biz_date FROM account WHERE biz_date = $biz_date"
~~~~

SQL takes parameters in two ways, which must not be mixed up (the same in `sql`, `pre_sql` and `post_sql`):

- A value is `$biz_date`, without quotes.
- The name of a schema or table is `${env.dwh_schema}.account` or `acct_${param.region}`. When `dev` and `prod` have different schemas, use `${env.…}` with the value in a file in `params/`. The value can only be a name, not a condition or other SQL.

Read an entire table: use `table = "public.account"` instead of `sql`; `${env.dwh_schema}.account` works too. To clean the rows, check their number or compare with the last load, see [rules.md](rules.md).

~~~~toml node
id = "snk_acct"
type = "sink.db"
input = "src_acct"
connection = "dwh"
table = "public.fact_account"
mode = "merge"
keys = ["acct_no", "biz_date"]
~~~~

| `mode` | Method | Rerun |
| --- | --- | --- |
| `merge` | If the same key exists, update; if not, insert. If `keys` is not specified, use the table's primary key; if `keys` is specified, the table must have the same unique index | Safe |
| `replace` | Delete old data in the same range first, then insert. `keys` is the range covered by the input, e.g., `["biz_date"]`; if one file per region is used, write `["region", "biz_date"]`, otherwise it will delete other regions | Safe |
| `insert` (default) | Only insert | Duplicate |
| `truncate` | Clear then load | Safe |
| `update` | Only change rows that are there, add none. `keys` as for `merge`; the input needs only the key and the columns to change. A row that is not found stops the run (`ROWS_NOT_FOUND`) and nothing is changed; `on_miss = "ignore"` leaves it out with a warning | Safe |

Use `replace` for daily details: rows removed in the corrected file will still remain in the table if using `merge`. Use `merge` for master files like customer or account.

If customers or accounts canceled from the source must also be deleted from the table, first use `transform.change_capture` to compare two days ([nodes-more.md](nodes-more.md)), then connect directly to `sink.db`:

```toml
input = "chg"                            # change_capture id
mode = "merge"
keys = ["acct_no"]
delete_when = "change_type = 'delete'"   # matching rows are deleted by keys, others are updated or inserted as usual
```

`change_type` and `changed_columns` do not need to be removed beforehand; they will not be written if they do not exist in the table. `delete_when` can only be used with `merge`. Before deleting data, ask the user if they truly want to delete it instead of keeping it and marking it as canceled.

## Rows that cannot be loaded into the table

For example, mandatory columns are null, text is too long, or there are two rows for the same key. The default is to stop and indicate the row number. If the user agrees to split, add a node to catch them:

~~~~toml node
id = "snk_acct_bad"
type = "sink.file"
input = "snk_acct.reject"
uri = "data/out/guide_acct_bad_${param.biz_date}.csv"
~~~~

The output includes an extra column `_reject_reason`. Errors from foreign keys, `CHECK`, or triggers will not be split and will still cause a full rollback.

## Execute SQL before and after loading

For SQL that serves only a single read/write, write it in that node:

```toml
pre_sql = "DELETE FROM public.fact_account WHERE biz_date = $biz_date"
post_sql = "ANALYZE public.fact_account"
```

Both `source.db` and `sink.db` have these two items. For independent steps, such as executing a stored procedure after loading, use `exec.db`:

~~~~toml node
id = "ex_refresh"
type = "exec.db"
connection = "dwh"
sql = "CALL refresh_summary($biz_date)"
after = ["snk_acct"]
~~~~

1. `after` can only be written to the same connection's `sink.db` or `exec.db`. If not written, it executes at the beginning.
2. To wait for `exec.db` to complete before reading, write `after = ["ex_refresh"]` in `source.db`.
3. SQL using `$parameter` can only have one statement per time. For multiple statements, write them as a list: `["first statement", "second statement"]`.
4. Do not write `COMMIT` or `ROLLBACK`. All SQL and writes within the same connection are part of the same transaction; if any step fails, everything will be rolled back.
5. `CREATE`, `ALTER`, `DROP`, and `TRUNCATE` for MySQL, MariaDB, and Oracle cannot be rolled back; do not use them unless the user agrees.

Before writing data to the production database, user consent must be obtained.
