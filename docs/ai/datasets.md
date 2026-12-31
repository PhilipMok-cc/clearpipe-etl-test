# Pass data to another pipeline (dataset) by name

Intermediate files written by one pipeline and read by another use names instead of paths. The system determines where the files are stored, the filename, and the format (Parquet). The source files and files passed to other systems still use `uri`.

## Write

Use `dataset` instead of `uri` in `sink.file`. The pipeline must have the `biz_date` parameter, and the system will save one copy every business day:

````markdown
# Daily customer (`guide_ds_load`)

~~~~toml pipeline
id = "guide_ds_load"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src_cust"
type = "source.file"
uri = "data/sample_cust.csv"

[schema]
cust_id = "string! pii"
cust_tier = "string"
risk_flag = "boolean"
~~~~

~~~~toml node
id = "snk_cust"
type = "sink.file"
input = "src_cust"
dataset = "risk.guide_customer"
~~~~
````

## Read

Use the same name in `source.file`. No need to write `[schema]`: columns, types, and `pii` are known by the writing pipeline, and `validate` will check them.

`````markdown
# Customer count per level (`guide_ds_count`)

~~~~toml pipeline
id = "guide_ds_count"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
~~~~

~~~~toml node
id = "src_cust"
type = "source.file"
dataset = "risk.guide_customer"
~~~~

~~~~toml node
id = "tr_count"
type = "transform.aggregate"
input = "src_cust"
group_by = ["cust_tier"]

[results]
customers = "count(*)"
~~~~

~~~~toml node
id = "snk_count"
type = "sink.file"
input = "tr_count"
uri = "data/out/guide_ds_count_${param.biz_date}.csv"
~~~~
`````

## Keep a value for the next run

For example, up to which time the last run loaded. Write the value into a dataset with a single row, and take it back with `from` of a parameter (`"dataset name.column"`). It is the value of the newest day **before** `biz_date`, so the same day run again uses the same value, an old day never uses a newer one, and a run that fails changes nothing.

For `source.db` with SQL Server, write `CAST(ts AS datetime2(6))` instead of `ts` everywhere in the SQL, and `CAST(ts AT TIME ZONE 'China Standard Time' AS datetime2(6))` (the time zone of the pipeline) for a `datetimeoffset` column. Otherwise rows are read twice or left out.

``````markdown
# Load only the new transactions (`guide_ds_new`)

~~~~toml pipeline
id = "guide_ds_new"
version = "1.0.0"

[params]
biz_date = { type = "date", required = true }
last_ts = { type = "timestamp", from = "state.guide_orders.last_ts", default = "2020-01-01 00:00:00" }
~~~~

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "data/sample_txn.csv"

[schema]
txn_id = "string!"
amount = "decimal(18, 2)"
txn_ts = "timestamp"
~~~~

~~~~toml node
id = "tr_new"
type = "transform.sql"
sql = '''
  SELECT txn_id, amount, txn_ts
  FROM t
  WHERE txn_ts > $last_ts
    AND txn_ts < CAST($biz_date AS TIMESTAMP) + INTERVAL '1 day'
'''

[inputs]
t = "src_txn"
~~~~

~~~~toml node
id = "tr_last"
type = "transform.sql"
sql = '''
  SELECT COALESCE(max(txn_ts), $last_ts) AS last_ts
  FROM n
'''

[inputs]
n = "tr_new"
~~~~

~~~~toml node
id = "snk_new"
type = "sink.file"
input = "tr_new"
uri = "data/out/guide_ds_new_${param.biz_date}.csv"
~~~~

~~~~toml node
id = "snk_last"
type = "sink.file"
input = "tr_last"
dataset = "state.guide_orders"
~~~~
``````

- `default` is only for the first run. Without it, give the value of the first run with `-p last_ts=…`.
- `biz_date` is needed. Give the SQL an upper limit (before the day after `biz_date`), or an old day that is run again also reads what came later.
- There must be exactly one row, and no null. For a day without data, keep the old value with `COALESCE` as above.
- If the dataset is written with `part = "${param.region}"`, the parameter needs the same `part`.
- A schedule needs `previous = "required"`. Services (API, arriving files, Kafka) cannot use `from`.

## Rules

1. The name is "prefix.name", using only lowercase English, numbers, and `_`, for example `risk.customer`. The prefix is used for classification; do not write paths.
2. You cannot write `uri`, `connection`, `format`, or `format_file` at the same time. Cleaning and checks go into a file of rules, which every pipeline that reads the dataset follows; see [rules.md](rules.md).
3. A dataset is written by only one pipeline.
4. If `date` is not written, it reads the same `biz_date`. For the previous business day, use `date = "previous"`; for the last business day of the month before, `"last_month_end_business"`; for its last calendar day, `"last_month_end_calendar"`; `- 1` (business day) or `- 1d` (calendar day) can follow. There is no `last_month_end`; ask the user which of the two is meant if it was not said; for a specific date, use `date = "2026-12-22"`; to be determined by a parameter, use `date = "${param.base_date}"`.
5. When executing separately by region, the writing side adds `part = "${param.region}"` to write a copy for each. The reading side reads everything if `part` is not written, and only reads one part if it is written.
6. If the writing pipeline does not have `biz_date`, the dataset will only have one copy, which is overwritten every time.
7. Inside a schedule, a read job must include `after = ["write job id"]`. For a schedule using `date = "previous"` or a last month end, you must include `previous = "required"`.
8. You cannot write `FROM risk.customer` directly in `transform.sql`. Read it via `source.file` first, then reference it in `[inputs]`.

## View

```bash
clearpipe dataset list
clearpipe query "SELECT * FROM risk.guide_customer WHERE _biz_date = '2026-12-22' LIMIT 20"
```

`_biz_date` and `_part` are derived from the filename. Columns marked as `pii` will be replaced with codes. `query` is read-only and will not modify data.
