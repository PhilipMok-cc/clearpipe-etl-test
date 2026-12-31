# Write a pipeline (`.pipe.md`)

A pipeline is a Markdown file located at `pipelines/<id>.pipe.md`. This document itself is an executable pipeline: you can copy the entire "Complete Example" at the end and modify it.

## Steps

Execute commands for each step and only proceed to the next step once you see "Success". The paths for the following commands are relative to the project root (the folder containing `clearpipe.toml`). If no project exists, create an empty `clearpipe.toml` and a `pipelines/` folder without any other configuration. Paths cannot contain `..`; use absolute paths for files outside the project.

1. View the first few lines of the source file: `head -5 data/xxx.csv`. Do not guess column names.
   To know what the whole file holds, run `clearpipe overview data/xxx.csv`: empty and different values of each column, what looks wrong, and suggested checks. A suggestion is not a business rule: ask the user before you add one.
2. Copy the "Complete Example" to `pipelines/<id>.pipe.md`, and modify the `id`, source, columns, and output.
3. `clearpipe validate pipelines/<id>.pipe.md`. Success: the first word is `VALID`.
4. `clearpipe lint pipelines/<id>.pipe.md`. Success: no `[ERROR]`. Check each `[WARN]` item individually.
5. `clearpipe debug pipelines/<id>.pipe.md --peek <node> --limit 5`. Inspect intermediate data for each node; this command does not write any files.
6. `clearpipe test pipelines/<id>.pipe.md`. Success: `0 failed`.
7. `clearpipe run pipelines/<id>.pipe.md -p biz_date=2026-12-22`. Success: `RUN SUCCEEDED`, and the row counts for each sink are reasonable. The output folder will contain `_audit_*.json` (execution record), `_manifest.json`, and `_runs/` (temporary files); you can ignore these.

If an error occurs: find the error message in [errors.md](errors.md). Change only one thing at a time, then restart from step 3.

`validate` checks the syntax, the column names that are known, the settings of the environment, and that the functions in SQL and `transform.map` exist and take values of these types. The types of a source without `[schema]` are not known; then only the names of the functions are checked. It reads no files and does not look at values, so step 5 cannot be left out.

## File Rules

1. Settings are written between `~~~~toml <type>` and `~~~~`, both lines must start at the beginning of the line. Types are only `pipeline`, `node`, `fn`, and `test`.
2. There must be a `pipeline` section. Each node is a `node` section. The order of sections does not matter; the execution order is determined by inputs.
3. Within a section, write `name = value` first, and write tables like `[schema]` or `[inputs]` last. A `uri = …` written after `[schema]` will be treated as a column.
4. `id` must only use lowercase English letters, numbers, and `_`, and must not be duplicated. Common prefixes: `src_` source, `tr_` transform, `snk_` output.
5. `~~~~` cannot appear within the configuration section.
6. Mapping and testing tables are written outside the configuration section; the header must strictly follow the format, e.g., `` #### Mapping: `tr_map.valid` ``.
7. The `|` inside tables must be written as `\|`; write `NULL` for empty values.

## A pipeline that is not finished: `unfinished`

When a step is not written yet, or somebody has to confirm a business rule, say what is to be done in the `pipeline` section or in the `node` section it is about:

```toml
id = "tr_rate"
type = "transform.map"
unfinished = "Which file gives the rate of a branch? Ask the risk team"   # several: ["…", "…"]
```

With `unfinished`, `validate` does not pass and lists every item, and neither the pipeline nor its schedules start. The step has a red mark on the diagram with this text. `clearpipe dictionary` still follows its columns and says that it is not finished. Delete an item when it is done, and the whole setting when all are done. **Never delete it just to make a command succeed.**

## How to reference names

| To reference | Where | Syntax |
| --- | --- | --- |
| Another node | `input`, `left`, `[inputs]`, etc. | `"src_txn"` |
| A specific output of a node | Same as above | `"tr_map.valid"`, `"src_txn.reject"` |
| Parameter | SQL, `when`, `expr` | `$biz_date` without quotes |
| Parameter | `uri` | `${param.biz_date}` |
| Environment setting (`params/<name>.toml`) | `uri` | `${env.raw_dir}` |

For table names in `transform.sql`, use the name to the left of `[inputs]`, do not use the node id.

For nodes with multiple outputs, the output name must be specified:

| node | output |
| --- | --- |
| `transform.map` | each `[outputs.<name>]` |
| `transform.lookup` | itself; when `on_miss = "reject"`, there is an additional `.reject` |
| `source.file` | itself; when `on_parse_error` is present, there is an additional `.reject` |
| `source.file` reading fixed-width files, when using `[records.<name>]` | one for each record type |
| `subflow` | the name specified in the subflow file `outputs` |
| `sink.db` | only `.reject`, see [nodes-db.md](nodes-db.md) |
| `transform.waterfall` | `.allocations`, `.demand_residuals`, `.supply_residuals` |

## Column types

`string`, `int`, `boolean`, `date`, `timestamp`, `decimal(18, 2)`, `double`. **All amounts must use `decimal`**; `double` is only for rates, probabilities and the results of models. There is no `float`. Any integer column in Parquet (e.g., int32) should be written as `int`. Use the same set of types for `[params]`.

- Adding `?` after indicates it can be null, adding `!` indicates it cannot be null; not writing anything is equivalent to `!`.
- Decimal places must be sufficient to accommodate the representation in the file. If a file writes `0.4200`, you must use `decimal(9, 4)`; using `decimal(18, 2)` will result in a bad row because the system will not automatically round.
- A `timestamp` keeps microseconds and reaches from year 1 to 9999, so `9999-12-31` can stand for "no end yet" and can be compared with a `date`. In a file it needs a time, such as `9999-12-31 00:00:00`; a day alone is a bad row (`INVALID_TIMESTAMP`), and no 00:00 is added for you. When the whole column has days only, use `date`. When only some have a time, read it as `string` and convert it in a `transform.map` with the type `timestamp`, which takes both.
- Add `pii` for personal data, e.g., `"string! pii"`. Mark it only where the column is first read; the mark stays when the column is renamed and when it passes through other pipelines.
- The column meaning is written in the comment on the same line: `cust_id = "string!"  # customer ID`, which will be used in the data dictionary.

## Parameters

```toml
[params]
biz_date   = { type = "date", default = "${sys.today_biz_date}" }
min_amount = { type = "decimal(18, 2)", default = "0.01" }
region     = { type = "string", required = true }
```

- Each parameter must have a `default` or `required = true`.
- To keep how far the last run came, such as the last time, use `from` of a parameter; see [datasets.md](datasets.md#keep-a-value-for-the-next-run).
- When groups of sources use different dates, write one parameter for each date; all are worked out from `biz_date`: `default = "previous"` (the business day before), `"last_month_end_business"` (last business day of the month before), `"last_month_end_calendar"` (its last calendar day), with `- 1` (business day) or `- 1d` (calendar day) after it if needed. Use `${param.month_end}` in file names and `$month_end` in SQL. Do not calculate a month end in SQL yourself.
- When providing parameters, dates can be written as `20261222` or `2026-12-22`. Dates within test tables and SQL must always be written as `2026-12-22`.
- `${param.biz_date}` within a `uri` will become `20261222`. For filenames, use other formats followed by a colon: `${param.biz_date:yyyy-MM-dd}` is `2026-12-22`, and `${param.biz_date:yyyyMM}` is `202612`.
- To use `${env.…}`, the `pipeline` section must have `param_sets = ["…"]`. The example project has `ps_dwh_storage`, with `raw_dir` and `out_dir`. A new project has none: leave out `param_sets` and write the paths themselves, `data/in/…` and `data/out/…`.

## Full Example

Read transactions → add the customer tier → split into valid and rejected → write two files, plus testing and reconciliation.

~~~~toml pipeline
id = "guide_flow"
version = "1.0.0"
param_sets = ["ps_dwh_storage"]

[params]
biz_date   = { type = "date", default = "${sys.today_biz_date}" }
min_amount = { type = "decimal(18, 2)", default = "0.01" }
~~~~

### Source: Transaction

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "${env.raw_dir}/sample_txn.csv"

[schema]
txn_id   = "string!"
cust_id  = "string! pii"
amount   = "decimal(18, 2)?"
currency = "string!"
txn_ts   = "timestamp!"
~~~~

### Source: Customer

~~~~toml node
id = "src_cust"
type = "source.file"
uri = "${env.raw_dir}/sample_cust.csv"

[schema]
cust_id   = "string! pii"
cust_tier = "string!"
risk_flag = "boolean!"
~~~~

### Add the customer tier

~~~~toml node
id = "tr_join"
type = "transform.join"
left = "src_txn"
right = "src_cust"
how = "left"
keys = ["cust_id"]
select = ["cust_tier"]
~~~~

### Split

`when` is evaluated from top to bottom; the first condition met determines the destination of that row. The last one uses `otherwise = true` to receive all remaining rows.

~~~~toml node
id = "tr_map"
type = "transform.map"
input = "tr_join"

[outputs.valid]
when = "amount IS NOT NULL AND amount >= $min_amount"

[outputs.reject]
otherwise = true
~~~~

#### Mapping: `tr_map.valid`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string` | `txn_id` | Transaction ID |
| `cust_tier` | `string` | `COALESCE(cust_tier, 'UNKNOWN')` | When customer is not found |
| `amount` | `decimal(18, 2)` | `amount` | Original currency amount |
| `currency` | `string` | `currency` | Currency |

#### Mapping: `tr_map.reject`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string` | `txn_id` | Transaction ID |
| `amount` | `decimal(18, 2)?` | `amount` | Original currency amount |
| `reason` | `string` | `CASE WHEN amount IS NULL THEN 'NO_AMOUNT' ELSE 'BELOW_MIN' END` | Reason |

### Output

~~~~toml node
id = "snk_valid"
type = "sink.file"
input = "tr_map.valid"
uri = "${env.out_dir}/guide_valid_${param.biz_date}.csv"
~~~~

~~~~toml node
id = "snk_reject"
type = "sink.file"
input = "tr_map.reject"
uri = "${env.out_dir}/guide_reject_${param.biz_date}.csv"
~~~~

### Tests

For how to write tests, see [tests.md](tests.md). When the user provides examples, the test Input should only contain the user's examples; do not add other rows. Do not guess whether a value is valid, and do not copy a value from the source file and assume it is invalid.

~~~~toml test
id = "tc_map"
target = "tr_map"
~~~~

#### Input: `tc_map.main`

| txn_id | cust_tier | amount | currency |
| :--- | :--- | ---: | :--- |
| T1 | PREMIER | 5.00 | HKD |
| T2 | NULL | 6.00 | USD |
| T3 | RETAIL | -1.00 | HKD |

#### Expect: `tc_map.valid`

| txn_id | cust_tier | amount | currency |
| :--- | :--- | ---: | :--- |
| T1 | PREMIER | 5.00 | HKD |
| T2 | UNKNOWN | 6.00 | USD |

#### Expect: `tc_map.reject`

| txn_id | amount | reason |
| :--- | ---: | :--- |
| T3 | -1.00 | BELOW_MIN |

### reconciliation

~~~~toml test
id = "cnt_rows"
type = "contract"
assert = "src_txn.COUNT() == snk_valid.COUNT() + snk_reject.COUNT()"
~~~~

The left side is the source, and the right side is all the output split from it. `COUNT()` does not include bad rows; when the source has `[on_parse_error]`, use `RAW_COUNT()` on the left side and add a sink that catches bad rows on the right side.

`transform.aggregate`, `transform.dedup` and a join with `keep_all` change the row count, so you cannot use the sinks following them for reconciliation. Instead, reconcile at the split step: `src_txn.COUNT() == tr_map.valid.COUNT() + tr_map.reject.COUNT()`.
