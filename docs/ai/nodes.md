# Common nodes

This document is also an executable pipeline; each section can be copied. First select a node from the table below, then only read that section. All options are in [NODES.md](../NODES.md).

| Task | node | Location |
| --- | --- | --- |
| Read files: CSV, Parquet | `source.file` | This document |
| Read files: fixed-width file, JSON, XML, Excel | `source.file` | [nodes-more.md](nodes-more.md) |
| Read/Write S3, SFTP, Read REST API | `source.file`, `sink.file` plus `connection` | [nodes-remote.md](nodes-remote.md) |
| Read/Write database, execute SQL or stored procedure | `source.db`, `sink.db`, `exec.db` | [nodes-db.md](nodes-db.md) |
| Fill columns using key, keep duplicate pairs or full join | `transform.join` | This document |
| Lookup reference table, or lookup by date range | `transform.lookup` | This document |
| Modify column, calculate, filter, split | `transform.map` | This document |
| Sum, count | `transform.aggregate` | This document |
| Keep only one row per key | `transform.dedup` | This document |
| Union | `transform.union` | This document |
| Cumulative, compare with previous, row number, consecutive days | `transform.sql` plus `OVER` | [windows.md](windows.md) |
| Multiple pipelines share the same steps | `subflow` | [subflow.md](subflow.md) |
| None of the above | `transform.sql` | This file |
| Compare today and yesterday, sequence numbering, pivot, unpivot, SCD2, scoring, allocation | See right | [nodes-more.md](nodes-more.md) |
| Write files: CSV, Parquet | `sink.file` | This file |
| Write files: fixed-width file, JSON, XML, Excel | `sink.file` | [nodes-more.md](nodes-more.md) |

Select specialized nodes first, and use `transform.sql` last: specialized nodes will check for duplicate keys and incorrect settings.

If a setting name is incorrect, it will report `unknown setting` and list available names.

~~~~toml pipeline
id = "guide_nodes"
param_sets = ["ps_dwh_storage"]

[params]
biz_date = { type = "date", default = "2026-12-22" }
~~~~

## source.file: read files

Format is determined by the file extension: `.csv`, `.json`, `.xml`, `.parquet`, `.xlsx`. For other extensions (e.g., `.txt`, `.dat`), you must add `format = "csv"`, `"fixed"`, `"json"`, `"xml"`, `"parquet"`, or `"excel"`. There are no nodes like `source.csv`.

CSV: Map columns by header name. Other settings: `delimiter = "|"`, `has_header = false` (map columns by order). `encoding = "big5"` (if not specified, defaults to UTF-8; incorrect values will cause an error). `uri` can be a file, folder, or `txn_*.csv`.

When a CSV file is read, spaces around a text are removed, and both the word `NULL` (in capital or small letters) and an empty cell mean that there is no value. To keep the text as it is written, add `keep_text = true`: columns of type `string` keep their spaces and the word `NULL`, and only an empty cell (also `""`) has no value. Columns of other types are read as before.

Parquet: `[schema]` is optional. If provided, it will verify columns, types, and `!` for each file; it will stop if they do not match; output will only contain specified columns.

Files ending in `.gz` will be automatically decompressed, e.g., `txn.csv.gz`; for compressed files in a folder, use `txn_*.csv.gz`. Writing files works the same way, they will be automatically compressed. Parquet and Excel cannot have `.gz` added.

~~~~toml node
id = "src_txn"
type = "source.file"
uri = "${env.raw_dir}/sample_txn.csv"

[schema]
txn_id   = "string!"
cust_id  = "string!"
amount   = "decimal(18, 2)?"
currency = "string!"
txn_ts   = "timestamp!"

[on_parse_error]
route_to = "reject"
~~~~

- No `[on_parse_error]`: Stops if there is one bad row. This is the safest method.
- With `[on_parse_error]`: Bad rows are output to `src_txn.reject`. **There must be a node to read `src_txn.reject`**, otherwise, if a bad row occurs, the `run` will stop with `BAD_SOURCE_ROW` (`validate` will not detect it).

~~~~toml node
id = "snk_bad_rows"
type = "sink.file"
input = "src_txn.reject"
uri = "${env.out_dir}/guide_bad_rows.csv"
~~~~

The other two sources:

~~~~toml node
id = "src_cust"
type = "source.file"
uri = "${env.raw_dir}/sample_cust_dups.csv"

[schema]
cust_id   = "string!"
cust_tier = "string!"
hkid      = "string! pii"
upd_seq   = "int!"
~~~~

~~~~toml node
id = "src_fx"
type = "source.file"
uri = "${env.raw_dir}/sample_fx.csv"

[schema]
currency = "string!"
eff_from = "timestamp!"
eff_to   = "timestamp!"
fx_rate  = "decimal(18, 6)!"
~~~~

Parquet only requires `uri`; `[schema]` can be omitted.

## transform.dedup

Leave only one row per key. `order_by` sorts from smallest to largest; `keep = "last"` takes the largest.

~~~~toml node
id = "tr_one_cust"
type = "transform.dedup"
input = "src_cust"
keys = ["cust_id"]
order_by = ["upd_seq asc"]
keep = "last"
~~~~

## transform.join

~~~~toml node
id = "tr_join"
type = "transform.join"
left = "src_txn"
right = "tr_one_cust"
how = "left"
keys = ["cust_id"]
select = ["cust_tier"]
~~~~

- `select` only lists columns to be added from the **right**; all columns on the left are automatically retained and must not be written in `select`. If certain columns are no longer wanted later, use `transform.map` to select them.
- `how`: `inner` (default), `left`, `full`. There is no `right`; please swap the left and right sides.
- Different column names on both sides: `keys = ["acct = account_no"]`. Different types: `keys = ["acct = account_no as text"]`.
- If the key on the right is duplicated, it stops by default. To take one record: add `on_duplicate = "keep_first"` and `order_by = ["upd_seq desc"]`. To keep all: `on_duplicate = "keep_all"`.

## transform.lookup

~~~~toml node
id = "lk_fx"
type = "transform.lookup"
main = "tr_join"
ref = "src_fx"
keys = ["currency"]
select = ["fx_rate"]
on_miss = "reject"

[range]
value = "txn_ts"
from = "eff_from"
to = "eff_to"
~~~~

- `select` only lists columns to be added from `ref`; all `main` columns are automatically retained.
- If not querying by date, remove the entire `[range]`.
- `on_miss`: `null_fill` (default), `reject` (output via `lk_fx.reject`), `fail_job`.
- If `[range]` intervals overlap, it stops by default; `on_overlap = "take_latest"` takes the most recent record.

## join and lookup receiving 3 or more inputs

From the 3rd input onwards, write one `[[more]]` for each, placed at the **end** of all node settings. Merge them one by one from top to bottom; the main stream is always `left`/`main`.

~~~~toml node
id = "lk_both"
type = "transform.lookup"
main = "src_txn"
ref = "src_fx"
keys = ["currency"]
select = ["fx_rate"]

[range]
value = "txn_ts"
from = "eff_from"
to = "eff_to"

[[more]]
ref = "tr_one_cust"
keys = ["cust_id"]
select = ["cust_tier"]
~~~~

~~~~toml node
id = "snk_both"
type = "sink.file"
input = "lk_both"
uri = "${env.out_dir}/guide_both_${param.biz_date}.csv"
~~~~

- The syntax for `transform.join` is the same, using `right` within `[[more]]`. For lookup, write the date range as `[more.range]`.
- If `keys`, `trim_keys`, `how` (join), or `on_miss` (lookup) are not written inside `[[more]]`, it behaves the same as the node itself. Other settings will not be inherited; each must be written individually.
- The left side of `keys` can use any column brought in by any previous input.
- To swap the main stream: write the other one in `left`/`main` and the original one in `right`/`ref`; swap the keys if the column names on both sides are different.
- Use `on_miss = "reject"` for all reference tables: if the first table is not found, it will split; it will not look up the next table. `_reject_reason` uses the format `LOOKUP_MISS: src_fx`.

## transform.map

~~~~toml node
id = "tr_calc"
type = "transform.map"
input = "lk_fx"

[stage_vars]
sv_hkd = "ROUND_HALF_UP(amount * fx_rate, 2)"

[outputs.main]
when = "amount IS NOT NULL"

[outputs.no_amount]
otherwise = true
~~~~

#### Mapping: `tr_calc.main`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string` | `txn_id` | |
| `cust_tier` | `string` | `COALESCE(cust_tier, 'UNKNOWN')` | |
| `currency` | `string` | `currency` | |
| `amt_hkd` | `decimal(18, 2)` | `sv_hkd` | Convert to HKD |

#### Mapping: `tr_calc.no_amount`

| target | type | expr | note |
| :--- | :--- | :--- | :--- |
| `txn_id` | `string` | `txn_id` | |

- Every output must have a Mapping table; columns not listed will not be output.
- `target` keeps its capital and small letters; quotes are not needed. SQL further on needs double quotes for a name with capitals: `"CustomerID"`; settings such as `keys` and `order_by` take `CustomerID` as it is. For new columns, small letters are easier.
- **There must be an `otherwise = true`**, otherwise rows that do not match any `when` will be dropped, with only a single `warning`.
- `[stage_vars]` are for intermediate calculations; subsequent steps can use previous ones.
- Calculation only, no split: write only one output `[outputs.main]` with `otherwise = true` and do not write `when`. One Mapping table is sufficient; downstream uses `tr_calc.main`.
- If you only want to filter, you must also use two outputs to write unwanted rows to another file.
- `expr` is SQL (DataFusion). Other functions: `ROUND_HALF_UP(x, 2)`, `ROUND_HALF_EVEN(x, 2)`, `TRUNC_DEC(x, 2)`, `NORM_CDF(x)`, `NORM_INV(p)`, `TO_FLOAT(x)`, `NULLTOEMPTY(s)`, `NULLTOZERO(n)`, `DS_FIELD(s, '|', 2)`, `DS_LEFT(s, 3)`, `DS_RIGHT(s, 3)`, `PADSTRING(s, 10, ' ')`, `ISVALID('date', s)`, `CHECK_HKID(s)`, `MASK_PII(s)`.
- `fail('message')` stops the run and shows the message, for what should never happen: `COALESCE(rate, fail(concat('no rate for ', ccy)))` or `CASE WHEN … THEN … ELSE fail('unknown status') END`. It only stops when it is really calculated for a row, and it fits a column of any type. **Use it only in the later parts of a `CASE` or `COALESCE`**, not after `AND` or `OR`, where it may be calculated too early. The message goes into the records, so leave out personal data. To keep the other rows, use `.reject` or another output instead.
- Dividing `decimal` only keeps the decimal places of the dividend plus 4 additional places; any excess will be silently truncated: `amount / 1000000` with `decimal(18, 2)` will lose precision. Convert the dividend to more decimal places first: `CAST(amount AS decimal(24, 8)) / 1000000`.
- Use floating point for intermediate calculations of ratios and models: results of `EXP`, `LN`, `SQRT`, `POWER`, `NORM_CDF`, and `NORM_INV` are already floating point; convert other numbers using `TO_FLOAT(x)`, e.g., `TO_FLOAT(pd) * lgd * 1.06`. If one number in the expression is a float, the remaining `decimal` values will automatically follow, preventing overflow. Use `decimal(38, 12)` or similar when writing to a column.
- Writing `0.6` directly in an expression is a float and will turn the entire amount into a float. When multiplying an amount, use `CAST(0.6 AS decimal(2, 1))`. Writing it directly inside functions like `ROUND_HALF_UP` will trigger a `FS-LINT-009` warning from `lint`. Integers (e.g., `amount * 6 / 10`) do not have this issue.
- Amounts cannot be summed or allocated using `TO_FLOAT`; you must use `decimal`. Only when multiplying by an amount in the final risk formula can it be calculated within the same expression, and it must be written using `ROUND_HALF_UP(CAST(… AS decimal(38, 8)), 2)`.
- The decimal places for division between two `decimal` values are limited (per DataFusion rules, e.g., `decimal(12, 0) / decimal(12, 0)` only yields 4 decimal places); to retain more places, first `CAST` the dividend to a higher precision.
- `PERCENTILE_CONT` keeps only the decimal places of a `decimal` column: half way between 16.52 and 16.53 it gives 16.52, not 16.525. For more places convert to floating point first: `PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY TO_FLOAT(amount))`.
- Subtracting two dates already results in the number of days (integer); do not use `date_part` again.

- If a column contains JSON or XML: `JSON_GET(body, 'customer/name')`, `XML_GET(body, 'order/@id')`, see [nodes-more.md](nodes-more.md#json-get).

### Regular expression {#regexp}

- Can be used anywhere SQL expressions are written: `when`, `[stage_vars]`, Mapping's `expr`, `right_filter`, `ref_filter`, `transform.sql`, and format file's `clean`, `check`, `warn`.

| Syntax | Result |
| --- | --- |
| `regexp_like(s, '^HK\d+$')` | Matches or not. `s ~ '…'` is the same, `!~` is not a match |
| `regexp_like(s, '^hk', 'i')` | Case-insensitive |
| `regexp_replace(s, '\s+', ' ', 'g')` | Replace. Without `'g'`, only the first occurrence is replaced; `\1` in the new text refers to the content of the first parentheses |
| `regexp_match(s, '([A-Z]+)')[1]` | Extracts the content of the first parentheses; returns null if not found |

- If `^` and `$` are not written, partial matches are also considered.
- Writing `\`: When using `'''…'''`, write it as is, e.g., `when = '''regexp_like(s, '^\d+$')'''`; if using `"…"`, you must write `\\d` twice. In Markdown tables, write `\d` as is, but the "or" symbol `|` must be written as `\|`.
- Chinese characters are `\p{Han}`.
- If the value is null, the result is also null; therefore, both `regexp_like` and `NOT regexp_like` will not select it, and it will go to `otherwise`.
- `\1` (matching the first group), `(?=…)`, `(?!…)`, `(?<=…)`, and `(?<!…)` are supported, for example `regexp_like(s, '(\d)\1{3}')` checks if the same digit appears four times consecutively. These patterns are slower; avoid using them if a regular expression can be written normally. `regexp_count` and `regexp_instr` are not supported.
- `REGEXP_TOO_SLOW`: A value requires too many attempts and has been stopped; it will not be treated as non-matching. Avoid nested repetitions like `(a+)+`.
- `validate` will point out incorrect patterns. If the pattern comes from a column or parameter, it will only be known at runtime.

## transform.aggregate

~~~~toml node
id = "ag_tier"
type = "transform.aggregate"
input = "tr_calc.main"
group_by = ["cust_tier"]

[results]
total_hkd = "sum(amt_hkd)"
txns = "count(*)"
~~~~

`sum`, `count`, `count_distinct`, `min`, `max`, and `avg` are available; each can only take one column name. You must calculate first by adding `transform.map` at the beginning.

## transform.union

~~~~toml node
id = "ag_all"
type = "transform.aggregate"
input = "tr_calc.main"

[results]
total_hkd = "sum(amt_hkd)"
txns = "count(*)"
~~~~

~~~~toml node
id = "un_report"
type = "transform.union"
inputs = ["ag_tier", "ag_all"]
missing_columns = "null_fill"
~~~~

Align by column name. `mode = "distinct"` will remove duplicate rows.

## transform.sql

~~~~toml node
id = "tr_sql"
type = "transform.sql"
sql = '''
  SELECT r.cust_tier, r.total_hkd, r.txns,
         RANK() OVER (ORDER BY r.total_hkd DESC) AS rk
  FROM report r
  WHERE r.cust_tier IS NOT NULL
  ORDER BY r.cust_tier
'''

[inputs]
report = "un_report"
~~~~

- Write only one `SELECT` statement. Use the name on the left side of `[inputs]` after `FROM`.
- `CAST(… AS DOUBLE)` cannot be used; `lint` will report `[ERROR]`, except for a column of type `double` in a Mapping or a format file. For intermediate calculations in model formulas, use `TO_FLOAT(x)`.
- The result of `TO_FLOAT` can be output directly; its type is `double`. This is limited to ratios and model results; amounts must be converted back to `decimal`.
- Do not use a `double` column in `keys` or with `=`: two numbers that look the same may differ in the last digit. Use `CAST(rate AS decimal(12, 8))` first.
- Adding months: `due_date + INTERVAL '3 months'`. If the date does not exist, it defaults to the last day of that month (e.g., November 30 + 3 months is February 28). To write "more than 3 months passed," use `$biz_date >= due_date + INTERVAL '3 months'`.
- Do not use `NOW()` or `CURRENT_DATE`; use `$biz_date`.
- If you need to specify the order of rows, use `ORDER BY`. If not specified, the order is determined by the system and will be the same every time you rerun.

## sink.file: Write files

Format rules are the same as `source.file`.

~~~~toml node
id = "snk_report"
type = "sink.file"
input = "tr_sql"
uri = "${env.out_dir}/guide_report_${param.biz_date}.csv"
~~~~

~~~~toml node
id = "snk_no_rate"
type = "sink.file"
input = "lk_fx.reject"
uri = "${env.out_dir}/guide_no_rate_${param.biz_date}.parquet"
~~~~

~~~~toml node
id = "snk_no_amount"
type = "sink.file"
input = "tr_calc.no_amount"
uri = "${env.out_dir}/guide_no_amount_${param.biz_date}.csv"
~~~~

- A file can only be written by one sink. If there are multiple reasons to write to the same file, use one output and distinguish them using `CASE WHEN … THEN 'reason1' ELSE 'reason2' END`.
- Files to be read by another pipeline can use a name instead of `uri`, see [datasets.md](datasets.md).
- Add `${param.biz_date}` (written as `20261222`) to the filename; otherwise, files will overwrite each other daily.
- Other CSV settings: `delimiter = "|"`, `has_header = false`, `quotes = "never"`, `encoding = "big5"` (use `"utf-8-bom"` for Excel), `line_end = "crlf"`, `null_text = "NULL"`, `date_format = "yyyyMMdd"`, `timestamp_format = "yyyy-MM-dd HH:mm:ss"`.
- If `date_format` and `timestamp_format` are not specified, date columns are written as `2026-12-22` and timestamp columns as `2026-12-22T09:30:00` with a `T` in between. If the user requires a space, `timestamp_format` must be specified.
- For header/trailer or completion files required by the counterparty: `header = "H|${param.biz_date}"`, `trailer = "T|{count}|{sum(amount)}"`, `done = true` (the `<filename>.done` is written last). `{count}` and `{sum(column)}` can only be used in `trailer`. For fixed-width files, specify the width: `{count:int(9)}`, `{sum(amount):decimal(15, 2)}`. The format is provided by the user; do not design it yourself.
- `sink.file` does not have an output; other nodes cannot read it.
- Rerunning will overwrite files with the same name. If execution fails, the old file remains unchanged.
- If the output is not connected to a sink, it will not be written, and no warning will be issued.
