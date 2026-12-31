# Other node

This file is also an executable pipeline. Only look at the section you need. See all options in [NODES.md](../NODES.md).

~~~~toml pipeline
id = "guide_nodes_more"
param_sets = ["ps_dwh_storage"]

[params]
biz_date = { type = "date", default = "2026-12-22" }
~~~~

## Read fixed-width file

Files with fixed positions for each entry. This example has three types of record; the first byte is `H`, `1`, or `9`.

~~~~toml node
id = "pay"
type = "source.file"
format = "fixed"
uri = "docs/ai/data/pay.dat"
record_type = "1:1"

[records.header]
when = "H"
columns = { kind = "skip(1)", batch_date = "date(yyyyMMdd)" }

[records.detail]
when = "1"
columns = { kind = "skip(1)", txn_id = "string(9)", amt = "decimal(10, 2)" }
carry = ["header.batch_date"]

[records.trailer]
when = "9"
columns = { kind = "skip(1)", n = "int(8)", total = "decimal(10, 2)" }
check = ["n = count(detail)", "total = sum(detail.amt)"]
~~~~

~~~~toml node
id = "snk_pay"
type = "sink.file"
input = "pay.detail"
uri = "${env.out_dir}/guide_pay.csv"
~~~~

- Only one type of record: do not write `record_type` and `[records]`, write `[columns]` directly.
- For cleaning, range checking, or changing formats: use a format file, see [formats.md](formats.md).
- `decimal(10, 2)` represents 10 digits, and there is no decimal point in the file. If there is a decimal point in the file, write `decimal(10, 2) width 11`.
- If you already have a COBOL copybook or DataStage schema file: first use `clearpipe format new x.cpy` to convert it to a format file, then write `format_file`, see [formats.md](formats.md).
- If `encoding` is not written, it will automatically distinguish between host files (EBCDIC) and ASCII. For Chinese files, you must specify it, for example `encoding = "big5"`.
- For Chinese in host files: use `encoding = "cp937"` for Traditional Chinese, and `"cp935"` for Simplified Chinese. Writing it incorrectly might not cause an error, but the characters will change, so ask the user and use `debug --peek` to check if the text is correct. For double-byte columns in `[columns]`, write `graphic(n)`, which is the copybook's `PIC G(n)`.

## Write fixed-width file

Columns are written one after another from left to right; names must match the input column names.

~~~~toml node
id = "snk_pay_fixed"
type = "sink.file"
format = "fixed"
input = "pay.detail"
uri = "${env.out_dir}/guide_pay.dat"

[columns]
txn_id     = "string(9)"
gap        = "skip(1)"
amt        = "decimal(10, 2)"
batch_date = "date(yyyyMMdd)"
~~~~

- `skip(1)` writes a space. For amounts, do not write the decimal point; if you need to write a decimal point, use `decimal(10, 2) width 11`.
- Long text or large numbers will cause it to stop rather than truncate. Add `?` to columns that can be null; null values are written as spaces.
- You can use `format_file = "formats/x.format.md"` instead of `[columns]` and `encoding`. The format file must specify `encoding`; the host file is `"cp037"`, and if it contains Traditional Chinese, use `"cp937"`.
- To specify a header or trailer, see `sink.file` in [nodes.md](nodes.md).

## Read JSON

`rows` specifies which level's items are treated as a row. `../` refers to the parent level.

~~~~toml node
id = "js"
type = "source.file"
uri = "docs/ai/data/orders.json"
rows = "orders/items"

[columns]
sku   = "string!"
amt   = "decimal(18, 2)"
order = "string! at ../id"
name  = "string? pii at ../customer/name"
batch = "date(yyyyMMdd) at ../../batch_date"
~~~~

## Read XML

`rows` starts from the outermost element. `@` denotes an attribute.

~~~~toml node
id = "xm"
type = "source.file"
uri = "docs/ai/data/orders.xml"
rows = "orders/order/item"

[columns]
sku   = "string at @sku"
amt   = "decimal(18, 2)"
ccy   = "string at amt/@ccy"
order = "string at ../@id"
~~~~

## Extract JSON and XML within a column {#json-get}

For a specific column in a CSV or database where the content itself is a JSON or XML snippet, use `json_get(column, 'path')` and `xml_get(column, 'path')` to extract a value. This can be used with `transform.map`, `transform.sql`, `when`, `right_filter`, `ref_filter`, and the `from`, `clean`, and `check` sections of a format file.

~~~~toml node
id = "src_log"
type = "source.file"
uri = "docs/ai/data/guide_log.csv"

[schema]
log_id = "int!"
kind = "string!"
body = "string? pii"
~~~~

~~~~toml node
id = "tr_log"
type = "transform.sql"
sql = '''
  SELECT log_id,
         mask_pii(CASE WHEN kind = 'json' THEN json_get(body, 'customer/name')
                       ELSE xml_get(body, 'order/customer/name') END) AS name,
         CAST(CASE WHEN kind = 'json' THEN json_get(body, 'total')
                   ELSE xml_get(body, 'order/total') END AS decimal(18, 2)) AS total,
         CASE WHEN kind = 'xml' THEN xml_get(body, 'order/@id') END AS order_id
  FROM log
  ORDER BY log_id
'''

[inputs]
log = "src_log"
~~~~

~~~~toml node
id = "snk_log"
type = "sink.file"
input = "tr_log"
uri = "${env.out_dir}/guide_log_${param.biz_date}.csv"
~~~~

- The path is the same as `at` above, using `/` as a separator; `@` is an attribute, and you do not need to write `$`, `[ ]`, or namespace prefixes. **XML starts from the outermost element** (same as `rows`), for example `order/@id`. `../` cannot be used.
- The result is text; numbers remain as original. To calculate, use `CAST(… AS decimal(18, 2))`; in a format file, it is converted via `type`. Scientific notation like `1.5e3` cannot be `CAST` to `decimal` and will cause it to stop.
- If the element is not found, is `null`, is an empty XML element, or the entire column is blank, the result is a null value. An incorrect path name also results in a null value, so you must check the output to confirm completion.
- If the content is not valid JSON or XML, it will stop and report `JSON_PARSE_ERROR` or `XML_PARSE_ERROR`. If a column contains mixed content types, use `CASE WHEN` to separate them as shown in the example; writing conditions only in `WHERE` is not enough.
- If a path maps to more than one value, it returns `SEVERAL_VALUES`; if it maps to an entire object, it returns `NOT_A_SINGLE_VALUE`. A list with only one item is treated as the value of that item.
- Within a format file, the above errors will only make that row a bad row, with reasons such as `JSON_PARSE_ERROR:name`.
- Values extracted from the `pii` column are still personal data.
- Do not split a list into one item per row.

## Read Excel

~~~~toml node
id = "xl"
type = "source.file"
uri = "docs/ai/data/report.xlsx"
sheet = "交易"

[columns]
id  = "string! at 交易編號"
amt = "decimal(18, 2)? at 金額"
d   = "date! at 日期"
~~~~

- Text after `at` is the header text. If the column name is the same as the header, you do not need to write `at`.
- If the table does not start from the top-left corner, add `range = "B4:F"`: the header is at B4, up to column F, until the last row.
- No header: `has_header = false`, use column letters, for example `"decimal(18, 2) at C"`.
- When there is only one worksheet, you do not need to write `sheet`.
- Several worksheets of one kind as one table: `sheet = ["Jan", "Feb"]`, or `sheet = "*"` (all), or `sheet = "2026-*"`. Write `[columns]` once; the column `_source_sheet` is added, do not write it yourself.
- The names are in the first column and each further column is a record: `header = "left"`. A table with months as column names is not of this kind: read it as usual, then use `transform.unpivot`.

## Read Big5 or compressed CSV

~~~~toml node
id = "cust_big5"
type = "source.file"
uri = "docs/ai/data/cust_big5.csv.gz"
encoding = "big5"

[schema]
cust_id = "string!"
name    = "string pii"
~~~~

~~~~toml node
id = "snk_cust_gz"
type = "sink.file"
input = "cust_big5"
uri = "${env.out_dir}/guide_cust.csv.gz"
encoding = "utf-8-bom"
~~~~

## Process through script during read/write

Files must be decrypted or encrypted first before using this method. Do not use it to replace a regular node.

```toml
id = "src_secret"
type = "source.file"
uri = "data/txn.csv.gpg"
format = "csv"
command = ["decrypt.sh", "${param.biz_date}"]
secret = ["KEY_PASSWORD"]
```

- scripts are placed in `scripts/`, must have the first line `#!` and execution permissions. They read files from standard input and print results to standard output. When writing files, it is the opposite; write the `command` in `sink.file`.
- `secret` only contains the environment variable name; the value is set by the user.
- Previewing will also execute the script, and it may execute more than once, so the script must not have other side effects.
- Cannot be used for Parquet and Excel.

## Write Excel

Use the `.xlsx` extension. To have more than one worksheet, add `[more_sheets]`, where each line is `"worksheet_name" = "node"`; reconciliation only looks at the first sheet.

~~~~toml node
id = "snk_xl"
type = "sink.file"
input = "xl"
uri = "${env.out_dir}/guide_report.xlsx"
sheet = "交易"

[more_sheets]
"再來一張" = "xl"
~~~~

Numbers with more than 15 digits (e.g., account number, card number) must use `string`, otherwise it will stop.

## Write JSON and XML

~~~~toml node
id = "snk_js"
type = "sink.file"
input = "js"
uri = "${env.out_dir}/guide_items.json"
layout = "lines"
~~~~

~~~~toml node
id = "snk_xm"
type = "sink.file"
input = "xm"
uri = "${env.out_dir}/guide_items.xml"
root = "items"
row = "item"
~~~~

## transform.unpivot (column to row)

~~~~toml node
id = "monthly"
type = "source.file"
uri = "docs/ai/data/monthly.csv"

[schema]
acct = "string!"
m01 = "decimal(18, 2)?"
m02 = "decimal(18, 2)?"
m03 = "decimal(18, 2)?"
~~~~

~~~~toml node
id = "up"
type = "transform.unpivot"
input = "monthly"
columns = ["m01", "m02", "m03"]
name_to = "month"
value_to = "amt"
skip_empty = true
~~~~

## transform.pivot (row to column)

~~~~toml node
id = "pv"
type = "transform.pivot"
input = "up"
keys = ["acct"]
names_from = "month"
values = ["m01", "m02", "m03"]
values_from = ["amt"]
function = "sum"
~~~~

`values` must list all values that will appear, otherwise it will stop; `unlisted = "ignore"` can skip other values.

## transform.change_capture (compare two days)

~~~~toml node
id = "chg"
type = "transform.change_capture"
before = "monthly"
after = "pv"
keys = ["acct"]
~~~~

Output with `change_type` (`insert`, `update`, `delete`) and `changed_columns`. Columns on both sides must be identical.

## transform.surrogate_key (generate key)

~~~~toml node
id = "sk"
type = "transform.surrogate_key"
input = "monthly"
keys = ["acct"]
output = "acct_sk"
key_map = "temp"
~~~~

`key_map = "temp"` is disposable. For production use, change it to a fixed name, such as `"account"`, so the generated key remains constant and is stored in `state/`. **Do not delete `state/`.**

~~~~toml node
id = "snk_chg"
type = "sink.file"
input = "chg"
uri = "${env.out_dir}/guide_changes.csv"
~~~~

~~~~toml node
id = "snk_sk"
type = "sink.file"
input = "sk"
uri = "${env.out_dir}/guide_keys.csv"
~~~~

## transform.fsm (step-by-step state judgment, scoring, and pooling) {#transform-fsm}

Each row of data is transitioned through states based on the state machine rule table, adding or subtracting scores and falling into an end pool, while recording the decision path. Single row only: use `transform.sql` for cross-row comparisons; for arithmetic, date calculations, or comparing two columns, use `transform.map` first to calculate them into one column.

~~~~toml node
id = "fsm_apps"
type = "source.file"
uri = "${env.raw_dir}/sample_credit_fsm_apps.csv"

[schema]
app_id             = "string!"
cust_id            = "string! pii"
age                = "int64!"
monthly_income_hkd = "decimal(18, 2)!"
dti_ratio          = "decimal(18, 4)!"
delinq_12m_cnt     = "int64!"
~~~~

~~~~toml node
id = "fsm_pool"
type = "transform.fsm"
input = "fsm_apps"
initial_state = "START"
pools = ["POOL_PLATINUM", "POOL_STANDARD", "POOL_REVIEW", "POOL_DECLINE"]
base_score = 450
pool_col = "pool"
score_col = "score"
path_col = "_decision_path"
reasons_col = "_reasons"
max_steps = 32
~~~~

#### Transitions: `fsm_pool`

| state | when | target | score_delta | reason |
| :--- | :--- | :--- | ---: | :--- |
| `START` | `age < 18` | `POOL_DECLINE` | 0 | `UNDERAGE` |
| `START` | `delinq_12m_cnt >= 2` | `POOL_DECLINE` | 0 | `HIGH_DELINQ` |
| `START` | `age < 55` | `PRIME_INC` | 65 | |
| `START` | `OTHERWISE` | `SENIOR_INC` | 50 | |
| `PRIME_INC` | `monthly_income_hkd >= 80000` | `AFFLUENT_DTI` | 130 | |
| `PRIME_INC` | `OTHERWISE` | `STD_DTI` | 80 | |
| `SENIOR_INC` | `monthly_income_hkd >= 50000` | `AFFLUENT_DTI` | 95 | |
| `SENIOR_INC` | `OTHERWISE` | `STD_DTI` | 55 | |
| `AFFLUENT_DTI` | `dti_ratio < 0.50 AND $score >= 600` | `POOL_PLATINUM` | 90 | |
| `AFFLUENT_DTI` | `OTHERWISE` | `POOL_REVIEW` | -20 | `DTI_HIGH` |
| `STD_DTI` | `dti_ratio < 0.35` | `POOL_STANDARD` | 60 | |
| `STD_DTI` | `OTHERWISE` | `POOL_REVIEW` | -20 | `DTI_HIGH` |

~~~~toml node
id = "snk_fsm"
type = "sink.file"
input = "fsm_pool"
uri = "${env.out_dir}/guide_fsm_pool.csv"
~~~~

- **Configuration and Defaults**:
  - `input` (required): upstream node.
  - `initial_state` (default `"START"`): the state at the start of each row.
  - `pools` (default `[]`): whitelist for end pools. It is recommended to list them to catch typos during compilation; if empty, targets without exit rules named `END` or starting with `POOL_` are treated as end pools.
  - `base_score` (default `0`): starting score (integer).
  - `pool_col` (default `"pool"`), `score_col` (default `"score"`), `path_col` (default `"_decision_path"`): result column names.
  - `reasons_col` (optional, not output by default): records the `reason` of rules matched along the path.
  - `max_steps` (default `64`, minimum `1`): maximum steps per row; exceeding this will trigger `FSM_MAX_STEPS_EXCEEDED`.
  - The rule table is written under the node as ``#### Transitions: `<id>` `` (or inline `transitions` string). During compilation, it will check for loops, non-existent states, and validate each `when` syntax and known input column names.
- **`Transitions` table columns**:
  - `state` (required): Current state. Within the same state, comparison is performed from top to bottom; the first match triggers the transition.
  - `when` (required, leave empty for `OTHERWISE`): Transition condition. It is recommended to use `OTHERWISE` as the last entry for each state.
  - `target` (required): Next state, or the destination pool within `pools`.
  - `score_delta` (optional, default `0`, or `delta` can be used): Integer added to `$score` upon a match (can be positive or negative).
  - `reason` (optional): The reason text written to `reasons_col` upon a match.
- **Available syntax for conditions (`when`)**:
  - Always true (fallback): `OTHERWISE`, a single `TRUE` (case-insensitive), `*`, or blank.
  - Numeric comparison: `column = number`, `!=`, `<>`, `==`, `<`, `<=`, `>`, `>=` (supports integer, precise decimal comparison, and `$score`; `boolean` columns are also compared using `1`/`0`).
  - Boolean comparison (case-insensitive): `column = true`, `column = false`, `column != true`, `column <> false` (equivalent to comparing `1` and `0`; `<`, `<=`, `>`, `>=` do not accept boolean values).
  - String comparison: `column = 'text'`, `!=`, `<>`, `==` (single quotes inside single quotes should be written as `''`; symbols and keywords inside quotes are treated as text; `<` , `>`, `LIKE` are not supported).
  - List comparison: `column IN ('a', 'b')`, `column NOT IN ('a', 'b')` (quotes can be omitted as in `IN (A, B)`; use single quotes if the value contains commas, quotes, or parentheses).
  - Null check: `column IS NULL`, `column IS NOT NULL`.
  - Logical operators: `AND`, `OR`, `NOT` and parentheses `(...)` (Precedence: `NOT` > `AND` > `OR`).
  - Cumulative score: `$score` (e.g., `$score >= 600`).
  - Not supported: Comparing two columns (e.g., `a = b`), arithmetic or date calculations (e.g., `a + b > 1`), `LIKE`, or text or boolean comparisons; these will throw an error during `clearpipe validate`; please use `transform.map` to calculate them into a single column first.
- **Result of NULL during comparison**: Uses SQL three-valued logic; transition is triggered only when the condition is "TRUE". For NULL, the results of `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, and `NOT IN` are all UNKNOWN (no match); `NOT (UNKNOWN)` is still UNKNOWN (e.g., if `age` is NULL, `NOT (age < 18)` is no match); `UNKNOWN AND FALSE` is FALSE, `UNKNOWN AND TRUE` is UNKNOWN; `UNKNOWN OR TRUE` is TRUE (matches), `UNKNOWN OR FALSE` is UNKNOWN. Please use `IS NULL` / `IS NOT NULL` to judge NULL values. `$score` is never NULL.
- **Output columns**: Retain all input columns, plus `<pool_col>` (`string`), `<score_col>` (`int64`), and `<path_col>` (`string`); if `reasons_col` is configured, `<reasons_col>` (`string`) is also added. If no rules match for a certain status, the endpoint is `UNMATCHED` (the end of the path will be `-> UNMATCHED`).
- **Judging path and distinguishing same status with same result**: `<path_col>` concatenates the traversed statuses and the endpoint with ` -> ` (e.g., `START -> PRIME_INC -> AFFLUENT_DTI -> POOL_PLATINUM`). If two rules in the same status lead to the same endpoint (e.g., in the example above, both `age < 18` and `delinq_12m_cnt >= 2` lead to `POOL_DECLINE`), the path for both will be `START -> POOL_DECLINE`; to distinguish which one matched, you can add a `reason` column and configure `reasons_col` (rules that match along the path and have a `reason` will be concatenated with `"; "`), or add intermediate statuses to separate the paths. If none of the rules matched along the entire path have a `reason` filled, the value of `reasons_col` is `"NONE"`.

## Others

The following settings are more extensive; please copy existing pipelines directly and modify them:

| node | Purpose | Reference |
| --- | --- | --- |
| `transform.scd2` | Retain historical versions of dimension tables | `pipelines/bank_phase2_demo.pipe.md` |
| `transform.fsm` | Step-by-step judgment, scoring, and pooling based on rule tables | [See above section](#transform-fsm) |
| `transform.waterfall` | Allocate collateral to loans in order, or "distribute limited amounts in order until exhausted" for the same category | [waterfall.md](waterfall.md) |

### Rerun `transform.scd2`

You can use a corrected file to rerun any day, or backfill a missed day: run `clearpipe run … -p biz_date=<that_day>` as usual. The dimension table will automatically recalculate every subsequent day, so you don't need to run them day by day.

If the corrected file is missing the original key, use `rerun_input` to specify what it is. **Ask the user first; do not estimate.**

| Setting | File Content | Missing key |
| --- | --- | --- |
| Not written | Entire day | Less than or equal to 10%: warn and continue, treat as no change for the day. More than 10%: stop, dimension table remains unchanged |
| `rerun_input = "corrections"` | Only corrected rows | Keep original data for that day |
| `rerun_input = "whole_day"` | Entire day | Treat as no change for the day |

- Only the dimension table will be automatically recalculated. For the subsequent days listed in `warning`, if other outputs use this dimension table, they must be rerun in chronological order.
- Do not delete files within the dimension table folder, including `_inputs/`, otherwise the day or earlier days cannot be rerun.
