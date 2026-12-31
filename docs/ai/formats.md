# Format file: file name, cleaning, and validation

This document is also an executable pipeline. A format file describes how a file is read, cleaned, and what is considered valid; where to write is determined by the pipeline.

When to use: when files need cleaning, require a date from the file name or header, need row count or range checks, or when the format changes by date. If the file is very clean and only needs types, using `[schema]` in [nodes.md](nodes.md) is enough. Only for CSV and fixed-width files; to clean and check datasets, database tables, Excel, JSON, XML and Parquet use [rules.md](rules.md).

~~~~toml pipeline
id = "guide_formats"

[params]
biz_date = { type = "date", default = "2026-12-22" }
~~~~

## 1. Writing a format file

Check if there is something to draft from first; do not start from scratch:

| Content | Command |
| --- | --- |
| COBOL copybook, DataStage schema file | `clearpipe format new x.cpy`; for an entire folder use `clearpipe format new copybooks/` |
| CSV sample | `clearpipe format new cust_HK_20261222.csv` |
| Only Word, PDF, etc. documents | Manually copy each column into `layout`, then use `clearpipe format show cust` to verify positions line by line |

Results are in `formats/`. The `Please check` items listed by the command will prompt the user for each item; do not decide yourself. Then, try reading with a real file: `clearpipe format try cust_HK_20261222.csv`. It reads the entire file and lists values before and after cleaning, the range for each column, and all bad row reasons, without writing anywhere.

One file per `formats/<name>.format.md`. Example: [data/guide_cust.format.md](data/guide_cust.format.md). Content consists only of one `~~~~toml format` block and one `#### Columns` table.

| Column | What to fill |
| --- | --- |
| `column` | Output column name |
| `type` | `string`, `int`, `decimal(18, 2)`, `double` (only for rates), `date(yyyyMMdd)`, `timestamp`, `boolean`. `!` means a value is required, `?` means it can be blank. `skip` does not load. Add `pii` for personal data |
| `from` | Leave empty: same column name within the file. `"Cust No"` (double quotes): another column name within the file. Other: added column, see the table below |
| `clean` | SQL expression for cleaning; shows the original text from the file |
| `check` | Condition; shows the value after cleaning and type conversion |
| `note` | Description. Reasons must be written for fixed values |

| Added column | `from` |
| --- | --- |
| A part of the filename, e.g., `name` has `{region}` | `file.region`, `file.biz_date` |
| Entire filename | `file.name` |
| Fixed-width file header | `header.batch_date` |
| Fixed value (single quotes) | `'CBS'` |
| Concatenation of other columns | `concat(surname, ' ', given_name)` |

The `|` inside the table must be written as `\|`, so using `concat(a, b)` for joining text is easier to write.

`clean` and `check` can use regular expressions; see [nodes.md](nodes.md#regexp) for syntax and limitations:

| Purpose | Syntax within the table |
| --- | --- |
| Keep only Chinese, English letters, and numbers | `regexp_replace(name, '[^\p{Han}A-Za-z0-9]', '', 'g')` |
| Only HK or KLN (`\|` means "or") | `regexp_like(region, '^(HK\|KLN)$')` |
| Change `HK-12` to `12/HK` | `regexp_replace(code, '^(\w+)-(\d+)$', '\2/\1')` |

The content of a column is a JSON or XML string, use `json_get` or `xml_get` to extract it; see [nodes-more.md](nodes-more.md#json-get) for rules. For example, to add a `name` column, write `from` as `json_get(payload, 'customer/name')`. Columns synthesized or extracted from columns marked as `pii` are automatically treated as `pii`; columns masked with `mask_pii(…)` are not.

Configuration:

| Setting | Meaning |
| --- | --- |
| `name` | The filename pattern. `{ }` indicates available variables; `{biz_date}` recognizes `20261222` and `2026-12-22`, others use `{biz_date:yyMMdd}` |
| `format`, `encoding`, `delimiter`, `has_header` | Same as `source.file`. `quote = "none"`: quotes are treated as plain text; `"single"`: use single quotes |
| `keep_text = true` | Text in a CSV file keeps the spaces around it, and `NULL` is an ordinary text; without it both are taken away. `clean` sees the text as written too, e.g. `nullif(trim(note), '')` |
| `skip_lines = 2` | Number of lines to skip before the CSV header (or the first row of data), such as a report name |
| `check` | Conditions between columns (e.g., `close_date >= open_date`) or for the entire file (e.g., `count(*) between 1 and 500000`). Fails if conditions are not met |
| `warn` | Same syntax as `check`, but only issues a warning |
| `last` | Within `check` and `warn`, compares with the last successful loading: `count(*) >= 0.7 * last.count`, `sum(balance) <= 1.5 * last.sum(balance)`. `name` must contain `{biz_date}` |
| `parts` | Must be written if the filename contains `{part}` (splitting one dataset into multiple files, e.g., `cust_{biz_date}_{part}.csv`) to specify how to determine when all parts have arrived. If incomplete, it will not load. `3`: three parts; `["HK", "KLN"]`: specify specific parts; `"file.total"`: total count is in the filename, e.g., `cust_{biz_date}_{part}of{total}.csv`; `"done"`: the last file received is `cust_20261222.done` |
| `allow_empty = true` | Files can be empty. If not specified, it is treated as a failure |

When a file contains several types of rows (e.g., header/footer rows, or the first column indicates the type), write `record_type`. Each row type consists of a `[records.<name>]` section and a table. CSV files do not have headers; columns correspond to positions, so every column must be written; write `skip` for unused columns. For fixed-width files, write `record_type = "1:1"` (start byte, length); others are the same. The complete example is [data/guide_payment.format.md](data/guide_payment.format.md).

The pipeline uses `src.detail` and `src.header` to fetch each row type. `[records.…]` must be written in the order they appear in the file: those written earlier fetch the value from the most recent preceding row, while those written later (e.g., `trailer.total`) fetch the value from the following next row.

Converting old code to new code: write `clean` as `code('branch', branch)`, and add the file `codes/branch.csv` where the first column is the old code, the second column is the new code, and the first row is the header. If not found, it is a bad row; using `code('branch', branch, '999')` will change it to `999`. Use `case when` for only two or three codes; for effective dates or matching multiple columns, use `transform.lookup` within the pipeline.

Cleaning logic required for several format files is written in `formats/common.md`, with each function in its own section; thereafter, any format file can write `clean_hkid(id_no)`:

```toml
~~~~toml fn
name = "clean_hkid"
params = [{ name = "x", type = "string" }]
returns = "string"
body = "upper(regexp_replace(x, '[^0-9A-Za-z]', '', 'g'))"
~~~~
```

After writing, perform a check, which includes formulas and checking if two formats match the same filename: `clearpipe validate formats/`.

## 2. Using in pipeline

~~~~toml node
id = "src_cust"
type = "source.file"
uri = "docs/ai/data/cust_*_20261222.csv"
format_file = "docs/ai/data/guide_cust.format.md"
~~~~

~~~~toml node
id = "snk_cust"
type = "sink.file"
input = "src_cust"
uri = "data/out/guide_formats_cust.csv"
~~~~

When `format_file` is present, the node can only write `uri`, `connection`, `command`, `secret`, and `preflight`; it cannot write `[schema]` or `encoding` because the format file already contains them.

**If one row is a bad row, the entire file will not be loaded**, and each bad row and its reason will be listed. Only if the user says they can load the good rows first, add a node to catch `src_cust.reject`.

The steps for several formats are the same, requiring only one pipeline: `format_file = "formats/master/${param.format}.format.md"`, `uri = "${param.file}"`, `table = "public.${param.format}"`, add `-p file=… -p format=cust` during execution. For writing, use `mode = "merge"` for the main file (do not write `keys`), and use `mode = "replace"` for daily details; see [nodes-db.md](nodes-db.md).

## 3. Testing

`Input` writes the original text and column names of the file, and `Expect` writes the cleaned values. `file` is a hypothetical filename. Entire file conditions (e.g., `count(*)`) are not checked in tests.

~~~~toml test
id = "tc_cust"
target = "src_cust"
file = "cust_KLN_20261222.csv"
~~~~

#### Input: `tc_cust.main`

| Cust No | open_date | balance | currency |
| --- | --- | --- | --- |
| ab12 | 00000000 | 1,234.50 | |
| ab1 | 20200101 | 10 | USD |

#### Expect: `tc_cust.out`

| cust_id | open_date | balance | currency | region | account_date | source_system |
| --- | --- | --- | --- | --- | --- | --- |
| AB12 | NULL | 1234.50 | HKD | KLN | 2026-12-22 | CBS |

#### Expect: `tc_cust.reject`

| _source_row | _reject_reason |
| --- | --- |
| 2 | CHECK:cust_id: regexp_like(cust_id, '^[A-Z]{2}\d{2}$') |

## 4. Fixed-width file

Add a `layout` column to describe how data is stored in the file, e.g., `string(9)`, `packed(9, 2)`, `skip(4)`; all methods are in [“Reading fixed-width files” in NODES.md](../NODES.md#read-fixed-width-file). Leave `type` empty to follow the `layout`. When every record has the same length, use `record_length` to fill the length specified in the document, which the system will verify. If there are several record types, use one table per type and add the name to the header: `` #### Columns: `detail` ``. Example: [data/guide_pay.format.md](data/guide_pay.format.md).

~~~~toml node
id = "src_pay"
type = "source.file"
uri = "docs/ai/data/pay.dat"
format_file = "docs/ai/data/guide_pay.format.md"
~~~~

~~~~toml node
id = "snk_pay"
type = "sink.file"
input = "src_pay.detail"
uri = "data/out/guide_formats_pay.csv"
~~~~

- For numeric columns like `packed` or `binary`, `clean` sees them as numbers. If a date is stored as `packed(7, 0)` and the century is missing from the front, write `clean` as `day + 19000000`, and `type` as `date(yyyyMMdd)`.
- Conditions in the `toml format` section must specify which record type they belong to, e.g., `count(detail) > 0`, `detail.amt < 1000000`. Reconciliation for the trailer is written in the `check` of `[records.trailer]`.
- **Every record must have a complete fixed length**. Use `skip(n)` for unused parts of the header and trailer, otherwise it will report `the columns of 'header' take 9 bytes together`.
- **The date in the header must equal the date in the filename**: add a column to the header table to get the date from the filename, then write `check` in the date column. The `check` in `[records.header]` can only be used for reconciliation of record counts and totals; do not write such conditions. For example, if each record is 31 bytes:

  | column | layout | type | from | check |
  | --- | --- | --- | --- | --- |
  | kind | skip(1) | | | |
  | batch_date | date(yyyyMMdd) | date! | | batch_date = file_date |
  | filler | skip(22) | | | |
  | file_date | | date! | file.biz_date | |

- **The number of items per record is variable** (copybook `OCCURS DEPENDING ON`): write `items | list(item_count, 5)`, meaning the number of items is determined by the preceding `item_count`, with a maximum of 5 items; use `items.sku`, `items.amt` below to write fields within an item, which can only contain `layout` and `note`. Example: [data/guide_order.format.md](data/guide_order.format.md). There are two types of output, determined by `source.file`: when `rows` is not written, it is one row per record, and `items` is a JSON string, e.g., `[{"sku":"X0001","amt":"1.50"}]`; if `rows = "items"` is written, it is one row per item, including fields like `order_no`. Use the latter to calculate or check items one by one:

~~~~toml node
id = "src_order"
type = "source.file"
uri = "docs/ai/data/order_20261222.txt"
format_file = "docs/ai/data/guide_order.format.md"
rows = "items"
~~~~

~~~~toml node
id = "snk_order"
type = "sink.file"
input = "src_order"
uri = "data/out/guide_formats_order.csv"
~~~~

- During testing, use one Input for each record type: `` #### Input: `tc.header` ``, `` #### Input: `tc.detail` ``.

## 5. Format Changes

Draft a new version when a new file arrives: `clearpipe format new cust_HK_20270401.csv`; for fixed-width files, use the new copybook: `clearpipe format new CUST.cpy --name cust --since 20270401`. It lists the differences in columns and preserves the original cleaning and checks based on column names.

You can also write it yourself, but do not modify old files. Copy it into another complete format file, and add the start date to the filename using `YYYYMMDD`:

```
formats/cust.format.md             # Original version
formats/cust.20270401.format.md    # Used starting from files on 2027-04-01
```

The pipeline still writes `format_file = "formats/cust.format.md"`. The system selects the version based on the `biz_date` in the filename; if the filename has no date, it uses the pipeline's `biz_date`. Output includes columns from all versions; columns not present in the specific version will be blank.
