# General node configuration reference

The "Settings" table in the design page covers all the following options; you can also modify `.pipe.md` directly. Incorrect names will cause errors and will not be ignored.
Executable example: `pipelines/account_summary.pipe.md`.

## source.file and sink.file

Use only one node for reading and one for writing files, using `format` to select the format: `csv`, `fixed` (fixed-width file), `json`, `xml`, `parquet`, `excel`. If the file is not local, add `connection`; see ["Files on S3 and SFTP"](#files-on-s3-and-sftp) and ["Read REST API"](#read-rest-api).

```toml
id = "src_txn"
type = "source.file"
uri = "${env.raw_dir}/txn_*.csv"   # Format is automatically detected from .csv, .json, .xml, .parquet, .xlsx
```

```toml
id = "out_txn"
type = "sink.file"
input = "tr_txn"
uri = "${env.out_dir}/txn.dat"
format = "fixed"                   # Only required when the format cannot be determined from the filename
```

Other settings are specific to that format, see the sections below. Previously, each format had its own node (e.g., `source.csv`, `source.copybook`), which has been deprecated; encountering old names will cause the process to stop and output the new syntax.

## Format files: Cleaning, checking, and adding columns

```toml
id = "src_cust"
type = "source.file"
uri = "${env.raw_dir}/cust_*.csv"
format_file = "formats/cust.format.md"
```

Format files define how to read a type of file in one place: filename, encoding, columns, cleaning, and checking. The pipeline only needs to reference it and then decide where to write. Supports CSV and fixed-width file. Configuration and table syntax along with examples can be found in [docs/ai/formats.md](ai/formats.md); the details below are what you need to know.

- **Order**: First, trim spaces and treat blanks as no value, then calculate `from` and `clean`, then convert to `type`, and finally `check`. `from` and `clean` see the original values from the file, so the order of columns does not affect the result. Columns with no value are not subject to `check` constraints; if a value is required, write `!`.
- **Bad row**: If there is one bad row, the entire file is not loaded. The error message outputs the first three lines. All bad rows including the original text are in `.clearpipe/rejects/<pipeline>/`, and only your own account can read them. When a pipeline node reads `<id>.reject`, it loads the good rows, and you can use `[preflight]` to limit the bad row ratio as usual.
- **Entire file conditions**: When reading multiple files at once, each is judged individually. If a file is loaded despite having bad rows, the conditions are calculated from the rows that were loaded. When `warn` is used for per-line conditions, the warning will state how many rows do not match.
- **Comparison with last time**: `last.count`, `last.sum(balance)`, etc., refer to the most recent successful loading of the same type of file from an earlier date. Filenames must be identical except for the date and `{part}`, so each region compares with itself; a corrected file is also compared with the previous day, not with the file it is correcting. If there is no earlier loading, no check is performed, only a warning; therefore, comparison starts from the second loading after adding a condition. A loading that occurs despite having bad rows will not be recorded. Numbers are in the status folder `loads/<format>/`, which keeps up to 400 records for each small file loaded; after confirming changes are normal, you can delete old files to start over.
- **Header**: Column order does not matter. Stop if columns are missing; if there are extra columns, load them as usual and issue a warning.
- **Filename**: `name` must match the entire filename, including case sensitivity. The `.gz` suffix added after compression does not need to be written; both formats are accepted.
- **Merging multiple files into one**: If `name` contains `{part}`, it means the same data is split into several files; use `parts` to specify the condition for completion. Files with the same other parts are treated as a group and loaded only when all are present; otherwise, processing stops and lists the missing ones. `uri` can use `*`, or you can specify just one file, and all files in the same group will be read together. Conditions for the entire file are calculated based on the merged data; header, trailer, and the total count of each file are verified individually. If any single file contains a bad row, the entire group will not be loaded. If there is no `{part}`, each file is processed independently. Files on S3 or SFTP cannot use `parts = "done"` and must use `*` to specify a group.
- **Code table** `code('branch', branch)`: Reads `codes/branch.csv` (UTF-8, with header), where the first column is the old code, the second column is the new code, and other columns are for reference only. If not found, it is a bad row; if a third value is provided, use that value instead; if no value is provided, it remains no value. If one old code maps to two different new codes, or if a new code is missing, execution will stop before starting. This can only be used on columns, not on entire file conditions.
- **Common functions**: `~~~~toml fn` within `formats/common.md` can be used in all format files, regardless of which subfolder the format file is in. Changes will affect all used formats.
- **Types of rows in CSV**: `record_type = "column 1"` uses a column to distinguish types; reads row by row using one CPU core, suitable for smaller files. Ignore trailing empty columns. The `check` in the trailer uses the original numbers from the file and can include thousand separators. Other row types can access `header.batch_date` or `trailer.total`, which are the values before `clean`; to access trailer values, the entire file must be read once first. If a row is missing, it is a bad row.
- **Arrival time** `file.arrived_at`: The last modification time of the file, according to the project's timezone. Not available for files on S3 or SFTP because it will change with every execution.
- **Decimals**: Only a `double` column takes floating-point numbers. When a calculation for another column requires decimals, use `cast('0.01' as decimal(5, 2))`.
- **fixed-width file**: text columns consisting only of spaces are considered empty. If a `layout` is a `date(…)` column, `clean` will see a date instead of text.
- **Multiple versions**: Output includes columns from all versions. If lengths or decimal places differ, the largest one is used; if types are incompatible (e.g., text to number), `validate` will stop. Dates must be written as `YYYYMMDD`.
- **Output** only contains columns in the table, without `_source_file` and `_source_row`. If the filename is needed, add a `file.name` column.

### Files of rules for other data

The columns of a dataset, a database table, Excel, JSON, XML and Parquet are already known, so a file of rules has only `clean`, `check` and `warn`. It is also in `formats/`. How to write it, with an example, is in [docs/ai/rules.md](ai/rules.md); here are the details.

- **How it is found**: with `dataset`, or with `connection` and `table`, every source that reads that data follows it. With `format = "excel"` and the like, the source names it in `format_file`. A source that reads a database with `sql` can also name in `format_file` the rules of a table of the same connection.
- **Never skipped without a word**: when the same data has two files of rules, or a broken file of rules mentions it, the pipeline stops.
- **Comparison with last time**: the day is the day that is read for a dataset, and `biz_date` for other sources. Each `part` of a dataset, each table and each file path (apart from the date) is compared with itself; with `sql`, each pipeline, node and set of parameters. The numbers are in the state folder, in `loads/<file of rules>/`.
- **Speed**: without a column to clean and without bad rows, the data is not copied once more; of Parquet, only the columns that the checks need are read.
- **Personal data**: cleaning does not change the `pii` mark; it stays with the column.
- **Comparison of an old and a new system** (`compare`) does not follow the rules; it compares the data as it is.
- **"Add check" in the data overview** writes into the file of rules when the source is a dataset or a table. Choose "Only in this pipeline" to add a step as before.

### Draft from copybook, schema file, or sample

```
clearpipe format new CUSTMAST.cpy                 # COBOL copybook
clearpipe format new cust.schema                  # DataStage schema file
clearpipe format new cust_HK_20261222.csv         # CSV sample
clearpipe format new copybooks/                   # Entire folder, lists which ones cannot be converted
clearpipe format show custmast                    # column from which position to which position, check line by line against document
clearpipe format try CUSTMAST.dat --format custmast   # read the entire file without writing anywhere
```

- **Drafts must be confirmed by a human**. Items not specified in the source will be listed under `Please check` and will not be silently guessed, such as date `PIC 9(8)` or columns where all values exist in the CSV sample. It will not overwrite existing format files.
- **copybook**: supports `PIC X`, `9`, `S9`, `V`, `G`, `N`, `COMP`, `COMP-3`, `SIGN`, `REDEFINES`, and fixed-count `OCCURS`. `OCCURS 12 TIMES` becomes 12 columns, e.g., `amt_1` to `amt_12`; 88 level becomes `check` and description; multiple 01 levels become several record types. `OCCURS 1 TO 50 DEPENDING ON ITEM-COUNT` becomes [variable number of item columns](#fields-with-variable-number-of-items). `SYNC`, `COMP-1`, etc., will stop and indicate which column, because skipping them will cause all subsequent data to shift.
- **DataStage schema file**: supports `string`, `ustring`, integer, `decimal`, `date`, `time` (as text), `timestamp`, and attributes such as `delim`, `final_delim`, `quote`, `record_delim`, `record_length`, `record_format`, `null_field`, `date_format`, `timestamp_format`, `decimal_separator`, `packed`, `zoned`, `separate`, `binary`, `width`, `position`, `skip`, `drop`, `charset`, etc. `subrec`, `vector`, floating point, and other attributes will cause an error and indicate the line number.
- **CSV Sample**: View the first 200,000 rows to estimate the delimiter, encoding, whether there is a header, and each column type. Treat numbers with leading zeros and name columns that look like IDs as text.
- **When format changes**: if the sample filename matches an existing format file or the names are identical, it will compare columns, list added, removed, and changed columns, and draft a new version `cust.20270401.format.md`. Original types, cleaning, validation, and descriptions are retained by column name. If the filename does not contain a date, add `--since 20270401`.
- **`format try`**: lists the values of the first few rows before and after cleaning, the minimum, maximum, and blank ratio for each column, and the reason for bad rows. Personal data (`pii`) is displayed as `***`. If there are bad rows, the exit code is 1.

### One pipeline uses multiple formats

```toml
[params]                              # in pipeline section
file = { type = "string" }
format = { type = "string" }
```

```toml
id = "src"
type = "source.file"
uri = "${param.file}"
format_file = "formats/master/${param.format}.format.md"
```

```toml
id = "snk"
type = "sink.db"
input = "src"
connection = "dwh"
table = "public.${param.format}"
mode = "merge"                        # if no keys are written, use the primary key of each table
```

- Only `${param.…}` can be used, `${env.…}` cannot be used. The value of the parameter at runtime determines which format file to use; if the file does not exist, it stops.
- If parameters have default values, the design page and `test` display columns using the format of the default value; if no default value exists, use the first matching file.
- `validate` checks all matching format files, including expressions. `clearpipe validate formats/` only checks format files and indicates which two would match the same filename.

## Floating-point numbers (double)

`double` can be used in `[schema]`, `[columns]`, format files, Mappings and `[params]`, for rates, probabilities and the results of models. **Amounts are `decimal`**: a total of `double` can be off by a cent. When a column of type `double` has the name of an amount (`amt`, `balance` and so on), `lint` shows `FS-LINT-010`; it does not stop the run.

- About 15 to 17 digits are kept. A number such as `0.1` is only the nearest value inside a computer, so `0.1 + 0.2` is written as `0.30000000000000004`.
- Text can be `0.05`, `-3` or `1.5E-7` and is read as the nearest number; `-0` is `0`. `NaN`, `inf`, `1,5` and numbers that are too large are bad rows (`INVALID_DOUBLE`).
- Files get the fewest digits that give the same number when read again, such as `0.1`, `1.5e-10` or `3.0`. For fixed decimal places, turn it into `decimal(12, 6)` or the like in a Mapping first.
- A division by zero and the like gives `NaN` or `inf`: a CSV file shows these words, JSON has `null`, and Excel and some databases refuse them. `NULLIF(b, 0)` avoids it.
- The same input gives the same result again, whatever the number of threads.
- Do not use it in `keys` or `group_by`, or with `=`. Two numbers that look the same may differ in the last digit; turn them into `decimal` first.
- There is no `float` of single precision. Such columns of Parquet files, databases and Avro can be read as `double`. The value is the same, but more digits show: `0.1` in the file is `0.10000000149011612`.
- **Writing into a `double` column of a database**: `decimal` and whole numbers are converted. They may have up to 15 digits together with the cents, so amounts must be below 10 trillion; larger ones go to `<id>.reject`, and without it the run stops. Columns of single precision (`real`, or `float` in MySQL) keep only 7 digits and take no `decimal`; use `TO_FLOAT` yourself.

## Read and Write by Name (dataset)

Files between pipelines can use `dataset = "risk.customer"` instead of `uri`, see [DATASETS.md](DATASETS.md).

## Read Parquet

```toml
id = "src_cust"
type = "source.file"
uri = "${env.in_dir}/customer.parquet"

[schema]                           # Optional
cust_id = "string!"
balance = "decimal(18, 2)?"
```

When `[schema]` is present, perform reconciliation file by file before calculation; stop if mismatch occurs (`SCHEMA_MISMATCH`) and output the filename, column name, and the actual columns present in the file:

- Every specified column must exist, with matching case. Order does not matter.
- If types differ, only those that do not change the value are accepted: `int` read as `decimal`, or a `decimal` with fewer decimal places read as more. Text and numbers, or date and time, will not be converted. Floating-point numbers can only be read as `double`; for an amount, do not write `[schema]` and round in `transform.map`. A number of single precision (`float`) that is read as `double` shows `0.1` as `0.10000000149011612`, because that is the number in the file.
- Columns without `?` must have values, same as CSV (the `nullable` in `clearpipe.toml` can change the default).
- The output only contains columns specified in `[schema]`, in its order.
- Timestamps with time zones are converted to the pipeline time zone.

When no `[schema]` is provided, read according to the file columns. If reading multiple files and columns differ, the file missing a column will have no value for that column and will issue a warning.

## Write CSV

Without any settings, it is a standard CSV (UTF-8, comma, with header).

```toml
type = "sink.file"
uri = "${env.out_dir}/txn.csv"
delimiter = "|"                    # A single character, Tab is "\t"
has_header = false
quotes = "never"                   # needed (default, add only if needed), always, never
encoding = "big5"                  # default utf-8; utf-8-bom for Excel
line_end = "crlf"                  # default lf
null_text = "NULL"                 # default blank
date_format = "yyyyMMdd"
timestamp_format = "yyyy-MM-dd HH:mm:ss"
```

If writing bad data occurs, the process will stop and indicate which row and column: characters not in the encoding, content containing delimiters or newlines without quotes, text exactly matching `null_text`, or time values that cannot fit the date format.

Available encodings: `utf-8`, `utf-8-bom`, `ascii`, `big5`, `big5-hkscs` (including Hong Kong characters), `shift_jis`, `euc-jp`, `gb18030`.

## Encoding for reading CSV

```toml
id = "src_txn"
type = "source.file"
uri = "${env.raw_dir}/txn.csv"
encoding = "big5"                  # default utf-8

[schema]
id = "int"
name = "string"
```

- Available encodings are the same as writing CSV. When reading, `big5` and `big5-hkscs` both recognize Hong Kong characters; the two names only affect writing files.
- When `[schema]` is present, only the row containing bad characters is treated as a bad row (`INVALID_TEXT`) and handled according to `on_parse_error`. When `[schema]` is absent, the process stops upon encountering bad characters.
- Encoding is not guessed: Reading a Big5 file without specifying `encoding` will result in an error and a prompt to provide it.

## Compressed files .gz

Files ending with `.gz` are automatically decompressed or compressed without configuration, and they are not decompressed to disk first:

```toml
uri = "${env.raw_dir}/txn_*.csv.gz"
```

- Applicable to CSV, fixed-width, JSON, and XML, including files on S3, SFTP, and REST API. `.csv.gz` will be recognized as `.csv` format. Parquet and Excel are already compressed and cannot have `.gz` added.
- The `.gz` output for the same data is byte-for-byte identical every time because timestamps and filenames are not written, and it is unaffected by the number of threads.
- If `uri` is a directory, it only reads uncompressed files; to read compressed files, write `directory/*.csv.gz`.
- Stop if the file is incomplete or not a gzip (`BAD_GZIP`).

## Dates within paths

Within `uri`, `table`, REST query parameters, and script parameters, dates must always be written as `20261222`. For other formats, add a colon after the name:

| Syntax | Result |
| --- | --- |
| `txn_${param.biz_date}.csv` | `txn_20261222.csv` |
| `txn_${param.biz_date:yyyy-MM-dd}.csv` | `txn_2026-12-22.csv` |
| `${param.biz_date:yyyy/MM}/txn_${param.biz_date:dd}.csv` | `2026/12/txn_22.csv` |
| `txn_${param.biz_date:yyyyMM}*.csv` | Files for the entire month |
| `txn_${sys.prev_biz_date}.csv` | Previous business day, by the calendar |
| `gl_${param.month_end}.csv` | With `default = "last_month_end_business"` for the parameter, the last business day of the month before; see [DATASETS.md](DATASETS.md#a-date-of-its-own-for-each-source) |

- Applies to parameters of type `date`, as well as `sys.today_biz_date` and `sys.prev_biz_date`. `string` parameters must follow the original text and cannot include a colon.
- In SQL, it remains a date; write `$biz_date`. The date column in the output file is determined by `date_format` and is unaffected.

## Process through script during read/write

When decryption, encryption, or conversion to a format not recognized by ClearPipe is required, files can pass through a script within the project `scripts/` during reading or writing without saving a separate copy:

```toml
id = "src_txn"
type = "source.file"
uri = "in/txn.csv.gpg"
format = "csv"                     # Format is not obvious from the filename, must be specified
command = ["decrypt.sh", "${param.region}"]
secret = ["KEY_PASSWORD"]          # Only write the name, the value is placed in environment variables
```

```sh
#!/bin/sh
exec gpg --batch --quiet --pinentry-mode loopback --passphrase "$KEY_PASSWORD" --decrypt
```

- File content is read via standard input; data printed by the script is what is read. For writing, it is the opposite: ClearPipe's output goes into the script, and what is printed is written to the file. `.gz` is outside the script, meaning files are decompressed before entering the script when reading, and compressed after passing through the script when writing.
- The first item is an executable file within `scripts/` and cannot use variables; the rest are parameters. It does not go through a shell, so symbols in parameters will not be treated as commands.
- The script only contains pipeline parameters (e.g., `PARAM_REGION`), passwords listed under `secret`, and a few basic environment variables like `PATH`. Rules and schedule execution are the same as running a script.
- If the exit code is not 0, it stops, does not publish any files, and displays the last few lines of the script from standard error (`SCRIPT_FAILED`). If the script ends before reading all data while writing files, it also stops.
- The script for reading files is also executed when previewing data in the design page. Reading a single file may require executing the script more than once; for example, it checks columns first if `[schema]` is missing, so the script should have no other side effects.
- Not applicable to Parquet and Excel.

## Write fixed-width file

```toml
type = "sink.file"
format = "fixed"
uri = "${env.out_dir}/txn.dat"
encoding = "big5"
blank_if_null = ["close_date"]     # or "all"

[columns]
txn_id = "string(10)"
gap    = "skip(2)"                 # write blank
amt    = "decimal(9, 2)"           # 000012345, do not write decimal point
rate   = "decimal(9, 4) width 11"  # write decimal point, right-aligned
fee    = "packed(7, 2)"
d      = "date(yyyyMMdd)?"         # ? means write blank for NULL
```

- Choose one of two format definitions, similar to writing fixed-width files: `[columns]`, or reference a [format file](#format-file) via `format_file`. When using a format file, `encoding`, `record_end`, and `record_length` are all written within the format file. Reading back with the same definition keeps values unchanged; reading a host file and writing it out results in the same bytes, with only host-allowed non-standard signs being unified into standard formats.
- Writing files using a format file: only looks at `layout`, does not execute `clean` and `check`; only one record type is allowed; `encoding` must be specified because errors can only be discovered by the person loading files; when multiple versions exist, select based on the pipeline `biz_date`.
- `encoding`: defaults to ASCII. Use `cp037` for host files, or `cp937` if Chinese characters are present (see "Host Chinese").
- `record_end`: `newline`, `crlf`, `none`, `length` (host VB files). If not specified, it is a text file with newlines; EBCDIC or files with COMP/COMP-3 have no delimiters.
- `record_length`: fill this in if each record is longer than defined; pad with blanks at the end.
- Negative numbers: Host encoding writes the sign in the sign byte per host convention. Other encodings write `-` at the front, unless the `layout` specifies the position with `sign …`.
- Columns map by name, and the order is determined by the format definition. Missing input columns will cause a stop; extra columns will not be written and will trigger a warning. For `skip`, write a blank space at the position.
- If text is too long, numbers are too large, decimal places are too many, or NULL writing methods are not specified, the process will stop and indicate the row number; it will not truncate or round.
- Empty strings and NULL are indistinguishable in fixed-width files, and trailing spaces in text will also disappear when read back.
- Currently, only one record type can be written; headers and trailers can also be added, see the next section.

## Writing file header, trailer, and .done

```toml
type = "sink.file"
input = "tr_txn"
uri = "${env.out_dir}/txn_${param.biz_date}.csv"
header = "H|${param.biz_date}"
trailer = "T|{count}|{sum(balance)}"
done = true
```

Each of the three items is optional; if not written, they will not exist.

- `header` is written at the very beginning, before the column name row; `trailer` is written at the end. Both are one line each; encoding and line breaks follow the file, applicable to CSV and fixed-width files, including `.gz` and files processed by scripts. Text is written as-is without adding quotes.
- Both can use `${param.…}`, `${env.…}`, and `${sys.…}`; date formats are the same as [Dates in Paths](#dates-within-paths).
- `trailer` additionally supports `{count}` (data row count, excluding column names, header, and trailer) and `{sum(column)}` (exact sum, limited to `decimal` and `int`, NULLs are treated as non-existent). It is 0 when there is no data. `header` is written before the total count is known, so it cannot be used.
- Fixed-width files must specify width using `[columns]` types: `trailer = "TRL{count:int(9)}{sum(amt):decimal(15, 2)}"`. CSV can also use this for zero-padding. The process will stop if the sum does not fit.
- When there is no separator between records in a fixed-width file, the header and trailer will be padded with spaces to the record length; if they are longer than the record, it will stop; `record_length` must be filled.
- `done = true`: After all files and databases in the entire execution are published, an empty file `<filename>.done` is written alongside; all formats are supported, including S3 and SFTP. During a rerun, the old `.done` is deleted before replacing the files. The reading side uses `preflight = { require_done_file = true }` to wait for it.

## Read fixed-width file

`format = "fixed"`.

```toml
id = "src_txn"
type = "source.file"
format = "fixed"
uri = "${env.raw_dir}/txn_*.dat"   # file, directory, or *
encoding = "big5"                  # optional, automatically distinguishes EBCDIC and ASCII

[columns]                          # column by column, from left to right
txn_id = "string(10)"
gap    = "skip(2)"                 # skip
amt    = "decimal(9, 2)"           # 9 digits, no decimal point in file (i.e., 9(7)V99)
rate   = "decimal(9, 4) width 11"  # decimal point exists in file, total 11 characters
fee    = "packed(7, 2)"            # COMP-3
qty    = "int(5)"
d      = "date(yyyyMMdd)?"         # ? means blank (or all zeros for date) is treated as NULL
```

Choose one of two format definitions: `[columns]` or `format_file` (see [format_file](#format_file)). The `layout` in a format file uses the same syntax as `[columns]`:

| Syntax | In file |
| --- | --- |
| `string(10)`, `graphic(10)`, `national(10)` | text; double-byte character (`PIC G`); UTF-16 (`PIC N NATIONAL`) |
| `int(5)`, `decimal(9, 2)` | one byte per digit, no decimal point. Negative sign is within the last digit, or prefixed with `-`; both are recognized during reading |
| Add `sign leading`, `sign separate`, `sign leading separate` | Negative sign is within the first digit; occupies a separate byte at the end; occupies a separate byte at the beginning |
| `packed(9, 2)` | COMP-3, occupies 9 ÷ 2 + 1 = 5 bytes |
| `binary(9)`, `binary(9, 2)` | COMP, 1-4 digits occupy 2 bytes, 5-9 occupy 4, 10-18 occupy 8; other lengths add `width 1`. Add `little` for little-endian |
| Add `unsigned` | No sign |
| `decimal(9, 4) width 11` | Decimal point included, total 11 characters; if the decimal point is a comma, add `comma` |
| `date(yyyyMMdd)`, `timestamp(yyyyMMddHHmmss)` | Date. For variable lengths, add `width 10`. Two-digit years `yy` are treated as 1950 to 2049 |
| `skip(3)` | Not required |
| `list(item_count, 50)` | Number of items is determined by the preceding `item_count`, up to 50 items; only usable in format files, see [below](#fields-with-variable-number-of-items) |
| Add `at 21` at the end | Starts from the 21st byte; if not specified, it follows the previous column |
| Add `?` at the end | Treat blanks as no value |

Convert COBOL copybook and DataStage schema file to format files using `clearpipe format new`, see [below](#draft-from-copybook-schema-file-or-sample). Previous `copybook` and `schema_file` settings have been deprecated.

Other settings:

- `encoding`: `ascii`, `utf-8`, `big5`, `shift_jis`, `euc-jp`, `gb18030`, or the host encoding below. Length is always calculated in bytes. If an ASCII file contains Chinese characters without an encoding specified, it will return an error; it will not guess.
- `record_end`: `auto` (default, determined by file), `newline`, `none`, `length` (for host VB files, with a four-byte length at the start of each record). Rows where trailing spaces are deleted will be automatically backfilled; if even numbers are incomplete, it is treated as a bad row.
- `record_length`: Fill in if each record is longer than the format definition.
- `has_header_trailer = true`: First record starts with `HDR`, last record is `TRL` with the record count, and performs reconciliation of the count.
- `pii = ["name"]`: Marks personal data columns.
- bad row: stop working by default; after setting `on_parse_error = { route_to = "reject" }`, output to `src_txn.reject`.

### Host Chinese

| `encoding` | Text |
| --- | --- |
| Leave blank or `cp037` | English and Western European characters; double-byte characters follow `cp937` |
| `cp937`, `cp1371` (includes €) | Traditional Chinese |
| `cp935`, `cp1388` (includes € and GB18030 characters) | Simplified Chinese |
| `cp930`, `cp1390` (includes €); `cp939`, `cp1399` (includes €) | Japanese; the first two use Katakana encoding and do not have lowercase English in standard positions |
| `cp933`, `cp1364` | Korean |
| `cp1140` | `cp037` plus €; double-byte characters follow `cp1371` |

- Chinese characters within `PIC X` (`string(n)`) are surrounded by shift-out (0E) and shift-in (0F). They are automatically removed during reading and added during writing, so three Chinese characters occupy 8 bytes.
- `PIC G(n)` (`[columns]` should be written as `graphic(n)`) consists of n double-byte characters and has no 0E or 0F. `PIC N` must specify `USAGE NATIONAL` (UTF-16) or `USAGE DISPLAY-1` (double-byte EBCDIC) in the copybook, as its meaning depends on the compiler options at the time.
- If `encoding` is not provided but the file contains double-byte characters, a prompt will indicate it was read using cp937 after execution. Simplified or Japanese files read with cp937 will still have many valid bytes, but they will be read as different characters, so the correct encoding must be set.
- Characters not in the character set or truncated Chinese characters are considered bad rows and will not turn into question marks. Writing will stop if a character not in the character set is encountered.
- Hong Kong characters (嘅, 咗, 邨, etc.) are not in cp937. Self-made characters by the company will be retained as Unicode Private Use Area characters (U+E000 to U+F8FF) and a notice will be given; the bytes remain unchanged when writing back to the host file.
- cp937 has 189 characters with two encodings (e.g., radical "一"); always use the standard single encoding when writing.

### Fields with variable number of items

copybook's `OCCURS … DEPENDING ON`: the file only stores the existing items, so each record has a different length. See the format file example in [docs/ai/formats.md](ai/formats.md#4-fixed-width-file):

| column | layout |
| --- | --- |
| item_count | int(3) |
| items | list(item_count, 50) |
| items.sku | string(5) |
| items.amt | packed(11, 2) |
| status | string(2) |

- **output**: one record per line, `items` is JSON text. Numbers with decimals are stored as text in JSON to prevent the reader from treating them as floating-point numbers; numbers without decimals are numeric, and blanks are `null`.
- **One item per line**: write `rows = "items"` in `source.file`, other columns are repeated in each line. A record without items will not have any lines. If there are multiple record types, write `rows = "detail.items"`. If a column inside an item has the same name as a column outside, add a prefix to become `items_amt`.
- **Check**: the format file's `check`, `count(*)`, and `sum(…)` are calculated per record, not per item. Columns inside an item cannot use `clean` or `check`; process them within the pipeline after reading with `rows`.
- **Position**: subsequent columns shift based on the number of items, calculated by the system; the positions in `at` and `clearpipe format show` are the positions when the number of items is at its maximum.
- **Where a record ends**: newline, `record_end = "length"`, or calculated only by the number of items. For files that pad every record to the same length, write `record_length`. If the number of items exceeds the limit, or the length does not match the number of items, it is a bad row; if only the number of items can determine the length, an error means the next record cannot be found, so the entire file stops.
- This type of file is split into records using a single CPU core, unless there are newlines or a fixed length. It can only be read, not written; there cannot be another variable-item field inside an item.

### One file with multiple records

For example, if the first byte is 0, 1, or 9:

```toml
id = "payment"
type = "source.file"
format = "fixed"
uri = "${env.raw_dir}/payment.dat"
record_type = "1:1"                # Start from the 1st byte, length 1

[records.header]
when = "0"
columns = { kind = "skip(1)", batch_date = "date(yyyyMMdd)" }   # Define columns for each record type

[records.detail]
when = ["1", "2"]
columns = { kind = "skip(1)", txn_id = "string(9)", amt = "decimal(10, 2)" }
carry = ["header.batch_date"]      # Each detail record carries columns from the most recent header

[records.trailer]
when = "9"
columns = { kind = "skip(1)", rec_count = "int(8)", total = "decimal(10, 2)" }
check = ["rec_count = count(detail)", "total = sum(detail.amt)"]
```

- One output per record type: `payment.header`, `payment.detail`, `payment.trailer`. Types without format definitions will be skipped.
- Reconciliation mismatches or missing trailers will stop the process; incomplete data will not be delivered. One file can have multiple sets of header and trailer, each reconciled separately. `count(*)` calculates all records.
- Unknown types are treated as bad rows.

## Reading JSON and XML

Transform nested data into tables. The configuration method is the same for both.

```json
{"batch_date": "20261231",
 "orders": [{"id": "A1", "customer": {"name": "Chan"}, "items": [{"sku": "x", "amt": 1.50}, {"sku": "y", "amt": 2}]}]}
```

```toml
id = "items"
type = "source.file"
uri = "${env.raw_dir}/orders_*.json"
rows = "orders/items"                       # Each item at this level is one row; lists do not need []

[columns]
sku   = "string"                            # If "at" is not written, look for a value with the same name
amt   = "decimal(18, 2)"
order = "string! at ../id"                  # ../ refers to the parent level
name  = "string? pii at ../customer/name"
batch = "date(yyyyMMdd) at ../../batch_date"
```

XML starts from the outermost element; `@` is an attribute, `.` is the text of the element itself:

```toml
type = "source.file"
format = "xml"
rows = "orders/order/item"

[columns]
sku   = "string at @sku"
amt   = "decimal(18, 2)"
ccy   = "string at amt/@ccy"
order = "string at ../@id"
```

- One node outputs one table. To get both order and detail tables, use two nodes to read the same file. Orders without details will not appear in the detail table.
- The type syntax is the same as CSV `[schema]`; dates can include formats, e.g., `date(yyyyMMdd)`. Amounts are read as numbers written in the file without floating-point conversion.
- If the value is missing, or the value is `null`, `xsi:nil`, or an empty XML element, it is treated as NULL. If a column is not found in the entire file, a prompt will appear after execution.
- Timestamps with time zones (e.g., `2026-01-02T03:04:05Z`) will be converted to the project's `timezone`.
- If the location specified by `rows` does not exist, the process stops; if the location exists but has no data, it results in 0 rows.
- If a column corresponds to more than one value, or the corresponding value is not a single value, it is treated as a bad row. Bad row handling is the same as CSV (`on_parse_error`).
- JSON Lines (one per line) will be automatically detected; `lines = true` can be specified, so a bad row will only affect that line.
- Encoding is determined by the XML declaration or BOM, otherwise it is UTF-8; you can specify `encoding = "big5"`. XML namespace prefixes do not need to be written.
- Files are processed while being read. When an XML `../` reference points to a repeating element, the entire element will be read into memory.

## Write JSON and XML

```toml
id = "out"
type = "sink.file"
input = "items"
uri = "${env.out_dir}/items.json"
layout = "lines"                   # one record per line (default); array is one large list
```

```toml
type = "sink.file"
format = "xml"
root = "orders"                    # default rows
row = "order"                      # default row
```

Each line outputs a flat object or element and will not be rebuilt into a nested structure. JSON NULL is written as `null`, while XML does not write the element. You can only write to a local or mounted directory.

## Files on S3 and SFTP

File location is independent of format: for any format, adding a `connection` line to `source.file` and `sink.file` allows reading and writing files on a server.

```toml
id = "src_txn"
type = "source.file"
connection = "landing"             # name within connections.toml
uri = "in/txn_*.csv"               # path within the connection; files, directories, or *
```

```toml
id = "out_txn"
type = "sink.file"
input = "tr_txn"
connection = "partner"
uri = "out/txn_${param.biz_date}.xlsx"
```

`connections.toml` (passwords and keys should only be placed in environment variables, or [typed on the page](SETTINGS.md#where-passwords-are-kept); the default name is `<connection_name>_PASSWORD`, which can be changed using `password_env`):

```toml
[prod.landing]
type = "s3"
bucket = "bank-landing"
region = "ap-east-1"
user = "AKIA…"                     # access key id; secret is placed in environment variables. If user is not filled, it uses AWS_* environment variables or the host's own role
# endpoint = "https://minio.example.internal:9000"   # S3 other than AWS, such as MinIO

[prod.partner]
type = "sftp"
host = "sftp.example.com"
user = "clearpipe"
host_key = "SHA256:…"              # server fingerprint; leave blank to use ~/.ssh/known_hosts
# key_file = "/etc/clearpipe/id_ed25519"   # log in using a key; if the key has a password, put the password in an environment variable
```

- SFTP paths start from the directory after login; paths starting with `/` start from the top level.
- Unknown SFTP servers will refuse connections, and error messages will list their fingerprints. Verify with the other party first, then fill in the `host_key`.
- Reading: Files are first downloaded to a temporary directory and then processed according to the format, so the temporary directory must have sufficient space. `_source_file` remains the filename on the server.
- Writing: Files are first written locally; after all checks pass, they are uploaded with a hidden name, and finally renamed to the official name (for S3, upload is completed at the last step). If any previous step fails, the old file on the server remains unchanged.
- When writing multiple files or databases simultaneously, a disconnection at the moment of renaming may result in only partial renaming; in that case, `PARTIAL_PUBLISH` will be reported, listing which ones have been renamed. Rerun to complete the process.
- If the program is forcibly terminated midway, SFTP will leave `.filename.<execution_number>.part`, and S3 will leave incomplete uploads. Neither will be read as data. S3 can use bucket lifecycle rules to clear them automatically.
- For internally issued certificates, fill in the Certificate Authority (CA) certificate in `ca_file`. Certificates where the server signs for itself are not accepted. Source files are not moved or deleted after reading; the dimension tables for `transform.scd2` must be placed locally.

## Read REST API

REST API is also just a source of files: `connection` points to a connection with `type = "http"`, and responses are read according to JSON (or the format specified in `format`). GET is used for normal operations; for those that require sending content before replying, write the `body`, see [sending query content](#submit-query-content-rest-and-soap).

```toml
id = "src_order"
type = "source.file"
connection = "shop"
uri = "/orders"
format = "json"
rows = "data"                      # which layer within the response contains the data rows, see "Reading JSON and XML"

[query]                            # parameters after the URL
date = "${param.biz_date:yyyy-MM-dd}"

[pages]
next = "links/next"                # URL for the next page in the response

[columns]
id  = "int"
amt = "decimal(18, 2)"
```

```toml
# connections.toml
[prod.shop]
type = "http"
url = "https://api.example.com/v1"
auth = "bearer"                    # none (default), bearer, basic (with user), header (add auth_header = "X-Api-Key"), oauth2 (see below)
# headers = { Accept-Language = "zh-HK" }
```

Choose one pagination method based on the provider:

| Provider Method | Implementation |
| :--- | :--- |
| `Link` header contains `rel="next"` | No configuration needed, follows automatically |
| Next page URL is in the response | `next = "links/next"` |
| Next page token (cursor) is in the response | `next = "meta/cursor"`, `param = "cursor"` |
| Using page numbers | `param = "page"`, starts from 1 until a page has no data. If starting from 0, add `start = 0` |
| Using offset (number of records read) | `param = "offset"`, `start = 0`, `step = 100` |

- Will automatically retry up to five times for server busy (429, 500, 502, 503, 504) or connection timeouts, following the provider's requested wait time. Other errors will stop immediately.
- Will stop if the same page repeats, if there is an infinite loop of next pages, or if the next page/redirect points to another host, to prevent reading incorrect data or exposing passwords.
- Passwords must not be written in `connections.toml`, `headers`, or `uri`. Except for localhost, passwords will not be sent over unencrypted http; for internal networks if necessary, connections must specify `tls = false`.
- API responses may vary each time, so a rerun may not produce the same result. To ensure reproducibility, save the response as a file before processing.
- To notify or trigger external systems, use a task calling an external API within a schedule.

### OAuth2: a token for a client ID

Cloud services such as Salesforce and Microsoft 365 do not take a key directly. A client ID and a client secret are exchanged for a token that is good for a short time. Write the connection like this; the nodes stay the same:

```toml
# connections.toml
[prod.crm]
type = "http"
url = "https://example.my.salesforce.com/services/data/v62.0"
auth = "oauth2"
user = "3MVG9…"                    # the client ID
token_url = "https://example.my.salesforce.com/services/oauth2/token"
# scope = "https://graph.microsoft.com/.default"   # only when the service asks for it; spaces between several
```

- The client secret is the password of this connection: type it on the page of the connection, or put it in `CRM_PASSWORD`. Never write it in a file.
- The token is only kept in memory, and everything that uses the connection shares it. A new one is fetched before it runs out. When the service answers 401, a new one is fetched once and the request is made again; a second 401 stops the run.
- There are two ways to send the ID and the secret (in the `Authorization` header or in the body), and nothing to set: the header is tried first, and the other way only when the server refuses.
- When the server refuses, the error is `TOKEN_REFUSED` with its reason; when it cannot be reached for now, it is `NO_TOKEN`, and a schedule tries again as it is set. A row that `sink.file` was about to send then counts as not sent, so nobody has to ask whether it arrived.
- "Try the connection" always fetches a new token, so it shows whether the secret still works.
- Only client credentials are supported, an ID that stands for a system. Not supported: a person who signs in on a web page (authorization code), signing with a certificate or JWT, and services that insist on `audience` or `resource`.
- Tried only with test servers, not with the real Salesforce or Microsoft.

### Submit Query Content: REST and SOAP

Adding `body` will send using POST. The entire pipeline is sent only once, and the response is split into `rows` and `[columns]` as usual.

```toml
id = "src_rate"
type = "source.file"
connection = "core"
uri = "/RateService.asmx"
format = "xml"
soap = "urn:bank/GetRates"         # soapAction within the remote WSDL; do not write if not SOAP
body = """
<GetRates xmlns="urn:bank">
  <day>${param.biz_date:yyyy-MM-dd}</day>
</GetRates>
"""
rows = "GetRatesResponse/rate"     # Start from the element within the Body; do not write Envelope and Body

[columns]
ccy  = "string!"
rate = "decimal(18, 8)!"
```

- **REST**: Write JSON or XML in `body`, do not write `soap`.
- **SOAP 1.1**: Write `soap`; envelope and `SOAPAction` are added automatically. If the WSDL's `soapAction` is empty, write `soap = ""`.
- **SOAP 1.2, or if writing `Header` manually**: Paste the entire `Envelope` into `body`; the version is detected from the content. Write `soap` only if there is an action.
- Can use `${param.…}`; dates usually require explicit formatting, e.g., `${param.biz_date:yyyy-MM-dd}`. Characters like `<`, `&`, `"` within values are automatically handled and will not change the structure of the content.
- Login is written in the connection's `auth`. If the remote party requires the password within the content, write `${secret.CORE_PASSWORD}`, which gets the value from environment variables.
- If the remote party replies with a SOAP Fault, it will stop; the error is `SOAP_FAULT` and the reason provided by the remote party. If the response is not SOAP (e.g., a login page), it is `NOT_SOAP`.
- **Use for querying only; do not use for posting or adding data**, use [send each row to the remote party](#send-each-row-to-the-counterpart) for that. Rerun, resume, and test reading will all send again. Within the same execution, only connection failures, 429, and 503 will trigger an automatic retry; other errors will not, as the remote party may have already processed them.
- Cannot be used with `[pages]`. If the remote party redirects, it will stop; use the new address instead.
- Not supported: WSDL import, WS-Security signing and encryption, attachments (MTOM).

### Row-by-row Query

Add `input` to query once for every row of that node, for example, checking ratings for each customer one by one. Both REST and SOAP are supported.

```toml
id = "src_rating"
type = "source.file"
input = "tr_customer"
connection = "core"
uri = "/customers/${row.cust_id}/rating"
format = "json"

[columns]
cust_id = "string!"                # from problem, used to link back to the original row
grade   = "string"                 # from response
```

- `${row.column_name}` can be written in `uri`, `[query]`, and `body`. Special characters in the value will be automatically handled and will not change the structure of the address or content.
- Columns used must be written with the same name in `[columns]`; if not written, a prompt will appear during `validate`. The output contains only the rows from the response, then use `transform.lookup` or `transform.join` to link back.
- **The same problem is only asked once**. The output follows the order in which the problem first appeared, and remains the same for every execution.
- A maximum of 8 are asked simultaneously. If the other party says they are too busy (429, 503), all are paused, and the number of simultaneous requests will be reduced later. Connection issues, 500, 502, and 504 will trigger an automatic retry, up to five times; if it still fails, it stops.
- Rows with empty values will not be asked, and a warning will be issued. A GET response of 404 is treated as no data, and a warning will indicate how many.
- If the response does not point to the `rows` location, it is treated as no data, and a warning is issued. `[pages]` can be used (except for `body`).
- Only used for `json` and `xml`. It can also be used within a service, but note that the other party's speed will be counted towards the response time.
- Tens of thousands of different problems will be very slow and will also increase the burden on the other party. When the other party provides an entire set of data at once, read the entire set first before performing a `lookup`.

### Send each row to the counterpart

Adding `body` to `sink.file` will send each row to the REST or SOAP service via POST instead of writing to a file.

```toml
id = "snk_post"
type = "sink.file"
input = "tr_posting"
connection = "core"
uri = "/postings"
keys = ["biz_date", "txn_id"]      # distinguish each row; sent rows will not be sent again
body = """
{"ref": "${row.txn_id}", "amount": ${row.amount}, "memo": "${row.memo}"}
"""
```

- **When to send**: Only after all checks pass and the tables are written (but not yet effective) will they be sent, row by row following the input order. If a failure occurs midway, other files and tables will not change. Transactions in the tables are not completed during the sending period, so for more than tens of thousands of rows, it is best to use another pipeline to send.
- **Each row has a fixed ID**, derived from the connection, `uri`, `soap`, and `keys` values. This remains unchanged upon rerun and is placed in the `Idempotency-Key` header. If the other party recognizes it, they will not repeat the account allocation.
- **Counterparty does not recognize the ID and it will not repeat**: Each row is recorded before and after sending in `state/<environment>/sent/`. When rerunning, skip rows that have already been sent.
- Counterparty rejection (400, 413, 422, SOAP `Client` fault): Continue sending other rows, and finally fail with `SEND_REFUSED` and list the reasons; send them again in the next execution. If the address or login is incorrect, stop immediately.
- **Unknown if received** (disconnection after sending, timeout, 500, 502, 504, 409, 503 without `Retry-After`, SOAP `Server` fault): Stop immediately, will not automatically retry, and subsequent executions will not send them until someone decides:

Decide on the page: The Monitor overview and the failed execution will list these rows; each row can be marked as "Received" or "Rerun". "Rerun" will first prompt that duplicate allocation might occur, and you must select "Counterparty confirmed not received" to continue. This requires the Operator role and will be recorded in [Operation Logs](LOGIN.md#operation-logs). The page uses the schedule environment; other environments use commands:

```bash
clearpipe sent list
clearpipe sent arrived core-1a2b3c4d 2026-12-22,T1
clearpipe sent again core-1a2b3c4d 2026-12-22,T1
```

- `arrived` means the counterparty said it was received; `again` means it was not received, send it again in the next execution. For `prod`, add `--env prod`.
- Connection failure, 429, and 503 with `Retry-After` will automatically retry because the counterparty has not processed them.
- If the value of the same key changes, it is `KEY_SENT_WITH_OTHER_CONTENT`, and nothing will be sent. If the counterparty should receive a corrected file, add a version or date column in `keys`.
- If the key is blank or duplicate, stop before sending.
- Within JSON, text and dates must be enclosed in quotes; if `"${row.memo}"` is NULL, it will be written as `null`.
- **REST response 200 is treated as success, the content of the response will not be inspected.** If the counterparty responds with 200 for a "failure", ClearPipe will not know; use other methods for reconciliation. SOAP faults will be recognized.
- **Limitations**: The ID returned by the counterparty will not be saved; changing the `uri`, `soap`, or connection name creates a new list, and previously sent items will be sent again; multiple Workers must share the same `state/`. Cannot be used within a service.

## Read Excel

Reads `.xlsx`, `.xlsm`, `.xlsb`, `.xls`, and `.ods` without needing to install Excel.

```toml
id = "src_report"
type = "source.file"
uri = "${env.raw_dir}/report.xlsx"
sheet = "交易"                      # Do not fill if there is only one visible worksheet
range = "B4:F"                     # Header starts from B4 to column F, until the last row; leave blank for the entire worksheet

[columns]
id   = "string at No."             # text after "at" is the header; if column name is the same as header, no need to write it
amt  = "decimal(18, 2) at Amount"
d    = "date at Date"
note = "string? at Remark"
```

- **Several worksheets of one kind**: `sheet = ["Jan", "Feb"]`, or `sheet = "2026-*"`, or `sheet = "*"` (`*` stands for any text; only visible worksheets count). They become one table with one more column, `_source_sheet`, that has the name of the worksheet. The order is that of the list, or of the worksheets in the file, so a rerun gives the same result. Each one must have the columns that are listed, in any order. With `*`, a blank worksheet is left out with a warning.
- **A table on its side** (the names are in the first column, and each further column is a record): write `header = "left"`. `at` is still the name, and `range = "A2:9"` starts at A2, ends at row 9 and goes on to the last column on the right. `_source_row` is the number of the column. Such a table is read into memory as a whole.
- A table with months or years as column names is not on its side: read it as usual, then use `transform.unpivot`.
- If there is no header, write `has_header = false` and use column letters, for example `amt = "decimal(18, 2) at C"`; if no `at` is written, it reads from left to right.
- Reads the cell value, not the displayed appearance. Numbers are read with 15 significant figures, same as Excel display; for example 0.1+0.2 is 0.3.
- Bad row: formulas never calculated, error values like `#N/A`, numbers placed in date columns (or vice versa), or too many decimal places. Processing is the same as CSV (`on_parse_error`), and indicates the row number of the worksheet.
- Entirely blank rows will be skipped. For merged cells, only the top-left cell has a value and the rest are blank, which will trigger a warning.
- `.xlsx` and `.xlsm` are processed while reading; `.xls`, `.xlsb`, and `.ods` load the entire worksheet into memory.

## Write Excel

```toml
type = "sink.file"
uri = "${env.out_dir}/report.xlsx"
sheet = "Transaction"                      # Default Sheet1

[more_sheets]                      # Optional; other worksheets in the same file, in order
"Branch Total" = "ag_branch"            # Worksheet name = node or node.port providing the data
"Detail" = "tr_detail"
```

- Data from the first worksheet comes from `input`, the rest come from `[more_sheets]`. Reconciliation, circuit breaker, and execution result row counts only look at the first sheet; to reconcile other worksheets, write the node providing the data in the reconciliation, e.g., `tr_detail.COUNT()`.
- Only writes `.xlsx`, the first row is the header (`has_header = false` can disable this). Identical data will write identical files.
- Text, numbers, dates, times, and booleans are all written as Excel's native types. Text like `=1+1` or `007` remains text and will not become a formula or number.
- If Excel cannot accommodate it, the process stops and does not change the value: numbers with more than 15 significant digits (use `string` for numbers), dates before 1900-03-01, times finer than milliseconds, text longer than 32,767 characters, or more than 1,048,575 rows of data.

## JSON and XML within a column {#json-get}

When the content of a column is itself a JSON or XML segment, use `json_get` and `xml_get` to extract a specific value. Anywhere regular expressions can be used (see next section) can be used here, including the `from` in a format file:

```sql
json_get(payload, 'customer/name')
CAST(xml_get(message, 'order/total') AS decimal(18, 2))
```

- Paths are the same as `at` used for reading JSON or XML files. XML starts from the outermost element, so the attribute of `<order id="A1">` is `order/@id`. `../` cannot be used.
- The result is text; numbers are taken from the original source without floating-point conversion.
- If not found, `null`, an empty XML element, or empty content, the result is a null value.
- If the content is not valid JSON or XML, it stops (`JSON_PARSE_ERROR`, `XML_PARSE_ERROR`) and is not treated as a null value. Within a format file, only that specific row will be a bad row. Error messages do not list the content because it may contain personal data.
- Mapping to more than one value (`SEVERAL_VALUES`) or an entire object (`NOT_A_SINGLE_VALUE`) is also an error, consistent with reading files. A list with only one item is treated as the value of that item.
- `clearpipe validate` will point out incorrect paths. If a name is misspelled, it cannot be known in advance, and the result will be a null value.
- Custom entities within XML are always rejected and will not read external files.
- Values extracted from the `pii` column are still personal data.
- The text of the column is read every time it is called. A list cannot be split into one item per row.

## Regular expression {#regexp}

Regular expressions can be used in split `when`, `[stage_vars]`, Mapping `expr`, join `right_filter`, lookup `ref_filter`, `transform.sql`, and format file `clean`, `check`, and `warn`:

```toml
when         = '''regexp_like(account_no, '^\d{10}$')'''
right_filter = '''regexp_like(branch, '^(HK|KLN)', 'i')'''      # 'i': case-insensitive
```

- Three functions: `regexp_like` for checking matches, `regexp_replace` for replacing, and `regexp_match(s, '(…)')[1]` to extract content inside parentheses. Use `'g'` with `regexp_replace` to replace all occurrences.
- Cleaning example: in the `clean` section of the format file, keep only Chinese characters, English letters, and numbers: `regexp_replace(name, '[^\p{Han}A-Za-z0-9]', '', 'g')`.
- Write `\d` as is within `'''…'''` and Markdown tables; use `\\d` inside `"…"`.
- In Markdown tables (Columns and Mapping tables of the format file), "OR" must be written as `\|`, e.g., `'^(HK\|KLN)$'`, otherwise it will be treated as a delimiter. When entering the Mapping table on the pipeline page, write `|` as is; it will be automatically added upon saving.
- Null values match neither `regexp_like` nor `NOT regexp_like`.
- `regexp_like`, `regexp_replace`, `regexp_match`, and `~` support backreferences (`\1`), lookahead, and lookbehind (`(?=…)`, `(?!…)`, `(?<=…)`, `(?<!…)`) within patterns:
  - `regexp_like(s, '(\d)\1{3}')`: the same digit repeated four times consecutively.
  - `regexp_replace(s, '(.)\1+', '\1', 'g')`: keeps only one instance of repeated characters.
  - `regexp_like(s, '^(?!TEST)')`: does not start with `TEST`.
- Standard patterns use Rust's regex, where execution time per value increases only with length. The above syntax uses an engine that retries on failure, which is slower. If a value exceeds one million steps, it stops and reports `REGEXP_TOO_SLOW` instead of treating it as a non-match; the line in the format file is a bad row, with the reason `REGEXP_TOO_SLOW:column_name`.
- The replacement text in `regexp_replace` can use `\1`, `\2`, e.g., `regexp_replace(s, '(\d{4})(\d{2})', '\1-\2')`, turning `202612` into `2026-12`.
- Incorrect patterns will be identified during `clearpipe validate`. If the pattern comes from a column or parameter, it will only be detected during execution. SQL handed over to the database for execution, such as in `source.db`, uses that specific database's syntax.

## transform.join

```toml
id = "tr_join"
type = "transform.join"
left = "src_txn"
right = "src_acct"
how = "left"                      # inner (default), left, full
keys = ["branch", "acct = account_no as text"]
select = ["name", "tier"]         # Optional, includes all columns on the right if not specified
right_filter = "status = 'A'"     # Optional, filters the right side before join
trim_keys = true                  # Optional, ignores whitespace before and after text key
on_duplicate = "keep_first"       # fail_job (default), keep_first, keep_all
order_by = ["upd_time desc", "status asc", "seq desc"]   # Only required for keep_first
```

When right side keys are duplicated:

- `fail_job`: Stop, and list the duplicate count and examples.
- `keep_first`: Only take the first row for each key after sorting by `order_by`, and issue a warning in the execution log. No limit on the number of sort columns; compare from left to right, with null values sorted last. If all sort columns are identical, the remaining columns are used to decide, so a rerun will always retrieve the same row, but will trigger an additional warning.
- `keep_all`: Keep everything; one row on the left can become multiple rows.

- There is no right join; please swap left and right and use left instead.
- If keys have the same name on both sides, write it once; if names are different, write `left = right`; if types are different, add `as text`, `as number`, or `as date` at the end.
- Columns on the right that have the same name but are not keys will have `_right` appended.
- Null keys will not match each other.

### 3 or more inputs {#more-inputs}

Starting from the 3rd input of `transform.join` and `transform.lookup`, write one `[[more]]` for each, placed after other settings:

```toml
id = "tr_join"
type = "transform.join"
left = "src_txn"                  # main stream
right = "src_acct"
keys = ["acct_no"]
how = "left"

[[more]]                          # merge this line again
right = "src_cust"
keys = ["cust_id"]                # cust_id can be brought by src_acct
select = ["name"]

[[more]]
right = "src_branch"
keys = ["branch"]
how = "inner"                     # only this line uses inner
```

- Merge line by line from top to bottom. The result is exactly the same as merging several nodes sequentially, including the row order: first by main stream, then by the 2nd, then the 3rd.
- Each line can have its own `keys`, `how`, `select`, `right_filter`, `trim_keys`, `on_duplicate`, `order_by`; lookup has `keys`, `[more.range]`, `select`, `ref_filter`, `trim_keys`, `on_duplicate`, `order_by`, `on_miss`.
- If `keys`, `trim_keys`, `how` (join), or `on_miss` (lookup) are not written, they will be the same as the node itself. Others will not be inherited because they belong only to one input. If a line only searches by range without using a key, write `keys = []`.
- Inputs merged after `full` will use the merged key column for matching.
- For lookup, some tables use `reject`: if a row is not found in the first table, it will be split and will not be searched in subsequent tables. `reject` only contains columns from the main file; first the rows not found in the first table, then those not found in the second; `_reject_reason` specifies which one, e.g., `LOOKUP_MISS: src_fx`.
- Page: In the "Input Order" settings, click "Set as Main File" or ↑. When changing the main file, keys will automatically swap left and right; the original `select`, filters, etc., of the new main file will no longer apply and will be cleared.

## transform.lookup

```toml
id = "lk_rate"
type = "transform.lookup"
main = "src_txn"
ref = "src_fx"
keys = ["currency"]
select = ["fx_rate"]
on_duplicate = "fail_job"         # or keep_first with order_by, usage is the same as join
on_miss = "reject"                # null_fill (default), reject, fail_job

[range]                           # optional
value = "txn_ts"
from = "eff_from"
to = "eff_to"                     # if not filled, take the most recent record
include_to = false
on_overlap = "fail_job"            # or take_latest
```

- Each row in the master file matches at most one row; the number of rows will not increase.
- If `[range]` has `to`, `on_duplicate` is not required; overlap is determined by `on_overlap`.
- When `on_miss = "reject"`, rows that cannot be found are output to `lk_rate.reject` with `_reject_reason`.

## transform.change_capture

```toml
id = "chg"
type = "transform.change_capture"
before = "src_yesterday"
after = "src_today"
keys = ["branch", "acct_no"]
ignore = ["upd_time"]             # Optional; or use compare = [...] to only compare specified columns
keep_unchanged = false            # If true, even unchanged rows will be output
on_duplicate = "fail_job"         # or keep_first with order_by, usage is the same as join
```

- Outputs all `after` columns, plus `change_type` (`insert`, `update`, `delete`, `unchanged`) and `changed_columns` (which columns changed).
- Deleted rows output `before` content and are placed at the end. To delete in the database as well, use `merge` with `delete_when` in `sink.db`, see [sink.db](#sinkdb).
- Null and Null are considered identical; `3.0` and `3.00` are considered identical. key can have null values.
- Columns on both sides must be the same, but the order can differ.
- A warning is issued if more than half of the rows in `before` are not found in `after`, as incomplete files will produce the same result.

## transform.surrogate_key

```toml
id = "sk"
type = "transform.surrogate_key"
input = "src_cust"
keys = ["cust_no"]                # One or more columns; or keys = "all" for all columns
output = "cust_sk"
key_map = "customer"              # Lookup table name; "temp" means discard after use
format = "C{region}-{yyyy}-{seq:8}"   # Optional, defaults to pure numbers
restart = ["region", "yyyy"]      # Optional; restarts from the beginning when these parts change
start_at = 1                      # Optional
```

- Issued numbers never change; new data is issued by incrementing the maximum number. New data within the same batch is issued based on key sorting, regardless of input order.
- The key table is located in `state/<environment>/keys/<name>/` and is published together with the output. If the job fails, no numbers are issued. **Must be backed up**; missing files will cause a stop, and numbers will not be reissued. The `[state] dir = "/shared/state"` in `clearpipe.toml` can be changed to a shared disk.
- Multiple pipelines sharing the same `key_map` will share the same numbers; if running simultaneously, the latter will wait for the former to complete.
- Once the key table is created, `keys`, `format`, or `restart` cannot be modified; use a new `key_map` to make changes.
- The format can use columns and business date placeholders: `{yyyy}`, `{yy}`, `{mm}`, `{dd}`. The process will stop if digits are exhausted, columns are null, or a duplicate primary key is generated.
- When `keys = "all"`, any column change will trigger a new number; suitable for data that will not change.
- The key table preserves the original key; if it contains personal data, access to `state/` must be restricted accordingly.
- `clearpipe keys list` lists all key tables and the pipelines using them; `clearpipe keys find customer C001` allows bidirectional lookup. Key tables are Parquet files and can also be read via `source.file`.

## transform.aggregate

```toml
id = "ag"
type = "transform.aggregate"
input = "src_txn"
group_by = ["branch"]             # Optional, merges all into one row

[results]
total = "sum(amt)"
txns = "count(*)"
customers = "count_distinct(cust_id)"
```

Available functions: `sum`, `count`, `count_distinct`, `min`, `max`, `avg`.

## transform.pivot

Pivot rows to columns. For example, converting one row per account per currency into one row per account with one column per currency.

```toml
id = "pv"
type = "transform.pivot"
input = "balance"
keys = ["acct"]
names_from = "ccy"
values = ["HKD", "USD = amt_usd"]  # Which values become columns; the name after = can be changed
values_from = ["amt"]
function = "sum"                   # Optional; sum, max, min, avg, count
unlisted = "ignore"                # fail_job (default), ignore
```

- `values` must be explicitly listed, so columns will not change based on the current day's data. Processing will stop when data contains a value not listed, unless `unlisted = "ignore"`.
- If `function` is not provided, processing will stop if there is more than one row for the same key and value; examples will be listed.
- When `values_from` has more than one column, column names are `HKD_amt`, `HKD_qty`. Cells without data are null values.

## transform.unpivot

Column to row.

```toml
id = "up"
type = "transform.unpivot"
input = "monthly"
columns = ["m01", "m02", "m03"]
name_to = "month"                  # Optional, use the original column name
index_to = "seq"                   # Optional, use 1, 2, 3
value_to = "amt"
skip_empty = true                  # Optional, skip null values
```

When filling multiple columns at once, use `[values]`, and the length of each list must be the same:

```toml
[values]
amt = ["amt1", "amt2", "amt3"]
qty = ["qty1", "qty2", "qty3"]
```

Other columns are kept as is, following the input order.

## transform.union

```toml
id = "un"
type = "transform.union"
inputs = ["src_a", "src_b"]
mode = "all"                      # all means UNION ALL; distinct means UNION
missing_columns = "fail_job"      # or null_fill
```

Columns are aligned by name, not by position.

## transform.sql

```toml
id = "tr_join"
type = "transform.sql"
sql = """
SELECT t.*, c.tier
FROM t LEFT JOIN c ON t.cust_id = c.cust_id
"""

[inputs]
t = "src_txn"
c = "src_cust"
```

For the same data, the results and row order are the same every execution:

- When only selecting columns or filtering, the input order is maintained.
- When `ORDER BY` is used, follow the specified order; for identical rows, sort by other columns.
- For Join, grouping, etc., without `ORDER BY`, sort by output columns from left to right.
- Use decimal for amounts. Floating-point summation, `string_agg()`, `first_value()`, and `LIMIT` without `ORDER BY` are calculated using a single thread and are slower.

## transform.dedup

```toml
id = "dd_cust"
type = "transform.dedup"
input = "src_cust"
keys = ["cust_id"]
order_by = ["upd_time desc"]
keep = "first"                    # If not specified, defaults to last
```

Keep only one row per key, maintaining the input order for the kept row. If `order_by` is the same, determine priority by input order.

## transform.fsm

Each row of data is transitioned through states based on the state machine rule table, adding or subtracting scores and falling into an end pool, while recording the decision path. Single row only: use `transform.sql` for cross-row comparisons; for arithmetic, date calculations, or comparing two columns, use `transform.map` first to calculate them into one column.

```toml
id = "fsm_pool"
type = "transform.fsm"
input = "src_apps"
initial_state = "START"           # Default START
pools = ["POOL_PLATINUM", "POOL_STANDARD", "POOL_REVIEW", "POOL_DECLINE"]
base_score = 450                  # Default 0 (integer)
pool_col = "pool"                 # Default pool
score_col = "score"               # Default score
path_col = "_decision_path"       # Default _decision_path
reasons_col = "_reasons"          # Optional, does not output by default
max_steps = 32                    # Default 64 (minimum 1)
```

The rule table is written under the node as ``#### Transitions: `fsm_pool` `` (or can be written as an inline `transitions` string):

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

For the complete executable pipeline, see `pipelines/credit_fsm_pool.pipe.md` (using sample file `${env.raw_dir}/sample_credit_fsm_apps.csv`) and `docs/ai/nodes-more.md`.

- **Settings and Default Values**: `input` is required; `initial_state` (`"START"`), `pools` (`[]`, if not filled there are no exits and targets named `END` or starting with `POOL_` are considered endpoints; it is recommended to list them to find misspelled pool names during compilation), `base_score` (`0`), `pool_col` (`"pool"`), `score_col` (`"score"`), `path_col` (`"_decision_path"`), `reasons_col` (not output by default), `max_steps` (`64`, exceeding this will report `FSM_MAX_STEPS_EXCEEDED`). Loops, unknown states, `when` syntax, and known input column names are checked during compilation.
- **`Transitions` table columns**: `state` (current state, if the same state is encountered, the first matching rule from top to bottom is triggered), `when` (condition, leave blank for `OTHERWISE`), `target` (next state or endpoint pool), `score_delta` (can be abbreviated as `delta`, optional, defaults to `0`), `reason` (optional, used with `reasons_col`).
- **Available syntax for conditions (`when`)**:
  - Fallback (always true): `OTHERWISE`, a single `TRUE` (case-insensitive), `*`, or blank.
  - Numeric comparison: `column = number`, `!=`, `<>`, `==`, `<`, `<=`, `>`, `>=` (supports integer, precise decimal comparison, and `$score`; `boolean` columns are also compared using `1`/`0`).
  - Boolean comparison (case-insensitive): `column = true`, `column = false`, `column != true`, `column <> false` (equivalent to comparing `1` and `0`; `<`, `<=`, `>`, `>=` do not accept boolean values).
  - String comparison: `column = 'text'`, `!=`, `<>`, `==` (single quotes inside single quotes should be written as `''`; symbols and keywords inside quotes are treated as text; `<` , `>`, `LIKE` are not supported).
  - List comparison: `column IN ('a', 'b')`, `column NOT IN ('a', 'b')` (quotes can be omitted as in `IN (A, B)`; use single quotes if the value contains commas, quotes, or parentheses).
  - Null check: `column IS NULL`, `column IS NOT NULL`.
  - Logical operators: `AND`, `OR`, `NOT` and parentheses `(...)` (Precedence: `NOT` > `AND` > `OR`).
  - Cumulative score: `$score` (e.g., `$score >= 600`).
  - Not supported: Comparing two columns (e.g., `a = b`), arithmetic or date calculations (e.g., `a + b > 1`), `LIKE`, or text or boolean comparisons; these will throw an error during `clearpipe validate`; please use `transform.map` to calculate them into a single column first.
- **Results of null values during comparison**: Uses SQL three-valued logic; a transition is only triggered when the result is "true". When null values participate in `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, the results are all unknown (no match); `NOT (unknown)` is still unknown (for example, if `age` is null, `NOT (age < 18)` does not match); `unknown AND false` is false, `unknown AND true` is unknown; `unknown OR true` is true (matches), `unknown OR false` is unknown. Please use `IS NULL` / `IS NOT NULL` to judge null values. `$score` is never null.
- **Output columns**: Retains all input columns, plus `<pool_col>` (`string`), `<score_col>` (`int64`), `<path_col>` (`string`), and if `reasons_col` is set, adds `<reasons_col>` (`string`). If no rule matches in a certain state, the endpoint is `UNMATCHED` (the end of the path will be `-> UNMATCHED`).
- **Judging path and distinguishing same state/same result**: `<path_col>` concatenates the states and endpoint visited using ` -> ` (for example `START -> PRIME_INC -> AFFLUENT_DTI -> POOL_PLATINUM`). When two rules in the same state lead to the same endpoint, their paths are identical; to distinguish which rule was matched, you can add a `reason` column and set `reasons_col` (rules with a filled `reason` along the way are concatenated with `"; "`), or add intermediate states to separate paths. If none of the rules matched along the entire path have a filled `reason`, the value of `reasons_col` is `"NONE"`.

## transform.waterfall

Allocates limited supply (such as collateral, credit limit, a single repayment, or cost) to multiple demands (such as loans, debts, departments) by order or proportion, automatically calculating by connected component groups to ensure exact conservation between each supply and demand.

```toml
id = "wf"
type = "transform.waterfall"
supply = "src_collaterals"
demand = "src_exposures"
links = "src_pledges"
supply_key = "col_id"             # Default col_id
supply_amt = "avail_amt"          # Default avail_amt
demand_key = "exp_id"             # Default exp_id
demand_amt = "exp_amt"            # Default exp_amt
link_supply_key = "col_id"        # Default same as supply_key
link_demand_key = "exp_id"        # Default same as demand_key
link_cap_col = "link_cap"         # Optional; single pair capacity limit
link_eff_col = "efficiency"       # Optional; conversion rate, defaults to 1 if not specified
link_weight_col = "weight"        # Optional; pro_rata weight, defaults to remaining demand if not specified
link_pass_col = "lien_rank"       # Optional; column for round filtering, used with passes.filter_value
scale = 2                         # 0 to 9; if not specified, uses the maximum decimal places of the amount column, minimum 2

[[passes]]
name = "first_charge"             # Defaults to pass_1, pass_2...
mode = "priority"                 # priority (default) or pro_rata
filter_value = "1"                # Optional; filter pairs where link_pass_col equals this value
order_by = ["rw_saving DESC", "maturity_days ASC"]
max_rounds = 32                   # Default 32; maximum number of redistribution rounds for pro_rata
```

- If `[[passes]]` is not specified, defaults to a single round with `name = "default_priority"` and `mode = "priority"`. `order_by` can use any column from the three inputs; for columns with the same name, `links` is prioritized, then `demand` if no value is found, then `supply` (`lint` will warn about duplicate names). Numbers, dates, times, and strings can be sorted; if no direction is specified, it defaults to `ASC`; for `ASC`, null values are placed last, and for `DESC`, null values are placed first. Other types will stop and report an error. `pro_rata` does not use `order_by`.
- Three executable examples for payment allocation, cost allocation, and collateral allocation: [ai/waterfall.md](ai/waterfall.md).
- Three outputs (downstream writes to `wf.allocations`, `wf.demand_residuals`, `wf.supply_residuals`; writing directly to `wf` is equivalent to `.allocations`):
  - `allocations`: `group_id` (`string`), `pass_name` (`string`), `<demand_key>` (`string`), `<supply_key>` (`string`), `supply_used` (`decimal(18, scale)`), `demand_covered` (`decimal(18, scale)`), `efficiency` (if conversion rate decimal places `s <= 4` then `decimal(18, 4)`, otherwise `decimal(min(38, s + 14), s)`), `alloc_seq` (`int64`).
  - `demand_residuals`: `group_id` (`string`), `<demand_key>` (`string`), `orig_amt`, `covered_amt`, `remaining_amt` (all are `decimal(18, scale)`).
  - `supply_residuals`: `group_id` (`string`), `<supply_key>` (`string`), `orig_amt`, `used_amt`, `remaining_amt` (all are `decimal(18, scale)`).
- **Rounding and Conservation**: Supply available amount is rounded down to `scale` decimal places using the conversion rate; deducted supply amount is rounded up; in `priority` mode, when supply reaches its limit (exhausted), the entire amount is deducted without leaving remainders; `pro_rata` redistributes excess amounts in rounds using the largest remainder method. If the manually specified `scale` has fewer decimal places than the input amount, the extra decimal places will be rounded; if `scale` is not specified, it will not be rounded.
- **Conversion Rate Precision**: If `link_eff_col` is `decimal` and decimal places `s > 4`, it is calculated precisely to `s` places (other types or `s <= 4` maintain 4 places); `s` is maximum 18 places; if exceeded, it will stop and prompt to use `ROUND_HALF_UP(column, 18)` and convert to `decimal(20, 18)` or below.
- **Order when Equal**: For `priority`, if `order_by` is not specified or sorting values are equal, follow `<demand_key>` ascending, then `<supply_key>` ascending, then the original input order of `links`. For `pro_rata`, if remainders are equal, follow `<demand_key>` ascending, then the original order of `links`.
- **Relay Allocation**: Connect `.demand_residuals` to the `demand` of the next `transform.waterfall` (`demand_amt = "remaining_amt"`) to continue allocating the second type of resource.
If memory cannot hold all three inputs, it will write to temporary disk in segments by group and calculate segment by segment; results and order remain unchanged; the keys for supply and demand, as well as the largest group, must still be loaded into memory entirely. Pairs pointing to non-existent keys will be skipped and a warning will be issued.

## source.db

```toml
id = "src_acct"
type = "source.db"
connection = "dwh"
table = "public.account"
# Or: sql = "SELECT * FROM account WHERE biz_date = $biz_date"
pre_sql = "CREATE TEMPORARY TABLE …"                                   # Optional: execute before reading
post_sql = "UPDATE account SET sent = 1 WHERE biz_date = $biz_date"    # Optional: execute after all writing
after = ["prep"]                                                       # Optional: complete these exec.db first
```

- When `pre_sql` and `after` are not provided, read within a read-only transaction.
- Rows added between reading and writing may also satisfy the `post_sql` condition. To mark as "processed", please first record this batch in `pre_sql`, then read only this batch.
- Databases do not have a fixed row order; add `ORDER BY` in `sql` when necessary.

### Parameters in SQL {#sql-parameters}

The same for `sql` of `source.db` and `exec.db`, and for `pre_sql` and `post_sql` everywhere:

```toml
sql = "SELECT * FROM ${env.dwh_schema}.account WHERE biz_date = $biz_date"
```

| Written as | For | How |
| --- | --- | --- |
| `$biz_date` | A value | Given to the database apart from the SQL, with the type of the parameter |
| `${param.name}`, `${env.name}`, `${sys.name}` | The name of a schema, table or column, or a part of it, such as `acct_${param.region}` | Becomes text of the SQL, so it can only be a name |

When the schemas of `dev` and `prod` differ, write each once in a file in `params/` and read it with `${env.…}`; see [SETTINGS.md](SETTINGS.md).

- A name can have letters, digits, `_`, `$` and `.` between its parts, such as `dwh.account`; with SQL Server, Oracle and Db2 also `#`. With a space, quote, semicolon or bracket the run stops before it starts, so the value of a parameter cannot change what the SQL does. An empty value stops it too.
- Capitals are treated as if the name were written in the SQL: without quotes PostgreSQL takes it as small letters, Oracle and Db2 as capitals.
- For a name where capitals matter, or with spaces or `-`, put the whole `${…}` alone in quotes: `"${env.dwh_schema}".account`. MySQL and MariaDB use `` `…` ``, SQL Server `[…]` or `"…"`.
- Dates are written as `20261222`; `${param.biz_date:yyyyMM}` asks for another form.
- `${…}` in a comment is left alone. `${secret.…}` cannot be used.
- `clearpipe validate` names parameters that are not declared, `${env.…}` that the environment does not have, and values that cannot be a name. Values that are only given when it runs are checked then.

## sink.db

```toml
id = "snk"
type = "sink.db"
input = "tr_join"
connection = "dwh"
table = "public.fact_txn"
mode = "merge"                    # insert (default), truncate, replace, merge, update
keys = ["txn_id"]                 # merge can omit this to use the table primary key; replace must include it
delete_when = "change_type = 'delete'"   # optional, only for merge; matching rows will be deleted from the table
pre_sql = "CALL public.before_load()"
post_sql = ["ANALYZE public.fact_txn"]
```

- The loading method is determined by the system per table and will be displayed after execution, e.g., `COPY` or `COPY + merge`.
- Columns, types, permissions, and primary keys are checked before writing; any error will prevent leaving partially written data.
- Connect to `snk.reject` (on the page, draw a line from `sink.db` to another node); rows that cannot be loaded into the table are output there with an appended `_reject_reason`, while others are written normally. If not connected, the process will stop upon encountering such a row and indicate the row number and reason.
  - Rules are automatically read from the database: mandatory columns, text length and character sets, number and date ranges, and duplicate primary keys or unique indexes in the input.
  - If multiple rows exist for the same key, all these rows will be split because it cannot determine which row is correct; to keep one row, use `transform.dedup` first.
  - Issues that only the database knows will still cause the entire write to roll back: foreign keys, `CHECK`, triggers, existing primary keys for `insert`, and keys deemed identical by the database (e.g., case-insensitive).
  - In the contract, `count(snk)` is the number of written rows, and `count(snk.reject)` is the number of split rows. `max_reject_rate` includes the split rows.
- Rerunning `insert` will cause duplicate additions; to enable rerun, please use `merge` or `replace`.
- `mode = "update"` only changes rows that the table already has, and adds none. `keys` follow the same rules as for `merge`: without them the primary key is used, and with them the table needs a unique index on exactly these columns. Only the columns of the input are written, so the input can have just the key and the columns to change:
  - When the table does not have a row, the run stops by default (`ROWS_NOT_FOUND`), says how many there are and the key of one, and undoes everything, so nothing is changed.
  - `on_miss = "ignore"` leaves these rows out, updates the others and warns how many were left out. `on_miss` cannot be used with another `mode`.
  - A row with the same content counts as found. PostgreSQL, MySQL, MariaDB and SQL Server do not write such rows; Oracle and Db2 write the same content again, so an `UPDATE` trigger of the table runs too.
- `mode = "replace"` deletes the range covered by the input first, then inserts; both must succeed together or both roll back. `keys` defines the range, not the primary key:
  - If one file per day, write `["biz_date"]`; if one file per region is sent, write `["region", "biz_date"]`, otherwise data from other regions will be deleted.
  - The range is determined by the input values, so if there is no data in the input, nothing will be deleted, and a warning will be issued.
  - Rows split to `reject` are still counted within the range. If `keys` contain null values, it will stop (`NULL_KEYS`); empty strings in Oracle are also treated as null. If the range exceeds 1,000, it will stop (`REPLACE_TOO_WIDE`) because most cases are due to incorrect primary key writing.
- When `merge` does not specify `keys`, the table's primary key is used. If there is no primary key, or the input lacks the primary key column, it will stop.
- Adding `delete_when` to `merge` allows rows already canceled in the source to be deleted from the table. The condition is an input SQL condition, which can use `$parameter`; rows matching the condition are deleted by `keys`, and others are merged as usual:
  - Connect directly to `transform.change_capture` by writing `delete_when = "change_type = 'delete'"`, without needing to split into two paths first.
  - If the columns used in the condition, or the `change_type` and `changed_columns` of `change_capture` do not exist in the table, they will not be written; if other columns do not exist in the table, it remains an error.
  - If the condition result is null, it is not treated as a deletion. If the row does not exist in the table, it is also not an error, so the rerun result remains the same.
  - Deletion, merge, `pre_sql`, and `post_sql` are part of the same transaction: delete first, then merge; if any step fails, everything is rolled back.
  - Rows to be deleted are checked only by `keys`; if `keys` contain null values, it will stop (`NULL_KEYS`). If the same key needs to be both deleted and written, it will stop (`DUPLICATE_KEYS`).
  - `count(snk)` includes the rows to be deleted. After execution, it displays the actual number of rows deleted from the table, e.g., `5 rows deleted, COPY + merge`.
- `table` can use `${param.name}` and `${env.name}`, such as `${env.dwh_schema}.${param.format}`. The `table` in `source.db` works the same way. For `pre_sql` and `post_sql` see [Parameters in SQL](#sql-parameters).

## exec.db

```toml
id = "refresh"
type = "exec.db"
connection = "dwh"
sql = "CALL refresh_summary($biz_date)"   # For multiple statements, write as a list
after = ["snk_txn", "snk_acct"]           # Optional; sink.db or exec.db
```

Independent SQL steps, such as stored procedures, or those executed once after loading several tables. For SQL that only serves a single read/write, it is simpler to write in `pre_sql` or `post_sql` of `source.db`/`sink.db`.

- No `after`: executes immediately. To read only after a specific step, write `after = ["refresh"]` in `source.db`.
- `after` with `sink.db`: executes only after the contract passes and the table is written.
- Use the same connection for both sides of `after`. If you need to read after writing, please split them into two pipelines.

Common rules for `pre_sql`, `post_sql`, and `exec.db`:

- All SQL and writes within a single execution using the same connection are part of the same transaction and are committed at the end. If any step fails or the contract fails, everything is rolled back. Therefore, `COMMIT` and `ROLLBACK` will be rejected.
- MySQL, MariaDB, and Oracle `CREATE`, `ALTER`, `DROP`, `TRUNCATE`, etc., take effect immediately and cannot be rolled back; warnings will appear after execution. Temporary tables (for Oracle, `CREATE PRIVATE TEMPORARY TABLE ora$ptt_…`) are unaffected. Oracle's `DBMS_STATS` and `DBMS_MVIEW` also commit immediately.
- In Db2, only `TRUNCATE` cannot be rolled back, and there must be no other changes prior to it, otherwise Db2 will reject it; use `DELETE` if rollback is required.
- Stored procedures in Oracle and Db2 can `COMMIT` internally, which the system cannot detect; previous changes will take effect immediately and cannot be rolled back if a failure occurs.
- Previewing executes SQL before reading and rolls back after completion; if it cannot be rolled back, previewing will be rejected.
- If data is modified before reading, those rows will remain locked until the execution ends.
- If a SQL Server `#temp table` is created by a statement containing `$parameter`, it will disappear once the statement ends; please create it using a statement without parameters first, then `INSERT`.
- There can only be one statement using `$parameter`; statements without parameters can be separated by `;`.

## subflow

Place steps that multiple pipelines need to perform in another `.pipe.md` and reference it when needed. There is no new file type; that file only needs to specify what comes in and what goes out at the beginning:

```toml
# pipelines/clean_txn.pipe.md ~~~~toml pipeline
id = "clean_txn"
version = "1"
inputs = ["raw"]
outputs = { valid = "tr_map.valid", bad = "tr_map.reject" }

[params]
cutoff = { type = "date", default = "2026-01-01" }
```

In this file, `raw` is used as a node, for example `input = "raw"`.

To specify required columns, use `[input.raw]` instead of `inputs`. If the connected node is missing columns or has different types, execution will stop. [Online services](SERVICES.md) must use this syntax:

```toml
[input.raw]
txn_id = "string!"
cust_name = "string? pii"
amt = "decimal(18, 2)!"
```

To reference its pipeline, write it like this:

```toml
id = "clean"
type = "subflow"
pipe = "pipelines/clean_txn.pipe.md"   # Path starting from the project folder

[inputs]
raw = "src_txn"

[params]
cutoff = "$biz_date"
```

Then use `clean.valid` and `clean.bad` to read results; if there is only one output, you can just write `clean`.

- Before execution, subflow nodes are placed into the main pipeline, so speed, memory, personal data tracking, and batch publish are the same as writing directly in the main pipeline. The names of these nodes are prefixed with `clean__`, for example `clean__tr_map` in error messages and execution logs.
- The same file can be used multiple times in one pipeline, each with its own parameters. A subflow can contain another subflow, but it cannot reference itself.
- **Parameters**: If `[params]` is written, the written values are used; if not written, but the main pipeline has a parameter with the same name, the main pipeline's value is used; otherwise, the default value in the file is used. Values can be fixed text or a single `$name`, but they cannot be mixed.
- A subflow can have its own source and sink, and can also have no input or no output. If `exec.db` writes `after = ["clean"]`, it will wait for all nodes in the subflow.
- Data validation within a subflow (`type = "contract"`) is executed every time it is referenced. Its other tests only execute within its own file.
- Subflow files can be opened and tested in the UI, but inputs must be provided by the pipeline that references it, so they cannot be executed alone.
- Formulas within a subflow should write the column name directly (`amt`) instead of `raw.amt`, because `raw` will be replaced by the actual upstream. `transform.sql` has its own `[inputs]` and is unaffected.
- Unconnected inputs, unknown inputs, or parameters will cause execution to stop before starting and will indicate which file is responsible.

## Connection Settings

File servers (`s3`, `sftp`, `http`) see [「Files on S3 and SFTP」](#files-on-s3-and-sftp) and [「Read REST API」](#read-rest-api); below are databases.

Copy `connections.toml.example` to `connections.toml`. The node syntax does not distinguish between databases, only the connection `type` differs:

| `type` | Database | Automatically selected loading method |
| :--- | :--- | :--- |
| `postgres` | PostgreSQL | `COPY` |
| `mysql`, `mariadb` | MySQL 8, MariaDB | `LOAD DATA`; if the server has `local_infile` disabled, use multi-row `INSERT`, which is slower |
| `sqlserver` | SQL Server | bulk insert (same interface as `bcp`) |
| `oracle` | Oracle 12c or above | batch `INSERT`; `merge` uses batch `MERGE` |
| `db2` | Db2 (Linux, Unix, Windows versions; excluding z/OS and IBM i) | batch `INSERT`; `merge` uses batch `MERGE` |

When setting `source.db` or `sink.db` on the page, "Select from Database" will list the tables and views visible to this account. Once a table is selected for `source.db`, columns and types are automatically filled:

- Only queries the database catalog, does not read any row of data, and does not modify the database. Requires Builder role.
- Filled types all have `?` (can be null). For non-nullable columns, change to `!`. Add `pii` manually for personal data.
- Types that cannot be written in `[schema]`, such as a time without a date, will not be filled, but they will still be read, and the page will list which columns they are.
- When connecting to your own schema (MySQL is database), do not write the table name because `dev` and `prod` names may differ. For PostgreSQL and SQL Server, the schema must be specified.

MySQL differences:

- `truncate` mode uses `DELETE` because MySQL's `TRUNCATE` cannot be rolled back. Tables must be InnoDB.
- MySQL will modify invalid values and only issue a warning during loading; here, any warning will cause a stop and rollback.
- If the fractional seconds of a time exceed the column's capacity, it will stop instead of rounding.
- Binary columns like `BLOB` or `BIT` must be converted within SQL first, e.g., `HEX(column)`.

SQL Server differences:

- `truncate` mode uses `TRUNCATE`; SQL Server can roll it back. If a table is referenced by a foreign key or lacks `ALTER` permission, it will automatically switch to `DELETE`.
- CHECK constraints and triggers execute as usual and are not skipped like the `bcp` default. If input contains identity columns, the input values are preserved.
- `datetime` can only store .000, .003, or .007 seconds; `datetime2(n)` has exactly n fractional digits. If the time cannot be stored, it will stop instead of rounding.
- To store Chinese characters, please use `nvarchar` or `varchar` with UTF-8 collation; if other `varchar` columns cannot store the text, it will stop instead of becoming question marks.
- When reading, the 7th fractional digit of `datetime2(7)` will be truncated; `datetimeoffset` is converted to the pipeline time zone; `money` values exceeding 9,007,000,000 must be converted to `decimal(19, 4)` within SQL.
- Columns like `varbinary` or `geography` must be converted within SQL first, e.g., `CONVERT(varchar(max), column, 2)`.

Oracle differences:

- No need to install Oracle client separately; the driver is included in the executable. Enter the service name in `database`, e.g., `FREEPDB1`. If the server forces Native Network Encryption, the connection will fail; please use TLS instead.
- Oracle does not support empty strings, which become NULL upon writing. The count will be listed in the execution results; if a required column or a `merge` key is an empty string, it is treated as having no value.
- Text length is calculated based on the column declaration: `VARCHAR2(10)` is usually 10 bytes, while `VARCHAR2(10 CHAR)` is 10 characters. If the database character set is not `AL32UTF8`, overly long text will be rejected by the database, the entire batch will rollback, and no split will occur.
- Names without quotes are always lowercase within the pipeline. Mixed-case names must be quoted, for example `table = "\"MyTable\""`.
- `DATE` columns contain time and are read as `timestamp`; if only the date is needed, specify `date` in `[schema]`, otherwise values with time will cause the process to stop.
- `NUMBER` without specified precision is read as `decimal(38,10)`; values that do not fit will cause the process to stop. For integer columns, please specify `int` in `[schema]`.
- The `truncate` mode uses `DELETE` because Oracle's `TRUNCATE` commits immediately and cannot be rolled back.
- Fractional seconds are read up to six digits; more will cause the process to stop; `TIMESTAMP WITH TIME ZONE` is converted to the pipeline's time zone.

Db2 differences:

- Requires the free IBM Db2 client (`clidriver`) because IBM does not provide drivers that can be bundled within the executable. Place the `clidriver` folder next to `clearpipe`, or use the `IBM_DB_HOME` environment variable to specify the location. It is only loaded during the first Db2 connection usage; failing to install it does not affect other nodes. To obtain it: run `pip download --no-deps ibm_db` and extract the `.whl` to get `clidriver`.
- The `truncate` mode uses `DELETE` because Db2's `TRUNCATE` cannot be rolled back.
- The process will stop if decimal places or fractional seconds cannot be stored; Db2 itself silently truncates them. `DECFLOAT` keeps only 16 or 34 significant digits; any extra rows are treated as unable to fit and will not be rounded.
- Unique indexes treat NULL values as the same value, so two rows with NULL in the input are considered duplicates.
- Text column length is calculated by bytes; one Chinese character occupies 3 bytes. Columns declared with `CODEUNITS32` are calculated by characters. Trailing spaces in a line are also included in the length because Db2 silently truncates exceeding spaces.
- Db2 ignores trailing spaces when comparing text, so if a `merge` key ends with a space, it will cause the process to stop.
- Clearing or merging large tables requires sufficient transaction logs; if insufficient, the process will stop and roll back (`SQL0964C`). Please ask the DBA to increase `LOGFILSIZ` and `LOGSECOND`.

- Please use UTF-8 databases for both Oracle and Db2. Characters that cannot be stored in other character sets may be replaced by the database with different characters without error. Binary columns like `BLOB` or `RAW` must be converted within the SQL first, such as `RAWTOHEX(column)` or `HEX(column)`.

Passwords are read only from environment variables or from those that this machine keeps encrypted (see [SETTINGS.md](SETTINGS.md#where-passwords-are-kept)); an error will occur if `password` appears in the configuration file.
