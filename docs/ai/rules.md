# Files of rules: write once how data is cleaned and checked, for every pipeline

For data whose columns are already known: datasets, database tables, Excel, JSON, XML and Parquet. For CSV and fixed-width files use a [format file](formats.md); cleaning and checks are part of it.

A file of rules is also in `formats/` and is written like a format file, but it only cleans and checks. It has no `type`, `from` or `layout`.

## Example

These are the rules of `risk.guide_customer` in [datasets.md](datasets.md). The file is `formats/guide_customer.format.md`:

````markdown
# Rules of the customers

~~~~toml format
dataset = "risk.guide_customer"
check = ["count(*) >= 2", "count(*) >= 0.7 * last.count"]
warn = ["count(*) <= 1.5 * last.count"]
~~~~

#### Columns

| column | clean | check | note |
| --- | --- | --- | --- |
| cust_tier | upper(trim(cust_tier)) | cust_tier in ('PREMIER', 'RETAIL') | |
| cust_id | | regexp_like(cust_id, '^C\d+$') | |
````

Every pipeline that reads `risk.guide_customer` follows them. The pipelines need no change and no extra step.

## What the rules are for

Choose one:

| Setting | Used for |
| --- | --- |
| `dataset = "risk.customer"` | Every `source.file` that reads this dataset |
| `connection = "dwh"` and `table = "public.customer"` | Every `source.db` that reads this table with `table`. Write the table as the pipelines do; capitals do not matter |
| `format = "excel"`, `"json"`, `"xml"`, `"parquet"` or `"database"` | The sources that name this file in `format_file`. `"database"` is for a `source.db` with `sql` |

A dataset or table can have only one file of rules. A file of rules has no parameters, and no date in its name.

## Rules

1. **Clean first, then check.** `check` sees the cleaned value. Cleaning does not change the type; a value that does not fit the type is a bad row. Text that is blank after cleaning counts as no value.
2. List only the columns that have rules; the others are read as they are. The `check` of a column does not apply to a row without a value. If a value is needed, write `cust_id is not null` in the `check` of the settings.
3. The `check` of the settings can hold a condition between columns (`close_date >= open_date`), a fixed minimum (`count(*) >= 1000`), or a comparison with the last load (`count(*) >= 0.7 * last.count`, `sum(balance) <= 1.5 * last.sum(balance)`). `warn` is written the same way, but only warns.
4. `last` is the latest successful load of an earlier day; running the same day again does not compare it with itself. The pipeline needs `biz_date`. The first time there is no last load, so it only warns.
5. **One bad row stops the run.** No output is written; all bad rows with their reasons are in `.clearpipe/rejects/`. Only when the user says that the good rows may be loaded, add a node that reads `<id>.reject`. The numbers of such a load are not kept as the "last" of the next comparison.
6. The checks are made when data is read, not when a dataset is written.
7. The user decides the minimums and ratios. Do not guess them.

`regexp_like`, `code()` and the shared functions of `formats/common.md` can be used as in a format file.

## Check and test

`clearpipe validate formats/` checks all files of rules and lists which pipelines use each one. A wrong column name gives an error here.

To test the rules of a source: `Input` is the data that is read, `Expect` is the cleaned data. Conditions on the whole load, such as `count(*)`, are not checked in a test. Write this in the pipeline that reads the data:

`````markdown
~~~~toml test
id = "tc_rules"
target = "src_cust"
~~~~

#### Input: `tc_rules.main`

| cust_id | cust_tier | risk_flag |
| --- | --- | --- |
| C1 | premier | true |
| X2 | RETAIL | false |

#### Expect: `tc_rules.out`

| cust_id | cust_tier | risk_flag |
| --- | --- | --- |
| C1 | PREMIER | true |

#### Expect: `tc_rules.reject`

| _source_row | _reject_reason |
| --- | --- |
| 2 | CHECK:cust_id: regexp_like(cust_id, '^C\d+$') |
`````
