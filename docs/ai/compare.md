# Compare an old and a new system (`.compare.md`)

When a system is replaced, the old and the new one run side by side for some time. Every day the rows are matched by a key and compared column by column. A comparison is the file `compares/<id>.compare.md`; the name of the file must be the `id` in it. The page is "Old and new" in Monitor (`/compare`).

To compare two files only once you need no file: see `verify-parity` in [tests.md](tests.md).

## Example

````markdown
# Example of the guide (old file against new file)

~~~~toml compare
id = "guide_compare"
key = ["txn_id"]
skip = ["load_time"]

[old]
uri = "data/in/old_${param.biz_date}.csv"

[new]
uri = "data/in/new_${param.biz_date}.csv"
~~~~
````

```
clearpipe validate compares/guide_compare.compare.md
clearpipe compare run guide_compare --date 2026-12-22
```

`PASS` means that there is no difference left to explain, with exit code 0. With a difference that nobody has explained, or when nothing could be compared, the exit code is 1.

| Setting | What it does |
| --- | --- |
| `key` | Matches the rows of both sides: one or more columns, which should not repeat on either side. Without it whole rows are compared, and you only learn which rows are missing or extra |
| `skip` | Columns that are not compared, such as the load time. It is an error when neither side has the column |
| `personal` | Columns with personal data, covered in the result, the report and Excel. Columns with `pii` in a format file need not be written again |
| `[old]`, `[new]` | The two sources, with the settings of `source.file` or `source.db` but without `type`. They can be of different kinds |

How to write a source:

| The data is in | Write |
| --- | --- |
| A file | `uri = "in/a_${param.biz_date}.csv"`; for fixed width add `format_file`; for S3 or SFTP add `connection` |
| A database | `connection = "dwh"` with `table = "loan"`, or `sql = "SELECT … WHERE biz_date = $biz_date"` |
| A dataset | `dataset = "risk.loan"`; the part of the business date is read |

When a table holds more than one day, always use `sql` with the date in it.

A `DATE` of Oracle always has a time, so against a file with dates only, every row counts as a difference. Add `schema` on the side that reads the database, so that the column is read as a date, such as `schema = { d = "date" }`. A column with date and time of another database cannot be read like that; convert it in the `sql`, such as `CAST(d AS date) AS d`.

## Rules

- Columns are matched by name; case and order do not matter. A column that one side does not have keeps it from passing, unless it is in `skip`. Columns with other names cannot be matched.
- Only another way of writing the same value counts as the same: `10.0` and `10.00`, or a space or `T` between date and time. Spaces, upper and lower case, leading zeros and 0.01 are differences.
- Do not add to `skip`, or hide a difference in the `sql` of one side, to make it pass; the user decides.

## Results, and differences that are explained

`clearpipe compare show guide_compare` shows the last result again; `clearpipe compare list` lists every comparison and how many days it has passed in a row. Differences of one kind are together. `all have src = 'CORE2'` is what the rows share: look at the step that handles this value first. When nothing is written, nothing was found; do not guess.

For a difference that needs no change in the program, the user writes the reason on the page. It then no longer keeps the comparison from passing, but is still counted every day. An assistant must not explain differences by itself.

Every result is in `state/<environment>/compares/<id>/<date>/`. The summary is always kept, the differing rows for 30 days; to change that, in `clearpipe.toml`:

```toml
[compare]
keep = "90d"
```

## Compare every day

Add a job to a schedule with `compare` in place of `pipeline`:

```toml
id = "compare_loans"
compare = "guide_compare"
after = ["load"]
require = { all = [{ file = "data/in/old_${param.biz_date}.csv" }] }
```

Differences that nobody has explained are sent to the `alert` list, but the job counts as done and the jobs after it go on. When the data cannot be read, the job fails. A business date can be compared again; the last result counts.

"Save and compare every day" on the page makes such a schedule; the user turns it on.
