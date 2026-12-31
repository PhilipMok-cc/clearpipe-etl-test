# Dataset: Read and write data between pipelines using names

For files written by one pipeline and read by another, names can be used instead of paths:

```toml
id = "snk_cust"                    # Write
type = "sink.file"
input = "tr_cust"
dataset = "risk.customer"
```

```toml
id = "src_cust"                    # Read, in another pipeline
type = "source.file"
dataset = "risk.customer"
```

The system determines the file location, filename, and format (Parquet). Pipelines originally using `uri` are unaffected; source files and files handed over to other systems should continue to use `uri` or write to a database.

## Names and Dates

- The name is "prefix.name", e.g., `risk.customer`, `retail.customer`. The prefix is used for classification and to avoid name collisions; use only lowercase English, numbers, and `_`.
- If a pipeline has the `biz_date` parameter, one copy is saved for each business day. The reading side reads the same day by default.
- If a pipeline does not have `biz_date`, there is only one copy, which is replaced every execution.

| `date` of the reading side | Which day to read |
| --- | --- |
| Not specified | The `biz_date` of this execution |
| `"previous"` | The previous business day (calendar-based) |
| `"2026-12-22"` | Specified date |
| `"${param.base_date}"` | Determined by parameter |

Stop if there is no data for that day (`DATASET_DAY_MISSING`), and write which recent days exist; it will not automatically read other days.

## Regions executed separately: `part`

When multiple executions on the same day each write one file, the writer adds `part = "${param.region}"`. The reader does not write `part` to read everything for that day, or if it writes `part = "HK"`, it will only read one file. Since the system does not know how many files there are, when reading everything, use `after` in the schedule to wait for all regions to complete.

## Columns and personal data

- The reader side does not need to write `[schema]`. `validate` identifies which columns and types exist from the writer pipeline; it can also check even if not yet executed.
- To specify required columns, you can write `[schema]`; it will verify each column during reading, see [NODES.md](NODES.md#read-parquet).
- Columns marked as `pii` in the writer pipeline are automatically treated as personal data by the reader pipeline without further marking. The marking is also recorded within the file.
- To see which source a column originally came from, use `clearpipe dictionary`, see [DICTIONARY.md](DICTIONARY.md).
- A dataset can only be written by one pipeline, otherwise `validate` will indicate which other pipeline is responsible.

## Location and retention days

By default, it is placed in `datasets/<env>/<prefix>/<name>/` within the project; no configuration is required. To change the location or automatically delete old days, write in `clearpipe.toml`:

```toml
[dataset]
dir = "/data/clearpipe/datasets"   # Can use ${env.…}; must be placed on a shared disk when using multiple hosts
keep = "90d"                       # Keep only the 90 days prior to the latest day for each dataset; if not written, nothing is deleted
```

`keep` deletes only after a successful write, and counts backward from the latest business day, not by execution time. `datasets/` contains data and should not be put into git.

## View and SQL

Click **Datasets** on the page. The left side shows all datasets, and the right side shows the writer, reader, available dates, columns, and the first 100 rows, and you can write `SELECT` queries. Press ⌘+Enter (Ctrl+Enter for Windows) to execute, and press Stop to stop.

Commands can also:

```bash
clearpipe dataset list
clearpipe query "SELECT region, sum(balance) FROM risk.customer WHERE _biz_date = '2026-12-22' GROUP BY region"
```

- Each dataset is like a table with two extra columns: `_biz_date` (business day) and `_part` (regions etc. executed separately; null if none). If `_biz_date` is specified in the condition, it will only open files for those specific days; if not specified, it will read all dates and provide a prompt.
- You can `JOIN` several datasets, and the command can also use `-t` to add other files. Only `SELECT` is accepted; data cannot be modified.
- Columns added later will have null values in earlier dates. Columns are based on the most recent day.
- Personal data is replaced with codes before SQL execution, so the original text cannot be seen in any formula, but it can still be used for `JOIN` and counting. Codes are calculated based on the `CLEARPIPE_PII_KEY` environment variable. It must be set for environments other than `dev`, otherwise the query will stop and explain; if not set in `dev`, the key within the program will be used, and a prompt will appear.
- The page displays a maximum of 1,000 rows, executes for 60 seconds, and uses 1 GB of memory, executing only one statement at a time. Queries run in another lower-priority process and will not affect ongoing jobs. Commands have no limit by default; you can use `--limit` and `--mem-mb`.

## Using in Schedule

For reading jobs, write `after = ["writing job"]`. If omitted, `schedule check` will prompt. When using `date = "previous"`, the schedule must include `previous = "required"`, otherwise backfill might read unwritten dates, and `schedule check` will report an error.

Once a dataset is written, it will not automatically start other pipelines; the order is determined only by the schedule.
