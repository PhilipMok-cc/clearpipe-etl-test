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
| `"previous"` | The previous business day, by the calendar |
| `"last_month_end_business"` | The last business day of the month before |
| `"last_month_end_calendar"` | The last day of the month before, whether it is a holiday or not |
| `"2026-12-22"` | Specified date |
| `"${param.base_date}"` | Determined by parameter |

Stop if there is no data for that day (`DATASET_DAY_MISSING`), and write which recent days exist; it will not automatically read other days.

## A date of its own for each source

One pipeline can read several days. Each source has its own `date`, or the dates are parameters that file names, datasets and SQL share:

```toml
[params]
biz_date  = { type = "date", required = true }              # today
last_day  = { type = "date", default = "previous" }         # the business day before
month_end = { type = "date", default = "last_month_end_business" }
before_it = { type = "date", default = "last_month_end_business - 1" }
```

A dataset then has `date = "${param.month_end}"`, a file name `gl_${param.month_end}.csv`, and SQL `$month_end`.

There are two kinds of month end, and you write down which one. Both can go some days back (or on): `- 1` is one business day, `- 1d` is one calendar day. With the calendar of Hong Kong:

| Written | `biz_date` 2026-06-22 (31 May is a Sunday) | `biz_date` 2026-12-15 (30 November is a Monday) |
| --- | --- | --- |
| `last_month_end_business` | Fri 29 May | Mon 30 November |
| `last_month_end_business - 1` | Thu 28 May | Fri 27 November |
| `last_month_end_business - 1d` | Thu 28 May | Sun 29 November |
| `last_month_end_calendar` | Sun 31 May | Mon 30 November |
| `last_month_end_calendar - 1` | Fri 29 May | Fri 27 November |
| `last_month_end_calendar - 1d` | Sat 30 May | Sun 29 November |

- All of them are worked out from `biz_date`, so they move with it when an old day is run again.
- The calendar is `calendar` in `[defaults]` of the project; a schedule that names its own calendar uses that one. In a project without a calendar, Monday to Friday are business days. A year that the calendar does not have stops the run.
- You can see each date before a run: in the window with the parameters, in the job on the schedule page, and with `clearpipe explain`. `clearpipe run` prints them when it starts.
- Another day can still be given for one run, such as `-p month_end=2026-04-30`.
- `last_month_end` is the month before. `days = "month_end"` and `${schedule.month_end}` of a schedule are the same month.

## Regions executed separately: `part`

When multiple executions on the same day each write one file, the writer adds `part = "${param.region}"`. The reader does not write `part` to read everything for that day, or if it writes `part = "HK"`, it will only read one file. Since the system does not know how many files there are, when reading everything, use `after` in the schedule to wait for all regions to complete.

## Keep a value for the next run

To load only new data each day, a pipeline must know up to which time or number it loaded before. Write that value into a dataset and take it back with a parameter; no table of its own is needed:

```toml
[params]
biz_date = { type = "date", required = true }
last_ts  = { type = "timestamp", from = "state.load_orders.last_ts", default = "2020-01-01 00:00:00" }
```

`from` is "dataset name.column". It takes the value of **the newest day before `biz_date`**, and is then used like any other parameter: `$last_ts` in SQL, `${param.last_ts}` in a path. The same pipeline writes `dataset = "state.load_orders"` with an ordinary `sink.file`; it has one row, such as `SELECT COALESCE(max(ts), $last_ts) AS last_ts`. The whole example is in [ai/datasets.md](ai/datasets.md#keep-a-value-for-the-next-run).

| Case | Value that is used |
| --- | --- |
| The same day again | As the first time, because only earlier days count |
| An old day | That of the newest day before it, never a newer one |
| The run before failed | A run that fails writes no dataset, so it is the value before that |
| Nothing ran on the business day before (for example, once a month) | That of the newest day that has one |
| There is no earlier day | `default`; without `default` the run stops, and you give the value with `-p` |
| Given with `-p last_ts=…`, or by the schedule | The given value |

- **For the same output when a day is run again, the SQL needs an upper limit too**, such as `ts < CAST($biz_date AS TIMESTAMP) + INTERVAL '1 day'`. Otherwise an old day also reads what came later.
- **SQL Server, and times finer than a microsecond:** a pipeline keeps six decimal places of a second. A `datetime` or `datetime2(7)` column has more, so its last row is later than the value that was kept, and the next day would read it again. Cast the column everywhere in the SQL: `SELECT id, CAST(ts AS datetime2(6)) AS ts … WHERE CAST(ts AS datetime2(6)) > $last_ts AND CAST(ts AS datetime2(6)) < DATEADD(day, 1, $biz_date)`. Oracle and Db2 stop at such times and name the cast.
- **`datetimeoffset` of SQL Server:** the server takes `$last_ts` for UTC, but it is in the time zone of the pipeline, so rows would be left out. Bring the column into that time zone first, everywhere in the SQL: `CAST(ts AT TIME ZONE 'China Standard Time' AS datetime2(6))`. PostgreSQL, MySQL and Oracle do this by themselves.
- The dataset must have exactly one row and the value must not be null, or the run stops. For a day without new data, keep the old value with `COALESCE`.
- With [`keep`](#location-and-retention-days), a run for a day before the oldest one stops: the earlier values may have been deleted, so it cannot be taken for a first run.
- To keep a value for each region, write `part = "${param.region}"` in both the dataset and the parameter.
- The value goes into the records of runs, so it cannot be a column with personal data.
- A run prints the value and the day it comes from when it starts, and so does `clearpipe explain`. `clearpipe test` does not read the dataset; it uses `default`.
- A schedule needs `previous = "required"`. Otherwise a backfill runs several days at the same time, before the value of the day before is written; `schedule check` reports it.
- Services (API, arriving files, Kafka) cannot use `from`; give the value in `[params]` of the service.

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

`keep` deletes only after a successful write, and counts backward from the latest business day, not by execution time. Days after today do not count as the latest, so one run with a wrong year does not delete the older days. `datasets/` contains data and should not be put into git.

Each `biz_date` has a file of its own, such as `20261222.parquet`; running a day again replaces only the file of that day.

### Another folder for some prefixes

Long-term data and what is only calculated on the way can lie apart and be kept for different times. `[dataset.prefix]` says what is different; everything else is as in `[dataset]`:

```toml
[dataset]                          # calculated on the way
dir = "/fast/work"
keep = "7d"

[dataset.risk]                     # every risk.… is long-term data
dir = "/archive/datasets"
keep = "forever"                   # nothing is deleted
```

`risk.customer` goes to `/archive/datasets/<env>/risk/customer/`, and `tmp.step1` to `/fast/work/<env>/tmp/step1/`. Pipelines stay as they are and only use the name. With several machines, every folder must be on a shared disk. The page of the project settings can change this too.

**When you change a folder, move the old files yourself.** The program does not move them. Days that were not moved are not read, but you are told: reading a missing day stops and names the old place, and runs, queries, the Datasets page and `clearpipe dataset list` mention it. Move the whole folder of the prefix from below `<env>/` of the old place to below `<env>/` of the new one.

A short `keep` deletes the file of the last month end. A pipeline that reads the last month end needs at least 40 days, and more when it goes further back.

## View and SQL

Click **Datasets** on the page. The left side shows all datasets, and the right side shows the writer, reader, available dates, columns, and the first 100 rows, and you can write `SELECT` queries. Press ⌘+Enter (Ctrl+Enter for Windows) to execute, and press Stop to stop. There is no limit of rows or time, and you can scroll to the last row; "All data" reads the whole dataset. A complete result can be downloaded as CSV or Parquet.

Commands can also:

```bash
clearpipe dataset list
clearpipe query "SELECT region, sum(balance) FROM risk.customer WHERE _biz_date = '2026-12-22' GROUP BY region"
```

- Each dataset is like a table with two extra columns: `_biz_date` (business day) and `_part` (regions etc. executed separately; null if none). If `_biz_date` is specified in the condition, it will only open files for those specific days; if not specified, it will read all dates and provide a prompt.
- You can `JOIN` several datasets, and the command can also use `-t` to add other files. Only `SELECT` is accepted; data cannot be modified.
- Columns added later will have null values in earlier dates. Columns are based on the most recent day.
- Personal data is replaced with codes before SQL execution, so the original text cannot be seen in any formula, but it can still be used for `JOIN` and counting. Codes are calculated based on the `CLEARPIPE_PII_KEY` environment variable. It must be set for environments other than `dev`, otherwise the query will stop and explain; if not set in `dev`, the key within the program will be used, and a prompt will appear.
- A query on the page uses at most 1 GB of memory, then the disk, and its result can have up to 10 GB. A machine runs two at a time, those of "All data" in a pipeline included; the others wait in line, and the page says at which place. With Workers, [they run the queries](WORKERS.md#which-machine-runs-the-queries-of-the-pages). Queries run in another lower-priority process, so that jobs are affected less. When the page is closed, its query ends within 60 seconds. Commands have no limit by default; you can use `--limit` and `--mem-mb`.

## Using in Schedule

For reading jobs, write `after = ["writing job"]`. If omitted, `schedule check` will prompt. When using `date = "previous"` or a last month end, the schedule must include `previous = "required"`, otherwise backfill might read unwritten dates, and `schedule check` will report an error.

Once a dataset is written, it will not automatically start other pipelines; the order is determined only by the schedule.
