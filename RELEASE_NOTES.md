# ClearPipe ETL 0.2.0

An early version: try it with copies of your data, not in production.

## New since 0.1.0

The four largest: **a data overview, all rows with SQL, a comparison of an old and a new system, and Workers that Kubernetes opens and closes.**

### Get to know your data

- **Start from a file of your own.** Choose a CSV, Excel or Parquet file on the page, and you get a pipeline that runs at
  once, with the columns and types filled in. No path to type.
- **Or start from a database.** Choose a connection and a table, or write one `SELECT`: you see what is in it, and get a
  pipeline that runs at once. The database is only read.
- **More of Excel.** Tick the sheets to read and see their first rows; read twelve sheets of one kind as one table; read
  tables that lie on their side, with the names at the left.
- **Data overview.** See what is in a file or a source before you work with it: how full each column is, its different
  values, and what looks wrong, such as a key that is there twice or `HKD` mixed with `hkd`. Press "Add check" to put a
  suggested check into the pipeline; nothing is added by itself. Of very large data, the first 5 million rows are looked
  at, and the page says so. `clearpipe overview` gives the same on the command line.
- **Clean and check in one place, for every pipeline.** Write once how a dataset or a database table is cleaned and what
  must be true of it; every pipeline that reads it follows these rules without a change. Rows are cleaned first, then
  checked. A load can need a fixed number of rows, or be compared with the one before, such as "not fewer than 70% of last
  time"; until now only CSV and fixed-width files could do this. Excel, JSON, XML, Parquet and queries work too, when the
  step names the file with the rules. "Add check" on a dataset or a table puts the check into its rules, or only into the
  one pipeline. The checks are made when data is read, not before a dataset is written. Tried with test servers
  of all six databases.
- **See all the data, and query it.** Peek still shows 20 rows. "All data" beside it shows every row of a step, a dataset or
  an output file, and one `SELECT` can go over them and join steps and datasets. Nothing is changed. The page of the
  datasets no longer stops at 1,000 rows and 60 seconds, and a result can be downloaded as CSV or Parquet. Simple conditions on a
  database are sent to it, so that a large table need not be read as a whole.
- **Each source with its own date.** One pipeline can read today, the business day before and the last month end. A date
  parameter or a dataset says `previous`, `last_month_end_business` or `last_month_end_calendar`, with `- 1` for a business
  day or `- 1d` for a calendar day before it. They follow `biz_date`, so an old day can be run again, and you see each date
  before the run. **Changed:** a pipeline that runs on its own now takes the business day before from the calendar of
  the project, as schedules do; until now it only left out Saturdays and Sundays.
- **CSV files are read about twice as fast.** On a Mac with an M6 chip, reading 10 million rows (319 MB) and adding up one
  column takes 0.1 seconds; it was 0.24. Results, checks and messages about bad rows are the same as before.

### Change from an old system

- **Compare an old and a new system, day by day.** For the time when both run side by side: rows are matched by a key and
  compared column by column, however many columns there are. Each side can be a file, a database table or a dataset.
  Differences of one kind are put together, with what the rows have in common; you see how many are left each day, and
  how many days have passed in a row. A difference that is right can be explained in writing; it is still counted. There
  is a report to print, and the rows as Excel. By hand, by command (`clearpipe compare`) or every day by a schedule.

### Connect and keep

- **Type the password of a connection on its page.** It is encrypted and kept in the home folder of the machine, never in a
  file of the project. Environment variables still work and come first. On Windows, do not put the home folder in a shared
  folder: the two files with the passwords and their key have the permissions of that folder.
  [What this protects from, and what not](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/docs/SETTINGS.md#where-passwords-are-kept).
- **The schema in SQL from a setting.** SQL for a database can say `${env.dwh_schema}.account`, so that `dev` and `prod` use
  their own schema. `${param.…}` and `${sys.…}` work too. Only a name is filled in, never other SQL; values stay
  `$biz_date`. **Changed:** `validate` now refuses SQL that uses a parameter that the pipeline does not have; until now it
  failed when it ran.
- **Load only what is new.** A parameter can take the value that an earlier day left, such as the last time that was loaded:
  `from = "state.load_orders.last_ts"`. It is always the newest day before the business date, so a day that is run again
  gives the same output, an old day never uses a newer value, and a run that fails changes nothing.
- **Write to a database without adding rows.** `sink.db` has `mode = "update"`: it changes the rows that the table has. If it
  does not have one, the run stops, says which, and changes nothing; `on_miss = "ignore"` leaves such rows out with a warning.
- **REST and SOAP services with OAuth2.** Give a connection the client ID, the client secret and the address for the token;
  tokens are fetched and renewed by themselves and are never written down. This is for the ID of a system (client
  credentials), not for a person who signs in. Tried with test servers only, not with the real Salesforce or Microsoft.
- **Changed: outside `dev`, a running service keeps its design until somebody chooses the new one.** Until now it took every
  saved change by itself, so it could answer with half of a change. Press "Use the new version" on the page of the
  service, or run `clearpipe service use`; also after you install a package. In `dev` it still takes changes by itself,
  after the files have been left alone for 3 seconds. Before it takes a version, a service works the rules out once
  without rows; when that fails, the earlier version keeps serving.
- **Changed: `validate` finds wrong column names in `transform.map`.** Such a pipeline was called VALID and only failed when
  it ran. A pipeline with this mistake is now refused, also when the mistake is in a custom function.
- **Long-term data in a folder of its own.** `[dataset.risk]` in `clearpipe.toml` gives every dataset that begins with
  `risk.` its own folder and its own time to keep. Files are not moved by the program; it tells you when some are left behind.

### Several machines

- **Workers in Kubernetes come and go by themselves.** When a job waits, the Master opens a Worker with the CPU and RAM that
  the job needs, by the size of its files and by what it used the last times, and closes it when nothing is left to do.
  Tried on a small cluster on one Mac, not with a real Kubernetes service.
  [How to set it up](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/docs/WORKERS.md#workers-that-kubernetes-opens-and-closes).
- **Workers run the queries of the pages too**: "All data" and the SQL of the Datasets page. The Master only hands them out, and
  in Kubernetes opens a small Worker for them. When a Worker is gone in the middle, another one begins again.
  [How it works](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/docs/WORKERS.md#which-machine-runs-the-queries-of-the-pages).
- **The most RAM that a job used** is on the schedule page, in the details of the job.

### On a server

- **A daily backup, and cleaning of old records.** Off until you write `[housekeeping]` with `enabled = true` in
  `clearpipe.toml`. Every day the Master backs up what Git does not have and nobody can make again: key maps, SCD2
  dimensions, the record of schedules and services, what was sent, and accounts. Then it deletes old logs, bad rows,
  details of finished runs and saved inputs of dimensions. Nothing is deleted before you have seen the list with
  `clearpipe clean` and agreed with `clearpipe clean --yes`. `clearpipe backup` makes one at any time.
- **Restore into an empty folder.** `clearpipe restore` never writes over anything, leaves every schedule and service off,
  and lists the days to run again. With the same source files, surrogate keys then get the same numbers as before.
  Backups are not encrypted. [How to set it up](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/docs/BACKUP.md).

### AI assistants

- **The guide for AI assistants is inside the program.** `clearpipe guide` reads it without the internet, page by page or
  one section at a time, and it always belongs to the version you have. The first line of
  `clearpipe --help` says so. The MCP server offers it as well.
- **A new project has an `AGENTS.md`**, so that an assistant knows the rules and what to read. For an older project, run
  `clearpipe guide > AGENTS.md` in its folder.
  A new project also has a `CLAUDE.md` of one line, so that Claude Code reads the rules by itself; an existing project gets
  it when you make one with the line `@AGENTS.md`.
- **An assistant finds the program**, also when you only open it with a double-click: `.clearpipe/clearpipe` in the
  project runs every command.

### Smaller things and fixes

- **A pipeline can be marked as unfinished.** Write `unfinished = "what is still to be done"` in a step or at the top. The
  diagram shows it, `validate` lists it, and neither the pipeline nor its schedules run until it is deleted. The
  data dictionary still follows its columns and says what is open.
- **The data dictionary and `schedule check` are fast when pipelines read each other's files in a circle.** With 24 such
  pipelines the dictionary took more than a minute and now takes less than a second. It also follows a column that comes
  from another column of the same file, written the day before.
- **A schedule without a fixed time.** `start = "manual"` starts only when a person or another system starts it, for the
  business date that they name. Days that nobody started are not shown as missed.
- **A job can start when the first of several others is done.** Write `after = { any = ["a", "b"] }`, or choose it on the page of
  the job. `after = ["a", "b"]` still waits for all.
- **Fixed: a join without an equality could give a wrong answer. Version 0.1.0 has this error too.** It concerns joins
  whose condition does not require any column of one side to equal one of the other, such as `a.amount < b.amount`, or
  `a.x = b.x OR a.y < b.y`. This includes joins inside `transform.sql`. It happens when the left side does not fit in
  the memory limit. Rows could be missing or come twice, without a message, or the run broke off. Ordinary joins on
  equal keys are not affected. Now every join of this kind gives the full answer, and uses the disk when memory is short.
  If you used such a join on large data with 0.1.0, run it again.
- **Fixed: `a IS NOT DISTINCT FROM b AND c` could give a wrong answer. Version 0.1.0 has this error too.** It was read as
  `a IS NOT DISTINCT FROM (b AND c)`, and `IS DISTINCT FROM` and `OR` likewise. With true / false columns the wrong rows
  came out without a message; with other columns the run stopped. Expressions with brackets around the comparison were
  always right.
- **A mapping keeps the capital letters of its columns.** A `target` such as `CustomerID` became `customerid` in the
  output of a `transform.map`. It now stays as it is written, with or without quotes. If SQL further on uses such a column,
  write it as `"CustomerID"`; `validate` tells you where. Names in small letters are not affected.
- **A `transform.map` with many variables starts sooner.** Variables that do not use each other are planned together: a
  mapping with 300 columns and 160 variables starts in half a second, and took 5 seconds or more. The results are the same.
- **A rule can stop the run with its own message**: `COALESCE(rate, fail(concat('no rate for ', ccy)))`. `fail` works in SQL, in
  mappings and in format files, where the row becomes a bad row. A service answers 422 with the message.
- **`double` is a type.** It can be used in `[schema]`, format files, mappings and `[params]`, for rates, probabilities and
  the results of models. Amounts stay `decimal`, and `lint` points out a `double` with the name of an amount. There is no
  `float`; single precision is read as `double`.
- **`decimal` and whole numbers can be written into a `double` column of a database.** Before, the run stopped. Numbers with
  more than the 15 digits that such a column keeps are refused, not rounded.
- **`validate` knows the functions.** A function in SQL or in a `transform.map` that does not exist, or that does not take
  a value of this type, is found by `clearpipe validate`, not only by a run. So is a column with capital letters that is
  written without quotes. Values are not looked at, and SQL that a database runs is left to the database.
- **Text in a CSV file can be kept exactly as it is written.** `keep_text = true` on a `source.file`, or in a format
  file, keeps the spaces around a text and the word `NULL`. Without it nothing changes: spaces are removed, and `NULL`
  means that there is no value.
- **Timestamps reach the year 9999.** `9999-12-31`, which many warehouses use for "no end yet", stopped a run as soon as
  SQL touched it, because SQL counted nanoseconds, which end in 2262. `TIMESTAMP`, `now()`, `to_timestamp` and
  `date_trunc` now count microseconds, and a `date` can be compared with them: `end_date > now()` works. What changes: in
  SQL, digits after the sixth are cut off, also when a Parquet file with nanoseconds is read; a Parquet output has
  microseconds where it had nanoseconds; and `CAST(a_timestamp AS BIGINT)` gives microseconds, a number 1,000 times
  smaller than before. Datasets and dimension tables written by an earlier version are read as before.
- **DataFusion 56.1 and Arrow 60.** A few results change. A `decimal` that becomes a floating-point number, as in
  `TO_FLOAT(amount) * rate`, is now the nearest one; before, its last digit could be off by one. `CEIL` and `FLOOR` of a
  `decimal` have no decimal places (`3`, not `3.00`), so dividing them gives two decimal places fewer: `CEIL(amount) / 7`
  is `1.5714`, not `1.571428`. `NVL` and `IFNULL` of a `decimal` stay `decimal`, as `COALESCE` does; they can still be written
  into a `double` column of a database.
  `PERCENTILE_CONT` of a `decimal` keeps the decimal places of its input and cuts off the rest without rounding: between
  16.52 and 16.53 it gives `16.52`. For the full value, use `PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY TO_FLOAT(amount))`.
- **Fixed: a backfill could leave out days and still say that it succeeded. Version 0.1.0 has this error too.** It concerns
  schedules with `previous = "required"` that are run by command, without an open ClearPipe. When a day failed, the days
  after it stayed in the queue, and the next backfill passed over them. Now it does them, and so does `resume` of the day
  that failed. To find days that were left out, look for "in the queue" in the calendar of the schedule or with
  `clearpipe schedule status`; opening ClearPipe, or a backfill with this version, does them.
- **Fixed: one run with a wrong year could delete the history of a dataset. Version 0.1.0 has this error too.** It only
  concerns datasets with `keep` set. The days to delete were counted back from the newest day, so a run for 2099 made all
  earlier days too old. A day in the future does not count as the newest any more.
- **Fixed: a service that ran for a long time without a change slowly used more memory**, some 10 to 20 MB a day.
- **Faster with many pipelines.** For 100 pipelines that read each other's datasets, the list of pipelines took 1 second
  and now takes 0.04 on a Mac with an M6 chip. A schedule with a long history no longer slows down the program or its
  pages.
- **Removing duplicates is faster.** Reading 5 million rows from CSV, removing duplicates and writing Parquet took 1.35
  seconds and now takes 0.55 to 0.85, on the same Mac.
- **Pages open with less to load:** the browser keeps the scripts and only asks whether they changed.
- **Fixed, for format files that compare with the load before:** a load whose bad rows were left out was kept as the one to
  compare with, so the next day was measured against too small a number. Such a load is not kept any more.
- **Fixed, on Windows:** a pipeline with `transform.scd2`, with a key map that several pipelines share, or that sends its rows to a
  service one by one, stopped with "cannot lock … Access is denied". **Version 0.1.0 has this
  error too.**
- **Fixed, on a Mac without Apple's developer tools:** a new project, or a run, could open the window that installs these tools.
  ClearPipe does not need them, and now works without git when they are missing. **Version 0.1.0 has this error too.**
- **OpenSSL 4.1.1**, the security release of 1 December 2026. ClearPipe uses it for Kafka.
- **Changed: a source with `*` that finds no file fails at once in a schedule.** Until now it was tried once more after a
  minute, while a missing file with its whole name failed at once. Both now do, on this machine, S3 and SFTP. To wait
  for a file, write `require = { all = [{ file = "in/a_${param.biz_date}.csv" }] }` in the job, with the whole name of the
  file and no `*`; it waits for up to 12 hours, or as long as `wait_limit` says.
- **Changed: a `*` in the name of a local file under `require` is refused.** Such a job waited until `wait_limit` and then
  failed, even when the file was there. Now `clearpipe schedule check` says so, and the schedule does not start until the
  whole name is written.
- **The three commands for speed tests are gone:** `bench`, `bench-fsm` and `bench-waterfall`. No pipeline or schedule uses them.
- **The program is smaller**, on a Mac about 120 MB.
- **Fixed, for tests of format files:** a CSV file whose rows take a date from its header line could not be tested, however the
  date was written. Reading such files was always right.
- **You can see which version you use**, at the bottom left of the page. When you open a new version while another one still
  runs, a message says so.
- **Fixed, for schedules on several machines:** a Worker that lost the network between two files of a result could delete
  the first one when it came back, although another machine had made it again in the meantime. And a second Master, started
  by mistake on another machine, could take the project over when the shared disk was a network disk; now it is refused.
- **Fixed, for stopping:** a run could still publish its result when you closed the program just after you pressed Run, or
  stopped its job just before it was ready. The files were whole, but they should not have been there.
- **Fixed, on the pages of connections and project settings:** when you went to the next box and typed at once, the
  letters could end up in the wrong order.

### Before you change from 0.1.0

Your files stay as they are, and nothing has to be converted. Quit the old version before you open this one, run
`clearpipe validate` and `clearpipe test` on your pipelines, and compare the results of the important ones. These things
behave differently; each is explained above:

- `validate` refuses more: wrong column names, functions that do not exist, values of the wrong type, and parameters
  that are not declared. Such pipelines failed before too, but only when they ran.
- Names with capital letters in a mapping keep them, so SQL further on needs `"CustomerID"` in double quotes.
- A schedule does not try again by itself when no file fits a `*`, and does not start when `require` names a local file with a `*`.
- Outside `dev`, a running service takes a changed design only when somebody chooses it.
- A pipeline that runs on its own takes the business day before from the calendar of the project.
- `CEIL` and `FLOOR` of a `decimal` have no decimal places, `PERCENTILE_CONT` keeps those of its input, and `NVL` and
  `IFNULL` stay `decimal`. The last digit of a floating-point result can differ.
- Timestamps in SQL count microseconds, not nanoseconds.
- The data dictionary follows columns further back, so it can name more sources and mark more columns as personal data.

## What it is

**One executable file, about 120 to 150 MB, and nothing else to install.** The designer, the scheduler, the engine and
the API server are all inside. One exception: to connect to Db2, you add IBM's own client.

## Downloads

Or install it with one line, for your own user and without administrator rights. macOS and Linux:

```bash
curl -fsSL https://raw.githubusercontent.com/PhilipMok-cc/clearpipe-etl/main/install.sh | sh
```

Windows, in PowerShell:

```powershell
irm https://raw.githubusercontent.com/PhilipMok-cc/clearpipe-etl/main/install.ps1 | iex
```

| System | File | Tried |
| --- | --- | --- |
| macOS, Apple silicon | `clearpipe-etl-0.2.0-macos-arm64.zip` | on one Mac, macOS 27 |
| Windows 10 and 11, 64-bit | `clearpipe-etl-0.2.0-windows-x64.zip` | most tests and a first start on Windows Server 2025, on a machine of GitHub; the tests of schedules, services and Workers only run on macOS and Linux; 0.1.0 also by hand on one Windows computer |
| Linux x64, glibc 2.28 or newer | `clearpipe-etl-0.2.0-linux-x64.tar.gz` | the tests and a first start on Ubuntu 24.04, on a machine of GitHub, and in a container of AlmaLinux 8; **not on a server in use** |

Linux means RHEL or AlmaLinux 8, Debian 10, Ubuntu 20.04, or newer; not ARM and not Alpine.
[How to use it on a server](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/docs/LINUX.md). For Intel Macs, build it from source. This page shows the SHA-256 of each file under **Assets**.

The downloads are not signed, so your system warns the first time;
[how to open them](https://github.com/PhilipMok-cc/clearpipe-etl-demo#the-first-time-you-open-it).
Films and examples are in [clearpipe-etl-demo](https://github.com/PhilipMok-cc/clearpipe-etl-demo).

## What is in it

Pipelines as Markdown files, edited as text or as a picture; tests and reconciliations that stop a bad
result; schedules with calendars, backfill and corrected files; services (API, arriving files, Kafka);
history and packages; a data dictionary; accounts with four roles. Pages in English, Chinese and Japanese.

## Not proven yet

- PostgreSQL, MySQL, MariaDB, SQL Server, Oracle, Db2, S3-compatible storage, SFTP and Kafka were tried
  against test servers only, some of them without encryption. Never against AWS itself.
- Comparing an old and a new system was tried with CSV files, datasets and test servers of all six databases; not with S3
  or SFTP.
- E-mail and Teams alerts were never sent for real.
- Several machines together were only tried as several virtual machines on one Mac, never as real separate machines.
- Backup and restore were tried on one Mac, on Linux with NFS and SMB test shares, and with the Windows program in Wine; not on a
  real Windows computer, with a real file server, or from one real machine to another.
- Mainframe files were tried with files we made ourselves.

## Known problem

- When you stop a schedule or quit while a very heavy SQL step runs, a file of 5 bytes sometimes stays behind in
  `data/out/_runs`. The results are not affected. The next version will correct it.
