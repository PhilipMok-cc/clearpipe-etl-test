# Home folder and multiple projects

Running `clearpipe ui` for the first time on a host will automatically create a home folder containing a ready-to-use project:

```
~/clearpipe/                     Default location on Mac and Linux
  config.toml                    Settings for this host
  logs/                          Program messages, one file per day
  projects/
    default/                     First project, includes a sample pipeline
      clearpipe.toml
      pipelines/  schedules/  services/  formats/  params/  calendars/
      data/in/    data/out/
      .gitignore
```

Existing projects are unaffected: running within a project or using `--project <folder>` uses that project and will not create a home. If this host has a home, its `config.toml`'s `env`, `port`, and `memory_mb` are effective for all projects.

## Where is Home located

Use the first one available in the following order:

1. `--home <folder>`
2. Environment variable `CLEARPIPE_HOME`, must be a full path
3. System default location

| System | Default location |
| --- | --- |
| Linux | `~/clearpipe`. For root, and on a machine where `/var/lib/clearpipe` is set up or can be written to, `/var/lib/clearpipe` |
| Windows | `C:\Users\<name>\clearpipe`, other accounts on the same host cannot see it |
| Mac | `~/clearpipe` |

When running via a Windows service or server account, specify the location using `--home` or `CLEARPIPE_HOME`.

Only `clearpipe ui` and `clearpipe project new` will create a home. If that folder already contains other items but lacks `config.toml`, it will stop and explain, without modifying any files.

## Double-click on Desktop

Double-clicking the program is equivalent to `clearpipe ui --open`, and it always uses the `default` project in the home:

- The first time will create the home and project, then open the browser.
- If it is already running, it will only open the existing page and won't open a new one.
- If 7421 is occupied by another program, it will use the first available empty port (tries up to 20). If `--port` is manually specified, it will only use that one.
- To stop, click **Quit ClearPipe** at the bottom left of the page. Schedules and services will stop together. Only those started this way have this button; if an account exists, only Admin can see it. Closing the browser does not stop it.
- Stop the old version before you open a new one. While the old one runs, a double-click on the new one only shows the pages of the old one, and a message says that another version is running.
- The version you are using is written at the bottom left of the page.

| System | How to distinguish double-click |
| --- | --- |
| Mac's `ClearPipe ETL.app` | Launched via Finder, no terminal. If startup fails, a window will display the reason |
| Mac's single executable | Finder will open a terminal and execute using the full path from the home directory. **Entering the full path in your own home directory without parameters will also be treated as a double-click** |
| Windows | The program has its own window; closing the window also stops it. Tried on one Windows computer |

In other cases, running without parameters will still only print the help description. The `BROWSER` environment variable can specify which program to use to open the URL.

`dev/packaging/mac.sh` packages the compiled program into `ClearPipe ETL.app`, then zips it and calculates the SHA-256.

## Let an AI assistant work in the project

- A new project has an `AGENTS.md` with the rules and the page to read for each task, and a `CLAUDE.md` of one line, `@AGENTS.md`, so that Claude Code reads it by itself. The guide is inside the program: `clearpipe guide` reads it without the internet.
- Who starts ClearPipe with a double-click has no command `clearpipe`. So each time the pages are opened, `.clearpipe/clearpipe` is written (`clearpipe.cmd` on Windows); it runs every command.
- Older projects are not changed. Run `clearpipe guide > AGENTS.md` in the project to add it; not when you have an `AGENTS.md` of your own, because that would be overwritten. For Claude Code, add a `CLAUDE.md` with the line `@AGENTS.md`; when you have one, add the line to it.

## Start from a file of your own or a database

In Build, press + beside "Pipelines" and choose a file under "Start from". You get a pipeline that can be run at once: it reads the file and writes it as CSV to `data/out/`. Then put steps in between.

- The file is copied to `data/in/` of the project; there is no path to type. The limit is 60 MB.
- **CSV** (also `.txt`, `.tsv`, `.dat`): separator, encoding, columns and types are written to `formats/<name>.format.md`. A date in the file name, as in `orders_20261228.csv`, becomes the parameter `biz_date`.
- **Excel**: all visible worksheets are listed; tick those to read, and each becomes a step. The page shows the first rows and guesses whether the names are at the top or at the left; when the guess is wrong, press "Swap rows and columns". Chosen worksheets with the same columns can be read as one table.
- **Parquet** is read as it is. For JSON and XML, make an empty pipeline first and drop the file on it.
- The types are guessed from what is in the file, and the page says what to check.

**From a database**: choose "A database" under "Start from", then the connection and the table, or write one `SELECT`. The connection must be set up for this environment. The pipeline reads the table and writes it as CSV to `data/out/`.

- Choose a table and you see its data overview. To spare the database, only the first 100 rows are looked at. Shares and different values are of those rows only, and no checks are suggested; press "Look at up to 5,000,000 rows" to get them.
- When you want only some of the rows, fill in "Only rows where", such as `country = 'HK'`, and press Enter or "Ask the database again". The database is asked again with the condition; it is not a filter on those 100 rows. The pipeline gets a `SELECT` with this `WHERE` and reads only the rows that meet it.
- A `SELECT` of your own runs only when you press "Data overview". When it adds up or sorts, the database may have to work through all of it, even for 100 rows.
- The database is only read. Anything but one `SELECT`, or a word such as `DELETE`, `INTO` or `EXEC` in it, is refused before it is sent. When a column has such a name, put it in quotes. ClearPipe cannot see what a function in your SQL does, so a database account that may only read is best for the connection.

### Data overview

When you choose a file, the page reads all of it and shows, for each column, the type, the share of empty values, the number of different values, and what looks wrong: a key that is there twice, `HKD` mixed with `hkd`, a few amounts below 0, or dates such as `1900-01-01` that stand for "no date". Press a column to see how its values are spread and which checks to consider.

- A check is added only when you press "Add check". The data is never changed.
- With a check, a run stops when one row does not meet it. The suggestions come from this data only and need not be a rule of your business; when in doubt, ask somebody who knows the data.
- For a pipeline drafted from CSV, the checks go into `check` in the format file. For Excel, Parquet and a source that is there already, a step `chk_…` is added that collects the rows that break a check, with the reason, and a test that there are none.
- For a source that is there already, also a database: press the source in the pipeline, then "Data overview".
- At most the first 5,000,000 rows are looked at. When there are more, the page says that it saw only a part, and it never says that a column has no repeated values. The command can look at more with `--rows`, which takes more memory.
- Of columns marked `pii`, an account that may not see personal data gets only counts: no values, ranges or examples. In a file or table that you have just chosen nothing is marked yet, so all is shown.
- The command `clearpipe overview` gives the same. The same data always gives the same answer.

### All data

Peek shows 20 rows. Press "All data" beside it to see every row, down to the last one. The first rows can be seen while the others are still being read. The button is also at the preview of an output file and on the page of the datasets.

- In the same window you can write one `SELECT` over all the rows. Every step of the pipeline is a table; one with several outputs is written as `tr_map.valid`, and you can `JOIN` datasets (`risk.customer`). An output file has the name `output`; every column of a CSV file is text, so convert before you add up: `sum(amount::decimal(18, 2))`.
- The data is read once, and the page says when. When the pipeline changes, it is computed again by itself; when the data of the source has changed, press "Read again".
- For a large table in a database, run a `SELECT` with `WHERE` or `LIMIT` first: simple conditions are sent to the database, so that only the rows that are needed are read. The page names the conditions that cannot be sent.
- No data is ever changed. When the step, or one before it, has `pre_sql` or `exec.db`, this is not available; Peek is.
- Columns marked `pii` are replaced by tokens; an account that may see personal data sees them as they are.
- A complete result can be downloaded as CSV or Parquet. It holds what the page shows: what is covered there is covered in the file.
- A machine runs two queries at a time, so that jobs are not slowed down; the others wait in line. With Workers, [they run the queries](WORKERS.md#which-machine-runs-the-queries-of-the-pages).
- The rows are kept on this machine (with Workers, in the project folder), 10 GB at most for one window and about 40 GB for all, and deleted when you close the window.

## `config.toml`

```toml
env = "prod"               # The environment of this host; if not specified, defaults to dev
port = 7421
deploy_only = false        # true: design cannot be modified on the page, only installation is allowed
memory_mb = 16384          # Optional

[projects]
default = "projects/default"
finance = "/shared/finance"
```

- The path is relative to home, so the entire home can be moved. Projects can also be placed in other locations, such as a shared disk used by multiple hosts.
- `cert`, `key` and `plain_http` are used to allow access to other hosts, see [LOGIN.md](LOGIN.md#open-to-other-hosts).
- `memory_mb` is the maximum total memory that all ClearPipe programs can use on this host. If not specified, it uses the available memory of this host at that time.
- `env` is just a name; the connections and defaults for each environment are written within the project, see [SETTINGS.md](SETTINGS.md).
- `--port` takes precedence over `port`.
- Passwords cannot be written here; see [SETTINGS.md](SETTINGS.md#where-passwords-are-kept).

## Project

| Goal | Command |
| --- | --- |
| Create project | `clearpipe project new finance` |
| Place in another location, or register an existing project | `clearpipe project new finance --path /shared/finance` |
| List projects | `clearpipe project list` |
| Open the page for a specific project | `clearpipe ui --project finance` |
| Run a command in a specific project | `clearpipe --project finance run pipelines/x.pipe.md` |

- Folders with existing content will only be registered in `config.toml` and will not be modified.
- A new project is an independent git repo (requires git on this machine to create). `.gitignore` excludes `data/`, `datasets/`, `state/`, and `.clearpipe/`. `state/` contains surrogate key mapping tables and must be backed up. Backups: [BACKUP.md](BACKUP.md).
- Every time a save is made in the UI, the version is automatically recorded in `.clearpipe/history.git`, separate from the project's own git. See [HISTORY.md](HISTORY.md).
- Use another project for production environments by installing tested packages. See [BASELINE.md](BASELINE.md).
- When `ui`, `schedule`, `service`, `worker`, `dataset`, `dictionary`, or `keys` are executed outside the project and without specifying `--project`, the project `default` is used. Commands that require filenames, such as `run` or `validate`, will not do this and must specify `--project`.
- If the content of `--project` is a folder in the current location, that folder is used; otherwise, it is treated as the project name.
- To remove a project from the list, delete that line in `config.toml`; the files will not be deleted.

Currently, one `clearpipe ui` manages only one project. If opening multiple projects simultaneously, each must use a different `--port`. Several projects on one page are planned.

## As a Linux service

Not tested on a real server; the following is a starting point:

```ini
# /etc/systemd/system/clearpipe.service
[Unit]
Description=ClearPipe
After=network-online.target

[Service]
User=clearpipe
StateDirectory=clearpipe
Environment=CLEARPIPE_HOME=/var/lib/clearpipe
EnvironmentFile=-/etc/clearpipe.env
ExecStart=/usr/local/bin/clearpipe ui
Restart=on-failure
TimeoutStopSec=60

[Install]
WantedBy=multi-user.target
```

Database passwords etc. are placed in `/etc/clearpipe.env`, which is readable only by root.
