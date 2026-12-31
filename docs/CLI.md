# Commands

Overview of commands for users. Each command can be followed by `--help` to see all options.

Commands can be executed in any subfolder within a project (a folder containing `clearpipe.toml`). Paths in commands are relative to the current location; `data/…` within a pipeline is relative to the project root. When executing outside a project, add `--project <project folder or name>`, and paths in commands will be relative to that location.

## Installation

```
cd dev
cargo build --release -p cli
```

The executable is `dev/target/release/clearpipe`; tested versions are in `bin/clearpipe`. To run `clearpipe` directly from anywhere, use `cargo install --path crates/cli`.

## Project

| Goal | Command |
| --- | --- |
| First use: automatically create home and `default` project, and open the UI | Run `clearpipe ui` outside a project |
| Same as above, and automatically open the browser; if already running, only open the UI | `clearpipe ui --open`, or double-click on the desktop, see [PROJECTS.md](PROJECTS.md#double-click-on-desktop) |
| Create another project | `clearpipe project new finance` |
| List projects | `clearpipe project list` |
| Use a specific project | Add `--project finance` to any command |

Location, configuration, and other options can be found in [PROJECTS.md](PROJECTS.md).

## Pipeline

| Goal | Command |
| --- | --- |
| Open UI: Build settings, Monitor to view runtime status | `clearpipe ui` (or `clearpipe master`, same thing), then open http://127.0.0.1:7421 |
| Check syntax | `clearpipe validate pipelines/x.pipe.md` |
| Check common risks and personal data | `clearpipe lint pipelines/x.pipe.md` |
| Check an entire folder (excluding subfolders) | `clearpipe validate pipelines`, `clearpipe lint pipelines` |
| Check format files and check for duplicate filenames | `clearpipe validate formats` |
| Draft format files from copybook, schema file, or CSV sample; draft new versions when format changes | `clearpipe format new CUSTMAST.cpy` |
| View position and length of each column in the format file | `clearpipe format show custmast` |
| Dry run an entire file using the format file without writing anywhere | `clearpipe format try cust_HK_20261222.csv` |
| See what is in a file: type, empty values and different values of each column, what looks wrong, and checks to consider | `clearpipe overview data/in/cust.csv`; for Excel add `--sheet <name>`; for programs add `--json` |
| The same for a source of a pipeline, also a database | `clearpipe overview pipelines/x.pipe.md src_cust -p biz_date=2026-12-22` |
| View final parameter values and execution order | `clearpipe explain pipelines/x.pipe.md` |
| Peek at data from a specific node without writing files | `clearpipe debug pipelines/x.pipe.md --peek tr_map.valid --limit 20` |
| Query written output files and print CSV to stdout | `clearpipe query "SELECT * FROM o WHERE ccy = $ccy" -t o=data/out/x.parquet -p ccy=HKD` |
| Query dataset | `clearpipe query "SELECT * FROM risk.customer WHERE _biz_date = '2026-12-22'" --env dev` |
| List all datasets | `clearpipe dataset list` |
| Generate data dictionary (Markdown and Excel) | `clearpipe dictionary`, see [DICTIONARY.md](DICTIONARY.md) |
| Run tests | `clearpipe test pipelines/x.pipe.md`, or `clearpipe test pipelines` |
| Run | `clearpipe run pipelines/x.pipe.md -p biz_date=2026-12-22` |
| Draw diagram (Mermaid) | `clearpipe diagram pipelines/x.pipe.md` |

`query` only accepts a single `SELECT` statement; you can use `-t` to provide multiple files and `JOIN` them. Every column in a CSV file is text; you must use `CAST(… AS DECIMAL(18, 2))` before calculation. Order is not guaranteed, so use `ORDER BY` if needed. Files specified with `-t` will not mask personal data because they read already published files; personal data in datasets will be replaced with IDs, see [DATASETS.md](DATASETS.md). `--limit` and `--mem-mb` can limit rows and memory.

Click Run on the pipeline page. If the pipeline has parameters other than `biz_date`, a window will appear for you to fill them in: default values are pre-filled, and required parameters are marked. For pipelines with only `biz_date`, click the date at the top to run directly. When clicking Peek, it will only prompt for missing required parameters.

Drag files from this computer onto the pipeline page canvas to place them into the project's `data/in/` and add a step to read it. CSV columns and types will be populated based on content, with amounts using `decimal`; you can also select files when adding a "File" step. If a file with the same name but different content exists, it will ask whether to overwrite; if a step already reads it, no new step will be added. The limit is 60 MB. Existing steps can have columns filled using **Fill in the columns**. Check them yourself afterwards: only this one file was looked at (200,000 rows at most).

`explain`, `debug`, and `run` can all take `-p name=value` (can be repeated) and `--env prod` (defaults to `dev`); `validate` can only take `--env`, and it will fail if the environment does not exist. `run` has an additional `--mem-mb 4096` to limit memory; if not specified, it uses the available memory of this host and leaves 10% (minimum 2GB) for the operating system, calculated based on the container limit within the container.

Data that cannot fit in memory will be written to temporary disk; the result remains the same but is slower. Upon completion, a `warning` stating `the memory was too small` will be displayed, listing how much was written.

Dates can be written as `20261222` or `2026-12-22`.

## schedule

| Goal | Command |
| --- | --- |
| View all schedules | `clearpipe schedule list` |
| Check schedule files | `clearpipe schedule check` |
| Run one day | `clearpipe schedule start demo_eod --date 2026-12-22` |
| View status and logs for one day | `clearpipe schedule status demo_eod --date 2026-12-22`; if no date is provided, view the most recent execution |
| Resume after failure | `clearpipe schedule resume demo_eod --date 2026-12-22` |
| Stop; unpublished results will be discarded | `clearpipe schedule stop demo_eod --date 2026-12-22`; stop only one job by adding `--job load`; let running jobs finish by adding `--let-finish` |
| Rerun a completed day | `clearpipe schedule start demo_eod --date 2026-12-22 --redo` |
| Backfill a range of days | `clearpipe schedule backfill demo_eod --from 2026-12-01 --to 2026-12-22` |
| Send a test alert (will actually be sent) | `clearpipe schedule test-alert demo_eod` |
| Enable or disable automatic execution | `clearpipe schedule enable demo_eod`, `disable` |

For schedules that run multiple times a day, add `--at 1000` (time) or `--at monthly` (the `when` id) to specify which one. `schedule check` will list upcoming start dates.

When executing on multiple machines, run `clearpipe worker` on other machines; see [WORKERS.md](WORKERS.md).

Automatic execution requires `clearpipe ui` to be running continuously. For other commands and parameters, see [SCHEDULES.md](SCHEDULES.md).

## Baseline and Package

| Goal | Command |
| --- | --- |
| Check the entire project and run all tests | `clearpipe baseline check` |
| Create a baseline for the current design | `clearpipe baseline make v1.2 --note "note"` |
| List all, or create a package | `clearpipe baseline list`, `clearpipe baseline package v1.2` |
| View the contents of a package | `clearpipe package show file` |
| Install; add `--check` to see only what will change | `clearpipe package install file` |
| Roll back to previous baseline | `clearpipe package use v1.1` |
| List installed packages | `clearpipe package list` |

See [BASELINE.md](BASELINE.md).

## Backup and cleaning

| Goal | Command |
| --- | --- |
| Back up now; you can name a folder or a `.zip` file | `clearpipe backup`, `clearpipe backup /backup/before-move.zip` |
| Also all daily inputs of SCD2 dimensions and all datasets | `clearpipe backup --all` |
| List old records that are kept too long, without deleting | `clearpipe clean` |
| Delete them | `clearpipe clean --yes` |
| Restore into an empty folder | `clearpipe restore FILE --to FOLDER` |

See [BACKUP.md](BACKUP.md).

## service

| Goal | Command |
| --- | --- |
| View all services and status for the last 60 minutes | `clearpipe service list` |
| Check service files | `clearpipe service check` |
| Try once locally | `clearpipe service call credit_score application.json`; use `-` as filename to read from standard input. Adding `--rows` only views the converted data rows without calculation or writing |
| Enable, disable | `clearpipe service on credit_score`、`off` |
| Outside `dev`: make a service use the changed design | `clearpipe service use credit_score` |
| Load files already in the folder, or reload | `clearpipe service load receive_files 2026-12-22`, or specify filename |

After enabling, `clearpipe ui` must be running to automatically start service programs. See [SERVICES.md](SERVICES.md).

## account

| Goal | Command |
| --- | --- |
| Create account; the first one is always Admin | `clearpipe user add amy`, others add `--role viewer`, `operator`, `builder`, or `admin` |
| Change role, view original personal data, disable | `clearpipe user change vera --role builder`, `--personal on`, `--active off` |
| Reset password, view all | `clearpipe user password vera`, `clearpipe user list` |

See [LOGIN.md](LOGIN.md) for instructions.

## Others

| Goal | Command |
| --- | --- |
| Compare the old and the new system every day and keep the results; how to write it is in [ai/compare.md](ai/compare.md) | `clearpipe compare run loans --date 2026-12-22`, `clearpipe compare show loans`, `clearpipe compare list` |
| Compare two files only once; differences of one kind are together, with what the rows share and how much the totals differ | `clearpipe verify-parity --legacy old.csv --candidate new.csv --keys txn_id` |
| Generate test fixtures from real data (personal data will only be masked if specified with `--pii-cols`) | `clearpipe fixture-capture data/x.csv --test-id tc_x --target tr_map --pii-cols cust_id` |
| Check lines sent to other systems; make decisions for lines with unknown arrival status | `clearpipe sent list`, `clearpipe sent arrived <name> <key>`, `clearpipe sent again <name> <key>` |
| Check assigned keys | `clearpipe keys list`, `clearpipe keys find customer C001` |
| Merge Parquet files in a folder | `clearpipe compact <folder> -o merged.parquet` |
| Clean up temporary files in `_runs/`. It will be cleaned automatically next time; only needed when you want to free up space immediately or when the machine storing files is no longer in use; do not use while a pipeline is writing to this folder | `clearpipe vacuum <folder> --keep-latest 0` |
| Read the guide for AI assistants, without the internet; it belongs to this version. The first line of `clearpipe --help` tells an assistant about it | `clearpipe guide`, `clearpipe guide flow`, `clearpipe guide nodes transform.join` |
| Connect to editor or AI | `clearpipe lsp`, `clearpipe mcp` |

## Exit Codes

`0` Success; `1` Failure, e.g., test failed, mismatch, execution error; `2` Incorrect command. Automation programs should check this code instead of comparing text.
