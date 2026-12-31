# Guide for AI assistants

This folder is a ClearPipe project. Data pipelines (`pipelines/*.pipe.md`), schedules (`schedules/*.sched.md`) and services (`services/*.svc.md`) are text files. One program, `clearpipe`, checks and runs them.

## Run `clearpipe`

Run it in this folder. When there is no command `clearpipe`, use `.clearpipe/clearpipe` with the same arguments (on Windows `.clearpipe\clearpipe.cmd`). It is written each time the pages of ClearPipe are opened; when it is missing, or cannot find the program, ask the user to open ClearPipe and leave it open.

## What to read first

The guide is inside the program and needs no internet. **Read only the one page that the task needs**: `clearpipe guide flow`. For one section, add words of its heading: `clearpipe guide nodes transform.join`. A link in a page, such as `nodes-more.md#json-get`, can be used as it is: `clearpipe guide nodes-more.md#json-get`.

| Task | Run |
| --- | --- |
| Write or change a pipeline | `clearpipe guide flow`, then the nodes you use in `clearpipe guide nodes` |
| Running totals, compare with the previous row, row numbers, days in a row | `clearpipe guide windows` |
| Share out amounts in order or by proportion: collateral, repayments, costs | `clearpipe guide waterfall` |
| Fixed-width files, Excel, JSON, XML, pivot, sequence numbers | `clearpipe guide nodes-more` |
| Clean or check files, use a date from the file name or header, formats that change | `clearpipe guide formats` |
| Clean and check a dataset, a table, Excel and so on, written once for several pipelines; compare the row count with the last load | `clearpipe guide rules` |
| Hand data to another pipeline without a path (dataset) | `clearpipe guide datasets` |
| Several pipelines share the same steps | `clearpipe guide subflow` |
| S3, SFTP, REST, SOAP; ask or send once per row | `clearpipe guide nodes-remote` |
| Databases | `clearpipe guide nodes-db` |
| Tests, reconciliation | `clearpipe guide tests` |
| Compare the output of an old and a new system | `clearpipe guide compare` |
| Schedules, backfill, resume after a failure | `clearpipe guide schedule` |
| Several start times, conditions, branches, deadlines, scripts | `clearpipe guide schedule-more` |
| APIs, load files when they arrive, read Kafka messages | `clearpipe guide service` |
| A command fails, or the result is wrong | `clearpipe guide errors` |
| Commands | `clearpipe guide CLI` |
| Where a column comes from, what a change touches | Run `clearpipe dictionary`, then search `data_dictionary.md`; see `clearpipe guide DICTIONARY` |
| Defaults of a project, settings that differ between `dev` and `prod` | `clearpipe guide SETTINGS` |
| Packages, install and go back in production | `clearpipe guide BASELINE` |
| Daily backup of a server, cleaning of old records, restore | `clearpipe guide BACKUP` |

The pages in capitals have every option and are long. Read one section of them, and only when the short page has no answer: `clearpipe guide NODES transform.join`.

## Where this project differs from the examples of the guide

- The examples use the parameter set `ps_dwh_storage`. When `params/` does not have it, leave out the line `param_sets` and write the paths themselves: `data/in/…` for sources, `data/out/…` for results.
- The files that the examples read (`sample_txn.csv`, `docs/ai/data/…`) are not in this project. Use the files of the user.

## Rules

1. After every change, run `clearpipe validate <file>`. Do not go on until it succeeds.
2. Before you say "done", `validate`, `lint`, `test` and `run` must all succeed, and you must have looked at the output files. Say plainly what you did not run.
3. Use only nodes and settings that appear in the guide. Do not guess, and do not use the syntax of other tools.
4. Amounts are `decimal`, never `double`.
5. Never delete a test, a reconciliation or a check to make a command succeed.
6. Never delete `state/` or `.clearpipe/`. Never write a password into a file.
7. Ask the user first before: writing to production (`--env prod`), changing a database, writing to S3 or SFTP, sending data to another system, `sent arrived`, `sent again`, `schedule enable`, `service on`, `service use`, `service load`, `package install`, `package use`, `clean --yes`, `restore`, `accept`, `release`, `skip`, `test-alert`, and changes with `user`.
8. When a business rule is not clear, ask: for example which of two duplicates counts, or what to do when a rate is missing.

## Small models and MCP

Give a small model only: this file, `clearpipe guide flow`, the sections of the nodes it needs, the first five lines of each source file, and one task. Hand errors back word for word, together with `clearpipe guide errors`.

Assistants with tools can use `clearpipe mcp` (standard input and output). It offers `clearpipe_guide`, `clearpipe_validate`, `clearpipe_lint`, `clearpipe_explain`, `clearpipe_test` and `clearpipe_lineage`. It cannot run a pipeline, look at intermediate data or operate a schedule; use the commands for that.
