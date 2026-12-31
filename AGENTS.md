# Guide for AI assistants

ClearPipe defines data pipelines (`pipelines/*.pipe.md`), schedules (`schedules/*.sched.md`) and services (`services/*.svc.md`) in text files. One program, `clearpipe`, checks and runs them.

To use the program without compiling it: `curl -fsSL https://raw.githubusercontent.com/PhilipMok-cc/clearpipe-etl/main/install.sh | sh`, or on Windows `irm https://raw.githubusercontent.com/PhilipMok-cc/clearpipe-etl/main/install.ps1 | iex`. Then `clearpipe guide` prints the guide for writing pipelines.

## Folders

| Folder | Content |
| --- | --- |
| `demo/` | Example project: `clearpipe.toml`, `pipelines/`, `schedules/`, `services/`, `data/` and so on. `cd demo` first, or add `--project demo` to a command |
| `docs/` | Documentation; `docs/ai/` is for AI assistants |
| `dev/` | The source of ClearPipe itself. Run cargo here |

To change the program, read only the folder that matters, not all of `dev/`:

| To change | Read |
| --- | --- |
| Settings of a node, `validate`, `lint` | `dev/crates/ir` |
| How a node runs, memory, `clearpipe test` | `dev/crates/engine` |
| The algorithms of SCD2, fsm and waterfall | `dev/crates/operators` |
| File formats, databases, S3, SFTP, Kafka | `dev/crates/connectors` |
| Schedules, backfill, several machines | `dev/crates/scheduler` |
| API, arriving files, Kafka services | `dev/crates/service` |
| Commands and options | `dev/crates/cli` |
| Pages | `dev/web`, `dev/crates/ui` |
| History of the design, baselines, packages | `dev/crates/versions` |
| Backup, restore, cleaning of old records | `dev/crates/housekeeping` |
| Accounts, sign-in, roles | `dev/crates/accounts`, `dev/crates/ui/src/access.rs` |
| Reading and writing `.pipe.md` | `dev/crates/pipemd` |
| Tests of whole pipelines, LSP, MCP | `dev/crates/devx` |

## What to read first

**Read only the one page that the task needs.**

| Task | Read |
| --- | --- |
| Write or change a pipeline | [docs/ai/flow.md](docs/ai/flow.md), then the nodes you use in [docs/ai/nodes.md](docs/ai/nodes.md) |
| Running totals, compare with the previous row, row numbers, days in a row | [docs/ai/windows.md](docs/ai/windows.md) |
| Share out amounts in order or by proportion: collateral, repayments, costs | [docs/ai/waterfall.md](docs/ai/waterfall.md) |
| Fixed-width files, Excel, JSON, XML, pivot, sequence numbers; take values out of JSON or XML in a column | [docs/ai/nodes-more.md](docs/ai/nodes-more.md) |
| Clean or check files, use a date from the file name or header, formats that change | [docs/ai/formats.md](docs/ai/formats.md) |
| Clean and check a dataset, a table, Excel and so on, written once for several pipelines; compare the row count with the last load | [docs/ai/rules.md](docs/ai/rules.md) |
| Hand data to another pipeline without a path (dataset) | [docs/ai/datasets.md](docs/ai/datasets.md) |
| Several pipelines share the same steps | [docs/ai/subflow.md](docs/ai/subflow.md) |
| S3, SFTP, REST or SOAP; ask once per row; send each row to another system | [docs/ai/nodes-remote.md](docs/ai/nodes-remote.md) |
| Databases | [docs/ai/nodes-db.md](docs/ai/nodes-db.md) |
| Tests, reconciliation | [docs/ai/tests.md](docs/ai/tests.md) |
| Compare the output of an old and a new system | [docs/ai/compare.md](docs/ai/compare.md) |
| Schedules, backfill, resume after a failure | [docs/ai/schedule.md](docs/ai/schedule.md) |
| Several start times, conditions, branches, deadlines, scripts | [docs/ai/schedule-more.md](docs/ai/schedule-more.md) |
| Rules as an API, load files when they arrive, read Kafka messages | [docs/ai/service.md](docs/ai/service.md) |
| A command fails, or the result is wrong | [docs/ai/errors.md](docs/ai/errors.md) |
| Change ClearPipe itself | [docs/ai/engine.md](docs/ai/engine.md) |
| Where a column comes from, what a change touches | Run `clearpipe dictionary`, then search `data_dictionary.md`; see [docs/DICTIONARY.md](docs/DICTIONARY.md) |
| Defaults of a project, settings that differ between `dev` and `prod` | [docs/SETTINGS.md](docs/SETTINGS.md) |
| Make a project, or where projects live | [docs/PROJECTS.md](docs/PROJECTS.md) |
| Daily backup of a server, cleaning of old records, restore | [docs/BACKUP.md](docs/BACKUP.md) |
| Baselines, packages, install and go back in production | [docs/BASELINE.md](docs/BASELINE.md) |
| Sign-in, roles, open it to other machines | [docs/LOGIN.md](docs/LOGIN.md) |
| Commands | [docs/CLI.md](docs/CLI.md) |
| Texts of the pages, error messages, translations | [docs/LANGUAGES.md](docs/LANGUAGES.md) |

## Rules

1. After every change, run `clearpipe validate <file>`. Do not go on until it succeeds.
2. Before you say "done", `validate`, `lint`, `test` and `run` must all succeed, and you must have looked at the output files. Say plainly what you did not run.
3. Use only nodes and settings that appear in the guide. Do not guess, and do not use the syntax of other tools.
4. Amounts are `decimal`, never `double`.
5. Never delete a test, a reconciliation or a check to make a command succeed.
6. Never delete `state/` or `.clearpipe/`. Never write a password into a file.
7. Ask the user first before: writing to production (`--env prod`), changing a database, writing to S3 or SFTP, sending data to another system, `sent arrived`, `sent again`, `schedule enable`, `service on`, `service use`, `service load`, `package install`, `package use`, `clean --yes`, `restore`, `accept`, `release`, `skip`, `test-alert`, and changes with `user`.
8. When a business rule is not clear, ask: for example which of two duplicates counts, or what to do when a rate is missing.

## Small models

Give the model only: this file, `docs/ai/flow.md`, the sections of the nodes it needs, the first five lines of each source file, and one task. Hand errors back word for word, together with `docs/ai/errors.md`.

Assistants with tools can use `clearpipe mcp` (standard input and output). It offers `clearpipe_guide`, `clearpipe_validate`, `clearpipe_lint`, `clearpipe_explain`, `clearpipe_test` and `clearpipe_lineage`. It cannot run a pipeline, look at intermediate data or operate a schedule; use the commands for that.

## The guide itself

After a change to the program or the guide, run `docs/ai/check.sh`. It really runs the examples of the guide.

The guide is inside the program as well: `clearpipe guide` prints [docs/ai/project.md](docs/ai/project.md), which is also the `AGENTS.md` of a new project. When a rule changes here, change it there too.
