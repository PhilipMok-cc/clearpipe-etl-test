# Write a schedule (`.sched.md`)

The schedule determines on which day and in what order the pipeline executes. The file is `schedules/<id>.sched.md`, and the filename must match the `id` inside. All options are in [SCHEDULES.md](../SCHEDULES.md).

Month-end, multiple times a day, conditional execution, one branch per region, deadlines, executing scripts: read this first, then see [schedule-more.md](schedule-more.md).

## Steps

1. First ensure that each pipeline succeeds when running `clearpipe run` individually.
2. Copy the example below to `schedules/<id>.sched.md` and modify it.
3. `clearpipe schedule check <id>`. Success: `OK`.
4. `clearpipe schedule start <id> --date 2026-12-22`. Success: the last line contains `The run is done`.
5. `clearpipe schedule status <id> --date 2026-12-22`. Success: every job is `done`.

Do not execute `clearpipe schedule enable` yourself. It will make the schedule run automatically in the future; this should be decided by the user.

## Full Example

````markdown
# Guide Example (`guide_demo`)

## 1. Schedule settings

~~~~toml schedule
id = "guide_demo"
calendar = "hkg"
start = "22:00"
previous = "independent"
~~~~

## 3. Job definitions

### 3.1 Transaction Cleaning

~~~~toml job
id = "enrich"
pipeline = "demo_txn_enrich.pipe.md"
require = { all = [ { file = "${env.raw_dir}/sample_txn_dirty.csv" } ] }
params = { min_amount = "1.00" }
~~~~

### 3.2 EOD Reconciliation

~~~~toml job
id = "reconcile"
pipeline = "bank_eod_phase1.pipe.md"
after = ["enrich"]
retry = 1
timeout = "30m"
~~~~
````

## Rules

1. Only one `schedule` section. Each job is a `job` section, and each `job` section must have its own `###` title.
2. For `pipeline`, only write the filename, do not write `pipelines/`.
3. Use `after = ["upstream_job_id"]` for order, not the order within the file.
4. `biz_date` is provided automatically and must not be written in the schedule `[params]`.
5. Job `params` can only contain parameters declared in the pipeline.
6. `calendar` refers to the filename within `calendars/`. If not specified, it uses `[defaults]` from `clearpipe.toml`, otherwise it defaults to `daily` (runs every day). `alert`, `retry`, and `timeout` follow the same logic; if the project has defaults, you do not need to repeat them; `clearpipe schedule check` will list the final values. Years not specified in the holiday table cannot be executed. Do not fabricate holiday dates; please have users provide dates announced by the government.
7. `previous = "required"` means waiting for the previous business day to complete. Use this if the pipeline reads yesterday's output file, or if other outputs in the same pipeline use dimension tables via `transform.scd2`; it is also used when reading datasets with `date = "previous"` or `last_month_end_…`, otherwise the month end may not be written yet during a backfill. Using `*` to read outputs from earlier dates in the same schedule for cumulative calculation is also the same: if not specified, several days will execute simultaneously during backfill, and cumulative calculations will miss unwritten days, causing `schedule check` to report an error.
8. Wait for files: `{ file = "…" }`. If no `.done` file with the same name exists, the file is considered complete only after 30 seconds of no changes, so it will wait a while. For files on S3 or SFTP, add the connection name: `{ file = "in/a_${param.biz_date}.csv", connection = "bank" }`. You must write the full filename; `*` cannot be used. It waits for at most 12 hours; change this with `wait_limit = "2h"`. After that the job fails and the people in `alert` are told. **Without this condition nothing waits**: when the file is not there at that time, the job fails at once, tells the people in `alert` and is not tried again by itself, also with `*` in `uri`. When the file has come, go on with `schedule resume`.

## Running the same pipeline multiple times

If one of the job `params` values is written as a list, it will run once for each item:

```toml
id = "load"
pipeline = "load_region.pipe.md"
params = { region = ["HK", "JP", "SG"] }
```

- The pipeline output path must include `${param.region}`, otherwise they will overwrite each other and the schedule will refuse to start.
- The code for each item is `load:HK`, etc. If the downstream writes `after = ["load"]`, it will wait for all to complete.
- Can run simultaneously by default. To run one by one, add `one_by_one = true`.
- Several jobs must be run separately by region; see [schedule-more.md](schedule-more.md).
- A job can only use one list. To run a range of days, use backfill instead of a list.

## Failure Notification

Add `alert = ["ops@example.com", "ops_chat"]` in the `schedule` section. Entries with `@` are emails, others are webhook channels. Recipients must be provided by the user; do not invent them. Email server and webhook configurations are in [SCHEDULES.md](../SCHEDULES.md); passwords and URLs must only be placed in environment variables.

`clearpipe schedule test-alert <id>` will actually send messages; obtain user consent first.

## After Failure

1. `clearpipe schedule status <id> --date <date>` to see which job "failed" and the reason.
2. Fix the reason.
3. `clearpipe schedule resume <id> --date <date>`. Completed jobs will not be redone; only new records for this instance will be printed. With `previous = "required"`, the days that waited for this one go on after it; when one of them fails, the command fails too.

| Goal | Command |
| --- | --- |
| Specify which of the multiple daily runs | The following and preceding commands can add `--at 1000` or `--at <when id>` |
| Redo a completed day | `schedule start <id> --date <date> --redo` |
| Start redoing from a specific job | `schedule resume <id> --date <date> --from-job <job>` |
| Stop a running day | `schedule stop <id> --date <date>`; to stop only one job, add `--job <job>` |
| Backfill a range of days | `schedule backfill <id> --from <date> --to <date>`. Days that wait in the queue or run already are not started twice; the command waits until they are done |

When performing backfill, `transform.scd2` dimension tables can be backfilled in any order and will automatically recalculate up to the latest business day. However, other outputs using the dimension tables will not update automatically: check the dates listed in the records and use backfill with `--redo` to redo them in order. See [nodes-more.md](nodes-more.md) for corrected file rules.

`accept`, `release`, and `skip` will skip checks and require a reason to be written. AI cannot use these automatically; obtain user consent first.
