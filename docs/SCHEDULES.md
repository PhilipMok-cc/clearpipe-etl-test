# Schedules

The schedule determines which pipeline executes on which day and in what order.

## Only one entry point: Master

`clearpipe ui` (also can be written as `clearpipe master`) is the Master. The same program and the same address includes pipeline design, schedule page, API, and scheduler; switch between the top "Pipeline | Schedule | Service" tabs. Closing the browser does not affect the schedule, only closing this program will stop the schedule.

For the same project, you can open another Master on the same host (using another `--port`) as a backup. After the first one stops, the second will automatically take over within one second, and interrupted jobs will be handled according to "failure and retry" rules. It cannot protect against the entire host failing. If the `state_file` of two Masters are the same, they will attempt to run the schedule repeatedly, so the latter will refuse to start; if the original one suddenly disappears (e.g., the host fails), you can start the new one after waiting at most 20 seconds.

In the future, when using multiple hosts or Kubernetes, the entry point remains only the Master. Workers and Kubernetes Jobs only execute tasks and report, they do not have a page.

## Deployment: A single executable

Run `cargo build --release -p cli` in `dev/`; the resulting `dev/target/release/clearpipe` includes the engine, two pages, the scheduler, and SQLite, so no web server, database, or Node needs to be installed separately. Place it and the project folder on the target host to execute:

```
clearpipe master --project /srv/clearpipe-project
```

The project folder contains `clearpipe.toml`, `pipelines/`, `params/`, `schedules/`, `services/`, `calendars/`, `formats/`, `scripts/`, and `.clearpipe/` (execution state). When updating the program, only replace the executable; the project folder remains unchanged. On macOS, you cannot directly overwrite the old executable, otherwise the new program will be terminated by the system immediately (exit code 137); first copy it to another filename, then use `mv` to replace it. The executable must be compiled separately for the target system (macOS or Linux, Intel or ARM).

## Files

- `schedules/<id>.sched.md`: One file per schedule, the filename must match the `id` inside.
- `calendars/<id>.toml`: Holiday table. Each schedule selects which one to use. Years not written will stop and prompt.
- `.clearpipe/scheduler.db`: Execution state and logs, do not commit to Git. Back it up with `clearpipe backup`, which works while the program runs; see [BACKUP.md](BACKUP.md). Do not just copy this file.

## Schedule configuration (`~~~~toml schedule`)

| Setting | Description | Default |
| --- | --- | --- |
| `id` | ID | Required |
| `calendar` | Holiday table | Project `[defaults]`, otherwise `daily` |
| `start`, `days`, `holiday` | When to start, see "When to start" | `start` is required, `"manual"` when there is no fixed time; every business day |
| `deadline` | Deadline, see "Deadline" | None |
| `previous` | `"required"` waits for the previous one to complete (multiple runs per day wait for the previous run of that day); `"independent"` each day is independent, multiple days run simultaneously during backfill. If a job reads output files from earlier dates in the same schedule (e.g., calculating monthly accumulation), you must use `"required"`, otherwise it cannot start. This is not visible in the database tables, so you must pay attention | `independent` |
| `run_on` | Currently only `"local"` is allowed | `local` |
| `timezone` | e.g., `"Asia/Tokyo"` | Project timezone |
| `first_date` | Starting from which date | No limit |
| `alert` | Who to notify on failure, see "Failure Notification"; `[]` notifies no one | Project `[defaults]` |
| `retry`, `timeout` | For jobs that haven't specified these, see "Job Settings" | Project `[defaults]` |
| `when_off` | When the other schedule the job is waiting for is on holiday: `"ask"` stops and waits for confirmation; `"latest"` uses the result from its most recent business day | `ask` |
| `[params]` | Parameters, see below | None |

How to write project defaults and defaults for each environment, see [SETTINGS.md](SETTINGS.md). `schedule check` will list the final value of each setting and its source.

## When to start

There is only one type of start time, written directly in the schedule configuration:

```toml
start = ["10:00", "14:00"]   # Write "22:00" directly; for intervals write "09:00-17:00/30m"
days = "20"                  # If not written, it runs every business day
holiday = "after"            # If this day is a holiday, move to "after"; "before" moves to before (default), "skip" does not run
```

The `days` syntax allows writing several values separated by commas:

| Syntax | Meaning |
| --- | --- |
| `"20"` | 20th of every month; if the month does not have this day, use the last day |
| `"mon, fri"` | Every Monday and Friday |
| `"month_end"`, `"month_start"` | Month end, month start |
| `"month_end - 3"` | 3 **business days** before the last business day of the month |
| `"month_end - 3d"` | 3 **calendar days** before the end of the month, then move according to `holiday` |

If there are different start times with different parameters, write a `~~~~toml when` section for each; do not write `start` inside the schedule configuration. For example, a trial run on the 3rd business day before month end, and a formal run on the 1st business day before:

```toml
~~~~toml when
id = "pre"
days = "month_end - 3"
start = "22:00"
params = { report = "pre" }
~~~~

~~~~toml when
id = "monthly"
days = "month_end - 1"
start = "22:00"
params = { report = "monthly" }
~~~~
```

The job is written only once and shared by both start times. Each section can have its own `deadline`.

- `biz_date` is the actual starting day after movement. The layout and `clearpipe schedule check` will list subsequent start dates; if moved due to a holiday, the original date will be specified.
- Each run on the same day is an independent batch, each with its own status, logs, resume, and rerun. Use the `--at` command to specify which run: `--at 1000`, `--at monthly`; if both are present, use `--at intraday_1000`.
- Multiple runs on the same day run one after another and will not write to the same file simultaneously. A previous failure does not affect the next run unless `previous = "required"`.
- If multiple runs on the same day write to the same file, the later one will overwrite the previous one, and a warning will be issued during check. To keep them separately, add `${param.run_time}` to the path (the pipeline must declare this parameter).
- Start times added later only count from that point forward and will not backfill previous days; use backfill if needed.
- If another schedule being waited for has a run with the same name (same time or `when`), it will only wait for that one; otherwise, it waits for all runs of that day.

### No fixed time: only started by hand or by another system

```toml
start = "manual"
```

Such a schedule never starts by itself. Press "Start" on the page, or let a person or another system run:

```bash
clearpipe schedule start demo_fix --date 2026-12-22
```

- **Whoever starts it says the business date** (`--date`; on the page, the chosen day). It is never worked out from the time of day. The days to choose from are those of any schedule, by the calendar and `days`; not holidays, and not days to come.
- A day that nobody started is not a missed run: the calendar does not mark it and nobody gets a message.
- A backfill is possible and takes the days in their order. Days that wait in the queue or run already are not started twice, and the backfill only succeeds when they are done.
- `previous = "required"` only waits for an earlier day **that was started and is not done**, not for days that nobody started.
- It cannot have a `deadline`, and automatic start cannot be switched on (`schedule enable`).
- For fixed times and another kind of run by hand in one schedule, write two `when` blocks, one of them with `start = "manual"`, and start that one with `--at <id>`.
- Another schedule that waits for it with `require` waits for the run of the same business date. If nobody starts it, it waits until `wait_limit`.
- If the other schedule also has fixed times, only those are waited for, and a run by hand too once somebody has started it.

## Whether this branch runs

`run_if` is written in the first task of the branch. If it is not met, it and all its downstream tasks will be skipped until the merge point:

```toml
run_if = "when = 'monthly'"                 # Only runs for the 'monthly' start time
run_if = "param.region <> 'JP'"             # Only skips the JP branch in parallel branches
run_if = "load.rows > 0 AND param.full = 'Y'"
run_if = "check.status = 'failed'"          # Remediation branch that runs only if check fails
```

- The syntax is SQL for the pipeline. You can use `when`, `param.name`, `schedule.biz_date` (and other `schedule.` variables), as well as the `status` (`done`, `failed`, `skipped`) and `rows` (written row count) of upstream tasks within `after`. Writing the name incorrectly will cause an error during check.
- **Merge tasks**: The task will run if at least one upstream is successful and no upstream has failed. It is only skipped if all upstreams are skipped.
- If an intermediate task is optional but the subsequent task must run, list the task before it in the subsequent task's `after`: `after = ["load", "extra_check"]`.
- When an upstream fails, only tasks with specified `status` conditions will continue. After the remediation branch finishes, the batch is still considered failed because the original issue remains unresolved.
- When resuming, branches after a failed task will be re-evaluated for running; other determined branches remain unchanged. Backfill uses the same set of conditions.

## Start when the first is done

```toml
after = { any = ["load_a", "load_b"] }
```

- As soon as one of them has succeeded, this job starts, and it starts only once. The others go on, and nothing waits for them.
- A failed or skipped job does not count as done. If all are skipped, this job is skipped too; if none succeeds, it does not start.
- If another one fails later, the job that has started is not affected, but the run still counts as failed. Resuming only does the failed one again.
- Running again from one of them (`--from-job load_a`) does not run this job again; name it if you want that.
- If an upstream job runs once for each item of a list, the first item that is done is enough.
- `run_if` cannot use `status` and `rows` of these jobs, because they may still be running. It does not go with `one_by_one`.
- What this job reads must come from a job that is certainly done. If it reads a dataset whose writer may not be done, the check reports it.

## Deadline

```toml
deadline = "06:30"   # If earlier than start time, it will be the next morning; "2h" can also be used, meaning 2 hours after start.
```

- Except for jobs with `late_ok = true`, all must be completed before this time.
- **Pre-warning**: If the estimated duration based on the last 15 runs indicates a delay, notify the `alert` list once.
- **Still not finished at deadline**: Notify again and start jobs with `backup = true`, such as using yesterday's report as a placeholder. The original job will not be stopped or rerun; backup jobs will run even if the batch failed earlier or is still in the queue.
- If on time, the backup job will be skipped. A backup job can only wait for other backup jobs and cannot write to the same location as normal jobs, as both might write simultaneously.
- Backfill and batches that start after the deadline have no deadline. Suspended batches will only trigger notifications.

## External Commands

```toml
command = ["unload.sh", "${param.biz_date}", "${param.region}"]
secret = ["DB_PASSWORD"]
timeout = "30m"
```

- The first item is a file in the project `scripts/` folder, which must have execution permissions and a `#!` on the first line. It cannot point outside the directory.
- Each subsequent item is a parameter passed directly to the file without using a shell, so symbols in parameters will not be treated as commands.
- Commands are executed within the project folder. Parameters will also be passed as environment variables such as `PARAM_BIZ_DATE` and `PARAM_REGION`, with the date being `20261222`; additionally, `CLEARPIPE_ENV`, `CLEARPIPE_SCHEDULE`, and `CLEARPIPE_JOB` are provided. Other environment variables, except for `PATH`, `HOME`, language, and timezone, will not be passed; if needed, write the name in `secret`.
- Exit code 0 is completion, 75 is "try again later" and will trigger an automatic retry. Other codes are failures and will stop for manual handling; automatic retry only occurs if `repeatable = true` is set.
- Output is written to `.clearpipe/logs/`, and `secret` values will be masked as `****` (values with fewer than 4 characters are too short to mask). Failure messages will include the last few lines.
- Stop or timeout will first request the command and its child processes to terminate, then force termination after 10 seconds. Half-finished tasks will not be automatically rolled back.
- If the main program stops midway, the progress of the command cannot be certain; it will stop and wait for confirmation unless `repeatable = true` is set.

## Job Configuration (`~~~~toml job`)

| Setting | Description | Default |
| --- | --- | --- |
| `id` | ID | Required |
| `pipeline`, `compare`, `call` or `command` | pipeline file, the id of a comparison of an old and a new system (see [ai/compare.md](ai/compare.md)), external API like `"POST https://…"`, or external command like `["send.sh", "HK"]` | Choose one of four |
| `after` | Upstream jobs: `["a", "b"]` starts when all are done, `{ any = ["a", "b"] }` when the first of them is done, see "Start when the first is done" | None |
| `run_if` | Condition; if not met, skip this branch. See "Whether this branch runs" | Run as usual |
| `require` | `{ all = [ … ] }` all must be met, `{ any = [ … ] }` any one | None |
| `params` | Parameters used only in this job; if values are written as a list, it runs once for each item. See "Run once for each item" | None |
| `one_by_one` | Run list items one by one; if one fails, do not start the next | `false`, can run concurrently |
| `retry` | Maximum automatic retries for machine or network issues | schedule, project, otherwise 3 |
| `timeout` | Maximum running time or maximum wait time for the counterpart, e.g., `"2h"` | schedule, project, otherwise no limit for pipeline, 12 hours for API |
| `wait_limit` | Maximum wait time for conditions | 12 hours |
| `secret` | Name of password or key; value is placed in environment variables | None |
| `repeatable` | It is fine to execute API or command repeatedly; can automatically retry | `false` |
| `late_ok` | Do not count towards deadline | `false` |
| `worker` | Specify which host to execute on, only applicable to pipeline, see [WORKERS.md](WORKERS.md) | Automatic selection |
| `memory_mb`, `cores` | How much RAM (MB) this job may use; in Kubernetes, the RAM and cores of its Worker. Only for pipelines; `cores` matters only in Kubernetes, see [WORKERS.md](WORKERS.md#workers-that-kubernetes-opens-and-closes) | chosen automatically |
| `backup` | Backup job, runs only if not finished after deadline | `false` |

`require` means "start only when met", `run_if` means "do not run if not met"; both can be used together.

There are four types of conditions, `file` has two ways to write:

- `{ file = "${env.raw_dir}/a_${param.biz_date}.csv" }`: If a file with the same name plus `.done` exists, it is considered complete; otherwise, if the file has no changes for 30 seconds, it is considered complete. If the upstream transmission pauses, please use `.done`. Write the whole name of the file; `*` cannot be used. A job without a condition does not wait for files: when one is not there, the job fails at once and is not tried again by itself.
- `{ file = "in/a_${param.biz_date}.csv", connection = "bank" }`: Files are sent to S3 or SFTP. `connection` is the name in `connections.toml`, and `file` is the path there, see below.
- `{ schedule = "fx" }`: Another schedule has finished for that day. If it is off that day, follow `when_off`: defaults to stop, notify `alert` list, and wait for someone to press "Do not wait, proceed".
- `{ time = "22:30" }`: If earlier than the start time, treated as the next morning.
- `{ notify = "Core System" }`: External system notification, see below. Notifications are recorded by date; if multiple waits are required within a day, add `${param.run_time}` to the name.

Waiting for S3 or SFTP files:

- Checks every 30 seconds, checks files of the same connection together, does not affect other schedules. If unable to connect, the page and `schedule status` display the reason, and attempts occur at increasing intervals for up to 10 minutes to prevent the account from being locked due to multiple failed logins.
- SFTP: If a file with the same name plus `.done` exists, it is considered complete; otherwise, it is considered complete only when size and time have not changed between two queries, so it waits at least an extra 30 seconds.
- S3: Files are visible only after upload is complete, so once seen, they are considered complete; does not look for `.done`.
- Write the full filename; `*` or folders are not allowed. REST API calls cannot wait.
- Queried by Master, so the Master host must also have this connection password (environment variable).
- This condition only waits. The pipeline uses the same `connection` to read it, see [NODES.md](NODES.md).

## Parameters

Order from high to low: current assignment, job `params`, `when` `params`, schedule `[params]`, and pipeline defaults. `biz_date` is provided automatically and does not need to be written; for multiple runs per day, `run_time` is provided, e.g., `1030`.

Values can be fixed numbers, or `${schedule.biz_date}`, `${schedule.prev_biz_date}`, `${schedule.month_end}`, `${schedule.run_time}`, calculated based on this schedule's holiday calendar. Within the pipeline, `${sys.prev_biz_date}` is also calculated according to the holiday calendar, and `${sys.today_biz_date}` will be the current running date.

A parameter that the pipeline declares as `date` can also be `previous`, `last_month_end_business` or `last_month_end_calendar`, with `- 1` or `- 1d` after it; see [DATASETS.md](DATASETS.md#a-date-of-its-own-for-each-source). When it is the `default` of the pipeline, the schedule need not repeat it. `${schedule.month_end}` is the calendar month end of the same month, not of the month before.

## Per-item execution and parallel branches

No need to learn a separate loop; simply write the parameter values as a list. To have multiple regions each run a full series of jobs, write the list in the schedule's `[params]` once:

```toml
[params]
region = ["HK", "JP", "SG"]
```

```text
Extract HK → Load HK → Report HK ┐
Extract JP → Load JP → Report JP ┼→ Aggregation
Extract SG → Load SG → Report SG ┘
```

- **Jobs using this parameter**: Each item has one branch, and branches run in parallel without waiting for each other: `load:HK` only waits for `extract:HK`. If one branch fails, other branches will finish as usual.
- **Jobs not using this parameter**: Run only once; for example, aggregation will wait for all its upstream branches to complete. "Using" means the pipeline declares this parameter, or it is used in an external API URL, an external command parameter, or written in `require` or `run_if`.
- If the pipeline has this parameter but you only want to run it once, assign a value to that job, e.g., `params = { region = "ALL" }`.
- If only one specific job needs to run separately, you can also write the list in that job's `params`.

The rules for both methods are the same:

- Each item is an independent job, with codes like `load:HK`, `load:JP`, and `load:SG`, each with its own retry, stop, and resume. Resuming will only redo failed branches and subsequent aggregations; for example, rerunning starting from `load:HK` will only affect HK and aggregations.
- Upstream and downstream will only map item by item if the lists are identical. If the lists are different, or if there is a job in between that only runs once, you must wait for all items to complete.
- The number of simultaneous runs is limited by `max_jobs`. To run a specific job one by one, add `one_by_one = true` to that job.
- The output path of the pipeline must include `${param.region}`, otherwise items will overwrite each other, and the schedule will refuse to start.
- If `region=JP` is specified this time, only the JP branch will run, and backfill follows the same rule.
- A job can only use one list, which contains fixed values. To run for a period of days, please use backfill.

## Stop and Progress

Running jobs will display the current node number and the number of processed rows.

- **Pause**: No new jobs will start, but currently executing ones will finish. You can also choose to stop currently executing jobs immediately.
- **Stop this job**: Only stops one job, others continue running.
- Any unpublish results when stopping will all be discarded, but output files and tables remain unchanged. For those that have already started publishing, they will be allowed to finish. MySQL real-time effective SQL cannot be rolled back.
- If waiting for an external API response, it will only stop waiting and mark "manual confirmation required," because the other party may still be processing.
- After stopping, click "resume"; completed items will not be redone. Manual stops will not send notifications.

## Each node's time {#node-times}

After the pipeline finishes, click that job in the UI to list how long each node took, how many rows were output, and how many bad rows there were, sorted by slowest first. "Normal" is the median of up to the last 15 runs of the same job; if the current run is more than 5 seconds longer and more than twice as slow, it will be displayed in red.

- Reading, writing, and calculating often happen simultaneously. In this case, the file node will write "simultaneous with X", and the time will be counted in X. Therefore, slow calculations may also be due to slow disks.
- The time for loading into a database or transferring to S3 or SFTP is counted in that `sink`.
- `clearpipe schedule status` only lists the slowest node. `clearpipe run` only lists nodes if calculation takes more than 1 second, up to 10 nodes.
- All numbers are also in `nodes` within `state/<environment>/runs/<pipeline>/<run_id>.json`.

## Failure Notification

```toml
alert = ["ops@example.com", "ops_chat"]
```

- Items with `@` are email addresses. The sending server is written in `[mail]` in `clearpipe.toml`, and the password is placed in the `MAIL_PASSWORD` environment variable.
- Others are channel names, such as webhooks for Teams, Slack, Mattermost, or Google Chat. The URL is the password, so it is placed in an environment variable with the same name (e.g., `ops_chat` becomes `OPS_CHAT`) and not written to files.
- Notifications are sent only when automatic retries are no longer active. The first failure is sent immediately; subsequent failures in the same batch are merged into one message every 10 minutes or when the batch stops.
- If reconciliation is set to warn only (`on_fail = "warn"`) when non-compliant, the job will still finish and publish as usual, but an immediate notification will be sent, and the UI and `schedule status` will clearly state which item is non-compliant.
- Failed sends will retry up to 6 times and write to the log, without affecting the schedule. Missing configuration will not prevent the schedule from starting, but the UI and `schedule check` will provide a prompt.
- After configuration, use "Send test message" in the UI or `clearpipe schedule test-alert <schedule>` to try once.
- Messages will include the reason for failure; content may contain data values, so the list should only include people authorized to view this personal data.

## External API

- Content is JSON: `request_id`, `schedule`, `job`, `biz_date`, `params`. The ID is also placed in `Idempotency-Key` and remains unchanged during retries.
- `secret = "crm"` will read the `CRM` environment variable and send it using `Authorization: Bearer`. Its value will not appear in files or logs.
- `wait = "no"`: The task is complete once the counterpart returns 2xx.
- `wait = "callback"`: After completion, the counterpart `POST`s to `callback_url` with content `{"request_id": "…", "status": "done"}` or `"failed"`, and an optional `message`.
- `wait = "poll"`: Every 30 seconds, query `poll` or the `status_url` returned by the counterpart; the response also uses `status`.
- `repeatable = true`: The counterpart recognizes duplicate IDs. If not specified, the process will stop and wait for verification if it is uncertain whether the counterpart received the request, instead of automatically resending.

External system notifies that data is ready: `POST /api/schedule/notify`, content `{"name": "Core System", "date": "2026-12-22"}`. Machines with an account must use the key `CLEARPIPE_NOTIFY_KEY`, see [LOGIN.md](LOGIN.md#open-to-other-hosts).

## Backfill encountering dimension tables with cumulative history

`transform.scd2` can perform backfill in any order and can rerun any day using corrected data:

- Dimension tables will automatically recalculate from that day to the latest day, without needing to rerun day by day.
- **Other outputs using this dimension table will not update automatically**. The execution log will list the affected dates; to update, perform backfill for those dates and select "rerun completed tasks".
- The corrected file is treated as the full data for that day. If only a few rows are corrected, set `rerun_input = "corrections"` in the node configuration; if too many original keys are missing and not configured, it will stop and report an error instead of automatically retrying.
- Inputs for previously executed days of this feature are not saved; they cannot be rerun and will stop with an explanation of which day is missing.

## Power failure or interruption mid-process

Each pipeline runs in its own process. If it exhausts memory or stops unexpectedly, only this job is affected; the main program and other jobs continue as usual; insufficient memory will trigger one automatic retry.

When the main program stops, running pipelines will also stop. The main program will resume on its own after restarting. Unpublished jobs will retry directly; for files, `truncate`, `replace`, `merge`, and `update`, the redo results are identical, so they will also retry automatically. The following cases will not automatically retry; they will stop and be marked as "manual confirmation required," waiting for a person to check before choosing to resume or "verified, treated as completed":

- `sink.db` uses `insert`, or the pipeline has its own SQL (`pre_sql`, `post_sql`, `exec.db`), and it is interrupted during commit;
- The pipeline has immediately effective SQL that cannot be rolled back (e.g., MySQL `TRUNCATE`), and it is interrupted or encounters an error midway;
- Data has already been published, and an error occurs afterward, such as failing to write an audit file;
- An external API call or external command is halfway through without `repeatable = true` being set.

Unpublished pipeline outputs are placed in the `_runs/` folder within the target directory. They will be automatically deleted upon interruption, including when the main program is forcibly terminated; for cases like power outages where deletion cannot be completed, they will be deleted when this job retries or resumes, or when a pipeline writing to the same folder is executed on the same host next time. If it happens to stop during publishing, any old files in `_runs/` from before publishing will remain until the job succeeds, then they will be deleted.

## Commands

```
clearpipe schedule list
clearpipe schedule check                                   # Also lists subsequent start dates
clearpipe schedule start    demo_eod --date 2026-12-22 [--at 1000] [-p region=JP] [--redo]
clearpipe schedule backfill demo_eod --from 2026-12-01 --to 2026-12-22 [--at monthly]
clearpipe schedule resume   demo_eod --date 2026-12-22 [--from-job reconcile]
clearpipe schedule accept   demo_eod --date 2026-12-22 --job enrich --reason "…"
clearpipe schedule skip     demo_eod --date 2026-12-22 --reason "…"
clearpipe schedule release  demo_eod --date 2026-12-22 --job enrich --reason "…"
clearpipe schedule notify   core_system --date 2026-12-22
clearpipe schedule stop     demo_eod --date 2026-12-22 [--job load] [--let-finish]
clearpipe schedule test-alert demo_eod
clearpipe schedule status   demo_eod [--date 2026-12-22]   # If no date is provided, view the most recent execution
clearpipe schedule enable   demo_eod
```

When there are multiple runs per day, commands using `--date` can add `--at` to specify which run.

When the main program is running, commands will be handed over to it; otherwise, the command will execute to completion on its own.

## `clearpipe.toml`

```toml
[scheduler]
max_jobs = 4           # Maximum number of jobs running simultaneously per host
# workers = "0.0.0.0:7423"   # Specify how many hosts to execute with; Master accepts Worker addresses, see WORKERS.md
# master_runs_pipelines = false   # the Master only hands out work, and Workers run all pipelines
# job_memory_mb = 4096 # Fixed memory limit for each job; if not specified, use the current free memory of this host, shared by concurrent jobs
public_url = "http://127.0.0.1:7421"   # Address used for external system replies and notification messages

[mail]                 # Required only if email notification is needed
server = "smtp.example.com:587"        # 465 uses TLS; others with user must be encrypted
from = "ClearPipe <clearpipe@example.com>"
user = "clearpipe"     # Do not write if no login is required; password is placed in environment variable MAIL_PASSWORD
```
