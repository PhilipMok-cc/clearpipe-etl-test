# schedule: types of start times, conditions, parallel branches, deadlines, commands

Read [schedule.md](schedule.md) first. You do not need to read this if it is a fixed daily schedule. All options are in [SCHEDULES.md](../SCHEDULES.md).

## Full Example

Trial run on the 3rd business day before month-end, official run on the 1st business day before month-end. The job is written only once, shared by both start times. `load` has one branch for each region, `score` only runs during the official run.

````markdown
# Guide Example: Month-end (`guide_month_end`)

## 1. Schedule settings

~~~~toml schedule
id = "guide_month_end"
calendar = "hkg"
deadline = "2h"
previous = "independent"

[params]
region = ["HK", "JP"]
~~~~

### 1.1 Trial run

~~~~toml when
id = "pre"
days = "month_end - 3"
start = "22:00"
params = { report = "pre" }
~~~~

### 1.2 Official run

~~~~toml when
id = "monthly"
days = "month_end - 1"
start = "22:00"
params = { report = "monthly" }
~~~~

## 3. Job definitions

### 3.1 Loading files for each region

~~~~toml job
id = "load"
pipeline = "guide_region.pipe.md"
~~~~

### 3.2 Scoring, only during the official run

~~~~toml job
id = "score"
pipeline = "credit_scorecard.pipe.md"
after = ["load"]
run_if = "when = 'monthly'"
~~~~

### 3.3 Notification, required for both runs

~~~~toml job
id = "notice"
command = ["demo_notice.sh", "${param.report}"]
after = ["load", "score"]
~~~~
````

Use `--at` during execution to specify which run. `clearpipe schedule check <id>` will list upcoming start dates; use it first to verify if the dates are correct. For manual execution, use a past date that matches that specific start time:

```
clearpipe schedule start  guide_month_end --date 2026-11-27 --at monthly
clearpipe schedule status guide_month_end --date 2026-11-27 --at monthly
```

## When to start

If there is only one start time, write `start`, `days`, and `holiday` in the `schedule` section. If there are multiple types with different parameters, write a `when` section for each type; in this case, the `schedule` section **must not** contain `start` and `days`.

| Requirement | Syntax |
| --- | --- |
| Every business day | Do not write `days` |
| 20th of every month | `days = "20"` |
| Every Monday and Friday | `days = "mon, fri"` |
| Last **business day** of the month | `days = "month_end"` |
| 3rd last **business day** of the month | `days = "month_end - 3"` |
| 3 **calendar days** before month end | `days = "month_end - 3d"` |
| If holiday | `holiday = "before"` (default, shift forward), `"after"`, `"skip"`. If the user does not specify, must ask |
| Twice a day | `start = ["10:00", "14:00"]` |
| Every half hour | `start = "09:00-17:00/30m"` |

When running multiple times a day, the pipeline output path must add `${param.run_time}` (the pipeline must declare `run_time`), otherwise the subsequent run will overwrite the previous one. Use the command `--at 1000` to specify the 10:00 run.

No fixed time, only started by hand or by another system: `start = "manual"`. Run `clearpipe schedule start <id> --date 2026-12-22`; the business date always comes from `--date`. It cannot have a `deadline`, and `schedule enable` is not needed.

## Condition: `run_if`

If not met, skip this task and only follow its downstream until the convergence point.

| Condition | Syntax |
| --- | --- |
| Only at a specific start time | `run_if = "when = 'monthly'"` |
| By parameter | `run_if = "param.region <> 'JP'"` |
| Run only if upstream has data | `run_if = "load.rows > 0"` |
| Run only if upstream failed (remediation) | `run_if = "check.status = 'failed'"` |

- Upstream `status` is `done`, `failed`, or `skipped`. Used upstream must be written in `after`.
- To ensure subsequent tasks run regardless of whether they were skipped, write both the skipped task and its predecessor in `after`, such as the `notice` above. If you only write `after = ["score"]`, it will also be skipped if `score` is skipped.
- To start when the first of several upstream jobs is done: `after = { any = ["a", "b"] }`. It starts once; failed and skipped do not count as done. It cannot use `rows` and `status` of these jobs, and must not read what they write, because the other one may still be running. `after = ["a", "b"]` waits for all.
- `require` means "start only when condition is met", while `run_if` means "do not run if condition is not met". Do not confuse them.

## Parallel Branches

If the parameter value is written as a list, each item becomes one branch. Lists can be written in two places:

- `[params]` in the `schedule` section, as in the example above, is written only once. Tasks using this parameter will branch; those not using it will run only once.
- The `params` of a specific task; only that task will branch. If several tasks have the same list, they will also correspond item by item.

Rules:

- `load:HK` only waits for `extract:HK`. Downstream tasks that do not use it will wait for all branches.
- The pipeline output path must contain `${param.region}`, otherwise the schedule will refuse to start.
- If a pipeline declares this parameter but you only want to run it once: write `params = { region = "ALL" }` in that task.

## Deadline

`deadline = "06:30"` (if before the start time, it refers to the next morning) or `"2h"` (two hours after start). Write it in the `schedule` section to apply to all start times; if only one start time has a deadline, write it only in that `when` section. If not completed by the deadline, an `alert` will be sent to the list. For non-urgent tasks, add `late_ok = true`. For backup tasks that run only after the deadline, add `backup = true`.

## Execute script

`command = ["filename", "parameter"]`. Files are placed in `scripts/`, must have the first line `#!` and execution permissions (`chmod +x`).

- Parameters do not go through the shell, so you cannot use `|`, `>` or `*`. If needed, write them inside the script.
- Scripts can also read environment variables such as `PARAM_BIZ_DATE`. The date is `20261222`; for other formats, write `"${param.biz_date:yyyy-MM-dd}"` in `command`. For other environment variables, write the name in `secret = ["DB_PASSWORD"]`, and the value is set by the user.
- Exit code 0 is success, 75 is automatic retry later, others are failure.
- `repeatable = true` means **automatic retry after failure**, at intervals of 1, 2, and 4 minutes, regardless of the reason for failure. Retrying is useless when there is a data issue and will only cause delays. Only write this for scripts that might fail temporarily due to network issues and can be re-executed without issues. If unsure, ask the user.
- Use `pipeline = "x.pipe.md"` for the execution pipeline; do not use a script to call `clearpipe run`: the schedule will not be able to distinguish between data issues and machine issues.

## Specify machine: `worker`

Only applies to pipelines. Machines are selected automatically by default; only write `worker = "dmz"` if the user requires a specific task to run on a certain machine, where the name is the name used when running `clearpipe worker --name dmz` on that machine. The `[scheduler]` in `clearpipe.toml` must have `workers`, otherwise `schedule check` will error. To write intermediate files for the next task to read to `${env.work_dir}/…`, the relevant pipelines will stay on the same machine. See [WORKERS.md](../WORKERS.md).

The program decides how much RAM a job gets. Write `memory_mb = 8192` on a pipeline job only when the user asks for it; `cores = 4` matters only in Kubernetes.
