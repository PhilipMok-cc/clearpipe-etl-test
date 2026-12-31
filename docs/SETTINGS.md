# Setting: Where to write it

There is only one principle: **If it is explicitly written (configuration), use what is written; if not, use the convention.** If it is written in multiple places, use the one closest to it.

| Layer | File | Responsibility |
| --- | --- | --- |
| Environment | `env` in home's `config.toml` | Only specifies the name of this host's environment, e.g., `dev`, `prod` |
| Project | `clearpipe.toml`, `connections.toml`, `params/*.toml` | Defaults for the entire project, as well as defaults for each environment |
| Schedule, Service | `schedules/*.sched.md`, `services/*.svc.md` | When to execute, who to notify, what parameters to use; individual tasks can specify further |
| Pipeline | `pipelines/*.pipe.md` | Declares required parameters and how data is processed; individual node or column can specify further |

The pipeline declares the parameters it needs, and the schedule is responsible for specifying them (this is configuration). If no one specifies them, use the `default` written in the pipeline.

## Environment Names

```toml
# home's config.toml
env = "prod"
```

- The name is written on this host, not in the project, so the same project files can be moved from `dev` to `prod` as is. For deployments without a home (e.g., container), use the environment variable `CLEARPIPE_ENV`, which takes precedence over `config.toml`.
- **If no one specifies it, it is `dev`; it will not automatically use `prod`.** When `clearpipe ui` starts, it displays which environment is being used, and it is also shown in the top right corner of the page.
- If the project lacks the parameters or connections for this environment, `schedule check` will error, the schedule will not start, and it will not switch to another environment.
- Environment names are used for schedules and services. Manually entered commands (`run`, `validate`, `query`, etc.) still default to `dev`; to use the production environment, you must specify `--env prod`.
- To ensure a certain host can only install installation packages and cannot be modified on the page, write `deploy_only = true`, see [BASELINE.md](BASELINE.md#deploy-only). The environment name `prod` will not be automatically locked.
- When using multiple hosts, use the Master environment as the standard; Worker does not need separate configuration.

## Project defaults: `[defaults]`

```toml
# clearpipe.toml
[defaults]
timezone = "Asia/Hong_Kong"
calendar = "hkg"
alert = ["team@example.com"]
retry = 2

[defaults.prod]                  # Differs only in prod
alert = ["ops@example.com", "ops_chat"]
timeout = "3h"
```

| Setting | Default if not written | Can be written in sublayers | Can be separated by environment |
| --- | --- | --- | --- |
| `calendar` | `daily`, i.e., `calendars/daily.toml` | schedule | No |
| `timezone` | `Asia/Hong_Kong` | schedule | No |
| `alert` | Do not notify anyone | schedule, service | Yes |
| `retry` | 3 times | schedule, then to job | Yes |
| `timeout` | pipeline unlimited, external API 12 hours | schedule, then to job | Yes |
| `nullable` | `false` | column | No |
| `unmapped` | `drop` | node | No |
| `pii_propagation` | `true` | No, pipeline should not turn off personal data marking itself | No |

- Settings that cannot be separated by environment are those that change calculation results. This ensures that results tested in `dev` will yield the same results in `prod`.
- `alert = []` explicitly states "do not notify anyone", which is different from not writing it at all.
- The meaning of `calendar` and `timeout` in a service is different; do not reuse the values here: a service must have `calendar` written to automatically provide `biz_date`; its `timeout` is the time limit for a single call.
- Writing the wrong name will result in an error.

The shortest schedule only requires these, all others are inherited:

```toml
id = "eod"
start = "22:00"
```

`clearpipe schedule check <schedule>` will list the last value of each setting and where it comes from:

```
Environment: prod
Calendar: hkg (project [defaults])
Tells when it fails: ops@example.com, ops_chat (project [defaults.prod])
Tries again: 2 times (project [defaults])
Time limit: 3h (project [defaults.prod])
```

## Connections, passwords, and paths for each environment

The same project contains settings for every environment, segmented by environment name, which the program accesses by name. Common parts are written only once and use `extends` to inherit from another environment:

```toml
# connections.toml
[dev.dwh]
type = "postgres"
host = "localhost"
database = "dwh"
user = "etl"

[prod]
extends = "dev"

[prod.dwh]                       # Only write differences, the rest inherit from dev
host = "dwh.example.com"
password_env = "PROD_DWH_PASSWORD"
```

The syntax for `params/*.toml` is the same, see [NODES.md](NODES.md).

**Passwords are not written in any configuration file and are not committed to Git.** The project only specifies which environment variable the password is in (`password_env`; if not specified, it defaults to `<connection_name>_PASSWORD`). Each host only needs its own environment password.

`extends` also inherits the host address, so `prod` must write all different addresses. If you do not want the risk of connecting to the wrong place, do not use `extends` and write all settings for every environment; connections that are not written will result in an error and will not automatically use another environment's settings.

## Host configuration

Port and memory limits are in the home `config.toml`, see [PROJECTS.md](PROJECTS.md). Projects cannot increase these. The number of jobs running simultaneously (`max_jobs`) and service addresses are defined once for the entire project in `clearpipe.toml`; schedules and pipelines cannot be modified.

## Upgrading from old versions

- `clearpipe.toml`'s `[scheduler] env` is still valid and does not need to be changed. An error will occur if a different name is specified for this host; please delete that line in `clearpipe.toml`.
- `partition`, `commit_protocol`, and `decimal_rounding` in `[defaults]` have never been effective and can be deleted. Using the original code values (`auto`, `two_phase_staging`, `HALF_UP`) will not cause an error; using other values will cause an error because they are not actually implemented.
- `calendar` in `[defaults]` used to be ineffective, but now it will be used for schedules where `calendar` is not specified.
- Settings written in the schedule remain valid as before and do not need to be changed.
