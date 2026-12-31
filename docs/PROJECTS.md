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
- To stop, click **Quit ClearPipe** at the bottom left of the page. Schedules and services will stop together. Only those started this way have this button; if an account exists, only Admin can see it.

| System | How to distinguish double-click |
| --- | --- |
| Mac's `ClearPipe ETL.app` | Launched via Finder, no terminal. If startup fails, a window will display the reason |
| Mac's single executable | Finder will open a terminal and execute using the full path from the home directory. **Entering the full path in your own home directory without parameters will also be treated as a double-click** |
| Windows | The program has its own window; closing the window also stops it. Not tested on Windows |

In other cases, running without parameters will still only print the help description. The `BROWSER` environment variable can specify which program to use to open the URL.

`dev/packaging/mac.sh` packages the compiled program into `ClearPipe ETL.app`, then zips it and calculates the SHA-256.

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
- Passwords cannot be written here; provide them using environment variables.

## Project

| Goal | Command |
| --- | --- |
| Create project | `clearpipe project new finance` |
| Place in another location, or register an existing project | `clearpipe project new finance --path /shared/finance` |
| List projects | `clearpipe project list` |
| Open the page for a specific project | `clearpipe ui --project finance` |
| Run a command in a specific project | `clearpipe --project finance run pipelines/x.pipe.md` |

- Folders with existing content will only be registered in `config.toml` and will not be modified.
- A new project is an independent git repo (requires git on this machine to create). `.gitignore` excludes `data/`, `datasets/`, `state/`, and `.clearpipe/`. `state/` contains surrogate key mapping tables and must be backed up.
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
