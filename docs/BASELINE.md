# Baseline and packages

Designed in the dev project, and install the package in the prod project. No need to connect to git in between. prod can also be modified by default; set [deploy only](#deploy-only) to lock it.

| Name | Meaning |
| --- | --- |
| Version | Automatically recorded every time you save, see [HISTORY.md](HISTORY.md) |
| Baseline | You give a name to the design of the entire project at a specific moment, e.g., `v1.2`. It will not change afterwards |
| Package | A file made from a baseline, with the extension `.clearpipe` |

The page is under "History and packages" below "Build" on the left, then select "Baselines and packages". Each step below can be done via the page or command.

## Create in dev

| Goal | Command |
| --- | --- |
| Check only, do not create | `clearpipe baseline check` |
| Create baseline | `clearpipe baseline make v1.2 --note "Add exchange rate check"` |
| View all | `clearpipe baseline list` |
| Create package | `clearpipe baseline package v1.2 -o folder or file` |

- Before creation, it will check all pipelines, formats, parameters, schedules, and services, and execute all tests. If any item fails, it will not be created and will list the reasons.
- The check uses a current copy, so even if someone modifies files during the check, it will not be included in the baseline.
- Files containing passwords without a recorded version cannot be created.
- The pipeline cannot run in other environments (e.g., `params/` does not have `[prod]`); it will be listed as a warning in the dev check list but will not block execution.

## Install in prod

First create a project and set the environment name to `prod` for this host, see [SETTINGS.md](SETTINGS.md).

| Goal | Command |
| --- | --- |
| View package contents and check for corruption | `clearpipe package show dev-v1.2.clearpipe` |
| View what will change | `clearpipe package install dev-v1.2.clearpipe --check` |
| Install | `clearpipe package install dev-v1.2.clearpipe` |
| List installed packages | `clearpipe package list` |
| Roll back to previous baseline | `clearpipe package use v1.1` |

- The page will first list the changed files, schedules that need to be enabled, and unset environment variables; installation starts only after clicking OK.
- The command does not have a confirmation step, so add `--check` if you want to preview first. If it would overwrite changes made here, the command will stop and list them; add `--replace` to confirm the overwrite.
- Before installation, it will perform another check using the prod environment; if it fails, it will not install. Tests will not be re-executed because the baseline has already been tested.
- Executions that have already started or are in the queue will finish using the old design; subsequent executions will use the new design. If a failure occurs, using `resume` will use the currently installed design.
- New schedules and services will not be automatically enabled. Old ones will maintain their original status.
- API and Kafka services that are running do not take the new design by themselves, except in `dev`. After the installation, press "Use the new version" on the page of the service, or run `clearpipe service use <service>`; see [SERVICES.md](SERVICES.md).
- If the new design does not include a certain service but it is still enabled, you must disable it before installation.

### Modify after installation

Unlocked projects can still be modified after installation, for example for emergency fixes.

- Changes take effect starting from the next execution.
- The bottom left of the page and "Baselines and packages" will show "v1.2, changes thereafter" and list the files. `clearpipe package list` will also list them.
- Before the next installation or rollback, it will list which changes will be overwritten and record them in history first, so they can be retrieved later.
- Remember to make the same changes in dev, otherwise the next installation package will not have them. You can also create a baseline directly here.

### Deploy only

If you want a specific host to only allow installation and not modification via the page, write this in the home `config.toml`:

```toml
deploy_only = true
```

For environments without a home deployment, use the environment variable `CLEARPIPE_DEPLOY_ONLY=true`, which takes precedence over `config.toml`. After changing it, you must restart `clearpipe ui`.

- This is unrelated to the environment name: a name like `prod` will not be automatically locked.
- Once locked, you cannot modify the design, restore old versions, or create a baseline via the page; only installation and rollback are allowed.
- Locking only controls the page and `baseline make`; it cannot prevent files from being modified by other programs. The schedule only uses copies within `.clearpipe/releases/`, so it remains unaffected; services and manual executions read the project files, so they will be affected. The page will list different files, and re-installation will correct them.

## What is in an installation package

Included: all design files, names, remarks, file fingerprints, and required environment variable names.

Not included: passwords, data, execution results, and changes made after a baseline.

Fingerprints can detect if files are corrupted or modified, but they are not digital signatures: a malicious actor can create an entirely new installation package. Please transmit via trusted channels and compare fingerprints on both sides.
