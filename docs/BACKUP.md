# Backup, cleaning and restore (for a server)

You need this only when ClearPipe runs on a server for a long time. **It is off by default**, and the pages have no settings for it. To try ClearPipe on your own computer, skip this page.

## Turn it on

Add this to `clearpipe.toml` of the project:

```toml
[housekeeping]
enabled = true
backup_dir = "/backup/clearpipe"   # on another disk, or a shared folder of another machine
```

No restart is needed. The Master makes the first backup within seconds, and then one every day. **Always put `backup_dir` on another disk**: on the disk of the project, both are lost when that disk breaks.

Everything else has a default:

| Setting | Default | Meaning |
| --- | --- | --- |
| `time` | `"07:00"` | When it is done each day, in the timezone of the project. Best after the last schedule has ended |
| `backup_dir` | `backups/<project>/` in home | Where backups go; a whole path |
| `copies` | `7` | How many automatic backups to keep. Those you make by hand are not counted and never deleted |
| `rejects` | `"30d"` | How long bad rows are kept. They hold the original text, which can be personal data |
| `logs` | `"180d"` | Logs of scripts and of the program |
| `run_details` | `"400d"` | The step-by-step messages of finished runs. Their dates and results are always kept |
| `scd2_inputs` | `"400d"` | The daily inputs of SCD2 dimensions, which usually take the most space |

Write `"forever"` to never delete one kind. For `prod` only, or for what is different there, use `[housekeeping.prod]`:

```toml
[housekeeping.prod]
enabled = true
backup_dir = "/backup/clearpipe"
copies = 30
```

On a machine that gets its design from packages, write this in the dev project and install it with the package.

## Cleaning: look first, then agree

**Turning it on does not delete old records at once.** See first what would be deleted:

```bash
clearpipe clean
```

It lists how many files of each kind there are, their size and the oldest date, and deletes nothing. If the days do not suit you, change the settings and look again. When you agree:

```bash
clearpipe clean --yes
```

This deletes them now, and from then on it is done every day. Before that, automatic cleaning deletes no file at all. If nothing is too old at the first automatic look, there is nothing to agree to. After you turn it off and on again, you have to agree again.

**Take care with `scd2_inputs`.** When the input of a day is gone, that day and earlier ones cannot be run again, backfilled or worked out from a corrected file. `clearpipe clean` says for each dimension which day is then the first that can be run again. Keep them for longer than the latest correction you may still receive.

Never deleted: key maps, the dimensions themselves, the record of what was sent, accounts, the history of the design, output files, source files, and files that ClearPipe does not know. How long datasets are kept is set in `[dataset]`, see [DATASETS.md](DATASETS.md).

## Backup

Automatic backups need no command. To make one now, such as before you move or update:

```bash
clearpipe backup
```

You can name the place: `clearpipe backup /backup/before-move.zip`. With several machines, run it on the one of the Master. Schedules can go on running meanwhile.

| In it | Not in it |
| --- | --- |
| Pipelines, schedules, settings, history and packages | Source and output files |
| Key maps, SCD2 dimensions and their newest three inputs | Older SCD2 inputs and ordinary datasets (`--all` takes them) |
| What was sent, the record of schedules and services | What is in databases |
| Accounts | Passwords, HTTPS certificate and key, logs, bad rows |

- **A backup is not encrypted.** It holds business data and the hashed passwords of accounts. Let only the right people read that folder.
- A finished backup is read once more and every file is checked; only then is the oldest one deleted. When backups fail, the old ones stay.
- It does not begin when there is not enough room.
- When the last backup was on another disk and that disk is not mounted now, the backup stops and says so; it does not write to the disk of the project. Before the first backup there is nothing to compare with, so make sure yourself that the disk is mounted.
- When the Master stops in the middle of a backup, it is made as soon as the Master runs again.
- When a run uses a dimension, the backup waits for it, up to an hour. While a dimension is copied, runs that use it wait.

### How you notice a failure

The people in `[defaults] alert` are told, as when a schedule fails; see [SCHEDULES.md](SCHEDULES.md). At most once a day, and once more when it works again. After a failure it is tried every hour. **Without `alert`, it is only written in the log.**

The last lines of `clearpipe clean` also show the last backup and the latest problem. When the Master does not run, there is no backup and no message.

## Restore

Try it now and then with one of your backups.

**1. Make sure that the old copy does not run any more.** When both run, everything is done twice.

**2. Restore into a folder that is empty or not there yet:**

```bash
clearpipe restore /backup/clearpipe/finance-prod-20261231-0700.zip --to /data/finance
```

- It refuses a folder that has something in it; nothing is overwritten or mixed. Rename the old folder first, and delete it yourself when all is well.
- Dimensions and other files that were outside the project go back to the same path, which must be empty too.
- From a damaged backup, or one of a newer ClearPipe, nothing is written.
- If this machine has accounts already, they stay and those of the backup are not used.

**3. Put back what is not in a backup:** type the passwords on the page of each connection (the command names them), and restore the environment variables, the HTTPS certificate, and the source files for the days to run again.

**4. Run the days since the backup.** After a restore, every schedule and service is **off**. The command lists the runs that were not finished, and the dates that each schedule has to catch up. Do these before any new day:

```bash
clearpipe schedule backfill daily_load --from 20261229 --to 20261231
```

In the order of their dates and with the same source files, surrogate keys get the same numbers as before. When a new day runs first, they can differ from those in your databases.

Look at these three kinds of work first, because the other side already has the data of those days:

| Work | What happens when it runs again |
| --- | --- |
| `insert` into a database | The rows are added again. Delete those of these days first |
| Rows sent to another system | They are sent again, with the same number for each row. Ask first whether the other side notices repeats |
| Services that wait for files | They do not know the files that came after the backup. Move those that are loaded out of the folder first |

**5. Turn them on one by one:** `clearpipe schedule enable …`, `clearpipe service on …`. A schedule goes on with its next start and never runs earlier days by itself.

## What was tried

Automatic tests on a Mac: after a restore and a backfill, the output, surrogate keys and dimension are the same row by row as in a copy that was never lost; backups made all through a backfill, of which some were restored and finished, with the same output; a damaged backup, a disk that is not connected, a backup that was cut off, and a restore onto existing data.

Tried on Linux: backups to NFS and SMB shares, with only the backup folder there and with the whole project there (on SMB with `state_file` on the own disk of the Master), and the connection cut in the middle; a backup disk that is full; the Master in a container that is stopped and started again, and a second Master that waits; a dimension of 10 million rows (a backup of 840 MB took 2 seconds on a fast disk and 41 MB of memory).

Tried with the Windows program in Wine, which is not a real Windows: backups to another drive and to a `\\server\share` path, files that are open or locked in another program, and a restore from Linux to Windows and back, with the same output afterwards.

**Not tried:** a real Windows, a real NAS or file server, and a restore on another real machine.
