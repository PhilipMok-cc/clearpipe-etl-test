# Design History

Every time you save on the page, ClearPipe automatically records a version without needing a separate button or understanding git. If you make a mistake or delete something by accident, you can view the previous state and restore it.

## Using on the page

Open "History" under "Build" on the left, or select "History" from the "..." of a single pipeline to view only that one.

| Goal | How to do |
| --- | --- |
| View pipeline at a certain time | Click the time on the left; the pipeline diagram at that time is displayed on the right. Green is added, yellow is modified, red is deleted |
| See what a node has changed | Click a node on the diagram to show changes line by line below |
| Compare with current | Click "With how it is now" |
| Restore a pipeline or an entire project | Click "Put back". It will first list which files will change; click confirm to write |
| Cancel the recent restore | Click "Undo". A restore itself is a version, so it can be restored from the list later |
| Find deleted items | Click "What was deleted" |

When an account is logged in, each version shows who made the change, see [LOGIN.md](LOGIN.md).

To rename a design at a specific moment and hand it over to production, see [BASELINE.md](BASELINE.md).

## What is recorded

| Tracked | Not tracked |
| --- | --- |
| `clearpipe.toml`, `connections.toml` | `data/`, `datasets/` and all results |
| `pipelines/`, `formats/`, `schedules/`, `services/` | `state/`, `.clearpipe/`, execution logs |
| `params/`, `calendars/` | Files containing passwords or keys |
| Text files under 1 MB within `scripts/` | Other files |

- If a file contains passwords or keys, the entire file will not be tracked. The page will indicate which file and line. Once switched to environment variables, it will begin tracking. These files remain unchanged when restoring a project.
- If files are modified by other programs, they will be tracked a few seconds after the page is open, or upon opening the page next time. If modified multiple times while the page is closed, only the final state will be tracked.
- Only moving a node's position will be merged into one version within 30 minutes.

## Where it is located

Each project has its own git repo: `.clearpipe/history.git`. Git does not need to be installed on this host.

- Completely separate from your own git. ClearPipe does not read or write to your `.git`, nor does it add commits, branches, or tags. The same applies if the project is placed within another large repo.
- Versions are not automatically deleted. The history of the demo project is about 0.2 MB; only changed files are added during each save.
- The history is in `.clearpipe/history.git`. `clearpipe backup` takes it along, see [BACKUP.md](BACKUP.md).
- If git is installed, you can view it directly:

```bash
git --git-dir=.clearpipe/history.git log --stat
```
