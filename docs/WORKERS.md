# Running the schedule on multiple machines

One machine acts as Master (UI, schedule, logs), and other machines act as Workers to execute the pipeline for it. One job is completed by a single machine, and data will not be transferred between machines. This page is not visible when there is only one machine.

## Getting Started

1. Place the project folder on a shared disk accessible by all machines. All machines must be able to read and write using the same system user.
2. Specify in `clearpipe.toml` where the Master accepts Workers:

   ```toml
   [scheduler]
   workers = "0.0.0.0:7423"
   state_file = "/var/lib/clearpipe-state/scheduler.db"   # Master's own disk, do not place on shared disk
   ```

3. Run `clearpipe ui` on the Master.
4. Enter the same project folder on each Worker and run `clearpipe worker`.

7423 is just an example; do not use the same port as the production service (default 7422).

No need to configure addresses or keys separately: the Master writes them to `.clearpipe/worker.json`, which only the same user can read. Connections are encrypted, and the Worker only trusts the credentials within this file. The Master generates a new key every time it starts, and the Worker will reconnect automatically.

| `clearpipe worker` options | Purpose |
| --- | --- |
| `--name dmz` | The name of this machine. If not specified, use the hostname; two machines cannot have the same name |
| `--reserved` | Only accept jobs specifically assigned to it |
| `--master 10.0.0.5:7423` | Required only if the Master's hostname cannot be found on this machine |

Database passwords are provided by each machine's own environment variables; the Master does not transmit them. All machines must use the same version of `clearpipe`.

Pressing Ctrl+C once, the Worker will finish its current job before exiting; pressing it again will stop it immediately.

## Which job goes to which node

Automatically determined by default: among the available machines, the one with the most remaining capacity is selected, including the Master itself. The schedule page lists the number of jobs, idle cores, and RAM for each node.

- `max_jobs` is the maximum number of concurrent jobs per machine.
- Machines that already have jobs and have less than 1 GB of free RAM will not accept new jobs.
- Commands and external APIs are executed by the Master machine.
- Jobs using the same SCD2 dimension table or surrogate key lookup table will not run simultaneously.

Machines are only specified upon special request, for example, when a certain system only allows connection from one machine:

```toml
id = "load_core"
pipeline = "load_core.pipe.md"
worker = "dmz"
```

If that machine is not connected, the job will wait for it.

## Online services

API and Kafka services can also be specified to run on a Worker. Add an extra line `workers` under `[service]`, see [running on multiple machines](SERVICES.md#running-on-multiple-machines). The same `clearpipe worker` handles both, but since the service runs in a separate process, batch jobs and services will not slow each other down. If a service has a `reserve` time slot defined, batch jobs will [yield CPU to the service](SERVICES.md#sharing-a-machine-with-batch-jobs).

## Where files are located

| File | Location |
| --- | --- |
| source, final results | Shared disk, S3-compatible storage, or database. When using absolute paths, the path must be identical on every host |
| SCD2 dimension tables, `state` folder (including surrogate key mapping tables) | Can only be placed on shared disk; cannot be placed on S3. If SCD2 `target_uri` is written as `s3://`, it will trigger an error |
| Intermediate files only for the next job to read | Each host's own disk; write paths as `${env.work_dir}/…`, and set `work_dir` in `params/*.toml` |

Within the same batch, pipelines using `${env.work_dir}` will automatically stay on the same host. For other local path formats, the Master will not know they only exist on one host.

## What happens if a machine fails?

| Situation | Result |
| --- | --- |
| Worker disconnected for less than 60 seconds | No impact, resume after reconnecting |
| Disconnected for more than 60 seconds | Worker stops its current job and will not publish |
| Still not back after 90 seconds | Master treats it as lost contact and reruns it on another host after about 1 minute. For jobs that have read its local intermediate files, rerunning starts from the job that wrote those intermediate files |
| Using `insert` to add to a table or executing real-time SQL during loss of contact | Stop and wait for confirmation, same as a single machine |
| Master stopped | Running jobs stop; Master reruns after restarting for 90 seconds |

Worker must wait for Master to record "start publish" before publishing, so an old machine with a restored connection cannot overwrite new results.

## Not implemented

- The service for waiting for files only runs on the Master host.
- It does not reserve space based on how much memory was used last time; jobs with insufficient memory will use disk or retry.
- Kubernetes automatically scales Worker nodes.
- Project folders are only placed in S3, there is no shared disk.
