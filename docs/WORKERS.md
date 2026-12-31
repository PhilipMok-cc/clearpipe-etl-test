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

   An ordinary user cannot make a folder in `/var/lib`, so make it once on the Master. Replace `etl` with the user that runs ClearPipe:

   ```bash
   sudo install -d -o etl -m 700 /var/lib/clearpipe-state
   ```

3. Run `clearpipe ui` on the Master. The firewall has to let the Workers reach port 7423.
4. Enter the same project folder on each Worker and run `clearpipe worker`.

7423 is just an example; do not use the same port as the production service (default 7422).

No need to configure addresses or keys separately: the Master writes them to `.clearpipe/worker.json`, which only the same user can read. Connections are encrypted, and the Worker only trusts the credentials within this file. The Master generates a new key every time it starts, and the Worker will reconnect automatically.

| `clearpipe worker` options | Purpose |
| --- | --- |
| `--name dmz` | The name of this machine. If not specified, use the hostname; two machines cannot have the same name |
| `--reserved` | Only accept jobs specifically assigned to it |
| `--master 10.0.0.5:7423` | Required only if the Master's hostname cannot be found on this machine, for example without DNS, or in Kubernetes (give the name of the Service) |

Each machine has its own database passwords: a Worker takes them from environment variables, and those typed on the pages of the Master are only for the Master, which does not transmit them. All machines must use the same version of `clearpipe`.

Pressing Ctrl+C once, the Worker will finish its current job before exiting; pressing it again will stop it immediately. When the system asks it to stop (`SIGTERM`, for example when Kubernetes deletes a Pod) it also finishes first, but the system usually waits only for a while. Kubernetes waits 30 seconds unless you set more.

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

The Master's machine runs pipelines too by default. To have it only schedule, hand out work and show the pages, add `master_runs_pipelines = false` to `[scheduler]`. It still runs commands and calls external APIs, because they use little CPU and RAM and often need the passwords and the network of the Master. Comparisons of an old and a new system (`compare`) run there too and use up to `job_memory_mb` of RAM, so leave room for them.

## Workers that Kubernetes opens and closes

Normally there is no Worker. When a pipeline waits, the Master opens a Worker Pod with the CPU and RAM that this job needs, and closes it after some idle minutes. The Master itself runs no pipelines.

1. Run the Master as an ordinary Deployment, only one of it (`strategy: Recreate`), with an account that may open Pods.
2. Describe the Worker in a Kubernetes `PodTemplate`: its image, disks and passwords. Leave out the name, CPU and RAM; the Master adds them.
3. Write the name of the PodTemplate in `clearpipe.toml`:

   ```toml
   [scheduler]
   workers = "0.0.0.0:7423"
   state_file = "/var/lib/clearpipe-state/scheduler.db"

   [kubernetes]
   worker = "clearpipe-worker"   # name of the PodTemplate; the only line that is required
   # max_workers = 10            # how many at the same time
   # idle_minutes = 5            # close a Worker after this time without work
   # max_query_workers = 2       # how many more, only for the queries of the pages
   # max_memory_mb = 16384       # the most RAM for a Worker whose size is chosen automatically
   # max_cores = 4               # the same for CPU
   ```

Outside Kubernetes the same project runs as usual and `[kubernetes]` has no effect.

The PodTemplate and the permissions of the Master (use your own disk, image and namespace):

```yaml
apiVersion: v1
kind: PodTemplate
metadata: { name: clearpipe-worker }
template:
  spec:
    terminationGracePeriodSeconds: 3600    # time to finish its job when a node is drained
    automountServiceAccountToken: false
    containers:
      - name: worker
        image: registry.example.com/clearpipe:0.2.0
        workingDir: /project
        command: [clearpipe, worker, --master, "clearpipe-master:7423"]   # the name of the Service
        volumeMounts: [{ name: project, mountPath: /project }, { name: tmp, mountPath: /tmp }]
    volumes:
      - { name: project, persistentVolumeClaim: { claimName: clearpipe-project } }   # has to be ReadWriteMany
      - { name: tmp, emptyDir: {} }        # used when the RAM is too small
---
apiVersion: v1
kind: ServiceAccount
metadata: { name: clearpipe-master }       # in the Deployment of the Master: serviceAccountName: clearpipe-master
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: { name: clearpipe-workers }
rules:
  - { apiGroups: [""], resources: [pods], verbs: [list, create, delete] }
  - { apiGroups: [""], resources: [podtemplates], verbs: [get] }
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: { name: clearpipe-workers }
roleRef: { apiGroup: rbac.authorization.k8s.io, kind: Role, name: clearpipe-workers }
subjects: [{ kind: ServiceAccount, name: clearpipe-master }]
```

**An account that may open Pods can use the Secrets and disks of that namespace.** So give ClearPipe a namespace of its own.

### How large a Worker is

A Worker does one job at a time.

| Case | RAM |
| --- | --- |
| It ran before | The most that it used in the last 5 runs, plus a quarter. More in proportion when the source files are larger this time |
| The RAM was too small and it used the disk | At least one size larger, and more when much went to disk |
| The first time | A guess from the size of the source files. Steps that keep all rows (sort, sum, remove duplicates, pivot, SCD2) get about 3.5 times the files plus 1 GB; for others only the reference tables count. Compressed files count 6 times, Parquet 4 times |
| The first time, with a database or remote files as the source | 4 GB, because the size is not known |
| You say it | With `memory_mb = 8192` and `cores = 4` on the job in the schedule nothing is chosen automatically, and the limits above do not apply |

The sizes are 1, 2, 3, 4, 6, 8, 12, 16 GB and so on, so that the next job is likely to fit the same Worker. The first time a job gets 1 to 4 cores by the size of its files, later by what it used on average.

When the RAM is too small a job uses the disk as always, which is only slower, and gets a larger Worker the next time. Only when Kubernetes ends the Pod because its RAM ran out does the job run once more with twice as much. A running Pod is never enlarged. The details of a job on the schedule page show the most RAM that it used.

### Queries of the pages

When somebody presses "All data" or runs a query on the Datasets page, the Master opens a Worker with 2 GB and 2 cores that does queries only, one at a time, no jobs. These are counted apart from the Workers for jobs, `max_query_workers` at most, and are closed after `idle_minutes` without work. The first query waits until the Pod has started. When no node has room for the Pod of a job, those for queries are closed first.

### Also good to know

- A job with `worker = "dmz"` opens no Pod; it waits for that machine.
- Pipelines that use `${env.work_dir}` stay on the same Worker, one after another. It is not closed before the files are read.
- When a Pod cannot start, for example because no node has enough RAM or the image is not found, the job waits and the schedule page shows the reason that Kubernetes gives.
- Keep `max_memory_mb` below the RAM that one node can give. Otherwise, when a job needs a larger Worker after its RAM ran out, no node has room for it.
- These Workers do not run online services.
- When you delete the PodTemplate, the Workers made from it are deleted too, also in the middle of a job.

## Which machine runs the queries of the pages

The Master hands the SQL of "All data" and of the Datasets page to a Worker with room. There is nothing to set.

- A machine runs two queries at a time at most, each with 1 GB of RAM and a lower priority than jobs. They only use the RAM that jobs leave free. Without room they wait in line, and the page says at which place or for what.
- With `master_runs_pipelines = false` the Master runs no queries at all; when no Worker is connected, they wait.
- The rows are kept in `.clearpipe/looks/` of the project, so on the shared disk: 10 GB at most for one window and about 40 GB for all. They are deleted when you close the window, and what is left over is deleted when the Master starts again.
- When a Worker is gone in the middle of a query, another one begins again after about 15 seconds, once, and the page says so. A result that is complete is on the shared disk and stays.
- The Master still decides by the account who may see what, personal data included. The Worker covers personal data before it writes the rows.
- The Master sends no database passwords. For a step that reads a database, the Worker needs its own environment variables with the passwords, as it does for pipelines. Outside `dev` it also needs the same `CLEARPIPE_PII_KEY` as the Master; without it a query with personal data stops and says so.
- Run the Master and the Workers as the same system user (uid): only that user can open the folder with the rows.

## Online services

API and Kafka services can also be specified to run on a Worker. Add an extra line `workers` under `[service]`, see [running on multiple machines](SERVICES.md#running-on-multiple-machines). The same `clearpipe worker` handles both, but since the service runs in a separate process, batch jobs and services will not slow each other down. If a service has a `reserve` time slot defined, batch jobs will [yield CPU to the service](SERVICES.md#sharing-a-machine-with-batch-jobs).

## Where files are located

| File | Location |
| --- | --- |
| source, final results | Shared disk, S3-compatible storage, or database. When using absolute paths, the path must be identical on every host |
| Datasets | The folder of `[dataset]` and of every `[dataset.prefix]` must be on a shared disk that all machines see under the same path |
| SCD2 dimension tables, `state` folder (including surrogate key mapping tables) | Can only be placed on shared disk; cannot be placed on S3. If SCD2 `target_uri` is written as `s3://`, it will trigger an error |
| Intermediate files only for the next job to read | Each host's own disk; write paths as `${env.work_dir}/…`, and set `work_dir` in `params/*.toml` |

Within the same batch, pipelines using `${env.work_dir}` will automatically stay on the same host. For other local path formats, the Master will not know they only exist on one host.

## What happens if a machine fails?

| Situation | Result |
| --- | --- |
| Worker disconnected for less than 60 seconds | No impact, resume after reconnecting |
| Disconnected for more than 60 seconds | Worker stops its current job and will not publish, also when the shared disk is gone at the same time |
| Still not back after 90 seconds | Master treats it as lost contact and reruns it on another host after about 1 minute. For jobs that have read its local intermediate files, rerunning starts from the job that wrote those intermediate files |
| Using `insert` to add to a table or executing real-time SQL during loss of contact | Stop and wait for confirmation, same as a single machine |
| Master stopped | Running jobs stop; Master reruns after restarting for 90 seconds |

Worker must wait for Master to record "start publish" before publishing, so an old machine with a restored connection cannot overwrite new results.

When a machine suddenly goes off, its job starts again on another one after about two and a half minutes.

## What was tried

Several small virtual machines on one Mac (Apple `container`): a Master and two Workers, with the project on a network disk (SMB).

- Three machines gave the same results as one, byte for byte, including the order of the rows.
- When a Worker was switched off or cut off from the network during a run, another machine did its job again, with the same result. When the source file was replaced meanwhile, the old machine did not touch the new result after it came back.
- In Kubernetes (two nodes on the same Mac) the Master opened and closed the Workers itself. Deleting the Pod of a Worker, letting it run out of RAM, and killing the Master and starting it again all gave the same result.

**Not tried:** real separate machines, NFS, and a real Kubernetes service. It was a Linux ARM build, not the x64 download. The virtual machines share one computer, so this says nothing about the speed of several machines.

## Not implemented

- The service for waiting for files only runs on the Master host.
- On ordinary machines, no room is kept for a job based on the memory that it used last time; a job with too little memory uses the disk or is tried again.
- More RAM for a Pod while it runs.
- Project folders are only placed in S3, there is no shared disk.
