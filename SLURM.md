# Running s3up under Slurm

This document covers running `s3up` on a Slurm cluster, mostly through `s3up-slurm`, which divides a directory among many jobs and keeps track of them. For a first look, read [section 7 of the guide](GUIDE.md#7-archive-a-large-directory-with-slurm). For `s3up` itself, see [GUIDE.md](GUIDE.md) and [REFERENCE.md](REFERENCE.md), or run `s3up -h`.

The examples use Stanford's Sherlock cluster and Elm object storage. `s3up-slurm` works on other clusters and services once they are described in a [site file](#site-configuration).

- [Choosing a tool](#choosing-a-tool)
- [Setting up](#setting-up)
- [Archiving a directory with s3up-slurm](#archiving-a-directory-with-s3up-slurm): prepare, submit, follow, retry, patch, close
- [Archiving again, sending only what changed](#archiving-again-sending-only-what-changed)
- [Restoring](#restoring)
- [Planning a large run](#planning-a-large-run): time, partitions, service limits, buffer space
- [Writing your own jobs](#writing-your-own-jobs)

## Choosing a tool

Sherlock provides `elm_archive` as its supported directory archival service. It packages a directory with `dtar` and transfers the result through Globus, with unattended operation, retries, status reports and reattachment. Use it for routine archives that it suits.

Use `s3up` when you need one of these:

- **Little staging space.** `elm_archive` writes its tar files to `$SCRATCH` first, so a 40 TB dataset needs about 40 TB there; its documentation recommends batches of 10 to 25 TB. `s3up` needs about 10 GiB for each task, whatever the size of the dataset.
- **Single files back.** `elm_archive` retrieves the whole tar file that holds a file. `s3up` retrieves only the file's own bytes.
- **Checks later on.** `s3up` records a SHA-256 checksum for every file and can check the archive against them at any time. The `elm_archive` manifest, the output of `tar -tvf`, has names and sizes but no checksums.
- **Other input than a directory.** `s3up` takes a list of files, however it was made, objects in another bucket, or the output of a command.
- **Several nodes at once.** `s3up-slurm` spreads one archive over an array of tasks.

Both share your account's request limits: see [Service limits](#service-limits).

## Setting up

`s3up` is a single binary with no runtime dependencies. Build it and `s3up-slurm` from the same version, in a place every compute node can see:

```
$ module load system go
$ go build -o $GROUP_HOME/bin/s3up .
$ go build -o $GROUP_HOME/bin/s3up-slurm ./cmd/s3up-slurm
$ export PATH=$GROUP_HOME/bin:$PATH
```

Describe Elm in `~/.aws/config`:

```
[profile elm]
region = us-east-1
endpoint_url = https://campus.elm.stanford.edu:9000
```

and put your keys in `~/.aws/credentials`, with mode `0600`:

```
[elm]
aws_access_key_id = ...
aws_secret_access_key = ...
```

Then give `-profile elm`, or set `AWS_PROFILE`. Keep the keys in this file rather than in `AWS_*` variables or a batch script: scripts can be visible through `scontrol show job`, and a job's environment can be read while it runs. Replacing a key then needs no change to any job.

`s3up` ignores a nested `s3 =` block in the profile, including `multipart_chunksize` and `signature_version`. Those settings are for the AWS CLI.

**Elm requires parts of 5 GiB**, which is `s3up`'s default `-part-size`, and allows about 2,000 objects per TiB. Small files uploaded one by one can exceed that, so pack them. At the default `-volume-size` of 50 GiB, a pack makes about 20 objects per TiB.

**Do not run `s3up` on a login node.** It can use every core it is allowed.

## Archiving a directory with s3up-slurm

```
$ s3up-slurm prep -profile elm -partition normal \
      /oak/stanford/groups/mygroup/project mygroup/project/2026-12-17/
$ s3up-slurm review <label>
$ s3up-slurm submit -then-verify <label>
$ s3up-slurm status <label>
```

`prep` plans the run and submits nothing. It checks that the profile works and that the destination holds no objects, looks through the source directory, and divides the files into shards, one for each task. Each shard becomes a pack run of its own under the destination, such as `project/2026-12-17/shard-001/`.

It prints a label for the session, made of the source directory's name, or `-label`, and the time in UTC, such as `project.20261217-181502Z`. The other commands take that label. `s3up-slurm <command> -h` lists a command's options.

`review` checks the job files as they are now, including any changes you made to them, against the plan, the partition's limits and the `s3up` the jobs will run.

`submit` reviews the session again, checks that the destination is still empty, and submits the jobs. With `-then-verify`, each shard is read back and checked as soon as it is stored. Arguments after `--` go to `sbatch`, such as `-- --account=mygroup`.

A session can be submitted only once. After that, see [Retrying failed shards](#retrying-failed-shards) and [Patching files that were skipped](#patching-files-that-were-skipped).

### Preparation options

| Option | Default |
| --- | --- |
| `-partition` | Required. Without it, `prep` lists the partitions |
| `-profile` | `$AWS_PROFILE` |
| `-label` | The source directory's name |
| `-shard-size` | `100GiB` of files per pack task |
| `-shard-files` | No limit on files, directories and links per pack task; see [Time limits](#time-limits) |
| `-time`, `-verify-time` | Derived from the largest shard; see [Time limits](#time-limits) |
| `-throttle`, `-verify-throttle` | As many tasks at once as fit the service's limit of 24 requests, up to 12 |
| `-concurrent-objects`, `-concurrent-parts` | `1` and `1`, for pack tasks |
| `-verify-concurrent-objects` | `1`, for verify tasks |
| `-cpus-per-task`, `-mem` | `2` and `8G` per pack task |
| `-checksum` | `SHA256` |
| `-s3up` | `s3up`, found through the job's `PATH`; an absolute path is safer |
| `-session-root` | `$SCRATCH/.s3up` |
| `-skip-read-check` | Off: every file is checked |
| `-site` | `$S3UP_SLURM_SITE`, or the built-in Sherlock and Elm settings |
| `-files` | None: the source directory is walked |

`-time` and `-verify-time` take a duration, such as `2h15m`, or a Slurm time, such as `02:15:00` or `1-00:00:00`. A bare number is minutes, as in Slurm.

If the session might outlast your `$SCRATCH` purge interval, give `-session-root` a more lasting place. A retry needs what is in it.

### Which files are included

Regular files, directories and symbolic links are packed. Links are kept as links and never followed. Sockets, devices and FIFOs are left out: `prep` and `review` count them on the `Excluded:` line, and `excluded.nul` in the session directory lists them.

`prep` resolves symbolic links in the source path, so each file is stored under its real absolute path, whatever path you gave. To restore it, use that path. File names holding tabs, newlines or bytes that are not UTF-8 are packed like any other, and counted on the `Names:` line.

**Files you cannot read** are counted, and listed in `unreadable.nul`. They stay in the plan, so fixing their permissions before the job runs is enough to include them. `review` and `submit` check the listed files again and drop those you have fixed. The check costs one metadata request for each file and does not recall files released to tape; `-skip-read-check` leaves it out. Files that become unreadable later are recorded as skipped when they are packed.

**Directories you cannot list** need more care. What they hold is not in the plan, and nothing in the archive says so. `prep` and `review` name them.

### Packing a list of files

`-files` takes a NUL-separated list of paths in place of the source directory, such as `find -print0` writes, or `-` for standard input:

```
$ s3up-slurm prep -profile elm -partition normal \
      -files changed-2026-12-22.nul mygroup/project/2026-12-22/
```

The list is taken as given:

- Relative paths are made absolute, and symbolic links in them are not resolved.
- A listed directory is packed as itself, without its contents.
- A path that is missing, or is a socket, device or FIFO, stays in the plan and is recorded as skipped.
- A path listed twice is kept once.

The label is the list's file name without its extension; from standard input, `-label` is required.

To pack only what changed since an earlier archive, prefer `s3up -since`: see [below](#archiving-again-sending-only-what-changed). It records deletions, and one command then restores the whole directory. Use a list when the changes are too many for one task.

### Following progress

```
$ s3up-slurm list
$ s3up-slurm status <label>
```

`list` shows every session and the stage it has reached:

| Stage | What to do |
| --- | --- |
| `prepped` | `review`, then `submit` |
| `pack queued`, `packing (3 of 12 done)`, `verify queued`, `verifying` | Wait |
| `pack failed`, `pack cancelled` | [Retry](#retrying-failed-shards) |
| `packed, not verified`, `verify cancelled` | [Verify](#verifying) |
| `verify failed` | Look in the verify logs for the reason |
| `verified`, `verified (patched)` | [Close](#closing-a-session) |
| Either with a count, such as `verified, 3 skipped` | [Patch](#patching-files-that-were-skipped) |
| A stage ending in `unknown` | Look at `status` |

A count such as `verified, 3 skipped` means the archive is good but three files are not in it. After `patch`, the newest round's stage follows the session's, such as `verified, 3 skipped; patch 1 queued`. `s3up-slurm list -h` explains every stage.

`status` shows each shard's pack and verify tasks: their state and time, or why Slurm is holding them and when it expects to start them. A verify task that did not run because its pack task failed reads `CANCELLED (pack task failed)`. A task that left no trace, such as one cancelled before it started, reads `never started`.

The logs are in the session directory, under `logs/`. For each pack task, `.out` holds messages and `.json` a report of what was uploaded, for use with `jq`.

`s3up-slurm` sends no email. Slurm can: `-- --mail-type=END,FAIL`.

### Verifying

`submit -then-verify` is the easiest way. To verify later, or again:

```
$ s3up-slurm verify <label>
$ s3up-slurm verify <label> -- --time=12:00:00
```

If the pack jobs are still queued, each verify task waits for its own shard. Each task's log has a line for every file, `ok` or `FAIL`, and then a summary. The task fails if any file did.

**Verifying an archive that Elm has moved to tape recalls all of it.** Do that only if you mean to, and allow more time, as in the second command.

### Retrying failed shards

```
$ s3up-slurm submit -retry -then-verify <label>
```

This submits again only the shards whose tasks failed, timed out or were cancelled. Each keeps the volumes it had stored and carries on from there. Within a day, that includes the volume it was partway through; after that, Elm has removed the unfinished part, and the volume is sent again.

It refuses while any of the session's jobs is queued or running. A shard that finished but skipped some files needs a patch, not a retry.

A task that Slurm requeues by itself, as after preemption, fails if its shard already holds something. Retry it.

### Patching files that were skipped

A pack task that cannot read some of its files stores the rest, records what it skipped, and succeeds. Fix the files, and send only those:

```
$ s3up-slurm patch <label>
$ s3up-slurm review <label>
$ s3up-slurm submit -then-verify <label>
```

`patch` selects the files that were skipped as unreadable, or because they changed while being packed, and that can be read now. The rest, such as files that have since been deleted, it reports and lists in `patch-N/left-out.nul`. If nothing can be sent, it says so and makes no patch. A shard that has not finished has to be retried first.

The files are stored beside the shard, under `shard-NNN.patch-1/`, and restoring from the archive finds them. A second `patch` makes round 2, and so on. The last `submit` sends the newest round.

Every round that was packed must also be verified before the session counts as `verified (patched)`. `status` names any that is not, and `s3up-slurm verify -patch N <label>` verifies it.

To see what a shard skipped, and why:

```
$ aws --profile elm s3 cp s3://mygroup/project/2026-12-17/shard-004/manifest.jsonl.gz - |
      gzip -dc | jq -c 'select(.type == "skipped") | {path, reason, detail}'
```

```
{"path":"/oak/.../private.dat","reason":"error","detail":"open /oak/.../private.dat: permission denied"}
```

`s3up -help pack` explains the reasons.

### Closing a session

Once a session is verified, `close` stores its record beside the archive and removes the session directory:

```
$ s3up-slurm close <label> ...
$ s3up-slurm close -verified -older-than 7d
$ s3up-slurm close -n -verified
```

The second form closes every verified session prepared more than 7 days ago, and `-n` only says what would be closed.

The record is one object, `<label>.session.tar.gz`, at the top of the archive's prefix. It holds the job files, the logs, the list of what was left out, each task's result, and `index.nul`, which says which shard holds each file. The logs name files and compute nodes, and anyone who can read the archive can read them.

The directory is removed only after the record has been stored and checked. Closing never changes anything already in the bucket: a second record of the same session is named `<label>.session-2.tar.gz`.

`close` accepts only a verified session with no job queued or running. If it skipped files that no patch has sent, add `-force`.

To use a closed session again, for example to patch it, unpack its record:

```
$ aws --profile elm s3 cp s3://mygroup/project/2026-12-17/<label>.session.tar.gz - |
      tar -C "$SCRATCH/.s3up" -xzf -
```

### Removing a session without a record

`clean` removes session directories that have nothing worth storing. It never touches the bucket.

```
$ s3up-slurm clean <label> ...
$ s3up-slurm clean -older-than 30d
$ s3up-slurm clean -n -older-than 2w
```

It removes only sessions that were never submitted, unless you add `-force`, and never one with a job queued or running. A session with failed shards is worth keeping: without it they cannot be retried, and their prefixes have to be emptied and packed again.

For both `close` and `clean`, if any session you name does not exist, nothing is done.

### What is in a session directory

| File | Contents |
| --- | --- |
| `plan.json` | The plan, which the other commands read |
| `paths.sz` | Every file found, with its size |
| `shards/shard-NNN.nul` | The files in each shard, separated by NUL |
| `shards/shard-NNN.journal/` | What a retry needs to carry on |
| `pack.job`, `verify.job` | The job arrays |
| `submit.sh`, `verify.sh` | Scripts that submit them by hand |
| `unreadable.nul`, `excluded.nul` | Files that could not be read, and sockets, devices and FIFOs, if any |
| `jobs.jsonl` | The jobs submitted |
| `logs/` | Logs and reports |
| `patch-N/` | The same for each round of patches |

You can edit the job files; `review` checks the result. Keep the `exec` or `srun` in front of `s3up`: see [Signals](#signals). Jobs submitted with `submit.sh` or `verify.sh` are not recorded in `jobs.jsonl`, and `s3up-slurm` finds them only by name while they are queued and by their logs afterwards. By hand, to verify each shard as soon as it is packed:

```
$ ./verify.sh --dependency=aftercorr:<pack job id> --kill-on-invalid-dep=yes
```

### Site configuration

For a cluster or service other than Sherlock and Elm, write a JSON file and name it with `-site` or `$S3UP_SLURM_SITE`. It needs only the values that differ from the built-in ones, and options on the command line override it.

```json
{
  "name": "mycluster/myservice",
  "endpoint": "https://s3.example.edu",
  "partition": "archive",
  "max_time": "48h",
  "concurrent_write_cap": 24,
  "concurrent_read_cap": 24,
  "assumed_rate_per_second": "40MiB",
  "assumed_files_per_second": 200,
  "temp_dir_var": "L_SCRATCH_JOB",
  "s3up": "/path/to/s3up",
  "cpus_per_task": 2,
  "mem_per_task": "8G"
}
```

- `endpoint` is only for your information. The profile decides where `s3up` connects.
- `max_time` limits the derived time limit when the partition has none. It takes the same forms as `-time`.
- `assumed_rate_per_second` is how fast one task is expected to transfer data. Set it below the rate you measure.
- `assumed_files_per_second` is how many files one task is expected to open each second. The default is an assumption, not a measurement; `0` leaves files out of the time limit.
- `temp_dir_var` names the variable that holds each job's node-local directory, for buffers.
- `modules`, if given, lists modules for each job to load, such as `["system"]`.

## Archiving again, sending only what changed

`s3up -since` accepts the prefix above an archive's shards, so one ordinary run can send just what is new or changed since the whole archive, patches included:

```bash
#!/bin/bash
#SBATCH --job-name=s3up-incremental
#SBATCH --partition=normal
#SBATCH --cpus-per-task=4
#SBATCH --mem=8G
#SBATCH --time=04:00:00

exec s3up -profile elm -pack -bucket mygroup -run-prefix project/2027-01/ \
     -since project/2026-12/ -journal "$HOME/.s3up/project-2027-01" \
     -use-temp-dir "$L_SCRATCH_JOB" \
     -- find /oak/stanford/groups/mygroup/project -print0
```

This is one job, not an array, and suits a directory in which little changes. `s3up-slurm prep` does not take `-since`.

- List the files by the real path that `prep` printed, since that is how they are named in the archive.
- Every shard of the earlier archive must have finished. One that has volumes but no manifest is named, and the run refused. One that stored nothing cannot be noticed, and its files are packed as new.
- Allow about 1.6 GiB of memory for each million files.

See `s3up -help since`.

## Restoring

Restore from the prefix above the shards. `s3up` finds every shard and its patches:

```
$ mkdir -p "$SCRATCH/restored"
$ s3up -profile elm -extract -bucket mygroup -run-prefix project/2026-12-17/ \
      -o "$SCRATCH/restored" -strip /oak/stanford/groups/mygroup/project -n
```

`-n` only shows what would be restored, how much, and from how many volumes. Leave it out to restore. To restore only some files, name them by the paths they were packed from:

```
$ printf '%s\0' /oak/stanford/groups/mygroup/project/run1/a.dat |
      s3up -profile elm -extract -bucket mygroup -run-prefix project/2026-12-17/ \
      -member - -o "$SCRATCH/restored" -strip /oak/stanford/groups/mygroup/project
```

`-member` with a name, and `-verify-only`, work on one shard at a time. The guide has [more ways to choose files](GUIDE.md#4-get-files-back).

A shard that did not finish is named, the others are restored, and the exit status is 1. A shard that stored nothing cannot be noticed this way; `s3up-slurm status` shows it.

Run a large restore as a job. `-concurrent-objects` sets how many volumes are read at once, and each takes one of your read requests. If the job is cut short, run it again: what is already restored is kept.

**Elm moves objects to tape.** Reading any part of a volume that is on tape brings back the whole volume first, 50 GiB by default, even for one small file.

**To find which shard holds a file**, look in the session directory:

```
$ grep -lzxF /oak/stanford/groups/mygroup/project/run1/a.dat shards/*.nul
shards/shard-007.nul
```

or, for a closed session, in its record:

```
$ aws --profile elm s3 cp s3://mygroup/project/2026-12-17/<label>.session.tar.gz - |
      tar -xzOf - "<label>/index.nul" | tr '\0' '\n' |
      grep -F /oak/stanford/groups/mygroup/project/run1/a.dat
007	/oak/stanford/groups/mygroup/project/run1/a.dat
```

Checksums, volumes and offsets are in each shard's manifest: see [Reading a run without s3up](FORMAT.md#reading-a-run-without-s3up).

## Planning a large run

### Time limits

`prep` sets a time limit three times what the largest shard should take, and at least 30 minutes, assuming 40 MiB/s for each task and 200 files opened each second. A shard of 100 GiB takes about 43 minutes at that rate, so it gets `02:15:00`. Slurm starts short jobs sooner, so do not ask for much more than you need. `review` objects to a limit over eight hours for a shard that should take less than two.

A directory of small files can put millions of them in one 100 GiB shard, and a million files take about 83 minutes just to open. `prep` and `review` point out a shard of 500,000 files or more. To divide such a directory further, limit the files in each shard:

```
-shard-files 250000
```

A shard ends at whichever of `-shard-size` and `-shard-files` it reaches first. Slurm limits how many tasks an array may have (`MaxArraySize`, in `scontrol show config`), so do not make shards too small.

### Partitions

`prep` reads the partition's limits from Slurm, keeps the time limit within them, and reports any the session would run into. On Sherlock, `sh_part` shows which partitions you can use:

- **A partition your group owns** is best. It allows up to seven days and does not preempt jobs.
- **`normal`** is the usual choice otherwise. It allows two days, or seven with `--qos=long` for users not in an owner group.
- **`service`** starts quickly but allows each user only 2 running jobs, 4 queued jobs, 16 CPUs and 16G of memory. Each array task counts, so it suits one or two shards: with three, `submit -then-verify` needs six tasks and is refused. It is heavily shared, which can slow the checksums.
- **`owners`** allows two days but can preempt jobs, and a preempted task has to be [retried](#retrying-failed-shards). `prep` and `review` say so.

### Service limits

Elm allows each user **24 reads and 24 writes at once**, and refuses more with Status 503 (Service Unavailable). One `s3up` makes up to `-concurrent-objects` x `-concurrent-parts` writes at once. Uploading uses the write limit. Verifying, restoring, and the short check after each upload use the read limit.

The limit covers everything done with your credentials at once: every task of every array, `rclone` and other clients, other people who share the key, and `elm_archive`, which reaches Elm through Globus with the key you registered there. `prep` counts only its own session. Stay near 16 writes in all, and run large transfers one after another. Retries carry `s3up` over short bursts, but if refusals continue, lower the concurrency.

### Network

Each Sherlock node has limited bandwidth to the outside, in theory about 128 MB/s, shared by every job on it. So many tasks with one request each, the default, usually do better than one task with many: twelve tasks can use twelve nodes. Slurm may still place several on one node.

### Buffer space

Each task needs `-concurrent-objects` x (`-concurrent-parts` + 1) x `-part-size` of temporary space, **10 GiB** by default, however large the dataset. The jobs use node-local storage, `$L_SCRATCH_JOB` on Sherlock, which holds about 150 GB and is removed when the job ends. Check that it is enough before raising either setting. Do not use Lustre for this.

## Writing your own jobs

### Large files, without packing

Files that are already large need no packing. `s3up` reads them in place, without a buffer:

```bash
#SBATCH --array=1-16%8

mapfile -d '' -t files < "lists/list-$SLURM_ARRAY_TASK_ID.nul"
exec "$GROUP_HOME/bin/s3up" -profile elm -bucket mygroup -key project/raw/ "${files[@]}"
```

**Each object is named by the file's name alone**, so `/oak/.../run1/a.dat` becomes `project/raw/a.dat`. Two files with the same name in different directories overwrite each other, without a warning. To keep the directories, give `-recursive` and a directory: see `s3up -help naming`.

### A job's output

`s3up` can run a program and store what it prints, without a copy on disk:

```bash
#SBATCH --array=1-16%8

exec "$GROUP_HOME/bin/s3up" -profile elm -bucket mygroup \
    -key "project/ckpt/step-$SLURM_ARRAY_TASK_ID.dat" \
    -use-temp-dir "$L_SCRATCH_JOB" \
    -- my_simulation --step "$SLURM_ARRAY_TASK_ID"
```

The object is created only if the program succeeds. If the job is cancelled or runs out of time, `s3up` stops the program and stores nothing. A pipeline into `s3up` can do neither.

### A pack array by hand

`s3up-slurm` does all of this for you. If you cannot use it, list the files with their sizes, directories and links included:

```
$ find /oak/stanford/groups/mygroup/project \( -type f -printf '%s\t%p\0' \) \
    -o \( -type d -o -type l \) -printf '0\t%p\0' > paths.sz
```

Divide the list into shards of about the same size, in path order, so that files in one directory stay together:

```python
#!/usr/bin/env python3
# shard.py <n> <paths.sz> <outdir>
import os, sys

n, src, out = int(sys.argv[1]), sys.argv[2], sys.argv[3]

recs = []
with open(src, 'rb') as fh:
    for rec in fh.read().split(b'\0'):
        if rec:
            size, path = rec.split(b'\t', 1)
            recs.append((int(size), path))

recs.sort(key=lambda r: r[1])          # Deterministic path order
target = sum(s for s, _ in recs) / n

os.makedirs(out, exist_ok=True)
acc, i = 0, 0
fh = open(os.path.join(out, 'shard-001.nul'), 'wb')
for size, path in recs:
    if acc >= (i + 1) * target and i < n - 1:
        fh.close()
        i += 1
        fh = open(os.path.join(out, 'shard-%03d.nul' % (i + 1)), 'wb')
    fh.write(path + b'\0')
    acc += size
fh.close()
```

Pack each shard in a task of its own:

```bash
#!/bin/bash
#SBATCH --job-name=s3up-pack
#SBATCH --array=1-48%12
#SBATCH --partition=normal
#SBATCH --cpus-per-task=4
#SBATCH --mem=8G
#SBATCH --time=02:15:00
#SBATCH --output=logs/pack-%A_%a.json
#SBATCH --error=logs/pack-%A_%a.out

set -euo pipefail

shard=$(printf '%03d' "$SLURM_ARRAY_TASK_ID")

# An empty list is a valid pack run, so check for one here.
test -s "shards/shard-$shard.nul" || {
    echo "shards/shard-$shard.nul is missing or empty" >&2
    exit 1
}

exec "$GROUP_HOME/bin/s3up" -pack \
    -profile            elm \
    -bucket             mygroup \
    -run-prefix         "project/2026-12-17/shard-$shard/" \
    -run-id             "project-2026-12-17/shard-$shard" \
    -journal            "shards/shard-$shard.journal" \
    ${S3UP_RESUME:+-resume} \
    -use-temp-dir       "$L_SCRATCH_JOB" \
    -manifest           json \
    -skipped-ok \
    < "shards/shard-$shard.nul"
```

```
$ python3 shard.py 48 paths.sz shards/
$ mkdir -p logs
$ sbatch --array="1-$(ls shards/*.nul | wc -l)%12" pack.job
```

- Create `logs/` first. If Slurm cannot open the output file, the task can fail without saying why.
- The array must have as many tasks as there are shards.
- Slurm does not expand variables such as `$HOME` in `#SBATCH` lines.
- To retry shards 3 and 7, use `sbatch --array=3,7 --export=ALL,S3UP_RESUME=1 pack.job`.
- With `-skipped-ok`, a task that skipped unreadable files still succeeds, so that a verify job depending on it runs. Look for `some inputs could not be read` in the logs.

To verify, run an array of the same size with this command:

```bash
exec "$GROUP_HOME/bin/s3up" -profile elm -extract -verify-only \
    -bucket mygroup -run-prefix "project/2026-12-17/shard-$shard/"
```

### Signals

When a job is cancelled, runs out of time or is preempted, Slurm sends SIGTERM to the job's main process, and kills everything 30 seconds later on Sherlock (`KillWait`). `s3up` uses that time to stop cleanly and say what was left unfinished.

It gets the signal only if it is the main process. Start it with `exec`, as in the examples, or as a step with `srun`. If it is an ordinary command in the script, it is killed without warning. Job files made by early versions of `s3up-slurm` lack the `exec`; add it before submitting them again.

`srun` in a loop that reads a file on standard input swallows the rest of that file, and the loop ends after one round. Give it `< /dev/null`.
