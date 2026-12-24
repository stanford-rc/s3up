# s3up guide

This guide goes through the common jobs step by step. It is also printed by `s3up -help guide`. For every option and detail, see [REFERENCE.md](REFERENCE.md) or `s3up -help <topic>`.

| Section | To do this |
| --- | --- |
| [1](#1-upload-files-or-a-directory) | Upload files, or a directory of large files |
| [2](#2-archive-a-directory-as-a-pack) | Archive a directory of many files |
| [3](#3-archive-again-sending-only-what-changed) | Archive it again later, sending only what changed |
| [4](#4-get-files-back) | Get back a file, a folder or everything |
| [5](#5-restore-a-directory-as-of-a-date) | Restore a directory as it was on an earlier date |
| [6](#6-carry-on-after-an-interruption) | Carry on after something went wrong |
| [7](#7-archive-a-large-directory-with-slurm) | Archive a very large directory on a Slurm cluster |
| [8](#8-copy-a-bucket) | Copy a bucket, and keep the copy up to date |
| [9](#9-store-the-output-of-a-command) | Store the output of a command, such as a database dump |

## Before you start

**Set up a profile.** The examples expect an AWS profile called my-s3 that names your server and holds your credentials. [README.md](README.md) and `s3up -help config` show how to write one. Select it once for the session:

```
$ export AWS_PROFILE=my-s3
```

**Upload or pack?** An upload makes one object for each file. A pack puts many files into a few large tar volumes. Pack when there are thousands of files, or when most are smaller than about 100MB: small objects are slow to send, and some services limit how many you may have.

**Make room for buffers.** Packing, copying from S3 and storing a command's output need up to 10GiB of temporary space. If `/tmp` is small, add `-use-temp-dir <directory>` to those commands.

**Check the exit status.** s3up exits 0 if it worked and 1 if anything failed, so a script can test for that. After a pack, look at the counts in the last line too: a file that disappeared, or changed as it was being read, is skipped without failing the run.

**Put options first.** Options go before any file names, and quoted patterns such as `'*.pdf'` are matched by s3up itself.

## 1. Upload files or a directory

Upload some files under the prefix `reports/`:

```
$ s3up -bucket my-bucket -key reports/ '/data/reports/*.pdf'
```

Upload a directory and everything below it:

```
$ s3up -bucket my-bucket -key project/ -recursive /data/project/
```

The `/` at the end of `/data/project/` leaves that part of the path out of the object names, so `/data/project/notes/readme.txt` becomes `project/notes/readme.txt`. Symbolic links and empty directories are not uploaded; a pack keeps both.

s3up prints nothing when all goes well. It has already checked each object against the server's own checksum. To keep a list of checksums as well, add `-manifest md5`:

```
$ s3up -bucket my-bucket -key reports/ -manifest md5 '/data/reports/*.pdf' > reports.md5
$ cat reports.md5
```

```
e1a8686f827112a2b7300abb49c42b0f  my-bucket/reports/q1.pdf
b7897012c354065e916ab3e7fd5c0fc7  my-bucket/reports/q2.pdf
```

Each checksum is the one `md5sum` prints for the file.

To send several files at once, add `-concurrent-objects 4`; for a few very large files, `-concurrent-parts 4`. Running an upload again sends every file again and replaces the objects.

To get an uploaded file back, use any S3 program:

```
$ aws s3 cp s3://my-bucket/reports/q1.pdf .
```

More: `s3up -help naming`, `s3up -help manifests`, `s3up -help limits`

## 2. Archive a directory as a pack

Give s3up a command that lists the files, after `--`:

```
$ s3up -pack -bucket my-bucket -run-prefix project/2026-12/ \
    -journal ~/.s3up/project-2026-12 \
    -- find /data/project -print0
```

```
pack run my-bucket/project/2026-12/ complete: 1 volumes, 8 members, 0 skipped, 0 tombstones
```

- `-run-prefix` is where this archive goes. Give every run its own; a date works well.
- `-journal` is a local directory where s3up keeps notes, so that an interrupted run can carry on. Any new directory will do.
- `-print0` is needed: the list is separated by NUL characters, so that any file name is safe. Without it, s3up refuses the list.

Look at the number of members in the last line. It counts files, directories and symbolic links, and should be about what you expect.

Now check the archive. This reads all of it back and compares every file with the checksum taken when it was packed:

```
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12/ -verify-only > check.txt
```

```
verified 8 members in 1 volumes of my-bucket/project/2026-12/
```

Do this before you delete the originals. `check.txt` has one line for each file, starting `ok` or `FAIL`.

If the pack exited 1 and said that some inputs could not be read, the archive is good but those files are not in it: see [section 6](#6-carry-on-after-an-interruption).

To leave something out, say so in the `find` command:

```
$ s3up -pack -bucket my-bucket -run-prefix project-no-images/2026-12/ \
    -- find /data/project -name images -prune -o -print0
```

More: `s3up -help pack`

## 3. Archive again, sending only what changed

A month later, run the same command with a new `-run-prefix` and a new `-journal`, and name the last run with `-since`:

```
$ s3up -pack -bucket my-bucket -run-prefix project/2027-01/ \
    -since project/2026-12/ -journal ~/.s3up/project-2027-01 \
    -- find /data/project -print0
```

```
compared the list with run my-bucket/project/2026-12/: 3 new or changed (4B), 5 unchanged or carried, 0 of them with a new mode or owner, 1 deleted
pack run my-bucket/project/2027-01/ complete: 1 volumes, 3 members, 0 skipped, 0 tombstones, 1 deleted
```

Here one file was added and one deleted, which also changed the two directories they were in. Only what is new or changed is sent. The run also records what was deleted and which earlier run holds everything else, so you can restore the whole directory from it.

- **Keep the earlier runs.** The new one depends on them. Nothing in them is changed or deleted.
- **List the directory by the same path** as before. Otherwise every file looks new.
- A file counts as changed when its size or modification time differs, or for a directory or link, anything recorded about it.

Next month, use `-since project/2027-01/`, and so on.

More: `s3up -help since`

## 4. Get files back

These examples use the first archive, made in section 2. For a run made with `-since`, as in section 3, add `-restore source` to any command here that restores more than one file.

One file, named by the path it had:

```
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12/ \
    -member /data/project/notes/readme.txt -o readme.txt
```

To check that a file is intact without restoring it, use `-verify-only` in place of `-o`:

```
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12/ \
    -member /data/project/notes/readme.txt -verify-only
```

Everything, into an existing directory. Add `-n` first to see what would be restored without writing anything:

```
$ mkdir -p /scratch/restored
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12/ \
    -o /scratch/restored -strip /data/project -n
```

```
restore	data/project/images
restore	data/project/images/scan-1.tif
...
would restore 4 files (878.91KiB) from 1 volumes, and 3 directories and links, to /scratch/restored; 0 already there, 0 cannot be restored
```

```
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12/ \
    -o /scratch/restored -strip /data/project
```

`-strip` takes the start off every path, so `/data/project/notes/readme.txt` is restored as `/scratch/restored/notes/readme.txt`. Without it, the file would be `/scratch/restored/data/project/notes/readme.txt`.

One folder:

```
$ mkdir -p /scratch/notes
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12/ \
    -o /scratch/notes -strip /data/project/notes -include '/**'
```

Files whose names match a pattern:

```
$ mkdir -p /scratch/tifs
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12/ \
    -o /scratch/tifs -strip /data/project -include '*.tif'
```

Every file is checked before it appears under its own name. A file that is already there is kept if it is the same size and age. If it differs, it is left alone and reported as `FAIL`, and the exit status is 1. Add `-overwrite` to replace it.

On a service that moves old objects to tape, as Elm does, the first read of each volume waits for the tape.

More: `s3up -help extract`, `s3up -help restore`

## 5. Restore a directory as of a date

Each run made with `-since` is a date you can go back to. To rebuild the directory as it was at the January run, name that run:

```
$ mkdir -p /scratch/january
$ s3up -extract -bucket my-bucket -run-prefix project/2027-01/ \
    -restore source -o /scratch/january -strip /data/project
```

`-restore source` means the whole directory as of that run, collected from every run that holds a part of it. Files that had been deleted by then are left out. `-restore run` would give only the files that run packed.

For the newest state, whichever run that is, name the prefix above them all. This needs every run under it to have been made with `-since` and the run before it:

```
$ mkdir -p /scratch/latest
$ s3up -extract -bucket my-bucket -run-prefix project/ \
    -restore source -o /scratch/latest -strip /data/project
```

A file deleted since then is still in the older runs. Asking a later run for it says which one:

```
$ s3up -extract -bucket my-bucket -run-prefix project/2027-01/ \
    -member /data/project/images/scan-2.tif -o scan-2.tif
```

```
extract /data/project/images/scan-2.tif: run project/2027-01/ found it gone from the source; its last copy is in run project/2026-12/
```

```
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12/ \
    -member /data/project/images/scan-2.tif -o scan-2.tif
```

More: `s3up -help restore`

## 6. Carry on after an interruption

What to do depends on what stopped.

**An upload.** Run it again. It starts from the beginning.

**A restore.** Run the same command again. Files already restored are kept, and only the rest are read.

**A pack.** Run the same command again with `-resume` added, and everything else as it was, the `-journal` directory above all:

```
$ s3up -pack -resume -bucket my-bucket -run-prefix project/2027-02/ \
    -since project/2027-01/ -journal ~/.s3up/project-2027-02 \
    -- find /data/project -print0
```

```
-resume: keeping 1 volume holding 1 member from an earlier attempt at my-bucket/project/2027-02/
pack run my-bucket/project/2027-02/ complete: 2 volumes, 3 members, 0 skipped, 0 tombstones, 0 deleted
```

Volumes that were finished are kept, and one that was partly sent carries on from there if the server still has the parts. Many servers drop those after a day, so do not wait too long. A run that has not finished has no manifest, and the other commands refuse it or leave it out, so it cannot be mistaken for a whole one.

If the run had no `-journal`, it cannot be resumed. Start again with a new `-run-prefix`.

**A pack that finished, but could not read some files.** It exits 1 and says so:

```
skipping /data/project/notes/private.txt: open /data/project/notes/private.txt: permission denied
pack run my-bucket/project/2027-03/ is complete, but some inputs could not be read: 1 volumes, 1 members, 1 skipped (1 error), 0 tombstones, 0 deleted; see the skipped records in its manifest
```

Everything else is safely stored. Fix the permissions, then pack only the files that were missed, as a patch to that run. Its prefix is the run's own with `.patch-1` before the last slash:

```
$ s3up -pack -bucket my-bucket -run-prefix project/2027-03.patch-1/ \
    -patches project/2027-03/ \
    -- find /data/project/notes/private.txt -print0
```

From then on the file is found under the original prefix, as if it had been there all along:

```
$ s3up -extract -bucket my-bucket -run-prefix project/2027-03/ \
    -member /data/project/notes/private.txt -o private.txt
```

More: `s3up -help resume`, `s3up -help patch`

## 7. Archive a large directory with Slurm

`s3up-slurm` divides a directory into shards, writes a Slurm job for them, and keeps track of each one. Use it when one pack run would take longer than a job may last. Install `s3up` and `s3up-slurm` where every node can run them, and set `SCRATCH` to a directory every node can see.

On a cluster other than Sherlock, first describe it in a small site file: see [Site configuration](SLURM.md#site-configuration) in SLURM.md.

Plan the run. This looks through the directory and writes the job files, but submits nothing:

```
$ s3up-slurm prep -partition normal /data/project my-bucket/big/2026-12/
```

It prints a label, such as `project.20261224-181502Z`, that names this session. Read through the plan, then submit it:

```
$ s3up-slurm review <label>
$ s3up-slurm submit -then-verify <label>
```

`-then-verify` also checks each shard as soon as it is stored. See how it is going:

```
$ s3up-slurm status <label>
```

**If some shards failed**, send those again. What they had already stored is kept:

```
$ s3up-slurm submit -retry -then-verify <label>
```

**If some files could not be read**, fix their permissions once everything has finished, then send only those files, as a patch:

```
$ s3up-slurm patch <label>
$ s3up-slurm review <label>
$ s3up-slurm submit -then-verify <label>
```

**When `s3up-slurm list` says the session is verified**, close it. This stores the job files, logs and results beside the archive and removes the local copy:

```
$ s3up-slurm list
$ s3up-slurm close <label>
```

To restore, name the prefix above the shards. s3up finds all of them:

```
$ mkdir -p /scratch/big
$ s3up -extract -bucket my-bucket -run-prefix big/2026-12/ \
    -o /scratch/big -strip /data/project
```

To get back only some files, list them, separated by NUL characters:

```
$ mkdir -p /scratch/some
$ printf '%s\0' /data/project/notes/readme.txt /data/project/notes/new.txt |
    s3up -extract -bucket my-bucket -run-prefix big/2026-12/ \
      -member - -o /scratch/some -strip /data/project
```

Later, one ordinary pack run can send just what changed since the whole archive, with `-since big/2026-12/` as in section 3. Run it as a job of its own.

More: [SLURM.md](SLURM.md)

## 8. Copy a bucket

The examples copy `images/` in the bucket lab-data, on the server that the profile lab names, to the bucket backup on your own.

**Object for object.** Each object is copied under the new prefix with its content type and metadata:

```
$ s3up -bucket backup -key lab/ \
    -source s3://lab-data/images/ -source-profile lab
```

To bring the copy up to date later, copy what was modified since the day of the last copy. Go back a day further than you need to, since copying an object twice does no harm:

```
$ s3up -bucket backup -key lab/ -newer 2026-12-24 \
    -source s3://lab-data/images/ -source-profile lab
```

An object deleted from the source stays in the copy.

**As a pack.** This suits many small objects, and keeps a history you can go back through:

```
$ s3up -pack -bucket backup -run-prefix lab-pack/2026-12/ \
    -journal ~/.s3up/lab-2026-12 \
    -source s3://lab-data/images/ -source-profile lab
```

Later, send only what changed. s3up lists the source and compares it with the last run, so new, changed and deleted objects are all noticed:

```
$ s3up -pack -bucket backup -run-prefix lab-pack/2027-01/ \
    -since lab-pack/2026-12/ -journal ~/.s3up/lab-2027-01 \
    -source s3://lab-data/images/ -source-profile lab
```

```
compared s3://lab-data/images/ with the baseline of backup/lab-pack/2026-12/: 1 new or changed (5kB), 3 unchanged or carried, 0 deleted
```

Check it and restore it as you would any pack. The files come back to a local directory:

```
$ mkdir -p /scratch/images
$ s3up -extract -bucket backup -run-prefix lab-pack/2027-01/ \
    -restore source -o /scratch/images -strip s3://lab-data/images/
```

A copy too large to make at once can be made in stages: add `-max-bytes 10TiB` to every run, and `-since` to every run but the first. The last line of each run says how much was deferred to the next.

To take only some objects, add `-include '*.tif'` or `-exclude 'tmp/**'`. To keep object tags, add `-preserve-source-tags`.

More: `s3up -help source`, `s3up -help naming`

## 9. Store the output of a command

Put the command after `--`:

```
$ s3up -bucket my-bucket -key backups/mydb-2026-12-24.dump \
    -- pg_dump -Fc mydb
```

s3up runs the command and stores what it prints, without writing the whole of it to disk first. The object is created only if the command succeeds. That makes this safer than `pg_dump ... | s3up`, which stores whatever arrived even if the dump failed halfway.

For a pipeline, run it in a shell that reports a failure in any part of it:

```
$ s3up -bucket my-bucket -key backups/mydb-2026-12-24.sql.gz \
    -- bash -o pipefail -c 'pg_dump mydb | gzip'
```

A directory as one tar file:

```
$ s3up -bucket my-bucket -key backups/project-2026-12-24.tar \
    -- tar -C /data -cf - project
```

Restore any of these with an ordinary S3 program:

```
$ aws s3 cp s3://my-bucket/backups/mydb-2026-12-24.sql.gz - | gunzip | psql mydb
```

If the command fails, s3up says so, exits 1 and stores nothing:

```
error uploading object my-bucket/backups/mydb-2026-12-24.dump: pg_dump exited with status 1, so the object was not created
```

More: `s3up -help naming`, `s3up -help limits`
