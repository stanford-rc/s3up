# s3up reference

This is the text of `s3up -help all`. `s3up -help <topic>` prints one part of it; `s3up -h` lists the topics. For step-by-step examples, see [GUIDE.md](GUIDE.md), or `s3up -help guide`.

## SYNOPSIS

Upload files:

```
s3up -bucket <bucket> [ <options> ] <glob> ...
```

Upload standard input:

```
s3up -bucket <bucket> -key <name> [ <options> ] < file
```

Copy objects from S3, each to an object of its own:

```
s3up -bucket <bucket> [ -key <prefix>/ ] -source s3://<bucket>/[<prefix>/] [ <options> ]

s3up -bucket <bucket> [ -key <prefix>/ ] -input-format s3url [ <options> ] < urls
```

Upload a command's output, only if the command succeeds:

```
s3up -bucket <bucket> -key <name> [ <options> ] -- <command> [ <arg> ... ]
```

Pack many files into tar volumes:

```
s3up -pack -bucket <bucket> -run-prefix <prefix>/ [ <options> ] < paths

s3up -pack -bucket <bucket> -run-prefix <prefix>/ [ <options> ] -- <command> [ <arg> ... ]
```

Pack objects read from S3 into tar volumes:

```
s3up -pack -bucket <bucket> -run-prefix <prefix>/ -source s3://<bucket>/[<prefix>/] [ <options> ]

s3up -pack -bucket <bucket> -run-prefix <prefix>/ -input-format s3url [ <options> ] < urls
```

Restore many packed files, or a whole archive:

```
s3up -extract -bucket <bucket> -run-prefix <prefix>/ -o <directory> [ <options> ]

s3up -extract -bucket <bucket> -run-prefix <prefix>/ -o <directory> -member - [ <options> ] < names
```

Restore or check one packed file:

```
s3up -extract -bucket <bucket> -run-prefix <prefix>/ -member <key> -o { <path> | - }

s3up -extract -bucket <bucket> -run-prefix <prefix>/ -member <key> -verify-only
```

Check every file in a pack run:

```
s3up -extract -bucket <bucket> -run-prefix <prefix>/ -verify-only
```

## DESCRIPTION

s3up copies files into an S3 bucket and then checks that the copy is correct.

Every upload is checked twice. While reading the data s3up calculates checksums and sends them with each request, so the server rejects anything that arrives damaged. After the upload finishes, s3up asks the server for the object's size, checksum and parts (GetObjectAttributes) and compares them with the values it calculated itself. If anything disagrees the object is reported as failed. See [`-help verify`](#verification), and the AWS documentation:

```
Checking object integrity
https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html
```

s3up also calculates whole-file checksums, MD5 and the one chosen with `-checksum`, that match what md5sum or sha256sum print for the same file, so a local copy can be compared with the list s3up prints. See [`-help manifests`](#manifests).

There are three ways to use s3up:

- Upload, the default, copies the files named on the command line, standard input, or the output of a command, one object per file.

- Pack (`-pack`) writes many files into a few large tar volumes and uploads those. Storage systems handle a small number of large objects far better than a large number of small ones, so this is the mode for directory trees holding many thousands of files. See [`-help pack`](#pack-mode).

- Extract (`-extract`) restores one file, many or all of them from a pack run or a set of runs, or checks one file or a whole run without writing anything. See [`-help extract`](#extract-mode).

For example, to upload every PDF in the current directory to the bucket my-bucket under the prefix reports/:

```
$ s3up -bucket my-bucket -key reports/ '*.pdf'
```

The only option always required is `-bucket`. Standard input has no filename to name the object after, so reading it also requires `-key`. How s3up finds the server and your credentials is described under [`-help config`](#environment).

## TERMS

- **Bucket**

  The top-level container that holds objects, identified by name.

- **Object**

  One stored item in a bucket, the equivalent of a file.

- **Key**

  The name of an object. Keys look like file paths, such as reports/2026/q1.pdf, but each is a single name: S3 has no real directories.

- **Prefix**

  The leading portion of a key, ending in a slash. Listing by prefix is as close as S3 comes to a folder.

- **Glob**

  A filename pattern such as `'*.pdf'` or 'data-??.csv', or a plain filename or directory name.

- **Part, multipart upload**

  A large object is sent in pieces called parts, which the server joins into one object. s3up decides from the size whether an upload needs to be split.

- **Checksum**

  A short value calculated from the content of a file. Two identical copies produce the same checksum, and two copies that produce the same checksum are almost certainly identical.

- **Manifest**

  A list s3up prints of the objects it uploaded, with their checksums. In pack mode the run manifest is also an object of its own; see [`-help pack`](#pack-mode).

- **Volume**

  In pack mode, one of the tar archives the files are written into.

- **Run**

  In pack mode, one pack operation: its volumes and its run manifest, all stored under one prefix.

- **Member**

  In pack mode, one file, directory, symbolic link or object held in a volume.

- **Patch**

  A small run that adds to an earlier one the files it skipped; see [`-help patch`](#patch-runs).

- **Baseline**

  A run's record of where the copy of every file or object is, in that run or an earlier one, which `-since` compares with; see [`-help since`](#packing-what-changed).

- **Elm**

  Stanford's S3-compatible storage service, which s3up's defaults are chosen for and which this page names where its behaviour differs from Amazon S3:

  https://uit.stanford.edu/service/elm-storage

## NAMING OBJECTS

How an object is named depends on whether files are named on the command line, and on the value of `-key`.

- **A file named, no -key**

  The object takes the file's name, without its directory.

  ```
  $ s3up -bucket my-bucket reports/q1.pdf

  key: q1.pdf
  ```

- **Files named, -key ending in '/'**

  The value is a prefix, put in front of each file's name. This is the usual way to upload many files to one place.

  ```
  $ s3up -bucket my-bucket -key archive/2026/ '*.pdf'

  keys: archive/2026/q1.pdf, archive/2026/q2.pdf, ...
  ```

- **Files named, -key not ending in '/'**

  The value replaces the file's name, so the globs must match exactly one regular file. s3up checks this before uploading anything.

  ```
  $ s3up -bucket my-bucket -key archive/2026/report.pdf q1.pdf

  key: archive/2026/report.pdf
  ```

- **A directory named**

  The files directly inside it are uploaded, and with `-recursive` the files in every directory below it as well. Only regular files are uploaded: symbolic links, devices and the like found in a directory are skipped. Each key is the file's path as found, starting with the directory as it was given, after any `-key` prefix. End the directory with '/' to leave its own name out of the keys, as rsync does:

  ```
  $ s3up -bucket my-bucket -key archive/ -recursive project

  keys: archive/project/a.dat, archive/project/sub/b.dat, ...

  $ s3up -bucket my-bucket -key archive/ -recursive project/

  keys: archive/a.dat, archive/sub/b.dat, ...
  ```

  A directory given as an absolute path keeps its path in the keys without the leading '/': /data/project gives keys such as data/project/a.dat. To keep only part of the path, end the directory with '/' and put the part to keep in `-key`:

  ```
  $ s3up -bucket my-bucket -key archive/project/ -recursive /data/project/

  keys: archive/project/a.dat, archive/project/sub/b.dat, ...
  ```

- **No files named**

  s3up reads standard input, and a `-key` not ending in '/' is required.

  ```
  $ tar -cf - project | s3up -bucket my-bucket -key backups/project.tar
  ```

- **A command after --**

  s3up runs the command and uploads its standard output as the object named by `-key`, which must not be a prefix. See [Uploading a command's output](#uploading-a-commands-output) below.

- **Objects read from S3**

  Each source object is copied to an object of its own, named `-key`, which must be blank or a prefix ending in '/', followed by the source key without the `-source` prefix. See [`-help source`](#reading-from-s3).

Standard input and a command's output have no size s3up can know in advance. One object holds at most `-max-part-id` parts of `-part-size`, 10000 x 5GiB, about 48.8TiB, at the defaults. A longer stream fails when it reaches part 10001, after everything before it has been sent, and its upload is aborted. Split a stream that may be that large before uploading it.

Quote globs, as in these examples, so that s3up expands them rather than the shell. A key must be valid UTF-8 with no control characters, or `-encode-key` must be given.

### Uploading a command's output

Give the command after `--`, and s3up runs it and uploads its standard output as the object named by `-key`. The object is created only if the command exits 0: s3up reads the output to its end, waits for the command to exit, and makes the object visible only then. A command that fails, however much it wrote first, leaves no object, and its multipart upload is aborted.

```
$ s3up -bucket my-bucket -key backups/fs@2026-12-22.zfs \
    -- zfs send pool/fs@2026-12-22
```

This is the safe form of a pipeline into standard input. With a pipeline, s3up sees only the end of its input, cannot tell a producer that finished from one that failed, and creates the object either way; the shell's PIPESTATUS reports the failure only after the object exists.

The command's standard error goes to s3up's, and it reads s3up's standard input. If s3up is interrupted, or the upload fails before the output has been read to its end, s3up closes the command's output, sends it SIGTERM, and kills it if it has not exited 30 seconds later. Everything after `--` belongs to the command, so it cannot be combined with file names or `-extract`. With `-pack`, the command supplies the list of paths instead; see [`-help pack`](#listing-the-files).

## OPTIONS

Options may be written with one or two leading dashes (`-bucket` or `--bucket`), and a value may follow as the next argument or after an equals sign (`-bucket` my-bucket or `-bucket=my-bucket`). An option that takes no value is turned off with `=false`, e.g. `-recursive=false`.

Options shown taking a "size" accept a number of bytes, optionally followed by a unit: KB, MB, GB, TB and PB are powers of 1000, and KiB, MiB, GiB, TiB and PiB are powers of 1024. Units are not case sensitive, so 5gib and 5GiB are the same, but a bare 5M is refused. A "duration" is a number followed by s, m or h, e.g. 90s or 15m.

### Required and common

- **`-bucket string`**

  The name of the bucket to upload to. Always required.

- **`-key string`**

  The object's name, or a prefix ending in '/' when uploading several files. Required, and not a prefix, when reading standard input. See [`-help naming`](#naming-objects).

- **`-recursive`**

  Also upload the files in every directory below a directory named in `<globs>`.

- **`-profile string`**

  The name of a profile in the shared AWS configuration, which selects the server and credentials. See [`-help config`](#environment).

  (default: `$AWS_PROFILE`, or the profile named default)

- **`-manifest string`**

  Print a list of the uploaded objects on standard output, with their checksums, in one of the formats md5, checksum, aws, etag or json. See [`-help manifests`](#manifests).

- **`-verbose`**

  Log more detail to standard error.

### Information

- **`-h | -help | --help`**

  Print an overview, or with one or more topics after it, such as `-help pack`, the help on those, and exit. The overview lists the topics. On a terminal, the help is shown through the program that `PAGER` names, if it is set.

- **`-version`**

  Print the version of s3up, the Go toolchain it was built with, and the AWS SDK modules, and exit. The same s3up version is sent to the server on every request, appended to the SDK's User-Agent header as "`s3up/<version>`", so a server's audit log records which build made each request.

### Naming and content type

- **`-encode-key`**

  Percent-encode any part of a key that is not valid UTF-8 or is a control character, and every literal '%' as %25, so that decoding the key gives back the original name exactly. A name with a '%' in it therefore gets a different key with `-encode-key` than without it. Without `-encode-key`, keys that need encoding are refused. An object whose key was changed by encoding also carries the key as it was before encoding, base64-encoded, in its x-amz-meta-s3up-key-b64 metadata.

  `-encode-key` applies to uploads only. Pack mode keeps every name exactly without it, and ignores it with a note.

- **`-media-types string`**

  A path to a tab-separated file mapping file extensions to the media types used for each object's Content-Type, e.g.,

  ```
  .pdf  application/pdf
  .txt  text/plain
  ```

  Lines starting with '#' are ignored. Each mapping replaces any built-in mapping for the same extension, or adds to them. An object copied from S3 keeps its source's content type.

### Checksums

- **`-checksum string`**

  The checksum algorithm: SHA256, SHA1, CRC32, CRC32C or CRC64NVME, in upper or lower case.

  CRC64NVME is a full-object algorithm: the checksum a server reports for a multipart object is taken over the object itself, so it is the same value however the upload was split. The other four are composite, and a multipart object's checksum is a checksum of its part checksums, which only matches if the parts are divided the same way. Not every S3-compatible server supports CRC64NVME.

  A pack run's manifest always holds the SHA-256 of every file and volume, so with any other algorithm s3up computes both. CRC64NVME and the other CRCs are not cryptographic.

  (default: SHA256)

### Size and speed

- **`-part-size size`**

  The size of each part of a multipart upload. An upload no larger than this is sent in a single request.

  (minimum: 5MiB, maximum: 5GiB, default: 5GiB)

- **`-concurrent-objects int`**

  How many objects to upload at once.

  (default: 1)

- **`-concurrent-parts int`**

  How many parts of each object to upload at once.

  (default: 1)

- **`-max-part-id int`**

  The largest number of parts a multipart upload may have, from 1 to 10000.

  (default: 10000)

- **`-copy-buf size`**

  The buffer size used to copy data between readers and writers.

  (default: 256KiB)

Raising either concurrency setting raises both the temporary space needed and the number of requests in flight: see [`-help limits`](#buffer-space).

### Temporary space

- **`-use-temp-dir string`**

  The directory for the temporary files that hold parts of a stream while it is uploaded, and for the run manifest while a pack run builds it.

  (default: `$TMPDIR`, or /tmp when that is unset)

- **`-use-memory`**

  Hold parts in memory instead of temporary files. The same amount of space is needed, as memory rather than disk.

See [`-help limits`](#buffer-space) for how much room is needed.

### Timeouts and retries

- **`-upload-part-timeout duration`**

  The longest any one UploadPart request may take, including the waits between its attempts.

  (default: 0s, no timeout)

- **`-complete-multipart-timeout duration`**

  The longest any one CompleteMultipartUpload request may take.

  (default: 0s, no timeout)

- **`-abort-multipart-timeout duration`**

  The longest any one AbortMultipartUpload request may take.

  (default: 0s, no timeout)

- **`-max-attempts int`**

  How many times a single request is attempted before it is treated as failed. The count includes the first try, so 1 disables retries. See [`-help limits`](#concurrency-limits).

  (default: 5)

- **`-max-backoff duration`**

  The longest the wait between attempts may grow. The wait comes out of the same wall clock as `-upload-part-timeout`.

  (default: 20s)

- **`-leave-parts-on-error`**

  Do not abort a failed multipart upload, leaving its parts on the server for manual recovery. They take up space until they are removed. With `-pack` `-journal`, the upload of a volume the journal describes is left in place whether or not this is given, for `-resume` to carry on; see [`-help resume`](#resuming-a-run).

### Server compatibility

- **`-disable-path-style`**

  Use virtual-hosted requests (`https://<bucket>.<host>/<key>`) instead of path-style requests (`https://<host>/<bucket>/<key>`). Appropriate when uploading to Amazon S3 rather than to Elm.

- **`-disable-s3-pool`**

  Use a single S3 client rather than several. Appropriate when uploading to Amazon S3 rather than to Elm.

### Pack mode

- **`-pack`**

  Pack the files named on standard input, or the objects `-source` lists, into tar volumes. See [`-help pack`](#pack-mode).

- **`-run-prefix string`**

  With `-pack` or `-extract`, the prefix ending in '/' under which the run's volumes and run manifest are stored. Required in both modes.

- **`-volume-size size`**

  The largest size of a tar volume. Must be at least `-part-size`, and no more than `-max-part-id` parts of `-part-size`. A file larger than this is written to a volume of its own, as long as that volume fits in `-max-part-id` parts; a file that does not is skipped as an error.

  (default: 50GiB)

- **`-input-format string`**

  The format of the list on standard input: "nul", paths separated by NUL, as produced by find `-print0`, for `-pack`; "s3url", `s3://` URLs separated by NUL; or "s3url-lines", `s3://` URLs one per line. The URL formats are for `-pack` or an upload. See [`-help source`](#reading-from-s3).

  (default: nul)

- **`-tombstones string`**

  A file of deletion records to copy into the run manifest, one JSON object per line:

  ```
  {"key": "a/b.dat", "deleted": "2026-12-01T10:00:00Z"}
  ```

  The deleted time must be in RFC 3339 format.

- **`-skipped-ok`**

  Exit 0 when the run completes even though inputs it could not read were skipped, instead of 1. The skips are still recorded in the run manifest and in the closing log line. For a caller that will fill them in with a patch run, and wants what depends on this run, such as a verify, to go ahead.

- **`-patches string`**

  The prefix of an earlier run that this run fills in, ending in '/'. `-run-prefix` must then be that prefix without its slash followed by ".patch-N/", N counting from 1. See [`-help patch`](#patch-runs).

- **`-journal string`**

  A local directory in which s3up records what each volume holds as it goes, so that `-resume` can carry the run on if it does not finish. It is created if it does not exist. A run that is not resuming refuses one that already holds records. See [`-help resume`](#resuming-a-run).

- **`-resume`**

  Carry on an earlier attempt at the same run in the same `-run-prefix`, keeping the volumes it committed, instead of refusing a prefix that holds objects. Requires `-journal`, naming the directory the earlier attempt used. See [`-help resume`](#resuming-a-run).

- **`-run-id string`**

  A name for the run, recorded in its run manifest and in each volume's journal record. `-resume` carries on only an attempt whose records give the same name.

### Reading from S3

These options read the inputs from S3, for `-pack` or for an upload. See [`-help source`](#reading-from-s3).

- **`-source string`**

  An `s3://<bucket>/` or `s3://<bucket>/<prefix>/` to list, and pack or copy, in place of local paths. A prefix must end in '/'. In the bucket being written, it must not overlap `-run-prefix`, or for an upload `-key`.

- **`-source-profile string`**

  The AWS profile to read the source with, and whose endpoint it is read from.

  (default: `-profile`)

- **`-source-disable-path-style`**

  Use virtual-hosted requests to the source, as `-disable-path-style` does for the destination.

- **`-preserve-source-tags`**

  Preserve the tags of each object read from S3, its `key=value` pairs. A copy is given the same tags, and a pack records them in its manifest. It takes a request for each object, and permission to read tags (s3:GetObjectTagging) and, for a copy, to write them (s3:PutObjectTagging). If an object's tags cannot be read, its copy fails, or the whole pack run.

  Without `-preserve-source-tags`, a run in which the server reports that objects have tags ends with a warning saying how many. A server may not report them to a reader without permission.

- **`-include pattern, -exclude pattern`**

  Take, or leave out, keys of a `-source` listing that match the pattern. Repeatable; the first pattern that matches decides. See [`-help source`](#choosing-objects). With `-extract`, the same patterns select the files to restore; see [`-help restore`](#restoring-many-files).

- **`-min-size size, -max-size size`**

  Take only objects of at least, or at most, this size.

- **`-since string`**

  The prefix of an earlier run to start from, ending in '/'. Pack only what is new or changed since. For local files it can also be a prefix above several runs. With `-source`, the earlier run must be of the same source. See [`-help since`](#packing-what-changed).

- **`-max-bytes size`**

  With `-source`, the most bytes of new and changed objects the run takes, leaving the rest for a later run with `-since`. See [`-help since`](#packing-what-changed-in-s3).

- **`-newer time, -older time`**

  Take only objects last modified at or after (`-newer`), or before (`-older`), this time: RFC 3339, such as 2026-12-01T08:00:00-08:00, or a date, YYYY-MM-DD, meaning midnight UTC.

### Extract mode

- **`-extract`**

  Restore files from a pack run, or check them. See [`-help extract`](#extract-mode).

- **`-member string`**

  The file to restore or check: its key, exactly as recorded in the run manifest, the path it was packed from, or for an object read from S3 its `s3://` URL. A single "-" reads a list of files to restore from standard input, each named in any of those ways and separated by NUL. Without `-member`, `-o` restores every file, or those `-include` and `-exclude` select, and `-verify-only` checks every file in the run.

- **`-o string`**

  The path to write the file to. It must not already exist. A single "-" streams the file to standard output instead, which is the one destination that cannot check the file before writing it: see [`-help extract`](#extract-mode).

  When restoring many files, the directory to restore them under, which must exist.

- **`-restore string`**

  What to restore from a run made with `-since`: "source", the whole source as of the run, or "run", only what the run itself packed. Restoring many files from such a run requires one of them. See [`-help restore`](#restoring-from-a--since-run).

- **`-strip string`**

  When restoring many files, the leading path to leave off each one: a path, with or without its leading '/', or for objects read from S3 an `s3://<bucket>/<prefix>/` URL.

- **`-n`**

  When restoring many files, list what would be restored and write nothing.

- **`-overwrite`**

  When restoring many files, replace existing files that differ from the archived ones. Without it they are left alone and reported.

- **`-verify-only`**

  Read the file, or with no `-member` every file in the run, and check it against the run manifest's SHA-256 without writing it anywhere. Cannot be combined with `-o`.

- **`-volume-file string`**

  Read from a local copy of the file's volume instead of fetching it from the server. Requires `-member`.

### Which options go together

Some options are accepted only in one mode:

| Option | Accepted with |
| --- | --- |
| `-run-prefix` | `-pack` or `-extract` |
| `-tombstones`, `-skipped-ok`, `-patches`, `-journal`, `-resume`, `-run-id` | `-pack` |
| `-member`, `-o`, `-verify-only` | `-extract` |
| `-volume-file` | `-extract` with one `-member` |
| `-restore` | `-extract` with `-o` or `-member` |
| `-strip`, `-n`, `-overwrite` | `-extract`, restoring many files |
| `-include`, `-exclude` | `-source`, or `-extract`, restoring many files |
| `-since` | `-pack`, except with a list of `s3://` URLs |
| `-max-bytes` | `-pack` `-source` |
| `-source-profile`, `-source-disable-path-style`, `-preserve-source-tags`, `-min-size`, `-max-size`, `-newer`, `-older` | `-source`, or `-input-format` s3url or s3url-lines |

"Restoring many files" means `-extract` `-o` with no `-member`, or with `-member -`.

Some cannot be combined:

| This | Not with |
| --- | --- |
| `-pack` | `-extract`, `-key`, file names |
| `-extract` | `-key`, file names, a command after `--` |
| `-patches` | `-journal`, `-resume` |
| `-since` | `-patches`, `-tombstones` |
| `-verify-only` | `-o`, `-member -` |
| `-member -` | `-include`, `-exclude` |
| Reading from S3 (`-source` or an s3url input format) | `-extract`, `-tombstones`, `-patches`, a command after `--` |

## PACK MODE

With `-pack`, s3up reads a list of paths and writes the files into a few large tar volumes, then uploads a manifest that says what each volume holds:

```
<prefix>vol_000001.tar
<prefix>vol_000002.tar
...
<prefix>manifest.jsonl.gz
```

For example:

```
$ find /data/project -print0 |
    s3up -pack -bucket my-bucket -run-prefix project/2026-12-16/
```

The manifest is written only after every volume has been uploaded and verified, so a prefix without one is a run that did not finish. A run never overwrites: s3up refuses to start if any object already exists under `-run-prefix`, unless `-resume` is given.

Regular files, directories and symbolic links are packed, with their mode, modification time, owner and group. Links are kept as links and never followed. A directory in the list is packed as itself, without what it holds, so list its contents too, as find does. Devices, FIFOs and sockets are skipped. Hard links are not recognised: each name of a file is packed as a copy of it. ACLs and extended attributes are not kept.

A run is not a snapshot. Files are read one after another, so files that change during the run are captured at different moments, or skipped as "changed". Where the filesystem can take a snapshot, as ZFS, btrfs and LVM can, pack from the snapshot.

The same input gives the same volumes, whatever `-concurrent-objects` is.

### Listing the files

The list is separated by NUL characters, as find `-print0` writes it. A list with newlines in it and no NUL is refused before anything is packed, since it is most likely one path per line. An empty list is a valid run: s3up writes a manifest with no members and exits 0, so a script that expects files should check its list first.

The list can come from a command after `--` instead of standard input, and the manifest is then written only if the command exits 0:

```
$ s3up -pack -bucket my-bucket -run-prefix project/2026-12-16/ \
    -journal ~/.s3up/project \
    -- find /data/project -print0
```

A command that fails may have listed only part of what it was meant to, so s3up uploads the volumes of what it did list, writes no manifest, and exits 1. Correct the command and run it again with `-resume`: only what the first list missed is packed. find exits 1 for any directory it cannot read. To leave those out on purpose, say so in the command:

```
find /data/project \( -type d ! -readable -prune \) -o -print0
```

With GNU find, add `-ignore_readdir_race` for a tree that changes while it is listed. The command is started only once the prefix has been checked, and is stopped if the run fails.

### Names in a run

Each file, or member, is named by its path as listed, cleaned and without its leading '/', byte for byte. An absolute path is therefore kept whole, which records where the file came from. For shorter names, list relative paths and start s3up in the directory they are relative to:

```
$ cd /data && find project -print0 |
    s3up -pack -bucket my-bucket -run-prefix project/2026-12-16/
```

gives members such as project/a.dat rather than data/project/a.dat.

Any name can be packed, including one that is not valid UTF-8 or holds a tab or newline. s3up shows and records such a name as a key, in which those bytes are percent-encoded, and every '%' as %25. `-extract` finds a file by its path, its name or its key.

Each volume is an ordinary tar archive that any tar program can list or extract. The files in it are under `m/`. GNU tar warns that it does not know the extra records s3up adds; to silence that:

```
$ tar --warning=no-unknown-keyword -xf vol_000001.tar
```

FORMAT.md in the s3up source repository specifies the volumes and the manifest in full, for reading a run without s3up.

### Skipped files

A path that cannot be packed is skipped, and recorded in the manifest with a reason:

- missing: the path or object no longer exists
- not-regular: a device, FIFO or socket, a directory with no name of its own, such as ".", or a directory marker read from S3
- changed: the file changed between being listed and being packed. A directory's modification time, which moves whenever an entry is added, is not checked
- duplicate: an earlier path in the list has the same name
- error: the file could not be opened or read, or is too large to fit in `-max-part-id` parts of `-part-size`

Skipped files do not stop the run, but any "error" makes the exit status 1, or 0 with `-skipped-ok`. The last line of the log counts them by reason:

```
pack run b/p/ complete: 3 volumes, 812 members, 2 skipped (2 missing), 0 tombstones
pack run b/p/ is complete, but some inputs could not be read: ...
```

To add the files later, see [`-help patch`](#patch-runs).

### When a run fails

If a volume fails, as when a file changes while its data is being copied, s3up stops the run and writes no manifest. Volumes already uploaded stay where they are.

If the run had a `-journal`, carry it on with `-resume`: see [`-help resume`](#resuming-a-run). Otherwise start again with a new `-run-prefix`, or delete the old volumes first. On a bucket with versioning, as on Elm, deleting them leaves older versions behind, which take up space until they are removed.

### Recording deletions by hand

`-since` records what was deleted between two runs: see [`-help since`](#packing-what-changed). For runs made without it, `-tombstones` copies a list of deletions into a run's manifest, or, given an empty list of paths, into the manifest of a run of their own, under a prefix you choose. A tombstone names a file by its member key.

s3up writes tombstones but does not yet read them: `-extract` still returns a file that a later tombstone records as deleted.

### Packing what changed

Give a later run of local files `-since` and the earlier run's prefix, and list the files as before:

```
$ find /data/project -print0 | s3up -pack -bucket my-bucket \
    -run-prefix project/2027-01/ -since project/2026-12/
```

s3up compares every file with what the earlier run holds before it packs anything, and logs what it found:

```
compared the list with run my-bucket/project/2026-12/: 214 new or changed (3.1GiB), 98112 unchanged or carried, 6 of them with a new mode or owner, 41 deleted
```

What happens to each file depends on how it compares:

| File | What the new run does |
| --- | --- |
| New, or its size or modification time differs | Packs it |
| Unchanged | Records where its copy is |
| Only its mode or owner differs | Records the new mode and owner, and where its copy is |
| A directory or link that differs in any way | Packs it, which costs only a header |
| Not in the list, but still on disk | Records where its copy is, without comparing it |
| Not in the list, and cannot be looked up, as when permission is denied | Keeps the earlier copy's record |
| Not on disk any more | Records it as deleted |
| Listed, but skipped | Keeps the earlier copy's record, if there is one |

Nothing is deleted from the bucket. The new run's record of where every copy is, its baseline, lets `-extract` `-restore` source rebuild the whole tree as of any run: see [`-help restore`](#restoring-from-a--since-run). Keep every run that a later one builds on.

List files by the same paths the earlier run did, absolute or relative.

A file whose contents changed but whose size and modification time did not is not noticed, as with rsync. Extracting a volume with tar gives files the mode and owner they had when they were packed, not any later ones.

**A shorter list.** The list need not be complete, since s3up looks on disk for the files it leaves out, but an unlisted change is not seen. find `-newer`, for one, misses a file moved into the tree, since a move keeps its modification time. A file system's own record of changes is more reliable where there is one: Lustre changelogs, a Robinhood database, the GPFS policy engine, or zfs diff between two snapshots.

**A file system that is not mounted.** If none of the earlier files is found, s3up packs nothing and exits 1. If only one of several file systems is missing, its files are recorded as deleted, so check the count in the log. When a tree really has been replaced entirely, start again without `-since`.

**What to start from.** `-since` can name:

- any finished run of local files, whether or not it was made with `-since`
- a prefix above several runs, such as the shards of one s3up-slurm archive, to start from all of them together. Where some of those continue from others, the newest of each chain counts

The patches of a run count as part of it. s3up refuses to start if:

- a run beneath the prefix did not finish or cannot be read
- two runs hold different copies of a file
- it cannot tell which run is the newest

The list and the state of every file are held in memory, about 1.6GiB for each million files.

### Packing what changed in S3

This section is about objects read from S3; for local files, see Packing what changed above.

A run that lists a `-source` writes a baseline: a record of every object in the source, and of which run holds its copy. A later run given `-since` and the earlier run's prefix packs only what changed:

```
$ s3up -pack -bucket backup -run-prefix lab/2026-12-29/ \
    -source s3://lab-data/images/ -since lab/2026-12-22/
```

An object is packed if it is new, or its ETag or size differs. An object that is gone from the source is recorded as deleted. One that a change of `-include`, `-exclude` or another filter now leaves out keeps its record, and is not taken for deleted.

`-since` refuses a run that did not finish, a run of another source, and a run written before baselines. On Elm, a baseline that has been released to tape is staged first, as any other object is.

**Copying in stages.** `-max-bytes` limits the bytes of new and changed objects one run takes, for a copy too large to make at once. Give the first run `-max-bytes` alone, and each later one `-since` and `-max-bytes`. Each run carries on, in name order, from where the last one stopped, and takes at least one object, even one larger than the limit. Objects left for later keep their earlier records, if any, and are counted in the last line:

```
pack run b/p/ complete: 3 volumes, 812 members, 0 skipped, 0 tombstones, 2 deleted, 140 deferred (2.1TiB)
```

`-resume` carries on only an attempt with the same `-since` and `-max-bytes`.

### Resuming a run

A run can be carried on only if it was given `-journal`, a local directory in which s3up records what each volume holds:

```
$ find /data/project -print0 |
    s3up -pack -bucket my-bucket -run-id project-1 \
      -journal ~/.s3up/project-1 -run-prefix project/2026-12-16/
```

If the run does not finish, add `-resume`, with the same `-run-prefix`, `-journal`, `-run-id` and input:

```
$ find /data/project -print0 |
    s3up -pack -resume -bucket my-bucket -run-id project-1 \
      -journal ~/.s3up/project-1 -run-prefix project/2026-12-16/
```

s3up checks each finished volume against the journal and keeps it, packs what none of them holds into further volumes, and writes the manifest over all of them. A file the earlier attempt skipped is tried again. If nothing had been stored, the run is packed as usual. If it had already finished, s3up changes nothing and exits as that run did.

**A volume that was partly sent** is carried on where that is possible:

| What `-resume` finds | What it does |
| --- | --- |
| The server still has the upload | Carries on from the last part the server holds, without sending anything again |
| The file at that point has changed since | Goes back to an earlier part |
| The server no longer has the upload | Packs the volume again from its start |
| `-part-size` or `-checksum` differs | Packs the volume again from its start |

MinIO, including Elm, removes an incomplete upload after 24 hours by default, so resume within a day where you can.

**When `-resume` refuses.** It changes nothing, and names what is in the way, if:

- the prefix holds a volume the journal has no record of, or one that does not match its record
- the prefix holds any other object
- the journal is of a run with another `-run-id`, prefix or source
- `-since`, `-max-bytes` or `-preserve-source-tags` is not as it was

First check that `-journal` names the directory the earlier attempt used, and that the options are the same. If they are, delete the objects it names and run it again: what they held is packed anew.

Keep the journal somewhere that lasts as long as the run might need to be carried on. It is not needed once the run has finished. FORMAT.md describes the files in it.

### Patch runs

A patch run packs files an earlier run skipped, without sending that run's volumes again. `-patches` names the earlier run, and `-run-prefix` must be that run's prefix without its slash, followed by ".patch-N/":

```
$ find /data/project/late.dat -print0 |
    s3up -pack -bucket my-bucket \
      -patches project/2026-12-16/ \
      -run-prefix project/2026-12-16.patch-1/
```

The earlier run is never changed. It must have finished, and must not be a patch itself: number a second patch of the same run 2.

`-extract` on the earlier run's prefix finds the files in its patches too, and uses the newest copy of each. A patch may hold any files, not only the ones that were skipped, so it can also replace one.

A run read from S3 cannot be patched yet.

## READING FROM S3

`-source` lists a bucket or a prefix, and s3up reads the objects it finds in place of local files. Without `-pack`, each is copied to an object of its own; with `-pack`, they are packed into volumes.

`-input-format` s3url reads a list of `s3://` URLs from standard input instead, separated by NUL; "s3url-lines" takes one URL per line. Each URL's key is taken literally, with no percent-decoding. A list suits a one-off run of objects found some other way.

The source is read with `-source-profile`, or `-profile` if that is not given, and from that profile's `endpoint_url`, so a run can copy from one server to another. `AWS_ENDPOINT_URL` and `AWS_ENDPOINT_URL_S3` are used for the source only when its profile names no endpoint. The run logs where it reads from:

```
reading s3://lab-data/images/ from https://s3.example.edu
```

### Copying objects

```
$ s3up -bucket backup -key lab/ \
    -source s3://lab-data/images/ -source-profile lab

s3://lab-data/images/2026/a.tif -> key: lab/2026/a.tif
```

`-key` must be blank or a prefix ending in '/'. The new key is `-key` followed by the source key without the `-source` prefix, or, for a list of URLs, by the whole source key. Keys are joined as they are, never cleaned.

What a copy keeps of the source object:

- Kept: Content-Type, user metadata, Cache-Control, Content-Disposition, Content-Encoding, Content-Language and Expires
- Kept with `-preserve-source-tags`: tags
- Not kept: ACLs, the storage class and the last-modified time

s3up warns of an Expires that is not a date, and of user metadata the source says it cannot send, and copies the object without them.

An object that cannot be copied does not stop the others:

| Source object | What happens |
| --- | --- |
| Missing, changes while it is read, or fails a check | Not copied, and s3up exits 1 |
| Would be copied onto itself | Refused, and s3up exits 1 |
| A directory marker (its key ends in '/') | Not copied |
| Listed twice | Copied once |

Parts are buffered as standard input's are: see [`-help limits`](#buffer-space).

### Packing objects

```
$ s3up -pack -bucket backup -run-prefix lab/2026-12-22/ \
    -source s3://lab-data/images/ -source-profile lab
```

An object's name in the run is its bucket, a '/' and its key: `s3://lab-data/images/a.tif` is lab-data/images/a.tif. `-extract` finds it by that name or by its `s3://` URL. Each has mode 0644, no owner, and the object's last-modified time.

The headers and user metadata that a copy keeps are recorded in the manifest, and with `-preserve-source-tags` so are the tags. `-extract` writes to local disk and does not use them. A later `-since` run does not pack an object again when only these have changed.

An object that is missing or has changed since it was listed is skipped, as a local file would be: see [`-help pack`](#skipped-files). Directory markers are skipped as "not-regular", and an object inside the run's own `-run-prefix` as an "error". An object that changes while its data is being copied fails its volume.

### Choosing objects

`-include` and `-exclude` choose keys from a `-source` listing, matched against the key without the `-source` prefix. They follow rclone's filtering rules: the patterns are tried in the order given and the first that matches decides, and if any `-include` is given, a key that matches no pattern is left out. So exclusions go before the inclusions they narrow:

```
-exclude 'tmp/**' -include '*.tif'
```

| In a pattern | Matches |
| --- | --- |
| `*` | Anything within one path element |
| `**` | Anything, across '/' |
| `?` | One character other than '/' |
| `[a-z]`, `[!a-z]` | One character in, or not in, the class |
| `{a,b}` | Either alternative |
| `\c` | The character c itself |

A pattern that starts with '/' is matched from the start of the key, and such an `-include` also narrows the listing to that prefix. Any other pattern matches a whole number of trailing path elements, so `'*.tif'` matches a.tif and x/y/a.tif. To match everything below a directory, end the pattern in "`/**`".

`-min-size`, `-max-size`, `-newer` and `-older` choose by size and last-modified time, from a listing or a list of URLs. `-newer` includes the time given and `-older` does not, so two runs split at one instant neither overlap nor leave a gap. An object left out by a filter is not recorded as skipped.

### Checks on the source

Each object is read once, and only as it was when listed: a read fails if the object has changed. A read that breaks partway resumes from the byte reached, up to five times.

s3up trusts the source to serve an object's bytes, with one check. Where the server reports a `FULL_OBJECT` checksum for the object, s3up computes the same checksum over the bytes it read, and fails the object, or its volume, if they differ. A checksum of part checksums cannot be checked this way. An ETag is not reliably an MD5 of the object, so it is not compared.

## EXTRACT MODE

With `-extract`, s3up restores files from a pack run, or checks them. With `-member` it handles one file, reading only that file's bytes from its volume and checking them against the manifest's SHA-256:

```
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12-16/ \
    -member /data/project/notes.txt -o ./notes.txt
```

To restore many files, see [`-help restore`](#restoring-many-files); to check a whole run, see [`-help verify`](#checking-a-whole-run).

If the run has patches, they are searched too, newest first. A patch that did not finish, or was made for an earlier run at the same prefix, is reported and left out. Given a patch's own prefix, extract reads only that patch. A file that no run holds is reported with the reason it was skipped, if it was.

There are three things to do with the file:

- **`-o PATH`**

  The file is written to a temporary file beside PATH, and only if its checksum matches is it renamed into place. PATH's directory must exist, and an existing PATH is never replaced.

  Its modification time, mode and owner are restored as tar restores them:

  - Run as root, s3up restores the owner and group, by name where the name exists on this system and by number otherwise, and the mode exactly.
  - Run as anyone else, the file is yours, and its mode drops the setuid, setgid and sticky bits and is filtered through the umask.

  A mode or owner that cannot be restored is reported and does not fail the restore.

  A directory or symbolic link is created in the same way, without reading the volume. A directory's contents are not restored with it.

- **`-o -`**

  The file is streamed to standard output, for example

  ```
  s3up -extract ... -o - | sha256sum
  ```

  This is the only way s3up can write data before knowing that it is correct. If the checksum does not match, s3up can only say so afterwards and exit 1, by which time a program reading the pipe may have acted on bad bytes. A shell also discards the exit status of all but the last command in a pipeline, unless pipefail is set. Use `-o PATH` wherever that will do. s3up refuses to write a file to a terminal. For a file actually named "-", give `-o ./-`.

- **`-verify-only`**

  The file is read and checked, and written nowhere.

On Elm, reading from a volume that has been released to tape stages the whole volume first, so the first extract from a volume can take a long time. With `-volume-file` s3up reads a local copy of the volume instead.

### Restoring many files

With `-o` and no `-member`, s3up restores every file, directory and symbolic link of an archive under the directory `-o` names:

```
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12-16/ \
    -o /scratch/restored -strip /data/project
```

`-n` lists what would be restored, and how many volumes would be read, without writing anything.

- **Which runs**

  `-run-prefix` names a run, whose patches are included, or a prefix above several runs, such as the shards of one archive, which are restored together. Beneath such a prefix:

  - A run that did not finish is named, the others are restored, and the exit status is 1.
  - A run that stored nothing at all leaves nothing to find.
  - If unrelated runs hold different copies of a file that is to be restored, s3up says so and restores nothing.

- **Where files go**

  Each file goes under `-o` by its full path, and `-strip` leaves off a leading part of that path, in whole path components. If any file to be restored is not under `-strip`, s3up says so and restores nothing. The `-o` directory must exist and is never changed itself.

- **Which files**

  To restore only some files, either select them by pattern or list them:

  - **`-include, -exclude`**

    The patterns described under [`-help source`](#choosing-objects), matched against what is left of each path after `-strip`. With an `-include`, only what is under `-strip` is considered, so `-strip /data/project/sub -include '/a*'` picks from that directory of a larger archive.

  - **`-member -`**

    A list on standard input, separated by NUL, of files named in any way `-member` accepts. A directory in the list is restored as itself, without its contents. A name the archive does not hold is reported, and the rest are restored.

  A selection that takes nothing is an error. A directory created to hold a selected file gets the mode, owner and modification time the archive records for it, if any.

- **What is there already**

  Every file is checked before it is renamed into place.

  - A file with the archived size and, to the second, the archived modification time is kept without reading its contents, as is a link with the same target. Running an interrupted restore again therefore does only what is left.
  - Any other file or link is left alone and reported as FAIL, and the exit status is 1. With `-overwrite` it is replaced.
  - A directory is used as it is, and given its recorded mode, owner and modification time if it is one of those being restored.
  - A directory never replaces a file or link, and a file or link never replaces a directory, even with `-overwrite`.
  - A symbolic link where a directory should be is not followed. What belongs beneath it is reported and not restored.

  A link keeps its exact target, which can be outside `-o`. Object keys can hold names that no file can have, such as "..", or names that are both a file and a directory. Those files are given another name, which the output shows.

- **What it prints**

  Standard output has one line per entry, with a tab between fields:

  ```
  restored    <key>
  kept    <key>
  FAIL    <key>    <reason>
  ```

  with the path as a third field where it is not the file's own name, and "restore" in place of "restored" with `-n`. A failure affects only the files it touches: the rest are restored and the exit status is 1. Only a full file system or quota stops a restore early.

- **What it costs**

  Up to `-concurrent-objects` volumes are read at once, each once. Long stretches that hold nothing wanted are not fetched, though on Elm any read of a volume on tape stages all of it. The manifests are held in memory, about 1.5GiB for each million files they list, selected or not. Restore a very large archive a run at a time.

### Restoring from a -since run

A run made with `-since` packs only what is new or changed, and records which earlier run holds the copy of everything else. A restore of many files from one must therefore say which it means:

- **`-restore source`**

  The whole source as of the run, each file or object from the run that holds its copy. Those the source had lost by then are left out, and local files get the mode and owner they had by then.

- **`-restore run`**

  Only what the run itself packed.

For example, to restore the source as run 5 found it:

```
$ s3up -extract -bucket my-bucket -run-prefix lab/run-5/ \
    -restore source -o ./images -strip s3://lab-data/images/
```

For a run made without `-since`, `-restore` makes no difference.

**The newest state.** Given a prefix above several runs, `-restore` source uses the newest run of each chain, the one no other run continues from, and logs which. If the runs of one source do not form a single chain, as when two continue from the same run or one between them is missing, s3up names them and restores nothing. Name one run as `-run-prefix` instead.

**One file.** With `-member` and one name, no `-restore` is needed: if the run did not pack the file, s3up finds the run that did and logs which. `-restore` run keeps it from looking further. A file that the run found gone from the source is reported with the run that holds its last copy; name that run to restore it.

**What can be missing.** The run may not hold the newest copy of everything:

| Why it has no newer copy | What is restored | Counted in the log |
| --- | --- | --- |
| `-max-bytes` left it for a later run | The older copy, if any | Yes |
| It was skipped, as when it changed or could not be read | The older copy, if any | Yes |
| A change of filters left it out | The older copy | No |

None of these changes the exit status.

If an earlier run's manifest or copy is missing, the files affected are reported as FAIL and the rest are restored. So keep every run that a later one builds on.

### Checking a whole run

With `-verify-only` and no `-member`, s3up checks every file in the run, and then each volume as a whole. Each volume is read, and on Elm staged from tape, only once, however many files it holds, which costs far less than checking files one at a time.

```
$ s3up -extract -bucket my-bucket -run-prefix project/2026-12-16/ \
    -verify-only > check.txt
```

Standard output has one line per file, with a tab between fields, and standard error ends with a summary:

```
ok    <key>
FAIL    <key>    <reason>
```

The exit status is 1 if any file or volume failed.

The check covers what the run holds, and nothing else. A path the run skipped is not checked; the pack run's last log line counts those. Nor are the run's patches: check each patch by its own `-run-prefix`.

Up to `-concurrent-objects` volumes are read at once. A read that breaks is carried on from the byte it had reached, up to `-max-attempts` reads in all, and only from the same object.

## VERIFICATION

After each upload s3up fetches the object's attributes and compares them with its own calculations:

- the object's size
- the object's checksum: the full checksum for a single-part upload or with CRC64NVME, and otherwise the checksum of the part checksums
- for a multipart upload, the size and checksum of every part

A mismatch fails the object, and so does a server that reports neither a size nor a checksum. Failed objects are not listed in the `-manifest` output.

Some servers report a size but no checksums, or not those of every part. The upload is not failed, because the server already checked each request's checksum when it accepted the bytes, but s3up says that only the size was compared:

```
warning: bucket/key: server reported SHA256 checksums for
only 1000 of 4000 parts, verified size only
```

A file that shrinks while it is being read fails the object.

## BUFFER SPACE

Anything s3up cannot read twice, which is standard input, the output of a command after `--`, and each tar volume in pack mode, is buffered a part at a time before it is sent: in temporary files, or in memory with `-use-memory`. To decide between a single PutObject and a multipart upload, s3up also reads one part ahead, so one more part than is being uploaded can be buffered at once. The space a run needs is therefore

```
-concurrent-objects x (-concurrent-parts + 1) x -part-size
```

With the defaults that is

```
1 x (1 + 1) x 5GiB = 10GiB
```

and at `-concurrent-objects` 2 `-concurrent-parts` 10 it is

```
2 x (10 + 1) x 5GiB = 110GiB
```

A file upload named by a glob is read directly and buffers nothing. Packing objects from S3 also holds small objects in memory, up to 256MiB of them. Lowering `-part-size` lowers the space needed, at the cost of more parts per object.

If the temporary directory is too small the upload fails with "no space left on device", any multipart upload is aborted, and the exit status is 1. Each part file is removed as soon as its part has been uploaded, so a part file left behind means s3up was killed rather than that it exited.

## CONCURRENCY LIMITS

Many S3 services cap how many requests one user may have in flight, and answer Status 503 (Service Unavailable) past the cap. s3up rides those out: a request is attempted `-max-attempts` times, waiting longer after each refusal up to `-max-backoff`, and only then fails. A failed request fails its object, and in pack mode a failed object stops the run.

Retrying is a cushion, not a budget. The number of requests s3up holds in flight is

```
-concurrent-objects x -concurrent-parts
```

plus one brief request per object to create the upload, one to complete it, and one to fetch the attributes that s3up checks. If that total sits at or above the cap, the run will keep meeting refusals no matter how high `-max-attempts` goes, and the fix is to lower the concurrency rather than to raise the attempts.

Running several copies of s3up at once shares one cap between them, because the limit follows the user and not the process. Two runs at `-concurrent-parts` 4 ask for as much as one run at 8.

Within a run the wait is bounded, but it is not free: it is spent from the same wall clock as `-upload-part-timeout`, so raising `-max-attempts` against a low timeout can fail an object for timing out rather than for being refused.

## MANIFESTS

The `-manifest` formats are:

| Format | What it prints for each object |
| --- | --- |
| `md5` | The MD5 checksum in hex, as md5sum prints |
| `checksum` | The `-checksum` algorithm's checksum in hex, as sha1sum or sha256sum print |
| `aws` | The checksum the server reports, in base64 |
| `etag` | The ETag the server reports |
| `json` | Full details, as described below |

Apart from json, each line has the form

```
<value>  <bucket>/<key>
```

For a multipart object, the checksum the server reports is a checksum of the part checksums, and differs from the "checksum" value. With CRC64NVME it covers the whole object, and is the "checksum" value in base64. Checksums of part checksums are described in the AWS documentation:

```
Using part-level checksums for multipart uploads
https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html#large-object-checksums
```

The "md5" and "checksum" formats follow the layout of md5sum and sha1sum:

```
$ s3up -bucket my-bucket -manifest md5 '*.dat'
0386a9abe1d45fedae59fc3381506533  my-bucket/a-a-100MB.dat
10b41d719cc4a3e5e3228858ea84d533  my-bucket/a-a-200MB.dat
061fa237522bd2200ed14453ddfa6c86  my-bucket/a-a-500MB.dat

$ s3up -bucket my-bucket -checksum SHA1 -manifest checksum '*.dat'
7bc7c147b691b55b4bc05ae3a40fa3bcc274e3fd  my-bucket/a-a-100MB.dat
481eb555e10d651a84abf64c76e558deab947fae  my-bucket/a-a-200MB.dat
5698313d0c7e27c16270c08fb250d544a14aa8b4  my-bucket/a-a-500MB.dat
```

The second column is `<bucket>/<key>`, not a local path, so md5sum `-c` cannot check such a list as it stands. To check local copies, rewrite the second column to the local file names first, or compare the checksums with those md5sum prints for the local files.

When a json manifest is requested s3up produces a JSON array. Each record in the array corresponds to an uploaded object and contains metadata calculated by s3up followed by metadata fetched from the server (the ObjectAttributes object). A sample record:

```
{
    "Bucket": "my-bucket",
    "Key": "500GB-in-large-files/a/y/a-y-500MB.dat",
    "Completed": true,
    "Aborted": false,
    "FullChecksums": {
        "ChecksumMD5": {
            "Hex": "77faeaf43e9e70ec067f7927d3e53424",
            "Base64": "d/rq9D6ecOwGf3kn0+U0JA=="
        },
        "ChecksumSHA256": {
            "Hex": "a8c8f8906df45d5311bdcb7168541f960d8c8fcda6c12e144e7d1240405dc9cb",
            "Base64": "qMj4kG30XVMRvctxaFQflg2Mj82mwS4UTn0SQEBdycs="
        }
    },
    "ObjectChecksum": {
        "ChecksumSHA256": {
            "Hex": "a8c8f8906df45d5311bdcb7168541f960d8c8fcda6c12e144e7d1240405dc9cb",
            "Base64": "qMj4kG30XVMRvctxaFQflg2Mj82mwS4UTn0SQEBdycs="
        }
    },
    "ObjectAttributes": {
        "LastModified": "2024-08-28T19:12:51Z",
        "ETag": "77faeaf43e9e70ec067f7927d3e53424",
        "Checksum": {
            "ChecksumSHA256": {
                "Hex": "a8c8f8906df45d5311bdcb7168541f960d8c8fcda6c12e144e7d1240405dc9cb",
                "Base64": "qMj4kG30XVMRvctxaFQflg2Mj82mwS4UTn0SQEBdycs="
            }
        },
        "ObjectParts": {
            "IsTruncated": false,
            "TotalPartsCount": 1,
            "Parts": [
                {
                    "PartNumber": 1,
                    "Size": 500000000,
                    "ChecksumMD5": {
                        "Hex": "77faeaf43e9e70ec067f7927d3e53424",
                        "Base64": "d/rq9D6ecOwGf3kn0+U0JA=="
                    }
                }
            ]
        }
    }
}
```

If errors were encountered they are listed in an additional Errors field, whose outline is:

```
"Errors": {
    "PutObjectError": "<error>",
    "UploadPartErrors": [
        {
            "PartNumber": 1,
            "Error": "<error>"
        }
    ],
    "CompleteMultipartUploadError": "<error>",
    "AbortMultipartUploadError": "<error>",
    "GetObjectAttributesError": "<error>"
}
```

## EXIT STATUS

| Status | Meaning |
| --- | --- |
| 0 | The command did what it was asked, and checked the result |
| 1 | Something failed, or the run was interrupted |
| 2 | The options were invalid |

What 0 means for each command:

| Command | Exits 0 when |
| --- | --- |
| Upload | Every object was uploaded and verified |
| `-pack` | The run manifest was written, and no input was skipped as "error" |
| `-pack` `-skipped-ok` | The run manifest was written, whatever was skipped |
| `-pack` `-resume`, on a run that had already finished | That run ended with 0; the `-skipped-ok` given now applies |
| `-extract` with one `-member` | The file was restored, or with `-verify-only` checked, and its checksum matched |
| `-extract` `-verify-only` with no `-member` | Every file and every volume in the run checked out |
| `-extract` `-o`, restoring many files | Every file was restored or was already there |

Inputs that `-pack` skips for any reason but "error" do not change the status.

The status is 1 when:

- an object failed, was aborted or could not be verified
- an input could not be read, except with `-pack` `-skipped-ok`
- a command after `--` could not be started, or did not exit 0
- `-resume` refused the prefix
- the file to extract was not found, or did not match its checksum
- in a check of a whole run, any file or volume failed
- restoring many files, any of them was not restored, or part of the archive could not be used
- the run was interrupted

## SIGNALS

The first interrupt (SIGINT, usually Ctrl-C, or SIGTERM) stops new work and aborts incomplete multipart uploads, except, with `-pack` `-journal`, those `-resume` can carry on. A second interrupt stops the aborts.

A command after `--` is sent SIGTERM on the first interrupt, and killed if it is still running 30 seconds later. Under a batch scheduler, start s3up with exec so that it is the job's process and receives the scheduler's SIGTERM itself; a command after `--` then stops with it, which a pipeline cannot arrange.

**Incomplete uploads** take up space on the server until they are removed. They are left by:

- a second interrupt
- `-leave-parts-on-error`
- a `-journal` run that stops
- a run that is killed outright, as by a batch scheduler at the end of a job's time limit

How they are removed depends on the server:

- MinIO, including Elm, removes them after 24 hours by default (its `stale_uploads_expiry` setting).
- AWS S3 keeps them, charging for the parts, until they are aborted. A bucket lifecycle rule with AbortIncompleteMultipartUpload does that.
- To remove them by hand, list them with ListMultipartUploads and abort them.

## ENVIRONMENT

s3up loads the shared AWS configuration the way the AWS command line tools do, so the variables they read apply here too. The ones most often needed are:

- **`AWS_PROFILE`**

  The profile to use when `-profile` is not given.

- **`AWS_CONFIG_FILE, AWS_SHARED_CREDENTIALS_FILE`**

  Other locations for the two files described below.

- **`AWS_ENDPOINT_URL`**

  The server to connect to. When set it takes precedence over a profile's `endpoint_url`.

- **`PAGER`**

  The command to show the help with, such as `less`, when it goes to a terminal.

- **`TMPDIR`**

  The directory for temporary files when `-use-temp-dir` is not given. If unset, /tmp is used.

s3up has no server address of its own. Without an `endpoint_url` in the profile or `AWS_ENDPOINT_URL` it connects to Amazon S3.

## FILES

- **`~/.aws/config`**

  Profiles, each naming the server to connect to. For example:

  ```
  [profile my-s3]
  endpoint_url = https://s3.example.edu:9000
  ```

- **`~/.aws/credentials`**

  The access key for each profile:

  ```
  [my-s3]
  aws_access_key_id = ...
  aws_secret_access_key = ...
  ```

  Keeping the key in this file rather than in environment variables keeps it out of scripts and batch job settings.

- **`<temporary directory>/*.s3up`**

  Part files buffered while uploading a stream or a volume, each removed once its part is uploaded.

- **`<directory of the restored file>/.s3up-extract-*`**

  The temporary file an extract writes before renaming it into place, removed if the member cannot be restored. One left behind means s3up was killed, and can be removed.

## TROUBLESHOOTING

- **Requests keep failing with Status 503 (Service Unavailable)**

  The run asks for more concurrent requests than the server allows one user, counting every copy of s3up running as that user. Lower `-concurrent-parts` or `-concurrent-objects`; see [`-help limits`](#concurrency-limits).

- **"no space left on device"**

  The temporary directory cannot hold the buffered parts. Give `-use-temp-dir` a larger directory, or lower `-part-size` or the concurrency; see [`-help limits`](#buffer-space).

- **Pack refuses to start because the prefix already holds objects**

  Every run needs a prefix of its own. Choose a new `-run-prefix`, carry the earlier run on with `-resume`, or remove the old objects first.

- **Part files are left in the temporary directory**

  s3up was killed before it could clean up. Remove the `*.s3up` files, and abort any incomplete uploads as described under [`-help status`](#signals).
