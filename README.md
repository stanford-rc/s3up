# s3up

s3up uploads files to S3 storage and checks that they arrived intact. It can also pack a tree of many small files into a few large tar volumes, and restore or check any of them later.

## Common commands

Upload files, or a whole directory:

```
s3up -bucket <bucket> -key <prefix>/ '*.dat'
s3up -bucket <bucket> -key <prefix>/ -recursive <directory>
```

Upload a command's output, only if the command succeeds:

```
s3up -bucket <bucket> -key <name> -- <command> [ <arg> ... ]
```

Copy objects from another bucket or server:

```
s3up -bucket <bucket> -key <prefix>/ -source s3://<bucket>/<prefix>/
```

Pack a directory of many files, then check every one of them:

```
find <directory> -print0 | s3up -pack -bucket <bucket> -run-prefix <run>/
s3up -extract -bucket <bucket> -run-prefix <run>/ -verify-only
```

Restore one packed file, or all of them:

```
s3up -extract -bucket <bucket> -run-prefix <run>/ -member <path> -o <file>
s3up -extract -bucket <bucket> -run-prefix <run>/ -o <directory>
```

## Common options

| Option | Meaning |
| --- | --- |
| `-profile <name>` | The AWS profile that names the server and credentials |
| `-manifest md5` | Print each object's MD5 checksum; also `checksum`, `json` and others |
| `-concurrent-parts <n>` | Upload this many parts of an object at once |
| `-use-temp-dir <dir>` | Where to buffer data; the defaults need 10GiB for a pack or a stream |

## More help

`s3up -help <topic>` prints more about one subject, through `$PAGER` if that is set:

| Topic | What it covers |
| --- | --- |
| `guide` | Common jobs, step by step: the place to start |
| `usage` | Every form of the command, and how s3up works |
| `options` | Every option, and which ones go together |
| `naming` | How objects are named |
| `pack` | Packing many files into tar volumes |
| `source` | Copying or packing objects read from S3 |
| `since` | Packing only what changed since an earlier run |
| `resume` | Carrying on a pack run that did not finish |
| `patch` | Adding files that a pack run skipped |
| `extract` | Restoring or checking one packed file |
| `restore` | Restoring many files, or everything |
| `verify` | How uploads are checked, and checking a whole run |
| `manifests` | The lists of checksums s3up prints |
| `limits` | Temporary space, and how many requests to make at once |
| `config` | Profiles, credentials and environment variables |
| `status` | Exit status, and what an interrupt does |
| `trouble` | Common problems |
| `terms` | What bucket, key, volume and other words mean |
| `all` | All of the above but the guide |

## Installing

s3up is built with Go, of the version named in `go.mod` or a later one:

```
$ go install github.com/stanford-rc/s3up@latest
```

This puts `s3up` in `~/go/bin`, or where `GOBIN` says. For `s3up-slurm`, install `github.com/stanford-rc/s3up/cmd/s3up-slurm@latest` too.

To build from a checkout instead:

```
$ git clone https://github.com/stanford-rc/s3up
$ cd s3up
$ go build
```

To build for another system, set `GOOS` and `GOARCH`; `go tool dist list` shows the valid combinations.

s3up finds the server and your credentials in an AWS profile. In `~/.aws/config`:

```
[profile my-s3]
endpoint_url = https://s3.example.edu:9000
```

and in `~/.aws/credentials`:

```
[my-s3]
aws_access_key_id = ...
aws_secret_access_key = ...
```

Then give `-profile my-s3`, or set `AWS_PROFILE`. Without an `endpoint_url`, s3up connects to Amazon S3.

## Documents

- [GUIDE.md](GUIDE.md) goes through the common jobs step by step.
- [REFERENCE.md](REFERENCE.md) is the full reference, the text of `s3up -help all`.
- [SLURM.md](SLURM.md) describes running s3up on a cluster, and `s3up-slurm`, which prepares and tracks the jobs.
- [FORMAT.md](FORMAT.md) specifies what a pack run stores, for reading one without s3up.
- [CHANGES.md](CHANGES.md) lists what changed in each version.
