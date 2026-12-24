# s3up pack run format

This document specifies the objects that `s3up -pack` writes, so that a pack run can be read, checked and restored without s3up. It describes manifest format 1. Fields that only a run read from S3 fills in are absent, or null, in a run of local files.

## Objects in a run

A run occupies one prefix, ending in `/`, which it does not share with anything else. It consists of:

| Key | Contents |
| --- | --- |
| `<prefix>vol_000001.tar`, `vol_000002.tar`, ... | Tar volumes, numbered from 1 with six digits |
| `<prefix>manifest.jsonl.gz` | The run manifest |
| `<prefix>baseline.jsonl.gz` | For a run that listed a source prefix, or packed local files since an earlier run, the baseline: see below |
| `<prefix>deleted.jsonl.gz` | For the same runs, the deletions it found: see below |

The baseline and deletions are written after the volumes and before the manifest. The manifest is written last, after every volume has been uploaded and verified. **A prefix without a manifest is an incomplete run.** Its volumes may be valid, but nothing records what they are meant to hold.

A volume number may be missing from the sequence when a run was resumed. The manifest's volume records, not the numbering, define the run's volumes.

## Volumes

Each volume is a standalone POSIX tar archive in PAX format (POSIX.1-2001), readable by GNU tar, bsdtar or any other PAX reader. It contains regular files, directories and symbolic links. A directory or link is a header with no data. Hard links are not recorded as such: each name of a file is packed as a copy of it. Each member has:

- **A name** of the form `m/<name>`, where `<name>` is the member's name described below, adjusted where necessary to be safe to extract:
  - an empty, `.` or `..` path component is replaced by `~s3up-empty`, `~s3up-dot` or `~s3up-dotdot`;
  - a component longer than 255 bytes is shortened to its first bytes, cut at a UTF-8 character boundary, followed by `~s3up-` and the first 16 hexadecimal digits of the SHA-256 of the whole component, at most 255 bytes in all;
  - where two members would have the same name, or a file and a directory would, the later member's conflicting component gets the suffix `~s3up<N>`, shortened first where needed to keep it within 255 bytes.

  A directory's name ends in `/`. A directory may share its name with a directory that earlier members' names already imply, but not with a file. The member record's `tar_name` gives the result. A name or link target that is not valid UTF-8 is written as its exact bytes, with the PAX record `hdrcharset=BINARY`.
- **The file's mode**, including the setuid, setgid and sticky bits, its modification time, and its owner and group by number and by name. A symbolic link's mode is whatever the system reports for the link itself, `0777` on Linux.
- **For a symbolic link, its target**, exactly as the link holds it. Links are recorded, never followed.
- **Three s3up PAX records**, which other tar readers ignore, with a warning in GNU tar's case:

  | Record | Value |
  | --- | --- |
  | `S3UP.key` | The member's key |
  | `S3UP.mtime` | The modification time, RFC 3339 with nanoseconds, UTC |
  | `S3UP.size` | The size in bytes, as a decimal string, `0` for a directory or link |

The member's data follows its header and is padded to a multiple of 512 bytes, as tar requires. The volume ends with the standard two 512-byte zero blocks.

## The manifest

The manifest is gzip-compressed text: one JSON object per line, each terminated by a newline. Strings are UTF-8, and HTML characters are not escaped. Every record has a `type` field.

Records appear in this order:

1. one `run` record;
2. for each volume in order, its `member` and `skipped` records in input order, followed by its `volume` record;
3. `skipped` records for inputs that never reached a volume;
4. `tombstone` records.

A reader should refuse a manifest whose first line is not a `run` record, which has more than one, or whose `format` it does not know. It should also refuse a record type it does not know.

### Names, keys and exact bytes

A member is identified by its **name**. For a local file this is the exact bytes of the path it was packed from, cleaned as by Go's `filepath.Clean`, with any leading `/` removed. A name may contain any byte except NUL.

For an object read from S3, the name is the bucket, a `/`, and the object's key exactly as the server lists it, with nothing cleaned or decoded: `s3://data/a//b/../c` is the member named `data/a//b/../c`. A key ending in `/` is a directory marker and is skipped as `not-regular`. Such a name can be longer than an S3 key may be, since the bucket is added, and member keys are not limited in length.

A member is looked up by its **key**, a readable label for its name:

- If the name is valid UTF-8 and contains no control characters, the key is the name.
- Otherwise the key is the name with each byte of an invalid UTF-8 sequence, and each control character, percent-encoded as `%XX`, and every literal `%` encoded as `%25`. Decoding the key's percent escapes gives back the name.
- Keys are unique across a run and its patches. Where a name's key is already taken by a different name, the suffix `~s3up<N>` is added, with N counting from 1. Such a key no longer decodes to the name. A patch's copy of a name keeps the key that an earlier run gave it.

JSON strings cannot hold arbitrary bytes. Wherever a field's text is not the exact value, the exact bytes are given base64-encoded (standard alphabet, with padding) in a companion field:

| Field | Companion | Present when |
| --- | --- | --- |
| `key` (member or skipped) | `name_b64` | The key is not the name |
| `tar_name` | `tar_name_b64` | The tar name is not valid UTF-8 |
| `path` (skipped) | `path_b64` | The path is not valid UTF-8 |
| `target` (member) | `target_b64` | The link target is not valid UTF-8 |

Where `tar_name`, `path` or `target` is not valid UTF-8, its text form has each invalid byte percent-encoded, for display only. Always prefer the companion field when it is present.

### `run`

| Field | Type | Meaning |
| --- | --- | --- |
| `format` | integer | The manifest format, `1` |
| `source` | string | Where a run read from S3 found its inputs: the `s3://` URL of the bucket or prefix it listed, or `s3url` for a list of object URLs. Absent for a run of local files |
| `source_tags_read` | boolean | `true` if the run read the tags of every object it packed. Absent otherwise, and then nothing records whether they had any |
| `bucket` | string | The bucket the run was written to |
| `prefix` | string | The run's prefix |
| `started`, `completed` | string | RFC 3339 times, UTC |
| `volume_size` | integer | The volume size limit, in bytes |
| `part_size` | integer | The multipart part size, in bytes |
| `volumes`, `members`, `skipped`, `tombstones` | integer | Record counts |
| `patches` | string | For a patch run, the base run's prefix; otherwise absent |
| `base_manifest_sha256` | string | For a patch run, the SHA-256 of the base run's manifest object, in hexadecimal |
| `run_id` | string | The caller's name for the run, if given |
| `resumed_volumes` | integer | The number of volumes kept from an earlier attempt, if any |
| `baseline_sha256`, `deleted_sha256` | string | For a run that wrote them, the SHA-256 of its baseline and deletions objects, in hexadecimal |
| `baseline`, `deleted` | integer | The number of records in each, if not 0 |
| `since` | string | The prefix of the earlier run this run started from, if any |
| `since_runs` | array of strings | For a run of local files whose `since` is a prefix above several runs, the prefixes of the runs it started from |
| `max_bytes` | integer | The run's byte budget, if it had one |
| `deferred`, `deferred_bytes` | integer | The number and total size of new or changed objects the budget left for a later run, if any |
| `cursor` | string | The name of the first of those, where the next run's budget starts, as a key label |
| `cursor_b64` | string | The exact name, base64, where the label is not the name |

### `member`

| Field | Type | Meaning |
| --- | --- | --- |
| `key` | string | The member's key |
| `name_b64` | string | The member's name, when it is not the key |
| `kind` | string | `dir` for a directory, `symlink` for a symbolic link; absent for a regular file |
| `target` | string | For a symbolic link, its target |
| `target_b64` | string | The exact target, when it is not valid UTF-8 |
| `mtime` | string | The modification time, RFC 3339 with nanoseconds, UTC |
| `size` | integer | The size in bytes |
| `sha256` | string | The SHA-256 of the member's data, in lowercase hexadecimal |
| `volume` | string | The key of the volume object holding it |
| `offset` | integer | The byte offset of the member's data within the volume |
| `tar_name` | string | The member's name in the volume |
| `tar_name_b64` | string | The exact tar name, when it is not valid UTF-8 |
| `mode` | string | The permission bits in octal, such as `"0644"` or `"4755"` |
| `uid`, `gid` | integer | The owner and group by number |
| `user`, `group` | string | The owner and group by name, where known when the run was packed |
| `source_etag` | string | For an object read from S3, the ETag it had when listed, without quotes. Every byte packed was read from that ETag: a read pinned to it fails if the object changes |
| `version_id` | string | For an object read from a versioned bucket, the version that was read |
| `source_checksum` | string | For an object read from S3, the checksum algorithm, such as `SHA256`, whose `FULL_OBJECT` value the server reported and the bytes read were found to match. Absent when the server reported none, or only a checksum of part checksums, which s3up does not check |
| `source_headers` | object | For an object read from S3, the headers its source stored with it, by lower-case name: `content-type`, `cache-control`, `content-disposition`, `content-encoding`, `content-language`, `expires`, and each user metadata entry as `x-amz-meta-<name>`. Values are strings, as the server sent them. One the object did not have is left out |
| `source_headers_b64` | object | Those whose values are not valid UTF-8, base64, in place of `source_headers` |
| `source_tags` | object | For an object read from S3 by a run whose `source_tags_read` is true, its tags, each value a string. Absent if it had none |

The member's data is the `size` bytes of `volume` starting at `offset`. Its SHA-256 must equal `sha256`.

A directory or link has no data. Its `size` is `0`, its `sha256` is the SHA-256 of no bytes, `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`, and its `offset` is where its data would begin, just after its header. So a reader that checks every member's bytes checks these too, without a special case. To restore one, create the directory, or the link to `target`, and give it the `mode`, owner and `mtime` the record holds. A link takes only the owner and `mtime`, since its own mode is not used and setting a mode on a link changes its target instead.

For a run of local files, `version_id` and `source_etag` are always null.

An object read from S3 has mode `0644`, no `uid`, `gid`, `user` or `group`, and its last-modified time as `mtime`. `sha256` is the hash of the bytes s3up read. s3up trusts the server to serve the object's bytes: apart from a `FULL_OBJECT` checksum, recorded in `source_checksum`, nothing checks them against the source. An ETag is not a reliable MD5 of an object, so it is recorded but not compared.

`source_headers` and `source_tags` are recorded only here, not in the volume. They describe the object when it was packed: a run given `-since` compares only ETag and size, so an object whose headers or tags alone changed is not packed again. An `aws-chunked` content encoding, which describes how an upload was sent, is left out. ACLs are not recorded.

### `volume`

| Field | Type | Meaning |
| --- | --- | --- |
| `key` | string | The volume object's key |
| `size` | integer | The object's size in bytes |
| `sha256` | string | The SHA-256 of the whole object, in lowercase hexadecimal |
| `members` | integer | The number of members it holds |
| `checksum_algorithm` | string | The S3 checksum algorithm used to upload it, such as `SHA256` |
| `checksum` | string | The checksum the server reports for the object under that algorithm, base64. For a multipart object this is a checksum of the part checksums, and depends on the part size |
| `etag` | string | The ETag the server reports |

### `skipped`

An input that did not become a member.

| Field | Type | Meaning |
| --- | --- | --- |
| `key` | string | The key it would have had, before any `~s3up<N>` suffix; absent if its path could not be made into a name |
| `name_b64` | string | Its name, when that is not the key |
| `path` | string | The path as given, or for an object read from S3 its `s3://` URL |
| `path_b64` | string | The exact path, when it is not valid UTF-8 |
| `reason` | string | One of the reasons below |
| `detail` | string | An error message, if any |
| `volume` | string | The volume being built when it was skipped, if any |

| Reason | Meaning |
| --- | --- |
| `missing` | The path or object no longer existed |
| `not-regular` | The path was a device, FIFO or socket, or a directory with no name of its own such as `.`, or the object was a directory marker |
| `changed` | A file's size or modification time changed between planning and packing, a directory or link became another kind of file, a link's target changed, or the object's ETag did. A directory's other changes, such as its modification time, are not checked: it is packed as planned |
| `duplicate` | An earlier input had the same name |
| `error` | The file could not be opened or read, could not be given a key, or was too large for the part limit; or a listed URL could not be looked up, or lay inside the run's own prefix |

### `tombstone`

A record, supplied by the caller, that a file was deleted.

| Field | Type | Meaning |
| --- | --- | --- |
| `key` | string | The key of the deleted file |
| `deleted` | string | When it was deleted, RFC 3339 |

## Baseline and deletions

A run that lists a source prefix records what it took the source to hold, so that a later run can pack only what changed. A run of local files does so when it is itself given `-since`; for one that is not, its manifest and its patches' already say all it knows. Both objects are gzip-compressed JSON lines, one record per object, sorted by the object's member name in byte order. Neither has a `type` field.

A `baseline.jsonl.gz` record:

| Field | Type | Meaning |
| --- | --- | --- |
| `key` | string | The key of the member that holds the object's copy |
| `name_b64` | string | The object's member name, base64, when it is not `key` |
| `etag` | string | The object's ETag when that copy was read, without quotes |
| `size` | integer | Its size in bytes |
| `mtime` | string | Its last-modified time, RFC 3339 |
| `version_id` | string | The version read, in a versioned bucket |
| `run` | string | The prefix of the run, in the same bucket, that holds the copy; for local files it may be a patch run |
| `kind`, `target`, `target_b64` | string | For a local directory or link, as in a `member` record |
| `mode`, `uid`, `gid`, `user`, `group` | | For local files, as in a `member` record, but as of the run whose baseline it is |

For local files `etag` is empty, and `mtime` is the file's modification time.

**The mode and owner in a baseline can differ from those in the member record and the tar header.** When only a file's mode or owner has changed, s3up does not pack the file again: the new baseline gives the new values and names the same copy. Restoring through the baseline should apply the baseline's values. Extracting a volume with `tar` gives the ones the file had when it was packed.

The copy is the member `key` in the run at `run`, which is not always the run whose baseline it is: a run carries forward the records of objects it did not pack itself. A baseline lists every object its run took to exist, not only those the run packed.

A `deleted.jsonl.gz` record has the fields of the baseline record the object last had, so `run` names the run holding its last copy, and one more:

| Field | Type | Meaning |
| --- | --- | --- |
| `detected` | string | When the run that found the object gone started, RFC 3339 |

A run of a source prefix given `-since` builds its baseline from the earlier run's. Its listing and the earlier baseline are compared by name:

- An object in both whose ETag and size are unchanged is carried: its record is copied as it was.
- An object in both that the filters now leave out is carried as well. A change of filters is not a change in the source.
- An object in both with another ETag or size, or in the listing only, is a candidate if the filters take it.
- An object in the earlier baseline only is deleted if it lies under the prefix the run listed, and carried otherwise.

A candidate the run packed gets a record naming this run. A candidate it skipped, or that `-max-bytes` deferred, keeps the record it had, if any. Directory markers are never in a baseline.

With `-max-bytes`, candidates are taken in name order starting at the earlier run's `cursor`, wrapping round to the start, until the next would take the total size past the budget. At least one is always taken, so an object larger than the whole budget is taken alone. The first candidate left out becomes the run's `cursor`.

A run of local files given `-since` starts from the state the earlier run left: its baseline if it has one, and otherwise its members, with the members of its patches taking the place of either. Where `since_runs` is given, the states of those runs are combined. Each file is then:

- packed, if it is new, its size or modification time differs, or it is a directory or link that differs in any way;
- carried with its new mode and owner, if only those differ;
- carried as it was, if it is unchanged, was skipped, or was not listed but is still on disk;
- recorded as deleted, if it is not on disk.

To rebuild the source as of a run:

1. Read the run's `baseline.jsonl.gz`, and check its SHA-256 against `baseline_sha256` in the run record.
2. For each record, read the manifest of the run at `run` and find the member with the same `key`. Its `size`, `mtime` and `source_etag` equal the record's, a null `source_etag` matching an empty `etag`.
3. Restore that member from the volume its own record names, with the record's `mode` and owner if it has them.
4. If the run has patch runs, use their members in place of any of the same name.

An object whose newest version the run deferred or skipped is restored in the older version the baseline names, or is absent if there is none. The run record's `deferred` counts the deferred ones, and the manifest's `skipped` records name the others.

## Patch runs

A patch run adds members to an earlier run, its base, without changing it. Its prefix is the base's prefix without the trailing `/`, followed by `.patch-N/`, with N counting from 1. Its `run` record gives the base's prefix in `patches` and the base manifest's SHA-256 in `base_manifest_sha256`.

To find a member by key or name in a run that has patches:

1. List the keys beginning with the base's prefix without its `/`, followed by `.patch-`.
2. Consider each patch with a manifest, highest N first. Use a patch only if its `patches` equals the base's prefix and its `base_manifest_sha256` equals the SHA-256 of the base's current manifest object. Any other patch belongs to a different run, or to an earlier run at the same prefix.
3. Take the member from the first patch that holds it, or else from the base.

Within one manifest, if a key appears more than once, the last record is the one that counts.

## Journal records

`-journal` writes a record per volume outside the bucket, named `vol_NNNNNN.tar.jsonl.gz`. Each is a manifest in this format holding the `run` record and that one volume's records. These are working files for `-resume`, not part of the archive. A journal's run record also carries `since` and `max_bytes`, and `-resume` carries on only an attempt with the same ones.

### Upload files

While a volume's multipart upload is under way, `-journal` also describes it in `vol_NNNNNN.tar.upload.jsonl`, plain JSON lines appended and synced one at a time, so that `-resume` can carry the upload on rather than pack the volume again. The file is removed once its volume is committed, or once `-resume` has aborted the upload. It is the run's scratch: its layout may change between releases of s3up, and nothing outside s3up should depend on it.

The first line names the upload:

| Field | Meaning |
| --- | --- |
| `type` | `"upload"` |
| `format`, `run_id`, `bucket`, `prefix`, `source`, `source_tags_read`, `since`, `max_bytes` | As in the run record; `-resume` refuses a file whose run differs |
| `key` | The volume's key |
| `upload_id` | The multipart upload's ID |
| `part_size`, `checksum_algorithm` | What the upload was sent with; `-resume` adopts nothing of an upload sent with others |
| `started` | When the run started |

Each later line describes the tar stream up to the end of one whole part, written once the part has been hashed and before it is sent, in part order with no gap:

| Field | Meaning |
| --- | --- |
| `type` | `"part"` |
| `part`, `offset` | The part number, and the byte of the stream at which it ends: `part` times `part_size` |
| `checksum`, `md5` | The part's checksum (base64) and MD5 (hex), as the server reports them for the part |
| `hasher` | The saved state (Go's `encoding.BinaryMarshaler` form) of the running whole-object checksum and MD5, and of this part's checksum and MD5 |
| `volume_sha256_state` | The saved state of the volume's SHA-256, when the checksum algorithm is not SHA-256 itself |
| `members` | The member records completed since the previous part's line |
| `end` | Where whatever the boundary falls inside ends, and a new member can begin: the end of a member's padding, or `offset` itself if it falls between members |
| `closed` | True if the boundary falls inside the end-of-archive blocks, so nothing more can follow |
| `straddle` | When the boundary falls inside a member: its member record without `sha256`, the `path` (base64) or source `object` it is read from, `header_start`, and either the `header` bytes (base64), if the boundary falls inside the header, or `sha256_state`, the saved state of the member's SHA-256, if it falls inside the data |

`-resume` lists the upload's parts with ListParts and adopts parts 1 to k, the longest run the server holds as whole parts with the recorded checksum (or, if the server reports none, with the recorded MD5 as their ETag), whose last boundary can be carried on from: a member it falls inside must be unchanged, by size and modification time, or for an object by ETag and size. A volume that carries on an upload holds the members of those lines, then the member the boundary fell inside, then whatever the run plans next.

## Reading a run without s3up

List the members:

```
$ aws s3 cp s3://BUCKET/PREFIX/manifest.jsonl.gz - | gzip -dc |
    jq -c 'select(.type == "member") | {key, kind, volume, offset, size, sha256}'
```

Restore one member with a ranged GET of `offset` through `offset + size - 1`, and compare its SHA-256 with the record:

```
$ aws s3api get-object --bucket BUCKET --key VOLUME \
    --range "bytes=OFFSET-$((OFFSET + SIZE - 1))" member.out
$ sha256sum member.out
```

A directory or link needs no GET: its record holds all there is to restore. Or retrieve the whole volume and extract it with any tar program. The files, directories and links appear under `m/`:

```
$ tar --warning=no-unknown-keyword -xf vol_000001.tar
```
