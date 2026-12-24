# Changes

## v1.0.0 (2026-12-24)

s3up began as a proof of concept for checked uploads. This release makes that part dependable, and adds packing, restoring, and copying from S3. It is tested against an in-process S3 server and against MinIO.

### If you used s3up before

- **Exit status.** 0 now means that every object was uploaded and verified. A failed upload used to exit 0, and now exits 1; invalid options exit 2.
- **Absolute directories.** Without `-key`, `s3up -bucket b /data/project` now writes `data/project/a.dat`, not `/data/project/a.dat`. Repeating an earlier upload like that therefore writes to different keys.
- **`-encode-key`** also escapes `%`, as `%25`, so that every encoded key decodes to the original name. A name holding a `%` gets a different key than before.
- **`-key` without a trailing `/`** is accepted for one file only, checked before anything is uploaded. With several files, the second used to overwrite the first.
- **`-manifest`** lists only the objects that were uploaded and verified.
- **Building** needs Go 1.24, and the module is now `github.com/stanford-rc/s3up`, so `go install` works.

### New

- **Checked uploads.** The size and checksums of every object, and of each of its parts, are compared with what the server reports. `-checksum` also takes CRC64NVME.
- **Pack mode.** `-pack` writes many small files into a few tar volumes, with a manifest holding a SHA-256 for each file. It keeps names, modes, owners, directories and symbolic links. A run that stops can be carried on with `-resume`, files it skipped can be added with `-patches`, and `-since` packs only what changed since an earlier run.
- **Restoring and checking.** `-extract` restores one file, reading only its bytes, or a whole archive, or the source as it stood at any `-since` run. `-verify-only` checks an archive without writing anything.
- **Reading from S3.** `-source` copies objects from another bucket or server, or packs them, chosen by name, size or age.
- **Uploading a command's output.** `s3up ... -- <command>` creates the object only if the command succeeds.
- **`s3up-slurm`** spreads one archive over a Slurm job array, and submits, tracks, verifies and retries the jobs.
- **Busy servers.** `-max-attempts` and `-max-backoff` control how long s3up keeps trying a request the server refuses.
- **Faster hashing.** Checksums are computed in parallel, and a stream is hashed as it is buffered.
- **Documentation.** `s3up -h` prints an overview, `s3up -help <topic>` one part of the reference, and `s3up -help guide` a [guide](GUIDE.md) to the common jobs. [FORMAT.md](FORMAT.md) specifies what a pack run stores, so that it can be read without s3up.

### Fixed

- After a part failed, s3up went on reading the rest of the input.
- Ctrl-C could hang s3up, or leave a multipart upload on the server.
- A file that shrank while it was being uploaded crashed s3up, as did a server that reported no checksum.
- A failed upload could leave its buffered parts in the temporary directory.
