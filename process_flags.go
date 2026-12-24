package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/s3client"
	"github.com/stanford-rc/s3up/internal/s3src"
)

var errMissingBucket = errors.New(
	"missing required -bucket flag")

var errBadChecksum = errors.New(
	"-checksum must be one of SHA256, SHA1, CRC32C, or CRC32")

var errBadPartSize = errors.New(
	"-part-size must be >= 5MiB and <= 5GiB")

// helpRequest is returned by processFlags when -h or -help was given, with
// the topics named after it.
type helpRequest struct{ topics []string }

func (*helpRequest) Error() string { return "help requested" }

// errVersion is returned by processFlags when -version was requested
var errVersion = errors.New("version requested")

// usageError wraps errors caused by an invalid command line, as opposed to
// errors encountered while acting on a valid one
type usageError struct {
	error
}

func (e *usageError) Unwrap() error {
	return e.error
}

func usage(err error) error {
	return &usageError{err}
}

// processFlags processes the os.Argv[1:] command line options, parsing flags
// and trailing arguments.  Flag parsing diagnostics are written to stderr.
// Errors caused by an invalid command line are wrapped in a *usageError, and
// a *helpRequest is returned if help was requested.
func processFlags(ctx context.Context, args []string, stderr io.Writer) (*Options, error) {
	var err error

	opts := &Options{}

	flags := flag.NewFlagSet("s3up", flag.ContinueOnError)
	flags.SetOutput(stderr)

	flags.StringVar(&opts.CpuProfile, "cpu-profile", "",
		"optionally specify a cpu profile output path")
	flags.StringVar(&opts.MemProfile, "mem-profile", "",
		"optionally specify a memory profile output path")
	flags.StringVar(&opts.Trace, "trace", "",
		"optionally specify a trace output file path")

	flags.BoolVar(&opts.Verbose, "verbose", false,
		"optionally enable verbose logging to standard error")

	flags.BoolVar(&opts.EncodeKey, "encode-key", false,
		"optionally percent-encode bytes in Key that are not valid UTF-8 non-control characters")

	flags.StringVar(&opts.MediaTypes, "media-types", "",
		"optionally specify a path to a TSV listing extension to media-type mappings")

	flags.BoolVar(&opts.UseMemoryBuffers, "use-memory", false,
		"optionally specify that memory buffers should be used instead of temporary files")
	flags.StringVar(&opts.UseTempDir, "use-temp-dir", "",
		"optionally specify a directory to use when creating temporary files")

	flags.DurationVar(&opts.UploadPartTimeout, "upload-part-timeout", time.Duration(0),
		"optionally set a timeout for any UploadPart requests")
	flags.DurationVar(&opts.CompleteUploadTimeout, "complete-multipart-timeout", time.Duration(0),
		"optionally set a timeout for any CompleteMultipartUpload requests")
	flags.DurationVar(&opts.AbortUploadTimeout, "abort-multipart-timeout", time.Duration(0),
		"optionally set a timeout for any AbortMultipartUpload requests")

	flags.IntVar(&opts.MaxAttempts, "max-attempts", DefaultMaxAttempts,
		"number of times to attempt an s3 request before failing it")
	flags.DurationVar(&opts.MaxBackoff, "max-backoff", DefaultMaxBackoff,
		"longest the retry backoff may grow between attempts")

	flags.StringVar(&opts.Profile, "profile", "",
		"optional AWS profile name to use")

	flags.BoolVar(&opts.Recursive, "recursive", false,
		"recursively process directories for files to upload")

	flags.BoolVar(&opts.DisablePathStyle, "disable-path-style", false,
		"disable use of older AWS S3 path-style requests")

	flags.BoolVar(&opts.DisableS3ClientPool, "disable-s3-pool", false,
		"disable use multiple s3 clients")

	var checksumAlgo string
	flags.StringVar(&checksumAlgo, "checksum", "SHA256",
		"checksum algorithm to use, one of SHA256, SHA1, CRC32, CRC32C, or CRC64NVME")

	var copySize bytesize.Size
	flags.Var(&copySize, "copy-buf", fmt.Sprintf(
		"I/O buffer size for copy operations (default: %s)",
		bytesize.Size(DefaultCopyBufSize)))

	var partSize bytesize.Size
	flags.Var(&partSize, "part-size",
		"Size of parts to upload (min: 5MiB, max: 5GiB, default: 5GiB)")

	var maxPartID MaxPartID
	flags.Var(&maxPartID, "max-part-id", fmt.Sprintf(
		"Maximum number of parts to upload in a multi-part object (default: %d)",
		DefaultMaxPartID))

	flags.IntVar(&opts.ConcurrentObjects, "concurrent-objects", 1,
		"number of concurrent objects to upload")
	flags.IntVar(&opts.ConcurrentParts, "concurrent-parts", 1,
		"number of concurrent parts to upload per object")
	flags.BoolVar(&opts.LeavePartsOnError, "leave-parts-on-error", false,
		"do not abort failed uploads, leaving parts for manual recovery")

	var manifest ManifestType
	flags.Var(&manifest, "manifest",
		"Optionally specify a manifest: json, md5, checksum, aws, etag")

	flags.BoolVar(&opts.Pack, "pack", false,
		"pack NUL-separated paths from standard input into tar volumes")
	flags.BoolVar(&opts.Extract, "extract", false,
		"restore files from a pack run, or check them")
	flags.StringVar(&opts.RunPrefix, "run-prefix", "",
		"pack/extract: key prefix of the run, ending in '/'")
	var volumeSize bytesize.Size
	flags.Var(&volumeSize, "volume-size",
		"pack: largest volume to write (default: 50GiB)")
	flags.StringVar(&opts.InputFormat, "input-format", "nul",
		"format of standard input: nul (paths, for -pack), s3url or s3url-lines (s3:// URLs to pack or copy)")
	flags.StringVar(&opts.Source, "source", "",
		"an s3://bucket/prefix/ to list, and pack or copy, in place of local paths")
	flags.StringVar(&opts.SourceProfile, "source-profile", "",
		"S3 source: AWS profile to read it with (default: -profile)")
	flags.BoolVar(&opts.SourceDisablePathStyle, "source-disable-path-style", false,
		"S3 source: disable path-style requests to it")
	flags.BoolVar(&opts.PreserveSourceTags, "preserve-source-tags", false,
		"S3 source: preserve each object's tags, with a request for each object")
	srcFilter := &s3src.Filter{}
	var patterns int
	flags.Func("include", "-source, -extract: take names matching this pattern (repeatable, first match wins)",
		func(p string) error { patterns++; return srcFilter.Include(p) })
	flags.Func("exclude", "-source, -extract: leave out names matching this pattern (repeatable, first match wins)",
		func(p string) error { patterns++; return srcFilter.Exclude(p) })
	var minSize, maxSize bytesize.Size
	var maxSizeSet bool
	flags.Var(&minSize, "min-size", "S3 source: take objects of at least this size")
	flags.Func("max-size", "S3 source: take objects of at most this size",
		func(v string) error { maxSizeSet = true; return maxSize.Set(v) })
	flags.StringVar(&opts.Since, "since", "",
		"pack: prefix of an earlier run, or for local files also one above several; pack only what changed since")
	var maxBytes bytesize.Size
	flags.Var(&maxBytes, "max-bytes",
		"pack -source: take at most this many bytes of new and changed objects, leaving the rest for a later run")
	var newer, older string
	flags.StringVar(&newer, "newer", "",
		"S3 source: take objects last modified at or after this time (RFC 3339, or YYYY-MM-DD in UTC)")
	flags.StringVar(&older, "older", "",
		"S3 source: take objects last modified before this time (RFC 3339, or YYYY-MM-DD in UTC)")
	flags.StringVar(&opts.Tombstones, "tombstones", "",
		"pack: optional JSON lines file of deletions to record in the manifest")
	flags.BoolVar(&opts.SkippedOK, "skipped-ok", false,
		"pack: exit 0 when the run completes even though inputs it could not read were skipped")
	flags.StringVar(&opts.Patches, "patches", "",
		"pack: prefix of the run this run fills in; -run-prefix must be its <prefix>.patch-N/")
	flags.BoolVar(&opts.Resume, "resume", false,
		"pack: carry on an earlier attempt at this run in the same -run-prefix, keeping the volumes it finished")
	flags.StringVar(&opts.RunID, "run-id", "",
		"pack: a name for the run, recorded in its manifest and journal and checked by -resume")
	flags.StringVar(&opts.Journal, "journal", "",
		"pack: local directory recording what each volume holds before it is committed, for -resume")
	flags.StringVar(&opts.Member, "member", "",
		"extract: key of the member to restore, or '-' to restore those a NUL-separated list on standard input names")
	flags.StringVar(&opts.Output, "o", "",
		"extract: path to restore the member to, or '-' for standard output; without one -member, the directory to restore under")
	flags.StringVar(&opts.Restore, "restore", "",
		"extract, from a run made with -since: source (everything in the source as of the run) or run (only what the run packed)")
	flags.StringVar(&opts.Strip, "strip", "",
		"extract, restoring many files: leading path to leave off each one")
	flags.BoolVar(&opts.DryRun, "n", false,
		"extract, restoring many files: list what would be restored, and write nothing")
	flags.BoolVar(&opts.Overwrite, "overwrite", false,
		"extract, restoring many files: replace existing files that differ")
	flags.BoolVar(&opts.VerifyOnly, "verify-only", false,
		"extract: check the member against the manifest without writing it")
	flags.StringVar(&opts.VolumeFile, "volume-file", "",
		"extract: read the member from a local copy of its volume")

	flags.StringVar(&opts.bucket, "bucket", "",
		"name of the bucket to upload objects to")

	flags.StringVar(&opts.key, "key", "",
		"optional name of the object, or a prefix ending in '/' when uploading multiple files")

	var help bool
	flags.BoolVar(&help, "h", false, "print an overview, or the help on the topics named after it, and exit")
	flags.BoolVar(&help, "help", false, "print an overview, or the help on the topics named after it, and exit")

	var showVersion bool
	flags.BoolVar(&showVersion, "version", false, "print the version and exit")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, &helpRequest{flags.Args()}
		}
		return nil, usage(err)
	}

	if help {
		return nil, &helpRequest{flags.Args()}
	}
	if showVersion {
		return nil, errVersion
	}

	// bucket
	if opts.bucket == "" {
		return nil, usage(errMissingBucket)
	}

	// ChecksumAlgorithm
	switch strings.ToUpper(checksumAlgo) {
	case "SHA256":
		opts.ChecksumAlgorithm = ChecksumAlgorithmSHA256
	case "SHA1":
		opts.ChecksumAlgorithm = ChecksumAlgorithmSHA1
	case "CRC32C":
		opts.ChecksumAlgorithm = ChecksumAlgorithmCRC32C
	case "CRC32":
		opts.ChecksumAlgorithm = ChecksumAlgorithmCRC32
	case "CRC64NVME":
		opts.ChecksumAlgorithm = ChecksumAlgorithmCRC64NVME
	default:
		err = fmt.Errorf("%w: %s", errBadChecksum, checksumAlgo)
		return nil, usage(err)
	}

	// ConcurrentObjects; values below 1 would start no workers
	if opts.ConcurrentObjects < 1 {
		opts.ConcurrentObjects = 1
	}

	// ConcurrentParts; values below 1 would start no workers
	if opts.ConcurrentParts < 1 {
		opts.ConcurrentParts = 1
	}

	// CopySize
	if i64 := int64(copySize); i64 <= 0 {
		opts.CopySize = DefaultCopyBufSize
	} else {
		opts.CopySize = i64
	}

	// PartSize
	if i64 := int64(partSize); i64 < MinPartSize || i64 > MaxPartSize {
		if i64 == 0 {
			opts.PartSize = DefaultPartSize
		} else {
			err = fmt.Errorf("%w: %s", errBadPartSize, partSize)
			return nil, usage(err)
		}
	} else {
		opts.PartSize = i64
	}

	// MaxPartID
	opts.MaxPartID = int32(maxPartID)
	if opts.MaxPartID <= 0 {
		opts.MaxPartID = DefaultMaxPartID
	}

	// Manifest
	opts.Manifest = manifestType(manifest)

	// optional globs (files / directories to upload), or after "--" a
	// command whose output is the object
	rest := flags.Args()
	if consumed := len(args) - len(rest); consumed > 0 && args[consumed-1] == "--" {
		if len(rest) == 0 {
			return nil, usage(errors.New("-- must be followed by a command"))
		}
		opts.producer = rest
	} else {
		if slices.Contains(rest, "--") {
			return nil, usage(errors.New(
				"a command after -- cannot be combined with file names; give one or the other"))
		}
		opts.globs = rest
	}

	// pack and extract modes
	opts.MaxBytes = int64(maxBytes)
	opts.VolumeSize = int64(volumeSize)
	if opts.VolumeSize == 0 {
		opts.VolumeSize = DefaultVolumeSize
	}
	if opts.MaxAttempts < 1 {
		return nil, usage(fmt.Errorf(
			"-max-attempts must be at least 1, not %d: it counts the first try, so 1 means no retries",
			opts.MaxAttempts))
	}
	if opts.MaxBackoff < 0 {
		return nil, usage(fmt.Errorf(
			"-max-backoff cannot be negative: %s", opts.MaxBackoff))
	}
	if err := checkModeFlags(opts); err != nil {
		return nil, usage(err)
	}

	// the source and its filter
	srcFilter.MinSize = int64(minSize)
	if maxSizeSet {
		m := int64(maxSize)
		srcFilter.MaxSize = &m
	}
	for _, t := range []struct {
		flag  string
		value string
		into  *time.Time
	}{{"-newer", newer, &srcFilter.Newer}, {"-older", older, &srcFilter.Older}} {
		if t.value == "" {
			continue
		}
		when, err := parseWhen(t.value)
		if err != nil {
			return nil, usage(fmt.Errorf("%s: %w", t.flag, err))
		}
		*t.into = when
	}
	filtered := minSize != 0 || maxSizeSet || newer != "" || older != ""
	if err := checkSourceFlags(opts, patterns > 0, filtered); err != nil {
		return nil, usage(err)
	}
	if patterns > 0 || filtered {
		opts.srcFilter = srcFilter
	}

	// s3.  Every client s3up builds comes from this one place, so a tool
	// that preflights a run proves the credentials, endpoint and retry
	// behaviour the run itself will use.  See internal/s3client for why
	// the checksum settings and the retryer are what they are.
	pool, err := s3client.New(ctx, s3client.Config{
		Profile:     opts.Profile,
		PathStyle:   !opts.DisablePathStyle,
		Share:       !opts.DisableS3ClientPool,
		MaxAttempts: opts.MaxAttempts,
		MaxBackoff:  opts.MaxBackoff,
		Program:     "s3up",
	})
	if err != nil {
		return nil, err
	}
	opts.s3 = pool

	// The source has a client of its own.  Its endpoint is taken from its
	// profile and set explicitly, so that an AWS_ENDPOINT_URL meant for
	// the destination cannot point the source at it too; a profile that
	// names none falls back on the environment as the SDK would.
	if opts.fromS3() {
		profile := opts.SourceProfile
		if profile == "" {
			profile = opts.Profile
		}
		endpoint, err := s3client.ProfileEndpoint(ctx, profile)
		if err != nil {
			return nil, fmt.Errorf("-source-profile: %w", err)
		}
		opts.srcEndpoint = endpoint
		if endpoint == "" {
			opts.srcEndpoint = "the default endpoint"
			for _, v := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"} {
				if e := os.Getenv(v); e != "" {
					opts.srcEndpoint = e + " (from " + v + ")"
					break
				}
			}
		}
		src, err := s3client.New(ctx, s3client.Config{
			Profile:     profile,
			PathStyle:   !opts.SourceDisablePathStyle,
			Share:       !opts.DisableS3ClientPool,
			MaxAttempts: opts.MaxAttempts,
			MaxBackoff:  opts.MaxBackoff,
			Endpoint:    endpoint,
			Program:     "s3up",
		})
		if err != nil {
			return nil, err
		}
		opts.src = src
		opts.objects = &objectSource{pool: src, tags: opts.PreserveSourceTags}
	}

	// Buffer for io.CopyBuffer
	if opts.CopySize != copyBufSize {
		copyBufSize = opts.CopySize
		copyBuf = NewBufferPool(opts.CopySize)
	}

	// Buffer for streaming parts
	if opts.UseMemoryBuffers {
		opts.partBuf = NewBufferPool(opts.PartSize)
	}

	return opts, nil
}

// parseWhen parses a -newer or -older time: RFC 3339, or a date alone,
// meaning its midnight UTC.
func parseWhen(v string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
		return t, nil
	}
	if t, err := time.Parse(time.DateOnly, v); err == nil {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("%q is neither an RFC 3339 time, such as 2026-12-01T00:00:00-08:00, nor a date, such as 2026-12-01", v)
}

// checkSourceFlags validates the flags that read the inputs from S3.
// patterns says whether -include or -exclude was given, and filtered
// whether any of the size and time limits was.
func checkSourceFlags(opts *Options, patterns, filtered bool) error {
	if !opts.fromS3() {
		for _, f := range []struct {
			name string
			set  bool
		}{
			{"-source-profile", opts.SourceProfile != ""},
			{"-source-disable-path-style", opts.SourceDisablePathStyle},
			{"-preserve-source-tags", opts.PreserveSourceTags},
			{"-max-bytes", opts.MaxBytes != 0},
			{"-min-size, -max-size, -newer and -older", filtered},
		} {
			if f.set {
				return fmt.Errorf("%s: for reading from S3 only, with -source or -input-format s3url", f.name)
			}
		}
		if patterns && !opts.restoring() {
			return errors.New("-include and -exclude: only with -source, or with -extract -o to restore many files")
		}
		if patterns && opts.Member == "-" {
			return errors.New("-include and -exclude cannot be combined with -member -, whose list already names what to restore")
		}
		if opts.Since == "" {
			return nil
		}
		switch {
		case !opts.Pack:
			return errors.New("-since is for -pack")
		case opts.Patches != "":
			return errors.New("-since cannot be combined with -patches; a patch belongs to the run it fills in")
		case opts.Tombstones != "":
			return errors.New("-since records what is gone itself, so it cannot be combined with -tombstones")
		}
		return checkSince(opts)
	}
	if opts.Extract {
		return errors.New("-source and -input-format s3url read inputs for -pack or an upload, not -extract")
	}
	dest, destFlag := opts.RunPrefix, "-run-prefix"
	if !opts.Pack {
		dest, destFlag = opts.key, "-key"
		if len(opts.globs) != 0 {
			return fmt.Errorf("reading from S3 takes no file names: %q", opts.globs)
		}
		if opts.Recursive {
			return errors.New("-recursive walks local directories; a -source listing already takes everything under its prefix")
		}
		if opts.key != "" && !strings.HasSuffix(opts.key, "/") {
			return fmt.Errorf("-key must be blank, or a prefix ending in '/', when uploading from S3: %q", opts.key)
		}
		if opts.Since != "" || opts.MaxBytes != 0 {
			return errors.New("-since and -max-bytes are for -pack -source; an upload from S3 copies what it lists")
		}
	}
	if opts.Source != "" && opts.InputFormat != "nul" {
		return errors.New("-source lists its own inputs, so it cannot be combined with -input-format " + opts.InputFormat)
	}
	if opts.urlInput() && (opts.Since != "" || opts.MaxBytes != 0) {
		return errors.New("-since and -max-bytes follow a -source listing from run to run; a list of URLs is a run of its own")
	}
	if opts.urlInput() && patterns {
		return errors.New("-include and -exclude filter a -source listing; a list of URLs already names what to pack")
	}
	if len(opts.producer) != 0 {
		return errors.New("a command after -- supplies local paths, so it cannot be combined with reading from S3")
	}
	if opts.Tombstones != "" {
		return errors.New("-tombstones cannot be combined with reading from S3")
	}
	if opts.Patches != "" {
		return errors.New("-patches cannot be combined with reading from S3 yet")
	}

	if opts.Source != "" {
		loc, err := s3src.ParseURL(opts.Source)
		if err != nil {
			return fmt.Errorf("-source: %w", err)
		}
		if loc.Key != "" && !strings.HasSuffix(loc.Key, "/") {
			return fmt.Errorf("-source must name a bucket, or a prefix ending in '/': %q; to take keys that "+
				"merely begin with %q, list the prefix above it with -include", opts.Source, path.Base(loc.Key))
		}
		if loc.Bucket == opts.bucket &&
			(strings.HasPrefix(dest, loc.Key) || strings.HasPrefix(loc.Key, dest)) {
			return fmt.Errorf("-source %s overlaps %s %s/%s, so the run would read what it writes",
				opts.Source, destFlag, opts.bucket, dest)
		}
		opts.srcLoc = loc
	}
	return checkSince(opts)
}

// checkSince validates the form of -since, if it is given.
func checkSince(opts *Options) error {
	if opts.Since == "" {
		return nil
	}
	if !strings.HasSuffix(opts.Since, "/") {
		return fmt.Errorf("-since names a run prefix, which ends in '/': %q", opts.Since)
	}
	if opts.Since == opts.RunPrefix {
		return errors.New("-since names this run's own -run-prefix; it names the earlier run to start from")
	}
	return nil
}

// checkModeFlags validates the flags of pack and extract modes.
func checkModeFlags(opts *Options) error {
	if opts.Pack && opts.Extract {
		return errors.New("-pack and -extract cannot be combined")
	}

	if !opts.Pack && !opts.Extract {
		for name, set := range map[string]bool{
			"-run-prefix":  opts.RunPrefix != "",
			"-tombstones":  opts.Tombstones != "",
			"-patches":     opts.Patches != "",
			"-skipped-ok":  opts.SkippedOK,
			"-resume":      opts.Resume,
			"-run-id":      opts.RunID != "",
			"-journal":     opts.Journal != "",
			"-member":      opts.Member != "",
			"-o":           opts.Output != "",
			"-volume-file": opts.VolumeFile != "",
			"-verify-only": opts.VerifyOnly,
			"-restore":     opts.Restore != "",
			"-strip":       opts.Strip != "",
			"-n":           opts.DryRun,
			"-overwrite":   opts.Overwrite,
		} {
			if set {
				return fmt.Errorf("%s requires -pack or -extract", name)
			}
		}
		switch opts.InputFormat {
		case "nul", "s3url", "s3url-lines":
		default:
			return fmt.Errorf("-input-format must be nul, s3url or s3url-lines: %q", opts.InputFormat)
		}
		return nil
	}

	if opts.RunPrefix == "" || !strings.HasSuffix(opts.RunPrefix, "/") {
		return fmt.Errorf("-run-prefix is required and must end in '/': %q", opts.RunPrefix)
	}
	if opts.key != "" {
		return errors.New("-key cannot be used with -pack or -extract")
	}
	if len(opts.globs) != 0 {
		return fmt.Errorf("unexpected arguments with -pack or -extract: %q", opts.globs)
	}
	if len(opts.producer) != 0 && opts.Extract {
		return errors.New("a command after -- is for uploads and -pack, not -extract")
	}

	if opts.Pack {
		switch opts.InputFormat {
		case "nul", "s3url", "s3url-lines":
		default:
			return fmt.Errorf("-input-format must be nul, s3url or s3url-lines: %q", opts.InputFormat)
		}
		if opts.Recursive {
			return errors.New("-recursive is for uploads; -pack takes every path it is given, and -source lists everything under its prefix")
		}
		if opts.Member != "" || opts.Output != "" || opts.VolumeFile != "" || opts.VerifyOnly {
			return errors.New("-member, -o, -volume-file and -verify-only are for -extract")
		}
		if opts.Restore != "" || opts.Strip != "" || opts.DryRun || opts.Overwrite {
			return errors.New("-restore, -strip, -n and -overwrite are for -extract")
		}
		if opts.VolumeSize < opts.PartSize {
			return fmt.Errorf("-volume-size %s is smaller than -part-size %s",
				bytesize.Size(opts.VolumeSize), bytesize.Size(opts.PartSize))
		}
		if parts := (opts.VolumeSize + opts.PartSize - 1) / opts.PartSize; parts > int64(opts.MaxPartID) {
			return fmt.Errorf("-volume-size %s needs %d parts of %s, more than -max-part-id %d",
				bytesize.Size(opts.VolumeSize), parts, bytesize.Size(opts.PartSize), opts.MaxPartID)
		}
		if opts.Patches != "" {
			if err := checkPatchPrefix(opts.Patches, opts.RunPrefix); err != nil {
				return err
			}
			if opts.Resume || opts.Journal != "" {
				return errors.New("-resume and -journal cannot be combined with -patches; a patch " +
					"that did not finish is ignored, so write the next patch instead")
			}
		}
		if opts.Resume && opts.Journal == "" {
			return errors.New("-resume requires -journal, the directory where earlier attempts " +
				"recorded what their volumes hold")
		}
	}

	if opts.Extract {
		if opts.VerifyOnly && opts.Output != "" {
			return errors.New("-verify-only writes nothing, so it cannot be combined with -o")
		}
		if !opts.VerifyOnly && opts.Output == "" {
			return errors.New("-extract requires -o, or -verify-only to check the member without writing it")
		}
		switch opts.Restore {
		case "", restoreSource, restoreRun:
		default:
			return fmt.Errorf("-restore must be source or run: %q", opts.Restore)
		}
		if opts.Restore != "" && opts.VerifyOnly && opts.Member == "" {
			return errors.New("-restore cannot be combined with checking a whole run, which checks what that run packed; check each run of a chain by its own -run-prefix")
		}
		if opts.VerifyOnly && opts.Member == "-" {
			return errors.New("-member - lists members to restore, so it cannot be combined with -verify-only")
		}
		if opts.restoring() {
			if opts.Output == "-" {
				return errors.New("-o - writes one member to standard output, so it requires -member with its name")
			}
			if _, err := stripName(opts.Strip); err != nil {
				return fmt.Errorf("-strip: %w", err)
			}
		} else if opts.Strip != "" || opts.DryRun || opts.Overwrite {
			return errors.New("-strip, -n and -overwrite are for restoring many files: -extract -o with no -member, or -member -")
		}
		if (opts.Member == "" || opts.Member == "-") && opts.VolumeFile != "" {
			return errors.New("-volume-file is a copy of one volume, so it requires -member")
		}
		if opts.Tombstones != "" {
			return errors.New("-tombstones is for -pack")
		}
		if opts.SkippedOK {
			return errors.New("-skipped-ok is for -pack")
		}
		if opts.Patches != "" {
			return errors.New("-patches is for -pack; -extract finds a run's patches itself")
		}
		if opts.Resume || opts.RunID != "" || opts.Journal != "" {
			return errors.New("-resume, -run-id and -journal are for -pack")
		}
	}

	return nil
}
