package main

import (
	"time"

	"github.com/stanford-rc/s3up/internal/s3client"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// Minimum allowed size of a part in bytes
const MinPartSize int64 = 5 * 1024 * 1024

// Maximum allowed size of a part in bytes
const MaxPartSize int64 = 5 * 1024 * 1024 * 1024

// Default part size in bytes
const DefaultPartSize int64 = MaxPartSize

// Default buffer size for copyBuf in bytes
const DefaultCopyBufSize int64 = 256 * 1024

// Default limit on the number of parts in a multi-part upload
const DefaultMaxPartID int32 = 1e4

// Default target size of a pack mode volume
const DefaultVolumeSize int64 = 50 * 1024 * 1024 * 1024

// Default number of attempts per s3 request, counting the first try.  The
// AWS SDK's own default is 3, which rides out two refusals.  s3up allows a
// couple more because a server that limits concurrent requests refuses at
// dispatch, before the body is sent, so an extra attempt is cheap even at
// a 5GiB part size.
const DefaultMaxAttempts int = 5

// Default ceiling on the retry backoff, which is also the AWS SDK default.
const DefaultMaxBackoff time.Duration = 20 * time.Second

// Options captures command line flags to configure the upload process
type Options struct {
	// Optionally specify cpu profiling output file
	CpuProfile string

	// Optionally specify memory profiling output file
	MemProfile string

	// Optionally specify trace output file
	Trace string

	// Optionally enable verbose logging
	Verbose bool

	// If keys contain bytes that are not UTF8, escape them using
	// percent-encoding
	EncodeKey bool

	// Optionally specify a tab-separated file listing filepath extensions
	// and IANA media types to register in the process
	MediaTypes string

	// Optionally specify that memory buffers should be used instead of
	// file buffers when uploading a stream
	UseMemoryBuffers bool

	// Optionally set the temp directory to use when file buffers are in use
	UseTempDir string

	// Optionally specify the maximum time to wait for an s3 UploadPart
	// call to complete, if set to the zero value then no timeout will be
	// triggered
	UploadPartTimeout time.Duration

	// Optionally specify the maximum time to wait for an s3 CompleteUpload
	// call to complete, if set to the zero value then no timeout will be
	// triggered
	CompleteUploadTimeout time.Duration

	// Optionally specifieis the maximum time to wait for an s3 AbortUpload
	// call to complete, if set to the zero value then no timeout will be
	// triggered
	AbortUploadTimeout time.Duration

	// The number of times a single s3 request is attempted before it is
	// treated as failed, counting the first try.  A server that limits
	// concurrent requests answers Status 503 (Service Unavailable) once
	// its budget is spent, and riding those out is what this is for.
	MaxAttempts int

	// The longest the retry backoff is allowed to grow between attempts.
	// This comes out of the same wall clock as UploadPartTimeout.
	MaxBackoff time.Duration

	// Optionally specify that subdirectories should be walked to find
	// files to upload.
	Recursive bool

	// Optionally specify a profile name to use from the AWS configuration
	// files
	Profile string

	// Optionally specify that newer virtual-host style paths should be
	// used (AWS S3 uses virtual-host style paths, Elm uses the older path
	// style).
	DisablePathStyle bool

	// Optionally specify that only a single s3 Client shoudl be used (with
	// AWS S3 the S3 SDK used by s3up is able to open multiple connections,
	// with Elm that does not appear to be the case and so using multiple
	// s3 Client is the default)
	DisableS3ClientPool bool

	// Optionally select the checksum algorithm to validate each part
	// uploaded, by default SHA256 is used.
	ChecksumAlgorithm *ChecksumAlgorithm

	// Optionally override the default buffer size (in bytes) to use when
	// copying source parts to temporary files, by default this will be
	// 256KiB.
	CopySize int64

	// Optionally override the size (in bytes) to use for individual parts
	// of a multi-part upload.  The minimum allowed part size is 5MiB and
	// the maximum is 5GiB.
	PartSize int64

	// Optionally specify the maximum number of parts allowed to be
	// created, by default this will be DefaultMaxPartID
	MaxPartID int32

	// Optionally specify the number of goroutines used to process uploaded
	// objects, the default is 1.
	ConcurrentObjects int

	// Optionally specify thne number of goroutines to use per part for a
	// multi-part object upload.  T The pool of goroutines is not shared
	// between calls to Upload.  The default value is 1.
	ConcurrentParts int

	// Optionally direct s3up to not abort any failed uploads or any
	// uploads still pending when an interrupt signal is received.
	LeavePartsOnError bool

	// Optionally specify a manifest format to produce detailing checksums,
	// paths, etc. that were uploaded.
	Manifest manifestType

	// Pack mode: read NUL-separated paths from standard input and upload
	// them as tar volumes under RunPrefix, with a run manifest
	Pack bool

	// Extract mode: restore one member of a pack run by its offset
	Extract bool

	// Pack and extract: the run's key prefix, ending in '/'
	RunPrefix string

	// Pack: the largest volume to write, unless a single member is larger
	VolumeSize int64

	// Pack: the format of standard input, currently only "nul"
	InputFormat string

	// Pack: optional JSON lines file of deletions to record
	Tombstones string

	// Pack: exit 0 when the run completes but skipped inputs it could
	// not read, for a caller that will patch the run afterwards
	SkippedOK bool

	// Pack: the prefix of the run this run patches, ending in '/'.  The
	// run prefix must then be that prefix's <base>.patch-N/ sibling.
	Patches string

	// Pack: the SHA-256 of the base run's manifest, read at the start of
	// a patch run and recorded in its run record
	patchBaseSHA256 string

	// patchKeys are the member keys of the base run a patch belongs to
	// and of its earlier patches, with the names they are for, which the
	// patch must not give to another name
	patchKeys map[string]string

	// Pack: carry on an earlier attempt at the same run, keeping the
	// volumes it finished, rather than refusing an occupied run prefix
	Resume bool

	// Pack: names the run in its manifest and in each volume's journal
	// record, so that -resume can tell an earlier attempt at this run
	// from another run that used the same prefix
	RunID string

	// Pack: a local directory where each volume's record is written just
	// before the volume is made visible, and where -resume reads them
	Journal string

	// Pack: read the inputs from S3 rather than the local file system,
	// either by listing Source, an s3://bucket/prefix/ URL, or, with
	// InputFormat s3url or s3url-lines, from a list of s3:// URLs on
	// standard input.  SourceProfile names the AWS profile to read with,
	// -profile by default, and SourceDisablePathStyle is -disable-path-
	// style for the source.
	Source                 string
	SourceProfile          string
	SourceDisablePathStyle bool

	// PreserveSourceTags keeps the tags of objects read from S3.
	PreserveSourceTags bool

	// Since is the prefix of the earlier run a pack run starts from, or
	// for local files also one above several runs.  MaxBytes, if not 0,
	// is the most bytes of new and changed objects a run that lists a
	// -source takes.
	Since    string
	MaxBytes int64

	// srcLoc is Source parsed, srcFilter what -include, -exclude and the
	// size and time limits ask for, and src the source's client pool,
	// with srcEndpoint saying where it reaches, for the log
	srcLoc      s3src.Location
	srcFilter   *s3src.Filter
	src         *s3client.Pool
	srcEndpoint string

	// objects opens source objects through src
	objects *objectSource

	// Extract: the member key to restore, or "-" to restore those a list
	// on standard input names.  Without it, every member, or those
	// srcFilter takes, are restored under Output.
	Member string

	// Extract: the path to restore the member to, or "-" to write the
	// member to standard output; the directory to restore many under
	Output string

	// Extract: what to take from a run made with -since, restoreSource or
	// restoreRun; see restore_since.go
	Restore string

	// Extract, restoring many members: Strip is the leading path to
	// leave off, DryRun lists what would be done, and Overwrite replaces
	// existing files that differ
	Strip     string
	DryRun    bool
	Overwrite bool

	// Extract: read the member and check it against the manifest's
	// SHA-256 without writing it anywhere
	VerifyOnly bool

	// Extract: read the member from a local copy of its volume instead
	// of from the bucket
	VolumeFile string

	// Required S3 Bucket identifier
	bucket string

	// S3 Key name or prefix.  This is optional when processing filepath
	// globs, when uploading from the standard input stream a key name is
	// required.
	key string

	// Optional filepath globs to upload, these will be processed by
	// processGlobs
	globs []string

	// producer is the command given after "--", whose standard output is
	// uploaded in place of standard input, and whose exit status decides
	// whether the object is created
	producer []string

	// s3 manages whether or not a single s3.Client is shared across all
	// goroutines
	s3 *s3client.Pool

	// partBuf manages the in-memory PartSize buffer pool, if one was set
	// up per the UseMemoryBuffers options
	partBuf BufferPool
}

// urlInput reports whether standard input is a list of s3:// URLs.
func (o *Options) urlInput() bool {
	return o.InputFormat == "s3url" || o.InputFormat == "s3url-lines"
}

// fromS3 reports whether the inputs are read from S3.
func (o *Options) fromS3() bool { return o.Source != "" || o.urlInput() }

// sourceName is what a run record says the inputs were read from: the
// -source URL, the input format of a list of URLs, or "" for local paths.
func (o *Options) sourceName() string {
	if o.Source != "" {
		return o.Source
	}
	if o.urlInput() {
		return "s3url"
	}
	return ""
}
