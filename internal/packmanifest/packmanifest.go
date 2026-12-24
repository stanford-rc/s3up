// Package packmanifest reads and writes the run manifest that s3up's pack
// mode produces: gzipped JSON lines, one record per line, uploaded as
// <run-prefix>manifest.jsonl.gz after every volume has been uploaded and
// verified.  A run prefix without one is incomplete.
//
// Record order: one "run" record, then for each volume in order its "member"
// and "skipped" records in input order followed by its "volume" record, then
// "skipped" records for inputs that never reached a volume, then
// "tombstone" records.
package packmanifest

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"os"
	"unicode/utf8"
)

// FormatVersion is the manifest format version, recorded in the run record.
// Readers should refuse a version they do not know.
const FormatVersion = 1

// minFormatVersion is the oldest format Read accepts.
const minFormatVersion = 1

// FileName is the run manifest's key relative to the run prefix.
const FileName = "manifest.jsonl.gz"

// Record types.
const (
	TypeRun       = "run"
	TypeMember    = "member"
	TypeVolume    = "volume"
	TypeSkipped   = "skipped"
	TypeTombstone = "tombstone"
)

// Skip reasons.  Only SkipError fails the run; the others describe sources
// that a later run's change feed will list again.
const (
	SkipMissing    = "missing"     // the path no longer exists
	SkipNotRegular = "not-regular" // a device, FIFO, socket or S3 directory marker
	SkipChanged    = "changed"     // size or mtime changed after planning
	SkipError      = "error"       // could not be read or keyed
	SkipDuplicate  = "duplicate"   // an earlier input had the same name
)

type RunRecord struct {
	Type       string `json:"type"`
	Format     int    `json:"format"`
	Bucket     string `json:"bucket"`
	Prefix     string `json:"prefix"`
	Started    string `json:"started"`
	Completed  string `json:"completed"`
	VolumeSize int64  `json:"volume_size"`
	PartSize   int64  `json:"part_size"`
	Volumes    int    `json:"volumes"`
	Members    int    `json:"members"`
	Skipped    int    `json:"skipped"`
	Tombstones int    `json:"tombstones"`

	// A patch run fills in members its base run skipped.  Patches is the
	// base run's prefix, and BaseManifestSHA256 the SHA-256 of the base
	// run's manifest object as the patch found it, so a reader can tell a
	// patch of this base from one of an earlier run that had the same
	// prefix.  Both are empty for a run that is not a patch.  A patch's
	// own prefix is always <base prefix without its slash>.patch-N/, which
	// is how a reader of the base finds its patches.
	Patches            string `json:"patches,omitempty"`
	BaseManifestSHA256 string `json:"base_manifest_sha256,omitempty"`

	// RunID is the caller's name for the run, from -run-id.  -resume
	// carries on only an attempt whose journal names the same run.
	RunID string `json:"run_id,omitempty"`

	// ResumedVolumes counts the volumes kept from earlier attempts at
	// this run by -resume; they are listed with the rest.
	ResumedVolumes int `json:"resumed_volumes,omitempty"`

	// Source is what a run read its inputs from, when that was S3: the
	// s3://bucket/prefix/ it listed, or "s3url" for a list of URLs.  It
	// is empty for a run of local files.
	Source string `json:"source,omitempty"`

	// SourceTagsRead says that the run read the tags of every object it
	// packed, so that a member without SourceTags had none.  Without it,
	// whether they had any is not recorded.
	SourceTagsRead bool `json:"source_tags_read,omitempty"`

	// A run that listed a source prefix, or packed local files with
	// -since, also writes a baseline, every object it took to exist and where its copy is, and a record of the
	// deletions it found.  BaselineSHA256 and DeletedSHA256 are the
	// SHA-256 of those two objects; Baseline and Deleted count their
	// records.
	BaselineSHA256 string `json:"baseline_sha256,omitempty"`
	DeletedSHA256  string `json:"deleted_sha256,omitempty"`
	Baseline       int    `json:"baseline,omitempty"`
	Deleted        int    `json:"deleted,omitempty"`

	// Since is the prefix of the earlier run whose baseline this run
	// started from, if any.  A run of local files may give a prefix above
	// several runs instead, and SinceRuns then lists the runs it found
	// there and started from.
	Since     string   `json:"since,omitempty"`
	SinceRuns []string `json:"since_runs,omitempty"`

	// MaxBytes is the run's byte budget, if it had one.  Deferred counts
	// the new and changed objects it left for a later run, and
	// DeferredBytes their size.  Cursor is the name of the first of them,
	// where the next run's budget starts, as a key label; CursorB64 is the
	// exact name, base64, where the label is not the name.
	MaxBytes      int64  `json:"max_bytes,omitempty"`
	Deferred      int    `json:"deferred,omitempty"`
	DeferredBytes int64  `json:"deferred_bytes,omitempty"`
	Cursor        string `json:"cursor,omitempty"`
	CursorB64     string `json:"cursor_b64,omitempty"`
}

// CursorName returns the exact name Cursor labels, or "".
func (r RunRecord) CursorName() string { return decodeOr(r.CursorB64, r.Cursor) }

// JournalSuffix is appended to a volume's base name to name its journal
// record: a manifest of that one volume, in the same format, written to
// the -journal directory just before the volume is made visible.  A run
// manifest is the record of a finished run; the journal is what -resume
// keeps of an unfinished one.
const JournalSuffix = ".jsonl.gz"

// A member's name is the raw bytes of its cleaned path, without a leading
// '/', and is what identifies it.  Its key is a label for looking it up:
// the name itself when that is valid UTF-8 without control characters,
// and otherwise the name percent-encoded, '%' included.  A key is unique
// within a run and its patches, so a name whose label is already taken
// gets "~s3up<N>" appended to it.  JSON cannot hold arbitrary bytes, so
// wherever the key is not the name, NameB64 holds the name, base64.
type MemberRecord struct {
	Type    string `json:"type"`
	Key     string `json:"key"`
	NameB64 string `json:"name_b64,omitempty"`

	// Kind is KindDir or KindSymlink for a directory or symbolic link,
	// and empty for a regular file.  A directory or link is a header with
	// no data: its Size is 0, its SHA256 is EmptySHA256, and its Offset is
	// where its data would begin.  Target is a link's target, exactly as
	// the link holds it, and TargetB64 its bytes, base64, where Target is
	// not valid UTF-8 and so is given percent-encoded.
	Kind      string `json:"kind,omitempty"`
	Target    string `json:"target,omitempty"`
	TargetB64 string `json:"target_b64,omitempty"`

	// VersionID and SourceETag are the source object's version, if its
	// bucket is versioned, and its ETag, for a member read from S3, and
	// null for a local file.
	VersionID  *string `json:"version_id"`
	SourceETag *string `json:"source_etag"`

	// SourceChecksum names the algorithm of the source object's
	// FULL_OBJECT checksum when the bytes read were compared with it and
	// matched, as "CRC64NVME", and is empty when the source reported
	// none.  s3up otherwise trusts the source: SHA256 is always the hash
	// of the bytes read.
	SourceChecksum string `json:"source_checksum,omitempty"`

	StoredHeaders

	MTime  string `json:"mtime"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
	Volume string `json:"volume"`
	Offset int64  `json:"offset"`

	// TarName is the member's name in its volume.  One that is not
	// valid UTF-8 is given percent-encoded, and TarNameB64 holds it.
	TarName    string `json:"tar_name"`
	TarNameB64 string `json:"tar_name_b64,omitempty"`

	// The source file's permission bits, in octal such as "0644", and
	// its owner and group, by number and, where the packing node could
	// look them up, by name.
	Mode  string `json:"mode,omitempty"`
	UID   *int   `json:"uid,omitempty"`
	GID   *int   `json:"gid,omitempty"`
	User  string `json:"user,omitempty"`
	Group string `json:"group,omitempty"`
}

// Member kinds.  A regular file has none.
const (
	KindDir     = "dir"
	KindSymlink = "symlink"
)

// EmptySHA256 is the SHA-256 of no bytes, which a directory or symbolic
// link member records.
const EmptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// Name returns the member's name.
func (m MemberRecord) Name() string { return decodeOr(m.NameB64, m.Key) }

// LinkTarget returns a symbolic link member's exact target.
func (m MemberRecord) LinkTarget() string { return decodeOr(m.TargetB64, m.Target) }

// TarPath returns the member's exact name in its volume.
func (m MemberRecord) TarPath() string { return decodeOr(m.TarNameB64, m.TarName) }

type VolumeRecord struct {
	Type    string `json:"type"`
	Key     string `json:"key"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
	Members int    `json:"members"`

	// What the server reports for the volume object once it is
	// committed: its checksum under ChecksumAlgorithm, base64, as a
	// checksum of part checksums for a multi-part object, and its ETag.
	// They tie a record written before the commit to the object it
	// describes.
	ChecksumAlgorithm string `json:"checksum_algorithm,omitempty"`
	Checksum          string `json:"checksum,omitempty"`
	ETag              string `json:"etag,omitempty"`
}

// A SkippedRecord's Key and NameB64 are those the input would have had as
// a member, before any "~s3up<N>" was added.  A Path that is not valid
// UTF-8 is given percent-encoded, and PathB64 holds it.
type SkippedRecord struct {
	Type    string `json:"type"`
	Key     string `json:"key,omitempty"`
	NameB64 string `json:"name_b64,omitempty"`
	Path    string `json:"path"`
	PathB64 string `json:"path_b64,omitempty"`
	Reason  string `json:"reason"`
	Detail  string `json:"detail,omitempty"`
	Volume  string `json:"volume,omitempty"`
}

// Name returns the name the input would have had as a member, or "" if
// its path could not be made into one.
func (s SkippedRecord) Name() string { return decodeOr(s.NameB64, s.Key) }

// SourcePath returns the input's path exactly as it was given.
func (s SkippedRecord) SourcePath() string { return decodeOr(s.PathB64, s.Path) }

// EncodeIfDiffers returns raw base64 when label does not spell it exactly,
// and "" when it does.
func EncodeIfDiffers(raw, label string) string {
	if raw == label {
		return ""
	}
	return base64.StdEncoding.EncodeToString([]byte(raw))
}

// Printable returns s if it is valid UTF-8, and otherwise s with each byte
// that is not part of a valid UTF-8 sequence percent-encoded, for a JSON
// field whose exact bytes go in a _b64 field beside it.
func Printable(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	var out []byte
	for len(s) > 0 {
		r, w := utf8.DecodeRuneInString(s)
		if r == utf8.RuneError && w == 1 {
			out = fmt.Appendf(out, "%%%02X", s[0])
		} else {
			out = append(out, s[:w]...)
		}
		s = s[w:]
	}
	return string(out)
}

// decodeOr decodes b64, or returns plain when b64 is empty or malformed.
func decodeOr(b64, plain string) string {
	if b64 == "" {
		return plain
	}
	b, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return plain
	}
	return string(b)
}

type TombstoneRecord struct {
	Type    string `json:"type"`
	Key     string `json:"key"`
	Deleted string `json:"deleted"`
}

// Writer writes gzipped JSON lines to a temporary file.
type Writer struct {
	fh  *os.File
	gz  *gzip.Writer
	bw  *bufio.Writer
	je  *json.Encoder
	sum hash.Hash
}

func NewWriter(tempDir string) (*Writer, error) {
	fh, err := os.CreateTemp(tempDir, "*.manifest.jsonl.gz")
	if err != nil {
		return nil, err
	}
	sum := sha256.New()
	gz := gzip.NewWriter(io.MultiWriter(fh, sum))
	bw := bufio.NewWriterSize(gz, 1<<20)
	je := json.NewEncoder(bw)
	je.SetEscapeHTML(false)
	return &Writer{fh: fh, gz: gz, bw: bw, je: je, sum: sum}, nil
}

// SHA256 is the SHA-256 of the file, in hexadecimal, once Finish has
// returned.
func (w *Writer) SHA256() string { return hex.EncodeToString(w.sum.Sum(nil)) }

// Write appends one record.
func (w *Writer) Write(rec any) error {
	return w.je.Encode(rec)
}

// WriteRaw appends one record already encoded as a line of JSON, without
// its newline.
func (w *Writer) WriteRaw(line []byte) error {
	if _, err := w.bw.Write(line); err != nil {
		return err
	}
	return w.bw.WriteByte('\n')
}

// Finish flushes the manifest and returns the file, rewound, for upload.
// The caller must Close and remove it.
func (w *Writer) Finish() (*os.File, error) {
	if err := w.bw.Flush(); err != nil {
		return nil, err
	}
	if err := w.gz.Close(); err != nil {
		return nil, err
	}
	if _, err := w.fh.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return w.fh, nil
}

// Discard removes the temporary file.
func (w *Writer) Discard() {
	w.fh.Close()
	os.Remove(w.fh.Name())
}

// Manifest is a parsed run manifest.
type Manifest struct {
	Run        RunRecord
	Members    []MemberRecord
	Volumes    []VolumeRecord
	Skipped    []SkippedRecord
	Tombstones []TombstoneRecord
}

// Read parses a gzipped JSON lines run manifest.
func Read(r io.Reader) (*Manifest, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	defer gz.Close()

	m := &Manifest{}
	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	line := 0
	sawRun := false
	for sc.Scan() {
		line++
		b := sc.Bytes()

		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(b, &head); err != nil {
			return nil, fmt.Errorf("manifest line %d: %w", line, err)
		}

		var target any
		switch head.Type {
		case TypeRun:
			target = &m.Run
		case TypeMember:
			m.Members = append(m.Members, MemberRecord{})
			target = &m.Members[len(m.Members)-1]
		case TypeVolume:
			m.Volumes = append(m.Volumes, VolumeRecord{})
			target = &m.Volumes[len(m.Volumes)-1]
		case TypeSkipped:
			m.Skipped = append(m.Skipped, SkippedRecord{})
			target = &m.Skipped[len(m.Skipped)-1]
		case TypeTombstone:
			m.Tombstones = append(m.Tombstones, TombstoneRecord{})
			target = &m.Tombstones[len(m.Tombstones)-1]
		default:
			return nil, fmt.Errorf("manifest line %d: unknown record type %q", line, head.Type)
		}
		if err := json.Unmarshal(b, target); err != nil {
			return nil, fmt.Errorf("manifest line %d: %w", line, err)
		}

		if head.Type == TypeRun {
			if sawRun || line != 1 {
				return nil, fmt.Errorf("manifest line %d: run record must be the first and only one", line)
			}
			sawRun = true
			if m.Run.Format < minFormatVersion || m.Run.Format > FormatVersion {
				return nil, fmt.Errorf("manifest format %d is not supported (want %d to %d)",
					m.Run.Format, minFormatVersion, FormatVersion)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	if !sawRun {
		return nil, fmt.Errorf("manifest has no run record")
	}
	return m, nil
}
