package packmanifest

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Object names, relative to the run prefix, of a run's baseline and
// deletions.  Both are gzipped JSON lines, sorted by name in byte order,
// and are written after the volumes and before the manifest.
const (
	BaselineName = "baseline.jsonl.gz"
	DeletedName  = "deleted.jsonl.gz"
)

// BaselineRecord is one object a run takes to exist in its source, and the
// copy of it that a run holds.  Key and NameB64 name it as a member record
// does, and Run is the prefix of the run in the same bucket whose member
// with that key is the copy; a run's baseline carries forward the records
// of objects it did not capture itself.  ETag, Size, MTime and VersionID
// are the object's when that copy was read.
//
// The rest are set only for local files, which have no ETag or VersionID.
// Kind and Target are as in a member record, and Mode to Group are what the
// file had when the baseline was written: a change of mode or owner alone
// does not make a new copy, so they may differ from the member's, and a
// restore from the baseline applies these.
type BaselineRecord struct {
	Key       string `json:"key"`
	NameB64   string `json:"name_b64,omitempty"`
	ETag      string `json:"etag"`
	Size      int64  `json:"size"`
	MTime     string `json:"mtime"`
	VersionID string `json:"version_id,omitempty"`
	Run       string `json:"run"`

	Kind      string `json:"kind,omitempty"`
	Target    string `json:"target,omitempty"`
	TargetB64 string `json:"target_b64,omitempty"`
	Mode      string `json:"mode,omitempty"`
	UID       *int   `json:"uid,omitempty"`
	GID       *int   `json:"gid,omitempty"`
	User      string `json:"user,omitempty"`
	Group     string `json:"group,omitempty"`
}

// Name returns the object's member name: bucket, "/", key.
func (b BaselineRecord) Name() string { return decodeOr(b.NameB64, b.Key) }

// LinkTarget returns a link's exact target.
func (b BaselineRecord) LinkTarget() string { return decodeOr(b.TargetB64, b.Target) }

// DeletedRecord is an object an earlier baseline held that a run found gone
// from its source.  The fields are the earlier baseline record's, so Run
// names the run that holds its last copy; Detected is when the run that
// found it gone started.
type DeletedRecord struct {
	BaselineRecord
	Detected string `json:"detected"`
}

// ReadRun reads only the run record at the start of a manifest.
func ReadRun(r io.Reader) (*RunRecord, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	defer gz.Close()
	br := bufio.NewReaderSize(gz, 64<<10)
	line, err := br.ReadBytes('\n')
	if err != nil && (err != io.EOF || len(line) == 0) {
		if err == io.EOF {
			return nil, errors.New("manifest: it is empty")
		}
		return nil, fmt.Errorf("manifest: %w", err)
	}
	var run RunRecord
	if err := json.Unmarshal(line, &run); err != nil {
		return nil, fmt.Errorf("manifest line 1: %w", err)
	}
	if run.Type != TypeRun {
		return nil, fmt.Errorf("manifest line 1: a %q record, not the run record", run.Type)
	}
	if run.Format < minFormatVersion || run.Format > FormatVersion {
		return nil, fmt.Errorf("manifest format %d is not one this s3up reads (%d to %d)",
			run.Format, minFormatVersion, FormatVersion)
	}
	return &run, nil
}

// BaselineReader reads a baseline's records in order, checking that each
// name is greater than the one before.
type BaselineReader struct {
	gz   *gzip.Reader
	sc   *bufio.Scanner
	line int
	last string
}

// NewBaselineReader reads the gzipped baseline r.
func NewBaselineReader(r io.Reader) (*BaselineReader, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("baseline: %w", err)
	}
	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	return &BaselineReader{gz: gz, sc: sc}, nil
}

// Next returns the next record, or nil at the end.
func (b *BaselineReader) Next() (*BaselineRecord, error) {
	if !b.sc.Scan() {
		if err := b.sc.Err(); err != nil {
			return nil, fmt.Errorf("baseline line %d: %w", b.line+1, err)
		}
		return nil, nil
	}
	b.line++
	var rec BaselineRecord
	if err := json.Unmarshal(b.sc.Bytes(), &rec); err != nil {
		return nil, fmt.Errorf("baseline line %d: %w", b.line, err)
	}
	name := rec.Name()
	if b.line > 1 && name <= b.last {
		return nil, fmt.Errorf("baseline line %d: %q comes after %q; a baseline is sorted by name", b.line, name, b.last)
	}
	b.last = name
	return &rec, nil
}

// Close releases the reader.
func (b *BaselineReader) Close() error { return b.gz.Close() }
