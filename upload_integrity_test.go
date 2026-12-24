package main

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// truncatedFile models a file that shrank after s3up measured it.  Seek
// reports the length taken when the upload started, which is what
// readerAtSource plans the parts from, while ReadAt serves only the bytes
// that are still there.
//
// This is not a contrived case: it is what a log being rotated, a scratch
// file being rewritten, or a dataset being regenerated under a long pack run
// looks like from the uploader's side.
type truncatedFile struct {
	data []byte // what can still be read
	size int64  // what the file measured when the upload began
	pos  int64
}

func (p *truncatedFile) Read(b []byte) (int, error) {
	n, err := p.ReadAt(b, p.pos)
	p.pos += int64(n)
	return n, err
}

func (p *truncatedFile) ReadAt(b []byte, off int64) (int, error) {
	if off >= int64(len(p.data)) {
		return 0, io.EOF
	}
	n := copy(b, p.data[off:])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (p *truncatedFile) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		p.pos = offset
	case io.SeekCurrent:
		p.pos += offset
	case io.SeekEnd:
		p.pos = p.size + offset
	}
	return p.pos, nil
}

// A source that shrinks after it was measured must stop the upload with an
// error naming the problem.  s3up plans the parts from the length it read at
// the start, so a part can come back short or empty; the hasher then has no
// record of that part and every later lookup of its size or checksum is an
// index past the end of the slice.
//
// A crash here is the worst available outcome: it happens with a multi-part
// upload already registered on the server, and the process dies before
// anything aborts it.
func TestUploadSourceShrankIsReportedNotCrashed(t *testing.T) {
	tests := []struct {
		name  string
		avail int   // bytes still readable
		size  int64 // bytes the file measured at the start
	}{
		{"whole file gone", 0, 3 * MinPartSize},
		{"shrank to part 1", int(MinPartSize), 3 * MinPartSize},
		{"shrank mid part 2", int(MinPartSize) + 1024, 3 * MinPartSize},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			opts := e.Options(t)
			opts.PartSize = MinPartSize

			key := e.Key("obj")
			src := &truncatedFile{
				data: testData(tc.avail, 21),
				size: tc.size,
			}

			ctx := context.Background()
			up := NewUploader(ctx, opts)
			defer up.Close()

			res := <-up.Upload(ctx, src, opts.bucket, key)
			up.Wait(zeroTimeout)

			if res.Error == nil {
				t.Fatalf("upload of a shrinking source reported success")
			}
			if !strings.Contains(res.Error.Error(), "shrank") {
				t.Errorf("error does not say the source changed: %v", res.Error)
			}
			if e.Exists(t, key) {
				t.Errorf("object %s was stored from a truncated source", key)
			}

			// the upload stays registered so the caller can abort
			// it; that handover is what run() relies on, and a
			// failure that forgets it strands parts on the server
			up.AbortPending(ctx)
			if ups := e.PendingUploads(t); len(ups) != 0 {
				t.Errorf("%d incomplete multi-part uploads left behind", len(ups))
			}
		})
	}
}

// A source that is intact must still upload, which guards the check above
// from rejecting the ordinary short final part.
func TestUploadIntactSourceStillSucceeds(t *testing.T) {
	e := newTestS3(t)
	opts := e.Options(t)
	opts.PartSize = MinPartSize

	// two full parts and a short last one
	n := 2*int(MinPartSize) + 1024
	key := e.Key("obj")
	src := &truncatedFile{data: testData(n, 22), size: int64(n)}

	res := uploadOne(t, context.Background(), opts, src, key)
	if res.Error != nil {
		t.Fatalf("upload: %v", res.Error)
	}
	if got := len(e.Get(t, key)); got != n {
		t.Errorf("stored %d bytes, want %d", got, n)
	}
}

// Every part that is spooled to scratch space must be removed, including the
// one the read-ahead buffered but never uploaded.
//
// The uploader reads one part beyond the one it is uploading, to decide
// between a single PutObject and a multi-part upload.  When a part fails, the
// loop stops without consuming that read-ahead, so its temp file is never
// closed and never removed.  At the default part size each of those is 5 GiB
// of scratch space, and the help text tells people a leftover part file means
// s3up was killed rather than that it exited.
func TestUploadFailedPartLeavesNoTempFiles(t *testing.T) {
	tests := []struct {
		name string
		part int32
	}{
		{"part 1 fails", 1},
		{"part 2 fails", 2},
		{"part 3 fails", 3},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpUploadPart && r.PartNumber == tc.part {
					return &s3fake.FaultAction{
						Status: http.StatusForbidden,
						Code:   "AccessDenied",
					}
				}
				return nil
			}

			dir := t.TempDir()
			key := e.Key("obj")

			r := runCLI(t, e, threeParts(23), "-bucket", e.Bucket,
				"-key", key, "-part-size", "5MiB",
				"-concurrent-parts", "1", "-use-temp-dir", dir)

			if r.Code != exitFailure {
				t.Errorf("exit %d, want %d\nstderr: %s",
					r.Code, exitFailure, r.Stderr)
			}

			left, err := filepath.Glob(filepath.Join(dir, "*.s3up"))
			if err != nil {
				t.Fatal(err)
			}
			if len(left) != 0 {
				t.Errorf("%d part file(s) left in the temp directory: %v",
					len(left), left)
			}
		})
	}
}

// The same guarantee when the multi-part upload cannot even be created: by
// then the read-ahead has already spooled a second part.
func TestUploadCreateFailureLeavesNoTempFiles(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpCreateMultipartUpload {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	}

	dir := t.TempDir()
	r := runCLI(t, e, threeParts(24), "-bucket", e.Bucket,
		"-key", e.Key("obj"), "-part-size", "5MiB",
		"-concurrent-parts", "1", "-use-temp-dir", dir)

	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}

	left, err := filepath.Glob(filepath.Join(dir, "*.s3up"))
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("%d part file(s) left in the temp directory: %v", len(left), left)
	}
}

// A successful run must leave nothing behind either.
func TestUploadSuccessLeavesNoTempFiles(t *testing.T) {
	e := newTestS3(t)
	dir := t.TempDir()
	key := e.Key("obj")

	r := runCLI(t, e, threeParts(25), "-bucket", e.Bucket,
		"-key", key, "-part-size", "5MiB", "-use-temp-dir", dir)

	if r.Code != exitOK {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitOK, r.Stderr)
	}

	left, err := filepath.Glob(filepath.Join(dir, "*.s3up"))
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("%d part file(s) left in the temp directory: %v", len(left), left)
	}
}
