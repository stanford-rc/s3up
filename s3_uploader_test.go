package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// inputKind selects which Source implementation the uploader will use.
type inputKind string

const (
	// a regular file: io.ReaderAt + io.Seeker, read in place
	inputFile inputKind = "file"

	// a plain stream spooled through temporary files
	inputStreamTemp inputKind = "stream-tempfile"

	// a plain stream spooled through memory buffers
	inputStreamMem inputKind = "stream-memory"
)

var allInputs = []inputKind{inputFile, inputStreamTemp, inputStreamMem}

// onlyReader hides every method but Read, forcing the streaming path.
type onlyReader struct{ io.Reader }

// openInput returns data as a reader of the given kind, adjusting opts to
// match.
func openInput(t testing.TB, kind inputKind, data []byte, opts *Options) io.Reader {
	t.Helper()
	switch kind {
	case inputFile:
		p := filepath.Join(t.TempDir(), "input")
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
		fh, err := os.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { fh.Close() })
		return fh
	case inputStreamTemp:
		return onlyReader{bytes.NewReader(data)}
	case inputStreamMem:
		opts.UseMemoryBuffers = true
		opts.partBuf = NewBufferPool(opts.PartSize)
		return onlyReader{bytes.NewReader(data)}
	}
	t.Fatalf("unknown input kind %q", kind)
	return nil
}

// uploadOne runs a single upload through a fresh Uploader and waits for it.
func uploadOne(t testing.TB, ctx context.Context, opts *Options, r io.Reader, key string) *UploadResults {
	t.Helper()
	u := NewUploader(ctx, opts)
	defer u.Close()
	res := <-u.Upload(ctx, r, opts.bucket, key)
	u.Wait(zeroTimeout)
	return res
}

func TestUploadSizes(t *testing.T) {
	algos := []*ChecksumAlgorithm{
		ChecksumAlgorithmSHA256,
		ChecksumAlgorithmSHA1,
		ChecksumAlgorithmCRC32C,
		ChecksumAlgorithmCRC32,
		ChecksumAlgorithmCRC64NVME,
	}

	e := newTestS3(t)
	ps := int(e.PartSize)

	sizes := []struct {
		n         int
		multipart bool
	}{
		{0, false},
		{1, false},
		{ps - 1, false},
		{ps, false},
		{ps + 1, true},
		{3 * ps, true},
		{3*ps + 7, true},
	}

	for _, algo := range algos {
		for _, kind := range allInputs {
			for _, sz := range sizes {
				name := fmt.Sprintf("%s/%s/%d", algo, kind, sz.n)
				t.Run(name, func(t *testing.T) {
					opts := e.Options(t)
					opts.ChecksumAlgorithm = algo

					data := testData(sz.n, uint64(sz.n))
					key := e.Key(name)

					res := uploadOne(t, context.Background(), opts,
						openInput(t, kind, data, opts), key)
					if res.Error != nil {
						t.Fatalf("upload: %v", res.Error)
					}

					obj, err := NewObjectReporting(res.State)
					if err != nil {
						t.Fatalf("NewObjectReporting: %v", err)
					}
					if !obj.Completed || obj.Aborted {
						t.Fatalf("completed=%v aborted=%v", obj.Completed, obj.Aborted)
					}

					if got := e.Get(t, key); !bytes.Equal(got, data) {
						t.Fatalf("object body differs: got %d bytes, want %d", len(got), len(data))
					}

					if f := e.Fake; f != nil {
						creates := 0
						for _, c := range f.Calls(s3fake.OpCreateMultipartUpload) {
							if c.Key == key {
								creates++
							}
						}
						if want := map[bool]int{false: 0, true: 1}[sz.multipart]; creates != want {
							t.Errorf("CreateMultipartUpload calls = %d, want %d", creates, want)
						}
						if n := f.PendingUploads(); n != 0 {
							t.Errorf("%d pending uploads left", n)
						}
					}

					if left, _ := os.ReadDir(opts.UseTempDir); len(left) != 0 {
						t.Errorf("%d temp files left in %s", len(left), opts.UseTempDir)
					}
				})
			}
		}
	}
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n atomic.Int64
}

func (c *countingReader) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	c.n.Add(int64(n))
	return n, err
}

// Defect 5: after a part failed, the uploader kept spooling the rest of the
// stream to temporary files before giving up.
func TestUploadPartFailureStopsReading(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && r.PartNumber == 1 {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	}

	opts := e.Options(t)
	const nparts = 20
	data := testData(nparts*int(opts.PartSize), 5)
	cr := &countingReader{r: bytes.NewReader(data)}

	res := uploadOne(t, context.Background(), opts, onlyReader{cr}, e.Key("obj"))
	if res.Error == nil {
		t.Fatal("expected the upload to fail")
	}
	if read, limit := cr.n.Load(), 4*opts.PartSize; read > limit {
		t.Errorf("read %d of %d bytes after part 1 failed; want at most %d",
			read, len(data), limit)
	}
}
