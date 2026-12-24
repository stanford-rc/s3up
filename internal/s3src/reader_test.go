package s3src

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// listed returns the object as a listing reports it.
func listed(t testing.TB, f *s3fake.Server, bucket, key string) Object {
	t.Helper()
	objs, err := listAll(t, &Lister{Pool: newPool(t, f), Bucket: bucket, Prefix: key})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range objs {
		if o.Key == key {
			return o
		}
	}
	t.Fatalf("%s not listed", key)
	return Object{}
}

func data(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i/251)
	}
	return b
}

func readAll(t testing.TB, f *s3fake.Server, obj Object) (*Reader, []byte, error) {
	t.Helper()
	r, err := Open(context.Background(), newPool(t, f), obj)
	if err != nil {
		return nil, nil, err
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	return r, got, err
}

func TestReaderReads(t *testing.T) {
	f := s3fake.New(t, "b")
	want := data(300_000)
	f.PutRaw("b", "k", want)
	r, got, err := readAll(t, f, listed(t, f, "b", "k"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("bytes differ")
	}
	if r.Checked() || r.ChecksumAlgorithm() != "" || r.VersionID() != "" {
		t.Errorf("checked %v algo %q version %q", r.Checked(), r.ChecksumAlgorithm(), r.VersionID())
	}
	calls := f.Calls(s3fake.OpGetObject)
	if len(calls) != 1 || !slices.Contains(calls[0].ChecksumHeaders, "x-amz-checksum-mode") {
		t.Errorf("calls %+v: want one GET asking for the checksum", calls)
	}
}

func TestReaderEmptyObject(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRawChecksum("b", "k", nil, "CRC32C")
	r, got, err := readAll(t, f, listed(t, f, "b", "k"))
	if err != nil || len(got) != 0 || !r.Checked() {
		t.Fatalf("got %d bytes, checked %v, err %v", len(got), r.Checked(), err)
	}
}

func TestReaderVersion(t *testing.T) {
	f := s3fake.New(t, "b")
	f.EnableVersioning("b")
	f.PutRaw("b", "k", []byte("one"))
	r, _, err := readAll(t, f, listed(t, f, "b", "k"))
	if err != nil {
		t.Fatal(err)
	}
	if v := f.Versions("b", "k"); r.VersionID() != v[0].VersionID {
		t.Errorf("version %q, want %q", r.VersionID(), v[0].VersionID)
	}
}

func TestReaderChangedBeforeOpen(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "k", []byte("one"))
	obj := listed(t, f, "b", "k")
	f.PutRaw("b", "k", []byte("two"))
	if _, err := Open(context.Background(), newPool(t, f), obj); !errors.Is(err, ErrChanged) {
		t.Fatalf("err = %v, want ErrChanged", err)
	}
}

func TestReaderSizeDiffers(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "k", []byte("one"))
	obj := listed(t, f, "b", "k")
	obj.Size++
	if _, err := Open(context.Background(), newPool(t, f), obj); !errors.Is(err, ErrChanged) {
		t.Fatalf("err = %v, want ErrChanged", err)
	}
}

func TestReaderMissing(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "k", []byte("one"))
	obj := listed(t, f, "b", "k")
	f.DeleteRaw("b", "k")
	if _, err := Open(context.Background(), newPool(t, f), obj); !errors.Is(err, ErrMissing) {
		t.Fatalf("err = %v, want ErrMissing", err)
	}
}

func truncateFirst(n int64) func(s3fake.FaultReq) *s3fake.FaultAction {
	return func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && r.Attempt == 1 {
			return &s3fake.FaultAction{TruncateBody: n}
		}
		return nil
	}
}

func TestReaderResumes(t *testing.T) {
	for _, algo := range []string{"", "SHA256", "CRC64NVME"} {
		t.Run("algo="+algo, func(t *testing.T) {
			f := s3fake.New(t, "b")
			want := data(500_000)
			if algo == "" {
				f.PutRaw("b", "k", want)
			} else {
				f.PutRawChecksum("b", "k", want, algo)
			}
			obj := listed(t, f, "b", "k")
			f.SetFault(truncateFirst(123_456))

			r, err := Open(context.Background(), newPool(t, f), obj)
			if err != nil {
				t.Fatal(err)
			}
			var logs []string
			r.Logf = func(format string, args ...any) { logs = append(logs, fmt.Sprintf(format, args...)) }
			got, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatal("bytes differ after resuming")
			}
			if len(logs) != 1 || !strings.Contains(logs[0], "byte 123456") {
				t.Errorf("logs %q", logs)
			}
			calls := f.Calls(s3fake.OpGetObject)
			if len(calls) != 2 || calls[1].Range != "bytes=123456-" {
				t.Fatalf("calls %+v", calls)
			}
			// the checksum is asked for once, of the whole object
			if slices.Contains(calls[1].ChecksumHeaders, "x-amz-checksum-mode") {
				t.Error("the resumed read asked for the checksum")
			}
			if r.Checked() != (algo != "") || r.ChecksumAlgorithm() != algo {
				t.Errorf("checked %v algo %q", r.Checked(), r.ChecksumAlgorithm())
			}
		})
	}
}

func TestReaderChangedMidRead(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "k", data(200_000))
	obj := listed(t, f, "b", "k")
	f.SetFault(truncateFirst(50_000))

	r, err := Open(context.Background(), newPool(t, f), obj)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := io.ReadFull(r, make([]byte, 50_000)); err != nil {
		t.Fatal(err)
	}
	f.PutRaw("b", "k", data(200_001))
	if _, err := io.ReadAll(r); !errors.Is(err, ErrChanged) {
		t.Fatalf("err = %v, want ErrChanged", err)
	}
}

func TestReaderGivesUp(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "k", data(200_000))
	obj := listed(t, f, "b", "k")
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject {
			return &s3fake.FaultAction{TruncateBody: 1000}
		}
		return nil
	})
	r, err := Open(context.Background(), newPool(t, f), obj)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.Resumes = 2
	_, err = io.ReadAll(r)
	if err == nil || !strings.Contains(err.Error(), "after 2 resumed reads") {
		t.Fatalf("err = %v", err)
	}
	if n := len(f.Calls(s3fake.OpGetObject)); n != 3 {
		t.Errorf("%d GETs, want 3", n)
	}
}

func TestReaderCanceled(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "k", data(200_000))
	obj := listed(t, f, "b", "k")
	f.SetFault(truncateFirst(1000))
	ctx, cancel := context.WithCancel(context.Background())
	r, err := Open(ctx, newPool(t, f), obj)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var logs int
	r.Logf = func(string, ...any) { logs++ }
	if _, err := io.ReadFull(r, make([]byte, 1000)); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := io.ReadAll(r); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if logs != 0 {
		t.Errorf("%d resumes logged after cancel", logs)
	}
}

func TestReaderFullObjectChecksum(t *testing.T) {
	for _, algo := range []string{"CRC32", "CRC32C", "SHA1", "SHA256", "CRC64NVME"} {
		t.Run(algo, func(t *testing.T) {
			f := s3fake.New(t, "b")
			want := data(70_000)
			f.PutRawChecksum("b", "k", want, algo)
			r, got, err := readAll(t, f, listed(t, f, "b", "k"))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("err %v, equal %v", err, bytes.Equal(got, want))
			}
			if !r.Checked() || r.ChecksumAlgorithm() != algo {
				t.Errorf("checked %v algo %q", r.Checked(), r.ChecksumAlgorithm())
			}
		})
	}
}

func TestReaderChecksumMismatch(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRawChecksum("b", "k", data(70_000), "CRC32C")
	obj := listed(t, f, "b", "k")
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject {
			return &s3fake.FaultAction{CorruptChecksum: true}
		}
		return nil
	})
	r, _, err := readAll(t, f, obj)
	if !errors.Is(err, ErrChecksum) {
		t.Fatalf("err = %v, want ErrChecksum", err)
	}
	if r.Checked() {
		t.Error("Checked after a mismatch")
	}
	// a mismatch is not a broken read, and is not retried
	if n := len(f.Calls(s3fake.OpGetObject)); n != 1 {
		t.Errorf("%d GETs, want 1", n)
	}
}

func TestReaderCompositeChecksumNotChecked(t *testing.T) {
	f := s3fake.New(t, "b")
	parts := [][]byte{data(40_000), data(30_000)}
	want := slices.Concat(parts...)

	f.PutRawParts("b", "composite", parts, "CRC32")
	r, got, err := readAll(t, f, listed(t, f, "b", "composite"))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("err %v", err)
	}
	if r.Checked() || r.ChecksumAlgorithm() != "" {
		t.Errorf("composite: checked %v algo %q", r.Checked(), r.ChecksumAlgorithm())
	}

	// CRC64NVME composes into a checksum of the whole object
	f.PutRawParts("b", "full", parts, "CRC64NVME")
	r, got, err = readAll(t, f, listed(t, f, "b", "full"))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("err %v", err)
	}
	if !r.Checked() || r.ChecksumAlgorithm() != "CRC64NVME" {
		t.Errorf("full: checked %v algo %q", r.Checked(), r.ChecksumAlgorithm())
	}
}

func TestReaderChecksumNeedsFullObjectType(t *testing.T) {
	parts := [][]byte{data(40_000), data(30_000)}

	// a composite checksum without its suffix decodes, but its type
	// says it is not the object's
	f := s3fake.New(t, "b")
	f.GetChecksumNoSuffix = true
	f.PutRawParts("b", "k", parts, "SHA256")
	r, _, err := readAll(t, f, listed(t, f, "b", "k"))
	if err != nil || r.Checked() || r.ChecksumAlgorithm() != "" {
		t.Errorf("unsuffixed composite: err %v checked %v algo %q", err, r.Checked(), r.ChecksumAlgorithm())
	}

	// with no type at all, even a single-part checksum is not trusted
	g := s3fake.New(t, "b")
	g.GetChecksumNoType = true
	g.PutRawChecksum("b", "k", data(1000), "CRC32C")
	r, _, err = readAll(t, g, listed(t, g, "b", "k"))
	if err != nil || r.Checked() || r.ChecksumAlgorithm() != "" {
		t.Errorf("no type: err %v checked %v algo %q", err, r.Checked(), r.ChecksumAlgorithm())
	}
}
