package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

func TestCLIUsageErrors(t *testing.T) {
	tests := [][]string{
		{},                                     // missing -bucket
		{"-bucket", "b", "-checksum", "MD5"},   // bad checksum
		{"-bucket", "b", "-part-size", "1MiB"}, // part too small
		{"-bucket", "b", "-no-such-flag"},      // unknown flag
		{"-bucket", "b"},                       // stdin without -key
		{"-bucket", "b", "-key", "prefix/"},    // stdin with a prefix key
	}
	for _, args := range tests {
		r := runCLI(t, nil, nil, args...)
		if r.Code != exitUsage {
			t.Errorf("%q: exit %d, want %d\nstderr: %s", args, r.Code, exitUsage, r.Stderr)
		}
	}
}

func TestCLIUploadFilesAndStdin(t *testing.T) {
	e := newTestS3(t)
	dir := t.TempDir()
	a := testData(3*int(MinPartSize)/2, 1) // multi-part at the 5MiB minimum
	b := testData(1000, 2)
	writeFile(t, dir, "a.bin", a)
	writeFile(t, dir, "b.bin", b)

	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Prefix,
		"-part-size", "5MiB", "-manifest", "json",
		filepath.Join(dir, "*.bin"))
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if got := e.Get(t, e.Key("a.bin")); !bytes.Equal(got, a) {
		t.Error("a.bin differs")
	}
	if got := e.Get(t, e.Key("b.bin")); !bytes.Equal(got, b) {
		t.Error("b.bin differs")
	}

	var recs []ObjectReporting
	if err := json.Unmarshal([]byte(r.Stdout), &recs); err != nil {
		t.Fatalf("manifest is not a JSON array: %v\n%s", err, r.Stdout)
	}
	if len(recs) != 2 {
		t.Fatalf("manifest has %d records, want 2", len(recs))
	}

	// stdin
	s := testData(12345, 3)
	r = runCLI(t, e, s, "-bucket", e.Bucket, "-key", e.Key("stdin.bin"))
	if r.Code != exitOK {
		t.Fatalf("stdin: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if got := e.Get(t, e.Key("stdin.bin")); !bytes.Equal(got, s) {
		t.Error("stdin.bin differs")
	}
}

// Defect 1: with a non-prefix -key, a glob matching two regular files sent
// the second file to the same key as the first.
func TestCLINonPrefixKeyRefusesSeveralFiles(t *testing.T) {
	e := newTestS3(t)
	dir := t.TempDir()
	writeFile(t, dir, "a", []byte("first"))
	writeFile(t, dir, "b", []byte("second"))

	key := e.Key("single")
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", key, filepath.Join(dir, "*"))
	if r.Code == exitOK {
		t.Errorf("exit 0, want failure\nstderr: %s", r.Stderr)
	}
	if e.Exists(t, key) {
		t.Errorf("%s was written although the command was ambiguous: %q",
			key, e.Get(t, key))
	}
}

// A glob with no matches, or an unreadable path, must fail the run.
func TestCLIMissingSourceFails(t *testing.T) {
	e := newTestS3(t)
	dir := t.TempDir()
	writeFile(t, dir, "present", []byte("x"))

	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Prefix,
		filepath.Join(dir, "present"), filepath.Join(dir, "absent-*"))
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !e.Exists(t, e.Key("present")) {
		t.Error("the readable source should still have been uploaded")
	}
}

// Defect 2: a failed upload exited 0.
func TestCLIFailedUploadExitsNonZero(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpPutObject {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	}

	r := runCLI(t, e, []byte("data"), "-bucket", e.Bucket, "-key", e.Key("obj"))
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
}

// Defect 3: a server-reported checksum that differs from s3up's own was not
// noticed.
func TestCLIVerificationMismatchFails(t *testing.T) {
	for _, size := range []int{1000, 3 * int(MinPartSize)} {
		e := newTestS3(t)
		f := e.requireFake(t)
		f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpGetObjectAttributes {
				return &s3fake.FaultAction{CorruptChecksum: true}
			}
			return nil
		}

		r := runCLI(t, e, testData(size, 9), "-bucket", e.Bucket,
			"-key", e.Key("obj"), "-part-size", "5MiB", "-manifest", "json")
		if r.Code != exitFailure {
			t.Errorf("size %d: exit %d, want %d\nstderr: %s", size, r.Code, exitFailure, r.Stderr)
		}
		if strings.Contains(r.Stdout, `"Key"`) {
			t.Errorf("size %d: unverified object listed in manifest:\n%s", size, r.Stdout)
		}
	}
}

func TestCLIVerificationSizeMismatchFails(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObjectAttributes {
			return &s3fake.FaultAction{CorruptSize: true}
		}
		return nil
	}
	r := runCLI(t, e, []byte("data"), "-bucket", e.Bucket, "-key", e.Key("obj"))
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
}

// Some servers report a multi-part checksum as "<base64>-<parts>".
func TestCLIVerificationCompositeSuffix(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.CompositeSuffix = true
	r := runCLI(t, e, testData(3*int(MinPartSize), 4), "-bucket", e.Bucket,
		"-key", e.Key("obj"), "-part-size", "5MiB")
	if r.Code != exitOK {
		t.Errorf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
}

// Defect 4: zero concurrency started no workers and hung.
func TestCLIZeroConcurrencyDoesNotHang(t *testing.T) {
	for _, flag := range []string{"-concurrent-objects", "-concurrent-parts"} {
		e := newTestS3(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		r := runCLIContext(t, ctx, e, []byte("data"), "-bucket", e.Bucket,
			"-key", e.Key("obj"), flag, "0")
		hung := ctx.Err() != nil
		cancel()
		if hung {
			t.Fatalf("%s 0: run did not finish within 10s", flag)
		}
		if r.Code != exitOK {
			t.Errorf("%s 0: exit %d\nstderr: %s", flag, r.Code, r.Stderr)
		}
	}
}

// With neither a size nor a checksum reported there is nothing to verify.
func TestCLIVerificationNothingReported(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	// an empty object (size omitted) uploaded with no checksum header is
	// not possible through s3up, so strip the checksum from the response
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObjectAttributes {
			return &s3fake.FaultAction{OmitChecksum: true}
		}
		return nil
	}
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Key("empty"))
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
}
