package main

import (
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stanford-rc/s3up/internal/packmanifest"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// NewObjectChecksums is handed GetObjectAttributesOutput.Checksum straight
// from the server response, and that field is nil whenever the server
// reported no checksum.  A nil *types.Checksum stored in an interface is not
// == nil, so the guard at the top of the function does not catch it and the
// type switch below hands back a nil pointer to dereference.
//
// verify.go deliberately treats "size reported, no checksum" as a warning
// rather than a failure, so this is a case s3up is documented to survive.
func TestNewObjectChecksumsNilChecksum(t *testing.T) {
	var c *types.Checksum

	got, err := NewObjectChecksums(c)
	if err != nil {
		t.Fatalf("NewObjectChecksums(nil *types.Checksum): %v", err)
	}
	if got != nil {
		t.Errorf("got %#v, want nil", got)
	}
}

// A server may answer with an empty Checksum element instead of leaving it
// out.  That is still the absence of a checksum, not a malformed one, and it
// must not fail the run after the bytes are safely stored.
func TestNewObjectChecksumsEmptyChecksum(t *testing.T) {
	got, err := NewObjectChecksums(&types.Checksum{})
	if err != nil {
		t.Fatalf("NewObjectChecksums(&types.Checksum{}): %v", err)
	}
	if got != nil {
		t.Errorf("got %#v, want nil", got)
	}
}

// End to end: a server that stores the object correctly but reports no
// checksum from GetObjectAttributes must leave s3up running.  The upload has
// already succeeded by this point, so a crash here strands the object's
// multi-part upload and reports an exit code that means "bad command line".
func TestCLINoServerChecksumDoesNotCrash(t *testing.T) {
	tests := []struct {
		name string
		size int
	}{
		{"single-part", 1 << 10},
		{"multi-part", 3 * int(MinPartSize)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpGetObjectAttributes {
					return &s3fake.FaultAction{OmitChecksum: true}
				}
				return nil
			}

			key := e.Key("obj")
			r := runCLI(t, e, testData(tc.size, 3), "-bucket", e.Bucket,
				"-key", key, "-part-size", "5MiB")

			if r.Code != exitOK {
				t.Errorf("exit %d, want %d\nstderr: %s",
					r.Code, exitOK, r.Stderr)
			}
			if !e.Exists(t, key) {
				t.Errorf("object %s is missing after a reported success", key)
			}
			if ups := e.PendingUploads(t); len(ups) != 0 {
				t.Errorf("%d incomplete multi-part uploads left behind", len(ups))
			}
		})
	}
}

// The same case in pack mode, where the crash would happen with volumes
// already uploaded and the run manifest not yet written: the volumes would be
// left in the bucket with nothing describing them.
func TestCLIPackNoServerChecksumDoesNotCrash(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObjectAttributes {
			return &s3fake.FaultAction{OmitChecksum: true}
		}
		return nil
	}

	_, paths := packTree(t, []packFile{
		{"a", testData(1<<20, 1)},
		{"b", testData(1<<20, 2)},
	})
	prefix := e.Key("run/")

	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitOK, r.Stderr)
	}
	if !e.Exists(t, prefix+packmanifest.FileName) {
		t.Errorf("no run manifest at %s", prefix+packmanifest.FileName)
	}
}

// A reported failure must still name a cause.  This guards the exit code the
// help text documents: 2 means a usage error, and a runtime crash must never
// be mistaken for one.
func TestCLIFailureIsNotReportedAsUsageError(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	}

	r := runCLI(t, e, threeParts(17), "-bucket", e.Bucket,
		"-key", e.Key("obj"), "-part-size", "5MiB")

	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "AccessDenied") {
		t.Errorf("stderr never names the cause:\n%s", r.Stderr)
	}
}
