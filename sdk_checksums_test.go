package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// Only the algorithm s3up asked for may go on the wire.  Some
// S3-compatible servers reject a checksum header they did not expect, and
// the fear that a newer SDK would add one is what kept s3up pinned to
// v1.60.1.
//
// Note what this test does and does not show.  It pins the invariant, so an
// SDK that starts adding a checksum of its own fails here.  It does not
// show that the RequestChecksumCalculation setting in processFlags is
// load-bearing: measured against v1.119.1, removing that setting changes no
// header and leaves both the fake and MinIO suites passing, because s3up
// names an algorithm on every request that carries a body checksum.
func TestOnlyTheRequestedChecksumIsSent(t *testing.T) {
	algos := []struct {
		flag   string
		header string
	}{
		{"sha256", "x-amz-checksum-sha256"},
		{"sha1", "x-amz-checksum-sha1"},
		{"crc32", "x-amz-checksum-crc32"},
		{"crc32c", "x-amz-checksum-crc32c"},
		{"crc64nvme", "x-amz-checksum-crc64nvme"},
	}

	sizes := []struct {
		name string
		n    int
		ops  []string
	}{
		{"single-part", 1 << 10, []string{s3fake.OpPutObject}},
		{"multi-part", 3 * int(MinPartSize), []string{s3fake.OpUploadPart, s3fake.OpCompleteMultipartUpload}},
	}

	for _, a := range algos {
		for _, s := range sizes {
			t.Run(fmt.Sprintf("%s/%s", a.flag, s.name), func(t *testing.T) {
				e := newTestS3(t)
				f := e.requireFake(t)

				key := e.Key("obj")
				r := runCLI(t, e, testData(s.n, 41), "-bucket", e.Bucket,
					"-key", key, "-part-size", "5MiB",
					"-checksum", a.flag)

				if r.Code != exitOK {
					t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
				}

				seen := 0
				for _, op := range s.ops {
					for _, c := range f.Calls(op) {
						if len(c.ChecksumHeaders) == 0 {
							continue
						}
						seen++
						want := []string{a.header}
						if !slices.Equal(c.ChecksumHeaders, want) {
							t.Errorf("%s part %d carried %v, want %v",
								c.Op, c.PartNumber, c.ChecksumHeaders, want)
						}
					}
				}
				if seen == 0 {
					t.Errorf("no request carried a checksum header at all; "+
						"the test proved nothing (ops: %v)", s.ops)
				}
			})
		}
	}
}

// The fake refuses aws-chunked bodies, so an SDK that starts streaming
// trailing checksums fails loudly rather than silently.  This asserts the
// ordinary path does not use it, which is the other half of the same
// concern.
func TestNoAwsChunkedEncoding(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)

	key := e.Key("obj")
	r := runCLI(t, e, testData(3*int(MinPartSize), 42), "-bucket", e.Bucket,
		"-key", key, "-part-size", "5MiB")

	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	for _, op := range []string{s3fake.OpPutObject, s3fake.OpUploadPart} {
		for _, c := range f.Calls(op) {
			if c.Status == 501 {
				t.Errorf("%s was rejected as aws-chunked", c.Op)
			}
		}
	}
	if strings.Contains(r.Stderr, "NotImplemented") {
		t.Errorf("stderr reports NotImplemented:\n%s", r.Stderr)
	}
}
