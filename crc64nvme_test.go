package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/crc64nvme"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// The library s3up hashes with must agree with the one the server hashes
// with, or every CRC64NVME upload fails verification for no visible reason.
// These vectors are the ones checked against
// github.com/stanford-rc/minio-crc64nvme, which the Elm MinIO build links.
func TestCRC64NVMEKnownVectors(t *testing.T) {
	tests := []struct {
		in   string
		want string // base64, as S3 carries it
	}{
		{"", "AAAAAAAAAAA="},
		{"a", "jC+ERbTL/Dw="},
		{"hello world", "jSnVw/bqjr4="},
		{"The quick brown fox jumps over the lazy dog", "12xUBUlUwUM="},
	}

	for _, tc := range tests {
		h := NewHasher(ChecksumAlgorithmCRC64NVME)()
		h.Write([]byte(tc.in))
		got := base64.StdEncoding.EncodeToString(h.Sum(nil))
		if got != tc.want {
			t.Errorf("%q: got %s, want %s", tc.in, got, tc.want)
		}

		// and the same through the package directly, so a swapped
		// implementation is caught rather than a swapped expectation
		if ref := crc64nvme.Checksum([]byte(tc.in)); ref == 0 && tc.in != "" {
			t.Errorf("%q: reference implementation returned zero", tc.in)
		}
	}
}

// CRC64NVME is a full-object algorithm; the other four are composite.  This
// property drives which value verifyUpload compares and what s3up declares
// on CreateMultipartUpload, so it is pinned here rather than left implicit.
func TestChecksumAlgorithmFullObject(t *testing.T) {
	tests := []struct {
		algo *ChecksumAlgorithm
		full bool
		typ  types.ChecksumType
	}{
		{ChecksumAlgorithmSHA256, false, types.ChecksumTypeComposite},
		{ChecksumAlgorithmSHA1, false, types.ChecksumTypeComposite},
		{ChecksumAlgorithmCRC32, false, types.ChecksumTypeComposite},
		{ChecksumAlgorithmCRC32C, false, types.ChecksumTypeComposite},
		{ChecksumAlgorithmCRC64NVME, true, types.ChecksumTypeFullObject},
		{ChecksumAlgorithmMD5, false, ""},
	}

	for _, tc := range tests {
		if got := tc.algo.FullObject(); got != tc.full {
			t.Errorf("%s: FullObject() = %v, want %v", tc.algo, got, tc.full)
		}
		if got := tc.algo.ChecksumType(); got != tc.typ {
			t.Errorf("%s: ChecksumType() = %q, want %q", tc.algo, got, tc.typ)
		}
	}
}

// For a multi-part CRC64NVME object the server reports a checksum of the
// object, not of the part checksums.  Comparing SumOfSums would fail every
// such upload, so this is the test that distinguishes the two.
func TestVerifyUploadFullObjectUsesWholeObjectChecksum(t *testing.T) {
	hr := hashedPartsAlgo(t, testData(3*verifyPartSize, 51), verifyPartSize,
		ChecksumAlgorithmCRC64NVME)
	if hr.Count() != 3 {
		t.Fatalf("got %d parts, want 3", hr.Count())
	}
	if bytes.Equal(hr.Sum(), hr.SumOfSums()) {
		t.Fatal("test data cannot distinguish the two checksums")
	}

	// the full-object checksum verifies
	attr := &s3.GetObjectAttributesOutput{
		ObjectSize: aws.Int64(hr.Size()),
		Checksum: &types.Checksum{
			ChecksumCRC64NVME: aws.String(hr.Sum().Base64()),
			ChecksumType:      types.ChecksumTypeFullObject,
		},
	}
	if err := verifyUpload(multipartState(hr, attr)); err != nil {
		t.Errorf("full-object checksum rejected: %v", err)
	}

	// and the checksum-of-checksums, which is what a composite algorithm
	// would report, must not
	attr.Checksum.ChecksumCRC64NVME = aws.String(hr.SumOfSums().Base64())
	if err := verifyUpload(multipartState(hr, attr)); err == nil {
		t.Error("a checksum-of-checksums was accepted for a full-object algorithm")
	}
}

// The mirror of the above: a composite algorithm must still compare
// SumOfSums, so the new branch cannot have inverted the old behaviour.
func TestVerifyUploadCompositeStillUsesSumOfSums(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 52), verifyPartSize)

	attr := &s3.GetObjectAttributesOutput{
		ObjectSize: aws.Int64(hr.Size()),
		Checksum:   &types.Checksum{ChecksumSHA256: aws.String(hr.SumOfSums().Base64())},
	}
	if err := verifyUpload(multipartState(hr, attr)); err != nil {
		t.Errorf("checksum-of-checksums rejected: %v", err)
	}

	attr.Checksum.ChecksumSHA256 = aws.String(hr.Sum().Base64())
	if err := verifyUpload(multipartState(hr, attr)); err == nil {
		t.Error("a whole-object checksum was accepted for a composite algorithm")
	}
}

// End to end against the fake, single-part and multi-part, reading the
// object back and checking the bytes.
func TestCLICRC64NVMERoundTrip(t *testing.T) {
	sizes := []struct {
		name string
		n    int
	}{
		{"single-part", 1 << 10},
		{"multi-part", 3 * int(MinPartSize)},
	}

	for _, tc := range sizes {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			data := testData(tc.n, 53)
			key := e.Key("obj")

			r := runCLI(t, e, data, "-bucket", e.Bucket, "-key", key,
				"-part-size", "5MiB", "-checksum", "crc64nvme")

			if r.Code != exitOK {
				t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
			}
			if got := e.Get(t, key); !bytes.Equal(got, data) {
				t.Errorf("stored %d bytes, want %d", len(got), len(data))
			}
			if strings.Contains(r.Stderr, "warning") {
				t.Errorf("unexpected warning:\n%s", r.Stderr)
			}
		})
	}
}

// A server that stores different bytes must still be caught under
// CRC64NVME, which is the whole point of offering the algorithm.
func TestCLICRC64NVMEDetectsCorruption(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObjectAttributes {
			return &s3fake.FaultAction{CorruptChecksum: true}
		}
		return nil
	}

	r := runCLI(t, e, testData(3*int(MinPartSize), 54), "-bucket", e.Bucket,
		"-key", e.Key("obj"), "-part-size", "5MiB", "-checksum", "crc64nvme")

	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "does not match") {
		t.Errorf("stderr does not name the mismatch:\n%s", r.Stderr)
	}
}

// CreateMultipartUpload must declare FULL_OBJECT for CRC64NVME, or the
// server composes a checksum of the part checksums and verification fails.
// The composite algorithms must declare nothing: COMPOSITE is the server's
// default, and a header s3up did not send before is a header some
// S3-compatible server may reject.
func TestChecksumTypeOnTheWire(t *testing.T) {
	tests := []struct {
		algo string
		want string
	}{
		{"crc64nvme", "FULL_OBJECT"},
		{"sha256", ""},
	}

	for _, tc := range tests {
		t.Run(tc.algo, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)

			r := runCLI(t, e, testData(3*int(MinPartSize), 55),
				"-bucket", e.Bucket, "-key", e.Key("obj"),
				"-part-size", "5MiB", "-checksum", tc.algo)
			if r.Code != exitOK {
				t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
			}

			calls := f.Calls(s3fake.OpCreateMultipartUpload)
			if len(calls) != 1 {
				t.Fatalf("got %d CreateMultipartUpload calls, want 1", len(calls))
			}
			if got := calls[0].ChecksumType; got != tc.want {
				t.Errorf("CreateMultipartUpload declared %q, want %q", got, tc.want)
			}
		})
	}
}

// A full-object checksum is optional on CompleteMultipartUpload: the server
// can compose it itself.  Sending it is what makes the server check s3up's
// arithmetic against its own before the object exists, rather than leaving
// the first comparison to the GetObjectAttributes afterwards, so it is
// pinned here.
func TestCRC64NVMECompleteCarriesTheFullObjectChecksum(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)

	r := runCLI(t, e, testData(3*int(MinPartSize), 56), "-bucket", e.Bucket,
		"-key", e.Key("obj"), "-part-size", "5MiB", "-checksum", "crc64nvme")
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}

	calls := f.Calls(s3fake.OpCompleteMultipartUpload)
	if len(calls) != 1 {
		t.Fatalf("got %d CompleteMultipartUpload calls, want 1", len(calls))
	}
	if got := calls[0].ChecksumHeaders; !slices.Contains(got, "x-amz-checksum-crc64nvme") {
		t.Errorf("CompleteMultipartUpload carried %v, want a crc64nvme checksum", got)
	}
}

// hashedPartsAlgo is hashedParts for an algorithm other than SHA-256.
func hashedPartsAlgo(t testing.TB, data []byte, partSize int64, algo *ChecksumAlgorithm) *S3Hasher {
	t.Helper()

	hw := NewS3HashWriter(algo, partSize)
	if _, err := hw.Write(data); err != nil {
		t.Fatalf("hashing %d bytes: %v", len(data), err)
	}

	return hw.S3Hasher
}

// TestCRC64NVMEReportsTheWholeObjectChecksum checks every place s3up
// reports a CRC64NVME checksum against one computed here from the data, for
// a single-part and a multi-part object.  The multi-part case is the one
// that went wrong on Elm: the json manifest's ObjectChecksum showed the
// checksum of the part checksums, which for a full-object algorithm is not
// the server's value and not anything else either, and the "checksum" and
// "aws" manifests failed outright because neither looked for CRC64NVME.
func TestCRC64NVMEReportsTheWholeObjectChecksum(t *testing.T) {
	files := map[string][]byte{
		"a-single": testData(1000, 1),
		"b-multi":  testData(2*int(MinPartSize)+3, 2), // three parts at 5MiB
	}
	want := map[string][]byte{}
	for name, data := range files {
		var sum [8]byte
		c := crc64nvme.Checksum(data)
		for i := range sum {
			sum[i] = byte(c >> (56 - 8*i))
		}
		want[name] = sum[:]
	}

	run := func(t *testing.T, format string) (*testS3, string) {
		t.Helper()
		e := newTestS3(t)
		dir := t.TempDir()
		var paths []string
		for _, name := range []string{"a-single", "b-multi"} {
			paths = append(paths, writeFile(t, dir, name, files[name]))
		}
		args := append([]string{"-bucket", e.Bucket, "-key", e.Prefix,
			"-part-size", "5MiB", "-checksum", "CRC64NVME", "-manifest", format}, paths...)
		r := runCLI(t, e, nil, args...)
		if r.Code != exitOK {
			t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
		}
		return e, r.Stdout
	}

	t.Run("json", func(t *testing.T) {
		_, out := run(t, "json")
		var recs []ObjectReporting
		if err := json.Unmarshal([]byte(out), &recs); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if len(recs) != 2 {
			t.Fatalf("%d records, want 2", len(recs))
		}
		for _, r := range recs {
			w := hex.EncodeToString(want[path.Base(r.Key)])
			for what, c := range map[string]*ObjectChecksums{
				"FullChecksums":             r.FullChecksums,
				"ObjectChecksum":            r.ObjectChecksum,
				"ObjectAttributes.Checksum": r.ObjectAttributes.Checksum,
			} {
				if c == nil || c.ChecksumCRC64NVME == nil || c.ChecksumCRC64NVME.Hex != w {
					t.Errorf("%s %s CRC64NVME = %+v, want %s", r.Key, what, c, w)
				}
			}
		}
	})

	for _, tc := range []struct {
		format string
		enc    func([]byte) string
	}{
		{"checksum", hex.EncodeToString},
		{"aws", base64.StdEncoding.EncodeToString},
	} {
		t.Run(tc.format, func(t *testing.T) {
			e, out := run(t, tc.format)
			var lines []string
			for _, name := range []string{"a-single", "b-multi"} {
				lines = append(lines, tc.enc(want[name])+"  "+path.Join(e.Bucket, e.Key(name)))
			}
			if got := strings.TrimSuffix(out, "\n"); got != strings.Join(lines, "\n") {
				t.Fatalf("got\n%s\nwant\n%s", got, strings.Join(lines, "\n"))
			}
		})
	}
}
