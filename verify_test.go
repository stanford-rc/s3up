package main

import (
	"bytes"
	"log"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// verifyPartSize is small enough to make multi-part test data cheap.  The
// uploader's real minimum does not apply: nothing here talks to a server.
const verifyPartSize = 8

// hashedParts returns an S3Hasher that has read data as partSize parts, the
// way the uploader would have while spooling it.
func hashedParts(t testing.TB, data []byte, partSize int64) *S3Hasher {
	t.Helper()

	hw := NewS3HashWriter(ChecksumAlgorithmSHA256, partSize)
	if _, err := hw.Write(data); err != nil {
		t.Fatalf("hashing %d bytes: %v", len(data), err)
	}

	return hw.S3Hasher
}

// honestParts returns what a correct server would report for hr.
func honestParts(hr *S3Hasher) *types.GetObjectAttributesParts {
	op := &types.GetObjectAttributesParts{
		TotalPartsCount: aws.Int32(int32(hr.Count())),
		IsTruncated:     aws.Bool(false),
	}

	for i := 1; i <= hr.Count(); i++ {
		n := int32(i)
		op.Parts = append(op.Parts, types.ObjectPart{
			PartNumber:     aws.Int32(n),
			Size:           aws.Int64(hr.PartSize(n)),
			ChecksumSHA256: aws.String(hr.SumPart(n).Base64()),
		})
	}

	return op
}

// multipartState builds the state of a completed multi-part upload whose
// server reported attr.
func multipartState(hr *S3Hasher, attr *s3.GetObjectAttributesOutput) *S3UploadState {
	return &S3UploadState{
		hr: hr,
		create: &s3.CreateMultipartUploadInput{
			Bucket: aws.String("bucket"),
			Key:    aws.String("key"),
		},
		createOutput: &s3.CreateMultipartUploadOutput{
			UploadId: aws.String("upload-id"),
		},
		objectAttributesOutput: attr,
		mu:                     &sync.Mutex{},
	}
}

// captureLog returns whatever fn wrote through the log package.
func captureLog(t testing.TB, fn func()) string {
	t.Helper()

	var buf bytes.Buffer
	out, flags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	defer func() {
		log.SetOutput(out)
		log.SetFlags(flags)
	}()

	fn()

	return buf.String()
}

// An honest server must verify cleanly and say nothing.
func TestVerifyUploadHonestServer(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 1), verifyPartSize)
	if hr.Count() != 3 {
		t.Fatalf("test data gave %d parts, want 3", hr.Count())
	}

	attr := &s3.GetObjectAttributesOutput{
		ObjectSize:  aws.Int64(hr.Size()),
		Checksum:    &types.Checksum{ChecksumSHA256: aws.String(hr.SumOfSums().Base64())},
		ObjectParts: honestParts(hr),
	}

	var err error
	out := captureLog(t, func() { err = verifyUpload(multipartState(hr, attr)) })

	if err != nil {
		t.Fatalf("verifyUpload: %v", err)
	}
	if out != "" {
		t.Errorf("unexpected log output: %q", out)
	}
}

// A server that answers with a parts element carrying no parts has told s3up
// nothing at all about the stored bytes.  Counting that as a verification is
// the dangerous reading: the object size alone cannot tell correct content
// from corrupt content of the same length, and s3up stays silent about it.
func TestVerifyUploadEmptyPartListIsNotVerified(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 2), verifyPartSize)

	attr := &s3.GetObjectAttributesOutput{
		ObjectSize: aws.Int64(hr.Size()),
		// no object checksum, and a parts element with no parts in it
		ObjectParts: &types.GetObjectAttributesParts{
			TotalPartsCount: aws.Int32(int32(hr.Count())),
		},
	}

	var err error
	out := captureLog(t, func() { err = verifyUpload(multipartState(hr, attr)) })

	// the size matched, so by the documented contract this is a warning
	// rather than a failure; what it must not be is silence
	if err != nil {
		t.Fatalf("verifyUpload: %v", err)
	}
	if !strings.Contains(out, "warning") {
		t.Errorf("an object with no checksum evidence was accepted silently;"+
			" verifyUpload compared nothing but the size\nlog: %q", out)
	}
}

// Parts that carry no checksum for the configured algorithm are the same
// situation: the sizes line up but nothing pins down the content.
func TestVerifyUploadPartsWithoutChecksumsAreNotVerified(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 3), verifyPartSize)

	op := honestParts(hr)
	for i := range op.Parts {
		op.Parts[i].ChecksumSHA256 = nil
	}

	attr := &s3.GetObjectAttributesOutput{
		ObjectSize:  aws.Int64(hr.Size()),
		ObjectParts: op,
	}

	var err error
	out := captureLog(t, func() { err = verifyUpload(multipartState(hr, attr)) })

	if err != nil {
		t.Fatalf("verifyUpload: %v", err)
	}
	if !strings.Contains(out, "warning") {
		t.Errorf("parts carrying no checksums were accepted as verified\nlog: %q", out)
	}
}

// GetObjectAttributes pages its part list.  A server that returns the first
// page and sets IsTruncated has not described the rest of the object, so a
// run that checked only that page must not call the object verified.
func TestVerifyUploadTruncatedPartListIsNotFullyVerified(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 4), verifyPartSize)

	op := honestParts(hr)
	op.Parts = op.Parts[:1]
	op.IsTruncated = aws.Bool(true)

	attr := &s3.GetObjectAttributesOutput{
		ObjectSize:  aws.Int64(hr.Size()),
		ObjectParts: op,
	}

	var err error
	out := captureLog(t, func() { err = verifyUpload(multipartState(hr, attr)) })

	if err != nil {
		t.Fatalf("verifyUpload: %v", err)
	}
	if !strings.Contains(out, "warning") {
		t.Errorf("a truncated part list was treated as full verification\nlog: %q", out)
	}
}

// A whole-object checksum covers every part, so a truncated part list
// alongside a matching checksum-of-checksums is still a complete check and
// must not be downgraded to a warning.
func TestVerifyUploadObjectChecksumCoversTruncatedParts(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 5), verifyPartSize)

	op := honestParts(hr)
	op.Parts = op.Parts[:1]
	op.IsTruncated = aws.Bool(true)

	attr := &s3.GetObjectAttributesOutput{
		ObjectSize:  aws.Int64(hr.Size()),
		Checksum:    &types.Checksum{ChecksumSHA256: aws.String(hr.SumOfSums().Base64())},
		ObjectParts: op,
	}

	var err error
	out := captureLog(t, func() { err = verifyUpload(multipartState(hr, attr)) })

	if err != nil {
		t.Fatalf("verifyUpload: %v", err)
	}
	if out != "" {
		t.Errorf("unexpected log output: %q", out)
	}
}

// Nothing reported at all stays a failure.
func TestVerifyUploadNothingReported(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 6), verifyPartSize)

	err := verifyUpload(multipartState(hr, &s3.GetObjectAttributesOutput{}))
	if err == nil {
		t.Fatal("verifyUpload accepted an object the server said nothing about")
	}
}

// verifyParts is what catches a server storing the wrong bytes for one part
// of an otherwise correct object.  Each case here must be rejected; without
// them the function's whole body can be replaced by a success and the suite
// still passes.
func TestVerifyPartsRejectsMismatches(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 7), verifyPartSize)
	if hr.Count() != 3 {
		t.Fatalf("test data gave %d parts, want 3", hr.Count())
	}

	tests := []struct {
		name string
		want string
		mut  func(op *types.GetObjectAttributesParts)
	}{
		{
			name: "wrong part count",
			want: "parts",
			mut: func(op *types.GetObjectAttributesParts) {
				op.TotalPartsCount = aws.Int32(2)
			},
		},
		{
			name: "wrong part size",
			want: "bytes",
			mut: func(op *types.GetObjectAttributesParts) {
				op.Parts[1].Size = aws.Int64(*op.Parts[1].Size + 1)
			},
		},
		{
			name: "wrong part checksum",
			want: "does not match",
			mut: func(op *types.GetObjectAttributesParts) {
				other := hashedParts(t, []byte("different"), verifyPartSize)
				op.Parts[1].ChecksumSHA256 = aws.String(other.SumPart(1).Base64())
			},
		},
		{
			name: "part number out of range",
			want: "unexpected part",
			mut: func(op *types.GetObjectAttributesParts) {
				op.Parts[2].PartNumber = aws.Int32(99)
			},
		},
		{
			name: "part number zero",
			want: "unexpected part",
			mut: func(op *types.GetObjectAttributesParts) {
				op.Parts[0].PartNumber = aws.Int32(0)
			},
		},
		{
			name: "undecodable checksum",
			want: "invalid checksum",
			mut: func(op *types.GetObjectAttributesParts) {
				op.Parts[0].ChecksumSHA256 = aws.String("not base64 !!")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			op := honestParts(hr)
			tc.mut(op)

			_, err := verifyParts(hr, op)
			if err == nil {
				t.Fatalf("verifyParts accepted %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

// The honest case must pass, and must report that every part was compared:
// that count is what tells verifyUpload how much of the object is covered.
func TestVerifyPartsCountsWhatItCompared(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 8), verifyPartSize)

	n, err := verifyParts(hr, honestParts(hr))
	if err != nil {
		t.Fatalf("verifyParts: %v", err)
	}
	if n != hr.Count() {
		t.Errorf("compared %d parts, want %d", n, hr.Count())
	}

	// parts the server listed without checksums compare nothing
	op := honestParts(hr)
	for i := range op.Parts {
		op.Parts[i].ChecksumSHA256 = nil
	}

	n, err = verifyParts(hr, op)
	if err != nil {
		t.Fatalf("verifyParts: %v", err)
	}
	if n != 0 {
		t.Errorf("compared %d parts, want 0", n)
	}

	// so does a part list the server cut short
	op = honestParts(hr)
	op.Parts = op.Parts[:1]
	op.IsTruncated = aws.Bool(true)

	n, err = verifyParts(hr, op)
	if err != nil {
		t.Fatalf("verifyParts: %v", err)
	}
	if n != 1 {
		t.Errorf("compared %d parts, want 1", n)
	}
}

// A whole-object checksum that does not match is a failure, single-part or
// multi-part.
func TestVerifyUploadRejectsWrongObjectChecksum(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 9), verifyPartSize)
	other := hashedParts(t, testData(3*verifyPartSize, 10), verifyPartSize)

	attr := &s3.GetObjectAttributesOutput{
		ObjectSize:  aws.Int64(hr.Size()),
		Checksum:    &types.Checksum{ChecksumSHA256: aws.String(other.SumOfSums().Base64())},
		ObjectParts: honestParts(hr),
	}

	if err := verifyUpload(multipartState(hr, attr)); err == nil {
		t.Fatal("verifyUpload accepted a mismatched object checksum")
	}
}

// A size that does not match is a failure before anything else is looked at.
func TestVerifyUploadRejectsWrongSize(t *testing.T) {
	hr := hashedParts(t, testData(3*verifyPartSize, 11), verifyPartSize)

	attr := &s3.GetObjectAttributesOutput{
		ObjectSize:  aws.Int64(hr.Size() + 1),
		Checksum:    &types.Checksum{ChecksumSHA256: aws.String(hr.SumOfSums().Base64())},
		ObjectParts: honestParts(hr),
	}

	if err := verifyUpload(multipartState(hr, attr)); err == nil {
		t.Fatal("verifyUpload accepted a mismatched object size")
	}
}
