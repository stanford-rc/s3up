package main

import (
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func stateWithParts(t *testing.T, nparts int, have ...int32) *S3UploadState {
	t.Helper()
	const partSize = 16
	hw := NewS3HashWriter(ChecksumAlgorithmSHA256, partSize)
	hw.Write(testData(nparts*partSize, 1))

	st := &S3UploadState{
		hr: hw.S3Hasher,
		create: &s3.CreateMultipartUploadInput{
			Bucket: aws.String("b"), Key: aws.String("k"),
		},
		createOutput:      &s3.CreateMultipartUploadOutput{UploadId: aws.String("u")},
		uploadPartOutputs: map[int32]*s3.UploadPartOutput{},
		uploadPartErrors:  map[int32]error{},
		mu:                &sync.Mutex{},
	}
	for _, n := range have {
		n := n
		st.setPartResults(&n, &s3.UploadPartOutput{ETag: aws.String("e")}, nil)
	}
	return st
}

func TestCompletePartsInOrder(t *testing.T) {
	st := stateWithParts(t, 3, 3, 1, 2)
	in, err := st.completeParts()
	if err != nil {
		t.Fatal(err)
	}
	for i, p := range in.MultipartUpload.Parts {
		if *p.PartNumber != int32(i+1) {
			t.Errorf("part %d has number %d", i, *p.PartNumber)
		}
		if p.ChecksumSHA256 == nil {
			t.Errorf("part %d has no checksum", i+1)
		}
	}
}

// Defect 7: a part list that does not start at 1 was accepted when it had a
// single entry.
func TestCompletePartsGaps(t *testing.T) {
	for _, have := range [][]int32{
		{2},
		{2, 3},
		{1, 3},
		{1, 2, 4},
	} {
		st := stateWithParts(t, 4, have...)
		if _, err := st.completeParts(); err == nil {
			t.Errorf("parts %v: expected a gap error", have)
		}
	}
}

func TestCompletePartsEmpty(t *testing.T) {
	st := stateWithParts(t, 1)
	if _, err := st.completeParts(); err == nil {
		t.Error("expected an error for zero parts")
	}
}
