package main

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// newTestUploadParts starts a multi-part upload of one part's worth of data
// and returns it with that part ready to submit.
func newTestUploadParts(t *testing.T, ctx context.Context, e *testS3, opts *Options, key string) (*S3UploadParts, *s3.UploadPartInput) {
	t.Helper()
	data := testData(int(opts.PartSize), 1)
	hw := NewS3HashWriter(opts.ChecksumAlgorithm, opts.PartSize)
	hw.Write(data)

	up, err := NewS3UploadParts(ctx, hw.S3Hasher, &s3.CreateMultipartUploadInput{
		Bucket:            aws.String(e.Bucket),
		Key:               aws.String(key),
		ChecksumAlgorithm: opts.ChecksumAlgorithm.Type(),
	}, opts)
	if err != nil {
		t.Fatal(err)
	}

	part := &s3.UploadPartInput{
		Bucket:     aws.String(e.Bucket),
		Key:        aws.String(key),
		UploadId:   up.UploadID(),
		PartNumber: aws.Int32(1),
		Body:       bytes.NewReader(data),
	}
	hw.SetUploadPartChecksums(1, part)
	return up, part
}

// A part in flight when the upload is canceled must still report a result
// on its channel.  The worker used to select between delivering the result
// and the canceled context; with both ready, Go picks at random, so about
// half the time the result was dropped and the uploader, waiting on it to
// free a concurrency slot, hung forever.
func TestUploadPartReportsResultAfterCancel(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart {
			return &s3fake.FaultAction{Delay: 50 * time.Millisecond}
		}
		return nil
	}

	opts := e.Options(t)

	// enough trials that a coin flip would fail with near certainty
	for i := 0; i < 40; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		up, part := newTestUploadParts(t, ctx, e, opts, e.Key("obj"))

		errch := up.UploadPart(part)
		time.Sleep(10 * time.Millisecond) // let a worker take the part
		cancel()

		select {
		case err := <-errch:
			if err == nil {
				t.Fatalf("trial %d: part reported success after cancel", i)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("trial %d: no result for an in-flight part after cancel", i)
		}
		up.AbortUpload(0)
	}
}

// partWorkers counts goroutines running an S3UploadParts worker.
func partWorkers() int {
	buf := make([]byte, 1<<22)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "s3up.NewS3UploadParts.func")
}

// Part workers must exit once the upload is finished, instead of leaking
// ConcurrentParts goroutines per multi-part object.
func TestUploadPartsWorkersExit(t *testing.T) {
	e := newTestS3(t)
	opts := e.Options(t)
	opts.ConcurrentParts = 8

	before := partWorkers()

	for i := 0; i < 5; i++ {
		data := testData(3*int(opts.PartSize), uint64(i))
		res := uploadOne(t, context.Background(), opts, onlyReader{bytes.NewReader(data)}, e.Key("obj"))
		if res.Error != nil {
			t.Fatal(res.Error)
		}
	}

	// workers exit asynchronously after the cancel; give them a moment
	deadline := time.Now().Add(2 * time.Second)
	for partWorkers() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if leaked := partWorkers() - before; leaked > 0 {
		t.Errorf("%d part workers remain after 5 multi-part uploads with %d workers each",
			leaked, opts.ConcurrentParts)
	}
}

// startCanceled starts a multi-part upload whose CreateMultipartUpload the
// server acts on at once but answers only after hold, and cancels the
// context as soon as the request has arrived.
func startCanceled(t *testing.T, hold time.Duration) (err error, log string, f *s3fake.Server) {
	t.Helper()
	e := newTestS3(t)
	f = e.requireFake(t)
	arrived := make(chan struct{}, 1)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpCreateMultipartUpload {
			arrived <- struct{}{}
			return &s3fake.FaultAction{HoldResponse: hold}
		}
		return nil
	}
	opts := e.Options(t)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-arrived
		cancel()
	}()
	log = captureLog(t, func() {
		hw := NewS3HashWriter(opts.ChecksumAlgorithm, opts.PartSize)
		_, err = NewS3UploadParts(ctx, hw.S3Hasher, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(e.Bucket),
			Key:    aws.String(e.Key("obj")),
		}, opts)
	})
	return err, log, f
}

// A cancel that lands while CreateMultipartUpload is in flight must not
// leave behind an upload the server made: s3up used to give up on the
// request, never learn the upload's ID, and so never abort it.
func TestCreateCanceledInFlightIsAborted(t *testing.T) {
	err, _, f := startCanceled(t, 200*time.Millisecond)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error %v, want context.Canceled", err)
	}
	if n := f.PendingUploads(); n != 0 {
		t.Errorf("%d incomplete uploads left", n)
	}
	if n := len(f.Calls(s3fake.OpAbortMultipartUpload)); n != 1 {
		t.Errorf("%d aborts, want 1", n)
	}
}

// A create that gets no answer within createGrace of the cancel is given
// up on, and the log says an upload may be left.
func TestCreateCanceledGivesUpAfterGrace(t *testing.T) {
	old := createGrace
	createGrace = 100 * time.Millisecond
	t.Cleanup(func() { createGrace = old })

	start := time.Now()
	err, log, _ := startCanceled(t, time.Second)
	if took := time.Since(start); took > 700*time.Millisecond {
		t.Errorf("took %s to give up", took)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error %v, want context.Canceled", err)
	}
	if !strings.Contains(log, "s3up cannot abort it") {
		t.Errorf("log does not say an upload may be left:\n%s", log)
	}
}
