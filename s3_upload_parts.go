package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3UploadParts manages the process of a multi-part upload.  Callers should
// use UploadPart, CompleteUpload, and AbortUpload to add parts and finalize
// the process.
type S3UploadParts struct {
	// ctx is a cancelable context that may be used to short-circuit
	// processing of in-flight part uploads
	ctx context.Context

	// cancel may be used to cancel the context
	cancel context.CancelCauseFunc

	// st tracks the state of this upload
	st *S3UploadState

	// ch provides a channel for submitting parts to upload
	ch chan *queuedPart

	// pending tracks the number of queued parts still pending
	pending *sync.WaitGroup

	// opts records the Options provided when this S3UploadParts was
	// created
	opts *Options

	// mu is a shared lock for any operations that might need to be gated
	// for concurrency safety
	mu *sync.Mutex

	// callers may optionally use NextPartID to generate the PartID for
	// their uploaded parts, and this counter tracks the next available
	// PartID.
	lastPartID int32
}

// NewS3UploadParts initializes a new S3UploadPart.  The context may be used to
// cancel any in-flight uploads.  The S3Hasher hr should be used to provide the
// hashed signatures of parts submitted via UploadPart (see S3HashReader and
// S3HashWriter).
func NewS3UploadParts(
	ctx context.Context,
	hr *S3Hasher,
	create *s3.CreateMultipartUploadInput,
	opts *Options) (*S3UploadParts, error) {

	ctx, cancel := context.WithCancelCause(ctx)

	out, err := createUpload(ctx, create, opts)
	if err != nil {
		cancel(err)
		return nil, err
	}

	if opts.Verbose {
		log.Printf("started upload of multi-part object %s/%s using UploadId %s",
			*create.Bucket, *create.Key, *out.UploadId)
	}

	return newS3UploadParts(ctx, cancel, hr, create, out, opts), nil
}

// adoptS3UploadParts carries on the multi-part upload adopt, which an
// earlier attempt started with create and sent the first parts of.  Those
// parts count as uploaded, with the ETags the server gave them, and the
// next part is the one after them.
func adoptS3UploadParts(
	ctx context.Context,
	hr *S3Hasher,
	create *s3.CreateMultipartUploadInput,
	adopt *AdoptedUpload,
	opts *Options) *S3UploadParts {

	ctx, cancel := context.WithCancelCause(ctx)
	out := &s3.CreateMultipartUploadOutput{
		Bucket:   create.Bucket,
		Key:      create.Key,
		UploadId: aws.String(adopt.UploadID),
	}
	p := newS3UploadParts(ctx, cancel, hr, create, out, opts)
	for i, etag := range adopt.ETags {
		p.st.uploadPartOutputs[int32(i+1)] = &s3.UploadPartOutput{ETag: aws.String(etag)}
	}
	p.lastPartID = int32(len(adopt.ETags))

	if opts.Verbose {
		log.Printf("carrying on upload of multi-part object %s/%s using UploadId %s from part %d",
			*create.Bucket, *create.Key, adopt.UploadID, p.lastPartID+1)
	}
	return p
}

// newS3UploadParts sets up the tracking of the upload out made, and starts
// its part workers.
func newS3UploadParts(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	hr *S3Hasher,
	create *s3.CreateMultipartUploadInput,
	out *s3.CreateMultipartUploadOutput,
	opts *Options) *S3UploadParts {

	p := &S3UploadParts{
		st: &S3UploadState{
			hr:           hr,
			create:       create,
			createOutput: out,

			uploadPartOutputs: make(map[int32]*s3.UploadPartOutput),
			uploadPartErrors:  make(map[int32]error),

			mu: &sync.Mutex{},
		},

		ctx:    ctx,
		cancel: cancel,

		ch: make(chan *queuedPart),

		pending: &sync.WaitGroup{},

		opts: opts,

		mu: &sync.Mutex{},
	}

	for i := 0; i < p.opts.ConcurrentParts; i++ {
		go func() {
			for {
				select {
				case q := <-p.ch:
					// received queuedPart; always deliver the
					// result (q.ch has room for it), because the
					// caller waits on it to free a concurrency
					// slot.  Selecting against p.ctx here would let
					// a cancel drop the result at random.
					q.ch <- p.uploadPart(q.part)
				case <-p.ctx.Done():
					// aborted due to canceled context
					return
				}
			}
		}()
	}

	return p
}

// createGrace is how long a CreateMultipartUpload already sent may run on
// after a cancel, so that s3up learns the ID of any upload it made and can
// abort it.  It is a variable for tests.
var createGrace = 10 * time.Second

// createUpload sends a CreateMultipartUpload on a context the caller's
// cancel does not reach.  A cancel that cut the request off could leave an
// upload the server had made but whose ID s3up never heard, so could never
// abort.  Instead a cancel waits up to createGrace for the answer, and an
// upload made in the meantime is aborted at once.  Either way a canceled
// ctx gives its cause as the error.
func createUpload(ctx context.Context, create *s3.CreateMultipartUploadInput, opts *Options) (*s3.CreateMultipartUploadOutput, error) {
	reqCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()

	type result struct {
		out *s3.CreateMultipartUploadOutput
		err error
	}
	ch := make(chan result, 1)
	go func() {
		s3client := opts.s3.Get()
		out, err := s3client.CreateMultipartUpload(reqCtx, create)
		opts.s3.Put(s3client)
		ch <- result{out, err}
	}()

	var res result
	select {
	case res = <-ch:
	case <-ctx.Done():
		select {
		case res = <-ch:
		case <-time.After(createGrace):
			stop()
			<-ch
			log.Printf("canceled while starting a multi-part upload of %s/%s, which got no answer within %s; "+
				"if the server made the upload, s3up cannot abort it, and it stays until the server expires it",
				*create.Bucket, *create.Key, createGrace)
			return nil, context.Cause(ctx)
		}
	}

	if ctx.Err() == nil {
		return res.out, res.err
	}
	if res.err == nil && res.out.UploadId != nil {
		abortCtx := context.Background()
		if opts.AbortUploadTimeout > 0 {
			var cancel context.CancelFunc
			abortCtx, cancel = context.WithTimeout(abortCtx, opts.AbortUploadTimeout)
			defer cancel()
		}
		if opts.Verbose {
			log.Printf("aborting multi-part upload of %s/%s using UploadId %s, started as s3up was canceled",
				*create.Bucket, *create.Key, *res.out.UploadId)
		}
		s3client := opts.s3.Get()
		_, err := s3client.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
			Bucket:   create.Bucket,
			Key:      create.Key,
			UploadId: res.out.UploadId,
		})
		opts.s3.Put(s3client)
		if err != nil {
			log.Printf("could not abort multi-part upload of %s/%s using UploadId %s: %v",
				*create.Bucket, *create.Key, *res.out.UploadId, err)
		}
	}
	return nil, context.Cause(ctx)
}

var ErrMaxPartID = errors.New("partID limit reached")

// UploadID returns the in-flight UploadID for this multi-part upload, note
// that the id can be invalidated once CompleteMultipartUpload or
// AbortMultipartUpload are called.
func (p *S3UploadParts) UploadID() *string {
	if p.st.createOutput != nil && p.st.createOutput.UploadId != nil {
		return p.st.createOutput.UploadId
	}
	return nil
}

func (p *S3UploadParts) Bucket() *string {
	if p.st.create != nil && p.st.create.Bucket != nil {
		return p.st.create.Bucket
	}
	return nil
}

func (p *S3UploadParts) Key() *string {
	if p.st.create != nil && p.st.create.Key != nil {
		return p.st.create.Key
	}
	return nil
}

// NextPartID is a convenience method to return a sequence of PartID starting
// at 1 and ending at Options.MaxPartID.  If MaxPartID has been reached then
// (0, ErrMaxPartID) is returned.
func (p *S3UploadParts) NextPartID() (int32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.lastPartID == p.opts.MaxPartID {
		return 0, ErrMaxPartID
	}

	p.lastPartID += 1

	return p.lastPartID, nil
}

// Cancel will cancel the context associated with this S3UploadPart.  After
// Cancel has been called the S3UploadPart will not process any more UploadPart
// requests, but AbortUpload and CompleteUpload may still be called.
func (p *S3UploadParts) Cancel(err error) {
	p.cancel(err)
}

// Canceled returns true if the context associated with this S3UploadPart has
// been canceled.
func (p *S3UploadParts) Canceled() bool {
	select {
	case <-p.ctx.Done():
		return true
	default:
		return false
	}
}

// UploadPart submits part *s3.UploadPartInput to the worker routines for
// processing.
//
// The returned channel may optionally be polled to determine if there was an
// error processing the request, either because the context was canceled or
// because of an upload error.  If there was an error it will also be available
// via PartResults usng the part's PartNumber.
//
// A caller may access the p.PartResults values after the return channel has
// been written to or after p.Wait unblocks.
func (p *S3UploadParts) UploadPart(part *s3.UploadPartInput) chan error {
	// increment the pending WaitGroup by one
	p.pending.Add(1)

	q := &queuedPart{
		// record the record the s3.UploadPartInput to process
		part: part,

		// channel is size 1 so that reading the result is optional for
		// the caller
		ch: make(chan error, 1),
	}

	go func(q *queuedPart) {
		select {
		case p.ch <- q:
			// accepted for processing by a worker, it is now the
			// responsibility of the uploadPart method to decrement
			// the pending WaitGroup.
		case <-p.ctx.Done():
			// aborted due to canceled context

			// decrement pending WaitGroup by one
			p.pending.Done()

			// record the cause of the cancelation
			err := context.Cause(p.ctx)

			// for this part number record the cancelation error a
			// the results
			p.st.setPartResults(q.part.PartNumber, nil, err)

			// and return the cancelation error back to the caller
			// if they are waiting for it
			q.ch <- err
		}
	}(q)

	return q.ch
}

// uploadPart actually submits the s3 client request to upload the part,
// records the outcome, and returns any error
func (p *S3UploadParts) uploadPart(part *s3.UploadPartInput) error {
	defer p.pending.Done()

	s3client := p.opts.s3.Get()
	defer p.opts.s3.Put(s3client)

	if p.opts.Verbose {
		log.Printf("starting upload of %s/%s part %d using UploadId %s",
			*part.Bucket, *part.Key, *part.PartNumber, *part.UploadId)
	}

	out, err := s3client.UploadPart(p.ctx, part)

	if p.opts.Verbose {
		outcome := "completed"
		if err != nil {
			outcome = "failed"
		}

		log.Printf("%s upload of %s/%s part %d using UploadId %s",
			outcome, *part.Bucket, *part.Key, *part.PartNumber, *part.UploadId)
	}

	p.st.setPartResults(part.PartNumber, out, err)

	return err
}

// Wait blocks until all the parts submitted via p.UploadPart have finished
// processing or have been rejected due to a canceled context, or until the
// underlying context has been canceled, or until any > 0 timeout has been
// reached.
func (p *S3UploadParts) Wait(timeout time.Duration) error {
	var timer <-chan time.Time
	if timeout > 0 {
		timer = time.After(timeout)
	}

	done := make(chan bool, 1)
	go func() {
		p.pending.Wait()
		done <- true
	}()

	select {
	case <-done:
		return nil
	case <-p.ctx.Done():
		return context.Cause(p.ctx)
	case t := <-timer:
		return fmt.Errorf("%w: %s (%s)", ErrTimeout, t, timeout)
	}
}

// PartResults returns the results for a part's PartNumber.  It is only
// guaranteed to return a result after p.Wait unblocks or after the original
// UploadPart's error channel has returned a value.
func (p *S3UploadParts) PartResults(partID int32) (*s3.UploadPartOutput, error) {
	return p.st.uploadPartOutputs[partID], p.st.uploadPartErrors[partID]
}

// CompleteUpload attempts to complete an upload of parts.  It should only be
// called once all the parts have been submitted via p.UploadPart and p.Wait
// has unblocked.  If timeout is > 0 then the complete upload process will try
// to cancel the process if it takes longer than the specified timeout.
func (p *S3UploadParts) CompleteUpload(timeout time.Duration) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	s3client := p.opts.s3.Get()
	defer p.opts.s3.Put(s3client)

	var ctx context.Context
	var cancelTimeout context.CancelFunc
	if timeout > 0 {
		ctx, cancelTimeout = context.WithTimeout(context.Background(), timeout)
		defer cancelTimeout()
	} else {
		ctx = context.Background()
	}

	params, err := p.st.completeParts()
	if err != nil {
		p.st.completedError = err
	} else {
		if p.opts.Verbose {
			log.Printf("completing upload for multi-part object %s/%s using UploadId %s",
				*params.Bucket, *params.Key, *params.UploadId)
		}

		out, err := s3client.CompleteMultipartUpload(ctx, params)
		p.st.completedOutput = out
		p.st.completedError = err
		if err == nil {
			attr, err := getObjectAttributes(
				ctx, *params.Bucket, *params.Key, p.opts)
			p.st.objectAttributesOutput = attr
			p.st.objectAttributesError = err
		}
	}

	return p.st.completedError
}

// AbortUpload attempts to abort an upload of parts, if timeout is > 0 then the
// abort process will try to cancel the process if it takes longer than the
// specified timeout.
func (p *S3UploadParts) AbortUpload(timeout time.Duration) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	s3client := p.opts.s3.Get()
	defer p.opts.s3.Put(s3client)

	var ctx context.Context
	var cancelTimeout context.CancelFunc
	if timeout > 0 {
		ctx, cancelTimeout = context.WithTimeout(context.Background(), timeout)
		defer cancelTimeout()
	} else {
		ctx = context.Background()
	}

	params := &s3.AbortMultipartUploadInput{
		Bucket:   p.st.create.Bucket,
		Key:      p.st.create.Key,
		UploadId: p.st.createOutput.UploadId,
	}

	if p.opts.Verbose {
		log.Printf("aborting upload multi-part object %s/%s using UploadId %s",
			*params.Bucket, *params.Key, *params.UploadId)
	}

	out, err := s3client.AbortMultipartUpload(ctx, params)

	p.st.abortedOutput = out
	p.st.abortedError = err

	return err
}

// queuedPar combines a submitted part for upload with an error channel to
// return any error outcome to the caller.  The channel will be size 1 to make
// polling the channel optional for the caller (since the results are also
// recorded in the S3UploadState)
type queuedPart struct {
	part *s3.UploadPartInput
	ch   chan error
}
