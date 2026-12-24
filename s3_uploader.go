package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"path"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stanford-rc/s3up/internal/s3src"
)

var ErrTimeout error = errors.New("timeout")

// errUploadFinished cancels a multi-part upload's part workers once upload
// has returned.
var errUploadFinished = errors.New("upload finished")

// queueUpload represents an in-flight upload with a channel to return the
// results of processing
type queueUpload struct {
	ctx    context.Context
	r      io.Reader
	bucket string
	key    string
	commit CommitHook
	meta   map[string]string

	// attrs, if set, gives the headers and user metadata to store with
	// the object, to which meta is added.  It is called once some of r
	// has been read, or all of it if it is empty.
	attrs func() s3src.Attrs

	res chan *UploadResults

	// progress, if set, is told of the upload's progress, and adopt, if
	// set, is an upload an earlier attempt started that this one carries
	// on; see UploadVolume
	progress UploadProgress
	adopt    *AdoptedUpload
}

// stored returns the headers and user metadata to store with q's object.
// One without a content type gets that of its key's extension.
func (q *queueUpload) stored() s3src.Attrs {
	var a s3src.Attrs
	if q.attrs != nil {
		a = q.attrs()
	}
	if a.ContentType == "" {
		a.ContentType = MediaType(q.key)
	}
	if len(q.meta) != 0 {
		a.Metadata = maps.Clone(a.Metadata)
		if a.Metadata == nil {
			a.Metadata = map[string]string{}
		}
		maps.Copy(a.Metadata, q.meta)
	}
	return a
}

// optional is s as the AWS API wants a header, nil where there is none.
func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// CommitHook is called once every byte of an upload has been read and
// hashed, and every part sent, just before the request that makes the
// object visible: CompleteMultipartUpload, or the PutObject of a stream
// that fits in one part.  An error stops the upload there, so the object
// never appears.
type CommitHook func(hr *S3Hasher) error

// UploadProgress is told of a multi-part upload's progress, so that what
// it records lets a later attempt carry the upload on from a part boundary.
type UploadProgress interface {
	// Started is told the ID of the multi-part upload once the server
	// has made it.
	Started(uploadID string) error

	// PartHashed is called once each whole part has been read and
	// hashed, and before it is sent, while hr holds exactly that many
	// parts.  hr must not be kept: it goes on hashing once PartHashed
	// returns.  An error stops the upload.
	PartHashed(part int32, hr *S3Hasher) error
}

// AdoptedUpload is a multi-part upload an earlier attempt started and sent
// the first parts of, for an upload to carry on rather than start anew.
// The stream it is given starts just after those parts.
type AdoptedUpload struct {
	UploadID string

	// Hasher has hashed exactly the adopted parts, and ETags are the
	// ETags the server gave them, in part order
	Hasher *S3Hasher
	ETags  []string
}

// UploadResults represents the final disposition of an upload
type UploadResults struct {
	Bucket string
	Key    string
	State  *S3UploadState
	Error  error
}

// Uploader accepts incoming queueUpload and uploads them as single or
// multi-part objects.
type Uploader struct {
	ctx       context.Context
	opts      *Options
	pending   *sync.WaitGroup
	queued    chan *queueUpload
	cancel    context.CancelFunc
	abortable map[*string]*S3UploadParts
	mu        *sync.Mutex
}

func NewUploader(ctx context.Context, opts *Options) *Uploader {
	ctx, cancel := context.WithCancel(ctx)

	p := &Uploader{
		ctx:       ctx,
		opts:      opts,
		pending:   &sync.WaitGroup{},
		queued:    make(chan *queueUpload),
		cancel:    cancel,
		abortable: map[*string]*S3UploadParts{},
		mu:        &sync.Mutex{},
	}

	for i := 0; i < opts.ConcurrentObjects; i++ {
		go func() {
			for {
				select {
				case q := <-p.queued:
					state, err := p.upload(q)
					q.res <- &UploadResults{
						Bucket: q.bucket,
						Key:    q.key,
						State:  state,
						Error:  err,
					}
				case <-p.ctx.Done():
					return
				}
			}
		}()
	}

	return p
}

func (p *Uploader) registerAbortable(s3multi *S3UploadParts) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.abortable[s3multi.UploadID()] = s3multi
}

func (p *Uploader) unregisterAbortable(s3multi *S3UploadParts) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.abortable, s3multi.UploadID())
}

// Pending returns a list of any multi-part object UploadID that are still
// in-flight or that encountered failures during the upload process
func (p *Uploader) Pending() []*string {
	p.mu.Lock()
	defer p.mu.Unlock()

	pending := []*string{}

	for pUploadID := range p.abortable {
		pending = append(pending, pUploadID)
	}

	return pending
}

// PendingTarget returns the target bucket / key path for pending upload.
func (p *Uploader) PendingTarget(uploadID *string) string {
	p.mu.Lock()
	defer p.mu.Unlock()

	if s3multi, ok := p.abortable[uploadID]; ok {
		pBucket := s3multi.Bucket()
		pKey := s3multi.Key()

		if pBucket != nil && pKey != nil {
			return path.Join(*pBucket, *pKey)
		}
	}

	return ""
}

// AbortPending attempts to abort any pending uploads.
func (p *Uploader) AbortPending(ctx context.Context) {
	p.mu.Lock()
	defer p.mu.Unlock()

	done := make(chan bool)
	go func() {
		for _, s3multi := range p.abortable {
			s3multi.AbortUpload(p.opts.AbortUploadTimeout)
			delete(p.abortable, s3multi.UploadID())
		}
		done <- true
	}()

	select {
	case <-done:
		// finished processing pending aborts
	case <-ctx.Done():
		// caller canceled pending aborts
	}
}

// Wait blocks until either all pending uploads have completed or the parent
// context was canceled.  After Wait returns the caller should check Pending to
// see if there were any uploads have failed to complete and that may need to
// be aborted.
func (p *Uploader) Wait(timeout time.Duration) error {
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

// Close cancels any pending Uploads that have not yet start processing, it
// does not cancel any in-flight uploads
func (p *Uploader) Close() {
	p.cancel()
}

// Upload processes queues an upload process, and returns a channel that may
// optionally be read to check the results.  If the context provided is
// canceled then the upload will be canceled.
func (p *Uploader) Upload(ctx context.Context, r io.Reader, Bucket, Key string) chan *UploadResults {
	return p.enqueue(&queueUpload{ctx: ctx, r: r, bucket: Bucket, key: Key})
}

// UploadMeta is Upload, storing meta as the object's user metadata, by
// name without the x-amz-meta- prefix.
func (p *Uploader) UploadMeta(ctx context.Context, r io.Reader, Bucket, Key string, meta map[string]string) chan *UploadResults {
	return p.enqueue(&queueUpload{ctx: ctx, r: r, bucket: Bucket, key: Key, meta: meta})
}

// UploadCommit is Upload, calling commit, if it is not nil, just before the
// object is made visible.
func (p *Uploader) UploadCommit(ctx context.Context, r io.Reader, Bucket, Key string, commit CommitHook) chan *UploadResults {
	return p.enqueue(&queueUpload{ctx: ctx, r: r, bucket: Bucket, key: Key, commit: commit})
}

// UploadVolume is UploadCommit, telling progress of the upload's progress,
// and carrying on adopt rather than starting a new upload if it is not
// nil.  Either may be nil.
func (p *Uploader) UploadVolume(ctx context.Context, r io.Reader, Bucket, Key string, commit CommitHook,
	progress UploadProgress, adopt *AdoptedUpload) chan *UploadResults {
	return p.enqueue(&queueUpload{ctx: ctx, r: r, bucket: Bucket, key: Key, commit: commit,
		progress: progress, adopt: adopt})
}

// Keep stops tracking the multi-part upload uploadID, so that neither
// AbortPending nor Pending sees it: it is left on the server for a later
// attempt to adopt.
// It reports whether the uploader was tracking it.
func (p *Uploader) Keep(uploadID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	found := false
	for id := range p.abortable {
		if *id == uploadID {
			delete(p.abortable, id)
			found = true
		}
	}
	return found
}

// enqueue hands q to a worker and returns the channel its result comes on.
func (p *Uploader) enqueue(q *queueUpload) chan *UploadResults {
	p.pending.Add(1)
	q.res = make(chan *UploadResults, 1)
	Bucket, Key := q.bucket, q.key

	select {
	case p.queued <- q:
		// submitted, it is now the reponsibility of p.upload
		// to call p.pending.Done()
	case <-p.ctx.Done():
		// failed to submit, call p.pending.Done() to clear the
		// pending state for this upload
		p.pending.Done()

		// gather any error available from the context and set
		// that in the results
		err := context.Cause(p.ctx)
		q.res <- &UploadResults{
			Bucket: Bucket,
			Key:    Key,
			State:  nil,
			Error:  err,
		}
	}

	return q.res
}

// upload processes an input io.Reader r, and uploads it to S3 using the
// specified Bucket and Key name.
//
// If the underlying io.Reader implements io.ReaderAt and io.Seeker then the
// ReadAt and Seek methods will be used to directly access the data for the
// upload.  Otherwise Options.PartSize chunks will be read serially and
// buffered either via temporary files or via memory buffers, depending on
// whether or not Options.UseMemoryBuffers was set to true.
//
// The Options.ConcurrentParts objects will control how many parts are uploaded
// in parallel per individual call to Upload.  To estimate the amount of extra
// free disk space or free memory required to process the io.Reader, the caller
// needs to multiply Options.ConcurrentObjects, Options.ConcurrentParts plus
// one, and Options.PartSize together.  The extra part is the read-ahead below
// that decides between a single putObject and a multi-part upload: it buffers
// the second part while the first is still buffered.
//
// If the io.Reader input size is equal to or less than Options.PartSize then
// S3 PutObject will be used to create the object, otherwise a multi-part
// object will be created.
//
// With q.adopt set, the upload carries on a multi-part upload an earlier
// attempt started, whatever the length of what is left.
func (p *Uploader) upload(q *queueUpload) (*S3UploadState, error) {
	defer p.pending.Done()

	ctx, r, Bucket, Key, commit := q.ctx, q.r, q.bucket, q.key, q.commit

	var src Source
	var err error

	if p.opts.UseMemoryBuffers {
		src, err = MemorySource(r, p.opts.PartSize, p.opts.partBuf)
	} else {
		src, err = TempfileSource(r, p.opts.PartSize, p.opts.UseTempDir)
	}

	if err != nil {
		return nil, err
	}

	// S3HashWriter will track the hash signature of the parts and of the
	// whole body
	s3hw := NewS3HashWriter(p.opts.ChecksumAlgorithm, p.opts.PartSize)
	if q.adopt != nil {
		s3hw = &S3HashWriter{S3Hasher: q.adopt.Hasher}
	}

	// putOne finishes an upload that fits in one part
	putOne := func(rc io.ReadCloser) (*S3UploadState, error) {
		if commit != nil {
			if err := commit(s3hw.S3Hasher); err != nil {
				rc.Close()
				return nil, err
			}
		}
		return verifiedPutObject(ctx, rc, Bucket, Key, q.stored(), p.opts, s3hw.S3Hasher)
	}

	// a streaming Source hashes each part while buffering it; otherwise
	// each SourceReader is hashed below before it is uploaded
	prehashed := false
	if hs, ok := src.(hashingSource); ok {
		prehashed = hs.hashWith(s3hw)
	}

	// s3multi will be initialized once we have a SourceReader derived from
	// the Source and know we want to upload a multi-part object instead of
	// using putObject
	var s3multi *S3UploadParts

	// createInput is the request that starts a multi-part upload, or
	// that started the one being adopted
	createInput := func() *s3.CreateMultipartUploadInput {
		algo := s3hw.S3Hasher.ChecksumAlgorithm()
		a := q.stored()
		create := &s3.CreateMultipartUploadInput{
			Bucket:             aws.String(Bucket),
			Key:                aws.String(Key),
			ChecksumAlgorithm:  algo.Type(),
			ContentType:        &a.ContentType,
			CacheControl:       optional(a.CacheControl),
			ContentDisposition: optional(a.ContentDisposition),
			ContentEncoding:    optional(a.ContentEncoding),
			ContentLanguage:    optional(a.ContentLanguage),
			Expires:            a.ExpiresTime(),
			Metadata:           a.Metadata,
			Tagging:            taggingHeader(a.Tags),
		}
		// A full-object algorithm has to say so when the upload is
		// created: the server cannot derive the object's checksum from
		// the part checksums the way it does for a composite algorithm.
		// COMPOSITE is the default and is left unsaid.
		if algo.FullObject() {
			create.ChecksumType = algo.ChecksumType()
		}
		return create
	}

	// stop the part workers when this upload is done with them; any part
	// still in flight (after a timeout) is canceled too
	defer func() {
		if s3multi != nil {
			s3multi.Cancel(errUploadFinished)
		}
	}()

	// AWS api wants pointers
	var pBucket *string = &Bucket
	var pKey *string = &Key
	var pUploadID *string
	var pPartID *int32

	if q.adopt != nil {
		s3multi = adoptS3UploadParts(ctx, s3hw.S3Hasher, createInput(), q.adopt, p.opts)
		pUploadID = s3multi.UploadID()
		p.registerAbortable(s3multi)
	}

	// peeked may be set to store the read-ahead value of the next
	// SourceReader and/or error
	var peeked func() (*SourceReader, error)

	// a read-ahead that is never consumed still holds a buffered part.
	// Closing it is what removes its temp file, so without this a failed
	// upload leaves a whole -part-size behind in scratch space.
	defer func() {
		if peeked == nil {
			return
		}
		if psr, _ := peeked(); psr != nil {
			psr.Close()
		}
	}()

	// buf is used to copy each SourceReader into the S3Hasher
	buf := copyBuf.Get(copyBufSize)
	defer copyBuf.Put(buf)

	part_inflight := make(chan bool, p.opts.ConcurrentParts)
	for {
		part_inflight <- true

		// stop reading the source once a part has failed or the
		// upload was canceled: the upload cannot succeed, and reading
		// on would only spool more of the stream to scratch space
		if s3multi != nil && (s3multi.Canceled() || len(s3multi.st.Errors()) != 0) {
			<-part_inflight
			break
		}
		if ctx.Err() != nil {
			<-part_inflight
			if s3multi == nil {
				return nil, context.Cause(ctx)
			}
			break
		}

		var sr *SourceReader
		var err error

		if peeked != nil {
			sr, err = peeked()
			peeked = nil
		} else {
			sr, err = src.Next()
		}

		if err != nil {
			// return any error that isn't an io.EOF
			if !errors.Is(err, io.EOF) {
				return nil, err
			}

			// if we hit an io.EOF before we initialized s3multi
			// then this was a zero length input
			if s3multi == nil {
				// register a zero length part in the S3Hasher
				s3hw.Write([]byte{})

				// call putObject with a zeroReadCloser
				return putOne(ZeroReadCloser())
			}

			break
		}

		if !prehashed {
			// copy SourceReader into the S3Hasher
			n, err := io.CopyBuffer(s3hw, sr, buf)
			if err != nil {
				sr.Close()
				return nil, err
			}

			// A direct read of a file plans every part from the
			// length measured when the upload started.  A part
			// that comes back short means the file shrank while
			// it was being read, and going on would store a
			// truncated object whose checksum matches no version
			// of the source.  It also leaves the hasher with no
			// record of this part, which every later lookup of
			// its size or checksum would index past.
			if n != sr.Size() {
				sr.Close()
				return nil, fmt.Errorf(
					"%s/%s: source shrank while it was being read: expected %d more bytes, read %d",
					Bucket, Key, sr.Size(), n)
			}

			// rewind SourceReader so that we can upload it to S3
			if _, err = sr.Seek(0, io.SeekStart); err != nil {
				sr.Close()
				return nil, err
			}
		}

		// a whole part is a boundary a later attempt can carry the
		// upload on from; the hasher holds exactly the parts so far,
		// since the read-ahead below has not happened yet
		if q.progress != nil && sr.Size() == p.opts.PartSize {
			if err := q.progress.PartHashed(int32(s3hw.Count()), s3hw.S3Hasher); err != nil {
				sr.Close()
				if s3multi != nil {
					return s3multi.st, err
				}
				return nil, err
			}
		}

		// check for the special case of a single part upload, which we
		// will convert into a putObject request.
		if s3multi == nil {
			if size := s3hw.S3Hasher.PartSize(1); size < p.opts.PartSize {
				return putOne(sr)
			} else {
				next_sr, next_err := src.Next()

				if next_sr == nil && errors.Is(next_err, io.EOF) {
					return putOne(sr)
				}

				peeked = func() (*SourceReader, error) {
					return next_sr, next_err
				}
			}
		}

		if s3multi == nil {
			s3multi, err = NewS3UploadParts(
				ctx, s3hw.S3Hasher, createInput(), p.opts)

			if err != nil {
				sr.Close()
				return nil, err
			}

			pUploadID = s3multi.UploadID()

			p.registerAbortable(s3multi)

			if q.progress != nil {
				if err := q.progress.Started(*pUploadID); err != nil {
					sr.Close()
					return s3multi.st, err
				}
			}
		}

		partID, err := s3multi.NextPartID()
		if err != nil {
			sr.Close()
			return nil, err
		}

		pPartID = &partID

		part := &s3.UploadPartInput{
			Bucket:     pBucket,
			Key:        pKey,
			UploadId:   pUploadID,
			PartNumber: pPartID,
			Body:       sr,
		}

		s3hw.S3Hasher.SetUploadPartChecksums(*pPartID, part)

		errch := s3multi.UploadPart(part)
		go func(errch chan error, sr *SourceReader) {
			<-errch
			sr.Close()
			<-part_inflight
		}(errch, sr)
	}

	err = s3multi.Wait(p.opts.UploadPartTimeout)
	if err != nil {
		return s3multi.st, err
	}

	if errs := s3multi.st.Errors(); len(errs) != 0 {
		return s3multi.st, errors.Join(errs...)
	}

	// the loop above stops early if the context is canceled, in which
	// case the upload must not be completed with the parts sent so far
	if err := context.Cause(ctx); err != nil {
		return s3multi.st, err
	}

	if commit != nil {
		if err := commit(s3hw.S3Hasher); err != nil {
			return s3multi.st, err
		}
	}

	s3multi.CompleteUpload(p.opts.CompleteUploadTimeout)
	if errs := s3multi.st.Errors(); len(errs) != 0 {
		return s3multi.st, errors.Join(errs...)
	}
	p.unregisterAbortable(s3multi)

	return s3multi.st, verifyUpload(s3multi.st)
}

// verifiedPutObject calls putObject and, if the upload succeeded, verifies
// the stored object against the local checksums.
func verifiedPutObject(ctx context.Context, rc io.ReadCloser, Bucket, Key string, a s3src.Attrs, opts *Options, hr *S3Hasher) (*S3UploadState, error) {
	st, err := putObject(ctx, rc, Bucket, Key, a, opts, hr)
	if err != nil {
		return st, err
	}
	return st, verifyUpload(st)
}

// putObject uploads an io.ReadCloser as a stand-alone object
func putObject(ctx context.Context, rc io.ReadCloser, Bucket, Key string, a s3src.Attrs, opts *Options, hr *S3Hasher) (*S3UploadState, error) {
	defer rc.Close()

	// AWS api wants pointers
	pBucket := &Bucket
	pKey := &Key

	obj := &s3.PutObjectInput{
		Bucket:             pBucket,
		Key:                pKey,
		Body:               rc,
		ContentType:        &a.ContentType,
		CacheControl:       optional(a.CacheControl),
		ContentDisposition: optional(a.ContentDisposition),
		ContentEncoding:    optional(a.ContentEncoding),
		ContentLanguage:    optional(a.ContentLanguage),
		Expires:            a.ExpiresTime(),
		Metadata:           a.Metadata,
		Tagging:            taggingHeader(a.Tags),
	}

	hr.SetPutObjectChecksums(obj)

	s3client := opts.s3.Get()
	defer opts.s3.Put(s3client)

	if opts.Verbose {
		log.Printf("started upload for object %s/%s", Bucket, Key)
	}

	out, err := s3client.PutObject(ctx, obj)

	p := &S3UploadState{
		hr:        hr,
		obj:       obj,
		objOutput: out,
		objError:  err,
		mu:        &sync.Mutex{},
	}

	if err == nil {
		attr, err := getObjectAttributes(ctx, Bucket, Key, opts)
		p.objectAttributesOutput = attr
		p.objectAttributesError = err
	}

	return p, err
}

// getObjectAttributes gets the current state of an object
func getObjectAttributes(ctx context.Context, Bucket, Key string, opts *Options) (*s3.GetObjectAttributesOutput, error) {
	s3client := opts.s3.Get()
	defer opts.s3.Put(s3client)

	if opts.Verbose {
		log.Printf("fetching attributes for object %s/%s", Bucket, Key)
	}

	// AWS api wants pointers
	pBucket := &Bucket
	pKey := &Key

	params := &s3.GetObjectAttributesInput{
		Bucket:   pBucket,
		Key:      pKey,
		MaxParts: aws.Int32(DefaultMaxPartID),
		ObjectAttributes: []types.ObjectAttributes{
			types.ObjectAttributesEtag,
			types.ObjectAttributesChecksum,
			types.ObjectAttributesObjectParts,
			types.ObjectAttributesObjectSize,
		},
	}

	return s3client.GetObjectAttributes(ctx, params)
}

// zeroReadCloser implements io.ReadCloser and io.Seeker for the special edge
// case of a zero length input
type zeroReadCloser struct {
	*bytes.Reader
}

func (p *zeroReadCloser) Close() error {
	return nil
}

func ZeroReadCloser() *zeroReadCloser {
	return &zeroReadCloser{Reader: bytes.NewReader([]byte{})}
}
