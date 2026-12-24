package main

// Packing objects read from S3.
//
// A member read from S3 is pinned to the ETag its listing or HEAD reported:
// if the object has changed or gone by the time it is opened, it is skipped
// as "changed" or "missing" before its header is written, as a local file
// would be.  Once its header is written, any failure to read it fails the
// volume.  s3up trusts the source to serve the object's bytes; the one check
// it makes of them is against a FULL_OBJECT checksum the server reports, and
// a mismatch fails the volume too.
//
// Small objects are fetched ahead by a prefetcher, several at once, so that
// a volume of many small members is not limited to one request's latency
// at a time.  A prefetched member is read in full before its header is
// written.  Members are still written in plan order.

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// Prefetch limits: at most prefetchCount members of at most prefetchMax
// bytes each are fetched ahead, holding at most prefetchBudget bytes.
var (
	prefetchCount  = 16
	prefetchMax    = int64(8 << 20)
	prefetchBudget = int64(256 << 20)
)

// sourceRead is what reading a source object found out about it.
type sourceRead struct {
	version string
	algo    string // the FULL_OBJECT checksum it was compared with, if any
}

// fetched is a prefetched member.
type fetched struct {
	data  []byte
	read  sourceRead
	attrs s3src.Attrs
	err   error
}

// byteBudget is a count of bytes that may be held, waited on until enough
// are free.
type byteBudget struct {
	mu   sync.Mutex
	free int64
	wake chan struct{}
}

func newByteBudget(n int64) *byteBudget {
	return &byteBudget{free: n, wake: make(chan struct{})}
}

func (b *byteBudget) acquire(ctx context.Context, n int64) error {
	for {
		b.mu.Lock()
		if b.free >= n {
			b.free -= n
			b.mu.Unlock()
			return nil
		}
		wake := b.wake
		b.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

func (b *byteBudget) release(n int64) {
	b.mu.Lock()
	b.free += n
	close(b.wake)
	b.wake = make(chan struct{})
	b.mu.Unlock()
}

// prefetcher fetches a volume's small source members ahead of the writer.
// A nil prefetcher fetches nothing.
type prefetcher struct {
	ctx     context.Context
	cancel  context.CancelFunc
	results map[int]chan fetched // by member index
	budget  *byteBudget
	wg      sync.WaitGroup
}

// startPrefetch starts fetching the members of a volume that are source
// objects of at most prefetchMax bytes, in order.
func startPrefetch(ctx context.Context, src *objectSource, members []*plannedMember) *prefetcher {
	results := map[int]chan fetched{}
	for i, m := range members {
		if m.obj != nil && m.size <= prefetchMax {
			results[i] = make(chan fetched, 1)
		}
	}
	if len(results) == 0 {
		return nil
	}

	ctx, cancel := context.WithCancel(ctx)
	p := &prefetcher{ctx: ctx, cancel: cancel, results: results, budget: newByteBudget(prefetchBudget)}
	slots := make(chan struct{}, prefetchCount)

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for i, m := range members {
			res, ok := results[i]
			if !ok {
				continue
			}
			if err := p.budget.acquire(ctx, m.size); err != nil {
				return // the writer has stopped waiting
			}
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			p.wg.Add(1)
			go func(m *plannedMember) {
				defer p.wg.Done()
				defer func() { <-slots }()
				res <- fetchObject(ctx, src, m)
			}(m)
		}
	}()
	return p
}

// fetchObject reads one source object in full.
func fetchObject(ctx context.Context, src *objectSource, m *plannedMember) fetched {
	r, err := src.open(ctx, *m.obj)
	if err != nil {
		return fetched{err: err}
	}
	defer r.Close()
	buf := bytes.NewBuffer(make([]byte, 0, m.size))
	if _, err := buf.ReadFrom(r); err != nil {
		return fetched{err: err}
	}
	return fetched{data: buf.Bytes(), read: readOf(r, m.obj), attrs: r.Attrs()}
}

// readOf is what r found out about obj once read to the end.
func readOf(r *s3src.Reader, obj *s3src.Object) sourceRead {
	sr := sourceRead{version: r.VersionID()}
	if sr.version == "" {
		sr.version = obj.VersionID
	}
	if r.Checked() {
		sr.algo = r.ChecksumAlgorithm()
	}
	return sr
}

// take returns member i if it is being prefetched, waiting for it.
func (p *prefetcher) take(i int) (fetched, bool) {
	if p == nil {
		return fetched{}, false
	}
	res, ok := p.results[i]
	if !ok {
		return fetched{}, false
	}
	select {
	case f := <-res:
		return f, true
	case <-p.ctx.Done():
		return fetched{err: context.Cause(p.ctx)}, true
	}
}

// release frees the bytes a prefetched member of size n held.
func (p *prefetcher) release(n int64) {
	if p != nil {
		p.budget.release(n)
	}
}

// stop abandons whatever is still being fetched, and waits for it.
func (p *prefetcher) stop() {
	if p != nil {
		p.cancel()
		p.wg.Wait()
	}
}

// writeObjectMember writes member i of v, a source object.  Like
// writeMember it skips an object that changed or is gone before its header
// is written, and fails the volume on any failure after.
func writeObjectMember(ctx context.Context, src *objectSource, pf *prefetcher, i int,
	tw *tar.Writer, cw *volWriter, v *plannedVolume, m *plannedMember) (*packmanifest.MemberRecord, *packmanifest.SkippedRecord, error) {

	// a failure to open or prefetch: the changed and the missing are
	// skipped, anything else fails the volume, since a read that kept
	// failing, or bytes that do not match their checksum, are not the
	// object's to record as a hole
	refuse := func(err error) (*packmanifest.MemberRecord, *packmanifest.SkippedRecord, error) {
		reason := ""
		switch {
		case errors.Is(err, s3src.ErrChanged):
			reason = packmanifest.SkipChanged
		case errors.Is(err, s3src.ErrMissing):
			reason = packmanifest.SkipMissing
		default:
			return nil, nil, err
		}
		rec := skippedRecord(m.path, m.name, m.key, reason, nil)
		rec.Volume = v.key
		return nil, rec, nil
	}

	var body io.Reader
	var stream *s3src.Reader
	var read sourceRead
	var attrs s3src.Attrs
	if f, ok := pf.take(i); ok {
		defer pf.release(m.size)
		if f.err != nil {
			return refuse(f.err)
		}
		body, read, attrs = bytes.NewReader(f.data), f.read, f.attrs
	} else {
		r, err := src.open(ctx, *m.obj)
		if err != nil {
			return refuse(err)
		}
		defer r.Close()
		body, stream, attrs = r, r, r.Attrs()
	}

	// set before anything is written, so that the record -journal makes of
	// a member a part ends inside has them for -resume
	if n := attrs.MissingMeta; n > 0 {
		log.Printf("warning: %s: the manifest leaves out %d user metadata entries the server could not send in a header",
			m.obj.URL(), n)
	}
	var err error
	if m.stored, err = packmanifest.StoreHeaders(attrs.Headers(), attrs.Tags); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", m.path, err)
	}

	cw.beginMember(m)
	if err := tw.WriteHeader(m.hdr); err != nil {
		return nil, nil, fmt.Errorf("%s: writing header: %w", m.path, err)
	}
	offset := cw.n
	h := sha256.New()
	if err := cw.beginData(h); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", m.path, err)
	}
	afterMemberHeader(m.path)

	n, err := io.Copy(tw, io.LimitReader(body, m.size))
	if err != nil {
		return nil, nil, err
	}
	if n != m.size {
		return nil, nil, fmt.Errorf("%s: read %d bytes, expected %d", m.path, n, m.size)
	}
	cw.endData()
	if stream != nil {
		// reading to the end is what checks a FULL_OBJECT checksum
		var extra [1]byte
		if k, err := stream.Read(extra[:]); k > 0 || err != io.EOF {
			if err == nil || err == io.EOF {
				err = fmt.Errorf("%s: more bytes than the %d listed", m.path, m.size)
			}
			return nil, nil, err
		}
		read = readOf(stream, m.obj)
	}

	rec := newMemberRecord(v, m, offset, h.Sum(nil))
	etag := m.obj.ETag
	rec.SourceETag = &etag
	if read.version != "" {
		rec.VersionID = &read.version
	}
	rec.SourceChecksum = read.algo
	return rec, nil, nil
}
