package main

// Whole-run verification: -extract -verify-only without -member.
//
// Checking members one at a time costs a manifest GET and a ranged GET per
// member, and on Elm a volume on tape is staged once per member read from
// it.  Here the manifest is fetched once and each volume is read from start
// to end in a single GET, hashing every member as its bytes go past and the
// whole volume as well, so each volume is read, and staged, exactly once.
//
// Standard output gets one line per member record, in volume and offset
// order:
//
//	ok<TAB><key>
//	FAIL<TAB><key><TAB><reason>
//
// Keys cannot hold a tab or newline, since s3up refuses control characters
// in keys or percent-encodes them.  A summary goes to standard error.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"log"
	"sort"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

// memberResult is the outcome of checking one member record.
type memberResult struct {
	key    string
	reason string // empty when the member verified
}

// volumeCheck is one volume to read and the member records it holds.
type volumeCheck struct {
	key     string
	record  *packmanifest.VolumeRecord // nil if the manifest has none
	members []*packmanifest.MemberRecord

	results []memberResult
	problem string // a fault in the volume as a whole
	done    chan struct{}
}

// runVerifyRun executes whole-run verification and returns the exit status.
func runVerifyRun(ctx context.Context, opts *Options, stdout io.Writer) int {
	m, err := fetchPackManifest(ctx, opts)
	if err != nil {
		log.Printf("verify %s/%s: %s", opts.bucket, opts.RunPrefix, err)
		return exitFailure
	}

	vols := planVolumeChecks(m)

	sem := make(chan struct{}, max(opts.ConcurrentObjects, 1))
	var wg sync.WaitGroup
	for _, v := range vols {
		wg.Add(1)
		go func(v *volumeCheck) {
			defer wg.Done()
			defer close(v.done)
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				v.fail(fmt.Sprintf("not read: %s", ctx.Err()))
				return
			}
			defer func() { <-sem }()
			v.check(ctx, opts)
		}(v)
	}

	// print in volume order as each volume finishes
	var members, failed, volFaults int
	for _, v := range vols {
		<-v.done
		for _, r := range v.results {
			members++
			if r.reason == "" {
				fmt.Fprintf(stdout, "ok\t%s\n", r.key)
			} else {
				failed++
				fmt.Fprintf(stdout, "FAIL\t%s\t%s\n", r.key, r.reason)
			}
		}
		if v.problem != "" {
			volFaults++
			log.Printf("volume %s/%s: %s", opts.bucket, v.key, v.problem)
		}
	}
	wg.Wait()

	if failed > 0 || volFaults > 0 {
		log.Printf("verify %s/%s: %d of %d members failed, %d of %d volumes had faults",
			opts.bucket, opts.RunPrefix, failed, members, volFaults, len(vols))
		return exitFailure
	}
	log.Printf("verified %d members in %d volumes of %s/%s",
		members, len(vols), opts.bucket, opts.RunPrefix)
	return exitOK
}

// planVolumeChecks groups the manifest's member records by volume, in the
// manifest's volume order, each volume's members sorted by offset.
func planVolumeChecks(m *packmanifest.Manifest) []*volumeCheck {
	byKey := map[string]*volumeCheck{}
	var vols []*volumeCheck

	get := func(key string) *volumeCheck {
		if v, ok := byKey[key]; ok {
			return v
		}
		v := &volumeCheck{key: key, done: make(chan struct{})}
		byKey[key] = v
		vols = append(vols, v)
		return v
	}

	for i := range m.Volumes {
		get(m.Volumes[i].Key).record = &m.Volumes[i]
	}
	for i := range m.Members {
		v := get(m.Members[i].Volume)
		v.members = append(v.members, &m.Members[i])
	}
	for _, v := range vols {
		sort.SliceStable(v.members, func(i, j int) bool {
			return v.members[i].Offset < v.members[j].Offset
		})
	}
	return vols
}

// fail marks every member not yet given a result as failed with reason.
func (v *volumeCheck) fail(reason string) {
	for _, mr := range v.members[len(v.results):] {
		v.results = append(v.results, memberResult{key: mr.Key, reason: reason})
	}
}

// check reads the volume once and records a result for every member.
func (v *volumeCheck) check(ctx context.Context, opts *Options) {
	// members must lie in order without overlapping, or a single pass
	// cannot reach them all
	var end int64
	for _, mr := range v.members {
		if mr.Offset < end || mr.Size < 0 || mr.Offset < 0 {
			v.problem = "the manifest's member offsets overlap or are invalid"
			v.fail("manifest offsets overlap or are invalid")
			return
		}
		end = mr.Offset + mr.Size
	}
	if v.record != nil && end > v.record.Size {
		v.problem = fmt.Sprintf("members extend to byte %d of a %d-byte volume", end, v.record.Size)
		v.fail("member lies beyond the end of the volume")
		return
	}

	rd := &resumingReader{ctx: ctx, opts: opts, key: v.key, attempts: max(opts.MaxAttempts, 1)}
	defer rd.Close()

	volHash := sha256.New()
	src := io.TeeReader(rd, volHash)
	var pos int64

	for _, mr := range v.members {
		want, err := hex.DecodeString(mr.SHA256)
		if err != nil || len(want) != sha256.Size {
			// skip over its bytes so later members can still be checked
			if _, err := io.CopyN(io.Discard, src, mr.Offset+mr.Size-pos); err != nil {
				v.fail(fmt.Sprintf("not read: %s", err))
				v.problem = fmt.Sprintf("reading at byte %d: %s", rd.pos, err)
				return
			}
			pos = mr.Offset + mr.Size
			v.results = append(v.results, memberResult{key: mr.Key,
				reason: fmt.Sprintf("manifest has an invalid sha256 %q", mr.SHA256)})
			continue
		}

		if _, err := io.CopyN(io.Discard, src, mr.Offset-pos); err != nil {
			v.fail(fmt.Sprintf("not read: %s", err))
			v.problem = fmt.Sprintf("reading at byte %d: %s", rd.pos, err)
			return
		}
		h := sha256.New()
		n, err := io.CopyN(h, src, mr.Size)
		pos = mr.Offset + n
		if err != nil {
			v.fail(fmt.Sprintf("read %d of %d bytes: %s", n, mr.Size, err))
			v.problem = fmt.Sprintf("reading at byte %d: %s", rd.pos, err)
			return
		}
		if got := h.Sum(nil); !bytes.Equal(got, want) {
			v.results = append(v.results, memberResult{key: mr.Key,
				reason: fmt.Sprintf("sha256 %x does not match the manifest's %s", got, mr.SHA256)})
			continue
		}
		v.results = append(v.results, memberResult{key: mr.Key})
	}

	// read the rest so the volume as a whole can be checked too
	rest, err := io.Copy(io.Discard, src)
	if err != nil {
		v.problem = fmt.Sprintf("reading at byte %d: %s", rd.pos, err)
		return
	}
	v.checkWhole(pos+rest, volHash)
}

// checkWhole compares the volume's length and SHA-256 with its record.
func (v *volumeCheck) checkWhole(size int64, h hash.Hash) {
	if v.record == nil {
		v.problem = "the manifest has no record for this volume"
		return
	}
	if size != v.record.Size {
		v.problem = fmt.Sprintf("read %d bytes, the manifest records %d", size, v.record.Size)
		return
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != v.record.SHA256 {
		v.problem = fmt.Sprintf("sha256 %s does not match the manifest's %s", got, v.record.SHA256)
	}
}

// resumingReader reads an object from pos to end, or with end 0 to the
// object's own end.  If the body fails partway, it asks again for the bytes from where it stopped, up to
// attempts GETs in all, so a long read is not lost to one dropped
// connection.  The SDK's own retries cover each GET request, not a body
// that fails after the response has started.
type resumingReader struct {
	ctx      context.Context
	opts     *Options
	key      string
	attempts int

	body  io.ReadCloser
	etag  *string // from the first GET; a resumed GET must match it
	pos   int64
	end   int64
	tries int
	err   error
}

func (r *resumingReader) Read(p []byte) (int, error) {
	for {
		if r.err != nil {
			return 0, r.err
		}
		if r.body == nil {
			if err := r.open(); err != nil {
				r.err = err
				return 0, err
			}
		}

		n, err := r.body.Read(p)
		r.pos += int64(n)
		if err == nil || errors.Is(err, io.EOF) {
			return n, err
		}

		// the body failed: drop it and resume from r.pos on the next call
		r.body.Close()
		r.body = nil
		if r.tries >= r.attempts || r.ctx.Err() != nil {
			r.err = fmt.Errorf("%w (after %d reads)", err, r.tries)
			if n > 0 {
				return n, nil
			}
			return 0, r.err
		}
		log.Printf("volume %s/%s: read failed at byte %d, resuming: %s",
			r.opts.bucket, r.key, r.pos, err)
		if n > 0 {
			return n, nil
		}
	}
}

func (r *resumingReader) open() error {
	r.tries++

	in := &s3.GetObjectInput{
		Bucket: aws.String(r.opts.bucket),
		Key:    aws.String(r.key),
	}
	if r.end > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-%d", r.pos, r.end-1))
	} else if r.pos > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-", r.pos))
	}
	if r.tries > 1 {
		// the rest of the same object, or nothing: splicing the tail of
		// a replaced object onto the head of the old one would hash bytes
		// that never existed together
		in.IfMatch = r.etag
	}

	s3client := r.opts.s3.Get()
	out, err := s3client.GetObject(r.ctx, in)
	r.opts.s3.Put(s3client)
	if err != nil {
		return fmt.Errorf("fetching %s/%s: %w", r.opts.bucket, r.key, err)
	}
	r.body = out.Body
	if r.etag == nil {
		r.etag = out.ETag
	}
	return nil
}

func (r *resumingReader) Close() {
	if r.body != nil {
		r.body.Close()
		r.body = nil
	}
}
