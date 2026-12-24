package main

// Uploading objects read from S3.
//
// Each source object is copied to an object of its own: -key followed by
// the source key with the -source prefix removed, or, for a list of URLs,
// by the whole source key.  The key is joined as it is, never cleaned, so
// "a//b" stays "a//b".
//
// An object is read once, in order, through a reader pinned to the ETag it
// was listed with, and the uploader buffers its parts as it does standard
// input, so parts still upload concurrently.  A ranged read per part would
// read each part twice, once to hash it and once to send it.  The reader
// opens the object only when the uploader first reads it, so an object
// waiting its turn holds no connection.  An object that changed or is gone
// by then fails, as does one that changes partway through or does not
// match a FULL_OBJECT checksum the server reports.
//
// The copy keeps what the source stores with the object: its content type,
// user metadata, the other headers in s3src.Attrs and, with -preserve-source-tags,
// its tags.  The response that
// carries the bytes gives them, so they are known only once the reading has
// begun, but always before the request that needs them.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync/atomic"

	"github.com/stanford-rc/s3up/internal/s3src"
)

// lazySource opens a source object on its first read.
type lazySource struct {
	ctx  context.Context
	from *objectSource
	obj  s3src.Object
	r    *s3src.Reader
	err  error
}

func (l *lazySource) Read(p []byte) (int, error) {
	if l.r == nil {
		if l.err != nil {
			return 0, l.err
		}
		r, err := l.from.open(l.ctx, l.obj)
		if err != nil {
			l.err = err
			return 0, err
		}
		for _, lost := range r.Attrs().Lost() {
			log.Printf("warning: %s: the copy leaves out %s", l.obj.URL(), lost)
		}
		l.r = r
	}
	return l.r.Read(p)
}

// attrs is what the source stores with the object, once it has been read
// from.
func (l *lazySource) attrs() s3src.Attrs {
	if l.r == nil {
		return s3src.Attrs{}
	}
	return l.r.Attrs()
}

func (l *lazySource) Close() error {
	if l.r != nil {
		return l.r.Close()
	}
	return nil
}

// sourceObjects returns the objects to upload from a -source listing or a
// list of s3:// URLs on stdin.  An object that cannot be looked up or
// keyed is logged and counted in failed.
func sourceObjects(ctx context.Context, opts *Options, stdin io.Reader, failed *atomic.Int64) (chan *uploadObject, error) {
	ch := make(chan *uploadObject)
	fail := func(format string, args ...any) {
		log.Printf(format, args...)
		failed.Add(1)
	}

	// seen guards a list of URLs against copying one object twice; a
	// listing names each object once
	seen := map[string]bool{}

	send := func(o s3src.Object) error {
		if o.DirMarker() {
			if opts.Verbose {
				log.Printf("skipping directory marker %s", o.URL())
			}
			return nil
		}
		rel := o.Key
		if opts.Source != "" {
			rel = strings.TrimPrefix(o.Key, opts.srcLoc.Key)
		}
		original := opts.key + rel
		key, err := S3Key(original, opts.EncodeKey)
		if err != nil {
			fail("%s: %s", o.URL(), err)
			return nil
		}
		if o.Bucket == opts.bucket && o.Key == key {
			fail("%s: it would be copied onto itself", o.URL())
			return nil
		}
		if opts.urlInput() {
			if seen[key] {
				log.Printf("skipping %s: listed more than once", o.URL())
				return nil
			}
			seen[key] = true
		}
		src := &lazySource{ctx: ctx, from: opts.objects, obj: o}
		select {
		case ch <- &uploadObject{
			bucket: opts.bucket,
			key:    key,
			rc:     src,
			attrs:  src.attrs,
			meta:   encodedKeyMeta(original, key),
		}:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}

	go func() {
		defer close(ch)
		var err error
		if opts.Source != "" {
			l := &s3src.Lister{
				Pool:   opts.src,
				Bucket: opts.srcLoc.Bucket,
				Prefix: opts.srcLoc.Key,
				Filter: opts.srcFilter,
			}
			err = l.Each(ctx, send)
		} else {
			err = sendURLs(ctx, opts, stdin, send, fail)
		}
		if err != nil && ctx.Err() == nil {
			fail("%s", err)
		}
	}()
	return ch, nil
}

// sendURLs reads a list of s3:// URLs, looks each one up, and sends those
// the size and time limits take.
func sendURLs(ctx context.Context, opts *Options, r io.Reader, send func(s3src.Object) error,
	fail func(string, ...any)) error {

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sep := byte(0)
	if opts.InputFormat == "s3url-lines" {
		sep = '\n'
	}
	locs := make(chan s3src.Location)
	scanned := make(chan error, 1)
	go func() {
		defer close(locs)
		scanned <- s3src.ScanURLs(r, sep, func(l s3src.Location) error {
			select {
			case locs <- l:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		})
	}()

	for res := range s3src.HeadAll(ctx, opts.src, locs, headConcurrency) {
		if res.Err != nil {
			if errors.Is(res.Err, s3src.ErrMissing) {
				fail("%s: no such object", res.Loc.URL())
			} else if ctx.Err() == nil {
				fail("%s: %s", res.Loc.URL(), res.Err)
			}
			continue
		}
		if f := opts.srcFilter; f != nil && !f.MatchAttrs(res.Obj.Size, res.Obj.LastModified) {
			continue
		}
		if err := send(res.Obj); err != nil {
			return err
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := <-scanned; err != nil {
		return fmt.Errorf("reading the list of URLs: %w", err)
	}
	return nil
}
