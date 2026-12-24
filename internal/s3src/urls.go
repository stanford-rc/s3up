package s3src

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/nullist"
	"github.com/stanford-rc/s3up/internal/s3client"
)

// ScanURLs reads s3:// URLs from r, each ended by sep (a final one need not
// be), and calls fn with each in order.  Empty records are skipped.  The
// key part is taken literally; see ParseURL.  A URL that does not parse,
// or names a bucket but no key, stops the scan, and so does a list to be
// separated by NUL that has only newlines.
func ScanURLs(r io.Reader, sep byte, fn func(Location) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	if sep == 0 {
		sc.Split(nullist.Split())
	} else {
		sc.Split(func(data []byte, atEOF bool) (int, []byte, error) {
			if i := bytes.IndexByte(data, sep); i >= 0 {
				return i + 1, data[:i], nil
			}
			if atEOF && len(data) > 0 {
				return len(data), data, nil
			}
			return 0, nil, nil
		})
	}

	n := 0
	for sc.Scan() {
		n++
		text := sc.Text()
		if text == "" {
			continue
		}
		loc, err := ParseURL(text)
		if err != nil {
			return fmt.Errorf("input record %d: %w", n, err)
		}
		if loc.Key == "" {
			return fmt.Errorf("input record %d: %q names a bucket but no object", n, text)
		}
		if err := fn(loc); err != nil {
			return err
		}
	}
	if err := sc.Err(); errors.Is(err, nullist.ErrNoNUL) {
		return fmt.Errorf("reading input: %w: for one URL per line, use -input-format s3url-lines", err)
	} else if err != nil {
		return fmt.Errorf("reading input: %w", err)
	}
	return nil
}

// StatusOf returns the HTTP status of a failed request, or 0.
func StatusOf(err error) int {
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

// Head looks up one object.  A missing object is ErrMissing.
func Head(ctx context.Context, pool *s3client.Pool, loc Location) (Object, error) {
	client := pool.Get()
	out, err := client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(loc.Bucket),
		Key:    aws.String(loc.Key),
	})
	pool.Put(client)
	if err != nil {
		if StatusOf(err) == http.StatusNotFound {
			return Object{}, fmt.Errorf("%s: %w", loc.URL(), ErrMissing)
		}
		return Object{}, fmt.Errorf("looking up %s: %w", loc.URL(), err)
	}
	return Object{
		Bucket:       loc.Bucket,
		Key:          loc.Key,
		Size:         aws.ToInt64(out.ContentLength),
		ETag:         unquote(aws.ToString(out.ETag)),
		LastModified: aws.ToTime(out.LastModified),
		VersionID:    aws.ToString(out.VersionId),
	}, nil
}

// Looked is the outcome of looking up one location.
type Looked struct {
	Loc Location
	Obj Object
	Err error
}

// HeadAll looks up each location read from in, at most n at a time, and
// sends the outcomes on the channel it returns in the order the locations
// arrived.  The channel is closed once in is closed and every outcome sent,
// or soon after ctx is done.
func HeadAll(ctx context.Context, pool *s3client.Pool, in <-chan Location, n int) <-chan Looked {
	n = max(n, 1)
	out := make(chan Looked)

	// each lookup gets its own one-slot channel, queued in input order;
	// sem bounds the lookups in flight, and the queue's capacity how far
	// they may run ahead of the caller
	queue := make(chan chan Looked, 2*n)
	sem := make(chan struct{}, n)
	go func() {
		defer close(queue)
		for {
			var loc Location
			select {
			case l, ok := <-in:
				if !ok {
					return
				}
				loc = l
			case <-ctx.Done():
				return
			}
			res := make(chan Looked, 1)
			select {
			case queue <- res:
			case <-ctx.Done():
				return
			}
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				res <- Looked{Loc: loc, Err: context.Cause(ctx)}
				return
			}
			go func() {
				defer func() { <-sem }()
				obj, err := Head(ctx, pool, loc)
				res <- Looked{Loc: loc, Obj: obj, Err: err}
			}()
		}
	}()

	go func() {
		defer close(out)
		for {
			var res chan Looked
			select {
			case r, ok := <-queue:
				if !ok {
					return
				}
				res = r
			case <-ctx.Done():
				return
			}
			var l Looked
			select {
			case l = <-res:
			case <-ctx.Done():
				return
			}
			select {
			case out <- l:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}
