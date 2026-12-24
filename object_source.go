package main

import (
	"context"
	"log"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/stanford-rc/s3up/internal/s3client"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// objectSource opens source objects, for copies and packs alike, reading
// their tags too with -preserve-source-tags and otherwise counting those
// that have some, so that the run can say they were not kept.
type objectSource struct {
	pool   *s3client.Pool
	tags   bool
	unkept atomic.Int64
}

// open is s3src.Open.  The Reader's Attrs hold the object's tags if they
// were asked for; if they cannot be read, neither can the object.
func (s *objectSource) open(ctx context.Context, obj s3src.Object) (*s3src.Reader, error) {
	r, err := s3src.Open(ctx, s.pool, obj)
	if err != nil {
		return nil, err
	}
	r.Logf = log.Printf
	if s.tags {
		if err := r.ReadTags(ctx, s.pool); err != nil {
			r.Close()
			return nil, err
		}
	} else if r.Attrs().TagCount > 0 {
		s.unkept.Add(1)
	}
	return r, nil
}

// report says how many objects had tags that were not kept.
func (s *objectSource) report() {
	if s == nil {
		return
	}
	if n := s.unkept.Load(); n > 0 {
		log.Printf("warning: %d of the objects read have tags, which were not preserved; use -preserve-source-tags to preserve them", n)
	}
}

// taggingHeader is tags as the x-amz-tagging header gives them, or nil if
// there are none.
func taggingHeader(tags map[string]string) *string {
	if len(tags) == 0 {
		return nil
	}
	q := url.Values{}
	for k, v := range tags {
		q.Set(k, v)
	}
	// a space as %20, which no server can take for a plus sign
	s := strings.ReplaceAll(q.Encode(), "+", "%20")
	return &s
}
