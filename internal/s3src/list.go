package s3src

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stanford-rc/s3up/internal/s3client"
)

// Lister lists the objects under a prefix, in the byte order of their keys.
type Lister struct {
	Pool   *s3client.Pool
	Bucket string

	// Prefix is the source prefix.  Filter patterns are matched against
	// each key with Prefix removed.
	Prefix string

	// Filter, if not nil, decides which objects are passed on.  Its
	// Prefix narrows the listing itself.
	Filter *Filter

	// Unfiltered passes on every object under the narrowed prefix, for a
	// caller that applies Filter itself.
	Unfiltered bool

	// MaxKeys, if positive, asks for at most that many keys per page.
	MaxKeys int32
}

// ListPrefix is the prefix the listing asks for: Prefix, narrowed by the
// filter's patterns.  Every key the listing could pass on begins with it.
func (l *Lister) ListPrefix() string {
	if l.Filter != nil {
		return l.Prefix + l.Filter.Prefix()
	}
	return l.Prefix
}

// Each calls fn with every object the filter takes, or with every object
// under ListPrefix when Unfiltered is set, in strictly increasing
// byte order of key, and stops at the first error fn returns.
//
// Callers merge listings with sorted records, so the order is checked
// rather than trusted: a key that is not greater than the one before it
// fails the listing.  Keys are requested URL-encoded, since XML 1.0 cannot
// carry some characters an S3 key may hold, and decoded here; the SDK does
// not decode them.
func (l *Lister) Each(ctx context.Context, fn func(Object) error) error {
	prefix := l.ListPrefix()

	in := &s3.ListObjectsV2Input{
		Bucket:       aws.String(l.Bucket),
		Prefix:       aws.String(prefix),
		EncodingType: types.EncodingTypeUrl,
	}
	if l.MaxKeys > 0 {
		in.MaxKeys = aws.Int32(l.MaxKeys)
	}

	where := Location{l.Bucket, prefix}.URL()
	var last string
	first := true
	for {
		client := l.Pool.Get()
		out, err := client.ListObjectsV2(ctx, in)
		l.Pool.Put(client)
		if err != nil {
			return fmt.Errorf("listing %s: %w", where, err)
		}

		// a server that ignores encoding-type does not say it applied
		// one, and its keys must not be decoded
		encoded := out.EncodingType == types.EncodingTypeUrl

		for _, c := range out.Contents {
			key := aws.ToString(c.Key)
			if encoded {
				if key, err = url.QueryUnescape(key); err != nil {
					return fmt.Errorf("listing %s: decoding key %q: %w", where, aws.ToString(c.Key), err)
				}
			}
			if !first && key <= last {
				return fmt.Errorf("listing %s: key %q came after %q; the server did not list keys in byte order, "+
					"which a run depends on", where, key, last)
			}
			if !strings.HasPrefix(key, prefix) {
				return fmt.Errorf("listing %s: the server returned key %q, which is outside the prefix", where, key)
			}
			first, last = false, key

			obj := Object{
				Bucket:       l.Bucket,
				Key:          key,
				Size:         aws.ToInt64(c.Size),
				ETag:         unquote(aws.ToString(c.ETag)),
				LastModified: aws.ToTime(c.LastModified),
			}
			if l.Filter != nil && !l.Unfiltered && !l.Filter.Match(strings.TrimPrefix(key, l.Prefix), obj.Size, obj.LastModified) {
				continue
			}
			if err := fn(obj); err != nil {
				return err
			}
		}

		if !aws.ToBool(out.IsTruncated) {
			return nil
		}
		if aws.ToString(out.NextContinuationToken) == "" {
			return fmt.Errorf("listing %s: the server said the listing was truncated but gave no continuation token", where)
		}
		in.ContinuationToken = out.NextContinuationToken
	}
}
