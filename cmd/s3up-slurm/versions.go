package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// PrefixState is what a run prefix holds, as a versioned bucket sees it.
//
// Campus Elm turns versioning on for every bucket and does not let clients
// turn it off, which has two consequences this tool has to be explicit
// about.  A delete does not remove anything: it writes a delete marker and
// leaves the bytes behind, still occupying quota.  And ListObjectsV2 shows
// only current versions, so a prefix whose objects have all been deleted
// reads as empty while still holding every byte ever written to it.
type PrefixState struct {
	// Current is the number of object keys with a live current version.
	Current      int
	FirstKey     string
	CurrentBytes int64

	// Noncurrent counts superseded versions, and DeleteMarkers counts
	// the tombstones a plain delete leaves.  Either being non-zero
	// means this prefix has been written before.
	Noncurrent      int
	NoncurrentBytes int64
	DeleteMarkers   int

	// Truncated reports that the scan stopped at its limit, so the
	// counts are lower bounds.
	Truncated bool

	// Versioned is false when the bucket reported no version
	// information, and VersionsChecked is false when the credential was
	// not allowed to ask.  A tool must not report "no old versions"
	// when what happened is "nobody would tell me".
	Versioned       bool
	VersionsChecked bool
}

// Occupied reports whether a run may write here.  s3up refuses a prefix
// that already holds objects, so this mirrors that rule.
func (s PrefixState) Occupied() bool { return s.Current > 0 }

// Shadowed reports whether the prefix holds bytes that no listing of
// current objects would show.
func (s PrefixState) Shadowed() bool { return s.Noncurrent > 0 || s.DeleteMarkers > 0 }

// Describe renders the shadow state for a report, or "" when there is
// nothing worth saying.
func (s PrefixState) Describe() string {
	if !s.VersionsChecked {
		return "could not be checked for older versions: this credential may not list object versions"
	}
	if !s.Shadowed() {
		return ""
	}
	more := ""
	if s.Truncated {
		more = " (at least)"
	}
	return fmt.Sprintf("holds%s %d noncurrent version(s) totalling %s and %d delete marker(s), "+
		"which no listing of current objects shows and which still occupy quota",
		more, s.Noncurrent, ByteSize(s.NoncurrentBytes), s.DeleteMarkers)
}

// inspectLimit bounds a prefix scan.  The counts are only ever used to
// warn, so a very large prefix is reported as a lower bound rather than
// paged through in full while someone waits at a prompt.
const inspectLimit = 10000

// InspectPrefix reports what bucket/prefix holds, including the versions a
// plain listing hides.
//
// A credential that may list a bucket is not necessarily allowed to list
// its versions, so an AccessDenied falls back to the current-object view
// with VersionsChecked left false, rather than failing the run over a
// check that is advisory.
func InspectPrefix(ctx context.Context, c *s3.Client, bucket, prefix string) (PrefixState, error) {
	st := PrefixState{VersionsChecked: true}

	var keyMarker, versionMarker *string
	for {
		out, err := c.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
			Bucket:          aws.String(bucket),
			Prefix:          aws.String(prefix),
			KeyMarker:       keyMarker,
			VersionIdMarker: versionMarker,
		})
		if err != nil {
			var re *smithyhttp.ResponseError
			if errors.As(err, &re) && re.HTTPStatusCode() == 403 {
				return inspectCurrentOnly(ctx, c, bucket, prefix)
			}
			return st, fmt.Errorf("listing versions of s3://%s/%s: %w", bucket, prefix, err)
		}

		for _, v := range out.Versions {
			st.Versioned = st.Versioned || aws.ToString(v.VersionId) != "null"
			if aws.ToBool(v.IsLatest) {
				st.Current++
				st.CurrentBytes += aws.ToInt64(v.Size)
				if st.FirstKey == "" {
					st.FirstKey = aws.ToString(v.Key)
				}
			} else {
				st.Noncurrent++
				st.NoncurrentBytes += aws.ToInt64(v.Size)
			}
		}
		if n := len(out.DeleteMarkers); n > 0 {
			st.Versioned = true
			st.DeleteMarkers += n
		}

		n := st.Current + st.Noncurrent + st.DeleteMarkers
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		if n >= inspectLimit {
			st.Truncated = true
			break
		}
		keyMarker, versionMarker = out.NextKeyMarker, out.NextVersionIdMarker
	}

	return st, nil
}

// inspectCurrentOnly is the fallback when versions cannot be listed.
func inspectCurrentOnly(ctx context.Context, c *s3.Client, bucket, prefix string) (PrefixState, error) {
	st := PrefixState{VersionsChecked: false}

	out, err := c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:  aws.String(bucket),
		Prefix:  aws.String(prefix),
		MaxKeys: aws.Int32(1),
	})
	if err != nil {
		return st, fmt.Errorf("listing s3://%s/%s: %w", bucket, prefix, err)
	}
	if len(out.Contents) > 0 {
		st.Current = len(out.Contents)
		st.FirstKey = aws.ToString(out.Contents[0].Key)
		st.CurrentBytes = aws.ToInt64(out.Contents[0].Size)
		st.Truncated = true
	}

	return st, nil
}
