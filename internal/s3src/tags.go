package s3src

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/stanford-rc/s3up/internal/s3client"
)

// ReadTags reads the tags of the object r is reading into r.Attrs, with a
// request of its own.  It asks even when the response to r's read counted
// no tags, since a server leaves the count out when the reader may not read
// them.
//
// A tag request cannot be pinned to an ETag, and naming a version needs
// another permission, so this reads the current version's tags: it fails
// with ErrChanged if the server says that is not the version being read.
func (r *Reader) ReadTags(ctx context.Context, pool *s3client.Pool) error {
	client := pool.Get()
	out, err := client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
		Bucket: aws.String(r.obj.Bucket),
		Key:    aws.String(r.obj.Key),
	})
	pool.Put(client)
	if err != nil {
		var api smithy.APIError
		switch {
		case errors.As(err, &api) && api.ErrorCode() == "NoSuchTagSet":
			return nil // how some servers say it has none
		case StatusOf(err) == http.StatusNotFound:
			return fmt.Errorf("%s: %w", r.obj.URL(), ErrMissing)
		}
		return fmt.Errorf("reading the tags of %s: %w", r.obj.URL(), err)
	}
	if v := aws.ToString(out.VersionId); v != "" && r.versionID != "" && v != r.versionID {
		return fmt.Errorf("%s: %w: its tags are those of version %s", r.obj.URL(), ErrChanged, v)
	}
	r.attrs.Tags = make(map[string]string, len(out.TagSet))
	for _, t := range out.TagSet {
		r.attrs.Tags[aws.ToString(t.Key)] = aws.ToString(t.Value)
	}
	return nil
}
