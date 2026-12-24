package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stanford-rc/s3up/internal/s3client"
)

// Preflight checks what can be checked before anything is submitted: that
// the profile resolves, that the bucket answers, and that the run prefix is
// clear.  s3up refuses a run prefix that already holds objects, so a prefix
// that is not clear means every task in the array fails -- an hour of queue
// wait to learn something a single request answers now.
//
// It uses the same client construction s3up itself uses, so a pass proves
// those credentials and that endpoint rather than something close to them.
func Preflight(ctx context.Context, p *Plan, warn io.Writer) error {
	pool, err := s3client.New(ctx, s3client.Config{
		Profile:   p.Profile,
		PathStyle: true,
		Share:     true,
		Program:   "s3up-slurm",
	})
	if err != nil {
		return fmt.Errorf("profile %q: %w", p.Profile, err)
	}

	c := pool.Get()
	defer pool.Put(c)

	return PreflightWith(ctx, c, p, warn)
}

// PreflightWith is Preflight against an already built client, so the checks
// can be tested against the in-process fake.
func PreflightWith(ctx context.Context, c *s3.Client, p *Plan, warn io.Writer) error {
	st, err := InspectPrefix(ctx, c, p.Bucket, p.Prefix)
	if err != nil {
		// The SDK's own text for a missing bucket is three lines of
		// request ids around the one word that matters, and "the
		// bucket is not there" is the most likely thing to be wrong
		// on a first run.
		var missing *types.NoSuchBucket
		if errors.As(err, &missing) {
			return fmt.Errorf(
				"bucket %q does not exist, or profile %q cannot see it",
				p.Bucket, p.Profile)
		}
		return err
	}

	if st.Occupied() {
		return fmt.Errorf(
			"s3://%s/%s already holds objects (e.g. %s); every run needs its own prefix",
			p.Bucket, p.Prefix, st.FirstKey)
	}

	// A versioned bucket can report a prefix as empty while still
	// holding every byte ever written to it, because ListObjectsV2
	// shows only current versions and a delete leaves a marker rather
	// than removing anything.  prep always makes a fresh unique prefix,
	// so this should never fire -- which is exactly why it is worth
	// saying when it does.
	if d := st.Describe(); d != "" && warn != nil {
		fmt.Fprintf(warn, "warning: s3://%s/%s %s\n", p.Bucket, p.Prefix, d)
	}

	return nil
}

// errNoFiles is returned when the walk found nothing to pack.  An empty run
// is a successful s3up run, so without this a mistyped source path produces
// a plan, an array and a manifest of zero members, and nothing anywhere
// says the dataset was missed.
var errNoFiles = errors.New("the walk found no regular files")
