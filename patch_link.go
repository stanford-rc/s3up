package main

// Patch runs.  See internal/packrun for how a patch links to its base and
// how a reader finds it.
//
// Extract follows the links: given a base run, it searches the newest
// patch first and the base last, so a member a patch supplies is found even
// though the base recorded it as skipped.  Given a patch's own prefix it
// reads that one run.  Verifying a whole run does not follow them; each
// patch is a run of its own and is verified by its own prefix.

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
)

// patchSiblingPrefix is the key prefix every patch of base starts with.
func patchSiblingPrefix(base string) string { return packrun.SiblingPrefix(base) }

// patchNumber returns N when prefix is base's patch prefix
// "<base>.patch-N/".
func patchNumber(base, prefix string) (int, bool) { return packrun.PatchNumber(base, prefix) }

// checkPatchPrefix validates -patches against -run-prefix without asking
// the server anything.
func checkPatchPrefix(base, run string) error {
	if !strings.HasSuffix(base, "/") || strings.TrimSuffix(base, "/") == "" {
		return fmt.Errorf("-patches must be a run prefix ending in '/': %q", base)
	}
	if _, ok := patchNumber(base, run); !ok {
		return fmt.Errorf("-run-prefix %q must be %sN/ to patch %s, with N counting from 1, "+
			"because that is where extract looks for patches", run, patchSiblingPrefix(base), base)
	}
	return nil
}

// fetchRunManifest downloads and parses the manifest of the run at prefix,
// and returns the SHA-256 of the manifest object's bytes.
func fetchRunManifest(ctx context.Context, opts *Options, prefix string) (*packmanifest.Manifest, string, error) {
	c := opts.s3.Get()
	defer opts.s3.Put(c)
	return packrun.FetchManifest(ctx, c, opts.bucket, prefix)
}

// linkPatch reads the base run a patch run names, and records its
// manifest's SHA-256 for the patch's run record.  A patch of a patch is
// refused: every patch names the base directly, so a reader of the base
// finds all of them with one listing.
func linkPatch(ctx context.Context, opts *Options) error {
	m, sum, err := fetchRunManifest(ctx, opts, opts.Patches)
	if err != nil {
		return fmt.Errorf("-patches: %w", err)
	}
	if m.Run.Patches != "" {
		return fmt.Errorf("-patches %s is itself a patch of %s; patch %s instead, as %sN/",
			opts.Patches, m.Run.Patches, m.Run.Patches, patchSiblingPrefix(m.Run.Patches))
	}
	if m.Run.Source != "" {
		return fmt.Errorf("-patches %s read its inputs from %s; patching a run read from S3 is not supported yet",
			opts.Patches, describeSource(m.Run.Source))
	}
	opts.patchBaseSHA256 = sum

	// the keys the base run and its patches already use
	c := opts.s3.Get()
	defer opts.s3.Put(c)
	ch, err := packrun.LoadChain(ctx, c, opts.bucket, opts.Patches)
	if err != nil {
		return fmt.Errorf("-patches: %w", err)
	}
	if ch.ListErr != nil {
		return fmt.Errorf("-patches: unable to list the patches of %s/%s, whose keys this one must not reuse: %w",
			opts.bucket, opts.Patches, ch.ListErr)
	}
	opts.patchKeys = ch.Keys()
	return nil
}

// loadRunChain fetches the run at opts.RunPrefix and, when it is not
// itself a patch, every complete patch that links to it, and logs each
// patch it leaves out and why.
func loadRunChain(ctx context.Context, opts *Options) (*packrun.Chain, error) {
	c := opts.s3.Get()
	defer opts.s3.Put(c)
	ch, err := packrun.LoadChain(ctx, c, opts.bucket, opts.RunPrefix)
	if err != nil {
		return nil, err
	}
	if ch.ListErr != nil {
		log.Printf("unable to list the patches of %s/%s, so only the run itself is searched: %s",
			opts.bucket, opts.RunPrefix, ch.ListErr)
	}
	for _, msg := range ch.Ignored {
		log.Print(msg)
	}
	return ch, nil
}

// notFound explains why key is in no run of the chain.
func notFound(ch *packrun.Chain, opts *Options, key string) error {
	where := fmt.Sprintf("run %s/%s", opts.bucket, opts.RunPrefix)
	if n := len(ch.Runs) - 1; n > 0 {
		where += fmt.Sprintf(" or its %d patches", n)
	}
	msg := "not a member of " + where
	if s, prefix := ch.Skipped(key); s != nil {
		msg = fmt.Sprintf("not a member of %s: run %s skipped it (%s", where, prefix, s.Reason)
		if s.Detail != "" {
			msg += ": " + s.Detail
		}
		msg += ")"
	}
	if ch.ListErr != nil {
		msg += fmt.Sprintf("; its patches could not be listed: %s", ch.ListErr)
	}
	return fmt.Errorf("%s", msg)
}
