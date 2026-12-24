// Package packrun reads a pack run and the patch runs that fill it in.
//
// A pack run skips inputs it cannot read, and records each one in its
// manifest.  A patch run packs just those inputs later, under the run's
// prefix without its slash plus ".patch-N/", and its run record names the
// run it fills in and the SHA-256 of that run's manifest.  The base run is
// never rewritten: its manifest is immutable, so the link points from the
// patch back to the base, and a reader of the base finds its patches by
// listing the keys that start with "<base>.patch-".
//
// s3up's extract follows the links, and s3up-slurm's patch reads them to
// work out what is still missing.  Both use this package, so that the two
// cannot disagree about which patches count.
package packrun

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

const patchInfix = ".patch-"

// SiblingPrefix is the key prefix every patch of base starts with.
func SiblingPrefix(base string) string {
	return strings.TrimSuffix(base, "/") + patchInfix
}

// PatchPrefix is base's patch prefix number n.
func PatchPrefix(base string, n int) string {
	return SiblingPrefix(base) + strconv.Itoa(n) + "/"
}

// PatchNumber returns N when prefix is base's patch prefix
// "<base>.patch-N/", N being a decimal counting from 1 with no leading zero.
// The strict form keeps one patch from having two spellings.
func PatchNumber(base, prefix string) (int, bool) {
	rest, ok := strings.CutPrefix(prefix, SiblingPrefix(base))
	if !ok {
		return 0, false
	}
	digits, ok := strings.CutSuffix(rest, "/")
	if !ok || digits == "" || digits[0] == '0' || len(digits) > 9 {
		return 0, false
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, false
		}
	}
	n, _ := strconv.Atoi(digits)
	return n, true
}

// PatchBase returns the run that prefix would be a patch of, going by the
// form of prefix alone.
func PatchBase(prefix string) (string, bool) {
	i := strings.LastIndex(prefix, patchInfix)
	if i <= 0 {
		return "", false
	}
	base := prefix[:i] + "/"
	_, ok := PatchNumber(base, prefix)
	return base, ok
}

// FetchManifest downloads and parses the manifest of the run at prefix,
// and returns the SHA-256 of the manifest object's bytes.
func FetchManifest(ctx context.Context, c *s3.Client, bucket, prefix string) (*packmanifest.Manifest, string, error) {
	key := prefix + packmanifest.FileName
	out, err := c.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, "", fmt.Errorf("fetching %s/%s (a run without a manifest is incomplete): %w",
			bucket, key, err)
	}
	defer out.Body.Close()

	// packmanifest.Read reads to the end of the object, since a gzip
	// reader in its default multistream mode stops only at EOF, so the
	// digest covers every byte
	h := sha256.New()
	m, err := packmanifest.Read(io.TeeReader(out.Body, h))
	if err != nil {
		return nil, "", fmt.Errorf("%s/%s: %w", bucket, key, err)
	}
	return m, hex.EncodeToString(h.Sum(nil)), nil
}

// ListPatches returns the prefixes of base's patches that hold a manifest,
// in patch order, and those that hold objects but no manifest, which are
// patch runs that did not finish.
func ListPatches(ctx context.Context, c *s3.Client, bucket, base string) (complete, unfinished []string, err error) {
	sibling := SiblingPrefix(base)
	seen := map[string]bool{} // patch prefix -> has a manifest

	in := &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(sibling)}
	for {
		out, err := c.ListObjectsV2(ctx, in)
		if err != nil {
			return nil, nil, err
		}
		for _, obj := range out.Contents {
			key := aws.ToString(obj.Key)
			slash := strings.IndexByte(key[len(sibling):], '/')
			if slash < 0 {
				continue
			}
			prefix := key[:len(sibling)+slash+1]
			if _, ok := PatchNumber(base, prefix); !ok {
				continue
			}
			seen[prefix] = seen[prefix] || key == prefix+packmanifest.FileName
		}
		if !aws.ToBool(out.IsTruncated) || out.NextContinuationToken == nil {
			break
		}
		in.ContinuationToken = out.NextContinuationToken
	}

	for p, ok := range seen {
		if ok {
			complete = append(complete, p)
		} else {
			unfinished = append(unfinished, p)
		}
	}
	byNumber := func(s []string) {
		sort.Slice(s, func(i, j int) bool {
			a, _ := PatchNumber(base, s[i])
			b, _ := PatchNumber(base, s[j])
			return a < b
		})
	}
	byNumber(complete)
	byNumber(unfinished)
	return complete, unfinished, nil
}

// A Run is one run of a chain.
type Run struct {
	Prefix   string
	Manifest *packmanifest.Manifest
}

// A Chain is a run, then the patches that fill it in, in patch order.
type Chain struct {
	Bucket string
	Runs   []Run

	// Ignored says why each patch that was found was left out.
	Ignored []string

	// Unused counts the patches in Ignored that hold a manifest: they
	// finished, so what they hold is missing from the chain.
	Unused int

	// ListErr is set when the patches could not be listed, so that a
	// member that is not found can say the search was incomplete.
	ListErr error

	// Highest is the largest patch number the listing found, finished
	// or not, linked or not, so that a new patch can take a number no
	// earlier attempt has left objects under.
	Highest int
}

// LoadChain fetches the run at prefix and, when it is not itself a patch,
// every complete patch that links to it.  A patch without a manifest, or
// one that links to a different manifest, is left out and said so in
// Ignored.  A failure to list the patches is not an error: the chain then
// holds the run alone, with ListErr set.
func LoadChain(ctx context.Context, c *s3.Client, bucket, prefix string) (*Chain, error) {
	m, sum, err := FetchManifest(ctx, c, bucket, prefix)
	if err != nil {
		return nil, err
	}
	ch := &Chain{Bucket: bucket, Runs: []Run{{prefix, m}}}
	if m.Run.Patches != "" {
		return ch, nil
	}

	complete, unfinished, err := ListPatches(ctx, c, bucket, prefix)
	if err != nil {
		ch.ListErr = err
		return ch, nil
	}
	for _, p := range append(append([]string(nil), complete...), unfinished...) {
		if n, _ := PatchNumber(prefix, p); n > ch.Highest {
			ch.Highest = n
		}
	}
	for _, p := range unfinished {
		ch.Ignored = append(ch.Ignored, fmt.Sprintf(
			"ignoring patch %s/%s: it has no manifest, so that patch run did not finish", bucket, p))
	}
	for _, p := range complete {
		pm, _, err := FetchManifest(ctx, c, bucket, p)
		if err != nil {
			ch.Ignored = append(ch.Ignored, fmt.Sprintf("ignoring patch %s/%s: %s", bucket, p, err))
			ch.Unused++
			continue
		}
		if pm.Run.Patches != prefix || pm.Run.BaseManifestSHA256 != sum {
			ch.Ignored = append(ch.Ignored, fmt.Sprintf(
				"ignoring patch %s/%s: it patches %q with manifest sha256 %q, not this run's %s",
				bucket, p, pm.Run.Patches, pm.Run.BaseManifestSHA256, sum))
			ch.Unused++
			continue
		}
		ch.Runs = append(ch.Runs, Run{p, pm})
	}
	return ch, nil
}

// Member finds key, newest run first; within a run the last record wins,
// as it would in a catalog.  It returns the prefix of the run holding it.
func (ch *Chain) Member(key string) (*packmanifest.MemberRecord, string) {
	for i := len(ch.Runs) - 1; i >= 0; i-- {
		m := ch.Runs[i].Manifest
		for j := len(m.Members) - 1; j >= 0; j-- {
			if m.Members[j].Key == key {
				return &m.Members[j], ch.Runs[i].Prefix
			}
		}
	}
	return nil, ""
}

// MemberNamed finds the member whose name is name, as Member does by key.
func (ch *Chain) MemberNamed(name string) (*packmanifest.MemberRecord, string) {
	for i := len(ch.Runs) - 1; i >= 0; i-- {
		m := ch.Runs[i].Manifest
		for j := len(m.Members) - 1; j >= 0; j-- {
			if m.Members[j].Name() == name {
				return &m.Members[j], ch.Runs[i].Prefix
			}
		}
	}
	return nil, ""
}

// Keys returns every member key of the chain with the name it is for.  A
// patch of the chain may give a key to a newer copy of the same name, but
// must not give it to another name.
func (ch *Chain) Keys() map[string]string {
	out := map[string]string{}
	for _, r := range ch.Runs {
		for _, m := range r.Manifest.Members {
			out[m.Key] = m.Name()
		}
	}
	return out
}

// skippedNamed finds the newest record of name being skipped.
func (ch *Chain) skippedNamed(name string) *packmanifest.SkippedRecord {
	for i := len(ch.Runs) - 1; i >= 0; i-- {
		m := ch.Runs[i].Manifest
		for j := len(m.Skipped) - 1; j >= 0; j-- {
			if m.Skipped[j].Name() == name {
				return &m.Skipped[j]
			}
		}
	}
	return nil
}

// Skipped finds the newest record of key being skipped.
func (ch *Chain) Skipped(key string) (*packmanifest.SkippedRecord, string) {
	for i := len(ch.Runs) - 1; i >= 0; i-- {
		m := ch.Runs[i].Manifest
		for j := len(m.Skipped) - 1; j >= 0; j-- {
			if m.Skipped[j].Key == key {
				return &m.Skipped[j], ch.Runs[i].Prefix
			}
		}
	}
	return nil, ""
}

// Holes returns the inputs the chain skipped and no run of it holds: for
// each, the newest record of it being skipped, in the order the base run
// first skipped them.  Inputs are matched to members by name, not key,
// since two names can share a label.  A skipped record with no name,
// because the path could not be made into one, is a hole of its own, and
// so is nothing skipped as a duplicate, since an earlier input of the same
// path is what holds it.
func (ch *Chain) Holes() []packmanifest.SkippedRecord {
	var out []packmanifest.SkippedRecord
	seen := map[string]bool{}
	for _, r := range ch.Runs {
		for _, s := range r.Manifest.Skipped {
			if s.Reason == packmanifest.SkipDuplicate {
				continue
			}
			name := s.Name()
			id := "n:" + name
			if name == "" {
				id = "p:" + s.SourcePath()
			}
			if seen[id] {
				continue
			}
			seen[id] = true
			if name != "" {
				if m, _ := ch.MemberNamed(name); m != nil {
					continue
				}
				s = *ch.skippedNamed(name)
			}
			out = append(out, s)
		}
	}
	return out
}
