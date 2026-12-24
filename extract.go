package main

// Extract mode: restore one member of a pack run.  See extract_run.go for
// checking a whole run and restore.go for restoring many files.
//
// The run manifest names the member's volume, the offset of its data within
// the volume, its size and its SHA-256.  The member is read with a ranged GET
// of exactly those bytes, or from a local copy of the volume given with
// -volume-file.
//
// There are three destinations, and they do not offer the same guarantee:
//
//   - a path given with -o is written through a temporary file beside it,
//     and only a member whose SHA-256 matches is given its mtime and renamed
//     into place.  An existing -o is never replaced.  Nothing reaches the
//     destination unless it verified.
//
//   - -o - streams the member to standard output, hashing as it goes.  The
//     bytes are gone before the digest is known, so a mismatch can only be
//     reported after the fact: the exit status is 1 and the error names how
//     many bytes were already written.  This is the one path without the
//     verify-before-write guarantee, and a consumer reading the pipe may act
//     on bad bytes before s3up exits.
//
//   - -verify-only reads and checks the member and writes it nowhere.
//
// On Elm, a ranged GET of a volume whose data is on tape stages the whole
// volume first, so the cost of a restore is set by the volume size.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// runExtract executes extract mode and returns the exit status.
func runExtract(ctx context.Context, opts *Options, stdin io.Reader, stdout io.Writer) int {
	if opts.restoring() {
		return runRestore(ctx, opts, stdin, stdout)
	}
	if opts.Member == "" {
		return runVerifyRun(ctx, opts, stdout)
	}
	if err := extractMember(ctx, opts, stdout); err != nil {
		log.Printf("extract %s: %s", opts.Member, err)
		return exitFailure
	}
	if opts.Verbose {
		switch {
		case opts.VerifyOnly:
			log.Printf("verified %s", opts.Member)
		case opts.Output == "-":
			log.Printf("wrote %s to standard output", opts.Member)
		default:
			log.Printf("restored %s to %s", opts.Member, opts.Output)
		}
	}
	return exitOK
}

// fetchPackManifest downloads and parses the manifest of the run at
// -run-prefix.
func fetchPackManifest(ctx context.Context, opts *Options) (*packmanifest.Manifest, error) {
	m, _, err := fetchRunManifest(ctx, opts, opts.RunPrefix)
	return m, err
}

// toStdout reports whether the member is to be streamed to standard output.
func toStdout(opts *Options) bool {
	return !opts.VerifyOnly && opts.Output == "-"
}

// isTerminal reports whether w is a character device, which standard output
// is when it has not been redirected.
func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

// alreadyWritten describes bytes that have escaped before a failure was
// detected, which only happens when streaming to standard output.
func alreadyWritten(opts *Options, n int64) string {
	if !toStdout(opts) {
		return "; nothing was written"
	}
	return fmt.Sprintf("; %d bytes had already been written to standard output"+
		" and must be discarded", n)
}

// findMember finds the member -member names: by its key; by its exact
// name, which for a member read from S3 is its bucket, a slash, and its
// key; by an s3://bucket/key URL, for such a member; and last by a local
// path, cleaned as pack cleans one, so that a file can be asked for by its
// path whatever its key.
func findMember(chain *packrun.Chain, want string) (*packmanifest.MemberRecord, string) {
	if m, from := chain.Member(want); m != nil {
		return m, from
	}
	if m, from := chain.MemberNamed(want); m != nil {
		return m, from
	}
	if loc, err := s3src.ParseURL(want); err == nil && loc.Key != "" {
		if m, from := chain.MemberNamed(s3src.Object{Bucket: loc.Bucket, Key: loc.Key}.Name()); m != nil {
			return m, from
		}
	}
	if name, err := memberName(want); err == nil {
		return chain.MemberNamed(name)
	}
	return nil, ""
}

func extractMember(ctx context.Context, opts *Options, stdout io.Writer) error {
	toFile := !opts.VerifyOnly && opts.Output != "-"

	if toFile {
		if _, err := os.Lstat(opts.Output); err == nil {
			return fmt.Errorf("%s already exists; refusing to replace it", opts.Output)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}

	if toStdout(opts) && isTerminal(stdout) {
		return errors.New("refusing to write a member to a terminal; " +
			"redirect standard output, or give -o a path")
	}

	chain, err := loadRunChain(ctx, opts)
	if err != nil {
		return err
	}
	member, from := findMember(chain, opts.Member)
	if member == nil && opts.Restore != restoreRun && chain.Runs[0].Manifest.Run.Since != "" {
		// a run made with -since knows which run holds what it did not
		// pack itself
		member, err = findInBaseline(ctx, opts, chain.Runs[0])
		if err != nil && !errors.Is(err, errNotInBaseline) {
			return err
		}
		from = opts.RunPrefix // already logged
	}
	if member == nil {
		return notFound(chain, opts, opts.Member)
	}
	if opts.Verbose && from != opts.RunPrefix {
		log.Printf("%s is in patch %s/%s", opts.Member, opts.bucket, from)
	}
	if member.Kind != "" {
		return restoreEntry(opts, member)
	}

	want, err := hex.DecodeString(member.SHA256)
	if err != nil || len(want) != sha256.Size {
		return fmt.Errorf("manifest has an invalid sha256 %q", member.SHA256)
	}
	if member.Size < 0 || member.Offset < 0 {
		return fmt.Errorf("manifest has an invalid size or offset")
	}

	src, closeSrc, err := openMember(ctx, opts, member)
	if err != nil {
		return err
	}
	defer closeSrc()

	// the member goes to a temporary file beside -o, to standard output,
	// or nowhere; only the first can be held back until it has verified
	var dst io.Writer
	var tmp *os.File
	committed := false

	switch {
	case opts.VerifyOnly:
		dst = io.Discard
	case opts.Output == "-":
		dst = stdout
	default:
		tmp, err = os.CreateTemp(filepath.Dir(opts.Output), ".s3up-extract-*")
		if err != nil {
			return err
		}
		defer func() {
			if !committed {
				tmp.Close()
				os.Remove(tmp.Name())
			}
		}()
		dst = tmp
	}

	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(src, member.Size))
	if err != nil {
		return fmt.Errorf("reading %s: %w%s", member.Volume, err, alreadyWritten(opts, n))
	}
	if n != member.Size {
		return fmt.Errorf("read %d bytes from %s, expected %d%s",
			n, member.Volume, member.Size, alreadyWritten(opts, n))
	}
	if got := h.Sum(nil); !bytes.Equal(got, want) {
		return fmt.Errorf("sha256 %x does not match the manifest's %s%s",
			got, member.SHA256, alreadyWritten(opts, n))
	}

	// nothing to commit when the bytes went to standard output or were
	// only counted
	if tmp == nil {
		return nil
	}

	if err := finishFile(tmp, member); err != nil {
		return err
	}

	// re-check just before the rename, which would replace a file
	// created at -o in the meantime
	if _, err := os.Lstat(opts.Output); err == nil {
		return fmt.Errorf("%s was created during the restore; refusing to replace it", opts.Output)
	}
	if err := os.Rename(tmp.Name(), opts.Output); err != nil {
		return err
	}
	committed = true
	return nil
}

// finishFile makes a restored file's contents durable, closes it, and gives
// it the member's mtime, mode and owner.
func finishFile(tmp *os.File, member *packmanifest.MemberRecord) error {
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if mtime, err := time.Parse(time.RFC3339Nano, member.MTime); err == nil {
		os.Chtimes(tmp.Name(), mtime, mtime)
	}
	restoreOwnerMode(tmp.Name(), member)
	return nil
}

// checkEntry refuses a record of a directory or link that cannot be right.
func checkEntry(member *packmanifest.MemberRecord) error {
	switch member.Kind {
	case packmanifest.KindDir, packmanifest.KindSymlink:
	default:
		return fmt.Errorf("manifest has an unknown kind %q", member.Kind)
	}
	if member.Size != 0 || member.SHA256 != packmanifest.EmptySHA256 {
		return fmt.Errorf("manifest records data for %s", kindName(member.Kind))
	}
	return nil
}

func kindName(kind string) string {
	if kind == packmanifest.KindDir {
		return "a directory"
	}
	return "a symbolic link"
}

// placeLink creates a symbolic link member at path, which must not exist,
// with its owner and mtime.
func placeLink(path string, member *packmanifest.MemberRecord) error {
	if err := os.Symlink(member.LinkTarget(), path); err != nil {
		return err
	}
	restoreOwnerMode(path, member)
	if mtime, err := time.Parse(time.RFC3339Nano, member.MTime); err == nil {
		if err := restoreLinkTime(path, mtime); err != nil {
			log.Printf("%s: cannot restore the mtime: %s", path, err)
		}
	}
	return nil
}

// restoreEntry restores a directory or symbolic link member, which has no
// data, so the manifest is all it needs: nothing is read from the volume.
// The directory or link is created at -o directly, which fails rather than
// replace anything there.
func restoreEntry(opts *Options, member *packmanifest.MemberRecord) error {
	if err := checkEntry(member); err != nil {
		return err
	}

	switch {
	case opts.VerifyOnly:
		return nil
	case opts.Output == "-":
		return fmt.Errorf("it is %s, which has no data to write to standard output; give -o a path", kindName(member.Kind))
	}

	if member.Kind == packmanifest.KindSymlink {
		return placeLink(opts.Output, member)
	}
	if err := os.Mkdir(opts.Output, 0o700); err != nil {
		return err
	}
	restoreOwnerMode(opts.Output, member)
	if mtime, err := time.Parse(time.RFC3339Nano, member.MTime); err == nil {
		os.Chtimes(opts.Output, mtime, mtime)
	}
	return nil
}

// openMember returns a reader positioned at the member's data.
func openMember(ctx context.Context, opts *Options, member *packmanifest.MemberRecord) (io.Reader, func(), error) {
	if member.Size == 0 {
		return eofReader{}, func() {}, nil
	}

	if opts.VolumeFile != "" {
		fh, err := os.Open(opts.VolumeFile)
		if err != nil {
			return nil, nil, err
		}
		fi, err := fh.Stat()
		if err != nil {
			fh.Close()
			return nil, nil, err
		}
		if member.Offset+member.Size > fi.Size() {
			fh.Close()
			return nil, nil, fmt.Errorf("%s is %d bytes, too short for the member at %d+%d; "+
				"is it a copy of %s?", opts.VolumeFile, fi.Size(), member.Offset, member.Size, member.Volume)
		}
		return io.NewSectionReader(fh, member.Offset, member.Size), func() { fh.Close() }, nil
	}

	s3client := opts.s3.Get()
	defer opts.s3.Put(s3client)

	out, err := s3client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(opts.bucket),
		Key:    aws.String(member.Volume),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", member.Offset, member.Offset+member.Size-1)),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("fetching %s/%s: %w", opts.bucket, member.Volume, err)
	}
	return out.Body, func() { out.Body.Close() }, nil
}

type eofReader struct{}

func (eofReader) Read([]byte) (int, error) { return 0, io.EOF }
