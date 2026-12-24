package main

// Closing a session: storing its record beside its run, then removing it.
//
// Most of what a session directory holds is found nowhere in the bucket:
// that each shard was read back and verified, what the walk left out, how
// the jobs were set up and what they logged.  close bundles the directory
// into one object at the top of the run's prefix, outside every shard's,
// since s3up -resume refuses a shard holding an object it does not know,
// and removes the directory only
// once s3up has uploaded and verified that object.

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/s3client"
	"github.com/stanford-rc/s3up/internal/version"
)

const closeUsage = `usage: s3up-slurm close [options] [label ...]

Stores a verified session's record in the bucket, then removes its local
directory.  The record is one object at the top of the run's prefix,

  <prefix><label>.session.tar.gz

holding the plan, path lists, job files, job records, logs and patch
rounds, with two files added at its start:

  index.nul    the shard each path went to: NUL-terminated records of the
               shard's number, a tab and the path
  close.json   what became of each shard's pack and verify task

The shards' journals are left out: only a retry reads them, and what they
hold is in each shard's manifest.  The logs name files and compute nodes,
and anyone who can read the prefix can read the record.

The directory is removed only once s3up has uploaded the record and
verified it.  Nothing in the bucket is changed or removed: if the run
already has a record of this session, the new one is named
<label>.session-2.tar.gz, and so on.

Name the sessions to close, or select them with -verified.  A session is
closed only if nothing of it is queued or running and it is verified, with
or without patches; -force closes one whose shards skipped inputs that no
patch has sent.  A session at any other stage has more to do, or is for
"s3up-slurm clean".

To bring a session back, to patch it for example, unpack its record under
the session root:

  aws s3 cp s3://<bucket>/<prefix><label>.session.tar.gz - |
      tar -C $SCRATCH/.s3up -xzf -

Examples:
  s3up-slurm close imaging-2024.20261219-152624Z
  s3up-slurm close -verified -older-than 7d

Options:
`

const (
	closeFormat = 1
	indexFile   = "index.nul"
	closeFile   = "close.json"
)

// closeRecord is close.json: how the session stood when it was closed, in
// the words of Slurm's accounting, which forgets, and of the task logs.
type closeRecord struct {
	Format  int       `json:"format"`
	Label   string    `json:"label"`
	Closed  time.Time `json:"closed"`
	Version string    `json:"s3up_slurm_version"`

	Bucket string `json:"bucket"`
	Prefix string `json:"prefix"`
	Source string `json:"source,omitempty"`
	List   string `json:"list,omitempty"`

	Stage    string `json:"stage"`
	Files    int    `json:"files"`
	Bytes    int64  `json:"bytes"`
	Excluded int    `json:"excluded"`
	Unlisted int    `json:"unlisted"`

	Shards  []closedShard `json:"shards"`
	Patches []closedPatch `json:"patches,omitempty"`
}

type closedShard struct {
	Number int        `json:"number"`
	Prefix string     `json:"prefix"`
	Files  int        `json:"files"`
	Bytes  int64      `json:"bytes"`
	Pack   closedTask `json:"pack"`
	Verify closedTask `json:"verify"`
}

type closedTask struct {
	Job     string `json:"job"`
	State   string `json:"state,omitempty"` // Slurm's
	Exit    string `json:"exit,omitempty"`
	Elapsed string `json:"elapsed,omitempty"`
	Log     string `json:"log,omitempty"` // the task log's verdict
	Skipped int    `json:"skipped,omitempty"`
}

type closedPatch struct {
	Round    int    `json:"round"`
	Shard    int    `json:"shard"`
	Prefix   string `json:"prefix"`
	Packed   bool   `json:"packed"`
	Verified bool   `json:"verified"`
}

func newCloseRecord(j judgedSession, now time.Time) *closeRecord {
	p := j.plan
	r := &closeRecord{
		Format: closeFormat, Label: p.Label, Closed: now.UTC(), Version: version.String(),
		Bucket: p.Bucket, Prefix: p.Prefix, Source: p.Source, List: p.List,
		Stage: j.stage, Files: p.Files, Bytes: p.Bytes, Excluded: p.Excluded, Unlisted: p.Unlisted,
	}
	task := func(v arrayView, n int, s taskState) closedTask {
		id, _ := v.cover(n)
		return closedTask{Job: id, State: s.State, Exit: s.Exit, Elapsed: s.Elapsed, Log: s.Log, Skipped: s.Skipped}
	}
	for i, st := range j.shards {
		s := p.Shards[i]
		r.Shards = append(r.Shards, closedShard{
			Number: s.Number, Prefix: s.Prefix, Files: s.Files, Bytes: s.Bytes,
			Pack: task(j.pack, s.Number, st.Pack), Verify: task(j.verify, s.Number, st.Verify),
		})
	}
	for _, rv := range j.rounds {
		for _, sp := range rv.patches {
			r.Patches = append(r.Patches, closedPatch{
				Round: rv.round.Number, Shard: sp.Shard, Prefix: sp.Prefix, Packed: sp.Packed, Verified: sp.Checked})
		}
	}
	return r
}

// closable says why a session may not be closed, or "" if it may.
func closable(j judgedSession, force bool) string {
	switch {
	case j.active:
		return "jobs are still queued or running"
	case !isVerified(j.stage):
		return j.stage + ", not verified; clean removes a session that is not worth finishing"
	case !force && strings.Contains(j.stage, "skipped"):
		return j.stage + "; patch it, or -force to close it as it is"
	}
	return ""
}

func runClose(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("close", stderr, closeUsage)
	root := fs.String("session-root", "", "where session directories live (default $SCRATCH/.s3up)")
	verified := fs.Bool("verified", false, "select verified sessions")
	olderThan := fs.String("older-than", "", "of those, only sessions prepped longer ago than this, e.g. 30d")
	force := fs.Bool("force", false, "also close verified sessions whose shards skipped inputs")
	dryRun := fs.Bool("n", false, "say what would be closed, and change nothing")
	s3up := fs.String("s3up", "", "the s3up to upload with (default: the one the session's jobs ran)")
	labels, tail, err := parseArgs(fs, args)
	if err != nil {
		return errUsage
	}
	if tail != nil {
		fs.Usage()
		return errUsage
	}
	if len(labels) == 0 && !*verified {
		fmt.Fprintln(stderr, "s3up-slurm close: name the sessions to close, or select them with -verified")
		fs.Usage()
		return errUsage
	}

	base := sessionRoot(*root)
	picked, kept, err := pickSessions(sessionPick{
		verb: "close", done: "closed", root: base, labels: labels, olderThan: *olderThan, verified: *verified,
	}, stdout, stderr)
	if err != nil {
		return err
	}

	// A signal does not stop s3up, which has its own handling of one,
	// but it does stop the directory being removed.
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	for _, j := range picked {
		label := j.plan.Label
		if why := closable(j, *force); why != "" {
			fmt.Fprintf(stdout, "kept     %s: %s\n", label, why)
			kept++
			continue
		}
		if *dryRun {
			fmt.Fprintf(stdout, "would close %s (%s)\n", label, j.stage)
			continue
		}
		bin := j.plan.S3up
		if *s3up != "" {
			bin = *s3up
		}
		url, size, err := closeSession(ctx, base, j, bin, stderr)
		if err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
		fmt.Fprintf(stdout, "closed   %s (%s): %s, %s\n", label, j.stage, url, ByteSize(size))
	}

	if kept > 0 && len(labels) > 0 {
		return errCleanKept
	}
	return nil
}

// closeSession stores a session's record and removes its directory.  Any
// error leaves the directory as it was, and says if the record is stored.
func closeSession(ctx context.Context, base string, j judgedSession, bin string, stderr io.Writer) (url string, size int64, err error) {
	key, err := recordKey(ctx, j.plan)
	if err != nil {
		return "", 0, err
	}
	url = fmt.Sprintf("s3://%s/%s", j.plan.Bucket, key)

	// beside the sessions, where there is room for a copy of one
	tmp, err := os.MkdirTemp(base, ".close-")
	if err != nil {
		return "", 0, err
	}
	defer os.RemoveAll(tmp)

	files, err := sessionFiles(j.dir)
	if err != nil {
		return "", 0, err
	}
	const bundle = "session.tar.gz"
	if err := writeBundle(filepath.Join(tmp, bundle), tmp, j, files, time.Now()); err != nil {
		return "", 0, fmt.Errorf("bundling the session: %w", err)
	}
	fi, err := os.Stat(filepath.Join(tmp, bundle))
	if err != nil {
		return "", 0, err
	}
	if err := ctx.Err(); err != nil {
		return "", 0, errors.New("interrupted; nothing was stored")
	}

	// The file is named relative to s3up's directory, since s3up takes
	// it for a glob and the session root may hold a glob's characters.
	args := []string{"-bucket", j.plan.Bucket, "-key", key, "-checksum", "SHA256"}
	if j.plan.Profile != "" {
		args = append(args, "-profile", j.plan.Profile)
	}
	if strings.ContainsRune(bin, filepath.Separator) {
		if bin, err = filepath.Abs(bin); err != nil {
			return "", 0, err
		}
	}
	cmd := exec.Command(bin, append(args, bundle)...)
	cmd.Dir = tmp
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", 0, fmt.Errorf("storing %s with %s: %w; the session is kept\n%s", url, bin, err, strings.TrimSpace(string(out)))
	}
	for _, line := range strings.Split(string(out), "\n") {
		if strings.Contains(line, "warning:") {
			fmt.Fprintln(stderr, line)
		}
	}

	if ctx.Err() != nil {
		return "", 0, fmt.Errorf("interrupted; %s is stored, and the session is kept", url)
	}
	now, err := sessionFiles(j.dir)
	if err != nil {
		return "", 0, fmt.Errorf("%s is stored, but the session is kept: %w", url, err)
	}
	if what := changedFile(files, now); what != "" {
		return "", 0, fmt.Errorf("%s changed while the session was being closed, so it is kept; "+
			"%s holds it as it was, and closing it again stores another", what, url)
	}
	if err := removeSession(base, j); err != nil {
		return "", 0, fmt.Errorf("%s is stored, but the session could not be removed: %w", url, err)
	}
	return url, fi.Size(), nil
}

// recordKey is the first name for the session's record that the run does
// not already use.
func recordKey(ctx context.Context, p *Plan) (string, error) {
	pool, err := s3client.New(ctx, s3client.Config{
		Profile: p.Profile, PathStyle: true, Share: true, Program: "s3up-slurm",
	})
	if err != nil {
		return "", fmt.Errorf("profile %q: %w", p.Profile, err)
	}
	c := pool.Get()
	defer pool.Put(c)

	stem := p.Prefix + p.Label + ".session"
	used := map[string]bool{}
	pages := s3.NewListObjectsV2Paginator(c, &s3.ListObjectsV2Input{
		Bucket: aws.String(p.Bucket), Prefix: aws.String(stem),
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return "", fmt.Errorf("listing s3://%s/%s: %w", p.Bucket, stem, err)
		}
		for _, o := range page.Contents {
			used[aws.ToString(o.Key)] = true
		}
	}
	key := stem + ".tar.gz"
	for n := 2; used[key]; n++ {
		key = fmt.Sprintf("%s-%d.tar.gz", stem, n)
	}
	return key, nil
}

// journalDirRe matches the journal directories a record leaves out.
var journalDirRe = regexp.MustCompile(`^shards/shard-[0-9]+\.journal$`)

// A sessionFile is one entry of a session directory.
type sessionFile struct {
	rel  string
	info fs.FileInfo
	link string // a symbolic link's target
}

// sessionFiles lists what a session's record holds of its directory, in
// path order.  It refuses anything but files, directories and links, since
// what is not in the record would be lost with the directory.
func sessionFiles(dir string) ([]sessionFile, error) {
	var out []sessionFile
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		switch {
		case d.IsDir() && journalDirRe.MatchString(rel):
			return fs.SkipDir
		case rel == indexFile || rel == closeFile:
			// from an earlier record this session was unpacked from
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		f := sessionFile{rel: rel, info: fi}
		switch {
		case fi.Mode()&fs.ModeSymlink != 0:
			if f.link, err = os.Readlink(path); err != nil {
				return err
			}
		case !fi.IsDir() && !fi.Mode().IsRegular():
			return fmt.Errorf("%s is not a file, directory or link", path)
		}
		out = append(out, f)
		return nil
	})
	return out, err
}

// changedFile names the first difference between two listings, or "".
func changedFile(a, b []sessionFile) string {
	for i := 0; i < len(a) || i < len(b); i++ {
		switch {
		case i >= len(a):
			return b[i].rel
		case i >= len(b):
			return a[i].rel
		case a[i].rel != b[i].rel || a[i].link != b[i].link || a[i].info.Mode() != b[i].info.Mode() ||
			a[i].info.Size() != b[i].info.Size() || !a[i].info.ModTime().Equal(b[i].info.ModTime()):
			return b[i].rel
		}
	}
	return ""
}

// writeBundle writes a session's record to file, using tmp for scratch.
// Every entry is under the session's label, so that it unpacks into the
// session root.
func writeBundle(file, tmp string, j judgedSession, files []sessionFile, now time.Time) (err error) {
	index := filepath.Join(tmp, indexFile)
	if err := writeIndex(index, j.plan); err != nil {
		return err
	}
	b, err := json.MarshalIndent(newCloseRecord(j, now), "", "  ")
	if err != nil {
		return err
	}
	summary := filepath.Join(tmp, closeFile)
	if err := os.WriteFile(summary, append(b, '\n'), 0o644); err != nil {
		return err
	}

	fh, err := os.Create(file)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := fh.Close(); err == nil {
			err = cerr
		}
	}()
	gz := gzip.NewWriter(fh)
	tw := tar.NewWriter(gz)

	add := func(path string, f sessionFile) error {
		hdr, err := tar.FileInfoHeader(f.info, f.link)
		if err != nil {
			return err
		}
		hdr.Name = j.plan.Label
		if f.rel != "." {
			hdr.Name += "/" + f.rel
		}
		if f.info.IsDir() {
			hdr.Name += "/"
		}
		hdr.Format = tar.FormatPAX
		hdr.AccessTime, hdr.ChangeTime = time.Time{}, time.Time{}
		// the record is for whoever unpacks it, not whoever packed it
		hdr.Uid, hdr.Gid, hdr.Uname, hdr.Gname = 0, 0, "", ""
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if !f.info.Mode().IsRegular() {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		// tar refuses a byte more than the header says, and the next
		// header, or Close, refuses a byte less
		_, err = io.Copy(tw, in)
		return err
	}

	// the added files first, so that reading either needs only the start
	for _, path := range []string{summary, index} {
		fi, err := os.Stat(path)
		if err != nil {
			return err
		}
		if err := add(path, sessionFile{rel: filepath.Base(path), info: fi}); err != nil {
			return err
		}
	}
	for _, f := range files {
		if err := add(filepath.Join(j.dir, filepath.FromSlash(f.rel)), f); err != nil {
			return fmt.Errorf("%s: %w", f.rel, err)
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
}

// writeIndex writes the shard each path went to, from the shards' lists.
func writeIndex(path string, p *Plan) (err error) {
	fh, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := fh.Close(); err == nil {
			err = cerr
		}
	}()
	bw := bufio.NewWriterSize(fh, 1<<20)
	for _, s := range p.Shards {
		paths, err := ReadPathList(filepath.Join(p.dir, s.List()))
		if err != nil {
			return err
		}
		for _, name := range paths {
			fmt.Fprintf(bw, "%03d\t%s\x00", s.Number, name)
		}
	}
	return bw.Flush()
}
