package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// prepOptions are the knobs prep exposes.  Every one has a site default, so
// the common invocation is two positional arguments and nothing else.
type prepOptions struct {
	Site      string
	Label     string
	Profile   string
	ShardSize ByteSize
	PartSize  ByteSize

	ShardFiles int

	Partition   string
	Throttle    int
	PackTime    Duration
	CPUsPerTask int
	MemPerTask  string

	VerifyThrottle          int
	VerifyTime              Duration
	VerifyConcurrentObjects int

	ConcurrentObjects int
	ConcurrentParts   int
	Checksum          string
	S3up              string

	SessionRoot string

	SkipReadCheck bool

	Files string
}

// DefaultShardSize is the target bytes per pack task.  At the ~47 MB/s a
// single task measured against Elm this is about 40 minutes of work, which
// fits a two hour limit with room for a slow node.
const DefaultShardSize = ByteSize(100 << 30)

// DefaultPartSize mirrors s3up's own default, and is used only to report
// the node-local buffer a task needs.  It is not passed to s3up.
const DefaultPartSize = ByteSize(5 << 30)

// DefaultChecksum matches s3up's own default.  A pack run's lasting record
// of integrity is its manifest, which holds a SHA-256 for every member and
// for every whole volume whatever this is set to; the S3 checksum only
// verifies the upload and later server-side checks.  SHA256 is
// cryptographic at every level, and with it the volume's manifest SHA-256
// falls out of the upload's own hashing, where any other algorithm costs
// a further pass over every byte.  CRC64NVME's part-size independence buys
// nothing here, because the manifest already holds a whole-volume digest.
const DefaultChecksum = "SHA256"

// checksumNames are the -checksum values s3up accepts.
var checksumNames = []string{"SHA256", "SHA1", "CRC32", "CRC32C", "CRC64NVME"}

// validChecksum reports whether s3up accepts name, which must already be
// upper case: prep normalizes it so the plan and the job agree exactly.
func validChecksum(name string) bool {
	return slices.Contains(checksumNames, name)
}

// A verify task holds one SHA-256 stream per volume it is reading and
// buffers nothing, so it needs far less than a pack task.
const (
	verifyCPUsPerTask = 1
	verifyMemPerTask  = "2G"
)

// timeHeadroom multiplies the estimated transfer time to get --time.  Three
// covers a node transferring at a third of the assumed rate, which is
// already below the measured one.
const timeHeadroom = 3

func runPrep(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var o prepOptions

	fs := newFlagSet("prep", stderr, prepUsage)

	// A site file sets the defaults of some options, which are described
	// here by the built-in ones.
	builtin := DefaultSite()
	fs.StringVar(&o.Site, "site", "",
		"`file` of site defaults (default $S3UP_SLURM_SITE, or the built-in ones)")
	fs.StringVar(&o.Label, "label", "",
		"`name` of the session directory (default: the source directory's name, or with "+
			"-files the list's without its extension); required when the list is standard input")
	fs.StringVar(&o.Profile, "profile", "",
		"AWS profile `name` s3up reads credentials and endpoint from (default $AWS_PROFILE)")
	fs.Var(&o.ShardSize, "shard-size",
		fmt.Sprintf("`size` of the files in each shard, which one pack task packs (default %s)", DefaultShardSize))
	fs.IntVar(&o.ShardFiles, "shard-files", 0,
		"most files, directories and links in a shard, for a tree of many small files; a shard "+
			"ends at whichever of this and -shard-size it reaches first, and prep says when one holds 500000 or more (default: no limit)")
	fs.Var(&o.PartSize, "part-size",
		fmt.Sprintf("s3up's part `size`, for the buffer-space report (default %s)", DefaultPartSize))
	fs.StringVar(&o.Partition, "partition", "",
		"Slurm partition `name` for the pack and verify arrays; required unless the site file sets one, and without it prep "+
			"lists the partitions there are")
	fs.IntVar(&o.Throttle, "throttle", 0,
		"most pack tasks to run at once, the %N in --array (default: as many as fit the "+
			"server's request limit, up to 12)")
	fs.Var(&o.PackTime, "time",
		"time limit of a pack task, a `duration` such as 2h15m or a Slurm time such as 02:15:00, "+
			"1-00:00:00 or 90 for minutes (default: derived from the bytes and files of the slowest "+
			"shard, and capped at the partition's limit)")
	fs.IntVar(&o.CPUsPerTask, "cpus-per-task", 0,
		fmt.Sprintf("CPUs per pack task (default %d)", builtin.CPUsPerTask))
	fs.StringVar(&o.MemPerTask, "mem", "",
		fmt.Sprintf("memory per pack task, a `size` as sbatch takes it (default %s)", builtin.MemPerTask))
	fs.IntVar(&o.VerifyThrottle, "verify-throttle", 0,
		"most verify tasks to run at once (default: chosen as for -throttle)")
	fs.Var(&o.VerifyTime, "verify-time",
		"time limit of a verify task, a `duration` as for -time (default: derived from the largest shard)")
	fs.IntVar(&o.VerifyConcurrentObjects, "verify-concurrent-objects", 1,
		"volumes each verify task reads at once (s3up -concurrent-objects)")
	fs.IntVar(&o.ConcurrentObjects, "concurrent-objects", 1, "volumes each pack task sends at once")
	fs.IntVar(&o.ConcurrentParts, "concurrent-parts", 1, "parts of each volume a pack task sends at once")
	fs.StringVar(&o.Checksum, "checksum", DefaultChecksum,
		"checksum `algorithm` s3up uses: SHA256, SHA1, CRC32, CRC32C or CRC64NVME")
	fs.StringVar(&o.S3up, "s3up", "",
		fmt.Sprintf("`path` of the s3up the jobs run (default %q, found through the job's PATH)", builtin.S3up))
	fs.StringVar(&o.SessionRoot, "session-root", "",
		"`directory` that session directories live in (default $SCRATCH/.s3up)")
	fs.BoolVar(&o.SkipReadCheck, "skip-read-check", false,
		"do not check that every file can be read, saving one metadata call per file")
	fs.StringVar(&o.Files, "files", "",
		"pack the paths this `list` names, separated by NUL, in place of source_path (\"-\" for "+
			"standard input)")

	pos, tail, err := parseArgs(fs, args)
	if err != nil {
		return errUsage
	}
	want := 2
	if o.Files != "" {
		want = 1
	}
	if len(pos) != want || tail != nil {
		fs.Usage()
		return errUsage
	}
	if o.Files == "-" && o.Label == "" {
		return errors.New("-files - needs -label: a list read from standard input has no name to label the session by")
	}

	site, err := LoadSite(o.Site)
	if err != nil {
		return err
	}

	// The partition decides the time limit, the per-user limits and
	// whether a task can be preempted, so it is asked for rather than
	// assumed, and read from Slurm before anything is walked.
	partition := pick(o.Partition, site.Partition)
	if partition == "" {
		msg := "-partition is required: name the Slurm partition the pack and verify arrays run in"
		if choices := partitionChoices(); choices != "" {
			msg += "; partitions you can see:\n" + choices
		}
		return errors.New(msg)
	}
	facts, err := readPartition(partition)
	if err != nil {
		return fmt.Errorf("-partition %s: %w", partition, err)
	}

	// The files come from a walk of source, or from a list.  The list is
	// opened now, so that a wrong name costs nothing, and read after the
	// preflight, as the tree is walked.
	var source, listName, defaultLabel string
	var list io.Reader
	if o.Files != "" {
		listName = o.Files
		if o.Files == "-" {
			list = os.Stdin
		} else {
			fh, err := os.Open(o.Files)
			if err != nil {
				return fmt.Errorf("-files: %w", err)
			}
			defer fh.Close()
			list = fh
			defaultLabel = strings.TrimSuffix(filepath.Base(o.Files), filepath.Ext(o.Files))
			if abs, err := filepath.Abs(o.Files); err == nil {
				listName = abs
			}
		}
	} else {
		source, err = filepath.Abs(pos[0])
		if err != nil {
			return err
		}
		// Resolve before recording it: elm_archive resolves too, and a
		// plan that names a symlink would describe a different tree
		// after the link moved.
		if resolved, err := filepath.EvalSymlinks(source); err == nil {
			source = resolved
		}
		info, err := os.Stat(source)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", source)
		}
		defaultLabel = filepath.Base(source)
	}

	bucket, prefix, err := splitTarget(pos[len(pos)-1])
	if err != nil {
		return err
	}

	p := &Plan{
		Format:            planFormat,
		Source:            source,
		List:              listName,
		Bucket:            bucket,
		Profile:           pick(o.Profile, os.Getenv("AWS_PROFILE")),
		Created:           time.Now().UTC(),
		ShardSize:         pickSize(o.ShardSize, DefaultShardSize),
		ShardFiles:        o.ShardFiles,
		Partition:         partition,
		PartitionFacts:    facts,
		CPUsPerTask:       pickInt(o.CPUsPerTask, site.CPUsPerTask),
		MemPerTask:        pick(o.MemPerTask, site.MemPerTask),
		ConcurrentObjects: o.ConcurrentObjects,
		ConcurrentParts:   o.ConcurrentParts,
		Checksum:          o.Checksum,
		TempDirVar:        site.TempDirVar,
		S3up:              pick(o.S3up, site.S3up),
		Site:              site,
	}

	// s3up rejects an unknown -checksum with a usage error, which in a
	// job array means every task fails after its queue wait.
	p.Checksum = strings.ToUpper(p.Checksum)
	if !validChecksum(p.Checksum) {
		return fmt.Errorf("-checksum %q is not one of %s",
			o.Checksum, strings.Join(checksumNames, ", "))
	}

	if p.ShardFiles < 0 {
		return errors.New("-shard-files must be at least 1, or 0 for no limit")
	}
	if p.ConcurrentObjects < 1 || p.ConcurrentParts < 1 {
		return errors.New("-concurrent-objects and -concurrent-parts must be at least 1")
	}

	// The verify array spends the read budget the way pack spends the
	// write budget: one GET in flight per volume a task is reading.
	p.VerifyConcurrentObjects = o.VerifyConcurrentObjects
	p.VerifyCPUsPerTask = verifyCPUsPerTask
	p.VerifyMemPerTask = verifyMemPerTask
	if p.VerifyConcurrentObjects < 1 {
		return errors.New("-verify-concurrent-objects must be at least 1")
	}
	p.VerifyThrottle = pickInt(o.VerifyThrottle, min(12, site.ConcurrentReadCap/p.VerifyConcurrentObjects))
	if p.VerifyThrottle < 1 {
		return fmt.Errorf(
			"-verify-concurrent-objects %d is more reads per task than the whole %d-request budget",
			p.VerifyConcurrentObjects, site.ConcurrentReadCap)
	}

	// Throttle: as many tasks as the service's write budget allows, but
	// never more than twelve, which leaves half the budget for everyone
	// else sharing this credential.
	perTask := p.ConcurrentObjects * p.ConcurrentParts
	p.Throttle = pickInt(o.Throttle, min(12, site.ConcurrentWriteCap/perTask))
	if p.Throttle < 1 {
		return fmt.Errorf(
			"-concurrent-objects %d x -concurrent-parts %d is %d writes per task, "+
				"more than the whole %d-request budget",
			p.ConcurrentObjects, p.ConcurrentParts, perTask, site.ConcurrentWriteCap)
	}

	// Session directory: a label the user recognizes plus the time of the
	// prep, so a listing sorts each label's sessions oldest first.  The
	// label names only the session; the objects go under the prefix the
	// user gave, which is what they will look for.  What keeps two runs
	// apart is the preflight below, which refuses a prefix that already
	// holds objects, and s3up's own check of each shard's prefix at run
	// time.
	root := pick(o.SessionRoot, filepath.Join(os.Getenv("SCRATCH"), ".s3up"))
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	label := pick(o.Label, defaultLabel)
	dir, err := newSessionDir(root, label, p.Created)
	if err != nil {
		return err
	}
	p.dir = dir
	p.Label = filepath.Base(dir)
	p.Prefix = prefix

	// Preflight before the walk: a wrong profile or an occupied prefix
	// should cost a second, not however long the tree takes.
	if err := Preflight(ctx, p, stderr); err != nil {
		os.RemoveAll(dir)
		return err
	}

	// The read check catches, before anything is queued, the file that
	// pack would otherwise find it cannot open.  It costs one metadata
	// call per file, which someone who owns the tree, or has just fixed
	// its permissions, can decline.
	p.ReadChecked = !o.SkipReadCheck && readCheckSupported
	var warned int
	warn := func(msg string) {
		if warned < 10 {
			fmt.Fprintf(stderr, "warning: %s\n", msg)
		}
		warned++
	}
	var walked WalkResult
	if list != nil {
		fmt.Fprintf(stdout, "Reading %s\n", listName)
		listed, err := ReadList(list, p.ReadChecked, warn)
		if err != nil {
			os.RemoveAll(dir)
			return fmt.Errorf("-files: %w", err)
		}
		walked = listed.WalkResult
		p.ListMissing = listed.Missing
		p.ListNotRegular = listed.NotRegular
		p.ListDuplicates = listed.Duplicates
	} else {
		fmt.Fprintf(stdout, "Walking %s\n", source)
		walked, err = Walk(source, p.ReadChecked, warn)
		if err != nil {
			os.RemoveAll(dir)
			return err
		}
	}
	if warned > 10 {
		fmt.Fprintf(stderr, "warning: %d more paths that could not be listed or read\n", warned-10)
	}
	entries := walked.Entries
	if len(entries) == walked.Dirs+walked.Symlinks {
		os.RemoveAll(dir)
		return fmt.Errorf("%s: %w", pick(source, listName), errNoFiles)
	}
	p.Walked = time.Now().UTC()
	p.Unlisted = walked.Unlisted
	p.Unreadable = len(walked.Unreadable)
	p.Excluded = len(walked.Excluded)
	p.Dirs, p.Symlinks = walked.Dirs, walked.Symlinks
	p.Encoded = walked.Encoded
	p.Files = len(entries)
	for _, e := range entries {
		p.Bytes += e.Size
	}

	groups := Shards(entries, int64(p.ShardSize), p.ShardFiles)
	for i, g := range groups {
		var b int64
		for _, e := range g {
			b += e.Size
		}
		p.Shards = append(p.Shards, Shard{
			Number:  i + 1,
			Prefix:  fmt.Sprintf("%sshard-%03d/", p.Prefix, i+1),
			Files:   len(g),
			Bytes:   b,
			Attempt: 1,
		})
	}

	// Never throttle wider than the array: %12 against six shards is
	// noise in every squeue line for the life of the run.
	if p.Throttle > len(p.Shards) {
		p.Throttle = len(p.Shards)
	}
	if p.VerifyThrottle > len(p.Shards) {
		p.VerifyThrottle = len(p.Shards)
	}

	_, work := p.slowestPack()
	p.PackTime = pickDuration(o.PackTime, deriveTime(work, int64(site.AssumedRate), p.maxTime()))
	// Reading a shard back moves the same bytes, but opens no files;
	// volumes already released to tape add staging time on top.
	p.VerifyTime = pickDuration(o.VerifyTime, deriveTime(p.LargestShard(), int64(site.AssumedRate), p.maxTime()))

	if err := os.MkdirAll(filepath.Join(dir, logsDir), 0o755); err != nil {
		return err
	}
	if err := WriteSizeList(filepath.Join(dir, "paths.sz"), entries); err != nil {
		return err
	}
	if len(walked.Unreadable) > 0 {
		if err := WritePaths(filepath.Join(dir, unreadableList), walked.Unreadable); err != nil {
			return err
		}
	}
	if len(walked.Excluded) > 0 {
		if err := WritePaths(filepath.Join(dir, excludedList), walked.Excluded); err != nil {
			return err
		}
	}
	if err := WriteShardFiles(p, groups); err != nil {
		return err
	}
	if err := WriteJobs(p); err != nil {
		return err
	}
	if err := p.Save(); err != nil {
		return err
	}

	partSize := pickSize(o.PartSize, DefaultPartSize)
	Summarize(stdout, p, int64(partSize))
	if pf := append(walkFindings(p), partitionFindings(p)...); len(pf) > 0 {
		fmt.Fprintln(stdout)
		Report(stdout, pf)
	}

	fmt.Fprintf(stdout, "\nReview it with:  s3up-slurm review %s\n", p.Label)
	fmt.Fprintf(stdout, "Submit it with:  s3up-slurm submit -then-verify %s\n", p.Label)

	return nil
}

// sessionTimeFormat stamps a session's label with the UTC time of the
// prep, the same clock as the plan's Created and Walked times.  It sorts
// as text, so a listing shows each label's sessions in the order they
// were prepped.
const sessionTimeFormat = "20060102-150405"

// sessionStamp is the time part of a label, with a trailing Z so that
// nobody reads it as local time.
func sessionStamp(t time.Time) string {
	return t.UTC().Format(sessionTimeFormat) + "Z"
}

// newSessionDir creates <root>/<label>.<UTC time>Z.  Two preps of the same
// label inside one second get -2, -3 and so on, which still sort after the
// first and before the next second's.
func newSessionDir(root, label string, t time.Time) (string, error) {
	base := filepath.Join(root, label+"."+sessionStamp(t))
	dir := base
	for n := 2; ; n++ {
		err := os.Mkdir(dir, 0o755)
		if err == nil {
			return dir, nil
		}
		if !errors.Is(err, os.ErrExist) || n > 100 {
			return "", err
		}
		dir = fmt.Sprintf("%s-%d", base, n)
	}
}

// splitTarget parses "bucket/prefix/" into its two halves.  The prefix may
// be empty, and is normalised to end in "/" when it is not.
func splitTarget(s string) (bucket, prefix string, err error) {
	s = strings.TrimPrefix(s, "s3://")
	if s == "" {
		return "", "", errors.New("missing <bucket>[/prefix/] argument")
	}
	bucket, prefix, _ = strings.Cut(s, "/")
	if bucket == "" {
		return "", "", fmt.Errorf("%q has no bucket name", s)
	}
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return bucket, prefix, nil
}

// deriveTime turns the largest shard into a --time: the time it would take
// at the site's assumed rate, multiplied by the headroom, rounded up to a
// quarter hour, and held between half an hour and the partition's maximum.
//
// The point is not accuracy.  It is that nobody types 1-00:00:00 out of
// caution and then waits all afternoon for a job that cannot backfill.
func deriveTime(bytes, ratePerSecond int64, max time.Duration) Duration {
	if ratePerSecond < 1 {
		ratePerSecond = 1
	}
	d := time.Duration(bytes/ratePerSecond) * time.Second * timeHeadroom

	const quarter = 15 * time.Minute
	d = (d + quarter - 1) / quarter * quarter

	if d < 30*time.Minute {
		d = 30 * time.Minute
	}
	if max > 0 && d > max {
		d = max
	}
	return Duration(d)
}

func pick(v, def string) string {
	if v != "" {
		return v
	}
	return def
}

func pickInt(v, def int) int {
	if v != 0 {
		return v
	}
	return def
}

func pickSize(v, def ByteSize) ByteSize {
	if v != 0 {
		return v
	}
	return def
}

func pickDuration(v, def Duration) Duration {
	if v != 0 {
		return v
	}
	return def
}
