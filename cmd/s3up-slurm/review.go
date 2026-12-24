package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
)

// A Finding is one thing review noticed.  Problems are things that will
// cost a run; notes are things worth knowing before you spend the queue
// time.
type Finding struct {
	Problem bool
	Msg     string
}

// Review re-derives every check from the files on disk rather than from the
// plan's own arithmetic, because the files are what sbatch will read and
// they may have been edited since prep wrote them.  Each of the four
// problems the December 2026 pilot hit by hand is one of these checks.
func Review(p *Plan, partSize int64) []Finding {
	var f []Finding
	problem := func(format string, a ...any) {
		f = append(f, Finding{Problem: true, Msg: fmt.Sprintf(format, a...)})
	}
	note := func(format string, a ...any) {
		f = append(f, Finding{Msg: fmt.Sprintf(format, a...)})
	}

	job, err := os.ReadFile(filepath.Join(p.dir, packJob))
	if err != nil {
		problem("%s: %s", packJob, err)
		return f
	}
	text := string(job)

	// 1. The array range against the shards that actually exist.  A
	//    range wider than the shard count gives tasks that exit 1 and
	//    stop any --dependency=afterok from firing; narrower silently
	//    leaves data unpacked.
	onDisk, err := filepath.Glob(filepath.Join(p.dir, shardsDir, "shard-*.nul"))
	if err != nil {
		problem("listing %s: %s", shardsDir, err)
	}
	checkArray := func(name, text string) (int, bool) {
		lo, hi, throttle, ok := parseArray(text)
		switch {
		case !ok:
			problem("%s has no readable #SBATCH --array line", name)
		case lo != 1 || hi != len(onDisk):
			problem("%s says --array=%d-%d but %s holds %d shard lists",
				name, lo, hi, shardsDir, len(onDisk))
		}
		return throttle, ok
	}
	throttle, ok := checkArray(packJob, text)
	if len(onDisk) != len(p.Shards) {
		problem("%s holds %d shard lists but the plan records %d",
			shardsDir, len(onDisk), len(p.Shards))
	}

	// 2. Every shard list is non-empty and has a prefix file.  An empty
	//    list is a successful s3up run that archives nothing.
	for _, s := range p.Shards {
		list := filepath.Join(p.dir, s.List())
		if st, err := os.Stat(list); err != nil || st.Size() == 0 {
			problem("%s is missing or empty", s.List())
			continue
		}
		n, err := CountPathList(list)
		if err != nil {
			problem("%s: %s", s.List(), err)
		} else if n != s.Files {
			problem("%s holds %d paths but the plan records %d",
				s.List(), n, s.Files)
		}
		pf := filepath.Join(p.dir, shardsDir,
			fmt.Sprintf("shard-%03d.prefix", s.Number))
		if b, err := os.ReadFile(pf); err != nil {
			problem("shard-%03d.prefix: %s", s.Number, err)
		} else if strings.TrimSpace(string(b)) != s.Prefix {
			problem("shard-%03d.prefix says %q but the plan says %q",
				s.Number, strings.TrimSpace(string(b)), s.Prefix)
		}
	}

	// 3. The concurrency budget.  Past the service's cap the extra
	//    requests come back Status 503 (Service Unavailable), and s3up
	//    retries rather than failing, so this costs throughput quietly
	//    instead of loudly.
	if !ok {
		throttle = p.Throttle
	}
	slots := throttle * p.ConcurrentObjects * p.ConcurrentParts
	cap_ := p.Site.ConcurrentWriteCap
	switch {
	case cap_ > 0 && slots > cap_:
		problem("%d tasks x %d objects x %d parts = %d concurrent writes, over the %d the service allows",
			throttle, p.ConcurrentObjects, p.ConcurrentParts, slots, cap_)
	case cap_ > 0 && slots > cap_*2/3:
		note("%d of the %d concurrent writes the service allows, shared with anything else using this credential",
			slots, cap_)
	}

	// 4. The time limit against the shard that takes longest.  Too short loses the
	//    task at the wall; too long makes the array unbackfillable,
	//    which is what turned a 37-task run into fourteen tasks and a
	//    thirty minute stall.
	checkTime := func(name, text string, work int64, shard, rates string) {
		limit, lok := parseTime(text)
		if !lok {
			problem("%s has no readable #SBATCH --time line", name)
			return
		}
		rate := int64(p.Site.AssumedRate)
		if rate < 1 {
			rate = 1
		}
		est := time.Duration(work/rate) * time.Second
		switch {
		case est > 0 && limit < est:
			problem("%s --time=%s is under the %s the slowest shard (%s) needs at %s",
				name, Duration(limit).Slurm(), round(est), shard, rates)
		case limit > 8*time.Hour && est*timeHeadroom < 2*time.Hour:
			problem("%s --time=%s is far more than the %s the slowest shard needs; a limit this long will not backfill",
				name, Duration(limit).Slurm(), round(est*timeHeadroom))
		}
		if m := p.maxTime(); m > 0 && limit > m {
			problem("%s --time=%s is over the %s partition %s allows",
				name, Duration(limit).Slurm(), Duration(m).Slurm(), p.Partition)
		}
		// The partition is what the facts were read for; a job file
		// edited to name another would be checked against the wrong
		// limits.
		if m := partitionRe.FindStringSubmatch(text); m == nil {
			problem("%s has no readable #SBATCH --partition line", name)
		} else if m[1] != p.Partition {
			problem("%s says --partition=%s but the plan was made for %s; prep again for %s",
				name, m[1], p.Partition, m[1])
		}
	}
	slowest, work := p.slowestPack()
	checkTime(packJob, text, work,
		fmt.Sprintf("%s in %d files", ByteSize(slowest.Bytes), slowest.Files), p.Site.packRates())

	// 5. One profile, one bucket.  Three hand-written scripts drifted
	//    to -profile test-elm in one and --profile elm in the others,
	//    which is only visible as an empty result much later.
	checkTarget := func(name, text string) {
		for _, want := range []struct{ what, value string }{
			{"profile", p.Profile},
			{"bucket", p.Bucket},
		} {
			if want.value != "" && !strings.Contains(text, shellQuote(want.value)) {
				problem("%s does not mention the plan's %s %q",
					name, want.what, want.value)
			}
		}
	}
	checkTarget(packJob, text)

	// 5a. The checksum.  A name s3up does not know fails every task with
	//     a usage error, after the whole queue wait, and a hand edit that
	//     changes it makes the run disagree with its own plan.
	if !validChecksum(p.Checksum) {
		problem("the plan's checksum %q is not one s3up accepts (%s)",
			p.Checksum, strings.Join(checksumNames, ", "))
	} else if !regexp.MustCompile(`(?m)^\s*-checksum\s+` +
		regexp.QuoteMeta(shellQuote(p.Checksum)) + `\s`).MatchString(text) {
		problem("%s does not pass the plan's -checksum %s", packJob, p.Checksum)
	}

	// 8. The verify array, which reads each shard back.  It shares the
	//    array, time and target checks with pack.job; what is its own is
	//    the read budget and that it really checks the whole run.
	if p.VerifyThrottle == 0 {
		note("this session predates verify.job; prep a new session to get one")
	} else if vb, err := os.ReadFile(filepath.Join(p.dir, verifyJob)); err != nil {
		problem("%s: %s", verifyJob, err)
	} else {
		vtext := string(vb)
		vthrottle, vok := checkArray(verifyJob, vtext)
		if !vok {
			vthrottle = p.VerifyThrottle
		}
		checkTime(verifyJob, vtext, p.LargestShard(),
			ByteSize(p.LargestShard()).String(), fmt.Sprintf("%s/s", p.Site.AssumedRate))
		checkTarget(verifyJob, vtext)

		reads := vthrottle * p.VerifyConcurrentObjects
		rcap := p.Site.ConcurrentReadCap
		switch {
		case rcap > 0 && reads > rcap:
			problem("%s: %d tasks x %d volumes = %d concurrent reads, over the %d the service allows",
				verifyJob, vthrottle, p.VerifyConcurrentObjects, reads, rcap)
		case rcap > 0 && reads > rcap*2/3:
			note("%s: %d of the %d concurrent reads the service allows, shared with anything else using this credential",
				verifyJob, reads, rcap)
		}

		// -member would check one file and pass; without -verify-only
		// s3up refuses the run, but only after the queue wait
		if !regexp.MustCompile(`(?m)-extract\s+-verify-only\b`).MatchString(vtext) {
			problem("%s does not run s3up -extract -verify-only", verifyJob)
		}
		if regexp.MustCompile(`(?m)^\s*-member\b`).MatchString(vtext) {
			problem("%s passes -member, which checks one file rather than the whole shard", verifyJob)
		}
	}

	// 9. The partition's own limits, as Slurm reported them.
	f = append(f, walkFindings(p)...)
	f = append(f, partitionFindings(p)...)

	// 6. Buffer space, which is the whole reason to prefer this to a
	//    staging-space tool, so it is worth stating rather than assuming.
	buf := p.BufferPerTask(partSize)
	note("buffer per task: %d x (%d + 1) x %s = %s in $%s",
		p.ConcurrentObjects, p.ConcurrentParts, ByteSize(partSize),
		ByteSize(buf), p.TempDirVar)
	if p.TempDirVar == "" {
		note("no node-local scratch configured for this site; parts buffer wherever TMPDIR points")
	}

	// 7. Staleness.  s3up compares each member's size and mtime when it
	//    opens it and records a "changed" skip rather than packing the
	//    wrong bytes, so an old plan degrades to a lossy run with an
	//    exact record of what it dropped, not a corrupt one.  Still
	//    worth saying out loud.
	if age := time.Since(p.Walked); age > 24*time.Hour {
		note("the walk is %s old; anything changed since will be recorded as a \"changed\" skip, not packed",
			age.Round(time.Hour))
	}

	return f
}

// round renders an estimate at a sensible precision.  Rounding to the
// minute turns a three second estimate into "0s", which reads as a bug in
// the tool rather than as a very small number.
func round(d time.Duration) time.Duration {
	if d < 10*time.Minute {
		return d.Round(time.Second)
	}
	return d.Round(time.Minute)
}

var arrayRe = regexp.MustCompile(`(?m)^#SBATCH\s+--array=(\d+)-(\d+)(?:%(\d+))?`)
var timeRe = regexp.MustCompile(`(?m)^#SBATCH\s+--time=(\S+)`)
var partitionRe = regexp.MustCompile(`(?m)^#SBATCH\s+--partition=(\S+)`)

func parseArray(s string) (lo, hi, throttle int, ok bool) {
	m := arrayRe.FindStringSubmatch(s)
	if m == nil {
		return 0, 0, 0, false
	}
	lo, _ = strconv.Atoi(m[1])
	hi, _ = strconv.Atoi(m[2])
	if m[3] != "" {
		throttle, _ = strconv.Atoi(m[3])
	} else {
		throttle = hi - lo + 1
	}
	return lo, hi, throttle, true
}

// parseTime reads a job file's #SBATCH --time line.
func parseTime(s string) (time.Duration, bool) {
	m := timeRe.FindStringSubmatch(s)
	if m == nil {
		return 0, false
	}
	return parseSlurmTime(m[1])
}

// Summarize prints the plan the way prep and review both report it.
func Summarize(w io.Writer, p *Plan, partSize int64) {
	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	fmt.Fprintf(tw, "Label:\t%s\n", p.Label)
	if p.List != "" {
		fmt.Fprintf(tw, "List:\t%s\n", p.List)
	} else {
		fmt.Fprintf(tw, "Source:\t%s\n", p.Source)
	}
	fmt.Fprintf(tw, "Run prefix:\ts3://%s/%s\n", p.Bucket, p.Prefix)
	fmt.Fprintf(tw, "Profile:\t%s\n", p.Profile)
	fmt.Fprintf(tw, "Site:\t%s (%s)\n", p.Site.Name, p.Site.From)
	fmt.Fprintf(tw, "Walked:\t%s\n", p.Walked.Format(time.RFC3339))
	if p.Dirs+p.Symlinks > 0 {
		fmt.Fprintf(tw, "Contents:\t%d files, %s, %d directories and %d symbolic links\n",
			p.Files-p.Dirs-p.Symlinks, ByteSize(p.Bytes), p.Dirs, p.Symlinks)
	} else {
		fmt.Fprintf(tw, "Contents:\t%d files, %s\n", p.Files, ByteSize(p.Bytes))
	}
	if p.Unlisted > 0 {
		fmt.Fprintf(tw, "Unlisted:\t%d paths the walk could not list or stat, left out of the plan\n", p.Unlisted)
	}
	if p.Excluded > 0 {
		fmt.Fprintf(tw, "Excluded:\t%d devices, sockets or FIFOs, left out of the plan (%s)\n",
			p.Excluded, excludedList)
	}
	if n := p.ListMissing + p.ListNotRegular; n > 0 {
		fmt.Fprintf(tw, "Listed:\t%d paths missing and %d devices, sockets or FIFOs when prep read the list; "+
			"pack will record each as skipped\n", p.ListMissing, p.ListNotRegular)
	}
	if p.ListDuplicates > 0 {
		fmt.Fprintf(tw, "Duplicates:\t%d paths listed more than once, kept once\n", p.ListDuplicates)
	}
	switch {
	case !p.ReadChecked:
		fmt.Fprintf(tw, "Read check:\tnot done\n")
	case p.Unreadable > 0:
		fmt.Fprintf(tw, "Read check:\t%d files cannot be read (%s)\n", p.Unreadable, unreadableList)
	default:
		fmt.Fprintf(tw, "Read check:\tevery file can be read\n")
	}
	if p.Encoded > 0 {
		fmt.Fprintf(tw, "Names:\t%d files have names that are not valid S3 keys; "+
			"pack keeps their exact bytes and looks them up by a percent-encoding\n", p.Encoded)
	}
	limit := p.ShardSize.String()
	if p.ShardFiles > 0 {
		limit += fmt.Sprintf(" or %d files", p.ShardFiles)
	}
	fmt.Fprintf(tw, "Shards:\t%d of up to %s (largest %s, most files %d)\n",
		len(p.Shards), limit, ByteSize(p.LargestShard()), p.mostFiles())
	fmt.Fprintf(tw, "Array:\t1-%d%%%d on %s, --time=%s\n",
		len(p.Shards), p.Throttle, p.Partition, p.PackTime.Slurm())
	if pt := p.PartitionFacts; pt.Name != "" {
		fmt.Fprintf(tw, "Partition:\t%s\n", describePartition(pt))
	}
	fmt.Fprintf(tw, "Write slots:\t%d of %d\n", p.WriteSlots(), p.Site.ConcurrentWriteCap)
	if p.VerifyThrottle > 0 {
		fmt.Fprintf(tw, "Verify array:\t1-%d%%%d on %s, --time=%s, %d of %d read slots\n",
			len(p.Shards), p.VerifyThrottle, p.Partition, p.VerifyTime.Slurm(),
			p.ReadSlots(), p.Site.ConcurrentReadCap)
	}
	fmt.Fprintf(tw, "Buffer per task:\t%s in $%s\n",
		ByteSize(p.BufferPerTask(partSize)), p.TempDirVar)
	fmt.Fprintf(tw, "Session:\t%s\n", p.dir)
	tw.Flush()
}

// Report prints findings and reports whether any was a problem.
func Report(w io.Writer, f []Finding) bool {
	var bad bool
	for _, x := range f {
		if x.Problem {
			bad = true
			fmt.Fprintf(w, "PROBLEM  %s\n", x.Msg)
		} else {
			fmt.Fprintf(w, "note     %s\n", x.Msg)
		}
	}
	return bad
}

// maxTime is the longest --time the plan's partition accepts: the
// partition's own limit as Slurm reported it, or the site's cap when the
// partition has none or a plan predates reading it.  Zero means no limit.
func (p *Plan) maxTime() time.Duration {
	if m := time.Duration(p.PartitionFacts.MaxTime); m > 0 {
		return m
	}
	return time.Duration(p.Site.MaxTime)
}

// walkFindings says what the walk could not see, and whether it found
// enough files to be worth a limit per shard.  None is a problem: the rest
// of the tree can still be archived, and the user may mean to leave these
// out.
func walkFindings(p *Plan) []Finding {
	var f []Finding
	if p.nowReadable > 0 {
		f = append(f, Finding{Msg: fmt.Sprintf(
			"%d files that could not be read before can be read now; %s and the plan are updated",
			p.nowReadable, unreadableList)})
	}
	if p.Unreadable > 0 {
		f = append(f, Finding{Msg: fmt.Sprintf(
			"%d files cannot be read (paths in %s): unless their permissions are fixed before "+
				"their shard runs, pack will skip each one and record it in the shard's manifest",
			p.Unreadable, filepath.Join(p.dir, unreadableList))})
	}
	if p.Unlisted > 0 {
		f = append(f, Finding{Msg: fmt.Sprintf(
			"%d directories or files could not be listed or stat'd: nothing under them is in "+
				"the plan, and nothing in S3 will record that they were left out",
			p.Unlisted)})
	}
	if n := p.mostFiles(); n >= manyFiles {
		f = append(f, Finding{Msg: fmt.Sprintf(
			"a shard holds %d files, which one task packs and a retry may have to pack again; "+
				"prep with -shard-files to divide them among more tasks", n)})
	}
	return f
}

// s3upHelpTimeout bounds the run of "s3up -help options" that s3upFindings makes.
var s3upHelpTimeout = 10 * time.Second

// newFlags are the s3up flags a job may pass that an older s3up rejects
// as a usage error.  job finds the flag as an argument in a job file, and
// help as an entry in the OPTIONS section of s3up's help.
var newFlags = []struct {
	name      string
	job, help *regexp.Regexp
}{
	{"-skipped-ok", regexp.MustCompile(`(?m)^\s+-skipped-ok\b`), regexp.MustCompile(`(?m)^\s+-skipped-ok\b`)},
	{"-patches", regexp.MustCompile(`(?m)^\s+-patches\b`), regexp.MustCompile(`(?m)^\s+-patches\b`)},
	{"-run-id", regexp.MustCompile(`(?m)^\s+-run-id\b`), regexp.MustCompile(`(?m)^\s+-run-id\b`)},
	{"-journal", regexp.MustCompile(`(?m)^\s+-journal\b`), regexp.MustCompile(`(?m)^\s+-journal\b`)},
	// passed only when a retry sets S3UP_RESUME, but a retry is no time
	// to learn that s3up rejects it
	{"-resume", regexp.MustCompile(`\$\{S3UP_RESUME:\+-resume\}`), regexp.MustCompile(`(?m)^\s+-resume\b`)},
}

// skippedOKRe is the first pass's flag that the gating tests probe for.
var skippedOKRe = newFlags[0].job

// journalRe and resumeHookRe find the lines in pack.job that "submit
// -retry" relies on: the journal -resume reads, and the hook that adds it.
var journalRe, resumeHookRe = newFlags[3].job, newFlags[4].job

// s3upFindings checks that the s3up the jobs name accepts the newer flags
// the job file passes.  An s3up from before them rejects each as a usage
// error, so every task would start, fail at once, and cancel its verify.
// It asks the binary review would run, on the same PATH that sbatch hands
// the jobs, and says so when it cannot run it at all.
func s3upFindings(p *Plan, jobPath string) []Finding {
	job, err := os.ReadFile(jobPath)
	if err != nil {
		return nil // Review reports an unreadable job
	}
	var passed []string
	for _, nf := range newFlags {
		if nf.job.Match(job) {
			passed = append(passed, nf.name)
		}
	}
	if len(passed) == 0 {
		return nil // an older job passes nothing new
	}
	name := filepath.Join(filepath.Base(filepath.Dir(jobPath)), filepath.Base(jobPath))
	if filepath.Dir(jobPath) == p.dir {
		name = filepath.Base(jobPath)
	}
	ctx, cancel := context.WithTimeout(context.Background(), s3upHelpTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, p.S3up, "-help", "options").Output()
	if err != nil {
		return []Finding{{Msg: fmt.Sprintf(
			"could not run %s -help options to check that it accepts %s, which %s passes: %v",
			p.S3up, strings.Join(passed, " and "), name, err)}}
	}
	var f []Finding
	for _, nf := range newFlags {
		if slices.Contains(passed, nf.name) && !nf.help.Match(out) {
			f = append(f, Finding{Problem: true, Msg: fmt.Sprintf(
				"%s does not accept %s, which %s passes, so every task would "+
					"fail with a usage error; install a newer s3up, or prep again with -s3up naming one",
				p.S3up, nf.name, name)})
		}
	}
	return f
}

// recheckUnreadable asks again about each file in unreadable.nul, which
// costs one metadata call per listed file rather than a walk of the tree.
// When some can be read now, it rewrites the list without them, or
// removes it when none are left, and saves the plan's new count; the
// permissions were fixed, so the session should stop warning about them.
// It does not look for files that have become unreadable since prep: that
// would take a walk, and pack records any it meets in the manifest.
func recheckUnreadable(p *Plan) error {
	if !p.ReadChecked || p.Unreadable == 0 || !readCheckSupported {
		return nil
	}
	path := filepath.Join(p.dir, unreadableList)
	listed, err := ReadPathList(path)
	if err != nil {
		return err
	}
	var still []string
	for _, f := range listed {
		if readable(f) != nil {
			still = append(still, f)
		}
	}
	// the list on disk is the record; a plan count that disagrees with it
	// is corrected even when nothing was fixed
	if len(still) == len(listed) && len(still) == p.Unreadable {
		return nil
	}

	if len(still) == 0 {
		if err := os.Remove(path); err != nil {
			return err
		}
	} else {
		tmp := path + ".tmp"
		if err := WritePaths(tmp, still); err != nil {
			return err
		}
		if err := os.Rename(tmp, path); err != nil {
			return err
		}
	}
	p.nowReadable = len(listed) - len(still)
	p.Unreadable = len(still)
	return p.Save()
}

// partitionFindings checks the session against the per-user limits of
// its partition's QOS, and says when the partition can preempt.
func partitionFindings(p *Plan) []Finding {
	var f []Finding
	note := func(format string, a ...any) {
		f = append(f, Finding{Msg: fmt.Sprintf(format, a...)})
	}
	pt := p.PartitionFacts
	if pt.Name == "" {
		return nil
	}
	if pt.Preempts() {
		note("partition %s preempts jobs (PreemptMode=%s): a preempted pack task is requeued, "+
			"finds its shard prefix occupied, and fails, and that shard must be cleared and packed again",
			pt.Name, pt.PreemptMode)
	}
	if pt.LimitsUnknown {
		note("could not read the limits of QOS %s, so partition %s's per-user limits were not checked",
			pt.QOS, pt.Name)
		return f
	}

	return append(f, queueLimitFindings(p, len(p.Shards), p.Throttle, "pack")...)
}

// queueLimitFindings checks an array of n tasks, run throttle at a time,
// against the partition's per-user limits.  what names the array: "pack"
// for the first pass, "patch" for a round.
func queueLimitFindings(p *Plan, n, throttle int, what string) []Finding {
	var f []Finding
	problem := func(format string, a ...any) {
		f = append(f, Finding{Problem: true, Msg: fmt.Sprintf(format, a...)})
	}
	note := func(format string, a ...any) {
		f = append(f, Finding{Msg: fmt.Sprintf(format, a...)})
	}
	pt := p.PartitionFacts
	if pt.Name == "" || pt.LimitsUnknown {
		return nil
	}
	switch {
	case pt.MaxSubmit > 0 && n > pt.MaxSubmit:
		problem("the %s array is %d tasks, over the %d jobs partition %s lets you have queued at once (QOS %s); sbatch will refuse it",
			what, n, pt.MaxSubmit, pt.Name, pt.QOS)
	case pt.MaxSubmit > 0 && p.VerifyThrottle > 0 && 2*n > pt.MaxSubmit:
		note("pack and verify together are %d tasks, over the %d jobs partition %s lets you have queued at once; "+
			"submit without -then-verify, and verify once the pack array has finished",
			2*n, pt.MaxSubmit, pt.Name)
	}
	if pt.MaxJobs > 0 && throttle > pt.MaxJobs {
		note("partition %s runs at most %d of your jobs at once, so no more than %d of the %d-task throttle will run",
			pt.Name, pt.MaxJobs, pt.MaxJobs, throttle)
	}
	if pt.MaxCPUs > 0 && throttle*p.CPUsPerTask > pt.MaxCPUs {
		note("%d tasks x %d CPUs is over the %d CPUs partition %s allows you at once; fewer will run",
			throttle, p.CPUsPerTask, pt.MaxCPUs, pt.Name)
	}
	if mem, ok := parseSlurmMem(p.MemPerTask); ok && pt.MaxMem > 0 && ByteSize(throttle)*mem > pt.MaxMem {
		note("%d tasks x %s memory is over the %s partition %s allows you at once; fewer will run",
			throttle, p.MemPerTask, pt.MaxMem, pt.Name)
	}
	return f
}

// ReviewLive reads the partition from Slurm again before reviewing, so the
// limits checked are today's.  If Slurm cannot be asked, the facts prep
// recorded are checked instead, and a note says so.
func ReviewLive(p *Plan, partSize int64) []Finding {
	var f []Finding
	f = append(f, s3upFindings(p, filepath.Join(p.dir, packJob))...)
	if err := recheckUnreadable(p); err != nil {
		f = append(f, Finding{Msg: fmt.Sprintf("could not re-check the files that could not be read: %v", err)})
	}
	f = append(f, refreshPartition(p)...)
	return append(f, Review(p, partSize)...)
}

// refreshPartition reads the plan's partition from Slurm again, keeping
// what prep recorded when Slurm cannot be asked, and says which it used.
func refreshPartition(p *Plan) []Finding {
	pt, err := readPartition(p.Partition)
	switch {
	case err == nil:
		p.PartitionFacts = pt
		return nil
	case p.PartitionFacts.Name != "":
		return []Finding{{Msg: fmt.Sprintf(
			"could not read partition %s from Slurm (%v); checked against what prep recorded", p.Partition, err)}}
	}
	return []Finding{{Msg: fmt.Sprintf(
		"could not read partition %s from Slurm (%v); its limits were not checked", p.Partition, err)}}
}

// ReviewRoundLive is ReviewLive for a patch round.
func ReviewRoundLive(p *Plan, r *Round) []Finding {
	f := s3upFindings(p, filepath.Join(r.dir, packJob))
	f = append(f, refreshPartition(p)...)
	if pt := p.PartitionFacts; pt.Preempts() {
		f = append(f, Finding{Msg: fmt.Sprintf("partition %s preempts jobs (PreemptMode=%s): a preempted "+
			"patch task is requeued, finds the patch prefixes it already wrote occupied, and fails for those shards",
			pt.Name, pt.PreemptMode)})
	}
	return append(f, reviewRound(p, r)...)
}

// describePartition is the one-line summary of what Slurm said.
func describePartition(pt Partition) string {
	s := pt.Name + ": max "
	if pt.MaxTime > 0 {
		s += pt.MaxTime.Slurm()
	} else {
		s += "UNLIMITED"
	}
	if pt.Preempts() {
		s += ", preempts (" + pt.PreemptMode + ")"
	}
	if pt.QOS == "" {
		return s
	}
	var lim []string
	if pt.MaxJobs > 0 {
		lim = append(lim, fmt.Sprintf("%d running", pt.MaxJobs))
	}
	if pt.MaxSubmit > 0 {
		lim = append(lim, fmt.Sprintf("%d queued", pt.MaxSubmit))
	}
	if pt.MaxCPUs > 0 {
		lim = append(lim, fmt.Sprintf("%d CPUs", pt.MaxCPUs))
	}
	if pt.MaxMem > 0 {
		lim = append(lim, pt.MaxMem.String())
	}
	switch {
	case pt.LimitsUnknown:
		s += ", QOS " + pt.QOS + " (limits not read)"
	case len(lim) > 0:
		s += ", QOS " + pt.QOS + " per user: " + strings.Join(lim, ", ")
	default:
		s += ", QOS " + pt.QOS
	}
	return s
}
