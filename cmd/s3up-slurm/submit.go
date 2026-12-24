package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

const submitUsage = `usage: s3up-slurm submit [options] <label> [-- sbatch options]

Reviews the session, checks that its prefix is still empty, submits
pack.job with sbatch and records the job ID in the session's jobs.jsonl.
It refuses a session that has already been submitted: every task of a
second pack array would fail on a shard prefix the first one wrote.

Once the session has been submitted, submit submits its newest patch
round instead, if "s3up-slurm patch" has written one that has not been
submitted, after reviewing the round and checking that its patch prefixes
are still empty.

-then-verify also submits verify.job, chained task by task with
--dependency=aftercorr, so each shard, or each group of a round, is checked
as soon as it has packed.

-retry resubmits pack.job for just the shards whose pack task failed, was
cancelled, or ended without saying how, with -resume switched on: each
keeps the volumes its earlier attempt finished and packs the rest into the
same shard prefix.  It refuses while anything of the session is queued.
With -then-verify, a verify of the same shards is chained to it.

Anything after -- is passed to every sbatch this runs, e.g. -- --account=X.

Options:
`

const verifyUsage = `usage: s3up-slurm verify [options] <label> [-- sbatch options]

Reviews the session, submits verify.job with sbatch and records the job
ID.  While the session's pack array is still queued, each verify task is
chained to its own pack task with --dependency=aftercorr; otherwise the
array is submitted to start straight away, which is how to check a run
again later.  -patch N does the same for patch round N, checking only
the shards whose patch packed: a round cancelled partway leaves the rest
empty, for a later round to send.  On Elm a run that has been released
to tape is staged volume by volume, so pass a longer limit for that:
-- --time=12:00:00.

Anything after -- is passed to sbatch.

Options:
`

// loadForSubmit resolves an explicitly named session and reviews it.  A
// label is required, unlike review's "the newest session" default: a
// review of the wrong session costs nothing, a submission of it costs
// queue time and, for pack, the prefix.
func loadForSubmit(root, label string, stdout io.Writer) (*Plan, error) {
	dir, err := resolveSession(root, label)
	if err != nil {
		return nil, err
	}
	p, err := LoadPlan(dir)
	if err != nil {
		return nil, err
	}

	findings := ReviewLive(p, int64(DefaultPartSize))
	// the last chance to hear that some files will be skipped
	if wf := walkFindings(p); len(wf) > 0 {
		Report(stdout, wf)
	}
	var problems []Finding
	for _, f := range findings {
		if f.Problem {
			problems = append(problems, f)
		}
	}
	if len(problems) > 0 {
		Report(stdout, problems)
		fmt.Fprintf(stdout, "\nnothing submitted; fix the above and run \"s3up-slurm review %s\"\n", p.Label)
		return nil, errFindings
	}
	return p, nil
}

func runSubmit(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("submit", stderr, submitUsage)
	root := fs.String("session-root", "", "where session directories live (default $SCRATCH/.s3up)")
	thenVerify := fs.Bool("then-verify", false, "also submit verify.job, each task chained to its pack task")
	retry := fs.Bool("retry", false, "resubmit the shards whose pack task did not succeed, keeping the volumes each finished")
	pos, extra, err := parseArgs(fs, args)
	if err != nil {
		return errUsage
	}
	if len(pos) != 1 {
		fs.Usage()
		return errUsage
	}
	label := pos[0]
	if *retry {
		return submitRetry(*root, label, *thenVerify, extra, stdout, stderr)
	}

	// A session already submitted may have a patch round waiting.
	if dir, err := resolveSession(*root, label); err == nil {
		if subs, err := LoadSubmissions(dir); err == nil {
			if prev := Last(subs, kindPack); prev != nil {
				r, rsubs, err := newestRound(dir, stderr)
				if err != nil {
					return err
				}
				if r == nil || Last(rsubs, kindPack) != nil {
					return fmt.Errorf(
						"%s was already submitted as job %s at %s; a second pack array would fail "+
							"on every shard prefix the first one wrote; \"s3up-slurm submit -retry %s\" "+
							"resubmits the shards that failed, and \"s3up-slurm patch %s\" writes a round "+
							"that fills in what its shards skipped",
						filepath.Base(dir), prev.JobID, prev.Submitted.Format(time.RFC3339),
						filepath.Base(dir), filepath.Base(dir))
				}
				p, err := LoadPlan(dir)
				if err != nil {
					return err
				}
				return submitRound(ctx, p, r, *thenVerify, extra, stdout, stderr)
			}
		}
	}

	p, err := loadForSubmit(*root, label, stdout)
	if err != nil {
		return err
	}
	subs, err := LoadSubmissions(p.Dir())
	if err != nil {
		return err
	}
	if prev := Last(subs, kindPack); prev != nil {
		return fmt.Errorf("%s was already submitted as job %s", p.Label, prev.JobID)
	}
	if *thenVerify && p.VerifyThrottle == 0 {
		return fmt.Errorf("%s predates verify.job, so -then-verify has nothing to submit; "+
			"prep a new session to get one", p.Label)
	}
	// Both arrays are queued at once, and every task counts against the
	// partition's submit limit; without this check the pack array goes
	// in and the verify array is refused, leaving a half-submitted run.
	if pt := p.PartitionFacts; *thenVerify && pt.MaxSubmit > 0 && 2*len(p.Shards) > pt.MaxSubmit {
		return fmt.Errorf("-then-verify would queue %d pack and %d verify tasks, over the %d jobs "+
			"partition %s lets you have queued at once; run \"s3up-slurm submit %s\" alone, "+
			"and \"s3up-slurm verify %s\" once the pack array has finished",
			len(p.Shards), len(p.Shards), pt.MaxSubmit, pt.Name, p.Label, p.Label)
	}

	q, err := myQueue()
	if err != nil {
		return err
	}
	if id := q.Named(packJobName(p)); id != "" {
		return fmt.Errorf(
			"job %s (%s) is already queued, probably from submit.sh, which leaves no record; "+
				"cancel it or let it run, but do not submit the run twice",
			id, packJobName(p))
	}

	// prep checked the prefix, but that may have been days ago, and an
	// occupied prefix fails every task only after its queue wait.
	if err := Preflight(ctx, p, stderr); err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Join(p.Dir(), logsDir), 0o755); err != nil {
		return err
	}

	sargs := append(append([]string{"--parsable"}, extra...), packJob)
	id, cluster, err := sbatch(p.Dir(), sargs, stderr)
	if err != nil {
		return err
	}
	if err := appendSubmission(p.Dir(), Submission{
		Kind: kindPack, JobID: id, Cluster: cluster,
		Submitted: time.Now().UTC(), Sbatch: sargs,
	}); err != nil {
		return fmt.Errorf("submitted pack array %s but could not record it: %w", id, err)
	}
	fmt.Fprintf(stdout, "Pack array:    %s (%d shards, --array=1-%d%%%d)\n",
		id, len(p.Shards), len(p.Shards), p.Throttle)

	if *thenVerify {
		vid, err := submitVerify(p, id, extra, stderr)
		if err != nil {
			return fmt.Errorf("pack array %s is submitted, but the verify array is not: %w\n"+
				"run \"s3up-slurm verify %s\" to submit it", id, err, p.Label)
		}
		fmt.Fprintf(stdout, "Verify array:  %s (task N starts when pack task N succeeds)\n", vid)
	}

	fmt.Fprintf(stdout, "Logs:          %s\n", filepath.Join(p.Dir(), logsDir))
	if !*thenVerify {
		fmt.Fprintf(stdout, "\nVerify it with:  s3up-slurm verify %s\n", p.Label)
	}
	return nil
}

func runVerify(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("verify", stderr, verifyUsage)
	root := fs.String("session-root", "", "where session directories live (default $SCRATCH/.s3up)")
	patchN := fs.Int("patch", 0, "verify patch round `N` rather than the first pass")
	pos, extra, err := parseArgs(fs, args)
	if err != nil {
		return errUsage
	}
	if len(pos) != 1 || *patchN < 0 {
		fs.Usage()
		return errUsage
	}
	label := pos[0]
	if *patchN > 0 {
		return verifyRound(*root, label, *patchN, extra, stdout, stderr)
	}

	p, err := loadForSubmit(*root, label, stdout)
	if err != nil {
		return err
	}
	if p.VerifyThrottle == 0 {
		return fmt.Errorf("%s predates verify.job; prep a new session to get one", p.Label)
	}
	subs, err := LoadSubmissions(p.Dir())
	if err != nil {
		return err
	}

	q, err := myQueue()
	if err != nil {
		return err
	}

	// Two verify arrays over the same run double the reads for no gain.
	if prev := Last(subs, kindVerify); prev != nil && q.Has(prev.JobID) {
		return fmt.Errorf("verify array %s for %s is still queued", prev.JobID, p.Label)
	}
	if id := q.Named(verifyJobName(p)); id != "" {
		return fmt.Errorf("job %s (%s) is already queued, probably from verify.sh",
			id, verifyJobName(p))
	}

	// Chain onto the pack array while any of it is still queued: a
	// verify task that starts before its shard has packed finds no
	// manifest and fails.  Once the pack array has left the queue an
	// aftercorr on it is refused outright, as Slurm has forgotten the
	// ID, so the verify array starts straight away instead.
	// A retry array runs only the shards it lists, so a verify chained
	// to it runs the same ones: a verify task with no pack task of its
	// own number to wait for would have nothing to chain to.
	var after string
	var shards []int
	if prev := Last(subs, kindPack); prev != nil && q.Has(prev.JobID) {
		after, shards = prev.JobID, prev.Shards
	} else if id := q.Named(packJobName(p)); id != "" {
		after = id
	}

	vid, err := submitVerifyIn(p.Dir(), after, shards, p.VerifyThrottle, extra, stderr)
	if err != nil {
		return err
	}
	if after != "" {
		fmt.Fprintf(stdout, "Verify array:  %s (task N starts when pack task N of %s succeeds)\n", vid, after)
	} else {
		fmt.Fprintf(stdout, "Verify array:  %s\n", vid)
	}
	fmt.Fprintf(stdout, "Logs:          %s\n", filepath.Join(p.Dir(), logsDir))
	return nil
}

// submitVerify submits verify.job, chained to pack job after if it is
// set, and records it.
//
// Task N of both arrays is shard N, so aftercorr holds each check for its
// own shard only, and a shard that fails to pack holds back nothing else.
// --kill-on-invalid-dep cancels that one check instead of leaving it
// queued for good as DependencyNeverSatisfied.
func submitVerify(p *Plan, after string, extra []string, stderr io.Writer) (string, error) {
	return submitVerifyIn(p.Dir(), after, nil, 0, extra, stderr)
}

// submitVerifyIn submits the verify.job in dir, a session or a round,
// for the listed shards only when shards is not empty, throttle at a
// time.
func submitVerifyIn(dir, after string, shards []int, throttle int, extra []string, stderr io.Writer) (string, error) {
	return submitVerifyRec(dir, after, shards, throttle, nil, extra, stderr)
}

// submitVerifyRec is submitVerifyIn for a patch round's verify of some
// shards only, which checks names; S3UP_RECHECK tells the job to read the
// lists of those shards rather than its groups' own.
func submitVerifyRec(dir, after string, shards []int, throttle int, checks []int, extra []string, stderr io.Writer) (string, error) {
	if err := os.MkdirAll(filepath.Join(dir, logsDir), 0o755); err != nil {
		return "", err
	}
	sargs := []string{"--parsable"}
	if len(shards) > 0 {
		sargs = append(sargs, arraySpec(shards, throttle))
	}
	if len(checks) > 0 {
		sargs = append(sargs, "--export=ALL,S3UP_RECHECK=1")
	}
	if after != "" {
		sargs = append(sargs, "--dependency=aftercorr:"+after, "--kill-on-invalid-dep=yes")
	}
	sargs = append(append(sargs, extra...), verifyJob)

	id, cluster, err := sbatch(dir, sargs, stderr)
	if err != nil {
		return "", err
	}
	if err := appendSubmission(dir, Submission{
		Kind: kindVerify, JobID: id, Cluster: cluster,
		Submitted: time.Now().UTC(), After: after, Sbatch: sargs, Shards: shards, Checks: checks,
	}); err != nil {
		return "", fmt.Errorf("submitted verify array %s but could not record it: %w", id, err)
	}
	return id, nil
}

// arraySpec is the --array option for some shards, throttle at a time.
func arraySpec(shards []int, throttle int) string {
	return fmt.Sprintf("--array=%s%%%d", joinInts(shards, ","), max(1, min(throttle, len(shards))))
}

// submitRetry resubmits the session's pack array for the shards whose
// pack task did not succeed, with S3UP_RESUME set so that each keeps the
// volumes its earlier attempt finished.
func submitRetry(root, label string, thenVerify bool, extra []string, stdout, stderr io.Writer) error {
	p, err := loadForSubmit(root, label, stdout)
	if err != nil {
		return err
	}
	subs, err := LoadSubmissions(p.Dir())
	if err != nil {
		return err
	}
	if Last(subs, kindPack) == nil && len(logJobIDs(p.Dir(), kindPack)) == 0 {
		return fmt.Errorf("%s has not been submitted, so there is nothing to retry; "+
			"\"s3up-slurm submit %s\" submits it", p.Label, p.Label)
	}
	job, err := os.ReadFile(filepath.Join(p.Dir(), packJob))
	if err != nil {
		return err
	}
	if !resumeHookRe.Match(job) {
		return fmt.Errorf("%s's pack.job cannot resume a shard, as it was written by an s3up-slurm "+
			"from before -retry; clear the failed shards' prefixes and resubmit them by hand, "+
			"or prep a new session", p.Label)
	}
	if !journalRe.Match(job) {
		return fmt.Errorf("%s's pack.job does not pass -journal, so -resume would not know what the "+
			"failed shards' volumes hold; put -journal \"shards/shard-$shard.journal\" back, or clear "+
			"the failed shards' prefixes and resubmit them by hand", p.Label)
	}
	if thenVerify && p.VerifyThrottle == 0 {
		return fmt.Errorf("%s predates verify.job, so -then-verify has nothing to submit", p.Label)
	}

	// A shard still in the queue is not failed, and a second writer to
	// a shard prefix is what -resume must never meet.
	tasks, err := myTasks()
	if err != nil {
		return fmt.Errorf("%v; cannot tell whether the session is still running", err)
	}
	j := judgeSessions([]listedSession{{dir: p.Dir(), plan: p, subs: subs}}, tasks, stderr)[0]
	if j.active {
		return fmt.Errorf("%s still has jobs queued or running; retry it once they have finished", p.Label)
	}
	var failed []int
	for i, sh := range j.shards {
		switch classify(sh.Pack, kindPack) {
		case outcomeFailed, outcomeCancelled, outcomeUnknown:
			failed = append(failed, p.Shards[i].Number)
		}
	}
	if len(failed) == 0 {
		fmt.Fprintf(stdout, "every shard of %s has packed; nothing to retry\n", p.Label)
		// A shard that skipped inputs packed, so it is not retried,
		// but what it left out may be what the retry was meant for.
		var skipped []int
		for i, sh := range j.shards {
			if sh.Pack.Skipped > 0 {
				skipped = append(skipped, p.Shards[i].Number)
			}
		}
		if len(skipped) > 0 {
			fmt.Fprintf(stdout, "%s skipped inputs; \"s3up-slurm patch %s\" sends the ones that can be read now\n",
				shardList(skipped), p.Label)
		}
		return nil
	}
	if pt := p.PartitionFacts; thenVerify && pt.MaxSubmit > 0 && 2*len(failed) > pt.MaxSubmit {
		return fmt.Errorf("-then-verify would queue %d pack and %d verify tasks, over the %d jobs "+
			"partition %s lets you have queued at once; run \"s3up-slurm submit -retry %s\" alone, "+
			"and \"s3up-slurm verify %s\" once it has finished",
			len(failed), len(failed), pt.MaxSubmit, pt.Name, p.Label, p.Label)
	}
	q, err := myQueue()
	if err != nil {
		return err
	}
	for _, name := range []string{packJobName(p), verifyJobName(p)} {
		if id := q.Named(name); id != "" {
			return fmt.Errorf("job %s (%s) is queued, probably submitted by hand; "+
				"retry once it has finished", id, name)
		}
	}

	if err := os.MkdirAll(filepath.Join(p.Dir(), logsDir), 0o755); err != nil {
		return err
	}
	sargs := append([]string{"--parsable", arraySpec(failed, p.Throttle), "--export=ALL,S3UP_RESUME=1"},
		extra...)
	sargs = append(sargs, packJob)
	id, cluster, err := sbatch(p.Dir(), sargs, stderr)
	if err != nil {
		return err
	}
	if err := appendSubmission(p.Dir(), Submission{
		Kind: kindPack, JobID: id, Cluster: cluster,
		Submitted: time.Now().UTC(), Sbatch: sargs, Shards: failed, Resume: true,
	}); err != nil {
		return fmt.Errorf("submitted retry array %s but could not record it: %w", id, err)
	}
	fmt.Fprintf(stdout, "Retry array:   %s (shards %s, each resuming from the volumes it finished)\n",
		id, joinInts(failed, ", "))

	if thenVerify {
		vid, err := submitVerifyIn(p.Dir(), id, failed, p.VerifyThrottle, extra, stderr)
		if err != nil {
			return fmt.Errorf("retry array %s is submitted, but the verify array is not: %w\n"+
				"run \"s3up-slurm verify %s\" to submit it", id, err, p.Label)
		}
		fmt.Fprintf(stdout, "Verify array:  %s (task N starts when retry task N succeeds)\n", vid)
	}
	fmt.Fprintf(stdout, "Logs:          %s\n", filepath.Join(p.Dir(), logsDir))
	if !thenVerify {
		fmt.Fprintf(stdout, "\nVerify it with:  s3up-slurm verify %s\n", p.Label)
	}
	return nil
}
