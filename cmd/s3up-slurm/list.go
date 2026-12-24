package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
)

const listUsage = `usage: s3up-slurm list [options]

Lists the sessions under the session root, oldest label first, with the
stage each one has reached:

  prepped               nothing submitted yet
  pack queued           the pack array is waiting to start
  packing               some shards are packing or waiting; "3 of 12 done"
  pack failed           every pack task has ended and some did not succeed
  pack cancelled        every pack task has ended, and some were cancelled
  packed, not verified  every shard packed; no verify array has been found
  verify queued         the verify array is waiting to start
  verifying             some shards are being checked or waiting
  verify failed         every verify task has ended and some did not succeed
  verify cancelled      every verify task has ended, and some were cancelled
  verified              every shard packed and verified

"packed, not verified" and "verified" end in ", 3 skipped" when the pack
tasks left inputs out, such as files that could not be read or that had
changed since prep.  Each shard's manifest records which and why, and
"s3up-slurm patch" can send them once they are fixed.

A session with patch rounds follows its stage with the newest round's:

  ...; patch 1 prepped           written by patch, not yet submitted
  ...; patch 1 queued            the round's patch array is waiting to start
  ...; patching 1 (2 of 5 done)  some groups are packing or waiting
  ...; patch 1 failed            every task has ended and some did not succeed
  ...; verifying patch 1         some groups are being checked or waiting
  ...; patch 1 shard 001 not verified
                                 the newest round has verified, but a patch
                                 an earlier round packed has not, as when
                                 a cancel took that round's verify with it;
                                 "s3up-slurm verify -patch 1" checks it
  verified (patched)             the newest round has verified, and every
                                 patch that packed; ", 1 skipped" while
                                 some skipped files are still missing

A stage ending in "unknown" means neither Slurm nor the task logs say how
some tasks ended.  "s3up-slurm status <label>" shows each shard.

Options:
`

// An outcome is where one task stands, reduced to what a stage needs.
type outcome int

const (
	outcomeUnknown outcome = iota
	outcomeQueued
	outcomeRunning
	outcomeDone
	outcomeFailed
	outcomeCancelled
)

// classify reduces a task's state to an outcome: Slurm's state where it
// has one, otherwise the log's verdict.
func classify(s taskState, kind string) outcome {
	state, _, _ := strings.Cut(s.State, " ") // "CANCELLED by 123"
	switch state {
	case "":
		switch {
		case s.Log == "":
			return outcomeUnknown
		case kind == kindPack && s.Log == "packed", kind == kindVerify && s.Log == "verified":
			return outcomeDone
		case kind == kindPack && s.Log == "packed, skipped inputs" && s.Skipped > 0:
			// The run is whole but for the inputs its manifest records
			// as skipped.  The closing line has carried the count since
			// the s3up that added -skipped-ok, which the jobs pass; a
			// line without one came from an s3up that exited 1.
			return outcomeDone
		}
		return outcomeFailed
	case "PENDING", "REQUEUED", "REQUEUE_HOLD", "REQUEUE_FED":
		return outcomeQueued
	case "RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED", "STAGE_OUT", "SIGNALING", "RESIZING":
		return outcomeRunning
	case "COMPLETED":
		return outcomeDone
	case "CANCELLED":
		// By hand, or by Slurm for a verify whose pack task failed;
		// either way not a failure of the task itself.
		return outcomeCancelled
	}
	// FAILED, TIMEOUT, OUT_OF_MEMORY, NODE_FAIL, PREEMPTED,
	// BOOT_FAIL, DEADLINE: the task ended without succeeding.
	return outcomeFailed
}

// stageNames are the words one array's stage is told in.
type stageNames struct {
	queued, active, failed, cancelled, unknown string
	unit                                       string // what a task is: "shards", "groups"
}

func firstPassStage(kind string) stageNames {
	return stageNames{
		queued:    kind + " queued",
		active:    map[string]string{kindPack: "packing", kindVerify: "verifying"}[kind],
		failed:    kind + " failed",
		cancelled: kind + " cancelled",
		unknown:   kind + " unknown",
		unit:      "shards",
	}
}

// arrayStage describes one first-pass array's progress, or "" once every
// task has succeeded.
func arrayStage(kind string, states []taskState) string {
	return arrayStageNamed(kind, states, firstPassStage(kind))
}

// arrayStageNamed describes one array's progress in the words given.
func arrayStageNamed(kind string, states []taskState, w stageNames) string {
	var c [outcomeCancelled + 1]int
	for _, s := range states {
		c[classify(s, kind)]++
	}
	n := len(states)
	switch {
	case c[outcomeQueued] == n:
		return w.queued
	case c[outcomeQueued]+c[outcomeRunning] > 0:
		s := fmt.Sprintf("%s (%d of %d done", w.active, c[outcomeDone], n)
		if c[outcomeFailed] > 0 {
			s += fmt.Sprintf(", %d failed", c[outcomeFailed])
		}
		if c[outcomeCancelled] > 0 {
			s += fmt.Sprintf(", %d cancelled", c[outcomeCancelled])
		}
		return s + ")"
	case c[outcomeFailed] > 0:
		s := fmt.Sprintf("%s (%d of %d %s", w.failed, c[outcomeFailed], n, w.unit)
		if c[outcomeCancelled] > 0 {
			s += fmt.Sprintf(", %d cancelled", c[outcomeCancelled])
		}
		return s + ")"
	case c[outcomeCancelled] > 0:
		return fmt.Sprintf("%s (%d of %d %s)", w.cancelled, c[outcomeCancelled], n, w.unit)
	case c[outcomeUnknown] > 0:
		return fmt.Sprintf("%s (%d of %d %s)", w.unknown, c[outcomeUnknown], n, w.unit)
	}
	return ""
}

// sessionStage is the one-word-or-so answer to "where is this run".
func sessionStage(pack, verify arrayView, shards []shardState) string {
	if pack.ID == "" {
		return "prepped"
	}
	var ps, vs []taskState
	var skipped int
	for _, sh := range shards {
		ps = append(ps, sh.Pack)
		vs = append(vs, sh.Verify)
		skipped += sh.Pack.Skipped
	}
	if s := arrayStage(kindPack, ps); s != "" {
		return s
	}
	// every shard packed: the archive is whole but for what was skipped
	holes := ""
	if skipped > 0 {
		holes = fmt.Sprintf(", %d skipped", skipped)
	}
	if verify.ID == "" {
		return "packed, not verified" + holes
	}
	if s := arrayStage(kindVerify, vs); s != "" {
		return s
	}
	return "verified" + holes
}

// isVerified reports whether a stage is verified, with or without inputs
// left out, and with or without patches.  A stage that goes on to a round
// with work still to do, "verified, 3 skipped; patch 1 queued", is not.
func isVerified(stage string) bool {
	if strings.Contains(stage, ";") {
		return false
	}
	return stage == "verified" || strings.HasPrefix(stage, "verified, ") ||
		strings.HasPrefix(stage, "verified (patched)")
}

// A listedSession is a session directory and what it records.
type listedSession struct {
	dir  string
	plan *Plan
	subs []Submission
}

// loadSessions reads every session under base, sorted by label: ReadDir
// sorts by name, and labels end in the time of the prep, so each label's
// sessions come out oldest first.  submitted reports whether any of them
// has a job record or a log, which is when Slurm is worth asking.
func loadSessions(base string, stderr io.Writer) (sessions []listedSession, submitted bool, err error) {
	ents, err := os.ReadDir(base)
	if err != nil {
		return nil, false, err
	}
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(base, e.Name())
		p, err := LoadPlan(dir)
		if err != nil {
			continue
		}
		subs, err := LoadSubmissions(dir)
		if err != nil {
			fmt.Fprintf(stderr, "warning: %v\n", err)
		}
		if len(subs) > 0 || len(logJobIDs(dir, kindPack)) > 0 {
			submitted = true
		}
		sessions = append(sessions, listedSession{dir, p, subs})
	}
	return sessions, submitted, nil
}

// A judgedSession is a session with its stage worked out.
type judgedSession struct {
	listedSession
	pack, verify arrayView
	shards       []shardState
	rounds       []roundView
	stage        string
	// active is set while any task of the session is queued or
	// running, including one of an earlier array.  An array submitted
	// by hand is among the session's arrays once squeue lists it under
	// the session's job name (see pickArray).
	active bool
}

// judgeSessions works out each session's stage with one sacct for all of
// them.  tasks is what squeue reported, which may be nothing.
func judgeSessions(sessions []listedSession, tasks []queuedTask, stderr io.Writer) []judgedSession {
	var out []judgedSession
	var ids []string
	for _, s := range sessions {
		pack, verify := sessionArrays(s.dir, s.plan, s.subs, tasks)
		rounds := sessionRounds(s.dir, s.plan, tasks, stderr)
		out = append(out, judgedSession{listedSession: s, pack: pack, verify: verify, rounds: rounds})
		ids = append(ids, arrayIDs(pack, verify)...)
		ids = append(ids, roundIDs(rounds)...)
	}
	acct, err := accounting(ids)
	if err != nil {
		fmt.Fprintf(stderr, "warning: %v; finished tasks are judged from their logs\n", err)
	}
	for i := range out {
		j := &out[i]
		j.shards = shardStates(j.dir, j.plan, j.pack, j.verify, tasks, acct)
		var skipped int
		for _, sh := range j.shards {
			skipped += sh.Pack.Skipped
		}
		for k := range j.rounds {
			j.rounds[k].fillGroups(j.plan, tasks, acct)
		}
		j.stage = withRounds(sessionStage(j.pack, j.verify, j.shards), skipped, j.rounds)
		j.active = sessionActive(j, j.shards, tasks)
	}
	return out
}

// sessionActive reports whether anything of the session is still in the
// queue.
func sessionActive(j *judgedSession, shards []shardState, tasks []queuedTask) bool {
	for _, sh := range shards {
		for _, o := range []outcome{classify(sh.Pack, kindPack), classify(sh.Verify, kindVerify)} {
			if o == outcomeQueued || o == outcomeRunning {
				return true
			}
		}
	}
	ids := map[string]bool{}
	for _, v := range []arrayView{j.pack, j.verify} {
		for _, id := range append([]string{v.ID}, v.Earlier...) {
			if id != "" {
				ids[id] = true
			}
		}
	}
	for _, t := range tasks {
		if ids[t.Job] {
			return true
		}
	}
	for _, rv := range j.rounds {
		if roundActive(rv, tasks) {
			return true
		}
	}
	return false
}

func runList(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("list", stderr, listUsage)
	root := fs.String("session-root", "", "where session directories live (default $SCRATCH/.s3up)")
	pos, tail, err := parseArgs(fs, args)
	if err != nil {
		return errUsage
	}
	if len(pos) > 0 || tail != nil {
		fs.Usage()
		return errUsage
	}

	base := sessionRoot(*root)
	sessions, submitted, err := loadSessions(base, stderr)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if len(sessions) == 0 {
		fmt.Fprintf(stdout, "no sessions under %s\n", base)
		return nil
	}

	// One squeue and one sacct for the whole listing, and neither when
	// nothing has been submitted, so listing stays cheap.
	var tasks []queuedTask
	if submitted {
		if tasks, err = myTasks(); err != nil {
			fmt.Fprintf(stderr, "warning: %v; queued tasks may show as unknown\n", err)
		}
	}

	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "Label\tStage\tShards\tSize\tRun prefix")
	for _, j := range judgeSessions(sessions, tasks, stderr) {
		p := j.plan
		fmt.Fprintf(tw, "%s\t%s\t%d\t%s\ts3://%s/%s\n",
			p.Label, j.stage, len(p.Shards), ByteSize(p.Bytes), p.Bucket, p.Prefix)
	}
	return tw.Flush()
}
