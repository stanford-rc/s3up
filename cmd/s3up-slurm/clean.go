package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const cleanUsage = `usage: s3up-slurm clean [options] [label ...]

Removes the directories of sessions that have nothing worth keeping: those
never submitted, and with -force those that failed or were abandoned.
Only the local directory is removed; the run's objects, and any manifests
that describe them, stay where they are in the bucket.

A verified session is kept: "s3up-slurm close" stores its record beside
the run and then removes the directory.  -force removes it here with no
record kept.

Name the sessions to remove, or select them with -older-than.  A session is
removed only if nothing of it, including a patch round, is still queued or
running, and only if it was never submitted; -force removes one at any
other stage.  A failed shard cannot be retried once its journal is gone.
Nothing is removed while squeue cannot be asked.

Examples:
  s3up-slurm clean imaging-2024.20261219-152624Z
  s3up-slurm clean -older-than 30d
  s3up-slurm clean -n -force -older-than 2w

Options:
`

// errCleanKept asks main for exit status 1 after clean or close has said which
// sessions it kept and why.
var errCleanKept = errors.New("some sessions were kept")

// parseAge reads a -older-than value: a Go duration, or a whole number of
// days or weeks, "30d" or "2w", which is how anyone would say it.
func parseAge(s string) (time.Duration, error) {
	if n, ok := strings.CutSuffix(s, "d"); ok {
		if d, err := strconv.Atoi(n); err == nil && d >= 0 {
			return time.Duration(d) * 24 * time.Hour, nil
		}
	}
	if n, ok := strings.CutSuffix(s, "w"); ok {
		if w, err := strconv.Atoi(n); err == nil && w >= 0 {
			return time.Duration(w) * 7 * 24 * time.Hour, nil
		}
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("-older-than %q: want a duration such as 30d, 2w or 12h", s)
	}
	return d, nil
}

// removable says why a session may not be removed, or "" if it may.
func removable(j judgedSession, force bool) string {
	if j.active {
		return "jobs are still queued or running; scancel them first"
	}
	if force || j.stage == "prepped" {
		return ""
	}
	if isVerified(j.stage) {
		return j.stage + "; close it, or -force to remove it with no record kept"
	}
	return j.stage + "; -force to remove it anyway"
}

func runClean(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("clean", stderr, cleanUsage)
	root := fs.String("session-root", "", "where session directories live (default $SCRATCH/.s3up)")
	olderThan := fs.String("older-than", "", "select only sessions prepped longer ago than this, e.g. 30d")
	force := fs.Bool("force", false, "also remove sessions that have been submitted")
	dryRun := fs.Bool("n", false, "say what would be removed, and remove nothing")
	labels, tail, err := parseArgs(fs, args)
	if err != nil {
		return errUsage
	}
	if tail != nil {
		fs.Usage()
		return errUsage
	}
	if len(labels) == 0 && *olderThan == "" {
		fmt.Fprintln(stderr, "s3up-slurm clean: name the sessions to remove, or select them with -older-than")
		fs.Usage()
		return errUsage
	}
	picked, kept, err := pickSessions(sessionPick{
		verb: "clean", done: "removed", root: sessionRoot(*root), labels: labels, olderThan: *olderThan,
	}, stdout, stderr)
	if err != nil {
		return err
	}
	for _, j := range picked {
		label := j.plan.Label
		if why := removable(j, *force); why != "" {
			fmt.Fprintf(stdout, "kept     %s: %s\n", label, why)
			kept++
			continue
		}
		if *dryRun {
			fmt.Fprintf(stdout, "would remove %s (%s)\n", label, j.stage)
			continue
		}
		if err := removeSession(sessionRoot(*root), j); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "removed  %s (%s)\n", label, j.stage)
	}

	if kept > 0 && len(labels) > 0 {
		return errCleanKept
	}
	return nil
}

// removeSession removes a session's directory.  The directory came from
// listing base, and holds a plan; check both once more before removing a
// tree.
func removeSession(base string, j judgedSession) error {
	if filepath.Dir(j.dir) != filepath.Clean(base) || filepath.Base(j.dir) != j.plan.Label {
		return fmt.Errorf("refusing to remove %s: not a session directory directly under %s", j.dir, base)
	}
	return os.RemoveAll(j.dir)
}

// A sessionPick is what the user asked clean or close to act on.
type sessionPick struct {
	verb, done string // "clean", "removed"
	root       string
	labels     []string
	olderThan  string // as given; "" for any age
	verified   bool   // only verified sessions
}

// pickSessions returns the sessions sp selects, judged.  It says on stdout
// why a session named by label was not selected, and counts those in kept.
func pickSessions(sp sessionPick, stdout, stderr io.Writer) (picked []judgedSession, kept int, err error) {
	var age time.Duration
	if sp.olderThan != "" {
		if age, err = parseAge(sp.olderThan); err != nil {
			return nil, 0, err
		}
	}
	sessions, _, err := loadSessions(sp.root, stderr)
	if err != nil && !os.IsNotExist(err) {
		return nil, 0, err
	}

	// Named sessions must all exist before anything is done to one: a
	// typo in the third label should not leave the first two gone.
	byLabel := map[string]listedSession{}
	for _, s := range sessions {
		byLabel[s.plan.Label] = s
	}
	named := len(sp.labels) > 0
	if named {
		sessions = nil
		seen := map[string]bool{}
		for _, l := range sp.labels {
			if strings.ContainsRune(l, os.PathSeparator) {
				return nil, 0, fmt.Errorf("%q: %s takes session labels, not paths", l, sp.verb)
			}
			s, ok := byLabel[l]
			if !ok {
				return nil, 0, fmt.Errorf("no session %q under %s; nothing %s", l, sp.root, sp.done)
			}
			if !seen[l] {
				seen[l] = true
				sessions = append(sessions, s)
			}
		}
	}
	if len(sessions) == 0 {
		fmt.Fprintf(stdout, "no sessions under %s\n", sp.root)
		return nil, 0, nil
	}

	// Unlike list, this asks squeue even when no session has a record
	// or a log, because an array submitted with submit.sh shows up only
	// there until its first task writes a log.  And nothing is removed
	// that cannot be checked.
	tasks, err := myTasks()
	if err != nil {
		return nil, 0, fmt.Errorf("%v; cannot tell whether any session is still queued, so nothing was %s", err, sp.done)
	}

	now := time.Now()
	for _, j := range judgeSessions(sessions, tasks, stderr) {
		// a filter that a whole-root sweep did not match is not worth
		// a line; one a named session failed is
		var why string
		switch {
		case sp.olderThan != "" && now.Sub(j.plan.Created) < age:
			why = fmt.Sprintf("prepped %s ago, within -older-than %s",
				now.Sub(j.plan.Created).Round(time.Minute), sp.olderThan)
		case sp.verified && !isVerified(j.stage):
			why = j.stage + ", not verified"
		}
		if why != "" {
			if named {
				fmt.Fprintf(stdout, "kept     %s: %s\n", j.plan.Label, why)
				kept++
			}
			continue
		}
		picked = append(picked, j)
	}
	return picked, kept, nil
}
