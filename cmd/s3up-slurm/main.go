// s3up-slurm generates and manages the Slurm jobs that pack a directory
// tree into an S3 bucket with s3up.
//
// It exists because the hand-written version of this workflow is three
// shell scripts that have to agree about an array range, a time limit, a
// profile name and a bucket, and a December 2026 pilot run got each of
// those four wrong in a way that cost either a stalled queue or a silent
// gap in the archive.  Every one of them is derived here and re-checked by
// "review".
//
// The generated files are plain shell.  They are what actually runs, what
// a support ticket will quote, and what someone can edit without a Go
// toolchain; review reads them back from disk so an edit is seen.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/stanford-rc/s3up/internal/version"
)

// errUsage asks main for exit status 2 without printing anything more: the
// flag set has already said what was wrong.
var errUsage = errors.New("usage")

const usage = `usage: s3up-slurm <command> [options]

Commands:
  prep <source_path> <bucket>[/prefix/]
        plan a run: walk the directory, divide it into shards and write the
        job files
  prep -files <list> <bucket>[/prefix/]
        plan a run of the files a list names
  review [label]
        check the job files again before submitting
  submit <label> [-- sbatch options]
        review, then submit the pack array and record its job ID; -retry
        submits again the shards that failed, resuming each
  verify <label> [-- sbatch options]
        submit the verify array, chained to the pack array if that is queued
  patch <label>
        write a round that packs what the shards skipped
  status [label]
        show the pack and verify task of each shard, and of each round
  list
        list the sessions and the stage each has reached
  close [label ...]
        store a verified session's record beside its run in the bucket, then
        remove its local directory
  clean [label ...]
        remove the directories of sessions never submitted, or abandoned
  version
        print the version and exit

Run "s3up-slurm <command> -h" for a command's options.

A run is a session directory under $SCRATCH/.s3up holding the path lists,
the generated job files, plan.json, and jobs.jsonl once anything has been
submitted.  prep submits nothing; submit and verify do, and record the job
IDs.  submit.sh and verify.sh in the session directory submit the same jobs
by hand, but leave no record.

A first pass that skipped inputs, such as files that could not be read,
can be patched: fix the files, then "patch <label>" writes a round in
patch-N/ of the session directory, "review <label>" checks it, and
"submit -then-verify <label>" submits it.  s3up's extract finds a patched
file through its shard's own prefix.
`

const prepUsage = `usage: s3up-slurm prep [options] <source_path> <bucket>[/prefix/]
       s3up-slurm prep [options] -files <list> <bucket>[/prefix/]

Walks source_path, or reads a list of paths, splits what it finds into
shards of roughly equal size, and writes a session directory holding the
path lists and two job arrays, ready to submit:

  pack.job     packs and uploads each shard
  verify.job   reads each shard back once it is packed, and checks every
               file against the shard's manifest

It submits nothing.

Each shard is written under <prefix>/shard-NNN/ as volumes and a manifest.
Every run needs a prefix of its own: prep refuses one that already holds
objects.

A walk keeps regular files, directories and symbolic links.  Links are
packed as links and never followed.  Devices, sockets and FIFOs are left
out, and written to excluded.nul in the session directory.

A list, given with -files, is taken as it stands:

  - relative paths are made absolute, and links are kept as links
  - a directory is packed without what it holds
  - a path that is missing, or is a device, socket or FIFO, stays in the
    plan, and pack records it as skipped
  - a path listed twice is kept once

prep checks that you can read every file.  One you cannot read is written to
unreadable.nul and stays in the plan, so fixing its permissions before the
job runs is enough.  review and submit check those files again.

prep also reads the partition's time limit, preemption and per-user limits
from Slurm, and says when the session would run into one.

Options:
`

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}

	var err error
	switch args[0] {
	case "prep":
		err = runPrep(ctx, args[1:], stdout, stderr)
	case "review":
		err = runReview(args[1:], stdout, stderr)
	case "submit":
		err = runSubmit(ctx, args[1:], stdout, stderr)
	case "verify":
		err = runVerify(args[1:], stdout, stderr)
	case "patch":
		err = runPatch(ctx, args[1:], stdout, stderr)
	case "status":
		err = runStatus(args[1:], stdout, stderr)
	case "list":
		err = runList(args[1:], stdout, stderr)
	case "close":
		err = runClose(ctx, args[1:], stdout, stderr)
	case "clean":
		err = runClean(args[1:], stdout, stderr)
	case "-h", "--help", "help":
		fmt.Fprint(stdout, usage)
		return 0
	case "version", "-version", "--version":
		fmt.Fprint(stdout, version.Report("s3up-slurm"))
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n", args[0])
		fmt.Fprint(stderr, usage)
		return 2
	}

	switch {
	case err == nil:
		return 0
	case errors.Is(err, errUsage):
		return 2
	case errors.Is(err, errFindings), errors.Is(err, errCleanKept):
		return 1
	default:
		fmt.Fprintf(stderr, "s3up-slurm: %s\n", err)
		return 1
	}
}

// errFindings reports that review found a problem.  It is separate from a
// run error so that a script can tell "the plan is wrong" from "review
// could not read the plan".
var errFindings = errors.New("review found problems")

func runReview(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("review", stderr,
		"usage: s3up-slurm review [options] [label]\n\n"+
			"Re-derives every check from the files in the session directory,\n"+
			"not from the plan's own arithmetic, so a hand edit is seen.  When\n"+
			"\"s3up-slurm patch\" has written a round that has not been submitted,\n"+
			"reviews that round instead.\n\n"+
			"Options:\n")
	root := fs.String("session-root", "", "where session directories live (default $SCRATCH/.s3up)")
	var partSize ByteSize
	fs.Var(&partSize, "part-size",
		fmt.Sprintf("s3up's part `size`, for the buffer-space report (default %s)", DefaultPartSize))
	pos, tail, err := parseArgs(fs, args)
	if err != nil {
		return errUsage
	}
	if len(pos) > 1 || tail != nil {
		fs.Usage()
		return errUsage
	}

	dir, err := resolveSession(*root, append(pos, "")[0])
	if err != nil {
		return err
	}
	p, err := LoadPlan(dir)
	if err != nil {
		return err
	}

	if r, rsubs, err := newestRound(dir, stderr); err != nil {
		return err
	} else if r != nil && Last(rsubs, kindPack) == nil {
		findings := ReviewRoundLive(p, r)
		reportRound(stdout, p, r, nil)
		fmt.Fprintln(stdout)
		if len(findings) == 0 {
			fmt.Fprintln(stdout, "no findings")
			return nil
		}
		if Report(stdout, findings) {
			return errFindings
		}
		return nil
	}

	// review first: it re-reads the partition and re-checks unreadable
	// files, and the summary should show what it found
	ps := int64(pickSize(partSize, DefaultPartSize))
	findings := ReviewLive(p, ps)
	Summarize(stdout, p, ps)
	fmt.Fprintln(stdout)

	if len(findings) == 0 {
		fmt.Fprintln(stdout, "no findings")
		return nil
	}
	if Report(stdout, findings) {
		return errFindings
	}
	return nil
}

func sessionRoot(root string) string {
	if root != "" {
		return root
	}
	return filepath.Join(os.Getenv("SCRATCH"), ".s3up")
}

// resolveSession turns a label, a path, or nothing into a session
// directory.  Nothing means the most recently created session, which is
// almost always the one just prepped.
func resolveSession(root, label string) (string, error) {
	if strings.Contains(label, string(os.PathSeparator)) {
		return label, nil
	}

	base := sessionRoot(root)
	if label != "" {
		dir := filepath.Join(base, label)
		if _, err := os.Stat(filepath.Join(dir, planFile)); err != nil {
			return "", fmt.Errorf("no session %q under %s", label, base)
		}
		return dir, nil
	}

	ents, err := os.ReadDir(base)
	if err != nil {
		return "", fmt.Errorf("no sessions under %s", base)
	}
	var cands []string
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		if _, err := os.Stat(filepath.Join(base, e.Name(), planFile)); err == nil {
			cands = append(cands, e.Name())
		}
	}
	if len(cands) == 0 {
		return "", fmt.Errorf("no sessions under %s", base)
	}
	sort.Slice(cands, func(i, j int) bool {
		a, _ := os.Stat(filepath.Join(base, cands[i]))
		b, _ := os.Stat(filepath.Join(base, cands[j]))
		return a.ModTime().After(b.ModTime())
	})
	return filepath.Join(base, cands[0]), nil
}
