package main

// Patch rounds.
//
// A first pass that skipped inputs, because they could not be read or had
// changed since prep, leaves each shard's run whole except for those
// inputs, and records them in the shard's manifest.  "s3up-slurm patch"
// reads the manifests, and the patches that already fill some of them in,
// and writes a round: a pack array that packs what is still missing into
// each shard's patch prefix, <shard prefix>.patch-N/, linked to the shard
// with s3up -patches, and a verify array that checks each patch.  s3up's
// extract follows the links, so a member a patch supplies is found through
// the shard's own prefix.
//
// A round lives in the session directory as patch-N/, with its own job
// files, records and logs, and N is also the patch number it writes for
// every shard it touches.  Patch work is usually a few files scattered
// over many shards, so a round groups shards into as few tasks as the
// session's shard size allows, and each task runs one s3up per shard in
// its group, one after another.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"text/template"
	"time"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3client"
)

const patchUsage = `usage: s3up-slurm patch [options] <label>

Writes a patch round for a session whose first pass skipped inputs, such
as files that could not be read or that changed after prep.  It reads each
such shard's manifest, and any patches already written for it, works out
which skipped files are still missing, checks that each can be read now,
and writes patch-N/ in the session directory: a pack array that packs them
into each shard's patch prefix, <shard prefix>.patch-N/, and a verify array
that checks each patch.  Submits nothing.

s3up's extract follows a shard's patches, so a file a patch supplies is
restored through the shard's own prefix.

Files that have since been deleted, that have become devices, sockets or
FIFOs, or that still cannot be read are left out and listed in
patch-N/left-out.nul.
A shard whose pack did not finish has no manifest, and cannot be patched.

Review the round with "s3up-slurm review <label>", and submit it with
"s3up-slurm submit -then-verify <label>".

Options:
`

const (
	roundDirPrefix = "patch-"
	roundFile      = "round.json"
	groupsDir      = "groups"
	leftOutList    = "left-out.nul"
)

// A PatchShard is one shard's part of a round: the files to pack, and the
// shard prefix they fill in.
type PatchShard struct {
	Shard  int    `json:"shard"`
	Base   string `json:"base"`
	Prefix string `json:"prefix"`
	Files  int    `json:"files"`
	Bytes  int64  `json:"bytes"`
}

// List is the shard's path list, relative to the round directory.
func (s PatchShard) List() string {
	return filepath.Join(groupsDir, fmt.Sprintf("shard-%03d.nul", s.Shard))
}

// A PatchGroup is one task of a round.
type PatchGroup struct {
	Number int          `json:"number"`
	Shards []PatchShard `json:"shards"`
}

// Work is the file naming the group's shards, relative to the round
// directory: for each shard its path list, base prefix and patch prefix,
// each NUL-terminated, which the job reads three at a time.
func (g PatchGroup) Work() string {
	return filepath.Join(groupsDir, fmt.Sprintf("group-%03d.work", g.Number))
}

// Files and Bytes total the group's shards.
func (g PatchGroup) Files() (n int) {
	for _, s := range g.Shards {
		n += s.Files
	}
	return n
}

func (g PatchGroup) Bytes() (n int64) {
	for _, s := range g.Shards {
		n += s.Bytes
	}
	return n
}

// LeftOut counts the files a round could not send, by reason.
type LeftOut struct {
	Missing    int `json:"missing,omitempty"`
	NotRegular int `json:"not_regular,omitempty"`
	Unreadable int `json:"unreadable,omitempty"`
	Unkeyed    int `json:"unkeyed,omitempty"`
}

func (l LeftOut) Total() int { return l.Missing + l.NotRegular + l.Unreadable + l.Unkeyed }

// A Round is one patch round, recorded in patch-N/round.json.
type Round struct {
	Number  int          `json:"number"`
	Created time.Time    `json:"created"`
	Groups  []PatchGroup `json:"groups"`

	Throttle       int      `json:"throttle"`
	PackTime       Duration `json:"pack_time"`
	VerifyThrottle int      `json:"verify_throttle"`
	VerifyTime     Duration `json:"verify_time"`

	LeftOut LeftOut `json:"left_out"`

	// Unpatched are shards whose pack did not leave a manifest, so
	// there was nothing to patch.
	Unpatched []int `json:"unpatched,omitempty"`

	dir string
}

// Dir returns the round directory.
func (r *Round) Dir() string { return r.dir }

// Files, Bytes and Shards total the round.
func (r *Round) Files() (n int) {
	for _, g := range r.Groups {
		n += g.Files()
	}
	return n
}

func (r *Round) Bytes() (n int64) {
	for _, g := range r.Groups {
		n += g.Bytes()
	}
	return n
}

func (r *Round) Shards() (n int) {
	for _, g := range r.Groups {
		n += len(g.Shards)
	}
	return n
}

// LargestGroup is the biggest group by bytes, which the verify job's --time
// has to cover.
func (r *Round) LargestGroup() int64 {
	var max int64
	for _, g := range r.Groups {
		if b := g.Bytes(); b > max {
			max = b
		}
	}
	return max
}

// packWork is the Site.packWork of the group that takes longest to pack.
func (r *Round) packWork(site Site) (work int64) {
	for _, g := range r.Groups {
		work = max(work, site.packWork(g.Bytes(), g.Files()))
	}
	return work
}

// setTimes derives the round's --time limits from its slowest groups.
func (r *Round) setTimes(p *Plan) {
	rate := int64(p.Site.AssumedRate)
	r.PackTime = deriveTime(r.packWork(p.Site), rate, p.maxTime())
	r.VerifyTime = deriveTime(r.LargestGroup(), rate, p.maxTime())
}

// Save writes round.json, through a rename like the plan.
func (r *Round) Save() error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(r.dir, roundFile+".tmp")
	if err := os.WriteFile(tmp, append(b, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(r.dir, roundFile))
}

// LoadRound reads a round directory.
func LoadRound(dir string) (*Round, error) {
	b, err := os.ReadFile(filepath.Join(dir, roundFile))
	if err != nil {
		return nil, err
	}
	r := &Round{}
	if err := json.Unmarshal(b, r); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Join(dir, roundFile), err)
	}
	r.dir = dir
	return r, nil
}

var roundDirRe = regexp.MustCompile(`^` + roundDirPrefix + `([1-9][0-9]*)$`)

// loadRounds returns a session's rounds in order.  A directory that does
// not hold a readable round is skipped with a warning, so that one broken
// round does not hide the session.
func loadRounds(sessionDir string, warn io.Writer) []*Round {
	ents, _ := os.ReadDir(sessionDir)
	var out []*Round
	for _, e := range ents {
		if !e.IsDir() || !roundDirRe.MatchString(e.Name()) {
			continue
		}
		r, err := LoadRound(filepath.Join(sessionDir, e.Name()))
		if err != nil {
			if warn != nil {
				fmt.Fprintf(warn, "warning: %v\n", err)
			}
			continue
		}
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Number < out[j].Number })
	return out
}

// patchPackJobName and patchVerifyJobName are a round's --job-name lines.
func patchPackJobName(p *Plan, r *Round) string {
	return "s3up-patch:" + p.Label + ":" + strconv.Itoa(r.Number)
}

func patchVerifyJobName(p *Plan, r *Round) string {
	return "s3up-patch-verify:" + p.Label + ":" + strconv.Itoa(r.Number)
}

// groupShards packs shards, in order, into groups of at most target bytes
// and, unless maxFiles is 0, at most maxFiles files.
// A shard is never split: its patch is one s3up run.  A shard over
// either limit gets a group to itself.
func groupShards(shards []PatchShard, target int64, maxFiles int) []PatchGroup {
	var out []PatchGroup
	var cur []PatchShard
	var curBytes int64
	curFiles := 0
	flush := func() {
		if len(cur) > 0 {
			out = append(out, PatchGroup{Number: len(out) + 1, Shards: cur})
			cur, curBytes, curFiles = nil, 0, 0
		}
	}
	for _, s := range shards {
		if len(cur) > 0 && (curBytes+s.Bytes > target || (maxFiles > 0 && curFiles+s.Files > maxFiles)) {
			flush()
		}
		cur = append(cur, s)
		curBytes += s.Bytes
		curFiles += s.Files
	}
	flush()
	return out
}

// A leftOutFile is one skipped file a round does not send, and why.
type leftOutFile struct {
	reason string
	path   string
}

// planPatch works out what a round sends for one shard: the holes the
// shard's chain still has, less those that cannot be sent now.
func planPatch(ch *packrun.Chain, readCheck func(string) error) (send []Entry, left []leftOutFile, counts LeftOut) {
	for _, h := range ch.Holes() {
		// the path exactly as the shard's run was given it
		path := h.SourcePath()
		if h.Key == "" {
			counts.Unkeyed++
			left = append(left, leftOutFile{"unkeyed", path})
			continue
		}
		switch h.Reason {
		case packmanifest.SkipMissing:
			counts.Missing++
			left = append(left, leftOutFile{"missing", path})
			continue
		case packmanifest.SkipNotRegular:
			counts.NotRegular++
			left = append(left, leftOutFile{"not-regular", path})
			continue
		}
		// "error" and "changed": worth sending if it can be read now;
		// a directory or link needs only its metadata, not a read
		fi, err := os.Lstat(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			counts.Missing++
			left = append(left, leftOutFile{"missing", path})
		case err != nil:
			counts.Unreadable++
			left = append(left, leftOutFile{"unreadable", path})
		case fi.IsDir() || fi.Mode()&os.ModeSymlink != 0:
			send = append(send, Entry{Path: path})
		case !fi.Mode().IsRegular():
			counts.NotRegular++
			left = append(left, leftOutFile{"not-regular", path})
		case readCheck(path) != nil:
			counts.Unreadable++
			left = append(left, leftOutFile{"unreadable", path})
		default:
			send = append(send, Entry{Size: fi.Size(), Path: path})
		}
	}
	return send, left, counts
}

func runPatch(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("patch", stderr, patchUsage)
	root := fs.String("session-root", "", "where session directories live (default $SCRATCH/.s3up)")
	pos, tail, err := parseArgs(fs, args)
	if err != nil {
		return errUsage
	}
	if len(pos) != 1 || tail != nil {
		fs.Usage()
		return errUsage
	}
	dir, err := resolveSession(*root, pos[0])
	if err != nil {
		return err
	}
	p, err := LoadPlan(dir)
	if err != nil {
		return err
	}
	subs, err := LoadSubmissions(dir)
	if err != nil {
		return err
	}
	if Last(subs, kindPack) == nil && len(logJobIDs(dir, kindPack)) == 0 {
		return fmt.Errorf("%s has not been submitted, so nothing has been skipped yet", p.Label)
	}

	rounds := loadRounds(dir, stderr)
	if n := len(rounds); n > 0 {
		last := rounds[n-1]
		if rs, _ := LoadSubmissions(last.dir); Last(rs, kindPack) == nil {
			return fmt.Errorf("%s is written but not submitted; submit it with "+
				"\"s3up-slurm submit -then-verify %s\", or remove %s to write a new one",
				filepath.Base(last.dir), p.Label, last.dir)
		}
	}

	// Nothing may still be running: a shard still packing has no
	// manifest yet, and a round still running has not written its own.
	tasks, err := myTasks()
	if err != nil {
		return fmt.Errorf("%v; cannot tell whether the session is still running", err)
	}
	ls := listedSession{dir: dir, plan: p, subs: subs}
	judged := judgeSessions([]listedSession{ls}, tasks, stderr)[0]
	if judged.active {
		return fmt.Errorf("%s still has jobs queued or running; patch it once they have finished", p.Label)
	}

	number := 1
	if n := len(rounds); n > 0 {
		number = rounds[n-1].Number + 1
	}

	// Which shards to read.  The pack logs say which skipped anything;
	// a shard an earlier round patched is read again, to see what that
	// round filled in; a shard with no log at all is read in case.
	patched := map[int]bool{}
	for _, r := range rounds {
		for _, g := range r.Groups {
			for _, s := range g.Shards {
				patched[s.Shard] = true
			}
		}
	}
	var unpatched []int
	var candidates []Shard
	for i, sh := range judged.shards {
		s := p.Shards[i]
		switch classify(sh.Pack, kindPack) {
		case outcomeDone:
			if sh.Pack.Skipped > 0 || sh.Pack.Log == "" || patched[s.Number] {
				candidates = append(candidates, s)
			}
		default:
			unpatched = append(unpatched, s.Number)
		}
	}

	pool, err := s3client.New(ctx, s3client.Config{
		Profile: p.Profile, PathStyle: true, Share: true, Program: "s3up-slurm",
	})
	if err != nil {
		return fmt.Errorf("profile %q: %w", p.Profile, err)
	}
	c := pool.Get()
	defer pool.Put(c)

	// Read each candidate's chain, and what is left to send for it.
	type planned struct {
		shard Shard
		send  []Entry
	}
	var todo []planned
	var left []leftOutFile
	r := &Round{Created: time.Now().UTC()}
	for _, s := range candidates {
		ch, err := packrun.LoadChain(ctx, c, p.Bucket, s.Prefix)
		if err != nil {
			fmt.Fprintf(stderr, "warning: shard %03d: %v\n", s.Number, err)
			unpatched = append(unpatched, s.Number)
			continue
		}
		if ch.ListErr != nil {
			return fmt.Errorf("shard %03d: listing its patches: %w", s.Number, ch.ListErr)
		}
		for _, msg := range ch.Ignored {
			fmt.Fprintf(stderr, "warning: %s\n", msg)
		}
		// N names this round's patch of every shard it touches, so it
		// must be past any number an earlier attempt left objects under,
		// including one whose round directory has since been removed.
		number = max(number, ch.Highest+1)
		send, l, counts := planPatch(ch, readable)
		left = append(left, l...)
		r.LeftOut.Missing += counts.Missing
		r.LeftOut.NotRegular += counts.NotRegular
		r.LeftOut.Unreadable += counts.Unreadable
		r.LeftOut.Unkeyed += counts.Unkeyed
		if len(send) > 0 {
			todo = append(todo, planned{s, send})
		}
	}
	r.Number = number

	var shards []PatchShard
	lists := map[int][]Entry{}
	for _, t := range todo {
		s := t.shard
		prefix := packrun.PatchPrefix(s.Prefix, number)
		ps := PatchShard{Shard: s.Number, Base: s.Prefix, Prefix: prefix, Files: len(t.send)}
		for _, e := range t.send {
			ps.Bytes += e.Size
		}
		shards = append(shards, ps)
		lists[s.Number] = t.send
	}
	sort.Ints(unpatched)
	r.Unpatched = unpatched

	if len(shards) == 0 {
		reportRound(stdout, p, r, left)
		fmt.Fprintln(stdout, "\nnothing to patch; no round was written")
		return nil
	}

	r.Groups = groupShards(shards, int64(p.ShardSize), p.ShardFiles)
	r.Throttle = max(1, min(p.Throttle, len(r.Groups)))
	r.VerifyThrottle = max(1, min(p.VerifyThrottle, len(r.Groups)))
	r.setTimes(p)

	r.dir = filepath.Join(dir, roundDirPrefix+strconv.Itoa(number))
	if err := writeRound(p, r, lists, left); err != nil {
		os.RemoveAll(r.dir)
		return err
	}

	reportRound(stdout, p, r, left)
	if f := append(s3upFindings(p, filepath.Join(r.dir, packJob)), reviewRound(p, r)...); len(f) > 0 {
		fmt.Fprintln(stdout)
		Report(stdout, f)
	}
	fmt.Fprintf(stdout, "\nReview it with:  s3up-slurm review %s\n", p.Label)
	fmt.Fprintf(stdout, "Submit it with:  s3up-slurm submit -then-verify %s\n", p.Label)
	return nil
}

// writeRound writes the round directory.
func writeRound(p *Plan, r *Round, lists map[int][]Entry, left []leftOutFile) error {
	if err := os.Mkdir(r.dir, 0o755); err != nil {
		return err
	}
	for _, d := range []string{groupsDir, logsDir} {
		if err := os.MkdirAll(filepath.Join(r.dir, d), 0o755); err != nil {
			return err
		}
	}
	for _, g := range r.Groups {
		var work bytes.Buffer
		for _, s := range g.Shards {
			if err := WritePathList(filepath.Join(r.dir, s.List()), lists[s.Shard]); err != nil {
				return err
			}
			for _, field := range []string{s.List(), s.Base, s.Prefix} {
				work.WriteString(field)
				work.WriteByte(0)
			}
		}
		if err := os.WriteFile(filepath.Join(r.dir, g.Work()), work.Bytes(), 0o644); err != nil {
			return err
		}
	}
	if len(left) > 0 {
		var b bytes.Buffer
		for _, l := range left {
			fmt.Fprintf(&b, "%s\t%s\x00", l.reason, l.path)
		}
		if err := os.WriteFile(filepath.Join(r.dir, leftOutList), b.Bytes(), 0o644); err != nil {
			return err
		}
	}
	if err := writeRoundJobs(p, r); err != nil {
		return err
	}
	return r.Save()
}

// reportRound prints what a round sends and what it leaves out.
func reportRound(w io.Writer, p *Plan, r *Round, left []leftOutFile) {
	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	if len(r.Groups) > 0 {
		fmt.Fprintf(tw, "Patch:\t%d of %s\n", r.Number, p.Label)
		fmt.Fprintf(tw, "Sends:\t%d files, %s, to %d shards\n", r.Files(), ByteSize(r.Bytes()), r.Shards())
	}
	if n := r.LeftOut.Total(); n > 0 {
		var why []string
		for _, c := range []struct {
			n    int
			what string
		}{
			{r.LeftOut.Unreadable, "still unreadable"},
			{r.LeftOut.Missing, "deleted"},
			{r.LeftOut.NotRegular, "devices, sockets or FIFOs"},
			{r.LeftOut.Unkeyed, "names s3up could not make a key of"},
		} {
			if c.n > 0 {
				why = append(why, fmt.Sprintf("%d %s", c.n, c.what))
			}
		}
		where := ""
		if r.dir != "" {
			where = " (" + filepath.Join(r.dir, leftOutList) + ")"
		}
		fmt.Fprintf(tw, "Leaves out:\t%d files: %s%s\n", n, strings.Join(why, ", "), where)
	}
	if len(r.Unpatched) > 0 {
		var ns []string
		for _, n := range r.Unpatched {
			ns = append(ns, fmt.Sprintf("%03d", n))
		}
		fmt.Fprintf(tw, "Not patchable:\tshards %s, whose pack did not leave a manifest\n", strings.Join(ns, ", "))
	}
	if len(r.Groups) > 0 {
		fmt.Fprintf(tw, "Array:\t1-%d%%%d on %s, --time=%s\n",
			len(r.Groups), r.Throttle, p.Partition, r.PackTime.Slurm())
		fmt.Fprintf(tw, "Verify array:\t1-%d%%%d on %s, --time=%s\n",
			len(r.Groups), r.VerifyThrottle, p.Partition, r.VerifyTime.Slurm())
		fmt.Fprintf(tw, "Round:\t%s\n", r.dir)
	}
	tw.Flush()
	for i, l := range left {
		if i == 10 {
			fmt.Fprintf(w, "  ... and %d more\n", len(left)-10)
			break
		}
		fmt.Fprintf(w, "  left out (%s): %s\n", l.reason, l.path)
	}
}

// patchStop is the signal handling the patch job files share.  They loop
// over shards, one job step each, so cannot exec s3up as pack.job does,
// and their shell must outlive its SIGTERM for the reason the comment in
// the job file gives.
const patchStop = `{{define "stop"}}#
# This shell is sent SIGTERM too.  Left to die of it, the shell would take
# srun with it, as Slurm kills what is left of the batch step, and with
# srun what s3up logs as it stops, since srun is what carries the step's
# output into this log.  So the trap only notes the signal.  Bash runs a
# trap once the command in progress has returned, so the shell waits on
# srun and srun on the step; then no further shard is started, and the
# shell ends itself with the same signal, so sacct shows it cancelled.
stop=
trap 'stop=1' TERM{{end}}
{{define "stopped"}}if test -n "$stop"; then
    echo "SIGTERM: no further shard is started" >&2
    trap - TERM
    kill -TERM $$
fi{{end}}`

var patchPackTemplate = template.Must(template.Must(template.New("patch-" + packJob).
	Funcs(template.FuncMap{"q": shellQuote}).
	Parse(`#!/bin/bash
#SBATCH --job-name={{.PackName}}
#SBATCH --array=1-{{len .Round.Groups}}%{{.Round.Throttle}}
#SBATCH --partition={{.Plan.Partition}}
#SBATCH --cpus-per-task={{.Plan.CPUsPerTask}}
#SBATCH --mem={{.Plan.MemPerTask}}
#SBATCH --time={{.Round.PackTime.Slurm}}
#SBATCH --output={{.LogsDir}}/pack-%A_%a.json
#SBATCH --error={{.LogsDir}}/pack-%A_%a.out
#
# Generated by "s3up-slurm patch" for patch {{.Round.Number}} of {{.Plan.Label}}.
# Each task is one group of shards.  For each shard in its group it packs
# the files the shard's run skipped and still lacks into the shard's patch
# prefix, linked to the shard with -patches, so that s3up's extract finds
# them through the shard's own prefix.  "s3up-slurm review" re-derives
# the array range and the time limit from the files on disk.
#
# Each shard's s3up writes its report of its volumes, a JSON array, to the
# task's .json file, one array per shard in turn, and what it logs to the
# .out file, so that a log line cannot land inside the JSON.
# "s3up-slurm status" reads the .out file.
#
# The largest group is {{.LargestGroup}} and the limit is {{.Round.PackTime.Slurm}}.
{{range .Plan.Site.Modules}}module load {{.}}
{{end}}
set -euo pipefail

{{if .Plan.TempDirVar}}if [ -z "{{"${"}}{{.Plan.TempDirVar}}:-{{"}"}}" ]; then
    echo '{{.Plan.TempDirVar}} is not set; this job expects node-local scratch' >&2
    exit 1
fi

{{end}}group=$(printf '%03d' "$SLURM_ARRAY_TASK_ID")
work={{.GroupsDir}}/group-$group.work

test -s "$work" || {
    echo "$work is missing or empty" >&2
    exit 1
}

# One s3up run per shard: a path list, the shard's prefix and its patch
# prefix, each NUL-terminated.  A failed run does not stop the others,
# since each shard's patch is a run of its own; the task exits 1 after.
#
# Each run is a job step, started with srun inside this task's allocation
# and named after its shard, so sacct lists one row per shard.  It is also
# what lets s3up clean up when the task is killed: on a cancel, a time
# limit or a preemption, Slurm sends SIGTERM to each step, but to this
# shell alone of the batch step, so a plain child of the shell would get
# only the SIGKILL that follows.  srun does not pass on --cpus-per-task by
# itself, so it is given here.
{{template "stop" .}}
failed=0
while IFS= read -r -d '' list && IFS= read -r -d '' base && IFS= read -r -d '' prefix; do
    test -z "$stop" || break
    if ! test -s "$list"; then
        echo "$list is missing or empty" >&2
        failed=1
        continue
    fi
    srun --ntasks=1 --cpus-per-task="${SLURM_CPUS_PER_TASK:-{{.Plan.CPUsPerTask}}}" \
        --job-name="$(basename "$list" .nul)" \
    {{.S3up}} -pack \
        -profile            {{q .Plan.Profile}} \
        -bucket             {{q .Plan.Bucket}} \
        -patches            "$base" \
        -run-prefix         "$prefix" \
        -concurrent-objects {{.Plan.ConcurrentObjects}} \
        -concurrent-parts   {{.Plan.ConcurrentParts}} \
        -checksum           {{q .Plan.Checksum}} \
{{- if .Plan.TempDirVar}}
        -use-temp-dir       "${{"{"}}{{.Plan.TempDirVar}}{{"}"}}" \
{{- end}}
        -manifest           json \
        -skipped-ok \
        < "$list" || failed=1
done < "$work"
{{template "stopped" .}}
exit "$failed"
`)).Parse(patchStop))

var patchVerifyTemplate = template.Must(template.Must(template.New("patch-" + verifyJob).
	Funcs(template.FuncMap{"q": shellQuote}).
	Parse(`#!/bin/bash
#SBATCH --job-name={{.VerifyName}}
#SBATCH --array=1-{{len .Round.Groups}}%{{.Round.VerifyThrottle}}
#SBATCH --partition={{.Plan.Partition}}
#SBATCH --cpus-per-task={{.Plan.VerifyCPUsPerTask}}
#SBATCH --mem={{.Plan.VerifyMemPerTask}}
#SBATCH --time={{.Round.VerifyTime.Slurm}}
#SBATCH --output={{.LogsDir}}/verify-%A_%a.out
#SBATCH --error={{.LogsDir}}/verify-%A_%a.out
#
# Generated by "s3up-slurm patch" for patch {{.Round.Number}} of {{.Plan.Label}}.
# Task N reads back the patches task N of pack.job wrote, one shard at a
# time, and checks every member against the patch's manifest.
{{range .Plan.Site.Modules}}module load {{.}}
{{end}}
set -euo pipefail

group=$(printf '%03d' "$SLURM_ARRAY_TASK_ID")
work={{.GroupsDir}}/group-$group.work
# "s3up-slurm verify -patch {{.Round.Number}}" sets S3UP_RECHECK when some of
# the round's shards did not pack their patch, and lists the group's
# shards that did in their own file, so that only those are checked.
if test -n "${S3UP_RECHECK:-}"; then
    work={{.GroupsDir}}/group-$group.recheck
fi

test -s "$work" || {
    echo "$work is missing or empty" >&2
    exit 1
}

# Each check is a job step named after its shard, as in pack.job, so that
# a cancel's SIGTERM reaches s3up and sacct lists one row per shard.  srun
# reads its standard input to pass on to the step, which here is the rest
# of the group's work file, so it is given /dev/null instead; otherwise
# the first check would take the others' entries and the loop end there.
{{template "stop" .}}
failed=0
while IFS= read -r -d '' list && IFS= read -r -d '' base && IFS= read -r -d '' prefix; do
    test -z "$stop" || break
    srun --ntasks=1 --cpus-per-task="${SLURM_CPUS_PER_TASK:-{{.Plan.VerifyCPUsPerTask}}}" \
        --job-name="$(basename "$list" .nul)" \
    {{.S3up}} -extract -verify-only \
        -profile            {{q .Plan.Profile}} \
        -bucket             {{q .Plan.Bucket}} \
        -run-prefix         "$prefix" \
        -concurrent-objects {{.Plan.VerifyConcurrentObjects}} \
        < /dev/null || failed=1
done < "$work"
{{template "stopped" .}}
exit "$failed"
`)).Parse(patchStop))

type roundJobData struct {
	Plan         *Plan
	Round        *Round
	PackName     string
	VerifyName   string
	GroupsDir    string
	LogsDir      string
	S3up         string
	LargestGroup string
}

// writeRoundJobs generates a round's pack.job and verify.job.
func writeRoundJobs(p *Plan, r *Round) error {
	data := roundJobData{
		Plan:         p,
		Round:        r,
		PackName:     patchPackJobName(p, r),
		VerifyName:   patchVerifyJobName(p, r),
		GroupsDir:    groupsDir,
		LogsDir:      logsDir,
		S3up:         shellQuote(p.S3up),
		LargestGroup: ByteSize(r.LargestGroup()).String(),
	}
	for _, f := range []struct {
		name string
		tmpl *template.Template
	}{
		{packJob, patchPackTemplate},
		{verifyJob, patchVerifyTemplate},
	} {
		var buf bytes.Buffer
		if err := f.tmpl.Execute(&buf, data); err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
		if err := os.WriteFile(filepath.Join(r.dir, f.name), buf.Bytes(), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// readWork parses a group's work file into its shards' list, base and
// patch prefix.
func readWork(path string) ([][3]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(b) == 0 || b[len(b)-1] != 0 {
		return nil, fmt.Errorf("%s is empty or not NUL-terminated", path)
	}
	fields := strings.Split(string(b[:len(b)-1]), "\x00")
	if len(fields)%3 != 0 {
		return nil, fmt.Errorf("%s holds %d fields, not a multiple of three", path, len(fields))
	}
	var out [][3]string
	for i := 0; i < len(fields); i += 3 {
		out = append(out, [3]string{fields[i], fields[i+1], fields[i+2]})
	}
	return out, nil
}

// reviewRound re-derives a round's checks from the files on disk, the way
// Review does for the first pass.
func reviewRound(p *Plan, r *Round) []Finding {
	var f []Finding
	problem := func(format string, a ...any) {
		f = append(f, Finding{Problem: true, Msg: fmt.Sprintf(format, a...)})
	}
	note := func(format string, a ...any) {
		f = append(f, Finding{Msg: fmt.Sprintf(format, a...)})
	}
	name := func(file string) string { return filepath.Join(filepath.Base(r.dir), file) }

	onDisk, _ := filepath.Glob(filepath.Join(r.dir, groupsDir, "group-*.work"))
	if len(onDisk) != len(r.Groups) {
		problem("%s holds %d group files but the round records %d",
			name(groupsDir), len(onDisk), len(r.Groups))
	}
	bases := map[string]bool{}
	for _, s := range p.Shards {
		bases[s.Prefix] = true
	}
	for _, g := range r.Groups {
		work, err := readWork(filepath.Join(r.dir, g.Work()))
		if err != nil {
			problem("%v", err)
			continue
		}
		if len(work) != len(g.Shards) {
			problem("%s names %d shards but the round records %d", name(g.Work()), len(work), len(g.Shards))
			continue
		}
		for i, w := range work {
			s := g.Shards[i]
			if w != [3]string{s.List(), s.Base, s.Prefix} {
				problem("%s entry %d is %q, not the round's %q", name(g.Work()), i+1,
					w, [3]string{s.List(), s.Base, s.Prefix})
				continue
			}
			if !bases[s.Base] {
				problem("%s names %s, which is not one of the session's shard prefixes", name(g.Work()), s.Base)
			}
			if n, ok := packrun.PatchNumber(s.Base, s.Prefix); !ok || n != r.Number {
				problem("%s writes shard %03d to %s, which is not its patch %d", name(g.Work()), s.Shard, s.Prefix, r.Number)
			}
			if n, err := CountPathList(filepath.Join(r.dir, s.List())); err != nil {
				problem("%s: %v", name(s.List()), err)
			} else if n != s.Files || n == 0 {
				problem("%s holds %d paths but the round records %d", name(s.List()), n, s.Files)
			}
		}
	}

	check := func(job string, throttle int, work int64, rates string, mustHave ...string) {
		b, err := os.ReadFile(filepath.Join(r.dir, job))
		if err != nil {
			problem("%s: %v", name(job), err)
			return
		}
		text := string(b)
		lo, hi, th, ok := parseArray(text)
		switch {
		case !ok:
			problem("%s has no readable #SBATCH --array line", name(job))
		case lo != 1 || hi != len(r.Groups):
			problem("%s says --array=%d-%d but the round has %d groups", name(job), lo, hi, len(r.Groups))
		}
		if !ok {
			th = throttle
		}
		t, tok := parseTime(text)
		rate := int64(p.Site.AssumedRate)
		if rate < 1 {
			rate = 1
		}
		est := time.Duration(work/rate) * time.Second
		switch {
		case !tok:
			problem("%s has no readable #SBATCH --time line", name(job))
		case est > 0 && t < est:
			problem("%s --time=%s is under the %s the slowest group needs at %s",
				name(job), Duration(t).Slurm(), round(est), rates)
		case p.maxTime() > 0 && t > p.maxTime():
			problem("%s --time=%s is over the %s partition %s allows",
				name(job), Duration(t).Slurm(), Duration(p.maxTime()).Slurm(), p.Partition)
		}
		if m := partitionRe.FindStringSubmatch(text); m == nil || m[1] != p.Partition {
			problem("%s does not run on the plan's partition %s", name(job), p.Partition)
		}
		for _, v := range []string{p.Profile, p.Bucket} {
			if v != "" && !strings.Contains(text, shellQuote(v)) {
				problem("%s does not mention the plan's %q", name(job), v)
			}
		}
		for _, want := range mustHave {
			if !regexp.MustCompile(`(?m)` + want).MatchString(text) {
				problem("%s does not pass %s", name(job), strings.Trim(want, `^\s*+`))
			}
		}
		if job == packJob {
			slots := th * p.ConcurrentObjects * p.ConcurrentParts
			if c := p.Site.ConcurrentWriteCap; c > 0 && slots > c {
				problem("%s: %d concurrent writes, over the %d the service allows", name(job), slots, c)
			}
		} else {
			reads := th * p.VerifyConcurrentObjects
			if c := p.Site.ConcurrentReadCap; c > 0 && reads > c {
				problem("%s: %d concurrent reads, over the %d the service allows", name(job), reads, c)
			}
		}
	}
	check(packJob, r.Throttle, r.packWork(p.Site), p.Site.packRates(), `-patches\s+"\$base"`, `-run-prefix\s+"\$prefix"`,
		`-checksum\s+`+regexp.QuoteMeta(shellQuote(p.Checksum))+`\s`)
	check(verifyJob, r.VerifyThrottle, r.LargestGroup(), fmt.Sprintf("%s/s", p.Site.AssumedRate), `-extract\s+-verify-only\b`, `-run-prefix\s+"\$prefix"`)

	f = append(f, queueLimitFindings(p, len(r.Groups), r.Throttle, "patch")...)
	if r.LeftOut.Unreadable > 0 {
		note("%d skipped files still cannot be read and are left out of this round (%s)",
			r.LeftOut.Unreadable, name(leftOutList))
	}
	return f
}

// newestRound returns the session's newest round and its records, or nil.
func newestRound(dir string, warn io.Writer) (*Round, []Submission, error) {
	rounds := loadRounds(dir, warn)
	if len(rounds) == 0 {
		return nil, nil, nil
	}
	r := rounds[len(rounds)-1]
	subs, err := LoadSubmissions(r.dir)
	return r, subs, err
}

// submitRound submits a patch round's pack array, and with thenVerify its
// verify array chained task by task, recording both in the round's
// jobs.jsonl.
func submitRound(ctx context.Context, p *Plan, r *Round, thenVerify bool, extra []string, stdout, stderr io.Writer) error {
	name := filepath.Base(r.dir)
	var problems []Finding
	for _, f := range ReviewRoundLive(p, r) {
		if f.Problem {
			problems = append(problems, f)
		}
	}
	if len(problems) > 0 {
		Report(stdout, problems)
		fmt.Fprintf(stdout, "\nnothing submitted; fix the above and run \"s3up-slurm review %s\"\n", p.Label)
		return errFindings
	}
	n := len(r.Groups)
	if pt := p.PartitionFacts; thenVerify && pt.MaxSubmit > 0 && 2*n > pt.MaxSubmit {
		return fmt.Errorf("-then-verify would queue %d patch and %d verify tasks, over the %d jobs "+
			"partition %s lets you have queued at once; run \"s3up-slurm submit %s\" alone, "+
			"and \"s3up-slurm verify -patch %d %s\" once the patch array has finished",
			n, n, pt.MaxSubmit, pt.Name, p.Label, r.Number, p.Label)
	}

	q, err := myQueue()
	if err != nil {
		return err
	}
	if id := q.Named(patchPackJobName(p, r)); id != "" {
		return fmt.Errorf("job %s (%s) is already queued; cancel it or let it run, but do not submit %s twice",
			id, patchPackJobName(p, r), name)
	}

	// patch checked the prefixes, but perhaps not today
	if err := roundPreflight(ctx, p, r); err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Join(r.dir, logsDir), 0o755); err != nil {
		return err
	}
	sargs := append(append([]string{"--parsable"}, extra...), packJob)
	id, cluster, err := sbatch(r.dir, sargs, stderr)
	if err != nil {
		return err
	}
	if err := appendSubmission(r.dir, Submission{
		Kind: kindPack, JobID: id, Cluster: cluster,
		Submitted: time.Now().UTC(), Sbatch: sargs,
	}); err != nil {
		return fmt.Errorf("submitted patch array %s but could not record it: %w", id, err)
	}
	fmt.Fprintf(stdout, "Patch array:   %s (patch %d: %d shards in %d groups, --array=1-%d%%%d)\n",
		id, r.Number, r.Shards(), n, n, r.Throttle)

	if thenVerify {
		vid, err := submitVerifyIn(r.dir, id, nil, 0, extra, stderr)
		if err != nil {
			return fmt.Errorf("patch array %s is submitted, but the verify array is not: %w\n"+
				"run \"s3up-slurm verify -patch %d %s\" to submit it", id, err, r.Number, p.Label)
		}
		fmt.Fprintf(stdout, "Verify array:  %s (task N starts when patch task N succeeds)\n", vid)
	}
	fmt.Fprintf(stdout, "Logs:          %s\n", filepath.Join(r.dir, logsDir))
	if !thenVerify {
		fmt.Fprintf(stdout, "\nVerify it with:  s3up-slurm verify -patch %d %s\n", r.Number, p.Label)
	}
	return nil
}

// roundPreflight checks that every patch prefix of a round is still empty.
// s3up refuses a run prefix that holds objects, so an occupied one fails
// that shard's run after the queue wait.
func roundPreflight(ctx context.Context, p *Plan, r *Round) error {
	pool, err := s3client.New(ctx, s3client.Config{
		Profile: p.Profile, PathStyle: true, Share: true, Program: "s3up-slurm",
	})
	if err != nil {
		return fmt.Errorf("profile %q: %w", p.Profile, err)
	}
	c := pool.Get()
	defer pool.Put(c)
	for _, g := range r.Groups {
		for _, s := range g.Shards {
			st, err := InspectPrefix(ctx, c, p.Bucket, s.Prefix)
			if err != nil {
				return fmt.Errorf("checking s3://%s/%s: %w", p.Bucket, s.Prefix, err)
			}
			if st.Occupied() {
				return fmt.Errorf("s3://%s/%s already holds objects (e.g. %s), so shard %03d's patch "+
					"would fail; nothing submitted", p.Bucket, s.Prefix, st.FirstKey, s.Shard)
			}
		}
	}
	return nil
}

// verifyRound submits the verify array of patch round n, chained to its
// patch array while that is still queued.
// Recheck is the file naming those of the group's shards that "verify
// -patch" checks, in the form of Work, relative to the round directory.
func (g PatchGroup) Recheck() string {
	return filepath.Join(groupsDir, fmt.Sprintf("group-%03d.recheck", g.Number))
}

// writeRechecks writes the recheck file of each group with shards to
// check, and removes any earlier one of a group without.
func writeRechecks(r *Round, byGroup map[int][]int) error {
	for _, g := range r.Groups {
		path := filepath.Join(r.dir, g.Recheck())
		want := map[int]bool{}
		for _, n := range byGroup[g.Number] {
			want[n] = true
		}
		if len(want) == 0 {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			continue
		}
		var work bytes.Buffer
		for _, s := range g.Shards {
			if !want[s.Shard] {
				continue
			}
			for _, field := range []string{s.List(), s.Base, s.Prefix} {
				work.WriteString(field)
				work.WriteByte(0)
			}
		}
		if err := os.WriteFile(path, work.Bytes(), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func verifyRound(root, label string, n int, extra []string, stdout, stderr io.Writer) error {
	dir, err := resolveSession(root, label)
	if err != nil {
		return err
	}
	p, err := LoadPlan(dir)
	if err != nil {
		return err
	}
	r, err := LoadRound(filepath.Join(dir, roundDirPrefix+strconv.Itoa(n)))
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%s has no patch %d", p.Label, n)
	} else if err != nil {
		return err
	}
	var problems []Finding
	for _, f := range ReviewRoundLive(p, r) {
		if f.Problem {
			problems = append(problems, f)
		}
	}
	if len(problems) > 0 {
		Report(stdout, problems)
		fmt.Fprintf(stdout, "\nnothing submitted; fix the above and run \"s3up-slurm review %s\"\n", p.Label)
		return errFindings
	}
	subs, err := LoadSubmissions(r.dir)
	if err != nil {
		return err
	}
	prevPack := Last(subs, kindPack)
	if prevPack == nil && len(logJobIDs(r.dir, kindPack)) == 0 {
		return fmt.Errorf("patch %d of %s has not been submitted; "+
			"\"s3up-slurm submit -then-verify %s\" submits it with its verify", n, p.Label, p.Label)
	}
	q, err := myQueue()
	if err != nil {
		return err
	}
	if prev := Last(subs, kindVerify); prev != nil && q.Has(prev.JobID) {
		return fmt.Errorf("verify array %s for patch %d of %s is still queued", prev.JobID, n, p.Label)
	}
	if id := q.Named(patchVerifyJobName(p, r)); id != "" {
		return fmt.Errorf("job %s (%s) is already queued", id, patchVerifyJobName(p, r))
	}
	var after string
	if prevPack != nil && q.Has(prevPack.JobID) {
		after = prevPack.JobID
	} else if id := q.Named(patchPackJobName(p, r)); id != "" {
		after = id
	}
	// Once the round's pack has run, check only the shards whose patch
	// packed: a cancel or a failure leaves the rest with nothing to read.
	var groups, checks []int
	if after == "" {
		packID := ""
		if prevPack != nil {
			packID = prevPack.JobID
		} else {
			for _, id := range logJobIDs(r.dir, kindPack) {
				if packID == "" || newerID(id, packID) {
					packID = id
				}
			}
		}
		var skipped []int
		byGroup := map[int][]int{}
		for _, sp := range shardPatches(r, packID, p.Bucket) {
			if sp.Packed {
				byGroup[sp.Group] = append(byGroup[sp.Group], sp.Shard)
				checks = append(checks, sp.Shard)
			} else {
				skipped = append(skipped, sp.Shard)
			}
		}
		if len(checks) == 0 {
			return fmt.Errorf("no shard of patch %d of %s packed its patch, so there is nothing to verify; "+
				"\"s3up-slurm patch %s\" writes a round that sends those files again", n, p.Label, p.Label)
		}
		if len(skipped) == 0 {
			checks = nil
		} else {
			if b, err := os.ReadFile(filepath.Join(r.dir, verifyJob)); err != nil {
				return err
			} else if !strings.Contains(string(b), "S3UP_RECHECK") {
				var hand []string
				for _, g := range r.Groups {
					for _, s := range g.Shards {
						if slices.Contains(byGroup[g.Number], s.Shard) {
							hand = append(hand, fmt.Sprintf("  %s -extract -verify-only -profile %s -bucket %s -run-prefix %s",
								p.S3up, shellQuote(p.Profile), shellQuote(p.Bucket), shellQuote(s.Prefix)))
						}
					}
				}
				return fmt.Errorf("patch %d of %s: %s did not pack, and %s predates checking some shards only, "+
					"so it would try those too and fail; check %s by hand, which status will not see:\n%s",
					n, p.Label, shardList(skipped), verifyJob, shardList(checks), strings.Join(hand, "\n"))
			}
			if err := writeRechecks(r, byGroup); err != nil {
				return err
			}
			for _, g := range r.Groups {
				if len(byGroup[g.Number]) > 0 {
					groups = append(groups, g.Number)
				}
			}
			fmt.Fprintf(stdout, "Checks:        %s; not %s, whose patch did not pack\n", shardList(checks), shardList(skipped))
		}
	}
	vid, err := submitVerifyRec(r.dir, after, groups, r.VerifyThrottle, checks, extra, stderr)
	if err != nil {
		return err
	}
	if after != "" {
		fmt.Fprintf(stdout, "Verify array:  %s (task N starts when patch task N of %s succeeds)\n", vid, after)
	} else {
		fmt.Fprintf(stdout, "Verify array:  %s\n", vid)
	}
	fmt.Fprintf(stdout, "Logs:          %s\n", filepath.Join(r.dir, logsDir))
	return nil
}
