package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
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

const statusUsage = `usage: s3up-slurm status [options] [label]

Shows where each shard of a session stands: its pack task and its verify
task, as squeue reports them while they are queued or running and as sacct
reports them once they have finished.  A pending task shows Slurm's reason
for holding it and, once the scheduler has worked one out, its estimated
start.  Where Slurm has no record left, the task's log is read instead,
and a task with neither a record nor a log shows as "never started".

Arrays submitted with submit.sh or verify.sh are found by job name while
queued and by their log files afterwards.  With no label, the newest
session is shown.

Each patch round follows, one row per group of shards: a group's task
packs, or verifies, one shard's patch after another.  When a group holds
more than one shard, a row per shard follows, from the job step sacct
records for each shard, or else from the logs.

Options:
`

// sacctCommand is looked up on PATH like sbatch and squeue.
var sacctCommand = "sacct"

// A taskState is what is known about one array task.
type taskState struct {
	State   string // PENDING, RUNNING, COMPLETED, FAILED, CANCELLED, ...
	Reason  string // why it is pending, or why it was cancelled
	Exit    string // sacct's exit code, "1:0"
	Elapsed string
	Start   string // estimated start while pending
	Node    string
	Log     string // what the task's log says, when it says anything
	Skipped int    // inputs a pack task's closing log line says it skipped
	Members int    // members a patch group's runs say they packed
	Retry   bool   // the task is of an array "submit -retry" submitted
	NoLog   bool   // the task's array covers it, but it has no log file
}

// line renders the state for one cell of the table.
func (s taskState) line() string {
	var parts []string
	switch {
	case s.State != "":
		parts = append(parts, s.State)
	case s.Log != "":
		parts = append(parts, s.Log+" (log only)")
	case s.NoLog:
		// Slurm opens a task's log as the task starts, so a task with
		// no log, that neither squeue nor sacct knows, never ran.
		return "never started"
	default:
		return "-"
	}
	// sacct keeps the last reason a task was held for after it has
	// run, so a finished task would read "COMPLETED (Dependency)".  A
	// reason means something only while pending, or for a cancellation.
	if s.Reason != "" && s.Reason != "None" &&
		(s.State == "PENDING" || strings.HasPrefix(s.State, "CANCELLED")) {
		parts = append(parts, "("+s.Reason+")")
	}
	if s.Exit != "" && s.Exit != "0:0" {
		parts = append(parts, "exit "+s.Exit)
	}
	if s.Elapsed != "" && s.State != "PENDING" && s.Elapsed != "00:00:00" && s.Elapsed != "0:00" {
		parts = append(parts, s.Elapsed)
	}
	if s.Node != "" && s.State == "RUNNING" {
		parts = append(parts, s.Node)
	}
	if s.State == "PENDING" && s.Start != "" && s.Start != "N/A" {
		parts = append(parts, "est. start "+s.Start)
	}
	// The log only adds something when Slurm's word is not success:
	// "FAILED exit 1:0" alone does not say the run skipped inputs.
	if s.State != "" && s.Log != "" && !strings.HasPrefix(s.State, "COMPLETED") &&
		s.State != "RUNNING" && s.State != "PENDING" {
		parts = append(parts, "["+s.Log+"]")
	}
	// a pack task that succeeded may still have left inputs out
	if s.Skipped > 0 {
		parts = append(parts, fmt.Sprintf("%d skipped", s.Skipped))
	}
	if s.Retry {
		parts = append(parts, "(retry)")
	}
	return strings.Join(parts, " ")
}

// A queuedTask is one row of squeue --array.
type queuedTask struct {
	Job, Task, Name string
	taskState
}

// myTasks lists the caller's queued and running jobs one array task per
// row.  Like myQueue it asks for all of them, because squeue -j fails on
// an ID the controller has forgotten.
func myTasks() ([]queuedTask, error) {
	var out, errOut bytes.Buffer
	cmd := exec.Command(squeueCommand, "--me", "--array", "--noheader",
		"--format=%F|%K|%j|%T|%r|%S|%M|%N")
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("squeue: %v: %s", err, strings.TrimSpace(errOut.String()))
	}
	var tasks []queuedTask
	for _, line := range strings.Split(out.String(), "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 8 || f[0] == "" {
			continue
		}
		tasks = append(tasks, queuedTask{
			Job: f[0], Task: f[1], Name: f[2],
			taskState: taskState{State: f[3], Reason: f[4], Start: f[5], Elapsed: f[6], Node: f[7]},
		})
	}
	return tasks, nil
}

// accounting asks sacct about finished array tasks, keyed by job ID and
// then task number.  Tasks that never left the queue are reported as one
// record for a range ("123_[4-12]").  A pending range is skipped, since
// squeue covers it; any other, such as a range cancelled before it
// started, stands for each task in it.
func accounting(ids []string) (map[string]map[string]taskState, error) {
	out := map[string]map[string]taskState{}
	if len(ids) == 0 {
		return out, nil
	}
	var stdout, errOut bytes.Buffer
	cmd := exec.Command(sacctCommand, "--allocations", "--noheader", "--parsable2",
		"--jobs="+strings.Join(ids, ","),
		"--format=JobID,State,ExitCode,Elapsed,Reason")
	cmd.Stdout = &stdout
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return out, fmt.Errorf("sacct: %v: %s", err, strings.TrimSpace(errOut.String()))
	}
	for _, line := range strings.Split(stdout.String(), "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 5 {
			continue
		}
		job, task, ok := strings.Cut(f[0], "_")
		if !ok {
			continue
		}
		var tasks []string
		switch {
		case allDigits(task):
			tasks = []string{task}
		case f[1] != "PENDING":
			tasks = expandRange(task)
		}
		for _, t := range tasks {
			if out[job] == nil {
				out[job] = map[string]taskState{}
			}
			out[job][t] = taskState{State: f[1], Exit: f[2], Elapsed: f[3], Reason: f[4]}
		}
	}
	return out, nil
}

// stepAccounting asks sacct about the job steps of array tasks, keyed by
// job ID, task number and step name.  A patch round runs each shard of a
// group as a step named after the shard.  The batch and extern steps are
// left out.
func stepAccounting(ids []string) (map[string]map[string]map[string]taskState, error) {
	out := map[string]map[string]map[string]taskState{}
	if len(ids) == 0 {
		return out, nil
	}
	var stdout, errOut bytes.Buffer
	cmd := exec.Command(sacctCommand, "--noheader", "--parsable2",
		"--jobs="+strings.Join(ids, ","),
		"--format=JobID,JobName,State,ExitCode,Elapsed")
	cmd.Stdout = &stdout
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return out, fmt.Errorf("sacct: %v: %s", err, strings.TrimSpace(errOut.String()))
	}
	for _, line := range strings.Split(stdout.String(), "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 5 {
			continue
		}
		job, rest, ok := strings.Cut(f[0], "_")
		if !ok {
			continue
		}
		task, step, ok := strings.Cut(rest, ".")
		if !ok || !allDigits(task) || !allDigits(step) {
			continue
		}
		if out[job] == nil {
			out[job] = map[string]map[string]taskState{}
		}
		if out[job][task] == nil {
			out[job][task] = map[string]taskState{}
		}
		out[job][task][f[1]] = taskState{State: f[2], Exit: f[3], Elapsed: f[4]}
	}
	return out, nil
}

// expandRange lists the task numbers in an array range as sacct prints it,
// "[2-5]" or "[1,3,7-9%4]", or nil when it is not one.
func expandRange(s string) []string {
	s, ok := strings.CutPrefix(s, "[")
	if !ok {
		return nil
	}
	if s, ok = strings.CutSuffix(s, "]"); !ok {
		return nil
	}
	s, _, _ = strings.Cut(s, "%")
	var out []string
	for _, item := range strings.Split(s, ",") {
		lo, hi, isRange := strings.Cut(item, "-")
		if !isRange {
			hi = lo
		}
		a, errA := strconv.Atoi(lo)
		b, errB := strconv.Atoi(hi)
		if !allDigits(lo) || !allDigits(hi) || errA != nil || errB != nil || a > b || b-a > 100000 {
			return nil
		}
		for i := a; i <= b; i++ {
			out = append(out, strconv.Itoa(i))
		}
	}
	return out
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// skippedRe reads the skipped count from a pack run's closing line.
var skippedRe = regexp.MustCompile(`pack run \S+ (?:complete|is complete, but some inputs could not be read): ` +
	`\d+ volumes, \d+ members, (\d+) skipped`)

// logVerdict reads the end of a task's log for the line s3up closes with,
// and for a pack task the number of inputs that line says were skipped.
// It returns "" when the log is missing or ends without one, which is what
// a task killed for its time limit or its memory looks like.
func logVerdict(path, kind string) (string, int) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0
	}
	defer f.Close()
	// The pack log ends with the volume reports as JSON, which can run
	// long; the closing log line is within the last few hundred bytes
	// of them, but allow for many volumes.
	const tail = 256 << 10
	if fi, err := f.Stat(); err == nil && fi.Size() > tail {
		f.Seek(fi.Size()-tail, io.SeekStart)
	}
	b, _ := io.ReadAll(f)
	s := string(b)
	switch kind {
	case kindPack:
		// a closing line from an s3up that predates the counts gives 0
		var skipped int
		if m := skippedRe.FindStringSubmatch(s); m != nil {
			skipped, _ = strconv.Atoi(m[1])
		}
		switch {
		case strings.Contains(s, "is complete, but some inputs could not be read"):
			return "packed, skipped inputs", skipped
		case strings.Contains(s, "is incomplete"):
			return "pack incomplete", 0
		case regexp.MustCompile(`pack run \S+ complete: `).MatchString(s):
			return "packed", skipped
		}
	case kindVerify:
		if strings.Contains(s, "verified ") && strings.Contains(s, " members in ") {
			return "verified", 0
		}
		if s != "" {
			return "no verified line", 0
		}
	}
	return "", 0
}

// logJobIDs returns the job IDs that have left logs of a kind, from the
// templates' <kind>-%A_%a.out names.
func logJobIDs(dir, kind string) []string {
	matches, _ := filepath.Glob(filepath.Join(dir, logsDir, kind+"-*_*.out"))
	re := regexp.MustCompile(`^` + kind + `-(\d+)_\d+\.out$`)
	seen := map[string]bool{}
	var ids []string
	for _, m := range matches {
		if sm := re.FindStringSubmatch(filepath.Base(m)); sm != nil && !seen[sm[1]] {
			seen[sm[1]] = true
			ids = append(ids, sm[1])
		}
	}
	return ids
}

// newerID orders job IDs numerically; Slurm hands them out in increasing
// order, so the larger is the later submission.
func newerID(a, b string) bool {
	x, _ := strconv.ParseUint(a, 10, 64)
	y, _ := strconv.ParseUint(b, 10, 64)
	return x > y
}

// An arrayView is the array of one kind that status reports on, and how
// it was found.
type arrayView struct {
	Kind    string
	ID      string
	Record  *Submission // nil when submitted by hand
	Earlier []string    // other arrays of this kind the session has had, newest first

	// records holds the record of each array that has one
	records map[string]*Submission
}

// cover returns the newest array of the view that ran shard n: an array
// "submit -retry" submitted runs only the shards it lists, and the
// others are judged by the array before it.  An array with no record is
// taken to cover every shard.
func (v arrayView) cover(n int) (string, *Submission) {
	if v.ID == "" {
		return "", nil
	}
	for _, id := range append([]string{v.ID}, v.Earlier...) {
		r := v.records[id]
		if r != nil && len(r.Shards) > 0 && !slices.Contains(r.Shards, n) {
			continue
		}
		return id, r
	}
	return "", nil
}

// pickArray chooses the newest array of a kind among the session's
// records, the queue (by job name) and the log files.
func pickArray(kind string, subs []Submission, tasks []queuedTask, name, dir string) arrayView {
	seen := map[string]bool{}
	var ids []string
	add := func(id string) {
		if id != "" && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	for _, s := range subs {
		if s.Kind == kind {
			add(s.JobID)
		}
	}
	for _, t := range tasks {
		if t.Name == name {
			add(t.Job)
		}
	}
	for _, id := range logJobIDs(dir, kind) {
		add(id)
	}
	v := arrayView{Kind: kind}
	if len(ids) == 0 {
		return v
	}
	slices.SortFunc(ids, func(a, b string) int {
		switch {
		case newerID(a, b):
			return -1
		case newerID(b, a):
			return 1
		}
		return 0
	})
	v.ID, v.Earlier = ids[0], ids[1:]
	v.records = map[string]*Submission{}
	for i := range subs {
		if subs[i].Kind == kind {
			v.records[subs[i].JobID] = &subs[i]
		}
	}
	v.Record = v.records[v.ID]
	return v
}

// sessionArrays picks the pack and verify arrays a session reports on.
func sessionArrays(dir string, p *Plan, subs []Submission, tasks []queuedTask) (pack, verify arrayView) {
	return pickArray(kindPack, subs, tasks, packJobName(p), dir),
		pickArray(kindVerify, subs, tasks, verifyJobName(p), dir)
}

// arrayIDs are the job IDs of the arrays that were found, earlier ones
// included, since a shard a retry did not run is judged by an earlier
// array.
func arrayIDs(views ...arrayView) []string {
	var ids []string
	for _, v := range views {
		if v.ID != "" {
			ids = append(ids, v.ID)
			ids = append(ids, v.Earlier...)
		}
	}
	return ids
}

// A shardState is one shard's pack and verify task.
type shardState struct {
	Number       int
	Bytes        int64
	Pack, Verify taskState
}

// shardStates works out each shard's tasks: squeue's word while a task is
// queued or running, sacct's once it has finished, and the log's verdict
// in either case.
func shardStates(dir string, p *Plan, pack, verify arrayView, tasks []queuedTask, acct map[string]map[string]taskState) []shardState {
	state := func(v arrayView, n int) (taskState, string, *Submission) {
		id, rec := v.cover(n)
		if id == "" {
			return taskState{}, "", nil
		}
		task := strconv.Itoa(n)
		var s taskState
		for _, t := range tasks {
			if t.Job == id && t.Task == task {
				s = t.taskState
			}
		}
		if s.State == "" {
			s = acct[id][task]
		}
		path := filepath.Join(dir, logsDir, fmt.Sprintf("%s-%s_%d.out", v.Kind, id, n))
		s.Log, s.Skipped = logVerdict(path, v.Kind)
		s.NoLog = noLog(path)
		s.Retry = rec != nil && len(rec.Shards) > 0
		return s, id, rec
	}

	var out []shardState
	for _, sh := range p.Shards {
		ps, packID, _ := state(pack, sh.Number)
		vs, _, vrec := state(verify, sh.Number)
		// Slurm records no reason for a task --kill-on-invalid-dep
		// cancelled, but a chained verify whose pack task failed was
		// cancelled for that.
		if vrec != nil && vrec.After == packID &&
			strings.HasPrefix(vs.State, "CANCELLED") && packFailed(ps) {
			vs.Reason = "pack task failed"
		}
		out = append(out, shardState{Number: sh.Number, Bytes: sh.Bytes, Pack: ps, Verify: vs})
	}
	return out
}

func runStatus(args []string, stdout, stderr io.Writer) error {
	fs := newFlagSet("status", stderr, statusUsage)
	root := fs.String("session-root", "", "where session directories live (default $SCRATCH/.s3up)")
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
	subs, err := LoadSubmissions(dir)
	if err != nil {
		return err
	}

	// Without squeue nothing can be said about what is queued, and a
	// table that showed queued tasks as finished would mislead.
	tasks, err := myTasks()
	if err != nil {
		return err
	}

	pack, verify := sessionArrays(dir, p, subs, tasks)
	rounds := sessionRounds(dir, p, tasks, stderr)
	// sacct is a convenience here: its records age out, and the logs
	// still say how each task ended.
	acct, err := accounting(append(arrayIDs(pack, verify), roundIDs(rounds)...))
	if err != nil {
		fmt.Fprintf(stderr, "warning: %v; finished tasks are shown from their logs\n", err)
	}
	// A patch round's steps say how each shard of a group fared.
	var steps map[string]map[string]map[string]taskState
	if ids := roundIDs(rounds); len(ids) > 0 && err == nil {
		if steps, err = stepAccounting(ids); err != nil {
			fmt.Fprintf(stderr, "warning: %v; patch shards are shown from their logs\n", err)
		}
	}

	fmt.Fprintf(stdout, "Session:      %s\n", p.Label)
	fmt.Fprintf(stdout, "Run prefix:   s3://%s/%s\n", p.Bucket, p.Prefix)
	for _, v := range []arrayView{pack, verify} {
		fmt.Fprintf(stdout, "%-14s%s\n", strings.ToUpper(v.Kind[:1])+v.Kind[1:]+" array:", describeArray(v))
	}
	if pack.ID == "" {
		fmt.Fprintf(stdout, "\nSubmit it with:  s3up-slurm submit -then-verify %s\n", p.Label)
		return nil
	}

	counts := map[string]map[string]int{kindPack: {}, kindVerify: {}}
	fmt.Fprintln(stdout)
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "Shard\tSize\tPack\tVerify")
	for _, sh := range shardStates(dir, p, pack, verify, tasks, acct) {
		counts[kindPack][summaryState(sh.Pack)]++
		if verify.ID != "" {
			counts[kindVerify][summaryState(sh.Verify)]++
		}
		fmt.Fprintf(tw, "%03d\t%s\t%s\t%s\n", sh.Number, ByteSize(sh.Bytes), sh.Pack.line(), sh.Verify.line())
	}
	tw.Flush()

	fmt.Fprintln(stdout)
	for _, v := range []arrayView{pack, verify} {
		if v.ID == "" {
			continue
		}
		fmt.Fprintf(stdout, "%-8s%s\n", strings.ToUpper(v.Kind[:1])+v.Kind[1:]+":", summarize(counts[v.Kind], len(p.Shards)))
	}
	if verify.ID == "" {
		fmt.Fprintf(stdout, "\nVerify it with:  s3up-slurm verify %s\n", p.Label)
	}
	for k := range rounds {
		rounds[k].fillGroups(p, tasks, acct)
		rounds[k].steps = steps
	}
	statusRounds(stdout, p, rounds)
	return nil
}

// packFailed reports whether a pack task ended in anything but success.
func packFailed(s taskState) bool {
	switch {
	case s.State == "", s.State == "PENDING", s.State == "RUNNING",
		strings.HasPrefix(s.State, "COMPLETED"):
		return false
	}
	return true
}

// describeArray is the header line for one array.
func describeArray(v arrayView) string {
	if v.ID == "" {
		return "not submitted"
	}
	s := v.ID
	if r := v.Record; r != nil {
		s += ", submitted " + r.Submitted.UTC().Format(time.RFC3339)
		switch {
		case len(r.Checks) > 0:
			s += ", checking " + shardList(r.Checks) + " only"
		case len(r.Shards) > 0:
			s += ", retrying shards " + joinInts(r.Shards, ", ")
		}
		if r.After != "" {
			s += ", chained to " + r.After
		}
	} else {
		s += ", submitted by hand (no record)"
	}
	if len(v.Earlier) > 0 {
		s += "; earlier: " + strings.Join(v.Earlier, ", ")
	}
	return s
}

// summaryState is the word a task is counted under.
func summaryState(s taskState) string {
	switch {
	case s.State != "":
		state, _, _ := strings.Cut(s.State, " ") // "CANCELLED by 123"
		return state
	case s.Log != "":
		return s.Log + " (log only)"
	case s.NoLog:
		return "never started"
	}
	return "unknown"
}

// summarize renders the counts in a fixed order, the states of finished
// work last.
func summarize(c map[string]int, total int) string {
	var keys []string
	for k := range c {
		keys = append(keys, k)
	}
	rank := map[string]int{"RUNNING": 0, "PENDING": 1, "COMPLETED": 2}
	slices.SortFunc(keys, func(a, b string) int {
		ra, oka := rank[a]
		rb, okb := rank[b]
		switch {
		case oka && okb:
			return ra - rb
		case oka:
			return -1
		case okb:
			return 1
		}
		return strings.Compare(a, b)
	})
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%d %s", c[k], k))
	}
	return fmt.Sprintf("%d shards: %s", total, strings.Join(parts, ", "))
}

// joinInts renders shard numbers.
func joinInts(ns []int, sep string) string {
	var parts []string
	for _, n := range ns {
		parts = append(parts, strconv.Itoa(n))
	}
	return strings.Join(parts, sep)
}

// noLog says whether a task's log file does not exist.  Any other error
// reading it says nothing either way.
func noLog(path string) bool {
	_, err := os.Stat(path)
	return errors.Is(err, fs.ErrNotExist)
}
