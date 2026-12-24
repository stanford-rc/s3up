package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// jobsFile records every array this tool has submitted for a session, one
// JSON object per line, appended and never rewritten.  It is what lets a
// second "submit" refuse, "verify" find the pack array to chain onto, and
// later list and clean tell what state a session is in without asking
// Slurm about every session on every call.
const jobsFile = "jobs.jsonl"

// The kinds of array a session submits.
const (
	kindPack   = "pack"
	kindVerify = "verify"
)

// A Submission is one sbatch this tool ran.
type Submission struct {
	Kind  string `json:"kind"`
	JobID string `json:"job_id"`
	// Cluster is set when sbatch --parsable reported one, on a
	// multi-cluster controller.
	Cluster   string    `json:"cluster,omitempty"`
	Submitted time.Time `json:"submitted"`
	// After is the pack job this array was chained to with aftercorr,
	// or empty if it was submitted to start straight away.
	After string `json:"after,omitempty"`
	// Sbatch is the full argument list, so a support ticket can see
	// exactly what was asked for, including anything passed after --.
	Sbatch []string `json:"sbatch"`
	// Shards lists the array's tasks when it was submitted for some
	// shards only, by "submit -retry"; empty means every shard.
	Shards []int `json:"shards,omitempty"`
	// Checks lists the shards a patch round's verify array checks, when
	// "verify -patch" submitted it for the shards whose patch packed
	// only; Shards then lists the array's tasks, which are groups.
	Checks []int `json:"checks,omitempty"`
	// Resume is set for a pack array submitted with S3UP_RESUME, whose
	// tasks keep the volumes an earlier attempt finished.
	Resume bool `json:"resume,omitempty"`
}

// LoadSubmissions reads a session's job records, oldest first.  A session
// that has never been submitted has none, which is not an error.
func LoadSubmissions(dir string) ([]Submission, error) {
	f, err := os.Open(filepath.Join(dir, jobsFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var subs []Submission
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var s Submission
		if err := json.Unmarshal(line, &s); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", filepath.Join(dir, jobsFile), n, err)
		}
		subs = append(subs, s)
	}
	return subs, sc.Err()
}

// Last returns the most recent submission of a kind, or nil.
func Last(subs []Submission, kind string) *Submission {
	for i := len(subs) - 1; i >= 0; i-- {
		if subs[i].Kind == kind {
			return &subs[i]
		}
	}
	return nil
}

// appendSubmission adds one record.  It is synced before returning because
// the record is the only thing standing between a second "submit" and an
// array whose every task fails on an occupied prefix.
func appendSubmission(dir string, s Submission) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, jobsFile), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// The Slurm commands, looked up on PATH so the tests can put stand-ins
// ahead of the real ones.
var (
	sbatchCommand = "sbatch"
	squeueCommand = "squeue"
)

// sbatch submits a job file from the session directory and returns the job
// ID and cluster that --parsable reports.  Running it from the session
// directory is what makes the job files' relative shards/ and logs/ paths
// resolve, because Slurm starts a job in the directory it was submitted
// from.
func sbatch(dir string, args []string, stderr io.Writer) (id, cluster string, err error) {
	var out, errOut bytes.Buffer
	cmd := exec.Command(sbatchCommand, args...)
	cmd.Dir = dir
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	runErr := cmd.Run()

	// sbatch prints warnings it still submits through, such as a
	// partition's default being applied; pass them on.
	if runErr == nil && errOut.Len() > 0 {
		stderr.Write(errOut.Bytes())
	}
	if runErr != nil {
		msg := strings.TrimSpace(errOut.String())
		if msg == "" {
			msg = strings.TrimSpace(out.String())
		}
		return "", "", fmt.Errorf("sbatch %s: %v: %s", strings.Join(args, " "), runErr, msg)
	}

	id, cluster, ok := parseParsable(out.String())
	if !ok {
		// It exited 0, so something may well have been submitted.
		// Saying so matters more than the parse failure: the record
		// that would stop a second submit is not going to be written.
		return "", "", fmt.Errorf(
			"sbatch exited 0 but printed %q, not a job ID; check squeue --me "+
				"before submitting again, because nothing was recorded",
			strings.TrimSpace(out.String()))
	}
	return id, cluster, nil
}

// parseParsable reads sbatch --parsable output: "jobid" or
// "jobid;cluster" on the last non-empty line.
func parseParsable(out string) (id, cluster string, ok bool) {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	last := strings.TrimSpace(lines[len(lines)-1])
	id, cluster, _ = strings.Cut(last, ";")
	if id == "" {
		return "", "", false
	}
	for _, r := range id {
		if r < '0' || r > '9' {
			return "", "", false
		}
	}
	return id, cluster, true
}

// A queue is the caller's jobs as squeue reports them: base job IDs, and
// the base job ID of each job name.  An array shows as one base ID however
// its tasks are split up.
type queue struct {
	ids   map[string]bool
	names map[string]string
}

// Has reports whether any task of the job is still pending or running.
func (q queue) Has(id string) bool { return q.ids[id] }

// Named returns the base job ID of a queued job with this name, or "".
func (q queue) Named(name string) string { return q.names[name] }

// myQueue lists the caller's jobs.  It asks for all of them rather than
// for one job ID, because squeue -j fails outright on an ID the controller
// has already forgotten, and that failure looks the same as squeue being
// broken.
func myQueue() (queue, error) {
	var out, errOut bytes.Buffer
	cmd := exec.Command(squeueCommand, "--me", "--noheader", "--format=%F|%j")
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return queue{}, fmt.Errorf("squeue: %v: %s", err, strings.TrimSpace(errOut.String()))
	}

	q := queue{ids: map[string]bool{}, names: map[string]string{}}
	for _, line := range strings.Split(out.String(), "\n") {
		id, name, ok := strings.Cut(strings.TrimSpace(line), "|")
		if !ok || id == "" {
			continue
		}
		q.ids[id] = true
		q.names[name] = id
	}
	return q, nil
}

// packJobName and verifyJobName are the --job-name lines the templates
// write.  The queue is searched by them to catch an array submitted with
// submit.sh or verify.sh, which leaves no record here.
func packJobName(p *Plan) string   { return "s3up-pack:" + p.Label }
func verifyJobName(p *Plan) string { return "s3up-verify:" + p.Label }
