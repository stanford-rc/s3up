package main

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// statusSession preps a two-shard session and returns its directory, root
// and label.
func statusSession(t *testing.T) (string, string, string) {
	t.Helper()
	dir, code, stderr := prepRunTo(t, s3fake.New(t, "b"), "b/packs/", "-shard-size", "1500")
	if code != 0 {
		t.Fatalf("prep: exit %d: %s", code, stderr)
	}
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Shards) != 2 {
		t.Fatalf("%d shards, want 2", len(p.Shards))
	}
	return dir, filepath.Dir(dir), p.Label
}

func writeLog(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, logsDir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, logsDir, name), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func record(t *testing.T, dir string, s Submission) {
	t.Helper()
	if err := appendSubmission(dir, s); err != nil {
		t.Fatal(err)
	}
}

// row returns the table line for a shard, with runs of spaces collapsed.
func row(t *testing.T, out string, shard string) string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, shard+" ") {
			return regexp.MustCompile(` {2,}`).ReplaceAllString(line, " | ")
		}
	}
	t.Fatalf("no row for shard %s in:\n%s", shard, out)
	return ""
}

func mustContain(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Errorf("missing %q in:\n%s", w, got)
		}
	}
}

func TestStatusNotSubmitted(t *testing.T) {
	newFakeSlurm(t)
	_, root, label := statusSession(t)

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "Pack array:   not submitted", "Submit it with:  s3up-slurm submit -then-verify "+label)
	if strings.Contains(stdout, "Shard") {
		t.Errorf("a table for a session with nothing submitted:\n%s", stdout)
	}
}

// TestStatus covers each source a task's state can come from: squeue
// while it is queued or running, sacct once it has finished, and the log
// for what Slurm's state leaves out.
func TestStatus(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	at := time.Date(2026, 12, 19, 0, 34, 21, 0, time.UTC)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	record(t, dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: at.Add(2 * time.Second), After: "1000"})

	// Shard 1 has packed and its verify is running; shard 2's pack
	// failed on unreadable inputs and its verify was cancelled for it.
	slurm.write("tasks",
		"1001|1|s3up-verify:"+label+"|RUNNING|None|2026-12-19T05:22:00|1:20|node01",
		"999|1|someone-else|PENDING|Priority|N/A|0:00|")
	// As Sherlock's sacct reported them for mixed-sizes-7: a cancelled
	// task carries no reason, and a finished one keeps "Dependency".
	slurm.write("sacct.out",
		"1000_1|COMPLETED|0:0|00:05:12|None",
		"1000_2|FAILED|1:0|00:01:00|None",
		"1001_1|RUNNING|0:0|00:01:20|Dependency",
		"1001_2|CANCELLED|0:0|00:00:00|None",
		"1001_[3-4]|PENDING|0:0|00:00:00|Dependency")
	writeLog(t, dir, "pack-1000_1.out", "2026/12/19 05:22:08 pack run b/packs/shard-001/ complete: 1 volumes, 1 members, 0 skipped, 0 tombstones\n]\n")
	writeLog(t, dir, "pack-1000_2.out", "2026/12/19 05:21:49 pack run b/packs/shard-002/ is complete, but some inputs could not be read; see the skipped records in its manifest\n]\n")

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if stderr != "" {
		t.Errorf("stderr: %s", stderr)
	}
	mustContain(t, stdout,
		"Session:      "+label,
		"Run prefix:   s3://b/packs/",
		"Pack array:   1000, submitted 2026-12-19T00:34:21Z\n",
		"Verify array: 1001, submitted 2026-12-19T00:34:23Z, chained to 1000\n",
		"Pack:   2 shards: 1 COMPLETED, 1 FAILED",
		"Verify: 2 shards: 1 RUNNING, 1 CANCELLED",
	)
	// squeue wins over sacct for a task that is still running.
	if r := row(t, stdout, "001"); !strings.Contains(r, "| COMPLETED 00:05:12 | RUNNING 1:20 node01") {
		t.Errorf("shard 1: %q", r)
	}
	r := row(t, stdout, "002")
	if !strings.Contains(r, "FAILED exit 1:0 00:01:00 [packed, skipped inputs]") {
		t.Errorf("shard 2 pack: %q", r)
	}
	if !strings.HasSuffix(r, "| CANCELLED (pack task failed)") {
		t.Errorf("shard 2 verify: %q", r)
	}
	if strings.Contains(stdout, "999") || strings.Contains(stdout, "Verify it with") {
		t.Errorf("unexpected output:\n%s", stdout)
	}

	b, err := os.ReadFile(filepath.Join(slurm.dir, "sacct.log"))
	if err != nil || !strings.Contains(string(b), "--jobs=1000,1001") {
		t.Errorf("sacct called with %q (%v)", b, err)
	}
}

// TestStatusFinishedReason checks that the reason sacct keeps after a task
// has run is not shown, and that a cancellation is put down to the pack
// task only when the verify was chained to it and that task failed.
func TestStatusFinishedReason(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
	record(t, dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: time.Now(), After: "1000"})
	slurm.write("sacct.out",
		"1000_1|COMPLETED|0:0|00:10:39|None",
		"1000_2|COMPLETED|0:0|00:01:42|None",
		"1001_1|COMPLETED|0:0|00:06:37|Dependency",
		"1001_2|CANCELLED by 12345|0:0|00:00:00|None")

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if r := row(t, stdout, "001"); !strings.HasSuffix(r, "| COMPLETED 00:06:37") {
		t.Errorf("shard 1: %q", r)
	}
	// Cancelled by hand: its pack task succeeded.
	if r := row(t, stdout, "002"); !strings.HasSuffix(r, "| CANCELLED by 12345") {
		t.Errorf("shard 2: %q", r)
	}
}

// TestStatusUnchainedCancel checks that a verify submitted to start
// straight away, and cancelled, is not put down to a failed pack task.
func TestStatusUnchainedCancel(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
	record(t, dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: time.Now()})
	slurm.write("sacct.out",
		"1000_1|FAILED|1:0|00:01:00|None",
		"1001_1|CANCELLED|0:0|00:00:00|None")

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if r := row(t, stdout, "001"); !strings.HasSuffix(r, "| CANCELLED") {
		t.Errorf("shard 1: %q", r)
	}
}

func TestStatusPending(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
	slurm.write("tasks",
		"1000|1|s3up-pack:"+label+"|PENDING|Priority|2026-12-19T03:00:00|0:00|",
		"1000|2|s3up-pack:"+label+"|PENDING|Resources|N/A|0:00|")

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if r := row(t, stdout, "001"); !strings.Contains(r, "PENDING (Priority) est. start 2026-12-19T03:00:00 | -") {
		t.Errorf("shard 1: %q", r)
	}
	if r := row(t, stdout, "002"); !strings.HasSuffix(r, "PENDING (Resources) | -") {
		t.Errorf("shard 2: %q", r)
	}
	mustContain(t, stdout, "Verify array: not submitted", "Pack:   2 shards: 2 PENDING",
		"Verify it with:  s3up-slurm verify "+label)
}

// TestStatusByHand checks arrays that left no record: found by job name
// while queued, and by their log files once they have gone.
func TestStatusByHand(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	slurm.write("tasks", "2001|1|s3up-verify:"+label+"|PENDING|Priority|N/A|0:00|")
	writeLog(t, dir, "pack-2000_1.out", "pack run b/packs/shard-001/ complete: 1 volumes\n")
	writeLog(t, dir, "pack-2000_2.out", "pack run b/packs/shard-002/ complete: 1 volumes\n")

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout,
		"Pack array:   2000, submitted by hand (no record)",
		"Verify array: 2001, submitted by hand (no record)",
	)
	// sacct has nothing, as for a job it has aged out: the log stands in.
	if r := row(t, stdout, "002"); !strings.Contains(r, "packed (log only)") {
		t.Errorf("shard 2: %q", r)
	}
}

// TestStatusNewestArray checks that a session that has had more than one
// array of a kind reports on the newest, and names the others.
func TestStatusNewestArray(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
	record(t, dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: time.Now(), After: "1000"})
	writeLog(t, dir, "verify-999_1.out", "verified 1 members in 1 volumes\n")
	record(t, dir, Submission{Kind: kindVerify, JobID: "10002", Submitted: time.Now()})
	slurm.write("sacct.out", "10002_1|COMPLETED|0:0|00:00:30|None", "1001_1|FAILED|1:0|00:00:30|None")

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	// Numerically newest, not the last in text order.
	mustContain(t, stdout, "Verify array: 10002, submitted", "; earlier: 1001, 999")
	if r := row(t, stdout, "001"); !strings.HasSuffix(r, "| COMPLETED 00:00:30") {
		t.Errorf("shard 1: %q", r)
	}
}

func TestStatusSlurmFailures(t *testing.T) {
	t.Run("sacct", func(t *testing.T) {
		slurm := newFakeSlurm(t)
		dir, root, label := statusSession(t)
		record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
		writeLog(t, dir, "pack-1000_1.out", "pack run b/packs/shard-001/ is incomplete: no manifest was written\n")
		slurm.write("sacct.out", "1000_1|COMPLETED|0:0|00:00:30|None")
		t.Setenv("FAKE_SACCT_EXIT", "1")

		code, stdout, stderr := runCmd("status", "-session-root", root, label)
		if code != 0 {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
		mustContain(t, stderr, "warning: sacct:", "shown from their logs")
		if r := row(t, stdout, "001"); !strings.Contains(r, "pack incomplete (log only)") {
			t.Errorf("shard 1: %q", r)
		}
	})
	t.Run("squeue", func(t *testing.T) {
		newFakeSlurm(t)
		dir, root, label := statusSession(t)
		record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
		t.Setenv("FAKE_SQUEUE_EXIT", "1")

		code, stdout, stderr := runCmd("status", "-session-root", root, label)
		if code != 1 || !strings.Contains(stderr, "squeue") || strings.Contains(stdout, "Shard") {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
	})
	t.Run("stray argument", func(t *testing.T) {
		newFakeSlurm(t)
		_, root, label := statusSession(t)
		if code, _, _ := runCmd("status", "-session-root", root, label, "extra"); code != 2 {
			t.Fatalf("exit %d, want 2", code)
		}
	})
}

// A task its array covers that neither squeue nor sacct knows and that has
// no log never started: Slurm opens the log as a task starts.
func TestStatusNeverStarted(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now().UTC()})
	slurm.write("sacct.out", "1000_1|CANCELLED by 5|0:15|00:01:00|None")
	writeLog(t, dir, "pack-1000_1.out", "slurmstepd: *** JOB 1000 CANCELLED ***\n")

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if r := row(t, stdout, "002"); !strings.Contains(r, "| never started |") {
		t.Errorf("shard 2: %q", r)
	}
	if r := row(t, stdout, "001"); strings.Contains(r, "never started") {
		t.Errorf("shard 1, which has a log: %q", r)
	}
	mustContain(t, stdout, "Pack:   2 shards: 1 CANCELLED, 1 never started")

	// the same task with a log, sacct having forgotten it, is not
	writeLog(t, dir, "pack-1000_2.out", "")
	_, stdout, _ = runCmd("status", "-session-root", root, label)
	if strings.Contains(stdout, "never started") {
		t.Errorf("a task with a log:\n%s", stdout)
	}
}

// stepAccounting reads sacct's step rows as Sherlock printed them for a
// patch round cancelled during its second shard, and a later round: the
// allocation, batch and extern rows are left out.
func TestStepAccountingSherlock(t *testing.T) {
	slurm := newFakeSlurm(t)
	slurm.write("sacct-steps.out",
		"56668317_1|s3up-patch:a.20261222-015950Z:1|CANCELLED by 32614|0:0|00:00:12",
		"56668317_1.batch|batch|CANCELLED|0:15|00:00:17",
		"56668317_1.extern|extern|COMPLETED|0:0|00:00:19",
		"56668317_1.0|shard-001|COMPLETED|0:0|00:00:03",
		"56668317_1.1|shard-002|FAILED|1:0|00:00:05",
		"56668321_1|s3up-patch-verify:a.20261222-015950Z:1|CANCELLED by 32614|0:0|00:00:00",
		"56668949_1|s3up-patch:a.20261222-015950Z:2|COMPLETED|0:0|00:01:30",
		"56668949_1.batch|batch|COMPLETED|0:0|00:01:30",
		"56668949_1.extern|extern|COMPLETED|0:0|00:01:30",
		"56668949_1.0|shard-002|COMPLETED|0:0|00:01:20",
		"56668949_1.1|shard-003|COMPLETED|0:0|00:00:03",
		"56669991_1.0|shard-001|COMPLETED|0:0|00:00:01")
	got, err := stepAccounting([]string{"56668317", "56668321", "56668949", "56669991"})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]map[string]map[string]taskState{
		"56668317": {"1": {
			"shard-001": {State: "COMPLETED", Exit: "0:0", Elapsed: "00:00:03"},
			"shard-002": {State: "FAILED", Exit: "1:0", Elapsed: "00:00:05"},
		}},
		"56668949": {"1": {
			"shard-002": {State: "COMPLETED", Exit: "0:0", Elapsed: "00:01:20"},
			"shard-003": {State: "COMPLETED", Exit: "0:0", Elapsed: "00:00:03"},
		}},
		"56669991": {"1": {
			"shard-001": {State: "COMPLETED", Exit: "0:0", Elapsed: "00:00:01"},
		}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v\nwant %+v", got, want)
	}
}
