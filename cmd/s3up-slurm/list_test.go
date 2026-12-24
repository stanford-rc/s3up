package main

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

func TestSessionStage(t *testing.T) {
	done := taskState{State: "COMPLETED"}
	failed := taskState{State: "FAILED", Exit: "1:0"}
	queued := taskState{State: "PENDING"}
	running := taskState{State: "RUNNING"}
	cancelled := taskState{State: "CANCELLED by 0"}
	packedLog := taskState{Log: "packed"}
	skippedLog := taskState{Log: "packed, skipped inputs"}
	verifiedLog := taskState{Log: "verified"}
	none := taskState{}

	pack := arrayView{Kind: kindPack, ID: "1"}
	verify := arrayView{Kind: kindVerify, ID: "2"}
	shards := func(pairs ...taskState) []shardState {
		var out []shardState
		for i := 0; i < len(pairs); i += 2 {
			out = append(out, shardState{Number: i/2 + 1, Pack: pairs[i], Verify: pairs[i+1]})
		}
		return out
	}

	for _, tc := range []struct {
		name         string
		pack, verify arrayView
		shards       []shardState
		want         string
	}{
		{"nothing submitted", arrayView{}, arrayView{}, shards(none, none), "prepped"},
		{"all waiting", pack, verify, shards(queued, queued, queued, queued), "pack queued"},
		{"some packing", pack, verify, shards(done, running, queued, queued), "packing (1 of 2 done)"},
		{"packing with a failure", pack, verify, shards(failed, cancelled, running, queued), "packing (0 of 2 done, 1 failed)"},
		{"packing with a cancel", pack, verify, shards(cancelled, cancelled, running, queued), "packing (0 of 2 done, 1 cancelled)"},
		{"pack failed", pack, verify, shards(done, done, failed, cancelled), "pack failed (1 of 2 shards)"},
		{"pack failed and cancelled", pack, verify, shards(failed, cancelled, cancelled, cancelled), "pack failed (1 of 2 shards, 1 cancelled)"},
		// Cancelled before it ran, as on a refused -then-verify.
		{"pack cancelled", pack, arrayView{}, shards(cancelled, none, taskState{State: "CANCELLED"}, none), "pack cancelled (2 of 2 shards)"},
		{"verify cancelled", pack, verify, shards(done, cancelled, done, done), "verify cancelled (1 of 2 shards)"},
		{"pack failed by log", pack, arrayView{}, shards(packedLog, none, skippedLog, none), "pack failed (1 of 2 shards)"},
		{"pack forgotten", pack, verify, shards(done, done, none, none), "pack unknown (1 of 2 shards)"},
		{"packed, no verify", pack, arrayView{}, shards(done, none, packedLog, none), "packed, not verified"},
		{"verify waiting", pack, verify, shards(done, queued, done, queued), "verify queued"},
		{"verifying", pack, verify, shards(done, done, done, running), "verifying (1 of 2 done)"},
		{"verify failed", pack, verify, shards(done, done, done, failed), "verify failed (1 of 2 shards)"},
		{"verify ended with no line", pack, verify, shards(done, done, done, taskState{Log: "no verified line"}), "verify failed (1 of 2 shards)"},
		{"verified", pack, verify, shards(done, done, packedLog, verifiedLog), "verified"},
		// A pack task that skipped inputs succeeds; the count rides along
		// to the stages where every shard has packed.
		{"verified with skips", pack, verify, shards(taskState{State: "COMPLETED", Skipped: 3}, done, done, done), "verified, 3 skipped"},
		{"packed with skips by log", pack, arrayView{}, shards(taskState{State: "COMPLETED", Skipped: 3}, none,
			taskState{Log: "packed, skipped inputs", Skipped: 2}, none), "packed, not verified, 5 skipped"},
		{"skips while verifying", pack, verify, shards(taskState{State: "COMPLETED", Skipped: 3}, running, done, done), "verifying (1 of 2 done)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sessionStage(tc.pack, tc.verify, tc.shards); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// listSessions preps three two-shard sessions under one root and returns
// the root and their labels in the order they were prepped.
func listSessions(t *testing.T) (string, []string) {
	t.Helper()
	f := s3fake.New(t, "b")
	fakeEnv(t, f)
	root := t.TempDir()
	var labels []string
	for _, name := range []string{"one", "two", "three"} {
		src := filepath.Join(t.TempDir(), "data")
		for file, size := range map[string]int{"a.dat": 1000, "b.dat": 2000} {
			if err := os.MkdirAll(src, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(src, file), bytes.Repeat([]byte("x"), size), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		code, stdout, stderr := runCmd("prep", "-session-root", root, "-partition", "normal", "-shard-size", "1500", src, "b/"+name+"/")
		if code != 0 {
			t.Fatalf("prep %s: exit %d: %s%s", name, code, stdout, stderr)
		}
		dirs, _ := filepath.Glob(filepath.Join(root, "*"))
		labels = append(labels, filepath.Base(dirs[len(dirs)-1]))
	}
	return root, labels
}

func TestList(t *testing.T) {
	slurm := newFakeSlurm(t)
	root, labels := listSessions(t)
	// Same source name, same second or the next: the labels must still
	// list in the order they were prepped.
	for i := 1; i < len(labels); i++ {
		if labels[i] <= labels[i-1] {
			t.Fatalf("labels %q do not sort in prep order", labels)
		}
	}
	dir := func(i int) string { return filepath.Join(root, labels[i]) }

	// Session 0 is prepped only.  Session 1 is packing: shard 1 done,
	// shard 2 running.  Session 2 packed and verified, as far as its
	// logs say, sacct having forgotten it.
	record(t, dir(1), Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
	record(t, dir(1), Submission{Kind: kindVerify, JobID: "1001", Submitted: time.Now(), After: "1000"})
	record(t, dir(2), Submission{Kind: kindPack, JobID: "900", Submitted: time.Now()})
	record(t, dir(2), Submission{Kind: kindVerify, JobID: "901", Submitted: time.Now(), After: "900"})
	for n := 1; n <= 2; n++ {
		writeLog(t, dir(2), sprintf("pack-900_%d.out", n), "pack run b/three/ complete: 1 volumes\n")
		writeLog(t, dir(2), sprintf("verify-901_%d.out", n), "verified 1 members in 1 volumes\n")
	}
	slurm.write("tasks",
		"1000|2|s3up-pack:"+labels[1]+"|RUNNING|None|N/A|1:00|n1",
		"1001|2|s3up-verify:"+labels[1]+"|PENDING|Dependency|N/A|0:00|")
	slurm.write("sacct.out",
		"1000_1|COMPLETED|0:0|00:01:00|None",
		"1001_1|RUNNING|0:0|00:00:10|Dependency")

	code, stdout, stderr := runCmd("list", "-session-root", root)
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 4 || !strings.HasPrefix(lines[0], "Label") {
		t.Fatalf("listing:\n%s", stdout)
	}
	for i, want := range []string{"prepped", "packing (1 of 2 done)", "verified"} {
		line := lines[i+1]
		if !strings.HasPrefix(line, labels[i]+" ") || !strings.Contains(line, "  "+want+"  ") {
			t.Errorf("row %d: %q, want %s with %q", i, line, labels[i], want)
		}
	}
	mustContain(t, lines[1], "s3://b/one/")

	// One squeue and one sacct for the whole listing.
	for _, name := range []string{"squeue.log", "sacct.log"} {
		b, err := os.ReadFile(filepath.Join(slurm.dir, name))
		if err != nil || strings.Count(string(b), "\n") != 1 {
			t.Errorf("%s: %q (%v), want one call", name, b, err)
		}
	}
	b, _ := os.ReadFile(filepath.Join(slurm.dir, "sacct.log"))
	mustContain(t, string(b), "--jobs=1000,1001,900,901")
}

// TestListNothingSubmitted checks that a listing of sessions that have
// never been submitted asks Slurm nothing.
func TestListNothingSubmitted(t *testing.T) {
	slurm := newFakeSlurm(t)
	root, labels := listSessions(t)
	code, stdout, stderr := runCmd("list", "-session-root", root)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if strings.Count(stdout, "  prepped  ") != len(labels) {
		t.Errorf("listing:\n%s", stdout)
	}
	for _, name := range []string{"squeue.log", "sacct.log"} {
		if _, err := os.Stat(filepath.Join(slurm.dir, name)); err == nil {
			t.Errorf("%s was called", strings.TrimSuffix(name, ".log"))
		}
	}
}

// TestListByHand checks a session submitted with submit.sh, which leaves
// no record: its logs are enough for list to ask Slurm about it.
func TestListByHand(t *testing.T) {
	slurm := newFakeSlurm(t)
	root, labels := listSessions(t)
	writeLog(t, filepath.Join(root, labels[0]), "pack-1000_1.out", "pack run b/one/ complete: 1 volumes\n")
	slurm.write("tasks", "1000|2|s3up-pack:"+labels[0]+"|RUNNING|None|N/A|1:00|n1")

	code, stdout, stderr := runCmd("list", "-session-root", root)
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if !regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(labels[0]) + ` +packing \(1 of 2 done\)  `).MatchString(stdout) {
		t.Errorf("listing:\n%s", stdout)
	}
}

// TestListCancelledRange checks that tasks cancelled before they started,
// which sacct reports as one record for the range, count as cancelled, not
// as tasks Slurm says nothing about.
func TestListCancelledRange(t *testing.T) {
	slurm := newFakeSlurm(t)
	root, labels := listSessions(t)
	d := filepath.Join(root, labels[0])
	record(t, d, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
	slurm.write("sacct.out",
		"1000_1|CANCELLED by 5|0:15|00:20:00|None",
		"1000_[2-2%2]|CANCELLED by 5|0:0|00:00:00|None")
	code, stdout, stderr := runCmd("list", "-session-root", root)
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if !regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(labels[0]) + ` +pack cancelled \(2 of 2 shards\)  `).MatchString(stdout) {
		t.Errorf("listing:\n%s", stdout)
	}

	// a pending range is squeue's to report, not sacct's
	slurm.write("sacct.out",
		"1000_1|CANCELLED by 5|0:15|00:20:00|None",
		"1000_[2]|PENDING|0:0|00:00:00|None")
	code, stdout, stderr = runCmd("list", "-session-root", root)
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if !regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(labels[0]) + ` +pack cancelled \(1 of 2 shards\)  `).MatchString(stdout) {
		t.Errorf("listing with a pending range:\n%s", stdout)
	}
}

func TestExpandRange(t *testing.T) {
	for in, want := range map[string]string{
		"[2-5]":        "2 3 4 5",
		"[1,3,7-9%4]":  "1 3 7 8 9",
		"[4]":          "4",
		"4":            "",
		"[5-2]":        "",
		"[a-b]":        "",
		"[1-2":         "",
		"[+1-2]":       "",
		"[1-99999999]": "",
	} {
		if got := strings.Join(expandRange(in), " "); got != want {
			t.Errorf("expandRange(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestListSlurmFailures checks that list still lists when Slurm cannot be
// asked, as on a machine without it, and says so.
func TestListSlurmFailures(t *testing.T) {
	slurm := newFakeSlurm(t)
	root, labels := listSessions(t)
	d := filepath.Join(root, labels[0])
	record(t, d, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
	writeLog(t, d, "pack-1000_1.out", "pack run b/one/ complete: 1 volumes\n")
	writeLog(t, d, "pack-1000_2.out", "pack run b/one/ complete: 1 volumes\n")
	slurm.write("sacct.out", "1000_1|FAILED|1:0|00:01:00|None")
	t.Setenv("FAKE_SQUEUE_EXIT", "1")
	t.Setenv("FAKE_SACCT_EXIT", "1")

	code, stdout, stderr := runCmd("list", "-session-root", root)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stderr, "warning: squeue:", "warning: sacct:")
	if !strings.Contains(stdout, "  packed, not verified  ") || strings.Count(stdout, "  prepped  ") != 2 {
		t.Errorf("listing:\n%s", stdout)
	}
}

func TestListEmptyAndUsage(t *testing.T) {
	newFakeSlurm(t)
	root := t.TempDir()
	if code, stdout, _ := runCmd("list", "-session-root", root); code != 0 || !strings.Contains(stdout, "no sessions under") {
		t.Errorf("exit %d: %s", code, stdout)
	}
	if code, _, _ := runCmd("list", "-session-root", root, "extra"); code != 2 {
		t.Errorf("exit %d, want 2", code)
	}
}
