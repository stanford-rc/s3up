package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseAge(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"30d": 30 * 24 * time.Hour,
		"2w":  14 * 24 * time.Hour,
		"12h": 12 * time.Hour,
		"0d":  0,
		"90m": 90 * time.Minute,
	} {
		if got, err := parseAge(in); err != nil || got != want {
			t.Errorf("%q: %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "d", "-1d", "1.5d", "soon", "-3h"} {
		if _, err := parseAge(in); err == nil {
			t.Errorf("%q accepted", in)
		}
	}
}

// cleanFixture preps three sessions: 0 never submitted, 1 whose pack
// failed on one shard, 2 packed and verified.  It returns the root, the
// labels and a function giving a session's directory.
func cleanFixture(t *testing.T) (*fakeSlurm, string, []string, func(int) string) {
	t.Helper()
	slurm := newFakeSlurm(t)
	root, labels := listSessions(t)
	dir := func(i int) string { return filepath.Join(root, labels[i]) }

	record(t, dir(1), Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
	writeLog(t, dir(1), "pack-1000_1.out", "pack run b/two/ complete: 1 volumes\n")
	writeLog(t, dir(1), "pack-1000_2.out", "pack run b/two/ is complete, but some inputs could not be read\n")

	record(t, dir(2), Submission{Kind: kindPack, JobID: "900", Submitted: time.Now()})
	record(t, dir(2), Submission{Kind: kindVerify, JobID: "901", Submitted: time.Now(), After: "900"})
	for n := 1; n <= 2; n++ {
		writeLog(t, dir(2), sprintf("pack-900_%d.out", n), "pack run b/three/ complete: 1 volumes\n")
		writeLog(t, dir(2), sprintf("verify-901_%d.out", n), "verified 1 members in 1 volumes\n")
	}
	return slurm, root, labels, dir
}

func exists(t *testing.T, dir string) bool {
	t.Helper()
	_, err := os.Stat(dir)
	return err == nil
}

func TestCleanNamed(t *testing.T) {
	_, root, labels, dir := cleanFixture(t)

	// The never-submitted session goes; the failed one stays, and so does
	// the verified one, which is for close.
	code, stdout, stderr := runCmd("clean", "-session-root", root, labels[0], labels[1], labels[2])
	if code != 1 {
		t.Fatalf("exit %d, want 1: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout,
		"removed  "+labels[0]+" (prepped)",
		"kept     "+labels[1]+": pack failed (1 of 2 shards); -force to remove it anyway",
		"kept     "+labels[2]+": verified; close it, or -force to remove it with no record kept",
	)
	if exists(t, dir(0)) || !exists(t, dir(1)) || !exists(t, dir(2)) {
		t.Fatalf("after clean: %v %v %v", exists(t, dir(0)), exists(t, dir(1)), exists(t, dir(2)))
	}

	code, stdout, stderr = runCmd("clean", "-session-root", root, "-force", labels[1], labels[2])
	if code != 0 || exists(t, dir(1)) || exists(t, dir(2)) {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "removed  "+labels[1]+" (pack failed (1 of 2 shards))", "removed  "+labels[2]+" (verified)")
}

// TestCleanQueued checks that nothing still in the queue is removed, even
// with -force: by job ID, an earlier array's ID, or, for an array submitted
// by hand that has written no log yet, by job name.
func TestCleanQueued(t *testing.T) {
	for _, tc := range []struct {
		name string
		task func(labels []string) string
		prep func(t *testing.T, dir func(int) string)
	}{
		{"by job id", func([]string) string { return "1000|2|whatever|RUNNING|None|N/A|1:00|n1" }, nil},
		{"earlier array", func([]string) string { return "777|1|whatever|PENDING|Priority|N/A|0:00|" },
			func(t *testing.T, dir func(int) string) {
				writeLog(t, dir(1), "pack-777_1.out", "")
			}},
		{"by name", func(l []string) string { return "5000|1|s3up-verify:" + l[1] + "|PENDING|Priority|N/A|0:00|" }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slurm, root, labels, dir := cleanFixture(t)
			if tc.prep != nil {
				tc.prep(t, dir)
			}
			slurm.write("tasks", tc.task(labels))
			code, stdout, stderr := runCmd("clean", "-session-root", root, "-force", labels[1])
			if code != 1 || !exists(t, dir(1)) {
				t.Fatalf("exit %d: %s%s", code, stdout, stderr)
			}
			mustContain(t, stdout, "kept     "+labels[1]+": jobs are still queued or running; scancel them first")
		})
	}
}

func TestCleanRefuses(t *testing.T) {
	t.Run("unknown label", func(t *testing.T) {
		_, root, labels, dir := cleanFixture(t)
		code, stdout, stderr := runCmd("clean", "-session-root", root, labels[0], "nope.20260101-000000")
		if code != 1 || !exists(t, dir(0)) || !strings.Contains(stderr, "nothing removed") {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
	})
	t.Run("path", func(t *testing.T) {
		_, root, _, dir := cleanFixture(t)
		code, stdout, stderr := runCmd("clean", "-session-root", root, dir(0))
		if code != 1 || !exists(t, dir(0)) || !strings.Contains(stderr, "not paths") {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
	})
	t.Run("squeue broken", func(t *testing.T) {
		_, root, labels, dir := cleanFixture(t)
		t.Setenv("FAKE_SQUEUE_EXIT", "1")
		code, stdout, stderr := runCmd("clean", "-session-root", root, labels[0])
		if code != 1 || !exists(t, dir(0)) || !strings.Contains(stderr, "nothing was removed") {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
	})
	t.Run("no selection", func(t *testing.T) {
		_, root, _, _ := cleanFixture(t)
		if code, _, _ := runCmd("clean", "-session-root", root); code != 2 {
			t.Fatalf("exit %d, want 2", code)
		}
	})
	t.Run("bad age", func(t *testing.T) {
		_, root, _, _ := cleanFixture(t)
		if code, _, stderr := runCmd("clean", "-session-root", root, "-older-than", "soon"); code != 1 || !strings.Contains(stderr, "-older-than") {
			t.Fatalf("exit %d: %s", code, stderr)
		}
	})
}

func TestCleanOlderThan(t *testing.T) {
	_, root, labels, dir := cleanFixture(t)
	// Session 0 was prepped 40 days ago, as far as its plan says.
	p, err := LoadPlan(dir(0))
	if err != nil {
		t.Fatal(err)
	}
	p.Created = time.Now().Add(-40 * 24 * time.Hour)
	if err := p.Save(); err != nil {
		t.Fatal(err)
	}

	// A dry run says what would go and removes nothing.
	code, stdout, stderr := runCmd("clean", "-session-root", root, "-n", "-older-than", "30d")
	if code != 0 || strings.TrimSpace(stdout) != "would remove "+labels[0]+" (prepped)" || !exists(t, dir(0)) {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}

	// A named session inside the window is kept, and says why.
	code, stdout, stderr = runCmd("clean", "-session-root", root, "-older-than", "30d", labels[0], labels[2])
	if code != 1 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "removed  "+labels[0]+" (prepped)", "kept     "+labels[2]+": prepped ", "within -older-than 30d")
	if exists(t, dir(0)) || !exists(t, dir(2)) {
		t.Errorf("after clean: %v %v", exists(t, dir(0)), exists(t, dir(2)))
	}
}
