package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// The closing line's skip count, and the legacy line that has none.
func TestLogVerdictSkips(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		line    string
		verdict string
		skipped int
	}{
		{"pack run b/p/ complete: 1 volumes, 4 members, 0 skipped, 0 tombstones", "packed", 0},
		{"pack run b/p/ complete: 1 volumes, 4 members, 2 skipped (2 missing), 0 tombstones", "packed", 2},
		{"pack run b/p/ is complete, but some inputs could not be read: 1 volumes, 3 members, " +
			"12 skipped (1 error, 11 changed), 0 tombstones; see the skipped records in its manifest",
			"packed, skipped inputs", 12},
		// an s3up from before the counts, which exited 1
		{"pack run b/p/ is complete, but some inputs could not be read; see the skipped records in its manifest",
			"packed, skipped inputs", 0},
		{"pack run b/p/ is incomplete: no manifest was written", "pack incomplete", 0},
	} {
		path := filepath.Join(dir, "log")
		if err := os.WriteFile(path, []byte("2026/12/19 05:22:08 "+tc.line+"\n]\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		verdict, skipped := logVerdict(path, kindPack)
		if verdict != tc.verdict || skipped != tc.skipped {
			t.Errorf("%q: got %q, %d; want %q, %d", tc.line, verdict, skipped, tc.verdict, tc.skipped)
		}
	}
	// only a counted skip line is a finished pack: the legacy one exited 1
	if classify(taskState{Log: "packed, skipped inputs"}, kindPack) != outcomeFailed ||
		classify(taskState{Log: "packed, skipped inputs", Skipped: 1}, kindPack) != outcomeDone {
		t.Error("a skip line is classified by whether it carries a count")
	}
}

// status shows each shard's skip count, and list the session's.
func TestStatusAndListShowSkips(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	at := time.Date(2026, 12, 19, 0, 34, 21, 0, time.UTC)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	record(t, dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: at, After: "1000"})
	slurm.write("sacct.out",
		"1000_1|COMPLETED|0:0|00:05:12|None",
		"1000_2|COMPLETED|0:0|00:01:00|None",
		"1001_1|COMPLETED|0:0|00:00:40|Dependency",
		"1001_2|COMPLETED|0:0|00:00:30|Dependency")
	writeLog(t, dir, "pack-1000_1.out", "pack run b/packs/shard-001/ is complete, but some inputs could not be read: "+
		"1 volumes, 1 members, 1 skipped (1 error), 0 tombstones; see the skipped records in its manifest\n")
	writeLog(t, dir, "pack-1000_2.out", "pack run b/packs/shard-002/ complete: 1 volumes, 1 members, 2 skipped (2 missing), 0 tombstones\n")
	for n := 1; n <= 2; n++ {
		writeLog(t, dir, sprintf("verify-1001_%d.out", n), "verified 1 members in 1 volumes\n")
	}

	code, stdout, stderr := runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("status: exit %d: %s%s", code, stdout, stderr)
	}
	if r := row(t, stdout, "001"); !strings.Contains(r, "| COMPLETED 00:05:12 1 skipped |") {
		t.Errorf("shard 1: %q", r)
	}
	if r := row(t, stdout, "002"); !strings.Contains(r, "| COMPLETED 00:01:00 2 skipped |") {
		t.Errorf("shard 2: %q", r)
	}

	code, stdout, stderr = runCmd("list", "-session-root", root)
	if code != 0 {
		t.Fatalf("list: exit %d: %s%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, "verified, 3 skipped") {
		t.Errorf("list does not give the session's skips:\n%s", stdout)
	}
}

// A verified session whose shards skipped inputs is selected by -verified
// but not closed without -force: it is the record of what is missing.
func TestCloseKeepsSkippedSessions(t *testing.T) {
	_, root, labels, dir := cleanFixture(t)
	for n := 1; n <= 2; n++ {
		writeLog(t, dir(2), sprintf("pack-900_%d.out", n),
			"pack run b/three/ complete: 1 volumes, 1 members, 1 skipped (1 changed), 0 tombstones\n")
	}
	bin := scriptS3up(t, "exit 0")

	code, stdout, stderr := runCmd("close", "-session-root", root, "-s3up", bin, "-verified")
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "kept     "+labels[2]+": verified, 2 skipped; patch it, or -force to close it as it is")
	if !exists(t, dir(2)) {
		t.Fatal("a verified session with skips was closed without -force")
	}

	code, stdout, stderr = runCmd("close", "-session-root", root, "-s3up", bin, "-verified", "-force")
	if code != 0 || exists(t, dir(2)) {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "closed   "+labels[2]+" (verified, 2 skipped): s3://b/three/"+labels[2]+".session.tar.gz")
	if !exists(t, dir(0)) || !exists(t, dir(1)) {
		t.Error("-verified -force closed a session that was not verified")
	}
}

// fakeS3up writes an executable standing in for s3up whose -help options
// prints help.
func fakeS3up(t *testing.T, help string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "s3up")
	body := "#!/bin/sh\n[ \"$*\" = \"-help options\" ] || exit 2\ncat <<'EOF'\n" + help + "\nEOF\n"
	if err := os.WriteFile(bin, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// review and submit refuse an s3up that would reject -skipped-ok, which
// would fail every pack task, and say when they could not ask it.
func TestReviewChecksS3upAcceptsSkippedOK(t *testing.T) {
	for _, tc := range []struct {
		name    string
		s3up    func(t *testing.T) string
		code    int
		want    string
		problem bool
	}{
		{"accepts", func(t *testing.T) string {
			return fakeS3up(t, "OPTIONS\n\n\t-skipped-ok\n\n\t\tExit 0 ...\n\n\t-resume\n\n\t-run-id string\n\n\t-journal string")
		}, 0, "", false},
		{"too old", func(t *testing.T) string {
			return fakeS3up(t, "OPTIONS\n\n\t-tombstones string\n\nPACK MODE\n\tsee -skipped-ok elsewhere")
		}, 1, "does not accept -skipped-ok", true},
		{"cannot run", func(t *testing.T) string {
			return filepath.Join(t.TempDir(), "no-such-s3up")
		}, 0, "could not run", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, code, stderr := prepRun(t, "-s3up", tc.s3up(t))
			if code != 0 {
				t.Fatalf("prep: exit %d: %s", code, stderr)
			}
			code, stdout, stderr := runCmd("review", "-session-root", filepath.Dir(dir), filepath.Base(dir))
			if code != tc.code {
				t.Errorf("review exit %d, want %d\n%s%s", code, tc.code, stdout, stderr)
			}
			level := "note"
			if tc.problem {
				level = "PROBLEM"
			}
			if tc.want == "" {
				if strings.Contains(stdout, "-skipped-ok") {
					t.Errorf("review mentions -skipped-ok for an s3up that accepts it:\n%s", stdout)
				}
			} else if !regexp.MustCompile(`(?m)^` + level + ` +.*` + regexp.QuoteMeta(tc.want)).MatchString(stdout) {
				t.Errorf("review lacks a %s saying %q:\n%s", level, tc.want, stdout)
			}
		})
	}

	// a pack.job from before -skipped-ok passes nothing new to check
	dir, code, stderr := prepRun(t, "-s3up", filepath.Join(t.TempDir(), "no-such-s3up"))
	if code != 0 {
		t.Fatalf("prep: exit %d: %s", code, stderr)
	}
	job := filepath.Join(dir, packJob)
	b, err := os.ReadFile(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(job, []byte(strings.Replace(string(b), "    -skipped-ok \\\n", "", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	_, stdout, _ := runCmd("review", "-session-root", filepath.Dir(dir), filepath.Base(dir))
	if strings.Contains(stdout, "-skipped-ok") {
		t.Errorf("review probed s3up for a flag pack.job does not pass:\n%s", stdout)
	}
}

// A pack task that cannot read one of its files still succeeds, so its
// verify runs, against a real s3up build.
func TestPackJobSkipsUnreadable(t *testing.T) {
	if testing.Short() {
		t.Skip("builds s3up")
	}
	if os.Geteuid() == 0 {
		t.Skip("root can read a mode 000 file")
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not installed")
	}
	bin := filepath.Join(t.TempDir(), "s3up")
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/stanford-rc/s3up").CombinedOutput(); err != nil {
		t.Fatalf("building s3up: %v\n%s", err, out)
	}

	dir, code, stderr := prepRunTo(t, s3fake.New(t, "b"), "b/packs/", "-s3up", bin)
	if code != 0 {
		t.Fatalf("prep: exit %d: %s", code, stderr)
	}
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	paths := shardFiles(t, dir, p.Shards[0])
	if len(paths) < 2 {
		t.Fatalf("shard 1 lists files %q; want at least two", paths)
	}
	if err := os.Chmod(paths[0], 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(paths[0], 0o644) })

	task := func(job string) (int, string) {
		cmd := exec.Command(bash, job)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID=1", "L_SCRATCH_JOB="+t.TempDir())
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode(), string(out)
		} else if err != nil {
			t.Fatalf("%s: %v", job, err)
		}
		return 0, string(out)
	}

	code, out := task(packJob)
	if code != 0 {
		t.Fatalf("pack task: exit %d, want 0 with -skipped-ok\n%s", code, out)
	}
	if !strings.Contains(out, "1 skipped (1 error)") {
		t.Errorf("pack task's closing line does not count the skip:\n%s", out)
	}
	log := filepath.Join(t.TempDir(), "pack.out")
	os.WriteFile(log, []byte(out), 0o644)
	if verdict, skipped := logVerdict(log, kindPack); verdict != "packed, skipped inputs" || skipped != 1 {
		t.Errorf("status reads the log as %q, %d skipped", verdict, skipped)
	}
	if code, out := task(verifyJob); code != 0 {
		t.Errorf("verify of a shard with a skipped input: exit %d\n%s", code, out)
	}
}
