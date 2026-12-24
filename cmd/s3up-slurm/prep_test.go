package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// prepRun runs "s3up-slurm prep" in-process against a fake bucket and
// returns the session directory it made.
func prepRun(t *testing.T, extra ...string) (string, int, string) {
	t.Helper()
	return prepRunTo(t, s3fake.New(t, "b"), "b/packs/", extra...)
}

// prepRunTo is prepRun against a given fake and <bucket>[/prefix/] target.
func prepRunTo(t *testing.T, f *s3fake.Server, target string, extra ...string) (string, int, string) {
	t.Helper()
	fakeEnv(t, f)

	src := t.TempDir()
	for name, size := range map[string]int{"a.dat": 1000, "sub/b.dat": 2000} {
		p := filepath.Join(src, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, bytes.Repeat([]byte("x"), size), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	root := t.TempDir()
	args := []string{"prep", "-session-root", root}
	if !slices.Contains(extra, "-partition") {
		args = append(args, "-partition", "normal")
	}
	args = append(args, extra...)
	args = append(args, src, target)
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), args, &stdout, &stderr)

	dirs, _ := filepath.Glob(filepath.Join(root, "*"))
	if code != 0 {
		if len(dirs) != 0 {
			t.Errorf("a failed prep left %d session directories behind", len(dirs))
		}
		return "", code, stderr.String()
	}
	if len(dirs) != 1 {
		t.Fatalf("%d session directories, want 1", len(dirs))
	}
	return dirs[0], code, stderr.String()
}

func TestPrepChecksum(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"default", nil, "SHA256"},
		{"crc64nvme", []string{"-checksum", "CRC64NVME"}, "CRC64NVME"},
		{"lower case", []string{"-checksum", "crc64nvme"}, "CRC64NVME"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, code, stderr := prepRun(t, tc.args...)
			if code != 0 {
				t.Fatalf("exit %d: %s", code, stderr)
			}
			p, err := LoadPlan(dir)
			if err != nil {
				t.Fatal(err)
			}
			if p.Checksum != tc.want {
				t.Fatalf("plan checksum %q, want %q", p.Checksum, tc.want)
			}
			job, err := os.ReadFile(filepath.Join(dir, packJob))
			if err != nil {
				t.Fatal(err)
			}
			if !regexp.MustCompile(`(?m)^\s*-checksum\s+'` + tc.want + `'\s`).Match(job) {
				t.Fatalf("%s does not pass -checksum %s", packJob, tc.want)
			}
			for _, f := range Review(p, int64(DefaultPartSize)) {
				if f.Problem {
					t.Errorf("review of a fresh session: %s", f.Msg)
				}
			}
		})
	}
}

func TestPrepRejectsUnknownChecksum(t *testing.T) {
	_, code, stderr := prepRun(t, "-checksum", "SHA-256")
	if code == 0 || !strings.Contains(stderr, `-checksum "SHA-256" is not one of SHA256`) {
		t.Fatalf("exit %d: %s", code, stderr)
	}
}

// TestPrepWritesUnderTheGivenPrefix checks that the run goes exactly where
// the user said, with only the shard level below it, as elm_archive puts
// its tar files straight into the prefix it is given.  The session label
// names the scratch directory, not anything in the bucket.
func TestPrepWritesUnderTheGivenPrefix(t *testing.T) {
	for _, tc := range []struct{ target, prefix string }{
		{"b/packs/5GB/SHA256/", "packs/5GB/SHA256/"},
		{"s3://b/packs/5GB/SHA256", "packs/5GB/SHA256/"}, // no trailing slash
		{"b", ""}, // the bucket's top level
	} {
		t.Run(tc.target, func(t *testing.T) {
			dir, code, stderr := prepRunTo(t, s3fake.New(t, "b"), tc.target)
			if code != 0 {
				t.Fatalf("exit %d: %s", code, stderr)
			}
			p, err := LoadPlan(dir)
			if err != nil {
				t.Fatal(err)
			}
			if p.Prefix != tc.prefix {
				t.Fatalf("run prefix %q, want %q", p.Prefix, tc.prefix)
			}
			for _, sh := range p.Shards {
				want := tc.prefix + sprintf("shard-%03d/", sh.Number)
				if sh.Prefix != want {
					t.Errorf("shard %d prefix %q, want %q", sh.Number, sh.Prefix, want)
				}
				got, err := os.ReadFile(filepath.Join(dir, shardsDir, sprintf("shard-%03d.prefix", sh.Number)))
				if err != nil || strings.TrimSpace(string(got)) != want {
					t.Errorf("shard %d prefix file %q (%v), want %q", sh.Number, got, err, want)
				}
			}
			if strings.Contains(p.Prefix, p.Label) {
				t.Errorf("run prefix %q carries the session label %q", p.Prefix, p.Label)
			}
		})
	}
}

// TestPrepTakesSlurmTimes checks that -time and -verify-time take the
// form the job files are written in.
func TestPrepTakesSlurmTimes(t *testing.T) {
	dir, code, stderr := prepRun(t, "-time", "02:15:00", "-verify-time", "1-00:00:00")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if time.Duration(p.PackTime) != 2*time.Hour+15*time.Minute || time.Duration(p.VerifyTime) != 24*time.Hour {
		t.Errorf("pack time %v and verify time %v, want 2h15m and 24h",
			time.Duration(p.PackTime), time.Duration(p.VerifyTime))
	}
	for job, want := range map[string]string{"pack.job": "--time=02:15:00", "verify.job": "--time=1-00:00:00"} {
		b, err := os.ReadFile(filepath.Join(dir, job))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), "#SBATCH "+want+"\n") {
			t.Errorf("%s has no #SBATCH %s line", job, want)
		}
	}
	if _, code, stderr := prepRun(t, "-time", "2:xx"); code != 2 || !strings.Contains(stderr, "Slurm time") {
		t.Errorf("-time 2:xx: exit %d, want 2 naming both forms: %s", code, stderr)
	}
}

// TestPrepLabelIsTimestamped checks that a session is named for its source
// directory and the UTC time of the prep, matching the plan's Created.
func TestPrepLabelIsTimestamped(t *testing.T) {
	dir, code, stderr := prepRun(t)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	stamp := sessionStamp(p.Created)
	if !regexp.MustCompile(`^[^.]+\.\d{8}-\d{6}Z$`).MatchString(p.Label) ||
		!strings.HasSuffix(p.Label, "."+stamp) {
		t.Fatalf("label %q, want <source>.%s", p.Label, stamp)
	}
	if filepath.Base(dir) != p.Label {
		t.Errorf("directory %q, label %q", filepath.Base(dir), p.Label)
	}
}

// TestNewSessionDir checks that preps of one label in the same second get
// distinct directories, and that the names sort in the order they were
// made, ahead of the next second's.
func TestNewSessionDir(t *testing.T) {
	root := t.TempDir()
	at := time.Date(2026, 12, 19, 0, 33, 45, 0, time.FixedZone("PST", -8*3600))
	var got []string
	for range 3 {
		dir, err := newSessionDir(root, "x", at)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, filepath.Base(dir))
	}
	next, err := newSessionDir(root, "x", at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, filepath.Base(next))

	want := []string{"x.20261219-083345Z", "x.20261219-083345Z-2", "x.20261219-083345Z-3", "x.20261219-083346Z"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if !slices.IsSorted(got) {
		t.Errorf("%q does not sort in creation order", got)
	}
}

// TestPrepRefusesAnOccupiedPrefix checks what keeps two runs apart now that
// the prefix is the user's own: a second prep into a prefix that already
// holds a run is refused, before any session is left behind.
func TestPrepRefusesAnOccupiedPrefix(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "packs/run/shard-001/vol_000001.tar", []byte("an earlier run"))
	f.PutRaw("b", "packs/runs-other/x", []byte("a sibling prefix, not this one"))

	_, code, stderr := prepRunTo(t, f, "b/packs/run/")
	if code == 0 || !strings.Contains(stderr,
		"s3://b/packs/run/ already holds objects (e.g. packs/run/shard-001/vol_000001.tar)") {
		t.Fatalf("exit %d: %s", code, stderr)
	}

	// a sibling whose name merely starts the same way is not in the way
	if _, code, stderr := prepRunTo(t, f, "b/packs/run"+"s/"); code != 0 {
		t.Fatalf("prefix packs/runs/ refused because of packs/runs-other/: exit %d: %s", code, stderr)
	}
}

// TestPackJobScratchGuard runs the generated pack.job on a "node" without
// node-local scratch.  The guard exists to say what is wrong in words, so
// it must not itself trip set -u by expanding the variable it is reporting
// as unset, which would print bash's "unbound variable" instead.
func TestPackJobScratchGuard(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not installed")
	}
	dir, code, stderr := prepRun(t)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}

	cmd := exec.Command(bash, packJob)
	cmd.Dir = dir
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "L_SCRATCH_JOB=") && !strings.HasPrefix(kv, "SLURM_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err = cmd.Run()

	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("pack.job without L_SCRATCH_JOB: %v\n%s", err, out.String())
	}
	if got := out.String(); !strings.Contains(got, "L_SCRATCH_JOB is not set; this job expects node-local scratch") ||
		strings.Contains(got, "unbound variable") {
		t.Fatalf("pack.job without L_SCRATCH_JOB said:\n%s", got)
	}
}

// TestPrepVerifyJob checks the verify array prep writes: sized from the
// read budget, and clean under review.
func TestPrepVerifyJob(t *testing.T) {
	dir, code, stderr := prepRun(t, "-shard-size", "1500")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Shards) != 2 {
		t.Fatalf("premise: %d shards, want 2", len(p.Shards))
	}
	if p.VerifyThrottle != 2 || p.VerifyConcurrentObjects != 1 || p.VerifyTime == 0 {
		t.Errorf("verify throttle %d, objects %d, time %s",
			p.VerifyThrottle, p.VerifyConcurrentObjects, p.VerifyTime)
	}
	job, err := os.ReadFile(filepath.Join(dir, verifyJob))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(job), "#SBATCH --array=1-2%2\n") {
		t.Errorf("%s array line:\n%s", verifyJob, job)
	}
	// Task N of both arrays is shard N, so the chaining advice is
	// task-to-task; afterok would hold every check for the slowest shard.
	sh, err := os.ReadFile(filepath.Join(dir, verifySh))
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string][]byte{verifyJob: job, verifySh: sh} {
		if !bytes.Contains(text, []byte("--dependency=aftercorr:<pack job id> --kill-on-invalid-dep=yes")) ||
			bytes.Contains(text, []byte("afterok")) {
			t.Errorf("%s does not advise aftercorr:\n%s", name, text)
		}
	}
	for _, f := range Review(p, int64(DefaultPartSize)) {
		if f.Problem {
			t.Errorf("review of a fresh session: %s", f.Msg)
		}
	}

	if _, code, stderr := prepRun(t, "-verify-concurrent-objects", "25"); code == 0 ||
		!strings.Contains(stderr, "more reads per task than the whole 24-request budget") {
		t.Errorf("-verify-concurrent-objects 25: exit %d: %s", code, stderr)
	}
}

// TestPackThenVerifyJobs runs the generated pack.job and then verify.job
// with bash, task by task as Slurm would, against a real s3up build and the
// fake bucket.  It is the only test that shows the two scripts agree with
// each other and with s3up's flags, rather than with review's reading of
// them.
func TestPackThenVerifyJobs(t *testing.T) {
	if testing.Short() {
		t.Skip("builds s3up")
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not installed")
	}
	bin := filepath.Join(t.TempDir(), "s3up")
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/stanford-rc/s3up").CombinedOutput(); err != nil {
		t.Fatalf("building s3up: %v\n%s", err, out)
	}

	f := s3fake.New(t, "b")
	dir, code, stderr := prepRunTo(t, f, "b/packs/", "-shard-size", "1500", "-s3up", bin)
	if code != 0 {
		t.Fatalf("prep: exit %d: %s", code, stderr)
	}
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}

	task := func(job string, n int) (int, string) {
		cmd := exec.Command(bash, job)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			fmtSprintf("SLURM_ARRAY_TASK_ID=%d", n),
			"L_SCRATCH_JOB="+t.TempDir())
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		switch {
		case err == nil:
			return 0, string(out)
		case errors.As(err, &exit):
			return exit.ExitCode(), string(out)
		}
		t.Fatalf("%s task %d: %v", job, n, err)
		return 0, ""
	}

	for _, s := range p.Shards {
		if code, out := task(packJob, s.Number); code != 0 {
			t.Fatalf("pack task %d: exit %d\n%s", s.Number, code, out)
		}
	}
	for _, s := range p.Shards {
		code, out := task(verifyJob, s.Number)
		if code != 0 {
			t.Fatalf("verify task %d: exit %d\n%s", s.Number, code, out)
		}
		if !regexp.MustCompile(`(?m)^ok\t`).MatchString(out) ||
			!strings.Contains(out, "verified "+fmtSprintf("%d", s.Files)+" members in 1 volumes of b/"+s.Prefix) {
			t.Errorf("verify task %d said:\n%s", s.Number, out)
		}
	}

	// damage shard 2's volume: its task fails, shard 1's still passes
	vol := p.Shards[1].Prefix + "vol_000001.tar"
	body, ok := f.Object("b", vol)
	if !ok || len(body) == 0 {
		t.Fatalf("premise: %s is empty or missing", vol)
	}
	body[len(body)/3] ^= 0xff
	f.PutRaw("b", vol, body)

	if code, out := task(verifyJob, 2); code != 1 || !strings.Contains(out, "had faults") {
		t.Errorf("verify of the damaged shard: exit %d\n%s", code, out)
	}
	if code, out := task(verifyJob, 1); code != 0 {
		t.Errorf("verify of the intact shard: exit %d\n%s", code, out)
	}
}

// A tree with no regular files, only directories and links, is refused:
// it is far more likely a wrong path than an archive worth making.
func TestPrepRefusesATreeWithNoFiles(t *testing.T) {
	fakeEnv(t, s3fake.New(t, "b"))
	src := t.TempDir()
	if err := os.Mkdir(filepath.Join(src, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"prep", "-session-root", root, "-partition", "normal", src, "b/packs/"},
		&stdout, &stderr)
	if code == 0 || !strings.Contains(stderr.String(), "no regular files") {
		t.Errorf("exit %d, want a refusal naming no regular files: %s", code, stderr.String())
	}
}
