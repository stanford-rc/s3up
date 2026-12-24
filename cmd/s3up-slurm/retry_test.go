package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3client"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// retryTree preps a session over four 3MiB files in two shards, and has
// pack.job write each file to a volume of its own, so that a shard that
// fails partway leaves volumes for a retry to keep.
func retryTree(t *testing.T, bin string) (*s3fake.Server, string, string, *Plan) {
	t.Helper()
	f := s3fake.New(t, "b")
	fakeEnv(t, f)
	src := t.TempDir()
	for i, name := range []string{"a/1.dat", "a/2.dat", "b/1.dat", "b/2.dat"} {
		path := filepath.Join(src, name)
		os.MkdirAll(filepath.Dir(path), 0o755)
		if err := os.WriteFile(path, bytes.Repeat([]byte{byte('a' + i)}, 3<<20), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	code, stdout, stderr := runCmd("prep", "-session-root", root, "-partition", "normal",
		"-shard-size", "7MiB", "-s3up", bin, src, "b/packs/")
	if code != 0 {
		t.Fatalf("prep: exit %d: %s%s", code, stdout, stderr)
	}
	dirs, _ := filepath.Glob(filepath.Join(root, "*"))
	p, err := LoadPlan(dirs[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Shards) != 2 || len(shardFiles(t, dirs[0], p.Shards[0])) != 2 {
		t.Fatalf("shards: %+v", p.Shards)
	}
	editFile(t, p, packJob, "    -manifest           json \\\n",
		"    -volume-size 5MiB -part-size 5MiB \\\n    -manifest           json \\\n")
	return f, dirs[0], root, p
}

// A shard that failed partway is retried with -resume: it keeps the
// volume it finished, packs the rest into the same prefix, and the run is
// whole; status and list judge it by the retry.
func TestRetryResumesFailedShard(t *testing.T) {
	bin := buildS3up(t)
	slurm := newFakeSlurm(t)
	f, dir, root, p := retryTree(t, bin)
	label := p.Label

	if code, _, stderr := runCmd("submit", "-session-root", root, "-retry", label); code != 1 ||
		!strings.Contains(stderr, "has not been submitted, so there is nothing to retry") {
		t.Errorf("retry before submit: exit %d: %s", code, stderr)
	}

	// the first pass: shard 1's second volume fails
	at := time.Now().UTC()
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	record(t, dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: at, After: "1000"})
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if strings.HasSuffix(r.Key, "shard-001/vol_000002.tar") &&
			(r.Op == s3fake.OpPutObject || r.Op == s3fake.OpCreateMultipartUpload || r.Op == s3fake.OpUploadPart) {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	})
	code, out := runTask(t, dir, packJob, 1)
	if code != 1 {
		t.Fatalf("shard 1: exit %d, want 1\n%s", code, out)
	}
	writeLog(t, dir, "pack-1000_1.out", out)
	f.SetFault(nil)
	// each volume was recorded before its commit, the second one too,
	// though its commit failed
	journal := filepath.Join(dir, "shards", "shard-001.journal")
	if names, err := filepath.Glob(filepath.Join(journal, "*")); err != nil ||
		fmt.Sprint(names) != fmt.Sprint([]string{filepath.Join(journal, "vol_000001.tar.jsonl.gz"),
			filepath.Join(journal, "vol_000002.tar.jsonl.gz")}) {
		t.Fatalf("shard 1's journal: %v %v", names, err)
	}
	if code, out = runTask(t, dir, packJob, 2); code != 0 {
		t.Fatalf("shard 2: exit %d\n%s", code, out)
	}
	writeLog(t, dir, "pack-1000_2.out", out)
	if code, out = runTask(t, dir, verifyJob, 2); code != 0 {
		t.Fatalf("verify 2: exit %d\n%s", code, out)
	}
	writeLog(t, dir, "verify-1001_2.out", out)
	slurm.write("sacct.out",
		"1000_1|FAILED|1:0|00:00:05|None", "1000_2|COMPLETED|0:0|00:00:09|None",
		"1001_1|CANCELLED|0:0|00:00:00|Dependency", "1001_2|COMPLETED|0:0|00:00:04|None")
	_, stdout, _ := runCmd("list", "-session-root", root)
	mustContain(t, stdout, "pack failed (1 of 2 shards)")

	// without -resume, a rerun of shard 1 meets its occupied prefix
	if code, out := runTask(t, dir, packJob, 1); code != 1 || !strings.Contains(out, "or -resume to carry on") {
		t.Errorf("rerun without -resume: exit %d\n%s", code, out)
	}

	slurm.write("next", "1002")
	code, stdout, stderr := runCmd("submit", "-session-root", root, "-retry", "-then-verify", label)
	if code != 0 {
		t.Fatalf("retry: exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "(shards 1, each resuming from the volumes it finished)")
	calls := slurm.calls()
	if len(calls) != 2 || calls[0][0] != dir ||
		!strings.Contains(calls[0][1], "--array=1%1 --export=ALL,S3UP_RESUME=1 ") ||
		!strings.Contains(calls[1][1], "--array=1%1 --dependency=aftercorr:1002 ") {
		t.Fatalf("sbatch calls: %q", calls)
	}
	subs, _ := LoadSubmissions(dir)
	retry := Last(subs, kindPack)
	if retry.JobID != "1002" || !retry.Resume || len(retry.Shards) != 1 || retry.Shards[0] != 1 {
		t.Fatalf("retry record: %+v", retry)
	}

	// the retry task, run the way sbatch --export would
	cmd := exec.Command("bash", packJob)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID=1", "L_SCRATCH_JOB="+t.TempDir(), "S3UP_RESUME=1")
	b, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("retry task: %v\n%s", err, b)
	}
	mustContain(t, string(b), "-resume: keeping 1 volume holding 3 members",
		"-resume: ignoring 1 record in -journal shards/shard-001.journal, whose volumes were never committed: vol_000002.tar.jsonl.gz",
		"complete: 2 volumes, 5 members, 0 skipped")
	writeLog(t, dir, "pack-1002_1.out", string(b))
	if code, out = runTask(t, dir, verifyJob, 1); code != 0 {
		t.Fatalf("verify 1: exit %d\n%s", code, out)
	}
	writeLog(t, dir, "verify-1003_1.out", out)
	slurm.write("sacct.out",
		"1000_1|FAILED|1:0|00:00:05|None", "1000_2|COMPLETED|0:0|00:00:09|None",
		"1001_1|CANCELLED|0:0|00:00:00|Dependency", "1001_2|COMPLETED|0:0|00:00:04|None",
		"1002_1|COMPLETED|0:0|00:00:06|None", "1003_1|COMPLETED|0:0|00:00:03|None")

	_, stdout, _ = runCmd("list", "-session-root", root)
	if !regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(label) + ` +verified +2 `).MatchString(stdout) {
		t.Errorf("list after the retry:\n%s", stdout)
	}
	code, stdout, stderr = runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("status: exit %d: %s%s", code, stdout, stderr)
	}
	if r := row(t, stdout, "001"); !strings.Contains(r, "COMPLETED 00:00:06 (retry)") || !strings.Contains(r, "COMPLETED 00:00:03 (retry)") {
		t.Errorf("shard 1: %q", r)
	}
	if r := row(t, stdout, "002"); !strings.Contains(r, "COMPLETED 00:00:09 |") || strings.Contains(r, "retry") {
		t.Errorf("shard 2: %q", r)
	}
	mustContain(t, stdout, "1002, submitted ", ", retrying shards 1; earlier: 1000")
	// shard 2 is judged by the first array, so sacct is asked about it
	sacctLog, _ := os.ReadFile(filepath.Join(slurm.dir, "sacct.log"))
	lines := strings.Split(strings.TrimSpace(string(sacctLog)), "\n")
	if last := lines[len(lines)-1]; !regexp.MustCompile(`--jobs=\S*\b1000\b`).MatchString(last) {
		t.Errorf("status did not ask sacct about the earlier array: %q", last)
	}

	// each shard's run is named for the session and the shard, which is
	// what keeps a retry from adopting another run's volumes
	pool, err := s3client.New(context.Background(), s3client.Config{Profile: p.Profile, PathStyle: true, Share: true})
	if err != nil {
		t.Fatal(err)
	}
	c := pool.Get()
	for i, s := range p.Shards {
		m, _, err := packrun.FetchManifest(context.Background(), c, "b", s.Prefix)
		if err != nil {
			t.Fatal(err)
		}
		if want := sprintf("%s/shard-%03d", label, i+1); m.Run.RunID != want {
			t.Errorf("shard %d's run id is %q, want %q", i+1, m.Run.RunID, want)
		}
		if want := map[int]int{0: 1, 1: 0}[i]; m.Run.ResumedVolumes != want {
			t.Errorf("shard %d kept %d volumes, want %d", i+1, m.Run.ResumedVolumes, want)
		}
	}
	pool.Put(c)

	// the manifest counts the kept volume, and every file comes back
	for i, s := range p.Shards {
		paths, _ := ReadPathList(filepath.Join(dir, s.List()))
		for _, path := range paths {
			want, _ := os.ReadFile(path)
			got := filepath.Join(t.TempDir(), "out")
			out, err := exec.Command(bin, "-extract", "-bucket", "b", "-run-prefix", s.Prefix,
				"-member", strings.TrimPrefix(path, "/"), "-o", got).CombinedOutput()
			if err != nil {
				t.Fatalf("extract %s: %v\n%s", path, err, out)
			}
			if b, _ := os.ReadFile(got); !bytes.Equal(b, want) {
				t.Errorf("shard %d: %s came back different", i+1, path)
			}
		}
	}

	// nothing is left to retry
	code, stdout, _ = runCmd("submit", "-session-root", root, "-retry", label)
	if code != 0 || !strings.Contains(stdout, "nothing to retry") {
		t.Errorf("second retry: exit %d: %s", code, stdout)
	}
	if n := len(slurm.calls()); n != 2 {
		t.Errorf("%d sbatch calls, want 2", n)
	}
}

// submit -retry refuses a session still in the queue, and one whose
// pack.job cannot resume; a verify chained to a queued retry runs the
// retry's shards only.
func TestRetryRefusals(t *testing.T) {
	slurm := newFakeSlurm(t)
	_, dir, root := slurmSession(t)
	label := filepath.Base(dir)
	p, _ := LoadPlan(dir)
	at := time.Now().UTC()
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	slurm.write("sacct.out", "1000_1|FAILED|1:0|00:00:05|None")

	slurm.write("tasks", "1000|1|"+packJobName(p)+"|RUNNING|None|N/A|0:10|node1")
	if code, _, stderr := runCmd("submit", "-session-root", root, "-retry", label); code != 1 ||
		!strings.Contains(stderr, "still has jobs queued or running") {
		t.Errorf("retry while running: exit %d: %s", code, stderr)
	}
	slurm.write("tasks")

	// a pack.job from before -retry
	editFile(t, p, packJob, "    ${S3UP_RESUME:+-resume} \\\n", "")
	if code, _, stderr := runCmd("submit", "-session-root", root, "-retry", label); code != 1 ||
		!strings.Contains(stderr, "cannot resume a shard") {
		t.Errorf("retry of an old pack.job: exit %d: %s", code, stderr)
	}
	editFile(t, p, packJob, "    -manifest ", "    ${S3UP_RESUME:+-resume} \\\n    -manifest ")

	// a pack.job that no longer passes -journal
	editFile(t, p, packJob, "    -journal            \"shards/shard-$shard.journal\" \\\n", "")
	if code, _, stderr := runCmd("submit", "-session-root", root, "-retry", label); code != 1 ||
		!strings.Contains(stderr, "pack.job does not pass -journal") {
		t.Errorf("retry of a pack.job without -journal: exit %d: %s", code, stderr)
	}
	editFile(t, p, packJob, "    -manifest ", "    -journal            \"shards/shard-$shard.journal\" \\\n    -manifest ")

	// a queued retry: verify chains to it, for its shards
	record(t, dir, Submission{Kind: kindPack, JobID: "1002", Submitted: at, Shards: []int{1}, Resume: true})
	slurm.queue("1002|renamed")
	code, stdout, stderr := runCmd("verify", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("verify: exit %d: %s%s", code, stdout, stderr)
	}
	calls := slurm.calls()
	if len(calls) != 1 || !strings.Contains(calls[0][1], "--array=1%") ||
		!strings.Contains(calls[0][1], "--dependency=aftercorr:1002 ") {
		t.Errorf("sbatch calls: %q", calls)
	}
	subs, _ := LoadSubmissions(dir)
	if v := Last(subs, kindVerify); v == nil || len(v.Shards) != 1 {
		t.Errorf("verify record: %+v", v)
	}
}

// -retry takes the shards whose pack task failed, was cancelled or ended
// without a word, and leaves the ones that packed.
func TestRetryPicksShards(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now().UTC()})
	slurm.write("next", "2000")
	for _, tc := range []struct {
		sacct []string
		array string
	}{
		{[]string{"1000_1|CANCELLED by 5|0:0|00:00:00|None"}, "--array=1,2%"}, // 2 has no word at all
		{[]string{"1000_1|COMPLETED|0:0|00:01:00|None", "1000_2|TIMEOUT|0:0|00:30:00|None"}, "--array=2%"},
	} {
		slurm.write("sacct.out", tc.sacct...)
		os.Remove(filepath.Join(slurm.dir, "sbatch.log"))
		os.Remove(filepath.Join(dir, jobsFile))
		record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now().UTC()})
		code, stdout, stderr := runCmd("submit", "-session-root", root, "-retry", label)
		if code != 0 {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
		if calls := slurm.calls(); len(calls) != 1 || !strings.Contains(calls[0][1], tc.array) {
			t.Errorf("%q: sbatch calls %q, want %s", tc.sacct, calls, tc.array)
		}
	}
}

// review refuses an s3up that would reject -resume, which a retry passes.
func TestReviewChecksS3upAcceptsResume(t *testing.T) {
	bin := fakeS3up(t, "OPTIONS\n\n\t-skipped-ok\n\n\t-run-id string")
	dir, code, stderr := prepRun(t, "-s3up", bin)
	if code != 0 {
		t.Fatalf("prep: exit %d: %s", code, stderr)
	}
	code, stdout, _ := runCmd("review", "-session-root", filepath.Dir(dir), filepath.Base(dir))
	if code != 1 || !strings.Contains(stdout, "does not accept -resume, which pack.job passes") {
		t.Errorf("review: exit %d\n%s", code, stdout)
	}

	// one that takes -resume but not -journal
	bin = fakeS3up(t, "OPTIONS\n\n\t-skipped-ok\n\n\t-run-id string\n\n\t-resume")
	dir, code, stderr = prepRun(t, "-s3up", bin)
	if code != 0 {
		t.Fatalf("prep: exit %d: %s", code, stderr)
	}
	code, stdout, _ = runCmd("review", "-session-root", filepath.Dir(dir), filepath.Base(dir))
	if code != 1 || !strings.Contains(stdout, "does not accept -journal, which pack.job passes") {
		t.Errorf("review of an s3up without -journal: exit %d\n%s", code, stdout)
	}
}

// With nothing to retry, -retry names the shards that skipped inputs and
// points to patch, which is what sends those.
func TestRetryNothingPointsToPatch(t *testing.T) {
	slurm := newFakeSlurm(t)
	dir, root, label := statusSession(t)
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now().UTC()})
	slurm.write("sacct.out",
		"1000_1|COMPLETED|0:0|00:05:12|None",
		"1000_2|COMPLETED|0:0|00:01:00|None")
	writeLog(t, dir, "pack-1000_1.out", "pack run b/packs/shard-001/ complete: 1 volumes, 1 members, 0 skipped, 0 tombstones\n")
	writeLog(t, dir, "pack-1000_2.out", "pack run b/packs/shard-002/ is complete, but some inputs could not be read: "+
		"1 volumes, 1 members, 1 skipped (1 error), 0 tombstones; see the skipped records in its manifest\n")

	code, stdout, stderr := runCmd("submit", "-session-root", root, "-retry", label)
	if code != 0 || !strings.Contains(stdout, "nothing to retry") {
		t.Fatalf("retry: exit %d: %s%s", code, stdout, stderr)
	}
	want := "shard 002 skipped inputs; \"s3up-slurm patch " + label + "\" sends the ones that can be read now"
	if !strings.Contains(stdout, want) {
		t.Errorf("retry does not point to patch:\n%s", stdout)
	}
	if len(slurm.calls()) != 0 {
		t.Errorf("sbatch calls: %q", slurm.calls())
	}
}
