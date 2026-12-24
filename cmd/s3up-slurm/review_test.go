package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// newSession builds a complete session directory on disk, the way prep
// would, so that Review can be exercised against real files.  Review reads
// the files rather than the plan's arithmetic, so a test that only built a
// Plan in memory would prove nothing.
func newSession(t *testing.T, shards int, shardBytes int64) *Plan {
	t.Helper()

	dir := t.TempDir()
	site := DefaultSite()
	site.AssumedRate = ByteSize(40 << 20)

	p := &Plan{
		Format:            planFormat,
		Label:             "test.000000",
		Source:            "/src",
		Bucket:            "test-bucket",
		Prefix:            "packs/test.000000/",
		Profile:           "test-profile",
		Created:           time.Now().UTC(),
		Walked:            time.Now().UTC(),
		ShardSize:         ByteSize(shardBytes),
		Partition:         "normal",
		Throttle:          min(12, shards),
		CPUsPerTask:       2,
		MemPerTask:        "8G",
		ConcurrentObjects: 1,
		ConcurrentParts:   1,
		Checksum:          "CRC64NVME",
		TempDirVar:        "L_SCRATCH_JOB",
		S3up:              "/opt/bin/s3up",
		Site:              site,
		dir:               dir,
	}

	groups := make([][]Entry, shards)
	for i := 0; i < shards; i++ {
		p.Shards = append(p.Shards, Shard{
			Number:  i + 1,
			Prefix:  p.Prefix + sprintf("shard-%03d/", i+1),
			Files:   2,
			Bytes:   shardBytes,
			Attempt: 1,
		})
		groups[i] = []Entry{
			{Size: shardBytes / 2, Path: sprintf("/src/f%03da", i)},
			{Size: shardBytes / 2, Path: sprintf("/src/f%03db", i)},
		}
	}
	p.Files = shards * 2
	p.Bytes = int64(shards) * shardBytes
	p.PackTime = deriveTime(p.LargestShard(), int64(site.AssumedRate), time.Duration(site.MaxTime))
	p.VerifyThrottle = min(12, shards)
	p.VerifyConcurrentObjects = 1
	p.VerifyCPUsPerTask = verifyCPUsPerTask
	p.VerifyMemPerTask = verifyMemPerTask
	p.VerifyTime = p.PackTime

	if err := os.MkdirAll(filepath.Join(dir, logsDir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := WriteShardFiles(p, groups); err != nil {
		t.Fatal(err)
	}
	if err := WriteJobs(p); err != nil {
		t.Fatal(err)
	}
	if err := p.Save(); err != nil {
		t.Fatal(err)
	}

	return p
}

func sprintf(f string, a ...any) string {
	return strings.TrimSpace(fmtSprintf(f, a...))
}

// editJob applies a textual substitution to the generated pack.job, the
// way a researcher with an editor would.
func editJob(t *testing.T, p *Plan, old, new string) {
	t.Helper()
	editFile(t, p, packJob, old, new)
}

// editFile is editJob for any generated file in the session.
func editFile(t *testing.T, p *Plan, name, old, new string) {
	t.Helper()
	path := filepath.Join(p.dir, name)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), old) {
		t.Fatalf("%s does not contain %q", name, old)
	}
	s := strings.Replace(string(b), old, new, 1)
	if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

func problems(f []Finding) []string {
	var out []string
	for _, x := range f {
		if x.Problem {
			out = append(out, x.Msg)
		}
	}
	return out
}

func wantProblem(t *testing.T, f []Finding, substr string) {
	t.Helper()
	for _, m := range problems(f) {
		if strings.Contains(m, substr) {
			return
		}
	}
	t.Errorf("no problem mentioning %q; got %v", substr, problems(f))
}

func TestReviewIsQuietOnAFreshSession(t *testing.T) {
	p := newSession(t, 6, 10<<30)

	if got := problems(Review(p, 5<<30)); len(got) != 0 {
		t.Errorf("a freshly generated session has problems: %v", got)
	}
}

// Each subtest is one of the four things the December 2026 pilot got wrong
// by hand.  They were all visible in the files before anything was
// submitted, which is the whole argument for this verb existing.
func TestReviewCatchesThePilotsMistakes(t *testing.T) {
	t.Run("array range wider than the shards", func(t *testing.T) {
		p := newSession(t, 6, 10<<30)
		editJob(t, p, "--array=1-6%6", "--array=1-48%12")
		wantProblem(t, Review(p, 5<<30), "--array=1-48 but shards holds 6")
	})

	t.Run("array range narrower than the shards", func(t *testing.T) {
		p := newSession(t, 6, 10<<30)
		editJob(t, p, "--array=1-6%6", "--array=1-4%4")
		wantProblem(t, Review(p, 5<<30), "--array=1-4 but shards holds 6")
	})

	t.Run("a day-long time limit cannot backfill", func(t *testing.T) {
		p := newSession(t, 6, 1<<30)
		editJob(t, p, "--time="+p.PackTime.Slurm(), "--time=1-00:00:00")
		wantProblem(t, Review(p, 5<<30), "will not backfill")
	})

	t.Run("a time limit under the work", func(t *testing.T) {
		p := newSession(t, 2, 500<<30)
		editJob(t, p, "--time="+p.PackTime.Slurm(), "--time=00:10:00")
		wantProblem(t, Review(p, 5<<30), "is under the")
	})

	t.Run("the profile drifted", func(t *testing.T) {
		p := newSession(t, 4, 10<<30)
		editJob(t, p, "'test-profile'", "'elm'")
		wantProblem(t, Review(p, 5<<30), `profile "test-profile"`)
	})

	t.Run("the bucket drifted", func(t *testing.T) {
		p := newSession(t, 4, 10<<30)
		editJob(t, p, "'test-bucket'", "'other-bucket'")
		wantProblem(t, Review(p, 5<<30), `bucket "test-bucket"`)
	})

	t.Run("throttle over the write cap", func(t *testing.T) {
		p := newSession(t, 40, 10<<30)
		editJob(t, p, "--array=1-40%12", "--array=1-40%40")
		wantProblem(t, Review(p, 5<<30), "over the 24 the service allows")
	})
}

func TestReviewCatchesAMissingOrEmptyShardList(t *testing.T) {
	t.Run("deleted", func(t *testing.T) {
		p := newSession(t, 4, 10<<30)
		if err := os.Remove(filepath.Join(p.dir, p.Shards[2].List())); err != nil {
			t.Fatal(err)
		}
		wantProblem(t, Review(p, 5<<30), "shard-003.nul is missing or empty")
	})

	// An empty list is a successful s3up run that archives nothing, so
	// it has to be a problem rather than a quiet no-op.
	t.Run("emptied", func(t *testing.T) {
		p := newSession(t, 4, 10<<30)
		if err := os.WriteFile(filepath.Join(p.dir, p.Shards[1].List()), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		wantProblem(t, Review(p, 5<<30), "shard-002.nul is missing or empty")
	})

	t.Run("truncated", func(t *testing.T) {
		p := newSession(t, 4, 10<<30)
		if err := WritePathList(filepath.Join(p.dir, p.Shards[0].List()),
			[]Entry{{Size: 1, Path: "/src/only-one"}}); err != nil {
			t.Fatal(err)
		}
		wantProblem(t, Review(p, 5<<30), "holds 1 paths but the plan records 2")
	})
}

// With --keep-failed a retry writes to shard-017.try2/, so the prefix is
// no longer derivable from the shard number.  The job reads it from a
// file, and review checks the file still agrees with the plan.
func TestReviewCatchesAPrefixThatDisagreesWithThePlan(t *testing.T) {
	p := newSession(t, 3, 10<<30)

	pf := filepath.Join(p.dir, shardsDir, "shard-002.prefix")
	if err := os.WriteFile(pf, []byte("packs/somewhere-else/shard-002/\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	wantProblem(t, Review(p, 5<<30), "shard-002.prefix says")
}

func TestReviewReportsTheBufferBudget(t *testing.T) {
	p := newSession(t, 2, 10<<30)
	p.ConcurrentObjects = 2
	p.ConcurrentParts = 3

	var found string
	for _, f := range Review(p, 5<<30) {
		if strings.Contains(f.Msg, "buffer per task") {
			found = f.Msg
		}
	}
	// 2 objects x (3 parts + 1) x 5GiB
	if !strings.Contains(found, "40GiB") {
		t.Errorf("buffer note is %q, want it to say 40GiB", found)
	}
}

func TestPlanRoundTrip(t *testing.T) {
	p := newSession(t, 3, 7<<30)

	got, err := LoadPlan(p.dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.Label != p.Label || got.Bucket != p.Bucket || got.Prefix != p.Prefix {
		t.Errorf("identity did not survive: %+v", got)
	}
	if len(got.Shards) != len(p.Shards) {
		t.Fatalf("%d shards, want %d", len(got.Shards), len(p.Shards))
	}
	for i := range p.Shards {
		if got.Shards[i] != p.Shards[i] {
			t.Errorf("shard %d is %+v, want %+v", i, got.Shards[i], p.Shards[i])
		}
	}
	if got.PackTime != p.PackTime || got.ShardSize != p.ShardSize {
		t.Errorf("sizes did not survive: %s %s", got.PackTime, got.ShardSize)
	}
	if got.Site.ConcurrentWriteCap != p.Site.ConcurrentWriteCap {
		t.Errorf("site did not survive: %+v", got.Site)
	}
}

func TestPlanRefusesAnUnknownFormat(t *testing.T) {
	p := newSession(t, 1, 1<<30)

	path := filepath.Join(p.dir, planFile)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s := strings.Replace(string(b), `"format": 1`, `"format": 99`, 1)
	if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadPlan(p.dir); err == nil {
		t.Error("loaded a plan with an unknown format")
	}
}

// The generated job has to be valid shell before anything else about it
// matters, and the values in it are interpolated from a filesystem and a
// bucket name, neither of which is under the generator's control.
func TestGeneratedJobIsValidShell(t *testing.T) {
	p := newSession(t, 2, 1<<30)
	p.Bucket = "bucket'with-quote"
	p.Profile = "profile with space"
	p.S3up = "/opt/odd dir/s3up"
	if err := WriteJobs(p); err != nil {
		t.Fatal(err)
	}

	for _, f := range []string{packJob, submitSh, verifyJob, verifySh} {
		b, err := os.ReadFile(filepath.Join(p.dir, f))
		if err != nil {
			t.Fatal(err)
		}
		if err := bashParses(t, string(b)); err != nil {
			t.Errorf("%s is not valid shell: %s", f, err)
		}
	}
}

// TestReviewChecksum checks that review catches a checksum s3up would
// refuse, and a pack.job whose -checksum has drifted from the plan.
func TestReviewChecksum(t *testing.T) {
	dir, code, stderr := prepRun(t)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	jobPath := filepath.Join(dir, packJob)
	job, err := os.ReadFile(jobPath)
	if err != nil {
		t.Fatal(err)
	}

	problems := func() []string {
		var out []string
		for _, f := range Review(p, int64(DefaultPartSize)) {
			if f.Problem {
				out = append(out, f.Msg)
			}
		}
		return out
	}

	edited := strings.Replace(string(job), "'SHA256'", "'CRC32C'", 1)
	if edited == string(job) {
		t.Fatal("premise: pack.job carries no -checksum 'SHA256'")
	}
	if err := os.WriteFile(jobPath, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := problems(); len(got) != 1 || !strings.Contains(got[0], "does not pass the plan's -checksum SHA256") {
		t.Fatalf("drifted -checksum: %q", got)
	}

	p.Checksum = "SHA-256"
	if got := problems(); len(got) != 1 || !strings.Contains(got[0], `checksum "SHA-256" is not one s3up accepts`) {
		t.Fatalf("invalid plan checksum: %q", got)
	}
}

// TestReviewVerifyJob checks that review reads verify.job from disk with the
// same suspicion as pack.job, plus the checks that are its own.
func TestReviewVerifyJob(t *testing.T) {
	for _, tc := range []struct {
		name     string
		old, new string
		want     string
		others   bool // other problems are expected too
	}{
		{"array drift", "--array=1-3%3", "--array=1-4%3", "verify.job says --array=1-4", false},
		{"profile drift", "'test-profile'", "'other'", `verify.job does not mention the plan's profile "test-profile"`, false},
		{"bucket drift", "'test-bucket'", "'other'", `verify.job does not mention the plan's bucket "test-bucket"`, false},
		{"one member only", "    -run-prefix", "    -member x \\\n    -run-prefix", "passes -member", false},
		{"not verify-only", "-extract -verify-only", "-extract", "does not run s3up -extract -verify-only", false},
		{"time over the partition", "--time=", "--time=3-00:00:00\n#OLD --time=", "verify.job --time=3-00:00:00 is over", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newSession(t, 3, 1<<30)
			editFile(t, p, verifyJob, tc.old, tc.new)
			f := Review(p, int64(DefaultPartSize))
			wantProblem(t, f, tc.want)
			if n := len(problems(f)); n != 1 && !tc.others {
				t.Errorf("%d problems, want 1: %v", n, problems(f))
			}
		})
	}

	t.Run("read budget", func(t *testing.T) {
		p := newSession(t, 30, 1<<30)
		p.VerifyConcurrentObjects = 3 // 12 tasks x 3 volumes = 36 reads
		if err := WriteJobs(p); err != nil {
			t.Fatal(err)
		}
		wantProblem(t, Review(p, int64(DefaultPartSize)),
			"verify.job: 12 tasks x 3 volumes = 36 concurrent reads, over the 24")
	})

	t.Run("missing", func(t *testing.T) {
		p := newSession(t, 3, 1<<30)
		if err := os.Remove(filepath.Join(p.dir, verifyJob)); err != nil {
			t.Fatal(err)
		}
		wantProblem(t, Review(p, int64(DefaultPartSize)), "verify.job: ")
	})

	t.Run("older session", func(t *testing.T) {
		p := newSession(t, 3, 1<<30)
		p.VerifyThrottle = 0
		os.Remove(filepath.Join(p.dir, verifyJob))
		f := Review(p, int64(DefaultPartSize))
		if got := problems(f); len(got) != 0 {
			t.Errorf("a session from before verify.job has problems: %v", got)
		}
		var noted bool
		for _, x := range f {
			noted = noted || strings.Contains(x.Msg, "predates verify.job")
		}
		if !noted {
			t.Error("review does not say the session predates verify.job")
		}
	})
}
