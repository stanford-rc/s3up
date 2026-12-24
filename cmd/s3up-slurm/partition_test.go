package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// sherlockPartitions are the records scontrol and sacctmgr gave for
// Sherlock's service and owners partitions on 2026-12-19, trimmed to the
// fields read, plus an owner partition shaped like a real one under a
// made-up name, and two invented edge cases.
var sherlockPartitions = map[string]string{
	"service":     "PartitionName=service AllowQos=normal,system Default=NO QoS=service DefaultTime=01:00:00 MaxTime=2-00:00:00 OverSubscribe=FORCE:4 PreemptMode=OFF State=UP",
	"qos-service": "service|2|4|cpu=16,mem=16G",
	"owners":      "PartitionName=owners AllowQos=normal,system QoS=owners MaxTime=2-00:00:00 PreemptMode=REQUEUE State=UP",
	"qos-owners":  "owners||3000|cpu=16384",
	"mylab":       "PartitionName=mylab AllowQos=normal,high_p,system QoS=owner MaxTime=7-00:00:00 PreemptMode=OFF State=UP",
	"qos-owner":   "owner|||",
	"open":        "PartitionName=open QoS=N/A MaxTime=UNLIMITED PreemptMode=OFF",
	"short":       "PartitionName=short QoS=N/A MaxTime=00:45:00 PreemptMode=OFF",
}

func TestParseSlurmTimeAndMem(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"2-00:00:00": 48 * time.Hour,
		"7-00:00:00": 7 * 24 * time.Hour,
		"01:00:00":   time.Hour,
		"45:00":      45 * time.Minute,
		"30":         30 * time.Minute,
		"1-12":       36 * time.Hour,
	} {
		if got, ok := parseSlurmTime(in); !ok || got != want {
			t.Errorf("time %q: %v %v, want %v", in, got, ok, want)
		}
	}
	for in, want := range map[string]ByteSize{
		"16G":   16 << 30,
		"8G":    8 << 30,
		"500M":  500 << 20,
		"16000": 16000 << 20,
		"2T":    2 << 40,
	} {
		if got, ok := parseSlurmMem(in); !ok || got != want {
			t.Errorf("mem %q: %v %v, want %v", in, got, ok, want)
		}
	}
	for _, bad := range []string{"", "G", "lots", "-1G"} {
		if _, ok := parseSlurmMem(bad); ok {
			t.Errorf("mem %q accepted", bad)
		}
	}
}

func TestReadPartition(t *testing.T) {
	fakePartitions(t, sherlockPartitions)
	for _, tc := range []struct {
		name string
		want Partition
	}{
		{"service", Partition{Name: "service", MaxTime: Duration(48 * time.Hour), PreemptMode: "OFF", QOS: "service",
			MaxJobs: 2, MaxSubmit: 4, MaxCPUs: 16, MaxMem: 16 << 30}},
		{"owners", Partition{Name: "owners", MaxTime: Duration(48 * time.Hour), PreemptMode: "REQUEUE", QOS: "owners",
			MaxSubmit: 3000, MaxCPUs: 16384}},
		{"mylab", Partition{Name: "mylab", MaxTime: Duration(7 * 24 * time.Hour), PreemptMode: "OFF", QOS: "owner"}},
		{"open", Partition{Name: "open", PreemptMode: "OFF"}},
	} {
		got, err := readPartition(tc.name)
		if err != nil || got != tc.want {
			t.Errorf("%s: %+v %v\nwant %+v", tc.name, got, err, tc.want)
		}
	}
	if pt, _ := readPartition("owners"); !pt.Preempts() {
		t.Error("owners does not preempt")
	}
	if pt, _ := readPartition("service"); pt.Preempts() {
		t.Error("service preempts")
	}

	if _, err := readPartition("nope"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("unknown partition: %v", err)
	}

	// A QOS that cannot be read leaves the limits unknown, not zero.
	t.Setenv("FAKE_SACCTMGR_EXIT", "1")
	got, err := readPartition("service")
	if err != nil || !got.LimitsUnknown || got.MaxSubmit != 0 || got.MaxTime != Duration(48*time.Hour) {
		t.Errorf("sacctmgr broken: %+v %v", got, err)
	}
}

// prepWith runs prep with the given extra arguments against a fake bucket
// and returns its exit status, output and session directory, if any.
func prepWith(t *testing.T, sizes []int, extra ...string) (int, string, string, string) {
	t.Helper()
	fakeEnv(t, s3fake.New(t, "b"))
	src := t.TempDir()
	for i, n := range sizes {
		if err := os.WriteFile(filepath.Join(src, sprintf("f%d", i)), make([]byte, n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	args := append([]string{"prep", "-session-root", root}, extra...)
	code, stdout, stderr := runCmd(append(args, src, "b/packs/")...)
	dirs, _ := filepath.Glob(filepath.Join(root, "*"))
	if code != 0 && len(dirs) != 0 {
		t.Errorf("a failed prep left %q", dirs)
	}
	dir := ""
	if len(dirs) == 1 {
		dir = dirs[0]
	}
	return code, stdout, stderr, dir
}

func TestPrepRequiresPartition(t *testing.T) {
	fakePartitions(t, sherlockPartitions)

	code, _, stderr, _ := prepWith(t, []int{10})
	if code != 1 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	mustContain(t, stderr, "-partition is required", "partitions you can see:",
		"  normal           max 2-00:00:00", "  service          max 2-00:00:00")
	if strings.Count(stderr, "normal ") != 1 {
		t.Errorf("sinfo's repeated lines were not collapsed:\n%s", stderr)
	}

	code, _, stderr, _ = prepWith(t, []int{10}, "-partition", "nope")
	if code != 1 || !strings.Contains(stderr, "-partition nope:") || !strings.Contains(stderr, "not found") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
}

// TestPrepService preps the run that was refused on Sherlock: three
// shards on service, whose QOS allows two running and four queued.
func TestPrepService(t *testing.T) {
	fakePartitions(t, sherlockPartitions)
	code, stdout, stderr, dir := prepWith(t, []int{1000, 1000, 1000}, "-partition", "service", "-shard-size", "1000")
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout,
		"Partition:        service: max 2-00:00:00, QOS service per user: 2 running, 4 queued, 16 CPUs, 16GiB",
		"pack and verify together are 6 tasks, over the 4 jobs partition service lets you have queued at once",
		"partition service runs at most 2 of your jobs at once",
		"3 tasks x 8G memory is over the 16GiB partition service allows you at once",
	)
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p.PartitionFacts.MaxSubmit != 4 || p.PartitionFacts.QOS != "service" {
		t.Errorf("recorded facts %+v", p.PartitionFacts)
	}

	// -then-verify would put six tasks against a limit of four: refused
	// before anything is submitted.
	slurm := newFakeSlurm(t)
	code, stdout, stderr = runCmd("submit", "-session-root", filepath.Dir(dir), "-then-verify", p.Label)
	if code != 1 || len(slurm.calls()) != 0 {
		t.Fatalf("exit %d, %d sbatch calls: %s%s", code, len(slurm.calls()), stdout, stderr)
	}
	mustContain(t, stderr, "-then-verify would queue 3 pack and 3 verify tasks, over the 4 jobs partition service")

	// The pack array alone fits.
	code, stdout, stderr = runCmd("submit", "-session-root", filepath.Dir(dir), p.Label)
	if code != 0 || len(slurm.calls()) != 1 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
}

func TestPrepPartitionTime(t *testing.T) {
	fakePartitions(t, sherlockPartitions)

	// A shard that would want far longer than short's 45 minutes is
	// capped at the partition's limit, not the site's two days.
	code, stdout, stderr, dir := prepWith(t, []int{1000}, "-partition", "short")
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	p, _ := LoadPlan(dir)
	// 100 GiB at 1 MiB/s is over a day of transfer.
	if got := deriveTime(100<<30, 1<<20, p.maxTime()); time.Duration(got) != 45*time.Minute {
		t.Errorf("capped at %s, want 45m", got.Slurm())
	}

	// An owner partition's seven days is the cap there.
	_, _, _, dir = prepWith(t, []int{1000}, "-partition", "mylab")
	p, _ = LoadPlan(dir)
	if p.maxTime() != 7*24*time.Hour {
		t.Errorf("mylab cap %v", p.maxTime())
	}

	// With no partition limit the site's cap still applies.
	_, _, _, dir = prepWith(t, []int{1000}, "-partition", "open")
	p, _ = LoadPlan(dir)
	if p.maxTime() != time.Duration(p.Site.MaxTime) || p.maxTime() == 0 {
		t.Errorf("open cap %v", p.maxTime())
	}
	mustContain(t, describePartition(p.PartitionFacts), "max UNLIMITED")
}

func TestPrepOwnersPreempts(t *testing.T) {
	fakePartitions(t, sherlockPartitions)
	code, stdout, stderr, _ := prepWith(t, []int{1000}, "-partition", "owners")
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "preempts (REQUEUE)",
		"partition owners preempts jobs (PreemptMode=REQUEUE): a preempted pack task is requeued")
}

// TestReviewReadsPartitionAgain checks that review uses today's limits,
// falls back to what prep recorded when Slurm cannot be asked, and catches
// a job file edited to another partition.
func TestReviewReadsPartitionAgain(t *testing.T) {
	fakePartitions(t, sherlockPartitions)
	_, _, _, dir := prepWith(t, []int{1000, 1000, 1000, 1000, 1000}, "-partition", "owners", "-shard-size", "1000")
	p, _ := LoadPlan(dir)
	root := filepath.Dir(dir)

	// The QOS has since been tightened to four queued jobs.
	fakePartitions(t, map[string]string{
		"owners":     sherlockPartitions["owners"],
		"qos-owners": "owners||4|",
	})
	code, stdout, stderr := runCmd("review", "-session-root", root, p.Label)
	if code != 1 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "the pack array is 5 tasks, over the 4 jobs partition owners lets you have queued at once")

	// Slurm unreachable: what prep recorded (3000) is checked, and a
	// note says so.
	fakePartitions(t, map[string]string{})
	if err := os.Remove(filepath.Join(os.Getenv("FAKE_PARTITIONS"), "owners")); err == nil {
		t.Fatal("owners should not be in the default partitions")
	}
	code, stdout, stderr = runCmd("review", "-session-root", root, p.Label)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "could not read partition owners from Slurm", "checked against what prep recorded")

	// A hand edit to another partition.
	fakePartitions(t, sherlockPartitions)
	b, _ := os.ReadFile(filepath.Join(dir, packJob))
	edited := strings.Replace(string(b), "#SBATCH --partition=owners", "#SBATCH --partition=normal", 1)
	if edited == string(b) {
		t.Fatal("pack.job has no --partition=owners line to edit")
	}
	os.WriteFile(filepath.Join(dir, packJob), []byte(edited), 0o644)
	code, stdout, _ = runCmd("review", "-session-root", root, p.Label)
	if code != 1 {
		t.Fatalf("exit %d: %s", code, stdout)
	}
	mustContain(t, stdout, "pack.job says --partition=normal but the plan was made for owners; prep again for normal")
}

// TestPrepCapsTimeAtPartition checks the derived --time in the job files
// stops at the partition's limit.
func TestPrepCapsTimeAtPartition(t *testing.T) {
	fakePartitions(t, sherlockPartitions)
	// At one byte a second, 1000 bytes with headroom is 50 minutes.
	site := filepath.Join(t.TempDir(), "site.json")
	if err := os.WriteFile(site, []byte(`{"assumed_rate_per_second": 1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr, dir := prepWith(t, []int{1000}, "-partition", "short", "-site", site)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	p, _ := LoadPlan(dir)
	if time.Duration(p.PackTime) != 45*time.Minute || time.Duration(p.VerifyTime) != 45*time.Minute {
		t.Errorf("pack %s verify %s, want 00:45:00", p.PackTime.Slurm(), p.VerifyTime.Slurm())
	}
	b, _ := os.ReadFile(filepath.Join(dir, packJob))
	mustContain(t, string(b), "#SBATCH --time=00:45:00")
}

func TestPartitionOddities(t *testing.T) {
	fakePartitions(t, map[string]string{
		"alias":       "PartitionName=other QoS=N/A MaxTime=1:00:00 PreemptMode=OFF",
		"service":     sherlockPartitions["service"],
		"qos-service": sherlockPartitions["qos-service"],
	})
	// scontrol answering about a different partition is not an answer.
	if _, err := readPartition("alias"); err == nil {
		t.Error("a record for another partition was accepted")
	}

	// Eight CPUs a task: three tasks are over service's sixteen.
	code, stdout, stderr, _ := prepWith(t, []int{1000, 1000, 1000}, "-partition", "service",
		"-shard-size", "1000", "-cpus-per-task", "8")
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "3 tasks x 8 CPUs is over the 16 CPUs partition service allows you at once")

	// Limits that could not be read are said to be unchecked.
	t.Setenv("FAKE_SACCTMGR_EXIT", "1")
	code, stdout, stderr, _ = prepWith(t, []int{1000}, "-partition", "service")
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "QOS service (limits not read)",
		"could not read the limits of QOS service, so partition service's per-user limits were not checked")
}

// -shard-files divides a tree of small files that -shard-size would leave
// in one shard, and the pack job's --time counts the files.
func TestPrepShardFiles(t *testing.T) {
	fakePartitions(t, sherlockPartitions)
	sizes := []int{10, 10, 10, 10, 10}

	code, stdout, stderr, dir := prepWith(t, sizes, "-partition", "service")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	mustContain(t, stdout, "1 of up to 100GiB (largest ")
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Shards) != 1 || p.ShardFiles != 0 {
		t.Errorf("%d shards, limit %d; want 1 and no limit", len(p.Shards), p.ShardFiles)
	}
	all := p.Files

	code, stdout, stderr, dir = prepWith(t, sizes, "-partition", "service", "-shard-files", "2")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	mustContain(t, stdout, "of up to 100GiB or 2 files (largest ", "most files 2)")
	if p, err = LoadPlan(dir); err != nil {
		t.Fatal(err)
	}
	if want := (all + 1) / 2; len(p.Shards) != want || p.ShardFiles != 2 {
		t.Errorf("%d shards, limit %d; want %d of 2", len(p.Shards), p.ShardFiles, want)
	}
	job, err := os.ReadFile(filepath.Join(dir, packJob))
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, string(job), sprintf("--array=1-%d%%", len(p.Shards)), " in 2 files\n# and the limit is ")

	code, _, stderr, _ = prepWith(t, sizes, "-partition", "service", "-shard-files", "-1")
	if code == 0 || !strings.Contains(stderr, "-shard-files must be at least 1") {
		t.Errorf("exit %d: %s", code, stderr)
	}

	// 1 file/s: five files or more need over an hour with the headroom
	// only if they are counted
	site := filepath.Join(t.TempDir(), "site.json")
	if err := os.WriteFile(site, []byte(`{"assumed_files_per_second": 1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	many := make([]int, 1300)
	code, _, stderr, dir = prepWith(t, many, "-partition", "service", "-site", site)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if p, err = LoadPlan(dir); err != nil {
		t.Fatal(err)
	}
	if got := time.Duration(p.PackTime); got != 75*time.Minute {
		t.Errorf("pack time %s for %d files at 1/s, want 1h15m", got, p.Files)
	}
	if got := time.Duration(p.VerifyTime); got != 30*time.Minute {
		t.Errorf("verify time %s, want the 30m minimum", got)
	}
}

// Review holds a pack job's --time against the files as well as the bytes,
// and says when a shard holds a great many.
func TestReviewCountsFiles(t *testing.T) {
	fakePartitions(t, sherlockPartitions)
	code, _, stderr, dir := prepWith(t, []int{10}, "-partition", "service")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	find := func() string {
		var b strings.Builder
		Report(&b, append(walkFindings(p), Review(p, 5<<30)...))
		return b.String()
	}
	p.Shards[0].Files = manyFiles - 1
	if out := find(); strings.Contains(out, "-shard-files") {
		t.Errorf("a note for %d files:\n%s", manyFiles-1, out)
	}
	p.Shards[0].Files = manyFiles
	out := find()
	mustContain(t, out, "note     a shard holds 500000 files", "-shard-files",
		packJob+" --time=00:30:00 is under the ", "in 500000 files) needs at 40MiB/s and 200 files/s")
	if strings.Contains(out, verifyJob+" --time") {
		t.Errorf("verify is held to the file count:\n%s", out)
	}
	p.Site.AssumedFileRate = 0
	if out := find(); strings.Contains(out, "is under the") {
		t.Errorf("a plan with no file rate is held to one:\n%s", out)
	}
}
