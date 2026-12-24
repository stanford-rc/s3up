package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// Shards are grouped in order up to the target, never split, and a shard
// over the target has a group to itself.
func TestGroupShards(t *testing.T) {
	sh := func(n int, b int64) PatchShard { return PatchShard{Shard: n, Bytes: b} }
	groups := groupShards([]PatchShard{sh(1, 400), sh(2, 500), sh(3, 200), sh(4, 1500), sh(5, 100)}, 1000, 0)
	var got [][]int
	for i, g := range groups {
		if g.Number != i+1 {
			t.Errorf("group %d is numbered %d", i+1, g.Number)
		}
		var ns []int
		for _, s := range g.Shards {
			ns = append(ns, s.Shard)
		}
		got = append(got, ns)
	}
	want := [][]int{{1, 2}, {3}, {4}, {5}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("groups %v, want %v", got, want)
	}
	if groups := groupShards([]PatchShard{sh(1, 300), sh(2, 700)}, 1000, 0); len(groups) != 1 {
		t.Errorf("shards that fit exactly make %d groups", len(groups))
	}

	// and up to -shard-files, counted afresh in each group
	fs := func(n, files int) PatchShard { return PatchShard{Shard: n, Bytes: 1, Files: files} }
	got = nil
	for _, g := range groupShards([]PatchShard{fs(1, 4), fs(2, 6), fs(3, 9), fs(4, 1), fs(5, 20), fs(6, 1)}, 1000, 10) {
		var ns []int
		for _, s := range g.Shards {
			ns = append(ns, s.Shard)
		}
		got = append(got, ns)
	}
	if want := [][]int{{1, 2}, {3, 4}, {5}, {6}}; !reflect.DeepEqual(got, want) {
		t.Errorf("groups by files %v, want %v", got, want)
	}

	// the slowest group to pack is not always the largest
	r := &Round{Groups: []PatchGroup{{Shards: []PatchShard{{Bytes: 9000, Files: 1}}}, {Shards: []PatchShard{{Bytes: 10, Files: 60}, {Bytes: 10, Files: 40}}}}}
	if got := r.packWork(Site{AssumedRate: 1000, AssumedFileRate: 10}); got != 10020 {
		t.Errorf("packWork = %d, want 10020", got)
	}
}

// planPatch sends what can be read now, and leaves out the rest with a
// reason.
func TestPlanPatch(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, size int) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, bytes.Repeat([]byte("x"), size), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	fixed := write("fixed", 10)
	// skipped as missing or not regular, and regular files now: still
	// left out, as the run's record says what they were
	write("was-missing", 5)
	write("was-a-link", 5)
	changed := write("changed", 20)
	// a path that is not valid UTF-8 goes in path_b64; path holds only a
	// printable spelling of it
	raw := write("odd\xffname", 7)
	still := write("still", 30)
	gone := filepath.Join(dir, "gone")
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	rec := func(path, reason string) packmanifest.SkippedRecord {
		return packmanifest.SkippedRecord{Type: "skipped", Key: strings.TrimPrefix(path, "/"), Path: path, Reason: reason}
	}
	ch := &packrun.Chain{Runs: []packrun.Run{{Prefix: "p/", Manifest: &packmanifest.Manifest{
		Skipped: []packmanifest.SkippedRecord{
			rec(fixed, packmanifest.SkipError),
			rec(changed, packmanifest.SkipChanged),
			{Type: "skipped", Key: "odd%FFname", NameB64: packmanifest.EncodeIfDiffers(strings.TrimPrefix(raw, "/"), ""),
				Path: packmanifest.Printable(raw), PathB64: packmanifest.EncodeIfDiffers(raw, ""), Reason: packmanifest.SkipError},
			rec(still, packmanifest.SkipError),
			rec(gone, packmanifest.SkipError),
			rec(sub, packmanifest.SkipChanged),
			rec(filepath.Join(dir, "was-missing"), packmanifest.SkipMissing),
			rec(filepath.Join(dir, "was-a-link"), packmanifest.SkipNotRegular),
			{Type: "skipped", Path: filepath.Join(dir, "unkeyed"), Reason: packmanifest.SkipError},
		},
	}}}}
	readCheck := func(p string) error {
		if p == still || p == sub {
			return errors.New("permission denied")
		}
		return nil
	}
	send, left, counts := planPatch(ch, readCheck)
	// a directory needs no read, and is sent as a header alone
	if want := []Entry{{Size: 10, Path: fixed}, {Size: 20, Path: changed}, {Size: 7, Path: raw}, {Path: sub}}; !reflect.DeepEqual(send, want) {
		t.Errorf("sends %+v, want %+v", send, want)
	}
	if want := (LeftOut{Missing: 2, NotRegular: 1, Unreadable: 1, Unkeyed: 1}); counts != want {
		t.Errorf("left out %+v, want %+v", counts, want)
	}
	reasons := map[string]string{}
	for _, l := range left {
		reasons[filepath.Base(l.path)] = l.reason
	}
	for name, want := range map[string]string{
		"still": "unreadable", "gone": "missing", "sub": "",
		"was-missing": "missing", "was-a-link": "not-regular", "unkeyed": "unkeyed",
	} {
		if reasons[name] != want {
			t.Errorf("%s left out as %q, want %q", name, reasons[name], want)
		}
	}
}

// A group's verdict needs every one of its runs to have closed.
func TestGroupVerdict(t *testing.T) {
	dir := t.TempDir()
	prefixes := []string{"packs/shard-001.patch-1/", "packs/shard-003.patch-1/"}
	closing := func(prefix, how string) string {
		switch how {
		case "ok":
			return "2026/12/19 05:22:08 pack run b/" + prefix + " complete: 1 volumes, 2 members, 0 skipped, 0 tombstones\n"
		case "skips":
			return "2026/12/19 05:22:08 pack run b/" + prefix + " is complete, but some inputs could not be read: " +
				"1 volumes, 1 members, 1 skipped (1 error), 0 tombstones; see the skipped records in its manifest\n"
		case "bad":
			return "2026/12/19 05:22:08 pack run b/" + prefix + " is incomplete: no manifest was written\n"
		case "verified":
			return "2026/12/19 05:22:08 verified 2 members in 1 volumes of b/" + prefix + "\n"
		}
		return ""
	}
	for _, tc := range []struct {
		name, kind string
		log        string
		verdict    string
		skipped    int
		members    int
	}{
		{"both packed", kindPack, closing(prefixes[0], "ok") + "[]\n" + closing(prefixes[1], "ok"), "packed", 0, 4},
		{"one skipped", kindPack, closing(prefixes[0], "ok") + closing(prefixes[1], "skips"), "packed, skipped inputs", 1, 3},
		{"one incomplete", kindPack, closing(prefixes[0], "ok") + closing(prefixes[1], "bad"), "pack incomplete", 0, 2},
		{"killed after one", kindPack, closing(prefixes[0], "ok"), "", 0, 2},
		{"another shard's line", kindPack, closing(prefixes[0], "ok") + closing("packs/shard-002.patch-1/", "ok"), "", 0, 2},
		{"both verified", kindVerify, closing(prefixes[0], "verified") + closing(prefixes[1], "verified"), "verified", 0, 0},
		{"one verified", kindVerify, closing(prefixes[1], "verified"), "no verified line", 0, 0},
		{"a longer prefix is not this one", kindVerify, closing(prefixes[0], "verified") +
			"verified 2 members in 1 volumes of b/" + prefixes[1] + "x/\n", "no verified line", 0, 0},
		{"empty", kindVerify, "", "", 0, 0},
	} {
		path := filepath.Join(dir, "log")
		if err := os.WriteFile(path, []byte(tc.log), 0o644); err != nil {
			t.Fatal(err)
		}
		v, s, m := groupVerdict(path, tc.kind, "b", prefixes)
		if v != tc.verdict || s != tc.skipped || m != tc.members {
			t.Errorf("%s: got %q, %d skipped, %d members; want %q, %d, %d", tc.name, v, s, m, tc.verdict, tc.skipped, tc.members)
		}
	}
	if v, _, _ := groupVerdict(filepath.Join(dir, "none"), kindPack, "b", prefixes); v != "" {
		t.Errorf("a missing log reads as %q", v)
	}
}

// The session's stage once it has rounds.
func TestWithRounds(t *testing.T) {
	done := taskState{State: "COMPLETED"}
	rv := func(n int, pack, verify string, groups ...groupState) roundView {
		return roundView{
			round:  &Round{Number: n},
			pack:   arrayView{Kind: kindPack, ID: pack},
			verify: arrayView{Kind: kindVerify, ID: verify},
			groups: groups,
		}
	}
	g := func(pack, verify taskState, members int) groupState {
		pack.Members = members
		return groupState{Pack: pack, Verify: verify}
	}
	for _, tc := range []struct {
		name   string
		base   string
		skips  int
		rounds []roundView
		want   string
	}{
		{"no rounds", "verified, 3 skipped", 3, nil, "verified, 3 skipped"},
		{"prepped", "verified, 3 skipped", 3, []roundView{rv(1, "", "")}, "verified, 3 skipped; patch 1 prepped"},
		{"queued", "verified, 3 skipped", 3,
			[]roundView{rv(2, "7", "", g(taskState{State: "PENDING"}, taskState{}, 0))},
			"verified, 3 skipped; patch 2 queued"},
		{"patching", "verified, 3 skipped", 3,
			[]roundView{rv(1, "7", "8", g(done, taskState{State: "PENDING"}, 1), g(taskState{State: "RUNNING"}, taskState{State: "PENDING"}, 0))},
			"verified, 3 skipped; patching 1 (1 of 2 done)"},
		{"failed", "verified, 3 skipped", 3,
			[]roundView{rv(1, "7", "8", g(done, done, 1), g(taskState{State: "FAILED"}, taskState{State: "CANCELLED"}, 0))},
			"verified, 3 skipped; patch 1 failed (1 of 2 groups)"},
		{"not verified", "verified, 3 skipped", 3, []roundView{rv(1, "7", "", g(done, taskState{}, 3))},
			"verified, 3 skipped; patch 1 packed, not verified"},
		{"verifying", "verified, 3 skipped", 3, []roundView{rv(1, "7", "8", g(done, taskState{State: "RUNNING"}, 3))},
			"verified, 3 skipped; verifying patch 1 (0 of 1 done)"},
		{"patched", "verified, 3 skipped", 3, []roundView{rv(1, "7", "8", g(done, done, 3))}, "verified (patched)"},
		{"patched, some left", "verified, 3 skipped", 3, []roundView{rv(1, "7", "8", g(done, done, 2))},
			"verified (patched), 1 skipped"},
		{"two rounds", "verified, 3 skipped", 3,
			[]roundView{rv(1, "7", "8", g(done, done, 2)), rv(2, "9", "10", g(done, done, 1))},
			"verified (patched)"},
		{"unverified base", "packed, not verified, 3 skipped", 3, []roundView{rv(1, "7", "8", g(done, done, 3))},
			"packed, not verified, 3 skipped; patch 1 verified"},
	} {
		if got := withRounds(tc.base, tc.skips, tc.rounds); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
	for stage, want := range map[string]bool{
		"verified (patched)":                    true,
		"verified (patched), 1 skipped":         true,
		"verified, 3 skipped; patch 1 prepped":  false,
		"verified, 3 skipped; patch 1 verified": false,
	} {
		if isVerified(stage) != want {
			t.Errorf("isVerified(%q) = %v", stage, !want)
		}
	}
}

// patchTree preps a session over four 1000-byte files in two shards, with
// s3up the given build, against its own fake bucket.
func patchTree(t *testing.T, bin string) (dir, root string, p *Plan) {
	t.Helper()
	return patchTreeOn(t, s3fake.New(t, "b"), bin)
}

// patchTreeOn is patchTree against the fake server f.
func patchTreeOn(t *testing.T, f *s3fake.Server, bin string) (dir, root string, p *Plan) {
	t.Helper()
	fakeEnv(t, f)
	src := t.TempDir()
	for _, name := range []string{"a/1.dat", "a/2.dat", "b/1.dat", "b/2.dat"} {
		path := filepath.Join(src, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, bytes.Repeat([]byte(name[:1]), 1000), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	root = t.TempDir()
	code, stdout, stderr := runCmd("prep", "-session-root", root, "-partition", "normal",
		"-shard-size", "2500", "-s3up", bin, src, "b/packs/")
	if code != 0 {
		t.Fatalf("prep: exit %d: %s%s", code, stdout, stderr)
	}
	dirs, _ := filepath.Glob(filepath.Join(root, "*"))
	if len(dirs) != 1 {
		t.Fatalf("%d sessions", len(dirs))
	}
	p, err := LoadPlan(dirs[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Shards) != 2 {
		t.Fatalf("%d shards, want 2", len(p.Shards))
	}
	return dirs[0], root, p
}

func buildS3up(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("builds s3up")
	}
	if os.Geteuid() == 0 {
		t.Skip("root can read a mode 000 file")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not installed")
	}
	bin := filepath.Join(t.TempDir(), "s3up")
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/stanford-rc/s3up").CombinedOutput(); err != nil {
		t.Fatalf("building s3up: %v\n%s", err, out)
	}
	return bin
}

// runTask runs one task of a job file the way sbatch would, in dir.
func runTask(t *testing.T, dir, job string, task int) (int, string) {
	t.Helper()
	cmd := exec.Command("bash", job)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID="+strconv.Itoa(task), "L_SCRATCH_JOB="+t.TempDir())
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode(), string(out)
	} else if err != nil {
		t.Fatalf("%s: %v", job, err)
	}
	return 0, string(out)
}

// runSlurmTask runs one task of a job file as task jobID_task, in dir,
// sending its standard output and error where the job's #SBATCH --output
// and --error lines say, as Slurm does.
func runSlurmTask(t *testing.T, dir, job, jobID string, task int) int {
	t.Helper()
	text, err := os.ReadFile(filepath.Join(dir, job))
	if err != nil {
		t.Fatal(err)
	}
	open := func(opt string) *os.File {
		m := regexp.MustCompile(`(?m)^#SBATCH --` + opt + `=(\S+)$`).FindSubmatch(text)
		if m == nil {
			t.Fatalf("%s has no #SBATCH --%s line", job, opt)
		}
		name := strings.NewReplacer("%A", jobID, "%a", strconv.Itoa(task)).Replace(string(m[1]))
		// Slurm opens a file named by both options once, for both
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	cmd := exec.Command("bash", job)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID="+strconv.Itoa(task), "L_SCRATCH_JOB="+t.TempDir())
	cmd.Stdout, cmd.Stderr = open("output"), open("error")
	err = cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode()
	} else if err != nil {
		t.Fatalf("%s: %v", job, err)
	}
	return 0
}

// splitLogs checks a pack task's two files: the .json holds s3up's report,
// one JSON array per run and nothing else, and the .out its log, closing
// line and all.
func splitLogs(t *testing.T, dir, jobID string, task, runs int) (out string) {
	t.Helper()
	base := filepath.Join(dir, logsDir, sprintf("pack-%s_%d", jobID, task))
	js, err := os.ReadFile(base + ".json")
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(js))
	n := 0
	for {
		var v []any
		if err := dec.Decode(&v); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("%s.json is not a run of JSON arrays: %v\n%s", base, err, js)
		}
		n++
	}
	if n != runs {
		t.Errorf("%s.json holds %d JSON arrays, want %d", base, n, runs)
	}
	b, err := os.ReadFile(base + ".out")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte(`"key"`)) || bytes.Contains(b, []byte("[\n")) {
		t.Errorf("%s.out holds s3up's JSON report:\n%s", base, b)
	}
	return string(b)
}

// A first pass that could not read a file in each shard, patched in two
// rounds against a real s3up: the first round sends the file fixed by
// then and leaves the other out, the second sends that one, and extract
// finds both through their shards' own prefixes.
func TestPatchRounds(t *testing.T) {
	bin := buildS3up(t)
	slurm := newFakeSlurm(t)
	dir, root, p := patchTree(t, bin)
	label := p.Label

	var unreadable []string
	for _, s := range p.Shards {
		paths := shardFiles(t, dir, s)
		if len(paths) < 2 {
			t.Fatalf("shard %d lists files %q", s.Number, paths)
		}
		if err := os.Chmod(paths[0], 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(paths[0], 0o644) })
		unreadable = append(unreadable, paths[0])
	}

	// patch refuses a session that has not been submitted
	if code, _, stderr := runCmd("patch", "-session-root", root, label); code != 1 ||
		!strings.Contains(stderr, "has not been submitted") {
		t.Errorf("patch before submit: exit %d: %s", code, stderr)
	}

	// the first pass, run by hand and logged as Slurm would
	at := time.Now().UTC()
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	record(t, dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: at, After: "1000"})
	for _, s := range p.Shards {
		code := runSlurmTask(t, dir, packJob, "1000", s.Number)
		out := splitLogs(t, dir, "1000", s.Number, 1)
		if code != 0 {
			t.Fatalf("pack task %d: exit %d\n%s", s.Number, code, out)
		}
		mustContain(t, out, "is complete, but some inputs could not be read")
		if code := runSlurmTask(t, dir, verifyJob, "1001", s.Number); code != 0 {
			t.Fatalf("verify task %d: exit %d", s.Number, code)
		}
	}
	_, stdout, _ := runCmd("list", "-session-root", root)
	mustContain(t, stdout, "verified, 2 skipped")

	// still unreadable: nothing to send, and no round is written
	code, stdout, stderr := runCmd("patch", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("patch: exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "nothing to patch; no round was written")
	mustMatch(t, stdout, `(?m)^Leaves out: +2 files: 2 still unreadable$`)
	if strings.Contains(stdout, "Patch:") || strings.Contains(stdout, "Sends:") {
		t.Errorf("a round that was not written is described:\n%s", stdout)
	}
	if exists(t, filepath.Join(dir, "patch-1")) {
		t.Fatal("a round with nothing to send was written")
	}

	// fix the first shard's file and write round 1
	if err := os.Chmod(unreadable[0], 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = runCmd("patch", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("patch: exit %d: %s%s", code, stdout, stderr)
	}
	mustMatch(t, stdout, `(?m)^Patch: +1 of `+regexp.QuoteMeta(label)+`$`, `(?m)^Sends: +1 files, 1kB, to 1 shards$`)
	mustContain(t, stdout, "left out (unreadable): "+unreadable[1])
	r1, err := LoadRound(filepath.Join(dir, "patch-1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(r1.Groups) != 1 || r1.Groups[0].Shards[0].Prefix != packrun.PatchPrefix(p.Shards[0].Prefix, 1) ||
		r1.LeftOut.Unreadable != 1 {
		t.Fatalf("round 1: %+v", r1)
	}
	_, stdout, _ = runCmd("list", "-session-root", root)
	mustContain(t, stdout, "verified, 2 skipped; patch 1 prepped")

	// a second round is refused while the first is unsubmitted
	if code, _, stderr := runCmd("patch", "-session-root", root, label); code != 1 ||
		!strings.Contains(stderr, "patch-1 is written but not submitted") {
		t.Errorf("second patch: exit %d: %s", code, stderr)
	}

	// review reviews the round
	code, stdout, stderr = runCmd("review", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("review: exit %d: %s%s", code, stdout, stderr)
	}
	mustMatch(t, stdout, `(?m)^Patch: +1 of `+regexp.QuoteMeta(label)+`$`)

	// submit submits the round, from its own directory
	code, stdout, stderr = runCmd("submit", "-session-root", root, "-then-verify", label)
	if code != 0 {
		t.Fatalf("submit: exit %d: %s%s", code, stdout, stderr)
	}
	calls := slurm.calls()
	if len(calls) != 2 || calls[0][0] != r1.dir || calls[1][0] != r1.dir ||
		!strings.Contains(calls[1][1], "--dependency=aftercorr:1000 ") {
		t.Fatalf("sbatch calls: %q", calls)
	}
	subs, _ := LoadSubmissions(r1.dir)
	if Last(subs, kindPack) == nil || Last(subs, kindVerify) == nil {
		t.Fatalf("round records: %+v", subs)
	}
	packID, verifyID := Last(subs, kindPack).JobID, Last(subs, kindVerify).JobID

	// the round's tasks, run by hand
	code = runSlurmTask(t, r1.dir, packJob, packID, 1)
	out := splitLogs(t, r1.dir, packID, 1, 1)
	if code != 0 {
		t.Fatalf("patch task: exit %d\n%s", code, out)
	}
	mustContain(t, out, "complete: 1 volumes, 1 members, 0 skipped")
	if code := runSlurmTask(t, r1.dir, verifyJob, verifyID, 1); code != 0 {
		b, _ := os.ReadFile(filepath.Join(r1.dir, logsDir, "verify-"+verifyID+"_1.out"))
		t.Fatalf("patch verify task: exit %d\n%s", code, b)
	}
	// each ran its shard as a job step, so a cancel's SIGTERM reaches s3up
	steps, _ := os.ReadFile(filepath.Join(slurm.dir, "srun.log"))
	if got := strings.Count(string(steps), "|shard-001|"); got != 2 {
		t.Errorf("want a step for the shard's pack and one for its check, srun.log has:\n%s", steps)
	}

	_, stdout, _ = runCmd("list", "-session-root", root)
	mustContain(t, stdout, "verified (patched), 1 skipped")
	code, stdout, stderr = runCmd("status", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("status: exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "Patch 1:      1 files, 1kB, to 1 shards in 1 groups")
	_, section, _ := strings.Cut(stdout, "Patch 1:")
	if r := row(t, section, "001"); !strings.Contains(r, "packed (log only)") || !strings.Contains(r, "verified (log only)") {
		t.Errorf("group row: %q", r)
	}

	// fix the other file: round 2 sends it alone, to shard 2's patch-2
	if err := os.Chmod(unreadable[1], 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = runCmd("patch", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("patch 2: exit %d: %s%s", code, stdout, stderr)
	}
	r2, err := LoadRound(filepath.Join(dir, "patch-2"))
	if err != nil {
		t.Fatal(err)
	}
	if r2.Shards() != 1 || r2.Groups[0].Shards[0].Prefix != packrun.PatchPrefix(p.Shards[1].Prefix, 2) {
		t.Fatalf("round 2: %+v", r2.Groups)
	}
	// unreadable again by the time round 2 runs: its run skips the file
	// and, with -skipped-ok, still succeeds
	os.Chmod(unreadable[1], 0)
	code, out = runTask(t, r2.dir, packJob, 1)
	if code != 0 {
		t.Fatalf("patch 2 task: exit %d\n%s", code, out)
	}
	mustContain(t, out, "0 members, 1 skipped (1 error)")
	os.Chmod(unreadable[1], 0o644)

	// round 2 has no record yet, so a third is refused
	if code, _, _ := runCmd("patch", "-session-root", root, label); code != 1 {
		t.Errorf("patch with round 2 unsubmitted: exit %d", code)
	}
	record(t, r2.dir, Submission{Kind: kindPack, JobID: "2000", Submitted: at})

	// round 3 sends what round 2 skipped
	code, stdout, stderr = runCmd("patch", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("patch 3: exit %d: %s%s", code, stdout, stderr)
	}
	r3, err := LoadRound(filepath.Join(dir, "patch-3"))
	if err != nil {
		t.Fatalf("no round 3: %v\n%s", err, stdout)
	}
	if code, out := runTask(t, r3.dir, packJob, 1); code != 0 {
		t.Fatalf("patch 3 task: exit %d\n%s", code, out)
	}
	record(t, r3.dir, Submission{Kind: kindPack, JobID: "2100", Submitted: at})

	// nothing is left to send
	code, stdout, stderr = runCmd("patch", "-session-root", root, label)
	if code != 0 {
		t.Fatalf("patch 4: exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "nothing to patch")

	// extract finds each file through its shard's own prefix
	for i, s := range p.Shards {
		want, err := os.ReadFile(unreadable[i])
		if err != nil {
			t.Fatal(err)
		}
		got := filepath.Join(t.TempDir(), "out")
		cmd := exec.Command(bin, "-extract", "-bucket", "b", "-run-prefix", s.Prefix,
			"-member", strings.TrimPrefix(unreadable[i], "/"), "-o", got)
		if p.Profile != "" {
			cmd.Args = append(cmd.Args[:1], append([]string{"-profile", p.Profile}, cmd.Args[1:]...)...)
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("extract %s: %v\n%s", unreadable[i], err, out)
		}
		if b, _ := os.ReadFile(got); !bytes.Equal(b, want) {
			t.Errorf("extract of %s through %s returned other bytes", unreadable[i], s.Prefix)
		}
	}
}

func mustMatch(t *testing.T, got string, patterns ...string) {
	t.Helper()
	for _, p := range patterns {
		if !regexp.MustCompile(p).MatchString(got) {
			t.Errorf("no match for %s in:\n%s", p, got)
		}
	}
}

// firstPass runs every shard's pack and verify task by hand, logged and
// recorded as Slurm would have, after making the first file of each shard
// unreadable.  It returns those files.
func firstPass(t *testing.T, dir string, p *Plan) []string {
	t.Helper()
	var unreadable []string
	for _, s := range p.Shards {
		paths := shardFiles(t, dir, s)
		if len(paths) < 2 {
			t.Fatalf("shard %d lists files %q", s.Number, paths)
		}
		if err := os.Chmod(paths[0], 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(paths[0], 0o644) })
		unreadable = append(unreadable, paths[0])
	}
	at := time.Now().UTC()
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	record(t, dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: at, After: "1000"})
	for _, s := range p.Shards {
		code, out := runTask(t, dir, packJob, s.Number)
		if code != 0 {
			t.Fatalf("pack task %d: exit %d\n%s", s.Number, code, out)
		}
		writeLog(t, dir, sprintf("pack-1000_%d.out", s.Number), out)
		code, out = runTask(t, dir, verifyJob, s.Number)
		if code != 0 {
			t.Fatalf("verify task %d: exit %d\n%s", s.Number, code, out)
		}
		writeLog(t, dir, sprintf("verify-1001_%d.out", s.Number), out)
	}
	return unreadable
}

// The plan's -shard-files limits a patch round's groups as it does shards.
func TestPatchGroupsLimitFiles(t *testing.T) {
	bin := buildS3up(t)
	newFakeSlurm(t)
	dir, root, p := patchTree(t, bin)
	for _, f := range firstPass(t, dir, p) {
		os.Chmod(f, 0o644)
	}
	p.ShardFiles = 1
	if err := p.Save(); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runCmd("patch", "-session-root", root, p.Label)
	if code != 0 {
		t.Fatalf("patch: exit %d: %s%s", code, stdout, stderr)
	}
	r, err := LoadRound(filepath.Join(dir, "patch-1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Groups) != 2 {
		t.Errorf("groups of one file each: %+v", r.Groups)
	}
}

// A round's pack limit counts files; its verify limit does not.
func TestRoundTimes(t *testing.T) {
	r := &Round{Groups: []PatchGroup{{Shards: []PatchShard{{Bytes: 1, Files: 1_000_000}}}}}
	r.setTimes(&Plan{Site: DefaultSite()})
	if got := time.Duration(r.PackTime); got != 4*time.Hour+15*time.Minute {
		t.Errorf("pack time %s, want 4h15m", got)
	}
	if got := time.Duration(r.VerifyTime); got != 30*time.Minute {
		t.Errorf("verify time %s, want 30m", got)
	}
}

// Two shards' patches fit one group, and its task packs and verifies both,
// one after the other; a run that fails does not stop the next, and fails
// the task.
func TestPatchGroupOfTwo(t *testing.T) {
	bin := buildS3up(t)
	newFakeSlurm(t)
	dir, root, p := patchTree(t, bin)
	unreadable := firstPass(t, dir, p)
	for _, f := range unreadable {
		os.Chmod(f, 0o644)
	}

	code, stdout, stderr := runCmd("patch", "-session-root", root, p.Label)
	if code != 0 {
		t.Fatalf("patch: exit %d: %s%s", code, stdout, stderr)
	}
	r, err := LoadRound(filepath.Join(dir, "patch-1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Groups) != 1 || len(r.Groups[0].Shards) != 2 {
		t.Fatalf("groups: %+v", r.Groups)
	}
	work, err := readWork(filepath.Join(r.dir, r.Groups[0].Work()))
	if err != nil || len(work) != 2 {
		t.Fatalf("work file: %q, %v", work, err)
	}

	code, out := runTask(t, r.dir, packJob, 1)
	if code != 0 {
		t.Fatalf("patch task: exit %d\n%s", code, out)
	}
	at := time.Now().UTC()
	record(t, r.dir, Submission{Kind: kindPack, JobID: "3000", Submitted: at})
	record(t, r.dir, Submission{Kind: kindVerify, JobID: "3001", Submitted: at, After: "3000"})
	writeLog(t, r.dir, "pack-3000_1.out", out)
	if v, _, m := groupVerdict(filepath.Join(r.dir, logsDir, "pack-3000_1.out"), kindPack, p.Bucket,
		[]string{work[0][2], work[1][2]}); v != "packed" || m != 2 {
		t.Errorf("group verdict %q, %d members\n%s", v, m, out)
	}
	code, out = runTask(t, r.dir, verifyJob, 1)
	if code != 0 {
		t.Fatalf("patch verify task: exit %d\n%s", code, out)
	}
	// both shards are checked: srun must not take the rest of the work
	// file from the loop, as it did on Sherlock
	for _, w := range work {
		if !strings.Contains(out, " volumes of "+p.Bucket+"/"+w[2]+"\n") {
			t.Errorf("the verify task did not check %s:\n%s", w[2], out)
		}
	}
	writeLog(t, r.dir, "verify-3001_1.out", out)
	_, stdout, _ = runCmd("list", "-session-root", root)
	mustContain(t, stdout, "verified (patched)")
	if strings.Contains(stdout, "verified (patched),") {
		t.Errorf("holes remain after both were patched:\n%s", stdout)
	}
	// and close takes it without -force
	code, stdout, stderr = runCmd("close", "-session-root", root, "-n", "-verified")
	if code != 0 || !strings.Contains(stdout, "would close "+p.Label+" (verified (patched))") {
		t.Errorf("close: exit %d: %s%s", code, stdout, stderr)
	}

	// A copy of the round whose first shard names a base with no
	// manifest: that run fails, the second still runs, and the task
	// exits 1.  The second goes to patch 9, as patch 1 is now taken.
	cp := t.TempDir()
	job, _ := os.ReadFile(filepath.Join(r.dir, packJob))
	os.WriteFile(filepath.Join(cp, packJob), job, 0o644)
	os.MkdirAll(filepath.Join(cp, groupsDir), 0o755)
	var b bytes.Buffer
	for i, w := range work {
		list, _ := os.ReadFile(filepath.Join(r.dir, w[0]))
		os.WriteFile(filepath.Join(cp, w[0]), list, 0o644)
		base, prefix := w[1], packrun.PatchPrefix(w[1], 9)
		if i == 0 {
			base, prefix = "packs/nope/", "packs/nope.patch-1/"
		}
		for _, f := range []string{w[0], base, prefix} {
			b.WriteString(f + "\x00")
		}
	}
	os.WriteFile(filepath.Join(cp, r.Groups[0].Work()), b.Bytes(), 0o644)
	code, out = runTask(t, cp, packJob, 1)
	if code != 1 {
		t.Errorf("a group with a failed run: exit %d, want 1\n%s", code, out)
	}
	mustContain(t, out, "pack run "+p.Bucket+"/"+packrun.PatchPrefix(work[1][1], 9)+" complete: ")
}

// patch refuses a session still in the queue, says which shards cannot
// be patched, and numbers a round past objects an earlier attempt left;
// submit refuses a patch prefix that has gained objects since.
func TestPatchRefusals(t *testing.T) {
	bin := buildS3up(t)
	slurm := newFakeSlurm(t)
	dir, root, p := patchTree(t, bin)
	unreadable := firstPass(t, dir, p)
	for _, f := range unreadable {
		os.Chmod(f, 0o644)
	}

	slurm.write("tasks", "1001|2|"+verifyJobName(p)+"|PENDING|Dependency|N/A|0:00|")
	if code, _, stderr := runCmd("patch", "-session-root", root, p.Label); code != 1 ||
		!strings.Contains(stderr, "still has jobs queued or running") {
		t.Errorf("patch while queued: exit %d: %s", code, stderr)
	}
	slurm.write("tasks")

	// shard 2's pack never closed: it cannot be patched, shard 1 can
	log2 := filepath.Join(dir, logsDir, "pack-1000_2.out")
	good, err := os.ReadFile(log2)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, "pack-1000_2.out", "2026/12/19 05:22:08 killed\n")
	code, stdout, stderr := runCmd("patch", "-session-root", root, p.Label)
	if code != 0 {
		t.Fatalf("patch: exit %d: %s%s", code, stdout, stderr)
	}
	mustMatch(t, stdout, `(?m)^Not patchable: +shards 002, whose pack did not leave a manifest$`,
		`(?m)^Sends: +1 files, 1kB, to 1 shards$`)
	os.RemoveAll(filepath.Join(dir, "patch-1"))

	// Objects at shard 1's patch-1 from an attempt whose round has since
	// been removed: the round takes the next number.
	writeLog(t, dir, "pack-1000_2.out", string(good))
	stray := packrun.PatchPrefix(p.Shards[0].Prefix, 1) + "vol_000001.tar"
	put := exec.Command(bin, "-bucket", p.Bucket, "-key", stray, unreadable[0])
	if outp, err := put.CombinedOutput(); err != nil {
		t.Fatalf("putting a stray object: %v\n%s", err, outp)
	}
	code, stdout, stderr = runCmd("patch", "-session-root", root, p.Label)
	if code != 0 {
		t.Fatalf("patch: exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stderr, "ignoring patch "+p.Bucket+"/"+packrun.PatchPrefix(p.Shards[0].Prefix, 1)+": it has no manifest")
	r, err := LoadRound(filepath.Join(dir, "patch-2"))
	if err != nil {
		t.Fatalf("no patch-2: %v\n%s", err, stdout)
	}
	for _, g := range r.Groups {
		for _, s := range g.Shards {
			if n, _ := packrun.PatchNumber(s.Base, s.Prefix); n != 2 {
				t.Errorf("shard %d patched to %s", s.Shard, s.Prefix)
			}
		}
	}

	// submit checks the prefixes again, as time passes between the two
	stray = r.Groups[0].Shards[0].Prefix + "stray"
	if outp, err := exec.Command(bin, "-bucket", p.Bucket, "-key", stray, unreadable[0]).CombinedOutput(); err != nil {
		t.Fatalf("putting a stray object: %v\n%s", err, outp)
	}
	code, stdout, stderr = runCmd("submit", "-session-root", root, p.Label)
	if code != 1 || !strings.Contains(stderr, "already holds objects") {
		t.Errorf("submit onto an occupied prefix: exit %d: %s%s", code, stdout, stderr)
	}
	if calls := slurm.calls(); len(calls) != 0 {
		t.Errorf("submitted anyway: %q", calls)
	}
}

// newRound writes patch round n of p by hand: shards 1 and 2 in group 1,
// shard 3 in group 2, each patch shardBytes long.
func newRound(t *testing.T, p *Plan, n int, shardBytes int64) *Round {
	t.Helper()
	r := &Round{Number: n, Created: time.Now().UTC(), dir: filepath.Join(p.dir, roundDirPrefix+strconv.Itoa(n))}
	lists := map[int][]Entry{}
	var shards []PatchShard
	for _, s := range p.Shards[:3] {
		shards = append(shards, PatchShard{Shard: s.Number, Base: s.Prefix,
			Prefix: packrun.PatchPrefix(s.Prefix, n), Files: 1, Bytes: shardBytes})
		lists[s.Number] = []Entry{{Size: shardBytes, Path: sprintf("/src/f%03da", s.Number-1)}}
	}
	r.Groups = []PatchGroup{{Number: 1, Shards: shards[:2]}, {Number: 2, Shards: shards[2:]}}
	r.Throttle, r.VerifyThrottle = 2, 2
	r.setTimes(p)
	if err := writeRound(p, r, lists, nil); err != nil {
		t.Fatal(err)
	}
	return r
}

// review re-derives a round's checks from its files, so a hand edit is
// seen.
func TestReviewRound(t *testing.T) {
	problems := func(f []Finding) []string {
		var out []string
		for _, x := range f {
			if x.Problem {
				out = append(out, x.Msg)
			}
		}
		return out
	}
	for _, tc := range []struct {
		name string
		edit func(t *testing.T, r *Round)
		want string
	}{
		{"clean", func(*testing.T, *Round) {}, ""},
		{"array range", func(t *testing.T, r *Round) {
			editRoundFile(t, r, packJob, "--array=1-2%2", "--array=1-3%2")
		}, "pack.job says --array=1-3 but the round has 2 groups"},
		{"verify array range", func(t *testing.T, r *Round) {
			editRoundFile(t, r, verifyJob, "--array=1-2%2", "--array=1-1%2")
		}, "verify.job says --array=1-1"},
		{"time", func(t *testing.T, r *Round) {
			editRoundFile(t, r, packJob, "--time="+r.PackTime.Slurm(), "--time=00:00:10")
		}, "is under the"},
		{"time for the files", func(t *testing.T, r *Round) {
			r.Groups[0].Shards[0].Files = 1_000_000
		}, "patch-1/pack.job --time=00:30:00 is under the 1h24m"},
		{"partition", func(t *testing.T, r *Round) {
			editRoundFile(t, r, packJob, "--partition=normal", "--partition=other")
		}, "does not run on the plan's partition normal"},
		{"patches", func(t *testing.T, r *Round) {
			editRoundFile(t, r, packJob, `-patches            "$base" \`+"\n", "")
		}, `does not pass -patches`},
		{"verify-only", func(t *testing.T, r *Round) {
			editRoundFile(t, r, verifyJob, "-extract -verify-only", "-extract")
		}, "does not pass -extract"},
		{"work prefix", func(t *testing.T, r *Round) {
			editRoundFile(t, r, r.Groups[0].Work(), ".patch-1/", ".patch-7/")
		}, "entry 1 is"},
		{"work count", func(t *testing.T, r *Round) {
			w := r.Groups[1].Work()
			b, _ := os.ReadFile(filepath.Join(r.dir, w))
			os.WriteFile(filepath.Join(r.dir, w), append(b, b...), 0o644)
		}, "names 2 shards but the round records 1"},
		{"group file missing", func(t *testing.T, r *Round) {
			os.Remove(filepath.Join(r.dir, r.Groups[1].Work()))
		}, "holds 1 group files but the round records 2"},
		{"list emptied", func(t *testing.T, r *Round) {
			os.WriteFile(filepath.Join(r.dir, r.Groups[0].Shards[1].List()), nil, 0o644)
		}, "holds 0 paths but the round records 1"},
		{"profile", func(t *testing.T, r *Round) {
			editRoundFile(t, r, verifyJob, "test-profile", "other-profile")
		}, `verify.job does not mention the plan's "test-profile"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newSession(t, 4, 1000)
			r := newRound(t, p, 1, 1<<30)
			tc.edit(t, r)
			got := problems(reviewRound(p, r))
			switch {
			case tc.want == "" && len(got) > 0:
				t.Errorf("problems in an unedited round: %q", got)
			case tc.want != "" && !strings.Contains(strings.Join(got, "\n"), tc.want):
				t.Errorf("no problem saying %q: %q", tc.want, got)
			}
		})
	}

	// the round's pack.job passes -patches, which an older s3up rejects
	p := newSession(t, 4, 1000)
	r := newRound(t, p, 1, 1000)
	p.S3up = fakeS3up(t, "OPTIONS\n\n\t-skipped-ok\n\n\t-tombstones string")
	f := s3upFindings(p, filepath.Join(r.dir, packJob))
	if got := problems(f); len(got) != 1 || !strings.Contains(got[0], "does not accept -patches, which patch-1/pack.job passes") {
		t.Errorf("findings for an s3up without -patches: %+v", f)
	}
	p.S3up = fakeS3up(t, "OPTIONS\n\n\t-skipped-ok\n\n\t-patches string")
	if f := s3upFindings(p, filepath.Join(r.dir, packJob)); len(f) != 0 {
		t.Errorf("findings for an s3up with -patches: %+v", f)
	}
}

func editRoundFile(t *testing.T, r *Round, name, old, new string) {
	t.Helper()
	path := filepath.Join(r.dir, name)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), old) {
		t.Fatalf("%s does not contain %q:\n%s", name, old, b)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(b), old, new, 1)), 0o644); err != nil {
		t.Fatal(err)
	}
}

// verify -patch N submits a round's verify array from the round's
// directory, chained to its patch array while that is queued.
func TestVerifyPatch(t *testing.T) {
	slurm := newFakeSlurm(t)
	p := newSession(t, 4, 1000)
	r := newRound(t, p, 1, 1000)

	if code, _, stderr := runCmd("verify", "-patch", "2", p.dir); code != 1 || !strings.Contains(stderr, "has no patch 2") {
		t.Errorf("verify -patch 2: exit %d: %s", code, stderr)
	}
	if code, _, stderr := runCmd("verify", "-patch", "1", p.dir); code != 1 || !strings.Contains(stderr, "has not been submitted") {
		t.Errorf("verify of an unsubmitted round: exit %d: %s", code, stderr)
	}

	record(t, r.dir, Submission{Kind: kindPack, JobID: "4000", Submitted: time.Now().UTC()})
	// renamed with scontrol, say: found by its record, not its name
	slurm.queue("4000|renamed")
	code, stdout, stderr := runCmd("verify", "-patch", "1", p.dir)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	calls := slurm.calls()
	if len(calls) != 1 || calls[0][0] != r.dir || !strings.Contains(calls[0][1], "--dependency=aftercorr:4000 ") ||
		!strings.HasSuffix(calls[0][1], verifyJob) {
		t.Errorf("sbatch calls: %q", calls)
	}
	subs, _ := LoadSubmissions(r.dir)
	if v := Last(subs, kindVerify); v == nil || v.After != "4000" {
		t.Errorf("round records: %+v", subs)
	}
	if subs, _ := LoadSubmissions(p.dir); len(subs) != 0 {
		t.Errorf("the round's verify was recorded in the session: %+v", subs)
	}
}

// A round's arrays are the session's too: while one is queued the session
// is active, and sacct is asked about them once they have left the queue.
func TestRoundArraysAreJudged(t *testing.T) {
	slurm := newFakeSlurm(t)
	p := newSession(t, 4, 1000)
	r := newRound(t, p, 1, 1000)
	at := time.Now().UTC()
	record(t, p.dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	record(t, r.dir, Submission{Kind: kindPack, JobID: "4000", Submitted: at})
	slurm.write("sacct.out",
		"1000_1|COMPLETED|0:0|00:01:00|None", "1000_2|COMPLETED|0:0|00:01:00|None",
		"1000_3|COMPLETED|0:0|00:01:00|None", "1000_4|COMPLETED|0:0|00:01:00|None")

	slurm.write("tasks", "4000|2|"+patchPackJobName(p, r)+"|PENDING|Priority|N/A|0:00|")
	if code, _, stderr := runCmd("patch", p.dir); code != 1 || !strings.Contains(stderr, "still has jobs queued or running") {
		t.Errorf("patch while a round is queued: exit %d: %s", code, stderr)
	}

	slurm.write("tasks")
	slurm.write("sacct.out",
		"1000_1|COMPLETED|0:0|00:01:00|None", "1000_2|COMPLETED|0:0|00:01:00|None",
		"1000_3|COMPLETED|0:0|00:01:00|None", "1000_4|COMPLETED|0:0|00:01:00|None",
		"4000_1|COMPLETED|0:0|00:02:00|None", "4000_2|FAILED|1:0|00:00:05|None")
	asked := func(what string) {
		t.Helper()
		b, _ := os.ReadFile(filepath.Join(slurm.dir, "sacct.log"))
		lines := strings.Split(strings.TrimSpace(string(b)), "\n")
		if !regexp.MustCompile(`--jobs=\S*\b4000\b`).MatchString(lines[len(lines)-1]) {
			t.Errorf("%s did not ask sacct about the round's array: %q", what, lines[len(lines)-1])
		}
	}
	_, stdout, _ := runCmd("list", "-session-root", filepath.Dir(p.dir))
	mustContain(t, stdout, "; patch 1 failed (1 of 2 groups)")
	asked("list")
	code, stdout, stderr := runCmd("status", p.dir)
	asked("status")
	if code != 0 {
		t.Fatalf("status: exit %d: %s%s", code, stdout, stderr)
	}
	_, section, _ := strings.Cut(stdout, "Patch 1:")
	if r := row(t, section, "002"); !strings.Contains(r, "FAILED exit 1:0") {
		t.Errorf("group 2: %q", r)
	}
}

// A round cancelled partway can leave a shard's patch packed but never
// checked, even once a later round has sent the rest and verified.  The
// session is not "verified (patched)" until a verify has checked it, and
// "verify -patch N" checks just the shards whose patch packed.
func TestUncheckedPatch(t *testing.T) {
	slurm := newFakeSlurm(t)
	p := newSession(t, 4, 1000)
	root := filepath.Dir(p.dir)
	at := time.Now().UTC()

	// the first pass: shards 1 to 3 each skipped a file, and all verified
	record(t, p.dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	record(t, p.dir, Submission{Kind: kindVerify, JobID: "1001", Submitted: at, After: "1000"})
	acct := []string{}
	for _, s := range p.Shards {
		run := p.Bucket + "/" + s.Prefix
		closing := "pack run " + run + " complete: 1 volumes, 2 members, 0 skipped, 0 tombstones\n"
		if s.Number <= 3 {
			closing = "pack run " + run + " is complete, but some inputs could not be read: " +
				"1 volumes, 1 members, 1 skipped (1 error), 0 tombstones; see the skipped records in its manifest\n"
		}
		writeLog(t, p.dir, sprintf("pack-1000_%d.out", s.Number), closing)
		writeLog(t, p.dir, sprintf("verify-1001_%d.out", s.Number), "verified 2 members in 1 volumes of "+run+"\n")
		acct = append(acct, sprintf("1000_%d|COMPLETED|0:0|00:01:00|None", s.Number),
			sprintf("1001_%d|COMPLETED|0:0|00:01:00|None", s.Number))
	}

	// patch 1, groups {1, 2} and {3}: cancelled once shard 1's patch had
	// packed, and its verify with it
	r1 := newRound(t, p, 1, 1000)
	record(t, r1.dir, Submission{Kind: kindPack, JobID: "4000", Submitted: at})
	record(t, r1.dir, Submission{Kind: kindVerify, JobID: "4001", Submitted: at, After: "4000"})
	acct = append(acct, "4000_1|CANCELLED by 1|0:0|00:06:00|None", "4000_2|CANCELLED by 1|0:0|00:00:00|None",
		"4001_1|CANCELLED by 1|0:0|00:00:00|Dependency", "4001_2|CANCELLED by 1|0:0|00:00:00|Dependency")
	slurm.write("sacct.out", acct...)
	sh := func(r *Round, n int) PatchShard {
		for _, g := range r.Groups {
			for _, s := range g.Shards {
				if s.Shard == n {
					return s
				}
			}
		}
		t.Fatalf("patch %d has no shard %d", r.Number, n)
		return PatchShard{}
	}
	packed := func(r *Round, n int) string {
		return "pack run " + p.Bucket + "/" + sh(r, n).Prefix + " complete: 1 volumes, 1 members, 0 skipped, 0 tombstones\n"
	}
	checked := func(r *Round, n int) string {
		return "verified 1 members in 1 volumes of " + p.Bucket + "/" + sh(r, n).Prefix + "\n"
	}

	// with nothing packed there is nothing to verify
	if code, _, stderr := runCmd("verify", "-patch", "1", p.dir); code != 1 ||
		!strings.Contains(stderr, "no shard of patch 1 of "+p.Label+" packed its patch") {
		t.Errorf("verify of a round that packed nothing: exit %d: %s", code, stderr)
	}
	writeLog(t, r1.dir, "pack-4000_1.out", packed(r1, 1))

	// patch 2 sends every shard again, and verifies
	r2 := newRound(t, p, 2, 1000)
	record(t, r2.dir, Submission{Kind: kindPack, JobID: "5000", Submitted: at})
	record(t, r2.dir, Submission{Kind: kindVerify, JobID: "5001", Submitted: at, After: "5000"})
	writeLog(t, r2.dir, "pack-5000_1.out", packed(r2, 1)+packed(r2, 2))
	writeLog(t, r2.dir, "pack-5000_2.out", packed(r2, 3))
	writeLog(t, r2.dir, "verify-5001_1.out", checked(r2, 1)+checked(r2, 2))
	writeLog(t, r2.dir, "verify-5001_2.out", checked(r2, 3))
	acct = append(acct, "5000_1|COMPLETED|0:0|00:01:00|None", "5000_2|COMPLETED|0:0|00:01:00|None",
		"5001_1|COMPLETED|0:0|00:01:00|None", "5001_2|COMPLETED|0:0|00:01:00|None")
	slurm.write("sacct.out", acct...)

	_, stdout, _ := runCmd("list", "-session-root", root)
	mustContain(t, stdout, "verified, 3 skipped; patch 1 shard 001 not verified")
	code, stdout, stderr := runCmd("close", "-session-root", root, "-n", "-verified")
	if code != 0 || strings.Contains(stdout, "would close") {
		t.Errorf("close would take a session with an unchecked patch: exit %d: %s%s", code, stdout, stderr)
	}
	_, stdout, _ = runCmd("status", p.dir)
	section, _, _ := strings.Cut(stdout, "Patch 2:")
	mustContain(t, section, "Not verified:  shard 001, whose patch packed, but no verify has checked it",
		"Verify with:   s3up-slurm verify -patch 1 "+p.Label)

	// a row per shard, from its job step, or from the logs: group 1's
	// task was cancelled during shard 2's step, and group 2's before
	// its only shard; nothing reached the verify
	slurm.write("sacct-steps.out",
		"4000_1.batch|batch|CANCELLED|0:15|00:06:00",
		"4000_1.extern|extern|COMPLETED|0:0|00:06:00",
		"4000_1.0|shard-001|COMPLETED|0:0|00:05:00",
		"4000_1.1|shard-002|FAILED|1:0|00:01:00")
	_, stdout, _ = runCmd("status", p.dir)
	section, round2, _ := strings.Cut(stdout, "Patch 2:")
	_, section, _ = strings.Cut(section, "Patch 1:")
	mustMatch(t, section, `(?m)^Shard +Group +Pack +Verify$`,
		`(?m)^001 +001 +COMPLETED 00:05:00 +never started$`,
		`(?m)^002 +001 +FAILED exit 1:0 00:01:00 +never started$`,
		`(?m)^003 +002 +never started +never started$`)
	mustMatch(t, round2, `(?m)^002 +001 +packed \(log only\) +verified \(log only\)$`)
	b, _ := os.ReadFile(filepath.Join(slurm.dir, "sacct.log"))
	if !regexp.MustCompile(`(?m)^--noheader --parsable2 --jobs=\S*4000\S* --format=JobID,JobName,`).Match(b) {
		t.Errorf("no step query of the rounds' arrays:\n%s", b)
	}

	// a verify.job from before rechecks would read every shard's patch
	job := filepath.Join(r1.dir, verifyJob)
	orig, err := os.ReadFile(job)
	if err != nil {
		t.Fatal(err)
	}
	old := regexp.MustCompile(`(?s)# "s3up-slurm verify -patch 1" sets S3UP_RECHECK.*?\nfi\n`).ReplaceAll(orig, nil)
	if bytes.Contains(old, []byte("S3UP_RECHECK")) {
		t.Fatalf("the recheck lines were not removed:\n%s", old)
	}
	if err := os.WriteFile(job, old, 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := runCmd("verify", "-patch", "1", p.dir); code != 1 ||
		!strings.Contains(stderr, "shards 002, 003 did not pack, and verify.job predates checking some shards only") ||
		!strings.Contains(stderr, "check shard 001 by hand, which status will not see:\n  /opt/bin/s3up -extract -verify-only "+
			"-profile 'test-profile' -bucket 'test-bucket' -run-prefix '"+sh(r1, 1).Prefix+"'") {
		t.Errorf("verify with an old verify.job: exit %d: %s", code, stderr)
	}
	if len(slurm.calls()) != 0 {
		t.Fatalf("submitted: %q", slurm.calls())
	}
	if err := os.WriteFile(job, orig, 0o644); err != nil {
		t.Fatal(err)
	}

	// verify -patch 1 checks shard 1 alone: group 1's task, reading a
	// list of shard 1 only.  Its job ID is later than the round's others,
	// as Slurm's would be.
	slurm.write("next", "6000")
	code, stdout, stderr = runCmd("verify", "-patch", "1", p.dir)
	if code != 0 {
		t.Fatalf("verify -patch 1: exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "Checks:        shard 001; not shards 002, 003, whose patch did not pack")
	calls := slurm.calls()
	if len(calls) != 1 || calls[0][1] != "--parsable --array=1%1 --export=ALL,S3UP_RECHECK=1 verify.job" {
		t.Fatalf("sbatch calls: %q", calls)
	}
	work, err := readWork(filepath.Join(r1.dir, r1.Groups[0].Recheck()))
	if s := sh(r1, 1); err != nil || len(work) != 1 || work[0] != [3]string{s.List(), s.Base, s.Prefix} {
		t.Errorf("group 1 rechecks %q (%v)", work, err)
	}
	if _, err := os.Stat(filepath.Join(r1.dir, r1.Groups[1].Recheck())); !os.IsNotExist(err) {
		t.Errorf("group 2 has a recheck file: %v", err)
	}
	subs, _ := LoadSubmissions(r1.dir)
	v := Last(subs, kindVerify)
	if v == nil || !slices.Equal(v.Checks, []int{1}) || !slices.Equal(v.Shards, []int{1}) || v.After != "" {
		t.Fatalf("round records: %+v", subs)
	}
	_, stdout, _ = runCmd("status", p.dir)
	mustContain(t, stdout, ", checking shard 001 only")

	// once it has checked shard 1, the session is patched; sacct has
	// lost the task, so its log is what tells
	writeLog(t, r1.dir, sprintf("verify-%s_1.out", v.JobID), checked(r1, 1))
	_, stdout, _ = runCmd("list", "-session-root", root)
	mustContain(t, stdout, "verified (patched)")
	_, stdout, _ = runCmd("status", p.dir)
	if strings.Contains(stdout, "Not verified:") {
		t.Errorf("status still names an unchecked patch:\n%s", stdout)
	}
	// group 1's check is judged on the shard it was asked to check
	_, section, _ = strings.Cut(stdout, "Patch 1:")
	section, _, _ = strings.Cut(section, "Patch 2:")
	if r := row(t, section, "001"); !strings.HasSuffix(strings.TrimSpace(r), "verified (log only)") {
		t.Errorf("patch 1 group 1: %q", r)
	}
}
