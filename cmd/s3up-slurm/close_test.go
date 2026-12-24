package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// scriptS3up writes a shell script standing in for s3up.
func scriptS3up(t *testing.T, body string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "s3up")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// readTree reads every file under dir, by slash-separated relative path.
func readTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		rel, _ := filepath.Rel(dir, path)
		out[filepath.ToSlash(rel)] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// unpack unpacks a session's record under root, as tar would, and returns
// the names of its entries in order.
func unpack(t *testing.T, body []byte, root string) []string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return names
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, hdr.Name)
		if hdr.Uname != "" || hdr.Uid != 0 {
			t.Errorf("%s records its owner", hdr.Name)
		}
		path := filepath.Join(root, filepath.FromSlash(hdr.Name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if hdr.Typeflag == tar.TypeDir {
			if err := os.MkdirAll(path, 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		b, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, b, hdr.FileInfo().Mode()); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, hdr.ModTime, hdr.ModTime); err != nil {
			t.Fatal(err)
		}
	}
}

// noLitter checks that close left nothing of its own under root.
func noLitter(t *testing.T, root string) {
	t.Helper()
	if l, _ := filepath.Glob(filepath.Join(root, ".close-*")); len(l) > 0 {
		t.Errorf("left behind: %q", l)
	}
}

// A session closed, unpacked, patched and closed again, with the real s3up.
func TestCloseAndReopen(t *testing.T) {
	bin := buildS3up(t)
	newFakeSlurm(t)
	f := s3fake.New(t, "b")
	dir, root, p := patchTreeOn(t, f, bin)
	label := filepath.Base(dir)
	unreadable := firstPass(t, dir, p)
	before := readTree(t, dir)
	key := "packs/" + label + ".session.tar.gz"

	code, stdout, stderr := runCmd("close", "-session-root", root, "-n", "-force", label)
	if code != 0 || !exists(t, dir) || !strings.Contains(stdout, "would close "+label+" (verified, 2 skipped)") {
		t.Fatalf("dry run: exit %d: %s%s", code, stdout, stderr)
	}
	if _, ok := f.Object("b", key); ok {
		t.Fatal("a dry run stored a record")
	}

	code, stdout, stderr = runCmd("close", "-session-root", root, "-force", label)
	if code != 0 || exists(t, dir) {
		t.Fatalf("close: exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "closed   "+label+" (verified, 2 skipped): s3://b/"+key)
	noLitter(t, root)
	body, ok := f.Object("b", key)
	if !ok {
		t.Fatalf("%s was not stored", key)
	}

	names := unpack(t, body, root)
	if len(names) < 3 || names[0] != label+"/close.json" || names[1] != label+"/index.nul" || names[2] != label+"/" {
		t.Fatalf("entries: %q", names)
	}
	after := readTree(t, dir)

	// everything comes back but the journals, which it does have
	journals := 0
	for name, want := range before {
		if strings.Contains(name, ".journal/") {
			journals++
			if _, ok := after[name]; ok {
				t.Errorf("%s is in the record", name)
			}
			continue
		}
		if after[name] != want {
			t.Errorf("%s did not come back as it was", name)
		}
	}
	if journals == 0 {
		t.Error("premise: the session has no journals")
	}
	if len(after) != len(before)-journals+2 {
		t.Errorf("%d files came back, want %d", len(after), len(before)-journals+2)
	}

	// the index names each path's shard
	var want strings.Builder
	for _, s := range p.Shards {
		paths, err := ReadPathList(filepath.Join(dir, s.List()))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			want.WriteString(sprintf("%03d\t%s\x00", s.Number, path))
		}
	}
	if after[indexFile] != want.String() || want.Len() == 0 {
		t.Errorf("index:\n%q\nwant\n%q", after[indexFile], want.String())
	}

	var rec closeRecord
	if err := json.Unmarshal([]byte(after[closeFile]), &rec); err != nil {
		t.Fatal(err)
	}
	if rec.Label != label || rec.Bucket != "b" || rec.Prefix != "packs/" || rec.Stage != "verified, 2 skipped" || len(rec.Shards) != 2 {
		t.Errorf("close.json: %+v", rec)
	}
	for i, s := range rec.Shards {
		if s.Number != i+1 || s.Prefix != p.Shards[i].Prefix || s.Pack.Job != "1000" || s.Pack.Skipped != 1 ||
			s.Verify.Job != "1001" || s.Verify.Log != "verified" {
			t.Errorf("close.json shard %+v", s)
		}
	}

	// The unpacked session is the session: it stands where it did, and
	// can be patched.
	_, stdout, _ = runCmd("list", "-session-root", root)
	mustContain(t, stdout, label, "verified, 2 skipped")
	for _, path := range unreadable {
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if code, stdout, stderr := runCmd("patch", "-session-root", root, label); code != 0 {
		t.Fatalf("patch: exit %d: %s%s", code, stdout, stderr)
	}
	code, stdout, _ = runCmd("close", "-session-root", root, "-force", label)
	if code != 1 || !exists(t, dir) {
		t.Fatalf("closed with a round unsubmitted: exit %d: %s", code, stdout)
	}
	mustContain(t, stdout, "kept     "+label+": verified, 2 skipped; patch 1 prepped, not verified")

	r1 := filepath.Join(dir, "patch-1")
	record(t, r1, Submission{Kind: kindPack, JobID: "2000", Submitted: time.Now()})
	record(t, r1, Submission{Kind: kindVerify, JobID: "2001", Submitted: time.Now(), After: "2000"})
	for job, id := range map[string]string{packJob: "2000"} {
		if code := runSlurmTask(t, r1, job, id, 1); code != 0 {
			t.Fatalf("%s: exit %d", job, code)
		}
	}
	if code := runSlurmTask(t, r1, verifyJob, "2001", 1); code != 0 {
		t.Fatalf("patch verify: exit %d", code)
	}

	// closed again, it leaves the first record alone
	code, stdout, stderr = runCmd("close", "-session-root", root, "-verified")
	if code != 0 || exists(t, dir) {
		t.Fatalf("second close: exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "closed   "+label+" (verified (patched)): s3://b/packs/"+label+".session-2.tar.gz")
	if again, _ := f.Object("b", key); !bytes.Equal(again, body) {
		t.Error("the first record was changed")
	}
	second, _ := f.Object("b", "packs/"+label+".session-2.tar.gz")
	names = unpack(t, second, t.TempDir())
	n := 0
	for _, name := range names {
		if name == label+"/close.json" || name == label+"/index.nul" {
			n++
		}
	}
	if n != 2 {
		t.Errorf("the second record holds %d of the added files, want 2", n)
	}
	unpack(t, second, root)
	rec = closeRecord{}
	if err := json.Unmarshal([]byte(readTree(t, dir)[closeFile]), &rec); err != nil {
		t.Fatal(err)
	}
	if len(rec.Patches) != 2 || !rec.Patches[0].Packed || !rec.Patches[0].Verified || rec.Patches[0].Round != 1 {
		t.Errorf("close.json patches: %+v", rec.Patches)
	}
}

// Only a verified session is closed, whatever -force says, and never one
// with anything queued.
func TestCloseRefuses(t *testing.T) {
	slurm, root, labels, dir := cleanFixture(t)
	bin := scriptS3up(t, "echo ran >> "+root+"/ran")
	code, stdout, _ := runCmd("close", "-session-root", root, "-s3up", bin, "-force", labels[0], labels[1])
	if code != 1 {
		t.Errorf("exit %d", code)
	}
	mustContain(t, stdout, "kept     "+labels[0]+": prepped, not verified",
		"kept     "+labels[1]+": pack failed (1 of 2 shards), not verified")

	slurm.write("tasks", "5000|1|s3up-verify:"+labels[2]+"|PENDING|Priority|N/A|0:00|")
	if code, stdout, _ := runCmd("close", "-session-root", root, "-s3up", bin, "-force", labels[2]); code != 1 ||
		!strings.Contains(stdout, "kept     "+labels[2]+": ") {
		t.Errorf("queued: exit %d: %s", code, stdout)
	}
	slurm.write("tasks")

	t.Setenv("FAKE_SQUEUE_EXIT", "1")
	if code, _, stderr := runCmd("close", "-session-root", root, "-s3up", bin, labels[2]); code != 1 ||
		!strings.Contains(stderr, "nothing was closed") {
		t.Errorf("squeue broken: exit %d: %s", code, stderr)
	}
	t.Setenv("FAKE_SQUEUE_EXIT", "0")
	for _, args := range [][]string{{}, {"-older-than", "1d"}, {labels[2], "--", "x"}} {
		if code, _, _ := runCmd(append([]string{"close", "-session-root", root, "-s3up", bin}, args...)...); code != 2 {
			t.Errorf("%q: exit %d, want 2", args, code)
		}
	}
	for i := range labels {
		if !exists(t, dir(i)) {
			t.Errorf("%s was removed", labels[i])
		}
	}
	if exists(t, filepath.Join(root, "ran")) {
		t.Error("s3up was run")
	}
}

// Whatever goes wrong, the session is kept.
func TestCloseKeepsTheSessionOnFailure(t *testing.T) {
	for _, tc := range []struct {
		name, script string // LOG is a file in the session
		prep         func(t *testing.T, dir string)
		want         []string
	}{
		{"upload fails", "echo 'the reason' >&2; exit 1", nil,
			[]string{"the session is kept", "the reason"}},
		{"a file changes", "echo more >> LOG", nil,
			[]string{"logs/pack-900_1.out changed while the session was being closed", ".session.tar.gz holds it as it was"}},
		{"only a file's time changes", "touch -d 2001-01-01 LOG", nil,
			[]string{"logs/pack-900_1.out changed while"}},
		{"only a file's size changes", "touch -r LOG ref; echo more >> LOG; touch -r ref LOG", nil,
			[]string{"logs/pack-900_1.out changed while"}},
		{"a file appears", "echo more > LOG.new", nil,
			[]string{"logs changed while"}},
		{"a file goes", "rm LOG", nil,
			[]string{"changed while the session was being closed"}},
		{"a shard list is missing", "exit 0",
			func(t *testing.T, dir string) { os.Remove(filepath.Join(dir, "shards", "shard-002.nul")) },
			[]string{"bundling the session", "shard-002.nul"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, root, labels, dir := cleanFixture(t)
			if tc.prep != nil {
				tc.prep(t, dir(2))
			}
			script := strings.ReplaceAll(tc.script, "LOG", filepath.Join(dir(2), logsDir, "pack-900_1.out"))
			code, stdout, stderr := runCmd("close", "-session-root", root, "-s3up", scriptS3up(t, script), labels[2])
			if code != 1 || !exists(t, filepath.Join(dir(2), planFile)) || strings.Contains(stdout, "closed ") {
				t.Fatalf("exit %d: %s%s", code, stdout, stderr)
			}
			mustContain(t, stderr, tc.want...)
			noLitter(t, root)
		})
	}
}

// s3up is told the bucket, key, checksum and profile, and its warnings are
// passed on.
func TestCloseRunsS3up(t *testing.T) {
	_, root, labels, dir := cleanFixture(t)
	p, err := LoadPlan(dir(2))
	if err != nil {
		t.Fatal(err)
	}
	argv := filepath.Join(t.TempDir(), "argv")
	p.S3up = scriptS3up(t, `echo "$@" > `+argv+`; test -s session.tar.gz || exit 1; echo "2026/01/02 warning: size only" >&2; echo chatter`)
	p.Profile = "lab"
	if err := os.WriteFile(os.Getenv("AWS_CONFIG_FILE"), []byte("[profile lab]\nregion = us-east-1\naws_access_key_id = k\naws_secret_access_key = s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := p.Save(); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runCmd("close", "-session-root", root, labels[2])
	if code != 0 || exists(t, dir(2)) {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	got, _ := os.ReadFile(argv)
	if want := "-bucket b -key three/" + labels[2] + ".session.tar.gz -checksum SHA256 -profile lab session.tar.gz\n"; string(got) != want {
		t.Errorf("s3up was given %q, want %q", got, want)
	}
	if !strings.Contains(stderr, "warning: size only") || strings.Contains(stdout+stderr, "chatter") {
		t.Errorf("stderr: %s", stderr)
	}
}

// A session can be verified while an array it had before is still in the
// queue, whose tasks would find their session gone.
func TestCloseWaitsForAnEarlierArray(t *testing.T) {
	slurm, root, labels, dir := cleanFixture(t)
	writeLog(t, dir(2), "pack-777_1.out", "")
	slurm.write("tasks", "777|1|whatever|PENDING|Priority|N/A|0:00|")
	_, stdout, _ := runCmd("list", "-session-root", root)
	if r := row(t, stdout, labels[2]); !strings.Contains(r, " verified ") {
		t.Fatalf("premise: the session is not verified: %q", r)
	}
	code, stdout, stderr := runCmd("close", "-session-root", root, "-s3up", scriptS3up(t, "exit 0"), "-force", labels[2])
	if code != 1 || !exists(t, dir(2)) {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	mustContain(t, stdout, "kept     "+labels[2]+": jobs are still queued or running")
}

// -verified over the whole root closes only verified sessions, and says
// nothing of the rest.
func TestCloseVerifiedSweep(t *testing.T) {
	_, root, labels, dir := cleanFixture(t)
	code, stdout, stderr := runCmd("close", "-session-root", root, "-s3up", scriptS3up(t, "exit 0"), "-verified")
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	if !strings.HasPrefix(stdout, "closed   "+labels[2]+" (verified): ") || strings.Count(stdout, "\n") != 1 {
		t.Errorf("stdout:\n%s", stdout)
	}
	if !exists(t, dir(0)) || !exists(t, dir(1)) || exists(t, dir(2)) {
		t.Errorf("after close: %v %v %v", exists(t, dir(0)), exists(t, dir(1)), exists(t, dir(2)))
	}
}
