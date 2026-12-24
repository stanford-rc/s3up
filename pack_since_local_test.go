//go:build !windows

package main

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// walk lists everything beneath root and root itself, as find does.
func walk(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(p string, _ os.DirEntry, err error) error {
		out = append(out, p)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// packLocal packs paths since an earlier run, and must succeed.
func packLocal(t *testing.T, e *testS3, prefix, since string, paths []string, extra ...string) cliResult {
	t.Helper()
	if since != "" {
		extra = append([]string{"-since", since}, extra...)
	}
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, extra...)...)
	if r.Code != exitOK {
		t.Fatalf("pack %s: exit %d\n%s", prefix, r.Code, r.Stderr)
	}
	return r
}

// packed lists what the run at prefix packed, relative to root.
func packed(t *testing.T, e *testS3, prefix, root string) []string {
	t.Helper()
	var out []string
	for _, m := range getManifest(t, e, prefix).Members {
		rel, err := filepath.Rel(root, "/"+m.Name())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, rel)
	}
	sort.Strings(out)
	return out
}

// restored restores the source as of prefix and returns the state of what
// was beneath root.
func restored(t *testing.T, e *testS3, prefix, root string, extra ...string) map[string]string {
	t.Helper()
	dest := t.TempDir()
	r := restore(t, e, prefix, dest, append([]string{"-restore", "source", "-strip", root}, extra...)...)
	if r.Code != exitOK {
		t.Fatalf("restore %s: exit %d\n%s", prefix, r.Code, r.Stderr)
	}
	return treeState(t, dest)
}

func refused(t *testing.T, e *testS3, prefix, since, want string, paths ...string) {
	t.Helper()
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-since", since)...)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, want) {
		t.Errorf("since %s: exit %d, want a refusal with %q\nstderr: %s", since, r.Code, want, r.Stderr)
	}
	for _, k := range e.List(t) {
		if strings.HasPrefix(k, prefix) {
			t.Errorf("a refused run wrote %s", k)
		}
	}
}

func age(t *testing.T, p string, day int) {
	t.Helper()
	when := time.Date(2026, 3, day, 1, 2, 3, 456, time.UTC)
	if err := os.Chtimes(p, when, when); err != nil {
		t.Fatal(err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// localTree is a tree with a file of each fate, and a link.
func localTree(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for i, n := range []string{"same", "edited", "touched", "chmod", "goes", "sub/in", "sub/deep/er"} {
		must(t, os.MkdirAll(filepath.Dir(filepath.Join(root, n)), 0o755))
		age(t, writeFile(t, root, n, []byte("v1 "+n)), i+1)
	}
	must(t, os.Symlink("same", filepath.Join(root, "link")))
	return root
}

// A chain of runs packs only what changed, and each restores the whole tree
// as it was.
func TestPackSinceLocal(t *testing.T) {
	e := newTestS3(t)
	root := localTree(t)
	at := func(n string) string { return filepath.Join(root, n) }
	run := func(n int) string { return e.Key(fmt.Sprintf("tree/run%d/", n)) }

	packLocal(t, e, run(1), "", walk(t, root))
	if m := getManifest(t, e, run(1)); m.Run.BaselineSHA256 != "" {
		t.Error("a run without -since wrote a baseline")
	}
	state1 := treeState(t, root)

	writeFile(t, root, "edited", []byte("v2 longer"))
	age(t, at("touched"), 20)
	must(t, os.Chmod(at("chmod"), 0o600))
	must(t, os.Remove(at("goes")))
	writeFile(t, root, "new%41", []byte("new"))
	must(t, os.Remove(at("link")))
	must(t, os.Symlink("edited", at("link")))
	r := packLocal(t, e, run(2), run(1), walk(t, root))
	if !strings.Contains(r.Stderr, "compared the list with run "+e.Bucket+"/"+run(1)+": 5 new or changed (") ||
		!strings.Contains(r.Stderr, "6 unchanged or carried, 1 of them with a new mode or owner, 1 deleted") {
		t.Errorf("comparison: %s", r.Stderr)
	}
	if !strings.Contains(r.Stderr, " 0 tombstones, 1 deleted\n") {
		t.Errorf("closing line: %s", r.Stderr)
	}
	// the top directory's mtime moved with its entries
	sameNames(t, "run 2 packed", packed(t, e, run(2), root), ".", "edited", "link", "new%41", "touched")
	state2 := treeState(t, root)

	m := getManifest(t, e, run(2))
	if m.Run.Since != run(1) || m.Run.SinceRuns != nil || m.Run.Baseline != 11 || m.Run.Deleted != 1 {
		t.Errorf("run record %+v", m.Run)
	}
	b := readBaseline(t, e, run(2))
	name := func(n string) string { return strings.TrimPrefix(at(n), "/") }
	if c := b[name("chmod")]; c.Run != run(1) || c.Mode != "0600" || c.UID == nil || *c.UID != os.Getuid() {
		t.Errorf("chmod's record %+v", c)
	}
	if c := b[name("same")]; c.Run != run(1) || c.Mode != "0644" || c.ETag != "" {
		t.Errorf("same's record %+v", c)
	}
	if c := b[name("link")]; c.Run != run(2) || c.Kind != packmanifest.KindSymlink || c.Target != "edited" {
		t.Errorf("link's record %+v", c)
	}
	if d := readDeleted(t, e, run(2)); len(d) != 1 || d[name("goes")].Run != run(1) {
		t.Errorf("deleted %+v", d)
	}

	// nothing changed: nothing packed, from a baseline this time
	packLocal(t, e, run(3), run(2), walk(t, root))
	sameNames(t, "run 3 packed", packed(t, e, run(3), root))

	must(t, os.RemoveAll(at("sub")))
	writeFile(t, root, "edited", []byte("v4"))
	packLocal(t, e, run(4), run(3), walk(t, root))
	sameNames(t, "run 4 packed", packed(t, e, run(4), root), ".", "edited")

	sameState(t, restored(t, e, run(1), root), state1)
	sameState(t, restored(t, e, run(2), root), state2)
	sameState(t, restored(t, e, run(3), root), state2)
	sameState(t, restored(t, e, run(4), root), treeState(t, root))
	sameState(t, restored(t, e, e.Key("tree/"), root), treeState(t, root))

	// one file, through the baseline, gets its later mode
	out := filepath.Join(t.TempDir(), "out")
	r = runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", run(4), "-member", at("chmod"), "-o", out)
	if fi, err := os.Stat(out); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("chmod restored as %v, %v\n%s", fi, err, r.Stderr)
	}
	r, _ = extractTo(t, e, run(4), at("goes"))
	if r.Code != exitFailure {
		t.Errorf("a deleted file was found: %s", r.Stderr)
	}
}

// Files the list leaves out are looked for on disk.
func TestPackSinceLocalUnlisted(t *testing.T) {
	e := newTestS3(t)
	root := localTree(t)
	at := func(n string) string { return filepath.Join(root, n) }
	run1, run2, run3 := e.Key("run1/"), e.Key("run2/"), e.Key("run3/")
	packLocal(t, e, run1, "", walk(t, root))

	// an unlisted change is not seen; a listed file that is gone, and an
	// unlisted one beneath what is now a file, are deleted
	writeFile(t, root, "edited", []byte("not listed"))
	must(t, os.Remove(at("goes")))
	must(t, os.Remove(at("touched")))
	must(t, os.RemoveAll(at("sub")))
	writeFile(t, root, "sub", []byte("a file now"))
	packLocal(t, e, run2, run1, []string{at("sub"), at("goes")})
	sameNames(t, "packed", packed(t, e, run2, root), "sub")
	var gone []string
	for n := range readDeleted(t, e, run2) {
		rel, _ := filepath.Rel(root, "/"+n)
		gone = append(gone, rel)
	}
	sort.Strings(gone)
	sameNames(t, "deleted", gone, "goes", "sub/deep", "sub/deep/er", "sub/in", "touched")
	dest := t.TempDir()
	r := restore(t, e, run2, dest, "-restore", "source", "-strip", root)
	if strings.Contains(r.Stderr, "older versions") {
		t.Errorf("a listed file that was gone is called stale: %s", r.Stderr)
	}
	if got := contents(t, dest); got["edited"] != "v1 edited" || got["sub"] != "a file now" || got["goes"] != "" {
		t.Errorf("restored %v", got)
	}

	// an empty list still finds deletions
	must(t, os.Remove(at("same")))
	packLocal(t, e, run3, run2, nil)
	if d := readDeleted(t, e, run3); len(d) != 1 {
		t.Errorf("empty list: deleted %v", d)
	}
}

// A directory that became a link takes what was in it with it, even where
// the link leads to the same files.
func TestPackSinceLocalDirBecomesLink(t *testing.T) {
	e := newTestS3(t)
	root := localTree(t)
	run1, run2 := e.Key("run1/"), e.Key("run2/")
	packLocal(t, e, run1, "", walk(t, root))
	moved := filepath.Join(t.TempDir(), "moved")
	must(t, os.Rename(filepath.Join(root, "sub"), moved))
	must(t, os.Symlink(moved, filepath.Join(root, "sub")))
	packLocal(t, e, run2, run1, walk(t, root))
	if n := len(readDeleted(t, e, run2)); n != 3 {
		t.Errorf("%d deleted, want 3", n)
	}
	sameState(t, restored(t, e, run2, root), treeState(t, root))
}

// Lists of relative paths look for files relative to the directory.
func TestPackSinceLocalRelative(t *testing.T) {
	e := newTestS3(t)
	root := localTree(t)
	t.Chdir(root)
	run1, run2, run3 := e.Key("run1/"), e.Key("run2/"), e.Key("run3/")
	packLocal(t, e, run1, "", walk(t, "."))
	must(t, os.Remove("goes"))
	packLocal(t, e, run2, run1, []string{"same"})
	d := readDeleted(t, e, run2)
	if _, ok := d["goes"]; len(d) != 1 || !ok {
		t.Errorf("deleted %v", d)
	}
	// with both kinds listed, either place will do
	other := writeFile(t, t.TempDir(), "x", nil)
	packLocal(t, e, run3, run2, []string{"same", other})
	if d := readDeleted(t, e, run3); len(d) != 0 {
		t.Errorf("mixed list: deleted %v", d)
	}

	// from elsewhere, or by absolute path, none of them is found
	refused(t, e, e.Key("run4/"), run2, "none of the 7 files", walk(t, root)...)
	t.Chdir(t.TempDir())
	refused(t, e, e.Key("run4/"), run2, "none of the 7 files", ".")
}

// An unmounted file system leaves its mount point, empty.
func TestPackSinceLocalUnmounted(t *testing.T) {
	e := newTestS3(t)
	root := localTree(t)
	run1 := e.Key("run1/")
	packLocal(t, e, run1, "", walk(t, root))
	kept := root + ".away"
	must(t, os.Rename(root, kept))
	defer os.Rename(kept, root)
	refused(t, e, e.Key("run2/"), run1, "check that the file system is mounted")
	must(t, os.Mkdir(root, 0o755))
	defer os.Remove(root)
	refused(t, e, e.Key("run2/"), run1, "none of the 8 files", root)
}

// What cannot be looked up is not taken for gone.
func TestPackSinceLocalUnreadable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads everything")
	}
	e := newTestS3(t)
	root := localTree(t)
	run1, run2 := e.Key("run1/"), e.Key("run2/")
	packLocal(t, e, run1, "", walk(t, root))
	sub := filepath.Join(root, "sub")
	must(t, os.Chmod(sub, 0))
	defer os.Chmod(sub, 0o755)
	// listed and unreadable, or changed and unreadable: the old copy stays
	same := filepath.Join(root, "same")
	writeFile(t, root, "same", []byte("changed"))
	must(t, os.Chmod(same, 0))
	r := packLocal(t, e, run2, run1, []string{same, filepath.Join(sub, "in")}, "-skipped-ok")
	if !strings.Contains(r.Stderr, "unable to tell whether 2 files") {
		t.Errorf("stderr: %s", r.Stderr)
	}
	if d := readDeleted(t, e, run2); len(d) != 0 {
		t.Errorf("deleted %v", d)
	}
	b := readBaseline(t, e, run2)
	if len(b) != 11 || b[strings.TrimPrefix(same, "/")].Run != run1 {
		t.Errorf("%d in the baseline: %v", len(b), b)
	}
	dest := t.TempDir()
	r = restore(t, e, run2, dest, "-restore", "source", "-strip", root)
	if contents(t, dest)["same"] != "v1 same" || !strings.Contains(r.Stderr, "skipped 2 new or changed files, so some") {
		t.Errorf("restored %v\n%s", contents(t, dest), r.Stderr)
	}
}

// -since takes every run beneath a prefix, with their patches.
func TestPackSinceLocalShards(t *testing.T) {
	e := newTestS3(t)
	root := t.TempDir()
	at := func(n string) string { return filepath.Join(root, n) }
	for _, n := range []string{"a", "b", "goes"} {
		writeFile(t, root, n, []byte(n))
	}
	top := e.Key("lab/")
	packLocal(t, e, top+"full/shard-1/", "", []string{root, at("a"), at("late")})
	packLocal(t, e, top+"full/shard-2/", "", []string{at("b"), at("goes")})
	writeFile(t, root, "late", []byte("late"))
	if r := packPatch(t, e, top+"full/shard-1/", "1", at("late")); r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	age(t, root, 1)

	writeFile(t, root, "b", []byte("b2"))
	must(t, os.Remove(at("goes")))
	inc := top + "inc/"
	// the new run may itself be beneath the prefix
	r := packLocal(t, e, inc, top, walk(t, root))
	if !strings.Contains(r.Stderr, "compared the list with 2 runs beneath "+e.Bucket+"/"+top) {
		t.Errorf("stderr: %s", r.Stderr)
	}
	sameNames(t, "packed", packed(t, e, inc, root), ".", "b")
	m := getManifest(t, e, inc)
	if want := []string{top + "full/shard-1/", top + "full/shard-2/"}; !reflect.DeepEqual(m.Run.SinceRuns, want) {
		t.Errorf("since_runs %q", m.Run.SinceRuns)
	}
	if rec := readBaseline(t, e, inc)[strings.TrimPrefix(at("late"), "/")]; rec.Run != top+"full/shard-1.patch-1/" {
		t.Errorf("late's record %+v", rec)
	}
	want := treeState(t, root)
	sameState(t, restored(t, e, inc, root), want)
	sameState(t, restored(t, e, top, root), want) // the shards are superseded

	// a patch of the new run counts, for restores and as a base
	writeFile(t, root, "b", []byte("b3"))
	if r := packPatch(t, e, inc, "1", at("b")); r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	sameState(t, restored(t, e, inc, root), treeState(t, root))
	packLocal(t, e, top+"inc2/", top, walk(t, root))
	sameNames(t, "packed after a patch", packed(t, e, top+"inc2/", root))

	// two runs that continue from one
	packLocal(t, e, top+"fork/", inc, walk(t, root))
	refused(t, e, top+"x/", top, "both continue from "+inc, walk(t, root)...)
	r = restore(t, e, top, t.TempDir(), "-restore", "source")
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "neither is the newest") {
		t.Errorf("fork: exit %d\n%s", r.Code, r.Stderr)
	}
}

func TestPackSinceLocalRefusals(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	root := localTree(t)
	all := walk(t, root)
	same := filepath.Join(root, "same")
	next := e.Key("next/")

	refused(t, e, next, e.Key("none/"), "there is no run at or beneath", all...)

	one := e.Key("two/1/")
	packLocal(t, e, one, "", all)
	writeFile(t, root, "same", []byte("other"))
	packLocal(t, e, e.Key("two/2/"), "", []string{root, same})
	refused(t, e, next, e.Key("two/"), "hold different copies of "+strings.TrimPrefix(same, "/"), all...)

	f.DeleteRaw(e.Bucket, e.Key("two/2/manifest.jsonl.gz"))
	refused(t, e, next, e.Key("two/"), "1 run did not finish: "+e.Key("two/2/"), all...)

	if r := packPatch(t, e, one, "1", same); r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	refused(t, e, next, e.Key("two/1.patch-1/"), "is a patch of "+one, all...)
	pm := e.Key("two/1.patch-1/manifest.jsonl.gz")
	f.PutRaw(e.Bucket, pm, []byte("junk"))
	refused(t, e, next, one, "1 patch run of", all...)

	s := newS3Source(t, e)
	s.put("o", []byte("o"))
	mustPack(t, s, e.Key("s3/"))
	refused(t, e, next, e.Key("s3/"), "not local files", all...)
	if r := packS3(t, s, next, nil, "-since", one); r.Code != exitFailure || !strings.Contains(r.Stderr, "read from local files") {
		t.Errorf("S3 since local: %s", r.Stderr)
	}
}

// An interrupted run is carried on, and its baseline has what each attempt
// packed.
func TestPackSinceLocalResume(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	root := t.TempDir()
	for i, n := range []string{"a", "b", "c", "d"} {
		writeFile(t, root, n, testData(5<<20, uint64(i)))
	}
	// the attempt carried on is beneath -since, and has no manifest yet
	top := e.Key("lab/")
	run1, run2 := top+"run1/", top+"run2/"
	packLocal(t, e, run1, "", walk(t, root))
	for i, n := range []string{"a", "b", "c"} {
		writeFile(t, root, n, testData(5<<20+1, uint64(10+i)))
	}
	must(t, os.Remove(filepath.Join(root, "d")))
	journal := filepath.Join(t.TempDir(), "j")
	args := packArgs(e, run2, "-since", top, "-journal", journal, "-run-id", testRunID)

	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpPutObject && strings.HasSuffix(r.Key, "/"+packmanifest.FileName) {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	})
	if r := runCLI(t, e, nulList(walk(t, root)...), args...); r.Code != exitFailure {
		t.Fatalf("exit %d, want a failure\n%s", r.Code, r.Stderr)
	}
	f.SetFault(nil)
	other := append(packArgs(e, run2, "-journal", journal, "-run-id", testRunID, "-resume"), "-since", e.Key("other/"))
	if r := runCLI(t, e, nil, other...); r.Code != exitFailure || !strings.Contains(r.Stderr, "written by a run -since") {
		t.Errorf("resumed with another -since: %d %s", r.Code, r.Stderr)
	}
	// a file packed by the first attempt has gone since
	must(t, os.Remove(filepath.Join(root, "a")))
	r := runCLI(t, e, nulList(walk(t, root)...), append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: %s", r.Stderr)
	}
	b := readBaseline(t, e, run2)
	for _, n := range []string{"a", "b", "c"} {
		if rec := b[strings.TrimPrefix(filepath.Join(root, n), "/")]; rec.Run != run2 {
			t.Errorf("%s: %+v", n, rec)
		}
	}
	if d := readDeleted(t, e, run2); len(b) != 4 || len(d) != 1 {
		t.Errorf("%d in the baseline, %d deleted", len(b), len(d))
	}
}

// A command after -- supplies the list, and decides with its exit status
// whether the run counts.
func TestPackSinceLocalCommand(t *testing.T) {
	if _, err := exec.LookPath("find"); err != nil {
		t.Skip("no find")
	}
	e := newTestS3(t)
	root := localTree(t)
	run1, run2, run3 := e.Key("run1/"), e.Key("run2/"), e.Key("run3/")
	packLocal(t, e, run1, "", walk(t, root))
	writeFile(t, root, "edited", []byte("v2 longer"))
	r := runCLI(t, e, nil, packArgs(e, run2, "-since", run1, "--", "find", root, "-print0")...)
	if r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	sameNames(t, "packed", packed(t, e, run2, root), "edited")
	r = runCLI(t, e, nil, packArgs(e, run3, "-since", run1, "--", "find", root, root+"/nowhere", "-print0")...)
	if r.Code != exitFailure || e.Exists(t, run3+packmanifest.FileName) || e.Exists(t, run3+packmanifest.BaselineName) {
		t.Errorf("a failed command: exit %d\n%s", r.Code, r.Stderr)
	}
}

// A key two names could share stays with the name an earlier run gave it to.
func TestPackSinceLocalKeys(t *testing.T) {
	e := newTestS3(t)
	root := t.TempDir()
	odd := writeFile(t, root, "a\tb", []byte("tab"))
	run1, run2 := e.Key("run1/"), e.Key("run2/")
	packLocal(t, e, run1, "", []string{odd})
	key := getManifest(t, e, run1).Members[0].Key
	plain := writeFile(t, root, filepath.Base(key), []byte("percent"))
	packLocal(t, e, run2, run1, []string{odd, plain})
	keys := map[string]bool{}
	for _, rec := range readBaseline(t, e, run2) {
		keys[rec.Key] = true
	}
	if len(keys) != 2 || !keys[key] || !keys[key+"~s3up1"] {
		t.Errorf("keys %v, want %s and its ~s3up1", keys, key)
	}
}

func TestLocalChains(t *testing.T) {
	run := func(prefix string, since ...string) packrun.Run {
		r := packmanifest.RunRecord{}
		if len(since) == 1 {
			r.Since = since[0]
		} else if len(since) > 1 {
			r.Since, r.SinceRuns = "above/", since
		}
		return packrun.Run{Prefix: prefix, Manifest: &packmanifest.Manifest{Run: r}}
	}
	for name, tc := range map[string]struct {
		runs []packrun.Run
		want string // "" for a refusal
	}{
		"chain":                {[]packrun.Run{run("p/1/"), run("p/2/", "p/1/"), run("p/3/", "p/2/")}, "p/3/"},
		"shards":               {[]packrun.Run{run("p/1/"), run("p/2/"), run("p/3/", "p/1/", "p/2/")}, "p/3/"},
		"a shard added since":  {[]packrun.Run{run("p/1/"), run("p/2/"), run("p/3/", "p/1/", "p/x/"), run("p/x/")}, "p/2/ p/3/"},
		"two trees":            {[]packrun.Run{run("p/a1/"), run("p/a2/", "p/a1/"), run("p/b1/"), run("p/b2/", "p/b1/")}, "p/a2/ p/b2/"},
		"fork":                 {[]packrun.Run{run("p/1/"), run("p/2/", "p/1/"), run("p/3/", "p/1/")}, ""},
		"fork further back":    {[]packrun.Run{run("p/1/"), run("p/2/", "p/1/"), run("p/3/", "p/2/"), run("p/4/", "p/1/")}, ""},
		"fork from outside":    {[]packrun.Run{run("p/2/", "q/1/"), run("p/3/", "q/1/")}, ""},
		"missing middle":       {[]packrun.Run{run("p/1/"), run("p/3/", "p/2/")}, ""},
		"missing start, alone": {[]packrun.Run{run("p/3/", "p/2/")}, "p/3/"},
		"cycle":                {[]packrun.Run{run("p/1/", "p/2/"), run("p/2/", "p/1/"), run("p/3/", "p/2/")}, "p/3/"},
		"start elsewhere":      {[]packrun.Run{run("p/1/"), run("p/3/", "q/2/")}, "p/1/ p/3/"},
	} {
		got, err := newestRuns(tc.runs, "p/")
		var names []string
		for _, r := range got {
			names = append(names, r.Prefix)
		}
		if (err != nil) != (tc.want == "") || strings.Join(names, " ") != tc.want {
			t.Errorf("%s: %q, %v; want %q", name, names, err, tc.want)
		}
	}
}

// Runs beneath -since may share files that are the same in each, and
// directories even when they are not.
func TestPackSinceLocalShared(t *testing.T) {
	e := newTestS3(t)
	root := localTree(t)
	same := filepath.Join(root, "same")
	packLocal(t, e, e.Key("lab/1/"), "", walk(t, root))
	age(t, root, 9)
	packLocal(t, e, e.Key("lab/2/"), "", []string{root, same})
	packLocal(t, e, e.Key("next/"), e.Key("lab/"), walk(t, root))
	for _, n := range packed(t, e, e.Key("next/"), root) {
		if n != "." {
			t.Errorf("packed %s", n)
		}
	}
}

func TestCompareLocal(t *testing.T) {
	dir := t.TempDir()
	at := func(n string) string { return filepath.Join(dir, n) }
	record := func(p string) *packmanifest.BaselineRecord {
		c := candidate{path: p}
		if reason, err := inspect(&c); reason != "" {
			t.Fatal(p, reason, err)
		}
		rec := remode(&packmanifest.BaselineRecord{Kind: c.kind, Target: c.target,
			MTime: c.fi.ModTime().UTC().Format(time.RFC3339Nano)}, &c)
		if c.kind == "" {
			rec.Size = c.fi.Size()
		}
		return rec
	}
	writeFile(t, dir, "f", []byte("abc"))
	writeFile(t, dir, "empty", nil)
	must(t, os.Mkdir(at("d"), 0o755))
	must(t, os.Symlink("f", at("l")))
	uid := os.Getuid() + 1

	for name, tc := range map[string]struct {
		path          string
		change        func(*packmanifest.BaselineRecord)
		same, remoded bool
	}{
		"file":         {"f", nil, true, false},
		"directory":    {"d", nil, true, false},
		"link":         {"l", nil, true, false},
		"file size":    {"f", func(r *packmanifest.BaselineRecord) { r.Size++ }, false, false},
		"file mtime":   {"f", func(r *packmanifest.BaselineRecord) { r.MTime = "2026-01-02T03:04:05Z" }, false, false},
		"file mode":    {"f", func(r *packmanifest.BaselineRecord) { r.Mode = "0600" }, true, true},
		"file owner":   {"f", func(r *packmanifest.BaselineRecord) { r.UID = &uid }, true, true},
		"file group":   {"f", func(r *packmanifest.BaselineRecord) { r.GID = &uid }, true, true},
		"file no gid":  {"f", func(r *packmanifest.BaselineRecord) { r.GID = nil }, true, true},
		"user name":    {"f", func(r *packmanifest.BaselineRecord) { r.User = "other" }, true, false},
		"was a dir":    {"empty", func(r *packmanifest.BaselineRecord) { r.Kind = packmanifest.KindDir }, false, false},
		"link target":  {"l", func(r *packmanifest.BaselineRecord) { r.Target = "g" }, false, false},
		"dir mode":     {"d", func(r *packmanifest.BaselineRecord) { r.Mode = "0700" }, false, true},
		"link's owner": {"l", func(r *packmanifest.BaselineRecord) { r.UID = &uid }, false, true},
	} {
		rec := record(at(tc.path))
		if tc.change != nil {
			tc.change(rec)
		}
		c := candidate{path: at(tc.path)}
		inspect(&c)
		if same, remoded := compare(rec, &c); same != tc.same || remoded != tc.remoded {
			t.Errorf("%s: same %v, remoded %v; want %v, %v", name, same, remoded, tc.same, tc.remoded)
		}
	}
}

func TestCheckLocalCopy(t *testing.T) {
	m := packmanifest.MemberRecord{Key: "a", MTime: "t", Kind: packmanifest.KindSymlink, Target: "x", Mode: "0777"}
	rec := baselineOf("r/", &m)
	if err := checkCopy(rec, &m); err != nil {
		t.Error(err)
	}
	for what, change := range map[string]func(*packmanifest.BaselineRecord){
		"kind":   func(r *packmanifest.BaselineRecord) { r.Kind = "" },
		"target": func(r *packmanifest.BaselineRecord) { r.Target = "y" },
	} {
		bad := *rec
		change(&bad)
		if checkCopy(&bad, &m) == nil {
			t.Errorf("another %s was accepted", what)
		}
	}
}

// A patch of a run made with -since fills it in for a restore: what it
// holds is neither stale nor lost with an earlier run, and one that cannot
// be used is a failure.
func TestRestoreSinceLocalPatched(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads everything")
	}
	e := newTestS3(t)
	f := e.requireFake(t)
	root := localTree(t)
	edited := filepath.Join(root, "edited")
	run1, run2 := e.Key("run1/"), e.Key("run2/")
	packLocal(t, e, run1, "", walk(t, root))
	writeFile(t, root, "edited", []byte("v2 longer"))
	must(t, os.Chmod(edited, 0))
	packLocal(t, e, run2, run1, walk(t, root), "-skipped-ok")
	must(t, os.Chmod(edited, 0o644))
	args := []string{"-restore", "source", "-strip", root}
	if r := restore(t, e, run2, t.TempDir(), args...); !strings.Contains(r.Stderr, "older versions") {
		t.Errorf("no note of the skipped file: %s", r.Stderr)
	}
	if r := packPatch(t, e, run2, "1", edited); r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	dest := t.TempDir()
	r := restore(t, e, run2, dest, args...)
	if r.Code != exitOK || contents(t, dest)["edited"] != "v2 longer" || strings.Contains(r.Stderr, "older versions") {
		t.Errorf("patched: exit %d, %v\n%s", r.Code, contents(t, dest), r.Stderr)
	}

	body := e.Get(t, run1+packmanifest.FileName)
	f.DeleteRaw(e.Bucket, run1+packmanifest.FileName)
	dest = t.TempDir()
	r = restore(t, e, run2, dest, args...)
	if got := contents(t, dest); r.Code != exitFailure || len(got) != 1 || got["edited"] != "v2 longer" {
		t.Errorf("run 1 lost: exit %d, %v\n%s", r.Code, got, r.Stderr)
	}
	f.PutRaw(e.Bucket, run1+packmanifest.FileName, body)

	f.PutRaw(e.Bucket, strings.TrimSuffix(run2, "/")+".patch-1/"+packmanifest.FileName, []byte("junk"))
	if r = restore(t, e, run2, t.TempDir(), args...); r.Code != exitFailure || !strings.Contains(r.Stderr, "ignoring patch") {
		t.Errorf("unusable patch: exit %d\n%s", r.Code, r.Stderr)
	}
}
