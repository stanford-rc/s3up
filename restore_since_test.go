//go:build !windows

package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// contents reads every file beneath root, by relative path.
func contents(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			t.Fatal(err)
		}
		if d.Type().IsRegular() {
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			rel, _ := filepath.Rel(root, p)
			out[rel] = string(b)
		}
		return nil
	})
	return out
}

func wantContents(t *testing.T, dest string, want map[string]string) {
	t.Helper()
	if got := contents(t, dest); !reflect.DeepEqual(got, want) {
		t.Errorf("restored %v, want %v", got, want)
	}
}

// sinceChain makes three runs of one source under copies/, and returns the
// source, the prefix above them, and the source's contents as of each.
//
//	run1: same, changes (v1), goes, sub/old
//	run2: changes (v2), added; goes is gone
//	run3: changes (v3), late;  sub/old is gone
func sinceChain(t *testing.T, e *testS3) (*s3Source, string, []map[string]string) {
	t.Helper()
	s := newS3Source(t, e)
	parent := e.Key("copies/")
	state := map[string]string{}
	var states []map[string]string
	step := func(run string, put map[string]string, gone string, extra ...string) {
		for k, v := range put {
			s.put(k, []byte(v))
			state[k] = v
		}
		if gone != "" {
			s.f.DeleteRaw(e.Bucket, s.prefix+gone)
			delete(state, gone)
		}
		mustPack(t, s, parent+run, extra...)
		now := map[string]string{}
		for k, v := range state {
			now[k] = v
		}
		states = append(states, now)
	}
	step("run1/", map[string]string{"same": "same", "changes": "v1", "goes": "goes", "sub/old": "old"}, "")
	step("run2/", map[string]string{"changes": "v2", "added": "added"}, "goes", "-since", parent+"run1/")
	step("run3/", map[string]string{"changes": "v3", "late": "late"}, "sub/old", "-since", parent+"run2/")
	return s, parent, states
}

// -restore source gives the source as of any run, and -restore run what the
// run packed; a run made with -since needs one or the other.
func TestRestoreSource(t *testing.T) {
	e := newTestS3(t)
	s, parent, states := sinceChain(t, e)
	strip := s.url("")

	for i, run := range []string{"run1/", "run2/", "run3/"} {
		dest := t.TempDir()
		r := restore(t, e, parent+run, dest, "-strip", strip, "-restore", "source")
		wantVerbs(t, r, exitOK, map[string]int{"restored": len(states[i])})
		wantContents(t, dest, states[i])
		if i > 0 && !strings.Contains(r.Stderr, "as of run "+parent+run) {
			t.Errorf("the log does not say as of what: %s", r.Stderr)
		}
	}

	dest := t.TempDir()
	r := restore(t, e, parent+"run3/", dest, "-strip", strip, "-restore", "run")
	wantVerbs(t, r, exitOK, map[string]int{"restored": 2})
	wantContents(t, dest, map[string]string{"changes": "v3", "late": "late"})

	// refused without it, dry or not, but the first run needs nothing
	for _, extra := range [][]string{nil, {"-n"}} {
		dest := t.TempDir()
		r := restore(t, e, parent+"run3/", dest, extra...)
		if r.Code != exitFailure || r.Stdout != "" || len(contents(t, dest)) != 0 ||
			!strings.Contains(r.Stderr, "-restore source") || !strings.Contains(r.Stderr, "-restore run") ||
			!strings.Contains(r.Stderr, parent+"run2/") {
			t.Errorf("%q: exit %d\nstderr: %s", extra, r.Code, r.Stderr)
		}
	}
	dest = t.TempDir()
	restore(t, e, parent+"run1/", dest, "-strip", strip)
	wantContents(t, dest, states[0])

	// each volume that holds something wanted is read once, and no other
	before := len(volumeGets(s.f))
	restore(t, e, parent+"run3/", t.TempDir(), "-strip", strip, "-restore", "source", "-include", "/same")
	gets := volumeGets(s.f)[before:]
	if len(gets) != 1 || !strings.HasPrefix(gets[0].Key, parent+"run1/") {
		t.Errorf("GETs for one file of run 1: %+v", gets)
	}
}

// Above a chain, the source is its newest run's.
func TestRestoreSourceParent(t *testing.T) {
	e := newTestS3(t)
	s, parent, states := sinceChain(t, e)
	strip := s.url("")
	source := func(extra ...string) (cliResult, string) {
		dest := t.TempDir()
		return restore(t, e, parent, dest, append(extra, "-strip", strip)...), dest
	}

	r, _ := source()
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "newest run") {
		t.Errorf("no -restore: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	before := len(s.f.Calls(s3fake.OpGetObject))
	r, dest := source("-restore", "source")
	wantVerbs(t, r, exitOK, map[string]int{"restored": len(states[2])})
	fetched := map[string]int{}
	for _, c := range s.f.Calls(s3fake.OpGetObject)[before:] {
		if strings.HasPrefix(c.Key, parent+"run") && strings.HasSuffix(c.Key, "/"+packmanifest.FileName) {
			fetched[c.Key]++
		}
	}
	for k, n := range fetched {
		if n != 1 {
			t.Errorf("%s was read %d times", k, n)
		}
	}
	if len(fetched) != 3 {
		t.Errorf("manifests read: %v", fetched)
	}
	wantContents(t, dest, states[2])

	// what each run packed, together: the versions of one object clash
	if r, _ := source("-restore", "run"); r.Code != exitFailure || !strings.Contains(r.Stderr, "more than one run") {
		t.Errorf("-restore run: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	r, dest = source("-restore", "run", "-exclude", "changes")
	wantVerbs(t, r, exitOK, map[string]int{"restored": 5})
	if contents(t, dest)["goes"] != "goes" {
		t.Error("-restore run left out what run 1 packed")
	}

	// a run that did not finish is named, and the one before it used
	s.f.PutRaw(e.Bucket, parent+"run4/vol_000001.tar", []byte("x"))
	r, dest = source("-restore", "source")
	wantVerbs(t, r, exitFailure, map[string]int{"restored": len(states[2])})
	if !strings.Contains(r.Stderr, "run4/ has no manifest") {
		t.Errorf("stderr: %s", r.Stderr)
	}
	s.f.DeleteRaw(e.Bucket, parent+"run4/vol_000001.tar")

	// a second chain, of another source, is restored with it
	other := &s3Source{e: e, f: s.f, prefix: e.Key("other/"), data: map[string][]byte{}}
	other.put("o", []byte("o1"))
	mustPack(t, other, parent+"x1/")
	other.put("o", []byte("o2"))
	mustPack(t, other, parent+"x2/", "-since", parent+"x1/")
	dest = t.TempDir()
	r = restore(t, e, parent, dest, "-restore", "source")
	wantVerbs(t, r, exitOK, map[string]int{"restored": len(states[2]) + 1})
	if got := contents(t, dest)[other.name(other.prefix+"o")]; got != "o2" {
		t.Errorf("the other source's object holds %q", got)
	}

	// two runs that continue from the same one leave no newest
	mustPack(t, s, parent+"fork/", "-since", parent+"run2/")
	r, dest = source("-restore", "source")
	if r.Code != exitFailure || len(contents(t, dest)) != 0 ||
		!strings.Contains(r.Stderr, parent+"fork/, "+parent+"run3/") {
		t.Errorf("fork: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
}

func TestNewestRuns(t *testing.T) {
	run := func(prefix, since, source string) packrun.Run {
		return packrun.Run{Prefix: prefix, Manifest: &packmanifest.Manifest{
			Run: packmanifest.RunRecord{Since: since, Source: source}}}
	}
	for name, tc := range map[string]struct {
		runs []packrun.Run
		want string // "" for a refusal
	}{
		"chain":                 {[]packrun.Run{run("1/", "", "s"), run("2/", "1/", "s"), run("3/", "2/", "s")}, "3/"},
		"start elsewhere":       {[]packrun.Run{run("2/", "1/", "s"), run("3/", "2/", "s")}, "3/"},
		"two sources":           {[]packrun.Run{run("1/", "", "s"), run("2/", "1/", "s"), run("a/", "", "t")}, "2/ a/"},
		"local runs":            {[]packrun.Run{run("1/", "", ""), run("2/", "", "")}, "1/ 2/"},
		"full copies":           {[]packrun.Run{run("1/", "", "s"), run("2/", "", "s")}, "1/ 2/"},
		"fork":                  {[]packrun.Run{run("1/", "", "s"), run("2/", "1/", "s"), run("3/", "1/", "s")}, ""},
		"missing middle":        {[]packrun.Run{run("1/", "", "s"), run("3/", "2/", "s")}, ""},
		"full copy and a chain": {[]packrun.Run{run("0/", "", "s"), run("1/", "", "s"), run("2/", "1/", "s")}, ""},
	} {
		got, err := newestRuns(tc.runs, "")
		var names []string
		for _, r := range got {
			names = append(names, r.Prefix)
		}
		if (err != nil) != (tc.want == "") || strings.Join(names, " ") != tc.want {
			t.Errorf("%s: %q, %v; want %q", name, names, err, tc.want)
		}
	}
}

// One member is found through the baseline without being asked to.
func TestExtractThroughBaseline(t *testing.T) {
	e := newTestS3(t)
	s, parent, _ := sinceChain(t, e)
	run3 := parent + "run3/"
	name := func(rel string) string { return s.name(s.prefix + rel) }

	for _, want := range []string{name("same"), s.url("same"), "/" + name("same")} {
		r, b := extractTo(t, e, run3, want)
		if r.Code != exitOK || string(b) != "same" || !strings.Contains(r.Stderr, "using the copy in run "+parent+"run1/") {
			t.Errorf("%s: exit %d, %q\nstderr: %s", want, r.Code, b, r.Stderr)
		}
	}
	if r, b := extractTo(t, e, run3, name("same"), "-restore", "source"); r.Code != exitOK || string(b) != "same" {
		t.Errorf("-restore source: exit %d, %q\nstderr: %s", r.Code, b, r.Stderr)
	}
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", run3, "-member", name("same"), "-verify-only")
	if r.Code != exitOK {
		t.Errorf("-verify-only: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	// what the run packed itself needs no baseline
	if r, b := extractTo(t, e, run3, name("changes")); string(b) != "v3" || strings.Contains(r.Stderr, "using the copy") {
		t.Errorf("changes: %q\nstderr: %s", b, r.Stderr)
	}

	for _, tc := range []struct {
		rel, want string
		extra     []string
	}{
		{"same", "not a member of", []string{"-restore", "run"}},
		{"sub/old", "found it gone from the source; its last copy is in run " + parent + "run1/", nil},
		{"goes", "not a member of", nil}, // run 2 found it gone, not run 3
		{"never", "not a member of", nil},
	} {
		r, b := extractTo(t, e, run3, name(tc.rel), tc.extra...)
		if r.Code != exitFailure || b != nil || !strings.Contains(r.Stderr, tc.want) {
			t.Errorf("%s: exit %d, %q\nstderr: %s", tc.rel, r.Code, b, r.Stderr)
		}
	}

	// a list is many files, and says the same of one that is gone
	dest := t.TempDir()
	list := nulList(name("same"), name("sub/old"), name("late"))
	r = runCLI(t, e, list, restoreArgs(e, run3, dest, "-member", "-", "-restore", "source")...)
	lines := wantVerbs(t, r, exitFailure, map[string]int{"restored": 2, "FAIL": 1})
	if !strings.Contains(lines[name("sub/old")], "its last copy is in run") {
		t.Errorf("reported as %q", lines[name("sub/old")])
	}
}

// A run that left objects for later, or skipped some, gives what the archive
// holds with a warning, and that is not a failure.
func TestRestoreSourceStale(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	parent := e.Key("copies/")
	strip := s.url("")

	// the first run leaves b for later
	s.put("a", testData(1000, 1))
	s.put("b", testData(1000, 2))
	mustPack(t, s, parent+"run1/", "-max-bytes", "1000")
	r := restore(t, e, parent+"run1/", t.TempDir(), "-strip", strip)
	wantVerbs(t, r, exitOK, map[string]int{"restored": 1})
	if strings.Count(r.Stderr, "left 1 objects (1kB) for a later run, so it does not hold them") != 2 {
		t.Errorf("run 1's warning, before and after: %s", r.Stderr)
	}

	// the second takes b and leaves the change to a
	s.put("a", testData(1000, 3))
	mustPack(t, s, parent+"run2/", "-since", parent+"run1/", "-max-bytes", "1000")
	dest := t.TempDir()
	r = restore(t, e, parent+"run2/", dest, "-strip", strip, "-restore", "source")
	wantVerbs(t, r, exitOK, map[string]int{"restored": 2})
	wantContents(t, dest, map[string]string{"a": string(testData(1000, 1)), "b": string(testData(1000, 2))})
	if strings.Count(r.Stderr, "run2/ left 1 new or changed objects (1kB) for a later run") != 2 {
		t.Errorf("run 2's warning, before and after: %s", r.Stderr)
	}
	r, _ = extractTo(t, e, parent+"run2/", s.name(s.prefix+"a"))
	if r.Code != exitOK || !strings.Contains(r.Stderr, "may be an older version") {
		t.Errorf("one member: exit %d\nstderr: %s", r.Code, r.Stderr)
	}

	// the third skips a, which changes again as it is read, and a
	// directory marker, which is no loss
	s.put("dir/", nil)
	c := s.put("c", []byte("c1"))
	var once sync.Once
	s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && (r.Key == s.prefix+"a" || r.Key == c) {
			once.Do(func() {
				s.f.PutRaw(e.Bucket, s.prefix+"a", testData(1000, 4))
				s.f.PutRaw(e.Bucket, c, []byte("c2"))
			})
		}
		return nil
	})
	mustPack(t, s, parent+"run3/", "-since", parent+"run2/")
	s.f.SetFault(nil)
	skips := skipsByReason(getManifest(t, e, parent+"run3/"))
	n := 0
	for _, reason := range skips {
		if reason == packmanifest.SkipChanged {
			n++
		}
	}
	if n == 0 {
		t.Fatalf("run 3 skipped %v, want a change", skips)
	}
	r = restore(t, e, parent+"run3/", t.TempDir(), "-strip", strip, "-restore", "source")
	if r.Code != exitOK || !strings.Contains(r.Stderr, "run3/ skipped ") || strings.Contains(r.Stderr, "for a later run") {
		t.Errorf("run 3: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	r, _ = extractTo(t, e, parent+"run3/", s.name(s.prefix+"a"))
	if r.Code != exitOK || !strings.Contains(r.Stderr, "an older version: run "+parent+"run3/ skipped it (changed)") {
		t.Errorf("one skipped member: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
}

// Damage to the chain costs only the files it touches, except to the
// baseline itself, which is refused.
func TestRestoreSourceDamage(t *testing.T) {
	e := newTestS3(t)
	s, parent, states := sinceChain(t, e)
	run3, strip := parent+"run3/", s.url("")
	name := func(rel string) string { return s.name(s.prefix + rel) }
	source := func(extra ...string) (cliResult, string) {
		dest := t.TempDir()
		return restore(t, e, run3, dest, append(extra, "-strip", strip, "-restore", "source")...), dest
	}
	n := len(states[2])

	// run 1, which holds "same", has lost its manifest
	manifest1 := e.Get(t, parent+"run1/manifest.jsonl.gz")
	s.f.DeleteRaw(e.Bucket, parent+"run1/manifest.jsonl.gz")
	r, dest := source()
	lines := wantVerbs(t, r, exitFailure, map[string]int{"restored": n - 1, "FAIL": 1})
	if !strings.Contains(lines[name("same")], "run "+parent+"run1/, which cannot be read") ||
		!strings.Contains(r.Stderr, "which holds 1 of the files, cannot be read") {
		t.Errorf("%q\nstderr: %s", lines[name("same")], r.Stderr)
	}
	if _, ok := contents(t, dest)["late"]; !ok {
		t.Error("late was not restored")
	}
	if r, _ := source("-exclude", "same"); r.Code != exitOK {
		t.Errorf("a restore that needs nothing from it: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if r, _ := extractTo(t, e, run3, name("same")); r.Code != exitFailure || !strings.Contains(r.Stderr, "cannot be read") {
		t.Errorf("one member: exit %d\nstderr: %s", r.Code, r.Stderr)
	}

	// run 1 is now some other run
	s.f.PutRaw(e.Bucket, parent+"run1/manifest.jsonl.gz", e.Get(t, parent+"run2/manifest.jsonl.gz"))
	r, _ = source()
	lines = wantVerbs(t, r, exitFailure, map[string]int{"restored": n - 1, "FAIL": 1})
	if !strings.Contains(lines[name("same")], "that run's manifest does not") {
		t.Errorf("%q", lines[name("same")])
	}
	if r, b := extractTo(t, e, run3, name("same")); r.Code != exitFailure || b != nil ||
		!strings.Contains(r.Stderr, "that run's manifest does not") {
		t.Errorf("one member: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	s.f.PutRaw(e.Bucket, parent+"run1/manifest.jsonl.gz", manifest1)

	// the baseline is not the one the run wrote
	s.f.PutRaw(e.Bucket, run3+packmanifest.BaselineName, e.Get(t, parent+"run2/"+packmanifest.BaselineName))
	r, dest = source()
	if r.Code != exitFailure || r.Stdout != "" || len(contents(t, dest)) != 0 || !strings.Contains(r.Stderr, "SHA-256") {
		t.Errorf("wrong baseline: exit %d\nstdout: %s\nstderr: %s", r.Code, r.Stdout, r.Stderr)
	}
	if r, b := extractTo(t, e, run3, name("same")); r.Code != exitFailure || b != nil || !strings.Contains(r.Stderr, "SHA-256") {
		t.Errorf("wrong baseline, one member: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
}

func TestCheckCopy(t *testing.T) {
	etag, other := "e", "f"
	rec := packmanifest.BaselineRecord{Key: "k", ETag: etag, Size: 1, MTime: "t", Run: "r/"}
	good := packmanifest.MemberRecord{Key: "k", SourceETag: &etag, Size: 1, MTime: "t"}
	if err := checkCopy(&rec, &good); err != nil {
		t.Error(err)
	}
	for what, change := range map[string]func(*packmanifest.MemberRecord){
		"name":    func(m *packmanifest.MemberRecord) { m.NameB64 = "eA==" },
		"size":    func(m *packmanifest.MemberRecord) { m.Size++ },
		"mtime":   func(m *packmanifest.MemberRecord) { m.MTime = "u" },
		"etag":    func(m *packmanifest.MemberRecord) { m.SourceETag = &other },
		"no etag": func(m *packmanifest.MemberRecord) { m.SourceETag = nil },
	} {
		m := good
		change(&m)
		if checkCopy(&rec, &m) == nil {
			t.Errorf("another %s was accepted", what)
		}
	}
	if checkCopy(&rec, nil) == nil {
		t.Error("no member was accepted")
	}
}

func TestRestoreFlag(t *testing.T) {
	x := []string{"-bucket", "b", "-run-prefix", "p/", "-restore"}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{append(x[:5:5], "all", "-extract", "-o", "d"), "must be source or run"},
		{append(x[:5:5], "run", "-extract", "-verify-only"), "checking a whole run"},
		{append(x[:5:5], "run", "-pack"), "are for -extract"},
		{[]string{"-bucket", "b", "-restore", "run", "f"}, "requires -pack or -extract"},
	} {
		if r := runCLI(t, nil, nil, tc.args...); r.Code != exitUsage || !strings.Contains(r.Stderr, tc.want) {
			t.Errorf("%q: exit %d\nstderr: %s", tc.args, r.Code, r.Stderr)
		}
	}
}

// A directory marker, which every run skips, is no reason for a warning, and
// an object whose name is no valid key is found by its label too.
func TestRestoreSourceMarkerAndLabel(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("dir/", nil)
	odd := s.name(s.put("tab\there", []byte("odd")))
	run1, run2 := e.Key("run1/"), e.Key("run2/")
	mustPack(t, s, run1)
	mustPack(t, s, run2, "-since", run1)

	r := restore(t, e, run2, t.TempDir(), "-restore", "source")
	wantVerbs(t, r, exitOK, map[string]int{"restored": 1})
	if strings.Contains(r.Stderr, "skipped") {
		t.Errorf("warned about a marker: %s", r.Stderr)
	}
	label, err := memberLabel(odd)
	if err != nil || label == odd {
		t.Fatalf("label %q, %v", label, err)
	}
	for _, want := range []string{odd, label} {
		if r, b := extractTo(t, e, run2, want); r.Code != exitOK || string(b) != "odd" {
			t.Errorf("%q: exit %d, %q\nstderr: %s", want, r.Code, b, r.Stderr)
		}
	}
}
