//go:build !windows

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// restoreArgs are the arguments of a restore under dest.
func restoreArgs(e *testS3, prefix, dest string, extra ...string) []string {
	return append([]string{"-bucket", e.Bucket, "-extract", "-run-prefix", prefix, "-o", dest}, extra...)
}

func restore(t *testing.T, e *testS3, prefix, dest string, extra ...string) cliResult {
	t.Helper()
	return runCLI(t, e, nil, restoreArgs(e, prefix, dest, extra...)...)
}

// packPaths packs paths into a run at prefix.
func packPaths(t *testing.T, e *testS3, prefix string, paths ...string) {
	t.Helper()
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-skipped-ok")...); r.Code != exitOK {
		t.Fatalf("pack %s: exit %d\nstderr: %s", prefix, r.Code, r.Stderr)
	}
}

// treeState describes everything beneath root, by relative path: what it is,
// its mode, its mtime to the nanosecond, and its contents or target.
func treeState(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == root {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		what := fi.ModTime().UTC().Format(time.RFC3339Nano)
		switch {
		case fi.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			what += " -> " + target
		case fi.Mode().IsRegular():
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			what += fmt.Sprintf(" %v %x", fi.Mode(), sha256.Sum256(b))
		default:
			what += " " + fi.Mode().String()
		}
		rel, _ := filepath.Rel(root, p)
		out[rel] = what
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func sameState(t *testing.T, got, want map[string]string) {
	t.Helper()
	for k, w := range want {
		if got[k] != w {
			t.Errorf("%s: got %q, want %q", k, got[k], w)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("%s: not wanted: %q", k, got[k])
		}
	}
}

// verbs counts the lines of standard output by their first field, and
// returns them by key.
func verbs(t *testing.T, stdout string) (map[string]int, map[string]string) {
	t.Helper()
	n, lines := map[string]int{}, map[string]string{}
	for _, l := range strings.Split(strings.TrimSuffix(stdout, "\n"), "\n") {
		if l == "" {
			continue
		}
		f := strings.SplitN(l, "\t", 3)
		if len(f) < 2 {
			t.Fatalf("malformed line %q", l)
		}
		n[f[0]]++
		if _, dup := lines[f[1]]; dup {
			t.Errorf("%s reported twice", f[1])
		}
		lines[f[1]] = l
	}
	return n, lines
}

func wantVerbs(t *testing.T, r cliResult, code int, want map[string]int) map[string]string {
	t.Helper()
	n, lines := verbs(t, r.Stdout)
	if r.Code != code || !reflect.DeepEqual(n, want) {
		t.Fatalf("exit %d with %v, want %d with %v\nstdout: %s\nstderr: %s", r.Code, n, code, want, r.Stdout, r.Stderr)
	}
	return lines
}

// noTemps fails if a restore left a temporary file.
func noTemps(t *testing.T, dest string) {
	t.Helper()
	filepath.WalkDir(dest, func(p string, d fs.DirEntry, err error) error {
		if strings.HasPrefix(d.Name(), ".s3up-extract-") {
			t.Errorf("left behind: %s", p)
		}
		return nil
	})
}

func volumeGets(f *s3fake.Server) []s3fake.Call {
	var out []s3fake.Call
	for _, c := range f.Calls(s3fake.OpGetObject) {
		if strings.HasSuffix(c.Key, ".tar") {
			out = append(out, c)
		}
	}
	return out
}

// bigTree is entryTree with files enough for several volumes.
func bigTree(t *testing.T) (root string, paths []string) {
	t.Helper()
	root, paths = entryTree(t)
	big := filepath.Join(root, "big")
	when := time.Date(2025, 6, 7, 8, 9, 10, 123456789, time.UTC)
	for i, f := range sampleFiles() {
		p := writeFile(t, big, f.rel, f.data)
		if err := os.Chmod(p, 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, when, when.Add(time.Duration(i)*time.Hour)); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, p)
	}
	var dirs []string
	filepath.WalkDir(big, func(p string, d fs.DirEntry, err error) error {
		if d.IsDir() {
			dirs = append(dirs, p)
		}
		return nil
	})
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := os.Chtimes(dirs[i], when, when); err != nil {
			t.Fatal(err)
		}
	}
	return root, append(paths, dirs...)
}

// A whole run comes back as it was: contents, modes, times, links and empty
// directories, reading each volume once.  Restoring it again reads no
// volume and changes nothing.
func TestRestoreRun(t *testing.T) {
	for _, conc := range []string{"1", "3"} {
		t.Run("concurrent-objects="+conc, func(t *testing.T) {
			e := newTestS3(t)
			root, paths := bigTree(t)
			want := treeState(t, root)
			if os.Geteuid() != 0 {
				// as anyone but root, setgid is dropped
				want["d"] = strings.Replace(want["d"], "dg", "d", 1)
			}
			prefix := e.Key("run/")
			packPaths(t, e, prefix, paths...)
			m := getManifest(t, e, prefix)

			dest := t.TempDir()
			r := restore(t, e, prefix, dest, "-strip", root, "-concurrent-objects", conc)
			wantVerbs(t, r, exitOK, map[string]int{"restored": len(m.Members)})
			sameState(t, treeState(t, dest), want)

			gets := 0
			if e.Fake != nil {
				gets = len(volumeGets(e.Fake))
				if gets != len(m.Volumes) {
					t.Errorf("%d GETs of %d volumes", gets, len(m.Volumes))
				}
			}

			r = restore(t, e, prefix, dest, "-strip", root)
			wantVerbs(t, r, exitOK, map[string]int{"kept": len(m.Members)})
			sameState(t, treeState(t, dest), want)
			if e.Fake != nil {
				if n := len(volumeGets(e.Fake)); n != gets {
					t.Errorf("a restore with nothing to do read volumes %d times", n-gets)
				}
			}
		})
	}
}

// Without -strip the full path goes under the destination, whose own mode
// and time are left alone; the forms of -strip are equal.
func TestRestorePlacement(t *testing.T) {
	e := newTestS3(t)
	root, paths := entryTree(t)
	prefix := e.Key("run/")
	packPaths(t, e, prefix, append(paths, root)...)

	dest := t.TempDir()
	if r := restore(t, e, prefix, dest); r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if b, _ := os.ReadFile(filepath.Join(dest, root, "d/f")); string(b) != "data" {
		t.Errorf("full path holds %q", b)
	}

	for _, strip := range []string{root, root + "/", strings.TrimPrefix(root, "/")} {
		dest := t.TempDir()
		when := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		if err := os.Chmod(dest, 0o711); err != nil {
			t.Fatal(err)
		}
		r := restore(t, e, prefix, dest, "-strip", strip)
		if r.Code != exitOK {
			t.Fatalf("-strip %s: exit %d\nstderr: %s", strip, r.Code, r.Stderr)
		}
		if b, _ := os.ReadFile(filepath.Join(dest, "d/f")); string(b) != "data" {
			t.Errorf("-strip %s: d/f holds %q", strip, b)
		}
		fi, _ := os.Stat(dest)
		if fi.Mode().Perm() != 0o711 {
			t.Errorf("the destination's mode became %v", fi.Mode())
		}
		// nothing to add now, so its time must stay too
		os.Chtimes(dest, when, when)
		if r := restore(t, e, prefix, dest, "-strip", strip); r.Code != exitOK {
			t.Fatalf("again: exit %d\nstderr: %s", r.Code, r.Stderr)
		}
		if fi, _ := os.Stat(dest); !fi.ModTime().Equal(when) {
			t.Errorf("the destination's mtime became %v", fi.ModTime())
		}
	}

	// a strip that some files are not under, or that is a file
	for _, strip := range []string{root + "/d", root + "/d/f", root[:len(root)-1], "elsewhere"} {
		dest := t.TempDir()
		r := restore(t, e, prefix, dest, "-strip", strip)
		if r.Code != exitFailure || !strings.Contains(r.Stderr, "not under -strip") {
			t.Errorf("-strip %s: exit %d\nstderr: %s", strip, r.Code, r.Stderr)
		}
		if got := treeState(t, dest); len(got) != 0 {
			t.Errorf("-strip %s wrote %v", strip, got)
		}
	}

	// with an include, only what is under it is considered
	dest = t.TempDir()
	r := restore(t, e, prefix, dest, "-strip", root+"/d", "-include", "/**")
	wantVerbs(t, r, exitOK, map[string]int{"restored": 5})
	if _, err := os.Lstat(filepath.Join(dest, "f")); err != nil {
		t.Error(err)
	}

	for _, dest := range []string{filepath.Join(t.TempDir(), "none"), paths[4]} {
		if r := restore(t, e, prefix, dest); r.Code != exitFailure || !strings.Contains(r.Stderr, "existing directory") {
			t.Errorf("-o %s: exit %d\nstderr: %s", dest, r.Code, r.Stderr)
		}
	}
}

func TestRestoreSelection(t *testing.T) {
	e := newTestS3(t)
	dir, paths := packTree(t, []packFile{
		{"a/one.jpg", []byte("1")}, {"a/two.txt", []byte("22")}, {"b/three.jpg", []byte("333")}, {"empty", nil},
	})
	a := filepath.Join(dir, "a")
	if err := os.Chmod(a, 0o700); err != nil {
		t.Fatal(err)
	}
	odd := writeFile(t, dir, "tab\there", []byte("odd"))
	gone := filepath.Join(dir, "gone")
	prefix := e.Key("run/")
	packPaths(t, e, prefix, append(paths, a, odd, gone)...)

	files := func(dest string) string {
		var out []string
		filepath.WalkDir(dest, func(p string, d fs.DirEntry, err error) error {
			if !d.IsDir() {
				rel, _ := filepath.Rel(dest, p)
				out = append(out, rel)
			}
			return nil
		})
		return strings.Join(out, " ")
	}

	t.Run("patterns", func(t *testing.T) {
		for _, tc := range []struct {
			args []string
			want string
		}{
			{[]string{"-include", "*.jpg"}, "a/one.jpg b/three.jpg"},
			{[]string{"-include", "/a/**"}, "a/one.jpg a/two.txt"},
			{[]string{"-exclude", "/b/**", "-exclude", "tab*"}, "a/one.jpg a/two.txt empty"},
			{[]string{"-exclude", "one.jpg", "-include", "*.jpg"}, "b/three.jpg"},
		} {
			dest := t.TempDir()
			r := restore(t, e, prefix, dest, append(tc.args, "-strip", dir)...)
			if r.Code != exitOK || files(dest) != tc.want {
				t.Errorf("%q: exit %d, restored %q, want %q\nstderr: %s", tc.args, r.Code, files(dest), tc.want, r.Stderr)
			}
		}
	})

	// a directory made to hold a selected file is as private as it was
	t.Run("parent attributes", func(t *testing.T) {
		dest := t.TempDir()
		restore(t, e, prefix, dest, "-strip", dir, "-include", "*.jpg")
		if fi, err := os.Stat(filepath.Join(dest, "a")); err != nil || fi.Mode().Perm() != 0o700 {
			t.Errorf("a: %v %v, want mode 0700", fi, err)
		}
		// one that was there already is not touched
		dest = t.TempDir()
		os.Mkdir(filepath.Join(dest, "a"), 0o755)
		os.Chmod(filepath.Join(dest, "a"), 0o755)
		restore(t, e, prefix, dest, "-strip", dir, "-include", "*.jpg")
		if fi, err := os.Stat(filepath.Join(dest, "a")); err != nil || fi.Mode().Perm() != 0o755 {
			t.Errorf("existing a: %v %v, want mode 0755", fi, err)
		}
	})

	t.Run("list", func(t *testing.T) {
		dest := t.TempDir()
		list := nulList(paths[0], strings.TrimPrefix(paths[2], "/"), odd, paths[0], a, gone, "/never/was")
		r := runCLI(t, e, list, restoreArgs(e, prefix, dest, "-strip", dir, "-member", "-")...)
		lines := wantVerbs(t, r, exitFailure, map[string]int{"restored": 4, "FAIL": 2})
		if got, want := files(dest), "a/one.jpg b/three.jpg tab\there"; got != want {
			t.Errorf("restored %q, want %q", got, want)
		}
		if l := lines[gone]; !strings.Contains(l, "skipped when it was packed (missing") {
			t.Errorf("skipped file reported as %q", l)
		}
		if l := lines["/never/was"]; !strings.HasSuffix(l, "\tnot in the archive") {
			t.Errorf("unknown file reported as %q", l)
		}
	})

	t.Run("nothing selected", func(t *testing.T) {
		for _, tc := range []struct {
			stdin []byte
			args  []string
			want  string
		}{
			{nil, []string{"-include", "*.png"}, "nothing in the archive matches"},
			{nil, []string{"-member", "-"}, "is empty"},
			{[]byte{0, 0}, []string{"-member", "-"}, "is empty"},
		} {
			dest := t.TempDir()
			r := runCLI(t, e, tc.stdin, restoreArgs(e, prefix, dest, tc.args...)...)
			if r.Code != exitFailure || !strings.Contains(r.Stderr, tc.want) || files(dest) != "" {
				t.Errorf("%q: exit %d\nstderr: %s", tc.args, r.Code, r.Stderr)
			}
		}
		// newlines alone are refused; one name that holds some is a name
		r := runCLI(t, e, []byte("/x\n/y\n"), restoreArgs(e, prefix, t.TempDir(), "-member", "-")...)
		if r.Code != exitFailure || r.Stdout != "" || !strings.Contains(r.Stderr, "no NUL characters") {
			t.Errorf("newline list: exit %d\nstdout: %s\nstderr: %s", r.Code, r.Stdout, r.Stderr)
		}
		r = runCLI(t, e, []byte("/x\n/y\n\x00"), restoreArgs(e, prefix, t.TempDir(), "-member", "-")...)
		if r.Code != exitFailure || !strings.Contains(r.Stdout, "separated by NUL") {
			t.Errorf("name with newlines: exit %d\nstdout: %s", r.Code, r.Stdout)
		}
	})

	t.Run("dry run", func(t *testing.T) {
		dest := t.TempDir()
		writeFile(t, dest, "a/two.txt", []byte("other"))
		before := treeState(t, dest)
		r := restore(t, e, prefix, dest, "-strip", dir, "-n")
		// a is there, two.txt conflicts, and four files are to come
		wantVerbs(t, r, exitFailure, map[string]int{"restore": 4, "kept": 1, "FAIL": 1})
		sameState(t, treeState(t, dest), before)
		if !strings.Contains(r.Stderr, "would restore 4 files (7B) from 1 volumes") {
			t.Errorf("stderr: %s", r.Stderr)
		}
		if r := restore(t, e, prefix, t.TempDir(), "-strip", dir, "-n"); r.Code != exitOK {
			t.Errorf("clean dry run: exit %d\nstderr: %s", r.Code, r.Stderr)
		}
	})
}

// A parent prefix restores every run beneath it, with their patches, names
// a run that did not finish, and restores the rest.
func TestRestoreParent(t *testing.T) {
	e := newTestS3(t)
	base, late, _ := patchedRun(t, e) // run/shard-001/, holding ok and late
	if r := packPatch(t, e, base, "1", late); r.Code != exitOK {
		t.Fatalf("patch: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	dir2, paths2 := packTree(t, []packFile{{"two", []byte("second shard")}})
	packPaths(t, e, e.Key("run/shard-002/"), paths2...)
	dir1 := filepath.Dir(late)

	dest := t.TempDir()
	r := restore(t, e, e.Key("run/"), dest)
	wantVerbs(t, r, exitOK, map[string]int{"restored": 3})
	for p, want := range map[string]string{late: "arrived later", dir1 + "/ok": "fine", dir2 + "/two": "second shard"} {
		if b, _ := os.ReadFile(filepath.Join(dest, p)); string(b) != want {
			t.Errorf("%s holds %q, want %q", p, b, want)
		}
	}

	// the same file in two runs is one file if it is the same
	packPaths(t, e, e.Key("run/shard-003/"), paths2...)
	wantVerbs(t, restore(t, e, e.Key("run/"), t.TempDir()), exitOK, map[string]int{"restored": 3})

	// and refused if it is not, unless it is not wanted
	writeFile(t, dir2, "two", []byte("changed"))
	packPaths(t, e, e.Key("run/shard-004/"), paths2...)
	dest = t.TempDir()
	r = restore(t, e, e.Key("run/"), dest)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "more than one run") ||
		!strings.Contains(r.Stderr, "shard-004/") || len(treeState(t, dest)) != 0 {
		t.Errorf("clash: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	wantVerbs(t, restore(t, e, e.Key("run/"), dest, "-exclude", "two"), exitOK, map[string]int{"restored": 2})

	if f := e.Fake; f != nil {
		// an unfinished run, an unfinished patch, and a patch whose
		// run has gone
		f.PutRaw(e.Bucket, e.Key("run/shard-005/vol_000001.tar"), []byte("x"))
		f.PutRaw(e.Bucket, e.Key("run/shard-001.patch-2/vol_000001.tar"), []byte("x"))
		r = restore(t, e, e.Key("run/"), t.TempDir(), "-exclude", "two")
		wantVerbs(t, r, exitFailure, map[string]int{"restored": 2})
		if !strings.Contains(r.Stderr, "shard-005/ has no manifest") || !strings.Contains(r.Stderr, "1 runs or patches") {
			t.Errorf("stderr: %s", r.Stderr)
		}
		f.DeleteRaw(e.Bucket, e.Key("run/shard-005/vol_000001.tar"))

		f.PutRaw(e.Bucket, e.Key("run/shard-006/manifest.jsonl.gz"), []byte("junk"))
		r = restore(t, e, e.Key("run/"), t.TempDir(), "-exclude", "two")
		wantVerbs(t, r, exitFailure, map[string]int{"restored": 2})
		if !strings.Contains(r.Stderr, "shard-006/ cannot be read") {
			t.Errorf("stderr: %s", r.Stderr)
		}
		f.DeleteRaw(e.Bucket, e.Key("run/shard-006/manifest.jsonl.gz"))

		f.DeleteRaw(e.Bucket, base+"manifest.jsonl.gz")
		r = restore(t, e, e.Key("run/"), t.TempDir(), "-include", "two", "-include", "late")
		if r.Code != exitFailure || !strings.Contains(r.Stderr, "is a patch of") {
			t.Errorf("orphan patch: exit %d\nstderr: %s", r.Code, r.Stderr)
		}
	}

	r = restore(t, e, e.Key("nothing/"), t.TempDir())
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "no run at or beneath") {
		t.Errorf("no runs: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
}

// A finished patch that cannot be used leaves the restore incomplete.
func TestRestoreUnusedPatch(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	base, late, _ := patchedRun(t, e)
	packPatch(t, e, base, "1", late)
	f.PutRaw(e.Bucket, strings.TrimSuffix(base, "/")+".patch-1/manifest.jsonl.gz", []byte("junk"))
	wantVerbs(t, restore(t, e, base, t.TempDir()), exitFailure, map[string]int{"restored": 1})

	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpListObjectsV2 {
			return &s3fake.FaultAction{Status: 403, Code: "AccessDenied"}
		}
		return nil
	})
	r := restore(t, e, base, t.TempDir())
	wantVerbs(t, r, exitFailure, map[string]int{"restored": 1})
	if !strings.Contains(r.Stderr, "unable to list the patches") {
		t.Errorf("stderr: %s", r.Stderr)
	}
}

func TestPatchBase(t *testing.T) {
	for prefix, want := range map[string]string{
		"a/b.patch-1/": "a/b/", "a/b.patch-12/": "a/b/", "a.patch-1.patch-2/": "a.patch-1/",
		"a/b/": "", "a/b.patch-0/": "", "a/b.patch-x/": "", ".patch-1/": "", "a.patch-1/b/": "",
	} {
		got, ok := packrun.PatchBase(prefix)
		if ok != (want != "") || (ok && got != want) {
			t.Errorf("PatchBase(%q) = %q, %v, want %q", prefix, got, ok, want)
		}
	}
}

// What is already at a path decides what happens to it.
func TestRestoreExisting(t *testing.T) {
	e := newTestS3(t)
	root, paths := entryTree(t)
	prefix := e.Key("run/")
	packPaths(t, e, prefix, paths...)
	d := func(dest string) string { return filepath.Join(dest, "d") }
	mtime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) // of d/f

	fresh := func(t *testing.T) string {
		dest := t.TempDir()
		if err := os.Mkdir(d(dest), 0o755); err != nil {
			t.Fatal(err)
		}
		return dest
	}
	put := func(t *testing.T, p, data string, when time.Time) {
		t.Helper()
		os.Remove(p)
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(p, when, when)
	}
	read := func(p string) string { b, _ := os.ReadFile(p); return string(b) }

	t.Run("same size and second is kept unread", func(t *testing.T) {
		dest := fresh(t)
		put(t, d(dest)+"/f", "DATA", mtime.Add(999*time.Millisecond))
		wantVerbs(t, restore(t, e, prefix, dest, "-strip", root), exitOK, map[string]int{"kept": 2, "restored": 4})
		if got := read(d(dest) + "/f"); got != "DATA" {
			t.Errorf("f became %q", got)
		}
	})

	for name, data := range map[string]string{"size": "longer", "time": "DATA"} {
		t.Run("other "+name, func(t *testing.T) {
			dest := fresh(t)
			when := mtime
			if name == "time" {
				when = mtime.Add(time.Second)
			}
			put(t, d(dest)+"/f", data, when)
			r := restore(t, e, prefix, dest, "-strip", root)
			lines := wantVerbs(t, r, exitFailure, map[string]int{"kept": 1, "restored": 4, "FAIL": 1})
			if got := read(d(dest) + "/f"); got != data {
				t.Errorf("f became %q", got)
			}
			for _, l := range lines {
				if strings.HasPrefix(l, "FAIL") && !strings.Contains(l, "exists and differs") {
					t.Errorf("reported as %q", l)
				}
			}
			wantVerbs(t, restore(t, e, prefix, dest, "-strip", root, "-overwrite"), exitOK,
				map[string]int{"kept": 5, "restored": 1})
			if got := read(d(dest) + "/f"); got != "data" {
				t.Errorf("-overwrite left %q", got)
			}
			noTemps(t, dest)
		})
	}

	t.Run("links", func(t *testing.T) {
		dest := fresh(t)
		os.Symlink("elsewhere", d(dest)+"/l")                 // another target
		os.Symlink("empty", d(dest)+"/dirlink")               // the same
		put(t, d(dest)+"/dangling", "a file", mtime)          // a file
		put(t, filepath.Join(dest, "outside"), "keep", mtime) // a link's target
		os.Symlink("../outside", d(dest)+"/f")                // a link where a file goes
		r := restore(t, e, prefix, dest, "-strip", root)
		wantVerbs(t, r, exitFailure, map[string]int{"kept": 2, "restored": 1, "FAIL": 3})

		wantVerbs(t, restore(t, e, prefix, dest, "-strip", root, "-overwrite"), exitOK,
			map[string]int{"kept": 3, "restored": 3})
		if got := read(filepath.Join(dest, "outside")); got != "keep" {
			t.Errorf("wrote through a link: %q", got)
		}
		if fi, _ := os.Lstat(d(dest) + "/f"); !fi.Mode().IsRegular() {
			t.Errorf("f is %v", fi.Mode())
		}
		for name, want := range map[string]string{"l": "f", "dangling": "../nowhere"} {
			if got, _ := os.Readlink(d(dest) + "/" + name); got != want {
				t.Errorf("%s -> %q, want %q", name, got, want)
			}
		}
		noTemps(t, dest)
	})

	t.Run("a file and a directory never trade places", func(t *testing.T) {
		dest := fresh(t)
		os.MkdirAll(d(dest)+"/f", 0o755)
		os.MkdirAll(d(dest)+"/l", 0o755)
		put(t, d(dest)+"/empty", "a file", mtime)
		syscall.Mkfifo(d(dest)+"/dangling", 0o644)
		r := restore(t, e, prefix, dest, "-strip", root, "-overwrite")
		wantVerbs(t, r, exitFailure, map[string]int{"kept": 1, "restored": 1, "FAIL": 4})
		if got := read(d(dest) + "/empty"); got != "a file" {
			t.Errorf("empty became %q", got)
		}
	})

	t.Run("a linked directory is not followed", func(t *testing.T) {
		dest, other := t.TempDir(), t.TempDir()
		os.Symlink(other, d(dest))
		r := restore(t, e, prefix, dest, "-strip", root, "-overwrite")
		wantVerbs(t, r, exitFailure, map[string]int{"FAIL": 6})
		if got := treeState(t, other); len(got) != 0 {
			t.Errorf("wrote through the link: %v", got)
		}
	})

	t.Run("a bad copy does not replace a file", func(t *testing.T) {
		f := e.requireFake(t)
		m := getManifest(t, e, prefix)
		vol := e.Get(t, m.Volumes[0].Key)
		for _, mr := range m.Members {
			if mr.Kind == "" {
				vol[mr.Offset] ^= 1
			}
		}
		f.PutRaw(e.Bucket, m.Volumes[0].Key, vol)
		dest := fresh(t)
		put(t, d(dest)+"/f", "precious", mtime)
		r := restore(t, e, prefix, dest, "-strip", root, "-overwrite")
		wantVerbs(t, r, exitFailure, map[string]int{"kept": 1, "restored": 4, "FAIL": 1})
		if got := read(d(dest) + "/f"); got != "precious" {
			t.Errorf("f became %q", got)
		}
		noTemps(t, dest)
	})
}

// A directory restored without write permission can still be filled by a
// second restore, and ends with its recorded mode.
func TestRestoreIntoReadOnlyDirectory(t *testing.T) {
	e := newTestS3(t)
	dir, paths := packTree(t, []packFile{{"ro/a", []byte("a")}, {"ro/b", []byte("b")}})
	ro := filepath.Join(dir, "ro")
	os.Chmod(ro, 0o555)
	t.Cleanup(func() { os.Chmod(ro, 0o755) })
	prefix := e.Key("run/")
	packPaths(t, e, prefix, append(paths, ro)...)

	dest := t.TempDir()
	at := filepath.Join(dest, "ro")
	t.Cleanup(func() { os.Chmod(at, 0o755) })
	wantVerbs(t, restore(t, e, prefix, dest, "-strip", dir, "-exclude", "b"), exitOK, map[string]int{"restored": 2})
	wantVerbs(t, restore(t, e, prefix, dest, "-strip", dir), exitOK, map[string]int{"restored": 1, "kept": 2})
	if fi, _ := os.Stat(at); fi.Mode().Perm() != 0o555 {
		t.Errorf("ro ended as %v", fi.Mode())
	}
}

// Object keys can hold what a path cannot.  Nothing lands outside the
// destination, and every object is restored somewhere.
func TestRestoreS3Names(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	keys := []string{"plain", "../../escape", "a//b", "x", "x/y", "./dot"}
	for _, k := range keys {
		s.put(k, []byte("body of "+k))
	}
	prefix := e.Key("run/")
	if r := packS3(t, s, prefix, nil, "-source", s.url("")); r.Code != exitOK {
		t.Fatalf("pack: exit %d\nstderr: %s", r.Code, r.Stderr)
	}

	outer := t.TempDir()
	dest := filepath.Join(outer, "1/2/3")
	os.MkdirAll(dest, 0o755)
	r := restore(t, e, prefix, dest, "-strip", s.url(""))
	lines := wantVerbs(t, r, exitOK, map[string]int{"restored": len(keys)})
	for rel, k := range map[string]string{
		"plain": "plain", "~s3up-dotdot/~s3up-dotdot/escape": "../../escape", "a/~s3up-empty/b": "a//b",
		"x": "x", "x~s3up1/y": "x/y", "~s3up-dot/dot": "./dot",
	} {
		if b, _ := os.ReadFile(filepath.Join(dest, rel)); string(b) != "body of "+k {
			t.Errorf("%s holds %q, want the body of %s", rel, b, k)
		}
		var third bool
		for key, l := range lines {
			if strings.HasSuffix(key, "/"+k) && strings.HasSuffix(l, "\t"+rel) {
				third = true
			}
		}
		if third != (rel != k) {
			t.Errorf("%s: path given in the output: %v", k, third)
		}
	}
	if des, _ := os.ReadDir(outer); len(des) != 1 {
		t.Errorf("something was written outside the destination: %v", des)
	}
	wantVerbs(t, restore(t, e, prefix, dest, "-strip", s.url("")), exitOK, map[string]int{"kept": len(keys)})

	// by URL
	dest = t.TempDir()
	r = runCLI(t, e, nulList(s.url("x/y")), restoreArgs(e, prefix, dest, "-member", "-", "-strip", s.url("x/"))...)
	wantVerbs(t, r, exitOK, map[string]int{"restored": 1})
	if b, _ := os.ReadFile(filepath.Join(dest, "y")); string(b) != "body of x/y" {
		t.Errorf("y holds %q", b)
	}
}

// Damage is confined to the members it touches.
func TestRestoreFailuresAreConfined(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix, m := verifyRunFixture(t, e)
	good := len(m.Members)

	var victim packmanifest.MemberRecord
	for _, mr := range m.Members {
		if mr.Volume == m.Volumes[0].Key && mr.Size > 0 {
			victim = mr
			break
		}
	}
	orig := e.Get(t, victim.Volume)
	bad := append([]byte(nil), orig...)
	bad[victim.Offset] ^= 1
	f.PutRaw(e.Bucket, victim.Volume, bad)
	dest := t.TempDir()
	r := restore(t, e, prefix, dest)
	lines := wantVerbs(t, r, exitFailure, map[string]int{"restored": good - 1, "FAIL": 1})
	if !strings.Contains(lines[victim.Key], "does not match the manifest") {
		t.Errorf("reported as %q", lines[victim.Key])
	}
	if _, err := os.Lstat(filepath.Join(dest, victim.Key)); err == nil {
		t.Error("the damaged member was restored")
	}
	if !strings.Contains(r.Stderr, "not restored: "+victim.Key) {
		t.Errorf("the closing log does not name it: %s", r.Stderr)
	}
	noTemps(t, dest)

	// put right, a second restore reads only that member
	f.PutRaw(e.Bucket, victim.Volume, orig)
	before := len(volumeGets(f))
	wantVerbs(t, restore(t, e, prefix, dest), exitOK, map[string]int{"restored": 1, "kept": good - 1})
	gets := volumeGets(f)[before:]
	want := fmt.Sprintf("bytes=%d-%d", victim.Offset, victim.Offset+victim.Size-1)
	if len(gets) != 1 || gets[0].Range != want {
		t.Errorf("second restore's GETs: %+v, want one of %s", gets, want)
	}

	// a volume that is gone fails its members alone
	f.DeleteRaw(e.Bucket, victim.Volume)
	n := 0
	for _, mr := range m.Members {
		if mr.Volume == victim.Volume && mr.Size > 0 {
			n++
		}
	}
	dest = t.TempDir()
	wantVerbs(t, restore(t, e, prefix, dest), exitFailure, map[string]int{"restored": good - n, "FAIL": n})
	noTemps(t, dest)
}

// A read that breaks is carried on from the byte it reached, within the
// range it asked for, and from the same object.
func TestRestoreResumesABrokenRead(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix, m := verifyRunFixture(t, e)
	vol := m.Volumes[0].Key
	const cut = 100000
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && r.Key == vol && r.Attempt == 1 {
			return &s3fake.FaultAction{TruncateBody: cut}
		}
		return nil
	})
	wantVerbs(t, restore(t, e, prefix, t.TempDir()), exitOK, map[string]int{"restored": len(m.Members)})
	var got []string
	for _, c := range volumeGets(f) {
		if c.Key == vol {
			got = append(got, c.Range)
		}
	}
	var start, end int64
	fmt.Sscanf(got[0], "bytes=%d-%d", &start, &end)
	if want := fmt.Sprintf("bytes=%d-%d", start+cut, end); len(got) != 2 || got[1] != want {
		t.Errorf("ranges %q, want the second to be %s", got, want)
	}

	// always broken: its members fail, after -max-attempts reads
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && r.Key == vol {
			return &s3fake.FaultAction{TruncateBody: 1}
		}
		return nil
	})
	before := len(volumeGets(f))
	dest := t.TempDir()
	r := restore(t, e, prefix, dest, "-max-attempts", "2")
	if r.Code != exitFailure || !strings.Contains(r.Stdout, "FAIL\t") {
		t.Errorf("exit %d\nstdout: %s", r.Code, r.Stdout)
	}
	n := 0
	for _, c := range volumeGets(f)[before:] {
		if c.Key == vol {
			n++
		}
	}
	if n != 2 {
		t.Errorf("%d GETs, want 2", n)
	}
	noTemps(t, dest)
}

// Members far apart in a volume are read by themselves; near ones together.
func TestRestoreReadsOnlyWhatItNeeds(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	const MiB = 1 << 20
	dir, paths := packTree(t, []packFile{
		{"1", []byte("one")}, {"2-small", make([]byte, MiB)}, {"3", []byte("three")},
		{"4-large", make([]byte, 9*MiB)}, {"5", []byte("five")},
	})
	prefix := e.Key("run/")
	packPaths(t, e, prefix, paths...)
	if m := getManifest(t, e, prefix); len(m.Volumes) != 1 {
		t.Fatalf("%d volumes, want 1", len(m.Volumes))
	}
	dest := t.TempDir()
	wantVerbs(t, restore(t, e, prefix, dest, "-strip", dir, "-include", "?"), exitOK, map[string]int{"restored": 3})
	if gets := volumeGets(f); len(gets) != 2 {
		t.Errorf("%d GETs, want 2: %+v", len(gets), gets)
	}
	for name, want := range map[string]string{"1": "one", "3": "three", "5": "five"} {
		if b, _ := os.ReadFile(filepath.Join(dest, name)); string(b) != want {
			t.Errorf("%s holds %q", name, b)
		}
	}
}

// An interrupted restore leaves whole files, no temporary ones, its
// directories as recorded, and an exit status of 1; running it again
// finishes it.
func TestRestoreInterrupted(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	root, paths := bigTree(t)
	prefix := e.Key("run/")
	packPaths(t, e, prefix, paths...)
	m := getManifest(t, e, prefix)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && r.Key == m.Volumes[1].Key {
			cancel()
			return &s3fake.FaultAction{Delay: 100 * time.Millisecond}
		}
		return nil
	})
	dest := t.TempDir()
	r := runCLIContext(t, ctx, e, nil, restoreArgs(e, prefix, dest, "-strip", root)...)
	n, _ := verbs(t, r.Stdout)
	if r.Code != exitFailure || n["restored"] == 0 || n["FAIL"] != 0 || !strings.Contains(r.Stderr, "members not tried") {
		t.Fatalf("exit %d with %v\nstderr: %s", r.Code, n, r.Stderr)
	}
	noTemps(t, dest)
	if fi, err := os.Stat(filepath.Join(dest, "d")); err != nil || fi.Mode().Perm() != 0o750&^fs.FileMode(currentUmask()) {
		t.Errorf("d: %v %v", fi, err)
	}

	f.SetFault(nil)
	if r := restore(t, e, prefix, dest, "-strip", root); r.Code != exitOK {
		t.Fatalf("again: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	want := treeState(t, root)
	if os.Geteuid() != 0 {
		want["d"] = strings.Replace(want["d"], "dg", "d", 1)
	}
	sameState(t, treeState(t, dest), want)
}

// A full file system stops the restore; another write error does not.
func TestRestoreStopsWhenFull(t *testing.T) {
	for err, stops := range map[error]bool{syscall.ENOSPC: true, syscall.EDQUOT: true, syscall.EIO: false} {
		ctx, stop := context.WithCancelCause(context.Background())
		r := &restorer{ctx: ctx, stop: stop, stdout: io.Discard}
		r.failWrite(&restoreItem{m: &packmanifest.MemberRecord{Key: "k"}}, &fs.PathError{Op: "write", Path: "p", Err: err})
		if (ctx.Err() != nil) != stops || r.failed != 1 {
			t.Errorf("%v: stopped %v, failed %d", err, ctx.Err() != nil, r.failed)
		}
		if stops && !errors.Is(context.Cause(ctx), err) {
			t.Errorf("cause %v, want %v", context.Cause(ctx), err)
		}
		stop(nil)
	}
}

// A file that cannot be written is its own failure, not its neighbours'.
func TestRestoreUnwritableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes anywhere")
	}
	e := newTestS3(t)
	dir, paths := packTree(t, []packFile{{"a/1", []byte("1")}, {"no/2", []byte("22")}, {"z/3", []byte("333")}})
	prefix := e.Key("run/")
	packPaths(t, e, prefix, paths...)
	dest := t.TempDir()
	no := filepath.Join(dest, "no")
	os.Mkdir(no, 0o555)
	wantVerbs(t, restore(t, e, prefix, dest, "-strip", dir), exitFailure, map[string]int{"restored": 2, "FAIL": 1})
}

// What appears at a path after the plan was made is never replaced.
func TestRestoreItemUnchanged(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	it := &restoreItem{path: p}
	if err := it.unchanged(); err != nil {
		t.Errorf("nothing there: %v", err)
	}
	os.WriteFile(p, []byte("x"), 0o644)
	if err := it.unchanged(); err == nil {
		t.Error("a new file was accepted")
	}
	it.was, _ = os.Lstat(p)
	if err := it.unchanged(); err != nil {
		t.Errorf("the planned file: %v", err)
	}
	os.WriteFile(p, []byte("xy"), 0o644)
	if err := it.unchanged(); err == nil {
		t.Error("a changed file was accepted")
	}
}

// A manifest record that cannot be right fails alone.
func TestRestoreCheckMember(t *testing.T) {
	sum := packmanifest.EmptySHA256
	for i, tc := range []struct {
		m  packmanifest.MemberRecord
		ok bool
	}{
		{packmanifest.MemberRecord{SHA256: sum}, true},
		{packmanifest.MemberRecord{SHA256: "abc"}, false},
		{packmanifest.MemberRecord{SHA256: sum, Size: -1}, false},
		{packmanifest.MemberRecord{SHA256: sum, Offset: -1}, false},
		{packmanifest.MemberRecord{SHA256: sum, Size: 1<<63 - 1, Offset: 1}, false},
		{packmanifest.MemberRecord{SHA256: sum, Kind: "dir"}, true},
		{packmanifest.MemberRecord{SHA256: sum, Kind: "dir", Size: 1}, false},
		{packmanifest.MemberRecord{SHA256: sum, Kind: "socket"}, false},
	} {
		if err := checkMember(&tc.m); (err == nil) != tc.ok {
			t.Errorf("case %d: %v", i, err)
		}
	}
}

func TestRestoreUsageErrors(t *testing.T) {
	x := []string{"-bucket", "b", "-extract", "-run-prefix", "p/"}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{append(x[:5:5], "-member", "m", "-o", "f", "-strip", "a"), "are for restoring many files"},
		{append(x[:5:5], "-member", "m", "-o", "f", "-overwrite"), "are for restoring many files"},
		{append(x[:5:5], "-verify-only", "-n"), "are for restoring many files"},
		{append(x[:5:5], "-verify-only", "-member", "-"), "cannot be combined with -verify-only"},
		{append(x[:5:5], "-verify-only", "-include", "a"), "to restore many files"},
		{append(x[:5:5], "-member", "m", "-o", "f", "-include", "a"), "to restore many files"},
		{append(x[:5:5], "-member", "-", "-o", "d", "-include", "a"), "cannot be combined with -member -"},
		{append(x[:5:5], "-member", "-", "-o", "-"), "-o - writes one member"},
		{append(x[:5:5], "-o", "d", "-volume-file", "v"), "requires -member"},
		{append(x[:5:5], "-member", "-", "-o", "d", "-volume-file", "v"), "requires -member"},
		{append(x[:5:5], "-o", "d", "-strip", "/"), "-strip"},
		{append(x[:5:5], "-o", "d", "-strip", "s3://"), "-strip"},
		{append(x[:5:5], "-o", "d", "-min-size", "1"), "for reading from S3 only"},
		{[]string{"-bucket", "b", "-pack", "-run-prefix", "p/", "-n"}, "are for -extract"},
		{[]string{"-bucket", "b", "-overwrite", "f"}, "requires -pack or -extract"},
	} {
		r := runCLI(t, nil, nil, tc.args...)
		if r.Code != exitUsage || !strings.Contains(r.Stderr, tc.want) {
			t.Errorf("%q: exit %d, want %d and %q\nstderr: %s", tc.args, r.Code, exitUsage, tc.want, r.Stderr)
		}
	}
}

// A listed file that -strip leaves no name for is refused.
func TestRestoreStripWholeName(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"f", []byte("x")}})
	prefix := e.Key("run/")
	packPaths(t, e, prefix, paths...)
	r := restore(t, e, prefix, t.TempDir(), "-strip", paths[0])
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "not under -strip") {
		t.Errorf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
}

// A dry run says what a linked directory will stop.
func TestRestoreDryRunLinkedDirectory(t *testing.T) {
	e := newTestS3(t)
	dir, paths := packTree(t, []packFile{{"d/f", []byte("x")}})
	prefix := e.Key("run/")
	packPaths(t, e, prefix, paths...)
	dest := t.TempDir()
	os.Symlink(t.TempDir(), filepath.Join(dest, "d"))
	r := restore(t, e, prefix, dest, "-strip", dir, "-n")
	wantVerbs(t, r, exitFailure, map[string]int{"FAIL": 1})
	if !strings.Contains(r.Stdout, "is a symbolic link") {
		t.Errorf("stdout: %s", r.Stdout)
	}
}

// While it is being filled a recorded directory is private, and a file that
// appears in a member's place in the meantime is not replaced, even with
// -overwrite.
func TestRestoreWhileReading(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	dir, paths := packTree(t, []packFile{{"d/f", []byte("archived")}, {"d/g", []byte("other")}})
	prefix := e.Key("run/")
	packPaths(t, e, prefix, append(paths, filepath.Join(dir, "d"))...)
	dest := t.TempDir()
	at := filepath.Join(dest, "d")
	var during fs.FileMode
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && strings.HasSuffix(r.Key, ".tar") {
			if fi, err := os.Stat(at); err == nil {
				during = fi.Mode().Perm()
			}
			os.WriteFile(filepath.Join(at, "f"), []byte("newcomer"), 0o644)
		}
		return nil
	})
	r := restore(t, e, prefix, dest, "-strip", dir, "-overwrite")
	wantVerbs(t, r, exitFailure, map[string]int{"restored": 2, "FAIL": 1})
	if during != 0o700 {
		t.Errorf("mode while filling: %v, want 0700", during)
	}
	if b, _ := os.ReadFile(filepath.Join(at, "f")); string(b) != "newcomer" {
		t.Errorf("f holds %q", b)
	}
	noTemps(t, dest)
}

// Directories get their attributes deepest first, since one may lose the
// permission to reach what it holds.
func TestRestoreDirectoryOrder(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reaches everything")
	}
	top := filepath.Join(t.TempDir(), "p")
	sub := filepath.Join(top, "c")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(top, 0o700) })
	rec := func(mode string) *packmanifest.MemberRecord {
		return &packmanifest.MemberRecord{Kind: packmanifest.KindDir, Mode: mode, MTime: "2026-01-02T03:04:05Z"}
	}
	d := &madeDirs{list: []*madeDir{{rel: "p", path: top, m: rec("0000")}, {rel: "p/c", path: sub, m: rec("0500")}}}
	d.finish(&restorer{stdout: io.Discard})
	os.Chmod(top, 0o700)
	if fi, err := os.Stat(sub); err != nil || fi.Mode().Perm() != 0o500 {
		t.Errorf("p/c: %v %v, want mode 0500", fi, err)
	}
}
