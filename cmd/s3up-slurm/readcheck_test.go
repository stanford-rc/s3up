package main

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// unreadableTree builds a source tree holding a readable file, a file its
// owner cannot read, and a directory its owner cannot list.
func unreadableTree(t *testing.T) (src, locked string) {
	t.Helper()
	if !readCheckSupported {
		t.Skip("no access(2) on this platform")
	}
	if os.Geteuid() == 0 {
		t.Skip("root can read everything, so nothing would fail the check")
	}
	src = t.TempDir()
	write := func(name string, mode os.FileMode) string {
		p := filepath.Join(src, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	write("a.dat", 0o644)
	locked = write("b.dat", 0o000)
	write("hidden/c.dat", 0o644)
	hidden := filepath.Join(src, "hidden")
	if err := os.Chmod(hidden, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(hidden, 0o755) })
	return src, locked
}

func prepTree(t *testing.T, src string, extra ...string) (code int, stdout, stderr, root string, p *Plan) {
	t.Helper()
	fakeEnv(t, s3fake.New(t, "b"))
	root = t.TempDir()
	args := append([]string{"prep", "-session-root", root, "-partition", "normal"}, extra...)
	code, stdout, stderr = runCmd(append(args, src, "b/packs/")...)
	dirs, _ := filepath.Glob(filepath.Join(root, "*"))
	if code != 0 || len(dirs) != 1 {
		t.Fatalf("prep exited %d leaving %q\nstdout:\n%s\nstderr:\n%s", code, dirs, stdout, stderr)
	}
	p, err := LoadPlan(dirs[0])
	if err != nil {
		t.Fatal(err)
	}
	return code, stdout, stderr, root, p
}

// A file that cannot be read stays in the plan, so that pack records it in
// the shard's manifest, and prep, review and submit say so without refusing.
func TestPrepReadCheck(t *testing.T) {
	src, locked := unreadableTree(t)
	_, stdout, stderr, root, p := prepTree(t, src)

	if !p.ReadChecked || p.Unreadable != 1 || p.Unlisted != 1 {
		t.Errorf("plan records read_checked %v, unreadable %d, unlisted %d; want true, 1, 1",
			p.ReadChecked, p.Unreadable, p.Unlisted)
	}
	// the root and the unlistable directory are in it too
	if n := p.Files - p.Dirs - p.Symlinks; n != 2 || p.Dirs != 2 {
		t.Errorf("plan holds %d files and %d directories, want 2 and 2: the unreadable one stays in", n, p.Dirs)
	}
	var listed []string
	for _, s := range p.Shards {
		b, err := os.ReadFile(filepath.Join(p.Dir(), s.List()))
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, strings.Split(strings.TrimRight(string(b), "\x00"), "\x00")...)
	}
	if !strings.Contains(strings.Join(listed, "\n"), locked) {
		t.Errorf("shard lists %q leave out %s", listed, locked)
	}

	b, err := os.ReadFile(filepath.Join(p.Dir(), unreadableList))
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != locked+"\x00" {
		t.Errorf("%s holds %q, want %q", unreadableList, b, locked+"\x00")
	}

	if !strings.Contains(stderr, locked+": cannot be read") {
		t.Errorf("prep did not warn about %s:\n%s", locked, stderr)
	}
	for _, want := range []string{
		`(?m)^Read check: +1 files cannot be read`,
		`(?m)^note +1 files cannot be read`,
		`(?m)^note +1 directories or files could not be listed`,
	} {
		if !regexp.MustCompile(want).MatchString(stdout) {
			t.Errorf("prep output lacks %q:\n%s", want, stdout)
		}
	}

	code, out, errOut := runCmd("review", "-session-root", root, p.Label)
	if code != 0 {
		t.Errorf("review exited %d; an unreadable file is a note, not a problem\n%s%s", code, out, errOut)
	}
	if !regexp.MustCompile(`(?m)^note +1 files cannot be read`).MatchString(out) {
		t.Errorf("review does not repeat the note:\n%s", out)
	}
}

func TestPrepSkipReadCheck(t *testing.T) {
	src, _ := unreadableTree(t)
	_, stdout, _, _, p := prepTree(t, src, "-skip-read-check")

	if p.ReadChecked || p.Unreadable != 0 {
		t.Errorf("plan records read_checked %v, unreadable %d; want false, 0", p.ReadChecked, p.Unreadable)
	}
	if n := p.Files - p.Dirs - p.Symlinks; n != 2 || p.Unlisted != 1 {
		t.Errorf("plan holds %d files, %d unlisted; want 2, 1", n, p.Unlisted)
	}
	if _, err := os.Stat(filepath.Join(p.Dir(), unreadableList)); !os.IsNotExist(err) {
		t.Errorf("%s exists without a read check: %v", unreadableList, err)
	}
	if !regexp.MustCompile(`(?m)^Read check: +not done`).MatchString(stdout) {
		t.Errorf("prep output does not say the check was skipped:\n%s", stdout)
	}
}

func TestPrepReadCheckClean(t *testing.T) {
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "a.dat"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, stdout, _, _, _ := prepTree(t, src)
	if !regexp.MustCompile(`(?m)^Read check: +every file can be read`).MatchString(stdout) {
		t.Errorf("prep output lacks the passed read check:\n%s", stdout)
	}
	if strings.Contains(stdout, "cannot be read") || strings.Contains(stdout, "Unlisted") {
		t.Errorf("a readable tree drew a read-check finding:\n%s", stdout)
	}
}

// Fixing permissions after prep is seen by the next review, which rewrites
// unreadable.nul and the plan's count, and says so once.
func TestReviewRechecksUnreadable(t *testing.T) {
	src, locked := unreadableTree(t)
	other := filepath.Join(src, "c.dat")
	if err := os.WriteFile(other, []byte("data"), 0o000); err != nil {
		t.Fatal(err)
	}
	_, _, _, root, p := prepTree(t, src)
	if p.Unreadable != 2 {
		t.Fatalf("prep found %d unreadable files, want 2", p.Unreadable)
	}
	list := filepath.Join(p.Dir(), unreadableList)

	review := func() string {
		t.Helper()
		code, out, errOut := runCmd("review", "-session-root", root, p.Label)
		if code != 0 {
			t.Fatalf("review exited %d\n%s%s", code, out, errOut)
		}
		return out
	}

	// one fixed
	if err := os.Chmod(locked, 0o644); err != nil {
		t.Fatal(err)
	}
	out := review()
	for _, want := range []string{
		`(?m)^note +1 files that could not be read before can be read now`,
		`(?m)^Read check: +1 files cannot be read`,
		`(?m)^note +1 files cannot be read`,
	} {
		if !regexp.MustCompile(want).MatchString(out) {
			t.Errorf("review output lacks %q:\n%s", want, out)
		}
	}
	if b, err := os.ReadFile(list); err != nil || string(b) != other+"\x00" {
		t.Errorf("%s holds %q (%v), want only %s", unreadableList, b, err, other)
	}
	if q, err := LoadPlan(p.Dir()); err != nil || q.Unreadable != 1 {
		t.Errorf("plan records %d unreadable after the fix (%v), want 1", q.Unreadable, err)
	}

	// nothing changed since: the note is not repeated
	if out := review(); strings.Contains(out, "can be read now") {
		t.Errorf("a second review repeated the note:\n%s", out)
	}

	// the rest fixed
	if err := os.Chmod(other, 0o644); err != nil {
		t.Fatal(err)
	}
	out = review()
	if !regexp.MustCompile(`(?m)^Read check: +every file can be read`).MatchString(out) {
		t.Errorf("review output does not say every file can be read:\n%s", out)
	}
	if strings.Contains(out, "files cannot be read") {
		t.Errorf("review still warns about unreadable files:\n%s", out)
	}
	if _, err := os.Stat(list); !os.IsNotExist(err) {
		t.Errorf("%s is still there with nothing in it: %v", unreadableList, err)
	}
	if q, _ := LoadPlan(p.Dir()); q.Unreadable != 0 || !q.ReadChecked {
		t.Errorf("plan records unreadable %d, read_checked %v; want 0, true", q.Unreadable, q.ReadChecked)
	}
}

// submit re-checks too, and is the last place to hear about files that
// will be skipped.
func TestSubmitNotesUnreadable(t *testing.T) {
	src, locked := unreadableTree(t)
	_, _, _, root, p := prepTree(t, src)

	var out bytes.Buffer
	if _, err := loadForSubmit(root, p.Label, &out); err != nil {
		t.Fatalf("loadForSubmit: %v\n%s", err, out.String())
	}
	if !regexp.MustCompile(`(?m)^note +1 files cannot be read`).MatchString(out.String()) {
		t.Errorf("submit does not note the unreadable file:\n%s", out.String())
	}

	if err := os.Chmod(locked, 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if _, err := loadForSubmit(root, p.Label, &out); err != nil {
		t.Fatalf("loadForSubmit: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "1 files that could not be read before can be read now") {
		t.Errorf("submit does not say the file was fixed:\n%s", out.String())
	}
	if q, _ := LoadPlan(p.Dir()); q.Unreadable != 0 {
		t.Errorf("plan records %d unreadable after submit's re-check, want 0", q.Unreadable)
	}
}

// The list is the record: a plan count that disagrees with it is put right.
func TestReviewCorrectsUnreadableCount(t *testing.T) {
	src, _ := unreadableTree(t)
	_, _, _, root, p := prepTree(t, src)
	p.Unreadable = 5
	if err := p.Save(); err != nil {
		t.Fatal(err)
	}
	if code, out, errOut := runCmd("review", "-session-root", root, p.Label); code != 0 {
		t.Fatalf("review exited %d\n%s%s", code, out, errOut)
	} else if strings.Contains(out, "can be read now") {
		t.Errorf("nothing was fixed, but review says so:\n%s", out)
	}
	if q, _ := LoadPlan(p.Dir()); q.Unreadable != 1 {
		t.Errorf("plan records %d unreadable, want the list's 1", q.Unreadable)
	}
}

// prep counts the names that are not valid S3 keys, as information.
func TestPrepCountsEncodedNames(t *testing.T) {
	src := t.TempDir()
	for _, name := range []string{"plain", "tab\tname", "bad\xffbyte"} {
		if err := os.WriteFile(filepath.Join(src, name), []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	_, stdout, _, _, p := prepTree(t, src)
	if n := p.Files - p.Dirs - p.Symlinks; p.Encoded != 2 || n != 3 {
		t.Errorf("plan records %d encoded of %d files, want 2 of 3", p.Encoded, n)
	}
	if !regexp.MustCompile(`(?m)^Names: +2 files have names that are not valid S3 keys; pack keeps their exact bytes`).MatchString(stdout) {
		t.Errorf("prep output does not count the encoded names:\n%s", stdout)
	}
}
