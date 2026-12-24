//go:build unix

package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/packrun"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// mkfifo makes a FIFO, which nothing packs.
func mkfifo(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(path, 0o644); err != nil {
		t.Fatal(err)
	}
}

// A walk leaves out the FIFOs, and returns them in path order.
func TestWalkExcludedIsInPathOrder(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "f"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// WalkDir visits b/ and everything in it before b.x, which sorts
	// first as a path ('.' is below '/')
	for _, name := range []string{"c", "a", "b/z", "b.x"} {
		mkfifo(t, filepath.Join(dir, name))
	}
	walked, err := Walk(dir, false, func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, name := range []string{"a", "b.x", "b/z", "c"} {
		want = append(want, filepath.Join(dir, name))
	}
	if fmt.Sprint(walked.Excluded) != fmt.Sprint(want) {
		t.Errorf("excluded %q, want %q", walked.Excluded, want)
	}
	// the root, b and f
	if len(walked.Entries) != 3 || walked.Dirs != 2 {
		t.Errorf("walked %v (%d directories), want the root, b and f", walked.Entries, walked.Dirs)
	}
}

// prep counts the FIFOs a walk leaves out in the plan, lists them in
// excluded.nul and shows them in the summary, and a session with none has
// no such file.  The links it keeps are counted as links.
func TestPrepReportsWhatTheWalkExcluded(t *testing.T) {
	fakeEnv(t, s3fake.New(t, "b"))
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "a.dat"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("a.dat", filepath.Join(src, "link")); err != nil {
		t.Fatal(err)
	}
	prep := func(t *testing.T) (string, string) {
		t.Helper()
		root := t.TempDir()
		var stdout, stderr bytes.Buffer
		if code := run(context.Background(),
			[]string{"prep", "-session-root", root, "-partition", "normal", src, "b/packs/"},
			&stdout, &stderr); code != 0 {
			t.Fatalf("exit %d: %s", code, stderr.String())
		}
		dirs, _ := filepath.Glob(filepath.Join(root, "*"))
		if len(dirs) != 1 {
			t.Fatalf("%d session directories, want 1", len(dirs))
		}
		return dirs[0], stdout.String()
	}

	dir, out := prep(t)
	if _, err := os.Stat(filepath.Join(dir, excludedList)); !os.IsNotExist(err) {
		t.Errorf("a walk that left nothing out wrote %s (%v)", excludedList, err)
	}
	if strings.Contains(out, "Excluded:") {
		t.Errorf("a walk that left nothing out reported an Excluded line:\n%s", out)
	}
	if !regexp.MustCompile(`(?m)^Contents: +1 files, 1B, 1 directories and 1 symbolic links$`).MatchString(out) {
		t.Errorf("summary does not count the root and the link:\n%s", out)
	}

	for _, name := range []string{"fifo1", "fifo2"} {
		mkfifo(t, filepath.Join(src, name))
	}
	dir, out = prep(t)
	p, err := LoadPlan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p.Excluded != 2 || p.Files != 3 || p.Dirs != 1 || p.Symlinks != 1 {
		t.Errorf("plan has %d excluded, %d paths, %d dirs, %d links; want 2, 3, 1, 1",
			p.Excluded, p.Files, p.Dirs, p.Symlinks)
	}
	got, err := ReadPathList(filepath.Join(dir, excludedList))
	if err != nil {
		t.Fatal(err)
	}
	real := src
	if r, err := filepath.EvalSymlinks(src); err == nil {
		real = r
	}
	want := []string{filepath.Join(real, "fifo1"), filepath.Join(real, "fifo2")}
	if !slices.Equal(got, want) {
		t.Errorf("%s holds %q, want %q", excludedList, got, want)
	}
	if !regexp.MustCompile(`Excluded:\s+2 devices, sockets or FIFOs, left out of the plan \(excluded\.nul\)`).MatchString(out) {
		t.Errorf("summary has no Excluded line for the two FIFOs:\n%s", out)
	}
}

// A listed FIFO stays in the plan, counted, so that pack records it as
// skipped.
func TestPrepFilesCountsAFIFO(t *testing.T) {
	src := t.TempDir()
	fifo := filepath.Join(src, "fifo")
	mkfifo(t, fifo)
	if err := os.WriteFile(filepath.Join(src, "a"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	listFile := filepath.Join(t.TempDir(), "l.nul")
	if err := os.WriteFile(listFile, []byte(filepath.Join(src, "a")+"\x00"+fifo+"\x00"), 0o644); err != nil {
		t.Fatal(err)
	}
	fakeEnv(t, s3fake.New(t, "b"))
	root := t.TempDir()
	code, stdout, stderr := runCmd("prep", "-session-root", root, "-partition", "normal", "-files", listFile, "b/packs/")
	dirs, _ := filepath.Glob(filepath.Join(root, "*"))
	if code != 0 || len(dirs) != 1 {
		t.Fatalf("prep exited %d\n%s%s", code, stdout, stderr)
	}
	p, err := LoadPlan(dirs[0])
	if err != nil {
		t.Fatal(err)
	}
	if p.Files != 2 || p.ListNotRegular != 1 || p.Dirs != 0 || p.Symlinks != 0 {
		t.Errorf("plan: %d paths, %d not regular, %d dirs, %d links; want 2, 1, 0, 0",
			p.Files, p.ListNotRegular, p.Dirs, p.Symlinks)
	}
	if !regexp.MustCompile(`(?m)^Listed: +0 paths missing and 1 devices, sockets or FIFOs`).MatchString(stdout) {
		t.Errorf("summary does not count the FIFO:\n%s", stdout)
	}
}

// A skipped path that has become a FIFO is left out of a patch round.
func TestPlanPatchLeavesOutAFIFO(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	mkfifo(t, fifo)
	ch := &packrun.Chain{Runs: []packrun.Run{{Prefix: "p/", Manifest: &packmanifest.Manifest{
		Skipped: []packmanifest.SkippedRecord{{Type: "skipped", Key: strings.TrimPrefix(fifo, "/"),
			Path: fifo, Reason: packmanifest.SkipChanged}},
	}}}}
	send, left, counts := planPatch(ch, func(string) error { return nil })
	if len(send) != 0 || counts.NotRegular != 1 || len(left) != 1 || left[0].reason != "not-regular" {
		t.Errorf("sends %v, leaves out %v (%+v); want the FIFO left out as not-regular", send, left, counts)
	}
}
