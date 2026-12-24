//go:build !windows

package main

import (
	"slices"
	"strings"
	"testing"
)

// A list written without NULs, by find without -print0, is refused by
// everything that reads one, and nothing is stored or restored.
func TestListWithoutNUL(t *testing.T) {
	e := newTestS3(t)
	dir := t.TempDir()
	a := writeFile(t, dir, "a.dat", []byte("a"))
	b := writeFile(t, dir, "b.dat", []byte("b"))
	lines := a + "\n" + b + "\n"
	base := e.Key("base/")
	if r := runCLI(t, e, []byte(a+"\x00"+b+"\x00"), packArgs(e, base)...); r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	urls := "s3://" + e.Bucket + "/" + base + "manifest.jsonl.gz\n"
	before := e.List(t)

	run := e.Key("run/")
	for _, tc := range []struct {
		name  string
		stdin string
		args  []string
		want  string
	}{
		{"pack", lines, packArgs(e, run), "-print0"},
		{"pack one", a + "\n", packArgs(e, run), "-print0"},
		{"pack a command", "", append(packArgs(e, run), "--", "find", dir), "-print0"},
		{"pack since", lines, append(packArgs(e, run), "-since", base), "-print0"},
		{"pack since a command", "", append(packArgs(e, run), "-since", base, "--", "find", dir), "-print0"},
		{"pack urls", urls, append(packArgs(e, run), "-input-format", "s3url"), "s3url-lines"},
		{"upload urls", urls, []string{"-bucket", e.Bucket, "-key", run, "-input-format", "s3url"}, "s3url-lines"},
		{"restore", lines, restoreArgs(e, base, t.TempDir(), "-strip", dir, "-member", "-"), "-print0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := runCLI(t, e, []byte(tc.stdin), tc.args...)
			if r.Code != exitFailure || !strings.Contains(r.Stderr, "no NUL characters") || !strings.Contains(r.Stderr, tc.want) {
				t.Errorf("exit %d\n%s", r.Code, r.Stderr)
			}
			if strings.Contains(r.Stderr, "delete everything") {
				t.Errorf("there is nothing to delete:\n%s", r.Stderr)
			}
			if after := e.List(t); len(after) != len(before) {
				t.Errorf("the bucket holds %q", after)
			}
		})
	}
}

// With the list corrected, the same command works, a journal and all, and
// an attempt to resume with a bad list leaves what there is to resume.
func TestListWithoutNULThenCorrected(t *testing.T) {
	e := newTestS3(t)
	dir := t.TempDir()
	a := writeFile(t, dir, "a.dat", []byte("a"))
	b := writeFile(t, dir, "b.dat", []byte("b"))
	args := packArgs(e, e.Key("run/"), "-journal", t.TempDir())
	bad := []byte(a + "\n" + b + "\n")

	if r := runCLI(t, e, bad, args...); r.Code != exitFailure {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	// stops after storing a
	stop := `printf '%s\0' "$0"; exit 1`
	if r := runCLI(t, e, nil, append(slices.Clone(args), "--", "sh", "-c", stop, a)...); r.Code != exitFailure || len(e.List(t)) != 1 {
		t.Fatalf("exit %d, bucket %q\n%s", r.Code, e.List(t), r.Stderr)
	}
	args = append(args, "-resume")
	if r := runCLI(t, e, bad, args...); r.Code != exitFailure || !strings.Contains(r.Stderr, "keeps the volumes that finished") {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	r := runCLI(t, e, nulList(a, b), args...)
	if r.Code != exitOK || !strings.Contains(r.Stderr, "keeping 1 volume") || !strings.Contains(r.Stderr, "2 volumes, 2 members") {
		t.Errorf("exit %d\n%s", r.Code, r.Stderr)
	}
}
