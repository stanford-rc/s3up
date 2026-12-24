//go:build !windows

package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

// entryTree makes a tree holding a directory with an unusual mode, an
// empty directory, a file, links to the file, to a directory and to
// nothing, each with an mtime of its own, and returns its root and the
// paths in the order find lists them.
func entryTree(t *testing.T) (string, []string) {
	t.Helper()
	root := t.TempDir()
	d := filepath.Join(root, "d")
	for _, sub := range []string{"d", "d/empty"} {
		if err := os.Mkdir(filepath.Join(root, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	file := writeFile(t, d, "f", []byte("data"))
	links := map[string]string{"l": "f", "dirlink": "empty", "dangling": "../nowhere"}
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(d, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(d, 0o750|os.ModeSetgid); err != nil {
		t.Fatal(err)
	}
	// mtimes last, as adding entries moves a directory's
	for i, p := range []string{file, filepath.Join(d, "empty"), d} {
		when := time.Date(2026, 1, 2+i, 3, 4, 5, 0, time.UTC)
		if err := os.Chtimes(p, when, when); err != nil {
			t.Fatal(err)
		}
	}
	paths := []string{d, filepath.Join(d, "dangling"), filepath.Join(d, "dirlink"),
		filepath.Join(d, "empty"), file, filepath.Join(d, "l")}
	return root, paths
}

// Directories and links are packed as headers: in the manifest with their
// kind, mode, mtime and target, size 0 and the SHA-256 of nothing, and in
// the volume as tar directory and symlink entries that any tar reads.
func TestPackDirectoriesAndLinks(t *testing.T) {
	e := newTestS3(t)
	_, paths := entryTree(t)
	prefix := e.Key("run/")
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != len(paths) || len(m.Skipped) != 0 {
		t.Fatalf("%d members and %+v skipped, want %d members", len(m.Members), m.Skipped, len(paths))
	}
	byPath := map[string]packmanifest.MemberRecord{}
	for _, mr := range m.Members {
		byPath["/"+mr.Name()] = mr
	}

	d := paths[0]
	want := map[string]struct{ kind, target, mode, mtime string }{
		d:                            {packmanifest.KindDir, "", "2750", "2026-01-04T03:04:05Z"},
		filepath.Join(d, "empty"):    {packmanifest.KindDir, "", "0755", "2026-01-03T03:04:05Z"},
		filepath.Join(d, "l"):        {packmanifest.KindSymlink, "f", "0777", ""},
		filepath.Join(d, "dirlink"):  {packmanifest.KindSymlink, "empty", "0777", ""},
		filepath.Join(d, "dangling"): {packmanifest.KindSymlink, "../nowhere", "0777", ""},
		filepath.Join(d, "f"):        {"", "", "0644", "2026-01-02T03:04:05Z"},
	}
	for path, w := range want {
		mr, ok := byPath[path]
		if !ok {
			t.Errorf("%s is not a member", path)
			continue
		}
		if mr.Kind != w.kind || mr.Target != w.target || mr.TargetB64 != "" || mr.Mode != w.mode {
			t.Errorf("%s: kind %q target %q (%q) mode %s; want %q %q %s",
				path, mr.Kind, mr.Target, mr.TargetB64, mr.Mode, w.kind, w.target, w.mode)
		}
		if w.mtime != "" && mr.MTime != w.mtime {
			t.Errorf("%s: mtime %s, want %s", path, mr.MTime, w.mtime)
		}
		if w.kind != "" && (mr.Size != 0 || mr.SHA256 != packmanifest.EmptySHA256) {
			t.Errorf("%s: size %d sha256 %s, want 0 and the SHA-256 of nothing", path, mr.Size, mr.SHA256)
		}
		if w.kind == packmanifest.KindDir && !strings.HasSuffix(mr.TarName, "/") {
			t.Errorf("%s: tar name %q does not end in '/'", path, mr.TarName)
		}
	}

	// the volume, as Go's tar reader sees it
	vol := e.Get(t, m.Members[0].Volume)
	tr := tar.NewReader(bytes.NewReader(vol))
	types := map[string]byte{}
	targets := map[string]string{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		types[hdr.Name] = hdr.Typeflag
		targets[hdr.Name] = hdr.Linkname
	}
	for path, w := range want {
		mr := byPath[path]
		typ := map[string]byte{"": tar.TypeReg, packmanifest.KindDir: tar.TypeDir, packmanifest.KindSymlink: tar.TypeSymlink}[w.kind]
		if types[mr.TarName] != typ || targets[mr.TarName] != w.target {
			t.Errorf("%s: tar type %q link %q, want %q %q", mr.TarName, types[mr.TarName], targets[mr.TarName], typ, w.target)
		}
	}

	// and as GNU tar extracts it
	if tarBin, err := exec.LookPath("tar"); err == nil {
		dir := t.TempDir()
		volFile := filepath.Join(t.TempDir(), "vol.tar")
		if err := os.WriteFile(volFile, vol, 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(tarBin, "--warning=no-unknown-keyword", "-xf", volFile)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("tar -x: %v\n%s", err, out)
		}
		got := filepath.Join(dir, byPath[filepath.Join(d, "l")].TarName)
		if target, err := os.Readlink(got); err != nil || target != "f" {
			t.Errorf("tar extracted %s as a link to %q (%v), want f", got, target, err)
		}
		if fi, err := os.Stat(filepath.Join(dir, byPath[filepath.Join(d, "empty")].TarName)); err != nil || !fi.IsDir() {
			t.Errorf("tar did not extract the empty directory: %v", err)
		}
	}

	// a whole-run verify reads the volume and passes every member
	r = runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", prefix, "-verify-only")
	if r.Code != exitOK || strings.Count(r.Stdout, "ok\t") != len(paths) {
		t.Errorf("verify: exit %d\nstdout: %s\nstderr: %s", r.Code, r.Stdout, r.Stderr)
	}
}

// Extract restores a directory with its mode and mtime, and a link with
// its target and mtime, from the manifest alone; neither has data for
// standard output.
func TestExtractDirectoriesAndLinks(t *testing.T) {
	e := newTestS3(t)
	_, paths := entryTree(t)
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("pack: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	// with the volume gone, a restore that read it would fail
	m := getManifest(t, e, prefix)
	if _, err := e.Client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: aws.String(e.Bucket), Key: aws.String(m.Members[0].Volume)}); err != nil {
		t.Fatal(err)
	}

	extract := func(member, out string, extra ...string) cliResult {
		args := append([]string{"-bucket", e.Bucket, "-extract", "-run-prefix", prefix,
			"-member", member, "-o", out}, extra...)
		return runCLI(t, e, nil, args...)
	}
	out := t.TempDir()
	umask := syscall.Umask(0)
	syscall.Umask(umask)

	d := paths[0]
	dirOut := filepath.Join(out, "d")
	if r := extract(d, dirOut); r.Code != exitOK {
		t.Fatalf("extract directory: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	fi, err := os.Lstat(dirOut)
	if err != nil || !fi.IsDir() {
		t.Fatalf("restored directory: %v %v", fi, err)
	}
	wantMode := os.FileMode(0o750 &^ umask)
	if os.Geteuid() == 0 {
		wantMode = 0o750 | os.ModeSetgid
	}
	if got := fi.Mode() & (os.ModePerm | os.ModeSetgid); got != wantMode {
		t.Errorf("restored directory mode %v, want %v", got, wantMode)
	}
	if want := time.Date(2026, 1, 4, 3, 4, 5, 0, time.UTC); !fi.ModTime().Equal(want) {
		t.Errorf("restored directory mtime %v, want %v", fi.ModTime(), want)
	}

	link := filepath.Join(d, "dangling")
	linkOut := filepath.Join(out, "dangling")
	if r := extract(link, linkOut); r.Code != exitOK {
		t.Fatalf("extract link: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if target, err := os.Readlink(linkOut); err != nil || target != "../nowhere" {
		t.Errorf("restored link points to %q (%v), want ../nowhere", target, err)
	}
	src, _ := os.Lstat(link)
	if fi, err := os.Lstat(linkOut); err != nil || !fi.ModTime().Equal(src.ModTime()) {
		t.Errorf("restored link mtime %v (%v), want %v", fi.ModTime(), err, src.ModTime())
	}

	// a link's restore leaves the mode of what it points to alone
	target := writeFile(t, out, "f", []byte("x"))
	if err := os.Chmod(target, 0o600); err != nil {
		t.Fatal(err)
	}
	if r := extract(filepath.Join(d, "l"), filepath.Join(out, "l")); r.Code != exitOK {
		t.Fatalf("extract link: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if fi, err := os.Stat(target); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("restoring a link to %s changed its mode to %v (%v)", target, fi.Mode(), err)
	}

	// neither replaces what is there
	for _, member := range []string{d, link} {
		if r := extract(member, dirOut); r.Code != exitFailure || !strings.Contains(r.Stderr, "already exists") {
			t.Errorf("extract %s over an existing path: exit %d\n%s", member, r.Code, r.Stderr)
		}
	}
	// neither has bytes for standard output
	for _, member := range []string{d, link} {
		if r := extract(member, "-"); r.Code != exitFailure || !strings.Contains(r.Stderr, "no data to write to standard output") {
			t.Errorf("extract %s -o -: exit %d\n%s", member, r.Code, r.Stderr)
		}
	}
	// -verify-only has nothing to read, and passes
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", prefix, "-member", link, "-verify-only")
	if r.Code != exitOK {
		t.Errorf("-verify-only of a link: exit %d\n%s", r.Code, r.Stderr)
	}
}

// A link whose target changes, or a directory that becomes a file, after
// planning is skipped as changed; a directory whose mtime moves, as one
// does whenever an entry is added, is packed as planned.
func TestPackEntriesThatChange(t *testing.T) {
	e := newTestS3(t)
	root := t.TempDir()
	first := writeFile(t, root, "a-first", []byte("x"))
	link := filepath.Join(root, "b-link")
	if err := os.Symlink("old", link); err != nil {
		t.Fatal(err)
	}
	busy := filepath.Join(root, "c-busy")
	gone := filepath.Join(root, "d-gone")
	for _, d := range []string{busy, gone} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// once the first member's header is written, everything after it has
	// been planned
	afterMemberHeader = func(p string) {
		if p != first {
			return
		}
		os.Remove(link)
		os.Symlink("new", link)
		writeFile(t, busy, "new-entry", nil)
		os.Remove(gone)
		os.WriteFile(gone, nil, 0o644)
	}
	t.Cleanup(func() { afterMemberHeader = func(string) {} })

	prefix := e.Key("run/")
	r := runCLI(t, e, nulList(first, link, busy, gone), packArgs(e, prefix)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	skipped := map[string]string{}
	for _, s := range m.Skipped {
		skipped[s.Path] = s.Reason
	}
	if len(skipped) != 2 || skipped[link] != packmanifest.SkipChanged || skipped[gone] != packmanifest.SkipChanged {
		t.Errorf("skipped %v, want the link and the replaced directory as changed", skipped)
	}
	if len(m.Members) != 2 || "/"+m.Members[1].Name() != busy {
		t.Errorf("members %+v, want the file and the busy directory", m.Members)
	}
}

// A link target that is not valid UTF-8 is kept exactly: as its bytes in
// the volume, marked hdrcharset=BINARY, and in target_b64 beside a
// printable target in the manifest, and extract restores it.
func TestPackLinkTargetBytes(t *testing.T) {
	e := newTestS3(t)
	root := t.TempDir()
	link := filepath.Join(root, "l")
	target := "bad\xffbyte"
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(link), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	mr := getManifest(t, e, prefix).Members[0]
	if mr.Target != "bad%FFbyte" || mr.TargetB64 != base64.StdEncoding.EncodeToString([]byte(target)) ||
		mr.LinkTarget() != target {
		t.Errorf("target %q, target_b64 %q", mr.Target, mr.TargetB64)
	}
	hdr, err := tar.NewReader(bytes.NewReader(e.Get(t, mr.Volume))).Next()
	if err != nil {
		t.Fatal(err)
	}
	if hdr.Linkname != target || hdr.PAXRecords["hdrcharset"] != "BINARY" {
		t.Errorf("tar link %q, hdrcharset %q", hdr.Linkname, hdr.PAXRecords["hdrcharset"])
	}
	out := filepath.Join(t.TempDir(), "l")
	if r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", prefix,
		"-member", mr.Key, "-o", out); r.Code != exitOK {
		t.Fatalf("extract: exit %d\n%s", r.Code, r.Stderr)
	}
	if got, err := os.Readlink(out); err != nil || got != target {
		t.Errorf("restored target %q (%v), want %q", got, err, target)
	}
}

// A FIFO is skipped as not-regular: it is not a file, a directory or a
// link.
func TestPackSkipsAFIFO(t *testing.T) {
	e := newTestS3(t)
	root := t.TempDir()
	fifo := filepath.Join(root, "fifo")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Fatal(err)
	}
	file := writeFile(t, root, "f", []byte("x"))
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(fifo, file), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != 1 || len(m.Skipped) != 1 || m.Skipped[0].Reason != packmanifest.SkipNotRegular {
		t.Errorf("members %d, skipped %+v; want the FIFO skipped as not-regular", len(m.Members), m.Skipped)
	}
}

// A manifest that records data for a directory or link, or a kind s3up
// does not know, is refused, and nothing is created.
func TestRestoreEntryRefusesABadRecord(t *testing.T) {
	for _, mr := range []packmanifest.MemberRecord{
		{Kind: packmanifest.KindDir, Size: 5, SHA256: packmanifest.EmptySHA256},
		{Kind: packmanifest.KindSymlink, Target: "t", SHA256: strings.Repeat("0", 64)},
		{Kind: "fifo", SHA256: packmanifest.EmptySHA256},
	} {
		out := filepath.Join(t.TempDir(), "x")
		if err := restoreEntry(&Options{Output: out}, &mr); err == nil {
			t.Errorf("%+v: restored", mr)
		}
		if _, err := os.Lstat(out); !os.IsNotExist(err) {
			t.Errorf("%+v: created %s (%v)", mr, out, err)
		}
	}
}
