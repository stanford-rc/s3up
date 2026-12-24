//go:build !windows

package main

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

// Pack keeps every name exactly, with no flag: a name that is not a valid
// S3 key is looked up by its percent-encoding, '%' included, while the
// manifest and the tar keep its bytes.  Two names with one label get
// distinct keys, and each comes back by its key and by its path.
func TestPackKeepsNames(t *testing.T) {
	e := newTestS3(t)
	files := []packFile{
		{"tab\there", []byte("tab")},
		{"bad\xffbyte", []byte("ff")},
		{"bad%01name", []byte("literal")}, // keeps the plain label: it comes first
		{"bad\x01name", []byte("control")},
	}
	dir, paths := packTree(t, files)
	prefix := e.Key("run/")
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if m.Run.Format != packmanifest.FormatVersion || len(m.Skipped) != 0 || len(m.Members) != len(files) {
		t.Fatalf("format %d, %d members, skipped %+v", m.Run.Format, len(m.Members), m.Skipped)
	}

	base := strings.TrimLeft(filepath.ToSlash(dir), "/") + "/"
	wantKeys := []string{base + "tab%09here", base + "bad%FFbyte", base + "bad%01name", base + "bad%01name~s3up1"}
	for i, mr := range m.Members {
		name := base + files[i].rel
		if mr.Key != wantKeys[i] || mr.Name() != name {
			t.Errorf("member %d: key %q name %q, want %q and %q", i, mr.Key, mr.Name(), wantKeys[i], name)
		}
		if (mr.NameB64 == "") != (mr.Key == name) {
			t.Errorf("member %d: name_b64 %q for key %q", i, mr.NameB64, mr.Key)
		}
		for _, lookup := range []string{mr.Key, paths[i]} {
			if r, b := extractTo(t, e, prefix, lookup); r.Code != exitOK || !bytes.Equal(b, files[i].data) {
				t.Errorf("extract %q: exit %d, %q\nstderr: %s", lookup, r.Code, b, r.Stderr)
			}
		}
	}

	// the volume holds the exact names, marked BINARY where not UTF-8
	tr := tar.NewReader(bytes.NewReader(e.Get(t, m.Volumes[0].Key)))
	for i := 0; ; i++ {
		hdr, err := tr.Next()
		if err == io.EOF {
			if i != len(files) {
				t.Errorf("volume holds %d members, want %d", i, len(files))
			}
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		mr := m.Members[i]
		if hdr.Name != mr.TarPath() || !strings.HasPrefix(hdr.Name, tarNamePrefix+base) {
			t.Errorf("tar member %d is %q, manifest says %q", i, hdr.Name, mr.TarPath())
		}
		if hdr.PAXRecords["S3UP.key"] != mr.Key {
			t.Errorf("tar member %d: S3UP.key %q, want %q", i, hdr.PAXRecords["S3UP.key"], mr.Key)
		}
		if binary := hdr.PAXRecords["hdrcharset"] == "BINARY"; binary != (files[i].rel == "bad\xffbyte") {
			t.Errorf("tar member %d %q: hdrcharset %q", i, hdr.Name, hdr.PAXRecords["hdrcharset"])
		}
	}
}

// The same path twice is packed once and the second skipped as a
// duplicate, which does not affect the exit status.  -encode-key is
// accepted, and said to do nothing.
func TestPackDuplicateAndEncodeKey(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"a", []byte("aaa")}})
	prefix := e.Key("run/")
	// the same path twice, and then by a relative path with the same name
	t.Chdir("/")
	rel := strings.TrimPrefix(paths[0], "/")
	r := runCLI(t, e, nulList(paths[0], paths[0], rel), packArgs(e, prefix, "-encode-key")...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "-encode-key has no effect with -pack") {
		t.Errorf("stderr does not say -encode-key does nothing:\n%s", r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != 1 || len(m.Skipped) != 2 {
		t.Fatalf("members %+v, skipped %+v", m.Members, m.Skipped)
	}
	for _, s := range m.Skipped {
		if s.Reason != packmanifest.SkipDuplicate {
			t.Errorf("skipped %+v, want reason %q", s, packmanifest.SkipDuplicate)
		}
	}
}

// Within one run, a name whose label an earlier name already has gets a
// suffixed key, and each extracts by its own.
func TestPackKeyCollisionInRun(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"x%01y", []byte("literal")}, {"x\x01y", []byte("control")}})
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != 2 || m.Members[1].Key != m.Members[0].Key+"~s3up1" {
		t.Fatalf("members %+v, want the second keyed as the first plus ~s3up1", m.Members)
	}
	for i, want := range []string{"literal", "control"} {
		if r, b := extractTo(t, e, prefix, m.Members[i].Key); r.Code != exitOK || string(b) != want {
			t.Errorf("%s: exit %d, %q\nstderr: %s", m.Members[i].Key, r.Code, b, r.Stderr)
		}
	}
}

// A patch that sends a name whose label the base already gives another
// name keeps both: the base's member keeps the key, and the patch's gets a
// disambiguated one, found through the base by its path.
func TestPatchKeyCollision(t *testing.T) {
	e := newTestS3(t)
	dir, paths := packTree(t, []packFile{{"x%01y", []byte("literal")}})
	late := filepath.Join(dir, "x\x01y")
	base := e.Key("run/shard-001/")
	if r := runCLI(t, e, nulList(paths[0], late), packArgs(e, base)...); r.Code != exitOK {
		t.Fatalf("base: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	writeFile(t, dir, "x\x01y", []byte("control"))
	if r := packPatch(t, e, base, "1", late); r.Code != exitOK {
		t.Fatalf("patch: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	pm := getManifest(t, e, strings.TrimSuffix(base, "/")+".patch-1/")
	if len(pm.Members) != 1 || !strings.HasSuffix(pm.Members[0].Key, "x%01y~s3up1") {
		t.Fatalf("patch members %+v", pm.Members)
	}
	key := getManifest(t, e, base).Members[0].Key
	if r, b := extractTo(t, e, base, key); r.Code != exitOK || string(b) != "literal" {
		t.Errorf("by the base's key: exit %d, %q\nstderr: %s", r.Code, b, r.Stderr)
	}
	if r, b := extractTo(t, e, base, late); r.Code != exitOK || string(b) != "control" {
		t.Errorf("by the patched path: exit %d, %q\nstderr: %s", r.Code, b, r.Stderr)
	}
}

// Each member records its mode and owner, in the manifest and in the tar
// header, and a restore by someone other than root gives back the mode
// through the umask.
func TestPackModeAndOwner(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root restores the owner too")
	}
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"f", []byte("data")}})
	if err := os.Chmod(paths[0], 0o751); err != nil {
		t.Fatal(err)
	}
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	mr := m.Members[0]
	if mr.Mode != "0751" || mr.UID == nil || *mr.UID != os.Getuid() || mr.GID == nil || *mr.GID != os.Getgid() {
		t.Errorf("member mode %q uid %v gid %v", mr.Mode, mr.UID, mr.GID)
	}
	hdr, err := tar.NewReader(bytes.NewReader(e.Get(t, m.Volumes[0].Key))).Next()
	if err != nil {
		t.Fatal(err)
	}
	if hdr.Mode != 0o751 || hdr.Uid != os.Getuid() || hdr.Gid != os.Getgid() || hdr.Uname != mr.User || hdr.Gname != mr.Group {
		t.Errorf("tar header mode %o uid %d gid %d %q %q", hdr.Mode, hdr.Uid, hdr.Gid, hdr.Uname, hdr.Gname)
	}

	umask := syscall.Umask(0o027)
	defer syscall.Umask(umask)
	out := filepath.Join(t.TempDir(), "out")
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", prefix, "-member", mr.Key, "-o", out)
	if r.Code != exitOK {
		t.Fatalf("extract: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if fi, err := os.Stat(out); err != nil || fi.Mode().Perm() != 0o750 {
		t.Errorf("restored mode %v (%v), want 0750", fi.Mode().Perm(), err)
	}
}
