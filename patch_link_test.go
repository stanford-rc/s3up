package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

// patchedRun packs a base run in which one input is missing, so the base
// records it as skipped, then creates that input.  It returns the base
// prefix, the missing input's path and its member key.
func patchedRun(t *testing.T, e *testS3) (base, path, key string) {
	t.Helper()
	dir, paths := packTree(t, []packFile{{"ok", []byte("fine")}})
	path = filepath.Join(dir, "late")

	base = e.Key("run/shard-001/")
	if r := runCLI(t, e, nulList(paths[0], path), packArgs(e, base)...); r.Code != exitOK {
		t.Fatalf("base pack: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, base)
	if len(m.Skipped) != 1 || m.Skipped[0].Key == "" {
		t.Fatalf("base skipped %+v, want one keyed record", m.Skipped)
	}
	writeFile(t, dir, "late", []byte("arrived later"))
	return base, path, m.Skipped[0].Key
}

func packPatch(t *testing.T, e *testS3, base string, n string, paths ...string) cliResult {
	t.Helper()
	prefix := strings.TrimSuffix(base, "/") + ".patch-" + n + "/"
	return runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-patches", base)...)
}

func extractTo(t *testing.T, e *testS3, prefix, key string, extra ...string) (cliResult, []byte) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "out")
	args := append([]string{"-bucket", e.Bucket, "-extract", "-run-prefix", prefix,
		"-member", key, "-o", out}, extra...)
	r := runCLI(t, e, nil, args...)
	b, _ := os.ReadFile(out)
	return r, b
}

func TestPatchFillsSkippedMember(t *testing.T) {
	e := newTestS3(t)
	base, path, key := patchedRun(t, e)

	// before any patch, extract says the base skipped it
	r, _ := extractTo(t, e, base, key)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "skipped it (missing") {
		t.Errorf("unpatched extract: exit %d, stderr does not give the skip reason:\n%s", r.Code, r.Stderr)
	}

	if r := packPatch(t, e, base, "1", path); r.Code != exitOK {
		t.Fatalf("patch pack: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	patch := strings.TrimSuffix(base, "/") + ".patch-1/"
	pm := getManifest(t, e, patch)
	sum := sha256.Sum256(e.Get(t, base+packmanifest.FileName))
	if pm.Run.Patches != base || pm.Run.BaseManifestSHA256 != hex.EncodeToString(sum[:]) {
		t.Errorf("patch run record links %q with %q, want %q with %x",
			pm.Run.Patches, pm.Run.BaseManifestSHA256, base, sum)
	}

	// through the base, both the base's member and the patched one
	if r, b := extractTo(t, e, base, key, "-verbose"); r.Code != exitOK || string(b) != "arrived later" {
		t.Errorf("patched member through the base: exit %d, %q\nstderr: %s", r.Code, b, r.Stderr)
	} else if !strings.Contains(r.Stderr, "is in patch") {
		t.Errorf("-verbose does not say the member came from a patch:\n%s", r.Stderr)
	}
	m := getManifest(t, e, base)
	if r, b := extractTo(t, e, base, m.Members[0].Key); r.Code != exitOK || string(b) != "fine" {
		t.Errorf("base member: exit %d, %q\nstderr: %s", r.Code, b, r.Stderr)
	}

	// a patch read on its own holds only what it packed
	if r, b := extractTo(t, e, patch, key); r.Code != exitOK || string(b) != "arrived later" {
		t.Errorf("patched member through the patch: exit %d, %q\nstderr: %s", r.Code, b, r.Stderr)
	}
	if r, _ := extractTo(t, e, patch, m.Members[0].Key); r.Code != exitFailure {
		t.Errorf("a patch read on its own found the base's member: exit %d", r.Code)
	}
}

func TestPatchNewestWins(t *testing.T) {
	e := newTestS3(t)
	base, path, key := patchedRun(t, e)

	if r := packPatch(t, e, base, "1", path); r.Code != exitOK {
		t.Fatalf("patch 1: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	writeFile(t, filepath.Dir(path), "late", []byte("arrived later still"))
	// 10 sorts before 2 as text; patch order is numeric
	for _, n := range []string{"2", "10"} {
		if n == "10" {
			writeFile(t, filepath.Dir(path), "late", []byte("newest"))
		}
		if r := packPatch(t, e, base, n, path); r.Code != exitOK {
			t.Fatalf("patch %s: exit %d\nstderr: %s", n, r.Code, r.Stderr)
		}
	}
	if r, b := extractTo(t, e, base, key); r.Code != exitOK || string(b) != "newest" {
		t.Errorf("exit %d, restored %q, want the newest patch's \"newest\"\nstderr: %s", r.Code, b, r.Stderr)
	}
}

func TestPatchIgnoresWhatDoesNotLink(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	base, path, key := patchedRun(t, e)
	if r := packPatch(t, e, base, "1", path); r.Code != exitOK {
		t.Fatalf("patch: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	stem := strings.TrimSuffix(base, "/")

	// an unfinished patch, and names that are not patches of this run
	f.PutRaw(e.Bucket, stem+".patch-2/vol_000001.tar", []byte("partial"))
	f.PutRaw(e.Bucket, stem+".patch-01/"+packmanifest.FileName, []byte("not read"))
	f.PutRaw(e.Bucket, stem+".patch-4x/"+packmanifest.FileName, []byte("not read"))
	f.PutRaw(e.Bucket, stem+".patch-3/sub/"+packmanifest.FileName, []byte("not read"))

	r, b := extractTo(t, e, base, key)
	if r.Code != exitOK || string(b) != "arrived later" {
		t.Fatalf("exit %d, %q\nstderr: %s", r.Code, b, r.Stderr)
	}
	if !strings.Contains(r.Stderr, ".patch-2/: it has no manifest") {
		t.Errorf("the unfinished patch was not reported:\n%s", r.Stderr)
	}
	if strings.Contains(r.Stderr, "patch-01") || strings.Contains(r.Stderr, "patch-4x") {
		t.Errorf("a name that is not a patch was read:\n%s", r.Stderr)
	}
	// a manifest below a patch prefix is not that patch's manifest
	if !strings.Contains(r.Stderr, ".patch-3/: it has no manifest") {
		t.Errorf("patch-3 holds no manifest of its own and was not reported:\n%s", r.Stderr)
	}

	// a patch whose record names another base, at this base's patch name
	other := strings.TrimSuffix(base, "/") + ".patch-1/" + packmanifest.FileName
	saved := e.Get(t, other)
	f.PutRaw(e.Bucket, other, relink(t, saved, "some/other/run/"))
	if r, _ := extractTo(t, e, base, key); r.Code != exitFailure || !strings.Contains(r.Stderr, "ignoring patch") {
		t.Errorf("a patch of another base was followed: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	f.PutRaw(e.Bucket, other, saved)

	// a base manifest that is not the one the patch linked to
	f.PutRaw(e.Bucket, base+packmanifest.FileName, regzip(t, e.Get(t, base+packmanifest.FileName)))
	r, _ = extractTo(t, e, base, key)
	if r.Code != exitFailure {
		t.Errorf("a patch of a different manifest was followed: exit %d", r.Code)
	}
	if !strings.Contains(r.Stderr, "ignoring patch") || !strings.Contains(r.Stderr, "skipped it (missing") {
		t.Errorf("stderr does not explain the ignored patch and the skip:\n%s", r.Stderr)
	}
}

// regzip returns the same manifest in different bytes.
func regzip(t *testing.T, body []byte) []byte {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	zw := gzip.NewWriter(&out)
	zw.Comment = "rewritten"
	zw.Write(plain)
	zw.Close()
	return out.Bytes()
}

// relink returns a manifest whose run record names base as the run it
// patches, keeping its manifest SHA-256.
func relink(t *testing.T, body []byte, base string) []byte {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	first, rest, _ := bytes.Cut(plain, []byte("\n"))
	var run packmanifest.RunRecord
	if err := json.Unmarshal(first, &run); err != nil {
		t.Fatal(err)
	}
	run.Patches = base
	first, err = json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	zw := gzip.NewWriter(&out)
	zw.Write(first)
	zw.Write([]byte("\n"))
	zw.Write(rest)
	zw.Close()
	return out.Bytes()
}

func TestPatchRefusals(t *testing.T) {
	e := newTestS3(t)
	base, path, _ := patchedRun(t, e)
	stem := strings.TrimSuffix(base, "/")

	usage := []struct {
		name string
		args []string
	}{
		{"not-a-sibling", packArgs(e, e.Key("elsewhere/"), "-patches", base)},
		{"leading-zero", packArgs(e, stem+".patch-01/", "-patches", base)},
		{"patch-zero", packArgs(e, stem+".patch-0/", "-patches", base)},
		{"no-slash", packArgs(e, stem+".patch-1/", "-patches", stem)},
		{"extract", []string{"-bucket", e.Bucket, "-extract", "-run-prefix", base,
			"-verify-only", "-patches", base}},
		{"upload", []string{"-bucket", e.Bucket, "-patches", base, path}},
	}
	for _, tc := range usage {
		t.Run(tc.name, func(t *testing.T) {
			if r := runCLI(t, e, nulList(path), tc.args...); r.Code != exitUsage {
				t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitUsage, r.Stderr)
			}
		})
	}

	t.Run("no-base", func(t *testing.T) {
		other := e.Key("never-ran/")
		r := packPatch(t, e, other, "1", path)
		if r.Code != exitFailure || !strings.Contains(r.Stderr, "-patches") {
			t.Errorf("exit %d, want %d naming -patches\nstderr: %s", r.Code, exitFailure, r.Stderr)
		}
		patch := strings.TrimSuffix(other, "/") + ".patch-1/"
		for _, k := range e.List(t) {
			if strings.HasPrefix(k, patch) {
				t.Errorf("a patch of a run that does not exist wrote %s", k)
			}
		}
	})

	t.Run("patch-of-a-patch", func(t *testing.T) {
		if r := packPatch(t, e, base, "1", path); r.Code != exitOK {
			t.Fatalf("patch: exit %d\nstderr: %s", r.Code, r.Stderr)
		}
		r := packPatch(t, e, stem+".patch-1/", "1", path)
		if r.Code != exitFailure || !strings.Contains(r.Stderr, "is itself a patch") {
			t.Errorf("exit %d\nstderr: %s", r.Code, r.Stderr)
		}
	})
}

func TestPatchNumber(t *testing.T) {
	for prefix, want := range map[string]int{
		"a/run.patch-1/":          1,
		"a/run.patch-42/":         42,
		"a/run.patch-0/":          0,
		"a/run.patch-01/":         0,
		"a/run.patch-1x/":         0,
		"a/run.patch-/":           0,
		"a/run.patch-1":           0,
		"a/run.patch-1/b/":        0,
		"a/run2.patch-1/":         0,
		"a/run.patch-1e3/":        0,
		"a/run.patch-+1/":         0,
		"a/run.patch-1234567890/": 0,
	} {
		n, ok := patchNumber("a/run/", prefix)
		if n != want || ok != (want > 0) {
			t.Errorf("patchNumber(%q) = %d, %v; want %d", prefix, n, ok, want)
		}
	}
}

// A run that is not a patch keeps the link fields out of its run record,
// so manifests written before patches existed and after read the same.
func TestUnpatchedRunRecord(t *testing.T) {
	e := newTestS3(t)
	base, _, _ := patchedRun(t, e)
	zr, err := gzip.NewReader(bytes.NewReader(e.Get(t, base+packmanifest.FileName)))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	first, _, _ := bytes.Cut(plain, []byte("\n"))
	if bytes.Contains(first, []byte("patches")) || bytes.Contains(first, []byte("base_manifest")) {
		t.Errorf("a plain run's record names a link: %s", first)
	}
}
