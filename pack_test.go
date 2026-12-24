package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stanford-rc/s3up/internal/packmanifest"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// packFile is one input file for a pack test.
type packFile struct {
	rel  string
	data []byte
}

// packTree writes files under a new temporary directory and returns their
// absolute paths in input order.
func packTree(t *testing.T, files []packFile) (string, []string) {
	t.Helper()
	dir := t.TempDir()
	var paths []string
	for _, f := range files {
		paths = append(paths, writeFile(t, dir, f.rel, f.data))
	}
	return dir, paths
}

// nulList joins paths as NUL-terminated records, as "find -print0" does.
func nulList(paths ...string) []byte {
	var b bytes.Buffer
	for _, p := range paths {
		b.WriteString(p)
		b.WriteByte(0)
	}
	return b.Bytes()
}

// packArgs are the arguments for a pack run with small volumes.
func packArgs(e *testS3, prefix string, extra ...string) []string {
	args := []string{"-bucket", e.Bucket, "-pack", "-run-prefix", prefix,
		"-part-size", "5MiB", "-volume-size", "12MiB"}
	return append(args, extra...)
}

// getManifest fetches and parses a run's manifest.
func getManifest(t *testing.T, e *testS3, prefix string) *packmanifest.Manifest {
	t.Helper()
	m, err := packmanifest.Read(bytes.NewReader(e.Get(t, prefix+packmanifest.FileName)))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// sampleFiles is a mix of sizes around the tar block and the 12MiB volume
// size used by packArgs, including a member too large to share a volume.
func sampleFiles() []packFile {
	mib := 1 << 20
	return []packFile{
		{"t/empty-1", nil},
		{"t/one-byte", []byte{42}},
		{"t/block", testData(tarBlock, 1)},
		{"t/block+1", testData(tarBlock+1, 2)},
		{"t/a/3mib", testData(3*mib, 3)},
		{"t/a/4mib", testData(4*mib, 4)},
		{"t/a/4mib-b", testData(4*mib+7, 5)},
		{"t/b/oversize-13mib", testData(13*mib, 6)},
		{"t/b/2mib", testData(2*mib, 7)},
		{"t/café/日本.bin", testData(1000, 8)},
		{"t/with space/and'quote", testData(10, 9)},
		{"t/empty-2", nil},
	}
}

func TestPackExtractRoundTrip(t *testing.T) {
	e := newTestS3(t)
	files := sampleFiles()
	_, paths := packTree(t, files)
	prefix := e.Key("run/")

	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-manifest", "json")...)
	if r.Code != exitOK {
		t.Fatalf("pack: exit %d\nstderr: %s", r.Code, r.Stderr)
	}

	m := getManifest(t, e, prefix)
	if m.Run.Members != len(files) || len(m.Members) != len(files) {
		t.Fatalf("manifest has %d members (run says %d), want %d",
			len(m.Members), m.Run.Members, len(files))
	}
	if len(m.Skipped) != 0 {
		t.Errorf("unexpected skips: %+v", m.Skipped)
	}

	want := map[string][]byte{}
	for i, f := range files {
		k, _ := testMemberKey(paths[i])
		want[k] = f.data
	}

	// members appear in input order
	for i, mem := range m.Members {
		k, _ := testMemberKey(paths[i])
		if mem.Key != k {
			t.Fatalf("member %d is %q, want %q (input order)", i, mem.Key, k)
		}
	}

	volumes := map[string][]byte{}
	for _, v := range m.Volumes {
		volumes[v.Key] = e.Get(t, v.Key)
		body := volumes[v.Key]

		if int64(len(body)) != v.Size {
			t.Errorf("%s: object is %d bytes, manifest says %d", v.Key, len(body), v.Size)
		}
		if sum := sha256.Sum256(body); hex.EncodeToString(sum[:]) != v.SHA256 {
			t.Errorf("%s: sha256 differs from the manifest", v.Key)
		}
		if v.Size > m.Run.VolumeSize && v.Members != 1 {
			t.Errorf("%s: %d bytes with %d members exceeds -volume-size %d",
				v.Key, v.Size, v.Members, m.Run.VolumeSize)
		}

		checkStandaloneTar(t, v.Key, body, m.Members, want)
	}

	for _, mem := range m.Members {
		data := want[mem.Key]

		// the offset points straight at the member's data
		body := volumes[mem.Volume]
		if got := body[mem.Offset : mem.Offset+mem.Size]; !bytes.Equal(got, data) {
			t.Errorf("%s: bytes at %s+%d differ", mem.Key, mem.Volume, mem.Offset)
		}
		if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != mem.SHA256 {
			t.Errorf("%s: manifest sha256 differs", mem.Key)
		}

		// and extract restores it
		out := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", prefix,
			"-member", mem.Key, "-o", out)
		if r.Code != exitOK {
			t.Fatalf("extract %s: exit %d\nstderr: %s", mem.Key, r.Code, r.Stderr)
		}
		got, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, data) {
			t.Errorf("%s: extracted bytes differ", mem.Key)
		}
		fi, _ := os.Stat(out)
		if mt, _ := time.Parse(time.RFC3339Nano, mem.MTime); !fi.ModTime().Equal(mt) {
			t.Errorf("%s: restored mtime %s, want %s", mem.Key, fi.ModTime(), mt)
		}
	}

	// the oversize member has a volume to itself
	for _, mem := range m.Members {
		if strings.HasSuffix(mem.Key, "oversize-13mib") {
			for _, v := range m.Volumes {
				if v.Key == mem.Volume && v.Members != 1 {
					t.Errorf("oversize member shares %s with %d others", v.Key, v.Members-1)
				}
			}
		}
	}

	if len(m.Volumes) < 3 {
		t.Errorf("only %d volumes; the test data should need at least 3", len(m.Volumes))
	}
}

// checkStandaloneTar reads a volume with archive/tar alone, and with GNU tar
// if it is installed, and checks every member it contains.
func checkStandaloneTar(t *testing.T, key string, body []byte, members []packmanifest.MemberRecord, want map[string][]byte) {
	t.Helper()

	byName := map[string]packmanifest.MemberRecord{}
	for _, m := range members {
		if m.Volume == key {
			byName[m.TarName] = m
		}
	}

	tr := tar.NewReader(bytes.NewReader(body))
	seen := 0
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("%s: archive/tar: %v", key, err)
		}
		m, ok := byName[hdr.Name]
		if !ok {
			t.Errorf("%s: unexpected member %q", key, hdr.Name)
			continue
		}
		if hdr.PAXRecords["S3UP.key"] != m.Key {
			t.Errorf("%s: %s has S3UP.key %q, want %q", key, hdr.Name, hdr.PAXRecords["S3UP.key"], m.Key)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(data, want[m.Key]) {
			t.Errorf("%s: %s data differs", key, hdr.Name)
		}
		seen++
	}
	if seen != len(byName) {
		t.Errorf("%s: archive/tar read %d members, manifest lists %d", key, seen, len(byName))
	}

	if gnutar, err := exec.LookPath("tar"); err == nil {
		dir := t.TempDir()
		p := filepath.Join(dir, "vol.tar")
		os.WriteFile(p, body, 0o644)
		// stdout only: GNU tar warns on stderr about PAX keywords it
		// does not know
		out, err := exec.Command(gnutar, "-tf", p).Output()
		if err != nil {
			t.Errorf("%s: %s -tf: %v\n%s", key, gnutar, err, out)
		} else if n := len(strings.Split(strings.TrimSpace(string(out)), "\n")); seen > 0 && n != seen {
			t.Errorf("%s: tar -tf listed %d members, want %d", key, n, seen)
		}
		xdir := filepath.Join(dir, "x")
		os.Mkdir(xdir, 0o755)
		if out, err := exec.Command(gnutar, "-xf", p, "-C", xdir).CombinedOutput(); err != nil {
			t.Errorf("%s: tar -xf: %v\n%s", key, err, out)
		}
	}
}

// Volume assignment depends only on the input, not on concurrency.
func TestPackDeterministic(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, sampleFiles())

	type placement struct {
		volume  string
		offset  int64
		tarName string
		sha     string
	}
	runs := map[string]map[string]placement{}

	for _, co := range []string{"1", "4"} {
		prefix := e.Key("run-co" + co + "/")
		r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-concurrent-objects", co)...)
		if r.Code != exitOK {
			t.Fatalf("-concurrent-objects %s: exit %d\nstderr: %s", co, r.Code, r.Stderr)
		}
		got := map[string]placement{}
		for _, m := range getManifest(t, e, prefix).Members {
			got[m.Key] = placement{strings.TrimPrefix(m.Volume, prefix), m.Offset, m.TarName, m.SHA256}
		}
		runs[co] = got
	}

	if fmt.Sprint(runs["1"]) != fmt.Sprint(runs["4"]) {
		t.Errorf("placements differ between -concurrent-objects 1 and 4:\n%v\n%v", runs["1"], runs["4"])
	}
}

func TestPackRefusesNonEmptyPrefix(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"f", []byte("x")}})
	prefix := e.Key("run/")

	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("first run: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	before := e.List(t)

	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
	if r.Code != exitFailure {
		t.Errorf("second run into the same prefix: exit %d, want %d", r.Code, exitFailure)
	}
	if after := e.List(t); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Errorf("objects changed:\nbefore %v\nafter  %v", before, after)
	}
}

// A failed volume leaves no manifest and no incomplete uploads.
func TestPackVolumeFailureWritesNoManifest(t *testing.T) {
	for _, co := range []string{"1", "4"} {
		t.Run("concurrent-objects-"+co, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpUploadPart && strings.HasSuffix(r.Key, "vol_000002.tar") {
					return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
				}
				if r.Op == s3fake.OpPutObject && strings.HasSuffix(r.Key, "vol_000002.tar") {
					return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
				}
				return nil
			}

			_, paths := packTree(t, sampleFiles())
			prefix := e.Key("run/")
			r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-concurrent-objects", co)...)
			if r.Code != exitFailure {
				t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
			}
			if e.Exists(t, prefix+packmanifest.FileName) {
				t.Error("a manifest was written for a failed run")
			}
			if n := f.PendingUploads(); n != 0 {
				t.Errorf("%d incomplete uploads left", n)
			}
			if !strings.Contains(r.Stderr, "incomplete") {
				t.Errorf("stderr does not say the run is incomplete:\n%s", r.Stderr)
			}
		})
	}
}

// A volume whose upload fails while its builder is still writing must report
// why it failed.  Closing the builder's pipe is how the failure is passed on,
// so the resulting errPackStopped must not displace the real cause: without
// it the run logs an abort and "incomplete" and never says what went wrong.
func TestPackVolumeFailureReportsCause(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && r.PartNumber == 1 {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	}

	// one member spanning several parts, so the builder is still feeding
	// the pipe when the first part fails
	_, paths := packTree(t, []packFile{{"big", testData(13<<20, 1)}})
	prefix := e.Key("run/")
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)

	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "AccessDenied") {
		t.Errorf("stderr never names the cause of the failure:\n%s", r.Stderr)
	}
}

func TestPackCancelWritesNoManifest(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && strings.HasSuffix(r.Key, "vol_000002.tar") {
			cancel()
			return &s3fake.FaultAction{Delay: 100 * time.Millisecond}
		}
		return nil
	}

	r := runCLIContext(t, ctx, e, nulList(paths...), packArgs(e, prefix)...)
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d", r.Code, exitFailure)
	}
	if e.Exists(t, prefix+packmanifest.FileName) {
		t.Error("a manifest was written for a canceled run")
	}
	if n := f.PendingUploads(); n != 0 {
		t.Errorf("%d incomplete uploads left", n)
	}
}

// An interrupt must end a read that is blocked on the volume builder straight
// away.  The uploader checks for cancellation only between parts, so without
// this the run stays unresponsive for as long as spooling a whole -part-size
// takes: minutes at the 5GiB default.
func TestStopReaderOnCancelUnblocksRead(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	defer stopReaderOnCancel(ctx, pr)()

	read := make(chan error, 1)
	go func() {
		_, err := pr.Read(make([]byte, 1))
		read <- err
	}()

	// nothing has been written, so the read blocks
	select {
	case err := <-read:
		t.Fatalf("read returned %v before the context was canceled", err)
	case <-time.After(50 * time.Millisecond):
	}

	cancel(errPackStopped)
	select {
	case err := <-read:
		if err == nil {
			t.Error("read succeeded after cancellation")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("read still blocked after the context was canceled")
	}

	// the builder learns why it was stopped
	if _, err := pw.Write([]byte{1}); !errors.Is(err, errPackStopped) {
		t.Errorf("write after cancellation = %v, want %v", err, errPackStopped)
	}
}

// Cancelling while a single member is being copied is the shape that holds an
// interrupt longest, because buildVolume checks the context only between
// members and so never re-checks it within one.
func TestPackCancelDuringOneMember(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// one member spanning several parts, canceled as its data starts
	_, paths := packTree(t, []packFile{{"big", testData(13<<20, 1)}})
	afterMemberHeader = func(string) { cancel() }
	t.Cleanup(func() { afterMemberHeader = func(string) {} })

	prefix := e.Key("run/")
	r := runCLIContext(t, ctx, e, nulList(paths...), packArgs(e, prefix)...)

	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if e.Exists(t, prefix+packmanifest.FileName) {
		t.Error("a manifest was written for a canceled run")
	}
	if n := f.PendingUploads(); n != 0 {
		t.Errorf("%d incomplete uploads left", n)
	}
	// a canceled run reports only that it stopped: the closed pipe it
	// works through is not an error the operator can act on
	if strings.Contains(r.Stderr, "closed pipe") {
		t.Errorf("stderr reports pipe mechanics rather than the cancellation:\n%s", r.Stderr)
	}
}

func TestPackSkips(t *testing.T) {
	e := newTestS3(t)
	dir, paths := packTree(t, []packFile{{"ok", []byte("fine")}})
	missing := filepath.Join(dir, "missing")
	sub := filepath.Join(dir, "subdir")
	os.Mkdir(sub, 0o755)
	link := filepath.Join(dir, "link")
	os.Symlink(paths[0], link)

	prefix := e.Key("run/")
	// "." is a directory with no name of its own to give a member
	r := runCLI(t, e, nulList(paths[0], missing, sub, link, "."), packArgs(e, prefix)...)
	if r.Code != exitOK {
		t.Fatalf("missing and non-regular inputs should not fail the run: exit %d\nstderr: %s", r.Code, r.Stderr)
	}

	m := getManifest(t, e, prefix)
	reasons := map[string]string{}
	for _, s := range m.Skipped {
		reasons[s.Path] = s.Reason
	}
	for path, want := range map[string]string{missing: packmanifest.SkipMissing, ".": packmanifest.SkipNotRegular} {
		if reasons[path] != want {
			t.Errorf("%s: skip reason %q, want %q", path, reasons[path], want)
		}
	}
	// the directory and the link are members, as headers
	kinds := map[string]string{}
	for _, mr := range m.Members {
		kinds["/"+mr.Name()] = mr.Kind
	}
	if len(m.Members) != 3 || kinds[sub] != packmanifest.KindDir || kinds[link] != packmanifest.KindSymlink {
		t.Errorf("members %v, want the file, the directory and the link", kinds)
	}
}

func TestPackUnreadableFailsButKeepsManifest(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a mode 000 file")
	}
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"ok", []byte("fine")}, {"secret", []byte("x")}})
	os.Chmod(paths[1], 0)
	t.Cleanup(func() { os.Chmod(paths[1], 0o644) })

	prefix := e.Key("run/")
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d", r.Code, exitFailure)
	}
	m := getManifest(t, e, prefix)
	if len(m.Skipped) != 1 || m.Skipped[0].Reason != packmanifest.SkipError {
		t.Errorf("skipped = %+v, want one %q record", m.Skipped, packmanifest.SkipError)
	}
	if len(m.Members) != 1 {
		t.Errorf("%d members, want the readable one", len(m.Members))
	}
}

// TestPackSaysHowItEnded checks the closing log line, which s3up-slurm
// status reads from a task's log once sacct has forgotten the task: a
// clean run says it is complete without -verbose, and one that skipped
// unreadable inputs says that instead.
func TestPackSaysHowItEnded(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"a", []byte("one")}, {"b", []byte("two")}})
	prefix := e.Key("clean/")
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	want := "pack run " + e.Bucket + "/" + prefix + " complete: 1 volumes, 2 members, 0 skipped, 0 tombstones"
	if !strings.Contains(r.Stderr, want) {
		t.Errorf("stderr lacks %q:\n%s", want, r.Stderr)
	}

	if os.Geteuid() == 0 {
		t.Skip("root can read a mode 000 file")
	}
	os.Chmod(paths[1], 0)
	t.Cleanup(func() { os.Chmod(paths[1], 0o644) })
	prefix = e.Key("skipped/")
	r = runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
	if r.Code != exitFailure {
		t.Fatalf("exit %d, want %d", r.Code, exitFailure)
	}
	want = "pack run " + e.Bucket + "/" + prefix + " is complete, but some inputs could not be read: " +
		"1 volumes, 1 members, 1 skipped (1 error), 0 tombstones"
	if !strings.Contains(r.Stderr, want) || strings.Contains(r.Stderr, " complete: ") {
		t.Errorf("stderr lacks %q, or has the clean line:\n%s", want, r.Stderr)
	}

	// -skipped-ok: the same run and line, but success, for a caller
	// that will patch the run
	prefix = e.Key("skipped-ok/")
	r = runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-skipped-ok")...)
	if r.Code != exitOK {
		t.Fatalf("-skipped-ok: exit %d, want %d\nstderr: %s", r.Code, exitOK, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "is complete, but some inputs could not be read") {
		t.Errorf("-skipped-ok hid the skipped inputs:\n%s", r.Stderr)
	}
}

// The skipped count is broken down by reason, so a reader of the log can
// tell a deleted file from one it could not read.
func TestPackSkipReasonsInClosingLine(t *testing.T) {
	e := newTestS3(t)
	dir, paths := packTree(t, []packFile{{"ok", []byte("fine")}})
	prefix := e.Key("run/")
	r := runCLI(t, e, nulList(paths[0], filepath.Join(dir, "gone-1"), ".", filepath.Join(dir, "gone-2")),
		packArgs(e, prefix)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	want := " complete: 1 volumes, 1 members, 3 skipped (2 missing, 1 not-regular), 0 tombstones"
	if !strings.Contains(r.Stderr, want) {
		t.Errorf("stderr lacks %q:\n%s", want, r.Stderr)
	}
}

// A file changed between planning and packing is skipped; one changed while
// its data is being copied fails the run.
func TestPackChangedFiles(t *testing.T) {
	t.Run("before-copy", func(t *testing.T) {
		e := newTestS3(t)
		_, paths := packTree(t, []packFile{{"a", []byte("aaaa")}, {"b", []byte("bbbb")}})

		// touch b as soon as a's header is written, which is after
		// planning and before b is opened
		afterMemberHeader = func(p string) {
			if p == paths[0] {
				later := time.Now().Add(time.Hour)
				os.Chtimes(paths[1], later, later)
			}
		}
		t.Cleanup(func() { afterMemberHeader = func(string) {} })

		prefix := e.Key("run/")
		r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
		if r.Code != exitOK {
			t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
		}
		m := getManifest(t, e, prefix)
		if len(m.Members) != 1 || len(m.Skipped) != 1 || m.Skipped[0].Reason != packmanifest.SkipChanged {
			t.Errorf("members %d, skipped %+v; want b skipped as changed", len(m.Members), m.Skipped)
		}
	})

	t.Run("during-copy", func(t *testing.T) {
		e := newTestS3(t)
		_, paths := packTree(t, []packFile{{"a", testData(100000, 1)}})

		afterMemberHeader = func(p string) {
			fh, _ := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
			fh.Write([]byte("more"))
			fh.Close()
		}
		t.Cleanup(func() { afterMemberHeader = func(string) {} })

		prefix := e.Key("run/")
		r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...)
		if r.Code != exitFailure {
			t.Errorf("exit %d, want %d", r.Code, exitFailure)
		}
		if e.Exists(t, prefix+packmanifest.FileName) {
			t.Error("a manifest was written although a member changed mid-copy")
		}
	})
}

func TestPackTombstones(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"f", []byte("x")}})
	dir := t.TempDir()

	good := writeFile(t, dir, "good.jsonl", []byte(
		`{"key":"tables/t1/old.parquet","deleted":"2026-12-13T18:30:02Z"}`+"\n\n"+
			`{"key":"tables/t1/older.parquet","deleted":"2026-12-12T01:02:03.5Z"}`+"\n"))
	prefix := e.Key("run/")
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-tombstones", good)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Tombstones) != 2 || m.Tombstones[0].Key != "tables/t1/old.parquet" {
		t.Errorf("tombstones = %+v", m.Tombstones)
	}

	for name, body := range map[string]string{
		"bad-json.jsonl": `{"key":`,
		"no-key.jsonl":   `{"deleted":"2026-12-13T18:30:02Z"}`,
		"bad-time.jsonl": `{"key":"k","deleted":"yesterday"}`,
	} {
		p := writeFile(t, dir, name, []byte(body))
		prefix := e.Key("bad-" + name + "/")
		r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-tombstones", p)...)
		if r.Code != exitFailure {
			t.Errorf("%s: exit %d, want %d", name, r.Code, exitFailure)
		}
		for _, k := range e.List(t) {
			if strings.HasPrefix(k, prefix) {
				t.Errorf("%s: %s was uploaded before the tombstones were validated", name, k)
			}
		}
	}
}

// A run with no inputs still records its tombstones, which is how deletions
// are recorded in a manifest of their own.
func TestPackEmptyInput(t *testing.T) {
	e := newTestS3(t)
	prefix := e.Key("run/")
	tombs := writeFile(t, t.TempDir(), "deleted.jsonl", []byte(
		`{"key":"tables/t1/old.parquet","deleted":"2026-12-13T18:30:02Z"}`+"\n"))
	r := runCLI(t, e, nil, packArgs(e, prefix, "-tombstones", tombs)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if m.Run.Volumes != 0 || len(m.Members) != 0 {
		t.Errorf("empty run has %d volumes, %d members", m.Run.Volumes, len(m.Members))
	}
	if len(m.Tombstones) != 1 || m.Run.Tombstones != 1 || m.Tombstones[0].Key != "tables/t1/old.parquet" {
		t.Errorf("tombstones %+v, run record counts %d", m.Tombstones, m.Run.Tombstones)
	}
	keys := e.List(t)
	sort.Strings(keys)
	if len(keys) != 1 || keys[0] != prefix+packmanifest.FileName {
		t.Errorf("objects = %v, want only the manifest", keys)
	}
}

func TestPackUsageErrors(t *testing.T) {
	for _, args := range [][]string{
		{"-bucket", "b", "-pack"},                                   // no prefix
		{"-bucket", "b", "-pack", "-run-prefix", "noslash"},         // prefix without '/'
		{"-bucket", "b", "-pack", "-run-prefix", "p/", "-key", "k"}, // -key
		{"-bucket", "b", "-pack", "-run-prefix", "p/", "somefile"},  // globs
		{"-bucket", "b", "-pack", "-run-prefix", "p/", "-input-format", "lines"},
		{"-bucket", "b", "-pack", "-run-prefix", "p/", "-volume-size", "1MiB"}, // < part
		{"-bucket", "b", "-pack", "-run-prefix", "p/", "-part-size", "5MiB",
			"-volume-size", "1TiB", "-max-part-id", "100"}, // too many parts
		{"-bucket", "b", "-pack", "-extract", "-run-prefix", "p/"},
		{"-bucket", "b", "-extract", "-run-prefix", "p/"},              // no -member/-o
		{"-bucket", "b", "-run-prefix", "p/"},                          // no mode
		{"-bucket", "b", "-pack", "-run-prefix", "p/", "-member", "m"}, // extract flag
		{"-bucket", "b", "-skipped-ok", "somefile"},                    // pack flag, upload
		{"-bucket", "b", "-extract", "-run-prefix", "p/", "-verify-only", "-skipped-ok"},
	} {
		r := runCLI(t, nil, nil, args...)
		if r.Code != exitUsage {
			t.Errorf("%q: exit %d, want %d\nstderr: %s", args, r.Code, exitUsage, r.Stderr)
		}
	}
}

func TestExtractFailures(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"f", testData(5000, 1)}})
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("pack: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	member := m.Members[0]

	extract := func(prefix, key, out string, extra ...string) cliResult {
		args := append([]string{"-bucket", e.Bucket, "-extract", "-run-prefix", prefix,
			"-member", key, "-o", out}, extra...)
		return runCLI(t, e, nil, args...)
	}

	t.Run("existing-output", func(t *testing.T) {
		out := writeFile(t, t.TempDir(), "keep", []byte("precious"))
		if r := extract(prefix, member.Key, out); r.Code != exitFailure {
			t.Errorf("exit %d, want %d", r.Code, exitFailure)
		}
		if b, _ := os.ReadFile(out); string(b) != "precious" {
			t.Error("an existing file was replaced")
		}
	})

	t.Run("unknown-member", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "x")
		if r := extract(prefix, "no/such/key", out); r.Code != exitFailure {
			t.Errorf("exit %d, want %d", r.Code, exitFailure)
		}
	})

	t.Run("incomplete-run", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "x")
		if r := extract(e.Key("never-ran/"), member.Key, out); r.Code != exitFailure {
			t.Errorf("exit %d, want %d", r.Code, exitFailure)
		}
	})

	t.Run("volume-file", func(t *testing.T) {
		vol := writeFile(t, t.TempDir(), "staged.tar", e.Get(t, member.Volume))
		out := filepath.Join(t.TempDir(), "x")
		if r := extract(prefix, member.Key, out, "-volume-file", vol); r.Code != exitOK {
			t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
		}
		if got, _ := os.ReadFile(out); !bytes.Equal(got, testData(5000, 1)) {
			t.Error("restored bytes differ")
		}
	})

	t.Run("corrupt-volume-file", func(t *testing.T) {
		body := e.Get(t, member.Volume)
		body[member.Offset+10] ^= 0xff
		vol := writeFile(t, t.TempDir(), "staged.tar", body)
		out := filepath.Join(t.TempDir(), "x")
		if r := extract(prefix, member.Key, out, "-volume-file", vol); r.Code != exitFailure {
			t.Errorf("exit %d, want %d", r.Code, exitFailure)
		}
		if _, err := os.Stat(out); err == nil {
			t.Error("a corrupt member was written to -o")
		}
		if left, _ := filepath.Glob(filepath.Join(filepath.Dir(out), ".s3up-extract-*")); len(left) != 0 {
			t.Errorf("temporary files left: %v", left)
		}
	})

	t.Run("corrupt-volume-object", func(t *testing.T) {
		f := e.requireFake(t)
		body := e.Get(t, member.Volume)
		body[member.Offset+10] ^= 0xff
		f.PutRaw(e.Bucket, member.Volume, body)
		out := filepath.Join(t.TempDir(), "x")
		if r := extract(prefix, member.Key, out); r.Code != exitFailure {
			t.Errorf("exit %d, want %d", r.Code, exitFailure)
		}
		if _, err := os.Stat(out); err == nil {
			t.Error("a corrupt member was written to -o")
		}
	})
}

func TestTarNamer(t *testing.T) {
	n := newTarNamer()
	tests := []struct{ key, want string }{
		{"a", "m/a"},
		{"a/b", "m/a~s3up1/b"}, // a is a file, so the directory is renamed
		{"a/c", "m/a~s3up1/c"}, // and reused for the next key under a/
		{"x/y", "m/x/y"},       // x is now a directory
		{"x", "m/x~s3up1"},     // so the file is renamed
		{"../up", "m/~s3up-dotdot/up"},
		{"./here", "m/~s3up-dot/here"},
		{"a//b", "m/a~s3up1/~s3up-empty/b"},
		{"~s3up-dotdot/up", "m/~s3up-dotdot/up~s3up1"}, // a name sanitizing made
		{"a", "m/a~s3up2"},                             // a name already given
	}
	for _, tst := range tests {
		if got := n.Name(tst.key); got != tst.want {
			t.Errorf("Name(%q) = %q, want %q", tst.key, got, tst.want)
		}
	}
}

// A directory member's tar name ends in '/'.  It may be a directory that
// earlier names already imply, but not a file, and a later file may not
// take a directory's name.
func TestTarNamerDirectories(t *testing.T) {
	n := newTarNamer()
	tests := []struct {
		key  string
		dir  bool
		want string
	}{
		{"d", true, "m/d/"},
		{"d/f", false, "m/d/f"},       // under the directory
		{"d", false, "m/d~s3up1"},     // a file may not be the directory
		{"x/y", false, "m/x/y"},       // x is implied
		{"x", true, "m/x/"},           // and may be given as a directory
		{"f", false, "m/f"},           // a file
		{"f", true, "m/f~s3up1/"},     // that a directory may not be
		{"f/g", false, "m/f~s3up1/g"}, // whose renamed directory is reused
		{"../up", true, "m/~s3up-dotdot/up/"},
		{"h", false, "m/h"},           // a file
		{"h/i", false, "m/h~s3up1/i"}, // so its directory is renamed
		{"h", true, "m/h~s3up1/"},     // and the directory member joins it
	}
	for _, tst := range tests {
		name := n.Name
		if tst.dir {
			name = n.Dir
		}
		if got := name(tst.key); got != tst.want {
			t.Errorf("%q (dir %v) = %q, want %q", tst.key, tst.dir, got, tst.want)
		}
	}
}

func TestTarNamerLongComponents(t *testing.T) {
	n := newTarNamer()
	long := strings.Repeat("\u00e9", 200) // 400 bytes, two to a character
	a, b := n.Name(long+"/a"), n.Name(long+"/b")
	if a != strings.TrimSuffix(b, "b")+"a" {
		t.Errorf("one long directory shortened two ways: %q and %q", a, b)
	}
	dir := strings.Split(strings.TrimPrefix(a, tarNamePrefix), "/")[0]
	if len(dir) > maxComponent || !utf8.ValidString(dir) || !strings.HasPrefix(long, dir[:100]) {
		t.Errorf("shortened to %d bytes, valid %v: %q", len(dir), utf8.ValidString(dir), dir)
	}
	sum := sha256.Sum256([]byte(long))
	if tail := "~s3up-" + hex.EncodeToString(sum[:8]); !strings.HasSuffix(dir, tail) {
		t.Errorf("shortened to %q, want it to end in %q, as FORMAT.md says", dir, tail)
	}
	// another volume shortens it the same way
	if again := newTarNamer().Name(long + "/a"); again != a {
		t.Errorf("not deterministic: %q then %q", a, again)
	}
	// two long components that share their first 255 bytes stay apart
	if n.Name(long+"x/a") == a {
		t.Error("two long components shortened to one")
	}
	// a 255-byte file name that must be renamed still fits
	edge := strings.Repeat("y", maxComponent)
	n.Name(edge)
	renamed := strings.TrimPrefix(n.Name(edge), tarNamePrefix)
	if len(renamed) > maxComponent || !strings.HasSuffix(renamed, "~s3up1") {
		t.Errorf("renamed 255-byte name: %d bytes, %q", len(renamed), renamed)
	}
}

// FuzzTarNamer checks that names are always safe to extract and never both a
// file and a directory within a volume.
func FuzzTarNamer(f *testing.F) {
	f.Add("a\na/b\na/b/c\na/b\nx/../y\n./z\n//w")
	f.Add("a/b\na\na/b~s3up1\na~s3up1\na~s3up1/q")
	f.Add(strings.Repeat("x", 300) + "\n" + strings.Repeat("x", 300) + "\n" +
		strings.Repeat("x", 254) + "/y\n" + strings.Repeat("x", 254))
	f.Fuzz(func(t *testing.T, keys string) {
		n := newTarNamer()
		files := map[string]bool{}
		for _, key := range strings.Split(keys, "\n") {
			name := n.Name(key)
			if !strings.HasPrefix(name, tarNamePrefix) {
				t.Fatalf("Name(%q) = %q lacks the %q prefix", key, name, tarNamePrefix)
			}
			for _, c := range strings.Split(strings.TrimPrefix(name, tarNamePrefix), "/") {
				if c == "" || c == "." || c == ".." {
					t.Fatalf("Name(%q) = %q has an unsafe component", key, name)
				}
				if len(c) > maxComponent {
					t.Fatalf("Name(%q) = %q has a component of %d bytes", key, name, len(c))
				}
			}
			if files[name] {
				t.Fatalf("Name(%q) = %q was already given", key, name)
			}
			files[name] = true
		}
		for name := range files {
			for p := name; ; {
				i := strings.LastIndex(p, "/")
				if i <= len(tarNamePrefix)-1 {
					break
				}
				p = p[:i]
				if files[p] {
					t.Fatalf("%q is a file and a directory of %q", p, name)
				}
			}
		}
	})
}

// FuzzReadPackManifest checks that arbitrary input never panics the reader.
func FuzzReadPackManifest(f *testing.F) {
	f.Add([]byte(`{"type":"run","format":1}` + "\n" + `{"type":"member","key":"k"}`))
	f.Add([]byte(`{"type":"bogus"}`))
	f.Fuzz(func(t *testing.T, body []byte) {
		var gz bytes.Buffer
		w := gzip.NewWriter(&gz)
		w.Write(body)
		w.Close()
		packmanifest.Read(&gz)
	})
}

// syncBuffer is one buffer that several writers share, as standard output
// and standard error share a Slurm task's log file.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// With -manifest json and both streams in one file, the closing line
// starts a line of its own after the listing has closed, rather than
// being glued to its last object.
func TestPackClosingLineAfterManifestListing(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"a", []byte("one")}, {"b", []byte("two")}})
	e.SetEnv(t)

	var out syncBuffer
	prefix := e.Key("shared-log/")
	code := run(context.Background(), context.Background(),
		packArgs(e, prefix, "-manifest", "json"), bytes.NewReader(nulList(paths...)), &out, &out)
	if code != exitOK {
		t.Fatalf("exit %d\n%s", code, out.b.String())
	}
	log := out.b.String()
	closing := regexp.MustCompile(`(?m)^\d{4}/\d\d/\d\d \d\d:\d\d:\d\d pack run \S+ complete: `)
	loc := closing.FindStringIndex(log)
	if loc == nil {
		t.Fatalf("the closing line does not start a line of its own:\n%s", log)
	}
	if listing := log[:loc[0]]; !strings.HasSuffix(strings.TrimSpace(listing), "]") {
		t.Errorf("the closing line came before the listing closed:\n%s", log)
	}
}

// testMemberKey is the key a path that needs no disambiguating gets.
func testMemberKey(path string) (string, error) {
	name, err := memberName(path)
	if err != nil {
		return "", err
	}
	return memberLabel(name)
}
