package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

const testRunID = "job/shard-001"

// failVolume makes every write of the named volume fail.
func failVolume(f *s3fake.Server, name string) {
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if (r.Op == s3fake.OpUploadPart || r.Op == s3fake.OpPutObject || r.Op == s3fake.OpCreateMultipartUpload) &&
			strings.HasSuffix(r.Key, "/"+name) {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	})
}

// listDir names the files in dir.
func listDir(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// snapshot reads every object under prefix and every file in dir.
func snapshot(t *testing.T, e *testS3, prefix, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, k := range e.List(t) {
		if strings.HasPrefix(k, prefix) {
			out["s3:"+k] = string(e.Get(t, k))
		}
	}
	for _, n := range listDir(t, dir) {
		b, err := os.ReadFile(filepath.Join(dir, n))
		if err != nil {
			t.Fatal(err)
		}
		out["journal:"+n] = string(b)
	}
	return out
}

// sameSnapshot reports what differs between two snapshots.
func sameSnapshot(t *testing.T, before, after map[string]string) {
	t.Helper()
	for k, v := range before {
		if w, ok := after[k]; !ok {
			t.Errorf("%s is gone", k)
		} else if w != v {
			t.Errorf("%s changed", k)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			t.Errorf("%s appeared", k)
		}
	}
}

// interrupted packs sampleFiles into prefix, journalling to a new
// directory, with volume 3 failing, and returns the paths, the journal and
// the volumes the attempt left.
func interrupted(t *testing.T, e *testS3, prefix string, extra ...string) ([]string, string, map[string][]byte) {
	t.Helper()
	f := e.requireFake(t)
	failVolume(f, "vol_000003.tar")
	_, paths := packTree(t, sampleFiles())
	journal := filepath.Join(t.TempDir(), "journal")
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix,
		append([]string{"-run-id", testRunID, "-journal", journal}, extra...)...)...)
	if r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "-resume with the same -run-prefix and -journal keeps the volumes that finished") {
		t.Errorf("the incomplete line does not mention -resume:\n%s", r.Stderr)
	}
	f.SetFault(nil)
	left := map[string][]byte{}
	for _, k := range e.List(t) {
		if strings.HasPrefix(k, prefix) {
			left[k] = e.Get(t, k)
		}
	}
	return paths, journal, left
}

// extractAll extracts every input through the run and compares it.
func extractAll(t *testing.T, e *testS3, prefix string, paths []string) {
	t.Helper()
	for _, p := range paths {
		want, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		out := filepath.Join(t.TempDir(), "out")
		key, _ := testMemberKey(p)
		r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", prefix, "-member", key, "-o", out)
		if r.Code != exitOK {
			t.Errorf("extract %s: exit %d\n%s", key, r.Code, r.Stderr)
			continue
		}
		if got, _ := os.ReadFile(out); !bytes.Equal(got, want) {
			t.Errorf("extract %s returned other bytes", key)
		}
	}
}

// checkWhole checks a finished run: every input once, volumes in order,
// each volume record able to identify its object, and every member
// extracts.
func checkWhole(t *testing.T, e *testS3, prefix string, paths []string, resumed int) {
	t.Helper()
	m := getManifest(t, e, prefix)
	if m.Run.ResumedVolumes != resumed || m.Run.RunID != testRunID {
		t.Errorf("run record: %+v, want %d resumed volumes", m.Run, resumed)
	}
	if m.Run.Members != len(paths) || len(m.Members) != len(paths) || m.Run.Volumes != len(m.Volumes) {
		t.Errorf("run record %+v with %d members, %d volumes, for %d inputs",
			m.Run, len(m.Members), len(m.Volumes), len(paths))
	}
	seen := map[string]bool{}
	for _, mr := range m.Members {
		if seen[mr.Key] {
			t.Errorf("%s is a member twice", mr.Key)
		}
		seen[mr.Key] = true
	}
	var vols []string
	for _, v := range m.Volumes {
		vols = append(vols, v.Key)
		if v.ChecksumAlgorithm != "SHA256" || v.Checksum == "" || v.ETag == "" {
			t.Errorf("volume record %+v does not identify its object", v)
		}
	}
	if !sort.StringsAreSorted(vols) {
		t.Errorf("volumes out of order: %v", vols)
	}
	extractAll(t, e, prefix, paths)
	if r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-verify-only", "-run-prefix", prefix); r.Code != exitOK {
		t.Errorf("verify: exit %d\n%s", r.Code, r.Stderr)
	}
}

// A run that failed partway is resumed in place: the volumes it finished
// are kept, not sent again, and the finished run is whole.
func TestPackResume(t *testing.T) {
	for _, tc := range []struct {
		name, co  string
		composite bool
		etagOnly  bool // the server reports no checksum for kept volumes
	}{
		{"concurrent-objects-1", "1", false, false},
		{"concurrent-objects-4", "4", false, false},
		{"composite-suffix", "1", true, false},
		{"etag-only", "1", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			if tc.composite {
				e.requireFake(t).CompositeSuffix = true
			}
			prefix := e.Key("run/")
			paths, journal, left := interrupted(t, e, prefix, "-concurrent-objects", tc.co)

			var kept []string
			for k := range left {
				kept = append(kept, k)
				if !volumeNameRe.MatchString(strings.TrimPrefix(k, prefix)) {
					t.Errorf("the attempt left %s, which is not a volume", k)
				}
				if _, err := os.Stat(filepath.Join(journal, filepath.Base(k)+packmanifest.JournalSuffix)); err != nil {
					t.Errorf("%s has no journal record: %v", k, err)
				}
			}
			if tc.co == "1" && len(kept) != 2 {
				t.Fatalf("the first attempt left %v, want volumes 1 and 2", kept)
			}

			// any write to a kept volume during the resume fails it
			f := e.requireFake(t)
			f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
				if left[r.Key] != nil && (r.Op == s3fake.OpPutObject || r.Op == s3fake.OpCreateMultipartUpload) {
					return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
				}
				if tc.etagOnly && left[r.Key] != nil && r.Op == s3fake.OpGetObjectAttributes {
					return &s3fake.FaultAction{OmitChecksum: true}
				}
				return nil
			})
			r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-resume", "-run-id", testRunID,
				"-journal", journal, "-concurrent-objects", tc.co)...)
			if r.Code != exitOK {
				t.Fatalf("resume: exit %d\nstderr: %s", r.Code, r.Stderr)
			}
			f.SetFault(nil)
			if len(kept) > 0 && !strings.Contains(r.Stderr, "-resume: keeping "+plural(len(kept), "volume")+" holding ") {
				t.Errorf("resume does not say what it kept:\n%s", r.Stderr)
			}
			for k, b := range left {
				if !bytes.Equal(e.Get(t, k), b) {
					t.Errorf("%s changed", k)
				}
			}
			checkWhole(t, e, prefix, paths, len(kept))

			// the journal records every volume of the run as the
			// manifest does
			for _, v := range getManifest(t, e, prefix).Volumes {
				rec, err := readRecord(filepath.Join(journal, filepath.Base(v.Key)+packmanifest.JournalSuffix))
				if err != nil {
					t.Errorf("%s: %v", v.Key, err)
				} else if len(rec.Volumes) != 1 || rec.Volumes[0] != v {
					t.Errorf("%s: the journal records %+v, the manifest %+v", v.Key, rec.Volumes, v)
				}
			}
		})
	}
}

// Volumes that fit in one part are committed by a single PutObject, whose
// ETag is the plain MD5; -resume matches them by it when the server
// reports no checksum.
func TestPackResumeSinglePartETag(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	mib := 1 << 20
	_, paths := packTree(t, []packFile{{"a", testData(3*mib, 1)}, {"b", testData(3*mib, 2)}, {"c", testData(3*mib, 3)}})
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := []string{"-bucket", e.Bucket, "-pack", "-run-prefix", prefix, "-part-size", "5MiB", "-volume-size", "5MiB",
		"-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1"}
	failVolume(f, "vol_000003.tar")
	if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObjectAttributes && !strings.HasSuffix(r.Key, "vol_000003.tar") {
			return &s3fake.FaultAction{OmitChecksum: true}
		}
		return nil
	})
	r := runCLI(t, e, nulList(paths...), append(args, "-resume")...)
	if r.Code != exitOK || !strings.Contains(r.Stderr, "-resume: keeping 2 volumes holding 2 members") {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	f.SetFault(nil)
	extractAll(t, e, prefix, paths)
}

// A volume the server committed while the client never heard that it had
// is kept: its record was written before the commit.
func TestPackResumeCommitUnheard(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpCompleteMultipartUpload && strings.HasSuffix(r.Key, "/vol_000001.tar") && r.Attempt == 1 {
			return &s3fake.FaultAction{DropAfter: true}
		}
		return nil
	})
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1")
	if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	f.SetFault(nil)
	if !e.Exists(t, prefix+"vol_000001.tar") {
		t.Fatal("the server did not commit vol_000001.tar, so this tests nothing")
	}
	if e.Exists(t, prefix+packmanifest.FileName) {
		t.Fatal("a manifest was written")
	}

	r := runCLI(t, e, nulList(paths...), append(args, "-resume")...)
	if r.Code != exitOK || !strings.Contains(r.Stderr, "-resume: keeping 1 volume holding ") {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	checkWhole(t, e, prefix, paths, 1)
}

// A record whose volume was never committed is ignored, and its volume is
// packed again.
func TestPackResumeUncommitted(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpCompleteMultipartUpload && strings.HasSuffix(r.Key, "/vol_000002.tar") {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	})
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1")
	if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	f.SetFault(nil)
	if e.Exists(t, prefix+"vol_000002.tar") {
		t.Fatal("vol_000002.tar was committed")
	}
	// the upload whose commit failed is described too, and left in place
	if fmt.Sprint(listDir(t, journal)) != "[vol_000001.tar.jsonl.gz vol_000002.tar.jsonl.gz vol_000002.tar.upload.jsonl]" {
		t.Fatalf("journal: %v", listDir(t, journal))
	}
	if n := f.PendingUploads(); n != 1 {
		t.Fatalf("%d uploads left in place, want 1", n)
	}

	r := runCLI(t, e, nulList(paths...), append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	for _, want := range []string{
		"-resume: keeping 1 volume holding ",
		"-resume: ignoring 1 record in -journal " + journal + ", whose volumes were never committed: vol_000002.tar.jsonl.gz",
		"vol_000002.tar from byte 10485760, after the 2 parts an earlier attempt sent",
	} {
		if !strings.Contains(r.Stderr, want) {
			t.Errorf("stderr lacks %q:\n%s", want, r.Stderr)
		}
	}
	checkWhole(t, e, prefix, paths, 1)
	if n := f.PendingUploads(); n != 0 {
		t.Errorf("%d uploads left in place after the run finished", n)
	}
	if got := listDir(t, journal); fmt.Sprint(got) != "[vol_000001.tar.jsonl.gz vol_000002.tar.jsonl.gz vol_000003.tar.jsonl.gz]" {
		t.Errorf("journal after the run: %v", got)
	}
}

// A volume whose record cannot be written is never committed.
func TestPackJournalWriteFails(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a directory the test cannot write to")
	}
	e := newTestS3(t)
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	if err := os.Mkdir(journal, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(journal, 0o700) })
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-run-id", testRunID, "-journal", journal)...)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "-journal "+journal) {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	for _, k := range e.List(t) {
		if strings.HasPrefix(k, prefix) {
			t.Errorf("%s was committed without a record", k)
		}
	}
}

// -resume on an empty prefix is an ordinary run.
func TestPackResumeEmptyPrefix(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "new", "journal")
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-resume", "-run-id", testRunID, "-journal", journal)...)
	if r.Code != exitOK || strings.Contains(r.Stderr, "keeping") {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	checkWhole(t, e, prefix, paths, 0)
}

// A run that is not resuming refuses a journal holding records, and
// writes nothing.
func TestPackJournalNotEmpty(t *testing.T) {
	e := newTestS3(t)
	prefix := e.Key("run/")
	paths, journal, _ := interrupted(t, e, prefix, "-concurrent-objects", "1")
	other := e.Key("other/")
	r := runCLI(t, e, nulList(paths...), packArgs(e, other, "-run-id", testRunID, "-journal", journal)...)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "-journal "+journal+" already holds records of an earlier attempt: "+
		"vol_000001.tar.jsonl.gz, vol_000002.tar.jsonl.gz, vol_000003.tar.jsonl.gz; -resume carries that attempt on") {
		t.Errorf("exit %d\n%s", r.Code, r.Stderr)
	}
	for _, k := range e.List(t) {
		if strings.HasPrefix(k, other) {
			t.Errorf("%s was written", k)
		}
	}
}

// -resume on a finished run of the same name does nothing and says how
// that run ended; of another name, it refuses.
func TestPackResumeComplete(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	dir, paths := packTree(t, []packFile{{"a", []byte("aaa")}, {"b", []byte("bbb")}})
	gone := filepath.Join(dir, "gone")
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	input := nulList(append(paths, gone)...)
	if r := runCLI(t, e, input, packArgs(e, prefix, "-run-id", "x", "-journal", journal)...); r.Code != exitOK {
		t.Fatalf("first run: exit %d\n%s", r.Code, r.Stderr)
	}
	before := snapshot(t, e, prefix, journal)

	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpPutObject || r.Op == s3fake.OpCreateMultipartUpload {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	})
	r := runCLI(t, e, input, packArgs(e, prefix, "-resume", "-run-id", "x", "-journal", journal)...)
	if r.Code != exitOK {
		t.Fatalf("resume of a finished run: exit %d\n%s", r.Code, r.Stderr)
	}
	for _, want := range []string{
		"already holds this run's manifest; nothing to do",
		"pack run " + e.Bucket + "/" + prefix + " complete: 1 volumes, 2 members, 1 skipped (1 missing), 0 tombstones",
	} {
		if !strings.Contains(r.Stderr, want) {
			t.Errorf("stderr lacks %q:\n%s", want, r.Stderr)
		}
	}

	r = runCLI(t, e, input, packArgs(e, prefix, "-resume", "-run-id", "y", "-journal", journal)...)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, `holds a finished run with -run-id "x", not "y"`) {
		t.Errorf("resume under another name: exit %d\n%s", r.Code, r.Stderr)
	}
	f.SetFault(nil)
	sameSnapshot(t, before, snapshot(t, e, prefix, journal))
}

// A finished run that skipped an input it could not read exits as it did:
// 1, or 0 with -skipped-ok.
func TestPackResumeCompleteWithErrors(t *testing.T) {
	e := newTestS3(t)
	if os.Geteuid() == 0 {
		t.Skip("root can read a mode 000 file")
	}
	_, paths := packTree(t, []packFile{{"a", []byte("aaa")}, {"locked", []byte("x")}})
	if err := os.Chmod(paths[1], 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(paths[1], 0o644) })
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	input := nulList(paths...)
	if r := runCLI(t, e, input, packArgs(e, prefix, "-run-id", "x", "-skipped-ok", "-journal", journal)...); r.Code != exitOK {
		t.Fatalf("first run: exit %d\n%s", r.Code, r.Stderr)
	}
	want := "pack run " + e.Bucket + "/" + prefix + " is complete, but some inputs could not be read: " +
		"1 volumes, 1 members, 1 skipped (1 error), 0 tombstones"
	r := runCLI(t, e, input, packArgs(e, prefix, "-resume", "-run-id", "x", "-journal", journal)...)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, want) {
		t.Errorf("resume: exit %d, want %d and %q\n%s", r.Code, exitFailure, want, r.Stderr)
	}
	r = runCLI(t, e, input, packArgs(e, prefix, "-resume", "-run-id", "x", "-skipped-ok", "-journal", journal)...)
	if r.Code != exitOK || !strings.Contains(r.Stderr, want) {
		t.Errorf("resume -skipped-ok: exit %d\n%s", r.Code, r.Stderr)
	}
}

// -resume refuses what it cannot account for, and changes nothing.
func TestPackResumeRefuses(t *testing.T) {
	for _, tc := range []struct {
		name  string
		runID string
		edit  func(t *testing.T, e *testS3, prefix, journal string)
		want  string
	}{
		{"another run", "job/shard-002", func(*testing.T, *testS3, string, string) {},
			`belongs to -run-id "job/shard-001", not "job/shard-002"`},
		{"volume with no record", testRunID, func(t *testing.T, e *testS3, prefix, journal string) {
			if err := os.Remove(filepath.Join(journal, "vol_000002.tar"+packmanifest.JournalSuffix)); err != nil {
				t.Fatal(err)
			}
		}, "holds volumes that -journal %JOURNAL% has no record of: %PREFIX%vol_000002.tar; -resume cannot tell what they hold"},
		{"stranger", testRunID, func(t *testing.T, e *testS3, prefix, journal string) {
			put(t, e, prefix+"notes.txt", []byte("hi"))
		}, "holds objects that are not this run's volumes: %PREFIX%notes.txt"},
		{"wrong size", testRunID, func(t *testing.T, e *testS3, prefix, journal string) {
			put(t, e, prefix+"vol_000001.tar", []byte("short"))
		}, "but %BUCKET%/%PREFIX%vol_000001.tar is 5"},
		{"other bytes", testRunID, func(t *testing.T, e *testS3, prefix, journal string) {
			b := e.Get(t, prefix+"vol_000002.tar")
			b[len(b)/2] ^= 1
			put(t, e, prefix+"vol_000002.tar", b)
			// stored without a checksum, so it is told apart by its ETag
		}, "%BUCKET%/%PREFIX%vol_000002.tar is not the volume %JOURNAL%/vol_000002.tar.jsonl.gz records: the server reports ETag "},
		{"another prefix's journal", testRunID, func(t *testing.T, e *testS3, prefix, journal string) {
			// the journal of the same run id in another prefix
			_, other, _ := interrupted(t, e, e.Key("elsewhere/"), "-concurrent-objects", "1")
			os.RemoveAll(journal)
			if err := os.Rename(other, journal); err != nil {
				t.Fatal(err)
			}
		}, "it was written for %BUCKET%/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			prefix := e.Key("run/")
			paths, journal, _ := interrupted(t, e, prefix, "-concurrent-objects", "1")
			tc.edit(t, e, prefix, journal)
			before := snapshot(t, e, prefix, journal)
			r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-resume", "-run-id", tc.runID, "-journal", journal)...)
			want := strings.NewReplacer("%PREFIX%", prefix, "%JOURNAL%", journal, "%BUCKET%", e.Bucket).Replace(tc.want)
			if r.Code != exitFailure || !strings.Contains(r.Stderr, want) {
				t.Errorf("exit %d, want %d and %q:\n%s", r.Code, exitFailure, want, r.Stderr)
			}
			sameSnapshot(t, before, snapshot(t, e, prefix, journal))
		})
	}
}

// matchObject compares by checksum when the server reports one, by ETag
// when it does not, and refuses when it can compare neither.
func TestMatchObject(t *testing.T) {
	rec := packmanifest.VolumeRecord{Size: 10, ChecksumAlgorithm: "SHA256",
		Checksum: "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=", ETag: "abc-2"}
	attr := func(size int64, sha, etag string) *s3.GetObjectAttributesOutput {
		a := &s3.GetObjectAttributesOutput{ObjectSize: aws.Int64(size)}
		if sha != "" {
			a.Checksum = &types.Checksum{ChecksumSHA256: aws.String(sha)}
		}
		if etag != "" {
			a.ETag = aws.String(etag)
		}
		return a
	}
	other := "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	for _, tc := range []struct {
		name string
		attr *s3.GetObjectAttributesOutput
		want string // "" for a match
	}{
		{"checksum", attr(10, rec.Checksum, "zzz"), ""},
		{"checksum with part count", attr(10, rec.Checksum+"-2", ""), ""},
		{"other checksum", attr(10, other, rec.ETag), "the server reports SHA256 checksum"},
		{"size", attr(11, rec.Checksum, rec.ETag), "the server reports 11 bytes, not 10"},
		{"etag", attr(10, "", `"ABC-2"`), ""},
		{"other etag", attr(10, "", `"abd-2"`), "the server reports ETag abd-2, not abc-2"},
		{"neither", attr(10, "", ""), "neither its checksum nor an ETag"},
	} {
		err := matchObject(rec, tc.attr)
		if (err == nil) != (tc.want == "") || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: %v, want %q", tc.name, err, tc.want)
		}
	}
}

func TestResumeUsage(t *testing.T) {
	e := newTestS3(t)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{packArgs(e, "b.patch-1/", "-patches", "b/", "-resume", "-journal", "j"), "-resume and -journal cannot be combined with -patches"},
		{packArgs(e, "b.patch-1/", "-patches", "b/", "-journal", "j"), "-resume and -journal cannot be combined with -patches"},
		{packArgs(e, "b/", "-resume"), "-resume requires -journal"},
		{[]string{"-bucket", e.Bucket, "-extract", "-run-prefix", "p/", "-verify-only", "-resume"}, "-resume, -run-id and -journal are for -pack"},
		{[]string{"-bucket", e.Bucket, "-extract", "-run-prefix", "p/", "-verify-only", "-run-id", "x"}, "-resume, -run-id and -journal are for -pack"},
		{[]string{"-bucket", e.Bucket, "-extract", "-run-prefix", "p/", "-verify-only", "-journal", "j"}, "-resume, -run-id and -journal are for -pack"},
		{[]string{"-bucket", e.Bucket, "-resume", "x"}, "-resume requires -pack or -extract"},
		{[]string{"-bucket", e.Bucket, "-journal", "j", "x"}, "-journal requires -pack or -extract"},
	} {
		r := runCLI(t, e, nil, tc.args...)
		if r.Code != exitUsage || !strings.Contains(r.Stderr, tc.want) {
			t.Errorf("%q: exit %d, want %d and %q:\n%s", tc.args, r.Code, exitUsage, tc.want, r.Stderr)
		}
	}
}

func del(t *testing.T, e *testS3, key string) {
	t.Helper()
	if _, err := e.Client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: aws.String(e.Bucket), Key: aws.String(key),
	}); err != nil {
		t.Fatal(err)
	}
}

func put(t *testing.T, e *testS3, key string, body []byte) {
	t.Helper()
	if _, err := e.Client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(e.Bucket), Key: aws.String(key), Body: bytes.NewReader(body),
	}); err != nil {
		t.Fatal(err)
	}
}
