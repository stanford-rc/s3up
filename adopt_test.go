//go:build !windows

package main

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// failPart fails every upload of part of the volume named vol.
func failPart(f *s3fake.Server, vol string, part int32) {
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && r.PartNumber == part && strings.HasSuffix(r.Key, "/"+vol) {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	})
}

// calls counts the requests of op for the volume vol that succeeded, by
// part number.
func calls(f *s3fake.Server, op, vol string) map[int32]int {
	out := map[int32]int{}
	for _, c := range f.Calls(op) {
		if strings.HasSuffix(c.Key, "/"+vol) && c.Status == http.StatusOK {
			out[c.PartNumber]++
		}
	}
	return out
}

// sent is the parts of vol uploaded since before.
func sent(f *s3fake.Server, vol string, before map[int32]int) []int32 {
	var out []int32
	for part, n := range calls(f, s3fake.OpUploadPart, vol) {
		for i := before[part]; i < n; i++ {
			out = append(out, part)
		}
	}
	return out
}

// readUpload reads the journal's upload file for vol.
func readUpload(t *testing.T, journal, vol string) *uploadFile {
	t.Helper()
	uf, err := readUploadFile(filepath.Join(journal, vol+uploadSuffix))
	if err != nil {
		t.Fatal(err)
	}
	return uf
}

// verifyRun checks that every file in paths extracts from the run as it
// is now, and that the run verifies.
func verifyRun(t *testing.T, e *testS3, prefix string, paths []string, members int) {
	t.Helper()
	m := getManifest(t, e, prefix)
	if len(m.Members) != members || m.Run.Members != members {
		t.Errorf("%d members recorded (run record %d), want %d", len(m.Members), m.Run.Members, members)
	}
	extractAll(t, e, prefix, paths)
	if r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-verify-only", "-run-prefix", prefix); r.Code != exitOK {
		t.Errorf("verify: exit %d\n%s", r.Code, r.Stderr)
	}
	checkTarVolumes(t, e, m)
}

// checkTarVolumes reads each volume of m as a tar archive, as a tar
// reader would without s3up, and checks that it holds the members m
// records for it, at the offsets recorded, and nothing after its trailer.
func checkTarVolumes(t *testing.T, e *testS3, m *packmanifest.Manifest) {
	t.Helper()
	for _, v := range m.Volumes {
		data := e.Get(t, v.Key)
		if int64(len(data)) != v.Size {
			t.Errorf("%s is %d bytes, recorded as %d", v.Key, len(data), v.Size)
		}
		var want []packmanifest.MemberRecord
		for _, mr := range m.Members {
			if mr.Volume == v.Key {
				want = append(want, mr)
			}
		}
		cr := &countReader{r: bytes.NewReader(data)}
		tr := tar.NewReader(cr)
		for i := 0; ; i++ {
			hdr, err := tr.Next()
			if err == io.EOF {
				if i != len(want) {
					t.Errorf("%s holds %d members, recorded %d", v.Key, i, len(want))
				}
				break
			}
			if err != nil {
				t.Errorf("%s: member %d: %v", v.Key, i, err)
				break
			}
			if i >= len(want) || hdr.Name != want[i].TarPath() || cr.n != want[i].Offset {
				t.Errorf("%s: member %d is %q at %d, not as recorded", v.Key, i, hdr.Name, cr.n)
				break
			}
		}
		// the trailer is the last thing in the volume
		if rest := len(data) - int(cr.n); rest > 2*tarBlock {
			t.Errorf("%s has %d bytes after its last member", v.Key, rest)
		}
	}
}

// countReader counts the bytes read through it.
type countReader struct {
	r io.Reader
	n int64
}

func (c *countReader) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	c.n += int64(n)
	return n, err
}

// A volume whose upload fails partway is carried on by -resume from the
// last part the server holds, without sending those parts again, whatever
// the checksum algorithm.
func TestPackAdoptsUnfinishedUpload(t *testing.T) {
	for _, algo := range []string{"SHA256", "CRC32C", "SHA1", "CRC64NVME"} {
		t.Run(algo, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			_, paths := packTree(t, sampleFiles())
			prefix := e.Key("run/")
			journal := filepath.Join(t.TempDir(), "journal")
			args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal,
				"-concurrent-objects", "1", "-checksum", algo)

			// the second volume holds the 13MiB file alone, in three
			// parts; the third never reaches the server
			failPart(f, "vol_000002.tar", 3)
			r := runCLI(t, e, nulList(paths...), args...)
			if r.Code != exitFailure {
				t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
			}
			mustContain(t, r.Stderr, "leaving the unfinished upload of "+prefix+"vol_000002.tar",
				"the journal describes 2 parts of it")
			if n := f.PendingUploads(); n != 1 {
				t.Fatalf("%d uploads left in place, want 1", n)
			}
			uf := readUpload(t, journal, "vol_000002.tar")
			if len(uf.parts) != 2 {
				t.Fatalf("the journal describes %d parts, want 2", len(uf.parts))
			}
			for _, pr := range uf.parts {
				if sr := pr.Straddle; sr == nil || !strings.HasSuffix(sr.Member.Key, "oversize-13mib") ||
					sr.SHA256 == nil || sr.Header != nil {
					t.Errorf("part %d: straddle %+v, want the data of the 13MiB file", pr.Part, sr)
				}
				if (algo == "SHA256") != (pr.Volume == nil) {
					t.Errorf("part %d: volume SHA-256 state %v with %s", pr.Part, pr.Volume != nil, algo)
				}
			}

			f.SetFault(nil)
			before := calls(f, s3fake.OpUploadPart, "vol_000002.tar")
			created := calls(f, s3fake.OpCreateMultipartUpload, "vol_000002.tar")
			r = runCLI(t, e, nulList(paths...), append(args, "-resume")...)
			if r.Code != exitOK {
				t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
			}
			mustContain(t, r.Stderr, "-resume: carrying on 1 volume upload an earlier attempt left unfinished",
				"carrying on the upload of "+prefix+"vol_000002.tar from byte 10485760, after the 2 parts")
			if got := sent(f, "vol_000002.tar", before); fmt.Sprint(got) != "[3]" {
				t.Errorf("resume sent parts %v of vol_000002.tar, want [3]", got)
			}
			if got := calls(f, s3fake.OpCreateMultipartUpload, "vol_000002.tar"); got[0] != created[0] {
				t.Errorf("resume started a new upload of vol_000002.tar")
			}
			if n := f.PendingUploads(); n != 0 {
				t.Errorf("%d uploads left in place", n)
			}
			if _, err := os.Stat(filepath.Join(journal, "vol_000002.tar"+uploadSuffix)); !os.IsNotExist(err) {
				t.Errorf("the upload file outlived its volume: %v", err)
			}
			verifyRun(t, e, prefix, paths, len(paths))
		})
	}
}

// fixedTime is the mtime boundary tests give their files, so that their
// headers are the same size from one run to the next.
var fixedTime = time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)

// boundaryTree writes files of the given sizes, f0, f1, ..., or with size
// -1 an empty directory, all with fixedTime, into dir, and returns their
// paths.
func boundaryTree(t *testing.T, dir string, sizes []int64) []string {
	t.Helper()
	var paths []string
	for i, n := range sizes {
		p := filepath.Join(dir, fmt.Sprintf("f%d", i))
		os.RemoveAll(p)
		if n < 0 {
			if err := os.Mkdir(p, 0o755); err != nil {
				t.Fatal(err)
			}
		} else if err := os.WriteFile(p, testData(int(n), uint64(i+1)), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, fixedTime, fixedTime); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, p)
	}
	return paths
}

// headerSizes packs the tree once and returns the size of each member's
// header, from the offsets its manifest records.
func headerSizes(t *testing.T, e *testS3, dir string, sizes []int64) []int64 {
	t.Helper()
	paths := boundaryTree(t, dir, sizes)
	prefix := e.Key("measure/")
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-volume-size", "64MiB")...); r.Code != exitOK {
		t.Fatalf("measure: exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	var out []int64
	end := int64(0)
	for _, mr := range m.Members {
		out = append(out, mr.Offset-end)
		end = padded(mr.Offset + mr.Size)
	}
	return out
}

// Wherever a part boundary falls in the tar stream, -resume carries the
// upload on from it.
func TestPackAdoptsAtEveryKindOfBoundary(t *testing.T) {
	const mib = 1 << 20
	const B = 5 * mib
	for _, tc := range []struct {
		name     string
		partSize int64
		// sizes gives the members' sizes, -1 for a directory; place
		// returns them with the first resized so that the boundary
		// falls where the case wants it, given the header sizes
		sizes []int64
		place func(h []int64, B int64) int64
		check func(t *testing.T, pr *partRecord)
		// resume is added to the resuming run's arguments
		resume []string
	}{
		{"inside a header", B, []int64{5_000_000, mib},
			func(h []int64, B int64) int64 { return B - h[0] - tarBlock },
			func(t *testing.T, pr *partRecord) {
				if sr := pr.Straddle; sr == nil || sr.Header == nil || sr.SHA256 != nil || !strings.HasSuffix(sr.Member.Key, "/f1") {
					t.Errorf("straddle %+v, want the header of f1", sr)
				}
			}, nil},
		{"at the end of a header", B, []int64{5_000_000, mib},
			func(h []int64, B int64) int64 { return B - h[0] - h[1] },
			func(t *testing.T, pr *partRecord) {
				if sr := pr.Straddle; sr == nil || sr.Header == nil || sr.Member.Offset != pr.Offset {
					t.Errorf("straddle %+v, want the header of f1, ending at the boundary", sr)
				}
			}, nil},
		{"at the end of a member's data", B, []int64{5_000_000, mib},
			func(h []int64, B int64) int64 { return B - h[0] },
			func(t *testing.T, pr *partRecord) {
				if sr := pr.Straddle; sr == nil || sr.SHA256 == nil || !strings.HasSuffix(sr.Member.Key, "/f0") || pr.End != pr.Offset {
					t.Errorf("straddle %+v, end %d, want all of f0's data", sr, pr.End)
				}
			}, nil},
		{"between members", B, []int64{5_000_000, mib},
			func(h []int64, B int64) int64 { return B - h[0] - 100 },
			func(t *testing.T, pr *partRecord) {
				if pr.Straddle != nil || pr.End != pr.Offset || pr.Closed || len(pr.Members) != 1 {
					t.Errorf("record %+v, want a boundary between members after f0", pr)
				}
			}, nil},
		{"inside padding", B + 100, []int64{5_000_000, mib},
			func(h []int64, B int64) int64 { return B - h[0] - 50 },
			func(t *testing.T, pr *partRecord) {
				if pr.Straddle != nil || pr.End != padded(pr.Offset) || len(pr.Members) != 1 {
					t.Errorf("record %+v, want f0's padding", pr)
				}
			}, nil},
		{"inside a directory's header", B, []int64{5_000_000, -1, mib},
			func(h []int64, B int64) int64 { return B - h[0] - tarBlock },
			func(t *testing.T, pr *partRecord) {
				if sr := pr.Straddle; sr == nil || sr.Member.Kind != packmanifest.KindDir || sr.Header == nil {
					t.Errorf("straddle %+v, want the directory's header", sr)
				}
			}, nil},
		// f1 does not fit after f0, so the first volume closes; it
		// must stay closed when carried on, f1 going to the next
		{"inside the trailer", B, []int64{5_000_000, 7 * mib},
			func(h []int64, B int64) int64 { return B - h[0] - tarBlock },
			func(t *testing.T, pr *partRecord) {
				if pr.Straddle != nil || !pr.Closed || pr.End != pr.Offset+tarBlock {
					t.Errorf("record %+v, want the trailer", pr)
				}
			},
			// room enough for f1 now, which the closed volume must
			// not take
			[]string{"-volume-size", "20MiB"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			dir := t.TempDir()
			sizes := append([]int64(nil), tc.sizes...)
			sizes[0] = tc.place(headerSizes(t, e, dir, sizes), tc.partSize)
			paths := boundaryTree(t, dir, sizes)

			prefix := e.Key("run/")
			journal := filepath.Join(t.TempDir(), "journal")
			args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal,
				"-part-size", fmt.Sprint(tc.partSize), "-volume-size", "12MiB", "-concurrent-objects", "1")
			failPart(f, "vol_000001.tar", 2)
			if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
				t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
			}
			uf := readUpload(t, journal, "vol_000001.tar")
			if len(uf.parts) != 1 {
				t.Fatalf("the journal describes %d parts, want 1", len(uf.parts))
			}
			tc.check(t, uf.parts[0])

			f.SetFault(nil)
			before := calls(f, s3fake.OpUploadPart, "vol_000001.tar")
			r := runCLI(t, e, nulList(paths...), append(append(args, "-resume"), tc.resume...)...)
			if r.Code != exitOK {
				t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
			}
			mustContain(t, r.Stderr, fmt.Sprintf("vol_000001.tar from byte %d, after the 1 part", tc.partSize))
			if pr := uf.parts[0]; pr.Closed {
				m := getManifest(t, e, prefix)
				if v := m.Volumes[0]; v.Members != 1 || v.Size != pr.End {
					t.Errorf("the closed volume holds %d members in %d bytes, want 1 in %d", v.Members, v.Size, pr.End)
				}
			}
			if got := sent(f, "vol_000001.tar", before); fmt.Sprint(got) != "[2]" {
				t.Errorf("resume sent parts %v, want [2]", got)
			}
			var files []string
			for i, p := range paths {
				if sizes[i] >= 0 {
					files = append(files, p)
				}
			}
			verifyRun(t, e, prefix, files, len(paths))
		})
	}
}

// interruptVolume2 packs the sample files with the third part of the
// second volume failing, and returns the paths, the journal and the args.
func interruptVolume2(t *testing.T, e *testS3, f *s3fake.Server, prefix string) ([]string, string, []string) {
	t.Helper()
	_, paths := packTree(t, sampleFiles())
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1")
	failPart(f, "vol_000002.tar", 3)
	if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	f.SetFault(nil)
	return paths, journal, append(args, "-resume")
}

// A member that changed since the earlier attempt began it cannot be
// carried on: the upload is aborted, and the volume packed anew.
func TestPackAdoptRefusesAChangedMember(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix := e.Key("run/")
	paths, journal, args := interruptVolume2(t, e, f, prefix)

	var big string
	for _, p := range paths {
		if strings.HasSuffix(p, "oversize-13mib") {
			big = p
		}
	}
	if err := os.WriteFile(big, testData(13<<20, 99), 0o644); err != nil {
		t.Fatal(err)
	}
	r := runCLI(t, e, nulList(paths...), args...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr,
		"-resume: part 2 of "+prefix+"vol_000002.tar ends inside ",
		"-resume: part 1 of "+prefix+"vol_000002.tar ends inside ",
		"-resume: aborting the unfinished upload of "+prefix+"vol_000002.tar",
		"every part ends inside a member that has changed")
	if strings.Contains(r.Stderr, "carrying on") {
		t.Errorf("resume carried the upload on:\n%s", r.Stderr)
	}
	if n := len(f.Calls(s3fake.OpAbortMultipartUpload)); n != 1 {
		t.Errorf("%d aborts, want 1", n)
	}
	if n := f.PendingUploads(); n != 0 {
		t.Errorf("%d uploads left in place", n)
	}
	if _, err := os.Stat(filepath.Join(journal, "vol_000002.tar"+uploadSuffix)); !os.IsNotExist(err) {
		t.Errorf("the file of the aborted upload is still in the journal: %v", err)
	}
	verifyRun(t, e, prefix, paths, len(paths))
}

// A part the server does not hold ends what can be adopted, even when the
// journal describes it.
func TestPackAdoptStopsAtAMissingPart(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1")
	failPart(f, "vol_000002.tar", 2)
	if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	if uf := readUpload(t, journal, "vol_000002.tar"); len(uf.parts) != 2 {
		t.Fatalf("the journal describes %d parts, want 2: the record comes before the part is sent", len(uf.parts))
	}
	f.SetFault(nil)
	before := calls(f, s3fake.OpUploadPart, "vol_000002.tar")
	r := runCLI(t, e, nulList(paths...), append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "vol_000002.tar from byte 5242880, after the 1 part an earlier attempt sent")
	if got := sent(f, "vol_000002.tar", before); fmt.Sprint(sortedParts(got)) != "[2 3]" {
		t.Errorf("resume sent parts %v, want [2 3]", got)
	}
	verifyRun(t, e, prefix, paths, len(paths))
}

// An upload file left for a volume an earlier attempt committed, as when
// s3up dies between the commit and removing the file, is set aside, not
// taken for an unfinished upload.
func TestPackAdoptSkipsACommittedVolume(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix := e.Key("run/")
	paths, journal, args := interruptVolume2(t, e, f, prefix)
	stale, err := os.ReadFile(filepath.Join(journal, "vol_000002.tar"+uploadSuffix))
	if err != nil {
		t.Fatal(err)
	}
	stale = bytes.Replace(stale, []byte("vol_000002.tar"), []byte("vol_000001.tar"), 1)
	file := filepath.Join(journal, "vol_000001.tar"+uploadSuffix)
	if err := os.WriteFile(file, stale, 0o644); err != nil {
		t.Fatal(err)
	}
	r := runCLI(t, e, nulList(paths...), args...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	if strings.Contains(r.Stderr, "vol_000001.tar (UploadId") || strings.Contains(r.Stderr, "carrying on the upload of "+prefix+"vol_000001.tar") {
		t.Errorf("the committed volume's upload file was acted on:\n%s", r.Stderr)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Errorf("the committed volume's upload file is still there: %v", err)
	}
	verifyRun(t, e, prefix, paths, len(paths))
}

// An adopted volume no input is left for is finished all the same.
func TestPackAdoptWithNothingLeft(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	_, paths := packTree(t, []packFile{{"big", testData(13<<20+7, 2)}})
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal, "-volume-size", "20MiB")
	failPart(f, "vol_000001.tar", 3)
	if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	f.SetFault(nil)
	r := runCLI(t, e, nulList(paths...), append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "vol_000001.tar from byte 10485760", "complete: 1 volumes, 1 members")
	verifyRun(t, e, prefix, paths, 1)
}

func sortedParts(p []int32) []int32 {
	out := append([]int32(nil), p...)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

// An upload the server no longer holds is not adopted.
func TestPackAdoptUploadGone(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix := e.Key("run/")
	paths, journal, args := interruptVolume2(t, e, f, prefix)
	uf := readUpload(t, journal, "vol_000002.tar")
	if _, err := e.Client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
		Bucket: aws.String(e.Bucket), Key: aws.String(prefix + "vol_000002.tar"), UploadId: aws.String(uf.upload.UploadID),
	}); err != nil {
		t.Fatal(err)
	}
	r := runCLI(t, e, nulList(paths...), args...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "cannot be carried on: the server no longer has it")
	verifyRun(t, e, prefix, paths, len(paths))
}

// A part the server holds with another checksum than the journal records
// is not adopted.
func TestPackAdoptRefusesAnotherPart(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix := e.Key("run/")
	paths, journal, args := interruptVolume2(t, e, f, prefix)

	// part 2 sent again with other bytes, as another writer might
	uf := readUpload(t, journal, "vol_000002.tar")
	if _, err := e.Client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket: aws.String(e.Bucket), Key: aws.String(prefix + "vol_000002.tar"), UploadId: aws.String(uf.upload.UploadID),
		PartNumber: aws.Int32(2), Body: bytes.NewReader(testData(5<<20, 77)), ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
	}); err != nil {
		t.Fatal(err)
	}
	before := calls(f, s3fake.OpUploadPart, "vol_000002.tar")
	r := runCLI(t, e, nulList(paths...), args...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "vol_000002.tar from byte 5242880, after the 1 part")
	if got := sent(f, "vol_000002.tar", before); fmt.Sprint(sortedParts(got)) != "[2 3]" {
		t.Errorf("resume sent parts %v, want [2 3]", got)
	}
	verifyRun(t, e, prefix, paths, len(paths))
}

// An upload sent in parts of another size, or with another checksum, is
// not adopted.
func TestPackAdoptRefusesOtherSettings(t *testing.T) {
	for _, tc := range []struct {
		name, flag, value, why string
	}{
		{"part size", "-part-size", "6MiB", "it was sent in parts of 5242880 bytes, not 6291456"},
		{"checksum", "-checksum", "CRC32", "it was sent with SHA256 checksums, not CRC32"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			prefix := e.Key("run/")
			paths, _, args := interruptVolume2(t, e, f, prefix)
			r := runCLI(t, e, nulList(paths...), append(args, tc.flag, tc.value)...)
			if r.Code != exitOK {
				t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
			}
			mustContain(t, r.Stderr, "cannot be carried on: "+tc.why)
			if n := f.PendingUploads(); n != 0 {
				t.Errorf("%d uploads left in place", n)
			}
			extractAll(t, e, prefix, paths)
		})
	}
}

// Without -journal a failed volume's upload is aborted, as before.
func TestPackNoJournalAborts(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")
	failPart(f, "vol_000002.tar", 3)
	r := runCLI(t, e, nulList(paths...), packArgs(e, prefix, "-concurrent-objects", "1")...)
	if r.Code != exitFailure || strings.Contains(r.Stderr, "leaving the unfinished upload") {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	if n := f.PendingUploads(); n != 0 {
		t.Errorf("%d uploads left in place", n)
	}
}

// A run that is not resuming refuses a journal that describes an upload.
func TestPackJournalHoldsAnUpload(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix := e.Key("run/")
	paths, journal, _ := interruptVolume2(t, e, f, prefix)
	os.Remove(filepath.Join(journal, "vol_000001.tar"+packmanifest.JournalSuffix))
	r := runCLI(t, e, nulList(paths...), packArgs(e, e.Key("other/"), "-run-id", testRunID, "-journal", journal)...)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "already holds records of an earlier attempt: vol_000002.tar.upload.jsonl") {
		t.Errorf("exit %d\n%s", r.Code, r.Stderr)
	}
}

// An upload file another run wrote is refused, as its records are.
func TestPackAdoptRefusesAnotherRun(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix := e.Key("run/")
	paths, journal, args := interruptVolume2(t, e, f, prefix)
	file := filepath.Join(journal, "vol_000002.tar"+uploadSuffix)
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	data = bytes.Replace(data, []byte(`"run_id":"`+testRunID+`"`), []byte(`"run_id":"another"`), 1)
	if err := os.WriteFile(file, data, 0o644); err != nil {
		t.Fatal(err)
	}
	r := runCLI(t, e, nulList(paths...), args...)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, file+": it belongs to -run-id \"another\"") {
		t.Errorf("exit %d\n%s", r.Code, r.Stderr)
	}
}

// An S3 object a boundary falls inside is carried on with a ranged read,
// and a listing run's baseline still records every member.
func TestPackAdoptS3Source(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("a", testData(3<<20, 1))
	s.put("b", testData(13<<20, 2))
	s.put("c", testData(2<<20, 3))
	s.put("d", testData(1<<20, 4))
	for _, rel := range []string{"a", "b", "c", "d"} {
		s.f.SetHeaders(e.Bucket, s.prefix+rel, http.Header{"Content-Type": {"x/" + rel}, "X-Amz-Meta-N": {rel}, "X-Amz-Tagging": {"t=" + rel}})
	}
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := []string{"-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1", "-preserve-source-tags"}

	failPart(s.f, "vol_000002.tar", 3)
	if r := packS3(t, s, prefix, nil, args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	uf := readUpload(t, journal, "vol_000002.tar")
	if len(uf.parts) != 2 || uf.parts[1].Straddle == nil || uf.parts[1].Straddle.Object == nil {
		t.Fatalf("the journal describes %d parts, the last ending inside %+v", len(uf.parts), uf.parts[len(uf.parts)-1].Straddle)
	}
	s.f.SetFault(nil)
	nget := len(s.f.Calls(s3fake.OpGetObject))
	r := packS3(t, s, prefix, nil, append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "vol_000002.tar from byte 10485760, after the 2 parts")
	var ranged bool
	for _, c := range s.f.Calls(s3fake.OpGetObject)[nget:] {
		if strings.HasSuffix(c.Key, "/b") && c.Range != "" {
			ranged = true
		}
	}
	if !ranged {
		t.Errorf("b was not read from where the earlier attempt stopped")
	}
	for _, rel := range []string{"a", "b", "c", "d"} {
		got, res := extractS3(t, e, prefix, s.name(s.prefix+rel))
		if res.Code != exitOK || !bytes.Equal(got, s.data[s.prefix+rel]) {
			t.Errorf("extract %s: exit %d, %d bytes\n%s", rel, res.Code, len(got), res.Stderr)
		}
	}
	m := getManifest(t, e, prefix)
	b := readBaseline(t, e, prefix)
	if len(m.Members) != 4 || len(b) != 4 {
		t.Fatalf("%d members, %d baseline records, want 4", len(m.Members), len(b))
	}
	for _, mem := range m.Members {
		if rec := b[mem.Name()]; rec.Run != prefix || rec.Key != mem.Key || mem.SourceETag == nil || rec.ETag != *mem.SourceETag {
			t.Errorf("%s: %+v, want this run's copy", mem.Name(), rec)
		}
		// b, which the interruption fell inside, among them
		rel := strings.TrimPrefix(mem.Name(), s.name(s.prefix))
		wantHeaders(t, mem, map[string]string{"content-type": "x/" + rel, "x-amz-meta-n": rel})
		wantTags(t, mem, map[string]string{"t": rel})
	}
}

// Two volumes left unfinished at once are both carried on, and the volumes
// after them numbered after both.
func TestPackAdoptsTwoUploads(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	const mib = 1 << 20
	var files []packFile
	for i := 0; i < 4; i++ {
		files = append(files, packFile{fmt.Sprintf("big-%d", i), testData(11*mib, uint64(i+1))})
	}
	_, paths := packTree(t, files)
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal, "-concurrent-objects", "2")

	// the third part of the first two volumes fails, once both have
	// reached it, so that neither is stopped early by the other
	var mu sync.Mutex
	arrived := 0
	both := make(chan struct{})
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op != s3fake.OpUploadPart || r.PartNumber != 3 {
			return nil
		}
		if r.Attempt == 1 {
			mu.Lock()
			if arrived++; arrived == 2 {
				close(both)
			}
			mu.Unlock()
			select {
			case <-both:
			case <-time.After(10 * time.Second):
			}
		}
		return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
	})
	if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	if n := f.PendingUploads(); n != 2 {
		t.Fatalf("%d uploads left in place, want 2", n)
	}
	f.SetFault(nil)
	r := runCLI(t, e, nulList(paths...), append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "-resume: carrying on 2 volume uploads",
		"vol_000001.tar from byte 10485760", "vol_000002.tar from byte 10485760")
	m := getManifest(t, e, prefix)
	var vols []string
	for _, v := range m.Volumes {
		vols = append(vols, strings.TrimPrefix(v.Key, prefix))
	}
	if fmt.Sprint(vols) != "[vol_000001.tar vol_000002.tar vol_000003.tar vol_000004.tar]" {
		t.Errorf("volumes %v\n%s", vols, r.Stderr)
		for _, mr := range m.Members {
			t.Logf("member %s in %s", mr.Key, mr.Volume)
		}
	}
	verifyRun(t, e, prefix, paths, len(paths))
}

// mustContain fails t for each of want that s lacks.
func mustContain(t *testing.T, s string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(s, w) {
			t.Errorf("output lacks %q:\n%s", w, s)
		}
	}
}

// An input the earlier attempt skipped in an adopted volume is tried
// again, as one skipped in a kept volume is, rather than carried over.
func TestPackAdoptRetriesWhatWasSkipped(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a file of mode 0")
	}
	e := newTestS3(t)
	f := e.requireFake(t)
	_, paths := packTree(t, []packFile{{"locked", testData(10, 1)}, {"big", testData(13<<20+7, 2)}})
	if err := os.Chmod(paths[0], 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(paths[0], 0o644) })
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal, "-volume-size", "20MiB")
	failPart(f, "vol_000001.tar", 3)
	if r := runCLI(t, e, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	f.SetFault(nil)
	if err := os.Chmod(paths[0], 0o644); err != nil {
		t.Fatal(err)
	}
	r := runCLI(t, e, nulList(paths...), append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "vol_000001.tar from byte 10485760", "complete: 1 volumes, 2 members, 0 skipped")
	verifyRun(t, e, prefix, paths, 2)
}

// A source object that changed since the earlier attempt began it is not
// carried on.
func TestPackAdoptS3SourceChanged(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("a", testData(3<<20, 1))
	s.put("b", testData(13<<20, 2))
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := []string{"-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1"}
	failPart(s.f, "vol_000002.tar", 3)
	if r := packS3(t, s, prefix, nil, args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	s.f.SetFault(nil)
	s.put("b", testData(13<<20, 3))
	r := packS3(t, s, prefix, nil, append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "-resume: aborting the unfinished upload of "+prefix+"vol_000002.tar")
	if got, res := extractS3(t, e, prefix, s.name(s.prefix+"b")); res.Code != exitOK || !bytes.Equal(got, s.data[s.prefix+"b"]) {
		t.Errorf("extract b: exit %d\n%s", res.Code, res.Stderr)
	}
}

// A member planned after an adopted one keeps clear of its tar name, as
// it would in a volume packed at one go.
func TestPackAdoptKeepsTarNamesApart(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("a", testData(13<<20, 1))
	s.put("a/b", testData(10, 2))
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := []string{"-run-id", testRunID, "-journal", journal, "-volume-size", "20MiB"}
	failPart(s.f, "vol_000001.tar", 3)
	if r := packS3(t, s, prefix, nil, args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	s.f.SetFault(nil)
	if r := packS3(t, s, prefix, nil, append(args, "-resume")...); r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != 2 {
		t.Fatalf("%d members", len(m.Members))
	}
	if a, b := m.Members[0].TarPath(), m.Members[1].TarPath(); strings.HasPrefix(b, a+"/") || !strings.Contains(b, "~s3up") {
		t.Errorf("tar names %q and %q", a, b)
	}
	for _, rel := range []string{"a", "a/b"} {
		if got, res := extractS3(t, e, prefix, s.name(s.prefix+rel)); res.Code != exitOK || !bytes.Equal(got, s.data[s.prefix+rel]) {
			t.Errorf("extract %s: exit %d\n%s", rel, res.Code, res.Stderr)
		}
	}
}

// A listing run that carries on two uploads, the first of which is then
// given members that sort after the second's, writes its baseline all the
// same.
func TestPackAdoptS3SourceTwoUploads(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("o1", testData(9<<20, 1))
	s.put("o1b", testData(1<<20, 2))
	s.put("o2", testData(9<<20, 3))
	s.put("o2b", testData(1<<20, 4))
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := []string{"-run-id", testRunID, "-journal", journal, "-concurrent-objects", "2"}

	var mu sync.Mutex
	arrived := 0
	both := make(chan struct{})
	s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op != s3fake.OpUploadPart || r.PartNumber != 2 {
			return nil
		}
		if r.Attempt == 1 {
			mu.Lock()
			if arrived++; arrived == 2 {
				close(both)
			}
			mu.Unlock()
			select {
			case <-both:
			case <-time.After(10 * time.Second):
			}
		}
		return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
	})
	if r := packS3(t, s, prefix, nil, args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	s.f.SetFault(nil)
	r := packS3(t, s, prefix, nil, append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "-resume: carrying on 2 volume uploads")
	m := getManifest(t, e, prefix)
	b := readBaseline(t, e, prefix)
	if len(m.Members) != 4 || len(b) != 4 {
		t.Fatalf("%d members, %d baseline records, want 4", len(m.Members), len(b))
	}
	for _, rel := range []string{"o1", "o1b", "o2", "o2b"} {
		if got, res := extractS3(t, e, prefix, s.name(s.prefix+rel)); res.Code != exitOK || !bytes.Equal(got, s.data[s.prefix+rel]) {
			t.Errorf("extract %s: exit %d\n%s", rel, res.Code, res.Stderr)
		}
	}
}

// The file of an upload -resume abandons is removed, even when no new
// volume of its number replaces it.
func TestPackAdoptRemovesAnAbandonedFile(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	prefix := e.Key("run/")
	paths, journal, args := interruptVolume2(t, e, f, prefix)
	data, err := os.ReadFile(filepath.Join(journal, "vol_000002.tar"+uploadSuffix))
	if err != nil {
		t.Fatal(err)
	}
	uf := readUpload(t, journal, "vol_000002.tar")
	data = bytes.Replace(data, []byte(`"key":"`+prefix+`vol_000002.tar"`), []byte(`"key":"`+prefix+`vol_000009.tar"`), 1)
	data = bytes.Replace(data, []byte(uf.upload.UploadID), []byte("gone"), 1)
	file := filepath.Join(journal, "vol_000009.tar"+uploadSuffix)
	if err := os.WriteFile(file, data, 0o644); err != nil {
		t.Fatal(err)
	}
	r := runCLI(t, e, nulList(paths...), args...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "aborting the unfinished upload of "+prefix+"vol_000009.tar (UploadId gone)",
		"the server no longer has it")
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Errorf("the abandoned upload's file is still there: %v", err)
	}
}

// The journal writes a part's record only once it has both halves and
// every record before it, in whichever order they come, and a journal
// carrying on an adopted upload goes on from the part after it.
func TestVolumeJournalOrder(t *testing.T) {
	dir := t.TempDir()
	opts := &Options{Journal: dir, PartSize: 1000, ChecksumAlgorithm: ChecksumAlgorithmSHA256,
		RunID: "r", RunPrefix: "p/", bucket: "b"}
	key := "p/vol_000001.tar"
	parts := func() int {
		uf, err := readUploadFile(filepath.Join(dir, "vol_000001.tar"+uploadSuffix))
		if err != nil {
			t.Fatal(err)
		}
		return len(uf.parts)
	}
	hw := NewS3HashWriter(ChecksumAlgorithmSHA256, 1000)
	data := testData(3000, 1)

	jr := newVolumeJournal(opts, time.Now(), key)
	hw.Write(data[:1000])
	if err := jr.PartHashed(1, hw.S3Hasher); err != nil {
		t.Fatal(err)
	}
	if err := jr.Started("id"); err != nil {
		t.Fatal(err)
	}
	if n := parts(); n != 0 {
		t.Fatalf("%d parts recorded before the builder's half", n)
	}
	jr.boundary(&boundaryState{part: 1, offset: 1000, end: 1000})
	if n := parts(); n != 1 {
		t.Fatalf("%d parts recorded, want 1", n)
	}
	// the uploader's half first this time
	hw.Write(data[1000:2000])
	if err := jr.PartHashed(2, hw.S3Hasher); err != nil {
		t.Fatal(err)
	}
	if n := parts(); n != 1 {
		t.Fatalf("%d parts recorded before the builder's half", n)
	}
	jr.boundary(&boundaryState{part: 2, offset: 2000, end: 2000})
	if n := parts(); n != 2 {
		t.Fatalf("%d parts recorded, want 2", n)
	}
	jr.close()

	// carry on from part 1 alone, dropping part 2's record
	uf, err := readUploadFile(filepath.Join(dir, "vol_000001.tar"+uploadSuffix))
	if err != nil {
		t.Fatal(err)
	}
	hr, err := restoreS3Hasher(ChecksumAlgorithmSHA256, 1000, []*hasherState{uf.parts[0].Hasher})
	if err != nil {
		t.Fatal(err)
	}
	a := &adoptedVolume{uploadID: "id", etags: []string{"e1"}, lines: uf.lines[:2]}
	jr = newVolumeJournal(opts, time.Now(), key)
	if err := jr.adopted(a); err != nil {
		t.Fatal(err)
	}
	if n := parts(); n != 1 {
		t.Fatalf("%d parts recorded after adopting 1", n)
	}
	hw = &S3HashWriter{S3Hasher: hr}
	hw.Write(data[1000:2000])
	jr.boundary(&boundaryState{part: 2, offset: 2000, end: 2000})
	if err := jr.PartHashed(2, hw.S3Hasher); err != nil {
		t.Fatal(err)
	}
	if n := parts(); n != 2 {
		t.Fatalf("%d parts recorded, want 2", n)
	}
	if id, n := jr.recorded(); id != "id" || n != 2 {
		t.Errorf("recorded %q, %d", id, n)
	}
	jr.remove()
	if _, err := os.Stat(filepath.Join(dir, "vol_000001.tar"+uploadSuffix)); !os.IsNotExist(err) {
		t.Errorf("remove left the file: %v", err)
	}
}

// An attempt made with -preserve-source-tags is carried on only with it, and one made
// without only without, whether it left whole volumes or half an upload.
func TestSourceTagsResume(t *testing.T) {
	for _, had := range []bool{true, false} {
		for _, fail := range []string{"volume", "part"} {
			e := newTestS3(t)
			s := newS3Source(t, e)
			for i := 0; i < 3; i++ {
				s.put(string(rune('a'+i)), testData(5<<20, uint64(i)))
			}
			with, without := []string{"-preserve-source-tags"}, []string{}
			want := "written by a run without -preserve-source-tags"
			if had {
				with, without = without, with
				want = "written by a run with -preserve-source-tags"
			}
			// without holds what the first attempt was given
			if fail == "volume" {
				failVolume(s.f, "vol_000002.tar")
			} else {
				failPart(s.f, "vol_000001.tar", 2)
			}
			prefix := e.Key("run/")
			args := []string{"-run-id", testRunID, "-journal", filepath.Join(t.TempDir(), "journal"), "-concurrent-objects", "1"}
			if r := packS3(t, s, prefix, nil, append(args, without...)...); r.Code != exitFailure {
				t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
			}
			s.f.SetFault(nil)
			args = append(args, "-resume")
			r := packS3(t, s, prefix, nil, append(args, with...)...)
			if r.Code != exitFailure || !strings.Contains(r.Stderr, want) {
				t.Errorf("%s, had %v: exit %d, want %q\n%s", fail, had, r.Code, want, r.Stderr)
			}
			if r := packS3(t, s, prefix, nil, append(args, without...)...); r.Code != exitOK {
				t.Errorf("%s, had %v: resume: exit %d\n%s", fail, had, r.Code, r.Stderr)
			}
		}
	}
}
