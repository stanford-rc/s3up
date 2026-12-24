package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// readBaseline fetches a run's baseline, by name.
func readBaseline(t *testing.T, e *testS3, prefix string) map[string]packmanifest.BaselineRecord {
	t.Helper()
	body := e.Get(t, prefix+packmanifest.BaselineName)
	r, err := packmanifest.NewBaselineReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	out := map[string]packmanifest.BaselineRecord{}
	for {
		rec, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		if rec == nil {
			break
		}
		out[rec.Name()] = *rec
	}
	m := getManifest(t, e, prefix)
	sum := sha256.Sum256(body)
	if got := hex.EncodeToString(sum[:]); got != m.Run.BaselineSHA256 || len(out) != m.Run.Baseline {
		t.Errorf("baseline sha256 %s with %d records; run record says %s and %d", got, len(out),
			m.Run.BaselineSHA256, m.Run.Baseline)
	}
	return out
}

// readDeleted fetches a run's deletions, by name.
func readDeleted(t *testing.T, e *testS3, prefix string) map[string]packmanifest.DeletedRecord {
	t.Helper()
	body := e.Get(t, prefix+packmanifest.DeletedName)
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]packmanifest.DeletedRecord{}
	sc := bufio.NewScanner(gz)
	for sc.Scan() {
		var d packmanifest.DeletedRecord
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		out[d.Name()] = d
	}
	m := getManifest(t, e, prefix)
	sum := sha256.Sum256(body)
	if got := hex.EncodeToString(sum[:]); got != m.Run.DeletedSHA256 || len(out) != m.Run.Deleted {
		t.Errorf("deleted sha256 %s with %d records; run record says %s and %d", got, len(out),
			m.Run.DeletedSHA256, m.Run.Deleted)
	}
	return out
}

func mustPack(t *testing.T, s *s3Source, prefix string, extra ...string) cliResult {
	t.Helper()
	r := packS3(t, s, prefix, nil, extra...)
	if r.Code != exitOK {
		t.Fatalf("pack %s: exit %d\n%s", prefix, r.Code, r.Stderr)
	}
	return r
}

func sameNames(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("%s: %q, want %q", what, got, want)
	}
}

// A listing run writes a baseline of everything it packed, and a run
// -since it packs only what is new or changed, carries the rest, and
// records what is gone.
func TestPackSince(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	same := s.put("same", []byte("same"))
	changes := s.put("changes", []byte("v1"))
	goes := s.put("goes", []byte("goes"))
	marker := s.put("dir/", nil)

	run1 := e.Key("run1/")
	r := mustPack(t, s, run1)
	if !strings.Contains(r.Stderr, "0 tombstones, 0 deleted, 0 deferred (0B)") {
		t.Errorf("closing line lacks the baseline counts:\n%s", r.Stderr)
	}
	b1 := readBaseline(t, e, run1)
	if len(b1) != 3 {
		t.Fatalf("first baseline %v, want 3 records", b1)
	}
	if _, ok := b1[s.name(marker)]; ok {
		t.Error("a directory marker is in the baseline")
	}
	for n, rec := range b1 {
		if rec.Run != run1 || rec.ETag == "" || rec.MTime == "" {
			t.Errorf("%s: %+v", n, rec)
		}
	}
	if d := readDeleted(t, e, run1); len(d) != 0 {
		t.Errorf("first run found deletions: %v", d)
	}

	s.put("changes", []byte("v2, longer"))
	s.f.DeleteRaw(e.Bucket, goes)
	added := s.put("added", []byte("added"))

	run2 := e.Key("run2/")
	r = mustPack(t, s, run2, "-since", run1)
	if !strings.Contains(r.Stderr, "2 new or changed") || !strings.Contains(r.Stderr, "1 deleted") {
		t.Errorf("the log does not say what was compared:\n%s", r.Stderr)
	}
	m2 := getManifest(t, e, run2)
	sameNames(t, "second run members", memberNames(m2), s.name(added), s.name(changes))
	if m2.Run.Since != run1 || m2.Run.Deleted != 1 || m2.Run.Cursor != "" {
		t.Errorf("run record since %q deleted %d cursor %q", m2.Run.Since, m2.Run.Deleted, m2.Run.Cursor)
	}

	b2 := readBaseline(t, e, run2)
	if len(b2) != 3 {
		t.Fatalf("second baseline %v, want 3 records", b2)
	}
	if b2[s.name(same)] != b1[s.name(same)] {
		t.Errorf("unchanged object's record changed: %+v -> %+v", b1[s.name(same)], b2[s.name(same)])
	}
	for _, k := range []string{changes, added} {
		if rec := b2[s.name(k)]; rec.Run != run2 || rec.Size != int64(len(s.data[k])) {
			t.Errorf("%s: %+v, want this run's copy", k, rec)
		}
	}
	if _, ok := b2[s.name(goes)]; ok {
		t.Error("a deleted object is still in the baseline")
	}
	del := readDeleted(t, e, run2)
	if d, ok := del[s.name(goes)]; !ok || d.Run != run1 || d.Detected != m2.Run.Started || d.ETag != b1[s.name(goes)].ETag {
		t.Errorf("deletions %+v", del)
	}

	// every member of the baseline extracts from the run it names
	for n, rec := range b2 {
		got, r := extractS3(t, e, rec.Run, rec.Key)
		if r.Code != exitOK || !bytes.Equal(got, s.data[strings.TrimPrefix(n, e.Bucket+"/")]) {
			t.Errorf("extract %s from %s: exit %d\n%s", rec.Key, rec.Run, r.Code, r.Stderr)
		}
	}

	// nothing changed: an empty run that carries everything
	run3 := e.Key("run3/")
	mustPack(t, s, run3, "-since", run2)
	if m3 := getManifest(t, e, run3); len(m3.Members) != 0 {
		t.Errorf("an unchanged source packed %q", memberNames(m3))
	}
	if b3 := readBaseline(t, e, run3); len(b3) != 3 {
		t.Errorf("third baseline has %d records, want 3", len(b3))
	}
}

// A change of filters is not a change in the source: an object the filters
// now leave out keeps its record, and so does one gone from where the
// listing did not look.  One gone from where it did look is deleted.
func TestPackSinceFilters(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	a1 := s.put("a/1.jpg", []byte("a1"))
	a2 := s.put("a/2.txt", []byte("a2"))
	a3 := s.put("a/3.txt", []byte("a3"))
	b1 := s.put("b/1.jpg", []byte("b1"))
	run1 := e.Key("run1/")
	mustPack(t, s, run1)

	s.put("a/1.jpg", []byte("a1, changed"))
	s.put("b/1.jpg", []byte("b1, changed"))
	s.f.DeleteRaw(e.Bucket, a3)
	s.f.DeleteRaw(e.Bucket, b1)

	// only a/, and not its .jpg files
	run2 := e.Key("run2/")
	mustPack(t, s, run2, "-since", run1, "-exclude", "*.jpg", "-include", "/a/**")
	m2 := getManifest(t, e, run2)
	if len(m2.Members) != 0 {
		t.Errorf("packed %q, which the filters leave out", memberNames(m2))
	}
	base := readBaseline(t, e, run1)
	b2 := readBaseline(t, e, run2)
	for _, k := range []string{a1, a2, b1} {
		if b2[s.name(k)] != base[s.name(k)] {
			t.Errorf("%s: %+v, want carried as %+v", k, b2[s.name(k)], base[s.name(k)])
		}
	}
	del := readDeleted(t, e, run2)
	if len(del) != 1 || del[s.name(a3)].Run != run1 {
		t.Errorf("deletions %v, want only %s", del, a3)
	}
}

// -max-bytes takes candidates from the earlier run's cursor, wrapping
// round, and always at least one.
func TestPackSinceMaxBytes(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	var k []string
	for _, n := range []string{"b", "c", "d", "e", "f"} {
		k = append(k, s.put(n, testData(1000, uint64(len(k)))))
	}

	run1 := e.Key("run1/")
	r := mustPack(t, s, run1, "-max-bytes", "2500")
	m1 := getManifest(t, e, run1)
	sameNames(t, "run 1", memberNames(m1), s.name(k[0]), s.name(k[1]))
	if m1.Run.Cursor != s.name(k[2]) || m1.Run.Deferred != 3 || m1.Run.DeferredBytes != 3000 || m1.Run.MaxBytes != 2500 {
		t.Errorf("run record cursor %q deferred %d (%d) max %d", m1.Run.Cursor, m1.Run.Deferred,
			m1.Run.DeferredBytes, m1.Run.MaxBytes)
	}
	if !strings.Contains(r.Stderr, "3 deferred ("+bytesize.Size(3000).String()+")") {
		t.Errorf("closing line:\n%s", r.Stderr)
	}
	if len(readBaseline(t, e, run1)) != 2 {
		t.Error("deferred objects are in the baseline")
	}

	// a budget that two objects fill exactly takes both
	run2 := e.Key("run2/")
	mustPack(t, s, run2, "-since", run1, "-max-bytes", "2000")
	sameNames(t, "run 2", memberNames(getManifest(t, e, run2)), s.name(k[2]), s.name(k[3]))

	// a new object before the cursor is reached by wrapping round, and a
	// change to one already packed counts against the budget too
	early := s.put("a", testData(1000, 9))
	s.put("b", testData(1000, 10))
	run3 := e.Key("run3/")
	mustPack(t, s, run3, "-since", run2, "-max-bytes", "2500")
	m3 := getManifest(t, e, run3)
	sameNames(t, "run 3", memberNames(m3), s.name(early), s.name(k[4]))
	if m3.Run.Cursor != s.name(k[0]) || m3.Run.Deferred != 1 {
		t.Errorf("run 3 cursor %q deferred %d", m3.Run.Cursor, m3.Run.Deferred)
	}

	run4 := e.Key("run4/")
	mustPack(t, s, run4, "-since", run3, "-max-bytes", "2500")
	m4 := getManifest(t, e, run4)
	sameNames(t, "run 4", memberNames(m4), s.name(k[0]))
	if m4.Run.Cursor != "" || m4.Run.Deferred != 0 {
		t.Errorf("run 4 cursor %q deferred %d", m4.Run.Cursor, m4.Run.Deferred)
	}
	b4 := readBaseline(t, e, run4)
	if len(b4) != 6 {
		t.Errorf("baseline has %d records, want all 6", len(b4))
	}

	// an object bigger than the budget is taken on its own
	big := s.put("g", testData(5000, 11))
	run5 := e.Key("run5/")
	r = mustPack(t, s, run5, "-since", run4, "-max-bytes", "1000")
	sameNames(t, "run 5", memberNames(getManifest(t, e, run5)), s.name(big))
	if !strings.Contains(r.Stderr, "taken all the same") {
		t.Errorf("no word that the budget was exceeded:\n%s", r.Stderr)
	}
}

// When the budget runs out before the end of the listing, the candidates
// before the cursor wait for the next run, even one small enough to fit.
func TestPackSinceMaxBytesNoWrap(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("b", testData(1000, 1))
	c := s.put("c", testData(1000, 2))
	d := s.put("d", testData(5000, 3))
	run1 := e.Key("run1/")
	mustPack(t, s, run1, "-max-bytes", "1500")
	small := s.put("a", testData(100, 4))
	run2 := e.Key("run2/")
	mustPack(t, s, run2, "-since", run1, "-max-bytes", "1500")
	m := getManifest(t, e, run2)
	sameNames(t, "run 2", memberNames(m), s.name(c))
	if m.Run.Cursor != s.name(d) || m.Run.Deferred != 2 || m.Run.DeferredBytes != 5100 {
		t.Errorf("cursor %q deferred %d (%d), want %q and 2 (5100); %s waits", m.Run.Cursor,
			m.Run.Deferred, m.Run.DeferredBytes, s.name(d), s.name(small))
	}
}

// A candidate that is skipped keeps its earlier record.
func TestPackSinceSkippedKeepsRecord(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	k := s.put("k", []byte("v1"))
	run1 := e.Key("run1/")
	mustPack(t, s, run1)
	s.put("k", []byte("v2"))
	var once sync.Once
	s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && r.Key == k {
			once.Do(func() { s.f.PutRaw(e.Bucket, k, []byte("v3")) })
		}
		return nil
	})
	run2 := e.Key("run2/")
	mustPack(t, s, run2, "-since", run1)
	if sk := skipsByReason(getManifest(t, e, run2)); sk[s.name(k)] != packmanifest.SkipChanged {
		t.Fatalf("skips %v", sk)
	}
	if b := readBaseline(t, e, run2); b[s.name(k)] != readBaseline(t, e, run1)[s.name(k)] {
		t.Errorf("a skipped object's record changed: %+v", b[s.name(k)])
	}
}

// -since refuses what it cannot follow.
func TestPackSinceRefuses(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("a", []byte("a"))

	local := e.Key("local/")
	_, paths := packTree(t, []packFile{{"f", []byte("x")}})
	if r := runCLI(t, e, nulList(paths...), packArgs(e, local)...); r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	urls := e.Key("urls/")
	if r := runCLI(t, e, []byte(s.url("a")+"\n"), packArgs(e, urls, "-input-format", "s3url-lines")...); r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	good := e.Key("good/")
	mustPack(t, s, good)
	other := e.Key("other/")
	s.f.PutRaw(e.Bucket, e.Key("othersrc/x"), []byte("x"))
	if r := runCLI(t, e, nil, packArgs(e, other, "-source", "s3://"+e.Bucket+"/"+e.Key("othersrc/"))...); r.Code != exitOK {
		t.Fatal(r.Stderr)
	}
	// another run's baseline, valid but not the one its manifest names
	tampered := e.Key("tampered/")
	mustPack(t, s, tampered)
	put(t, e, tampered+packmanifest.BaselineName, e.Get(t, good+packmanifest.BaselineName))
	// a run of this source from before baselines, and one whose baseline
	// names an object outside the source
	gzObject := func(recs ...any) ([]byte, string) {
		mw, err := packmanifest.NewWriter(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer mw.Discard()
		for _, r := range recs {
			mw.Write(r)
		}
		fh, err := mw.Finish()
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(fh)
		return b, mw.SHA256()
	}
	nobase := e.Key("nobase/")
	b, _ := gzObject(packmanifest.RunRecord{Type: packmanifest.TypeRun, Format: packmanifest.FormatVersion,
		Bucket: e.Bucket, Prefix: nobase, Source: s.url("")})
	put(t, e, nobase+packmanifest.FileName, b)
	foreign := e.Key("foreign/")
	fb, fsum := gzObject(packmanifest.BaselineRecord{Key: e.Bucket + "/elsewhere", ETag: "x", Run: foreign})
	put(t, e, foreign+packmanifest.BaselineName, fb)
	b, _ = gzObject(packmanifest.RunRecord{Type: packmanifest.TypeRun, Format: packmanifest.FormatVersion,
		Bucket: e.Bucket, Prefix: foreign, Source: s.url(""), BaselineSHA256: fsum})
	put(t, e, foreign+packmanifest.FileName, b)

	for _, tc := range []struct {
		since, want string
	}{
		{e.Key("never/"), "has no manifest"},
		{local, "read from local files, not"},
		{nobase, "has no baseline"},
		{foreign, "which is not under"},
		{urls, "read from a list of s3:// URLs, not"},
		{other, "a run follows only a baseline of the same source"},
		{tampered, "but its run's manifest records"},
	} {
		prefix := e.Key("run-" + strings.Trim(filepath.Base(tc.since), "/") + "/")
		r := packS3(t, s, prefix, nil, "-since", tc.since)
		if r.Code != exitFailure || !strings.Contains(r.Stderr, tc.want) {
			t.Errorf("-since %s: exit %d, want %d and %q\n%s", tc.since, r.Code, exitFailure, tc.want, r.Stderr)
		}
		if keys := e.List(t); containsPrefix(keys, prefix) {
			t.Errorf("-since %s: a refused run wrote under %s", tc.since, prefix)
		}
	}
}

func containsPrefix(keys []string, prefix string) bool {
	for _, k := range keys {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	return false
}

func TestPackSinceUsage(t *testing.T) {
	src := "s3://other/src/"
	base := []string{"-bucket", "b", "-pack", "-run-prefix", "p/"}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{append(base, "-since", "q"), "ends in '/'"},
		{append(base, "-since", "p/"), "this run's own -run-prefix"},
		{append(base, "-since", "q/", "-tombstones", "t"), "cannot be combined with -tombstones"},
		{append(base[:3:3], "-run-prefix", "p.patch-1/", "-patches", "p/", "-since", "q/"), "cannot be combined with -patches"},
		{[]string{"-bucket", "b", "-key", "k", "-since", "q/"}, "-since is for -pack"},
		{append(base, "-max-bytes", "1GiB"), "-max-bytes: for reading from S3 only"},
		{append(base, "-input-format", "s3url", "-since", "q/"), "a list of URLs is a run of its own"},
		{append(base, "-input-format", "s3url", "-max-bytes", "1GiB"), "a list of URLs is a run of its own"},
		{append(base, "-source", src, "-since", "q"), "ends in '/'"},
		{append(base, "-source", src, "-since", "p/"), "this run's own -run-prefix"},
	} {
		r := runCLI(t, nil, nil, tc.args...)
		if r.Code != exitUsage || !strings.Contains(r.Stderr, tc.want) {
			t.Errorf("%q: exit %d, want %d and %q\nstderr: %s", tc.args, r.Code, exitUsage, tc.want, r.Stderr)
		}
	}
}

// A run that failed after writing its baseline is resumed over it, and the
// baseline counts the members of the volumes it kept.
func TestPackSinceResume(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	for i := 0; i < 3; i++ {
		s.put(string(rune('a'+i)), testData(5<<20, uint64(i)))
	}
	run1 := e.Key("run1/")
	mustPack(t, s, run1)
	for i := 0; i < 3; i++ {
		s.put(string(rune('a'+i)), testData(5<<20, uint64(10+i)))
	}

	run2 := e.Key("run2/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := []string{"-since", run1, "-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1"}

	// first the second volume fails, so the first is kept
	failVolume(s.f, "vol_000002.tar")
	if r := packS3(t, s, run2, nil, args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	// then the manifest fails, after the baseline is written
	s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpPutObject && strings.HasSuffix(r.Key, "/"+packmanifest.FileName) {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	})
	if r := packS3(t, s, run2, nil, append(args, "-resume")...); r.Code != exitFailure {
		t.Fatalf("second attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	if !e.Exists(t, run2+packmanifest.BaselineName) {
		t.Fatal("the second attempt wrote no baseline before its manifest")
	}
	s.f.SetFault(nil)

	// another -since, or another budget, is another run
	other := append(append([]string{}, args...), "-resume")
	other[1] = e.Key("other/")
	if r := packS3(t, s, run2, nil, other...); r.Code != exitFailure || !strings.Contains(r.Stderr, "written by a run -since") {
		t.Errorf("resume with another -since: exit %d\n%s", r.Code, r.Stderr)
	}
	if r := packS3(t, s, run2, nil, append(args, "-resume", "-max-bytes", "1GiB")...); r.Code != exitFailure ||
		!strings.Contains(r.Stderr, "-max-bytes") {
		t.Errorf("resume with another -max-bytes: exit %d\n%s", r.Code, r.Stderr)
	}
	if r := packS3(t, s, run2, nil, append(args, "-resume")...); r.Code != exitOK {
		t.Fatalf("third attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, run2)
	if m.Run.ResumedVolumes == 0 || len(m.Members) != 3 {
		t.Fatalf("resumed %d volumes, %d members", m.Run.ResumedVolumes, len(m.Members))
	}
	b := readBaseline(t, e, run2)
	for _, mem := range m.Members {
		if rec := b[mem.Name()]; rec.Run != run2 || rec.Key != mem.Key || rec.ETag != *mem.SourceETag {
			t.Errorf("%s: %+v, want this run's copy", mem.Name(), rec)
		}
	}
}
