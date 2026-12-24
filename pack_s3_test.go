package main

import (
	"bytes"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

// s3Source is a set of source objects in the test bucket, under a prefix
// apart from the run's.
type s3Source struct {
	e      *testS3
	f      *s3fake.Server
	prefix string // the source prefix, under the test's prefix
	data   map[string][]byte
}

func newS3Source(t *testing.T, e *testS3) *s3Source {
	t.Helper()
	return &s3Source{e: e, f: e.requireFake(t), prefix: e.Key("src/"), data: map[string][]byte{}}
}

// put stores rel under the source prefix and returns its key.
func (s *s3Source) put(rel string, data []byte) string {
	k := s.prefix + rel
	s.f.PutRaw(s.e.Bucket, k, data)
	s.data[k] = data
	return k
}

// url is the s3:// URL of the source prefix, or of rel under it.
func (s *s3Source) url(rel string) string {
	return "s3://" + s.e.Bucket + "/" + s.prefix + rel
}

// name is a source key's member name.
func (s *s3Source) name(key string) string {
	return s.e.Bucket + "/" + key
}

// packS3 packs from the source listing into prefix.
func packS3(t *testing.T, s *s3Source, prefix string, stdin []byte, extra ...string) cliResult {
	t.Helper()
	args := packArgs(s.e, prefix, append([]string{"-source", s.url("")}, extra...)...)
	return runCLI(t, s.e, stdin, args...)
}

// memberNames lists a manifest's member names in order.
func memberNames(m *packmanifest.Manifest) []string {
	var out []string
	for _, mem := range m.Members {
		out = append(out, mem.Name())
	}
	return out
}

// skipsByReason maps skipped names to their reasons.
func skipsByReason(m *packmanifest.Manifest) map[string]string {
	out := map[string]string{}
	for _, s := range m.Skipped {
		n := s.Name()
		if n == "" {
			n = s.Path
		}
		out[n] = s.Reason
	}
	return out
}

// extractS3 extracts member from the run in prefix and returns its bytes.
func extractS3(t *testing.T, e *testS3, prefix, member string) ([]byte, cliResult) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "out")
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-run-prefix", prefix, "-member", member, "-o", out)
	if r.Code != exitOK {
		return nil, r
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	return b, r
}

// A listing is packed in key order, recorded as format 3 with its source,
// and each member extracts by key, by name and by s3:// URL.
func TestPackS3RoundTrip(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	keys := []string{
		s.put("a/empty", nil),
		s.put("a/one", []byte{7}),
		s.put("b/block", testData(tarBlock, 1)),
		s.put("b/3mib", testData(3<<20, 2)),
		s.put("c/café/日本.bin", testData(1000, 3)),
		s.put("d/with space and %25", testData(10, 4)),
	}
	marker := s.put("dir/", nil) // a directory marker
	sort.Strings(keys)
	prefix := e.Key("run/")

	r := packS3(t, s, prefix, nil)
	if r.Code != exitOK {
		t.Fatalf("pack: exit %d\n%s", r.Code, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "reading "+s.url("")+" from ") {
		t.Errorf("no line saying what is read from where:\n%s", r.Stderr)
	}

	m := getManifest(t, e, prefix)
	if m.Run.Format != packmanifest.FormatVersion || m.Run.Source != s.url("") {
		t.Errorf("run record format %d source %q, want %d %q", m.Run.Format, m.Run.Source,
			packmanifest.FormatVersion, s.url(""))
	}
	var want []string
	for _, k := range keys {
		want = append(want, s.name(k))
	}
	if got := memberNames(m); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("members\n%q\nwant\n%q", got, want)
	}
	if sk := skipsByReason(m); len(sk) != 1 || sk[s.name(marker)] != packmanifest.SkipNotRegular {
		t.Errorf("skips %v, want only the directory marker as not-regular", sk)
	}

	for i, mem := range m.Members {
		k := keys[i]
		if mem.SourceETag == nil || *mem.SourceETag == "" || strings.Contains(*mem.SourceETag, `"`) {
			t.Errorf("%s: source_etag %v, want the unquoted ETag", k, mem.SourceETag)
		}
		if mem.VersionID != nil {
			t.Errorf("%s: version_id %q in an unversioned bucket", k, *mem.VersionID)
		}
		if mem.SourceChecksum != "" {
			t.Errorf("%s: source_checksum %q with none reported", k, mem.SourceChecksum)
		}
		for _, by := range []string{mem.Key, mem.Name(), "s3://" + mem.Name()} {
			got, r := extractS3(t, e, prefix, by)
			if r.Code != exitOK {
				t.Errorf("extract %q: exit %d\n%s", by, r.Code, r.Stderr)
				continue
			}
			if !bytes.Equal(got, s.data[k]) {
				t.Errorf("extract %q returned other bytes", by)
			}
		}
	}

	// the volumes are ordinary standalone tars
	vols := map[string][]byte{}
	for _, v := range m.Volumes {
		vols[v.Key] = e.Get(t, v.Key)
	}
	wantData := map[string][]byte{}
	for _, mem := range m.Members {
		wantData[mem.Key] = s.data[strings.TrimPrefix(mem.Name(), e.Bucket+"/")]
	}
	for k, body := range vols {
		var in []packmanifest.MemberRecord
		for _, mem := range m.Members {
			if mem.Volume == k {
				in = append(in, mem)
			}
		}
		checkStandaloneTar(t, k, body, in, wantData)
	}
}

// A local run still writes format 2 and no source.
func TestPackLocalFormat(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"f", []byte("x")}})
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if m.Run.Format != packmanifest.FormatVersion || m.Run.Source != "" {
		t.Errorf("format %d source %q, want %d and none", m.Run.Format, m.Run.Source, packmanifest.FormatVersion)
	}
}

// A versioned source records the version read, and a FULL_OBJECT checksum
// the server reports is checked and recorded.
func TestPackS3VersionAndChecksum(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.f.EnableVersioning(e.Bucket)
	plain := s.put("plain", []byte("plain"))
	summed := s.prefix + "summed"
	s.data[summed] = testData(5000, 1)
	s.f.PutRawChecksum(e.Bucket, summed, s.data[summed], "SHA256")
	// a composite checksum is not one s3up can compare
	parts := s.prefix + "parts"
	pp := [][]byte{testData(100, 2), testData(50, 3)}
	s.data[parts] = append(append([]byte{}, pp[0]...), pp[1]...)
	s.f.PutRawParts(e.Bucket, parts, pp, "SHA256")

	// the large one is streamed, the rest prefetched
	defer func(n int64) { prefetchMax = n }(prefetchMax)
	prefetchMax = 1000

	prefix := e.Key("run/")
	if r := packS3(t, s, prefix, nil); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	got := map[string]packmanifest.MemberRecord{}
	for _, mem := range m.Members {
		got[strings.TrimPrefix(mem.Name(), e.Bucket+"/")] = mem
	}
	for _, k := range []string{plain, summed, parts} {
		mem, ok := got[k]
		if !ok {
			t.Fatalf("%s not packed", k)
		}
		vs := s.f.Versions(e.Bucket, k)
		if mem.VersionID == nil || *mem.VersionID != vs[len(vs)-1].VersionID {
			t.Errorf("%s: version_id %v, want %q", k, mem.VersionID, vs[len(vs)-1].VersionID)
		}
	}
	if c := got[summed].SourceChecksum; c != "SHA256" {
		t.Errorf("source_checksum %q, want SHA256", c)
	}
	for _, k := range []string{plain, parts} {
		if c := got[k].SourceChecksum; c != "" {
			t.Errorf("%s: source_checksum %q, want none", k, c)
		}
	}

	// small and prefetched, checked the same way
	e2 := newTestS3(t)
	s2 := newS3Source(t, e2)
	small := s2.prefix + "small"
	s2.f.PutRawChecksum(e2.Bucket, small, []byte("small"), "CRC32C")
	p2 := e2.Key("run/")
	if r := packS3(t, s2, p2, nil); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	if c := getManifest(t, e2, p2).Members[0].SourceChecksum; c != "CRC32C" {
		t.Errorf("prefetched source_checksum %q, want CRC32C", c)
	}
}

// A FULL_OBJECT checksum that does not match the bytes fails the volume,
// whether the member was prefetched or streamed.
func TestPackS3ChecksumMismatch(t *testing.T) {
	for _, streamed := range []bool{false, true} {
		name := "prefetched"
		if streamed {
			name = "streamed"
		}
		t.Run(name, func(t *testing.T) {
			e := newTestS3(t)
			s := newS3Source(t, e)
			k := s.prefix + "bad"
			s.f.PutRawChecksum(e.Bucket, k, testData(5000, 1), "SHA256")
			s.put("good", []byte("good"))
			if streamed {
				defer func(n int64) { prefetchMax = n }(prefetchMax)
				prefetchMax = 1000
			}
			s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpGetObject && r.Key == k {
					return &s3fake.FaultAction{CorruptChecksum: true}
				}
				return nil
			})
			prefix := e.Key("run/")
			r := packS3(t, s, prefix, nil)
			if r.Code != exitFailure {
				t.Fatalf("exit %d, want %d\n%s", r.Code, exitFailure, r.Stderr)
			}
			if !strings.Contains(r.Stderr, "checksum") {
				t.Errorf("the failure does not mention the checksum:\n%s", r.Stderr)
			}
			if e.Exists(t, prefix+packmanifest.FileName) {
				t.Error("a manifest was written for a failed volume")
			}
		})
	}
}

// Filters select from the listing, the first that matches deciding.
func TestPackS3Filters(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	old := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, rel := range []string{"keep/a.jpg", "keep/sub/b.jpg", "keep/c.txt", "keep/big.jpg", "keep/old.jpg", "other/d.jpg"} {
		size := 10
		if strings.Contains(rel, "big") {
			size = 5000
		}
		k := s.put(rel, testData(size, 1))
		if strings.Contains(rel, "old") {
			s.f.SetModified(e.Bucket, k, old)
		}
	}
	prefix := e.Key("run/")
	r := packS3(t, s, prefix, nil,
		"-exclude", "**/sub/**", "-include", "/keep/**.jpg",
		"-max-size", "1000", "-newer", "2021-01-01")
	if r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if got, want := memberNames(m), []string{s.name(s.prefix + "keep/a.jpg")}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("members %q, want %q", got, want)
	}
	if len(m.Skipped) != 0 {
		t.Errorf("filtered objects are recorded as skipped: %+v", m.Skipped)
	}

	// patterns alone
	p1 := e.Key("run1/")
	if r := packS3(t, s, p1, nil, "-include", "/keep/*.txt"); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	if got, want := memberNames(getManifest(t, e, p1)), []string{s.name(s.prefix + "keep/c.txt")}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("-include alone: members %q, want %q", got, want)
	}

	// -older is exclusive, -newer inclusive, -min-size a floor
	e2 := newTestS3(t)
	s2 := newS3Source(t, e2)
	at := time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)
	k1 := s2.put("at", testData(10, 1))
	k2 := s2.put("before", testData(10, 1))
	k3 := s2.put("small", testData(1, 1))
	s2.f.SetModified(e2.Bucket, k1, at)
	s2.f.SetModified(e2.Bucket, k2, at.Add(-time.Second))
	s2.f.SetModified(e2.Bucket, k3, at)
	p2 := e2.Key("run/")
	if r := packS3(t, s2, p2, nil, "-newer", "2024-06-01", "-min-size", "2"); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	if got := memberNames(getManifest(t, e2, p2)); len(got) != 1 || got[0] != s2.name(k1) {
		t.Errorf("-newer kept %q, want only %q", got, s2.name(k1))
	}
	p3 := e2.Key("run2/")
	if r := packS3(t, s2, p3, nil, "-older", "2024-06-01T00:00:00Z"); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	if got := memberNames(getManifest(t, e2, p3)); len(got) != 1 || got[0] != s2.name(k2) {
		t.Errorf("-older kept %q, want only %q", got, s2.name(k2))
	}
}

// A list of URLs, NUL- or newline-separated, packs what it names in order;
// the missing, duplicates and the run's own prefix are skipped.
func TestPackS3URLList(t *testing.T) {
	for _, format := range []string{"s3url", "s3url-lines"} {
		t.Run(format, func(t *testing.T) {
			e := newTestS3(t)
			s := newS3Source(t, e)
			ka := s.put("a", []byte("a"))
			kb := s.put("b", testData(3000, 1))
			kc := s.put("c", []byte("c"))
			prefix := e.Key("run/")
			inRun := "s3://" + e.Bucket + "/" + prefix + "x"
			urls := []string{s.url("c"), s.url("gone"), s.url("a"), s.url("c"), inRun, s.url("b")}
			sep := "\x00"
			if format == "s3url-lines" {
				sep = "\n"
			}
			stdin := []byte(strings.Join(urls, sep) + sep)
			r := runCLI(t, e, stdin, packArgs(e, prefix, "-input-format", format, "-min-size", "1", "-max-size", "2000")...)
			if r.Code != exitFailure {
				// the entry inside the run prefix is an error skip
				t.Fatalf("exit %d, want %d\n%s", r.Code, exitFailure, r.Stderr)
			}
			m := getManifest(t, e, prefix)
			if m.Run.Source != "s3url" {
				t.Errorf("source %q, want s3url", m.Run.Source)
			}
			if got, want := memberNames(m), []string{s.name(kc), s.name(ka)}; strings.Join(got, ",") != strings.Join(want, ",") {
				t.Errorf("members %q, want %q (b is over -max-size)", got, want)
			}
			sk := skipsByReason(m)
			if sk[s.name(s.prefix+"gone")] != packmanifest.SkipMissing {
				t.Errorf("missing object: skips %v", sk)
			}
			if sk[s.name(kc)] != packmanifest.SkipDuplicate {
				t.Errorf("duplicate: skips %v", sk)
			}
			if sk[inRun] != packmanifest.SkipError {
				t.Errorf("inside the run prefix: skips %v", sk)
			}
			if _, ok := sk[s.name(kb)]; ok {
				t.Errorf("a filtered object is recorded as skipped: %v", sk)
			}

			// with -skipped-ok the run succeeds
			p2 := e.Key("run2/")
			r = runCLI(t, e, stdin, packArgs(e, p2, "-input-format", format, "-skipped-ok")...)
			if r.Code != exitOK {
				t.Errorf("-skipped-ok: exit %d\n%s", r.Code, r.Stderr)
			}
		})
	}
}

// Many small members are fetched several at a time.
func TestPackS3Prefetch(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	for i := 0; i < 64; i++ {
		s.put(strings.Repeat("x", i%7)+string(rune('a'+i%26))+"-"+time.Duration(i).String(), testData(100+i, uint64(i)))
	}
	s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject {
			return &s3fake.FaultAction{Delay: 20 * time.Millisecond}
		}
		return nil
	})
	prefix := e.Key("run/")
	if r := packS3(t, s, prefix, nil, "-concurrent-objects", "1"); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != 64 {
		t.Fatalf("%d members, want 64", len(m.Members))
	}
	if p := s.f.PeakConcurrency(s3fake.OpGetObject); p < 2 || p > prefetchCount {
		t.Errorf("peak GetObject concurrency %d, want 2..%d", p, prefetchCount)
	}
	for _, mem := range m.Members[:5] {
		got, r := extractS3(t, e, prefix, mem.Key)
		if r.Code != exitOK || !bytes.Equal(got, s.data[strings.TrimPrefix(mem.Name(), e.Bucket+"/")]) {
			t.Errorf("extract %s: exit %d\n%s", mem.Key, r.Code, r.Stderr)
		}
	}
}

// An object that changes between the listing and the read is skipped as
// changed; one that changes partway through a streamed read fails the
// volume.
func TestPackS3Changed(t *testing.T) {
	t.Run("before open", func(t *testing.T) {
		for _, streamed := range []bool{false, true} {
			e := newTestS3(t)
			s := newS3Source(t, e)
			k := s.put("changes", testData(5000, 1))
			s.put("stays", []byte("stays"))
			if streamed {
				defer func(n int64) { prefetchMax = n }(prefetchMax)
				prefetchMax = 1000
			}
			s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpGetObject && r.Key == k && r.Attempt == 1 {
					s.f.PutRaw(e.Bucket, k, testData(5000, 2))
				}
				return nil
			})
			prefix := e.Key("run/")
			r := packS3(t, s, prefix, nil)
			if r.Code != exitOK {
				t.Fatalf("streamed=%v: exit %d\n%s", streamed, r.Code, r.Stderr)
			}
			m := getManifest(t, e, prefix)
			if sk := skipsByReason(m); sk[s.name(k)] != packmanifest.SkipChanged || len(m.Members) != 1 {
				t.Errorf("streamed=%v: skips %v members %q", streamed, sk, memberNames(m))
			}
		}
	})
	t.Run("mid read", func(t *testing.T) {
		e := newTestS3(t)
		s := newS3Source(t, e)
		k := s.put("changes", testData(50000, 1))
		defer func(n int64) { prefetchMax = n }(prefetchMax)
		prefetchMax = 1000
		s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpGetObject && r.Key == k && r.Attempt == 1 {
				return &s3fake.FaultAction{TruncateBody: 20000}
			}
			if r.Op == s3fake.OpGetObject && r.Key == k && r.Attempt == 2 {
				s.f.PutRaw(e.Bucket, k, testData(50000, 2))
			}
			return nil
		})
		prefix := e.Key("run/")
		r := packS3(t, s, prefix, nil)
		if r.Code != exitFailure {
			t.Fatalf("exit %d, want %d\n%s", r.Code, exitFailure, r.Stderr)
		}
		if e.Exists(t, prefix+packmanifest.FileName) {
			t.Error("a manifest was written for a failed volume")
		}
	})
	t.Run("resumed read", func(t *testing.T) {
		// a broken read of an unchanged object resumes where it left off
		e := newTestS3(t)
		s := newS3Source(t, e)
		k := s.put("breaks", testData(50000, 1))
		defer func(n int64) { prefetchMax = n }(prefetchMax)
		prefetchMax = 1000
		s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpGetObject && r.Key == k && r.Attempt == 1 {
				return &s3fake.FaultAction{TruncateBody: 20000}
			}
			return nil
		})
		prefix := e.Key("run/")
		if r := packS3(t, s, prefix, nil); r.Code != exitOK {
			t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
		}
		got, r := extractS3(t, e, prefix, s.name(k))
		if r.Code != exitOK || !bytes.Equal(got, s.data[k]) {
			t.Errorf("extract: exit %d\n%s", r.Code, r.Stderr)
		}
	})
}

// Members are spilled from memory as volumes finish, and the manifest still
// lists them all, in order, across volumes.
func TestPackS3ManyVolumes(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	var keys []string
	for i := 0; i < 5; i++ {
		keys = append(keys, s.put(string(rune('a'+i)), testData(5<<20, uint64(i))))
		keys = append(keys, s.put(string(rune('a'+i))+"-small", testData(10, uint64(i))))
	}
	sort.Strings(keys)
	prefix := e.Key("run/")
	if r := packS3(t, s, prefix, nil, "-concurrent-objects", "2"); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Volumes) < 3 {
		t.Errorf("%d volumes, want several", len(m.Volumes))
	}
	var want []string
	for _, k := range keys {
		want = append(want, s.name(k))
	}
	if got := memberNames(m); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("members\n%q\nwant\n%q", got, want)
	}
	n := 0
	for _, v := range m.Volumes {
		n += v.Members
	}
	if n != len(keys) || m.Run.Members != len(keys) {
		t.Errorf("volumes count %d members, run %d, want %d", n, m.Run.Members, len(keys))
	}
}

// A key whose member name runs past 1,024 bytes, with components longer
// than tar allows, is packed and extracts.
func TestPackS3LongKey(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	rel := strings.Repeat("é", 300) + "/" + strings.Repeat("k", 1024-len(s.prefix)-601)
	k := s.put(rel, []byte("long"))
	if len(s.name(k)) <= 1024 {
		t.Fatalf("name is %d bytes; the test wants more than 1024", len(s.name(k)))
	}
	prefix := e.Key("run/")
	if r := packS3(t, s, prefix, nil); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	got, r := extractS3(t, e, prefix, "s3://"+s.name(k))
	if r.Code != exitOK || string(got) != "long" {
		t.Errorf("extract: exit %d %q\n%s", r.Code, got, r.Stderr)
	}
}

// A journal written by a run reading another source is refused.
func TestPackS3ResumeOtherSource(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	for i := 0; i < 3; i++ {
		s.put(string(rune('a'+i)), testData(5<<20, uint64(i)))
	}
	failVolume(s.f, "vol_000002.tar")
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	r := packS3(t, s, prefix, nil, "-run-id", testRunID, "-journal", journal, "-concurrent-objects", "1")
	if r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	s.f.SetFault(nil)

	other := e.Key("other/")
	s.f.PutRaw(e.Bucket, other+"z", []byte("z"))
	before := snapshot(t, e, prefix, journal)
	r = runCLI(t, e, nil, packArgs(e, prefix, "-source", "s3://"+e.Bucket+"/"+other,
		"-resume", "-run-id", testRunID, "-journal", journal)...)
	want := "it was written by a run reading from " + s.url("") + ", not s3://" + e.Bucket + "/" + other
	if r.Code != exitFailure || !strings.Contains(r.Stderr, want) {
		t.Errorf("exit %d, want %d and %q\n%s", r.Code, exitFailure, want, r.Stderr)
	}
	sameSnapshot(t, before, snapshot(t, e, prefix, journal))

	// and the same source resumes
	r = packS3(t, s, prefix, nil, "-resume", "-run-id", testRunID, "-journal", journal)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	if m := getManifest(t, e, prefix); len(m.Members) != 3 {
		t.Errorf("%d members after resume, want 3", len(m.Members))
	}
}

func TestPackS3UsageErrors(t *testing.T) {
	src := "s3://other/src/"
	base := []string{"-bucket", "b", "-pack", "-run-prefix", "p/"}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-bucket", "b", "-source", src, "file"}, "takes no file names"},
		{[]string{"-bucket", "b", "-key", "k", "-input-format", "s3url"}, "a prefix ending in '/'"},
		{append(base, "-source", src, "--", "find", "."), "a command after --"},
		{append(base, "-source", src, "-tombstones", "t.jsonl"), "-tombstones cannot"},
		{[]string{"-bucket", "b", "-pack", "-run-prefix", "x.patch-1/", "-source", src, "-patches", "x/"}, "-patches cannot"},
		{append(base, "-source", src, "-input-format", "s3url"), "lists its own inputs"},
		{append(base, "-input-format", "s3url", "-include", "*.jpg"), "-include and -exclude filter a -source listing"},
		{append(base, "-include", "*.jpg"), "-include and -exclude: only with -source"},
		{append(base, "-min-size", "1"), "-min-size, -max-size, -newer and -older: for reading from S3 only"},
		{append(base, "-newer", "2026-01-01"), "-min-size, -max-size, -newer and -older: for reading from S3 only"},
		{append(base, "-source-profile", "x"), "-source-profile: for reading from S3 only"},
		{append(base, "-source-disable-path-style"), "-source-disable-path-style: for reading from S3 only"},
		{append(base, "-preserve-source-tags"), "-preserve-source-tags: for reading from S3 only"},
		{append(base, "-source", "s3://other/src"), "a prefix ending in '/'"},
		{append(base, "-source", "s3://b/"), "overlaps -run-prefix"},
		{append(base, "-source", "s3://b/p/sub/"), "overlaps -run-prefix"},
		{[]string{"-bucket", "b", "-pack", "-run-prefix", "p/sub/", "-source", "s3://b/p/"}, "overlaps -run-prefix"},
		{append(base, "-source", "http://x/"), "-source"},
		{append(base, "-recursive"), "-recursive"},
		{append(base, "-source", src, "-include", "a/"), "/**"},
		{append(base, "-source", src, "-newer", "yesterday"), "-newer"},
	} {
		r := runCLI(t, nil, nil, tc.args...)
		if r.Code != exitUsage || !strings.Contains(r.Stderr, tc.want) {
			t.Errorf("%q: exit %d, want %d and %q\nstderr: %s", tc.args, r.Code, exitUsage, tc.want, r.Stderr)
		}
	}
}

// A local patch of a run read from S3 is refused.
func TestPackS3NoPatch(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("a", []byte("a"))
	base := e.Key("run/")
	if r := packS3(t, s, base, nil); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	_, paths := packTree(t, []packFile{{"f", []byte("x")}})
	r := packPatch(t, e, base, "1", paths[0])
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "patching a run read from S3 is not supported") {
		t.Errorf("exit %d, want %d and the refusal\n%s", r.Code, exitFailure, r.Stderr)
	}
}

// A URL list's object records the version its HEAD found when the GET does
// not say.
func TestPackS3VersionFromHead(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.f.EnableVersioning(e.Bucket)
	k := s.put("v", []byte("v"))
	s.f.GetNoVersionID = true
	prefix := e.Key("run/")
	r := runCLI(t, e, []byte(s.url("v")+"\n"), packArgs(e, prefix, "-input-format", "s3url-lines")...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	vs := s.f.Versions(e.Bucket, k)
	if mem := getManifest(t, e, prefix).Members[0]; mem.VersionID == nil || *mem.VersionID != vs[len(vs)-1].VersionID {
		t.Errorf("version_id %v, want %q", mem.VersionID, vs[len(vs)-1].VersionID)
	}
}

// A member whose name is not its key, and is not a clean path, is found by
// its exact name.
func TestPackS3ExtractByExactName(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	k := s.put("a//b\x01c", []byte("odd"))
	prefix := e.Key("run/")
	if r := packS3(t, s, prefix, nil); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != 1 || m.Members[0].Name() != s.name(k) || m.Members[0].Key == s.name(k) {
		t.Fatalf("members %+v, want one named %q under another key", m.Members, s.name(k))
	}
	for _, by := range []string{s.name(k), "s3://" + s.name(k), m.Members[0].Key} {
		if got, r := extractS3(t, e, prefix, by); r.Code != exitOK || string(got) != "odd" {
			t.Errorf("extract %q: exit %d %q\n%s", by, r.Code, got, r.Stderr)
		}
	}
}

func wantHeaders(t *testing.T, mem packmanifest.MemberRecord, want map[string]string) {
	t.Helper()
	got, err := mem.Headers()
	if err != nil || !maps.Equal(got, want) {
		t.Errorf("%s: source_headers %q, %v, want %q", mem.Key, got, err, want)
	}
}

// The manifest records what the source stores with each object, whether it
// was fetched ahead or streamed, exactly; a local file has none.
func TestPackS3RecordsHeaders(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	defer func(n int64) { prefetchMax = n }(prefetchMax)
	prefetchMax = 1000
	all := http.Header{"Content-Type": {"text/html"}, "Cache-Control": {"no-store"},
		"Content-Disposition": {"inline"}, "Content-Encoding": {"gzip"}, "Content-Language": {"en"},
		"Expires": {"never"}, "X-Amz-Meta-Sample": {"s <17>"}, "X-Amz-Meta-Latin": {"caf\xe9"}}
	want := map[string]string{"content-type": "text/html", "cache-control": "no-store",
		"content-disposition": "inline", "content-encoding": "gzip", "content-language": "en",
		"expires": "never", "x-amz-meta-sample": "s <17>", "x-amz-meta-latin": "caf\xe9"}
	for rel, n := range map[string]int{"fetched": 10, "streamed": 5000, "empty": 0} {
		s.f.SetHeaders(e.Bucket, s.put(rel, testData(n, 1)), all)
	}
	s.f.SetHeaders(e.Bucket, s.put("plain", []byte("p")), http.Header{"X-Amz-Meta-Bad": {"a\nb"}})
	prefix := e.Key("run/")
	r := packS3(t, s, prefix, nil)
	if r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != 4 {
		t.Fatalf("%d members", len(m.Members))
	}
	for _, mem := range m.Members {
		if mem.Name() == s.name(s.prefix+"plain") {
			wantHeaders(t, mem, map[string]string{"content-type": "binary/octet-stream"})
			continue
		}
		wantHeaders(t, mem, want)
	}
	if want := "warning: " + s.url("plain") + ": the manifest leaves out 1 user metadata entries"; !strings.Contains(r.Stderr, want) {
		t.Errorf("no %q in:\n%s", want, r.Stderr)
	}
	if n := strings.Count(r.Stderr, "warning"); n != 1 {
		t.Errorf("%d warnings, want 1:\n%s", n, r.Stderr)
	}
}
