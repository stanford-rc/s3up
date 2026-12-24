package main

import (
	"bytes"
	"context"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/s3fake"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// uploadS3 uploads from the source listing to -key dst.
func uploadS3(t *testing.T, s *s3Source, dst string, stdin []byte, extra ...string) cliResult {
	t.Helper()
	args := append([]string{"-bucket", s.e.Bucket, "-key", dst, "-part-size", "5MiB", "-source", s.url("")}, extra...)
	return runCLI(t, s.e, stdin, args...)
}

// under lists the keys under prefix, without it.
func under(t *testing.T, e *testS3, prefix string) []string {
	t.Helper()
	var out []string
	for _, k := range e.List(t) {
		if strings.HasPrefix(k, prefix) {
			out = append(out, strings.TrimPrefix(k, prefix))
		}
	}
	return out
}

// Each listed object is copied to -key plus its key relative to -source,
// byte for byte and unchanged in form, and verified.
func TestUploadS3Listing(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("a", []byte("a"))
	s.put("sub/b", testData(1000, 1))
	s.put("odd//c/../d", []byte("odd"))
	s.put("big", testData(12<<20, 2)) // three parts
	s.put("dir/", nil)
	dst := e.Key("dst/")

	r := uploadS3(t, s, dst, nil, "-manifest", "json", "-concurrent-parts", "3")
	if r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "reading "+s.url("")+" from ") {
		t.Errorf("no line saying what is read from where:\n%s", r.Stderr)
	}
	sameNames(t, "copied", under(t, e, dst), "a", "big", "odd//c/../d", "sub/b")
	for rel, want := range map[string]string{"a": "a", "big": "big", "odd//c/../d": "odd//c/../d", "sub/b": "sub/b"} {
		if got := e.Get(t, dst+rel); !bytes.Equal(got, s.data[s.prefix+want]) {
			t.Errorf("%s holds other bytes", rel)
		}
	}
	if !strings.Contains(r.Stdout, dst+"big") {
		t.Errorf("-manifest does not list the copies:\n%s", r.Stdout)
	}
	if e.PendingUploads(t) != nil {
		t.Errorf("pending uploads: %v", e.PendingUploads(t))
	}
}

// A blank -key copies to the relative key itself, and filters choose what
// is copied.
func TestUploadS3Filters(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("x/1.jpg", testData(10, 1))
	s.put("x/2.txt", testData(10, 2))
	s.put("x/3.jpg", testData(5000, 3))
	dst := e.Key("dst/")
	r := uploadS3(t, s, dst, nil, "-include", "*.jpg", "-max-size", "100")
	if r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	sameNames(t, "copied", under(t, e, dst), "x/1.jpg")
}

// A list of URLs copies each object to -key plus its whole key; a missing
// object fails the run but not the others, and one listed twice is copied
// once.
func TestUploadS3URLList(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	ka := s.put("a", []byte("a"))
	kb := s.put("b", []byte("b"))
	s.put("c", testData(5000, 1)) // over -max-size
	dst := e.Key("dst/")
	stdin := []byte(strings.Join([]string{s.url("a"), s.url("gone"), s.url("b"), s.url("a"), s.url("c")}, "\n") + "\n")
	r := runCLI(t, e, stdin, "-bucket", e.Bucket, "-key", dst, "-input-format", "s3url-lines", "-max-size", "100")
	if r.Code != exitFailure {
		t.Fatalf("exit %d, want %d\n%s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, s.url("gone")+": no such object") || !strings.Contains(r.Stderr, "listed more than once") {
		t.Errorf("log:\n%s", r.Stderr)
	}
	sameNames(t, "copied", under(t, e, dst), ka, kb)
	if n := len(s.f.Calls(s3fake.OpPutObject)); n != 2 {
		t.Errorf("%d PutObject calls, want 2", n)
	}
}

// An object copied onto itself is refused.
func TestUploadS3OntoItself(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("a", []byte("a"))
	r := runCLI(t, e, nulList(s.url("a")), "-bucket", e.Bucket, "-input-format", "s3url")
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "copied onto itself") {
		t.Errorf("exit %d\n%s", r.Code, r.Stderr)
	}
}

// -encode-key applies to the destination key as it does to a file's.
func TestUploadS3EncodeKey(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("tab\there", []byte("t"))
	dst := e.Key("dst/")
	if r := uploadS3(t, s, dst, nil); r.Code != exitFailure {
		t.Errorf("a control character without -encode-key: exit %d\n%s", r.Code, r.Stderr)
	}
	if r := uploadS3(t, s, dst, nil, "-encode-key"); r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	sameNames(t, "copied", under(t, e, dst), "tab%09here")
}

// An object that changes before or while it is read, or does not match its
// FULL_OBJECT checksum, fails, leaving no object and no upload behind; the
// others are copied, and a broken read of an unchanged object resumes.
func TestUploadS3Failures(t *testing.T) {
	for _, tc := range []struct {
		name  string
		size  int
		fault func(s *s3Source, key string) func(s3fake.FaultReq) *s3fake.FaultAction
		want  string
		ok    bool
	}{
		{"changed before open", 1000, func(s *s3Source, key string) func(s3fake.FaultReq) *s3fake.FaultAction {
			var once sync.Once
			return func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpGetObject && r.Key == key {
					once.Do(func() { s.f.PutRaw(s.e.Bucket, key, []byte("new")) })
				}
				return nil
			}
		}, "changed", false},
		{"changed mid read", 12 << 20, func(s *s3Source, key string) func(s3fake.FaultReq) *s3fake.FaultAction {
			return func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpGetObject && r.Key == key {
					switch r.Attempt {
					case 1:
						return &s3fake.FaultAction{TruncateBody: 6 << 20}
					case 2:
						s.f.PutRaw(s.e.Bucket, key, testData(12<<20, 99))
					}
				}
				return nil
			}
		}, "changed", false},
		{"checksum", 12 << 20, func(s *s3Source, key string) func(s3fake.FaultReq) *s3fake.FaultAction {
			s.f.PutRawChecksum(s.e.Bucket, key, s.data[key], "SHA256")
			return func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpGetObject && r.Key == key {
					return &s3fake.FaultAction{CorruptChecksum: true}
				}
				return nil
			}
		}, "checksum", false},
		{"resumed", 12 << 20, func(s *s3Source, key string) func(s3fake.FaultReq) *s3fake.FaultAction {
			return func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpGetObject && r.Key == key && r.Attempt == 1 {
					return &s3fake.FaultAction{TruncateBody: 6 << 20}
				}
				return nil
			}
		}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			s := newS3Source(t, e)
			key := s.put("bad", testData(tc.size, 1))
			s.put("good", []byte("good"))
			s.f.SetFault(tc.fault(s, key))
			dst := e.Key("dst/")
			r := uploadS3(t, s, dst, nil)
			if tc.ok {
				if r.Code != exitOK {
					t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
				}
				if !bytes.Equal(e.Get(t, dst+"bad"), s.data[key]) {
					t.Error("the resumed copy holds other bytes")
				}
				return
			}
			if r.Code != exitFailure || !strings.Contains(r.Stderr, tc.want) {
				t.Errorf("exit %d, want %d and %q\n%s", r.Code, exitFailure, tc.want, r.Stderr)
			}
			sameNames(t, "copied", under(t, e, dst), "good")
			if p := e.PendingUploads(t); len(p) != 0 {
				t.Errorf("pending uploads: %v", p)
			}
		})
	}
}

func TestUploadS3Usage(t *testing.T) {
	src := "s3://other/src/"
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-bucket", "b", "-source", src, "file"}, "takes no file names"},
		{[]string{"-bucket", "b", "-source", src, "-key", "k"}, "a prefix ending in '/'"},
		{[]string{"-bucket", "b", "-source", src, "-since", "p/"}, "-since and -max-bytes are for -pack -source"},
		{[]string{"-bucket", "b", "-source", src, "-recursive"}, "-recursive walks local directories"},
		{[]string{"-bucket", "b", "-source", "s3://b/src/"}, "overlaps -key b/"},
		{[]string{"-bucket", "b", "-source", "s3://b/src/", "-key", "src/copy/"}, "overlaps -key"},
		{[]string{"-bucket", "b", "-source", "s3://b/src/copy/", "-key", "src/"}, "overlaps -key"},
		{[]string{"-bucket", "b", "-extract", "-run-prefix", "p/", "-member", "m", "-o", "x", "-source", src}, "not -extract"},
		{[]string{"-bucket", "b", "-input-format", "lines", "f"}, "-input-format must be"},
		{[]string{"-bucket", "b", "-source", src, "--", "true"}, "a command after --"},
	} {
		r := runCLI(t, nil, nil, tc.args...)
		if r.Code != exitUsage || !strings.Contains(r.Stderr, tc.want) {
			t.Errorf("%q: exit %d, want %d and %q\nstderr: %s", tc.args, r.Code, exitUsage, tc.want, r.Stderr)
		}
	}
}

// A listing that fails fails the run, after copying what it listed.
func TestUploadS3ListingFails(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.put("a", []byte("a"))
	s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpListObjectsV2 {
			return &s3fake.FaultAction{Status: 403, Code: "AccessDenied"}
		}
		return nil
	})
	r := uploadS3(t, s, e.Key("dst/"), nil, "-max-attempts", "1")
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "listing "+s.url("")) {
		t.Errorf("exit %d, want %d and the listing's error\n%s", r.Code, exitFailure, r.Stderr)
	}
}

// headers is what HEAD says is stored with key, besides its bytes.
func headers(t *testing.T, e *testS3, key string) (map[string]string, map[string]string) {
	t.Helper()
	out, err := e.Client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: &e.Bucket, Key: &key})
	if err != nil {
		t.Fatalf("HeadObject %s: %v", key, err)
	}
	h := map[string]string{}
	for k, v := range map[string]*string{
		"Content-Type": out.ContentType, "Cache-Control": out.CacheControl,
		"Content-Disposition": out.ContentDisposition, "Content-Encoding": out.ContentEncoding,
		"Content-Language": out.ContentLanguage, "Expires": out.ExpiresString,
	} {
		if aws.ToString(v) != "" {
			h[k] = *v
		}
	}
	return h, out.Metadata
}

// A copy keeps the source's content type, user metadata and other headers,
// however it is sent: a single PutObject, an empty one, or in parts.
func TestUploadS3KeepsHeaders(t *testing.T) {
	e := newTestS3(t)
	src, dst := e.Key("src/"), e.Key("dst/")
	expires := time.Date(2033, 12, 1, 16, 0, 0, 0, time.UTC)
	bodies := map[string][]byte{
		"page":   []byte("not really gzip"), // kept as it is, not unpacked
		"empty":  nil,
		"big.md": testData(10<<20+1, 1),
	}
	for name, body := range bodies {
		if _, err := e.Client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: &e.Bucket, Key: aws.String(src + name), Body: bytes.NewReader(body),
			ContentType:        aws.String("text/html; charset=utf-8"),
			CacheControl:       aws.String("max-age=60"),
			ContentDisposition: aws.String(`attachment; filename="a b"`),
			ContentEncoding:    aws.String("gzip"),
			ContentLanguage:    aws.String("en"),
			Expires:            &expires,
			Metadata:           map[string]string{"sample": "s-17", "note": "two words"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", dst, "-source", "s3://"+e.Bucket+"/"+src,
		"-part-size", "5MiB")
	if r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	for name, body := range bodies {
		wantH, wantM := headers(t, e, src+name)
		if len(wantH) != 6 || len(wantM) != 2 {
			t.Fatalf("%s: the source holds %q and %q", name, wantH, wantM)
		}
		gotH, gotM := headers(t, e, dst+name)
		if !maps.Equal(gotH, wantH) {
			t.Errorf("%s: headers %q, want %q", name, gotH, wantH)
		}
		if !maps.Equal(gotM, wantM) {
			t.Errorf("%s: metadata %q, want %q", name, gotM, wantM)
		}
		if !bytes.Equal(e.Get(t, dst+name), body) {
			t.Errorf("%s: other bytes", name)
		}
	}
	if strings.Contains(r.Stderr, "warning") {
		t.Errorf("a warning with nothing lost:\n%s", r.Stderr)
	}

	// and a pack's manifest records the same
	run := e.Key("run/")
	if r := runCLI(t, e, nil, packArgs(e, run, "-source", "s3://"+e.Bucket+"/"+src)...); r.Code != exitOK {
		t.Fatalf("pack: exit %d\n%s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, run)
	if len(m.Members) != len(bodies) {
		t.Errorf("packed %d members", len(m.Members))
	}
	for _, mem := range m.Members {
		h, meta := headers(t, e, strings.TrimPrefix(mem.Name(), e.Bucket+"/"))
		want := map[string]string{}
		for k, v := range h {
			want[strings.ToLower(k)] = v
		}
		for k, v := range meta {
			want["x-amz-meta-"+k] = v
		}
		wantHeaders(t, mem, want)
	}
}

// What cannot be stored again is left out with a warning, the encoding of
// an upload is not taken for the object's, -encode-key's metadata joins the
// source's, and -media-types does not override a source.
func TestUploadS3HeaderCorners(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	set := func(rel string, h http.Header) {
		s.f.SetHeaders(e.Bucket, s.put(rel, []byte(rel)), h)
	}
	set("odd.txt", http.Header{"Content-Type": {"text/x-odd"}, "Expires": {"never"},
		"Content-Encoding": {"aws-chunked, gzip"}, "X-Amz-Meta-Bad": {"a\nb"}, "X-Amz-Meta-Good": {"1"}})
	set("sent.txt", http.Header{"Content-Encoding": {"aws-chunked"}})
	set("tab\t", http.Header{"X-Amz-Meta-Good": {"2"}})
	types := filepath.Join(t.TempDir(), "types")
	if err := os.WriteFile(types, []byte(".txt\ttext/x-mine\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := e.Key("dst/")
	r := uploadS3(t, s, dst, nil, "-encode-key", "-media-types", types)
	if r.Code != exitOK {
		t.Fatalf("exit %d\n%s", r.Code, r.Stderr)
	}
	for _, want := range []string{
		"warning: " + s.url("odd.txt") + `: the copy leaves out its Expires header, "never"`,
		"warning: " + s.url("odd.txt") + ": the copy leaves out 1 user metadata entries",
	} {
		if !strings.Contains(r.Stderr, want) {
			t.Errorf("no %q in:\n%s", want, r.Stderr)
		}
	}
	if n := strings.Count(r.Stderr, "warning"); n != 2 {
		t.Errorf("%d warnings, want 2:\n%s", n, r.Stderr)
	}
	for _, tc := range []struct {
		key  string
		h, m map[string]string
	}{
		{"odd.txt", map[string]string{"Content-Type": "text/x-odd", "Content-Encoding": "gzip"}, map[string]string{"good": "1"}},
		{"sent.txt", map[string]string{"Content-Type": "binary/octet-stream"}, nil},
		{"tab%09", map[string]string{"Content-Type": "binary/octet-stream"},
			map[string]string{"good": "2", keyMetadata: encodedKeyMeta(dst+"tab\t", "")[keyMetadata]}},
	} {
		h, m := headers(t, e, dst+tc.key)
		if !maps.Equal(h, tc.h) || !maps.Equal(m, tc.m) {
			t.Errorf("%s: %q and %q, want %q and %q", tc.key, h, m, tc.h, tc.m)
		}
	}
}

// A source that reports no content type leaves the key's extension to
// decide it.
func TestStoredContentType(t *testing.T) {
	q := &queueUpload{key: "a.html", attrs: func() s3src.Attrs { return s3src.Attrs{CacheControl: "no-store"} }}
	if a := q.stored(); a.ContentType != MediaType("a.html") || a.CacheControl != "no-store" {
		t.Errorf("stored %+v", a)
	}
}
