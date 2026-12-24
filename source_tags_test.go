package main

import (
	"bytes"
	"context"
	"maps"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

func wantTags(t *testing.T, mem packmanifest.MemberRecord, want map[string]string) {
	t.Helper()
	got, err := mem.Tags()
	if err != nil || !maps.Equal(got, want) {
		t.Errorf("%s: source_tags %q, %v, want %q", mem.Key, got, err, want)
	}
}

func tagsOf(t *testing.T, e *testS3, key string) map[string]string {
	t.Helper()
	out, err := e.Client.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: &e.Bucket, Key: &key})
	if err != nil {
		t.Fatalf("GetObjectTagging %s: %v", key, err)
	}
	tags := map[string]string{}
	for _, tag := range out.TagSet {
		tags[*tag.Key] = *tag.Value
	}
	return tags
}

const tagsLost = "of the objects read have tags, which were not preserved; use -preserve-source-tags to preserve them"

// -preserve-source-tags gives a copy its source's tags, and records them in a pack's
// manifest; without it, both say how many objects lost theirs.
func TestSourceTags(t *testing.T) {
	e := newTestS3(t)
	src := e.Key("src/")
	want := map[string]map[string]string{
		"big":   {"project": "p-17"},
		"plain": {},
		"small": {"a key": "x + y = z", "empty": "", "path": "a/b:c@d"},
	}
	for name, tags := range want {
		body := []byte(name)
		if name == "big" {
			body = testData(10<<20+1, 1)
		}
		if _, err := e.Client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: &e.Bucket, Key: aws.String(src + name), Body: bytes.NewReader(body), Tagging: taggingHeader(tags),
		}); err != nil {
			t.Fatal(err)
		}
		if got := tagsOf(t, e, src+name); !maps.Equal(got, tags) {
			t.Fatalf("%s: the source holds %q, want %q", name, got, tags)
		}
	}
	from := []string{"-source", "s3://" + e.Bucket + "/" + src}

	for _, keep := range []bool{true, false} {
		args, dst, run := from, e.Key("dropped/"), e.Key("run-dropped/")
		if keep {
			args, dst, run = append(from, "-preserve-source-tags"), e.Key("kept/"), e.Key("run-kept/")
		}
		up := runCLI(t, e, nil, append([]string{"-bucket", e.Bucket, "-key", dst, "-part-size", "5MiB"}, args...)...)
		pack := runCLI(t, e, nil, packArgs(e, run, args...)...)
		for what, r := range map[string]cliResult{"copy": up, "pack": pack} {
			if r.Code != exitOK {
				t.Fatalf("%s: exit %d\n%s", what, r.Code, r.Stderr)
			}
			if keep && strings.Contains(r.Stderr, "warning") ||
				!keep && !strings.Contains(r.Stderr, "warning: 2 "+tagsLost) {
				t.Errorf("%s with -preserve-source-tags %v:\n%s", what, keep, r.Stderr)
			}
		}
		m := getManifest(t, e, run)
		if m.Run.SourceTagsRead != keep || len(m.Members) != len(want) {
			t.Errorf("source_tags_read %v, %d members", m.Run.SourceTagsRead, len(m.Members))
		}
		for _, mem := range m.Members {
			name := strings.TrimPrefix(mem.Name(), e.Bucket+"/"+src)
			tags := want[name]
			if !keep {
				tags = map[string]string{}
			}
			wantTags(t, mem, tags)
			if got := tagsOf(t, e, dst+name); !maps.Equal(got, tags) {
				t.Errorf("the copy of %s has tags %q, want %q", name, got, tags)
			}
		}
	}
}

// Tags that cannot be read fail the object, even where the server reported
// no count of them; a server's error for an object with none does not.
func TestSourceTagsFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		code   string
		want   string // in the log, or "" for success
	}{
		{"denied", http.StatusForbidden, "AccessDenied", "reading the tags of "},
		{"none", http.StatusNotFound, "NoSuchTagSet", ""},
		{"gone", http.StatusNotFound, "NoSuchKey", "the object no longer exists"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			s := newS3Source(t, e)
			s.put("a", []byte("a"))
			s.f.GetNoTagCount = true
			s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpGetObjectTagging {
					return &s3fake.FaultAction{Status: tc.status, Code: tc.code}
				}
				return nil
			})
			dst := e.Key("dst/")
			r := uploadS3(t, s, dst, nil, "-preserve-source-tags")
			if ok := r.Code == exitOK; ok != (tc.want == "") || !strings.Contains(r.Stderr, tc.want) {
				t.Errorf("exit %d, want %q\n%s", r.Code, tc.want, r.Stderr)
			}
			if copied := len(under(t, e, dst)) == 1; copied != (tc.want == "") {
				t.Errorf("copied: %v", copied)
			}
			if tc.name == "denied" {
				prefix := e.Key("run/")
				if r := packS3(t, s, prefix, nil, "-preserve-source-tags"); r.Code != exitFailure || !strings.Contains(r.Stderr, tc.want) {
					t.Errorf("pack: exit %d\n%s", r.Code, r.Stderr)
				}
				if e.Exists(t, prefix+packmanifest.FileName) {
					t.Errorf("a pack that could not read tags wrote a manifest")
				}
			}
		})
	}
}

// The tags of a version written after the bytes were opened are not taken
// for those of the version being read.
func TestSourceTagsOfAnotherVersion(t *testing.T) {
	e := newTestS3(t)
	s := newS3Source(t, e)
	s.f.EnableVersioning(e.Bucket)
	k := s.put("a", []byte("a"))
	s.f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObjectTagging {
			s.f.PutRaw(e.Bucket, k, []byte("b"))
		}
		return nil
	})
	r := uploadS3(t, s, e.Key("dst/"), nil, "-preserve-source-tags")
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "its tags are those of version") {
		t.Errorf("exit %d\n%s", r.Code, r.Stderr)
	}
	s.f.SetFault(nil)
	if r := uploadS3(t, s, e.Key("dst/"), nil, "-preserve-source-tags"); r.Code != exitOK {
		t.Errorf("an unchanged version: exit %d\n%s", r.Code, r.Stderr)
	}
}
