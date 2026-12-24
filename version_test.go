package main

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/version"
)

// TestUserAgentNamesBuild checks that every request an in-process run makes
// carries "s3up/<version>" after the SDK's own tokens, so a server audit
// log identifies both the tool build and the SDK that made each request.
// It goes through run(), and so through processFlags' own client
// construction, rather than the test environment's.
func TestUserAgentNamesBuild(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)

	dir := t.TempDir()
	writeFile(t, dir, "a.bin", testData(1000, 1))
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Key("a.bin"),
		dir+"/a.bin")
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}

	calls := f.Calls("")
	if len(calls) == 0 {
		t.Fatal("no requests reached the fake")
	}
	want := regexp.MustCompile(`^aws-sdk-go-v2/\S+ .* api/s3#\S+ .*\bs3up/` +
		regexp.QuoteMeta(version.String()) + `(\s|$)`)
	for _, c := range calls {
		if !want.MatchString(c.UserAgent) {
			t.Fatalf("%s User-Agent = %q, want the SDK tokens and s3up/%s",
				c.Op, c.UserAgent, version.String())
		}
	}
}

func TestVersionFlag(t *testing.T) {
	// no -bucket: -version must not need one
	r := runCLI(t, nil, nil, "-version")
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	first, _, _ := strings.Cut(r.Stdout, "\n")
	if first != "s3up "+version.String() {
		t.Fatalf("first line %q, want %q", first, "s3up "+version.String())
	}
	if !strings.Contains(r.Stdout, "github.com/aws/aws-sdk-go-v2/service/s3 v") {
		t.Fatalf("-version does not report the S3 SDK module:\n%s", r.Stdout)
	}
}
