package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/s3client"
	"github.com/stanford-rc/s3up/internal/s3fake"
	"github.com/stanford-rc/s3up/internal/version"
)

// fakeClient returns a client for f built the way s3up builds its own, with
// retries off so an injected error is seen once rather than backed off.
func fakeClient(f *s3fake.Server) *s3.Client {
	opts := s3client.Config{PathStyle: true, MaxAttempts: 1}.ClientOptions()
	return s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("k", "s", ""),
	}, opts, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(f.URL())
	})
}

func inspect(t *testing.T, f *s3fake.Server, bucket, prefix string) PrefixState {
	t.Helper()
	st, err := InspectPrefix(context.Background(), fakeClient(f), bucket, prefix)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestInspectPrefixEmpty(t *testing.T) {
	f := s3fake.New(t, "b")
	f.EnableVersioning("b")
	f.PutRaw("b", "run2/x", []byte("x")) // shares the string prefix "run", not "run/"

	st := inspect(t, f, "b", "run/")
	if st != (PrefixState{VersionsChecked: true}) {
		t.Fatalf("empty prefix: %+v", st)
	}
	if st.Occupied() || st.Shadowed() || st.Describe() != "" {
		t.Fatalf("empty prefix reads as occupied=%v shadowed=%v describe=%q",
			st.Occupied(), st.Shadowed(), st.Describe())
	}
}

func TestInspectPrefixUnversioned(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "run/b", []byte("bb"))
	f.PutRaw("b", "run/a", []byte("a"))
	f.PutRaw("b", "run/a", []byte("aaa")) // overwrites; nothing kept
	f.PutRaw("b", "run/gone", []byte("g"))
	f.DeleteRaw("b", "run/gone") // removes; no marker

	st := inspect(t, f, "b", "run/")
	want := PrefixState{
		Current: 2, FirstKey: "run/a", CurrentBytes: 5,
		VersionsChecked: true,
	}
	if st != want {
		t.Fatalf("got %+v\nwant %+v", st, want)
	}
	if !st.Occupied() || st.Shadowed() {
		t.Fatalf("occupied=%v shadowed=%v", st.Occupied(), st.Shadowed())
	}
}

// TestInspectPrefixShadowed is the case the check exists for: on a
// versioned bucket, a prefix whose every object has been deleted lists as
// empty while still holding all of its bytes.
func TestInspectPrefixShadowed(t *testing.T) {
	f := s3fake.New(t, "b")
	f.EnableVersioning("b")
	f.PutRaw("b", "run/vol_000001.tar", bytes.Repeat([]byte("x"), 1000))
	f.PutRaw("b", "run/vol_000001.tar", bytes.Repeat([]byte("x"), 300)) // a retry
	f.PutRaw("b", "run/vol_000002.tar", bytes.Repeat([]byte("x"), 20))
	f.DeleteRaw("b", "run/vol_000001.tar")
	f.DeleteRaw("b", "run/vol_000002.tar")
	f.PutRaw("b", "run2/vol_000001.tar", []byte("not this prefix"))

	// the premise: a current-object listing sees nothing
	lo, err := fakeClient(f).ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
		Bucket: aws.String("b"), Prefix: aws.String("run/"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(lo.Contents) != 0 {
		t.Fatalf("premise: ListObjectsV2 shows %d objects", len(lo.Contents))
	}

	st := inspect(t, f, "b", "run/")
	want := PrefixState{
		Noncurrent: 3, NoncurrentBytes: 1320, DeleteMarkers: 2,
		Versioned: true, VersionsChecked: true,
	}
	if st != want {
		t.Fatalf("got %+v\nwant %+v", st, want)
	}
	if st.Occupied() || !st.Shadowed() {
		t.Fatalf("occupied=%v shadowed=%v", st.Occupied(), st.Shadowed())
	}
	d := st.Describe()
	for _, s := range []string{"3 noncurrent", "2 delete marker", "quota"} {
		if !strings.Contains(d, s) {
			t.Errorf("Describe() = %q, missing %q", d, s)
		}
	}
	if strings.Contains(d, "at least") {
		t.Errorf("Describe() = %q claims a lower bound on a complete scan", d)
	}
}

// TestInspectPrefixLiveOverShadow checks a current version on top of older
// ones counts as both occupied and shadowed.
func TestInspectPrefixLiveOverShadow(t *testing.T) {
	f := s3fake.New(t, "b")
	f.EnableVersioning("b")
	f.PutRaw("b", "run/k", []byte("old"))
	f.PutRaw("b", "run/k", []byte("current"))

	st := inspect(t, f, "b", "run/")
	want := PrefixState{
		Current: 1, FirstKey: "run/k", CurrentBytes: 7,
		Noncurrent: 1, NoncurrentBytes: 3,
		Versioned: true, VersionsChecked: true,
	}
	if st != want {
		t.Fatalf("got %+v\nwant %+v", st, want)
	}
}

// TestInspectPrefixPaginates crosses the server's 1000-entry page, with the
// page boundary falling between two versions of one key.
func TestInspectPrefixPaginates(t *testing.T) {
	f := s3fake.New(t, "b")
	f.EnableVersioning("b")
	// 999 single-version keys, then a key with three versions, so entries
	// 1000 and 1001 are two versions of run/k999
	for i := 0; i < 999; i++ {
		f.PutRaw("b", fmt.Sprintf("run/k%03d", i), []byte("x"))
	}
	for _, body := range []string{"a", "bb", "ccc"} {
		f.PutRaw("b", "run/k999", []byte(body))
	}
	f.PutRaw("b", "run/l", []byte("z"))
	f.DeleteRaw("b", "run/l")

	st := inspect(t, f, "b", "run/")
	want := PrefixState{
		Current: 1000, FirstKey: "run/k000", CurrentBytes: 999 + 3,
		Noncurrent: 3, NoncurrentBytes: 1 + 2 + 1, DeleteMarkers: 1,
		Versioned: true, VersionsChecked: true,
	}
	if st != want {
		t.Fatalf("got %+v\nwant %+v", st, want)
	}
	if n := len(f.Calls(s3fake.OpListObjectVersions)); n != 2 {
		t.Fatalf("%d ListObjectVersions requests, want 2", n)
	}
}

// TestInspectPrefixLimit checks the scan stops at inspectLimit and says so,
// and that a prefix of exactly the limit is not reported as truncated.
func TestInspectPrefixLimit(t *testing.T) {
	for _, tc := range []struct {
		n         int
		truncated bool
		current   int
	}{
		{inspectLimit, false, inspectLimit},
		{inspectLimit + 500, true, inspectLimit},
	} {
		t.Run(fmt.Sprint(tc.n), func(t *testing.T) {
			f := s3fake.New(t, "b")
			for i := 0; i < tc.n; i++ {
				f.PutRaw("b", fmt.Sprintf("run/%06d", i), nil)
			}
			st := inspect(t, f, "b", "run/")
			if st.Truncated != tc.truncated || st.Current != tc.current {
				t.Fatalf("Truncated=%v Current=%d, want %v %d",
					st.Truncated, st.Current, tc.truncated, tc.current)
			}
		})
	}

	st := PrefixState{Noncurrent: 1, VersionsChecked: true, Truncated: true}
	if !strings.Contains(st.Describe(), "at least") {
		t.Fatalf("a truncated scan is not described as a lower bound: %q", st.Describe())
	}
}

// TestInspectPrefixVersionsDenied checks that a credential refused
// ListObjectVersions still gets the occupancy check, and that the result
// says the versions were not checked rather than that there are none.
func TestInspectPrefixVersionsDenied(t *testing.T) {
	f := s3fake.New(t, "b")
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpListObjectVersions {
			return &s3fake.FaultAction{Status: 403, Code: "AccessDenied"}
		}
		return nil
	})

	st := inspect(t, f, "b", "run/")
	if st != (PrefixState{}) {
		t.Fatalf("empty prefix, versions denied: %+v", st)
	}
	if !strings.Contains(st.Describe(), "could not be checked") {
		t.Fatalf("Describe() = %q", st.Describe())
	}

	f.PutRaw("b", "run/a", []byte("abc"))
	st = inspect(t, f, "b", "run/")
	if !st.Occupied() || st.FirstKey != "run/a" || st.VersionsChecked {
		t.Fatalf("occupied prefix, versions denied: %+v", st)
	}
	if n := len(f.Calls(s3fake.OpListObjectsV2)); n != 2 {
		t.Fatalf("%d ListObjectsV2 fallbacks, want 2", n)
	}
}

// TestInspectPrefixOtherErrorsFail checks that only a 403 falls back: any
// other failure is an error, not a quietly weaker check.
func TestInspectPrefixOtherErrorsFail(t *testing.T) {
	f := s3fake.New(t, "b")
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpListObjectVersions {
			return &s3fake.FaultAction{Status: 400, Code: "InvalidArgument"}
		}
		return nil
	})
	if _, err := InspectPrefix(context.Background(), fakeClient(f), "b", "run/"); err == nil {
		t.Fatal("a Status 400 (Bad Request) was not reported")
	}
	if n := len(f.Calls(s3fake.OpListObjectsV2)); n != 0 {
		t.Fatalf("fell back to ListObjectsV2 on a non-403 error (%d calls)", n)
	}
}

func preflight(t *testing.T, f *s3fake.Server, bucket, prefix string) (string, error) {
	t.Helper()
	var warn bytes.Buffer
	p := &Plan{Bucket: bucket, Prefix: prefix, Profile: "test-profile"}
	err := PreflightWith(context.Background(), fakeClient(f), p, &warn)
	return warn.String(), err
}

func TestPreflightPrefixStates(t *testing.T) {
	f := s3fake.New(t, "b")
	f.EnableVersioning("b")
	f.PutRaw("b", "live/x", []byte("x"))
	f.PutRaw("b", "shadow/x", []byte("x"))
	f.DeleteRaw("b", "shadow/x")

	if warn, err := preflight(t, f, "b", "clear/"); err != nil || warn != "" {
		t.Fatalf("clear prefix: err=%v warn=%q", err, warn)
	}

	if _, err := preflight(t, f, "b", "live/"); err == nil ||
		!strings.Contains(err.Error(), "already holds objects (e.g. live/x)") {
		t.Fatalf("occupied prefix: err=%v", err)
	}

	warn, err := preflight(t, f, "b", "shadow/")
	if err != nil {
		t.Fatalf("shadowed prefix is not an error, got %v", err)
	}
	if !strings.Contains(warn, "warning: s3://b/shadow/ holds 1 noncurrent") ||
		!strings.Contains(warn, "1 delete marker") {
		t.Fatalf("shadowed prefix warning = %q", warn)
	}
}

func TestPreflightMissingBucket(t *testing.T) {
	f := s3fake.New(t, "b")
	_, err := preflight(t, f, "nope", "run/")
	want := `bucket "nope" does not exist, or profile "test-profile" cannot see it`
	if err == nil || err.Error() != want {
		t.Fatalf("err = %v\nwant %s", err, want)
	}
}

// TestPreflightUserAgent checks that Preflight, which builds its client
// from a profile the way a real run does, names s3up-slurm and its build
// in the User-Agent header.
func TestPreflightUserAgent(t *testing.T) {
	f := s3fake.New(t, "b")
	fakeEnv(t, f)

	if err := Preflight(context.Background(), &Plan{Bucket: "b", Prefix: "run/"}, nil); err != nil {
		t.Fatal(err)
	}
	calls := f.Calls(s3fake.OpListObjectVersions)
	if len(calls) != 1 {
		t.Fatalf("%d ListObjectVersions calls, want 1", len(calls))
	}
	ua := calls[0].UserAgent
	if !strings.HasPrefix(ua, "aws-sdk-go-v2/") ||
		!strings.Contains(ua, " s3up-slurm/"+version.String()) {
		t.Fatalf("User-Agent = %q, want the SDK tokens and s3up-slurm/%s", ua, version.String())
	}
	t.Logf("User-Agent: %s", ua)
}

// fakeEnv points a client built from a profile at f through the standard
// AWS environment variables, isolated from any configuration in $HOME.
func fakeEnv(t *testing.T, f *s3fake.Server) {
	t.Helper()
	dir := t.TempDir()
	for k, v := range map[string]string{
		"AWS_ENDPOINT_URL_S3":         f.URL(),
		"AWS_ENDPOINT_URL":            f.URL(),
		"AWS_ACCESS_KEY_ID":           "k",
		"AWS_SECRET_ACCESS_KEY":       "s",
		"AWS_SESSION_TOKEN":           "",
		"AWS_REGION":                  "us-east-1",
		"AWS_PROFILE":                 "",
		"AWS_CONFIG_FILE":             dir + "/config",
		"AWS_SHARED_CREDENTIALS_FILE": dir + "/credentials",
		"AWS_EC2_METADATA_DISABLED":   "true",
		"S3UP_SLURM_SITE":             "",
	} {
		t.Setenv(k, v)
	}
}
