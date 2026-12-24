package s3src

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/stanford-rc/s3up/internal/s3client"
	"github.com/stanford-rc/s3up/internal/s3fake"
)

func newPool(t testing.TB, f *s3fake.Server) *s3client.Pool {
	t.Helper()
	cfg := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
	}
	c := s3client.Config{PathStyle: true, Endpoint: f.URL()}
	return s3client.NewPool(true, cfg, c.ClientOptions())
}

func listAll(t testing.TB, l *Lister) ([]Object, error) {
	t.Helper()
	var out []Object
	err := l.Each(context.Background(), func(o Object) error {
		out = append(out, o)
		return nil
	})
	return out, err
}

func keysOf(objs []Object) []string {
	var keys []string
	for _, o := range objs {
		keys = append(keys, o.Key)
	}
	return keys
}

func TestListDecodesKeysAcrossPages(t *testing.T) {
	f := s3fake.New(t, "src")
	keys := []string{"a b", "a+b", "ctl\x01key", "dir/", "dir/x", "100%", "\u00fc/1", "q?x=1&y"}
	for i, k := range keys {
		f.PutRaw("src", k, []byte(strings.Repeat("x", i)))
	}

	l := &Lister{Pool: newPool(t, f), Bucket: "src", MaxKeys: 2}
	got, err := listAll(t, l)
	if err != nil {
		t.Fatal(err)
	}
	want := slices.Clone(keys)
	slices.Sort(want)
	if !slices.Equal(keysOf(got), want) {
		t.Fatalf("keys = %q, want %q", keysOf(got), want)
	}
	if n := len(f.Calls(s3fake.OpListObjectsV2)); n != (len(keys)+1)/2 {
		t.Errorf("%d list requests, want %d pages", n, (len(keys)+1)/2)
	}
	for _, o := range got {
		data, _ := f.Object("src", o.Key)
		sum := md5.Sum(data)
		if o.Size != int64(len(data)) || o.ETag != hex.EncodeToString(sum[:]) || o.Bucket != "src" {
			t.Errorf("%q: size %d etag %q, want %d %x", o.Key, o.Size, o.ETag, len(data), sum)
		}
		if o.LastModified.IsZero() {
			t.Errorf("%q: no LastModified", o.Key)
		}
		if o.DirMarker() != strings.HasSuffix(o.Key, "/") {
			t.Errorf("%q: DirMarker %v", o.Key, o.DirMarker())
		}
	}
}

func TestListKeepsMilliseconds(t *testing.T) {
	f := s3fake.New(t, "src")
	f.PutRaw("src", "k", []byte("x"))
	when := time.Date(2026, 12, 22, 1, 2, 3, 456_000_000, time.UTC)
	f.SetModified("src", "k", when)
	got, err := listAll(t, &Lister{Pool: newPool(t, f), Bucket: "src"})
	if err != nil {
		t.Fatal(err)
	}
	if !got[0].LastModified.Equal(when) {
		t.Errorf("LastModified %s, want %s", got[0].LastModified, when)
	}
}

func TestListServerIgnoringEncoding(t *testing.T) {
	f := s3fake.New(t, "src")
	f.IgnoreEncodingType = true
	for _, k := range []string{"a+b", "c%41"} {
		f.PutRaw("src", k, nil)
	}
	got, err := listAll(t, &Lister{Pool: newPool(t, f), Bucket: "src"})
	if err != nil {
		t.Fatal(err)
	}
	// decoding keys the server did not encode would give "a b" and "cA"
	if want := []string{"a+b", "c%41"}; !slices.Equal(keysOf(got), want) {
		t.Errorf("keys = %q, want %q", keysOf(got), want)
	}
}

func TestListOrderChecked(t *testing.T) {
	f := s3fake.New(t, "src")
	f.ListOutOfOrder = true
	for _, k := range []string{"a", "b", "c"} {
		f.PutRaw("src", k, nil)
	}
	_, err := listAll(t, &Lister{Pool: newPool(t, f), Bucket: "src"})
	if err == nil || !strings.Contains(err.Error(), "byte order") {
		t.Fatalf("err = %v, want an order error", err)
	}
}

func TestListFilterRelativeToPrefix(t *testing.T) {
	f := s3fake.New(t, "src")
	for _, k := range []string{"src/a/x", "src/a/y.tmp", "src/b/a/x", "src/top.jpg", "other/a/x"} {
		f.PutRaw("src", k, nil)
	}
	var flt Filter
	must(t, flt.Exclude("*.tmp"))
	must(t, flt.Include("/a/**"))
	must(t, flt.Include("*.jpg"))
	got, err := listAll(t, &Lister{Pool: newPool(t, f), Bucket: "src", Prefix: "src/", Filter: &flt})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"src/a/x", "src/top.jpg"}; !slices.Equal(keysOf(got), want) {
		t.Errorf("keys = %q, want %q", keysOf(got), want)
	}
}

func TestListNarrowsPrefix(t *testing.T) {
	f := s3fake.New(t, "src")
	for _, k := range []string{"p/a1", "p/a2", "p/a3", "p/a4", "p/a5", "p/runs/x"} {
		f.PutRaw("src", k, nil)
	}
	var flt Filter
	must(t, flt.Include("/runs/**"))
	got, err := listAll(t, &Lister{Pool: newPool(t, f), Bucket: "src", Prefix: "p/", Filter: &flt, MaxKeys: 1})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"p/runs/x"}; !slices.Equal(keysOf(got), want) {
		t.Errorf("keys = %q, want %q", keysOf(got), want)
	}
	// one key a page: without narrowing the five p/a* keys cost a page each
	if n := len(f.Calls(s3fake.OpListObjectsV2)); n != 1 {
		t.Errorf("%d list requests, want 1", n)
	}
}

func TestListStopsOnCallbackError(t *testing.T) {
	f := s3fake.New(t, "src")
	for _, k := range []string{"a", "b"} {
		f.PutRaw("src", k, nil)
	}
	stop := errors.New("stop")
	n := 0
	err := (&Lister{Pool: newPool(t, f), Bucket: "src"}).Each(context.Background(), func(Object) error {
		n++
		return stop
	})
	if !errors.Is(err, stop) || n != 1 {
		t.Errorf("err %v after %d calls", err, n)
	}
}

func TestListMissingBucket(t *testing.T) {
	f := s3fake.New(t, "src")
	_, err := listAll(t, &Lister{Pool: newPool(t, f), Bucket: "nope"})
	if err == nil {
		t.Fatal("listing a missing bucket succeeded")
	}
}
