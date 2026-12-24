package s3src

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

func scan(t testing.TB, input string, sep byte) ([]Location, error) {
	t.Helper()
	var out []Location
	err := ScanURLs(strings.NewReader(input), sep, func(l Location) error {
		out = append(out, l)
		return nil
	})
	return out, err
}

func TestScanURLsLiteral(t *testing.T) {
	got, err := scan(t, "s3://b/a%20b\x00s3://b/x\ny\x00\x00s3://c/k/\x00s3://c/last", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []Location{{"b", "a%20b"}, {"b", "x\ny"}, {"c", "k/"}, {"c", "last"}}
	if !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}

	got, err = scan(t, "s3://b/one\ns3://b/two words\n", '\n')
	if err != nil {
		t.Fatal(err)
	}
	if want := []Location{{"b", "one"}, {"b", "two words"}}; !slices.Equal(got, want) {
		t.Errorf("newline-separated: got %q, want %q", got, want)
	}
}

func TestScanURLsErrors(t *testing.T) {
	for _, in := range []string{"http://b/k", "s3:///k", "s3://b", "s3://b/", "/local/path"} {
		if _, err := scan(t, in, 0); err == nil {
			t.Errorf("%q: accepted", in)
		}
	}
}

func TestParseURL(t *testing.T) {
	l, err := ParseURL("s3://bucket/a/b/")
	if err != nil || l != (Location{"bucket", "a/b/"}) {
		t.Errorf("got %+v, %v", l, err)
	}
	if l.URL() != "s3://bucket/a/b/" {
		t.Errorf("URL() = %q", l.URL())
	}
	l, err = ParseURL("s3://bucket")
	if err != nil || l != (Location{"bucket", ""}) {
		t.Errorf("bare bucket: got %+v, %v", l, err)
	}
}

func TestHeadAllKeepsOrder(t *testing.T) {
	f := s3fake.New(t, "b")
	f.EnableVersioning("b")
	keys := []string{"slow", "k1", "missing", "k2", "k3", "k4", "k5", "k6"}
	for _, k := range keys {
		if k != "missing" {
			f.PutRaw("b", k, []byte(k))
		}
	}
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpHeadObject {
			d := 20 * time.Millisecond
			if r.Key == "slow" {
				d = 200 * time.Millisecond
			}
			return &s3fake.FaultAction{Delay: d}
		}
		return nil
	})

	in := make(chan Location)
	go func() {
		defer close(in)
		for _, k := range keys {
			in <- Location{"b", k}
		}
	}()
	var got []string
	for l := range HeadAll(context.Background(), newPool(t, f), in, 3) {
		got = append(got, l.Loc.Key)
		switch {
		case l.Loc.Key == "missing":
			if !errors.Is(l.Err, ErrMissing) {
				t.Errorf("missing: err %v", l.Err)
			}
		case l.Err != nil:
			t.Errorf("%s: %v", l.Loc.Key, l.Err)
		default:
			if l.Obj.Size != int64(len(l.Loc.Key)) || l.Obj.ETag == "" || l.Obj.VersionID == "" || l.Obj.Key != l.Loc.Key {
				t.Errorf("%s: %+v", l.Loc.Key, l.Obj)
			}
		}
	}
	if !slices.Equal(got, keys) {
		t.Errorf("order %q, want %q", got, keys)
	}
	if p := f.PeakConcurrency(s3fake.OpHeadObject); p > 3 || p < 2 {
		t.Errorf("peak concurrency %d, want 2 to 3", p)
	}
}

func TestHeadAllCanceled(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "k", nil)
	ctx, cancel := context.WithCancel(context.Background())
	in := make(chan Location) // never closed
	out := HeadAll(ctx, newPool(t, f), in, 2)
	in <- Location{"b", "k"}
	<-out
	cancel()
	select {
	case _, ok := <-out:
		if ok {
			t.Error("an outcome after cancel")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HeadAll did not close its channel after cancel")
	}
}
