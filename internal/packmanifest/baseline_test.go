package packmanifest

import (
	"bytes"
	"compress/gzip"
	"strings"
	"testing"
)

func gzLines(t *testing.T, lines ...string) []byte {
	t.Helper()
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	for _, l := range lines {
		gz.Write([]byte(l + "\n"))
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func readAll(t *testing.T, data []byte) ([]string, error) {
	t.Helper()
	r, err := NewBaselineReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var names []string
	for {
		rec, err := r.Next()
		if err != nil || rec == nil {
			return names, err
		}
		names = append(names, rec.Name())
	}
}

func TestBaselineReaderOrder(t *testing.T) {
	names, err := readAll(t, gzLines(t,
		`{"key":"b/1","etag":"e","size":1,"mtime":"m","run":"r/"}`,
		`{"key":"b/3%02","name_b64":"Yi8zAg==","etag":"e","size":1,"mtime":"m","run":"r/"}`))
	if err != nil || strings.Join(names, ",") != "b/1,b/3\x02" {
		t.Errorf("names %q, err %v", names, err)
	}
	for _, lines := range [][]string{
		{`{"key":"b/2","run":"r/"}`, `{"key":"b/1","run":"r/"}`},
		{`{"key":"b/1","run":"r/"}`, `{"key":"b/1","run":"r/"}`},
	} {
		if _, err := readAll(t, gzLines(t, lines...)); err == nil || !strings.Contains(err.Error(), "sorted by name") {
			t.Errorf("%q: err %v, want an order error", lines, err)
		}
	}
}

func TestReadRun(t *testing.T) {
	run, err := ReadRun(bytes.NewReader(gzLines(t,
		`{"type":"run","format":1,"prefix":"p/","cursor":"c%01","cursor_b64":"YwE="}`,
		`{"type":"member","key":"k"}`)))
	if err != nil || run.Prefix != "p/" || run.CursorName() != "c\x01" {
		t.Errorf("run %+v, err %v", run, err)
	}
	for _, tc := range []struct{ line, want string }{
		{`{"type":"member","key":"k"}`, "not the run record"},
		{`{"type":"run","format":99}`, "format 99"},
		{`not json`, "line 1"},
	} {
		if _, err := ReadRun(bytes.NewReader(gzLines(t, tc.line))); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err %v, want %q", tc.line, err, tc.want)
		}
	}
	if _, err := ReadRun(bytes.NewReader(gzLines(t))); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Errorf("empty manifest: err %v", err)
	}
}
