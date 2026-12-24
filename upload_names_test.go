//go:build !windows

package main

import (
	"bytes"
	"encoding/base64"
	"path/filepath"
	"testing"
)

// With -encode-key, an upload whose key had to be encoded records the key
// it would otherwise have had in its metadata, for a single-part object
// and a multi-part one alike; one whose key needed nothing records nothing.
func TestUploadEncodedKeyMetadata(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	dir := t.TempDir()
	small := testData(1000, 1)
	large := testData(3*int(MinPartSize)/2, 2)
	writeFile(t, dir, "tab\tsmall", small)
	writeFile(t, dir, "tab\tlarge", large)
	writeFile(t, dir, "50%plain", small)

	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Prefix, "-encode-key",
		"-part-size", "5MiB", filepath.Join(dir, "*"))
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	for name, body := range map[string][]byte{"tab\tsmall": small, "tab\tlarge": large} {
		key := e.Key(S3KeyMust(t, name))
		if got := e.Get(t, key); !bytes.Equal(got, body) {
			t.Errorf("%s differs", key)
		}
		want := base64.StdEncoding.EncodeToString([]byte(e.Key(name)))
		if got := f.Metadata(e.Bucket, key)[keyMetadata]; got != want {
			t.Errorf("%s: %s = %q, want %q", key, keyMetadata, got, want)
		}
	}
	// '%' is escaped under -encode-key, so this key changed too
	if got := f.Metadata(e.Bucket, e.Key("50%25plain"))[keyMetadata]; got == "" {
		t.Errorf("50%%plain records no original key")
	}

	// a key that needs no encoding records nothing
	writeFile(t, dir, "plain", small)
	r = runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Prefix, "-encode-key", filepath.Join(dir, "plain"))
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if m := f.Metadata(e.Bucket, e.Key("plain")); len(m) != 0 {
		t.Errorf("plain carries metadata %q", m)
	}
}

// S3KeyMust encodes a name as -encode-key does.
func S3KeyMust(t *testing.T, name string) string {
	t.Helper()
	k, err := S3Key(name, true)
	if err != nil {
		t.Fatal(err)
	}
	return k
}
