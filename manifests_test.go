package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var updateGolden = flag.Bool("update", false, "rewrite testdata golden files")

// TestManifestGolden checks the text manifest formats byte for byte.  The
// inputs are deterministic, so the checksums are too; only the per-test key
// prefix is normalized.  Run with -update to rewrite the golden files.
func TestManifestGolden(t *testing.T) {
	formats := []string{"md5", "checksum", "aws", "etag", "json"}

	for _, format := range formats {
		t.Run(format, func(t *testing.T) {
			e := newTestS3(t)
			if format == "etag" && e.Fake == nil {
				// a server with encryption at rest may return
				// ETags that are not MD5-derived
				t.Skip("ETags are server-specific; golden file is for the fake")
			}

			dir := t.TempDir()
			writeFile(t, dir, "a-small", testData(1000, 1))
			writeFile(t, dir, "b-empty", nil)
			writeFile(t, dir, "c-multipart", testData(2*int(MinPartSize)+3, 2))

			r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Prefix,
				"-part-size", "5MiB", "-manifest", format,
				filepath.Join(dir, "a-small"),
				filepath.Join(dir, "b-empty"),
				filepath.Join(dir, "c-multipart"))
			if r.Code != exitOK {
				t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
			}

			got := strings.ReplaceAll(r.Stdout, e.Bucket+"/"+e.Prefix, "BUCKET/PREFIX/")

			if format == "json" {
				checkJSONManifest(t, got)
				return
			}

			// uploads complete in input order with one concurrent
			// object, so the line order is stable
			golden := filepath.Join("testdata", "manifest."+format+".golden")
			if *updateGolden {
				if err := os.MkdirAll("testdata", 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatalf("%v (run with -update to create it)", err)
			}
			if got != string(want) {
				t.Errorf("manifest differs from %s\ngot:\n%s\nwant:\n%s", golden, got, want)
			}
		})
	}
}

// checkJSONManifest checks the structure of a JSON manifest; it carries
// timestamps and upload IDs, so it is not compared byte for byte.
func checkJSONManifest(t *testing.T, s string) {
	t.Helper()
	var recs []ObjectReporting
	if err := json.Unmarshal([]byte(s), &recs); err != nil {
		t.Fatalf("not a JSON array: %v\n%s", err, s)
	}
	if len(recs) != 3 {
		t.Fatalf("%d records, want 3", len(recs))
	}
	for _, r := range recs {
		if !r.Completed || r.Aborted || r.Errors != nil {
			t.Errorf("%s: completed=%v aborted=%v errors=%+v", r.Key, r.Completed, r.Aborted, r.Errors)
		}
		if r.FullChecksums == nil || r.FullChecksums.ChecksumMD5 == nil || r.FullChecksums.ChecksumSHA256 == nil {
			t.Errorf("%s: missing full-body checksums", r.Key)
		}
		if r.ObjectAttributes == nil || r.ObjectAttributes.Checksum == nil {
			t.Errorf("%s: missing server checksum", r.Key)
		}
	}
}

func TestManifestEmpty(t *testing.T) {
	for _, mt := range []manifestType{NoManifest, JsonManifest, FullMD5Manifest,
		FullChecksumManifest, AWSChecksumManifest, ETagManifest} {
		var buf bytes.Buffer
		if err := Manifest(mt, &buf).End(); err != nil {
			t.Errorf("%v: %v", ManifestType(mt), err)
		}
		if buf.Len() != 0 {
			t.Errorf("%v: empty manifest wrote %q", ManifestType(mt), buf.String())
		}
	}
}

func TestManifestTypeFlag(t *testing.T) {
	for _, s := range []string{"json", "md5", "checksum", "aws", "etag", "none", "JSON"} {
		var m ManifestType
		if err := m.Set(s); err != nil {
			t.Errorf("Set(%q): %v", s, err)
		}
		if m.String() != strings.ToLower(s) {
			t.Errorf("Set(%q).String() = %q", s, m.String())
		}
	}
	var m ManifestType
	if err := m.Set("xml"); err == nil {
		t.Error("Set(xml) accepted")
	}
}
