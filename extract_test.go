package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

// extractRun packs one file and returns the run prefix, the member record
// and the bytes that were packed.
func extractRun(t *testing.T, e *testS3, data []byte) (string, packmanifest.MemberRecord) {
	t.Helper()

	_, paths := packTree(t, []packFile{{"f", data}})
	prefix := e.Key("run/")
	if r := runCLI(t, e, nulList(paths...), packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("pack: exit %d\nstderr: %s", r.Code, r.Stderr)
	}

	return prefix, getManifest(t, e, prefix).Members[0]
}

// -o - streams the member to standard output.
func TestExtractToStdout(t *testing.T) {
	sizes := []int{0, 1, 5000, 3 * 1024 * 1024}

	for _, size := range sizes {
		t.Run(byteSizeName(size), func(t *testing.T) {
			e := newTestS3(t)
			data := testData(size, 31)
			prefix, member := extractRun(t, e, data)

			r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract",
				"-run-prefix", prefix, "-member", member.Key, "-o", "-")

			if r.Code != exitOK {
				t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitOK, r.Stderr)
			}
			if !bytes.Equal([]byte(r.Stdout), data) {
				t.Errorf("stdout has %d bytes, want %d", len(r.Stdout), len(data))
			}
		})
	}
}

// Streaming cannot hold the member back until it has verified, so a corrupt
// member reaches standard output.  What s3up must do is fail, and say how
// much escaped: a caller that only checks the exit status still needs to
// know the pipe is poisoned.
func TestExtractToStdoutReportsCorruptionAfterTheFact(t *testing.T) {
	e := newTestS3(t)
	data := testData(5000, 32)
	prefix, member := extractRun(t, e, data)

	body := e.Get(t, member.Volume)
	body[member.Offset+10] ^= 0xff
	vol := writeFile(t, t.TempDir(), "staged.tar", body)

	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract",
		"-run-prefix", prefix, "-member", member.Key, "-o", "-",
		"-volume-file", vol)

	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "already been written to standard output") {
		t.Errorf("stderr does not warn that bytes escaped:\n%s", r.Stderr)
	}
	if !strings.Contains(r.Stderr, "5000 bytes") {
		t.Errorf("stderr does not say how many bytes escaped:\n%s", r.Stderr)
	}
	// the corrupt bytes did reach stdout; that is the documented cost of
	// -o - and the reason the warning has to be explicit
	if len(r.Stdout) != len(data) {
		t.Errorf("stdout has %d bytes, want %d", len(r.Stdout), len(data))
	}
}

// -verify-only reads and checks the member and writes it nowhere.
func TestExtractVerifyOnly(t *testing.T) {
	e := newTestS3(t)
	data := testData(5000, 33)
	prefix, member := extractRun(t, e, data)

	dir := t.TempDir()
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chdir(cwd) })

	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract",
		"-run-prefix", prefix, "-member", member.Key, "-verify-only")

	if r.Code != exitOK {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitOK, r.Stderr)
	}
	if r.Stdout != "" {
		t.Errorf("-verify-only wrote %d bytes to stdout", len(r.Stdout))
	}

	left, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		names := make([]string, 0, len(left))
		for _, d := range left {
			names = append(names, d.Name())
		}
		t.Errorf("-verify-only left files behind: %v", names)
	}
}

// A member that does not match must fail -verify-only, or the mode is
// worthless as an integrity check.
func TestExtractVerifyOnlyDetectsCorruption(t *testing.T) {
	e := newTestS3(t)
	data := testData(5000, 34)
	prefix, member := extractRun(t, e, data)

	body := e.Get(t, member.Volume)
	body[member.Offset+10] ^= 0xff
	vol := writeFile(t, t.TempDir(), "staged.tar", body)

	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract",
		"-run-prefix", prefix, "-member", member.Key,
		"-verify-only", "-volume-file", vol)

	if r.Code != exitFailure {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "does not match") {
		t.Errorf("stderr does not name the mismatch:\n%s", r.Stderr)
	}
	// nothing was written, so the warning about escaped bytes must not
	// appear
	if strings.Contains(r.Stderr, "standard output") {
		t.Errorf("stderr warns about stdout for a mode that writes nothing:\n%s", r.Stderr)
	}
	if !strings.Contains(r.Stderr, "nothing was written") {
		t.Errorf("stderr does not say nothing was written:\n%s", r.Stderr)
	}
}

// A corrupt member must also fail -verify-only when read from the bucket.
func TestExtractVerifyOnlyDetectsCorruptObject(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	data := testData(5000, 35)
	prefix, member := extractRun(t, e, data)

	body := e.Get(t, member.Volume)
	body[member.Offset+10] ^= 0xff
	f.PutRaw(e.Bucket, member.Volume, body)

	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract",
		"-run-prefix", prefix, "-member", member.Key, "-verify-only")

	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
}

// The destination flags are mutually exclusive, and one of them is required.
func TestExtractDestinationFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "neither -o nor -verify-only",
			args: []string{"-bucket", "b", "-extract", "-run-prefix", "p/", "-member", "m"},
			want: "-verify-only",
		},
		{
			name: "both -o and -verify-only",
			args: []string{"-bucket", "b", "-extract", "-run-prefix", "p/",
				"-member", "m", "-o", "x", "-verify-only"},
			want: "cannot be combined",
		},
		{
			name: "-verify-only without -extract",
			args: []string{"-bucket", "b", "-key", "k", "-verify-only"},
			want: "requires -pack or -extract",
		},
		{
			name: "-verify-only with -pack",
			args: []string{"-bucket", "b", "-pack", "-run-prefix", "p/", "-verify-only"},
			want: "for -extract",
		},
		{
			name: "-o - without -member",
			args: []string{"-bucket", "b", "-extract", "-run-prefix", "p/", "-o", "-"},
			want: "requires -member",
		},
		{
			name: "-volume-file without -member",
			args: []string{"-bucket", "b", "-extract", "-run-prefix", "p/",
				"-verify-only", "-volume-file", "v.tar"},
			want: "requires -member",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := runCLI(t, nil, nil, tc.args...)
			if r.Code != exitUsage {
				t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitUsage, r.Stderr)
			}
			if !strings.Contains(r.Stderr, tc.want) {
				t.Errorf("stderr does not mention %q:\n%s", tc.want, r.Stderr)
			}
		})
	}
}

// "-" is the stream, so a file of that name is reached as ./- and must still
// get the verify-before-write treatment.
func TestExtractDashPathIsNotStdout(t *testing.T) {
	e := newTestS3(t)
	data := testData(5000, 36)
	prefix, member := extractRun(t, e, data)

	dir := t.TempDir()
	out := filepath.Join(dir, "-")

	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract",
		"-run-prefix", prefix, "-member", member.Key, "-o", out)

	if r.Code != exitOK {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitOK, r.Stderr)
	}
	if r.Stdout != "" {
		t.Errorf("a file named - went to stdout instead (%d bytes)", len(r.Stdout))
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Error("restored bytes differ")
	}
}

// byteSizeName names a subtest for a member size.
func byteSizeName(n int) string {
	switch {
	case n == 0:
		return "empty"
	case n < 1024:
		return "tiny"
	case n < 1024*1024:
		return "small"
	default:
		return "multi-block"
	}
}
