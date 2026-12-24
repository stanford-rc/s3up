package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// A server under a concurrency limit answers Status 503 (Service
// Unavailable) once its budget is spent.  Elm does this at 24 concurrent
// requests, and because the check and the increment are separate there the
// limit tolerates a burst somewhat past it, so a run sized under the budget
// still meets the occasional refusal.  s3up has to ride those out rather
// than throwing away the object, and -max-attempts says how hard it tries.
func TestRetryMaxAttemptsHonoured(t *testing.T) {
	tests := []struct {
		name      string
		attempts  string
		failFirst int
		wantCode  int
	}{
		// the default survives four refusals of the same part
		{"default survives 4", "", 4, exitOK},
		{"default gives up at 5", "", 5, exitFailure},

		// and it can be raised or lowered
		{"raised survives 7", "8", 7, exitOK},
		{"lowered gives up at 2", "2", 2, exitFailure},
		{"lowered survives 1", "2", 1, exitOK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpUploadPart && r.Attempt <= tc.failFirst {
					return &s3fake.FaultAction{Status: 503, Code: "SlowDown"}
				}
				return nil
			}

			args := []string{"-bucket", e.Bucket, "-key", e.Key("obj"),
				"-part-size", "5MiB", "-max-backoff", "10ms"}
			if tc.attempts != "" {
				args = append(args, "-max-attempts", tc.attempts)
			}

			data := testData(2*int(MinPartSize), 61)
			r := runCLI(t, e, data, args...)

			if r.Code != tc.wantCode {
				t.Fatalf("exit %d, want %d\nstderr: %s",
					r.Code, tc.wantCode, r.Stderr)
			}
			if tc.wantCode == exitOK {
				if got := e.Get(t, e.Key("obj")); len(got) != len(data) {
					t.Errorf("stored %d bytes, want %d", len(got), len(data))
				}
			}
		})
	}
}

// A retried part must carry the same bytes, or riding out a 503 would
// quietly store corruption.  Verification is what proves it: exit 0 means
// s3up compared its own checksums against the server's.
func TestRetriedPartCarriesTheSameBytes(t *testing.T) {
	for _, src := range []string{"file", "stream"} {
		t.Run(src, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpUploadPart && r.Attempt == 1 {
					return &s3fake.FaultAction{Status: 503, Code: "SlowDown"}
				}
				return nil
			}

			data := testData(3*int(MinPartSize), 62)
			key := e.Key("obj")
			args := []string{"-bucket", e.Bucket, "-part-size", "5MiB",
				"-max-backoff", "10ms", "-checksum", "SHA256"}

			var r cliResult
			if src == "file" {
				p := filepath.Join(t.TempDir(), "input")
				if err := os.WriteFile(p, data, 0o644); err != nil {
					t.Fatal(err)
				}
				r = runCLI(t, e, nil, append(args, "-key", key, p)...)
			} else {
				r = runCLI(t, e, data, append(args, "-key", key)...)
			}

			if r.Code != exitOK {
				t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
			}
			if got := e.Get(t, key); string(got) != string(data) {
				t.Errorf("stored bytes differ from the source")
			}
		})
	}
}

// -max-backoff bounds how long a run spends waiting.  Without it a raised
// attempt count would spend the -upload-part-timeout budget on sleep.
//
// The wait before retry i is rand[0,1) x min(1s x 2^i, -max-backoff), so a
// single retry proves nothing: under the 20s default the draw can land
// near zero.  Eight of them cannot.  Capped at 20ms the total is at most
// 160ms; uncapped the caps are 1,2,4,8,16,20,20,20 seconds and the chance
// of their sum coming in under two seconds is about one in 250 million.
func TestRetryMaxBackoffBoundsTheWait(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && r.Attempt <= 8 {
			return &s3fake.FaultAction{Status: 503, Code: "SlowDown"}
		}
		return nil
	}

	// two parts, so the upload takes the UploadPart path the fault
	// targets: a single-part object is a PutObject and would be refused
	// nothing at all, leaving the test to pass without measuring
	start := time.Now()
	r := runCLI(t, e, testData(2*int(MinPartSize), 63),
		"-bucket", e.Bucket, "-key", e.Key("obj"), "-part-size", "5MiB",
		"-max-attempts", "9", "-max-backoff", "20ms")
	elapsed := time.Since(start)

	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if n := len(f.Calls(s3fake.OpUploadPart)); n < 18 {
		t.Fatalf("only %d UploadPart calls; the refusals did not happen "+
			"and the timing below measures nothing", n)
	}
	if elapsed > 2*time.Second {
		t.Errorf("run took %s with -max-backoff 20ms; the bound is not applied", elapsed)
	}
}

// An attempt count below 1 is a usage error, not something to silently
// correct: it reads as "do not even try once".
func TestRetryFlagValidation(t *testing.T) {
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"-max-attempts", "0"}, "-max-attempts"},
		{[]string{"-max-attempts", "-1"}, "-max-attempts"},
		{[]string{"-max-backoff", "-1s"}, "-max-backoff"},
	}

	for _, tc := range tests {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			e := newTestS3(t)
			args := append([]string{"-bucket", e.Bucket, "-key", e.Key("o")}, tc.args...)
			r := runCLI(t, e, testData(16, 64), args...)

			if r.Code != exitUsage {
				t.Errorf("exit %d, want %d\nstderr: %s",
					r.Code, exitUsage, r.Stderr)
			}
			if !strings.Contains(r.Stderr, tc.want) {
				t.Errorf("stderr does not name %s:\n%s", tc.want, r.Stderr)
			}
		})
	}
}

// The SDK refuses a retry when its own token bucket is empty, regardless of
// -max-attempts.  s3up leaves that limiter at its default on purpose: the
// budget it protects is per access key, so a run that keeps meeting 503 is
// contending with its owner's other work, and retrying harder is the wrong
// answer.  This pins the default so that removing the limiter is a
// deliberate change rather than a side effect.
func TestRetryRateLimiterLeftAtDefault(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)

	// every part of every object is refused twice, across enough objects
	// to drain a small bucket if one were configured away
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && r.Attempt <= 2 {
			return &s3fake.FaultAction{Status: 503, Code: "SlowDown"}
		}
		return nil
	}

	r := runCLI(t, e, testData(4*int(MinPartSize), 65),
		"-bucket", e.Bucket, "-key", e.Key("obj"), "-part-size", "5MiB",
		"-max-attempts", "5", "-max-backoff", "10ms")

	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
}
