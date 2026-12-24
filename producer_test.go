//go:build !windows

package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// A command after -- is uploaded from its standard output, in one part and
// in several.
func TestProducerUploads(t *testing.T) {
	for _, size := range []int{1000, 3 * int(MinPartSize)} {
		e := newTestS3(t)
		data := testData(size, 7)
		src := filepath.Join(t.TempDir(), "src")
		if err := os.WriteFile(src, data, 0o644); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Key("obj"), "-part-size", "5MiB",
			"--", "cat", src)
		if r.Code != exitOK {
			t.Fatalf("size %d: exit %d\nstderr: %s", size, r.Code, r.Stderr)
		}
		if got := e.Get(t, e.Key("obj")); !bytes.Equal(got, data) {
			t.Errorf("size %d: object differs from the command's output", size)
		}
	}
}

// A command that fails leaves no object, however much it wrote, and no
// multipart upload behind.
func TestProducerFailureCreatesNoObject(t *testing.T) {
	for name, script := range map[string]string{
		"one part":     "printf partial; exit 3",
		"several":      "head -c 12582912 /dev/zero; exit 3",
		"empty output": "exit 3",
	} {
		t.Run(name, func(t *testing.T) {
			e := newTestS3(t)
			r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Key("obj"), "-part-size", "5MiB",
				"--", "sh", "-c", script)
			if r.Code != exitFailure {
				t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
			}
			if !strings.Contains(r.Stderr, "sh exited with status 3, so the object was not created") {
				t.Errorf("stderr does not give the command's status:\n%s", r.Stderr)
			}
			if e.Exists(t, e.Key("obj")) {
				t.Error("the object was created")
			}
			if up := e.PendingUploads(t); len(up) != 0 {
				t.Errorf("%d multipart uploads left", len(up))
			}
		})
	}
}

// A command killed by a signal is reported as such.
func TestProducerKilled(t *testing.T) {
	e := newTestS3(t)
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Key("obj"),
		"--", "sh", "-c", "printf x; kill -KILL $$")
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "sh was killed by signal 9 (killed)") {
		t.Errorf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if e.Exists(t, e.Key("obj")) {
		t.Error("the object was created")
	}
}

// Canceling the run, as SIGTERM to s3up does, sends the command SIGTERM
// and creates no object.
func TestProducerCanceled(t *testing.T) {
	e := newTestS3(t)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(500*time.Millisecond, cancel)
	script := `trap 'echo producer-got-term >&2; exit 143' TERM; printf x; while :; do sleep 0.05; done`
	r := runCLIContext(t, ctx, e, nil, "-bucket", e.Bucket, "-key", e.Key("obj"),
		"--", "sh", "-c", script)
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if !strings.Contains(r.Stderr, "producer-got-term") {
		t.Errorf("the command was not sent SIGTERM:\nstderr: %s", r.Stderr)
	}
	if e.Exists(t, e.Key("obj")) {
		t.Error("the object was created")
	}
}

// An upload that fails stops the command, before s3up returns, rather than
// leaving it blocked on, or spinning against, a pipe no one reads.
func TestProducerStoppedWhenUploadFails(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart {
			return &s3fake.FaultAction{Status: 400, Code: "InvalidRequest"}
		}
		return nil
	})
	pidFile := filepath.Join(t.TempDir(), "pid")
	script := `echo $$ > "$0"; while :; do head -c 1048576 /dev/zero; done`
	done := make(chan cliResult, 1)
	go func() {
		done <- runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Key("obj"), "-part-size", "5MiB",
			"-max-attempts", "1", "--", "sh", "-c", script, pidFile)
	}()
	select {
	case r := <-done:
		if r.Code != exitFailure {
			t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("s3up did not return: the command was left running")
	}
	b, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pid, 0); err == nil {
		syscall.Kill(pid, syscall.SIGKILL)
		t.Errorf("the command, pid %d, was still running when s3up returned", pid)
	}
}

// A command that ignores SIGTERM is killed after producerWaitDelay, and
// s3up does not return until it has gone.
func TestProducerIgnoringTermIsKilled(t *testing.T) {
	defer func(d time.Duration) { producerWaitDelay = d }(producerWaitDelay)
	producerWaitDelay = time.Second

	e := newTestS3(t)
	f := e.requireFake(t)
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart {
			return &s3fake.FaultAction{Status: 400, Code: "InvalidRequest"}
		}
		return nil
	})
	pidFile := filepath.Join(t.TempDir(), "pid")
	script := `trap '' TERM PIPE; echo $$ > "$0"; while :; do head -c 1048576 /dev/zero; done`
	start := time.Now()
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Key("obj"), "-part-size", "5MiB",
		"-max-attempts", "1", "--", "sh", "-c", script, pidFile)
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	b, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pid, 0); err == nil {
		syscall.Kill(pid, syscall.SIGKILL)
		t.Errorf("the command, pid %d, was still running when s3up returned after %s",
			pid, time.Since(start).Round(time.Millisecond))
	}
}

func TestProducerUsage(t *testing.T) {
	e := newTestS3(t)
	for _, args := range [][]string{
		{"-bucket", e.Bucket, "-key", e.Key("obj"), "--"},                                    // no command
		{"-bucket", e.Bucket, "-key", e.Key("dir/"), "--", "true"},                           // a prefix
		{"-bucket", e.Bucket, "--", "true"},                                                  // no key
		{"-bucket", e.Bucket, "-key", "k", "file", "--", "true"},                             // files and a command
		{"-bucket", e.Bucket, "-extract", "-run-prefix", "p/", "-verify-only", "--", "true"}, // extract
	} {
		if r := runCLI(t, e, nil, args...); r.Code != exitUsage {
			t.Errorf("%q: exit %d, want %d\nstderr: %s", args, r.Code, exitUsage, r.Stderr)
		}
	}
}

func TestProducerNotFound(t *testing.T) {
	e := newTestS3(t)
	r := runCLI(t, e, nil, "-bucket", e.Bucket, "-key", e.Key("obj"),
		"--", filepath.Join(t.TempDir(), "no-such-command"))
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "cannot start") {
		t.Errorf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
}
