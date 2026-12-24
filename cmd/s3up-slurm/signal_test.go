//go:build !windows

package main

import (
	"bytes"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// A SIGTERM sent to a running pack task, as Slurm sends one to the job's
// process on a cancel or a time limit, reaches s3up, which stops and says
// the run is incomplete.  pack.job passes -journal, so the multipart upload
// is left in place, and the task run again as -retry runs it carries the
// upload on from the part that reached the server.  pack.job runs s3up with
// exec for this: as a child of the shell, s3up would never see the signal.
func TestPackJobForwardsSIGTERM(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("needs POSIX signals")
	}
	bin := buildS3up(t)
	newFakeSlurm(t)
	f, dir, _, p := retryTree(t, bin)
	// one volume of two parts, so the upload is multi-part
	editFile(t, p, packJob, "-volume-size 5MiB", "-volume-size 12MiB")

	// hold the second part until the client gives up on it
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && r.PartNumber == 2 {
			return &s3fake.FaultAction{Delay: 20 * time.Second}
		}
		return nil
	})
	partOneSent := func() bool {
		for _, c := range f.Calls(s3fake.OpUploadPart) {
			if c.PartNumber == 1 && c.Status == http.StatusOK {
				return true
			}
		}
		return false
	}

	var out bytes.Buffer
	cmd := exec.Command("bash", packJob)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID=1", "L_SCRATCH_JOB="+t.TempDir())
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for f.PendingUploads() == 0 || !partOneSent() {
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			cmd.Wait()
			t.Fatalf("no multipart upload was started:\n%s", out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	start := time.Now()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	err := cmd.Wait()
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the task took %s to stop after SIGTERM", took)
	}
	if err == nil {
		t.Errorf("the task exited 0 after SIGTERM")
	}
	mustContain(t, out.String(), "received signal terminated, shutting down", "is incomplete: no manifest was written",
		"leaving the unfinished upload of ")
	if n := f.PendingUploads(); n != 1 {
		t.Errorf("%d multipart uploads left in place, want 1", n)
	}
	if n := len(f.Calls(s3fake.OpAbortMultipartUpload)); n != 0 {
		t.Errorf("%d aborts, want none", n)
	}
	for _, c := range f.Calls(s3fake.OpCompleteMultipartUpload) {
		if c.Status == http.StatusOK {
			t.Errorf("an upload was completed: %+v", c)
		}
	}
	if strings.Contains(out.String(), " complete: ") {
		t.Errorf("the run completed:\n%s", out.String())
	}

	f.SetFault(nil)
	retry := exec.Command("bash", packJob)
	retry.Dir = dir
	retry.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID=1", "L_SCRATCH_JOB="+t.TempDir(), "S3UP_RESUME=1")
	b, err := retry.CombinedOutput()
	if err != nil {
		t.Fatalf("retry task: %v\n%s", err, b)
	}
	mustContain(t, string(b), "-resume: carrying on 1 volume upload", "from byte 5242880, after the 1 part", " complete: ")
	if n := f.PendingUploads(); n != 0 {
		t.Errorf("%d multipart uploads left after the retry", n)
	}
}

// verify.job runs s3up with exec too, so a SIGTERM during a read stops it
// at once rather than after the read, and with a log line saying why.
func TestVerifyJobForwardsSIGTERM(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("needs POSIX signals")
	}
	bin := buildS3up(t)
	newFakeSlurm(t)
	f, dir, _, _ := retryTree(t, bin)
	if code, out := runTask(t, dir, packJob, 1); code != 0 {
		t.Fatalf("pack: exit %d\n%s", code, out)
	}

	// hold the volume read, and say when it has started
	reading := make(chan struct{})
	var once sync.Once
	f.SetFault(func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpGetObject && strings.HasSuffix(r.Key, ".tar") {
			once.Do(func() { close(reading) })
			return &s3fake.FaultAction{Delay: 20 * time.Second}
		}
		return nil
	})
	var out bytes.Buffer
	cmd := exec.Command("bash", verifyJob)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID=1")
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reading:
	case <-time.After(15 * time.Second):
		cmd.Process.Kill()
		cmd.Wait()
		t.Fatalf("no volume read was started:\n%s", out.String())
	}

	start := time.Now()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	err := cmd.Wait()
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the task took %s to stop after SIGTERM", took)
	}
	if err == nil {
		t.Errorf("the task exited 0 after SIGTERM")
	}
	mustContain(t, out.String(), "received signal terminated, shutting down")
}

// A patch task runs each shard's s3up as a job step with srun.  On a
// cancel, Slurm sends SIGTERM to the batch shell and to each step.  The
// shell must not die of it while a step runs: Slurm would then kill srun,
// which carries the step's output into the log, and what s3up says as it
// stops would be lost, as it was on Sherlock.  The fake srun runs its
// command in place, so nothing is lost here; the test checks instead that
// the shell outlives its SIGTERM until the step has ended, then stops
// without starting another shard, and dies of the same signal.
func TestPatchJobStepsGetSIGTERM(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("needs POSIX signals")
	}
	bin := buildS3up(t)
	slurm := newFakeSlurm(t)
	f := s3fake.New(t, "b")
	dir, root, p := patchTreeOn(t, f, bin)

	// the first pass skips one file in each shard
	var unreadable []string
	for _, s := range p.Shards {
		paths := shardFiles(t, dir, s)
		if len(paths) < 2 {
			t.Fatalf("shard %d lists files %q", s.Number, paths)
		}
		if err := os.Chmod(paths[0], 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(paths[0], 0o644) })
		unreadable = append(unreadable, paths[0])
	}
	at := time.Now().UTC()
	record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: at})
	for _, s := range p.Shards {
		code, out := runTask(t, dir, packJob, s.Number)
		if code != 0 {
			t.Fatalf("pack task %d: exit %d\n%s", s.Number, code, out)
		}
		writeLog(t, dir, sprintf("pack-1000_%d.out", s.Number), out)
	}
	for _, u := range unreadable {
		if err := os.Chmod(u, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if code, stdout, stderr := runCmd("patch", "-session-root", root, p.Label); code != 0 {
		t.Fatalf("patch: exit %d: %s%s", code, stdout, stderr)
	}
	r, err := LoadRound(filepath.Join(dir, "patch-1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Groups) != 1 || len(r.Groups[0].Shards) != 2 {
		t.Fatalf("want one group of two shards: %+v", r.Groups)
	}
	steps := func() []string {
		b, _ := os.ReadFile(filepath.Join(slurm.dir, "srun.log"))
		return strings.Fields(string(b))
	}

	t.Run("pack", func(t *testing.T) {
		before := len(steps())
		out := stopPatchTask(t, f, r.dir, packJob, steps, func(q s3fake.FaultReq) bool {
			return strings.Contains(q.Key, ".patch-1/vol_")
		})
		mustContain(t, out, "is incomplete: no manifest was written")
		if got := steps()[before:]; len(got) != 1 {
			t.Errorf("a further shard was started after SIGTERM: %q", got)
		}
		for _, k := range f.Keys("b") {
			if strings.Contains(k, ".patch-1/") {
				t.Errorf("%s was written", k)
			}
		}
	})

	t.Run("verify", func(t *testing.T) {
		f.SetFault(nil)
		if code, out := runTask(t, r.dir, packJob, 1); code != 0 {
			t.Fatalf("patch pack task: exit %d\n%s", code, out)
		}
		before := len(steps())
		stopPatchTask(t, f, r.dir, verifyJob, steps, func(q s3fake.FaultReq) bool {
			return q.Op == s3fake.OpGetObject && strings.Contains(q.Key, ".patch-1/vol_")
		})
		if got := steps()[before:]; len(got) != 1 {
			t.Errorf("a further shard was checked after SIGTERM: %q", got)
		}

		// with S3UP_RECHECK, the job checks only the shards its group's
		// recheck file lists, as "verify -patch" writes it
		f.SetFault(nil)
		if err := writeRechecks(r, map[int][]int{1: {r.Groups[0].Shards[1].Shard}}); err != nil {
			t.Fatal(err)
		}
		before = len(steps())
		cmd := exec.Command("bash", verifyJob)
		cmd.Dir = r.dir
		cmd.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID=1", "S3UP_RECHECK=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("recheck: %v\n%s", err, out)
		}
		second := r.Groups[0].Shards[1]
		if got := steps()[before:]; len(got) != 1 || !strings.Contains(got[0], sprintf("|shard-%03d|", second.Shard)) {
			t.Errorf("recheck steps: %q", got)
		}
		mustContain(t, string(out), "volumes of b/"+second.Prefix+"\n")
		if strings.Contains(string(out), r.Groups[0].Shards[0].Prefix) {
			t.Errorf("the recheck read the first shard too:\n%s", out)
		}
	})
}

// stopPatchTask runs task 1 of a patch round's job file, holds the first
// request hold matches, and once it is held, signals as Slurm does: the
// batch shell, and then, with the shell shown still waiting, the step.
// It returns the task's log, which has the step's last words and the
// shell's.
func stopPatchTask(t *testing.T, f *s3fake.Server, dir, job string, steps func() []string, hold func(s3fake.FaultReq) bool) string {
	t.Helper()
	held := make(chan struct{})
	var once sync.Once
	f.SetFault(func(q s3fake.FaultReq) *s3fake.FaultAction {
		if hold(q) {
			once.Do(func() { close(held) })
			// long enough that only the signal can end it first; the
			// fake notices the client has gone only once it reads the
			// body, so the test's cleanup waits this long too
			return &s3fake.FaultAction{Delay: 8 * time.Second}
		}
		return nil
	})
	t.Cleanup(func() { f.SetFault(nil) })
	before := len(steps())

	// a file, not a buffer, so that Wait returns when the shell exits,
	// not when the step lets go of the output too
	log, err := os.CreateTemp(t.TempDir(), "task-*.out")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	read := func() string {
		b, _ := os.ReadFile(log.Name())
		return string(b)
	}
	cmd := exec.Command("bash", job)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "SLURM_ARRAY_TASK_ID=1", "L_SCRATCH_JOB="+t.TempDir())
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case <-held:
	case err := <-exited:
		t.Fatalf("%s exited (%v) before its request was held:\n%s", job, err, read())
	case <-time.After(15 * time.Second):
		cmd.Process.Kill()
		<-exited
		t.Fatalf("%s: no request was held:\n%s", job, read())
	}
	got := steps()[before:]
	if len(got) != 1 || !strings.Contains(got[0], "|shard-001|") {
		cmd.Process.Kill()
		<-exited
		t.Fatalf("steps: %q", got)
	}
	pid, err := strconv.Atoi(strings.SplitN(got[0], "|", 2)[0])
	if err != nil {
		t.Fatal(err)
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		t.Errorf("the shell exited (%v) on its SIGTERM while the step still ran; on Slurm that kills srun and the step's output with it", err)
		exited <- err
	case <-time.After(500 * time.Millisecond):
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-exited:
	case <-time.After(5 * time.Second):
		cmd.Process.Kill()
		<-exited
		t.Fatalf("the task took over 5s to stop after SIGTERM:\n%s", read())
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Errorf("the task exited %v after SIGTERM", err)
	} else if ws, ok := exit.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGTERM {
		t.Errorf("the task did not end by SIGTERM: %v", err)
	}
	out := read()
	mustContain(t, out, "received signal terminated, shutting down", "SIGTERM: no further shard is started")
	return out
}
