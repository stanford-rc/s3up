//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// listCommand returns a command after -- that prints the paths as a NUL
// list and exits with status.
func listCommand(t *testing.T, status int, paths ...string) []string {
	t.Helper()
	list := filepath.Join(t.TempDir(), "list.nul")
	if err := os.WriteFile(list, nulList(paths...), 0o644); err != nil {
		t.Fatal(err)
	}
	return []string{"--", "sh", "-c", `cat "$0"; exit ` + strconv.Itoa(status), list}
}

// A list from a command that exits 0 packs like one on standard input.
func TestPackProducer(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"a", []byte("aaa")}, {"b", []byte("bbb")}})
	prefix := e.Key("run/")
	r := runCLI(t, e, nil, append(packArgs(e, prefix), listCommand(t, 0, paths...)...)...)
	if r.Code != exitOK {
		t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if m := getManifest(t, e, prefix); len(m.Members) != 2 {
		t.Errorf("members %+v", m.Members)
	}
}

// A command that fails leaves the volumes it listed uploaded but writes no
// manifest, and -resume with a corrected command packs what it missed.
func TestPackProducerFailureWritesNoManifest(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"a", []byte("aaa")}, {"b", []byte("bbb")}})
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal)

	r := runCLI(t, e, nil, append(args, listCommand(t, 1, paths[0])...)...)
	if r.Code != exitFailure {
		t.Fatalf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	for _, want := range []string{
		"sh exited with status 1, so its list of paths may be incomplete, and no manifest was written",
		"-resume with the same -run-prefix and -journal to pack what the list missed",
	} {
		if !strings.Contains(r.Stderr, want) {
			t.Errorf("stderr does not say %q:\n%s", want, r.Stderr)
		}
	}
	if e.Exists(t, prefix+"manifest.jsonl.gz") {
		t.Fatal("a manifest was written")
	}
	if !e.Exists(t, prefix+"vol_000001.tar") {
		t.Fatal("the volume of what was listed was not uploaded")
	}

	r = runCLI(t, e, nil, append(append(args, "-resume"), listCommand(t, 0, paths...)...)...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != 2 || m.Run.ResumedVolumes != 1 {
		t.Errorf("resumed run: %d members, %d resumed volumes; want 2 and 1", len(m.Members), m.Run.ResumedVolumes)
	}
}

// Without -journal the message says what starting again takes.
func TestPackProducerFailureNoJournal(t *testing.T) {
	e := newTestS3(t)
	_, paths := packTree(t, []packFile{{"a", []byte("aaa")}})
	prefix := e.Key("run/")
	r := runCLI(t, e, nil, append(packArgs(e, prefix), listCommand(t, 2, paths...)...)...)
	if r.Code != exitFailure || !strings.Contains(r.Stderr, "delete everything under the prefix, and run again") {
		t.Errorf("exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	if e.Exists(t, prefix+"manifest.jsonl.gz") {
		t.Error("a manifest was written")
	}
}

// A failed volume stops a command still listing, rather than waiting for
// it to finish.
func TestPackProducerStoppedOnFailure(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	failVolume(f, "vol_000001.tar")
	// two files that do not fit one volume, so that the first volume is
	// built, and fails, while the command is still listing
	_, paths := packTree(t, []packFile{
		{"a", testData(7<<20, 1)},
		{"b", testData(7<<20, 2)},
	})
	prefix := e.Key("run/")
	pidFile := filepath.Join(t.TempDir(), "pid")
	script := `echo $$ > "$2"; printf '%s\0' "$0" "$1"; while :; do sleep 0.05; done`

	start := time.Now()
	r := runCLI(t, e, nil, append(packArgs(e, prefix), "--", "sh", "-c", script, paths[0], paths[1], pidFile)...)
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if d := time.Since(start); d > 20*time.Second {
		t.Errorf("the run took %s to stop", d)
	}
	b, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	if err := syscall.Kill(pid, 0); err == nil {
		syscall.Kill(pid, syscall.SIGKILL)
		t.Errorf("the command, pid %d, was still running when s3up returned", pid)
	}
}

// A prefix that is refused never starts the command.
func TestPackProducerNotStartedOnRefusal(t *testing.T) {
	e := newTestS3(t)
	prefix := e.Key("run/")
	if r := runCLI(t, e, nil, packArgs(e, prefix)...); r.Code != exitOK {
		t.Fatalf("first run: exit %d\nstderr: %s", r.Code, r.Stderr)
	}
	marker := filepath.Join(t.TempDir(), "ran")
	r := runCLI(t, e, nil, append(packArgs(e, prefix), "--", "touch", marker)...)
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Error("the command ran although the prefix was refused")
	}
}
