package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func fmtSprintf(f string, a ...any) string { return fmt.Sprintf(f, a...) }

// shardFiles returns the regular files a shard's list names, in its
// order, leaving out the directories and links a walk also lists.
func shardFiles(t *testing.T, dir string, s Shard) []string {
	t.Helper()
	paths, err := ReadPathList(filepath.Join(dir, s.List()))
	if err != nil {
		t.Fatal(err)
	}
	var files []string
	for _, path := range paths {
		if fi, err := os.Lstat(path); err == nil && fi.Mode().IsRegular() {
			files = append(files, path)
		}
	}
	return files
}

// bashParses runs "bash -n" over a generated script.  Skips rather than
// fails where bash is not installed, so the suite still runs elsewhere.
func bashParses(t *testing.T, script string) error {
	t.Helper()

	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not installed")
	}

	path := filepath.Join(t.TempDir(), "script.sh")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		return err
	}

	out, err := exec.Command(bash, "-n", path).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s: %s", err, out)
	}
	return nil
}

// TestMain puts stand-in scontrol, sacctmgr and sinfo first on PATH for
// every test, because prep reads the partition from Slurm.  They answer
// from the files in $FAKE_PARTITIONS: <name> holds scontrol's one-line
// partition record, qos-<name> sacctmgr's parsable line, and sinfo the
// "%R %l" listing.  The default directory knows one partition, normal.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "s3up-slurm-fake-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	scripts := map[string]string{
		"scontrol": `#!/bin/bash
# scontrol show partition NAME --oneliner
if [ -f "$FAKE_PARTITIONS/$3" ]; then cat "$FAKE_PARTITIONS/$3"; exit 0; fi
echo "Partition $3 not found" >&2
exit 1
`,
		"sacctmgr": `#!/bin/bash
# sacctmgr --noheader --parsable2 show qos NAME format=...
if [ "${FAKE_SACCTMGR_EXIT:-0}" != 0 ]; then echo "sacctmgr: error: from the fake" >&2; exit 1; fi
cat "$FAKE_PARTITIONS/qos-$5" 2>/dev/null || true
`,
		"sinfo": `#!/bin/bash
cat "$FAKE_PARTITIONS/sinfo" 2>/dev/null || true
`,
	}
	for name, body := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	parts := filepath.Join(dir, "partitions")
	writePartitionFiles(parts, defaultPartitions)
	os.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	os.Setenv("FAKE_PARTITIONS", parts)

	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// defaultPartitions is what the fake Slurm knows unless a test says
// otherwise: normal, with no per-user limits.
var defaultPartitions = map[string]string{
	"normal":     "PartitionName=normal AllowQos=normal QoS=normal MaxTime=2-00:00:00 PreemptMode=OFF State=UP",
	"qos-normal": "normal|||",
	"sinfo":      "normal 2-00:00:00\nnormal 2-00:00:00\nservice 2-00:00:00",
}

func writePartitionFiles(dir string, files map[string]string) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		panic(err)
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body+"\n"), 0o644); err != nil {
			panic(err)
		}
	}
}

// fakePartitions gives a test its own partitions, on top of the default.
func fakePartitions(t *testing.T, files map[string]string) {
	t.Helper()
	dir := t.TempDir()
	writePartitionFiles(dir, defaultPartitions)
	writePartitionFiles(dir, files)
	t.Setenv("FAKE_PARTITIONS", dir)
}
