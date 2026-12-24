package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

func TestParseArgs(t *testing.T) {
	for _, tc := range []struct {
		args      []string
		pos, tail []string
		force     bool
		root      string
	}{
		{[]string{"-force", "a", "b"}, []string{"a", "b"}, nil, true, ""},
		{[]string{"a", "-force", "b"}, []string{"a", "b"}, nil, true, ""},
		{[]string{"a", "b", "-session-root", "r"}, []string{"a", "b"}, nil, false, "r"},
		// After "--" nothing is a flag of ours, even what looks like one.
		{[]string{"a", "--", "-force", "--account=x"}, []string{"a"}, []string{"-force", "--account=x"}, false, ""},
		{[]string{"a", "--"}, []string{"a"}, []string{}, false, ""},
		{nil, nil, nil, false, ""},
	} {
		fs := newFlagSet("t", io.Discard, "")
		force := fs.Bool("force", false, "")
		root := fs.String("session-root", "", "")
		pos, tail, err := parseArgs(fs, tc.args)
		if err != nil || !slices.Equal(pos, tc.pos) || !slices.Equal(tail, tc.tail) ||
			(tail == nil) != (tc.tail == nil) || *force != tc.force || *root != tc.root {
			t.Errorf("%q: pos %q tail %q force %v root %q err %v", tc.args, pos, tail, *force, *root, err)
		}
	}

	fs := newFlagSet("t", io.Discard, "")
	if _, _, err := parseArgs(fs, []string{"a", "-nope"}); err == nil {
		t.Error("an unknown flag after an argument was accepted")
	}
}

// TestFlagsAfterLabels checks the commands that take labels accept their
// flags on either side, as "clean L -force" was refused on Sherlock.
func TestFlagsAfterLabels(t *testing.T) {
	t.Run("clean", func(t *testing.T) {
		_, root, labels, dir := cleanFixture(t)
		code, stdout, stderr := runCmd("clean", labels[1], "-force", "-session-root", root)
		if code != 0 || exists(t, dir(1)) {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
	})
	t.Run("submit", func(t *testing.T) {
		slurm := newFakeSlurm(t)
		_, dir, root := slurmSession(t)
		code, stdout, stderr := runCmd("submit", filepath.Base(dir), "-then-verify", "-session-root", root, "--", "--account=x")
		if code != 0 {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
		calls := slurm.calls()
		if len(calls) != 2 || calls[0][1] != "--parsable --account=x pack.job" ||
			!strings.HasSuffix(calls[1][1], " --account=x verify.job") {
			t.Fatalf("sbatch calls %q", calls)
		}
	})
	t.Run("status", func(t *testing.T) {
		newFakeSlurm(t)
		dir, root, label := statusSession(t)
		record(t, dir, Submission{Kind: kindPack, JobID: "1000", Submitted: time.Now()})
		code, stdout, stderr := runCmd("status", label, "-session-root", root)
		if code != 0 || !strings.Contains(stdout, "Pack array:   1000") {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
	})
	t.Run("review", func(t *testing.T) {
		_, root, label := statusSession(t)
		code, stdout, stderr := runCmd("review", label, "-session-root", root)
		if code != 0 || strings.Contains(stderr, "no session") {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
	})
	t.Run("prep", func(t *testing.T) {
		fakeEnv(t, s3fake.New(t, "b"))
		src := t.TempDir()
		if err := os.WriteFile(filepath.Join(src, "a.dat"), []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
		root := t.TempDir()
		code, stdout, stderr := runCmd("prep", src, "b/packs/", "-session-root", root, "-label", "late", "-partition", "normal")
		if code != 0 {
			t.Fatalf("exit %d: %s%s", code, stdout, stderr)
		}
		if dirs, _ := filepath.Glob(filepath.Join(root, "late.*")); len(dirs) != 1 {
			t.Fatalf("sessions under %s: %q", root, dirs)
		}
	})
	t.Run("stray arguments", func(t *testing.T) {
		newFakeSlurm(t)
		_, root, label := statusSession(t)
		for _, args := range [][]string{
			{"status", label, "extra", "-session-root", root},
			{"review", label, "extra", "-session-root", root},
			{"list", "extra", "-session-root", root},
			{"clean", label, "-session-root", root, "--", "x"},
		} {
			if code, _, _ := runCmd(args...); code != 2 {
				t.Errorf("%q: exit %d, want 2", args, code)
			}
		}
	})
}

// TestHelpText checks that every command's help fits an 80-column terminal,
// and that prep's says what the options it takes no default for come to.
func TestHelpText(t *testing.T) {
	help := map[string]string{}
	_, stdout, _ := runCmd("-h")
	help["s3up-slurm"] = stdout
	for _, m := range regexp.MustCompile(`(?m)^  ([a-z]+)\b`).FindAllStringSubmatch(stdout, -1) {
		if name := m[1]; name != "version" {
			_, _, stderr := runCmd(name, "-h")
			help[name] = stderr
		}
	}
	if len(help) != 10 {
		t.Errorf("%d help texts, want 10, for s3up-slurm and its 9 commands with options", len(help))
	}
	for name, text := range help {
		if !strings.HasPrefix(text, "usage: s3up-slurm") {
			t.Errorf("%s: no usage line in %q", name, text)
		}
		for _, line := range strings.Split(text, "\n") {
			if len(line) > helpWidth || strings.Contains(line, "\t") {
				t.Errorf("%s: a line of %d columns, or with a tab: %q", name, len(line), line)
			}
		}
	}

	words := strings.Join(strings.Fields(help["prep"]), " ")
	site := DefaultSite()
	for _, want := range []string{
		fmt.Sprintf("-shard-size size size of the files in each shard, which one pack task packs (default %s)", DefaultShardSize),
		fmt.Sprintf("-cpus-per-task int CPUs per pack task (default %d)", site.CPUsPerTask),
		fmt.Sprintf("as sbatch takes it (default %s)", site.MemPerTask),
		"volumes each pack task sends at once (default 1)",
	} {
		if !strings.Contains(words, want) {
			t.Errorf("prep -h does not say %q:\n%s", want, help["prep"])
		}
	}
	if !strings.Contains(help["clean"], "\n  -n    say what would be removed, and remove nothing\n") {
		t.Errorf("clean -h does not have -n on one line:\n%s", help["clean"])
	}
}
