package main

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// prep -files takes the paths a list names, as given: relative ones made
// absolute, links unresolved, and missing or irregular paths kept so that
// pack records them, with repeats kept once.
func TestPrepFiles(t *testing.T) {
	src := t.TempDir()
	for _, name := range []string{"a", "d/c"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(src, name)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(src, name), []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(src, "link")
	if err := os.Symlink(filepath.Join(src, "a"), link); err != nil {
		t.Skipf("cannot make a symlink: %s", err)
	}
	missing := filepath.Join(src, "gone")

	// a relative path, resolved against the directory prep runs in
	t.Chdir(src)
	listFile := filepath.Join(t.TempDir(), "changed-2026-12-22.nul")
	// d is listed as itself, without what it holds
	list := strings.Join([]string{"a", link, "d/c", missing, filepath.Join(src, "a"), "d"}, "\x00") + "\x00"
	if err := os.WriteFile(listFile, []byte(list), 0o644); err != nil {
		t.Fatal(err)
	}

	fakeEnv(t, s3fake.New(t, "b"))
	root := t.TempDir()
	code, stdout, stderr := runCmd("prep", "-session-root", root, "-partition", "normal",
		"-files", listFile, "b/packs/")
	dirs, _ := filepath.Glob(filepath.Join(root, "*"))
	if code != 0 || len(dirs) != 1 {
		t.Fatalf("prep exited %d leaving %q\nstdout:\n%s\nstderr:\n%s", code, dirs, stdout, stderr)
	}
	p, err := LoadPlan(dirs[0])
	if err != nil {
		t.Fatal(err)
	}

	if p.List != listFile || p.Source != "" {
		t.Errorf("plan list %q, source %q; want %q and none", p.List, p.Source, listFile)
	}
	if !strings.HasPrefix(p.Label, "changed-2026-12-22.") {
		t.Errorf("label %q is not named after the list", p.Label)
	}
	if p.Files != 5 || p.Dirs != 1 || p.Symlinks != 1 || p.ListMissing != 1 || p.ListNotRegular != 0 || p.ListDuplicates != 1 {
		t.Errorf("plan: %d paths, %d dirs, %d links, %d missing, %d not regular, %d duplicates; want 5, 1, 1, 1, 0, 1",
			p.Files, p.Dirs, p.Symlinks, p.ListMissing, p.ListNotRegular, p.ListDuplicates)
	}

	var listed []string
	for _, s := range p.Shards {
		b, err := os.ReadFile(filepath.Join(p.Dir(), s.List()))
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, strings.Split(strings.TrimRight(string(b), "\x00"), "\x00")...)
	}
	want := []string{filepath.Join(src, "a"), filepath.Join(src, "d"), filepath.Join(src, "d/c"), missing, link}
	if strings.Join(listed, "\n") != strings.Join(sorted(want), "\n") {
		t.Errorf("shard lists hold\n%s\nwant\n%s", strings.Join(listed, "\n"), strings.Join(sorted(want), "\n"))
	}

	for _, re := range []string{
		`(?m)^List: +` + regexp.QuoteMeta(listFile) + `$`,
		`(?m)^Contents: +3 files, 8B, 1 directories and 1 symbolic links$`,
		`(?m)^Listed: +1 paths missing and 0 devices, sockets or FIFOs`,
		`(?m)^Duplicates: +1 paths listed more than once, kept once`,
	} {
		if !regexp.MustCompile(re).MatchString(stdout) {
			t.Errorf("prep output does not match %s:\n%s", re, stdout)
		}
	}
}

func sorted(s []string) []string {
	out := slices.Clone(s)
	slices.Sort(out)
	return out
}

func TestPrepFilesUsage(t *testing.T) {
	fakeEnv(t, s3fake.New(t, "b"))
	root := t.TempDir()
	lines := filepath.Join(t.TempDir(), "lines.txt")
	if err := os.WriteFile(lines, []byte("/a\n/b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for name, args := range map[string][]string{
		"stdin without a label": {"-files", "-", "b/packs/"},
		"a list and a source":   {"-files", "x.nul", t.TempDir(), "b/packs/"},
		"no such list":          {"-files", filepath.Join(t.TempDir(), "none.nul"), "b/packs/"},
		"no NULs":               {"-files", lines, "b/packs/"},
	} {
		code, _, stderr := runCmd(append([]string{"prep", "-session-root", root, "-partition", "normal"}, args...)...)
		if code == 0 {
			t.Errorf("%s: prep exited 0\nstderr: %s", name, stderr)
		}
		if name == "no NULs" && !strings.Contains(stderr, "-print0") {
			t.Errorf("%s: stderr: %s", name, stderr)
		}
	}
	if dirs, _ := filepath.Glob(filepath.Join(root, "*")); len(dirs) != 0 {
		t.Errorf("refused preps left %q", dirs)
	}
}
