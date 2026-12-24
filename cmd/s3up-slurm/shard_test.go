package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func entries(sizes ...int64) []Entry {
	out := make([]Entry, len(sizes))
	for i, s := range sizes {
		out[i] = Entry{Size: s, Path: fmt.Sprintf("/src/f%04d", i)}
	}
	return out
}

func shardBytes(g []Entry) int64 {
	var n int64
	for _, e := range g {
		n += e.Size
	}
	return n
}

func TestShardsKeepsEveryFileExactlyOnce(t *testing.T) {
	in := entries(10, 20, 30, 40, 50, 60, 70, 80, 90, 100)

	for _, target := range []int64{1, 15, 100, 150, 1000, 10000} {
		seen := map[string]int{}
		var total int64
		for _, g := range Shards(in, target, 0) {
			for _, e := range g {
				seen[e.Path]++
				total += e.Size
			}
		}
		if len(seen) != len(in) {
			t.Errorf("target %d: %d distinct paths, want %d", target, len(seen), len(in))
		}
		for p, n := range seen {
			if n != 1 {
				t.Errorf("target %d: %s appears %d times", target, p, n)
			}
		}
		if want := shardBytes(in); total != want {
			t.Errorf("target %d: %d bytes, want %d", target, total, want)
		}
	}
}

func TestShardsRespectsTheTargetExceptForOversizeMembers(t *testing.T) {
	const target = 100
	in := entries(30, 30, 30, 30, 250, 10)

	for i, g := range Shards(in, target, 0) {
		b := shardBytes(g)
		if b > target && len(g) != 1 {
			t.Errorf("shard %d holds %d bytes in %d files, over the %d target",
				i+1, b, len(g), target)
		}
	}
}

// A file bigger than the target gets a shard to itself rather than being
// refused or merged, because s3up gives such a member its own volume.
func TestShardsGivesAnOversizeMemberItsOwnShard(t *testing.T) {
	in := entries(10, 500, 10)

	got := Shards(in, 100, 0)
	if len(got) != 3 {
		t.Fatalf("got %d shards, want 3", len(got))
	}
	if len(got[1]) != 1 || got[1][0].Size != 500 {
		t.Errorf("the 500 byte file should be alone in shard 2, got %v", got[1])
	}
}

// shard.py took a shard count and advanced one shard per file, so asking
// for 48 shards of a dataset holding twenty-one oversize files silently
// produced 37.  Taking a target size instead makes the count an output,
// which is why the array range can be derived rather than typed.
func TestShardsNeverSilentlyReturnsFewerThanTheDataNeeds(t *testing.T) {
	// twenty files of 51 units against a 43 unit target: every one is
	// oversize, so there must be exactly twenty shards
	sizes := make([]int64, 20)
	for i := range sizes {
		sizes[i] = 51
	}

	got := Shards(entries(sizes...), 43, 0)
	if len(got) != 20 {
		t.Fatalf("got %d shards, want 20: an oversize member must not be merged", len(got))
	}
}

func TestShardsIsDeterministic(t *testing.T) {
	in := entries(7, 19, 3, 44, 2, 81, 15, 6)

	first := Shards(in, 50, 0)
	for i := 0; i < 5; i++ {
		got := Shards(in, 50, 0)
		if len(got) != len(first) {
			t.Fatalf("run %d produced %d shards, first run produced %d",
				i, len(got), len(first))
		}
		for j := range got {
			if len(got[j]) != len(first[j]) {
				t.Errorf("run %d shard %d holds %d files, first run %d",
					i, j, len(got[j]), len(first[j]))
			}
		}
	}
}

// A shard closes at whichever limit it reaches first, and 0 files is no
// limit.
func TestShardsLimitsFiles(t *testing.T) {
	for _, tc := range []struct {
		sizes    []int64
		maxFiles int
		want     []int
	}{
		{[]int64{1, 1, 1, 1, 1}, 0, []int{5}},
		{[]int64{1, 1, 1, 1, 1}, 5, []int{5}},
		{[]int64{1, 1, 1, 1, 1}, 2, []int{2, 2, 1}},
		{[]int64{0, 0, 0}, 1, []int{1, 1, 1}},
		{[]int64{60, 60, 1, 1, 1, 1}, 3, []int{1, 3, 2}},
		{[]int64{500, 1, 1, 1}, 2, []int{1, 2, 1}},
	} {
		var got []int
		next := 0
		for _, g := range Shards(entries(tc.sizes...), 100, tc.maxFiles) {
			got = append(got, len(g))
			for _, e := range g {
				if want := fmt.Sprintf("/src/f%04d", next); e.Path != want {
					t.Errorf("%v by %d: got %s, want %s", tc.sizes, tc.maxFiles, e.Path, want)
				}
				next++
			}
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%v by %d files: shards of %v files, want %v", tc.sizes, tc.maxFiles, got, tc.want)
		}
	}
}

// Files cost time as well as bytes, and a plan made before they were
// counted has no rate for them.
func TestPackWorkCountsFiles(t *testing.T) {
	site := Site{AssumedRate: 1000, AssumedFileRate: 10}
	if got := site.packWork(5000, 20); got != 7000 {
		t.Errorf("packWork = %d, want 7000", got)
	}
	site.AssumedFileRate = 0
	if got := site.packWork(5000, 20); got != 5000 {
		t.Errorf("packWork without a file rate = %d, want 5000", got)
	}

	// the slowest shard is the one with the most files, not the largest
	p := &Plan{Site: Site{AssumedRate: 1000, AssumedFileRate: 10}, Shards: []Shard{
		{Number: 1, Bytes: 9000, Files: 1}, {Number: 2, Bytes: 10, Files: 100}, {Number: 3, Bytes: 5000, Files: 2}}}
	if s, work := p.slowestPack(); s.Number != 2 || work != 10010 {
		t.Errorf("slowestPack = shard %d, %d", s.Number, work)
	}
	if p.LargestShard() != 9000 || p.mostFiles() != 100 {
		t.Errorf("largest %d bytes, most files %d", p.LargestShard(), p.mostFiles())
	}
}

func TestShardsOfNothingIsNothing(t *testing.T) {
	if got := Shards(nil, 100, 0); len(got) != 0 {
		t.Errorf("got %d shards from no entries, want 0", len(got))
	}
}

// NUL is the only byte a path cannot hold, and the December 2026 pilot
// found a real file whose name held a tab.
func TestPathListSurvivesAwkwardNames(t *testing.T) {
	dir := t.TempDir()
	in := []Entry{
		{Size: 1, Path: "/src/plain.dat"},
		{Size: 2, Path: "/src/odd name\twith tab.dat"},
		{Size: 3, Path: "/src/new\nline.dat"},
		{Size: 4, Path: "/src/quote'and\"quote.dat"},
		{Size: 5, Path: "/src/\xff\xfe not utf8.dat"},
	}

	list := filepath.Join(dir, "shard.nul")
	if err := WritePathList(list, in); err != nil {
		t.Fatal(err)
	}

	n, err := CountPathList(list)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(in) {
		t.Errorf("counted %d records, want %d", n, len(in))
	}

	b, err := os.ReadFile(list)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range in {
		if !contains(string(b), e.Path+"\x00") {
			t.Errorf("%q did not survive the round trip", e.Path)
		}
	}
}

func TestSizeListRoundTrip(t *testing.T) {
	dir := t.TempDir()
	in := []Entry{
		{Size: 0, Path: "/src/empty"},
		{Size: 1 << 40, Path: "/src/big"},
		{Size: 7, Path: "/src/odd\tname"},
	}

	path := filepath.Join(dir, "paths.sz")
	if err := WriteSizeList(path, in); err != nil {
		t.Fatal(err)
	}
	got, err := ReadSizeList(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(in) {
		t.Fatalf("read %d entries, want %d", len(got), len(in))
	}
	for i := range in {
		if got[i] != in[i] {
			t.Errorf("entry %d is %+v, want %+v", i, got[i], in[i])
		}
	}
}

// A walk keeps regular files, directories, the root among them, and
// symbolic links, in path order, and follows no link.
func TestWalkKeepsDirectoriesAndLinks(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.dat"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "b.dat"), []byte("hi"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("a.dat", filepath.Join(dir, "link")); err != nil {
		t.Skipf("symlinks unavailable: %s", err)
	}
	// a link to a directory is kept as a link, and not walked into
	if err := os.Symlink("sub", filepath.Join(dir, "dirlink")); err != nil {
		t.Fatal(err)
	}

	walked, err := Walk(dir, true, func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	if walked.Unlisted != 0 || len(walked.Unreadable) != 0 || len(walked.Excluded) != 0 {
		t.Errorf("%d unlisted, %v unreadable and %v excluded, want none",
			walked.Unlisted, walked.Unreadable, walked.Excluded)
	}
	want := []Entry{
		{0, dir},
		{5, filepath.Join(dir, "a.dat")},
		{0, filepath.Join(dir, "dirlink")},
		{0, filepath.Join(dir, "link")},
		{0, filepath.Join(dir, "sub")},
		{2, filepath.Join(dir, "sub", "b.dat")},
	}
	if fmt.Sprint(walked.Entries) != fmt.Sprint(want) {
		t.Errorf("walked\n%v\nwant\n%v", walked.Entries, want)
	}
	if walked.Dirs != 2 || walked.Symlinks != 2 {
		t.Errorf("%d directories and %d links, want 2 and 2", walked.Dirs, walked.Symlinks)
	}
}

func TestDeriveTime(t *testing.T) {
	const mib = 1 << 20

	cases := []struct {
		name  string
		bytes int64
		rate  int64
		max   time.Duration
		want  time.Duration
	}{
		{"tiny work still gets half an hour", 1, 40 * mib, 48 * time.Hour, 30 * time.Minute},
		{"100GiB at 40MiB/s, trebled, to the quarter hour",
			100 << 30, 40 * mib, 48 * time.Hour, 2*time.Hour + 15*time.Minute},
		{"held at the partition maximum",
			10 << 40, 40 * mib, 2 * time.Hour, 2 * time.Hour},
		{"a zero rate does not divide by zero",
			1 << 30, 0, 48 * time.Hour, 48 * time.Hour},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := time.Duration(deriveTime(c.bytes, c.rate, c.max))
			if got != c.want {
				t.Errorf("deriveTime(%d, %d, %s) = %s, want %s",
					c.bytes, c.rate, c.max, got, c.want)
			}
		})
	}
}

// The derived limit must be long enough for the work and short enough to
// backfill.  A day for a job that takes forty minutes is what turned a
// 37-task array into fourteen tasks and a thirty minute stall.
func TestDerivedTimeIsNeverADay(t *testing.T) {
	const mib = 1 << 20

	for _, shard := range []int64{1 << 20, 1 << 30, 50 << 30, 100 << 30} {
		got := time.Duration(deriveTime(shard, 40*mib, 48*time.Hour))
		if got >= 24*time.Hour {
			t.Errorf("a %s shard derived --time=%s", ByteSize(shard), got)
		}
		if want := time.Duration(shard/(40*mib)) * time.Second; got < want {
			t.Errorf("a %s shard derived --time=%s, under the %s it needs",
				ByteSize(shard), got, want)
		}
	}
}

func TestParseTime(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"#SBATCH --time=1-00:00:00", 24 * time.Hour, true},
		{"#SBATCH --time=2:00:00", 2 * time.Hour, true},
		{"#SBATCH --time=00:30:00", 30 * time.Minute, true},
		{"#SBATCH --time=30:00", 30 * time.Minute, true},
		{"#SBATCH --time=30", 30 * time.Minute, true},
		{"#SBATCH --time=1-12", 36 * time.Hour, true},
		{"#SBATCH --time=1-12:30", 36*time.Hour + 30*time.Minute, true},
		{"#SBATCH --time=7-00:00:00", 7 * 24 * time.Hour, true},
		{"#SBATCH --job-name=x", 0, false},
		{"#SBATCH --time=bogus", 0, false},
	}

	for _, c := range cases {
		got, ok := parseTime(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("parseTime(%q) = %s, %v; want %s, %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestParseArray(t *testing.T) {
	lo, hi, throttle, ok := parseArray("#SBATCH --array=1-37%12\n")
	if !ok || lo != 1 || hi != 37 || throttle != 12 {
		t.Errorf("got %d-%d%%%d ok=%v, want 1-37%%12 ok=true", lo, hi, throttle, ok)
	}

	// without a throttle every task may run at once, which is what the
	// concurrency check has to assume
	_, _, throttle, ok = parseArray("#SBATCH --array=1-8\n")
	if !ok || throttle != 8 {
		t.Errorf("got throttle %d ok=%v, want 8 true", throttle, ok)
	}

	if _, _, _, ok := parseArray("#SBATCH --nodes=1\n"); ok {
		t.Error("parsed an array range out of a line that has none")
	}
}

func TestDurationSlurm(t *testing.T) {
	cases := []struct{ in, want string }{
		{"30m", "00:30:00"},
		{"2h", "02:00:00"},
		{"24h", "1-00:00:00"},
		{"49h30m", "2-01:30:00"},
		{"90s", "00:01:30"},
		// Slurm's own forms, as the job files show them
		{"02:15:00", "02:15:00"},
		{"2-00:00:00", "2-00:00:00"},
		{"1-12", "1-12:00:00"},
		{"45:00", "00:45:00"},
		{"90", "01:30:00"},
	}
	for _, c := range cases {
		var d Duration
		if err := d.Set(c.in); err != nil {
			t.Fatal(err)
		}
		if got := d.Slurm(); got != c.want {
			t.Errorf("Duration(%s).Slurm() = %s, want %s", c.in, got, c.want)
		}
	}
}

func TestDurationRefuses(t *testing.T) {
	for _, bad := range []string{"", "lots", "2h:00", "-5m", "-1:00", "1--5", "01:-5:00", "+90", "1:2:3:4"} {
		var d Duration
		if err := d.Set(bad); err == nil {
			t.Errorf("Duration.Set(%q) accepted, as %v", bad, time.Duration(d))
		}
	}
}

// TestSiteMaxTimeTakesSlurmForm checks that a site file's max_time, which
// reads through Duration, takes the form the job files show.
func TestSiteMaxTimeTakesSlurmForm(t *testing.T) {
	path := filepath.Join(t.TempDir(), "site.json")
	if err := os.WriteFile(path, []byte(`{"max_time": "1-12:00:00"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := LoadSite(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := time.Duration(s.MaxTime); got != 36*time.Hour {
		t.Errorf("max_time %v, want 36h", got)
	}
}

func TestSplitTarget(t *testing.T) {
	cases := []struct {
		in             string
		bucket, prefix string
		wantErr        bool
	}{
		{"bucket", "bucket", "", false},
		{"bucket/", "bucket", "", false},
		{"bucket/p", "bucket", "p/", false},
		{"bucket/p/", "bucket", "p/", false},
		{"bucket/a/b/c", "bucket", "a/b/c/", false},
		{"s3://bucket/p/", "bucket", "p/", false},
		{"", "", "", true},
		{"/p/", "", "", true},
	}
	for _, c := range cases {
		b, p, err := splitTarget(c.in)
		if (err != nil) != c.wantErr {
			t.Errorf("splitTarget(%q) error = %v, wantErr %v", c.in, err, c.wantErr)
			continue
		}
		if err == nil && (b != c.bucket || p != c.prefix) {
			t.Errorf("splitTarget(%q) = %q, %q; want %q, %q", c.in, b, p, c.bucket, c.prefix)
		}
	}
}

// Every value the generator puts in a script goes through shellQuote,
// because a bucket, a prefix or a path can hold characters that would
// otherwise end the word.
func TestShellQuote(t *testing.T) {
	cases := []struct{ in, want string }{
		{"plain", "'plain'"},
		{"with space", "'with space'"},
		{"it's", `'it'\''s'`},
		{"$HOME", "'$HOME'"},
		{"a;rm -rf /", "'a;rm -rf /'"},
	}
	for _, c := range cases {
		if got := shellQuote(c.in); got != c.want {
			t.Errorf("shellQuote(%q) = %s, want %s", c.in, got, c.want)
		}
	}
}

func contains(haystack, needle string) bool {
	return len(needle) == 0 || (len(haystack) >= len(needle) &&
		indexOf(haystack, needle) >= 0)
}

func indexOf(h, n string) int {
	for i := 0; i+len(n) <= len(h); i++ {
		if h[i:i+len(n)] == n {
			return i
		}
	}
	return -1
}
