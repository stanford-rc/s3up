package s3src

import (
	"strings"
	"testing"
	"time"
)

func TestGlobMatch(t *testing.T) {
	cases := []struct {
		pattern string
		key     string
		want    bool
	}{
		{"*.jpg", "a.jpg", true},
		{"*.jpg", "x/y/a.jpg", true},
		{"*.jpg", "a.jpgx", false},
		{"/*.jpg", "a.jpg", true},
		{"/*.jpg", "x/a.jpg", false},
		{"b/c", "b/c", true},
		{"b/c", "a/b/c", true},
		{"b/c", "ab/c", false},
		{"/a/**", "a/b/c", true},
		{"/a/**", "a/", true},
		{"/a/**", "ab/c", false},
		{"/a/**", "a", false},
		{"**", "any/thing\nat all", true},
		{"file?.txt", "file1.txt", true},
		{"file?.txt", "file/.txt", false},
		{"file?.txt", "file\u00fc.txt", true},
		{"[a-c]*", "b1", true},
		{"[a-c]*", "d1", false},
		{"[!a-c]*", "d1", true},
		{"[!a-c]*", "b1", false},
		{"{a,b}.txt", "a.txt", true},
		{"{a,b}.txt", "b.txt", true},
		{"{a,b}.txt", "c.txt", false},
		{`\*.txt`, "*.txt", true},
		{`\*.txt`, "a.txt", false},
		{"a.b", "aXb", false},
		{"a+b(c)", "a+b(c)", true},
		{"x,y", "x,y", true},
	}
	for _, c := range cases {
		re, err := globRegexp(c.pattern)
		if err != nil {
			t.Errorf("%q: %v", c.pattern, err)
			continue
		}
		if got := re.MatchString(c.key); got != c.want {
			t.Errorf("%q against %q = %v, want %v", c.pattern, c.key, got, c.want)
		}
	}
}

func TestGlobErrors(t *testing.T) {
	for _, p := range []string{"", "/", "dir/", "[abc", "[]", "{a,{b}}", "}", `a\`, "{a"} {
		if _, err := globRegexp(p); err == nil {
			t.Errorf("%q: accepted", p)
		}
	}
	_, err := globRegexp("dir/")
	if err == nil || !strings.Contains(err.Error(), `"/**"`) {
		t.Errorf("trailing slash error does not suggest /**: %v", err)
	}
}

func TestFilterFirstMatchWins(t *testing.T) {
	var f Filter
	must(t, f.Exclude("*.tmp"))
	must(t, f.Include("**"))
	if f.MatchKey("a/b.tmp") || !f.MatchKey("a/b.txt") {
		t.Error("exclude then include: wrong")
	}

	var g Filter
	must(t, g.Include("**"))
	must(t, g.Exclude("*.tmp"))
	if !g.MatchKey("a/b.tmp") {
		t.Error("include then exclude: the include should win")
	}
}

func TestFilterIncludeImpliesExclude(t *testing.T) {
	var f Filter
	if !f.MatchKey("anything") {
		t.Error("an empty filter must take everything")
	}
	must(t, f.Include("/a/**"))
	if f.MatchKey("b/c") || !f.MatchKey("a/c") {
		t.Error("with an include, an unmatched key must be left out")
	}

	var g Filter
	must(t, g.Exclude("*.tmp"))
	if !g.MatchKey("b/c") {
		t.Error("with only excludes, an unmatched key must be taken")
	}
}

func TestFilterPrefix(t *testing.T) {
	cases := []struct {
		includes []string
		excludes []string
		want     string
	}{
		{nil, nil, ""},
		{nil, []string{"/a/**"}, ""},
		{[]string{"/runs/2026-*/raw/**"}, nil, "runs/2026-"},
		{[]string{"/runs/2026-*/raw/**", "/runs/2025/**"}, nil, "runs/202"},
		{[]string{"/runs/**", "*.jpg"}, nil, ""},
		{[]string{"/runs/**", "runs/*.jpg"}, nil, ""},
		{[]string{`/a\*b`}, nil, "a"},
		{[]string{"/a/{b,c}/**"}, nil, "a/"},
		{[]string{"/a/**", "/b/**"}, nil, ""},
	}
	for _, c := range cases {
		var f Filter
		for _, p := range c.excludes {
			must(t, f.Exclude(p))
		}
		for _, p := range c.includes {
			must(t, f.Include(p))
		}
		if got := f.Prefix(); got != c.want {
			t.Errorf("includes %q: Prefix() = %q, want %q", c.includes, got, c.want)
		}
	}
}

func TestFilterAttrs(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(24 * time.Hour)
	max := int64(100)
	f := Filter{MinSize: 10, MaxSize: &max, Newer: t0, Older: t1}

	cases := []struct {
		size  int64
		mtime time.Time
		want  bool
	}{
		{10, t0, true},
		{9, t0, false},
		{100, t0, true},
		{101, t0, false},
		{50, t0.Add(-time.Millisecond), false},
		{50, t1.Add(-time.Millisecond), true},
		{50, t1, false},
	}
	for _, c := range cases {
		if got := f.MatchAttrs(c.size, c.mtime); got != c.want {
			t.Errorf("size %d at %s: %v, want %v", c.size, c.mtime, got, c.want)
		}
	}

	var zero Filter
	if !zero.MatchAttrs(0, time.Time{}) {
		t.Error("the zero filter must take an empty object")
	}
	if !zero.Match("x", 0, time.Time{}) {
		t.Error("the zero filter must take everything")
	}
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
