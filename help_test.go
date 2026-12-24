package main

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestCLIHelp(t *testing.T) {
	overview, err := helpFor(nil)
	if err != nil {
		t.Fatal(err)
	}
	pack, err := helpFor([]string{"pack"})
	if err != nil {
		t.Fatal(err)
	}
	resume, err := helpFor([]string{"resume"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-h"}, overview},
		{[]string{"-help"}, overview},
		{[]string{"--help"}, overview},
		{[]string{"-help", "pack"}, pack},
		{[]string{"-help", "guide"}, renderHelp(guideText)},
		{[]string{"-h", "pack"}, pack},
		{[]string{"-help", "pack", "resume"}, pack + "\n" + resume},
	} {
		r := runCLI(t, nil, nil, tc.args...)
		if r.Code != exitOK || r.Stdout != tc.want || r.Stderr != "" {
			t.Errorf("%q: exit %d, or not the text wanted\nstdout: %.300s\nstderr: %s", tc.args, r.Code, r.Stdout, r.Stderr)
		}
	}

	r := runCLI(t, nil, nil, "-help", "nonsense")
	if r.Code != exitUsage || r.Stdout != "" || !strings.Contains(r.Stderr, `no topic "nonsense"; the topics are guide, usage, `) ||
		!strings.Contains(r.Stderr, "terms and all") {
		t.Errorf("an unknown topic: exit %d\n%s%s", r.Code, r.Stdout, r.Stderr)
	}
}

// The overview leaves out how to install s3up, and lists every topic, in
// order and nothing else.
func TestHelpOverview(t *testing.T) {
	text, _ := helpFor(nil)
	if !strings.Contains(text, "COMMON COMMANDS") || strings.Contains(text, "INSTALLING") || strings.Contains(text, "git clone") {
		t.Errorf("the overview is\n%s", text)
	}
	if n := strings.Count(text, "\n"); n > 90 {
		t.Errorf("the overview is %d lines", n)
	}
	_, table, _ := strings.Cut(readmeText, "| Topic |")
	table, _, _ = strings.Cut(table, "\n\n")
	var got []string
	want := []string{topicGuide}
	for _, m := range regexp.MustCompile("(?m)^\\| `([a-z]+)` \\|").FindAllStringSubmatch(table, -1) {
		got = append(got, m[1])
	}
	for _, topic := range helpTopics {
		want = append(want, topic.name)
	}
	if want = append(want, topicAll); !slices.Equal(got, want) {
		t.Errorf("README.md lists the topics\n%q\nwant\n%q", got, want)
	}
}

// Every section of the reference is in exactly one topic.
func TestHelpTopicsCoverReference(t *testing.T) {
	in := map[string]int{}
	for _, topic := range helpTopics {
		for _, h := range topic.headings {
			in[h]++
		}
	}
	for _, s := range splitSections(referenceText) {
		if in[s.title] != 1 {
			t.Errorf("section %q is in %d topics", s.title, in[s.title])
		}
		delete(in, s.title)
	}
	for h := range in {
		t.Errorf("a topic names a section %q, which REFERENCE.md does not have", h)
	}
}

// -help options has a description of every option s3up accepts, under a line
// that starts with an option, which is where s3up-slurm looks for it.
func TestHelpDescribesEveryOption(t *testing.T) {
	text, err := helpFor([]string{"options"})
	if err != nil {
		t.Fatal(err)
	}
	r := runCLI(t, nil, nil, "-no-such-option")
	names := regexp.MustCompile(`(?m)^  -([a-z0-9-]+)`).FindAllStringSubmatch(r.Stderr, -1)
	if len(names) < 50 {
		t.Fatalf("s3up lists %d options", len(names))
	}
	for _, m := range names {
		if slices.Contains([]string{"help", "cpu-profile", "mem-profile", "trace"}, m[1]) {
			continue // beside -h, or for working on s3up itself
		}
		if !regexp.MustCompile(`(?m)^    (-.*[ ,|])?-` + m[1] + `( |,|$)[^\n]*\n\n        \S`).MatchString(text) {
			t.Errorf("-help options does not describe -%s", m[1])
		}
	}
}

// Both documents keep to the Markdown that renderHelp knows.
func TestHelpMarkdown(t *testing.T) {
	line := regexp.MustCompile("^( {2})*(#{1,3} \\S|- \\S|\\| |```$|[^\\s#|>+*-]|\\*\\*|-[a-z(])")
	for name, md := range map[string]string{"README.md": readmeText, "GUIDE.md": guideText, "REFERENCE.md": referenceText} {
		fenced := false
		for i, l := range strings.Split(md, "\n") {
			if strings.HasPrefix(strings.TrimSpace(l), "```") {
				fenced = !fenced
			}
			if fenced || l == "" || strings.HasSuffix(l, "```") {
				continue
			}
			if !line.MatchString(l) || strings.HasSuffix(l, " ") {
				t.Errorf("%s:%d: %q", name, i+1, l)
			}
			// what GitHub would take for HTML or emphasis
			bare := regexp.MustCompile("`[^`]*`").ReplaceAllString(l, "")
			if strings.ContainsAny(strings.ReplaceAll(bare, "**", ""), "<*_`") {
				t.Errorf("%s:%d: a mark outside of `code`: %q", name, i+1, l)
			}
		}
		if fenced {
			t.Errorf("%s: a code block is not closed", name)
		}
	}
}

func TestRenderHelp(t *testing.T) {
	long := strings.TrimSpace(strings.Repeat("word ", 30))
	md := "# Title\n\n## Part one\n\nSay `-x <y>` and **this**, see [there](a.md#b).\n\n" + long + "\n\n" +
		"```\n$ run **as is** `x`\n\n    more\n```\n\n### Sub\n\n- one\n- " + long + "\n\n" +
		"- **`-key string`**\n\n  Its name:\n\n  ```\n  a/b\n  ```\n\n  - first\n  - second\n\n- plain\n\n  and more\n\nAfter.\n\n" +
		"| A | B |\n| --- | --- |\n| `a\\|b` | c |\n| d | " + long + "\n"
	want := `Title

PART ONE

    Say -x <y> and this, see there.

    word word word word word word word word word word word word word word word
    word word word word word word word word word word word word word word word

        $ run **as is** ` + "`x`" + `

            more

    Sub
    ---

    - one
    - word word word word word word word word word word word word word word
      word word word word word word word word word word word word word word
      word word

    -key string

        Its name:

            a/b

        - first
        - second

    - plain

      and more

    After.

    A    B
    ---  ---------------------------------------------------------------------
    a|b  c

    d    word word word word word word word word word word word word word word
         word word word word word word word word word word word word word word
         word word
`
	if got := renderHelp(md); got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}

	// only code and single words are too wide for the terminal
	all, err := helpFor([]string{topicAll})
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(all, "\n") {
		if utf8.RuneCountInString(l) > helpWidth && !strings.HasPrefix(l, "        ") && strings.Contains(strings.TrimSpace(l), " ") {
			t.Errorf("too wide: %q", l)
		}
	}
}

func TestRenderHelpDetails(t *testing.T) {
	long := strings.TrimSpace(strings.Repeat("word ", 20))
	for _, tc := range []struct{ name, md, want string }{
		{"stars in code", "Match `**/x` and `a**`.\n", "    Match **/x and a**.\n"},
		{"an item that starts in bold", "- **One** and **two**\n", "    - One and two\n"},
		{"a table of short rows", "| A | B |\n| --- | --- |\n| c | d |\n| e | f |\n\nAfter.\n",
			"    A  B\n    -  -\n    c  d\n    e  f\n\n    After.\n"},
		{"a table with a long row last", "| A | B |\n| --- | --- |\n| c | " + long + " |\n\nAfter.\n",
			"    A  B\n    -  " + strings.Repeat("-", 71) + "\n    c  " + strings.TrimSpace(strings.Repeat("word ", 14)) +
				"\n       " + strings.TrimSpace(strings.Repeat("word ", 6)) + "\n\n    After.\n"},
	} {
		if got := renderHelp(tc.md); got != tc.want {
			t.Errorf("%s: got\n%s\nwant\n%s", tc.name, got, tc.want)
		}
	}
}

// A comment in a code block is not a heading.
func TestSplitSections(t *testing.T) {
	md := "# Title\n\nNote.\n\n## One\n\n```\n## not a heading\n```\n\n### Two\n\ntext\n"
	want := []helpSection{
		{"One", "## One\n\n```\n## not a heading\n```\n\n"},
		{"Two", "### Two\n\ntext\n"},
	}
	if got := splitSections(md); !slices.Equal(got, want) {
		t.Errorf("got %q\nwant %q", got, want)
	}
}

// anchor is the fragment GitHub gives a heading.
func anchor(heading string) string {
	a := regexp.MustCompile(`[^a-z0-9 _-]`).ReplaceAllString(strings.ToLower(heading), "")
	return strings.ReplaceAll(a, " ", "-")
}

// Every link from one document to another, or within one, leads to a
// document there is, and a heading in it.
func TestDocumentLinks(t *testing.T) {
	anchors := map[string]map[string]bool{}
	docs := map[string]string{}
	for _, name := range []string{"README.md", "GUIDE.md", "REFERENCE.md", "SLURM.md", "FORMAT.md", "CHANGES.md"} {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		docs[name] = string(b)
		anchors[name] = map[string]bool{"": true}
		for _, m := range regexp.MustCompile(`(?m)^#+ (.*)$`).FindAllStringSubmatch(docs[name], -1) {
			anchors[name][anchor(m[1])] = true
		}
	}
	for name, md := range docs {
		for _, m := range regexp.MustCompile(`\]\(([A-Za-z]+\.md)?(?:#([^)]*))?\)`).FindAllStringSubmatch(md, -1) {
			to := m[1]
			if to == "" {
				to = name
			}
			if !anchors[to][m[2]] {
				t.Errorf("%s links to %s#%s, which is not there", name, to, m[2])
			}
		}
	}
}

// Where a document says to run -help with a topic, there is that topic, and
// the section it links to is part of it.  The reference is read a topic at
// a time, so it names no section to look for elsewhere.
func TestHelpReferences(t *testing.T) {
	slurm, err := os.ReadFile("SLURM.md")
	if err != nil {
		t.Fatal(err)
	}
	for name, md := range map[string]string{
		"README.md": readmeText, "GUIDE.md": guideText, "REFERENCE.md": referenceText, "SLURM.md": string(slurm),
	} {
		refs := regexp.MustCompile("-help ([a-z]+)(?:`\\]\\((?:REFERENCE\\.md)?#([^)]*)\\))?").FindAllStringSubmatch(md, -1)
		if len(refs) == 0 {
			t.Errorf("%s names no topic", name)
		}
		for _, m := range refs {
			if m[1] == topicAll || m[1] == topicGuide {
				continue
			}
			i := slices.IndexFunc(helpTopics, func(h helpTopic) bool { return h.name == m[1] })
			if i < 0 {
				t.Errorf("%s: there is no topic %q", name, m[1])
			} else if m[2] != "" && !slices.ContainsFunc(helpTopics[i].headings, func(h string) bool { return anchor(h) == m[2] }) {
				t.Errorf("%s: -help %s links to #%s, which is not in it", name, m[1], m[2])
			}
		}
	}
	for _, s := range splitSections(referenceText) {
		if s.title == strings.ToUpper(s.title) && regexp.MustCompile(`(?i:see|under|in) `+s.title+`\b`).MatchString(referenceText) {
			t.Errorf("REFERENCE.md refers to %s by its title", s.title)
		}
	}
}
