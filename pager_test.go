//go:build !windows

package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestPage(t *testing.T) {
	text := strings.Repeat("a line of help\n", 20_000) // more than a pipe holds
	for _, tc := range []struct {
		name, pager, want string
		fails             bool
	}{
		{"shows the text", "cat", text, false},
		{"takes arguments, and a shell's quoting", `sed -n '1s/a line/the first line/p'`, "the first line of help\n", false},
		{"quits early", "head -n 1", "a line of help\n", false},
		{"exits with a status of its own", "head -n 1; exit 3", "a line of help\n", false},
		{"does not exist", "/nonexistent/pager", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := page(tc.pager, text, &stdout, &stderr)
			if (err != nil) != tc.fails {
				t.Errorf("err = %v", err)
			}
			if stdout.String() != tc.want {
				t.Errorf("%d bytes, starting %.60q", stdout.Len(), stdout.String())
			}
		})
	}
}

func TestPageLessOptions(t *testing.T) {
	for _, tc := range []struct{ less, want string }{{"-i", "-i"}, {"", ""}} {
		t.Setenv("LESS", tc.less)
		var stdout bytes.Buffer
		if err := page(`echo "$LESS"`, "", &stdout, &stdout); err != nil || stdout.String() != tc.want+"\n" {
			t.Errorf("LESS=%q: the pager has %q, %v", tc.less, stdout.String(), err)
		}
	}
}

// Output that is not a terminal never goes through the pager.
func TestHelpNotPaged(t *testing.T) {
	t.Setenv("PAGER", "echo paged")
	r := runCLI(t, nil, nil, "-h")
	if r.Code != exitOK || strings.Contains(r.Stdout, "paged") || !strings.Contains(r.Stdout, "COMMON COMMANDS") {
		t.Errorf("exit %d\n%.200s", r.Code, r.Stdout)
	}
}
