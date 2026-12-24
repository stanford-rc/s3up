package nullist

import (
	"bufio"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

func scan(r io.Reader) ([]string, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	sc.Split(Split())
	var out []string
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	return out, sc.Err()
}

func TestSplit(t *testing.T) {
	long := strings.Repeat("a/path\n", 20_000)
	for _, tc := range []struct {
		name, in string
		want     []string
		err      error
	}{
		{"empty", "", nil, nil},
		{"terminated", "a\x00b\x00", []string{"a", "b"}, nil},
		{"last not terminated", "a\x00b", []string{"a", "b"}, nil},
		{"one, not terminated", "a", []string{"a"}, nil},
		{"newlines in names", "a\nb\x00c\n", []string{"a\nb", "c\n"}, nil},
		{"one name with a newline", "a\nb\x00", []string{"a\nb"}, nil},
		{"lines", "a\nb\n", nil, ErrNoNUL},
		{"one line", "a\n", nil, ErrNoNUL},
		{"many lines", long, nil, ErrNoNUL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for how, r := range map[string]io.Reader{
				"whole":        strings.NewReader(tc.in),
				"byte by byte": iotest.OneByteReader(strings.NewReader(tc.in)),
			} {
				got, err := scan(r)
				if !errors.Is(err, tc.err) || !slices.Equal(got, tc.want) {
					t.Errorf("%s: got %.60q, %v", how, got, err)
				}
			}
			if err := Check([]byte(tc.in)); !errors.Is(err, tc.err) {
				t.Errorf("Check: %v", err)
			}
		})
	}
}

// A long list is refused before the end of it arrives, which it might not
// for hours.
func TestSplitRefusesEarly(t *testing.T) {
	r := io.MultiReader(strings.NewReader(strings.Repeat("a/path\n", 20_000)),
		iotest.ErrReader(errors.New("read on")))
	if _, err := scan(r); !errors.Is(err, ErrNoNUL) {
		t.Errorf("err = %v", err)
	}
}
