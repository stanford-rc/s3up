package s3src

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Filter decides which source objects a run takes.  The zero value takes
// everything.
//
// Patterns follow rclone's filtering rules.  They are tried in the order
// they were added and the first one that matches decides; if any include
// pattern was added, an object that matches none of them is left out.  A
// pattern is matched against the key relative to the source prefix:
//
//   - any run of characters other than "/"
//     **     any run of characters, "/" included
//     ?      any one character other than "/"
//     [...]  a character class, as [a-z] or [!a-z]
//     {a,b}  either alternative
//     \c     the character c itself
//
// A pattern that starts with "/" is anchored at the start of the relative
// key; any other pattern matches a whole number of trailing path elements,
// so "*.jpg" matches "a.jpg" and "x/y/a.jpg", and "b/c" matches "a/b/c" but
// not "ab/c".
//
// Sizes and times are checked against what the listing reports, after the
// patterns: an object must be at least MinSize bytes, at most MaxSize
// bytes, modified at or after Newer, and modified before Older, so that two
// runs split at one instant neither overlap nor leave a gap.
type Filter struct {
	MinSize int64
	MaxSize *int64
	Newer   time.Time
	Older   time.Time

	rules    []rule
	includes []string // the include patterns, as given
}

type rule struct {
	include bool
	pattern string
	re      *regexp.Regexp
}

// Include adds an include pattern.
func (f *Filter) Include(pattern string) error { return f.add(true, pattern) }

// Exclude adds an exclude pattern.
func (f *Filter) Exclude(pattern string) error { return f.add(false, pattern) }

func (f *Filter) add(include bool, pattern string) error {
	re, err := globRegexp(pattern)
	if err != nil {
		return err
	}
	f.rules = append(f.rules, rule{include: include, pattern: pattern, re: re})
	if include {
		f.includes = append(f.includes, pattern)
	}
	return nil
}

// HasPatterns reports whether any include or exclude pattern was added.
func (f *Filter) HasPatterns() bool { return len(f.rules) > 0 }

// HasIncludes reports whether any include pattern was added.
func (f *Filter) HasIncludes() bool { return len(f.includes) > 0 }

// MatchKey reports whether the patterns take a key, given relative to the
// source prefix.
func (f *Filter) MatchKey(rel string) bool {
	for _, r := range f.rules {
		if r.re.MatchString(rel) {
			return r.include
		}
	}
	return len(f.includes) == 0
}

// MatchAttrs reports whether the size and time limits take an object of
// this size, last modified at mtime.
func (f *Filter) MatchAttrs(size int64, mtime time.Time) bool {
	if size < f.MinSize {
		return false
	}
	if f.MaxSize != nil && size > *f.MaxSize {
		return false
	}
	if !f.Newer.IsZero() && mtime.Before(f.Newer) {
		return false
	}
	if !f.Older.IsZero() && !mtime.Before(f.Older) {
		return false
	}
	return true
}

// Match reports whether the filter takes an object.
func (f *Filter) Match(rel string, size int64, mtime time.Time) bool {
	return f.MatchKey(rel) && f.MatchAttrs(size, mtime)
}

// Prefix returns a prefix of the relative key that every object the
// patterns can take starts with, so that a listing need not ask for the
// rest.  It is the longest literal prefix the include patterns share, and
// "" when there are none or any of them is not anchored.
func (f *Filter) Prefix() string {
	if len(f.includes) == 0 {
		return ""
	}
	var common string
	for i, p := range f.includes {
		lit, ok := literalPrefix(p)
		if !ok {
			return ""
		}
		if i == 0 {
			common = lit
			continue
		}
		n := 0
		for n < len(common) && n < len(lit) && common[n] == lit[n] {
			n++
		}
		common = common[:n]
	}
	return common
}

// literalPrefix returns the text of an anchored pattern before its first
// special character.  ok is false for a pattern that is not anchored.
func literalPrefix(pattern string) (string, bool) {
	p, ok := strings.CutPrefix(pattern, "/")
	if !ok {
		return "", false
	}
	if i := strings.IndexAny(p, `*?[{\`); i >= 0 {
		p = p[:i]
	}
	return p, true
}

// globRegexp turns a pattern into the regular expression it stands for.
func globRegexp(pattern string) (*regexp.Regexp, error) {
	bad := func(why string) error {
		return fmt.Errorf("pattern %q: %s", pattern, why)
	}
	if pattern == "" || pattern == "/" {
		return nil, bad("it is empty")
	}
	if strings.HasSuffix(pattern, "/") {
		return nil, bad(`it ends in "/", which matches no object; to take everything under a directory, end it in "/**"`)
	}

	var re strings.Builder
	p := pattern
	if rest, ok := strings.CutPrefix(p, "/"); ok {
		re.WriteString("^")
		p = rest
	} else {
		re.WriteString("(?:^|/)")
	}

	inBraces := false
	for i := 0; i < len(p); i++ {
		c := p[i]
		switch c {
		case '\\':
			if i+1 == len(p) {
				return nil, bad(`it ends in an unfinished "\"`)
			}
			i++
			re.WriteString(regexp.QuoteMeta(p[i : i+1]))
		case '*':
			if i+1 < len(p) && p[i+1] == '*' {
				re.WriteString(".*")
				i++
			} else {
				re.WriteString("[^/]*")
			}
		case '?':
			re.WriteString("[^/]")
		case '[':
			end := strings.IndexByte(p[i+1:], ']')
			if end < 0 {
				return nil, bad(`it has a "[" with no "]"`)
			}
			class := p[i+1 : i+1+end]
			if class == "" {
				return nil, bad(`it has an empty "[]"`)
			}
			if class[0] == '!' {
				class = "^" + class[1:]
			}
			re.WriteString("[" + strings.ReplaceAll(class, `\`, `\\`) + "]")
			i += end + 1
		case '{':
			if inBraces {
				return nil, bad(`it nests "{"`)
			}
			inBraces = true
			re.WriteString("(?:")
		case '}':
			if !inBraces {
				return nil, bad(`it has a "}" with no "{"`)
			}
			inBraces = false
			re.WriteString(")")
		case ',':
			if inBraces {
				re.WriteString("|")
			} else {
				re.WriteString(",")
			}
		default:
			re.WriteString(regexp.QuoteMeta(p[i : i+1]))
		}
	}
	if inBraces {
		return nil, bad(`it has a "{" with no "}"`)
	}
	re.WriteString("$")

	// (?s) so that "." in ** matches a newline in a key as well
	compiled, err := regexp.Compile("(?s)" + re.String())
	if err != nil {
		return nil, bad(err.Error())
	}
	return compiled, nil
}
