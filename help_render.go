package main

// Printing the help documents on a terminal.
//
// The documents use a small part of Markdown, and this renders that part as
// plain text: "#" to "###" headings, paragraphs on one line each, "- "
// lists, fenced code, pipe tables, and in running text `code`, **bold** and
// [links](target).  An item in bold alone, "- **`-key string`**", with
// indented paragraphs below it, is a term and its definition.
// TestHelpMarkdown refuses anything else.

import (
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	helpWidth  = 78
	helpIndent = 4
)

// renderHelp renders md as plain text, ending in a newline.
func renderHelp(md string) string {
	r := &helpRenderer{}
	r.blocks(strings.Split(md, "\n"), 0)
	return strings.TrimRight(r.b.String(), "\n") + "\n"
}

type helpRenderer struct{ b strings.Builder }

// line writes one line at an indentation, or a blank one.
func (r *helpRenderer) line(indent int, s string) {
	if s != "" {
		r.b.WriteString(strings.Repeat(" ", indent) + s)
	}
	r.b.WriteString("\n")
}

// wrap writes s in lines of at most helpWidth, the first after lead and the
// rest aligned with it.
func (r *helpRenderer) wrap(indent int, lead, s string) {
	hang := strings.Repeat(" ", len(lead))
	for i, l := range wrapWords(s, helpWidth-indent-len(lead)) {
		if i == 0 {
			r.line(indent, lead+l)
		} else {
			r.line(indent, hang+l)
		}
	}
}

// blocks renders the blocks in lines.  Text under a heading is indented,
// so indent is where the headings go at the top level, and the text itself
// within a list item.
func (r *helpRenderer) blocks(lines []string, indent int) {
	for i := 0; i < len(lines); {
		line := lines[i]
		switch {
		case line == "":
			i++

		case strings.HasPrefix(line, "# "):
			r.line(indent, plainText(line[2:]))
			r.line(0, "")
			i++

		case strings.HasPrefix(line, "## "):
			r.line(indent, strings.ToUpper(plainText(line[3:])))
			r.line(0, "")
			i++

		case strings.HasPrefix(line, "### "):
			title := plainText(line[4:])
			r.line(indent+helpIndent, title)
			r.line(indent+helpIndent, strings.Repeat("-", utf8.RuneCountInString(title)))
			r.line(0, "")
			i++

		case strings.HasPrefix(line, "```"):
			for i++; i < len(lines) && !strings.HasPrefix(lines[i], "```"); i++ {
				r.line(indent+2*helpIndent, lines[i])
			}
			i++
			r.line(0, "")

		case strings.HasPrefix(line, "- "):
			i = r.item(lines, i, indent+helpIndent)

		case strings.HasPrefix(line, "|"):
			var rows [][]string
			for ; i < len(lines) && strings.HasPrefix(lines[i], "|"); i++ {
				rows = append(rows, tableCells(lines[i]))
			}
			r.table(rows, indent+helpIndent)
			r.line(0, "")

		default:
			r.wrap(indent+helpIndent, "", plainText(line))
			r.line(0, "")
			i++
		}
	}
}

// item renders the list item at lines[i], whose text is at indent, and
// returns the index of the line after it.
func (r *helpRenderer) item(lines []string, i, indent int) int {
	text := lines[i][2:]
	i++
	var body []string
	for i < len(lines) && (lines[i] == "" || strings.HasPrefix(lines[i], "  ")) {
		body = append(body, strings.TrimPrefix(lines[i], "  "))
		i++
	}
	if strings.HasPrefix(text, "**") && strings.Index(text[2:], "**") == len(text)-4 {
		r.line(indent, plainText(text))
		r.line(0, "")
		r.blocks(body, indent)
		return i
	}
	r.wrap(indent, "- ", plainText(text))
	if len(body) > 0 {
		r.line(0, "")
		r.blocks(body, indent+2-helpIndent)
	}
	return i
}

// table renders rows, of which the first is the heading and the second
// Markdown's rule.  Every column but the last is as wide as it needs to be,
// up to a limit, and the last takes what is left.
func (r *helpRenderer) table(rows [][]string, indent int) {
	const gap, most = 2, 32
	rows = slices.Delete(rows, 1, 2)
	n := len(rows[0])
	width := make([]int, n)
	left := helpWidth - indent
	for c := range n {
		for _, row := range rows {
			width[c] = max(width[c], utf8.RuneCountInString(row[c]))
		}
		if c < n-1 {
			width[c] = min(width[c], most)
			left -= width[c] + gap
		}
	}
	width[n-1] = min(width[n-1], left)

	// rows of more than one line need space between them
	cells := make([][][]string, len(rows))
	tall := false
	for i, row := range rows {
		for c, s := range row {
			ls := wrapWords(s, width[c])
			tall = tall || len(ls) > 1
			cells[i] = append(cells[i], ls)
		}
	}
	for i, row := range cells {
		height := 0
		for _, ls := range row {
			height = max(height, len(ls))
		}
		for k := range height {
			var b strings.Builder
			for c, ls := range row {
				s := ""
				if k < len(ls) {
					s = ls[k]
				}
				b.WriteString(s + strings.Repeat(" ", max(0, width[c]-utf8.RuneCountInString(s))+gap))
			}
			r.line(indent, strings.TrimRight(b.String(), " "))
		}
		if i == 0 {
			var rule []string
			for _, w := range width {
				rule = append(rule, strings.Repeat("-", w))
			}
			r.line(indent, strings.Join(rule, strings.Repeat(" ", gap)))
		} else if tall && i < len(cells)-1 {
			r.line(0, "")
		}
	}
}

// tableCells splits a table row into its cells, as plain text.
func tableCells(row string) []string {
	const pipe = "\x00"
	row = strings.ReplaceAll(strings.TrimSpace(row), `\|`, pipe)
	var out []string
	for _, c := range strings.Split(strings.Trim(row, "|"), "|") {
		out = append(out, plainText(strings.ReplaceAll(strings.TrimSpace(c), pipe, "|")))
	}
	return out
}

var linkRe = regexp.MustCompile(`\[([^\]]+)\]\([^)]+\)`)

// plainText takes the marks for code, bold and links out of s.  What is
// inside `code` is kept as it is.
func plainText(s string) string {
	parts := strings.Split(linkRe.ReplaceAllString(s, "$1"), "`")
	for i := 0; i < len(parts); i += 2 {
		parts[i] = strings.ReplaceAll(parts[i], "**", "")
	}
	return strings.Join(parts, "")
}

// wrapWords breaks s between words into lines of at most width, or longer
// where a single word is.
func wrapWords(s string, width int) []string {
	var out []string
	cur := ""
	for _, w := range strings.Fields(s) {
		switch {
		case cur == "":
			cur = w
		case utf8.RuneCountInString(cur)+1+utf8.RuneCountInString(w) <= width:
			cur += " " + w
		default:
			out = append(out, cur)
			cur = w
		}
	}
	return append(out, cur)
}
