package main

import (
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
)

// newFlagSet returns a flag set that prints usage to stderr and never calls
// os.Exit, so that run() decides the exit status in one place.
func newFlagSet(name string, stderr io.Writer, usage string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, usage)
		var opts strings.Builder
		fs.SetOutput(&opts)
		fs.PrintDefaults()
		fs.SetOutput(stderr)
		fmt.Fprint(stderr, wrapOptions(opts.String()))
	}
	return fs
}

// helpWidth is the widest line of help, for an 80-column terminal.
const helpWidth = 78

// wrapOptions wraps the descriptions in what flag's PrintDefaults wrote,
// which puts each on one line however long, after an indent ending in a tab.
func wrapOptions(text string) string {
	const indent = "        "
	var b strings.Builder
	for _, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		head, desc, found := strings.Cut(line, "\t")
		if !found {
			b.WriteString(line + "\n")
			continue
		}
		// A one-letter option has its description on its own line.
		out := fmt.Sprintf("%-*s", len(indent), head)
		empty := true
		for _, word := range strings.Fields(desc) {
			if !empty && len(out)+1+len(word) > helpWidth {
				b.WriteString(out + "\n")
				out, empty = indent, true
			}
			if !empty {
				out += " "
			}
			out, empty = out+word, false
		}
		b.WriteString(out + "\n")
	}
	return b.String()
}

// parseArgs parses flags wherever they appear among the arguments, so
// "clean L -force" works as well as "clean -force L"; the flag package on
// its own stops at the first argument that is not a flag.  Everything
// after a "--" is returned untouched as tail, for sbatch.
func parseArgs(fs *flag.FlagSet, args []string) (pos, tail []string, err error) {
	head := args
	if i := slices.Index(args, "--"); i >= 0 {
		head, tail = args[:i], args[i+1:]
	}
	for {
		if err := fs.Parse(head); err != nil {
			return nil, nil, err
		}
		head = fs.Args()
		if len(head) == 0 {
			return pos, tail, nil
		}
		pos, head = append(pos, head[0]), head[1:]
	}
}
