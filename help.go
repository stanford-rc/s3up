package main

import (
	_ "embed"
	"fmt"
	"slices"
	"strings"
)

// The help is these documents, so that what s3up prints and what the
// repository shows cannot differ.
var (
	//go:embed README.md
	readmeText string

	//go:embed GUIDE.md
	guideText string

	//go:embed REFERENCE.md
	referenceText string
)

// overviewEnd is the README heading at which the overview that -h prints
// ends; what follows is for someone who does not have s3up yet.
const overviewEnd = "Installing"

// helpTopic is a part of REFERENCE.md that -help prints: the sections under
// each of its headings, up to the next heading of any level.
type helpTopic struct {
	name     string
	headings []string
}

// topicGuide is the topic that prints GUIDE.md, and topicAll the one that
// prints all of REFERENCE.md.
const (
	topicGuide = "guide"
	topicAll   = "all"
)

var helpTopics = []helpTopic{
	{"usage", []string{"SYNOPSIS", "DESCRIPTION"}},
	{"options", []string{"OPTIONS", "Required and common", "Information", "Naming and content type",
		"Checksums", "Size and speed", "Temporary space", "Timeouts and retries", "Server compatibility",
		"Pack mode", "Reading from S3", "Extract mode", "Which options go together"}},
	{"naming", []string{"NAMING OBJECTS", "Uploading a command's output"}},
	{"pack", []string{"PACK MODE", "Listing the files", "Names in a run", "Skipped files",
		"When a run fails", "Recording deletions by hand"}},
	{"source", []string{"READING FROM S3", "Copying objects", "Packing objects", "Choosing objects", "Checks on the source"}},
	{"since", []string{"Packing what changed", "Packing what changed in S3"}},
	{"resume", []string{"Resuming a run"}},
	{"patch", []string{"Patch runs"}},
	{"extract", []string{"EXTRACT MODE"}},
	{"restore", []string{"Restoring many files", "Restoring from a -since run"}},
	{"verify", []string{"VERIFICATION", "Checking a whole run"}},
	{"manifests", []string{"MANIFESTS"}},
	{"limits", []string{"BUFFER SPACE", "CONCURRENCY LIMITS"}},
	{"config", []string{"ENVIRONMENT", "FILES"}},
	{"status", []string{"EXIT STATUS", "SIGNALS"}},
	{"trouble", []string{"TROUBLESHOOTING"}},
	{"terms", []string{"TERMS"}},
}

// helpFor returns the help on each of the topics, or the overview if there
// are none.
func helpFor(topics []string) (string, error) {
	if len(topics) == 0 {
		text, _, _ := strings.Cut(readmeText, "\n## "+overviewEnd+"\n")
		return renderHelp(text), nil
	}
	sections := splitSections(referenceText)
	var b strings.Builder
	for i, name := range topics {
		if i > 0 {
			b.WriteString("\n")
		}
		switch name {
		case topicGuide:
			b.WriteString(renderHelp(guideText))
			continue
		case topicAll:
			b.WriteString(renderHelp(joinSections(sections)))
			continue
		}
		k := slices.IndexFunc(helpTopics, func(t helpTopic) bool { return t.name == name })
		if k < 0 {
			names := []string{topicGuide}
			for _, t := range helpTopics {
				names = append(names, t.name)
			}
			return "", fmt.Errorf("-help: there is no topic %q; the topics are %s and %s",
				name, strings.Join(names, ", "), topicAll)
		}
		var found []helpSection
		for _, s := range sections {
			if slices.Contains(helpTopics[k].headings, s.title) {
				found = append(found, s)
			}
		}
		b.WriteString(renderHelp(joinSections(found)))
	}
	return b.String(), nil
}

// helpSection is a heading of REFERENCE.md and the text under it.
type helpSection struct {
	title string
	text  string // the heading line included
}

// splitSections splits a document at its "##" and "###" headings.  What
// comes before the first, the title and a note on the file, is left out.
func splitSections(md string) []helpSection {
	var out []helpSection
	fenced := false
	for _, line := range strings.SplitAfter(md, "\n") {
		if strings.HasPrefix(line, "```") {
			fenced = !fenced
		}
		if !fenced && (strings.HasPrefix(line, "## ") || strings.HasPrefix(line, "### ")) {
			out = append(out, helpSection{title: strings.TrimSpace(strings.TrimLeft(line, "#"))})
		}
		if len(out) > 0 {
			out[len(out)-1].text += line
		}
	}
	return out
}

func joinSections(sections []helpSection) string {
	var b strings.Builder
	for _, s := range sections {
		b.WriteString(s.text)
	}
	return b.String()
}
