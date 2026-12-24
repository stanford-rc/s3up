package main

import (
	"bufio"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// An Entry is one regular file, directory or symbolic link found by the
// walk.  A directory or link has size 0: pack writes it as a header alone.
type Entry struct {
	Size int64
	Path string
}

// A WalkResult is what the walk found.
type WalkResult struct {
	// Entries are the regular files, directories and symbolic links, in
	// path order.  Dirs and Symlinks count the last two.
	Entries  []Entry
	Dirs     int
	Symlinks int

	// Unlisted counts the directories and files the walk could not list
	// or stat.  Nothing under them is in Entries.
	Unlisted int

	// Unreadable are files in Entries that failed the read check, in path
	// order.  They stay in the plan, so that pack records each as an
	// "error" skip in its shard's manifest, where a later patch can find
	// it; leaving them out would leave no trace of them in S3.
	Unreadable []string

	// Excluded are the devices, sockets and FIFOs the walk left out, in
	// path order.
	Excluded []string

	// Encoded counts the files in Entries whose names are not valid S3
	// keys, being invalid UTF-8 or holding control characters.  Pack
	// keeps their exact bytes, and looks them up by a percent-encoding.
	Encoded int
}

// needsEncoding reports whether a name is not a valid S3 key.
func needsEncoding(name string) bool {
	return !utf8.ValidString(name) || strings.ContainsFunc(name, unicode.IsControl)
}

// Walk returns every regular file under root, with its size, and every
// directory, root included, and symbolic link, which pack keeps as headers
// recording their mode, owner and mtime, and a link's target.  Links are
// not followed.  Devices, sockets and FIFOs are left out, as s3up would
// skip them, and returned in Excluded, so that the user is told what the
// archive will not hold.
//
// Unlistable directories are reported to warn and the walk continues, so
// one bad permission does not cost the whole plan.  So are files that fail
// the read check when readCheck is set.  Both are counted, because a plan
// built over a partly unreadable tree is a plan that will archive less than
// the user thinks.
func Walk(root string, readCheck bool, warn func(string)) (WalkResult, error) {
	var r WalkResult
	root, err := filepath.Abs(root)
	if err != nil {
		return r, err
	}

	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			r.Unlisted++
			warn(fmt.Sprintf("%s: %s", path, err))
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		switch {
		case d.IsDir():
			r.Dirs++
			r.add(path, 0)
			return nil
		case d.Type()&fs.ModeSymlink != 0:
			r.Symlinks++
			r.add(path, 0)
			return nil
		case !d.Type().IsRegular():
			r.Excluded = append(r.Excluded, path)
			return nil
		}
		info, err := d.Info()
		if err != nil {
			r.Unlisted++
			warn(fmt.Sprintf("%s: %s", path, err))
			return nil
		}
		if readCheck {
			if err := readable(path); err != nil {
				r.Unreadable = append(r.Unreadable, path)
				warn(fmt.Sprintf("%s: cannot be read: %s", path, err))
			}
		}
		r.add(path, info.Size())
		return nil
	})
	if err != nil {
		return WalkResult{Unlisted: r.Unlisted}, err
	}

	// Path order, so that a shard holds files that sit near each other
	// in the tree and a re-walk of an unchanged tree shards identically.
	sort.Slice(r.Entries, func(i, j int) bool {
		return r.Entries[i].Path < r.Entries[j].Path
	})
	sort.Strings(r.Unreadable)
	sort.Strings(r.Excluded)

	return r, nil
}

// add appends an entry, counting a name that needs encoding.
func (r *WalkResult) add(path string, size int64) {
	if needsEncoding(path) {
		r.Encoded++
	}
	r.Entries = append(r.Entries, Entry{Size: size, Path: path})
}

// unreadableList is the session file naming the files that failed the read
// check, NUL-terminated like the shard lists.
const unreadableList = "unreadable.nul"

// excludedList is the session file naming the devices, sockets and FIFOs
// the walk left out, NUL-terminated like the shard lists.
const excludedList = "excluded.nul"

// WritePaths writes a NUL-terminated list of paths, such as those that
// failed the read check.
func WritePaths(path string, paths []string) error {
	entries := make([]Entry, len(paths))
	for i, p := range paths {
		entries[i].Path = p
	}
	return WritePathList(path, entries)
}

// Shards splits entries into contiguous groups of at most target bytes and,
// unless maxFiles is 0, at most maxFiles entries, preserving order.
//
// A file larger than target gets a shard to itself rather than being
// refused: s3up gives such a member its own volume, so the shard is honest
// about being big instead of pretending to be balanced.
//
// This does not take a shard count.  A count cannot be honoured in general
// -- a dataset of twenty 51 GiB files cannot be split into forty balanced
// shards -- and an implementation that tries will quietly return fewer than
// asked, which is how an array range and a shard count come to disagree.
func Shards(entries []Entry, target int64, maxFiles int) [][]Entry {
	if target < 1 {
		target = 1
	}

	var out [][]Entry
	var cur []Entry
	var curBytes int64

	for _, e := range entries {
		if len(cur) > 0 && (curBytes+e.Size > target || (maxFiles > 0 && len(cur) >= maxFiles)) {
			out = append(out, cur)
			cur, curBytes = nil, 0
		}
		cur = append(cur, e)
		curBytes += e.Size
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}

	return out
}

// WritePathList writes the NUL-terminated path list s3up's -input-format nul
// reads.  NUL is the only byte a path cannot contain, so this is the only
// encoding that survives names holding newlines, tabs or quotes -- which the
// December 2026 pilot proved a real dataset does hold.
func WritePathList(path string, entries []Entry) error {
	fh, err := os.Create(path)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(fh, 1<<20)
	for _, e := range entries {
		if _, err := io.WriteString(bw, e.Path); err != nil {
			fh.Close()
			return err
		}
		if err := bw.WriteByte(0); err != nil {
			fh.Close()
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		fh.Close()
		return err
	}
	return fh.Close()
}

// WriteSizeList writes "<size>\t<path>\0" records, the walk's own output.
// It is not consumed by the jobs; it is kept so that a later run can be
// re-sharded, or the walk audited, without walking the tree again.
func WriteSizeList(path string, entries []Entry) error {
	fh, err := os.Create(path)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(fh, 1<<20)
	for _, e := range entries {
		if _, err := fmt.Fprintf(bw, "%d\t%s\x00", e.Size, e.Path); err != nil {
			fh.Close()
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		fh.Close()
		return err
	}
	return fh.Close()
}

// ReadSizeList parses the records WriteSizeList produced.
func ReadSizeList(path string) ([]Entry, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []Entry
	for i, rec := range strings.Split(string(b), "\x00") {
		if rec == "" {
			continue
		}
		tab := strings.IndexByte(rec, '\t')
		if tab < 0 {
			return nil, fmt.Errorf("%s: record %d has no tab", path, i+1)
		}
		var size int64
		if _, err := fmt.Sscanf(rec[:tab], "%d", &size); err != nil {
			return nil, fmt.Errorf("%s: record %d: %w", path, i+1, err)
		}
		out = append(out, Entry{Size: size, Path: rec[tab+1:]})
	}
	return out, nil
}

// ReadPathList returns the paths in a NUL-terminated path list.
func ReadPathList(path string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, rec := range strings.Split(string(b), "\x00") {
		if rec != "" {
			out = append(out, rec)
		}
	}
	return out, nil
}

// CountPathList returns the number of NUL-terminated records in a path list,
// which is what a generated job's guard checks against.
func CountPathList(path string) (int, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, c := range b {
		if c == 0 {
			n++
		}
	}
	return n, nil
}
