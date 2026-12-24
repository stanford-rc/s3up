package main

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"

	"github.com/stanford-rc/s3up/internal/nullist"
)

// A ListResult is what reading a file list found, beyond what a walk
// finds.
type ListResult struct {
	WalkResult

	// Missing and NotRegular count listed paths that do not exist, or are
	// devices, sockets or FIFOs.  They stay in Entries, with size 0, so that pack
	// records each as skipped in its shard's manifest: the list named
	// them, and a run that left them out without a trace would archive
	// less than the list says.
	Missing    int
	NotRegular int

	// Duplicates counts listed paths dropped because the list already
	// named them.
	Duplicates int
}

// ReadList reads a NUL-separated list of paths, as find -print0 writes,
// and returns them as entries in path order.  A relative path is made
// absolute against the current directory, because the jobs run elsewhere,
// but links are not resolved: each file is packed under the path the list
// gives.  A directory or link is kept as itself, as a walk keeps one, and
// what a directory holds is not added.  With readCheck, each regular file
// is checked as Walk checks it.
func ReadList(r io.Reader, readCheck bool, warn func(string)) (ListResult, error) {
	var res ListResult
	b, err := io.ReadAll(r)
	if err != nil {
		return res, err
	}
	if err := nullist.Check(b); err != nil {
		return res, fmt.Errorf("%w: %s", err, nullist.PathHint)
	}

	seen := map[string]bool{}
	for _, rec := range bytes.Split(b, []byte{0}) {
		if len(rec) == 0 {
			continue
		}
		path, err := filepath.Abs(string(rec))
		if err != nil {
			return res, err
		}
		if seen[path] {
			res.Duplicates++
			continue
		}
		seen[path] = true

		var size int64
		fi, err := os.Lstat(path)
		switch {
		case err != nil:
			res.Missing++
			warn(fmt.Sprintf("%s: %s", path, err))
		case fi.IsDir():
			res.Dirs++
		case fi.Mode()&fs.ModeSymlink != 0:
			res.Symlinks++
		case !fi.Mode().IsRegular():
			res.NotRegular++
			warn(fmt.Sprintf("%s: not a regular file, directory or symbolic link", path))
		default:
			size = fi.Size()
			if readCheck {
				if err := readable(path); err != nil {
					res.Unreadable = append(res.Unreadable, path)
					warn(fmt.Sprintf("%s: cannot be read: %s", path, err))
				}
			}
		}
		if needsEncoding(path) {
			res.Encoded++
		}
		res.Entries = append(res.Entries, Entry{Size: size, Path: path})
	}

	sort.Slice(res.Entries, func(i, j int) bool {
		return res.Entries[i].Path < res.Entries[j].Path
	})
	sort.Strings(res.Unreadable)
	return res, nil
}
