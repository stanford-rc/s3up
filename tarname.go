package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"
)

// tarNamePrefix is prepended to every member name, so that extracting a
// volume puts its members under one directory rather than across the
// current one.
const tarNamePrefix = "m/"

// tarNamer assigns safe, unique member names within one tar volume.
//
// A name is "m/" followed by the member's name, its exact bytes, with any
// component that is empty, "." or ".." replaced, so extracting a volume can
// never write outside its target directory.  Within a volume a name must be
// unique, and must not be both a file and a directory, as "a" and "a/b"
// would be: the later member's conflicting component is renamed by
// appending "~s3up<N>".  The member's key is in its S3UP.key PAX record,
// and the manifest records both.
type tarNamer struct {
	files map[string]bool
	dirs  map[string]bool
}

func newTarNamer() *tarNamer {
	return &tarNamer{files: map[string]bool{}, dirs: map[string]bool{}}
}

// maxComponent is the longest path component tar can extract on common
// file systems (NAME_MAX).
const maxComponent = 255

// sanitizeComponent makes one path component safe to extract.
func sanitizeComponent(c string) string {
	switch c {
	case "":
		return "~s3up-empty"
	case ".":
		return "~s3up-dot"
	case "..":
		return "~s3up-dotdot"
	}
	return fitComponent(c, maxComponent)
}

// fitComponent returns c if it is at most max bytes long, and otherwise a
// shortened form: as much of c as fits, cut at a character boundary, then
// "~s3up-" and 16 hex digits of c's SHA-256, so that the same component is
// always shortened the same way and two that share a beginning stay apart.
// An object key, unlike a file name, can have components of any length.
func fitComponent(c string, max int) string {
	if len(c) <= max {
		return c
	}
	sum := sha256.Sum256([]byte(c))
	tail := "~s3up-" + hex.EncodeToString(sum[:8])
	cut := max - len(tail)
	for cut > 0 && !utf8.RuneStart(c[cut]) {
		cut--
	}
	return c[:cut] + tail
}

// Name returns the tar name for a file or link named key, unique within
// this volume and never a prefix of, or prefixed by, another name in the
// volume.
func (n *tarNamer) Name(key string) string { return n.name(key, false) }

// Dir returns the tar name for a directory named key, with a trailing '/'
// as tar writes one.  A directory may share its name with a directory that
// earlier names already imply, but not with a file.
func (n *tarNamer) Dir(key string) string { return n.name(key, true) + "/" }

func (n *tarNamer) name(key string, dir bool) string {
	parts := strings.Split(key, "/")
	for i, c := range parts {
		parts[i] = sanitizeComponent(c)
	}

	for {
		conflict := -1

		// a directory component that is already a file
		for i := 0; i < len(parts)-1; i++ {
			if n.files[tarNamePrefix+strings.Join(parts[:i+1], "/")] {
				conflict = i
				break
			}
		}

		// a file name that is already a directory, or already a file,
		// as two inputs that clean to the same name would be; a
		// directory name that is already a file
		full := tarNamePrefix + strings.Join(parts, "/")
		if conflict < 0 && (n.files[full] || (!dir && n.dirs[full])) {
			conflict = len(parts) - 1
		}

		if conflict < 0 {
			break
		}

		isDir := dir || conflict < len(parts)-1
		parts[conflict] = n.rename(parts[:conflict], parts[conflict], isDir)
	}

	name := tarNamePrefix + strings.Join(parts, "/")
	if dir {
		n.dirs[name] = true
	} else {
		n.files[name] = true
	}
	for i := 1; i < len(parts); i++ {
		n.dirs[tarNamePrefix+strings.Join(parts[:i], "/")] = true
	}
	return name
}

// reserve marks name, a tar name an earlier attempt gave a member of this
// volume, as taken.
func (n *tarNamer) reserve(name string) {
	dir := strings.HasSuffix(name, "/")
	name = strings.TrimSuffix(name, "/")
	if dir {
		n.dirs[name] = true
	} else {
		n.files[name] = true
	}
	parts := strings.Split(strings.TrimPrefix(name, tarNamePrefix), "/")
	for i := 1; i < len(parts); i++ {
		n.dirs[tarNamePrefix+strings.Join(parts[:i], "/")] = true
	}
}

// rename returns the first "<c>~s3up<N>" under parent that is free for use
// as a directory (isDir) or as a file.  A directory may reuse a renamed
// directory, so that later keys under the same conflicting directory are
// grouped together; a file may not reuse anything.
func (n *tarNamer) rename(parent []string, c string, isDir bool) string {
	base := tarNamePrefix + strings.Join(append(parent[:len(parent):len(parent)], ""), "/")
	for i := 1; ; i++ {
		suffix := fmt.Sprintf("~s3up%d", i)
		cand := fitComponent(c, maxComponent-len(suffix)) + suffix
		if n.files[base+cand] {
			continue
		}
		if !isDir && n.dirs[base+cand] {
			continue
		}
		return cand
	}
}
