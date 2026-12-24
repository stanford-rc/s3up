package main

import (
	"io/fs"
	"os"
	"strconv"
	"time"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

// restoreOwnerMode applies what Windows can of the member's mode: whether
// the owner may write it.  Windows files have no owner by number.
func restoreOwnerMode(path string, m *packmanifest.MemberRecord) {
	if m.Kind == packmanifest.KindSymlink {
		return
	}
	if mode, err := strconv.ParseUint(m.Mode, 8, 32); err == nil {
		os.Chmod(path, fs.FileMode(mode&0o777))
	}
}

// restoreLinkTime does nothing: Windows offers no way here to set a
// symbolic link's own time.
func restoreLinkTime(path string, mtime time.Time) error { return nil }
