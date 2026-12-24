//go:build !windows

package main

import (
	"log"
	"os"
	"os/user"
	"strconv"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/stanford-rc/s3up/internal/packmanifest"
)

// restoreOwnerMode gives a restored file the member's owner and mode, as
// tar does.  Run as root, it restores the owner and group, by name where
// the name is known here and by number otherwise, and the mode exactly.
// Run as anyone else, the file stays the restorer's, and the mode loses
// the setuid, setgid and sticky bits and is filtered through the umask.
// A symbolic link gets its owner, as root, but never a mode: a link's own
// mode is not used, and chmod would change its target instead.  A member
// whose manifest records no mode keeps the mode it was created with.
// Failures are logged, not returned: the contents have been checked, and
// are what matters.
func restoreOwnerMode(path string, m *packmanifest.MemberRecord) {
	if m.Mode == "" {
		return
	}
	mode, err := strconv.ParseUint(m.Mode, 8, 32)
	if err != nil {
		log.Printf("%s: manifest mode %q is not octal; leaving the mode as it is", path, m.Mode)
		return
	}

	if os.Geteuid() == 0 {
		// chown first: it clears setuid and setgid
		if m.UID != nil && m.GID != nil {
			uid, gid := *m.UID, *m.GID
			if m.User != "" {
				if n, ok := lookupID(&uidByName, m.User, func(name string) (string, error) {
					u, err := user.Lookup(name)
					if err != nil {
						return "", err
					}
					return u.Uid, nil
				}); ok {
					uid = n
				}
			}
			if m.Group != "" {
				if n, ok := lookupID(&gidByName, m.Group, func(name string) (string, error) {
					g, err := user.LookupGroup(name)
					if err != nil {
						return "", err
					}
					return g.Gid, nil
				}); ok {
					gid = n
				}
			}
			if err := os.Lchown(path, uid, gid); err != nil {
				log.Printf("%s: cannot restore the owner: %s", path, err)
			}
		}
	} else {
		mode &= 0o777 &^ uint64(currentUmask())
	}
	if m.Kind == packmanifest.KindSymlink {
		return
	}
	if err := syscall.Chmod(path, uint32(mode)); err != nil {
		log.Printf("%s: cannot restore the mode: %s", path, err)
	}
}

var umaskMu sync.Mutex

// currentUmask returns the process's umask.  The only way to read it is to
// set it, so two readers at once could leave it changed.
func currentUmask() int {
	umaskMu.Lock()
	defer umaskMu.Unlock()
	umask := syscall.Umask(0)
	syscall.Umask(umask)
	return umask
}

// uidByName and gidByName remember lookups, a nil for a name that is not
// known here: a restore of many files asks for the same few names.
var uidByName, gidByName sync.Map

func lookupID(cache *sync.Map, name string, lookup func(string) (string, error)) (int, bool) {
	if v, ok := cache.Load(name); ok {
		n, known := v.(int)
		return n, known
	}
	if id, err := lookup(name); err == nil {
		if n, err := strconv.Atoi(id); err == nil {
			cache.Store(name, n)
			return n, true
		}
	}
	cache.Store(name, nil)
	return 0, false
}

// restoreLinkTime gives a restored symbolic link its own mtime, which
// os.Chtimes cannot, since it follows the link.
func restoreLinkTime(path string, mtime time.Time) error {
	ts := unix.NsecToTimespec(mtime.UnixNano())
	return unix.UtimesNanoAt(unix.AT_FDCWD, path, []unix.Timespec{ts, ts}, unix.AT_SYMLINK_NOFOLLOW)
}
