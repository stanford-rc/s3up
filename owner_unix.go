//go:build !windows

package main

import (
	"io/fs"
	"syscall"
)

// ownerOf returns the owner of the file fi describes.
func ownerOf(fi fs.FileInfo) fileOwner {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fileOwner{}
	}
	uid, gid := int(st.Uid), int(st.Gid)
	return fileOwner{uid: uid, gid: gid, user: userName(uid), group: groupName(gid), known: true}
}
