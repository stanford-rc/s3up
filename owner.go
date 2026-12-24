package main

import (
	"os/user"
	"strconv"
	"sync"
)

// fileOwner is a file's owner and group, by number and, where they could be
// looked up, by name.  known is false where the platform does not say, as
// on Windows.
type fileOwner struct {
	uid, gid    int
	user, group string
	known       bool
}

// ownerNames caches name lookups, which on a cluster may each be a call to
// a directory service.  A number with no name is cached as "".
var ownerNames = struct {
	sync.Mutex
	users, groups map[int]string
}{users: map[int]string{}, groups: map[int]string{}}

func userName(uid int) string {
	ownerNames.Lock()
	defer ownerNames.Unlock()
	if name, ok := ownerNames.users[uid]; ok {
		return name
	}
	var name string
	if u, err := user.LookupId(strconv.Itoa(uid)); err == nil {
		name = u.Username
	}
	ownerNames.users[uid] = name
	return name
}

func groupName(gid int) string {
	ownerNames.Lock()
	defer ownerNames.Unlock()
	if name, ok := ownerNames.groups[gid]; ok {
		return name
	}
	var name string
	if g, err := user.LookupGroupId(strconv.Itoa(gid)); err == nil {
		name = g.Name
	}
	ownerNames.groups[gid] = name
	return name
}
