package main

import "io/fs"

// ownerOf returns nothing on Windows, whose files have no owner by number.
func ownerOf(fs.FileInfo) fileOwner { return fileOwner{} }
