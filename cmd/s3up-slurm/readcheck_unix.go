//go:build unix

package main

import "syscall"

// readable reports whether the caller can open path for reading.  It asks
// the kernel with access(2), which honours ACLs and, on NFS, asks the
// server, so it agrees with what open would decide.  Unlike open it does not
// recall a file an HSM has released to tape, so checking a tree costs one
// metadata call per file and moves no data.
//
// access(2) checks the real uid rather than the effective one.  The two
// differ only under setuid, which s3up-slurm is never run as.
func readable(path string) error {
	const rOK = 4 // R_OK
	return syscall.Access(path, rOK)
}

const readCheckSupported = true
