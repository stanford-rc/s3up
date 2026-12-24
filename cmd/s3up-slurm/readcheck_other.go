//go:build !unix

package main

// readable has no access(2) to ask off Unix.  The read check is reported as
// not done rather than claimed to have passed.
func readable(string) error { return nil }

const readCheckSupported = false
