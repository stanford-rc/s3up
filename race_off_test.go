//go:build !race

package main

// raceEnabled reports whether the race detector is on.  Under -race,
// sync.Pool deliberately drops a random share of the items put into it.
const raceEnabled = false
