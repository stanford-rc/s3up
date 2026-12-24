//go:build !windows

package main

import (
	"os"
	"syscall"
)

// terminate asks a producer to stop, as Slurm asks s3up: with SIGTERM.
func terminate(p *os.Process) error {
	if p == nil {
		return nil
	}
	return p.Signal(syscall.SIGTERM)
}
