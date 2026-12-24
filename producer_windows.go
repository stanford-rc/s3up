package main

import "os"

// terminate stops a producer.  Windows has no SIGTERM, so it is killed.
func terminate(p *os.Process) error {
	if p == nil {
		return nil
	}
	return p.Kill()
}
