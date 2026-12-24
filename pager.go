package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"runtime"
	"strings"
)

// showHelp prints text on stdout, through the pager that $PAGER names when
// stdout is a terminal.
func showHelp(text string, stdout, stderr io.Writer) {
	if pager := strings.TrimSpace(os.Getenv("PAGER")); pager != "" && isTerminal(stdout) {
		// Ctrl-C reaches s3up as well as the pager, and s3up's message
		// about it would land in the middle of the page
		log.SetOutput(io.Discard)
		err := page(pager, text, stdout, stderr)
		log.SetOutput(stderr)
		if err == nil {
			return
		}
		log.Printf("could not run PAGER %q: %v", pager, err)
	}
	fmt.Fprint(stdout, text)
}

// page runs pager, a command line, with text as its input, and waits for it.
// It returns an error only if the pager did not run, and so showed nothing.
func page(pager, text string, stdout, stderr io.Writer) error {
	cmd := exec.Command("sh", "-c", pager)
	if runtime.GOOS == "windows" {
		args := strings.Fields(pager)
		cmd = exec.Command(args[0], args[1:]...)
	}
	cmd.Stdin = strings.NewReader(text)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if _, ok := os.LookupEnv("LESS"); !ok {
		// as git does: less exits by itself if the text fits the
		// screen, and leaves the text there when it exits
		cmd.Env = append(os.Environ(), "LESS=FRX")
	}
	err := cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		// 126 and 127 are the shell's, for a command it could not run;
		// any other status is the pager's own, after it ran
		if code := exit.ExitCode(); code != 126 && code != 127 {
			return nil
		}
		return err
	}
	if cmd.ProcessState != nil {
		return nil // it ran; what failed was sending it the text
	}
	return err
}
