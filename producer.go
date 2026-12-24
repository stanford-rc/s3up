package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

// producerWaitDelay bounds how long s3up waits, once the producer has been
// told to stop or has exited, for its output to close: a process it started
// in the background may hold the pipe open after the producer itself has
// gone.
var producerWaitDelay = 30 * time.Second

// producer is a command given after "--" whose standard output is uploaded
// as the object.  The object is made visible only if the command exits 0,
// so a producer that fails partway leaves no object, where a pipeline into
// s3up's standard input would leave a complete-looking one.
type producer struct {
	name string
	cmd  *exec.Cmd
	out  io.ReadCloser

	once sync.Once
	err  error
	done chan struct{} // closed once the command has been waited for
}

// startProducer starts argv with its standard output on a pipe, its
// standard error on stderr, and s3up's own standard input when that is a
// file.  Canceling ctx sends the command SIGTERM (on Windows, kills it).
func startProducer(ctx context.Context, argv []string, stdin io.Reader, stderr io.Writer) (*producer, error) {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	// Only a file is passed on: any other reader would be copied in by a
	// goroutine that Wait waits for, which on a terminal means until the
	// user types end-of-file.  Without one the command reads /dev/null.
	if f, ok := stdin.(*os.File); ok {
		cmd.Stdin = f
	}
	cmd.Stderr = stderr
	cmd.Cancel = func() error { return terminate(cmd.Process) }
	cmd.WaitDelay = producerWaitDelay

	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("cannot start %s: %w", argv[0], err)
	}
	return &producer{name: argv[0], cmd: cmd, out: out, done: make(chan struct{})}, nil
}

// wait waits for the command to exit, once.
func (p *producer) wait() error {
	p.once.Do(func() {
		p.err = p.cmd.Wait()
		close(p.done)
	})
	return p.err
}

// commit is the upload's CommitHook: it is called once the command's
// output has been read to its end, and allows the object only if the
// command then exits 0.
func (p *producer) commit(*S3Hasher) error {
	if err := p.status(); err != nil {
		return fmt.Errorf("%w, so the object was not created", err)
	}
	return nil
}

// status waits for the command and says how it ended, or returns nil if
// it exited 0.
func (p *producer) status() error {
	err := p.wait()
	if err == nil {
		return nil
	}
	var xerr *exec.ExitError
	if errors.As(err, &xerr) {
		return fmt.Errorf("%s %s", p.name, exitDescription(xerr))
	}
	return fmt.Errorf("%s: %w", p.name, err)
}

// stop ends the command if the upload did not wait for it, as when the
// upload failed before reading the output to its end.  Closing the pipe
// first means that anything still writing to it, the command or a process
// it started, gets SIGPIPE at once.  A command that outlives SIGTERM by
// producerWaitDelay is killed.
//
// It is safe to call from several goroutines, and while another waits.
func (p *producer) stop() {
	select {
	case <-p.done:
		return
	default:
	}
	p.out.Close()
	terminate(p.cmd.Process)
	kill := time.AfterFunc(producerWaitDelay, func() { p.cmd.Process.Kill() })
	defer kill.Stop()
	p.wait()
}

// exitDescription says how a command ended, for a log line.
func exitDescription(xerr *exec.ExitError) string {
	if ws, ok := xerr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return fmt.Sprintf("was killed by signal %d (%s)", int(ws.Signal()), ws.Signal())
	}
	return fmt.Sprintf("exited with status %d", xerr.ExitCode())
}

// producerReader is the object body: the command's output, read through a
// plain io.Reader so the uploader does not mistake the pipe for a file it
// can seek in.  Closing it, which the caller does once the upload has a
// result, stops the command if it is still running.
type producerReader struct {
	io.Reader
	p *producer
}

func (r producerReader) Close() error {
	r.p.stop()
	return nil
}

// produceObject starts the -- command and returns its output as the one
// object to upload, under -key, which must name an object rather than a
// prefix.
func produceObject(ctx context.Context, opts *Options, stdin io.Reader, stderr io.Writer) (chan *uploadObject, error) {
	if opts.key == "" || strings.HasSuffix(opts.key, "/") {
		return nil, usage(fmt.Errorf(
			"uploading a command's output requires a -key name, not a prefix: %q", opts.key))
	}
	key, err := S3Key(opts.key, opts.EncodeKey)
	if err != nil {
		return nil, usage(err)
	}

	p, err := startProducer(ctx, opts.producer, stdin, stderr)
	if err != nil {
		return nil, err
	}
	if opts.Verbose {
		log.Printf("reading the output of %s", p.name)
	}

	ch := make(chan *uploadObject, 1)
	ch <- &uploadObject{
		bucket: opts.bucket,
		key:    key,
		rc:     producerReader{Reader: p.out, p: p},
		meta:   encodedKeyMeta(opts.key, key),
		commit: p.commit,
	}
	close(ch)
	return ch, nil
}
