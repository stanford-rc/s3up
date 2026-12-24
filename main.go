package main

import (
	"context"
	"encoding/base64"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/stanford-rc/s3up/internal/s3src"
)

const zeroTimeout = time.Duration(0)

// Exit statuses returned by run.
const (
	// every object was uploaded and verified
	exitOK = 0

	// at least one object failed to upload, failed verification, or
	// could not be read from its source
	exitFailure = 1

	// the command line could not be parsed or was invalid
	exitUsage = 2
)

type uploadObject struct {
	bucket string
	key    string
	rc     io.ReadCloser
	meta   map[string]string  // user metadata to store with the object
	attrs  func() s3src.Attrs // what a copied object's source stores with it, or nil
	commit CommitHook         // called just before the object is made visible
}

// keyMetadata is the user metadata name under which an object whose key
// -encode-key changed records the key as it would otherwise have been,
// base64, so that the original name can be recovered.
const keyMetadata = "s3up-key-b64"

// encodedKeyMeta returns the user metadata for an object whose key was
// derived from original, or nil when encoding left it alone.
func encodedKeyMeta(original, key string) map[string]string {
	if original == key {
		return nil
	}
	return map[string]string{keyMetadata: base64.StdEncoding.EncodeToString([]byte(original))}
}

// main wires operating system signals and standard streams into run.  The
// first SIGINT or SIGTERM cancels the uploads in progress, after which any
// incomplete multi-part uploads are aborted.  A second signal gives up on
// those aborts.
func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	abortCtx, abortCancel := context.WithCancel(context.Background())
	defer abortCancel()

	go func() {
		ch := make(chan os.Signal, 2)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)

		sig := <-ch
		log.Printf("received signal %s, shutting down", sig)
		cancel()

		sig = <-ch
		log.Printf("received signal %s, giving up on pending aborts...", sig)
		abortCancel()
	}()

	os.Exit(run(ctx, abortCtx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
