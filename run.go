package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stanford-rc/s3up/internal/bytesize"
	"github.com/stanford-rc/s3up/internal/version"
)

// run executes one s3up invocation and returns its exit status.
//
// ctx governs the uploads: canceling it stops new work and causes in-flight
// uploads to fail.  abortCtx governs the clean-up that follows, aborting any
// incomplete multi-part uploads; canceling it abandons that clean-up.
//
// Log output is written to stderr and manifests to stdout.
func run(ctx, abortCtx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	// A command after -- writes its standard error from its own goroutine
	// unless stderr is a file it can be handed directly, so any other
	// writer is shared under a lock.
	if _, ok := stderr.(*os.File); !ok {
		stderr = &lockedWriter{w: stderr}
	}
	log.SetOutput(stderr)

	opts, err := processFlags(ctx, args, stderr)
	if err != nil {
		var help *helpRequest
		if errors.As(err, &help) {
			text, err := helpFor(help.topics)
			if err != nil {
				log.Print(err)
				return exitUsage
			}
			showHelp(text, stdout, stderr)
			return exitOK
		}
		if errors.Is(err, errVersion) {
			fmt.Fprint(stdout, version.Report("s3up"))
			return exitOK
		}
		log.Print(err)
		var uerr *usageError
		if errors.As(err, &uerr) {
			return exitUsage
		}
		return exitFailure
	}

	// last, so that it is not lost among the lines about each object
	defer opts.objects.report()

	if opts.Pack {
		return runPack(ctx, abortCtx, opts, stdin, stdout)
	}
	if opts.Extract {
		return runExtract(ctx, opts, stdin, stdout)
	}

	// if profiling or tracing flags were specified, activate them
	if shutdown, err := profilers(opts); err != nil {
		log.Printf("unable to initialize profilers: %s", err)
	} else {
		defer shutdown()
	}

	// if -media-types was specified, load them
	if opts.MediaTypes != "" {
		fh, err := os.Open(opts.MediaTypes)
		if err != nil {
			log.Printf("unable to open -media-types file: %s: %s",
				opts.MediaTypes, err)
			return exitFailure
		}

		err = ExtendMediaTypes(fh)
		fh.Close()

		if err != nil {
			log.Printf("unable to load -media-types: %s: %s",
				opts.MediaTypes, err)
			return exitFailure
		}
	}

	// failed counts every source or object that did not end up uploaded
	// and verified
	failed := &atomic.Int64{}

	// initialize the uploader
	uploader := NewUploader(ctx, opts)
	defer uploader.Close()

	// setup result handler
	completed := make(chan *UploadResults)
	inflight := &sync.WaitGroup{}
	reporting := &sync.WaitGroup{}

	var t0 time.Time
	var t1 time.Time
	var nbytes int64
	var ncompleted int

	reporting.Add(1)
	go func(completed chan *UploadResults, reporting *sync.WaitGroup) {
		defer reporting.Done()

		manifest := Manifest(opts.Manifest, stdout)
		defer func() {
			if err := manifest.End(); err != nil {
				log.Printf("error writing manifest: %s", err)
				failed.Add(1)
			}
		}()

		for res := range completed {
			if res.Error != nil {
				failed.Add(1)
				log.Printf("error uploading object %s/%s: %s", res.Bucket, res.Key, res.Error)
				continue
			}

			if opts.Verbose {
				t1 = time.Now()
				log.Printf("completed uploading object %s/%s", res.Bucket, res.Key)
			}

			obj, err := NewObjectReporting(res.State)
			if err != nil {
				failed.Add(1)
				log.Printf("error creating manifest for object %s/%s: %s",
					res.Bucket, res.Key, err)
				continue
			}

			if !obj.Completed {
				failed.Add(1)
				log.Printf("object %s/%s was not completed", res.Bucket, res.Key)
			}

			if err := manifest.Write(obj); err != nil {
				failed.Add(1)
				log.Printf("error writing manifest: %s", err)
			}

			if obj.Completed &&
				obj.ObjectAttributes != nil &&
				obj.ObjectAttributes.ObjectParts != nil {
				ncompleted += 1
				for _, part := range obj.ObjectAttributes.ObjectParts.Parts {
					nbytes += *part.Size
				}
			}
		}

		if opts.Verbose {
			GiB := float64(1024 * 1024 * 1024)

			elapsed := t1.Sub(t0)
			rate := 0.0
			if elapsed > 0 {
				rate = (float64(nbytes) / GiB) / elapsed.Seconds()
			}

			log.Printf("%d completed, %d failed, %s in %s (%.3f GiB/s)",
				ncompleted,
				failed.Load(),
				bytesize.Size(nbytes),
				elapsed.Truncate(time.Millisecond),
				rate)
		}

	}(completed, reporting)

	// start processing file globs, or the producer command, for objects
	// to upload
	var to_upload chan *uploadObject
	if len(opts.producer) != 0 {
		to_upload, err = produceObject(ctx, opts, stdin, stderr)
	} else if opts.fromS3() {
		what := "a list of s3:// URLs from standard input"
		if opts.Source != "" {
			what = opts.Source
		}
		log.Printf("reading %s from %s", what, opts.srcEndpoint)
		to_upload, err = sourceObjects(ctx, opts, stdin, failed)
	} else {
		to_upload, err = processGlobs(
			opts.globs, opts.bucket, opts.key, opts.Recursive, opts.Verbose, opts.EncodeKey,
			stdin, failed)
	}
	if err != nil {
		log.Print(err)
		close(completed)
		reporting.Wait()
		var uerr *usageError
		if len(opts.producer) != 0 && !errors.As(err, &uerr) {
			return exitFailure
		}
		return exitUsage
	}

	t0 = time.Now()

	for obj := range to_upload {
		inflight.Add(1)
		uploaded := uploader.enqueue(&queueUpload{
			ctx: ctx, r: obj.rc, bucket: obj.bucket, key: obj.key,
			meta: obj.meta, attrs: obj.attrs, commit: obj.commit,
		})
		go func(rc io.ReadCloser, uploaded, completed chan *UploadResults) {
			// close the source before counting the upload done, so
			// that a producer command is stopped before run returns
			defer func() {
				rc.Close()
				inflight.Done()
			}()

			res := <-uploaded
			completed <- res
		}(obj.rc, uploaded, completed)
	}
	go func() {
		inflight.Wait()
		close(completed)
	}()

	// wait until uploader has completed (or been canceled)
	uploader.Wait(zeroTimeout)

	// wait until reporting has completed, so that every result has been
	// recorded before pending uploads are inspected
	reporting.Wait()

	hadPending := abortPending(uploader, opts, abortCtx)

	if ctx.Err() != nil || hadPending {
		return exitFailure
	}

	if n := failed.Load(); n > 0 {
		log.Printf("%d failure(s)", n)
		return exitFailure
	}

	return exitOK
}

// abortPending deals with any multi-part uploads the uploader still holds,
// which only exist after a failure or cancellation: they are aborted, or with
// -leave-parts-on-error, listed.  It reports whether there were any.
func abortPending(uploader *Uploader, opts *Options, abortCtx context.Context) bool {
	pending := uploader.Pending()
	if len(pending) == 0 {
		return false
	}

	if opts.LeavePartsOnError {
		for i := range pending {
			if target := uploader.PendingTarget(pending[i]); target != "" {
				log.Printf("pending uploads detected: %s (upload-id %s)",
					target, *pending[i])
			}
		}
		return true
	}

	for i := range pending {
		if target := uploader.PendingTarget(pending[i]); target != "" {
			log.Printf("attempting to abort pending upload: %s (upload-id %s)",
				target, *pending[i])
		}
	}
	uploader.AbortPending(abortCtx)
	return true
}

// lockedWriter serializes writes to w.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
