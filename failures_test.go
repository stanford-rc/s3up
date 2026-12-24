package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

// threeParts is stdin data for a three-part upload at the 5MiB minimum.
func threeParts(seed uint64) []byte {
	return testData(3*int(MinPartSize), seed)
}

// assertNothingLeft checks that a failed upload left neither an object nor
// an incomplete multi-part upload behind.
func assertNothingLeft(t *testing.T, e *testS3, key string) {
	t.Helper()
	if e.Exists(t, key) {
		t.Errorf("object %s exists after a failed upload", key)
	}
	if ups := e.PendingUploads(t); len(ups) != 0 {
		t.Errorf("%d incomplete multi-part uploads left behind", len(ups))
	}
}

func TestFailuresAreCleanedUp(t *testing.T) {
	tests := []struct {
		name  string
		fault func(s3fake.FaultReq) *s3fake.FaultAction
	}{
		{"create", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpCreateMultipartUpload {
				return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
			}
			return nil
		}},
		{"part-2-denied", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpUploadPart && r.PartNumber == 2 {
				return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
			}
			return nil
		}},
		{"part-2-always-503", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpUploadPart && r.PartNumber == 2 {
				return &s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown"}
			}
			return nil
		}},
		{"part-3-always-dropped", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpUploadPart && r.PartNumber == 3 {
				return &s3fake.FaultAction{Drop: true}
			}
			return nil
		}},
		{"complete-always-500", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpCompleteMultipartUpload {
				return &s3fake.FaultAction{Status: http.StatusInternalServerError, Code: "InternalError"}
			}
			return nil
		}},
		{"complete-entity-too-small", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpCompleteMultipartUpload {
				return &s3fake.FaultAction{Status: http.StatusBadRequest, Code: "EntityTooSmall"}
			}
			return nil
		}},
	}

	for _, tst := range tests {
		for _, cp := range []string{"1", "4"} {
			t.Run(tst.name+"/parts-"+cp, func(t *testing.T) {
				e := newTestS3(t)
				f := e.requireFake(t)
				f.Fault = tst.fault

				key := e.Key("obj")
				r := runCLI(t, e, threeParts(1), "-bucket", e.Bucket, "-key", key,
					"-part-size", "5MiB", "-concurrent-parts", cp)
				if r.Code != exitFailure {
					t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
				}
				assertNothingLeft(t, e, key)
			})
		}
	}
}

// The SDK retries transient errors; s3up must end up with the right object.
func TestTransientFaultsRecover(t *testing.T) {
	tests := []struct {
		name  string
		fault func(s3fake.FaultReq) *s3fake.FaultAction
	}{
		{"part-503-once", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpUploadPart && r.PartNumber == 2 && r.Attempt == 1 {
				return &s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown"}
			}
			return nil
		}},
		{"part-dropped-once", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpUploadPart && r.PartNumber == 1 && r.Attempt == 1 {
				return &s3fake.FaultAction{Drop: true}
			}
			return nil
		}},
		{"complete-500-once", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpCompleteMultipartUpload && r.Attempt == 1 {
				return &s3fake.FaultAction{Status: http.StatusInternalServerError, Code: "InternalError"}
			}
			return nil
		}},
		{"put-503-once", func(r s3fake.FaultReq) *s3fake.FaultAction {
			if r.Op == s3fake.OpPutObject && r.Attempt == 1 {
				return &s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown"}
			}
			return nil
		}},
	}

	for _, tst := range tests {
		t.Run(tst.name, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)
			f.Fault = tst.fault

			data := threeParts(2)
			if strings.HasPrefix(tst.name, "put-") {
				data = data[:1000]
			}
			key := e.Key("obj")
			r := runCLI(t, e, data, "-bucket", e.Bucket, "-key", key, "-part-size", "5MiB")
			if r.Code != exitOK {
				t.Fatalf("exit %d\nstderr: %s", r.Code, r.Stderr)
			}
			if got := e.Get(t, key); !bytes.Equal(got, data) {
				t.Error("object differs after a retried request")
			}
		})
	}
}

func TestLeavePartsOnError(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && r.PartNumber == 3 {
			return &s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied"}
		}
		return nil
	}

	key := e.Key("obj")
	r := runCLI(t, e, threeParts(3), "-bucket", e.Bucket, "-key", key,
		"-part-size", "5MiB", "-leave-parts-on-error")
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d", r.Code, exitFailure)
	}
	if n := f.PendingUploads(); n != 1 {
		t.Errorf("%d pending uploads, want the failed one left in place", n)
	}
	if !strings.Contains(r.Stderr, "pending uploads detected") {
		t.Errorf("stderr does not report the pending upload:\n%s", r.Stderr)
	}
	if len(f.Calls(s3fake.OpAbortMultipartUpload)) != 0 {
		t.Error("an abort was sent despite -leave-parts-on-error")
	}
}

func TestUploadPartTimeout(t *testing.T) {
	e := newTestS3(t)
	f := e.requireFake(t)
	f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
		if r.Op == s3fake.OpUploadPart && r.PartNumber == 2 {
			return &s3fake.FaultAction{Delay: 3 * time.Second}
		}
		return nil
	}

	key := e.Key("obj")
	start := time.Now()
	r := runCLI(t, e, threeParts(4), "-bucket", e.Bucket, "-key", key,
		"-part-size", "5MiB", "-concurrent-parts", "4", "-upload-part-timeout", "300ms")
	if r.Code != exitFailure {
		t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
	}
	if d := time.Since(start); d > 2500*time.Millisecond {
		t.Errorf("took %s; the timeout did not cut the upload short", d)
	}
	if e.Exists(t, key) {
		t.Error("object exists after a timed-out upload")
	}
}

// Canceling the run (as SIGINT does) mid-upload must abort the multi-part
// upload and must not complete the object from the parts sent so far.
func TestCancelMidUpload(t *testing.T) {
	for _, cp := range []string{"1", "4"} {
		t.Run("parts-"+cp, func(t *testing.T) {
			e := newTestS3(t)
			f := e.requireFake(t)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var once sync.Once
			f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
				if r.Op == s3fake.OpUploadPart && r.PartNumber == 2 {
					once.Do(cancel)
					return &s3fake.FaultAction{Delay: 200 * time.Millisecond}
				}
				return nil
			}

			key := e.Key("obj")
			r := runCLIContext(t, ctx, e, threeParts(5), "-bucket", e.Bucket,
				"-key", key, "-part-size", "5MiB", "-concurrent-parts", cp)
			if r.Code != exitFailure {
				t.Errorf("exit %d, want %d\nstderr: %s", r.Code, exitFailure, r.Stderr)
			}
			if len(f.Calls(s3fake.OpCompleteMultipartUpload)) != 0 {
				t.Error("CompleteMultipartUpload was sent after cancellation")
			}
			assertNothingLeft(t, e, key)
		})
	}
}

// Uploads must respect the configured concurrency, keep parts in order, and
// produce parts that satisfy Elm's exact-size rule.
func TestConcurrencyMatrix(t *testing.T) {
	for _, objs := range []int{1, 4} {
		for _, parts := range []int{1, 4} {
			t.Run(fmt.Sprintf("objects-%d/parts-%d", objs, parts), func(t *testing.T) {
				e := newTestS3(t)
				opts := e.Options(t)
				opts.ConcurrentObjects = objs
				opts.ConcurrentParts = parts

				if f := e.Fake; f != nil {
					f.ExactPartSize = opts.PartSize
					f.Fault = func(r s3fake.FaultReq) *s3fake.FaultAction {
						if r.Op == s3fake.OpUploadPart {
							return &s3fake.FaultAction{Delay: 20 * time.Millisecond}
						}
						return nil
					}
				}

				ctx := context.Background()
				u := NewUploader(ctx, opts)
				defer u.Close()

				const nobj = 6
				data := map[string][]byte{}
				var results []chan *UploadResults
				for i := 0; i < nobj; i++ {
					key := e.Key(fmt.Sprintf("obj-%d", i))
					data[key] = testData(5*int(opts.PartSize)+i, uint64(i))
					results = append(results,
						u.Upload(ctx, onlyReader{bytes.NewReader(data[key])}, opts.bucket, key))
				}

				for _, ch := range results {
					res := <-ch
					if res.Error != nil {
						t.Errorf("%s: %v", res.Key, res.Error)
					}
				}
				u.Wait(zeroTimeout)

				for key, want := range data {
					if got := e.Get(t, key); !bytes.Equal(got, want) {
						t.Errorf("%s differs", key)
					}
				}

				if f := e.Fake; f != nil {
					peak := f.PeakConcurrency(s3fake.OpUploadPart)
					if limit := objs * parts; peak > limit {
						t.Errorf("peak UploadPart concurrency %d exceeds %d", peak, limit)
					}
					if objs*parts > 1 && peak < 2 {
						t.Errorf("peak UploadPart concurrency %d; uploads did not overlap", peak)
					}
				}
			})
		}
	}
}
