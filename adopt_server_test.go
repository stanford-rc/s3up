//go:build !windows

package main

// Adopting unfinished multi-part uploads, against whichever backend the
// tests run on.
//
// The tests in adopt_test.go drive the fake's faults and count its calls.
// These put a proxy between s3up and the server instead, so that they show
// what a real server does with the requests adoption depends on: what
// ListParts reports of an upload nobody finished, whether it still accepts
// parts for it, and whether it completes one whose parts came from two
// runs.
//
// S3UP_TEST_ENDPOINTS may list the nodes of a cluster, separated by commas.
// The proxy then spreads requests over them, as a load balancer would, so
// that a resuming run asks a node about an upload another node took.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
)

// what the proxy does with a request
type proxyAction int

const (
	// proxyForward passes it on
	proxyForward proxyAction = iota
	// proxyDeny answers Status 403 (Forbidden) without passing it on
	proxyDeny
	// proxyHold never passes it on, and never answers
	proxyHold
	// proxyMute passes it on, but never answers
	proxyMute
)

type proxyKey struct {
	op   string
	vol  string // the key's base name
	part int32
}

// s3Proxy forwards requests to the test's backend, counting those that
// succeed, and treats those named in actions specially.
type s3Proxy struct {
	url string

	mu      sync.Mutex
	actions map[proxyKey]proxyAction
	ok      map[proxyKey]int

	// reached is sent each request that will never be answered, once it
	// has been held, or the server has answered it
	reached chan proxyKey
	// release lets go of the requests never answered
	release     chan struct{}
	releaseOnce sync.Once
}

// proxied returns e as reached through a new proxy.
func proxied(t *testing.T, e *testS3) (*testS3, *s3Proxy) {
	t.Helper()
	endpoints := []string{e.Endpoint}
	if s := os.Getenv("S3UP_TEST_ENDPOINTS"); s != "" && e.Fake == nil {
		endpoints = strings.Split(s, ",")
	}
	var targets []*url.URL
	for _, s := range endpoints {
		u, err := url.Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		targets = append(targets, u)
	}
	p := &s3Proxy{
		actions: map[proxyKey]proxyAction{},
		ok:      map[proxyKey]int{},
		reached: make(chan proxyKey, 16),
		release: make(chan struct{}),
	}
	var next atomic.Int64
	rp := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			u := targets[int(next.Add(1))%len(targets)]
			// the Host header is left as the client signed it
			r.Out.URL.Scheme, r.Out.URL.Host = u.Scheme, u.Host
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			// what a killed client leaves behind
			w.WriteHeader(http.StatusBadGateway)
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.serve(rp, w, r)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(p.letGo) // before Close, which waits for every request
	p.url = srv.URL
	pe := *e
	pe.Endpoint = srv.URL
	return &pe, p
}

// classify names the multi-part request r is, or "" for any other.
func classify(r *http.Request) proxyKey {
	q := r.URL.Query()
	k := proxyKey{vol: filepath.Base(r.URL.Path)}
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		k.op = "create"
	case !q.Has("uploadId"):
	case r.Method == http.MethodPut:
		k.op = "part"
		n, _ := strconv.Atoi(q.Get("partNumber"))
		k.part = int32(n)
	case r.Method == http.MethodPost:
		k.op = "complete"
	case r.Method == http.MethodGet:
		k.op = "list"
	case r.Method == http.MethodDelete:
		k.op = "abort"
	}
	return k
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (p *s3Proxy) serve(rp http.Handler, w http.ResponseWriter, r *http.Request) {
	k := classify(r)
	p.mu.Lock()
	action := p.actions[k]
	p.mu.Unlock()
	switch action {
	case proxyDeny:
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>denied by the test</Message></Error>")
		return
	case proxyHold:
		p.reached <- k
		<-p.release
		panic(http.ErrAbortHandler)
	case proxyMute:
		rec := httptest.NewRecorder()
		rp.ServeHTTP(rec, r)
		p.count(k, rec.Code)
		p.reached <- k
		<-p.release
		panic(http.ErrAbortHandler)
	}
	sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	rp.ServeHTTP(sw, r)
	p.count(k, sw.status)
}

func (p *s3Proxy) count(k proxyKey, status int) {
	if k.op != "" && status/100 == 2 {
		p.mu.Lock()
		p.ok[k]++
		p.mu.Unlock()
	}
}

// set gives the requests that match k an action.
func (p *s3Proxy) set(k proxyKey, a proxyAction) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.actions[k] = a
}

// letGo drops the connections of the requests never answered.
func (p *s3Proxy) letGo() { p.releaseOnce.Do(func() { close(p.release) }) }

// clear forgets every action and every count.
func (p *s3Proxy) clear() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.actions, p.ok = map[proxyKey]proxyAction{}, map[proxyKey]int{}
}

// parts are the parts of vol the server has taken since clear, in order,
// one entry for each time.
func (p *s3Proxy) parts(vol string) []int32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := []int32{}
	for k, n := range p.ok {
		for i := 0; k.op == "part" && k.vol == vol && i < n; i++ {
			out = append(out, k.part)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// did is the number of requests op for vol that succeeded since clear.
func (p *s3Proxy) did(op, vol string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ok[proxyKey{op: op, vol: vol}]
}

// childEnv marks a process of the test binary that is to be s3up.
const childEnv = "S3UP_TEST_CHILD"

// TestS3upChild is s3up, run by the tests that need to kill it.
func TestS3upChild(t *testing.T) {
	if os.Getenv(childEnv) == "" {
		t.Skip("run by other tests")
	}
	args := os.Args
	for i, a := range args {
		if a == "--" {
			args = args[i+1:]
			break
		}
	}
	os.Exit(run(context.Background(), context.Background(), args, os.Stdin, os.Stdout, os.Stderr))
}

// killWhen runs s3up in a process of its own, and kills it, with no chance
// to clean up, once every request in want has reached p's proxy.
func killWhen(t *testing.T, e *testS3, p *s3Proxy, stdin []byte, args []string, want ...proxyKey) {
	t.Helper()
	e.SetEnv(t)
	t.Setenv(childEnv, "1")
	defer os.Unsetenv(childEnv)
	cmd := exec.Command(os.Args[0], append([]string{"-test.run=^TestS3upChild$", "--"}, args...)...)
	cmd.Stdin = bytes.NewReader(stdin)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	missing := map[proxyKey]bool{}
	for _, k := range want {
		missing[k] = true
	}
	timeout := time.After(60 * time.Second)
	for len(missing) > 0 {
		select {
		case k := <-p.reached:
			delete(missing, k)
		case err := <-exited:
			t.Fatalf("s3up ended before it could be killed: %v\n%s", err, out.String())
		case <-timeout:
			cmd.Process.Kill()
			<-exited
			t.Fatalf("still waiting for %v\n%s", missing, out.String())
		}
	}
	cmd.Process.Kill()
	err := <-exited
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("s3up was not killed: %v\n%s", err, out.String())
	}
	p.letGo()
}

// heldParts are the parts the server itself lists for the upload uf
// describes, or nil if it no longer has it.  MinIO lists uploads only by
// exact key, so this, and not e.PendingUploads, is what shows whether one
// is left.
func heldParts(t *testing.T, e *testS3, algo *ChecksumAlgorithm, uf *uploadFile) map[int32]serverPart {
	t.Helper()
	held, err := listParts(context.Background(), e.Client, algo, e.Bucket, uf.upload.Key, uf.upload.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	return held
}

// abortAtEnd aborts the upload uf describes when the test ends, should the
// test fail before a run finishes it.
func abortAtEnd(t *testing.T, e *testS3, uf *uploadFile) {
	t.Cleanup(func() {
		e.Client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
			Bucket: aws.String(e.Bucket), Key: aws.String(uf.upload.Key), UploadId: aws.String(uf.upload.UploadID)})
	})
}

const serverVol = "vol_000002.tar"

// resumeAdopting resumes the run and checks that it carried serverVol on
// after k parts, sending only those in want, on the same upload.
func resumeAdopting(t *testing.T, e, pe *testS3, p *s3Proxy, algo *ChecksumAlgorithm, uf *uploadFile, stdin []byte, args []string, k int, want []int32) {
	t.Helper()
	p.clear()
	r := runCLI(t, pe, stdin, append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	plural := "s"
	if k == 1 {
		plural = ""
	}
	mustContain(t, r.Stderr, fmt.Sprintf("%s from byte %d, after the %d part%s", serverVol, k*5<<20, k, plural))
	if got := p.parts(serverVol); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("resume sent parts %v of %s, want %v", got, serverVol, want)
	}
	if n := p.did("create", serverVol); n != 0 {
		t.Errorf("resume started a new upload of %s", serverVol)
	}
	if p.did("list", serverVol) == 0 || p.did("complete", serverVol) != 1 {
		t.Errorf("resume listed the parts %d times and completed the upload %d times",
			p.did("list", serverVol), p.did("complete", serverVol))
	}
	if heldParts(t, e, algo, uf) != nil {
		t.Errorf("the server still has the upload")
	}
}

// A run refused partway through a volume is carried on, whatever the
// checksum algorithm, and the server reports for every part it holds what
// the journal recorded.
func TestServerAdoptsRefusedUpload(t *testing.T) {
	for _, algo := range []*ChecksumAlgorithm{ChecksumAlgorithmSHA256, ChecksumAlgorithmSHA1,
		ChecksumAlgorithmCRC32, ChecksumAlgorithmCRC32C, ChecksumAlgorithmCRC64NVME} {
		t.Run(algo.String(), func(t *testing.T) {
			e := newTestS3(t)
			pe, p := proxied(t, e)
			_, paths := packTree(t, sampleFiles())
			prefix := e.Key("run/")
			journal := filepath.Join(t.TempDir(), "journal")
			args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal, "-checksum", algo.String())

			p.set(proxyKey{"part", serverVol, 3}, proxyDeny)
			if r := runCLI(t, pe, nulList(paths...), args...); r.Code != exitFailure {
				t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
			}
			uf := readUpload(t, journal, serverVol)
			abortAtEnd(t, e, uf)
			held := heldParts(t, e, algo, uf)
			if len(held) != 2 || len(uf.parts) != 2 {
				t.Fatalf("the server holds %d parts and the journal describes %d, want 2", len(held), len(uf.parts))
			}
			for _, pr := range uf.parts {
				sp := held[pr.Part]
				if sp.checksum != pr.Checksum {
					t.Errorf("part %d: the server reports %s checksum %q, the journal %q", pr.Part, algo, sp.checksum, pr.Checksum)
				}
				if trimETag(sp.etag) != pr.MD5 {
					t.Errorf("part %d: the server reports ETag %s, the journal MD5 %s", pr.Part, sp.etag, pr.MD5)
				}
			}
			resumeAdopting(t, e, pe, p, algo, uf, nulList(paths...), args, 2, []int32{3})
			verifyRun(t, e, prefix, paths, len(paths))
		})
	}
}

// s3up is killed outright while it is sending a volume.  Whatever parts
// the server took are carried on, whether or not s3up heard that it had.
func TestServerAdoptsAfterKill(t *testing.T) {
	big := []packFile{
		{"a", testData(1<<20, 1)},
		{"big", testData(22<<20+7, 2)},
		{"z", testData(1<<20, 3)},
	}
	for _, tc := range []struct {
		name  string
		extra []string
		// what happens to which parts, and the parts to wait for
		actions map[int32]proxyAction
		adopt   int
		sent    []int32
	}{
		{"part 3 never arrives", nil,
			map[int32]proxyAction{3: proxyHold}, 2, []int32{3, 4, 5}},
		{"the answer to part 2 is lost", nil,
			map[int32]proxyAction{2: proxyMute}, 2, []int32{3, 4, 5}},
		// part 3 is on the server, but cannot follow a part that is
		// not: it is sent again, over the first
		{"part 2 never arrives and part 3 does", []string{"-concurrent-parts", "3"},
			map[int32]proxyAction{2: proxyHold, 3: proxyMute}, 1, []int32{2, 3, 4, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestS3(t)
			pe, p := proxied(t, e)
			_, paths := packTree(t, big)
			prefix := e.Key("run/")
			journal := filepath.Join(t.TempDir(), "journal")
			args := packArgs(e, prefix, append([]string{"-run-id", testRunID, "-journal", journal,
				"-use-temp-dir", t.TempDir()}, tc.extra...)...)

			var want []proxyKey
			for part, a := range tc.actions {
				k := proxyKey{"part", serverVol, part}
				p.set(k, a)
				want = append(want, k)
			}
			killWhen(t, pe, p, nulList(paths...), args, want...)

			uf := readUpload(t, journal, serverVol)
			abortAtEnd(t, e, uf)
			held := heldParts(t, e, ChecksumAlgorithmSHA256, uf)
			for part, a := range tc.actions {
				if _, ok := held[part]; ok != (a == proxyMute) {
					t.Fatalf("the server holds part %d: %v", part, ok)
				}
			}
			resumeAdopting(t, e, pe, p, ChecksumAlgorithmSHA256, uf, nulList(paths...), args, tc.adopt, tc.sent)
			verifyRun(t, e, prefix, paths, len(paths))
		})
	}
}

// An upload the server has expired is packed anew.
func TestServerAdoptUploadGone(t *testing.T) {
	e := newTestS3(t)
	pe, p := proxied(t, e)
	_, paths := packTree(t, sampleFiles())
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-run-id", testRunID, "-journal", journal)

	p.set(proxyKey{"part", serverVol, 3}, proxyDeny)
	if r := runCLI(t, pe, nulList(paths...), args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	uf := readUpload(t, journal, serverVol)
	if _, err := e.Client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
		Bucket: aws.String(e.Bucket), Key: aws.String(uf.upload.Key), UploadId: aws.String(uf.upload.UploadID),
	}); err != nil {
		t.Fatal(err)
	}
	p.clear()
	r := runCLI(t, pe, nulList(paths...), append(args, "-resume")...)
	if r.Code != exitOK {
		t.Fatalf("resume: exit %d\n%s", r.Code, r.Stderr)
	}
	mustContain(t, r.Stderr, "the server no longer has it")
	if got := p.parts(serverVol); fmt.Sprint(got) != "[1 2 3]" {
		t.Errorf("resume sent parts %v of %s, want them all", got, serverVol)
	}
	verifyRun(t, e, prefix, paths, len(paths))
}

// A volume packed from S3 is carried on from inside the object it stopped
// in, which is read from there with a ranged GET.
func TestServerAdoptsS3Source(t *testing.T) {
	e := newTestS3(t)
	pe, p := proxied(t, e)
	data := map[string][]byte{
		"a": testData(3<<20, 1),
		"b": testData(13<<20, 2),
		"c": testData(2<<20, 3),
	}
	for rel, b := range data {
		if _, err := e.Client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: aws.String(e.Bucket), Key: aws.String(e.Key("src/" + rel)), Body: bytes.NewReader(b),
			ChecksumAlgorithm: types.ChecksumAlgorithmCrc64nvme,
		}); err != nil {
			t.Fatal(err)
		}
	}
	prefix := e.Key("run/")
	journal := filepath.Join(t.TempDir(), "journal")
	args := packArgs(e, prefix, "-source", "s3://"+e.Bucket+"/"+e.Key("src/"), "-run-id", testRunID, "-journal", journal)

	p.set(proxyKey{"part", serverVol, 3}, proxyDeny)
	if r := runCLI(t, pe, nil, args...); r.Code != exitFailure {
		t.Fatalf("first attempt: exit %d\n%s", r.Code, r.Stderr)
	}
	uf := readUpload(t, journal, serverVol)
	abortAtEnd(t, e, uf)
	if len(uf.parts) != 2 || uf.parts[1].Straddle == nil || uf.parts[1].Straddle.Object == nil {
		t.Fatalf("the journal describes %d parts, want 2, the last ending inside b", len(uf.parts))
	}
	resumeAdopting(t, e, pe, p, ChecksumAlgorithmSHA256, uf, nil, args, 2, []int32{3})
	for rel, b := range data {
		got, r := extractS3(t, e, prefix, e.Bucket+"/"+e.Key("src/"+rel))
		if r.Code != exitOK || !bytes.Equal(got, b) {
			t.Errorf("extract %s: exit %d, %d bytes\n%s", rel, r.Code, len(got), r.Stderr)
		}
	}
	m := getManifest(t, e, prefix)
	if len(m.Members) != len(data) {
		t.Errorf("%d members, want %d", len(m.Members), len(data))
	}
	checkTarVolumes(t, e, m)
	if r := runCLI(t, e, nil, "-bucket", e.Bucket, "-extract", "-verify-only", "-run-prefix", prefix); r.Code != exitOK {
		t.Errorf("verify: exit %d\n%s", r.Code, r.Stderr)
	}
}

// listParts follows the server's own paging.  A page is a single part, so
// that this needs no more than three.
func TestServerListPartsPages(t *testing.T) {
	e := newTestS3(t)
	ctx := context.Background()
	key := e.Key("paged")
	up, err := e.Client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(e.Bucket), Key: aws.String(key), ChecksumAlgorithm: types.ChecksumAlgorithmSha256})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		e.Client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
			Bucket: aws.String(e.Bucket), Key: aws.String(key), UploadId: up.UploadId})
	})
	want := map[int32]string{}
	for _, n := range []int32{1, 2, 4} {
		out, err := e.Client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(e.Bucket), Key: aws.String(key), UploadId: up.UploadId, PartNumber: aws.Int32(n),
			Body: bytes.NewReader(testData(int(e.PartSize), uint64(n))), ChecksumAlgorithm: types.ChecksumAlgorithmSha256})
		if err != nil {
			t.Fatal(err)
		}
		want[n] = aws.ToString(out.ETag)
	}
	var pages int
	paged := s3.NewFromConfig(e.awsConfig(), e.clientOptions, func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("onePart",
				func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
					if lp, ok := in.Parameters.(*s3.ListPartsInput); ok {
						lp.MaxParts = aws.Int32(1)
						pages++
					}
					return next.HandleInitialize(ctx, in)
				}), middleware.Before)
		})
	})
	held, err := listParts(ctx, paged, ChecksumAlgorithmSHA256, e.Bucket, key, aws.ToString(up.UploadId))
	if err != nil {
		t.Fatal(err)
	}
	if len(held) != len(want) || pages < len(want) {
		t.Errorf("%d parts in %d pages, want %d parts, one to a page", len(held), pages, len(want))
	}
	for n, etag := range want {
		if sp := held[n]; trimETag(sp.etag) != trimETag(etag) || sp.size != e.PartSize || sp.checksum == "" {
			t.Errorf("part %d: %+v, want ETag %s, %d bytes and a checksum", n, sp, etag, e.PartSize)
		}
	}
}
