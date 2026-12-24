// Package s3fake is an in-process fake of the S3 operations s3up uses, with
// fault injection.
//
// It is deliberately strict where real S3 is strict and s3up could get
// something wrong: Content-MD5 and x-amz-checksum-* headers are verified
// against the body, parts of an upload created with a checksum algorithm
// must carry that checksum, CompleteMultipartUpload checks ETags, checksums,
// ordering and part sizes.  It is not a general S3 implementation: there is
// no authentication, encryption or bucket management.
//
// Versioning is opt-in per bucket (EnableVersioning), because campus Elm
// turns it on for every bucket and a delete there writes a marker rather
// than removing anything.  A versioned bucket keeps every version and delete
// marker and answers ListObjectVersions with them; requests that name a
// versionId are refused rather than silently served the current version.
//
// Every behaviour tested against the fake is also run against a real server
// by the integration suite (see testenv_test.go), so the fake is a convenience
// for speed and fault injection, not the source of truth.
package s3fake

import (
	"bytes"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/minio/crc64nvme"
)

// fakeOp names the S3 operations recognized by the fake.
const (
	OpPutObject               = "PutObject"
	OpCreateMultipartUpload   = "CreateMultipartUpload"
	OpUploadPart              = "UploadPart"
	OpCompleteMultipartUpload = "CompleteMultipartUpload"
	OpAbortMultipartUpload    = "AbortMultipartUpload"
	OpGetObjectAttributes     = "GetObjectAttributes"
	OpListObjectsV2           = "ListObjectsV2"
	OpListMultipartUploads    = "ListMultipartUploads"
	OpListParts               = "ListParts"
	OpGetObject               = "GetObject"
	OpGetObjectTagging        = "GetObjectTagging"
	OpHeadObject              = "HeadObject"
	OpDeleteObject            = "DeleteObject"
	OpListObjectVersions      = "ListObjectVersions"
)

// FaultReq describes a request about to be handled, for use by a Fault hook.
type FaultReq struct {
	Op         string
	Bucket     string
	Key        string
	PartNumber int32

	// Attempt counts requests for the same Op, Key and PartNumber,
	// starting at 1, so that a hook can fail only the first try and let
	// the SDK's retry succeed.
	Attempt int
}

// FaultAction tells the fake how to misbehave for one request.  The zero
// value means "behave normally".
type FaultAction struct {
	// Status and Code return an S3 error instead of handling the request.
	Status int
	Code   string

	// Delay sleeps before handling the request (or until the client goes
	// away).
	Delay time.Duration

	// Drop closes the connection without a response.
	Drop bool

	// DropAfter handles the request, then closes the connection without
	// sending the response, as when a server commits an upload but the
	// client never hears that it did.
	DropAfter bool

	// HoldResponse handles the request, then waits this long before
	// sending the response, whether or not the client is still there,
	// as a server does that has acted on a request whose answer is slow
	// to arrive.
	HoldResponse time.Duration

	// CorruptChecksum alters the checksum reported by
	// GetObjectAttributes, CompleteMultipartUpload, PutObject, or a
	// GetObject sent with x-amz-checksum-mode, as if the server had
	// stored different bytes.
	CorruptChecksum bool

	// CorruptSize alters the ObjectSize reported by GetObjectAttributes.
	CorruptSize bool

	// OmitChecksum leaves the checksum out of GetObjectAttributes.
	OmitChecksum bool

	// TruncateBody, when positive, sends only that many bytes of a
	// GetObject body and then ends the response, as a dropped connection
	// would partway through a long read.
	TruncateBody int64
}

type fakePart struct {
	number   int32
	data     []byte
	etag     string // hex md5, unquoted
	checksum []byte // raw, empty if no algorithm
}

type fakeObject struct {
	data        []byte
	etag        string // unquoted
	algo        string // upper case algorithm name, empty if none
	checksum    []byte // full-body, or checksum-of-checksums for multipart
	parts       []*fakePart
	modified    time.Time
	contentType string
	headers     http.Header       // Cache-Control and the others in storedHeaders
	meta        map[string]string // user metadata, by lower-case name less x-amz-meta-
}

// fakeVersion is one entry in a versioned key's history.  A nil obj is a
// delete marker.
type fakeVersion struct {
	id       string
	obj      *fakeObject
	modified time.Time
}

type fakeUpload struct {
	bucket      string
	key         string
	algo        string
	parts       map[int32]*fakePart
	initiated   time.Time
	contentType string
	headers     http.Header
	meta        map[string]string
}

type Call struct {
	Op         string
	Key        string
	PartNumber int32
	Status     int

	// Range is the request's Range header, if any.
	Range string

	// ChecksumHeaders lists the x-amz-checksum-* headers the request
	// carried, lower-cased and sorted.  The SDK adds a checksum of its
	// own choosing unless it is told not to, and some S3-compatible
	// servers reject those, so a test asserts that only the algorithm
	// s3up asked for goes on the wire.
	ChecksumHeaders []string

	// ChecksumType is the x-amz-checksum-type header, which says whether
	// the object's checksum covers the object itself (FULL_OBJECT) or is
	// composed from the part checksums (COMPOSITE).  It is empty when the
	// request did not carry one.
	ChecksumType string

	// UserAgent is the request's User-Agent header.
	UserAgent string
}

// checksumHeaders returns the sorted x-amz-checksum-* header names in h,
// ignoring x-amz-checksum-algorithm, which names the algorithm rather than
// carrying a digest.
func checksumHeaders(h http.Header) []string {
	var out []string
	for name := range h {
		lower := strings.ToLower(name)
		if !strings.HasPrefix(lower, "x-amz-checksum-") {
			continue
		}
		// these two name the algorithm and the kind of checksum rather
		// than carrying a digest; Call.ChecksumType records the
		// second one separately
		if lower == "x-amz-checksum-algorithm" || lower == "x-amz-checksum-type" {
			continue
		}
		out = append(out, lower)
	}
	slices.Sort(out)
	return out
}

type Server struct {
	// MinPartSize is the smallest size allowed for every part but the
	// last, as with S3's EntityTooSmall.  Zero disables the check.
	MinPartSize int64

	// ExactPartSize, if > 0, requires every part but the last to be
	// exactly this size, the rule Elm's tape tier depends on.
	ExactPartSize int64

	// CompositeSuffix makes GetObjectAttributes report multi-part
	// checksums as "<base64>-<N>", as some servers do.
	CompositeSuffix bool

	// IgnoreEncodingType makes ListObjectsV2 ignore encoding-type, as
	// some servers do, returning keys as they are and not saying it
	// encoded them.
	IgnoreEncodingType bool

	// GetChecksumNoSuffix makes GetObject report a composite checksum
	// without its "-<parts>" suffix, and GetChecksumNoType leaves out
	// x-amz-checksum-type, as servers that predate it do.
	GetChecksumNoSuffix bool
	GetChecksumNoType   bool

	// GetNoTagCount leaves x-amz-tagging-count out of GetObject
	// responses, as S3 does for a reader who may not read tags.
	GetNoTagCount bool

	// GetNoVersionID leaves x-amz-version-id out of GetObject responses,
	// though HeadObject still gives it.
	GetNoVersionID bool

	// ListOutOfOrder makes ListObjectsV2 return each page's keys in
	// reverse order, as a server that does not list in byte order might.
	ListOutOfOrder bool

	// Fault, if set, is consulted before each request is handled.  Set it
	// directly only before the first request; after that, use SetFault.
	Fault func(FaultReq) *FaultAction

	srv *httptest.Server

	mu       sync.Mutex
	buckets  map[string]map[string]*fakeObject
	uploads  map[string]*fakeUpload
	nextID   int
	attempts map[string]int
	calls    []Call
	inflight map[string]int
	peak     map[string]int

	// versioned names the buckets with versioning enabled, and history
	// holds every version of every key in them, oldest first.  buckets
	// stays the current view, which is what every other operation reads.
	versioned map[string]bool
	history   map[string]map[string][]*fakeVersion
}

// MinPartSize is S3's minimum size for every part of a multipart upload but
// the last.  It is spelled out here rather than taken from s3up so that the
// fake enforces the protocol's rule even if s3up's own constant is wrong.
const MinPartSize int64 = 5 * 1024 * 1024

// New starts a fake with the named buckets, shut down when t ends.
func New(t testing.TB, buckets ...string) *Server {
	f := &Server{
		MinPartSize: MinPartSize,
		buckets:     map[string]map[string]*fakeObject{},
		uploads:     map[string]*fakeUpload{},
		attempts:    map[string]int{},
		inflight:    map[string]int{},
		peak:        map[string]int{},
		versioned:   map[string]bool{},
		history:     map[string]map[string][]*fakeVersion{},
	}
	for _, b := range buckets {
		f.buckets[b] = map[string]*fakeObject{}
	}
	f.srv = httptest.NewServer(f)
	t.Cleanup(f.srv.Close)
	return f
}

// SetFault replaces the Fault hook, or removes it with nil, safely while
// requests may be in flight.
func (f *Server) SetFault(fn func(FaultReq) *FaultAction) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Fault = fn
}

// URL returns the endpoint URL of the fake.
func (f *Server) URL() string {
	return f.srv.URL
}

// Object returns a copy of an object's data.
func (f *Server) Object(bucket, key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.buckets[bucket][key]
	if !ok {
		return nil, false
	}
	return bytes.Clone(o.data), true
}

// Metadata returns an object's user metadata, by lower-case name without
// the x-amz-meta- prefix.
func (f *Server) Metadata(bucket, key string) map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.buckets[bucket][key]
	if !ok {
		return nil
	}
	return maps.Clone(o.meta)
}

// storedHeaders are the headers, besides Content-Type and user metadata,
// that S3 stores with an object as given and returns with it.
var storedHeaders = []string{"Cache-Control", "Content-Disposition", "Content-Encoding", "Content-Language", "Expires", taggingHeader}

// taggingHeader carries an object's tags in the request that stores it.  A
// GET returns only their number.
const taggingHeader = "X-Amz-Tagging"

func (f *Server) getObjectTagging(w http.ResponseWriter, bucket, key string) {
	f.mu.Lock()
	obj := f.buckets[bucket][key]
	f.mu.Unlock()
	id := f.currentVersionID(bucket, key)
	if obj == nil {
		f.error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}
	type tag struct{ Key, Value string }
	var out struct {
		XMLName xml.Name `xml:"Tagging"`
		TagSet  struct{ Tag []tag }
	}
	q, _ := url.ParseQuery(obj.headers.Get(taggingHeader))
	for _, k := range slices.Sorted(maps.Keys(q)) {
		out.TagSet.Tag = append(out.TagSet.Tag, tag{k, q.Get(k)})
	}
	if id != "" {
		w.Header().Set("X-Amz-Version-Id", id)
	}
	f.writeXML(w, out)
}

// objectHeaders collects a request's storedHeaders.
func objectHeaders(h http.Header) http.Header {
	out := http.Header{}
	for _, k := range storedHeaders {
		if v := h.Get(k); v != "" {
			out.Set(k, v)
		}
	}
	return out
}

// SetHeaders replaces what is stored with an object besides its bytes, as
// if it had been uploaded with these headers.
func (f *Server) SetHeaders(bucket, key string, h http.Header) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o := f.buckets[bucket][key]
	o.contentType, o.headers, o.meta = h.Get("Content-Type"), objectHeaders(h), userMetadata(h)
}

// userMetadata collects a request's x-amz-meta- headers.
func userMetadata(h http.Header) map[string]string {
	var out map[string]string
	for k, v := range h {
		if name, ok := strings.CutPrefix(strings.ToLower(k), "x-amz-meta-"); ok && len(v) > 0 {
			if out == nil {
				out = map[string]string{}
			}
			out[name] = v[0]
		}
	}
	return out
}

// PutRaw stores an object directly, bypassing the HTTP interface.  In a
// versioned bucket it adds a version, as a PutObject would.
func (f *Server) PutRaw(bucket, key string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := md5.Sum(data)
	f.store(bucket, key, &fakeObject{
		data:     bytes.Clone(data),
		etag:     hex.EncodeToString(sum[:]),
		modified: time.Now().UTC(),
	})
}

// PutRawChecksum stores an object directly, as PutRaw does, with an
// additional checksum under algo (CRC32, CRC32C, SHA1, SHA256 or
// CRC64NVME), as a single-part upload that sent one would have.
func (f *Server) PutRawChecksum(bucket, key string, data []byte, algo string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := md5.Sum(data)
	f.store(bucket, key, &fakeObject{
		data:     bytes.Clone(data),
		etag:     hex.EncodeToString(sum[:]),
		algo:     algo,
		checksum: fakeSum(algo, data),
		modified: time.Now().UTC(),
	})
}

// PutRawParts stores an object directly as a multi-part upload of parts
// would have, with its multi-part ETag and, if algo is not empty, the
// checksum S3 would compute: over the object for a full-object algorithm,
// and over the part checksums otherwise.
func (f *Server) PutRawParts(bucket, key string, parts [][]byte, algo string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	md5s := md5.New()
	var data, sums []byte
	var fparts []*fakePart
	for i, p := range parts {
		m := md5.Sum(p)
		md5s.Write(m[:])
		data = append(data, p...)
		fp := &fakePart{number: int32(i + 1), data: bytes.Clone(p), etag: hex.EncodeToString(m[:])}
		if algo != "" {
			fp.checksum = fakeSum(algo, p)
			sums = append(sums, fp.checksum...)
		}
		fparts = append(fparts, fp)
	}
	obj := &fakeObject{
		data:     data,
		etag:     fmt.Sprintf("%s-%d", hex.EncodeToString(md5s.Sum(nil)), len(parts)),
		algo:     algo,
		parts:    fparts,
		modified: time.Now().UTC(),
	}
	if algo != "" {
		if fakeFullObject(algo) {
			obj.checksum = fakeSum(algo, data)
		} else {
			obj.checksum = fakeSum(algo, sums)
		}
	}
	f.store(bucket, key, obj)
}

// SetModified sets an object's last-modified time.
func (f *Server) SetModified(bucket, key string, t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if o, ok := f.buckets[bucket][key]; ok {
		o.modified = t.UTC()
	}
}

// DeleteRaw deletes an object directly, bypassing the HTTP interface.  In a
// versioned bucket it writes a delete marker, as a DeleteObject would.
func (f *Server) DeleteRaw(bucket, key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.remove(bucket, key)
}

// EnableVersioning turns versioning on for a bucket.  Objects already in it
// become versions with the id "null", as S3 does.
func (f *Server) EnableVersioning(bucket string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.versioned[bucket] {
		return
	}
	f.versioned[bucket] = true
	h := map[string][]*fakeVersion{}
	for k, o := range f.buckets[bucket] {
		h[k] = []*fakeVersion{{id: "null", obj: o, modified: o.modified}}
	}
	f.history[bucket] = h
}

// Version describes one entry of a key's history, for assertions.
type Version struct {
	VersionID    string
	DeleteMarker bool
	Size         int64
}

// Versions returns a key's history, newest first.  For an unversioned
// bucket it is the current object alone, with the id "null".
func (f *Server) Versions(bucket, key string) []Version {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Version
	for _, v := range f.versionsOf(bucket, key) {
		e := Version{VersionID: v.id, DeleteMarker: v.obj == nil}
		if v.obj != nil {
			e.Size = int64(len(v.obj.data))
		}
		out = append(out, e)
	}
	return out
}

// versionsOf returns a key's history newest first.  f.mu must be held.
func (f *Server) versionsOf(bucket, key string) []*fakeVersion {
	if !f.versioned[bucket] {
		if o, ok := f.buckets[bucket][key]; ok {
			return []*fakeVersion{{id: "null", obj: o, modified: o.modified}}
		}
		return nil
	}
	h := f.history[bucket][key]
	out := make([]*fakeVersion, len(h))
	for i, v := range h {
		out[len(h)-1-i] = v
	}
	return out
}

// newVersionID returns a fresh version id.  f.mu must be held.
func (f *Server) newVersionID() string {
	f.nextID++
	return fmt.Sprintf("fakever-%08d", f.nextID)
}

// store makes obj the current version of key, keeping the previous one as
// noncurrent if the bucket is versioned.  It returns the new version id, or
// "" in an unversioned bucket.  f.mu must be held.
func (f *Server) store(bucket, key string, obj *fakeObject) string {
	f.buckets[bucket][key] = obj
	if !f.versioned[bucket] {
		return ""
	}
	id := f.newVersionID()
	f.history[bucket][key] = append(f.history[bucket][key],
		&fakeVersion{id: id, obj: obj, modified: obj.modified})
	return id
}

// remove deletes key.  In a versioned bucket nothing is removed: a delete
// marker becomes the current version, even when the key had no object, as
// in S3.  It returns the marker's version id, or "" in an unversioned
// bucket.  f.mu must be held.
func (f *Server) remove(bucket, key string) string {
	delete(f.buckets[bucket], key)
	if !f.versioned[bucket] {
		return ""
	}
	id := f.newVersionID()
	f.history[bucket][key] = append(f.history[bucket][key],
		&fakeVersion{id: id, modified: time.Now().UTC()})
	return id
}

// Keys returns the sorted keys in a bucket.
func (f *Server) Keys(bucket string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var keys []string
	for k := range f.buckets[bucket] {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// PendingUploads returns the number of multi-part uploads neither completed
// nor aborted.
func (f *Server) PendingUploads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.uploads)
}

// Calls returns the requests handled so far for op, or all of them if op is
// empty.  A request is logged once its handler returns, which can be after
// the client has read the whole response, so Calls first waits up to a
// second for requests of op still being handled.
func (f *Server) Calls(op string) []Call {
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		f.mu.Lock()
		busy := 0
		for o, n := range f.inflight {
			if op == "" || o == op {
				busy += n
			}
		}
		f.mu.Unlock()
		if busy == 0 {
			break
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Call
	for _, c := range f.calls {
		if op == "" || c.Op == op {
			out = append(out, c)
		}
	}
	return out
}

// PeakConcurrency returns the largest number of requests for op that were in
// progress at the same time.
func (f *Server) PeakConcurrency(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peak[op]
}

// classify maps a request onto an operation name, bucket and key.
func classify(r *http.Request) (op, bucket, key string) {
	p := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, _ = strings.Cut(p, "/")
	q := r.URL.Query()

	if key == "" {
		switch {
		case r.Method == http.MethodGet && q.Has("uploads"):
			return OpListMultipartUploads, bucket, ""
		case r.Method == http.MethodGet && q.Get("list-type") == "2":
			return OpListObjectsV2, bucket, ""
		case r.Method == http.MethodGet && q.Has("versions"):
			return OpListObjectVersions, bucket, ""
		}
		return "", bucket, ""
	}

	switch r.Method {
	case http.MethodPut:
		if q.Has("partNumber") && q.Has("uploadId") {
			return OpUploadPart, bucket, key
		}
		return OpPutObject, bucket, key
	case http.MethodPost:
		if q.Has("uploads") {
			return OpCreateMultipartUpload, bucket, key
		}
		if q.Has("uploadId") {
			return OpCompleteMultipartUpload, bucket, key
		}
	case http.MethodDelete:
		if q.Has("uploadId") {
			return OpAbortMultipartUpload, bucket, key
		}
		return OpDeleteObject, bucket, key
	case http.MethodGet:
		if q.Has("tagging") {
			return OpGetObjectTagging, bucket, key
		}
		if q.Has("attributes") {
			return OpGetObjectAttributes, bucket, key
		}
		if q.Has("uploadId") {
			return OpListParts, bucket, key
		}
		return OpGetObject, bucket, key
	case http.MethodHead:
		return OpHeadObject, bucket, key
	}
	return "", bucket, key
}

// statusRecorder captures the response status for the call log.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusRecorder) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// discardWriter is a ResponseWriter that sends nothing.
type discardWriter struct{ header http.Header }

func (d *discardWriter) Header() http.Header         { return d.header }
func (d *discardWriter) Write(b []byte) (int, error) { return len(b), nil }
func (d *discardWriter) WriteHeader(int)             {}

func (f *Server) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	op, bucket, key := classify(r)

	var partNumber int32
	if n, err := strconv.ParseInt(r.URL.Query().Get("partNumber"), 10, 32); err == nil {
		partNumber = int32(n)
	}

	f.mu.Lock()
	attemptKey := fmt.Sprintf("%s\x00%s\x00%s\x00%d", op, bucket, key, partNumber)
	f.attempts[attemptKey]++
	attempt := f.attempts[attemptKey]
	f.inflight[op]++
	if f.inflight[op] > f.peak[op] {
		f.peak[op] = f.inflight[op]
	}
	fault := f.Fault
	f.mu.Unlock()

	w := &statusRecorder{ResponseWriter: rw}

	defer func() {
		f.mu.Lock()
		f.inflight[op]--
		f.calls = append(f.calls, Call{
			Op: op, Key: key, PartNumber: partNumber, Status: w.status,
			Range:           r.Header.Get("Range"),
			ChecksumHeaders: checksumHeaders(r.Header),
			ChecksumType:    r.Header.Get("X-Amz-Checksum-Type"),
			UserAgent:       r.Header.Get("User-Agent"),
		})
		f.mu.Unlock()
	}()

	// the fake cannot decode aws-chunked bodies with trailing checksums;
	// fail loudly so that an SDK upgrade that starts sending them is
	// noticed rather than silently mis-handled
	if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") ||
		strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		io.Copy(io.Discard, r.Body)
		f.error(w, http.StatusNotImplemented, "NotImplemented",
			"fake S3 does not support aws-chunked encoding")
		return
	}

	var act FaultAction
	if fault != nil {
		if a := fault(FaultReq{
			Op: op, Bucket: bucket, Key: key,
			PartNumber: partNumber, Attempt: attempt,
		}); a != nil {
			act = *a
		}
	}

	if act.Delay > 0 {
		select {
		case <-time.After(act.Delay):
		case <-r.Context().Done():
			return
		}
	}

	if act.Drop {
		io.Copy(io.Discard, r.Body)
		if hj, ok := rw.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err == nil {
				conn.Close()
				w.status = -1
				return
			}
		}
		panic(http.ErrAbortHandler)
	}

	if act.Status != 0 {
		io.Copy(io.Discard, r.Body)
		code := act.Code
		if code == "" {
			code = "InjectedFault"
		}
		f.error(w, act.Status, code, "injected fault")
		return
	}

	if act.DropAfter {
		hj, ok := rw.(http.Hijacker)
		if !ok {
			panic("s3fake: DropAfter needs a connection that can be hijacked")
		}
		w.ResponseWriter = &discardWriter{header: http.Header{}}
		defer func() {
			if conn, _, err := hj.Hijack(); err == nil {
				conn.Close()
			}
			w.status = -1
		}()
	}

	if act.HoldResponse > 0 {
		held := httptest.NewRecorder()
		w.ResponseWriter = held
		defer func() {
			time.Sleep(act.HoldResponse)
			for k, v := range held.Header() {
				rw.Header()[k] = v
			}
			rw.WriteHeader(held.Code)
			rw.Write(held.Body.Bytes())
		}()
	}

	f.mu.Lock()
	_, bucketOK := f.buckets[bucket]
	f.mu.Unlock()
	if !bucketOK {
		io.Copy(io.Discard, r.Body)
		f.error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist")
		return
	}

	// the fake keeps versions but serves only the current one; a request
	// naming a version must not be answered as if it named the current one
	if key != "" && r.URL.Query().Has("versionId") {
		io.Copy(io.Discard, r.Body)
		f.error(w, http.StatusNotImplemented, "NotImplemented",
			"fake S3 does not implement requests for a specific versionId")
		return
	}

	switch op {
	case OpPutObject:
		f.putObject(w, r, bucket, key, act)
	case OpCreateMultipartUpload:
		f.createMultipartUpload(w, r, bucket, key)
	case OpUploadPart:
		f.uploadPart(w, r, bucket, key, partNumber)
	case OpCompleteMultipartUpload:
		f.completeMultipartUpload(w, r, bucket, key, act)
	case OpAbortMultipartUpload:
		f.abortMultipartUpload(w, r)
	case OpGetObjectTagging:
		f.getObjectTagging(w, bucket, key)
	case OpGetObjectAttributes:
		f.getObjectAttributes(w, r, bucket, key, act)
	case OpListObjectsV2:
		f.listObjectsV2(w, r, bucket)
	case OpListMultipartUploads:
		f.listMultipartUploads(w, r, bucket)
	case OpListParts:
		f.listParts(w, r, bucket, key)
	case OpGetObject, OpHeadObject:
		f.getObject(w, r, bucket, key, op == OpHeadObject, act)
	case OpListObjectVersions:
		f.listObjectVersions(w, r, bucket)
	case OpDeleteObject:
		f.mu.Lock()
		id := f.remove(bucket, key)
		f.mu.Unlock()
		if id != "" {
			w.Header().Set("X-Amz-Delete-Marker", "true")
			w.Header().Set("X-Amz-Version-Id", id)
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		f.error(w, http.StatusNotImplemented, "NotImplemented",
			fmt.Sprintf("fake S3 does not implement %s %s", r.Method, r.URL))
	}
}

func (f *Server) error(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>`+
		`<Error><Code>%s</Code><Message>%s</Message><RequestId>fake</RequestId></Error>`,
		code, xmlEscape(msg))
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	xml.EscapeText(&b, []byte(s))
	return b.String()
}

func (f *Server) writeXML(w http.ResponseWriter, v any) {
	buf, err := xml.Marshal(v)
	if err != nil {
		f.error(w, http.StatusInternalServerError, "InternalError", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	io.WriteString(w, xml.Header)
	w.Write(buf)
}

// Checksum algorithms by header suffix.
//
// The hashers here are built straight from the standard library rather than
// from s3up's own NewHasher, and fullObject is spelled out rather than asked
// of s3up's ChecksumAlgorithm.  A fake that computed its answers with the
// code under test would agree with that code's mistakes: if s3up hashed
// CRC32C with the IEEE table, a fake sharing the constructor would accept it.
var fakeAlgos = []struct {
	name       string
	header     string
	hasher     func() hash.Hash
	fullObject bool
}{
	{"CRC32", "X-Amz-Checksum-Crc32",
		func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.IEEE)) }, false},
	{"CRC32C", "X-Amz-Checksum-Crc32c",
		func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.Castagnoli)) }, false},
	{"SHA1", "X-Amz-Checksum-Sha1", sha1.New, false},
	{"SHA256", "X-Amz-Checksum-Sha256", sha256.New, false},
	{"CRC64NVME", "X-Amz-Checksum-Crc64nvme",
		func() hash.Hash { return crc64nvme.New() }, true},
}

// fakeFullObject reports whether algo's multi-part checksum is taken over
// the object rather than over the part checksums, as S3 does for CRC64NVME.
func fakeFullObject(algo string) bool {
	for _, a := range fakeAlgos {
		if a.name == algo {
			return a.fullObject
		}
	}
	return false
}

// fakeHeader returns the x-amz-checksum-* header that carries algo.
func fakeHeader(algo string) string {
	for _, a := range fakeAlgos {
		if a.name == algo {
			return a.header
		}
	}
	return ""
}

func fakeHasher(algo string) hash.Hash {
	for _, a := range fakeAlgos {
		if a.name == algo {
			return a.hasher()
		}
	}
	return nil
}

func fakeSum(algo string, data []byte) []byte {
	h := fakeHasher(algo)
	if h == nil {
		return nil
	}
	h.Write(data)
	return h.Sum(nil)
}

// verifyBody checks Content-MD5 and any x-amz-checksum-* header against
// data, returning the algorithm and raw checksum that were supplied.
func (f *Server) verifyBody(w http.ResponseWriter, r *http.Request, data []byte) (algo string, sum []byte, ok bool) {
	if v := r.Header.Get("Content-Md5"); v != "" {
		want, err := base64.StdEncoding.DecodeString(v)
		got := md5.Sum(data)
		if err != nil || !bytes.Equal(want, got[:]) {
			f.error(w, http.StatusBadRequest, "BadDigest",
				"The Content-MD5 you specified did not match what we received.")
			return "", nil, false
		}
	}

	for _, a := range fakeAlgos {
		v := r.Header.Get(a.header)
		if v == "" {
			continue
		}
		want, err := base64.StdEncoding.DecodeString(v)
		got := fakeSum(a.name, data)
		if err != nil || !bytes.Equal(want, got) {
			f.error(w, http.StatusBadRequest, "BadDigest",
				fmt.Sprintf("The %s you specified did not match the calculated checksum.", a.name))
			return "", nil, false
		}
		if algo != "" {
			f.error(w, http.StatusBadRequest, "InvalidRequest",
				"Expecting a single x-amz-checksum- header.")
			return "", nil, false
		}
		algo, sum = a.name, got
	}

	return algo, sum, true
}

func (f *Server) putObject(w http.ResponseWriter, r *http.Request, bucket, key string, act FaultAction) {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		f.error(w, http.StatusBadRequest, "IncompleteBody", err.Error())
		return
	}

	algo, sum, ok := f.verifyBody(w, r, data)
	if !ok {
		return
	}

	etag := md5.Sum(data)
	obj := &fakeObject{
		data:        data,
		etag:        hex.EncodeToString(etag[:]),
		algo:        algo,
		checksum:    sum,
		modified:    time.Now().UTC(),
		contentType: r.Header.Get("Content-Type"),
		headers:     objectHeaders(r.Header),
		meta:        userMetadata(r.Header),
	}

	f.mu.Lock()
	versionID := f.store(bucket, key, obj)
	f.mu.Unlock()

	if versionID != "" {
		w.Header().Set("X-Amz-Version-Id", versionID)
	}
	w.Header().Set("ETag", `"`+obj.etag+`"`)
	if algo != "" {
		reported := sum
		if act.CorruptChecksum {
			reported = corrupt(sum)
		}
		w.Header().Set("X-Amz-Checksum-"+strings.ToLower(algo),
			base64.StdEncoding.EncodeToString(reported))
	}
	w.WriteHeader(http.StatusOK)
}

func corrupt(b []byte) []byte {
	c := bytes.Clone(b)
	if len(c) == 0 {
		return []byte{0}
	}
	c[0] ^= 0xff
	return c
}

func (f *Server) createMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, key string) {
	io.Copy(io.Discard, r.Body)

	algo := strings.ToUpper(r.Header.Get("X-Amz-Checksum-Algorithm"))
	if algo != "" && fakeHasher(algo) == nil {
		f.error(w, http.StatusBadRequest, "InvalidRequest", "unknown checksum algorithm "+algo)
		return
	}

	f.mu.Lock()
	f.nextID++
	id := fmt.Sprintf("fake-upload-%06d", f.nextID)
	f.uploads[id] = &fakeUpload{
		bucket:      bucket,
		key:         key,
		algo:        algo,
		parts:       map[int32]*fakePart{},
		initiated:   time.Now().UTC(),
		contentType: r.Header.Get("Content-Type"),
		headers:     objectHeaders(r.Header),
		meta:        userMetadata(r.Header),
	}
	f.mu.Unlock()

	f.writeXML(w, struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		Bucket   string
		Key      string
		UploadId string
	}{Bucket: bucket, Key: key, UploadId: id})
}

func (f *Server) upload(w http.ResponseWriter, r *http.Request, bucket, key string) *fakeUpload {
	id := r.URL.Query().Get("uploadId")
	f.mu.Lock()
	up, ok := f.uploads[id]
	f.mu.Unlock()
	if !ok || up.bucket != bucket || up.key != key {
		f.error(w, http.StatusNotFound, "NoSuchUpload",
			"The specified multipart upload does not exist.")
		return nil
	}
	return up
}

func (f *Server) uploadPart(w http.ResponseWriter, r *http.Request, bucket, key string, partNumber int32) {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		f.error(w, http.StatusBadRequest, "IncompleteBody", err.Error())
		return
	}

	up := f.upload(w, r, bucket, key)
	if up == nil {
		return
	}

	if partNumber < 1 || partNumber > 10000 {
		f.error(w, http.StatusBadRequest, "InvalidArgument",
			"Part number must be an integer between 1 and 10000, inclusive")
		return
	}

	algo, sum, ok := f.verifyBody(w, r, data)
	if !ok {
		return
	}
	if up.algo != "" && algo != up.algo {
		f.error(w, http.StatusBadRequest, "InvalidRequest",
			fmt.Sprintf("The upload was created using a %s checksum, "+
				"this part was sent with %q.", up.algo, algo))
		return
	}

	etag := md5.Sum(data)
	part := &fakePart{
		number:   partNumber,
		data:     data,
		etag:     hex.EncodeToString(etag[:]),
		checksum: sum,
	}

	f.mu.Lock()
	up.parts[partNumber] = part
	f.mu.Unlock()

	w.Header().Set("ETag", `"`+part.etag+`"`)
	if algo != "" {
		w.Header().Set("X-Amz-Checksum-"+strings.ToLower(algo),
			base64.StdEncoding.EncodeToString(sum))
	}
	w.WriteHeader(http.StatusOK)
}

type completePart struct {
	PartNumber        int32
	ETag              string
	ChecksumCRC32     string
	ChecksumCRC32C    string
	ChecksumSHA1      string
	ChecksumSHA256    string
	ChecksumCRC64NVME string
}

func (p completePart) checksum(algo string) string {
	switch algo {
	case "CRC32":
		return p.ChecksumCRC32
	case "CRC32C":
		return p.ChecksumCRC32C
	case "SHA1":
		return p.ChecksumSHA1
	case "SHA256":
		return p.ChecksumSHA256
	case "CRC64NVME":
		return p.ChecksumCRC64NVME
	}
	return ""
}

func (f *Server) completeMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, key string, act FaultAction) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		f.error(w, http.StatusBadRequest, "IncompleteBody", err.Error())
		return
	}

	up := f.upload(w, r, bucket, key)
	if up == nil {
		return
	}

	var req struct {
		Parts []completePart `xml:"Part"`
	}
	if err := xml.Unmarshal(body, &req); err != nil {
		f.error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}
	if len(req.Parts) == 0 {
		f.error(w, http.StatusBadRequest, "MalformedXML",
			"You must specify at least one part")
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	var parts []*fakePart
	var last int32
	for i, cp := range req.Parts {
		if cp.PartNumber <= last {
			f.error(w, http.StatusBadRequest, "InvalidPartOrder",
				"The list of parts was not in ascending order.")
			return
		}
		last = cp.PartNumber

		p, ok := up.parts[cp.PartNumber]
		if !ok || strings.Trim(cp.ETag, `"`) != p.etag {
			f.error(w, http.StatusBadRequest, "InvalidPart",
				fmt.Sprintf("part %d could not be found or its ETag did not match", cp.PartNumber))
			return
		}

		if up.algo != "" {
			got, err := base64.StdEncoding.DecodeString(cp.checksum(up.algo))
			if err != nil || !bytes.Equal(got, p.checksum) {
				f.error(w, http.StatusBadRequest, "InvalidPart",
					fmt.Sprintf("part %d checksum did not match", cp.PartNumber))
				return
			}
		}

		isLast := i == len(req.Parts)-1
		if !isLast && f.MinPartSize > 0 && int64(len(p.data)) < f.MinPartSize {
			f.error(w, http.StatusBadRequest, "EntityTooSmall",
				fmt.Sprintf("part %d is %d bytes, smaller than the minimum %d",
					cp.PartNumber, len(p.data), f.MinPartSize))
			return
		}
		if !isLast && f.ExactPartSize > 0 && int64(len(p.data)) != f.ExactPartSize {
			f.error(w, http.StatusBadRequest, "InvalidPart",
				fmt.Sprintf("part %d is %d bytes, parts before the last must be %d",
					cp.PartNumber, len(p.data), f.ExactPartSize))
			return
		}

		parts = append(parts, p)
	}

	var data []byte
	md5s := md5.New()
	var sums []byte
	for _, p := range parts {
		data = append(data, p.data...)
		b, _ := hex.DecodeString(p.etag)
		md5s.Write(b)
		sums = append(sums, p.checksum...)
	}

	obj := &fakeObject{
		data:        data,
		etag:        fmt.Sprintf("%s-%d", hex.EncodeToString(md5s.Sum(nil)), len(parts)),
		algo:        up.algo,
		parts:       parts,
		modified:    time.Now().UTC(),
		contentType: up.contentType,
		headers:     up.headers,
		meta:        up.meta,
	}
	if up.algo != "" {
		// S3 composes most algorithms as a checksum of the part
		// checksums; a full-object algorithm is composable, so the
		// stored checksum is over the object itself
		if fakeFullObject(up.algo) {
			obj.checksum = fakeSum(up.algo, data)
		} else {
			obj.checksum = fakeSum(up.algo, sums)
		}
	}

	// A full-object checksum on the Complete request is optional, as it
	// is on S3, but a wrong one is BadDigest rather than something the
	// server quietly overwrites with its own answer.
	if up.algo != "" && fakeFullObject(up.algo) {
		if hdr := r.Header.Get(fakeHeader(up.algo)); hdr != "" {
			claimed, err := base64.StdEncoding.DecodeString(hdr)
			if err != nil || !bytes.Equal(claimed, obj.checksum) {
				f.error(w, http.StatusBadRequest, "BadDigest",
					"the full-object checksum did not match the object")
				return
			}
		}
	}

	if id := f.store(bucket, key, obj); id != "" {
		w.Header().Set("X-Amz-Version-Id", id)
	}
	delete(f.uploads, r.URL.Query().Get("uploadId"))

	type result struct {
		XMLName           xml.Name `xml:"CompleteMultipartUploadResult"`
		Location          string
		Bucket            string
		Key               string
		ETag              string
		ChecksumCRC32     string `xml:",omitempty"`
		ChecksumCRC32C    string `xml:",omitempty"`
		ChecksumSHA1      string `xml:",omitempty"`
		ChecksumSHA256    string `xml:",omitempty"`
		ChecksumCRC64NVME string `xml:",omitempty"`
	}
	res := result{
		Location: f.srv.URL + "/" + bucket + "/" + key,
		Bucket:   bucket,
		Key:      key,
		ETag:     `"` + obj.etag + `"`,
	}
	if up.algo != "" {
		sum := obj.checksum
		if act.CorruptChecksum {
			sum = corrupt(sum)
		}
		v := fmt.Sprintf("%s-%d", base64.StdEncoding.EncodeToString(sum), len(parts))
		switch up.algo {
		case "CRC32":
			res.ChecksumCRC32 = v
		case "CRC32C":
			res.ChecksumCRC32C = v
		case "SHA1":
			res.ChecksumSHA1 = v
		case "SHA256":
			res.ChecksumSHA256 = v
		case "CRC64NVME":
			res.ChecksumCRC64NVME = v
		}
	}

	// writeXML takes no lock, so it is safe to call with f.mu held
	f.writeXML(w, res)
}

func (f *Server) abortMultipartUpload(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("uploadId")
	f.mu.Lock()
	_, ok := f.uploads[id]
	delete(f.uploads, id)
	f.mu.Unlock()
	if !ok {
		f.error(w, http.StatusNotFound, "NoSuchUpload",
			"The specified multipart upload does not exist.")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type xmlChecksum struct {
	ChecksumCRC32     string `xml:",omitempty"`
	ChecksumCRC32C    string `xml:",omitempty"`
	ChecksumSHA1      string `xml:",omitempty"`
	ChecksumSHA256    string `xml:",omitempty"`
	ChecksumCRC64NVME string `xml:",omitempty"`
}

func newXMLChecksum(algo, v string) *xmlChecksum {
	c := &xmlChecksum{}
	switch algo {
	case "CRC32":
		c.ChecksumCRC32 = v
	case "CRC32C":
		c.ChecksumCRC32C = v
	case "SHA1":
		c.ChecksumSHA1 = v
	case "SHA256":
		c.ChecksumSHA256 = v
	case "CRC64NVME":
		c.ChecksumCRC64NVME = v
	default:
		return nil
	}
	return c
}

func (f *Server) getObjectAttributes(w http.ResponseWriter, r *http.Request, bucket, key string, act FaultAction) {
	f.mu.Lock()
	obj, ok := f.buckets[bucket][key]
	f.mu.Unlock()
	if !ok {
		f.error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}

	want := map[string]bool{}
	for _, v := range r.Header.Values("X-Amz-Object-Attributes") {
		for _, a := range strings.Split(v, ",") {
			want[strings.TrimSpace(a)] = true
		}
	}

	maxParts := 1000
	if v := r.Header.Get("X-Amz-Max-Parts"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxParts = n
		}
	}
	marker := 0
	if v := r.Header.Get("X-Amz-Part-Number-Marker"); v != "" {
		marker, _ = strconv.Atoi(v)
	}

	type xmlPart struct {
		PartNumber int32
		Size       int64
		xmlChecksum
	}
	type xmlParts struct {
		TotalPartsCount      int
		PartNumberMarker     int
		NextPartNumberMarker int
		MaxParts             int
		IsTruncated          bool
		Parts                []xmlPart `xml:"Part"`
	}
	type response struct {
		XMLName     xml.Name `xml:"GetObjectAttributesResponse"`
		ETag        string   `xml:",omitempty"`
		Checksum    *xmlChecksum
		ObjectParts *xmlParts
		ObjectSize  *int64 `xml:",omitempty"`
	}

	var res response

	if want["ETag"] {
		res.ETag = obj.etag
	}

	if want["Checksum"] && obj.algo != "" && !act.OmitChecksum {
		sum := obj.checksum
		if act.CorruptChecksum {
			sum = corrupt(sum)
		}
		v := base64.StdEncoding.EncodeToString(sum)
		if len(obj.parts) > 0 && f.CompositeSuffix {
			v = fmt.Sprintf("%s-%d", v, len(obj.parts))
		}
		res.Checksum = newXMLChecksum(obj.algo, v)
	}

	if want["ObjectParts"] && len(obj.parts) > 0 {
		op := &xmlParts{
			TotalPartsCount:  len(obj.parts),
			PartNumberMarker: marker,
			MaxParts:         maxParts,
		}
		for _, p := range obj.parts {
			if int(p.number) <= marker {
				continue
			}
			if len(op.Parts) == maxParts {
				op.IsTruncated = true
				break
			}
			xp := xmlPart{PartNumber: p.number, Size: int64(len(p.data))}
			if c := newXMLChecksum(obj.algo, base64.StdEncoding.EncodeToString(p.checksum)); c != nil {
				xp.xmlChecksum = *c
			}
			op.Parts = append(op.Parts, xp)
			op.NextPartNumberMarker = int(p.number)
		}
		res.ObjectParts = op
	}

	// like MinIO, omit ObjectSize when it is zero
	if want["ObjectSize"] && (len(obj.data) > 0 || act.CorruptSize) {
		size := int64(len(obj.data))
		if act.CorruptSize {
			size++
		}
		res.ObjectSize = &size
	}

	w.Header().Set("Last-Modified", obj.modified.Format(http.TimeFormat))
	f.writeXML(w, res)
}

func (f *Server) listObjectsV2(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	after := q.Get("continuation-token")
	if after == "" {
		after = q.Get("start-after")
	}
	maxKeys := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			maxKeys = n
		}
	}

	if q.Get("delimiter") != "" {
		// the fake does not group keys, and must not pretend to
		f.error(w, http.StatusNotImplemented, "NotImplemented", "the fake does not support delimiter")
		return
	}
	encode := q.Get("encoding-type") == "url" && !f.IgnoreEncodingType
	enc := func(s string) string {
		if encode {
			return url.QueryEscape(s)
		}
		return s
	}

	type content struct {
		Key          string
		LastModified string
		ETag         string
		Size         int64
		StorageClass string
	}
	type result struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		Name                  string
		Prefix                string
		KeyCount              int
		MaxKeys               int
		EncodingType          string `xml:",omitempty"`
		IsTruncated           bool
		NextContinuationToken string    `xml:",omitempty"`
		Contents              []content `xml:"Contents"`
	}

	res := result{Name: bucket, Prefix: enc(prefix), MaxKeys: maxKeys}
	if encode {
		res.EncodingType = "url"
	}
	var raw []string // the page's keys, unencoded

	f.mu.Lock()
	var keys []string
	for k := range f.buckets[bucket] {
		if strings.HasPrefix(k, prefix) && k > after {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		if len(res.Contents) == maxKeys {
			res.IsTruncated = true
			// the token is the last key, unencoded, since the
			// client hands it back as given
			res.NextContinuationToken = raw[len(raw)-1]
			break
		}
		o := f.buckets[bucket][k]
		raw = append(raw, k)
		res.Contents = append(res.Contents, content{
			Key:          enc(k),
			LastModified: o.modified.Format("2006-01-02T15:04:05.000Z"),
			ETag:         `"` + o.etag + `"`,
			Size:         int64(len(o.data)),
			StorageClass: "STANDARD",
		})
	}
	f.mu.Unlock()

	if f.ListOutOfOrder {
		slices.Reverse(res.Contents)
	}
	res.KeyCount = len(res.Contents)
	f.writeXML(w, res)
}

// listObjectVersions answers ListObjectVersions.  Entries are ordered by key,
// and within a key newest first, with versions and delete markers
// interleaved in that order as S3 returns them.  An unversioned bucket
// reports each current object as its only version, with the id "null".
func (f *Server) listObjectVersions(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	keyMarker := q.Get("key-marker")
	versionMarker := q.Get("version-id-marker")
	maxKeys := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n < maxKeys {
			maxKeys = n
		}
	}
	if q.Has("delimiter") {
		f.error(w, http.StatusNotImplemented, "NotImplemented",
			"fake S3 does not implement ListObjectVersions with a delimiter")
		return
	}

	// entry is a Version or a DeleteMarker; the XMLName set on each value
	// picks the element name, which keeps the two kinds interleaved
	type entry struct {
		XMLName      xml.Name
		Key          string
		VersionId    string
		IsLatest     bool
		LastModified string
		ETag         string `xml:",omitempty"`
		Size         *int64 `xml:",omitempty"`
		StorageClass string `xml:",omitempty"`
	}
	type result struct {
		XMLName             xml.Name `xml:"ListVersionsResult"`
		Name                string
		Prefix              string
		KeyMarker           string
		VersionIdMarker     string
		NextKeyMarker       string `xml:",omitempty"`
		NextVersionIdMarker string `xml:",omitempty"`
		MaxKeys             int
		IsTruncated         bool
		Entries             []entry
	}

	res := result{
		Name: bucket, Prefix: prefix, MaxKeys: maxKeys,
		KeyMarker: keyMarker, VersionIdMarker: versionMarker,
	}

	f.mu.Lock()
	keySet := map[string]bool{}
	for k := range f.buckets[bucket] {
		keySet[k] = true
	}
	for k := range f.history[bucket] {
		keySet[k] = true
	}
	var keys []string
	for k := range keySet {
		if strings.HasPrefix(k, prefix) && k >= keyMarker {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	// skipping is true until the marker has been passed: with no version
	// marker the whole of the marker key was returned already, and with
	// one, everything up to and including that version was
	skipping := keyMarker != ""
	var last *entry
outer:
	for _, k := range keys {
		for i, v := range f.versionsOf(bucket, k) {
			if skipping {
				if k == keyMarker {
					if versionMarker == "" || v.id != versionMarker {
						continue
					}
					skipping = false
					continue
				}
				skipping = false
			}
			if len(res.Entries) == maxKeys {
				res.IsTruncated = true
				res.NextKeyMarker = last.Key
				res.NextVersionIdMarker = last.VersionId
				break outer
			}
			e := entry{
				XMLName:      xml.Name{Local: "Version"},
				Key:          k,
				VersionId:    v.id,
				IsLatest:     i == 0,
				LastModified: v.modified.Format(time.RFC3339),
			}
			if v.obj == nil {
				e.XMLName.Local = "DeleteMarker"
			} else {
				size := int64(len(v.obj.data))
				e.ETag = `"` + v.obj.etag + `"`
				e.Size = &size
				e.StorageClass = "STANDARD"
			}
			res.Entries = append(res.Entries, e)
			last = &res.Entries[len(res.Entries)-1]
		}
	}
	f.mu.Unlock()

	f.writeXML(w, res)
}

func (f *Server) listMultipartUploads(w http.ResponseWriter, r *http.Request, bucket string) {
	prefix := r.URL.Query().Get("prefix")

	type upload struct {
		Key       string
		UploadId  string
		Initiated string
	}
	type result struct {
		XMLName     xml.Name `xml:"ListMultipartUploadsResult"`
		Bucket      string
		IsTruncated bool
		Uploads     []upload `xml:"Upload"`
	}

	res := result{Bucket: bucket}

	f.mu.Lock()
	var ids []string
	for id, up := range f.uploads {
		if up.bucket == bucket && strings.HasPrefix(up.key, prefix) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		up := f.uploads[id]
		res.Uploads = append(res.Uploads, upload{
			Key:       up.key,
			UploadId:  id,
			Initiated: up.initiated.Format(time.RFC3339),
		})
	}
	f.mu.Unlock()

	f.writeXML(w, res)
}

// ListPartsPage is the most parts one ListParts response lists, whatever
// max-parts asks for, so that tests can make a short upload paginate.
var ListPartsPage = 1000

func (f *Server) listParts(w http.ResponseWriter, r *http.Request, bucket, key string) {
	up := f.upload(w, r, bucket, key)
	if up == nil {
		return
	}
	q := r.URL.Query()
	limit := ListPartsPage
	if n, err := strconv.Atoi(q.Get("max-parts")); err == nil && n > 0 && n < limit {
		limit = n
	}
	marker, _ := strconv.Atoi(q.Get("part-number-marker"))

	type part struct {
		PartNumber int32
		ETag       string
		Size       int64
		xmlChecksum
	}
	type result struct {
		XMLName              xml.Name `xml:"ListPartsResult"`
		Bucket               string
		Key                  string
		UploadId             string
		PartNumberMarker     int
		NextPartNumberMarker int
		MaxParts             int
		IsTruncated          bool
		Parts                []part `xml:"Part"`
	}
	res := result{Bucket: bucket, Key: key, UploadId: q.Get("uploadId"), PartNumberMarker: marker, MaxParts: limit}

	f.mu.Lock()
	var numbers []int
	for n := range up.parts {
		if int(n) > marker {
			numbers = append(numbers, int(n))
		}
	}
	sort.Ints(numbers)
	for i, n := range numbers {
		if i == limit {
			res.IsTruncated = true
			break
		}
		p := up.parts[int32(n)]
		lp := part{PartNumber: p.number, ETag: `"` + p.etag + `"`, Size: int64(len(p.data))}
		if c := newXMLChecksum(up.algo, base64.StdEncoding.EncodeToString(p.checksum)); c != nil && len(p.checksum) > 0 {
			lp.xmlChecksum = *c
		}
		res.Parts = append(res.Parts, lp)
		res.NextPartNumberMarker = n
	}
	f.mu.Unlock()

	f.writeXML(w, res)
}

func (f *Server) getObject(w http.ResponseWriter, r *http.Request, bucket, key string, head bool, act FaultAction) {
	f.mu.Lock()
	obj, ok := f.buckets[bucket][key]
	f.mu.Unlock()
	if !ok {
		if head {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		f.error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}

	if im := r.Header.Get("If-Match"); im != "" && strings.Trim(im, `"`) != obj.etag {
		f.error(w, http.StatusPreconditionFailed, "PreconditionFailed",
			"At least one of the pre-conditions you specified did not hold")
		return
	}

	size := int64(len(obj.data))
	start, end := int64(0), size-1
	status := http.StatusOK

	if rng := r.Header.Get("Range"); rng != "" {
		s, e, ok := parseRange(rng, size)
		if !ok {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
			f.error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange",
				"The requested range is not satisfiable")
			return
		}
		start, end = s, e
		status = http.StatusPartialContent
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
	}

	body := obj.data[start : end+1]
	if size == 0 {
		body = nil
	}

	ct := obj.contentType
	if ct == "" {
		ct = "binary/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	for k, v := range obj.headers {
		if k == taggingHeader {
			if q, _ := url.ParseQuery(v[0]); len(q) > 0 && !f.GetNoTagCount {
				w.Header().Set("X-Amz-Tagging-Count", strconv.Itoa(len(q)))
			}
			continue
		}
		w.Header()[k] = v
	}
	missing := 0
	for k, v := range obj.meta {
		if strings.ContainsFunc(v, unicode.IsControl) {
			missing++ // not something a header can hold
			continue
		}
		w.Header().Set("X-Amz-Meta-"+k, v)
	}
	if missing > 0 {
		w.Header().Set("X-Amz-Missing-Meta", strconv.Itoa(missing))
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("ETag", `"`+obj.etag+`"`)
	w.Header().Set("Last-Modified", obj.modified.Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	if id := f.currentVersionID(bucket, key); id != "" && (head || !f.GetNoVersionID) {
		w.Header().Set("X-Amz-Version-Id", id)
	}
	// S3 reports the additional checksum only when asked, and not for an
	// arbitrary range, which it does not cover
	if obj.algo != "" && r.Header.Get("Range") == "" &&
		strings.EqualFold(r.Header.Get("X-Amz-Checksum-Mode"), "ENABLED") {
		sum := obj.checksum
		if act.CorruptChecksum {
			sum = corrupt(sum)
		}
		v := base64.StdEncoding.EncodeToString(sum)
		typ := "FULL_OBJECT"
		if len(obj.parts) > 0 && !fakeFullObject(obj.algo) {
			if !f.GetChecksumNoSuffix {
				v = fmt.Sprintf("%s-%d", v, len(obj.parts))
			}
			typ = "COMPOSITE"
		}
		w.Header().Set(fakeHeader(obj.algo), v)
		if !f.GetChecksumNoType {
			w.Header().Set("X-Amz-Checksum-Type", typ)
		}
	}
	w.WriteHeader(status)
	if !head {
		if act.TruncateBody > 0 && act.TruncateBody < int64(len(body)) {
			// fewer bytes than Content-Length: net/http closes the
			// connection and the client sees an unexpected EOF
			w.Write(body[:act.TruncateBody])
			return
		}
		w.Write(body)
	}
}

// currentVersionID returns the version id of a key's current version in a
// versioned bucket, or "".
func (f *Server) currentVersionID(bucket, key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.versioned[bucket] {
		return ""
	}
	h := f.history[bucket][key]
	if len(h) == 0 {
		return ""
	}
	return h[len(h)-1].id
}

// parseRange parses a single "bytes=" range against an object of size bytes,
// returning inclusive start and end offsets.
func parseRange(rng string, size int64) (int64, int64, bool) {
	spec, ok := strings.CutPrefix(rng, "bytes=")
	if !ok || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	a, b, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false
	}

	if a == "" {
		n, err := strconv.ParseInt(b, 10, 64)
		if err != nil || n <= 0 || size == 0 {
			return 0, 0, false
		}
		if n > size {
			n = size
		}
		return size - n, size - 1, true
	}

	start, err := strconv.ParseInt(a, 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, false
	}
	end := size - 1
	if b != "" {
		e, err := strconv.ParseInt(b, 10, 64)
		if err != nil || e < start {
			return 0, 0, false
		}
		if e < end {
			end = e
		}
	}
	return start, end, true
}
