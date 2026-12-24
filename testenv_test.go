package main

// Test backends.
//
// By default tests run against the in-process fake in s3fake_test.go.  Built
// with -tags integration, they run against a real S3 endpoint described by
// the environment instead (see testenv_integration_test.go), each test under
// its own unique key prefix that is removed when the test ends.  Tests that
// need fault injection call requireFake and are skipped on a real backend.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stanford-rc/s3up/internal/s3client"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

type testS3 struct {
	// Fake is nil when running against a real backend
	Fake *s3fake.Server

	Endpoint  string
	Bucket    string
	Prefix    string
	AccessKey string
	SecretKey string
	Region    string

	// PartSize is the smallest part size the backend accepts: small on
	// the fake, so tests are fast, and 5MiB on a real server
	PartSize int64

	Client *s3.Client
}

// realBackend is set by testenv_integration_test.go when built with
// -tags integration.
var realBackend func(t testing.TB) *testS3

var prefixSeq atomic.Int64

var unsafePrefixChars = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// newTestS3 returns the backend for a test.
func newTestS3(t testing.TB) *testS3 {
	t.Helper()

	var e *testS3
	if realBackend != nil {
		e = realBackend(t)
	} else {
		const bucket = "s3up-test"
		f := s3fake.New(t, bucket)
		e = &testS3{
			Fake:      f,
			Endpoint:  f.URL(),
			Bucket:    bucket,
			AccessKey: "fake-access-key",
			SecretKey: "fake-secret-key",
			Region:    "us-east-1",
			PartSize:  64 * 1024,
		}
		f.MinPartSize = e.PartSize
	}

	name := unsafePrefixChars.ReplaceAllString(t.Name(), "_")
	e.Prefix = fmt.Sprintf("s3up-test/%d-%d-%s/",
		time.Now().UnixNano(), prefixSeq.Add(1), name)

	e.Client = s3.NewFromConfig(e.awsConfig(), e.clientOptions)

	if e.Fake == nil {
		t.Cleanup(func() { e.cleanup(t) })
	}

	return e
}

// requireFake skips the test unless it is running against the fake.
func (e *testS3) requireFake(t testing.TB) *s3fake.Server {
	t.Helper()
	if e.Fake == nil {
		t.Skip("needs the fake S3 backend (fault injection or internal state)")
	}
	return e.Fake
}

func (e *testS3) awsConfig() aws.Config {
	return aws.Config{
		Region: e.Region,
		Credentials: credentials.NewStaticCredentialsProvider(
			e.AccessKey, e.SecretKey, ""),
	}
}

func (e *testS3) clientOptions(o *s3.Options) {
	o.BaseEndpoint = aws.String(e.Endpoint)
	o.UsePathStyle = true
}

// Key returns name under this test's prefix.
func (e *testS3) Key(name string) string {
	return e.Prefix + name
}

// Options returns Options equivalent to processFlags' defaults, connected to
// this backend, with PartSize set to the backend's minimum.  Callers may
// adjust the result before use.
func (e *testS3) Options(t testing.TB) *Options {
	t.Helper()
	opts := &Options{
		ChecksumAlgorithm: ChecksumAlgorithmSHA256,
		ConcurrentObjects: 1,
		ConcurrentParts:   1,
		CopySize:          DefaultCopyBufSize,
		PartSize:          e.PartSize,
		MaxPartID:         DefaultMaxPartID,
		UseTempDir:        t.TempDir(),
		bucket:            e.Bucket,
	}
	opts.s3 = s3client.NewPool(true, e.awsConfig(), e.clientOptions)
	return opts
}

// SetEnv points an in-process run() at this backend through the standard AWS
// environment variables, isolated from any configuration in $HOME.
func (e *testS3) SetEnv(t testing.TB) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("AWS_ENDPOINT_URL_S3", e.Endpoint)
	t.Setenv("AWS_ENDPOINT_URL", e.Endpoint)
	t.Setenv("AWS_ACCESS_KEY_ID", e.AccessKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", e.SecretKey)
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_REGION", e.Region)
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

// Get returns an object's body, failing the test if it cannot be read.
func (e *testS3) Get(t testing.TB, key string) []byte {
	t.Helper()
	out, err := e.Client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(e.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		t.Fatalf("GetObject %s: %v", key, err)
	}
	defer out.Body.Close()
	b, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatalf("GetObject %s: reading body: %v", key, err)
	}
	return b
}

// Exists reports whether key exists.
func (e *testS3) Exists(t testing.TB, key string) bool {
	t.Helper()
	_, err := e.Client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String(e.Bucket),
		Key:    aws.String(key),
	})
	if err == nil {
		return true
	}
	var nf *types.NotFound
	var nsk *types.NoSuchKey
	if errors.As(err, &nf) || errors.As(err, &nsk) {
		return false
	}
	t.Fatalf("HeadObject %s: %v", key, err)
	return false
}

// List returns the keys under this test's prefix.
func (e *testS3) List(t testing.TB) []string {
	t.Helper()
	var keys []string
	p := s3.NewListObjectsV2Paginator(e.Client, &s3.ListObjectsV2Input{
		Bucket: aws.String(e.Bucket),
		Prefix: aws.String(e.Prefix),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(context.Background())
		if err != nil {
			t.Fatalf("ListObjectsV2: %v", err)
		}
		for _, o := range page.Contents {
			keys = append(keys, *o.Key)
		}
	}
	return keys
}

// PendingUploads returns the incomplete multi-part uploads under this test's
// prefix.
func (e *testS3) PendingUploads(t testing.TB) []types.MultipartUpload {
	t.Helper()
	out, err := e.Client.ListMultipartUploads(context.Background(), &s3.ListMultipartUploadsInput{
		Bucket: aws.String(e.Bucket),
		Prefix: aws.String(e.Prefix),
	})
	if err != nil {
		t.Fatalf("ListMultipartUploads: %v", err)
	}
	return out.Uploads
}

// cleanup removes everything under this test's prefix on a real backend.
func (e *testS3) cleanup(t testing.TB) {
	ctx := context.Background()
	for _, up := range e.PendingUploads(t) {
		e.Client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
			Bucket:   aws.String(e.Bucket),
			Key:      up.Key,
			UploadId: up.UploadId,
		})
	}
	for _, k := range e.List(t) {
		if !strings.HasPrefix(k, e.Prefix) {
			continue
		}
		e.Client.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: aws.String(e.Bucket),
			Key:    aws.String(k),
		})
	}
}

// testData returns n deterministic pseudo-random bytes for seed.
func testData(n int, seed uint64) []byte {
	b := make([]byte, n)
	x := seed*0x9E3779B97F4A7C15 + 1
	for i := range b {
		// xorshift64
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		b[i] = byte(x)
	}
	return b
}

// writeFile writes data to name under dir, creating parent directories.
func writeFile(t testing.TB, dir, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// cliResult is the outcome of an in-process run().
type cliResult struct {
	Code   int
	Stdout string
	Stderr string
}

// runCLI runs s3up in-process against e with args and stdin.  It must not
// be used from parallel tests: run() sets the global log output, and the
// environment is process-wide.
func runCLI(t testing.TB, e *testS3, stdin []byte, args ...string) cliResult {
	t.Helper()
	return runCLIContext(t, context.Background(), e, stdin, args...)
}

func runCLIContext(t testing.TB, ctx context.Context, e *testS3, stdin []byte, args ...string) cliResult {
	t.Helper()
	if e != nil {
		e.SetEnv(t)
	}
	var stdout, stderr bytes.Buffer
	code := run(ctx, context.Background(), args, bytes.NewReader(stdin), &stdout, &stderr)
	return cliResult{Code: code, Stdout: stdout.String(), Stderr: stderr.String()}
}
