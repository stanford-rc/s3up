//go:build integration

package main

// With -tags integration the tests run against a real S3 server, either one
// started here or an existing endpoint.
//
// To start a throwaway single-node MinIO for the run:
//
//	S3UP_TEST_MINIO       path to a minio server binary
//
// It listens on an ephemeral loopback port with a temporary data directory,
// both removed when the tests end.  MINIO_MIN_PART_SIZE is set to 5MiB
// unless already set, so that Elm's MinIO build, whose default minimum part
// is 5GiB, accepts the test uploads; stock MinIO ignores the variable.
//
// To use an existing endpoint instead:
//
//	S3UP_TEST_ENDPOINT    endpoint URL, e.g. http://127.0.0.1:9000
//	S3UP_TEST_BUCKET      an existing bucket the credentials can write to
//	AWS_ACCESS_KEY_ID     credentials for the bucket
//	AWS_SECRET_ACCESS_KEY
//	AWS_REGION            optional, defaults to us-east-1
//	S3UP_TEST_ENDPOINTS   optional, every node of the cluster behind
//	                      S3UP_TEST_ENDPOINT, separated by commas; the tests
//	                      in adopt_server_test.go spread requests over them
//
// Each test writes under s3up-test/<unique>/ and removes what it wrote.

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	testMinioUser     = "s3uptestadmin"
	testMinioPassword = "s3uptestadmin"
	testMinioBucket   = "s3up-test"
)

func TestMain(m *testing.M) {
	os.Exit(integrationMain(m))
}

func integrationMain(m *testing.M) int {
	if bin := os.Getenv("S3UP_TEST_MINIO"); bin != "" && os.Getenv("S3UP_TEST_ENDPOINT") == "" {
		stop, err := startMinio(bin)
		if err != nil {
			fmt.Fprintf(os.Stderr, "starting minio: %s\n", err)
			return 1
		}
		defer stop()
	}

	realBackend = func(t testing.TB) *testS3 {
		t.Helper()
		e := &testS3{
			Endpoint:  os.Getenv("S3UP_TEST_ENDPOINT"),
			Bucket:    os.Getenv("S3UP_TEST_BUCKET"),
			AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"),
			SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
			Region:    os.Getenv("AWS_REGION"),
			PartSize:  MinPartSize,
		}
		if e.Region == "" {
			e.Region = "us-east-1"
		}
		if e.Endpoint == "" || e.Bucket == "" || e.AccessKey == "" || e.SecretKey == "" {
			// fail rather than skip, so that a misconfigured CI job
			// cannot pass by running nothing
			t.Fatal("integration build needs S3UP_TEST_MINIO, or S3UP_TEST_ENDPOINT, " +
				"S3UP_TEST_BUCKET, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
		}
		return e
	}

	return m.Run()
}

// startMinio launches bin, waits until it can serve S3, creates the test
// bucket, and exports the S3UP_TEST_* and AWS_* variables for it.
func startMinio(bin string) (stop func(), err error) {
	dir, err := os.MkdirTemp("", "s3up-minio-*")
	if err != nil {
		return nil, err
	}

	data := filepath.Join(dir, "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		os.RemoveAll(dir)
		return nil, err
	}

	addr, err := freeAddr()
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	consoleAddr, err := freeAddr()
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}

	logPath := filepath.Join(dir, "minio.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}

	cmd := exec.Command(bin, "server", data, "--address", addr, "--console-address", consoleAddr)
	cmd.Env = append(os.Environ(),
		"MINIO_ROOT_USER="+testMinioUser,
		"MINIO_ROOT_PASSWORD="+testMinioPassword,
		"MINIO_UPDATE=off",
	)
	if os.Getenv("MINIO_MIN_PART_SIZE") == "" {
		cmd.Env = append(cmd.Env, "MINIO_MIN_PART_SIZE=5MiB")
	}
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		logFile.Close()
		os.RemoveAll(dir)
		return nil, err
	}
	logFile.Close()

	stop = func() {
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			cmd.Process.Kill()
			<-done
		}
		os.RemoveAll(dir)
	}

	// wait on /minio/health/ready: the liveness check answers before the
	// server can serve S3
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for {
		rsp, err := client.Get("http://" + addr + "/minio/health/ready")
		if err == nil {
			rsp.Body.Close()
			if rsp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			log, _ := os.ReadFile(logPath)
			stop()
			return nil, fmt.Errorf("not ready within 30s:\n%s", log)
		}
		time.Sleep(100 * time.Millisecond)
	}

	endpoint := "http://" + addr
	s3c := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(testMinioUser, testMinioPassword, ""),
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	if _, err := s3c.CreateBucket(context.Background(), &s3.CreateBucketInput{
		Bucket: aws.String(testMinioBucket),
	}); err != nil {
		stop()
		return nil, fmt.Errorf("creating bucket: %w", err)
	}

	os.Setenv("S3UP_TEST_ENDPOINT", endpoint)
	os.Setenv("S3UP_TEST_BUCKET", testMinioBucket)
	os.Setenv("AWS_ACCESS_KEY_ID", testMinioUser)
	os.Setenv("AWS_SECRET_ACCESS_KEY", testMinioPassword)
	os.Setenv("AWS_REGION", "us-east-1")

	fmt.Fprintf(os.Stderr, "s3up tests: minio %s at %s (log %s)\n", bin, endpoint, logPath)

	return stop, nil
}

func freeAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}
