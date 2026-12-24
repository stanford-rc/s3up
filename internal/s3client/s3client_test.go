package s3client

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/s3fake"
)

const testConfig = `[default]
region = us-east-1
endpoint_url = https://default.example

[profile plain]
region = us-east-1
endpoint_url = https://plain.example

[profile svc]
region = us-east-1
endpoint_url = https://general.example
services = svc-endpoints

[services svc-endpoints]
s3 =
  endpoint_url = https://s3-only.example

[profile none]
region = us-east-1
`

func writeConfig(t *testing.T, body string) {
	t.Helper()
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config")
	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", cfg)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_PROFILE", "")
	// never consulted
	t.Setenv("AWS_ENDPOINT_URL", "https://env.example")
	t.Setenv("AWS_ENDPOINT_URL_S3", "https://env-s3.example")
}

func TestProfileEndpoint(t *testing.T) {
	writeConfig(t, testConfig)
	ctx := context.Background()
	for profile, want := range map[string]string{
		"":      "https://default.example",
		"plain": "https://plain.example",
		"svc":   "https://s3-only.example",
		"none":  "",
	} {
		got, err := ProfileEndpoint(ctx, profile)
		if err != nil || got != want {
			t.Errorf("profile %q: %q, %v; want %q", profile, got, err, want)
		}
	}

	if _, err := ProfileEndpoint(ctx, "nosuch"); err == nil {
		t.Error("a named profile that does not exist is not an error")
	}

	t.Setenv("AWS_PROFILE", "plain")
	if got, _ := ProfileEndpoint(ctx, ""); got != "https://plain.example" {
		t.Errorf("AWS_PROFILE ignored: %q", got)
	}
	t.Setenv("AWS_PROFILE", "nosuch")
	if _, err := ProfileEndpoint(ctx, ""); err == nil {
		t.Error("AWS_PROFILE naming a missing profile is not an error")
	}
}

func TestProfileEndpointNoDefault(t *testing.T) {
	writeConfig(t, "[profile other]\nregion = us-east-1\n")
	got, err := ProfileEndpoint(context.Background(), "")
	if err != nil || got != "" {
		t.Errorf("no default profile: %q, %v", got, err)
	}
}

func TestEndpointOverridesEnvironment(t *testing.T) {
	f := s3fake.New(t, "b")
	f.PutRaw("b", "k", []byte("x"))
	writeConfig(t, "[default]\nregion = us-east-1\nendpoint_url = https://default.example\n")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")

	pool, err := New(context.Background(), Config{PathStyle: true, Endpoint: f.URL(), Share: true, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	client := pool.Get()
	defer pool.Put(client)
	if _, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String("b"), Key: aws.String("k"),
	}); err != nil {
		t.Fatalf("the client did not reach the endpoint it was given: %v", err)
	}
	if n := len(f.Calls(s3fake.OpHeadObject)); n != 1 {
		t.Errorf("%d HEADs reached the fake", n)
	}
}
