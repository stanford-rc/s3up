// Package s3client builds the *s3.Client that s3up talks to an endpoint
// with.  It is the one place that turns a named profile into a working
// client, so a tool that preflights a run proves the same credentials,
// endpoint and retry behaviour the run itself will use rather than
// something close to them.
package s3client

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/stanford-rc/s3up/internal/version"
)

// Config describes how to reach an S3 endpoint.  The zero value loads the
// default profile, addresses buckets by virtual host, allocates a client per
// caller, and leaves the retry behaviour at the SDK's own defaults.
type Config struct {
	// Profile names a profile in the shared AWS configuration.  Empty
	// means the default profile, or the AWS_* environment.
	Profile string

	// PathStyle addresses buckets as <endpoint>/<bucket> rather than
	// <bucket>.<endpoint>.
	PathStyle bool

	// Share returns one client to every caller.  See NewPool.
	Share bool

	// MaxAttempts bounds the attempts per request, counting the first
	// try.  Zero leaves the SDK default in place.
	MaxAttempts int

	// MaxBackoff caps the wait between attempts.  Zero leaves the SDK
	// default in place.
	MaxBackoff time.Duration

	// Endpoint, if not empty, is the endpoint URL every client uses,
	// whatever the profile or the AWS_ENDPOINT_URL* environment says.  A
	// tool that reads from one endpoint and writes to another sets it on
	// the reading side, so that an environment variable meant for one
	// side cannot point both at the same server.
	Endpoint string

	// Program names the tool in the User-Agent header, as
	// "<Program>/<version>" after the SDK's own tokens, which already
	// carry the SDK and S3 client versions.  Server audit logs then say
	// which tool, at which build, made a request.  Empty adds nothing.
	Program string
}

// New loads the shared AWS configuration for c.Profile and returns a Pool of
// clients configured the way s3up needs them.
func New(ctx context.Context, c Config) (*Pool, error) {
	cfg, err := config.LoadDefaultConfig(
		ctx, config.WithSharedConfigProfile(c.Profile))
	if err != nil {
		return nil, err
	}

	return NewPool(c.Share, cfg, c.ClientOptions()), nil
}

// ProfileEndpoint returns the endpoint URL a profile in the shared AWS
// configuration names for S3: its services section's s3 endpoint_url if it
// has one, otherwise its own endpoint_url.  It returns "" when the profile
// names none.  Like LoadDefaultConfig it honours AWS_PROFILE,
// AWS_CONFIG_FILE and AWS_SHARED_CREDENTIALS_FILE, but it never consults
// the AWS_ENDPOINT_URL* variables.
func ProfileEndpoint(ctx context.Context, profile string) (string, error) {
	named := profile != ""
	if !named {
		profile = os.Getenv("AWS_PROFILE")
		named = profile != ""
	}
	if !named {
		profile = "default"
	}
	sc, err := config.LoadSharedConfigProfile(ctx, profile, func(o *config.LoadSharedConfigOptions) {
		// the same files LoadDefaultConfig reads
		if f := os.Getenv("AWS_CONFIG_FILE"); f != "" {
			o.ConfigFiles = []string{f}
		}
		if f := os.Getenv("AWS_SHARED_CREDENTIALS_FILE"); f != "" {
			o.CredentialsFiles = []string{f}
		}
	})
	var missing config.SharedConfigProfileNotExistError
	if errors.As(err, &missing) && !named {
		return "", nil // no default profile is not an error
	}
	if err != nil {
		return "", err
	}
	if ep, ok, err := sc.GetServiceBaseEndpoint(ctx, "S3"); err != nil {
		return "", err
	} else if ok {
		return ep, nil
	}
	return sc.BaseEndpoint, nil
}

// ClientOptions returns the function s3up applies to every *s3.Client it
// builds.  Callers that supply their own aws.Config pass the result to
// NewPool.
func (c Config) ClientOptions() func(*s3.Options) {
	return func(o *s3.Options) {
		o.UsePathStyle = c.PathStyle
		if c.Endpoint != "" {
			o.BaseEndpoint = aws.String(c.Endpoint)
		}

		if c.Program != "" {
			o.APIOptions = append(o.APIOptions,
				awsmiddleware.AddUserAgentKeyValue(c.Program, version.String()))
		}

		// Send a checksum only for the algorithm s3up asked for, and
		// validate a response checksum only when one was requested.
		//
		// Both default to WhenSupported, documented as calculating a
		// checksum "regardless of whether the user sets an
		// algorithm", which is what kept s3up on SDK v1.60.1: some
		// S3-compatible servers reject a checksum header they did not
		// expect.  Measured against v1.119.1 the defaults in fact
		// change nothing here, because s3up names an algorithm on
		// every request that carries a body checksum -- the fake and
		// MinIO suites both pass either way.  These two lines are
		// therefore defence against the documented behaviour rather
		// than a fix for an observed one, and they cost nothing.
		// TestOnlyTheRequestedChecksumIsSent pins the invariant
		// itself, whichever way it is obtained.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired

		// A server that caps concurrent requests answers Status 503
		// (Service Unavailable) past its budget, which the SDK
		// already classifies as retryable.  What it does not do is
		// try for long enough: three attempts a second apart is
		// nothing against a cap held for the length of a part upload.
		//
		// The rate limiter is deliberately left at its default.  It
		// is a token bucket that refuses a retry once drained,
		// whatever MaxAttempts says, and that is the right behaviour
		// here: these budgets are per credential, so a run that keeps
		// meeting 503 is contending with its own owner's other work,
		// and retrying harder would make that worse rather than
		// better.
		if c.MaxAttempts > 0 || c.MaxBackoff > 0 {
			o.Retryer = retry.NewStandard(func(so *retry.StandardOptions) {
				if c.MaxAttempts > 0 {
					so.MaxAttempts = c.MaxAttempts
				}
				if c.MaxBackoff > 0 {
					so.MaxBackoff = c.MaxBackoff
				}
			})
		}
	}
}

// Pool implements a simple unbounded cache for reusing *s3.Client.
type Pool struct {
	shared *s3.Client
	pool   *sync.Pool
}

// NewPool initializes a new Pool which will return *s3.Client initialized
// with the specified configuration and options.  If share is true then the
// Pool will always return the same *s3.Client, otherwise it will allocate new
// *s3.Client as needed to fulfil Get requests.
//
// Normally an *s3.Client will open multiple socket connections to AWS S3,
// making efficent use of multiple write operations.  In that situation
// setting share to true would make sense.
//
// When talking to MinIO servers it has been observered that an *s3.Client may
// only open a single socket, and that performance improves if we use multiple
// clients.  In this situation set share to false.
func NewPool(share bool, cfg aws.Config, opts ...func(*s3.Options)) *Pool {

	var s3client *s3.Client
	if share {
		s3client = s3.NewFromConfig(cfg, opts...)
	}

	return &Pool{
		shared: s3client,
		pool: &sync.Pool{
			New: func() any {
				return s3.NewFromConfig(cfg, opts...)
			},
		},
	}
}

// Get returns an *s3.Client. The client must be returned via Put when the
// caller has finished with it.
func (p *Pool) Get() *s3.Client {
	if p.shared != nil {
		return p.shared
	}
	return p.pool.Get().(*s3.Client)
}

// Put returns an *s3.Client to be added back to the cache pool to become
// available for the next call to Get.
func (p *Pool) Put(s3client *s3.Client) {
	if p.shared == nil {
		p.pool.Put(s3client)
	}
}
