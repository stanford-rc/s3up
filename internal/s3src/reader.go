package s3src

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net/http"

	"crypto/sha1"
	"crypto/sha256"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/minio/crc64nvme"

	"github.com/stanford-rc/s3up/internal/s3client"
)

// DefaultResumes is how many times a Reader resumes a broken read of one
// object before giving up.
const DefaultResumes = 5

// Reader reads one object, pinned to the ETag it was listed with: every
// request carries If-Match, so the bytes it returns all come from that one
// version, or it fails with ErrChanged.  A read that breaks partway is
// resumed from where it stopped.
type Reader struct {
	ctx  context.Context
	pool *s3client.Pool
	obj  Object

	// Resumes bounds the resumed reads; Logf, if set, is told of each.
	Resumes int
	Logf    func(format string, args ...any)

	body    io.ReadCloser
	pos     int64
	resumed int
	err     error

	attrs     Attrs
	versionID string
	algo      string    // FULL_OBJECT checksum algorithm, or ""
	want      []byte    // the checksum the server reported
	sum       hash.Hash // over every byte read, if algo is set
	checked   bool
}

// Open starts reading obj, with obj.ETag and obj.Size as a listing or HEAD
// reported them.  It fails with ErrChanged if the object no longer has that
// ETag or that size, and with ErrMissing if it no longer exists, before any
// byte is returned.
func Open(ctx context.Context, pool *s3client.Pool, obj Object) (*Reader, error) {
	r := &Reader{ctx: ctx, pool: pool, obj: obj, Resumes: DefaultResumes}

	// Ask for the object's additional checksum with the header rather
	// than the input's ChecksumMode: the input field also turns on the
	// SDK's own validation, which checks whatever checksum header comes
	// back without regard to its type and reports a mismatch as an
	// ordinary read error.  Reader compares the checksum itself, only
	// when the server says it covers the whole object.
	out, err := r.get(0, s3.WithAPIOptions(smithyhttp.AddHeaderValue("x-amz-checksum-mode", "ENABLED")))
	if err != nil {
		return nil, err
	}
	if n := aws.ToInt64(out.ContentLength); n != obj.Size {
		out.Body.Close()
		return nil, fmt.Errorf("%s: %w: it is %d bytes, listed as %d", obj.URL(), ErrChanged, n, obj.Size)
	}
	r.body = out.Body
	r.attrs = attrsOf(out)
	r.versionID = aws.ToString(out.VersionId)
	if out.ChecksumType == types.ChecksumTypeFullObject {
		r.setChecksum(out)
	}
	return r, nil
}

// OpenAt is Open, reading obj from byte pos on.  Reading only part of the
// object cannot check its checksum, so from any pos but 0 the Reader
// checks none, and Checked reports false.
func OpenAt(ctx context.Context, pool *s3client.Pool, obj Object, pos int64) (*Reader, error) {
	if pos == 0 {
		return Open(ctx, pool, obj)
	}
	if pos < 0 || pos > obj.Size {
		return nil, fmt.Errorf("%s: byte %d is outside its %d bytes", obj.URL(), pos, obj.Size)
	}
	r := &Reader{ctx: ctx, pool: pool, obj: obj, Resumes: DefaultResumes, pos: pos}
	if pos == obj.Size {
		// nothing is left to read, and a range starting at the end is
		// not one the server can satisfy
		r.err = io.EOF
		return r, nil
	}
	out, err := r.get(pos)
	if err != nil {
		return nil, err
	}
	if n := aws.ToInt64(out.ContentLength); n != obj.Size-pos {
		out.Body.Close()
		return nil, fmt.Errorf("%s: %w: %d bytes remain from byte %d, but it is listed as %d bytes",
			obj.URL(), ErrChanged, n, pos, obj.Size)
	}
	r.body = out.Body
	r.versionID = aws.ToString(out.VersionId)
	return r, nil
}

// setChecksum records the FULL_OBJECT checksum a response reported.
func (r *Reader) setChecksum(out *s3.GetObjectOutput) {
	for _, c := range []struct {
		algo  string
		value *string
		new   func() hash.Hash
	}{
		{"CRC64NVME", out.ChecksumCRC64NVME, func() hash.Hash { return crc64nvme.New() }},
		{"CRC32C", out.ChecksumCRC32C, func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.Castagnoli)) }},
		{"CRC32", out.ChecksumCRC32, func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.IEEE)) }},
		{"SHA256", out.ChecksumSHA256, sha256.New},
		{"SHA1", out.ChecksumSHA1, sha1.New},
	} {
		// a composite value, "<base64>-<parts>", does not decode, so
		// it is never taken for the object's own checksum
		want, err := base64.StdEncoding.DecodeString(aws.ToString(c.value))
		if err != nil || len(want) == 0 {
			continue
		}
		r.algo, r.want, r.sum = c.algo, want, c.new()
		return
	}
}

// get sends a GET for the object from byte pos on.
func (r *Reader) get(pos int64, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	in := &s3.GetObjectInput{
		Bucket:  aws.String(r.obj.Bucket),
		Key:     aws.String(r.obj.Key),
		IfMatch: aws.String(quote(r.obj.ETag)),
	}
	if pos > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-", pos))
	}
	client := r.pool.Get()
	out, err := client.GetObject(r.ctx, in, opts...)
	r.pool.Put(client)
	if err != nil {
		switch StatusOf(err) {
		case http.StatusPreconditionFailed:
			return nil, fmt.Errorf("%s: %w", r.obj.URL(), ErrChanged)
		case http.StatusNotFound:
			return nil, fmt.Errorf("%s: %w", r.obj.URL(), ErrMissing)
		}
		return nil, fmt.Errorf("fetching %s: %w", r.obj.URL(), err)
	}
	return out, nil
}

// Read reads the object's bytes.  It returns io.EOF only once every listed
// byte has been read and, where the server reported a FULL_OBJECT
// checksum, the bytes matched it.
func (r *Reader) Read(p []byte) (int, error) {
	for {
		if r.err != nil {
			return 0, r.err
		}
		if r.body == nil {
			out, err := r.get(r.pos)
			if err != nil {
				r.err = err
				return 0, err
			}
			r.body = out.Body
		}

		n, err := r.body.Read(p)
		if r.pos+int64(n) > r.obj.Size {
			r.err = fmt.Errorf("%s: %w: it holds more than the %d bytes listed", r.obj.URL(), ErrChanged, r.obj.Size)
			return 0, r.err
		}
		r.pos += int64(n)
		if r.sum != nil {
			r.sum.Write(p[:n])
		}

		if err == io.EOF && r.pos == r.obj.Size {
			return n, r.finish()
		}
		if err == nil {
			return n, nil
		}

		// the body ended early or broke: resume, unless the caller gave
		// up or this object has broken too often
		r.body.Close()
		r.body = nil
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		if cerr := context.Cause(r.ctx); cerr != nil {
			r.err = cerr
		} else if r.resumed >= r.Resumes {
			r.err = fmt.Errorf("reading %s: %w (after %d resumed reads)", r.obj.URL(), err, r.resumed)
		} else {
			r.resumed++
			if r.Logf != nil {
				r.Logf("%s: read failed at byte %d, resuming: %s", r.obj.URL(), r.pos, err)
			}
		}
		if n > 0 {
			return n, nil
		}
	}
}

// finish checks the checksum once every byte has been read.
func (r *Reader) finish() error {
	if r.body != nil {
		r.body.Close()
		r.body = nil
	}
	if r.sum != nil {
		if got := r.sum.Sum(nil); !bytes.Equal(got, r.want) {
			r.err = fmt.Errorf("%s: %w: %s %s, read %s", r.obj.URL(), ErrChecksum, r.algo,
				base64.StdEncoding.EncodeToString(r.want), base64.StdEncoding.EncodeToString(got))
			return r.err
		}
		r.checked = true
	}
	r.err = io.EOF
	return io.EOF
}

// Close releases the reader's connection.
func (r *Reader) Close() error {
	if r.body != nil {
		r.body.Close()
		r.body = nil
	}
	if r.err == nil {
		r.err = errors.New("read after Close")
	}
	return nil
}

// Attrs is what the first response of a Reader from Open said is stored with
// the object.
func (r *Reader) Attrs() Attrs { return r.attrs }

// VersionID is the version the first response named, or "" for an
// unversioned bucket.
func (r *Reader) VersionID() string { return r.versionID }

// ChecksumAlgorithm names the FULL_OBJECT checksum the server reported, or
// is "" if it reported none.
func (r *Reader) ChecksumAlgorithm() string { return r.algo }

// Checked reports whether every byte was read and compared with a
// FULL_OBJECT checksum, and matched it.
func (r *Reader) Checked() bool { return r.checked }
