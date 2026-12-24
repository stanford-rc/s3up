// Package s3src reads objects from an S3 endpoint as a source of data: it
// lists a prefix, looks up the objects a list of s3:// URLs names, and reads
// each object pinned to the version that was listed.
//
// It trusts the source to serve correct data.  An ETag may or may not be an
// MD5 digest of an object, so it is never checked against one.  The one
// check made is against an additional checksum the server reports with
// x-amz-checksum-type FULL_OBJECT, which by definition covers the whole
// object; anything else a caller wants to know about the bytes, it hashes
// itself as they are read.
package s3src

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Errors a caller tells apart.  Each is wrapped with the object's URL.
var (
	// ErrChanged means the object no longer matches what was listed: a
	// different ETag, or a different size under the same ETag.
	ErrChanged = errors.New("the object changed after it was listed")

	// ErrMissing means the object no longer exists.
	ErrMissing = errors.New("the object no longer exists")

	// ErrChecksum means the bytes read do not match the FULL_OBJECT
	// checksum the server reported for them.  It is never retried.
	ErrChecksum = errors.New("the object does not match the checksum the server reported for it")
)

// Location is a bucket and a key, or a key prefix.
type Location struct {
	Bucket string
	Key    string
}

// URL returns l as an s3:// URL.  The key is given literally.
func (l Location) URL() string {
	return "s3://" + l.Bucket + "/" + l.Key
}

// ParseURL splits an s3://bucket/key URL.  Everything after the slash that
// ends the bucket is the key, taken literally: nothing is percent-decoded,
// so "s3://b/a%20b" names the key "a%20b", as it does to aws-cli.  The key
// may be empty, as in "s3://bucket" or "s3://bucket/".
func ParseURL(s string) (Location, error) {
	rest, ok := strings.CutPrefix(s, "s3://")
	if !ok {
		return Location{}, fmt.Errorf("%q is not an s3:// URL", s)
	}
	bucket, key, _ := strings.Cut(rest, "/")
	if bucket == "" {
		return Location{}, fmt.Errorf("%q names no bucket", s)
	}
	return Location{Bucket: bucket, Key: key}, nil
}

// Object is one source object, as a listing or a HEAD reports it.
type Object struct {
	Bucket       string
	Key          string
	Size         int64
	ETag         string // without the surrounding quotes
	LastModified time.Time

	// VersionID is the version a HEAD reported, or "" from a listing or
	// an unversioned bucket.
	VersionID string
}

// Name is the object's name as a member of a pack run: its bucket, a
// slash, and its key, byte for byte.
func (o Object) Name() string { return o.Bucket + "/" + o.Key }

// URL returns the object's s3:// URL.
func (o Object) URL() string { return Location{o.Bucket, o.Key}.URL() }

// DirMarker reports whether the object is a "directory marker", a key
// ending in "/" that tools create to stand for a folder.
func (o Object) DirMarker() bool { return strings.HasSuffix(o.Key, "/") }

// unquote strips the double quotes S3 puts around an ETag.
func unquote(etag string) string { return strings.Trim(etag, `"`) }

// quote puts them back, as If-Match wants them.
func quote(etag string) string { return `"` + etag + `"` }
