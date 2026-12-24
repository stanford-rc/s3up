package s3src

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Attrs is what a server stores with an object besides its bytes, as a GET
// reports it.  An empty string is a header the object does not have.
type Attrs struct {
	ContentType        string
	CacheControl       string
	ContentDisposition string
	ContentEncoding    string
	ContentLanguage    string
	Expires            string            // as given, which need not be a date
	Metadata           map[string]string // by name without x-amz-meta-

	// MissingMeta counts the user metadata entries the server has but
	// could not send in a header.
	MissingMeta int

	// TagCount is how many tags the server says the object has.  It is 0
	// too where the server does not say, or the reader may not read tags.
	// Tags is nil until ReadTags fills it in.
	TagCount int
	Tags     map[string]string
}

func attrsOf(out *s3.GetObjectOutput) Attrs {
	return Attrs{
		ContentType:        aws.ToString(out.ContentType),
		CacheControl:       aws.ToString(out.CacheControl),
		ContentDisposition: aws.ToString(out.ContentDisposition),
		ContentEncoding:    storedEncoding(aws.ToString(out.ContentEncoding)),
		ContentLanguage:    aws.ToString(out.ContentLanguage),
		Expires:            aws.ToString(out.ExpiresString),
		Metadata:           out.Metadata,
		MissingMeta:        int(aws.ToInt32(out.MissingMeta)),
		TagCount:           int(aws.ToInt32(out.TagCount)),
	}
}

// ExpiresTime is Expires as a request can carry it, or nil if there is none
// or it is not a date.
func (a Attrs) ExpiresTime() *time.Time {
	t, err := http.ParseTime(a.Expires)
	if err != nil {
		return nil
	}
	return &t
}

// Lost describes what a copy of the object cannot be given.
func (a Attrs) Lost() []string {
	var lost []string
	if a.Expires != "" && a.ExpiresTime() == nil {
		lost = append(lost, fmt.Sprintf("its Expires header, %q, which is not a date", a.Expires))
	}
	if a.MissingMeta > 0 {
		lost = append(lost, fmt.Sprintf("%d user metadata entries the server could not send in a header", a.MissingMeta))
	}
	return lost
}

// Headers returns the headers by lower-case name, user metadata among them
// as x-amz-meta-<name>.
func (a Attrs) Headers() map[string]string {
	h := map[string]string{}
	for name, v := range map[string]string{
		"content-type":        a.ContentType,
		"cache-control":       a.CacheControl,
		"content-disposition": a.ContentDisposition,
		"content-encoding":    a.ContentEncoding,
		"content-language":    a.ContentLanguage,
		"expires":             a.Expires,
	} {
		if v != "" {
			h[name] = v
		}
	}
	for name, v := range a.Metadata {
		h["x-amz-meta-"+strings.ToLower(name)] = v
	}
	return h
}

// storedEncoding is a Content-Encoding without "aws-chunked", which
// describes how an upload was sent, not the object, but which some servers
// store.
func storedEncoding(v string) string {
	var keep []string
	for _, e := range strings.Split(v, ",") {
		if e = strings.TrimSpace(e); e != "" && !strings.EqualFold(e, "aws-chunked") {
			keep = append(keep, e)
		}
	}
	return strings.Join(keep, ",")
}
