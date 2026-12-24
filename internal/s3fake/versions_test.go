package s3fake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

func testClient(f *Server) *s3.Client {
	return s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("k", "s", ""),
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(f.URL())
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
}

// listed renders a ListObjectVersions walk as one line per entry, in the
// order the pages returned them, re-merging the two kinds of element by
// the order the fake wrote them in (key, then newest first).
func listed(t *testing.T, c *s3.Client, bucket, prefix string, maxKeys int32) []string {
	t.Helper()
	var out []string
	in := &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String(prefix)}
	if maxKeys > 0 {
		in.MaxKeys = aws.Int32(maxKeys)
	}
	for page := 0; ; page++ {
		if page > 100 {
			t.Fatal("pagination did not terminate")
		}
		res, err := c.ListObjectVersions(context.Background(), in)
		if err != nil {
			t.Fatal(err)
		}
		if maxKeys > 0 && len(res.Versions)+len(res.DeleteMarkers) > int(maxKeys) {
			t.Fatalf("page of %d entries exceeds max-keys %d",
				len(res.Versions)+len(res.DeleteMarkers), maxKeys)
		}
		// the SDK splits the interleaved elements into two slices;
		// within one key, version ids are increasing with age reversed,
		// so sorting the page by (key, id descending) restores the order
		var page []string
		for _, v := range res.Versions {
			page = append(page, fmt.Sprintf("%s %s latest=%v size=%d",
				aws.ToString(v.Key), aws.ToString(v.VersionId),
				aws.ToBool(v.IsLatest), aws.ToInt64(v.Size)))
		}
		for _, d := range res.DeleteMarkers {
			page = append(page, fmt.Sprintf("%s %s latest=%v marker",
				aws.ToString(d.Key), aws.ToString(d.VersionId), aws.ToBool(d.IsLatest)))
		}
		sortEntries(page)
		out = append(out, page...)
		if !aws.ToBool(res.IsTruncated) {
			return out
		}
		in.KeyMarker, in.VersionIdMarker = res.NextKeyMarker, res.NextVersionIdMarker
	}
}

// sortEntries orders "key id ..." lines by key, then id descending ("null"
// sorts last, being the oldest).
func sortEntries(s []string) {
	less := func(a, b string) bool {
		ka, ra, _ := strings.Cut(a, " ")
		kb, rb, _ := strings.Cut(b, " ")
		if ka != kb {
			return ka < kb
		}
		ia, _, _ := strings.Cut(ra, " ")
		ib, _, _ := strings.Cut(rb, " ")
		if ia == "null" || ib == "null" {
			return ib == "null" && ia != "null"
		}
		return ia > ib
	}
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && less(s[j], s[j-1]); j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func TestListObjectVersionsUnversioned(t *testing.T) {
	f := New(t, "b")
	c := testClient(f)
	ctx := context.Background()

	f.PutRaw("b", "p/a", []byte("one"))
	f.PutRaw("b", "p/a", []byte("three"))
	f.PutRaw("b", "p/gone", []byte("x"))
	f.PutRaw("b", "q/other", []byte("x"))
	if _, err := c.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String("b"), Key: aws.String("p/gone"),
	}); err != nil {
		t.Fatal(err)
	}

	got := listed(t, c, "b", "p/", 0)
	want := []string{"p/a null latest=true size=5"}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestListObjectVersionsVersioned(t *testing.T) {
	f := New(t, "b")
	c := testClient(f)
	ctx := context.Background()

	// an object written before versioning becomes the "null" version
	f.PutRaw("b", "p/pre", []byte("12"))
	f.EnableVersioning("b")

	put := func(key, body string) string {
		t.Helper()
		out, err := c.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String("b"), Key: aws.String(key),
			Body: strings.NewReader(body),
		})
		if err != nil {
			t.Fatal(err)
		}
		if aws.ToString(out.VersionId) == "" {
			t.Fatalf("PutObject %s in a versioned bucket returned no version id", key)
		}
		return aws.ToString(out.VersionId)
	}
	del := func(key string) string {
		t.Helper()
		out, err := c.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: aws.String("b"), Key: aws.String(key),
		})
		if err != nil {
			t.Fatal(err)
		}
		if !aws.ToBool(out.DeleteMarker) || aws.ToString(out.VersionId) == "" {
			t.Fatalf("DeleteObject %s: DeleteMarker=%v VersionId=%q, want a marker",
				key, aws.ToBool(out.DeleteMarker), aws.ToString(out.VersionId))
		}
		return aws.ToString(out.VersionId)
	}

	a1 := put("p/a", "a")
	a2 := put("p/a", "aaa")
	g1 := put("p/gone", "gggg")
	gm := del("p/gone")
	pm := del("p/pre")
	nm := del("p/never") // S3 writes a marker even for a key with no object
	put("q/outside", "x")

	got := listed(t, c, "b", "p/", 0)
	want := []string{
		"p/a " + a2 + " latest=true size=3",
		"p/a " + a1 + " latest=false size=1",
		"p/gone " + gm + " latest=true marker",
		"p/gone " + g1 + " latest=false size=4",
		"p/never " + nm + " latest=true marker",
		"p/pre " + pm + " latest=true marker",
		"p/pre null latest=false size=2",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	// the current view hides everything a marker covers
	lo, err := c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket: aws.String("b"), Prefix: aws.String("p/"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(lo.Contents) != 1 || aws.ToString(lo.Contents[0].Key) != "p/a" {
		t.Fatalf("ListObjectsV2 shows %d objects, want only p/a", len(lo.Contents))
	}
	if _, ok := f.Object("b", "p/gone"); ok {
		t.Fatal("a delete-marked key is still readable as current")
	}

	// every page size yields the same walk, including boundaries that
	// fall between two versions of one key
	for n := int32(1); n <= int32(len(want))+1; n++ {
		if got := listed(t, c, "b", "p/", n); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("max-keys %d: got\n%s\nwant\n%s", n,
				strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}

	if v := f.Versions("b", "p/gone"); len(v) != 2 || !v[0].DeleteMarker || v[1].Size != 4 {
		t.Fatalf("Versions(p/gone) = %+v", v)
	}
}

func TestMultipartInVersionedBucketKeepsHistory(t *testing.T) {
	f := New(t, "b")
	f.MinPartSize = 0
	f.EnableVersioning("b")
	c := testClient(f)
	ctx := context.Background()

	f.PutRaw("b", "k", []byte("old"))
	cr, err := c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String("b"), Key: aws.String("k"),
	})
	if err != nil {
		t.Fatal(err)
	}
	up, err := c.UploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String("b"), Key: aws.String("k"), UploadId: cr.UploadId,
		PartNumber: aws.Int32(1), Body: strings.NewReader("newer"),
	})
	if err != nil {
		t.Fatal(err)
	}
	co, err := c.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String("b"), Key: aws.String("k"), UploadId: cr.UploadId,
		MultipartUpload: &s3types.CompletedMultipartUpload{Parts: []s3types.CompletedPart{
			{ETag: up.ETag, PartNumber: aws.Int32(1)},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	v := f.Versions("b", "k")
	if len(v) != 2 || v[0].VersionID != aws.ToString(co.VersionId) || v[0].Size != 5 || v[1].Size != 3 {
		t.Fatalf("Versions(k) = %+v, complete returned %q", v, aws.ToString(co.VersionId))
	}
}

func TestVersionIdRequestsAreRefused(t *testing.T) {
	f := New(t, "b")
	f.EnableVersioning("b")
	f.PutRaw("b", "k", []byte("x"))
	c := testClient(f)

	_, err := c.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("b"), Key: aws.String("k"), VersionId: aws.String("anything"),
	})
	var re *smithyhttp.ResponseError
	if !errors.As(err, &re) || re.HTTPStatusCode() != 501 {
		t.Fatalf("GetObject with a versionId: err = %v, want Status 501 (Not Implemented)", err)
	}
}
