package main

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"regexp"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ErrVerify is wrapped by every verification failure.
var ErrVerify = errors.New("verification failed")

// compositeSuffix matches the "-<parts>" some servers append to a
// checksum-of-checksums.
var compositeSuffix = regexp.MustCompile(`-[0-9]+$`)

// decodeChecksum decodes a base64 checksum as reported by S3, ignoring any
// "-<parts>" suffix on a multi-part checksum.
func decodeChecksum(s string) (HashSum, error) {
	var b64 HashSumBase64
	if err := (&b64).UnmarshalText([]byte(compositeSuffix.ReplaceAllString(s, ""))); err != nil {
		return nil, fmt.Errorf("invalid checksum %q: %w", s, err)
	}
	return b64.HashSum, nil
}

// checksumValue returns the value in c for algo, or "" if there is none.
func checksumValue(algo *ChecksumAlgorithm, crc32, crc32c, sha1, sha256, crc64nvme *string) string {
	var p *string
	switch algo {
	case ChecksumAlgorithmCRC32:
		p = crc32
	case ChecksumAlgorithmCRC32C:
		p = crc32c
	case ChecksumAlgorithmSHA1:
		p = sha1
	case ChecksumAlgorithmSHA256:
		p = sha256
	case ChecksumAlgorithmCRC64NVME:
		p = crc64nvme
	}
	if p == nil {
		return ""
	}
	return *p
}

// verifyUpload compares what the server reports about a completed object,
// via GetObjectAttributes, with what s3up computed while reading the source.
//
// If the server reports the object size it must match.  If it reports a
// checksum for the configured algorithm it must match the full-body checksum
// (single-part objects) or the checksum-of-checksums (multi-part objects),
// and every part it reports must match in size and checksum.  At least one
// of the size and a checksum must be reported: MinIO omits the size of an
// empty object.
//
// A server that reports a size but nothing that pins down the content is
// logged, not failed, since the per-request checksum headers have already
// been checked by the server on upload.  That case covers more than a
// missing checksum element: a part list that is empty, that carries no
// checksums, or that the server truncated leaves part of the object
// unaccounted for, and the warning says how much was actually compared
// rather than reporting a verification that did not happen.
func verifyUpload(st *S3UploadState) error {
	if st == nil || st.hr == nil {
		return fmt.Errorf("%w: no upload state", ErrVerify)
	}

	target := ""
	multipart := st.create != nil
	if multipart && st.create.Bucket != nil && st.create.Key != nil {
		target = *st.create.Bucket + "/" + *st.create.Key
	} else if st.obj != nil && st.obj.Bucket != nil && st.obj.Key != nil {
		target = *st.obj.Bucket + "/" + *st.obj.Key
	}

	if st.objectAttributesError != nil {
		return fmt.Errorf("%w: %s: unable to fetch object attributes: %w",
			ErrVerify, target, st.objectAttributesError)
	}
	attr := st.objectAttributesOutput
	if attr == nil {
		return fmt.Errorf("%w: %s: no object attributes", ErrVerify, target)
	}

	hr := st.hr
	algo := hr.ChecksumAlgorithm()

	if attr.ObjectSize != nil && *attr.ObjectSize != hr.Size() {
		return fmt.Errorf("%w: %s: server reports %d bytes, %d were read",
			ErrVerify, target, *attr.ObjectSize, hr.Size())
	}

	// checkedObject records a match against the whole-object checksum,
	// which for a multi-part object is the checksum-of-checksums and so
	// stands for every part.  comparedParts counts the parts matched one
	// by one, which only adds up to the whole object when the server
	// listed them all: GetObjectAttributes pages its part list, and a
	// part the server named without a checksum pins down nothing.
	checkedObject := false
	comparedParts := 0
	truncatedParts := false

	if c := attr.Checksum; c != nil {
		v := checksumValue(algo, c.ChecksumCRC32, c.ChecksumCRC32C, c.ChecksumSHA1, c.ChecksumSHA256, c.ChecksumCRC64NVME)
		if v != "" {
			got, err := decodeChecksum(v)
			if err != nil {
				return fmt.Errorf("%w: %s: %w", ErrVerify, target, err)
			}
			// A multi-part object's checksum is normally a
			// checksum of the part checksums, but a full-object
			// algorithm reports a checksum of the object itself,
			// which is the same value a single-part upload gives.
			want := hr.Sum()
			if multipart && !algo.FullObject() {
				want = hr.SumOfSums()
			}
			if !bytes.Equal(got, want) {
				return fmt.Errorf("%w: %s: server %s checksum %s does not match local %s",
					ErrVerify, target, algo, got.Base64(), want.Base64())
			}
			checkedObject = true
		}
	}

	if multipart && attr.ObjectParts != nil {
		n, err := verifyParts(hr, attr.ObjectParts)
		if err != nil {
			return fmt.Errorf("%w: %s: %w", ErrVerify, target, err)
		}
		comparedParts = n
		truncatedParts = attr.ObjectParts.IsTruncated != nil &&
			*attr.ObjectParts.IsTruncated
	}

	checked := checkedObject ||
		(comparedParts > 0 && comparedParts == hr.Count() && !truncatedParts)

	switch {
	case attr.ObjectSize == nil && !checked:
		// MinIO omits ObjectSize for an empty object, which is fine
		// when a checksum pins down the content, but with neither
		// there is nothing to verify against
		return fmt.Errorf("%w: %s: server reported neither the object size nor a %s checksum",
			ErrVerify, target, algo)
	case !checked && (comparedParts > 0 || truncatedParts):
		log.Printf("warning: %s: server reported %s checksums for only %d of %d parts, verified size only",
			target, algo, comparedParts, hr.Count())
	case !checked:
		log.Printf("warning: %s: server reported no %s checksum, verified size only",
			target, algo)
	}

	return nil
}

// verifyParts compares every part the server listed with what s3up read, and
// returns how many of them it was actually able to compare a checksum for.
// A part the server named without a checksum for the configured algorithm is
// counted as compared for its size alone, so the count is what tells the
// caller how much of the object the part list really accounts for.
func verifyParts(hr *S3Hasher, op *types.GetObjectAttributesParts) (int, error) {
	algo := hr.ChecksumAlgorithm()

	compared := 0

	if op.TotalPartsCount != nil && int(*op.TotalPartsCount) != hr.Count() {
		return 0, fmt.Errorf("server reports %d parts, %d were uploaded",
			*op.TotalPartsCount, hr.Count())
	}

	for _, p := range op.Parts {
		if p.PartNumber == nil {
			continue
		}
		n := *p.PartNumber
		if n < 1 || int(n) > hr.Count() {
			return compared, fmt.Errorf("server reports unexpected part %d", n)
		}
		if p.Size != nil && *p.Size != hr.PartSize(n) {
			return compared, fmt.Errorf("server reports part %d as %d bytes, %d were uploaded",
				n, *p.Size, hr.PartSize(n))
		}
		v := checksumValue(algo, p.ChecksumCRC32, p.ChecksumCRC32C, p.ChecksumSHA1, p.ChecksumSHA256, p.ChecksumCRC64NVME)
		if v == "" {
			continue
		}
		got, err := decodeChecksum(v)
		if err != nil {
			return compared, fmt.Errorf("part %d: %w", n, err)
		}
		if want := hr.SumPart(n); !bytes.Equal(got, want) {
			return compared, fmt.Errorf("server part %d %s checksum %s does not match local %s",
				n, algo, got.Base64(), want.Base64())
		}
		compared++
	}

	return compared, nil
}
