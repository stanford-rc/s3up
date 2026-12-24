package main

// Saving and restoring an S3Hasher, so that a later attempt can carry on a
// multi-part upload from a part boundary: see adopt.go.
//
// Every hash s3up uses (MD5, SHA-1, SHA-256, CRC32, CRC32C and CRC64NVME)
// implements encoding.BinaryMarshaler, which saves its running state.  A
// hash restored from that state goes on exactly as the original would
// have, so the parts sent after it, and the whole-object checksums, come
// out as they would had the upload never stopped.

import (
	"encoding"
	"fmt"
	"hash"
)

// marshalHash saves h's running state.
func marshalHash(h hash.Hash) ([]byte, error) {
	m, ok := h.(encoding.BinaryMarshaler)
	if !ok {
		return nil, fmt.Errorf("%T cannot save its state", h)
	}
	return m.MarshalBinary()
}

// unmarshalHash restores a state marshalHash saved into h.
func unmarshalHash(h hash.Hash, state []byte) error {
	u, ok := h.(encoding.BinaryUnmarshaler)
	if !ok {
		return fmt.Errorf("%T cannot restore its state", h)
	}
	return u.UnmarshalBinary(state)
}

// hasherState is an S3Hasher's state at the end of one of its parts: the
// whole-object hashes so far, and the finished hashes of that part.
type hasherState struct {
	Full    []byte `json:"full"`
	FullMD5 []byte `json:"full_md5"`
	Part    []byte `json:"part"`
	PartMD5 []byte `json:"part_md5"`
}

// snapshot saves hr's state at the end of its latest part, which must be
// a whole part: a boundary inside a part is not one a later attempt can
// carry on from.
func (hr *S3Hasher) snapshot() (*hasherState, error) {
	n := hr.Count()
	if n == 0 {
		return nil, fmt.Errorf("no part has been hashed")
	}
	if size := hr.PartSize(int32(n)); size != hr.size {
		return nil, fmt.Errorf("part %d is %d bytes, not a whole part of %d", n, size, hr.size)
	}
	var st hasherState
	var err error
	for _, s := range []struct {
		h   hash.Hash
		out *[]byte
	}{
		{hr.full_algo, &st.Full},
		{hr.full_md5, &st.FullMD5},
		{hr.algo_parts.h[n-1].h, &st.Part},
		{hr.md5_parts.h[n-1].h, &st.PartMD5},
	} {
		if *s.out, err = marshalHash(s.h); err != nil {
			return nil, err
		}
	}
	return &st, nil
}

// restoreS3Hasher rebuilds an S3Hasher that has hashed len(parts) whole
// parts of partSize bytes, from the state each part's snapshot saved.  The
// whole-object hashes come from the last of them.  It goes on hashing from
// the start of the next part.
func restoreS3Hasher(algo *ChecksumAlgorithm, partSize int64, parts []*hasherState) (*S3Hasher, error) {
	if len(parts) == 0 {
		return nil, fmt.Errorf("no parts to restore")
	}
	hr := NewS3Hasher(algo, partSize)
	last := parts[len(parts)-1]
	if err := unmarshalHash(hr.full_algo, last.Full); err != nil {
		return nil, fmt.Errorf("restoring the %s of the whole object: %w", algo, err)
	}
	if err := unmarshalHash(hr.full_md5, last.FullMD5); err != nil {
		return nil, fmt.Errorf("restoring the MD5 of the whole object: %w", err)
	}
	for i, st := range parts {
		for _, s := range []struct {
			hp    *HashParts
			state []byte
		}{
			{hr.algo_parts, st.Part},
			{hr.md5_parts, st.PartMD5},
		} {
			h := s.hp.hasher()
			if err := unmarshalHash(h, s.state); err != nil {
				return nil, fmt.Errorf("restoring the %s of part %d: %w", s.hp.checksumAlgorithm, i+1, err)
			}
			s.hp.h = append(s.hp.h, &HashPart{n: partSize, h: h})
		}
	}
	return hr, nil
}
