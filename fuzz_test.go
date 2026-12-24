package main

import (
	"bytes"
	"net/url"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// FuzzS3Key checks S3Key's contract for arbitrary byte strings.
func FuzzS3Key(f *testing.F) {
	for _, s := range []string{"", "a/b/c", "dir/file.txt", "\x00", "a\nb", "\xff\xfe",
		"café", "%41", "a%09b", "a\tb", "%\x01%", strings.Repeat("%", 342), strings.Repeat("x", 1024), strings.Repeat("x", 1025)} {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, key string) {
		clean := utf8.ValidString(key) && !strings.ContainsFunc(key, unicode.IsControl)

		for _, encode := range []bool{false, true} {
			got, err := S3Key(key, encode)
			if err != nil {
				if got != key {
					t.Errorf("encode=%v: on error S3Key must return the input unchanged", encode)
				}
				// under encode a '%' takes three bytes, which can
				// push a valid key past the limit
				size := len(key)
				if encode {
					size = len(strings.ReplaceAll(key, "%", "%25"))
				}
				if clean && size <= MAX_KEY_BYTES {
					t.Errorf("encode=%v: rejected a valid key %q: %v", encode, key, err)
				}
				continue
			}

			if !utf8.ValidString(got) {
				t.Errorf("encode=%v: result %q is not valid UTF-8", encode, got)
			}
			if strings.ContainsFunc(got, unicode.IsControl) {
				t.Errorf("encode=%v: result %q contains control characters", encode, got)
			}
			if len(got) > MAX_KEY_BYTES {
				t.Errorf("encode=%v: result is %d bytes", encode, len(got))
			}
			if !encode && got != key {
				t.Errorf("encode=false: key changed from %q to %q", key, got)
			}
			if !encode {
				continue
			}
			// an encoded key is a faithful record of the name: it decodes
			// back to it exactly, and a valid key changes only in its '%'
			if back, err := url.PathUnescape(got); err != nil || back != key {
				t.Errorf("encode=true: %q decodes to %q (%v), want %q", got, back, err, key)
			}
			if clean && got != strings.ReplaceAll(key, "%", "%25") {
				t.Errorf("encode=true: valid key %q was changed to %q", key, got)
			}
		}
	})
}

// referenceParts hashes data the simplest way: split into partSize pieces
// and hash each one.
func referenceParts(algo *ChecksumAlgorithm, data []byte, partSize int) (sums []HashSum, sizes []int64, sumOfSums HashSum) {
	h := NewHasher(algo)
	chunks := [][]byte{}
	for len(data) > partSize {
		chunks = append(chunks, data[:partSize])
		data = data[partSize:]
	}
	chunks = append(chunks, data)

	hoh := h()
	for _, c := range chunks {
		ph := h()
		ph.Write(c)
		s := ph.Sum(nil)
		sums = append(sums, s)
		sizes = append(sizes, int64(len(c)))
		hoh.Write(s)
	}
	return sums, sizes, hoh.Sum(nil)
}

// FuzzS3HashWriter checks the per-part, full-body and checksum-of-checksums
// values against referenceParts, for arbitrary data written in arbitrary
// chunk sizes.
func FuzzS3HashWriter(f *testing.F) {
	f.Add([]byte("hello world"), uint16(4), uint8(3))
	f.Add([]byte{}, uint16(1), uint8(1))
	f.Add(bytes.Repeat([]byte{7}, 64), uint16(16), uint8(16))
	f.Add(bytes.Repeat([]byte{7}, 65), uint16(16), uint8(5))

	algos := []*ChecksumAlgorithm{ChecksumAlgorithmSHA256, ChecksumAlgorithmSHA1,
		ChecksumAlgorithmCRC32, ChecksumAlgorithmCRC32C, ChecksumAlgorithmCRC64NVME}

	f.Fuzz(func(t *testing.T, data []byte, partSize uint16, chunk uint8) {
		if partSize == 0 || chunk == 0 {
			return
		}
		for _, algo := range algos {
			hw := NewS3HashWriter(algo, int64(partSize))
			if len(data) == 0 {
				hw.Write(nil)
			}
			for rest := data; len(rest) > 0; {
				n := min(int(chunk), len(rest))
				hw.Write(rest[:n])
				rest = rest[n:]
			}

			sums, sizes, sos := referenceParts(algo, data, int(partSize))

			if hw.Count() != len(sums) {
				t.Fatalf("%s: %d parts, want %d", algo, hw.Count(), len(sums))
			}
			for i := range sums {
				n := int32(i + 1)
				if !bytes.Equal(hw.SumPart(n), sums[i]) {
					t.Errorf("%s: part %d checksum differs", algo, n)
				}
				if hw.PartSize(n) != sizes[i] {
					t.Errorf("%s: part %d size %d, want %d", algo, n, hw.PartSize(n), sizes[i])
				}
			}
			if !bytes.Equal(hw.SumOfSums(), sos) {
				t.Errorf("%s: checksum-of-checksums differs", algo)
			}
			if hw.Size() != int64(len(data)) {
				t.Errorf("%s: size %d, want %d", algo, hw.Size(), len(data))
			}

			full := NewHasher(algo)()
			full.Write(data)
			if !bytes.Equal(hw.Sum(), full.Sum(nil)) {
				t.Errorf("%s: full-body checksum differs", algo)
			}
		}
	})
}
