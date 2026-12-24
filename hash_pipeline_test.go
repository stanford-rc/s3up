package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
)

// TestS3HasherParallelParity checks the parallel Write and the read-ahead
// ReadFrom against referenceParts (fuzz_test.go) across block and part
// boundaries.  FuzzS3HashWriter covers small writes, which take the inline
// path.
func TestS3HasherParallelParity(t *testing.T) {
	const blk = hashBlockSize
	sizes := []int{1, parallelWriteMin - 1, parallelWriteMin, blk - 1, blk, blk + 1, 3*blk + 5}
	partSizes := []int{64 << 10, 1<<20 + 3, blk, 5 << 20}

	type mode struct {
		name  string
		write func(hw *S3HashWriter, data []byte) error
	}
	modes := []mode{
		{"Write-whole", func(hw *S3HashWriter, data []byte) error {
			_, err := hw.Write(data)
			return err
		}},
		{"Write-1MiB", func(hw *S3HashWriter, data []byte) error {
			for rest := data; len(rest) > 0; {
				n := min(len(rest), 1<<20)
				if _, err := hw.Write(rest[:n]); err != nil {
					return err
				}
				rest = rest[n:]
			}
			return nil
		}},
		{"ReadFrom", func(hw *S3HashWriter, data []byte) error {
			n, err := io.Copy(hw, onlyReader{bytes.NewReader(data)})
			if err == nil && n != int64(len(data)) {
				err = fmt.Errorf("ReadFrom returned %d, want %d", n, len(data))
			}
			return err
		}},
	}

	algos := []*ChecksumAlgorithm{ChecksumAlgorithmSHA256, ChecksumAlgorithmCRC32C}

	for _, algo := range algos {
		for _, ps := range partSizes {
			for _, size := range sizes {
				data := testData(size, uint64(size+ps))
				sums, partLens, sos := referenceParts(algo, data, ps)
				fullRef := NewHasher(algo)()
				fullRef.Write(data)
				md5Ref := NewHasher(ChecksumAlgorithmMD5)()
				md5Ref.Write(data)

				for _, m := range modes {
					name := fmt.Sprintf("%s/part-%d/size-%d/%s", algo, ps, size, m.name)
					hw := NewS3HashWriter(algo, int64(ps))
					if err := m.write(hw, data); err != nil {
						t.Fatalf("%s: %v", name, err)
					}

					if hw.Count() != len(sums) {
						t.Fatalf("%s: %d parts, want %d", name, hw.Count(), len(sums))
					}
					for i := range sums {
						n := int32(i + 1)
						if !bytes.Equal(hw.SumPart(n), sums[i]) || hw.PartSize(n) != partLens[i] {
							t.Errorf("%s: part %d differs", name, n)
						}
					}
					if !bytes.Equal(hw.SumOfSums(), sos) {
						t.Errorf("%s: checksum-of-checksums differs", name)
					}
					if !bytes.Equal(hw.Sum(), fullRef.Sum(nil)) {
						t.Errorf("%s: full-body checksum differs", name)
					}
					if !bytes.Equal(hw.MD5Sum(), md5Ref.Sum(nil)) {
						t.Errorf("%s: full-body MD5 differs", name)
					}
				}
			}
		}
	}
}

// errAfterReader returns data, then fails with err instead of io.EOF.
type errAfterReader struct {
	r   io.Reader
	err error
}

func (e *errAfterReader) Read(b []byte) (int, error) {
	n, err := e.r.Read(b)
	if errors.Is(err, io.EOF) {
		return n, e.err
	}
	return n, err
}

// A read error must be returned, after the bytes before it were hashed.
func TestS3HasherReadFromError(t *testing.T) {
	boom := errors.New("boom")
	data := testData(2*hashBlockSize+17, 3)

	hw := NewS3HashWriter(ChecksumAlgorithmSHA256, 1<<20)
	n, err := hw.ReadFrom(&errAfterReader{r: bytes.NewReader(data), err: boom})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	if n != int64(len(data)) || hw.Size() != int64(len(data)) {
		t.Errorf("hashed %d (Size %d) of %d bytes before the error", n, hw.Size(), len(data))
	}
}
