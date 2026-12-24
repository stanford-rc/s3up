package main

import (
	"bytes"
	"fmt"
	"io"
	"testing"
)

// BenchmarkS3HashWriter measures hashing throughput for one part's worth of
// data, the way the uploader feeds it: Write in copy-buffer sized chunks,
// and io.Copy from a part-sized reader (as from a SourceReader).
//
//	go test -run '^$' -bench S3HashWriter -benchtime 5x
func BenchmarkS3HashWriter(b *testing.B) {
	const size = 256 << 20 // 256 MiB
	data := testData(size, 1)

	for _, algo := range []*ChecksumAlgorithm{ChecksumAlgorithmSHA256, ChecksumAlgorithmCRC32C} {
		b.Run(fmt.Sprintf("%s/Write-256KiB", algo), func(b *testing.B) {
			b.SetBytes(size)
			for i := 0; i < b.N; i++ {
				hw := NewS3HashWriter(algo, size)
				for rest := data; len(rest) > 0; {
					n := min(len(rest), int(DefaultCopyBufSize))
					hw.Write(rest[:n])
					rest = rest[n:]
				}
				hw.Sum()
			}
		})

		b.Run(fmt.Sprintf("%s/Copy", algo), func(b *testing.B) {
			b.SetBytes(size)
			buf := make([]byte, DefaultCopyBufSize)
			for i := 0; i < b.N; i++ {
				hw := NewS3HashWriter(algo, size)
				// a SectionReader, like SourceReader: no WriterTo
				sr := io.NewSectionReader(bytes.NewReader(data), 0, size)
				if _, err := io.CopyBuffer(hw, sr, buf); err != nil {
					b.Fatal(err)
				}
				hw.Sum()
			}
		})
	}
}
