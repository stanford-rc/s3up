package main

import (
	"testing"
)

// An S3Hasher restored from the snapshots of its first k parts goes on to
// give every sum the original gives.
func TestS3HasherRestore(t *testing.T) {
	const partSize = 1000
	data := testData(3*partSize+123, 7)
	for _, algo := range []*ChecksumAlgorithm{ChecksumAlgorithmSHA256, ChecksumAlgorithmSHA1,
		ChecksumAlgorithmCRC32, ChecksumAlgorithmCRC32C, ChecksumAlgorithmCRC64NVME} {
		t.Run(algo.String(), func(t *testing.T) {
			want := NewS3HashWriter(algo, partSize)
			want.Write(data)

			for k := 1; k <= 3; k++ {
				hw := NewS3HashWriter(algo, partSize)
				var states []*hasherState
				for i := 0; i < k; i++ {
					// odd write sizes, as the stream gives them
					part := data[i*partSize : (i+1)*partSize]
					hw.Write(part[:333])
					hw.Write(part[333:])
					st, err := hw.snapshot()
					if err != nil {
						t.Fatal(err)
					}
					states = append(states, st)
				}
				hr, err := restoreS3Hasher(algo, partSize, states)
				if err != nil {
					t.Fatal(err)
				}
				got := &S3HashWriter{S3Hasher: hr}
				got.Write(data[k*partSize:])

				if got.Count() != want.Count() || got.Size() != want.Size() {
					t.Fatalf("k=%d: %d parts, %d bytes; want %d, %d", k, got.Count(), got.Size(), want.Count(), want.Size())
				}
				for _, c := range []struct{ name, got, want string }{
					{"sum", got.Sum().Hex(), want.Sum().Hex()},
					{"md5", got.MD5Sum().Hex(), want.MD5Sum().Hex()},
					{"sum of sums", got.SumOfSums().Hex(), want.SumOfSums().Hex()},
					{"etag", got.ETag(), want.ETag()},
				} {
					if c.got != c.want {
						t.Errorf("k=%d: %s %s, want %s", k, c.name, c.got, c.want)
					}
				}
				for p := int32(1); p <= int32(want.Count()); p++ {
					if got.SumPart(p).Hex() != want.SumPart(p).Hex() || got.MD5SumPart(p).Hex() != want.MD5SumPart(p).Hex() ||
						got.PartSize(p) != want.PartSize(p) {
						t.Errorf("k=%d: part %d differs", k, p)
					}
				}
			}
		})
	}
}

// A snapshot is only of a whole part.
func TestS3HasherSnapshotNeedsAWholePart(t *testing.T) {
	hw := NewS3HashWriter(ChecksumAlgorithmSHA256, 1000)
	if _, err := hw.snapshot(); err == nil {
		t.Error("snapshot of nothing succeeded")
	}
	hw.Write(testData(1500, 1))
	if _, err := hw.snapshot(); err == nil {
		t.Error("snapshot inside a part succeeded")
	}
	if _, err := restoreS3Hasher(ChecksumAlgorithmSHA256, 1000, nil); err == nil {
		t.Error("restore of no parts succeeded")
	}
	if _, err := restoreS3Hasher(ChecksumAlgorithmSHA256, 1000, []*hasherState{{Full: []byte("junk")}}); err == nil {
		t.Error("restore of a bad state succeeded")
	}
}

// partMatches takes a part as the one recorded only if it is whole and
// has the recorded checksum, or, without one, the recorded MD5.
func TestPartMatches(t *testing.T) {
	pr := &partRecord{Checksum: "AAAAAA==", MD5: "0123456789abcdef0123456789abcdef"}
	for _, tc := range []struct {
		name string
		sp   serverPart
		want bool
	}{
		{"checksum", serverPart{size: 10, checksum: "AAAAAA=="}, true},
		{"other checksum", serverPart{size: 10, checksum: "AAAAAQ==", etag: `"0123456789abcdef0123456789abcdef"`}, false},
		{"short", serverPart{size: 9, checksum: "AAAAAA=="}, false},
		{"etag", serverPart{size: 10, etag: `"0123456789abcdef0123456789abcdef"`}, true},
		{"other etag", serverPart{size: 10, etag: `"0123456789abcdef0123456789abcdee"`}, false},
		{"multipart etag", serverPart{size: 10, etag: `"0123456789abcdef0123456789abcdef-2"`}, false},
	} {
		if got := partMatches(tc.sp, pr, 10); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
