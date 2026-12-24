package main

// Where each part boundary falls in a volume's tar stream.
//
// A volume is uploaded in parts of exactly -part-size bytes, so the end of
// part k is byte k*-part-size of the tar stream.  For a later attempt to
// carry the upload on from there (see adopt.go) it needs to know what the
// stream holds up to that byte, and how to write the rest of whatever the
// byte falls in: the member records written so far, and, when the boundary
// falls inside a member, enough to finish that member exactly as the first
// attempt would have.  volWriter sits at the end of the tar stream and
// sees every byte, so it is where each boundary is noticed, and where the
// hashes that have to be saved at a boundary are fed: the volume's SHA-256,
// and the SHA-256 of the member whose data is being written.

import (
	"archive/tar"
	"bytes"
	"fmt"
	"hash"
	"io"

	"github.com/stanford-rc/s3up/internal/packmanifest"
	"github.com/stanford-rc/s3up/internal/s3src"
)

// element is the part of a volume's tar stream being written: a member,
// from its header to the end of its data, or the end-of-archive trailer.
type element struct {
	start   int64 // where its header, or the trailer, starts
	hdrSize int64
	size    int64
	trailer bool

	// the member: one planned in this attempt, or one an earlier
	// attempt left half written and this one is finishing
	m        *plannedMember
	straddle *straddleRecord
}

// dataStart is where e's data starts.
func (e *element) dataStart() int64 { return e.start + e.hdrSize }

// volWriter is the end of a volume's tar stream.  It counts the bytes
// written, feeds the volume's SHA-256 and the data of the member being
// written to their hashes, and calls boundary each time the stream reaches
// a multiple of partSize.
type volWriter struct {
	w io.Writer
	n int64 // the stream's length so far, counted from the volume's start

	volHash hash.Hash // may be nil

	// the member whose data spans [dataStart, dataEnd), and its hash
	memberHash         hash.Hash
	dataStart, dataEnd int64

	// elem is what is being written, for boundary to describe
	elem *element

	partSize int64
	boundary func(at int64) // may be nil
}

func (c *volWriter) Write(b []byte) (int, error) {
	written := 0
	for len(b) > 0 {
		// split the write at a boundary, so that the hashes hold
		// exactly the bytes up to it when it is noted
		chunk := b
		if c.boundary != nil {
			if room := (c.n/c.partSize+1)*c.partSize - c.n; int64(len(chunk)) > room {
				chunk = chunk[:room]
			}
		}
		k, err := c.w.Write(chunk)
		c.feed(chunk[:k])
		c.n += int64(k)
		written += k
		if err != nil {
			return written, err
		}
		if c.boundary != nil && c.n%c.partSize == 0 {
			c.boundary(c.n)
		}
		b = b[k:]
	}
	return written, nil
}

// feed adds b, the bytes just past c.n, to the hashes that cover them.
func (c *volWriter) feed(b []byte) {
	if c.volHash != nil {
		c.volHash.Write(b)
	}
	if c.memberHash == nil {
		return
	}
	lo, hi := c.n, c.n+int64(len(b))
	if lo < c.dataStart {
		lo = c.dataStart
	}
	if hi > c.dataEnd {
		hi = c.dataEnd
	}
	if lo < hi {
		c.memberHash.Write(b[lo-c.n : hi-c.n])
	}
}

// beginMember notes that m's header is next.  Its header starts where the
// padding of whatever came before it ends.
func (c *volWriter) beginMember(m *plannedMember) {
	c.elem = &element{start: padded(c.n), hdrSize: m.hdrSize, size: m.size, m: m}
}

// beginTrailer notes that the end-of-archive trailer is next.
func (c *volWriter) beginTrailer() {
	c.elem = &element{start: padded(c.n), trailer: true}
}

// beginData notes that the current member's data starts here, hashed by h.
func (c *volWriter) beginData(h hash.Hash) error {
	e := c.elem
	if c.n != e.dataStart() {
		return fmt.Errorf("its header is %d bytes, not the %d planned", c.n-e.start, e.hdrSize)
	}
	c.setData(h, e.dataStart(), e.dataStart()+e.size)
	return nil
}

func (c *volWriter) setData(h hash.Hash, start, end int64) {
	c.memberHash, c.dataStart, c.dataEnd = h, start, end
}

// endData notes that the current member's data is all written.
func (c *volWriter) endData() { c.memberHash = nil }

// zeros writes n zero bytes, the padding or trailer tar would.
func (c *volWriter) zeros(n int64) error {
	_, err := io.CopyN(c, zeroReader{}, n)
	return err
}

type zeroReader struct{}

func (zeroReader) Read(b []byte) (int, error) {
	clear(b)
	return len(b), nil
}

// straddleRecord describes a member that a part boundary falls inside,
// enough for a later attempt to write the rest of it exactly as this one
// would have.
type straddleRecord struct {
	// Member is its record, less its SHA-256; Offset is where its data
	// starts
	Member packmanifest.MemberRecord `json:"member"`

	// Path is the file it is read from, or Object the source object
	Path   []byte        `json:"path,omitempty"`
	Object *s3src.Object `json:"object,omitempty"`

	// HeaderStart is where its header starts.  Header is the header's
	// bytes, when the boundary falls inside it, and SHA256 the state of
	// the data's SHA-256 when it falls inside the data.
	HeaderStart int64  `json:"header_start"`
	Header      []byte `json:"header,omitempty"`
	SHA256      []byte `json:"sha256_state,omitempty"`
}

// boundaryState is what the tar stream holds at a part boundary: the
// builder's half of a part record.
type boundaryState struct {
	part   int32
	offset int64

	// the volume's SHA-256 so far, if the builder keeps one
	volHash []byte

	// members are the member records added since the last boundary
	members []packmanifest.MemberRecord

	// end is where whatever the boundary falls in ends, and where a
	// fresh tar.Writer can carry on: the end of a member's padding, or
	// the boundary itself if it falls between members.  closed is set
	// when it falls inside the trailer, so that nothing more can follow.
	end      int64
	closed   bool
	straddle *straddleRecord
}

// tarHeaderBytes returns the bytes WriteHeader emits for hdr.
func tarHeaderBytes(hdr *tar.Header) ([]byte, error) {
	var buf bytes.Buffer
	if err := tar.NewWriter(&buf).WriteHeader(hdr); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// describeBoundary says what the stream holds at the boundary at, for
// volume v, given the member records bv holds so far and how many of them
// earlier boundaries have already described.
func describeBoundary(c *volWriter, at int64, v *plannedVolume, bv *builtVolume, sentMembers int) (*boundaryState, error) {
	st := &boundaryState{
		part:    int32(at / c.partSize),
		offset:  at,
		members: append([]packmanifest.MemberRecord(nil), bv.members[sentMembers:]...),
		end:     at,
	}
	if c.volHash != nil {
		var err error
		if st.volHash, err = marshalHash(c.volHash); err != nil {
			return nil, err
		}
	}

	e := c.elem
	switch {
	case e == nil || at == e.start:
		// between members
	case at < e.start:
		// in the padding after the last member written
		st.end = e.start
	case e.trailer:
		st.end, st.closed = e.start+tarTrailer, true
	default:
		st.end = padded(e.dataStart() + e.size)
		var sr straddleRecord
		if e.straddle != nil {
			sr = *e.straddle
			sr.Header, sr.SHA256 = nil, nil
		} else {
			sr = straddleRecord{
				Member: *newMemberRecord(v, e.m, e.dataStart(), nil),
				Object: e.m.obj,
			}
			if e.m.obj == nil {
				sr.Path = []byte(e.m.path)
			}
		}
		sr.Member.SHA256 = ""
		sr.HeaderStart = e.start
		if at <= e.dataStart() {
			hdr := e.straddle.headerOrNil()
			if e.m != nil {
				var err error
				if hdr, err = tarHeaderBytes(e.m.hdr); err != nil {
					return nil, err
				}
			}
			if int64(len(hdr)) != e.hdrSize {
				return nil, fmt.Errorf("the header of %s is %d bytes, not the %d planned",
					sr.Member.Key, len(hdr), e.hdrSize)
			}
			sr.Header = hdr
		} else {
			if c.memberHash == nil {
				return nil, fmt.Errorf("the data of %s is not being hashed", sr.Member.Key)
			}
			var err error
			if sr.SHA256, err = marshalHash(c.memberHash); err != nil {
				return nil, err
			}
		}
		st.straddle = &sr
	}
	return st, nil
}

// headerOrNil is the header a straddle record holds, or nil.
func (s *straddleRecord) headerOrNil() []byte {
	if s == nil {
		return nil
	}
	return s.Header
}
