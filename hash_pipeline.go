package main

// Parallel hashing for S3Hasher.
//
// S3Hasher keeps four running hashes over the same bytes: the full-body
// checksum, the per-part checksums, the full-body MD5 and the per-part MD5s.
// Run one after another on the goroutine that reads the data, throughput is
// 1/Σ(1/rateᵢ), and reading never overlaps hashing.  This is the problem, and
// the design, of the checksum engine in Elm's go/checksums package, ported
// here:
//
//   - Each of the four hashes runs in its own goroutine and receives the same
//     block, so throughput is set by the slowest hash rather than the sum.
//
//   - ReadFrom, which io.Copy and io.CopyBuffer use when present, reads
//     ahead into pooled blocks while earlier blocks are still being hashed,
//     overlapping I/O with hashing.
//
// The four hashes are independent and each sees every block in order, so the
// results are identical to the serial computation; fuzz_test.go checks that
// against a reference implementation.

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
)

// hashBlockSize is the unit ReadFrom reads and dispatches.  It is
// independent of the part size, so memory stays bounded at
// hashReadAhead blocks per hashing stream.
const hashBlockSize = 4 << 20 // 4 MiB

// hashReadAhead bounds the blocks a ReadFrom has in flight: being hashed,
// queued, or being read.
const hashReadAhead = 4

// parallelWriteMin is the smallest Write worth fanning out across
// goroutines; smaller writes are hashed inline, where the goroutine hand-off
// would cost more than it saves.
const parallelWriteMin = 32 << 10 // 32 KiB

var hashBlocks = NewBufferPool(hashBlockSize)

// sinks returns the four hash writers in a fixed order.
func (hr *S3Hasher) sinks() [4]func([]byte) {
	return [4]func([]byte){
		func(b []byte) { hr.full_algo.Write(b) },
		func(b []byte) { hr.algo_parts.Write(b) },
		func(b []byte) { hr.full_md5.Write(b) },
		func(b []byte) { hr.md5_parts.Write(b) },
	}
}

// write adds b to all four hashes, in parallel when b is large enough to be
// worth it.  It returns once every hash has consumed b, so the caller may
// reuse b, as io.Writer requires.
func (hr *S3Hasher) write(b []byte) (int, error) {
	sinks := hr.sinks()

	if len(b) < parallelWriteMin {
		for _, sink := range sinks {
			sink(b)
		}
		return len(b), nil
	}

	var wg sync.WaitGroup
	wg.Add(len(sinks) - 1)
	for _, sink := range sinks[1:] {
		go func(sink func([]byte)) {
			defer wg.Done()
			sink(b)
		}(sink)
	}
	sinks[0](b)
	wg.Wait()

	return len(b), nil
}

// hashBlock is one block read by readFrom, shared by the four hash actors.
type hashBlock struct {
	buf     []byte
	n       int
	pending atomic.Int32
}

// readFrom reads r to EOF, hashing as it goes, with reads overlapping the
// hashing of earlier blocks.  It returns once every byte read has been
// hashed.
//
// Each extra sink receives the same blocks, in order, in its own goroutine,
// alongside the four hashes; the streaming Sources use one to spool a part
// to a temporary file or memory in the same pass that hashes it.  The first
// error from an extra sink stops further reading and is returned; a read
// error from r takes precedence.
func (hr *S3Hasher) readFrom(r io.Reader, extra ...func([]byte) error) (int64, error) {
	var sinkErr atomic.Pointer[error]

	sinks := []func([]byte){}
	for _, s := range hr.sinks() {
		sinks = append(sinks, s)
	}
	for _, s := range extra {
		sinks = append(sinks, func(b []byte) {
			if sinkErr.Load() != nil {
				return
			}
			if err := s(b); err != nil {
				sinkErr.CompareAndSwap(nil, &err)
			}
		})
	}

	// slots bounds the blocks in flight
	slots := make(chan struct{}, hashReadAhead)

	release := func(blk *hashBlock) {
		if blk.pending.Add(-1) == 0 {
			hashBlocks.Put(blk.buf)
			<-slots
		}
	}

	var wg sync.WaitGroup
	queues := make([]chan *hashBlock, len(sinks))
	for i, sink := range sinks {
		queues[i] = make(chan *hashBlock, hashReadAhead)
		wg.Add(1)
		go func(sink func([]byte), q chan *hashBlock) {
			defer wg.Done()
			for blk := range q {
				sink(blk.buf[:blk.n])
				release(blk)
			}
		}(sink, queues[i])
	}

	var total int64
	var rerr error
	for sinkErr.Load() == nil {
		slots <- struct{}{}
		buf := hashBlocks.Get(hashBlockSize)
		buf = buf[:hashBlockSize]

		n, err := io.ReadFull(r, buf)
		if n > 0 {
			total += int64(n)
			blk := &hashBlock{buf: buf, n: n}
			blk.pending.Store(int32(len(queues)))
			for _, q := range queues {
				q <- blk
			}
		} else {
			hashBlocks.Put(buf)
			<-slots
		}

		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				rerr = err
			}
			break
		}
	}

	for _, q := range queues {
		close(q)
	}
	wg.Wait()

	if rerr == nil {
		if p := sinkErr.Load(); p != nil {
			rerr = *p
		}
	}

	return total, rerr
}
