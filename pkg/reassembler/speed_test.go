package reassembler_test

// The handout: "anything greater than 0.1 Gbit/s (100 megabits per second) is
// acceptable. A top-of-the-line Reassembler will achieve 10 Gbit/s."
//
// What is measured: a 10 MB random payload is cut into TCP-sized segments.
// Segments are shuffled within blocks of speedBlock, so they arrive out of
// order, and after each block the "application" reads everything out of the
// stream. Every block fits in the window, so nothing is dropped. Setup and the
// final comparison with the input are outside the timed region.
//
//	go test -run TestSpeed -v          # pass/fail against 0.1 Gbit/s, with numbers
//	go test -bench . -benchmem         # steadier numbers + allocations, for tuning
//
// Run this without -race: the test skips itself under the race detector.

import (
	"bytes"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matino/stanford-cs144-go/pkg/bytestream"
	"github.com/matino/stanford-cs144-go/pkg/reassembler"
)

const (
	speedInputLen = 10_000_000
	speedSegment  = 1460 // payload bytes per segment, like TCP over Ethernet
	speedBlock    = 16   // segments shuffled together between reads
	speedCapacity = 64 * 1024
	speedSeed     = 144
	minGbitPerSec = 0.1
)

// raceEnabled is set by race_test.go when built with -race. The race detector
// slows everything down by an order of magnitude, which can push a correct but
// unoptimised Reassembler under the 0.1 Gbit/s threshold.
var raceEnabled bool

type segment struct {
	index uint64
	data  []byte
	last  bool
}

// makeSegments returns the payload and its segments, shuffled block by block.
// The segments are sub-slices of the payload, so building them costs nothing
// during timing.
func makeSegments() ([]byte, []segment) {
	rd := rand.New(rand.NewSource(speedSeed))
	data := make([]byte, speedInputLen)
	rd.Read(data)

	segs := make([]segment, 0, speedInputLen/speedSegment+1)
	for i := 0; i < len(data); i += speedSegment {
		end := min(i+speedSegment, len(data))
		segs = append(segs, segment{index: uint64(i), data: data[i:end], last: end == len(data)})
	}
	for lo := 0; lo < len(segs); lo += speedBlock {
		block := segs[lo:min(lo+speedBlock, len(segs))]
		rd.Shuffle(len(block), func(i, j int) { block[i], block[j] = block[j], block[i] })
	}
	return data, segs
}

// transfer pushes all segments through a fresh Reassembler and appends what
// the application reads to out.
func transfer(segs []segment, out []byte) []byte {
	stream := bytestream.New(speedCapacity)
	re := reassembler.New(stream.Writer())
	r := stream.Reader()

	for i, s := range segs {
		re.Insert(s.index, s.data, s.last)

		if (i+1)%speedBlock == 0 || i == len(segs)-1 {
			for r.BytesBuffered() > 0 {
				view := r.Peek()
				out = append(out, view...)
				r.Pop(uint64(len(view)))
			}
		}
	}
	return out
}

func TestSpeed(t *testing.T) {
	if raceEnabled {
		t.Skip("speed is meaningless under the race detector; run without -race")
	}

	data, segs := makeSegments()
	out := make([]byte, 0, len(data))

	start := time.Now()
	out = transfer(segs, out)
	elapsed := time.Since(start)

	require.True(t, bytes.Equal(data, out), "mismatch between data inserted and data read")

	gbit := 8 * float64(len(data)) / elapsed.Seconds() / 1e9
	t.Logf("Reassembler with capacity=%d, segment=%d reached %.2f Gbit/s (%v)",
		speedCapacity, speedSegment, gbit, elapsed.Round(time.Millisecond))
	require.GreaterOrEqual(t, gbit, minGbitPerSec, "did not meet minimum speed")
}

// BenchmarkReassembler moves the same 10 MB payload per iteration. Use it to
// compare designs: `go test -bench . -benchmem`. "MB/s" is the interesting
// column (the course threshold is 12.5 MB/s); allocs/op shows how much garbage
// the design creates per 10 MB.
func BenchmarkReassembler(b *testing.B) {
	data, segs := makeSegments()
	out := make([]byte, 0, len(data))

	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		out = transfer(segs, out[:0])
	}

	if !bytes.Equal(data, out) {
		b.Fatal("mismatch between data inserted and data read")
	}
}
