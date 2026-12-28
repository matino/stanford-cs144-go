package reassembler_test

// Rules these tests encode (see the Checkpoint 1 handout):
//
//   - A byte is written to the stream as soon as every earlier byte is known.
//   - Capacity is one shared budget. A byte is accepted only if its index is
//     inside the window [BytesPushed, BytesPopped+capacity), so bytes buffered
//     in the stream plus bytes held by the Reassembler never exceed capacity.
//     Anything beyond the window is dropped, not remembered.
//   - Each held byte is stored once, however many pieces mention it.
//
// In the scenarios, letters spell out the stream: a=0, b=1, c=2, and so on.

import (
	"cmp"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matino/stanford-cs144-go/pkg/bytestream"
	"github.com/matino/stanford-cs144-go/pkg/reassembler"
)

// roomy is a capacity big enough that scenarios never run into it.
const roomy = 64

// env bundles what every test needs: the stream, the Reassembler writing into
// it, and everything the "application" has read out of the stream so far.
type env struct {
	t      *testing.T
	stream *bytestream.ByteStream
	re     *reassembler.Reassembler
	got    []byte
}

func newEnv(t *testing.T, capacity uint64) *env {
	t.Helper()
	stream := bytestream.New(capacity)
	return &env{t: t, stream: stream, re: reassembler.New(stream.Writer())}
}

// readUpTo pops at most n bytes from the stream, like an application would.
func (e *env) readUpTo(n uint64) {
	e.t.Helper()
	b, err := bytestream.ReadUpTo(e.stream.Reader(), n)
	require.NoError(e.t, err)
	e.got = append(e.got, b...)
}

// output reads whatever is still in the stream and returns every byte that has
// come out of it so far, in order.
func (e *env) output() string {
	e.t.Helper()
	e.readUpTo(math.MaxUint64)
	return string(e.got)
}

// state is a snapshot of everything observable except the stream's contents.
// Comparing whole structs gives one readable diff on failure.
type state struct {
	pending uint64 // bytes held by the Reassembler
	pushed  uint64 // bytes written to the stream so far
	closed  bool   // the stream has been closed
}

func (e *env) snapshot() state {
	return state{
		pending: e.re.BytesPending(),
		pushed:  e.stream.BytesPushed(),
		closed:  e.stream.IsClosed(),
	}
}

// An op is one step performed on an env.
type op func(*env)

func insert(index uint64, data string) op {
	return func(e *env) { e.re.Insert(index, []byte(data), false) }
}

func insertLast(index uint64, data string) op {
	return func(e *env) { e.re.Insert(index, []byte(data), true) }
}

func read(n uint64) op { return func(e *env) { e.readUpTo(n) } }

type scenario struct {
	name     string
	capacity uint64 // 0 means roomy
	ops      []op
	want     state
	output   string // every byte that comes out of the stream, in order
}

func runScenarios(t *testing.T, tests []scenario) {
	t.Helper()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, cmp.Or(tc.capacity, roomy))
			for _, o := range tc.ops {
				o(e)
			}

			require.Equal(t, tc.want, e.snapshot())
			assert.Equal(t, tc.output, e.output())
			// Once everything is read, the stream is finished iff it was closed.
			assert.Equal(t, tc.want.closed, e.stream.IsFinished())
		})
	}
}

func TestNew(t *testing.T) {
	e := newEnv(t, roomy)

	assert.Equal(t, state{}, e.snapshot())
	assert.Empty(t, e.output())
}

func TestOrdering(t *testing.T) {
	runScenarios(t, []scenario{
		{
			name:   "in order, one piece",
			ops:    []op{insert(0, "abc")},
			want:   state{pushed: 3},
			output: "abc",
		},
		{
			name:   "in order, two pieces",
			ops:    []op{insert(0, "abc"), insert(3, "def")},
			want:   state{pushed: 6},
			output: "abcdef",
		},
		{
			name: "empty piece at the start does nothing",
			ops:  []op{insert(0, "")},
			want: state{},
		},
		{
			name: "empty piece ahead of a gap does nothing",
			ops:  []op{insert(5, "")},
			want: state{},
		},
		{
			name: "piece ahead of a gap is held",
			ops:  []op{insert(3, "def")},
			want: state{pending: 3},
		},
		{
			name:   "piece after a gap stays held",
			ops:    []op{insert(6, "ghi"), insert(0, "abc")},
			want:   state{pushed: 3, pending: 3},
			output: "abc",
		},
		{
			name:   "filling the gap releases held pieces",
			ops:    []op{insert(6, "ghi"), insert(0, "abc"), insert(3, "def")},
			want:   state{pushed: 9},
			output: "abcdefghi",
		},
		{
			name: "reverse order: nothing is written before the first piece",
			ops:  []op{insert(6, "ghi"), insert(3, "def")},
			want: state{pending: 6},
		},
		{
			name:   "reverse order: first piece releases everything",
			ops:    []op{insert(6, "ghi"), insert(3, "def"), insert(0, "abc")},
			want:   state{pushed: 9},
			output: "abcdefghi",
		},
		{
			name:   "one byte at a time, shuffled",
			ops:    []op{insert(2, "c"), insert(0, "a"), insert(3, "d"), insert(1, "b")},
			want:   state{pushed: 4},
			output: "abcd",
		},
	})
}

func TestOverlaps(t *testing.T) {
	runScenarios(t, []scenario{
		{
			name:   "same piece twice is written once",
			ops:    []op{insert(0, "abc"), insert(0, "abc")},
			want:   state{pushed: 3},
			output: "abc",
		},
		{
			name: "same held piece twice is stored once",
			ops:  []op{insert(5, "fg"), insert(5, "fg")},
			want: state{pending: 2},
		},
		{
			name: "overlapping held pieces are stored once",
			ops:  []op{insert(2, "cde"), insert(3, "def")},
			want: state{pending: 4}, // c, d, e, f
		},
		{
			name:   "overlapping held pieces, then the gap is filled",
			ops:    []op{insert(2, "cde"), insert(3, "def"), insert(0, "ab")},
			want:   state{pushed: 6},
			output: "abcdef",
		},
		{
			name: "held piece inside a bigger held piece adds nothing",
			ops:  []op{insert(2, "cdef"), insert(3, "de")},
			want: state{pending: 4},
		},
		{
			name: "new piece bridges two held pieces",
			ops:  []op{insert(4, "ef"), insert(8, "ij"), insert(3, "defghi")},
			want: state{pending: 7}, // d..j
		},
		{
			name:   "bridged pieces are released together",
			ops:    []op{insert(4, "ef"), insert(8, "ij"), insert(3, "defghi"), insert(0, "abc")},
			want:   state{pushed: 10},
			output: "abcdefghij",
		},
		{
			name: "new piece swallows several held pieces",
			ops:  []op{insert(2, "c"), insert(4, "e"), insert(6, "g"), insert(1, "bcdefgh")},
			want: state{pending: 7}, // b..h
		},
		{
			name: "swallowed pieces are released with the first byte",
			ops: []op{
				insert(2, "c"), insert(4, "e"), insert(6, "g"),
				insert(1, "bcdefgh"), insert(0, "a"),
			},
			want:   state{pushed: 8},
			output: "abcdefgh",
		},
		{
			name:   "piece overlapping already written bytes contributes only the new ones",
			ops:    []op{insert(0, "abc"), insert(1, "bcd")},
			want:   state{pushed: 4},
			output: "abcd",
		},
		{
			name:   "piece entirely written already is ignored",
			ops:    []op{insert(0, "abcd"), insert(1, "bc")},
			want:   state{pushed: 4},
			output: "abcd",
		},
		{
			name:   "piece spanning written, new and held bytes",
			ops:    []op{insert(0, "ab"), insert(4, "ef"), insert(1, "bcdef")},
			want:   state{pushed: 6},
			output: "abcdef",
		},
		{
			// Bytes that were already written must leave no trace behind: once
			// the window has moved on, nothing may claim to know index 5.
			name:     "resending written bytes does not create phantom bytes later",
			capacity: 4,
			ops:      []op{insert(0, "ab"), insert(1, "bcd"), read(4), insert(4, "e")},
			want:     state{pushed: 5},
			output:   "abcde",
		},
	})
}

// With capacity c, the window of acceptable indices is
// [BytesPushed, BytesPopped+c).
func TestCapacity(t *testing.T) {
	runScenarios(t, []scenario{
		{
			name:     "piece longer than the capacity is truncated",
			capacity: 4,
			ops:      []op{insert(0, "abcdef")},
			want:     state{pushed: 4},
			output:   "abcd",
		},
		{
			name:     "piece beyond the window is dropped",
			capacity: 4,
			ops:      []op{insert(4, "efg")},
			want:     state{},
		},
		{
			name:     "dropped piece does not reappear later",
			capacity: 4,
			ops:      []op{insert(4, "efg"), insert(0, "abcd"), read(4)},
			want:     state{pushed: 4},
			output:   "abcd",
		},
		{
			name:     "piece straddling the window edge is truncated and held",
			capacity: 4,
			ops:      []op{insert(2, "cdef")},
			want:     state{pending: 2}, // c, d
		},
		{
			name:     "only the byte inside the window is held",
			capacity: 4,
			ops:      []op{insert(0, "ab"), insert(3, "def")},
			want:     state{pushed: 2, pending: 1}, // d
			output:   "ab",
		},
		{
			name:     "held byte is released, the dropped rest never was stored",
			capacity: 4,
			ops:      []op{insert(0, "ab"), insert(3, "def"), insert(2, "c")},
			want:     state{pushed: 4},
			output:   "abcd",
		},
		{
			name:     "unread bytes occupy the window",
			capacity: 4,
			ops:      []op{insert(0, "abcd"), insert(4, "efgh")},
			want:     state{pushed: 4},
			output:   "abcd",
		},
		{
			name:     "reading slides the window forward",
			capacity: 4,
			ops:      []op{insert(0, "abcd"), read(2), insert(4, "efgh")},
			want:     state{pushed: 6}, // only "ef" fits
			output:   "abcdef",
		},
		{
			name:     "after a read, pieces ahead of a gap fit in the window",
			capacity: 4,
			ops:      []op{insert(0, "abcd"), read(3), insert(5, "fg")},
			want:     state{pushed: 4, pending: 2},
			output:   "abcd",
		},
		{
			name:     "held bytes use up capacity too",
			capacity: 4,
			ops:      []op{insert(0, "a"), insert(3, "d"), insert(1, "bcde")},
			want:     state{pushed: 4}, // "e" is outside the window
			output:   "abcd",
		},
		{
			name:     "bytes dropped for lack of room are not remembered",
			capacity: 2,
			ops:      []op{insert(2, "c"), insert(0, "ab"), read(2)},
			want:     state{pushed: 2},
			output:   "ab",
		},
		{
			name:     "capacity 1 passes a stream through one byte at a time",
			capacity: 1,
			ops: []op{
				insert(0, "abc"), read(1), insert(1, "bc"), read(1), insert(2, "c"),
			},
			want:   state{pushed: 3},
			output: "abc",
		},
		{
			name:     "piece straddling the window end after a read keeps only what fits",
			capacity: 4,
			ops:      []op{insert(0, "abcd"), read(2), insert(5, "fgh")},
			want:     state{pushed: 4, pending: 1}, // window is [4,6): only f fits
			output:   "abcd",
		},
		{
			name:     "one piece spanning a wrap-around of the window",
			capacity: 4,
			ops:      []op{insert(0, "abc"), read(3), insert(3, "defg")},
			want:     state{pushed: 7},
			output:   "abcdefg",
		},
		{
			name:     "held bytes before and after a wrap-around are released together",
			capacity: 4,
			ops:      []op{insert(0, "abc"), read(3), insert(5, "fg"), insert(4, "e"), insert(3, "d")},
			want:     state{pushed: 7},
			output:   "abcdefg",
		},
	})
}

func TestLastPiece(t *testing.T) {
	runScenarios(t, []scenario{
		{
			name:   "last piece in order closes the stream",
			ops:    []op{insertLast(0, "abc")},
			want:   state{pushed: 3, closed: true},
			output: "abc",
		},
		{
			name:   "last piece after others closes the stream",
			ops:    []op{insert(0, "abc"), insertLast(3, "def")},
			want:   state{pushed: 6, closed: true},
			output: "abcdef",
		},
		{
			name: "last piece first: closing waits for the gap",
			ops:  []op{insertLast(3, "def")},
			want: state{pending: 3},
		},
		{
			name:   "last piece first: filling the gap closes the stream",
			ops:    []op{insertLast(3, "def"), insert(0, "abc")},
			want:   state{pushed: 6, closed: true},
			output: "abcdef",
		},
		{
			name:   "last piece among shuffled pieces",
			ops:    []op{insert(4, "e"), insertLast(5, "f"), insert(0, "abcd")},
			want:   state{pushed: 6, closed: true},
			output: "abcdef",
		},
		{
			name: "empty last piece closes an empty stream",
			ops:  []op{insertLast(0, "")},
			want: state{closed: true},
		},
		{
			name: "empty last piece ahead of a gap does not close",
			ops:  []op{insertLast(5, "")},
			want: state{},
		},
		{
			name:   "empty last piece closes once the gap is filled",
			ops:    []op{insertLast(5, ""), insert(0, "abcde")},
			want:   state{pushed: 5, closed: true},
			output: "abcde",
		},
		{
			name:     "last piece truncated by capacity does not close",
			capacity: 2,
			ops:      []op{insertLast(0, "abc")},
			want:     state{pushed: 2},
			output:   "ab",
		},
		{
			name:     "resending the truncated last piece closes the stream",
			capacity: 2,
			ops:      []op{insertLast(0, "abc"), read(2), insertLast(2, "c")},
			want:     state{pushed: 3, closed: true},
			output:   "abc",
		},
		{
			name:     "last piece beyond the window does not close",
			capacity: 2,
			ops:      []op{insertLast(5, "x"), insert(0, "ab")},
			want:     state{pushed: 2},
			output:   "ab",
		},
		{
			name:   "repeating the last piece changes nothing",
			ops:    []op{insertLast(0, "abc"), insertLast(0, "abc"), insert(1, "bc")},
			want:   state{pushed: 3, closed: true},
			output: "abc",
		},
	})
}

// Insert takes a []byte the caller owns, so it must copy what it keeps and
// must not write to it.
func TestInsertAndCallerSlice(t *testing.T) {
	t.Run("held piece is copied", func(t *testing.T) {
		e := newEnv(t, roomy)
		buf := []byte("def")
		e.re.Insert(3, buf, false)
		copy(buf, "XXX") // caller reuses its buffer
		insert(0, "abc")(e)

		assert.Equal(t, "abcdef", e.output())
	})

	t.Run("written piece is copied", func(t *testing.T) {
		e := newEnv(t, roomy)
		buf := []byte("abc")
		e.re.Insert(0, buf, false)
		copy(buf, "XXX")

		assert.Equal(t, "abc", e.output())
	})

	t.Run("caller's data is not modified", func(t *testing.T) {
		e := newEnv(t, 4)
		insert(2, "cd")(e) // held
		data := []byte("bcdefg")
		e.re.Insert(1, data, false) // overlaps held bytes, runs past capacity

		assert.Equal(t, "bcdefg", string(data))
	})
}

// TestRandomized replays random pieces of a random stream, much like a lossy
// network would, and checks the Reassembler against what must always hold.
// Pieces overlap, repeat, and often start beyond the window; the "application"
// reads random amounts. Seeds are fixed, so failures reproduce.
func TestRandomized(t *testing.T) {
	tests := []struct {
		inputLen int
		capacity uint64
		seed     int64
	}{
		{50, 8, 1},
		{200, 1, 2},
		{1000, 17, 3},
		{4096, 4096, 4}, // capacity >= input: nothing is ever dropped
		{5000, 64, 5},
	}

	for _, tc := range tests {
		t.Run(fmt.Sprintf("input=%d capacity=%d", tc.inputLen, tc.capacity), func(t *testing.T) {
			rd := rand.New(rand.NewSource(tc.seed))
			data := make([]byte, tc.inputLen)
			rd.Read(data)
			n, capacity := tc.inputLen, int(tc.capacity)

			e := newEnv(t, tc.capacity)
			const maxRounds = 200_000

			for round := 0; !e.stream.IsFinished(); round++ {
				require.Less(t, round, maxRounds, "stream never finished: no progress")

				// A random slice of the stream: usually near the window, sometimes anywhere.
				start := rd.Intn(n + 1)
				if rd.Intn(4) != 0 {
					frontier := int(e.stream.BytesPushed())
					start = min(n, max(0, frontier+rd.Intn(capacity+8)-4))
				}
				end := min(n, start+rd.Intn(2*capacity+1))
				e.re.Insert(uint64(start), slices.Clone(data[start:end]), end == n)

				// Bytes the Reassembler holds share the capacity with bytes in the stream.
				assert.LessOrEqual(t, e.re.BytesPending()+e.stream.BytesBuffered(), tc.capacity)
				// The stream closes exactly when every byte has been written.
				require.Equal(t, int(e.stream.BytesPushed()) == n, e.stream.IsClosed())

				// The application reads a random amount; it must always see a prefix of the data.
				e.readUpTo(uint64(rd.Intn(int(e.stream.BytesBuffered()) + 1)))
				require.Equal(t, string(data[:len(e.got)]), string(e.got))
			}

			assert.Equal(t, string(data), string(e.got))
			assert.Zero(t, e.re.BytesPending())
		})
	}
}
