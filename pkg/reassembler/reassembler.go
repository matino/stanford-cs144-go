package reassembler

import (
	"github.com/matino/stanford-cs144-go/pkg/bytestream"
)

type Reassembler struct {
	stream bytestream.Writer

	buffer []byte
	seen   []bool

	lastIndex *uint64
}

func New(stream bytestream.Writer) *Reassembler {
	return &Reassembler{
		stream: stream,
		buffer: make([]byte, stream.AvailableCapacity()),
		seen:   make([]bool, stream.AvailableCapacity()),
	}
}

func (r *Reassembler) BytesPending() uint64 {
	var pending uint64

	for _, seen := range r.seen {
		if seen {
			pending++
		}
	}

	return pending
}

func (r *Reassembler) Insert(index uint64, data []byte, isLast bool) {
	if r.stream.IsClosed() {
		return
	}

	// Update the last index of the stream that it's known now
	if isLast {
		r.lastIndex = new(index + uint64(len(data)))
	}

	r.copy(index, data)

	r.flush()

	// Close the stream, if we wrote all its bytes
	if r.lastIndex != nil && r.stream.BytesPushed() >= *r.lastIndex {
		r.stream.Close()
	}
}

func (r *Reassembler) windowStart() uint64 {
	return r.stream.BytesPushed()
}

func (r *Reassembler) windowEnd() uint64 {
	return r.stream.BytesPushed() + r.stream.AvailableCapacity()
}

func (r *Reassembler) copy(index uint64, data []byte) {
	lo := max(index, r.windowStart())
	hi := min(index+uint64(len(data)), r.windowEnd())

	if lo >= hi {
		return
	}

	data = data[lo-index : hi-index]

	for i := uint64(0); i < uint64(len(data)); i++ {
		pos := (lo + i) % uint64(len(r.buffer))
		r.buffer[pos] = data[i]
		r.seen[pos] = true
	}
}

func (r *Reassembler) flush() {
	start, end := r.windowStart(), r.windowStart()
	for end < r.windowEnd() && r.seen[end%uint64(len(r.seen))] {
		end++
	}

	if start == end {
		return
	}

	// Write the chunk to the stream
	startIdx := start % uint64(len(r.buffer))
	n := end - start
	room := uint64(len(r.buffer)) - startIdx
	if n > room {
		r.stream.Push(r.buffer[startIdx:len(r.buffer)])
		r.stream.Push(r.buffer[:n-room])
	} else {
		r.stream.Push(r.buffer[startIdx : startIdx+n])
	}

	// Mark this chunk as not seen
	for i := start; i < end; i++ {
		r.seen[i%uint64(len(r.seen))] = false
	}
}
