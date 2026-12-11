package icecore

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"
)

var sink []byte

// allocated is the bytes f allocates a run, over 5 runs. (testing.AllocsPerRun counts a
// megabyte's allocation as one or two from run to run: the bytes are exact.)
func allocated(f func()) uint64 {
	f()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	for range 5 {
		f()
	}
	runtime.ReadMemStats(&b)
	return (b.TotalAlloc - a.TotalAlloc) / 5
}

// atMostOnce fails unless f allocates no more than its result's bytes, to a couple of pages (one
// allocation of the right size, not a buffer grown by doubling).
func atMostOnce(t *testing.T, what string, f func() []byte) {
	t.Helper()
	n := len(f())
	if got := allocated(func() { sink = f() }); got > uint64(n)+16<<10 {
		t.Errorf("%s: %d bytes allocated for %d", what, got, n)
	}
}

// marketBatch is a full batch of the market-data benchmark's events: 4,096 of 200 bytes.
func marketBatch() []pending {
	evs := make([]pending, MaxBatchEvents)
	for i := range evs {
		evs[i] = pending{time: uint64(i), payload: bytes.Repeat([]byte{byte(i)}, 200)}
	}
	return evs
}

// Why: a saturated Go producer spent a fifth of its CPU growing slices (the market-data
// benchmark's PR #4 profile: growslice 21%, its memmove and memclr the top two): a 1 MiB batch
// grown from 4 bytes by doubling is copied about twice and zeroed on the way. Its size is known
// before the first byte, so it takes one allocation.
func TestABatchIsEncodedIntoOneAllocation(t *testing.T) {
	evs, log := marketBatch(), logID{"md.quotes", "shard-0", 1}
	atMostOnce(t, "a batch", func() []byte {
		b, err := encodeBatch(log, 0, evs, Uncompressed)
		if err != nil {
			t.Fatal(err)
		}
		return b
	})
}

// Why: an AppendMany frame carries up to a frame's bytes of appends; grown from nothing it
// copied each of them about twice.
func TestAnAppendManyBodyIsOneAllocation(t *testing.T) {
	parts := [][]byte{make([]byte, 300<<10), make([]byte, 500<<10), make([]byte, 200<<10)}
	atMostOnce(t, "an AppendMany body", func() []byte { return encodeAppendMany(parts) })
}

// Why: a feed's subscriber parses every batch it reads; 4,096 events appended to slices grown
// from nil were a quarter of the client's slice growth. The count is in the header.
func TestParsingABatchGrowsNoSlice(t *testing.T) {
	b, err := encodeBatch(logID{"md.quotes", "shard-0", 1}, 0, marketBatch(), Uncompressed)
	if err != nil {
		t.Fatal(err)
	}
	// the batch, its magic, stream and writer names, its events and their keys
	if n := testing.AllocsPerRun(5, func() { _, _ = parseBatch(b) }); n > 6 {
		t.Errorf("%v allocations per batch, want at most 6", n)
	}
}

// writes is the buffers of one frame, as the writer hands them on.
type writes [][]byte

// Why: a frame's body is a batch of up to 1 MiB; copying it behind its 13-byte header before the
// write was one more copy of every byte sent. The header goes first and the body as it is.
func TestAFramesBodyIsWrittenFromTheCallersBytes(t *testing.T) {
	body := make([]byte, 1<<20)
	nc := &recorded{written: make(chan []byte, 2), closed: make(chan struct{})}
	c := newConn(nc)
	defer c.fail(io.EOF)
	c.mu.Lock()
	c.queue(kindAppend, 7, body, time.Time{})
	c.mu.Unlock()
	hdr, got := <-nc.written, <-nc.written
	if !bytes.Equal(append(hdr, got...), encodeFrame(kindAppend, 7, body)) {
		t.Fatal("not the frame encodeFrame makes")
	}
	if &got[0] != &body[0] {
		t.Fatal("the body copied; want the header, then the body itself")
	}
}

// recorded is a connection that hands on each write's bytes (net.Buffers writes a buffer a
// Write to what is not a socket), and reads nothing until closed.
type recorded struct {
	net.Conn
	written chan []byte
	closed  chan struct{}
	once    sync.Once
}

func (r *recorded) Write(b []byte) (int, error)      { r.written <- b; return len(b), nil }
func (r *recorded) Read([]byte) (int, error)         { <-r.closed; return 0, io.EOF }
func (r *recorded) Close() error                     { r.once.Do(func() { close(r.closed) }); return nil }
func (r *recorded) SetWriteDeadline(time.Time) error { return nil }

// Why: each batch's events were appended to a slice grown from nil (Put's growslice); the
// producer's buffer is the same size batch after batch, so it keeps it.
func TestAProducerKeepsItsEventBufferAcrossBatches(t *testing.T) {
	cl, err := Connect([]string{"tcp://127.0.0.1:1"}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.AppendDeadline = time.Minute
	p := cl.Producer("s", "w")
	for range 100 {
		p.Send(0, nil, []byte("an event"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(p.events) != 0 || cap(p.events) < 100 {
		t.Fatalf("after a flush: %d events buffered in room for %d; want none in room for 100", len(p.events), cap(p.events))
	}
}

// BenchmarkProducerAndSubscriberPath is a full batch of the market-data benchmark's events
// through the client's CPU path: buffered, encoded, framed as two appends of an AppendMany,
// written, and parsed as a subscriber parses it (the perf gate's Go SDK row).
func BenchmarkProducerAndSubscriberPath(b *testing.B) {
	cl, err := Connect([]string{"tcp://127.0.0.1:1"}, "tok")
	if err != nil {
		b.Fatal(err)
	}
	p := cl.Producer("md.quotes", "shard-0")
	p.SetCompression(false)
	payload := bytes.Repeat([]byte("q"), 200)
	b.SetBytes(int64(MaxBatchEvents * len(payload)))
	var w writes
	var hdr [13]byte
	for range b.N {
		for i := range MaxBatchEvents {
			p.Send(uint64(i), nil, payload)
		}
		batch, err := encodeBatch(p.log, p.nextSeq, p.events, p.codec)
		if err != nil {
			b.Fatal(err)
		}
		p.events, p.bytes = p.events[:0], 0
		app := encodeAppend(2, batch)
		many := encodeAppendMany([][]byte{app, app})
		w = append(w[:0], appendHeader(hdr[:0], kindAppendMany, 1, len(many)), many)
		if _, err := parseBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
}

// Why: a batch comes from a node or the network; one cut short in the identity after its
// header claimed 2^32-16 events was sized from that count before the header was checked, and
// the client ran out of memory on 36 bytes (for every format: the compressed one's columns too).
func TestABatchCutShortAfterItsCountIsRefusedWithoutSizingAnything(t *testing.T) {
	for _, magic := range []string{"PCB3", "PCZ5"} {
		b := []byte(magic)
		for _, n := range []string{"s", "w"} {
			b = binary.LittleEndian.AppendUint16(b, uint16(len(n)))
			b = append(b, n...)
		}
		b = binary.LittleEndian.AppendUint64(b, 0)          // epoch
		b = binary.LittleEndian.AppendUint64(b, 0)          // first
		b = binary.LittleEndian.AppendUint32(b, 0xFFFFFFF0) // count
		b = append(b, 0, 0)                                 // 2 of the identity's 8 bytes
		b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
		if got := allocated(func() { _, _ = parseBatch(b) }); got > 1<<10 {
			t.Errorf("%s: %d bytes allocated for a %d-byte batch", magic, got, len(b))
		}
		if _, err := parseBatch(b); err == nil {
			t.Errorf("%s: a truncated batch was taken", magic)
		}
	}
}

// Why: a batch in flight is held for its retries, its length counted against MaxInFlightBytes;
// a compressed one in a buffer sized for its payloads uncompressed held their size, not its own.
func TestACompressedBatchHoldsItsOwnSize(t *testing.T) {
	evs := marketBatch() // (each payload one repeated byte: compresses well)
	for _, c := range []BatchCodec{Zstd, LZ4} {
		b, err := encodeBatch(logID{"md.quotes", "shard-0", 1}, 0, evs, c)
		if err != nil {
			t.Fatal(err)
		}
		if cap(b) > len(b)+8<<10 {
			t.Errorf("codec %d: a %d-byte batch holds %d", c, len(b), cap(b))
		}
	}
}
