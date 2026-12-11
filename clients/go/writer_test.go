package icecore

import (
	"bufio"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// deadlines counts a connection's SetWriteDeadline calls.
type deadlines struct {
	net.Conn
	n atomic.Int32
}

func (d *deadlines) SetWriteDeadline(t time.Time) error {
	d.n.Add(1)
	return d.Conn.SetWriteDeadline(t)
}

// Why: each frame was written alone, a writev of its own, with its write deadline set before and
// cleared after it (a fifth of the Go client's CPU in writev, 3.4% in the deadline's timer).
// Frames begun while a write is under way wait for it and then leave together, under one
// deadline: 100 frames that queued behind one write cost a few deadlines, not 200.
func TestFramesBegunDuringAWriteLeaveTogetherUnderOneDeadline(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	nc := &deadlines{Conn: a}
	c := newConn(nc)
	defer c.fail(io.EOF)
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() { // (the old writes block here till the node reads; the writer's do not)
			defer wg.Done()
			c.begin(kindAppend, make([]byte, 100), time.Now().Add(time.Minute), func(frame, error) {})
		}()
	}
	time.Sleep(100 * time.Millisecond) // (the first write blocks in the pipe meanwhile)
	if _, err := io.ReadFull(b, make([]byte, 100*113)); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if n := nc.n.Load(); n > 6 {
		t.Fatalf("%d write deadlines set for 100 frames", n)
	}
}

// Property, against a reference that writes each frame by encodeFrame in the order begun: from
// several goroutines at once, with deadlines on some, read back in random chunks, the bytes on
// the wire are those frames, each once, a goroutine's in the order it began them (a
// writer's batches go in order). Then the node closes the connection: every request begun is
// answered, once, and none is left pending.
func TestPropsWriterSendsEachFrameOnceInOrderAndCloseAnswersAll(t *testing.T) {
	for seed := uint64(0); seed < 32; seed++ {
		r := rand.New(rand.NewPCG(seed, 841))
		a, b := net.Pipe()
		c := newConn(a)
		goroutines := 1 + r.IntN(8)
		type sent struct {
			g   int
			raw []byte
		}
		var smu sync.Mutex
		byID := map[uint64]sent{}
		var answered atomic.Int32
		var wg sync.WaitGroup
		begun := make([]int, goroutines)
		for g := range goroutines {
			frames := 1 + r.IntN(50)
			begun[g] = frames
			sizes := make([]int, frames)
			dl := make([]bool, frames)
			for i := range sizes {
				sizes[i], dl[i] = 1+r.IntN(3000), r.IntN(2) == 0 // (net.Pipe blocks an empty write till a read)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i, n := range sizes {
					body := make([]byte, n)
					for j := range body {
						body[j] = byte(g + i + j)
					}
					var d time.Time
					if dl[i] {
						d = time.Now().Add(time.Minute)
					}
					smu.Lock() // (begun and noted as one step: the reference's order is the wire's)
					id, err := c.begin(kindAppend, body, d, func(_ frame, err error) {
						if err == nil {
							t.Errorf("seed %d: a request answered by a node that answers nothing", seed)
						}
						answered.Add(1)
					})
					if err == nil {
						byID[id] = sent{g, encodeFrame(kindAppend, id, body)}
					}
					smu.Unlock()
					if err != nil {
						t.Errorf("seed %d: begin: %v", seed, err)
						return
					}
				}
			}()
		}
		total := 0
		for _, n := range begun {
			total += n
		}
		// the node: reads every frame, in chunks of random size
		rr := rand.New(rand.NewPCG(seed, 1))
		br := bufio.NewReaderSize(chunks{b, rr}, 16)
		var wire [][]byte // (checked once every frame is begun: a begin may wait for these reads)
		for range total {
			var hdr [13]byte
			if _, err := io.ReadFull(br, hdr[:]); err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			f := make([]byte, 4+binary.LittleEndian.Uint32(hdr[:]))
			copy(f, hdr[:])
			if _, err := io.ReadFull(br, f[13:]); err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			wire = append(wire, f)
		}
		wg.Wait()
		last := make([]uint64, goroutines)
		for _, f := range wire {
			id := binary.LittleEndian.Uint64(f[5:])
			s, ok := byID[id]
			delete(byID, id)
			if !ok {
				t.Fatalf("seed %d: frame %d not begun, or sent twice", seed, id)
			}
			if string(f) != string(s.raw) {
				t.Fatalf("seed %d: frame %d is not encodeFrame's", seed, id)
			}
			if id <= last[s.g] {
				t.Fatalf("seed %d: goroutine %d's frame %d after its %d", seed, s.g, id, last[s.g])
			}
			last[s.g] = id
		}
		b.Close()
		for start := time.Now(); int(answered.Load()) < total && time.Since(start) < 10*time.Second; {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(10 * time.Millisecond) // (none answered twice meanwhile)
		if int(answered.Load()) != total {
			t.Fatalf("seed %d: %d of %d requests answered", seed, answered.Load(), total)
		}
		c.mu.Lock()
		left := len(c.pending)
		c.mu.Unlock()
		if left != 0 {
			t.Fatalf("seed %d: %d requests left pending past the close", seed, left)
		}
	}
}

// chunks reads at most a random 1..64 bytes a call.
type chunks struct {
	r   io.Reader
	rng *rand.Rand
}

func (c chunks) Read(p []byte) (int, error) {
	return c.r.Read(p[:min(len(p), 1+c.rng.IntN(64))])
}
