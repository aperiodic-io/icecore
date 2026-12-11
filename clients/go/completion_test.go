package icecore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Why: each append ran a goroutine that waited for its answer, and each frame another (13%
// of the Go client's CPU in those goroutines, 6% in growing their stacks, a quarter in the
// scheduler handing over to them). The connection's reader answers them: 200 appends in flight
// to a node that answers nothing run no goroutine each.
func TestAppendsInFlightRunNoGoroutineEach(t *testing.T) {
	addr, _ := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		if kind == kindControl {
			return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"addr":""}]}`), true
		}
		return 0, nil, false
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.RPCTimeout = time.Minute
	p := cl.Producer("s", "warm")
	p.Send(0, nil, []byte("e"))
	if err := p.Flush(context.Background()); err != nil { // (dialled, asked: the connection's own goroutines run)
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	before := runtime.NumGoroutine()
	for w := range 200 {
		p := cl.Producer("s", fmt.Sprint(w))
		p.asked = true // (its node is 0, the only one)
		p.Send(0, nil, []byte("e"))
		if err := p.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if n := runtime.NumGoroutine() - before; n > 10 {
		t.Fatalf("%d goroutines more for 200 appends in flight", n)
	}
}

// Property, against a reference that counts each append's answers and keeps each writer's
// order: appends of several writers queued on one connection at once, with a window of 1..8
// frames and a timeout of 15..40 ms, to a node that answers each frame after a while, with an
// error, with an ack too few, or never (its timeout then drops the connection), and that the
// test may close midway. Every append is answered exactly once; a writer's appends reach the
// node in its order; each frame's slot is freed, whether answered, timed out or closed;
// nothing is left waiting or pending.
func TestPropsEveryAppendIsAnsweredOnceInWriterOrder(t *testing.T) {
	for seed := uint64(0); seed < 40; seed++ {
		r, nr := rand.New(rand.NewPCG(seed, 826)), rand.New(rand.NewPCG(seed, 1)) // (the node's own)
		var rmu, wmu sync.Mutex
		var wire [][2]byte // (writer, seq) as the node read them
		addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
			parts := [][]byte{body}
			if kind == kindAppendMany {
				parts = nil
				for b := body; len(b) > 0; b = b[4+binary.LittleEndian.Uint32(b):] {
					parts = append(parts, b[4:4+binary.LittleEndian.Uint32(b)])
				}
			}
			wmu.Lock()
			for _, p := range parts {
				wire = append(wire, [2]byte{p[1], p[2]})
			}
			wmu.Unlock()
			rmu.Lock()
			fate, d := nr.IntN(40), time.Duration(nr.IntN(2000))*time.Microsecond
			rmu.Unlock()
			time.Sleep(d)
			acks := bytes.Repeat([]byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0}, len(parts))
			switch fate {
			case 0:
				return 0, nil, false
			case 1:
				return kindError, []byte("no"), true
			case 2:
				return kindAck, acks[10:], true
			}
			return kindAck, acks, true
		})
		cl, err := Connect([]string{addr}, "tok")
		if err != nil {
			t.Fatal(err)
		}
		cl.AppendWindow = 1 + r.IntN(8)
		cl.RPCTimeout = time.Duration(15+r.IntN(25)) * time.Millisecond
		c, err := cl.link(context.Background(), 0, time.Now().Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		writers, each := 1+r.IntN(6), 1+r.IntN(60)
		closeAt := -1
		if r.IntN(3) == 0 {
			closeAt = r.IntN(writers * each)
		}
		var amu sync.Mutex
		answers := make([][]int, writers)
		var queued atomic.Int32
		var wg sync.WaitGroup
		for w := range writers {
			answers[w] = make([]int, each)
			wg.Add(1)
			go func() {
				defer wg.Done()
				for s := range each {
					cl.queue(0, c, []byte{2, byte(w), byte(s)}, func(answer) {
						amu.Lock()
						answers[w][s]++
						amu.Unlock()
					})
					if int(queued.Add(1)) == closeAt {
						c.fail(errors.New("closed by the test"))
					}
				}
			}()
		}
		wg.Wait()
		told := func() (n int) {
			amu.Lock()
			defer amu.Unlock()
			for _, a := range answers {
				for _, k := range a {
					n += min(k, 1)
				}
			}
			return n
		}
		for start := time.Now(); told() < writers*each && time.Since(start) < 10*time.Second; {
			time.Sleep(time.Millisecond)
		}
		c.fail(errors.New("closed at the end"))
		time.Sleep(20 * time.Millisecond) // (none answered twice meanwhile)
		amu.Lock()
		for w, a := range answers {
			for s, k := range a {
				if k != 1 {
					t.Fatalf("seed %d: writer %d's append %d answered %d times", seed, w, s, k)
				}
			}
		}
		amu.Unlock()
		c.qmu.Lock()
		out, waiting := c.out, len(c.waiting)
		c.qmu.Unlock()
		c.mu.Lock()
		pending := len(c.pending)
		c.mu.Unlock()
		if out != 0 || waiting != 0 || pending != 0 {
			t.Fatalf("seed %d: %d frames unanswered, %d appends waiting, %d requests pending", seed, out, waiting, pending)
		}
		wmu.Lock()
		last := map[byte]int{}
		for _, p := range wire {
			if s, ok := last[p[0]]; ok && int(p[1]) <= s {
				t.Fatalf("seed %d: writer %d's append %d reached the node after its %d", seed, p[0], p[1], s)
			}
			last[p[0]] = int(p[1])
		}
		wmu.Unlock()
		cl.Close()
	}
}
