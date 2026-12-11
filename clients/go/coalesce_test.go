package icecore

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

// a producer whose node is answer: each attempt's bytes are recorded in sent, in the order sent
func faked(t *testing.T, answer func(b []byte) error) (*Producer, func() [][]byte) {
	cl, err := Connect([]string{"tcp://127.0.0.1:1"}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	p := cl.Producer("s", "w")
	p.asked = true
	var mu sync.Mutex
	var sent [][]byte
	p.gate.appendFn = func(b []byte) error {
		mu.Lock()
		sent = append(sent, b)
		mu.Unlock()
		return answer(b)
	}
	return p, func() [][]byte {
		mu.Lock()
		defer mu.Unlock()
		return append([][]byte(nil), sent...)
	}
}

// Why: with no linger a batch grew only while the window was full, so at 128 batches a burst of
// Send-then-Flush went as thousands of tiny batches and saturated each node's runtime thread
// (market-data benchmark: replay p99 18 → 76 ms, saturation 684k → 54k msg/s). While
// CoalesceAt appends are unanswered, the burst's sends join one batch.
func TestABurstWithoutLingerWhileTheWindowIsBusyGoesAsFewBatches(t *testing.T) {
	p, sent := faked(t, func([]byte) error { time.Sleep(2 * time.Millisecond); return nil })
	const n = 2000
	for i := 0; i < n; i++ {
		p.Send(0, nil, []byte("tick"))
		if err := p.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := len(sent()); got > n/20 {
		t.Fatalf("%d sends went as %d batches; want at most %d", n, got, n/20)
	}
}

// Why: a burst after an idle while sent its first CoalesceAt Flushes as batches of one each, and
// steady state at rate × ack time / CoalesceAt events a batch (external benchmark: about 5 at
// 20k msg/s a producer). From the first unanswered append, only a burst's first Flush goes
// alone: the rest join one batch, sent when it is answered.
func TestABurstSendsItsFirstFlushAloneAndTheRestAsOneBatch(t *testing.T) {
	p, sent := faked(t, func([]byte) error { time.Sleep(100 * time.Millisecond); return nil })
	for burst := 0; burst < 2; burst++ {
		for i := 0; i < 50; i++ {
			p.Send(0, nil, []byte("tick"))
			if err := p.Flush(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if err := p.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	var got []int
	for _, b := range sent() {
		bt, err := parseBatch(b)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, len(bt.events))
	}
	if fmt.Sprint(got) != "[1 49 1 49]" {
		t.Fatalf("two bursts of 50 went as batches of %v; want [1 49 1 49]", got)
	}
}

// Why: coalescing must not add latency at low load: a Flush while fewer than CoalesceAt appends
// are unanswered sends its batch at once, as its own batch, and one with the window idle too.
func TestAFlushBelowCoalesceAtGoesAtOnce(t *testing.T) {
	release := make(chan struct{})
	p, sent := faked(t, func([]byte) error { <-release; return nil })
	defer close(release)
	for i := 0; i < CoalesceAt; i++ {
		p.Send(0, nil, []byte("tick"))
		if err := p.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for len(sent()) != i+1 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if len(sent()) != i+1 || p.InFlight() != i+1 {
			t.Fatalf("flush %d: %d sent, %d in flight; want each at once", i, len(sent()), p.InFlight())
		}
	}
}

// Why: a batch's identity is (writer, epoch, first_seq) and a retry must be its very bytes, or a
// node takes it for a conflict or stores it twice. Against a reference that keeps every event
// sent in order: the batches sent, merged or not, cover the events exactly once in order, in
// contiguous sequence ranges; every attempt of a range is byte-identical; each fits the batch
// limits. The node answers each attempt after a random while, sometimes with a lost answer (the
// batch is sent again in its place).
func TestMergedBatchesKeepIdentityAndOrderAcrossRetries(t *testing.T) {
	for seed := uint64(0); seed < 24; seed++ {
		r := rand.New(rand.NewPCG(seed, 7))
		var rmu sync.Mutex
		p, sent := faked(t, func([]byte) error {
			rmu.Lock()
			d, lost := time.Duration(r.IntN(3000))*time.Microsecond, r.IntN(8) == 0
			rmu.Unlock()
			time.Sleep(d)
			if lost {
				return errors.New("an answer lost")
			}
			return nil
		})
		p.SetCompression(seed%2 == 0)
		var want [][]byte
		for i, sends := 0, 200+r.IntN(800); i < sends; i++ {
			rmu.Lock()
			k, big := 1+r.IntN(3), r.IntN(50) == 0
			rmu.Unlock()
			for j := 0; j < k; j++ {
				payload := []byte{byte(len(want)), byte(len(want) >> 8), byte(seed)}
				if big {
					payload = append(payload, make([]byte, 300<<10)...)
				}
				want = append(want, payload)
				p.Send(0, nil, payload)
			}
			for {
				if err := p.Flush(context.Background()); err == nil {
					break
				} else if !errors.Is(err, ErrStillInFlight) {
					t.Fatalf("seed %d: %v", seed, err)
				}
			}
		}
		for {
			if err := p.Sync(context.Background()); err == nil {
				break
			} else if !errors.Is(err, ErrStillInFlight) {
				t.Fatalf("seed %d: %v", seed, err)
			}
		}
		byFirst := map[uint64][]byte{}
		var got [][]byte
		var next uint64
		for _, b := range sent() {
			bt, err := parseBatch(b)
			if err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			if bt.log != p.log {
				t.Fatalf("seed %d: a batch of %v, want %v", seed, bt.log, p.log)
			}
			if len(bt.events) > MaxBatchEvents || len(b) > MaxBatchBytes+MaxBatchBytes/8 {
				t.Fatalf("seed %d: a batch of %d events, %d bytes", seed, len(bt.events), len(b))
			}
			if old, ok := byFirst[bt.first]; ok {
				if string(old) != string(b) {
					t.Fatalf("seed %d: batch at %d sent again with other bytes", seed, bt.first)
				}
				continue
			}
			byFirst[bt.first] = b
		}
		for next < uint64(len(want)) {
			b, ok := byFirst[next]
			if !ok {
				t.Fatalf("seed %d: no batch starts at %d (%d events sent)", seed, next, len(want))
			}
			bt, _ := parseBatch(b)
			for _, e := range bt.events {
				got = append(got, e.Payload)
			}
			delete(byFirst, next)
			next = bt.end
		}
		if len(byFirst) != 0 {
			t.Fatalf("seed %d: %d batches overlap others or lie past the events", seed, len(byFirst))
		}
		for i := range want {
			if string(got[i]) != string(want[i]) {
				t.Fatalf("seed %d: event %d differs", seed, i)
			}
		}
	}
}

// Why: each Flush keeps its own outcome when its events joined the batch held: an application
// that sends a refused event again must know which were refused. Told oldest first, the batch's
// first Flush is refused and each that joined it is told refused past it (none acked); a
// merged batch acked acks each of them.
func TestEachFlushOfAMergedBatchIsToldItsOutcome(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		release := make(chan struct{})
		var mu sync.Mutex
		n := 0
		p, sent := faked(t, func([]byte) error {
			mu.Lock()
			n++
			first := n <= CoalesceAt
			mu.Unlock()
			if first {
				<-release
				return nil
			}
			if refuse {
				return refusal
			}
			return nil
		})
		const flushes = 20
		for i := 0; i < flushes; i++ {
			p.Send(0, nil, []byte{byte(i)})
			if err := p.Flush(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		for deadline := time.Now().Add(5 * time.Second); len(sent()) < CoalesceAt && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
		if got := len(sent()); got != CoalesceAt {
			t.Fatalf("%d sent before an answer; want %d", got, CoalesceAt)
		}
		close(release)
		var acked, refused int
		for p.InFlight() > 0 {
			if err := p.Reaped(<-p.Oldest()); err == nil {
				acked++
			} else if errors.Is(err, ErrRefused) {
				refused++
			} else {
				t.Fatalf("refuse %v: %v", refuse, err)
			}
		}
		want := [2]int{flushes, 0}
		if refuse {
			want = [2]int{CoalesceAt, flushes - CoalesceAt}
		}
		if [2]int{acked, refused} != want || len(sent()) != CoalesceAt+1 {
			t.Fatalf("refuse %v: %d acked, %d refused, %d sent; want %v, %d sent", refuse, acked, refused, len(sent()), want, CoalesceAt+1)
		}
	}
}

// drained waits for every batch p has in flight, the error of each told (t fails on one).
func drained(t *testing.T, p *Producer) {
	t.Helper()
	for p.InFlight() > 0 {
		if err := p.waitOldest(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// Why: an invalid write (a compaction key past 1,024 bytes) joined the batch held and failed
// the whole of it at its launch, so a valid Flush before it, already told nil, was reported
// refused and never sent (codebase audit 2026-12-10, High). The invalid Flush gets its own
// error, sent or held, and the valid one before it reaches the node.
func TestAnInvalidFlushGetsItsOwnErrorAndTheValidOneBeforeItIsSent(t *testing.T) {
	// (each past one of the encoder's limits: a key, a batch's bytes, its events)
	invalid := []func(p *Producer){
		func(p *Producer) { p.Put(0, make([]byte, maxKey+1), []byte("invalid")) },
		func(p *Producer) { p.Send(0, nil, make([]byte, maxBatchBytes)) },
		func(p *Producer) {
			for range maxEvents + 1 {
				p.Send(0, nil, nil)
			}
		},
	}
	for c := range 2 * len(invalid) {
		held, invalid := c >= len(invalid), invalid[c%len(invalid)]
		release := make(chan struct{})
		// (the outstanding append answered in time: an invalid flush may wait for room)
		time.AfterFunc(200*time.Millisecond, func() { close(release) })
		p, sent := faked(t, func([]byte) error { <-release; return nil })
		p.SetCompression(false) // (a batch's bytes are its payloads')
		if held {
			for i := 0; i < CoalesceAt; i++ {
				p.Send(0, nil, []byte("open"))
				if err := p.Flush(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
		}
		p.Send(0, nil, []byte("valid"))
		if err := p.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		if !held {
			drained(t, p) // (answered before the invalid flush: it goes at once)
		}
		invalid(p)
		if err := p.Flush(context.Background()); err == nil {
			t.Fatalf("held %v: invalid flush %d taken", held, c%3)
		}
		drained(t, p)
		got := map[uint64]string{} // (by sequence: the fake records attempts as they reach it)
		for _, b := range sent() {
			bt, err := parseBatch(b)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range bt.events {
				got[e.Seq] = string(e.Payload)
			}
		}
		want := "map[0:valid]"
		if held {
			want = "map[0:open 1:valid]"
		}
		if fmt.Sprint(got) != want {
			t.Fatalf("held %v: sent %v; want %v", held, got, want)
		}
	}
}

// Why: the batch held took every Flush that followed it, whatever the codec, so one flushed
// after SetCompression(true) went uncompressed (codebase audit 2026-12-10, Low). A Flush whose
// codec differs starts a batch of its own.
func TestAFlushAfterTheCodecChangesGoesInItsCodec(t *testing.T) {
	release := make(chan struct{})
	p, sent := faked(t, func([]byte) error { <-release; return nil })
	p.SetCompression(false)
	for _, z := range []bool{false, false, true} { // (the first: the append outstanding)
		p.SetCompression(z)
		p.Send(0, nil, []byte("tick"))
		if err := p.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, b := range sent() {
		got = append(got, string(b[:4]))
	}
	if fmt.Sprint(got) != "[PCB3 PCB3 PCZ5]" {
		t.Fatalf("batches went as %v; want [PCB3 PCB3 PCZ5]", got)
	}
}
