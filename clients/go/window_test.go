package icecore

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"
)

// Why: one writer log's throughput is its window over the round trip. Eight batches held a log
// of single-event batches to 8 per round trip (the market-data benchmark's unbatched profile:
// 41.6 s p99), while eight full batches are the memory a producer may hold; so the window counts
// batches and bytes. Against a reference: a batch goes at once while fewer than 128 are in flight
// and, with their bytes, it fits 8 MiB (or none is in flight); past CoalesceAt unanswered, its
// events join the batch held while that stays within the batch limits, else start a new one and
// send the one held: the window counts batches, and each Flush keeps its own place in flight. The
// node here answers nothing.
func TestABatchGoesAtOnceWhileTheWindowHasRoomForIt(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for run := 0; run < 32; run++ {
		// (mixed, to the bytes' bound; or, every other run, small, to the count's)
		batches, small := 1+r.IntN(160), run%2 == 1
		if small {
			batches = 100 + r.IntN(100)
		}
		cl, err := Connect([]string{"tcp://127.0.0.1:1"}, "tok")
		if err != nil {
			t.Fatal(err)
		}
		cl.AppendDeadline = 10 * time.Minute
		p := cl.Producer("s", "w")
		p.SetCompression(false)
		// in flight, the batches of them and their bytes; unanswered appends; the batch held, its
		// events and bytes
		n, batches, bytes, busy, held, heldEvents, heldBytes := 0, 0, 0, 0, false, 0, 0
		for i := 0; i < batches; i++ {
			size := 1 + r.IntN(63)
			if !small && r.IntN(2) == 0 {
				size = 512<<10 + r.IntN(512<<10)
			}
			p.Send(0, nil, make([]byte, size))
			b, err := encodeBatch(p.log, p.nextSeq, p.events, p.codec)
			if err != nil {
				t.Fatal(err)
			}
			raw := 14 + size
			holds := busy >= CoalesceAt && batches < 128 && bytes+raw <= 8<<20
			joins := holds && held && heldEvents < 4096 && heldBytes+raw <= 1<<20
			goes := holds || n == 0 || (batches < 128 && bytes+len(b) <= 8<<20)
			// (one that goes has all the time it takes; one that waits waits for good)
			wait := 50 * time.Millisecond
			if goes {
				wait = 10 * time.Second
			}
			ctx, cancel := context.WithTimeout(context.Background(), wait)
			went := p.Flush(ctx) == nil
			cancel()
			if went != goes {
				t.Fatalf("run %d: %d in flight of %d bytes, then %d: went %v", run, n, bytes, len(b), went)
			}
			if !went {
				break
			}
			switch {
			case joins:
				heldEvents, heldBytes = heldEvents+1, heldBytes+raw
				n, bytes = n+1, bytes+raw
			case holds:
				if held {
					busy++
				}
				held, heldEvents, heldBytes = true, 1, raw
				n, batches, bytes = n+1, batches+1, bytes+raw
			default:
				n, batches, bytes, busy = n+1, batches+1, bytes+len(b), busy+1
			}
			if p.InFlight() != n {
				t.Fatalf("run %d: %d in flight, want %d", run, p.InFlight(), n)
			}
		}
		cl.Close()
	}
}
