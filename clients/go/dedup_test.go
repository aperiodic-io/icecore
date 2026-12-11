package icecore

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"math/rand"
	"strings"
	"testing"
	"time"
)

// Why (crates/models/src/dedup_read.rs, rule window): a stream's log may hold a dedup id
// twice (two producers' copies, both stored), and a consumer delivers it once. One batch plain,
// the other compressed: both of the parser's paths keep the keys.
func TestAConsumerDeliversADedupIDOnceThoughTheLogHoldsItTwice(t *testing.T) {
	var body []byte
	for i, w := range []string{"a", "b"} {
		ev := []pending{{time: 1, key: []byte("x"), payload: []byte(w)}}
		b, err := encodeBatch(logID{"feed", w, 1}, 0, ev, BatchCodec(i*2))
		if err != nil {
			t.Fatal(err)
		}
		body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
		body = append(body, b...)
	}
	c := &Consumer{cursor: Cursor{}, seen: newSeen(60_000, 100)}
	evs, batches, err := c.take(body, nil)
	if err != nil || batches != 2 || len(evs) != 1 || c.DuplicatesSkipped() != 1 {
		t.Fatalf("%d events of %d batches (%v), %d skipped", len(evs), batches, err, c.DuplicatesSkipped())
	}
	// (a consumer whose nodes keep no window delivers both)
	c = &Consumer{cursor: Cursor{}}
	if evs, _, _ := c.take(body, nil); len(evs) != 2 {
		t.Fatalf("%d events without a window", len(evs))
	}
}

// Why: the window a consumer skips copies by lets an id through once while it holds it, again
// once the window is past, and at its cap the oldest quarter goes first. Against a reference
// that keeps the ids in order, over random runs.
func TestTheWindowLetsAnIDThroughOnceWhileItHoldsIt(t *testing.T) {
	r := rand.New(rand.NewSource(526))
	for run := 0; run < 500; run++ {
		window, cap := uint64(1+r.Intn(2000)), uint64(1+r.Intn(8))
		s := newSeen(window, cap)
		type kept struct {
			k  byte
			at uint64
		}
		var ref []kept
		at := uint64(0)
		skipped, overflowed := uint64(0), uint64(0)
		for op := 0; op < 1+r.Intn(80); op++ {
			k := byte(r.Intn(6))
			at += uint64(r.Intn(1500))
			n := 0
			for n < len(ref) && at-ref[n].at >= window {
				n++
			}
			ref = ref[n:]
			fresh := true
			for _, e := range ref {
				fresh = fresh && e.k != k
			}
			if fresh {
				ref = append(ref, kept{k, at})
				if uint64(len(ref)) > cap {
					n := max(len(ref)/4, 1)
					ref = ref[n:]
					overflowed += uint64(n)
				}
			} else {
				skipped++
			}
			if got := s.admit([]byte{k}, at); got != fresh {
				t.Fatalf("run %d op %d: admit(%d) = %v, want %v", run, op, k, got, fresh)
			}
		}
		if s.skipped != skipped || s.overflowed != overflowed {
			t.Fatalf("run %d: skipped %d overflowed %d, want %d %d", run, s.skipped, s.overflowed, skipped, overflowed)
		}
	}
}

// Why (an earlier change's review): what a rebuild reads back is indexed, not delivered: an id met twice
// there is no copy skipped (index); one delivered twice is (admit).
func TestARebuildIndexesWithoutCountingACopy(t *testing.T) {
	s := newSeen(60_000, 100)
	now := uint64(1_000)
	if !s.index([]byte("x"), now) || s.index([]byte("x"), now) || s.skipped != 0 {
		t.Fatalf("index: skipped %d", s.skipped)
	}
	if s.admit([]byte("x"), now) || s.skipped != 1 {
		t.Fatalf("admit: skipped %d", s.skipped)
	}
}

// Why (an earlier change's review): a consumer's window holds no more ids than its own cap (1M by default,
// about 45 MB) or a lower one it is set to, whatever its nodes keep.
func TestAConsumersWindowIsCappedByItsOwnSettingToo(t *testing.T) {
	c := &Consumer{dedupCap: DedupMaxEntries}
	if s := c.newWindow(60_000, 8_000_000); s.cap != DedupMaxEntries {
		t.Fatalf("cap %d", s.cap)
	}
	c.SetDedupMaxEntries(7)
	if s := c.newWindow(60_000, 100); s.cap != 7 {
		t.Fatalf("cap %d", s.cap)
	}
	if s := c.newWindow(60_000, 3); s.cap != 3 {
		t.Fatalf("cap %d", s.cap)
	}
}

// Why (an earlier change's review, finding 1): the window goes by when the node took each batch (a read that
// asks for times): an id sent again an hour after its first copy, past the window, is new to the
// write path, and a consumer catching up that reads both at once delivers both. Untimed (a node
// before times), it goes by the consumer's clock: the later is skipped, both counted untimed.
func TestAnIDSentAgainAfterTheWindowByNodeTimeIsDelivered(t *testing.T) {
	var body []byte
	for seq := uint64(0); seq < 2; seq++ {
		ev := []pending{{time: 1, key: []byte("x"), payload: []byte("p")}}
		b, err := encodeBatch(logID{"s", "a", 1}, seq, ev, Uncompressed)
		if err != nil {
			t.Fatal(err)
		}
		body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
		body = append(body, b...)
	}
	c := &Consumer{cursor: Cursor{}, seen: newSeen(60_000, 100)}
	if evs, _, _ := c.take(body, []uint64{1_000, 3_601_000}); len(evs) != 2 || c.DedupUntimed() != 0 {
		t.Fatalf("timed: %d events, %d untimed", len(evs), c.DedupUntimed())
	}
	c = &Consumer{cursor: Cursor{}, seen: newSeen(60_000, 100)}
	if evs, _, _ := c.take(body, nil); len(evs) != 1 || c.DedupUntimed() != 2 {
		t.Fatalf("untimed: %d events, %d untimed", len(evs), c.DedupUntimed())
	}
}

// Why (an earlier change's review): a node's answer with times has none for a batch it read from a pack (0).
// Taken by the consumer's clock, such a batch read before the node's older ones (a consumer
// catching up hours behind) held its id far past the window by node time, and a send of it
// after the window was dropped. It goes by the newest node time seen; read before any, by the
// first that comes.
func TestABatchWithNoTimeGoesByTheNodesTimeNotTheConsumers(t *testing.T) {
	s := newSeen(60_000, 100)
	hoursAgo := uint64(time.Now().UnixMilli()) - 7_200_000
	if !s.index([]byte("x"), s.at([]uint64{0}, 0)) || !s.index([]byte("y"), s.at([]uint64{hoursAgo}, 0)) {
		t.Fatal("new ids refused")
	}
	if !s.index([]byte("x"), s.at([]uint64{hoursAgo + 61_000}, 0)) {
		t.Fatal("x held by the consumer's clock")
	}
	if at := s.at([]uint64{0}, 0); at != hoursAgo+61_000 || s.untimed != 2 {
		t.Fatalf("at %d, %d untimed", at, s.untimed)
	}
}

// timedNode is a node of stream "s" (a window of 60 s) whose list of its nodes has `also` after
// it, which answers a cursor_at with `cursor` and a read with `read`.
func timedNode(t *testing.T, also, cursor string, read []byte, kind byte) string {
	addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		var c struct {
			Op string `json:"op"`
		}
		_ = json.Unmarshal(body, &c)
		switch c.Op {
		case "nodes":
			nodes := `[{"id":0,"domain":"","addr":""}`
			if also != "" {
				nodes += `,{"id":1,"domain":"","addr":"` + also + `"}`
			}
			return kindControlResp, []byte(`{"op":"nodes","nodes":` + nodes + `],"dedup":[60000,100]}`), true
		case "cursor_at":
			return kindControlResp, []byte(`{"op":"cursor","cursor":` + cursor + `}`), true
		case "read_cursor":
			return kind, read, true
		}
		return kindError, []byte("unexpected " + c.Op), true
	})
	return addr
}

// Why (an earlier change's review): a node whose answer with times does not read (damaged, or times that are
// not one a batch) is passed over for the stream's next node, as one that does not answer is,
// rather than the poll failing on it: the next node's batch is delivered.
func TestAPollPassesOverANodeWhoseTimedAnswerDoesNotRead(t *testing.T) {
	b, err := encodeBatch(logID{"s", "a", 1}, 0, []pending{{time: 1, key: []byte("x"), payload: []byte("p")}}, Uncompressed)
	if err != nil {
		t.Fatal(err)
	}
	body := binary.LittleEndian.AppendUint32(nil, 1)
	body = binary.LittleEndian.AppendUint64(body, 1_000)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
	good := timedNode(t, "", "[]", append(body, b...), kindTimedBatches)
	torn := timedNode(t, good, "[]", []byte{5, 0, 0, 0}, kindTimedBatches)
	cl, err := Connect([]string{torn, good}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c := cl.ConsumerAt("s", Cursor{})
	c.node = 0 // (the torn node first)
	evs, err := c.Poll(context.Background(), 1<<20)
	if err != nil || len(evs) != 1 {
		t.Fatalf("%d events: %v", len(evs), err)
	}
}

// Why (an earlier change's review): a rebuild whose probe of when the node took the batch at its cursor gets
// no time goes by the consumer's clock, counted as a batch without one is.
func TestARebuildThatGetsNoTimeAtItsCursorCountsItUntimed(t *testing.T) {
	n := timedNode(t, "", `[["a",1,1]]`, []byte{5, 0, 0, 0}, kindTimedBatches)
	cl, err := Connect([]string{n}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c := cl.ConsumerAt("s", Cursor{Log{"a", 1}: 1})
	if _, err := c.Poll(context.Background(), 1<<20); err == nil {
		t.Fatal("a read whose answer does not read")
	}
	if c.DedupUntimed() != 1 {
		t.Fatalf("%d untimed", c.DedupUntimed())
	}
}

// Why (an earlier change's review; rule window gap): a node's batches past the cursor may be older than ones
// it read back before it, of other logs. A copy within the window of the one held is skipped,
// whichever came first; one a window or more before it is another event.
func TestAnIDAWindowBeforeTheOneHeldIsAnotherEvent(t *testing.T) {
	s := newSeen(60_000, 100)
	if !s.admit([]byte("x"), 200_000) || s.admit([]byte("x"), 150_000) {
		t.Fatal("a copy half a window before")
	}
	if !s.admit([]byte("x"), 100_000) {
		t.Fatal("an event a window and more before")
	}
}

// Why (an earlier change's review): a rebuild reads back, by sequence, what its cursor is past, which in
// another log may be far later than the batch past its cursor that a poll reads next. No id is
// let go by those later times while it reads back.
func TestARebuildLetsNoIDGoByATimePastTheCursors(t *testing.T) {
	s := newSeen(60_000, 100)
	s.hold = 1_000
	s.index([]byte("x"), 1_000)
	s.index([]byte("y"), 600_000)
	s.hold = ^uint64(0)
	if s.admit([]byte("x"), 1_500) {
		t.Fatal("x's copy")
	}
}

// Why (rule known, crates/models/src/dedup_read.rs; the Jepsen suite's dedup under a pause of
// every node): a consumer that no node told its stream's window yet waits for one. Read without
// it, it delivers both copies of an id the log holds twice. The node does not answer where the
// stream is at first (as a frozen one does not), and serves both copies.
func TestAConsumerNoNodeToldItsWindowWaitsRatherThanDeliverBothCopies(t *testing.T) {
	body := binary.LittleEndian.AppendUint32(nil, 2)
	body = binary.LittleEndian.AppendUint64(body, 1_000)
	body = binary.LittleEndian.AppendUint64(body, 1_000)
	for _, w := range []string{"a", "b"} {
		b, err := encodeBatch(logID{"s", w, 1}, 0, []pending{{time: 1, key: []byte("x"), payload: []byte(w)}}, Uncompressed)
		if err != nil {
			t.Fatal(err)
		}
		body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
		body = append(body, b...)
	}
	asked, served := 0, false
	addr, _ := frameServer(t, func(_ byte, req []byte) (byte, []byte, bool) {
		var c struct {
			Op string `json:"op"`
		}
		_ = json.Unmarshal(req, &c)
		switch c.Op {
		case "nodes":
			if asked++; asked == 1 {
				return kindError, []byte("not now"), true
			}
			return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""}],"dedup":[60000,100]}`), true
		case "read_cursor":
			if served {
				return kindTimedBatches, binary.LittleEndian.AppendUint32(nil, 0), true
			}
			served = true
			return kindTimedBatches, body, true
		}
		return kindError, []byte("unexpected " + c.Op), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c := cl.ConsumerAt("s", Cursor{})
	n := 0
	for range 3 {
		evs, err := c.Poll(context.Background(), 1<<20)
		if err != nil && !strings.Contains(err.Error(), "waits") {
			t.Fatal(err)
		}
		n += len(evs)
	}
	if n != 1 {
		t.Fatalf("%d events delivered", n)
	}
}
