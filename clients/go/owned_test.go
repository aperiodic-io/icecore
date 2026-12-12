package icecore

// The owner's tests against real nodes (needs icecore-node, as integration_test.go): the node
// runs the owner (icecore_node::owner), so what is tested here is what the SDK says of it.

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
)

// Why: the node runs the owner, and the SDK only says what it answered: a claim's next number
// is the owner's length; an append sends its batch in binary at the number it expects (rule
// expect_seq) and takes the node's number; a fence is a *Refused (the owner can take no more),
// a lost claim a reclaim the caller claims again after, and a frame cut short an error.
func TestAnOwnersAnswersReadAsTheNodeSaysThem(t *testing.T) {
	var appended map[string]any
	var batch []byte
	answer := func(head string) []byte {
		return encodeOwner(json.RawMessage(head), nil)
	}
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		if kind != kindOwner {
			return kindError, []byte("not an owner's"), true
		}
		n := binary.LittleEndian.Uint32(body)
		var req map[string]any
		if err := json.Unmarshal(body[4:4+n], &req); err != nil {
			return kindError, []byte(err.Error()), true
		}
		switch req["op"] {
		case "claim":
			return kindOwner, answer(`{"is":"claimed","epoch":7,"len":3,"ckpt":1}`), true
		case "append":
			if appended != nil {
				return kindOwner, answer(`{"is":"refused","code":"fenced","at":9,"why":"newer"}`), true
			}
			appended, batch = req, body[4+n:]
			return kindOwner, answer(`{"is":"stored","seq":3}`), true
		case "read":
			return kindOwner, answer(`{"is":"refused","code":"reclaim","why":"restarted"}`), true
		}
		return kindOwner, []byte{1, 0}, true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	o, err := cl.Takeover(ctx, "acme/s", 7)
	if err != nil || o.Len() != 3 {
		t.Fatalf("claim: %+v %v", o, err)
	}
	if k, ok := o.CheckpointSeq(); !ok || k != 1 {
		t.Fatalf("checkpoint %d %v", k, ok)
	}
	if seq, err := o.Append(ctx, []OwnedEvent{{5, []byte("x")}, {6, []byte("y")}}); err != nil || seq != 3 || o.Len() != 5 {
		t.Fatalf("append: %d %v, len %d", seq, err, o.Len())
	}
	if appended["expect"] != float64(3) || appended["epoch"] != float64(7) {
		t.Fatalf("append asked %v", appended)
	}
	b, err := parseBatch(batch)
	if err != nil || b.first != 3 || b.log != (logID{"acme/s", ownerWriter, 7}) || len(b.events) != 2 {
		t.Fatalf("the batch sent: %+v %v", b, err)
	}
	var r *Refused
	if _, err := o.Append(ctx, []OwnedEvent{{7, []byte("z")}}); !errors.As(err, &r) || r.Kind != RefusedFenced || r.Epoch != 9 {
		t.Fatalf("a fenced append: %v", err)
	}
	var a *OwnerAnswer
	if _, err := o.Read(ctx, 0, 1); !errors.As(err, &a) || a.Code != "reclaim" {
		t.Fatalf("a read the node holds no owner for: %v", err)
	}
	if _, _, _, err := o.LastHandoff(ctx); err == nil {
		t.Fatal("a frame cut short read as an answer")
	}
}

// Why: an owned stream's control events are typed by their payload (F1-4), as the Rust SDK's
// ControlEvent: each reads as its type, a fork's as the fork event it always was, and one of
// another type or missing a field is no control event.
func TestAControlEventReadsAsItsTypeAndOtherEventsAsNone(t *testing.T) {
	for _, c := range []struct {
		payload string
		want    ControlEvent
		ok      bool
	}{
		{`{"state":{"n":[1]},"type":"checkpoint"}`, ControlEvent{Type: "checkpoint", State: json.RawMessage(`{"n":[1]}`)}, true},
		{`{"from":1733000000000000001,"note":"","to":"b","type":"handoff"}`, ControlEvent{Type: "handoff", FromEpoch: 1733000000000000001, To: "b"}, true},
		{string(forkEvent("acme/a", 3)), ControlEvent{Type: "fork", From: "acme/a", At: 3}, true},
		{`{"type":"checkpoints","state":1}`, ControlEvent{}, false},
		{`{"type":"handoff","to":"b","note":""}`, ControlEvent{}, false},
		{`{"type":"fork","from":1,"at":1}`, ControlEvent{}, false},
		{`[1]`, ControlEvent{}, false},
		{"text", ControlEvent{}, false},
		// (a JSON null unmarshals into a Go scalar and leaves its zero value: it is no value, a
		// zero is one, a field missing is none; a checkpoint's state may be null, audit
		// 2026-12-10, "The Go SDK interprets null control fields as real values")
		{`{"type":"handoff","from":null,"to":"b","note":""}`, ControlEvent{}, false},
		{`{"type":"handoff","from":0,"to":"b","note":""}`, ControlEvent{Type: "handoff", To: "b"}, true},
		{`{"type":"handoff","from":1,"to":null,"note":""}`, ControlEvent{}, false},
		{`{"type":"handoff","from":1,"to":"b","note":null}`, ControlEvent{}, false},
		{`{"type":"handoff","to":"b","note":""}`, ControlEvent{}, false},
		{`{"type":"fork","from":"acme/a","at":null}`, ControlEvent{}, false},
		{`{"type":"fork","from":"acme/a","at":0}`, ControlEvent{Type: "fork", From: "acme/a"}, true},
		{`{"type":"fork","from":null,"at":1}`, ControlEvent{}, false},
		{`{"type":"fork","from":"acme/a"}`, ControlEvent{}, false},
		{`{"type":null,"state":1}`, ControlEvent{}, false},
		{`{"type":"checkpoint","state":null}`, ControlEvent{Type: "checkpoint", State: json.RawMessage(`null`)}, true},
		{`{"type":"checkpoint"}`, ControlEvent{}, false},
	} {
		got, ok := ParseControlEvent([]byte(c.payload))
		if ok != c.ok || (ok && !reflect.DeepEqual(got, c.want)) {
			t.Errorf("%s: %+v %v", c.payload, got, ok)
		}
	}
}

// Against real nodes (needs icecore-node, as integration_test.go): an owner numbers its events
// densely; one that takes over with a node down holds every acknowledged event at its number,
// and the owner it superseded, still running, is refused at its next batch as fenced; a third,
// with the node that was down back behind and another down, holds them all too.
func TestATakeoverHoldsEveryAcknowledgedEventAndFencesTheOwnerItSupersedes(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx := context.Background()
	events := func(from, n int) []OwnedEvent {
		var es []OwnedEvent
		for i := from; i < from+n; i++ {
			es = append(es, OwnedEvent{uint64(i), []byte(fmt.Sprint("e", i))})
		}
		return es
	}
	reads := func(o *Owner, n int) {
		t.Helper()
		got, err := o.Read(ctx, 0, 1<<20)
		if err != nil || len(got) != n {
			t.Fatalf("read %d of %d: %v", len(got), n, err)
		}
		for i, e := range got {
			if e.Seq != uint64(i) || string(e.Payload) != fmt.Sprint("e", i) {
				t.Fatalf("event %d: seq %d %q", i, e.Seq, e.Payload)
			}
		}
	}
	first, err := connect(t, c).Own(ctx, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, from := range []int{0, 5} {
		if seq, err := first.Append(ctx, events(from, 5)); err != nil || seq != uint64(from) {
			t.Fatalf("first's append at %d: %d %v", from, seq, err)
		}
	}
	c.kill(1)
	second, err := connect(t, c).Own(ctx, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	if second.Len() != 10 || second.Epoch() <= first.Epoch() {
		t.Fatalf("second at %d, epoch %d after %d", second.Len(), second.Epoch(), first.Epoch())
	}
	var r *Refused
	if _, err := first.Append(ctx, events(10, 1)); !errors.As(err, &r) || r.Kind != RefusedFenced || r.Epoch != second.Epoch() {
		t.Fatalf("the superseded owner's append: %v", err)
	}
	if seq, err := second.Append(ctx, events(10, 5)); err != nil || seq != 10 {
		t.Fatalf("second's append: %d %v", seq, err)
	}
	reads(second, 15)
	c.start(t, 1, nil)
	c.kill(2)
	third, err := connect(t, c).Own(ctx, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	reads(third, 15)
	if seq, err := third.Append(ctx, events(15, 1)); err != nil || seq != 15 {
		t.Fatalf("third's append: %d %v", seq, err)
	}
	reads(third, 16)
}

// Why: a fork (Rust's owned::fork, the design notes F2-0) reads as the stream's first
// `at` events, times and bytes alike, then its fork event naming the stream and `at`, then the
// fork's own events. A fork cut short (its stream holds a prefix of the copy and no fork event)
// goes on from where it got to when asked again, and one asked again once it finished finds its
// stream whole and takes nothing over. A fork at another point, past the stream's end, of a
// plain stream or to one, is refused before anything is taken over.
func TestAForkReadsAsTheStreamsFirstEventsAndACutShortForkGoesOn(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	events := func(from, n int) []OwnedEvent {
		var es []OwnedEvent
		for i := from; i < from+n; i++ {
			es = append(es, OwnedEvent{uint64(100 + i), []byte(fmt.Sprint("e", i))})
		}
		return es
	}
	a, err := cl.Own(ctx, "acme/a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, events(0, 5)); err != nil {
		t.Fatal(err)
	}
	// cut short: B holds A's first two events and no fork event
	cut, err := cl.Own(ctx, "acme/b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cut.Append(ctx, events(0, 2)); err != nil {
		t.Fatal(err)
	}
	b, err := cl.Fork(ctx, "acme/a", 3, "acme/b")
	if err != nil || b == nil || b.Len() != 4 || b.Epoch() <= cut.Epoch() {
		t.Fatalf("the fork: %+v %v", b, err)
	}
	if _, err := b.Append(ctx, []OwnedEvent{{200, []byte("mine")}}); err != nil {
		t.Fatal(err)
	}
	if again, err := cl.Fork(ctx, "acme/a", 3, "acme/b"); err != nil || again != nil {
		t.Fatalf("asked again once whole: %+v %v", again, err)
	}
	want := []string{"e0", "e1", "e2", `{"at":3,"from":"acme/a","type":"fork"}`, "mine"}
	// (a reader reads as far as the owner told the nodes it is acknowledged, a tell an append
	// sends in the background: Told waits for it)
	if err := b.Told(ctx); err != nil {
		t.Fatal(err)
	}
	got := drain(t, ctx, cl.ConsumerAt("acme/b", Cursor{}), 1<<20)
	if !slices.Equal(payloads(got), want) {
		t.Fatalf("read %q", payloads(got))
	}
	for i := range 3 {
		if got[i].Seq != uint64(i) || got[i].EventTimeUs != uint64(100+i) {
			t.Fatalf("event %d: seq %d time %d", i, got[i].Seq, got[i].EventTimeUs)
		}
	}
	p := cl.Producer("acme/plain", "w")
	p.Send(1, nil, []byte("x"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for _, r := range []struct {
		from     string
		at       uint64
		to, kind string
		len      uint64
	}{
		{"acme/a", 2, "acme/b", ForkConflict, 0},
		{"acme/a", 9, "acme/c", ForkBeyondEnd, 5},
		{"acme/plain", 1, "acme/d", ForkNotOwned, 0},
		{"acme/a", 1, "acme/plain", ForkExists, 0},
	} {
		var f *ForkRefused
		if _, err := cl.Fork(ctx, r.from, r.at, r.to); !errors.As(err, &f) || f.Kind != r.kind || f.Len != r.len {
			t.Fatalf("fork %s at %d to %s: %v", r.from, r.at, r.to, err)
		}
	}
}

// Against real nodes (Rust's a_read_leaves_out_a_superseded_owner_s_batch_past_its_run):
// a node answers a fetch from the batch that holds the sequence number asked for, so a read from
// inside a batch reads from there, not from the next batch on. And a superseded owner's batch
// that only a minority took, past its run's end in the new owner's log, is never read.
func TestAReadFromInsideABatchReadsFromThereAndLeavesOutASupersededOwnersBatch(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx := context.Background()
	ev := func(ps ...string) []OwnedEvent {
		var es []OwnedEvent
		for _, p := range ps {
			es = append(es, OwnedEvent{1, []byte(p)})
		}
		return es
	}
	a, err := connect(t, c).Own(ctx, "loser/s")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, ev("a0")); err != nil {
		t.Fatal(err)
	}
	// (only node 0 takes the old owner's next batch: refused, at a minority)
	c.kill(1)
	c.kill(2)
	if _, err := a.Append(ctx, ev("loser", "loser")); err == nil {
		t.Fatal("acknowledged on 1 of 3")
	}
	c.start(t, 1, nil)
	c.start(t, 2, nil)
	// (a new owner from the other two, which never saw it)
	c.kill(0)
	b, err := connect(t, c).Own(ctx, "loser/s")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Append(ctx, ev("b1")); err != nil {
		t.Fatal(err)
	}
	c.start(t, 0, nil)
	// (node 0 brought up to the new owner's log: with node 2 down, it is needed)
	c.kill(2)
	if _, err := b.Append(ctx, ev("b2", "b3")); err != nil {
		// (b's owner ran on node 2: its client claims again, and sends at the number it expects)
		var r *OwnerAnswer
		if !errors.As(err, &r) || r.Code != "reclaim" {
			t.Fatal(err)
		}
		if b, err = connect(t, c).Own(ctx, "loser/s"); err != nil || b.Len() != 2 {
			t.Fatalf("claimed again: %v", err)
		}
		if _, err := b.Append(ctx, ev("b2", "b3")); err != nil {
			t.Fatal(err)
		}
	}
	all := []string{"a0", "b1", "b2", "b3"}
	for from := range len(all) + 1 {
		got, err := b.Read(ctx, uint64(from), 1<<20)
		if err != nil {
			t.Fatalf("from %d: %v", from, err)
		}
		var read []string
		for i, e := range got {
			if e.Seq != uint64(from+i) {
				t.Fatalf("from %d: event %d at %d", from, i, e.Seq)
			}
			read = append(read, string(e.Payload))
		}
		if !slices.Equal(read, all[from:]) {
			t.Fatalf("from %d: %q", from, read)
		}
	}
}

// Why: a claim whose node went away before it answered (a restart, a connection closed) is
// claimed again, newer, through the node that answers; a node's refusal is the answer, never
// claimed past (Rust's owned::own).
func TestAClaimNoNodeAnsweredIsClaimedAgainNewer(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	claims := new(atomic.Int32)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serveFrames(c, func(_ byte, body []byte) (byte, []byte, bool) {
				n := binary.LittleEndian.Uint32(body)
				var req map[string]any
				json.Unmarshal(body[4:4+n], &req)
				switch k := claims.Add(1); {
				case k == 1: // the node goes away unanswering
					c.Close()
					return 0, nil, false
				case req["stream"] == "s":
					return kindOwner, encodeOwner(map[string]any{"is": "claimed", "epoch": req["epoch"], "len": 4}, nil), true
				}
				return kindOwner, encodeOwner(json.RawMessage(`{"is":"refused","code":"fenced","at":9,"why":"w"}`), nil), true
			})
		}
	}()
	addr := "tcp://" + l.Addr().String()
	cl, err := Connect([]string{addr, addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	o, err := cl.Own(ctx, "s")
	if err != nil || o.Len() != 4 || claims.Load() != 2 {
		t.Fatalf("claimed again after the lost claim: %+v %v, %d claims", o, err, claims.Load())
	}
	var r *Refused
	if _, err := cl.Own(ctx, "t"); !errors.As(err, &r) || r.Epoch != 9 || claims.Load() != 3 {
		t.Fatalf("a refusal is not claimed past: %v, %d claims", err, claims.Load())
	}
}
