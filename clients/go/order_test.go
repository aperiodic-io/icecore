package icecore

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
)

// Why: each batch's append ran in a goroutine of its own, which put it in its connection's next
// frame when it ran, and each frame's sender wrote it after letting go of the queue: a writer's
// batches left out of sequence (in the Rust SDK, 25-34% of them at 128 in flight), and every
// node then held its log out of order, which sends a seek by time to its stream's end and a
// live feed back to the store. The reference: the sequence order the producer gave them.
func TestAWritersBatchesReachTheNodeInSequenceOrder(t *testing.T) {
	var mu sync.Mutex
	var got []uint64
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		switch kind {
		case kindControl:
			return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"addr":""}]}`), true
		case kindAppend, kindAppendMany:
			parts := [][]byte{body}
			if kind == kindAppendMany {
				parts = nil
				for b := body; len(b) > 0; {
					n := binary.LittleEndian.Uint32(b)
					parts = append(parts, b[4:4+n])
					b = b[4+n:]
				}
			}
			var acks []byte
			for _, p := range parts {
				b, err := parseBatch(p[1:])
				if err != nil {
					t.Error(err)
					return 0, nil, false
				}
				mu.Lock()
				got = append(got, b.first)
				mu.Unlock()
				acks = append(acks, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0)
			}
			return kindAck, acks, true
		}
		return 0, nil, false
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	p := cl.Producer("s", "w")
	ctx := context.Background()
	for i := range 2000 {
		p.Send(uint64(i), nil, []byte("x"))
		if err := p.Flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	var behind [][2]uint64
	for i := 1; i < len(got); i++ {
		if got[i] <= got[i-1] {
			behind = append(behind, [2]uint64{got[i-1], got[i]})
		}
	}
	if len(behind) > 0 || len(got) < 2 {
		t.Fatalf("%d of %d batches behind an earlier one: %v", len(behind), len(got), behind)
	}
}
