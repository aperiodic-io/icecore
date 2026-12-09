package icecore

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/zeebo/xxh3"
)

// golden is ../fixtures/wire.json, written by icecore's crates/cluster/tests/go_fixtures.rs from the Rust
// encoders: the Go client must produce and accept exactly these bytes.
type golden struct {
	PCB2         string            `json:"pcb2"`
	PCZ2         string            `json:"pcz2"`
	PCZ2Matches  string            `json:"pcz2_matches"`
	PCB2Dropped  string            `json:"pcb2_dropped"`
	PCZ2Dropped  string            `json:"pcz2_dropped"`
	PCZ3Matches  string            `json:"pcz3_matches"`
	PCZ3Dropped  string            `json:"pcz3_dropped"`
	PCZ3Odd      map[string]string `json:"pcz3_odd"`
	AppendFrame  string            `json:"append_frame"`
	AppendMany   string            `json:"append_many_frame"`
	AppendAcks   string            `json:"append_many_acks"`
	TimedBatches string            `json:"timed_batches"`
	Hello        string            `json:"hello"`
	Controls     map[string]string `json:"controls"`
	Responses    map[string]string `json:"responses"`
	ForkEvents   []struct {
		From  string `json:"from"`
		At    uint64 `json:"at"`
		Event string `json:"event"`
	} `json:"fork_events"`
	XXH3 []struct {
		In   string `json:"in"`
		Hash string `json:"hash"`
	} `json:"xxh3"`
	DedupLong string `json:"dedup_long"`
}

func loadGolden(t *testing.T) golden {
	t.Helper()
	b, err := os.ReadFile("../fixtures/wire.json")
	if err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	return g
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The inputs go_fixtures.rs encodes.
var fixtureLog = logID{Stream: "raw.trades.x", Writer: "producer-a", Epoch: 1_700_000_000_123_456_789}

func smallEvents() []pending {
	return []pending{
		{time: 1_700_000_000_000_001, key: DedupKey([]byte("trade-1")), payload: []byte("t1")},
		{time: 2, key: nil, payload: nil},
		{time: 3, key: []byte("k"), payload: []byte("hello")},
	}
}

func matchEvents() []pending {
	rep := []byte(strings.Repeat("abc", 40))
	return []pending{
		{time: 10, key: []byte("a"), payload: rep},
		{time: 11, key: []byte("b"), payload: rep},
		{time: 12, key: []byte("c"), payload: rep},
	}
}

// Dedup ids and the preferred node hash with xxh3-64; a different hash than Rust's would
// send two replicas' copies of an event to different dedup indexes and to different nodes.
func TestXXH3MatchesRust(t *testing.T) {
	g := loadGolden(t)
	for _, v := range g.XXH3 {
		want, _ := strconv.ParseUint(v.Hash, 10, 64)
		if got := xxh3.Hash(unhex(t, v.In)); got != want {
			t.Errorf("xxh3(%s) = %d, Rust says %d", v.In, got, want)
		}
	}
	// (an id travels as itself, and one past 1024 bytes as Rust's 16-byte xxh3 of it)
	if k := DedupKey([]byte("trade-1")); string(k) != "trade-1" {
		t.Errorf("DedupKey(trade-1) = %x", k)
	}
	if k := hex.EncodeToString(DedupKey(bytes.Repeat([]byte{7}, 2000))); k != g.DedupLong {
		t.Errorf("DedupKey of 2000 bytes = %s, Rust says %s", k, g.DedupLong)
	}
	if len(DedupKey(nil)) != 0 {
		t.Error("an empty id must stay empty: never deduplicated")
	}
}

// A batch's bytes are its identity: a retry must be byte-identical, and the broker parses
// exactly the Rust layout.
func TestBatchesAreByteIdenticalToRust(t *testing.T) {
	g := loadGolden(t)
	for _, c := range []struct {
		compress BatchCodec
		want     string
	}{{Uncompressed, g.PCB2}, {LZ4, g.PCZ2}} {
		got, err := encodeBatch(fixtureLog, 42, smallEvents(), c.compress)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, unhex(t, c.want)) {
			t.Errorf("compress=%v:\n got %x\nwant %s", c.compress, got, c.want)
		}
	}
}

// lz4 compressors may pick different matches, so a compressed block need not be
// byte-identical; the header and columns must be, and each side must read the other's block.
func TestCompressedBlocksInteroperate(t *testing.T) {
	g := loadGolden(t)
	rust := unhex(t, g.PCZ2Matches)
	ours, err := encodeBatch(fixtureLog, 0, matchEvents(), LZ4)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{rust, ours} {
		p, err := parseBatch(b)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.events) != 3 {
			t.Fatalf("%d events", len(p.events))
		}
		for i, e := range p.events {
			if e.Seq != uint64(i) || e.EventTimeUs != uint64(10+i) || !bytes.Equal(e.Payload, matchEvents()[i].payload) {
				t.Errorf("event %d: %+v", i, e)
			}
		}
	}
	hdr := len(rust) - 4 - blockLen(t, rust)
	if !bytes.Equal(ours[:hdr], rust[:hdr]) {
		t.Errorf("header and columns differ:\n got %x\nwant %x", ours[:hdr], rust[:hdr])
	}
}

// blockLen is the PCZ2 lz4 block's length plus its u32 length prefix.
func blockLen(t *testing.T, b []byte) int {
	t.Helper()
	p, err := parseBatch(b)
	if err != nil {
		t.Fatal(err)
	}
	return len(b) - 4 - p.blockOff + 4
}

// The broker drops duplicate events by rewriting the batch (a PCB2 tombstone, a PCZ2 dropped
// flag); a reader must skip them and keep the others' sequence numbers.
func TestDroppedEventsAreSkipped(t *testing.T) {
	g := loadGolden(t)
	for _, c := range []struct {
		hex  string
		seqs []uint64
	}{{g.PCB2Dropped, []uint64{42, 44}}, {g.PCZ2Dropped, []uint64{0, 2}}, {g.PCZ3Dropped, []uint64{0, 2}}} {
		p, err := parseBatch(unhex(t, c.hex))
		if err != nil {
			t.Fatal(err)
		}
		if len(p.events) != 2 || p.events[0].Seq != c.seqs[0] || p.events[1].Seq != c.seqs[1] {
			t.Errorf("events %+v, want seqs %v", p.events, c.seqs)
		}
		if p.end != c.seqs[1]+1 {
			t.Errorf("end %d", p.end)
		}
	}
}

// A Rust producer set to zstd (PCZ3) is read as its lz4 batches are; damage is refused and a
// hostile block never panics.
func TestZstdBatchesRead(t *testing.T) {
	b := unhex(t, loadGolden(t).PCZ3Matches)
	p, err := parseBatch(b)
	if err != nil {
		t.Fatal(err)
	}
	for i, e := range p.events {
		if e.Seq != uint64(i) || e.EventTimeUs != uint64(10+i) || !bytes.Equal(e.Payload, matchEvents()[i].payload) {
			t.Errorf("event %d: %+v", i, e)
		}
	}
	if len(p.events) != 3 {
		t.Fatalf("%d events", len(p.events))
	}
	for i := p.blockOff; i < len(b)-4; i++ {
		v := bytes.Clone(b)
		v[i] ^= 0x40
		binary.LittleEndian.PutUint32(v[len(v)-4:], crc32.Checksum(v[:len(v)-4], crc32.MakeTable(crc32.Castagnoli)))
		parseBatch(v) // a hostile producer's block: refused or read, never a panic
		v[len(v)-5] ^= 1
		if _, err := parseBatch(v); err == nil {
			t.Fatalf("flip at %d undetected", i)
		}
	}
}

// A producer writes zstd (PCZ3) unless set to lz4 or none; its header and columns are Rust's,
// and its block, klauspost's zstd rather than libzstd's, reads back.
func TestAProducerWritesZstdByDefault(t *testing.T) {
	cl, err := Connect([]string{"tcp://127.0.0.1:1"}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	if c := cl.Producer("s", "w").codec; c != Zstd {
		t.Fatalf("default codec %v", c)
	}
	rust := unhex(t, loadGolden(t).PCZ3Matches)
	ours, err := encodeBatch(fixtureLog, 0, matchEvents(), Zstd)
	if err != nil {
		t.Fatal(err)
	}
	p, err := parseBatch(ours)
	if err != nil {
		t.Fatal(err)
	}
	for i, e := range p.events {
		if !bytes.Equal(e.Payload, matchEvents()[i].payload) {
			t.Errorf("event %d: %+v", i, e)
		}
	}
	if hdr := len(rust) - 4 - blockLen(t, rust); !bytes.Equal(ours[:hdr], rust[:hdr]) {
		t.Errorf("header and columns differ:\n got %x\nwant %x", ours[:hdr], rust[:hdr])
	}
}

// Blocks that libzstd decompresses and a PCZ3 reader refuses: a skippable frame before or
// after, two frames, a byte after, no content size, a legacy frame. The Rust readers refuse
// every one (go_fixtures.rs): both SDKs and the nodes take exactly one standard frame that
// says its raw length.
func TestOddZstdBlocksAreRefusedAsRustRefusesThem(t *testing.T) {
	odd := loadGolden(t).PCZ3Odd
	if len(odd) != 6 {
		t.Fatalf("%d odd blocks", len(odd))
	}
	for what, h := range odd {
		if _, err := parseBatch(unhex(t, h)); err == nil {
			t.Errorf("%s: read", what)
		}
	}
}

// The Go producer's PCZ5 batches (klauspost's zstd, not libzstd) as ../fixtures/go_zstd.json
// holds them, which icecore's go_fixtures.rs reads back with the Rust readers the nodes run:
// a batch of payloads, and one of an empty payload (a frame of nothing). Regenerate it with
// ICECORE_WRITE_FIXTURES=1 go test -run TestGoZstdBatchesForRust.
func TestGoZstdBatchesForRust(t *testing.T) {
	enc := func(evs []pending) string {
		b, err := encodeBatch(fixtureLog, 0, evs, Zstd)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := parseBatch(b); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(b)
	}
	want, _ := json.MarshalIndent(map[string]string{
		"matches": enc(matchEvents()),
		"empty":   enc([]pending{{time: 1}}),
	}, "", "  ")
	if os.Getenv("ICECORE_WRITE_FIXTURES") != "" {
		if err := os.WriteFile("../fixtures/go_zstd.json", append(want, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	have, err := os.ReadFile("../fixtures/go_zstd.json")
	if err != nil || string(have) != string(want)+"\n" {
		t.Fatalf("../fixtures/go_zstd.json is stale (%v): regenerate it", err)
	}
}

func TestCorruptBatchesAreRefused(t *testing.T) {
	b := unhex(t, loadGolden(t).PCB2)
	for i := range b {
		v := bytes.Clone(b)
		v[i] ^= 0x40
		if _, err := parseBatch(v); err == nil {
			t.Fatalf("flip at %d undetected", i)
		}
	}
}

func TestFramesAndControlJSONMatchRust(t *testing.T) {
	g := loadGolden(t)
	frame := encodeFrame(kindAppend, 7, encodeAppend(2, unhex(t, g.PCB2)))
	if !bytes.Equal(frame, unhex(t, g.AppendFrame)) {
		t.Errorf("append frame\n got %x\nwant %s", frame, g.AppendFrame)
	}
	appends := [][]byte{encodeAppend(2, unhex(t, g.PCB2)), encodeAppend(1, unhex(t, g.PCZ2))}
	if many := encodeFrame(kindAppendMany, 8, encodeAppendMany(appends)); !bytes.Equal(many, unhex(t, g.AppendMany)) {
		t.Errorf("append many frame\n got %x\nwant %s", many, g.AppendMany)
	}
	acks, err := decodeAcks(unhex(t, g.AppendAcks), 2)
	if err != nil || acks[0][0] != 0 || acks[0][1] != 2 || acks[1][0] != 3 || acks[1][1] != 1 {
		t.Errorf("acks: %x %v", acks, err)
	}
	if _, err := decodeAcks(unhex(t, g.AppendAcks), 3); err == nil {
		t.Error("acks for 3 appends taken from 2")
	}
	// a read's answer with its batches' node times: the times, then the batches whole;
	// cut short of the times, refused
	timed := unhex(t, g.TimedBatches)
	times, rest, err := decodeTimedBatches(timed)
	if err != nil || len(times) != 2 || times[0] != 1_700_000_000_123 || times[1] != 0 {
		t.Errorf("timed batches: %v %v", times, err)
	}
	if c := (&Consumer{cursor: Cursor{}}); err == nil {
		if _, n, err := c.take(rest, times); n != 2 || err != nil {
			t.Errorf("timed batches' batches: %d %v", n, err)
		}
	}
	if _, _, err := decodeTimedBatches(timed[:11]); err == nil {
		t.Error("timed batches cut short of their times taken")
	}
	cur := wireCursor{{"producer-a", 7, 3}, {"b", 1, 0}}
	u32 := func(v uint32) *uint32 { return &v }
	u64 := func(v uint64) *uint64 { return &v }
	for name, c := range map[string]any{
		"read_cursor":       control{Op: "read_cursor", Stream: "s", Cursor: &cur, MaxBytes: u32(1024)},
		"read_cursor_empty": control{Op: "read_cursor", Stream: "s", Cursor: &wireCursor{}, MaxBytes: u32(1)},
		"read_cursor_timed": control{Op: "read_cursor", Stream: "s", Cursor: &wireCursor{}, MaxBytes: u32(1), Times: true},
		"cursor_at":         control{Op: "cursor_at", Stream: "s", TimeMs: u64(^uint64(0))},
		"commit":            control{Op: "commit", Group: "g", Stream: "s", Cursor: &cur},
		"position":          control{Op: "position", Group: "g", Stream: "s"},
		"latest":            control{Op: "latest", Stream: "s"},
		"hello":             hello{Token: "tok", Protocol: peerProtocol},
	} {
		b, _ := json.Marshal(c)
		want := g.Controls[name]
		if name == "hello" {
			want = g.Hello
		}
		if string(b) != want {
			t.Errorf("%s: got %s want %s", name, b, want)
		}
	}
	var r controlResp
	if err := json.Unmarshal([]byte(g.Responses["cursor"]), &r); err != nil || r.Op != "cursor" || r.Cursor == nil || len(*r.Cursor) != 2 || (*r.Cursor)[0] != cur[0] {
		t.Errorf("cursor: %+v %v", r, err)
	}
	if o := r.Order; len(o) != 1 || o[0] != (latestOrder{9, "w", 1, 2}) {
		t.Errorf("cursor's order: %+v", o)
	}
	r = controlResp{}
	if err := json.Unmarshal([]byte(g.Responses["no_cursor"]), &r); err != nil || r.Cursor != nil {
		t.Errorf("no_cursor: %+v %v", r, err)
	}
	r = controlResp{}
	if err := json.Unmarshal([]byte(g.Responses["committed"]), &r); err != nil || r.Op != "committed" {
		t.Errorf("committed: %+v %v", r, err)
	}
	r = controlResp{}
	if err := json.Unmarshal([]byte(g.Responses["latest"]), &r); err != nil {
		t.Fatal(err)
	}
	if es := r.entries(); len(es) != 1 || string(es[0].Key) != "k1" || !bytes.Equal(es[0].Value, []byte("v\xff")) {
		t.Errorf("latest: %+v", es)
	}
	if o := r.Order; len(o) != 1 || o[0] != (latestOrder{^uint64(0), "w\u2028", 7, 3}) {
		t.Errorf("latest's order: %+v", o)
	}
	if r.Floor != 9 {
		t.Errorf("latest's floor: %d", r.Floor)
	}
}

// pcb2 builds a PCB2 batch of one event whose stated payload length is n, of the bytes given,
// first sequence `first` and count `count`, its CRC good.
func pcb2(first uint64, count uint32, n uint32, payload []byte) []byte {
	le := binary.LittleEndian
	b := []byte("PCB2")
	b = le.AppendUint16(b, 1)
	b = append(b, 's')
	b = le.AppendUint16(b, 1)
	b = append(b, 'w')
	b = le.AppendUint64(b, 1) // epoch
	b = le.AppendUint64(b, first)
	b = le.AppendUint32(b, count)
	b = le.AppendUint32(b, 0) // ident
	b = le.AppendUint64(b, 0) // event time
	b = le.AppendUint16(b, 0) // key length
	b = le.AppendUint32(b, n)
	b = append(b, payload...)
	return le.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

// Why: a batch from a node is bounded by its frame, but a length inside it is the sender's
// claim. A truncated field allocated a zero buffer of the claimed size, up to 4 GiB, before
// the batch was refused: a hostile or broken node could exhaust a client. And a
// batch whose sequences overflow is refused, as Rust refuses it.
func TestAClaimedLengthPastTheBatchIsRefusedWithoutAllocatingIt(t *testing.T) {
	if _, err := parseBatch(pcb2(5, 1, 3, []byte("abc"))); err != nil {
		t.Fatalf("a good batch: %v", err)
	}
	huge := pcb2(5, 1, 0xFFFF_FFF0, []byte("abc"))
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := parseBatch(huge)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("a payload past the batch was taken")
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 1<<20 {
		t.Fatalf("refusing it allocated %d bytes", got)
	}
	if _, err := parseBatch(pcb2(^uint64(0), 2, 3, []byte("abc"))); err == nil {
		t.Fatal("sequences past 2^64 were taken")
	}
}

// Why: a fork one SDK cut short another goes on with only if both write its fork event alike
// (Rust's owned::fork_event, serde_json's bytes), whatever the stream's name holds.
func TestAForkEventIsTheRustSDKsBytes(t *testing.T) {
	g := loadGolden(t)
	if len(g.ForkEvents) == 0 {
		t.Fatal("no fork events in the fixture")
	}
	for _, f := range g.ForkEvents {
		if got := hex.EncodeToString(forkEvent(f.From, f.At)); got != f.Event {
			t.Fatalf("%q: %s, Rust's %s", f.From, got, f.Event)
		}
	}
}

// Why (an earlier change's review): an answer with times holds one a batch, the batches whole: a count of
// times that is not the batches', or batches followed by bytes that are none, is refused, not
// taken as some batches' times given to others.
func TestTimedBatchesAreOneTimeABatch(t *testing.T) {
	timed := func(times []uint64, rest []byte) []byte {
		b := binary.LittleEndian.AppendUint32(nil, uint32(len(times)))
		for _, x := range times {
			b = binary.LittleEndian.AppendUint64(b, x)
		}
		return append(b, rest...)
	}
	two := []byte{1, 0, 0, 0, 'a', 0, 0, 0, 0}
	if ts, rest, err := decodeTimedBatches(timed([]uint64{7, 8}, two)); err != nil || len(ts) != 2 || len(rest) != len(two) {
		t.Fatalf("%v %d %v", ts, len(rest), err)
	}
	for name, b := range map[string][]byte{
		"more times": timed([]uint64{7, 8, 9}, two),
		"fewer":      timed([]uint64{7}, two),
		"junk after": timed([]uint64{7, 8}, append(append([]byte{}, two...), 9)),
		"cut short":  timed([]uint64{7, 8}, two[:6]),
	} {
		if _, _, err := decodeTimedBatches(b); err == nil {
			t.Errorf("%s: taken", name)
		}
	}
}

// A batch of format 2 (PCB2, PCZ2, PCZ3: a 4-byte ident, before an earlier change), which nodes may
// still hold and serve, reads as its format-3 twin does.
func TestABatchOfFormat2StillReads(t *testing.T) {
	for _, c := range []struct {
		codec    BatchCodec
		old, new string
	}{{Uncompressed, "PCB2", "PCB3"}, {LZ4, "PCZ2", "PCZ4"}, {Zstd, "PCZ3", "PCZ5"}} {
		b, err := encodeBatch(fixtureLog, 0, matchEvents(), c.codec)
		if err != nil || string(b[:4]) != c.new {
			t.Fatalf("%s: %v", c.new, err)
		}
		// (the ident after magic, two names, epoch, first seq and count: 8 bytes, 0, to 4)
		at := 4 + 2 + len(fixtureLog.Stream) + 2 + len(fixtureLog.Writer) + 20
		old := append([]byte(c.old), b[4:at+4]...)
		old = append(old, b[at+8:len(b)-4]...)
		old = binary.LittleEndian.AppendUint32(old, crc32.Checksum(old, castagnoli))
		want, err := parseBatch(b)
		if err != nil {
			t.Fatal(err)
		}
		got, err := parseBatch(old)
		if err != nil {
			t.Fatalf("%s: %v", c.old, err)
		}
		if len(got.events) != len(want.events) || !bytes.Equal(got.events[0].Payload, want.events[0].Payload) {
			t.Fatalf("%s reads otherwise than %s", c.old, c.new)
		}
	}
}

// TestBatchCorpusReads reads every batch format of the golden corpus (../fixtures/batch.json,
// icecore's crates/wire/tests/fixtures.rs pins it) as the nodes read it: an old format's batch
// from a node's log reads here as it always did.
func TestBatchCorpusReads(t *testing.T) {
	b, err := os.ReadFile("../fixtures/batch.json")
	if err != nil {
		t.Fatal(err)
	}
	var corpus map[string]struct {
		Hex   string `json:"hex"`
		Reads struct {
			Stream   string   `json:"stream"`
			Writer   string   `json:"writer"`
			Epoch    uint64   `json:"epoch"`
			FirstSeq uint64   `json:"first_seq"`
			Count    uint64   `json:"count"`
			Events   [][4]any `json:"events"`
		} `json:"reads"`
	}
	if err := json.Unmarshal(b, &corpus); err != nil {
		t.Fatal(err)
	}
	if len(corpus) == 0 {
		t.Fatal("no batches in the corpus")
	}
	for name, c := range corpus {
		p, err := parseBatch(unhex(t, c.Hex))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		w := c.Reads
		if p.log != (logID{w.Stream, w.Writer, w.Epoch}) || p.first != w.FirstSeq || p.end != w.FirstSeq+w.Count {
			t.Errorf("%s: %+v %d..%d", name, p.log, p.first, p.end)
		}
		var got [][4]any
		for i, e := range p.events {
			got = append(got, [4]any{float64(e.Seq), float64(e.EventTimeUs), hex.EncodeToString(p.keys[i]), hex.EncodeToString(e.Payload)})
		}
		if fmt.Sprint(got) != fmt.Sprint(w.Events) {
			t.Errorf("%s: events %v, want %v", name, got, w.Events)
		}
	}
}
