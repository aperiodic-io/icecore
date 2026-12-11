package icecore

// Icecore's native wire formats, as icecore's crates/wire/src/proto.rs and rpc.rs define them (src/proto.rs and src/rpc.rs here).
//
//	frame := u32 len | u8 kind | u64 req_id | body           (len covers kind..body)
//	batch := "PCB3" | u16 len | stream | u16 len | writer | u64 epoch | u64 first_seq
//	       | u32 count | u64 ident | count * (u64 time | u16 key_len | u32 payload_len | key | payload)
//	       | u32 crc32c(everything before)
//	PCZ4:  header as PCB3 | u32 raw_len | count * (u64 time | u16 key_len | u32 payload_len | key)
//	       | u32 block_len | lz4 block of every payload | u32 crc32c
//	PCZ5:  PCZ4 with the block one zstd frame (a producer's `batch_codec: zstd`)
//	PCB2, PCZ2, PCZ3: the same with a u32 ident (format 2, before an earlier change), still read; PCB1:
//	no keys and no ident.
//
// All integers are little-endian. Control requests and responses are JSON.

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

const (
	kindHello       = 1
	kindAppend      = 2
	kindAck         = 4
	kindControl     = 5
	kindControlResp = 6
	kindError       = 7
	kindBatches     = 8
	// a live feed of one stream from a cursor (`Kind::Subscribe`, the node's `cursor_feed`)
	kindSubscribe = 9
	kindPush      = 10
	// a live feed of a set of streams: its first frame opens it, later ones on its req_id
	// change the set
	kindSubscribeMany = 12
	// several appends to one node in one frame, one ack each in order (icecore's
	// crates/models/src/append_many.rs)
	kindAppendMany = 14
	// a read's answer with each batch's node time, to a read that asked
	kindTimedBatches = 17
	// the peer protocol this client speaks, as icecore's PEER_PROTOCOL (crates/wire/src/proto.rs):
	// 5, a Latest answer says each value's order; 6, a feed of one stream needs a cursor (which
	// this client does not open); 7, a read may ask for its batches' node times (kindTimedBatches);
	// 8, a position says its record's order (newestPosition); 9, a commit says its generation
	// and a position answers it (the Resume model's rule A, Rewind); 10, a status names at most
	// STATUS_LOGS logs and says how many there are (this client reads no status)
	peerProtocol = 10
	// the oldest it takes: a node of 6 speaks every kind this client sends, and answers a read
	// that asks for times without them, taken by the consumer's clock (counted, DedupUntimed),
	// and a node of 6 or 7 a position without its order, ranked below one with it
	// (newestPosition), as icecore's OLDEST_PEER_PROTOCOL (a Latest answer without the order, of
	// a node before 5, is still taken alone: mergeLatest)
	oldestPeerProtocol = 6

	// the most appends one AppendMany frame carries, as icecore's MAX_PARTS_PER_FRAME: a node
	// refuses a frame of more
	maxPartsPerFrame = 4096

	maxFrameBytes = 16 << 20
	maxBatchBytes = 8 << 20
	maxEvents     = 65536
	maxKey        = 1024
	maxName       = 255
	tombstone     = ^uint32(0) // PCB2: a dropped event
	dropped       = 1 << 31    // PCZ2: a dropped event's payload length flag
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// appendHeader appends a frame's 13-byte header: u32 length | u8 kind | u64 req_id.
func appendHeader(b []byte, kind byte, reqID uint64, bodyLen int) []byte {
	b = binary.LittleEndian.AppendUint32(b, uint32(9+bodyLen))
	b = append(b, kind)
	return binary.LittleEndian.AppendUint64(b, reqID)
}

func encodeFrame(kind byte, reqID uint64, body []byte) []byte {
	return append(appendHeader(make([]byte, 0, 13+len(body)), kind, reqID, len(body)), body...)
}

// encodeAppend is an Append body: u8 copies | batch.
func encodeAppend(copies byte, batch []byte) []byte {
	return append([]byte{copies}, batch...)
}

// encodeAppendMany is an AppendMany body: repeated (u32 len | append), each an Append body.
func encodeAppendMany(appends [][]byte) []byte {
	size := 0
	for _, a := range appends {
		size += 4 + len(a)
	}
	b := make([]byte, 0, size)
	for _, a := range appends {
		b = binary.LittleEndian.AppendUint32(b, uint32(len(a)))
		b = append(b, a...)
	}
	return b
}

// decodeAcks splits an AppendMany's answer into its acks, refused unless there is one for each
// of the frame's n appends.
func decodeAcks(body []byte, n int) ([][]byte, error) {
	if len(body) != 10*n {
		return nil, fmt.Errorf("icecore: %d bytes of acks for %d appends", len(body), n)
	}
	acks := make([][]byte, n)
	for i := range acks {
		acks[i] = body[10*i : 10*i+10]
	}
	return acks, nil
}

type logID struct {
	Stream, Writer string
	Epoch          uint64
}

// pending is a buffered event: (time, dedup or compaction key, payload).
type pending struct {
	time         uint64
	key, payload []byte
}

// BatchCodec is how a producer compresses each batch's payloads: zstd (PCZ5) by default, lz4
// (PCZ4), or not at all (PCB3).
type BatchCodec uint8

const (
	Uncompressed BatchCodec = iota
	LZ4
	Zstd
)

// zstdEnc writes PCZ5 blocks at zstd's default level (3).
// (a frame that says its length, even of nothing: what the nodes take, `oneZstdFrame`)
var zstdEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithSingleSegment(true), zstd.WithZeroFrames(true))

func encodeBatch(log logID, firstSeq uint64, events []pending, codec BatchCodec) ([]byte, error) {
	compress := codec != Uncompressed
	switch {
	case len(events) == 0 || len(events) > maxEvents:
		return nil, fmt.Errorf("icecore: %d events in a batch", len(events))
	case log.Stream == "" || log.Writer == "" || len(log.Stream) > maxName || len(log.Writer) > maxName:
		return nil, errors.New("icecore: stream and writer names must be 1..255 bytes")
	case firstSeq+uint64(len(events)) < firstSeq:
		return nil, errors.New("icecore: sequence overflow")
	}
	le := binary.LittleEndian
	// the payloads compressed first, so that the batch's size is known before its first byte:
	// one allocation, not a 1 MiB batch grown by doubling; and a compressed batch holds its own
	// size, not its payloads' (it is held in flight, counted by its length)
	var block []byte
	payloads := 0
	for _, e := range events {
		payloads += len(e.payload)
	}
	if compress {
		raw := make([]byte, 0, payloads)
		for _, e := range events {
			raw = append(raw, e.payload...)
		}
		if codec == Zstd {
			block = zstdEnc.EncodeAll(raw, nil)
		} else {
			block = make([]byte, lz4.CompressBlockBound(len(raw)))
			n, err := lz4.CompressBlock(raw, block, nil)
			if err != nil {
				return nil, err
			}
			block = block[:n]
		}
	}
	size := 4 + 2 + len(log.Stream) + 2 + len(log.Writer) + 8 + 8 + 4 + 8 + 4
	for _, e := range events {
		size += 14 + len(e.key)
	}
	if compress {
		size += 4 + 4 + len(block)
	} else {
		size += payloads
	}
	magic := "PCB3"
	switch codec {
	case LZ4:
		magic = "PCZ4"
	case Zstd:
		magic = "PCZ5"
	}
	b := append(make([]byte, 0, size), magic...)
	for _, n := range []string{log.Stream, log.Writer} {
		b = le.AppendUint16(b, uint16(len(n)))
		b = append(b, n...)
	}
	b = le.AppendUint64(b, log.Epoch)
	b = le.AppendUint64(b, firstSeq)
	b = le.AppendUint32(b, uint32(len(events)))
	b = le.AppendUint64(b, 0) // ident 0: the batch is its own identity
	if compress {
		b = le.AppendUint32(b, uint32(payloads))
	}
	for _, e := range events {
		if len(e.key) > maxKey || len(e.payload) >= dropped {
			return nil, errors.New("icecore: dedup key or payload too long")
		}
		b = le.AppendUint64(b, e.time)
		b = le.AppendUint16(b, uint16(len(e.key)))
		b = le.AppendUint32(b, uint32(len(e.payload)))
		b = append(b, e.key...)
		if !compress {
			b = append(b, e.payload...)
		}
	}
	if compress {
		b = le.AppendUint32(b, uint32(len(block)))
		b = append(b, block...)
	}
	if len(b)+4 > maxBatchBytes {
		return nil, fmt.Errorf("icecore: batch too large (%d bytes)", len(b)+4)
	}
	return le.AppendUint32(b, crc32.Checksum(b, castagnoli)), nil
}

type batch struct {
	log      logID
	first    uint64
	end      uint64 // one past the last sequence
	events   []Event
	keys     [][]byte // each event's dedup key (empty: none)
	blockOff int      // PCZ2, PCZ3: where the compressed block starts
}

// reader takes little-endian fields off a byte slice; a short read sets err and yields zeros
// for a fixed-width field and nothing for a longer one: a claimed length is the sender's, and
// allocating it before refusing the batch let a node exhaust the client.
type reader struct {
	b   []byte
	err error
}

var zeros [8]byte

func (r *reader) take(n int) []byte {
	if r.err != nil || n < 0 || len(r.b) < n {
		r.err = errors.New("icecore: truncated batch")
		if n >= 0 && n <= len(zeros) {
			return zeros[:n]
		}
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}
func (r *reader) u16() int    { return int(binary.LittleEndian.Uint16(r.take(2))) }
func (r *reader) u32() uint32 { return binary.LittleEndian.Uint32(r.take(4)) }
func (r *reader) u64() uint64 { return binary.LittleEndian.Uint64(r.take(8)) }

// unzstd decodes PCZ3 blocks (DecodeAll is safe for concurrent use: as many at once as
// GOMAXPROCS); a frame inflating past what a batch may hold is refused.
var unzstd, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(4*maxBatchBytes))

// oneZstdFrame says whether b is one standard zstd frame that says it holds rawLen bytes, and
// nothing else, as the nodes and the Rust SDK take (icecore's proto.rs, BatchCodec::decompress):
// no skippable or legacy frame, no second frame, no frame without its length, which
// allocates no more than rawLen before decoding.
func oneZstdFrame(b []byte, rawLen uint32) bool {
	var h zstd.Header
	if len(b) < 4 || binary.LittleEndian.Uint32(b) != 0xFD2FB528 || h.Decode(b) != nil ||
		!h.HasFCS || h.FrameContentSize != uint64(rawLen) {
		return false
	}
	at := h.HeaderSize
	for {
		if at+3 > len(b) {
			return false
		}
		bh := uint32(b[at]) | uint32(b[at+1])<<8 | uint32(b[at+2])<<16
		n := int(bh >> 3)
		switch (bh >> 1) & 3 {
		case 1: // RLE: one byte repeated
			n = 1
		case 3: // reserved
			return false
		}
		at += 3 + n
		if bh&1 == 1 {
			break
		}
	}
	if h.HasCheckSum {
		at += 4
	}
	return at == len(b)
}

// parseBatch verifies a batch (PCB3, PCZ4, PCZ5, or one of format 2 or 1) and returns its events,
// without dropped ones.
func parseBatch(b []byte) (*batch, error) {
	if len(b) < 32 || len(b) > maxBatchBytes {
		return nil, errors.New("icecore: bad batch length")
	}
	body := b[:len(b)-4]
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, errors.New("icecore: batch checksum mismatch")
	}
	magic := string(body[:4])
	v1, zst := magic == "PCB1", magic == "PCZ3" || magic == "PCZ5"
	z := zst || magic == "PCZ2" || magic == "PCZ4"
	wide := magic == "PCB3" || magic == "PCZ4" || magic == "PCZ5"
	if !v1 && !z && !wide && magic != "PCB2" {
		return nil, fmt.Errorf("icecore: bad batch magic %q", magic)
	}
	r := &reader{b: body[4:]}
	stream := string(r.take(r.u16()))
	writer := string(r.take(r.u16()))
	p := &batch{log: logID{stream, writer, r.u64()}}
	first := r.u64()
	count := r.u32()
	if wide {
		r.u64() // ident
	} else if !v1 {
		r.u32() // ident
	}
	// (refused before anything is sized from count: a batch cut short after it, from a node or the
	// network, must not size 2^32 events)
	if r.err != nil {
		return nil, r.err
	}
	if stream == "" || writer == "" || count == 0 || count > maxEvents ||
		first+uint64(count) < first {
		return nil, errors.New("icecore: bad batch header")
	}
	p.first, p.end = first, first+uint64(count)
	p.events, p.keys = make([]Event, 0, count), make([][]byte, 0, count)
	ev := func(i int, t uint64, key, payload []byte) {
		p.events = append(p.events, Event{Stream: stream, Writer: writer, Epoch: p.log.Epoch,
			Seq: first + uint64(i), EventTimeUs: t, Payload: payload})
		p.keys = append(p.keys, key)
	}
	if !z {
		for i := range int(count) {
			t, k := r.u64(), 0
			if !v1 {
				k = r.u16()
			}
			n := r.u32()
			if n == tombstone && !v1 {
				continue
			}
			key := r.take(k)
			payload := r.take(int(n))
			if r.err != nil {
				return nil, r.err
			}
			ev(i, t, key, payload)
		}
		if r.err == nil && len(r.b) != 0 {
			return nil, errors.New("icecore: trailing bytes in batch")
		}
		return p, r.err
	}
	rawLen := r.u32()
	type col struct {
		t       uint64
		key     []byte
		n       uint32
		dropped bool
	}
	cols := make([]col, 0, count)
	sum := uint64(0)
	for range count {
		t, k, n := r.u64(), r.u16(), r.u32()
		key := r.take(k)
		cols = append(cols, col{t, key, n &^ dropped, n&dropped != 0})
		sum += uint64(n &^ dropped)
	}
	blockLen := int(r.u32())
	if r.err != nil || sum != uint64(rawLen) || rawLen > 4*maxBatchBytes || blockLen != len(r.b) {
		return nil, errors.New("icecore: bad compressed batch")
	}
	p.blockOff = len(body) - blockLen
	raw := make([]byte, rawLen)
	if zst {
		var err error
		if !oneZstdFrame(r.b, rawLen) {
			return nil, errors.New("icecore: damaged compressed block: not one zstd frame of its length")
		}
		if raw, err = unzstd.DecodeAll(r.b, raw[:0]); err != nil || len(raw) != int(rawLen) {
			return nil, fmt.Errorf("icecore: damaged compressed block: %v", err)
		}
	} else if n, err := lz4.UncompressBlock(r.b, raw); err != nil || n != len(raw) {
		return nil, fmt.Errorf("icecore: damaged compressed block: %v", err)
	}
	at := 0
	for i, c := range cols {
		if !c.dropped {
			ev(i, c.t, c.key, raw[at:at+int(c.n)])
		}
		at += int(c.n)
	}
	return p, nil
}

// Control JSON: serde's `#[serde(tag = "op", rename_all = "snake_case")]` enum. Fields keep
// the Rust declaration order of every op that has them, so requests are byte-identical.
type control struct {
	Op       string      `json:"op"`
	Group    string      `json:"group,omitempty"`
	Stream   string      `json:"stream"`
	Cursor   *wireCursor `json:"cursor,omitempty"`
	MaxBytes *uint32     `json:"max_bytes,omitempty"`
	// Times: a read asks for its batches' node times (kindTimedBatches; a node before them
	// ignores it and answers kindBatches)
	Times  bool    `json:"times,omitempty"`
	TimeMs *uint64 `json:"time_ms,omitempty"`
	// a commit's generation (icecore's Control::Commit, peer protocol 9): a node keeps the join
	// of a group's commits of its highest (the Resume model's rule A)
	Generation uint64 `json:"generation,omitempty"`
}

// decodeTimedBatches is a kindTimedBatches body: a u32 count, that many u64 node times (ms; 0:
// not known), then the batches as a kindBatches body holds them. Refused if the times are not
// whole.
func decodeTimedBatches(b []byte) ([]uint64, []byte, error) {
	if len(b) < 4 {
		return nil, nil, errors.New("icecore: timed batches without their count")
	}
	n := uint64(binary.LittleEndian.Uint32(b))
	if n > uint64(len(b)-4)/8 {
		return nil, nil, fmt.Errorf("icecore: timed batches of %d bytes for %d times", len(b), n)
	}
	// (one batch a time, each whole with its length before it, and nothing after: an earlier change's review)
	rest := b[4+8*n:]
	for i := uint64(0); i < n; i++ {
		if len(rest) < 4 || uint64(binary.LittleEndian.Uint32(rest)) > uint64(len(rest)-4) {
			return nil, nil, fmt.Errorf("icecore: timed batches whose batches are not one for each of %d times", n)
		}
		rest = rest[4+binary.LittleEndian.Uint32(rest):]
	}
	if len(rest) > 0 {
		return nil, nil, fmt.Errorf("icecore: timed batches with %d bytes after their %d batches", len(rest), n)
	}
	times := make([]uint64, n)
	for i := range times {
		times[i] = binary.LittleEndian.Uint64(b[4+8*i:])
	}
	return times, b[4+8*n:], nil
}

// subscribeMany is a change of a feed of several streams' set: removes first.
// subscribe opens a feed of one stream from a cursor (icecore's `proto::Subscribe`).
// `from_start` false: what a node before protocol 6 asks for beside a cursor.
type subscribe struct {
	Stream    string      `json:"stream"`
	Cursor    *wireCursor `json:"cursor"`
	FromStart bool        `json:"from_start"`
}

type subscribeMany struct {
	Add    []string `json:"add,omitempty"`
	Remove []string `json:"remove,omitempty"`
}

// Changed is what a change of a Follow's set did: one part of its answer (one from the feed's
// node, one from each node carrying some of its streams), each naming its streams. Refused
// pairs a stream with why.
type Changed struct {
	Added   []string    `json:"added"`
	Removed []string    `json:"removed"`
	Refused [][2]string `json:"refused"`
}

type hello struct {
	Token  string  `json:"token"`
	NodeID *uint32 `json:"node_id"`
	// the peer protocol this client speaks: a node answers a read with times only to a
	// connection that says one with them
	Protocol uint32 `json:"protocol,omitempty"`
}

type controlResp struct {
	Op      string         `json:"op"`
	Cursor  *wireCursor    `json:"cursor"`
	Entries [][2]wireBytes `json:"entries"` // Vec<(Vec<u8>, Vec<u8>)>: arrays of numbers
	// each entry's order, the node keeps its newest by (absent from a node before it)
	Order []latestOrder `json:"order"`
	// a position's generation (0 from a node before 9)
	Generation uint64 `json:"generation"`
	// the node's floor of the stream: its delete took every writer log below it (0 from a node
	// of 4)
	Floor uint64 `json:"floor"`
	// ends: per writer log [writer, epoch, trimmed, end]; per writer [writer, the epoch it
	// fences below]
	Ends   [][4]json.RawMessage `json:"ends"`
	Newest [][2]json.RawMessage `json:"newest"`
	Nodes  []member             `json:"nodes"`
	// the nodes' dedup window and cap of ids per stream (ms, ids): a consumer keeps the ids it
	// delivered for as long; absent from a node without one, or of a version before it
	Dedup *[2]uint64 `json:"dedup"`
	// copy (an owned stream's, Control::Promise and Own): its runs, how far it holds them,
	// and why it refused the owner
	Log     [][2]uint64 `json:"log"`
	Held    uint64      `json:"held"`
	Refused *Refused    `json:"refused"`
	Ckpt    *uint64     `json:"ckpt"` // its checkpoint (F1-4); absent from a node before it
}

// member is one of a stream's nodes (`Control::Nodes`): an empty addr is the node that answered.
type member struct {
	ID     uint32 `json:"id"`
	Domain string `json:"domain"`
	Addr   string `json:"addr"`
}

// ends is a node's answer to `Control::Ends` (Rust's `Ends`): per writer log where retention
// took it to and its end, per writer the epoch it fences below.
type ends struct {
	logs   map[Log][2]uint64
	fences map[string]uint64
}

func (r *controlResp) ends() (ends, error) {
	a := ends{logs: map[Log][2]uint64{}, fences: map[string]uint64{}}
	if r.Op != "ends" {
		return a, fmt.Errorf("icecore: a node's answer to ends is %s", r.Op)
	}
	for _, e := range r.Ends {
		var l Log
		var trim, end uint64
		if err := errors.Join(json.Unmarshal(e[0], &l.Writer), json.Unmarshal(e[1], &l.Epoch),
			json.Unmarshal(e[2], &trim), json.Unmarshal(e[3], &end)); err != nil {
			return a, err
		}
		a.logs[l] = [2]uint64{trim, end}
	}
	for _, n := range r.Newest {
		var w string
		var f uint64
		if err := errors.Join(json.Unmarshal(n[0], &w), json.Unmarshal(n[1], &f)); err != nil {
			return a, err
		}
		a.fences[w] = f
	}
	return a, nil
}

func (r *controlResp) entries() []Entry {
	es := make([]Entry, len(r.Entries))
	for i, e := range r.Entries {
		es[i] = Entry{Key: e[0], Value: e[1]}
	}
	return es
}

// latestOrder is a compacted value's order on its node, newest last: (time, writer, epoch,
// seq), as JSON [time, writer, epoch, seq] (`Node::latest`'s `Order`).
type latestOrder struct {
	time   uint64
	writer string
	epoch  uint64
	seq    uint64
}

func (o *latestOrder) UnmarshalJSON(b []byte) error {
	var a [4]json.RawMessage
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	return errors.Join(json.Unmarshal(a[0], &o.time), json.Unmarshal(a[1], &o.writer),
		json.Unmarshal(a[2], &o.epoch), json.Unmarshal(a[3], &o.seq))
}

func (o latestOrder) less(p latestOrder) bool {
	return cmp.Or(cmp.Compare(o.time, p.time), cmp.Compare(o.writer, p.writer),
		cmp.Compare(o.epoch, p.epoch), cmp.Compare(o.seq, p.seq)) < 0
}

// latestAnswer is a node's answer to Latest: its entries, their order, and its floor.
type latestAnswer struct {
	entries []Entry
	order   []latestOrder
	floor   uint64
}

// mergeLatest is nodes' answers merged: each key's newest by the order its node answers with it,
// the smaller value of two of one order, and none below the highest floor among the answers
// (Rust's merge_latest; crates/models/src/latest.rs, `floors`), with that floor. An answer without its order (a node from before it) is not merged by
// a guess: the first answer is then taken alone, as before.
func mergeLatest(answers []latestAnswer) latestAnswer {
	for _, a := range answers {
		if len(a.order) != len(a.entries) {
			return answers[0]
		}
	}
	var floor uint64
	for _, a := range answers {
		floor = max(floor, a.floor)
	}
	newest := map[string]int{} // key -> index in out
	var out []Entry
	var orders []latestOrder
	for _, a := range answers {
		for i, e := range a.entries {
			o := a.order[i]
			if o.epoch < floor {
				continue // a deleted value, from a node behind the delete
			}
			j, ok := newest[string(e.Key)]
			switch {
			case !ok:
				newest[string(e.Key)] = len(out)
				out, orders = append(out, e), append(orders, o)
			// (of one order, the smaller value, whichever node answered first)
			case orders[j].less(o) || (orders[j] == o && bytes.Compare(e.Value, out[j].Value) < 0):
				out[j], orders[j] = e, o
			}
		}
	}
	sort.Sort(byKey{out, orders})
	return latestAnswer{out, orders, floor}
}

// byKey sorts entries by key, their orders with them.
type byKey struct {
	e []Entry
	o []latestOrder
}

func (b byKey) Len() int           { return len(b.e) }
func (b byKey) Less(i, j int) bool { return bytes.Compare(b.e[i].Key, b.e[j].Key) < 0 }
func (b byKey) Swap(i, j int) {
	b.e[i], b.e[j] = b.e[j], b.e[i]
	b.o[i], b.o[j] = b.o[j], b.o[i]
}

// wireBytes is serde's Vec<u8>: an array of numbers, each a byte (a number over 255 is refused,
// not cut to its low bits).
type wireBytes []byte

func (b *wireBytes) UnmarshalJSON(j []byte) error {
	var nums []uint16
	if err := json.Unmarshal(j, &nums); err != nil {
		return err
	}
	*b = make([]byte, len(nums))
	for i, x := range nums {
		if x > 255 {
			return fmt.Errorf("icecore: a byte of %d", x)
		}
		(*b)[i] = byte(x)
	}
	return nil
}

// wireCursor is a cursor as JSON: [[writer, epoch, next seq], ...]. Never nil when sent: Rust
// wants [] for an empty cursor, not null.
type wireCursor []wireEntry

type wireEntry struct {
	Writer     string
	Epoch, Seq uint64
}

func (e wireEntry) MarshalJSON() ([]byte, error) {
	return json.Marshal([]any{e.Writer, e.Epoch, e.Seq})
}

func (e *wireEntry) UnmarshalJSON(b []byte) error {
	var a []json.RawMessage
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	if len(a) != 3 {
		return fmt.Errorf("icecore: bad cursor entry %s", b)
	}
	return errors.Join(json.Unmarshal(a[0], &e.Writer), json.Unmarshal(a[1], &e.Epoch),
		json.Unmarshal(a[2], &e.Seq))
}
