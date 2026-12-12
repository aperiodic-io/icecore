package icecore

// Owned streams: one owner per stream gives its events dense sequence numbers, and an owner
// that takes over fences the one it supersedes, which stops at its next batch.
//
// The owner runs on a node (icecore's complexity audit S5): an Owner asks one node of the
// cluster for each operation (frame kind 19, Kind::Owner), and that node runs the owned
// protocol with the stream's nodes for it (icecore_node::owner; the model is icecore's
// crates/models/src/owner_rpc.rs). The node holds the owner under its claim's epoch: one that
// restarted, or another node, holds none, and answers reclaim: the caller takes over again
// (Own), which fences the old claim. As the Rust SDK's owner (clients/rust/src/owned.rs).

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// ownerWriter is the writer of an owned stream's logs (proto's OWNER): one log an owner epoch.
const ownerWriter = "__owner"

// kindOwner is an owned stream's request to the node that runs its owner, and its answer: a
// JSON head after its length (uint32, little endian), then raw bytes (proto's encode_owner).
const kindOwner = 19

// A Refused's kinds (proto's Refused).
const (
	RefusedFenced    = "fenced"    // an owner of Epoch took over
	RefusedDeleted   = "deleted"   // the stream is deleted below Epoch
	RefusedMalformed = "malformed" // not a log of the owner's
)

// Refused is the nodes' refusal of an owner, at a majority: errors.As finds it in Takeover's
// and Append's errors.
type Refused struct {
	Kind  string
	Epoch uint64
}

func (r *Refused) Error() string {
	switch r.Kind {
	case RefusedFenced:
		return fmt.Sprintf("icecore: fenced: an owner of epoch %d took over", r.Epoch)
	case RefusedDeleted:
		return fmt.Sprintf("icecore: the stream is deleted below epoch %d", r.Epoch)
	}
	return "icecore: not a log of the owner's"
}

// OwnerAnswer is the node's answer that is neither a refusal at a majority nor a fork's:
// Code "reclaim" (the node holds no owner of the claim: take over again), "seq_mismatch" (the
// owner's next sequence number is At), "unknown" (the outcome is not known: take over again,
// and read).
type OwnerAnswer struct {
	Code string
	At   uint64
	Why  string
}

func (a *OwnerAnswer) Error() string { return "icecore: " + a.Code + ": " + a.Why }

// OwnedEvent is an event an owner appends: its time in µs and its payload.
type OwnedEvent struct {
	TimeUs  uint64
	Payload []byte
}

// Owner is a stream's owner, at one epoch, on the node that runs it. Not for concurrent use.
type Owner struct {
	cl     *Client
	node   int
	stream string
	epoch  uint64
	len    uint64
	ckpt   *uint64
	// an append's outcome is unknown: the owner takes no other until it takes over again
	poisoned bool
}

// ownerResp is proto's OwnerResp.
type ownerResp struct {
	Is    string  `json:"is"`
	Epoch uint64  `json:"epoch"`
	Len   uint64  `json:"len"`
	Ckpt  *uint64 `json:"ckpt"`
	Seq   uint64  `json:"seq"`
	Owns  bool    `json:"owns"`
	Whole bool    `json:"whole"`
	Code  string  `json:"code"`
	At    uint64  `json:"at"`
	Why   string  `json:"why"`
	raw   json.RawMessage
}

// encodeOwner is proto's encode_owner: head's JSON after its length, then tail.
func encodeOwner(head any, tail []byte) []byte {
	j, _ := json.Marshal(head)
	b := binary.LittleEndian.AppendUint32(nil, uint32(len(j)))
	return append(append(b, j...), tail...)
}

// decodeOwner is proto's decode_owner: the head and the tail, refused if cut short.
func decodeOwner(b []byte) (ownerResp, []byte, error) {
	var r ownerResp
	if len(b) < 4 {
		return r, nil, errors.New("icecore: an owner's frame cut short")
	}
	n := uint64(binary.LittleEndian.Uint32(b))
	if 4+n > uint64(len(b)) {
		return r, nil, errors.New("icecore: an owner's frame cut short")
	}
	if err := json.Unmarshal(b[4:4+n], &r); err != nil {
		return r, nil, err
	}
	r.raw = b[4 : 4+n]
	return r, b[4+n:], nil
}

// refusal is r's refusal as an error (nil: none): a *Refused for a node's refusal at a
// majority, a *ForkRefused for a fork's, an *OwnerAnswer for any other.
func (r ownerResp) refusal() error {
	if r.Is != "refused" {
		return nil
	}
	switch r.Code {
	case RefusedFenced, RefusedDeleted:
		return fmt.Errorf("icecore: %s: %w", r.Why, &Refused{Kind: r.Code, Epoch: r.At})
	case RefusedMalformed:
		return fmt.Errorf("icecore: %s: %w", r.Why, &Refused{Kind: r.Code})
	case ForkNotOwned, ForkBeyondEnd, ForkConflict, ForkExists:
		return fmt.Errorf("icecore: %s: %w", r.Why, &ForkRefused{Kind: r.Code, Len: r.At})
	}
	return &OwnerAnswer{Code: r.Code, At: r.At, Why: r.Why}
}

// owner sends node req (with tail) and reads its answer: its head and tail, or its refusal.
func (cl *Client) owner(ctx context.Context, node int, req any, tail []byte) (ownerResp, []byte, error) {
	body := encodeOwner(req, tail)
	f, err := cl.call(ctx, node, kindOwner, body)
	// (its node down: the next that takes the dial holds no owner of the claim, and says
	// whether a newer claim fenced it, or to claim again; nothing is stored)
	for i := 1; i < len(cl.addrs) && errors.As(err, new(notSent)); i++ {
		f, err = cl.call(ctx, (node+i)%len(cl.addrs), kindOwner, body)
	}
	if err != nil {
		return ownerResp{}, nil, err
	}
	if f.kind != kindOwner {
		return ownerResp{}, nil, fmt.Errorf("icecore: unexpected frame kind %d: %s", f.kind, f.body)
	}
	r, t, err := decodeOwner(f.body)
	if err == nil {
		err = r.refusal()
	}
	return r, t, err
}

// ownerOnce sends req to the first node from the stream's preferred one that takes the dial
// (one that cannot be dialled was sent nothing), and reads its answer, with the node.
func (cl *Client) ownerOnce(ctx context.Context, stream string, req any) (int, ownerResp, error) {
	start, n := cl.preferred(stream), len(cl.addrs)
	var err error
	for i := range n {
		node := (start + i) % n
		var r ownerResp
		r, _, err = cl.owner(ctx, node, req, nil)
		if !errors.As(err, new(notSent)) {
			return node, r, err
		}
	}
	return 0, ownerResp{}, err
}

// Own takes stream over at a new epoch, the wall clock in nanoseconds (Rust's Client::own).
// A claim no node answered (its node gone mid-claim) is claimed again, newer: a newer claim
// fences whatever the lost one did (crates/models/src/owner_rpc.rs, Claim).
func (cl *Client) Own(ctx context.Context, stream string) (*Owner, error) {
	for tries := len(cl.addrs); ; tries-- {
		o, err := cl.Takeover(ctx, stream, epochNow())
		if err == nil || tries <= 1 || ctx.Err() != nil || errors.As(err, new(*Refused)) || errors.As(err, new(*OwnerAnswer)) {
			return o, err
		}
	}
}

// Takeover takes stream over at epoch, above every owner before it, on the node that runs it:
// a majority of the stream's nodes must promise, and hold the owner's log before it returns.
// Refused (a *Refused of kind fenced) if a majority promised a newer owner, of kind deleted if
// the stream is deleted below epoch; a door's refusal of the request is said as it is.
func (cl *Client) Takeover(ctx context.Context, stream string, epoch uint64) (*Owner, error) {
	req := map[string]any{"op": "claim", "stream": stream, "epoch": epoch}
	node, r, err := cl.ownerOnce(ctx, stream, req)
	if err != nil {
		return nil, err
	}
	if r.Is != "claimed" {
		return nil, fmt.Errorf("icecore: unexpected %s answer", r.Is)
	}
	return &Owner{cl: cl, node: node, stream: stream, epoch: epoch, len: r.Len, ckpt: r.Ckpt}, nil
}

func (o *Owner) Epoch() uint64 { return o.epoch }

// Len is the sequence number the next event takes: every one below it is acknowledged.
func (o *Owner) Len() uint64 { return o.len }

// Append appends events at the next sequence numbers: the first of them, once a majority of
// the stream's nodes hold the log through it. A refused append (a *Refused: a newer owner, a
// delete) stores nothing a reader will read. Any other failure (the node lost, an outcome it
// does not know) is an outcome not known, which leaves the owner to take over again (a new
// Owner), and read.
func (o *Owner) Append(ctx context.Context, events []OwnedEvent) (uint64, error) {
	return o.append(ctx, events, false)
}

// ControlEvent is an owned stream's control event (icecore's the design notes, "Control
// events"; Rust's owned::ControlEvent): an event whose payload is JSON with a "type". Type
// "checkpoint": State, the owner's state; "handoff": the owner of epoch FromEpoch hands the
// stream to To, with Note (advisory: it fences no one); "fork": a fork of From at At.
type ControlEvent struct {
	Type      string
	State     json.RawMessage
	FromEpoch uint64
	To, Note  string
	From      string
	At        uint64
}

// ParseControlEvent is the control event payload is, or false: another event.
func ParseControlEvent(payload []byte) (ControlEvent, bool) {
	var v map[string]json.RawMessage
	if json.Unmarshal(payload, &v) != nil {
		return ControlEvent{}, false
	}
	var e ControlEvent
	// (a JSON null unmarshals into a scalar and leaves its zero value: it is no value)
	field := func(k string, to any) bool {
		raw, ok := v[k]
		return ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) && json.Unmarshal(raw, to) == nil
	}
	if !field("type", &e.Type) {
		return ControlEvent{}, false
	}
	var ok bool
	switch e.Type {
	case "checkpoint":
		e.State, ok = v["state"]
	case "handoff":
		ok = field("from", &e.FromEpoch) && field("to", &e.To) && field("note", &e.Note)
	case "fork":
		ok = field("from", &e.From) && field("at", &e.At)
	}
	return e, ok
}

// Checkpoint appends a checkpoint of state (JSON) at time timeUs, as Append does: once
// acknowledged it is the stream's latest, which a takeover is handed (ReadCheckpoint), and
// retention keeps the stream from it. Its sequence number.
func (o *Owner) Checkpoint(ctx context.Context, timeUs uint64, state json.RawMessage) (uint64, error) {
	p, err := json.Marshal(map[string]any{"type": "checkpoint", "state": state})
	if err != nil {
		return 0, err
	}
	return o.append(ctx, []OwnedEvent{{timeUs, p}}, true)
}

// Handoff appends a handoff from this owner to to, with note, at time timeUs, as Append does:
// advisory, it fences no one; the next owner reads it (LastHandoff) while it is the stream's
// last event. Its sequence number.
func (o *Owner) Handoff(ctx context.Context, timeUs uint64, to, note string) (uint64, error) {
	p, _ := json.Marshal(map[string]any{"type": "handoff", "from": o.epoch, "to": to, "note": note})
	return o.append(ctx, []OwnedEvent{{timeUs, p}}, false)
}

// CheckpointSeq is the stream's latest checkpoint the owner knows, and whether there is one.
func (o *Owner) CheckpointSeq() (uint64, bool) {
	if o.ckpt == nil {
		return 0, false
	}
	return *o.ckpt, true
}

// controlAnswer is proto's OwnerResp::Control: the latest checkpoint (its number and state)
// and the last event if a handoff (its number, from, to, note).
type controlAnswer struct {
	Ckpt    *[2]json.RawMessage `json:"ckpt"`
	Handoff *[4]json.RawMessage `json:"handoff"`
}

func (o *Owner) control(ctx context.Context) (controlAnswer, error) {
	var c controlAnswer
	req := map[string]any{"op": "control", "stream": o.stream, "epoch": o.epoch}
	r, _, err := o.cl.owner(ctx, o.node, req, nil)
	if err == nil {
		err = json.Unmarshal(r.raw, &c)
	}
	return c, err
}

// ReadCheckpoint is the stream's latest checkpoint the owner knows, read (ok false: none).
func (o *Owner) ReadCheckpoint(ctx context.Context) (seq uint64, state json.RawMessage, ok bool, err error) {
	c, err := o.control(ctx)
	if err != nil || c.Ckpt == nil {
		return 0, nil, false, err
	}
	if err := json.Unmarshal(c.Ckpt[0], &seq); err != nil {
		return 0, nil, false, err
	}
	return seq, c.Ckpt[1], true, nil
}

// LastHandoff is the stream's last event if it is a handoff and retention left it (ok false:
// none). A handoff followed by any event is no longer the last word.
func (o *Owner) LastHandoff(ctx context.Context) (seq uint64, h ControlEvent, ok bool, err error) {
	c, err := o.control(ctx)
	if err != nil || c.Handoff == nil {
		return 0, ControlEvent{}, false, err
	}
	h.Type = "handoff"
	for i, to := range []any{&seq, &h.FromEpoch, &h.To, &h.Note} {
		if err := json.Unmarshal(c.Handoff[i], to); err != nil {
			return 0, ControlEvent{}, false, err
		}
	}
	return seq, h, true, nil
}

func (o *Owner) append(ctx context.Context, events []OwnedEvent, ckpt bool) (uint64, error) {
	if o.poisoned {
		return 0, errors.New("icecore: an earlier append's outcome is unknown: take over again")
	}
	ps := make([]pending, len(events))
	for i, e := range events {
		ps[i] = pending{time: e.TimeUs, payload: e.Payload}
	}
	b, err := encodeBatch(logID{o.stream, ownerWriter, o.epoch}, o.len, ps, Uncompressed)
	if err != nil {
		return 0, err
	}
	// (the number it expects: a batch sent again after a lost answer is stored there or not
	// at all, icecore's crates/models/src/owner_rpc.rs rule expect_seq)
	req := map[string]any{"op": "append", "stream": o.stream, "epoch": o.epoch, "expect": o.len, "ckpt": ckpt}
	o.poisoned = true
	r, _, err := o.cl.owner(ctx, o.node, req, b)
	var answer *OwnerAnswer
	switch {
	case errors.As(err, &answer) && answer.Code != "unknown", errors.As(err, new(*Refused)):
		// (refused: nothing stored, and the claim is over)
		o.poisoned = false
		return 0, err
	case err != nil:
		return 0, err
	case r.Is != "stored":
		return 0, fmt.Errorf("icecore: unexpected %s answer", r.Is)
	}
	o.len, o.poisoned = r.Seq+uint64(len(events)), false
	if ckpt {
		seq := r.Seq
		o.ckpt = &seq
	}
	return r.Seq, nil
}

// Read is the log's events from sequence number from, at most about maxBytes of them.
func (o *Owner) Read(ctx context.Context, from uint64, maxBytes uint32) ([]Event, error) {
	req := map[string]any{"op": "read", "stream": o.stream, "epoch": o.epoch, "from": from, "max_bytes": maxBytes}
	_, tail, err := o.cl.owner(ctx, o.node, req, nil)
	if err != nil || len(tail) == 0 {
		return nil, err
	}
	b, err := parseBatch(tail)
	if err != nil {
		return nil, err
	}
	return b.events, nil
}

// toldWait is the longest Told waits for the nodes to answer (the node waits it).
const toldWait = 500 * time.Millisecond

// Told tells every node what the owner knows acknowledged, and waits for them to answer: once
// it returns, a reader of each node that answered reads through the owner's last append. Best
// effort: it waits toldWait at most. Its error is ctx's (Rust's Owner::told).
func (o *Owner) Told(ctx context.Context) error {
	req := map[string]any{"op": "current", "stream": o.stream, "epoch": o.epoch, "told": true}
	_, _, _ = o.cl.owner(ctx, o.node, req, nil)
	return ctx.Err()
}

// A ForkRefused's kinds (Rust's owned::ForkRefused; the gateway's 409 codes).
const (
	ForkNotOwned  = "not_owned"  // the stream forked is not owned
	ForkBeyondEnd = "beyond_end" // past the stream's end: it has Len events
	ForkConflict  = "conflict"   // the stream forked to is a fork of it at another point
	ForkExists    = "exists"     // the stream forked to is no fork of it
)

// ForkRefused is a fork refused before anything was taken over: errors.As finds it in Fork's
// error.
type ForkRefused struct {
	Kind string
	Len  uint64 // ForkBeyondEnd: how many events the stream forked has
}

func (r *ForkRefused) Error() string {
	if r.Kind == ForkBeyondEnd {
		return fmt.Sprintf("icecore: fork refused: %s (the stream has %d events)", r.Kind, r.Len)
	}
	return "icecore: fork refused: " + r.Kind
}

// forkEvent is the event a fork of from at at writes at at: serde_json's bytes of Rust's
// owned::fork_event (keys in order; in a string, only `"`, `\` and control characters escaped,
// \b \t \n \f \r short and the rest \u00xx), so that a fork one SDK cut short another goes on
// with.
func forkEvent(from string, at uint64) []byte {
	b := fmt.Appendf(nil, `{"at":%d,"from":"`, at)
	for _, r := range from {
		switch {
		case r == '"' || r == '\\':
			b = append(b, '\\', byte(r))
		case r < 0x20:
			if c := strings.IndexRune("\b\t\n\f\r", r); c >= 0 {
				b = append(b, '\\', "btnfr"[c])
			} else {
				b = fmt.Appendf(b, `\u%04x`, r)
			}
		default:
			b = utf8.AppendRune(b, r)
		}
	}
	return append(b, `","type":"fork"}`...)
}

// Fork forks owned stream from at sequence number at to owned stream to (Rust's Client::fork;
// the model is icecore's crates/models/src/fork.rs, Forks): a node copies from's first at
// events into to, times and bytes alike, then the fork event at at. It returns to's owner, at
// the wall clock's epoch, whose events go on at at+1; nil and no error if to already is this
// fork whole (a retry after it finished), whose owner keeps it. Asked again after a fork cut
// short, it goes on from where the copy got to. Refused (a *ForkRefused) before anything is
// taken over.
func (cl *Client) Fork(ctx context.Context, from string, at uint64, to string) (*Owner, error) {
	epoch := epochNow()
	req := map[string]any{"op": "fork", "from": from, "at": at, "to": to, "epoch": epoch}
	node, r, err := cl.ownerOnce(ctx, to, req)
	switch {
	case err != nil:
		return nil, err
	case r.Is != "forked":
		return nil, fmt.Errorf("icecore: unexpected %s answer", r.Is)
	case r.Whole:
		return nil, nil
	}
	return &Owner{cl: cl, node: node, stream: to, epoch: epoch, len: r.Len}, nil
}
