package icecore

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// frameServer is a node over TCP that answers a hello with this client's protocol and every
// other frame as `answer` says (no answer when ok is false); dials counts its connections.
func frameServer(t *testing.T, answer func(kind byte, body []byte) (k byte, out []byte, ok bool)) (string, *atomic.Int32) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	dials := new(atomic.Int32)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			dials.Add(1)
			go serveFrames(c, answer)
		}
	}()
	return "tcp://" + l.Addr().String(), dials
}

func serveFrames(c net.Conn, answer func(byte, []byte) (byte, []byte, bool)) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		var hdr [13]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		body := make([]byte, binary.LittleEndian.Uint32(hdr[:])-9)
		if _, err := io.ReadFull(r, body); err != nil {
			return
		}
		kind, out, ok := byte(kindAck), binary.LittleEndian.AppendUint32(nil, peerProtocol), true
		if hdr[4] != kindHello {
			kind, out, ok = answer(hdr[4], body)
		}
		if ok {
			f := encodeFrame(kind, 0, out)
			copy(f[5:13], hdr[5:13])
			if _, err := c.Write(f); err != nil {
				return
			}
		}
	}
}

// Why: a feed's connection is its own and lives past the ctx it was opened with: the deadline
// of that ctx, put on the connection's writes for the hello, must not fail every later change.
func TestAFeedChangedAfterItsOpeningDeadlineIsStillSent(t *testing.T) {
	addr, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { return 0, nil, false })
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	f, err := cl.Follow(ctx, []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	time.Sleep(200 * time.Millisecond)
	if err := f.Change([]string{"b"}, nil); err != nil {
		t.Fatalf("a change after the opening ctx's deadline: %v", err)
	}
}

// Why: a feed is read in one goroutine (Next) while another asks what it holds (Members, to
// open it again elsewhere): the set they share must not be a data race (go test -race).
func TestAFeedsMembersAreReadWhileItIsRead(t *testing.T) {
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		return kindControlResp, []byte(`{"added":["a"],"removed":["b"]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	f, err := cl.Follow(context.Background(), []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			_ = f.Members()
		}
	}()
	for range 20 {
		if _, _, err := f.Next(context.Background()); err != nil {
			t.Fatal(err)
		}
		_ = f.Change([]string{"a"}, []string{"b"})
	}
	<-done
	if m := f.Members(); len(m) != 1 || m[0] != "a" {
		t.Fatalf("%v", m)
	}
}

// Why: Close ends the client: a request after it fails, and dials no node again.
func TestAClosedClientDialsNoNode(t *testing.T) {
	addr, dials := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		return kindControlResp, []byte(`{"op":"latest","entries":[]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Latest(context.Background(), "s"); err != nil {
		t.Fatal(err)
	}
	cl.Close()
	if _, err := cl.Latest(context.Background(), "s"); !errors.Is(err, ErrClosed) {
		t.Fatalf("a request after Close: %v", err)
	}
	if _, err := cl.Follow(context.Background(), []string{"s"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("a feed after Close: %v", err)
	}
	if n := dials.Load(); n != 1 {
		t.Fatalf("%d dials", n)
	}
}

// Why: an append in flight is retried in the background for up to 30s whatever its caller's
// ctx does, but not past its client's Close: it ends then, its outcome unknown, and redials
// nothing.
func TestAnAppendInFlightEndsWithItsClient(t *testing.T) {
	addr, dials := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		if kind == kindControl {
			return kindError, []byte("no"), true
		}
		return 0, nil, false // (an append is never answered)
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	p := cl.Producer("s", "w")
	p.Send(1, nil, []byte("e"))
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	cl.Close()
	before := dials.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = p.Sync(ctx)
	if err == nil || errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("an append in flight at Close: %v", err)
	}
	if n := dials.Load(); n != before {
		t.Fatalf("%d dials after Close", n-before)
	}
}

// Why: an owner's log need not start at 0 (one taken over from a copy that held 3 events and
// named no run starts at 3): a read below it is an error, not a panic of the caller's process.
func TestAReadBelowTheOwnersLogIsAnError(t *testing.T) {
	node := fakeOwned(t, 1, func(map[string]json.RawMessage) (byte, []byte) {
		return kindControlResp, []byte(`{"op":"copy","fence":1,"log":[],"held":3}`)
	})
	o, err := ownedClient(t, node).Own(context.Background(), "acme/s")
	if err != nil {
		t.Fatal(err)
	}
	if evs, err := o.Read(context.Background(), 0, 1<<20); err == nil {
		t.Fatalf("read %v", evs)
	}
}

// Why: a key or value byte the node sends as a number over 255 is damage, never a byte cut
// to its low bits.
func TestAnEntryByteOver255IsRefused(t *testing.T) {
	addr, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		return kindControlResp, []byte(`{"op":"latest","entries":[[[300],[1]]]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if es, err := cl.Latest(context.Background(), "s"); err == nil {
		t.Fatalf("entries %v", es)
	}
}

// testCerts is a CA and a certificate it issued for 127.0.0.1 (PEM), and a pool trusting the CA.
func testCerts(t *testing.T) (ca, cert, key []byte, pool *x509.CertPool) {
	pemOf := func(kind string, der []byte) []byte {
		return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
	}
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "node"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, _ := x509.MarshalPKCS8PrivateKey(leafKey)
	pool = x509.NewCertPool()
	pool.AddCert(caCert)
	return pemOf("CERTIFICATE", caDER), pemOf("CERTIFICATE", leafDER), pemOf("PRIVATE KEY", keyDER), pool
}

// Why: a node that serves TLS is reached at tls://host:port, its certificate checked against
// the client's CAs and the address's host; a client that does not trust its CA gets no answer.
func TestATLSNodeIsReachedAtItsTLSAddressAndChecked(t *testing.T) {
	_, cert, key, pool := testCerts(t)
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	l, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serveFrames(c, func(byte, []byte) (byte, []byte, bool) {
				return kindControlResp, []byte(`{"op":"latest","entries":[[[1],[2]]]}`), true
			})
		}
	}()
	addr := "tls://" + l.Addr().String()
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	cl.TLS = &tls.Config{RootCAs: pool}
	defer cl.Close()
	es, err := cl.Latest(context.Background(), "s")
	if err != nil || len(es) != 1 || es[0].Value[0] != 2 {
		t.Fatalf("%v %v", es, err)
	}
	stranger, _ := Connect([]string{addr}, "tok") // (the system's CAs: not this one)
	defer stranger.Close()
	if _, err := stranger.Latest(context.Background(), "s"); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("a client that does not trust the node's CA: %v", err)
	}
}

// Why: how long a request waits for its node, and an append is retried, are the deployment's
// to set (a node far away, an application that would rather fail fast); unset, 1.5 s and 30 s.
func TestTimeoutsAreTheClientsToSet(t *testing.T) {
	addr, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { return 0, nil, false })
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if cl.RPCTimeout != 1500*time.Millisecond || cl.AppendDeadline != 30*time.Second {
		t.Fatalf("defaults %v %v", cl.RPCTimeout, cl.AppendDeadline)
	}
	cl.RPCTimeout, cl.AppendDeadline = 50*time.Millisecond, 300*time.Millisecond
	start := time.Now()
	if _, err := cl.Latest(context.Background(), "s"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("a request took %v", took)
	}
	p := cl.Producer("s", "w")
	p.Send(1, nil, []byte("e"))
	start = time.Now()
	if err := p.Sync(context.Background()); err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("%v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("an append took %v", took)
	}
}

// Why: a copy whose first run does not start at 0 is not a log of the owner's: it is passed
// over as malformed, never taken over and sent on to the nodes as the owner's log.
func TestACopyWhoseLogDoesNotStartAtZeroIsMalformed(t *testing.T) {
	var owns atomic.Int32
	node := fakeOwned(t, 1, func(req map[string]json.RawMessage) (byte, []byte) {
		if string(req["op"]) == `"own"` {
			owns.Add(1)
		}
		return kindControlResp, []byte(`{"op":"copy","fence":1,"log":[[1,3]],"held":5}`)
	})
	_, err := ownedClient(t, node).Own(context.Background(), "acme/s")
	var r *Refused
	if !errors.As(err, &r) || r.Kind != RefusedMalformed {
		t.Fatalf("%v", err)
	}
	if n := owns.Load(); n != 0 {
		t.Fatalf("%d own requests", n)
	}
}

// Why: a timeout left 0 (a Client made with its fields unset) is the default, not a deadline
// already past that fails every request.
func TestATimeoutOfZeroIsTheDefault(t *testing.T) {
	addr, _ := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		if kind == kindAppend {
			return kindAck, []byte{0, 2, 0, 0, 0, 0, 0, 0, 0, 0}, true
		}
		return kindControlResp, []byte(`{"op":"latest","entries":[]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.RPCTimeout, cl.AppendDeadline, cl.AppendWindow = 0, 0, 0
	if _, err := cl.Latest(context.Background(), "s"); err != nil {
		t.Fatal(err)
	}
	p := cl.Producer("s", "w")
	p.Send(1, nil, []byte("e"))
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Why: Close ends what is dialing too: a feed whose node takes the connection and never
// answers its hello returns at Close, not never (its ctx has no deadline).
func TestCloseEndsADialInFlight(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close() // (held open, never answered)
		}
	}()
	cl, err := Connect([]string{"tcp://" + l.Addr().String()}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := cl.Follow(context.Background(), []string{"s"})
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cl.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a feed opened across Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Follow still dialing 2s after Close")
	}
}

// Why: a put is acknowledged on two of three nodes, and a node behind answers without it: the
// newest values are merged from enough nodes, each key's newest by the order its node answers
// with it (crates/models/src/latest.rs, `NewestAcked`). One node's answer, the preferred one's,
// missed the put (CI run 47244843651, an earlier change, in the Rust SDK; the Go one read alike).
func TestTheNewestValuesHoldAPutOneNodeMissed(t *testing.T) {
	node := func(answer string) string {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			if strings.Contains(string(body), `"nodes"`) {
				return kindError, []byte("no"), true // (every node is the stream's)
			}
			return kindControlResp, []byte(answer), true
		})
		return addr
	}
	behind := node(`{"op":"latest","entries":[[[1],[1]]],"order":[[1,"w",1,0]]}`)
	held := []string{
		node(`{"op":"latest","entries":[[[1],[2]],[[2],[9]]],"order":[[2,"w",1,1],[0,"w",1,2]]}`),
		node(`{"op":"latest","entries":[[[1],[2]],[[2],[9]]],"order":[[2,"w",1,1],[0,"w",1,2]]}`),
	}
	for _, addrs := range [][]string{{behind, held[0], held[1]}, {held[0], behind, held[1]}, {held[0], held[1], behind}} {
		cl, err := Connect(addrs, "tok")
		if err != nil {
			t.Fatal(err)
		}
		es, err := cl.Latest(context.Background(), "state")
		cl.Close()
		if err != nil || len(es) != 2 || es[0].Value[0] != 2 || es[1].Value[0] != 9 {
			t.Fatalf("the node behind at %d: %v %v", slices.Index(addrs, behind), es, err)
		}
	}
}

// Why: a node from before the order was answered gives keys and values only: its answer is
// taken alone, as before, never mixed with another's by a guess.
func TestALatestAnswerWithoutItsOrderIsTakenAlone(t *testing.T) {
	old := latestAnswer{entries: []Entry{{Key: []byte("k"), Value: []byte("old")}}}
	new := latestAnswer{entries: []Entry{{Key: []byte("k"), Value: []byte("new")}}, order: []latestOrder{{9, "w", 1, 0}}}
	if got := mergeLatest([]latestAnswer{old, new}).entries; len(got) != 1 || string(got[0].Value) != "old" {
		t.Fatalf("%v", got)
	}
	if got := mergeLatest([]latestAnswer{new, old}).entries; len(got) != 1 || string(got[0].Value) != "new" {
		t.Fatalf("%v", got)
	}
}

// Why: a node that has not heard of a delete yet gives what it took; the merge drops what is
// below the highest floor among the answers (crates/models/src/latest.rs, `NotResurrected`), and
// of two values of one order (a conflicting retry) keeps the smaller, whichever node answered
// first (Rust's merge_latest).
func TestTheNewestValuesDropWhatADeleteTookAndBreakTiesBySize(t *testing.T) {
	o := func(time, epoch, seq uint64) latestOrder { return latestOrder{time, "w", epoch, seq} }
	behind := latestAnswer{
		entries: []Entry{{Key: []byte{1}, Value: []byte("deleted")}, {Key: []byte{2}, Value: []byte("b")}},
		order:   []latestOrder{o(9, 3, 0), o(5, 8, 1)},
	}
	held := latestAnswer{
		entries: []Entry{{Key: []byte{2}, Value: []byte("a")}},
		order:   []latestOrder{o(5, 8, 1)},
		floor:   7,
	}
	for _, as := range [][]latestAnswer{{behind, held}, {held, behind}} {
		got := mergeLatest(as)
		if len(got.entries) != 1 || string(got.entries[0].Value) != "a" || got.floor != 7 {
			t.Fatalf("%+v", got)
		}
	}
}

// Why: the nodes a read needs are asked at once: one after another, each answer's time adds to
// the read's.
func TestTheNodesAReadOfTheNewestValuesNeedsAreAskedAtOnce(t *testing.T) {
	var addrs []string
	for range 3 {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			if strings.Contains(string(body), `"nodes"`) {
				return kindError, []byte("no"), true
			}
			time.Sleep(150 * time.Millisecond)
			return kindControlResp, []byte(`{"op":"latest","entries":[],"order":[],"floor":0}`), true
		})
		addrs = append(addrs, addr)
	}
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if _, err := cl.Latest(context.Background(), "state"); err != nil { // (the connections, dialled)
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := cl.Latest(context.Background(), "state"); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took >= 300*time.Millisecond {
		t.Fatalf("took %v", took)
	}
}

// Why: without a dedup window, independent writer logs of the same stream need no shared
// origin; spreading them across the stream's holders avoids saturating one node while the
// others only replicate. With a dedup window, all writers stay on its[0] for origin dedup.
func TestWritersSpreadAcrossHoldersWithoutDedupAndPinWithDedup(t *testing.T) {
	run := func(withDedup bool) [3]int32 {
		var mu sync.Mutex // the servers read addrs while the loop still appends to it
		var addrs []string
		var hits [3]atomic.Int32
		for i := range 3 {
			idx := i
			addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
				if kind == kindControl && strings.Contains(string(body), `"nodes"`) {
					type m struct {
						ID   uint32 `json:"id"`
						Addr string `json:"addr"`
					}
					mu.Lock()
					defer mu.Unlock()
					resp := map[string]any{
						"op": "nodes",
						"nodes": []m{
							{0, addrs[0]},
							{1, addrs[1]},
							{2, addrs[2]},
						},
					}
					if withDedup {
						resp["dedup"] = [2]uint64{120000, 1000000}
					}
					b, _ := json.Marshal(resp)
					return kindControlResp, b, true
				}
				if kind == kindAppend || kind == kindAppendMany {
					hits[idx].Add(1)
					ack := make([]byte, 10)
					ack[0] = 0 // ok
					ack[1] = 2 // copies
					return kindAck, ack, true
				}
				return 0, nil, false
			})
			mu.Lock()
			addrs = append(addrs, addr)
			mu.Unlock()
		}
		cl, err := Connect(addrs, "tok")
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		for w := range 12 {
			p := cl.Producer("md.quotes", "shard-"+string(rune('a'+w)))
			p.Send(1, nil, []byte("x"))
			if err := p.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		return [3]int32{hits[0].Load(), hits[1].Load(), hits[2].Load()}
	}

	spread := run(false)
	if spread[0] == 0 || spread[1] == 0 || spread[2] == 0 {
		t.Fatalf("without dedup, expected writers spread across all 3 holders, got %v", spread)
	}
	pinned := run(true)
	if pinned[0] != 12 || pinned[1] != 0 || pinned[2] != 0 {
		t.Fatalf("with dedup, expected all writers pinned to its[0], got %v", pinned)
	}
}

// Why: a commit is acknowledged on two of three nodes, and the third, just restarted and not
// repaired, answers the position before it, or none (the one-node read Jepsen's cursor workload
// caught, a group resumed at 15 after 18; a late commit stamped after an acknowledged one is
// the ordering rule's, MC_resume_node_time, not this read's). A group reopens from as many
// nodes as meet every two, the newest by the order each node keeps its record by (Rust's
// newest_position, the Resume model's `quorum_read`), wherever the node behind is, the
// stream's preferred node too, joining the nodes' answers (rule A), whatever their order or
// protocol says: a node of 8 behind among nodes of 7 too. With fewer nodes up than it needs (5 nodes, 2 down) it reads on from those that
// answer; with none, it fails, saying so.
func TestAGroupReopensAtACommitItsPreferredNodeMissed(t *testing.T) {
	node := func(answer string) string {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			if !strings.Contains(string(body), `"position"`) {
				return kindError, []byte("no"), true
			}
			return kindControlResp, []byte(answer), true
		})
		return addr
	}
	at := func(seq int, order string) string {
		return fmt.Sprintf(`{"op":"cursor","cursor":[["w",1,%d]]%s}`, seq, order)
	}
	resumed := func(addrs []string) (uint64, error) {
		cl, err := Connect(addrs, "tok")
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		c, err := cl.Consumer(context.Background(), "s", "g", Committed(Beginning()))
		if err != nil {
			return 0, err
		}
		return c.cursor[Log{"w", 1}], nil
	}
	held := []string{node(at(18, `,"order":[[2,"w",1,0]]`)), node(at(18, `,"order":[[2,"w",1,0]]`))}
	for _, stale := range []string{node(at(15, `,"order":[[1,"w",1,0]]`)), node(`{"op":"cursor","cursor":null}`)} {
		for _, addrs := range [][]string{{stale, held[0], held[1]}, {held[0], stale, held[1]}, {held[0], held[1], stale}} {
			if got, err := resumed(addrs); err != nil || got != 18 {
				t.Fatalf("the node behind at %d: %d %v", slices.Index(addrs, stale), got, err)
			}
		}
	}
	behind := node(at(15, `,"order":[[9,"w",1,0]]`))
	mixed := []string{behind, node(at(18, "")), node(at(18, ""))}
	for range 3 {
		if got, err := resumed(mixed); err != nil || got != 18 {
			t.Fatalf("a node of 8 behind, the others of 7: %d %v", got, err)
		}
		mixed = append(mixed[1:], mixed[0])
	}
	down := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		l.Close()
		return "tcp://" + l.Addr().String()
	}
	five := []string{down(), down(), held[0], held[1], node(at(15, `,"order":[[1,"w",1,0]]`))}
	for range 5 {
		if got, err := resumed(five); err != nil || got != 18 {
			t.Fatalf("2 of 5 down: %d %v", got, err)
		}
		five = append(five[1:], five[0])
	}
	other := node(`{"op":"committed"}`)
	if _, err := resumed([]string{other, other, down()}); err == nil || !strings.Contains(err.Error(), "0 of the 2 nodes needed answered") {
		t.Fatalf("none: %v", err)
	}
}

// Why (the Resume model's rule A, icecore's crates/models/src/consumers.rs MC_resume_max_merge,
// ResumeLogs' LogFloor): a group reopens at the join of its nodes' positions of the highest
// generation, whatever their order says (a late commit stamped after an acknowledged one is
// behind it, and the join keeps the acknowledged); a commit says its group's generation; a
// rewind is the next generation, which a commit of the generation before, from a consumer
// opened before it, does not undo. A scripted node of one copy that keeps the join of its
// commits, as icecore's apply_compacted does.
func TestARewindIsTheNextGenerationAndALateCommitDoesNotUndoIt(t *testing.T) {
	answer := func(seq, g, time int) string {
		return fmt.Sprintf(`{"op":"cursor","cursor":[["w",1,%d]],"order":[[%d,"w",1,0]],"generation":%d}`, seq, time, g)
	}
	answers := []placed{}
	for i, a := range []string{answer(18, 0, 1), answer(15, 0, 9), answer(3, 1, 0)} {
		var r controlResp
		if err := json.Unmarshal([]byte(a), &r); err != nil {
			t.Fatal(err)
		}
		answers = append(answers, placed{at: i, r: r})
	}
	if got := newestPosition(answers[:2]); (*got.Cursor)[0].Seq != 18 {
		t.Fatalf("a late commit stamped later: %v", got.Cursor)
	}
	if got := newestPosition(answers); (*got.Cursor)[0].Seq != 3 || got.Generation != 1 {
		t.Fatalf("a rewind's generation: %v %d", got.Cursor, got.Generation)
	}
	var mu sync.Mutex
	var kept *controlResp
	var sent []uint64
	addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		var c control
		if err := json.Unmarshal(body, &c); err != nil {
			return kindError, []byte(err.Error()), true
		}
		mu.Lock()
		defer mu.Unlock()
		switch c.Op {
		case "commit":
			sent = append(sent, c.Generation)
			r := controlResp{Op: "cursor", Cursor: c.Cursor, Generation: c.Generation}
			if kept != nil {
				r.Generation, r.Cursor = joinPositions(kept.Generation, *kept.Cursor, c.Generation, *c.Cursor)
			}
			kept = &r
			return kindControlResp, []byte(`{"op":"committed"}`), true
		case "position":
			if kept == nil {
				return kindControlResp, []byte(`{"op":"cursor","cursor":null}`), true
			}
			b, _ := json.Marshal(map[string]any{"op": "cursor", "cursor": kept.Cursor, "generation": kept.Generation})
			return kindControlResp, b, true
		}
		return kindError, []byte("no"), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	at := func(c *Consumer, seq uint64) error {
		c.cursor = Cursor{Log{"w", 1}: seq}
		return c.Commit(ctx)
	}
	reader, _ := cl.Consumer(ctx, "s", "g", Beginning())
	late, _ := cl.Consumer(ctx, "s", "g", Beginning())
	if err := errors.Join(at(reader, 5), at(late, 6), at(reader, 9)); err != nil {
		t.Fatal(err)
	}
	if err := cl.Rewind(ctx, "s", "g", Cursor{}); err != nil {
		t.Fatal(err)
	}
	if err := at(late, 7); err != nil {
		t.Fatal(err)
	}
	if want := []uint64{0, 0, 0, 1, 0}; !slices.Equal(sent, want) {
		t.Fatalf("sent %v, want %v", sent, want)
	}
	again, err := cl.Consumer(ctx, "s", "g", Committed(Beginning()))
	if err != nil || len(again.cursor) != 0 {
		t.Fatalf("reopened after the rewind and a late commit at %v %v", again.cursor, err)
	}
}

// Why (ResumeLogs' NoResurrect, NameUnread): a fold read epoch 1 for good and dropped it while
// epoch 0 is still unread below its mark; a commit from before the fold that names epoch 1 does
// not bring it back, in either order, and epoch 0 stays where the newer one reads it.
func TestAJoinKeepsAFoldedLogReadAndAnUnreadOneNamed(t *testing.T) {
	older := wireCursor{{"w", 0, 100}, {"w", 1, 300}}
	newer := wireCursor{{"w", 0, 500}, {"w", 2, folded}}
	for _, ab := range [][2]wireCursor{{older, newer}, {newer, older}} {
		_, got := joinPositions(0, ab[0], 0, ab[1])
		if want := (wireCursor{{"w", 0, 500}, {"w", 2, folded}}); !slices.Equal(*got, want) {
			t.Fatalf("joined %v, want %v", *got, want)
		}
	}
}
