package icecore

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Why: with one node of three killed under a steady publish, the Go client fell to a
// fraction of its rate for the rest of the run (ack p99 2.3 s -> 240 s), its Flushes held up. 24
// writers of a stream publish 1 kB events on an open-loop schedule; its first node, where a dedup
// window puts them all, is killed after 3 s as `docker kill` kills it: its connections end, and a
// dial to its address gets no answer (a listener there answers no hello). From one RPC timeout
// after it on, they publish at the schedule's rate again (main: 6.5k of 30k events/s).
func TestPublishingKeepsItsRateWhenANodeIsKilledAndItsAddressHangs(t *testing.T) {
	publishThroughAFault(t, func(c *cluster, i int) {
		c.kill(i)
		l, err := net.Listen("tcp", strings.TrimPrefix(c.addrs[i], "tcp://"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		go func() {
			var held []net.Conn
			for {
				conn, err := l.Accept()
				if err != nil {
					for _, c := range held {
						c.Close()
					}
					return
				}
				held = append(held, conn)
			}
		}()
	})
}

// The same, the node frozen: its connections and dials hang (main: 8.8k of 30k events/s).
func TestPublishingKeepsItsRateWhenANodeIsFrozen(t *testing.T) {
	publishThroughAFault(t, func(c *cluster, i int) {
		_ = c.procs[i].cmd.Process.Signal(syscall.SIGSTOP)
		t.Cleanup(func() { _ = c.procs[i].cmd.Process.Signal(syscall.SIGCONT) })
	})
}

func publishThroughAFault(t *testing.T, fault func(*cluster, int)) {
	c := startCluster(t)
	for i := range 3 { // (as the benchmark's cluster: write caching, a dedup window)
		c.start(t, i, func(cfg map[string]any) { cfg["flush_delay_ms"] = 100 })
	}
	cl := connect(t, c)
	// (with a dedup window every writer of a stream is on its first node: the one to fault)
	its, _, err := cl.nodesOf(context.Background(), "md", cl.preferred("md"))
	if err != nil {
		t.Fatal(err)
	}
	const rate, tick = 30000, 10 * time.Millisecond // events a second in all
	const producers = 24
	perTick := float64(rate) * tick.Seconds() / producers
	payload := make([]byte, 1000) // (a batch holds 1 MiB: about 1,000 of them)
	var sent atomic.Int64
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for k := range producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := cl.Producer("md", fmt.Sprintf("w%d", k))
			owed, next := 0.0, time.Now()
			for ctx.Err() == nil {
				next = next.Add(tick)
				time.Sleep(time.Until(next))
				for owed += perTick; owed >= 1 && ctx.Err() == nil; owed-- {
					p.Send(uint64(time.Now().UnixMicro()), nil, payload)
					if err := p.Flush(ctx); err != nil {
						return
					}
					sent.Add(1)
				}
				p.Reap()
			}
		}()
	}
	defer func() { stop(); wg.Wait() }()
	time.Sleep(3 * time.Second)
	if got := sent.Load(); got < rate*2 {
		t.Fatalf("%d events sent in 3 s before the fault, want about %d", got, rate*3)
	}
	fault(c, its[0])
	time.Sleep(cl.rpcTimeout() + time.Second)
	from, at := sent.Load(), time.Now()
	time.Sleep(5 * time.Second)
	got := float64(sent.Load()-from) / time.Since(at).Seconds()
	t.Logf("%.0f events/s after the fault (schedule %d)", got, rate)
	if got < rate*0.8 {
		t.Fatalf("%.0f events/s published after a node's fault, want the schedule's %d", got, rate)
	}
}

// Why: an append's first attempt is queued on its node's open connection under the
// producer's lock, and that took the link's lock, which a dial holds until it ends: with the node
// gone and its address hanging, every Flush of its producers waited out another's dial (1.5 s),
// one batch a timeout, a fifth of the rate. A Flush while a dial of its node hangs returns at once.
func TestAFlushDoesNotWaitForADialOfItsNode(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0") // (takes the dial, answers no hello)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	cl, err := Connect([]string{"tcp://" + l.Addr().String()}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	go cl.link(context.Background(), 0, time.Now().Add(2*time.Second))
	time.Sleep(50 * time.Millisecond)
	p := cl.Producer("s", "w")
	p.asked = true // (its node is 0)
	p.Send(0, nil, []byte("e"))
	start := time.Now()
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 200*time.Millisecond {
		t.Fatalf("a Flush took %v behind a dial of its node", took)
	}
}
