package icecore

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestClientCPUAtAFixedRate is the market-data benchmark's live json-split load at a fixed
// rate: ICECORE_CPU_STREAMS producers (150), one event each Flush (linger 0), ICECORE_CPU_RATE
// events a second in all (200000), against three fake nodes in another process that ack after
// 1 ms, so the client's CPU is the process's alone. It logs the client's cores. Run it with
// ICECORE_CPU_BENCH=1 (and -cpuprofile for the shares):
//
//	ICECORE_CPU_BENCH=1 go test -run TestClientCPUAtAFixedRate -v -cpuprofile cpu.out
func TestClientCPUAtAFixedRate(t *testing.T) {
	if os.Getenv("ICECORE_CPU_BENCH") == "" {
		t.Skip("ICECORE_CPU_BENCH unset")
	}
	streams, rate, secs := envInt("ICECORE_CPU_STREAMS", 150), envInt("ICECORE_CPU_RATE", 200000), envInt("ICECORE_CPU_SECS", 10)
	node := exec.Command(os.Args[0], "-test.run=^TestFakeNodeProcess$")
	node.Env = append(os.Environ(), "ICECORE_FAKE_NODE=1")
	out, err := node.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	defer node.Process.Kill()
	addrs, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	cl, err := Connect(strings.Fields(addrs), "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	ctx, stop := context.WithCancel(context.Background())
	var acked atomic.Int64
	var wg sync.WaitGroup
	const tick = 5 * time.Millisecond
	perTick := float64(rate) * tick.Seconds() / float64(streams)
	payload := make([]byte, 200)
	for s := range streams {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := cl.Producer(fmt.Sprintf("md.%d", s), "w")
			tk := time.NewTicker(tick)
			defer tk.Stop()
			owed := 0.0
			for {
				select {
				case <-ctx.Done():
					_ = p.Sync(context.Background())
					return
				case <-tk.C:
				}
				for owed += perTick; owed >= 1; owed-- {
					p.Send(uint64(time.Now().UnixMicro()), nil, payload)
					if err := p.Flush(ctx); err != nil {
						return
					}
				}
				n, err := p.Reap()
				if err != nil {
					t.Error(err)
				}
				acked.Add(int64(n))
			}
		}()
	}
	time.Sleep(2 * time.Second) // (warm up: dial, ask the nodes)
	cpu0, wall0, acked0 := cpuTime(), time.Now(), acked.Load()
	time.Sleep(time.Duration(secs) * time.Second)
	cpu, wall, n := cpuTime()-cpu0, time.Since(wall0), acked.Load()-acked0
	stop()
	wg.Wait()
	t.Logf("client cores %.3f (cpu %v over %v), %.0f flushes acked/s (asked %d events/s)",
		cpu.Seconds()/wall.Seconds(), cpu.Round(time.Millisecond), wall.Round(time.Millisecond), float64(n)/wall.Seconds(), rate)
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// TestFakeNodeProcess is TestClientCPUAtAFixedRate's nodes: three listeners, their addresses on
// stdout, that answer a hello, a nodes question (the node itself) and an Append or AppendMany (one
// Ok each) 1 ms after it.
func TestFakeNodeProcess(t *testing.T) {
	if os.Getenv("ICECORE_FAKE_NODE") == "" {
		t.Skip("the fake node of TestClientCPUAtAFixedRate")
	}
	var addrs []string
	for range 3 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs = append(addrs, "tcp://"+l.Addr().String())
		go func() {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				go fakeNodeConn(c)
			}
		}()
	}
	fmt.Println(strings.Join(addrs, " "))
	select {}
}

func fakeNodeConn(c net.Conn) {
	r := bufio.NewReaderSize(c, 1<<20)
	w := bufio.NewWriterSize(c, 1<<20)
	var mu sync.Mutex
	answer := func(kind byte, id []byte, body []byte) {
		mu.Lock()
		defer mu.Unlock()
		var hdr [13]byte
		binary.LittleEndian.PutUint32(hdr[:], uint32(9+len(body)))
		hdr[4] = kind
		copy(hdr[5:], id)
		w.Write(hdr[:])
		w.Write(body)
		w.Flush()
	}
	ack := []byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0}
	for {
		var hdr [13]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		body := make([]byte, binary.LittleEndian.Uint32(hdr[:])-9)
		if _, err := io.ReadFull(r, body); err != nil {
			return
		}
		id := append([]byte(nil), hdr[5:13]...)
		switch hdr[4] {
		case kindHello:
			answer(kindAck, id, binary.LittleEndian.AppendUint32(nil, peerProtocol))
		case kindControl:
			answer(kindControlResp, id, []byte(`{"op":"nodes","nodes":[{"id":0,"addr":""}]}`))
		case kindAppend:
			time.AfterFunc(time.Millisecond, func() { answer(kindAck, id, ack) })
		case kindAppendMany:
			var acks []byte
			for b := body; len(b) > 0; b = b[4+binary.LittleEndian.Uint32(b):] {
				acks = append(acks, ack...)
			}
			time.AfterFunc(time.Millisecond, func() { answer(kindAck, id, acks) })
		}
	}
}
