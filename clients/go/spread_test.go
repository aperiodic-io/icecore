package icecore

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
)

// Why: every subscriber with the same list opened its whole feed on preferred(list[0]), so one
// node carried every Follow and relayed the streams it did not hold (the market-data benchmark:
// one node at 1.0 core, the others at 0.3, subscribers at 6k-21k msg/s of 1M). A Follow opens a
// feed of each stream on that stream's preferred node, and its answers from every node make
// one set.
func TestAFollowOpensEachStreamOnItsPreferredNode(t *testing.T) {
	var mu sync.Mutex
	got := map[int][]string{} // node -> streams it was asked to add
	var addrs []string
	for i := range 3 {
		addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
			if kind != kindSubscribeMany {
				return 0, nil, false
			}
			var c subscribeMany
			json.Unmarshal(body, &c)
			mu.Lock()
			got[i] = append(got[i], c.Add...)
			mu.Unlock()
			out, _ := json.Marshal(Changed{Added: c.Add, Removed: c.Remove})
			return kindControlResp, out, true
		})
		addrs = append(addrs, addr)
	}
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	// two streams a node, named so: each node is some stream's preferred one
	want := map[int][]string{}
	var streams []string
	for k := 0; len(streams) < 6; k++ {
		s := fmt.Sprintf("s%d", k)
		if p := cl.preferred(s); len(want[p]) < 2 {
			want[p] = append(want[p], s)
			streams = append(streams, s)
		}
	}
	f, err := cl.Follow(context.Background(), streams)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	all := append([]string(nil), streams...)
	sort.Strings(all)
	for strings.Join(f.Members(), ",") != strings.Join(all, ",") {
		if _, _, err := f.Next(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	for i := range 3 {
		if strings.Join(got[i], ",") != strings.Join(want[i], ",") {
			t.Errorf("node %d was asked for %v, want %v", i, got[i], want[i])
		}
	}
	mu.Unlock()
	// a change goes to each stream's node: a removed stream to the feed that has it, an added
	// one to its preferred node's
	var extra string
	for k := 100; extra == ""; k++ {
		if s := fmt.Sprintf("s%d", k); cl.preferred(s) == cl.preferred(streams[0]) {
			extra = s
		}
	}
	if err := f.Change([]string{extra}, []string{streams[1]}); err != nil {
		t.Fatal(err)
	}
	for !contains(f.Members(), extra) || contains(f.Members(), streams[1]) {
		if _, _, err := f.Next(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if p := cl.preferred(extra); !contains(got[p], extra) {
		t.Errorf("%s added on node %v, not its preferred %d", extra, got, p)
	}
}

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}
