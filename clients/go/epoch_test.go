package icecore

import (
	"sort"
	"sync"
	"testing"
)

// Why: two producers never share a writer and an epoch (a batch of one under the other's
// identity is a conflict). Producers made at once on several goroutines, or one after another
// on a clock that reads the same twice, took the same nanosecond (an earlier change's sdk_model failure,
// in the Rust SDK). Every epoch the process takes is above the one before.
func TestNoTwoProducersShareAnEpoch(t *testing.T) {
	cl := &Client{addrs: []string{"127.0.0.1:1"}}
	const goroutines, each = 8, 20000
	got := make([][]uint64, goroutines)
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				got[g] = append(got[g], cl.Producer("s", "w").log.Epoch)
			}
		}()
	}
	wg.Wait()
	var all []uint64
	for _, mine := range got {
		for i := 1; i < len(mine); i++ {
			if mine[i] <= mine[i-1] {
				t.Fatalf("a goroutine's own epochs went back: %d after %d", mine[i], mine[i-1])
			}
		}
		all = append(all, mine...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	twice := 0
	for i := 1; i < len(all); i++ {
		if all[i] == all[i-1] {
			twice++
		}
	}
	if twice > 0 {
		t.Fatalf("%d epochs taken twice", twice)
	}
}
