package rolloutspec

import (
	"sync"
	"testing"
)

func TestEachInParallelCallsEveryIndexOnceAndReturnsAfterTheLast(t *testing.T) {
	const n = 1000
	var mu sync.Mutex
	calls := make([]int, n)
	EachInParallel(n, func(i int) {
		mu.Lock()
		defer mu.Unlock()
		calls[i]++
	})
	for i, c := range calls {
		if c != 1 {
			t.Fatalf("index %d was called %d times; every index is called exactly once", i, c)
		}
	}
	EachInParallel(0, func(i int) {
		t.Errorf("called with index %d; nothing below zero", i)
	})
}
