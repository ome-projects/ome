package rolloutspec

import (
	"runtime"
	"sync"
)

// EachInParallel calls do once for every index below n, one index at a
// time per worker on runtime.GOMAXPROCS(0) workers, and returns once every
// call has returned. The calls run in no fixed order and must not depend
// on one another; what they produce is read after the return.
func EachInParallel(n int, do func(i int)) {
	queue := make(chan int)
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range queue {
				do(i)
			}
		}()
	}
	for i := range n {
		queue <- i
	}
	close(queue)
	wg.Wait()
}
