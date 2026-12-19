package lookahead

import "sync"

// MaxLanes bounds both the graph frontier and the number of workers per wave.
const MaxLanes = 24

// Wave visits each index once with at most workers concurrent readers. Only
// immutable inputs and disjoint output slots may be shared. No reader outlives
// the wave. Invalid budgets are rejected before any work starts.
func Wave(size, workers int, read func(int)) bool {
	if size < 1 || size > MaxLanes || workers < 1 || read == nil {
		return false
	}
	n := min(workers, size)
	if n == 1 {
		for i := range size {
			read(i)
		}
		return true
	}
	var wg sync.WaitGroup
	stripe := func(first int) {
		for i := first; i < size; i += n {
			read(i)
		}
	}
	for i := 1; i < n; i++ {
		wg.Go(func() { stripe(i) })
	}
	stripe(0)
	wg.Wait()
	return true
}
