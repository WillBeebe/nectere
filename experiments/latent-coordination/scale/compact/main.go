// Model the storage cost of a sparse, single-owner event reducer.
// Fixed wiring and tiny integer values. No inference, identities or durable I/O.
package main

import (
	"encoding/json"
	"math/bits"
	"os"
	"reflect"
	"runtime"
	"time"
)

const width = 1000
const complete = 15

type row struct {
	Epoch uint64
	Seen  uint32
	Value uint32
	Next  [4]uint32
}

// A newer epoch supersedes an incomplete older one. Each input slot can
// contribute at most once per epoch. A replay or stale input cannot wake it.
func (r *row) deliver(epoch uint64, slot int, value uint32) bool {
	if epoch < r.Epoch {
		return false
	}
	if epoch > r.Epoch {
		r.Epoch, r.Seen, r.Value = epoch, 0, 0
	}
	mask := uint32(1) << slot
	if r.Seen&mask != 0 {
		return false
	}
	r.Seen |= mask
	r.Value ^= bits.RotateLeft32(value, slot*7) + uint32(slot)
	return r.Seen == complete
}

func newGraph(n int) []row {
	graph := make([]row, n)
	for i := 0; i < n-width; i++ {
		for j, stride := range []int{0, 1, 17, 263} {
			graph[i].Next[j] = uint32((i/width+1)*width + (i+stride)%width)
		}
	}
	return graph
}

// Only the ready lists are traversed. The last layer has zero outbound IDs.
func sweep(graph []row, epoch uint64, reverse bool) (int, uint64) {
	a, b := make([]uint32, width), make([]uint32, 0, width)
	for i := range a {
		a[i] = uint32(i)
		graph[i].Epoch = epoch
		graph[i].Seen = complete
		graph[i].Value = uint32(i + 123)
	}
	visits, checksum := 0, uint64(0)
	for len(a) > 0 {
		if len(a) != width {
			panic("lost or duplicate wake")
		}
		for i := range a {
			if reverse {
				i = len(a) - 1 - i
			}
			src := &graph[a[i]]
			visits++
			if src.Next[0] == 0 {
				checksum += uint64(src.Value)
				continue
			}
			for j, next := range src.Next {
				if graph[next].deliver(epoch, j, src.Value) {
					b = append(b, next)
				}
			}
		}
		a, b = b, a[:0]
	}
	if visits != len(graph) {
		panic("unreachable node")
	}
	return visits, checksum
}

func main() {
	var slot row
	for j := 0; j < 4; j++ {
		ok := slot.deliver(2, j, uint32(j))
		before := slot
		if ok != (j == 3) || slot.deliver(2, j, 99) || slot.deliver(1, j, 99) || slot != before {
			panic("bad replay")
		}
	}
	enc := json.NewEncoder(os.Stdout)
	for _, n := range []int{250000, 1000000, 4000000} {
		graph := newGraph(n)
		runtime.GC()
		start := time.Now()
		visited, sum := sweep(graph, 1, false)
		elapsed := time.Since(start)
		_, again := sweep(graph, 2, true)
		if again != sum {
			panic("order changed outcome")
		}
		for i := range graph {
			if graph[i].Seen != complete || graph[i].Epoch != 2 {
				panic("completion mismatch")
			}
		}
		size := reflect.TypeOf(row{}).Size()
		if err := enc.Encode(map[string]any{"nodes": visited, "rows_bytes": uintptr(n) * size, "row_bytes": size,
			"edges": 4 * (n - width), "width": width, "checksum": sum, "reverse_order_matches": true,
			"first_sweep_ms": float64(elapsed.Microseconds()) / 1000}); err != nil {
			panic(err)
		}
	}
}
