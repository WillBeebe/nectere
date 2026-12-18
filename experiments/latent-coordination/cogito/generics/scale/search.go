// Package main tests exact inference of an unknown composition of permutations.
package main

const (
	roles    = 4
	nodes    = 16
	maxDepth = 9 // Bound the exhaustive reference's work. The stress teacher can take one more hop.
)

type vector [nodes]uint8
type graph [roles]vector
type matches struct{ Count, First int }

// Order by length, then lexicographic role sequence, matching induce.py.
func size(depth int) int {
	return (1<<(2*(depth+1)) - 4) / 3
}

func program(id int) []int {
	d := 1
	for id >= size(d) {
		d++
	}
	id -= size(d - 1)
	out := make([]int, d)
	for i := d - 1; i >= 0; i-- {
		out[i] = id & 3
		id >>= 2
	}
	return out
}

func apply(g *graph, path []int, v uint8) uint8 {
	for _, r := range path {
		v = g[r][v]
	}
	return v
}

func (m *matches) add(n, id int) {
	if m.Count == 0 || id < m.First {
		m.First = id
	}
	m.Count += n
}

// Extend the teaching signatures one role at a time. Unused cells stay zero.
func extend(edge *vector, x vector, k int) (y vector) {
	for i := 0; i < k; i++ {
		y[i] = edge[x[i]]
	}
	return
}

// Both searches share prefixes. Full DFS makes no large allocation per table.
func forward(g *graph, k, depth int, from, want vector, cut map[vector]matches) (out matches) {
	var visit func(int, int, vector)
	visit = func(d, code int, sig vector) {
		for r := 0; r < roles; r++ {
			next := extend(&g[r], sig, k)
			raw := code*roles + r
			if next == want {
				out.add(1, size(d)+raw)
			}
			if d+1 < depth {
				visit(d+1, raw, next)
			} else if cut != nil {
				m := cut[next]
				m.add(1, raw)
				cut[next] = m
			}
		}
	}
	visit(0, 0, from)
	return
}

func join(g *graph, k, depth int, from, want vector) matches {
	// Each role must be a permutation. Include inversion and index construction in timing.
	var inverse graph
	for r := range g {
		var seen [nodes]bool
		for i, v := range g[r] {
			if seen[v] {
				panic("non-permutation")
			}
			seen[v] = true
			inverse[r][v] = uint8(i)
		}
	}
	left := (depth + 1) / 2
	cut := make(map[vector]matches, 1<<(2*left))
	out := forward(g, k, left, from, want, cut)
	// One entry counts ALL prefixes that produce the same output for the k starts.
	// A suffix is traced backwards from its requested endpoints, last role first.
	var visit func(int, int, vector)
	visit = func(d, code int, sig vector) {
		if left+d == depth {
			return
		}
		for r := 0; r < roles; r++ {
			next := extend(&inverse[r], sig, k)
			raw := code + (r << (2 * d))
			if m, ok := cut[next]; ok {
				id := size(left+d) + (m.First << (2 * (d + 1))) + raw
				out.add(m.Count, id)
			}
			visit(d+1, raw, next)
		}
	}
	visit(0, 0, want)
	return out
}
