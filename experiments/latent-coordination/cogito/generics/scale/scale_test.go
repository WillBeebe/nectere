package main

import (
	"math/rand"
	"slices"
	"testing"
)

func TestEveryID(t *testing.T) {
	if size(4) != 340 || size(9) != 349524 {
		t.Fatal("wrong catalog")
	}
	// Independently generate all paths in the original length-first order.
	index := 0
	var walk func([]int, int)
	walk = func(path []int, depth int) {
		if len(path) == depth {
			if !slices.Equal(program(index), path) {
				t.Fatalf("order at %d", index)
			}
			words := must(encode(index, depth))
			if (len(words) == 1) != (index < 65536) || must(decode(words, depth)) != index {
				t.Fatalf("encoding at %d", index)
			}
			index++
			return
		}
		for i := 0; i < roles; i++ {
			walk(append(path, i), depth)
		}
	}
	for depth := 1; depth <= maxDepth; depth++ {
		walk(nil, depth)
		if _, err := encode(index, depth); err == nil {
			t.Fatal("catalog overflow")
		}
	}
	for _, bad := range [][]uint16{nil, {0, 1}, {1, 2, 3}, {5, 65535}, {65535, 65535}} {
		if _, err := decode(bad, maxDepth); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}

func TestWire(t *testing.T) {
	p := newPeers(9)
	for i, id := range []int{0, 339, 340, 65535, 65536, 349523} {
		opened, count, bytes := p.send(i, id)
		if opened != id || count != len(must(encode(id, 9))) || bytes <= count*2 {
			t.Fatal(id)
		}
	}
	tx := p.stream(900)
	lower := p
	lower.depth = 4
	pkt, _, err := tx.SignAs(p.sender.ID(), p.key, "teach", []uint16{3}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lower.stream(900).Open(p.sender.ID(), pkt); err == nil {
		t.Fatal("different vocabularies should fail")
	}
	pkt[len(pkt)-1] ^= 1
	if _, err := p.stream(900).Open(p.sender.ID(), pkt); err == nil {
		t.Fatal("modified packet")
	}
}

func TestIndependentEnumeration(t *testing.T) {
	rng := rand.New(rand.NewSource(4678))
	for depth := 1; depth <= maxDepth; depth++ {
		for _, paired := range []bool{false, true} {
			g := sample(rng, paired)
			for _, k := range []int{1, 5, 16} {
				var a, b vector
				hidden := program(rng.Intn(size(depth)))
				for i := 0; i < k; i++ {
					a[i] = uint8(i)
					b[i] = apply(&g, hidden, a[i])
				}
				var want matches
				for i := 0; i < size(depth); i++ {
					path := program(i)
					ok := true
					for j := 0; j < k; j++ {
						if apply(&g, path, a[j]) != b[j] {
							ok = false
							break
						}
					}
					if ok {
						want.add(1, i)
					}
				}
				if got := join(&g, k, depth, a, b); got != want {
					t.Fatalf("depth %d got %v want %v", depth, got, want)
				}
			}
		}
	}
}

func TestAmbiguityAndMissing(t *testing.T) {
	var g graph
	for r := range g {
		for v := range g[r] {
			g[r][v] = uint8(v)
		}
	}
	if got := join(&g, 1, 9, vector{}, vector{}); got != (matches{349524, 0}) {
		t.Fatal(got)
	}
	if got := join(&g, 1, 9, vector{}, vector{1}); got.Count != 0 {
		t.Fatal(got)
	}
}
