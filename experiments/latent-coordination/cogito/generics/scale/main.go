package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"time"

	paths "github.com/WillBeebe/nectere/v2/cogitamus/graph"
)

const seed = 821204
const probe = 5
const extra = 8
const held = 4

func sample(rng *rand.Rand, paired bool) (g graph) {
	for r := range g {
		order := rng.Perm(nodes)
		for i, v := range order {
			to := (i + 1) % nodes
			if paired {
				to = i ^ 1
			}
			g[r][v] = uint8(order[to])
		}
	}
	return
}

type times []int64

func (s *times) add(t time.Time) { *s = append(*s, time.Since(t).Nanoseconds()) }
func (s times) summary() map[string]any {
	slices.Sort(s)
	return map[string]any{"calls": len(s), "p50_ns": s[(len(s)-1)/2], "p95_ns": s[(95*len(s)+99)/100-1]}
}

type counters struct {
	Empty, Ambiguous, Unique, TrueUnique, SmallestCorrect int
	MaxSurvivors, SumSurvivors                            int
}

type transfer struct {
	Proposed, Rejected, Sent, TruePath, TotalBytes             int
	TestEndpoints, Right, WrongBindingHits, RotatedMessageHits int
}

type episode struct{ id, hidden int }

func study(depth, worlds int) map[string]any {
	result := map[string]any{}
	p := newPeers(depth)
	seq := 0
	for _, variant := range []string{"directed", "paired", "outside"} {
		var full, fast times
		counts := map[int]*counters{}
		sent := map[int][]episode{}
		deliveries := map[int]*transfer{probe: {}, extra: {}}
		// Pair the same starting nodes, path draws, and base permutation samples across conditions.
		for i := 0; i < worlds; i++ {
			rng := rand.New(rand.NewSource(seed + int64(i)*4099))
			g := sample(rng, variant == "paired")
			order := rng.Perm(nodes)
			id := rng.Intn(size(depth))
			if variant == "outside" {
				id = size(depth) + rng.Intn(size(depth+1)-size(depth))
			}
			path := program(id)
			var from, to vector
			for j, v := range order {
				from[j] = uint8(v)
				to[j] = apply(&g, path, uint8(v))
			}
			for _, k := range []int{1, 2, 3, 4, 5, 6, 8, 12, 16} {
				var a, b vector
				copy(a[:k], from[:k])
				copy(b[:k], to[:k])
				t := time.Now()
				exact := forward(&g, k, depth, a, b, nil)
				full.add(t)
				t = time.Now()
				got := join(&g, k, depth, a, b)
				fast.add(t)
				if exact != got {
					panic(fmt.Sprintf("join disagreement %v %v", exact, got))
				}
				if counts[k] == nil {
					counts[k] = new(counters)
				}
				c := counts[k]
				c.SumSurvivors += got.Count
				c.MaxSurvivors = max(c.MaxSurvivors, got.Count)
				if got.Count == 0 {
					c.Empty++
				} else {
					if got.First == id {
						c.SmallestCorrect++
					}
					if got.Count > 1 {
						c.Ambiguous++
					} else {
						c.Unique++
						if got.First == id {
							c.TrueUnique++
						}
					}
				}
				if variant != "outside" && (got.Count == 0 || got.Count == 1 && got.First != id) {
					panic("lost the teacher")
				}
				if (k != probe && k != extra) || paths.Resolve(true, got.Count) != paths.Follow {
					continue
				}
				// Disjoint source checks for a unique hypothesis. No destination graph yet.
				delivery := deliveries[k]
				delivery.Proposed++
				keep := true
				candidate := program(got.First)
				for j := k; j < k+held; j++ {
					if apply(&g, candidate, from[j]) != to[j] {
						keep = false
					}
				}
				if !keep {
					delivery.Rejected++
					continue
				}
				seq++
				opened, _, bytes := p.send(seq, got.First)
				delivery.Sent++
				delivery.TotalBytes += bytes
				if opened == id {
					delivery.TruePath++
				}
				sent[k] = append(sent[k], episode{opened, id})
			}
		}
		// All messages for this condition have been opened. Test on fresh directed graphs.
		for k, delivery := range deliveries {
			opened := sent[k]
			for i, item := range opened {
				g := sample(rand.New(rand.NewSource(983612+int64(i)*2287)), false)
				want := program(item.hidden)
				recovered := program(item.id)
				wrong := slices.Clone(recovered)
				for j := range wrong {
					wrong[j] = (wrong[j] + 1) % roles
				}
				rotated := program(opened[(i+1)%len(opened)].id)
				for v := uint8(0); v < nodes; v++ {
					expected := apply(&g, want, v)
					delivery.TestEndpoints++
					if apply(&g, recovered, v) == expected {
						delivery.Right++
					}
					if apply(&g, wrong, v) == expected {
						delivery.WrongBindingHits++
					}
					if apply(&g, rotated, v) == expected {
						delivery.RotatedMessageHits++
					}
				}
			}
		}
		result[variant] = map[string]any{"budget": counts, "full": full.summary(), "join": fast.summary(), "transfer_by_probe_count": deliveries}
	}
	result["catalog"] = map[string]int{"depth": depth, "paths": size(depth), "prefixes": size((depth + 1) / 2), "suffixes": size(depth / 2), "worlds_per_condition": worlds, "held": held}
	return result
}

func wire() map[string]any {
	p := newPeers(maxDepth)
	out := map[string]any{}
	for _, id := range []int{0, 339, 340, 65535, 65536, size(maxDepth) - 1} {
		var elapsed times
		var words, bytes int
		for i := 0; i < 101; i++ {
			t := time.Now()
			_, words, bytes = p.send(id*101+i, id)
			if i > 0 {
				elapsed.add(t)
			}
		}
		data := elapsed.summary()
		data["words"] = words
		data["bytes"] = bytes
		out[fmt.Sprint(id)] = data
	}
	return out
}

func main() {
	d := flag.Int("depth", maxDepth, "maximum path length (1-9)")
	n := flag.Int("worlds", 64, "independent worlds per condition")
	flag.Parse()
	if *d < 1 || *d > maxDepth || *n < 2 || *n > 1024 {
		panic("depth must be 1..9 and worlds 2..1024")
	}
	out := map[string]any{"go": runtime.Version(), "arch": runtime.GOARCH, "os": runtime.GOOS, "seed": seed, "wire_at_depth_9": wire(), "study": study(*d, *n)}
	if *d != 4 {
		out["depth_4_control"] = study(4, *n)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}
