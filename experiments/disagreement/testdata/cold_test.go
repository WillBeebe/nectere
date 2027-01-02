package cogitamus

import (
	"context"
	"github.com/WillBeebe/cogitamus/base/deliberation"
	"math/rand"
	"strconv"
	"testing"
	"time"
)

func TestColdReview(t *testing.T) {
	for _, n := range []int{8, 16, 24} {
		rng := rand.New(rand.NewSource(20270104 + int64(n)))
		var wins, base, opt, examined int
		var elapsed time.Duration
		for trial := 0; trial < 300; trial++ {
			branches := make([]Branch, n)
			masks := make([]deliberation.ReviewSet, n)
			for i := range branches {
				branches[i].Name = strconv.Itoa(i)
				for _, j := range rng.Perm(i)[:rng.Intn(min(i, 6)+1)] {
					branches[i].Neighbors = append(branches[i].Neighbors, strconv.Itoa(j))
					masks[i][0] |= 1 << j
				}
			}
			rng.Shuffle(n, func(i, j int) {
				branches[i], branches[j] = branches[j], branches[i]
				masks[i], masks[j] = masks[j], masks[i]
			})
			focus, e := ReviewFocus(context.Background(), branches)
			if e != nil {
				t.Fatal(e)
			}
			var p [3]int
			used := map[string]bool{}
			k := 0
			for _, name := range focus {
				for i, b := range branches {
					if b.Name == name {
						used[name] = true
						p[k] = i
						k++
					}
				}
			}
			for i, b := range branches {
				if k < 3 && !used[b.Name] {
					p[k] = i
					k++
				}
			}
			start := time.Now()
			got, ok := deliberation.ReviewCoverage(masks, p)
			elapsed += time.Since(start)
			score := func(p [3]int) int {
				names := map[string]bool{}
				for _, id := range p {
					for _, v := range branches[id].Neighbors {
						names[v] = true
					}
				}
				return len(names)
			}
			best := 0
			for i := range branches {
				for j := 0; j < i; j++ {
					for l := 0; l < j; l++ {
						best = max(best, score([3]int{i, j, l}))
					}
				}
			}
			baseline := map[string]bool{}
			for i, b := range branches {
				if used[b.Name] {
					for _, v := range branches[i].Neighbors {
						baseline[v] = true
					}
				}
			}
			if len(baseline) != got.Before {
				t.Fatal("padding changed coverage")
			}
			if !ok || got.Before != score(p) || best != got.After || best != score(got.Picks) {
				t.Fatal(n, trial, got)
			}
			if got.After > got.Before {
				wins++
			}
			base += got.Before
			opt += best
			examined += got.Examined
		}
		t.Logf("tasks=%d improved=%d/300 coverage=%d->%d triples=%d mean_solver_ns=%d", n, wins, base, opt, examined, elapsed.Nanoseconds()/300)
	}
}
