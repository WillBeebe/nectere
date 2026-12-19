//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
)

// Rebuild each recipient's external advice in the slow, explicit way and
// compare with the precomputed sum used by the trial. No GPU is needed.
func checkTeaching() {
	nets := new(population)
	unpack("models/refined.json.gz", nets)
	distinct := map[head]bool{}
	for _, n := range nets {
		distinct[n] = true
	}
	require(len(distinct) == games)
	var train []logRow
	var counts [games]int
	read("models/train.json", &train)
	read("models/refined-counts.json", &counts)
	require(len(train) == 192)
	total := 0
	for i, r := range train {
		require(r.Seed == uint64(300001+i))
		total += r.Samples
	}
	fmt.Println("models", len(distinct), "decisions", total)
	for _, n := range counts {
		require(n > 0)
		total -= n
	}
	require(total == 0)
	var a, b marks
	read("ranking/discover.json", &a)
	read("ranking/validate.json", &b)
	selected, control := nominate(&a, &b)
	var p partition
	read("ranking/dictionary.json", &p)
	for seat, list := range map[string]preferences{"teachers": selected, "random": control} {
		c := receiveCouncil(seat, false)
		require(p.Scale == c.router.Scale && p.Centers == c.router.Centers)
		var ids preferences
		read("ranking/"+seat+".json", &ids)
		raw := reopen("lessons", seat)
		for k, teachers := range list {
			require(slices.Equal(ids[k], teachers))
			for owner := range games {
				var want linearRule
				n := 0
				for _, id := range teachers {
					if id == owner {
						continue
					}
					for j := range fields {
						word := raw[1+fields*(games*k+id)+j]
						require(word > 0)
						want[j] += (float64(word) - 32768) / 8192
					}
					n++
				}
				require(n > 0 && c.votes[k][owner] == n && c.sum[k][owner] == want)
			}
		}
		fmt.Println(seat, groups*games, "non-self advice sums verified")
	}
	checkCaptures()
}

// Compare the optimized capture-only generator to full legal moves.
func fullForced(p position, depth int) float64 {
	if depth == 0 {
		return 0
	}
	options := legal(p)
	if len(options) == 0 || options[0].jumps == 0 {
		return 0
	}
	sum, w := 0., 0.
	for _, m := range options {
		u := math.Exp(10 * float64(teacher(features(m))))
		sum += u * (swing(p, m) - fullForced(m.next, depth-1))
		w += u
	}
	return sum / w
}
func checkCaptures() {
	r := rand.New(rand.NewPCG(82411, 327))
	count := 0
	for range 100 {
		p := start()
		for range 200 {
			options := legal(p)
			if len(options) == 0 {
				break
			}
			require(math.Abs(fullForced(p, 4)-forced(p, 4)) < 1e-10)
			count++
			p = options[r.IntN(len(options))].next
		}
	}
	fmt.Println("capture forecasts checked", count)
}
func init() { commands["audit"] = checkTeaching }
