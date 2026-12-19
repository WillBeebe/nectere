package worlds

import "testing"

// The age, source and revision of the first observation should be noisy in
// every split. The null and reversed worlds retain the same answer frequency.
func TestHistorySignals(t *testing.T) {
	for _, split := range []string{"train", "test", "deep", "neutral", "shift"} {
		var positive [6]int
		var totals [2]int
		var signals [2][3]int
		for i := range 1000 {
			e := Generate(124, i, split)
			for pos, root := range e.Roots {
				group := 0
				if len(e.Answers[root]) > 0 {
					group = 1
					positive[pos]++
				}
				totals[group]++
				count := 0
				for k := len(e.Bank.Log) - 1; k >= 0; k-- {
					f := e.Bank.Log[k]
					if f.Subject != root || f.Verb == "plan" {
						continue
					}
					count++
					if count == 1 {
						if f.At >= 550 {
							signals[group][0]++
						}
						if f.From == "" {
							signals[group][1]++
						}
					}
				}
				if count == 1 {
					signals[group][2]++
				}
			}
		}
		for _, n := range positive {
			if n < 115 || n > 235 {
				t.Fatalf("%s root order bias %v", split, positive)
			}
		}
		for k := range signals[0] {
			a := float64(signals[1][k]) / float64(totals[1])
			b := float64(signals[0][k]) / float64(totals[0])
			if min(a, b) < 0.2 || max(a, b) > 0.8 {
				t.Fatalf("%s deterministic cue %d: %f %f", split, k, a, b)
			}
			delta := a - b
			if split == "neutral" {
				if delta < -0.08 || delta > 0.08 {
					t.Fatalf("unexpected null cue %d: %f", k, delta)
				}
				continue
			}
			if split == "shift" {
				delta = -delta
			}
			if delta < 0.10 {
				t.Fatalf("%s weak or inverted cue %d: %f", split, k, delta)
			}
		}
	}
}
