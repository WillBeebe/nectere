package main

import (
	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/lookahead/worlds"
)

type segment struct {
	Split      string `json:"split"`
	Trials     int    `json:"trials"`
	Possible   int    `json:"answerable"`
	Depth      int    `json:"depth"`
	Learned    int    `json:"learned"`
	Selected   int    `json:"selected"`
	ModelCalls int    `json:"model_calls"`
	Reads      int    `json:"selected_reads"`
}

// After the controlled study, replay an unannounced change of conditions
// on fresh snapshots. Grade only the chosen action before running controls.
func adapt(future *lookahead.Network) map[int][]segment {
	result := map[int][]segment{}
	for _, budget := range []int{8, 12, 16, 32} {
		selectors := make([]lookahead.Selector, 4)
		for phase, split := range []string{"test", "shift", "neutral", "deep", "test"} {
			c := segment{Split: split}
			for stream := range selectors {
				for i := 0; i < 1000; i++ {
					e := worlds.Generate(80119+int64(stream), phase*1000+i, split)
					p := problem(e)
					got, used := selectors[stream].Search(p, budget, future)
					if got.Reads > budget || got.Place != "" && !proof(e, got) {
						panic("unverified or over-budget search")
					}
					c.Trials++
					c.Reads += got.Reads
					if len(e.Answers) > 0 {
						c.Possible++
					}
					if proof(e, got) {
						c.Selected++
					}
					if used {
						c.ModelCalls++
					}
					if proof(e, p.FindAny(budget, lookahead.DepthFirst)) {
						c.Depth++
					}
					if proof(e, p.FindAny(budget, future.Rank)) {
						c.Learned++
					}
				}
			}
			result[budget] = append(result[budget], c)
		}
	}
	return result
}
