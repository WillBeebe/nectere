// Command replay independently reconstructs the pre-claim histories, then
// counts different actions under a frozen starting tape. It cannot infer
// how a different action would have changed the worker's answer.
package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"

	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
)

type plan struct {
	Lane, Mode                            string
	Checks, RiskPPM, FourBPS, AdaptiveBPS int
}
type observation struct {
	Pair, Reworks, InfraRetries, Lowered, EffortRequests, SignedChecks int
	Case, Arm                                                          string
	Completed, FirstPass                                               bool
	Predicted                                                          [3]float64
	AdaptiveDecision                                                   *plan
	ReworkDecision                                                     *struct {
		Version             string
		BasisPoints         int
		Flag, Check, Effort bool
	}
}
type results struct{ Observations []observation }
type prediction struct {
	ID   string
	Risk float64
	Flag bool
}
type audit struct {
	Pairs, MatchedClaims, PriorGradesAdded, ChangedForecasts, ChangedActions, ChangedVsFourCheckActions int
	Modes                                                                                               map[string]int
}

func read(name string, data any) {
	b, err := os.ReadFile(name)
	if err != nil {
		panic(err)
	}
	if err = json.Unmarshal(b, data); err != nil {
		panic(err)
	}
}
func lane(flag bool) string {
	if flag {
		return "guarded"
	}
	return "ordinary"
}
func graded(o observation) bool {
	return o.Arm == "forecast" && o.InfraRetries == 0 && (o.Reworks > 0 || o.Completed && o.FirstPass)
}

func replay(seed map[string][]bool, predictions []prediction, rows []observation) (audit, error) {
	a := audit{Modes: map[string]int{}}
	if len(rows) != 100 || len(predictions) != 50 {
		return a, fmt.Errorf("incomplete assignments")
	}
	history := map[string][]bool{}
	for _, key := range []string{"ordinary", "guarded"} {
		if len(seed[key]) != forgetting.Window {
			return a, fmt.Errorf("invalid seed")
		}
		history[key] = slices.Clone(seed[key])
	}
	for start := 0; start < len(rows); start += 10 {
		wave := rows[start : start+10]
		for k, o := range wave {
			i := (start + k) / 2
			p := predictions[i]
			key := lane(p.Flag)
			r := o.ReworkDecision
			if o.Pair != i+1 || p.ID != o.Case || r == nil || r.Flag != p.Flag || r.Version != rework.Version() || r.BasisPoints != int(math.Round(10000*p.Risk)) || o.SignedChecks <= 0 {
				return a, fmt.Errorf("claim or frozen fit mismatch for %d", start+k+1)
			}
			assist := o.Arm == "assist"
			if (!assist && o.Arm != "forecast") || wave[k^1].Arm == o.Arm || wave[k^1].Predicted != o.Predicted {
				return a, fmt.Errorf("unmatched pair %d", o.Pair)
			}
			// All trial roots are trivial read-only tasks with a mature room
			// and no elevated graph prior. This is specific to the recorded run.
			short := o.Predicted[0] >= .65
			g := forgetting.Predict(history[key])
			mode := rework.Pace(p.Flag, g, short)
			want := plan{key, mode, g.Checks, g.RiskPPM, g.FourBPS, g.AdaptiveBPS}
			if o.AdaptiveDecision == nil || *o.AdaptiveDecision != want {
				return a, fmt.Errorf("history mismatch for %d", start+k+1)
			}
			check := assist && (mode == "guard" || mode == "review")
			if r.Check != check || (!assist && (r.Effort || o.EffortRequests != 0 || o.Lowered != 0)) || (o.Lowered > 0 && mode != "economize") || (r.Effort && o.Lowered > 0) {
				return a, fmt.Errorf("unexpected intervention for %d", start+k+1)
			}
			a.MatchedClaims++
			if !assist {
				continue
			}
			a.Pairs++
			a.Modes[mode]++
			base := forgetting.Predict(seed[key])
			if g.RiskPPM != base.RiskPPM {
				a.ChangedForecasts++
			}
			if mode != rework.Pace(p.Flag, base, short) {
				a.ChangedActions++
			}
			four := g
			four.RiskPPM = g.FourBPS * 100
			four.Check = four.RiskPPM > 500000
			if mode != rework.Pace(p.Flag, four, short) {
				a.ChangedVsFourCheckActions++
			}
		}
		for _, o := range wave {
			if graded(o) {
				key := o.AdaptiveDecision.Lane
				history[key] = append(history[key], o.Reworks > 0)
				a.PriorGradesAdded++
			}
		}
	}
	return a, nil
}
func main() {
	var seed map[string][]bool
	var p []prediction
	var data results
	read("seed.json", &seed)
	read("predictions.json", &p)
	read("results.json", &data)
	a, err := replay(seed, p, data.Observations)
	if err != nil {
		panic(err)
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", "  ")
	if err = e.Encode(a); err != nil {
		panic(err)
	}
}
