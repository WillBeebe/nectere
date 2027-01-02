package main

import (
	"encoding/json"
	dag "github.com/WillBeebe/cogitamus/base/deliberation"
	"os"
	"sort"
	"testing"
	"time"
)

type sample struct{ seen, issues int }
type trial struct {
	Actions, Lookups, Flags, Applied, Pin, Unknown, Stale int
}

func TestCompare(t *testing.T) {
	db := os.Getenv("DECISION_REPLAY_DB")
	if db == "" {
		t.Skip("set DECISION_REPLAY_DB for private replay")
	}
	train, trainCounts := read(db, 1, 1044)
	test, testCounts := read(db, 1045, 1093)
	priors := map[string]sample{}
	fit := map[string]bool{}
	for _, r := range train {
		fit[r.P.Key.Swarm] = true
		v := priors[r.Kind]
		v.seen++
		if r.R.Status == "rejected" {
			v.issues++
		}
		priors[r.Kind] = v
	}
	for _, r := range test {
		if fit[r.P.Key.Swarm] {
			t.Fatal("root leakage")
		}
	}
	sort.SliceStable(test, func(i, j int) bool { return test[i].P.At < test[j].P.At })
	events := append([]row{}, test...)
	sort.SliceStable(events, func(i, j int) bool { return events[i].R.At < events[j].R.At })
	reports := map[string]trial{}
	for _, mode := range []string{"one", "two", "fixed", "adaptive", "learned", "kind"} {
		var out trial
		last := map[scope]receipt{}
		loose := func(k scope) scope { k.Rev = 0; k.Plan = ""; return k }
		i := 0
		for _, r := range test {
			for i < len(events) && events[i].R.At < r.P.At {
				e := events[i]
				i++
				if e.R.At > e.P.At {
					last[e.P.Key] = e.R
					last[loose(e.P.Key)] = e.R
				}
			}
			prior := priors[r.Kind]
			policy := map[string]dag.Policy{"one": dag.Baseline, "two": dag.ExactOnly, "fixed": dag.Both, "adaptive": dag.Adaptive, "learned": dag.Learned}[mode]
			s := dag.Sample{Observations: uint64(prior.seen), Concerns: uint64(prior.issues)}
			result := dag.Inspect(policy, s, func(q dag.Question) dag.Finding {
				k := r.P.Key
				if q == dag.Related {
					k = loose(k)
				}
				v, ok := last[k]
				if !ok || r.P.At-v.At > int64(30*time.Second) {
					return dag.Missing
				}
				switch route(r.P, v, false) {
				case "reconcile_delivery":
					return dag.Unresolved
				case "check_current_eligibility":
					return dag.Protected
				}
				return dag.Clear
			})
			flagged := result.Advice != dag.Preserve
			if mode == "kind" {
				flagged = prior.seen >= 10 && prior.issues*2 > prior.seen
			}
			out.Lookups += result.Lookups
			out.Actions++
			if flagged {
				out.Flags++
				switch r.R.Reason {
				case "unknown_result":
					out.Unknown++
				case "pin_protected":
					out.Pin++
				default:
					if r.R.Status == "applied" {
						out.Applied++
					} else {
						out.Stale++
					}
				}
			}
		}
		reports[mode] = out
	}
	b, err := json.MarshalIndent(map[string]any{"train": trainCounts, "evaluation": testCounts, "arms": reports}, "", "  ")
	check(err)
	if output := os.Getenv("DECISION_REPORT"); output != "" {
		check(os.WriteFile(output, append(b, '\n'), 0600))
	}
	t.Log(string(b))
}
