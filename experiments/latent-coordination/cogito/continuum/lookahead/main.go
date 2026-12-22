// Offline experiment. Graph priorities can affect read order only.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/lookahead/worlds"
)

const training = 6000
const calibration = 192
const trials = 2000
const trainSeed = 8917
const testSeed = 47311
const checkSeed = 46129
const plannerSeed = 713

var budgets = []int{4, 8, 12, 16, 24, 32, 48}
var splits = []string{"test", "deep", "neutral", "shift"}

type totals struct {
	Episodes    int `json:"episodes"`
	Solvable    int `json:"solvable"`
	Proved      int `json:"proved"`
	Unsupported int `json:"unsupported"`
	Reads       int `json:"reads"`
}
type arm struct {
	key  string
	rank lookahead.Rank
}
type paired struct {
	Wins   int `json:"planner_only"`
	Losses int `json:"other_only"`
}
type stats struct {
	Scores     map[string]totals `json:"arms"`
	Paired     map[string]paired `json:"paired"`
	Calibrated string            `json:"chosen_on_warmup"`
	Warmup     map[string]totals `json:"warmup"`
}

func problem(e worlds.Episode) lookahead.Problem {
	return lookahead.Problem{Index: e.Bank.Locations(), Roots: e.Roots, Places: e.Places, Clock: 1100, Window: 1100}
}
func proof(e worlds.Episode, r lookahead.Result) bool {
	ids := e.Answers[r.Root]
	if len(ids) == 0 || len(ids) != len(r.Proof) || !slices.Contains(e.Places, r.Place) {
		return false
	}
	for i, id := range ids {
		if r.Proof[i].ID != id {
			return false
		}
	}
	return r.Place == r.Proof[len(ids)-1].Object
}

func run(e worlds.Episode, p lookahead.Problem, budget int, a arm, results map[string]totals) bool {
	t := results[a.key]
	t.Episodes++
	if len(e.Answers) > 0 {
		t.Solvable++
	}
	r := p.FindAny(budget, a.rank)
	if r.Reads > budget {
		panic("exceeded budget")
	}
	t.Reads += r.Reads
	hit := proof(e, r)
	if hit {
		t.Proved++
	} else if r.Place != "" || r.Root != "" || len(r.Proof) > 0 {
		t.Unsupported++
		panic("unsupported answer")
	}
	if budget == 48 && len(e.Answers) > 0 && !hit {
		panic("failed exhaustive check")
	}
	results[a.key] = t
	return hit
}

func arms(future, next *lookahead.Network) []arm {
	return []arm{{"depth", lookahead.DepthFirst}, {"breadth", lookahead.BreadthFirst}, {"recent", lookahead.Recent}, {"hand", lookahead.Evidence}, {"one", next.Rank}, {"future", future.Rank}}
}

func evaluate(split string, methods []arm) map[int]stats {
	result := map[int]stats{}
	for _, b := range budgets {
		result[b] = stats{map[string]totals{}, map[string]paired{}, "depth", map[string]totals{}}
	}
	// Calibrate on earlier authorized snapshots, disjoint from the scored ones.
	// Every candidate rule pays for its own shadow reads here.
	for i := 0; i < calibration; i++ {
		e := worlds.Generate(checkSeed, i, split)
		p := problem(e)
		for _, b := range budgets {
			for _, a := range methods {
				run(e, p, b, a, result[b].Warmup)
			}
		}
	}
	for _, b := range budgets {
		st := result[b]
		for _, a := range methods {
			incumbent := st.Warmup[st.Calibrated]
			candidate := st.Warmup[a.key]
			if candidate.Proved > incumbent.Proved || (candidate.Proved == incumbent.Proved && candidate.Reads < incumbent.Reads) {
				st.Calibrated = a.key
			}
		}
		result[b] = st
	}
	for i := 0; i < trials; i++ {
		e := worlds.Generate(testSeed, i, split)
		p := problem(e)
		for _, b := range budgets {
			st := result[b]
			hit := map[string]bool{}
			for _, a := range methods {
				hit[a.key] = run(e, p, b, a, st.Scores)
			}
			for _, a := range methods {
				if a.key == "future" {
					continue
				}
				d := st.Paired[a.key]
				if hit["future"] && !hit[a.key] {
					d.Wins++
				}
				if !hit["future"] && hit[a.key] {
					d.Losses++
				}
				st.Paired[a.key] = d
			}
		}
	}
	return result
}

func train() (lookahead.Network, lookahead.Network, int) {
	var examples []lookahead.Outcome
	for i := 0; i < training; i++ {
		e := worlds.Generate(trainSeed, i, "train")
		examples = append(examples, problem(e).Rollouts()...)
	}
	return lookahead.Fit(examples, plannerSeed, false), lookahead.Fit(examples, plannerSeed, true), len(examples)
}
func save(file string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		panic(err)
	}
	if err = os.WriteFile(file, append(b, '\n'), 0644); err != nil {
		panic(err)
	}
}
func main() {
	dir := flag.String("out", "replay", "destination for weights and scores")
	flag.Parse()
	if err := os.MkdirAll(*dir, 0755); err != nil {
		panic(err)
	}
	future, next, n := train()
	fmt.Println(training, "training journals,", n, "partial routes")
	save(filepath.Join(*dir, "future.json"), future)
	save(filepath.Join(*dir, "one.json"), next)
	save(filepath.Join(*dir, "adapt.json"), adapt(&future))
	var wg sync.WaitGroup
	var out [4]map[int]stats
	for i, s := range splits {
		wg.Go(func() { out[i] = evaluate(s, arms(&future, &next)) })
	}
	wg.Wait()
	reports := map[string]map[int]stats{}
	for i, s := range splits {
		reports[s] = out[i]
		for _, b := range budgets {
			st := out[i][b]
			fmt.Printf("%s %d reads, %d answerable", s, b, st.Scores["depth"].Solvable)
			for _, a := range arms(&future, &next) {
				fmt.Printf(" %s %d", a.key, st.Scores[a.key].Proved)
			}
			fmt.Println(" warmup chose", st.Calibrated)
		}
	}
	save(filepath.Join(*dir, "graph.json"), map[string]any{"train_seed": trainSeed, "test_seed": testSeed, "calibration_seed": checkSeed, "fit_seed": plannerSeed, "journals": training, "prefixes": n, "calibration": calibration, "trials_per_split": trials, "splits": reports})
}
