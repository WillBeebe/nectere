package main

import (
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	mux "github.com/WillBeebe/nectere/v2/cogitamus/parallel"
	rc "github.com/WillBeebe/nectere/v2/cogitamus/reconsider"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/corpus"
)

const parallelDir = "parallel/"
const querySeed = 97591
const querySize = 12288
const newRoomsSeed = 99731
const newWideSeed = 730115

var queryArms = []string{"original", "context", "contrast", "majority", "unanimous"}

type ballotCase struct {
	Text     string     `json:"text"`
	Expected string     `json:"expected"`
	Votes    mux.Ballot `json:"full"`
	Used     int        `json:"conditional_calls"`
}

func (c ballotCase) action(method string) string {
	switch method {
	case "original":
		return c.Votes.Votes[2]
	case "context":
		return c.Votes.Votes[0]
	case "contrast":
		return c.Votes.Votes[1]
	case "majority":
		return c.Votes.Winner(false)
	case "unanimous":
		return c.Votes.Winner(true)
	case "oracle":
		return c.Expected
	}
	panic(method)
}

func trainPanel(dir string) (mux.Panel, map[string]bool) {
	var p mux.Panel
	read("reconsider/text.json", &p.Original)
	train := corpus.Parallel(querySeed, querySize)
	var examples []rc.Example
	seen := map[string]bool{}
	var names []string
	for _, e := range train {
		w := tokens(e.Text)
		if len(w) == 0 || len(w) > 32 || slices.ContainsFunc(w, func(t string) bool { return slices.Contains(reviewKinds, t) }) {
			panic("invalid training example " + e.Text)
		}
		seen[strings.Join(w, " ")] = true
		if e.Subject != "" && !slices.Contains(names, e.Subject) {
			names = append(names, e.Subject)
		}
		examples = append(examples, rc.Example{Hearing: rc.Hearing{Words: w}, Target: e.Subject})
	}
	slices.Sort(names)
	p.Experts = rc.FitExperts(examples, names)
	save(dir+"/experts.json", p.Experts)
	return p, seen
}

func evaluateVoters(p mux.Panel, rows []probe, seen map[string]bool) ([]ballotCase, map[string]reviewStat, int) {
	var cases []ballotCase
	var ties int
	scores := map[string]reviewStat{}
	for _, r := range rows {
		w := tokens(r.Text)
		if seen[strings.Join(w, " ")] {
			panic("overlap with new training set")
		}
		if (r.Op != "where" || !slices.Contains(reviewKinds, r.Subject)) && (r.Op != "unknown" || r.Subject != "") {
			panic("invalid label")
		}
		full := p.Vote(w, reviewKinds, true, false, true)
		cheap := p.Vote(w, reviewKinds, true, true, false)
		if full.Calls != 3 || full.Winner(false) != cheap.Winner(false) {
			panic("conditional vote mismatch")
		}
		if cheap.Calls == 3 {
			ties++
		}
		c := ballotCase{r.Text, r.Subject, full, cheap.Calls}
		cases = append(cases, c)
		for _, k := range queryArms {
			a := scores[k]
			item := c.action(k)
			if c.Expected == "" {
				a.Negative++
				if item != "" {
					a.False++
				}
			} else {
				a.Positive++
				if item == c.Expected {
					a.Exact++
					if c.action("original") != item {
						a.Gained++
					}
				} else {
					if item == "" {
						a.Decline++
					} else {
						a.Wrong++
					}
					if c.action("original") == c.Expected {
						a.Lost++
					}
				}
			}
			scores[k] = a
		}
	}
	return cases, scores, ties
}

type queryTrial struct {
	Positive int `json:"positive"`
	Possible int `json:"possible"`
	Correct  int `json:"correct"`
	Wrong    int `json:"wrong"`
	Negative int `json:"negative"`
	False    int `json:"false_replies"`
	Reads    int `json:"reads"`
	MaxReads int `json:"max_reads"`
	Rounds   int `json:"rounds"`
}
type queryMatrix map[int]map[int]map[string]queryTrial

// All panels receive the same lookup budget, including the oracle. A
// cached replay is charged the full number of reads and rounds for each
// attempt. Each key represents one pure search on an immutable snapshot.
func replayLanes(rows []ballotCase, bank []room, shared bool, model *lookahead.Network, table widthTable) queryMatrix {
	type key struct {
		index int
		item  string
	}
	type entry struct {
		hit           bool
		reads, rounds int
	}
	out := queryMatrix{}
	for _, cap := range limits {
		out[cap] = map[int]map[string]queryTrial{}
		for _, width := range []int{1, 4, 24, table[cap].Width} {
			if out[cap][width] != nil {
				continue
			}
			tally := map[string]queryTrial{}
			saved := map[key]entry{}
			for i, c := range rows {
				for j := range roomsPerUtterance {
					idx := j
					if !shared {
						idx += i * roomsPerUtterance
					}
					r := bank[idx]
					for _, arm := range []string{"original", "context", "contrast", "majority", "unanimous", "oracle"} {
						item := c.action(arm)
						k := key{idx, item}
						v, ok := saved[k]
						if !ok && item != "" {
							live := lookahead.Lanes{Model: model, Width: width, Workers: 1}
							got, rounds := live.Search(r.choices[item], cap)
							if got.Reads <= 0 || got.Reads > cap {
								panic("read count")
							}
							if got.Place != "" {
								reviewProof(r.truth[item], got)
							}
							v = entry{got.Place != "", got.Reads, rounds}
							saved[k] = v
						}
						s := tally[arm]
						s.Reads += v.reads
						s.Rounds += v.rounds
						s.MaxReads = max(s.MaxReads, v.reads)
						if c.Expected == "" {
							s.Negative++
							if v.hit {
								s.False++
							}
						} else {
							s.Positive++
							if len(r.truth[c.Expected].Answers) > 0 {
								s.Possible++
							}
							if v.hit {
								if item == c.Expected {
									s.Correct++
								} else {
									s.Wrong++
								}
							}
						}
						tally[arm] = s
					}
				}
			}
			out[cap][width] = tally
		}
	}
	return out
}

func parallelStudy(dir string) {
	must(os.MkdirAll(dir, 0700))
	p, seen := trainPanel(dir)
	var model lookahead.Network
	read("../lookahead/future.json", &model)
	var table widthTable
	read(dir+"/widths.json", &table)
	language := map[string]map[string]reviewStat{}
	calls := map[string]int{}
	panels := map[string][]ballotCase{}
	hashes := map[string]string{}
	var wer speechErrors
	for _, spec := range []struct {
		key, clean, recognized string
		from                   int
	}{
		{"original", "experience/routes.jsonl", "experience/routes_kokoro.jsonl", 6},
		{"hard", "reconsider/challenge.jsonl", "reconsider/challenge_kokoro.jsonl", 0},
		{"fresh", "parallel/fresh.jsonl", "parallel/fresh_kokoro.jsonl", 0},
	} {
		a, b := probes(spec.clean), probes(spec.recognized)
		stats, err := alignedWER(a, b)
		must(err)
		if spec.key == "fresh" {
			wer = stats
		}
		for k, rows := range map[string][]probe{"clean": a, "voice": b} {
			key := spec.key + "_" + k
			panels[key], language[key], calls[key] = evaluateVoters(p, rows[spec.from:], seen)
		}
		hashes[spec.clean] = digest(spec.clean)
		hashes[spec.recognized] = digest(spec.recognized)
	}
	save(dir+"/votes.json", panels)
	save(dir+"/language.json", language)
	for _, name := range []string{"experts.json", "votes.json", "widths.json"} {
		hashes[name] = digest(dir + "/" + name)
	}
	for _, name := range []string{"reconsider/text.json", "../lookahead/future.json", "parallel/PLAN.md"} {
		hashes[name] = digest(name)
	}
	fmt.Println("fresh speech", language["fresh_voice"], "consultations", calls)
	report := map[string]queryMatrix{}
	old := reviewRooms(roomsPerUtterance, "wide", stressSeed)
	for _, k := range []string{"original", "hard"} {
		report[k+"_wide"] = replayLanes(panels[k+"_voice"], old, true, &model, table)
	}
	if report["original_wide"][128][1]["original"].Correct != 1024 || report["hard_wide"][128][1]["original"].Correct != 1058 {
		panic("prior replay drift")
	}
	fresh := panels["fresh_voice"]
	report["fresh_wide"] = replayLanes(fresh, reviewRooms(roomsPerUtterance, "wide", newWideSeed), true, &model, table)
	report["fresh_ordinary"] = replayLanes(fresh, reviewRooms(len(fresh)*roomsPerUtterance, "test", newRoomsSeed), false, &model, table)
	save(dir+"/results.json", map[string]any{
		"query_seed": querySeed, "train_size": querySize, "widths": table, "calibration_n": laneFitSize, "test_n": laneTestSize, "calibration_seed": laneFitSeed, "test_seed": laneTestSeed,
		"fresh_rooms_seed": newRoomsSeed, "fresh_wide_seed": newWideSeed, "earlier_wide_seed": stressSeed,
		"weights": []int{len(p.Original.Weights), len(p.Experts.Context.Weights), len(p.Experts.Contrast)},
		"digests": hashes, "queries": language, "third_calls": calls, "wer": wer, "graph": report,
	})
}
