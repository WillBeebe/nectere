package main

import (
	"fmt"
	"slices"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/lookahead/worlds"
)

const challengeSeed = 917561
const stressSeed = 642571

type proofTally struct {
	Positive int `json:"positive"`
	Solvable int `json:"solvable"`
	Verified int `json:"verified"`
	Wrong    int `json:"wrong_item"`
	Negative int `json:"negative"`
	False    int `json:"false_answers"`
	Reads    int `json:"reads"`
	Maximum  int `json:"max_reads"`
	Saved    int `json:"gains_over_raw"`
	Lost     int `json:"losses_from_raw"`
}
type reviewGraph map[string]map[int]map[string]proofTally

// Each room contains all six item kinds, before a request is classified.
// The deep and wide stress modes share real routes and vary distractors.
func reviewRooms(n int, mode string, seed int64) []room {
	rooms := make([]room, n)
	index := 0
	for i := range rooms {
		r := room{lookahead.Catalog{}, map[string]worlds.Episode{}}
		for tries := 0; len(r.choices) < len(reviewKinds); tries++ {
			if tries >= 1000 {
				panic("missing choice")
			}
			var e worlds.Episode
			if mode == "wide" {
				e = worlds.Wide(seed, index)
			} else {
				e = worlds.Generate(seed, index, mode)
			}
			index++
			if _, ok := r.choices[e.Kind]; ok {
				continue
			}
			if !slices.Contains(reviewKinds, e.Kind) {
				panic("unexpected kind")
			}
			r.choices[e.Kind] = lookahead.Problem{Index: e.Bank.Locations(), Roots: e.Roots, Places: e.Places, Clock: 1100, Window: 1100}
			r.truth[e.Kind] = e
		}
		rooms[i] = r
	}
	return rooms
}

func reviewProof(e worlds.Episode, got lookahead.Result) {
	ids := e.Answers[got.Root]
	if len(ids) == 0 || len(got.Proof) != len(ids) || !slices.Contains(e.Places, got.Place) || got.Proof[len(ids)-1].Object != got.Place {
		panic("unverified answer")
	}
	for i, f := range got.Proof {
		if f.ID != ids[i] {
			panic("invalid evidence chain")
		}
	}
}

func reviewCatalogs(cases []reviewCase, catalog []room, shared bool, model *lookahead.Network) map[int]map[string]proofTally {
	out := map[int]map[string]proofTally{}
	for _, cap := range []int{32, 64, 128} {
		tally := map[string]proofTally{}
		// A panel may replay multiple phrasings on identical stress catalogs.
		// Memoize identical pure calls for scoring, billing the full read count
		// independently to each method, case and budget.
		type key struct {
			index int
			kind  string
		}
		found := map[key]lookahead.Result{}
		for _, c := range cases {
			for j := range roomsPerUtterance {
				idx := j
				if !shared {
					idx += c.Index * roomsPerUtterance
				}
				room := catalog[idx]
				search := func(item string) lookahead.Result {
					if item == "" {
						return lookahead.Result{}
					}
					k := key{idx, item}
					if prev, ok := found[k]; ok {
						return prev
					}
					if _, ok := room.choices[item]; !ok {
						panic("no such item")
					}
					f := meaning.Frame{Op: "where", Subject: item}
					result := room.choices.Locate(f, true, cap, model.Rank)
					if result.Reads > cap {
						panic("read cap exceeded")
					}
					if result.Place != "" {
						reviewProof(room.truth[item], result)
					}
					found[k] = result
					return result
				}
				raw := c.Actions["raw"].Item
				baseline := c.Expected != "" && c.Expected == raw && search(raw).Place != ""
				for _, name := range []string{"raw", "unique", "text", "learned", "strict", "oracle"} {
					item := c.Actions[name].Item
					if name == "oracle" {
						item = c.Expected
					}
					got := search(item)
					s := tally[name]
					s.Reads += got.Reads
					s.Maximum = max(s.Maximum, got.Reads)
					if c.Expected == "" {
						s.Negative++
						if got.Place != "" {
							s.False++
						}
					} else {
						s.Positive++
						if len(room.truth[c.Expected].Answers) > 0 {
							s.Solvable++
						}
						if got.Place != "" && item == c.Expected {
							s.Verified++
							if !baseline {
								s.Saved++
							}
						} else {
							if got.Place != "" {
								s.Wrong++
							}
							if baseline {
								s.Lost++
							}
						}
					}
					tally[name] = s
				}
			}
		}
		out[cap] = tally
	}
	return out
}

func reviewSearch(panels map[string][]reviewCase) reviewGraph {
	var model lookahead.Network
	read("../lookahead/future.json", &model)
	graph := reviewGraph{}
	for _, group := range []string{"original", "challenge"} {
		var catalog []room
		if group == "original" {
			catalog = rooms(48 * roomsPerUtterance)
		} else {
			catalog = reviewRooms(96*roomsPerUtterance, "test", challengeSeed)
		}
		for _, source := range []string{"clean", "voice"} {
			key := group + "_" + source
			graph[key] = reviewCatalogs(panels[key], catalog, false, &model)
		}
	}
	if graph["original_voice"][32]["oracle"].Solvable != 1071 {
		panic("prior test drift")
	}
	for _, mode := range []string{"deep", "wide"} {
		catalog := reviewRooms(roomsPerUtterance, mode, stressSeed)
		for _, group := range []string{"original", "challenge"} {
			key := group + "_voice"
			result := reviewCatalogs(panels[key], catalog, true, &model)
			graph[key+"_"+mode] = result
			if mode == "wide" && result[128]["oracle"].Solvable != graph[key+"_deep"][128]["oracle"].Solvable {
				panic("stress test drift")
			}
		}
	}
	for _, key := range []string{"original_voice", "challenge_voice", "original_voice_deep", "original_voice_wide", "challenge_voice_deep", "challenge_voice_wide"} {
		for _, b := range []int{32, 64, 128} {
			methods := graph[key][b]
			s := methods["learned"]
			fmt.Println(key, b, "learned", s.Verified, "of", s.Solvable, "raw", methods["raw"].Verified, "unique", methods["unique"].Verified, "text", methods["text"].Verified, "max", s.Maximum, "wrong", s.Wrong, "false", s.False, "oracle", methods["oracle"].Verified)
		}
	}
	return graph
}
