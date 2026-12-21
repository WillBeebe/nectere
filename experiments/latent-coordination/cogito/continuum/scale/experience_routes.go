package main

import (
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/lookahead/worlds"
)

type routeCounts struct {
	Attempts  int `json:"attempts"`
	Possible  int `json:"possible"`
	Verified  int `json:"verified"`
	WrongItem int `json:"wrong_item"`
	Reads     int `json:"reads"`
}

const roomsPerUtterance = 32
const roomSeed = 212137

// The parser sees a catalog of six kinds, each with six candidates.
// Neither catalog construction nor the search receives a reference answer.
type room struct {
	choices lookahead.Catalog
	truth   map[string]worlds.Episode
}

func rooms(n int) []room {
	index := 0
	out := make([]room, n)
	for i := range out {
		r := room{lookahead.Catalog{}, map[string]worlds.Episode{}}
		for attempts := 0; len(r.choices) < 6; attempts++ {
			if attempts >= 1000 {
				panic("incomplete room catalog")
			}
			e := worlds.Generate(roomSeed, index, "test")
			index++
			if _, used := r.choices[e.Kind]; used {
				continue
			}
			r.choices[e.Kind] = lookahead.Problem{Index: e.Bank.Locations(), Roots: e.Roots, Places: e.Places, Clock: 1100, Window: 1100}
			r.truth[e.Kind] = e
		}
		out[i] = r
	}
	return out
}

func (t *routeCounts) assess(r room, p probe, pred prediction, budget int, rank lookahead.Rank) {
	got := r.choices.Locate(pred.Frame, true, budget, rank)
	t.Attempts++
	t.Reads += got.Reads
	if got.Reads > budget {
		panic("over budget")
	}
	gold, ok := r.truth[p.Subject]
	if !ok {
		panic("missing reference kind")
	}
	if len(gold.Answers) > 0 {
		t.Possible++
	}
	if got.Place == "" {
		return
	}
	actual := r.truth[strings.ToLower(pred.Frame.Subject)]
	var trace []uint64
	for _, f := range got.Proof {
		trace = append(trace, f.ID)
	}
	if !pred.Preview || len(trace) == 0 || !slices.Equal(trace, actual.Answers[got.Root]) || got.Proof[len(trace)-1].Object != got.Place {
		panic("unverified route")
	}
	if pred.Correct {
		t.Verified++
	} else {
		t.WrongItem++
	}
}

// Count token-ID matches without consulting the reference labels. A matching
// utterance can still be useful for testing composition on a fresh graph.
func seenInputs(path string, dict vocab, ps []probe) []int {
	f, err := os.Open(path)
	must(err)
	defer f.Close()
	z, err := gzip.NewReader(f)
	must(err)
	defer z.Close()
	var buf [maxWords*2 + 1]uint16
	set := map[wordIDs]bool{}
	for range trainN {
		must(binary.Read(z, binary.LittleEndian, &buf))
		set[wordIDs(buf[:maxWords])] = true
	}
	matched := []int{}
	for i, p := range ps {
		if set[encodeWords(dict, tokens(p.Text))] {
			matched = append(matched, i)
		}
	}
	return matched
}

func routeStudy(dir string) {
	var model lookahead.Network
	const weights = "../lookahead/future.json"
	read(weights, &model)
	root := filepath.Join(dir, "experience")
	clean, voice := probes("experience/routes.jsonl"), probes("experience/routes_kokoro.jsonl")
	wer, err := alignedWER(clean, voice)
	must(err)
	if len(clean) != 48 {
		panic("expected 48 route queries")
	}
	panels := map[string][]probe{"text": clean, "voice": voice}
	traces := map[string][]audit{}
	for k, ps := range panels {
		for _, p := range ps {
			traces[k] = append(traces[k], audit{p.Text, map[string]prediction{}})
		}
	}
	overlaps := map[string][]int{}
	for _, arm := range curricula {
		sub := filepath.Join(root, arm)
		var v vocab
		read(sub+"/vocab.json", &v)
		overlaps[arm] = seenInputs(sub+"/train.gz", v, clean)
		overlaps[arm+"_voice"] = seenInputs(sub+"/train.gz", v, voice)
		for _, seed := range fits {
			e := loadEngine(sub, seed)
			for k, ps := range panels {
				for i, p := range ps {
					f, ok := e.predict(p.Text)
					traces[k][i].Results[arm+"_"+seed] = prediction{f, exact(f, p), ok}
				}
			}
		}
	}
	scoreRoutes(root, clean, wer, traces, overlaps, &model, weights)
}

func scoreRoutes(root string, clean []probe, wer speechErrors, traces map[string][]audit, overlaps map[string][]int, model *lookahead.Network, weights string) {
	// Each contiguous block of six is one template with permuted kinds.
	excluded := map[int]bool{}
	for _, matches := range overlaps {
		for _, i := range matches {
			excluded[i/6] = true
		}
	}
	// Disjoint new banks by utterance, identical banks across arms and audio.
	catalog := rooms(len(clean) * roomsPerUtterance)
	results := map[string]any{}
	for key, panel := range traces {
		save(root+"/routes-"+key+"-predictions.json", panel)
		for _, subset := range []string{"all", "unseen"} {
			counts := map[string]map[string]routeCounts{}
			correct := map[string]int{}
			n := 0
			for i, row := range panel {
				if subset == "unseen" && excluded[i/6] {
					continue
				}
				n++
				for name, pred := range row.Results {
					if counts[name] == nil {
						counts[name] = map[string]routeCounts{}
					}
					if pred.Correct {
						correct[name]++
					}
					for _, b := range []int{8, 12, 16, 24, 32, 48} {
						for strategy, rank := range map[string]lookahead.Rank{"depth": lookahead.DepthFirst, "hand": lookahead.Evidence, "future": model.Rank} {
							label := fmt.Sprintf("%s_%d", strategy, b)
							c := counts[name][label]
							for j := range roomsPerUtterance {
								c.assess(catalog[i*roomsPerUtterance+j], clean[i], pred, b, rank)
							}
							counts[name][label] = c
						}
					}
				}
			}
			results[key+"_"+subset] = map[string]any{"utterances": n, "models": counts, "parse_exact": correct, "sha256": digest(root + "/routes-" + key + "-predictions.json")}
		}
	}
	save(root+"/routes.json", map[string]any{"panels": results, "wer": wer, "seed": roomSeed, "rooms_per_utterance": roomsPerUtterance, "utterances": len(clean), "training_matches": overlaps, "weights_sha256": digest(weights), "original_sha256": digest("experience/routes.jsonl"), "audio_transcripts_sha256": digest("experience/routes_kokoro.jsonl")})
}
