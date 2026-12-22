package main

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
)

func storedPredictions(t testing.TB, key, sha string, rows []probe) []audit {
	t.Helper()
	f, err := os.Open("experience/replay/" + key + "-predictions.json.gz")
	must(err)
	defer f.Close()
	z, err := gzip.NewReader(f)
	must(err)
	defer z.Close()
	b, err := io.ReadAll(io.LimitReader(z, 4<<20))
	must(err)
	path := t.TempDir() + "/replay.json"
	must(os.WriteFile(path, b, 0600))
	if digest(path) != sha {
		t.Fatal("changed prediction digest", key)
	}
	var predictions []audit
	must(json.Unmarshal(b, &predictions))
	if len(predictions) != len(rows) {
		t.Fatal(key, "length")
	}
	for i, a := range predictions {
		if a.Text != rows[i].Text || len(a.Results) != 6 {
			t.Fatal("alignment", i)
		}
		for _, arm := range curricula {
			for _, seed := range fits {
				v, ok := a.Results[arm+"_"+seed]
				if !ok || v.Correct != exact(v.Frame, rows[i]) || v.Preview == v.Frame.Uncertain {
					t.Fatal(key, i, arm, seed)
				}
			}
		}
	}
	return predictions
}

func TestExperienceReplay(t *testing.T) {
	var result struct {
		Language struct {
			Datasets map[string]struct {
				SHA    string `json:"sha256"`
				Trace  string `json:"predictions_sha256"`
				Models map[string]experienceMetrics
				Pairs  map[string]experiencePair `json:"paired_exact"`
				WER    speechErrors
			}
		}
		Combined json.RawMessage
	}
	read("../lookahead/results.json", &result)
	for _, prefix := range []string{"", "prior_"} {
		base := "experience/"
		if prefix != "" {
			base = ""
		}
		clean := probes(base + "heldout.jsonl")
		for _, name := range []string{"heldout", "kokoro"} {
			key := prefix + name
			ds := result.Language.Datasets[key]
			path := base + name + ".jsonl"
			if ds.SHA != digest(path) {
				t.Fatal("changed panel", path)
			}
			ps := probes(path)
			rows := storedPredictions(t, key, ds.Trace, ps)
			if name == "kokoro" {
				wer, err := alignedWER(clean, ps)
				if err != nil || wer != ds.WER {
					t.Fatal(key, wer)
				}
			}
			for _, seed := range fits {
				for i, arm := range curricula {
					model := arm + "_" + seed
					preds := make([]prediction, len(rows))
					for j, row := range rows {
						preds[j] = row.Results[model]
					}
					if !reflect.DeepEqual(addExperience(ps, rows, model, preds), ds.Models[model]) {
						t.Fatal(key, model)
					}
					for _, other := range curricula[:i] {
						if experiencePairs(rows, model, other+"_"+seed) != ds.Pairs[arm+"_vs_"+other+"_"+seed] {
							t.Fatal("paired scores", key, model)
						}
					}
				}
			}
		}
	}
	var route struct {
		Panels map[string]struct {
			SHA string `json:"sha256"`
		}
		Matches map[string][]int `json:"training_matches"`
	}
	must(json.Unmarshal(result.Combined, &route))
	clean, voice := probes("experience/routes.jsonl"), probes("experience/routes_kokoro.jsonl")
	wer, err := alignedWER(clean, voice)
	must(err)
	traces := map[string][]audit{}
	for k, ps := range map[string][]probe{"text": clean, "voice": voice} {
		traces[k] = storedPredictions(t, "routes-"+k, route.Panels[k+"_all"].SHA, ps)
	}
	var model lookahead.Network
	const weights = "../lookahead/future.json"
	read(weights, &model)
	dir := t.TempDir()
	scoreRoutes(dir, clean, wer, traces, route.Matches, &model, weights)
	compareJSON(t, dir+"/routes.json", result.Combined)
}
