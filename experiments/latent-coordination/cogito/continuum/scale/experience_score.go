package main

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
)

type speechErrors struct {
	Edits int     `json:"edits"`
	Words int     `json:"words"`
	Rate  float64 `json:"rate"`
}

// Compare conventional words (including contractions), not subword tokens.
// Count reference words across the panel before computing the error rate.
func alignedWER(clean, speech []probe) (speechErrors, error) {
	var s speechErrors
	if len(clean) != len(speech) {
		return s, fmt.Errorf("speech panel has %d rows for %d references", len(speech), len(clean))
	}
	words := func(x string) []string {
		return wordRE.FindAllString(strings.ToLower(strings.ReplaceAll(x, "’", "'")), -1)
	}
	for i, row := range speech {
		ref, hyp := words(clean[i].Text), words(row.Text)
		row.Text, row.Original = row.Original, ""
		if row != clean[i] || len(ref) == 0 {
			return s, fmt.Errorf("speech row %d has mismatched reference or labels", i+1)
		}
		dp := make([]int, len(hyp)+1)
		for j := range dp {
			dp[j] = j
		}
		for a, w := range ref {
			diag := dp[0]
			dp[0] = a + 1
			for j, v := range hyp {
				old := dp[j+1]
				if w != v {
					diag++
				}
				dp[j+1] = min(diag, 1+old, 1+dp[j])
				diag = old
			}
		}
		s.Words += len(ref)
		s.Edits += dp[len(hyp)]
	}
	if s.Words == 0 {
		return s, fmt.Errorf("empty speech panel")
	}
	s.Rate = float64(s.Edits) / float64(s.Words)
	return s, nil
}

type experiencePair struct {
	Gains   int `json:"gains"`
	Losses  int `json:"losses"`
	Both    int `json:"both"`
	Neither int `json:"neither"`
}

func experiencePairs(rows []audit, candidate, reference string) (p experiencePair) {
	for _, r := range rows {
		a, ok := r.Results[candidate]
		b, found := r.Results[reference]
		if !ok || !found {
			panic("incomplete comparison")
		}
		switch {
		case a.Correct && b.Correct:
			p.Both++
		case a.Correct:
			p.Gains++
		case b.Correct:
			p.Losses++
		default:
			p.Neither++
		}
	}
	return p
}

type experienceMetrics struct {
	Groups map[string]*totals `json:"groups"`
}

func addExperience(rows []probe, details []audit, model string, preds []prediction) experienceMetrics {
	groups := map[string]*totals{}
	if len(preds) != len(rows) || len(details) != len(rows) {
		panic("unaligned predictions")
	}
	for i, p := range rows {
		result := preds[i]
		result.Correct = exact(result.Frame, p)
		details[i].Results[model] = result
		if p.Group == "all" {
			panic("reserved group all")
		}
		for _, name := range []string{"all", p.Group} {
			if groups[name] == nil {
				groups[name] = &totals{}
			}
			groups[name].add(p, result.Frame, result.Preview)
		}
	}
	return experienceMetrics{groups}
}

func scoreExperience(dir string) {
	root := filepath.Join(dir, "experience")
	panels := map[string][]probe{}
	paths := map[string]string{}
	rates := map[string]speechErrors{}
	for _, prefix := range []string{"", "prior_"} {
		base := "experience/"
		if prefix != "" {
			base = ""
		}
		for _, key := range []string{"heldout", "kokoro"} {
			paths[prefix+key] = base + key + ".jsonl"
			panels[prefix+key] = probes(paths[prefix+key])
		}
		rate, err := alignedWER(panels[prefix+"heldout"], panels[prefix+"kokoro"])
		must(err)
		rates[prefix+"kokoro"] = rate
	}

	type run struct {
		model       string
		meta        json.RawMessage
		parity      int
		predictions map[string][]prediction
	}
	data := map[string]json.RawMessage{}
	jobs := make(chan func(), len(curricula)*len(fits))
	var runs []*run
	for _, arm := range curricula {
		sub := filepath.Join(root, arm)
		var manifest json.RawMessage
		read(sub+"/data.json", &manifest)
		data[arm] = manifest
		for _, seed := range fits {
			r := &run{model: arm + "_" + seed, predictions: map[string][]prediction{}}
			runs = append(runs, r)
			jobs <- func() {
				read(sub+"/"+seed+".json", &r.meta)
				e := loadEngine(sub, seed)
				r.parity = e.parity(sub + "/" + seed + ".parity.json")
				for key, rows := range panels {
					out := make([]prediction, len(rows))
					for i, p := range rows {
						out[i].Frame, out[i].Preview = e.predict(p.Text)
					}
					r.predictions[key] = out
				}
				fmt.Println("Scored", r.model)
			}
		}
	}
	close(jobs)
	var pool sync.WaitGroup
	for range 3 {
		pool.Go(func() {
			for job := range jobs {
				job()
			}
		})
	}
	pool.Wait()

	training := map[string]json.RawMessage{}
	checks := map[string]int{}
	for _, r := range runs {
		training[r.model] = r.meta
		checks[r.model] = r.parity
	}
	datasets := map[string]any{}
	for key, rows := range panels {
		details := make([]audit, len(rows))
		for i, row := range rows {
			details[i] = audit{row.Text, map[string]prediction{}}
		}
		metrics := map[string]experienceMetrics{}
		for _, r := range runs {
			metrics[r.model] = addExperience(rows, details, r.model, r.predictions[key])
		}
		pairs := map[string]experiencePair{}
		for _, seed := range fits {
			for i, arm := range curricula {
				for _, ref := range curricula[:i] {
					pairs[arm+"_vs_"+ref+"_"+seed] = experiencePairs(details, arm+"_"+seed, ref+"_"+seed)
				}
			}
		}
		path := filepath.Join(root, key+"-predictions.json")
		save(path, details)
		result := map[string]any{"sha256": digest(paths[key]), "models": metrics, "paired_exact": pairs, "predictions_sha256": digest(path)}
		if rate, ok := rates[key]; ok {
			result["wer"] = rate
		}
		datasets[key] = result
	}
	save(filepath.Join(root, "report.json"), map[string]any{"datasets": datasets, "training": training, "data": data, "cuda_go_checks": checks})
}
