package main

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
)

// The GPU sees token IDs only. Labels, copied text and preview decisions stay
// local and use the same decoder and scoring rules as the native replay.
type gpuReply struct {
	Op         *int     `json:"op"`
	Tags       []int    `json:"tags"`
	Confidence *float64 `json:"confidence"`
}

func (r gpuReply) prediction(words []string, model string, index int) prediction {
	if r.Op == nil || *r.Op < 0 || *r.Op >= len(operations) || r.Confidence == nil || !(*r.Confidence >= 0 && *r.Confidence <= 1) ||
		len(r.Tags) != len(words) || slices.ContainsFunc(r.Tags, func(t int) bool { return t < 0 || t > 4 }) {
		panic(fmt.Sprintf("%s: invalid GPU output at input %d", model, index))
	}
	f, ok := decode(words, *r.Op, r.Tags, *r.Confidence)
	return prediction{Frame: f, Preview: ok}
}

type exactOutcomes struct {
	Both    int `json:"both"`
	Better  int `json:"only_billion"`
	Worse   int `json:"only_other"`
	Neither int `json:"neither"`
}

func (o *exactOutcomes) add(a, b bool) {
	switch {
	case a && b:
		o.Both++
	case a:
		o.Better++
	case b:
		o.Worse++
	default:
		o.Neither++
	}
}

type billionPair struct {
	exactOutcomes
	Answerable exactOutcomes `json:"answerable"`
}

type billionMetrics struct {
	Groups map[string]*totals `json:"groups"`
}

type billionPanel struct {
	SHA    string                    `json:"sha256"`
	Models map[string]billionMetrics `json:"models"`
	Pairs  map[string]*billionPair   `json:"paired_exact"`
}

func (panel *billionPanel) add(p probe, row audit) {
	for name, result := range row.Results {
		model := panel.Models[name]
		if model.Groups == nil {
			model.Groups = map[string]*totals{}
			panel.Models[name] = model
		}
		for _, g := range []string{"all", p.Group} {
			if model.Groups[g] == nil {
				model.Groups[g] = &totals{}
			}
			model.Groups[g].add(p, result.Frame, result.Preview)
		}
		if name == "billion" {
			continue
		}
		key := "vs_" + name
		if panel.Pairs[key] == nil {
			panel.Pairs[key] = &billionPair{}
		}
		pair := panel.Pairs[key]
		right := row.Results["billion"].Correct
		pair.add(right, result.Correct)
		if p.Op != "unknown" {
			pair.Answerable.add(right, result.Correct)
		}
	}
}

type replayDifference struct {
	Dataset string `json:"dataset"`
	Model   string `json:"model"`
	Metric  string `json:"metric"`
	Frozen  int    `json:"frozen"`
	GPU     int    `json:"gpu"`
}

type replayCheck struct {
	Checked     int                `json:"checked_model_panels"`
	Differences []replayDifference `json:"differences"`
}

// A changed input artifact invalidates the comparison. Small numerical
// differences in CUDA predictions belong in the report, not a hard failure.
func (c *replayCheck) check(name string, frozen, current billionPanel) {
	for _, m := range []string{"small", "large"} {
		a, b := frozen.Models[m].Groups["all"], current.Models[m].Groups["all"]
		if a == nil || b == nil || a.N != b.N || a.Known != b.Known {
			panic("missing or incompatible reference counts for " + name + " " + m)
		}
		c.Checked++
		for _, metric := range []struct {
			name     string
			old, now int
		}{
			{"intent", a.Intent, b.Intent},
			{"exact", a.Exact, b.Exact},
			{"answerable_exact", a.KnownExact, b.KnownExact},
			{"state_change_on_unknown", a.Unsafe, b.Unsafe},
			{"preview_state_change_on_unknown", a.PreviewUnsafe, b.PreviewUnsafe},
		} {
			if metric.old != metric.now {
				c.Differences = append(c.Differences, replayDifference{name, m, metric.name, metric.old, metric.now})
			}
		}
	}
}

func scoreBillion(dir string) {
	var frozen struct {
		Data struct {
			VocabSHA string   `json:"vocab_sha256"`
			Ops      []string `json:"operations"`
		}
		Datasets map[string]billionPanel
	}
	read("results.json", &frozen)
	path := func(name string) string { return filepath.Join(dir, name+".json") }
	if digest(path("vocab")) != frozen.Data.VocabSHA || !slices.Equal(frozen.Data.Ops, operations) {
		panic("incompatible frozen vocabulary or operation order")
	}
	var v vocab
	var inputs [][]int
	var gpu map[string][]gpuReply
	read(path("vocab"), &v)
	read(path("inputs"), &inputs)
	read(path("gpu"), &gpu)
	names := []string{"small", "large", "billion"}
	for _, name := range names {
		if len(gpu[name]) != len(inputs) {
			panic("GPU row count mismatch for " + name)
		}
	}
	datasets := map[string]billionPanel{}
	regression := replayCheck{Differences: []replayDifference{}}
	details := map[string][]audit{}
	index := 0
	for _, file := range []string{"heldout.jsonl", "asr.jsonl", "kokoro.jsonl", "billion/fresh.jsonl"} {
		key := strings.TrimSuffix(filepath.Base(file), ".jsonl")
		panel := billionPanel{digest(file), map[string]billionMetrics{}, map[string]*billionPair{}}
		if key != "fresh" && frozen.Datasets[key].SHA != panel.SHA {
			panic("frozen panel changed: " + file)
		}
		rows := probes(file)
		if len(rows) == 0 || index+len(rows) > len(inputs) {
			panic("missing rows in " + file + " or GPU inputs")
		}
		for i, p := range rows {
			words := tokens(p.Text)
			if p.Group == "all" || len(words) == 0 || len(words) > maxWords || !slices.Equal(inputs[index], v.ids(words)) {
				panic(fmt.Sprintf("%s row %d: invalid group or GPU input mismatch at input %d", file, i+1, index))
			}
			f, ok := (engine{}).predict(p.Text)
			row := audit{p.Text, map[string]prediction{"baseline": {f, exact(f, p), ok}}}
			for _, name := range names {
				pred := gpu[name][index].prediction(words, name, index)
				pred.Correct = exact(pred.Frame, p)
				row.Results[name] = pred
			}
			panel.add(p, row)
			details[key] = append(details[key], row)
			index++
		}
		if key != "fresh" {
			regression.check(key, frozen.Datasets[key], panel)
		}
		datasets[key] = panel
	}
	if index != len(inputs) {
		panic("extra GPU input rows")
	}
	for key, rows := range details {
		save(path("billion-"+key+"-predictions"), rows)
	}
	save(path("comparison"), map[string]any{
		"datasets": datasets, "regression": regression,
		"inputs_sha256": digest(path("inputs")), "gpu_sha256": digest(path("gpu")), "vocab_sha256": frozen.Data.VocabSHA, "reference_sha256": digest("results.json"),
	})
}
