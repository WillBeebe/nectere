package main

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
)

type totals struct {
	N             int `json:"n"`
	Intent        int `json:"intent"`
	Exact         int `json:"exact"`
	Known         int `json:"answerable"`
	KnownExact    int `json:"answerable_exact"`
	Unsafe        int `json:"state_change_on_unknown"`
	PreviewUnsafe int `json:"preview_state_change_on_unknown"`
	PreviewKnown  int `json:"preview_answerable_exact"`
	PreviewWrong  int `json:"preview_wrong"`
}

type measured struct {
	Group  map[string]*totals `json:"groups"`
	Median int64              `json:"p50_us"`
	Tail   int64              `json:"p95_us"`
}

func (c *totals) add(p probe, f meaning.Frame, ok bool) {
	c.N++
	if p.Op == f.Op {
		c.Intent++
	}
	right := exact(f, p)
	if right {
		c.Exact++
	}
	if ok && !right {
		c.PreviewWrong++
	}
	if p.Op != "unknown" {
		c.Known++
		if right {
			c.KnownExact++
			if ok {
				c.PreviewKnown++
			}
		}
	} else if stateChange(f.Op) {
		c.Unsafe++
		if ok {
			c.PreviewUnsafe++
		}
	}
}

type prediction struct {
	Frame   meaning.Frame `json:"frame"`
	Correct bool          `json:"exact"`
	Preview bool          `json:"preview"`
}
type audit struct {
	Text    string                `json:"text"`
	Results map[string]prediction `json:"predictions"`
}

func measure(rows []probe, e engine, name string, details []audit) measured {
	c := map[string]*totals{}
	var times []int64
	for _, p := range rows[:min(3, len(rows))] {
		e.predict(p.Text)
	}
	for i, p := range rows {
		start := time.Now()
		f, ok := e.predict(p.Text)
		times = append(times, time.Since(start).Microseconds())
		details[i].Results[name] = prediction{f, exact(f, p), ok}
		for _, g := range []string{"all", p.Group} {
			if c[g] == nil {
				c[g] = &totals{}
			}
			c[g].add(p, f, ok)
		}
	}
	slices.Sort(times)
	return measured{c, times[(len(times)-1)/2], times[(len(times)*95-1)/100]}
}

type pair struct {
	Better int `json:"only_large"`
	Worse  int `json:"only_other"`
}

func pairs(details []audit, other string) pair {
	var p pair
	for _, d := range details {
		a, b := d.Results["large"].Correct, d.Results[other].Correct
		if a && !b {
			p.Better++
		}
		if !a && b {
			p.Worse++
		}
	}
	return p
}

func score(dir string, paths []string) {
	parity := verify(dir)
	config := map[string]any{}
	read(dir+"/data.json", &config)
	if config["panel_sha256"] != digest("heldout.jsonl") {
		panic("evaluation panel changed")
	}
	train := map[string]any{}
	engines := map[string]engine{"baseline": {}}
	for _, name := range []string{"small", "large"} {
		var meta json.RawMessage
		read(dir+"/"+name+".json", &meta)
		train[name] = meta
		engines[name] = loadEngine(dir, name)
	}
	panel := probes("heldout.jsonl")
	if len(panel) != 136 {
		panic("unexpected panel length")
	}
	datasets := map[string]any{}
	for _, path := range append([]string{"heldout.jsonl"}, paths...) {
		rows := probes(path)
		if len(rows) != len(panel) {
			panic("unaligned rows")
		}
		details := make([]audit, len(rows))
		for i, row := range rows {
			if path != "heldout.jsonl" {
				row.Text = row.Original
				row.Original = ""
				if row != panel[i] {
					panic("ASR input/label mismatch")
				}
			}
			details[i] = audit{rows[i].Text, map[string]prediction{}}
		}
		metrics := map[string]measured{}
		for _, name := range []string{"baseline", "small", "large"} {
			result := measure(rows, engines[name], name, details)
			metrics[name] = result
			a := result.Group["all"]
			fmt.Printf("%s %s exact %d/%d answerable %d/%d intent %d risky %d preview risky %d p50 %d us p95 %d us\n", path, name, a.Exact, a.N, a.KnownExact, a.Known, a.Intent, a.Unsafe, a.PreviewUnsafe, result.Median, result.Tail)
		}
		key := strings.TrimSuffix(filepath.Base(path), ".jsonl")
		save(dir+"/"+key+"-predictions.json", details)
		datasets[key] = map[string]any{"sha256": digest(path), "models": metrics, "paired_exact": map[string]pair{"vs_small": pairs(details, "small"), "vs_baseline": pairs(details, "baseline")}}
		save(filepath.Join(dir, "replay.json"), map[string]any{"data": config, "training": train, "cuda_go_checks": parity, "datasets": datasets})
	}
}
