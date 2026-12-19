package main

import (
	"encoding/json"
	"fmt"
	"path/filepath"
)

var replays = []string{"8342", "8343", "8344", "bf16"}

type runReport struct {
	Training  map[string]json.RawMessage `json:"training,omitempty"`
	Inference json.RawMessage            `json:"inference"`
	Scores    json.RawMessage            `json:"scores"`
}

type scalingStudy struct {
	Data   json.RawMessage      `json:"training_data"`
	Local  json.RawMessage      `json:"local"`
	Limits json.RawMessage      `json:"copy_limits"`
	Runs   map[string]runReport `json:"runs"`
}

func billionReport(dir string) {
	var study scalingStudy
	read(filepath.Join(dir, "data.json"), &study.Data)
	read(filepath.Join(dir, "local.json"), &study.Local)
	read(filepath.Join(dir, "limits.json"), &study.Limits)
	study.Runs = map[string]runReport{}
	for _, label := range replays {
		root := dir
		if label != "8342" {
			root = filepath.Join(dir, label)
		}
		run := runReport{Training: map[string]json.RawMessage{}}
		var perf struct {
			Inputs string `json:"inputs_sha256"`
			GPU    string `json:"gpu_sha256"`
			Models map[string]struct{ SHA256 string }
		}
		read(filepath.Join(root, "timing.json"), &run.Inference)
		must(json.Unmarshal(run.Inference, &perf))
		if perf.Inputs != digest(filepath.Join(dir, "inputs.json")) || perf.GPU != digest(filepath.Join(root, "gpu.json")) {
			panic("inference digest mismatch")
		}
		for _, size := range []string{"large", "billion"} {
			meta := root
			if label == "bf16" {
				meta = dir
			}
			var raw json.RawMessage
			read(filepath.Join(meta, size+".json"), &raw)
			var cfg struct {
				Seed              int
				SHA256            string
				Parameters, Steps int
			}
			must(json.Unmarshal(raw, &cfg))
			n := 20227604
			if size == "billion" {
				n = 1000379924
			}
			if cfg.Parameters != n || cfg.Steps != 1024 || cfg.SHA256 != perf.Models[size].SHA256 || (label != "bf16" && fmt.Sprint(cfg.Seed) != label) {
				panic("unexpected training metadata")
			}
			if label != "bf16" {
				run.Training[size] = raw
			}
		}
		if label == "8342" || label == "bf16" {
			var cfg struct{ SHA256 string }
			read(filepath.Join(dir, "small.json"), &cfg)
			if cfg.SHA256 != perf.Models["small"].SHA256 {
				panic("small model changed")
			}
		}
		scoreBillion(root)
		read(filepath.Join(root, "comparison.json"), &run.Scores)
		study.Runs[label] = run
	}
	save(filepath.Join(dir, "study.json"), study)
}
