package main

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"reflect"
	"testing"
)

// All operation and span predictions replay in Go without weights or CUDA.
// Rebuild the token-ID stream in panel order to verify the digest independently.
func TestBillionEvidence(t *testing.T) {
	var study scalingStudy
	read("billion/results.json", &study)
	var v vocab
	const dict = "billion/replay/vocab.json"
	read(dict, &v)
	var ids [][]int
	for _, name := range []string{"heldout.jsonl", "asr.jsonl", "kokoro.jsonl", "billion/fresh.jsonl"} {
		for _, p := range probes(name) {
			ids = append(ids, v.ids(tokens(p.Text)))
		}
	}
	if len(ids) != 504 {
		t.Fatal(len(ids))
	}
	tmp := t.TempDir()
	b, err := os.ReadFile(dict)
	must(err)
	must(os.WriteFile(tmp+"/vocab.json", b, 0600))
	save(tmp+"/inputs.json", ids)
	copyLimits(tmp)
	compareJSON(t, tmp+"/limits.json", study.Limits)
	for _, label := range replays {
		t.Run(label, func(t *testing.T) {
			f, err := os.Open("billion/replay/" + label + ".json.gz")
			must(err)
			defer f.Close()
			zr, err := gzip.NewReader(f)
			must(err)
			defer zr.Close()
			raw, err := io.ReadAll(io.LimitReader(zr, 1<<20))
			must(err)
			must(os.WriteFile(tmp+"/gpu.json", raw, 0600))
			scoreBillion(tmp)
			run := study.Runs[label]
			compareJSON(t, tmp+"/comparison.json", run.Scores)
			var info struct {
				Inputs string `json:"inputs_sha256"`
				GPU    string `json:"gpu_sha256"`
			}
			must(json.Unmarshal(run.Inference, &info))
			if digest(tmp+"/gpu.json") != info.GPU || digest(tmp+"/inputs.json") != info.Inputs {
				t.Fatal("GPU replay input or response changed")
			}
		})
	}
}

func compareJSON(t *testing.T, path string, want json.RawMessage) {
	t.Helper()
	var a, b any
	read(path, &a)
	must(json.Unmarshal(want, &b))
	if !reflect.DeepEqual(a, b) {
		t.Fatal("changed replay", path)
	}
}
