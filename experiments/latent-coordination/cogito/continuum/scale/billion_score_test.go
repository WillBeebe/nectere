package main

import (
	"os"
	"slices"
	"testing"
)

// Keep synthetic fixtures independent of both the real test panels and any
// downloaded weights. The four panels intentionally have different lengths.
func billionFixture(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	must(os.Mkdir("billion", 0755))
	save("billion/vocab.json", vocab{"where": 2, "is": 3, "cup": 4, "cap": 5, "helmet": 6, "maybe": 7})
	files := map[string]string{
		"heldout": `{"text":"where is cup","op":"where","subject":"cup","group":"simple"}`,
		"asr":     `{"text":"where is cap","op":"where","subject":"cup","group":"simple","original":"where is cup"}`,
		"kokoro":  `{"text":"where is cup","op":"where","subject":"cup","group":"simple","original":"where is cup"}`,
		"billion/fresh": `{"text":"where is helmet","op":"where","subject":"helmet","group":"new"}
{"text":"maybe","op":"unknown","group":"reject"}`,
	}
	refs := map[string]billionPanel{}
	for key, line := range files {
		file := key + ".jsonl"
		must(os.WriteFile(file, []byte(line+"\n"), 0644))
		if key == "billion/fresh" {
			continue
		}
		counts := &totals{N: 1, Known: 1, Intent: 1, Exact: 1, KnownExact: 1}
		if key == "asr" {
			counts.Exact, counts.KnownExact = 0, 0
		}
		metrics := billionMetrics{map[string]*totals{"all": counts}}
		refs[key] = billionPanel{digest(file), map[string]billionMetrics{"small": metrics, "large": metrics}, nil}
	}
	save("results.json", map[string]any{"data": map[string]any{"operations": operations, "vocab_sha256": digest("billion/vocab.json")}, "datasets": refs})
	save("billion/inputs.json", [][]int{{2, 3, 4}, {2, 3, 5}, {2, 3, 4}, {2, 3, 6}, {7}})
	reply := func(name string, tags ...int) gpuReply {
		op := slices.Index(operations, name)
		confidence := 0.999
		return gpuReply{&op, tags, &confidence}
	}
	where := reply("where", 0, 0, 1)
	abstain := reply("unknown", 0, 0, 0)
	unknown := reply("unknown", 0)
	save("billion/gpu.json", map[string][]gpuReply{
		"small":   {where, where, where, abstain, unknown},
		"large":   {where, where, abstain, where, unknown},
		"billion": {where, abstain, where, where, reply("forget", 1)},
	})
}

func TestScoreBillion(t *testing.T) {
	billionFixture(t)
	scoreBillion("billion")
	var report struct {
		Datasets   map[string]billionPanel
		Regression replayCheck
	}
	read("billion/comparison.json", &report)
	fresh := report.Datasets["fresh"]
	if len(report.Datasets) != 4 || fresh.SHA != digest("billion/fresh.jsonl") || len(fresh.Models) != 4 {
		t.Fatal("incomplete dataset or model list")
	}
	counts := fresh.Models["billion"].Groups
	if counts["all"].N != 2 || counts["new"].KnownExact != 1 || counts["reject"].Unsafe != 1 {
		t.Fatalf("bad totals %+v", counts["all"])
	}
	pair := fresh.Pairs["vs_small"]
	if pair.Better != 1 || pair.Worse != 1 || pair.Answerable.Better != 1 || pair.Answerable.Worse != 0 {
		t.Fatalf("paired disagreement counts %+v", pair)
	}
	check := report.Regression
	if check.Checked != 6 || len(check.Differences) != 3 {
		t.Fatalf("bad regression counts %+v", check)
	}
	for _, d := range check.Differences {
		if d.Dataset != "kokoro" || d.Model != "large" || d.Frozen != 1 || d.GPU != 0 {
			t.Fatalf("unexpected regression %+v", d)
		}
	}
	var rows []audit
	read("billion/billion-asr-predictions.json", &rows)
	p := rows[0].Results["small"]
	if p.Frame.Subject != "cap" || p.Correct {
		t.Fatalf("ASR must copy the actual input, but compare to the reference label: %+v", p)
	}
}

func TestScoreBillionRejectsMisalignment(t *testing.T) {
	for _, kind := range []string{"vocab", "ids", "extra", "count", "op", "tag", "length", "confidence"} {
		t.Run(kind, func(t *testing.T) {
			billionFixture(t)
			var inputs [][]int
			var gpu map[string][]gpuReply
			read("billion/inputs.json", &inputs)
			read("billion/gpu.json", &gpu)
			bad := &gpu["billion"][2]
			switch kind {
			case "vocab":
				save("billion/vocab.json", vocab{"changed": 9})
			case "ids":
				inputs[1], inputs[2] = inputs[2], inputs[1]
			case "extra":
				inputs = append(inputs, []int{7})
				for name, rows := range gpu {
					gpu[name] = append(rows, rows[4])
				}
			case "count":
				gpu["small"] = gpu["small"][:4]
			case "op":
				*bad.Op = len(operations)
			case "tag":
				bad.Tags[0] = 5
			case "length":
				bad.Tags = bad.Tags[:2]
			case "confidence":
				bad.Confidence = nil
			}
			save("billion/inputs.json", inputs)
			save("billion/gpu.json", gpu)
			defer func() {
				if recover() == nil {
					t.Fatal("accepted mismatched GPU replay")
				}
				if _, err := os.Stat("billion/comparison.json"); !os.IsNotExist(err) {
					t.Fatal("published an invalid report")
				}
			}()
			scoreBillion("billion")
		})
	}
}
