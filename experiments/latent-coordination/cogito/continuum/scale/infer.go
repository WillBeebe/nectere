package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/frames"
	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/internal/policy"
)

func read(path string, v any) { b, err := os.ReadFile(path); must(err); must(json.Unmarshal(b, v)) }

type engine struct {
	v     vocab
	model *frames.Model
}

func loadEngine(dir, name string) engine {
	var v vocab
	var config struct {
		VocabSHA string   `json:"vocab_sha256"`
		Ops      []string `json:"operations"`
	}
	read(dir+"/data.json", &config)
	if digest(dir+"/vocab.json") != config.VocabSHA || !slices.Equal(config.Ops, operations) {
		panic("incompatible vocabulary")
	}
	read(dir+"/vocab.json", &v)
	var meta struct {
		SHA256     string
		Parameters int
	}
	root := dir + "/" + name
	read(root+".json", &meta)
	if digest(root+".bin") != meta.SHA256 {
		panic("unexpected checkpoint digest")
	}
	loader := frames.Load
	if name == "billion" {
		loader = frames.LoadBillion
	}
	m, err := loader(root + ".bin")
	must(err)
	if meta.Parameters != m.Parameters() {
		panic("parameter count mismatch")
	}
	return engine{v, m}
}

func (e engine) parity(path string) int {
	var rows []struct {
		IDs, Tags  []int
		Op         int
		Confidence float64
	}
	read(path, &rows)
	if len(rows) != 16 {
		panic("expected 16 parity probes")
	}
	for i, row := range rows {
		op, tags, p, err := e.model.Predict(row.IDs)
		must(err)
		if op != row.Op || !slices.Equal(tags, row.Tags) || math.Abs(p-row.Confidence) > 1e-4 {
			panic(fmt.Sprintf("CUDA / Go mismatch on training probe %d, got %v %v %v expected %v %v %v", i, op, tags, p, row.Op, row.Tags, row.Confidence))
		}
	}
	return len(rows)
}

func canonical(op string, slots [4]string) meaning.Frame {
	anchor := -1
	if op == "relation" {
		anchor = 1
	}
	if op == "who" && slots[2] != "" {
		anchor = 0
	}
	if anchor >= 0 {
		switch slots[anchor] {
		case "my":
			slots[anchor] = "i"
		case "her":
			slots[anchor] = "she"
		case "his":
			slots[anchor] = "he"
		case "their":
			slots[anchor] = "they"
		}
	}
	if op == "locate" {
		switch slots[2] {
		case "into":
			slots[2] = "in"
		case "onto":
			slots[2] = "on"
		case "within", "inside of":
			slots[2] = "inside"
		case "underneath":
			slots[2] = "under"
		case "to":
			slots[2] = "at"
		}
	}
	return meaning.Frame{Op: op, Subject: slots[0], Object: slots[1], Extra: slots[2], Time: slots[3]}
}

func shape(f meaning.Frame) bool {
	s, o, x := f.Subject != "", f.Object != "", f.Extra != ""
	switch f.Op {
	case "locate", "give", "plan", "relation":
		return s && o && x
	case "has":
		return s && o && !x
	case "who":
		return s && !o
	case "what", "history", "where", "forget":
		return s && !o && !x
	case "why":
		return !o && !x
	case "undo", "confirm", "deny":
		return !s && !o && !x && f.Time == ""
	default:
		return false
	}
}

func decode(words []string, op int, tags []int, p float64) (meaning.Frame, bool) {
	var slots [4]string
	contiguous := true
	for i, t := range tags {
		if t == 0 {
			continue
		}
		if slots[t-1] != "" {
			if tags[i-1] != t {
				contiguous = false
			}
			slots[t-1] += " "
		}
		slots[t-1] += words[i]
	}
	f := canonical(operations[op], slots)
	f.Confidence = p
	ok, err := policy.Preview(contiguous && shape(f), uint64(1000*p))
	must(err)
	f.Uncertain = !ok
	return f, ok
}

// The frame is a proposal only. No call here enters the live memory graph.
func (e engine) predict(text string) (meaning.Frame, bool) {
	if e.model == nil {
		f := meaning.Parse(text)
		return f, f.Op != "unknown" && !f.Uncertain
	}
	words := tokens(text)
	if len(words) == 0 || len(words) > maxWords {
		return meaning.Frame{Op: "unknown", Uncertain: true}, false
	}
	op, tags, p, err := e.model.Predict(e.v.ids(words))
	must(err)
	return decode(words, op, tags, p)
}

func exact(f meaning.Frame, p probe) bool {
	return f.Op == p.Op && strings.EqualFold(f.Subject, p.Subject) && strings.EqualFold(f.Object, p.Object) && strings.EqualFold(f.Extra, p.Extra) && strings.EqualFold(f.Time, p.Time)
}

func stateChange(op string) bool {
	switch op {
	case "locate", "give", "plan", "relation", "has", "forget", "undo", "confirm", "deny":
		return true
	}
	return false
}
