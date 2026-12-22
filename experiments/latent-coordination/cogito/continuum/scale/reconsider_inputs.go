package main

import (
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/corpus"
)

const reviewFit = 6144
const reviewRows = 8192
const reviewSeed = 731
const reviewPanel = "reconsider/"

var reviewKinds = strings.Fields("adapter camera radio badge pen compass")

// The vocabulary here is an authorized list of searchable item kinds.
// Candidate enumeration never reads the underlying locations.
func reviewCorpus() (samples []probe, kinds []string) {
	names := map[string]bool{}
	for _, e := range corpus.Reconsider(reviewSeed, reviewRows) {
		samples = append(samples, probe{Example: e, Group: "training"})
		if len(samples) <= reviewFit && e.Subject != "" && !names[e.Subject] {
			names[e.Subject] = true
			kinds = append(kinds, e.Subject)
		}
	}
	slices.Sort(kinds)
	for _, name := range reviewKinds {
		if names[name] {
			panic("item overlap")
		}
	}
	return
}

func reviewQuestions() ([]probe, []string) {
	samples, names := reviewCorpus()
	rows := []probe{}
	// Keep the archived parity probes first and aligned to batches of 64.
	for _, path := range []string{"heldout.jsonl", "asr.jsonl", "kokoro.jsonl", "billion/fresh.jsonl"} {
		rows = append(rows, probes(path)...)
	}
	if len(rows) != 504 {
		panic("parity size")
	}
	rows = append(rows, samples...)
	for _, path := range []string{"experience/routes.jsonl", "experience/routes_kokoro.jsonl", reviewPanel + "challenge.jsonl", reviewPanel + "challenge_kokoro.jsonl"} {
		rows = append(rows, probes(path)...)
	}
	all := append(slices.Clone(names), reviewKinds...)
	for _, word := range all {
		rows = append(rows, probe{Example: corpus.Example{Text: "where is the " + word + " right now"}, Group: "retry"})
	}
	return rows, names
}

func reviewIDs() [][]int {
	var dict vocab
	const path = "billion/replay/vocab.json"
	if digest(path) != "26cf08dc6f3a4b65d4b62a52b6e6d69f22690717a2dc807a53c51ff5bd62cee2" {
		panic("changed vocabulary")
	}
	read(path, &dict)
	rows, _ := reviewQuestions()
	out := make([][]int, len(rows))
	for i, p := range rows {
		w := tokens(p.Text)
		if len(w) == 0 || len(w) > maxWords {
			panic("invalid length")
		}
		out[i] = dict.ids(w)
	}
	return out
}

func reviewPrepare(dir string) {
	must(os.MkdirAll(dir, 0700))
	ids := reviewIDs()
	save(dir+"/inputs.json", ids)
	fmt.Println("unlabeled inputs", len(ids), digest(dir+"/inputs.json"))
}
