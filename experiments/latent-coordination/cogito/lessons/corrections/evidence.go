package main

import (
	_ "embed"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync"
	"unicode"
)

//go:embed evidence.tsv
var evidenceExamples string

// A small TF-IDF classifier recognizes evidence needs in unfamiliar wording.
// The public corpus teaches relevance only. A class has no effect without
// repeated independent examples from the current workspace and constraints.
type evidenceIndex struct {
	labels  []string
	weights map[string][]float64
}

func evidenceFeatures(text string) []string {
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) })
	var features []string
	for _, word := range words {
		if len(word) < 3 {
			continue
		}
		features = append(features, word)
		if len(word) >= 5 {
			for i := 0; i <= len(word)-4; i++ {
				features = append(features, "#"+word[i:i+4])
			}
		}
	}
	slices.Sort(features)
	return slices.Compact(features)
}

var evidenceModel = sync.OnceValue(func() *evidenceIndex {
	lines := strings.Split(strings.TrimSpace(evidenceExamples), "\n")
	model := &evidenceIndex{weights: map[string][]float64{}}
	freq := map[string]int{}
	for _, line := range lines {
		label, _, _ := strings.Cut(line, "\t")
		if !slices.Contains(model.labels, label) {
			model.labels = append(model.labels, label)
		}
	}
	for _, line := range lines {
		label, text, _ := strings.Cut(line, "\t")
		id := slices.Index(model.labels, label)
		for _, k := range evidenceFeatures(text) {
			freq[k]++
			if model.weights[k] == nil {
				model.weights[k] = make([]float64, len(model.labels))
			}
			model.weights[k][id]++
		}
	}
	keys := make([]string, 0, len(freq))
	for k := range freq {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	norms := make([]float64, len(model.labels))
	idfs := map[string]float64{}
	for _, k := range keys {
		idf := math.Log(float64(len(lines)+1) / float64(freq[k]+1))
		if strings.HasPrefix(k, "#") {
			idf *= 0.48
		}
		idfs[k] = idf
		v := model.weights[k]
		for i, x := range v {
			v[i] = math.Log1p(x) * idf
			norms[i] += v[i] * v[i]
		}
	}
	for _, k := range keys {
		idf := idfs[k]
		for i := range model.labels {
			model.weights[k][i] *= idf / math.Sqrt(norms[i])
		}
	}
	return model
})

func evidenceClass(goal string) string {
	model := evidenceModel()
	scores := make([]float64, len(model.labels))
	for _, k := range evidenceFeatures(goal) {
		for i, w := range model.weights[k] {
			scores[i] += w
		}
	}
	best := slices.Max(scores)
	i := slices.Index(scores, best)
	scores[i] = 0
	if best < 1.7 || best < 1.35*slices.Max(scores) || model.labels[i] == "none" {
		return ""
	}
	return model.labels[i]
}

// Quantities and temporal references are common in measurement requests.
// Protect explicit ordering, scope reductions and negation separately.
var restrictedRequest = regexp.MustCompile(`(?i)\b(no|not|never|without|except|avoid|exclude|only|instead|remove|disable|stop|then|first|last|already|retain|keep|skip|omit|undo|reverse|don't|must|limit|exactly|just|solely|rather than|hold off|change of plan)\b|[;\n]`)

// This candidate is evaluated offline only. The signed planner always
// keeps the original graph when the learned edit has a different context.
func proposedEvidence(goal string, n int, allowed map[string]bool) string {
	if len(strings.Fields(goal)) < 6 || n >= 12 || n < 2 || restrictedRequest.MatchString(goal) {
		return "none"
	}
	if label := evidenceClass(goal); allowed[label] {
		return label
	}
	return "none"
}
