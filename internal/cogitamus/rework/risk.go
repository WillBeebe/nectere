// Package rework estimates the chance that a Go patch will require a
// second submission. Inputs must be available before the initial claim.
package rework

import (
	"math"
	"strings"
)

const Prefix = "Repair this Go snippet. "

type Features [9]float64
type Model struct {
	Weights   Features
	Samples   int
	Revisions int
}

func Extract(purpose string) Features {
	var f Features
	f[0] = 1
	s := strings.ToLower(purpose)
	f[1] = math.Min(1, float64(len(purpose))/1400)
	f[2] = math.Min(1, float64(strings.Count(s, "if ")+strings.Count(s, "case "))/5)
	f[3] = math.Min(1, float64(strings.Count(s, "&&")+strings.Count(s, "||"))/3)
	for i, words := range [][]string{
		{"parse", "url.", "path.", "filepath.", "split", "separator", "delimit", "header"},
		{"trim", "lower", "upper", "case-insensitive", "normaliz", "equalfold"},
		{"strings.", "byte", "rune", "unicode"},
		{"for ", "range ", "append(", "map["},
		{"empty", "blank", "nil", "zero", "invalid", "missing", "ignore"},
	} {
		for _, word := range words {
			if strings.Contains(s, word) {
				f[i+4] = 1
				break
			}
		}
	}
	return f
}

func (m Model) Probability(x Features) float64 {
	var sum float64
	for i, w := range m.Weights {
		sum += w * x[i]
	}
	return 1 / (1 + math.Exp(-sum))
}

// Score returns basis points and the Fari decision. A malformed input
// cannot opt an unrelated task into the experiment.
func (m Model) Score(purpose string) (int, bool) {
	if m.Samples == 0 || !strings.HasPrefix(purpose, Prefix) || len(purpose) > 16384 {
		return 0, false
	}
	bps := int(math.Round(10000 * m.Probability(Extract(purpose))))
	label, err := Gate(GateInput{Risk: uint64(bps)})
	return bps, err == nil && label == "check"
}
