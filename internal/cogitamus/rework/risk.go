// Package rework estimates the chance that a Go patch will require a
// second submission. Inputs must be available before the initial claim.
package rework

import (
	"math"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework/internal/reworkf5"
)

const Prefix = "Repair this Go snippet. "

type Features [9]float64
type Model struct {
	Weights   Features
	Samples   int
	Revisions int
}

func Extract(purpose string) Features {
	s := strings.ToLower(purpose)
	vec := reworkf5.ExtractV1Features(
		int64(len(purpose)),
		capValidUTF8(s, 32768),
		int64(strings.Count(s, "if ")+strings.Count(s, "case ")),
		int64(strings.Count(s, "&&")+strings.Count(s, "||")),
	)
	var f Features
	copy(f[:], vec)
	return f
}

func (m Model) Probability(x Features) float64 {
	return sigmoid(reworkf5.DotF64Seq(m.Weights[:], x[:]))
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
