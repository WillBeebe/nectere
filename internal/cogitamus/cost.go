package cogitamus

import (
	_ "embed"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/planf5"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Authored cost examples only. Train once on first use. Never learn from
// incoming tasks, forecast labels, or the held-out cases in cost_test.go.
//
//go:embed cost.tsv
var costExamples string

var costVocabulary = nex.Hash([2]string{
	"nectere/cogitamus/cost/v1: sorted unique word IDs -> (trivial|standard|complex|critical, confidence65535)",
	costExamples,
})

// CostModelID binds the active in-process cost-tier specialist version and weights.
func CostModelID() string { return CostV2ModelID() }

// LegacyCostModelID binds the v1 Naive Bayes lexical cost model and its table.
func LegacyCostModelID() string { return "cogitamus-cost-nb-v1-" + costVocabulary[:16] }

// CostMinConfidence is a conservative routing threshold, not a success probability.
const CostMinConfidence = .6

const maxCostWords = 80

type costModel struct {
	ids     map[string]uint16
	weights [][4]float64
}

func costWords(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) })
}

// Fit a smoothed multinomial naive Bayes model on binary term frequencies.
// Class priors are equal. Repeating words cannot multiply their influence.
func fitCost(examples string) (*costModel, error) {
	counts := make(map[string][4]int)
	var totals [4]int
	for line := range strings.SplitSeq(strings.TrimSpace(examples), "\n") {
		label, text, ok := strings.Cut(line, "\t")
		k := int(planf5.CostNbLabelIndex(fitRoutingUTF8(label, 32)))
		words := costWords(text)
		if !ok || k < 0 || len(words) == 0 {
			return nil, errors.New("cogitamus: invalid cost lesson")
		}
		slices.Sort(words)
		for _, w := range slices.Compact(words) {
			if len(w) <= 64 && planf5.CostNbStopWord(w) {
				continue
			}
			row := counts[w]
			row[k]++
			counts[w] = row
			totals[k]++
		}
	}
	if slices.Min(totals[:]) == 0 || len(counts) > 65535 {
		return nil, errors.New("cogitamus: invalid cost vocabulary")
	}
	words := make([]string, 0, len(counts))
	for w := range counts {
		words = append(words, w)
	}
	slices.Sort(words)
	m := &costModel{ids: make(map[string]uint16, len(words)), weights: make([][4]float64, len(words))}
	for i, w := range words {
		m.ids[w] = uint16(i + 1)
		for k, n := range counts[w] {
			m.weights[i][k] = math.Log((float64(n) + .5) / (float64(totals[k]) + .5*float64(len(words))))
		}
	}
	return m, nil
}

var costRouter = sync.OnceValues(func() (*costModel, error) { return fitCost(costExamples) })

// CostFeatures extracts only learned symbols. The caller bounds the input.
func CostFeatures(text string) ([]uint16, error) {
	m, err := costRouter()
	if err != nil {
		return nil, err
	}
	var ids []uint16
	for _, word := range costWords(text) {
		if id := m.ids[word]; id != 0 {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if len(ids) < 2 || len(ids) > maxCostWords {
		return nil, errors.New("cogitamus: unsupported cost task")
	}
	return ids, nil
}

func predictCost(ids []uint16) ([]uint16, error) {
	m, err := costRouter()
	if err != nil {
		return nil, err
	}
	if len(ids) > maxCostWords {
		return nil, errors.New("cogitamus: invalid cost request length")
	}
	switch planf5.ValidateCostNbIds(ids, int64(len(m.weights))) {
	case 1:
		return nil, errors.New("cogitamus: invalid cost request length")
	case 2:
		return nil, errors.New("cogitamus: invalid cost word")
	}
	var scores [4]float64
	for _, id := range ids {
		for k, w := range m.weights[id-1] {
			scores[k] += w
		}
	}
	best := int(planf5.BestOf4Scores(scores[0], scores[1], scores[2], scores[3]))
	var sum float64
	for _, score := range scores {
		sum += math.Exp(score - scores[best])
	}
	return []uint16{costOp, uint16(best), uint16(65535/sum + .5)}, nil
}

// Cost consults the learned model through a signed, in-process Fari exchange.
// Confidence is relative class support, not calibrated outcome accuracy.
func Cost(ids []uint16) (int, float64, string, error) {
	f, err := consult(0, append([]uint16{costOp}, ids...))
	if err != nil {
		return 0, 0, "", err
	}
	if len(f.Tokens) > 8 || !planf5.ValidCostOrStartReply(costOp, f.Tokens) {
		return 0, 0, "", errors.New("cogitamus: invalid cost reply")
	}
	return int(f.Tokens[1]), float64(f.Tokens[2]) / 65535, f.ID, nil
}
