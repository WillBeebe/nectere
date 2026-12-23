package cogitamus

import (
	_ "embed"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/routingf5"
	"github.com/WillBeebe/nexum/v3/nex"
)

//go:embed cost_v2.tsv
var costV2Examples string

//go:embed cost_v2.f32
var costV2Checkpoint []byte

var costV2Vocabulary = nex.Hash([3]string{
	"nectere/cogitamus/cost/v2: (nb_best,nb_conf,nb_hits,nb_runner,ro,owned,deps,signals,textlen)->(tier,conf,esc,complexity)",
	costV2Examples,
	nex.Hash(costV2Checkpoint),
})

// CostV2ModelID binds the cost-tier specialist version, lexical table, and weights.
func CostV2ModelID() string { return "cogitamus-cost-v2-" + costV2Vocabulary[:12] }

// ErrUnsupportedCostV2Task indicates neither lexical terms nor structural scope
// supplied sufficient signal to classify the task.
var ErrUnsupportedCostV2Task = errors.New("cogitamus: unsupported cost_v2 task")

// CostV2Input supplies pure task text and structural scope (never baseline tier,
// agent identity, or context summary) to prevent circularity or leakage.
type CostV2Input struct {
	Text           string
	OwnedPathCount int
	DependsOnCount int
	ReadOnly       bool
	HasDirGlob     bool
	HasConcurrency bool
	HasSecurity    bool
	HasRecon       bool
}

// CostV2Result is the signed multi-head response from the cost-tier specialist.
type CostV2Result struct {
	Receipt             string
	Tokens              []uint16
	Tier                int // 0=trivial, 1=standard, 2=complex, 3=critical
	Confidence          float64
	NeedsEscalationProb float64
	Complexity          int // 0..4
	NeedsEscalation     bool
}

// TierName returns the canonical cost tier string.
func (r CostV2Result) TierName() string {
	return routingf5.CostV2TierName(int64(r.Tier))
}

type costV2Network struct {
	W1    [32][25]float32
	B1    [32]float32
	W2    [24][32]float32
	B2    [24]float32
	WTier [4][24]float32
	BTier [4]float32
	WEsc  [1][24]float32
	BEsc  [1]float32
	WComp [5][24]float32
	BComp [5]float32
}

var (
	costV2Lexical = sync.OnceValues(func() (*costModel, error) { return fitCost(costV2Examples) })
	costV2Model   = sync.OnceValue(func() *costV2Network {
		return taperWeights[costV2Network](costV2Checkpoint)
	})
)

// CostV2Features extracts quantized lexical + structural tokens for CostV2.
func CostV2Features(in CostV2Input) ([]uint16, error) {
	m, err := costV2Lexical()
	if err != nil {
		return nil, err
	}
	var ids []uint16
	for _, word := range costWords(in.Text) {
		if id := m.ids[word]; id != 0 {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if len(ids) > maxCostWords {
		ids = ids[:maxCostWords]
	}
	nbBest, nbRunner, nbConf := 1, 2, 0.25
	if len(ids) >= 2 {
		var scores [4]float64
		for _, id := range ids {
			for k, w := range m.weights[id-1] {
				scores[k] += w
			}
		}
		nbBest = 0
		for k := 1; k < 4; k++ {
			if scores[k] > scores[nbBest] {
				nbBest = k
			}
		}
		nbRunner = (nbBest + 1) % 4
		for k := 0; k < 4; k++ {
			if k != nbBest && scores[k] > scores[nbRunner] {
				nbRunner = k
			}
		}
		var sum float64
		for _, sc := range scores {
			sum += math.Exp(sc - scores[nbBest])
		}
		nbConf = 1 / sum
	}
	opt := routingf5.BuildCostV2Tokens(
		int64(nbBest), nbConf, int64(len(ids)), int64(nbRunner),
		in.ReadOnly, int64(in.OwnedPathCount), in.HasDirGlob, int64(in.DependsOnCount),
		in.HasConcurrency, in.HasSecurity, in.HasRecon,
		fitRoutingUTF8(strings.ToLower(in.Text), 16384), int64(len(strings.TrimSpace(in.Text))),
	)
	if !opt.Some {
		return nil, ErrUnsupportedCostV2Task
	}
	return opt.Val, nil
}

func validateCostV2Tokens(tokens []uint16) error {
	return checkF5Tokens(tokens, routingf5.ValidateCostV2Tokens,
		"cogitamus: invalid cost_v2 token length",
		"cogitamus: invalid cost_v2 token range")
}

func predictCostV2(tokens []uint16) ([]uint16, error) {
	if err := validateCostV2Tokens(tokens); err != nil {
		return nil, err
	}
	net := costV2Model()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded cost_v2 weights")
	}
	x := f64ToF32(routingf5.EncodeCostV2Tokens(tokens))
	var h1 [32]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
	}
	var h2 [24]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var tierLogits [4]float32
	for i := range net.WTier {
		tierLogits[i] = dot(net.WTier[i][:], h2[:], net.BTier[i])
	}
	tier, tierConf, err := classify(tierLogits[:])
	if err != nil {
		return nil, err
	}
	escProb, err := sigmoidF32(dot(net.WEsc[0][:], h2[:], net.BEsc[0]))
	if err != nil {
		return nil, err
	}
	var compLogits [5]float32
	for i := range net.WComp {
		compLogits[i] = dot(net.WComp[i][:], h2[:], net.BComp[i])
	}
	comp, _, err := classify(compLogits[:])
	if err != nil {
		return nil, err
	}
	return []uint16{costV2Op, uint16(tier), routingf5.ProbToQ16(tierConf), routingf5.ProbToQ16(escProb), uint16(comp)}, nil
}

// CostV2 consults the lexical+structural cost-tier specialist over a signed
// in-process Fari v1 stream.
func CostV2(in CostV2Input) (CostV2Result, error) {
	feats, err := CostV2Features(in)
	if err != nil {
		return CostV2Result{}, err
	}
	return CostV2FromTokens(feats)
}

// CostV2FromTokens runs signed inference on pre-extracted CostV2 feature tokens.
func CostV2FromTokens(feats []uint16) (CostV2Result, error) {
	if err := validateCostV2Tokens(feats); err != nil {
		return CostV2Result{}, err
	}
	query := make([]uint16, 1+len(feats))
	query[0] = costV2Op
	copy(query[1:], feats)
	f, err := consult(0, query)
	if err != nil {
		return CostV2Result{}, err
	}
	if !f5ReplyOK(costV2Op, f.Tokens, routingf5.ValidateCostV2Reply) {
		return CostV2Result{}, errors.New("cogitamus: invalid cost_v2 reply")
	}
	escProb := float64(f.Tokens[3]) / 65535
	return CostV2Result{
		Receipt:             f.ID,
		Tokens:              slices.Clone(feats),
		Tier:                int(f.Tokens[1]),
		Confidence:          float64(f.Tokens[2]) / 65535,
		NeedsEscalationProb: escProb,
		NeedsEscalation:     escProb >= 0.5,
		Complexity:          int(f.Tokens[4]),
	}, nil
}
