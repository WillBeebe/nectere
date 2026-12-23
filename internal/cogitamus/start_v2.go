package cogitamus

import (
	_ "embed"
	"errors"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/routingf5"
	"github.com/WillBeebe/nexum/v3/nex"
)

//go:embed start_v2.f32
var startV2Checkpoint []byte

var startV2Vocabulary = nex.Hash([2]string{
	"nectere/cogitamus/start/v2: (rank,prior+2,owned,up,down,ro,rework,critpath,depth,budget,quota)->(profile,conf,expect_taper,init_diff)",
	nex.Hash(startV2Checkpoint),
})

// StartV2ModelID binds the task-start specialist version and embedded weights.
func StartV2ModelID() string { return "cogitamus-start-v2-" + startV2Vocabulary[:12] }

// StartV2Input carries task-dispatch, DAG criticality, budget, and quota state.
type StartV2Input struct {
	CostRank       int  // 0=unknown, 1..4=trivial..critical
	Prior          int  // GraphDifficultyPrior in [-2, +2]
	Owned          int  // saturated at 4
	Upstream       int  // saturated at 4
	Downstream     int  // saturated at 4
	DAGDepthBin    int  // 0..3
	BudgetBin      int  // 0=unlimited, 1=abundant, 2=normal, 3=tight, 4=critical, 5=exhausted
	QuotaBin       int  // 0=healthy, 1=soft, 2=tight, 3=critical/429
	ReadOnly       bool
	Rework         bool
	OnCriticalPath bool
}

// StartV2Result is the signed multi-head response from the start-router specialist.
type StartV2Result struct {
	Receipt            string
	Profile            int // 0=lite_mechanical, 1=fast_standard, 2=reasoning_high, 3=frontier_heavy
	Confidence         float64
	ExpectTaperProb    float64
	InitialDifficulty  int // 0..4
	ExpectMidTaskTaper bool
}

// ProfileName returns the canonical Nectere start_profile choice string.
func (r StartV2Result) ProfileName() string {
	return routingf5.StartV2ProfileName(int64(r.Profile))
}

type startV2Network struct {
	W1    [32][26]float32
	B1    [32]float32
	W2    [24][32]float32
	B2    [24]float32
	WProf [4][24]float32
	BProf [4]float32
	WTap  [1][24]float32
	BTap  [1]float32
	WDiff [5][24]float32
	BDiff [5]float32
}

var startV2Model = sync.OnceValue(func() *startV2Network {
	return taperWeights[startV2Network](startV2Checkpoint)
})

func validateStartV2Tokens(tokens []uint16) error {
	return checkF5Tokens(tokens, routingf5.ValidateStartV2Tokens,
		"cogitamus: invalid start_v2 token length",
		"cogitamus: invalid start_v2 token range")
}

func predictStartV2(tokens []uint16) ([]uint16, error) {
	if err := validateStartV2Tokens(tokens); err != nil {
		return nil, err
	}
	net := startV2Model()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded start_v2 weights")
	}
	x := f64ToF32(routingf5.EncodeStartV2Tokens(tokens))
	var h1 [32]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
	}
	var h2 [24]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var profLogits [4]float32
	for i := range net.WProf {
		profLogits[i] = dot(net.WProf[i][:], h2[:], net.BProf[i])
	}
	prof, profConf, err := classify(profLogits[:])
	if err != nil {
		return nil, err
	}
	prof = int(routingf5.ApplyStartV2Safety(int64(tokens[0]), int64(tokens[6]), int64(prof)))
	tapProb, err := sigmoidF32(dot(net.WTap[0][:], h2[:], net.BTap[0]))
	if err != nil {
		return nil, err
	}
	var diffLogits [5]float32
	for i := range net.WDiff {
		diffLogits[i] = dot(net.WDiff[i][:], h2[:], net.BDiff[i])
	}
	initDiff, _, err := classify(diffLogits[:])
	if err != nil {
		return nil, err
	}
	return []uint16{startV2Op, uint16(prof), routingf5.ProbToQ16(profConf), routingf5.ProbToQ16(tapProb), uint16(initDiff)}, nil
}

// StartV2 evaluates the budget- and DAG-aware start-router specialist over a
// signed in-process Fari v1 stream.
func StartV2(in StartV2Input) (StartV2Result, error) {
	q := routingf5.PackStartV2Query(
		startV2Op, int64(in.CostRank), int64(in.Prior), int64(in.Owned),
		int64(in.Upstream), int64(in.Downstream), int64(in.DAGDepthBin),
		int64(in.BudgetBin), int64(in.QuotaBin),
		in.ReadOnly, in.Rework, in.OnCriticalPath,
	)
	if !q.Some {
		return StartV2Result{}, errors.New("cogitamus: invalid start_v2 features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return StartV2Result{}, err
	}
	if !f5ReplyOK(startV2Op, f.Tokens, routingf5.ValidateStartV2Reply) {
		return StartV2Result{}, errors.New("cogitamus: invalid start_v2 reply")
	}
	tapProb := float64(f.Tokens[3]) / 65535
	return StartV2Result{
		Receipt:            f.ID,
		Profile:            int(f.Tokens[1]),
		Confidence:         float64(f.Tokens[2]) / 65535,
		ExpectTaperProb:    tapProb,
		ExpectMidTaskTaper: tapProb >= 0.5,
		InitialDifficulty:  int(f.Tokens[4]),
	}, nil
}
