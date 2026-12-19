package cogitamus

import (
	_ "embed"
	"errors"
	"sync"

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
	profiles := [...]string{"lite_mechanical", "fast_standard", "reasoning_high", "frontier_heavy"}
	if r.Profile < 0 || r.Profile >= len(profiles) {
		return "fast_standard"
	}
	return profiles[r.Profile]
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
	if len(tokens) != 11 {
		return errors.New("cogitamus: invalid start_v2 token length")
	}
	if tokens[0] > 4 || tokens[1] > 4 || tokens[2] > 4 || tokens[3] > 4 ||
		tokens[4] > 4 || tokens[5] > 1 || tokens[6] > 1 || tokens[7] > 1 ||
		tokens[8] > 3 || tokens[9] > 5 || tokens[10] > 3 {
		return errors.New("cogitamus: invalid start_v2 token range")
	}
	return nil
}

func encodeStartV2Tokens(t []uint16) [26]float32 {
	var x [26]float32
	x[t[0]] = 1
	x[5] = (float32(t[1]) - 2) / 2
	x[6] = float32(t[2]) / 4
	x[7] = float32(t[3]) / 4
	x[8] = float32(t[4]) / 4
	x[9] = float32(t[5])
	x[10] = float32(t[6])
	x[11] = float32(t[7])
	x[12] = float32(t[8]) / 3
	x[13+t[9]] = 1
	x[19+t[10]] = 1
	if t[1] == 4 {
		x[23] = 1
	}
	if t[0] == 4 {
		x[24] = 1
	}
	if t[9] >= 3 || t[10] >= 2 {
		x[25] = 1
	}
	return x
}

func predictStartV2(tokens []uint16) ([]uint16, error) {
	if err := validateStartV2Tokens(tokens); err != nil {
		return nil, err
	}
	net := startV2Model()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded start_v2 weights")
	}
	x := encodeStartV2Tokens(tokens)
	var h1 [32]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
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
	// Hard safety floor: rework always starts at least reasoning_high (2);
	// critical rank (4) never starts below reasoning_high (2).
	if tokens[6] == 1 && prof < 2 {
		prof = 2
	}
	if tokens[0] == 4 && prof < 3 {
		prof = 3
	}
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
	return []uint16{
		startV2Op,
		uint16(prof),
		uint16(profConf*65535 + 0.5),
		uint16(tapProb*65535 + 0.5),
		uint16(initDiff),
	}, nil
}

// StartV2 evaluates the budget- and DAG-aware start-router specialist over a
// signed in-process Fari v1 stream.
func StartV2(in StartV2Input) (StartV2Result, error) {
	if in.CostRank < 0 || in.CostRank > 4 ||
		in.Prior < -2 || in.Prior > 2 ||
		in.Owned < 0 || in.Upstream < 0 || in.Downstream < 0 ||
		in.DAGDepthBin < 0 || in.DAGDepthBin > 3 ||
		in.BudgetBin < 0 || in.BudgetBin > 5 ||
		in.QuotaBin < 0 || in.QuotaBin > 3 {
		return StartV2Result{}, errors.New("cogitamus: invalid start_v2 features")
	}
	var ro, rw, cp uint16
	if in.ReadOnly {
		ro = 1
	}
	if in.Rework {
		rw = 1
	}
	if in.OnCriticalPath {
		cp = 1
	}
	query := []uint16{
		startV2Op,
		uint16(in.CostRank),
		uint16(in.Prior + 2),
		uint16(min(4, in.Owned)),
		uint16(min(4, in.Upstream)),
		uint16(min(4, in.Downstream)),
		ro,
		rw,
		cp,
		uint16(in.DAGDepthBin),
		uint16(in.BudgetBin),
		uint16(in.QuotaBin),
	}
	f, err := consult(0, query)
	if err != nil {
		return StartV2Result{}, err
	}
	if len(f.Tokens) != 5 || f.Tokens[0] != startV2Op || f.Tokens[1] > 3 || f.Tokens[4] > 4 {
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
