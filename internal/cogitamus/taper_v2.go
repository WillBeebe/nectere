package cogitamus

import (
	_ "embed"
	"errors"
	"math"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

//go:embed taper_v2.f32
var taperV2Checkpoint []byte

var taperV2Vocabulary = nex.Hash([2]string{
	"nectere/cogitamus/taper/v2: (cat,prog,err,rework,ctx,cache,kvecon,rem,sw,think,budget,quota,rank,prior,flags)->(act,conf,hard,remdiff,remconf)",
	nex.Hash(taperV2Checkpoint),
})

// TaperV2ModelID binds the mid-task taper specialist version and embedded weights.
func TaperV2ModelID() string { return "cogitamus-taper-v2-" + taperV2Vocabulary[:12] }

// Mid-task taper action labels emitted by TaperV2.
const (
	TaperActionKeep     = 0
	TaperActionThinking = 1
	TaperActionModel    = 2
	TaperActionEscalate = 3
)

// TaperV2Input carries quantized, strictly bounded mid-task execution, KV-cache
// break-even, budget, and quota state across the signed Fari token boundary.
type TaperV2Input struct {
	Category           int  // 0=thinking_effort, 1=model_tier
	ProgressBin        int  // 0..4 (early..late)
	ErrorBin           int  // 0..3 (none..thrash)
	GenRework          bool // generation > 1
	GraphRework        bool // upstream graph rework observed
	ContextBin         int  // 0..3 (small..xlarge)
	CacheState         int  // 0=warm_bust_risk, 1=cold, 2=warm_preserved
	KVEconBin          int  // 0=unknown/na, 1=net_loss, 2=marginal, 3=clear_win, 4=huge_win
	RemainingCallsBin  int  // 0=short, 1=medium, 2=long
	PriorSwitches      int  // 0..3 (saturated)
	ThinkBurnBin       int  // 0..3 (low..heavy)
	BudgetBin          int  // 0=unlimited, 1=abundant, 2=normal, 3=tight, 4=critical, 5=exhausted
	QuotaBin           int  // 0=healthy, 1=soft, 2=tight, 3=critical/429
	CostRank           int  // 1..4
	Prior              int  // GraphDifficultyPrior in [-2, +2]
	CanTaperThinking   bool
	CanTaperModel      bool
	CanEscalate        bool
	ReadOnly           bool
	StartExpectedTaper bool
}

// TaperV2Result is the signed multi-head response from the mid-task taper specialist.
type TaperV2Result struct {
	Receipt             string
	Action              int
	Confidence          float64
	StillHardProb       float64
	RemainingDifficulty int
	RemainingDiffConf   float64
	StillHard           bool
}

// ActionName returns the canonical Nectere taper_action choice string.
func (r TaperV2Result) ActionName() string {
	switch r.Action {
	case TaperActionThinking:
		return "taper_thinking"
	case TaperActionModel:
		return "taper_model"
	case TaperActionEscalate:
		return "escalate"
	default:
		return "keep"
	}
}

type taperV2Network struct {
	W1    [48][34]float32
	B1    [48]float32
	W2    [32][48]float32
	B2    [32]float32
	WAct  [4][32]float32
	BAct  [4]float32
	WHard [1][32]float32
	BHard [1]float32
	WRem  [5][32]float32
	BRem  [5]float32
}

var taperV2Model = sync.OnceValue(func() *taperV2Network {
	return taperWeights[taperV2Network](taperV2Checkpoint)
})

func validateTaperV2Tokens(tokens []uint16) error {
	if len(tokens) != 15 {
		return errors.New("cogitamus: invalid taper_v2 token length")
	}
	if tokens[0] > 1 || tokens[1] > 4 || tokens[2] > 3 || tokens[3] > 3 ||
		tokens[4] > 3 || tokens[5] > 2 || tokens[6] > 4 || tokens[7] > 2 ||
		tokens[8] > 3 || tokens[9] > 3 || tokens[10] > 5 || tokens[11] > 3 ||
		tokens[12] < 1 || tokens[12] > 4 || tokens[13] > 4 || tokens[14] > 31 {
		return errors.New("cogitamus: invalid taper_v2 token range")
	}
	return nil
}

func encodeTaperV2Tokens(t []uint16) [34]float32 {
	var x [34]float32
	x[0] = float32(t[0])
	x[1] = float32(t[1]) / 4
	x[2+t[2]] = 1
	x[6] = float32(t[3] & 1)
	x[7] = float32((t[3] >> 1) & 1)
	x[8] = float32(t[4]) / 3
	x[9+t[5]] = 1
	x[12+t[6]] = 1
	x[17] = float32(t[7]) / 2
	x[18] = float32(t[8]) / 3
	x[19] = float32(t[9]) / 3
	x[20+t[10]] = 1
	x[26] = float32(t[11]) / 3
	x[27] = float32(t[12]-1) / 3
	x[28] = (float32(t[13]) - 2) / 2
	for b := 0; b < 5; b++ {
		x[29+b] = float32((t[14] >> b) & 1)
	}
	return x
}

func sigmoidF32(v float32) (float64, error) {
	f := float64(v)
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, errors.New("cogitamus: non-finite sigmoid logit")
	}
	if f >= 0 {
		z := math.Exp(-f)
		return 1 / (1 + z), nil
	}
	z := math.Exp(f)
	return z / (1 + z), nil
}

func predictTaperV2(tokens []uint16) ([]uint16, error) {
	if err := validateTaperV2Tokens(tokens); err != nil {
		return nil, err
	}
	net := taperV2Model()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded taper_v2 weights")
	}
	x := encodeTaperV2Tokens(tokens)
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
	}
	var h2 [32]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var actLogits [4]float32
	for i := range net.WAct {
		actLogits[i] = dot(net.WAct[i][:], h2[:], net.BAct[i])
	}
	act, actConf, err := classify(actLogits[:])
	if err != nil {
		return nil, err
	}
	// Hard mask against proposing unavailable transitions across the Fari boundary.
	flags := tokens[14]
	if (act == TaperActionThinking && flags&1 == 0) ||
		(act == TaperActionModel && flags&2 == 0) ||
		(act == TaperActionEscalate && flags&4 == 0) {
		act = TaperActionKeep
	}
	hardProb, err := sigmoidF32(dot(net.WHard[0][:], h2[:], net.BHard[0]))
	if err != nil {
		return nil, err
	}
	var remLogits [5]float32
	for i := range net.WRem {
		remLogits[i] = dot(net.WRem[i][:], h2[:], net.BRem[i])
	}
	remDiff, remConf, err := classify(remLogits[:])
	if err != nil {
		return nil, err
	}
	return []uint16{
		taperV2Op,
		uint16(act),
		uint16(actConf*65535 + 0.5),
		uint16(hardProb*65535 + 0.5),
		uint16(remDiff),
		uint16(remConf*65535 + 0.5),
	}, nil
}

// TaperV2 evaluates the specialized cache-aware, budget-aware mid-task taper
// model over a signed in-process Fari v1 stream.
func TaperV2(in TaperV2Input) (TaperV2Result, error) {
	if in.Category < 0 || in.Category > 1 ||
		in.ProgressBin < 0 || in.ProgressBin > 4 ||
		in.ErrorBin < 0 || in.ErrorBin > 3 ||
		in.ContextBin < 0 || in.ContextBin > 3 ||
		in.CacheState < 0 || in.CacheState > 2 ||
		in.KVEconBin < 0 || in.KVEconBin > 4 ||
		in.RemainingCallsBin < 0 || in.RemainingCallsBin > 2 ||
		in.PriorSwitches < 0 ||
		in.ThinkBurnBin < 0 || in.ThinkBurnBin > 3 ||
		in.BudgetBin < 0 || in.BudgetBin > 5 ||
		in.QuotaBin < 0 || in.QuotaBin > 3 ||
		in.CostRank < 1 || in.CostRank > 4 ||
		in.Prior < -2 || in.Prior > 2 {
		return TaperV2Result{}, errors.New("cogitamus: invalid taper_v2 features")
	}
	var reworkMask uint16
	if in.GenRework {
		reworkMask |= 1
	}
	if in.GraphRework {
		reworkMask |= 2
	}
	var flags uint16
	if in.CanTaperThinking {
		flags |= 1
	}
	if in.CanTaperModel {
		flags |= 2
	}
	if in.CanEscalate {
		flags |= 4
	}
	if in.ReadOnly {
		flags |= 8
	}
	if in.StartExpectedTaper {
		flags |= 16
	}
	query := []uint16{
		taperV2Op,
		uint16(in.Category),
		uint16(in.ProgressBin),
		uint16(in.ErrorBin),
		reworkMask,
		uint16(in.ContextBin),
		uint16(in.CacheState),
		uint16(in.KVEconBin),
		uint16(in.RemainingCallsBin),
		uint16(min(3, in.PriorSwitches)),
		uint16(in.ThinkBurnBin),
		uint16(in.BudgetBin),
		uint16(in.QuotaBin),
		uint16(in.CostRank),
		uint16(in.Prior + 2),
		flags,
	}
	f, err := consult(0, query)
	if err != nil {
		return TaperV2Result{}, err
	}
	if len(f.Tokens) != 6 || f.Tokens[0] != taperV2Op || f.Tokens[1] > 3 || f.Tokens[4] > 4 {
		return TaperV2Result{}, errors.New("cogitamus: invalid taper_v2 reply")
	}
	hardProb := float64(f.Tokens[3]) / 65535
	return TaperV2Result{
		Receipt:             f.ID,
		Action:              int(f.Tokens[1]),
		Confidence:          float64(f.Tokens[2]) / 65535,
		StillHardProb:       hardProb,
		StillHard:           hardProb >= 0.5,
		RemainingDifficulty: int(f.Tokens[4]),
		RemainingDiffConf:   float64(f.Tokens[5]) / 65535,
	}, nil
}
