package cogitamus

import (
	_ "embed"
	"errors"
	"math"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/routingf5"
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
	return routingf5.TaperV2ActionName(int64(r.Action))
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
	return checkF5Tokens(tokens, routingf5.ValidateTaperV2Tokens,
		"cogitamus: invalid taper_v2 token length",
		"cogitamus: invalid taper_v2 token range")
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
	x := f64ToF32(routingf5.EncodeTaperV2Tokens(tokens))
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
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
	act = int(routingf5.ApplyTaperV2Safety(int64(tokens[14]), int64(act)))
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
		routingf5.ProbToQ16(actConf),
		routingf5.ProbToQ16(hardProb),
		uint16(remDiff),
		routingf5.ProbToQ16(remConf),
	}, nil
}

// TaperV2 evaluates the specialized cache-aware, budget-aware mid-task taper
// model over a signed in-process Fari v1 stream.
func TaperV2(in TaperV2Input) (TaperV2Result, error) {
	q := routingf5.PackTaperV2Query(
		taperV2Op, int64(in.Category), int64(in.ProgressBin), int64(in.ErrorBin),
		in.GenRework, in.GraphRework, int64(in.ContextBin), int64(in.CacheState),
		int64(in.KVEconBin), int64(in.RemainingCallsBin), int64(in.PriorSwitches),
		int64(in.ThinkBurnBin), int64(in.BudgetBin), int64(in.QuotaBin),
		int64(in.CostRank), int64(in.Prior),
		in.CanTaperThinking, in.CanTaperModel, in.CanEscalate, in.ReadOnly, in.StartExpectedTaper,
	)
	if !q.Some {
		return TaperV2Result{}, errors.New("cogitamus: invalid taper_v2 features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return TaperV2Result{}, err
	}
	if !f5ReplyOK(taperV2Op, f.Tokens, routingf5.ValidateTaperV2Reply) {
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
