package cogitamus

import (
	_ "embed"
	"errors"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

//go:embed arbiter.f32
var arbiterCheckpoint []byte

var arbiterVocabulary = nex.Hash([2]string{
	"nectere/cogitamus/arbiter/v1: (stage,prop,conf,budget,quota,kvecon,distress,stakes,fari_hint)->(directive,tier_cap,conf)",
	nex.Hash(arbiterCheckpoint),
})

// ArbiterModelID binds the top-level cost & taper arbiter version and weights.
func ArbiterModelID() string { return "cogitamus-arbiter-v1-" + arbiterVocabulary[:12] }

// Specialist stages mediated by the top-level Cost & Taper Arbiter.
const (
	ArbiterStageCost  = 0
	ArbiterStageStart = 1
	ArbiterStageTaper = 2
)

// Directives emitted by the top-level Cost & Taper Arbiter.
const (
	ArbiterAccept         = 0 // Endorse the specialist's proposal as-is.
	ArbiterConserve       = 1 // Step down or cap cost under tight/critical budget or quota.
	ArbiterHoldKV         = 2 // Hold current rung to avoid a losing warm KV-cache bust.
	ArbiterRescueEscalate = 3 // Override cost conservation to rescue distressed/critical work.
)

// Declarative Fari 2 policy hints fed into the Arbiter.
const (
	FariHintNeutral  = 0
	FariHintStep     = 1
	FariHintKeep     = 2
	FariHintEscalate = 3
)

// Shared quantization bins for budget, quota, and KV-cache economics across
// specialists and the top-level arbiter.
const (
	BudgetUnlimited = 0
	BudgetAbundant  = 1
	BudgetNormal    = 2
	BudgetTight     = 3
	BudgetCritical  = 4
	BudgetExhausted = 5

	QuotaHealthy  = 0
	QuotaSoft     = 1
	QuotaTight    = 2
	QuotaCritical = 3

	KVEconUnknown  = 0
	KVEconNetLoss  = 1
	KVEconMarginal = 2
	KVEconClearWin = 3
	KVEconHugeWin  = 4
)

// BinBudgetRemaining quantizes remaining swarm budget using hot-reloadable Fari
// tight/critical thresholds while distinguishing 0% exhausted from unlimited.
func BinBudgetRemaining(configured bool, remPct float64, tightPct, criticalPct int) int {
	if !configured {
		return BudgetUnlimited
	}
	if tightPct <= 0 {
		tightPct = 30
	}
	if criticalPct <= 0 || criticalPct >= tightPct {
		criticalPct = min(10, max(1, tightPct-1))
	}
	switch {
	case remPct <= 0:
		return BudgetExhausted
	case remPct < float64(criticalPct):
		return BudgetCritical
	case remPct < float64(tightPct):
		return BudgetTight
	case remPct >= 60:
		return BudgetAbundant
	default:
		return BudgetNormal
	}
}

// BinQuotaPressure quantizes live bucket quota & 429 congestion using Fari thresholds.
func BinQuotaPressure(configured bool, remPct float64, recent429s int, congested bool, tightPct, criticalPct int) int {
	if tightPct <= 0 {
		tightPct = 25
	}
	if criticalPct <= 0 || criticalPct >= tightPct {
		criticalPct = min(8, max(1, tightPct-1))
	}
	if recent429s >= 2 || (configured && remPct <= float64(criticalPct)) || (recent429s >= 1 && configured && remPct <= float64(tightPct)) {
		return QuotaCritical
	}
	if congested || recent429s >= 1 || (configured && remPct <= float64(tightPct)) {
		return QuotaTight
	}
	if configured && remPct <= float64(min(50, tightPct*2)) {
		return QuotaSoft
	}
	return QuotaHealthy
}

// BinKVEconomics quantizes EvaluateTaperCacheBreakEven into the 5-level Fari bin.
func BinKVEconomics(hasDown bool, cacheCold, cachePreserved bool, bustUSD, savingsUSD, margin float64) int {
	if !hasDown {
		return KVEconUnknown
	}
	if margin <= 0 {
		margin = 1.1
	}
	if cacheCold || cachePreserved || bustUSD <= 0 {
		switch {
		case savingsUSD <= 0:
			return KVEconUnknown
		case savingsUSD >= 0.03:
			return KVEconHugeWin
		default:
			return KVEconClearWin
		}
	}
	req := bustUSD * margin
	if savingsUSD <= req {
		return KVEconNetLoss
	}
	ratio := savingsUSD / bustUSD
	switch {
	case ratio > 2.5:
		return KVEconHugeWin
	case ratio > 1.25:
		return KVEconClearWin
	default:
		return KVEconMarginal
	}
}

// BinConfidence quantizes a [0,1] probability into 0..7 for the Fari token boundary.
func BinConfidence(conf float64) int {
	switch {
	case conf < 0.35:
		return 0
	case conf < 0.50:
		return 1
	case conf < 0.60:
		return 2
	case conf < 0.68:
		return 3
	case conf < 0.75:
		return 4
	case conf < 0.85:
		return 5
	case conf < 0.93:
		return 6
	default:
		return 7
	}
}

// ArbiterInput carries a specialist's proposal plus cross-cutting swarm budget,
// quota, KV-cache, distress, stakes, and Fari 2 policy state.
type ArbiterInput struct {
	Stage          int // 0=cost, 1=start, 2=taper
	Proposal       int // 0..3
	ConfidenceBin  int // 0..7
	BudgetBin      int // 0..5
	QuotaBin       int // 0..3
	KVEconBin      int // 0..4
	DistressBin    int // 0..3
	StakesBin      int // 0..3
	FariPolicyHint int // 0..3
}

// ArbiterResult is the signed coordination directive from the top-level arbiter.
type ArbiterResult struct {
	Receipt    string
	Directive  int // 0=accept, 1=conserve, 2=hold_kv, 3=rescue_escalate
	TierCap    int // 1..4
	Confidence float64
}

// DirectiveName returns a concise human-readable label for telemetry & logs.
func (r ArbiterResult) DirectiveName() string {
	switch r.Directive {
	case ArbiterConserve:
		return "conserve"
	case ArbiterHoldKV:
		return "hold_kv"
	case ArbiterRescueEscalate:
		return "rescue_escalate"
	default:
		return "accept"
	}
}

type arbiterNetwork struct {
	W1   [48][35]float32
	B1   [48]float32
	W2   [32][48]float32
	B2   [32]float32
	WDir [4][32]float32
	BDir [4]float32
	WCap [4][32]float32
	BCap [4]float32
}

var arbiterModel = sync.OnceValue(func() *arbiterNetwork {
	return taperWeights[arbiterNetwork](arbiterCheckpoint)
})

func validateArbiterTokens(tokens []uint16) error {
	if len(tokens) != 9 {
		return errors.New("cogitamus: invalid arbiter token length")
	}
	if tokens[0] > 2 || tokens[1] > 3 || tokens[2] > 7 || tokens[3] > 5 ||
		tokens[4] > 3 || tokens[5] > 4 || tokens[6] > 3 || tokens[7] > 3 || tokens[8] > 3 {
		return errors.New("cogitamus: invalid arbiter token range")
	}
	return nil
}

func encodeArbiterTokens(t []uint16) [35]float32 {
	var x [35]float32
	x[t[0]] = 1
	x[3+t[1]] = 1
	x[7] = float32(t[2]) / 7
	x[8+t[3]] = 1
	x[14+t[4]] = 1
	x[18+t[5]] = 1
	x[23+t[6]] = 1
	x[27+t[7]] = 1
	x[31+t[8]] = 1
	return x
}

func predictArbiter(tokens []uint16) ([]uint16, error) {
	if err := validateArbiterTokens(tokens); err != nil {
		return nil, err
	}
	net := arbiterModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded arbiter weights")
	}
	x := encodeArbiterTokens(tokens)
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
	}
	var h2 [32]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var dirLogits [4]float32
	for i := range net.WDir {
		dirLogits[i] = dot(net.WDir[i][:], h2[:], net.BDir[i])
	}
	dir, dirConf, err := classify(dirLogits[:])
	if err != nil {
		return nil, err
	}
	var capLogits [4]float32
	for i := range net.WCap {
		capLogits[i] = dot(net.WCap[i][:], h2[:], net.BCap[i])
	}
	capIdx, _, err := classify(capLogits[:])
	if err != nil {
		return nil, err
	}
	capRank := capIdx + 1
	// Hard safety invariant: never cap critical stakes or distressed rework, and
	// never block an upward escalation on taper stage.
	if tokens[7] == 3 || tokens[6] >= 2 {
		capRank = 4
	}
	if tokens[0] == ArbiterStageTaper && tokens[1] == TaperActionEscalate && dir == ArbiterHoldKV {
		dir = ArbiterAccept
	}
	return []uint16{
		arbiterOp,
		uint16(dir),
		uint16(capRank),
		uint16(dirConf*65535 + 0.5),
	}, nil
}

// Arbitrate consults the top-level Cost & Taper Coordinator over a signed
// in-process Fari v1 stream.
func Arbitrate(in ArbiterInput) (ArbiterResult, error) {
	if in.Stage < 0 || in.Stage > 2 ||
		in.Proposal < 0 || in.Proposal > 3 ||
		in.ConfidenceBin < 0 || in.ConfidenceBin > 7 ||
		in.BudgetBin < 0 || in.BudgetBin > 5 ||
		in.QuotaBin < 0 || in.QuotaBin > 3 ||
		in.KVEconBin < 0 || in.KVEconBin > 4 ||
		in.DistressBin < 0 || in.DistressBin > 3 ||
		in.StakesBin < 0 || in.StakesBin > 3 ||
		in.FariPolicyHint < 0 || in.FariPolicyHint > 3 {
		return ArbiterResult{}, errors.New("cogitamus: invalid arbiter features")
	}
	query := []uint16{
		arbiterOp,
		uint16(in.Stage),
		uint16(in.Proposal),
		uint16(in.ConfidenceBin),
		uint16(in.BudgetBin),
		uint16(in.QuotaBin),
		uint16(in.KVEconBin),
		uint16(in.DistressBin),
		uint16(in.StakesBin),
		uint16(in.FariPolicyHint),
	}
	f, err := consult(0, query)
	if err != nil {
		return ArbiterResult{}, err
	}
	if len(f.Tokens) != 4 || f.Tokens[0] != arbiterOp || f.Tokens[1] > 3 || f.Tokens[2] < 1 || f.Tokens[2] > 4 {
		return ArbiterResult{}, errors.New("cogitamus: invalid arbiter reply")
	}
	return ArbiterResult{
		Receipt:    f.ID,
		Directive:  int(f.Tokens[1]),
		TierCap:    int(f.Tokens[2]),
		Confidence: float64(f.Tokens[3]) / 65535,
	}, nil
}
