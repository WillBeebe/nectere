package cogitamus

import (
	_ "embed"
	"errors"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/routingf5"
	"github.com/WillBeebe/nexum/v3/nex"
)

func fitRoutingUTF8(s string, maxBytes int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func checkF5Tokens(tokens []uint16, check func([]uint16) int64, lenMsg, rangeMsg string) error {
	if len(tokens) > 20 {
		return errors.New(lenMsg)
	}
	switch check(tokens) {
	case 0:
		return nil
	case 1:
		return errors.New(lenMsg)
	default:
		return errors.New(rangeMsg)
	}
}

func f64ToF32(src []float64) []float32 {
	out := make([]float32, len(src))
	for i, v := range src {
		out[i] = float32(v)
	}
	return out
}

func f5ReplyOK(op uint16, reply []uint16, check func(uint16, []uint16) bool) bool {
	return len(reply) <= 20 && check(op, reply)
}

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
	return int(routingf5.BinBudgetRemaining(configured, remPct, int64(tightPct), int64(criticalPct)))
}

// BinQuotaPressure quantizes live bucket quota & 429 congestion using Fari thresholds.
func BinQuotaPressure(configured bool, remPct float64, recent429s int, congested bool, tightPct, criticalPct int) int {
	return int(routingf5.BinQuotaPressure(configured, remPct, int64(recent429s), congested, int64(tightPct), int64(criticalPct)))
}

// BinKVEconomics quantizes EvaluateTaperCacheBreakEven into the 5-level Fari bin.
func BinKVEconomics(hasDown bool, cacheCold, cachePreserved bool, bustUSD, savingsUSD, margin float64) int {
	return int(routingf5.BinKvEconomics(hasDown, cacheCold, cachePreserved, bustUSD, savingsUSD, margin))
}

// BinConfidence quantizes a [0,1] probability into 0..7 for the Fari token boundary.
func BinConfidence(conf float64) int {
	return int(routingf5.BinConfidence(conf))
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
	return routingf5.ArbiterDirectiveName(int64(r.Directive))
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
	return checkF5Tokens(tokens, routingf5.ValidateArbiterTokens,
		"cogitamus: invalid arbiter token length",
		"cogitamus: invalid arbiter token range")
}

func predictArbiter(tokens []uint16) ([]uint16, error) {
	if err := validateArbiterTokens(tokens); err != nil {
		return nil, err
	}
	net := arbiterModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded arbiter weights")
	}
	x := f64ToF32(routingf5.EncodeArbiterTokens(tokens))
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
	}
	var h2 [32]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var dirLogits, capLogits [4]float32
	for i := range net.WDir {
		dirLogits[i] = dot(net.WDir[i][:], h2[:], net.BDir[i])
		capLogits[i] = dot(net.WCap[i][:], h2[:], net.BCap[i])
	}
	dir, dirConf, err := classify(dirLogits[:])
	if err != nil {
		return nil, err
	}
	capIdx, _, err := classify(capLogits[:])
	if err != nil {
		return nil, err
	}
	safe := routingf5.ApplyArbiterSafety(int64(tokens[0]), int64(tokens[1]), int64(tokens[6]), int64(tokens[7]), int64(dir), int64(capIdx))
	return []uint16{arbiterOp, uint16(safe.Directive), uint16(safe.CapRank), routingf5.ProbToQ16(dirConf)}, nil
}

// Arbitrate consults the top-level Cost & Taper Coordinator over a signed
// in-process Fari v1 stream.
func Arbitrate(in ArbiterInput) (ArbiterResult, error) {
	q := routingf5.PackArbiterQuery(
		arbiterOp, int64(in.Stage), int64(in.Proposal), int64(in.ConfidenceBin),
		int64(in.BudgetBin), int64(in.QuotaBin), int64(in.KVEconBin),
		int64(in.DistressBin), int64(in.StakesBin), int64(in.FariPolicyHint),
	)
	if !q.Some {
		return ArbiterResult{}, errors.New("cogitamus: invalid arbiter features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return ArbiterResult{}, err
	}
	if !f5ReplyOK(arbiterOp, f.Tokens, routingf5.ValidateArbiterReply) {
		return ArbiterResult{}, errors.New("cogitamus: invalid arbiter reply")
	}
	return ArbiterResult{
		Receipt:    f.ID,
		Directive:  int(f.Tokens[1]),
		TierCap:    int(f.Tokens[2]),
		Confidence: float64(f.Tokens[3]) / 65535,
	}, nil
}
