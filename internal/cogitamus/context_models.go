package cogitamus

import (
	_ "embed"
	"errors"
	"math"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

//go:embed context_admission_v1.f32
var contextAdmissionCheckpoint []byte

//go:embed context_value_v1.f32
var contextValueCheckpoint []byte

//go:embed context_taper_v1.f32
var contextTaperCheckpoint []byte

//go:embed context_restore_v1.f32
var contextRestoreCheckpoint []byte

//go:embed context_affinity_v1.f32
var contextAffinityCheckpoint []byte

//go:embed context_arbiter_v2.f32
var contextArbiterV2Checkpoint []byte

var (
	contextAdmissionVocabulary = nex.Hash([2]string{
		"nectere/cogitamus/context_admission/v1: (kind,size,press,budget,flagsA,flagsB)->(act,conf,size_cls,split_prob)",
		nex.Hash(contextAdmissionCheckpoint),
	})
	contextValueVocabulary = nex.Hash([2]string{
		"nectere/cogitamus/context_value/v1: (tier,kind,size,age,reuse,cons,dep,err,cpos,rcost,flags)->(r1,r4,r16,miss,rcls,rconf)",
		nex.Hash(contextValueCheckpoint),
	})
	contextTaperVocabulary = nex.Hash([2]string{
		"nectere/cogitamus/context_taper/v1: (ctx,cache,kvecon,rem,dormant,err,budget,quota,stakes,state,cap)->(act,conf,urg,urg_conf)",
		nex.Hash(contextTaperCheckpoint),
	})
	contextRestoreVocabulary = nex.Hash([2]string{
		"nectere/cogitamus/context_restore/v1: (miss_cnt,size,headroom,trust,auth,sig)->(act,conf,rank,rconf,widen_prob)",
		nex.Hash(contextRestoreCheckpoint),
	})
	contextAffinityVocabulary = nex.Hash([2]string{
		"nectere/cogitamus/context_affinity/v1: (overlap,baggage,cache_compat,startup,queue,proj_sav,flags)->(choice,conf,sav_bin,risk,sav_conf)",
		nex.Hash(contextAffinityCheckpoint),
	})
	contextArbiterV2Vocabulary = nex.Hash([2]string{
		"nectere/cogitamus/context_arbiter/v2: (arm,adm,ctx,mod,kvecon,budget,quota,distress,stakes,flags)->(dir,conf,cap,eff)",
		nex.Hash(contextArbiterV2Checkpoint),
	})
)

// Model IDs binding each Context Elasticity specialist version and embedded weights.
func ContextAdmissionModelID() string {
	return "cogitamus-context-admission-v1-" + contextAdmissionVocabulary[:12]
}
func ContextValueModelID() string {
	return "cogitamus-context-value-v1-" + contextValueVocabulary[:12]
}
func ContextTaperModelID() string {
	return "cogitamus-context-taper-v1-" + contextTaperVocabulary[:12]
}
func ContextRestoreModelID() string {
	return "cogitamus-context-restore-v1-" + contextRestoreVocabulary[:12]
}
func ContextAffinityModelID() string {
	return "cogitamus-context-affinity-v1-" + contextAffinityVocabulary[:12]
}
func ContextArbiterV2ModelID() string {
	return "cogitamus-context-arbiter-v2-" + contextArbiterV2Vocabulary[:12]
}

func probToQ16(p float64) uint16 {
	if math.IsNaN(p) || p <= 0 {
		return 0
	}
	if p >= 1 {
		return 65535
	}
	return uint16(p*65535 + 0.5)
}

// ============================================================================
// 1. Pre-Inclusion Admission Specialist (context_admission_v1)
// ============================================================================

const (
	ContextAdmissionKindUnknown       = 0
	ContextAdmissionKindBuildOK       = 1
	ContextAdmissionKindTestFail      = 2
	ContextAdmissionKindUnchangedRead = 3
	ContextAdmissionKindBoardDelta    = 4
	ContextAdmissionKindToolGeneric   = 5
)

const (
	ContextAdmissionFull       = 0
	ContextAdmissionExcerpt    = 1
	ContextAdmissionDedupeRef  = 2
	ContextAdmissionBlockSplit = 3
)

type ContextAdmissionInput struct {
	Kind                 int // 0..5
	SizeBin              int // 0..3 (small..xlarge)
	PressureBin          int // 0..3 (low..critical)
	BudgetBin            int // 0..5 (BudgetUnlimited..BudgetExhausted)
	HasValidRef          bool
	IsExactRequest       bool
	IsPartialOrMalformed bool
	HasUrgentObligation  bool
	IsDuplicateVersion   bool
	ExceedsHardLimit     bool
	Allowlisted          bool
}

type ContextAdmissionResult struct {
	Receipt        string
	Action         int // 0=full, 1=excerpt, 2=dedupe_ref, 3=block_split
	Confidence     float64
	SizeClass      int // 0..3
	NeedsSplitProb float64
	NeedsSplit     bool
}

func (r ContextAdmissionResult) ActionName() string {
	switch r.Action {
	case ContextAdmissionExcerpt:
		return "excerpt"
	case ContextAdmissionDedupeRef:
		return "dedupe_ref"
	case ContextAdmissionBlockSplit:
		return "block_split"
	default:
		return "full"
	}
}

type contextAdmissionNetwork struct {
	W1     [40][29]float32
	B1     [40]float32
	W2     [24][40]float32
	B2     [24]float32
	WAct   [4][24]float32
	BAct   [4]float32
	WSize  [4][24]float32
	BSize  [4]float32
	WSplit [1][24]float32
	BSplit [1]float32
}

var contextAdmissionModel = sync.OnceValue(func() *contextAdmissionNetwork {
	return taperWeights[contextAdmissionNetwork](contextAdmissionCheckpoint)
})

func validateContextAdmissionTokens(t []uint16) error {
	if len(t) != 6 {
		return errors.New("cogitamus: invalid context_admission_v1 token length")
	}
	if t[0] > 5 || t[1] > 3 || t[2] > 3 || t[3] > 5 || t[4] > 15 || t[5] > 7 {
		return errors.New("cogitamus: invalid context_admission_v1 token range")
	}
	return nil
}

func encodeContextAdmissionTokens(t []uint16) [29]float32 {
	var x [29]float32
	x[t[0]] = 1
	x[6+t[1]] = 1
	x[10+t[2]] = 1
	x[14+t[3]] = 1
	for b := 0; b < 4; b++ {
		x[20+b] = float32((t[4] >> b) & 1)
	}
	for b := 0; b < 3; b++ {
		x[24+b] = float32((t[5] >> b) & 1)
	}
	x[27] = float32(t[1]) / 3
	x[28] = float32(t[2]) / 3
	return x
}

func predictContextAdmission(tokens []uint16) ([]uint16, error) {
	if err := validateContextAdmissionTokens(tokens); err != nil {
		return nil, err
	}
	net := contextAdmissionModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_admission_v1 weights")
	}
	x := encodeContextAdmissionTokens(tokens)
	var h1 [40]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
	}
	var h2 [24]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var actLogits, sizeLogits [4]float32
	for i := range net.WAct {
		actLogits[i] = dot(net.WAct[i][:], h2[:], net.BAct[i])
		sizeLogits[i] = dot(net.WSize[i][:], h2[:], net.BSize[i])
	}
	act, actConf, err := classify(actLogits[:])
	if err != nil {
		return nil, err
	}
	sizeCls, _, err := classify(sizeLogits[:])
	if err != nil {
		return nil, err
	}
	splitProb, err := sigmoidF32(dot(net.WSplit[0][:], h2[:], net.BSplit[0]))
	if err != nil {
		return nil, err
	}

	// Hard safety masks: never shorten unknown, non-allowlisted, irrecoverable,
	// exact-content, partial/malformed, or urgent obligation results.
	validRef := (tokens[4] & 1) != 0
	exactReq := (tokens[4] & 2) != 0
	partialOrMal := (tokens[4] & 4) != 0
	urgentOblig := (tokens[4] & 8) != 0
	dupVer := (tokens[5] & 1) != 0
	hardLimit := (tokens[5] & 2) != 0
	allowlisted := (tokens[5] & 4) != 0

	mustRetain := tokens[0] == ContextAdmissionKindUnknown || !allowlisted || !validRef || exactReq || partialOrMal || urgentOblig
	if mustRetain {
		sizeCls = int(tokens[1])
		if hardLimit {
			act = ContextAdmissionBlockSplit
			splitProb = 1.0
		} else {
			act = ContextAdmissionFull
			splitProb = 0.0
		}
	} else {
		if act == ContextAdmissionBlockSplit && !hardLimit {
			act = ContextAdmissionExcerpt
		}
		if act == ContextAdmissionDedupeRef && !dupVer && tokens[0] != ContextAdmissionKindUnchangedRead {
			act = ContextAdmissionExcerpt
		}
		if act == ContextAdmissionFull {
			sizeCls = int(tokens[1])
		}
	}
	return []uint16{
		contextAdmissionOp,
		uint16(act),
		probToQ16(actConf),
		uint16(sizeCls),
		probToQ16(splitProb),
	}, nil
}

// ContextAdmission evaluates pre-inclusion typed admission over a signed Fari v1 stream.
func ContextAdmission(in ContextAdmissionInput) (ContextAdmissionResult, error) {
	if in.Kind < 0 || in.Kind > 5 ||
		in.SizeBin < 0 || in.SizeBin > 3 ||
		in.PressureBin < 0 || in.PressureBin > 3 ||
		in.BudgetBin < 0 || in.BudgetBin > 5 {
		return ContextAdmissionResult{}, errors.New("cogitamus: invalid context_admission_v1 features")
	}
	var flagsA, flagsB uint16
	if in.HasValidRef {
		flagsA |= 1
	}
	if in.IsExactRequest {
		flagsA |= 2
	}
	if in.IsPartialOrMalformed {
		flagsA |= 4
	}
	if in.HasUrgentObligation {
		flagsA |= 8
	}
	if in.IsDuplicateVersion {
		flagsB |= 1
	}
	if in.ExceedsHardLimit {
		flagsB |= 2
	}
	if in.Allowlisted {
		flagsB |= 4
	}
	f, err := consult(0, []uint16{
		contextAdmissionOp,
		uint16(in.Kind),
		uint16(in.SizeBin),
		uint16(in.PressureBin),
		uint16(in.BudgetBin),
		flagsA,
		flagsB,
	})
	if err != nil {
		return ContextAdmissionResult{}, err
	}
	if len(f.Tokens) != 5 || f.Tokens[0] != contextAdmissionOp || f.Tokens[1] > 3 || f.Tokens[3] > 3 {
		return ContextAdmissionResult{}, errors.New("cogitamus: invalid context_admission_v1 reply")
	}
	sp := float64(f.Tokens[4]) / 65535
	return ContextAdmissionResult{
		Receipt:        f.ID,
		Action:         int(f.Tokens[1]),
		Confidence:     float64(f.Tokens[2]) / 65535,
		SizeClass:      int(f.Tokens[3]),
		NeedsSplitProb: sp,
		NeedsSplit:     sp >= 0.5,
	}, nil
}

// ============================================================================
// 2. Multi-Horizon Value & Regret Specialist (context_value_v1)
// ============================================================================

type ContextValueInput struct {
	Tier             int // 0=L0..4=L4
	Kind             int // 0..5
	SizeBin          int // 0..3
	AgeLastUseBin    int // 0..3
	ReuseCountBin    int // 0..3
	LiveConsumersBin int // 0=zero, 1=one, 2=multi, 3=unknown/reopened
	DepDistanceBin   int // 0..3
	ErrorOrReworkBin int // 0..3
	CachePosBin      int // 0..2
	RestoreCostBin   int // 0..3
	Recoverable      bool
	Superseded       bool
	Pinned           bool
}

type ContextValueResult struct {
	Receipt          string
	Reuse1TurnProb   float64
	Reuse4TurnsProb  float64
	Reuse16TurnsProb float64
	MissRiskProb     float64
	RestoreCostClass int // 0..3
	RestoreCostConf  float64
	KeepRecommended  bool
}

type contextValueNetwork struct {
	W1       [48][45]float32
	B1       [48]float32
	W2       [32][48]float32
	B2       [32]float32
	WR1      [1][32]float32
	BR1      [1]float32
	WR4      [1][32]float32
	BR4      [1]float32
	WR16     [1][32]float32
	BR16     [1]float32
	WMiss    [1][32]float32
	BMiss    [1]float32
	WRestore [4][32]float32
	BRestore [4]float32
}

var contextValueModel = sync.OnceValue(func() *contextValueNetwork {
	return taperWeights[contextValueNetwork](contextValueCheckpoint)
})

func validateContextValueTokens(t []uint16) error {
	if len(t) != 11 {
		return errors.New("cogitamus: invalid context_value_v1 token length")
	}
	if t[0] > 4 || t[1] > 5 || t[2] > 3 || t[3] > 3 || t[4] > 3 ||
		t[5] > 3 || t[6] > 3 || t[7] > 3 || t[8] > 2 || t[9] > 3 || t[10] > 7 {
		return errors.New("cogitamus: invalid context_value_v1 token range")
	}
	return nil
}

func encodeContextValueTokens(t []uint16) [45]float32 {
	var x [45]float32
	x[t[0]] = 1
	x[5+t[1]] = 1
	x[11+t[2]] = 1
	x[15+t[3]] = 1
	x[19+t[4]] = 1
	x[23+t[5]] = 1
	x[27+t[6]] = 1
	x[31+t[7]] = 1
	x[35+t[8]] = 1
	x[38+t[9]] = 1
	for b := 0; b < 3; b++ {
		x[42+b] = float32((t[10] >> b) & 1)
	}
	return x
}

func predictContextValue(tokens []uint16) ([]uint16, error) {
	if err := validateContextValueTokens(tokens); err != nil {
		return nil, err
	}
	net := contextValueModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_value_v1 weights")
	}
	x := encodeContextValueTokens(tokens)
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
	}
	var h2 [32]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	r1, err := sigmoidF32(dot(net.WR1[0][:], h2[:], net.BR1[0]))
	if err != nil {
		return nil, err
	}
	r4, err := sigmoidF32(dot(net.WR4[0][:], h2[:], net.BR4[0]))
	if err != nil {
		return nil, err
	}
	r16, err := sigmoidF32(dot(net.WR16[0][:], h2[:], net.BR16[0]))
	if err != nil {
		return nil, err
	}
	miss, err := sigmoidF32(dot(net.WMiss[0][:], h2[:], net.BMiss[0]))
	if err != nil {
		return nil, err
	}
	var rLogits [4]float32
	for i := range net.WRestore {
		rLogits[i] = dot(net.WRestore[i][:], h2[:], net.BRestore[i])
	}
	rCls, rConf, err := classify(rLogits[:])
	if err != nil {
		return nil, err
	}

	// Enforce horizon monotonicity and L0/pinned & irrecoverability invariants.
	r4 = max(r4, r1)
	r16 = max(r16, r4)
	recoverable := (tokens[10] & 1) != 0
	pinned := (tokens[10] & 4) != 0
	if !recoverable {
		rCls = 3
		if tokens[5] > 0 {
			miss = max(miss, 0.85)
		}
	}
	if pinned || tokens[0] == 0 {
		miss = max(miss, 0.98)
		r16 = max(r16, 0.95)
	}
	if tokens[5] == 3 { // unknown/reopened live consumer
		miss = max(miss, 0.75)
	}

	return []uint16{
		contextValueOp,
		probToQ16(r1),
		probToQ16(r4),
		probToQ16(r16),
		probToQ16(miss),
		uint16(rCls),
		probToQ16(rConf),
	}, nil
}

// ContextValue estimates multi-horizon reuse, miss risk, and restore cost over Fari v1.
func ContextValue(in ContextValueInput) (ContextValueResult, error) {
	if in.Tier < 0 || in.Tier > 4 ||
		in.Kind < 0 || in.Kind > 5 ||
		in.SizeBin < 0 || in.SizeBin > 3 ||
		in.AgeLastUseBin < 0 || in.AgeLastUseBin > 3 ||
		in.ReuseCountBin < 0 || in.ReuseCountBin > 3 ||
		in.LiveConsumersBin < 0 || in.LiveConsumersBin > 3 ||
		in.DepDistanceBin < 0 || in.DepDistanceBin > 3 ||
		in.ErrorOrReworkBin < 0 || in.ErrorOrReworkBin > 3 ||
		in.CachePosBin < 0 || in.CachePosBin > 2 ||
		in.RestoreCostBin < 0 || in.RestoreCostBin > 3 {
		return ContextValueResult{}, errors.New("cogitamus: invalid context_value_v1 features")
	}
	var flags uint16
	if in.Recoverable {
		flags |= 1
	}
	if in.Superseded {
		flags |= 2
	}
	if in.Pinned {
		flags |= 4
	}
	f, err := consult(0, []uint16{
		contextValueOp,
		uint16(in.Tier),
		uint16(in.Kind),
		uint16(in.SizeBin),
		uint16(in.AgeLastUseBin),
		uint16(in.ReuseCountBin),
		uint16(in.LiveConsumersBin),
		uint16(in.DepDistanceBin),
		uint16(in.ErrorOrReworkBin),
		uint16(in.CachePosBin),
		uint16(in.RestoreCostBin),
		flags,
	})
	if err != nil {
		return ContextValueResult{}, err
	}
	if len(f.Tokens) != 7 || f.Tokens[0] != contextValueOp || f.Tokens[5] > 3 {
		return ContextValueResult{}, errors.New("cogitamus: invalid context_value_v1 reply")
	}
	r1 := float64(f.Tokens[1]) / 65535
	r4 := float64(f.Tokens[2]) / 65535
	r16 := float64(f.Tokens[3]) / 65535
	miss := float64(f.Tokens[4]) / 65535
	return ContextValueResult{
		Receipt:          f.ID,
		Reuse1TurnProb:   r1,
		Reuse4TurnsProb:  r4,
		Reuse16TurnsProb: r16,
		MissRiskProb:     miss,
		RestoreCostClass: int(f.Tokens[5]),
		RestoreCostConf:  float64(f.Tokens[6]) / 65535,
		KeepRecommended:  miss >= 0.45 || r16 >= 0.60,
	}, nil
}

// ============================================================================
// 3. Context Working-Set Taper Specialist (context_taper_v1)
// ============================================================================

const (
	ContextTaperKeep    = 0
	ContextTaperDefer   = 1
	ContextTaperPrune   = 2
	ContextTaperCompact = 3
	ContextTaperRotate  = 4
)

type ContextTaperInput struct {
	ContextBin         int // 0..3
	CacheState         int // 0=warm_bust_risk, 1=cold, 2=warm_preserved
	KVEconBin          int // 0..4 (KVEconUnknown..KVEconHugeWin)
	RemainingCallsBin  int // 0..2
	DormantGroupBin    int // 0..3
	ErrorOrDissentBin  int // 0..3
	BudgetBin          int // 0..5
	QuotaBin           int // 0..3
	StakesBin          int // 0..3
	IsCleanBoundary    bool
	HasRecoverablePath bool
	HasCoverageGap     bool
	CallMetered        bool
	CanPrune           bool
	CanNativeCompact   bool
	CanRotate          bool
}

type ContextTaperResult struct {
	Receipt     string
	Action      int // 0=keep, 1=defer, 2=prune, 3=compact, 4=rotate
	Confidence  float64
	Urgency     int // 0..3
	UrgencyConf float64
}

func (r ContextTaperResult) ActionName() string {
	switch r.Action {
	case ContextTaperDefer:
		return "defer"
	case ContextTaperPrune:
		return "prune"
	case ContextTaperCompact:
		return "compact"
	case ContextTaperRotate:
		return "rotate"
	default:
		return "keep"
	}
}

type contextTaperNetwork struct {
	W1   [48][44]float32
	B1   [48]float32
	W2   [32][48]float32
	B2   [32]float32
	WAct [5][32]float32
	BAct [5]float32
	WUrg [4][32]float32
	BUrg [4]float32
}

var contextTaperModel = sync.OnceValue(func() *contextTaperNetwork {
	return taperWeights[contextTaperNetwork](contextTaperCheckpoint)
})

func validateContextTaperTokens(t []uint16) error {
	if len(t) != 11 {
		return errors.New("cogitamus: invalid context_taper_v1 token length")
	}
	if t[0] > 3 || t[1] > 2 || t[2] > 4 || t[3] > 2 || t[4] > 3 ||
		t[5] > 3 || t[6] > 5 || t[7] > 3 || t[8] > 3 || t[9] > 15 || t[10] > 7 {
		return errors.New("cogitamus: invalid context_taper_v1 token range")
	}
	return nil
}

func encodeContextTaperTokens(t []uint16) [44]float32 {
	var x [44]float32
	x[t[0]] = 1
	x[4+t[1]] = 1
	x[7+t[2]] = 1
	x[12+t[3]] = 1
	x[15+t[4]] = 1
	x[19+t[5]] = 1
	x[23+t[6]] = 1
	x[29+t[7]] = 1
	x[33+t[8]] = 1
	for b := 0; b < 4; b++ {
		x[37+b] = float32((t[9] >> b) & 1)
	}
	for b := 0; b < 3; b++ {
		x[41+b] = float32((t[10] >> b) & 1)
	}
	return x
}

func predictContextTaper(tokens []uint16) ([]uint16, error) {
	if err := validateContextTaperTokens(tokens); err != nil {
		return nil, err
	}
	net := contextTaperModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_taper_v1 weights")
	}
	x := encodeContextTaperTokens(tokens)
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
	}
	var h2 [32]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var actLogits [5]float32
	for i := range net.WAct {
		actLogits[i] = dot(net.WAct[i][:], h2[:], net.BAct[i])
	}
	act, actConf, err := classify(actLogits[:])
	if err != nil {
		return nil, err
	}
	var urgLogits [4]float32
	for i := range net.WUrg {
		urgLogits[i] = dot(net.WUrg[i][:], h2[:], net.BUrg[i])
	}
	urg, urgConf, err := classify(urgLogits[:])
	if err != nil {
		return nil, err
	}

	// Hard safety masks: completeness, reversibility, boundary cleanliness, and capability gating.
	cleanB := (tokens[9] & 1) != 0
	recov := (tokens[9] & 2) != 0
	covGap := (tokens[9] & 4) != 0
	callMet := (tokens[9] & 8) != 0
	canPrune := (tokens[10] & 1) != 0
	canCompact := (tokens[10] & 2) != 0
	canRotate := (tokens[10] & 4) != 0

	if covGap || !recov || tokens[5] >= 2 {
		act = ContextTaperKeep
		urg = 0
	} else {
		if !cleanB && (act == ContextTaperCompact || act == ContextTaperRotate) {
			act = ContextTaperDefer
		}
		if callMet && act == ContextTaperCompact {
			act = ContextTaperKeep
		}
		if (act == ContextTaperPrune && !canPrune) ||
			(act == ContextTaperCompact && !canCompact) ||
			(act == ContextTaperRotate && !canRotate) {
			act = ContextTaperKeep
		}
	}
	return []uint16{
		contextTaperOp,
		uint16(act),
		probToQ16(actConf),
		uint16(urg),
		probToQ16(urgConf),
	}, nil
}

// ContextTaper evaluates post-turn working-set transitions over a signed Fari v1 stream.
func ContextTaper(in ContextTaperInput) (ContextTaperResult, error) {
	if in.ContextBin < 0 || in.ContextBin > 3 ||
		in.CacheState < 0 || in.CacheState > 2 ||
		in.KVEconBin < 0 || in.KVEconBin > 4 ||
		in.RemainingCallsBin < 0 || in.RemainingCallsBin > 2 ||
		in.DormantGroupBin < 0 || in.DormantGroupBin > 3 ||
		in.ErrorOrDissentBin < 0 || in.ErrorOrDissentBin > 3 ||
		in.BudgetBin < 0 || in.BudgetBin > 5 ||
		in.QuotaBin < 0 || in.QuotaBin > 3 ||
		in.StakesBin < 0 || in.StakesBin > 3 {
		return ContextTaperResult{}, errors.New("cogitamus: invalid context_taper_v1 features")
	}
	var stateFlags, capFlags uint16
	if in.IsCleanBoundary {
		stateFlags |= 1
	}
	if in.HasRecoverablePath {
		stateFlags |= 2
	}
	if in.HasCoverageGap {
		stateFlags |= 4
	}
	if in.CallMetered {
		stateFlags |= 8
	}
	if in.CanPrune {
		capFlags |= 1
	}
	if in.CanNativeCompact {
		capFlags |= 2
	}
	if in.CanRotate {
		capFlags |= 4
	}
	f, err := consult(0, []uint16{
		contextTaperOp,
		uint16(in.ContextBin),
		uint16(in.CacheState),
		uint16(in.KVEconBin),
		uint16(in.RemainingCallsBin),
		uint16(in.DormantGroupBin),
		uint16(in.ErrorOrDissentBin),
		uint16(in.BudgetBin),
		uint16(in.QuotaBin),
		uint16(in.StakesBin),
		stateFlags,
		capFlags,
	})
	if err != nil {
		return ContextTaperResult{}, err
	}
	if len(f.Tokens) != 5 || f.Tokens[0] != contextTaperOp || f.Tokens[1] > 4 || f.Tokens[3] > 3 {
		return ContextTaperResult{}, errors.New("cogitamus: invalid context_taper_v1 reply")
	}
	return ContextTaperResult{
		Receipt:     f.ID,
		Action:      int(f.Tokens[1]),
		Confidence:  float64(f.Tokens[2]) / 65535,
		Urgency:     int(f.Tokens[3]),
		UrgencyConf: float64(f.Tokens[4]) / 65535,
	}, nil
}

// ============================================================================
// 4. Evidence Restoration Specialist (context_restore_v1)
// ============================================================================

const (
	ContextRestoreAbstain     = 0
	ContextRestoreAdvised     = 1
	ContextRestoreImmediate   = 2
	ContextRestoreWidenAndPin = 3
)

type ContextRestoreInput struct {
	RepeatedMissCount     int // 0..3
	SizeBin               int // 0..3
	BudgetHeadroomBin     int // 0=none, 1=tight, 2=adequate, 3=plenty
	PriorTrustClass       int // 0..3
	ExplicitRequest       bool
	Authorized            bool
	VersionExact          bool
	ExpiredOrMissing      bool
	InCooldown            bool
	CheckFailureOrDissent bool
	RepeatedReadSignal    bool
}

type ContextRestoreResult struct {
	Receipt             string
	Action              int // 0=abstain, 1=advised, 2=immediate, 3=widen_and_pin
	Confidence          float64
	PriorityRank        int // 0..3
	RankConf            float64
	DisableEvictionProb float64
	DisableEviction     bool
}

func (r ContextRestoreResult) ActionName() string {
	switch r.Action {
	case ContextRestoreAdvised:
		return "advised"
	case ContextRestoreImmediate:
		return "immediate"
	case ContextRestoreWidenAndPin:
		return "widen_and_pin"
	default:
		return "abstain"
	}
}

type contextRestoreNetwork struct {
	W1     [32][23]float32
	B1     [32]float32
	W2     [24][32]float32
	B2     [24]float32
	WAct   [4][24]float32
	BAct   [4]float32
	WRank  [4][24]float32
	BRank  [4]float32
	WWiden [1][24]float32
	BWiden [1]float32
}

var contextRestoreModel = sync.OnceValue(func() *contextRestoreNetwork {
	return taperWeights[contextRestoreNetwork](contextRestoreCheckpoint)
})

func validateContextRestoreTokens(t []uint16) error {
	if len(t) != 6 {
		return errors.New("cogitamus: invalid context_restore_v1 token length")
	}
	if t[0] > 3 || t[1] > 3 || t[2] > 3 || t[3] > 3 || t[4] > 15 || t[5] > 7 {
		return errors.New("cogitamus: invalid context_restore_v1 token range")
	}
	return nil
}

func encodeContextRestoreTokens(t []uint16) [23]float32 {
	var x [23]float32
	x[t[0]] = 1
	x[4+t[1]] = 1
	x[8+t[2]] = 1
	x[12+t[3]] = 1
	for b := 0; b < 4; b++ {
		x[16+b] = float32((t[4] >> b) & 1)
	}
	for b := 0; b < 3; b++ {
		x[20+b] = float32((t[5] >> b) & 1)
	}
	return x
}

func predictContextRestore(tokens []uint16) ([]uint16, error) {
	if err := validateContextRestoreTokens(tokens); err != nil {
		return nil, err
	}
	net := contextRestoreModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_restore_v1 weights")
	}
	x := encodeContextRestoreTokens(tokens)
	var h1 [32]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
	}
	var h2 [24]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var actLogits, rankLogits [4]float32
	for i := range net.WAct {
		actLogits[i] = dot(net.WAct[i][:], h2[:], net.BAct[i])
		rankLogits[i] = dot(net.WRank[i][:], h2[:], net.BRank[i])
	}
	act, actConf, err := classify(actLogits[:])
	if err != nil {
		return nil, err
	}
	rank, rankConf, err := classify(rankLogits[:])
	if err != nil {
		return nil, err
	}
	widenProb, err := sigmoidF32(dot(net.WWiden[0][:], h2[:], net.BWiden[0]))
	if err != nil {
		return nil, err
	}

	// Hard authorization & validity masks: model advice can never grant access,
	// materialize expired/missing versions, or bypass cooldowns on implicit reads.
	explicit := (tokens[4] & 1) != 0
	authorized := (tokens[4] & 2) != 0
	versionExact := (tokens[4] & 4) != 0
	expiredOrMissing := (tokens[4] & 8) != 0
	inCooldown := (tokens[5] & 1) != 0
	checkFail := (tokens[5] & 2) != 0

	if !authorized || !versionExact || expiredOrMissing {
		act = ContextRestoreAbstain
		rank = 0
		widenProb = 0
	} else if inCooldown && !explicit {
		act = ContextRestoreAbstain
		rank = 0
	} else if tokens[2] == 0 && !explicit && !checkFail {
		act = ContextRestoreAbstain
		rank = 0
	}
	if act == ContextRestoreAbstain {
		rank = 0
	}

	return []uint16{
		contextRestoreOp,
		uint16(act),
		probToQ16(actConf),
		uint16(rank),
		probToQ16(rankConf),
		probToQ16(widenProb),
	}, nil
}

// ContextRestore ranks permitted evidence for restoration over a signed Fari v1 stream.
func ContextRestore(in ContextRestoreInput) (ContextRestoreResult, error) {
	if in.RepeatedMissCount < 0 || in.RepeatedMissCount > 3 ||
		in.SizeBin < 0 || in.SizeBin > 3 ||
		in.BudgetHeadroomBin < 0 || in.BudgetHeadroomBin > 3 ||
		in.PriorTrustClass < 0 || in.PriorTrustClass > 3 {
		return ContextRestoreResult{}, errors.New("cogitamus: invalid context_restore_v1 features")
	}
	var authFlags, sigFlags uint16
	if in.ExplicitRequest {
		authFlags |= 1
	}
	if in.Authorized {
		authFlags |= 2
	}
	if in.VersionExact {
		authFlags |= 4
	}
	if in.ExpiredOrMissing {
		authFlags |= 8
	}
	if in.InCooldown {
		sigFlags |= 1
	}
	if in.CheckFailureOrDissent {
		sigFlags |= 2
	}
	if in.RepeatedReadSignal {
		sigFlags |= 4
	}
	f, err := consult(0, []uint16{
		contextRestoreOp,
		uint16(in.RepeatedMissCount),
		uint16(in.SizeBin),
		uint16(in.BudgetHeadroomBin),
		uint16(in.PriorTrustClass),
		authFlags,
		sigFlags,
	})
	if err != nil {
		return ContextRestoreResult{}, err
	}
	if len(f.Tokens) != 6 || f.Tokens[0] != contextRestoreOp || f.Tokens[1] > 3 || f.Tokens[3] > 3 {
		return ContextRestoreResult{}, errors.New("cogitamus: invalid context_restore_v1 reply")
	}
	wp := float64(f.Tokens[5]) / 65535
	return ContextRestoreResult{
		Receipt:             f.ID,
		Action:              int(f.Tokens[1]),
		Confidence:          float64(f.Tokens[2]) / 65535,
		PriorityRank:        int(f.Tokens[3]),
		RankConf:            float64(f.Tokens[4]) / 65535,
		DisableEvictionProb: wp,
		DisableEviction:     wp >= 0.5,
	}, nil
}

// ============================================================================
// 5. Worker Affinity Specialist (context_affinity_v1)
// ============================================================================

const (
	ContextAffinityFreshDispatch    = 0
	ContextAffinityReuseDirect      = 1
	ContextAffinityReuseProjected   = 2
	ContextAffinityAbstainFairness  = 3
)

type ContextAffinityInput struct {
	OverlapBin          int // 0..3
	StaleBaggageBin     int // 0..3
	CacheCompatBin      int // 0..2
	StartupCostBin      int // 0..3
	QueueDelayBin       int // 0..3 (3=starvation_risk)
	ProjectedSavingsBin int // 0..3
	Eligible            bool
	HasCoverage         bool
	ModelPinMatch       bool
}

type ContextAffinityResult struct {
	Receipt             string
	Choice              int // 0=fresh, 1=reuse_direct, 2=reuse_projected, 3=abstain_fairness
	Confidence          float64
	PredictedSavingsBin int // 0..3
	SavingsConf         float64
	RiskProb            float64
	HighRisk            bool
}

func (r ContextAffinityResult) ChoiceName() string {
	switch r.Choice {
	case ContextAffinityReuseDirect:
		return "reuse_direct"
	case ContextAffinityReuseProjected:
		return "reuse_projected"
	case ContextAffinityAbstainFairness:
		return "abstain_fairness"
	default:
		return "fresh_dispatch"
	}
}

type contextAffinityNetwork struct {
	W1      [32][26]float32
	B1      [32]float32
	W2      [24][32]float32
	B2      [24]float32
	WChoice [4][24]float32
	BChoice [4]float32
	WSave   [4][24]float32
	BSave   [4]float32
	WRisk   [1][24]float32
	BRisk   [1]float32
}

var contextAffinityModel = sync.OnceValue(func() *contextAffinityNetwork {
	return taperWeights[contextAffinityNetwork](contextAffinityCheckpoint)
})

func validateContextAffinityTokens(t []uint16) error {
	if len(t) != 7 {
		return errors.New("cogitamus: invalid context_affinity_v1 token length")
	}
	if t[0] > 3 || t[1] > 3 || t[2] > 2 || t[3] > 3 || t[4] > 3 || t[5] > 3 || t[6] > 7 {
		return errors.New("cogitamus: invalid context_affinity_v1 token range")
	}
	return nil
}

func encodeContextAffinityTokens(t []uint16) [26]float32 {
	var x [26]float32
	x[t[0]] = 1
	x[4+t[1]] = 1
	x[8+t[2]] = 1
	x[11+t[3]] = 1
	x[15+t[4]] = 1
	x[19+t[5]] = 1
	for b := 0; b < 3; b++ {
		x[23+b] = float32((t[6] >> b) & 1)
	}
	return x
}

func predictContextAffinity(tokens []uint16) ([]uint16, error) {
	if err := validateContextAffinityTokens(tokens); err != nil {
		return nil, err
	}
	net := contextAffinityModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_affinity_v1 weights")
	}
	x := encodeContextAffinityTokens(tokens)
	var h1 [32]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
	}
	var h2 [24]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var chLogits, savLogits [4]float32
	for i := range net.WChoice {
		chLogits[i] = dot(net.WChoice[i][:], h2[:], net.BChoice[i])
		savLogits[i] = dot(net.WSave[i][:], h2[:], net.BSave[i])
	}
	choice, chConf, err := classify(chLogits[:])
	if err != nil {
		return nil, err
	}
	savBin, savConf, err := classify(savLogits[:])
	if err != nil {
		return nil, err
	}
	riskProb, err := sigmoidF32(dot(net.WRisk[0][:], h2[:], net.BRisk[0]))
	if err != nil {
		return nil, err
	}

	// Hard eligibility, coverage, pin-match, and starvation masks.
	eligible := (tokens[6] & 1) != 0
	hasCoverage := (tokens[6] & 2) != 0
	pinMatch := (tokens[6] & 4) != 0
	if !eligible || !hasCoverage || !pinMatch {
		choice = ContextAffinityAbstainFairness
		savBin = 0
		riskProb = 1.0
	} else if tokens[4] == 3 && (choice == ContextAffinityReuseDirect || choice == ContextAffinityReuseProjected) {
		choice = ContextAffinityFreshDispatch
		savBin = 0
	}

	return []uint16{
		contextAffinityOp,
		uint16(choice),
		probToQ16(chConf),
		uint16(savBin),
		probToQ16(riskProb),
		probToQ16(savConf),
	}, nil
}

// ContextAffinity scores eligible worker placement vs fresh dispatch over Fari v1.
func ContextAffinity(in ContextAffinityInput) (ContextAffinityResult, error) {
	if in.OverlapBin < 0 || in.OverlapBin > 3 ||
		in.StaleBaggageBin < 0 || in.StaleBaggageBin > 3 ||
		in.CacheCompatBin < 0 || in.CacheCompatBin > 2 ||
		in.StartupCostBin < 0 || in.StartupCostBin > 3 ||
		in.QueueDelayBin < 0 || in.QueueDelayBin > 3 ||
		in.ProjectedSavingsBin < 0 || in.ProjectedSavingsBin > 3 {
		return ContextAffinityResult{}, errors.New("cogitamus: invalid context_affinity_v1 features")
	}
	var flags uint16
	if in.Eligible {
		flags |= 1
	}
	if in.HasCoverage {
		flags |= 2
	}
	if in.ModelPinMatch {
		flags |= 4
	}
	f, err := consult(0, []uint16{
		contextAffinityOp,
		uint16(in.OverlapBin),
		uint16(in.StaleBaggageBin),
		uint16(in.CacheCompatBin),
		uint16(in.StartupCostBin),
		uint16(in.QueueDelayBin),
		uint16(in.ProjectedSavingsBin),
		flags,
	})
	if err != nil {
		return ContextAffinityResult{}, err
	}
	if len(f.Tokens) != 6 || f.Tokens[0] != contextAffinityOp || f.Tokens[1] > 3 || f.Tokens[3] > 3 {
		return ContextAffinityResult{}, errors.New("cogitamus: invalid context_affinity_v1 reply")
	}
	rp := float64(f.Tokens[4]) / 65535
	return ContextAffinityResult{
		Receipt:             f.ID,
		Choice:              int(f.Tokens[1]),
		Confidence:          float64(f.Tokens[2]) / 65535,
		PredictedSavingsBin: int(f.Tokens[3]),
		RiskProb:            rp,
		HighRisk:            rp >= 0.5,
		SavingsConf:         float64(f.Tokens[5]) / 65535,
	}, nil
}

// ============================================================================
// 6. Joint Model + Effort + Context Arbiter V2 (context_arbiter_v2)
// ============================================================================

const (
	ContextArbiterHold            = 0
	ContextArbiterAdmitOnly       = 1
	ContextArbiterContextStep     = 2
	ContextArbiterModelStep       = 3
	ContextArbiterJointTransition = 4
	ContextArbiterRestore         = 5
	ContextArbiterRescueEscalate  = 6
)

const (
	ContextArmMaskM = 1 << 0 // Model/effort tapering allowed
	ContextArmMaskC = 1 << 1 // Post-admission context transitions allowed
	ContextArmMaskA = 1 << 2 // Pre-inclusion admission allowed
)

type ContextArbiterV2Input struct {
	ArmMask           int // 0..7 bitmask (M=1, C=2, A=4)
	AdmissionProp     int // 0..3
	ContextTaperProp  int // 0..4
	ModelTaperProp    int // 0..3
	JointBreakEvenBin int // 0..4 (KVEconUnknown..KVEconHugeWin)
	BudgetBin         int // 0..5
	QuotaBin          int // 0..3
	DistressBin       int // 0..3
	StakesBin         int // 0..3
	RestoreUrgent     bool
	HasCoverageGap    bool
	IsCleanBoundary   bool
	IsCallMetered     bool
	CanEscalate       bool
}

type ContextArbiterV2Result struct {
	Receipt    string
	Directive  int // 0..6
	Confidence float64
	TierCap    int // 1..4
	EffortCap  int // 0..3
}

func (r ContextArbiterV2Result) DirectiveName() string {
	switch r.Directive {
	case ContextArbiterAdmitOnly:
		return "admit_only"
	case ContextArbiterContextStep:
		return "context_step"
	case ContextArbiterModelStep:
		return "model_step"
	case ContextArbiterJointTransition:
		return "joint_transition"
	case ContextArbiterRestore:
		return "restore"
	case ContextArbiterRescueEscalate:
		return "rescue_escalate"
	default:
		return "hold"
	}
}

type contextArbiterV2Network struct {
	W1   [48][44]float32
	B1   [48]float32
	W2   [32][48]float32
	B2   [32]float32
	WDir [7][32]float32
	BDir [7]float32
	WCap [4][32]float32
	BCap [4]float32
	WEff [4][32]float32
	BEff [4]float32
}

var contextArbiterV2Model = sync.OnceValue(func() *contextArbiterV2Network {
	return taperWeights[contextArbiterV2Network](contextArbiterV2Checkpoint)
})

func validateContextArbiterV2Tokens(t []uint16) error {
	if len(t) != 10 {
		return errors.New("cogitamus: invalid context_arbiter_v2 token length")
	}
	if t[0] > 7 || t[1] > 3 || t[2] > 4 || t[3] > 3 || t[4] > 4 ||
		t[5] > 5 || t[6] > 3 || t[7] > 3 || t[8] > 3 || t[9] > 31 {
		return errors.New("cogitamus: invalid context_arbiter_v2 token range")
	}
	return nil
}

func encodeContextArbiterV2Tokens(t []uint16) [44]float32 {
	var x [44]float32
	for b := 0; b < 3; b++ {
		x[b] = float32((t[0] >> b) & 1)
	}
	x[3+t[1]] = 1
	x[7+t[2]] = 1
	x[12+t[3]] = 1
	x[16+t[4]] = 1
	x[21+t[5]] = 1
	x[27+t[6]] = 1
	x[31+t[7]] = 1
	x[35+t[8]] = 1
	for b := 0; b < 5; b++ {
		x[39+b] = float32((t[9] >> b) & 1)
	}
	return x
}

func predictContextArbiterV2(tokens []uint16) ([]uint16, error) {
	if err := validateContextArbiterV2Tokens(tokens); err != nil {
		return nil, err
	}
	net := contextArbiterV2Model()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_arbiter_v2 weights")
	}
	x := encodeContextArbiterV2Tokens(tokens)
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x[:], net.B1[i]))
	}
	var h2 [32]float32
	for i := range net.W2 {
		h2[i] = max(0, dot(net.W2[i][:], h1[:], net.B2[i]))
	}
	var dirLogits [7]float32
	for i := range net.WDir {
		dirLogits[i] = dot(net.WDir[i][:], h2[:], net.BDir[i])
	}
	dir, dirConf, err := classify(dirLogits[:])
	if err != nil {
		return nil, err
	}
	var capLogits, effLogits [4]float32
	for i := range net.WCap {
		capLogits[i] = dot(net.WCap[i][:], h2[:], net.BCap[i])
		effLogits[i] = dot(net.WEff[i][:], h2[:], net.BEff[i])
	}
	capIdx, _, err := classify(capLogits[:])
	if err != nil {
		return nil, err
	}
	eff, _, err := classify(effLogits[:])
	if err != nil {
		return nil, err
	}
	capRank := capIdx + 1

	// Hard safety, restore-precedence, coverage, clean-boundary, and factorial arm masks.
	allowM := (tokens[0] & ContextArmMaskM) != 0
	allowC := (tokens[0] & ContextArmMaskC) != 0
	allowA := (tokens[0] & ContextArmMaskA) != 0
	restoreUrgent := (tokens[9] & 1) != 0
	covGap := (tokens[9] & 2) != 0
	cleanB := (tokens[9] & 4) != 0
	callMet := (tokens[9] & 8) != 0
	canEsc := (tokens[9] & 16) != 0

	if tokens[8] == 3 || tokens[7] >= 2 {
		capRank = 4
		if eff < 2 {
			eff = 2
		}
	}

	switch {
	case restoreUrgent:
		dir = ContextArbiterRestore
		if eff < 2 {
			eff = 2
		}
	case tokens[7] >= 2 && canEsc:
		dir = ContextArbiterRescueEscalate
		capRank = 4
		eff = 3
	case tokens[7] >= 2:
		dir = ContextArbiterHold
		capRank = 4
	default:
		if covGap || (!cleanB && tokens[2] >= ContextTaperCompact) || (callMet && tokens[2] == ContextTaperCompact) {
			if dir == ContextArbiterContextStep {
				dir = ContextArbiterHold
			} else if dir == ContextArbiterJointTransition {
				if allowM && (tokens[3] == TaperActionThinking || tokens[3] == TaperActionModel) {
					dir = ContextArbiterModelStep
				} else {
					dir = ContextArbiterHold
				}
			}
		}
		if dir == ContextArbiterAdmitOnly && !allowA {
			dir = ContextArbiterHold
		}
		if dir == ContextArbiterContextStep && !allowC {
			dir = ContextArbiterHold
		}
		if dir == ContextArbiterModelStep && (!allowM || tokens[8] == 3) {
			dir = ContextArbiterHold
		}
		if dir == ContextArbiterJointTransition {
			switch {
			case !allowM && !allowC:
				dir = ContextArbiterHold
			case !allowM || tokens[8] == 3:
				if allowC {
					dir = ContextArbiterContextStep
				} else {
					dir = ContextArbiterHold
				}
			case !allowC:
				dir = ContextArbiterModelStep
			}
		}
		if dir == ContextArbiterRescueEscalate && !canEsc {
			dir = ContextArbiterHold
		}
	}

	return []uint16{
		contextArbiterV2Op,
		uint16(dir),
		probToQ16(dirConf),
		uint16(capRank),
		uint16(eff),
	}, nil
}

// ContextArbitrateV2 mediates joint model, effort, and context actions over Fari v1.
func ContextArbitrateV2(in ContextArbiterV2Input) (ContextArbiterV2Result, error) {
	if in.ArmMask < 0 || in.ArmMask > 7 ||
		in.AdmissionProp < 0 || in.AdmissionProp > 3 ||
		in.ContextTaperProp < 0 || in.ContextTaperProp > 4 ||
		in.ModelTaperProp < 0 || in.ModelTaperProp > 3 ||
		in.JointBreakEvenBin < 0 || in.JointBreakEvenBin > 4 ||
		in.BudgetBin < 0 || in.BudgetBin > 5 ||
		in.QuotaBin < 0 || in.QuotaBin > 3 ||
		in.DistressBin < 0 || in.DistressBin > 3 ||
		in.StakesBin < 0 || in.StakesBin > 3 {
		return ContextArbiterV2Result{}, errors.New("cogitamus: invalid context_arbiter_v2 features")
	}
	var flags uint16
	if in.RestoreUrgent {
		flags |= 1
	}
	if in.HasCoverageGap {
		flags |= 2
	}
	if in.IsCleanBoundary {
		flags |= 4
	}
	if in.IsCallMetered {
		flags |= 8
	}
	if in.CanEscalate {
		flags |= 16
	}
	f, err := consult(0, []uint16{
		contextArbiterV2Op,
		uint16(in.ArmMask),
		uint16(in.AdmissionProp),
		uint16(in.ContextTaperProp),
		uint16(in.ModelTaperProp),
		uint16(in.JointBreakEvenBin),
		uint16(in.BudgetBin),
		uint16(in.QuotaBin),
		uint16(in.DistressBin),
		uint16(in.StakesBin),
		flags,
	})
	if err != nil {
		return ContextArbiterV2Result{}, err
	}
	if len(f.Tokens) != 5 || f.Tokens[0] != contextArbiterV2Op || f.Tokens[1] > 6 || f.Tokens[3] < 1 || f.Tokens[3] > 4 || f.Tokens[4] > 3 {
		return ContextArbiterV2Result{}, errors.New("cogitamus: invalid context_arbiter_v2 reply")
	}
	return ContextArbiterV2Result{
		Receipt:    f.ID,
		Directive:  int(f.Tokens[1]),
		Confidence: float64(f.Tokens[2]) / 65535,
		TierCap:    int(f.Tokens[3]),
		EffortCap:  int(f.Tokens[4]),
	}, nil
}
