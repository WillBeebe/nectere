package cogitamus

import (
	_ "embed"
	"errors"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/routingf5"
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

// Model IDs binding each Context Elasticity specialist version and active weights.
func ContextAdmissionModelID() string { return contextAdmissionSlot.modelID() }
func ContextValueModelID() string     { return contextValueSlot.modelID() }
func ContextTaperModelID() string     { return contextTaperSlot.modelID() }
func ContextRestoreModelID() string   { return contextRestoreSlot.modelID() }
func ContextAffinityModelID() string  { return contextAffinitySlot.modelID() }
func ContextArbiterV2ModelID() string { return contextArbiterV2Slot.modelID() }

func probToQ16(p float64) uint16 {
	return routingf5.ProbToQ16(p)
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
	return routingf5.ContextAdmissionActionName(int64(r.Action))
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

var contextAdmissionSlot = newF32Slot[contextAdmissionNetwork](
	"context_admission_v1.f32",
	contextAdmissionCheckpoint,
	"nectere/cogitamus/context_admission/v1: (kind,size,press,budget,flagsA,flagsB)->(act,conf,size_cls,split_prob)",
	"cogitamus-context-admission-v1-",
	func(raw []byte) (*contextAdmissionNetwork, error) {
		return decodeTaperModel[contextAdmissionNetwork]("context_admission_v1", raw)
	},
)

func contextAdmissionModel() *contextAdmissionNetwork { return contextAdmissionSlot.get() }

func validateContextAdmissionTokens(t []uint16) error {
	return checkF5Tokens(t, routingf5.ValidateContextAdmissionTokens,
		"cogitamus: invalid context_admission_v1 token length",
		"cogitamus: invalid context_admission_v1 token range")
}

func predictContextAdmission(tokens []uint16) ([]uint16, error) {
	if err := validateContextAdmissionTokens(tokens); err != nil {
		return nil, err
	}
	net := contextAdmissionModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_admission_v1 weights")
	}
	x := f64ToF32(routingf5.EncodeContextAdmissionTokens(tokens))
	var h1 [40]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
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
	safe := routingf5.ApplyContextAdmissionSafety(int64(tokens[0]), int64(tokens[1]), int64(tokens[4]), int64(tokens[5]), int64(act), int64(sizeCls), splitProb)
	return []uint16{contextAdmissionOp, uint16(safe.Action), probToQ16(actConf), uint16(safe.SizeClass), probToQ16(safe.SplitProb)}, nil
}

// ContextAdmission evaluates pre-inclusion typed admission over a signed Fari v1 stream.
func ContextAdmission(in ContextAdmissionInput) (ContextAdmissionResult, error) {
	q := routingf5.PackContextAdmissionQuery(
		contextAdmissionOp, int64(in.Kind), int64(in.SizeBin), int64(in.PressureBin), int64(in.BudgetBin),
		in.HasValidRef, in.IsExactRequest, in.IsPartialOrMalformed, in.HasUrgentObligation,
		in.IsDuplicateVersion, in.ExceedsHardLimit, in.Allowlisted,
	)
	if !q.Some {
		return ContextAdmissionResult{}, errors.New("cogitamus: invalid context_admission_v1 features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return ContextAdmissionResult{}, err
	}
	if !f5ReplyOK(contextAdmissionOp, f.Tokens, routingf5.ValidateContextAdmissionReply) {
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

var contextValueSlot = newF32Slot[contextValueNetwork](
	"context_value_v1.f32",
	contextValueCheckpoint,
	"nectere/cogitamus/context_value/v1: (tier,kind,size,age,reuse,cons,dep,err,cpos,rcost,flags)->(r1,r4,r16,miss,rcls,rconf)",
	"cogitamus-context-value-v1-",
	func(raw []byte) (*contextValueNetwork, error) {
		return decodeTaperModel[contextValueNetwork]("context_value_v1", raw)
	},
)

func contextValueModel() *contextValueNetwork { return contextValueSlot.get() }

func validateContextValueTokens(t []uint16) error {
	return checkF5Tokens(t, routingf5.ValidateContextValueTokens,
		"cogitamus: invalid context_value_v1 token length",
		"cogitamus: invalid context_value_v1 token range")
}

func predictContextValue(tokens []uint16) ([]uint16, error) {
	if err := validateContextValueTokens(tokens); err != nil {
		return nil, err
	}
	net := contextValueModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_value_v1 weights")
	}
	x := f64ToF32(routingf5.EncodeContextValueTokens(tokens))
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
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
	safe := routingf5.ApplyContextValueSafety(int64(tokens[0]), int64(tokens[5]), int64(tokens[10]), r1, r4, r16, miss, int64(rCls))
	return []uint16{
		contextValueOp, probToQ16(safe.R1), probToQ16(safe.R4), probToQ16(safe.R16),
		probToQ16(safe.Miss), uint16(safe.RestoreClass), probToQ16(rConf),
	}, nil
}

// ContextValue estimates multi-horizon reuse, miss risk, and restore cost over Fari v1.
func ContextValue(in ContextValueInput) (ContextValueResult, error) {
	q := routingf5.PackContextValueQuery(
		contextValueOp, int64(in.Tier), int64(in.Kind), int64(in.SizeBin), int64(in.AgeLastUseBin),
		int64(in.ReuseCountBin), int64(in.LiveConsumersBin), int64(in.DepDistanceBin),
		int64(in.ErrorOrReworkBin), int64(in.CachePosBin), int64(in.RestoreCostBin),
		in.Recoverable, in.Superseded, in.Pinned,
	)
	if !q.Some {
		return ContextValueResult{}, errors.New("cogitamus: invalid context_value_v1 features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return ContextValueResult{}, err
	}
	if !f5ReplyOK(contextValueOp, f.Tokens, routingf5.ValidateContextValueReply) {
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
	return routingf5.ContextTaperActionName(int64(r.Action))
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

var contextTaperSlot = newF32Slot[contextTaperNetwork](
	"context_taper_v1.f32",
	contextTaperCheckpoint,
	"nectere/cogitamus/context_taper/v1: (ctx,cache,kvecon,rem,dormant,err,budget,quota,stakes,state,cap)->(act,conf,urg,urg_conf)",
	"cogitamus-context-taper-v1-",
	func(raw []byte) (*contextTaperNetwork, error) {
		return decodeTaperModel[contextTaperNetwork]("context_taper_v1", raw)
	},
)

func contextTaperModel() *contextTaperNetwork { return contextTaperSlot.get() }

func validateContextTaperTokens(t []uint16) error {
	return checkF5Tokens(t, routingf5.ValidateContextTaperTokens,
		"cogitamus: invalid context_taper_v1 token length",
		"cogitamus: invalid context_taper_v1 token range")
}

func predictContextTaper(tokens []uint16) ([]uint16, error) {
	if err := validateContextTaperTokens(tokens); err != nil {
		return nil, err
	}
	net := contextTaperModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_taper_v1 weights")
	}
	x := f64ToF32(routingf5.EncodeContextTaperTokens(tokens))
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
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
	safe := routingf5.ApplyContextTaperSafety(int64(tokens[5]), int64(tokens[9]), int64(tokens[10]), int64(act), int64(urg))
	return []uint16{contextTaperOp, uint16(safe.Action), probToQ16(actConf), uint16(safe.Urgency), probToQ16(urgConf)}, nil
}

// ContextTaper evaluates post-turn working-set transitions over a signed Fari v1 stream.
func ContextTaper(in ContextTaperInput) (ContextTaperResult, error) {
	q := routingf5.PackContextTaperQuery(
		contextTaperOp, int64(in.ContextBin), int64(in.CacheState), int64(in.KVEconBin),
		int64(in.RemainingCallsBin), int64(in.DormantGroupBin), int64(in.ErrorOrDissentBin),
		int64(in.BudgetBin), int64(in.QuotaBin), int64(in.StakesBin),
		in.IsCleanBoundary, in.HasRecoverablePath, in.HasCoverageGap, in.CallMetered,
		in.CanPrune, in.CanNativeCompact, in.CanRotate,
	)
	if !q.Some {
		return ContextTaperResult{}, errors.New("cogitamus: invalid context_taper_v1 features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return ContextTaperResult{}, err
	}
	if !f5ReplyOK(contextTaperOp, f.Tokens, routingf5.ValidateContextTaperReply) {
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
	return routingf5.ContextRestoreActionName(int64(r.Action))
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

var contextRestoreSlot = newF32Slot[contextRestoreNetwork](
	"context_restore_v1.f32",
	contextRestoreCheckpoint,
	"nectere/cogitamus/context_restore/v1: (miss_cnt,size,headroom,trust,auth,sig)->(act,conf,rank,rconf,widen_prob)",
	"cogitamus-context-restore-v1-",
	func(raw []byte) (*contextRestoreNetwork, error) {
		return decodeTaperModel[contextRestoreNetwork]("context_restore_v1", raw)
	},
)

func contextRestoreModel() *contextRestoreNetwork { return contextRestoreSlot.get() }

func validateContextRestoreTokens(t []uint16) error {
	return checkF5Tokens(t, routingf5.ValidateContextRestoreTokens,
		"cogitamus: invalid context_restore_v1 token length",
		"cogitamus: invalid context_restore_v1 token range")
}

func predictContextRestore(tokens []uint16) ([]uint16, error) {
	if err := validateContextRestoreTokens(tokens); err != nil {
		return nil, err
	}
	net := contextRestoreModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_restore_v1 weights")
	}
	x := f64ToF32(routingf5.EncodeContextRestoreTokens(tokens))
	var h1 [32]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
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
	safe := routingf5.ApplyContextRestoreSafety(int64(tokens[2]), int64(tokens[4]), int64(tokens[5]), int64(act), int64(rank), widenProb)
	return []uint16{contextRestoreOp, uint16(safe.Action), probToQ16(actConf), uint16(safe.Rank), probToQ16(rankConf), probToQ16(safe.WidenProb)}, nil
}

// ContextRestore ranks permitted evidence for restoration over a signed Fari v1 stream.
func ContextRestore(in ContextRestoreInput) (ContextRestoreResult, error) {
	q := routingf5.PackContextRestoreQuery(
		contextRestoreOp, int64(in.RepeatedMissCount), int64(in.SizeBin),
		int64(in.BudgetHeadroomBin), int64(in.PriorTrustClass),
		in.ExplicitRequest, in.Authorized, in.VersionExact, in.ExpiredOrMissing,
		in.InCooldown, in.CheckFailureOrDissent, in.RepeatedReadSignal,
	)
	if !q.Some {
		return ContextRestoreResult{}, errors.New("cogitamus: invalid context_restore_v1 features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return ContextRestoreResult{}, err
	}
	if !f5ReplyOK(contextRestoreOp, f.Tokens, routingf5.ValidateContextRestoreReply) {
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
	return routingf5.ContextAffinityChoiceName(int64(r.Choice))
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

var contextAffinitySlot = newF32Slot[contextAffinityNetwork](
	"context_affinity_v1.f32",
	contextAffinityCheckpoint,
	"nectere/cogitamus/context_affinity/v1: (overlap,baggage,cache_compat,startup,queue,proj_sav,flags)->(choice,conf,sav_bin,risk,sav_conf)",
	"cogitamus-context-affinity-v1-",
	func(raw []byte) (*contextAffinityNetwork, error) {
		return decodeTaperModel[contextAffinityNetwork]("context_affinity_v1", raw)
	},
)

func contextAffinityModel() *contextAffinityNetwork { return contextAffinitySlot.get() }

func validateContextAffinityTokens(t []uint16) error {
	return checkF5Tokens(t, routingf5.ValidateContextAffinityTokens,
		"cogitamus: invalid context_affinity_v1 token length",
		"cogitamus: invalid context_affinity_v1 token range")
}

func predictContextAffinity(tokens []uint16) ([]uint16, error) {
	if err := validateContextAffinityTokens(tokens); err != nil {
		return nil, err
	}
	net := contextAffinityModel()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_affinity_v1 weights")
	}
	x := f64ToF32(routingf5.EncodeContextAffinityTokens(tokens))
	var h1 [32]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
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
	safe := routingf5.ApplyContextAffinitySafety(int64(tokens[4]), int64(tokens[6]), int64(choice), int64(savBin), riskProb)
	return []uint16{contextAffinityOp, uint16(safe.AffinityChoice), probToQ16(chConf), uint16(safe.SavingsBin), probToQ16(safe.RiskProb), probToQ16(savConf)}, nil
}

// ContextAffinity scores eligible worker placement vs fresh dispatch over Fari v1.
func ContextAffinity(in ContextAffinityInput) (ContextAffinityResult, error) {
	q := routingf5.PackContextAffinityQuery(
		contextAffinityOp, int64(in.OverlapBin), int64(in.StaleBaggageBin), int64(in.CacheCompatBin),
		int64(in.StartupCostBin), int64(in.QueueDelayBin), int64(in.ProjectedSavingsBin),
		in.Eligible, in.HasCoverage, in.ModelPinMatch,
	)
	if !q.Some {
		return ContextAffinityResult{}, errors.New("cogitamus: invalid context_affinity_v1 features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return ContextAffinityResult{}, err
	}
	if !f5ReplyOK(contextAffinityOp, f.Tokens, routingf5.ValidateContextAffinityReply) {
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
	return routingf5.ContextArbiterV2DirectiveName(int64(r.Directive))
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

var contextArbiterV2Slot = newF32Slot[contextArbiterV2Network](
	"context_arbiter_v2.f32",
	contextArbiterV2Checkpoint,
	"nectere/cogitamus/context_arbiter/v2: (arm,adm,ctx,mod,kvecon,budget,quota,distress,stakes,flags)->(dir,conf,cap,eff)",
	"cogitamus-context-arbiter-v2-",
	func(raw []byte) (*contextArbiterV2Network, error) {
		return decodeTaperModel[contextArbiterV2Network]("context_arbiter_v2", raw)
	},
)

func contextArbiterV2Model() *contextArbiterV2Network { return contextArbiterV2Slot.get() }

func validateContextArbiterV2Tokens(t []uint16) error {
	return checkF5Tokens(t, routingf5.ValidateContextArbiterV2Tokens,
		"cogitamus: invalid context_arbiter_v2 token length",
		"cogitamus: invalid context_arbiter_v2 token range")
}

func predictContextArbiterV2(tokens []uint16) ([]uint16, error) {
	if err := validateContextArbiterV2Tokens(tokens); err != nil {
		return nil, err
	}
	net := contextArbiterV2Model()
	if net == nil {
		return nil, errors.New("cogitamus: invalid embedded context_arbiter_v2 weights")
	}
	x := f64ToF32(routingf5.EncodeContextArbiterV2Tokens(tokens))
	var h1 [48]float32
	for i := range net.W1 {
		h1[i] = max(0, dot(net.W1[i][:], x, net.B1[i]))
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
	safe := routingf5.ApplyContextArbiterV2Safety(
		int64(tokens[0]), int64(tokens[2]), int64(tokens[3]), int64(tokens[7]),
		int64(tokens[8]), int64(tokens[9]), int64(dir), int64(capIdx), int64(eff),
	)
	return []uint16{contextArbiterV2Op, uint16(safe.Directive), probToQ16(dirConf), uint16(safe.CapRank), uint16(safe.Effort)}, nil
}

// ContextArbitrateV2 mediates joint model, effort, and context actions over Fari v1.
func ContextArbitrateV2(in ContextArbiterV2Input) (ContextArbiterV2Result, error) {
	q := routingf5.PackContextArbiterV2Query(
		contextArbiterV2Op, int64(in.ArmMask), int64(in.AdmissionProp), int64(in.ContextTaperProp),
		int64(in.ModelTaperProp), int64(in.JointBreakEvenBin), int64(in.BudgetBin),
		int64(in.QuotaBin), int64(in.DistressBin), int64(in.StakesBin),
		in.RestoreUrgent, in.HasCoverageGap, in.IsCleanBoundary, in.IsCallMetered, in.CanEscalate,
	)
	if !q.Some {
		return ContextArbiterV2Result{}, errors.New("cogitamus: invalid context_arbiter_v2 features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return ContextArbiterV2Result{}, err
	}
	if !f5ReplyOK(contextArbiterV2Op, f.Tokens, routingf5.ValidateContextArbiterV2Reply) {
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
