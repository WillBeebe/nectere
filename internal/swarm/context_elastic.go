package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// EnvContextElasticMode controls swarm-level Context Elasticity behavior.
	// Defaults strictly to "off" when unset or empty.
	EnvContextElasticMode = decisions.EnvContextElasticMode

	// EnvContextElasticArm optionally overrides the factorial arm (A..H or production_ref).
	EnvContextElasticArm = "NECTERE_CONTEXT_ELASTIC_ARM"

	// EnvContextElasticAffinityMode overrides worker affinity placement mode (default ranking_only).
	EnvContextElasticAffinityMode = "NECTERE_CONTEXT_ELASTIC_AFFINITY_MODE"

	// EnvContextElasticRemoteAdvice enables metadata-only Comlink advice checks when opted in.
	EnvContextElasticRemoteAdvice = "NECTERE_CONTEXT_ELASTIC_REMOTE_ADVICE"

	defaultRemoteAdviceMaxSilent = 90 * time.Second
	minComlinkElasticProtocolRev = 2
	defaultBoardDeltaMaxKeep     = 8
)

// ContextElasticBackendStats exposes execution mode and fallback counters
// so callers/tests can prove resident evaluation runs with JevRunner() == nil
// and zero silent fallback to EvaluateSync.
type ContextElasticBackendStats struct {
	ResidentEvalCount   int64
	LegacyEvalSyncCount int64
	AdmissionEvalCount  int64
	AffinityEvalCount   int64
	RemoteAdviceCount   int64
	RemoteAbstainCount  int64
}

// SwarmBudgetBridge manages hierarchical token/call budgets per swarm via
// contextelastic.BudgetLedger with strict verifier-reserve isolation.
type SwarmBudgetBridge struct {
	mu      sync.RWMutex
	ledgers map[string]*contextelastic.BudgetLedger
}

// NewSwarmBudgetBridge constructs an empty hierarchical budget bridge.
func NewSwarmBudgetBridge() *SwarmBudgetBridge {
	return &SwarmBudgetBridge{
		ledgers: make(map[string]*contextelastic.BudgetLedger),
	}
}

// InitSwarmBudgets creates a root ledger plus coordinator, worker_pool, and
// isolated verifier_reserve lanes for swarmID.
func (b *SwarmBudgetBridge) InitSwarmBudgets(
	swarmID string,
	metering contextelastic.MeteringClass,
	rootUnits, coordUnits, workerPoolUnits, verifierReserveUnits int64,
	hardWindowTokens, elasticTargetTokens int64,
	headroom contextelastic.HeadroomReservation,
) (*contextelastic.BudgetLedger, error) {
	if strings.TrimSpace(swarmID) == "" {
		swarmID = "swarm_default"
	}
	if !metering.Valid() || metering == contextelastic.MeteringUnknown {
		metering = contextelastic.MeteringToken
	}
	scopeTok := contextelastic.OpaqueToken("scope", swarmID, false)
	rootID := contextelastic.OpaqueToken("broot", swarmID, false)
	ledger, err := contextelastic.NewBudgetLedger(contextelastic.BudgetNodeConfig{
		NodeID:              rootID,
		ScopeID:             scopeTok,
		Level:               contextelastic.BudgetLevelRoot,
		Metering:            metering,
		AllocatedUnits:      rootUnits,
		HardWindowTokens:    hardWindowTokens,
		ElasticTargetTokens: elasticTargetTokens,
		Headroom:            headroom,
	})
	if err != nil {
		return nil, err
	}

	childDefs := []struct {
		prefix          string
		level           contextelastic.BudgetLevel
		units           int64
		softBorrowLimit int64
		allowLend       bool
	}{
		{"bcoord", contextelastic.BudgetLevelCoordinator, coordUnits, coordUnits / 2, true},
		{"bwork", contextelastic.BudgetLevelWorkerPool, workerPoolUnits, workerPoolUnits / 2, true},
		{"bver", contextelastic.BudgetLevelVerifierReserve, verifierReserveUnits, 0, false},
	}
	for _, cd := range childDefs {
		if cd.units <= 0 {
			continue
		}
		if _, err := ledger.AllocateChild(contextelastic.BudgetNodeConfig{
			NodeID:              contextelastic.OpaqueToken(cd.prefix, swarmID, false),
			ParentID:            rootID,
			ScopeID:             scopeTok,
			Level:               cd.level,
			Metering:            metering,
			AllocatedUnits:      cd.units,
			SoftBorrowLimit:     cd.softBorrowLimit,
			MinReserveUnits:     cd.units / 4,
			AllowLend:           cd.allowLend,
			HardWindowTokens:    hardWindowTokens,
			ElasticTargetTokens: elasticTargetTokens,
			Headroom:            headroom,
		}); err != nil {
			return nil, err
		}
	}

	b.mu.Lock()
	b.ledgers[swarmID] = ledger
	b.mu.Unlock()
	return ledger, nil
}

// Ledger returns the hierarchical BudgetLedger for swarmID, if initialized.
func (b *SwarmBudgetBridge) Ledger(swarmID string) (*contextelastic.BudgetLedger, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	l, ok := b.ledgers[swarmID]
	return l, ok
}

// BorrowSoft explicitly routes through BudgetLedger.BorrowSoft so callers and
// tests verify ErrAuthorityDenied for verifier-reserve isolation.
func (b *SwarmBudgetBridge) BorrowSoft(swarmID, borrowerNodeID, donorNodeID, borrowID string, units int64) (contextelastic.BorrowLease, error) {
	l, ok := b.Ledger(swarmID)
	if !ok {
		return contextelastic.BorrowLease{}, fmt.Errorf("%w: no budget ledger for swarm", contextelastic.ErrInvalidRecord)
	}
	return l.BorrowSoft(borrowerNodeID, donorNodeID, borrowID, units)
}

// RemoteContextAdviceRequest carries strictly non-content metadata needed to
// ask for remote Context Elasticity advice over Comlink.
type RemoteContextAdviceRequest struct {
	PeerID                     string
	SwarmID                    string
	TaskName                   string
	MemberName                 string
	Role                       string
	PeerSupportsContextElastic bool
	PeerProtocolRev            int
	LastHeartbeatAt            time.Time
	MaxSilentAge               time.Duration
	Now                        time.Time
	ZeroRetention              bool
	NoStore                    bool
	ContainsContentHandle      bool
	HasRawPayload              bool
	Mode                       contextelastic.Mode
	Arm                        contextelastic.ArmID
	PolicyRevision             string
	Metering                   contextelastic.MeteringClass
	CurrentCtxTokens           int64
	HardWindowTokens           int64
	RemainingCalls             contextelastic.Int64Range
	CacheCold                  bool
	CachePreserved             bool
	RecentErrorCount           int
	DissentCount               int
	Streaming                  bool
	PendingReviewOrVote        bool
	AtIdleBoundary             bool
	CleanLease                 bool
}

// RemoteContextAdviceResult contains only redacted, handle-free metadata advice.
type RemoteContextAdviceResult struct {
	Allowed        bool
	Abstained      bool
	Action         contextelastic.ActionKind
	Reason         contextelastic.ReasonCode
	DecisionID     string
	PolicyRevision string
	Confidence     float64
	ShadowOnly     bool
	MetadataOnly   bool
}

// ResidentEvalInput feeds direct resident ContextElasticBackend evaluation
// without requiring JevRunner() or invoking EvaluateSync.
type ResidentEvalInput struct {
	SwarmID             string
	TaskName            string
	MemberName          string
	ConvID              string
	Role                string
	Arm                 contextelastic.ArmID
	Mode                contextelastic.Mode
	TriggerPoint        string
	Generation          uint64
	Metering            string
	CurrentModel        string
	CurrentCtxTokens    int64
	HardWindowTokens    int64
	RemainingCalls      contextelastic.Int64Range
	BudgetRemainingPct  float64
	QuotaRemainingPct   float64
	CacheCold           bool
	CachePreserved      bool
	CacheBustUSD        float64
	ExpectedSavingsUSD  float64
	DormantTokens       int64
	DormantBlockCount   int
	RecentErrorCount    int
	DissentCount        int
	QuotaRecent429s     int
	Streaming           bool
	PendingReviewOrVote bool
	IncompleteGroup     bool
	AtIdleBoundary      bool
	CleanLease          bool
	RestoreAvailable    bool
	JointRequest        *contextelastic.JointSolveRequest
	Budget              *contextelastic.BudgetNodeSnapshot
	Now                 time.Time
}

// ResidentEvalOutput captures normalized ContextElasticBackend output for swarm wiring.
type ResidentEvalOutput struct {
	SwarmAction  string
	ElasticAct   contextelastic.ActionKind
	Reason       contextelastic.ReasonCode
	DecisionID   string
	Confidence   float64
	Urgency      int
	ShadowOnly   bool
	FallbackUsed bool
	Arbiter      decisions.ContextElasticArbiterResult
}

// BoardDeltaAdmitOutput summarizes passive-dedupe admission over BuildPreInvocationDelta.
type BoardDeltaAdmitOutput struct {
	Enabled              bool
	Result               contextelastic.AdmissionResult
	KeptEntries          []BoardEntry
	OmittedPassiveCount  int
	OmittedObligations   int
	CursorAdvanceAllowed bool
	EarliestOmittedOblig uint64
}

// swarmContextElastic holds lazy per-Manager Context Elasticity state without
// modifying Manager fields in manager.go.
type swarmContextElastic struct {
	mgr      *Manager
	gate     *ContextActionGate
	rotation *WorkerRotationController
	budgets  *SwarmBudgetBridge

	modeOverride atomic.Value // stores contextelastic.Mode
	armOverride  atomic.Value // stores contextelastic.ArmID
	affinityCfg  atomic.Value // stores contextelastic.AffinityConfig

	mu                  sync.Mutex
	seenPassiveByMember map[string]map[string]uint64 // conv|swarm|member -> passiveSig -> seq
	residentEvalCount   atomic.Int64
	legacyEvalSyncCount atomic.Int64
	admissionEvalCount  atomic.Int64
	affinityEvalCount   atomic.Int64
	remoteAdviceCount   atomic.Int64
	remoteAbstainCount  atomic.Int64
}

var (
	fallbackElasticMu  sync.Mutex
	fallbackElasticMap = make(map[weak.Pointer[Manager]]*swarmContextElastic)
)

func cleanupFallbackElastic(wp weak.Pointer[Manager]) {
	fallbackElasticMu.Lock()
	delete(fallbackElasticMap, wp)
	fallbackElasticMu.Unlock()
}

func newSwarmContextElastic(mgr *Manager) *swarmContextElastic {
	rcCfg := contextelastic.DefaultRolloutConfig()
	rcCfg.Mode = contextelastic.ModeOff
	gate, err := NewContextActionGate(rcCfg)
	if err != nil {
		// Fall back cleanly with empty rollout config guaranteed valid.
		gate, _ = NewContextActionGate(contextelastic.DefaultRolloutConfig())
	}
	e := &swarmContextElastic{
		mgr:                 mgr,
		gate:                gate,
		rotation:            NewWorkerRotationController(gate),
		budgets:             NewSwarmBudgetBridge(),
		seenPassiveByMember: make(map[string]map[string]uint64),
	}
	e.affinityCfg.Store(contextelastic.DefaultAffinityConfig())
	return e
}

// ContextElastic lazily initializes and returns the Manager's swarm-level
// Context Elasticity controller (default ModeOff). Works even when
// m.contextCompact is nil in minimal test Managers without modifying manager.go.
func (m *Manager) ContextElastic() *swarmContextElastic {
	if m == nil {
		return nil
	}
	if m.contextCompact != nil {
		if existing := m.contextCompact.elastic.Load(); existing != nil {
			return existing
		}
		created := newSwarmContextElastic(m)
		if m.contextCompact.elastic.CompareAndSwap(nil, created) {
			return created
		}
		return m.contextCompact.elastic.Load()
	}

	defer runtime.KeepAlive(m)
	wp := weak.Make(m)
	fallbackElasticMu.Lock()
	st := fallbackElasticMap[wp]
	if st == nil {
		st = newSwarmContextElastic(m)
		fallbackElasticMap[wp] = st
		runtime.AddCleanup(m, cleanupFallbackElastic, wp)
	}
	fallbackElasticMu.Unlock()
	return st
}

// Gate returns the single-owner ContextActionGate.
func (e *swarmContextElastic) Gate() *ContextActionGate {
	if e == nil {
		return nil
	}
	return e.gate
}

// Rotation returns the two-phase WorkerRotationController.
func (e *swarmContextElastic) Rotation() *WorkerRotationController {
	if e == nil {
		return nil
	}
	return e.rotation
}

// Budgets returns the hierarchical SwarmBudgetBridge.
func (e *swarmContextElastic) Budgets() *SwarmBudgetBridge {
	if e == nil {
		return nil
	}
	return e.budgets
}

// SetAffinityConfig sets affinity configuration (defaults to ranking_only).
func (e *swarmContextElastic) SetAffinityConfig(cfg contextelastic.AffinityConfig) {
	if e == nil {
		return
	}
	if cfg.Mode == "" {
		cfg.Mode = contextelastic.AffinityModeRankingOnly
	}
	e.affinityCfg.Store(cfg)
}

// AffinityConfig returns the active affinity configuration.
func (e *swarmContextElastic) AffinityConfig() contextelastic.AffinityConfig {
	if e == nil {
		return contextelastic.DefaultAffinityConfig()
	}
	if v := e.affinityCfg.Load(); v != nil {
		return v.(contextelastic.AffinityConfig)
	}
	return contextelastic.DefaultAffinityConfig()
}

// Stats returns resident vs legacy EvaluateSync and hook invocation counts.
func (e *swarmContextElastic) Stats() ContextElasticBackendStats {
	if e == nil {
		return ContextElasticBackendStats{}
	}
	return ContextElasticBackendStats{
		ResidentEvalCount:   e.residentEvalCount.Load(),
		LegacyEvalSyncCount: e.legacyEvalSyncCount.Load(),
		AdmissionEvalCount:  e.admissionEvalCount.Load(),
		AffinityEvalCount:   e.affinityEvalCount.Load(),
		RemoteAdviceCount:   e.remoteAdviceCount.Load(),
		RemoteAbstainCount:  e.remoteAbstainCount.Load(),
	}
}

func (e *swarmContextElastic) recordLegacyEvaluateSync() {
	if e != nil {
		e.legacyEvalSyncCount.Add(1)
	}
}

// EffectiveMode resolves the active Context Elasticity mode, strictly
// defaulting to ModeOff unless explicitly configured via policy or env.
func (e *swarmContextElastic) EffectiveMode() contextelastic.Mode {
	if e != nil {
		if v := e.modeOverride.Load(); v != nil {
			if m, ok := v.(contextelastic.Mode); ok && m.Valid() {
				return m
			}
		}
		if e.mgr != nil {
			pol := e.mgr.ContextCompactPolicy()
			if pol.ElasticMode != "" {
				return EffectiveContextElasticMode(pol)
			}
		}
	}
	return decisions.ContextElasticMode()
}

// EffectiveArm resolves the active Context Elasticity arm from policy/override/env.
func (e *swarmContextElastic) EffectiveArm(swarmID, taskName string, pol ContextCompactPolicy) contextelastic.ArmID {
	if e != nil {
		if v := e.armOverride.Load(); v != nil {
			if arm, ok := v.(contextelastic.ArmID); ok && arm.Valid() {
				return arm
			}
		}
	}
	if pol.ElasticArm != "" {
		if arm := contextelastic.ArmID(strings.TrimSpace(pol.ElasticArm)); arm.Valid() {
			return arm
		}
	}
	if envArm := strings.TrimSpace(os.Getenv(EnvContextElasticArm)); envArm != "" {
		if arm := contextelastic.ArmID(envArm); arm.Valid() {
			return arm
		}
	}
	return EffectiveContextElasticArm(pol, swarmID, taskName)
}

func (e *swarmContextElastic) buildBackend(mode contextelastic.Mode) decisions.ContextElasticBackend {
	var runner *decisions.ShadowRunner
	if e != nil && e.mgr != nil {
		runner = e.mgr.JevRunner()
	}
	b := decisions.NewContextElasticBackend(runner, true)
	b.Mode = mode.OrDefault()
	return b
}

func (e *swarmContextElastic) buildSnapshot(
	now time.Time,
	swarmID, taskName, memberName, convID, role string,
	arm contextelastic.ArmID,
	mode contextelastic.Mode,
	metering contextelastic.MeteringClass,
	trigger contextelastic.TriggerPoint,
	gen uint64,
	policyRev string,
	ctxTokens, hardWindow int64,
	host contextelastic.HostSurface,
) contextelastic.ContextSnapshot {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if !mode.Valid() {
		mode = contextelastic.ModeOff
	}
	if !arm.Valid() {
		arm = contextelastic.ArmProductionRef
	}
	mask, err := contextelastic.ArmMaskFor(arm)
	if err != nil {
		mask, _ = contextelastic.ArmMaskFor(contextelastic.ArmProductionRef)
	}
	if !metering.Valid() {
		metering = contextelastic.MeteringToken
	}
	if !trigger.Valid() {
		trigger = contextelastic.TriggerPostTurn
	}
	if !host.Valid() {
		host = contextelastic.HostAntigravity
	}
	if role == "" {
		role = RoleWorker
	}
	if policyRev == "" {
		if e != nil && e.gate != nil {
			policyRev, _ = e.gate.PolicyRevision()
		} else {
			policyRev = "pol_baseline_v1"
		}
	}
	if hardWindow <= 0 {
		hardWindow = 200_000
	}
	elasticTarget := (hardWindow * 7) / 10
	if ctxTokens < 0 {
		ctxTokens = 0
	}
	return contextelastic.ContextSnapshot{
		SchemaVersion:        contextelastic.SchemaVersion,
		VocabularyVersion:    contextelastic.VocabularyVersion,
		VocabularyDigest:     contextelastic.VocabularyDigest(),
		SnapshotID:           contextelastic.OpaqueToken("snap", fmt.Sprintf("%s:%s:%d", swarmID, taskName, now.UnixNano()), false),
		TriggerPoint:         trigger,
		EventID:              contextelastic.OpaqueToken("evt", fmt.Sprintf("%s:%s:%d", convID, taskName, now.UnixNano()), false),
		StreamSeq:            max(uint64(1), gen),
		SessionIncarnation:   contextelastic.OpaqueToken("sess", nonEmpty(convID, nonEmpty(memberName, "sess_local")), false),
		ScopeID:              contextelastic.OpaqueToken("scope", nonEmpty(swarmID, "scope_default"), false),
		TaskID:               contextelastic.OpaqueToken("task", nonEmpty(taskName, nonEmpty(memberName, "task_default")), false),
		TaskGeneration:       max(uint64(1), gen),
		LogicalTurn:          1,
		ToolRound:            1,
		NodePhase:            "exec",
		PlanHead:             contextelastic.OpaqueToken("plan", "head", false),
		AuthorityEpoch:       1,
		PolicyRevision:       contextelastic.OpaqueToken("pol", policyRev, false),
		ModelRevision:        "model_rev_v1",
		PriceRevision:        "price_rev_v1",
		CapabilityRevision:   1,
		WorkingSetRevision:   1,
		BudgetRevision:       1,
		Mode:                 mode,
		Arm:                  mask,
		Metering:             metering,
		HostSurface:          host,
		Role:                 role,
		ObservedCoveragePct:  100,
		ActiveBlockCount:     1,
		ActiveTokensEstimate: ctxTokens,
		HardWindowTokens:     hardWindow,
		ElasticTargetTokens:  elasticTarget,
		ObservedAt:           now.UTC(),
		TrustedSource:        true,
	}
}

// EvaluateResidentDecision evaluates context management using the resident
// in-process ContextElasticBackend (zero network calls, works with
// JevRunner() == nil, and never silently calls EvaluateSync).
func (e *swarmContextElastic) EvaluateResidentDecision(ctx context.Context, in ResidentEvalInput) (ResidentEvalOutput, error) {
	now := in.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	mode := in.Mode.OrDefault()
	if mode == contextelastic.ModeOff {
		return ResidentEvalOutput{
			SwarmAction: decisions.CompactActionKeep,
			ElasticAct:  contextelastic.ActionKeep,
			Reason:      contextelastic.ReasonModeOff,
			ShadowOnly:  true,
		}, nil
	}
	arm := in.Arm
	if !arm.Valid() {
		arm = contextelastic.ArmProductionRef
	}
	metering := mapSwarmMeteringToElastic(in.Metering)
	trigger := contextelastic.TriggerPostTurn
	if in.TriggerPoint == "task_boundary" {
		trigger = contextelastic.TriggerTaskReport
	}
	polRev := "pol_baseline_v1"
	if e != nil && e.gate != nil {
		polRev, _ = e.gate.PolicyRevision()
	}

	snap := e.buildSnapshot(now, in.SwarmID, in.TaskName, in.MemberName, in.ConvID, in.Role, arm, mode, metering, trigger, in.Generation, polRev, in.CurrentCtxTokens, in.HardWindowTokens, contextelastic.HostAntigravity)
	caps := contextelastic.NewHostCapabilities(contextelastic.HostAntigravity, nonEmpty(in.Role, RoleWorker))
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	caps.AdmitOwned = true
	caps.ProjectMessages = true
	caps.RestoreRef = true
	caps.NativeCompact = true
	caps.FreshSession = true
	caps.AtomicRebind = true
	caps.VerifyEffect = true

	if e != nil {
		e.residentEvalCount.Add(1)
	}
	backend := e.buildBackend(mode)

	taperRes, err := backend.EvaluateContextTaper(ctx, decisions.ContextElasticTaperInput{
		Snapshot:           snap,
		Capabilities:       caps,
		CacheState:         mapCacheState(in.CacheCold),
		RemainingCalls:     in.RemainingCalls,
		Budget:             in.Budget,
		TaskCostTier:       "standard",
		BudgetRemainingPct: in.BudgetRemainingPct,
		QuotaRemainingPct:  in.QuotaRemainingPct,
		CacheBustUSD:       in.CacheBustUSD,
		ExpectedSavingsUSD: in.ExpectedSavingsUSD,
		BreakEvenMargin:    contextelastic.DefaultBreakEvenMargin,
		DormantTokens:      in.DormantTokens,
		DormantBlockCount:  in.DormantBlockCount,
		RecentErrorCount:   in.RecentErrorCount,
		DissentCount:       in.DissentCount,
		QuotaRecent429s:    in.QuotaRecent429s,
		CachePreserved:     in.CachePreserved,
		BudgetConfigured:   in.Budget != nil,
		QuotaConfigured:    in.QuotaRemainingPct > 0,
		Streaming:          in.Streaming,
		PendingReview:      in.PendingReviewOrVote,
		IncompleteGroup:    in.IncompleteGroup,
		AtIdleBoundary:     in.AtIdleBoundary,
		CleanLease:         in.CleanLease,
		RestoreAvailable:   in.RestoreAvailable,
	}, decisions.ShadowMeta{
		SwarmID:  in.SwarmID,
		TaskName: in.TaskName,
		RunID:    in.ConvID,
		NodeID:   in.MemberName,
	})
	if err != nil {
		return ResidentEvalOutput{}, err
	}

	taperProp := 0
	switch taperRes.Action {
	case contextelastic.ActionProject, contextelastic.ActionDemote:
		taperProp = 1
	case contextelastic.ActionCompact:
		taperProp = 2
	case contextelastic.ActionRotate:
		taperProp = 3
	}

	arbRes, err := backend.EvaluateArbiterV2(ctx, decisions.ContextElasticArbiterInput{
		Snapshot:             snap,
		Capabilities:         caps,
		JointRequest:         in.JointRequest,
		Budget:               in.Budget,
		TaskCostTier:         "standard",
		ContextTaperProposal: taperProp,
		RecentErrorCount:     in.RecentErrorCount,
		DissentCount:         in.DissentCount,
		QuotaRecent429s:      in.QuotaRecent429s,
		BudgetRemainingPct:   in.BudgetRemainingPct,
		QuotaRemainingPct:    in.QuotaRemainingPct,
		CacheBustUSD:         in.CacheBustUSD,
		ExpectedSavingsUSD:   in.ExpectedSavingsUSD,
		BreakEvenMargin:      contextelastic.DefaultBreakEvenMargin,
		BudgetConfigured:     in.Budget != nil,
		QuotaConfigured:      in.QuotaRemainingPct > 0,
		Streaming:            in.Streaming,
		PendingReview:        in.PendingReviewOrVote,
		IncompleteGroup:      in.IncompleteGroup,
		AtIdleBoundary:       in.AtIdleBoundary,
		CleanLease:           in.CleanLease,
		RestoreAvailable:     in.RestoreAvailable,
		CacheCold:            in.CacheCold,
		CachePreserved:       in.CachePreserved,
	}, decisions.ShadowMeta{
		SwarmID:  in.SwarmID,
		TaskName: in.TaskName,
		RunID:    in.ConvID,
		NodeID:   in.MemberName,
	})
	if err != nil {
		return ResidentEvalOutput{}, err
	}

	selectedAction := arbRes.Action
	if !selectedAction.Valid() {
		selectedAction = taperRes.Action
	}
	// Strictly enforce ArmMask before returning any mutating action.
	if okArm, armReason := CheckArmAllows(arm, selectedAction, false); !okArm {
		selectedAction = contextelastic.ActionKeep
		arbRes.FallbackReason = armReason
	}

	taperConf := 0.0
	if taperRes.Specialist != nil {
		taperConf = taperRes.Specialist.Confidence
	} else if _, c, ok := taperRes.Decision.ChoiceAnswer("taper_action"); ok {
		taperConf = c
	}

	return ResidentEvalOutput{
		SwarmAction:  mapElasticActionToCompactAction(selectedAction),
		ElasticAct:   selectedAction,
		Reason:       arbRes.FallbackReason,
		DecisionID:   arbRes.Decision.DecisionID,
		Confidence:   taperConf,
		Urgency:      taperRes.Urgency,
		ShadowOnly:   !mode.CanMutate() || arbRes.ShadowOnly,
		FallbackUsed: arbRes.FallbackUsed || taperRes.FallbackUsed,
		Arbiter:      arbRes,
	}, nil
}

// RankWorkersWithAffinity evaluates worker reuse/dispatch candidates through
// contextelastic.AffinityRanker (defaulting strictly to AffinityModeRankingOnly)
// and optional resident context_affinity_v1 backend without leaking cross-scope
// content or bypassing verifier independence / lease / pin guards.
func (e *swarmContextElastic) RankWorkersWithAffinity(ctx context.Context, req contextelastic.AffinityRequest, overrideCfg *contextelastic.AffinityConfig) (contextelastic.AffinityResult, error) {
	cfg := e.AffinityConfig()
	if overrideCfg != nil {
		cfg = *overrideCfg
	}
	if cfg.Mode == "" {
		cfg.Mode = contextelastic.AffinityModeRankingOnly
	}
	ranker := contextelastic.NewAffinityRanker(cfg)
	baseRes, err := ranker.Rank(req)
	if err != nil {
		return contextelastic.AffinityResult{}, err
	}
	if e != nil {
		e.affinityEvalCount.Add(1)
	}
	if mode := e.EffectiveMode(); mode != contextelastic.ModeOff && len(req.Candidates) > 0 {
		cand := req.Candidates[0]
		backend := e.buildBackend(mode)
		snap := e.buildSnapshot(time.Now().UTC(), req.TaskScopeID, req.TaskID, cand.WorkerID, "", nonEmpty(req.TargetRole, RoleWorker), contextelastic.ArmH, mode, contextelastic.MeteringToken, contextelastic.TriggerPreClaim, 1, "", 0, 0, contextelastic.HostCoordinator)
		_, _ = backend.EvaluateAffinity(ctx, decisions.ContextElasticAffinityInput{
			Request:          req,
			Config:           cfg,
			Candidate:        &cand,
			CoverageComplete: req.EvidenceAvailable,
		}, decisions.ShadowMeta{
			SwarmID:  req.TaskScopeID,
			TaskName: req.TaskID,
			NodeID:   cand.WorkerID,
		})
		_ = snap
	}
	if cfg.Mode == contextelastic.AffinityModeRankingOnly {
		baseRes.Mode = contextelastic.AffinityModeRankingOnly
		baseRes.RankingOnly = true
	}
	return baseRes, nil
}

// EvaluateRemoteContextAdvice enforces strict metadata-only + peer-capability
// gating for Comlink peers: rejects any content handles or raw payloads,
// abstains on old or silent/stale peers, and emits only opaque metadata advice.
func (e *swarmContextElastic) EvaluateRemoteContextAdvice(ctx context.Context, req RemoteContextAdviceRequest) (RemoteContextAdviceResult, error) {
	if e != nil {
		e.remoteAdviceCount.Add(1)
	}
	if req.ContainsContentHandle || req.HasRawPayload {
		if e != nil {
			e.remoteAbstainCount.Add(1)
		}
		return RemoteContextAdviceResult{
			Allowed:      false,
			Abstained:    true,
			Action:       contextelastic.ActionKeep,
			Reason:       contextelastic.ReasonScopeViolation,
			MetadataOnly: true,
		}, fmt.Errorf("%w: cross-host content handles and raw payloads are forbidden", contextelastic.ErrAuthorityDenied)
	}
	now := req.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	maxSilent := req.MaxSilentAge
	if maxSilent <= 0 {
		maxSilent = defaultRemoteAdviceMaxSilent
	}
	// Abstain fail-closed on old peers, silent/stale peers, or ZDR/no-store peers.
	if !req.PeerSupportsContextElastic || req.PeerProtocolRev < minComlinkElasticProtocolRev {
		if e != nil {
			e.remoteAbstainCount.Add(1)
		}
		return RemoteContextAdviceResult{
			Allowed:      false,
			Abstained:    true,
			Action:       contextelastic.ActionKeep,
			Reason:       contextelastic.ReasonUnsupportedHost,
			MetadataOnly: true,
		}, nil
	}
	if req.LastHeartbeatAt.IsZero() || now.Before(req.LastHeartbeatAt) || now.Sub(req.LastHeartbeatAt) > maxSilent {
		if e != nil {
			e.remoteAbstainCount.Add(1)
		}
		return RemoteContextAdviceResult{
			Allowed:      false,
			Abstained:    true,
			Action:       contextelastic.ActionKeep,
			Reason:       contextelastic.ReasonCoverageGap,
			MetadataOnly: true,
		}, nil
	}
	if req.ZeroRetention || req.NoStore {
		if e != nil {
			e.remoteAbstainCount.Add(1)
		}
		return RemoteContextAdviceResult{
			Allowed:      false,
			Abstained:    true,
			Action:       contextelastic.ActionKeep,
			Reason:       contextelastic.ReasonAuthorityDenied,
			MetadataOnly: true,
		}, nil
	}

	mode := req.Mode.OrDefault()
	if mode == contextelastic.ModeOff {
		if e != nil {
			e.remoteAbstainCount.Add(1)
		}
		return RemoteContextAdviceResult{
			Allowed:      false,
			Abstained:    true,
			Action:       contextelastic.ActionKeep,
			Reason:       contextelastic.ReasonModeOff,
			ShadowOnly:   true,
			MetadataOnly: true,
		}, nil
	}
	arm := req.Arm
	if !arm.Valid() {
		arm = contextelastic.ArmProductionRef
	}
	evalOut, err := e.EvaluateResidentDecision(ctx, ResidentEvalInput{
		SwarmID:             req.SwarmID,
		TaskName:            req.TaskName,
		MemberName:          req.MemberName,
		Role:                nonEmpty(req.Role, RoleWorker),
		Arm:                 arm,
		Mode:                mode,
		Generation:          1,
		Metering:            string(req.Metering),
		CurrentCtxTokens:    req.CurrentCtxTokens,
		HardWindowTokens:    req.HardWindowTokens,
		RemainingCalls:      req.RemainingCalls,
		CacheCold:           req.CacheCold,
		CachePreserved:      req.CachePreserved,
		RecentErrorCount:    req.RecentErrorCount,
		DissentCount:        req.DissentCount,
		Streaming:           req.Streaming,
		PendingReviewOrVote: req.PendingReviewOrVote,
		AtIdleBoundary:      req.AtIdleBoundary,
		CleanLease:          req.CleanLease,
		Now:                 now,
	})
	if err != nil {
		return RemoteContextAdviceResult{}, err
	}
	polRev := req.PolicyRevision
	if polRev == "" && e != nil && e.gate != nil {
		polRev, _ = e.gate.PolicyRevision()
	}
	return RemoteContextAdviceResult{
		Allowed:        true,
		Abstained:      false,
		Action:         evalOut.ElasticAct,
		Reason:         evalOut.Reason,
		DecisionID:     evalOut.DecisionID,
		PolicyRevision: contextelastic.OpaqueToken("pol", polRev, false),
		Confidence:     evalOut.Confidence,
		ShadowOnly:     evalOut.ShadowOnly,
		MetadataOnly:   true,
	}, nil
}

// AdmitBoardDelta runs passive-only deduplication over BuildPreInvocationDelta
// board entries via contextelastic.BoardDeltaAdmitter. Mandatory obligations
// (mentions, corrections, critiques, contracts, witness reviews, open Accord
// ballots, pins) are NEVER suppressed, and CursorAdvanceAllowed is guaranteed
// false if any mandatory obligation would be omitted.
func (e *swarmContextElastic) AdmitBoardDelta(
	ctx context.Context,
	now time.Time,
	swarmID, memberName, convID string,
	arm contextelastic.ArmID,
	relevantOldestFirst []BoardEntry,
	priorCursorSeq uint64,
	maxKeep int,
) (BoardDeltaAdmitOutput, error) {
	if maxKeep <= 0 {
		maxKeep = defaultBoardDeltaMaxKeep
	}
	mode := e.EffectiveMode()
	if mode == contextelastic.ModeOff {
		return BoardDeltaAdmitOutput{
			Enabled:              false,
			CursorAdvanceAllowed: true,
		}, nil
	}
	mask, err := contextelastic.ArmMaskFor(arm)
	if err != nil || !mask.Admission {
		return BoardDeltaAdmitOutput{
			Enabled:              false,
			CursorAdvanceAllowed: true,
		}, nil
	}

	if now.IsZero() {
		now = time.Now().UTC()
	}
	if e != nil {
		e.admissionEvalCount.Add(1)
	}

	memberKey := fmt.Sprintf("%s:%s:%s", convID, swarmID, normalizeMemberName(memberName))
	deltaEntries := make([]contextelastic.BoardDeltaEntry, 0, len(relevantOldestFirst))
	bySeq := make(map[uint64]BoardEntry, len(relevantOldestFirst))
	mandatorySeqs := make(map[uint64]bool, len(relevantOldestFirst))

	e.mu.Lock()
	priorSeenPassive := e.seenPassiveByMember[memberKey]
	if priorSeenPassive == nil {
		priorSeenPassive = make(map[string]uint64)
		e.seenPassiveByMember[memberKey] = priorSeenPassive
	}
	seenSnapshot := make(map[string]uint64, len(priorSeenPassive))
	for k, v := range priorSeenPassive {
		seenSnapshot[k] = v
	}
	e.mu.Unlock()

	for idx, entry := range relevantOldestFirst {
		bySeq[entry.Seq] = entry
		eIntent := entryIntent(entry)
		isMention := !isSilentEntry(entry) && (sliceContainsFold(entry.Mentions, memberName) || sliceContainsFold(entry.Mentions, "all"))
		isCorrection := eIntent == BoardIntentCritique || eIntent == BoardIntentContract || eIntent == BoardIntentRequestReply ||
			entry.Action == "witness_challenged" || entry.Action == "dissent" || entry.Action == "correction"
		isReview := entry.Action == "witness_reviewed" || entry.Action == "witness_thread" || entry.Action == "witness_challenged"
		isBallot := entry.Action == "accord_opened" || entry.Action == "accord_ballot" || entry.Action == "accord_vote_request" || entry.Action == "accord_resolved"
		isPin := entry.Action == "pin"
		isMandatory := isMention || isCorrection || isReview || isBallot || isPin
		if isMandatory {
			mandatorySeqs[entry.Seq] = true
		}

		sigKey := fmt.Sprintf("%s|%s|%s|%s", entry.Kind, entry.Action, eIntent, normalizeMemberName(entry.Author))
		entryID := fmt.Sprintf("seq_%d_%d", entry.Seq, idx)
		rendered := fmt.Sprintf("#%d [%s/%s] @%s: %s", entry.Seq, entry.Kind, entry.Action, entry.Author, truncateText(entry.Text, 160))
		deltaEntries = append(deltaEntries, contextelastic.BoardDeltaEntry{
			Seq:          entry.Seq,
			EntryID:      entryID,
			Kind:         string(entry.Kind),
			Action:       entry.Action,
			Intent:       eIntent,
			Author:       normalizeMemberName(entry.Author),
			Silent:       isSilentEntry(entry),
			MentionsMe:   isMention,
			IsCorrection: isCorrection,
			IsReview:     isReview,
			IsBallot:     isBallot,
			IsPin:        isPin,
			DedupeKey:    sigKey,
			RenderedText: rendered,
			Tokens:       max(int64(1), contextelastic.EstimateTokens(rendered)),
		})
	}

	// Cross-turn passive dedupe: drop repeated identical passive status signatures
	// already delivered on an earlier turn unless superseded by a newer passive entry,
	// while NEVER suppressing any mandatory obligation.
	nonCrossDupes := make([]contextelastic.BoardDeltaEntry, 0, len(deltaEntries))
	omittedCrossTurn := 0
	latestInBatch := make(map[string]uint64)
	for _, de := range deltaEntries {
		if de.MentionsMe || de.IsCorrection || de.IsReview || de.IsBallot || de.IsPin {
			continue
		}
		latestInBatch[de.DedupeKey] = de.Seq
	}
	for _, de := range deltaEntries {
		if de.MentionsMe || de.IsCorrection || de.IsReview || de.IsBallot || de.IsPin {
			nonCrossDupes = append(nonCrossDupes, de)
			continue
		}
		// Keep newest item in batch; only drop if already seen in an earlier turn with same digest/kind and nothing newer in batch?
		// Actually keep latest within batch and drop earlier duplicates or cross-turn identical passive echoes when newer exists.
		if prevSeq, seenBefore := seenSnapshot[de.DedupeKey]; seenBefore && de.Seq <= prevSeq {
			omittedCrossTurn++
			continue
		}
		nonCrossDupes = append(nonCrossDupes, de)
	}

	scopeToken := contextelastic.OpaqueToken("scope", nonEmpty(swarmID, "scope_default"), false)
	hdl := contextelastic.ScopeHandle{
		HandleID:      contextelastic.OpaqueToken("bhdl", fmt.Sprintf("%s:%d", swarmID, priorCursorSeq), false),
		ScopeID:       scopeToken,
		SourceKind:    "board_delta",
		SourceVersion: max(uint64(1), priorCursorSeq+1),
		OriginRole:    RoleCoordinator,
		Purpose:       "pre_invocation_delta",
		Trust:         contextelastic.TrustAuthoritative,
		ExpiresAt:     now.Add(15 * time.Minute),
	}
	polRev := "pol_baseline_v1"
	if e != nil && e.gate != nil {
		polRev, _ = e.gate.PolicyRevision()
	}
	snap := e.buildSnapshot(now, swarmID, "board_delta", memberName, convID, RoleWorker, arm, mode, contextelastic.MeteringToken, contextelastic.TriggerPreInclusion, 1, polRev, 0, 200_000, contextelastic.HostAntigravity)
	in := contextelastic.BoardDeltaInput{
		Entries:          nonCrossDupes,
		PriorCursorSeq:   priorCursorSeq,
		RestoreAvailable: true,
		Purpose:          "pre_invocation_delta",
		TargetTokens:     max(int64(256), int64(maxKeep)*64),
	}
	admitPol, _ := contextelastic.NewAdmissionPolicy(contextelastic.OpaqueToken("pol", polRev, false), mode, mask, contextelastic.NewHostCapabilities(contextelastic.HostAntigravity, RoleWorker))
	if admitPol.Mode != mode {
		admitPol.Mode = mode
	}
	preview, admitErr := contextelastic.EvaluateAdmission(admitPol, snap, contextelastic.AdmissionLiveState{}, contextelastic.AdmissionRequest{
		Kind:       contextelastic.AdmissionKindBoardDelta,
		Handle:     &hdl,
		BoardDelta: &in,
	})
	if admitErr != nil {
		return BoardDeltaAdmitOutput{}, admitErr
	}

	// Score via resident context_admission_v1 backend too when non-off (never EvaluateSync).
	if e != nil {
		backend := e.buildBackend(mode)
		_, _ = backend.EvaluateAdmission(ctx, decisions.ContextElasticAdmissionInput{
			Policy:   admitPol,
			Snapshot: snap,
			Request: contextelastic.AdmissionRequest{
				Kind:       contextelastic.AdmissionKindBoardDelta,
				Handle:     &hdl,
				BoardDelta: &in,
			},
			Live: contextelastic.AdmissionLiveState{},
		}, decisions.ShadowMeta{SwarmID: swarmID, RunID: convID, NodeID: memberName})
	}

	// Select final kept entries: mandatory obligations ALWAYS come first and are NEVER
	// dropped by the passive cap; passive entries fill remaining slots up to maxKeep.
	mandatoryKeep := make([]BoardEntry, 0, len(relevantOldestFirst))
	passivePool := make([]BoardEntry, 0, len(relevantOldestFirst))
	latestSeqBySig := make(map[string]uint64)
	for _, entry := range relevantOldestFirst {
		if mandatorySeqs[entry.Seq] {
			mandatoryKeep = append(mandatoryKeep, entry)
			continue
		}
		eIntent := entryIntent(entry)
		sigKey := fmt.Sprintf("%s|%s|%s|%s", entry.Kind, entry.Action, eIntent, normalizeMemberName(entry.Author))
		if entry.Seq > latestSeqBySig[sigKey] {
			latestSeqBySig[sigKey] = entry.Seq
		}
	}
	omittedPassive := omittedCrossTurn
	for _, entry := range relevantOldestFirst {
		if mandatorySeqs[entry.Seq] {
			continue
		}
		eIntent := entryIntent(entry)
		sigKey := fmt.Sprintf("%s|%s|%s|%s", entry.Kind, entry.Action, eIntent, normalizeMemberName(entry.Author))
		if entry.Seq != latestSeqBySig[sigKey] {
			omittedPassive++
			continue
		}
		if prevSeq, ok := seenSnapshot[sigKey]; ok && entry.Seq <= prevSeq {
			continue
		}
		passivePool = append(passivePool, entry)
	}

	kept := make([]BoardEntry, 0, len(mandatoryKeep)+maxKeep)
	kept = append(kept, mandatoryKeep...)
	remPassive := maxKeep - len(mandatoryKeep)
	if remPassive < 0 {
		remPassive = 0
	}
	if len(passivePool) > remPassive {
		omittedPassive += len(passivePool) - remPassive
		passivePool = passivePool[len(passivePool)-remPassive:]
	}
	kept = append(kept, passivePool...)
	sort.Slice(kept, func(i, j int) bool { return kept[i].Seq < kept[j].Seq })

	// Only update cross-turn passive signature history when Context Elasticity actually mutates/emits.
	if mode.CanMutate() && len(kept) > 0 {
		e.mu.Lock()
		dst := e.seenPassiveByMember[memberKey]
		if dst == nil {
			dst = make(map[string]uint64)
			e.seenPassiveByMember[memberKey] = dst
		}
		for _, entry := range kept {
			if mandatorySeqs[entry.Seq] {
				continue
			}
			sigKey := fmt.Sprintf("%s|%s|%s|%s", entry.Kind, entry.Action, entryIntent(entry), normalizeMemberName(entry.Author))
			if entry.Seq > dst[sigKey] {
				dst[sigKey] = entry.Seq
			}
		}
		e.mu.Unlock()
	}

	return BoardDeltaAdmitOutput{
		Enabled:              mode.CanMutate(),
		Result:               preview.Result,
		KeptEntries:          kept,
		OmittedPassiveCount:  omittedPassive,
		OmittedObligations:   preview.Result.OmittedObligations,
		CursorAdvanceAllowed: preview.Result.CursorAdvanceAllowed && preview.Result.OmittedObligations == 0,
	}, nil
}

func sliceContainsFold(items []string, target string) bool {
	t := strings.TrimSpace(target)
	for _, it := range items {
		if strings.EqualFold(strings.TrimSpace(it), t) {
			return true
		}
	}
	return false
}

func mapSwarmMeteringToElastic(m string) contextelastic.MeteringClass {
	return contextelastic.NormalizeMeteringClass(m)
}

func mapCacheState(cold bool) contextelastic.CacheContinuity {
	if cold {
		return contextelastic.CacheContinuityCold
	}
	return contextelastic.CacheContinuityWarm
}

func mapElasticActionToCompactAction(a contextelastic.ActionKind) string {
	switch a {
	case contextelastic.ActionCompact, contextelastic.ActionJointTransition:
		return decisions.CompactActionCompactNow
	case contextelastic.ActionRotate:
		return decisions.CompactActionRotateSession
	case contextelastic.ActionDefer, contextelastic.ActionProject, contextelastic.ActionDemote:
		return decisions.CompactActionDeferBoundary
	default:
		return decisions.CompactActionKeep
	}
}

func parseContextElasticEnvInt(key string, def int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return v
}

func memberHasPendingReviewOrBallotLocked(ls *liveSwarm, normMem string) bool {
	if ls == nil || !ls.aggregate.Hydrated() || normMem == "" {
		return false
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) &&
			slices.Contains(t.RequiredWitnesses, normMem) && !hasMemberReviewedTask(t, normMem) {
			return true
		}
	}
	for _, gid := range ls.aggregate.Accords().Order() {
		ac := ls.aggregate.Accords().Record(gid)
		if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, normMem) &&
			!slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == normMem }) {
			return true
		}
	}
	return false
}

func shouldActuateElasticStandalone(
	pol ContextCompactPolicy,
	elasticMode contextelastic.Mode,
	effArm contextelastic.ArmID,
	role, legacyArm, action string,
	conf float64,
	pendingReviewOrVote bool,
) bool {
	return shouldActuateElasticStandaloneForMetering(pol, elasticMode, effArm, decisions.MeteringClassCall, role, legacyArm, action, conf, pendingReviewOrVote)
}

func shouldActuateElasticStandaloneForMetering(
	pol ContextCompactPolicy,
	elasticMode contextelastic.Mode,
	effArm contextelastic.ArmID,
	metering, role, legacyArm, action string,
	conf float64,
	pendingReviewOrVote bool,
) bool {
	if pendingReviewOrVote {
		return false
	}
	if elasticMode == contextelastic.ModeOff || elasticMode == contextelastic.ModeShadow {
		if pol.ElasticArm != "" {
			if ok, _ := CheckArmAllows(effArm, contextelastic.ActionCompact, false); !ok {
				return false
			}
		}
		return shouldActuateCompactForMetering(pol, metering, role, legacyArm, action, conf)
	}
	if !elasticMode.CanMutate() {
		return false
	}
	if role == RoleCoordinator && !pol.AllowCoordinatorActuate {
		return false
	}
	if decisions.NormalizeMeteringClass(metering) == decisions.MeteringClassWTU && !pol.AllowWTUActuate {
		return false
	}
	if ok, _ := CheckArmAllows(effArm, contextelastic.ActionCompact, false); !ok {
		return false
	}
	if action != decisions.CompactActionCompactNow {
		return false
	}
	return conf >= pol.MinConfCompact
}

func (e *swarmContextElastic) evalMemberResident(
	ctx context.Context,
	in decisions.ContextCompactInput,
	pol ContextCompactPolicy,
	elasticMode contextelastic.Mode,
	effArm contextelastic.ArmID,
	convID string,
	pendingReviewOrVote bool,
	cacheCold bool,
) (decisions.CompactEvalEvent, error) {
	now := time.Now().UTC()
	var hardWindow int64 = 200_000
	if e != nil && e.budgets != nil {
		if l, ok := e.budgets.Ledger(in.SwarmID); ok {
			if r := l.Root(); r.HardWindowTokens > 0 {
				hardWindow = r.HardWindowTokens
			}
		}
	}
	remMin := int64(1)
	remMax := int64(8)
	if in.ModelCalls > 0 {
		remMax = max(int64(1), int64(in.ModelCalls))
	}
	out, err := e.EvaluateResidentDecision(ctx, ResidentEvalInput{
		SwarmID:             in.SwarmID,
		TaskName:            in.TaskName,
		MemberName:          in.MemberName,
		ConvID:              convID,
		Role:                in.Role,
		Arm:                 effArm,
		Mode:                elasticMode,
		TriggerPoint:        in.TriggerPoint,
		Generation:          in.Generation,
		Metering:            in.MeteringClass,
		CurrentModel:        in.CurrentModel,
		CurrentCtxTokens:    in.LastCallCtxTokens,
		HardWindowTokens:    hardWindow,
		RemainingCalls:      contextelastic.Int64Range{Min: remMin, Max: remMax},
		BudgetRemainingPct:  in.BudgetRemainingPct,
		CacheCold:           cacheCold,
		RecentErrorCount:    in.RecentErrorsCount,
		PendingReviewOrVote: pendingReviewOrVote,
		AtIdleBoundary:      in.TriggerPoint != "mid_task",
		CleanLease:          in.TriggerPoint != "mid_task",
		Now:                 now,
	})
	if err != nil {
		return decisions.CompactEvalEvent{}, err
	}
	action := out.SwarmAction
	if action == "" {
		action = decisions.CompactActionKeep
	}
	return decisions.CompactEvalEvent{
		At:              now,
		TriggerPoint:    in.TriggerPoint,
		Action:          action,
		BaselineAction:  ComputeBaselineCompactAction(in, pol),
		DecisionID:      out.DecisionID,
		Reason:          string(out.Reason),
		Confidence:      out.Confidence,
		Urgency:         float64(out.Urgency),
		CtxBeforeTokens: in.LastCallCtxTokens,
		CallsAtEval:     in.ModelCalls,
		StepCount:       in.StepCount,
		IdleSeconds:     in.IdleSeconds,
		CacheCold:       cacheCold,
	}, nil
}

func (e *swarmContextElastic) acquireCompactExecutionGate(
	owner ContextActionOwner,
	action contextelastic.ActionKind,
	isPiggyback bool,
	isMidTask bool,
	swarmID, convID, normMem, canonTask, role string,
	snapGen uint64,
	seqKey string,
	decisionID string,
	pol ContextCompactPolicy,
	ls *liveSwarm,
) (*ContextActionTicket, bool) {
	if e == nil || e.gate == nil {
		return nil, true
	}
	elasticMode := EffectiveContextElasticMode(pol)
	var effArm contextelastic.ArmID
	if elasticMode.CanMutate() || pol.ElasticArm != "" {
		effArm = EffectiveContextElasticArm(pol, swarmID, canonTask)
	}
	polRev, _ := e.gate.PolicyRevision()
	pendingReviewOrVote := false
	reported := false
	if ls != nil {
		ls.mu.RLock()
		// Pending witness reviews / Accord ballots guard against context
		// mutations and worker tapers, but must not block verifier same-family
		// upward model escalation (verifiers are actively reviewing a reported
		// task when escalated).
		if !(owner == ActionOwnerTaper && action == contextelastic.ActionEscalate && !isMidTask && strings.EqualFold(strings.TrimSpace(role), RoleVerifier)) {
			pendingReviewOrVote = memberHasPendingReviewOrBallotLocked(ls, normMem)
		}
		if isMidTask {
			if t := ls.aggregate.Task(canonTask); t != nil && t.Status == TaskStatusReported {
				reported = true
			}
		}
		ls.mu.RUnlock()
	}
	ticket, _, err := e.gate.TryAcquire(owner, action, decisionID, ContextActionPreconditions{
		SwarmID:             swarmID,
		TaskName:            canonTask,
		MemberName:          normMem,
		ConvID:              convID,
		Role:                role,
		Arm:                 effArm,
		Generation:          snapGen,
		PolicyRevision:      polRev,
		Reported:            reported,
		PendingReviewOrVote: pendingReviewOrVote,
		IsPiggyback:         isPiggyback,
		StepKey:             seqKey,
	})
	if err != nil || ticket == nil {
		return nil, false
	}
	if seqKey != "" && !e.gate.ReserveTicketCheckpoint(ticket, swarmID, canonTask, snapGen, seqKey) {
		e.gate.Release(ticket)
		return nil, false
	}
	return ticket, true
}

func (e *swarmContextElastic) releaseCompactExecutionGate(
	ticket *ContextActionTicket,
	swarmID, decisionID string,
	action contextelastic.ActionKind,
	pol ContextCompactPolicy,
	ok bool,
	rpcErr error,
	now time.Time,
) {
	if e == nil || e.gate == nil || ticket == nil {
		return
	}
	mode := EffectiveContextElasticMode(pol)
	state := contextelastic.EffectConfirmed
	reason := contextelastic.ReasonOK
	if !ok {
		if rpcErr != nil && isAmbiguousCompactionError(rpcErr) && mode.CanMutate() {
			state = contextelastic.EffectUnknown
			reason = contextelastic.ReasonAmbiguousOutcome
		} else {
			state = contextelastic.EffectFailed
			reason = contextelastic.ReasonUnsafeBoundary
		}
	}
	e.gate.CommitAndRelease(ticket, &contextelastic.EffectReceipt{
		SchemaVersion:      contextelastic.SchemaVersion,
		DecisionID:         nonEmpty(decisionID, fmt.Sprintf("dec_%d", ticket.TicketID)),
		ScopeID:            nonEmpty(swarmID, "scope_default"),
		Action:             action,
		State:              state,
		Reason:             reason,
		Mode:               mode,
		Arm:                orDefaultArm(ticket.Arm),
		HostSurface:        contextelastic.HostAntigravity,
		Metering:           contextelastic.MeteringToken,
		Source:             "swarm_compact_controller",
		ObservationHorizon: "immediate",
		RecordedAt:         now,
	})
}

func isAmbiguousCompactionError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "timeout") || strings.Contains(msg, "ambiguous") || strings.Contains(msg, "connection reset") || strings.Contains(msg, "eof")
}

