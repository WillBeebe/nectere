package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	experimentTrackerQueueCap = 4096
	experimentTrackerOpTimout = 5 * time.Second
	expConfigCacheTTL         = 10 * time.Second
	precheckDeferredTTL       = 5 * time.Minute
	fariScanMaxFiles          = 16
	fariScanMaxFileBytes      = 256 * 1024
)

type expConfigCache struct {
	specs    []decisions.ExperimentSpec
	byFlag   map[string][]decisions.ExperimentSpec
	loadedAt time.Time
	epoch    int64
}

type precheckDeferredEntry struct {
	deferredAt    time.Time
	witnessNames  []string
	reportBytes   []byte
	artSlot       string
	artDigest     string
	wtuAvoidedEst float64
	artSize       int64
	deferredCount int
	hasScriptum   bool
}

type precheckCaughtEntry struct {
	wtuAvoided  float64
	caughtCount int
	caught      bool
}

type claimTelemetrySnap struct {
	usage       *experimentTaskUsage
	bucketID    string
	quotaPct    float64
	claimedAtNs int64
	count429    int
	hasBucket   bool
}

type expManagerRuntime struct {
	cfgCache         atomic.Pointer[expConfigCache]
	replayedStore    atomic.Pointer[decisions.Store]
	stickyCache      sync.Map
	deferredPrecheck sync.Map
	precheckCaught   sync.Map
	claimTelemetry   sync.Map
	reviewWindows    sync.Map
	segReg           *usageSegmentRegistry
	funnel           *experimentFunnelTracker
	refreshing       atomic.Bool
}

var expRuntimeByManager sync.Map // map[*Manager]*expManagerRuntime

func (m *Manager) expRuntime() *expManagerRuntime {
	if m == nil {
		return nil
	}
	if raw, ok := expRuntimeByManager.Load(m); ok {
		return raw.(*expManagerRuntime)
	}
	rt := &expManagerRuntime{
		segReg: newUsageSegmentRegistry(),
		funnel: newExperimentFunnelTracker(),
	}
	actual, _ := expRuntimeByManager.LoadOrStore(m, rt)
	return actual.(*expManagerRuntime)
}

func (rt *expManagerRuntime) segments() *usageSegmentRegistry {
	return rt.segReg
}

func expTaskMapKey(swarmID, taskName string) string {
	return swarmID + "\x00" + taskName
}

func expStickyCacheKey(expID, unitKey string) string {
	return expID + "\x00" + unitKey
}

func expPrecheckMapKey(swarmID, taskName string, gen uint64) string {
	return swarmID + "\x00" + taskName + "\x00" + strconv.FormatUint(gen, 10)
}

func sortExpSpecsForCache(exps []decisions.ExperimentSpec) {
	slices.SortFunc(exps, func(a, b decisions.ExperimentSpec) int {
		if a.UpdatedAtNs > b.UpdatedAtNs {
			return -1
		}
		if a.UpdatedAtNs < b.UpdatedAtNs {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
}

func (m *Manager) clearExperimentCache() {
	if m == nil {
		return
	}
	if raw, ok := expRuntimeByManager.Load(m); ok {
		rt := raw.(*expManagerRuntime)
		rt.cfgCache.Store(nil)
		rt.replayedStore.Store(nil)
		rt.stickyCache.Clear()
		rt.deferredPrecheck.Clear()
		rt.precheckCaught.Clear()
		rt.claimTelemetry.Clear()
		rt.reviewWindows.Clear()
		rt.segReg.clear()
		rt.funnel.clear()
	}
}

// RefreshExperimentCache synchronously loads experiment definitions and the active
// runtime epoch from SQLite and atomically swaps the lock-free snapshot used by
// IsExperimentEnabledFast.
func (m *Manager) RefreshExperimentCache(ctx context.Context) error {
	if m == nil {
		return nil
	}
	reg := m.ExperimentRegistry()
	if reg == nil {
		m.clearExperimentCache()
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	specs, err := reg.ListExperiments(ctx, decisions.ExperimentFilter{})
	if err != nil {
		return err
	}
	sortExpSpecsForCache(specs)
	byFlag := make(map[string][]decisions.ExperimentSpec, len(specs))
	for _, sp := range specs {
		fk := strings.TrimSpace(sp.FlagKey)
		if fk == "" {
			continue
		}
		byFlag[fk] = append(byFlag[fk], sp)
	}
	curEpoch := int64(1)
	if ep, epErr := reg.CurrentRuntimeEpoch(ctx); epErr == nil && ep.Epoch > 0 {
		curEpoch = ep.Epoch
	}
	rt := m.expRuntime()
	if rt == nil {
		return nil
	}
	for _, sp := range specs {
		if sp.State == decisions.ExperimentStateKilled || sp.State == decisions.ExperimentStateRolledBack {
			prefix := sp.ID + "\x00"
			rt.stickyCache.Range(func(k, _ any) bool {
				if ks, ok := k.(string); ok && strings.HasPrefix(ks, prefix) {
					rt.stickyCache.Delete(k)
				}
				return true
			})
		}
	}
	rt.cfgCache.Store(&expConfigCache{
		specs:    specs,
		byFlag:   byFlag,
		loadedAt: time.Now().UTC(),
		epoch:    curEpoch,
	})
	return nil
}

// RefreshExperimentCacheAsync refreshes the lock-free experiment cache on a tracked
// background goroutine without blocking the caller or holding locks. When attached to
// a new store with pending durable terminal intents or open telemetry gaps, it also
// starts the experiment tracker immediately so outstanding work replays on startup.
func (m *Manager) RefreshExperimentCacheAsync() {
	if m == nil || m.closing.Load() {
		return
	}
	reg := m.ExperimentRegistry()
	if reg == nil {
		return
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	if st := m.resolveExperimentStore(); st != nil && rt.replayedStore.Swap(st) != st {
		checkCtx, checkCancel := freshExperimentWriteCtx(nil)
		hasPending, err := reg.HasPendingDurableWork(checkCtx)
		checkCancel()
		if err == nil && hasPending {
			_ = m.ensureExperimentTracker()
		}
	}
	if !rt.refreshing.CompareAndSwap(false, true) {
		return
	}
	started := m.launchAsync(func() {
		defer rt.refreshing.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
		defer cancel()
		_ = m.RefreshExperimentCache(ctx)
	})
	if !started {
		rt.refreshing.Store(false)
	}
}

// IsExperimentEnabledFast evaluates flagKey for unitKey against the lock-free
// atomic experiment config cache and in-memory sticky map (zero SQLite I/O on
// caller's goroutine), triggering asynchronous sticky persistence and stale
// cache reloads off-thread when needed.
func (m *Manager) IsExperimentEnabledFast(flagKey, unitKey string) (bool, decisions.ExperimentEvalResult) {
	fk := strings.TrimSpace(flagKey)
	uk := strings.TrimSpace(unitKey)
	failClosed := decisions.ExperimentEvalResult{
		FlagKey: fk,
		Arm:     decisions.ArmControl,
	}
	if m == nil || fk == "" || uk == "" {
		return false, failClosed
	}
	rt := m.expRuntime()
	if rt == nil {
		return false, failClosed
	}
	snap := rt.cfgCache.Load()
	if snap == nil {
		m.RefreshExperimentCacheAsync()
		return false, failClosed
	}
	if time.Since(snap.loadedAt) > expConfigCacheTTL {
		m.RefreshExperimentCacheAsync()
	}
	candidates := snap.byFlag[fk]
	if len(candidates) == 0 {
		return false, failClosed
	}

	epochForSpec := func(sp decisions.ExperimentSpec) int64 {
		if sp.RuntimeEpoch > 0 {
			return sp.RuntimeEpoch
		}
		if snap.epoch > 0 {
			return snap.epoch
		}
		return 1
	}

	for _, exp := range candidates {
		if !decisions.IsOccupyingExperimentState(exp.State) {
			continue
		}
		if raw, ok := rt.stickyCache.Load(expStickyCacheKey(exp.ID, uk)); ok {
			res := raw.(decisions.ExperimentEvalResult)
			res.State = exp.State
			res.Sticky = true
			res.InSlice = true
			res.Enabled = res.Arm == decisions.ArmTreatment
			return res.Enabled, res
		}
	}

	var firstOutOfSlice *decisions.ExperimentEvalResult
	for _, exp := range candidates {
		if !decisions.IsActiveExperimentState(exp.State) {
			continue
		}
		arm, bucket, inSlice, assigned := decisions.AssignExperimentForSpec(exp, uk)
		if !assigned || !inSlice {
			if firstOutOfSlice == nil {
				res := decisions.ExperimentEvalResult{
					ExperimentID: exp.ID,
					FlagKey:      exp.FlagKey,
					Layer:        exp.Layer,
					Arm:          decisions.ArmControl,
					State:        exp.State,
					RuntimeEpoch: epochForSpec(exp),
					StageAtNs:    exp.LastTransitionAtNs,
					TreatmentPct: exp.TreatmentPct,
					Bucket:       bucket,
					Enabled:      false,
					Sticky:       false,
					InSlice:      false,
				}
				firstOutOfSlice = &res
			}
			continue
		}
		res := decisions.ExperimentEvalResult{
			ExperimentID: exp.ID,
			FlagKey:      exp.FlagKey,
			Layer:        exp.Layer,
			Arm:          arm,
			State:        exp.State,
			RuntimeEpoch: epochForSpec(exp),
			StageAtNs:    exp.LastTransitionAtNs,
			TreatmentPct: exp.TreatmentPct,
			Bucket:       bucket,
			Enabled:      arm == decisions.ArmTreatment,
			Sticky:       false,
			InSlice:      true,
		}
		sKey := expStickyCacheKey(exp.ID, uk)
		if actual, loaded := rt.stickyCache.LoadOrStore(sKey, res); loaded {
			prev := actual.(decisions.ExperimentEvalResult)
			prev.State = exp.State
			prev.Sticky = true
			prev.InSlice = true
			prev.Enabled = prev.Arm == decisions.ArmTreatment
			rt.funnel.recordAssigned(uk, prev.ExperimentID, prev.Arm)
			return prev.Enabled, prev
		}
		rt.funnel.recordAssigned(uk, res.ExperimentID, res.Arm)
		if reg := m.ExperimentRegistry(); reg != nil {
			if tr := m.ensureExperimentTracker(); tr != nil {
				tr.enqueue(expAsyncEvent{
					kind: expEvPersistSticky,
					sticky: &expStickyPayload{
						Registry: reg,
						FlagKey:  fk,
						UnitKey:  uk,
					},
				})
			}
		}
		return res.Enabled, res
	}

	for _, exp := range candidates {
		if exp.State == decisions.ExperimentStateGraduated {
			res := decisions.ExperimentEvalResult{
				ExperimentID: exp.ID,
				FlagKey:      exp.FlagKey,
				Layer:        exp.Layer,
				Arm:          decisions.ArmTreatment,
				State:        exp.State,
				RuntimeEpoch: epochForSpec(exp),
				StageAtNs:    exp.LastTransitionAtNs,
				TreatmentPct: exp.TreatmentPct,
				Bucket:       0,
				Enabled:      true,
				Sticky:       false,
				InSlice:      true,
			}
			return true, res
		}
	}

	if firstOutOfSlice != nil {
		return false, *firstOutOfSlice
	}
	head := candidates[0]
	return false, decisions.ExperimentEvalResult{
		ExperimentID: head.ID,
		FlagKey:      head.FlagKey,
		Layer:        head.Layer,
		Arm:          decisions.ArmControl,
		State:        head.State,
		RuntimeEpoch: epochForSpec(head),
		Enabled:      false,
	}
}

type expEventKind uint8

const (
	expEvBarrier expEventKind = iota + 1
	expEvClaim
	expEvFinalize
	expEvPersistSticky
	expEvScanFariCandidates
	expEvUsageSegment
	expEvQuota429
)

// expClaimSnapshot stores claim-time sticky experiment assignments and task
// lifecycle counters per unit_key (swarm_id:task_name) strictly on the tracker worker.
// Pointer-containing fields precede scalar fields for GC efficiency.
type expClaimSnapshot struct {
	ArmVector       map[string]string
	Assignments     []decisions.ExperimentEvalResult
	LastAssignee    string
	BucketID        string
	StartedAt       time.Time
	QuotaPctAtClaim float64
	PriorDissents   int
	EscDelta        int
	LastEscRung     int
	ClaimBucket429  int
	HasClaimBucket  bool
}

type expClaimPayload struct {
	Registry        *decisions.ExperimentRegistry
	UnitKey         string
	SwarmID         string
	TaskName        string
	MemberName      string
	BucketID        string
	Now             time.Time
	QuotaPctAtClaim float64
	Generation      uint64
	MemberEscRng    int
	Bucket429Count  int
	HasBucket       bool
}

type expFinalizePayload struct {
	Registry            *decisions.ExperimentRegistry
	Manager             *Manager
	IntentKey           string
	UnitKey             string
	SwarmID             string
	TaskName            string
	MemberName          string
	Role                string
	CostTier            string
	ModelID             string
	ConvID              string
	CurEnum             string
	CurLabel            string
	CurReq              string
	TaperCategory       string
	TaperGroup          string
	TaperNotes          string
	Outcome             string
	ExplicitSourceKind  string
	SourceKind          string
	RuntimeRevision     string
	TraceDigest         string
	Mode                string
	BucketID            string
	FariScheduleSHA256  string
	StartedAtFallback   time.Time
	Now                 time.Time
	TaperLastAccounted  lsclient.TokenUsage
	CompactBaseUsage    lsclient.TokenUsage
	CompactLastUsage    lsclient.TokenUsage
	Generation          uint64
	CostUSD             float64
	QuotaPctAtClaim     float64
	WTUAvoidedEst       float64
	WorkerWTU           float64
	VerifierWTU         float64
	TaperWTU            float64
	TotalTokens         int64
	InputTokens         int64
	CacheReadTokens     int64
	OutputTokens        int64
	PeakCtxTokens       int64
	CurGenDissents      int
	TaperDissents       int
	CompactDissents     int
	TaperEscalations    int
	MemberEscRung       int
	ErrorCount          int
	CompactModelRank    int
	Bucket429Count      int
	Claim429SinceNs     int64
	Finalize429UntilNs  int64
	CostValid           bool
	WorkerValid         bool
	VerifierValid       bool
	Accepted            bool
	AutoReclaim         bool
	HasTaper            bool
	HasCompact          bool
	CompactReported     bool
	IsRemote            bool
	FlashPrecheckCaught bool
	HasUsage            bool
}

type expStickyPayload struct {
	Registry *decisions.ExperimentRegistry
	FlagKey  string
	UnitKey  string
}

type expScanFariPayload struct {
	Manager       *Manager
	Store         *decisions.Store
	OwnedPaths    []string
	WorkspaceRoot string
	SwarmID       string
	TaskName      string
	MemberName    string
	ExperimentID  string
	Arm           string
	Now           time.Time
}

type expUsageSegmentRefresh struct {
	Manager      *Manager
	CloseState   usageSegmentCloseState
	EndModelID   string
	CloseReason  string
	EndResetAt   time.Time
	EndedAt      time.Time
	CloseConvSeq uint64
}

type expUsageSegmentPayload struct {
	Store   *decisions.Store
	Refresh *expUsageSegmentRefresh
	Segment decisions.UsageSegment
}

type expQuota429Payload struct {
	Store *decisions.Store
	Event decisions.Quota429Event
}

type expAsyncEvent struct {
	barrier  chan struct{}
	claim    *expClaimPayload
	finalize *expFinalizePayload
	sticky   *expStickyPayload
	fariScan *expScanFariPayload
	usageSeg *expUsageSegmentPayload
	quota429 *expQuota429Payload
	kind     expEventKind
}

// expTerminalIntentPayload is the sanitized, zero-raw-content durable replay
// representation of a terminal expFinalizePayload persisted in SQLite before
// best-effort channel notification.
type expTerminalIntentPayload struct {
	UnitKey             string  `json:"unit_key"`
	SwarmID             string  `json:"swarm_id"`
	TaskName            string  `json:"task_name"`
	MemberName          string  `json:"member_name,omitempty"`
	Role                string  `json:"role,omitempty"`
	CostTier            string  `json:"cost_tier,omitempty"`
	ModelID             string  `json:"model_id,omitempty"`
	CurEnum             string  `json:"cur_enum,omitempty"`
	CurLabel            string  `json:"cur_label,omitempty"`
	CurReq              string  `json:"cur_req,omitempty"`
	TaperCategory       string  `json:"taper_category,omitempty"`
	TaperGroup          string  `json:"taper_group,omitempty"`
	TaperNotes          string  `json:"taper_notes,omitempty"`
	Outcome             string  `json:"outcome"`
	ExplicitSourceKind  string  `json:"explicit_source_kind,omitempty"`
	SourceKind          string  `json:"source_kind,omitempty"`
	RuntimeRevision     string  `json:"runtime_revision,omitempty"`
	TraceDigest         string  `json:"trace_digest,omitempty"`
	Mode                string  `json:"mode,omitempty"`
	BucketID            string  `json:"bucket_id,omitempty"`
	FariScheduleSHA256  string  `json:"fari_schedule_sha256,omitempty"`
	StartedAtNs         int64   `json:"started_at_ns,omitempty"`
	CompletedAtNs       int64   `json:"completed_at_ns,omitempty"`
	Generation          uint64  `json:"generation"`
	CostUSD             float64 `json:"cost_usd,omitempty"`
	QuotaPctAtClaim     float64 `json:"quota_pct_at_claim,omitempty"`
	WTUAvoidedEst       float64 `json:"wtu_avoided_est,omitempty"`
	WorkerWTU           float64 `json:"worker_wtu,omitempty"`
	VerifierWTU         float64 `json:"verifier_wtu,omitempty"`
	TaperWTU            float64 `json:"taper_wtu,omitempty"`
	TotalTokens         int64   `json:"total_tokens,omitempty"`
	InputTokens         int64   `json:"input_tokens,omitempty"`
	CacheReadTokens     int64   `json:"cache_read_tokens,omitempty"`
	OutputTokens        int64   `json:"output_tokens,omitempty"`
	PeakCtxTokens       int64   `json:"peak_ctx_tokens,omitempty"`
	CurGenDissents      int     `json:"cur_gen_dissents,omitempty"`
	TaperDissents       int     `json:"taper_dissents,omitempty"`
	CompactDissents     int     `json:"compact_dissents,omitempty"`
	TaperEscalations    int     `json:"taper_escalations,omitempty"`
	MemberEscRung       int     `json:"member_esc_rung,omitempty"`
	ErrorCount          int     `json:"error_count,omitempty"`
	Bucket429Count      int     `json:"bucket_429_count,omitempty"`
	Claim429SinceNs     int64   `json:"claim_429_since_ns,omitempty"`
	Finalize429UntilNs  int64   `json:"finalize_429_until_ns,omitempty"`
	CostValid           bool    `json:"cost_valid,omitempty"`
	WorkerValid         bool    `json:"worker_valid,omitempty"`
	VerifierValid       bool    `json:"verifier_valid,omitempty"`
	Accepted            bool    `json:"accepted,omitempty"`
	HasTaper            bool    `json:"has_taper,omitempty"`
	HasCompact          bool    `json:"has_compact,omitempty"`
	CompactReported     bool    `json:"compact_reported,omitempty"`
	IsRemote            bool    `json:"is_remote,omitempty"`
	FlashPrecheckCaught bool    `json:"flash_precheck_caught,omitempty"`
}

func encodeTerminalIntentPayload(p *expFinalizePayload) (string, error) {
	if p == nil {
		return "", fmt.Errorf("nil finalize payload")
	}
	wire := expTerminalIntentPayload{
		UnitKey:             p.UnitKey,
		SwarmID:             p.SwarmID,
		TaskName:            p.TaskName,
		MemberName:          p.MemberName,
		Role:                p.Role,
		CostTier:            p.CostTier,
		ModelID:             p.ModelID,
		CurEnum:             p.CurEnum,
		CurLabel:            p.CurLabel,
		CurReq:              p.CurReq,
		TaperCategory:       p.TaperCategory,
		TaperGroup:          p.TaperGroup,
		TaperNotes:          p.TaperNotes,
		Outcome:             p.Outcome,
		ExplicitSourceKind:  p.ExplicitSourceKind,
		SourceKind:          p.SourceKind,
		RuntimeRevision:     p.RuntimeRevision,
		TraceDigest:         p.TraceDigest,
		Mode:                p.Mode,
		BucketID:            p.BucketID,
		FariScheduleSHA256:  p.FariScheduleSHA256,
		StartedAtNs:         p.StartedAtFallback.UTC().UnixNano(),
		CompletedAtNs:       p.Now.UTC().UnixNano(),
		Generation:          p.Generation,
		CostUSD:             p.CostUSD,
		QuotaPctAtClaim:     p.QuotaPctAtClaim,
		WTUAvoidedEst:       p.WTUAvoidedEst,
		WorkerWTU:           p.WorkerWTU,
		VerifierWTU:         p.VerifierWTU,
		TaperWTU:            p.TaperWTU,
		TotalTokens:         p.TotalTokens,
		InputTokens:         p.InputTokens,
		CacheReadTokens:     p.CacheReadTokens,
		OutputTokens:        p.OutputTokens,
		PeakCtxTokens:       p.PeakCtxTokens,
		CurGenDissents:      p.CurGenDissents,
		TaperDissents:       p.TaperDissents,
		CompactDissents:     p.CompactDissents,
		TaperEscalations:    p.TaperEscalations,
		MemberEscRung:       p.MemberEscRung,
		ErrorCount:          p.ErrorCount,
		Bucket429Count:      p.Bucket429Count,
		Claim429SinceNs:     p.Claim429SinceNs,
		Finalize429UntilNs:  p.Finalize429UntilNs,
		CostValid:           p.CostValid,
		WorkerValid:         p.WorkerValid,
		VerifierValid:       p.VerifierValid,
		Accepted:            p.Accepted,
		HasTaper:            p.HasTaper,
		HasCompact:          p.HasCompact,
		CompactReported:     p.CompactReported,
		IsRemote:            p.IsRemote,
		FlashPrecheckCaught: p.FlashPrecheckCaught,
	}
	b, err := json.Marshal(wire)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func decodeTerminalIntentPayload(raw string, reg *decisions.ExperimentRegistry, mgr *Manager, intentKey string) (*expFinalizePayload, error) {
	var wire expTerminalIntentPayload
	if err := json.Unmarshal([]byte(raw), &wire); err != nil {
		return nil, err
	}
	var startedAt, completedAt time.Time
	if wire.StartedAtNs > 0 {
		startedAt = time.Unix(0, wire.StartedAtNs).UTC()
	}
	if wire.CompletedAtNs > 0 {
		completedAt = time.Unix(0, wire.CompletedAtNs).UTC()
	} else {
		completedAt = time.Now().UTC()
	}
	return &expFinalizePayload{
		Registry:            reg,
		Manager:             mgr,
		IntentKey:           intentKey,
		UnitKey:             wire.UnitKey,
		SwarmID:             wire.SwarmID,
		TaskName:            wire.TaskName,
		MemberName:          wire.MemberName,
		Role:                wire.Role,
		CostTier:            wire.CostTier,
		ModelID:             wire.ModelID,
		CurEnum:             wire.CurEnum,
		CurLabel:            wire.CurLabel,
		CurReq:              wire.CurReq,
		TaperCategory:       wire.TaperCategory,
		TaperGroup:          wire.TaperGroup,
		TaperNotes:          wire.TaperNotes,
		Outcome:             wire.Outcome,
		ExplicitSourceKind:  wire.ExplicitSourceKind,
		SourceKind:          wire.SourceKind,
		RuntimeRevision:     wire.RuntimeRevision,
		TraceDigest:         wire.TraceDigest,
		Mode:                wire.Mode,
		BucketID:            wire.BucketID,
		FariScheduleSHA256:  wire.FariScheduleSHA256,
		StartedAtFallback:   startedAt,
		Now:                 completedAt,
		Generation:          wire.Generation,
		CostUSD:             wire.CostUSD,
		QuotaPctAtClaim:     wire.QuotaPctAtClaim,
		WTUAvoidedEst:       wire.WTUAvoidedEst,
		WorkerWTU:           wire.WorkerWTU,
		VerifierWTU:         wire.VerifierWTU,
		TaperWTU:            wire.TaperWTU,
		TotalTokens:         wire.TotalTokens,
		InputTokens:         wire.InputTokens,
		CacheReadTokens:     wire.CacheReadTokens,
		OutputTokens:        wire.OutputTokens,
		PeakCtxTokens:       wire.PeakCtxTokens,
		CurGenDissents:      wire.CurGenDissents,
		TaperDissents:       wire.TaperDissents,
		CompactDissents:     wire.CompactDissents,
		TaperEscalations:    wire.TaperEscalations,
		MemberEscRung:       wire.MemberEscRung,
		ErrorCount:          wire.ErrorCount,
		Bucket429Count:      wire.Bucket429Count,
		Claim429SinceNs:     wire.Claim429SinceNs,
		Finalize429UntilNs:  wire.Finalize429UntilNs,
		CostValid:           wire.CostValid,
		WorkerValid:         wire.WorkerValid,
		VerifierValid:       wire.VerifierValid,
		Accepted:            wire.Accepted,
		HasTaper:            wire.HasTaper,
		HasCompact:          wire.HasCompact,
		CompactReported:     wire.CompactReported,
		IsRemote:            wire.IsRemote,
		FlashPrecheckCaught: wire.FlashPrecheckCaught,
	}, nil
}

type pendingExperimentRetry struct {
	registry    *decisions.ExperimentRegistry
	trials      []decisions.ExperimentTrial
	trialGapIDs []string
	completion  *decisions.ExperimentCompletionEvent
	gapIDs      []string
	intentKey   string
}

// experimentTracker serializes claim-time sticky evaluation snapshots and
// terminal trial persistence off ls.mu via a single FIFO background worker.
// Pointer-containing fields precede scalar fields for GC efficiency.
type experimentTracker struct {
	mgr                       *Manager
	events                    chan expAsyncEvent
	stopCh                    chan struct{}
	doneCh                    chan struct{}
	claims                    map[string]*expClaimSnapshot
	claimPayloads             map[string]*expClaimPayload
	overflowClaims            map[string]*expClaimPayload
	overflowFinalizes         []*expFinalizePayload
	finalizedJobs             map[string]struct{}
	pendingRetries            []pendingExperimentRetry
	onBeforeRecordTrial       atomic.Pointer[func(decisions.ExperimentTrial) error]
	onBeforeRecordGap         atomic.Pointer[func(decisions.ExperimentFeedGap) error]
	onBeforePublishCompletion atomic.Pointer[func(decisions.ExperimentCompletionEvent) error]

	overflowMu        sync.Mutex
	stopOnce          sync.Once
	closed            atomic.Bool
	aborted           atomic.Bool
	dropped           atomic.Uint64
	gapWriteErrors    atomic.Uint64
	intentWriteErrors atomic.Uint64
	lastReplayedDrop  uint64
}

func freshExperimentWriteCtx(_ context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), experimentTrackerOpTimout)
}

func (tr *experimentTracker) setOnBeforeRecordTrial(fn func(decisions.ExperimentTrial) error) {
	if tr == nil {
		return
	}
	if fn == nil {
		tr.onBeforeRecordTrial.Store(nil)
		return
	}
	tr.onBeforeRecordTrial.Store(&fn)
}

func (tr *experimentTracker) beforeRecordTrial(trial decisions.ExperimentTrial) error {
	if tr == nil {
		return nil
	}
	if fn := tr.onBeforeRecordTrial.Load(); fn != nil && *fn != nil {
		return (*fn)(trial)
	}
	return nil
}

func (tr *experimentTracker) setOnBeforeRecordGap(fn func(decisions.ExperimentFeedGap) error) {
	if tr == nil {
		return
	}
	if fn == nil {
		tr.onBeforeRecordGap.Store(nil)
		return
	}
	tr.onBeforeRecordGap.Store(&fn)
}

func (tr *experimentTracker) beforeRecordGap(gap decisions.ExperimentFeedGap) error {
	if tr == nil {
		return nil
	}
	if fn := tr.onBeforeRecordGap.Load(); fn != nil && *fn != nil {
		return (*fn)(gap)
	}
	return nil
}

func (tr *experimentTracker) setOnBeforePublishCompletion(fn func(decisions.ExperimentCompletionEvent) error) {
	if tr == nil {
		return
	}
	if fn == nil {
		tr.onBeforePublishCompletion.Store(nil)
		return
	}
	tr.onBeforePublishCompletion.Store(&fn)
}

func (tr *experimentTracker) beforePublishCompletion(ev decisions.ExperimentCompletionEvent) error {
	if tr == nil {
		return nil
	}
	if fn := tr.onBeforePublishCompletion.Load(); fn != nil && *fn != nil {
		return (*fn)(ev)
	}
	return nil
}

func (tr *experimentTracker) recordExperimentGapChecked(reg *decisions.ExperimentRegistry, gap decisions.ExperimentFeedGap) error {
	if reg == nil {
		return fmt.Errorf("nil experiment registry")
	}
	if err := tr.beforeRecordGap(gap); err != nil {
		if tr != nil {
			tr.gapWriteErrors.Add(1)
		}
		return err
	}
	gapCtx, gapCancel := freshExperimentWriteCtx(nil)
	defer gapCancel()
	if err := reg.RecordExperimentGap(gapCtx, gap); err != nil {
		if tr != nil {
			tr.gapWriteErrors.Add(1)
		}
		return err
	}
	return nil
}

func (tr *experimentTracker) persistTerminalIntent(reg *decisions.ExperimentRegistry, p *expFinalizePayload) (string, error) {
	if p == nil {
		return "", fmt.Errorf("nil finalize payload")
	}
	intentKey := nonEmpty(p.IntentKey, decisions.TerminalIntentKey(p.UnitKey, int(p.Generation)))
	if reg == nil {
		return intentKey, fmt.Errorf("nil experiment registry")
	}
	payloadJSON, err := encodeTerminalIntentPayload(p)
	if err != nil {
		if tr != nil {
			tr.intentWriteErrors.Add(1)
		}
		return intentKey, err
	}
	iCtx, iCancel := freshExperimentWriteCtx(nil)
	defer iCancel()
	if err := reg.RecordTerminalIntent(iCtx, decisions.ExperimentTerminalIntent{
		IntentKey:   intentKey,
		JobID:       p.UnitKey,
		SwarmID:     p.SwarmID,
		TaskName:    p.TaskName,
		TerminalGen: int(p.Generation),
		Outcome:     p.Outcome,
		PayloadJSON: payloadJSON,
	}); err != nil {
		if tr != nil {
			tr.intentWriteErrors.Add(1)
		}
		return intentKey, err
	}
	return intentKey, nil
}

func (tr *experimentTracker) recordOverflowClaim(cp *expClaimPayload) {
	if tr == nil || cp == nil || cp.UnitKey == "" {
		return
	}
	tr.overflowMu.Lock()
	if tr.overflowClaims == nil {
		tr.overflowClaims = make(map[string]*expClaimPayload)
	}
	tr.overflowClaims[cp.UnitKey] = cp
	tr.overflowMu.Unlock()
}

func (tr *experimentTracker) recordOverflowFinalize(fp *expFinalizePayload) {
	if tr == nil || fp == nil || fp.UnitKey == "" {
		return
	}
	tr.overflowMu.Lock()
	tr.overflowFinalizes = append(tr.overflowFinalizes, fp)
	tr.overflowMu.Unlock()
}

func (tr *experimentTracker) takeOverflowClaims() []*expClaimPayload {
	if tr == nil {
		return nil
	}
	tr.overflowMu.Lock()
	defer tr.overflowMu.Unlock()
	if len(tr.overflowClaims) == 0 {
		return nil
	}
	out := make([]*expClaimPayload, 0, len(tr.overflowClaims))
	for k, cp := range tr.overflowClaims {
		out = append(out, cp)
		delete(tr.overflowClaims, k)
	}
	return out
}

func (tr *experimentTracker) takeOverflowFinalizes() []*expFinalizePayload {
	if tr == nil {
		return nil
	}
	tr.overflowMu.Lock()
	defer tr.overflowMu.Unlock()
	if len(tr.overflowFinalizes) == 0 {
		return nil
	}
	out := tr.overflowFinalizes
	tr.overflowFinalizes = nil
	return out
}

func newExperimentTracker(mgr *Manager) *experimentTracker {
	tr := &experimentTracker{
		mgr:            mgr,
		events:         make(chan expAsyncEvent, experimentTrackerQueueCap),
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
		claims:         make(map[string]*expClaimSnapshot),
		claimPayloads:  make(map[string]*expClaimPayload),
		overflowClaims: make(map[string]*expClaimPayload),
		finalizedJobs:  make(map[string]struct{}),
	}
	go tr.run()
	return tr
}

func (tr *experimentTracker) enqueue(ev expAsyncEvent) bool {
	if tr == nil || tr.closed.Load() {
		return false
	}
	select {
	case tr.events <- ev:
		return true
	default:
		tr.dropped.Add(1)
		return false
	}
}

func (tr *experimentTracker) flush(ctx context.Context) error {
	if tr == nil || tr.closed.Load() {
		return nil
	}
	ack := make(chan struct{})
	ev := expAsyncEvent{
		kind:    expEvBarrier,
		barrier: ack,
	}
	select {
	case tr.events <- ev:
	case <-tr.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-ack:
		return nil
	case <-tr.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (tr *experimentTracker) stop() {
	if tr == nil {
		return
	}
	tr.closed.Store(true)
	tr.stopOnce.Do(func() {
		close(tr.stopCh)
	})
	<-tr.doneCh
}

// crashForTest stops the tracker goroutine immediately without draining queued
// events or running shutdown replay, simulating an abrupt process crash cleanly
// without leaking goroutines under -race.
func (tr *experimentTracker) crashForTest() {
	if tr == nil {
		return
	}
	tr.aborted.Store(true)
	tr.stop()
}

func (tr *experimentTracker) run() {
	defer close(tr.doneCh)
	if !tr.aborted.Load() {
		tr.replayDurableWork()
	}
	for {
		select {
		case ev := <-tr.events:
			if tr.aborted.Load() {
				return
			}
			tr.dispatch(ev)
			if curDrop := tr.dropped.Load(); curDrop > tr.lastReplayedDrop && !tr.aborted.Load() {
				tr.lastReplayedDrop = curDrop
				tr.replayDurableWork()
			}
		case <-tr.stopCh:
			if tr.aborted.Load() {
				return
			}
			for {
				select {
				case ev := <-tr.events:
					tr.dispatch(ev)
				default:
					tr.replayDurableWork()
					return
				}
			}
		}
	}
}

func (tr *experimentTracker) dispatch(ev expAsyncEvent) {
	switch ev.kind {
	case expEvBarrier:
		tr.replayDurableWork()
		if ev.barrier != nil {
			close(ev.barrier)
		}
	case expEvClaim:
		if ev.claim != nil {
			tr.handleClaim(ev.claim)
		}
	case expEvFinalize:
		if ev.finalize != nil {
			tr.handleFinalize(ev.finalize)
		}
	case expEvPersistSticky:
		if ev.sticky != nil {
			tr.handlePersistSticky(ev.sticky)
		}
	case expEvScanFariCandidates:
		if ev.fariScan != nil {
			tr.handleFariCandidateScan(ev.fariScan)
		}
	case expEvUsageSegment:
		if ev.usageSeg != nil && ev.usageSeg.Store != nil {
			seg := ev.usageSeg.Segment
			if ref := ev.usageSeg.Refresh; ref != nil && ref.Manager != nil {
				seg = ref.Manager.refreshClosedUsageSegmentOffLock(seg, ref)
			}
			ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
			_ = ev.usageSeg.Store.RecordUsageSegment(ctx, seg)
			cancel()
		}
	case expEvQuota429:
		if ev.quota429 != nil && ev.quota429.Store != nil {
			ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
			_ = ev.quota429.Store.RecordQuota429Event(ctx, ev.quota429.Event)
			cancel()
		}
	}
}

func (m *Manager) ensureExperimentTracker() *experimentTracker {
	if m == nil || m.closing.Load() {
		return nil
	}
	if tr := m.experiments.Load(); tr != nil && !tr.closed.Load() {
		return tr
	}
	m.expLifecycleMu.Lock()
	defer m.expLifecycleMu.Unlock()
	if m.closing.Load() {
		return nil
	}
	if tr := m.experiments.Load(); tr != nil && !tr.closed.Load() {
		return tr
	}
	tr := newExperimentTracker(m)
	m.experiments.Store(tr)
	return tr
}

func (m *Manager) closeExperiments() {
	if m == nil {
		return
	}
	m.expLifecycleMu.Lock()
	old := m.experiments.Swap(nil)
	m.expLifecycleMu.Unlock()
	if old != nil {
		old.stop()
	}
	m.clearExperimentCache()
	expRuntimeByManager.Delete(m)
}

func (tr *experimentTracker) handleClaim(p *expClaimPayload) {
	if tr == nil || p == nil || p.Registry == nil || p.UnitKey == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
	defer cancel()

	evals, err := p.Registry.EvalAllExperiments(ctx, p.UnitKey)
	if err != nil {
		return
	}
	var active []decisions.ExperimentEvalResult
	armVec := make(map[string]string)
	for _, res := range evals {
		if res.InSlice && decisions.IsOccupyingExperimentState(res.State) && strings.TrimSpace(res.ExperimentID) != "" {
			active = append(active, res)
			armVec[res.ExperimentID] = res.Arm
			if tr.mgr != nil {
				if rt := tr.mgr.expRuntime(); rt != nil {
					rt.funnel.recordAssigned(p.UnitKey, res.ExperimentID, res.Arm)
				}
			}
		}
	}

	snap := tr.claims[p.UnitKey]
	if snap == nil {
		snap = &expClaimSnapshot{
			ArmVector:       armVec,
			Assignments:     active,
			LastAssignee:    p.MemberName,
			BucketID:        p.BucketID,
			StartedAt:       p.Now,
			QuotaPctAtClaim: p.QuotaPctAtClaim,
			LastEscRung:     p.MemberEscRng,
			ClaimBucket429:  p.Bucket429Count,
			HasClaimBucket:  p.HasBucket,
		}
		tr.claims[p.UnitKey] = snap
		if tr.claimPayloads == nil {
			tr.claimPayloads = make(map[string]*expClaimPayload)
		}
		tr.claimPayloads[p.UnitKey] = p
		return
	}
	if tr.claimPayloads == nil {
		tr.claimPayloads = make(map[string]*expClaimPayload)
	}
	tr.claimPayloads[p.UnitKey] = p
	if !snap.HasClaimBucket && p.HasBucket {
		snap.BucketID = p.BucketID
		snap.QuotaPctAtClaim = p.QuotaPctAtClaim
		snap.ClaimBucket429 = p.Bucket429Count
		snap.HasClaimBucket = true
	}

	// Preserve gen-1 start timestamp across rework generations and record any
	// rework-time escalation increment if the same worker kept the task.
	if p.MemberName != "" {
		if snap.LastAssignee == p.MemberName && p.MemberEscRng > snap.LastEscRung {
			snap.EscDelta += p.MemberEscRng - snap.LastEscRung
		}
		snap.LastAssignee = p.MemberName
		snap.LastEscRung = p.MemberEscRng
	}

	seen := make(map[string]int, len(snap.Assignments))
	for i, existing := range snap.Assignments {
		seen[existing.ExperimentID] = i
	}
	if snap.ArmVector == nil {
		snap.ArmVector = make(map[string]string, len(armVec))
	}
	for _, cur := range active {
		if idx, ok := seen[cur.ExperimentID]; ok {
			// Sticky arm from initial claim stays unchanged; keep metadata fresh.
			snap.Assignments[idx].State = cur.State
			continue
		}
		snap.Assignments = append(snap.Assignments, cur)
		snap.ArmVector[cur.ExperimentID] = cur.Arm
	}
}

func (tr *experimentTracker) handleFinalize(p *expFinalizePayload) {
	if tr == nil || p == nil || p.Registry == nil || p.UnitKey == "" {
		return
	}
	snap := tr.claims[p.UnitKey]

	// Non-terminal reject with auto_reclaim continues into gen+1 rework.
	// Accumulate gen dissent/escalation signals cleanly without double-counting trials.
	if strings.EqualFold(strings.TrimSpace(p.Outcome), "reject") && p.AutoReclaim {
		if snap == nil {
			snap = &expClaimSnapshot{
				LastAssignee: p.MemberName,
				LastEscRung:  p.MemberEscRung,
				StartedAt:    p.StartedAtFallback,
			}
			tr.claims[p.UnitKey] = snap
		}
		snap.PriorDissents += p.CurGenDissents
		if p.MemberName != "" && snap.LastAssignee == p.MemberName && p.MemberEscRung > snap.LastEscRung {
			snap.EscDelta += p.MemberEscRung - snap.LastEscRung
			snap.LastEscRung = p.MemberEscRung
		}
		return
	}

	intentKey := nonEmpty(p.IntentKey, decisions.TerminalIntentKey(p.UnitKey, int(p.Generation)))
	p.IntentKey = intentKey

	ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
	defer cancel()

	// Query registered experiments read-only so late-created experiments after
	// claim time never contaminate in-flight tasks.
	exps, err := p.Registry.ListExperiments(ctx, decisions.ExperimentFilter{})
	if err != nil {
		uCtx, uCancel := freshExperimentWriteCtx(nil)
		_ = p.Registry.UpdateTerminalIntentError(uCtx, intentKey, nil, err.Error())
		uCancel()
		tr.recordOverflowFinalize(p)
		return
	}
	expByID := make(map[string]decisions.ExperimentSpec, len(exps))
	for _, exp := range exps {
		expByID[exp.ID] = exp
	}

	type activeTarget struct {
		id           string
		flagKey      string
		arm          string
		state        string
		epoch        int64
		stageAtNs    int64
		treatmentPct int
	}
	var targets []activeTarget
	seenIDs := make(map[string]struct{})
	if snap != nil && len(snap.Assignments) > 0 {
		for _, a := range snap.Assignments {
			exp, ok := expByID[a.ExperimentID]
			if !ok || !decisions.IsOccupyingExperimentState(exp.State) {
				continue
			}
			if _, dup := seenIDs[a.ExperimentID]; dup {
				continue
			}
			seenIDs[a.ExperimentID] = struct{}{}
			targets = append(targets, activeTarget{
				id:           a.ExperimentID,
				flagKey:      exp.FlagKey,
				arm:          a.Arm,
				state:        exp.State,
				epoch:        a.RuntimeEpoch,
				stageAtNs:    a.StageAtNs,
				treatmentPct: a.TreatmentPct,
			})
		}
	} else {
		// Recovery fallback if Manager restarted or claim notification dropped:
		// read persisted sticky rows from SQLite without creating new enrollments.
		persisted, lErr := p.Registry.ListAssignmentsForUnit(ctx, p.UnitKey)
		if lErr == nil {
			for _, a := range persisted {
				exp, ok := expByID[a.ExperimentID]
				if !ok || !decisions.IsOccupyingExperimentState(exp.State) {
					continue
				}
				if _, dup := seenIDs[a.ExperimentID]; dup {
					continue
				}
				seenIDs[a.ExperimentID] = struct{}{}
				targets = append(targets, activeTarget{
					id:           a.ExperimentID,
					flagKey:      exp.FlagKey,
					arm:          a.Arm,
					state:        exp.State,
					epoch:        a.RuntimeEpoch,
					stageAtNs:    a.StageAtNs,
					treatmentPct: a.TreatmentPct,
				})
			}
		}
	}

	curEpochNum := int64(1)
	curRuntimeRev := strings.TrimSpace(p.RuntimeRevision)
	if curEp, epErr := p.Registry.CurrentRuntimeEpoch(ctx); epErr == nil && curEp.Epoch > 0 {
		curEpochNum = curEp.Epoch
		if curRuntimeRev == "" {
			curRuntimeRev = strings.TrimSpace(curEp.RuntimeVersion)
			if curRuntimeRev == "" {
				curRuntimeRev = strings.TrimSpace(curEp.GitSHA)
			}
		}
	}

	// If taper or compact state tracked a local conversation whose final tokens
	// haven't been polled into UsageTracker yet, refresh once off ls.mu.
	if (p.HasTaper || p.HasCompact) && !p.IsRemote && !isComlinkConvID(p.ConvID) &&
		!activeconv.IsExecConvID(p.ConvID) && p.ConvID != "" && p.Manager != nil && p.Manager.ls != nil {
		if up, ok := p.Manager.ls.(lsclient.TokenUsageProvider); ok {
			uCtx, uCancel := context.WithTimeout(ctx, 1200*time.Millisecond)
			u, uErr := up.GetCascadeTokenUsage(uCtx, p.ConvID)
			uCancel()
			if uErr == nil && u != nil {
				if p.Manager.usageTracker != nil {
					clamped := p.Manager.usageTracker.ApplyMonotonicUsage(p.ConvID, *u)
					u = &clamped
				}
				if u.LastCallContextTokens > p.PeakCtxTokens {
					p.PeakCtxTokens = u.LastCallContextTokens
				}
				if p.HasTaper {
					pricing := checkpointPricingInputForModel(nil, p.TaperCategory, p.TaperGroup, p.CurEnum, p.CurLabel, p.CurReq)
					delta := routing.ComputeModelUsageDelta(toRoutingTokenUsage(p.TaperLastAccounted), toRoutingTokenUsage(*u), pricing, false, false)
					if delta.HasDelta {
						// The report-time window can overlap this last segment.
						// Append only to taper's previously accounted segments.
						if tokens := convTotalTokens(fromRoutingTokenUsage(delta.Delta)); tokens > 0 {
							p.WorkerWTU = p.TaperWTU + weightedTokenUnits(tokens, ModelWTUWeight(p.CurLabel, p.CurEnum, p.CurReq))
							p.WorkerValid = true
						}
						p.InputTokens += delta.Delta.InputTokens
						p.CacheReadTokens += delta.Delta.CacheReadTokens
						p.OutputTokens += delta.Delta.OutputTokens
						p.TotalTokens += delta.Delta.InputTokens + delta.Delta.CacheReadTokens +
							delta.Delta.CacheWriteTokens + delta.Delta.OutputTokens + delta.Delta.ThinkingTokens
						p.CostUSD += delta.CostUSD
						p.CostValid = decisions.ComputeTaperTrialCostValid(decisions.TaperTrial{
							CostEstimateUSD: p.CostUSD,
							Notes:           p.TaperNotes,
						})
					}
				} else if p.HasCompact && !p.CompactReported {
					lastU := clampMonotonicTokenUsage(*u, p.CompactLastUsage)
					usage := routing.ComputeUsageDelta(toRoutingTokenUsage(p.CompactBaseUsage), toRoutingTokenUsage(lastU), p.CompactModelRank, false)
					if usage.HasDelta || hasAnyTokenUsage(lastU) {
						d := usage.Delta
						p.InputTokens = d.InputTokens
						p.CacheReadTokens = d.CacheReadTokens
						p.OutputTokens = d.OutputTokens
						p.TotalTokens = d.InputTokens + d.CacheReadTokens + d.CacheWriteTokens + d.OutputTokens + d.ThinkingTokens
						p.CostUSD = usage.CostUSD
						p.CostValid = usage.CostUSD > 0 && !math.IsNaN(usage.CostUSD) && !math.IsInf(usage.CostUSD, 0)
					}
				}
			}
		}
	}

	armVector := make(map[string]string, len(targets))
	for _, tgt := range targets {
		armVector[tgt.id] = tgt.arm
	}

	startedAt := p.StartedAtFallback
	var priorDissents, escDelta int
	if snap != nil {
		if !snap.StartedAt.IsZero() && (startedAt.IsZero() || snap.StartedAt.Before(startedAt)) {
			startedAt = snap.StartedAt
		}
		priorDissents = snap.PriorDissents
		escDelta = snap.EscDelta
		if p.MemberName != "" && snap.LastAssignee == p.MemberName && p.MemberEscRung > snap.LastEscRung {
			escDelta += p.MemberEscRung - snap.LastEscRung
		}
	}
	if startedAt.IsZero() || p.Now.Before(startedAt) {
		startedAt = p.Now
	}

	durationMs := p.Now.Sub(startedAt).Milliseconds()
	if durationMs < 0 {
		durationMs = 0
	}
	reworkCount := int(p.Generation) - 1
	if reworkCount < 0 {
		reworkCount = 0
	}
	dissentCount := max(p.TaperDissents, max(p.CompactDissents, priorDissents+p.CurGenDissents))
	escalationCount := max(p.TaperEscalations, escDelta)
	gen1Accepted := p.Accepted && p.Generation == 1 && dissentCount == 0

	completedNs := p.Now.UTC().UnixNano()
	startedNs := startedAt.UTC().UnixNano()

	bucketID := p.BucketID
	quotaPctAtClaim := p.QuotaPctAtClaim
	bucket429Count := p.Bucket429Count
	if snap != nil {
		if bucketID == "" {
			bucketID = snap.BucketID
		}
		if snap.HasClaimBucket && quotaPctAtClaim < 0 {
			quotaPctAtClaim = snap.QuotaPctAtClaim
		}
	}
	if p.Manager != nil && bucketID != "" {
		if st := p.Manager.resolveExperimentStore(); st != nil {
			if p.Manager.bucketCtrl != nil {
				_ = p.Manager.bucketCtrl.FlushTelemetry(ctx)
			}
			since429 := p.Claim429SinceNs
			if since429 <= 0 {
				since429 = startedNs
			}
			until429 := p.Finalize429UntilNs
			if until429 <= 0 {
				until429 = completedNs
			}
			if evCount, hasBucketEvents := countTaskQuota429Events(ctx, st, bucketID, p.SwarmID, p.TaskName, since429, until429); hasBucketEvents {
				bucket429Count = evCount
			}
		}
	}
	// If the tracker had no worker reading at report time, compact's
	// final usage delta may have arrived later. Never reprice earlier work.
	if !p.WorkerValid && p.HasCompact && p.Generation == 1 && p.InputTokens+p.OutputTokens > 0 {
		p.WorkerWTU = weightedTokenUnits(uint64(p.InputTokens+p.OutputTokens), ModelWTUWeight(p.CurLabel, p.CurEnum, p.CurReq))
		p.WorkerValid = true
	}
	schedSHA := nonEmpty(p.FariScheduleSHA256, decisions.ExperimentScheduleSHA256())

	var (
		expIDs         = make([]string, 0, len(targets))
		failedTrials   []decisions.ExperimentTrial
		failedGapIDs   []string
		primaryExpID   string
		primaryFlagKey string
		primaryArm     string
		exposurePct    int
	)
	for _, tgt := range targets {
		expIDs = append(expIDs, tgt.id)
		if primaryExpID == "" {
			primaryExpID = tgt.id
			primaryFlagKey = tgt.flagKey
			primaryArm = tgt.arm
			if tgt.treatmentPct > 0 {
				exposurePct = tgt.treatmentPct
			}
		}
	}
	sourceKind := tr.resolveFinalizeSourceKind(p, primaryFlagKey)
	finiteNonNeg := func(v float64) bool {
		return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
	}
	wtuVal := p.WorkerWTU + p.VerifierWTU
	if wtuVal == 0 && !p.HasUsage {
		wtuVal = p.TaperWTU
	}
	if !finiteNonNeg(wtuVal) {
		wtuVal = 0
	}
	// Preserve role-completeness validity (TestExperimentWTURoleDeltas): when usage != nil
	// (HasUsage=true), TaperWTU never masks a missingWorker/missingVerifier failure; only
	// complete role totals (WorkerValid && VerifierValid) or no-tracker taper fallback
	// (!HasUsage && TaperWTU > 0 && wtuVal > 0) mark WTUValid=true.
	wtuValid := (p.WorkerValid && p.VerifierValid && finiteNonNeg(p.WorkerWTU) && finiteNonNeg(p.VerifierWTU)) ||
		(!p.HasUsage && finiteNonNeg(p.TaperWTU) && p.TaperWTU > 0 && wtuVal > 0)
	completionEv := decisions.ExperimentCompletionEvent{
		ArmVector:           maps.Clone(armVector),
		ExperimentIDs:       expIDs,
		EventID:             decisions.NormalizeCompletionEventID(p.UnitKey, int(p.Generation), sourceKind),
		JobID:               p.UnitKey,
		SwarmID:             p.SwarmID,
		TaskName:            p.TaskName,
		SourceKind:          sourceKind,
		TerminalStatus:      nonEmpty(p.Outcome, "failed"),
		RuntimeRevision:     curRuntimeRev,
		PrimaryExperimentID: primaryExpID,
		PrimaryFlagKey:      primaryFlagKey,
		PrimaryArm:          primaryArm,
		BucketID:            bucketID,
		ModelID:             p.ModelID,
		CostTier:            p.CostTier,
		UnitKey:             p.UnitKey,
		TraceDigest:         p.TraceDigest,
		RuntimeEpoch:        curEpochNum,
		DurationMs:          durationMs,
		TotalTokens:         p.TotalTokens,
		InputTokens:         p.InputTokens,
		OutputTokens:        p.OutputTokens,
		PeakCtxTokens:       p.PeakCtxTokens,
		CompletedAtNs:       completedNs,
		CreatedAtNs:         completedNs,
		CostUSD:             p.CostUSD,
		WTUConsumedEst:      wtuVal,
		TerminalGen:         int(p.Generation),
		ExposurePct:         exposurePct,
		ReworkCount:         reworkCount,
		DissentCount:        dissentCount,
		EscalationCount:     escalationCount,
		ErrorCount:          p.ErrorCount,
		HasExposure:         len(targets) > 0,
		Accepted:            p.Accepted,
		FirstPassAccepted:   gen1Accepted,
		CostValid:           p.CostValid,
		WTUValid:            wtuValid,
		TelemetryComplete:   true,
		PlanningEvent:       true,
	}

	for _, tgt := range targets {
		epoch := tgt.epoch
		if epoch <= 0 {
			epoch = curEpochNum
		}
		trial := decisions.ExperimentTrial{
			TrialID:             tgt.id + ":" + p.SwarmID + ":" + p.TaskName,
			UnitKey:             p.UnitKey,
			ExperimentID:        tgt.id,
			StageAtNs:           tgt.stageAtNs,
			TreatmentPct:        tgt.treatmentPct,
			Arm:                 tgt.arm,
			Mode:                nonEmpty(p.Mode, tgt.state),
			SwarmID:             p.SwarmID,
			TaskName:            p.TaskName,
			MemberName:          p.MemberName,
			Role:                p.Role,
			CostTier:            p.CostTier,
			ModelID:             p.ModelID,
			BucketID:            bucketID,
			FariScheduleSHA256:  schedSHA,
			RuntimeEpoch:        epoch,
			ArmVector:           maps.Clone(armVector),
			Accepted:            p.Accepted,
			Gen1Accepted:        gen1Accepted,
			CostUSD:             p.CostUSD,
			WorkerWTU:           p.WorkerWTU,
			VerifierWTU:         p.VerifierWTU,
			WTUConsumedEst:      wtuVal,
			WTUValid:            wtuValid,
			QuotaPctAtClaim:     quotaPctAtClaim,
			WTUAvoidedEst:       p.WTUAvoidedEst,
			CostValid:           p.CostValid,
			FlashPrecheckCaught: p.FlashPrecheckCaught,
			DurationMs:          durationMs,
			TotalTokens:         p.TotalTokens,
			InputTokens:         p.InputTokens,
			CacheReadTokens:     p.CacheReadTokens,
			OutputTokens:        p.OutputTokens,
			PeakCtxTokens:       p.PeakCtxTokens,
			DissentCount:        dissentCount,
			ReworkCount:         reworkCount,
			EscalationCount:     escalationCount,
			ErrorCount:          p.ErrorCount,
			Bucket429Count:      bucket429Count,
			StartedAtNs:         startedNs,
			CompletedAtNs:       completedNs,
			CreatedAtNs:         completedNs,
		}
		err := tr.beforeRecordTrial(trial)
		if err == nil {
			err = p.Registry.RecordExperimentTrial(ctx, trial)
		}
		if err != nil {
			gapID := fmt.Sprintf("gap:%s:g%d:%s", p.UnitKey, p.Generation, tgt.id)
			gapErr := tr.recordExperimentGapChecked(p.Registry, decisions.ExperimentFeedGap{
				GapID:        gapID,
				JobID:        p.UnitKey,
				SwarmID:      p.SwarmID,
				TaskName:     p.TaskName,
				ExperimentID: tgt.id,
				Stage:        decisions.GapStageTrialWrite,
				TerminalGen:  int(p.Generation),
				LastError:    err.Error(),
				PayloadJSON:  decisions.EncodeGapRetryPayload(&trial, &completionEv),
			})
			lastErrMsg := err.Error()
			if gapErr != nil {
				lastErrMsg = err.Error() + "; gap_write: " + gapErr.Error()
			}
			uCtx, uCancel := freshExperimentWriteCtx(nil)
			_ = p.Registry.UpdateTerminalIntentError(uCtx, intentKey, expIDs, lastErrMsg)
			uCancel()
			failedTrials = append(failedTrials, trial)
			failedGapIDs = append(failedGapIDs, gapID)
		}
	}

	if len(failedTrials) > 0 {
		completionEv.TelemetryComplete = false
		// Retain gap + unacknowledged intent and defer publishing completion / promotion until partial trial writes recover.
		tr.pendingRetries = append(tr.pendingRetries, pendingExperimentRetry{
			registry:    p.Registry,
			trials:      failedTrials,
			trialGapIDs: failedGapIDs,
			completion:  &completionEv,
			gapIDs:      failedGapIDs,
			intentKey:   intentKey,
		})
	} else {
		if retryItem, ok := tr.publishCompletionAndEval(ctx, p.Registry, completionEv, nil, intentKey); ok {
			tr.pendingRetries = append(tr.pendingRetries, retryItem)
		}
	}

	if tr.mgr != nil && len(targets) > 0 {
		if rt := tr.mgr.expRuntime(); rt != nil {
			rt.funnel.recordTerminal(p.UnitKey, p.Outcome, p.Accepted, expIDs, armVector)
		}
	}
}

func (tr *experimentTracker) resolveFinalizeSourceKind(p *expFinalizePayload, primaryFlagKey string) string {
	if p == nil {
		return decisions.CompletionSourceCoding
	}
	if p.ExplicitSourceKind != "" {
		return p.ExplicitSourceKind
	}
	if primaryFlagKey != "" {
		if p.SourceKind == "" || p.SourceKind == decisions.CompletionSourceCoding {
			fkKind := decisions.ClassifyCompletionSourceKind("", primaryFlagKey, p.CostTier, nil)
			if fkKind != decisions.CompletionSourceCoding {
				return fkKind
			}
		}
	}
	if p.SourceKind != "" {
		return p.SourceKind
	}
	return decisions.ClassifyCompletionSourceKind("", primaryFlagKey, p.TaskName, nil)
}

func mergeUniqueStrings(a, b []string) []string {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range b {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

func (tr *experimentTracker) publishCompletionAndEval(ctx context.Context, reg *decisions.ExperimentRegistry, ev decisions.ExperimentCompletionEvent, resolvedGapIDs []string, intentKey string) (pendingExperimentRetry, bool) {
	pubCtx, pubCancel := freshExperimentWriteCtx(ctx)
	defer pubCancel()

	var savedEv *decisions.ExperimentCompletionEvent
	cErr := tr.beforePublishCompletion(ev)
	if cErr == nil {
		savedEv, cErr = reg.PublishCompletionAndAckAtomic(pubCtx, ev, resolvedGapIDs, intentKey, time.Now().UTC())
	}
	if cErr != nil {
		// Atomic publication failed: do NOT resolve any prior gaps or acknowledge the
		// durable terminal intent, and record feed_publish gap(s) on a fresh context.
		var pubGapIDs []string
		var gapErrs []string
		expTargets := ev.ExperimentIDs
		if len(expTargets) == 0 {
			expTargets = []string{ev.PrimaryExperimentID}
		}
		for _, eid := range expTargets {
			pubGap := fmt.Sprintf("gap:%s:g%d:%s", ev.JobID, ev.TerminalGen, decisions.GapStageFeedPublish)
			if eid != "" && len(expTargets) > 1 {
				pubGap = fmt.Sprintf("gap:%s:g%d:%s:%s", ev.JobID, ev.TerminalGen, decisions.GapStageFeedPublish, eid)
			}
			gErr := tr.recordExperimentGapChecked(reg, decisions.ExperimentFeedGap{
				GapID:        pubGap,
				JobID:        ev.JobID,
				SwarmID:      ev.SwarmID,
				TaskName:     ev.TaskName,
				ExperimentID: eid,
				Stage:        decisions.GapStageFeedPublish,
				TerminalGen:  ev.TerminalGen,
				LastError:    cErr.Error(),
				PayloadJSON:  decisions.EncodeGapRetryPayload(nil, &ev),
			})
			if gErr != nil {
				gapErrs = append(gapErrs, gErr.Error())
			}
			pubGapIDs = append(pubGapIDs, pubGap)
		}
		lastErrMsg := cErr.Error()
		if len(gapErrs) > 0 {
			lastErrMsg += "; gap_write: " + strings.Join(gapErrs, "; ")
		}
		if intentKey != "" {
			uCtx, uCancel := freshExperimentWriteCtx(nil)
			_ = reg.UpdateTerminalIntentError(uCtx, intentKey, ev.ExperimentIDs, lastErrMsg)
			uCancel()
		}
		evCopy := ev
		return pendingExperimentRetry{
			registry:   reg,
			completion: &evCopy,
			gapIDs:     mergeUniqueStrings(resolvedGapIDs, pubGapIDs),
			intentKey:  intentKey,
		}, true
	}

	if tr.finalizedJobs == nil {
		tr.finalizedJobs = make(map[string]struct{})
	}
	tr.finalizedJobs[savedEv.JobID] = struct{}{}
	delete(tr.claimPayloads, savedEv.JobID)

	if len(savedEv.ExperimentIDs) > 0 {
		evalCtx, evalCancel := freshExperimentWriteCtx(ctx)
		defer evalCancel()
		cleanIDs := make([]string, 0, len(savedEv.ExperimentIDs))
		for _, eid := range savedEv.ExperimentIDs {
			if hasGap, _, gErr := reg.HasOpenTelemetryGaps(evalCtx, eid); gErr == nil && !hasGap {
				cleanIDs = append(cleanIDs, eid)
			}
		}
		if len(cleanIDs) > 0 {
			var tatrixIDs, otherIDs []string
			for _, eid := range cleanIDs {
				if pol, pErr := reg.GetExperimentPolicy(evalCtx, eid); pErr == nil && pol != nil && pol.ManagedBy == decisions.ExperimentManagedByTatrix {
					tatrixIDs = append(tatrixIDs, eid)
				} else {
					otherIDs = append(otherIDs, eid)
				}
			}
			var refreshed bool
			if len(tatrixIDs) > 0 {
				trs, _ := reg.ApplyHardGuardrailsOnly(evalCtx, tatrixIDs, savedEv.SourceKind, "hard-guardrail-guard", time.Now().UTC())
				refreshed = len(trs) > 0
			}
			if len(otherIDs) > 0 {
				trs, _ := reg.EvaluateScopedExperiments(evalCtx, otherIDs, savedEv.SourceKind, "experiment-feed", time.Now().UTC())
				if len(trs) > 0 {
					refreshed = true
				}
			}
			if refreshed && tr.mgr != nil {
				_ = tr.mgr.RefreshExperimentCache(evalCtx)
			}
		}
	}
	return pendingExperimentRetry{}, false
}

func prepareRecoveredCompletionEvent(ev decisions.ExperimentCompletionEvent) decisions.ExperimentCompletionEvent {
	ev.TelemetryComplete = true
	if len(ev.MissingDataFlags) > 0 {
		filtered := make([]string, 0, len(ev.MissingDataFlags))
		for _, f := range ev.MissingDataFlags {
			if f != "incomplete_telemetry" {
				filtered = append(filtered, f)
			}
		}
		ev.MissingDataFlags = filtered
	}
	return ev
}

func (tr *experimentTracker) retryPendingWrites() {
	if tr == nil || len(tr.pendingRetries) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
	defer cancel()

	var remaining []pendingExperimentRetry
	for _, item := range tr.pendingRetries {
		if item.registry == nil {
			continue
		}
		var stillFailed []decisions.ExperimentTrial
		var stillTrialGapIDs []string
		var expIDs []string
		if item.completion != nil {
			expIDs = item.completion.ExperimentIDs
		}
		for i, trial := range item.trials {
			err := tr.beforeRecordTrial(trial)
			if err == nil {
				err = item.registry.RecordExperimentTrial(ctx, trial)
			}
			gapID := fmt.Sprintf("gap:%s:g%d:%s", trial.UnitKey, 0, trial.ExperimentID)
			if item.completion != nil {
				gapID = fmt.Sprintf("gap:%s:g%d:%s", trial.UnitKey, item.completion.TerminalGen, trial.ExperimentID)
			}
			if i < len(item.trialGapIDs) && item.trialGapIDs[i] != "" {
				gapID = item.trialGapIDs[i]
			} else if len(item.trialGapIDs) == 0 && i < len(item.gapIDs) {
				gapID = item.gapIDs[i]
			}
			if err != nil {
				var termGen int
				if item.completion != nil {
					termGen = item.completion.TerminalGen
				}
				gapErr := tr.recordExperimentGapChecked(item.registry, decisions.ExperimentFeedGap{
					GapID:        gapID,
					JobID:        trial.UnitKey,
					SwarmID:      trial.SwarmID,
					TaskName:     trial.TaskName,
					ExperimentID: trial.ExperimentID,
					Stage:        decisions.GapStageTrialWrite,
					TerminalGen:  termGen,
					LastError:    err.Error(),
					PayloadJSON:  decisions.EncodeGapRetryPayload(&trial, item.completion),
				})
				lastErrMsg := err.Error()
				if gapErr != nil {
					lastErrMsg += "; gap_write: " + gapErr.Error()
				}
				if item.intentKey != "" {
					uCtx, uCancel := freshExperimentWriteCtx(nil)
					_ = item.registry.UpdateTerminalIntentError(uCtx, item.intentKey, expIDs, lastErrMsg)
					uCancel()
				}
				stillFailed = append(stillFailed, trial)
				stillTrialGapIDs = append(stillTrialGapIDs, gapID)
				continue
			}
			// Trial persisted cleanly, but do NOT resolve its gap yet: gaps are
			// resolved atomically ONLY inside PublishCompletionAndAckAtomic once
			// all trials AND the completion event commit cleanly.
		}
		if len(stillFailed) > 0 {
			remaining = append(remaining, pendingExperimentRetry{
				registry:    item.registry,
				trials:      stillFailed,
				trialGapIDs: stillTrialGapIDs,
				completion:  item.completion,
				gapIDs:      item.gapIDs,
				intentKey:   item.intentKey,
			})
			continue
		}
		if item.completion != nil {
			ev := prepareRecoveredCompletionEvent(*item.completion)
			if retryItem, ok := tr.publishCompletionAndEval(ctx, item.registry, ev, item.gapIDs, item.intentKey); ok {
				remaining = append(remaining, retryItem)
			}
		}
	}
	tr.pendingRetries = remaining
}

func (tr *experimentTracker) hasPendingRetryForJob(unitKey string) bool {
	if tr == nil || unitKey == "" {
		return false
	}
	for _, item := range tr.pendingRetries {
		if item.completion != nil && item.completion.JobID == unitKey {
			return true
		}
		for _, t := range item.trials {
			if t.UnitKey == unitKey {
				return true
			}
		}
	}
	return false
}

func (tr *experimentTracker) replayDurableWork() {
	if tr == nil || tr.aborted.Load() {
		return
	}
	// 1. Drain any claim notifications that overflowed a saturated channel first
	// so claim-time stickiness and claimPayloads are restored before finalization.
	for _, cp := range tr.takeOverflowClaims() {
		tr.handleClaim(cp)
	}
	// 2. Drain any finalize payloads that overflowed or hit transient intent write errors.
	for _, fp := range tr.takeOverflowFinalizes() {
		if fp.Registry != nil && fp.IntentKey == "" {
			if key, err := tr.persistTerminalIntent(fp.Registry, fp); err == nil {
				fp.IntentKey = key
			}
		}
		tr.handleFinalize(fp)
	}
	// 3. Reconcile claimed tasks whose swarm/task terminated without a settlement hook (e.g. CancelTask).
	tr.reconcileTerminalClaims()
	// 4. Retry any in-memory pending writes from this tracker instance.
	tr.retryPendingWrites()
	// 5. Replay unacknowledged durable terminal intents and orphaned open gaps from SQLite
	// (recovers dropped notifications and crashes/restarts between trial repair and publication).
	tr.replayDurableIntentsAndGaps()
}

const experimentDurableReplayPageSize = 256

func (tr *experimentTracker) replayDurableIntentsAndGaps() {
	if tr == nil || tr.mgr == nil || tr.aborted.Load() {
		return
	}
	reg := tr.mgr.ExperimentRegistry()
	if reg == nil {
		return
	}

	attemptedIntents := make(map[string]struct{}, len(tr.pendingRetries))
	attemptedJobs := make(map[string]struct{}, len(tr.pendingRetries))
	recordPendingAttempted := func() {
		for _, item := range tr.pendingRetries {
			if item.intentKey != "" {
				attemptedIntents[item.intentKey] = struct{}{}
			}
			if item.completion != nil {
				attemptedJobs[decisions.TerminalIntentKey(item.completion.JobID, item.completion.TerminalGen)] = struct{}{}
			}
		}
	}
	recordPendingAttempted()

	// Phase A: Stable keyset pagination across ALL pending durable terminal intents
	// ordered by (created_at_ns ASC, intent_key ASC) — zero page-boundary truncation.
	var (
		intentAfterCreatedAtNs int64 = -1
		intentAfterKey         string
	)
	for !tr.aborted.Load() {
		pCtx, pCancel := freshExperimentWriteCtx(nil)
		intents, iErr := reg.ListPendingTerminalIntentsPage(pCtx, intentAfterCreatedAtNs, intentAfterKey, experimentDurableReplayPageSize)
		pCancel()
		if iErr != nil || len(intents) == 0 {
			break
		}
		for _, intent := range intents {
			if tr.aborted.Load() {
				return
			}
			intentAfterCreatedAtNs = intent.CreatedAtNs
			intentAfterKey = intent.IntentKey

			jobGenKey := decisions.TerminalIntentKey(intent.JobID, intent.TerminalGen)
			if _, seen := attemptedIntents[intent.IntentKey]; seen {
				continue
			}
			if _, seen := attemptedJobs[jobGenKey]; seen {
				continue
			}
			attemptedIntents[intent.IntentKey] = struct{}{}
			attemptedJobs[jobGenKey] = struct{}{}
			if strings.TrimSpace(intent.PayloadJSON) == "" {
				continue
			}
			fp, dErr := decodeTerminalIntentPayload(intent.PayloadJSON, reg, tr.mgr, intent.IntentKey)
			if dErr != nil {
				uCtx, uCancel := freshExperimentWriteCtx(nil)
				_ = reg.UpdateTerminalIntentError(uCtx, intent.IntentKey, intent.ExperimentIDs, "decode_intent: "+dErr.Error())
				uCancel()
				continue
			}
			tr.handleFinalize(fp)
		}
		if len(intents) < experimentDurableReplayPageSize {
			break
		}
	}

	// Recompute attempted set after replaying durable terminal intents.
	recordPendingAttempted()

	// Phase B: Stable keyset pagination across ALL distinct open gap (job_id, terminal_gen)
	// pairs ordered by (job_id ASC, terminal_gen ASC). For each job/generation, fetch EVERY
	// open gap before attempting repair so split multi-trial jobs are never partially
	// grouped or partially published.
	var (
		gapAfterJobID string
		gapAfterGen   = -1
	)
	for !tr.aborted.Load() {
		pCtx, pCancel := freshExperimentWriteCtx(nil)
		jobKeys, jErr := reg.ListOpenExperimentGapJobsPage(pCtx, gapAfterJobID, gapAfterGen, experimentDurableReplayPageSize)
		pCancel()
		if jErr != nil || len(jobKeys) == 0 {
			break
		}
		for _, jk := range jobKeys {
			if tr.aborted.Load() {
				return
			}
			gapAfterJobID = jk.JobID
			gapAfterGen = jk.TerminalGen

			jobGenKey := decisions.TerminalIntentKey(jk.JobID, jk.TerminalGen)
			if _, seen := attemptedJobs[jobGenKey]; seen {
				continue
			}
			attemptedJobs[jobGenKey] = struct{}{}

			gCtx, gCancel := freshExperimentWriteCtx(nil)
			jobGaps, gErr := reg.ListOpenExperimentGapsForJob(gCtx, jk.JobID, jk.TerminalGen)
			gCancel()
			if gErr != nil || len(jobGaps) == 0 {
				continue
			}

			var (
				allGapIDs           = make([]string, 0, len(jobGaps))
				trialsToRepair      = make([]decisions.ExperimentTrial, 0, len(jobGaps))
				trialGapIDs         = make([]string, 0, len(jobGaps))
				completion          *decisions.ExperimentCompletionEvent
				hasUnrecoverableGap bool
			)
			for _, g := range jobGaps {
				allGapIDs = append(allGapIDs, g.GapID)
				trial, ev, ok := decisions.DecodeGapRetryPayload(g.PayloadJSON)
				if !ok {
					if g.Stage == decisions.GapStageTrialWrite {
						hasUnrecoverableGap = true
					}
					continue
				}
				if trial != nil {
					trialsToRepair = append(trialsToRepair, *trial)
					trialGapIDs = append(trialGapIDs, g.GapID)
				} else if g.Stage == decisions.GapStageTrialWrite {
					hasUnrecoverableGap = true
				}
				if ev != nil && completion == nil {
					evCopy := *ev
					completion = &evCopy
				}
			}

			var (
				failedTrials      []decisions.ExperimentTrial
				failedTrialGapIDs []string
			)
			for i, trial := range trialsToRepair {
				if tr.aborted.Load() {
					return
				}
				tCtx, tCancel := freshExperimentWriteCtx(nil)
				tErr := tr.beforeRecordTrial(trial)
				if tErr == nil {
					tErr = reg.RecordExperimentTrial(tCtx, trial)
				}
				tCancel()
				if tErr != nil {
					gapID := trialGapIDs[i]
					_ = tr.recordExperimentGapChecked(reg, decisions.ExperimentFeedGap{
						GapID:        gapID,
						JobID:        jk.JobID,
						SwarmID:      trial.SwarmID,
						TaskName:     trial.TaskName,
						ExperimentID: trial.ExperimentID,
						Stage:        decisions.GapStageTrialWrite,
						TerminalGen:  jk.TerminalGen,
						LastError:    tErr.Error(),
						PayloadJSON:  decisions.EncodeGapRetryPayload(&trial, completion),
					})
					failedTrials = append(failedTrials, trial)
					failedTrialGapIDs = append(failedTrialGapIDs, gapID)
				}
			}
			if len(failedTrials) > 0 || hasUnrecoverableGap {
				if len(failedTrials) > 0 {
					tr.pendingRetries = append(tr.pendingRetries, pendingExperimentRetry{
						registry:    reg,
						trials:      failedTrials,
						trialGapIDs: failedTrialGapIDs,
						completion:  completion,
						gapIDs:      allGapIDs,
						intentKey:   jobGenKey,
					})
				}
				continue
			}
			if completion != nil {
				ev := prepareRecoveredCompletionEvent(*completion)
				pubCtx, pubCancel := freshExperimentWriteCtx(nil)
				retryItem, failed := tr.publishCompletionAndEval(pubCtx, reg, ev, allGapIDs, jobGenKey)
				pubCancel()
				if failed {
					tr.pendingRetries = append(tr.pendingRetries, retryItem)
				}
			}
		}
		if len(jobKeys) < experimentDurableReplayPageSize {
			break
		}
	}
}

func (tr *experimentTracker) reconcileTerminalClaims() {
	if tr == nil || tr.mgr == nil || len(tr.claimPayloads) == 0 {
		return
	}
	candidates := make([]*expClaimPayload, 0, len(tr.claimPayloads))
	for uk, cp := range tr.claimPayloads {
		if cp == nil {
			continue
		}
		if _, done := tr.finalizedJobs[uk]; done {
			delete(tr.claimPayloads, uk)
			continue
		}
		if tr.hasPendingRetryForJob(uk) {
			continue
		}
		candidates = append(candidates, cp)
	}
	if len(candidates) == 0 {
		return
	}

	now := tr.mgr.expQuotaNow()
	var synth []*expFinalizePayload
	tr.mgr.mu.RLock()
	for _, cp := range candidates {
		ls := tr.mgr.swarms[cp.SwarmID]
		if ls == nil {
			continue
		}
		ls.mu.RLock()
		if !ls.aggregate.Hydrated() {
			ls.mu.RUnlock()
			continue
		}
		swarmStatus := ls.aggregate.Status()
		rec := ls.aggregate.Task(cp.TaskName)
		timedOut := false
		for _, ae := range ls.aggregate.Attention() {
			if ae.TaskName != "" && ae.TaskName != cp.TaskName {
				continue
			}
			if ae.TaskName == "" && swarmStatus == SwarmStatusActive {
				continue
			}
			low := strings.ToLower(ae.Kind + " " + ae.Summary + " " + ae.Detail)
			if strings.Contains(low, "ttl_expired") || strings.Contains(low, "idle_ttl_expired") || strings.Contains(low, "timed out") || strings.Contains(low, "timed_out") {
				timedOut = true
				break
			}
		}
		var termOutcome string
		if rec == nil {
			if swarmStatus == SwarmStatusCancelled || swarmStatus == SwarmStatusPruned {
				if timedOut {
					termOutcome = "timed_out"
				} else {
					termOutcome = "cancelled"
				}
			}
		} else {
			lowReason := strings.ToLower(rec.ResolutionReason + " " + rec.ReportSummary)
			if strings.Contains(lowReason, "ttl_expired") || strings.Contains(lowReason, "timeout") || strings.Contains(lowReason, "timed_out") {
				timedOut = true
			}
			switch rec.Status {
			case TaskStatusCancelled:
				if timedOut {
					termOutcome = "timed_out"
				} else {
					termOutcome = "cancelled"
				}
			case TaskStatusIncomplete:
				if timedOut {
					termOutcome = "timed_out"
				} else {
					termOutcome = "incomplete"
				}
			case TaskStatusSkipped, TaskStatusSuperseded, TaskStatusBypassed:
				termOutcome = rec.Status
			case TaskStatusAccepted:
				termOutcome = "accept"
			case TaskStatusRejected:
				if swarmStatus != SwarmStatusActive {
					termOutcome = "reject"
				}
			default:
				if swarmStatus != SwarmStatusActive {
					switch {
					case timedOut:
						termOutcome = "timed_out"
					case swarmStatus == SwarmStatusCompleted:
						termOutcome = "accept"
					default:
						termOutcome = "cancelled"
					}
				}
			}
		}
		if termOutcome != "" {
			if p := tr.mgr.buildFinalizePayloadLocked(ls, rec, cp, termOutcome, false, now); p != nil {
				synth = append(synth, p)
			}
		}
		ls.mu.RUnlock()
	}
	tr.mgr.mu.RUnlock()

	for _, p := range synth {
		if p.Registry != nil {
			if key, err := tr.persistTerminalIntent(p.Registry, p); err == nil {
				p.IntentKey = key
			}
		}
		tr.handleFinalize(p)
	}
}

// onExperimentTaskClaimedLocked snapshots claim-time metadata under ls.mu and
// dispatches asynchronous sticky EvalAllExperiments persistence off ls.mu.
func (m *Manager) onExperimentTaskClaimedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) {
	if m == nil || m.closing.Load() || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	reg := m.ExperimentRegistry()
	if reg == nil {
		return
	}
	tr := m.ensureExperimentTracker()
	if tr == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	if swarmID == "" || rec.Name == "" {
		return
	}
	now := time.Now().UTC()
	if rec.ClaimedAt != nil && !rec.ClaimedAt.IsZero() && rec.Generation <= 1 {
		now = rec.ClaimedAt.UTC()
	}
	var (
		memberName      string
		escRung         int
		claimBucketID   string
		quotaPctAtClaim = -1.0
		claim429Count   int
		hasBucket       bool
	)
	if mem != nil {
		memberName = mem.Name
		escRung = mem.EscalationRung
		if m.bucketCtrl != nil {
			claimBucketID = m.memberBucketID(mem)
			if claimBucketID != "" {
				hasBucket = true
				if st, ok := m.bucketCtrl.Status(claimBucketID); ok && st.QuotaKnown {
					quotaPctAtClaim = st.QuotaPct
				}
				claim429Count = m.bucketCtrl.Recent429Count(claimBucketID)
			}
		}
	}
	if rt := m.expRuntime(); rt != nil {
		raw, _ := rt.claimTelemetry.LoadOrStore(expTaskMapKey(swarmID, rec.Name), claimTelemetrySnap{
			usage:       &experimentTaskUsage{},
			bucketID:    claimBucketID,
			quotaPct:    quotaPctAtClaim,
			claimedAtNs: m.expQuotaNow().UnixNano(),
			count429:    claim429Count,
			hasBucket:   hasBucket,
		})
		u := raw.(claimTelemetrySnap).usage
		if u.worker != nil {
			prevW := u.worker
			u.worker = nil
			prevMem := ls.aggregate.Member(prevW.memberName)
			units, valid := m.endExperimentWindowWithReason(ls, rec, prevMem, prevW, UsageCloseHandoff, "", m.expQuotaNow())
			u.workerWTU += units
			u.missingWorker = u.missingWorker || !valid
		}
		for revName, rw := range u.reviews {
			delete(u.reviews, revName)
			revMem := ls.aggregate.Member(revName)
			units, valid := m.endExperimentWindowWithReason(ls, rec, revMem, rw, UsageCloseHandoff, "", m.expQuotaNow())
			u.verifierWTU += units
			u.missingVerifier = u.missingVerifier || !valid
		}
		u.generation = rec.Generation
		u.worker = m.startExperimentWindow(ls, rec, mem)
		u.missingWorker = u.missingWorker || u.worker == nil
	}
	claimPayload := &expClaimPayload{
		Registry:        reg,
		UnitKey:         swarmID + ":" + rec.Name,
		SwarmID:         swarmID,
		TaskName:        rec.Name,
		MemberName:      memberName,
		BucketID:        claimBucketID,
		Now:             now,
		QuotaPctAtClaim: quotaPctAtClaim,
		Generation:      rec.Generation,
		MemberEscRng:    escRung,
		Bucket429Count:  claim429Count,
		HasBucket:       hasBucket,
	}
	if !tr.enqueue(expAsyncEvent{kind: expEvClaim, claim: claimPayload}) {
		tr.recordOverflowClaim(claimPayload)
		cCtx, cCancel := freshExperimentWriteCtx(nil)
		_, _ = reg.EvalAllExperiments(cCtx, claimPayload.UnitKey)
		cCancel()
	}
}

// onExperimentTaskFinalizedLocked snapshots task outcome and available taper or
// compact telemetry under ls.mu and dispatches idempotent ExperimentTrial
// recording asynchronously off ls.mu (skipping persistence on non-terminal
// reject+auto_reclaim settlements).
func (m *Manager) onExperimentTaskFinalizedLocked(ls *liveSwarm, rec *TaskRecord, priorAssignee, outcome string, autoReclaim bool) {
	if m == nil || m.closing.Load() || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	reg := m.ExperimentRegistry()
	if reg == nil {
		return
	}
	tr := m.ensureExperimentTracker()
	if tr == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	if swarmID == "" || rec.Name == "" {
		return
	}
	normOutcome := strings.ToLower(strings.TrimSpace(outcome))
	isRework := normOutcome == "reject" && autoReclaim
	memberName := nonEmpty(priorAssignee, rec.Assignee)
	mem := ls.aggregate.Member(memberName)
	workerCloseReason := UsageCloseCancel
	if normOutcome == "accept" {
		workerCloseReason = UsageCloseReport
	}
	m.endExperimentWorkerWithReasonLocked(ls, rec, mem, workerCloseReason)
	_, usage := m.experimentUsageLocked(ls, rec)
	if usage != nil {
		// Early settlement can leave dispatched siblings without a review.
		for name := range usage.reviews {
			m.endExperimentReviewWithReasonLocked(ls, rec, name, UsageCloseCancel)
		}
	}

	var (
		bucketID        string
		quotaPctAtClaim = -1.0
		claim429SinceNs int64
		claim429Count   int
		bucket429Delta  int
		precheckCaught  bool
		wtuAvoidedEst   float64
	)
	if rt := m.expRuntime(); rt != nil {
		tKey := expTaskMapKey(swarmID, rec.Name)
		var rawClaim any
		var hasClaim bool
		if isRework {
			rawClaim, hasClaim = rt.claimTelemetry.Load(tKey)
		} else {
			rawClaim, hasClaim = rt.claimTelemetry.LoadAndDelete(tKey)
		}
		if hasClaim {
			snap := rawClaim.(claimTelemetrySnap)
			bucketID = snap.bucketID
			quotaPctAtClaim = snap.quotaPct
			claim429SinceNs = snap.claimedAtNs
			claim429Count = snap.count429
		}
		if !isRework {
			if rawPC, hasPC := rt.precheckCaught.LoadAndDelete(tKey); hasPC {
				pc := rawPC.(precheckCaughtEntry)
				precheckCaught = pc.caught
				wtuAvoidedEst = pc.wtuAvoided
			}
			rt.deferredPrecheck.Delete(expPrecheckMapKey(swarmID, rec.Name, rec.Generation))
		}
	}
	if bucketID == "" && mem != nil && m.bucketCtrl != nil {
		bucketID = m.memberBucketID(mem)
	}
	if m.bucketCtrl != nil && bucketID != "" {
		cur429 := m.bucketCtrl.Recent429Count(bucketID)
		if cur429 > claim429Count {
			bucket429Delta = cur429 - claim429Count
		}
	}

	var curGenDissents int
	for _, r := range rec.Reviews {
		if r.Dissent {
			curGenDissents++
		}
	}

	var (
		memberEscRung                   int
		role, costTier, modelID, convID string
		curEnum, curLabel, curReq       string
		isRemote                        bool
	)
	if mem != nil {
		memberEscRung = mem.EscalationRung
		role = mem.Role
		costTier = nonEmpty(rec.CostTier, mem.CostTier)
		modelID = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
		convID = mem.ConversationID
		curEnum = mem.ModelEnum
		curLabel = mem.ModelLabel
		curReq = mem.ModelRequested
		isRemote = isComlinkMember(mem)
	} else {
		costTier = rec.CostTier
	}

	now := time.Now().UTC()
	startedFallback := now
	if rec.ClaimedAt != nil && !rec.ClaimedAt.IsZero() {
		startedFallback = rec.ClaimedAt.UTC()
	} else if !rec.CreatedAt.IsZero() {
		startedFallback = rec.CreatedAt.UTC()
	}

	explicitSourceKind, classifiedSourceKind := classifyTaskSourceKindLocked(ls, rec)
	traceDigest := computeTaskTraceDigestLocked(swarmID, rec)
	payload := &expFinalizePayload{
		Registry:            reg,
		Manager:             m,
		UnitKey:             swarmID + ":" + rec.Name,
		SwarmID:             swarmID,
		TaskName:            rec.Name,
		MemberName:          memberName,
		Role:                role,
		CostTier:            costTier,
		ModelID:             modelID,
		ConvID:              convID,
		CurEnum:             curEnum,
		CurLabel:            curLabel,
		CurReq:              curReq,
		Outcome:             normOutcome,
		ExplicitSourceKind:  explicitSourceKind,
		SourceKind:          classifiedSourceKind,
		TraceDigest:         traceDigest,
		BucketID:            bucketID,
		FariScheduleSHA256:  decisions.ExperimentScheduleSHA256(),
		StartedAtFallback:   startedFallback,
		Now:                 now,
		Generation:          rec.Generation,
		QuotaPctAtClaim:     quotaPctAtClaim,
		WTUAvoidedEst:       wtuAvoidedEst,
		CurGenDissents:      curGenDissents,
		MemberEscRung:       memberEscRung,
		Bucket429Count:      bucket429Delta,
		Claim429SinceNs:     claim429SinceNs,
		Finalize429UntilNs:  m.expQuotaNow().UnixNano(),
		Accepted:            normOutcome == "accept",
		AutoReclaim:         autoReclaim,
		IsRemote:            isRemote,
		FlashPrecheckCaught: precheckCaught,
	}

	if usage != nil {
		if m.usageTracker != nil || isRemote {
			payload.HasUsage = true
		}
		payload.WorkerWTU, payload.VerifierWTU = usage.workerWTU, usage.verifierWTU
		payload.WorkerValid, payload.VerifierValid = !usage.missingWorker, !usage.missingVerifier
	}
	if normOutcome == "reject" && autoReclaim {
		tr.enqueue(expAsyncEvent{kind: expEvFinalize, finalize: payload})
		return
	}

	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	if m.dynamicModel != nil {
		m.dynamicModel.mu.Lock()
		if st := m.dynamicModel.trials[key]; st != nil {
			payload.HasTaper = true
			payload.TaperWTU = st.TaskWTU
			if st.TaskWTU > 0 {
				payload.WorkerWTU = st.TaskWTU
				payload.WorkerValid = true
			}
			payload.Mode = st.Mode
			payload.TaperCategory = st.Category
			payload.TaperGroup = st.CheckpointGroup
			payload.TaperNotes = st.Notes
			payload.TaperLastAccounted = st.LastAccountedUsage
			if st.ConvID != "" {
				payload.ConvID = st.ConvID
			}
			if st.CurrentEnum != "" {
				payload.CurEnum = st.CurrentEnum
			}
			if st.CurrentLabel != "" {
				payload.CurLabel = st.CurrentLabel
			}
			if st.CurrentRequested != "" {
				payload.CurReq = st.CurrentRequested
			}
			if st.IsRemote {
				payload.IsRemote = true
			}
			payload.TaperDissents = st.DissentCount
			payload.TaperEscalations = st.EscalationCount
			if !st.StartedAt.IsZero() && st.StartedAt.Before(payload.StartedAtFallback) {
				payload.StartedAtFallback = st.StartedAt.UTC()
			}
			if !st.CompletedAt.IsZero() {
				payload.Now = st.CompletedAt.UTC()
			}
			if st.FinalModel != "" {
				payload.ModelID = st.FinalModel
			}
			payload.InputTokens = st.TaskUsage.InputTokens
			payload.CacheReadTokens = st.TaskUsage.CacheReadTokens
			payload.OutputTokens = st.TaskUsage.OutputTokens
			payload.TotalTokens = st.TaskUsage.InputTokens + st.TaskUsage.CacheReadTokens +
				st.TaskUsage.CacheWriteTokens + st.TaskUsage.OutputTokens + st.TaskUsage.ThinkingTokens
			payload.CostUSD = st.CostEstimateUSD
			payload.CostValid = decisions.ComputeTaperTrialCostValid(decisions.TaperTrial{
				CostEstimateUSD: st.CostEstimateUSD,
				Notes:           st.Notes,
			})
			payload.PeakCtxTokens = max(st.LastSwitchPreContextTokens, st.LastAccountedUsage.LastCallContextTokens)
		}
		m.dynamicModel.mu.Unlock()
	}

	var compactErrSteps int
	if m.contextCompact != nil {
		var (
			hasCompact   bool
			baseU, lastU lsclient.TokenUsage
			modelRank    int
			cRemote      bool
			reported     bool
			cConvID      string
		)
		m.contextCompact.mu.Lock()
		if cst := m.contextCompact.trials[key]; cst != nil {
			hasCompact = true
			payload.HasCompact = true
			payload.CompactDissents = cst.DissentCount
			compactErrSteps = cst.ErrorSteps
			payload.PeakCtxTokens = max(payload.PeakCtxTokens, max(cst.PeakCtxTokens, cst.LatestUsage.LastCallContextTokens))
			if payload.Mode == "" {
				payload.Mode = cst.Mode
			}
			if !cst.StartedAt.IsZero() && cst.StartedAt.Before(payload.StartedAtFallback) {
				payload.StartedAtFallback = cst.StartedAt.UTC()
			}
			if payload.ModelID == "" && cst.ModelID != "" {
				payload.ModelID = cst.ModelID
			}
			baseU = cst.BaselineUsage
			lastU = cst.LatestUsage
			modelRank = cst.ModelRank
			cRemote = cst.IsRemote
			reported = cst.Reported
			cConvID = cst.ConvID
			if payload.ConvID == "" && cConvID != "" {
				payload.ConvID = cConvID
			}
			if cRemote {
				payload.IsRemote = true
			}
		}
		m.contextCompact.mu.Unlock()

		payload.CompactBaseUsage = baseU
		payload.CompactLastUsage = lastU
		payload.CompactModelRank = modelRank
		payload.CompactReported = reported

		if hasCompact && !payload.HasTaper {
			if !reported && !cRemote && !isComlinkConvID(cConvID) && m.usageTracker != nil && cConvID != "" {
				lastU = clampMonotonicTokenUsage(m.usageTracker.HighWater(cConvID), lastU)
				payload.CompactLastUsage = lastU
			}
			if lastU.LastCallContextTokens > payload.PeakCtxTokens {
				payload.PeakCtxTokens = lastU.LastCallContextTokens
			}
			usage := routing.ComputeUsageDelta(toRoutingTokenUsage(baseU), toRoutingTokenUsage(lastU), modelRank, cRemote)
			d := usage.Delta
			payload.InputTokens = d.InputTokens
			payload.CacheReadTokens = d.CacheReadTokens
			payload.OutputTokens = d.OutputTokens
			payload.TotalTokens = d.InputTokens + d.CacheReadTokens + d.CacheWriteTokens + d.OutputTokens + d.ThinkingTokens
			payload.CostUSD = usage.CostUSD
			remoteIncomplete := cRemote && d.InputTokens > 0 && d.OutputTokens == 0 && d.CacheReadTokens == 0 && d.CacheWriteTokens == 0 && d.ThinkingTokens == 0
			payload.CostValid = !remoteIncomplete && usage.CostUSD > 0 && !math.IsNaN(usage.CostUSD) && !math.IsInf(usage.CostUSD, 0)
		}
	}

	errCount := max(0, rec.InfraRetryCount) + max(0, compactErrSteps)
	if normOutcome == "breach" || normOutcome == "incomplete" || normOutcome == "failed" || normOutcome == "failed_safely" ||
		normOutcome == "timed_out" || normOutcome == "timeout" || normOutcome == "ttl_expired" || normOutcome == "idle_ttl_expired" ||
		rec.ReportOutcome == nex.WorkFailedSafely {
		if errCount == 0 {
			errCount = 1
		}
	}
	payload.ErrorCount = errCount

	// Persist a replayable terminal intent keyed by (job_id, generation) BEFORE
	// best-effort channel notification so queue saturation or crashes never drop
	// terminal completion events.
	intentKey, intentErr := tr.persistTerminalIntent(reg, payload)
	payload.IntentKey = intentKey
	if !tr.enqueue(expAsyncEvent{kind: expEvFinalize, finalize: payload}) || intentErr != nil {
		tr.recordOverflowFinalize(payload)
	}
}

func classifyTaskSourceKindLocked(ls *liveSwarm, rec *TaskRecord) (explicit, classified string) {
	if rec != nil {
		for _, tag := range rec.CapabilityTags {
			lt := strings.ToLower(strings.TrimSpace(tag))
			if strings.HasPrefix(lt, "source_kind:") {
				if norm, ok := decisions.NormalizeCompletionSourceKind(strings.TrimPrefix(lt, "source_kind:")); ok {
					return norm, norm
				}
			}
			if norm, ok := decisions.NormalizeCompletionSourceKind(lt); ok {
				return norm, norm
			}
		}
		if sc := strings.ToLower(strings.TrimSpace(rec.Scope)); sc != "" {
			for _, tok := range strings.FieldsFunc(sc, func(r rune) bool { return r == ' ' || r == ',' || r == ';' }) {
				if strings.HasPrefix(tok, "source_kind:") {
					if norm, ok := decisions.NormalizeCompletionSourceKind(strings.TrimPrefix(tok, "source_kind:")); ok {
						return norm, norm
					}
				}
			}
		}
	}
	var goalHint string
	if ls != nil && ls.aggregate.Hydrated() {
		goalHint = ls.aggregate.Title() + " " + ls.aggregate.GoalPurpose()
	}
	var ownedPaths []string
	var flagHint string
	if rec != nil {
		ownedPaths = rec.OwnedPaths
		flagHint = rec.RequiredAgent + " " + rec.Scope
	}
	return "", decisions.ClassifyCompletionSourceKind("", flagHint, goalHint, ownedPaths)
}

func computeTaskTraceDigestLocked(swarmID string, rec *TaskRecord) string {
	if rec != nil && strings.TrimSpace(rec.ReportHash) != "" {
		return rec.ReportHash
	}
	var taskName string
	var gen uint64
	if rec != nil {
		taskName = rec.Name
		gen = rec.Generation
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%s:g%d", swarmID, taskName, gen)))
	return "sha256:" + hex.EncodeToString(sum[:16])
}

func (m *Manager) buildFinalizePayloadLocked(ls *liveSwarm, rec *TaskRecord, cp *expClaimPayload, normOutcome string, autoReclaim bool, now time.Time) *expFinalizePayload {
	if cp == nil {
		return nil
	}
	taskName := cp.TaskName
	if rec != nil && rec.Name != "" {
		taskName = rec.Name
	}
	swarmID := cp.SwarmID
	if ls != nil && ls.aggregate.Hydrated() && ls.aggregate.SwarmID() != "" {
		swarmID = ls.aggregate.SwarmID()
	}
	explicitSK, classifiedSK := classifyTaskSourceKindLocked(ls, rec)
	var gen uint64 = cp.Generation
	if gen == 0 {
		gen = 1
	}
	var (
		errCount        int
		costTier        string
		role            string
		startedFallback = cp.Now
	)
	if ls != nil && ls.aggregate.Hydrated() && cp.MemberName != "" {
		if mem := ls.aggregate.Member(cp.MemberName); mem != nil {
			role = mem.Role
			costTier = mem.CostTier
		}
	}
	if rec != nil {
		if rec.Generation > 0 {
			gen = rec.Generation
		}
		if rec.CostTier != "" {
			costTier = rec.CostTier
		}
		errCount = max(0, rec.InfraRetryCount)
		if rec.ClaimedAt != nil && !rec.ClaimedAt.IsZero() {
			startedFallback = rec.ClaimedAt.UTC()
		} else if !rec.CreatedAt.IsZero() {
			startedFallback = rec.CreatedAt.UTC()
		}
	}
	if normOutcome == "timed_out" || normOutcome == "incomplete" || normOutcome == "failed" {
		if errCount == 0 {
			errCount = 1
		}
	}
	return &expFinalizePayload{
		Registry:           cp.Registry,
		Manager:            m,
		UnitKey:            swarmID + ":" + taskName,
		SwarmID:            swarmID,
		TaskName:           taskName,
		MemberName:         cp.MemberName,
		Role:               role,
		CostTier:           costTier,
		Outcome:            normOutcome,
		ExplicitSourceKind: explicitSK,
		SourceKind:         classifiedSK,
		TraceDigest:        computeTaskTraceDigestLocked(swarmID, rec),
		BucketID:           cp.BucketID,
		FariScheduleSHA256: decisions.ExperimentScheduleSHA256(),
		StartedAtFallback:  startedFallback,
		Now:                now,
		Generation:         gen,
		QuotaPctAtClaim:    cp.QuotaPctAtClaim,
		Bucket429Count:     cp.Bucket429Count,
		ErrorCount:         errCount,
		Accepted:           normOutcome == "accept",
		AutoReclaim:        autoReclaim,
	}
}
