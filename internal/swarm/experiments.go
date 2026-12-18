package swarm

import (
	"context"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/routing"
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
	hasScriptum   bool
}

type precheckCaughtEntry struct {
	wtuAvoided float64
	caught     bool
}

type claimTelemetrySnap struct {
	usage     *experimentTaskUsage
	bucketID  string
	quotaPct  float64
	count429  int
	hasBucket bool
}

type expManagerRuntime struct {
	cfgCache         atomic.Pointer[expConfigCache]
	stickyCache      sync.Map
	deferredPrecheck sync.Map
	precheckCaught   sync.Map
	claimTelemetry   sync.Map
	reviewWindows    sync.Map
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
	rt := &expManagerRuntime{}
	actual, _ := expRuntimeByManager.LoadOrStore(m, rt)
	return actual.(*expManagerRuntime)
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
		rt.stickyCache.Clear()
		rt.deferredPrecheck.Clear()
		rt.precheckCaught.Clear()
		rt.claimTelemetry.Clear()
		rt.reviewWindows.Clear()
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
// background goroutine without blocking the caller or holding locks.
func (m *Manager) RefreshExperimentCacheAsync() {
	if m == nil || m.closing.Load() {
		return
	}
	if m.ExperimentRegistry() == nil {
		return
	}
	rt := m.expRuntime()
	if rt == nil || !rt.refreshing.CompareAndSwap(false, true) {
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
			return prev.Enabled, prev
		}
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

func (m *Manager) deferPrecheckWitnesses(swarmID, taskName string, gen uint64, witnessNames []string, wtuAvoidedEst float64, artSlot, artDigest string, artSize int64, reportBytes []byte, hasScriptum bool, now time.Time) {
	if m == nil || swarmID == "" || taskName == "" || len(witnessNames) == 0 {
		return
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var rawCopy []byte
	if len(reportBytes) > 0 && len(reportBytes) <= 1<<20 {
		rawCopy = slices.Clone(reportBytes)
	}
	rt.deferredPrecheck.Store(expPrecheckMapKey(swarmID, taskName, gen), &precheckDeferredEntry{
		deferredAt:    now,
		witnessNames:  slices.Clone(witnessNames),
		reportBytes:   rawCopy,
		artSlot:       artSlot,
		artDigest:     artDigest,
		wtuAvoidedEst: max(0.0, wtuAvoidedEst),
		artSize:       artSize,
		hasScriptum:   hasScriptum,
	})
}

func clonePrecheckDeferredEntry(ent *precheckDeferredEntry) *precheckDeferredEntry {
	if ent == nil {
		return nil
	}
	return &precheckDeferredEntry{
		deferredAt:    ent.deferredAt,
		witnessNames:  slices.Clone(ent.witnessNames),
		reportBytes:   ent.reportBytes,
		artSlot:       ent.artSlot,
		artDigest:     ent.artDigest,
		wtuAvoidedEst: ent.wtuAvoidedEst,
		artSize:       ent.artSize,
		hasScriptum:   ent.hasScriptum,
	}
}

func (m *Manager) peekDeferredPrecheckWitnesses(swarmID, taskName string, gen uint64) (*precheckDeferredEntry, bool) {
	if m == nil || swarmID == "" || taskName == "" {
		return nil, false
	}
	rt := m.expRuntime()
	if rt == nil {
		return nil, false
	}
	raw, ok := rt.deferredPrecheck.Load(expPrecheckMapKey(swarmID, taskName, gen))
	if !ok || raw == nil {
		return nil, false
	}
	return clonePrecheckDeferredEntry(raw.(*precheckDeferredEntry)), true
}

func (m *Manager) popDeferredPrecheckWitnesses(swarmID, taskName string, gen uint64) (*precheckDeferredEntry, bool) {
	if m == nil || swarmID == "" || taskName == "" {
		return nil, false
	}
	rt := m.expRuntime()
	if rt == nil {
		return nil, false
	}
	raw, ok := rt.deferredPrecheck.LoadAndDelete(expPrecheckMapKey(swarmID, taskName, gen))
	if !ok || raw == nil {
		return nil, false
	}
	return clonePrecheckDeferredEntry(raw.(*precheckDeferredEntry)), true
}

// IsPrecheckWitnessDeferred reports whether witnessName is currently deferred behind
// a Flash pre-check review for (swarmID, taskName, gen), auto-expiring after 5m.
func (m *Manager) IsPrecheckWitnessDeferred(swarmID, taskName string, gen uint64, witnessName string, now time.Time) bool {
	if m == nil || swarmID == "" || taskName == "" || witnessName == "" {
		return false
	}
	rt := m.expRuntime()
	if rt == nil {
		return false
	}
	key := expPrecheckMapKey(swarmID, taskName, gen)
	raw, ok := rt.deferredPrecheck.Load(key)
	if !ok || raw == nil {
		return false
	}
	ent := raw.(*precheckDeferredEntry)
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if now.Sub(ent.deferredAt) >= precheckDeferredTTL {
		rt.deferredPrecheck.Delete(key)
		return false
	}
	return slices.Contains(ent.witnessNames, witnessName)
}

func (m *Manager) markPrecheckCaught(swarmID, taskName string, wtuAvoided float64) {
	if m == nil || swarmID == "" || taskName == "" {
		return
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	key := expTaskMapKey(swarmID, taskName)
	addWTU := max(0.0, wtuAvoided)
	if prev, ok := rt.precheckCaught.Load(key); ok {
		pe := prev.(precheckCaughtEntry)
		addWTU += pe.wtuAvoided
	}
	rt.precheckCaught.Store(key, precheckCaughtEntry{wtuAvoided: addWTU, caught: true})
}

func (m *Manager) verifierRotationThresholdForTaskLocked(mem *MemberRecord, unitKey string) (threshold int, ctxExceeded bool) {
	base := verifierRotationThresholdForMember(mem)
	if mem == nil || !isWTUMemberModel(mem) {
		return base, false
	}
	if m != nil && strings.TrimSpace(unitKey) != "" {
		if enabled, _ := m.IsExperimentEnabledFast("wtu_verifier_rotate_2", unitKey); enabled {
			if base > 2 {
				base = 2
			}
			if estimateConvCtxTokens(m.usageTracker, mem.ConversationID) >= 64000 {
				ctxExceeded = true
			}
		}
	}
	return base, ctxExceeded
}

func (m *Manager) enqueueFariCandidateScan(workspaceRoot string, ownedPaths []string, swarmID, taskName, memberName, expID, arm string) {
	if m == nil || m.closing.Load() || strings.TrimSpace(workspaceRoot) == "" || len(ownedPaths) == 0 {
		return
	}
	var st *decisions.Store
	if r := m.JevRunner(); r != nil {
		st = r.Store()
	}
	if st == nil && m.bucketCtrl == nil {
		return
	}
	tr := m.ensureExperimentTracker()
	if tr == nil {
		return
	}
	tr.enqueue(expAsyncEvent{
		kind: expEvScanFariCandidates,
		fariScan: &expScanFariPayload{
			Manager:       m,
			Store:         st,
			OwnedPaths:    slices.Clone(ownedPaths),
			WorkspaceRoot: workspaceRoot,
			SwarmID:       swarmID,
			TaskName:      taskName,
			MemberName:    memberName,
			ExperimentID:  expID,
			Arm:           arm,
			Now:           m.nowForLineage().UTC(),
		},
	})
}

// ExperimentRegistry returns a registry facade backed by the Manager's
// attached Jev ShadowRunner SQLite store, or nil if unavailable.
func (m *Manager) ExperimentRegistry() *decisions.ExperimentRegistry {
	if m == nil {
		return nil
	}
	runner := m.JevRunner()
	if runner == nil {
		return nil
	}
	return decisions.NewExperimentRegistry(runner.Store())
}

// EvalExperiment evaluates flagKey for unitKey against the Manager's experiment
// registry, failing closed to control (Enabled=false) when the manager,
// JevRunner, or SQLite store is nil or returns an error.
func (m *Manager) EvalExperiment(ctx context.Context, flagKey, unitKey string) decisions.ExperimentEvalResult {
	failClosed := decisions.ExperimentEvalResult{
		FlagKey: strings.TrimSpace(flagKey),
		Arm:     decisions.ArmControl,
		Enabled: false,
	}
	reg := m.ExperimentRegistry()
	if reg == nil {
		return failClosed
	}
	res, err := reg.EvalExperiment(ctx, flagKey, unitKey)
	if err != nil {
		return failClosed
	}
	return res
}

// IsExperimentEnabled reports whether EvalExperiment enables treatment for
// (flagKey, unitKey). Fails closed (false) when unavailable or on error.
func (m *Manager) IsExperimentEnabled(ctx context.Context, flagKey, unitKey string) bool {
	return m.EvalExperiment(ctx, flagKey, unitKey).Enabled
}

// ActiveArmVector returns the persisted sticky experiment_id -> arm mapping for
// unitKey, failing closed to an empty map when unavailable or on error.
func (m *Manager) ActiveArmVector(ctx context.Context, unitKey string) map[string]string {
	reg := m.ExperimentRegistry()
	if reg == nil {
		return map[string]string{}
	}
	vec, err := reg.ActiveArmVector(ctx, unitKey)
	if err != nil || vec == nil {
		return map[string]string{}
	}
	return vec
}

// FlushExperiments blocks until all previously enqueued asynchronous claim and
// settlement experiment hooks have completed SQLite persistence, or until ctx
// is cancelled. Safe to call when no experiments tracker is active.
func (m *Manager) FlushExperiments(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tr := m.experiments.Load()
	if tr == nil {
		return nil
	}
	return tr.flush(ctx)
}

type expEventKind uint8

const (
	expEvBarrier expEventKind = iota + 1
	expEvClaim
	expEvFinalize
	expEvPersistSticky
	expEvScanFariCandidates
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

type expAsyncEvent struct {
	barrier  chan struct{}
	claim    *expClaimPayload
	finalize *expFinalizePayload
	sticky   *expStickyPayload
	fariScan *expScanFariPayload
	kind     expEventKind
}

// experimentTracker serializes claim-time sticky evaluation snapshots and
// terminal trial persistence off ls.mu via a single FIFO background worker.
// Pointer-containing fields precede scalar fields for GC efficiency.
type experimentTracker struct {
	mgr    *Manager
	events chan expAsyncEvent
	stopCh chan struct{}
	doneCh chan struct{}
	claims map[string]*expClaimSnapshot

	stopOnce sync.Once
	closed   atomic.Bool
	dropped  atomic.Uint64
}

func newExperimentTracker(mgr *Manager) *experimentTracker {
	tr := &experimentTracker{
		mgr:    mgr,
		events: make(chan expAsyncEvent, experimentTrackerQueueCap),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
		claims: make(map[string]*expClaimSnapshot),
	}
	go tr.run()
	return tr
}

func (tr *experimentTracker) enqueue(ev expAsyncEvent) {
	if tr == nil || tr.closed.Load() {
		return
	}
	select {
	case tr.events <- ev:
	default:
		tr.dropped.Add(1)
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

func (tr *experimentTracker) run() {
	defer close(tr.doneCh)
	for {
		select {
		case ev := <-tr.events:
			tr.dispatch(ev)
		case <-tr.stopCh:
			for {
				select {
				case ev := <-tr.events:
					tr.dispatch(ev)
				default:
					return
				}
			}
		}
	}
}

func (tr *experimentTracker) dispatch(ev expAsyncEvent) {
	switch ev.kind {
	case expEvBarrier:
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

func (tr *experimentTracker) handlePersistSticky(p *expStickyPayload) {
	if tr == nil || p == nil || p.Registry == nil || p.FlagKey == "" || p.UnitKey == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
	defer cancel()
	res, err := p.Registry.EvalExperiment(ctx, p.FlagKey, p.UnitKey)
	if err == nil && tr.mgr != nil && res.ExperimentID != "" && decisions.IsOccupyingExperimentState(res.State) {
		if rt := tr.mgr.expRuntime(); rt != nil {
			rt.stickyCache.Store(expStickyCacheKey(res.ExperimentID, p.UnitKey), res)
		}
	}
}

func (tr *experimentTracker) handleFariCandidateScan(p *expScanFariPayload) {
	if tr == nil || p == nil || strings.TrimSpace(p.WorkspaceRoot) == "" || len(p.OwnedPaths) == 0 {
		return
	}
	absRoot, err := filepath.Abs(filepath.Clean(p.WorkspaceRoot))
	if err != nil || absRoot == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
	defer cancel()
	nowNs := p.Now.UnixNano()
	if nowNs <= 0 {
		nowNs = time.Now().UTC().UnixNano()
	}
	scanned := 0
	seen := make(map[string]struct{}, fariScanMaxFiles)

	scanFile := func(absFile, relSlash string) {
		if scanned >= fariScanMaxFiles {
			return
		}
		if _, dup := seen[absFile]; dup {
			return
		}
		seen[absFile] = struct{}{}
		if !strings.HasSuffix(strings.ToLower(relSlash), ".go") {
			return
		}
		fi, lErr := os.Lstat(absFile)
		if lErr != nil || !fi.Mode().IsRegular() || fi.Size() > fariScanMaxFileBytes {
			return
		}
		f, oErr := os.Open(absFile)
		if oErr != nil {
			return
		}
		data, rErr := io.ReadAll(io.LimitReader(f, fariScanMaxFileBytes+1))
		_ = f.Close()
		if rErr != nil || len(data) > fariScanMaxFileBytes {
			return
		}
		scanned++
		cands, sErr := decisions.ScanGoFileForFariCandidates(relSlash, data)
		if sErr != nil || len(cands) == 0 {
			return
		}
		for _, c := range cands {
			c.SwarmID = p.SwarmID
			c.TaskName = p.TaskName
			c.MemberName = p.MemberName
			c.ExperimentID = p.ExperimentID
			c.Arm = p.Arm
			if c.CreatedAtNs == 0 {
				c.CreatedAtNs = nowNs
			}
			if p.Manager != nil && p.Manager.bucketCtrl != nil {
				p.Manager.bucketCtrl.RecordFariCandidate(c)
			} else if p.Store != nil {
				_ = p.Store.RecordFariCandidate(ctx, c)
			}
		}
	}

	for _, rawPath := range p.OwnedPaths {
		if scanned >= fariScanMaxFiles {
			break
		}
		trimmed := strings.TrimSpace(rawPath)
		if trimmed == "" {
			continue
		}
		var candAbs string
		if filepath.IsAbs(trimmed) {
			candAbs = filepath.Clean(trimmed)
		} else {
			candAbs = filepath.Clean(filepath.Join(absRoot, trimmed))
		}
		rel, relErr := filepath.Rel(absRoot, candAbs)
		if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			continue
		}
		fi, lErr := os.Lstat(candAbs)
		if lErr != nil || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if fi.IsDir() {
			_ = filepath.WalkDir(candAbs, func(path string, d os.DirEntry, wErr error) error {
				if wErr != nil || scanned >= fariScanMaxFiles {
					return nil
				}
				if d.Type()&os.ModeSymlink != 0 {
					if d.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				if d.IsDir() {
					return nil
				}
				subRel, sErr := filepath.Rel(absRoot, path)
				if sErr != nil || subRel == "." || strings.HasPrefix(subRel, "..") || filepath.IsAbs(subRel) {
					return nil
				}
				scanFile(path, filepath.ToSlash(subRel))
				return nil
			})
			continue
		}
		scanFile(candAbs, filepath.ToSlash(rel))
	}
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
		return
	}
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

	ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
	defer cancel()

	// Query registered experiments read-only so late-created experiments after
	// claim time never contaminate in-flight tasks.
	exps, err := p.Registry.ListExperiments(ctx, decisions.ExperimentFilter{})
	if err != nil {
		return
	}
	expByID := make(map[string]decisions.ExperimentSpec, len(exps))
	for _, exp := range exps {
		expByID[exp.ID] = exp
	}

	type activeTarget struct {
		id           string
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
				arm:          a.Arm,
				state:        exp.State,
				epoch:        a.RuntimeEpoch,
				stageAtNs:    a.StageAtNs,
				treatmentPct: a.TreatmentPct,
			})
		}
	} else {
		// Recovery fallback if Manager restarted between claim and finalize:
		// read persisted sticky rows from SQLite without creating new enrollments.
		persisted, lErr := p.Registry.ListAssignmentsForUnit(ctx, p.UnitKey)
		if lErr != nil || len(persisted) == 0 {
			return
		}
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
				arm:          a.Arm,
				state:        exp.State,
				epoch:        a.RuntimeEpoch,
				stageAtNs:    a.StageAtNs,
				treatmentPct: a.TreatmentPct,
			})
		}
	}
	if len(targets) == 0 {
		return
	}

	curEpochNum := int64(1)
	if curEp, epErr := p.Registry.CurrentRuntimeEpoch(ctx); epErr == nil && curEp.Epoch > 0 {
		curEpochNum = curEp.Epoch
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
	// If the tracker had no worker reading at report time, compact's
	// final usage delta may have arrived later. Never reprice earlier work.
	if !p.WorkerValid && p.HasCompact && p.Generation == 1 && p.InputTokens+p.OutputTokens > 0 {
		p.WorkerWTU = weightedTokenUnits(uint64(p.InputTokens+p.OutputTokens), ModelWTUWeight(p.CurLabel, p.CurEnum, p.CurReq))
		p.WorkerValid = true
	}
	schedSHA := nonEmpty(p.FariScheduleSHA256, decisions.ExperimentScheduleSHA256())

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
			WTUConsumedEst:      p.WorkerWTU + p.VerifierWTU,
			WTUValid:            p.WorkerValid && p.VerifierValid,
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
		_ = p.Registry.RecordExperimentTrial(ctx, trial)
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
			usage:     &experimentTaskUsage{},
			bucketID:  claimBucketID,
			quotaPct:  quotaPctAtClaim,
			count429:  claim429Count,
			hasBucket: hasBucket,
		})
		u := raw.(claimTelemetrySnap).usage
		u.generation = rec.Generation
		u.worker = m.startExperimentWindow(ls, rec, mem)
		u.missingWorker = u.missingWorker || u.worker == nil
	}
	tr.enqueue(expAsyncEvent{
		kind: expEvClaim,
		claim: &expClaimPayload{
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
		},
	})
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
	m.endExperimentWorkerLocked(ls, rec, mem)
	_, usage := m.experimentUsageLocked(ls, rec)
	if usage != nil {
		// Early settlement can leave dispatched siblings without a review.
		for name := range usage.reviews {
			m.endExperimentReviewLocked(ls, rec, name)
		}
	}

	var (
		bucketID        string
		quotaPctAtClaim = -1.0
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
		Accepted:            normOutcome == "accept",
		AutoReclaim:         autoReclaim,
		IsRemote:            isRemote,
		FlashPrecheckCaught: precheckCaught,
	}

	if usage != nil {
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
	if normOutcome == "breach" || normOutcome == "incomplete" || rec.ReportOutcome == nex.WorkFailedSafely {
		if errCount == 0 {
			errCount = 1
		}
	}
	payload.ErrorCount = errCount

	tr.enqueue(expAsyncEvent{kind: expEvFinalize, finalize: payload})
}
