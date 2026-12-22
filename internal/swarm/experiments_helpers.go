package swarm

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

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
		deferredCount: len(witnessNames),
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
		deferredCount: ent.deferredCount,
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
	caughtCount := 1
	if prev, ok := rt.precheckCaught.Load(key); ok {
		pe := prev.(precheckCaughtEntry)
		addWTU += pe.wtuAvoided
		caughtCount += pe.caughtCount
	}
	rt.precheckCaught.Store(key, precheckCaughtEntry{wtuAvoided: addWTU, caughtCount: caughtCount, caught: true})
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
	if res.InSlice && decisions.IsOccupyingExperimentState(res.State) && strings.TrimSpace(res.ExperimentID) != "" {
		if rt := m.expRuntime(); rt != nil {
			rt.funnel.recordAssigned(unitKey, res.ExperimentID, res.Arm)
		}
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

func (m *Manager) resolveExperimentStore() *decisions.Store {
	if m == nil {
		return nil
	}
	runner := m.JevRunner()
	if runner == nil {
		return nil
	}
	return runner.Store()
}

func (m *Manager) enqueueUsageSegment(seg decisions.UsageSegment) {
	m.enqueueUsageSegmentWithRefresh(seg, nil)
}

func (m *Manager) enqueueUsageSegmentWithRefresh(seg decisions.UsageSegment, refresh *expUsageSegmentRefresh) {
	if m == nil || m.closing.Load() || strings.TrimSpace(seg.SegmentID) == "" {
		return
	}
	st := m.resolveExperimentStore()
	if st == nil {
		return
	}
	tr := m.ensureExperimentTracker()
	if tr == nil {
		return
	}
	tr.enqueue(expAsyncEvent{
		kind: expEvUsageSegment,
		usageSeg: &expUsageSegmentPayload{
			Store:   st,
			Refresh: refresh,
			Segment: seg,
		},
	})
}

// RecordQuota429Event asynchronously appends an individual HTTP 429 event to
// jev_quota_429_events using the Manager's quota clock and bucket snapshot.
func (m *Manager) RecordQuota429Event(swarmID, taskName, memberName, bucketID, family, modelID string) {
	if m == nil || m.closing.Load() {
		return
	}
	bid := strings.TrimSpace(bucketID)
	fam := strings.TrimSpace(family)
	pct := -1.0
	if m.bucketCtrl != nil {
		if bid == "" && strings.TrimSpace(modelID) != "" {
			bid = m.bucketCtrl.BucketForModel(modelID, "")
		}
		if bid != "" {
			if st, ok := m.bucketCtrl.Status(bid); ok {
				if fam == "" {
					fam = strings.ToLower(strings.TrimSpace(st.Family))
				}
				if st.QuotaKnown {
					pct = st.QuotaPct
				}
			}
		}
	}
	m.RecordQuota429EventAt(decisions.Quota429Event{
		BucketID:    bid,
		Family:      fam,
		BucketPct:   pct,
		SwarmID:     strings.TrimSpace(swarmID),
		TaskName:    strings.TrimSpace(taskName),
		MemberName:  strings.TrimSpace(memberName),
		ModelID:     strings.TrimSpace(modelID),
		CreatedAtNs: m.expQuotaNow().UnixNano(),
	})
}

// RecordQuota429EventAt asynchronously appends ev to jev_quota_429_events off locks.
func (m *Manager) RecordQuota429EventAt(ev decisions.Quota429Event) {
	if m == nil || m.closing.Load() {
		return
	}
	st := m.resolveExperimentStore()
	if st == nil {
		return
	}
	tr := m.ensureExperimentTracker()
	if tr == nil {
		return
	}
	if ev.CreatedAtNs <= 0 {
		ev.CreatedAtNs = m.expQuotaNow().UnixNano()
	}
	tr.enqueue(expAsyncEvent{
		kind: expEvQuota429,
		quota429: &expQuota429Payload{
			Store: st,
			Event: ev,
		},
	})
}

func countTaskQuota429Events(ctx context.Context, st *decisions.Store, bucketID, swarmID, taskName string, sinceNs, untilNs int64) (matched int, hasBucketEvents bool) {
	if st == nil || strings.TrimSpace(bucketID) == "" {
		return 0, false
	}
	evs, err := st.ListQuota429Events(ctx, decisions.Quota429Filter{
		BucketID: bucketID,
		SinceNs:  sinceNs,
		UntilNs:  untilNs,
	})
	if err != nil || len(evs) == 0 {
		return 0, false
	}
	sw := strings.TrimSpace(swarmID)
	tn := strings.TrimSpace(taskName)
	for _, ev := range evs {
		if ev.SwarmID != "" && sw != "" && ev.SwarmID != sw {
			continue
		}
		if ev.TaskName != "" && tn != "" && ev.TaskName != tn {
			continue
		}
		matched++
	}
	return matched, true
}

// experimentFunnelUnit tracks one physical task unit_key across all active experiments.
// Pointer-containing fields precede scalar fields for GC efficiency.
type experimentFunnelUnit struct {
	experiments map[string]string
	unitKey     string
	swarmID     string
	taskName    string
	outcome     string
	terminal    bool
	accepted    bool
}

// experimentFunnelTracker maintains deduplicated assignment->outcome funnel state
// keyed by canonical unit_key (swarm_id:task_name).
// Pointer-containing fields precede scalar fields for GC efficiency.
type experimentFunnelTracker struct {
	units map[string]*experimentFunnelUnit
	mu    sync.Mutex
}

func newExperimentFunnelTracker() *experimentFunnelTracker {
	return &experimentFunnelTracker{
		units: make(map[string]*experimentFunnelUnit),
	}
}

func (f *experimentFunnelTracker) clear() {
	if f == nil {
		return
	}
	f.mu.Lock()
	clear(f.units)
	f.mu.Unlock()
}

func splitExperimentUnitKey(unitKey string) (swarmID, taskName string) {
	if idx := strings.IndexByte(unitKey, ':'); idx > 0 {
		return unitKey[:idx], unitKey[idx+1:]
	}
	return "", unitKey
}

func (f *experimentFunnelTracker) recordAssigned(unitKey, expID, arm string) {
	if f == nil {
		return
	}
	uk := strings.TrimSpace(unitKey)
	eid := strings.TrimSpace(expID)
	if uk == "" || eid == "" {
		return
	}
	f.mu.Lock()
	u := f.units[uk]
	if u == nil {
		sw, tn := splitExperimentUnitKey(uk)
		u = &experimentFunnelUnit{
			experiments: make(map[string]string),
			unitKey:     uk,
			swarmID:     sw,
			taskName:    tn,
		}
		f.units[uk] = u
	}
	if _, exists := u.experiments[eid]; !exists {
		u.experiments[eid] = strings.TrimSpace(arm)
	}
	f.mu.Unlock()
}

func (f *experimentFunnelTracker) recordTerminal(unitKey, outcome string, accepted bool, expIDs []string, armVec map[string]string) {
	if f == nil {
		return
	}
	uk := strings.TrimSpace(unitKey)
	if uk == "" {
		return
	}
	f.mu.Lock()
	u := f.units[uk]
	if u == nil {
		sw, tn := splitExperimentUnitKey(uk)
		u = &experimentFunnelUnit{
			experiments: make(map[string]string, len(expIDs)),
			unitKey:     uk,
			swarmID:     sw,
			taskName:    tn,
		}
		f.units[uk] = u
	}
	for _, eid := range expIDs {
		if eid = strings.TrimSpace(eid); eid != "" {
			if _, exists := u.experiments[eid]; !exists {
				u.experiments[eid] = armVec[eid]
			}
		}
	}
	// Terminal settlement is idempotent; do not let duplicate finalize mutate outcome.
	if !u.terminal {
		u.terminal = true
		u.accepted = accepted
		u.outcome = strings.TrimSpace(outcome)
	}
	f.mu.Unlock()
}

// ExperimentFunnelBreakdown summarizes assignment->terminal/censored counts for one experiment.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentFunnelBreakdown struct {
	ExperimentID   string  `json:"experiment_id"`
	CompletionRate float64 `json:"completion_rate"`
	CensoredRate   float64 `json:"censored_rate"`
	Assigned       int     `json:"assigned"`
	Terminal       int     `json:"terminal"`
	Accepted       int     `json:"accepted"`
	NonAccepted    int     `json:"non_accepted"`
	Censored       int     `json:"censored"`
}

// ExperimentFunnelSummary reports task-deduplicated assignment->outcome funnel
// metrics across all active experiments without multi-experiment task multiplication.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentFunnelSummary struct {
	ByExperiment               map[string]ExperimentFunnelBreakdown `json:"by_experiment"`
	DeduplicatedCostUSD        float64                              `json:"deduplicated_cost_usd"`
	DeduplicatedWTU            float64                              `json:"deduplicated_wtu"`
	CompletionRate             float64                              `json:"completion_rate"`
	CensoredRate               float64                              `json:"censored_rate"`
	DeduplicatedTokens         int64                                `json:"deduplicated_tokens"`
	AssignedUnits              int                                  `json:"assigned_units"`
	TerminalUnits              int                                  `json:"terminal_units"`
	AcceptedUnits              int                                  `json:"accepted_units"`
	NonAcceptedUnits           int                                  `json:"non_accepted_units"`
	CensoredUnits              int                                  `json:"censored_units"`
	RawTrialRows               int                                  `json:"raw_trial_rows"`
	DeduplicatedBucket429s     int                                  `json:"deduplicated_bucket_429s"`
	DeduplicatedPrecheckCaught int                                  `json:"deduplicated_precheck_caught"`
}

func canonicalTrialUnitKey(tr decisions.ExperimentTrial) string {
	if uk := strings.TrimSpace(tr.UnitKey); uk != "" {
		return uk
	}
	return strings.TrimSpace(tr.SwarmID) + ":" + strings.TrimSpace(tr.TaskName)
}

// DeduplicateExperimentTrialsByUnit collapses multi-experiment trial rows into
// exactly one canonical ExperimentTrial per physical unit_key (swarm_id:task_name),
// eliminating multi-experiment task multiplication when aggregating global resource totals.
func DeduplicateExperimentTrialsByUnit(trials []decisions.ExperimentTrial) []decisions.ExperimentTrial {
	if len(trials) == 0 {
		return []decisions.ExperimentTrial{}
	}
	byUnit := make(map[string]decisions.ExperimentTrial, len(trials))
	order := make([]string, 0, len(trials))
	for _, tr := range trials {
		uk := canonicalTrialUnitKey(tr)
		if uk == "" || uk == ":" {
			continue
		}
		if prev, exists := byUnit[uk]; !exists {
			byUnit[uk] = tr
			order = append(order, uk)
		} else if (!prev.WTUValid && tr.WTUValid) ||
			(!prev.CostValid && tr.CostValid) ||
			(prev.WTUValid == tr.WTUValid && prev.CostValid == tr.CostValid && tr.TrialID < prev.TrialID) {
			byUnit[uk] = tr
		}
	}
	slices.Sort(order)
	out := make([]decisions.ExperimentTrial, 0, len(order))
	for _, uk := range order {
		out = append(out, byUnit[uk])
	}
	return out
}

// ComputeExperimentFunnel reconciles live assigned/censored units and persisted
// ExperimentTrials into a task-deduplicated assignment->outcome funnel summary
// (plus per-experiment breakdowns) without multi-experiment task multiplication.
func (m *Manager) ComputeExperimentFunnel(ctx context.Context, swarmID string) (ExperimentFunnelSummary, error) {
	sum := ExperimentFunnelSummary{
		ByExperiment: make(map[string]ExperimentFunnelBreakdown),
	}
	if m == nil {
		return sum, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	swFilter := strings.TrimSpace(swarmID)

	type mergedUnit struct {
		exps     map[string]struct{}
		terminal bool
		accepted bool
	}
	units := make(map[string]*mergedUnit)
	ensureUnit := func(uk string) *mergedUnit {
		u := units[uk]
		if u == nil {
			u = &mergedUnit{exps: make(map[string]struct{})}
			units[uk] = u
		}
		return u
	}

	if rt := m.expRuntime(); rt != nil && rt.funnel != nil {
		rt.funnel.mu.Lock()
		for uk, fu := range rt.funnel.units {
			if swFilter != "" && fu.swarmID != swFilter {
				continue
			}
			mu := ensureUnit(uk)
			for eid := range fu.experiments {
				mu.exps[eid] = struct{}{}
			}
			if fu.terminal && !mu.terminal {
				mu.terminal = true
				mu.accepted = fu.accepted
			}
		}
		rt.funnel.mu.Unlock()
	}

	if reg := m.ExperimentRegistry(); reg != nil {
		trials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{SwarmID: swFilter})
		if err != nil {
			return sum, err
		}
		sum.RawTrialRows = len(trials)
		for _, tr := range trials {
			uk := canonicalTrialUnitKey(tr)
			if uk == "" || uk == ":" {
				continue
			}
			mu := ensureUnit(uk)
			if tr.ExperimentID != "" {
				mu.exps[tr.ExperimentID] = struct{}{}
			}
			for eid := range tr.ArmVector {
				if eid != "" {
					mu.exps[eid] = struct{}{}
				}
			}
			if !mu.terminal {
				mu.terminal = true
				mu.accepted = tr.Accepted
			}
		}
		for _, tr := range DeduplicateExperimentTrialsByUnit(trials) {
			if tr.CostValid {
				sum.DeduplicatedCostUSD += tr.CostUSD
			}
			if tr.WTUValid {
				sum.DeduplicatedWTU += tr.WTUConsumedEst
			}
			sum.DeduplicatedTokens += tr.TotalTokens
			sum.DeduplicatedBucket429s += tr.Bucket429Count
			if tr.FlashPrecheckCaught {
				sum.DeduplicatedPrecheckCaught++
			}
		}
	}

	byExp := make(map[string]*ExperimentFunnelBreakdown)
	for _, mu := range units {
		sum.AssignedUnits++
		if mu.terminal {
			sum.TerminalUnits++
			if mu.accepted {
				sum.AcceptedUnits++
			} else {
				sum.NonAcceptedUnits++
			}
		} else {
			sum.CensoredUnits++
		}
		for eid := range mu.exps {
			b := byExp[eid]
			if b == nil {
				b = &ExperimentFunnelBreakdown{ExperimentID: eid}
				byExp[eid] = b
			}
			b.Assigned++
			if mu.terminal {
				b.Terminal++
				if mu.accepted {
					b.Accepted++
				} else {
					b.NonAccepted++
				}
			} else {
				b.Censored++
			}
		}
	}

	if sum.AssignedUnits > 0 {
		sum.CompletionRate = float64(sum.TerminalUnits) / float64(sum.AssignedUnits)
		sum.CensoredRate = float64(sum.CensoredUnits) / float64(sum.AssignedUnits)
	}
	for eid, b := range byExp {
		if b.Assigned > 0 {
			b.CompletionRate = float64(b.Terminal) / float64(b.Assigned)
			b.CensoredRate = float64(b.Censored) / float64(b.Assigned)
		}
		sum.ByExperiment[eid] = *b
	}
	return sum, nil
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
