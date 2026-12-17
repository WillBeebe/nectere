package swarm

import (
	"context"
	"maps"
	"math"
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
)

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
)

// expClaimSnapshot stores claim-time sticky experiment assignments and task
// lifecycle counters per unit_key (swarm_id:task_name) strictly on the tracker worker.
// Pointer-containing fields precede scalar fields for GC efficiency.
type expClaimSnapshot struct {
	ArmVector     map[string]string
	Assignments   []decisions.ExperimentEvalResult
	LastAssignee  string
	StartedAt     time.Time
	PriorDissents int
	EscDelta      int
	LastEscRung   int
}

type expClaimPayload struct {
	Registry     *decisions.ExperimentRegistry
	UnitKey      string
	SwarmID      string
	TaskName     string
	MemberName   string
	Now          time.Time
	Generation   uint64
	MemberEscRng int
}

type expFinalizePayload struct {
	Registry             *decisions.ExperimentRegistry
	Manager              *Manager
	UnitKey              string
	SwarmID              string
	TaskName             string
	MemberName           string
	Role                 string
	CostTier             string
	ModelID              string
	ConvID               string
	CurEnum              string
	CurLabel             string
	CurReq               string
	TaperCategory        string
	TaperGroup           string
	TaperNotes           string
	Outcome              string
	Mode                 string
	StartedAtFallback    time.Time
	Now                  time.Time
	TaperLastAccounted   lsclient.TokenUsage
	CompactBaseUsage     lsclient.TokenUsage
	CompactLastUsage     lsclient.TokenUsage
	Generation           uint64
	CostUSD              float64
	TotalTokens          int64
	InputTokens          int64
	CacheReadTokens      int64
	OutputTokens         int64
	PeakCtxTokens        int64
	CurGenDissents       int
	TaperDissents        int
	CompactDissents      int
	TaperEscalations     int
	MemberEscRung        int
	ErrorCount           int
	CompactModelRank     int
	CostValid            bool
	Accepted             bool
	AutoReclaim          bool
	HasTaper             bool
	HasCompact           bool
	CompactReported      bool
	IsRemote             bool
}

type expAsyncEvent struct {
	barrier  chan struct{}
	claim    *expClaimPayload
	finalize *expFinalizePayload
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
			ArmVector:    armVec,
			Assignments:  active,
			LastAssignee: p.MemberName,
			StartedAt:    p.Now,
			LastEscRung:  p.MemberEscRng,
		}
		tr.claims[p.UnitKey] = snap
		return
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
		id    string
		arm   string
		state string
		epoch int64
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
				id:    a.ExperimentID,
				arm:   a.Arm,
				state: exp.State,
				epoch: a.RuntimeEpoch,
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
				id:    a.ExperimentID,
				arm:   a.Arm,
				state: exp.State,
				epoch: a.RuntimeEpoch,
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

	for _, tgt := range targets {
		epoch := tgt.epoch
		if epoch <= 0 {
			epoch = curEpochNum
		}
		trial := decisions.ExperimentTrial{
			TrialID:         tgt.id + ":" + p.SwarmID + ":" + p.TaskName,
			ExperimentID:    tgt.id,
			Arm:             tgt.arm,
			Mode:            nonEmpty(p.Mode, tgt.state),
			SwarmID:         p.SwarmID,
			TaskName:        p.TaskName,
			MemberName:      p.MemberName,
			Role:            p.Role,
			CostTier:        p.CostTier,
			ModelID:         p.ModelID,
			RuntimeEpoch:    epoch,
			ArmVector:       maps.Clone(armVector),
			Accepted:        p.Accepted,
			Gen1Accepted:    gen1Accepted,
			CostUSD:         p.CostUSD,
			CostValid:       p.CostValid,
			DurationMs:      durationMs,
			TotalTokens:     p.TotalTokens,
			InputTokens:     p.InputTokens,
			CacheReadTokens: p.CacheReadTokens,
			OutputTokens:    p.OutputTokens,
			PeakCtxTokens:   p.PeakCtxTokens,
			DissentCount:    dissentCount,
			ReworkCount:     reworkCount,
			EscalationCount: escalationCount,
			ErrorCount:      p.ErrorCount,
			StartedAtNs:     startedNs,
			CompletedAtNs:   completedNs,
			CreatedAtNs:     completedNs,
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
	var memberName string
	var escRung int
	if mem != nil {
		memberName = mem.Name
		escRung = mem.EscalationRung
	}
	tr.enqueue(expAsyncEvent{
		kind: expEvClaim,
		claim: &expClaimPayload{
			Registry:     reg,
			UnitKey:      swarmID + ":" + rec.Name,
			SwarmID:      swarmID,
			TaskName:     rec.Name,
			MemberName:   memberName,
			Now:          now,
			Generation:   rec.Generation,
			MemberEscRng: escRung,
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
	memberName := nonEmpty(priorAssignee, rec.Assignee)
	mem := ls.aggregate.Member(memberName)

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
		Registry:          reg,
		Manager:           m,
		UnitKey:           swarmID + ":" + rec.Name,
		SwarmID:           swarmID,
		TaskName:          rec.Name,
		MemberName:        memberName,
		Role:              role,
		CostTier:          costTier,
		ModelID:           modelID,
		ConvID:            convID,
		CurEnum:           curEnum,
		CurLabel:          curLabel,
		CurReq:            curReq,
		Outcome:           normOutcome,
		StartedAtFallback: startedFallback,
		Now:               now,
		Generation:        rec.Generation,
		CurGenDissents:    curGenDissents,
		MemberEscRung:     memberEscRung,
		Accepted:          normOutcome == "accept",
		AutoReclaim:       autoReclaim,
		IsRemote:          isRemote,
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
