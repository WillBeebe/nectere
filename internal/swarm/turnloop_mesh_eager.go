package swarm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

const defaultEagerCycleTimeout = 10 * time.Second

// MeshEagerOption configures eager Turn-1 mesh TurnLoop integration.
type MeshEagerOption func(*meshEagerConfig)

type meshEagerConfig struct {
	MaxTurn1Fanout       int
	MaxActiveHedges      int
	SpeculativeHedges    bool
	SpaceMaking          bool
	RetireEvictedWorkers bool
	QuotaTightFn         func() bool
}

func defaultMeshEagerConfig() meshEagerConfig {
	return meshEagerConfig{
		MaxTurn1Fanout:       defaultTurn1MaxFanout,
		MaxActiveHedges:      defaultMaxActiveHedges,
		SpeculativeHedges:    true,
		SpaceMaking:          true,
		RetireEvictedWorkers: true,
	}
}

// WithMeshMaxTurn1Fanout caps Turn-1 slots filled per cycle (default 16).
func WithMeshMaxTurn1Fanout(n int) MeshEagerOption {
	return func(c *meshEagerConfig) {
		if n > 0 {
			c.MaxTurn1Fanout = n
		}
	}
}

// WithMeshMaxActiveHedges caps concurrent open speculative hedges (default 4).
func WithMeshMaxActiveHedges(n int) MeshEagerOption {
	return func(c *meshEagerConfig) {
		if n > 0 {
			c.MaxActiveHedges = n
		}
	}
}

// WithMeshSpeculativeHedges enables or disables idle-surplus speculative speed-hedging.
func WithMeshSpeculativeHedges(enabled bool) MeshEagerOption {
	return func(c *meshEagerConfig) { c.SpeculativeHedges = enabled }
}

// WithMeshSpaceMaking enables or disables non-conflicting cross-swarm eviction under pressure.
func WithMeshSpaceMaking(enabled bool) MeshEagerOption {
	return func(c *meshEagerConfig) { c.SpaceMaking = enabled }
}

// WithMeshRetireEvictedWorkers controls whether idle workers whose tasks were evicted
// during space-making are retired immediately to free member slots.
func WithMeshRetireEvictedWorkers(enabled bool) MeshEagerOption {
	return func(c *meshEagerConfig) { c.RetireEvictedWorkers = enabled }
}

// WithMeshQuotaTightFn supplies an optional live quota pressure predicate suppressing
// speculative speed-hedging when token/compute quota is tight.
func WithMeshQuotaTightFn(fn func() bool) MeshEagerOption {
	return func(c *meshEagerConfig) { c.QuotaTightFn = fn }
}

// EagerMeshCycleResult summarizes one Turn-1 / TurnLoop eager mesh orchestration cycle.
type EagerMeshCycleResult struct {
	SwarmID         string                      `json:"swarm_id"`
	SkippedReentry  bool                        `json:"skipped_reentry,omitempty"`
	ConflictBlocked bool                        `json:"conflict_blocked,omitempty"`
	WinnerCleanup   *SpeculativeCleanupResult   `json:"winner_cleanup,omitempty"`
	SpaceMaker      *MultiSwarmSpaceMakerResult `json:"space_maker,omitempty"`
	Turn1           *MultiSwarmTurn1Plan        `json:"turn1,omitempty"`
	Hedges          *MultiSwarmHedgePlan        `json:"hedges,omitempty"`
}

// WrapMeshEagerTurnLoopConfig augments cfg with meshbalance-guided WorkforceArbitrator,
// cross-swarm DisjointPathEnvelope Authorizer, and eager Turn-1 + speculative-hedge
// OnDecision hooks without altering cfg.Evaluator when nil (preserving Service.Deliberative).
func WrapMeshEagerTurnLoopConfig(m *Manager, cfg TurnLoopConfig, opts ...MeshEagerOption) TurnLoopConfig {
	mCfg := defaultMeshEagerConfig()
	for _, o := range opts {
		if o != nil {
			o(&mCfg)
		}
	}

	baseArb := cfg.WorkforceArbitrator
	if baseArb == nil {
		baseArb = elastic.NewArbitrator(elastic.Config{})
	}
	cfg.WorkforceArbitrator = &meshEagerArbitrator{mgr: m, base: baseArb, cfg: mCfg}

	innerAuth := cfg.Authorizer
	cfg.Authorizer = &meshEagerAuthorizer{mgr: m, inner: innerAuth}

	innerOnDecision := cfg.OnDecision
	cfg.OnDecision = func(swarmID string, detail evidence.TurnDetail) {
		if innerOnDecision != nil {
			innerOnDecision(swarmID, detail)
		}
		if m == nil {
			return
		}
		m.settleAuthorizerDecisionActions(swarmID, detail)
		if m.closing.Load() {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), defaultEagerCycleTimeout)
		defer cancel()
		_, _ = m.runEagerMeshCycleWithConfig(ctx, swarmID, mCfg)
	}
	return cfg
}

// EnableMeshEagerTurnLoop attaches TurnLoop on m with eager Turn-1 mesh saturation,
// cross-swarm DisjointPathEnvelope enforcement, non-conflicting space-making, and
// automatic speculative speed-hedging wired.
func (m *Manager) EnableMeshEagerTurnLoop(ctx context.Context, cfg TurnLoopConfig, opts ...MeshEagerOption) (*TurnLoopController, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	wrapped := WrapMeshEagerTurnLoopConfig(m, cfg, opts...)
	ctrl, err := m.EnableTurnLoop(ctx, wrapped)
	if err != nil {
		return nil, err
	}
	return ctrl, nil
}

// RunEagerMeshCycle runs one deterministic pass of winner cleanup, conflict checking,
// non-conflicting space-making, Turn-1 mesh fanout, and speculative speed-hedging.
func (m *Manager) RunEagerMeshCycle(ctx context.Context, swarmID string, opts ...MeshEagerOption) (*EagerMeshCycleResult, error) {
	if m == nil || m.closing.Load() {
		return nil, nil
	}
	mCfg := defaultMeshEagerConfig()
	for _, o := range opts {
		if o != nil {
			o(&mCfg)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.pruneTerminalBoundAuthorizerEntries(ctx)
	return m.runEagerMeshCycleWithConfig(ctx, swarmID, mCfg)
}

func (m *Manager) runEagerMeshCycleWithConfig(ctx context.Context, swarmID string, cfg meshEagerConfig) (*EagerMeshCycleResult, error) {
	if m == nil || m.closing.Load() {
		return nil, nil
	}
	leaveCycle, ok := tryEnterMeshCycle(m, swarmID)
	if !ok {
		return &EagerMeshCycleResult{SwarmID: swarmID, SkippedReentry: true}, nil
	}
	defer leaveCycle()

	m.RefreshMeshEnvelopeIndex()

	coordConv, err := m.coordinatorConvIDForSwarm(swarmID)
	if err != nil {
		return nil, err
	}

	res := &EagerMeshCycleResult{SwarmID: swarmID}
	if winRes, wErr := m.CleanupSpeculativeLosers(ctx, swarmID, coordConv, "settled winner cleanup"); wErr == nil && winRes != nil &&
		(len(winRes.CancelledLosers) > 0 || len(winRes.RetiredWorkers) > 0) {
		res.WinnerCleanup = winRes
	}

	snap, readyTasks, _, err := m.snapshotReadyTasksForMesh(swarmID)
	if err != nil {
		return res, err
	}

	// Build unified incoming envelope for ready work in this swarm to check
	// non-conflicting space-making safety before shedding any in-flight slot.
	if len(readyTasks) > 0 {
		incomingEnv := m.combineReadyEnvelope(swarmID, snap, readyTasks)
		confRes, _ := m.CheckCrossSwarmPathConflict(ctx, swarmID, incomingEnv, "")

		nodes, _ := m.CollectMeshNodes(ctx)
		localFree, totalFree := countMatchingFreeSlotsForTasks(nodes, readyTasks)
		localNeed := countLocalOnlyTasks(readyTasks)
		shortfall := max(max(0, localNeed-localFree), max(0, len(readyTasks)-totalFree))
		if cfg.SpaceMaking && shortfall > 0 {
			smRes, _ := m.MakeSpaceForNonConflictingGraph(
				ctx, swarmID, incomingEnv, shortfall,
				WithRetireEvictedWorkers(cfg.RetireEvictedWorkers),
			)
			res.SpaceMaker = smRes
			if smRes != nil && smRes.Plan.IncomingConflict && confRes.Conflict {
				res.ConflictBlocked = true
			}
		} else if confRes.Conflict && allTasksConflict(ctx, m, swarmID, snap, readyTasks) {
			res.ConflictBlocked = true
		}
	}

	if turn1, tErr := m.DispatchTurn1EagerMesh(ctx, swarmID, coordConv, cfg.MaxTurn1Fanout); tErr == nil {
		res.Turn1 = turn1
	}

	quotaTight := cfg.QuotaTightFn != nil && cfg.QuotaTightFn()
	if cfg.SpeculativeHedges && !quotaTight {
		if hedgeRes, hErr := m.DispatchSpeculativeSpeedHedges(ctx, swarmID, coordConv, cfg.MaxActiveHedges, quotaTight); hErr == nil {
			res.Hedges = hedgeRes
		}
	}

	m.RefreshMeshEnvelopeIndex()
	return res, nil
}

func tryEnterMeshCycle(m *Manager, swarmID string) (func(), bool) {
	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	if st.activeCycles[swarmID] {
		st.mu.Unlock()
		return nil, false
	}
	st.activeCycles[swarmID] = true
	st.mu.Unlock()
	return func() {
		st.mu.Lock()
		delete(st.activeCycles, swarmID)
		st.mu.Unlock()
	}, true
}

func (m *Manager) combineReadyEnvelope(swarmID string, snap *SwarmSnapshot, ready []*TaskRecord) meshbalance.DisjointPathEnvelope {
	var owned, read []string
	allReadOnly := true
	for _, t := range ready {
		if t == nil {
			continue
		}
		if !t.ReadOnly {
			allReadOnly = false
		}
		owned = append(owned, t.OwnedPaths...)
		read = append(read, t.ReadPaths...)
	}
	repo := "default"
	if len(ready) > 0 {
		repo = m.taskRepoSlug(snap, ready[0])
	}
	return meshbalance.NormalizeEnvelope(meshbalance.DisjointPathEnvelope{
		SwarmID:    swarmID,
		Repo:       repo,
		OwnedPaths: owned,
		ReadPaths:  read,
		ReadOnly:   allReadOnly,
	})
}

func allTasksConflict(ctx context.Context, m *Manager, swarmID string, snap *SwarmSnapshot, ready []*TaskRecord) bool {
	if len(ready) == 0 {
		return false
	}
	for _, t := range ready {
		if t == nil {
			continue
		}
		env := m.envelopeForTask(swarmID, snap, t)
		conf, _ := m.CheckCrossSwarmPathConflict(ctx, swarmID, env, t.SpeculativeGroup)
		if !conf.Conflict {
			return false
		}
	}
	return true
}

func countMatchingFreeSlotsForTasks(nodes []MeshNodeDescriptor, ready []*TaskRecord) (localFree, totalFree int) {
	hasRemoteCapable := false
	for _, t := range ready {
		cons := extractTaskPlacementConstraints(t, DecisionWithScore{HeavyCompute: t != nil && t.HeavyCompute})
		if !cons.LocalOnly {
			hasRemoteCapable = true
			break
		}
	}
	for _, nd := range nodes {
		if !nd.State.Healthy || nd.State.FreeSlots <= 0 {
			continue
		}
		if nd.State.IsLocal {
			localFree += nd.State.FreeSlots
			totalFree += nd.State.FreeSlots
			continue
		}
		if hasRemoteCapable {
			totalFree += nd.State.FreeSlots
		}
	}
	return localFree, totalFree
}

func countLocalOnlyTasks(ready []*TaskRecord) int {
	n := 0
	for _, t := range ready {
		cons := extractTaskPlacementConstraints(t, DecisionWithScore{})
		if cons.LocalOnly {
			n++
		}
	}
	return n
}

type meshEagerArbitrator struct {
	mgr  *Manager
	base contract.WorkforceArbitrator
	cfg  meshEagerConfig
}

func (a *meshEagerArbitrator) PlanWorkforce(snap contract.DecisionSnapshot, policy contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	plan, err := a.base.PlanWorkforce(snap, policy)
	if err != nil || a.mgr == nil {
		return plan, err
	}
	if plan.DrainExcessCount > 0 || len(snap.Frontier.ReadyTasks) == 0 {
		return plan, nil
	}

	// Evaluate read-only mesh plan (ls.mu is already released before Evaluate/PlanWorkforce).
	t1Plan, pErr := a.mgr.PlanMultiSwarmTurn1(context.Background(), snap.SwarmID, a.cfg.MaxTurn1Fanout)
	if pErr != nil || t1Plan == nil {
		return plan, nil
	}

	localTasks := make(map[string]bool)
	blockedOrRemote := make(map[string]bool)
	for _, tn := range t1Plan.SkippedConflict {
		blockedOrRemote[tn] = true
	}
	for _, tn := range t1Plan.SkippedConstraint {
		blockedOrRemote[tn] = true
	}
	for _, assign := range t1Plan.Assignments {
		if assign.IsLocal {
			localTasks[assign.TaskName] = true
		} else {
			blockedOrRemote[assign.TaskName] = true
		}
	}

	if len(blockedOrRemote) == 0 {
		return plan, nil
	}

	// Defer local TurnLoop expansion whenever remote Comlink steering or
	// cross-swarm conflicts are active so OnDecision/DispatchTurn1EagerMesh
	// places remote heavy work before generic local expansion can hijack it.
	occupied := snap.Workforce.Active + max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	allowedLocal := 0
	if len(blockedOrRemote) == 0 {
		allowedLocal = len(localTasks)
	}
	if maxTarget := occupied + allowedLocal; plan.TargetActive > maxTarget {
		plan.TargetActive = maxTarget
	}
	if plan.SpawnMissingWorkers > allowedLocal {
		plan.SpawnMissingWorkers = allowedLocal
	}

	filtered := make([]contract.Action, 0, len(plan.Actions))
	for _, act := range plan.Actions {
		switch act.Kind {
		case contract.ActionAssignMember, contract.ActionWakeMember:
			if len(act.Params.AssignTaskNames) > 0 {
				kept := make([]string, 0, len(act.Params.AssignTaskNames))
				for _, tn := range act.Params.AssignTaskNames {
					if !blockedOrRemote[tn] {
						kept = append(kept, tn)
					}
				}
				if len(kept) == 0 && len(act.Params.ReviewTaskNames) == 0 {
					continue
				}
				act.Params.AssignTaskNames = kept
			}
			filtered = append(filtered, act)
		case contract.ActionExpand:
			if allowedLocal <= 0 {
				continue
			}
			if act.Params.SpawnBatchCount > allowedLocal {
				act.Params.SpawnBatchCount = allowedLocal
			}
			if act.Params.TargetSlots > occupied+allowedLocal {
				act.Params.TargetSlots = occupied + allowedLocal
			}
			if act.Params.DeltaSlots > allowedLocal {
				act.Params.DeltaSlots = allowedLocal
			}
			if act.Params.SpawnBatchCount <= 0 && act.Params.DeltaSlots <= 0 {
				continue
			}
			filtered = append(filtered, act)
		default:
			filtered = append(filtered, act)
		}
	}
	plan.Actions = filtered
	return plan, nil
}

func (a *meshEagerArbitrator) RankEligibleRequests(
	pool contract.PoolCapacitySnapshot,
	candidates []contract.AdmissionCandidate,
	policy contract.ContentionPolicy,
	nowBoot time.Duration,
) []contract.AdmissionCandidate {
	return a.base.RankEligibleRequests(pool, candidates, policy, nowBoot)
}

type meshEagerAuthorizer struct {
	mgr   *Manager
	inner turnloopruntime.ActionAuthorizer
}

func (a *meshEagerAuthorizer) AuthorizeAction(
	ctx context.Context,
	swarmID string,
	actorRole contract.MemberRole,
	snap contract.DecisionSnapshot,
	action contract.Action,
	live contract.LiveRevisionState,
) error {
	var reserved []pendingEnvTokenRef
	if a.mgr != nil && shouldCheckCrossSwarmEnvelope(action) {
		// Prune strictly OutboxStale bound entries off st.mu (ls.mu -> outbox.mu) so
		// stale-rebased decisions do not self-reject or wedge overlapping swarms;
		// OutboxStale rows are written strictly before dispatch/actuation (zero gap).
		pruneStaleBoundAuthorizerEntries(ctx, a.mgr)
		snapDigest, _ := snap.CanonicalDigest()
		var binding outboxActionBinding
		if action.ActionID != "" && snapDigest != "" && snap.SnapshotID != "" &&
			(strings.TrimSpace(action.Subject.TaskName) != "" || len(action.Params.AssignTaskNames) > 0) {
			binding = bindOutboxAction(ctx, a.mgr, swarmID, snap, snapDigest, action.ActionID)
		}
		refs, det, conflict := checkAndReserveLeafEnvelopeConflict(a.mgr, swarmID, snap, snapDigest, action, binding)
		if conflict {
			return fmt.Errorf("%w: cross-swarm envelope conflict (%s vs %s, reason=%s)", contract.ErrIncompatibleActions, det.PathA, det.PathB, det.Reason)
		}
		reserved = refs
	}
	if a.inner != nil {
		if err := a.inner.AuthorizeAction(ctx, swarmID, actorRole, snap, action, live); err != nil {
			releaseAuthorizerTokenRefs(a.mgr, reserved)
			return err
		}
	}
	return nil
}

func shouldCheckCrossSwarmEnvelope(action contract.Action) bool {
	if action.Subject.GroupID == "reviewers-main" || (len(action.Params.ReviewTaskNames) > 0 && action.Subject.TaskName == "" && len(action.Params.AssignTaskNames) == 0) {
		return false
	}
	switch action.Kind {
	case contract.ActionExpand, contract.ActionWakeMember, contract.ActionAssignMember:
		return true
	default:
		return false
	}
}

type pendingEnvTokenRef struct {
	key   string
	token uint64
}

type outboxActionBinding struct {
	decisionID string
	attempts   int
	bound      bool
	ambiguous  bool
}

func projectedDecisionID(raw string) string {
	id := evidence.SanitizeMetricLabel(raw)
	if id == evidence.OtherLabel && raw != evidence.OtherLabel {
		return evidence.OpaqueDecisionKey(raw)
	}
	return id
}

func matchesBoundDecisionID(cardDecisionID, boundDecisionID string) bool {
	if cardDecisionID == "" || boundDecisionID == "" {
		return false
	}
	return cardDecisionID == boundDecisionID || cardDecisionID == projectedDecisionID(boundDecisionID)
}

func detailMatchesBoundEntry(detail evidence.TurnDetail, pe pendingEnvelopeEntry) bool {
	return detail.SnapshotDigest != "" && pe.SnapshotDigest != "" &&
		detail.SnapshotDigest == pe.SnapshotDigest &&
		matchesBoundDecisionID(detail.Card.DecisionID, pe.DecisionID)
}

func bindOutboxAction(ctx context.Context, m *Manager, swarmID string, snap contract.DecisionSnapshot, snapDigest, actionID string) outboxActionBinding {
	if m == nil || actionID == "" || snapDigest == "" || snap.SnapshotID == "" {
		return outboxActionBinding{}
	}
	tl := m.TurnLoop()
	if tl == nil || tl.closed.Load() || tl.svc == nil {
		return outboxActionBinding{}
	}
	outbox := tl.svc.Outbox()
	if outbox == nil {
		return outboxActionBinding{}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	decs, err := outbox.LoadIncompleteDecisions(ctx, swarmID)
	if err != nil {
		return outboxActionBinding{ambiguous: true}
	}
	var matched outboxActionBinding
	bindableCount, nonTermCount := 0, 0
	for _, d := range decs {
		if d.SwarmID != swarmID || d.SnapshotDigest != snapDigest || d.SnapshotID != snap.SnapshotID || d.TriggerEventID != snap.TriggerEventID {
			continue
		}
		recs, rErr := outbox.LoadOutboxActions(ctx, d.DecisionID)
		if rErr != nil {
			return outboxActionBinding{ambiguous: true}
		}
		for _, rec := range recs {
			if rec.SwarmID == swarmID && rec.ActionID == actionID && !rec.Status.IsTerminal() {
				nonTermCount++
				if rec.Status == turnloopruntime.OutboxPending || rec.Status == turnloopruntime.OutboxDispatched {
					matched = outboxActionBinding{decisionID: d.DecisionID, attempts: rec.Attempts, bound: true}
					bindableCount++
				}
			}
		}
	}
	if bindableCount == 1 && nonTermCount == 1 {
		return matched
	}
	if nonTermCount > 0 {
		return outboxActionBinding{ambiguous: true}
	}
	return outboxActionBinding{}
}

func sameAuthorizerAttempt(pe pendingEnvelopeEntry, actionID, snapDigest string, binding outboxActionBinding) bool {
	if !pe.FromAuthorizer || actionID == "" || pe.ActionID != actionID || pe.OutboxAmbig || binding.ambiguous {
		return false
	}
	return pe.SnapshotDigest == snapDigest && pe.DecisionID == binding.decisionID
}

// checkAndReserveLeafEnvelopeConflict inspects ONLY the leaf-locked swarmEnvelopes and
// pendingEnvs maps inside multiSwarmSchedulerState (safe while TurnLoopController holds ls.mu).
// It fails closed on unindexed explicit targets, rejects overlaps with active/pending
// envelopes, and atomically installs pending reservations for non-conflicting explicit
// unclaimed targets before returning.
func checkAndReserveLeafEnvelopeConflict(m *Manager, swarmID string, snap contract.DecisionSnapshot, snapDigest string, action contract.Action, binding outboxActionBinding) ([]pendingEnvTokenRef, meshbalance.ConflictDetail, bool) {
	explicitSet := make(map[string]struct{})
	if tn := strings.TrimSpace(action.Subject.TaskName); tn != "" {
		explicitSet[tn] = struct{}{}
	}
	for _, tn := range action.Params.AssignTaskNames {
		if trimmed := strings.TrimSpace(tn); trimmed != "" {
			explicitSet[trimmed] = struct{}{}
		}
	}
	explicitNames := slices.Sorted(maps.Keys(explicitSet))

	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	defer st.mu.Unlock()

	targetEntries := st.swarmEnvelopes[swarmID]
	targetByName := make(map[string]cachedEnvelopeEntry, len(targetEntries))
	for _, e := range targetEntries {
		targetByName[e.TaskName] = e
	}

	var candidates []cachedEnvelopeEntry
	if len(explicitNames) > 0 {
		for _, tn := range explicitNames {
			e, ok := targetByName[tn]
			if !ok {
				return nil, meshbalance.ConflictDetail{Conflict: true, PathA: tn, Reason: "unindexed_explicit_target"}, true
			}
			candidates = append(candidates, e)
		}
	} else {
		for _, e := range targetEntries {
			if !e.Active {
				candidates = append(candidates, e)
			}
		}
	}

	otherActive := make([]cachedEnvelopeEntry, 0)
	for sid, entries := range st.swarmEnvelopes {
		if sid == swarmID {
			continue
		}
		for _, e := range entries {
			if e.Active {
				otherActive = append(otherActive, e)
			}
		}
	}
	if len(explicitNames) == 0 && len(candidates) == 0 {
		if len(targetEntries) == 0 && (action.Params.SpawnBatchCount > 0 || action.Params.DeltaSlots > 0) && (len(otherActive) > 0 || len(st.pendingEnvs) > 0) {
			return nil, meshbalance.ConflictDetail{Conflict: true, PathA: swarmID, Reason: "unindexed_swarm_target"}, true
		}
		return nil, meshbalance.ConflictDetail{}, false
	}

	var firstHit meshbalance.ConflictDetail
	conflictCount := 0
	for _, c := range candidates {
		hit := false
		for _, o := range otherActive {
			if overlap, det := meshbalance.EnvelopesConflict(c.Envelope, o.Envelope); overlap {
				hit = true
				if firstHit.PathA == "" {
					firstHit = det
				}
				break
			}
		}
		if !hit {
			for _, pe := range st.pendingEnvs {
				p := pe.Entry
				if p.SwarmID == swarmID && p.TaskName == c.TaskName {
					if c.Active || sameAuthorizerAttempt(pe, action.ActionID, snapDigest, binding) {
						continue
					}
					hit = true
					if firstHit.PathA == "" {
						firstHit = meshbalance.ConflictDetail{Conflict: true, PathA: c.TaskName, Reason: "pending_dispatch_exists"}
					}
					break
				}
				if p.SwarmID == swarmID && c.SpeculativeGroup != "" && p.SpeculativeGroup == c.SpeculativeGroup {
					continue
				}
				if overlap, det := meshbalance.EnvelopesConflict(c.Envelope, p.Envelope); overlap {
					hit = true
					if firstHit.PathA == "" {
						firstHit = det
					}
					break
				}
			}
		}
		if hit {
			conflictCount++
		}
	}
	if (len(explicitNames) > 0 && conflictCount > 0) || (len(explicitNames) == 0 && conflictCount == len(candidates)) {
		return nil, firstHit, true
	}

	if len(explicitNames) == 0 {
		return nil, meshbalance.ConflictDetail{}, false
	}
	var refs []pendingEnvTokenRef
	for _, c := range candidates {
		if c.Active {
			continue
		}
		key := pendingEnvKey(swarmID, c.TaskName)
		if cur, exists := st.pendingEnvs[key]; exists && sameAuthorizerAttempt(cur, action.ActionID, snapDigest, binding) {
			// Already reserved by an earlier call for this attempt; never include reused
			// tokens in this attempt's rollback slice.
			continue
		}
		st.nextPendingToken++
		tok := st.nextPendingToken
		st.pendingEnvs[key] = pendingEnvelopeEntry{
			Token: tok, ActionID: action.ActionID, SnapshotID: snap.SnapshotID, TriggerEventID: snap.TriggerEventID,
			SnapshotDigest: snapDigest, DecisionID: binding.decisionID, OutboxAttempts: binding.attempts,
			OutboxBound: binding.bound, OutboxAmbig: binding.ambiguous, FromAuthorizer: true,
			Entry: cachedEnvelopeEntry{SwarmID: swarmID, TaskName: c.TaskName, SpeculativeGroup: c.SpeculativeGroup, Active: true, Envelope: c.Envelope},
		}
		refs = append(refs, pendingEnvTokenRef{key: key, token: tok})
	}
	return refs, meshbalance.ConflictDetail{}, false
}

func releaseAuthorizerTokenRefs(m *Manager, refs []pendingEnvTokenRef) {
	if m == nil || len(refs) == 0 {
		return
	}
	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	for _, ref := range refs {
		if cur, ok := st.pendingEnvs[ref.key]; ok && cur.Token == ref.token {
			delete(st.pendingEnvs, ref.key)
		}
	}
	st.mu.Unlock()
}

// ReleaseMeshActionEnvelopes releases any pending authorizer reservations created
// for actionID (or all authorizer reservations for swarmID when actionID is empty).
func (m *Manager) ReleaseMeshActionEnvelopes(swarmID, actionID string) {
	if m == nil {
		return
	}
	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	for k, pe := range st.pendingEnvs {
		if pe.FromAuthorizer && pe.Entry.SwarmID == swarmID && (actionID == "" || pe.ActionID == actionID) {
			delete(st.pendingEnvs, k)
		}
	}
	st.mu.Unlock()
}

func isTerminalActionApplyStatus(st contract.ActionApplyStatus) bool {
	switch st {
	case contract.ApplyApplied, contract.ApplyRejected, contract.ApplyStale, contract.ApplyUnknown,
		"failed", "cancelled", "canceled", "completed":
		return true
	}
	return false
}

// settleAuthorizerDecisionActions refreshes swarmEnvelopes so active/terminal tasks
// hand off via swapEnvelopeIndexLocked, and releases named authorizer reservations
// only when the observed reservation token matches an explicit terminal outcome for
// the same decision/attempt (via detail.Actions, or for any uniquely bound non-ambiguous
// TurnLoop outbox decision that reached a terminal outbox status, unless detail matches
// that exact bound decision and already carries its raw ActionID). Explicit pending/empty
// or ambiguous entries are never overwritten, and named reservations are never deleted on
// SnapshotDigest alone.
func (m *Manager) settleAuthorizerDecisionActions(swarmID string, detail evidence.TurnDetail) {
	if m == nil {
		return
	}
	seenInDetail := make(map[string]bool, len(detail.Actions))
	blockedInDetail := make(map[string]bool)
	actionStatus := make(map[string]contract.ActionApplyStatus, len(detail.Actions))
	hasNonTerminal, hasUnnamedTerminal := false, false
	for _, av := range detail.Actions {
		isTerm := av.Status != "" && isTerminalActionApplyStatus(av.Status)
		if !isTerm {
			hasNonTerminal = true
		} else if av.ActionID == "" {
			hasUnnamedTerminal = true
		}
		if av.ActionID == "" {
			continue
		}
		seenInDetail[av.ActionID] = true
		if !isTerm {
			blockedInDetail[av.ActionID] = true
			continue
		}
		if prev, ok := actionStatus[av.ActionID]; ok && prev != av.Status {
			blockedInDetail[av.ActionID] = true
			continue
		}
		actionStatus[av.ActionID] = av.Status
	}

	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	observed := make(map[string]pendingEnvelopeEntry)
	var otherBound map[string]pendingEnvelopeEntry
	for k, pe := range st.pendingEnvs {
		if !pe.FromAuthorizer {
			continue
		}
		if pe.Entry.SwarmID == swarmID {
			observed[k] = pe
		} else if pe.ActionID != "" && pe.OutboxBound && !pe.OutboxAmbig {
			if otherBound == nil {
				otherBound = make(map[string]pendingEnvelopeEntry)
			}
			otherBound[k] = pe
		}
	}
	beforeUpdateHook := st.beforeSettleEnvelopeUpdate
	st.mu.Unlock()

	ctx := context.Background()
	outboxSettled := collectTerminalBoundTokens(ctx, m, observed, func(_ string, obs pendingEnvelopeEntry) bool {
		return detailMatchesBoundEntry(detail, obs) && seenInDetail[obs.ActionID]
	}, nil)
	otherSettled := collectTerminalBoundTokens(ctx, m, otherBound, nil, nil)

	// If an unbound reservation receives a detail carrying a DecisionID that already exists
	// in the TurnLoop outbox for swarmID, it belongs to a historical/unrelated committed
	// decision (since Service always commits decisions before AuthorizeAction).
	var foreignOutboxCard bool
	if detail.Card.DecisionID != "" {
		needForeignCheck := false
		for _, obs := range observed {
			if obs.ActionID != "" && !obs.OutboxBound && !obs.OutboxAmbig && !blockedInDetail[obs.ActionID] {
				if stVal, ok := actionStatus[obs.ActionID]; ok && isTerminalActionApplyStatus(stVal) {
					needForeignCheck = true
					break
				}
			}
		}
		if needForeignCheck {
			foreignOutboxCard = outboxContainsDecisionID(m, swarmID, detail.Card.DecisionID)
		}
	}

	if beforeUpdateHook != nil {
		beforeUpdateHook(swarmID)
	}

	m.updateEnvelopeIndex(func(st *multiSwarmSchedulerState) {
		deleteMatchingAuthorizerTokensLocked(st, otherSettled)
		for k, pe := range st.pendingEnvs {
			if !pe.FromAuthorizer || pe.Entry.SwarmID != swarmID {
				continue
			}
			obs, ok := observed[k]
			if !ok || pe.Token != obs.Token {
				continue
			}
			if pe.ActionID != "" {
				if pe.OutboxAmbig {
					continue
				}
				if pe.OutboxBound {
					matchesDetail := detailMatchesBoundEntry(detail, pe)
					if matchesDetail && blockedInDetail[pe.ActionID] {
						continue
					}
					if matchesDetail {
						if stVal, ok := actionStatus[pe.ActionID]; ok && isTerminalActionApplyStatus(stVal) {
							delete(st.pendingEnvs, k)
							continue
						}
					}
					if tok, ok := outboxSettled[k]; ok && pe.Token == tok {
						delete(st.pendingEnvs, k)
					}
					continue
				}
				if blockedInDetail[pe.ActionID] {
					continue
				}
				if stVal, ok := actionStatus[pe.ActionID]; ok && isTerminalActionApplyStatus(stVal) {
					if foreignOutboxCard {
						continue
					}
					if detail.SnapshotDigest != "" && pe.SnapshotDigest != "" && detail.SnapshotDigest != pe.SnapshotDigest {
						continue
					}
					delete(st.pendingEnvs, k)
				}
				continue
			}
			if detail.SnapshotDigest != "" && pe.SnapshotDigest == detail.SnapshotDigest && hasUnnamedTerminal && !hasNonTerminal && !pe.OutboxAmbig {
				delete(st.pendingEnvs, k)
			}
		}
	})
}

func outboxContainsDecisionID(m *Manager, swarmID, cardDecisionID string) bool {
	if m == nil || cardDecisionID == "" {
		return false
	}
	tl := m.TurnLoop()
	if tl == nil || tl.closed.Load() || tl.svc == nil {
		return false
	}
	outbox := tl.svc.Outbox()
	if outbox == nil {
		return false
	}
	ctx := context.Background()
	if dec, ok, err := outbox.LoadDecision(ctx, cardDecisionID); err == nil && ok && dec.SwarmID == swarmID {
		return true
	} else if err != nil {
		return true // fail closed on storage error
	}
	decs, err := outbox.LoadAllDecisions(ctx)
	if err != nil {
		return true // fail closed on storage error
	}
	for _, d := range decs {
		if d.SwarmID == swarmID && matchesBoundDecisionID(cardDecisionID, d.DecisionID) {
			return true
		}
	}
	return false
}

func resolveBoundOutboxStatus(ctx context.Context, m *Manager, swarmID string, obs pendingEnvelopeEntry) (turnloopruntime.OutboxActionStatus, bool) {
	if m == nil || !obs.OutboxBound || obs.OutboxAmbig || obs.DecisionID == "" || obs.ActionID == "" || obs.SnapshotDigest == "" {
		return "", false
	}
	tl := m.TurnLoop()
	if tl == nil || tl.closed.Load() || tl.svc == nil {
		return "", false
	}
	outbox := tl.svc.Outbox()
	if outbox == nil {
		return "", false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	dec, ok, err := outbox.LoadDecision(ctx, obs.DecisionID)
	if err != nil || !ok {
		return "", false
	}
	if dec.SwarmID != swarmID || dec.SnapshotDigest != obs.SnapshotDigest || dec.SnapshotID != obs.SnapshotID || dec.TriggerEventID != obs.TriggerEventID {
		return "", false
	}
	recs, err := outbox.LoadOutboxActions(ctx, obs.DecisionID)
	if err != nil {
		return "", false
	}
	var matched *turnloopruntime.OutboxActionRecord
	for i := range recs {
		rec := &recs[i]
		if rec.SwarmID == swarmID && rec.ActionID == obs.ActionID {
			if matched != nil {
				return "", false // ambiguous duplicate rows
			}
			matched = rec
		}
	}
	if matched == nil || matched.Attempts < obs.OutboxAttempts || !matched.Status.IsTerminal() {
		return "", false
	}
	if matched.Result != nil && matched.Result.Status != "" && !isTerminalActionApplyStatus(matched.Result.Status) {
		return "", false
	}
	if matched.Status == turnloopruntime.OutboxStale && matched.Result != nil && matched.Result.Status != "" && matched.Result.Status != contract.ApplyStale {
		return "", false
	}
	return matched.Status, true
}

func snapshotBoundAuthorizerEntries(m *Manager) map[string]pendingEnvelopeEntry {
	if m == nil {
		return nil
	}
	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.pendingEnvs) == 0 {
		return nil
	}
	var out map[string]pendingEnvelopeEntry
	for k, pe := range st.pendingEnvs {
		if pe.FromAuthorizer && pe.ActionID != "" && pe.OutboxBound && !pe.OutboxAmbig {
			if out == nil {
				out = make(map[string]pendingEnvelopeEntry)
			}
			out[k] = pe
		}
	}
	return out
}

func collectTerminalBoundTokens(
	ctx context.Context,
	m *Manager,
	observed map[string]pendingEnvelopeEntry,
	skip func(string, pendingEnvelopeEntry) bool,
	acceptStatus func(turnloopruntime.OutboxActionStatus) bool,
) map[string]uint64 {
	if m == nil || len(observed) == 0 {
		return nil
	}
	var settled map[string]uint64
	for k, obs := range observed {
		if !obs.FromAuthorizer || obs.ActionID == "" || !obs.OutboxBound || obs.OutboxAmbig {
			continue
		}
		if skip != nil && skip(k, obs) {
			continue
		}
		status, ok := resolveBoundOutboxStatus(ctx, m, obs.Entry.SwarmID, obs)
		if !ok || (acceptStatus != nil && !acceptStatus(status)) {
			continue
		}
		if settled == nil {
			settled = make(map[string]uint64)
		}
		settled[k] = obs.Token
	}
	return settled
}

func deleteMatchingAuthorizerTokensLocked(st *multiSwarmSchedulerState, tokens map[string]uint64) {
	for k, tok := range tokens {
		if cur, ok := st.pendingEnvs[k]; ok && cur.FromAuthorizer && cur.Token == tok {
			delete(st.pendingEnvs, k)
		}
	}
}

func pruneStaleBoundAuthorizerEntries(ctx context.Context, m *Manager) {
	stale := collectTerminalBoundTokens(ctx, m, snapshotBoundAuthorizerEntries(m), nil, func(st turnloopruntime.OutboxActionStatus) bool {
		return st == turnloopruntime.OutboxStale
	})
	if len(stale) == 0 {
		return
	}
	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	deleteMatchingAuthorizerTokensLocked(st, stale)
	st.mu.Unlock()
}

func (m *Manager) pruneTerminalBoundAuthorizerEntries(ctx context.Context) {
	terminal := collectTerminalBoundTokens(ctx, m, snapshotBoundAuthorizerEntries(m), nil, nil)
	if len(terminal) == 0 {
		return
	}
	m.updateEnvelopeIndex(func(st *multiSwarmSchedulerState) {
		deleteMatchingAuthorizerTokensLocked(st, terminal)
	})
}

func (m *Manager) prepareMeshDispatch(ctx context.Context, swarmID, callerConvID string) (context.Context, string, error) {
	if m == nil {
		return ctx, "", errors.New("swarm manager unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if callerConvID == "" {
		var err error
		callerConvID, err = m.coordinatorConvIDForSwarm(swarmID)
		if err != nil {
			return ctx, "", err
		}
	}
	return ctx, callerConvID, nil
}

// ReserveMeshEnvelope atomically refreshes the live active snapshot, checks incoming, and
// reserves (swarmID, taskName) before claim.
func (m *Manager) ReserveMeshEnvelope(ctx context.Context, swarmID, taskName, specGroup string, incoming meshbalance.DisjointPathEnvelope) (uint64, CrossSwarmConflictResult, error) {
	return m.tryReserveMeshEnvelope(ctx, swarmID, taskName, specGroup, "", incoming)
}

func (m *Manager) tryReserveMeshEnvelope(ctx context.Context, swarmID, taskName, specGroup, skipSameTask string, incoming meshbalance.DisjointPathEnvelope) (uint64, CrossSwarmConflictResult, error) {
	if m == nil {
		return 0, CrossSwarmConflictResult{}, errors.New("swarm manager unavailable")
	}
	normIn := meshbalance.NormalizeEnvelope(incoming)
	if normIn.SwarmID == "" {
		normIn.SwarmID = swarmID
	}
	key := pendingEnvKey(swarmID, taskName)

	terminalBound := collectTerminalBoundTokens(ctx, m, snapshotBoundAuthorizerEntries(m), nil, nil)

	st := meshSchedulerStateForManager(m)
	st.indexMu.Lock()
	idx := m.buildMeshEnvelopeIndex()
	st.mu.Lock()
	swapEnvelopeIndexLocked(st, idx)
	deleteMatchingAuthorizerTokensLocked(st, terminalBound)

	activeEntries := make([]cachedEnvelopeEntry, 0, len(st.pendingEnvs)+8)
	for _, entries := range idx {
		for _, e := range entries {
			if !e.Active || (skipSameTask != "" && e.SwarmID == swarmID && e.TaskName == skipSameTask) {
				continue
			}
			activeEntries = append(activeEntries, e)
		}
	}
	var hits []CrossSwarmConflictHit
	if cur, exists := st.pendingEnvs[key]; exists {
		hits = append(hits, CrossSwarmConflictHit{
			OtherSwarmID: cur.Entry.SwarmID,
			OtherTask:    cur.Entry.TaskName,
			Detail:       meshbalance.ConflictDetail{Conflict: true, Reason: "pending_dispatch_exists"},
		})
	}
	for k, pe := range st.pendingEnvs {
		if k == key || (skipSameTask != "" && pe.Entry.SwarmID == swarmID && pe.Entry.TaskName == skipSameTask) {
			continue
		}
		e := pe.Entry
		e.Active = true
		activeEntries = append(activeEntries, e)
	}
	hits = append(hits, checkEnvAgainstActive(swarmID, normIn, specGroup, activeEntries)...)
	if len(hits) > 0 {
		st.mu.Unlock()
		st.indexMu.Unlock()
		sortConflictHits(hits)
		return 0, CrossSwarmConflictResult{Conflict: true, Hits: hits}, nil
	}

	st.nextPendingToken++
	tok := st.nextPendingToken
	st.pendingEnvs[key] = pendingEnvelopeEntry{
		Token: tok,
		Entry: cachedEnvelopeEntry{
			SwarmID: swarmID, TaskName: taskName, SpeculativeGroup: specGroup, Active: true, Envelope: normIn,
		},
	}
	st.mu.Unlock()
	st.indexMu.Unlock()
	return tok, CrossSwarmConflictResult{}, nil
}

// ReleaseMeshEnvelope releases a pending dispatch envelope reservation when it matches
// a nonzero dispatch token (never removing authorizer reservations).
func (m *Manager) ReleaseMeshEnvelope(swarmID, taskName string, token uint64) {
	if m == nil || token == 0 {
		return
	}
	st := meshSchedulerStateForManager(m)
	key := pendingEnvKey(swarmID, taskName)
	st.mu.Lock()
	if cur, ok := st.pendingEnvs[key]; ok && !cur.FromAuthorizer && cur.Token == token {
		delete(st.pendingEnvs, key)
	}
	st.mu.Unlock()
}

// HandoffMeshEnvelope atomically refreshes swarmEnvelopes (allowing swapEnvelopeIndexLocked
// to hand off live active/terminal authorizer reservations) and clears a pending dispatch
// reservation only when it matches a nonzero dispatch token.
func (m *Manager) HandoffMeshEnvelope(swarmID, taskName string, token uint64) {
	if m == nil {
		return
	}
	key := pendingEnvKey(swarmID, taskName)
	m.updateEnvelopeIndex(func(st *multiSwarmSchedulerState) {
		if token == 0 {
			return
		}
		if cur, ok := st.pendingEnvs[key]; ok && !cur.FromAuthorizer && cur.Token == token {
			delete(st.pendingEnvs, key)
		}
	})
}

// DispatchTurn1EagerMesh plans and immediately claims/spawns Turn-1 assignments
// onto local and Comlink mesh workers for swarmID.
func (m *Manager) DispatchTurn1EagerMesh(ctx context.Context, swarmID, callerConvID string, maxTurn1Fanout int) (*MultiSwarmTurn1Plan, error) {
	var err error
	ctx, callerConvID, err = m.prepareMeshDispatch(ctx, swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if ctrl := m.TurnLoop(); ctrl != nil && !ctrl.closed.Load() {
		leave := ctrl.enterActuation(swarmID)
		defer leave()
	}

	plan, err := m.PlanMultiSwarmTurn1(ctx, swarmID, maxTurn1Fanout)
	if err != nil || plan == nil || len(plan.Assignments) == 0 {
		return plan, err
	}

	usedIdle := make(map[string]bool)
	seq := 1
	for i := range plan.Assignments {
		a := &plan.Assignments[i]
		resTok, conf, rErr := m.ReserveMeshEnvelope(ctx, swarmID, a.TaskName, a.SpeculativeGroup, a.Envelope)
		if rErr != nil || conf.Conflict {
			plan.SkippedConflict = append(plan.SkippedConflict, a.TaskName)
			continue
		}

		workerName, reused, err := m.ensureMeshWorkerForAssignment(ctx, swarmID, callerConvID, a, usedIdle, &seq)
		if err != nil {
			m.ReleaseMeshEnvelope(swarmID, a.TaskName, resTok)
			plan.SkippedCapacity = append(plan.SkippedCapacity, a.TaskName)
			continue
		}
		if _, claimErr := m.ClaimTask(ClaimTaskRequest{SwarmID: swarmID, CallerConvID: callerConvID, TaskName: a.TaskName, Assignee: workerName}); claimErr != nil {
			m.ReleaseMeshEnvelope(swarmID, a.TaskName, resTok)
			if !reused {
				_ = m.killWorkerIfIdle(ctx, swarmID, callerConvID, workerName)
			}
			plan.SkippedCapacity = append(plan.SkippedCapacity, a.TaskName)
			continue
		}
		m.HandoffMeshEnvelope(swarmID, a.TaskName, resTok)
		a.MemberName = workerName
		usedIdle[workerName] = true
	}

	if ctrl := m.TurnLoop(); ctrl != nil && !ctrl.closed.Load() {
		ctrl.bumpWorkforceRev(swarmID)
	}
	return plan, nil
}

func (m *Manager) nextFreeMemberName(swarmID, prefix string, maxScan int, seq *int) (string, error) {
	var name string
	if err := m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		for i := 0; maxScan <= 0 || i < maxScan; i++ {
			cand := fmt.Sprintf("%s%d", prefix, *seq)
			*seq = *seq + 1
			if ls.aggregate.Member(cand) == nil {
				name = cand
				return nil
			}
		}
		return fmt.Errorf("exhausted %s worker naming slots", prefix)
	}); err != nil {
		return "", err
	}
	return name, nil
}

func (m *Manager) ensureMeshWorkerForAssignment(
	ctx context.Context,
	swarmID, callerConvID string,
	a *MultiSwarmTurn1Assignment,
	usedIdle map[string]bool,
	seq *int,
) (string, bool, error) {
	if existing := m.findReusableIdleWorker(swarmID, a, usedIdle); existing != "" {
		return existing, true, nil
	}
	name, err := m.nextFreeMemberName(swarmID, "mesh-w-", 0, seq)
	if err != nil {
		return "", false, err
	}

	req := SpawnMemberRequest{
		SwarmID:        swarmID,
		CallerConvID:   callerConvID,
		Name:           name,
		Role:           RoleWorker,
		Agent:          a.RequiredAgent,
		HostKind:       a.HostKind,
		CapabilityTags: slices.Clone(a.CapabilityTags),
		Brief:          fmt.Sprintf("Eager Turn-1 mesh worker for task %q", a.TaskName),
		StartParked:    true,
	}
	if a.IsLocal {
		req.Transport = TransportLocal
		req.PlacementPolicy = PlacementPolicyLocalOnly
		req.Workspace = WorkspaceInherit
	} else {
		req.Transport = TransportComlink
		req.ComlinkPeer = a.ComlinkPeer
		req.PlacementPolicy = PlacementPolicyMeshOnly
	}
	mem, err := m.SpawnMember(ctx, req)
	if err != nil {
		return "", false, err
	}
	return mem.Name, false, nil
}

func (m *Manager) findReusableIdleWorker(swarmID string, a *MultiSwarmTurn1Assignment, used map[string]bool) string {
	var names []string
	if err := m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		tasks := ls.aggregate.Tasks()
		taskRec := tasks[a.TaskName]
		for name, mem := range ls.aggregate.Members() {
			if mem == nil || used[name] || !IsDispatchableWorkerRole(mem.Role) {
				continue
			}
			if mem.State != MemberStateWaiting || mem.HasLeasedTask || memberHasActiveTask(tasks, name) || mem.TaskPrefix != "" {
				continue
			}
			isLocalMem := mem.Transport != TransportComlink && strings.TrimSpace(mem.ComlinkPeer) == ""
			if a.IsLocal != isLocalMem {
				continue
			}
			if !a.IsLocal && a.ComlinkPeer != "" && strings.TrimSpace(mem.ComlinkPeer) != a.ComlinkPeer {
				continue
			}
			if a.HostKind != "" && NormalizeHostKind(mem.HostKind) != "" && NormalizeHostKind(mem.HostKind) != NormalizeHostKind(a.HostKind) {
				continue
			}
			if taskRec != nil && !memberMatchesTaskSpecialty(mem, taskRec) {
				continue
			}
			names = append(names, name)
		}
		return nil
	}); err != nil || len(names) == 0 {
		return ""
	}
	slices.Sort(names)
	return names[0]
}

// MultiSwarmHedgeSelection records one selected speculative backup arm.
type MultiSwarmHedgeSelection struct {
	PrimaryTask      string                               `json:"primary_task"`
	BackupTaskName   string                               `json:"backup_task_name,omitempty"`
	SpeculativeGroup string                               `json:"speculative_group"`
	AttemptID        string                               `json:"attempt_id"`
	NodeID           string                               `json:"node_id"`
	IsLocal          bool                                 `json:"is_local"`
	ComlinkPeer      string                               `json:"comlink_peer,omitempty"`
	MemberName       string                               `json:"member_name,omitempty"`
	Decision         meshbalance.SpeculativeHedgeDecision `json:"decision"`
}

// MultiSwarmHedgePlan captures Head 2 speculative speed-hedge recommendations
// and executed backup arm state.
type MultiSwarmHedgePlan struct {
	SwarmID             string                     `json:"swarm_id"`
	IdleMeshSlots       int                        `json:"idle_mesh_slots"`
	ReadyNonHedgedTasks int                        `json:"ready_non_hedged_tasks"`
	ActiveHedges        int                        `json:"active_hedges"`
	Selections          []MultiSwarmHedgeSelection `json:"selections,omitempty"`
	ModelInfo           MeshRuntimeStatusInfo      `json:"model_info"`
}

// PlanMultiSwarmSpeculativeHedges evaluates idle mesh surplus via meshbalance
// Head 2, difficulty.Predict, and the Fari 5 guard_speculative_hedge policy.
func (m *Manager) PlanMultiSwarmSpeculativeHedges(
	ctx context.Context,
	swarmID string,
	maxActiveHedges int,
	quotaTight bool,
) (*MultiSwarmHedgePlan, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if maxActiveHedges <= 0 {
		maxActiveHedges = defaultMaxActiveHedges
	}

	snap, _, allTasks, err := m.snapshotReadyTasksForMesh(swarmID)
	if err != nil {
		return nil, err
	}
	nodes, _ := m.CollectMeshNodes(ctx)
	var totalIdle, remoteIdle int
	var bestPeerHealth, bestPeerCap, bestRTT float64
	for _, nd := range nodes {
		if !nd.State.Healthy || nd.State.FreeSlots <= 0 {
			continue
		}
		totalIdle += nd.State.FreeSlots
		if !nd.State.IsLocal {
			remoteIdle += nd.State.FreeSlots
			if nd.State.CapacityNorm > bestPeerCap {
				bestPeerCap = nd.State.CapacityNorm
			}
			if nd.State.HealthScore > bestPeerHealth {
				bestPeerHealth = nd.State.HealthScore
			}
			if bestRTT == 0 || (nd.State.RTTMS > 0 && nd.State.RTTMS < bestRTT) {
				bestRTT = nd.State.RTTMS
			}
		}
	}

	groupActive := countActiveTasksBySpecGroup(allTasks)
	activeHedges := countDuplicateActiveHedgeArms(groupActive)
	activeEnvs := m.refreshAndCollectActiveEnvelopes()
	metrics := computeGraphTaskMetrics(allTasks)
	localBusy := clampUnit(m.localBusyRatio())

	var cands []meshbalance.SpeculativeHedgeInput
	candTaskByName := make(map[string]*TaskRecord)
	candConsByName := make(map[string]TaskPlacementConstraints)
	for _, name := range slices.Sorted(maps.Keys(allTasks)) {
		t := allTasks[name]
		if t == nil || (t.Status != TaskStatusUnclaimed && t.Status != TaskStatusActive) || !t.PlanRegistered {
			continue
		}
		if t.Status == TaskStatusUnclaimed && snap != nil && !taskDepsReadyInSnapshot(snap, t) {
			continue
		}
		if t.SpeculativeGroup != "" && groupActive[t.SpeculativeGroup] >= 2 {
			continue
		}
		env := m.envelopeForTask(swarmID, snap, t)
		blocked := false
		for _, h := range checkEnvAgainstActive(swarmID, env, t.SpeculativeGroup, activeEnvs) {
			if !(h.OtherSwarmID == swarmID && h.OtherTask == name) {
				blocked = true
				break
			}
		}
		if blocked {
			continue
		}
		gm := metrics[name]
		prof := evaluateTaskProfile(t, gm, PlacementPolicyAutoResource, localBusy, remoteIdle)
		candTaskByName[name] = t
		candConsByName[name] = extractTaskPlacementConstraints(t, prof)
		cands = append(cands, meshbalance.SpeculativeHedgeInput{
			TaskID:             name,
			DifficultyFeatures: prof.Assessment.Features,
			DifficultyResult:   &prof.DifficultyResult,
			RemoteFreeSlots:    remoteIdle,
			LocalBusyRatio:     localBusy,
			PeerHealthScore:    bestPeerHealth,
			PeerCapacityNorm:   bestPeerCap,
			PeerRTTMS:          bestRTT,
			DownstreamFanout:   gm.fanOut,
			ReworkRisk:         prof.ReworkRisk,
		})
	}

	plan := &MultiSwarmHedgePlan{
		SwarmID:             swarmID,
		IdleMeshSlots:       totalIdle,
		ReadyNonHedgedTasks: len(cands),
		ActiveHedges:        activeHedges,
		ModelInfo:           ActiveMeshRuntimeStatus(),
	}
	decisions := meshbalance.SelectSpeculativeHedges(totalIdle, activeHedges, maxActiveHedges, quotaTight, cands)
	if len(decisions) == 0 {
		return plan, nil
	}

	remSlots := make(map[string]int, len(nodes))
	for _, nd := range nodes {
		remSlots[nd.State.NodeID] = nd.State.FreeSlots
	}

	var selections []MultiSwarmHedgeSelection
	for _, dec := range decisions {
		t := candTaskByName[dec.TaskID]
		cons := candConsByName[dec.TaskID]
		specGroup := ""
		existingArms := 0
		if t != nil {
			specGroup = t.SpeculativeGroup
			existingArms = groupActive[specGroup]
		}
		if specGroup == "" {
			specGroup = "hedge-" + sanitizeName(dec.TaskID)
		}
		if existingArms == 0 {
			existingArms = 1
		}
		for arm := 0; arm < dec.ExtraArms; arm++ {
			targetNode, ok := pickHedgeTargetNode(nodes, remSlots, cons, "")
			if !ok {
				break
			}
			remSlots[targetNode.State.NodeID]--
			nextIdx := existingArms + arm + 1
			selections = append(selections, MultiSwarmHedgeSelection{
				PrimaryTask:      dec.TaskID,
				BackupTaskName:   sanitizeName(fmt.Sprintf("%s_hedge_%d", dec.TaskID, nextIdx)),
				SpeculativeGroup: specGroup,
				AttemptID:        fmt.Sprintf("attempt-%d", nextIdx),
				NodeID:           targetNode.State.NodeID,
				IsLocal:          targetNode.State.IsLocal,
				ComlinkPeer:      comlinkPeerForNode(targetNode.State.NodeID, targetNode.State.IsLocal),
				Decision:         dec,
			})
		}
	}
	plan.Selections = selections
	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	st.lastHedges[swarmID] = plan
	st.mu.Unlock()
	return plan, nil
}

func pickHedgeTargetNode(nodes []MeshNodeDescriptor, remSlots map[string]int, cons TaskPlacementConstraints, preferNode string) (MeshNodeDescriptor, bool) {
	var best *MeshNodeDescriptor
	for i := range nodes {
		nd := &nodes[i]
		if !nd.State.Healthy || remSlots[nd.State.NodeID] <= 0 {
			continue
		}
		if cons.LocalOnly && !nd.State.IsLocal {
			continue
		}
		if cons.RequiredHostKind != "" && !nodeSupportsHostKind(*nd, cons.RequiredHostKind) {
			continue
		}
		if preferNode != "" && nd.State.NodeID == preferNode {
			return *nd, true
		}
		if best == nil {
			best = nd
			continue
		}
		if best.State.IsLocal != nd.State.IsLocal && !cons.LocalOnly {
			if !nd.State.IsLocal {
				best = nd
			}
			continue
		}
		if nd.State.CapacityNorm > best.State.CapacityNorm {
			best = nd
		}
	}
	if best == nil {
		return MeshNodeDescriptor{}, false
	}
	return *best, true
}

// DispatchSpeculativeSpeedHedges materializes backup hedge tasks in a shared
// SpeculativeGroup and launches them across surplus idle mesh slots.
func (m *Manager) DispatchSpeculativeSpeedHedges(
	ctx context.Context,
	swarmID, callerConvID string,
	maxActiveHedges int,
	quotaTight bool,
) (*MultiSwarmHedgePlan, error) {
	var err error
	ctx, callerConvID, err = m.prepareMeshDispatch(ctx, swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if ctrl := m.TurnLoop(); ctrl != nil && !ctrl.closed.Load() {
		leave := ctrl.enterActuation(swarmID)
		defer leave()
	}

	plan, err := m.PlanMultiSwarmSpeculativeHedges(ctx, swarmID, maxActiveHedges, quotaTight)
	if err != nil || plan == nil || len(plan.Selections) == 0 {
		return plan, err
	}

	ls, err := m.getLive(swarmID)
	if err != nil {
		return plan, err
	}
	now := time.Now().UTC()

	seq := 1
	for i := range plan.Selections {
		sel := &plan.Selections[i]
		if err := m.lockHydrated(ls); err != nil {
			return plan, err
		}
		primary := ls.aggregate.Task(sel.PrimaryTask)
		if primary == nil || IsTaskTerminalStatus(primary.Status) {
			ls.mu.Unlock()
			continue
		}
		backupName := sel.BackupTaskName
		for idx := 2; ls.aggregate.Task(backupName) != nil; idx++ {
			backupName = sanitizeName(fmt.Sprintf("%s_hedge_%d", sel.PrimaryTask, idx))
			sel.AttemptID = fmt.Sprintf("attempt-%d", idx)
		}
		sel.BackupTaskName = backupName
		heavy := primary.HeavyCompute
		hedgeEnv := m.envelopeForTask(swarmID, &SwarmSnapshot{WorkspaceURIs: ls.aggregate.WorkspaceURIs()}, primary)
		createReq := CreateTaskRequest{
			SwarmID:              swarmID,
			CallerConvID:         callerConvID,
			Name:                 backupName,
			Purpose:              fmt.Sprintf("%s [speculative speed-hedge %s on %s]", primary.Purpose, sel.AttemptID, sel.NodeID),
			AcceptanceCriteria:   primary.AcceptanceCriteria,
			ReproductionSHA256:   primary.ReproductionSHA256,
			AggregationSHA256:    primary.AggregationSHA256,
			CounterexampleSHA256: primary.CounterexampleSHA256,
			Scope:                primary.Scope,
			CostTier:             primary.CostTier,
			HeavyCompute:         &heavy,
			RequiredAgent:        primary.RequiredAgent,
			CapabilityTags:       slices.Clone(primary.CapabilityTags),
			OwnedPaths:           slices.Clone(primary.OwnedPaths),
			ReadPaths:            slices.Clone(primary.ReadPaths),
			ReadOnly:             primary.ReadOnly,
			Outputs:              slices.Clone(primary.Outputs),
			FailureOutputs:       slices.Clone(primary.FailureOutputs),
			DependsOn:            slices.Clone(primary.PendingDeps),
			ContextRefs:          slices.Clone(primary.ContextRefs),
			GateDependencies:     slices.Clone(primary.GateDeps),
			Witnesses:            slices.Clone(primary.RequiredWitnesses),
			DissentPolicy:        primary.DissentPolicy,
		}
		ls.mu.Unlock()

		resTok, conf, rErr := m.tryReserveMeshEnvelope(ctx, swarmID, backupName, sel.SpeculativeGroup, sel.PrimaryTask, hedgeEnv)
		if rErr != nil || conf.Conflict {
			continue
		}

		if _, cErr := m.CreateTasksBatch(swarmID, callerConvID, []CreateTaskRequest{createReq}); cErr != nil {
			m.ReleaseMeshEnvelope(swarmID, backupName, resTok)
			continue
		}

		if lErr := m.lockHydrated(ls); lErr == nil {
			tasks := ls.aggregate.Tasks()
			if p := tasks[sel.PrimaryTask]; p != nil {
				if p.SpeculativeGroup == "" {
					p.SpeculativeGroup = sel.SpeculativeGroup
				}
				if p.SpeculativeAttemptID == "" {
					p.SpeculativeAttemptID = "attempt-1"
				}
				p.UpdatedAt = now
				ls.dirtySet.MarkTask(sel.PrimaryTask)
			}
			if b := tasks[backupName]; b != nil {
				b.SpeculativeGroup = sel.SpeculativeGroup
				b.SpeculativeAttemptID = sel.AttemptID
				b.UpdatedAt = now
				ls.dirtySet.MarkTask(backupName)
			}
			ls.aggregate.RestoreTasks(tasks, ls.aggregate.TaskOrder())
			ls.dirtySet.MarkMeta()
			_ = ls.flushDirtyLocked()
			ls.mu.Unlock()
		}

		workerName, wErr := m.spawnHedgeWorker(ctx, swarmID, callerConvID, sel, primary, &seq)
		if wErr != nil {
			m.ReleaseMeshEnvelope(swarmID, backupName, resTok)
			_, _ = m.CancelTask(CancelTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				TaskName:     backupName,
				Reason:       fmt.Sprintf("speculative hedge worker spawn failed: %v", wErr),
			})
			continue
		}
		if _, claimErr := m.ClaimTask(ClaimTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskName:     backupName,
			Assignee:     workerName,
		}); claimErr != nil {
			m.ReleaseMeshEnvelope(swarmID, backupName, resTok)
			_, _ = m.CancelTask(CancelTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				TaskName:     backupName,
				Reason:       fmt.Sprintf("speculative hedge claim failed: %v", claimErr),
			})
			_ = m.killWorkerIfIdle(ctx, swarmID, callerConvID, workerName)
			continue
		}
		m.HandoffMeshEnvelope(swarmID, backupName, resTok)
		sel.MemberName = workerName
	}

	if ctrl := m.TurnLoop(); ctrl != nil && !ctrl.closed.Load() {
		ctrl.bumpWorkforceRev(swarmID)
	}
	return plan, nil
}

func (m *Manager) spawnHedgeWorker(
	ctx context.Context,
	swarmID, callerConvID string,
	sel *MultiSwarmHedgeSelection,
	primary *TaskRecord,
	seq *int,
) (string, error) {
	name, err := m.nextFreeMemberName(swarmID, "hedge-w-", maxHedgeWorktreeSearchSlot, seq)
	if err != nil {
		return "", err
	}

	req := SpawnMemberRequest{
		SwarmID:        swarmID,
		CallerConvID:   callerConvID,
		Name:           name,
		Role:           RoleWorker,
		Agent:          primary.RequiredAgent,
		CapabilityTags: slices.Clone(primary.CapabilityTags),
		Brief:          fmt.Sprintf("Speculative speed-hedge %s for %q", sel.AttemptID, sel.PrimaryTask),
		StartParked:    true,
	}
	if sel.IsLocal {
		req.Transport = TransportLocal
		req.PlacementPolicy = PlacementPolicyLocalOnly
		req.Workspace = WorkspaceInherit
		if !primary.ReadOnly {
			req.Workspace = WorkspaceWorktree
		}
	} else {
		req.Transport = TransportComlink
		req.ComlinkPeer = sel.ComlinkPeer
		req.PlacementPolicy = PlacementPolicyMeshOnly
	}
	mem, err := m.SpawnMember(ctx, req)
	if err != nil {
		return "", err
	}
	return mem.Name, nil
}

// SpeculativeCleanupResult records speculative winner preservation and cancelled
// duplicate losing hedges.
type SpeculativeCleanupResult struct {
	SwarmID         string   `json:"swarm_id"`
	WinnerTasks     []string `json:"winner_tasks,omitempty"`
	CancelledLosers []string `json:"cancelled_losers,omitempty"`
	RetiredWorkers  []string `json:"retired_workers,omitempty"`
}

// ResolveSpeculativeWinner settles winnerTaskName (calling ResolveTaskWithCleanup
// if it is in reported/reviewed status) and cancels all remaining non-terminal
// losing attempts in its SpeculativeGroup without aborting the accepted winner.
func (m *Manager) ResolveSpeculativeWinner(
	ctx context.Context,
	swarmID, callerConvID, winnerTaskName, reason string,
) (*SpeculativeCleanupResult, error) {
	var err error
	ctx, callerConvID, err = m.prepareMeshDispatch(ctx, swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if reason == "" {
		reason = fmt.Sprintf("speculative winner %q settled", winnerTaskName)
	}
	if ctrl := m.TurnLoop(); ctrl != nil && !ctrl.closed.Load() {
		leave := ctrl.enterActuation(swarmID)
		defer leave()
	}

	var status, specGroup string
	if err := m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		rec := ls.aggregate.Task(winnerTaskName)
		if rec == nil {
			return fmt.Errorf("task %q not found", winnerTaskName)
		}
		status, specGroup = rec.Status, rec.SpeculativeGroup
		return nil
	}); err != nil {
		return nil, err
	}

	res := &SpeculativeCleanupResult{SwarmID: swarmID, WinnerTasks: []string{winnerTaskName}}
	switch status {
	case TaskStatusReviewed, TaskStatusReported:
		_, actions, rErr := m.ResolveTaskWithCleanup(ResolveTaskRequest{
			SwarmID: swarmID, CallerConvID: callerConvID, TaskName: winnerTaskName, Outcome: "accept", Reason: reason,
		})
		if rErr != nil {
			return nil, rErr
		}
		for _, act := range actions {
			if act.LoserTask != "" && act.LoserTask != winnerTaskName {
				res.CancelledLosers = append(res.CancelledLosers, act.LoserTask)
			}
		}
	case TaskStatusAccepted:
		// Already accepted; re-verified below before cancelling any sibling.
	default:
		return nil, fmt.Errorf("cannot resolve speculative winner %q with status %q", winnerTaskName, status)
	}

	if err := m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		rec := ls.aggregate.Task(winnerTaskName)
		if rec == nil || rec.Status != TaskStatusAccepted {
			got := ""
			if rec != nil {
				got = rec.Status
			}
			return fmt.Errorf("speculative winner %q is not accepted (status=%q)", winnerTaskName, got)
		}
		specGroup = rec.SpeculativeGroup
		return nil
	}); err != nil {
		return nil, err
	}

	if specGroup != "" {
		extra, cErr := m.cancelRemainingGroupLosers(ctx, swarmID, callerConvID, specGroup, winnerTaskName, reason)
		if cErr != nil {
			return nil, cErr
		}
		for _, tn := range extra.CancelledLosers {
			if !slices.Contains(res.CancelledLosers, tn) {
				res.CancelledLosers = append(res.CancelledLosers, tn)
			}
		}
		res.RetiredWorkers = append(res.RetiredWorkers, extra.RetiredWorkers...)
	}
	m.RefreshMeshEnvelopeIndex()
	return res, nil
}

// CleanupSpeculativeLosers scans swarmID for any SpeculativeGroup that already
// has an accepted winner and cancels any remaining non-terminal losing hedges
// while preserving the accepted winner intact.
func (m *Manager) CleanupSpeculativeLosers(ctx context.Context, swarmID, callerConvID, reason string) (*SpeculativeCleanupResult, error) {
	var err error
	ctx, callerConvID, err = m.prepareMeshDispatch(ctx, swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if reason == "" {
		reason = "speculative loser cleanup after accepted winner"
	}

	winnerByGroup := make(map[string]string)
	if err := m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		tasks := ls.aggregate.Tasks()
		for _, name := range slices.Sorted(maps.Keys(tasks)) {
			t := tasks[name]
			if t != nil && t.SpeculativeGroup != "" && t.Status == TaskStatusAccepted {
				if _, ok := winnerByGroup[t.SpeculativeGroup]; !ok || t.SpeculativeWinner {
					winnerByGroup[t.SpeculativeGroup] = t.Name
				}
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	out := &SpeculativeCleanupResult{SwarmID: swarmID}
	if len(winnerByGroup) == 0 {
		return out, nil
	}
	for _, g := range slices.Sorted(maps.Keys(winnerByGroup)) {
		winner := winnerByGroup[g]
		out.WinnerTasks = append(out.WinnerTasks, winner)
		sub, cErr := m.cancelRemainingGroupLosers(ctx, swarmID, callerConvID, g, winner, reason)
		if cErr != nil {
			if errors.Is(cErr, errMeshCancelPreconditionFailed) {
				continue
			}
			return out, cErr
		}
		out.CancelledLosers = append(out.CancelledLosers, sub.CancelledLosers...)
		out.RetiredWorkers = append(out.RetiredWorkers, sub.RetiredWorkers...)
	}
	m.RefreshMeshEnvelopeIndex()
	return out, nil
}

func (m *Manager) cancelRemainingGroupLosers(ctx context.Context, swarmID, callerConvID, specGroup, winnerTaskName, reason string) (*SpeculativeCleanupResult, error) {
	type loserTarget struct {
		name string
		gen  uint64
	}
	var losers []loserTarget
	if err := m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		winner := ls.aggregate.Task(winnerTaskName)
		if winner == nil || winner.Status != TaskStatusAccepted || winner.SpeculativeGroup != specGroup {
			return fmt.Errorf("%w: speculative winner %q in group %q is not accepted", errMeshCancelPreconditionFailed, winnerTaskName, specGroup)
		}
		for _, t := range ls.aggregate.Tasks() {
			if t != nil && t.SpeculativeGroup == specGroup && t.Name != winnerTaskName && !IsTaskTerminalStatus(t.Status) && !t.SpeculativeWinner {
				losers = append(losers, loserTarget{name: t.Name, gen: t.Generation})
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	slices.SortFunc(losers, func(a, b loserTarget) int {
		if a.name < b.name {
			return -1
		}
		if a.name > b.name {
			return 1
		}
		return 0
	})
	out := &SpeculativeCleanupResult{SwarmID: swarmID}
	for _, loser := range losers {
		precond := meshCancelPrecondition{
			checkGeneration:       true,
			expectedGeneration:    loser.gen,
			checkSpecGroup:        true,
			expectedSpecGroup:     specGroup,
			requireAcceptedWinner: winnerTaskName,
		}
		retired, cErr := m.cancelAndReleaseMeshTaskConditional(ctx, swarmID, callerConvID, loser.name, reason, precond, func(assignee string) bool {
			return strings.HasPrefix(assignee, "hedge-")
		})
		if cErr == nil {
			out.CancelledLosers = append(out.CancelledLosers, loser.name)
			if retired != "" {
				out.RetiredWorkers = append(out.RetiredWorkers, retired)
			}
		}
	}
	return out, nil
}
