package collective

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	maxCachedBatchesPerSwarm    = 32
	maxCommittedRecordsPerSwarm = 256
	maxCachedPoliciesPerSwarm   = 4
	maxWakeOutcomesPerSwarm     = 64
)

// FrontierDelta describes incremental per-turn mutations to one swarm's ready,
// blocked, active, review, and split-candidate state. Applying a delta updates
// indexed counts in O(|delta|) without rescanning the full task graph.
type FrontierDelta struct {
	PlanHead             string                        `json:"plan_head,omitempty"`
	WorkforceRev         *uint64                       `json:"workforce_rev,omitempty"`
	DemandRev            *uint64                       `json:"demand_rev,omitempty"`
	PoolRev              *uint64                       `json:"pool_rev,omitempty"`
	CapabilityRev        *uint64                       `json:"capability_rev,omitempty"`
	QuotaRev             *uint64                       `json:"quota_rev,omitempty"`
	SerialFrontier       *bool                         `json:"serial_frontier,omitempty"`
	PendingLaunchesDelta int                           `json:"pending_launches_delta,omitempty"`
	SetPendingLaunches   *int                          `json:"set_pending_launches,omitempty"`
	UpsertReady          []contract.ReadyTaskView      `json:"upsert_ready,omitempty"`
	UpsertBlocked        []contract.BlockedTaskView    `json:"upsert_blocked,omitempty"`
	UpsertActive         []contract.ActiveLeaseView    `json:"upsert_active,omitempty"`
	RemoveTasks          []string                      `json:"remove_tasks,omitempty"`
	UpsertReviews        []contract.EligibleReviewView `json:"upsert_reviews,omitempty"`
	RemoveReviews        []string                      `json:"remove_reviews,omitempty"`
	UpsertSplits         []contract.SplitCandidateHint `json:"upsert_splits,omitempty"`
	RemoveSplits         []string                      `json:"remove_splits,omitempty"`
	RequireMonotonicRevs bool                          `json:"require_monotonic_revs,omitempty"`
}

// Validate checks structural invariants before a delta reaches the visibility
// boundary of FrontierIndex.
func (d FrontierDelta) Validate() error {
	if d.SetPendingLaunches != nil && *d.SetPendingLaunches < 0 {
		return fmt.Errorf("%w: set_pending_launches cannot be negative", contract.ErrInvalidSnapshot)
	}
	for i, rt := range d.UpsertReady {
		if strings.TrimSpace(rt.TaskName) == "" || rt.Generation == 0 {
			return fmt.Errorf("%w: upsert_ready[%d] requires task_name and generation >= 1", contract.ErrInvalidSnapshot, i)
		}
		if rt.RequiredRole != "" && !rt.RequiredRole.Valid() {
			return fmt.Errorf("%w: upsert_ready[%d] has invalid required_role %q", contract.ErrInvalidSnapshot, i, rt.RequiredRole)
		}
		if err := rt.Vector.Validate(); err != nil {
			return fmt.Errorf("upsert_ready[%d].vector: %w", i, err)
		}
	}
	for i, bt := range d.UpsertBlocked {
		if strings.TrimSpace(bt.TaskName) == "" {
			return fmt.Errorf("%w: upsert_blocked[%d] requires task_name", contract.ErrInvalidSnapshot, i)
		}
		if !bt.Blocker.Valid() || !bt.Reason.Valid() {
			return fmt.Errorf("%w: upsert_blocked[%d] has invalid blocker/reason", contract.ErrInvalidSnapshot, i)
		}
	}
	for i, al := range d.UpsertActive {
		if strings.TrimSpace(al.TaskName) == "" || al.Generation == 0 || strings.TrimSpace(al.MemberName) == "" {
			return fmt.Errorf("%w: upsert_active[%d] requires task_name, generation >= 1, and member_name", contract.ErrInvalidSnapshot, i)
		}
		if al.MemberRole != "" && !al.MemberRole.Valid() {
			return fmt.Errorf("%w: upsert_active[%d] has invalid member_role %q", contract.ErrInvalidSnapshot, i, al.MemberRole)
		}
	}
	for i, rv := range d.UpsertReviews {
		if strings.TrimSpace(rv.ReviewID) == "" || strings.TrimSpace(rv.TaskName) == "" || rv.Generation == 0 {
			return fmt.Errorf("%w: upsert_reviews[%d] requires review_id, task_name, and generation >= 1", contract.ErrInvalidSnapshot, i)
		}
		if err := rv.Vector.Validate(); err != nil {
			return fmt.Errorf("upsert_reviews[%d].vector: %w", i, err)
		}
	}
	for i, sp := range d.UpsertSplits {
		if strings.TrimSpace(sp.CandidateID) == "" {
			return fmt.Errorf("%w: upsert_splits[%d] requires candidate_id", contract.ErrInvalidSnapshot, i)
		}
	}
	return nil
}

// FrontierStats exposes O(1) incrementally maintained summary counts for one swarm.
type FrontierStats struct {
	SwarmID                string                       `json:"swarm_id"`
	IndexEpoch             uint64                       `json:"index_epoch"`
	ReadyCount             int                          `json:"ready_count"`
	DependencyUnlockCount  int                          `json:"dependency_unlock_count"`
	EligibleReviewCount    int                          `json:"eligible_review_count"`
	BlockedCount           int                          `json:"blocked_count"`
	ActiveLeaseCount       int                          `json:"active_lease_count"`
	SafeYieldLeaseCount    int                          `json:"safe_yield_lease_count"`
	SplitCandidateCount    int                          `json:"split_candidate_count"`
	OwnerConflictCount     int                          `json:"owner_conflict_count"`
	PendingLaunches        int                          `json:"pending_launches"`
	DesiredSlots           int                          `json:"desired_slots"`
	SerialFrontier         bool                         `json:"serial_frontier"`
	ReadyByRole            map[contract.MemberRole]int  `json:"ready_by_role,omitempty"`
	BlockerByKind          map[contract.BlockerKind]int `json:"blocker_by_kind,omitempty"`
	BlockerByReason        map[contract.ReasonCode]int  `json:"blocker_by_reason,omitempty"`
	CumulativeProgress     contract.ProgressDelta       `json:"cumulative_progress"`
	TurnsSinceProgress     int                          `json:"turns_since_progress"`
	LastVerifiedProgressAt time.Time                    `json:"last_verified_progress_at,omitempty"`
	MissingEvents          uint64                       `json:"missing_events"`
	LiveRevisions          contract.LiveRevisionState   `json:"live_revisions"`
}

// WakeOutcomeRecord summarizes the latest completed wake/assign attempt for a
// canonical (plan_head, target task-generation set) signature. A prior
// ZeroClaimNoOp record triggers an authoritative eligibility challenge on
// subsequent turns — never a blind permanent veto.
type WakeOutcomeRecord struct {
	TaskGenerations   map[string]uint64        `json:"task_generations,omitempty"`
	LastActualClaimed *int                     `json:"last_actual_claimed,omitempty"`
	LastRejections    []contract.PairRejection `json:"last_rejections,omitempty"`
	Signature         string                   `json:"signature"`
	PlanHead          string                   `json:"plan_head"`
	DecisionID        string                   `json:"decision_id,omitempty"`
	ActionID          string                   `json:"action_id,omitempty"`
	LastRecordedAt    time.Time                `json:"last_recorded_at,omitempty"`
	ZeroClaimCount    int                      `json:"zero_claim_count"`
	LastZeroClaimNoOp bool                     `json:"last_zero_claim_no_op"`
}

func (r WakeOutcomeRecord) clone() WakeOutcomeRecord {
	cp := r
	if r.TaskGenerations != nil {
		cp.TaskGenerations = maps.Clone(r.TaskGenerations)
	}
	if r.LastActualClaimed != nil {
		v := *r.LastActualClaimed
		cp.LastActualClaimed = &v
	}
	if r.LastRejections != nil {
		cp.LastRejections = slices.Clone(r.LastRejections)
	}
	return cp
}

// CanonicalWakeSignature computes a deterministic signature for a swarm's
// (plan_head, target task-generation set) pair so ordering differences never
// obscure repeated zero-claim wake attempts.
func CanonicalWakeSignature(planHead string, taskGens map[string]uint64) string {
	head := strings.TrimSpace(planHead)
	if len(taskGens) == 0 {
		return head + "|"
	}
	names := make([]string, 0, len(taskGens))
	for tn := range taskGens {
		if trimmed := strings.TrimSpace(tn); trimmed != "" {
			names = append(names, trimmed)
		}
	}
	slices.Sort(names)
	var b strings.Builder
	b.WriteString(head)
	b.WriteByte('|')
	for i, tn := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s=%d", tn, taskGens[tn])
	}
	return b.String()
}

// WakeSignatureForTasks extracts the target task-generation map from snap for
// taskNames (defaulting to all ready tasks in snap when taskNames is empty) and
// returns its canonical wake signature alongside the resolved generation map.
func WakeSignatureForTasks(snap contract.DecisionSnapshot, taskNames []string) (string, map[string]uint64) {
	readyGens := make(map[string]uint64, len(snap.Frontier.ReadyTasks))
	for _, rt := range snap.Frontier.ReadyTasks {
		readyGens[rt.TaskName] = rt.Generation
	}
	targets := taskNames
	if len(targets) == 0 && len(snap.Frontier.ReadyTasks) > 0 {
		targets = make([]string, 0, len(snap.Frontier.ReadyTasks))
		for _, rt := range snap.Frontier.ReadyTasks {
			targets = append(targets, rt.TaskName)
		}
	}
	gens := make(map[string]uint64, len(targets))
	for _, tn := range targets {
		tn = strings.TrimSpace(tn)
		if tn == "" {
			continue
		}
		gen := snap.TaskGenerations[tn]
		if gen == 0 {
			gen = readyGens[tn]
		}
		gens[tn] = gen
	}
	return CanonicalWakeSignature(snap.PlanHead, gens), gens
}

// CommittedDecisionRecord captures one decision that crossed the atomic
// visibility boundary so retries and concurrent turns recover cleanly.
type CommittedDecisionRecord struct {
	DecisionID       string                 `json:"decision_id"`
	TriggerEventID   string                 `json:"trigger_event_id"`
	SnapshotDigest   string                 `json:"snapshot_digest"`
	PolicyVersion    string                 `json:"policy_version"`
	TargetActive     int                    `json:"target_active"`
	PendingAdded     int                    `json:"pending_added"`
	ResultingWorkRev uint64                 `json:"resulting_workforce_rev"`
	ResultingDemRev  uint64                 `json:"resulting_demand_rev"`
	ResultingPoolRev uint64                 `json:"resulting_pool_rev"`
	ResultingPlan    string                 `json:"resulting_plan_head"`
	CommittedAt      time.Time              `json:"committed_at"`
	Batch            contract.DecisionBatch `json:"batch"`
}

type dimCacheKey struct {
	policyVersion string
	dim           contract.Dimension
}

type cachedDisposition struct {
	inputDigest string
	snapshotID  string
	disposition contract.DimensionDisposition
}

type batchCacheKey struct {
	policyVersion  string
	actorRole      contract.MemberRole
	snapshotDigest string
	indexEpoch     uint64
}

type materialStateKey struct {
	planHead            string
	workforceRev        uint64
	demandRev           uint64
	poolRev             uint64
	readyCount          int
	eligibleReviewCount int
	blockedCount        int
	activeLeaseCount    int
	pendingLaunches     int
}

type swarmIndex struct {
	swarmID                string
	indexEpoch             uint64
	planHead               string
	workforceRev           uint64
	demandRev              uint64
	poolRev                uint64
	capabilityRev          uint64
	quotaRev               uint64
	serialFrontier         bool
	pendingLaunches        int
	desiredSlots           int
	ready                  map[string]contract.ReadyTaskView
	blocked                map[string]contract.BlockedTaskView
	active                 map[string]contract.ActiveLeaseView
	reviews                map[string]contract.EligibleReviewView
	splits                 map[string]contract.SplitCandidateHint
	taskGens               map[string]uint64
	ownedPathCounts        map[string]int
	ownerConflictCount     int
	readyByRole            map[contract.MemberRole]int
	depUnlockCount         int
	safeYieldCount         int
	blockerByKind          map[contract.BlockerKind]int
	blockerByReason        map[contract.ReasonCode]int
	latestEvent            *contract.TurnEvent
	latestCogito           map[string]contract.CogitoObservation
	cumulativeProgress     contract.ProgressDelta
	turnsSinceProgress     int
	lastVerifiedProgressAt time.Time
	missingEvents          uint64
	dimCache               map[dimCacheKey]cachedDisposition
	dimPolicies            []string
	batchCache             map[batchCacheKey]contract.DecisionBatch
	batchCacheOrder        []batchCacheKey
	lastDirection          string
	lastMaterial           materialStateKey
	committedByDecision    map[string]CommittedDecisionRecord
	committedByTrigger     map[string]string
	committedOrder         []string
	wakeOutcomes           map[string]WakeOutcomeRecord
	wakeOutcomeOrder       []string
}

func newSwarmIndex(swarmID string) *swarmIndex {
	return &swarmIndex{
		swarmID:             swarmID,
		ready:               make(map[string]contract.ReadyTaskView),
		blocked:             make(map[string]contract.BlockedTaskView),
		active:              make(map[string]contract.ActiveLeaseView),
		reviews:             make(map[string]contract.EligibleReviewView),
		splits:              make(map[string]contract.SplitCandidateHint),
		taskGens:            make(map[string]uint64),
		ownedPathCounts:     make(map[string]int),
		readyByRole:         make(map[contract.MemberRole]int),
		blockerByKind:       make(map[contract.BlockerKind]int),
		blockerByReason:     make(map[contract.ReasonCode]int),
		latestCogito:        make(map[string]contract.CogitoObservation),
		dimCache:            make(map[dimCacheKey]cachedDisposition),
		batchCache:          make(map[batchCacheKey]contract.DecisionBatch),
		committedByDecision: make(map[string]CommittedDecisionRecord),
		committedByTrigger:  make(map[string]string),
		wakeOutcomes:        make(map[string]WakeOutcomeRecord),
	}
}

// FrontierIndex maintains bounded, incrementally updated per-swarm ready,
// blocker, review, ownership-conflict, progress, and revision state across
// turns without rescanning full task graphs (Revision 5 §§1.3, 5).
type FrontierIndex struct {
	mu      sync.RWMutex
	tracker *contract.TurnSequenceTracker
	swarms  map[string]*swarmIndex
}

// NewFrontierIndex creates an empty concurrency-safe incremental frontier index.
func NewFrontierIndex() *FrontierIndex {
	return &FrontierIndex{
		tracker: contract.NewTurnSequenceTracker(),
		swarms:  make(map[string]*swarmIndex),
	}
}

func (f *FrontierIndex) getOrCreateLocked(swarmID string) *swarmIndex {
	s, ok := f.swarms[swarmID]
	if !ok {
		s = newSwarmIndex(swarmID)
		f.swarms[swarmID] = s
	}
	return s
}

func (s *swarmIndex) incOwnedPath(digest string) {
	if digest == "" {
		return
	}
	prev := s.ownedPathCounts[digest]
	s.ownedPathCounts[digest] = prev + 1
	if prev == 1 {
		s.ownerConflictCount++
	}
}

func (s *swarmIndex) decOwnedPath(digest string) {
	if digest == "" {
		return
	}
	prev := s.ownedPathCounts[digest]
	if prev <= 1 {
		delete(s.ownedPathCounts, digest)
		return
	}
	s.ownedPathCounts[digest] = prev - 1
	if prev == 2 {
		s.ownerConflictCount--
	}
}

func (s *swarmIndex) removeTaskStates(taskName string) {
	if rt, ok := s.ready[taskName]; ok {
		delete(s.ready, taskName)
		role := rt.RequiredRole
		if role == "" {
			role = contract.RoleWorker
		}
		if s.readyByRole[role] <= 1 {
			delete(s.readyByRole, role)
		} else {
			s.readyByRole[role]--
		}
		if rt.DependencyUnlocking && s.depUnlockCount > 0 {
			s.depUnlockCount--
		}
		s.decOwnedPath(rt.OwnedPathsDigest)
	}
	if bt, ok := s.blocked[taskName]; ok {
		delete(s.blocked, taskName)
		if s.blockerByKind[bt.Blocker] <= 1 {
			delete(s.blockerByKind, bt.Blocker)
		} else {
			s.blockerByKind[bt.Blocker]--
		}
		if s.blockerByReason[bt.Reason] <= 1 {
			delete(s.blockerByReason, bt.Reason)
		} else {
			s.blockerByReason[bt.Reason]--
		}
	}
	if al, ok := s.active[taskName]; ok {
		delete(s.active, taskName)
		if al.SafeYieldPoint && s.safeYieldCount > 0 {
			s.safeYieldCount--
		}
	}
}

// SeedFromSnapshot initializes or replaces a swarm's incremental state from a
// trusted DecisionSnapshot (e.g., at startup or after gap resynchronization).
func (f *FrontierIndex) SeedFromSnapshot(snap contract.DecisionSnapshot) error {
	if err := snap.Validate(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	prev := f.swarms[snap.SwarmID]
	s := newSwarmIndex(snap.SwarmID)
	if prev != nil {
		s.indexEpoch = prev.indexEpoch + 1
		s.latestEvent = prev.latestEvent
		s.latestCogito = maps.Clone(prev.latestCogito)
		s.cumulativeProgress = prev.cumulativeProgress
		s.turnsSinceProgress = prev.turnsSinceProgress
		s.lastVerifiedProgressAt = prev.lastVerifiedProgressAt
		s.missingEvents = prev.missingEvents
		s.dimCache = maps.Clone(prev.dimCache)
		s.dimPolicies = slices.Clone(prev.dimPolicies)
		s.lastDirection = prev.lastDirection
		s.lastMaterial = prev.lastMaterial
		s.committedByDecision = maps.Clone(prev.committedByDecision)
		s.committedByTrigger = maps.Clone(prev.committedByTrigger)
		s.committedOrder = slices.Clone(prev.committedOrder)
		for k, v := range prev.wakeOutcomes {
			s.wakeOutcomes[k] = v.clone()
		}
		s.wakeOutcomeOrder = slices.Clone(prev.wakeOutcomeOrder)
	} else {
		s.indexEpoch = 1
	}

	s.planHead = snap.PlanHead
	s.workforceRev = snap.WorkforceRev
	s.demandRev = snap.DemandRev
	s.poolRev = snap.PoolRev
	s.capabilityRev = snap.CapabilityRev
	s.quotaRev = snap.QuotaRev
	s.serialFrontier = snap.Frontier.SerialFrontier
	s.pendingLaunches = snap.Frontier.PendingLaunches
	s.desiredSlots = snap.Workforce.Desired
	for k, v := range snap.TaskGenerations {
		s.taskGens[k] = v
	}
	for _, rt := range snap.Frontier.ReadyTasks {
		s.upsertReadyLocked(rt)
	}
	for _, bt := range snap.Frontier.BlockedTasks {
		s.upsertBlockedLocked(bt)
	}
	for _, al := range snap.Frontier.ActiveLeases {
		s.upsertActiveLocked(al)
	}
	for _, rv := range snap.Frontier.EligibleReviews {
		cp := rv
		cp.Vector = rv.Vector.Clone()
		s.reviews[rv.ReviewID] = cp
	}
	for _, sp := range snap.Frontier.SplitCandidates {
		s.splits[sp.CandidateID] = sp
	}
	f.swarms[snap.SwarmID] = s
	return nil
}

func (s *swarmIndex) upsertReadyLocked(rt contract.ReadyTaskView) {
	s.removeTaskStates(rt.TaskName)
	cp := rt
	cp.Vector = rt.Vector.Clone()
	if cp.RequiredRole == "" {
		cp.RequiredRole = contract.RoleWorker
	}
	s.ready[cp.TaskName] = cp
	s.readyByRole[cp.RequiredRole]++
	if cp.DependencyUnlocking {
		s.depUnlockCount++
	}
	s.incOwnedPath(cp.OwnedPathsDigest)
	if cp.Generation > 0 {
		s.taskGens[cp.TaskName] = cp.Generation
	}
}

func (s *swarmIndex) upsertBlockedLocked(bt contract.BlockedTaskView) {
	s.removeTaskStates(bt.TaskName)
	s.blocked[bt.TaskName] = bt
	s.blockerByKind[bt.Blocker]++
	s.blockerByReason[bt.Reason]++
}

func (s *swarmIndex) upsertActiveLocked(al contract.ActiveLeaseView) {
	s.removeTaskStates(al.TaskName)
	s.active[al.TaskName] = al
	if al.SafeYieldPoint {
		s.safeYieldCount++
	}
	if al.Generation > 0 {
		s.taskGens[al.TaskName] = al.Generation
	}
}

// ApplyDelta atomically validates and commits an incremental delta for swarmID.
// If validation or monotonic revision checks fail, zero partial state becomes visible.
func (f *FrontierIndex) ApplyDelta(swarmID string, delta FrontierDelta) (FrontierStats, error) {
	if strings.TrimSpace(swarmID) == "" {
		return FrontierStats{}, fmt.Errorf("%w: empty swarm_id", contract.ErrInvalidSnapshot)
	}
	if err := delta.Validate(); err != nil {
		return FrontierStats{}, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	s := f.getOrCreateLocked(swarmID)
	// Pre-validate all monotonic/numeric invariants before mutating anything.
	if delta.RequireMonotonicRevs {
		if delta.WorkforceRev != nil && *delta.WorkforceRev < s.workforceRev {
			return FrontierStats{}, fmt.Errorf("%w: delta workforce_rev %d < live %d", contract.ErrStaleWorkforceRevision, *delta.WorkforceRev, s.workforceRev)
		}
		if delta.DemandRev != nil && *delta.DemandRev < s.demandRev {
			return FrontierStats{}, fmt.Errorf("%w: delta demand_rev %d < live %d", contract.ErrStaleDemandRevision, *delta.DemandRev, s.demandRev)
		}
		if delta.PoolRev != nil && *delta.PoolRev < s.poolRev {
			return FrontierStats{}, fmt.Errorf("%w: delta pool_rev %d < live %d", contract.ErrStalePoolRevision, *delta.PoolRev, s.poolRev)
		}
	}
	nextPending := s.pendingLaunches
	if delta.SetPendingLaunches != nil {
		nextPending = *delta.SetPendingLaunches
	} else if delta.PendingLaunchesDelta != 0 {
		nextPending += delta.PendingLaunchesDelta
		if nextPending < 0 {
			nextPending = 0
		}
	}

	// Visibility boundary: commit all validated delta mutations together.
	if delta.PlanHead != "" {
		s.planHead = delta.PlanHead
	}
	if delta.WorkforceRev != nil {
		s.workforceRev = *delta.WorkforceRev
	}
	if delta.DemandRev != nil {
		s.demandRev = *delta.DemandRev
	}
	if delta.PoolRev != nil {
		s.poolRev = *delta.PoolRev
	}
	if delta.CapabilityRev != nil {
		s.capabilityRev = *delta.CapabilityRev
	}
	if delta.QuotaRev != nil {
		s.quotaRev = *delta.QuotaRev
	}
	if delta.SerialFrontier != nil {
		s.serialFrontier = *delta.SerialFrontier
	}
	s.pendingLaunches = nextPending

	for _, name := range delta.RemoveTasks {
		s.removeTaskStates(name)
		delete(s.taskGens, name)
	}
	for _, rt := range delta.UpsertReady {
		s.upsertReadyLocked(rt)
	}
	for _, bt := range delta.UpsertBlocked {
		s.upsertBlockedLocked(bt)
	}
	for _, al := range delta.UpsertActive {
		s.upsertActiveLocked(al)
	}
	for _, id := range delta.RemoveReviews {
		delete(s.reviews, id)
	}
	for _, rv := range delta.UpsertReviews {
		cp := rv
		cp.Vector = rv.Vector.Clone()
		s.reviews[rv.ReviewID] = cp
	}
	for _, id := range delta.RemoveSplits {
		delete(s.splits, id)
	}
	for _, sp := range delta.UpsertSplits {
		s.splits[sp.CandidateID] = sp
	}
	s.indexEpoch++
	return s.statsLocked(), nil
}

// ObserveTurn ingests a TurnEvent through the contract TurnSequenceTracker,
// deduplicating identical (Source, EventID) deliveries and updating incremental
// progress, Cogito observations, and gap counts atomically.
func (f *FrontierIndex) ObserveTurn(ev contract.TurnEvent) (contract.SequenceObserveResult, error) {
	res, err := f.tracker.Observe(ev)
	if err != nil {
		return contract.SequenceObserveResult{}, err
	}
	if res.Duplicate {
		return res, nil
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	s := f.getOrCreateLocked(ev.SwarmID)
	evCopy := ev
	if ev.Cogito != nil {
		c := *ev.Cogito
		c.SplitCandidates = slices.Clone(ev.Cogito.SplitCandidates)
		c.EvidenceRefs = slices.Clone(ev.Cogito.EvidenceRefs)
		evCopy.Cogito = &c
		if ev.MemberName != "" {
			s.latestCogito[ev.MemberName] = c
		}
		for _, sc := range c.SplitCandidates {
			if sc.CandidateID != "" {
				s.splits[sc.CandidateID] = sc
			}
		}
	}
	s.latestEvent = &evCopy

	if res.GapDetected {
		s.missingEvents += res.MissingCount
	}

	// Accumulate progress counters; only verified progress resets stall tracking.
	p := ev.Progress
	if ev.Cogito != nil && !p.HasVerifiedProgress() && ev.Cogito.Progress.HasVerifiedProgress() {
		p = ev.Cogito.Progress
	}
	s.cumulativeProgress.AcceptedOutputs += p.AcceptedOutputs
	s.cumulativeProgress.VerifiedCheckpoints += p.VerifiedCheckpoints
	s.cumulativeProgress.UnlockedDependencies += p.UnlockedDependencies
	s.cumulativeProgress.ResolvedUncertainties += p.ResolvedUncertainties
	s.cumulativeProgress.Elapsed += p.Elapsed
	s.cumulativeProgress.Retries += p.Retries
	s.cumulativeProgress.Messages += p.Messages
	s.cumulativeProgress.Heartbeats += p.Heartbeats

	if !ev.Phase.IsNonTurnTrigger() {
		if p.HasVerifiedProgress() {
			s.turnsSinceProgress = 0
			s.lastVerifiedProgressAt = ev.ObservedAt
		} else {
			s.turnsSinceProgress++
		}
	}
	s.indexEpoch++
	return res, nil
}

// Summary returns O(1) incrementally maintained summary counts for swarmID.
func (f *FrontierIndex) Summary(swarmID string) (FrontierStats, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return FrontierStats{}, false
	}
	return s.statsLocked(), true
}

func (s *swarmIndex) statsLocked() FrontierStats {
	activeLeasesMap := make(map[string]bool, len(s.active))
	for k := range s.active {
		activeLeasesMap[k] = true
	}
	return FrontierStats{
		SwarmID:                s.swarmID,
		IndexEpoch:             s.indexEpoch,
		ReadyCount:             len(s.ready),
		DependencyUnlockCount:  s.depUnlockCount,
		EligibleReviewCount:    len(s.reviews),
		BlockedCount:           len(s.blocked),
		ActiveLeaseCount:       len(s.active),
		SafeYieldLeaseCount:    s.safeYieldCount,
		SplitCandidateCount:    len(s.splits),
		OwnerConflictCount:     s.ownerConflictCount,
		PendingLaunches:        s.pendingLaunches,
		DesiredSlots:           s.desiredSlots,
		SerialFrontier:         s.serialFrontier,
		ReadyByRole:            maps.Clone(s.readyByRole),
		BlockerByKind:          maps.Clone(s.blockerByKind),
		BlockerByReason:        maps.Clone(s.blockerByReason),
		CumulativeProgress:     s.cumulativeProgress,
		TurnsSinceProgress:     s.turnsSinceProgress,
		LastVerifiedProgressAt: s.lastVerifiedProgressAt,
		MissingEvents:          s.missingEvents,
		LiveRevisions: contract.LiveRevisionState{
			PlanHead:        s.planHead,
			TaskGenerations: maps.Clone(s.taskGens),
			ActiveLeases:    activeLeasesMap,
			DemandRev:       s.demandRev,
			WorkforceRev:    s.workforceRev,
			PoolRev:         s.poolRev,
		},
	}
}

// BuildFrontierSummary returns a deterministically ordered FrontierSummary
// snapshot from the incremental index.
func (f *FrontierIndex) BuildFrontierSummary(swarmID string) (contract.FrontierSummary, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return contract.FrontierSummary{}, false
	}
	return s.buildFrontierLocked(), true
}

func (s *swarmIndex) buildFrontierLocked() contract.FrontierSummary {
	out := contract.FrontierSummary{
		PendingLaunches: s.pendingLaunches,
		SerialFrontier:  s.serialFrontier,
	}
	if len(s.ready) > 0 {
		out.ReadyTasks = make([]contract.ReadyTaskView, 0, len(s.ready))
		for _, rt := range s.ready {
			cp := rt
			cp.Vector = rt.Vector.Clone()
			out.ReadyTasks = append(out.ReadyTasks, cp)
		}
		slices.SortFunc(out.ReadyTasks, func(a, b contract.ReadyTaskView) int {
			return strings.Compare(a.TaskName, b.TaskName)
		})
	}
	if len(s.reviews) > 0 {
		out.EligibleReviews = make([]contract.EligibleReviewView, 0, len(s.reviews))
		for _, rv := range s.reviews {
			cp := rv
			cp.Vector = rv.Vector.Clone()
			out.EligibleReviews = append(out.EligibleReviews, cp)
		}
		slices.SortFunc(out.EligibleReviews, func(a, b contract.EligibleReviewView) int {
			if c := strings.Compare(a.TaskName, b.TaskName); c != 0 {
				return c
			}
			return strings.Compare(a.ReviewID, b.ReviewID)
		})
	}
	if len(s.blocked) > 0 {
		out.BlockedTasks = make([]contract.BlockedTaskView, 0, len(s.blocked))
		for _, bt := range s.blocked {
			out.BlockedTasks = append(out.BlockedTasks, bt)
		}
		slices.SortFunc(out.BlockedTasks, func(a, b contract.BlockedTaskView) int {
			return strings.Compare(a.TaskName, b.TaskName)
		})
	}
	if len(s.active) > 0 {
		out.ActiveLeases = make([]contract.ActiveLeaseView, 0, len(s.active))
		for _, al := range s.active {
			out.ActiveLeases = append(out.ActiveLeases, al)
		}
		slices.SortFunc(out.ActiveLeases, func(a, b contract.ActiveLeaseView) int {
			return strings.Compare(a.TaskName, b.TaskName)
		})
	}
	if len(s.splits) > 0 {
		out.SplitCandidates = make([]contract.SplitCandidateHint, 0, len(s.splits))
		for _, sp := range s.splits {
			out.SplitCandidates = append(out.SplitCandidates, sp)
		}
		slices.SortFunc(out.SplitCandidates, func(a, b contract.SplitCandidateHint) int {
			return strings.Compare(a.CandidateID, b.CandidateID)
		})
	}
	return out
}

// SnapshotMeta supplies runtime metadata outside the frontier index when
// assembling a DecisionSnapshot from incremental state.
type SnapshotMeta struct {
	SnapshotID     string
	TriggerEventID string
	TriggerPhase   contract.TurnPhase
	ObservedAt     time.Time
	BootID         string
	BootElapsed    time.Duration
	RootSwarmID    string
	PolicyVersion  string
	ModelVersion   string
	MemoryPin      *contract.MemoriaPin
	Workforce      contract.WorkforceCounts
	Pool           contract.PoolCapacitySnapshot
	Quota          contract.QuotaSnapshot
	DriverCoverage []contract.DriverCoverageStatus
}

// BuildSnapshot assembles and validates a trusted DecisionSnapshot from the
// swarm's incrementally maintained frontier and revisions.
func (f *FrontierIndex) BuildSnapshot(swarmID string, meta SnapshotMeta) (contract.DecisionSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return contract.DecisionSnapshot{}, fmt.Errorf("%w: unknown swarm %q in frontier index", contract.ErrInvalidSnapshot, swarmID)
	}
	root := meta.RootSwarmID
	if root == "" {
		root = swarmID
	}
	snap := contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  cachedVocabDigest(),
		SnapshotID:        meta.SnapshotID,
		TriggerEventID:    meta.TriggerEventID,
		TriggerPhase:      meta.TriggerPhase,
		ObservedAt:        meta.ObservedAt,
		BootID:            meta.BootID,
		BootElapsed:       meta.BootElapsed,
		SwarmID:           swarmID,
		RootSwarmID:       root,
		PlanHead:          s.planHead,
		TaskGenerations:   maps.Clone(s.taskGens),
		WorkforceRev:      s.workforceRev,
		DemandRev:         s.demandRev,
		PolicyVersion:     meta.PolicyVersion,
		ModelVersion:      meta.ModelVersion,
		MemoryPin:         meta.MemoryPin,
		PoolRev:           s.poolRev,
		CapabilityRev:     s.capabilityRev,
		QuotaRev:          s.quotaRev,
		Workforce:         meta.Workforce,
		Frontier:          s.buildFrontierLocked(),
		Pool:              meta.Pool,
		Quota:             meta.Quota,
		DriverCoverage:    slices.Clone(meta.DriverCoverage),
		TrustedSource:     true,
	}
	if err := snap.Validate(); err != nil {
		return contract.DecisionSnapshot{}, err
	}
	return snap.Clone(), nil
}

// LiveRevisionState returns the current authoritative revisions for swarmID.
func (f *FrontierIndex) LiveRevisionState(swarmID string) (contract.LiveRevisionState, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return contract.LiveRevisionState{}, false
	}
	return s.statsLocked().LiveRevisions, true
}

// LookupCommittedByTrigger checks whether a trigger event already crossed the
// atomic visibility boundary (enabling idempotent recovery after lost replies).
func (f *FrontierIndex) LookupCommittedByTrigger(swarmID, triggerEventID string) (CommittedDecisionRecord, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return CommittedDecisionRecord{}, false
	}
	decID, ok := s.committedByTrigger[triggerEventID]
	if !ok {
		return CommittedDecisionRecord{}, false
	}
	rec, ok := s.committedByDecision[decID]
	return rec, ok
}

// LookupCommittedByDecision returns a committed record by decision ID.
func (f *FrontierIndex) LookupCommittedByDecision(swarmID, decisionID string) (CommittedDecisionRecord, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return CommittedDecisionRecord{}, false
	}
	rec, ok := s.committedByDecision[decisionID]
	return rec, ok
}

// RecordWakeOutcome records a completed wake/assign ActionResult keyed by the
// swarm's canonical (plan_head, target task-generation set) signature so
// DeliberativeEvaluator can trigger targeted eligibility challenges after
// repeated ZeroClaimNoOp receipts without ever turning them into hard vetoes.
func (f *FrontierIndex) RecordWakeOutcome(
	swarmID, planHead string,
	taskGens map[string]uint64,
	res contract.ActionResult,
) error {
	if f == nil {
		return fmt.Errorf("%w: nil frontier index", contract.ErrInvalidSnapshot)
	}
	if strings.TrimSpace(swarmID) == "" || strings.TrimSpace(planHead) == "" {
		return fmt.Errorf("%w: wake outcome requires swarm_id and plan_head", contract.ErrInvalidSnapshot)
	}
	if err := res.Validate(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.getOrCreateLocked(swarmID)
	s.recordWakeOutcomeLocked(planHead, taskGens, res)
	return nil
}

func (s *swarmIndex) recordWakeOutcomeLocked(planHead string, taskGens map[string]uint64, res contract.ActionResult) {
	if res.Status != contract.ApplyApplied && res.Status != contract.ApplyRejected {
		return
	}
	head := strings.TrimSpace(planHead)
	if head == "" {
		return
	}
	cleanGens := make(map[string]uint64, len(taskGens))
	for tn, gen := range taskGens {
		if trimmed := strings.TrimSpace(tn); trimmed != "" {
			cleanGens[trimmed] = gen
		}
	}
	sig := CanonicalWakeSignature(head, cleanGens)

	var claimedCopy *int
	if res.ActualClaimedCount != nil {
		v := *res.ActualClaimedCount
		claimedCopy = &v
	}

	if res.IsZeroClaimNoOp() {
		rec, exists := s.wakeOutcomes[sig]
		if exists && rec.LastZeroClaimNoOp &&
			res.DecisionID != "" && res.ActionID != "" &&
			rec.DecisionID == res.DecisionID && rec.ActionID == res.ActionID {
			return
		}
		if !exists {
			if len(s.wakeOutcomeOrder) >= maxWakeOutcomesPerSwarm {
				evict := s.wakeOutcomeOrder[0]
				s.wakeOutcomeOrder = s.wakeOutcomeOrder[1:]
				delete(s.wakeOutcomes, evict)
			}
			s.wakeOutcomeOrder = append(s.wakeOutcomeOrder, sig)
			rec = WakeOutcomeRecord{
				Signature:       sig,
				PlanHead:        head,
				TaskGenerations: cleanGens,
			}
		} else {
			rec.TaskGenerations = cleanGens
		}
		rec.DecisionID = res.DecisionID
		rec.ActionID = res.ActionID
		rec.ZeroClaimCount++
		rec.LastActualClaimed = claimedCopy
		rec.LastZeroClaimNoOp = true
		rec.LastRejections = slices.Clone(res.RejectionReasons)
		rec.LastRecordedAt = res.RecordedAt
		s.wakeOutcomes[sig] = rec
		s.indexEpoch++
		return
	}

	if res.Status != contract.ApplyApplied {
		return
	}

	// A completed wake with positive claims clears stale zero-claim flags for
	// the exact signature and any prior zero-claim signature on the same plan
	// head whose target tasks overlap the now-claimed set.
	if rec, exists := s.wakeOutcomes[sig]; exists {
		rec.DecisionID = res.DecisionID
		rec.ActionID = res.ActionID
		rec.ZeroClaimCount = 0
		rec.LastActualClaimed = claimedCopy
		rec.LastZeroClaimNoOp = false
		rec.LastRejections = nil
		rec.LastRecordedAt = res.RecordedAt
		s.wakeOutcomes[sig] = rec
	} else {
		if len(s.wakeOutcomeOrder) >= maxWakeOutcomesPerSwarm {
			evict := s.wakeOutcomeOrder[0]
			s.wakeOutcomeOrder = s.wakeOutcomeOrder[1:]
			delete(s.wakeOutcomes, evict)
		}
		s.wakeOutcomeOrder = append(s.wakeOutcomeOrder, sig)
		s.wakeOutcomes[sig] = WakeOutcomeRecord{
			Signature:         sig,
			PlanHead:          head,
			TaskGenerations:   cleanGens,
			DecisionID:        res.DecisionID,
			ActionID:          res.ActionID,
			ZeroClaimCount:    0,
			LastActualClaimed: claimedCopy,
			LastZeroClaimNoOp: false,
			LastRecordedAt:    res.RecordedAt,
		}
	}
	if len(cleanGens) > 0 {
		for k, prior := range s.wakeOutcomes {
			if k == sig || prior.PlanHead != head || !prior.LastZeroClaimNoOp {
				continue
			}
			for tn, gen := range cleanGens {
				if pGen, ok := prior.TaskGenerations[tn]; ok && pGen == gen {
					prior.LastZeroClaimNoOp = false
					prior.ZeroClaimCount = 0
					prior.LastRejections = nil
					s.wakeOutcomes[k] = prior
					break
				}
			}
		}
	}
	s.indexEpoch++
}

// HasPriorZeroClaimWake reports whether swarmID has an active completed
// ZeroClaimNoOp receipt matching the same plan_head and target task-generation
// set (exact match first, then subset of a prior zero-claim on the same head).
func (f *FrontierIndex) HasPriorZeroClaimWake(
	swarmID, planHead string,
	taskGens map[string]uint64,
) (WakeOutcomeRecord, bool) {
	if f == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(planHead) == "" {
		return WakeOutcomeRecord{}, false
	}
	head := strings.TrimSpace(planHead)
	cleanGens := make(map[string]uint64, len(taskGens))
	for tn, gen := range taskGens {
		if trimmed := strings.TrimSpace(tn); trimmed != "" {
			cleanGens[trimmed] = gen
		}
	}
	sig := CanonicalWakeSignature(head, cleanGens)

	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return WakeOutcomeRecord{}, false
	}
	if rec, exists := s.wakeOutcomes[sig]; exists && rec.LastZeroClaimNoOp && rec.ZeroClaimCount > 0 {
		return rec.clone(), true
	}
	if len(cleanGens) == 0 {
		return WakeOutcomeRecord{}, false
	}
	for i := len(s.wakeOutcomeOrder) - 1; i >= 0; i-- {
		rec, exists := s.wakeOutcomes[s.wakeOutcomeOrder[i]]
		if !exists || rec.PlanHead != head || !rec.LastZeroClaimNoOp || rec.ZeroClaimCount <= 0 || len(rec.TaskGenerations) == 0 {
			continue
		}
		allMatched := true
		for tn, gen := range cleanGens {
			if pGen, found := rec.TaskGenerations[tn]; !found || pGen != gen {
				allMatched = false
				break
			}
		}
		if allMatched {
			return rec.clone(), true
		}
	}
	return WakeOutcomeRecord{}, false
}

// indexContextSnapshot is a read-only view pulled by evaluators under RLock.
type indexContextSnapshot struct {
	latestEvent          *contract.TurnEvent
	latestCogito         map[string]contract.CogitoObservation
	lastDirection        string
	lastMaterial         materialStateKey
	indexEpoch           uint64
	missingEvents        uint64
	ownerConflictCount   int
	turnsSinceProgress   int
	present              bool
	priorZeroClaimOnHead bool
}

func (f *FrontierIndex) readEvalContext(swarmID string) indexContextSnapshot {
	if f == nil {
		return indexContextSnapshot{}
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return indexContextSnapshot{}
	}
	priorZero := false
	for _, rec := range s.wakeOutcomes {
		if rec.PlanHead == s.planHead && rec.LastZeroClaimNoOp && rec.ZeroClaimCount > 0 {
			priorZero = true
			break
		}
	}
	out := indexContextSnapshot{
		present:              true,
		indexEpoch:           s.indexEpoch,
		ownerConflictCount:   s.ownerConflictCount,
		turnsSinceProgress:   s.turnsSinceProgress,
		missingEvents:        s.missingEvents,
		latestCogito:         maps.Clone(s.latestCogito),
		lastDirection:        s.lastDirection,
		lastMaterial:         s.lastMaterial,
		priorZeroClaimOnHead: priorZero,
	}
	if s.latestEvent != nil {
		ev := *s.latestEvent
		if s.latestEvent.Cogito != nil {
			c := *s.latestEvent.Cogito
			c.SplitCandidates = slices.Clone(s.latestEvent.Cogito.SplitCandidates)
			c.EvidenceRefs = slices.Clone(s.latestEvent.Cogito.EvidenceRefs)
			ev.Cogito = &c
		}
		ev.EvidenceRefs = slices.Clone(s.latestEvent.EvidenceRefs)
		out.latestEvent = &ev
	}
	return out
}

func (f *FrontierIndex) lookupCachedBatch(swarmID, policyVersion string, actorRole contract.MemberRole, snapDigest string, epoch uint64) (contract.DecisionBatch, bool) {
	if f == nil {
		return contract.DecisionBatch{}, false
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return contract.DecisionBatch{}, false
	}
	b, ok := s.batchCache[batchCacheKey{policyVersion: policyVersion, actorRole: actorRole, snapshotDigest: snapDigest, indexEpoch: epoch}]
	if !ok {
		return contract.DecisionBatch{}, false
	}
	return cloneBatch(b), true
}

func (f *FrontierIndex) storeCachedBatch(swarmID, policyVersion string, actorRole contract.MemberRole, snapDigest string, epoch uint64, batch contract.DecisionBatch) {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.getOrCreateLocked(swarmID)
	key := batchCacheKey{policyVersion: policyVersion, actorRole: actorRole, snapshotDigest: snapDigest, indexEpoch: epoch}
	if _, exists := s.batchCache[key]; !exists {
		if len(s.batchCacheOrder) >= maxCachedBatchesPerSwarm {
			evict := s.batchCacheOrder[0]
			s.batchCacheOrder = s.batchCacheOrder[1:]
			delete(s.batchCache, evict)
		}
		s.batchCacheOrder = append(s.batchCacheOrder, key)
	}
	s.batchCache[key] = cloneBatch(batch)
}

func (f *FrontierIndex) lookupDimensionCache(swarmID, policyVersion string, dim contract.Dimension, inputDigest string) (string, contract.DimensionDisposition, bool) {
	if f == nil || inputDigest == "" {
		return "", contract.DimensionDisposition{}, false
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return "", contract.DimensionDisposition{}, false
	}
	entry, ok := s.dimCache[dimCacheKey{policyVersion: policyVersion, dim: dim}]
	if !ok || entry.inputDigest != inputDigest {
		return "", contract.DimensionDisposition{}, false
	}
	return entry.snapshotID, cloneDisposition(entry.disposition), true
}

func (f *FrontierIndex) storeDimensionCache(swarmID, policyVersion, snapshotID string, digests [8]string, disps contract.EightDispositions) {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.getOrCreateLocked(swarmID)
	if !slices.Contains(s.dimPolicies, policyVersion) {
		if len(s.dimPolicies) >= maxCachedPoliciesPerSwarm {
			evictPol := s.dimPolicies[0]
			s.dimPolicies = s.dimPolicies[1:]
			for _, d := range contract.AllDimensions() {
				delete(s.dimCache, dimCacheKey{policyVersion: evictPol, dim: d})
			}
		}
		s.dimPolicies = append(s.dimPolicies, policyVersion)
	}
	items := disps.Slice()
	for i, d := range contract.AllDimensions() {
		if digests[i] == "" {
			continue
		}
		disp := cloneDisposition(items[i])
		// Preserve original validated snapshot ID when already reused.
		origSnap := snapshotID
		if disp.ReusedFromSnapshotID != "" {
			origSnap = disp.ReusedFromSnapshotID
		}
		disp.ReusedFromSnapshotID = ""
		s.dimCache[dimCacheKey{policyVersion: policyVersion, dim: d}] = cachedDisposition{
			inputDigest: digests[i],
			snapshotID:  origSnap,
			disposition: disp,
		}
	}
}

// RecordCommittedDirection records the last committed elasticity direction
// ("expand", "contract", or "yield") alongside its material state fingerprint
// for Fari oscillation damping and recursive self-trigger protection.
func (f *FrontierIndex) RecordCommittedDirection(swarmID, direction string, snap contract.DecisionSnapshot) {
	if f == nil || direction == "" {
		return
	}
	mat := materialStateKey{
		planHead:            snap.PlanHead,
		workforceRev:        snap.WorkforceRev,
		demandRev:           snap.DemandRev,
		poolRev:             snap.PoolRev,
		readyCount:          len(snap.Frontier.ReadyTasks),
		eligibleReviewCount: len(snap.Frontier.EligibleReviews),
		blockedCount:        len(snap.Frontier.BlockedTasks),
		activeLeaseCount:    len(snap.Frontier.ActiveLeases),
		pendingLaunches:     snap.Frontier.PendingLaunches,
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.getOrCreateLocked(swarmID)
	s.lastDirection = direction
	s.lastMaterial = mat
	s.indexEpoch++
}

func cloneDisposition(d contract.DimensionDisposition) contract.DimensionDisposition {
	cp := d
	cp.EvidenceRefs = slices.Clone(d.EvidenceRefs)
	cp.BlockerOverlay = d.BlockerOverlay.Clone()
	return cp
}

func cloneBatch(b contract.DecisionBatch) contract.DecisionBatch {
	out := b
	out.Dispositions = contract.EightDispositions{
		Workforce:    cloneDisposition(b.Dispositions.Workforce),
		Graph:        cloneDisposition(b.Dispositions.Graph),
		Progress:     cloneDisposition(b.Dispositions.Progress),
		Resources:    cloneDisposition(b.Dispositions.Resources),
		Models:       cloneDisposition(b.Dispositions.Models),
		Verification: cloneDisposition(b.Dispositions.Verification),
		Cooperation:  cloneDisposition(b.Dispositions.Cooperation),
		Completion:   cloneDisposition(b.Dispositions.Completion),
	}
	out.Deliberation = b.Deliberation.Clone()
	if len(b.Actions) > 0 {
		out.Actions = make([]contract.Action, len(b.Actions))
		for i, a := range b.Actions {
			cp := a
			cp.DependsOnActions = slices.Clone(a.DependsOnActions)
			cp.EvidenceRefs = slices.Clone(a.EvidenceRefs)
			cp.Params.AssignTaskNames = slices.Clone(a.Params.AssignTaskNames)
			cp.Params.ReviewTaskNames = slices.Clone(a.Params.ReviewTaskNames)
			if a.Params.Split != nil {
				sp := *a.Params.Split
				sp.Children = slices.Clone(a.Params.Split.Children)
				for j := range sp.Children {
					sp.Children[j].WritePaths = slices.Clone(sp.Children[j].WritePaths)
				}
				cp.Params.Split = &sp
			}
			if a.Params.Merge != nil {
				mg := *a.Params.Merge
				mg.SourceTaskNames = slices.Clone(a.Params.Merge.SourceTaskNames)
				cp.Params.Merge = &mg
			}
			if a.Params.Speculation != nil {
				spec := *a.Params.Speculation
				cp.Params.Speculation = &spec
			}
			out.Actions[i] = cp
		}
	}
	return out
}

func hashCanonical(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
