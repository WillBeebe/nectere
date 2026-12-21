package elastic

import (
	"fmt"
	"maps"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// CommitHooks injects deterministic fault/interruption boundaries on each side
// of the atomic visibility point (staging before swap vs lost reply after swap)
// so tests can prove recovery leaves one consistent state.
type CommitHooks struct {
	// BeforeVisible runs after validation on the staged copy, immediately BEFORE
	// the state becomes visible. Returning a non-nil error aborts the commit and
	// leaves visible state untouched.
	BeforeVisible func(op string) error

	// AfterVisible runs immediately AFTER the staged state becomes visible (e.g.,
	// simulating a crash or lost reply after commit). The state remains committed
	// so idempotent replay or revision rebasing recovers cleanly.
	AfterVisible func(op string) error
}

// SwarmSlotState tracks a single swarm's authoritative elastic slot accounting.
// LiveActive, Starting (pending launches), and Draining (excess running jobs)
// are tracked separately per Revision 5 §§1.1 and 5:235.
type SwarmSlotState struct {
	SwarmID      string               `json:"swarm_id"`
	RootSwarmID  string               `json:"root_swarm_id"`
	Demand       *contract.DemandSpec `json:"demand,omitempty"`
	WorkforceRev uint64               `json:"workforce_rev"`
	DemandRev    uint64               `json:"demand_rev"`
	TargetSlots  int                  `json:"target_slots"`
	LiveActive   int                  `json:"live_active"`
	Starting     int                  `json:"starting"`
	Draining     int                  `json:"draining"`
	Yielding     bool                 `json:"yielding,omitempty"`
}

func (s SwarmSlotState) clone() SwarmSlotState {
	out := s
	if s.Demand != nil {
		d := s.Demand.Clone()
		out.Demand = &d
	}
	return out
}

// Occupied returns total pool slots currently held by this swarm (active +
// pending starts + draining excess).
func (s SwarmSlotState) Occupied() int {
	return s.LiveActive + s.Starting + s.Draining
}

// ControllerSnapshot is an immutable read-only snapshot of the ElasticController.
type ControllerSnapshot struct {
	PoolID         string                    `json:"pool_id"`
	TotalSlots     int                       `json:"total_slots"`
	PoolRev        uint64                    `json:"pool_rev"`
	AvailableSlots int                       `json:"available_slots"`
	Swarms         map[string]SwarmSlotState `json:"swarms"`
}

// DemandTransition reports the atomic result of ApplyDemand.
type DemandTransition struct {
	Outcome            contract.DemandRevisionOutcome `json:"outcome"`
	Swarm              SwarmSlotState                 `json:"swarm"`
	CancelledPending   int                            `json:"cancelled_pending"`
	MovedToDraining    int                            `json:"moved_to_draining"`
	AvailablePoolSlots int                            `json:"available_pool_slots"`
	ResultingPoolRev   uint64                         `json:"resulting_pool_rev"`
}

// ReleaseResult reports the atomic result of RecordRelease (progressive reuse).
type ReleaseResult struct {
	Swarm              SwarmSlotState `json:"swarm"`
	ReleasedFromDrain  int            `json:"released_from_drain"`
	ReleasedFromActive int            `json:"released_from_active"`
	NewlyAvailable     int            `json:"newly_available"`
	AvailablePoolSlots int            `json:"available_pool_slots"`
	ResultingPoolRev   uint64         `json:"resulting_pool_rev"`
}

// CommitPlanResult reports the atomic result of CommitWorkforcePlan.
type CommitPlanResult struct {
	DecisionID         string         `json:"decision_id"`
	IdempotentReplay   bool           `json:"idempotent_replay,omitempty"`
	Swarm              SwarmSlotState `json:"swarm"`
	NewPendingStarts   int            `json:"new_pending_starts"`
	CancelledPending   int            `json:"cancelled_pending"`
	MovedToDraining    int            `json:"moved_to_draining"`
	AvailablePoolSlots int            `json:"available_pool_slots"`
	ResultingPoolRev   uint64         `json:"resulting_pool_rev"`
}

type poolLedgerState struct {
	poolRev            uint64
	swarms             map[string]SwarmSlotState
	committedDecisions map[string]CommitPlanResult
}

func (st *poolLedgerState) clone() *poolLedgerState {
	cp := &poolLedgerState{
		poolRev:            st.poolRev,
		swarms:             make(map[string]SwarmSlotState, len(st.swarms)),
		committedDecisions: maps.Clone(st.committedDecisions),
	}
	for k, v := range st.swarms {
		cp.swarms[k] = v.clone()
	}
	return cp
}

func (st *poolLedgerState) totalOccupied() int {
	total := 0
	for _, s := range st.swarms {
		total += s.Occupied()
	}
	return total
}

func (st *poolLedgerState) available(totalSlots int) int {
	return max(0, totalSlots-st.totalOccupied())
}

// ElasticController enforces monotonic DemandSpec revisions, progressive
// contraction and reuse (64 -> 10), pending-start accounting, and atomic
// visibility-boundary commits with concurrent-turn precondition checking.
//
// It holds no OS processes, sockets, or database handles; Package I wires its
// transitions into Nectere's serialized swarm writer and Package F's PoolOwner.
type ElasticController struct {
	mu          sync.Mutex
	envelope    contract.PoolEnvelope
	slotProfile contract.ResourceProfile
	policy      contract.ContentionPolicy
	arbitrator  *Arbitrator
	totalSlots  int
	hooks       CommitHooks
	state       *poolLedgerState
}

// NewElasticController constructs a validated ElasticController for one local
// pool envelope and uniform slot profile.
func NewElasticController(
	envelope contract.PoolEnvelope,
	slotProfile contract.ResourceProfile,
	policy contract.ContentionPolicy,
	arbitrator *Arbitrator,
) (*ElasticController, error) {
	if err := envelope.Effective.Validate(); err != nil {
		return nil, err
	}
	if envelope.PoolID == "" || envelope.PoolIncarnation == "" {
		return nil, fmt.Errorf("%w: pool_id and pool_incarnation required", contract.ErrInvalidEnvelope)
	}
	if err := slotProfile.Validate(); err != nil {
		return nil, err
	}
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	if arbitrator == nil {
		arbitrator = NewArbitrator(Config{})
	}
	totalSlots := maxFitSlotCount(envelope.Effective, slotProfile.Vector)
	if totalSlots <= 0 {
		return nil, fmt.Errorf("%w: slot profile %q does not fit pool envelope", contract.ErrInvalidProfile, slotProfile.ProfileID)
	}
	return &ElasticController{
		envelope:    envelope,
		slotProfile: slotProfile,
		policy:      policy,
		arbitrator:  arbitrator,
		totalSlots:  totalSlots,
		state: &poolLedgerState{
			poolRev:            1,
			swarms:             make(map[string]SwarmSlotState),
			committedDecisions: make(map[string]CommitPlanResult),
		},
	}, nil
}

// SetCommitHooks configures optional BeforeVisible/AfterVisible interruption
// hooks for fault-boundary testing.
func (c *ElasticController) SetCommitHooks(hooks CommitHooks) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hooks = hooks
}

// SeedSwarm initializes an existing swarm's authoritative starting state (e.g.,
// 5 active members at WorkforceRev=10, DemandRev=1, PoolRev=10) before turning
// on live elastic transitions.
func (c *ElasticController) SeedSwarm(st SwarmSlotState, poolRev uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if st.SwarmID == "" || st.RootSwarmID == "" {
		return fmt.Errorf("%w: swarm_id and root_swarm_id required", contract.ErrInvalidSnapshot)
	}
	if st.TargetSlots < 0 || st.LiveActive < 0 || st.Starting < 0 || st.Draining < 0 {
		return fmt.Errorf("%w: negative slot counts", contract.ErrInvalidSnapshot)
	}
	staged := c.state.clone()
	staged.swarms[st.SwarmID] = st.clone()
	if poolRev > staged.poolRev {
		staged.poolRev = poolRev
	}
	if err := c.validateStaged(staged); err != nil {
		return err
	}
	return c.commitStaged("seed_swarm", staged)
}

// Snapshot returns a deep-cloned read-only view of visible controller state.
func (c *ElasticController) Snapshot() ControllerSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	swarms := make(map[string]SwarmSlotState, len(c.state.swarms))
	for k, v := range c.state.swarms {
		swarms[k] = v.clone()
	}
	return ControllerSnapshot{
		PoolID:         c.envelope.PoolID,
		TotalSlots:     c.totalSlots,
		PoolRev:        c.state.poolRev,
		AvailableSlots: c.state.available(c.totalSlots),
		Swarms:         swarms,
	}
}

// LiveRevisionState projects the current visible revisions for swarmID so
// callers can check ActionPreconditions or rebase concurrent turns.
func (c *ElasticController) LiveRevisionState(swarmID, planHead string) contract.LiveRevisionState {
	c.mu.Lock()
	defer c.mu.Unlock()
	sw := c.state.swarms[swarmID]
	return contract.LiveRevisionState{
		PlanHead:     planHead,
		WorkforceRev: sw.WorkforceRev,
		DemandRev:    sw.DemandRev,
		PoolRev:      c.state.poolRev,
	}
}

// ApplyDemand enforces monotonic DemandSpec revisions via
// contract.CheckDemandRevision. Contracting DesiredSlots below (LiveActive +
// Starting) immediately cancels obsolete pending starts first, moves excess
// running jobs to Draining (never freeing their pool capacity until released),
// and stops refilling excess immediately.
func (c *ElasticController) ApplyDemand(spec contract.DemandSpec) (DemandTransition, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if spec.PoolID != c.envelope.PoolID {
		return DemandTransition{}, fmt.Errorf("%w: demand pool %q does not match %q", contract.ErrInvalidDecision, spec.PoolID, c.envelope.PoolID)
	}

	staged := c.state.clone()
	sw, exists := staged.swarms[spec.SwarmID]
	if !exists {
		sw = SwarmSlotState{
			SwarmID:     spec.SwarmID,
			RootSwarmID: spec.RootSwarmID,
		}
	}

	outcome, err := contract.CheckDemandRevision(sw.Demand, spec)
	if err != nil {
		return DemandTransition{
			Outcome:            outcome,
			Swarm:              sw.clone(),
			AvailablePoolSlots: c.state.available(c.totalSlots),
			ResultingPoolRev:   c.state.poolRev,
		}, err
	}
	if outcome.Status == contract.DemandIdempotentReplay {
		return DemandTransition{
			Outcome:            outcome,
			Swarm:              sw.clone(),
			AvailablePoolSlots: c.state.available(c.totalSlots),
			ResultingPoolRev:   c.state.poolRev,
		}, nil
	}

	specCopy := spec.Clone()
	sw.Demand = &specCopy
	sw.DemandRev = spec.DemandRev
	sw.TargetSlots = spec.DesiredSlots
	sw.Yielding = false

	cancelledPending := 0
	movedToDrain := 0
	if liveAndStarting := sw.LiveActive + sw.Starting; spec.DesiredSlots < liveAndStarting {
		excess := liveAndStarting - spec.DesiredSlots
		cancelledPending = min(sw.Starting, excess)
		sw.Starting -= cancelledPending
		movedToDrain = excess - cancelledPending
		sw.LiveActive -= movedToDrain
		sw.Draining += movedToDrain
	}
	sw.WorkforceRev++
	staged.swarms[spec.SwarmID] = sw
	staged.poolRev++

	if err := c.validateStaged(staged); err != nil {
		return DemandTransition{}, err
	}
	res := DemandTransition{
		Outcome:            outcome,
		Swarm:              sw.clone(),
		CancelledPending:   cancelledPending,
		MovedToDraining:    movedToDrain,
		AvailablePoolSlots: staged.available(c.totalSlots),
		ResultingPoolRev:   staged.poolRev,
	}
	if err := c.commitStaged("apply_demand", staged); err != nil {
		return res, err
	}
	return res, nil
}

// AdmitAvailableForSwarm admits up to want currently-available pool slots for
// swarmID without exceeding TargetSlots or pool capacity, and NEVER refilling
// excess during or after contraction.
func (c *ElasticController) AdmitAvailableForSwarm(swarmID, rootSwarmID string, want int, asPending bool) (admitted int, availAfter int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if want < 0 {
		return 0, c.state.available(c.totalSlots), fmt.Errorf("%w: negative admit count", contract.ErrInvalidDecision)
	}
	staged := c.state.clone()
	sw, exists := staged.swarms[swarmID]
	if !exists {
		if rootSwarmID == "" {
			rootSwarmID = swarmID
		}
		sw = SwarmSlotState{
			SwarmID:     swarmID,
			RootSwarmID: rootSwarmID,
			TargetSlots: want,
		}
	}

	// Never refill beyond TargetSlots (stops excess refill immediately on Contract).
	headroom := max(0, sw.TargetSlots-(sw.LiveActive+sw.Starting))
	need := min(want, headroom)
	avail := staged.available(c.totalSlots)
	admit := min(need, avail)
	if admit == 0 {
		return 0, avail, nil
	}

	if asPending {
		sw.Starting += admit
	} else {
		sw.LiveActive += admit
	}
	sw.WorkforceRev++
	staged.swarms[swarmID] = sw
	staged.poolRev++

	if err := c.validateStaged(staged); err != nil {
		return 0, c.state.available(c.totalSlots), err
	}
	if err := c.commitStaged("admit_slots", staged); err != nil {
		return admit, staged.available(c.totalSlots), err
	}
	return admit, staged.available(c.totalSlots), nil
}

// RecordRelease records individual completed cleanup/drain releases for swarmID.
// Released slots free ONLY the exact released count (e.g., 20 of 54 draining ->
// 20 available immediately, NEVER 54), enabling progressive reuse by peers.
func (c *ElasticController) RecordRelease(swarmID string, releasedCount int) (ReleaseResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if releasedCount <= 0 {
		return ReleaseResult{}, fmt.Errorf("%w: released_count must be > 0", contract.ErrInvalidDecision)
	}
	staged := c.state.clone()
	sw, exists := staged.swarms[swarmID]
	if !exists {
		return ReleaseResult{}, fmt.Errorf("%w: unknown swarm %q", contract.ErrInvalidSnapshot, swarmID)
	}
	if releasedCount > sw.Draining+sw.LiveActive {
		return ReleaseResult{}, fmt.Errorf("%w: release %d exceeds draining (%d) + active (%d) for %q",
			contract.ErrInvalidDecision, releasedCount, sw.Draining, sw.LiveActive, swarmID)
	}

	fromDrain := min(sw.Draining, releasedCount)
	sw.Draining -= fromDrain
	fromActive := releasedCount - fromDrain
	sw.LiveActive -= fromActive
	sw.WorkforceRev++
	staged.swarms[swarmID] = sw
	staged.poolRev++

	if err := c.validateStaged(staged); err != nil {
		return ReleaseResult{}, err
	}
	res := ReleaseResult{
		Swarm:              sw.clone(),
		ReleasedFromDrain:  fromDrain,
		ReleasedFromActive: fromActive,
		NewlyAvailable:     releasedCount,
		AvailablePoolSlots: staged.available(c.totalSlots),
		ResultingPoolRev:   staged.poolRev,
	}
	if err := c.commitStaged("record_release", staged); err != nil {
		return res, err
	}
	return res, nil
}

// RecordPendingStarted transitions confirmed pending starts into LiveActive.
func (c *ElasticController) RecordPendingStarted(swarmID string, startedCount int) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if startedCount <= 0 {
		return fmt.Errorf("%w: started_count must be > 0", contract.ErrInvalidDecision)
	}
	staged := c.state.clone()
	sw, exists := staged.swarms[swarmID]
	if !exists || startedCount > sw.Starting {
		return fmt.Errorf("%w: started_count %d exceeds pending starts %d", contract.ErrInvalidDecision, startedCount, sw.Starting)
	}
	sw.Starting -= startedCount
	sw.LiveActive += startedCount
	sw.WorkforceRev++
	staged.swarms[swarmID] = sw
	staged.poolRev++
	if err := c.validateStaged(staged); err != nil {
		return err
	}
	return c.commitStaged("record_pending_started", staged)
}

// CancelPendingStarts cancels unstarted pending launches through the gate,
// freeing their pool slots immediately.
func (c *ElasticController) CancelPendingStarts(swarmID string, cancelCount int) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if cancelCount <= 0 {
		return fmt.Errorf("%w: cancel_count must be > 0", contract.ErrInvalidDecision)
	}
	staged := c.state.clone()
	sw, exists := staged.swarms[swarmID]
	if !exists || cancelCount > sw.Starting {
		return fmt.Errorf("%w: cancel_count %d exceeds pending starts %d", contract.ErrInvalidDecision, cancelCount, sw.Starting)
	}
	sw.Starting -= cancelCount
	sw.WorkforceRev++
	staged.swarms[swarmID] = sw
	staged.poolRev++
	if err := c.validateStaged(staged); err != nil {
		return err
	}
	return c.commitStaged("cancel_pending_starts", staged)
}

// CommitWorkforcePlan atomically commits one evaluated WorkforcePlan against
// live authoritative revisions.
//
// Invariants enforced at the visibility boundary:
//   - Replaying an already-committed decisionID returns the stored result
//     idempotently (safe recovery after a lost reply).
//   - Every action's preconditions (ExpectedWorkforceRev, ExpectedDemandRev,
//     ExpectedPoolRev, ExpectedPlanHead) are checked against live state before
//     mutation; stale concurrent turns fail cleanly and must rebase.
//   - Issued spawns/wakes count immediately in SwarmSlotState.Starting (never
//     as free slots or confirmed active starts) and cannot exceed available pool
//     capacity.
func (c *ElasticController) CommitWorkforcePlan(
	decisionID string,
	snap contract.DecisionSnapshot,
	plan contract.WorkforcePlan,
) (CommitPlanResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if decisionID == "" {
		return CommitPlanResult{}, fmt.Errorf("%w: decision_id required", contract.ErrInvalidDecision)
	}
	if prev, ok := c.state.committedDecisions[decisionID]; ok {
		prev.IdempotentReplay = true
		return prev, nil
	}
	if err := contract.ValidateActionCompatibility(plan.Actions); err != nil {
		return CommitPlanResult{}, err
	}

	staged := c.state.clone()
	sw, exists := staged.swarms[snap.SwarmID]
	if !exists {
		sw = SwarmSlotState{
			SwarmID:      snap.SwarmID,
			RootSwarmID:  snap.RootSwarmID,
			WorkforceRev: snap.WorkforceRev,
			DemandRev:    snap.DemandRev,
			TargetSlots:  max(snap.Workforce.Desired, snap.Workforce.Active+snap.Workforce.Starting),
			LiveActive:   snap.Workforce.Active,
			Starting:     snap.Workforce.Starting,
			Draining:     snap.Workforce.Draining,
		}
	}

	live := contract.LiveRevisionState{
		PlanHead:        snap.PlanHead,
		TaskGenerations: snap.TaskGenerations,
		WorkforceRev:    sw.WorkforceRev,
		DemandRev:       sw.DemandRev,
		PoolRev:         staged.poolRev,
	}
	for _, act := range plan.Actions {
		if err := contract.CheckActionPreconditions(act, live); err != nil {
			return CommitPlanResult{}, err
		}
	}

	newPending := 0
	cancelledPending := 0
	movedToDrain := 0

	hasContract := false
	hasYield := false
	hasConsolidate := false
	verifyAdded := 0
	for _, act := range plan.Actions {
		switch act.Kind {
		case contract.ActionContract:
			hasContract = true
		case contract.ActionYield:
			hasYield = true
		case contract.ActionConsolidate:
			hasConsolidate = true
		case contract.ActionStartVerification:
			verifyAdded += act.Params.ReuseIdleCount + act.Params.SpawnBatchCount
		}
	}

	switch {
	case hasContract:
		sw.TargetSlots = plan.TargetActive
		sw.Yielding = false
		if liveAndStarting := sw.LiveActive + sw.Starting; plan.TargetActive < liveAndStarting {
			excess := liveAndStarting - plan.TargetActive
			cancelledPending = min(sw.Starting, excess)
			sw.Starting -= cancelledPending
			movedToDrain = excess - cancelledPending
			sw.LiveActive -= movedToDrain
			sw.Draining += movedToDrain
		}
	case hasYield:
		// Voluntary yield preserves long-term target without lowering demand.
		// Any orthogonal verification starts paired with a worker yield still
		// count immediately as pending starts.
		sw.Yielding = true
		if verifyAdded > 0 {
			if verifyAdded > staged.available(c.totalSlots) {
				return CommitPlanResult{}, fmt.Errorf("%w: verification requests %d starts but only %d pool slots available",
					contract.ErrInvalidDecision, verifyAdded, staged.available(c.totalSlots))
			}
			sw.Starting += verifyAdded
			newPending = verifyAdded
		}
		if plan.TargetActive > sw.TargetSlots {
			sw.TargetSlots = plan.TargetActive
		}
	case hasConsolidate:
		sw.Yielding = false
		sw.TargetSlots = plan.TargetActive
	default:
		sw.Yielding = false
		delta := plan.TargetActive - (sw.LiveActive + sw.Starting)
		if delta > 0 {
			if delta > staged.available(c.totalSlots) {
				return CommitPlanResult{}, fmt.Errorf("%w: plan requests %d new starts but only %d pool slots available",
					contract.ErrInvalidDecision, delta, staged.available(c.totalSlots))
			}
			sw.Starting += delta
			newPending = delta
		}
		if plan.TargetActive > sw.TargetSlots {
			sw.TargetSlots = plan.TargetActive
		}
	}

	if len(plan.Actions) > 0 {
		sw.WorkforceRev++
		sw.DemandRev++
		if sw.Demand != nil {
			sw.Demand.DemandRev = sw.DemandRev
			sw.Demand.DesiredSlots = sw.TargetSlots
			sw.Demand.ProfileCounts = nil
		}
		staged.poolRev++
	}
	staged.swarms[snap.SwarmID] = sw

	if err := c.validateStaged(staged); err != nil {
		return CommitPlanResult{}, err
	}
	res := CommitPlanResult{
		DecisionID:         decisionID,
		Swarm:              sw.clone(),
		NewPendingStarts:   newPending,
		CancelledPending:   cancelledPending,
		MovedToDraining:    movedToDrain,
		AvailablePoolSlots: staged.available(c.totalSlots),
		ResultingPoolRev:   staged.poolRev,
	}
	staged.committedDecisions[decisionID] = res

	if err := c.commitStaged("commit_workforce_plan", staged); err != nil {
		return res, err
	}
	return res, nil
}

func (c *ElasticController) validateStaged(staged *poolLedgerState) error {
	for id, sw := range staged.swarms {
		if sw.TargetSlots < 0 || sw.LiveActive < 0 || sw.Starting < 0 || sw.Draining < 0 {
			return fmt.Errorf("%w: negative slot count on swarm %q", contract.ErrInvalidSnapshot, id)
		}
	}
	if occ := staged.totalOccupied(); occ > c.totalSlots {
		return fmt.Errorf("%w: total occupied slots %d exceeds pool capacity %d", contract.ErrInvalidDecision, occ, c.totalSlots)
	}
	return nil
}

// commitStaged executes the single atomic visibility boundary:
//  1. Run BeforeVisible hook (interruption here leaves visible state untouched).
//  2. Atomically swap c.state = staged (point where state becomes visible).
//  3. Run AfterVisible hook (interruption here simulates lost reply after commit).
func (c *ElasticController) commitStaged(op string, staged *poolLedgerState) error {
	if c.hooks.BeforeVisible != nil {
		if err := c.hooks.BeforeVisible(op); err != nil {
			return err
		}
	}
	c.state = staged
	if c.hooks.AfterVisible != nil {
		if err := c.hooks.AfterVisible(op); err != nil {
			return err
		}
	}
	return nil
}

func maxFitSlotCount(envelope, slotVec contract.ResourceVector) int {
	if slotVec.CPUMilli <= 0 || slotVec.MemoryMiB <= 0 {
		return 0
	}
	cpuSlots := envelope.CPUMilli / slotVec.CPUMilli
	memSlots := envelope.MemoryMiB / slotVec.MemoryMiB
	limit := int(min(cpuSlots, memSlots))
	if limit <= 0 {
		return 0
	}
	if len(slotVec.Accelerators) == 0 {
		return limit
	}
	// Verify exact + wildcard accelerator fit incrementally up to limit.
	var acc contract.ResourceVector
	count := 0
	for count < limit {
		next, err := acc.Add(slotVec)
		if err != nil {
			break
		}
		if fits, _ := next.FitsIn(envelope); !fits {
			break
		}
		acc = next
		count++
	}
	return count
}
