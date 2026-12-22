package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

// harness is a realistic live-state + authorized-actuator test rig wired into
// runtime.Service through the narrow StateProvider, SwarmLister, and Actuator
// interfaces. It mutates live revisions and pending launches immediately on
// accepted actions so end-to-end tests prove real C/D/E/H interaction.
type harness struct {
	mu      sync.Mutex
	clock   *contract.FakeClock
	swarms  map[string]*swarmStateEntry
	poolMap map[string][]runtime.SwarmTarget

	// Execution audit & programmable overrides.
	executed     []executedAction
	byActionKey  map[string]contract.ActionResult
	execCount    map[string]int
	lookupErr    error
	onReadState  func(swarmID string, entry *swarmStateEntry)
	onReadRevs   func(swarmID string, entry *swarmStateEntry)
	onExecute    func(swarmID, decisionID string, action contract.Action, entry *swarmStateEntry) (contract.ActionResult, bool, error)
	extraWorkers int
}

type swarmStateEntry struct {
	live runtime.LiveSwarmState
}

type executedAction struct {
	SwarmID    string
	DecisionID string
	Action     contract.Action
	Result     contract.ActionResult
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return &harness{
		clock:       contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-test-1"),
		swarms:      make(map[string]*swarmStateEntry),
		poolMap:     make(map[string][]runtime.SwarmTarget),
		byActionKey: make(map[string]contract.ActionResult),
		execCount:   make(map[string]int),
	}
}

func (h *harness) seedFromSnapshot(snap contract.DecisionSnapshot) {
	h.mu.Lock()
	defer h.mu.Unlock()
	cl := snap.Clone()
	fr := cl.Frontier
	h.swarms[cl.SwarmID] = &swarmStateEntry{
		live: runtime.LiveSwarmState{
			SwarmID:         cl.SwarmID,
			RootSwarmID:     cl.RootSwarmID,
			PlanHead:        cl.PlanHead,
			WorkforceRev:    cl.WorkforceRev,
			DemandRev:       cl.DemandRev,
			PoolRev:         cl.PoolRev,
			CapabilityRev:   cl.CapabilityRev,
			QuotaRev:        cl.QuotaRev,
			Workforce:       cl.Workforce,
			Frontier:        &fr,
			TaskGenerations: cl.TaskGenerations,
			Pool:            cl.Pool,
			Quota:           cl.Quota,
			MemoryPin:       cl.MemoryPin,
		},
	}
	if cl.Pool.PoolID != "" {
		h.registerSwarmPoolLocked(cl.Pool.PoolID, runtime.SwarmTarget{
			SwarmID:     cl.SwarmID,
			RootSwarmID: cl.RootSwarmID,
		})
	}
}

func (h *harness) registerSwarmPoolLocked(poolID string, target runtime.SwarmTarget) {
	for _, existing := range h.poolMap[poolID] {
		if existing.SwarmID == target.SwarmID {
			return
		}
	}
	h.poolMap[poolID] = append(h.poolMap[poolID], target)
}

func (h *harness) ReadSwarmState(_ context.Context, swarmID string) (runtime.LiveSwarmState, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.swarms[swarmID]
	if !ok {
		return runtime.LiveSwarmState{}, fmt.Errorf("unknown swarm %q", swarmID)
	}
	if h.onReadState != nil {
		h.onReadState(swarmID, entry)
	}
	return cloneLiveState(entry.live), nil
}

func (h *harness) ReadLiveRevisions(_ context.Context, swarmID string) (contract.LiveRevisionState, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.swarms[swarmID]
	if !ok {
		return contract.LiveRevisionState{}, fmt.Errorf("unknown swarm %q", swarmID)
	}
	if h.onReadRevs != nil {
		h.onReadRevs(swarmID, entry)
	}
	active := make(map[string]bool)
	if entry.live.Frontier != nil {
		for _, al := range entry.live.Frontier.ActiveLeases {
			active[al.TaskName] = true
		}
	}
	gens := make(map[string]uint64, len(entry.live.TaskGenerations))
	for k, v := range entry.live.TaskGenerations {
		gens[k] = v
	}
	return contract.LiveRevisionState{
		PlanHead:        entry.live.PlanHead,
		TaskGenerations: gens,
		ActiveLeases:    active,
		DemandRev:       entry.live.DemandRev,
		WorkforceRev:    entry.live.WorkforceRev,
		PoolRev:         entry.live.PoolRev,
	}, nil
}

func (h *harness) ListSwarmsForPool(_ context.Context, poolID string) ([]runtime.SwarmTarget, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]runtime.SwarmTarget, len(h.poolMap[poolID]))
	copy(out, h.poolMap[poolID])
	return out, nil
}

func (h *harness) ExecuteAction(_ context.Context, swarmID, decisionID string, action contract.Action) (contract.ActionResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.swarms[swarmID]
	if !ok {
		return contract.ActionResult{}, fmt.Errorf("unknown swarm %q", swarmID)
	}
	key := actionLookupKey(swarmID, decisionID, action.ActionID)
	h.execCount[key]++

	if h.onExecute != nil {
		res, handled, err := h.onExecute(swarmID, decisionID, action, entry)
		if err != nil {
			return contract.ActionResult{}, err
		}
		if handled {
			h.byActionKey[key] = res
			h.executed = append(h.executed, executedAction{SwarmID: swarmID, DecisionID: decisionID, Action: action, Result: res})
			return res, nil
		}
	}

	// Default live state mutation honoring Revision 5 pending-launch accounting.
	now := h.clock.NowUTC()
	var addedPending int
	switch action.Kind {
	case contract.ActionWakeMember:
		woken := max(action.Params.ReuseIdleCount, len(action.Params.AssignTaskNames))
		if woken == 0 && action.Params.DeltaSlots > 0 {
			woken = action.Params.DeltaSlots
		}
		if woken == 0 {
			woken = 1
		}
		addedPending = woken
		if entry.live.Workforce.Parked >= woken {
			entry.live.Workforce.Parked -= woken
		}
		entry.live.Workforce.Starting += woken
		if entry.live.Workforce.AdditionalOpenings >= woken {
			entry.live.Workforce.AdditionalOpenings -= woken
		} else {
			entry.live.Workforce.AdditionalOpenings = 0
		}
		if entry.live.Frontier != nil {
			entry.live.Frontier.PendingLaunches += woken
		}
		entry.live.WorkforceRev++
		entry.live.DemandRev++
	case contract.ActionExpand:
		spawn := action.Params.SpawnBatchCount
		if spawn == 0 && action.Params.DeltaSlots > 0 {
			spawn = action.Params.DeltaSlots
		}
		addedPending = spawn
		entry.live.Workforce.Starting += spawn
		if entry.live.Workforce.AdditionalOpenings >= spawn {
			entry.live.Workforce.AdditionalOpenings -= spawn
		} else {
			entry.live.Workforce.AdditionalOpenings = 0
		}
		if entry.live.Frontier != nil {
			entry.live.Frontier.PendingLaunches += spawn
		}
		entry.live.WorkforceRev++
		entry.live.DemandRev++
	case contract.ActionStartVerification:
		spawn := action.Params.SpawnBatchCount
		if spawn == 0 {
			spawn = len(action.Params.ReviewTaskNames)
		}
		if spawn == 0 {
			spawn = 1
		}
		addedPending = spawn
		entry.live.Workforce.Starting += spawn
		if entry.live.Workforce.AdditionalOpenings >= spawn {
			entry.live.Workforce.AdditionalOpenings -= spawn
		} else {
			entry.live.Workforce.AdditionalOpenings = 0
		}
		if entry.live.Frontier != nil {
			entry.live.Frontier.PendingLaunches += spawn
		}
		entry.live.WorkforceRev++
		entry.live.DemandRev++
	case contract.ActionContract:
		entry.live.Workforce.Desired = action.Params.TargetSlots
		entry.live.WorkforceRev++
		entry.live.DemandRev++
	case contract.ActionSplitTask:
		entry.live.PlanHead = entry.live.PlanHead + "-split"
	default:
		entry.live.WorkforceRev++
	}
	h.extraWorkers += addedPending

	pendingNow := 0
	if entry.live.Frontier != nil {
		pendingNow = entry.live.Frontier.PendingLaunches
	}
	res := contract.ActionResult{
		DecisionID:            decisionID,
		ActionID:              action.ActionID,
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            fmt.Sprintf("rcpt-%s-%d", action.Kind, len(h.executed)+1),
		ResultingPlanHead:     entry.live.PlanHead,
		ResultingDemandRev:    entry.live.DemandRev,
		ResultingWorkforceRev: entry.live.WorkforceRev,
		PendingLaunchCount:    pendingNow,
		RecordedAt:            now,
	}
	h.byActionKey[key] = res
	h.executed = append(h.executed, executedAction{SwarmID: swarmID, DecisionID: decisionID, Action: action, Result: res})
	return res, nil
}

func (h *harness) LookupActionResult(_ context.Context, swarmID, decisionID, actionID string) (contract.ActionResult, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.lookupErr != nil {
		return contract.ActionResult{}, false, h.lookupErr
	}
	res, ok := h.byActionKey[actionLookupKey(swarmID, decisionID, actionID)]
	return res, ok, nil
}

func (h *harness) totalExecutions() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.executed)
}

func (h *harness) executionCountFor(swarmID, decisionID, actionID string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.execCount[actionLookupKey(swarmID, decisionID, actionID)]
}

func actionLookupKey(swarmID, decisionID, actionID string) string {
	return swarmID + "|" + decisionID + "|" + actionID
}

func cloneLiveState(s runtime.LiveSwarmState) runtime.LiveSwarmState {
	cp := s
	if s.Frontier != nil {
		f := *s.Frontier
		f.ReadyTasks = append([]contract.ReadyTaskView(nil), s.Frontier.ReadyTasks...)
		f.EligibleReviews = append([]contract.EligibleReviewView(nil), s.Frontier.EligibleReviews...)
		f.BlockedTasks = append([]contract.BlockedTaskView(nil), s.Frontier.BlockedTasks...)
		f.ActiveLeases = append([]contract.ActiveLeaseView(nil), s.Frontier.ActiveLeases...)
		f.SplitCandidates = append([]contract.SplitCandidateHint(nil), s.Frontier.SplitCandidates...)
		cp.Frontier = &f
	}
	if s.TaskGenerations != nil {
		cp.TaskGenerations = make(map[string]uint64, len(s.TaskGenerations))
		for k, v := range s.TaskGenerations {
			cp.TaskGenerations[k] = v
		}
	}
	if s.GraphState != nil {
		gs := s.GraphState.Clone()
		cp.GraphState = &gs
	}
	return cp
}

func findFivePlusSixtyCase(t *testing.T, idx int) contract.GoldenTurnCase {
	t.Helper()
	bundle, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	if idx < 0 || idx >= len(bundle.FivePlusSixty.Cases) {
		t.Fatalf("golden case index %d out of range (%d cases)", idx, len(bundle.FivePlusSixty.Cases))
	}
	return bundle.FivePlusSixty.Cases[idx]
}

func TestEndToEnd_FivePlusSixty_FullExpansion(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)

	dbPath := filepath.Join(t.TempDir(), "runtime.db")
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	// Strip pre-baked Cogito so real Package C cogito.Evaluator runs locally.
	ev := tc.Event
	ev.Cogito = nil

	res, err := svc.ObserveTurnWithResult(ctx, ev)
	if err != nil {
		t.Fatalf("ObserveTurnWithResult: %v", err)
	}
	if res.DecisionStatus != runtime.DecisionSettled {
		t.Fatalf("decision status = %q, want settled", res.DecisionStatus)
	}
	if res.Batch.TargetActive != 65 {
		t.Fatalf("TargetActive = %d, want 65 (5 active + 4 woken + 56 expanded)", res.Batch.TargetActive)
	}
	if err := res.Batch.Dispositions.Validate(); err != nil {
		t.Fatalf("8 dispositions invalid: %v", err)
	}
	if res.Batch.Dispositions.Workforce.Status != contract.DispositionAct {
		t.Fatalf("workforce disposition = %q, want act", res.Batch.Dispositions.Workforce.Status)
	}

	// Verify real Package E (elastic) + Package D (collective) ordered Phase 4 wake
	// strictly before Phase 5 expand, summing to 60 additional starts in one turn.
	var wakeIdx, expandIdx = -1, -1
	var totalNewStarts int
	for i, a := range res.Batch.Actions {
		switch a.Kind {
		case contract.ActionWakeMember:
			wakeIdx = i
			totalNewStarts += a.Params.ReuseIdleCount
		case contract.ActionExpand:
			expandIdx = i
			totalNewStarts += a.Params.SpawnBatchCount
		}
	}
	if wakeIdx < 0 || expandIdx < 0 || wakeIdx >= expandIdx {
		t.Fatalf("expected ActionWakeMember before ActionExpand, got actions=%+v", res.Batch.Actions)
	}
	if totalNewStarts != 60 {
		t.Fatalf("total new starts = %d, want 60 (4 wake + 56 expand)", totalNewStarts)
	}
	if len(res.ActionResults) != len(res.Batch.Actions) {
		t.Fatalf("action results count = %d, want %d", len(res.ActionResults), len(res.Batch.Actions))
	}
	for _, ar := range res.ActionResults {
		if ar.Status != contract.ApplyApplied {
			t.Fatalf("action %s status = %q, want applied", ar.ActionID, ar.Status)
		}
	}

	// Verify Package H evidence projection is populated and privacy-safe.
	ov := svc.Evidence().Overview(0, 10)
	if ov.LatestCard == nil {
		t.Fatalf("expected LatestCard in Package H evidence store")
	}
	if ov.LatestCard.TargetActive != 65 {
		t.Fatalf("evidence card TargetActive = %d, want 65", ov.LatestCard.TargetActive)
	}
	if err := svc.Evidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("evidence AuditAllPublicViews: %v", err)
	}

	// Zero extra inference calls across C and D.
	stats := svc.Stats()
	if stats.ExtraInferenceCalls != 0 || stats.Observer.ExtraLLMCalls != 0 || stats.Collective.ExtraProviderCalls != 0 {
		t.Fatalf("expected 0 extra inference calls, got %+v", stats)
	}
	if stats.TurnsProcessed != 1 {
		t.Fatalf("TurnsProcessed = %d, want 1", stats.TurnsProcessed)
	}
}

func TestEndToEnd_TwentyFourPlusSix_MixedWorkAndReviews(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 1)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "runtime.db"),
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("ObserveTurnWithResult: %v", err)
	}
	if res.Batch.TargetActive != 30 {
		t.Fatalf("TargetActive = %d, want 30 (5 active + 19 workers + 6 independent reviews)", res.Batch.TargetActive)
	}
	if res.Batch.UnusedSlotsExplanation == "" {
		t.Fatalf("expected UnusedSlotsExplanation for 35 unused member slots")
	}

	// Phase 3 verification must precede Phase 5 worker expansion.
	verifyIdx, expandIdx := -1, -1
	var verifyStarts, workerStarts int
	for i, a := range res.Batch.Actions {
		switch a.Kind {
		case contract.ActionStartVerification:
			verifyIdx = i
			verifyStarts += a.Params.SpawnBatchCount
		case contract.ActionExpand:
			expandIdx = i
			workerStarts += a.Params.SpawnBatchCount
		}
	}
	if verifyIdx < 0 || expandIdx < 0 || verifyIdx >= expandIdx {
		t.Fatalf("expected ActionStartVerification (Phase 3) before ActionExpand (Phase 5), got %+v", res.Batch.Actions)
	}
	if verifyStarts != 6 || workerStarts != 19 {
		t.Fatalf("starts = (reviews=%d, workers=%d), want (6, 19)", verifyStarts, workerStarts)
	}
	if res.Batch.Dispositions.Verification.Status != contract.DispositionAct {
		t.Fatalf("verification disposition = %q, want act", res.Batch.Dispositions.Verification.Status)
	}
	if err := svc.Evidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("evidence AuditAllPublicViews: %v", err)
	}
}

type stubPoolOwner struct {
	mu        sync.Mutex
	status    contract.PoolStatusSnapshot
	statusErr error
	events    []contract.PoolEvent
	gapSnap   *contract.PoolStatusSnapshot
	watchSeq  uint64
}

func (p *stubPoolOwner) Submit(context.Context, contract.ExecutionRequest) (contract.SubmitReceipt, error) {
	return contract.SubmitReceipt{}, nil
}
func (p *stubPoolOwner) PublishDemand(context.Context, contract.DemandSpec) (contract.DemandRevisionOutcome, error) {
	return contract.DemandRevisionOutcome{}, nil
}
func (p *stubPoolOwner) Cancel(context.Context, contract.CallerAuthority, contract.ExecutionKey, contract.ReasonCode) (contract.CancelReceipt, error) {
	return contract.CancelReceipt{}, nil
}
func (p *stubPoolOwner) AuthorizeStart(context.Context, contract.StartAuthorizationRequest) (contract.StartAuthorization, error) {
	return contract.StartAuthorization{}, nil
}
func (p *stubPoolOwner) ReportScopeState(context.Context, contract.ScopeStateUpdate) error {
	return nil
}
func (p *stubPoolOwner) CloseHold(context.Context, contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	return contract.TerminalReceipt{}, nil
}
func (p *stubPoolOwner) Status(context.Context) (contract.PoolStatusSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.statusErr != nil {
		return contract.PoolStatusSnapshot{}, p.statusErr
	}
	return p.status, nil
}
func (p *stubPoolOwner) Watch(_ context.Context, _ string, sinceSeq uint64) (contract.WatchBatch, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []contract.PoolEvent
	maxSeq := sinceSeq
	for _, ev := range p.events {
		if ev.Seq > sinceSeq {
			out = append(out, ev)
			if ev.Seq > maxSeq {
				maxSeq = ev.Seq
			}
		}
	}
	return contract.WatchBatch{
		Events:      out,
		NextSeq:     maxSeq,
		GapSnapshot: p.gapSnap,
	}, nil
}

func TestEndToEnd_ParkedRelease_BetweenTurnsAndPoolWatch(t *testing.T) {
	ctx := context.Background()
	bundle, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	parkedFx := bundle.ParkedReviewer
	tc := findFivePlusSixtyCase(t, 3)

	// Start with a parked swarm waiting for capacity release with 1 eligible review.
	snap := tc.Snapshot.Clone()
	snap.SwarmID = "swm-parked-1"
	snap.RootSwarmID = "swm-parked-1"
	snap.Workforce = contract.WorkforceCounts{
		Desired:            0,
		Active:             0,
		Parked:             1,
		AdditionalOpenings: 1,
		MaxMemberSlots:     8,
	}
	snap.Frontier = contract.FrontierSummary{
		EligibleReviews: []contract.EligibleReviewView{
			{
				ReviewID:        "rev-parked-1",
				TaskName:        "task-auth",
				Generation:      1,
				AuthorMember:    "worker-a",
				ProfileID:       "review-small",
				Vector:          contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
				RequiredWitness: 1,
			},
		},
	}
	snap.Pool.PoolID = parkedFx.PoolEnvelope.PoolID
	snap.Pool.PoolIncarnation = parkedFx.PoolEnvelope.PoolIncarnation
	snap.Pool.Free = contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}
	snap.Pool.Envelope = parkedFx.PoolEnvelope.Effective

	h := newHarness(t)
	h.seedFromSnapshot(snap)

	poolOwner := &stubPoolOwner{
		status: contract.PoolStatusSnapshot{
			PoolID:          snap.Pool.PoolID,
			PoolIncarnation: snap.Pool.PoolIncarnation,
			OwnerEpoch:      snap.Pool.OwnerEpoch,
			PoolRev:         snap.PoolRev + 1,
			Capacity:        snap.Pool,
			LastReconcileAt: h.clock.NowUTC(),
		},
		events: []contract.PoolEvent{
			{
				Seq:           1,
				PoolID:        snap.Pool.PoolID,
				OwnerEpoch:    snap.Pool.OwnerEpoch,
				Kind:          "capacity_release",
				OccurredAtUTC: h.clock.NowUTC(),
				Receipt:       &bundle.RaceAndReplay.ValidClosedReceiptA,
			},
		},
	}

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "runtime.db"),
		StateProvider: h,
		Actuator:      h,
		PoolOwner:     poolOwner,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	// Reject calling TriggerNonTurn with a normal model turn phase.
	badEv := tc.Event
	badEv.Phase = contract.PhasePostTurn
	if _, err := svc.TriggerNonTurn(ctx, badEv); !errors.Is(err, runtime.ErrNonTurnTriggerRequired) {
		t.Fatalf("TriggerNonTurn on PhasePostTurn err = %v, want ErrNonTurnTriggerRequired", err)
	}

	// PollPoolOnce consumes the capacity_release PoolEvent and wakes the parked
	// swarm without minting any model turns!
	pollRes, err := svc.PollPoolOnce(ctx, snap.Pool.PoolID)
	if err != nil {
		t.Fatalf("PollPoolOnce: %v", err)
	}
	if pollRes.EventsConsumed != 1 || pollRes.ReceiptsRecorded != 1 {
		t.Fatalf("unexpected poll result: %+v", pollRes)
	}
	if len(pollRes.TriggeredCycles) != 1 {
		t.Fatalf("TriggeredCycles = %d, want 1", len(pollRes.TriggeredCycles))
	}
	cycle := pollRes.TriggeredCycles[0]
	if !cycle.NonTurnTrigger {
		t.Fatalf("expected NonTurnTrigger=true")
	}
	if len(cycle.Batch.Actions) == 0 {
		t.Fatalf("expected parked swarm to dispatch verification on capacity release, got 0 actions")
	}
	if cycle.Batch.Dispositions.Verification.Status != contract.DispositionAct {
		t.Fatalf("verification disposition = %q, want act", cycle.Batch.Dispositions.Verification.Status)
	}

	// Prove zero model turns were minted.
	stats := svc.Stats()
	if stats.TurnsProcessed != 0 || stats.NonTurnTriggers != 1 || stats.Observer.NonTurnTriggers != 1 {
		t.Fatalf("expected 0 model turns and 1 non-turn trigger, got %+v", stats)
	}

	// Second PollPoolOnce is a no-op because cursor persisted at seq=1.
	pollRes2, err := svc.PollPoolOnce(ctx, snap.Pool.PoolID)
	if err != nil {
		t.Fatalf("second PollPoolOnce: %v", err)
	}
	if pollRes2.EventsConsumed != 0 || len(pollRes2.TriggeredCycles) != 0 {
		t.Fatalf("expected cursor idempotency on second poll, got %+v", pollRes2)
	}
}

func TestEndToEnd_BlockedScenarios_CordonMemorySerialAndCoverageGap(t *testing.T) {
	ctx := context.Background()

	t.Run("pool_cordoned_blocks_expansion", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		snap := tc.Snapshot.Clone()
		snap.Pool.Cordoned = true
		snap.Pool.CordonReason = contract.ReasonPoolCordoned

		h := newHarness(t)
		h.seedFromSnapshot(snap)
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "cordon.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if len(res.Batch.Actions) != 0 {
			t.Fatalf("expected 0 actions under cordoned pool, got %+v", res.Batch.Actions)
		}
		if res.Batch.Dispositions.Workforce.Status != contract.DispositionBlocked {
			t.Fatalf("workforce disposition = %q, want blocked", res.Batch.Dispositions.Workforce.Status)
		}
		if res.Batch.Dispositions.Workforce.Reason != contract.ReasonPoolCordoned {
			t.Fatalf("workforce reason = %q, want pool_cordoned", res.Batch.Dispositions.Workforce.Reason)
		}
		if h.totalExecutions() != 0 {
			t.Fatalf("actuator should not execute under cordoned pool, got %d", h.totalExecutions())
		}
	})

	t.Run("memory_bottleneck_12_fit_48_deferred", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 3)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "mem.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if res.Batch.TargetActive != 17 {
			t.Fatalf("TargetActive = %d, want 17 (5 active + 12 memory-fitting)", res.Batch.TargetActive)
		}
		if res.Batch.Dispositions.Resources.Reason != contract.ReasonWaitingMemory {
			t.Fatalf("resources reason = %q, want waiting_memory", res.Batch.Dispositions.Resources.Reason)
		}
	})

	t.Run("serial_restraint_no_expansion", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 2)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "serial.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if len(res.Batch.Actions) != 0 {
			t.Fatalf("expected 0 actions on serial frontier, got %+v", res.Batch.Actions)
		}
		if res.Batch.Dispositions.Workforce.Status != contract.DispositionKeep ||
			res.Batch.Dispositions.Workforce.Reason != contract.ReasonSerialFrontier {
			t.Fatalf("unexpected workforce disposition: %+v", res.Batch.Dispositions.Workforce)
		}
	})

	t.Run("coverage_gap_surfaced_honestly", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 2)
		ev := tc.Event
		ev.MissingHook = true
		ev.CoverageGapReason = contract.ReasonCoverageGap

		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "gap.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		if _, err := svc.ObserveTurnWithResult(ctx, ev); err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		foundGap := false
		for _, cov := range svc.DriverCoverage() {
			if cov.Runtime == ev.Runtime && cov.MemberRole == ev.MemberRole && cov.CoverageGap {
				foundGap = true
			}
		}
		if !foundGap {
			t.Fatalf("expected DriverCoverage to surface explicit coverage gap for (%s,%s)", ev.Runtime, ev.MemberRole)
		}
	})
}

func TestEndToEnd_DuplicateTurns_LiveAndAfterRestart(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)
	dbPath := filepath.Join(t.TempDir(), "dup.db")

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}

	res1, err := svc.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("first ObserveTurnWithResult: %v", err)
	}
	execsAfterFirst := h.totalExecutions()
	if res1.Duplicate || execsAfterFirst == 0 {
		t.Fatalf("first turn should execute actions, got dup=%v execs=%d", res1.Duplicate, execsAfterFirst)
	}

	// Exact duplicate live call.
	res2, err := svc.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("second ObserveTurnWithResult: %v", err)
	}
	if !res2.Duplicate {
		t.Fatalf("expected Duplicate=true on live replay")
	}
	if res2.Batch.DecisionID != res1.Batch.DecisionID {
		t.Fatalf("duplicate returned decision %q, want %q", res2.Batch.DecisionID, res1.Batch.DecisionID)
	}
	if h.totalExecutions() != execsAfterFirst {
		t.Fatalf("duplicate turn caused extra actuator calls: got %d, want %d", h.totalExecutions(), execsAfterFirst)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen service from same SQLite WAL DB and replay same TurnEvent after restart.
	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        dbPath,
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("reopen OpenService: %v", err)
	}
	defer svc2.Close()

	res3, err := svc2.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("post-restart ObserveTurnWithResult: %v", err)
	}
	if !res3.Duplicate {
		t.Fatalf("expected Duplicate=true after restart replay")
	}
	if h.totalExecutions() != execsAfterFirst {
		t.Fatalf("post-restart duplicate caused extra actuator calls: got %d, want %d", h.totalExecutions(), execsAfterFirst)
	}
	if svc2.Stats().DuplicatesSuppressed != 1 {
		t.Fatalf("post-restart DuplicatesSuppressed = %d, want 1", svc2.Stats().DuplicatesSuppressed)
	}
}

func TestEndToEnd_PartialFailure_IndependentAndDependentActions(t *testing.T) {
	ctx := context.Background()

	t.Run("verification_applied_while_expand_rejected", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 1)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)
		h.onExecute = func(swarmID, decisionID string, action contract.Action, entry *swarmStateEntry) (contract.ActionResult, bool, error) {
			if action.Kind == contract.ActionExpand {
				return contract.ActionResult{
					DecisionID: decisionID,
					ActionID:   action.ActionID,
					Status:     contract.ApplyRejected,
					Reason:     contract.ReasonWaitingCapacity,
					RecordedAt: h.clock.NowUTC(),
				}, true, nil
			}
			return contract.ActionResult{}, false, nil
		}

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "partial1.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if !res.PartialFailure || res.DecisionStatus != runtime.DecisionPartialFailure {
			t.Fatalf("expected PartialFailure / DecisionPartialFailure, got partial=%v status=%q", res.PartialFailure, res.DecisionStatus)
		}
		var appliedCount, rejectedCount int
		for _, ar := range res.ActionResults {
			if ar.Status == contract.ApplyApplied {
				appliedCount++
			}
			if ar.Status == contract.ApplyRejected {
				rejectedCount++
			}
		}
		if appliedCount != 1 || rejectedCount != 1 {
			t.Fatalf("expected 1 applied (verification) and 1 rejected (expand), got applied=%d rejected=%d", appliedCount, rejectedCount)
		}

		// Outbox reflects exact durable partial state and does not blindly retry.
		rows, err := svc.Outbox().LoadOutboxActions(ctx, res.Batch.DecisionID)
		if err != nil {
			t.Fatalf("LoadOutboxActions: %v", err)
		}
		if len(rows) != 2 || rows[0].Status != runtime.OutboxApplied || rows[1].Status != runtime.OutboxRejected {
			t.Fatalf("unexpected outbox rows: %+v", rows)
		}
		recSummary, err := svc.RecoverAll(ctx)
		if err != nil {
			t.Fatalf("RecoverAll: %v", err)
		}
		if recSummary.DecisionsReconciled != 0 {
			t.Fatalf("settled partial failure must not be re-dispatched, got %+v", recSummary)
		}
	})

	t.Run("failed_dependency_skips_dependent_but_keeps_independent", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)

		// Custom evaluator producing A (Phase 3 verify), B (Phase 5 expand depending on A),
		// and C (Phase 6 model taper independent of A).
		eval := fixedBatchEvaluator{
			build: func(snap contract.DecisionSnapshot) contract.DecisionBatch {
				digest, _ := snap.CanonicalDigest()
				return contract.DecisionBatch{
					SchemaVersion:     contract.SchemaVersion,
					VocabularyVersion: contract.VocabularyVersion,
					VocabularyDigest:  contract.VocabularyDigest(),
					DecisionID:        "dec-dep-chain-1",
					SnapshotID:        snap.SnapshotID,
					SnapshotDigest:    digest,
					TriggerEventID:    snap.TriggerEventID,
					SwarmID:           snap.SwarmID,
					PolicyVersion:     "test-dep/v1",
					Dispositions:      tc.ExpectedDecision.Dispositions,
					TargetActive:      10,
					ExpectedPlanHead:  snap.PlanHead,
					Actions: []contract.Action{
						{
							ActionID:      "act-a-verify",
							Kind:          contract.ActionStartVerification,
							Dimension:     contract.DimVerification,
							Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
							AuthorityMode: contract.AuthorityAutoApply,
							Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: snap.WorkforceRev},
							Reason:        contract.ReasonOK,
							Params:        contract.ActionParams{SpawnBatchCount: 1},
						},
						{
							ActionID:         "act-b-expand-dep",
							Kind:             contract.ActionExpand,
							Dimension:        contract.DimWorkforce,
							Subject:          contract.ActionSubject{GroupID: "workers-main"},
							AuthorityMode:    contract.AuthorityAutoApply,
							Preconditions:    contract.ActionPreconditions{ExpectedWorkforceRev: snap.WorkforceRev},
							DependsOnActions: []string{"act-a-verify"},
							Reason:           contract.ReasonOK,
							Params:           contract.ActionParams{SpawnBatchCount: 2},
						},
						{
							ActionID:      "act-c-taper-indep",
							Kind:          contract.ActionTaperModel,
							Dimension:     contract.DimModels,
							Subject:       contract.ActionSubject{MemberName: "worker-1"},
							AuthorityMode: contract.AuthorityAutoApply,
							Reason:        contract.ReasonOK,
							Params:        contract.ActionParams{TargetModel: "flash-next"},
						},
					},
					EvaluatedAt:       h.clock.NowUTC(),
					EvaluationLatency: time.Millisecond,
				}
			},
		}

		h.onExecute = func(swarmID, decisionID string, action contract.Action, entry *swarmStateEntry) (contract.ActionResult, bool, error) {
			if action.ActionID == "act-a-verify" {
				return contract.ActionResult{
					DecisionID: decisionID,
					ActionID:   action.ActionID,
					Status:     contract.ApplyRejected,
					Reason:     contract.ReasonWaitingCapacity,
					RecordedAt: h.clock.NowUTC(),
				}, true, nil
			}
			return contract.ActionResult{}, false, nil
		}

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "partial2.db"),
			StateProvider: h,
			Actuator:      h,
			Evaluator:     eval,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if h.executionCountFor(tc.Snapshot.SwarmID, "dec-dep-chain-1", "act-b-expand-dep") != 0 {
			t.Fatalf("dependent action B must not invoke actuator when A fails")
		}
		if h.executionCountFor(tc.Snapshot.SwarmID, "dec-dep-chain-1", "act-c-taper-indep") != 1 {
			t.Fatalf("independent action C must still execute once")
		}
		statusByID := make(map[string]contract.ActionApplyStatus)
		for _, ar := range res.ActionResults {
			statusByID[ar.ActionID] = ar.Status
		}
		if statusByID["act-a-verify"] != contract.ApplyRejected ||
			statusByID["act-b-expand-dep"] != contract.ApplyRejected ||
			statusByID["act-c-taper-indep"] != contract.ApplyApplied {
			t.Fatalf("unexpected dependency isolation results: %+v", statusByID)
		}
	})
}

func TestEndToEnd_OneWriterPerSwarm_AndStaleDecisionRebase(t *testing.T) {
	ctx := context.Background()

	t.Run("concurrent_turns_same_swarm_never_double_spawn", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 4)
		if tc.SecondConcurrentEvent == nil {
			t.Fatalf("expected SecondConcurrentEvent in concurrent race golden case")
		}

		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)

		// Also seed a second independent swarm to verify distinct swarms run concurrently.
		otherSnap := tc.Snapshot.Clone()
		otherSnap.SwarmID = "swm-other-concurrent"
		otherSnap.RootSwarmID = "swm-other-concurrent"
		h.seedFromSnapshot(otherSnap)
		otherEv := tc.Event
		otherEv.EventID = "evt-other-1"
		otherEv.SwarmID = otherSnap.SwarmID
		otherEv.RootSwarmID = otherSnap.RootSwarmID

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "race.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		var wg sync.WaitGroup
		results := make([]runtime.TurnCycleResult, 3)
		errs := make([]error, 3)
		events := []contract.TurnEvent{tc.Event, *tc.SecondConcurrentEvent, otherEv}

		for i, ev := range events {
			wg.Add(1)
			go func(idx int, e contract.TurnEvent) {
				defer wg.Done()
				results[idx], errs[idx] = svc.ObserveTurnWithResult(ctx, e)
			}(i, ev)
		}
		wg.Wait()

		for i, e := range errs {
			if e != nil {
				t.Fatalf("goroutine %d error: %v", i, e)
			}
		}

		// Sum total new starts planned for the racing swarm across BOTH concurrent turns.
		var racingStarts int
		for _, res := range results[:2] {
			for _, a := range res.Batch.Actions {
				racingStarts += plannedStartsOf(a)
			}
		}
		maxAllowed := tc.MaxTotalNewStarts
		if maxAllowed == 0 {
			maxAllowed = 60
		}
		if racingStarts > maxAllowed {
			t.Fatalf("concurrent turns launched %d starts (> %d max allowed)", racingStarts, maxAllowed)
		}
		if racingStarts == 0 {
			t.Fatalf("expected at least one turn to launch work")
		}
	})

	t.Run("post_commit_external_revision_drift_marks_stale_and_rebases", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)

		drifted := false
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "stale.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Faults: &runtime.FaultHooks{
				AfterDecisionCommit: func(_ context.Context, _ runtime.CommittedDecision) error {
					if !drifted {
						drifted = true
						// Simulate external concurrent writer taking 20 slots and bumping WorkforceRev
						// right AFTER SQLite commit, BEFORE dispatch!
						h.mu.Lock()
						entry := h.swarms[tc.Snapshot.SwarmID]
						entry.live.WorkforceRev += 5
						entry.live.Workforce.Starting += 20
						entry.live.Workforce.AdditionalOpenings -= 20
						entry.live.Frontier.PendingLaunches += 20
						h.mu.Unlock()
					}
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if !res.StaleDetected || res.RebasedFromID == "" {
			t.Fatalf("expected dispatch-time stale detection and rebase, got stale=%v rebasedFrom=%q", res.StaleDetected, res.RebasedFromID)
		}
		if res.DecisionStatus != runtime.DecisionSettled {
			t.Fatalf("rebased decision status = %q, want settled", res.DecisionStatus)
		}
		// Original decision's actions must be marked ApplyStale in SQLite outbox (never dispatched!).
		staleRows, err := svc.Outbox().LoadOutboxActions(ctx, res.RebasedFromID)
		if err != nil {
			t.Fatalf("LoadOutboxActions stale decision: %v", err)
		}
		for _, r := range staleRows {
			if r.Status != runtime.OutboxStale || r.Attempts != 0 {
				t.Fatalf("expected stale outbox action with 0 attempts, got %+v", r)
			}
		}
		// Rebased batch only launches the remaining 40 openings (not 60!).
		var launched int
		for _, a := range res.Batch.Actions {
			launched += plannedStartsOf(a)
		}
		if launched > 40 {
			t.Fatalf("rebased batch launched %d starts, want <= 40 remaining openings", launched)
		}
		if svc.Evidence().MetricsSnapshot().ActionResultsByStatus[contract.ApplyStale] == 0 {
			t.Fatalf("expected evidence store to record ApplyStale action results > 0")
		}
	})

	t.Run("pre_commit_external_drift_rebases_before_sqlite_commit", func(t *testing.T) {
		tc := findFivePlusSixtyCase(t, 0)
		h := newHarness(t)
		h.seedFromSnapshot(tc.Snapshot)

		bumpedOnce := false
		h.onReadRevs = func(swarmID string, entry *swarmStateEntry) {
			if !bumpedOnce && swarmID == tc.Snapshot.SwarmID {
				bumpedOnce = true
				entry.live.WorkforceRev += 3
				entry.live.Workforce.Starting += 25
				entry.live.Workforce.AdditionalOpenings -= 25
				entry.live.Frontier.PendingLaunches += 25
			}
		}

		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "pre_commit_rebase.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		if res.RebaseCount != 1 {
			t.Fatalf("RebaseCount = %d, want 1", res.RebaseCount)
		}
		// Only 1 fresh decision committed to SQLite (zero stale decisions committed!).
		decs, err := svc.Outbox().LoadAllDecisions(ctx)
		if err != nil {
			t.Fatalf("LoadAllDecisions: %v", err)
		}
		if len(decs) != 1 {
			t.Fatalf("expected 1 committed decision after pre-commit rebase, got %d", len(decs))
		}
		var launched int
		for _, a := range res.Batch.Actions {
			launched += plannedStartsOf(a)
		}
		if launched > 35 {
			t.Fatalf("rebased pre-commit batch launched %d starts, want <= 35 remaining openings", launched)
		}
	})
}

func TestEndToEnd_GraphRevisionValidatorAndAuthorityGate(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 2)
	snap := tc.Snapshot.Clone()
	snap.Frontier.SerialFrontier = false
	snap.Frontier.ActiveLeases = []contract.ActiveLeaseView{
		{TaskName: "task-active", Generation: 1, MemberName: "worker-1", MemberRole: contract.RoleWorker},
	}
	snap.TaskGenerations = map[string]uint64{
		"task-active": 1,
		"task-ready":  1,
	}

	h := newHarness(t)
	h.seedFromSnapshot(snap)

	// Wire real Package D-graph GraphState + two split candidates:
	// 1. Unsafe split targeting task-active (must be rejected by revision.Validator!)
	// 2. Valid split targeting unleased task-ready (must be validated & emitted!).
	h.mu.Lock()
	entry := h.swarms[snap.SwarmID]
	entry.live.GraphState = &revision.GraphState{
		SwarmID:  snap.SwarmID,
		PlanHead: snap.PlanHead,
		Tasks: map[string]*revision.TaskNode{
			"task-active": {
				Name:       "task-active",
				Generation: 1,
				Status:     revision.StatusLeased,
				OwnedPaths: []string{"pkg/a"},
			},
			"task-ready": {
				Name:       "task-ready",
				Generation: 1,
				Status:     revision.StatusUnclaimed,
				OwnedPaths: []string{"pkg/b"},
			},
		},
	}
	entry.live.CandidateSplits = []contract.SplitSpec{
		{
			ParentTaskName:        "task-active",
			ParentPlanHead:        snap.PlanHead,
			JoinTaskName:          "task-active-join",
			JoinOwner:             "coordinator",
			ReviewPolicyPreserved: true,
			Children: []contract.SplitChildSpec{
				{ChildTaskName: "task-active-1", InputPinDigest: strings.Repeat("a", 64), WritePaths: []string{"pkg/a/x"}, IsolatedOutputSlot: "slot1", AcceptanceCriteria: "pass"},
				{ChildTaskName: "task-active-2", InputPinDigest: strings.Repeat("b", 64), WritePaths: []string{"pkg/a/y"}, IsolatedOutputSlot: "slot2", AcceptanceCriteria: "pass"},
			},
		},
		{
			ParentTaskName:        "task-ready",
			ParentPlanHead:        snap.PlanHead,
			JoinTaskName:          "task-ready-join",
			JoinOwner:             "coordinator",
			ReviewPolicyPreserved: true,
			Children: []contract.SplitChildSpec{
				{ChildTaskName: "task-ready-1", InputPinDigest: strings.Repeat("c", 64), WritePaths: []string{"pkg/b/x"}, IsolatedOutputSlot: "slot3", AcceptanceCriteria: "pass"},
				{ChildTaskName: "task-ready-2", InputPinDigest: strings.Repeat("d", 64), WritePaths: []string{"pkg/b/y"}, IsolatedOutputSlot: "slot4", AcceptanceCriteria: "pass"},
			},
		},
	}
	h.mu.Unlock()

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "graph.db"),
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("ObserveTurnWithResult: %v", err)
	}
	var splitTargets []string
	for _, a := range res.Batch.Actions {
		if a.Kind == contract.ActionSplitTask && a.Params.Split != nil {
			splitTargets = append(splitTargets, a.Params.Split.ParentTaskName)
		}
	}
	if len(splitTargets) != 1 || splitTargets[0] != "task-ready" {
		t.Fatalf("expected revision.Validator to allow only unleased task-ready split, got %v", splitTargets)
	}

	// Verify runtime authority gate blocks auto_apply actions when ActorRole is
	// non-coordinator (RoleWorker) without invoking Actuator.
	h2 := newHarness(t)
	tc0 := findFivePlusSixtyCase(t, 0)
	h2.seedFromSnapshot(tc0.Snapshot)
	autoApplyEval := fixedBatchEvaluator{
		build: func(s contract.DecisionSnapshot) contract.DecisionBatch {
			digest, _ := s.CanonicalDigest()
			return contract.DecisionBatch{
				SchemaVersion:     contract.SchemaVersion,
				VocabularyVersion: contract.VocabularyVersion,
				VocabularyDigest:  contract.VocabularyDigest(),
				DecisionID:        "dec-auth-deny-1",
				SnapshotID:        s.SnapshotID,
				SnapshotDigest:    digest,
				TriggerEventID:    s.TriggerEventID,
				SwarmID:           s.SwarmID,
				PolicyVersion:     "test-auth/v1",
				Dispositions:      tc0.ExpectedDecision.Dispositions,
				TargetActive:      10,
				ExpectedPlanHead:  s.PlanHead,
				Actions: []contract.Action{
					{
						ActionID:      "act-unauth-expand",
						Kind:          contract.ActionExpand,
						Dimension:     contract.DimWorkforce,
						Subject:       contract.ActionSubject{GroupID: "workers-main"},
						AuthorityMode: contract.AuthorityAutoApply,
						Reason:        contract.ReasonOK,
						Params:        contract.ActionParams{SpawnBatchCount: 2},
					},
				},
				EvaluatedAt:       h2.clock.NowUTC(),
				EvaluationLatency: time.Millisecond,
			}
		},
	}
	svcWorker, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "auth_deny.db"),
		StateProvider: h2,
		Actuator:      h2,
		Evaluator:     autoApplyEval,
		ActorRole:     contract.RoleWorker,
		Clock:         h2.clock,
	})
	if err != nil {
		t.Fatalf("OpenService worker: %v", err)
	}
	defer svcWorker.Close()

	authRes, err := svcWorker.ObserveTurnWithResult(ctx, tc0.Event)
	if err != nil {
		t.Fatalf("ObserveTurnWithResult worker: %v", err)
	}
	if h2.totalExecutions() != 0 {
		t.Fatalf("unauthorized auto_apply action must not invoke actuator, got %d", h2.totalExecutions())
	}
	if len(authRes.ActionResults) != 1 || authRes.ActionResults[0].Status != contract.ApplyRejected || authRes.ActionResults[0].Reason != contract.ReasonAuthorityExceeded {
		t.Fatalf("expected authority_exceeded rejection, got %+v", authRes.ActionResults)
	}
}

func plannedStartsOf(a contract.Action) int {
	switch a.Kind {
	case contract.ActionWakeMember:
		if a.Params.ReuseIdleCount > 0 {
			return a.Params.ReuseIdleCount
		}
		if len(a.Params.AssignTaskNames) > 0 {
			return len(a.Params.AssignTaskNames)
		}
		if a.Params.DeltaSlots > 0 {
			return a.Params.DeltaSlots
		}
		return 1
	case contract.ActionExpand, contract.ActionStartVerification:
		if a.Params.SpawnBatchCount > 0 {
			return a.Params.SpawnBatchCount
		}
		if len(a.Params.ReviewTaskNames) > 0 {
			return len(a.Params.ReviewTaskNames)
		}
		return max(0, a.Params.DeltaSlots)
	default:
		return 0
	}
}

func TestNoExtraInferenceOrProviderCalls(t *testing.T) {
	ctx := context.Background()
	tc := findFivePlusSixtyCase(t, 0)

	h := newHarness(t)
	h.seedFromSnapshot(tc.Snapshot)

	// Force degraded local inference to verify fallback still runs deterministically
	// with zero extra provider calls.
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:         filepath.Join(t.TempDir(), "no_llm.db"),
		StateProvider:  h,
		Actuator:       h,
		Clock:          h.clock,
		InferenceModel: failingLocalModel{},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	res, err := svc.ObserveTurnWithResult(ctx, tc.Event)
	if err != nil {
		t.Fatalf("ObserveTurnWithResult: %v", err)
	}
	if !res.Batch.Fallback {
		t.Fatalf("expected degraded inference fallback=true")
	}
	stats := svc.Stats()
	if stats.ExtraInferenceCalls != 0 || stats.Observer.ExtraLLMCalls != 0 || stats.Collective.ExtraProviderCalls != 0 {
		t.Fatalf("extra inference calls must be 0, got %+v", stats)
	}
	if stats.Collective.FallbackCount != 1 {
		t.Fatalf("expected Collective.FallbackCount=1, got %d", stats.Collective.FallbackCount)
	}
	for _, rc := range svc.Evidence().MetricsSnapshot().RuntimeCoverage {
		if rc.ExtraBillableCalls != 0 {
			t.Fatalf("evidence reported non-zero extra billable calls on %+v", rc)
		}
	}

	// Static AST import guard: runtime production files must never import net/http,
	// net/rpc, or external LLM provider clients.
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			for _, banned := range []string{"net/http", "net/rpc", "openai", "anthropic", "genai", "vertex"} {
				if strings.Contains(p, banned) {
					t.Fatalf("production file %s imports forbidden network/provider package %q", name, p)
				}
			}
		}
	}
}

type failingLocalModel struct{}

func (failingLocalModel) ModelVersion() string { return "failing-local/v1" }
func (failingLocalModel) Infer(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
	return collective.InferenceAdvice{}, errors.New("simulated local inference timeout")
}

type fixedBatchEvaluator struct {
	build func(contract.DecisionSnapshot) contract.DecisionBatch
}

func (f fixedBatchEvaluator) PolicyVersion() string { return "test-fixed/v1" }
func (f fixedBatchEvaluator) Evaluate(_ context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, error) {
	return f.build(snap), nil
}

// Keep unused evidence import check satisfied cleanly.
var _ *evidence.Store

type staticTestProber struct {
	mu    sync.Mutex
	calls int
	fn    func(snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error)
}

func (p *staticTestProber) ProbeEligibility(_ context.Context, snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error) {
	p.mu.Lock()
	p.calls++
	fn := p.fn
	p.mu.Unlock()
	if fn != nil {
		return fn(snap, taskNames)
	}
	return nil, nil
}

func (p *staticTestProber) Calls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func TestServiceDeliberativeWiringSingleCommitSeparateCountersAndRestartRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "delib_runtime.db")

	h := newHarness(t)
	env, err := contract.DerivePoolEnvelope("pool-delib-1", "inc-delib-1",
		contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 16384},
		contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 16384},
	)
	if err != nil {
		t.Fatalf("DerivePoolEnvelope: %v", err)
	}
	planHead := strings.Repeat("d", 64)
	snapSeed := contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
		SnapshotID:        "snap-delib-seed",
		TriggerEventID:    "ev-delib-seed",
		TriggerPhase:      contract.PhasePostTurn,
		ObservedAt:        h.clock.NowUTC(),
		BootID:            h.clock.BootID(),
		BootElapsed:       time.Second,
		SwarmID:           "swm-delib-wiring",
		RootSwarmID:       "swm-delib-wiring",
		PlanHead:          planHead,
		TaskGenerations:   map[string]uint64{"t_spec": 1},
		WorkforceRev:      1,
		DemandRev:         1,
		PolicyVersion:     collective.DefaultDeliberativePolicyVersion,
		PoolRev:           1,
		CapabilityRev:     1,
		QuotaRev:          1,
		Workforce: contract.WorkforceCounts{
			Desired: 1, Admitted: 0, Active: 0, Parked: 1, AdditionalOpenings: 1, MaxMemberSlots: 1,
		},
		Frontier: contract.FrontierSummary{
			ReadyTasks: []contract.ReadyTaskView{{
				TaskName:     "t_spec",
				Generation:   1,
				RequiredRole: contract.RoleWorker,
				ProfileID:    "local-worker-default",
				Vector:       contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
				CostTier:     "standard",
			}},
		},
		Pool: contract.PoolCapacitySnapshot{
			PoolID:          "pool-delib-1",
			PoolIncarnation: "inc-delib-1",
			OwnerEpoch:      1,
			Envelope:        env.Effective,
			Used:            contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
			Free:            contract.ResourceVector{CPUMilli: 7000, MemoryMiB: 15360},
		},
		Quota: contract.QuotaSnapshot{
			QuotaRev:           1,
			BudgetRemainingPct: 100,
			QuotaRemainingPct:  100,
		},
		TrustedSource: true,
	}
	h.seedFromSnapshot(snapSeed)

	// Force the wake action on Turn 1 to return a ZeroClaimNoOp without bumping workforceRev.
	h.onExecute = func(swarmID, decisionID string, action contract.Action, entry *swarmStateEntry) (contract.ActionResult, bool, error) {
		if action.Kind == contract.ActionWakeMember || action.Kind == contract.ActionAssignMember {
			return contract.ActionResult{
				DecisionID:         decisionID,
				ActionID:           action.ActionID,
				Status:             contract.ApplyApplied,
				Reason:             contract.ReasonNoChange,
				ReceiptRef:         "assign-idle:0:noop",
				ActualClaimedCount: contract.ClaimCountPtr(0),
				ZeroClaimNoOp:      true,
				RejectionReasons: []contract.PairRejection{{
					TaskName:   "t_spec",
					MemberName: "w1",
					Reason:     contract.EligibilityRejectAgentMismatch,
					Detail:     "worker agent mismatch",
				}},
				RecordedAt: h.clock.NowUTC(),
			}, true, nil
		}
		return contract.ActionResult{}, false, nil
	}

	prober := &staticTestProber{
		fn: func(_ contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error) {
			out := make([]contract.CandidateEligibility, 0, len(taskNames))
			for _, tn := range taskNames {
				out = append(out, contract.CandidateEligibility{
					TaskName: tn,
					TaskGen:  1,
					RejectedPairs: []contract.PairRejection{{
						TaskName:   tn,
						MemberName: "w1",
						Reason:     contract.EligibilityRejectAgentMismatch,
						Detail:     "worker agent mismatch",
					}},
				})
			}
			return out, nil
		},
	}

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:            dbPath,
		StateProvider:     h,
		Actuator:          h,
		EligibilityProber: prober,
		Clock:             h.clock,
		ChallengeDeadline: 250 * time.Millisecond,
		DisableCoalescing: true,
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}

	// Turn 1: Pass 1 proposes wake; actuator reports ZeroClaimNoOp -> recorded in FrontierIndex & SQLite.
	ev1 := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            "ev-delib-1",
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-delib-1",
		SwarmID:            "swm-delib-wiring",
		RootSwarmID:        "swm-delib-wiring",
		MemberName:         "coordinator",
		MemberRole:         contract.RoleCoordinator,
		LogicalTurnID:      "lt-delib-1",
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       1,
		ObservedAt:         h.clock.NowUTC(),
		BootElapsed:        time.Second,
	}
	res1, err := svc.ObserveTurnWithResult(ctx, ev1)
	if err != nil {
		t.Fatalf("Turn 1 ObserveTurnWithResult: %v", err)
	}
	if res1.Batch.Deliberation == nil || res1.Batch.Deliberation.Depth != 1 {
		t.Fatalf("expected Turn 1 single-pass depth=1, got %+v", res1.Batch.Deliberation)
	}
	if prober.Calls() != 0 {
		t.Fatalf("expected 0 prober calls on healthy Turn 1 fast path, got %d", prober.Calls())
	}
	if len(res1.Batch.Actions) == 0 || (res1.Batch.Actions[0].Kind != contract.ActionWakeMember && res1.Batch.Actions[0].Kind != contract.ActionAssignMember) {
		t.Fatalf("expected Turn 1 to propose worker wake/assign, got actions=%+v", res1.Batch.Actions)
	}
	if _, hasPrior := svc.FrontierIndex().HasPriorZeroClaimWake("swm-delib-wiring", planHead, map[string]uint64{"t_spec": 1}); !hasPrior {
		t.Fatalf("expected FrontierIndex to record ZeroClaimNoOp wake outcome after Turn 1")
	}
	stats1 := svc.Stats()
	if stats1.DeliberationPasses != 1 || stats1.StaleRebases != 0 || stats1.ExtraInferenceCalls != 0 {
		t.Fatalf("expected DeliberationPasses=1 StaleRebases=0 ExtraInferenceCalls=0, got %+v", stats1)
	}

	// Simulate restart: close and reopen Service from the SAME SQLite WAL DB and prove
	// FrontierIndex rehydrates prior ZeroClaimNoOp so Turn 2 still runs Pass 2 Challenge.
	if err := svc.Close(); err != nil {
		t.Fatalf("Close before restart: %v", err)
	}

	// Inject pre-visibility interruption on Turn 2 first -> verify zero decision committed on failure.
	failOnce := true
	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:            dbPath,
		StateProvider:     h,
		Actuator:          h,
		EligibilityProber: prober,
		Clock:             h.clock,
		ChallengeDeadline: 250 * time.Millisecond,
		DisableCoalescing: true,
		Faults: &runtime.FaultHooks{
			BeforeDecisionCommit: func(_ context.Context, _ contract.DecisionSnapshot, _ contract.DecisionBatch) error {
				if failOnce {
					failOnce = false
					return errors.New("simulated pre-commit crash")
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("reopen OpenService: %v", err)
	}
	defer svc2.Close()

	if _, hasPrior := svc2.FrontierIndex().HasPriorZeroClaimWake("swm-delib-wiring", planHead, map[string]uint64{"t_spec": 1}); !hasPrior {
		t.Fatalf("expected FrontierIndex to rehydrate prior ZeroClaimNoOp from SQLite WAL on restart")
	}

	// Turn 2a (unchanged WorkforceRev after ZeroClaimNoOp): damping_guard suppresses
	// recursive wake self-trigger immediately in Pass 1 with 0 probes and 0 actions.
	ev2Unchanged := ev1
	ev2Unchanged.EventID = "ev-delib-2a"
	ev2Unchanged.LogicalTurnID = "lt-delib-2a"
	ev2Unchanged.MonotonicSeq = 2
	ev2Unchanged.ObservedAt = h.clock.NowUTC().Add(time.Second)
	ev2Unchanged.BootElapsed = 2 * time.Second

	failOnce = false // allow Turn 2a to commit cleanly first
	res2a, err := svc2.ObserveTurnWithResult(ctx, ev2Unchanged)
	if err != nil {
		t.Fatalf("Turn 2a ObserveTurnWithResult: %v", err)
	}
	if len(res2a.Batch.Actions) != 0 || prober.Calls() != 0 {
		t.Fatalf("expected unchanged state after ZeroClaimNoOp to be dampened with 0 actions and 0 probes, got actions=%+v probes=%d", res2a.Batch.Actions, prober.Calls())
	}

	// Simulate an unrelated WorkforceRev bump (e.g. another peer parked) while
	// t_spec remains ready at the same (planHead, gen=1). Now MaterialChange=true
	// passes damping_guard, so rehydrated HasPriorZeroClaimWake MUST trigger Pass 2.
	h.mu.Lock()
	h.swarms["swm-delib-wiring"].live.WorkforceRev++
	h.mu.Unlock()
	failOnce = true

	ev2 := ev1
	ev2.EventID = "ev-delib-2b"
	ev2.LogicalTurnID = "lt-delib-2b"
	ev2.MonotonicSeq = 3
	ev2.ObservedAt = h.clock.NowUTC().Add(2 * time.Second)
	ev2.BootElapsed = 3 * time.Second

	passesBeforeFault := svc2.Stats().DeliberationPasses
	if _, err := svc2.ObserveTurnWithResult(ctx, ev2); !errors.Is(err, runtime.ErrInterruptedPreVisible) {
		t.Fatalf("expected ErrInterruptedPreVisible on pre-commit fault, got %v", err)
	}
	decsBeforeRetry, err := svc2.Outbox().LoadAllDecisions(ctx)
	if err != nil || len(decsBeforeRetry) != 2 {
		t.Fatalf("pre-commit fault must leave only Turn 1 + Turn 2a decisions durable (want 2, got %d, err=%v)", len(decsBeforeRetry), err)
	}
	if svc2.Stats().DeliberationPasses != passesBeforeFault {
		t.Fatalf("pre-commit fault must not count uncommitted deliberation passes (want %d, got %d)", passesBeforeFault, svc2.Stats().DeliberationPasses)
	}

	// Retry Turn 2b cleanly: Pass 2 Challenge runs EligibilityProber, suppresses redundant wake,
	// commits ONCE atomically, and increments DeliberationPasses by 2 while StaleRebases stays 0!
	res2, err := svc2.ObserveTurnWithResult(ctx, ev2)
	if err != nil {
		t.Fatalf("Turn 2b retry ObserveTurnWithResult: %v", err)
	}
	if res2.Batch.Deliberation == nil || res2.Batch.Deliberation.Depth != 2 || !res2.Batch.Deliberation.ChallengeChanged {
		t.Fatalf("expected Turn 2b Pass 2 Challenge (Depth=2, ChallengeChanged=true), got %+v", res2.Batch.Deliberation)
	}
	if len(res2.Batch.Actions) != 0 {
		t.Fatalf("expected Pass 2 eligibility challenge to suppress redundant zero-claim wake, got %+v", res2.Batch.Actions)
	}
	if prober.Calls() == 0 {
		t.Fatalf("expected EligibilityProber invoked during Pass 2 challenge")
	}
	decsAfterRetry, err := svc2.Outbox().LoadAllDecisions(ctx)
	if err != nil || len(decsAfterRetry) != 3 {
		t.Fatalf("expected single atomic commit per turn (3 total decisions), got %d err=%v", len(decsAfterRetry), err)
	}
	stats2 := svc2.Stats()
	if stats2.DeliberationPasses != passesBeforeFault+2 || stats2.StaleRebases != 0 || stats2.ExtraInferenceCalls != 0 {
		t.Fatalf("expected DeliberationPasses=%d strictly separate from StaleRebases=0, got %+v", passesBeforeFault+2, stats2)
	}
}
