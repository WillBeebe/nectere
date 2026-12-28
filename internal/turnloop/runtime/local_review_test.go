package runtime_test

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

type n04SwarmFixture struct {
	live              runtime.LiveSwarmState
	revs              contract.LiveRevisionState
	targets           map[string]runtime.ResolvedLocalReviewTarget
	admit             *bool
	batchOverride     func(snap contract.DecisionSnapshot) (contract.DecisionBatch, bool)
	authGateErr       error
	execErr           error
	execResult        *contract.ActionResult
	lookupErr         error
	absentProven      map[string]bool
	deliveredReceipts map[string]contract.ActionResult
	receiverMutations atomic.Int64
	sendAttempts      atomic.Int64
	evalCalls         atomic.Int64
	beforeExecHook    func(decisionID, actionID string)
	afterSendHook     func(decisionID, actionID string)
}

type n04TestHost struct {
	mu      sync.Mutex
	swarms  map[string]*n04SwarmFixture
	clock   *contract.FakeClock
	policyV string
	evalErr error
}

func newN04TestHost() *n04TestHost {
	return &n04TestHost{
		swarms:  make(map[string]*n04SwarmFixture),
		clock:   contract.NewFakeClock(time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC), "boot-n04-test"),
		policyV: "n04-test-policy-v1",
	}
}

func (h *n04TestHost) ensureSwarm(swarmID, taskName string, gen uint64, author, witness string) *n04SwarmFixture {
	h.mu.Lock()
	defer h.mu.Unlock()
	if f, ok := h.swarms[swarmID]; ok {
		return f
	}
	vec := contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}
	poolVec := contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192}
	f := &n04SwarmFixture{
		live: runtime.LiveSwarmState{
			SwarmID:         swarmID,
			RootSwarmID:     swarmID,
			PlanHead:        "head-" + swarmID,
			WorkforceRev:    1,
			DemandRev:       1,
			PoolRev:         1,
			CapabilityRev:   1,
			QuotaRev:        1,
			TaskGenerations: map[string]uint64{taskName: gen},
			Workforce: contract.WorkforceCounts{
				Desired: 2, Admitted: 2, Active: 1, Parked: 1, MaxMemberSlots: 4,
			},
			Frontier: &contract.FrontierSummary{
				EligibleReviews: []contract.EligibleReviewView{
					{
						ReviewID:        "rev-" + taskName,
						TaskName:        taskName,
						Generation:      gen,
						AuthorMember:    author,
						ProfileID:       "prof-review",
						Vector:          vec,
						RequiredWitness: 1,
						ActiveWitness:   0,
					},
				},
			},
			Pool: contract.PoolCapacitySnapshot{
				PoolID:          "pool-n04",
				PoolIncarnation: "inc-n04",
				OwnerEpoch:      1,
				Envelope:        poolVec,
				Free:            poolVec,
			},
			Quota: contract.QuotaSnapshot{
				QuotaRev: 1, BudgetRemainingPct: 100, QuotaRemainingPct: 100,
			},
		},
		revs: contract.LiveRevisionState{
			PlanHead:        "head-" + swarmID,
			TaskGenerations: map[string]uint64{taskName: gen},
			ActiveLeases:    map[string]bool{},
			DemandRev:       1,
			WorkforceRev:    1,
			PoolRev:         1,
		},
		targets: map[string]runtime.ResolvedLocalReviewTarget{
			taskName: {
				SwarmID:             swarmID,
				TaskName:            taskName,
				TaskGeneration:      gen,
				TaskReportHash:      "rhash-" + taskName,
				AuthorMember:        author,
				WitnessName:         witness,
				WitnessConvID:       "conv-" + witness,
				WitnessEnrollmentNs: 1001,
				RequiredWitnesses:   []string{witness},
				Independent:         true,
				PendingReviewCount:  1,
			},
		},
		absentProven:      make(map[string]bool),
		deliveredReceipts: make(map[string]contract.ActionResult),
	}
	h.swarms[swarmID] = f
	return f
}

func (h *n04TestHost) ReadSwarmState(_ context.Context, swarmID string) (runtime.LiveSwarmState, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f, ok := h.swarms[swarmID]
	if !ok {
		return runtime.LiveSwarmState{}, runtime.ErrSwarmInactive
	}
	return f.live, nil
}

func (h *n04TestHost) ReadLiveRevisions(_ context.Context, swarmID string) (contract.LiveRevisionState, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f, ok := h.swarms[swarmID]
	if !ok {
		return contract.LiveRevisionState{}, runtime.ErrSwarmInactive
	}
	return contract.LiveRevisionState{
		PlanHead:        f.revs.PlanHead,
		TaskGenerations: cloneUint64Map(f.revs.TaskGenerations),
		ActiveLeases:    cloneBoolMap(f.revs.ActiveLeases),
		DemandRev:       f.revs.DemandRev,
		WorkforceRev:    f.revs.WorkforceRev,
		PoolRev:         f.revs.PoolRev,
	}, nil
}

func (h *n04TestHost) PolicyVersion() string { return h.policyV }

func (h *n04TestHost) Evaluate(_ context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, error) {
	h.mu.Lock()
	f := h.swarms[snap.SwarmID]
	evalErr := h.evalErr
	pol := h.policyV
	h.mu.Unlock()
	if evalErr != nil {
		return contract.DecisionBatch{}, evalErr
	}
	if f != nil {
		f.evalCalls.Add(1)
		h.mu.Lock()
		ov := f.batchOverride
		h.mu.Unlock()
		if ov != nil {
			if custom, use := ov(snap); use {
				return custom, nil
			}
		}
	}
	dig, err := snap.CanonicalDigest()
	if err != nil {
		return contract.DecisionBatch{}, err
	}
	disp := n04BaseDispositions()
	var acts []contract.Action
	noChange := contract.ReasonNoChange
	noChangeExp := "no pending reviews"
	if len(snap.Frontier.ReadyTasks) > 0 {
		rt := snap.Frontier.ReadyTasks[0]
		disp.Workforce = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "expand worker capacity for ready task",
		}
		acts = []contract.Action{
			{
				ActionID:      "act-expand-" + rt.TaskName,
				Kind:          contract.ActionExpand,
				Dimension:     contract.DimWorkforce,
				Subject:       contract.ActionSubject{GroupID: "workers-main"},
				AuthorityMode: contract.AuthorityAutoApply,
				Preconditions: contract.ActionPreconditions{
					ExpectedPlanHead:     snap.PlanHead,
					ExpectedWorkforceRev: snap.WorkforceRev,
					ExpectedDemandRev:    snap.DemandRev,
					ExpectedPoolRev:      snap.PoolRev,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{
					TargetSlots:     snap.Workforce.Desired + 1,
					DeltaSlots:      1,
					SpawnBatchCount: 1,
					ProfileID:       "std",
				},
			},
		}
		noChange = ""
		noChangeExp = ""
	} else if len(snap.Frontier.EligibleReviews) > 0 {
		disp.Verification = contract.DimensionDisposition{
			Dimension: contract.DimVerification,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   "verify reported task",
		}
		rv := snap.Frontier.EligibleReviews[0]
		acts = []contract.Action{
			{
				ActionID:      "act-verify-" + rv.TaskName,
				Kind:          contract.ActionStartVerification,
				Dimension:     contract.DimVerification,
				Subject:       contract.ActionSubject{GroupID: "reviewers-main", TaskName: rv.TaskName},
				AuthorityMode: contract.AuthorityAutoApply,
				Preconditions: contract.ActionPreconditions{
					ExpectedPlanHead:     snap.PlanHead,
					ExpectedTaskGen:      rv.Generation,
					ExpectedWorkforceRev: snap.WorkforceRev,
					ExpectedDemandRev:    snap.DemandRev,
					ExpectedPoolRev:      snap.PoolRev,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{
					ReuseIdleCount:  1,
					ReviewTaskNames: []string{rv.TaskName},
				},
			},
		}
		noChange = ""
		noChangeExp = ""
	}
	return contract.DecisionBatch{
		SchemaVersion:          contract.SchemaVersion,
		VocabularyVersion:      contract.VocabularyVersion,
		VocabularyDigest:       contract.VocabularyDigest(),
		DecisionID:             "dec-" + snap.SwarmID + "-" + snap.TriggerEventID,
		SnapshotID:             snap.SnapshotID,
		SnapshotDigest:         dig,
		TriggerEventID:         snap.TriggerEventID,
		SwarmID:                snap.SwarmID,
		PolicyVersion:          pol,
		Dispositions:           disp,
		TargetActive:           snap.Workforce.Active,
		ExpectedWorkforceRev:   snap.WorkforceRev,
		ExpectedDemandRev:      snap.DemandRev,
		ExpectedPlanHead:       snap.PlanHead,
		Actions:                acts,
		NoChangeReason:         noChange,
		NoChangeExplanation:    noChangeExp,
		UnusedSlotsExplanation: "unused local capacity reserved",
		EvaluatedAt:            snap.ObservedAt,
		EvaluationLatency:      time.Millisecond,
	}, nil
}

func (h *n04TestHost) ResolveLocalReviewTarget(_ context.Context, swarmID string, action contract.Action) (runtime.ResolvedLocalReviewTarget, error) {
	h.mu.Lock()
	f, ok := h.swarms[swarmID]
	h.mu.Unlock()
	if !ok {
		return runtime.ResolvedLocalReviewTarget{}, runtime.ErrSwarmInactive
	}
	tn := action.Subject.TaskName
	if len(action.Params.ReviewTaskNames) > 0 {
		tn = action.Params.ReviewTaskNames[0]
	}
	h.mu.Lock()
	t, found := f.targets[tn]
	h.mu.Unlock()
	if !found {
		return runtime.ResolvedLocalReviewTarget{}, fmt.Errorf("task %q not found", tn)
	}
	cp := t
	cp.RequiredWitnesses = slices.Clone(t.RequiredWitnesses)
	return cp, nil
}

func (h *n04TestHost) AuthorizeAction(_ context.Context, _ string, _ contract.MemberRole, _ contract.DecisionSnapshot, _ contract.Action, _ contract.LiveRevisionState) error {
	return nil
}

func (h *n04TestHost) ExecuteAction(_ context.Context, swarmID, decisionID string, action contract.Action) (contract.ActionResult, error) {
	h.mu.Lock()
	f := h.swarms[swarmID]
	before := f.beforeExecHook
	after := f.afterSendHook
	h.mu.Unlock()

	if before != nil {
		before(decisionID, action.ActionID)
	}
	f.sendAttempts.Add(1)

	h.mu.Lock()
	execErr := f.execErr
	preset := f.execResult
	key := decisionID + "/" + action.ActionID
	now := h.clock.NowUTC()
	already, hasAlready := f.deliveredReceipts[key]
	if execErr == nil && preset == nil {
		res := contract.ActionResult{
			DecisionID: decisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyApplied,
			Reason:     contract.ReasonOK,
			ReceiptRef: "verify:woken=1,spawned=0",
			RecordedAt: now,
		}
		if !hasAlready {
			f.deliveredReceipts[key] = res
			f.receiverMutations.Add(1)
		} else {
			res = already
		}
		h.mu.Unlock()
		if after != nil {
			after(decisionID, action.ActionID)
		}
		return res, nil
	}
	h.mu.Unlock()
	if execErr != nil {
		return contract.ActionResult{}, execErr
	}
	return *preset, nil
}

func (h *n04TestHost) LookupActionResult(_ context.Context, swarmID, decisionID, actionID string) (contract.ActionResult, bool, error) {
	h.mu.Lock()
	f := h.swarms[swarmID]
	lErr := f.lookupErr
	key := decisionID + "/" + actionID
	res, ok := f.deliveredReceipts[key]
	absent := f.absentProven[key]
	now := h.clock.NowUTC()
	h.mu.Unlock()
	if lErr != nil {
		return contract.ActionResult{}, false, lErr
	}
	if ok {
		return res, true, nil
	}
	if absent {
		return contract.ActionResult{}, false, nil
	}
	// Default missing lookup never proves absence (H04).
	return contract.ActionResult{
		DecisionID: decisionID,
		ActionID:   actionID,
		Status:     contract.ApplyUnknown,
		Reason:     contract.ReasonUnknownResult,
		ReceiptRef: "held:unconfirmed",
		RecordedAt: now,
	}, true, nil
}

func (h *n04TestHost) VerifyLocalReviewReceipt(_ context.Context, b runtime.LocalReviewBinding, rc runtime.LocalReviewReceipt) (bool, error) {
	h.mu.Lock()
	f, ok := h.swarms[b.SwarmID]
	if !ok {
		h.mu.Unlock()
		return false, nil
	}
	lErr := f.lookupErr
	res, found := f.deliveredReceipts[b.DecisionID+"/"+b.ActionID]
	h.mu.Unlock()
	if lErr != nil {
		return false, lErr
	}
	if !found || res.Status == contract.ApplyPending || res.Status == contract.ApplyUnknown {
		return false, nil
	}
	want := runtime.LocalReviewReceipt{
		MaterOpID:           b.MaterOpID,
		DecisionID:          b.DecisionID,
		ActionID:            b.ActionID,
		SwarmID:             b.SwarmID,
		TaskName:            b.TaskName,
		TaskGeneration:      b.TaskGeneration,
		WitnessName:         b.WitnessName,
		WitnessConvID:       b.WitnessConvID,
		WitnessEnrollmentNs: b.WitnessEnrollmentNs,
		ClientMessageID:     runtime.ExpectedLocalReviewClientMessageID(b.MaterOpID),
		Status:              res.Status,
		Reason:              res.Reason,
		ReceiptRef:          res.ReceiptRef,
	}
	want.ReceiptDigest = runtime.ComputeLocalReviewReceiptDigest(want)
	if rc.MaterOpID != want.MaterOpID || rc.DecisionID != want.DecisionID || rc.ActionID != want.ActionID ||
		rc.SwarmID != want.SwarmID || rc.TaskName != want.TaskName || rc.TaskGeneration != want.TaskGeneration ||
		rc.WitnessName != want.WitnessName || rc.WitnessConvID != want.WitnessConvID ||
		rc.WitnessEnrollmentNs != want.WitnessEnrollmentNs || rc.ClientMessageID != want.ClientMessageID ||
		rc.Status != want.Status || rc.Reason != want.Reason || rc.ReceiptRef != want.ReceiptRef ||
		rc.ReceiptDigest != want.ReceiptDigest {
		return false, fmt.Errorf("%w: delivered receiver proof mismatch for %s", runtime.ErrReceiptConflict, b.MaterOpID)
	}
	return true, nil
}

func n04BaseDispositions() contract.EightDispositions {
	return contract.EightDispositions{
		Workforce:    contract.DimensionDisposition{Dimension: contract.DimWorkforce, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "ok"},
		Graph:        contract.DimensionDisposition{Dimension: contract.DimGraph, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "ok"},
		Progress:     contract.DimensionDisposition{Dimension: contract.DimProgress, Status: contract.DispositionKeep, Reason: contract.ReasonOK, Summary: "ok"},
		Resources:    contract.DimensionDisposition{Dimension: contract.DimResources, Status: contract.DispositionKeep, Reason: contract.ReasonOK, Summary: "ok"},
		Models:       contract.DimensionDisposition{Dimension: contract.DimModels, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "ok"},
		Verification: contract.DimensionDisposition{Dimension: contract.DimVerification, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "ok"},
		Cooperation:  contract.DimensionDisposition{Dimension: contract.DimCooperation, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "ok"},
		Completion:   contract.DimensionDisposition{Dimension: contract.DimCompletion, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "ok"},
	}
}

func newN04TurnEvent(swarmID, evID string, phase contract.TurnPhase, seq uint64, clk *contract.FakeClock) contract.TurnEvent {
	return contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            evID,
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-n04-test",
		SwarmID:            swarmID,
		RootSwarmID:        swarmID,
		MemberName:         "worker-1",
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "turn-" + evID,
		Phase:              phase,
		MonotonicSeq:       seq,
		ObservedAt:         clk.NowUTC(),
		BootElapsed:        clk.BootElapsed(),
		CoverageGapReason:  contract.ReasonOK,
	}
}

func cloneUint64Map(m map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneBoolMap(m map[string]bool) map[string]bool {
	out := make(map[string]bool, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (h *n04TestHost) openService(t *testing.T, dbPath string, lr *runtime.LocalReviewConfig, epoch uint64, drainOnly bool, faults *runtime.FaultHooks) *runtime.Service {
	t.Helper()
	var own *runtime.OwnershipConfig
	if lr != nil || epoch > 1 || drainOnly {
		own = &runtime.OwnershipConfig{
			OwnerPath:          runtime.OwnerPathLegacy,
			OwnerEpoch:         max(uint64(1), epoch),
			ClaimantID:         fmt.Sprintf("worker-epoch-%d", max(uint64(1), epoch)),
			GraphPin:           h.policyV,
			CandidateDrainOnly: drainOnly,
			LocalReview:        lr,
		}
	}
	svc, err := runtime.OpenService(context.Background(), runtime.Config{
		DBPath:            dbPath,
		StateProvider:     h,
		Actuator:          h,
		Authorizer:        h,
		Evaluator:         h,
		Clock:             h.clock,
		PolicyVersion:     h.policyV,
		DisableCoalescing: true,
		Ownership:         own,
		Faults:            faults,
	})
	if err != nil {
		t.Fatalf("OpenService(%s): %v", dbPath, err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

func (h *n04TestHost) localReviewCfg(swarms ...string) *runtime.LocalReviewConfig {
	return &runtime.LocalReviewConfig{
		Enabled:         true,
		AllowedSwarmIDs: swarms,
		DurableDedup:    true,
		TargetResolver:  h,
		ReceiptVerifier: h,
		AdmitScope: func(_ context.Context, swarmID string, _ contract.TurnEvent, _ contract.DecisionSnapshot) (bool, string, error) {
			h.mu.Lock()
			f := h.swarms[swarmID]
			h.mu.Unlock()
			if f != nil && f.admit != nil {
				return *f.admit, "test admit override", nil
			}
			return true, "", nil
		},
		AuthorizeGate: func(_ context.Context, swarmID string, _ contract.Action, _ contract.DecisionSnapshot) error {
			h.mu.Lock()
			f := h.swarms[swarmID]
			h.mu.Unlock()
			if f != nil && f.authGateErr != nil {
				return f.authGateErr
			}
			return nil
		},
	}
}

func TestN04DefaultOffPreIntakeLegacyAndCutover(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "n04.sqlite")

	// 1. Default Service (Ownership=nil): legacy only, zero candidate bindings.
	h1 := newN04TestHost()
	h1.ensureSwarm("swm-pre", "task-pre", 1, "worker-1", "ver-1")
	svc1 := h1.openService(t, dbPath, nil, 1, false, nil)
	evPre := newN04TurnEvent("swm-pre", "ev-pre-1", contract.PhasePostTurn, 1, h1.clock)
	resPre, err := svc1.ObserveTurnWithResult(ctx, evPre)
	if err != nil {
		t.Fatalf("default legacy ObserveTurnWithResult: %v", err)
	}
	if a, ok, _ := svc1.Outbox().LookupExecutionAssignment(ctx, "swm-pre", evPre.Source, evPre.EventID); !ok || a.OwnerPath != runtime.OwnerPathLegacy {
		t.Fatalf("expected OwnerPathLegacy when default-off, got ok=%v assign=%+v", ok, a)
	}
	if _, hasB, _ := svc1.Outbox().LoadLocalReviewBinding(ctx, resPre.Batch.DecisionID, "act-verify-task-pre"); hasB {
		t.Fatal("default-off must not create local review bindings")
	}
	_ = svc1.Close()

	// 2. Reopen WITH opt-in enabled: pre-existing "swm-pre" stays legacy BEFORE intake,
	// unsupported work on "swm-unsup" also stays legacy BEFORE intake,
	// and supported single-local-review work on "swm-new" enters OwnerPathCandidate!
	h2 := newN04TestHost()
	h2.ensureSwarm("swm-pre", "task-pre", 1, "worker-1", "ver-1")
	fUnsup := h2.ensureSwarm("swm-unsup", "task-u", 1, "worker-1", "ver-1")
	fUnsup.live.Frontier.ReadyTasks = []contract.ReadyTaskView{{TaskName: "impl-1", Generation: 1, RequiredRole: contract.RoleWorker}}
	h2.ensureSwarm("swm-new", "task-1", 1, "worker-1", "ver-1")

	svc2 := h2.openService(t, dbPath, h2.localReviewCfg("swm-pre", "swm-unsup", "swm-new"), 1, false, nil)

	evPre2 := newN04TurnEvent("swm-pre", "ev-pre-2", contract.PhasePostTurn, 2, h2.clock)
	if _, err := svc2.ObserveTurnWithResult(ctx, evPre2); err != nil {
		t.Fatalf("pre-existing swarm under opt-in: %v", err)
	}
	if a, ok, _ := svc2.Outbox().LookupExecutionAssignment(ctx, "swm-pre", evPre2.Source, evPre2.EventID); !ok || a.OwnerPath != runtime.OwnerPathLegacy {
		t.Fatalf("pre-existing swarm must stay legacy before intake, got ok=%v %+v", ok, a)
	}

	evUnsup := newN04TurnEvent("swm-unsup", "ev-unsup", contract.PhasePostTurn, 1, h2.clock)
	if _, err := svc2.ObserveTurnWithResult(ctx, evUnsup); err != nil {
		t.Fatalf("unsupported pre-intake work: %v", err)
	}
	if a, ok, _ := svc2.Outbox().LookupExecutionAssignment(ctx, "swm-unsup", evUnsup.Source, evUnsup.EventID); !ok || a.OwnerPath != runtime.OwnerPathLegacy {
		t.Fatalf("unsupported ready-task work must stay legacy before intake, got ok=%v %+v", ok, a)
	}

	evCand := newN04TurnEvent("swm-new", "ev-cand-1", contract.PhasePostTurn, 1, h2.clock)
	resCand, err := svc2.ObserveTurnWithResult(ctx, evCand)
	if err != nil {
		t.Fatalf("candidate single review: %v", err)
	}
	if a, ok, _ := svc2.Outbox().LookupExecutionAssignment(ctx, "swm-new", evCand.Source, evCand.EventID); !ok || a.OwnerPath != runtime.OwnerPathCandidate {
		t.Fatalf("expected OwnerPathCandidate for single local review, got ok=%v %+v", ok, a)
	}
	b, hasB, err := svc2.Outbox().LoadLocalReviewBinding(ctx, resCand.Batch.DecisionID, "act-verify-task-1")
	if err != nil || !hasB || b.State != "applied" || b.WitnessName != "ver-1" {
		t.Fatalf("expected settled local review binding for ver-1, got hasB=%v err=%v binding=%+v", hasB, err, b)
	}
}

func TestN04PostAssignmentBlockNoLegacyFallback(t *testing.T) {
	ctx := context.Background()
	h := newN04TestHost()
	cases := []struct {
		name    string
		swarmID string
		mutate  func(f *n04SwarmFixture, snap contract.DecisionSnapshot) contract.DecisionBatch
	}{
		{
			name:    "expand_not_allowed",
			swarmID: "swm-blk-expand",
			mutate: func(f *n04SwarmFixture, snap contract.DecisionSnapshot) contract.DecisionBatch {
				b, _ := h.Evaluate(ctx, snap)
				b.Actions = []contract.Action{
					{
						ActionID: "act-expand-bad", Kind: contract.ActionExpand, Dimension: contract.DimWorkforce,
						Subject: contract.ActionSubject{GroupID: "workers-main"}, AuthorityMode: contract.AuthorityAutoApply,
						Reason: contract.ReasonOK, Params: contract.ActionParams{TargetSlots: 2, DeltaSlots: 1, SpawnBatchCount: 1, ProfileID: "std"},
					},
				}
				return b
			},
		},
		{
			name:    "multi_task_piggyback",
			swarmID: "swm-blk-multi-task",
			mutate: func(f *n04SwarmFixture, snap contract.DecisionSnapshot) contract.DecisionBatch {
				b, _ := h.Evaluate(ctx, snap)
				b.Actions[0].Params.ReviewTaskNames = []string{"t1", "t2"}
				b.Actions[0].Subject.TaskName = ""
				return b
			},
		},
		{
			name:    "no_spawn_violation",
			swarmID: "swm-blk-spawn",
			mutate: func(f *n04SwarmFixture, snap contract.DecisionSnapshot) contract.DecisionBatch {
				b, _ := h.Evaluate(ctx, snap)
				b.Actions[0].Params.SpawnBatchCount = 1
				return b
			},
		},
		{
			name:    "spawn_maxint_wrap",
			swarmID: "swm-blk-maxint-spawn",
			mutate: func(f *n04SwarmFixture, snap contract.DecisionSnapshot) contract.DecisionBatch {
				b, _ := h.Evaluate(ctx, snap)
				b.Actions[0].Params.SpawnBatchCount = math.MaxInt
				b.Actions[0].Params.ReuseIdleCount = 1
				return b
			},
		},
		{
			name:    "reuse_maxint_wrap",
			swarmID: "swm-blk-maxint-reuse",
			mutate: func(f *n04SwarmFixture, snap contract.DecisionSnapshot) contract.DecisionBatch {
				b, _ := h.Evaluate(ctx, snap)
				b.Actions[0].Params.SpawnBatchCount = 1
				b.Actions[0].Params.ReuseIdleCount = math.MaxInt
				return b
			},
		},
		{
			name:    "non_independent_target",
			swarmID: "swm-blk-indep",
			mutate: func(f *n04SwarmFixture, snap contract.DecisionSnapshot) contract.DecisionBatch {
				t := f.targets["t1"]
				t.Independent = false
				t.Reason = "author == witness"
				f.targets["t1"] = t
				b, _ := h.Evaluate(ctx, snap)
				return b
			},
		},
	}

	var allow []string
	for _, tc := range cases {
		allow = append(allow, tc.swarmID)
		f := h.ensureSwarm(tc.swarmID, "t1", 1, "worker-1", "ver-1")
		mut := tc.mutate
		f.batchOverride = func(snap contract.DecisionSnapshot) (contract.DecisionBatch, bool) {
			f.batchOverride = nil
			return mut(f, snap), true
		}
	}

	dbPath := filepath.Join(t.TempDir(), "block.sqlite")
	svc := h.openService(t, dbPath, h.localReviewCfg(allow...), 1, false, nil)

	for i, tc := range cases {
		idx := i + 1
		t.Run(tc.name, func(t *testing.T) {
			f := h.swarms[tc.swarmID]
			ev := newN04TurnEvent(tc.swarmID, fmt.Sprintf("ev-blk-%d", idx), contract.PhasePostTurn, 1, h.clock)
			res, err := svc.ObserveTurnWithResult(ctx, ev)
			if !errors.Is(err, runtime.ErrCandidateDutyBlocked) {
				t.Fatalf("expected ErrCandidateDutyBlocked, got err=%v res=%+v", err, res)
			}
			if f.sendAttempts.Load() != 0 || f.receiverMutations.Load() != 0 {
				t.Fatalf("blocked duty must never mutate or execute, got sends=%d recv=%d", f.sendAttempts.Load(), f.receiverMutations.Load())
			}
			a, ok, _ := svc.Outbox().LookupExecutionAssignment(ctx, tc.swarmID, ev.Source, ev.EventID)
			if !ok || a.OwnerPath != runtime.OwnerPathCandidate {
				t.Fatalf("must remain OwnerPathCandidate without falling through to legacy, got ok=%v %+v", ok, a)
			}
			// Replay MUST stay blocked with zero legacy fallback or second executor.
			if _, repErr := svc.ObserveTurnWithResult(ctx, ev); !errors.Is(repErr, runtime.ErrCandidateDutyBlocked) {
				t.Fatalf("replay expected ErrCandidateDutyBlocked, got %v", repErr)
			}
			if f.sendAttempts.Load() != 0 || f.receiverMutations.Load() != 0 {
				t.Fatalf("replay of blocked duty must never execute")
			}
		})
	}
}

func TestN04RuntimeT04ToT08(t *testing.T) {
	ctx := context.Background()
	h := newN04TestHost()
	swarmID := "swm-t04-t08"
	f := h.ensureSwarm(swarmID, "task-t", 1, "worker-1", "ver-1")
	dbPath := filepath.Join(t.TempDir(), "t04-t08.sqlite")

	// T04: Lose commit reply (AfterDecisionCommit) -> reopen under epoch=2 ->
	// durable trigger lookup returns committed decision without re-evaluating.
	commitLost := true
	svc1 := h.openService(t, dbPath, h.localReviewCfg(swarmID), 1, false, &runtime.FaultHooks{
		AfterDecisionCommit: func(_ context.Context, _ runtime.CommittedDecision) error {
			if commitLost {
				return errors.New("lost commit reply")
			}
			return nil
		},
	})
	ev := newN04TurnEvent(swarmID, "ev-t04", contract.PhasePostTurn, 1, h.clock)
	if _, err := svc1.ObserveTurnWithResult(ctx, ev); !errors.Is(err, runtime.ErrInterruptedPostVisible) {
		t.Fatalf("T04 expected ErrInterruptedPostVisible, got %v", err)
	}
	evalsAtT04 := f.evalCalls.Load()
	_ = svc1.Close()

	commitLost = false
	svc2 := h.openService(t, dbPath, h.localReviewCfg(swarmID), 2, false, nil)
	decFound, hasDec, err := svc2.Outbox().LookupDecisionByTrigger(ctx, swarmID, ev.Source, ev.EventID)
	if err != nil || !hasDec || len(decFound.Batch.Actions) != 1 {
		t.Fatalf("T04 durable lookup failed: hasDec=%v err=%v dec=%+v", hasDec, err, decFound)
	}
	binding, hasB, err := svc2.Outbox().LoadLocalReviewBinding(ctx, decFound.DecisionID, decFound.Batch.Actions[0].ActionID)
	if err != nil || !hasB || binding.MaterOpID == "" {
		t.Fatalf("T04 expected durable binding & MaterOpID, got hasB=%v err=%v b=%+v", hasB, err, binding)
	}

	// T05: Claim, mark sending, receiver durably applies, crash sender BEFORE recording reply!
	svcCrash := h.openService(t, dbPath, h.localReviewCfg(swarmID), 2, false, &runtime.FaultHooks{
		AfterActuatorBeforePersist: func(_ context.Context, _ contract.ActionResult) error {
			return errors.New("crash before sender persists reply")
		},
	})
	_, err = svcCrash.ReconcileOutbox(ctx, swarmID)
	if !errors.Is(err, runtime.ErrInterruptedInFlight) {
		t.Fatalf("T05 expected ErrInterruptedInFlight, got %v", err)
	}
	if f.receiverMutations.Load() != 1 {
		t.Fatalf("T05 expected 1 durable receiver change, got %d", f.receiverMutations.Load())
	}
	rowsMid, _ := svcCrash.Outbox().LoadOutboxActions(ctx, decFound.DecisionID)
	if len(rowsMid) != 1 || rowsMid[0].Status != runtime.OutboxCandidateSending {
		t.Fatalf("T05 expected candidate_sending in outbox before recovery, got %+v", rowsMid)
	}
	_ = svcCrash.Close()

	// T06: Uncertain / unavailable lookup twice -> stays HELD (OutboxCandidateSending + MappingHeld),
	// sends stay 1, NO replacement wake, NO OutboxUnknown!
	h.mu.Lock()
	savedReceipts := f.deliveredReceipts
	f.deliveredReceipts = make(map[string]contract.ActionResult)
	f.lookupErr = errors.New("receiver lookup unavailable")
	h.mu.Unlock()

	svcT06 := h.openService(t, dbPath, h.localReviewCfg(swarmID), 3, false, nil)
	for pass := 0; pass < 2; pass++ {
		recSum, rErr := svcT06.ReconcileOutbox(ctx, swarmID)
		if rErr != nil {
			t.Fatalf("T06 pass %d ReconcileOutbox err=%v", pass, rErr)
		}
		if recSum.ActionsHeld == 0 || recSum.ActionsMarkedUnknown != 0 {
			t.Fatalf("T06 pass %d must hold cleanly without OutboxUnknown, got %+v", pass, recSum)
		}
	}
	if f.sendAttempts.Load() != 1 {
		t.Fatalf("T06 sends must stay 1 while held, got %d", f.sendAttempts.Load())
	}
	bHeld, _, _ := svcT06.Outbox().LoadLocalReviewBinding(ctx, decFound.DecisionID, binding.ActionID)
	mHeld, _, _ := svcT06.Outbox().LoadActionOperationMapping(ctx, decFound.DecisionID, binding.ActionID)
	if bHeld.State != "held" || mHeld.State != runtime.MappingHeld || bHeld.MaterOpID != binding.MaterOpID {
		t.Fatalf("T06 expected held state with identical binding/MaterOpID, got b=%+v m=%+v", bHeld, mHeld)
	}

	// T07: Verified applied receipt closes once; duplicate identical receipt is harmless;
	// contradictory receipt is quarantined!
	h.mu.Lock()
	f.lookupErr = nil
	f.deliveredReceipts = savedReceipts
	h.mu.Unlock()

	goodReceipt := runtime.LocalReviewReceipt{
		MaterOpID:           binding.MaterOpID,
		DecisionID:          decFound.DecisionID,
		ActionID:            binding.ActionID,
		SwarmID:             swarmID,
		TaskName:            "task-t",
		TaskGeneration:      1,
		WitnessName:         "ver-1",
		WitnessConvID:       "conv-ver-1",
		WitnessEnrollmentNs: binding.WitnessEnrollmentNs,
		ClientMessageID:     runtime.ExpectedLocalReviewClientMessageID(binding.MaterOpID),
		Status:              contract.ApplyApplied,
		Reason:              contract.ReasonOK,
		ReceiptRef:          "verify:woken=1,spawned=0",
		RecordedAtUTC:       h.clock.NowUTC(),
	}
	goodReceipt.ReceiptDigest = runtime.ComputeLocalReviewReceiptDigest(goodReceipt)
	if err := svcT06.SettleVerifiedLocalReviewReceipt(ctx, goodReceipt); err != nil {
		t.Fatalf("T07 first verified receipt failed: %v", err)
	}
	// Repeat exact duplicate receipt -> idempotent nil.
	if err := svcT06.SettleVerifiedLocalReviewReceipt(ctx, goodReceipt); err != nil {
		t.Fatalf("T07 duplicate verified receipt must be idempotent, got %v", err)
	}
	// Contradictory receipt -> ErrReceiptConflict AND preserves verified terminal accounting!
	badReceipt := goodReceipt
	badReceipt.Status = contract.ApplyRejected
	badReceipt.ReceiptRef = "contradictory-reject"
	badReceipt.ReceiptDigest = runtime.ComputeLocalReviewReceiptDigest(badReceipt)
	if err := svcT06.SettleVerifiedLocalReviewReceipt(ctx, badReceipt); !errors.Is(err, runtime.ErrReceiptConflict) {
		t.Fatalf("T07 expected ErrReceiptConflict on contradictory receipt, got %v", err)
	}
	// Omitted digest/decision/action/client ID repeats must also fail and preserve terminal state.
	for _, tc := range []struct {
		name string
		mut  func(*runtime.LocalReviewReceipt)
	}{
		{"blank_digest", func(r *runtime.LocalReviewReceipt) { r.ReceiptDigest = "" }},
		{"wrong_digest", func(r *runtime.LocalReviewReceipt) { r.ReceiptDigest = "deadbeef" }},
		{"blank_decision", func(r *runtime.LocalReviewReceipt) { r.DecisionID = "" }},
		{"blank_action", func(r *runtime.LocalReviewReceipt) { r.ActionID = "" }},
		{"blank_client_id", func(r *runtime.LocalReviewReceipt) { r.ClientMessageID = "" }},
		{"wrong_witness", func(r *runtime.LocalReviewReceipt) { r.WitnessName = "ver-other" }},
	} {
		cand := goodReceipt
		tc.mut(&cand)
		if err := svcT06.SettleVerifiedLocalReviewReceipt(ctx, cand); !errors.Is(err, runtime.ErrReceiptConflict) {
			t.Fatalf("T07 %s expected ErrReceiptConflict, got %v", tc.name, err)
		}
	}
	bTerm, _, _ := svcT06.Outbox().LoadLocalReviewBinding(ctx, decFound.DecisionID, binding.ActionID)
	mTerm, _, _ := svcT06.Outbox().LoadActionOperationMapping(ctx, decFound.DecisionID, binding.ActionID)
	rTerm, _, _ := svcT06.Outbox().LoadOutboxAction(ctx, decFound.DecisionID, binding.ActionID)
	dTerm, _, _ := svcT06.Outbox().LoadDecision(ctx, decFound.DecisionID)
	if bTerm.State != "applied" || bTerm.ReceiptDigest != goodReceipt.ReceiptDigest ||
		mTerm.State != runtime.MappingApplied || rTerm.Status != runtime.OutboxApplied ||
		dTerm.Status != runtime.DecisionSettled {
		t.Fatalf("T07 conflicting repeats must preserve verified terminal accounting, got b=%+v m=%+v out=%s dec=%s",
			bTerm, mTerm, rTerm.Status, dTerm.Status)
	}

	// T08: Upgrade policy/graph & replay original trigger -> zero new eval/send, bindings retained!
	_ = svcT06.Close()
	h.mu.Lock()
	h.policyV = "n04-test-policy-v2"
	h.mu.Unlock()
	svcT08 := h.openService(t, dbPath, h.localReviewCfg(swarmID), 4, false, nil)
	repRes, err := svcT08.ObserveTurnWithResult(ctx, ev)
	if err != nil || !repRes.Duplicate || f.evalCalls.Load() != evalsAtT04 || f.sendAttempts.Load() != 1 {
		t.Fatalf("T08 replay must deduplicate with 0 extra evals/sends (evals=%d/%d sends=%d), got err=%v rep=%+v",
			f.evalCalls.Load(), evalsAtT04, f.sendAttempts.Load(), err, repRes)
	}
}

func TestN04RuntimeH01ToH12AndRollbackPendingReceipt(t *testing.T) {
	ctx := context.Background()

	// H01: Concurrent intake & dispatch race + capacity check.
	t.Run("H01_ConcurrentIntakeAndDispatchRace", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-h01", "t1", 1, "worker-1", "ver-1")
		svc := h.openService(t, filepath.Join(t.TempDir(), "h01.sqlite"), h.localReviewCfg("swm-h01"), 1, false, nil)
		ev := newN04TurnEvent("swm-h01", "ev-h01", contract.PhasePostTurn, 1, h.clock)
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := svc.ObserveTurnWithResult(ctx, ev)
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for e := range errs {
			if e != nil {
				t.Fatalf("H01 concurrent duplicate err: %v", e)
			}
		}
		if f.sendAttempts.Load() != 1 || f.receiverMutations.Load() != 1 {
			t.Fatalf("H01 expected single winner (sends=1 recv=1), got sends=%d recv=%d", f.sendAttempts.Load(), f.receiverMutations.Load())
		}
	})

	// H02 & H09: Crash before/after commit and PlanHead drift rebase.
	t.Run("H02_H09_CrashPointsAndPlanHeadRebase", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-h02", "t1", 1, "worker-1", "ver-1")
		dbPath := filepath.Join(t.TempDir(), "h02.sqlite")
		svc1 := h.openService(t, dbPath, h.localReviewCfg("swm-h02"), 1, false, &runtime.FaultHooks{
			BeforeDecisionCommit: func(_ context.Context, _ contract.DecisionSnapshot, _ contract.DecisionBatch) error {
				return errors.New("crash pre-commit")
			},
		})
		ev := newN04TurnEvent("swm-h02", "ev-h02", contract.PhasePostTurn, 1, h.clock)
		if _, err := svc1.ObserveTurnWithResult(ctx, ev); !errors.Is(err, runtime.ErrInterruptedPreVisible) {
			t.Fatalf("H02 pre-commit expected ErrInterruptedPreVisible, got %v", err)
		}
		if f.sendAttempts.Load() != 0 {
			t.Fatalf("H02 expected 0 sends before commit")
		}
		_ = svc1.Close()

		// Advance PlanHead cleanly between commit and dispatch to verify H09 rebase.
		var rebasedOnce atomic.Bool
		svc2 := h.openService(t, dbPath, h.localReviewCfg("swm-h02"), 1, false, &runtime.FaultHooks{
			AfterDecisionCommit: func(_ context.Context, _ runtime.CommittedDecision) error {
				if rebasedOnce.CompareAndSwap(false, true) {
					h.mu.Lock()
					f.live.PlanHead = "head-swm-h02-ext"
					f.revs.PlanHead = "head-swm-h02-ext"
					h.mu.Unlock()
				}
				return nil
			},
		})
		res, err := svc2.ObserveTurnWithResult(ctx, ev)
		if err != nil || !res.StaleDetected || res.RebaseCount != 1 || f.receiverMutations.Load() != 1 {
			t.Fatalf("H09 expected 1 rebase settling cleanly, got err=%v res=%+v recv=%d", err, res, f.receiverMutations.Load())
		}
	})

	// H03: Extra witness added OR TaskGeneration advanced between plan/commit and dispatch.
	t.Run("H03_ExtraWitnessAndStaleGenAtClaimBoundary", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-h03", "t1", 1, "worker-1", "ver-1")
		dbPath := filepath.Join(t.TempDir(), "h03.sqlite")
		svc1 := h.openService(t, dbPath, h.localReviewCfg("swm-h03"), 1, false, &runtime.FaultHooks{
			AfterDecisionCommit: func(_ context.Context, _ runtime.CommittedDecision) error {
				return errors.New("pause right after commit")
			},
		})
		ev := newN04TurnEvent("swm-h03", "ev-h03", contract.PhasePostTurn, 1, h.clock)
		if _, err := svc1.ObserveTurnWithResult(ctx, ev); !errors.Is(err, runtime.ErrInterruptedPostVisible) {
			t.Fatalf("expected post-visible pause, got %v", err)
		}
		_ = svc1.Close()

		// Mutate target: add second witness before recovery claim!
		h.mu.Lock()
		tSpec := f.targets["t1"]
		tSpec.RequiredWitnesses = []string{"ver-1", "ver-2"}
		f.targets["t1"] = tSpec
		h.mu.Unlock()

		svc2 := h.openService(t, dbPath, h.localReviewCfg("swm-h03"), 2, false, nil)
		sum, err := svc2.ReconcileOutbox(ctx, "swm-h03")
		if err != nil || sum.ActionsFailed != 1 || f.sendAttempts.Load() != 0 || f.receiverMutations.Load() != 0 {
			t.Fatalf("H03 expanded witness must reject before ExecuteAction (sends=0), got err=%v sum=%+v sends=%d",
				err, sum, f.sendAttempts.Load())
		}
	})

	// H04 & H05: Hold by default when unconfirmed; ProvenAbsent + DurableDedup retries same ID (recv==1);
	// stale gate holds without retry.
	t.Run("H04_H05_DefaultHoldVsProvenAbsentReplay", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-h04", "t1", 1, "worker-1", "ver-1")
		f.execErr = errors.New("transient transport loss")
		dbPath := filepath.Join(t.TempDir(), "h04.sqlite")
		svc := h.openService(t, dbPath, h.localReviewCfg("swm-h04"), 1, false, nil)
		ev := newN04TurnEvent("swm-h04", "ev-h04", contract.PhasePostTurn, 1, h.clock)
		res, err := svc.ObserveTurnWithResult(ctx, ev)
		if err != nil || res.DecisionStatus != runtime.DecisionCandidateCommitted {
			t.Fatalf("H04 unconfirmed failure must stay open candidate_committed (held), got err=%v st=%s", err, res.DecisionStatus)
		}
		// Unconfirmed missing lookup holds (does NOT retry!).
		sumHold, err := svc.ReconcileOutbox(ctx, "swm-h04")
		if err != nil || sumHold.ActionsHeld == 0 || f.sendAttempts.Load() != 1 {
			t.Fatalf("H04 ordinary missing lookup must hold without retry (sends=1), got err=%v sum=%+v sends=%d", err, sumHold, f.sendAttempts.Load())
		}

		// Now receiver proves absence AND DurableDedup=false -> STILL holds (H05)!
		_ = svc.Close()
		h.mu.Lock()
		f.absentProven[res.Batch.DecisionID+"/act-verify-t1"] = true
		f.execErr = nil
		h.mu.Unlock()
		lrNoDedup := h.localReviewCfg("swm-h04")
		lrNoDedup.DurableDedup = false
		svcNoDedup := h.openService(t, dbPath, lrNoDedup, 2, false, nil)
		sumNoDedup, err := svcNoDedup.ReconcileOutbox(ctx, "swm-h04")
		if err != nil || sumNoDedup.ActionsHeld == 0 || f.sendAttempts.Load() != 1 {
			t.Fatalf("H05 without DurableDedup must hold even on ProvenAbsent, got err=%v sum=%+v sends=%d", err, sumNoDedup, f.sendAttempts.Load())
		}
		_ = svcNoDedup.Close()

		// Now DurableDedup=true + fresh gates -> same-ID retry succeeds with 1 receiver mutation!
		svcRetry := h.openService(t, dbPath, h.localReviewCfg("swm-h04"), 3, false, nil)
		sumRetry, err := svcRetry.ReconcileOutbox(ctx, "swm-h04")
		if err != nil || f.sendAttempts.Load() != 2 || f.receiverMutations.Load() != 1 || sumRetry.ActionsDispatched != 1 {
			t.Fatalf("H05 with ProvenAbsent+DurableDedup expected same-ID retry -> 1 recv mutation, got err=%v sum=%+v sends=%d recv=%d",
				err, sumRetry, f.sendAttempts.Load(), f.receiverMutations.Load())
		}
	})

	// H06: Revoke gate/auth while held -> late verified receipt closes old operation WITHOUT new send.
	t.Run("H06_RevokedGateStillAcceptsLateVerifiedReceipt", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-h06", "t1", 1, "worker-1", "ver-1")
		f.lookupErr = errors.New("lookup temporarily unreachable")
		dbPath := filepath.Join(t.TempDir(), "h06.sqlite")
		svc := h.openService(t, dbPath, h.localReviewCfg("swm-h06"), 1, false, &runtime.FaultHooks{
			AfterActuatorBeforePersist: func(_ context.Context, _ contract.ActionResult) error {
				return errors.New("lost reply after receiver apply")
			},
		})
		ev := newN04TurnEvent("swm-h06", "ev-h06", contract.PhasePostTurn, 1, h.clock)
		_, _ = svc.ObserveTurnWithResult(ctx, ev)
		_ = svc.Close()

		svc2 := h.openService(t, dbPath, h.localReviewCfg("swm-h06"), 2, false, nil)
		_, _ = svc2.ReconcileOutbox(ctx, "swm-h06")

		// Now REVOKE live authorization gate, restore receiver lookup (no new send permitted!).
		h.mu.Lock()
		f.authGateErr = fmt.Errorf("%w: sponsor revoked", contract.ErrAuthorityDenied)
		f.lookupErr = nil
		h.mu.Unlock()

		sum, err := svc2.ReconcileOutbox(ctx, "swm-h06")
		if err != nil || sum.ActionsReconciledByID != 1 || f.sendAttempts.Load() != 1 || f.receiverMutations.Load() != 1 {
			t.Fatalf("H06 late verified receipt must close old held op once even when new auth fails, got err=%v sum=%+v sends=%d recv=%d",
				err, sum, f.sendAttempts.Load(), f.receiverMutations.Load())
		}
		// New turn after revocation stays denied!
		evNew := newN04TurnEvent("swm-h06", "ev-h06-new", contract.PhasePostTurn, 2, h.clock)
		resNew, err := svc2.ObserveTurnWithResult(ctx, evNew)
		if err != nil || len(resNew.ActionResults) != 1 || resNew.ActionResults[0].Status != contract.ApplyRejected {
			t.Fatalf("H06 new turn must remain revoked/rejected, got err=%v res=%+v", err, resNew)
		}
	})

	// H07, H10, H11: Pending observation, cancelled client, reopen with new version, close clean.
	t.Run("H07_H10_H11_PendingCancelAndCleanClose", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-h10", "t1", 1, "worker-1", "ver-1")
		h.ensureSwarm("swm-other", "t2", 1, "worker-2", "ver-2")
		f.execResult = &contract.ActionResult{
			Status: contract.ApplyPending, Reason: contract.ReasonOK,
			ReceiptRef: "pending-async", RecordedAt: h.clock.NowUTC(),
		}
		dbPath := filepath.Join(t.TempDir(), "h10.sqlite")
		svc1 := h.openService(t, dbPath, h.localReviewCfg("swm-h10", "swm-other"), 1, false, nil)
		ev := newN04TurnEvent("swm-h10", "ev-h10", contract.PhasePostTurn, 1, h.clock)
		res, err := svc1.ObserveTurnWithResult(ctx, ev)
		if err != nil || res.DecisionStatus != runtime.DecisionCandidateCommitted {
			t.Fatalf("H07/H10 expected pending open decision, got err=%v res=%+v", err, res)
		}

		// H11: cancelled client on second scope fails closed, distinct scope works cleanly!
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		if _, cErr := svc1.ObserveTurnWithResult(cancelCtx, newN04TurnEvent("swm-other", "ev-cancel", contract.PhasePostTurn, 1, h.clock)); cErr == nil {
			t.Fatal("H11 expected canceled context error")
		}
		if resOK, err := svc1.ObserveTurnWithResult(ctx, newN04TurnEvent("swm-other", "ev-ok", contract.PhasePostTurn, 1, h.clock)); err != nil || resOK.DecisionStatus != runtime.DecisionSettled {
			t.Fatalf("H11 unaffected scope must succeed, got err=%v res=%+v", err, resOK)
		}
		_ = svc1.Close()

		// H10: restart with new host policy version; pending receiver transitions to applied cleanly!
		h.mu.Lock()
		h.policyV = "n04-test-policy-v2"
		f.execResult = nil
		f.deliveredReceipts[res.Batch.DecisionID+"/act-verify-t1"] = contract.ActionResult{
			DecisionID: res.Batch.DecisionID, ActionID: "act-verify-t1",
			Status: contract.ApplyApplied, Reason: contract.ReasonOK,
			ReceiptRef: "verify:woken=1,spawned=0", RecordedAt: h.clock.NowUTC(),
		}
		h.mu.Unlock()
		svc2 := h.openService(t, dbPath, h.localReviewCfg("swm-h10", "swm-other"), 2, false, nil)
		sum, err := svc2.ReconcileOutbox(ctx, "swm-h10")
		if err != nil || sum.ActionsReconciledByID != 1 {
			t.Fatalf("H10 restart receipt reconciliation failed: err=%v sum=%+v", err, sum)
		}
	})

	// H08 & H12 & Rollback with Pending Receipt:
	// Evicted/closed settled ID prevents double send; rollback to CandidateDrainOnly/Legacy
	// with a pending held receipt PROVES a second sender cannot start on that duty!
	t.Run("H08_H12_RollbackWithPendingReceiptRefusesSecondSender", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-rb", "t-rb", 1, "worker-1", "ver-1")
		f.lookupErr = errors.New("lookup unavailable during rollback window")
		dbPath := filepath.Join(t.TempDir(), "rollback.sqlite")

		svc1 := h.openService(t, dbPath, h.localReviewCfg("swm-rb"), 1, false, &runtime.FaultHooks{
			AfterActuatorBeforePersist: func(_ context.Context, _ contract.ActionResult) error {
				return errors.New("lost reply before sender persist")
			},
		})
		ev1 := newN04TurnEvent("swm-rb", "ev-rb-1", contract.PhasePostTurn, 1, h.clock)
		_, _ = svc1.ObserveTurnWithResult(ctx, ev1)
		_ = svc1.Close()

		// Roll back to CandidateDrainOnly=true (LocalReview disabled -> new work stays Legacy).
		lrOff := &runtime.LocalReviewConfig{Enabled: false, DurableDedup: true, TargetResolver: h, ReceiptVerifier: h}
		svcRollback := h.openService(t, dbPath, lrOff, 2, true, nil)

		// Drain holds the pending receipt open (lookup still unavailable).
		drainSum, err := svcRollback.DrainCandidateOutbox(ctx, "swm-rb")
		if err != nil || drainSum.ActionsHeld == 0 {
			t.Fatalf("rollback drain must hold open receipt, got err=%v sum=%+v", err, drainSum)
		}

		// Second sender / overlapping legacy decision on SAME (swm-rb, t-rb, gen=1) MUST fail!
		ev2 := newN04TurnEvent("swm-rb", "ev-rb-2-second-sender", contract.PhasePostTurn, 2, h.clock)
		res2, err2 := svcRollback.ObserveTurnWithResult(ctx, ev2)
		if !errors.Is(err2, runtime.ErrDutyLockedByPendingOp) {
			t.Fatalf("rollback with pending receipt MUST refuse second sender (want ErrDutyLockedByPendingOp), got err=%v res=%+v", err2, res2)
		}
		if f.sendAttempts.Load() != 1 || f.receiverMutations.Load() != 1 {
			t.Fatalf("second sender must not execute: sends=%d recv=%d", f.sendAttempts.Load(), f.receiverMutations.Load())
		}

		// Late receipt arrives -> drains & closes cleanly!
		h.mu.Lock()
		f.lookupErr = nil
		h.mu.Unlock()
		drainDone, err := svcRollback.DrainCandidateOutbox(ctx, "swm-rb")
		if err != nil || drainDone.ActionsReconciledByID != 1 {
			t.Fatalf("rollback final drain failed: err=%v sum=%+v", err, drainDone)
		}

		// H08: Re-replay original event after settlement/cache restart -> zero double charge/send!
		repRes, err := svcRollback.ObserveTurnWithResult(ctx, ev1)
		if err != nil || !repRes.Duplicate || f.sendAttempts.Load() != 1 {
			t.Fatalf("H08 terminal record replay must not double send: err=%v rep=%+v sends=%d", err, repRes, f.sendAttempts.Load())
		}
	})
}

func TestN04NegativeControls(t *testing.T) {
	ctx := context.Background()
	h := newN04TestHost()
	h.ensureSwarm("swm-neg", "t-neg", 1, "worker-1", "ver-1")
	svc := h.openService(t, filepath.Join(t.TempDir(), "neg.sqlite"), h.localReviewCfg("swm-neg"), 1, false, &runtime.FaultHooks{
		AfterDecisionCommit: func(_ context.Context, _ runtime.CommittedDecision) error {
			return errors.New("pause after commit")
		},
	})
	ev := newN04TurnEvent("swm-neg", "ev-neg", contract.PhasePostTurn, 1, h.clock)
	_, _ = svc.ObserveTurnWithResult(ctx, ev)
	dec, _, _ := svc.Outbox().LookupDecisionByTrigger(ctx, "swm-neg", ev.Source, ev.EventID)
	binding, _, _ := svc.Outbox().LoadLocalReviewBinding(ctx, dec.DecisionID, "act-verify-t-neg")

	// Negative control 1: unknown MaterOpID rejected.
	err := svc.SettleVerifiedLocalReviewReceipt(ctx, runtime.LocalReviewReceipt{
		MaterOpID: "bogus-op-id", SwarmID: "swm-neg", TaskName: "t-neg",
		TaskGeneration: 1, WitnessName: "ver-1", WitnessConvID: "conv-ver-1",
		Status: contract.ApplyApplied, Reason: contract.ReasonOK, ReceiptRef: "ok",
	})
	if !errors.Is(err, runtime.ErrReceiptConflict) {
		t.Fatalf("negative control bogus mater_op_id: got %v, want ErrReceiptConflict", err)
	}

	// Negative control 2: wrong witness in receipt rejected & quarantined.
	err = svc.SettleVerifiedLocalReviewReceipt(ctx, runtime.LocalReviewReceipt{
		MaterOpID: binding.MaterOpID, SwarmID: "swm-neg", TaskName: "t-neg",
		TaskGeneration: 1, WitnessName: "ver-wrong", WitnessConvID: "conv-ver-1",
		Status: contract.ApplyApplied, Reason: contract.ReasonOK, ReceiptRef: "ok",
	})
	if !errors.Is(err, runtime.ErrReceiptConflict) {
		t.Fatalf("negative control wrong witness: got %v, want ErrReceiptConflict", err)
	}

	// Negative control 3: wrong task generation rejected.
	err = svc.SettleVerifiedLocalReviewReceipt(ctx, runtime.LocalReviewReceipt{
		MaterOpID: binding.MaterOpID, SwarmID: "swm-neg", TaskName: "t-neg",
		TaskGeneration: 99, WitnessName: "ver-1", WitnessConvID: "conv-ver-1",
		Status: contract.ApplyApplied, Reason: contract.ReasonOK, ReceiptRef: "ok",
	})
	if !errors.Is(err, runtime.ErrReceiptConflict) {
		t.Fatalf("negative control wrong gen: got %v, want ErrReceiptConflict", err)
	}

	// Negative control 4: ApplyPending / ApplyUnknown cannot close as terminal verified receipt.
	err = svc.SettleVerifiedLocalReviewReceipt(ctx, runtime.LocalReviewReceipt{
		MaterOpID: binding.MaterOpID, SwarmID: "swm-neg", TaskName: "t-neg",
		TaskGeneration: 1, WitnessName: "ver-1", WitnessConvID: "conv-ver-1",
		Status: contract.ApplyPending, Reason: contract.ReasonOK, ReceiptRef: "pending",
	})
	if !errors.Is(err, runtime.ErrReceiptConflict) {
		t.Fatalf("negative control non-terminal receipt: got %v, want ErrReceiptConflict", err)
	}
	// Unsent admitted row received conflicting receipts -> held without sending (attempts stay 0).
	bNegHeld, _, _ := svc.Outbox().LoadLocalReviewBinding(ctx, dec.DecisionID, "act-verify-t-neg")
	oNeg, _, _ := svc.Outbox().LoadOutboxAction(ctx, dec.DecisionID, "act-verify-t-neg")
	if bNegHeld.State != "held" || oNeg.Status != runtime.OutboxCandidatePending || oNeg.Attempts != 0 {
		t.Fatalf("expected unsent row held at candidate_pending/attempts=0, got b=%+v o=%+v", bNegHeld, oNeg)
	}
	if sum, rErr := svc.ReconcileLocalReviews(ctx); rErr != nil || sum.ActionsHeld == 0 || h.swarms["swm-neg"].sendAttempts.Load() != 0 {
		t.Fatalf("held unsent row must stay held with 0 sends on reconcile, got err=%v sum=%+v sends=%d",
			rErr, sum, h.swarms["swm-neg"].sendAttempts.Load())
	}

	// Negative control 5: Lower-layer OutboxStore mutators cannot bypass receiver verification,
	// Service without ReceiptVerifier refuses settlement & holds, omitted fields/blank digest are
	// rejected, unresolved sending transitions to held on conflict, and legitimate late receipt
	// after authorization revocation still closes it once.
	t.Run("LowerLayerBypassUnconfiguredVerifierAndUnresolvedHold", func(t *testing.T) {
		h2 := newN04TestHost()
		f2 := h2.ensureSwarm("swm-ll", "t-ll", 1, "worker-1", "ver-1")
		f2.execErr = errors.New("uncertain send drop")
		dbPath := filepath.Join(t.TempDir(), "ll.sqlite")
		svc1 := h2.openService(t, dbPath, h2.localReviewCfg("swm-ll"), 1, false, nil)
		ev1 := newN04TurnEvent("swm-ll", "ev-ll-1", contract.PhasePostTurn, 1, h2.clock)
		res1, err := svc1.ObserveTurnWithResult(ctx, ev1)
		if err != nil {
			t.Fatalf("ObserveTurnWithResult: %v", err)
		}
		b, hasB, err := svc1.Outbox().LoadLocalReviewBinding(ctx, res1.Batch.DecisionID, "act-verify-t-ll")
		if err != nil || !hasB {
			t.Fatalf("LoadLocalReviewBinding: hasB=%v err=%v", hasB, err)
		}
		m, _, _ := svc1.Outbox().LoadActionOperationMapping(ctx, b.DecisionID, b.ActionID)
		fakeRes := contract.ActionResult{
			DecisionID: b.DecisionID, ActionID: b.ActionID,
			Status: contract.ApplyApplied, Reason: contract.ReasonOK,
			ReceiptRef: "verify:woken=1,spawned=0", RecordedAt: h2.clock.NowUTC(),
		}
		if err := svc1.Outbox().RecordActionOutcome(ctx, fakeRes, h2.clock.NowUTC()); !errors.Is(err, runtime.ErrReceiptConflict) {
			t.Fatalf("OutboxStore.RecordActionOutcome must refuse bound local review, got %v", err)
		}
		if err := svc1.Outbox().RecordActionOutcomeFenced(ctx, fakeRes, 1, m.ReservationID, h2.clock.NowUTC()); !errors.Is(err, runtime.ErrReceiptConflict) {
			t.Fatalf("OutboxStore.RecordActionOutcomeFenced must refuse bound local review, got %v", err)
		}
		if err := svc1.Outbox().UpdateDecisionStatus(ctx, b.DecisionID, runtime.DecisionSettled, h2.clock.NowUTC()); !errors.Is(err, runtime.ErrReceiptConflict) {
			t.Fatalf("OutboxStore.UpdateDecisionStatus must refuse bound local review, got %v", err)
		}

		validRC := runtime.LocalReviewReceipt{
			MaterOpID: b.MaterOpID, DecisionID: b.DecisionID, ActionID: b.ActionID,
			SwarmID: b.SwarmID, TaskName: b.TaskName, TaskGeneration: b.TaskGeneration,
			WitnessName: b.WitnessName, WitnessConvID: b.WitnessConvID,
			WitnessEnrollmentNs: b.WitnessEnrollmentNs,
			ClientMessageID:     runtime.ExpectedLocalReviewClientMessageID(b.MaterOpID),
			Status:              contract.ApplyApplied, Reason: contract.ReasonOK,
			ReceiptRef: "verify:woken=1,spawned=0", RecordedAtUTC: h2.clock.NowUTC(),
		}
		validRC.ReceiptDigest = runtime.ComputeLocalReviewReceiptDigest(validRC)

		// Without receiver confirmation, even a fully valid receipt returns ErrReceiptUnverified and holds.
		if err := svc1.SettleVerifiedLocalReviewReceipt(ctx, validRC); !errors.Is(err, runtime.ErrReceiptUnverified) {
			t.Fatalf("expected ErrReceiptUnverified without receiver proof, got %v", err)
		}
		// Seed receiver confirmation, then test omitted decision/action/client_message_id/digest/enrollment.
		h2.mu.Lock()
		f2.deliveredReceipts[b.DecisionID+"/"+b.ActionID] = fakeRes
		f2.authGateErr = contract.ErrAuthorityDenied
		h2.mu.Unlock()
		for _, tc := range []struct {
			name string
			mut  func(*runtime.LocalReviewReceipt)
		}{
			{"omitted_decision", func(r *runtime.LocalReviewReceipt) { r.DecisionID = "" }},
			{"omitted_action", func(r *runtime.LocalReviewReceipt) { r.ActionID = "" }},
			{"blank_client_id", func(r *runtime.LocalReviewReceipt) { r.ClientMessageID = "" }},
			{"blank_digest", func(r *runtime.LocalReviewReceipt) { r.ReceiptDigest = "" }},
			{"wrong_digest", func(r *runtime.LocalReviewReceipt) { r.ReceiptDigest = "0000" }},
			{"zero_enrollment", func(r *runtime.LocalReviewReceipt) { r.WitnessEnrollmentNs = 0 }},
			{"invalid_reason", func(r *runtime.LocalReviewReceipt) { r.Reason = "" }},
		} {
			bad := validRC
			tc.mut(&bad)
			if err := svc1.SettleVerifiedLocalReviewReceipt(ctx, bad); !errors.Is(err, runtime.ErrReceiptConflict) {
				t.Fatalf("%s: expected ErrReceiptConflict, got %v", tc.name, err)
			}
			bCheck, _, _ := svc1.Outbox().LoadLocalReviewBinding(ctx, b.DecisionID, b.ActionID)
			if bCheck.State != "held" {
				t.Fatalf("%s: unresolved binding must remain held, got %s", tc.name, bCheck.State)
			}
		}
		_ = svc1.Close()

		// Service with ReceiptVerifier == nil must refuse both SettleVerifiedLocalReviewReceipt and ReconcileLocalReviews settlement.
		lrNoVer := h2.localReviewCfg("swm-ll")
		lrNoVer.ReceiptVerifier = nil
		svcNoVer := h2.openService(t, dbPath, lrNoVer, 2, false, nil)
		if err := svcNoVer.SettleVerifiedLocalReviewReceipt(ctx, validRC); !errors.Is(err, runtime.ErrReceiptUnverified) {
			t.Fatalf("unconfigured ReceiptVerifier must return ErrReceiptUnverified, got %v", err)
		}
		if sum, err := svcNoVer.ReconcileLocalReviews(ctx); err != nil || sum.ActionsReconciledByID != 0 || sum.ActionsHeld == 0 {
			t.Fatalf("reconcile without ReceiptVerifier must hold, got err=%v sum=%+v", err, sum)
		}
		_ = svcNoVer.Close()

		// Reopen with ReceiptVerifier wired while authorization gate is revoked -> legitimate late receipt succeeds once!
		svcOK := h2.openService(t, dbPath, h2.localReviewCfg("swm-ll"), 3, false, nil)
		if err := svcOK.SettleVerifiedLocalReviewReceipt(ctx, validRC); err != nil {
			t.Fatalf("legitimate late receipt after revocation failed: %v", err)
		}
		bDone, _, _ := svcOK.Outbox().LoadLocalReviewBinding(ctx, b.DecisionID, b.ActionID)
		if bDone.State != "applied" {
			t.Fatalf("expected applied after legitimate late receipt, got %+v", bDone)
		}
	})

	// Negative control 6: Unsent admitted row (attempts=0) cannot be settled even if receiver pre-seeded a proof,
	// and blocked duty cannot be settled to applied or downgraded to held.
	t.Run("UnsentAndBlockedDutiesCannotBeSettled", func(t *testing.T) {
		h3 := newN04TestHost()
		f3 := h3.ensureSwarm("swm-ub", "t-ub", 1, "worker-1", "ver-1")
		svcU := h3.openService(t, filepath.Join(t.TempDir(), "u.sqlite"), h3.localReviewCfg("swm-ub"), 1, false, &runtime.FaultHooks{
			AfterDecisionCommit: func(_ context.Context, _ runtime.CommittedDecision) error {
				return errors.New("pause before claim")
			},
		})
		evU := newN04TurnEvent("swm-ub", "ev-ub", contract.PhasePostTurn, 1, h3.clock)
		_, _ = svcU.ObserveTurnWithResult(ctx, evU)
		decU, _, _ := svcU.Outbox().LookupDecisionByTrigger(ctx, "swm-ub", evU.Source, evU.EventID)
		bU, _, _ := svcU.Outbox().LoadLocalReviewBinding(ctx, decU.DecisionID, "act-verify-t-ub")
		h3.mu.Lock()
		f3.deliveredReceipts[bU.DecisionID+"/"+bU.ActionID] = contract.ActionResult{
			DecisionID: bU.DecisionID, ActionID: bU.ActionID,
			Status: contract.ApplyApplied, Reason: contract.ReasonOK,
			ReceiptRef: "verify:woken=1,spawned=0", RecordedAt: h3.clock.NowUTC(),
		}
		h3.mu.Unlock()
		rcU := runtime.LocalReviewReceipt{
			MaterOpID: bU.MaterOpID, DecisionID: bU.DecisionID, ActionID: bU.ActionID,
			SwarmID: bU.SwarmID, TaskName: bU.TaskName, TaskGeneration: bU.TaskGeneration,
			WitnessName: bU.WitnessName, WitnessConvID: bU.WitnessConvID,
			WitnessEnrollmentNs: bU.WitnessEnrollmentNs,
			ClientMessageID:     runtime.ExpectedLocalReviewClientMessageID(bU.MaterOpID),
			Status:              contract.ApplyApplied, Reason: contract.ReasonOK,
			ReceiptRef: "verify:woken=1,spawned=0", RecordedAtUTC: h3.clock.NowUTC(),
		}
		rcU.ReceiptDigest = runtime.ComputeLocalReviewReceiptDigest(rcU)
		if err := svcU.SettleVerifiedLocalReviewReceipt(ctx, rcU); !errors.Is(err, runtime.ErrReceiptConflict) {
			t.Fatalf("unsent admitted row must reject settlement, got %v", err)
		}
		bUAfter, _, _ := svcU.Outbox().LoadLocalReviewBinding(ctx, bU.DecisionID, bU.ActionID)
		if bUAfter.State != "held" || f3.sendAttempts.Load() != 0 {
			t.Fatalf("unsent row must be held with 0 sends, got b=%+v sends=%d", bUAfter, f3.sendAttempts.Load())
		}

		// Blocked duty.
		fB := h3.ensureSwarm("swm-blkd", "t-blkd", 1, "worker-1", "ver-1")
		fB.batchOverride = func(snap contract.DecisionSnapshot) (contract.DecisionBatch, bool) {
			fB.batchOverride = nil
			b, _ := h3.Evaluate(ctx, snap)
			b.Actions[0].Kind = contract.ActionExpand
			b.Actions[0].Dimension = contract.DimWorkforce
			b.Actions[0].ActionID = "act-bad"
			return b, true
		}
		svcB := h3.openService(t, filepath.Join(t.TempDir(), "b.sqlite"), h3.localReviewCfg("swm-blkd"), 1, false, nil)
		evB := newN04TurnEvent("swm-blkd", "ev-blkd", contract.PhasePostTurn, 1, h3.clock)
		_, _ = svcB.ObserveTurnWithResult(ctx, evB)
		decB, _, _ := svcB.Outbox().LookupDecisionByTrigger(ctx, "swm-blkd", evB.Source, evB.EventID)
		bB, _, _ := svcB.Outbox().LoadLocalReviewBinding(ctx, decB.DecisionID, "act-bad")
		if err := svcB.SettleVerifiedLocalReviewReceipt(ctx, runtime.LocalReviewReceipt{MaterOpID: bB.MaterOpID}); !errors.Is(err, runtime.ErrCandidateDutyBlocked) {
			t.Fatalf("blocked duty must reject settlement with ErrCandidateDutyBlocked, got %v", err)
		}
		bBAfter, _, _ := svcB.Outbox().LoadLocalReviewBinding(ctx, decB.DecisionID, "act-bad")
		if bBAfter.State != "blocked" {
			t.Fatalf("blocked duty must remain blocked, got %+v", bBAfter)
		}
	})
}

func TestN04AtomicBindingMissingFailClosedAndMultiTaskRollbackLock(t *testing.T) {
	ctx := context.Background()

	// 1. Atomic blocked commit + fail-closed when a candidate binding row is missing.
	t.Run("AtomicBlockedAndMissingBindingFailClosed", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-atom", "t-atom", 1, "worker-1", "ver-1")
		f.batchOverride = func(snap contract.DecisionSnapshot) (contract.DecisionBatch, bool) {
			f.batchOverride = nil
			b, _ := h.Evaluate(ctx, snap)
			b.Actions = []contract.Action{{
				ActionID: "act-expand-bad", Kind: contract.ActionExpand, Dimension: contract.DimWorkforce,
				Subject: contract.ActionSubject{GroupID: "workers-main"}, AuthorityMode: contract.AuthorityAutoApply,
				Reason: contract.ReasonOK, Params: contract.ActionParams{TargetSlots: 2, DeltaSlots: 1, SpawnBatchCount: 1, ProfileID: "std"},
			}}
			return b, true
		}
		dbPath := filepath.Join(t.TempDir(), "atom.sqlite")
		svc := h.openService(t, dbPath, h.localReviewCfg("swm-atom"), 1, false, nil)
		ev := newN04TurnEvent("swm-atom", "ev-atom-blk", contract.PhasePostTurn, 1, h.clock)
		if _, err := svc.ObserveTurnWithResult(ctx, ev); !errors.Is(err, runtime.ErrCandidateDutyBlocked) {
			t.Fatalf("expected ErrCandidateDutyBlocked, got %v", err)
		}
		dec, ok, err := svc.Outbox().LookupDecisionByTrigger(ctx, "swm-atom", ev.Source, ev.EventID)
		if err != nil || !ok {
			t.Fatalf("LookupDecisionByTrigger: ok=%v err=%v", ok, err)
		}
		b, hasB, err := svc.Outbox().LoadLocalReviewBinding(ctx, dec.DecisionID, "act-expand-bad")
		if err != nil || !hasB || b.State != "blocked" {
			t.Fatalf("expected atomic blocked binding, got hasB=%v err=%v b=%+v", hasB, err, b)
		}
		rows, _ := svc.Outbox().LoadOutboxActions(ctx, dec.DecisionID)
		m, hasM, _ := svc.Outbox().LoadActionOperationMapping(ctx, dec.DecisionID, "act-expand-bad")
		if len(rows) != 1 || rows[0].Status != runtime.OutboxCandidateSending || !hasM || m.State != runtime.MappingHeld {
			t.Fatalf("expected atomic candidate_sending + held mapping, got rows=%+v hasM=%v m=%+v", rows, hasM, m)
		}
		_ = svc.Close()

		// Simulate a corrupted/split missing binding row on the open candidate decision:
		// recovery MUST fail closed with ErrMalformedCandidateState and 0 sends (even in rollback drain).
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		if _, err := rawDB.ExecContext(ctx, `DELETE FROM turnloop_local_review_bindings WHERE decision_id = ?`, dec.DecisionID); err != nil {
			_ = rawDB.Close()
			t.Fatalf("delete binding: %v", err)
		}
		if _, err := rawDB.ExecContext(ctx, `UPDATE action_outbox SET status = ? WHERE decision_id = ?`, string(runtime.OutboxCandidatePending), dec.DecisionID); err != nil {
			_ = rawDB.Close()
			t.Fatalf("reset outbox status: %v", err)
		}
		_ = rawDB.Close()

		lrDrain := &runtime.LocalReviewConfig{Enabled: false, DurableDedup: true, TargetResolver: h, ReceiptVerifier: h}
		svc2 := h.openService(t, dbPath, lrDrain, 2, true, nil)
		if _, err := svc2.ReconcileLocalReviews(ctx); !errors.Is(err, runtime.ErrMalformedCandidateState) {
			t.Fatalf("missing candidate binding must fail closed with ErrMalformedCandidateState, got %v", err)
		}
		if f.sendAttempts.Load() != 0 || f.receiverMutations.Load() != 0 {
			t.Fatalf("corrupted candidate decision must execute 0 times, got sends=%d recv=%d", f.sendAttempts.Load(), f.receiverMutations.Load())
		}
	})

	// 2. Rollback with open held duty refuses multi-task and empty-list wildcard legacy StartVerification.
	t.Run("RollbackBlocksMultiTaskAndWildcardLegacyVerify", func(t *testing.T) {
		h := newN04TestHost()
		f := h.ensureSwarm("swm-rbm", "t-rb", 1, "worker-1", "ver-1")
		f.lookupErr = errors.New("lookup unavailable")
		dbPath := filepath.Join(t.TempDir(), "rbm.sqlite")
		svc1 := h.openService(t, dbPath, h.localReviewCfg("swm-rbm"), 1, false, &runtime.FaultHooks{
			AfterActuatorBeforePersist: func(_ context.Context, _ contract.ActionResult) error {
				return errors.New("lost reply")
			},
		})
		_, _ = svc1.ObserveTurnWithResult(ctx, newN04TurnEvent("swm-rbm", "ev-rbm-1", contract.PhasePostTurn, 1, h.clock))
		_ = svc1.Close()

		lrOff := &runtime.LocalReviewConfig{Enabled: false, DurableDedup: true, TargetResolver: h, ReceiptVerifier: h}
		svcRB := h.openService(t, dbPath, lrOff, 2, true, nil)
		for i, tc := range []struct {
			name  string
			tasks []string
		}{
			{name: "multi_task_overlap", tasks: []string{"t-other", "t-rb"}},
			{name: "wildcard_empty_list", tasks: nil},
		} {
			f.batchOverride = func(snap contract.DecisionSnapshot) (contract.DecisionBatch, bool) {
				f.batchOverride = nil
				b, _ := h.Evaluate(ctx, snap)
				b.Actions = []contract.Action{{
					ActionID: fmt.Sprintf("act-leg-%d", i+1), Kind: contract.ActionStartVerification, Dimension: contract.DimVerification,
					Subject: contract.ActionSubject{GroupID: "reviewers-main"}, AuthorityMode: contract.AuthorityAutoApply,
					Reason: contract.ReasonOK, Params: contract.ActionParams{ReuseIdleCount: 1, ReviewTaskNames: tc.tasks},
				}}
				return b, true
			}
			ev := newN04TurnEvent("swm-rbm", fmt.Sprintf("ev-rbm-leg-%d", i+1), contract.PhasePostTurn, uint64(i+2), h.clock)
			if _, err := svcRB.ObserveTurnWithResult(ctx, ev); !errors.Is(err, runtime.ErrDutyLockedByPendingOp) {
				t.Fatalf("%s: expected ErrDutyLockedByPendingOp, got %v", tc.name, err)
			}
		}
		if f.sendAttempts.Load() != 1 {
			t.Fatalf("overlapping multi-task/wildcard legacy actions must not send (got %d)", f.sendAttempts.Load())
		}
	})
}

func TestN04CrashChildHelper(t *testing.T) {
	if os.Getenv("N04_CRASH_CHILD") != "1" {
		return
	}
	dbPath := os.Getenv("N04_CRASH_DB")
	recvFile := os.Getenv("N04_CRASH_RECV")
	h := newN04TestHost()
	h.ensureSwarm("swm-kill", "t-kill", 1, "worker-1", "ver-1")
	svc := h.openService(t, dbPath, h.localReviewCfg("swm-kill"), 1, false, &runtime.FaultHooks{
		AfterActuatorBeforePersist: func(_ context.Context, res contract.ActionResult) error {
			if err := os.WriteFile(recvFile, []byte(res.DecisionID+"/"+res.ActionID+"\n"), 0o600); err != nil {
				return err
			}
			fmt.Println("N04_CHILD_READY")
			_, _ = bufio.NewReader(os.Stdin).ReadBytes('\n')
			return errors.New("parent did not kill child")
		},
	})
	_, _ = svc.ObserveTurnWithResult(context.Background(), newN04TurnEvent("swm-kill", "ev-kill-1", contract.PhasePostTurn, 1, h.clock))
}

func TestN04SubprocessKillAfterReceiverApply(t *testing.T) {
	if goruntime.GOOS == "js" {
		t.Skip("subprocess exec unsupported on js/wasm")
	}
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "kill.sqlite")
	recvFile := filepath.Join(dir, "receiver.done")

	cmd := exec.Command(os.Args[0], "-test.run=^TestN04CrashChildHelper$")
	cmd.Env = append(os.Environ(), "N04_CRASH_CHILD=1", "N04_CRASH_DB="+dbPath, "N04_CRASH_RECV="+recvFile)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe: %v", err)
	}
	defer func() { _ = stdin.Close() }()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}
	readyCh := make(chan bool, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if strings.TrimSpace(sc.Text()) == "N04_CHILD_READY" {
				readyCh <- true
				return
			}
		}
		readyCh <- false
	}()
	select {
	case ok := <-readyCh:
		if !ok {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatal("child exited before signaling N04_CHILD_READY")
		}
	case <-time.After(15 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("timed out waiting for child N04_CHILD_READY")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill child: %v", err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("expected non-zero exit after Process.Kill")
	}

	rawRecv, err := os.ReadFile(recvFile)
	if err != nil {
		t.Fatalf("receiver proof file missing after kill: %v", err)
	}
	recvKey := strings.TrimSpace(string(rawRecv))

	// Reopen in fresh process/service with lookup unavailable -> MUST HOLD without resending.
	ctx := context.Background()
	h := newN04TestHost()
	f := h.ensureSwarm("swm-kill", "t-kill", 1, "worker-1", "ver-1")
	f.lookupErr = errors.New("receiver lookup offline")
	svc := h.openService(t, dbPath, h.localReviewCfg("swm-kill"), 2, false, nil)
	sumHold, err := svc.ReconcileOutbox(ctx, "swm-kill")
	if err != nil || sumHold.ActionsHeld == 0 || f.sendAttempts.Load() != 0 {
		t.Fatalf("expected held recovery with 0 resends after SIGKILL, got err=%v sum=%+v sends=%d", err, sumHold, f.sendAttempts.Load())
	}
	parts := strings.SplitN(recvKey, "/", 2)
	bHeld, hasB, err := svc.Outbox().LoadLocalReviewBinding(ctx, parts[0], parts[1])
	if err != nil || !hasB || bHeld.State != "held" {
		t.Fatalf("expected held binding after kill+reopen, got hasB=%v err=%v b=%+v", hasB, err, bHeld)
	}

	// Restore durable receiver proof -> closes cleanly with 0 resends.
	h.mu.Lock()
	f.lookupErr = nil
	f.deliveredReceipts[recvKey] = contract.ActionResult{
		DecisionID: parts[0], ActionID: parts[1], Status: contract.ApplyApplied,
		Reason: contract.ReasonOK, ReceiptRef: "verify:woken=1,spawned=0", RecordedAt: h.clock.NowUTC(),
	}
	h.mu.Unlock()
	sumDone, err := svc.ReconcileOutbox(ctx, "swm-kill")
	if err != nil || sumDone.ActionsReconciledByID != 1 || f.sendAttempts.Load() != 0 {
		t.Fatalf("expected late proof settlement with 0 resends, got err=%v sum=%+v sends=%d", err, sumDone, f.sendAttempts.Load())
	}
	bDone, _, _ := svc.Outbox().LoadLocalReviewBinding(ctx, parts[0], parts[1])
	if bDone.State != "applied" {
		t.Fatalf("expected applied binding after reconciliation, got %+v", bDone)
	}
}
