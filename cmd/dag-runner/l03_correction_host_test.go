package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	tlruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/vestigium"
)

type l03FakeEvClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *l03FakeEvClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *l03FakeEvClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t.UTC()
	c.mu.Unlock()
}

func buildL03HostTestGraph(t *testing.T, now time.Time, rootStmt string) *vestigium.Graph {
	t.Helper()
	g := vestigium.New()
	add := func(id, stmt string, deps []string) {
		t.Helper()
		if _, err := g.Add(vestigium.ClaimInput{
			ID:             id,
			Statement:      stmt,
			EvidenceSHA256: vestigium.DigestString(stmt),
			Author:         "nectere/nexum",
			Dependencies:   deps,
			Confidence:     1.0,
			Expiry:         now.Add(24 * time.Hour),
		}, now); err != nil {
			t.Fatalf("g.Add(%s): %v", id, err)
		}
	}
	add("alpha-root", rootStmt, nil)
	add("alpha-left", "left-"+rootStmt, []string{"alpha-root"})
	add("alpha-right", "right-"+rootStmt, []string{"alpha-root"})
	add("alpha-join", "join-"+rootStmt, []string{"alpha-left", "alpha-right"})
	add("alpha-b1", "b1-"+rootStmt, []string{"alpha-join"})
	add("alpha-b2", "b2-"+rootStmt, []string{"alpha-join"})
	add("beta-root", "beta-v1", nil)
	add("beta-b1", "beta-b1-v1", []string{"beta-root"})
	return g
}

func TestL03HostMemoryHintNonAuthorityAndLiveGrantChecks(t *testing.T) {
	now := time.Date(2026, 12, 28, 13, 0, 0, 0, time.UTC)
	validPin := &contract.MemoriaPin{
		Room:          "turnloop-outcomes",
		VersionSHA256: strings.Repeat("a", 64),
		ObservedAt:    now.Add(-time.Minute),
		MaxAge:        time.Hour,
		Trusted:       true,
	}

	// Build a realistic snapshot containing:
	// - an active lease (must NEVER be altered by a memory hint),
	// - tight selection constraints (pool cordoned / zero free capacity),
	// - a required independent review (must NEVER be suppressed by a memory hint).
	makeSnap := func(cordoned bool, pin *contract.MemoriaPin) contract.DecisionSnapshot {
		freeVec := contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}
		if cordoned {
			freeVec = contract.ResourceVector{}
		}
		return contract.DecisionSnapshot{
			SchemaVersion:     contract.SchemaVersion,
			VocabularyVersion: contract.VocabularyVersion,
			VocabularyDigest:  contract.VocabularyDigest(),
			SnapshotID:        "snap-l03-nonauth",
			TriggerEventID:    "ev-l03-nonauth",
			TriggerPhase:      contract.PhasePostTurn,
			ObservedAt:        now,
			BootID:            "boot-l03",
			BootElapsed:       time.Second,
			SwarmID:           "swm-l03-alpha",
			RootSwarmID:       "swm-l03-alpha",
			PlanHead:          "head-l03-1",
			TaskGenerations:   map[string]uint64{"alpha-active": 1, "alpha-b1": 1},
			WorkforceRev:      1,
			DemandRev:         1,
			PolicyVersion:     collective.DefaultDeterministicPolicyVersion,
			PoolRev:           1,
			CapabilityRev:     1,
			QuotaRev:          1,
			MemoryPin:         pin,
			Workforce: contract.WorkforceCounts{
				Desired:            1,
				Admitted:           1,
				Active:             1,
				Parked:             0,
				AdditionalOpenings: 3,
				MaxMemberSlots:     4,
			},
			Frontier: contract.FrontierSummary{
				ActiveLeases: []contract.ActiveLeaseView{
					{
						TaskName:   "alpha-active",
						Generation: 1,
						MemberName: "w1",
						MemberRole: contract.RoleWorker,
						Elapsed:    30 * time.Second,
					},
				},
				ReadyTasks: []contract.ReadyTaskView{
					{
						TaskName:     "alpha-next",
						Generation:   1,
						RequiredRole: contract.RoleWorker,
						ProfileID:    "std",
						Vector:       contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
					},
				},
				EligibleReviews: []contract.EligibleReviewView{
					{
						ReviewID:        "rev-alpha-b1",
						TaskName:        "alpha-b1",
						Generation:      1,
						AuthorMember:    "w1",
						ProfileID:       "review",
						Vector:          contract.ResourceVector{CPUMilli: 500, MemoryMiB: 512},
						RequiredWitness: 1,
						ActiveWitness:   0,
					},
				},
			},
			Pool: contract.PoolCapacitySnapshot{
				PoolID:          "pool-local",
				PoolIncarnation: "inc-1",
				OwnerEpoch:      1,
				Envelope:        contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
				Used:            contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
				Free:            freeVec,
				Cordoned:        cordoned,
				CordonReason:    contract.ReasonPoolCordoned,
			},
			Quota: contract.QuotaSnapshot{
				QuotaRev:           1,
				BudgetRemainingPct: 100,
				QuotaRemainingPct:  100,
			},
			TrustedSource: true,
		}
	}

	det := collective.NewDeterministicEvaluator(collective.Config{})
	cog := collective.NewCogitamusEvaluator(collective.CogitamusConfig{})

	// 1 & 4: Memory hint (valid, nil, untrusted, stale, tied) CANNOT alter an
	// active lease and CANNOT suppress required independent review.
	pins := map[string]*contract.MemoriaPin{
		"nil":       nil,
		"valid":     validPin,
		"untrusted": {Room: "turnloop-outcomes", VersionSHA256: validPin.VersionSHA256, ObservedAt: now, MaxAge: time.Hour, Trusted: false},
		"expired":   {Room: "turnloop-outcomes", VersionSHA256: validPin.VersionSHA256, ObservedAt: now.Add(-2 * time.Hour), MaxAge: time.Hour, Trusted: true},
		"tied":      {Room: "turnloop-outcomes", VersionSHA256: validPin.VersionSHA256, ObservedAt: now, MaxAge: time.Hour, Trusted: true, Tied: true},
	}

	baseDet, err := det.Evaluate(context.Background(), makeSnap(false, nil))
	if err != nil {
		t.Fatalf("baseline deterministic evaluate: %v", err)
	}
	for name, pin := range pins {
		// Use fresh evaluators per case so cross-case damping does not mask independent evaluation.
		detCase := collective.NewDeterministicEvaluator(collective.Config{DisableDamping: true})
		cogCase := collective.NewCogitamusEvaluator(collective.CogitamusConfig{Config: collective.Config{DisableDamping: true}})
		gotDet, err := detCase.Evaluate(context.Background(), makeSnap(false, pin))
		if err != nil {
			t.Fatalf("det evaluate(%s): %v", name, err)
		}
		gotCog, err := cogCase.Evaluate(context.Background(), makeSnap(false, pin))
		if err != nil {
			t.Fatalf("cog evaluate(%s): %v", name, err)
		}
		for label, batch := range map[string]contract.DecisionBatch{"det": gotDet, "cog": gotCog} {
			if batch.TargetActive != baseDet.TargetActive {
				t.Fatalf("%s/%s: memory hint altered TargetActive: got %d want %d", label, name, batch.TargetActive, baseDet.TargetActive)
			}
			// Check required review is NEVER suppressed and active lease is NEVER mutated.
			sawVerify := false
			for _, a := range batch.Actions {
				if a.Kind == contract.ActionStartVerification && slices.Contains(a.Params.ReviewTaskNames, "alpha-b1") {
					sawVerify = true
				}
				if a.Subject.TaskName == "alpha-active" {
					t.Fatalf("%s/%s: memory hint produced action mutating active lease: %+v", label, name, a)
				}
			}
			if !sawVerify || batch.Dispositions.Verification.Status != contract.DispositionAct {
				t.Fatalf("%s/%s: memory hint suppressed required verification review: disp=%+v actions=%+v",
					label, name, batch.Dispositions.Verification, batch.Actions)
			}
		}
	}

	// 2: Memory hint CANNOT override selection constraints (cordoned pool / zero free capacity).
	cordonedNoPin, err := cog.Evaluate(context.Background(), makeSnap(true, nil))
	if err != nil {
		t.Fatalf("cordoned nil evaluate: %v", err)
	}
	cordonedWithPin, err := cog.Evaluate(context.Background(), makeSnap(true, validPin))
	if err != nil {
		t.Fatalf("cordoned validPin evaluate: %v", err)
	}
	if cordonedWithPin.TargetActive != cordonedNoPin.TargetActive || len(cordonedWithPin.Actions) != len(cordonedNoPin.Actions) {
		t.Fatalf("valid memory hint overrode cordoned pool constraint: noPin=(target=%d,acts=%d) withPin=(target=%d,acts=%d)",
			cordonedNoPin.TargetActive, len(cordonedNoPin.Actions), cordonedWithPin.TargetActive, len(cordonedWithPin.Actions))
	}
	for _, a := range cordonedWithPin.Actions {
		if a.Kind == contract.ActionExpand {
			t.Fatalf("valid memory hint caused unauthorized expansion under cordoned pool: %+v", a)
		}
	}

	// 3: Memory hint CANNOT approve its own result (CallerMemoria authority
	// rejects all grant/admission/submit ops; live Nectere/Nexum AuthorizeGate
	// controls actual effect emission).
	if err := contract.CheckCallerAuthority(contract.CallerMemoria, contract.OpAdvise); err != nil {
		t.Fatalf("CallerMemoria OpAdvise denied: %v", err)
	}
	for _, op := range []contract.AuthorityOperation{
		contract.OpAdmit,
		contract.OpCommitGrant,
		contract.OpConsumeStart,
		contract.OpSubmit,
	} {
		if err := contract.CheckCallerAuthority(contract.CallerMemoria, op); err == nil {
			t.Fatalf("CallerMemoria must never be allowed %s", op)
		}
	}
}

func TestL03HostCorrectionSynchronousFenceLostWakeAndRestart(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	t0 := time.Date(2026, 12, 28, 13, 15, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	clk := &l03FakeEvClock{now: t0}

	// Disabled-by-default guard.
	if _, err := newL03CorrectionHost(l03CorrectionHostConfig{Enabled: false}); err == nil {
		t.Fatal("disabled l03CorrectionHost must fail closed when Enabled=false")
	}

	fencePath := filepath.Join(tmp, "advice_fence.json")
	wakeDB := filepath.Join(tmp, "wake.db")
	fenceStore, err := evidence.OpenAdviceFenceStore(fencePath)
	if err != nil {
		t.Fatalf("OpenAdviceFenceStore: %v", err)
	}

	keyA1 := evidence.BranchAdviceKey{Tenant: "t1", Scope: "alpha", BranchID: "alpha-b1"}
	keyA2 := evidence.BranchAdviceKey{Tenant: "t1", Scope: "alpha", BranchID: "alpha-b2"}
	keyB1 := evidence.BranchAdviceKey{Tenant: "t1", Scope: "beta", BranchID: "beta-b1"}
	pinA1 := strings.Repeat("1", 64)
	pinA2 := strings.Repeat("2", 64)
	pinB1 := strings.Repeat("3", 64)

	for _, b := range []evidence.BranchAdviceBinding{
		{
			Key: keyA1, Room: "alpha-room", ObservedGeneration: 1, AdvisoryGeneration: 1,
			PolicyVersion: "pol-v1", DecisionID: "dec-a1-1", AdvicePinSHA256: pinA1,
			ClaimRevisions: map[string]uint64{"alpha-root": 1, "alpha-join": 1, "alpha-b1": 1},
		},
		{
			Key: keyA2, Room: "alpha-room", ObservedGeneration: 1, AdvisoryGeneration: 1,
			PolicyVersion: "pol-v1", DecisionID: "dec-a2-1", AdvicePinSHA256: pinA2,
			ClaimRevisions: map[string]uint64{"alpha-root": 1, "alpha-join": 1, "alpha-b2": 1},
		},
		{
			Key: keyB1, Room: "beta-room", ObservedGeneration: 1, AdvisoryGeneration: 1,
			PolicyVersion: "pol-v1", DecisionID: "dec-b1-1", AdvicePinSHA256: pinB1,
			ClaimRevisions: map[string]uint64{"beta-root": 1, "beta-b1": 1},
		},
	} {
		if err := fenceStore.RegisterBranch(b); err != nil {
			t.Fatalf("RegisterBranch(%+v): %v", b.Key, err)
		}
	}

	wakeExec := newEventumReviewWakeExecutor(clk, nil)
	wakePort, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
		DBPath:             wakeDB,
		Namespace:          trigger.DefaultChangeNamespace,
		Principal:          defaultEventumReviewPrincipal,
		OwnerID:            "l03-host-1",
		Clock:              clk,
		Executor:           wakeExec,
		TargetID:           defaultEventumProvenanceWakeTargetID,
		WorkflowID:         trigger.DefaultChangeWorkflowID,
		AllowedSources:     []string{defaultEventumProvenanceFactSource},
		AllowedRefPrefixes: []string{"correction.", "provenance.", "vestigium."},
	})
	if err != nil {
		t.Fatalf("OpenWakePort: %v", err)
	}

	host, err := newL03CorrectionHost(l03CorrectionHostConfig{
		Enabled:     true,
		FenceStore:  fenceStore,
		WakePort:    wakePort,
		Clock:       clk,
		Tenant:      "t1",
		Application: "nectere",
		PageSize:    2,
	})
	if err != nil {
		t.Fatalf("newL03CorrectionHost: %v", err)
	}

	beforeGraph := buildL03HostTestGraph(t, t0, "alpha-src-v1")
	afterGraph := beforeGraph.Clone()
	newStmt := "alpha-src-v2"
	newDig := vestigium.DigestString(newStmt)
	if _, err := afterGraph.Revise(vestigium.ClaimRevision{
		ID:             "alpha-root",
		Statement:      &newStmt,
		EvidenceSHA256: &newDig,
	}, t1); err != nil {
		t.Fatalf("Revise(alpha-root): %v", err)
	}

	// Simulate LOST WAKE: host commits synchronous fence + durable intent,
	// then Eventum notify is dropped before reaching WakePort!
	clk.Set(t1)
	res, err := host.commitSourceCorrection(ctx, l03SourceCorrectionInput{
		IntentID:          "intent-lost-wake-1",
		Scope:             "alpha",
		SourceClaimID:     "alpha-root",
		BeforeGraph:       beforeGraph,
		AfterGraph:        afterGraph,
		BeforeEvaluatedAt: t0,
		EvaluatedAt:       t1,
		PriorRevision:     1,
		CurrentRevision:   2,
		EvidenceDigest:    newDig,
		Reason:            "alpha_root_corrected",
		DropWakeDelivery:  true,
	})
	if err != nil {
		t.Fatalf("commitSourceCorrection(lost wake): %v", err)
	}
	if res.WakePublished {
		t.Fatal("expected WakePublished=false when DropWakeDelivery=true")
	}
	if res.PagesRead < 3 {
		t.Fatalf("expected multi-page V01 diff (page_size=2 over 6 claims), got %d pages", res.PagesRead)
	}
	gotOrder := make([]string, 0, len(res.DiffChanges))
	for _, ch := range res.DiffChanges {
		gotOrder = append(gotOrder, ch.ClaimID)
	}
	wantOrder := []string{"alpha-root", "alpha-left", "alpha-right", "alpha-join", "alpha-b1", "alpha-b2"}
	if !slices.Equal(gotOrder, wantOrder) {
		t.Fatalf("V01 diff order = %v, want %v", gotOrder, wantOrder)
	}

	// Simulate full process restart: close WakePort and discard in-memory stores.
	if err := wakePort.Close(); err != nil {
		t.Fatalf("close wakePort: %v", err)
	}
	reopenedFence, err := evidence.OpenAdviceFenceStore(fencePath)
	if err != nil {
		t.Fatalf("reopen AdviceFenceStore: %v", err)
	}
	reopenedWake, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
		DBPath:             wakeDB,
		Namespace:          trigger.DefaultChangeNamespace,
		Principal:          defaultEventumReviewPrincipal,
		OwnerID:            "l03-host-2",
		Clock:              clk,
		Executor:           newEventumReviewWakeExecutor(clk, nil),
		TargetID:           defaultEventumProvenanceWakeTargetID,
		WorkflowID:         trigger.DefaultChangeWorkflowID,
		AllowedSources:     []string{defaultEventumProvenanceFactSource},
		AllowedRefPrefixes: []string{"correction.", "provenance.", "vestigium."},
	})
	if err != nil {
		t.Fatalf("reopen WakePort: %v", err)
	}
	defer func() { _ = reopenedWake.Close() }()

	restartedHost, err := newL03CorrectionHost(l03CorrectionHostConfig{
		Enabled:     true,
		FenceStore:  reopenedFence,
		WakePort:    reopenedWake,
		Clock:       clk,
		Tenant:      "t1",
		Application: "nectere",
		PageSize:    2,
	})
	if err != nil {
		t.Fatalf("newL03CorrectionHost(restarted): %v", err)
	}

	// Bounded recovery reconciler discovers pending durable intent and publishes
	// it once; a second recovery attempt before ack is idempotent (duplicate=1).
	sub1, dup1, err := restartedHost.recoverPendingIntents(ctx, res.AfterHead)
	if err != nil || sub1 != 1 || dup1 != 0 {
		t.Fatalf("first recovery: sub=%d dup=%d err=%v (want 1/0/nil)", sub1, dup1, err)
	}
	sub2, dup2, err := restartedHost.recoverPendingIntents(ctx, res.AfterHead)
	if err != nil || sub2 != 0 || dup2 != 1 {
		t.Fatalf("second recovery: sub=%d dup=%d err=%v (want 0/1/nil)", sub2, dup2, err)
	}

	// Drain alpha scope via bounded reads and acknowledge with stable receipt.
	var seenAlphaFacts []string
	drainAlpha, err := restartedHost.drainAndAckScope(ctx, "alpha", "l03-consumer@e1", 2, 16, 65536, func(rec trigger.ChangeRecord) error {
		seenAlphaFacts = append(seenAlphaFacts, rec.Fact.ID)
		return nil
	})
	if err != nil {
		t.Fatalf("drainAndAckScope(alpha): %v", err)
	}
	if !drainAlpha.Acknowledged || drainAlpha.FactsProcessed != 1 || len(seenAlphaFacts) != 1 {
		t.Fatalf("unexpected alpha drain result: %+v facts=%v", drainAlpha, seenAlphaFacts)
	}
	if pending := reopenedFence.PendingIntents(); len(pending) != 0 {
		t.Fatalf("expected 0 pending intents after verified drain+ack, got %+v", pending)
	}

	// Beta MUST receive zero wakes and zero refreshes.
	drainBeta, err := restartedHost.drainAndAckScope(ctx, "beta", "l03-consumer@e1", 2, 16, 65536, func(rec trigger.ChangeRecord) error {
		t.Fatalf("unexpected beta change fact: %+v", rec.Fact)
		return nil
	})
	if err != nil || drainBeta.FactsProcessed != 0 {
		t.Fatalf("beta drain should be completely idle: %+v err=%v", drainBeta, err)
	}
	betaBranch, _ := reopenedFence.Branch(keyB1)
	if betaBranch.RefreshCount != 0 || betaBranch.Fenced {
		t.Fatalf("beta branch must remain unfenced with 0 refreshes: %+v", betaBranch)
	}
}

type l03N04HostFixture struct {
	mu                sync.Mutex
	clock             *contract.FakeClock
	live              tlruntime.LiveSwarmState
	revs              contract.LiveRevisionState
	targets           map[string]tlruntime.ResolvedLocalReviewTarget
	grantDenied       bool
	grantDenyReason   string
	dropReplyOnce     map[string]bool
	deliveredReceipts map[string]contract.ActionResult
	receiverMutations atomic.Int64
	sendAttempts      atomic.Int64
}

func (f *l03N04HostFixture) ReadSwarmState(_ context.Context, _ string) (tlruntime.LiveSwarmState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.live, nil
}

func (f *l03N04HostFixture) ReadLiveRevisions(_ context.Context, _ string) (contract.LiveRevisionState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cpGens := make(map[string]uint64, len(f.revs.TaskGenerations))
	for k, v := range f.revs.TaskGenerations {
		cpGens[k] = v
	}
	cpLeases := make(map[string]bool, len(f.revs.ActiveLeases))
	for k, v := range f.revs.ActiveLeases {
		cpLeases[k] = v
	}
	return contract.LiveRevisionState{
		PlanHead:        f.revs.PlanHead,
		TaskGenerations: cpGens,
		ActiveLeases:    cpLeases,
		DemandRev:       f.revs.DemandRev,
		WorkforceRev:    f.revs.WorkforceRev,
		PoolRev:         f.revs.PoolRev,
	}, nil
}

func (f *l03N04HostFixture) PolicyVersion() string { return "l03-host-policy-v1" }

func (f *l03N04HostFixture) Evaluate(_ context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, error) {
	dig, err := snap.CanonicalDigest()
	if err != nil {
		return contract.DecisionBatch{}, err
	}
	keep := func(dim contract.Dimension) contract.DimensionDisposition {
		return contract.DimensionDisposition{Dimension: dim, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "ok"}
	}
	disp := contract.EightDispositions{
		Workforce: keep(contract.DimWorkforce), Graph: keep(contract.DimGraph),
		Progress: keep(contract.DimProgress), Resources: keep(contract.DimResources),
		Models: keep(contract.DimModels), Verification: keep(contract.DimVerification),
		Cooperation: keep(contract.DimCooperation), Completion: keep(contract.DimCompletion),
	}
	var acts []contract.Action
	noChange := contract.ReasonNoChange
	noChangeExp := "no pending review"
	if len(snap.Frontier.EligibleReviews) > 0 {
		rv := snap.Frontier.EligibleReviews[0]
		disp.Verification = contract.DimensionDisposition{
			Dimension: contract.DimVerification, Status: contract.DispositionAct, Reason: contract.ReasonOK, Summary: "verify task",
		}
		acts = []contract.Action{{
			ActionID:      "act-verify-" + rv.TaskName,
			Kind:          contract.ActionStartVerification,
			Dimension:     contract.DimVerification,
			Subject:       contract.ActionSubject{GroupID: "reviewers-main", TaskName: rv.TaskName},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: contract.ActionPreconditions{
				ExpectedPlanHead: snap.PlanHead, ExpectedTaskGen: rv.Generation,
				ExpectedWorkforceRev: snap.WorkforceRev, ExpectedDemandRev: snap.DemandRev, ExpectedPoolRev: snap.PoolRev,
			},
			Reason: contract.ReasonOK,
			Params: contract.ActionParams{ReuseIdleCount: 1, ReviewTaskNames: []string{rv.TaskName}},
		}}
		noChange, noChangeExp = "", ""
	}
	return contract.DecisionBatch{
		SchemaVersion: contract.SchemaVersion, VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest: contract.VocabularyDigest(), DecisionID: "dec-" + snap.SwarmID + "-" + snap.TriggerEventID,
		SnapshotID: snap.SnapshotID, SnapshotDigest: dig, TriggerEventID: snap.TriggerEventID,
		SwarmID: snap.SwarmID, PolicyVersion: f.PolicyVersion(), Dispositions: disp,
		TargetActive: snap.Workforce.Active, ExpectedWorkforceRev: snap.WorkforceRev,
		ExpectedDemandRev: snap.DemandRev, ExpectedPlanHead: snap.PlanHead, Actions: acts,
		NoChangeReason: noChange, NoChangeExplanation: noChangeExp,
		UnusedSlotsExplanation: "reserved", EvaluatedAt: snap.ObservedAt, EvaluationLatency: time.Millisecond,
	}, nil
}

func (f *l03N04HostFixture) ResolveLocalReviewTarget(_ context.Context, _ string, action contract.Action) (tlruntime.ResolvedLocalReviewTarget, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	tn := action.Subject.TaskName
	if len(action.Params.ReviewTaskNames) > 0 {
		tn = action.Params.ReviewTaskNames[0]
	}
	target, ok := f.targets[tn]
	if !ok {
		return tlruntime.ResolvedLocalReviewTarget{}, fmt.Errorf("target %q not found", tn)
	}
	cp := target
	cp.RequiredWitnesses = slices.Clone(target.RequiredWitnesses)
	return cp, nil
}

func (f *l03N04HostFixture) AuthorizeAction(_ context.Context, _ string, _ contract.MemberRole, _ contract.DecisionSnapshot, _ contract.Action, _ contract.LiveRevisionState) error {
	return nil
}

func (f *l03N04HostFixture) ExecuteAction(_ context.Context, _, decisionID string, action contract.Action) (contract.ActionResult, error) {
	f.sendAttempts.Add(1)
	f.mu.Lock()
	key := decisionID + "/" + action.ActionID
	now := f.clock.NowUTC()
	drop := f.dropReplyOnce[action.Subject.TaskName]
	if drop {
		delete(f.dropReplyOnce, action.Subject.TaskName)
	}
	res := contract.ActionResult{
		DecisionID: decisionID,
		ActionID:   action.ActionID,
		Status:     contract.ApplyApplied,
		Reason:     contract.ReasonOK,
		ReceiptRef: "verify:woken=1,spawned=0",
		RecordedAt: now,
	}
	if _, already := f.deliveredReceipts[key]; !already {
		f.deliveredReceipts[key] = res
		f.receiverMutations.Add(1)
	}
	f.mu.Unlock()
	if drop {
		// Receiver mutated, but reply was lost leaving sender in uncertain/held state.
		return contract.ActionResult{}, errors.New("simulated lost reply after receiver mutation")
	}
	return res, nil
}

func (f *l03N04HostFixture) LookupActionResult(_ context.Context, _, decisionID, actionID string) (contract.ActionResult, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.NowUTC()
	// Return unknown during held window so the prior slot remains uncertain until explicit verified late receipt.
	return contract.ActionResult{
		DecisionID: decisionID, ActionID: actionID, Status: contract.ApplyUnknown,
		Reason: contract.ReasonUnknownResult, ReceiptRef: "held:unconfirmed", RecordedAt: now,
	}, true, nil
}

func (f *l03N04HostFixture) VerifyLocalReviewReceipt(_ context.Context, b tlruntime.LocalReviewBinding, rc tlruntime.LocalReviewReceipt) (bool, error) {
	f.mu.Lock()
	res, found := f.deliveredReceipts[b.DecisionID+"/"+b.ActionID]
	f.mu.Unlock()
	if !found || res.Status == contract.ApplyPending || res.Status == contract.ApplyUnknown {
		return false, nil
	}
	want := tlruntime.LocalReviewReceipt{
		MaterOpID: b.MaterOpID, DecisionID: b.DecisionID, ActionID: b.ActionID,
		SwarmID: b.SwarmID, TaskName: b.TaskName, TaskGeneration: b.TaskGeneration,
		WitnessName: b.WitnessName, WitnessConvID: b.WitnessConvID, WitnessEnrollmentNs: b.WitnessEnrollmentNs,
		ClientMessageID: tlruntime.ExpectedLocalReviewClientMessageID(b.MaterOpID),
		Status:          res.Status, Reason: res.Reason, ReceiptRef: res.ReceiptRef,
	}
	want.ReceiptDigest = tlruntime.ComputeLocalReviewReceiptDigest(want)
	if rc.ReceiptDigest != want.ReceiptDigest || rc.ClientMessageID != want.ClientMessageID || rc.Status != want.Status {
		return false, fmt.Errorf("%w: receipt mismatch", tlruntime.ErrReceiptConflict)
	}
	return true, nil
}

func TestL03HostFaultsEarlyLateReceiptDeniedGrantAndUncertainSlot(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC)
	clk := contract.NewFakeClock(t0, "boot-l03-host")
	swarmID := "swm-l03-host-alpha"
	dbPath := filepath.Join(t.TempDir(), "turnloop.db")
	vec := contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}
	poolVec := contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192}
	validPin := &contract.MemoriaPin{
		Room: "turnloop-outcomes", VersionSHA256: strings.Repeat("a", 64),
		ObservedAt: t0, MaxAge: time.Hour, Trusted: true,
	}

	host := &l03N04HostFixture{
		clock: clk,
		live: tlruntime.LiveSwarmState{
			SwarmID: swarmID, RootSwarmID: swarmID, PlanHead: "head-v1",
			WorkforceRev: 1, DemandRev: 1, PoolRev: 1, CapabilityRev: 1, QuotaRev: 1,
			MemoryPin:       validPin,
			TaskGenerations: map[string]uint64{"alpha-b1": 1},
			Workforce:       contract.WorkforceCounts{Desired: 2, Admitted: 2, Active: 1, Parked: 1, MaxMemberSlots: 4},
			Frontier: &contract.FrontierSummary{
				EligibleReviews: []contract.EligibleReviewView{{
					ReviewID: "rev-alpha-b1-g1", TaskName: "alpha-b1", Generation: 1,
					AuthorMember: "w1", ProfileID: "prof-review", Vector: vec, RequiredWitness: 1,
				}},
			},
			Pool:  contract.PoolCapacitySnapshot{PoolID: "pool-l03", PoolIncarnation: "inc-1", OwnerEpoch: 1, Envelope: poolVec, Free: poolVec},
			Quota: contract.QuotaSnapshot{QuotaRev: 1, BudgetRemainingPct: 100, QuotaRemainingPct: 100},
		},
		revs: contract.LiveRevisionState{
			PlanHead: "head-v1", TaskGenerations: map[string]uint64{"alpha-b1": 1},
			ActiveLeases: map[string]bool{}, DemandRev: 1, WorkforceRev: 1, PoolRev: 1,
		},
		targets: map[string]tlruntime.ResolvedLocalReviewTarget{
			"alpha-b1": {
				SwarmID: swarmID, TaskName: "alpha-b1", TaskGeneration: 1,
				TaskReportHash: "rhash-a1-g1", AuthorMember: "w1",
				WitnessName: "ver-a", WitnessConvID: "conv-ver-a", WitnessEnrollmentNs: 1001,
				RequiredWitnesses: []string{"ver-a"}, Independent: true, PendingReviewCount: 1,
			},
		},
		dropReplyOnce:     map[string]bool{"alpha-b1": true},
		deliveredReceipts: make(map[string]contract.ActionResult),
	}

	openSvc := func(epoch uint64) *tlruntime.Service {
		lr := &tlruntime.LocalReviewConfig{
			Enabled:         true,
			AllowedSwarmIDs: []string{swarmID},
			AllowNewLocal:   true,
			DurableDedup:    true,
			TargetResolver:  host,
			ReceiptVerifier: host,
			AuthorizeGate: func(_ context.Context, _ string, _ contract.Action, _ contract.DecisionSnapshot) error {
				host.mu.Lock()
				denied := host.grantDenied
				reason := host.grantDenyReason
				host.mu.Unlock()
				if denied {
					return fmt.Errorf("live nexum grant denied: %s", reason)
				}
				return nil
			},
		}
		svc, err := tlruntime.OpenService(ctx, tlruntime.Config{
			DBPath: dbPath, StateProvider: host, Actuator: host, Authorizer: host, Evaluator: host,
			Clock: clk, PolicyVersion: host.PolicyVersion(),
			Ownership: &tlruntime.OwnershipConfig{
				OwnerPath: tlruntime.OwnerPathLegacy, OwnerEpoch: epoch,
				ClaimantID: fmt.Sprintf("l03-host-e%d", epoch), GraphPin: host.PolicyVersion(),
				LocalReview: lr,
			},
		})
		if err != nil {
			t.Fatalf("OpenService(epoch %d): %v", epoch, err)
		}
		return svc
	}

	mkTurn := func(evID string, seq uint64) contract.TurnEvent {
		return contract.TurnEvent{
			SchemaVersion: contract.SchemaVersion, EventID: evID, Source: contract.SourceDriver,
			Runtime: contract.RuntimeCodex, SessionIncarnation: "inc-l03", SwarmID: swarmID, RootSwarmID: swarmID,
			MemberName: "w1", MemberRole: contract.RoleWorker, LogicalTurnID: "turn-" + evID,
			Phase: contract.PhasePostTurn, MonotonicSeq: seq, ObservedAt: clk.NowUTC(),
			BootElapsed: clk.BootElapsed(), CoverageGapReason: contract.ReasonOK,
		}
	}

	svc1 := openSvc(1)

	// Step 1: Admit alpha-b1 gen 1 with lost reply -> creates PRIOR UNCERTAIN SLOT (held, receiver mutated once).
	r1, err := svc1.ObserveTurnWithResult(ctx, mkTurn("ev-1", 1))
	if err != nil {
		t.Fatalf("ObserveTurn(ev-1): %v", err)
	}
	if host.receiverMutations.Load() != 1 {
		t.Fatalf("expected 1 receiver mutation before lost reply, got %d", host.receiverMutations.Load())
	}
	b1, found, err := svc1.Outbox().LoadLocalReviewBinding(ctx, r1.Batch.DecisionID, "act-verify-alpha-b1")
	if err != nil || !found || b1.State != "held" {
		t.Fatalf("expected prior uncertain slot in held state, got found=%v binding=%+v err=%v", found, b1, err)
	}

	// Step 2: Early / premature bogus receipt (tampered digest) MUST be refused
	// without corrupting the held uncertain slot.
	earlyBad := tlruntime.LocalReviewReceipt{
		MaterOpID: b1.MaterOpID, DecisionID: b1.DecisionID, ActionID: b1.ActionID,
		SwarmID: swarmID, TaskName: b1.TaskName, TaskGeneration: b1.TaskGeneration,
		WitnessName: b1.WitnessName, WitnessConvID: b1.WitnessConvID, WitnessEnrollmentNs: b1.WitnessEnrollmentNs,
		ClientMessageID: tlruntime.ExpectedLocalReviewClientMessageID(b1.MaterOpID),
		Status:          contract.ApplyApplied, Reason: contract.ReasonOK,
		ReceiptRef: "verify:woken=1,spawned=0", ReceiptDigest: strings.Repeat("0", 64),
		RecordedAtUTC: clk.NowUTC(),
	}
	if err := svc1.SettleVerifiedLocalReviewReceipt(ctx, earlyBad); !errors.Is(err, tlruntime.ErrReceiptConflict) {
		t.Fatalf("tampered early receipt err = %v, want ErrReceiptConflict", err)
	}

	// Step 3: Restart/reopen service -> uncertain slot reservation persists across restart!
	if err := svc1.Close(); err != nil {
		t.Fatalf("svc1.Close: %v", err)
	}
	clk.Advance(time.Minute)
	svc2 := openSvc(2)
	defer func() { _ = svc2.Close() }()

	// Attempt to re-dispatch the SAME (alpha-b1, gen 1) duty MUST be blocked with zero duplicate cost.
	if _, err := svc2.ObserveTurnWithResult(ctx, mkTurn("ev-2-dup-duty", 2)); err != nil {
		// Depending on N04 policy, either blocked cleanly or error returned; receiverMutations MUST remain 1!
		t.Logf("duplicate duty attempt returned expected refusal: %v", err)
	}
	if host.receiverMutations.Load() != 1 {
		t.Fatalf("prior uncertain slot allowed duplicate receiver mutation: count=%d", host.receiverMutations.Load())
	}

	// Step 4: Correction arrives -> new non-conflicting task alpha-b1-recheck (gen 2),
	// FIRST with live grant DENIED (even though valid MemoryPin is present!).
	host.mu.Lock()
	host.grantDenied = true
	host.grantDenyReason = "policy_grant_revoked"
	host.live.PlanHead = "head-v2"
	host.live.TaskGenerations["alpha-b1-recheck"] = 2
	host.live.Frontier.EligibleReviews = []contract.EligibleReviewView{{
		ReviewID: "rev-alpha-b1-recheck-g2", TaskName: "alpha-b1-recheck", Generation: 2,
		AuthorMember: "w1", ProfileID: "prof-review", Vector: vec, RequiredWitness: 1,
	}}
	host.revs.PlanHead = "head-v2"
	host.revs.TaskGenerations["alpha-b1-recheck"] = 2
	host.targets["alpha-b1-recheck"] = tlruntime.ResolvedLocalReviewTarget{
		SwarmID: swarmID, TaskName: "alpha-b1-recheck", TaskGeneration: 2,
		TaskReportHash: "rhash-a1-g2", AuthorMember: "w1",
		WitnessName: "ver-a", WitnessConvID: "conv-ver-a", WitnessEnrollmentNs: 1001,
		RequiredWitnesses: []string{"ver-a"}, Independent: true, PendingReviewCount: 1,
	}
	host.mu.Unlock()

	clk.Advance(time.Minute)
	rDenied, err := svc2.ObserveTurnWithResult(ctx, mkTurn("ev-3-denied", 3))
	if err != nil {
		t.Fatalf("ObserveTurn(ev-3-denied): %v", err)
	}
	if host.receiverMutations.Load() != 1 {
		t.Fatalf("denied live grant must emit ZERO receiver mutations (memory hint cannot bypass), got %d", host.receiverMutations.Load())
	}
	bDenied, foundDenied, err := svc2.Outbox().LoadLocalReviewBinding(ctx, rDenied.Batch.DecisionID, "act-verify-alpha-b1-recheck")
	if err != nil || !foundDenied || bDenied.State != "rejected" {
		t.Fatalf("denied live grant should record explicit rejection, got found=%v binding=%+v err=%v", foundDenied, bDenied, err)
	}

	// Step 5: LATE RECEIPT arrives for earlier uncertain slot (alpha-b1 gen 1)
	// WHILE live authority is STILL DENIED for new work!
	// Earlier duty MUST still settle under its original ID without authorizing new work.
	lateReceipt := tlruntime.LocalReviewReceipt{
		MaterOpID: b1.MaterOpID, DecisionID: b1.DecisionID, ActionID: b1.ActionID,
		SwarmID: swarmID, TaskName: b1.TaskName, TaskGeneration: b1.TaskGeneration,
		WitnessName: b1.WitnessName, WitnessConvID: b1.WitnessConvID, WitnessEnrollmentNs: b1.WitnessEnrollmentNs,
		ClientMessageID: tlruntime.ExpectedLocalReviewClientMessageID(b1.MaterOpID),
		Status:          contract.ApplyApplied, Reason: contract.ReasonOK,
		ReceiptRef: "verify:woken=1,spawned=0", RecordedAtUTC: clk.NowUTC(),
	}
	lateReceipt.ReceiptDigest = tlruntime.ComputeLocalReviewReceiptDigest(lateReceipt)
	if err := svc2.SettleVerifiedLocalReviewReceipt(ctx, lateReceipt); err != nil {
		t.Fatalf("verified late receipt for prior uncertain slot must settle under original ID: %v", err)
	}
	b1Settled, _, err := svc2.Outbox().LoadLocalReviewBinding(ctx, b1.DecisionID, b1.ActionID)
	if err != nil || b1Settled.State != "applied" {
		t.Fatalf("expected prior uncertain slot settled to applied, got %+v err=%v", b1Settled, err)
	}

	// Step 6: Grant restored -> fresh non-conflicting decision for alpha-b1-recheck gen 2
	// proceeds with fresh checks and receives its own independent slot & receiver mutation!
	host.mu.Lock()
	host.grantDenied = false
	host.live.PlanHead = "head-v3"
	host.live.TaskGenerations["alpha-b1-recheck-ok"] = 2
	host.live.Frontier.EligibleReviews = []contract.EligibleReviewView{{
		ReviewID: "rev-alpha-b1-recheck-ok-g2", TaskName: "alpha-b1-recheck-ok", Generation: 2,
		AuthorMember: "w1", ProfileID: "prof-review", Vector: vec, RequiredWitness: 1,
	}}
	host.revs.PlanHead = "head-v3"
	host.revs.TaskGenerations["alpha-b1-recheck-ok"] = 2
	host.targets["alpha-b1-recheck-ok"] = tlruntime.ResolvedLocalReviewTarget{
		SwarmID: swarmID, TaskName: "alpha-b1-recheck-ok", TaskGeneration: 2,
		TaskReportHash: "rhash-a1-g2-ok", AuthorMember: "w1",
		WitnessName: "ver-a", WitnessConvID: "conv-ver-a", WitnessEnrollmentNs: 1001,
		RequiredWitnesses: []string{"ver-a"}, Independent: true, PendingReviewCount: 1,
	}
	host.mu.Unlock()

	clk.Advance(time.Minute)
	rNew, err := svc2.ObserveTurnWithResult(ctx, mkTurn("ev-4-fresh-ok", 4))
	if err != nil {
		t.Fatalf("ObserveTurn(ev-4-fresh-ok): %v", err)
	}
	if host.receiverMutations.Load() != 2 {
		t.Fatalf("expected exactly 2 distinct receiver mutations (original + fresh rebuilt), got %d", host.receiverMutations.Load())
	}
	bNew, foundNew, err := svc2.Outbox().LoadLocalReviewBinding(ctx, rNew.Batch.DecisionID, "act-verify-alpha-b1-recheck-ok")
	if err != nil || !foundNew || bNew.State != "applied" || bNew.MaterOpID == b1.MaterOpID {
		t.Fatalf("expected fresh non-conflicting applied binding distinct from b1, got found=%v binding=%+v err=%v", foundNew, bNew, err)
	}
}
