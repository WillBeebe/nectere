package context

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func sampleV2Batch(now time.Time, decisionID, snapDigest string) DecisionBatchV2 {
	b := DecisionBatchV2{
		SchemaVersion:        SchemaVersionV2,
		VocabularyVersion:    VocabularyVersionV2,
		VocabularyDigest:     VocabularyDigestV2(),
		DecisionID:           decisionID,
		SnapshotID:           "snap_v2_01",
		SnapshotDigest:       snapDigest,
		TriggerEventID:       "ev_v2_01",
		SwarmID:              "swarm_01",
		PolicyVersion:        "pol_v2",
		ExpectedWorkforceRev: 1,
		ExpectedDemandRev:    1,
		ExpectedPlanHead:     "plan_01",
		EvaluatedAt:          now,
		EvaluationLatency:    time.Millisecond,
		Dispositions: NineDispositions{
			Workforce:    DimensionDispositionV2{Dimension: DimWorkforceV2, Status: contract.DispositionKeep, Reason: ReasonCodeV2(contract.ReasonOK)},
			Graph:        DimensionDispositionV2{Dimension: DimGraphV2, Status: contract.DispositionKeep, Reason: ReasonCodeV2(contract.ReasonOK)},
			Progress:     DimensionDispositionV2{Dimension: DimProgressV2, Status: contract.DispositionKeep, Reason: ReasonCodeV2(contract.ReasonOK)},
			Resources:    DimensionDispositionV2{Dimension: DimResourcesV2, Status: contract.DispositionKeep, Reason: ReasonCodeV2(contract.ReasonOK)},
			Models:       DimensionDispositionV2{Dimension: DimModelsV2, Status: contract.DispositionKeep, Reason: ReasonCodeV2(contract.ReasonOK)},
			Verification: DimensionDispositionV2{Dimension: DimVerificationV2, Status: contract.DispositionKeep, Reason: ReasonCodeV2(contract.ReasonOK)},
			Cooperation:  DimensionDispositionV2{Dimension: DimCooperationV2, Status: contract.DispositionKeep, Reason: ReasonCodeV2(contract.ReasonOK)},
			Completion:   DimensionDispositionV2{Dimension: DimCompletionV2, Status: contract.DispositionKeep, Reason: ReasonCodeV2(contract.ReasonOK)},
			Context:      DimensionDispositionV2{Dimension: DimContextV2, Status: contract.DispositionAct, Reason: "break_even_win"},
		},
		Actions: []ActionV2{
			{
				ActionID:      "act_proj_1",
				Kind:          ActionContextProjectV2,
				Dimension:     DimContextV2,
				Subject:       contract.ActionSubject{GroupID: "grp_1"},
				AuthorityMode: contract.AuthorityAutoApply,
				Reason:        "break_even_win",
			},
			{
				ActionID:      "act_joint_1",
				Kind:          ActionJointModelCompact,
				Dimension:     DimModelsV2,
				Subject:       contract.ActionSubject{MemberName: "w_1"},
				AuthorityMode: contract.AuthorityAutoApply,
				Reason:        "break_even_win",
			},
		},
	}
	return b
}

func TestEffectOutboxAtomicCommitCrashRecoveryAndQuarantine(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 13, 0, 0, 0, time.UTC)
	dbPath := filepath.Join(t.TempDir(), "context_outbox.db")

	if _, err := OpenEffectOutboxStore(ctx, ":memory:"); err == nil {
		t.Fatal(":memory: path must be rejected for durable outbox")
	}

	store, err := OpenEffectOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenEffectOutboxStore: %v", err)
	}

	snapDigest := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	batch := sampleV2Batch(now, "dec_v2_01", snapDigest)
	specs := []OutboxActionSpec{
		{
			Action:     batch.Actions[0],
			SubjectKey: "group_grp_1",
			Preconditions: ActionPreconditionsV2{
				ExpectedPlanHead:      "plan_01",
				ExpectedWorkingSetRev: 3,
				ExpectedBudgetRev:     2,
			},
		},
		{
			Action:     batch.Actions[1],
			SubjectKey: "member_w_1",
			Preconditions: ActionPreconditionsV2{
				ExpectedPlanHead:      "plan_01",
				ExpectedWorkingSetRev: 3,
				ExpectedBudgetRev:     2,
			},
		},
	}

	inserted, err := store.CommitDecisionAndOutbox(ctx, "scope_01", batch, specs, now)
	if err != nil || !inserted {
		t.Fatalf("CommitDecisionAndOutbox: inserted=%v err=%v", inserted, err)
	}
	// Duplicate idempotent commit returns inserted=false, err=nil.
	inserted2, err := store.CommitDecisionAndOutbox(ctx, "scope_01", batch, specs, now)
	if err != nil || inserted2 {
		t.Fatalf("duplicate CommitDecisionAndOutbox should be idempotent, got inserted=%v err=%v", inserted2, err)
	}
	// Conflicting digest with same DecisionID fails with ErrOutboxConflict.
	conflictBatch := batch
	conflictBatch.SnapshotDigest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if _, err := store.CommitDecisionAndOutbox(ctx, "scope_01", conflictBatch, specs, now); !errors.Is(err, ErrOutboxConflict) {
		t.Fatalf("conflicting digest expected ErrOutboxConflict, got %v", err)
	}

	// Advance act_proj_1 -> eligible -> dispatched (simulating crash right after RPC send),
	// while act_joint_1 remains proposed.
	if err := store.TransitionEffect(ctx, batch.DecisionID, "act_proj_1", contextelastic.EffectEligible, nil, "ready", now); err != nil {
		t.Fatalf("TransitionEffect eligible: %v", err)
	}
	if err := store.TransitionEffect(ctx, batch.DecisionID, "act_proj_1", contextelastic.EffectDispatched, nil, "sent", now); err != nil {
		t.Fatalf("TransitionEffect dispatched: %v", err)
	}
	// Simulate crash by closing DB and reopening from same WAL file.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenEffectOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	// Case 1: Host probe confirms act_proj_1; act_joint_1 sees drifted WorkingSetRevision -> Stale.
	receipt := &contextelastic.EffectReceipt{
		SchemaVersion:      contextelastic.SchemaVersion,
		ReceiptID:          "rcpt_v2_01",
		DecisionID:         batch.DecisionID,
		ScopeID:            "scope_01",
		Action:             contextelastic.ActionProject,
		State:              contextelastic.EffectConfirmed,
		Reason:             contextelastic.ReasonBreakEvenWin,
		Mode:               contextelastic.ModeExperiment,
		Arm:                contextelastic.ArmH,
		HostSurface:        contextelastic.HostDirectBuilder,
		BeforeTokens:       12000,
		AfterTokens:        8000,
		LocalProjected:     true,
		Metering:           contextelastic.MeteringToken,
		Source:             "direct_builder",
		ObservationHorizon: "local_projection",
		RecordedAt:         now.Add(2 * time.Second),
	}
	rep, err := reopened.Reconcile(ctx, "scope_01", contextelastic.LiveContextState{
		Now:                now.Add(3 * time.Second),
		PlanHead:           "plan_01",
		WorkingSetRevision: 99, // drifted!
		BudgetRevision:     2,
	}, EffectProbeFunc(func(_ context.Context, entry OutboxEntry) (EffectProbeResult, error) {
		if entry.ActionID == "act_proj_1" {
			return EffectProbeResult{Found: true, Confirmed: true, Receipt: receipt, Reason: "confirmed_on_host"}, nil
		}
		return EffectProbeResult{}, nil
	}))
	if err != nil {
		t.Fatalf("Reconcile after crash: %v", err)
	}
	if len(rep.Confirmed) != 1 || rep.Confirmed[0].ActionID != "act_proj_1" {
		t.Fatalf("expected act_proj_1 confirmed on reopen, got %+v", rep.Confirmed)
	}
	if len(rep.Stale) != 1 || rep.Stale[0].ActionID != "act_joint_1" {
		t.Fatalf("expected act_joint_1 marked stale on drifted working_set_rev, got %+v", rep.Stale)
	}

	// Case 2: Ambiguous dispatched action on a new scope transitions to EffectUnknown and quarantines scope!
	batch2 := sampleV2Batch(now, "dec_v2_02", snapDigest)
	specs2 := []OutboxActionSpec{{
		Action:        batch2.Actions[0],
		SubjectKey:    "group_grp_2",
		Preconditions: ActionPreconditionsV2{ExpectedPlanHead: "plan_01"},
	}}
	if _, err := reopened.CommitDecisionAndOutbox(ctx, "scope_02", batch2, specs2, now); err != nil {
		t.Fatalf("Commit scope_02: %v", err)
	}
	_ = reopened.TransitionEffect(ctx, batch2.DecisionID, "act_proj_1", contextelastic.EffectEligible, nil, "ready", now)
	_ = reopened.TransitionEffect(ctx, batch2.DecisionID, "act_proj_1", contextelastic.EffectDispatched, nil, "sent", now)

	repAmb, err := reopened.Reconcile(ctx, "scope_02", contextelastic.LiveContextState{Now: now, PlanHead: "plan_01"},
		EffectProbeFunc(func(_ context.Context, _ OutboxEntry) (EffectProbeResult, error) {
			return EffectProbeResult{Found: false, Ambiguous: true, Reason: "ambiguous_outcome"}, nil
		}),
	)
	if err != nil {
		t.Fatalf("Reconcile ambiguous: %v", err)
	}
	if len(repAmb.Quarantined) != 1 || repAmb.Quarantined[0].State != contextelastic.EffectUnknown {
		t.Fatalf("expected EffectUnknown quarantine, got %+v", repAmb.Quarantined)
	}
	quar, qWhy, err := reopened.IsScopeQuarantined(ctx, "scope_02")
	if err != nil || !quar || qWhy == "" {
		t.Fatalf("expected scope_02 quarantined, got quar=%v why=%q err=%v", quar, qWhy, err)
	}
	// Quarantined scope refuses further mutations.
	batch3 := sampleV2Batch(now, "dec_v2_03", snapDigest)
	if _, err := reopened.CommitDecisionAndOutbox(ctx, "scope_02", batch3, specs2, now); !errors.Is(err, ErrScopeQuarantined) {
		t.Fatalf("quarantined scope must fail new commits with ErrScopeQuarantined, got %v", err)
	}
}

func TestEffectOutboxConcurrentIdempotentCommits(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 13, 0, 0, 0, time.UTC)
	store, err := OpenEffectOutboxStore(ctx, filepath.Join(t.TempDir(), "race_outbox.db"))
	if err != nil {
		t.Fatalf("OpenEffectOutboxStore: %v", err)
	}
	defer store.Close()

	snapDigest := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	batch := sampleV2Batch(now, "dec_race_01", snapDigest)
	specs := []OutboxActionSpec{{Action: batch.Actions[0], SubjectKey: "group_race"}}

	var wg sync.WaitGroup
	var mu sync.Mutex
	insertedCount := 0
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ins, cErr := store.CommitDecisionAndOutbox(ctx, "scope_race", batch, specs, now)
			if cErr != nil {
				t.Errorf("concurrent commit error: %v", cErr)
				return
			}
			if ins {
				mu.Lock()
				insertedCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if insertedCount != 1 {
		t.Fatalf("expected exactly 1 insert among 8 concurrent commits, got %d", insertedCount)
	}
}

func TestEffectOutboxQuarantineBlocksTransitionEffect(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 14, 0, 0, 0, time.UTC)
	store, err := OpenEffectOutboxStore(ctx, filepath.Join(t.TempDir(), "quarantine_tx.db"))
	if err != nil {
		t.Fatalf("OpenEffectOutboxStore: %v", err)
	}
	defer store.Close()

	snapDigest := "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	batch := sampleV2Batch(now, "dec_quar_01", snapDigest)
	batch.Actions = append(batch.Actions, ActionV2{
		ActionID:      "act_adm_3",
		Kind:          ActionContextAdmitV2,
		Dimension:     DimContextV2,
		Subject:       contract.ActionSubject{GroupID: "grp_3"},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        "break_even_win",
	})
	specs := []OutboxActionSpec{
		{Action: batch.Actions[0], SubjectKey: "group_grp_1", Preconditions: ActionPreconditionsV2{ExpectedPlanHead: "plan_01"}},
		{Action: batch.Actions[1], SubjectKey: "member_w_1", Preconditions: ActionPreconditionsV2{ExpectedPlanHead: "plan_01"}},
		{Action: batch.Actions[2], SubjectKey: "group_grp_3", Preconditions: ActionPreconditionsV2{ExpectedPlanHead: "plan_01"}},
	}
	if _, err := store.CommitDecisionAndOutbox(ctx, "scope_quar", batch, specs, now); err != nil {
		t.Fatalf("CommitDecisionAndOutbox: %v", err)
	}
	// Put act_proj_1 in Dispatched (to be quarantined) and act_joint_1 in Eligible (act_adm_3 remains Planned).
	if err := store.TransitionEffect(ctx, batch.DecisionID, "act_proj_1", contextelastic.EffectEligible, nil, "ready", now); err != nil {
		t.Fatalf("eligible act_proj_1: %v", err)
	}
	if err := store.TransitionEffect(ctx, batch.DecisionID, "act_proj_1", contextelastic.EffectDispatched, nil, "sent", now); err != nil {
		t.Fatalf("dispatched act_proj_1: %v", err)
	}
	if err := store.TransitionEffect(ctx, batch.DecisionID, "act_joint_1", contextelastic.EffectEligible, nil, "ready", now); err != nil {
		t.Fatalf("eligible act_joint_1: %v", err)
	}

	// Ambiguous outcome on act_proj_1 quarantines scope_quar.
	if _, err := store.Reconcile(ctx, "scope_quar", contextelastic.LiveContextState{Now: now, PlanHead: "plan_01"},
		EffectProbeFunc(func(_ context.Context, e OutboxEntry) (EffectProbeResult, error) {
			if e.ActionID == "act_proj_1" {
				return EffectProbeResult{Found: false, Ambiguous: true, Reason: "ambiguous_outcome"}, nil
			}
			return EffectProbeResult{}, nil
		}),
	); err != nil {
		t.Fatalf("Reconcile ambiguous: %v", err)
	}

	// Forward transitions on other actions inside quarantined scope_quar must fail with ErrScopeQuarantined.
	if err := store.TransitionEffect(ctx, batch.DecisionID, "act_adm_3", contextelastic.EffectEligible, nil, "bypass_attempt", now); !errors.Is(err, ErrScopeQuarantined) {
		t.Fatalf("expected ErrScopeQuarantined moving act_adm_3 -> eligible, got %v", err)
	}
	if err := store.TransitionEffect(ctx, batch.DecisionID, "act_joint_1", contextelastic.EffectDispatched, nil, "bypass_attempt", now); !errors.Is(err, ErrScopeQuarantined) {
		t.Fatalf("expected ErrScopeQuarantined moving act_joint_1 -> dispatched, got %v", err)
	}

	// Terminal cleanup transition (stale) on quarantined scope remains permitted.
	if err := store.TransitionEffect(ctx, batch.DecisionID, "act_adm_3", contextelastic.EffectStale, nil, "aborted_by_quarantine", now); err != nil {
		t.Fatalf("expected terminal EffectStale cleanup to remain allowed, got %v", err)
	}

	// Healthy sibling scope remains unaffected.
	healthyBatch := sampleV2Batch(now, "dec_healthy_01", snapDigest)
	if _, err := store.CommitDecisionAndOutbox(ctx, "scope_healthy", healthyBatch, []OutboxActionSpec{{Action: healthyBatch.Actions[0], SubjectKey: "group_h1"}}, now); err != nil {
		t.Fatalf("Commit healthy scope: %v", err)
	}
	if err := store.TransitionEffect(ctx, healthyBatch.DecisionID, "act_proj_1", contextelastic.EffectEligible, nil, "ok", now); err != nil {
		t.Fatalf("healthy scope TransitionEffect: %v", err)
	}
}

func TestEffectOutboxCrossScopeDecisionIDCollision(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 14, 5, 0, 0, time.UTC)
	store, err := OpenEffectOutboxStore(ctx, filepath.Join(t.TempDir(), "collision_outbox.db"))
	if err != nil {
		t.Fatalf("OpenEffectOutboxStore: %v", err)
	}
	defer store.Close()

	snapDigest := "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	batch := sampleV2Batch(now, "dec_shared_id", snapDigest)
	specs := []OutboxActionSpec{{Action: batch.Actions[0], SubjectKey: "group_grp_1"}}

	ins, err := store.CommitDecisionAndOutbox(ctx, "scope_alpha", batch, specs, now)
	if err != nil || !ins {
		t.Fatalf("initial commit failed: ins=%v err=%v", ins, err)
	}
	// Same scope + same digest is idempotent.
	ins2, err := store.CommitDecisionAndOutbox(ctx, "scope_alpha", batch, specs, now)
	if err != nil || ins2 {
		t.Fatalf("same-scope idempotent retry failed: ins=%v err=%v", ins2, err)
	}
	// Different scope + same decision_id (even matching digest!) must fail with ErrOutboxConflict.
	ins3, err := store.CommitDecisionAndOutbox(ctx, "scope_beta", batch, specs, now)
	if !errors.Is(err, ErrOutboxConflict) || ins3 {
		t.Fatalf("cross-scope decision_id collision must fail ErrOutboxConflict, got ins=%v err=%v", ins3, err)
	}
	var decCountBeta, outboxCountBeta int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM context_decisions_v2 WHERE scope_id = ?`, "scope_beta").Scan(&decCountBeta); err != nil {
		t.Fatalf("count scope_beta decisions: %v", err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM context_effect_outbox WHERE scope_id = ?`, "scope_beta").Scan(&outboxCountBeta); err != nil {
		t.Fatalf("count scope_beta outbox: %v", err)
	}
	if decCountBeta != 0 || outboxCountBeta != 0 {
		t.Fatalf("scope_beta must have 0 stored rows after rejected collision, got decisions=%d outbox=%d", decCountBeta, outboxCountBeta)
	}
}

func TestEffectOutboxRequiresLeaseStopped(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 14, 10, 0, 0, time.UTC)
	store, err := OpenEffectOutboxStore(ctx, filepath.Join(t.TempDir(), "lease_stop_outbox.db"))
	if err != nil {
		t.Fatalf("OpenEffectOutboxStore: %v", err)
	}
	defer store.Close()

	snapDigest := "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	pre := ActionPreconditionsV2{
		ExpectedPlanHead:     "plan_01",
		RequiresLeaseStopped: true,
	}

	// Active running lease (CleanLease=false) must stall promotion to ReadyToDispatch and mark stale.
	batchRunning := sampleV2Batch(now, "dec_lease_running", snapDigest)
	if _, err := store.CommitDecisionAndOutbox(ctx, "scope_lease_1", batchRunning, []OutboxActionSpec{{
		Action:        batchRunning.Actions[0],
		SubjectKey:    "group_grp_1",
		Preconditions: pre,
	}}, now); err != nil {
		t.Fatalf("Commit running lease batch: %v", err)
	}
	repBlocked, err := store.Reconcile(ctx, "scope_lease_1", contextelastic.LiveContextState{
		Now:        now,
		PlanHead:   "plan_01",
		CleanLease: false,
	}, nil)
	if err != nil {
		t.Fatalf("Reconcile CleanLease=false: %v", err)
	}
	if len(repBlocked.ReadyToDispatch) != 0 || len(repBlocked.Stale) != 1 {
		t.Fatalf("expected 0 ready / 1 stale when CleanLease=false, got ready=%d stale=%d", len(repBlocked.ReadyToDispatch), len(repBlocked.Stale))
	}
	if repBlocked.Stale[0].State != contextelastic.EffectStale || repBlocked.Stale[0].Reason != string(contextelastic.ReasonUnsafeBoundary) {
		t.Fatalf("expected stale state+reason %q, got state=%s reason=%q", contextelastic.ReasonUnsafeBoundary, repBlocked.Stale[0].State, repBlocked.Stale[0].Reason)
	}

	// Cleanly stopped lease (CleanLease=true) promotes the planned action to ReadyToDispatch.
	batchClean := sampleV2Batch(now, "dec_lease_clean", snapDigest)
	if _, err := store.CommitDecisionAndOutbox(ctx, "scope_lease_2", batchClean, []OutboxActionSpec{{
		Action:        batchClean.Actions[0],
		SubjectKey:    "group_grp_1",
		Preconditions: pre,
	}}, now); err != nil {
		t.Fatalf("Commit clean lease batch: %v", err)
	}
	repClean, err := store.Reconcile(ctx, "scope_lease_2", contextelastic.LiveContextState{
		Now:        now,
		PlanHead:   "plan_01",
		CleanLease: true,
	}, nil)
	if err != nil {
		t.Fatalf("Reconcile CleanLease=true: %v", err)
	}
	if len(repClean.ReadyToDispatch) != 1 || len(repClean.Stale) != 0 {
		t.Fatalf("expected 1 ready / 0 stale when CleanLease=true, got ready=%d stale=%d", len(repClean.ReadyToDispatch), len(repClean.Stale))
	}
}
