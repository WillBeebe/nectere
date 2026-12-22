package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func activeExperimentCompactPolicy(arm contextelastic.ArmID, mode contextelastic.Mode) ContextCompactPolicy {
	pol := DefaultContextCompactPolicy()
	pol.Mode = TaperModeActive
	pol.ElasticMode = string(mode)
	pol.ElasticArm = string(arm)
	pol.TreatmentPct = 100
	pol.CheckIntervalSteps = 1
	pol.MinStepsSinceCheckpoint = 4
	pol.CooldownSec = 1
	pol.MaxCompactionsPerGen = 4
	pol.SafeStepGate = true
	pol.CompactOnModelSwitch = true
	pol.OffloadCheckpointModel = true
	return NormalizeContextCompactPolicy(pol)
}

func TestContextElastic_DefaultModeOffPreservesBaseline(t *testing.T) {
	t.Setenv(EnvContextElasticMode, "")
	t.Setenv(EnvContextElasticArm, "")

	h := newTestHarness(t, withStoppedPromptSupervisor())
	el := h.mgr.ContextElastic()
	if el == nil {
		t.Fatal("expected lazy swarmContextElastic")
	}
	// Q10: unset NECTERE_CONTEXT_ELASTIC_MODE defaults to observation-only ModeShadow.
	if got := el.EffectiveMode(); got != contextelastic.ModeShadow {
		t.Fatalf("default EffectiveMode = %q, want %q", got, contextelastic.ModeShadow)
	}
	// Explicit NECTERE_CONTEXT_ELASTIC_MODE=off preserves ModeOff baseline.
	t.Setenv(EnvContextElasticMode, string(contextelastic.ModeOff))
	h.mgr.SetContextCompactPolicy(ContextCompactPolicyFromEnv())
	if got := el.EffectiveMode(); got != contextelastic.ModeOff {
		t.Fatalf("explicit off EffectiveMode = %q, want %q", got, contextelastic.ModeOff)
	}
	pol := h.mgr.ContextCompactPolicy()
	if eff := EffectiveContextElasticArm(pol, "swm-off", "t1"); eff != contextelastic.ArmProductionRef {
		t.Fatalf("default EffectiveContextElasticArm = %q, want %q", eff, contextelastic.ArmProductionRef)
	}

	out, err := el.EvaluateResidentDecision(context.Background(), ResidentEvalInput{
		SwarmID:          "swm-off",
		TaskName:         "t1",
		MemberName:       "w1",
		Role:             RoleWorker,
		Mode:             contextelastic.ModeOff,
		CurrentCtxTokens: 220_000,
		HardWindowTokens: 200_000,
		CacheCold:        true,
	})
	if err != nil {
		t.Fatalf("EvaluateResidentDecision ModeOff: %v", err)
	}
	if out.SwarmAction != decisions.CompactActionKeep || out.ElasticAct != contextelastic.ActionKeep || !out.ShadowOnly {
		t.Fatalf("ModeOff must keep without mutating: %+v", out)
	}
	if stats := el.Stats(); stats.LegacyEvalSyncCount != 0 || stats.ResidentEvalCount != 0 {
		t.Fatalf("ModeOff must not invoke resident or EvaluateSync counters: %+v", stats)
	}

	admitOut, err := el.AdmitBoardDelta(context.Background(), time.Now().UTC(), "swm-off", "w1", "c1", contextelastic.ArmH, nil, 0, 8)
	if err != nil {
		t.Fatalf("AdmitBoardDelta ModeOff: %v", err)
	}
	if admitOut.Enabled || !admitOut.CursorAdvanceAllowed {
		t.Fatalf("AdmitBoardDelta ModeOff must be no-op enabled=false: %+v", admitOut)
	}
}

func TestContextElastic_ArmMaskIsolationStandaloneAndPiggyback(t *testing.T) {
	// Direct ArmMask unit checks across standalone compact and model-switch piggyback.
	for _, arm := range []contextelastic.ArmID{contextelastic.ArmA, contextelastic.ArmB} {
		if ok, reason := CheckArmAllows(arm, contextelastic.ActionCompact, false); ok || reason != contextelastic.ReasonArmDisallowed {
			t.Fatalf("arm %s must forbid standalone compaction, got ok=%v reason=%s", arm, ok, reason)
		}
		if ok, reason := CheckArmAllows(arm, contextelastic.ActionCompact, true); ok || reason != contextelastic.ReasonArmDisallowed {
			t.Fatalf("arm %s must forbid piggyback compaction, got ok=%v reason=%s", arm, ok, reason)
		}
	}
	for _, arm := range []contextelastic.ArmID{contextelastic.ArmC, contextelastic.ArmD, contextelastic.ArmF, contextelastic.ArmG} {
		if ok, _ := CheckArmAllows(arm, contextelastic.ActionCompact, true); ok {
			t.Fatalf("arm %s lacks joint transition and must forbid piggyback compaction", arm)
		}
	}
	if ok, reason := CheckArmAllows(contextelastic.ArmG, contextelastic.ActionCompact, false); !ok {
		t.Fatalf("arm %s should allow standalone compaction, got ok=%v reason=%s", contextelastic.ArmG, ok, reason)
	}
	for _, arm := range []contextelastic.ArmID{contextelastic.ArmE, contextelastic.ArmH, contextelastic.ArmProductionRef} {
		if ok, reason := CheckArmAllows(arm, contextelastic.ActionCompact, true); !ok {
			t.Fatalf("arm %s should allow piggyback compaction, got ok=%v reason=%s", arm, ok, reason)
		}
	}

	// End-to-end Arm A/B standalone suppression AND piggyback suppression through controllers.
	for _, tc := range []struct {
		arm           contextelastic.ArmID
		wantCompact   bool
		wantPiggyback bool
	}{
		{arm: contextelastic.ArmA, wantCompact: false, wantPiggyback: false},
		{arm: contextelastic.ArmB, wantCompact: false, wantPiggyback: false},
		{arm: contextelastic.ArmH, wantCompact: true, wantPiggyback: true},
	} {
		t.Run("arm_"+string(tc.arm), func(t *testing.T) {
			t.Setenv(EnvCompactMode, TaperModeActive)
			t.Setenv(EnvContextElasticMode, string(contextelastic.ModeExperiment))
			t.Setenv(EnvContextElasticArm, string(tc.arm))

			tr := &taperTestTransport{}
			h, tls, _ := newTaperTestHarness(t, tr)
			healthyCatalog := makeCatalogWith(time.Now().UTC(), map[string]float64{
				synthBucketLite:      85,
				synthBucketFlashNext: 45,
				synthBucketProNext:   90,
				synthBucket3P:        85,
			})
			tls.setModels(healthyCatalog)
			h.mgr.bucketCtrl.UpdateFromModels(healthyCatalog)
			h.mgr.SetContextCompactPolicy(activeExperimentCompactPolicy(tc.arm, contextelastic.ModeExperiment))

			f := h.initSwarm("arm-"+string(tc.arm), "Arm test", "Verify standalone and piggyback isolation", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
			})
			w := spawnTaperable(f, "w1", "pro-next")
			f.task("t_arm", "Task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"arm.go"} })
			rec := claimAndWake(f, "t_arm", w.Name)
			conv := f.conv(w.Name)

			tls.setSessionState(conv, lsclient.SessionState{
				Status:               "CASCADE_RUN_STATUS_RUNNING",
				StepCount:            20,
				StepsSinceCheckpoint: 15,
				Usage:                &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 20_000, CacheReadTokens: 170_000, ModelCalls: 4},
			})

			applied, _, err := h.mgr.MaybeEvaluateContextCompact(h.ctx, f.id, "t_arm", w.Name, "mid_task")
			if err != nil {
				t.Fatalf("MaybeEvaluateContextCompact: %v", err)
			}
			if !tc.wantCompact && applied {
				t.Fatalf("arm %s must NOT actuate standalone compaction", tc.arm)
			}
			if tc.wantCompact && !shouldActuateElasticStandalone(h.mgr.ContextCompactPolicy(), contextelastic.ModeExperiment, tc.arm, RoleWorker, "treatment", decisions.CompactActionCompactNow, 0.90, false) {
				t.Fatalf("arm %s should allow standalone compaction", tc.arm)
			}
			if gotLegacy := h.mgr.ContextElastic().Stats().LegacyEvalSyncCount; gotLegacy != 0 {
				t.Fatalf("arm %s resident compaction eval should not call legacy EvaluateSync, got %d", tc.arm, gotLegacy)
			}

			// Verify model-switch piggyback gating on resolveMidTaskSwitchCompact.
			target := TaperRungDecision{
				Enum:       synthCodeFlashNext,
				Label:      "Flash Next",
				Category:   ModelExpCategoryModelTier,
				Checkpoint: InferModelCheckpoint("Flash Next", synthCodeFlashNext, "flash-next"),
			}
			compactSwitch, _ := h.mgr.dynamicModel.resolveMidTaskSwitchCompact(
				h.ctx,
				taperTaskKey{swarmID: f.id, taskName: "t_arm"},
				rec.Generation,
				ModelExpCategoryModelTier,
				"",
				"",
				"Pro Next",
				synthCodeProNext,
				"pro-next",
				target,
				&lsclient.TokenUsage{LastCallContextTokens: 120_000, InputTokens: 120_000},
				healthyCatalog,
			)
			if compactSwitch != tc.wantPiggyback {
				t.Fatalf("arm %s resolveMidTaskSwitchCompact compact=%v, want %v (transportReqs=%d)", tc.arm, compactSwitch, tc.wantPiggyback, len(tr.snapshotReqs("")))
			}
		})
	}
}

func TestContextElastic_ResidentScoringZeroEvaluateSyncFallback(t *testing.T) {
	t.Setenv(EnvContextElasticMode, string(contextelastic.ModeExperiment))
	t.Setenv(EnvContextElasticArm, string(contextelastic.ArmH))

	// Construct Manager WITHOUT any JevRunner (JevRunner() == nil) using *taperTestLS.
	h, tls, _ := newTaperTestHarness(t, nil)
	h.mgr.promptSupervisor.Stop()
	h.mgr.SetContextCompactPolicy(activeExperimentCompactPolicy(contextelastic.ArmH, contextelastic.ModeExperiment))
	if h.mgr.JevRunner() != nil {
		t.Fatal("precondition violated: expected JevRunner() == nil")
	}

	el := h.mgr.ContextElastic()
	budgets, err := el.Budgets().InitSwarmBudgets("swm-res", contextelastic.MeteringToken, 300_000, 120_000, 120_000, 60_000, 200_000, 140_000, contextelastic.HeadroomReservation{
		OutputTokens:     4096,
		ReasoningTokens:  2048,
		ToolSchemaTokens: 2048,
		PinnedTokens:     4096,
		RecoveryTokens:   2048,
	})
	if err != nil {
		t.Fatalf("InitSwarmBudgets: %v", err)
	}

	f := h.initSwarm("swm-res", "Resident scoring", "Verify JevRunner nil path")
	w := f.spawn("w_res", RoleWorker, "pro-next")
	f.task("t_res", "Resident eval", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"res.go"} })
	f.claim("t_res", w.Name)
	conv := f.conv(w.Name)

	tls.setSessionState(conv, lsclient.SessionState{
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		StepCount:            22,
		StepsSinceCheckpoint: 18,
		ReadSteps:            10,
		Usage:                &lsclient.TokenUsage{LastCallContextTokens: 185_000, InputTokens: 20_000, CacheReadTokens: 165_000, ModelCalls: 6},
	})

	_, action, err := h.mgr.MaybeEvaluateContextCompact(h.ctx, f.id, "t_res", w.Name, "mid_task")
	if err != nil {
		t.Fatalf("MaybeEvaluateContextCompact with JevRunner==nil failed: %v", err)
	}
	if action == "" {
		t.Fatal("expected non-empty resident swarm action")
	}

	// Also invoke EvaluateResidentDecision directly with budget snapshot in Shadow mode.
	bSnap := budgets.Root()
	shadowOut, err := el.EvaluateResidentDecision(h.ctx, ResidentEvalInput{
		SwarmID:            f.id,
		TaskName:           "t_res",
		MemberName:         w.Name,
		ConvID:             conv,
		Role:               RoleWorker,
		Arm:                contextelastic.ArmH,
		Mode:               contextelastic.ModeShadow,
		TriggerPoint:       "mid_task",
		Generation:         1,
		Metering:           decisions.MeteringClassWTU,
		CurrentModel:       "pro-next",
		CurrentCtxTokens:   192_000,
		HardWindowTokens:   200_000,
		RemainingCalls:     contextelastic.Int64Range{Min: 4, Max: 8},
		BudgetRemainingPct: 70,
		CacheCold:          true,
		RestoreAvailable:   true,
		AtIdleBoundary:     true,
		CleanLease:         true,
		Budget:             &bSnap,
		Now:                time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("EvaluateResidentDecision shadow: %v", err)
	}
	if !shadowOut.ShadowOnly {
		t.Fatalf("shadow mode must force ShadowOnly=true: %+v", shadowOut)
	}

	stats := el.Stats()
	if stats.ResidentEvalCount < 2 {
		t.Fatalf("expected >= 2 resident evaluations, got %+v", stats)
	}
	if stats.LegacyEvalSyncCount != 0 {
		t.Fatalf("resident path must never silently fall back to EvaluateSync, got LegacyEvalSyncCount=%d", stats.LegacyEvalSyncCount)
	}
}

func TestContextElastic_SingleOwnerGateFencesAndRaceMatrix(t *testing.T) {
	cfg := contextelastic.DefaultRolloutConfig()
	cfg.Mode = contextelastic.ModeExperiment
	cfg.PolicyRevision = "pol_v1"
	gate, err := NewContextActionGate(cfg)
	if err != nil {
		t.Fatalf("NewContextActionGate: %v", err)
	}
	now := time.Now().UTC()

	basePre := func() ContextActionPreconditions {
		return ContextActionPreconditions{
			SwarmID:        "swm-gate",
			TaskName:       "t_gate",
			MemberName:     "w1",
			ConvID:         "conv-gate-1",
			Role:           RoleWorker,
			Arm:            contextelastic.ArmH,
			Generation:     2,
			PolicyRevision: "pol_v1",
		}
	}

	// 1. Concurrent exclusive owners: only 1 acquires at a time.
	const contenders = 16
	var (
		acquiredCount atomic.Int64
		wg            sync.WaitGroup
		winners       = make(chan *ContextActionTicket, contenders)
	)
	for i := range contenders {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			owner := []ContextActionOwner{ActionOwnerCompact, ActionOwnerTaper, ActionOwnerSupervisor, ActionOwnerRotation, ActionOwnerRemote}[idx%5]
			tkt, _, aErr := gate.TryAcquire(owner, contextelastic.ActionCompact, fmt.Sprintf("dec_%d", idx), basePre())
			if aErr == nil && tkt != nil {
				acquiredCount.Add(1)
				winners <- tkt
			}
		}(i)
	}
	wg.Wait()
	close(winners)
	if got := acquiredCount.Load(); got != 1 {
		t.Fatalf("single-owner gate must admit exactly 1 concurrent contender, got %d", got)
	}
	winTicket := <-winners
	gate.Release(winTicket)

	// 2. Claim-next-ready pending stage -> ResumePending succeeds on match, fails on stale gen or hot reload.
	pendingTkt, reason := gate.BeginPending(ActionOwnerCompact, contextelastic.ActionCompact, "dec_pend_1", basePre())
	if pendingTkt == nil || reason != contextelastic.ReasonOK {
		t.Fatalf("BeginPending failed: tkt=%v reason=%s", pendingTkt, reason)
	}
	stalePre := basePre()
	stalePre.Generation = 1
	if resumed, rsn := gate.ResumePending(pendingTkt.TicketID, stalePre); resumed != nil || rsn != contextelastic.ReasonStaleRevision {
		t.Fatalf("ResumePending with stale gen should fail with ReasonStaleRevision, got (%v, %s)", resumed, rsn)
	}
	pendingTkt2, reason := gate.BeginPending(ActionOwnerCompact, contextelastic.ActionCompact, "dec_pend_2", basePre())
	if pendingTkt2 == nil || reason != contextelastic.ReasonOK {
		t.Fatalf("BeginPending(2) failed: %v %s", pendingTkt2, reason)
	}
	resumed, rsn := gate.ResumePending(pendingTkt2.TicketID, basePre())
	if resumed == nil || rsn != contextelastic.ReasonOK {
		t.Fatalf("ResumePending valid should succeed, got (%v, %s)", resumed, rsn)
	}

	// 3. Report, stale gen, pending ballot, streaming fences on VerifyCommitFence and TryAcquire.
	if ok, rsn := gate.VerifyCommitFence(resumed, 2, true, false, false); ok || rsn != contextelastic.ReasonUnsafeBoundary {
		t.Fatalf("reported work must fail commit fence with ReasonUnsafeBoundary, got (%v, %s)", ok, rsn)
	}
	if ok, rsn := gate.VerifyCommitFence(resumed, 2, false, true, false); ok || rsn != contextelastic.ReasonPendingReviewOrVote {
		t.Fatalf("pending ballot/review must fail commit fence with ReasonPendingReviewOrVote, got (%v, %s)", ok, rsn)
	}
	if ok, rsn := gate.VerifyCommitFence(resumed, 2, false, false, true); ok || rsn != contextelastic.ReasonStreamingActive {
		t.Fatalf("streaming must fail commit fence with ReasonStreamingActive, got (%v, %s)", ok, rsn)
	}
	if ok, rsn := gate.VerifyCommitFence(resumed, 1, false, false, false); ok || rsn != contextelastic.ReasonStaleRevision {
		t.Fatalf("stale generation must fail commit fence with ReasonStaleRevision, got (%v, %s)", ok, rsn)
	}
	gate.ObserveGeneration("swm-gate", "t_gate", "w1", 5)
	if tkt, rsn, _ := gate.TryAcquire(ActionOwnerTaper, contextelastic.ActionChangeModel, "dec_stale", basePre()); tkt != nil || rsn != contextelastic.ReasonStaleRevision {
		t.Fatalf("stale TryAcquire gen=2 after gen=5 observed must fail with ReasonStaleRevision, got (%v, %s)", tkt, rsn)
	}
	if ok, rsn := gate.VerifyCommitFence(resumed, 2, false, false, false); ok || rsn != contextelastic.ReasonStaleRevision {
		t.Fatalf("VerifyCommitFence after higher gen observed must fail with ReasonStaleRevision, got (%v, %s)", ok, rsn)
	}

	// 4. Hot reload fences in-flight ticket.
	gate.Release(resumed)
	hiGen := basePre()
	hiGen.Generation = 5
	tktHot, rsn, err := gate.TryAcquire(ActionOwnerCompact, contextelastic.ActionCompact, "dec_hot", hiGen)
	if err != nil || tktHot == nil || rsn != contextelastic.ReasonOK {
		t.Fatalf("TryAcquire gen=5 failed: %v %s", err, rsn)
	}
	epoch := gate.UpdatePolicyRevision("pol_v2", contextelastic.ModeExperiment, contextelastic.FeatureToggles{NativeCompact: true})
	if epoch < 2 {
		t.Fatalf("expected bumped policy epoch, got %d", epoch)
	}
	if ok, rsn := gate.VerifyCommitFence(tktHot, 5, false, false, false); ok || rsn != contextelastic.ReasonStaleRevision {
		t.Fatalf("hot reload must fence in-flight ticket with ReasonStaleRevision, got (%v, %s)", ok, rsn)
	}
	gate.Release(tktHot)

	// 5. No duplicate checkpoint on concurrent ReserveCheckpointOnce calls.
	var dupWins atomic.Int64
	var dupWG sync.WaitGroup
	for range 12 {
		dupWG.Add(1)
		go func() {
			defer dupWG.Done()
			if gate.ReserveCheckpointOnce("swm-gate", "t_gate", 5, "step_42") {
				dupWins.Add(1)
			}
		}()
	}
	dupWG.Wait()
	if dupWins.Load() != 1 {
		t.Fatalf("expected exactly 1 checkpoint reservation winner, got %d", dupWins.Load())
	}

	// 6. Ambiguous RPC freezes session until ReconcileAmbiguousReceipt + ClearEmergencyStop.
	hiGen2 := hiGen
	hiGen2.PolicyRevision = "pol_v2"
	ambTkt, _, _ := gate.TryAcquire(ActionOwnerCompact, contextelastic.ActionCompact, "dec_amb", hiGen2)
	if ambTkt == nil {
		t.Fatal("expected acquire before ambiguous RPC")
	}
	gate.CommitAndRelease(ambTkt, &contextelastic.EffectReceipt{
		SchemaVersion:      contextelastic.SchemaVersion,
		ReceiptID:          "rcpt_amb_1",
		DecisionID:         "dec_amb",
		ScopeID:            "swm-gate",
		Action:             contextelastic.ActionCompact,
		State:              contextelastic.EffectUnknown,
		Reason:             contextelastic.ReasonAmbiguousOutcome,
		Mode:               contextelastic.ModeExperiment,
		Arm:                contextelastic.ArmH,
		HostSurface:        contextelastic.HostAntigravity,
		Metering:           contextelastic.MeteringToken,
		Source:             "swarm_gate",
		ObservationHorizon: "immediate",
		RecordedAt:         now,
	})
	if tkt, rsn, _ := gate.TryAcquire(ActionOwnerCompact, contextelastic.ActionCompact, "dec_blocked", hiGen2); tkt != nil || (rsn != contextelastic.ReasonEmergencyStop && rsn != contextelastic.ReasonAmbiguousOutcome) {
		t.Fatalf("ambiguous RPC must block subsequent mutations, got tkt=%v rsn=%s", tkt, rsn)
	}
	if _, err := gate.ReconcileAmbiguousReceipt("conv-gate-1", "rcpt_amb_1", contextelastic.EffectConfirmed, "hoff_ok", now); err != nil {
		t.Fatalf("ReconcileAmbiguousReceipt: %v", err)
	}
	if err := gate.ClearEmergencyStop("pol_v3", contextelastic.ModeExperiment, contextelastic.FeatureToggles{NativeCompact: true}); err != nil {
		t.Fatalf("ClearEmergencyStop after reconcile: %v", err)
	}

	// 7. Rollback with in-flight actions & handle retrieval preservation during EmergencyStop / ModeOff.
	hdl := contextelastic.ScopeHandle{
		HandleID:      "hdl_keep_during_stop",
		ScopeID:       "swm-gate",
		SourceKind:    "board_delta",
		SourceVersion: 1,
		OriginRole:    RoleWorker,
		Purpose:       "pre_invocation_delta",
		Trust:         contextelastic.TrustAuthoritative,
		ExpiresAt:     now.Add(10 * time.Minute),
	}
	if err := gate.RegisterRetrievalHandle(hdl); err != nil {
		t.Fatalf("RegisterRetrievalHandle: %v", err)
	}
	emptyHdl := hdl
	emptyHdl.HandleID = "hdl_empty_scope"
	emptyHdl.ScopeID = ""
	if err := gate.RegisterRetrievalHandle(emptyHdl); err == nil {
		t.Fatal("empty ScopeID on RegisterRetrievalHandle must be rejected")
	}
	hiGen3 := hiGen2
	hiGen3.PolicyRevision = "pol_v3"
	inFlightTkt, _, err := gate.TryAcquire(ActionOwnerCompact, contextelastic.ActionCompact, "dec_inflight", hiGen3)
	if err != nil || inFlightTkt == nil {
		t.Fatalf("acquire before emergency stop: %v", err)
	}
	recon, err := gate.TriggerEmergencyStop("rollback_drill", now)
	if err != nil {
		t.Fatalf("TriggerEmergencyStop: %v", err)
	}
	if len(recon.ReconciledReceipts) == 0 && recon.UncertainNativeCompacts == 0 {
		t.Fatalf("expected rollback reconciliation to capture in-flight compact lease: %+v", recon)
	}
	if _, ok, _ := gate.CanRetrieveHandle(now.Add(time.Minute), "swm-gate", RoleWorker, "pre_invocation_delta", hdl.HandleID); !ok {
		t.Fatal("authorized handle retrieval MUST remain allowed during EmergencyStop before expiry")
	}
	if _, ok, _ := gate.CanRetrieveHandle(now.Add(time.Minute), "", RoleWorker, "pre_invocation_delta", hdl.HandleID); ok {
		t.Fatal("empty scope handle retrieval during EmergencyStop must be denied")
	}
	if _, ok, _ := gate.CanRetrieveHandle(now.Add(time.Minute), "other-scope", RoleWorker, "pre_invocation_delta", hdl.HandleID); ok {
		t.Fatal("cross-scope handle retrieval must be denied")
	}
	if _, ok, _ := gate.CanRetrieveHandle(now.Add(20*time.Minute), "swm-gate", RoleWorker, "pre_invocation_delta", hdl.HandleID); ok {
		t.Fatal("expired handle retrieval must be denied")
	}
	// Verify explicit retrieval also stays allowed during ModeOff while rejecting empty/cross-scope handles.
	gateOff, err := NewContextActionGate(contextelastic.DefaultRolloutConfig())
	if err != nil {
		t.Fatalf("NewContextActionGate ModeOff: %v", err)
	}
	if err := gateOff.RegisterRetrievalHandle(hdl); err != nil {
		t.Fatalf("RegisterRetrievalHandle in ModeOff: %v", err)
	}
	if _, ok, _ := gateOff.CanRetrieveHandle(now.Add(time.Minute), "swm-gate", RoleWorker, "pre_invocation_delta", hdl.HandleID); !ok {
		t.Fatal("authorized handle retrieval MUST remain allowed during ModeOff before expiry")
	}
	if _, ok, _ := gateOff.CanRetrieveHandle(now.Add(time.Minute), "swm-other", RoleWorker, "pre_invocation_delta", hdl.HandleID); ok {
		t.Fatal("cross-scope swarm handle retrieval during ModeOff must be denied")
	}
	gate.Release(inFlightTkt)

	// 8. Shutdown fences future acquisitions cleanly.
	gate.Close(now)
	if tkt, rsn, _ := gate.TryAcquire(ActionOwnerTaper, contextelastic.ActionChangeModel, "dec_closed", hiGen3); tkt != nil || rsn != contextelastic.ReasonEmergencyStop {
		t.Fatalf("shutdown gate must refuse acquisition with ReasonEmergencyStop, got (%v, %s)", tkt, rsn)
	}
}

func TestContextElastic_WorkerRotationNoOrphansAndRace(t *testing.T) {
	cfg := contextelastic.DefaultRolloutConfig()
	cfg.Mode = contextelastic.ModeExperiment
	cfg.PolicyRevision = "pol_rot_v1"
	gate, err := NewContextActionGate(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rot := NewWorkerRotationController(gate)
	now := time.Now().UTC()

	var (
		cleanMu  sync.Mutex
		cleaned  []string
		cleanErr = func(_ context.Context, fresh string) {
			cleanMu.Lock()
			cleaned = append(cleaned, fresh)
			cleanMu.Unlock()
		}
	)
	cleanedSnapshot := func() []string {
		cleanMu.Lock()
		defer cleanMu.Unlock()
		return slices.Clone(cleaned)
	}

	pre := contextelastic.RotationPreconditions{
		AtIdleBoundary:      true,
		SupportedAtomicBind: true,
		ReversibleRoute:     true,
	}

	// 1. Failed Validate abandons and cleans up FreshConvID with zero orphaned worker.
	att1, err := rot.Prepare(PrepareRotationRequest{
		SwarmID:        "swm-rot",
		TaskName:       "t_rot",
		MemberName:     "w1",
		Role:           RoleWorker,
		OldConvID:      "conv-old-1",
		FreshConvID:    "conv-fresh-1",
		TaskGen:        1,
		PolicyRevision: "pol_rot_v1",
		Preconditions:  pre,
		Now:            now,
		CleanupFresh:   cleanErr,
	})
	if err != nil {
		t.Fatalf("Prepare(att1): %v", err)
	}
	if _, dupErr := rot.Prepare(PrepareRotationRequest{
		SwarmID:        "swm-rot",
		TaskName:       "t_rot",
		MemberName:     "w1",
		Role:           RoleWorker,
		OldConvID:      "conv-old-1",
		FreshConvID:    "conv-fresh-dup",
		TaskGen:        1,
		PolicyRevision: "pol_rot_v1",
		Preconditions:  pre,
		Now:            now,
		CleanupFresh:   cleanErr,
	}); dupErr == nil {
		t.Fatal("concurrent Prepare on same member must fail")
	}
	if !slices.Contains(cleanedSnapshot(), "conv-fresh-dup") {
		t.Fatalf("rejected concurrent Prepare must clean up orphan conv-fresh-dup, cleaned=%v", cleanedSnapshot())
	}

	badPre := pre
	badPre.PendingReviewOrVote = true
	if vErr := rot.Validate(context.Background(), att1.AttemptID, contextelastic.HandoffReconstructionCheck{
		Digest:           att1.Handoff.Digest,
		TaskID:           att1.Handoff.TaskID,
		TaskGeneration:   att1.Handoff.TaskGeneration,
		PlanHead:         att1.Handoff.PlanHead,
		AuthorityEpoch:   att1.Handoff.AuthorityEpoch,
		VerificationReqs: att1.Handoff.VerificationRequirements,
	}, badPre, 1, false); vErr == nil {
		t.Fatal("Validate with pending review/ballot must fail")
	}
	if !slices.Contains(cleanedSnapshot(), "conv-fresh-1") {
		t.Fatalf("abandoned Validate must clean conv-fresh-1, cleaned=%v", cleanedSnapshot())
	}
	if rot.ActiveAttempts() != 0 {
		t.Fatalf("expected 0 active attempts after abandon, got %d", rot.ActiveAttempts())
	}
	if cur := rot.ActiveSessionForMember("swm-rot", "w1"); cur != "conv-old-1" {
		t.Fatalf("abandoned rotation must preserve OldConvID conv-old-1, got %q", cur)
	}

	// 2. Successful 4-phase Prepare -> Validate -> AtomicBind -> Release swaps ActiveSessionForMember cleanly.
	cleanBefore := len(cleanedSnapshot())
	att2, err := rot.Prepare(PrepareRotationRequest{
		SwarmID:        "swm-rot",
		TaskName:       "t_rot",
		MemberName:     "w1",
		Role:           RoleWorker,
		OldConvID:      "conv-old-1",
		FreshConvID:    "conv-fresh-2",
		TaskGen:        2,
		PolicyRevision: "pol_rot_v1",
		Preconditions:  pre,
		Now:            now,
		CleanupFresh:   cleanErr,
	})
	if err != nil {
		t.Fatalf("Prepare(att2): %v", err)
	}
	if err := rot.Validate(context.Background(), att2.AttemptID, contextelastic.HandoffReconstructionCheck{
		Digest:           att2.Handoff.Digest,
		TaskID:           att2.Handoff.TaskID,
		TaskGeneration:   att2.Handoff.TaskGeneration,
		PlanHead:         att2.Handoff.PlanHead,
		AuthorityEpoch:   att2.Handoff.AuthorityEpoch,
		VerificationReqs: att2.Handoff.VerificationRequirements,
	}, pre, 2, false); err != nil {
		t.Fatalf("Validate(att2): %v", err)
	}
	if err := rot.AtomicBind(context.Background(), att2.AttemptID, "t_rot", 2, pre, 2, false); err != nil {
		t.Fatalf("AtomicBind(att2): %v", err)
	}
	if err := rot.Release(context.Background(), att2.AttemptID); err != nil {
		t.Fatalf("Release(att2): %v", err)
	}
	if cur := rot.ActiveSessionForMember("swm-rot", "w1"); cur != "conv-fresh-2" {
		t.Fatalf("completed rotation ActiveSessionForMember = %q, want conv-fresh-2", cur)
	}
	if len(cleanedSnapshot()) != cleanBefore {
		t.Fatalf("successful rotation must not clean up FreshConvID: %v", cleanedSnapshot())
	}

	// 3. CheckRotationPreconditionsFromSwarmLocked fails closed on pending witness review / ballot / other lease.
	h := newTestHarness(t, withStoppedPromptSupervisor())
	f := h.initSwarm("swm-rot-pre", "Rotation preconditions", "Detect pending obligations")
	w := f.spawn("w_rot", RoleWorker, "pro-next")
	v := f.spawn("v_rot", RoleVerifier, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.task("t_active", "Active work", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a.go"}; r.Witnesses = []string{v.Name} })
	f.task("t_other", "Other active", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"b.go"} })
	f.task("t_rev", "Pending review", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"c.go"}; r.Witnesses = []string{w.Name} })
	f.claim("t_active", w.Name)
	if _, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_other", Assignee: w.Name, AllowMultiLease: true}); err != nil {
		t.Fatalf("ClaimTask(t_other) with AllowMultiLease: %v", err)
	}
	f.claim("t_rev", v.Name)
	f.report(v.Name, "t_rev", "need review")
	ls := f.live()
	ls.mu.RLock()
	rp := CheckRotationPreconditionsFromSwarmLocked(ls, ls.aggregate.Member(w.Name), ls.aggregate.Task("t_active"), true, false, true, true)
	ls.mu.RUnlock()
	if !rp.OtherActiveLeases || !rp.PendingReviewOrVote {
		t.Fatalf("expected OtherActiveLeases=true and PendingReviewOrVote=true, got %+v", rp)
	}

	// 4. Parallel -race stress over Prepare/Abandon on distinct workers.
	var raceWG sync.WaitGroup
	for i := range 8 {
		raceWG.Add(1)
		go func(idx int) {
			defer raceWG.Done()
			mem := fmt.Sprintf("w_race_%d", idx)
			fresh := fmt.Sprintf("conv_race_fresh_%d", idx)
			att, pErr := rot.Prepare(PrepareRotationRequest{
				SwarmID:        "swm-rot-race",
				TaskName:       fmt.Sprintf("t_race_%d", idx),
				MemberName:     mem,
				Role:           RoleWorker,
				OldConvID:      fmt.Sprintf("conv_race_old_%d", idx),
				FreshConvID:    fresh,
				TaskGen:        1,
				PolicyRevision: "pol_rot_v1",
				Preconditions:  pre,
				Now:            now,
				CleanupFresh:   cleanErr,
			})
			if pErr != nil {
				return
			}
			_ = rot.Abandon(context.Background(), att.AttemptID, contextelastic.ReasonUnsafeBoundary)
		}(i)
	}
	raceWG.Wait()
}

func TestContextElastic_VerifierReserveAffinityAndRemoteAdvice(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor())
	el := h.mgr.ContextElastic()

	// 1. Hierarchical BudgetLedger: verifier reserve isolation prevents worker/coord borrow.
	ledger, err := el.Budgets().InitSwarmBudgets("swm-bud", contextelastic.MeteringToken, 1000, 400, 400, 200, 200_000, 140_000, contextelastic.HeadroomReservation{
		OutputTokens:     50,
		ReasoningTokens:  25,
		ToolSchemaTokens: 25,
		PinnedTokens:     25,
		RecoveryTokens:   25,
	})
	if err != nil {
		t.Fatalf("InitSwarmBudgets: %v", err)
	}
	coordSnap, okC := ledger.Node(contextelastic.OpaqueToken("bcoord", "swm-bud", false))
	workerSnap, okW := ledger.Node(contextelastic.OpaqueToken("bwork", "swm-bud", false))
	verSnap, okV := ledger.Node(contextelastic.OpaqueToken("bver", "swm-bud", false))
	if !okC || !okW || !okV {
		t.Fatalf("missing child budget nodes: coord=%v worker=%v ver=%v", okC, okW, okV)
	}
	if coordSnap.SoftBorrowLimit != 200 || workerSnap.SoftBorrowLimit != 200 || verSnap.SoftBorrowLimit != 0 || verSnap.AllowLend {
		t.Fatalf("unexpected child budget borrow/lend limits: coord=%+v worker=%+v ver=%+v", coordSnap, workerSnap, verSnap)
	}
	coordID, workerID, verID := coordSnap.NodeID, workerSnap.NodeID, verSnap.NodeID
	if _, err := el.Budgets().BorrowSoft("swm-bud", workerID, verID, "steal-ver", 1); !errors.Is(err, contextelastic.ErrAuthorityDenied) {
		t.Fatalf("worker borrow from verifier reserve must return ErrAuthorityDenied, got %v", err)
	}
	if _, err := el.Budgets().BorrowSoft("swm-bud", coordID, verID, "steal-ver-coord", 1); !errors.Is(err, contextelastic.ErrAuthorityDenied) {
		t.Fatalf("coordinator borrow from verifier reserve must return ErrAuthorityDenied, got %v", err)
	}
	if _, err := el.Budgets().BorrowSoft("swm-bud", workerID, coordID, "borrow-coord-ok", 50); err != nil {
		t.Fatalf("authorized worker borrow from coordinator failed: %v", err)
	}
	if _, err := el.Budgets().BorrowSoft("swm-bud", workerID, coordID, "borrow-coord-over", 151); !errors.Is(err, contextelastic.ErrBudgetExceeded) {
		t.Fatalf("borrow exceeding SoftBorrowLimit must fail ErrBudgetExceeded, got %v", err)
	}

	// 2. Worker affinity defaults strictly to RankingOnly.
	affRes, err := el.RankWorkersWithAffinity(context.Background(), contextelastic.AffinityRequest{
		TaskID:            "t_aff",
		TaskScopeID:       "scope_aff",
		TargetRole:        RoleWorker,
		EvidenceAvailable: true,
		RequiredArtifacts: []contextelastic.ScopedArtifactRef{
			{ScopeID: "scope_aff", ArtifactID: "art_ctx_1", Version: 1, Tokens: 4000},
		},
		Candidates: []contextelastic.WorkerCandidate{
			{
				WorkerID:                "w-cold",
				ScopeID:                 "scope_aff",
				Role:                    RoleWorker,
				Authorized:              true,
				QuotaOK:                 true,
				AvailableSlots:          2,
				LocalityOK:              true,
				IsFresh:                 true,
				StaleBaggageTokens:      10_000,
				StartupCostUnits:        50,
				ReconstructionCostUnits: 40,
			},
			{
				WorkerID:            "w-warm",
				ScopeID:             "scope_aff",
				Role:                RoleWorker,
				Authorized:          true,
				PriorInvolved:       true,
				QuotaOK:             true,
				AvailableSlots:      2,
				LocalityOK:          true,
				Idle:                true,
				CacheCompatible:     true,
				ProjectionSupported: true,
				ScopedArtifacts: []contextelastic.ScopedArtifactRef{
					{ScopeID: "scope_aff", ArtifactID: "art_ctx_1", Version: 1, Tokens: 4000},
				},
				StartupCostUnits: 1,
			},
		},
	}, nil)
	if err != nil {
		t.Fatalf("RankWorkersWithAffinity: %v", err)
	}
	if !affRes.RankingOnly || affRes.Mode != contextelastic.AffinityModeRankingOnly {
		t.Fatalf("affinity must remain strict RankingOnly, got %+v", affRes)
	}
	if len(affRes.Ranked) != 2 || affRes.Ranked[0].WorkerID != "w-warm" {
		t.Fatalf("expected warm same-scope worker ranked first, got %+v", affRes.Ranked)
	}

	// 3. Remote metadata-only Comlink advice: rejects content handles/raw payloads and abstains on old/silent/ZDR peers.
	now := time.Now().UTC()
	baseRemote := RemoteContextAdviceRequest{
		PeerID:                     "peer-1",
		SwarmID:                    "scope_rem",
		TaskName:                   "t_rem",
		MemberName:                 "w_rem",
		Role:                       RoleWorker,
		PeerSupportsContextElastic: true,
		PeerProtocolRev:            2,
		LastHeartbeatAt:            now.Add(-5 * time.Second),
		Now:                        now,
		Mode:                       contextelastic.ModeExperiment,
		Arm:                        contextelastic.ArmH,
		Metering:                   contextelastic.MeteringToken,
		CurrentCtxTokens:           190_000,
		HardWindowTokens:           200_000,
		RemainingCalls:             contextelastic.Int64Range{Min: 3, Max: 8},
		CacheCold:                  true,
		AtIdleBoundary:             true,
		CleanLease:                 true,
	}

	badHandle := baseRemote
	badHandle.ContainsContentHandle = true
	if res, err := el.EvaluateRemoteContextAdvice(context.Background(), badHandle); !errors.Is(err, contextelastic.ErrAuthorityDenied) || !res.Abstained || !res.MetadataOnly {
		t.Fatalf("content handle in remote advice must fail with ErrAuthorityDenied: res=%+v err=%v", res, err)
	}
	badPayload := baseRemote
	badPayload.HasRawPayload = true
	if res, err := el.EvaluateRemoteContextAdvice(context.Background(), badPayload); !errors.Is(err, contextelastic.ErrAuthorityDenied) || !res.Abstained {
		t.Fatalf("raw payload in remote advice must fail with ErrAuthorityDenied: res=%+v err=%v", res, err)
	}

	oldPeer := baseRemote
	oldPeer.PeerProtocolRev = 1
	if res, err := el.EvaluateRemoteContextAdvice(context.Background(), oldPeer); err != nil || !res.Abstained || res.Allowed || res.Reason != contextelastic.ReasonUnsupportedHost {
		t.Fatalf("old peer must abstain with ReasonUnsupportedHost: res=%+v err=%v", res, err)
	}

	silentPeer := baseRemote
	silentPeer.LastHeartbeatAt = now.Add(-5 * time.Minute)
	if res, err := el.EvaluateRemoteContextAdvice(context.Background(), silentPeer); err != nil || !res.Abstained || res.Allowed || res.Reason != contextelastic.ReasonCoverageGap {
		t.Fatalf("stale/silent peer must abstain with ReasonCoverageGap: res=%+v err=%v", res, err)
	}

	zdrPeer := baseRemote
	zdrPeer.ZeroRetention = true
	if res, err := el.EvaluateRemoteContextAdvice(context.Background(), zdrPeer); err != nil || !res.Abstained || res.Allowed || res.Reason != contextelastic.ReasonAuthorityDenied {
		t.Fatalf("ZDR peer must abstain with ReasonAuthorityDenied: res=%+v err=%v", res, err)
	}

	healthyRes, err := el.EvaluateRemoteContextAdvice(context.Background(), baseRemote)
	if err != nil {
		t.Fatalf("healthy remote advice failed: %v", err)
	}
	if !healthyRes.Allowed || healthyRes.Abstained || !healthyRes.MetadataOnly || healthyRes.PolicyRevision == "" {
		t.Fatalf("expected metadata-only advice from healthy Comlink peer, got %+v", healthyRes)
	}
}

func TestContextElastic_PreInvocationDeltaPassiveDedupeAndObligations(t *testing.T) {
	t.Setenv(EnvContextElasticMode, string(contextelastic.ModeExperiment))
	t.Setenv(EnvContextElasticArm, string(contextelastic.ArmH))

	h := newTestHarness(t, withStoppedPromptSupervisor())
	h.mgr.SetContextCompactPolicy(activeExperimentCompactPolicy(contextelastic.ArmH, contextelastic.ModeExperiment))
	el := h.mgr.ContextElastic()

	f := h.initSwarm("swm-delta", "PreInvocation delta", "Never suppress obligations")
	w := f.spawn("w_delta", RoleWorker, "")
	v := f.spawn("v_delta", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.task("t_d", "Delta work", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"delta.go"}
		r.Witnesses = []string{v.Name}
	})

	// Build a large mixed batch of >8 passive entries + mandatory obligations
	// (mention, critique/correction, witness_reviewed, accord_opened).
	now := time.Now().UTC()
	var batch []BoardEntry
	seq := uint64(1)
	addEntry := func(kind, action, author, intent string, silent bool, mentions []string, text string) uint64 {
		meta := map[string]string{}
		if intent != "" {
			meta["intent"] = intent
		}
		if silent {
			meta["silent"] = "true"
		}
		e := BoardEntry{
			Seq:       seq,
			Kind:      kind,
			Action:    action,
			Author:    author,
			Intent:    intent,
			Text:      text,
			Mentions:  mentions,
			Meta:      meta,
			Timestamp: now,
		}
		batch = append(batch, e)
		s := seq
		seq++
		return s
	}

	for i := range 6 {
		addEntry(BoardKindChat, "post", "peer_a", BoardIntentFYI, true, nil, fmt.Sprintf("passive alpha status %d", i))
		addEntry(BoardKindChat, "post", "peer_b", BoardIntentFYI, true, nil, fmt.Sprintf("passive beta status %d", i))
	}
	mentionSeq := addEntry(BoardKindChat, "post", RoleCoordinator, BoardIntentFYI, false, []string{w.Name}, "direct mention must never be suppressed")
	critiqueSeq := addEntry(BoardKindChat, "post", "peer_a", BoardIntentCritique, false, nil, "correction on shared schema")
	reviewSeq := addEntry(BoardKindCommitment, "witness_reviewed", v.Name, BoardIntentContract, false, nil, "witness review delivered")
	ballotSeq := addEntry(BoardKindCommitment, "accord_opened", RoleCoordinator, BoardIntentContract, false, nil, "accord opened")

	out1, err := el.AdmitBoardDelta(context.Background(), now, f.id, w.Name, f.conv(w.Name), contextelastic.ArmH, batch, 0, defaultBoardDeltaMaxKeep)
	if err != nil {
		t.Fatalf("AdmitBoardDelta(1): %v", err)
	}
	if !out1.Enabled || out1.OmittedObligations != 0 || !out1.CursorAdvanceAllowed {
		t.Fatalf("expected enabled admission keeping all obligations, got %+v", out1)
	}
	if out1.OmittedPassiveCount == 0 {
		t.Fatalf("expected passive duplicates omitted, got %+v", out1)
	}
	keptSeqs := make(map[uint64]bool, len(out1.KeptEntries))
	for _, ke := range out1.KeptEntries {
		keptSeqs[ke.Seq] = true
	}
	for _, reqSeq := range []uint64{mentionSeq, critiqueSeq, reviewSeq, ballotSeq} {
		if !keptSeqs[reqSeq] {
			t.Fatalf("mandatory obligation seq=%d suppressed! kept=%+v", reqSeq, out1.KeptEntries)
		}
	}

	// Second turn with same passive signatures replayed -> cross-turn passive dedupe omits repeated passive entries.
	mentionSeq2 := addEntry(BoardKindChat, "post", RoleCoordinator, BoardIntentFYI, false, []string{w.Name}, "second direct mention")
	out2, err := el.AdmitBoardDelta(context.Background(), now.Add(time.Second), f.id, w.Name, f.conv(w.Name), contextelastic.ArmH, batch, 0, defaultBoardDeltaMaxKeep)
	if err != nil {
		t.Fatalf("AdmitBoardDelta(2): %v", err)
	}
	if !slices.ContainsFunc(out2.KeptEntries, func(e BoardEntry) bool { return e.Seq == mentionSeq2 }) {
		t.Fatal("second-turn direct mention must be kept")
	}
	if out2.OmittedPassiveCount == 0 {
		t.Fatalf("expected cross-turn passive dedupe on replay, got %+v", out2)
	}

	// End-to-end Manager.BuildPreInvocationDelta: post >8 passive updates + direct mention,
	// verify direct mention is preserved cleanly.
	ls := f.live()
	for i := range 10 {
		f.post(RoleCoordinator, fmt.Sprintf("passive noise #%d", i), func(r *PostBoardRequest) {
			r.Intent = BoardIntentFYI
			r.Silent = true
		})
	}
	f.post(RoleCoordinator, "@w_delta urgent instruction", func(r *PostBoardRequest) {
		r.Intent = BoardIntentRequestReply
	})

	delta := h.mgr.BuildPreInvocationDelta(f.conv(w.Name))
	if !strings.Contains(delta, "urgent instruction") {
		t.Fatalf("BuildPreInvocationDelta must include direct mention/request_reply: %s", delta)
	}

	ls.mu.RLock()
	mem := ls.aggregate.Member(w.Name)
	beforeHead := ls.aggregate.BoardSeq()
	seenAfterAllKept := uint64(0)
	if mem != nil {
		seenAfterAllKept = mem.LastSeenPromptSeq
	}
	ls.mu.RUnlock()
	if seenAfterAllKept != beforeHead {
		t.Fatalf("expected cursor advanced to %d after all obligations kept, got %d", beforeHead, seenAfterAllKept)
	}

	// In ModeExperiment with >maxKeep mandatory mentions, AdmitBoardDelta keeps ALL obligations cleanly.
	w2 := f.spawn("w_clamp", RoleWorker, "")
	for i := range 12 {
		if i == 0 {
			f.post(RoleCoordinator, "@w_clamp earliest obligation must not be skipped")
		} else {
			f.post(RoleCoordinator, fmt.Sprintf("@w_clamp follow-up %d", i))
		}
	}
	delta2 := h.mgr.BuildPreInvocationDelta(f.conv(w2.Name))
	if !strings.Contains(delta2, "earliest obligation") {
		t.Fatalf("AdmitBoardDelta in experiment mode must keep all mandatory obligations across batch: %s", delta2)
	}

	// Under ModeShadow, admitOut.Enabled is false so legacy maxDeltaEntries=8 omits earliest
	// obligations when >8 arrive; Context Elasticity clamps LastSeenPromptSeq strictly below earliestOmittedOblig.
	h.mgr.SetContextCompactPolicy(activeExperimentCompactPolicy(contextelastic.ArmH, contextelastic.ModeShadow))
	w3 := f.spawn("w_shadow_omit", RoleWorker, "")
	f.post(RoleCoordinator, "@w_shadow_omit first obligation")
	ls.mu.RLock()
	firstObligSeq := ls.aggregate.BoardSeq()
	ls.mu.RUnlock()
	for i := range 10 {
		f.post(RoleCoordinator, fmt.Sprintf("@w_shadow_omit newer %d", i))
	}
	shadowDelta := h.mgr.BuildPreInvocationDelta(f.conv(w3.Name))
	if !strings.Contains(shadowDelta, "omitted") {
		t.Fatalf("expected omitted summary in shadow delta, got: %s", shadowDelta)
	}
	ls.mu.RLock()
	w3Mem := ls.aggregate.Member(w3.Name)
	w3Seen := uint64(0)
	if w3Mem != nil {
		w3Seen = w3Mem.LastSeenPromptSeq
	}
	ls.mu.RUnlock()
	if w3Seen >= firstObligSeq {
		t.Fatalf("LastSeenPromptSeq (%d) must NEVER advance past earliest omitted obligation (%d)", w3Seen, firstObligSeq)
	}
}

type faultInjectCompactLS struct {
	*taperTestLS

	fmu          sync.Mutex
	sendErr      error
	cancelErr    error
	waitErr      error
	waitTimedOut bool
	compactSends int
}

func newFaultInjectCompactLS() *faultInjectCompactLS {
	return &faultInjectCompactLS{taperTestLS: newTaperTestLS()}
}

func (f *faultInjectCompactLS) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	f.fmu.Lock()
	err := f.sendErr
	if p.Compact {
		f.compactSends++
	}
	f.fmu.Unlock()
	if p.Compact && err != nil {
		return err
	}
	return f.taperTestLS.SendUserCascadeMessage(ctx, p)
}

func (f *faultInjectCompactLS) CancelCascadeInvocation(ctx context.Context, cid string, killBackgroundTasks bool) error {
	f.fmu.Lock()
	err := f.cancelErr
	f.fmu.Unlock()
	if err != nil {
		return err
	}
	return f.taperTestLS.CancelCascadeInvocation(ctx, cid, killBackgroundTasks)
}

func (f *faultInjectCompactLS) WaitForConversationFullyIdle(ctx context.Context, cid string, waitForIdle bool) (bool, error) {
	f.fmu.Lock()
	err := f.waitErr
	timedOut := f.waitTimedOut
	f.fmu.Unlock()
	if err != nil || timedOut {
		return timedOut, err
	}
	return f.taperTestLS.WaitForConversationFullyIdle(ctx, cid, waitForIdle)
}

func newFaultCompactHarness(t *testing.T) (*testHarness, *faultInjectCompactLS) {
	t.Helper()
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvMeshPlacementPolicy, "")
	t.Setenv(EnvMaxLocalActive, "")
	fls := newFaultInjectCompactLS()
	healthyCatalog := makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketLite:      85,
		synthBucketFlashNext: 45,
		synthBucketProNext:   90,
		synthBucket3P:        85,
	})
	fls.setModels(healthyCatalog)
	mgr := newCascadeMgr(t, fls)
	mgr.bucketCtrl.UpdateFromModels(healthyCatalog)
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	if mgr.dynamicModel != nil {
		mgr.dynamicModel.safeStepGraceTimeout = 120 * time.Millisecond
		mgr.dynamicModel.safeStepPollInterval = 15 * time.Millisecond
		mgr.dynamicModel.waitIdleTimeout = 200 * time.Millisecond
		mgr.dynamicModel.actionRPCTimeout = 200 * time.Millisecond
	}
	if mgr.contextCompact != nil {
		mgr.contextCompact.safeStepGrace = 120 * time.Millisecond
		mgr.contextCompact.safeStepPoll = 15 * time.Millisecond
		mgr.contextCompact.waitIdleTimeout = 200 * time.Millisecond
		mgr.contextCompact.actionRPCTime = 200 * time.Millisecond
	}
	return &testHarness{t: t, ctx: context.Background(), ls: fls.testFakeLS, mgr: mgr}, fls
}

func TestContextElastic_ModeShadowCompactionTimeoutRecoversWithoutEmergencyStop(t *testing.T) {
	t.Run("local_send_timeout_recovers_and_retries_c1", func(t *testing.T) {
		h, fls := newFaultCompactHarness(t)
		pol := DefaultContextCompactPolicy()
		pol.Mode = TaperModeActive
		pol.TreatmentPct = 100
		pol.ElasticMode = string(contextelastic.ModeShadow)
		pol.ElasticArm = ""
		pol.CooldownSec = 1
		h.mgr.SetContextCompactPolicy(pol)

		f := h.initSwarm("shadow-timeout-local", "Shadow Timeout Local", "Verify ModeShadow timeout does not trigger emergency stop or burn c1", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w := spawnTaperable(f, "w1", "pro-next")
		f.task("t_timeout", "Task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a.go"} })
		claimAndWake(f, "t_timeout", w.Name)
		conv := f.conv(w.Name)

		fls.setSessionState(conv, lsclient.SessionState{
			Status:               "CASCADE_RUN_STATUS_RUNNING",
			StepCount:            20,
			StepsSinceCheckpoint: 15,
			Usage:                &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 20_000, CacheReadTokens: 170_000, ModelCalls: 4},
		})

		// 1. Inject transient RPC timeout on SendUserCascadeMessage in ModeShadow.
		fls.fmu.Lock()
		fls.sendErr = context.DeadlineExceeded
		fls.fmu.Unlock()

		_, ok1 := h.mgr.contextCompact.applyLocalCompaction(h.ctx, f.live(), f.id, conv, w.Name, "t_timeout", 1, synthCodeProNext, decisions.MeteringClassCall, 4, "mid_task", 1, 190_000, 0.92, "dec_shadow_to_1", pol)
		if ok1 {
			t.Fatal("expected first local compaction to fail on DeadlineExceeded")
		}

		gate := h.mgr.ContextElastic().Gate()
		if _, _, stopped := gate.rollout.State(); stopped {
			t.Fatal("ModeShadow compaction timeout must NOT trigger Manager-wide EmergencyStop")
		}
		if ok, reason := gate.CanPiggybackCompact(ContextActionPreconditions{
			SwarmID:     "other-swarm",
			TaskName:    "other-task",
			Generation:  1,
			IsPiggyback: true,
		}); !ok {
			t.Fatalf("other swarms must remain unblocked after ModeShadow timeout, got reason=%s", reason)
		}

		// 2. Clear transient error and retry in the SAME generation with seq=1 ("c1") — must succeed!
		fls.fmu.Lock()
		fls.sendErr = nil
		fls.fmu.Unlock()

		_, ok2 := h.mgr.contextCompact.applyLocalCompaction(h.ctx, f.live(), f.id, conv, w.Name, "t_timeout", 1, synthCodeProNext, decisions.MeteringClassCall, 4, "mid_task", 1, 190_000, 0.92, "dec_shadow_to_2", pol)
		if !ok2 {
			t.Fatal("retry after ModeShadow timeout must succeed (checkpoint key c1 must not be permanently burned)")
		}
		// 3. After confirmed commit, "c1" MUST remain permanently reserved.
		if gate.ReserveCheckpointOnce(f.id, "t_timeout", 1, "c1") {
			t.Fatal("confirmed checkpoint key c1 must remain reserved against duplicate emission")
		}
	})

	t.Run("remote_rpc_timeout_recovers_and_retries_c1", func(t *testing.T) {
		h, _ := newFaultCompactHarness(t)
		pol := DefaultContextCompactPolicy()
		pol.Mode = TaperModeActive
		pol.TreatmentPct = 100
		pol.ElasticMode = string(contextelastic.ModeShadow)
		pol.ElasticArm = ""
		pol.CooldownSec = 1
		h.mgr.SetContextCompactPolicy(pol)

		f := h.initSwarm("shadow-timeout-remote", "Shadow Timeout Remote", "Verify ModeShadow remote timeout recovers", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.ParentMidTaskComlinkEnabled = boolPtr(true)
		})
		remConv := "comlink:peer-sh:rem-1"
		wRem := attachComlinkMemberForTest(f, "w-rem", "pro-next", "peer-sh", remConv)
		f.task("t_rem_to", "Remote task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"r.go"} })
		f.claim("t_rem_to", wRem.Name)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, wRem.Name, func(m *MemberRecord) { m.WaitingExplicit = false })
		ls.mu.Unlock()

		h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
			SwarmID:          f.id,
			MemberName:       wRem.Name,
			TaskName:         "t_rem_to",
			ConvID:           remConv,
			Peer:             "peer-sh",
			Status:           "CASCADE_RUN_STATUS_RUNNING",
			CurrentModelEnum: synthCodeProNext,
			Generation:       1,
			StepCount:        20,
			Usage:            &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 20_000, CacheReadTokens: 170_000, ModelCalls: 4},
		})

		var attempts atomic.Int32
		h.mgr.SetRemoteMidTaskTaperFunc(func(_ context.Context, req RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
			if attempts.Add(1) == 1 {
				return RemoteMidTaskTaperResult{}, context.DeadlineExceeded
			}
			return RemoteMidTaskTaperResult{Applied: true, ActualModelEnum: req.TargetModelEnum, StepCount: 20}, nil
		})

		_, ok1 := h.mgr.contextCompact.applyRemoteCompaction(h.ctx, ls, f.id, remConv, "peer-sh", wRem.Name, "t_rem_to", 1, synthCodeProNext, "Pro Next", decisions.MeteringClassCall, 4, "mid_task", 1, 190_000, 0.92, "dec_rem_to_1", pol)
		if ok1 {
			t.Fatal("expected first remote compaction to fail on timeout")
		}
		gate := h.mgr.ContextElastic().Gate()
		if _, _, stopped := gate.rollout.State(); stopped {
			t.Fatal("ModeShadow remote timeout must NOT trigger EmergencyStop")
		}

		_, ok2 := h.mgr.contextCompact.applyRemoteCompaction(h.ctx, ls, f.id, remConv, "peer-sh", wRem.Name, "t_rem_to", 1, synthCodeProNext, "Pro Next", decisions.MeteringClassCall, 4, "mid_task", 1, 190_000, 0.92, "dec_rem_to_2", pol)
		if !ok2 || attempts.Load() != 2 {
			t.Fatalf("retry remote compaction must succeed on c1, ok=%v attempts=%d", ok2, attempts.Load())
		}
		if gate.ReserveCheckpointOnce(f.id, "t_rem_to", 1, "c1") {
			t.Fatal("confirmed remote checkpoint key c1 must remain reserved")
		}
	})

	t.Run("mutating_mode_timeout_still_fences_and_keeps_c1_reserved", func(t *testing.T) {
		h, fls := newFaultCompactHarness(t)
		pol := activeExperimentCompactPolicy(contextelastic.ArmH, contextelastic.ModeExperiment)
		h.mgr.SetContextCompactPolicy(pol)

		f := h.initSwarm("exp-timeout-local", "Exp Timeout Local", "Verify ModeExperiment ambiguous RPC still trips emergency stop", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w := spawnTaperable(f, "w1", "pro-next")
		f.task("t_exp_to", "Task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"e.go"} })
		claimAndWake(f, "t_exp_to", w.Name)
		conv := f.conv(w.Name)

		fls.setSessionState(conv, lsclient.SessionState{
			Status:               "CASCADE_RUN_STATUS_RUNNING",
			StepCount:            20,
			StepsSinceCheckpoint: 15,
			Usage:                &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 20_000, CacheReadTokens: 170_000, ModelCalls: 4},
		})
		fls.fmu.Lock()
		fls.sendErr = context.DeadlineExceeded
		fls.fmu.Unlock()

		_, ok := h.mgr.contextCompact.applyLocalCompaction(h.ctx, f.live(), f.id, conv, w.Name, "t_exp_to", 1, synthCodeProNext, decisions.MeteringClassCall, 4, "mid_task", 1, 190_000, 0.92, "dec_exp_to_1", pol)
		if ok {
			t.Fatal("expected failed compact on DeadlineExceeded")
		}
		gate := h.mgr.ContextElastic().Gate()
		if _, _, stopped := gate.rollout.State(); !stopped {
			t.Fatal("ModeExperiment ambiguous RPC timeout MUST trigger EmergencyStop")
		}
		if gate.ReserveCheckpointOnce(f.id, "t_exp_to", 1, "c1") {
			t.Fatal("ambiguous RPC in mutating mode must keep c1 reserved until reconciled")
		}
	})
}

func TestContextElastic_PreSendFailureUnreservesCheckpointForRetry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      contextelastic.Mode
		arm       contextelastic.ArmID
		cancelErr error
		waitTO    bool
	}{
		{name: "shadow_cancel_err", mode: contextelastic.ModeShadow, cancelErr: errors.New("cancel failed")},
		{name: "shadow_wait_idle_timeout", mode: contextelastic.ModeShadow, waitTO: true},
		{name: "experiment_cancel_non_ambiguous", mode: contextelastic.ModeExperiment, arm: contextelastic.ArmH, cancelErr: errors.New("cancel rejected")},
		{name: "experiment_wait_idle_timeout_nil_err", mode: contextelastic.ModeExperiment, arm: contextelastic.ArmH, waitTO: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, fls := newFaultCompactHarness(t)
			pol := activeExperimentCompactPolicy(tc.arm, tc.mode)
			h.mgr.SetContextCompactPolicy(pol)

			f := h.initSwarm("presend-"+tc.name, "PreSend "+tc.name, "Verify pre-send failure unreserves c1", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
			})
			w := spawnTaperable(f, "w1", "pro-next")
			f.task("t_retry", "Task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"p.go"} })
			claimAndWake(f, "t_retry", w.Name)
			conv := f.conv(w.Name)

			fls.setSessionState(conv, lsclient.SessionState{
				Status:               "CASCADE_RUN_STATUS_RUNNING",
				StepCount:            20,
				StepsSinceCheckpoint: 15,
				Usage:                &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 20_000, CacheReadTokens: 170_000, ModelCalls: 4},
			})
			fls.fmu.Lock()
			fls.cancelErr = tc.cancelErr
			fls.waitTimedOut = tc.waitTO
			fls.fmu.Unlock()

			_, ok1 := h.mgr.contextCompact.applyLocalCompaction(h.ctx, f.live(), f.id, conv, w.Name, "t_retry", 1, synthCodeProNext, decisions.MeteringClassCall, 4, "mid_task", 1, 190_000, 0.92, "dec_presend_1", pol)
			if ok1 {
				t.Fatal("expected pre-send failure on attempt 1")
			}
			if _, _, stopped := h.mgr.ContextElastic().Gate().rollout.State(); stopped {
				t.Fatal("pre-send failure must not trigger EmergencyStop")
			}

			// Clear fault and verify retry in same generation succeeds using "c1".
			fls.fmu.Lock()
			fls.cancelErr = nil
			fls.waitTimedOut = false
			fls.fmu.Unlock()

			_, ok2 := h.mgr.contextCompact.applyLocalCompaction(h.ctx, f.live(), f.id, conv, w.Name, "t_retry", 1, synthCodeProNext, decisions.MeteringClassCall, 4, "mid_task", 1, 190_000, 0.92, "dec_presend_2", pol)
			if !ok2 {
				t.Fatal("retry after pre-send failure must succeed with unreserved key c1")
			}
		})
	}
}

func TestContextElastic_ModeShadowAllowsControlArmPiggybackAndStandaloneCompact(t *testing.T) {
	h, _ := newFaultCompactHarness(t)
	pol := DefaultContextCompactPolicy()
	pol.Mode = TaperModeActive
	pol.TreatmentPct = 0 // Forces EffectiveContextElasticArm -> ArmA when ElasticArm is empty.
	pol.ElasticMode = string(contextelastic.ModeShadow)
	pol.ElasticArm = ""
	pol.CompactOnModelSwitch = true
	h.mgr.SetContextCompactPolicy(pol)

	f := h.initSwarm("shadow-ctrl-arm", "Shadow Control Arm", "Verify ModeShadow does not enforce ArmA on piggyback or standalone gates", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnTaperable(f, "w1", "pro-next")
	f.task("t_ctrl", "Task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"c.go"} })
	claimAndWake(f, "t_ctrl", w.Name)

	if eff := EffectiveContextElasticArm(pol, f.id, "t_ctrl"); eff != contextelastic.ArmA {
		t.Fatalf("precondition: expected EffectiveContextElasticArm=ArmA at TreatmentPct=0, got %s", eff)
	}
	key := taperTaskKey{swarmID: f.id, taskName: "t_ctrl"}
	if !h.mgr.contextCompact.canCompactOnSwitch(key, 1, pol) {
		t.Fatal("ModeShadow without explicit ElasticArm must NOT block canCompactOnSwitch on control arm")
	}
	el := h.mgr.ContextElastic()
	ticket, ok := el.acquireCompactExecutionGate(ActionOwnerCompact, contextelastic.ActionCompact, false, true, f.id, f.conv(w.Name), w.Name, "t_ctrl", RoleWorker, 1, "c1", "dec_ctrl", pol, f.live())
	if !ok || ticket == nil {
		t.Fatal("ModeShadow without explicit ElasticArm must NOT block acquireCompactExecutionGate on control arm")
	}
	el.Gate().Release(ticket)

	// Contrast 1: explicit ElasticArm=A DOES enforce ArmA even in ModeShadow.
	polExplicitA := pol
	polExplicitA.ElasticArm = string(contextelastic.ArmA)
	if h.mgr.contextCompact.canCompactOnSwitch(key, 1, polExplicitA) {
		t.Fatal("explicit ElasticArm=A must block canCompactOnSwitch")
	}
	if tkt, ok := el.acquireCompactExecutionGate(ActionOwnerCompact, contextelastic.ActionCompact, false, true, f.id, f.conv(w.Name), w.Name, "t_ctrl", RoleWorker, 1, "c1", "dec_ctrl_a", polExplicitA, f.live()); ok || tkt != nil {
		t.Fatal("explicit ElasticArm=A must block acquireCompactExecutionGate")
	}

	// Contrast 2: mutating ModeExperiment DOES enforce ArmA at TreatmentPct=0.
	polExp := pol
	polExp.ElasticMode = string(contextelastic.ModeExperiment)
	if h.mgr.contextCompact.canCompactOnSwitch(key, 1, polExp) {
		t.Fatal("ModeExperiment at TreatmentPct=0 (ArmA) must block canCompactOnSwitch")
	}
}

func TestContextElastic_MaybeTriggerStepCompactProceedsWithoutJevRunnerInModeShadow(t *testing.T) {
	h, fls := newFaultCompactHarness(t)
	if h.mgr.JevRunner() != nil {
		t.Fatal("precondition: expected JevRunner()==nil (NECTERE_JEV_MODE=off)")
	}
	pol := DefaultContextCompactPolicy()
	pol.Mode = TaperModeActive
	pol.TreatmentPct = 100
	pol.ElasticMode = string(contextelastic.ModeShadow)
	pol.ElasticArm = ""
	pol.MinStepsSinceCheckpoint = 6
	pol.CheckIntervalSteps = 1
	h.mgr.SetContextCompactPolicy(pol)

	f := h.initSwarm("step-no-jev", "Step Trigger No Jev", "Verify maybeTriggerStepCompact runs in ModeShadow with JevRunner==nil", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnTaperable(f, "w1", "pro-next")
	f.task("t_step", "Task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"s.go"} })
	claimAndWake(f, "t_step", w.Name)
	conv := f.conv(w.Name)

	fls.setSessionState(conv, lsclient.SessionState{
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		StepCount:            20,
		StepsSinceCheckpoint: 15,
		Usage:                &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 20_000, CacheReadTokens: 170_000, ModelCalls: 4},
	})

	el := h.mgr.ContextElastic()
	beforeEval := el.Stats().ResidentEvalCount
	h.mgr.contextCompact.maybeTriggerStepCompact(nil, supervisedMember{
		swarmID:        f.id,
		memberName:     w.Name,
		convID:         conv,
		activeTaskName: "t_step",
	}, lsclient.TrajectorySummary{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 20,
	})

	waitFor(t, 3*time.Second, "mid-task resident eval triggered without JevRunner in ModeShadow", func() bool {
		return el.Stats().ResidentEvalCount > beforeEval
	})
	h.mgr.contextCompact.wg.Wait()

	h.mgr.contextCompact.mu.Lock()
	st := h.mgr.contextCompact.trials[taperTaskKey{swarmID: f.id, taskName: "t_step"}]
	evCount := 0
	if st != nil {
		evCount = len(st.Events)
	}
	h.mgr.contextCompact.mu.Unlock()
	if evCount < 1 {
		t.Fatalf("expected recorded mid-task CompactEvalEvent without JevRunner in ModeShadow, got %d", evCount)
	}

	// Contrast: when ElasticMode==ModeOff and JevRunner==nil, maybeTriggerStepCompact must stay a no-op.
	polOff := pol
	polOff.ElasticMode = string(contextelastic.ModeOff)
	h.mgr.SetContextCompactPolicy(polOff)
	w2 := spawnTaperable(f, "w2", "pro-next")
	f.task("t_step_off", "Task Off", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"s2.go"} })
	claimAndWake(f, "t_step_off", w2.Name)
	conv2 := f.conv(w2.Name)
	fls.setSessionState(conv2, lsclient.SessionState{
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		StepCount:            20,
		StepsSinceCheckpoint: 15,
		Usage:                &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 20_000, CacheReadTokens: 170_000, ModelCalls: 4},
	})
	beforeOff := el.Stats().ResidentEvalCount
	h.mgr.contextCompact.maybeTriggerStepCompact(nil, supervisedMember{
		swarmID:        f.id,
		memberName:     w2.Name,
		convID:         conv2,
		activeTaskName: "t_step_off",
	}, lsclient.TrajectorySummary{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 20,
	})
	h.mgr.contextCompact.wg.Wait()
	if afterOff := el.Stats().ResidentEvalCount; afterOff != beforeOff {
		t.Fatalf("ModeOff with JevRunner==nil must not trigger eval, ResidentEvalCount went %d -> %d", beforeOff, afterOff)
	}
}
