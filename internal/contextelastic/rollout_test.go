package contextelastic

import (
	"testing"
	"time"
)

func TestRolloutControllerDefaultsCanaryAndEmergencyStop(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	// 1. Default config is strictly ModeOff with all optimization toggles disabled.
	defCtrl, err := NewRolloutController(DefaultRolloutConfig())
	if err != nil {
		t.Fatal(err)
	}
	cfg, epoch, stopped := defCtrl.State()
	if cfg.Mode != ModeOff || stopped || epoch != 1 || defCtrl.FeatureEnabled("admission", HostDirectBuilder, "worker") {
		t.Fatalf("default rollout must be ModeOff and disabled: cfg=%+v epoch=%d stopped=%v", cfg, epoch, stopped)
	}

	// 2. Register an authorized ScopeHandle before enabling Canary mode.
	hdl := ScopeHandle{
		HandleID:      "hdl_keep_1",
		ScopeID:       "scope_r1",
		SourceKind:    "test_output",
		SourceVersion: 1,
		OriginRole:    "worker",
		Purpose:       "task_execution",
		Trust:         TrustObserved,
		ExpiresAt:     t0.Add(30 * time.Minute),
	}
	if err := defCtrl.RegisterHandle(hdl); err != nil {
		t.Fatal(err)
	}
	// Even in ModeOff, explicit retrieval of still-authorized handles remains active!
	if got, err := defCtrl.CanRetrieveHandle("hdl_keep_1", t0.Add(time.Minute), "scope_r1", "worker", "task_execution"); err != nil || got.HandleID != "hdl_keep_1" {
		t.Fatalf("explicit retrieval must stay active in ModeOff: %+v err=%v", got, err)
	}

	// 3. Canary controller enables only scoped host/role toggles, never coordinator/verifier.
	canaryCtrl, err := NewRolloutController(RolloutConfig{
		Mode: ModeCanary,
		Toggles: FeatureToggles{
			Admission:      true,
			Projection:     true,
			JointDecisions: true,
		},
		PolicyRevision:         "pol_canary_v1",
		ModelRevision:          "model-pro",
		AffectedCohort:         "cohort_direct",
		CanaryHost:             HostDirectBuilder,
		CanaryRole:             "worker",
		LastLawfulProjectionID: "proj_lawful_42",
		LastLawfulHandoffID:    "handoff_lawful_7",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := canaryCtrl.RegisterHandle(hdl); err != nil {
		t.Fatal(err)
	}
	if !canaryCtrl.FeatureEnabled("projection", HostDirectBuilder, "worker") {
		t.Fatal("expected projection enabled for canary direct_builder worker")
	}
	if canaryCtrl.FeatureEnabled("projection", HostClaude, "worker") || canaryCtrl.FeatureEnabled("projection", HostDirectBuilder, "verifier") {
		t.Fatal("canary leaked to non-canary host or verifier")
	}

	// Record a confirmed projection before triggering emergency stop.
	if err := canaryCtrl.RecordConfirmedEffect(EffectReceipt{
		SchemaVersion:      SchemaVersion,
		ReceiptID:          "rcpt_prev",
		DecisionID:         "dec_prev",
		ScopeID:            "scope_r1",
		Action:             ActionProject,
		State:              EffectConfirmed,
		Reason:             ReasonBreakEvenWin,
		Mode:               ModeCanary,
		Arm:                ArmH,
		HostSurface:        HostDirectBuilder,
		AfterProjectionID:  "proj_lawful_43",
		Metering:           MeteringToken,
		Source:             "direct_builder",
		ObservationHorizon: "next_request",
		RecordedAt:         t0,
	}); err != nil {
		t.Fatal(err)
	}

	// Pending proposal under old policy revision passes BEFORE emergency stop.
	armH, _ := ArmMaskFor(ArmH)
	pendingDec := Decision{
		SchemaVersion:     SchemaVersion,
		VocabularyVersion: VocabularyVersion,
		VocabularyDigest:  VocabularyDigest(),
		DecisionID:        "dec_pending_1",
		ScopeID:           "scope_r1",
		EventID:           "ev_1",
		SnapshotID:        "snap_1",
		SnapshotDigest:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		TriggerPoint:      TriggerPostTurn,
		Mode:              ModeCanary,
		Arm:               armH,
		PolicyRevision:    "pol_canary_v1",
		SelectedCandidate: Candidate{
			CandidateID:    "cand_proj",
			Action:         ActionProject,
			EstimatedCost:  CostEstimate{},
			Confidence:     0.9,
			FallbackAction: ActionKeep,
		},
		ReasonCodes: []ReasonCode{ReasonBreakEvenWin},
		Deadline:    t0.Add(time.Minute),
		Summary:     "canary project",
		CreatedAt:   t0,
	}
	if err := canaryCtrl.CheckProposalAllowed(pendingDec, 1); err != nil {
		t.Fatalf("expected proposal allowed before stop: %v", err)
	}

	// 4. Emergency stop: fences old proposals, reconciles in-flight native compact & proposed projection,
	//    restores last lawful projection, and preserves explicit retrieval until handle expiry!
	inFlight := []EffectReceipt{
		{
			SchemaVersion:      SchemaVersion,
			ReceiptID:          "rcpt_inflight_proj",
			DecisionID:         "dec_pending_1",
			ScopeID:            "scope_r1",
			Action:             ActionProject,
			State:              EffectProposed,
			Reason:             ReasonBreakEvenWin,
			Mode:               ModeCanary,
			Arm:                ArmH,
			HostSurface:        HostDirectBuilder,
			Metering:           MeteringToken,
			Source:             "direct_builder",
			ObservationHorizon: "next_request",
			RecordedAt:         t0,
		},
		{
			SchemaVersion:      SchemaVersion,
			ReceiptID:          "rcpt_inflight_compact",
			DecisionID:         "dec_compact_2",
			ScopeID:            "scope_r1",
			Action:             ActionCompact,
			State:              EffectDispatched,
			Reason:             ReasonBreakEvenWin,
			Mode:               ModeCanary,
			Arm:                ArmH,
			HostSurface:        HostAntigravity,
			Metering:           MeteringToken,
			Source:             "antigravity",
			ObservationHorizon: "next_request",
			RecordedAt:         t0,
		},
	}

	stopRec, rec, err := canaryCtrl.TriggerEmergencyStop("regression_detected", inFlight, t0.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if stopRec.FenceEpoch != 2 || stopRec.LastConfirmedAction != ActionProject {
		t.Fatalf("unexpected stop record: %+v", stopRec)
	}
	if rec.RestoredProjectionID != "proj_lawful_43" || rec.UncertainNativeCompacts != 1 || !rec.RequiresOperatorOrHandoff || !rec.ExplicitRetrievalActive {
		t.Fatalf("unexpected rollback reconciliation: %+v", rec)
	}
	if rec.ReconciledReceipts[0].State != EffectStale || rec.ReconciledReceipts[1].State != EffectUnknown {
		t.Fatalf("unexpected reconciled states: %+v", rec.ReconciledReceipts)
	}

	// Old proposal is fenced out by policy revision and epoch.
	if err := canaryCtrl.CheckProposalAllowed(pendingDec, 1); err == nil {
		t.Fatal("stale proposal must be fenced after emergency stop")
	}

	// Explicit retrieval STILL WORKS while stopped until handle expiry, and fails once expired!
	if _, err := canaryCtrl.CanRetrieveHandle("hdl_keep_1", t0.Add(5*time.Minute), "scope_r1", "worker", "task_execution"); err != nil {
		t.Fatalf("explicit retrieval must survive emergency stop: %v", err)
	}
	if _, err := canaryCtrl.CanRetrieveHandle("hdl_keep_1", t0.Add(31*time.Minute), "scope_r1", "worker", "task_execution"); err == nil {
		t.Fatal("expired handle must fail retrieval")
	}

	// Cannot clear emergency stop while unresolved in-flight actions remain.
	if err := canaryCtrl.ClearEmergencyStop("pol_recover_v2", ModeShadow, FeatureToggles{}); err == nil {
		t.Fatal("expected ClearEmergencyStop blocked while unresolved in-flight actions remain")
	}

	// Second TriggerEmergencyStop with nil inFlight MUST NOT clobber existing unresolved receipts.
	_, rec2, err := canaryCtrl.TriggerEmergencyStop("second_stop_check", nil, t0.Add(3*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if rec2.UncertainNativeCompacts != 1 || rec2.LegacyOwnerResumable || len(canaryCtrl.UnresolvedReceipts()) != 1 {
		t.Fatalf("second emergency stop clobbered unresolved native compact: rec2=%+v unresolved=%v", rec2, canaryCtrl.UnresolvedReceipts())
	}
	if err := canaryCtrl.ClearEmergencyStop("pol_recover_v2", ModeShadow, FeatureToggles{}); err == nil {
		t.Fatal("ClearEmergencyStop must still fail after second stop while compact remains unresolved")
	}

	// Confirming an uncertain native compact without a handoff ID fails closed.
	if _, err := canaryCtrl.ResolveInFlightReceipt("rcpt_inflight_compact", EffectConfirmed, "", t0.Add(4*time.Minute)); err == nil {
		t.Fatal("confirming uncertain compact without handoff must fail")
	}
	// Resolving with verified handoff clears activeUnresolved and unblocks ClearEmergencyStop.
	resolved, err := canaryCtrl.ResolveInFlightReceipt("rcpt_inflight_compact", EffectConfirmed, "handoff_verified_9", t0.Add(4*time.Minute))
	if err != nil || resolved.State != EffectConfirmed || len(canaryCtrl.UnresolvedReceipts()) != 0 {
		t.Fatalf("ResolveInFlightReceipt failed: resolved=%+v unresolved=%v err=%v", resolved, canaryCtrl.UnresolvedReceipts(), err)
	}
	if err := canaryCtrl.ClearEmergencyStop("pol_recover_v3", ModeShadow, FeatureToggles{}); err != nil {
		t.Fatalf("expected ClearEmergencyStop to succeed after resolving in-flight compact: %v", err)
	}

	// Clean emergency stop with zero unresolved actions can be cleared with a new policy revision.
	cleanCtrl, err := NewRolloutController(RolloutConfig{
		Mode:           ModeExperiment,
		Toggles:        FeatureToggles{Admission: true},
		PolicyRevision: "pol_exp_v1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, recClean, err := cleanCtrl.TriggerEmergencyStop("drill", nil, t0); err != nil || !recClean.LegacyOwnerResumable {
		t.Fatalf("expected clean stop resumable: rec=%+v err=%v", recClean, err)
	}
	if err := cleanCtrl.ClearEmergencyStop("pol_stop_ep_2", ModeShadow, FeatureToggles{}); err == nil {
		t.Fatal("expected ClearEmergencyStop to reject reusing fenced policy revision")
	}
	if err := cleanCtrl.ClearEmergencyStop("pol_exp_v2", ModeShadow, FeatureToggles{}); err != nil {
		t.Fatalf("expected ClearEmergencyStop to succeed on clean state: %v", err)
	}
	if cfg2, ep2, stopped2 := cleanCtrl.State(); stopped2 || cfg2.Mode != ModeShadow || ep2 != 3 {
		t.Fatalf("unexpected resumed state: cfg=%+v ep=%d stopped=%v", cfg2, ep2, stopped2)
	}
}
