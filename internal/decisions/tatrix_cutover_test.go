package decisions

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTatrixCutover_SourceKindNormalizationAndPolicyValidation(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	if err := st.ensureExperimentFeedSchema(ctx); err != nil {
		t.Fatalf("ensureExperimentFeedSchema: %v", err)
	}

	if CompletionSourceTatrixSelf != "tatrix_self" {
		t.Fatalf("CompletionSourceTatrixSelf = %q, want tatrix_self", CompletionSourceTatrixSelf)
	}

	for _, raw := range []string{"tatrix_self", "TATRIX_SELF", "tatrix-self", "tatrix-delegation", "tatrix_delegation"} {
		norm, ok := NormalizeCompletionSourceKind(raw)
		if !ok || norm != CompletionSourceTatrixSelf {
			t.Fatalf("NormalizeCompletionSourceKind(%q) = (%q, %v), want (%q, true)", raw, norm, ok, CompletionSourceTatrixSelf)
		}
	}

	// Self-delegation hints must classify as tatrix_self even when ownedPaths are coding/docs.
	if got := ClassifyCompletionSourceKind("", "source_kind=product", "tatrix-delegation swarm", []string{"ada/adapters/tatrix/loop.go"}); got != CompletionSourceTatrixSelf {
		t.Fatalf("ClassifyCompletionSourceKind delegation = %q, want %q", got, CompletionSourceTatrixSelf)
	}
	if got := ClassifyCompletionSourceKind("tatrix_self", "", "ordinary task", []string{"README.md"}); got != CompletionSourceTatrixSelf {
		t.Fatalf("ClassifyCompletionSourceKind explicit = %q, want %q", got, CompletionSourceTatrixSelf)
	}
	if got := ClassifyCompletionSourceKind("", "", "regular go patch", []string{"internal/decisions/experiment_eval.go"}); got != CompletionSourceCoding {
		t.Fatalf("ClassifyCompletionSourceKind coding = %q, want %q", got, CompletionSourceCoding)
	}

	// ManagedBy=tatrix preserves empty AllowedSourceKind -> strict "product" default (Ada07 compatible).
	_, polDefault, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-tatrix-default-src", FlagKey: "ada.default_src", Layer: "l-default-src",
		LayerMode: LayerModeOrthogonal, TreatmentPct: 10, State: ExperimentStateRunning,
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
	})
	if err != nil {
		t.Fatalf("UpsertManagedExperiment default src: %v", err)
	}
	if polDefault.AllowedSourceKind != CompletionSourceProduct {
		t.Fatalf("default AllowedSourceKind = %q, want %q", polDefault.AllowedSourceKind, CompletionSourceProduct)
	}

	// Coding is allowed alongside product.
	_, polCoding, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-tatrix-coding-src", FlagKey: "nectere.coding_src", Layer: "l-coding-src",
		LayerMode: LayerModeOrthogonal, TreatmentPct: 10, State: ExperimentStateRunning,
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
		AllowedSourceKind: CompletionSourceCoding,
	})
	if err != nil {
		t.Fatalf("UpsertManagedExperiment coding src: %v", err)
	}
	if polCoding.AllowedSourceKind != CompletionSourceCoding {
		t.Fatalf("coding AllowedSourceKind = %q, want %q", polCoding.AllowedSourceKind, CompletionSourceCoding)
	}

	// Direct SetExperimentPolicy also defaults empty AllowedSourceKind to product for tatrix.
	polDirect, err := st.SetExperimentPolicy(ctx, ExperimentManagementPolicy{
		ExperimentID: "exp-tatrix-direct-pol",
		ManagedBy:    ExperimentManagedByTatrix,
		Creator:      "tatrix",
		PolicyRev:    "rev-direct",
	})
	if err != nil || polDirect.AllowedSourceKind != CompletionSourceProduct {
		t.Fatalf("SetExperimentPolicy direct = (%+v, %v), want AllowedSourceKind=product", polDirect, err)
	}

	// Eval, doc, tatrix_self, and unknown source kinds are rejected.
	for _, bad := range []string{CompletionSourceEval, CompletionSourceDoc, CompletionSourceTatrixSelf, "tatrix-self", "bogus"} {
		_, _, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
			ID: "exp-tatrix-bad-" + bad, FlagKey: "ada.bad_" + bad, Layer: "l-bad-" + bad,
			LayerMode: LayerModeOrthogonal, TreatmentPct: 10, State: ExperimentStateRunning,
		}, ExperimentManagementPolicy{
			ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
			AllowedSourceKind: bad,
		})
		if !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("AllowedSourceKind=%q error = %v, want ErrInvalidExperiment", bad, err)
		}
	}
}

func TestTatrixCutover_WTUValidPropagationAndInvalidResets(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	if err := st.ensureExperimentFeedSchema(ctx); err != nil {
		t.Fatalf("ensureExperimentFeedSchema: %v", err)
	}
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "exp-wtu-prop", FlagKey: "ada.wtu_prop", Layer: "l-wtu",
		LayerMode: LayerModeOrthogonal, TreatmentPct: 50, State: ExperimentStateRunning,
	}); err != nil {
		t.Fatalf("UpsertExperiment: %v", err)
	}
	now := time.Now().UTC()
	nowNs := now.UnixNano()

	// Publish atomic completion + trials covering worker/verifier WTU combinations.
	ev := ExperimentCompletionEvent{
		JobID:               "job-wtu-1",
		TerminalGen:         1,
		SourceKind:          CompletionSourceProduct,
		CompletedAtNs:       nowNs,
		CreatedAtNs:         nowNs,
		ExperimentIDs:       []string{"exp-wtu-prop"},
		PrimaryExperimentID: "exp-wtu-prop",
		PrimaryArm:          ArmTreatment,
		Accepted:            true,
		FirstPassAccepted:   true,
		WTUConsumedEst:      4.25,
		WTUValid:            true,
		TelemetryComplete:   true,
	}
	trials := []ExperimentTrial{
		{
			TrialID: "exp-wtu-prop:w-only-invalid", UnitKey: "u-w-only-invalid", ExperimentID: "exp-wtu-prop",
			Arm: ArmTreatment, SwarmID: "swm-w", TaskName: "t-w-only-invalid",
			Accepted: true, Gen1Accepted: true, WorkerWTU: 3.5, VerifierWTU: 0,
			WTUValid:    false, // caller owns WTUValid on role-split inputs: missing verifier stays false
			CreatedAtNs: nowNs,
		},
		{
			TrialID: "exp-wtu-prop:roles-valid", UnitKey: "u-roles-valid", ExperimentID: "exp-wtu-prop",
			Arm: ArmTreatment, SwarmID: "swm-w", TaskName: "t-roles-valid",
			Accepted: true, Gen1Accepted: true, WorkerWTU: 3.0, VerifierWTU: 2.0,
			WTUValid:    true,
			CreatedAtNs: nowNs + 1,
		},
		{
			TrialID: "exp-wtu-prop:zero", UnitKey: "u-zero", ExperimentID: "exp-wtu-prop",
			Arm: ArmControl, SwarmID: "swm-w", TaskName: "t-zero",
			Accepted: true, Gen1Accepted: true, WorkerWTU: 0, VerifierWTU: 0,
			WTUConsumedEst: 0, WTUValid: false,
			CreatedAtNs: nowNs + 2,
		},
		{
			TrialID: "exp-wtu-prop:est-only", UnitKey: "u-est-only", ExperimentID: "exp-wtu-prop",
			Arm: ArmControl, SwarmID: "swm-w", TaskName: "t-est-only",
			Accepted: true, Gen1Accepted: true, WorkerWTU: 0, VerifierWTU: 0,
			WTUConsumedEst: 2.0, WTUValid: false,
			CreatedAtNs: nowNs + 3,
		},
		{
			TrialID: "exp-wtu-prop:nan", UnitKey: "u-nan", ExperimentID: "exp-wtu-prop",
			Arm: ArmControl, SwarmID: "swm-w", TaskName: "t-nan",
			Accepted: true, Gen1Accepted: true, WorkerWTU: 3.0, VerifierWTU: math.NaN(),
			WTUValid:    true,
			CreatedAtNs: nowNs + 4,
		},
	}
	if _, err := st.PublishExperimentCompletionAtomic(ctx, ev, trials); err != nil {
		t.Fatalf("PublishExperimentCompletionAtomic: %v", err)
	}

	got, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{ExperimentID: "exp-wtu-prop", Limit: 20})
	if err != nil {
		t.Fatalf("ListExperimentTrials: %v", err)
	}
	byTask := make(map[string]ExperimentTrial, len(got))
	for _, tr := range got {
		byTask[tr.TaskName] = tr
	}
	if tr := byTask["t-w-only-invalid"]; tr.WTUValid || tr.WTUConsumedEst != 3.5 {
		t.Fatalf("t-w-only-invalid = %+v, want preserved WTUValid=false WTUConsumedEst=3.5", tr)
	}
	if tr := byTask["t-roles-valid"]; !tr.WTUValid || tr.WTUConsumedEst != 5.0 {
		t.Fatalf("t-roles-valid = %+v, want WTUValid=true WTUConsumedEst=5.0", tr)
	}
	if tr := byTask["t-zero"]; tr.WTUValid || tr.WTUConsumedEst != 0 {
		t.Fatalf("t-zero = %+v, want WTUValid=false WTUConsumedEst=0", tr)
	}
	if tr := byTask["t-est-only"]; !tr.WTUValid || tr.WTUConsumedEst != 2.0 {
		t.Fatalf("t-est-only = %+v, want WTUValid=true WTUConsumedEst=2.0", tr)
	}
	if tr := byTask["t-nan"]; tr.WTUValid || tr.WTUConsumedEst != 0 || tr.WorkerWTU != 0 || tr.VerifierWTU != 0 {
		t.Fatalf("t-nan = %+v, want reset WTUValid=false and zeroes", tr)
	}

	// Completion event: finite positive preserves true, 0/false stays false, negative/NaN resets to false.
	compOK, err := st.RecordExperimentCompletion(ctx, ExperimentCompletionEvent{
		JobID: "job-comp-ok", SourceKind: CompletionSourceCoding,
		CompletedAtNs: nowNs, WTUConsumedEst: 1.5, WTUValid: true, Accepted: true, FirstPassAccepted: true,
	})
	if err != nil || !compOK.WTUValid || compOK.WTUConsumedEst != 1.5 {
		t.Fatalf("compOK = %+v, err=%v", compOK, err)
	}
	compZero, err := st.RecordExperimentCompletion(ctx, ExperimentCompletionEvent{
		JobID: "job-comp-zero", SourceKind: CompletionSourceCoding,
		CompletedAtNs: nowNs, WTUConsumedEst: 0, WTUValid: false, Accepted: true, FirstPassAccepted: true,
	})
	if err != nil || compZero.WTUValid || compZero.WTUConsumedEst != 0 {
		t.Fatalf("compZero = %+v, err=%v", compZero, err)
	}
	compNeg, err := st.RecordExperimentCompletion(ctx, ExperimentCompletionEvent{
		JobID: "job-comp-neg", SourceKind: CompletionSourceCoding,
		CompletedAtNs: nowNs, WTUConsumedEst: -3.0, WTUValid: true, Accepted: true, FirstPassAccepted: true,
	})
	if err != nil || compNeg.WTUValid || compNeg.WTUConsumedEst != 0 {
		t.Fatalf("compNeg = %+v, err=%v", compNeg, err)
	}
}

func TestTatrixCutover_SkipsCogitamusHoldAndBlocksAutoEvalAndScheduledWakeActors(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	if err := st.ensureExperimentFeedSchema(ctx); err != nil {
		t.Fatalf("ensureExperimentFeedSchema: %v", err)
	}
	now := time.Now().UTC()
	baseNs := now.Add(-time.Minute).UnixNano()
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")

	seedHoldTriggerTrials := func(expID string) {
		accepted := func(int) bool { return true }
		noErr := func(int) int { return 0 }
		unitCost := func(i int) float64 { return 1 + float64(i%2)/100 }
		halfCost := func(i int) float64 { return unitCost(i) / 2 }
		seedUniformTrials(t, st, expID, ArmControl, 100, 0, baseNs, 1, accepted, accepted, noErr, unitCost, func(int) int64 { return 1000 })
		seedUniformTrials(t, st, expID, ArmTreatment, 100, 0, baseNs, 1, accepted, func(i int) bool { return i >= 3 }, noErr, halfCost, func(int) int64 { return 1150 })
	}

	// Unmanaged experiment still invokes cogitamusHoldPromotion under NECTERE_COGITAMUS_CONTROLLER=1.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "exp-unmanaged-cog", FlagKey: "ada.unmanaged_cog", Layer: "l-cog-u",
		LayerMode: LayerModeOrthogonal, State: ExperimentStateRunning, TreatmentPct: 50,
	}); err != nil {
		t.Fatalf("UpsertExperiment unmanaged: %v", err)
	}
	seedHoldTriggerTrials("exp-unmanaged-cog")
	evalUnmanaged, err := st.EvaluateExperiment(ctx, "exp-unmanaged-cog", now)
	if err != nil {
		t.Fatalf("EvaluateExperiment unmanaged: %v", err)
	}
	if evalUnmanaged.Action != ExperimentActionHold || evalUnmanaged.ControllerReceipt == "" || !strings.Contains(evalUnmanaged.Reason, cogitamusModel) {
		t.Fatalf("unmanaged eval = %+v, want cogitamus hold", evalUnmanaged)
	}

	// Tatrix-managed experiment skips cogitamusHoldPromotion even when NECTERE_COGITAMUS_CONTROLLER=1.
	if _, _, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-tatrix-no-cog", FlagKey: "ada.tatrix_nocog", Layer: "l-cog-t",
		LayerMode: LayerModeOrthogonal, State: ExperimentStateRunning, TreatmentPct: 50,
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
	}); err != nil {
		t.Fatalf("UpsertManagedExperiment tatrix: %v", err)
	}
	seedHoldTriggerTrials("exp-tatrix-no-cog")
	evalTatrix, err := st.EvaluateExperiment(ctx, "exp-tatrix-no-cog", now)
	if err != nil {
		t.Fatalf("EvaluateExperiment tatrix: %v", err)
	}
	if evalTatrix.Action != ExperimentActionRampUp || evalTatrix.ToPct != 75 || evalTatrix.ControllerReceipt != "" || evalTatrix.ControllerAdvice != "" {
		t.Fatalf("tatrix eval = %+v, want ramp_up 75 without cogitamus receipt/advice", evalTatrix)
	}

	// ApplyEvaluationAction blocks "experiment-feed" and "scheduled_wake:*" on managed_by=tatrix without blocking ada-tatrix/manual/guard actors.
	for _, blockedActor := range []string{"experiment-feed", "scheduled_wake:sched-1", "scheduled_wake:eval-loop"} {
		tr, saved, err := st.ApplyEvaluationAction(ctx, evalTatrix, blockedActor, now)
		if err != nil || tr != nil || saved == nil || saved.TreatmentPct != 50 {
			t.Fatalf("ApplyEvaluationAction(%q) = (%+v, %+v, %v), want no-op at 50%%", blockedActor, tr, saved, err)
		}
	}
	// EvaluateScopedExperiments excludes tatrix_self even when called directly.
	trsSelf, err := st.EvaluateScopedExperiments(ctx, []string{"exp-unmanaged-cog"}, CompletionSourceTatrixSelf, "experiment-feed", now)
	if err != nil || len(trsSelf) != 0 {
		t.Fatalf("EvaluateScopedExperiments tatrix_self = (%+v, %v), want empty", trsSelf, err)
	}
	// ada-tatrix actor succeeds.
	trAllowed, savedAfter, err := st.ApplyEvaluationAction(ctx, evalTatrix, "ada-tatrix", now)
	if err != nil || trAllowed == nil || savedAfter == nil || savedAfter.TreatmentPct != 75 {
		t.Fatalf("ApplyEvaluationAction(ada-tatrix) = (%+v, %+v, %v), want ramp to 75%%", trAllowed, savedAfter, err)
	}
}

func TestTatrixCutover_ApplyHardGuardrailsOnly(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	if err := st.ensureExperimentFeedSchema(ctx); err != nil {
		t.Fatalf("ensureExperimentFeedSchema: %v", err)
	}
	reg := NewExperimentRegistry(st)
	now := time.Now().UTC()
	baseNs := now.Add(-time.Minute).UnixNano()

	seedAcceptCost := func(expID string, ctrlAccept, treatAccept bool, ctrlCost, treatCost float64, ctrlDur, treatDur int64) {
		noErr := func(int) int { return 0 }
		seedUniformTrials(t, st, expID, ArmControl, 20, 0, baseNs, 1,
			func(int) bool { return ctrlAccept }, func(int) bool { return ctrlAccept }, noErr,
			func(i int) float64 { return ctrlCost + float64(i%2)*0.01 }, func(int) int64 { return ctrlDur })
		seedUniformTrials(t, st, expID, ArmTreatment, 20, 0, baseNs, 1,
			func(int) bool { return treatAccept }, func(int) bool { return treatAccept }, noErr,
			func(i int) float64 { return treatCost + float64(i%2)*0.01 }, func(int) int64 { return treatDur })
	}

	// 1. Hard guardrail breach on coding-scoped experiment:
	//    - Ignored on product or tatrix_self sourceKind
	//    - Rolls back immediately on coding sourceKind via ApplyHardGuardrailsOnly
	if _, _, err := reg.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-hard-coding", FlagKey: "nectere.hard_coding", Layer: "l-hc",
		LayerMode: LayerModeOrthogonal, State: ExperimentStateRunning, TreatmentPct: 50,
		PrimaryMetric: "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm:  10,
			RampSteps:        []int{10, 25, 50, 75, 100},
			HardAcceptDropPP: 0.10,
		},
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
		AllowedSourceKind: CompletionSourceCoding,
	}); err != nil {
		t.Fatalf("upsert hard-coding: %v", err)
	}
	seedAcceptCost("exp-hard-coding", true, false, 1.0, 1.0, 100, 100)

	if trs, err := reg.ApplyHardGuardrailsOnly(ctx, []string{"exp-hard-coding"}, CompletionSourceProduct, "hard-guardrail-guard", now); err != nil || len(trs) != 0 {
		t.Fatalf("wrong sourceKind product = (%+v, %v), want 0 transitions", trs, err)
	}
	if trs, err := reg.ApplyHardGuardrailsOnly(ctx, []string{"exp-hard-coding"}, "bogus-source", "hard-guardrail-guard", now); err != nil || len(trs) != 0 {
		t.Fatalf("unknown sourceKind = (%+v, %v), want 0 transitions", trs, err)
	}
	if trs, err := reg.ApplyHardGuardrailsOnly(ctx, []string{"exp-hard-coding"}, CompletionSourceTatrixSelf, "hard-guardrail-guard", now); err != nil || len(trs) != 0 {
		t.Fatalf("tatrix_self sourceKind = (%+v, %v), want 0 transitions", trs, err)
	}
	// Paused experiment and missing experiment IDs are skipped without error, while active ID still rolls back.
	if _, _, err := reg.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-hard-paused", FlagKey: "nectere.hard_paused", Layer: "l-hp",
		LayerMode: LayerModeOrthogonal, State: ExperimentStatePaused, TreatmentPct: 50,
		PrimaryMetric: "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm:  10,
			RampSteps:        []int{10, 25, 50, 75, 100},
			HardAcceptDropPP: 0.10,
		},
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
		AllowedSourceKind: CompletionSourceCoding,
	}); err != nil {
		t.Fatalf("upsert hard-paused: %v", err)
	}
	seedAcceptCost("exp-hard-paused", true, false, 1.0, 1.0, 100, 100)
	trsHard, err := reg.ApplyHardGuardrailsOnly(ctx, []string{"exp-does-not-exist", "exp-hard-paused", "exp-hard-coding"}, CompletionSourceCoding, "hard-guardrail-guard", now)
	if err != nil || len(trsHard) != 1 || trsHard[0].ExperimentID != "exp-hard-coding" || (trsHard[0].ToState != ExperimentStateKilled && trsHard[0].ToState != ExperimentStateRolledBack) || trsHard[0].ToPct != 0 {
		t.Fatalf("coding hard guardrail = (%+v, %v), want 1 killed/rolled_back to 0%%", trsHard, err)
	}

	// 2. Primary win (ramp_up) is NOT applied by ApplyHardGuardrailsOnly.
	if _, _, err := reg.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-win-no-promo", FlagKey: "ada.win_nopromo", Layer: "l-wnp",
		LayerMode: LayerModeOrthogonal, State: ExperimentStateRunning, TreatmentPct: 50,
		PrimaryMetric: "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm: 10,
			RampSteps:       []int{10, 25, 50, 75, 100},
			MSPRTTau:        0.05,
		},
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
	}); err != nil {
		t.Fatalf("upsert win-no-promo: %v", err)
	}
	noErr := func(int) int { return 0 }
	seedUniformTrials(t, st, "exp-win-no-promo", ArmControl, 20, 0, baseNs, 1,
		func(i int) bool { return i < 6 }, func(i int) bool { return i < 6 }, noErr,
		func(int) float64 { return 0.1 }, func(int) int64 { return 100 })
	seedUniformTrials(t, st, "exp-win-no-promo", ArmTreatment, 20, 0, baseNs, 1,
		func(int) bool { return true }, func(int) bool { return true }, noErr,
		func(int) float64 { return 0.1 }, func(int) int64 { return 100 })

	if trs, err := reg.ApplyHardGuardrailsOnly(ctx, []string{"exp-win-no-promo"}, CompletionSourceProduct, "hard-guardrail-guard", now); err != nil || len(trs) != 0 {
		t.Fatalf("ApplyHardGuardrailsOnly on win = (%+v, %v), want 0 transitions", trs, err)
	}

	// 3. Soft-only guardrail breach (ramp_down) is NOT applied by ApplyHardGuardrailsOnly.
	if _, _, err := reg.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-soft-only", FlagKey: "ada.soft_only", Layer: "l-so",
		LayerMode: LayerModeOrthogonal, State: ExperimentStateRunning, TreatmentPct: 50,
		PrimaryMetric: "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm:     10,
			RampSteps:           []int{10, 25, 50, 75, 100},
			HardAcceptDropPP:    0.50,
			HardErrorSpikePP:    0.50,
			SoftCostIncreasePct: 0.10,
		},
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
	}); err != nil {
		t.Fatalf("upsert soft-only: %v", err)
	}
	seedAcceptCost("exp-soft-only", true, true, 1.0, 2.0, 100, 100)
	evalSoft, err := st.EvaluateExperiment(ctx, "exp-soft-only", now)
	if err != nil || evalSoft.Action != ExperimentActionRampDown || len(evalSoft.GuardrailBreaches) == 0 || hasHardGuardrailBreach(evalSoft.GuardrailBreaches) {
		t.Fatalf("evalSoft = %+v, err=%v (expected soft-only ramp_down)", evalSoft, err)
	}
	if trs, err := reg.ApplyHardGuardrailsOnly(ctx, []string{"exp-soft-only"}, CompletionSourceProduct, "hard-guardrail-guard", now); err != nil || len(trs) != 0 {
		t.Fatalf("ApplyHardGuardrailsOnly on soft-only = (%+v, %v), want 0 transitions", trs, err)
	}

	// 4. Bounded no-win expiry rollback (roll_back without hard GuardrailBreaches) is NOT applied by ApplyHardGuardrailsOnly.
	if _, _, err := reg.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID: "exp-expiry-only", FlagKey: "ada.expiry_only", Layer: "l-eo",
		LayerMode: LayerModeOrthogonal, State: ExperimentStateRunning, TreatmentPct: 25,
		PrimaryMetric: "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm: 10,
			RampSteps:       []int{10, 25, 50, 75, 100},
		},
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-1",
		MaxTrials: 20,
	}); err != nil {
		t.Fatalf("upsert expiry-only: %v", err)
	}
	seedAcceptCost("exp-expiry-only", true, true, 1.0, 1.0, 100, 100)
	evalExpiry, err := st.EvaluateExperiment(ctx, "exp-expiry-only", now)
	if err != nil || evalExpiry.Action != ExperimentActionRollBack || evalExpiry.ExpiryReason == "" || len(evalExpiry.GuardrailBreaches) != 0 {
		t.Fatalf("evalExpiry = %+v, err=%v (expected expiry roll_back with empty GuardrailBreaches)", evalExpiry, err)
	}
	if trs, err := reg.ApplyHardGuardrailsOnly(ctx, []string{"exp-expiry-only"}, CompletionSourceProduct, "hard-guardrail-guard", now); err != nil || len(trs) != 0 {
		t.Fatalf("ApplyHardGuardrailsOnly on bounded expiry = (%+v, %v), want 0 transitions", trs, err)
	}
}

func TestTatrixCutover_ScheduleSyncSkipsManagedByTatrixEvenWhenForced(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	if err := st.ensureExperimentFeedSchema(ctx); err != nil {
		t.Fatalf("ensureExperimentFeedSchema: %v", err)
	}

	now := time.Now().UTC()
	entries, err := EvaluateExperimentSchedule(now)
	if err != nil || len(entries) == 0 {
		t.Fatalf("EvaluateExperimentSchedule: len=%d err=%v", len(entries), err)
	}
	target := entries[0]

	// Register one schedule ID under managed_by=tatrix with customized state/pct differing from schedule.
	if _, _, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID:           target.ExperimentID,
		FlagKey:      target.FlagKey,
		Layer:        target.Layer,
		LayerMode:    target.LayerMode,
		TreatmentPct: 33,
		State:        ExperimentStatePaused,
		BucketStart:  target.BucketStart,
		BucketEnd:    target.BucketEnd,
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix, Creator: "tatrix", PolicyRev: "rev-sched",
	}); err != nil {
		t.Fatalf("UpsertManagedExperiment: %v", err)
	}

	for _, force := range []bool{false, true} {
		res, err := st.SyncExperimentScheduleFromFari(ctx, now, force)
		if err != nil {
			t.Fatalf("SyncExperimentScheduleFromFari(force=%t): %v", force, err)
		}
		if slices.Contains(res.Applied, target.ExperimentID) {
			t.Fatalf("force=%t overwrote tatrix-managed experiment %q: %+v", force, target.ExperimentID, res)
		}
		if !slices.Contains(res.Skipped, target.ExperimentID) {
			t.Fatalf("force=%t expected %q in Skipped: %+v", force, target.ExperimentID, res)
		}
		got, err := st.GetExperiment(ctx, target.ExperimentID)
		if err != nil || got.TreatmentPct != 33 || got.State != ExperimentStatePaused {
			t.Fatalf("force=%t mutated tatrix-managed experiment: %+v, err=%v", force, got, err)
		}
	}
}
