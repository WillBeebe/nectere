package decisions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestExperimentBandit_NoSQLiteImportAndStructLayout(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "experiment_bandit.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse experiment_bandit.go: %v", err)
	}
	for _, imp := range file.Imports {
		p := strings.ToLower(strings.Trim(imp.Path.Value, `"`))
		if strings.Contains(p, "sqlite") {
			t.Fatalf("production file experiment_bandit.go must not import sqlite driver %q", p)
		}
	}

	var hasPtr func(reflect.Type) bool
	hasPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && hasPtr(rt.Elem())
		case reflect.Struct:
			for i := range rt.NumField() {
				if hasPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"BanditContext", reflect.TypeOf(BanditContext{})},
		{"BanditArmState", reflect.TypeOf(BanditArmState{})},
		{"BanditExperimentState", reflect.TypeOf(BanditExperimentState{})},
		{"BanditDecision", reflect.TypeOf(BanditDecision{})},
		{"BanditSnapshotMeta", reflect.TypeOf(BanditSnapshotMeta{})},
		{"BanditModel", reflect.TypeOf(BanditModel{})},
		{"banditWeightsPayload", reflect.TypeOf(banditWeightsPayload{})},
		{"banditModelJSONView", reflect.TypeOf(banditModelJSONView{})},
	} {
		seenScalar := false
		for i := range tc.typ.NumField() {
			f := tc.typ.Field(i)
			if !hasPtr(f.Type) {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("struct %s has pointer-containing field %s (%s) after scalar field", tc.name, f.Name, f.Type)
			}
		}
	}
}

func TestBanditContext_BinAndEncode(t *testing.T) {
	if BanditFeatureDim != 21 {
		t.Fatalf("BanditFeatureDim = %d, want 21", BanditFeatureDim)
	}

	c1 := BinBanditContext("TRIVIAL", "worker", 10.0, 0.5, 4_000)
	if c1 != (BanditContext{
		CostTier:          "trivial",
		Role:              "worker",
		BucketHeadroomBin: "0-15",
		HoursToResetBin:   "0-1h",
		CtxBin:            "0-16k",
	}) {
		t.Fatalf("unexpected c1: %+v", c1)
	}

	c2 := BinBanditContext("critical", "verifier", 82.0, 12.0, 120_000)
	if c2 != (BanditContext{
		CostTier:          "critical",
		Role:              "verifier",
		BucketHeadroomBin: "75-100",
		HoursToResetBin:   "8-20h",
		CtxBin:            "96k+",
	}) {
		t.Fatalf("unexpected c2: %+v", c2)
	}

	// Unknown/negative values map to neutral bins.
	cUnknown := BinBanditContext("unknown", "planner", -1, -1, 50_000)
	if cUnknown != (BanditContext{
		CostTier:          "standard",
		Role:              "other",
		BucketHeadroomBin: "40-75",
		HoursToResetBin:   "3-8h",
		CtxBin:            "48-96k",
	}) {
		t.Fatalf("unexpected cUnknown: %+v", cUnknown)
	}

	// Check exact one-hot indices and sum == 6 (bias + 5 groups).
	v1 := EncodeBanditContext(c1)
	wantOnes := []int{0, 1, 5, 9, 13, 17}
	var sum float64
	for i, val := range v1 {
		sum += val
		isWanted := false
		for _, idx := range wantOnes {
			if i == idx {
				isWanted = true
				break
			}
		}
		if isWanted && val != 1.0 {
			t.Fatalf("v1[%d] = %v, want 1.0", i, val)
		}
		if !isWanted && val != 0.0 {
			t.Fatalf("v1[%d] = %v, want 0.0", i, val)
		}
	}
	approxEq(t, sum, 6.0, 1e-12, "v1 sum")

	v2 := EncodeBanditContext(c2)
	wantOnes2 := []int{0, 4, 6, 12, 16, 20}
	for _, idx := range wantOnes2 {
		if v2[idx] != 1.0 {
			t.Fatalf("v2[%d] = %v, want 1.0", idx, v2[idx])
		}
	}
}

func TestComputeBanditReward(t *testing.T) {
	// Perfect accepted fast zero-cost trial -> 1.0.
	approxEq(t, ComputeBanditReward(ExperimentTrial{Accepted: true}), 1.0, 1e-12, "perfect reward")

	// Accepted trial with WTU, duration, and error.
	// wtuNorm = 500k/1M = 0.5, durNorm = 60k/120k = 0.5, err = 1.0
	// r = 1.0 - 0.25*0.5 - 0.10*0.5 - 0.50*1.0 = 0.325
	r := ComputeBanditReward(ExperimentTrial{
		Accepted:       true,
		WTUConsumedEst: 500_000,
		CostUSD:        10.0, // ignored when WTUConsumedEst > 0
		CostValid:      true,
		DurationMs:     60_000,
		ErrorCount:     2,
	})
	approxEq(t, r, 0.325, 1e-12, "wtu reward")

	// Fallback to CostUSD when WTUConsumedEst == 0 && CostValid.
	// wtuNorm = min(2.0, 0.50/0.50) = 1.0 -> r = 1.0 - 0.25*1.0 = 0.75
	rCost := ComputeBanditReward(ExperimentTrial{
		Accepted:  true,
		CostUSD:   0.50,
		CostValid: true,
	})
	approxEq(t, rCost, 0.75, 1e-12, "cost fallback reward")

	// CostValid == false ignores CostUSD.
	rInvalidCost := ComputeBanditReward(ExperimentTrial{
		Accepted:  true,
		CostUSD:   5.0,
		CostValid: false,
	})
	approxEq(t, rInvalidCost, 1.0, 1e-12, "invalid cost ignored")

	// Worst-case caps: wtuNorm=2.0, durNorm=2.0, err=1.0, accepted=false -> 0 - 0.5 - 0.2 - 0.5 = -1.2 (within [-2, 1]).
	rWorst := ComputeBanditReward(ExperimentTrial{
		Accepted:       false,
		WTUConsumedEst: 9_000_000,
		DurationMs:     900_000,
		ErrorCount:     5,
	})
	approxEq(t, rWorst, -1.2, 1e-12, "capped worst reward")
}

func TestBanditModel_OuterSafetyGuardrailsAndColdStart(t *testing.T) {
	m := NewBanditModel(BanditAlgorithmLinUCB)
	bctx := BinBanditContext("standard", "worker", 60, 4, 20_000)

	// Train strongly in favor of treatment.
	for range 20 {
		m.Observe("exp-1", ArmControl, bctx, 0.0)
		m.Observe("exp-1", ArmTreatment, bctx, 1.0)
	}

	// Outer guardrails MUST override bandit weights unconditionally.
	if d := m.SelectArm("exp-1", ExperimentStateKilled, bctx); d.Arm != ArmControl || d.Reason != "guardrail_blocked" {
		t.Fatalf("killed decision = %+v, want control/guardrail_blocked", d)
	}
	if d := m.SelectArm("exp-1", ExperimentStateRolledBack, bctx); d.Arm != ArmControl || d.Reason != "guardrail_blocked" {
		t.Fatalf("rolled_back decision = %+v, want control/guardrail_blocked", d)
	}
	if d := m.SelectArm("exp-1", ExperimentStatePaused, bctx); d.Arm != ArmControl || d.Reason != "inactive" {
		t.Fatalf("paused decision = %+v, want control/inactive", d)
	}
	if d := m.SelectArm("exp-1", ExperimentStateDraft, bctx); d.Arm != ArmControl || d.Reason != "inactive" {
		t.Fatalf("draft decision = %+v, want control/inactive", d)
	}
	if d := m.SelectArm("exp-1", ExperimentStateBaking, bctx); d.Arm != ArmControl || d.Reason != "inactive" {
		t.Fatalf("baking decision = %+v, want control/inactive", d)
	}

	// Graduated ALWAYS returns treatment even if control outperformed treatment.
	for range 20 {
		m.Observe("exp-ctrl-win", ArmControl, bctx, 1.0)
		m.Observe("exp-ctrl-win", ArmTreatment, bctx, -1.0)
	}
	if d := m.SelectArm("exp-ctrl-win", ExperimentStateGraduated, bctx); d.Arm != ArmTreatment || d.Reason != "graduated" {
		t.Fatalf("graduated decision = %+v, want treatment/graduated", d)
	}

	// Nil model also respects outer safety guardrails.
	var nilModel *BanditModel
	if d := nilModel.SelectArm("exp-1", ExperimentStateKilled, bctx); d.Arm != ArmControl || d.Reason != "guardrail_blocked" {
		t.Fatalf("nil killed decision = %+v", d)
	}
	if d := nilModel.SelectArm("exp-1", ExperimentStateGraduated, bctx); d.Arm != ArmTreatment || d.Reason != "graduated" {
		t.Fatalf("nil graduated decision = %+v", d)
	}
	if d := nilModel.SelectArm("exp-1", ExperimentStateRunning, bctx); d.Arm != ArmControl || d.Reason != "cold_start" {
		t.Fatalf("nil running decision = %+v", d)
	}

	// Cold start: unknown experiment alternates control/treatment round-robin.
	var sawCtrl, sawTreat int
	for range 6 {
		d := m.SelectArm("exp-cold", ExperimentStateRunning, bctx)
		if d.Reason != "cold_start" {
			t.Fatalf("cold start reason = %q, want cold_start", d.Reason)
		}
		if d.Arm == ArmControl {
			sawCtrl++
		} else if d.Arm == ArmTreatment {
			sawTreat++
		}
	}
	if sawCtrl != 3 || sawTreat != 3 {
		t.Fatalf("cold-start round-robin split = (%d, %d), want (3, 3)", sawCtrl, sawTreat)
	}

	// Asymmetric cold start (< 5 on one arm) routes to the under-sampled arm.
	for range 6 {
		m.Observe("exp-asym", ArmControl, bctx, 0.9)
	}
	for range 2 {
		m.Observe("exp-asym", ArmTreatment, bctx, 0.1)
	}
	if d := m.SelectArm("exp-asym", ExperimentStateRunning, bctx); d.Arm != ArmTreatment || d.Reason != "cold_start" {
		t.Fatalf("asymmetric cold-start decision = %+v, want treatment/cold_start", d)
	}
}

func TestBanditModel_LinUCBContextualConvergenceAndShermanMorrisonAccuracy(t *testing.T) {
	m := NewBanditModel(BanditAlgorithmLinUCB)

	ctxA := BinBanditContext("trivial", "worker", 85.0, 5.0, 8_000)
	ctxB := BinBanditContext("critical", "verifier", 10.0, 0.5, 110_000)

	// In ctxA, treatment wins strongly (0.9 vs 0.1).
	// In ctxB, control wins strongly (0.9 vs -0.2).
	for range 30 {
		m.Observe("exp-ctx", ArmControl, ctxA, 0.1)
		m.Observe("exp-ctx", ArmTreatment, ctxA, 0.9)
		m.Observe("exp-ctx", ArmControl, ctxB, 0.9)
		m.Observe("exp-ctx", ArmTreatment, ctxB, -0.2)
	}

	// Verify exact Sherman-Morrison inverse property: (lambda*I + sum x x^T) * AInv == I
	// and A * theta == b to < 1e-9.
	xA := EncodeBanditContext(ctxA)
	xB := EncodeBanditContext(ctxB)
	var A [BanditFeatureDim][BanditFeatureDim]float64
	for i := range BanditFeatureDim {
		A[i][i] = DefaultBanditLambda
	}
	for range 30 {
		for i := range BanditFeatureDim {
			for j := range BanditFeatureDim {
				A[i][j] += xA[i]*xA[j] + xB[i]*xB[j]
			}
		}
	}
	arm := m.Experiments["exp-ctx"].Treatment
	for i := range BanditFeatureDim {
		for j := range BanditFeatureDim {
			var prod float64
			for k := range BanditFeatureDim {
				prod += A[i][k] * arm.AInv[k*BanditFeatureDim+j]
			}
			want := 0.0
			if i == j {
				want = 1.0
			}
			approxEq(t, prod, want, 1e-9, fmt.Sprintf("(A*AInv)[%d,%d]", i, j))
		}
		var lhs float64
		for k := range BanditFeatureDim {
			lhs += A[i][k] * arm.Theta[k]
		}
		approxEq(t, lhs, arm.B[i], 1e-9, fmt.Sprintf("(A*theta)[%d]", i))
	}

	// Verify contextual separation in LinUCB.
	decA := m.SelectArm("exp-ctx", ExperimentStateRunning, ctxA)
	if decA.Arm != ArmTreatment || decA.Reason != BanditAlgorithmLinUCB {
		t.Fatalf("LinUCB ctxA decision = %+v, want treatment/linucb", decA)
	}
	if decA.TreatmentMean <= decA.ControlMean {
		t.Fatalf("expected TreatmentMean > ControlMean in ctxA, got %+v", decA)
	}

	decB := m.SelectArm("exp-ctx", ExperimentStateRunning, ctxB)
	if decB.Arm != ArmControl || decB.Reason != BanditAlgorithmLinUCB {
		t.Fatalf("LinUCB ctxB decision = %+v, want control/linucb", decB)
	}
	if decB.ControlMean <= decB.TreatmentMean {
		t.Fatalf("expected ControlMean > TreatmentMean in ctxB, got %+v", decB)
	}

	// Verify deterministic Thompson Sampling also favors optimal arms strongly.
	if err := m.SetAlgorithm(BanditAlgorithmThompson); err != nil {
		t.Fatalf("SetAlgorithm(thompson): %v", err)
	}
	if err := m.SetAlgorithm("unknown-algo"); !errors.Is(err, ErrInvalidBanditAlgorithm) {
		t.Fatalf("SetAlgorithm(unknown) err=%v, want ErrInvalidBanditAlgorithm", err)
	}

	m.SetSeed(42)
	seq1 := make([]string, 20)
	treatWinsA := 0
	for i := range 20 {
		d := m.SelectArm("exp-ctx", ExperimentStateRunning, ctxA)
		if d.Reason != BanditAlgorithmThompson {
			t.Fatalf("Thompson reason = %q, want thompson", d.Reason)
		}
		seq1[i] = d.Arm
		if d.Arm == ArmTreatment {
			treatWinsA++
		}
	}
	if treatWinsA < 16 {
		t.Fatalf("expected Thompson Sampling to favor treatment in ctxA, won only %d/20", treatWinsA)
	}

	// Same seed reproduces exact same sequence.
	m.SetSeed(42)
	for i := range 20 {
		d := m.SelectArm("exp-ctx", ExperimentStateRunning, ctxA)
		if d.Arm != seq1[i] {
			t.Fatalf("Thompson determinism mismatch at step %d: got %q want %q", i, d.Arm, seq1[i])
		}
	}

	ctrlWinsB := 0
	for range 20 {
		if d := m.SelectArm("exp-ctx", ExperimentStateRunning, ctxB); d.Arm == ArmControl {
			ctrlWinsB++
		}
	}
	if ctrlWinsB < 16 {
		t.Fatalf("expected Thompson Sampling to favor control in ctxB, won only %d/20", ctrlWinsB)
	}
}

func TestBanditSnapshots_RetrainLoadListAndTamperDetection(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	reg := NewExperimentRegistry(st)

	// Empty DB returns nil model, nil meta, nil err; empty list returns non-nil slice.
	m0, meta0, err := reg.LoadLatestBanditSnapshot(ctx)
	if err != nil || m0 != nil || meta0 != nil {
		t.Fatalf("empty LoadLatestBanditSnapshot = (%v, %v, %v), want (nil, nil, nil)", m0, meta0, err)
	}
	snaps0, err := reg.ListBanditSnapshots(ctx, 10)
	if err != nil || snaps0 == nil || len(snaps0) != 0 {
		t.Fatalf("empty ListBanditSnapshots = (%v, %v)", snaps0, err)
	}

	// Bump runtime epoch to 2 so we verify snapshot captures current runtime epoch.
	if _, err := reg.BumpRuntimeEpoch(ctx, RuntimeEpoch{Reason: "bandit-test", Actor: "test"}); err != nil {
		t.Fatalf("BumpRuntimeEpoch: %v", err)
	}

	// Insert trials across 2 experiments into jev_experiment_trials.
	now := time.Date(2026, 12, 18, 18, 0, 0, 0, time.UTC)
	for i := range 15 {
		// exp-alpha: treatment much better (accepted, low WTU) than control (failed, high WTU) for trivial worker.
		if err := reg.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID:         fmt.Sprintf("alpha-ctrl-%d", i),
			ExperimentID:    "exp-alpha",
			Arm:             ArmControl,
			SwarmID:         "swm-1",
			TaskName:        fmt.Sprintf("t-c-%d", i),
			Role:            "worker",
			CostTier:        "trivial",
			QuotaPctAtClaim: 80.0,
			PeakCtxTokens:   8_000,
			Accepted:        false,
			WTUConsumedEst:  1_200_000,
			DurationMs:      90_000,
			ErrorCount:      1,
			CreatedAtNs:     now.Add(time.Duration(i) * time.Second).UnixNano(),
		}); err != nil {
			t.Fatalf("record alpha ctrl %d: %v", i, err)
		}
		if err := reg.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID:         fmt.Sprintf("alpha-treat-%d", i),
			ExperimentID:    "exp-alpha",
			Arm:             ArmTreatment,
			SwarmID:         "swm-1",
			TaskName:        fmt.Sprintf("t-t-%d", i),
			Role:            "worker",
			CostTier:        "trivial",
			QuotaPctAtClaim: 80.0,
			PeakCtxTokens:   8_000,
			Accepted:        true,
			WTUConsumedEst:  50_000,
			DurationMs:      5_000,
			CreatedAtNs:     now.Add(time.Duration(i)*time.Second + time.Millisecond).UnixNano(),
		}); err != nil {
			t.Fatalf("record alpha treat %d: %v", i, err)
		}
	}
	// exp-beta: only 3 trials per arm -> should stay in cold_start.
	for i := range 3 {
		for _, arm := range []string{ArmControl, ArmTreatment} {
			if err := reg.RecordExperimentTrial(ctx, ExperimentTrial{
				TrialID:         fmt.Sprintf("beta-%s-%d", arm, i),
				ExperimentID:    "exp-beta",
				Arm:             arm,
				SwarmID:         "swm-2",
				TaskName:        fmt.Sprintf("b-%s-%d", arm, i),
				Role:            "verifier",
				CostTier:        "complex",
				QuotaPctAtClaim: 25.0,
				Accepted:        true,
				CreatedAtNs:     now.Add(time.Duration(i) * time.Second).UnixNano(),
			}); err != nil {
				t.Fatalf("record beta %s %d: %v", arm, i, err)
			}
		}
	}

	// Retrain snapshot #1.
	trained, meta1, err := reg.RetrainBanditFromStore(ctx, now, "quota_reset:test")
	if err != nil {
		t.Fatalf("RetrainBanditFromStore: %v", err)
	}
	if meta1.SnapshotID != 1 || meta1.Algorithm != BanditAlgorithmLinUCB || meta1.RuntimeEpoch != 2 ||
		meta1.TotalTrials != 36 || meta1.ExperimentCount != 2 || len(meta1.WeightsSHA256) != 64 ||
		meta1.Reason != "quota_reset:test" {
		t.Fatalf("unexpected meta1: %+v", meta1)
	}
	if trained.SnapshotID != meta1.SnapshotID || trained.WeightsSHA256 != meta1.WeightsSHA256 {
		t.Fatalf("model/meta mismatch: model=%+v meta=%+v", trained.Meta(), meta1)
	}

	ctxAlpha := BinBanditContext("trivial", "worker", 80.0, -1, 8_000)
	decTrained := trained.SelectArm("exp-alpha", ExperimentStateRunning, ctxAlpha)
	if decTrained.Arm != ArmTreatment || decTrained.Reason != BanditAlgorithmLinUCB {
		t.Fatalf("trained exp-alpha decision = %+v, want treatment/linucb", decTrained)
	}
	if decBeta := trained.SelectArm("exp-beta", ExperimentStateRunning, ctxAlpha); decBeta.Reason != "cold_start" {
		t.Fatalf("exp-beta decision = %+v, want cold_start", decBeta)
	}

	// Load latest snapshot and verify exact bit-for-bit parity.
	loaded, loadedMeta, err := reg.LoadLatestBanditSnapshot(ctx)
	if err != nil {
		t.Fatalf("LoadLatestBanditSnapshot: %v", err)
	}
	if loaded == nil || loadedMeta == nil || loadedMeta.WeightsSHA256 != meta1.WeightsSHA256 || loadedMeta.SnapshotID != meta1.SnapshotID {
		t.Fatalf("unexpected loaded snapshot: model=%v meta=%+v", loaded, loadedMeta)
	}
	decLoaded := loaded.SelectArm("exp-alpha", ExperimentStateRunning, ctxAlpha)
	if decLoaded.Arm != decTrained.Arm {
		t.Fatalf("loaded decision arm=%q != trained arm=%q", decLoaded.Arm, decTrained.Arm)
	}
	approxEq(t, decLoaded.TreatmentScore, decTrained.TreatmentScore, 1e-12, "loaded treatment score")
	approxEq(t, decLoaded.ControlScore, decTrained.ControlScore, 1e-12, "loaded control score")

	// Retrain snapshot #2 with Thompson Sampling and verify ListBanditSnapshots ordering & limit.
	_, meta2, err := reg.RetrainBanditFromStoreWithAlgorithm(ctx, now.Add(time.Hour), "manual_thompson", BanditAlgorithmThompson)
	if err != nil {
		t.Fatalf("RetrainBanditFromStoreWithAlgorithm: %v", err)
	}
	if meta2.SnapshotID != 2 || meta2.Algorithm != BanditAlgorithmThompson {
		t.Fatalf("unexpected meta2: %+v", meta2)
	}
	listAll, err := reg.ListBanditSnapshots(ctx, 10)
	if err != nil || len(listAll) != 2 || listAll[0].SnapshotID != 2 || listAll[1].SnapshotID != 1 {
		t.Fatalf("ListBanditSnapshots(10) = %+v err=%v", listAll, err)
	}
	listOne, err := reg.ListBanditSnapshots(ctx, 1)
	if err != nil || len(listOne) != 1 || listOne[0].SnapshotID != 2 {
		t.Fatalf("ListBanditSnapshots(1) = %+v err=%v", listOne, err)
	}

	// Tamper test 1: corrupt weights_json directly in SQLite.
	var origJSON string
	if err := st.readDB.QueryRowContext(ctx, `SELECT weights_json FROM jev_bandit_snapshots WHERE snapshot_id = ?`, meta2.SnapshotID).Scan(&origJSON); err != nil {
		t.Fatalf("read orig weights_json: %v", err)
	}
	tamperedJSON := strings.Replace(origJSON, `"exp-alpha"`, `"exp-tampr"`, 1)
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_bandit_snapshots SET weights_json = ? WHERE snapshot_id = ?`, tamperedJSON, meta2.SnapshotID); err != nil {
		t.Fatalf("tamper weights_json: %v", err)
	}
	if _, _, err := reg.LoadLatestBanditSnapshot(ctx); !errors.Is(err, ErrBanditSnapshotTampered) {
		t.Fatalf("expected ErrBanditSnapshotTampered on modified weights_json, got %v", err)
	}

	// Tamper test 2: restore weights_json, corrupt weights_sha256.
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_bandit_snapshots SET weights_json = ?, weights_sha256 = ? WHERE snapshot_id = ?`,
		origJSON, strings.Repeat("0", 64), meta2.SnapshotID); err != nil {
		t.Fatalf("tamper weights_sha256: %v", err)
	}
	if _, _, err := reg.LoadLatestBanditSnapshot(ctx); !errors.Is(err, ErrBanditSnapshotTampered) {
		t.Fatalf("expected ErrBanditSnapshotTampered on modified weights_sha256, got %v", err)
	}

	// Tamper test 3: restore weights_sha256, corrupt metadata column total_trials.
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_bandit_snapshots SET weights_sha256 = ?, total_trials = 999999 WHERE snapshot_id = ?`,
		meta2.WeightsSHA256, meta2.SnapshotID); err != nil {
		t.Fatalf("tamper total_trials: %v", err)
	}
	if _, _, err := reg.LoadLatestBanditSnapshot(ctx); !errors.Is(err, ErrBanditSnapshotTampered) {
		t.Fatalf("expected ErrBanditSnapshotTampered on modified total_trials, got %v", err)
	}

	// Restore valid metadata -> load succeeds again.
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_bandit_snapshots SET total_trials = ? WHERE snapshot_id = ?`,
		meta2.TotalTrials, meta2.SnapshotID); err != nil {
		t.Fatalf("restore total_trials: %v", err)
	}
	if restored, _, err := reg.LoadLatestBanditSnapshot(ctx); err != nil || restored == nil || restored.Algorithm != BanditAlgorithmThompson {
		t.Fatalf("restored LoadLatestBanditSnapshot = (%v, %v)", restored, err)
	}
}

func TestBanditModel_ConcurrentSelectObserveAndMarshalRace(t *testing.T) {
	m := NewBanditModel(BanditAlgorithmThompson)
	m.SetSeed(12345)
	bctx := BinBanditContext("complex", "worker", 35.0, 2.0, 32_000)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 40 {
				if i%2 == 0 {
					m.Observe("exp-race", ArmControl, bctx, 0.2)
				} else {
					m.Observe("exp-race", ArmTreatment, bctx, 0.8)
				}
				d := m.SelectArm("exp-race", ExperimentStateRunning, bctx)
				if d.Arm != ArmControl && d.Arm != ArmTreatment {
					t.Errorf("goroutine %d invalid arm %q", id, d.Arm)
				}
				if i%10 == 0 {
					raw, err := json.Marshal(m)
					if err != nil || len(raw) == 0 {
						t.Errorf("goroutine %d MarshalJSON err=%v len=%d", id, err, len(raw))
					}
					_ = m.Meta()
					_ = m.ExperimentIDs()
				}
			}
		}(g)
	}
	wg.Wait()

	meta := m.Meta()
	if meta.TotalTrials != 8*40 {
		t.Fatalf("TotalTrials = %d, want %d", meta.TotalTrials, 8*40)
	}
	if math.IsNaN(m.Experiments["exp-race"].Treatment.MeanReward) {
		t.Fatal("unexpected NaN MeanReward")
	}
}
