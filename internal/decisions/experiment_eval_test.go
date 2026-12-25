package decisions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func seedUniformTrials(t *testing.T, st *Store, expID, arm string, count int, startIdx int, baseNs int64, epoch int64,
	acceptFn func(i int) bool, gen1Fn func(i int) bool, errFn func(i int) int, costFn func(i int) float64, durFn func(i int) int64,
) {
	t.Helper()
	ctx := context.Background()
	for i := range count {
		idx := startIdx + i
		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID:      fmt.Sprintf("%s:%s:%d", expID, arm, idx),
			ExperimentID: expID,
			Arm:          arm,
			SwarmID:      "swm-eval",
			TaskName:     fmt.Sprintf("%s-%d", arm, idx),
			RuntimeEpoch: epoch,
			Accepted:     acceptFn(i),
			Gen1Accepted: gen1Fn(i),
			ErrorCount:   errFn(i),
			CostUSD:      costFn(i),
			CostValid:    true,
			DurationMs:   durFn(i),
			CreatedAtNs:  baseNs + int64(i),
		}); err != nil {
			t.Fatalf("seed trial %s/%s/%d: %v", expID, arm, idx, err)
		}
	}
}

func TestCheckSRM(t *testing.T) {
	ok := CheckSRM(500, 500, 50, 0.001)
	if !ok.Checked || ok.Detected || ok.Chi2 != 0 || ok.PValue != 1.0 {
		t.Fatalf("balanced SRM: %+v", ok)
	}
	ok10 := CheckSRM(900, 100, 10, 0.001)
	if !ok10.Checked || ok10.Detected {
		t.Fatalf("10%% balanced SRM: %+v", ok10)
	}
	approxEq(t, ok10.Chi2, 0, 1e-15, "balanced 10% chi2")
	approxEq(t, ok10.PValue, 1, 1e-14, "balanced 10% p")
	skew := CheckSRM(400, 600, 50, 0.001)
	if !skew.Checked || !skew.Detected {
		t.Fatalf("expected SRM detected on 400/600: %+v", skew)
	}
	approxEq(t, skew.Chi2, 40.0, 1e-9, "chi2 400/600")
	approxEq(t, skew.PValue, math.Erfc(math.Sqrt(20.0)), 1e-15, "p 400/600")

	// Edge cases return Checked=false, Detected=false, PValue=1.0.
	for _, tc := range [][3]int{{0, 0, 50}, {100, 0, 0}, {0, 100, 100}, {10, 10, -5}, {10, 10, 120}, {-1, 10, 50}} {
		r := CheckSRM(tc[0], tc[1], tc[2], 0.001)
		if r.Checked || r.Detected || r.PValue != 1.0 {
			t.Fatalf("edge case %v: %+v", tc, r)
		}
	}
	if r := CheckSRM(50, 50, 50, 0); r.Alpha != defaultSRMAlpha {
		t.Fatalf("default alpha = %v, want %v", r.Alpha, defaultSRMAlpha)
	}
}

func TestMSPRT_ExactEdgeCasesAndPeekingTypeI(t *testing.T) {
	// Edge cases safely return 1.0.
	for i, p := range []float64{
		MSPRTContinuous(1, 0, 1, 10, 5, 1, 0.1),
		MSPRTContinuous(10, 0, 1, 1, 5, 1, 0.1),
		MSPRTContinuous(10, 1, 0, 10, 2, 0, 0.1),
		MSPRTContinuous(10, 1, -1, 10, 2, 1, 0.1),
		MSPRTContinuous(10, 1, 1, 10, 2, 1, 0),
		MSPRTContinuous(10, math.NaN(), 1, 10, 2, 1, 0.1),
		MSPRTContinuous(10, 1, math.Inf(1), 10, 2, 1, 0.1),
		MSPRTProportion(1, 0, 10, 5, 0.01),
		MSPRTProportion(10, -1, 10, 5, 0.01),
		MSPRTProportion(10, 11, 10, 5, 0.01),
		MSPRTProportion(20, 0, 20, 0, 0.01),
		MSPRTProportion(20, 20, 20, 20, 0.01),
	} {
		if p != 1.0 {
			t.Fatalf("edge case %d: p = %v, want 1.0", i, p)
		}
	}

	// Huge difference clamps cleanly to 0.0.
	if p := MSPRTContinuous(100, 0, 1, 100, 1e6, 1, 1.0); p != 0.0 {
		t.Fatalf("huge diff p = %v, want 0.0", p)
	}
	// Symmetry & exact formula check.
	p1 := MSPRTContinuous(50, 1.0, 0.04, 50, 0.85, 0.04, 0.01)
	p2 := MSPRTContinuous(50, 0.85, 0.04, 50, 1.0, 0.04, 0.01)
	approxEq(t, p1, p2, 1e-15, "symmetry")
	v := 0.04/50.0 + 0.04/50.0
	wantLogL := 0.5*math.Log(v/(v+0.01)) + (0.01*0.15*0.15)/(2*v*(v+0.01))
	approxEq(t, p1, math.Exp(-wantLogL), 1e-15, "exact Johari mSPRT")
	if p1 >= 0.05 {
		t.Fatalf("expected significant p1 < 0.05, got %v", p1)
	}

	// Strong proportion lift.
	if pp := MSPRTProportion(100, 70, 100, 92, 0.01); pp >= 0.01 {
		t.Fatalf("expected strong proportion lift p < 0.01, got %v", pp)
	}

	// Continuous-peeking Type-I error sanity (deterministic seed, 500 null trajectories, peeking n=20..200).
	rng := rand.New(rand.NewPCG(42, 99))
	const (
		trials = 500
		alpha  = 0.05
	)
	contFP, propFP := 0, 0
	for range trials {
		var s1, s2, q1, q2 float64
		k1, k2 := 0, 0
		hitC, hitP := false, false
		for n := 1; n <= 200; n++ {
			x1, x2 := rng.NormFloat64(), rng.NormFloat64()
			s1 += x1
			s2 += x2
			q1 += x1 * x1
			q2 += x2 * x2
			if rng.Float64() < 0.5 {
				k1++
			}
			if rng.Float64() < 0.5 {
				k2++
			}
			if n < 20 {
				continue
			}
			nf := float64(n)
			m1, m2 := s1/nf, s2/nf
			v1 := math.Max(0, (q1-nf*m1*m1)/(nf-1))
			v2 := math.Max(0, (q2-nf*m2*m2)/(nf-1))
			if !hitC && MSPRTContinuous(n, m1, v1, n, m2, v2, 0.25) < alpha {
				hitC = true
			}
			if !hitP && MSPRTProportion(n, k1, n, k2, 0.01) < alpha {
				hitP = true
			}
		}
		if hitC {
			contFP++
		}
		if hitP {
			propFP++
		}
	}
	if float64(contFP)/trials > 0.06 {
		t.Fatalf("continuous mSPRT peeking FPR = %d/%d exceeds 0.06", contFP, trials)
	}
	if float64(propFP)/trials > 0.06 {
		t.Fatalf("proportion mSPRT peeking FPR = %d/%d exceeds 0.06", propFP, trials)
	}
}

func TestEvaluateExperiment_GuardrailsCooldownSRMAndPrimaryMetrics(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	t0 := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

	alwaysTrue := func(int) bool { return true }
	noErr := func(int) int { return 0 }
	jitterCost := func(base float64) func(int) float64 {
		return func(i int) float64 {
			if i%2 == 0 {
				return base - 0.02
			}
			return base + 0.02
		}
	}
	jitterDur := func(base int64) func(int) int64 {
		return func(i int) int64 {
			if i%2 == 0 {
				return base - 50
			}
			return base + 50
		}
	}

	if _, err := st.EvaluateExperiment(ctx, "missing", t0); !errors.Is(err, ErrExperimentNotFound) {
		t.Fatalf("expected ErrExperimentNotFound, got %v", err)
	}

	// Non-active draft holds even with catastrophic trials.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{ID: "e-draft", FlagKey: "f-d", State: ExperimentStateDraft, TreatmentPct: 50}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-draft", ArmControl, 20, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-draft", ArmTreatment, 20, 0, t0.UnixNano(), 1, func(int) bool { return false }, func(int) bool { return false }, func(int) int { return 1 }, jitterCost(1.0), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-draft", t0); err != nil || ev.Action != ExperimentActionHold || ev.Reason != "non_active_state" {
		t.Fatalf("draft eval: %+v err=%v", ev, err)
	}

	// Hard guardrail error spike kills immediately even inside active cooldown.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-hard-err", FlagKey: "f-he", State: ExperimentStateRunning, TreatmentPct: 50,
		LastTransitionAtNs: t0.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-hard-err", ArmControl, 10, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-hard-err", ArmTreatment, 10, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, func(i int) int {
		if i < 2 {
			return 1
		}
		return 0
	}, jitterCost(0.5), jitterDur(1000))
	ev, err := st.EvaluateExperiment(ctx, "e-hard-err", t0.Add(10*time.Second))
	if err != nil || ev.Action != ExperimentActionKill || ev.ToState != ExperimentStateKilled || ev.ToPct != 0 || len(ev.GuardrailBreaches) == 0 {
		t.Fatalf("hard error kill: %+v err=%v", ev, err)
	}

	// Hard guardrail accept drop (significant p_accept < 0.05) bypasses cooldown.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-hard-acc", FlagKey: "f-ha", State: ExperimentStateRunning, TreatmentPct: 50,
		LastTransitionAtNs: t0.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-hard-acc", ArmControl, 40, 0, t0.UnixNano(), 1, func(i int) bool { return i < 38 }, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-hard-acc", ArmTreatment, 40, 0, t0.UnixNano(), 1, func(i int) bool { return i < 18 }, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	ev, err = st.EvaluateExperiment(ctx, "e-hard-acc", t0.Add(5*time.Second))
	if err != nil || ev.Action != ExperimentActionKill || !strings.Contains(ev.Reason, "hard_accept_drop") {
		t.Fatalf("hard accept kill: %+v err=%v", ev, err)
	}

	// Hard guardrail total collapse (10/10 vs 0/10, degenerate v=0) also kills.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{ID: "e-collapse", FlagKey: "f-col", State: ExperimentStateRunning, TreatmentPct: 50}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-collapse", ArmControl, 10, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-collapse", ArmTreatment, 10, 0, t0.UnixNano(), 1, func(int) bool { return false }, func(int) bool { return false }, noErr, jitterCost(1.0), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-collapse", t0); err != nil || ev.Action != ExperimentActionKill {
		t.Fatalf("total collapse kill: %+v err=%v", ev, err)
	}

	// Cooldown blocks ramp_down; after cooldown soft gen1 drop ramps down 50 -> 25; at lowest rung 10 -> roll_back 0.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-soft", FlagKey: "f-s", State: ExperimentStateRunning, TreatmentPct: 50,
		LastTransitionAtNs: t0.UnixNano(),
		Config:             ExperimentConfig{CooldownSec: 600, RampSteps: []int{10, 25, 50, 100}},
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-soft", ArmControl, 20, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-soft", ArmTreatment, 20, 0, t0.UnixNano(), 1, alwaysTrue, func(i int) bool { return i < 16 }, noErr, jitterCost(1.0), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-soft", t0.Add(300*time.Second)); err != nil || ev.Action != ExperimentActionHold || ev.Reason != "cooldown_active" {
		t.Fatalf("cooldown hold: %+v err=%v", ev, err)
	}
	ev, err = st.EvaluateExperiment(ctx, "e-soft", t0.Add(601*time.Second))
	if err != nil || ev.Action != ExperimentActionRampDown || ev.ToState != ExperimentStateRunning || ev.ToPct != 25 {
		t.Fatalf("soft ramp_down: %+v err=%v", ev, err)
	}
	if _, err := st.SetExperimentPercentage(ctx, "e-soft", 10, nil, nil); err != nil {
		t.Fatal(err)
	}
	ev, err = st.EvaluateExperiment(ctx, "e-soft", time.Now().UTC().Add(time.Hour))
	if err != nil || ev.Action != ExperimentActionRollBack || ev.ToState != ExperimentStateRolledBack || ev.ToPct != 0 {
		t.Fatalf("soft roll_back at lowest rung: %+v err=%v", ev, err)
	}

	// Soft p95 duration increase & soft cost increase trigger ramp_down.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{ID: "e-soft-cost", FlagKey: "f-sc", State: ExperimentStateRunning, TreatmentPct: 50}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-soft-cost", ArmControl, 20, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-soft-cost", ArmTreatment, 20, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.2), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-soft-cost", t0.Add(time.Hour)); err != nil || ev.Action != ExperimentActionRampDown || !strings.Contains(ev.Reason, "soft_cost_increase") {
		t.Fatalf("soft cost ramp_down: %+v err=%v", ev, err)
	}

	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{ID: "e-soft-dur", FlagKey: "f-sd", State: ExperimentStateRunning, TreatmentPct: 50}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-soft-dur", ArmControl, 20, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-soft-dur", ArmTreatment, 20, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1400))
	if ev, err := st.EvaluateExperiment(ctx, "e-soft-dur", t0.Add(time.Hour)); err != nil || ev.Action != ExperimentActionRampDown || !strings.Contains(ev.Reason, "soft_p95_duration_increase") {
		t.Fatalf("soft p95 duration ramp_down: %+v err=%v", ev, err)
	}

	// SRM blocks ramp_up.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{ID: "e-srm", FlagKey: "f-srm", State: ExperimentStateRunning, TreatmentPct: 50}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-srm", ArmControl, 200, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-srm", ArmTreatment, 50, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.7), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-srm", t0.Add(time.Hour)); err != nil || ev.Action != ExperimentActionHold || ev.Reason != "srm_detected" || !ev.SRM.Detected {
		t.Fatalf("SRM block: %+v err=%v", ev, err)
	}

	// Insufficient samples and inconclusive.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{ID: "e-inc", FlagKey: "f-inc", State: ExperimentStateRunning, TreatmentPct: 50}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-inc", ArmControl, 10, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-inc", ArmTreatment, 10, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-inc", t0.Add(time.Hour)); err != nil || ev.Reason != "insufficient_samples" {
		t.Fatalf("insufficient_samples: %+v err=%v", ev, err)
	}
	seedUniformTrials(t, st, "e-inc", ArmControl, 15, 10, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-inc", ArmTreatment, 15, 10, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-inc", t0.Add(time.Hour)); err != nil || ev.Action != ExperimentActionHold || ev.Reason != "inconclusive" {
		t.Fatalf("inconclusive: %+v err=%v", ev, err)
	}

	// duration_ms primary metric at realistic millisecond scale (10000ms vs 7500ms) promotes cleanly.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-dur-win", FlagKey: "f-dw", State: ExperimentStateRunning, TreatmentPct: 50, PrimaryMetric: "duration_ms",
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-dur-win", ArmControl, 40, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(10000))
	seedUniformTrials(t, st, "e-dur-win", ArmTreatment, 40, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(1.0), jitterDur(7500))
	if ev, err := st.EvaluateExperiment(ctx, "e-dur-win", t0.Add(time.Hour)); err != nil || ev.Action != ExperimentActionRampUp || ev.ToPct != 75 {
		t.Fatalf("duration_ms primary win: %+v err=%v", ev, err)
	}

	// accept_rate and gen1_accept_rate primary metrics promote cleanly.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-acc-win", FlagKey: "f-aw", State: ExperimentStateRunning, TreatmentPct: 50, PrimaryMetric: "accept_rate",
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-acc-win", ArmControl, 80, 0, t0.UnixNano(), 1, func(i int) bool { return i < 55 }, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-acc-win", ArmTreatment, 80, 0, t0.UnixNano(), 1, func(i int) bool { return i < 76 }, alwaysTrue, noErr, jitterCost(1.0), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-acc-win", t0.Add(time.Hour)); err != nil || ev.Action != ExperimentActionRampUp || ev.ToPct != 75 {
		t.Fatalf("accept_rate primary win: %+v err=%v", ev, err)
	}
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-gen1-win", FlagKey: "f-gw", State: ExperimentStateRunning, TreatmentPct: 50, PrimaryMetric: "gen1_accept_rate",
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-gen1-win", ArmControl, 80, 0, t0.UnixNano(), 1, alwaysTrue, func(i int) bool { return i < 55 }, noErr, jitterCost(1.0), jitterDur(1000))
	seedUniformTrials(t, st, "e-gen1-win", ArmTreatment, 80, 0, t0.UnixNano(), 1, alwaysTrue, func(i int) bool { return i < 76 }, noErr, jitterCost(1.0), jitterDur(1000))
	if ev, err := st.EvaluateExperiment(ctx, "e-gen1-win", t0.Add(time.Hour)); err != nil || ev.Action != ExperimentActionRampUp || ev.ToPct != 75 {
		t.Fatalf("gen1_accept_rate primary win: %+v err=%v", ev, err)
	}
}

func TestEvaluateExperiment_WTUConsumedEstPrimaryMetric(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	seedWTU := func(expID, arm string, n int, bucket string, wtuFn func(int) float64, flashCaught bool, avoided float64) {
		t.Helper()
		for i := range n {
			if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
				TrialID:        fmt.Sprintf("%s:%s:%d", expID, arm, i),
				ExperimentID:   expID,
				Arm:            arm,
				SwarmID:        "swm-wtu",
				TaskName:       fmt.Sprintf("%s-%d", arm, i),
				RuntimeEpoch:   1,
				Accepted:       true,
				Gen1Accepted:   true,
				CostUSD:        0.10,
				CostValid:      true,
				DurationMs:     1000,
				BucketID:       bucket,
				WTUConsumedEst: wtuFn(i), WTUValid: true,
				QuotaPctAtClaim:     70.0,
				FlashPrecheckCaught: flashCaught,
				WTUAvoidedEst:       avoided,
				CreatedAtNs:         t0.UnixNano() + int64(i),
			}); err != nil {
				t.Fatalf("seed wtu %s/%s/%d: %v", expID, arm, i, err)
			}
		}
	}
	jitter := func(base, delta float64) func(int) float64 {
		return func(i int) float64 {
			if i%2 == 0 {
				return base - delta
			}
			return base + delta
		}
	}

	// 1. Clear WTU reduction (1.0 -> 0.6 WTU, 40% saved) promotes from 50 -> 75.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-wtu-win", FlagKey: "3p_verifier_tiering", State: ExperimentStateRunning,
		TreatmentPct: 50, PrimaryMetric: "wtu_consumed_est",
	}); err != nil {
		t.Fatal(err)
	}
	seedWTU("e-wtu-win", ArmControl, 40, "anthropic_opus", jitter(1.0, 0.05), false, 0)
	seedWTU("e-wtu-win", ArmTreatment, 40, "anthropic_opus", jitter(0.6, 0.05), false, 0.4)
	evWin, err := st.EvaluateExperiment(ctx, "e-wtu-win", t0.Add(time.Hour))
	if err != nil {
		t.Fatalf("EvaluateExperiment wtu win: %v", err)
	}
	if evWin.Action != ExperimentActionRampUp || evWin.ToPct != 75 || !strings.Contains(evWin.Reason, "wtu_saved") ||
		evWin.PValues.WTUConsumedEst >= 0.05 || evWin.WTUSavedPct < 39.0 {
		t.Fatalf("unexpected wtu win eval: %+v", evWin)
	}

	// 2. Zero-WTU treatment (e.g. dual-Google / flash precheck avoiding 3P completely) promotes with 100% WTU saved.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-wtu-zero", FlagKey: "flash_precheck_witness", State: ExperimentStateRunning,
		TreatmentPct: 50, PrimaryMetric: "wtu_consumed_est",
	}); err != nil {
		t.Fatal(err)
	}
	seedWTU("e-wtu-zero", ArmControl, 40, "anthropic_opus", jitter(1.0, 0.05), false, 0)
	seedWTU("e-wtu-zero", ArmTreatment, 40, "google_flash", func(int) float64 { return 0.0 }, true, 1.0)
	evZero, err := st.EvaluateExperiment(ctx, "e-wtu-zero", t0.Add(time.Hour))
	if err != nil || evZero.Action != ExperimentActionRampUp || evZero.ToPct != 75 || evZero.WTUSavedPct < 99.9 {
		t.Fatalf("unexpected zero-wtu win eval: %+v err=%v", evZero, err)
	}

	// 3. Lower is better: treatment consuming MORE WTU (1.0 -> 1.5) must NOT promote.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-wtu-regress", FlagKey: "f-wtu-reg", State: ExperimentStateRunning,
		TreatmentPct: 50, PrimaryMetric: "wtu_consumed_est",
	}); err != nil {
		t.Fatal(err)
	}
	seedWTU("e-wtu-regress", ArmControl, 40, "anthropic_opus", jitter(1.0, 0.05), false, 0)
	seedWTU("e-wtu-regress", ArmTreatment, 40, "anthropic_opus", jitter(1.5, 0.05), false, 0)
	evReg, err := st.EvaluateExperiment(ctx, "e-wtu-regress", t0.Add(time.Hour))
	if err != nil || evReg.Action != ExperimentActionHold || evReg.Reason != "inconclusive" || evReg.WTUSavedPct >= 0 {
		t.Fatalf("wtu regression should hold inconclusive: %+v err=%v", evReg, err)
	}

	// 4. Savings below MinWinCostSavedPct (1% < 2%) holds inconclusive even if p < alpha.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-wtu-tiny", FlagKey: "f-wtu-tiny", State: ExperimentStateRunning,
		TreatmentPct: 50, PrimaryMetric: "wtu_consumed_est",
	}); err != nil {
		t.Fatal(err)
	}
	seedWTU("e-wtu-tiny", ArmControl, 40, "anthropic_opus", jitter(1.0, 0.001), false, 0)
	seedWTU("e-wtu-tiny", ArmTreatment, 40, "anthropic_opus", jitter(0.99, 0.001), false, 0)
	evTiny, err := st.EvaluateExperiment(ctx, "e-wtu-tiny", t0.Add(time.Hour))
	if err != nil || evTiny.Action != ExperimentActionHold || evTiny.Reason != "inconclusive" {
		t.Fatalf("tiny wtu saving below MinWinCostSavedPct should hold: %+v err=%v", evTiny, err)
	}

	// 5. Missing WTU observations (WTUValidN < MinTrialsPerArm) never falsely promote.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-wtu-unmeasured", FlagKey: "f-wtu-none", State: ExperimentStateRunning,
		TreatmentPct: 50, PrimaryMetric: "wtu_consumed_est",
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-wtu-unmeasured", ArmControl, 30, 0, t0.UnixNano(), 1,
		func(int) bool { return true }, func(int) bool { return true }, func(int) int { return 0 },
		func(int) float64 { return 1.0 }, func(int) int64 { return 1000 })
	seedUniformTrials(t, st, "e-wtu-unmeasured", ArmTreatment, 30, 0, t0.UnixNano(), 1,
		func(int) bool { return true }, func(int) bool { return true }, func(int) int { return 0 },
		func(int) float64 { return 0.5 }, func(int) int64 { return 1000 })
	evNone, err := st.EvaluateExperiment(ctx, "e-wtu-unmeasured", t0.Add(time.Hour))
	if err != nil || evNone.Action != ExperimentActionHold || !strings.HasPrefix(evNone.Reason, "wtu_valid_gate_blocked:") || evNone.PValues.WTUConsumedEst != 1.0 {
		t.Fatalf("unmeasured wtu should hold via wtu_valid gate with p=1: %+v err=%v", evNone, err)
	}

	// 6. Q12: wtu_valid >= 80% gate blocks promotion when valid ratio is 75% (30/40)
	//    even though WTUValidN >= MinTrialsPerArm and savings are statistically significant.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-wtu-gate-75", FlagKey: "f-wtu-gate-75", State: ExperimentStateRunning,
		TreatmentPct: 50, PrimaryMetric: "wtu_consumed_est",
	}); err != nil {
		t.Fatal(err)
	}
	seedWTU("e-wtu-gate-75", ArmControl, 30, "anthropic_opus", jitter(1.0, 0.05), false, 0)
	seedUniformTrials(t, st, "e-wtu-gate-75", ArmControl, 10, 30, t0.UnixNano(), 1,
		func(int) bool { return true }, func(int) bool { return true }, func(int) int { return 0 },
		func(int) float64 { return 1.0 }, func(int) int64 { return 1000 })
	seedWTU("e-wtu-gate-75", ArmTreatment, 40, "anthropic_opus", jitter(0.5, 0.05), false, 0.5)
	evGate75, err := st.EvaluateExperiment(ctx, "e-wtu-gate-75", t0.Add(time.Hour))
	if err != nil || evGate75.Action != ExperimentActionHold || !strings.HasPrefix(evGate75.Reason, "wtu_valid_gate_blocked:") {
		t.Fatalf("75%% wtu_valid coverage must block promotion: %+v err=%v", evGate75, err)
	}

	// 7. Q12: wtu_valid >= 80% graduation gate blocks bake graduation at 75% valid
	//    and allows graduation once bake treatment crosses >= 80% valid.
	bakeStart := t0.Add(2 * time.Hour)
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-wtu-bake-gate", FlagKey: "f-wtu-bake-gate", State: ExperimentStateBaking,
		TreatmentPct: 100, PrimaryMetric: "wtu_consumed_est",
		BakeStartedAtNs: bakeStart.UnixNano(),
		Config: ExperimentConfig{
			BakeHours:                  1,
			BakeMinTrials:              20,
			MinTrialsPerArm:            20,
			RequireApprovalForGraduate: expBoolPtr(true),
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Pre-bake control arm with 100% valid WTU.
	seedWTU("e-wtu-bake-gate", ArmControl, 20, "anthropic_opus", jitter(1.0, 0.05), false, 0)
	// Bake treatment arm with 15 valid + 5 invalid = 75% (< 80%) -> must hold.
	for i := range 15 {
		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID: fmt.Sprintf("e-wtu-bake-gate-v-%d", i), ExperimentID: "e-wtu-bake-gate",
			Arm: ArmTreatment, SwarmID: "swm-wtu", TaskName: fmt.Sprintf("bake-v-%d", i),
			Accepted: true, Gen1Accepted: true, DurationMs: 1000,
			BucketID: "anthropic_opus", WTUConsumedEst: 0.6, WTUValid: true,
			CreatedAtNs: bakeStart.Add(time.Duration(i+1) * time.Minute).UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 5 {
		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID: fmt.Sprintf("e-wtu-bake-gate-inv-%d", i), ExperimentID: "e-wtu-bake-gate",
			Arm: ArmTreatment, SwarmID: "swm-wtu", TaskName: fmt.Sprintf("bake-inv-%d", i),
			Accepted: true, Gen1Accepted: true, DurationMs: 1000,
			CreatedAtNs: bakeStart.Add(time.Duration(20+i) * time.Minute).UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	evBakeBlock, err := st.EvaluateExperiment(ctx, "e-wtu-bake-gate", bakeStart.Add(2*time.Hour))
	if err != nil || evBakeBlock.Action != ExperimentActionHold || !strings.HasPrefix(evBakeBlock.Reason, "bake_wtu_valid_gate_blocked:") {
		t.Fatalf("75%% bake wtu_valid must block graduation: %+v err=%v", evBakeBlock, err)
	}
	// Add 5 more valid bake trials -> 20/25 = 80.0% valid -> passes graduation gate!
	for i := range 5 {
		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID: fmt.Sprintf("e-wtu-bake-gate-v2-%d", i), ExperimentID: "e-wtu-bake-gate",
			Arm: ArmTreatment, SwarmID: "swm-wtu", TaskName: fmt.Sprintf("bake-v2-%d", i),
			Accepted: true, Gen1Accepted: true, DurationMs: 1000,
			BucketID: "anthropic_opus", WTUConsumedEst: 0.6, WTUValid: true,
			CreatedAtNs: bakeStart.Add(time.Duration(30+i) * time.Minute).UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	evBakePass, err := st.EvaluateExperiment(ctx, "e-wtu-bake-gate", bakeStart.Add(2*time.Hour))
	if err != nil || evBakePass.Action != ExperimentActionAwaitGraduationApproval || evBakePass.ToState != ExperimentStateAwaitingGraduationApproval {
		t.Fatalf("80%% bake wtu_valid must clear graduation gate: %+v err=%v", evBakePass, err)
	}
}

func TestEvaluateExperiment_FullLifecycleBakeEpochDriftAndAuditLog(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	alwaysTrue := func(int) bool { return true }
	noErr := func(int) int { return 0 }
	jitterCost := func(base float64) func(int) float64 {
		return func(i int) float64 {
			if i%2 == 0 {
				return base - 0.005
			}
			return base + 0.005
		}
	}
	constDur := func(int) int64 { return 1000 }

	// Lifecycle with RequireApprovalForGraduate=true: 50 -> 75 -> bake@100 -> await_graduation_approval.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID:           "e-life",
		FlagKey:      "f-life",
		State:        ExperimentStateRunning,
		TreatmentPct: 50,
		Config: ExperimentConfig{
			RampSteps:                  []int{50, 75, 100},
			CooldownSec:                1800,
			BakeHours:                  6,
			BakeMinTrials:              20,
			MinTrialsPerArm:            20,
			RequireApprovalForGraduate: expBoolPtr(true),
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Seed balanced 50/50 clear cost winner ($0.10 vs $0.07).
	seedUniformTrials(t, st, "e-life", ArmControl, 40, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.10), constDur)
	seedUniformTrials(t, st, "e-life", ArmTreatment, 40, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.07), constDur)

	ev1, err := st.EvaluateExperiment(ctx, "e-life", t0.Add(time.Hour))
	if err != nil || ev1.Action != ExperimentActionRampUp || ev1.ToPct != 75 || ev1.EpochDriftWarning {
		t.Fatalf("step 1 ramp_up: %+v err=%v", ev1, err)
	}
	tr1, exp1, err := st.ApplyEvaluationAction(ctx, ev1, "experimenter", t0.Add(time.Hour))
	if err != nil || tr1 == nil || tr1.ID == 0 || exp1.TreatmentPct != 75 || exp1.State != ExperimentStateRunning {
		t.Fatalf("apply 1: tr=%+v exp=%+v err=%v", tr1, exp1, err)
	}
	// Re-applying the stale eval after 50 -> 75 fails CAS with ErrExperimentStateConflict.
	if dupTr, _, err := st.ApplyEvaluationAction(ctx, ev1, "experimenter", t0.Add(time.Hour)); !errors.Is(err, ErrExperimentStateConflict) || dupTr != nil {
		t.Fatalf("expected ErrExperimentStateConflict on stale duplicate apply, got tr=%+v err=%v", dupTr, err)
	}

	// A 75% stage receives 20 controls and 60 treatments, regardless of the
	// initial 40/40 split. Outcomes from the first stage alone cannot advance it.
	if empty, err := st.EvaluateExperiment(ctx, "e-life", t0.Add(2*time.Hour)); err != nil || empty.Reason != "insufficient_samples" {
		t.Fatalf("empty stage: %+v err=%v", empty, err)
	}
	seedUniformTrials(t, st, "e-life", ArmControl, 20, 40, t0.Add(90*time.Minute).UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.10), constDur)
	seedUniformTrials(t, st, "e-life", ArmTreatment, 60, 40, t0.Add(90*time.Minute).UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.07), constDur)
	bakeStart := t0.Add(2 * time.Hour)
	ev2, err := st.EvaluateExperiment(ctx, "e-life", bakeStart)
	if err != nil || ev2.Action != ExperimentActionStartBake || ev2.ToState != ExperimentStateBaking || ev2.ToPct != 100 {
		t.Fatalf("step 2 start_bake: %+v err=%v", ev2, err)
	}
	if ev2.SRM.Source != "trials" || ev2.SRM.ControlN != 20 || ev2.SRM.TreatmentN != 60 || ev2.Stats.TotalTrials != 160 {
		t.Fatalf("stage counts %+v, lifetime total %d", ev2.SRM, ev2.Stats.TotalTrials)
	}
	tr2, exp2, err := st.ApplyEvaluationAction(ctx, ev2, "experimenter", bakeStart)
	if err != nil || tr2 == nil || exp2.State != ExperimentStateBaking || exp2.BakeStartedAtNs != bakeStart.UnixNano() {
		t.Fatalf("apply 2 bake: tr=%+v exp=%+v err=%v", tr2, exp2, err)
	}

	// During baking, SRM is skipped at 100%; holds while elapsed < 6h or trials < 20.
	evBakeEarly, err := st.EvaluateExperiment(ctx, "e-life", bakeStart.Add(3*time.Hour))
	if err != nil || evBakeEarly.Action != ExperimentActionHold || evBakeEarly.SRM.Checked || !strings.HasPrefix(evBakeEarly.Reason, "baking_in_progress") {
		t.Fatalf("bake early hold: %+v err=%v", evBakeEarly, err)
	}
	if holdTr, _, err := st.ApplyEvaluationAction(ctx, evBakeEarly, "experimenter", bakeStart.Add(3*time.Hour)); err != nil || holdTr != nil {
		t.Fatalf("hold apply must not emit transition: tr=%+v err=%v", holdTr, err)
	}

	// Elapsed >= 6h but only 5 bake trials -> still holds.
	seedUniformTrials(t, st, "e-life", ArmTreatment, 5, 200, bakeStart.Add(time.Hour).UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.07), constDur)
	evBakeFew, err := st.EvaluateExperiment(ctx, "e-life", bakeStart.Add(7*time.Hour))
	if err != nil || evBakeFew.Action != ExperimentActionHold || evBakeFew.BakeStats.Treatment.N != 5 {
		t.Fatalf("bake few trials hold: %+v err=%v", evBakeFew, err)
	}

	// Add 15 more bake trials (total 20) -> await_graduation_approval.
	seedUniformTrials(t, st, "e-life", ArmTreatment, 15, 205, bakeStart.Add(2*time.Hour).UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.07), constDur)
	ev3, err := st.EvaluateExperiment(ctx, "e-life", bakeStart.Add(7*time.Hour))
	if err != nil || ev3.Action != ExperimentActionAwaitGraduationApproval || ev3.ToState != ExperimentStateAwaitingGraduationApproval || ev3.ToPct != 100 {
		t.Fatalf("step 3 await_approval: %+v err=%v", ev3, err)
	}
	tr3, exp3, err := st.ApplyEvaluationAction(ctx, ev3, "experimenter", bakeStart.Add(7*time.Hour))
	if err != nil || tr3 == nil || exp3.State != ExperimentStateAwaitingGraduationApproval {
		t.Fatalf("apply 3 await_approval: tr=%+v exp=%+v err=%v", tr3, exp3, err)
	}
	// Evaluate again while awaiting approval -> ApplyEvaluationAction writes no duplicate transition.
	ev3Again, err := st.EvaluateExperiment(ctx, "e-life", bakeStart.Add(8*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if dupTr, _, err := st.ApplyEvaluationAction(ctx, ev3Again, "experimenter", bakeStart.Add(8*time.Hour)); err != nil || dupTr != nil {
		t.Fatalf("repeated awaiting_approval apply must be no-op: tr=%+v err=%v", dupTr, err)
	}

	// Verify 3 audit transitions with valid evaluation_json, newest first.
	trans, err := st.ListExperimentTransitions(ctx, "e-life", 0)
	if err != nil || len(trans) != 3 {
		t.Fatalf("transitions len=%d err=%v", len(trans), err)
	}
	if trans[0].Action != ExperimentActionAwaitGraduationApproval || trans[1].Action != ExperimentActionStartBake || trans[2].Action != ExperimentActionRampUp {
		t.Fatalf("unexpected transition order: %+v", trans)
	}
	var decodedEval ExperimentEvaluation
	if err := json.Unmarshal([]byte(trans[0].EvaluationJSON), &decodedEval); err != nil || decodedEval.ExperimentID != "e-life" {
		t.Fatalf("invalid transition evaluation_json: %v %s", err, trans[0].EvaluationJSON)
	}

	// Auto-graduate when RequireApprovalForGraduate=false.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-auto", FlagKey: "f-auto", State: ExperimentStateBaking, TreatmentPct: 100,
		BakeStartedAtNs: t0.UnixNano(),
		Config:          ExperimentConfig{BakeHours: 1, BakeMinTrials: 2, RequireApprovalForGraduate: expBoolPtr(false)},
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-auto", ArmTreatment, 2, 0, t0.Add(time.Minute).UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.1), constDur)
	evAuto, err := st.EvaluateExperiment(ctx, "e-auto", t0.Add(2*time.Hour))
	if err != nil || evAuto.Action != ExperimentActionGraduate || evAuto.ToState != ExperimentStateGraduated {
		t.Fatalf("auto-graduate: %+v err=%v", evAuto, err)
	}
	if _, expAuto, err := st.ApplyEvaluationAction(ctx, evAuto, "experimenter", t0.Add(2*time.Hour)); err != nil || expAuto.State != ExperimentStateGraduated {
		t.Fatalf("apply auto-graduate: exp=%+v err=%v", expAuto, err)
	}

	// Bake hard guardrail regression against historical pre-bake control kills immediately.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e-bake-kill", FlagKey: "f-bk", State: ExperimentStateBaking, TreatmentPct: 100,
		BakeStartedAtNs: t0.Add(time.Hour).UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, "e-bake-kill", ArmControl, 20, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.1), constDur)
	// 200 clean pre-bake treatment trials dilute all-time error rate below 8% (10/210 = 4.7%).
	seedUniformTrials(t, st, "e-bake-kill", ArmTreatment, 200, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.08), constDur)
	// 10 failing bake trials (100% error rate) trigger bake hard guardrail kill!
	seedUniformTrials(t, st, "e-bake-kill", ArmTreatment, 10, 200, t0.Add(2*time.Hour).UnixNano(), 1, alwaysTrue, alwaysTrue, func(int) int { return 1 }, jitterCost(0.08), constDur)
	evBK, err := st.EvaluateExperiment(ctx, "e-bake-kill", t0.Add(3*time.Hour))
	if err != nil || evBK.Action != ExperimentActionKill || !strings.HasPrefix(evBK.Reason, "bake_") {
		t.Fatalf("bake hard guardrail kill: %+v err=%v", evBK, err)
	}

	// Epoch drift warning triggers after BumpRuntimeEpoch.
	if _, err := st.BumpRuntimeEpoch(ctx, RuntimeEpoch{Reason: "release-2", Actor: "ops"}); err != nil {
		t.Fatal(err)
	}
	evDrift, err := st.EvaluateExperiment(ctx, "e-life", bakeStart.Add(9*time.Hour))
	if err != nil || !evDrift.EpochDriftWarning || evDrift.CurrentEpoch != 2 || evDrift.ExperimentEpoch != 1 {
		t.Fatalf("expected epoch drift warning: %+v err=%v", evDrift, err)
	}

	// EvaluateAllExperiments returns only active states (e-life is awaiting_graduation_approval, e-bake-kill is baking; e-auto is graduated).
	all, err := st.EvaluateAllExperiments(ctx, bakeStart.Add(9*time.Hour))
	if err != nil || len(all) != 2 || all[0].ExperimentID != "e-bake-kill" || all[1].ExperimentID != "e-life" {
		t.Fatalf("EvaluateAllExperiments: %+v err=%v", all, err)
	}

	// Direct RecordExperimentTransition + limit.
	manual, err := st.RecordExperimentTransition(ctx, ExperimentTransition{
		ExperimentID: "e-life", Action: "manual_pause", FromState: ExperimentStateAwaitingGraduationApproval, ToState: ExperimentStatePaused, FromPct: 100, ToPct: 100, Reason: "check",
		CreatedAtNs: bakeStart.Add(10 * time.Hour).UnixNano(),
	})
	if err != nil || manual.ID == 0 || manual.Actor != "experimenter" || manual.RuntimeEpoch != 2 {
		t.Fatalf("RecordExperimentTransition: %+v err=%v", manual, err)
	}
	limited, err := st.ListExperimentTransitions(ctx, "e-life", 1)
	if err != nil || len(limited) != 1 || limited[0].ID != manual.ID {
		t.Fatalf("ListExperimentTransitions limit=1: %+v err=%v", limited, err)
	}
}

func TestApplyEvaluationAction_TOCTOUAndConcurrency(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.Close()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	alwaysTrue := func(int) bool { return true }
	noErr := func(int) int { return 0 }
	jitterCost := func(base float64) func(int) float64 {
		return func(i int) float64 {
			if i%2 == 0 {
				return base - 0.005
			}
			return base + 0.005
		}
	}
	constDur := func(int) int64 { return 1000 }

	seedWinner := func(id string) ExperimentEvaluation {
		t.Helper()
		if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
			ID: id, FlagKey: "f-" + id, State: ExperimentStateRunning, TreatmentPct: 50,
			Config: ExperimentConfig{RampSteps: []int{50, 75, 100}, MinTrialsPerArm: 20},
		}); err != nil {
			t.Fatal(err)
		}
		seedUniformTrials(t, st, id, ArmControl, 40, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.10), constDur)
		seedUniformTrials(t, st, id, ArmTreatment, 40, 0, t0.UnixNano(), 1, alwaysTrue, alwaysTrue, noErr, jitterCost(0.07), constDur)
		ev, err := st.EvaluateExperiment(ctx, id, t0.Add(time.Hour))
		if err != nil || ev.Action != ExperimentActionRampUp || ev.ToPct != 75 || ev.ObservedUpdatedAtNs == 0 {
			t.Fatalf("seedWinner(%s): ev=%+v err=%v", id, ev, err)
		}
		return ev
	}

	// 1. Stale ramp_up must never resurrect killed, paused, rolled_back, graduated, or draft experiments.
	for _, targetState := range []ExperimentState{
		ExperimentStateKilled,
		ExperimentStatePaused,
		ExperimentStateRolledBack,
		ExperimentStateGraduated,
		ExperimentStateDraft,
	} {
		id := "stale-" + targetState
		ev := seedWinner(id)
		if _, err := st.SetExperimentState(ctx, id, targetState); err != nil {
			t.Fatal(err)
		}
		if tr, exp, err := st.ApplyEvaluationAction(ctx, ev, "experimenter", t0.Add(time.Hour)); !errors.Is(err, ErrExperimentStateConflict) || tr != nil || exp != nil {
			t.Fatalf("%s: expected ErrExperimentStateConflict, got tr=%+v exp=%+v err=%v", targetState, tr, exp, err)
		}
		got, err := st.GetExperiment(ctx, id)
		if err != nil || got.State != targetState || got.TreatmentPct != 50 {
			t.Fatalf("%s: experiment mutated to %+v err=%v", targetState, got, err)
		}
		trans, err := st.ListExperimentTransitions(ctx, id, 0)
		if err != nil || len(trans) != 0 {
			t.Fatalf("%s: expected 0 transitions, got %d err=%v", targetState, len(trans), err)
		}
	}

	// 2. Stale kill after graduation fails closed without overwriting graduated state.
	evKill := seedWinner("stale-kill-grad")
	evKill.Action = ExperimentActionKill
	evKill.ToState = ExperimentStateKilled
	evKill.ToPct = 0
	if _, err := st.SetExperimentState(ctx, "stale-kill-grad", ExperimentStateGraduated); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.ApplyEvaluationAction(ctx, evKill, "experimenter", t0.Add(time.Hour)); !errors.Is(err, ErrExperimentStateConflict) {
		t.Fatalf("stale kill after graduate: got err=%v, want ErrExperimentStateConflict", err)
	}

	// 3. Concurrent percentage change rejects stale evaluation.
	evPct := seedWinner("stale-pct")
	if _, err := st.SetExperimentPercentage(ctx, "stale-pct", 25, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.ApplyEvaluationAction(ctx, evPct, "experimenter", t0.Add(time.Hour)); !errors.Is(err, ErrExperimentStateConflict) {
		t.Fatalf("stale pct: got err=%v, want ErrExperimentStateConflict", err)
	}

	// 4. ABA (running@50 -> paused@50 -> running@50) and config edit rejected via ObservedUpdatedAtNs.
	evABA := seedWinner("stale-aba")
	if _, err := st.SetExperimentState(ctx, "stale-aba", ExperimentStatePaused); err != nil {
		t.Fatal(err)
	}
	if _, err := st.SetExperimentState(ctx, "stale-aba", ExperimentStateRunning); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.ApplyEvaluationAction(ctx, evABA, "experimenter", t0.Add(time.Hour)); !errors.Is(err, ErrExperimentStateConflict) {
		t.Fatalf("stale ABA: got err=%v, want ErrExperimentStateConflict", err)
	}
	evCfg := seedWinner("stale-cfg")
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "stale-cfg", FlagKey: "f-stale-cfg", State: ExperimentStateRunning, TreatmentPct: 50,
		Config: ExperimentConfig{RampSteps: []int{50, 75, 100}, MinTrialsPerArm: 20, RequireApprovalForGraduate: expBoolPtr(false)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.ApplyEvaluationAction(ctx, evCfg, "experimenter", t0.Add(time.Hour)); !errors.Is(err, ErrExperimentStateConflict) {
		t.Fatalf("stale config edit: got err=%v, want ErrExperimentStateConflict", err)
	}

	// 5. Fabricated eval targeting a killed experiment and missing FromState are rejected.
	if _, _, err := st.ApplyEvaluationAction(ctx, ExperimentEvaluation{
		ExperimentID: "stale-killed", Action: ExperimentActionRampUp,
		FromState: ExperimentStateKilled, ToState: ExperimentStateRunning, FromPct: 50, ToPct: 75,
	}, "experimenter", t0); !errors.Is(err, ErrExperimentStateConflict) {
		t.Fatalf("fabricated resurrection: got err=%v, want ErrExperimentStateConflict", err)
	}
	if _, _, err := st.ApplyEvaluationAction(ctx, ExperimentEvaluation{
		ExperimentID: "stale-aba", Action: ExperimentActionRampUp,
		ToState: ExperimentStateRunning, FromPct: 50, ToPct: 75,
	}, "experimenter", t0); !errors.Is(err, ErrInvalidExperiment) {
		t.Fatalf("missing from_state: got err=%v, want ErrInvalidExperiment", err)
	}

	// 6. Hold eval after concurrent kill remains a safe no-op returning the killed experiment.
	evHold := seedWinner("hold-after-kill")
	evHold.Action = ExperimentActionHold
	evHold.ToState = evHold.FromState
	evHold.ToPct = evHold.FromPct
	if _, err := st.SetExperimentState(ctx, "hold-after-kill", ExperimentStateKilled); err != nil {
		t.Fatal(err)
	}
	if tr, exp, err := st.ApplyEvaluationAction(ctx, evHold, "experimenter", t0); err != nil || tr != nil || exp == nil || exp.State != ExperimentStateKilled {
		t.Fatalf("hold after kill: tr=%+v exp=%+v err=%v", tr, exp, err)
	}

	// 7. 12-goroutine race applying the same evaluation yields exactly 1 success and 11 conflicts.
	evRace := seedWinner("apply-race")
	var wins, conflicts atomic.Int32
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i := range 12 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-gate
			tr, _, err := st.ApplyEvaluationAction(ctx, evRace, fmt.Sprintf("eval-%d", idx), t0.Add(time.Hour))
			switch {
			case err == nil && tr != nil:
				wins.Add(1)
			case errors.Is(err, ErrExperimentStateConflict) && tr == nil:
				conflicts.Add(1)
			default:
				t.Errorf("goroutine %d unexpected tr=%+v err=%v", idx, tr, err)
			}
		}(i)
	}
	close(gate)
	wg.Wait()
	if wins.Load() != 1 || conflicts.Load() != 11 {
		t.Fatalf("concurrent apply: wins=%d conflicts=%d, want 1/11", wins.Load(), conflicts.Load())
	}
	trans, err := st.ListExperimentTransitions(ctx, "apply-race", 0)
	if err != nil || len(trans) != 1 {
		t.Fatalf("concurrent apply transitions=%d err=%v, want 1", len(trans), err)
	}

	// 8. Cross-Store race between ApplyEvaluationAction and SetExperimentState(killed) never ends running.
	st2, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("OpenStore second handle: %v", err)
	}
	defer st2.Close()
	for i := range 8 {
		id := fmt.Sprintf("cross-kill-%d", i)
		ev := seedWinner(id)
		var cwg sync.WaitGroup
		start := make(chan struct{})
		cwg.Add(2)
		go func() {
			defer cwg.Done()
			<-start
			_, _, aErr := st.ApplyEvaluationAction(ctx, ev, "experimenter", t0.Add(time.Hour))
			if aErr != nil && !errors.Is(aErr, ErrExperimentStateConflict) {
				t.Errorf("%s apply unexpected err: %v", id, aErr)
			}
		}()
		go func() {
			defer cwg.Done()
			<-start
			if _, kErr := st2.SetExperimentState(ctx, id, ExperimentStateKilled); kErr != nil {
				t.Errorf("%s kill unexpected err: %v", id, kErr)
			}
		}()
		close(start)
		cwg.Wait()
		got, err := st.GetExperiment(ctx, id)
		if err != nil || got.State != ExperimentStateKilled {
			t.Fatalf("%s: expected final state killed, got %+v err=%v", id, got, err)
		}
	}
}

func TestExperimentStageSRMUsesFirstAssignments(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	exp, err := st.UpsertExperiment(ctx, ExperimentSpec{ID: "staged", FlagKey: "staged.flag", State: ExperimentStateRunning, TreatmentPct: 50})
	if err != nil {
		t.Fatal(err)
	}
	enroll := func(batch string, controls, treatments int) {
		t.Helper()
		for i := 0; controls+treatments > 0 && i < 5000; i++ {
			unit := fmt.Sprintf("swarm:%s-%d", batch, i)
			arm, _, _, _ := AssignExperimentForSpec(*exp, unit)
			if arm == ArmControl && controls == 0 || arm == ArmTreatment && treatments == 0 {
				continue
			}
			r, err := st.EvalExperiment(ctx, exp.FlagKey, unit)
			if err != nil || r.Arm != arm || r.StageAtNs != exp.LastTransitionAtNs || r.TreatmentPct != exp.TreatmentPct {
				t.Fatalf("enroll %q: %+v, err=%v", unit, r, err)
			}
			if arm == ArmControl {
				controls--
			} else {
				treatments--
			}
		}
		if controls+treatments != 0 {
			t.Fatal("could not select enough units")
		}
	}
	enroll("first", 40, 40)
	exp, err = st.SetExperimentPercentage(ctx, exp.ID, 75, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := st.EvalExperiment(ctx, exp.FlagKey, "swarm:first-0")
	if err != nil || !r.Sticky || r.TreatmentPct != 50 || r.StageAtNs != 0 {
		t.Fatalf("a retried unit moved stages: %+v, err=%v", r, err)
	}
	// Only an old unit has finished. The new assignments are still in flight.
	if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
		ExperimentID: exp.ID, Arm: r.Arm, SwarmID: "swarm", TaskName: "first-0",
		StageAtNs: r.StageAtNs, TreatmentPct: r.TreatmentPct,
	}); err != nil {
		t.Fatal(err)
	}
	enroll("second", 20, 60)
	now := time.Now().Add(time.Hour)
	ev, err := st.EvaluateExperiment(ctx, exp.ID, now)
	if err != nil || ev.SRM.Source != "assignments" || ev.SRM.StageAtNs != exp.LastTransitionAtNs ||
		ev.SRM.ControlN != 20 || ev.SRM.TreatmentN != 60 || ev.SRM.Detected || ev.Stats.TotalTrials != 1 {
		t.Fatalf("balanced assignment stage: %+v, err=%v", ev, err)
	}
	enroll("skew", 80, 0)
	ev, err = st.EvaluateExperiment(ctx, exp.ID, now)
	if err != nil || !ev.SRM.Detected || ev.Reason != "srm_detected" {
		t.Fatalf("skewed assignment stage: %+v, err=%v", ev, err)
	}
}

func TestExperimentStageSRMLegacyAssignments(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	if _, err := st.writeDB.ExecContext(ctx, `
		CREATE TABLE jev_experiment_assignments(
			experiment_id TEXT, unit_key TEXT, flag_key TEXT, layer TEXT,
			arm TEXT, bucket INTEGER, runtime_epoch INTEGER, assigned_at_ns INTEGER,
			PRIMARY KEY (experiment_id,unit_key));
		INSERT INTO jev_experiment_assignments VALUES
			('old','early','flag','default','control',1,1,50),
			('old','late','flag','default','treatment',2,1,150)`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "old", FlagKey: "flag", State: ExperimentStateRunning, TreatmentPct: 50, LastTransitionAtNs: 100,
	}); err != nil {
		t.Fatal(err)
	}
	ev, err := st.EvaluateExperiment(ctx, "old", time.Now())
	if err != nil || ev.SRM.ControlN != 0 || ev.SRM.TreatmentN != 1 || ev.SRM.Source != "assignments" {
		t.Fatalf("legacy assignment timestamps: %+v, err=%v", ev.SRM, err)
	}
}

func TestExperimentStageCompletionIsDescriptive(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "completion", FlagKey: "flag", State: ExperimentStateRunning, TreatmentPct: 50, LastTransitionAtNs: 100,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.writeDB.ExecContext(ctx, `
		INSERT INTO jev_experiment_assignments
			(experiment_id, unit_key, flag_key, layer, arm, bucket, runtime_epoch, assigned_at_ns, stage_at_ns, treatment_pct)
		VALUES
			('completion','old-c','flag','default','control',1,1,10,0,25),
			('completion','old-t','flag','default','treatment',2,1,10,0,25),
			('completion','c1','flag','default','control',1,1,110,100,50),
			('completion','s:c2','flag','default','control',1,1,110,100,50),
			('completion','t1','flag','default','treatment',2,1,110,100,50),
			('completion','t2','flag','default','treatment',2,1,110,100,50)`); err != nil {
		t.Fatal(err)
	}
	evaluate := func() ExperimentEvaluation {
		t.Helper()
		ev, err := st.EvaluateExperiment(ctx, "completion", time.Unix(0, 200))
		if err != nil || ev.Completion == nil {
			t.Fatalf("evaluate: %+v %v", ev, err)
		}
		return ev
	}
	before := evaluate()
	record := func(id, unit, arm string, completed int64) {
		t.Helper()
		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID: id, UnitKey: unit, ExperimentID: "completion", Arm: arm, SwarmID: "s", TaskName: "c2",
			Accepted: true, Gen1Accepted: true, CompletedAtNs: completed,
		}); err != nil {
			t.Fatal(err)
		}
	}
	record("old", "old-c", ArmControl, 90)
	record("old-retry", "old-c", ArmControl, 130)
	record("late", "old-t", ArmTreatment, 140)
	record("late-retry", "old-t", ArmTreatment, 150)
	record("current", "c1", ArmControl, 130)
	record("current-retry", "c1", ArmControl, 150)
	record("future", "s:c2", ArmControl, 220)
	record("wrong-arm", "s:c2", ArmTreatment, 160)
	record("new-1", "t1", ArmTreatment, 140)
	record("new-2", "t2", ArmTreatment, 160)
	ev := evaluate()
	c := ev.Completion
	if c.Control.Assigned != 2 || c.Control.Completed != 1 || c.Control.Late != 0 ||
		c.Treatment.Assigned != 2 || c.Treatment.Completed != 2 || c.Treatment.Late != 1 ||
		c.Control.Rate == nil || *c.Control.Rate != 0.5 || c.Treatment.Rate == nil || *c.Treatment.Rate != 1 ||
		c.RateDelta == nil || *c.RateDelta != 0.5 || c.UnlinkedTrials != 0 {
		t.Fatalf("completion %+v", c)
	}
	if ev.SRM != before.SRM || ev.Action != before.Action || ev.Reason != before.Reason {
		t.Fatalf("completion affected decision: %+v -> %+v", before, ev)
	}
	// A plausible legacy trial ID and swarm/task pair are not evidence of a link.
	record("completion:s:c2", "", ArmControl, 170)
	c = evaluate().Completion
	if c.Control.Completed != 1 || c.UnlinkedTrials != 1 || c.RateDelta != nil || c.Control.Rate != nil {
		t.Fatalf("inferred a completion from an unkeyed row: %+v", c)
	}
}

func TestEvaluateExperiment_GapBlocksPromotionAndBoundedNoWinExpiryInconclusive(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	now := time.Now().UTC()

	// 1. Open telemetry gap blocks primary_win promotion; resolving gap unblocks it.
	expWin, _, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID:            "exp-gap-block",
		FlagKey:       "ada.gap_block",
		Layer:         "gap",
		LayerMode:     LayerModeOrthogonal,
		TreatmentPct:  50,
		State:         ExperimentStateRunning,
		PrimaryMetric: "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm: 10,
			RampSteps:       []int{10, 25, 50, 75, 100},
			MSPRTTau:        0.05,
		},
	}, ExperimentManagementPolicy{
		ManagedBy:         ExperimentManagedByTatrix,
		Creator:           "tatrix-supervisor",
		PolicyRev:         "rev-gap-1",
		AllowedSourceKind: CompletionSourceProduct,
	})
	if err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, expWin.ID, ArmControl, 20, 0, now.UnixNano()-1000, 1,
		func(i int) bool { return i < 6 }, func(i int) bool { return i < 6 },
		func(int) int { return 0 }, func(int) float64 { return 0.10 }, func(int) int64 { return 100 })
	seedUniformTrials(t, st, expWin.ID, ArmTreatment, 20, 0, now.UnixNano()-1000, 1,
		func(int) bool { return true }, func(int) bool { return true },
		func(int) int { return 0 }, func(int) float64 { return 0.10 }, func(int) int64 { return 100 })

	if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
		GapID:        "gap:open:1",
		JobID:        "job:1",
		ExperimentID: expWin.ID,
		Stage:        GapStageTrialWrite,
		LastError:    "partial write",
	}); err != nil {
		t.Fatal(err)
	}
	blockedEval, err := st.EvaluateExperiment(ctx, expWin.ID, now)
	if err != nil {
		t.Fatal(err)
	}
	if blockedEval.Action != ExperimentActionHold || blockedEval.Reason != "incomplete_telemetry_gap" || blockedEval.OpenGaps != 1 {
		t.Fatalf("expected promotion hold on open gap, got %+v", blockedEval)
	}
	if err := st.ResolveExperimentGap(ctx, "gap:open:1", now); err != nil {
		t.Fatal(err)
	}
	unblockedEval, err := st.EvaluateExperiment(ctx, expWin.ID, now)
	if err != nil {
		t.Fatal(err)
	}
	if unblockedEval.Action != ExperimentActionRampUp || unblockedEval.ToPct != 75 {
		t.Fatalf("expected ramp_up to 75%% after resolving gap, got %+v", unblockedEval)
	}

	// 2. Bounded no-win expiry: sample, cost, and duration ceilings return to control as inconclusive (never killed/harm).
	cases := []struct {
		name       string
		policy     ExperimentManagementPolicy
		evalTime   time.Time
		costPerTr  float64
		wantReason string
	}{
		{
			name:       "max_trials",
			policy:     ExperimentManagementPolicy{MaxTrials: 20},
			evalTime:   now,
			costPerTr:  0.01,
			wantReason: "max_trials_exceeded",
		},
		{
			name:       "max_cost_usd",
			policy:     ExperimentManagementPolicy{MaxCostUSD: 0.50},
			evalTime:   now,
			costPerTr:  0.05,
			wantReason: "max_cost_exceeded",
		},
		{
			name:       "max_duration_sec",
			policy:     ExperimentManagementPolicy{MaxDurationSec: 60},
			evalTime:   now.Add(120 * time.Second),
			costPerTr:  0.01,
			wantReason: "max_duration_exceeded",
		},
	}
	for i, tc := range cases {
		id := fmt.Sprintf("exp-nowin-%d", i)
		spec := ExperimentSpec{
			ID:           id,
			FlagKey:      "flag.nowin." + tc.name,
			Layer:        "nowin-" + tc.name,
			LayerMode:    LayerModeOrthogonal,
			TreatmentPct: 25,
			State:        ExperimentStateRunning,
			CreatedAtNs:  now.UnixNano(),
			Config: ExperimentConfig{
				MinTrialsPerArm: 100, // won't promote cleanly
			},
		}
		if _, _, err := st.UpsertManagedExperiment(ctx, spec, tc.policy); err != nil {
			t.Fatalf("%s upsert: %v", tc.name, err)
		}
		seedUniformTrials(t, st, id, ArmControl, 10, 0, now.UnixNano()-100, 1,
			func(int) bool { return true }, func(int) bool { return true },
			func(int) int { return 0 }, func(int) float64 { return tc.costPerTr }, func(int) int64 { return 100 })
		seedUniformTrials(t, st, id, ArmTreatment, 10, 0, now.UnixNano()-100, 1,
			func(int) bool { return true }, func(int) bool { return true },
			func(int) int { return 0 }, func(int) float64 { return tc.costPerTr }, func(int) int64 { return 100 })

		ev, err := st.EvaluateExperiment(ctx, id, tc.evalTime)
		if err != nil {
			t.Fatalf("%s eval: %v", tc.name, err)
		}
		if ev.Action != ExperimentActionRollBack || ev.ToState != ExperimentStateRolledBack || ev.ToPct != 0 ||
			ev.OutcomeClassification != ExperimentOutcomeInconclusive || ev.ExpiryReason != tc.wantReason {
			t.Fatalf("%s unexpected expiry eval: %+v", tc.name, ev)
		}
		tr, savedSpec, err := st.ApplyEvaluationAction(ctx, ev, "eval-engine", tc.evalTime)
		if err != nil || tr == nil || savedSpec.State != ExperimentStateRolledBack || savedSpec.TreatmentPct != 0 {
			t.Fatalf("%s apply failed: tr=%+v spec=%+v err=%v", tc.name, tr, savedSpec, err)
		}
		pol, err := st.GetExperimentPolicy(ctx, id)
		if err != nil || pol == nil || pol.OutcomeClassification != ExperimentOutcomeInconclusive || pol.ExpiryReason != tc.wantReason {
			t.Fatalf("%s policy mismatch: %+v err=%v", tc.name, pol, err)
		}
	}
}

func TestEvaluateScopedExperiments_SourceIsolationAndManagedAutoGraduate(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	now := time.Now().UTC()
	bakeStart := now.Add(-2 * time.Hour).UnixNano()

	// 1. Tatrix-managed baking experiment (require_approval_for_graduate=false) +
	//    Unrelated Nectere baking experiment (global default require_approval_for_graduate=true).
	tatrixExp, _, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID:              "exp-tatrix-grad",
		FlagKey:         "ada.tatrix.grad",
		Layer:           "tatrix-grad",
		LayerMode:       LayerModeOrthogonal,
		TreatmentPct:    100,
		State:           ExperimentStateBaking,
		BakeStartedAtNs: bakeStart,
		PrimaryMetric:   "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm: 5,
			BakeHours:       1,
			BakeMinTrials:   5,
		},
	}, ExperimentManagementPolicy{
		ManagedBy:         ExperimentManagedByTatrix,
		Creator:           "tatrix",
		PolicyRev:         "rev-4a",
		AllowedSourceKind: CompletionSourceProduct,
	})
	if err != nil {
		t.Fatal(err)
	}
	unrelatedExp, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID:              "exp-unrelated-bake",
		FlagKey:         "nectere.unrelated.bake",
		Layer:           "unrelated-bake",
		LayerMode:       LayerModeOrthogonal,
		TreatmentPct:    100,
		State:           ExperimentStateBaking,
		BakeStartedAtNs: bakeStart,
		PrimaryMetric:   "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm: 5,
			BakeHours:       1,
			BakeMinTrials:   5,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{tatrixExp.ID, unrelatedExp.ID} {
		seedUniformTrials(t, st, id, ArmControl, 6, 0, bakeStart+1000, 1,
			func(i int) bool { return i < 4 }, func(i int) bool { return i < 4 },
			func(int) int { return 0 }, func(int) float64 { return 0.1 }, func(int) int64 { return 100 })
		seedUniformTrials(t, st, id, ArmTreatment, 8, 0, bakeStart+1000, 1,
			func(int) bool { return true }, func(int) bool { return true },
			func(int) int { return 0 }, func(int) float64 { return 0.1 }, func(int) int64 { return 100 })
	}

	// Coding source_kind must NOT trigger product-isolated Tatrix experiment.
	skipped, err := st.EvaluateScopedExperiments(ctx, []string{tatrixExp.ID}, CompletionSourceCoding, "feed-hook", now)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped) != 0 {
		t.Fatalf("coding completion triggered product-isolated experiment: %+v", skipped)
	}

	// Product source_kind evaluates ONLY scoped tatrixExp -> graduates automatically, leaving unrelatedExp untouched.
	trs, err := st.EvaluateScopedExperiments(ctx, []string{tatrixExp.ID}, CompletionSourceProduct, "tatrix-auto", now)
	if err != nil {
		t.Fatal(err)
	}
	if len(trs) != 1 || trs[0].ToState != ExperimentStateGraduated || trs[0].Action != ExperimentActionGraduate {
		t.Fatalf("expected auto-graduate for tatrix, got %+v", trs)
	}
	afterUnrelated, err := st.GetExperiment(ctx, unrelatedExp.ID)
	if err != nil || afterUnrelated.State != ExperimentStateBaking {
		t.Fatalf("unrelated experiment should stay un-evaluated by scoped call, got %+v err=%v", afterUnrelated, err)
	}
	pol, err := st.GetExperimentPolicy(ctx, tatrixExp.ID)
	if err != nil || pol == nil || pol.RolloutStage != ExperimentStageBakeGraduation || pol.RolloutStages[ExperimentStageBakeGraduation].Status != "confirmed" {
		t.Fatalf("expected bake_graduation stage confirmed, got %+v err=%v", pol, err)
	}

	// Now explicitly evaluate unrelatedExp: global default require_approval_for_graduate=true puts it in awaiting_graduation_approval.
	unrelTrs, err := st.EvaluateScopedExperiments(ctx, []string{unrelatedExp.ID}, CompletionSourceCoding, "experimenter", now)
	if err != nil {
		t.Fatal(err)
	}
	if len(unrelTrs) != 1 || unrelTrs[0].ToState != ExperimentStateAwaitingGraduationApproval || unrelTrs[0].Action != ExperimentActionAwaitGraduationApproval {
		t.Fatalf("unrelated experiment must await human approval, got %+v", unrelTrs)
	}
}

func TestEvaluateExperiment_OpenTelemetryGapHoldsPromotionAndPreventsPrematureExpiry(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	now := time.Now().UTC()

	exp, _, err := st.UpsertManagedExperiment(ctx, ExperimentSpec{
		ID:            "exp-gap-hold",
		FlagKey:       "ada.gap.hold",
		Layer:         "gap-hold",
		LayerMode:     LayerModeOrthogonal,
		TreatmentPct:  50,
		State:         ExperimentStateRunning,
		PrimaryMetric: "accept_rate",
		Config: ExperimentConfig{
			MinTrialsPerArm: 20,
			RampSteps:       []int{10, 25, 50, 75, 100},
		},
	}, ExperimentManagementPolicy{
		ManagedBy: ExperimentManagedByTatrix,
		Creator:   "tatrix",
		PolicyRev: "rev-gap",
		MaxTrials: 60, // ceiling reached, but open gap must hold rather than promote OR prematurely expire
	})
	if err != nil {
		t.Fatal(err)
	}
	seedUniformTrials(t, st, exp.ID, ArmControl, 30, 0, now.UnixNano()-100, 1,
		func(i int) bool { return i < 12 }, func(i int) bool { return i < 12 },
		func(int) int { return 0 }, func(int) float64 { return 0.1 }, func(int) int64 { return 100 })
	seedUniformTrials(t, st, exp.ID, ArmTreatment, 30, 0, now.UnixNano()-100, 1,
		func(int) bool { return true }, func(int) bool { return true },
		func(int) int { return 0 }, func(int) float64 { return 0.1 }, func(int) int64 { return 100 })

	gapID := "gap:swm:t1:g1:exp-gap-hold"
	if err := st.RecordExperimentGap(ctx, ExperimentFeedGap{
		GapID: gapID, JobID: "swm:t1", ExperimentID: exp.ID,
		Stage: GapStageTrialWrite, TerminalGen: 1, LastError: "busy",
	}); err != nil {
		t.Fatal(err)
	}
	ev, err := st.EvaluateExperiment(ctx, exp.ID, now)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Action != ExperimentActionHold || ev.Reason != "incomplete_telemetry_gap" || ev.OpenGaps != 1 {
		t.Fatalf("expected hold on incomplete_telemetry_gap without premature expiry, got %+v", ev)
	}
	// Once gap resolves, the winning experiment advances to the next rung cleanly.
	if err := st.ResolveExperimentGap(ctx, gapID, now); err != nil {
		t.Fatal(err)
	}
	evAfter, err := st.EvaluateExperiment(ctx, exp.ID, now)
	if err != nil {
		t.Fatal(err)
	}
	if evAfter.Action != ExperimentActionRampUp || evAfter.ToPct != 75 || evAfter.OpenGaps != 0 {
		t.Fatalf("expected ramp_up to 75%% after gap resolved, got %+v", evAfter)
	}
}
