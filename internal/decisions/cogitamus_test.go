package decisions

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestCogitamusExperimentPercentage(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	now := time.Now().UTC()
	exp := ExperimentSpec{ID: "cogitamus", FlagKey: "cg", State: ExperimentStateRunning, TreatmentPct: 50}
	if _, err := st.UpsertExperiment(ctx, exp); err != nil {
		t.Fatal(err)
	}
	accepted := func(int) bool { return true }
	noErr := func(int) int { return 0 }
	unitCost := func(i int) float64 { return 1 + float64(i%2)/100 }
	halfCost := func(i int) float64 { return unitCost(i) / 2 }
	baseNs := now.Add(-time.Minute).UnixNano()
	seedUniformTrials(t, st, exp.ID, ArmControl, 100, 0, baseNs, 1, accepted, accepted, noErr, unitCost, func(int) int64 { return 1000 })
	seedUniformTrials(t, st, exp.ID, ArmTreatment, 100, 0, baseNs, 1, accepted, func(i int) bool { return i >= 3 }, noErr, halfCost, func(int) int64 { return 1150 })
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "")
	baseline, err := st.EvaluateExperiment(ctx, exp.ID, now)
	if err != nil || baseline.Action != ExperimentActionRampUp || baseline.ToPct != 75 {
		t.Fatalf("baseline %+v, %v", baseline, err)
	}
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "shadow")
	shadow, err := st.EvaluateExperiment(ctx, exp.ID, now)
	if err != nil || shadow.ControllerReceipt == "" || shadow.ControllerAdvice != "hold" || shadow.Action != baseline.Action || shadow.ToPct != baseline.ToPct || shadow.Reason != baseline.Reason {
		t.Fatalf("shadow %+v, %v", shadow, err)
	}
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	eval, err := st.EvaluateExperiment(ctx, exp.ID, now)
	if err != nil || eval.Action != ExperimentActionHold || eval.ControllerReceipt == "" || !strings.Contains(eval.Reason, cogitamusModel) {
		t.Fatalf("listener %+v, %v", eval, err)
	}
	tr, saved, err := st.ApplyEvaluationAction(ctx, eval, "test", now)
	if err != nil || tr != nil || saved.TreatmentPct != 50 {
		t.Fatalf("hold %+v, %+v, %v", tr, saved, err)
	}

	// Enough fresh first-pass successes dilute the drop below half the
	// configured floor; the latency signal alone permits the ordinary rung.
	seedUniformTrials(t, st, exp.ID, ArmControl, 100, 100, baseNs, 1, accepted, accepted, noErr, unitCost, func(int) int64 { return 1000 })
	seedUniformTrials(t, st, exp.ID, ArmTreatment, 100, 100, baseNs, 1, accepted, accepted, noErr, halfCost, func(int) int64 { return 1150 })
	eval, err = st.EvaluateExperiment(ctx, exp.ID, now)
	if err != nil || eval.Action != ExperimentActionRampUp || eval.ControllerReceipt == "" || !strings.Contains(eval.Reason, cogitamusModel) {
		t.Fatalf("listener advance %+v, %v", eval, err)
	}
	tr, saved, err = st.ApplyEvaluationAction(ctx, eval, "test", now)
	if err != nil || tr == nil || saved.TreatmentPct != 75 {
		t.Fatalf("advance %+v, %+v, %v", tr, saved, err)
	}
}

func TestCogitamusGraphEvidence(t *testing.T) {
	in := ModelTaperInput{EditCount: 2, TestRunCount: 1, CanTaperModel: true, CanEscalate: true}
	for _, test := range []struct {
		progress, rework bool
		want             string
	}{
		{true, false, "taper_model"}, {true, true, "keep"}, {false, true, "keep"},
	} {
		in.EditCount = 0
		if test.progress {
			in.EditCount = 2
		}
		in.GraphReworkObserved = test.rework
		resp, receipt, err := cogitamusTaper(in)
		if err != nil || receipt == "" || resp.Answers["taper_action"].Choice.Choice != test.want {
			t.Fatalf("case %+v response %+v, err %v", test, resp, err)
		}
	}
}

func TestCogitamusStandaloneDecisions(t *testing.T) {
	b := TaperBackend{Resident: true}
	ctx := t.Context()
	meta := ShadowMeta{TaskName: "check"}
	in := TaskStartRouterInput{CostTier: "critical", GraphDifficultyPrior: 2, OwnedPaths: []string{"private"}, Purpose: "private"}
	a, err := b.EvaluateStart(ctx, in, true, meta)
	if err != nil || a.DecisionID == "" || a.UsedModel != cogitamusStartModel || a.Observation.InputDigest == "" || a.Observation.PredictedLabel != "frontier_heavy" || a.Observation.DecisionID != a.DecisionID {
		t.Fatalf("unexpected start %+v %v", a, err)
	}
	in.Purpose = "changed"
	in.OwnedPaths[0] = "other"
	z, err := b.EvaluateStart(ctx, in, true, meta)
	if err != nil || z.DecisionID == a.DecisionID || z.Observation.InputDigest != a.Observation.InputDigest {
		t.Fatalf("changed receipt or feature digest %+v %v", z, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := b.EvaluateTaper(canceled, ModelTaperInput{}, meta); err != context.Canceled {
		t.Fatalf("cancel: %v", err)
	}
	for _, mode := range []string{"", "0", "1", "shadow", "unknown"} {
		t.Setenv("NECTERE_COGITAMUS_CONTROLLER", mode)
		if UseResidentTaper(true) != (mode != "0") || UseResidentTaper(false) != (mode == "1" || mode == "shadow") {
			t.Error(mode)
		}
	}
}

func BenchmarkResidentRouting(b *testing.B) {
	backend := TaperBackend{Resident: true}
	ctx := b.Context()
	b.Run("start", func(b *testing.B) {
		for b.Loop() {
			if _, err := backend.EvaluateStart(ctx, TaskStartRouterInput{CostTier: "standard", ReadOnly: true}, false, ShadowMeta{}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("taper", func(b *testing.B) {
		for b.Loop() {
			if _, err := backend.EvaluateTaper(ctx, ModelTaperInput{EditCount: 2, TestRunCount: 2, CanTaperModel: true}, ShadowMeta{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
