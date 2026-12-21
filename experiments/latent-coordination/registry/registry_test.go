// This test checks the registry contract in ONLINE.md, without a daemon,
// worker, model, or external service. Synthetic outcomes have no efficacy meaning.
package registry_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	_ "modernc.org/sqlite"
)

func TestQuestionStudyRegistry(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *decisions.ExperimentRegistry {
		t.Helper()
		store, err := decisions.OpenStore(dir)
		check(err)
		return decisions.NewExperimentRegistry(store)
	}
	r := open()
	defer func() { check(r.Store().Close()) }()
	spec, err := r.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID: "lc-question-v1", FlagKey: "lc_question", PrimaryMetric: "gen1_accept_rate",
		Layer: "latent_coordination", LayerMode: decisions.LayerModeExclusive,
		BucketEnd: 100, TreatmentPct: 50, State: decisions.ExperimentStateRunning,
	})
	check(err)
	eval := func(unit string) decisions.ExperimentEvalResult {
		t.Helper()
		result, err := r.EvalExperiment(ctx, spec.FlagKey, unit)
		check(err)
		return result
	}
	const task = "handoff"
	const n = 100
	var first [n]decisions.ExperimentEvalResult
	var treated int
	var exposed string
	for i := range n {
		unit := fmt.Sprintf("fixture-%03d:%s", i, task)
		a := eval(unit)
		want, _ := decisions.AssignExperimentArm(spec.ID+":arm", unit, 50)
		if !a.InSlice || a.ExperimentID != spec.ID || a.TreatmentPct != 50 || a.Arm != want || a.Enabled != (want == decisions.ArmTreatment) {
			t.Fatalf("bad allocation for %s: %+v", unit, a)
		}
		if a.Enabled {
			treated++
			exposed = unit
		}
		first[i] = a
	}
	if treated == 0 || treated == n {
		t.Fatal("fixtures must exercise both arms")
	}

	check(r.Store().Close())
	r = open()
	for i, original := range first {
		swarm := fmt.Sprintf("fixture-%03d", i)
		unit := swarm + ":" + task
		a := eval(unit)
		if !a.Sticky || a.Arm != original.Arm || a.StageAtNs != original.StageAtNs {
			t.Fatalf("lost assignment after reopening %s: %+v", unit, a)
		}
		if unit == exposed {
			continue // One assigned treatment is deliberately unfinished.
		}
		trial := decisions.ExperimentTrial{
			ExperimentID: spec.ID, SwarmID: swarm, TaskName: task, UnitKey: unit,
			Arm: a.Arm, RuntimeEpoch: a.RuntimeEpoch, StageAtNs: a.StageAtNs, TreatmentPct: a.TreatmentPct,
			CompletedAtNs: time.Now().UnixNano(), Accepted: true, Gen1Accepted: true,
		}
		check(r.RecordExperimentTrial(ctx, trial))
		check(r.RecordExperimentTrial(ctx, trial)) // Replay the identical terminal write.
	}
	report, err := r.EvaluateExperiment(ctx, spec.ID, time.Now())
	check(err)
	c := report.Completion
	if c == nil || report.SRM.Source != "assignments" || c.UnlinkedTrials != 0 ||
		c.Control.Assigned != n-treated || c.Control.Completed != n-treated ||
		c.Treatment.Assigned != treated || c.Treatment.Completed != treated-1 ||
		report.Stats.Control.N != n-treated || report.Stats.Treatment.N != treated-1 {
		t.Fatalf("assignment/trial linkage failed: %+v", report)
	}
	t.Logf("synthetic controls %d, treatments %d, linked trials %d, unfinished 1", n-treated, treated, n-1)

	_, err = r.SetExperimentState(ctx, spec.ID, decisions.ExperimentStatePaused)
	check(err)
	if !eval(exposed).Enabled || eval("new:handoff").InSlice {
		t.Fatal("pause must preserve assigned treatment and block new enrollment")
	}
	_, err = r.SetExperimentState(ctx, spec.ID, decisions.ExperimentStateKilled)
	check(err)
	for _, key := range []string{exposed, "new:handoff"} {
		if a := eval(key); a.Enabled || a.Arm != decisions.ArmControl {
			t.Fatalf("kill did not stop %s: %+v", key, a)
		}
	}
}
