package lifecycle

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSurgeryValidationHelpers(t *testing.T) {
	for _, st := range []string{
		model.TaskStatusUnclaimed,
		model.TaskStatusWaitingDeps,
		model.TaskStatusWaitingGate,
		model.TaskStatusWaitingPaths,
		model.TaskStatusWaitingHold,
	} {
		if !IsSurgeryEditableStatus(st) {
			t.Errorf("expected %q editable", st)
		}
	}
	for _, st := range []string{
		model.TaskStatusActive,
		model.TaskStatusReported,
		model.TaskStatusReviewed,
		model.TaskStatusAccepted,
		model.TaskStatusSkipped,
		model.TaskStatusCancelled,
		model.TaskStatusSuperseded,
		model.TaskStatusBypassed,
	} {
		if IsSurgeryEditableStatus(st) {
			t.Errorf("expected %q non-editable", st)
		}
	}

	if CanPerformDagSurgery(nil) {
		t.Error("nil member must not be authorized")
	}
	if CanPerformDagSurgery(&model.MemberRecord{Role: model.RoleCoordinator, State: model.MemberStateKilled}) {
		t.Error("killed coordinator must not be authorized")
	}
	if CanPerformDagSurgery(&model.MemberRecord{Role: model.RoleWorker, State: model.MemberStateWorking}) {
		t.Error("worker must not be authorized")
	}
	if !CanPerformDagSurgery(&model.MemberRecord{Role: model.RoleCoordinator, State: model.MemberStateWorking}) {
		t.Error("active coordinator must be authorized")
	}
	if !CanPerformDagSurgery(&model.MemberRecord{Role: model.RolePlanner, State: model.MemberStateWaiting}) {
		t.Error("waiting planner must be authorized")
	}

	if mode, err := NormalizeOnSkipMode(""); err != nil || mode != "" {
		t.Errorf("empty on_skip = (%q, %v)", mode, err)
	}
	if mode, err := NormalizeOnSkipMode("STRICT"); err != nil || mode != "" {
		t.Errorf("strict on_skip = (%q, %v)", mode, err)
	}
	if mode, err := NormalizeOnSkipMode(" Continue "); err != nil || mode != "continue" {
		t.Errorf("continue on_skip = (%q, %v)", mode, err)
	}
	if _, err := NormalizeOnSkipMode("bogus"); err == nil {
		t.Error("expected error for invalid on_skip")
	}

	got := CollectSurgeryWouldAffect([]string{"a", "", "b"}, []string{"b", "c"}, []string{"a", "d"})
	if !slices.Equal(got, []string{"a", "b", "c", "d"}) {
		t.Errorf("CollectSurgeryWouldAffect = %v", got)
	}
}

func TestSurgeryReservationClosureAndAvailability(t *testing.T) {
	a := new(Aggregate)
	a.RestoreTasks(map[string]*model.TaskRecord{
		"root":       {Name: "root", Status: model.TaskStatusUnclaimed},
		"child":      {Name: "child", Status: model.TaskStatusWaitingDeps, PendingDeps: []model.PendingTaskDep{{TaskName: "root"}}},
		"grandchild": {Name: "grandchild", Status: model.TaskStatusWaitingDeps, PendingDeps: []model.PendingTaskDep{{TaskName: "child"}}},
		"terminal":   {Name: "terminal", Status: model.TaskStatusAccepted, PendingDeps: []model.PendingTaskDep{{TaskName: "grandchild"}}},
		"other_wait": {Name: "other_wait", Status: model.TaskStatusWaitingGate},
	}, []string{"root", "child", "grandchild", "terminal", "other_wait"})

	closureNoSweep := a.SurgeryAffectedClosure("root", false)
	if !slices.Equal(closureNoSweep, []string{"child", "grandchild", "root"}) {
		t.Fatalf("closure(sweep=false) = %v", closureNoSweep)
	}
	closureSweep := a.SurgeryAffectedClosure("root", true)
	if !slices.Equal(closureSweep, []string{"child", "grandchild", "other_wait", "root"}) {
		t.Fatalf("closure(sweep=true) = %v", closureSweep)
	}

	// Reserving transitive downstream grandchild blocks edits to root.
	tok, owned, err := a.AcquireTaskOperation("grandchild", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.EnsureSurgeryTasksAvailable("root", false); err == nil || !strings.Contains(err.Error(), `"grandchild" has another operation already in progress`) {
		t.Fatalf("expected grandchild fence error, got %v", err)
	}
	a.ReleaseTaskOperation("grandchild", tok, owned)

	// Reserving an unrelated waiting_gate task blocks sweep=true (skip/cancel) but not sweep=false (update/rewire).
	tok2, owned2, err := a.AcquireTaskOperation("other_wait", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseTaskOperation("other_wait", tok2, owned2)
	if err := a.EnsureSurgeryTasksAvailable("root", false); err != nil {
		t.Fatalf("sweep=false unexpectedly blocked by unrelated task: %v", err)
	}
	if err := a.EnsureSurgeryTasksAvailable("root", true); err == nil || !strings.Contains(err.Error(), `"other_wait" has another operation already in progress`) {
		t.Fatalf("sweep=true must reject reserved waiting_gate task, got %v", err)
	}
}

func TestNormalizeDepsGatesSupersededByAndCycles(t *testing.T) {
	a := new(Aggregate)
	a.RestoreMetadata(&model.SwarmSnapshot{SwarmID: "swm-val"})
	a.RestoreTasks(map[string]*model.TaskRecord{
		"a": {Name: "a", Status: model.TaskStatusUnclaimed, Outputs: []string{"artifact_a"}, FailureOutputs: []string{"err_a"}},
		"b": {Name: "b", Status: model.TaskStatusWaitingDeps, PendingDeps: []model.PendingTaskDep{{TaskName: "a"}}},
		"c": {Name: "c", Status: model.TaskStatusWaitingDeps, PendingDeps: []model.PendingTaskDep{{TaskName: "b"}}},
	}, []string{"a", "b", "c"})
	if err := a.Accords().Open(&model.AccordRecord{AccordID: "acc-1", GateID: "gate-1", Phase: nex.AccordPhaseOpen}); err != nil {
		t.Fatal(err)
	}

	// Normalize pending deps (existing + batchOutputs + default slots).
	deps, err := a.NormalizeSurgeryPendingDeps("d", []model.PendingTaskDep{
		{TaskName: "a", OnSkip: "continue"},
		{TaskName: "sub_new", Outcome: nex.TaskIncomplete},
	}, map[string][2][]string{"sub_new": {{"out_sub"}, {"fail_sub"}}})
	if err != nil {
		t.Fatalf("NormalizeSurgeryPendingDeps failed: %v", err)
	}
	if len(deps) != 2 || deps[0].Slot != "artifact_a" || deps[0].OnSkip != "continue" || deps[0].Outcome != nex.TaskAccepted {
		t.Fatalf("unexpected deps[0]: %+v", deps[0])
	}
	if deps[1].Slot != "fail_sub" || deps[1].Outcome != nex.TaskIncomplete {
		t.Fatalf("unexpected deps[1]: %+v", deps[1])
	}
	if _, err := a.NormalizeSurgeryPendingDeps("a", []model.PendingTaskDep{{TaskName: "a"}}, nil); err == nil {
		t.Fatal("self-dependency must fail")
	}
	if _, err := a.NormalizeSurgeryPendingDeps("a", []model.PendingTaskDep{{TaskName: "missing"}}, nil); err == nil {
		t.Fatal("unknown dependency must fail")
	}

	// Cycle detection via overrideDeps.
	if err := a.CheckDependencyGraphAcyclic(map[string][]model.PendingTaskDep{"a": {{TaskName: "c"}}}); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle error, got %v", err)
	}
	if err := a.CheckDependencyGraphAcyclic(map[string][]model.PendingTaskDep{"c": {{TaskName: "a"}}}); err != nil {
		t.Fatalf("valid acyclic override rejected: %v", err)
	}

	// Gate validation.
	gates, err := a.NormalizeSurgeryGateDeps("a", []model.TaskGateDepSpec{{GateID: "gate-1", OptionID: "Opt A"}})
	if err != nil || len(gates) != 1 || gates[0].GateID != "gate-1" {
		t.Fatalf("NormalizeSurgeryGateDeps = (%+v, %v)", gates, err)
	}
	if _, err := a.NormalizeSurgeryGateDeps("a", []model.TaskGateDepSpec{{GateID: "unknown-gate"}}); err == nil {
		t.Fatal("unknown accord gate must fail")
	}

	// ValidateSurgerySupersededBy.
	sup, err := a.ValidateSurgerySupersededBy("a", []string{"b", "b", "c"}, true)
	if err != nil || !slices.Equal(sup, []string{"b", "c"}) {
		t.Fatalf("ValidateSurgerySupersededBy = (%v, %v)", sup, err)
	}
	if _, err := a.ValidateSurgerySupersededBy("a", []string{"a"}, true); err == nil {
		t.Fatal("self-supersede must fail")
	}
	if _, err := a.ValidateSurgerySupersededBy("a", nil, true); err == nil {
		t.Fatal("requireNonEmpty must reject empty superseded_by")
	}
}

func TestPlanSplitDownstreamRewire(t *testing.T) {
	a := new(Aggregate)
	a.RestoreTasks(map[string]*model.TaskRecord{
		"parent": {Name: "parent", Status: model.TaskStatusUnclaimed, PlanRegistered: true, TaskID: "spec-parent"},
		"down": {
			Name:           "down",
			Status:         model.TaskStatusWaitingDeps,
			PlanRegistered: true,
			TaskID:         "spec-down",
			PendingDeps: []model.PendingTaskDep{
				{Input: "parent", TaskName: "parent", Outcome: nex.TaskAccepted, Slot: "output", OnSkip: "continue"},
			},
		},
	}, []string{"parent", "down"})

	batchIO := map[string][2][]string{
		"p1": {{"out1"}, {"fail1"}},
		"p2": {{"out2"}, {"fail2"}},
	}
	plan, err := a.PlanSplitDownstreamRewire(
		"parent",
		[]string{"p1", "p2"},
		[][]model.PendingTaskDep{nil, {{Input: "p1", TaskName: "p1", Outcome: nex.TaskAccepted, Slot: "out1"}}},
		batchIO,
		true,
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("PlanSplitDownstreamRewire failed: %v", err)
	}
	if !slices.Equal(plan.RewireTargets, []string{"p2"}) {
		t.Fatalf("expected leaf target [p2], got %v", plan.RewireTargets)
	}
	if len(plan.Downstream) != 1 || plan.Downstream[0].TaskName != "down" || !plan.Downstream[0].Registered {
		t.Fatalf("unexpected downstream plan: %+v", plan.Downstream)
	}
	if len(plan.Downstream[0].NewDeps) != 1 || plan.Downstream[0].NewDeps[0].TaskName != "p2" || plan.Downstream[0].NewDeps[0].Slot != "out2" || plan.Downstream[0].NewDeps[0].OnSkip != "continue" {
		t.Fatalf("unexpected rewritten deps: %+v", plan.Downstream[0].NewDeps)
	}

	// Subtask depending on split parent must be rejected.
	if _, err := a.PlanSplitDownstreamRewire(
		"parent",
		[]string{"p1"},
		[][]model.PendingTaskDep{{{TaskName: "parent"}}},
		batchIO,
		true,
		nil,
		nil,
	); err == nil {
		t.Fatal("subtask depending on split parent must fail")
	}

	// Subtask depending on downstream task introduces a cycle once downstream is rewired -> rejected.
	if _, err := a.PlanSplitDownstreamRewire(
		"parent",
		[]string{"p1"},
		[][]model.PendingTaskDep{{{TaskName: "down"}}},
		batchIO,
		true,
		nil,
		nil,
	); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle error when split subtask depends on rewired downstream, got %v", err)
	}

	// Custom validateTargets hook error propagates before cycle check.
	wantErr := errors.New("policy mismatch")
	if _, err := a.PlanSplitDownstreamRewire(
		"parent",
		[]string{"p1"},
		[][]model.PendingTaskDep{nil},
		batchIO,
		true,
		nil,
		func([]string) error { return wantErr },
	); !errors.Is(err, wantErr) {
		t.Fatalf("expected validateTargets error, got %v", err)
	}
}

func TestCollectDownstreamReanchorAndPlanSurgeryRevisions(t *testing.T) {
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 14, 11, 0, 0, 0, time.UTC)
	a := new(Aggregate)
	a.RestoreMetadata(&model.SwarmSnapshot{SwarmID: "swm-plan", NexumGoalID: "goal-42"})
	a.RestoreTasks(map[string]*model.TaskRecord{
		"omitted": {
			Name:           "omitted",
			Purpose:        "skipped upstream",
			Status:         model.TaskStatusSkipped,
			PlanRegistered: true,
			TaskID:         "spec-omitted",
		},
		"root": {
			Name:               "root",
			Purpose:            "updated root",
			AcceptanceCriteria: "root criteria",
			Scope:              "swarm/root",
			Outputs:            []string{"output"},
			FailureOutputs:     []string{"partial"},
			Status:             model.TaskStatusUnclaimed,
			PlanRegistered:     true,
			TaskID:             "spec-root-0",
			SpecRevision:       0,
			PendingDeps:        []model.PendingTaskDep{{Input: "opt", TaskName: "omitted", Outcome: nex.TaskAccepted, Slot: "output", OnSkip: "continue"}},
			CreatedAt:          now,
			UpdatedAt:          now,
		},
		"child": {
			Name:               "child",
			Purpose:            "dependent child",
			AcceptanceCriteria: "child criteria",
			Scope:              "swarm/child",
			Outputs:            []string{"output"},
			FailureOutputs:     []string{"partial"},
			Status:             model.TaskStatusWaitingDeps,
			PlanRegistered:     true,
			TaskID:             "spec-child-0",
			SpecRevision:       0,
			PendingDeps:        []model.PendingTaskDep{{Input: "root", TaskName: "root", Outcome: nex.TaskAccepted, Slot: "output"}},
			CreatedAt:          now,
			UpdatedAt:          now,
		},
	}, []string{"omitted", "root", "child"})

	before := a.Tasks()
	expanded := a.CollectDownstreamReanchorSet([]string{"root"})
	if !slices.Equal(expanded, []string{"root", "child"}) {
		t.Fatalf("CollectDownstreamReanchorSet = %v", expanded)
	}

	reanchor := map[string]bool{"root": true, "child": true}
	// Pass reverse input order to verify topological sorting places root before child.
	items, err := a.PlanSurgeryRevisions([]string{"child", "root"}, reanchor, pub, func(rec *model.TaskRecord) string {
		rec.Purpose = "mutated-callback-clone"
		return nex.Hash("custom:" + rec.AcceptanceCriteria)
	})
	if err != nil {
		t.Fatalf("PlanSurgeryRevisions failed: %v", err)
	}
	if len(items) != 2 || items[0].TaskName != "root" || items[1].TaskName != "child" {
		t.Fatalf("expected topological [root, child], got %+v", items)
	}
	if items[0].NewSpecRevision != 1 || items[0].PriorTaskID != "spec-root-0" || items[0].Planned {
		t.Fatalf("unexpected root revision item: %+v", items[0])
	}
	if items[1].NewSpecRevision != 1 || items[1].PriorTaskID != "spec-child-0" || !items[1].Planned {
		t.Fatalf("unexpected child revision item: %+v", items[1])
	}
	if len(items[1].Spec.PlannedDependencies) != 1 || items[1].Spec.PlannedDependencies[0].TaskID != items[0].Spec.ID() {
		t.Fatalf("child must reference root's newly staged TaskID %q, got %+v", items[0].Spec.ID(), items[1].Spec.PlannedDependencies)
	}
	// Detached planning and callback mutation must leave Aggregate untouched.
	if !reflect.DeepEqual(a.Tasks(), before) {
		t.Fatal("PlanSurgeryRevisions mutated Aggregate state")
	}

	// Reserved candidate must fail closed.
	tok, owned, err := a.AcquireTaskOperation("child", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseTaskOperation("child", tok, owned)
	if _, err := a.PlanSurgeryRevisions(expanded, reanchor, pub, nil); err == nil {
		t.Fatal("PlanSurgeryRevisions must reject reserved candidate")
	}
}

func TestEvaluateSurgeryBypassAndDownstreamUnlocks(t *testing.T) {
	a := new(Aggregate)
	a.RestoreTasks(map[string]*model.TaskRecord{
		"skipped_up": {Name: "skipped_up", Status: model.TaskStatusSkipped, PlanRegistered: true, TaskID: "spec-skipped"},
		"hard_down": {
			Name:        "hard_down",
			Status:      model.TaskStatusWaitingDeps,
			TaskID:      "spec-hard",
			PendingDeps: []model.PendingTaskDep{{TaskName: "skipped_up", Outcome: nex.TaskAccepted, Slot: "output"}},
		},
		"soft_down": {
			Name:           "soft_down",
			Status:         model.TaskStatusWaitingDeps,
			PlanRegistered: true,
			TaskID:         "spec-soft",
			PendingDeps:    []model.PendingTaskDep{{TaskName: "skipped_up", Outcome: nex.TaskAccepted, Slot: "output", OnSkip: "continue"}},
		},
		"gate_loser": {
			Name:     "gate_loser",
			Status:   model.TaskStatusWaitingGate,
			TaskID:   "spec-gate",
			GateDeps: []model.TaskGateDepSpec{{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}},
		},
	}, []string{"skipped_up", "hard_down", "soft_down", "gate_loser"})
	if err := a.Accords().Open(&model.AccordRecord{
		AccordID: "acc-g1",
		GateID:   "g1",
		Phase:    nex.AccordPhaseDecided,
		Outcome:  &model.AccordOutcome{WinningOptionID: "opt_a"},
	}); err != nil {
		t.Fatal(err)
	}

	// Hard dep -> bypassable by task.
	cand, ok := a.EvaluateSurgeryBypass("hard_down", "")
	if !ok || cand.BypassedByTask != "skipped_up" || cand.BypassedByGate != "" {
		t.Fatalf("expected hard_down bypass by skipped_up, got (%+v, %v)", cand, ok)
	}
	// Soft dep -> NOT bypassable, instead returned by PlanSurgeryDownstreamUnlocks!
	if _, ok := a.EvaluateSurgeryBypass("soft_down", ""); ok {
		t.Fatal("soft_down with on_skip=continue must not be bypassed")
	}
	// Losing gate -> bypassable by gate.
	gateCand, ok := a.EvaluateSurgeryBypass("gate_loser", "")
	if !ok || gateCand.BypassedByGate != "g1" || gateCand.BypassedByTask != "" {
		t.Fatalf("expected gate_loser bypass by g1, got (%+v, %v)", gateCand, ok)
	}

	// Reserved task must not be bypassable or unlockable.
	tok, owned, err := a.AcquireTaskOperation("hard_down", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := a.EvaluateSurgeryBypass("hard_down", ""); ok {
		t.Fatal("reserved task must not be evaluated for bypass")
	}
	a.ReleaseTaskOperation("hard_down", tok, owned)

	// Downstream unlock detection & TaskSpec soft-skip check.
	unlocks := a.PlanSurgeryDownstreamUnlocks()
	if len(unlocks) != 1 || unlocks[0].TaskName != "soft_down" || !unlocks[0].SoftSkipped || !unlocks[0].PlanRegistered {
		t.Fatalf("unexpected unlocks: %+v", unlocks)
	}
	specWithPlanned := nex.TaskSpec{PlannedDependencies: []nex.PlannedDependency{{TaskID: "spec-skipped"}}}
	if !a.TaskSpecHasOmittedSoftDep("soft_down", specWithPlanned) {
		t.Fatal("expected TaskSpecHasOmittedSoftDep true for planned dep on omitted task")
	}
	if a.TaskSpecHasOmittedSoftDep("soft_down", nex.TaskSpec{}) {
		t.Fatal("expected TaskSpecHasOmittedSoftDep false when spec omits skipped dep")
	}
}
