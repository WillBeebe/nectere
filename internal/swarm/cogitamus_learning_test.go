package swarm

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func plannerTestHarness(t *testing.T) *testHarness {
	t.Helper()
	t.Setenv("NECTERE_COGITAMUS_LEARNING", "1")
	t.Setenv("NECTERE_JEV_SOURCE", "")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	return newTestHarness(t)
}

func startPlannerLesson(h *testHarness, coord, goal string) *swarmFixture {
	return h.initSwarm(coord, "Proposal", goal, func(r *InitSwarmRequest) {
		r.DefaultPlanner = true
		r.GuidedReview = true
		r.WorkspaceURIs = []string{"file:///project"}
		r.Constraints = "Local evidence"
	})
}

func addPlannerCheck(f *swarmFixture, caller string, readOnly bool) {
	f.t.Helper()
	check := f.task("private_probe", "Measure latency", func(r *CreateTaskRequest) {
		r.CallerConvID = caller
		r.ReadOnly = readOnly
		r.AcceptanceCriteria = "Report elapsed milliseconds"
	})
	final := f.snap.Tasks[f.snap.TaskOrder[len(f.snap.TaskOrder)-1]]
	_, err := f.mgr.RewireTask(RewireTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: final.Name, Reason: "Include observations",
		ReplaceDependsOn: true, DependsOn: append(slices.Clone(final.PendingDeps), PendingTaskDep{TaskName: check.Name}),
	})
	noErr(f.t, err, "add measurement prerequisite")
}

func executePlannerTasks(f *swarmFixture) {
	f.t.Helper()
	worker := f.spawn("reader", RoleWorker, "")
	reviewer := f.spawn("reviewer", RoleVerifier, "")
	for range len(f.state().Tasks) {
		ready, err := f.mgr.ReadyTasks(f.id)
		noErr(f.t, err, "ready")
		wantTrue(f.t, len(ready) > 0, "no ready tasks")
		f.selfClaim(ready[0], worker.Name)
		f.complete(ready[0], worker.Name, reviewer.Name, "Verified independent observations for "+ready[0])
	}
}

func TestCogitamusPlannerLessons(t *testing.T) {
	h := plannerTestHarness(t)
	metrics := &telemetry.Default().GraphLaunch
	initial := metrics.Snapshot().PlannerLearning
	for i, goal := range []string{"Research Zelor", "Research Dorell"} {
		f := startPlannerLesson(h, "coord-"+goal, goal)
		addPlannerCheck(f, f.coordConv, true)
		f = f.bind(h.reopen()) // recover both draft and corrections from signed history
		executePlannerTasks(f)
		examples, err := f.mgr.plannerLessons.Examples()
		noErr(t, err, "before completion")
		wantEq(t, len(examples), i, "premature lesson")
		f.finish(SwarmStatusCompleted, false)
		examples, err = f.mgr.plannerLessons.Examples()
		noErr(t, err, "after completion")
		wantTrue(t, len(examples) == i+1, "got %d lessons, metrics %+v", len(examples), metrics.Snapshot().PlannerLearning)
	}
	s := metrics.Snapshot().PlannerLearning
	wantEq(t, s.TasksAdded-initial.TasksAdded, uint64(2), "added tasks")
	wantEq(t, s.EdgesAdded-initial.EdgesAdded, uint64(2), "added edges")
	wantEq(t, s.TasksChanged-initial.TasksChanged, uint64(0), "reanchors are not assignment changes")
	wantEq(t, s.Stored-initial.Stored, uint64(2), "stored")

	h.reopen()
	const goal = "Research Orthis"
	base, err := cogitamus.PlanWithConstraints(goal, "Local evidence")
	noErr(t, err, "base")
	for _, mode := range []string{"shadow", "0", "other"} {
		t.Setenv("NECTERE_COGITAMUS_LEARNING", mode)
		f := startPlannerLesson(h, "coord-"+mode, goal)
		wantEq(t, len(f.snap.Tasks), len(base), mode)
		f.finish(SwarmStatusCancelled, false)
	}
	t.Setenv("NECTERE_COGITAMUS_LEARNING", "1")
	f := startPlannerLesson(h, "coord-transfer", goal)
	wantEq(t, len(f.snap.Tasks), len(base)+1, "transferred assignment")
	wantTrue(t, f.snap.Tasks["private_probe"] == nil, "private identifier transferred")
	for _, task := range f.snap.Tasks {
		wantTrue(t, task.ReadOnly && task.PlanRegistered && strings.Contains(task.Purpose, "Orthis"), "invalid transferred assignment %q", task.Purpose)
	}
	executePlannerTasks(f)
	f.finish(SwarmStatusCompleted, false)
	s = metrics.Snapshot().PlannerLearning
	wantEq(t, s.Offered-initial.Offered, uint64(2), "shadow and active candidates")
	wantEq(t, s.Used-initial.Used, uint64(1), "used")
	wantEq(t, s.Unchanged-initial.Unchanged, uint64(1), "unedited transferred plan")
	wantEq(t, s.Stored-initial.Stored, uint64(2), "no self training")
}

func TestCogitamusPlannerLearningExclusions(t *testing.T) {
	for _, scenario := range []string{"planner", "write", "forced", "cancelled", "stress", "invalid proof"} {
		t.Run(scenario, func(t *testing.T) {
			h := plannerTestHarness(t)
			f := startPlannerLesson(h, "coord-test", "Research Zelor")
			caller := f.coordConv
			if scenario == "planner" {
				caller = f.spawn("other", RolePlanner, "").ConversationID
			}
			addPlannerCheck(f, caller, scenario != "write")
			executePlannerTasks(f)
			switch scenario {
			case "forced":
				_, err := f.mgr.FinishSwarmWithForce(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, false, false, true)
				noErr(t, err, "forced finish")
			case "cancelled":
				f.finish(SwarmStatusCancelled, false)
			case "stress":
				t.Setenv("NECTERE_JEV_SOURCE", "benchmark")
				f.finish(SwarmStatusCompleted, false)
			case "invalid proof":
				a := f.state().Tasks["private_probe"].Result.Artifacts[0]
				path := filepath.Join(f.live().artifacts.Directory(), a.Digest)
				noErr(t, os.WriteFile(path, []byte("corrupt"), 0600), "invalidate test artifact")
				wantTrue(t, !f.verifyProofs(false).AllVerified, "invalid artifact unexpectedly verified")
				f.finish(SwarmStatusCompleted, false)
			default:
				f.finish(SwarmStatusCompleted, false)
			}
			examples, err := f.mgr.plannerLessons.Examples()
			noErr(t, err, "read examples")
			wantEq(t, len(examples), 0, "must not learn")
		})
	}
}

func TestCogitamusPlannerDiff(t *testing.T) {
	before := []cogitamus.PlanTask{
		{Name: "a", Purpose: "A"}, {Name: "b", Purpose: "B", Acceptance: "old"},
		{Name: "c", Purpose: "C", DependsOn: []string{"a", "b"}},
	}
	after := []cogitamus.PlanTask{
		{Name: "b", Purpose: "B", Acceptance: "new"}, {Name: "d", Purpose: "Measure latency"},
		{Name: "c", Purpose: "C", DependsOn: []string{"b", "d"}},
	}
	d := comparePlannerGraphs(cogitamus.CaptureDraft(before), after)
	wantTrue(t, d.TasksKept == 1 && d.TasksChanged == 1 && d.TasksAdded == 1 && d.TasksRemoved == 1 &&
		d.EdgesKept == 1 && d.EdgesAdded == 1 && d.EdgesRemoved == 1 && slices.Equal(d.AddedRoles, []string{"measure"}), "diff = %+v", d)
}

func TestCogitamusPlannerSignedDraft(t *testing.T) {
	h := plannerTestHarness(t)
	f := h.initSwarm("coord", "Proposal", "Research Zelor", func(r *InitSwarmRequest) { r.Planner = PlannerCogitamus; r.GuidedReview = true })
	name := f.snap.TaskOrder[0]
	criteria := "Check alternative interpretations"
	_, err := f.mgr.UpdateTask(UpdateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: name, AcceptanceCriteria: &criteria})
	noErr(t, err, "update")
	executePlannerTasks(f)
	var plan nex.GoalPlan
	report, err := f.mgr.verifySwarmProofs(f.id, false, &plan)
	noErr(t, err, "verify")
	wantTrue(t, report.AllVerified, "invalid plan")
	s := f.state()
	before, after, constraints, ok := plannerGraphs(s, plan)
	wantTrue(t, ok && constraints == "", "system defaults counted as user constraints")
	d := comparePlannerGraphs(before, after)
	wantTrue(t, d.TasksChanged == 1 && d.TasksKept == len(before)-1 && d.EdgesAdded+d.EdgesRemoved == 0, "changed projection %+v", d)
	s.Tasks[name].Purpose = "unverified purpose"
	_, _, _, ok = plannerGraphs(s, plan)
	wantTrue(t, !ok, "accepted unsigned assignment")
}

func TestPlannerScope(t *testing.T) {
	if slices.Equal(plannerScope(nil, "one"), plannerScope([]string{" "}, "two")) {
		t.Fatal("cross-conversation transfer with no workspace")
	}
	if !slices.Equal(plannerScope(nil, "one"), plannerScope([]string{"", "."}, "one")) {
		t.Fatal("empty workspace changed conversation scope")
	}
	if !slices.Equal(plannerScope([]string{"file:///one"}, "a"), plannerScope([]string{"file:///one"}, "b")) {
		t.Fatal("shared workspace split across conversations")
	}
	if slices.Equal(plannerScope([]string{"conversation:one"}, "b"), plannerScope(nil, "one")) {
		t.Fatal("workspace masqueraded as a conversation")
	}
}
