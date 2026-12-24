package swarm

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSwarmSignedAggregationBinding(t *testing.T) { signedAggregation(t) }

func signedAggregation(t *testing.T) methodFixture {
	t.Helper()
	fx := aggregationReplayFixture(t)
	pin := fx.pin
	wantTrue(t, len(pin) == 64, "invalid pin %q", pin)
	wantEq(t, pin, pinnedAggregationPolicy, "pinned policy")
	wantEq(t, sha256Hex(fx.report), pinnedAggregationReport, "pinned report")

	h := newTestHarness(t)
	f := h.initSwarm("conv-aggregation", "Aggregation", "Verify signed summaries")
	worker := f.spawn("aggregator", RoleWorker, "pro-max")
	reviewer := f.spawn("reviewer", RoleVerifier, "pro")

	// Fail closed at task declaration when NECTERE_CONCORDIA_BIN is unset.
	t.Setenv(concordiaBinEnv, "")
	_, err := h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "unconfigured", Purpose: "no verifier binary", AggregationSHA256: pin})
	wantErr(t, err, "NECTERE_CONCORDIA_BIN")
	wantEq(t, len(f.state().Tasks), 0, "failed task creation must not persist state")

	installFakeConcordiaBin(t, "ok")
	_, err = h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "invalid", Purpose: "bad pin", AggregationSHA256: "not-a-digest"})
	wantErr(t, err)
	task := f.task("aggregate", "Combine signed summaries", func(r *CreateTaskRequest) { r.AggregationSHA256 = pin; r.Witnesses = []string{"reviewer"} })
	wantTrue(t, slices.Equal(task.Outputs, []string{"output", aggregationSlot}), "outputs %v", task.Outputs)
	f.claim("aggregate", "aggregator", func(r *ClaimTaskRequest) { r.Witness = "reviewer" })
	req := ReportWorkRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: "aggregate", Content: string(fx.input)}
	for _, fake := range []ReportWorkRequest{{Slot: aggregationSlot}, {AdditionalSlots: map[string]string{aggregationSlot: "forged"}}} {
		bad := req
		bad.Slot, bad.AdditionalSlots = fake.Slot, fake.AdditionalSlots
		_, err = h.mgr.ReportWork(bad)
		wantErr(t, err)
	}
	for _, badContent := range [][]byte{fx.partial, fx.tampered, fx.rekeyed} {
		bad := req
		bad.Content = string(badContent)
		_, err = h.mgr.ReportWork(bad)
		wantErr(t, err)
	}
	reported, err := h.mgr.ReportWork(req)
	noErr(t, err, "signed report")
	ls := f.live()
	proof, err := ls.artifacts.GetVerified(reported.Artifacts[aggregationSlot])
	noErr(t, err, "read proof")
	wantTrue(t, bytes.Equal(proof, fx.input), "proof does not match reviewed input")
	output, err := ls.artifacts.GetVerified(reported.Artifacts["output"])
	noErr(t, err, "read aggregate")
	wantTrue(t, bytes.Equal(output, fx.report), "wrong aggregate output")
	f.review(reviewer.ConversationID, "aggregate", false, "checked signed aggregate")
	final := f.resolve("aggregate", "accept", "verified")
	wantEq(t, final.Outcome, nex.TaskAccepted, "outcome")
	wantTrue(t, slices.ContainsFunc(final.Result.Artifacts, func(a nex.TaskArtifact) bool {
		return a.Slot == aggregationSlot && a.Digest == reported.Artifacts[aggregationSlot].Digest
	}), "missing proof")
	wantTrue(t, strings.Contains(string(output), `"weighted_mean_decimal":"2"`), "unexpected aggregate %s", output)
	return exportMethodFixture(t, ls, task, final, pin, proof)
}

func TestRequiredMethodSurvivesPlanRevision(t *testing.T) {
	installFakeConcordiaBin(t, "ok")
	h := newTestHarness(t)
	f := h.initSwarm("conv-terms", "Terms", "Preserve required methods")
	pin := pinnedAggregationPolicy
	for _, bad := range []CreateTaskRequest{
		{Outputs: []string{aggregationSlot}},
		{Outputs: []string{"one", "two"}},
		{ReproductionSHA256: nex.Hash("other method")},
	} {
		bad.AggregationSHA256, bad.SwarmID, bad.CallerConvID = pin, f.id, f.coordConv
		bad.Name, bad.Purpose = "bad", "cannot represent this method"
		_, err := h.mgr.CreateTask(bad)
		wantErr(t, err)
	}
	parent := f.task("study", "Evaluate study", func(r *CreateTaskRequest) { r.AggregationSHA256 = pin })
	req := SplitTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: parent.Name, Reason: "separate input preparation",
		Subtasks: []CreateTaskRequest{
			{Name: "prepare", Purpose: "Collect all summaries"},
			{Name: "combine", Purpose: "Calculate result", DependsOn: []PendingTaskDep{{TaskName: "prepare", Outcome: nex.TaskAccepted, Slot: "output"}}},
		},
	}
	// Moving the policy only to a nonterminal input would allow an unbound deliverable.
	req.Subtasks[0].AggregationSHA256 = pin
	_, err := h.mgr.SplitTask(req)
	wantErr(t, err)
	req.Subtasks[0].AggregationSHA256 = ""
	req.Subtasks[1].AggregationSHA256 = nex.Hash("different study")
	_, err = h.mgr.SplitTask(req)
	wantErr(t, err)
	req.Subtasks[1].AggregationSHA256 = pin
	_, err = h.mgr.SplitTask(req)
	noErr(t, err, "split with preserved method")
	criteria := "Require the signed study result"
	updated, err := h.mgr.UpdateTask(UpdateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "combine", AcceptanceCriteria: &criteria, Reason: "clarify review"})
	noErr(t, err, "update")
	wantEq(t, updated.AggregationSHA256, pin, "pin")
	wantTrue(t, strings.Contains(updated.VerificationInstructions(), pin), "missing policy in worker instructions")
	ls := f.live()
	stores, _, release, err := ls.residency.Acquire()
	noErr(t, err, "acquire stores")
	defer release()
	spec, err := stores.Goals.Task(ls.aggregate.NexumGoalID(), updated.TaskID)
	noErr(t, err, "load signed task")
	method := nex.Hash([2]string{"nectere/concordia/v1", pin})
	wantEq(t, method, pinnedAggregationMethod, "pinned method hash")
	wantEq(t, spec.AcceptanceHash, nex.Hash([4]string{"nex/required-method/v1", nex.Hash(criteria), method, aggregationSlot}), "revised terms")
	wantEq(t, spec.AcceptanceHash, pinnedAggregationTerms, "pinned acceptance hash")
	wantTrue(t, slices.Equal(spec.Outputs, []string{"output", aggregationSlot}), "lost evidence slot")
}
