package swarm

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/instantia"
	"github.com/WillBeebe/instantia/calendar"
	"github.com/WillBeebe/nexum/v3/nex"
)

func instantiaEvidence(t *testing.T, runner instantia.Runner, available bool) (string, []byte) {
	t.Helper()
	_, owner, err := ed25519.GenerateKey(nil)
	noErr(t, err)
	challengerPub, challenger, err := ed25519.GenerateKey(nil)
	noErr(t, err)
	reviewerPub, reviewer, err := ed25519.GenerateKey(nil)
	noErr(t, err)
	claim, err := instantia.Open(runner.Plan, owner, challengerPub, reviewerPub)
	noErr(t, err)
	pin := claim.Digest()
	challenge, err := instantia.Search(claim, pin, challenger, runner)
	noErr(t, err)
	if !available {
		runner.Evaluate = nil
	}
	evidence, err := instantia.Replay(challenge, pin, reviewer, runner)
	noErr(t, err)
	raw, err := json.Marshal(evidence)
	noErr(t, err)
	return pin, raw
}

func TestInstantiaGateRejectsUnsuccessfulReports(t *testing.T) {
	for _, tc := range []struct{ revision, want string }{
		{"before", instantia.Confirmed},
		{"after", instantia.Inconclusive},
	} {
		t.Run(tc.want, func(t *testing.T) {
			runner, _, err := calendar.Resolve(tc.revision)
			noErr(t, err)
			pin, proof := instantiaEvidence(t, runner, tc.want != instantia.Inconclusive)
			h := newTestHarness(t)
			f := h.initSwarm("conv-rejected", "Reject", "Block incomplete checks")
			w := f.spawn("worker", RoleWorker, "pro-max")
			f.spawn("reviewer", RoleVerifier, "pro")
			f.task("gate", "Verify signed calendar observations", func(r *CreateTaskRequest) { r.CounterexampleSHA256 = pin })
			f.claim("gate", "worker", func(r *ClaimTaskRequest) { r.Witness = "reviewer" })
			_, err = h.mgr.ReportWork(ReportWorkRequest{SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "gate", Content: string(proof)})
			wantErr(t, err, tc.want)
			wantEq(t, f.state().Tasks["gate"].Status, TaskStatusActive, "blocked report")
		})
	}
}

func TestInstantiaGateRecomputesInstalledPlan(t *testing.T) {
	exploration, err := calendar.Explore("after", "2024-03-01T00:30:00+01:00")
	noErr(t, err)
	runner, err := calendar.ResolvePlan(exploration.Plan)
	noErr(t, err)
	pin, proof := instantiaEvidence(t, runner, true)
	_, err = verifyCounterexample(proof, pin)
	noErr(t, err, "replay seeded exploration")

	// Both signers agree, but a different implementation produced the observations.
	runner.Evaluate = func(string) (string, error) { return "different", nil }
	pin, proof = instantiaEvidence(t, runner, true)
	_, err = verifyCounterexample(proof, pin)
	wantErr(t, err, instantia.Inconclusive)

	// A signed subset must not silently weaken the installed suite.
	runner.Plan.Cases = runner.Plan.Cases[:1]
	pin, proof = instantiaEvidence(t, runner, true)
	_, err = verifyCounterexample(proof, pin)
	wantErr(t, err, "installed suite")
}

func TestSwarmInstantiaBinding(t *testing.T) { signedInstantia(t) }

func signedInstantia(t *testing.T) methodFixture {
	t.Helper()
	runner, _, err := calendar.Resolve("after")
	noErr(t, err)
	oldPin, oldProof := instantiaEvidence(t, runner, true)
	pin, proof := instantiaEvidence(t, runner, true)
	h := newTestHarness(t)
	f := h.initSwarm("conv-instantia", "Calendar", "Check behavior before release")
	w := f.spawn("worker", RoleWorker, "pro-max")
	f.spawn("reviewer", RoleVerifier, "pro")
	task := f.task("gate", "Verify the approved calendar suite", func(r *CreateTaskRequest) {
		r.CounterexampleSHA256, r.Witnesses = pin, []string{"reviewer"}
	})
	wantTrue(t, slices.Equal(task.Outputs, []string{"output", "counterexample"}), "wrong outputs %v", task.Outputs)
	wantTrue(t, strings.Contains(task.VerificationInstructions(), pin), "worker lacks the trusted claim pin")
	method := nex.Hash([2]string{"nectere/instantia-gate/v1", pin})
	wantEq(t, taskAcceptanceHash(task), nex.Hash([4]string{"nex/required-method/v1", nex.Hash(task.AcceptanceCriteria), method, "counterexample"}))
	f.claim("gate", "worker", func(r *ClaimTaskRequest) { r.Witness = "reviewer" })
	changed, err := instantia.Decode[instantia.Evidence](proof)
	noErr(t, err)
	changed.Replay.Signature[0] ^= 1
	badSignature, err := json.Marshal(changed)
	noErr(t, err)
	for _, bad := range []ReportWorkRequest{
		{Content: string(oldProof)}, {Content: string(badSignature)}, {Content: "{}"},
		{Content: string(proof), Slot: "counterexample"},
		{Content: string(proof), AdditionalSlots: map[string]string{"counterexample": "forged"}},
	} {
		bad.SwarmID, bad.CallerConvID, bad.TaskName = f.id, w.ConversationID, "gate"
		_, err := h.mgr.ReportWork(bad)
		wantErr(t, err)
	}
	reported, err := h.mgr.ReportWork(ReportWorkRequest{SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "gate", Content: string(proof)})
	noErr(t, err)
	ls := f.live()
	ref := reported.Artifacts["counterexample"]
	raw, err := ls.artifacts.GetVerified(ref)
	noErr(t, err)
	wantTrue(t, bytes.Equal(raw, proof), "evidence bytes changed")
	output, err := ls.artifacts.GetVerified(reported.Artifacts["output"])
	noErr(t, err)
	var result instantia.Result
	noErr(t, json.Unmarshal(output, &result))
	wantEq(t, result.Verdict, instantia.Survived)
	wantEq(t, result.ClaimSHA256, pin)
	wantEq(t, result.CandidateSHA256, runner.Plan.CandidateSHA256)
	wantEq(t, result.Cases, len(runner.Plan.Cases))

	// Recheck semantics, the derived output, and the exact bytes signed for review.
	checkReplacement := func(slot string, data []byte, want string) {
		t.Helper()
		cp := cloneTask(reported)
		cp.Artifacts = maps.Clone(reported.Artifacts)
		cp.Artifacts[slot], err = ls.artifacts.Put(data, "application/json")
		noErr(t, err)
		wantErr(t, checkMethodAcceptance(ls, cp, time.Now()), want)
	}
	checkReplacement("counterexample", badSignature, "revalidate counterexample")
	checkReplacement("counterexample", append(bytes.Clone(proof), '\n'), "missing signed counterexample method")
	checkReplacement("output", []byte("{}"), "does not match the verified Instantia result")
	stale := cloneTask(reported)
	stale.CounterexampleSHA256 = oldPin
	wantErr(t, checkMethodAcceptance(ls, stale, time.Now()), "revalidate counterexample")

	f.review("reviewer", "gate", false, "Checked the signed evidence and local result")
	path := filepath.Join(ls.artifacts.Directory(), ref.Digest)
	noErr(t, os.WriteFile(path, badSignature, 0600))
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "gate", Outcome: "accept", Reason: "reviewed"})
	wantErr(t, err, "read counterexample evidence")
	noErr(t, os.WriteFile(path, proof, 0600))
	final := f.resolve("gate", "accept", "verified")
	wantEq(t, final.Outcome, nex.TaskAccepted)
	return exportMethodFixture(t, ls, task, final, pin, raw)
}

func TestInstantiaTaskDeclarationAndSplit(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-method", "Calendar", "Preserve claim binding")
	pin := nex.Hash("approved claim")
	for _, bad := range []CreateTaskRequest{
		{Outputs: []string{"counterexample"}}, {Outputs: []string{"a", "b"}},
		{AggregationSHA256: pin}, {ReproductionSHA256: pin},
	} {
		bad.Name, bad.Purpose, bad.SwarmID, bad.CallerConvID = "bad", "conflicting requirements", f.id, f.coordConv
		bad.CounterexampleSHA256 = pin
		_, err := h.mgr.CreateTask(bad)
		wantErr(t, err)
	}
	parent := f.task("gate", "Evaluate suite", func(r *CreateTaskRequest) { r.CounterexampleSHA256 = pin })
	split := SplitTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: parent.Name, Reason: "split preparation",
		Subtasks: []CreateTaskRequest{
			{Name: "prepare", Purpose: "Collect evidence", CounterexampleSHA256: pin},
			{Name: "check", Purpose: "Replay evidence", DependsOn: []PendingTaskDep{{TaskName: "prepare", Outcome: nex.TaskAccepted, Slot: "output"}}},
		},
	}
	_, err := h.mgr.SplitTask(split)
	wantErr(t, err, "original verification policy")
	split.Subtasks[0].CounterexampleSHA256 = ""
	split.Subtasks[1].CounterexampleSHA256 = nex.Hash("wrong pin")
	_, err = h.mgr.SplitTask(split)
	wantErr(t, err, "original verification policy")
	split.Subtasks[1].CounterexampleSHA256 = pin
	_, err = h.mgr.SplitTask(split)
	noErr(t, err)
	replacement := f.state().Tasks["check"]
	wantEq(t, replacement.CounterexampleSHA256, pin)
	wantTrue(t, slices.Equal(replacement.Outputs, []string{"output", "counterexample"}), "split lost the evidence slot")
}
