package swarm

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/concordia"
	"github.com/WillBeebe/nectere/v2/internal/aggregation"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSwarmSignedAggregationBinding(t *testing.T) { signedAggregation(t) }

func signedAggregation(t *testing.T) methodFixture {
	t.Helper()
	study := concordia.StudyDefinition{Schema: concordia.StudySchema, StudyID: "swarm-study", MetricName: "latency", ValueColumn: "value", DecimalPlaces: 2, Unit: "ms", MinSamplesPerLab: 1, MinLabs: 2}
	definition, err := study.Digest()
	noErr(t, err, "study digest")
	keys := concordia.Keyring{Schema: concordia.KeyringSchema}
	var summaries []concordia.LabSummary
	for i, id := range []string{"lab-a", "lab-b"} {
		seed := make([]byte, ed25519.SeedSize)
		seed[0] = byte(i + 1)
		private := ed25519.NewKeyFromSeed(seed)
		public := private.Public().(ed25519.PublicKey)
		keys.Labs = append(keys.Labs, concordia.PinnedLabKey{LabID: id, KeyID: concordia.PublicKeyID(public), PublicKey: base64.StdEncoding.EncodeToString(public)})
		s := concordia.LabSummary{Schema: concordia.SummarySchema, StudyID: study.StudyID, DefinitionDigest: definition, LabID: id, Count: int64(i + 1), SumScaled: int64((i + 1) * 200), DecimalPlaces: 2, CreatedAt: "2026-12-13T12:00:00Z"}
		noErr(t, s.Sign(private), "sign summary")
		summaries = append(summaries, s)
	}
	makeInput := func(rows []concordia.LabSummary) []byte {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"schema": aggregation.InputSchema, "study": study, "keyring": keys, "summaries": rows})
		noErr(t, err, "encode input")
		return raw
	}
	empty := makeInput([]concordia.LabSummary{})
	partial := makeInput(summaries[:1])
	input := makeInput(summaries)
	staged, err := aggregation.Aggregate(empty)
	noErr(t, err, "approve policy")
	var stagedReport struct {
		Result struct {
			Pin string `json:"aggregation_sha256"`
		} `json:"result"`
	}
	noErr(t, json.Unmarshal(staged, &stagedReport), "parse pin")
	pin := stagedReport.Result.Pin
	wantTrue(t, len(pin) == 64, "invalid pin %q", pin)
	expected, err := aggregation.Verified(input, pin)
	noErr(t, err, "verified aggregate")
	h := newTestHarness(t)
	f := h.initSwarm("conv-aggregation", "Aggregation", "Verify signed summaries")
	worker := f.spawn("aggregator", RoleWorker, "pro-max")
	reviewer := f.spawn("reviewer", RoleVerifier, "pro")
	_, err = h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "invalid", Purpose: "bad pin", AggregationSHA256: "not-a-digest"})
	wantErr(t, err)
	task := f.task("aggregate", "Combine signed summaries", func(r *CreateTaskRequest) { r.AggregationSHA256 = pin; r.Witnesses = []string{"reviewer"} })
	wantTrue(t, slices.Equal(task.Outputs, []string{"output", aggregationSlot}), "outputs %v", task.Outputs)
	f.claim("aggregate", "aggregator", func(r *ClaimTaskRequest) { r.Witness = "reviewer" })
	req := ReportWorkRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: "aggregate", Content: string(input)}
	for _, fake := range []ReportWorkRequest{{Slot: aggregationSlot}, {AdditionalSlots: map[string]string{aggregationSlot: "forged"}}} {
		bad := req
		bad.Slot, bad.AdditionalSlots = fake.Slot, fake.AdditionalSlots
		_, err = h.mgr.ReportWork(bad)
		wantErr(t, err)
	}
	bad := req
	bad.Content = string(partial)
	_, err = h.mgr.ReportWork(bad)
	wantErr(t, err)
	tampered := append([]concordia.LabSummary(nil), summaries...)
	tampered[0].SumScaled++
	bad.Content = string(makeInput(tampered))
	_, err = h.mgr.ReportWork(bad)
	wantErr(t, err)
	// The same signed summaries under a changed valid keyring have a different policy pin.
	otherSeed := make([]byte, ed25519.SeedSize)
	otherSeed[0] = 3
	otherPub := ed25519.NewKeyFromSeed(otherSeed).Public().(ed25519.PublicKey)
	otherKeys := keys
	otherKeys.Labs = append(slices.Clone(keys.Labs), concordia.PinnedLabKey{LabID: "lab-c", KeyID: concordia.PublicKeyID(otherPub), PublicKey: base64.StdEncoding.EncodeToString(otherPub)})
	wrong, err := json.Marshal(map[string]any{"schema": aggregation.InputSchema, "study": study, "keyring": otherKeys, "summaries": summaries})
	noErr(t, err, "encode wrong policy")
	bad.Content = string(wrong)
	_, err = h.mgr.ReportWork(bad)
	wantErr(t, err)
	reported, err := h.mgr.ReportWork(req)
	noErr(t, err, "signed report")
	ls := f.live()
	proof, err := ls.artifacts.GetVerified(reported.Artifacts[aggregationSlot])
	noErr(t, err, "read proof")
	wantTrue(t, bytes.Equal(proof, input), "proof does not match reviewed input")
	output, err := ls.artifacts.GetVerified(reported.Artifacts["output"])
	noErr(t, err, "read aggregate")
	wantTrue(t, bytes.Equal(output, expected), "wrong aggregate output")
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
	h := newTestHarness(t)
	f := h.initSwarm("conv-terms", "Terms", "Preserve required methods")
	pin := nex.Hash("trusted study")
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
	wantEq(t, spec.AcceptanceHash, nex.Hash([4]string{"nex/required-method/v1", nex.Hash(criteria), method, aggregationSlot}), "revised terms")
	wantTrue(t, slices.Equal(spec.Outputs, []string{"output", aggregationSlot}), "lost evidence slot")
}
