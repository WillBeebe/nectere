package swarm

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	specwitness "github.com/WillBeebe/speculum/witness"
	"github.com/WillBeebe/vestigium"
)

func TestSwarmReproductionBinding(t *testing.T) { signedReproduction(t) }

func signedReproduction(t *testing.T) methodFixture {
	t.Helper()
	now := time.Now().UTC().Add(-time.Minute)
	dir := t.TempDir()
	t.Setenv("NECTERE_REPRODUCTION_DIR", dir)
	owner, err := nex.NewIdentity()
	noErr(t, err, "owner")
	witness, err := nex.NewIdentity()
	noErr(t, err, "witness")
	a, err := owner.Public()
	noErr(t, err, "owner public")
	b, err := witness.Public()
	noErr(t, err, "witness public")
	pair := specwitness.Pair{Schema: "tessera/pair/v1", Owner: a, Witness: b}
	inputs := specwitness.Inputs{Source: nex.Hash("source"), Recipe: nex.Hash("recipe")}
	packet, err := specwitness.Issue(pair, inputs, owner, now)
	noErr(t, err, "issue")
	p := reproduction.Policy{Pair: pair, Inputs: inputs, OwnerID: a.ID(), WitnessID: b.ID(), Request: packet}
	staged, err := reproduction.Stage(t.Context(), dir, p, nil, "", "", now, portus.Options{})
	noErr(t, err, "stage")
	pin := staged.ReproductionSHA256
	h := newTestHarness(t)
	f := h.initSwarm("conv-reproduction", "Reproduction", "Check signed results")
	worker := f.spawn("builder", RoleWorker, "pro-max")
	reviewer := f.spawn("reviewer", RoleVerifier, "pro")
	for _, bad := range []string{"../escape", strings.Repeat("a", 64)} {
		_, err = h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "bad", Purpose: "no policy", ReproductionSHA256: bad})
		wantErr(t, err)
	}
	task := f.task("build", "Reproduce release", func(r *CreateTaskRequest) {
		r.ReproductionSHA256 = pin
		r.Witnesses = []string{"reviewer"}
	})
	wantTrue(t, slices.Equal(task.Outputs, []string{"output", reproductionSlot}), "outputs %v", task.Outputs)
	f.claim("build", "builder", func(r *ClaimTaskRequest) { r.Witness = "reviewer" })
	req := ReportWorkRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: "build", Content: "verified"}
	_, err = h.mgr.ReportWork(req)
	wantErr(t, err)
	job, err := specwitness.Open(pair, inputs, packet, now)
	noErr(t, err, "open")
	left, right := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	for _, path := range []string{left, right} {
		noErr(t, os.WriteFile(path, []byte("release"), 0600), "build")
	}
	ra, err := job.Respond(specwitness.Owner, owner, left, now)
	noErr(t, err, "owner reply")
	rb, err := job.Respond(specwitness.Witness, witness, right, now)
	noErr(t, err, "witness reply")
	_, err = reproduction.Stage(t.Context(), dir, p, &reproduction.Evidence{Owner: &ra, Witness: &rb}, left, right, now, portus.Options{})
	noErr(t, err, "publish")
	for _, fake := range []ReportWorkRequest{
		{Slot: reproductionSlot}, {AdditionalSlots: map[string]string{reproductionSlot: "forged"}},
	} {
		bad := req
		bad.Slot, bad.AdditionalSlots = fake.Slot, fake.AdditionalSlots
		_, err = h.mgr.ReportWork(bad)
		wantErr(t, err)
	}
	_, err = h.mgr.ReportWork(req)
	wantErr(t, err) // An unrelated deliverable cannot borrow a valid proof.
	req.Content = "sha256:" + ra.Payload.ArtifactSHA256
	reported, err := h.mgr.ReportWork(req)
	noErr(t, err, "report")
	ls := f.live()
	ref := reported.Artifacts[reproductionSlot]
	output, err := ls.artifacts.GetVerified(reported.Artifacts["output"])
	noErr(t, err, "read binary")
	wantEq(t, string(output), "release", "returned binary")
	proof, err := ls.artifacts.GetVerified(ref)
	noErr(t, err, "read proof")
	wantTrue(t, json.Valid(proof) && ref.MediaType == "application/json", "wrong proof format")
	wantErr(t, checkMethodAcceptance(ls, reported, now.Add(25*time.Hour)))
	f.review(reviewer.ConversationID, "build", false, "checked reproduction")
	// The worker report and human-readable review cannot override changed files.
	artifact := filepath.Join(dir, pin, "witness")
	noErr(t, os.WriteFile(artifact, []byte("tampered"), 0600), "change after report")
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "build", Outcome: "accept", Reason: "test"})
	wantErr(t, err)
	noErr(t, os.WriteFile(artifact, []byte("release"), 0600), "restore")
	final := f.resolve("build", "accept", "verified")
	wantEq(t, final.Outcome, nex.TaskAccepted, "outcome")
	graph, err := vestigium.Load(filepath.Join(ls.dir, "vestigium.json"))
	noErr(t, err, "load graph")
	claim, ok := graph.Get("task-" + final.TaskID)
	wantTrue(t, ok && claim.EvidenceSHA256 == final.ResultHash, "missing or wrong handoff pin")
	data, err := os.ReadFile(filepath.Join(ls.dir, "reports", final.ResultHash+".json"))
	noErr(t, err, "read Legatus report")
	var report struct {
		Schema, Status string
		Result         struct {
			ResultHash string `json:"result_hash"`
			Vestigium  string
		}
	}
	noErr(t, json.Unmarshal(data, &report), "decode Legatus report")
	wantTrue(t, report.Schema == "agent-report/v1" && report.Status == "ok" && report.Result.ResultHash == final.ResultHash && report.Result.Vestigium == "recorded", "unexpected report %s", data)
	wantTrue(t, !strings.Contains(string(data), dir) && !strings.Contains(string(data), task.Purpose), "report included private input")
	wantTrue(t, slices.ContainsFunc(final.Result.Artifacts, func(a nex.TaskArtifact) bool { return a.Slot == reproductionSlot && a.Digest == ref.Digest }), "missing proof digest")
	return exportMethodFixture(t, ls, task, final, pin, proof)
}
