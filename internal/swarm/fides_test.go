package swarm

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidescli"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestFidesStandingAcrossSwarmProofExports(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-fides", "Fides", "Verify a finalized task offline")
	worker := f.spawn("worker1", RoleWorker, "")
	witness := f.spawn("reviewer1", RoleVerifier, "")
	task := f.task("check", "Check the release", roTask)
	f.claim(task.Name, worker.Name, func(r *ClaimTaskRequest) { r.Witness = witness.Name })
	final := f.complete(task.Name, worker.Name, witness.Name, "release checked")
	wantTrue(t, final.Result != nil, "missing finalized task result")

	dir := t.TempDir()
	writeJSON := func(name string, value any) string {
		t.Helper()
		path := filepath.Join(dir, name)
		data, err := json.Marshal(value)
		noErr(t, err, name)
		noErr(t, os.WriteFile(path, data, 0o600), name)
		return path
	}
	// Pin enrollment, declaration and settlement independently of both exports.
	pinsPath := writeJSON("pins.json", fides.Pins{
		SubjectID: worker.PublicID,
		Handoffs:  []fides.HandoffPin{{TaskID: task.TaskID, ResultHash: nex.Hash(*final.Result)}},
	})
	bundle, err := h.mgr.ExportSwarmProofs(ExportProofsRequest{SwarmID: f.id})
	noErr(t, err, "ExportSwarmProofs")
	exportPath := writeJSON("export.json", bundle)
	report, err := h.mgr.VerifySwarmProofs(f.id, true)
	noErr(t, err, "VerifySwarmProofs")
	rawPath := writeJSON("raw.json", report)

	var out bytes.Buffer
	noErr(t, fidescli.Run([]string{"compute", "--pins", pinsPath, "--proofs", exportPath}, &out), "compute")
	var standing fides.Standing
	noErr(t, json.Unmarshal(out.Bytes(), &standing), "decode standing")
	wantEq(t, standing.SubjectID, worker.PublicID, "worker")
	wantEq(t, standing.Accepted, 1, "accepted attempts")
	wantTrue(t, slices.Equal(standing.WitnessIDs, []string{witness.PublicID}), "unexpected witnesses %v", standing.WitnessIDs)

	standingPath := filepath.Join(dir, "standing.json")
	noErr(t, os.WriteFile(standingPath, out.Bytes(), 0o600))
	out.Reset()
	noErr(t, fidescli.Run([]string{"verify", "--standing", standingPath, "--pins", pinsPath, "--proofs", rawPath}, &out), "verify")
	wantEq(t, out.String(), "verified\n")
}

// Each swarm enrolls a different local key under the same display name.
// Only the two goal-specific countersignatures allow the histories to merge.
func TestFidesLocalSwarmPortability(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	principal, err := nex.NewIdentity()
	noErr(t, err)
	pub, err := principal.Public()
	noErr(t, err)
	observer, err := nex.NewIdentity()
	noErr(t, err)
	pins := fides.Pins{SubjectID: pub.ID()}
	var receipts fides.Receipts
	for _, name := range []string{"first", "second"} {
		f := h.initSwarm("coord-"+name, name, "Check an independent release")
		w := f.spawn("builder", RoleWorker, "")
		v := f.spawn("reviewer", RoleVerifier, "")
		task := f.task("check", "Check the release", roTask)
		f.claim(task.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
		final := f.complete(task.Name, w.Name, v.Name, "verified")
		wantTrue(t, final.Result != nil, "missing task result")
		pins.Handoffs = append(pins.Handoffs, fides.HandoffPin{TaskID: task.TaskID, ResultHash: nex.Hash(*final.Result)})
		bundle, err := h.mgr.ExportSwarmProofs(ExportProofsRequest{SwarmID: f.id})
		noErr(t, err)
		wantEq(t, len(bundle.TaskHandoffs), 1)
		proof := bundle.TaskHandoffs[0].Handoff
		receipts.Handoffs = append(receipts.Handoffs, proof)
		var worker nex.Public
		for _, p := range proof.Spec.Participants {
			if p.ID() == w.PublicID {
				worker = p
			}
		}
		proposal, err := fides.ProposeBinding(principal, worker, proof.Task.GoalID)
		noErr(t, err)
		binding, err := h.mgr.AcceptFidesBinding(f.id, w.Name, pub.ID(), proposal)
		noErr(t, err)
		pins.BindingHashes = append(pins.BindingHashes, nex.Hash(binding))
		receipts.Bindings = append(receipts.Bindings, binding)
	}
	wantTrue(t, receipts.Bindings[0].Worker.ID() != receipts.Bindings[1].Worker.ID(), "expected different worker keys")
	a, err := fides.IssueAttestation(pins, receipts, nex.Hash("both releases through closeout"), 1, observer)
	noErr(t, err)
	pin := a.Pin()
	receipts.Attestation, pins.Attestation = &a, &pin
	standing, err := fides.ComputeStanding(pins, receipts)
	noErr(t, err)
	wantEq(t, standing.Accepted, 2)
	wantEq(t, standing.Coverage, fides.Attested)
	wantEq(t, len(standing.WitnessIDs), 2)
	noErr(t, fides.VerifyStanding(standing, pins, receipts))
	pins.BindingHashes, receipts.Bindings = pins.BindingHashes[:1], receipts.Bindings[:1]
	_, err = fides.ComputeStanding(pins, receipts)
	wantTrue(t, err != nil, "omitted one worker binding without losing the completeness claim")
}
