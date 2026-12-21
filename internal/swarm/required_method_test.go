package swarm

import (
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Keep the externally supplied pins separate from the exported signed handoff.
type methodFixture struct {
	handoff          nex.TaskHandoffV3
	pins             nex.TaskHandoffV3Pins
	criteria, policy string
	proof            []byte
}

func exportMethodFixture(t *testing.T, ls *liveSwarm, task, final *TaskRecord, pin string, proof []byte) methodFixture {
	t.Helper()
	stores, _, release, err := ls.residency.Acquire()
	noErr(t, err, "stores")
	defer release()
	claim, ok := ls.vault.ClaimV3(final.ProtocolID)
	wantTrue(t, ok, "missing signed V3 claim")
	sodCtx := nex.TrustedSoDContextV3{RequireCausalSoD: claim.RequireCausalSoD}
	handoff, err := stores.Coordination.ExportHandoffV3(claim, final.ProtocolHead, sodCtx)
	noErr(t, err, "export signed V3 handoff")
	pins := nex.TaskHandoffV3Pins{
		ExpectedTaskID:     task.TaskID,
		ExpectedResultHash: final.ResultHash,
		ExpectedAuthority:  claim.AuthorityID,
		SoDContext:         sodCtx,
	}
	_, _, err = nex.VerifyTaskHandoffV3(handoff, pins)
	noErr(t, err, "offline verify V3 handoff")
	wantTrue(t, handoff.Terminal.Manifest != nil, "expected terminal manifest")
	wantEq(t, handoff.Terminal.Manifest.MethodHash, taskMethod(task).hash(), "method")
	wantEq(t, handoff.Task.AcceptanceHash, taskAcceptanceHash(task), "terms")
	wantTrue(t, handoff.Task.AcceptanceHash != nex.Hash(task.AcceptanceCriteria), "legacy terms")
	return methodFixture{handoff: handoff, pins: pins, criteria: task.AcceptanceCriteria, policy: pin, proof: proof}
}
