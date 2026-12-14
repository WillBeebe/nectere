package swarm

import (
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Keep the externally supplied pins separate from the exported signed handoff.
type methodFixture struct {
	handoff                              nex.TaskHandoff
	taskID, resultHash, criteria, policy string
	proof                                []byte
}

func exportMethodFixture(t *testing.T, ls *liveSwarm, task, final *TaskRecord, pin string, proof []byte) methodFixture {
	t.Helper()
	stores, _, release, err := ls.residency.Acquire()
	noErr(t, err, "stores")
	defer release()
	claim, sig, ok := ls.vault.Claim(final.ProtocolID)
	wantTrue(t, ok, "missing signed claim")
	handoff, err := stores.Coordination.ExportHandoff(claim, sig)
	noErr(t, err, "export signed handoff")
	_, err = nex.VerifyTaskHandoff(handoff, task.TaskID, final.ResultHash)
	noErr(t, err, "offline verify handoff")
	view, err := nex.VerifyProtocolBundle(handoff.Protocol, final.ProtocolID, final.ProtocolHead)
	noErr(t, err, "offline verify protocol")
	wantEq(t, view.Report.Manifest.MethodHash, taskMethod(task).hash(), "method")
	wantEq(t, handoff.Task.AcceptanceHash, taskAcceptanceHash(task), "terms")
	wantTrue(t, handoff.Task.AcceptanceHash != nex.Hash(task.AcceptanceCriteria), "legacy terms")
	return methodFixture{handoff, task.TaskID, final.ResultHash, task.AcceptanceCriteria, pin, proof}
}
