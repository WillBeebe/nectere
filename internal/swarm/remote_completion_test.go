package swarm

import (
	"encoding/json"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestRemoteCompletionReceiptBindsSignedGenerationAndActor(t *testing.T) {
	f := newCollabFix(t, false, 2)
	f.spawn("worker", RoleWorker, "flash-lite")
	f.spawn("first", RoleVerifier, "opus-high")
	f.spawn("second", RoleVerifier, "hydrogen-high")
	f.task("remote", "receipt adoption", func(r *CreateTaskRequest) { r.Witnesses = []string{"first", "second"} })
	f.claim("remote", "worker")
	task := f.state().Tasks["remote"]
	if _, err := f.mgr.RemoteCompletionReceipt(f.id, "worker", "remote", task.Generation, "task_dispatch", task.TaskID); err == nil {
		t.Fatal("unreported task treated as complete")
	}
	f.report("worker", "remote", "signed completed artifact")
	raw, err := f.mgr.RemoteCompletionReceipt(f.id, "worker", "remote", task.Generation, "task_dispatch", task.TaskID)
	noErr(t, err, "report receipt")
	var saved struct{ Proof nex.ProtocolBundle }
	noErr(t, json.Unmarshal(raw, &saved), "decode receipt")
	if len(saved.Proof.Events) == 0 {
		t.Fatal("missing signed protocol evidence")
	}
	if _, err := nex.VerifyProtocolBundle(saved.Proof, task.ProtocolID, saved.Proof.Events[len(saved.Proof.Events)-1].ReceiptHash); err != nil {
		t.Fatal(err)
	}
	for _, args := range []struct {
		member string
		gen    uint64
		taskID string
	}{{"first", task.Generation, task.TaskID}, {"worker", task.Generation + 1, task.TaskID}, {"worker", task.Generation, "different-task"}} {
		if _, err := f.mgr.RemoteCompletionReceipt(f.id, args.member, "remote", args.gen, "task_dispatch", args.taskID); err == nil {
			t.Fatalf("wrong identity/generation adopted: %+v", args)
		}
	}
	f.review("first", "remote", false, "verified")
	if _, err := f.mgr.RemoteCompletionReceipt(f.id, "first", "remote", task.Generation, "review_request", task.TaskID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.mgr.RemoteCompletionReceipt(f.id, "second", "remote", task.Generation, "review_request", task.TaskID); err == nil {
		t.Fatal("unsubmitted witness adopted another witness receipt")
	}
}
