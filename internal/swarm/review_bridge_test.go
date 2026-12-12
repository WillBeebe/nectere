package swarm

import (
	"reflect"
	"strings"
	"testing"
)

func TestWitnessChallengeRespectsTaskReservation(t *testing.T) {
	f := newCollabFix(t, false, 2)
	f.spawn("worker", RoleWorker, "flash-lite")
	witness := f.spawn("first", RoleVerifier, "opus-high")
	f.spawn("second", RoleVerifier, "hydrogen-high")
	f.task("split", "review reservation", func(r *CreateTaskRequest) { r.Witnesses = []string{"first", "second"} })
	f.claim("split", "worker")
	f.report("worker", "split", "work to review")
	f.review("first", "split", false, "approved")
	f.review("second", "split", true, "needs changes")
	before := f.state().Tasks["split"]
	live := f.live()
	live.mu.Lock()
	token, owned, err := live.acquireTaskOpLocked("split", 0)
	live.mu.Unlock()
	noErr(t, err, "reserve task")
	t.Cleanup(func() {
		live.mu.Lock()
		live.releaseTaskOpLocked("split", token, owned)
		live.mu.Unlock()
	})

	req := WitnessReviewRequest{SwarmID: f.id, CallerConvID: witness.ConversationID, TaskName: "split", ChallengeAssessment: "confirmed after discussion"}
	if _, err := f.mgr.WitnessReview(req); err == nil || !strings.Contains(err.Error(), "another operation already in progress") {
		t.Fatalf("challenge bypassed active task reservation: %v", err)
	}
	if after := f.state().Tasks["split"]; !reflect.DeepEqual(after, before) {
		t.Fatalf("rejected challenge mutated task: before=%+v after=%+v", before, after)
	}
	live.mu.Lock()
	held := live.aggregate.TaskOperationToken("split")
	live.releaseTaskOpLocked("split", token, owned)
	live.mu.Unlock()
	if held != token {
		t.Fatalf("challenge released another operation's reservation: got %d, want %d", held, token)
	}

	after, err := f.mgr.WitnessReview(req)
	noErr(t, err, "challenge after reservation release")
	if after.ChallengeCount != 1 || after.Reviews[0].ChallengeAssessment != req.ChallengeAssessment || after.ProtocolHead != before.ProtocolHead || after.AttemptHeight != before.AttemptHeight {
		t.Fatalf("challenge amendment changed protocol or lost exchange: %+v", after)
	}
	live.mu.Lock()
	held = live.aggregate.TaskOperationToken("split")
	live.mu.Unlock()
	if held != 0 {
		t.Fatalf("completed challenge leaked its reservation: %d", held)
	}
}
