package swarm

import (
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Only the language service and the interview analysis are fixtures. The planner,
// task scheduler, witnesses, artifact store and signed handoffs use the real manager.
func TestCogitamusExecution(t *testing.T) {
	const goal = "Compare two journal formats, then recommend one for archiving recorded interviews"
	f := newTestHarness(t).initSwarm("coord-archive", "Interview archive", goal, func(r *InitSwarmRequest) {
		r.Planner = "cogitamus"
		r.GuidedReview = true
	})
	worker := f.spawn("archivist", RoleWorker, "")
	reviewer := f.spawn("editor", RoleVerifier, "")

	// No task declarations or dependency hints come from the test.
	blocked := ""
	for name, task := range f.snap.Tasks {
		wantTrue(t, task.PlanRegistered && task.TaskID != "", "unregistered task %q", name)
		wantTrue(t, task.ReadOnly && len(task.OwnedPaths) == 0, "writable task %q", name)
		if len(task.PendingDeps) != 0 {
			wantEq(t, task.Status, TaskStatusWaitingDeps, name)
			blocked = name
		}
	}
	wantTrue(t, blocked != "", "goal produced no dependent work")
	_, err := f.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: blocked,
	})
	wantErr(t, err, "upstream dependencies")

	// Follow the store's runnable frontier rather than the planner's output order.
	results := make(map[string]string)
	for len(results) < len(f.snap.Tasks) {
		ready, err := f.mgr.ReadyTasks(f.id)
		noErr(t, err, "ReadyTasks")
		wantTrue(t, len(ready) > 0, "DAG stalled after %d handoffs", len(results))
		name := ready[0]
		task := f.snap.Tasks[name]
		wantTrue(t, task != nil && results[name] == "", "unexpected ready task %q", name)
		claimed := f.selfClaim(name, worker.Name)
		wantEq(t, claimed.TaskID, task.TaskID, name)
		wantEq(t, len(claimed.RequiredWitnesses), 1, name)
		wantEq(t, claimed.RequiredWitnesses[0], reviewer.Name, name)
		wantEq(t, len(claimed.PinnedDeps), len(task.PendingDeps), name)
		for i, dep := range task.PendingDeps {
			pin := claimed.PinnedDeps[i]
			wantEq(t, pin.TaskID, f.snap.Tasks[dep.TaskName].TaskID, name)
			wantTrue(t, results[dep.TaskName] != "", "%q unlocked before %q", name, dep.TaskName)
			raw, err := f.mgr.GetArtifact(f.id, pin.Digest)
			noErr(t, err, "read input", dep.TaskName)
			wantEq(t, string(raw), results[dep.TaskName], "upstream artifact", name)
		}

		content := name + "\nMarkdown is easy to annotate. JSON Lines preserves structured timecodes."
		if len(task.PendingDeps) > 0 {
			content += " Choose JSON Lines for the timestamped archive and render Markdown for readers."
		}
		final := f.complete(name, worker.Name, reviewer.Name, content)
		wantEq(t, final.Outcome, nex.TaskAccepted, name)
		results[name] = content
	}

	proofs := f.verifyProofs(false)
	wantTrue(t, proofs.AllVerified && proofs.GoalPlanVerified, "proof verification failed: %+v", proofs.Items)
	wantEq(t, proofs.PlanHead, f.snap.NexumPlanHead, "original signed plan")
	handoffs := 0
	for _, item := range proofs.Items {
		if item.Kind == "task_handoff" {
			wantTrue(t, item.Verified && item.Artifacts > 0, "unverified handoff for %q", item.Name)
			wantEq(t, item.ID, f.snap.Tasks[item.Name].TaskID, item.Name)
			handoffs++
		}
	}
	wantEq(t, handoffs, len(f.snap.Tasks), "verified handoffs")
}
