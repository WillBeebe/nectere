//go:build !google3

package swarm

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
)

func TestLocalCoordinationTaskLifecycle(t *testing.T) {
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm("coord", "local changes", "verify before committing")
	worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
	tap, call, controller := tapLocalCoordination(t, f)
	coord, _, err := f.live().vault.PublicKey(RoleCoordinator)
	noErr(t, err, "coordinator key")

	// Check the independent receiver's proof, rather than just the presence
	// of metadata on the resulting board entry.
	check := func(board, op, action string) {
		t.Helper()
		body, frame, err := coordination.OpenWithReceipt(call, coord, controller, tap.last)
		noErr(t, err, "open "+op)
		var cmd localCommand
		noErr(t, json.Unmarshal(body, &cmd), "decode "+op)
		entries := boardEntriesWithAction(t, f, board)
		if len(entries) == 0 {
			t.Fatalf("no board entry for %s", board)
		}
		meta := entries[len(entries)-1].Meta
		if cmd.Op != op || cmd.Action != action || cmd.From != RoleCoordinator || cmd.SwarmID != f.id ||
			meta["fari_op"] != op || meta["fari_root"] != frame.Root || meta["fari_id"] != frame.ID || meta["fari_sender"] != coord.ID() {
			t.Fatalf("wrong %s command or receipt: %+v %+v", board, cmd, meta)
		}
	}
	reject := func(name string, submit func() error) {
		t.Helper()
		before := f.state()
		old := tap.count
		tap.alter = corruptLocalPacket
		err := submit()
		tap.alter = nil
		if err == nil || !strings.Contains(err.Error(), "local coordination") || tap.count != old+1 {
			t.Fatalf("%s should fail verification once: err=%v transfers=%d", name, err, tap.count-old)
		}
		after := f.state()
		if before.BoardSeq != after.BoardSeq || before.NexumPlanHead != after.NexumPlanHead || len(before.Tasks) != len(after.Tasks) {
			t.Fatalf("%s changed board or plan before verification", name)
		}
		for name, task := range before.Tasks {
			other := after.Tasks[name]
			if other == nil || task.Status != other.Status || task.SpecRevision != other.SpecRevision || task.Generation != other.Generation ||
				task.ProtocolHead != other.ProtocolHead || (task.Lease == nil) != (other.Lease == nil) {
				t.Fatalf("task %s changed before verification", name)
			}
		}
	}

	tasks := []CreateTaskRequest{
		{SwarmID: "other", CallerConvID: worker.ConversationID, Name: "one", Purpose: "first", ReadOnly: true},
		{SwarmID: f.id, CallerConvID: f.coordConv, Name: "two", Purpose: "second", ReadOnly: true},
	}
	if _, err := f.mgr.CreateTasksBatch(f.id, worker.ConversationID, tasks); err == nil || tap.count != 0 {
		t.Fatal("worker obtained a signature using the nested coordinator identity")
	}
	reject("create batch", func() error { _, err := f.mgr.CreateTasksBatch(f.id, f.coordConv, tasks); return err })
	_, err = f.mgr.CreateTasksBatch(f.id, f.coordConv, tasks)
	noErr(t, err, "create batch")
	check("tasks_batch_created", "task_create", "")
	body, err := coordination.Open(call, coord, controller, tap.last)
	noErr(t, err, "verify batch")
	var batch struct {
		Request struct {
			Tasks []CreateTaskRequest `json:"tasks"`
		} `json:"request"`
	}
	noErr(t, json.Unmarshal(body, &batch), "decode batch")
	if len(batch.Request.Tasks) != 2 || batch.Request.Tasks[0].CallerConvID != f.coordConv || batch.Request.Tasks[0].SwarmID != f.id || tasks[0].SwarmID != "other" {
		t.Fatal("batch did not bind nested tasks to the actual caller and swarm without mutating the input")
	}

	hold := HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "one", Reason: "waiting"}
	before := tap.count
	_, err = f.mgr.PreviewHoldTask(hold)
	noErr(t, err, "preview hold")
	wantEq(t, tap.count, before, "preview sent a mutation")
	reject("hold", func() error { _, err := f.mgr.HoldTask(hold); return err })
	_, err = f.mgr.HoldTask(hold)
	noErr(t, err, "hold task")
	check("task_held", "task_mutate", "hold")
	reject("resume", func() error { _, err := f.mgr.ResumeTask(hold); return err })
	_, err = f.mgr.ResumeTask(hold)
	noErr(t, err, "resume task")
	check("task_resumed", "task_mutate", "resume")
	update := UpdateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "one", ReadPaths: []string{}}
	reject("update", func() error { _, err := f.mgr.UpdateTask(update); return err })
	_, err = f.mgr.UpdateTask(update)
	noErr(t, err, "update task")
	check("task_updated", "task_mutate", "update")
	body, err = coordination.Open(call, coord, controller, tap.last)
	noErr(t, err, "verify clear request")
	var edit struct {
		Request map[string]json.RawMessage `json:"request"`
	}
	noErr(t, json.Unmarshal(body, &edit), "decode update")
	if string(edit.Request["read_paths"]) != "[]" || string(edit.Request["owned_paths"]) != "null" {
		t.Fatal("command failed to distinguish clearing paths from preserving paths")
	}
	reject("rewire", func() error {
		_, err := f.mgr.RewireTask(RewireTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "two", DependsOn: []PendingTaskDep{{TaskName: "one"}}})
		return err
	})
	reject("split", func() error {
		_, err := f.mgr.SplitTask(SplitTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "one", Subtasks: []CreateTaskRequest{{Name: "left", Purpose: "left", ReadOnly: true}, {Name: "right", Purpose: "right", ReadOnly: true}}})
		return err
	})
	skip := SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "one"}
	reject("skip", func() error { _, err := f.mgr.SkipTask(skip); return err })
	skip.SupersededBy = []string{"two"}
	reject("supersede", func() error { _, err := f.mgr.SupersedeTask(skip); return err })

	f.claim("one", worker.Name)
	cancel := CancelTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "one", Reason: "stop"}
	reject("cancel", func() error { _, err := f.mgr.CancelTask(cancel); return err })
	before = tap.count
	f.resolve("one", "cancel", "stop")
	wantEq(t, tap.count, before+1, "cancel through ResolveTask must be signed once")
	check("task_cancelled", "task_cancel", "cancel")

	f.claim("two", worker.Name)
	f.report(worker.Name, "two", "done")
	f.review(RoleCoordinator, "two", false, "verified")
	resolve := ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "two", Outcome: "accept", Reason: "accepted"}
	reject("resolve", func() error { _, err := f.mgr.ResolveTask(resolve); return err })
	_, err = f.mgr.ResolveTask(resolve)
	noErr(t, err, "resolve")
	check("task_finalized", "task_resolve", "accept")
}

func TestLocalCoordinationBlackboard(t *testing.T) {
	f := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm("coord", "local knowledge", "authenticate blackboard")
	worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
	tap, call, controller := tapLocalCoordination(t, f)
	req := PutBlackboardRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, ID: "finding", Kind: BlackboardKindFinding, Title: "Result", Body: "details", NotifyChannel: "contracts"}
	before := f.state().BoardSeq
	tap.alter = corruptLocalPacket
	if entry, err := f.mgr.PutBlackboardEntry(t.Context(), req); entry != nil || err == nil || !strings.Contains(err.Error(), "local coordination") {
		t.Fatalf("unexpected result for corrupted blackboard put: %v %v", entry, err)
	}
	items, err := f.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: f.id, CallerConvID: f.coordConv})
	noErr(t, err, "query empty blackboard")
	if len(items) != 0 || f.state().BoardSeq != before {
		t.Fatal("invalid command wrote a blackboard record or sent a notification")
	}
	tap.alter = nil
	entry, err := f.mgr.PutBlackboardEntry(t.Context(), req)
	noErr(t, err, "valid put")
	noErr(t, f.mgr.VerifyBlackboardChain(f.id), "verify blackboard chain")
	pub, _, err := f.live().vault.PublicKey(worker.Name)
	noErr(t, err, "worker public key")
	_, frame, err := coordination.OpenWithReceipt(call, pub, controller, tap.last)
	noErr(t, err, "open blackboard command")
	notices := boardEntriesWithAction(t, f, "blackboard_put")
	if entry.Author != worker.Name || len(notices) != 1 || notices[0].Digest != entry.EntrySHA256 || notices[0].Meta["fari_op"] != "blackboard_put" || notices[0].Meta["fari_id"] != frame.ID || notices[0].Meta["fari_root"] != frame.Root {
		t.Fatalf("blackboard entry or notification receipt mismatch: %+v %+v", entry, notices)
	}
}
