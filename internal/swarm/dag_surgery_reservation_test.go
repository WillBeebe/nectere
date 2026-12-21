package swarm

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Pause the real SQLite commitment writer, not a mock task transition. The
// independent transaction holds only the database writer lock: ls.mu remains
// available for competing commands and their operation-reservation checks.
func pauseSurgeryCommitmentDB(t *testing.T, h *testHarness, id string) func() {
	t.Helper()
	db, err := sql.Open("sqlite", h.sqlBackend().StateDBPath(id))
	noErr(t, err, "open commitment pause connection")
	conn, err := db.Conn(context.Background())
	noErr(t, err, "acquire commitment pause connection")
	_, err = conn.ExecContext(context.Background(), "BEGIN IMMEDIATE")
	noErr(t, err, "pause commitment writer")
	var once sync.Once
	release := func() {
		once.Do(func() { _, _ = conn.ExecContext(context.Background(), "ROLLBACK"); _ = conn.Close(); _ = db.Close() })
	}
	t.Cleanup(release)
	return release
}

func stopSurgeryFixtureBackground(t *testing.T, m *Manager) {
	t.Helper()
	// Keep a background projection flush from taking ls.mu while its SQLite
	// writer waits behind our deliberately paused commitment.
	m.flushCloseMu.Lock()
	if !m.flushStopped {
		m.flushStopped = true
		close(m.flushStop)
	}
	m.flushCloseMu.Unlock()
	<-m.flushDone
	m.asyncWG.Wait()
	m.FlushDirty()
}

func TestDAGSurgeryRejectsPausedCommitments(t *testing.T) {
	for _, phase := range []string{"claim", "report", "review"} {
		t.Run(phase, func(t *testing.T) {
			h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
			f := h.initSwarm("coord-"+phase, "operation fence", "preserve committed authority", func(r *InitSwarmRequest) {
				r.AutoDispatch = dagBoolPtr(false)
				r.AutoSettle = false
				r.ProtocolVersion = ProtocolVersionV3
				r.DefaultWitnessCount = 1
			})
			worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
			witness := f.spawn("witness", RoleVerifier, "opus-high", parked)
			f.task("task", "unchanged specification", func(r *CreateTaskRequest) { r.Witnesses = []string{"witness"}; r.ReadOnly = true })
			if phase != "claim" {
				f.claim("task", "worker")
			}
			if phase == "review" {
				f.report("worker", "task", "immutable report")
			}
			live := f.live()
			stores, _, releaseStores, err := live.residency.Acquire()
			noErr(t, err, "acquire fixture stores")
			defer releaseStores()
			planBefore, err := stores.Goals.View(f.state().NexumGoalID)
			noErr(t, err, "read initial GoalPlan")
			stopSurgeryFixtureBackground(t, h.mgr)
			resume := pauseSurgeryCommitmentDB(t, h, f.id)
			type result struct {
				task *TaskRecord
				err  error
			}
			completed := make(chan result, 1)
			go func() {
				var task *TaskRecord
				var err error
				switch phase {
				case "claim":
					task, err = h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Assignee: "worker", SuppressWake: true})
				case "report":
					task, err = h.mgr.ReportWork(ReportWorkRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, TaskName: "task", Content: "immutable report", Summary: "done"})
				case "review":
					task, err = h.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: witness.ConversationID, TaskName: "task", Assessment: "verified"})
				}
				completed <- result{task, err}
			}()
			// Release and join on every failure so no live commitment escapes the test.
			defer func() {
				resume()
				select {
				case <-completed:
				case <-time.After(10 * time.Second):
					t.Error("commitment did not stop after releasing SQLite pause")
				}
			}()
			deadline := time.Now().Add(5 * time.Second)
			for {
				live.mu.RLock()
				reserved := live.aggregate.TaskOperationToken("task") != 0
				live.mu.RUnlock()
				if reserved {
					break
				}
				select {
				case r := <-completed:
					completed <- r
					t.Fatalf("commitment returned before reservation was observed: %v", r.err)
				default:
				}
				if time.Now().After(deadline) {
					t.Fatal("commitment did not reserve task")
				}
				time.Sleep(time.Millisecond)
			}
			live.mu.RLock()
			before := cloneTask(live.aggregate.Task("task"))
			boardSeq := live.aggregate.BoardSeq()
			live.mu.RUnlock()
			type surgeryAttempt struct {
				name string
				run  func() error
			}
			attempts := []surgeryAttempt{
				{"delegate child", func() error {
					return h.mgr.RegisterRemoteDelegatedChild(f.id, "task", "racing-child")
				}},
				{"cancel", func() error {
					_, err := h.mgr.CancelTask(CancelTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Reason: "racing cancel", Cascade: true})
					return err
				}},
			}
			if phase == "claim" {
				attempts = append(attempts,
					surgeryAttempt{"hold", func() error {
						_, err := h.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task"})
						return err
					}},
					surgeryAttempt{"skip", func() error {
						_, err := h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Cascade: true})
						return err
					}},
					surgeryAttempt{"update", func() error {
						_, err := h.mgr.UpdateTask(UpdateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Purpose: dagStrPtr("racing revision")})
						return err
					}},
					surgeryAttempt{"rewire", func() error {
						_, err := h.mgr.RewireTask(RewireTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", ReplaceDependsOn: true})
						return err
					}},
					surgeryAttempt{"split", func() error {
						_, err := h.mgr.SplitTask(SplitTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Subtasks: []CreateTaskRequest{{Name: "replacement", Purpose: "racing split", ReadOnly: true}}})
						return err
					}},
				)
			}
			for _, attempt := range attempts {
				rejected := make(chan error, 1)
				go func() { rejected <- attempt.run() }()
				select {
				case err := <-rejected:
					if err == nil || !strings.Contains(err.Error(), "another operation already in progress") {
						t.Fatalf("%s did not reject reserved %s: %v", attempt.name, phase, err)
					}
				case <-time.After(2 * time.Second):
					resume()
					<-rejected
					t.Fatalf("%s reached blocking commitment/projection I/O before its reservation guard", attempt.name)
				}
			}
			live.mu.RLock()
			after := cloneTask(live.aggregate.Task("task"))
			afterSeq := live.aggregate.BoardSeq()
			live.mu.RUnlock()
			if !reflect.DeepEqual(before, after) || afterSeq != boardSeq {
				t.Fatalf("rejected surgery mutated task or board: before=%+v after=%+v seq=%d/%d", before, after, boardSeq, afterSeq)
			}
			resume()
			var done result
			select {
			case done = <-completed:
			case <-time.After(10 * time.Second):
				t.Fatal("reserved commitment did not finish")
			}
			completed <- done // Keep the deferred join idempotent.
			noErr(t, done.err, "original commitment completes")
			if done.task.LifecycleReceipt != nil || done.task.ResolutionOutcome == TaskStatusCancelled {
				t.Fatal("competing cancellation emitted lifecycle evidence")
			}
			goalAfter, err := stores.Goals.View(planBefore.Spec.ID())
			noErr(t, err, "read GoalPlan after commitment")
			if goalAfter.Head != planBefore.Head {
				t.Fatalf("rejected surgery changed GoalStore head: %s -> %s", planBefore.Head, goalAfter.Head)
			}
			protocol, err := stores.Protocols.View(done.task.ProtocolID)
			noErr(t, err, "read committed protocol")
			wantHead := protocol.TranscriptDigest
			if phase == "claim" {
				wantHead = protocol.SpecDigest
			}
			if wantHead != done.task.ProtocolHead {
				t.Fatalf("projection and commitment heads diverged: got %s want %s", done.task.ProtocolHead, wantHead)
			}
			want := map[string]string{"claim": TaskStatusActive, "report": TaskStatusReported, "review": TaskStatusReviewed}[phase]
			if done.task.Status != want {
				t.Fatalf("original %s ended in %q, want %q", phase, done.task.Status, want)
			}
		})
	}
}

func TestDAGSurgeryFencesDownstreamClosureBeforePlanRevision(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-closure", "closure fence", "reject before any GoalStore side effect", func(r *InitSwarmRequest) { r.AutoDispatch = dagBoolPtr(false) })
	f.task("root", "original")
	f.task("child", "depends on root", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "root", Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	f.task("grandchild", "depends on child", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "child", Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	live := f.live()
	live.mu.Lock()
	tok, owned, err := live.acquireTaskOpLocked("grandchild", 0)
	before := live.snapshotLocked()
	live.mu.Unlock()
	noErr(t, err, "reserve downstream")
	defer func() { live.mu.Lock(); live.releaseTaskOpLocked("grandchild", tok, owned); live.mu.Unlock() }()
	stores, _, release, err := live.residency.Acquire()
	noErr(t, err, "acquire stores")
	defer release()
	planBefore, err := stores.Goals.View(before.NexumGoalID)
	noErr(t, err, "read plan")
	_, err = h.mgr.UpdateTask(UpdateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "root", Purpose: dagStrPtr("must not commit")})
	if err == nil || !strings.Contains(err.Error(), `"grandchild" has another operation already in progress`) {
		t.Fatalf("did not fence transitive dependent: %v", err)
	}
	live.mu.RLock()
	after := live.snapshotLocked()
	live.mu.RUnlock()
	if !reflect.DeepEqual(before.Tasks, after.Tasks) || before.NexumPlanHead != after.NexumPlanHead || before.BoardSeq != after.BoardSeq {
		t.Fatal("rejected closure edit changed state")
	}
	planAfter, err := stores.Goals.View(before.NexumGoalID)
	noErr(t, err, "read unchanged plan")
	if !reflect.DeepEqual(planBefore, planAfter) {
		t.Fatal("rejected closure edit emitted a GoalStore revision")
	}
}
