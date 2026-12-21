package swarm

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

func enableClaimJournal(t *testing.T, backend string) {
	t.Helper()
	capabilities, err := json.Marshal(state.ReaderCapabilities())
	noErr(t, err, "marshal reader capability fixture")
	script := []byte("#!/bin/sh\nprintf '%s\\n' '" + string(capabilities) + "'\n")
	guard := filepath.Join(t.TempDir(), "rollback-reader")
	noErr(t, os.WriteFile(guard, script, 0700), "write pinned reader fixture")
	t.Setenv(statebackend.EnvOperationJournal, "1")
	t.Setenv(statebackend.EnvRollbackGuardBinary, guard)
	t.Setenv(statebackend.EnvRollbackGuardSHA256, state.OperationDigest(script))
	t.Setenv(statebackend.EnvStoreBackend, backend)
}

func newClaimJournalFixture(t *testing.T) *swarmFixture {
	t.Helper()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("claim-journal-coord", "claim journal", "durable claim recovery", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.task("task", "claim checkpoint", roTask)
	h.mgr.FlushDirty()
	return f
}

func onlyClaimOperation(t *testing.T, f *swarmFixture) state.OperationRecord {
	t.Helper()
	records, err := f.mgr.operationJournal.List(f.id)
	noErr(t, err, "list claim operations")
	if len(records) != 1 {
		t.Fatalf("got %d claim operations, want one", len(records))
	}
	return records[0]
}

func claimBoardEntries(t *testing.T, f *swarmFixture) []BoardEntry {
	t.Helper()
	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: "task", Action: "task_claimed"})
	noErr(t, err, "query claim board")
	return entries
}

func TestClaimJournalConfirmsOnlyAfterDurableProjection(t *testing.T) {
	for _, backend := range []string{StoreBackendLocal, StoreBackendSQLite} {
		t.Run(backend, func(t *testing.T) {
			enableClaimJournal(t, backend)
			f := newClaimJournalFixture(t)
			task, err := f.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Assignee: "worker", SuppressWake: true})
			noErr(t, err, "journaled claim")
			record := onlyClaimOperation(t, f)
			if record.Phase != state.OperationConfirmed || !slices.Contains(record.CompletedStages, "commitment") || !slices.Contains(record.CompletedStages, "projection") {
				t.Fatalf("claim acknowledged before required stages: %+v", record)
			}
			f = f.bind(f.h.reopen())
			after := f.state().Tasks["task"]
			if after.Generation != task.Generation || after.ProtocolID != task.ProtocolID || after.ProtocolHead != task.ProtocolHead || after.Status != TaskStatusActive {
				t.Fatalf("confirmed claim did not survive restart: %+v", after)
			}
			if entries := claimBoardEntries(t, f); len(entries) != 1 || entries[0].Meta["operation_id"] != record.OperationID {
				t.Fatalf("durable claim board mismatch: %+v", entries)
			}
		})
	}
}

type claimProjectionFault struct {
	SwarmStateStore
	board, snapshot bool
}

func (f claimProjectionFault) AppendBoard(entry model.BoardEntry) error {
	if f.board && entry.Action == "task_claimed" {
		return errors.New("injected claim board failure")
	}
	return f.SwarmStateStore.AppendBoard(entry)
}
func (f claimProjectionFault) SaveDirty(snapshot *model.SwarmSnapshot, dirty state.SwarmDirtySet) error {
	if f.snapshot && snapshot.Tasks["task"].Status == TaskStatusActive {
		return errors.New("injected claim snapshot failure")
	}
	return f.SwarmStateStore.SaveDirty(snapshot, dirty)
}
func (f claimProjectionFault) SaveSnapshotDurably(snapshot *model.SwarmSnapshot) error {
	if f.snapshot && snapshot.Tasks["task"].Status == TaskStatusActive {
		return errors.New("injected durable claim snapshot failure")
	}
	return f.SwarmStateStore.(state.DurableSnapshotWriter).SaveSnapshotDurably(snapshot)
}
func (f claimProjectionFault) SyncBoard() error {
	return f.SwarmStateStore.(state.DurableBoardSync).SyncBoard()
}

func TestClaimJournalRecoversReceiptAfterProjectionFailure(t *testing.T) {
	for _, backend := range []string{StoreBackendLocal, StoreBackendSQLite} {
		for _, fault := range []string{"board", "snapshot"} {
			t.Run(backend+"/"+fault, func(t *testing.T) {
				enableClaimJournal(t, backend)
				f := newClaimJournalFixture(t)
				ls := f.live()
				ls.mu.Lock()
				ls.stateStore = claimProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), board: fault == "board", snapshot: fault == "snapshot"}
				ls.mu.Unlock()
				_, err := f.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "task", Assignee: "worker", SuppressWake: true})
				if !errors.Is(err, ErrClaimOutcomeUnknown) {
					t.Fatalf("projection failure returned %v, want unknown", err)
				}
				record := onlyClaimOperation(t, f)
				if record.Phase != state.OperationUnknown || len(record.LastVerifiedReceipt) == 0 || slices.Contains(record.CompletedStages, "projection") {
					t.Fatalf("unknown committed claim lost receipt/checkpoint: %+v", record)
				}
				ls.mu.Lock()
				token := ls.aggregate.TaskOperationToken("task")
				if token == 0 || ls.aggregate.HeldTaskOperation("task") != record.OperationID {
					t.Fatal("unknown claim released task reservation")
				}
				ls.releaseTaskOpLocked("task", token, true)
				if ls.aggregate.TaskOperationToken("task") != token {
					t.Fatal("outer operation cleanup released durable hold")
				}
				ls.mu.Unlock()
				f = f.bind(f.h.reopen())
				recovered := onlyClaimOperation(t, f)
				if recovered.Phase != state.OperationConfirmed {
					t.Fatalf("receipt recovery did not confirm: %+v", recovered)
				}
				snap := f.state()
				after := snap.Tasks["task"]
				if after.ClaimModelSHA256 == "" || after.ClaimModelSHA256 != claimModelSHA256(snap.Members["worker"]) {
					t.Fatal("recovery lost the lease model fingerprint")
				}
				if after.Generation != 1 || after.Status != TaskStatusActive || after.Assignee != "worker" {
					t.Fatalf("receipt not projected: %+v", after)
				}
				if entries := claimBoardEntries(t, f); len(entries) != 1 {
					t.Fatalf("recovery duplicated/lost claim board: %+v", entries)
				}
				live := f.live()
				live.mu.Lock()
				held := live.aggregate.TaskOperationToken("task")
				live.mu.Unlock()
				if held != 0 {
					t.Fatal("verified recovery left its reservation held")
				}
			})
		}
	}
}

func TestClaimJournalDoesNotReplayReceiptlessDispatch(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newClaimJournalFixture(t)
	ls := f.live()
	ls.mu.Lock()
	task, member := ls.aggregate.Task("task"), ls.aggregate.Member("worker")
	pub, ok, err := ls.vault.PublicKey("worker")
	if err != nil || !ok {
		t.Fatalf("worker identity: %v", err)
	}
	cp := claimCheckpoint{Version: 1, Caller: RoleCoordinator,
		Member: lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID},
		Commit: lifecycle.ClaimCommit{TaskName: task.Name, TaskID: task.TaskID, GoalID: ls.aggregate.NexumGoalID(), Expected: lifecycle.VersionOf(task), Worker: pub}}
	ls.mu.Unlock()
	_, err = beginJournaledClaim(f.mgr.operationJournal, f.id, f.id, cp)
	noErr(t, err, "checkpoint dispatched claim without receipt")
	f = f.bind(f.h.reopen())
	record := onlyClaimOperation(t, f)
	if record.Phase != state.OperationUnknown || len(record.LastVerifiedReceipt) != 0 {
		t.Fatalf("receiptless dispatch status changed unsafely: %+v", record)
	}
	if task := f.state().Tasks["task"]; task.Generation != 0 || task.Status != TaskStatusUnclaimed {
		t.Fatalf("receiptless claim was replayed: %+v", task)
	}
	live := f.live()
	live.mu.Lock()
	held := live.aggregate.TaskOperationToken("task")
	_, _, claimErr := live.acquireTaskOpLocked("task", 0)
	live.mu.Unlock()
	if held == 0 || claimErr == nil {
		t.Fatal("receiptless claim admitted another task operation")
	}
}

func TestClaimJournalWorkStealingRetainsQuotaOnUnknown(t *testing.T) {
	for _, dispatch := range []bool{false, true} {
		t.Run(map[bool]string{false: "claim_next", true: "auto_dispatch"}[dispatch], func(t *testing.T) {
			enableClaimJournal(t, StoreBackendSQLite)
			f := newClaimJournalFixture(t)
			live := f.live()
			live.mu.Lock()
			live.stateStore = claimProjectionFault{SwarmStateStore: live.ensureStateStoreLocked(), board: true}
			mutateMetadataForTest(live, func(st *SwarmSnapshot) { st.AutoDispatch = dispatch })
			live.mu.Unlock()
			inFlight := func() int {
				n := 0
				for _, status := range f.mgr.bucketCtrl.AllStatuses() {
					n += status.InFlight
				}
				return n
			}
			before := inFlight()
			if dispatch {
				live.mu.Lock()
				wakes := f.mgr.autoDispatchUnlockedLocked(live, false)
				live.mu.Unlock()
				if len(wakes) != 0 {
					t.Fatal("unknown auto-dispatch emitted a wake")
				}
			} else {
				_, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv("worker"), SuppressWake: true})
				if !errors.Is(err, ErrClaimOutcomeUnknown) {
					t.Fatalf("work stealing error=%v", err)
				}
			}
			if got := inFlight(); got != before+1 {
				t.Fatalf("unknown claim quota=%d, want %d", got, before+1)
			}
			f.mgr.taskResources.ReleaseQuota(f.id, "task", 1, false)
			if got := inFlight(); got != before {
				t.Fatalf("retained quota did not belong to successor generation: got%d want%d", got, before)
			}
		})
	}
}

func TestClaimJournalMarkWaitPropagatesUnknown(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newClaimJournalFixture(t)
	live := f.live()
	live.mu.Lock()
	live.stateStore = claimProjectionFault{SwarmStateStore: live.ensureStateStoreLocked(), board: true}
	mutateMetadataForTest(live, func(st *SwarmSnapshot) { st.AutoDispatch = true })
	member := live.aggregate.Member("worker")
	member.LastReadSeq, member.LastSeenPromptSeq = live.aggregate.BoardSeq(), live.aggregate.BoardSeq()
	member.WaitingExplicit = false
	mutateMemberForTest(live, "worker", func(m *MemberRecord) { *m = *member })
	live.mu.Unlock()
	_, err := f.mgr.MarkWait(f.id, f.conv("worker"), WakeModeMentions)
	if !errors.Is(err, ErrClaimOutcomeUnknown) {
		t.Fatalf("MarkWait hid failed required persistence: %v", err)
	}
	if f.state().Members["worker"].WaitingExplicit {
		t.Fatal("MarkWait parked worker after ambiguous commitment")
	}
}
