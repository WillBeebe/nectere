package swarm

import (
	"context"
	"errors"
	"slices"
	"testing"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestReportJournalReceiptlessRecoveryAndUnknownFence(t *testing.T) {
	for _, mode := range []string{"committed", "not_committed", "stale_generation"} {
		t.Run(mode, func(t *testing.T) {
			enableClaimJournal(t, StoreBackendSQLite)
			f := newReportJournalFixture(t)
			ls := f.live()
			ls.mu.Lock()
			task := cloneTask(ls.aggregate.Task("task"))
			member := cloneMember(ls.aggregate.Member("worker"))
			pub, ok, err := ls.vault.PublicKey("worker")
			ls.mu.Unlock()
			if err != nil || !ok {
				t.Fatalf("worker public identity: %v", err)
			}
			adapter := commitment.ReportAdapter{Artifacts: ls.artifacts, Signer: memberSigner{ls.vault, "worker"}}
			artifacts, err := adapter.StoreArtifacts(lifecycle.ReportArtifactCommand{Content: "durable result"})
			noErr(t, err, "stage report")
			command := lifecycle.ReportCommit{TaskName: task.Name, ProtocolID: task.ProtocolID, Scope: task.Scope, Slot: task.Outputs[0], Purpose: task.Purpose, Expected: lifecycle.VersionOf(task), Height: task.AttemptHeight, Worker: pub, Outcome: nex.WorkCompleted, Artifacts: artifacts, AllowedSlots: slices.Clone(task.Outputs)}
			prepared, err := adapter.PrepareReportV3(command)
			noErr(t, err, "prepare report")
			cp := reportCheckpoint{Version: 1, Member: lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID}, Commit: command, Prepared: prepared, Transition: lifecycle.ReportTransition{Expected: command.Expected, Height: command.Height, Summary: "durable result", Slot: command.Slot, PrimaryArtifact: artifacts.Primary, ProtocolVersion: ProtocolVersionV3}}
			ls.mu.Lock()
			_, err = f.mgr.beginTaskJournalLocked(ls, reportOperationKind, "worker", "task", command.Expected, cp)
			ls.mu.Unlock()
			noErr(t, err, "report attempt checkpoint")
			if mode != "not_committed" {
				stores, _, release, err := ls.residency.Acquire()
				noErr(t, err, "report stores")
				adapter.Stores = stores
				_, err = adapter.CommitPreparedReportV3(command, prepared)
				release()
				noErr(t, err, "commit report before crash")
			}
			if mode == "stale_generation" {
				ls.mu.Lock()
				mutateTaskForTest(ls, "task", func(task *TaskRecord) { task.Generation++ })
				err = ls.persistDurableProjectionLocked()
				ls.mu.Unlock()
				noErr(t, err, "persist successor fence")
			}
			f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
			if mode == "committed" {
				assertRecoveredReport(t, f)
				return
			}
			record := onlyTaskJournalOperation(t, f, reportOperationKind)
			ls = f.live()
			ls.mu.RLock()
			held := ls.aggregate.TaskOperationToken("task")
			ls.mu.RUnlock()
			if record.Phase != state.OperationUnknown || held == 0 || f.state().Tasks["task"].ReportHash != "" {
				t.Fatalf("unverified report projected or unfenced: %+v held=%d", record, held)
			}
		})
	}
}

func newReportJournalFixture(t *testing.T) *swarmFixture {
	t.Helper()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("report-journal-coord", "report journal", "recover signed reports without repeating them", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false); r.AutoSettle = false })
	f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.spawn("witness", RoleVerifier, "sonnet", parked)
	f.task("task", "report checkpoint", func(r *CreateTaskRequest) { r.ReadOnly = true; r.Witnesses = []string{"witness"} })
	f.claim("task", "worker")
	stopSurgeryFixtureBackground(t, h.mgr)
	return f
}
func onlyTaskJournalOperation(t *testing.T, f *swarmFixture, kind string) state.OperationRecord {
	t.Helper()
	records, err := f.mgr.operationJournal.List(f.id)
	noErr(t, err, "list journal")
	records = slices.DeleteFunc(records, func(r state.OperationRecord) bool { return r.Kind != kind })
	if len(records) != 1 {
		t.Fatalf("%s records=%d", kind, len(records))
	}
	return records[0]
}

type reportProjectionFault struct {
	SwarmStateStore
	board, snapshot bool
}

func (f reportProjectionFault) AppendBoard(entry model.BoardEntry) error {
	if f.board && entry.Action == "work_reported" {
		return errors.New("injected report board failure")
	}
	return f.SwarmStateStore.AppendBoard(entry)
}
func (f reportProjectionFault) SaveDirty(s *model.SwarmSnapshot, d state.SwarmDirtySet) error {
	if s.Tasks["task"].ReportHash != "" {
		return errors.New("injected report dirty flush failure")
	}
	return f.SwarmStateStore.SaveDirty(s, d)
}
func (f reportProjectionFault) SaveSnapshotDurably(s *model.SwarmSnapshot) error {
	if f.snapshot && s.Tasks["task"].ReportHash != "" {
		return errors.New("injected report snapshot failure")
	}
	return f.SwarmStateStore.(state.DurableSnapshotWriter).SaveSnapshotDurably(s)
}
func (f reportProjectionFault) SyncBoard() error {
	return f.SwarmStateStore.(state.DurableBoardSync).SyncBoard()
}

func assertRecoveredReport(t *testing.T, f *swarmFixture) {
	t.Helper()
	record := onlyTaskJournalOperation(t, f, reportOperationKind)
	if record.Phase != state.OperationConfirmed {
		t.Fatalf("report not confirmed: %+v", record)
	}
	s := f.state()
	task := s.Tasks["task"]
	if task.Status != TaskStatusReported || task.ReportHash == "" || s.Members["worker"].TasksCompleted != 1 {
		t.Fatalf("report projection lost/duplicated: task=%+v member=%+v", task, s.Members["worker"])
	}
	stores, _, release, err := f.live().residency.Acquire()
	noErr(t, err, "report stores")
	defer release()
	rawSpec, rawTranscript, _, _, err := stores.Protocols.ExportSignedBytes(task.ProtocolID)
	noErr(t, err, "report proof")
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	noErr(t, err, "decode report proof spec")
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	noErr(t, err, "decode report proof transcript")
	noErr(t, nex.VerifyProtocolV3Transcript(spec, exec), "verify report proof transcript")
	reportCount := 0
	for _, st := range exec.Stages {
		if st.Report != nil {
			reportCount++
		}
	}
	if reportCount != 1 {
		t.Fatalf("report signed %d times", reportCount)
	}
	ls := f.live()
	ls.mu.Lock()
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: "task", Action: "work_reported"})
	held := ls.aggregate.TaskOperationToken("task")
	ls.mu.Unlock()
	noErr(t, err, "report board")
	if len(entries) != 1 || entries[0].Meta["operation_id"] != record.OperationID || held != 0 {
		t.Fatalf("report board/fence: entries=%+v held=%d", entries, held)
	}
	if task.ReviewSlotState == nil || task.ReviewSlotState.SubjectDigest == "" || len(task.ReviewSlotState.Slots) != 1 {
		t.Fatalf("report recovery missing ReviewSlotState: %+v", task.ReviewSlotState)
	}
	snap, err := f.mgr.ReviewPort().SnapshotReviews(context.Background(), evnectere.ReviewScope{SwarmID: f.id, TaskName: "task"})
	noErr(t, err, "SnapshotReviews after report recovery")
	if len(snap.Slots) != 1 || snap.Slots[0].Subject.SubjectDigest != task.ReviewSlotState.SubjectDigest {
		t.Fatalf("ReviewPort snapshot missing recovered subject: %+v", snap.Slots)
	}
	obs, err := f.mgr.ReviewPort().ObserveReviews(context.Background(), evnectere.ReviewScope{SwarmID: f.id, TaskName: "task"}, "")
	noErr(t, err, "ObserveReviews after report recovery")
	foundOpened := false
	for _, ev := range obs.Events {
		if ev.Kind == evnectere.EventSlotOpened && ev.Subject.TaskName == "task" {
			foundOpened = true
		}
	}
	if !foundOpened {
		t.Fatalf("expected EventSlotOpened on ReviewPort after report recovery, got %+v", obs.Events)
	}
}
func TestReportJournalDurableProjectionAndRestart(t *testing.T) {
	for _, backend := range []string{StoreBackendLocal, StoreBackendSQLite} {
		for _, fault := range []string{"none", "board", "snapshot"} {
			t.Run(backend+"/"+fault, func(t *testing.T) {
				enableClaimJournal(t, backend)
				f := newReportJournalFixture(t)
				if fault != "none" {
					ls := f.live()
					ls.mu.Lock()
					ls.stateStore = reportProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), board: fault == "board", snapshot: fault == "snapshot"}
					ls.mu.Unlock()
				}
				_, err := f.mgr.ReportWork(ReportWorkRequest{SwarmID: f.id, CallerConvID: f.conv("worker"), TaskName: "task", Content: "durable work report"})
				if fault == "none" {
					noErr(t, err, "report")
				} else {
					if !errors.Is(err, ErrReportOutcomeUnknown) {
						t.Fatalf("uncertain report acknowledged: %v", err)
					}
					record := onlyTaskJournalOperation(t, f, reportOperationKind)
					if record.Phase != state.OperationUnknown || len(record.LastVerifiedReceipt) == 0 {
						t.Fatalf("missing report receipt: %+v", record)
					}
				}
				f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
				assertRecoveredReport(t, f)
				if !f.state().Tasks["task"].ReportModelStable {
					t.Fatal("report recovery lost the original model attribution")
				}
				f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
				assertRecoveredReport(t, f)
			})
		}
	}
}
