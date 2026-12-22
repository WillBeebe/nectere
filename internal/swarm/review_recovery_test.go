package swarm

import (
	"errors"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nexum/v3/nex"
)

func newReviewJournalFixture(t *testing.T) *swarmFixture {
	t.Helper()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("review-journal-coord", "review journal", "recover signed reviews without repeating them", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false); r.AutoSettle = false })
	f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.spawn("witness", RoleVerifier, "sonnet", parked)
	f.task("task", "review checkpoint", func(r *CreateTaskRequest) { r.ReadOnly = true; r.Witnesses = []string{"witness"} })
	f.claim("task", "worker")
	f.report("worker", "task", "completed work")
	stopSurgeryFixtureBackground(t, h.mgr)
	return f
}

func onlyReviewOperation(t *testing.T, f *swarmFixture) state.OperationRecord {
	t.Helper()
	records, err := f.mgr.operationJournal.List(f.id)
	noErr(t, err, "list review journal")
	var reviews []state.OperationRecord
	for _, record := range records {
		if record.Kind == reviewOperationKind {
			reviews = append(reviews, record)
		}
	}
	if len(reviews) != 1 {
		t.Fatalf("review operations=%d", len(reviews))
	}
	return reviews[0]
}

type reviewProjectionFault struct {
	SwarmStateStore
	board, snapshot bool
}

func (f reviewProjectionFault) AppendBoard(entry model.BoardEntry) error {
	if f.board && entry.Action == "witness_reviewed" {
		return errors.New("injected review board failure")
	}
	return f.SwarmStateStore.AppendBoard(entry)
}
func (f reviewProjectionFault) SaveDirty(snapshot *model.SwarmSnapshot, dirty state.SwarmDirtySet) error {
	if len(snapshot.Tasks["task"].Reviews) > 0 {
		return errors.New("injected pending review dirty flush failure")
	}
	return f.SwarmStateStore.SaveDirty(snapshot, dirty)
}
func (f reviewProjectionFault) SaveSnapshotDurably(snapshot *model.SwarmSnapshot) error {
	if f.snapshot && len(snapshot.Tasks["task"].Reviews) > 0 {
		return errors.New("injected review durable snapshot failure")
	}
	return f.SwarmStateStore.(state.DurableSnapshotWriter).SaveSnapshotDurably(snapshot)
}
func (f reviewProjectionFault) SyncBoard() error {
	return f.SwarmStateStore.(state.DurableBoardSync).SyncBoard()
}

func reviewEventCount(t *testing.T, f *swarmFixture) int {
	t.Helper()
	stores, _, release, err := f.live().residency.Acquire()
	noErr(t, err, "acquire review proof")
	defer release()
	rawSpec, rawTranscript, _, _, err := stores.Protocols.ExportSignedBytes(f.state().Tasks["task"].ProtocolID)
	noErr(t, err, "export review proof")
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	noErr(t, err, "decode review proof spec")
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	noErr(t, err, "decode review proof transcript")
	noErr(t, nex.VerifyProtocolV3Transcript(spec, exec), "verify review proof transcript")
	count := 0
	for _, st := range exec.Stages {
		count += len(st.Reviews)
	}
	return count
}

func assertRecoveredReview(t *testing.T, f *swarmFixture) {
	t.Helper()
	record := onlyReviewOperation(t, f)
	if record.Phase != state.OperationConfirmed || !slices.Contains(record.CompletedStages, "projection") {
		t.Fatalf("review not confirmed: %+v", record)
	}
	snapshot := f.state()
	task := snapshot.Tasks["task"]
	if len(task.Reviews) != 1 || task.Reviews[0].Assessment != "verified output" || snapshot.Members["witness"].ReviewsCompleted != 1 {
		t.Fatalf("review projection duplicated/lost: task=%+v member=%+v", task, snapshot.Members["witness"])
	}
	if count := reviewEventCount(t, f); count != 1 {
		t.Fatalf("signed review repeated: %d", count)
	}
	ls := f.live()
	ls.mu.Lock()
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: "task", Action: "witness_reviewed"})
	held := ls.aggregate.TaskOperationToken("task")
	ls.mu.Unlock()
	noErr(t, err, "query recovered review board")
	if len(entries) != 1 || entries[0].Meta["operation_id"] != record.OperationID || held != 0 {
		t.Fatalf("board/fence mismatch entries=%+v held=%d", entries, held)
	}
}

func TestReviewJournalDurableProjectionAndRestart(t *testing.T) {
	for _, backend := range []string{StoreBackendLocal, StoreBackendSQLite} {
		for _, fault := range []string{"none", "board", "snapshot"} {
			t.Run(backend+"/"+fault, func(t *testing.T) {
				enableClaimJournal(t, backend)
				f := newReviewJournalFixture(t)
				if fault != "none" {
					ls := f.live()
					ls.mu.Lock()
					ls.stateStore = reviewProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), board: fault == "board", snapshot: fault == "snapshot"}
					ls.mu.Unlock()
				}
				_, err := f.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: f.conv("witness"), TaskName: "task", Assessment: "verified output"})
				if fault == "none" {
					noErr(t, err, "durable review")
				} else {
					if !errors.Is(err, ErrReviewOutcomeUnknown) {
						t.Fatalf("failed projection acknowledged: %v", err)
					}
					record := onlyReviewOperation(t, f)
					if record.Phase != state.OperationUnknown || len(record.LastVerifiedReceipt) == 0 {
						t.Fatalf("lost uncertain receipt: %+v", record)
					}
					_, err := f.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: f.conv("witness"), TaskName: "task", Assessment: "verified output"})
					wantErr(t, err, "operation already in progress")
				}
				f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
				assertRecoveredReview(t, f)
				f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
				assertRecoveredReview(t, f)
			})
		}
	}
}

func TestReviewJournalRecoversCommittedEventWithoutReceiptCheckpoint(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newReviewJournalFixture(t)
	ls := f.live()
	ls.mu.Lock()
	task, member := ls.aggregate.Task("task"), ls.aggregate.Member("witness")
	witnessVault := ls.memberVaultLocked("witness")
	pub, ok, err := witnessVault.PublicKey("witness")
	if err != nil || !ok {
		t.Fatalf("witness identity: %v", err)
	}
	command := lifecycle.ReviewCommit{TaskName: task.Name, Caller: "witness", ProtocolID: task.ProtocolID, ActorID: pub.ID(), Scope: task.Scope,
		ReportHash: task.ReportHash, AssessmentHash: nex.Hash("verified output"), Generation: task.Generation, Height: task.AttemptHeight}
	checkpoint := reviewCheckpoint{Version: 1, Expected: lifecycle.VersionOf(task), Member: lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID}, Commit: command,
		Record: ReviewRecord{Witness: "witness", WitnessID: pub.ID(), Assessment: "verified output", AssessmentHash: command.AssessmentHash, ProtocolVersion: ProtocolVersionV3}}
	_, err = f.mgr.beginJournaledReviewLocked(ls, checkpoint)
	ls.mu.Unlock()
	noErr(t, err, "persist before-attempt journal")
	stores, _, release, err := ls.residency.Acquire()
	noErr(t, err, "review stores")
	_, err = (commitment.ReviewAdapter{Protocols: stores.Protocols, Witness: memberSigner{witnessVault, "witness"}}).CommitReview(command)
	release()
	noErr(t, err, "commit actual signed review before simulated crash")
	if record := onlyReviewOperation(t, f); record.Phase != state.OperationDispatching || len(record.LastVerifiedReceipt) != 0 {
		t.Fatalf("crash boundary not exercised: %+v", record)
	}
	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	assertRecoveredReview(t, f)
}
