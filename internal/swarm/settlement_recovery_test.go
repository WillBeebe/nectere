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

func newSettlementJournalFixture(t *testing.T) *swarmFixture {
	f := newReviewJournalFixture(t)
	_, err := f.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: f.conv("witness"), TaskName: "task", Assessment: "verified output"})
	noErr(t, err, "review before settlement")
	return f
}

type settlementProjectionFault struct {
	SwarmStateStore
	board, snapshot bool
}

func (f settlementProjectionFault) AppendBoard(e model.BoardEntry) error {
	if f.board && e.Action == "task_finalized" {
		return errors.New("injected settlement board failure")
	}
	return f.SwarmStateStore.AppendBoard(e)
}
func (f settlementProjectionFault) SaveDirty(s *model.SwarmSnapshot, d state.SwarmDirtySet) error {
	if s.Tasks["task"].Result != nil {
		return errors.New("injected settlement dirty flush failure")
	}
	return f.SwarmStateStore.SaveDirty(s, d)
}
func (f settlementProjectionFault) SaveSnapshotDurably(s *model.SwarmSnapshot) error {
	if f.snapshot && s.Tasks["task"].Result != nil {
		return errors.New("injected settlement snapshot failure")
	}
	return f.SwarmStateStore.(state.DurableSnapshotWriter).SaveSnapshotDurably(s)
}
func (f settlementProjectionFault) SyncBoard() error {
	return f.SwarmStateStore.(state.DurableBoardSync).SyncBoard()
}
func assertRecoveredSettlement(t *testing.T, f *swarmFixture, outcome string) {
	t.Helper()
	record := onlyTaskJournalOperation(t, f, settlementOperationKind)
	if record.Phase != state.OperationConfirmed {
		t.Fatalf("settlement not confirmed: %+v", record)
	}
	task := f.state().Tasks["task"]
	if task.Result == nil || task.ResolutionOutcome != outcome || task.Generation != 1 {
		t.Fatalf("settlement not projected: %+v", task)
	}
	stores, _, release, err := f.live().residency.Acquire()
	noErr(t, err, "settlement stores")
	defer release()
	bundle, err := stores.Protocols.ExportBundle(task.ProtocolID)
	noErr(t, err, "settlement proof")
	wantOutcome := nex.TaskAccepted
	if outcome == "incomplete" {
		wantOutcome = nex.TaskIncomplete
	}
	if bundle.Terminal.Outcome != wantOutcome {
		t.Fatalf("settlement terminal outcome mismatch: got %q want %q", bundle.Terminal.Outcome, wantOutcome)
	}
	if _, err := nex.VerifyProtocolV3EvidenceBundle(bundle, nex.ProtocolV3EvidencePins{
		ExpectedProtocolID: task.ProtocolID,
		ExpectedAuthority:  bundle.Authority.ID(),
	}); err != nil {
		t.Fatalf("verify settlement bundle: %v", err)
	}
	ls := f.live()
	ls.mu.Lock()
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: "task", Action: "task_finalized"})
	held := ls.aggregate.TaskOperationToken("task")
	ls.mu.Unlock()
	noErr(t, err, "settlement board")
	if len(entries) != 1 || entries[0].Meta["operation_id"] != record.OperationID || held != 0 {
		t.Fatalf("settlement board/fence: entries=%+v held=%d", entries, held)
	}
	if outcome == "accept" && task.ReviewSlotState != nil {
		if task.ReviewSlotState.SettlementDigest == "" || task.ReviewSlotState.SettlementArtifactDig == "" {
			t.Fatalf("recovered accepted P2A settlement missing SettlementDigest/SettlementArtifactDig: %+v", task.ReviewSlotState)
		}
		sett, _, err := f.mgr.ExportReviewSlotSettlement(f.id, "task")
		noErr(t, err, "ExportReviewSlotSettlement after recovery")
		if _, err := nex.VerifyReviewSlotSettlement(sett, nex.ReviewSlotSettlementPins{
			ExpectedAuthority:      task.ReviewSlotState.AuthorityPub.ID(),
			ExpectedTaskID:         task.TaskID,
			ExpectedWorkGeneration: task.Generation,
		}); err != nil {
			t.Fatalf("VerifyReviewSlotSettlement after recovery: %v", err)
		}
		obs, err := f.mgr.ReviewPort().ObserveReviews(context.Background(), evnectere.ReviewScope{SwarmID: f.id, TaskName: "task"}, "")
		noErr(t, err, "ObserveReviews after settlement recovery")
		foundSettled := false
		for _, ev := range obs.Events {
			if ev.Kind == evnectere.EventStageSettled && ev.Subject.TaskName == "task" {
				foundSettled = true
			}
		}
		if !foundSettled {
			t.Fatalf("expected EventStageSettled on ReviewPort after settlement recovery, got %+v", obs.Events)
		}
	}
}
func TestSettlementJournalDurableProjectionAndRestart(t *testing.T) {
	for _, backend := range []string{StoreBackendLocal, StoreBackendSQLite} {
		for _, fault := range []string{"none", "board", "snapshot"} {
			for _, outcome := range []string{"accept", "incomplete"} {
				t.Run(backend+"/"+fault+"/"+outcome, func(t *testing.T) {
					enableClaimJournal(t, backend)
					f := newSettlementJournalFixture(t)
					if fault != "none" {
						ls := f.live()
						ls.mu.Lock()
						ls.stateStore = settlementProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), board: fault == "board", snapshot: fault == "snapshot"}
						ls.mu.Unlock()
					}
					_, err := f.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.conv(RoleCoordinator), TaskName: "task", Outcome: outcome, Reason: "verified settlement"})
					if fault == "none" {
						noErr(t, err, "settlement")
					} else {
						if !errors.Is(err, ErrSettlementOutcomeUnknown) {
							t.Fatalf("uncertain settlement acknowledged: %v", err)
						}
						record := onlyTaskJournalOperation(t, f, settlementOperationKind)
						if record.Phase != state.OperationUnknown || len(record.LastVerifiedReceipt) == 0 {
							t.Fatalf("settlement receipt lost: %+v", record)
						}
					}
					f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
					assertRecoveredSettlement(t, f, outcome)
					f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
					assertRecoveredSettlement(t, f, outcome)
				})
			}
		}
	}
}

func settlementCheckpointForTest(t *testing.T, f *swarmFixture, outcome string, autoReclaim bool) settlementCheckpoint {
	t.Helper()
	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	task := ls.aggregate.Task("task")
	actor, worker := ls.aggregate.Member(RoleCoordinator), ls.aggregate.Member("worker")
	digest, _, _ := primaryTaskArtifact(task)
	cp := settlementCheckpoint{Version: 1, Actor: lifecycle.MemberIdentity{Name: actor.Name, ConversationID: actor.ConversationID, PublicID: actor.PublicID}, Worker: lifecycle.MemberIdentity{Name: worker.Name, ConversationID: worker.ConversationID, PublicID: worker.PublicID}, AutoReclaim: autoReclaim, ReclaimAssignee: "worker", ReclaimWitnesses: []string{"witness"}, Commit: lifecycle.ResolveCommit{
		TaskName: task.Name, TaskID: task.TaskID, ProtocolID: task.ProtocolID, Scope: task.Scope, Expected: lifecycle.VersionOf(task), Lease: *cloneNexTaskLease(task.Lease), CoordinatorID: actor.PublicID, WorkerID: worker.PublicID, ResolverID: actor.PublicID, ResolverGrant: "owner", Outcome: outcome, Disposition: "continue", Reason: "verified settlement", PrimaryDigest: digest, ReportHash: task.ReportHash, AttemptHeight: task.AttemptHeight, ReturnByHeight: task.ReturnByHeight, Outputs: slices.Clone(task.Outputs), FailureOutputs: slices.Clone(task.FailureOutputs), Artifacts: cloneTask(task).Artifacts}}
	if outcome == "reject" {
		cp.Commit.Disposition = "retry"
	}
	_, err := f.mgr.beginTaskJournalLocked(ls, settlementOperationKind, RoleCoordinator, "task", cp.Commit.Expected, cp)
	noErr(t, err, "settlement attempt checkpoint")
	return cp
}

type rejectFinalization struct{ commitment.ResolveCoordination }

func (rejectFinalization) Finalize(nex.TaskLease, string, uint64) (nex.TaskResult, error) {
	return nex.TaskResult{}, errors.New("injected crash after terminal protocol before coordination finalization")
}

func TestSettlementJournalResumesOnlyMissingFinalization(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newSettlementJournalFixture(t)
	cp := settlementCheckpointForTest(t, f, "accept", false)
	ls := f.live()
	stores, _, release, err := ls.residency.Acquire()
	noErr(t, err, "settlement stores")
	_, err = (commitment.ResolveAdapter{Protocols: stores.Protocols, Coordination: rejectFinalization{stores.Coordination}, Artifacts: ls.artifacts, Claims: ls.vault, Coordinator: memberSigner{ls.vault, RoleCoordinator}, Worker: memberSigner{ls.vault, "worker"}, Resolver: memberSigner{ls.vault, RoleCoordinator}}).CommitResolve(cp.Commit)
	wantErr(t, err, "injected crash")
	_, err = stores.Coordination.Result(cp.Commit.Lease.GoalID, cp.Commit.TaskID, cp.Commit.ProtocolID)
	if !errors.Is(err, nex.ErrNotFound) {
		t.Fatalf("finalization happened before crash: %v", err)
	}
	release()
	if record := onlyTaskJournalOperation(t, f, settlementOperationKind); len(record.LastVerifiedReceipt) != 0 {
		t.Fatal("receipt checkpoint unexpectedly present")
	}
	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	assertRecoveredSettlement(t, f, "accept")
	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	assertRecoveredSettlement(t, f, "accept")
}

func TestSettlementJournalRequeuesRequestedReworkAfterCrash(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newSettlementJournalFixture(t)
	ls := f.live()
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.Paused = true })
	ls.stateStore = settlementProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), snapshot: true}
	ls.mu.Unlock()
	_, err := f.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.conv(RoleCoordinator), TaskName: "task", Outcome: "reject", Reason: "revise", AutoReclaim: true})
	if !errors.Is(err, ErrSettlementOutcomeUnknown) {
		t.Fatalf("expected failed settlement projection: %v", err)
	}
	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	task := f.state().Tasks["task"]
	if task.Generation != 1 || task.Status != TaskStatusWaitingPaths || task.PendingReclaim == nil {
		t.Fatalf("rework intent lost: %+v", task)
	}
	if record := onlyTaskJournalOperation(t, f, settlementOperationKind); record.Phase != state.OperationConfirmed {
		t.Fatalf("terminal settlement not confirmed: %+v", record)
	}
	ls = f.live()
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.Paused = false })
	ls.mu.Unlock()
	f.mgr.DrainWaitingPathsForSwarms([]string{f.id})
	task = f.state().Tasks["task"]
	if task.Generation != 2 || task.Status != TaskStatusActive || task.PendingReclaim != nil {
		t.Fatalf("queued successor did not claim: %+v", task)
	}
	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	if task = f.state().Tasks["task"]; task.Generation != 2 {
		t.Fatalf("successor repeated on restart: %+v", task)
	}
}

func TestSettlementJournalRejectsDifferentSignedIntent(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newSettlementJournalFixture(t)
	cp := settlementCheckpointForTest(t, f, "accept", false)
	ls := f.live()
	cp.Commit.Reason = "a different signed resolution"
	stores, _, release, err := ls.residency.Acquire()
	noErr(t, err, "settlement stores")
	_, err = (commitment.ResolveAdapter{Protocols: stores.Protocols, Coordination: stores.Coordination, Artifacts: ls.artifacts, Claims: ls.vault, Coordinator: memberSigner{ls.vault, RoleCoordinator}, Worker: memberSigner{ls.vault, "worker"}, Resolver: memberSigner{ls.vault, RoleCoordinator}}).CommitResolve(cp.Commit)
	release()
	noErr(t, err, "commit different signed intent")
	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	record := onlyTaskJournalOperation(t, f, settlementOperationKind)
	ls = f.live()
	ls.mu.RLock()
	held := ls.aggregate.TaskOperationToken("task")
	ls.mu.RUnlock()
	if record.Phase != state.OperationUnknown || held == 0 || f.state().Tasks["task"].Result != nil {
		t.Fatalf("mismatched settlement installed/unfenced: %+v held=%d", record, held)
	}
}

func TestReviewJournalPropagatesUnknownAutomaticSettlement(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newReviewJournalFixture(t)
	ls := f.live()
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoSettle = true })
	ls.stateStore = settlementProjectionFault{SwarmStateStore: ls.ensureStateStoreLocked(), snapshot: true}
	ls.mu.Unlock()
	_, err := f.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: f.conv("witness"), TaskName: "task", Assessment: "verified output"})
	if !errors.Is(err, ErrSettlementOutcomeUnknown) {
		t.Fatalf("automatic settlement uncertainty suppressed: %v", err)
	}
	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	assertRecoveredSettlement(t, f, "accept")
}

func TestSettlementJournalRecoveryRebuildsReviewSlotSettlementAndEmitsPortEvent(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newSettlementJournalFixture(t)
	cp := settlementCheckpointForTest(t, f, "accept", false)
	ls := f.live()
	stores, _, release, err := ls.residency.Acquire()
	noErr(t, err, "settlement stores")
	// CommitResolve directly without building ReviewSlotSettlement or writing op.receipt
	// or emitting EventStageSettled (simulating crash recovery of a committed Nexum receipt).
	_, err = (commitment.ResolveAdapter{
		Protocols:    stores.Protocols,
		Coordination: stores.Coordination,
		Artifacts:    ls.artifacts,
		Claims:       ls.vault,
		Coordinator:  memberSigner{ls.vault, RoleCoordinator},
		Worker:       memberSigner{ls.vault, "worker"},
		Resolver:     memberSigner{ls.vault, RoleCoordinator},
	}).CommitResolve(cp.Commit)
	release()
	noErr(t, err, "CommitResolve before crash")

	if f.state().Tasks["task"].ReviewSlotState == nil || f.state().Tasks["task"].ReviewSlotState.SettlementDigest != "" {
		t.Fatalf("expected un-settled ReviewSlotState before recovery, got %+v", f.state().Tasks["task"].ReviewSlotState)
	}

	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	assertRecoveredSettlement(t, f, "accept")
}
