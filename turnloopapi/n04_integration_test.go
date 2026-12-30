package turnloopapi_test

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

func TestN04TurnLoopAPI_CommitVerificationAndRealManagerRuntimeBoundary(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()

	// 1. Public storage/lookup baseline: turnloopapi.CommitVerificationAction.
	apiDB := filepath.Join(dir, "turnloopapi-n04.sqlite")
	store, err := turnloopapi.OpenOutboxStore(ctx, apiDB)
	if err != nil {
		t.Fatalf("OpenOutboxStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Date(2026, 12, 27, 14, 0, 0, 0, time.UTC)
	rec, created, err := store.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID:     "dec-api-n04-1",
		ActionID:       "act-api-n04-1",
		SwarmID:        "swm-api-n04",
		RootSwarmID:    "swm-api-n04",
		TaskName:       "task-local-1",
		ReviewID:       "slot-1",
		PlanHead:       "head-1",
		PolicyVersion:  contract.VocabularyVersion,
		TriggerEventID: "ev-api-n04-1",
		TaskGeneration: 1,
		Now:            now,
	})
	if err != nil || !created || rec.Status != turnloopapi.DecisionCommitted {
		t.Fatalf("CommitVerificationAction: created=%v err=%v rec=%+v", created, err, rec)
	}
	attempts, err := store.MarkActionDispatched(ctx, "dec-api-n04-1", "act-api-n04-1", now)
	if err != nil || attempts != 1 {
		t.Fatalf("MarkActionDispatched: attempts=%d err=%v", attempts, err)
	}
	if err := store.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: "dec-api-n04-1",
		ActionID:   "act-api-n04-1",
		Status:     turnloopapi.ApplyApplied,
		Reason:     string(contract.ReasonOK),
		ReceiptRef: "verify:woken=1,spawned=0",
		RecordedAt: now,
	}); err != nil {
		t.Fatalf("RecordActionOutcome: %v", err)
	}
	lookedUp, found, err := store.LookupAction(ctx, "dec-api-n04-1", "act-api-n04-1")
	if err != nil || !found || lookedUp.Status != turnloopapi.OutboxApplied || lookedUp.ReceiptRef != "verify:woken=1,spawned=0" {
		t.Fatalf("LookupAction: found=%v err=%v row=%+v", found, err, lookedUp)
	}

	// 2. Actual runtime entry point: swarm.Manager.EnableTurnLoop with opt-in LocalReview
	// enabled against real Manager + real receiver boundary (not a public-fixture-only path).
	mgr, apiLS, mgrDir := newAPITestManager(t)
	recvDB := filepath.Join(mgrDir, "local_review_receiver.sqlite")
	recvStore, err := swarm.OpenLocalReviewReceiverStore(ctx, recvDB)
	if err != nil {
		t.Fatalf("OpenLocalReviewReceiverStore: %v", err)
	}
	t.Cleanup(func() { _ = recvStore.Close() })
	apiLS.recvStore = recvStore
	clk := contract.NewFakeClock(now, "boot-api-n04")
	ctrl, err := mgr.EnableTurnLoop(ctx, swarm.TurnLoopConfig{
		DBPath:           filepath.Join(mgrDir, "turnloop.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
		LocalReview: &swarm.LocalReviewConfig{
			Enabled:        true,
			ReceiverDBPath: recvDB,
			AllowNewLocal:  true,
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	apiLS.ctrl.Store(ctrl)

	ad := false
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "n04-api-runtime",
		GoalPurpose:       "Verify opt-in N04 local review on real Manager",
		CoordinatorConvID: "conv-coord-api",
		AutoDispatch:      &ad,
		AutoSettle:        true,
		WorkspaceURIs:     []string{t.TempDir()},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	worker, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-api", Name: "worker-1",
		Role: swarm.RoleWorker, StartParked: true, Brief: "worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker): %v", err)
	}
	ver, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-api", Name: "ver-1",
		Role: swarm.RoleVerifier, StartParked: true, Brief: "independent reviewer",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver): %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, "conv-coord-api", []swarm.CreateTaskRequest{
		{Name: "task-1", Purpose: "Implement feature", Witnesses: []string{ver.Name}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "task-1",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "task-1",
		Content: "implemented feature", Summary: "done", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	spawnsAfterSetup := apiLS.startCount()
	// Verify real receiver wake proof was committed AND binding recorded in runtime DB.
	ev := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            "ev-api-verify-manual",
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-api",
		SwarmID:            snap.SwarmID,
		RootSwarmID:        snap.SwarmID,
		MemberName:         worker.Name,
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "turn-api-verify",
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       1,
		ObservedAt:         clk.NowUTC(),
		BootElapsed:        clk.BootElapsed(),
		CoverageGapReason:  contract.ReasonOK,
	}
	cyc, err := ctrl.Service().ObserveTurnWithResult(ctx, ev)
	if err != nil {
		t.Fatalf("Service.ObserveTurnWithResult: %v", err)
	}
	if len(cyc.ActionResults) != 1 || cyc.ActionResults[0].Status != contract.ApplyApplied {
		t.Fatalf("expected single verification ApplyApplied via real Manager/N04 boundary, got %+v", cyc.ActionResults)
	}
	b, hasB, bErr := ctrl.Service().Outbox().LoadLocalReviewBinding(ctx, cyc.Batch.DecisionID, cyc.ActionResults[0].ActionID)
	if bErr != nil || !hasB {
		t.Fatalf("LoadLocalReviewBinding: hasB=%v err=%v", hasB, bErr)
	}
	if p, found, rErr := recvStore.LookupByMaterOp(ctx, b.MaterOpID); rErr != nil || !found || p.AttemptCount != 1 || p.Status != "applied" {
		t.Fatalf("expected durable receiver proof count=1 status=applied, got found=%v p=%+v err=%v", found, p, rErr)
	}
	// Direct OutboxStore write must not bypass verified local review settlement.
	if bErr := ctrl.Service().Outbox().RecordActionOutcome(ctx, cyc.ActionResults[0], clk.NowUTC()); bErr == nil {
		t.Fatal("expected direct OutboxStore.RecordActionOutcome to refuse bound local review row")
	}
	if got := apiLS.sentAll(); len(got) != 1 || got[0].CascadeID != ver.ConversationID {
		t.Fatalf("expected exactly 1 wake message to verifier %s, got %+v", ver.ConversationID, got)
	}
	if apiLS.startCount() != spawnsAfterSetup {
		t.Fatalf("assigned verifier reuse must trigger 0 StartCascade spawns, got delta=%d", apiLS.startCount()-spawnsAfterSetup)
	}
	midSnap, _ := mgr.GetSwarm(snap.SwarmID)
	if len(midSnap.Members) != 3 {
		t.Fatalf("expected exact 3 members with zero verifier spawn, got %d", len(midSnap.Members))
	}
	// Witness reviews and accepts task cleanly!
	if _, err := mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: ver.ConversationID, TaskName: "task-1",
		Dissent: false, Assessment: "Verified cleanly",
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	after, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok || after.Tasks["task-1"].Status != swarm.TaskStatusAccepted {
		t.Fatalf("expected task-1 accepted, got %+v", after.Tasks["task-1"])
	}
}

func newAPITestManager(t *testing.T) (*swarm.Manager, *stubLSAPI, string) {
	t.Helper()
	dir := t.TempDir()
	ls := &stubLSAPI{}
	mgr, err := swarm.NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	return mgr, ls, dir
}

type stubLSAPI struct {
	mu        sync.Mutex
	sent      []lsclient.SendMessageParams
	nextConv  atomic.Int64
	recvStore *swarm.LocalReviewReceiverStore
	ctrl      atomic.Pointer[swarm.TurnLoopController]
}

func (s *stubLSAPI) startCount() int64 {
	return s.nextConv.Load()
}

func (s *stubLSAPI) sentAll() []lsclient.SendMessageParams {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent)
}

func (s *stubLSAPI) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return fmt.Sprintf("conv-stub-%d", s.nextConv.Add(1)), nil
}
func (s *stubLSAPI) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	s.mu.Lock()
	s.sent = append(s.sent, p)
	s.mu.Unlock()
	if s.recvStore != nil && strings.HasPrefix(p.ClientMessageID, "nectere-n04-") {
		ctrl := s.ctrl.Load()
		materOpID := strings.TrimPrefix(p.ClientMessageID, "nectere-n04-")
		if ctrl != nil && ctrl.Service() != nil {
			decs, err := ctrl.Service().Outbox().LoadAllDecisions(context.Background())
			if err != nil {
				return err
			}
			for _, d := range decs {
				for _, a := range d.Batch.Actions {
					b, ok, bErr := ctrl.Service().Outbox().LoadLocalReviewBinding(context.Background(), d.DecisionID, a.ActionID)
					if bErr == nil && ok && b.MaterOpID == materOpID {
						return s.recvStore.RecordConfirmation(context.Background(), swarm.LocalReviewReceiverProof{
							MaterOpID:           b.MaterOpID,
							DecisionID:          b.DecisionID,
							ActionID:            b.ActionID,
							SwarmID:             b.SwarmID,
							TaskName:            b.TaskName,
							TaskGeneration:      b.TaskGeneration,
							WitnessName:         b.WitnessName,
							WitnessConvID:       p.CascadeID,
							WitnessEnrollmentNs: b.WitnessEnrollmentNs,
							ClientMessageID:     p.ClientMessageID,
							Status:              "applied",
							ReceiptRef:          "verify:woken=1,spawned=0",
							AttemptCount:        1,
							RecordedAt:          time.Now().UTC(),
						})
					}
				}
			}
		}
	}
	return nil
}
func (s *stubLSAPI) GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{Status: "CASCADE_RUN_STATUS_IDLE"}, nil
}
func (s *stubLSAPI) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (s *stubLSAPI) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (s *stubLSAPI) CancelCascadeInvocation(context.Context, string, bool) error { return nil }
func (s *stubLSAPI) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (s *stubLSAPI) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (s *stubLSAPI) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO"}}, nil
}
func (s *stubLSAPI) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	if enum, label, _, _, ok := swarm.CanonicalModelSpec(q); ok && enum != "" {
		return lsclient.ResolvedModel{Enum: enum, Label: label}, nil
	}
	return lsclient.ResolvedModel{Label: "Gemini Pro", Enum: "MODEL_GEMINI_PRO"}, nil
}
func (s *stubLSAPI) GetCascadeTokenUsage(context.Context, string) (*lsclient.TokenUsage, error) {
	return &lsclient.TokenUsage{}, nil
}
