package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type recordingWakeLS struct {
	mu        sync.Mutex
	nextSeq   int
	wakes     map[string][]string
	statuses  map[string]string
	killed    map[string]bool
	snapshots map[string]*lsclient.TrajectorySnapshot
}

func newRecordingWakeLS() *recordingWakeLS {
	return &recordingWakeLS{
		wakes:     make(map[string][]string),
		statuses:  make(map[string]string),
		killed:    make(map[string]bool),
		snapshots: make(map[string]*lsclient.TrajectorySnapshot),
	}
}

func (f *recordingWakeLS) setStatus(convID, status string) {
	f.mu.Lock()
	f.statuses[convID] = status
	f.mu.Unlock()
}

func (f *recordingWakeLS) setKilled(convID string, killed bool) {
	f.mu.Lock()
	f.killed[convID] = killed
	f.mu.Unlock()
}

func (f *recordingWakeLS) setSnapshot(convID string, snap *lsclient.TrajectorySnapshot) {
	f.mu.Lock()
	if snap == nil {
		delete(f.snapshots, convID)
	} else {
		cp := *snap
		f.snapshots[convID] = &cp
	}
	f.mu.Unlock()
}

func (f *recordingWakeLS) wakeCount(convID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.wakes[convID])
}

type e2eFakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newE2EFakeClock(t time.Time) *e2eFakeClock {
	return &e2eFakeClock{now: t.UTC()}
}

func (c *e2eFakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *e2eFakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (f *recordingWakeLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{Label: "Gemini Pro", ModelEnum: "MODEL_PLACEHOLDER_PRO"},
		{Label: "Claude Opus", ModelEnum: "MODEL_PLACEHOLDER_OPUS"},
	}, nil
}

func (f *recordingWakeLS) ResolveModel(_ context.Context, requested string) (lsclient.ResolvedModel, error) {
	if requested == "opus-high" || requested == "opus" {
		return lsclient.ResolvedModel{Enum: "MODEL_PLACEHOLDER_OPUS", Label: "Claude Opus"}, nil
	}
	return lsclient.ResolvedModel{Enum: "MODEL_PLACEHOLDER_PRO", Label: "Gemini Pro"}, nil
}

func (f *recordingWakeLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextSeq++
	return fmt.Sprintf("conv-e2e-%03d-%s", f.nextSeq, p.Title), nil
}

func (f *recordingWakeLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.wakes[p.CascadeID] = append(f.wakes[p.CascadeID], p.Prompt)
	return nil
}

func (f *recordingWakeLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}
func (f *recordingWakeLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(f.statuses)+len(f.killed))
	for cid, st := range f.statuses {
		out[cid] = lsclient.TrajectorySummary{
			CascadeID: cid,
			Status:    st,
			Killed:    f.killed[cid],
		}
	}
	for cid, k := range f.killed {
		if _, ok := out[cid]; !ok {
			out[cid] = lsclient.TrajectorySummary{
				CascadeID: cid,
				Killed:    k,
			}
		}
	}
	return out, nil
}
func (f *recordingWakeLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.snapshots[cid]; s != nil {
		cp := *s
		return &cp, nil
	}
	return &lsclient.TrajectorySnapshot{}, nil
}
func (f *recordingWakeLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (f *recordingWakeLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (f *recordingWakeLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

type e2eEnv struct {
	dataDir string
	token   string
	fakeLS  *recordingWakeLS
	mgr     *swarm.Manager
	srv     *server.Server
	ts      *httptest.Server
	swarmID string
	coord   string
	w1      *swarm.MemberRecord
	vA      *swarm.MemberRecord
	vB      *swarm.MemberRecord
	vC      *swarm.MemberRecord
}

func setupReviewE2EEnv(t *testing.T) *e2eEnv {
	t.Helper()
	return setupReviewE2EEnvWithSettlement(t, true)
}

func setupReviewE2EEnvWithSettlement(t *testing.T, autoSettle bool) *e2eEnv {
	t.Helper()
	dataDir := t.TempDir()
	fakeLS := newRecordingWakeLS()
	mgr, err := swarm.NewManager(fakeLS, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	t.Cleanup(mgr.Close)

	const tok = "e2e-review-port-token"
	srv := server.New(server.Config{
		DataDir:                     dataDir,
		Token:                       tok,
		Swarms:                      mgr,
		LS:                          fakeLS,
		ReviewPortAllowedPrincipals: defaultReviewPortAllowedPrincipals(),
	})
	t.Cleanup(srv.Close)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	ctx := context.Background()
	coordConv := "conv-coord-e2e"
	sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Eventum P2A/P2B/P3 E2E",
		GoalPurpose:       "Verify stable review slots, Watch & Repair Port, and Eventum reconciler",
		CoordinatorConvID: coordConv,
		AutoSettle:        autoSettle,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	spawn := func(name, role, model string) *swarm.MemberRecord {
		t.Helper()
		m, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: sw.SwarmID, CallerConvID: coordConv, Name: name, Role: role, Model: model,
			Brief:       "e2e " + role + " " + name,
			StartParked: role == swarm.RoleVerifier,
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		return m
	}
	w1 := spawn("w1", swarm.RoleWorker, "pro")
	vA := spawn("ver-a", swarm.RoleVerifier, "opus-high")
	vB := spawn("ver-b", swarm.RoleVerifier, "pro")
	vC := spawn("ver-c", swarm.RoleVerifier, "pro")

	return &e2eEnv{
		dataDir: dataDir,
		token:   tok,
		fakeLS:  fakeLS,
		mgr:     mgr,
		srv:     srv,
		ts:      ts,
		swarmID: sw.SwarmID,
		coord:   coordConv,
		w1:      w1,
		vA:      vA,
		vB:      vB,
		vC:      vC,
	}
}

func TestEventumReviewE2E_InPlaceSlotRepairPreservesSiblingVerdictAndColdVerify(t *testing.T) {
	env := setupReviewE2EEnv(t)
	ctx := context.Background()

	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, Name: "t_slot_repair",
		Purpose:   "Verify slot-2 repair preserves slot-1 verdict unchanged",
		Witnesses: []string{env.vA.Name, env.vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "t_slot_repair", Assignee: env.w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := env.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID, TaskName: "t_slot_repair",
		Content: "verified artifact payload for P2A stable review slot test",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	// Wait for initial review wakes to settle before capturing sibling wake baseline.
	waitForCondition(t, 2*time.Second, "initial wake to ver-a", func() bool {
		return env.fakeLS.wakeCount(env.vA.ConversationID) >= 1
	})
	// Verifier A approves slot-1.
	if _, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: env.swarmID, CallerConvID: env.vA.ConversationID, TaskName: "t_slot_repair",
		Dissent: false, Assessment: "slot-1 verified cleanly",
	}); err != nil {
		t.Fatalf("WitnessReview(ver-a): %v", err)
	}
	// Allow any pending debounce timers to flush, then record exact baseline.
	time.Sleep(50 * time.Millisecond)
	origVerdictBytesA, err := env.mgr.ReviewSlotVerdictCanonicalBytes(env.swarmID, "t_slot_repair", "slot-1")
	if err != nil {
		t.Fatalf("ReviewSlotVerdictCanonicalBytes(slot-1): %v", err)
	}
	wakesToABefore := env.fakeLS.wakeCount(env.vA.ConversationID)
	wakesToCBefore := env.fakeLS.wakeCount(env.vC.ConversationID)

	// Verifier B confirmed dead on slot-2.
	if _, err := env.mgr.KillMember(ctx, env.swarmID, env.coord, env.vB.Name, false); err != nil {
		t.Fatalf("KillMember(ver-b): %v", err)
	}

	// Start Eventum reviewwatch reconciler against Nectere's authenticated HTTP Watch & Repair Port.
	clk := newE2EFakeClock(time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	rec, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir:     env.dataDir,
		BaseURL:     env.ts.URL,
		BearerToken: env.token,
		HTTPClient:  env.ts.Client(),
		Clock:       clk,
		SwarmMgr:    env.mgr,
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler: %v", err)
	}
	defer rec.Stop()

	rep, err := rec.ReconcileSwarm(ctx, env.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm: %v", err)
	}
	if rep.RepairsApplied != 1 {
		t.Fatalf("expected exactly 1 slot repair applied, got %d (decisions=%+v)", rep.RepairsApplied, rep.Decisions)
	}

	// Wait for replacement C wake, and verify ZERO sibling wakes to A.
	waitForCondition(t, 2*time.Second, "repaired slot wake to ver-c", func() bool {
		return env.fakeLS.wakeCount(env.vC.ConversationID) > wakesToCBefore
	})
	time.Sleep(50 * time.Millisecond)
	if gotA := env.fakeLS.wakeCount(env.vA.ConversationID); gotA != wakesToABefore {
		t.Fatalf("sibling verifier A was re-woken on slot-2 repair: before=%d after=%d", wakesToABefore, gotA)
	}

	// Verify 1 work generation, 1 report, 1 slot replacement, and A's canonical bytes unchanged.
	snap, ok := env.mgr.GetSwarm(env.swarmID)
	if !ok {
		t.Fatalf("GetSwarm failed")
	}
	task := snap.Tasks["t_slot_repair"]
	if task.Generation != 1 {
		t.Fatalf("expected Generation == 1 (in-place slot repair), got %d", task.Generation)
	}
	if task.ReviewSlotState == nil || len(task.ReviewSlotState.TransitionHistoryJSON) != 3 {
		t.Fatalf("expected 3 transitions (slot-1 ep1, slot-2 ep1, slot-2 ep2), got %+v", task.ReviewSlotState)
	}
	afterVerdictBytesA, err := env.mgr.ReviewSlotVerdictCanonicalBytes(env.swarmID, "t_slot_repair", "slot-1")
	if err != nil {
		t.Fatalf("ReviewSlotVerdictCanonicalBytes(slot-1 after repair): %v", err)
	}
	if !bytes.Equal(origVerdictBytesA, afterVerdictBytesA) {
		t.Fatalf("slot-1 verdict bytes mutated across slot-2 repair")
	}

	// Replacement verifier C approves slot-2 -> auto-settles task!
	if _, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: env.swarmID, CallerConvID: env.vC.ConversationID, TaskName: "t_slot_repair",
		Dissent: false, Assessment: "slot-2 replacement verified cleanly",
	}); err != nil {
		t.Fatalf("WitnessReview(ver-c): %v", err)
	}
	snap, _ = env.mgr.GetSwarm(env.swarmID)
	if snap.Tasks["t_slot_repair"].Status != swarm.TaskStatusAccepted {
		t.Fatalf("expected t_slot_repair accepted, got %s", snap.Tasks["t_slot_repair"].Status)
	}
	if snap.Tasks["t_slot_repair"].Generation != 1 {
		t.Fatalf("expected final Generation == 1, got %d", snap.Tasks["t_slot_repair"].Generation)
	}

	// Cold offline verification via Nexum's VerifyReviewSlotSettlement!
	sett, _, err := env.mgr.ExportReviewSlotSettlement(env.swarmID, "t_slot_repair")
	if err != nil {
		t.Fatalf("ExportReviewSlotSettlement: %v", err)
	}
	slotState, err := env.mgr.ReviewSlotTaskSnapshot(env.swarmID, "t_slot_repair")
	if err != nil {
		t.Fatalf("ReviewSlotTaskSnapshot: %v", err)
	}
	if _, err := nex.VerifyReviewSlotSettlement(sett, nex.ReviewSlotSettlementPins{
		ExpectedAuthority:      slotState.AuthorityPub.ID(),
		ExpectedTaskID:         snap.Tasks["t_slot_repair"].TaskID,
		ExpectedWorkGeneration: 1,
	}); err != nil {
		t.Fatalf("cold offline VerifyReviewSlotSettlement failed: %v", err)
	}
	// Confirm original A verdict bytes appear byte-for-byte unchanged in the cold-verified settlement.
	foundUnchangedA := false
	for _, cv := range sett.Verdicts {
		if cv.SlotID == "slot-1" {
			rawCV, encErr := nex.EncodeReviewSlotVerdictCanonical(cv)
			if encErr != nil {
				t.Fatalf("encode settlement slot-1 verdict: %v", encErr)
			}
			if !bytes.Equal(rawCV, origVerdictBytesA) {
				t.Fatalf("cold-verified settlement slot-1 verdict bytes differ from original pre-repair bytes")
			}
			foundUnchangedA = true
		}
	}
	if !foundUnchangedA {
		t.Fatalf("slot-1 verdict missing from cold-verified settlement")
	}
}

func TestEventumReviewE2E_CrashBeforeWakeAndDuplicateEffectKeyRecovery(t *testing.T) {
	env := setupReviewE2EEnv(t)
	ctx := context.Background()

	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, Name: "t_crash_wake",
		Purpose:   "Verify crash-before-wake + LookupRepair recovery",
		Witnesses: []string{env.vA.Name, env.vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "t_crash_wake", Assignee: env.w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := env.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID, TaskName: "t_crash_wake",
		Content: "deliverable for crash-before-wake recovery",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: env.swarmID, CallerConvID: env.vA.ConversationID, TaskName: "t_crash_wake",
		Dissent: false, Assessment: "slot-1 ok",
	}); err != nil {
		t.Fatalf("WitnessReview(ver-a): %v", err)
	}
	if _, err := env.mgr.KillMember(ctx, env.swarmID, env.coord, env.vB.Name, false); err != nil {
		t.Fatalf("KillMember(ver-b): %v", err)
	}

	// Inject crash strictly AFTER commit & durable repairs.json (WakePending=true) and BEFORE wake delivery.
	var crashedOnce atomic.Bool
	var capturedEffectKey atomic.Value
	env.mgr.SetReviewPortCrashBeforeWakeHookForTest(func(effectKey string) error {
		capturedEffectKey.Store(effectKey)
		if crashedOnce.CompareAndSwap(false, true) {
			return errors.New("injected crash after durable commit before wake")
		}
		return nil
	})

	dbPath := filepath.Join(env.dataDir, "eventum", "crash_recovery.db")
	clk := newE2EFakeClock(time.Date(2026, 12, 21, 2, 0, 0, 0, time.UTC))
	rec1, err := newEventumReviewReconciler(eventumReviewConfig{
		DBPath:      dbPath,
		BaseURL:     env.ts.URL,
		BearerToken: env.token,
		HTTPClient:  env.ts.Client(),
		Clock:       clk,
		SwarmMgr:    env.mgr,
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler(rec1): %v", err)
	}
	wakesToCBefore := env.fakeLS.wakeCount(env.vC.ConversationID)
	rep1, err := rec1.ReconcileSwarm(ctx, env.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm(rec1) returned unexpected hard error: %v", err)
	}
	if !crashedOnce.Load() {
		t.Fatalf("expected crash-before-wake hook to fire")
	}
	if rep1.RepairsApplied != 0 {
		t.Fatalf("expected 0 repairs confirmed during ambiguous crash reply, got %d", rep1.RepairsApplied)
	}
	time.Sleep(50 * time.Millisecond)
	if env.fakeLS.wakeCount(env.vC.ConversationID) != wakesToCBefore {
		t.Fatalf("ver-c should NOT have been woken when crash-before-wake fired")
	}
	rec1.Stop()

	// Clear crash hook and restart Eventum reconciler against the SAME SQLite DB.
	// Recovery MUST resolve via LookupRepair (zero duplicate transition!) and deliver the pending wake once.
	env.mgr.SetReviewPortCrashBeforeWakeHookForTest(nil)
	rec2, err := newEventumReviewReconciler(eventumReviewConfig{
		DBPath:      dbPath,
		BaseURL:     env.ts.URL,
		BearerToken: env.token,
		HTTPClient:  env.ts.Client(),
		Clock:       clk,
		SwarmMgr:    env.mgr,
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler(rec2): %v", err)
	}
	defer rec2.Stop()

	rep2, err := rec2.ReconcileSwarm(ctx, env.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm(rec2): %v", err)
	}
	recovered := rep2.RepairsApplied > 0
	for _, d := range rep2.Decisions {
		if d.RepairOutcome == evnectere.RepairApplied {
			recovered = true
		}
	}
	if !recovered {
		t.Fatalf("expected LookupRepair recovery on restart, got report: %+v", rep2)
	}
	waitForCondition(t, 2*time.Second, "recovered wake delivered to ver-c", func() bool {
		return env.fakeLS.wakeCount(env.vC.ConversationID) == wakesToCBefore+1
	})

	// Exactly ONE transition on slot-2 (3 total: slot-1 ep1, slot-2 ep1, slot-2 ep2).
	slotSt, err := env.mgr.ReviewSlotTaskSnapshot(env.swarmID, "t_crash_wake")
	if err != nil {
		t.Fatalf("ReviewSlotTaskSnapshot: %v", err)
	}
	if len(slotSt.TransitionHistoryJSON) != 3 {
		t.Fatalf("expected exactly 3 transitions after crash+lookup recovery, got %d", len(slotSt.TransitionHistoryJSON))
	}

	// Reusing the committed effect key with mismatched canonical intent MUST fail with ErrKindConflict.
	effKey, _ := capturedEffectKey.Load().(string)
	client, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         env.ts.URL,
		BearerToken:     env.token,
		CallerPrincipal: defaultEventumReviewPrincipal,
		HTTPClient:      env.ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient: %v", err)
	}
	if _, err := client.LookupRepair(ctx, evnectere.ReviewScope{SwarmID: env.swarmID}, effKey, "0000000000000000000000000000000000000000000000000000000000000000"); contract.ErrorKindOf(err) != contract.ErrKindConflict {
		t.Fatalf("expected ErrKindConflict on mismatched canonical digest lookup, got err=%v kind=%s", err, contract.ErrorKindOf(err))
	}
}

func TestEventumReviewE2E_LateAuthenticatedDissentTriggersSafetyHold(t *testing.T) {
	env := setupReviewE2EEnv(t)
	ctx := context.Background()

	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, Name: "t_late_dissent",
		Purpose:   "Verify late authenticated dissent from fenced witness triggers visible safety hold",
		Witnesses: []string{env.vA.Name, env.vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "t_late_dissent", Assignee: env.w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := env.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID, TaskName: "t_late_dissent",
		Content: "deliverable with hidden bug caught late",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: env.swarmID, CallerConvID: env.vA.ConversationID, TaskName: "t_late_dissent",
		Dissent: false, Assessment: "slot-1 approved",
	}); err != nil {
		t.Fatalf("WitnessReview(ver-a): %v", err)
	}

	// Mark ver-b confirmed lost (without destroying its member record) so Eventum repairs slot-2 to ver-c,
	// and then partitioned ver-b wakes up late with a credible signed blocking dissent.
	if err := env.mgr.MarkReviewerConfirmedLoss(env.swarmID, "t_late_dissent", env.vB.Name, "partition_lease_lost", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
		t.Fatalf("MarkReviewerConfirmedLoss: %v", err)
	}
	clk := newE2EFakeClock(time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC))
	rec, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir:     env.dataDir,
		BaseURL:     env.ts.URL,
		BearerToken: env.token,
		HTTPClient:  env.ts.Client(),
		Clock:       clk,
		SwarmMgr:    env.mgr,
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler: %v", err)
	}
	defer rec.Stop()

	rep1, err := rec.ReconcileSwarm(ctx, env.swarmID)
	if err != nil || rep1.RepairsApplied != 1 {
		t.Fatalf("expected slot-2 repair applied, got rep=%+v err=%v", rep1, err)
	}

	// Fenced ver-b submits late authenticated blocking dissent!
	heldTask, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: env.swarmID, CallerConvID: env.vB.ConversationID, TaskName: "t_late_dissent",
		Dissent: true, Assessment: "CRITICAL: use-after-free in transaction commit path",
	})
	if err != nil {
		t.Fatalf("late authenticated dissent should be captured onto safety hold, got err: %v", err)
	}
	if heldTask.Status != swarm.TaskStatusWaitingHold {
		t.Fatalf("expected task status WaitingHold after late dissent, got %s", heldTask.Status)
	}
	if heldTask.ReviewSlotState == nil || !heldTask.ReviewSlotState.SafetyHold || len(heldTask.ReviewSlotState.LateAuditVerdicts) != 1 {
		t.Fatalf("expected SafetyHold=true and 1 LateAuditVerdict, got %+v", heldTask.ReviewSlotState)
	}

	// Attempting to accept settlement while on safety hold MUST fail closed.
	if _, err := env.mgr.ResolveTask(swarm.ResolveTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "t_late_dissent",
		Outcome: "accept", Reason: "must fail closed on safety hold",
	}); err == nil {
		t.Fatalf("expected ResolveTask(accept) to fail closed under safety hold")
	}

	// Eventum reconciler observes late dissent and preserves visible safety hold + attention row.
	rep2, err := rec.ReconcileSwarm(ctx, env.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm after late dissent: %v", err)
	}
	foundHold := false
	for _, row := range rep2.AttentionRows {
		if row.TaskName == "t_late_dissent" && row.State == reviewwatch.StateSafetyHold {
			foundHold = true
		}
	}
	if !foundHold {
		t.Fatalf("expected Eventum SafetyHold attention row for t_late_dissent, got rows=%+v obligations=%+v", rep2.AttentionRows, rep2.Obligations)
	}
}

func TestEventumReviewE2E_LocalReviewAndSettlementWorksWithEventumStopped(t *testing.T) {
	env := setupReviewE2EEnv(t)
	// Eventum reconciler is intentionally NEVER started (simulating stopped Eventum).

	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, Name: "t_eventum_stopped",
		Purpose:   "Standard local review submission and settlement with Eventum stopped",
		Witnesses: []string{env.vA.Name, env.vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "t_eventum_stopped", Assignee: env.w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := env.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID, TaskName: "t_eventum_stopped",
		Content: "local deliverable settled cleanly without Eventum running",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: env.swarmID, CallerConvID: env.vA.ConversationID, TaskName: "t_eventum_stopped",
		Dissent: false, Assessment: "approved locally by A",
	}); err != nil {
		t.Fatalf("WitnessReview(A): %v", err)
	}
	if _, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: env.swarmID, CallerConvID: env.vB.ConversationID, TaskName: "t_eventum_stopped",
		Dissent: false, Assessment: "approved locally by B",
	}); err != nil {
		t.Fatalf("WitnessReview(B): %v", err)
	}

	snap, ok := env.mgr.GetSwarm(env.swarmID)
	if !ok || snap.Tasks["t_eventum_stopped"].Status != swarm.TaskStatusAccepted {
		t.Fatalf("expected t_eventum_stopped accepted with Eventum stopped, got %+v", snap.Tasks["t_eventum_stopped"])
	}
	sett, _, err := env.mgr.ExportReviewSlotSettlement(env.swarmID, "t_eventum_stopped")
	if err != nil {
		t.Fatalf("ExportReviewSlotSettlement: %v", err)
	}
	slotSt, err := env.mgr.ReviewSlotTaskSnapshot(env.swarmID, "t_eventum_stopped")
	if err != nil {
		t.Fatalf("ReviewSlotTaskSnapshot: %v", err)
	}
	if _, err := nex.VerifyReviewSlotSettlement(sett, nex.ReviewSlotSettlementPins{
		ExpectedAuthority:      slotSt.AuthorityPub.ID(),
		ExpectedTaskID:         snap.Tasks["t_eventum_stopped"].TaskID,
		ExpectedWorkGeneration: 1,
	}); err != nil {
		t.Fatalf("VerifyReviewSlotSettlement with Eventum stopped: %v", err)
	}
}

func TestEventumReviewE2E_SilenceNeverAuthorizesSwap(t *testing.T) {
	env := setupReviewE2EEnv(t)
	ctx := context.Background()

	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, Name: "t_silent_no_swap",
		Purpose:   "Elapsed time alone must only probe then needs_attention, never swap",
		Witnesses: []string{env.vA.Name, env.vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "t_silent_no_swap", Assignee: env.w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := env.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID, TaskName: "t_silent_no_swap",
		Content: "deliverable awaiting silent reviewer",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	clk := newE2EFakeClock(time.Now().UTC().Add(1 * time.Minute))
	rec, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir:     env.dataDir,
		BaseURL:     env.ts.URL,
		BearerToken: env.token,
		HTTPClient:  env.ts.Client(),
		Clock:       clk,
		SwarmMgr:    env.mgr,
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler: %v", err)
	}
	defer rec.Stop()

	// Advance fake clock well past all 3 exponential probe backoff windows.
	var lastRep reviewwatch.ReconcileReport
	for i := 0; i < 6; i++ {
		clk.Advance(10 * time.Minute)
		lastRep, err = rec.ReconcileSwarm(ctx, env.swarmID)
		if err != nil {
			t.Fatalf("ReconcileSwarm[%d]: %v", i, err)
		}
		if lastRep.RepairsApplied != 0 {
			t.Fatalf("elapsed time alone must NEVER apply repairs, got %d at step %d", lastRep.RepairsApplied, i)
		}
	}
	if len(lastRep.AttentionRows) < 2 {
		t.Fatalf("expected needs_attention rows after probe budget exhausted, got %+v", lastRep.AttentionRows)
	}
	slotSt, err := env.mgr.ReviewSlotTaskSnapshot(env.swarmID, "t_silent_no_swap")
	if err != nil {
		t.Fatalf("ReviewSlotTaskSnapshot: %v", err)
	}
	for _, sl := range slotSt.Slots {
		if sl.CurrentEpoch != 1 {
			t.Fatalf("expected silent slot %s to stay at epoch 1, got %d", sl.SlotID, sl.CurrentEpoch)
		}
	}

	// Verify daemon defaultReviewPortAllowedPrincipals rejects unlisted principals with ErrKindDenied.
	rogueClient, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         env.ts.URL,
		BearerToken:     env.token,
		CallerPrincipal: "rogue-external-caller",
		HTTPClient:      env.ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient(rogue): %v", err)
	}
	if _, err := rogueClient.SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: env.swarmID}); contract.ErrorKindOf(err) != contract.ErrKindDenied {
		t.Fatalf("expected ErrKindDenied for unlisted principal on daemon allowlist, got err=%v kind=%s", err, contract.ErrorKindOf(err))
	}
}

// The first observer pass can run after rejection and auto-reclaim have
// replaced the task's live slot. Both generations must still reach Eventum.
func TestEventumReviewE2E_DelayedObserverPreservesRejectedGeneration(t *testing.T) {
	env := setupReviewE2EEnvWithSettlement(t, false)
	const task = "candidate"
	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, Name: task, Purpose: "Review two generations",
		Witnesses: []string{env.vA.Name},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: task, Assignee: env.w1.Name,
	}); err != nil {
		t.Fatal(err)
	}
	for i, outcome := range []string{"reject", "accept"} {
		if _, err := env.mgr.ReportWork(swarm.ReportWorkRequest{
			SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID, TaskName: task, Content: fmt.Sprintf("candidate %d", i+1),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
			SwarmID: env.swarmID, CallerConvID: env.vA.ConversationID, TaskName: task, Dissent: i == 0, Assessment: outcome,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := env.mgr.ResolveTask(swarm.ResolveTaskRequest{
			SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: task, Outcome: outcome, Reason: outcome, AutoReclaim: i == 0,
		}); err != nil {
			t.Fatal(err)
		}
	}
	ctx := t.Context()
	scope := evnectere.ReviewScope{SwarmID: env.swarmID, CallerPrincipal: defaultEventumReviewPrincipal}
	history, err := env.mgr.ReviewPort().ObserveReviews(ctx, scope, "")
	if err != nil {
		t.Fatal(err)
	}
	var rejected []evnectere.ReviewEvent
	for _, e := range history.Events {
		if e.Subject.Generation == 1 {
			rejected = append(rejected, e)
		}
	}
	if !completeReview(rejected) {
		t.Fatalf("expected a retained rejection, got %d events", len(rejected))
	}
	if completeReview(rejected[1:]) || completeReview(rejected[:2]) {
		t.Fatal("incomplete terminal history allowed")
	}
	if !validReviewPage(scope, 0, history) {
		t.Fatal("valid page rejected")
	}
	bad := history
	bad.Events = []evnectere.ReviewEvent{rejected[1], rejected[0], rejected[2]}
	if validReviewPage(scope, 0, bad) || completeReview(bad.Events) {
		t.Fatal("unordered page allowed")
	}
	bad.Events = []evnectere.ReviewEvent{rejected[0], rejected[1], rejected[0], rejected[2]}
	if validReviewPage(scope, 0, bad) || completeReview(bad.Events) {
		t.Fatal("a reopened slot was treated as settled")
	}
	bad.Events = []evnectere.ReviewEvent{rejected[0], rejected[1], rejected[1], rejected[2]}
	if validReviewPage(scope, 0, bad) || completeReview(bad.Events) {
		t.Fatal("duplicate review allowed")
	}
	invalid := append([]evnectere.ReviewEvent(nil), rejected...)
	invalid[1].Subject.SubjectDigest = "different"
	if completeReview(invalid) {
		t.Fatal("mixed subject digests allowed")
	}
	for _, mode := range []string{"delayed", "interrupted"} {
		t.Run(mode, func(t *testing.T) {
			cfg := eventumReviewConfig{DataDir: t.TempDir(), BaseURL: env.ts.URL, BearerToken: env.token, HTTPClient: env.ts.Client(), SwarmMgr: env.mgr}
			open := func() *eventumReviewReconciler {
				t.Helper()
				rec, err := newEventumReviewReconciler(cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(rec.Stop)
				return rec
			}
			if mode == "interrupted" {
				rec := open()
				if err := rec.store.SaveCursor(t.Context(), reviewwatch.ScopeKey(scope), "0", time.Now()); err != nil {
					t.Fatal(err)
				}
				// Commit the processed-event marker for the dissent, then interrupt
				// before the corresponding obligation update reaches SQLite.
				injected := errors.New("interrupt after dissent marker")
				key := rejected[1].SourceID + "|" + string(rejected[1].Cursor)
				rec.store.SetCrashHook(func(_ context.Context, point reviewwatch.CrashPoint, k string) error {
					if point == reviewwatch.CrashAfterEventIngest && k == key {
						return injected
					}
					return nil
				})
				if _, err := rec.ReconcileSwarm(t.Context(), env.swarmID); !errors.Is(err, injected) {
					t.Fatalf("expected interrupted write, got %v", err)
				}
				rec.Stop()
			}
			for pass := 1; pass <= 2; pass++ {
				rec := open()
				report, err := rec.ReconcileSwarm(t.Context(), env.swarmID)
				if err != nil {
					rec.Stop()
					t.Fatal(err)
				}
				rows, err := rec.store.ListObligations(t.Context(), env.swarmID)
				rec.Stop()
				if err != nil {
					t.Fatal(err)
				}
				got := map[uint64]bool{}
				for _, ob := range rows {
					if ob.Subject.TaskName != task || !ob.Subject.Settled || len(ob.Verdicts) != 1 {
						t.Fatalf("pass %d unexpected obligation %q gen=%d settled=%v verdicts=%d", pass, ob.Subject.TaskName, ob.Subject.Generation, ob.Subject.Settled, len(ob.Verdicts))
					}
					got[ob.Subject.Generation] = ob.Verdicts[0].Approve
				}
				if _, one := got[1]; !one || len(rows) != 2 || len(got) != 2 || got[1] || !got[2] || report.RepairsApplied != 0 {
					t.Fatalf("pass %d: got approvals=%v repairs=%d, want 1:false 2:true and no repairs", pass, got, report.RepairsApplied)
				}
			}
		})
	}
}

func TestEventumReviewE2E_ProbeHookAndAttentionSurfacing(t *testing.T) {
	env := setupReviewE2EEnv(t)
	ctx := context.Background()

	if _, err := env.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, Name: "t_probe_e2e",
		Purpose:   "Verify Eventum ProbeHook re-wake, LS killed -> P2A repair, and attention surfacing",
		Witnesses: []string{env.vA.Name, env.vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := env.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: env.swarmID, CallerConvID: env.coord, TaskName: "t_probe_e2e", Assignee: env.w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := env.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: env.swarmID, CallerConvID: env.w1.ConversationID, TaskName: "t_probe_e2e",
		Content: "deliverable for Eventum ProbeHook E2E verification",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	waitForCondition(t, 2*time.Second, "initial wakes to ver-a and ver-b", func() bool {
		return env.fakeLS.wakeCount(env.vA.ConversationID) >= 1 && env.fakeLS.wakeCount(env.vB.ConversationID) >= 1
	})

	// ver-a is actively RUNNING; ver-b is IDLE (silent).
	env.fakeLS.setStatus(env.vA.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	env.fakeLS.setStatus(env.vB.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	wakesABefore := env.fakeLS.wakeCount(env.vA.ConversationID)
	wakesBBefore := env.fakeLS.wakeCount(env.vB.ConversationID)
	wakesCBefore := env.fakeLS.wakeCount(env.vC.ConversationID)
	wakesCoordBefore := env.fakeLS.wakeCount(env.coord)

	clk := newE2EFakeClock(time.Now().UTC())
	rec, err := newEventumReviewReconciler(eventumReviewConfig{
		DataDir:     env.dataDir,
		BaseURL:     env.ts.URL,
		BearerToken: env.token,
		HTTPClient:  env.ts.Client(),
		Clock:       clk,
		SwarmMgr:    env.mgr,
	})
	if err != nil {
		t.Fatalf("newEventumReviewReconciler: %v", err)
	}
	defer rec.Stop()

	// Initial ingest (zero probes yet) + advance past first probe window.
	if _, err := rec.ReconcileSwarm(ctx, env.swarmID); err != nil {
		t.Fatalf("ReconcileSwarm(init): %v", err)
	}
	clk.Advance(10 * time.Minute)
	rep1, err := rec.ReconcileSwarm(ctx, env.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm(probe1): %v", err)
	}
	if rep1.ProbesSent == 0 || rep1.RepairsApplied != 0 {
		t.Fatalf("expected probe sent with 0 repairs, got probes=%d repairs=%d", rep1.ProbesSent, rep1.RepairsApplied)
	}
	waitForCondition(t, 2*time.Second, "probe re-wake delivered to idle ver-b", func() bool {
		return env.fakeLS.wakeCount(env.vB.ConversationID) == wakesBBefore+1
	})
	time.Sleep(40 * time.Millisecond)
	if gotA := env.fakeLS.wakeCount(env.vA.ConversationID); gotA != wakesABefore {
		t.Fatalf("RUNNING verifier ver-a must NOT receive probe re-wake: before=%d after=%d", wakesABefore, gotA)
	}

	// Now LS reports ver-b Killed -> next probe records objective confirmed_terminal_loss,
	// and the subsequent reconcile repairs slot-2 in-place to ver-c (gen stays 1)!
	env.fakeLS.setKilled(env.vB.ConversationID, true)
	clk.Advance(15 * time.Minute)
	if _, err := rec.ReconcileSwarm(ctx, env.swarmID); err != nil {
		t.Fatalf("ReconcileSwarm(probe-killed): %v", err)
	}
	repRepair, err := rec.ReconcileSwarm(ctx, env.swarmID)
	if err != nil {
		t.Fatalf("ReconcileSwarm(repair): %v", err)
	}
	if repRepair.RepairsApplied != 1 {
		t.Fatalf("expected 1 in-place P2A slot repair after LS killed probe, got %d (decisions=%+v)", repRepair.RepairsApplied, repRepair.Decisions)
	}
	waitForCondition(t, 2*time.Second, "repaired slot wake to ver-c", func() bool {
		return env.fakeLS.wakeCount(env.vC.ConversationID) > wakesCBefore
	})
	if gotA := env.fakeLS.wakeCount(env.vA.ConversationID); gotA != wakesABefore {
		t.Fatalf("RUNNING sibling ver-a must stay untouched across slot-2 repair: before=%d after=%d", wakesABefore, gotA)
	}
	// Replacement ver-c approves slot-2 cleanly so only slot-1 (ver-a) remains pending.
	if _, err := env.mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: env.swarmID, CallerConvID: env.vC.ConversationID, TaskName: "t_probe_e2e",
		Dissent: false, Assessment: "slot-2 replacement approved",
	}); err != nil {
		t.Fatalf("WitnessReview(ver-c): %v", err)
	}

	// Exhaust ver-a's probe budget while RUNNING -> reconcileOne must NOT false-alarm @coordinator.
	for i := 0; i < 4; i++ {
		clk.Advance(15 * time.Minute)
		rec.reconcileOne(ctx, env.swarmID)
	}
	time.Sleep(40 * time.Millisecond)
	if gotCoord := env.fakeLS.wakeCount(env.coord); gotCoord != wakesCoordBefore {
		t.Fatalf("must not wake coordinator while ver-a is RUNNING: before=%d after=%d", wakesCoordBefore, gotCoord)
	}

	// Now ver-a goes IDLE -> reconcileOne surfaces attention and wakes @coordinator ONCE (deduped).
	env.fakeLS.setStatus(env.vA.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	rec.reconcileOne(ctx, env.swarmID)
	waitForCondition(t, 2*time.Second, "coordinator attention wake for idle exhausted ver-a", func() bool {
		return env.fakeLS.wakeCount(env.coord) == wakesCoordBefore+1
	})
	rec.reconcileOne(ctx, env.swarmID)
	time.Sleep(40 * time.Millisecond)
	if gotCoord := env.fakeLS.wakeCount(env.coord); gotCoord != wakesCoordBefore+1 {
		t.Fatalf("expected deduplicated coordinator attention wake, before=%d after=%d", wakesCoordBefore, gotCoord)
	}
}
