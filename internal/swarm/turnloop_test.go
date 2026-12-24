package swarm

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

func newTurnLoopTestManager(t *testing.T, maxLocal int) (*Manager, *testFakeLS, string) {
	t.Helper()
	if maxLocal > 0 {
		t.Setenv(EnvMaxLocalActive, fmt.Sprintf("%d", maxLocal))
	}
	dir := t.TempDir()
	fakeLS := newTestFakeLS()
	fakeLS.setModels([]lsclient.ModelInfo{
		{Label: "Gemini Pro Max", ModelEnum: "MODEL_GEMINI_PRO_MAX"},
		{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO"},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_GEMINI_FLASH_NEXT"},
		{Label: "Gemini Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE"},
		{Label: "Claude Opus (High)", ModelEnum: "MODEL_CLAUDE_OPUS_HIGH"},
	})
	mgr, err := NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(5*time.Second, 5*time.Millisecond)
	t.Cleanup(mgr.Close)
	return mgr, fakeLS, dir
}

func initTestSwarmForTurnLoop(t *testing.T, mgr *Manager, title string, autoDispatch bool) (*SwarmSnapshot, string) {
	t.Helper()
	coordConv := "conv-coord-" + sanitizeTurnLoopToken(title, 20)
	ad := autoDispatch
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             title,
		GoalPurpose:       "Verify native reasoning loop integration on real Manager",
		CoordinatorConvID: coordConv,
		AutoDispatch:      &ad,
		AutoSettle:        true,
		WorkspaceURIs:     []string{t.TempDir()},
	})
	if err != nil {
		t.Fatalf("InitSwarm(%s): %v", title, err)
	}
	return snap, coordConv
}

func TestTurnLoop_BootstrapAndRedactedUIAPI(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 0, 0, 0, time.UTC), "boot-bootstrap")

	var pushed []evidence.TurnDetail
	var pushMu sync.Mutex
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:                filepath.Join(dir, "turnloop.sqlite"),
		Clock:                 clk,
		HostRuntime:           contract.RuntimeCodex,
		DriverHooksWired:      true,
		PublishBoardDecisions: true,
		OnDecision: func(_ string, detail evidence.TurnDetail) {
			pushMu.Lock()
			pushed = append(pushed, detail)
			pushMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}
	if _, dupErr := mgr.EnableTurnLoop(ctx, TurnLoopConfig{DBPath: filepath.Join(dir, "dup.sqlite")}); !errors.Is(dupErr, ErrTurnLoopAlreadyEnabled) {
		t.Fatalf("expected ErrTurnLoopAlreadyEnabled, got %v", dupErr)
	}
	if mgr.TurnLoop() != ctrl || mgr.TurnLoopService() == nil || mgr.TurnLoopEvidence() == nil {
		t.Fatal("expected TurnLoop / TurnLoopService / TurnLoopEvidence bootstrap accessors to be non-nil")
	}

	snap, _ := initTestSwarmForTurnLoop(t, mgr, "bootstrap-ui", false)
	if mgr.TurnLoopRevision() == 0 {
		t.Fatal("expected InitSwarm startup hook to advance TurnLoopRevision")
	}
	ov, ok := mgr.TurnLoopOverview(0, 10)
	if !ok || len(ov.Cards) == 0 {
		t.Fatalf("expected redacted TurnLoopOverview cards, got ok=%v len=%d", ok, len(ov.Cards))
	}
	cards, latestSeq, _, ok := mgr.TurnLoopCards(0, 10)
	if !ok || len(cards) == 0 || latestSeq == 0 {
		t.Fatalf("expected TurnLoopCards, got ok=%v len=%d latest=%d", ok, len(cards), latestSeq)
	}
	detail, found := mgr.TurnLoopDecisionDetail(cards[0].DecisionID)
	if !found {
		t.Fatalf("expected TurnLoopDecisionDetail for %q", cards[0].DecisionID)
	}
	if err := detail.Card.ValidatePublicSafe(); err != nil {
		t.Fatalf("decision card failed ValidatePublicSafe: %v", err)
	}
	if err := mgr.TurnLoopEvidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews failed: %v", err)
	}
	if _, ok := mgr.TurnLoopMetrics(); !ok {
		t.Fatal("expected TurnLoopMetrics available")
	}
	if _, ok := mgr.TurnLoopMissedParallelism(); !ok {
		t.Fatal("expected TurnLoopMissedParallelism available")
	}
	if pts, _, _, ok := mgr.TurnLoopTimeline(0, 10); !ok || len(pts) == 0 {
		t.Fatalf("expected TurnLoopTimeline points, got ok=%v len=%d", ok, len(pts))
	}
	stats, ok := mgr.TurnLoopStats()
	if !ok || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected ExtraInferenceCalls==0, got ok=%v stats=%+v", ok, stats)
	}
	pushMu.Lock()
	pushedCount := len(pushed)
	pushMu.Unlock()
	if pushedCount == 0 {
		t.Fatal("expected OnDecision callback to receive redacted TurnDetail")
	}

	// Verify redacted board notice was published without recursion.
	entries, _, err := mgr.ReadBoard(snap.SwarmID, "conv-coord-bootstrap-ui", 0, "", "", "", 50)
	if err != nil {
		t.Fatalf("ReadBoard: %v", err)
	}
	foundNotice := false
	for _, e := range entries {
		if e.Action == "turnloop_decision" {
			foundNotice = true
			break
		}
	}
	if !foundNotice {
		t.Fatal("expected redacted turnloop_decision entry on swarm board")
	}
}

func TestTurnLoop_FivePlusSixty_EligibleExpansionVsRestraint(t *testing.T) {
	t.Run("1a_five_busy_sixty_ready_expand_in_one_decision_reuse_idle_first", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 65)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 10, 0, 0, time.UTC), "boot-5-60")

		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "five-plus-sixty", false)
		// Create 65 independent ready tasks.
		reqs := make([]CreateTaskRequest, 65)
		for i := 0; i < 65; i++ {
			reqs[i] = CreateTaskRequest{
				Name:    fmt.Sprintf("task-%02d", i+1),
				Purpose: fmt.Sprintf("Independent shard %d", i+1),
			}
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, reqs); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		// 5 busy workers holding task-01..task-05 + 3 parked idle workers ready to reuse first.
		busyTasks := []string{"task-01", "task-02", "task-03", "task-04", "task-05"}
		if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "busy", Tasks: busyTasks,
			Role: RoleWorker, Brief: "Busy baseline worker",
		}); err != nil {
			t.Fatalf("SpawnMemberBatch(busy): %v", err)
		}
		if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "idle", N: 3,
			Role: RoleWorker, StartParked: true, Brief: "Idle parked reusable worker",
		}); err != nil {
			t.Fatalf("SpawnMemberBatch(idle): %v", err)
		}

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-1a.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			MaxMemberSlots:   65,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
			EventID:       "turn-5-60-1",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "turn-1",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		})
		if err != nil {
			t.Fatalf("ObserveLogicalTurn: %v", err)
		}
		if cyc.Batch.TargetActive != 65 {
			t.Fatalf("expected TargetActive=65 in one decision, got %d (dispositions=%+v)", cyc.Batch.TargetActive, cyc.Batch.Dispositions.Workforce)
		}

		// Verify all 65 tasks are now active leases on real Manager (3 idle reused + 57 batch spawned).
		after, ok := mgr.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatalf("GetSwarm(%s) not found", snap.SwarmID)
		}
		activeTaskCount := 0
		for _, tk := range after.Tasks {
			if tk.Status == TaskStatusActive {
				activeTaskCount++
			}
		}
		if activeTaskCount != 65 {
			t.Fatalf("expected all 65 tasks actively leased after single decision, got %d", activeTaskCount)
		}
		// Verify idle-1..idle-3 were reused first (each holds an active task lease;
		// no unnecessary extra spawns beyond 57).
		leasedBy := make(map[string]int, 65)
		for _, tk := range after.Tasks {
			if tk.Status == TaskStatusActive && tk.Assignee != "" {
				leasedBy[tk.Assignee]++
			}
		}
		for _, idleName := range []string{"idle-1", "idle-2", "idle-3"} {
			mRec := after.Members[idleName]
			if mRec == nil || leasedBy[idleName] != 1 {
				t.Fatalf("expected parked worker @%s to be reused before spawning (member=%v active_leases=%d)", idleName, mRec != nil, leasedBy[idleName])
			}
		}
		if nonCoord := len(after.Members) - 1; nonCoord != 65 {
			t.Fatalf("expected exact 65 non-coordinator members (5 busy + 3 reused + 57 spawned), got %d", nonCoord)
		}
	})

	t.Run("1b_twentyfour_work_plus_six_reviews_target_30_and_explain_35_unused", func(t *testing.T) {
		ctx := context.Background()
		mgr, fakeLS, dir := newTurnLoopTestManager(t, 65)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 15, 0, 0, time.UTC), "boot-1b")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "work-plus-reviews", false)

		// Create 24 work tasks + 6 tasks to be reported for independent review.
		var reqs []CreateTaskRequest
		for i := 1; i <= 24; i++ {
			reqs = append(reqs, CreateTaskRequest{Name: fmt.Sprintf("work-%02d", i), Purpose: "Work item"})
		}
		for i := 1; i <= 6; i++ {
			reqs = append(reqs, CreateTaskRequest{Name: fmt.Sprintf("rev-%02d", i), Purpose: "Review item"})
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, reqs); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		// Spawn 5 workers on work-01..work-05, plus 1 author who reports rev-01..rev-06 and parks.
		if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "busy",
			Tasks: []string{"work-01", "work-02", "work-03", "work-04", "work-05"},
			Role:  RoleWorker, Brief: "Busy worker",
		}); err != nil {
			t.Fatalf("SpawnMemberBatch(busy): %v", err)
		}
		author, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "author-1",
			Role: RoleWorker, Brief: "Author reporting 6 tasks",
		})
		if err != nil {
			t.Fatalf("SpawnMember(author): %v", err)
		}
		// Spawn 6 parked verifiers and pin rev-0i -> ver-0i. RequiredWitnesses are
		// fixed at claim time and WitnessReview rejects everyone else, so six
		// genuinely parallel reviews need six distinct assigned witnesses.
		verNames := make([]string, 0, 6)
		verConvs := make([]string, 0, 6)
		for i := 1; i <= 6; i++ {
			v, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: fmt.Sprintf("ver-%02d", i),
				Role: RoleVerifier, StartParked: true, Brief: "Parked verifier",
			})
			if err != nil {
				t.Fatalf("SpawnMember(ver-%02d): %v", i, err)
			}
			verNames = append(verNames, v.Name)
			verConvs = append(verConvs, v.ConversationID)
		}
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-1b.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			MaxMemberSlots:   65,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		// Report rev-01..rev-06 with TurnLoop active (DisableAutoHooks=true): ReportWork
		// defers waking the 6 parked assigned verifiers so all 6 remain cleanly parked
		// and eligible for parallel review dispatch on the single ObserveLogicalTurn below.
		for i := 1; i <= 6; i++ {
			tn := fmt.Sprintf("rev-%02d", i)
			if _, err := mgr.ClaimTask(ClaimTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: tn, Assignee: author.Name,
				Witness: verNames[i-1],
			}); err != nil {
				t.Fatalf("ClaimTask(%s): %v", tn, err)
			}
			if _, err := mgr.ReportWork(ReportWorkRequest{
				SwarmID: snap.SwarmID, CallerConvID: author.ConversationID, TaskName: tn,
				Content: "verified output " + tn, Summary: "done " + tn, Outcome: nex.WorkCompleted,
			}); err != nil {
				t.Fatalf("ReportWork(%s): %v", tn, err)
			}
		}
		sentBefore := make([]int, 6)
		for i, conv := range verConvs {
			sentBefore[i] = len(fakeLS.sentFor(conv))
			if sentBefore[i] != 0 {
				t.Fatalf("expected deferred verifier %s to have 0 wakes before ObserveLogicalTurn, got %d", verNames[i], sentBefore[i])
			}
		}
		// Kill author so active count is strictly the 5 busy workers.
		if _, err := mgr.KillMember(ctx, snap.SwarmID, coordConv, author.Name, false); err != nil {
			t.Fatalf("KillMember(author): %v", err)
		}

		cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
			EventID:       "turn-1b",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "turn-1b",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		})
		if err != nil {
			t.Fatalf("ObserveLogicalTurn: %v", err)
		}
		if cyc.Batch.TargetActive != 30 {
			t.Fatalf("expected TargetActive=30 (5 active + 19 work + 6 reviews), got %d (rebase=%d stale=%v actions=%+v results=%+v)", cyc.Batch.TargetActive, cyc.RebaseCount, cyc.StaleDetected, cyc.Batch.Actions, cyc.ActionResults)
		}
		if cyc.Batch.Dispositions.Verification.Status != contract.DispositionAct {
			t.Fatalf("expected Verification=act, got %+v (target=%d rebase=%d stale=%v actions=%+v results=%+v)", cyc.Batch.Dispositions.Verification, cyc.Batch.TargetActive, cyc.RebaseCount, cyc.StaleDetected, cyc.Batch.Actions, cyc.ActionResults)
		}
		if strings.TrimSpace(cyc.Batch.UnusedSlotsExplanation) == "" {
			t.Fatal("expected explicit unused-slots explanation for the 35 remaining open slots")
		}
		after, ok := mgr.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatalf("GetSwarm(%s) not found", snap.SwarmID)
		}
		activeWork := 0
		for i := 1; i <= 24; i++ {
			if tk := after.Tasks[fmt.Sprintf("work-%02d", i)]; tk != nil && tk.Status == TaskStatusActive {
				activeWork++
			}
		}
		if activeWork != 24 {
			t.Fatalf("expected all 24 work items active, got %d", activeWork)
		}
		// Verification must dispatch ONLY assigned witnesses: no fresh verifier is
		// spawned (it could never pass WitnessReview) ...
		for name := range after.Members {
			if strings.HasPrefix(name, "tlv-") {
				t.Fatalf("turn loop spawned non-assigned verifier %q for witness-pinned reviews", name)
			}
		}
		// ... and every dispatched reviewer is woken for its own task and succeeds
		// at the real Manager.WitnessReview.
		for i := 1; i <= 6; i++ {
			tn := fmt.Sprintf("rev-%02d", i)
			conv := verConvs[i-1]
			deadline := time.Now().Add(3 * time.Second)
			woken := false
			for !woken {
				sent := fakeLS.sentFor(conv)
				for _, sm := range sent[min(sentBefore[i-1], len(sent)):] {
					if strings.Contains(fmt.Sprintf("%+v", sm), tn) {
						woken = true
					}
				}
				if woken || time.Now().After(deadline) {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !woken {
				t.Fatalf("expected turn loop to wake assigned witness %s for %s", verNames[i-1], tn)
			}
			if _, err := mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: snap.SwarmID, CallerConvID: conv, TaskName: tn,
				Dissent: false, Assessment: "Verified " + tn,
			}); err != nil {
				t.Fatalf("WitnessReview(%s by %s) must succeed for the dispatched reviewer: %v", tn, verNames[i-1], err)
			}
		}
	})

	t.Run("1c_serial_restraint_stays_at_five", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 65)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 20, 0, 0, time.UTC), "boot-1c")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "serial-restraint", false)

		// 5 active serial chain roots + 5 chained waiting_deps successors (0 independent ready tasks).
		var reqs []CreateTaskRequest
		for i := 1; i <= 5; i++ {
			reqs = append(reqs, CreateTaskRequest{Name: fmt.Sprintf("stage1-%d", i), Purpose: "Serial step 1"})
		}
		for i := 1; i <= 5; i++ {
			reqs = append(reqs, CreateTaskRequest{
				Name:      fmt.Sprintf("stage2-%d", i),
				Purpose:   "Serial step 2",
				DependsOn: []PendingTaskDep{{TaskName: fmt.Sprintf("stage1-%d", i)}},
			})
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, reqs); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ser",
			Tasks: []string{"stage1-1", "stage1-2", "stage1-3", "stage1-4", "stage1-5"},
			Role:  RoleWorker, Brief: "Serial worker",
		}); err != nil {
			t.Fatalf("SpawnMemberBatch: %v", err)
		}

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-1c.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			MaxMemberSlots:   65,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
			EventID:       "turn-serial",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "turn-serial",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		})
		if err != nil {
			t.Fatalf("ObserveLogicalTurn: %v", err)
		}
		if cyc.Batch.TargetActive != 5 || len(cyc.Batch.Actions) != 0 {
			t.Fatalf("expected serial restraint staying at 5 with 0 actions, got target=%d actions=%d", cyc.Batch.TargetActive, len(cyc.Batch.Actions))
		}
		if cyc.Batch.Dispositions.Workforce.Reason != contract.ReasonSerialFrontier {
			t.Fatalf("expected ReasonSerialFrontier, got %+v", cyc.Batch.Dispositions.Workforce)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after.Members)-1 != 5 {
			t.Fatalf("expected still 5 non-coordinator members, got %d", len(after.Members)-1)
		}
	})

	t.Run("1d_resource_limited_12_fit_then_release_without_turns", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 65)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 25, 0, 0, time.UTC), "boot-1d")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "resource-cap-12", false)

		reqs := make([]CreateTaskRequest, 25)
		for i := range reqs {
			reqs[i] = CreateTaskRequest{Name: fmt.Sprintf("job-%02d", i+1), Purpose: "Bounded job"}
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, reqs); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "base",
			Tasks: []string{"job-01", "job-02", "job-03", "job-04", "job-05"},
			Role:  RoleWorker, Brief: "Baseline worker",
		}); err != nil {
			t.Fatalf("SpawnMemberBatch: %v", err)
		}

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-1d.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			MaxMemberSlots:   65,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		// Memory limits free headroom to exactly 12 fitting profiles (12 * 1024 MiB).
		if err := ctrl.SetPoolCapacityOverride(&contract.PoolCapacitySnapshot{
			PoolID:          ctrl.PoolID(),
			PoolIncarnation: "inc-1d",
			OwnerEpoch:      1,
			Envelope:        contract.ResourceVector{CPUMilli: 64000, MemoryMiB: 65536},
			Used:            contract.ResourceVector{CPUMilli: 5000, MemoryMiB: 53248},
			Free:            contract.ResourceVector{CPUMilli: 59000, MemoryMiB: 12 * 1024},
		}); err != nil {
			t.Fatalf("SetPoolCapacityOverride: %v", err)
		}

		cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
			EventID:       "turn-1d",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "turn-1d",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		})
		if err != nil {
			t.Fatalf("ObserveLogicalTurn: %v", err)
		}
		if cyc.Batch.TargetActive != 17 { // 5 active + 12 fitting
			t.Fatalf("expected TargetActive=17 (5 + 12 fitting), got %d", cyc.Batch.TargetActive)
		}
		if cyc.Batch.Dispositions.Resources.LimitingDimension != "memory_mib" {
			t.Fatalf("expected limiting_dimension=memory_mib, got %+v", cyc.Batch.Dispositions.Resources)
		}
		after1, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after1.Members)-1 != 17 {
			t.Fatalf("expected exactly 17 members (not 25 blocked workers), got %d", len(after1.Members)-1)
		}

		// Now release memory capacity and fire a non-turn capacity_release event (zero model turns!).
		if err := ctrl.SetPoolCapacityOverride(&contract.PoolCapacitySnapshot{
			PoolID:          ctrl.PoolID(),
			PoolIncarnation: "inc-1d",
			OwnerEpoch:      1,
			Envelope:        contract.ResourceVector{CPUMilli: 64000, MemoryMiB: 65536},
			Used:            contract.ResourceVector{CPUMilli: 17000, MemoryMiB: 17 * 1024},
			Free:            contract.ResourceVector{CPUMilli: 47000, MemoryMiB: 48 * 1024},
		}); err != nil {
			t.Fatalf("SetPoolCapacityOverride(release): %v", err)
		}
		relCyc, err := ctrl.TriggerBetweenTurnEvent(ctx, snap.SwarmID, contract.PhaseCapacityRelease, "", 0, nil)
		if err != nil {
			t.Fatalf("TriggerBetweenTurnEvent: %v", err)
		}
		if !relCyc.NonTurnTrigger || relCyc.Batch.TargetActive != 25 {
			t.Fatalf("expected non-turn release to expand remaining 8 jobs to TargetActive=25, got nonTurn=%v target=%d", relCyc.NonTurnTrigger, relCyc.Batch.TargetActive)
		}
		after2, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after2.Members)-1 != 25 {
			t.Fatalf("expected 25 members after capacity release, got %d", len(after2.Members)-1)
		}
	})

	t.Run("1e_concurrent_turns_serialize_and_never_exceed_openings", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 12)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 30, 0, 0, time.UTC), "boot-1e")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "concurrent-turns", false)

		reqs := make([]CreateTaskRequest, 12)
		for i := range reqs {
			reqs[i] = CreateTaskRequest{Name: fmt.Sprintf("ct-%02d", i+1), Purpose: "Concurrent task"}
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, reqs); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-1e.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			MaxMemberSlots:   12,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
					EventID:       fmt.Sprintf("conc-turn-%d", idx+1),
					Source:        contract.SourceDriver,
					Runtime:       contract.RuntimeCodex,
					SwarmID:       snap.SwarmID,
					MemberName:    fmt.Sprintf("caller-%d", idx+1),
					MemberRole:    contract.RoleCoordinator,
					LogicalTurnID: fmt.Sprintf("ct-%d", idx+1),
					Phase:         contract.PhasePostTurn,
					Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
				})
			}(i)
		}
		wg.Wait()
		for i, e := range errs {
			if e != nil {
				t.Fatalf("concurrent turn %d failed: %v", i+1, e)
			}
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		if nonCoord := len(after.Members) - 1; nonCoord > 12 {
			t.Fatalf("concurrent turns overspawned beyond 12 openings: got %d members", nonCoord)
		}
	})
}

func TestTurnLoop_NoStalledReviewerTokenPolling(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 35, 0, 0, time.UTC), "boot-no-poll")
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "no-reviewer-polling", false)

	// Spawn a parked verifier and verify ZERO LLM messages while waiting.
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-parked",
		Role: RoleVerifier, StartParked: true, Brief: "Independent reviewer",
	})
	if err != nil {
		t.Fatalf("SpawnMember(verifier): %v", err)
	}
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-nopoll.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// Simulate repeated watchdog PeriodicMaintenance ticks + MarkWait confirmations.
	for i := 0; i < 5; i++ {
		mgr.onTurnLoopPeriodic(ctx)
		if _, err := mgr.MarkWait(snap.SwarmID, ver.ConversationID, WakeModeMentions); err != nil {
			t.Fatalf("MarkWait: %v", err)
		}
		clk.Advance(2 * time.Second)
	}
	if sent := fakeLS.sentFor(ver.ConversationID); len(sent) != 0 {
		t.Fatalf("expected ZERO token-polling messages to parked verifier while idle, got %d", len(sent))
	}

	// Now create + claim + report a task while capacity is temporarily zero -> still 0 messages to verifier.
	if err := ctrl.SetPoolCapacityOverride(&contract.PoolCapacitySnapshot{
		PoolID: ctrl.PoolID(), PoolIncarnation: "inc-np", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		Used:     contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		Free:     contract.ResourceVector{CPUMilli: 0, MemoryMiB: 0},
	}); err != nil {
		t.Fatalf("SetPoolCapacityOverride: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rev-target", Purpose: "Task to verify",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "worker-1",
		Role: RoleWorker, TaskName: "rev-target", Brief: "Implement rev-target",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "rev-target",
		Content: "deliverable", Summary: "done", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if sent := fakeLS.sentFor(ver.ConversationID); len(sent) != 0 {
		t.Fatalf("expected ZERO wakes to parked verifier while pool capacity is 0, got %d", len(sent))
	}
	// Release capacity and fire non-turn PhaseCapacityRelease -> parked verifier woken WITHOUT polling!
	if err := ctrl.SetPoolCapacityOverride(&contract.PoolCapacitySnapshot{
		PoolID: ctrl.PoolID(), PoolIncarnation: "inc-np", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		Used:     contract.ResourceVector{CPUMilli: 0, MemoryMiB: 0},
		Free:     contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
	}); err != nil {
		t.Fatalf("SetPoolCapacityOverride(free): %v", err)
	}
	cyc, err := ctrl.TriggerBetweenTurnEvent(ctx, snap.SwarmID, contract.PhaseCapacityRelease, "", 0, nil)
	if err != nil {
		t.Fatalf("TriggerBetweenTurnEvent: %v", err)
	}
	if cyc.Batch.Dispositions.Verification.Status != contract.DispositionAct {
		t.Fatalf("expected Verification=act on capacity release, got %+v", cyc.Batch.Dispositions.Verification)
	}
	fakeLS.waitSentContains(t, ver.ConversationID, "rev-target", 2*time.Second)
	if stats, _ := mgr.TurnLoopStats(); stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 extra inference calls, got %d", stats.ExtraInferenceCalls)
	}
}

func TestTurnLoop_NoRecursionDuringActuation(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 40, 0, 0, time.UTC), "boot-norec")

	var decisions atomic.Int64
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:                filepath.Join(dir, "tl-norec.sqlite"),
		Clock:                 clk,
		HostRuntime:           contract.RuntimeCodex,
		DriverHooksWired:      true,
		PublishBoardDecisions: true,
		OnDecision: func(_ string, _ evidence.TurnDetail) {
			decisions.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "no-recursion", false)
	before := decisions.Load()
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "nr-1", Purpose: "Task 1"},
		{Name: "nr-2", Purpose: "Task 2"},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	// CreateTasksBatch fires exactly 1 decision; actuation spawns 2 workers + claims + posts board card
	// WITHOUT recursively triggering additional turn-loop cycles!
	if delta := decisions.Load() - before; delta != 1 {
		t.Fatalf("expected exactly 1 decision from CreateTasksBatch with zero recursion, got %d", delta)
	}

	// Verify ObserveDriverEvent guards recursion BEFORE adapter.Adapt so a guarded
	// event does not advance the stream monotonic sequence and fabricate a gap.
	streamID := cogito.StreamIdentity{
		Runtime:    contract.RuntimeCodex,
		Source:     contract.SourceDriver,
		Mode:       cogito.ModeDriver,
		SwarmID:    snap.SwarmID,
		MemberName: "worker-rec",
		MemberRole: contract.RoleWorker,
	}
	norm1, _, err := ctrl.ObserveDriverEvent(ctx, streamID, cogito.CodexRawEvent{
		Method:      "turn/completed",
		RawMetadata: cogito.RawMetadata{LogicalTurnID: "drv-rec-1", Progress: contract.ProgressDelta{VerifiedCheckpoints: 1}},
	})
	if err != nil || !norm1.Emitted {
		t.Fatalf("first ObserveDriverEvent: norm=%+v err=%v", norm1, err)
	}
	exitAct := ctrl.enterActuation(snap.SwarmID)
	_, _, guardErr := ctrl.ObserveDriverEvent(ctx, streamID, cogito.CodexRawEvent{
		Method:      "turn/completed",
		RawMetadata: cogito.RawMetadata{LogicalTurnID: "drv-rec-guarded", Progress: contract.ProgressDelta{VerifiedCheckpoints: 1}},
	})
	exitAct()
	if !errors.Is(guardErr, ErrTurnLoopRecursionGuarded) {
		t.Fatalf("expected ErrTurnLoopRecursionGuarded during actuation, got %v", guardErr)
	}
	norm2, _, err := ctrl.ObserveDriverEvent(ctx, streamID, cogito.CodexRawEvent{
		Method:      "turn/completed",
		RawMetadata: cogito.RawMetadata{LogicalTurnID: "drv-rec-2", Progress: contract.ProgressDelta{VerifiedCheckpoints: 1}},
	})
	if err != nil || !norm2.Emitted {
		t.Fatalf("post-guard ObserveDriverEvent: norm=%+v err=%v", norm2, err)
	}
	if norm2.Event.MonotonicSeq != norm1.Event.MonotonicSeq+1 {
		t.Fatalf("guarded ObserveDriverEvent leaked sequence counter: seq1=%d seq2=%d", norm1.Event.MonotonicSeq, norm2.Event.MonotonicSeq)
	}
	if stats, _ := mgr.TurnLoopStats(); stats.Observer.GapsDetected != 0 {
		t.Fatalf("expected 0 sequence gaps after guarded ObserveDriverEvent, got %d", stats.Observer.GapsDetected)
	}
}

func TestTurnLoop_VisibilityBoundaryInterruptionAndIdempotentRecovery(t *testing.T) {
	// Visibility-point invariant:
	//   State becomes visible across the swarm when the Manager mutation
	//   (SpawnMemberBatch / SplitTask / etc.) commits to liveSwarm.
	//   Testing interruption on BOTH sides of that point must converge to ONE
	//   consistent Manager state with ZERO duplicate spawns or duplicate splits.

	t.Run("side_A0_pre_dispatch_outbox_crash_recovers_once_on_restart", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 42, 0, 0, time.UTC), "boot-predisp")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-predisp", false)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "pd-1", Purpose: "Task 1"},
			{Name: "pd-2", Purpose: "Task 2"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		dbPath := filepath.Join(dir, "tl-predisp.sqlite")
		ledgerPath := filepath.Join(dir, "tl-predisp-actions.sqlite")
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			Faults: &TurnLoopFaultHooks{
				Runtime: &turnloopruntime.FaultHooks{
					AfterMarkDispatched: func(_ context.Context, _ string, a contract.Action) error {
						if a.Kind == contract.ActionExpand {
							return errors.New("crash strictly after outbox mark dispatched, before ExecuteAction")
						}
						return nil
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		ev := contract.TurnEvent{
			EventID:       "ev-predisp-1",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "t-predisp-1",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		}
		if _, err := ctrl.ObserveLogicalTurn(ctx, ev); !errors.Is(err, turnloopruntime.ErrInterruptedInFlight) {
			t.Fatalf("expected ErrInterruptedInFlight, got %v", err)
		}
		mid, _ := mgr.GetSwarm(snap.SwarmID)
		if len(mid.Members)-1 != 0 {
			t.Fatalf("expected 0 workers before visibility point, got %d", len(mid.Members)-1)
		}
		// Restart controller on same DBs: startup RecoverAll proves pre-visibility via LookupActionResult(false)
		// and executes the exact expansion ONCE cleanly!
		if err := mgr.DisableTurnLoop(); err != nil {
			t.Fatalf("DisableTurnLoop: %v", err)
		}
		if _, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		}); err != nil {
			t.Fatalf("reopen EnableTurnLoop: %v", err)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after.Members)-1 != 2 {
			t.Fatalf("expected exactly 2 workers after pre-dispatch crash recovery, got %d", len(after.Members)-1)
		}
	})

	t.Run("side_A_pre_visibility_interruption_executes_once_on_recovery", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 45, 0, 0, time.UTC), "boot-previs")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-pre", false)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "pv-1", Purpose: "Task 1"},
			{Name: "pv-2", Purpose: "Task 2"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		var failOnce atomic.Bool
		failOnce.Store(true)
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-previs.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			Faults: &TurnLoopFaultHooks{
				BeforeActuatorCommit: func(_ context.Context, _, _ string, a contract.Action) error {
					if a.Kind == contract.ActionExpand && failOnce.CompareAndSwap(true, false) {
						return errors.New("crash strictly before SpawnMemberBatch visibility point")
					}
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		// First attempt hits pre-visibility fault: runtime.Service records ApplyUnknown because
		// LookupActionResult sees zero spawned members on liveSwarm (pre-visibility).
		ev := contract.TurnEvent{
			EventID:       "ev-previs-1",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "t-previs-1",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		}
		res1, err := ctrl.ObserveLogicalTurn(ctx, ev)
		if err != nil {
			t.Fatalf("ObserveLogicalTurn(previs): %v", err)
		}
		// Zero members should have been spawned before visibility!
		mid, _ := mgr.GetSwarm(snap.SwarmID)
		if len(mid.Members)-1 != 0 {
			t.Fatalf("expected 0 workers after pre-visibility crash, got %d (res=%+v)", len(mid.Members)-1, res1.ActionResults)
		}

		// Next turn cleanly launches exactly 2 workers (1 consistent state).
		ev2 := ev
		ev2.EventID = "ev-previs-2"
		ev2.LogicalTurnID = "t-previs-2"
		if _, err := ctrl.ObserveLogicalTurn(ctx, ev2); err != nil {
			t.Fatalf("ObserveLogicalTurn(retry): %v", err)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after.Members)-1 != 2 {
			t.Fatalf("expected exactly 2 workers after recovery, got %d", len(after.Members)-1)
		}
	})

	t.Run("side_B_post_visibility_pre_ledger_reconciles_with_zero_duplicate_spawns_across_restart", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 50, 0, 0, time.UTC), "boot-postvis")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-post", false)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "post-1", Purpose: "Task 1"},
			{Name: "post-2", Purpose: "Task 2"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		dbPath := filepath.Join(dir, "tl-postvis.sqlite")
		ledgerPath := filepath.Join(dir, "tl-postvis-actions.sqlite")

		// Crash strictly AFTER SpawnMemberBatch became visible on liveSwarm and BEFORE
		// manager_action_executions sealed the result!
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			Faults: &TurnLoopFaultHooks{
				AfterActuatorVisibleBeforeLedger: func(_ context.Context, _, _ string, a contract.Action, _ contract.ActionResult) error {
					if a.Kind == contract.ActionExpand {
						return errors.New("crash after SpawnMemberBatch visible, before action ledger seal")
					}
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		ev := contract.TurnEvent{
			EventID:       "ev-postvis-1",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "t-postvis-1",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		}
		res1, err := ctrl.ObserveLogicalTurn(ctx, ev)
		if err != nil {
			t.Fatalf("ObserveLogicalTurn(postvis): %v", err)
		}
		// Even on the immediate lost-reply reconciliation inside runtime.Service,
		// LookupActionResult inspected liveSwarm deterministic spawn names, sealed
		// the Manager ledger, and returned ApplyApplied without duplicating spawns!
		if len(res1.ActionResults) == 0 || res1.ActionResults[0].Status != contract.ApplyApplied {
			t.Fatalf("expected immediate post-visibility reconciliation to ApplyApplied, got %+v", res1.ActionResults)
		}
		after1, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after1.Members)-1 != 2 {
			t.Fatalf("expected exactly 2 workers after post-visibility reconciliation, got %d", len(after1.Members)-1)
		}

		// Simulate full controller restart on the same SQLite WAL DBs and replay identical event!
		if err := mgr.DisableTurnLoop(); err != nil {
			t.Fatalf("DisableTurnLoop: %v", err)
		}
		ctrl2, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("reopen EnableTurnLoop: %v", err)
		}
		replay, err := ctrl2.ObserveLogicalTurn(ctx, ev)
		if err != nil {
			t.Fatalf("replay ObserveLogicalTurn: %v", err)
		}
		if !replay.Duplicate {
			t.Fatalf("expected exact duplicate suppression across restart, got %+v", replay)
		}
		after2, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after2.Members)-1 != 2 {
			t.Fatalf("expected zero duplicate spawns after restart replay, got %d", len(after2.Members)-1)
		}
	})

	t.Run("side_C_post_ledger_lost_reply_and_runtime_outbox_recovery", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 55, 0, 0, time.UTC), "boot-lostreply")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-lostreply", false)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "lr-1", Purpose: "Task 1"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		dbPath := filepath.Join(dir, "tl-lr.sqlite")
		ledgerPath := filepath.Join(dir, "tl-lr-actions.sqlite")
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
			Faults: &TurnLoopFaultHooks{
				Runtime: &turnloopruntime.FaultHooks{
					AfterActuatorBeforePersist: func(_ context.Context, _ contract.ActionResult) error {
						return errors.New("crash after Manager ledger sealed, before outbox persist")
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		ev := contract.TurnEvent{
			EventID:       "ev-lr-1",
			Source:        contract.SourceDriver,
			Runtime:       contract.RuntimeCodex,
			SwarmID:       snap.SwarmID,
			MemberName:    RoleCoordinator,
			MemberRole:    contract.RoleCoordinator,
			LogicalTurnID: "t-lr-1",
			Phase:         contract.PhasePostTurn,
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		}
		if _, err := ctrl.ObserveLogicalTurn(ctx, ev); !errors.Is(err, turnloopruntime.ErrInterruptedInFlight) {
			t.Fatalf("expected ErrInterruptedInFlight, got %v", err)
		}
		// Close and reopen controller: startup RecoverAll reconciles via Manager ledger with 0 duplicate spawns!
		if err := mgr.DisableTurnLoop(); err != nil {
			t.Fatalf("DisableTurnLoop: %v", err)
		}
		if _, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		}); err != nil {
			t.Fatalf("reopen EnableTurnLoop: %v", err)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		if len(after.Members)-1 != 1 {
			t.Fatalf("expected exactly 1 worker after outbox recovery via Manager ledger, got %d", len(after.Members)-1)
		}
	})

	t.Run("side_B_reconcile_wake_only_review_and_model_switch", func(t *testing.T) {
		ctx := context.Background()
		mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 58, 0, 0, time.UTC), "boot-rec-bm")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-rec-bm", false)

		ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-rec",
			Role: RoleVerifier, StartParked: true, Brief: "Witness",
		})
		if err != nil {
			t.Fatalf("SpawnMember(ver-rec): %v", err)
		}
		w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-taper",
			Role: RoleWorker, Model: "pro-max", AllowSpillover: true, Brief: "Worker",
		})
		if err != nil {
			t.Fatalf("SpawnMember(w-taper): %v", err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rec-rev-1", Purpose: "Review reconcile task",
		}); err != nil {
			t.Fatalf("CreateTask: %v", err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "rec-rev-1", Assignee: w.Name, Witness: ver.Name,
		}); err != nil {
			t.Fatalf("ClaimTask: %v", err)
		}

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-rec-bm.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "rec-rev-1",
			Content: "deliverable", Summary: "done", Outcome: nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork: %v", err)
		}

		// (a) Side-B interruption on wake-only ActionStartVerification reconciles without re-waking.
		var faultOnce atomic.Bool
		ctrl.SetFaultHooks(&TurnLoopFaultHooks{
			AfterActuatorVisibleBeforeLedger: func(_ context.Context, _, _ string, _ contract.Action, _ contract.ActionResult) error {
				if faultOnce.CompareAndSwap(false, true) {
					return ErrTurnLoopFaultInjected
				}
				return nil
			},
		})
		revAct := contract.Action{
			ActionID:      "act-verify-rec",
			Kind:          contract.ActionStartVerification,
			Dimension:     contract.DimVerification,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{ReviewTaskNames: []string{"rec-rev-1"}, ReuseIdleCount: 1},
		}
		if _, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-rec-bm", revAct); !errors.Is(err, ErrTurnLoopFaultInjected) {
			t.Fatalf("expected injected side-B fault on review wake, got %v", err)
		}
		fakeLS.waitSentContains(t, ver.ConversationID, "rec-rev-1", 2*time.Second)
		wakesAfterFirst := len(fakeLS.sentFor(ver.ConversationID))
		resRev, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-rec-bm", revAct)
		if err != nil || resRev.Status != contract.ApplyApplied || !strings.HasPrefix(resRev.ReceiptRef, "reconciled-review-dispatch:") {
			t.Fatalf("expected reconciled wake-only review dispatch, got res=%+v err=%v", resRev, err)
		}
		if got := len(fakeLS.sentFor(ver.ConversationID)); got != wakesAfterFirst {
			t.Fatalf("expected zero duplicate review wakes after side-B reconciliation, had %d now %d", wakesAfterFirst, got)
		}

		// (b) Side-B interruption on ActionTaperModel reconciles via hydrated MemberRecord model state.
		faultOnce.Store(false)
		taperAct := contract.Action{
			ActionID:      "act-taper-rec",
			Kind:          contract.ActionTaperModel,
			Dimension:     contract.DimModels,
			Subject:       contract.ActionSubject{MemberName: w.Name},
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{TargetModel: "flash-next"},
		}
		if _, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-rec-bm", taperAct); !errors.Is(err, ErrTurnLoopFaultInjected) {
			t.Fatalf("expected injected side-B fault on model taper, got %v", err)
		}
		resTaper, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-rec-bm", taperAct)
		if err != nil || resTaper.Status != contract.ApplyApplied || !strings.HasPrefix(resTaper.ReceiptRef, "reconciled-model:") {
			t.Fatalf("expected reconciled model switch, got res=%+v err=%v", resTaper, err)
		}
		afterTaper, _ := mgr.GetSwarm(snap.SwarmID)
		if afterTaper.Members[w.Name].ModelEnum != "MODEL_GEMINI_FLASH_NEXT" {
			t.Fatalf("expected %s switched to MODEL_GEMINI_FLASH_NEXT, got %s", w.Name, afterTaper.Members[w.Name].ModelEnum)
		}
	})

	t.Run("side_B_reconcile_expand_clamped_single_spawn_and_full_idle_reuse", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 7, 59, 0, 0, time.UTC), "boot-rec-clamp")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-rec-clamp", false)

		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "cl-1", Purpose: "Clamped task 1"},
			{Name: "cl-2", Purpose: "Clamped task 2"},
			{Name: "ru-1", Purpose: "Reuse task 1"},
			{Name: "ru-2", Purpose: "Reuse task 2"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		// (a) 1 parked idle worker + SpawnBatchCount: 2 -> execExpand reuses the idle worker
		// for cl-1 and clamps spawnCap to 1, spawning SpawnBaseName ("tlw-<tag>", without "-1").
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-idle-1",
			Role: RoleWorker, StartParked: true, Brief: "Idle worker",
		}); err != nil {
			t.Fatalf("SpawnMember(w-idle-1): %v", err)
		}

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-rec-clamp.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		var faultOnce atomic.Bool
		ctrl.SetFaultHooks(&TurnLoopFaultHooks{
			AfterActuatorVisibleBeforeLedger: func(_ context.Context, _, _ string, _ contract.Action, _ contract.ActionResult) error {
				if faultOnce.CompareAndSwap(false, true) {
					return ErrTurnLoopFaultInjected
				}
				return nil
			},
		})
		clampedAct := contract.Action{
			ActionID:      "act-exp-clamped",
			Kind:          contract.ActionExpand,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				SpawnBatchCount: 2,
				AssignTaskNames: []string{"cl-1", "cl-2"},
			},
		}
		if _, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-clamped-1", clampedAct); !errors.Is(err, ErrTurnLoopFaultInjected) {
			t.Fatalf("expected injected side-B fault on clamped expand, got %v", err)
		}
		midClamped, _ := mgr.GetSwarm(snap.SwarmID)
		membersAfterClamped := len(midClamped.Members)
		resClamped, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-clamped-1", clampedAct)
		if err != nil || resClamped.Status != contract.ApplyApplied || resClamped.ReceiptRef != "reconciled-spawn:1" || resClamped.PendingLaunchCount != 1 {
			t.Fatalf("expected side-B reconciliation reconciled-spawn:1 for clamped spawnCap=1, got res=%+v err=%v", resClamped, err)
		}
		afterClamped, _ := mgr.GetSwarm(snap.SwarmID)
		if len(afterClamped.Members) != membersAfterClamped {
			t.Fatalf("expected zero extra spawns after clamped side-B reconciliation, had %d now %d", membersAfterClamped, len(afterClamped.Members))
		}

		// (b) 2 parked idle workers + SpawnBatchCount: 2 -> execExpand reuses both idle
		// workers for ru-1 & ru-2 (spawnCap=0), leaving zero new spawns.
		for _, name := range []string{"w-idle-a", "w-idle-b"} {
			if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: name,
				Role: RoleWorker, StartParked: true, Brief: "Idle reuse worker",
			}); err != nil {
				t.Fatalf("SpawnMember(%s): %v", name, err)
			}
		}
		faultOnce.Store(false)
		reuseAct := contract.Action{
			ActionID:      "act-exp-reuse",
			Kind:          contract.ActionExpand,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				SpawnBatchCount: 2,
				AssignTaskNames: []string{"ru-1", "ru-2"},
			},
		}
		if _, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-reuse-1", reuseAct); !errors.Is(err, ErrTurnLoopFaultInjected) {
			t.Fatalf("expected injected side-B fault on full-reuse expand, got %v", err)
		}
		midReuse, _ := mgr.GetSwarm(snap.SwarmID)
		membersAfterReuse := len(midReuse.Members)
		resReuse, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-reuse-1", reuseAct)
		if err != nil || resReuse.Status != contract.ApplyApplied || resReuse.ReceiptRef != "reconciled-reuse:2" {
			t.Fatalf("expected side-B reconciliation reconciled-reuse:2 for full idle reuse, got res=%+v err=%v", resReuse, err)
		}
		afterReuse, _ := mgr.GetSwarm(snap.SwarmID)
		if len(afterReuse.Members) != membersAfterReuse {
			t.Fatalf("expected zero extra spawns after full-reuse side-B reconciliation, had %d now %d", membersAfterReuse, len(afterReuse.Members))
		}
	})
}

func TestTurnLoop_PinOwnershipWitnessAndBudgetChecks(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC), "boot-guards")
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "guards", false)

	// 1. Strict model pin protection vs unpinned taper.
	pinned, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-pinned",
		Role: RoleWorker, Model: "pro-max", ExplicitModelPin: true, StrictModelPin: true,
		Brief: "Strict pinned worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(pinned): %v", err)
	}
	unpinned, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-flex",
		Role: RoleWorker, Model: "pro-max", AllowSpillover: true,
		Brief: "Unpinned worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(unpinned): %v", err)
	}
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-guards.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// Authorizer must reject tapering a hard-pinned member.
	pinAct := contract.Action{
		ActionID:      "act-taper-pinned",
		Kind:          contract.ActionTaperModel,
		Dimension:     contract.DimModels,
		Subject:       contract.ActionSubject{MemberName: pinned.Name},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{TargetModel: "flash-next"},
	}
	if authErr := ctrl.AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{}, pinAct, contract.LiveRevisionState{}); !errors.Is(authErr, contract.ErrAuthorityDenied) {
		t.Fatalf("expected ErrAuthorityDenied for tapering hard-pinned worker, got %v", authErr)
	}
	// Actuator must also enforce pin protection if called directly.
	pinRes, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-pin-1", pinAct)
	if err != nil || pinRes.Status != contract.ApplyRejected || pinRes.Reason != contract.ReasonPinProtected {
		t.Fatalf("expected ApplyRejected/ReasonPinProtected for hard-pinned member, got res=%+v err=%v", pinRes, err)
	}
	// Unpinned member CAN be tapered via real Manager.SwitchModel.
	flexAct := contract.Action{
		ActionID:      "act-taper-flex",
		Kind:          contract.ActionTaperModel,
		Dimension:     contract.DimModels,
		Subject:       contract.ActionSubject{MemberName: unpinned.Name},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{TargetModel: "flash-next"},
	}
	flexRes, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-pin-1", flexAct)
	if err != nil || flexRes.Status != contract.ApplyApplied {
		t.Fatalf("expected unpinned taper to apply, got res=%+v err=%v", flexRes, err)
	}
	afterPin, _ := mgr.GetSwarm(snap.SwarmID)
	if afterPin.Members[pinned.Name].ModelEnum != "MODEL_GEMINI_PRO_MAX" {
		t.Fatalf("hard-pinned model was unexpectedly altered: %s", afterPin.Members[pinned.Name].ModelEnum)
	}
	if afterPin.Members[unpinned.Name].ModelEnum != "MODEL_GEMINI_FLASH_NEXT" {
		t.Fatalf("expected unpinned worker switched to MODEL_GEMINI_FLASH_NEXT, got %s", afterPin.Members[unpinned.Name].ModelEnum)
	}

	// 2. OwnedPaths exclusivity check: overlapping tasks cannot co-dispatch.
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "path-a", Purpose: "Edit auth", OwnedPaths: []string{"pkg/auth/token.go"}},
		{Name: "path-b", Purpose: "Also edit auth", OwnedPaths: []string{"pkg/auth/token.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch(paths): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "path-a", Assignee: pinned.Name,
	}); err != nil {
		t.Fatalf("ClaimTask(path-a): %v", err)
	}
	liveState, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState: %v", err)
	}
	pathBBlocked := false
	for _, bt := range liveState.Frontier.BlockedTasks {
		if bt.TaskName == "path-b" && bt.Reason == contract.ReasonWorkspaceConflict {
			pathBBlocked = true
		}
	}
	if !pathBBlocked {
		t.Fatalf("expected path-b in BlockedTasks with ReasonWorkspaceConflict, got %+v", liveState.Frontier.BlockedTasks)
	}
	for _, rt := range liveState.Frontier.ReadyTasks {
		if rt.TaskName == "path-b" {
			t.Fatal("path-b must not appear in ReadyTasks while path-a holds overlapping OwnedPaths")
		}
	}

	// 3. Witness independence check: author cannot witness own task.
	authorRevAct := contract.Action{
		ActionID:      "act-bad-witness",
		Kind:          contract.ActionStartVerification,
		Dimension:     contract.DimVerification,
		Subject:       contract.ActionSubject{MemberName: pinned.Name},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{ReviewTaskNames: []string{"path-a"}},
	}
	if authErr := ctrl.AuthorizeAction(ctx, snap.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{}, authorRevAct, contract.LiveRevisionState{}); !errors.Is(authErr, contract.ErrAuthorityDenied) {
		t.Fatalf("expected ErrAuthorityDenied when task author attempts to witness own task, got %v", authErr)
	}

	// 4. TreeBudget exhaustion blocks billable expansion.
	ls, _ := mgr.getLive(snap.SwarmID)
	ls.treeTracker.SetRootBudget(TreeBudget{MaxWeightedUnits: 1, UsedWeightedUnits: 1})
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "budget-blocked-task", Purpose: "Blocked by budget",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	budgetState, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState(budget): %v", err)
	}
	if budgetState.Quota.BudgetRemainingPct != 0 {
		t.Fatalf("expected BudgetRemainingPct=0 when tree budget exceeded, got %d", budgetState.Quota.BudgetRemainingPct)
	}
	membersBefore := len(afterPin.Members)
	cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:       "ev-budget-exhausted",
		Source:        contract.SourceDriver,
		Runtime:       contract.RuntimeCodex,
		SwarmID:       snap.SwarmID,
		MemberName:    RoleCoordinator,
		MemberRole:    contract.RoleCoordinator,
		LogicalTurnID: "t-budget",
		Phase:         contract.PhasePostTurn,
		Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
	})
	if err != nil {
		t.Fatalf("ObserveLogicalTurn(budget): %v", err)
	}
	if cyc.Batch.Dispositions.Workforce.Status != contract.DispositionBlocked || cyc.Batch.Dispositions.Workforce.Reason != contract.ReasonBudgetExhausted {
		t.Fatalf("expected Workforce blocked on budget_exhausted, got %+v", cyc.Batch.Dispositions.Workforce)
	}
	afterBudget, _ := mgr.GetSwarm(snap.SwarmID)
	if len(afterBudget.Members) != membersBefore {
		t.Fatalf("expected zero spawns when budget exhausted, had %d now %d", membersBefore, len(afterBudget.Members))
	}

	// 5. SetSwarmScope(false) prevents unauthorized auto-apply expansion even when budget is restored.
	ls.treeTracker.SetRootBudget(TreeBudget{MaxWeightedUnits: 100, UsedWeightedUnits: 0})
	ctrl.SetSwarmScope(snap.SwarmID, false)
	scopeState, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState(scope): %v", err)
	}
	if scopeState.WithinScope == nil || *scopeState.WithinScope {
		t.Fatalf("expected WithinScope=false after SetSwarmScope(false), got %v", scopeState.WithinScope)
	}
	cycScope, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:       "ev-out-of-scope",
		Source:        contract.SourceDriver,
		Runtime:       contract.RuntimeCodex,
		SwarmID:       snap.SwarmID,
		MemberName:    RoleCoordinator,
		MemberRole:    contract.RoleCoordinator,
		LogicalTurnID: "t-scope",
		Phase:         contract.PhasePostTurn,
		Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
	})
	if err != nil {
		t.Fatalf("ObserveLogicalTurn(out-of-scope): %v", err)
	}
	afterScope, _ := mgr.GetSwarm(snap.SwarmID)
	if len(afterScope.Members) != membersBefore {
		t.Fatalf("expected zero auto-spawns when WithinScope=false, had %d now %d (actions=%+v results=%+v)", membersBefore, len(afterScope.Members), cycScope.Batch.Actions, cycScope.ActionResults)
	}
	ctrl.SetSwarmScope(snap.SwarmID, true)

	// 6. SetSwarmMemoriaPin flows into LiveSwarmState.MemoryPin and clears cleanly on nil.
	pin := &contract.MemoriaPin{
		Room:          "catena-room",
		VersionSHA256: strings.Repeat("a", 64),
		ObservedAt:    clk.NowUTC(),
		MaxAge:        time.Hour,
		Trusted:       true,
	}
	ctrl.SetSwarmMemoriaPin(snap.SwarmID, pin)
	pinState, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState(pin): %v", err)
	}
	if pinState.MemoryPin == nil || pinState.MemoryPin.Room != "catena-room" || !pinState.MemoryPin.Trusted {
		t.Fatalf("expected cloned MemoriaPin in LiveSwarmState, got %+v", pinState.MemoryPin)
	}
	if abstain, rc := pinState.MemoryPin.ShouldAbstain(clk.NowUTC()); abstain {
		t.Fatalf("expected fresh trusted MemoriaPin not to abstain, got reason=%s", rc)
	}
	ctrl.SetSwarmMemoriaPin(snap.SwarmID, nil)
	clearedState, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState(pin-cleared): %v", err)
	}
	if clearedState.MemoryPin != nil {
		t.Fatalf("expected nil MemoryPin after clearing, got %+v", clearedState.MemoryPin)
	}
}

func TestTurnLoop_SafeGraphValidationAndSplitRevision(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 8, 10, 0, 0, time.UTC), "boot-graph")
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "graph-split", false)

	// Spawn an independent witness and create an unclaimed splittable task + an active leased task.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-1",
		Role: RoleVerifier, StartParked: true, Brief: "Witness",
	}); err != nil {
		t.Fatalf("SpawnMember(ver-1): %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{
			Name:               "validate-adapters",
			Purpose:            "Validate runtime adapters",
			AcceptanceCriteria: "All adapter checks pass",
			OwnedPaths:         []string{"adapters/a.go", "adapters/b.go"},
			Witnesses:          []string{"ver-1"},
			DissentPolicy:      "block_fast",
		},
		{
			Name:       "active-task",
			Purpose:    "Currently leased task",
			OwnedPaths: []string{"core/engine.go"},
		},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-active",
		Role: RoleWorker, TaskName: "active-task", Brief: "Active worker",
	}); err != nil {
		t.Fatalf("SpawnMember(w-active): %v", err)
	}

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-graph.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	cur, _ := mgr.GetSwarm(snap.SwarmID)
	headBefore := cur.NexumPlanHead

	// Register BOTH an invalid active-lease split AND an overlapping-path split AND a valid split!
	pinDigest := shortSHA256Hex("input-rev-1")
	ctrl.SetSwarmCandidateSplits(snap.SwarmID, []contract.SplitSpec{
		// Invalid 1: attempts to split active-task (active lease).
		{
			ParentTaskName:        "active-task",
			ParentPlanHead:        headBefore,
			JoinTaskName:          "active-join",
			JoinOwner:             RoleCoordinator,
			ReviewPolicyPreserved: true,
			Children: []contract.SplitChildSpec{
				{ChildTaskName: "active-c1", InputPinDigest: pinDigest, WritePaths: []string{"core/a.go"}, IsolatedOutputSlot: "s1", AcceptanceCriteria: "ok"},
				{ChildTaskName: "active-c2", InputPinDigest: pinDigest, WritePaths: []string{"core/b.go"}, IsolatedOutputSlot: "s2", AcceptanceCriteria: "ok"},
			},
		},
		// Invalid 2: overlapping write paths between children.
		{
			ParentTaskName:        "validate-adapters",
			ParentPlanHead:        headBefore,
			JoinTaskName:          "bad-join",
			JoinOwner:             RoleCoordinator,
			ReviewPolicyPreserved: true,
			Children: []contract.SplitChildSpec{
				{ChildTaskName: "bad-c1", InputPinDigest: pinDigest, WritePaths: []string{"adapters/a.go"}, IsolatedOutputSlot: "s1", AcceptanceCriteria: "ok"},
				{ChildTaskName: "bad-c2", InputPinDigest: pinDigest, WritePaths: []string{"adapters/a.go"}, IsolatedOutputSlot: "s2", AcceptanceCriteria: "ok"},
			},
		},
		// Valid split with disjoint write paths, isolated slots, join task, preserved review policy.
		{
			ParentTaskName:        "validate-adapters",
			ParentPlanHead:        headBefore,
			JoinTaskName:          "validate-adapters-join",
			JoinOwner:             RoleCoordinator,
			ReviewPolicyPreserved: true,
			Children: []contract.SplitChildSpec{
				{ChildTaskName: "validate-adapter-a", InputPinDigest: pinDigest, WritePaths: []string{"adapters/a.go"}, IsolatedOutputSlot: "out_a", AcceptanceCriteria: "Adapter A verified"},
				{ChildTaskName: "validate-adapter-b", InputPinDigest: pinDigest, WritePaths: []string{"adapters/b.go"}, IsolatedOutputSlot: "out_b", AcceptanceCriteria: "Adapter B verified"},
			},
		},
	})

	cyc, err := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
		EventID:       "ev-graph-split-1",
		Source:        contract.SourceDriver,
		Runtime:       contract.RuntimeCodex,
		SwarmID:       snap.SwarmID,
		MemberName:    RoleCoordinator,
		MemberRole:    contract.RoleCoordinator,
		LogicalTurnID: "t-split-1",
		Phase:         contract.PhasePostTurn,
		Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
	})
	if err != nil {
		t.Fatalf("ObserveLogicalTurn(split): %v", err)
	}
	if cyc.Batch.Dispositions.Graph.Status != contract.DispositionAct {
		t.Fatalf("expected Graph=act for valid split, got %+v", cyc.Batch.Dispositions.Graph)
	}

	after, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(%s) not found", snap.SwarmID)
	}
	if after.NexumPlanHead == headBefore {
		t.Fatalf("expected signed PlanRevision to advance NexumPlanHead from %q (rebase=%d stale=%v actions=%+v results=%+v)", headBefore, cyc.RebaseCount, cyc.StaleDetected, cyc.Batch.Actions, cyc.ActionResults)
	}
	if after.Tasks["validate-adapters"].Status != TaskStatusSuperseded {
		t.Fatalf("expected validate-adapters superseded, got %s", after.Tasks["validate-adapters"].Status)
	}
	if after.Tasks["active-task"].Status != TaskStatusActive {
		t.Fatalf("active-task lease must remain untouched, got %s", after.Tasks["active-task"].Status)
	}
	joinTask := after.Tasks["validate-adapters-join"]
	if joinTask == nil || !slices.Contains(joinTask.RequiredWitnesses, "ver-1") || joinTask.DissentPolicy != "block_fast" {
		t.Fatalf("expected join task preserving required witness ver-1 and block_fast policy, got %+v", joinTask)
	}
	if after.Tasks["validate-adapter-a"] == nil || after.Tasks["validate-adapter-b"] == nil {
		t.Fatal("expected both split child tasks anchored in liveSwarm")
	}
}

func TestTurnLoop_HonestRuntimeCoverageMatrixAndPrivacyRedaction(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 8, 20, 0, 0, time.UTC), "boot-cov")

	// Default Antigravity host runtime without driver hooks wired: honest gaps reported.
	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:                filepath.Join(dir, "tl-cov.sqlite"),
		Clock:                 clk,
		HostRuntime:           contract.RuntimeAntigravity,
		DriverHooksWired:      false,
		PublishBoardDecisions: true,
		DisableAutoHooks:      true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	matrix := mgr.TurnLoopCoverageMatrix()
	if len(matrix) != 7 {
		t.Fatalf("expected all 7 runtimes in CoverageMatrix, got %d", len(matrix))
	}
	byRT := make(map[contract.RuntimeKind]RuntimeCoverageEntry, len(matrix))
	for _, e := range matrix {
		byRT[e.Runtime] = e
	}
	if execEntry := byRT[contract.RuntimeExec]; execEntry.Status.CoverageGap || !cogito.IsFullTurnCovered(execEntry.Status) {
		t.Fatalf("expected RuntimeExec full driver coverage, got %+v", execEntry)
	}
	if agEntry := byRT[contract.RuntimeAntigravity]; !agEntry.Status.CoverageGap || len(agEntry.MissingBoundaries) == 0 {
		t.Fatalf("expected Antigravity to report honest CoverageGap & missing boundaries, got %+v", agEntry)
	}
	for _, rt := range []contract.RuntimeKind{contract.RuntimeClaude, contract.RuntimeOpenCode} {
		entry := byRT[rt]
		if !entry.Status.CoverageGap || len(entry.MissingBoundaries) == 0 {
			t.Fatalf("expected %s without driver observer to report honest CoverageGap, got %+v", rt, entry)
		}
	}

	// Registering real Codex driver coverage clears Codex's gap honestly.
	ctrl.RegisterRuntimeCoverage(cogito.HonestCoverageStatus(contract.RuntimeCodex, contract.RoleWorker, cogito.ModeDriver))
	matrix2 := mgr.TurnLoopCoverageMatrix()
	for _, e := range matrix2 {
		if e.Runtime == contract.RuntimeCodex && e.Status.CoverageGap {
			t.Fatalf("expected Codex driver registration to clear Codex coverage gap, got %+v", e)
		}
	}

	// Feed sensitive canary PII / file paths through ObserveDriverEvent -> ZERO leaks anywhere!
	snap, _ := initTestSwarmForTurnLoop(t, mgr, "privacy-canary", false)
	canaryEmail := "alice.secret@corp.example.com"
	canaryPath := "/home/user/private/secret_key.pem"
	canaryPrompt := "TOP_SECRET_PROMPT_DO_NOT_LEAK"

	norm, cyc, err := ctrl.ObserveDriverEvent(ctx, cogito.StreamIdentity{
		Runtime:    contract.RuntimeCodex,
		Source:     contract.SourceDriver,
		Mode:       cogito.ModeDriver,
		SwarmID:    snap.SwarmID,
		MemberName: "worker-1",
		MemberRole: contract.RoleWorker,
	}, cogito.CodexRawEvent{
		Method: "turn/completed",
		RawMetadata: cogito.RawMetadata{
			LogicalTurnID: "turn-canary-1",
			RawPrompt:     canaryPrompt + " " + canaryEmail,
			RawTranscript: "transcript with " + canaryEmail,
			RawFilePaths:  []string{canaryPath},
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		},
	})
	if err != nil || !norm.Emitted {
		t.Fatalf("ObserveDriverEvent failed: norm=%+v err=%v", norm, err)
	}
	if err := mgr.TurnLoopEvidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews failed on canary event: %v", err)
	}
	detail, ok := mgr.TurnLoopDecisionDetail(cyc.Batch.DecisionID)
	if !ok {
		t.Fatal("expected TurnDetail for canary decision")
	}
	for _, canary := range []string{canaryEmail, canaryPath, canaryPrompt} {
		if strings.Contains(detail.RenderedText, canary) {
			t.Fatalf("PII/path canary %q leaked into RenderedText: %s", canary, detail.RenderedText)
		}
	}
	// Verify board publication also contains zero canary data.
	entries, _, _ := mgr.ReadBoard(snap.SwarmID, "conv-coord-privacy-canary", 0, "", "", "", 50)
	for _, e := range entries {
		for _, canary := range []string{canaryEmail, canaryPath, canaryPrompt} {
			if strings.Contains(e.Text, canary) {
				t.Fatalf("PII/path canary %q leaked onto swarm board: %s", canary, e.Text)
			}
		}
	}
}

// TestTurnLoop_AssignedWitnessDispatchAndLongNameEventIDs drives the real
// Manager ReportWork / WitnessReview hooks with the turn loop enabled and proves:
//   - review dispatch wakes exactly the task's assigned RequiredWitnesses (never
//     the alphabetically-first idle verifier, never a freshly spawned one);
//   - every missing assigned witness of a multi-witness task is dispatched;
//   - dispatched reviewers succeed at Manager.WitnessReview while non-assigned
//     verifiers are rejected;
//   - tasks sharing a >24-char name prefix produce distinct report and review
//     turn events (no duplicate suppression of the second task).
func TestTurnLoop_AssignedWitnessDispatchAndLongNameEventIDs(t *testing.T) {
	ctx := context.Background()
	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC), "boot-assigned")
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "assigned-witness", false)

	spawnVer := func(name string) *MemberRecord {
		v, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: name,
			Role: RoleVerifier, StartParked: true, Brief: "Independent reviewer",
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		return v
	}
	verA, verB, verDead := spawnVer("ver-a"), spawnVer("ver-b"), spawnVer("ver-dead")
	author, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "author-1",
		Role: RoleWorker, Brief: "Author",
	})
	if err != nil {
		t.Fatalf("SpawnMember(author): %v", err)
	}

	// Two tasks whose names share a 31-char prefix (differ only in the last char).
	const taskA = "w3d_fix_causalsod_decider_path_a"
	const taskB = "w3d_fix_causalsod_decider_path_b"
	const taskC = "dual-witness-task"
	const taskDead = "dead-witness-task"
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: taskA, Purpose: "Long-name task A"},
		{Name: taskB, Purpose: "Long-name task B"},
		{Name: taskC, Purpose: "Task requiring two witnesses"},
		{Name: taskDead, Purpose: "Task whose assigned witness was killed"},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	// Claim all four tasks onto author-1 BEFORE enabling TurnLoop auto-hooks so
	// TurnLoop does not auto-claim taskB/taskC while taskA is being reported.
	for _, tc := range []struct {
		name string
		req  ClaimTaskRequest
	}{
		{taskA, ClaimTaskRequest{Witness: verB.Name}},
		{taskB, ClaimTaskRequest{Witness: verB.Name}},
		{taskC, ClaimTaskRequest{Witnesses: []string{verA.Name, verB.Name}}},
		{taskDead, ClaimTaskRequest{Witness: verDead.Name}},
	} {
		req := tc.req
		req.SwarmID, req.CallerConvID, req.TaskName, req.Assignee = snap.SwarmID, coordConv, tc.name, author.Name
		req.AllowMultiLease = true
		if _, err := mgr.ClaimTask(req); err != nil {
			t.Fatalf("ClaimTask(%s): %v", tc.name, err)
		}
	}
	if _, err := mgr.KillMember(ctx, snap.SwarmID, coordConv, verDead.Name, false); err != nil {
		t.Fatalf("KillMember(ver-dead): %v", err)
	}

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-assigned.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	reportTask := func(tn string) {
		t.Helper()
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: author.ConversationID, TaskName: tn,
			Content: "deliverable " + tn, Summary: "done " + tn, Outcome: nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork(%s): %v", tn, err)
		}
	}

	// Both long-name tasks are pinned to ver-b even though ver-a sorts first.
	reportTask(taskA)
	fakeLS.waitSentContains(t, verB.ConversationID, taskA, 3*time.Second)
	reportTask(taskB)
	// Pre-fix the second report shared the first report's truncated EventID and
	// was dropped as a duplicate, so ver-b was never woken for task B.
	fakeLS.waitSentContains(t, verB.ConversationID, taskB, 3*time.Second)
	if sent := fakeLS.sentFor(verA.ConversationID); len(sent) != 0 {
		t.Fatalf("non-assigned verifier ver-a must not be woken for ver-b's reviews, got %d message(s)", len(sent))
	}
	after, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(%s) not found", snap.SwarmID)
	}
	for name := range after.Members {
		if strings.HasPrefix(name, "tlv-") {
			t.Fatalf("turn loop spawned non-assigned verifier %q", name)
		}
	}

	// A non-assigned verifier is rejected; the dispatched assigned witness succeeds.
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: verA.ConversationID, TaskName: taskA,
		Assessment: "should be rejected",
	}); err == nil {
		t.Fatal("expected WitnessReview by non-assigned ver-a to be rejected")
	}
	for _, tn := range []string{taskA, taskB} {
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: snap.SwarmID, CallerConvID: verB.ConversationID, TaskName: tn,
			Assessment: "Verified " + tn,
		}); err != nil {
			t.Fatalf("WitnessReview(%s by assigned ver-b): %v", tn, err)
		}
	}
	stats, _ := mgr.TurnLoopStats()
	if stats.DuplicatesSuppressed != 0 {
		t.Fatalf("distinct long-name report/review turns must not be suppressed as duplicates, got %d", stats.DuplicatesSuppressed)
	}

	// Multi-witness task: ver-b is still MemberStateWorking (never parked after taskB)
	// while ver-a is parked; BOTH assigned witnesses must be woken and succeed.
	reportTask(taskC)
	fakeLS.waitSentContains(t, verA.ConversationID, taskC, 3*time.Second)
	fakeLS.waitSentContains(t, verB.ConversationID, taskC, 3*time.Second)
	for _, v := range []*MemberRecord{verA, verB} {
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: snap.SwarmID, CallerConvID: v.ConversationID, TaskName: taskC,
			Assessment: "Verified " + taskC,
		}); err != nil {
			t.Fatalf("WitnessReview(%s by %s): %v", taskC, v.Name, err)
		}
	}

	// Killed assigned witness: TurnLoop must NOT spawn an unauthorized tlv-* verifier
	// and must surface taskDead as blocked awaiting witness replacement.
	reportTask(taskDead)
	afterDead, _ := mgr.GetSwarm(snap.SwarmID)
	for name := range afterDead.Members {
		if strings.HasPrefix(name, "tlv-") {
			t.Fatalf("turn loop spawned non-assigned verifier %q for killed-witness task", name)
		}
	}
	deadState, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState(dead-witness): %v", err)
	}
	deadBlocked := false
	for _, bt := range deadState.Frontier.BlockedTasks {
		if bt.TaskName == taskDead && bt.Blocker == contract.BlockerEvidence {
			deadBlocked = true
		}
	}
	if !deadBlocked {
		t.Fatalf("expected %s in BlockedTasks with BlockerEvidence, got %+v", taskDead, deadState.Frontier.BlockedTasks)
	}
	if stats, _ := mgr.TurnLoopStats(); stats.DuplicatesSuppressed != 0 || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 suppressed duplicates and 0 extra inference calls, got %+v", stats)
	}
}

type recordingCogitoEvaluator struct {
	inner contract.CogitoEvaluator
	mu    sync.Mutex
	seen  []contract.TurnEvent
}

func (r *recordingCogitoEvaluator) EvaluateLocal(ctx context.Context, input contract.CogitoInput) (contract.CogitoObservation, error) {
	r.mu.Lock()
	r.seen = append(r.seen, input.Event)
	r.mu.Unlock()
	return r.inner.EvaluateLocal(ctx, input)
}

func (r *recordingCogitoEvaluator) eventsForTask(taskName string, role contract.MemberRole) []contract.TurnEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []contract.TurnEvent
	for _, ev := range r.seen {
		if ev.TaskName == taskName && ev.MemberRole == role {
			out = append(out, ev)
		}
	}
	return out
}

// TestTurnLoop_WitnessReviewBatchDissentRecordsRetryProgress proves that
// WitnessReviewBatch passes each reviewed item's explicit dissent signal into
// onTurnLoopWitnessBatchReviewed (instead of checking tk.Status == TaskStatusRejected,
// which witnessReviewLocked never sets), recording Retries=1 and VerifiedCheckpoints=0
// for dissenting batch reviews while preserving forward progress for approvals.
func TestTurnLoop_WitnessReviewBatchDissentRecordsRetryProgress(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC), "boot-batch-dissent")
	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "batch-dissent", false)

	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-batch",
		Role: RoleVerifier, StartParked: true, Brief: "Independent reviewer",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-batch): %v", err)
	}
	author, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "author-batch",
		Role: RoleWorker, Brief: "Author",
	})
	if err != nil {
		t.Fatalf("SpawnMember(author-batch): %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "batch-dissent-task", Purpose: "Will receive dissenting batch review"},
		{Name: "batch-approve-task", Purpose: "Will receive approving batch review"},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	for _, tn := range []string{"batch-dissent-task", "batch-approve-task"} {
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: tn,
			Assignee: author.Name, Witness: ver.Name, AllowMultiLease: true,
		}); err != nil {
			t.Fatalf("ClaimTask(%s): %v", tn, err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: author.ConversationID, TaskName: tn,
			Content: "deliverable " + tn, Summary: "done " + tn, Outcome: nex.WorkCompleted,
		}); err != nil {
			t.Fatalf("ReportWork(%s): %v", tn, err)
		}
	}

	recEval := &recordingCogitoEvaluator{inner: cogito.NewEvaluator(cogito.EvaluatorConfig{})}
	if _, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-batch-dissent.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		CogitoEvaluator:  recEval,
	}); err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	batchRes, err := mgr.WitnessReviewBatch(WitnessReviewBatchRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: ver.ConversationID,
		Reviews: []WitnessReviewRequest{
			{TaskName: "batch-dissent-task", Dissent: true, Assessment: "Blocking correctness defect"},
			{TaskName: "batch-approve-task", Dissent: false, Assessment: "Verified primary sources"},
		},
	})
	if err != nil {
		t.Fatalf("WitnessReviewBatch: %v", err)
	}
	if len(batchRes.Errors) != 0 || len(batchRes.Reviewed) != 2 {
		t.Fatalf("expected 2 clean batch reviews, got reviewed=%d errors=%v", len(batchRes.Reviewed), batchRes.Errors)
	}
	if batchRes.Reviewed[0].Status == TaskStatusRejected {
		t.Fatalf("expected AutoSettle=false dissent not to use TaskStatusRejected, got %s", batchRes.Reviewed[0].Status)
	}

	dissentEvs := recEval.eventsForTask("batch-dissent-task", contract.RoleVerifier)
	if len(dissentEvs) != 1 {
		t.Fatalf("expected 1 verifier TurnEvent for batch-dissent-task, got %d", len(dissentEvs))
	}
	if p := dissentEvs[0].Progress; p.Retries != 1 || p.VerifiedCheckpoints != 0 || p.AcceptedOutputs != 0 {
		t.Fatalf("batch dissent must record Retries=1, VerifiedCheckpoints=0, AcceptedOutputs=0; got %+v", p)
	}

	approveEvs := recEval.eventsForTask("batch-approve-task", contract.RoleVerifier)
	if len(approveEvs) != 1 {
		t.Fatalf("expected 1 verifier TurnEvent for batch-approve-task, got %d", len(approveEvs))
	}
	if p := approveEvs[0].Progress; p.Retries != 0 || (p.VerifiedCheckpoints != 1 && p.AcceptedOutputs != 1) {
		t.Fatalf("batch approval must record forward progress with Retries=0; got %+v", p)
	}
}

func TestTurnLoop_SideBRetryIdempotency_ConsolidateHelperContractYield(t *testing.T) {
	t.Run("merge_consolidate_reorder_zero_duplicate_board_notice_across_restart", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC), "boot-rec-merge")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-rec-merge", false)

		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "m-a", Purpose: "Merge source A", AcceptanceCriteria: "A criteria"},
			{Name: "m-b", Purpose: "Merge source B", AcceptanceCriteria: "B criteria"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		dbPath := filepath.Join(dir, "tl-rec-merge.sqlite")
		ledgerPath := filepath.Join(dir, "tl-rec-merge-actions.sqlite")

		countNotices := func() int {
			entries, _, _ := mgr.ReadBoard(snap.SwarmID, coordConv, 0, "", "", "", 200)
			n := 0
			for _, e := range entries {
				if e.Action == "turnloop_consolidation_proposal" {
					n++
				}
			}
			return n
		}

		for idx, kind := range []contract.ActionKind{
			contract.ActionMergeTasks,
			contract.ActionConsolidate,
			contract.ActionReorderTasks,
		} {
			ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
				DBPath:           dbPath,
				ActionLedgerPath: ledgerPath,
				Clock:            clk,
				HostRuntime:      contract.RuntimeCodex,
				DriverHooksWired: true,
				DisableAutoHooks: true,
			})
			if err != nil {
				t.Fatalf("EnableTurnLoop(%s): %v", kind, err)
			}

			var faultOnce atomic.Bool
			ctrl.SetFaultHooks(&TurnLoopFaultHooks{
				AfterActuatorVisibleBeforeLedger: func(_ context.Context, _, _ string, _ contract.Action, _ contract.ActionResult) error {
					if faultOnce.CompareAndSwap(false, true) {
						return ErrTurnLoopFaultInjected
					}
					return nil
				},
			})

			act := contract.Action{
				ActionID:      fmt.Sprintf("act-merge-%d", idx),
				Kind:          kind,
				Dimension:     contract.DimGraph,
				AuthorityMode: contract.AuthorityAutoApply,
				Reason:        contract.ReasonOK,
				Params: contract.ActionParams{
					Merge: &contract.MergeSpec{
						SourceTaskNames:          []string{"m-a", "m-b"},
						MergedTaskName:           fmt.Sprintf("merged-%d", idx),
						PreservesAllChecks:       true,
						PreservesProvenanceLinks: true,
					},
				},
			}
			decID := fmt.Sprintf("dec-merge-%d", idx)
			beforeNotices := countNotices()
			if _, err := ctrl.ExecuteAction(ctx, snap.SwarmID, decID, act); !errors.Is(err, ErrTurnLoopFaultInjected) {
				t.Fatalf("%s: expected injected side-B fault, got %v", kind, err)
			}
			if got := countNotices(); got != beforeNotices+1 {
				t.Fatalf("%s: expected 1 consolidation notice before retry, got %d (was %d)", kind, got, beforeNotices)
			}

			// Simulate full controller restart BEFORE ledger seal, then retry!
			if err := mgr.DisableTurnLoop(); err != nil {
				t.Fatalf("DisableTurnLoop(%s): %v", kind, err)
			}
			ctrl2, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
				DBPath:           dbPath,
				ActionLedgerPath: ledgerPath,
				Clock:            clk,
				HostRuntime:      contract.RuntimeCodex,
				DriverHooksWired: true,
				DisableAutoHooks: true,
			})
			if err != nil {
				t.Fatalf("reopen EnableTurnLoop(%s): %v", kind, err)
			}
			res, err := ctrl2.ExecuteAction(ctx, snap.SwarmID, decID, act)
			if err != nil || res.Status != contract.ApplyApplied || !strings.HasPrefix(res.ReceiptRef, "reconciled-merge-proposal:") {
				t.Fatalf("%s: expected reconciled-merge-proposal after restart, got res=%+v err=%v", kind, res, err)
			}
			if got := countNotices(); got != beforeNotices+1 {
				t.Fatalf("%s: duplicate consolidation board notice posted on retry! had %d now %d", kind, beforeNotices+1, got)
			}
			if err := mgr.DisableTurnLoop(); err != nil {
				t.Fatalf("DisableTurnLoop cleanup(%s): %v", kind, err)
			}
		}
	})

	t.Run("invoke_helper_zero_duplicate_wake_on_side_B_retry", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 10, 5, 0, 0, time.UTC), "boot-rec-helper")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-rec-helper", false)

		var wakeCount atomic.Int32
		mgr.waker.SetExecutableWake(func(_ context.Context, _ *swarmruntime.WakeObservation) (bool, error) {
			wakeCount.Add(1)
			return true, nil
		})

		// Enroll a parked member and convert it to a TransportExec helper on liveSwarm.
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "helper-pacer",
			Role: RoleWorker, StartParked: true, Brief: "Exec helper",
		}); err != nil {
			t.Fatalf("SpawnMember(helper-pacer): %v", err)
		}
		ls, err := mgr.getLive(snap.SwarmID)
		if err != nil {
			t.Fatalf("getLive: %v", err)
		}
		if err := mgr.lockHydrated(ls); err != nil {
			t.Fatalf("lockHydrated: %v", err)
		}
		members := ls.aggregate.Members()
		hm := members["helper-pacer"]
		hm.Agent = "throughput-pacer-daemon"
		hm.Transport = TransportExec
		hm.ConversationID = activeconv.ExecConvID(snap.SwarmID, "helper-pacer")
		ls.aggregate.RestoreMembers(members)
		ls.mu.Unlock()

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-rec-helper.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		var faultOnce atomic.Bool
		ctrl.SetFaultHooks(&TurnLoopFaultHooks{
			AfterActuatorVisibleBeforeLedger: func(_ context.Context, _, _ string, _ contract.Action, _ contract.ActionResult) error {
				if faultOnce.CompareAndSwap(false, true) {
					return ErrTurnLoopFaultInjected
				}
				return nil
			},
		})
		act := contract.Action{
			ActionID:      "act-helper-1",
			Kind:          contract.ActionInvokeHelper,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{HelperName: "throughput-pacer-daemon"},
		}
		if _, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-helper-1", act); !errors.Is(err, ErrTurnLoopFaultInjected) {
			t.Fatalf("expected injected side-B fault on ActionInvokeHelper, got %v", err)
		}
		waitFor(t, 2*time.Second, "helper exec wake", func() bool { return wakeCount.Load() == 1 })

		res, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-helper-1", act)
		if err != nil || res.Status != contract.ApplyApplied || res.ReceiptRef != "reconciled-helper:helper-pacer" {
			t.Fatalf("expected reconciled-helper:helper-pacer, got res=%+v err=%v", res, err)
		}
		time.Sleep(150 * time.Millisecond)
		if got := wakeCount.Load(); got != 1 {
			t.Fatalf("expected zero duplicate helper wakes on side-B retry, got %d", got)
		}
	})

	t.Run("contract_and_yield_idempotent_across_side_B_and_restart_reasoning_and_managed", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 16)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 10, 10, 0, 0, time.UTC), "boot-rec-cy")
		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "vis-rec-cy", false)

		// Create 3 active working members + 2 idle unleased workers.
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "ct-1", Purpose: "Active 1"},
			{Name: "ct-2", Purpose: "Active 2"},
			{Name: "ct-3", Purpose: "Active 3"},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "cw",
			Tasks: []string{"ct-1", "ct-2", "ct-3"}, Role: RoleWorker, Brief: "Active",
		}); err != nil {
			t.Fatalf("SpawnMemberBatch(active): %v", err)
		}
		if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ci",
			N: 2, Role: RoleWorker, StartParked: true, Brief: "Idle",
		}); err != nil {
			t.Fatalf("SpawnMemberBatch(idle): %v", err)
		}

		dbPath := filepath.Join(dir, "tl-rec-cy.sqlite")
		ledgerPath := filepath.Join(dir, "tl-rec-cy-actions.sqlite")

		// (a) Contract with idle retirements + active draining: crash side-B, then FULL RESTART before ledger seal.
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		var faultOnce atomic.Bool
		ctrl.SetFaultHooks(&TurnLoopFaultHooks{
			AfterActuatorVisibleBeforeLedger: func(_ context.Context, _, _ string, _ contract.Action, _ contract.ActionResult) error {
				if faultOnce.CompareAndSwap(false, true) {
					return ErrTurnLoopFaultInjected
				}
				return nil
			},
		})
		contractAct := contract.Action{
			ActionID:      "act-contract-1",
			Kind:          contract.ActionContract,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{TargetSlots: 2},
		}
		if _, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-contract-1", contractAct); !errors.Is(err, ErrTurnLoopFaultInjected) {
			t.Fatalf("expected side-B fault on ActionContract, got %v", err)
		}

		// Spawn an extra idle worker BEFORE restart retry to prove reconciliation does NOT retire additional members.
		extraIdle, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "extra-idle-later",
			Role: RoleWorker, StartParked: true, Brief: "Later idle worker",
		})
		if err != nil {
			t.Fatalf("SpawnMember(extra-idle-later): %v", err)
		}

		if err := mgr.DisableTurnLoop(); err != nil {
			t.Fatalf("DisableTurnLoop: %v", err)
		}
		ctrl2, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           dbPath,
			ActionLedgerPath: ledgerPath,
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("reopen EnableTurnLoop: %v", err)
		}
		resC, err := ctrl2.ExecuteAction(ctx, snap.SwarmID, "dec-contract-1", contractAct)
		if err != nil || resC.Status != contract.ApplyApplied || !strings.HasPrefix(resC.ReceiptRef, "reconciled-contract-restored:") {
			t.Fatalf("expected reconciled-contract-restored after restart, got res=%+v err=%v", resC, err)
		}
		afterC, _ := mgr.GetSwarm(snap.SwarmID)
		if afterC.Members[extraIdle.Name] == nil || afterC.Members[extraIdle.Name].State == MemberStateKilled {
			t.Fatalf("reconciled ActionContract must not retire later idle worker %s", extraIdle.Name)
		}
		liveC, err := ctrl2.ReadSwarmState(ctx, snap.SwarmID)
		if err != nil || liveC.Workforce.Draining != 1 {
			t.Fatalf("expected restored Draining=1 after restart reconciliation, got state=%+v err=%v", liveC.Workforce, err)
		}

		// (b) Reasoning-only (PoolOwner==nil) ActionContract with 0 idle retirements: side-B in-process retry reconciles cleanly.
		if _, err := mgr.KillMember(ctx, snap.SwarmID, coordConv, extraIdle.Name, false); err != nil {
			t.Fatalf("KillMember(extra-idle-later): %v", err)
		}
		faultOnce.Store(false)
		ctrl2.SetFaultHooks(&TurnLoopFaultHooks{
			AfterActuatorVisibleBeforeLedger: func(_ context.Context, _, _ string, _ contract.Action, _ contract.ActionResult) error {
				if faultOnce.CompareAndSwap(false, true) {
					return ErrTurnLoopFaultInjected
				}
				return nil
			},
		})
		contractRO := contract.Action{
			ActionID:      "act-contract-ro",
			Kind:          contract.ActionContract,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params:        contract.ActionParams{TargetSlots: 1},
		}
		if _, err := ctrl2.ExecuteAction(ctx, snap.SwarmID, "dec-contract-ro", contractRO); !errors.Is(err, ErrTurnLoopFaultInjected) {
			t.Fatalf("expected side-B fault on reasoning-only ActionContract, got %v", err)
		}
		wfBeforeRetry := ctrl2.ensureSwarmStateLocked(snap.SwarmID).workforceRev
		resRO, err := ctrl2.ExecuteAction(ctx, snap.SwarmID, "dec-contract-ro", contractRO)
		if err != nil || resRO.Status != contract.ApplyApplied || !strings.HasPrefix(resRO.ReceiptRef, "reconciled-contract:") {
			t.Fatalf("expected reconciled-contract on reasoning-only retry, got res=%+v err=%v", resRO, err)
		}
		if gotWF := ctrl2.ensureSwarmStateLocked(snap.SwarmID).workforceRev; gotWF != wfBeforeRetry {
			t.Fatalf("reconciled reasoning-only ActionContract bumped workforceRev from %d to %d", wfBeforeRetry, gotWF)
		}

		// (c) ActionYield: side-B retry reconciles without re-running.
		faultOnce.Store(false)
		yieldAct := contract.Action{
			ActionID:      "act-yield-1",
			Kind:          contract.ActionYield,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
		}
		if _, err := ctrl2.ExecuteAction(ctx, snap.SwarmID, "dec-yield-1", yieldAct); !errors.Is(err, ErrTurnLoopFaultInjected) {
			t.Fatalf("expected side-B fault on ActionYield, got %v", err)
		}
		resY, err := ctrl2.ExecuteAction(ctx, snap.SwarmID, "dec-yield-1", yieldAct)
		if err != nil || resY.Status != contract.ApplyApplied || !strings.HasPrefix(resY.ReceiptRef, "reconciled-yield:") {
			t.Fatalf("expected reconciled-yield on side-B retry, got res=%+v err=%v", resY, err)
		}
		ctrl2.mu.Lock()
		isYielded := ctrl2.ensureSwarmStateLocked(snap.SwarmID).yielded
		ctrl2.mu.Unlock()
		if !isYielded {
			t.Fatal("expected swarm yielded=true after ActionYield reconciliation")
		}
	})
}

func TestTurnLoopAssignAllIdleWorkersZeroClaimNoOpAndReadOnlyProbe(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 8)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC), "boot-zero-claim")

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-zero-claim.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	coordConv := "conv-zc-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Zero Claim Eligibility Test",
		GoalPurpose:       "Verify full idle worker scan, read-only probe, and zero-claim no-op without workforceRev churn",
		CoordinatorConvID: coordConv,
		AutoDispatch:      boolPtr(false),
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Spawn a verifier plus two parked workers:
	// - "a-mismatched" sorts alphabetically FIRST, bound to prefix "other_"
	// - "z-matching" sorts SECOND, bound to prefix "target_"
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-1", Role: RoleVerifier, StartParked: true, Brief: "verifier",
	}); err != nil {
		t.Fatalf("SpawnMember(ver-1): %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "a-mismatched", Role: RoleWorker, TaskPrefix: "other_", StartParked: true, Brief: "other lane",
	}); err != nil {
		t.Fatalf("SpawnMember(a-mismatched): %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "z-matching", Role: RoleWorker, TaskPrefix: "target_", StartParked: true, Brief: "target lane",
	}); err != nil {
		t.Fatalf("SpawnMember(z-matching): %v", err)
	}

	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "target_task_1", Purpose: "Task matching z-matching prefix", ReadOnly: true},
		{Name: "unmatched_task_2", Purpose: "Task matching neither worker prefix", ReadOnly: true, RequiredAgent: "custom-specialist"},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	// 1. Read-only ProbeWakeEligibility evaluates ALL idle workers without mutating leases or workforceRev.
	ctrl.mu.Lock()
	wfRevBeforeProbe := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()

	eligs, err := ctrl.ProbeWakeEligibility(ctx, snap.SwarmID, []string{"target_task_1", "unmatched_task_2"})
	if err != nil {
		t.Fatalf("ProbeWakeEligibility: %v", err)
	}
	if len(eligs) != 2 {
		t.Fatalf("expected 2 eligibility entries, got %d", len(eligs))
	}
	if !slices.Equal(eligs[0].EligibleWorkers, []string{"z-matching"}) {
		t.Fatalf("expected target_task_1 eligible=[z-matching], got %+v", eligs[0])
	}
	if len(eligs[0].RejectedPairs) != 1 || eligs[0].RejectedPairs[0].MemberName != "a-mismatched" || eligs[0].RejectedPairs[0].Reason != contract.EligibilityRejectPrefixMismatch {
		t.Fatalf("expected a-mismatched rejected with prefix_mismatch, got %+v", eligs[0].RejectedPairs)
	}
	if len(eligs[1].EligibleWorkers) != 0 || len(eligs[1].RejectedPairs) != 2 {
		t.Fatalf("expected unmatched_task_2 to reject both idle workers, got %+v", eligs[1])
	}
	ctrl.mu.Lock()
	wfRevAfterProbe := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()
	if wfRevAfterProbe != wfRevBeforeProbe {
		t.Fatalf("ProbeWakeEligibility mutated workforceRev from %d to %d", wfRevBeforeProbe, wfRevAfterProbe)
	}

	// 2. assignTasksToIdleWorkers skips incompatible a-mismatched and claims target_task_1 on z-matching.
	claimed, raceWon, rejs, err := ctrl.assignTasksToIdleWorkers(ctx, snap.SwarmID, coordConv, []string{"target_task_1"}, 1)
	if err != nil {
		t.Fatalf("assignTasksToIdleWorkers(target_task_1): %v", err)
	}
	if claimed != 1 || raceWon {
		t.Fatalf("expected claimed=1 raceWon=false, got claimed=%d raceWon=%v rejs=%+v", claimed, raceWon, rejs)
	}
	if len(rejs) == 0 || rejs[0].Reason != contract.EligibilityRejectPrefixMismatch {
		t.Fatalf("expected typed prefix_mismatch rejection for skipped worker, got %+v", rejs)
	}

	// 3. Re-assigning already-claimed target_task_1 reports raceWon=true, ZeroClaimNoOp=true, and NO workforceRev bump.
	ctrl.mu.Lock()
	wfRevBeforeRace := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()

	raceRes, err := ctrl.execWakeOrAssign(ctx, snap.SwarmID, coordConv, contract.Action{
		ActionID:      "act-race-noop",
		Kind:          contract.ActionWakeMember,
		Dimension:     contract.DimWorkforce,
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{AssignTaskNames: []string{"target_task_1"}, ReuseIdleCount: 1},
	})
	if err != nil {
		t.Fatalf("execWakeOrAssign(race): %v", err)
	}
	if raceRes.Status != contract.ApplyApplied || raceRes.Reason != contract.ReasonNoChange ||
		!raceRes.ZeroClaimNoOp || raceRes.ActualClaimedCount == nil || *raceRes.ActualClaimedCount != 0 ||
		raceRes.ResultingWorkforceRev != 0 {
		t.Fatalf("expected ZeroClaimNoOp with ActualClaimedCount=0 ReasonNoChange and 0 ResultingWorkforceRev, got %+v", raceRes)
	}
	if len(raceRes.RejectionReasons) == 0 || raceRes.RejectionReasons[0].Reason != contract.EligibilityRejectRaceWonElsewhere {
		t.Fatalf("expected race_won_elsewhere rejection, got %+v", raceRes.RejectionReasons)
	}
	ctrl.mu.Lock()
	wfRevAfterRace := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()
	if wfRevAfterRace != wfRevBeforeRace {
		t.Fatalf("zero-claim race no-op bumped workforceRev from %d to %d", wfRevBeforeRace, wfRevAfterRace)
	}

	// 4. execWakeOrAssign on unmatched_task_2 (incompatible idle worker) returns ZeroClaimNoOp,
	// typed rejection reasons, NO workforceRev bump, and records wake outcome in FrontierIndex via ExecuteAction.
	ctrl.mu.Lock()
	wfRevBeforeMismatch := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()

	noopAct := contract.Action{
		ActionID:      "act-mismatch-noop",
		Kind:          contract.ActionWakeMember,
		Dimension:     contract.DimWorkforce,
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{AssignTaskNames: []string{"unmatched_task_2"}, ReuseIdleCount: 1},
	}
	mismatchRes, err := ctrl.ExecuteAction(ctx, snap.SwarmID, "dec-mismatch-1", noopAct)
	if err != nil {
		t.Fatalf("ExecuteAction(mismatch): %v", err)
	}
	if !mismatchRes.ZeroClaimNoOp || mismatchRes.ActualClaimedCount == nil || *mismatchRes.ActualClaimedCount != 0 ||
		mismatchRes.Reason != contract.ReasonNoChange || mismatchRes.ResultingWorkforceRev != 0 || len(mismatchRes.RejectionReasons) == 0 {
		t.Fatalf("expected typed zero-claim no-op, got %+v", mismatchRes)
	}
	ctrl.mu.Lock()
	wfRevAfterMismatch := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()
	if wfRevAfterMismatch != wfRevBeforeMismatch {
		t.Fatalf("zero-claim mismatch no-op bumped workforceRev from %d to %d", wfRevBeforeMismatch, wfRevAfterMismatch)
	}

	curSnap, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(%s) not found", snap.SwarmID)
	}
	planHead := curSnap.NexumPlanHead
	if planHead == "" {
		planHead = curSnap.NexumGoalID
	}
	if _, recorded := ctrl.Service().FrontierIndex().HasPriorZeroClaimWake(snap.SwarmID, planHead, map[string]uint64{"unmatched_task_2": 1}); !recorded {
		t.Fatalf("expected TurnLoopController to record zero-claim wake outcome in FrontierIndex")
	}
}

func TestTurnLoopReviewerZeroWakeTypedRejectionsAndUnchangedRevision(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 8)
	clk := contract.NewFakeClock(time.Date(2026, 12, 22, 5, 0, 0, 0, time.UTC), "boot-rev-zero-wake")

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-rev-zero-wake.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	coordConv := "conv-rev-zw-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Reviewer Zero Wake Typed Rejections",
		GoalPurpose:       "Verify reviewers-main zero wake returns typed rejections without bumping workforceRev",
		CoordinatorConvID: coordConv,
		AutoDispatch:      boolPtr(false),
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	worker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-rev-author",
		Role: RoleWorker, StartParked: true, Brief: "worker author",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker): %v", err)
	}
	verDead, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-dead",
		Role: RoleVerifier, StartParked: true, Brief: "witness to kill",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-dead): %v", err)
	}
	verLive, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-live",
		Role: RoleVerifier, StartParked: true, Brief: "live witness",
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-live): %v", err)
	}

	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "rev_no_idle", Purpose: "Reported task whose witness becomes unavailable", ReadOnly: true},
		{Name: "rev_dispatched", Purpose: "Reported task whose witness is already dispatched", ReadOnly: true},
		{Name: "rev_race_won", Purpose: "Reported task whose review completes", ReadOnly: true},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "rev_no_idle",
		Assignee: worker.Name, Witness: verDead.Name, AllowMultiLease: true,
	}); err != nil {
		t.Fatalf("ClaimTask(rev_no_idle): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "rev_no_idle",
		Content: "deliverable pending review", Summary: "done rev_no_idle", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(rev_no_idle): %v", err)
	}
	if _, err := mgr.KillMember(ctx, snap.SwarmID, coordConv, verDead.Name, false); err != nil {
		t.Fatalf("KillMember(ver-dead): %v", err)
	}

	ctrl.mu.Lock()
	wfRevBeforeNoIdle := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()

	// 1a. Pending review with no idle/available reviewer (explicit ReviewTaskNames).
	noIdleRes, err := ctrl.execWakeOrAssign(ctx, snap.SwarmID, coordConv, contract.Action{
		ActionID:      "act-rev-no-idle-explicit",
		Kind:          contract.ActionWakeMember,
		Dimension:     contract.DimVerification,
		Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{ReviewTaskNames: []string{"rev_no_idle"}, ReuseIdleCount: 1},
	})
	if err != nil {
		t.Fatalf("execWakeOrAssign(rev_no_idle): %v", err)
	}
	noIdleRes.DecisionID = "dec-rev-zw-1"
	noIdleRes.ActionID = "act-rev-no-idle-explicit"
	if vErr := noIdleRes.Validate(); vErr != nil {
		t.Fatalf("noIdleRes.Validate(): %v", vErr)
	}
	if noIdleRes.Status != contract.ApplyApplied || noIdleRes.Reason != contract.ReasonNoChange ||
		!noIdleRes.ZeroClaimNoOp || noIdleRes.ActualClaimedCount == nil || *noIdleRes.ActualClaimedCount != 0 ||
		noIdleRes.ResultingWorkforceRev != 0 || noIdleRes.ReceiptRef != "wake-reviewers:0:noop" {
		t.Fatalf("unexpected reviewer zero-wake result: %+v", noIdleRes)
	}
	if len(noIdleRes.RejectionReasons) != 1 ||
		noIdleRes.RejectionReasons[0].TaskName != "rev_no_idle" ||
		noIdleRes.RejectionReasons[0].MemberName != verDead.Name ||
		noIdleRes.RejectionReasons[0].Reason != contract.EligibilityRejectNoIdleWorker {
		t.Fatalf("expected typed no_idle_worker rejection for rev_no_idle, got %+v", noIdleRes.RejectionReasons)
	}
	ctrl.mu.Lock()
	wfRevAfterNoIdle := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()
	if wfRevAfterNoIdle != wfRevBeforeNoIdle {
		t.Fatalf("reviewer zero-wake bumped workforceRev from %d to %d", wfRevBeforeNoIdle, wfRevAfterNoIdle)
	}

	// 1b. Pending review with GroupID=reviewers-main and omitted ReviewTaskNames also surfaces no_idle_worker.
	omittedRes, err := ctrl.execWakeOrAssign(ctx, snap.SwarmID, coordConv, contract.Action{
		ActionID:      "act-rev-no-idle-omitted",
		Kind:          contract.ActionWakeMember,
		Dimension:     contract.DimVerification,
		Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{ReuseIdleCount: 1},
	})
	if err != nil {
		t.Fatalf("execWakeOrAssign(omitted): %v", err)
	}
	if !omittedRes.ZeroClaimNoOp || len(omittedRes.RejectionReasons) != 1 ||
		omittedRes.RejectionReasons[0].TaskName != "rev_no_idle" ||
		omittedRes.RejectionReasons[0].Reason != contract.EligibilityRejectNoIdleWorker {
		t.Fatalf("expected omitted ReviewTaskNames to surface rev_no_idle no_idle_worker, got %+v", omittedRes)
	}

	// 2. Pending review whose assigned witness was already dispatched returns race_won_elsewhere without bump.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "rev_dispatched",
		Assignee: worker.Name, Witness: verLive.Name, AllowMultiLease: true,
	}); err != nil {
		t.Fatalf("ClaimTask(rev_dispatched): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "rev_dispatched",
		Content: "deliverable dispatched", Summary: "done rev_dispatched", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(rev_dispatched): %v", err)
	}
	firstWakeRes, err := ctrl.execWakeOrAssign(ctx, snap.SwarmID, coordConv, contract.Action{
		ActionID:      "act-rev-wake-once",
		Kind:          contract.ActionWakeMember,
		Dimension:     contract.DimVerification,
		Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{ReviewTaskNames: []string{"rev_dispatched"}, ReuseIdleCount: 1},
	})
	if err != nil {
		t.Fatalf("execWakeOrAssign(first wake): %v", err)
	}
	if firstWakeRes.ActualClaimedCount == nil || *firstWakeRes.ActualClaimedCount != 1 || firstWakeRes.ZeroClaimNoOp || firstWakeRes.ResultingWorkforceRev == 0 {
		t.Fatalf("expected 1 woken verifier on initial wake, got %+v", firstWakeRes)
	}
	ctrl.mu.Lock()
	wfRevBeforeDupWake := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()
	dupWakeRes, err := ctrl.execWakeOrAssign(ctx, snap.SwarmID, coordConv, contract.Action{
		ActionID:      "act-rev-wake-dup",
		Kind:          contract.ActionWakeMember,
		Dimension:     contract.DimVerification,
		Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{ReviewTaskNames: []string{"rev_dispatched"}, ReuseIdleCount: 1},
	})
	if err != nil {
		t.Fatalf("execWakeOrAssign(dup wake): %v", err)
	}
	dupWakeRes.DecisionID = "dec-rev-zw-dup"
	dupWakeRes.ActionID = "act-rev-wake-dup"
	if vErr := dupWakeRes.Validate(); vErr != nil {
		t.Fatalf("dupWakeRes.Validate(): %v", vErr)
	}
	if !dupWakeRes.ZeroClaimNoOp || dupWakeRes.ActualClaimedCount == nil || *dupWakeRes.ActualClaimedCount != 0 ||
		dupWakeRes.Reason != contract.ReasonNoChange || dupWakeRes.ResultingWorkforceRev != 0 ||
		dupWakeRes.ReceiptRef != "wake-reviewers:0:race-won" ||
		len(dupWakeRes.RejectionReasons) != 1 ||
		dupWakeRes.RejectionReasons[0].TaskName != "rev_dispatched" ||
		dupWakeRes.RejectionReasons[0].MemberName != verLive.Name ||
		dupWakeRes.RejectionReasons[0].Reason != contract.EligibilityRejectRaceWonElsewhere {
		t.Fatalf("expected race_won_elsewhere zero-wake on already-dispatched witness, got %+v", dupWakeRes)
	}
	ctrl.mu.Lock()
	wfRevAfterDupWake := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()
	if wfRevAfterDupWake != wfRevBeforeDupWake {
		t.Fatalf("duplicate reviewer zero-wake bumped workforceRev from %d to %d", wfRevBeforeDupWake, wfRevAfterDupWake)
	}

	// 3. Settled review also reports race_won_elsewhere without bumping workforceRev.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "rev_race_won",
		Assignee: worker.Name, Witness: verLive.Name, AllowMultiLease: true,
	}); err != nil {
		t.Fatalf("ClaimTask(rev_race_won): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID, TaskName: "rev_race_won",
		Content: "deliverable race_won", Summary: "done rev_race_won", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatalf("ReportWork(rev_race_won): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: verLive.ConversationID, TaskName: "rev_race_won",
		Dissent: false, Assessment: "Verified primary sources",
	}); err != nil {
		t.Fatalf("WitnessReview(rev_race_won): %v", err)
	}

	ctrl.mu.Lock()
	wfRevBeforeRace := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()

	raceRes, err := ctrl.execWakeOrAssign(ctx, snap.SwarmID, coordConv, contract.Action{
		ActionID:      "act-rev-race-won",
		Kind:          contract.ActionWakeMember,
		Dimension:     contract.DimVerification,
		Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{ReviewTaskNames: []string{"rev_race_won"}, ReuseIdleCount: 1},
	})
	if err != nil {
		t.Fatalf("execWakeOrAssign(rev_race_won): %v", err)
	}
	raceRes.DecisionID = "dec-rev-zw-2"
	raceRes.ActionID = "act-rev-race-won"
	if vErr := raceRes.Validate(); vErr != nil {
		t.Fatalf("raceRes.Validate(): %v", vErr)
	}
	if raceRes.Status != contract.ApplyApplied || raceRes.Reason != contract.ReasonNoChange ||
		!raceRes.ZeroClaimNoOp || raceRes.ActualClaimedCount == nil || *raceRes.ActualClaimedCount != 0 ||
		raceRes.ResultingWorkforceRev != 0 || raceRes.ReceiptRef != "wake-reviewers:0:race-won" {
		t.Fatalf("unexpected reviewer race-won zero-wake result: %+v", raceRes)
	}
	if len(raceRes.RejectionReasons) != 1 ||
		raceRes.RejectionReasons[0].TaskName != "rev_race_won" ||
		raceRes.RejectionReasons[0].Reason != contract.EligibilityRejectRaceWonElsewhere {
		t.Fatalf("expected typed race_won_elsewhere rejection for rev_race_won, got %+v", raceRes.RejectionReasons)
	}
	ctrl.mu.Lock()
	wfRevAfterRace := ctrl.ensureSwarmStateLocked(snap.SwarmID).workforceRev
	ctrl.mu.Unlock()
	if wfRevAfterRace != wfRevBeforeRace {
		t.Fatalf("reviewer race zero-wake bumped workforceRev from %d to %d", wfRevBeforeRace, wfRevAfterRace)
	}
}

func TestTurnLoop_GuidedReviewHoldsReadyTasksUntilVerifiersEnrolled(t *testing.T) {
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC), "boot-guided-tl")

	coordConv := "conv-coord-guided-tl"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID:   coordConv,
		Title:               "Guided Review TurnLoop Guard",
		GoalPurpose:         "Prevent duplicate worker expand waves before verifiers enroll",
		GuidedReview:        true,
		DefaultWitnessCount: 1,
		AutoDispatch:        boolPtr(false),
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "t_design", Purpose: "Design module", OwnedPaths: []string{"pkg/a.go"}},
		{Name: "t_impl", Purpose: "Implement module", OwnedPaths: []string{"pkg/b.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-guided.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// 1. With 0 verifiers enrolled under guided_review=true, both tasks must be
	// held in BlockedTasks (0 ReadyTasks, 0 filterAssignableReadyTasks) so
	// TurnLoop never fires duplicate @tlw-* expand waves.
	st0, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState(no verifiers): %v", err)
	}
	if len(st0.Frontier.ReadyTasks) != 0 {
		t.Fatalf("expected 0 ReadyTasks before verifiers enroll, got %+v", st0.Frontier.ReadyTasks)
	}
	if len(st0.Frontier.BlockedTasks) != 2 {
		t.Fatalf("expected 2 BlockedTasks waiting on verifiers, got %+v", st0.Frontier.BlockedTasks)
	}
	if assignable := ctrl.filterAssignableReadyTasks(snap.SwarmID, []string{"t_design", "t_impl"}); len(assignable) != 0 {
		t.Fatalf("expected filterAssignableReadyTasks to withhold tasks without verifiers, got %v", assignable)
	}

	// 2. Once an independent verifier enrolls, both tasks immediately become
	// ready and assignable on the next ReadSwarmState.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-1",
		Role: RoleVerifier, StartParked: true, Brief: "Independent verifier",
	}); err != nil {
		t.Fatalf("SpawnMember(ver-1): %v", err)
	}
	st1, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadSwarmState(with verifier): %v", err)
	}
	if len(st1.Frontier.ReadyTasks) != 2 {
		t.Fatalf("expected 2 ReadyTasks after verifier enrolled, got %+v", st1.Frontier.ReadyTasks)
	}
	if assignable := ctrl.filterAssignableReadyTasks(snap.SwarmID, []string{"t_design", "t_impl"}); len(assignable) != 2 {
		t.Fatalf("expected 2 assignable tasks after verifier enrolled, got %v", assignable)
	}
}
