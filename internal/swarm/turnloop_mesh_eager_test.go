package swarm

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

func TestTurnLoopMeshEager_EnablePreservesDeliberativeAndTurn1RemoteSteer(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 2)
	fed := &meshTestFed{}
	fed.setPeers([]FederationPeerInfo{
		{
			PeerNumber:      "peer-turnloop-fast",
			PeerShortID:     "peer-turnloop-fast",
			State:           "online",
			Online:          true,
			HelloVerified:   true,
			Eligible:        true,
			FreeSlots:       4,
			MaxLocalWorkers: 8,
			CPUCores:        64,
			MemAvailBytes:   128 << 30,
			Score:           960,
			RTTMs:           10,
			HostKinds:       []string{"codex"},
		},
	})
	mgr.SetFederationDispatcher(fed)
	mgr.SetMeshDefaultRepo("nectere")

	clk := contract.NewFakeClock(time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC), "boot-mesh-turnloop")
	ctrl, err := mgr.EnableMeshEagerTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "mesh-eager-tl.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
	})
	if err != nil {
		t.Fatalf("EnableMeshEagerTurnLoop: %v", err)
	}
	if ctrl == nil || mgr.TurnLoopService() == nil {
		t.Fatal("expected active TurnLoopController and TurnLoopService")
	}
	if mgr.TurnLoopService().Deliberative() == nil {
		t.Fatal("WrapMeshEagerTurnLoopConfig must preserve Service.Deliberative() non-nil")
	}

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "tl-eager-steer", false)
	heavyTrue := true
	heavyFalse := false
	_, err = mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{
			Name:         "heavy-scheduler",
			Purpose:      "Compile-heavy core implementation across multiple go modules",
			CostTier:     "complex",
			HeavyCompute: &heavyTrue,
			OwnedPaths:   []string{"internal/core/a.go", "internal/core/b.go", "internal/core/c.go"},
		},
		{
			Name:           "local-check",
			Purpose:        "Local lightweight doc check",
			CostTier:       "trivial",
			HeavyCompute:   &heavyFalse,
			CapabilityTags: []string{"local_only"},
			OwnedPaths:     []string{"docs/notes.md"},
		},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	after, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm failed")
	}
	heavyTask := after.Tasks["heavy-scheduler"]
	localTask := after.Tasks["local-check"]
	if heavyTask == nil || heavyTask.Status != TaskStatusActive {
		t.Fatalf("expected Turn-1 TurnLoop hook to claim heavy-scheduler immediately, got %+v", heavyTask)
	}
	heavyMem := after.Members[heavyTask.Assignee]
	if heavyMem == nil || heavyMem.Transport != TransportComlink || heavyMem.ComlinkPeer != "peer-turnloop-fast" {
		t.Fatalf("expected heavy-scheduler steered to Comlink peer-turnloop-fast, got assignee=%+v", heavyMem)
	}
	if localTask == nil || localTask.Status != TaskStatusActive {
		t.Fatalf("expected local-check active via Turn-1 TurnLoop hook, got %+v", localTask)
	}
	localMem := after.Members[localTask.Assignee]
	if localMem == nil || localMem.Transport == TransportComlink {
		t.Fatalf("expected local-check constrained to local worker, got %+v", localMem)
	}
}

func TestTurnLoopMeshEager_SpeculativeHedgeSurplusAndWinnerCleanup(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 4)
	fed := &meshTestFed{}
	fed.setPeers([]FederationPeerInfo{
		{
			PeerNumber:      "peer-hedge-a",
			PeerShortID:     "peer-hedge-a",
			State:           "online",
			Online:          true,
			HelloVerified:   true,
			Eligible:        true,
			FreeSlots:       4,
			MaxLocalWorkers: 6,
			CPUCores:        32,
			MemAvailBytes:   64 << 30,
			Score:           900,
			RTTMs:           14,
			HostKinds:       []string{"codex"},
		},
		{
			PeerNumber:      "peer-hedge-b",
			PeerShortID:     "peer-hedge-b",
			State:           "online",
			Online:          true,
			HelloVerified:   true,
			Eligible:        true,
			FreeSlots:       4,
			MaxLocalWorkers: 6,
			CPUCores:        32,
			MemAvailBytes:   64 << 30,
			Score:           880,
			RTTMs:           18,
			HostKinds:       []string{"codex"},
		},
	})
	mgr.SetFederationDispatcher(fed)

	coordConv := "conv-coord-hedge"
	autoDisp := false
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "spec-hedge-cleanup",
		GoalPurpose:       "Verify speculative speed-hedging and winner cleanup without aborting winner",
		CoordinatorConvID: coordConv,
		AutoDispatch:      &autoDisp,
		AutoSettle:        false,
		WorkspaceURIs:     []string{t.TempDir()},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	verMem, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-1", Role: RoleVerifier, Brief: "independent verifier", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember ver-1: %v", err)
	}
	wPrim, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-primary", Role: RoleWorker, Brief: "primary worker", StartParked: true, Workspace: WorkspaceInherit,
	})
	if err != nil {
		t.Fatalf("SpawnMember w-primary: %v", err)
	}

	heavyTrue := true
	_, err = mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{
			Name:         "art-root",
			Purpose:      "Critical-path articulation build task with high fanout",
			CostTier:     "complex",
			HeavyCompute: &heavyTrue,
			OwnedPaths:   []string{"internal/core/art.go", "internal/core/graph.go", "internal/core/art_test.go"},
			Witnesses:    []string{verMem.Name},
		},
		{
			Name:       "down-1",
			Purpose:    "Downstream leaf 1",
			CostTier:   "standard",
			OwnedPaths: []string{"internal/leaf/l1.go"},
			DependsOn:  []PendingTaskDep{{TaskName: "art-root"}},
			Witnesses:  []string{verMem.Name},
		},
		{
			Name:       "down-2",
			Purpose:    "Downstream leaf 2",
			CostTier:   "standard",
			OwnedPaths: []string{"internal/leaf/l2.go"},
			DependsOn:  []PendingTaskDep{{TaskName: "art-root"}},
			Witnesses:  []string{verMem.Name},
		},
		{
			Name:       "down-3",
			Purpose:    "Downstream leaf 3",
			CostTier:   "standard",
			OwnedPaths: []string{"internal/leaf/l3.go"},
			DependsOn:  []PendingTaskDep{{TaskName: "art-root"}},
			Witnesses:  []string{verMem.Name},
		},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "art-root", Assignee: wPrim.Name,
	}); err != nil {
		t.Fatalf("ClaimTask art-root: %v", err)
	}

	// Idle surplus exists across healthy peers + local slots (> ready non-hedged tasks).
	hedgePlan, err := mgr.DispatchSpeculativeSpeedHedges(ctx, snap.SwarmID, coordConv, 4, false)
	if err != nil {
		t.Fatalf("DispatchSpeculativeSpeedHedges: %v", err)
	}
	if len(hedgePlan.Selections) == 0 {
		t.Fatalf("expected speculative hedge selection(s) under idle mesh surplus, plan=%+v", hedgePlan)
	}

	backupName := hedgePlan.Selections[0].BackupTaskName
	midSnap, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm failed")
	}
	primRec := midSnap.Tasks["art-root"]
	backRec := midSnap.Tasks[backupName]
	if primRec == nil || backRec == nil {
		t.Fatalf("expected both primary art-root and backup %q to exist", backupName)
	}
	if primRec.SpeculativeGroup == "" || backRec.SpeculativeGroup != primRec.SpeculativeGroup {
		t.Fatalf("expected shared SpeculativeGroup, prim=%q back=%q", primRec.SpeculativeGroup, backRec.SpeculativeGroup)
	}
	if backRec.Status != TaskStatusActive {
		t.Fatalf("expected backup hedge %q active, got %s", backupName, backRec.Status)
	}

	// Simulate the primary finishing first, independently approved by ver-1.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: wPrim.ConversationID, TaskName: "art-root", Content: "verified implementation", Summary: "done",
	}); err != nil {
		t.Fatalf("ReportWork(art-root): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: verMem.ConversationID, TaskName: "art-root", Dissent: false, Assessment: "approved",
	}); err != nil {
		t.Fatalf("WitnessReview(art-root): %v", err)
	}

	cleanRes, err := mgr.ResolveSpeculativeWinner(ctx, snap.SwarmID, coordConv, "art-root", "primary finished first")
	if err != nil {
		t.Fatalf("ResolveSpeculativeWinner: %v", err)
	}
	if !slices.Contains(cleanRes.CancelledLosers, backupName) {
		t.Fatalf("expected backup hedge %q cancelled on winner resolution, got %+v", backupName, cleanRes)
	}

	finalSnap, _ := mgr.GetSwarm(snap.SwarmID)
	if finalSnap.Tasks["art-root"].Status != TaskStatusAccepted || !finalSnap.Tasks["art-root"].SpeculativeWinner {
		t.Fatalf("accepted winner art-root must never be aborted, got %+v", finalSnap.Tasks["art-root"])
	}
	if finalSnap.Tasks[backupName].Status != TaskStatusCancelled {
		t.Fatalf("expected losing backup %q cancelled, got %s", backupName, finalSnap.Tasks[backupName].Status)
	}
}

func TestTurnLoopMeshEager_CrossSwarmAuthorizerAndSpaceMakingOnTurnLoop(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 2)
	mgr.SetMeshDefaultRepo("nectere")

	clk := contract.NewFakeClock(time.Date(2026, 12, 24, 13, 0, 0, 0, time.UTC), "boot-spacemaker-tl")
	ctrl, err := mgr.EnableMeshEagerTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-space.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   2,
	}, WithMeshSpeculativeHedges(false))
	if err != nil {
		t.Fatalf("EnableMeshEagerTurnLoop: %v", err)
	}

	// Swarm A occupies all 2 local slots: 1 unique primary + 1 low-prio saturation backfill.
	repoDir := initTestGitRepo(t, "pkg/owned_a/sub.go", "pkg/sat_a.go", "pkg/disjoint_b/b.go")
	coordA := "conv-coord-space-a"
	autoDisp := false
	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "swarm-occupy", GoalPurpose: "Occupy local slots", CoordinatorConvID: coordA, AutoDispatch: &autoDisp, WorkspaceURIs: []string{repoDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	leaveA := ctrl.enterActuation(snapA.SwarmID)
	for _, wn := range []string{"w-a-prim", "w-a-sat"} {
		var caps []string
		if wn == "w-a-sat" {
			caps = []string{"low_prio_saturation"}
		}
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: wn, Role: RoleWorker, CapabilityTags: caps, Brief: "occupy worker " + wn, StartParked: true, Workspace: WorkspaceWorktree,
		}); err != nil {
			t.Fatalf("SpawnMember %s: %v", wn, err)
		}
	}
	heavyFalse := false
	if _, err := mgr.CreateTasksBatch(snapA.SwarmID, coordA, []CreateTaskRequest{
		{Name: "a-prim", Purpose: "Unique primary task", OwnedPaths: []string{"pkg/owned_a/**"}},
		{Name: "a-sat", Purpose: "Low-prio backfill task", CostTier: "trivial", HeavyCompute: &heavyFalse, CapabilityTags: []string{"low_prio_saturation"}, OwnedPaths: []string{"pkg/sat_a.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch A: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "a-prim", Assignee: "w-a-prim"}); err != nil {
		t.Fatalf("ClaimTask a-prim: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "a-sat", Assignee: "w-a-sat"}); err != nil {
		t.Fatalf("ClaimTask a-sat: %v", err)
	}
	leaveA()
	mgr.RefreshMeshEnvelopeIndex()

	// Conflicting Swarm C arrives targeting pkg/owned_a/sub.go -> Authorizer + Cycle must NOT
	// shed any Swarm A tasks and must leave Swarm C conflicting work unlaunched.
	snapC, coordC := initTestSwarmForTurnLoop(t, mgr, "swarm-conflict-c", false)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapC.SwarmID, CallerConvID: coordC, Name: "c-overlap", Purpose: "Overlaps pkg/owned_a/**", OwnedPaths: []string{"pkg/owned_a/sub.go"},
	}); err != nil {
		t.Fatalf("CreateTask C: %v", err)
	}
	afterAConflict, _ := mgr.GetSwarm(snapA.SwarmID)
	if afterAConflict.Tasks["a-prim"].Status != TaskStatusActive || afterAConflict.Tasks["a-sat"].Status != TaskStatusActive {
		t.Fatalf("conflicting incoming swarm C must NOT shed Swarm A slots: prim=%s sat=%s",
			afterAConflict.Tasks["a-prim"].Status, afterAConflict.Tasks["a-sat"].Status)
	}
	afterC, _ := mgr.GetSwarm(snapC.SwarmID)
	if afterC.Tasks["c-overlap"].Status != TaskStatusUnclaimed {
		t.Fatalf("conflicting task c-overlap must not execute concurrently, got %s", afterC.Tasks["c-overlap"].Status)
	}
	authErr := ctrl.AuthorizeAction(ctx, snapC.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapC.SwarmID}, contract.Action{
		ActionID: "act-conflict-expand",
		Kind:     contract.ActionExpand,
		Subject:  contract.ActionSubject{SwarmID: snapC.SwarmID, TaskName: "c-overlap"},
	}, contract.LiveRevisionState{})
	if !errors.Is(authErr, contract.ErrIncompatibleActions) {
		t.Fatalf("expected AuthorizeAction cross-swarm conflict error (ErrIncompatibleActions), got %v", authErr)
	}

	// Non-conflicting Swarm B arrives under slot pressure -> TurnLoop OnDecision triggers
	// RunEagerMeshCycle, sheds a-sat (never a-prim!), and runs Swarm B's b-disjoint on Turn 1.
	snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "swarm-disjoint-b", false)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "b-disjoint", Purpose: "Disjoint package task", OwnedPaths: []string{"pkg/disjoint_b/b.go"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}

	afterA, _ := mgr.GetSwarm(snapA.SwarmID)
	if afterA.Tasks["a-prim"].Status != TaskStatusActive {
		t.Fatalf("unique primary a-prim must remain active, got %s", afterA.Tasks["a-prim"].Status)
	}
	if afterA.Tasks["a-sat"].Status != TaskStatusCancelled {
		t.Fatalf("expected low-prio saturation slot a-sat shed for non-conflicting Swarm B, got %s", afterA.Tasks["a-sat"].Status)
	}
	afterB, _ := mgr.GetSwarm(snapB.SwarmID)
	if afterB.Tasks["b-disjoint"].Status != TaskStatusActive {
		t.Fatalf("expected non-conflicting b-disjoint to launch on freed slot, got %s", afterB.Tasks["b-disjoint"].Status)
	}
}

func TestTurnLoopMeshEager_ConcurrentCyclesNoRace(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 8)
	fed := &meshTestFed{}
	fed.setPeers([]FederationPeerInfo{
		{
			PeerNumber:    "peer-conc",
			PeerShortID:   "peer-conc",
			State:         "online",
			Online:        true,
			HelloVerified: true,
			Eligible:      true,
			FreeSlots:     4,
			CPUCores:      16,
			MemAvailBytes: 32 << 30,
			HostKinds:     []string{"codex"},
		},
	})
	mgr.SetFederationDispatcher(fed)

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "concurrent-race", false)
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "c1", Purpose: "Concurrent task 1", OwnedPaths: []string{"pkg/c1/a.go"}},
		{Name: "c2", Purpose: "Concurrent task 2", OwnedPaths: []string{"pkg/c2/b.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			mgr.RefreshMeshEnvelopeIndex()
			_, _ = mgr.CollectMeshNodes(ctx)
			_, _ = mgr.PlanMultiSwarmTurn1(ctx, snap.SwarmID, 8)
			_, _ = mgr.CheckCrossSwarmPathConflict(ctx, snap.SwarmID, meshbalance.DisjointPathEnvelope{
				SwarmID:    snap.SwarmID,
				Repo:       "default",
				OwnedPaths: []string{"pkg/other/z.go"},
			}, "")
			if id%2 == 0 {
				_, _ = mgr.RunEagerMeshCycle(ctx, snap.SwarmID)
			}
		}(g)
	}
	wg.Wait()
}

func TestTurnLoopMeshEager_SharedPendingAdmissionWithAuthorizerAndHedge(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 6)
	fed := &meshTestFed{}
	fed.setPeers([]FederationPeerInfo{
		{
			PeerNumber:    "peer-shared-adm",
			PeerShortID:   "peer-shared-adm",
			State:         "online",
			Online:        true,
			HelloVerified: true,
			Eligible:      true,
			FreeSlots:     4,
			CPUCores:      16,
			MemAvailBytes: 32 << 30,
			HostKinds:     []string{"codex"},
		},
	})
	mgr.SetFederationDispatcher(fed)
	mgr.SetMeshDefaultRepo("nectere")

	clk := contract.NewFakeClock(time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC), "boot-shared-adm")
	ctrl, err := mgr.EnableMeshEagerTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-shared-adm.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   4,
	})
	if err != nil {
		t.Fatalf("EnableMeshEagerTurnLoop: %v", err)
	}

	snapA, coordA := initTestSwarmForTurnLoop(t, mgr, "shared-adm-a", false)
	leaveA := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w-a", Role: RoleWorker, Brief: "worker a", StartParked: true, Workspace: WorkspaceInherit,
	}); err != nil {
		t.Fatalf("SpawnMember A: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "task-a", Purpose: "Write src/**", OwnedPaths: []string{"src/**"},
	}); err != nil {
		t.Fatalf("CreateTask A: %v", err)
	}
	leaveA()

	snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "shared-adm-b", false)
	leaveB := ctrl.enterActuation(snapB.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "task-b", Purpose: "Write src/a.go", OwnedPaths: []string{"src/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}
	leaveB()

	// Reserve task-a pending BEFORE claim: Authorizer, Hedge, and concurrent Dispatch must all block task-b.
	tok, conf, err := mgr.ReserveMeshEnvelope(ctx, snapA.SwarmID, "task-a", "", meshbalance.DisjointPathEnvelope{
		SwarmID: snapA.SwarmID, Repo: "nectere", OwnedPaths: []string{"src/**"},
	})
	if err != nil || conf.Conflict || tok == 0 {
		t.Fatalf("ReserveMeshEnvelope A failed: tok=%d conf=%+v err=%v", tok, conf, err)
	}
	mgr.RefreshMeshEnvelopeIndex()

	authErr := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-assign-b",
		Kind:     contract.ActionAssignMember,
		Subject:  contract.ActionSubject{SwarmID: snapB.SwarmID, TaskName: "task-b"},
	}, contract.LiveRevisionState{})
	if !errors.Is(authErr, contract.ErrIncompatibleActions) {
		t.Fatalf("expected AuthorizeAction to fail closed on pending dispatch reservation, got %v", authErr)
	}
	hedgePlan, hErr := mgr.DispatchSpeculativeSpeedHedges(ctx, snapB.SwarmID, coordB, 2, false)
	if hErr != nil {
		t.Fatalf("DispatchSpeculativeSpeedHedges B: %v", hErr)
	}
	if hedgePlan != nil && len(hedgePlan.Selections) > 0 {
		t.Fatalf("expected speculative hedge blocked while src/** is reserved pending, got %+v", hedgePlan.Selections)
	}
	turn1B, t1Err := mgr.DispatchTurn1EagerMesh(ctx, snapB.SwarmID, coordB, 4)
	if t1Err != nil {
		t.Fatalf("DispatchTurn1EagerMesh B: %v", t1Err)
	}
	if !slices.Contains(turn1B.SkippedConflict, "task-b") {
		t.Fatalf("expected task-b in SkippedConflict while src/** pending, got %+v", turn1B)
	}

	// Claim task-a and hand off reservation atomically to live claim: overlap remains blocked.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task-a", Assignee: "w-a",
	}); err != nil {
		t.Fatalf("ClaimTask A: %v", err)
	}
	mgr.HandoffMeshEnvelope(snapA.SwarmID, "task-a", tok)
	authAfterHandoff := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-expand-b",
		Kind:     contract.ActionExpand,
		Subject:  contract.ActionSubject{SwarmID: snapB.SwarmID, TaskName: "task-b"},
	}, contract.LiveRevisionState{})
	if !errors.Is(authAfterHandoff, contract.ErrIncompatibleActions) {
		t.Fatalf("expected AuthorizeAction still blocked after HandoffMeshEnvelope, got %v", authAfterHandoff)
	}

	// Disjoint swarm C clears Authorizer cleanly.
	snapC, coordC := initTestSwarmForTurnLoop(t, mgr, "shared-adm-c", false)
	leaveC := ctrl.enterActuation(snapC.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapC.SwarmID, CallerConvID: coordC, Name: "task-c", Purpose: "Disjoint docs", OwnedPaths: []string{"docs/guide.md"},
	}); err != nil {
		t.Fatalf("CreateTask C: %v", err)
	}
	leaveC()
	mgr.RefreshMeshEnvelopeIndex()
	if authC := ctrl.AuthorizeAction(ctx, snapC.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapC.SwarmID}, contract.Action{
		ActionID: "act-assign-c",
		Kind:     contract.ActionAssignMember,
		Subject:  contract.ActionSubject{SwarmID: snapC.SwarmID, TaskName: "task-c"},
	}, contract.LiveRevisionState{}); authC != nil {
		t.Fatalf("expected disjoint task-c Authorized cleanly, got %v", authC)
	}
}

func TestTurnLoopMeshEager_OrdinaryAssignBarrierAndUnindexedTargetFailClosed(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()

	// 1. Simultaneous ordinary AssignMember authorizations for overlapping unclaimed tasks across
	// two different swarms behind a barrier: strictly ONE authorizes and installs a pending
	// reservation under the leaf lock; the other fails closed with ErrIncompatibleActions.
	for iter := 0; iter < 5; iter++ {
		mgr, _, dir := newTurnLoopTestManager(t, 4)
		mgr.SetMeshDefaultRepo("nectere")
		clk := contract.NewFakeClock(time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC), "boot-ord-barrier")
		ctrl, err := mgr.EnableMeshEagerTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-ord.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			MaxMemberSlots:   4,
		})
		if err != nil {
			t.Fatalf("iter %d EnableMeshEagerTurnLoop: %v", iter, err)
		}

		snapA, coordA := initTestSwarmForTurnLoop(t, mgr, "ord-a", false)
		leaveA := ctrl.enterActuation(snapA.SwarmID)
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w-ord-a", Role: RoleWorker, Brief: "worker a", StartParked: true, Workspace: WorkspaceInherit,
		}); err != nil {
			t.Fatalf("SpawnMember A: %v", err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "ord-task-a", Purpose: "Write src/**", OwnedPaths: []string{"src/**"},
		}); err != nil {
			t.Fatalf("CreateTask A: %v", err)
		}
		leaveA()

		snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "ord-b", false)
		leaveB := ctrl.enterActuation(snapB.SwarmID)
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "w-ord-b", Role: RoleWorker, Brief: "worker b", StartParked: true, Workspace: WorkspaceInherit,
		}); err != nil {
			t.Fatalf("SpawnMember B: %v", err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "ord-task-b", Purpose: "Write src/a.go", OwnedPaths: []string{"src/a.go"},
		}); err != nil {
			t.Fatalf("CreateTask B: %v", err)
		}
		leaveB()
		mgr.RefreshMeshEnvelopeIndex()

		var ready, done sync.WaitGroup
		ready.Add(2)
		done.Add(2)
		start := make(chan struct{})
		var authErrA, authErrB error
		actA := contract.Action{
			ActionID: "act-ord-a",
			Kind:     contract.ActionAssignMember,
			Subject:  contract.ActionSubject{SwarmID: snapA.SwarmID, GroupID: "workers-main"},
			Params:   contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"ord-task-a"}},
		}
		actB := contract.Action{
			ActionID: "act-ord-b",
			Kind:     contract.ActionAssignMember,
			Subject:  contract.ActionSubject{SwarmID: snapB.SwarmID, GroupID: "workers-main"},
			Params:   contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"ord-task-b"}},
		}
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			authErrA = ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapA.SwarmID}, actA, contract.LiveRevisionState{})
		}()
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			authErrB = ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, actB, contract.LiveRevisionState{})
		}()
		ready.Wait()
		close(start)
		done.Wait()

		aWon := authErrA == nil
		bWon := authErrB == nil
		if aWon == bWon {
			t.Fatalf("iter %d ordinary AssignMember barrier must admit strictly ONE: errA=%v errB=%v", iter, authErrA, authErrB)
		}
		if aWon && !errors.Is(authErrB, contract.ErrIncompatibleActions) {
			t.Fatalf("iter %d expected loser B ErrIncompatibleActions, got %v", iter, authErrB)
		}
		if bWon && !errors.Is(authErrA, contract.ErrIncompatibleActions) {
			t.Fatalf("iter %d expected loser A ErrIncompatibleActions, got %v", iter, authErrA)
		}

		// Index refresh preserves authorizer pending reservation before claim.
		mgr.RefreshMeshEnvelopeIndex()
		winSwarm, winCoord, winTask, winWorker, winActID := snapA.SwarmID, coordA, "ord-task-a", "w-ord-a", "act-ord-a"
		loseSwarm, loseTask := snapB.SwarmID, "ord-task-b"
		if bWon {
			winSwarm, winCoord, winTask, winWorker, winActID = snapB.SwarmID, coordB, "ord-task-b", "w-ord-b", "act-ord-b"
			loseSwarm, loseTask = snapA.SwarmID, "ord-task-a"
		}
		recheckLose := ctrl.AuthorizeAction(ctx, loseSwarm, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: loseSwarm}, contract.Action{
			ActionID: "act-recheck-loser", Kind: contract.ActionAssignMember,
			Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{loseTask}},
		}, contract.LiveRevisionState{})
		if !errors.Is(recheckLose, contract.ErrIncompatibleActions) {
			t.Fatalf("iter %d RefreshMeshEnvelopeIndex must preserve pending authorizer reservation, got %v", iter, recheckLose)
		}

		// Simulate claim completion + handoff on the winning swarm: only winner becomes active.
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: winSwarm, CallerConvID: winCoord, TaskName: winTask, Assignee: winWorker,
		}); err != nil {
			t.Fatalf("iter %d ClaimTask winner: %v", iter, err)
		}
		mgr.HandoffMeshEnvelope(winSwarm, winTask, 0)
		mgr.ReleaseMeshActionEnvelopes(winSwarm, winActID)

		afterW, _ := mgr.GetSwarm(winSwarm)
		afterL, _ := mgr.GetSwarm(loseSwarm)
		if afterW.Tasks[winTask].Status != TaskStatusActive || afterL.Tasks[loseTask].Status != TaskStatusUnclaimed {
			t.Fatalf("iter %d unexpected statuses winner=%s loser=%s", iter, afterW.Tasks[winTask].Status, afterL.Tasks[loseTask].Status)
		}
	}

	// 2. Newly added explicit target AFTER index refresh must fail closed even when pending
	// reservation exists and new task is absent from targetEntries; releasing on failure
	// cleanly admits disjoint or subsequent work.
	mgr, _, dir := newTurnLoopTestManager(t, 4)
	mgr.SetMeshDefaultRepo("nectere")
	clk := contract.NewFakeClock(time.Date(2026, 12, 24, 15, 30, 0, 0, time.UTC), "boot-unindexed")
	ctrl, err := mgr.EnableMeshEagerTurnLoop(ctx, TurnLoopConfig{
		DBPath: filepath.Join(dir, "tl-unindexed.sqlite"), Clock: clk,
		HostRuntime: contract.RuntimeCodex, DriverHooksWired: true, MaxMemberSlots: 4,
	})
	if err != nil {
		t.Fatalf("EnableMeshEagerTurnLoop: %v", err)
	}
	snap1, coord1 := initTestSwarmForTurnLoop(t, mgr, "unidx-1", false)
	leave1 := ctrl.enterActuation(snap1.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap1.SwarmID, CallerConvID: coord1, Name: "u-task-1", Purpose: "Write src/**", OwnedPaths: []string{"src/**"},
	}); err != nil {
		t.Fatalf("CreateTask 1: %v", err)
	}
	leave1()

	snap2, coord2 := initTestSwarmForTurnLoop(t, mgr, "unidx-2", false)
	leave2 := ctrl.enterActuation(snap2.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap2.SwarmID, CallerConvID: coord2, Name: "u-task-2-disjoint", Purpose: "Disjoint doc", OwnedPaths: []string{"docs/ok.md"},
	}); err != nil {
		t.Fatalf("CreateTask 2 initial: %v", err)
	}
	leave2()
	mgr.RefreshMeshEnvelopeIndex()

	// Install pending reservation on u-task-1 via AuthorizeAction.
	if err := ctrl.AuthorizeAction(ctx, snap1.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap1.SwarmID}, contract.Action{
		ActionID: "act-u1", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"u-task-1"}},
	}, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("expected u-task-1 initial AuthorizeAction to succeed, got %v", err)
	}

	// Add conflicting u-task-late AFTER index refresh -> missing from targetEntries -> MUST fail closed!
	leave2b := ctrl.enterActuation(snap2.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap2.SwarmID, CallerConvID: coord2, Name: "u-task-late", Purpose: "Late overlapping src/late.go", OwnedPaths: []string{"src/late.go"},
	}); err != nil {
		t.Fatalf("CreateTask 2 late: %v", err)
	}
	leave2b()
	lateErr := ctrl.AuthorizeAction(ctx, snap2.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap2.SwarmID}, contract.Action{
		ActionID: "act-u2-late", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"u-task-late"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(lateErr, contract.ErrIncompatibleActions) {
		t.Fatalf("expected unindexed explicit target u-task-late to fail closed with ErrIncompatibleActions, got %v", lateErr)
	}

	// Release act-u1 (e.g. failed before ClaimTask); refresh u-task-late; u-task-late now clears cleanly!
	mgr.ReleaseMeshActionEnvelopes(snap1.SwarmID, "act-u1")
	mgr.RefreshMeshEnvelopeIndex()
	if lateRetry := ctrl.AuthorizeAction(ctx, snap2.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap2.SwarmID}, contract.Action{
		ActionID: "act-u2-late-retry", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"u-task-late"}},
	}, contract.LiveRevisionState{}); lateRetry != nil {
		t.Fatalf("expected u-task-late authorized after release + refresh, got %v", lateRetry)
	}
	mgr.ReleaseMeshActionEnvelopes(snap2.SwarmID, "act-u2-late-retry")

	// 3. Simultaneous disjoint ordinary AssignMember calls across two swarms BOTH pass barrier.
	snap3, coord3 := initTestSwarmForTurnLoop(t, mgr, "ord-disjoint-3", false)
	leave3 := ctrl.enterActuation(snap3.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap3.SwarmID, CallerConvID: coord3, Name: "d-task-3", Purpose: "Write pkg/x/**", OwnedPaths: []string{"pkg/x/**"},
	}); err != nil {
		t.Fatalf("CreateTask 3: %v", err)
	}
	leave3()
	snap4, coord4 := initTestSwarmForTurnLoop(t, mgr, "ord-disjoint-4", false)
	leave4 := ctrl.enterActuation(snap4.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap4.SwarmID, CallerConvID: coord4, Name: "d-task-4", Purpose: "Write pkg/y/file.go", OwnedPaths: []string{"pkg/y/file.go"},
	}); err != nil {
		t.Fatalf("CreateTask 4: %v", err)
	}
	leave4()
	mgr.RefreshMeshEnvelopeIndex()

	var r3, d3 sync.WaitGroup
	r3.Add(2)
	d3.Add(2)
	s3 := make(chan struct{})
	var e3, e4 error
	go func() {
		defer d3.Done()
		r3.Done()
		<-s3
		e3 = ctrl.AuthorizeAction(ctx, snap3.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap3.SwarmID}, contract.Action{
			ActionID: "act-d3", Kind: contract.ActionAssignMember,
			Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"d-task-3"}},
		}, contract.LiveRevisionState{})
	}()
	go func() {
		defer d3.Done()
		r3.Done()
		<-s3
		e4 = ctrl.AuthorizeAction(ctx, snap4.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snap4.SwarmID}, contract.Action{
			ActionID: "act-d4", Kind: contract.ActionAssignMember,
			Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"d-task-4"}},
		}, contract.LiveRevisionState{})
	}()
	r3.Wait()
	close(s3)
	d3.Wait()
	if e3 != nil || e4 != nil {
		t.Fatalf("expected disjoint ordinary AssignMember barrier both authorized cleanly, got e3=%v e4=%v", e3, e4)
	}
}

type toggleInnerAuth struct {
	mu  sync.Mutex
	err error
}

var _ turnloopruntime.ActionAuthorizer = (*toggleInnerAuth)(nil)

func (a *toggleInnerAuth) AuthorizeAction(context.Context, string, contract.MemberRole, contract.DecisionSnapshot, contract.Action, contract.LiveRevisionState) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.err
}

func (a *toggleInnerAuth) setErr(err error) {
	a.mu.Lock()
	a.err = err
	a.mu.Unlock()
}

func TestTurnLoopMeshEager_AuthorizerReservationSurvivesUnrelatedCycleBeforeClaim(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 2)
	mgr.SetMeshDefaultRepo("nectere")

	clk := contract.NewFakeClock(time.Date(2026, 12, 24, 16, 0, 0, 0, time.UTC), "boot-survive-cycle")
	wrapped := WrapMeshEagerTurnLoopConfig(mgr, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-survive.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   2,
	}, WithMeshMaxTurn1Fanout(2))
	ctrl, err := mgr.EnableTurnLoop(ctx, wrapped)
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// Swarm A has NO free capacity/workers when task-a is authorized and paused before ClaimTask.
	snapA, coordA := initTestSwarmForTurnLoop(t, mgr, "survive-a", false)
	leaveA := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "task-a", Purpose: "Write src/**", OwnedPaths: []string{"src/**"},
	}); err != nil {
		t.Fatalf("CreateTask A: %v", err)
	}
	leaveA()

	snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "survive-b", false)
	leaveB := ctrl.enterActuation(snapB.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "task-b", Purpose: "Write src/a.go", OwnedPaths: []string{"src/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}
	leaveB()

	snapC, coordC := initTestSwarmForTurnLoop(t, mgr, "survive-c", false)
	leaveC := ctrl.enterActuation(snapC.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapC.SwarmID, CallerConvID: coordC, Name: "task-c", Purpose: "Disjoint docs", OwnedPaths: []string{"docs/readme.md"},
	}); err != nil {
		t.Fatalf("CreateTask C: %v", err)
	}
	leaveC()
	mgr.RefreshMeshEnvelopeIndex()

	// 1. Authorize A for src/** and pause BEFORE ClaimTask.
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapA.SwarmID}, contract.Action{
		ActionID: "act-a-src", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
	}, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("expected AuthorizeAction A to succeed, got %v", err)
	}

	// 2. Run unrelated A cycle with no capacity, unrelated decision actions, and pending action status:
	//    NONE of these may sweep A's in-flight pre-claim reservation.
	if _, rErr := mgr.RunEagerMeshCycle(ctx, snapA.SwarmID); rErr != nil {
		t.Fatalf("RunEagerMeshCycle A: %v", rErr)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{NoChangeReason: contract.ReasonNoChange})
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		Actions: []evidence.ActionView{
			{ActionID: "act-a-unrelated", Kind: contract.ActionWakeMember, Status: contract.ApplyRejected},
			{ActionID: "act-a-src", Kind: contract.ActionAssignMember, Status: contract.ApplyPending},
		},
	})

	// 3. Authorize B for src/a.go while A is still paused Unclaimed -> MUST fail!
	bErr := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-leaf", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(bErr, contract.ErrIncompatibleActions) {
		t.Fatalf("expected B rejected while A retains in-flight authorization across unrelated cycles, got %v", bErr)
	}
	afterAUnclaimed, _ := mgr.GetSwarm(snapA.SwarmID)
	if afterAUnclaimed.Tasks["task-a"].Status != TaskStatusUnclaimed {
		t.Fatalf("expected task-a still unclaimed during pause, got %s", afterAUnclaimed.Tasks["task-a"].Status)
	}

	// Disjoint C still clears cleanly.
	if cErr := ctrl.AuthorizeAction(ctx, snapC.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapC.SwarmID}, contract.Action{
		ActionID: "act-c-docs", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-c"}},
	}, contract.LiveRevisionState{}); cErr != nil {
		t.Fatalf("expected disjoint C authorized during A pause, got %v", cErr)
	}

	// 4. Spawn worker + Claim task-a -> index handoff settles pending reservation into Active entry;
	//    B stays blocked until task-a becomes terminal (cancelled), then B clears cleanly.
	leaveA2 := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w-surv-a", Role: RoleWorker, Brief: "worker a", StartParked: true, Workspace: WorkspaceInherit,
	}); err != nil {
		t.Fatalf("SpawnMember A: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task-a", Assignee: "w-surv-a",
	}); err != nil {
		t.Fatalf("ClaimTask A: %v", err)
	}
	leaveA2()
	if _, rErr := mgr.RunEagerMeshCycle(ctx, snapA.SwarmID); rErr != nil {
		t.Fatalf("RunEagerMeshCycle after ClaimTask A: %v", rErr)
	}
	bErrActive := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-active", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(bErrActive, contract.ErrIncompatibleActions) {
		t.Fatalf("expected B still blocked while task-a is active, got %v", bErrActive)
	}

	leaveA3 := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.CancelTask(CancelTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task-a", Reason: "completed/cancelled",
	}); err != nil {
		t.Fatalf("CancelTask A: %v", err)
	}
	leaveA3()
	if _, rErr := mgr.RunEagerMeshCycle(ctx, snapA.SwarmID); rErr != nil {
		t.Fatalf("RunEagerMeshCycle after CancelTask A: %v", rErr)
	}
	if bErrTerm := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-after-terminal", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); bErrTerm != nil {
		t.Fatalf("expected B authorized once task-a settled terminal, got %v", bErrTerm)
	}
	mgr.ReleaseMeshActionEnvelopes(snapB.SwarmID, "act-b-after-terminal")

	// 5. Verify specific completed/failed action settlement releases ONLY that ActionID
	//    with zero local free slots (occupied by a disjoint primary task).
	mgrZero, _, dirZero := newTurnLoopTestManager(t, 1)
	mgrZero.SetMeshDefaultRepo("nectere")
	wrappedZero := WrapMeshEagerTurnLoopConfig(mgrZero, TurnLoopConfig{
		DBPath:           filepath.Join(dirZero, "tl-zero-fail.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   1,
	}, WithMeshMaxTurn1Fanout(1))
	ctrlZero, err := mgrZero.EnableTurnLoop(ctx, wrappedZero)
	if err != nil {
		t.Fatalf("EnableTurnLoop zero: %v", err)
	}
	snapHold, coordHold := initTestSwarmForTurnLoop(t, mgrZero, "survive-hold", false)
	leaveHold := ctrlZero.enterActuation(snapHold.SwarmID)
	if _, err := mgrZero.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapHold.SwarmID, CallerConvID: coordHold, Name: "w-hold", Role: RoleWorker, Brief: "hold worker", StartParked: true, Workspace: WorkspaceInherit,
	}); err != nil {
		t.Fatalf("SpawnMember hold: %v", err)
	}
	heavyTrue := true
	if _, err := mgrZero.CreateTask(CreateTaskRequest{
		SwarmID: snapHold.SwarmID, CallerConvID: coordHold, Name: "hold-prim", Purpose: "Primary disjoint hold", HeavyCompute: &heavyTrue, OwnedPaths: []string{"hold/keep.md"},
	}); err != nil {
		t.Fatalf("CreateTask hold: %v", err)
	}
	if _, err := mgrZero.ClaimTask(ClaimTaskRequest{
		SwarmID: snapHold.SwarmID, CallerConvID: coordHold, TaskName: "hold-prim", Assignee: "w-hold",
	}); err != nil {
		t.Fatalf("ClaimTask hold: %v", err)
	}
	leaveHold()

	snapA2, coordA2 := initTestSwarmForTurnLoop(t, mgrZero, "survive-fail-a", false)
	leaveFailA := ctrlZero.enterActuation(snapA2.SwarmID)
	if _, err := mgrZero.CreateTask(CreateTaskRequest{
		SwarmID: snapA2.SwarmID, CallerConvID: coordA2, Name: "task-a2", Purpose: "Write pkg/**", OwnedPaths: []string{"pkg/**"},
	}); err != nil {
		t.Fatalf("CreateTask A2: %v", err)
	}
	leaveFailA()

	snapB2, coordB2 := initTestSwarmForTurnLoop(t, mgrZero, "survive-fail-b", false)
	leaveFailB := ctrlZero.enterActuation(snapB2.SwarmID)
	if _, err := mgrZero.CreateTask(CreateTaskRequest{
		SwarmID: snapB2.SwarmID, CallerConvID: coordB2, Name: "task-b2", Purpose: "Write pkg/sub.go", OwnedPaths: []string{"pkg/sub.go"},
	}); err != nil {
		t.Fatalf("CreateTask B2: %v", err)
	}
	leaveFailB()
	mgrZero.RefreshMeshEnvelopeIndex()

	if err := ctrlZero.AuthorizeAction(ctx, snapA2.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapA2.SwarmID}, contract.Action{
		ActionID: "act-a2-fail", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a2"}},
	}, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction A2: %v", err)
	}
	wrappedZero.OnDecision(snapA2.SwarmID, evidence.TurnDetail{NoChangeReason: contract.ReasonNoChange})
	if stillBlocked := ctrlZero.AuthorizeAction(ctx, snapB2.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB2.SwarmID}, contract.Action{
		ActionID: "act-b2-blocked", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b2"}},
	}, contract.LiveRevisionState{}); !errors.Is(stillBlocked, contract.ErrIncompatibleActions) {
		t.Fatalf("expected B2 blocked before specific action failure settles, got %v", stillBlocked)
	}
	wrappedZero.OnDecision(snapA2.SwarmID, evidence.TurnDetail{
		Actions: []evidence.ActionView{{ActionID: "act-a2-fail", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	if b2AfterFail := ctrlZero.AuthorizeAction(ctx, snapB2.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB2.SwarmID}, contract.Action{
		ActionID: "act-b2-cleared", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b2"}},
	}, contract.LiveRevisionState{}); b2AfterFail != nil {
		t.Fatalf("expected B2 cleared after act-a2-fail failed specifically, got %v", b2AfterFail)
	}
}

func TestTurnLoopMeshEager_RejectedRetryDoesNotDropEarlierReservation(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 1)
	mgr.SetMeshDefaultRepo("nectere")

	inner := &toggleInnerAuth{}
	clk := contract.NewFakeClock(time.Date(2026, 12, 24, 16, 30, 0, 0, time.UTC), "boot-retry-rollback")
	wrapped := WrapMeshEagerTurnLoopConfig(mgr, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-retry.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   1,
		Authorizer:       inner,
	}, WithMeshMaxTurn1Fanout(4))
	ctrl, err := mgr.EnableTurnLoop(ctx, wrapped)
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	snapHold, coordHold := initTestSwarmForTurnLoop(t, mgr, "retry-hold", false)
	leaveHold := ctrl.enterActuation(snapHold.SwarmID)
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapHold.SwarmID, CallerConvID: coordHold, Name: "w-retry-hold", Role: RoleWorker, Brief: "hold worker", StartParked: true, Workspace: WorkspaceInherit,
	}); err != nil {
		t.Fatalf("SpawnMember hold: %v", err)
	}
	heavyTrue := true
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapHold.SwarmID, CallerConvID: coordHold, Name: "retry-hold-prim", Purpose: "Primary disjoint hold", HeavyCompute: &heavyTrue, OwnedPaths: []string{"hold/keep.md"},
	}); err != nil {
		t.Fatalf("CreateTask hold: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapHold.SwarmID, CallerConvID: coordHold, TaskName: "retry-hold-prim", Assignee: "w-retry-hold",
	}); err != nil {
		t.Fatalf("ClaimTask hold: %v", err)
	}
	leaveHold()

	snapA, coordA := initTestSwarmForTurnLoop(t, mgr, "retry-a", false)
	leaveA := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "task-api", Purpose: "Write api/**", OwnedPaths: []string{"api/**"},
	}); err != nil {
		t.Fatalf("CreateTask api: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "task-ui", Purpose: "Write ui/**", OwnedPaths: []string{"ui/**"},
	}); err != nil {
		t.Fatalf("CreateTask ui: %v", err)
	}
	leaveA()

	snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "retry-b", false)
	leaveB := ctrl.enterActuation(snapB.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "task-b-api", Purpose: "Write api/handler.go", OwnedPaths: []string{"api/handler.go"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}
	leaveB()

	snapC, coordC := initTestSwarmForTurnLoop(t, mgr, "retry-c", false)
	leaveC := ctrl.enterActuation(snapC.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapC.SwarmID, CallerConvID: coordC, Name: "task-c-ui", Purpose: "Write ui/page.go", OwnedPaths: []string{"ui/page.go"},
	}); err != nil {
		t.Fatalf("CreateTask C: %v", err)
	}
	leaveC()
	mgr.RefreshMeshEnvelopeIndex()

	// 1. First authorization succeeds for task-api under ActionID "act-retry".
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapA.SwarmID}, contract.Action{
		ActionID: "act-retry", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-api"}},
	}, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("initial AuthorizeAction A failed: %v", err)
	}

	// 2. Pause before claim and retry the SAME ActionID with ["task-api", "task-ui"] when inner rejects.
	//    Rollback MUST drop only newly acquired "task-ui" and NEVER drop earlier "task-api".
	denyErr := errors.New("inner policy denied retry")
	inner.setErr(denyErr)
	retryErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapA.SwarmID}, contract.Action{
		ActionID: "act-retry", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 2, AssignTaskNames: []string{"task-api", "task-ui"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(retryErr, denyErr) {
		t.Fatalf("expected inner deny error on mixed retry, got %v", retryErr)
	}

	// Re-enable inner authorizer and verify:
	// - task-ui was newly acquired and cleanly rolled back -> Swarm C clears!
	// - task-api retained its earlier reservation -> Swarm B STILL fails closed!
	inner.setErr(nil)
	if cErr := ctrl.AuthorizeAction(ctx, snapC.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapC.SwarmID}, contract.Action{
		ActionID: "act-c-ui", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-c-ui"}},
	}, contract.LiveRevisionState{}); cErr != nil {
		t.Fatalf("expected newly acquired task-ui rolled back so Swarm C clears, got %v", cErr)
	}
	bErr1 := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-api-1", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b-api"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(bErr1, contract.ErrIncompatibleActions) {
		t.Fatalf("expected earlier task-api reservation preserved after rejected mixed retry, got %v", bErr1)
	}

	// 3. Pure single-target rejected retry also preserves earlier task-api reservation.
	inner.setErr(denyErr)
	singleRetryErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapA.SwarmID}, contract.Action{
		ActionID: "act-retry", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-api"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(singleRetryErr, denyErr) {
		t.Fatalf("expected inner deny error on single retry, got %v", singleRetryErr)
	}
	inner.setErr(nil)
	bErr2 := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-api-2", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b-api"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(bErr2, contract.ErrIncompatibleActions) {
		t.Fatalf("expected earlier task-api reservation preserved after rejected single retry, got %v", bErr2)
	}

	// 4. Explicit settlement of "act-retry" frees Swarm B cleanly.
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		Actions: []evidence.ActionView{{ActionID: "act-retry", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	if bErrAfter := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-api-3", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b-api"}},
	}, contract.LiveRevisionState{}); bErrAfter != nil {
		t.Fatalf("expected Swarm B authorized after explicit act-retry failure settlement, got %v", bErrAfter)
	}
}

func makeValidSnapshotWithDigestForSwarm(t *testing.T, swarmID string) (contract.DecisionSnapshot, string) {
	t.Helper()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
	snap.SwarmID = swarmID
	snap.RootSwarmID = swarmID
	digest, err := snap.CanonicalDigest()
	if err != nil || digest == "" {
		t.Fatalf("CanonicalDigest(%s) failed: digest=%q err=%v", swarmID, digest, err)
	}
	return snap, digest
}

func TestTurnLoopMeshEager_NamedReservationSurvivesSameDigestAndEmptyStatus(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 2)
	mgr.SetMeshDefaultRepo("nectere")

	clk := contract.NewFakeClock(time.Date(2026, 12, 24, 17, 0, 0, 0, time.UTC), "boot-named-res-digest")
	wrapped := WrapMeshEagerTurnLoopConfig(mgr, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-named-digest.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   2,
	}, WithMeshMaxTurn1Fanout(2))
	ctrl, err := mgr.EnableTurnLoop(ctx, wrapped)
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	// Keep both local slots occupied via localActive so OnDecision eager cycles
	// do not mutate our test swarms before ClaimTask / settlement checks.
	for _, conv := range []string{"conv-named-hold-1", "conv-named-hold-2"} {
		if !mgr.localActive.TryAcquire("swm-named-hold", conv, conv, 2) {
			t.Fatalf("TryAcquire(%s) failed", conv)
		}
		convCopy := conv
		t.Cleanup(func() {
			mgr.localActive.Release("swm-named-hold", convCopy, convCopy)
		})
	}

	snapA, coordA := initTestSwarmForTurnLoop(t, mgr, "named-a", false)
	leaveA := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.CreateTasksBatch(snapA.SwarmID, coordA, []CreateTaskRequest{
		{Name: "task-a", Purpose: "Own src/**", OwnedPaths: []string{"src/**"}},
		{Name: "task-d", Purpose: "Own docs/**", OwnedPaths: []string{"docs/**"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch A: %v", err)
	}
	leaveA()

	snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "named-b", false)
	leaveB := ctrl.enterActuation(snapB.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "task-b", Purpose: "Overlap src/a.go", OwnedPaths: []string{"src/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}
	leaveB()

	snapC, coordC := initTestSwarmForTurnLoop(t, mgr, "named-c", false)
	leaveC := ctrl.enterActuation(snapC.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapC.SwarmID, CallerConvID: coordC, Name: "task-c", Purpose: "Overlap docs/guide.md", OwnedPaths: []string{"docs/guide.md"},
	}); err != nil {
		t.Fatalf("CreateTask C: %v", err)
	}
	leaveC()
	mgr.RefreshMeshEnvelopeIndex()

	snapS, digestS := makeValidSnapshotWithDigestForSwarm(t, snapA.SwarmID)

	// Authorize both A ("act-a") and D ("act-d") from snapshot S, then pause A before claim.
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS, contract.Action{
		ActionID: "act-a", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
	}, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction act-a: %v", err)
	}
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS, contract.Action{
		ActionID: "act-d", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-d"}},
	}, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction act-d: %v", err)
	}

	// (a) Same-digest unrelated action [D rejected] must settle D only, preserving A intact.
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS,
		Actions:        []evidence.ActionView{{ActionID: "act-d", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	if cErr := ctrl.AuthorizeAction(ctx, snapC.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapC.SwarmID}, contract.Action{
		ActionID: "act-c-after-d", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-c"}},
	}, contract.LiveRevisionState{}); cErr != nil {
		t.Fatalf("expected task-c authorized after act-d rejected, got %v", cErr)
	}
	mgr.ReleaseMeshActionEnvelopes(snapC.SwarmID, "act-c-after-d")

	bAfterUnrelated := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-same-digest", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(bAfterUnrelated, contract.ErrIncompatibleActions) {
		t.Fatalf("same-digest unrelated [D rejected] must NOT drop named reservation act-a; got B err=%v", bAfterUnrelated)
	}

	// (b) Empty-status action for A (and ApplyPending) with matching SnapshotDigest must preserve A intact.
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS,
		Actions:        []evidence.ActionView{{ActionID: "act-a", Kind: contract.ActionAssignMember, Status: ""}},
	})
	bAfterEmpty := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-empty-status", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(bAfterEmpty, contract.ErrIncompatibleActions) {
		t.Fatalf("empty-status action for act-a must NOT drop reservation; got B err=%v", bAfterEmpty)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS,
		Actions:        []evidence.ActionView{{ActionID: "act-a", Kind: contract.ActionAssignMember, Status: contract.ApplyPending}},
	})
	bAfterPending := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-pending-status", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{})
	if !errors.Is(bAfterPending, contract.ErrIncompatibleActions) {
		t.Fatalf("ApplyPending action for act-a must NOT drop reservation; got B err=%v", bAfterPending)
	}

	// (c1) Explicit matching terminal outcome for act-a releases reservation cleanly.
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS,
		Actions:        []evidence.ActionView{{ActionID: "act-a", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	if bAfterTerminal := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-after-a-rejected", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); bAfterTerminal != nil {
		t.Fatalf("expected task-b authorized after explicit act-a terminal rejection, got %v", bAfterTerminal)
	}
	mgr.ReleaseMeshActionEnvelopes(snapB.SwarmID, "act-b-after-a-rejected")

	// (c2) Live claim handoff: re-authorize act-a2 from S, verify same-digest + empty-status
	// keep it intact until ClaimTask + live index handoff, then terminal task clears B.
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS, contract.Action{
		ActionID: "act-a2", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
	}, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction act-a2: %v", err)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS,
		Actions:        []evidence.ActionView{{ActionID: "act-d2", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS,
		Actions:        []evidence.ActionView{{ActionID: "act-a2", Kind: contract.ActionAssignMember, Status: ""}},
	})
	if bBeforeClaim := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-before-claim", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); !errors.Is(bBeforeClaim, contract.ErrIncompatibleActions) {
		t.Fatalf("expected task-b blocked before claim handoff, got %v", bBeforeClaim)
	}

	mgr.localActive.Release("swm-named-hold", "conv-named-hold-2", "conv-named-hold-2")

	leaveA2 := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w-named-a", Role: RoleWorker, Brief: "worker a", StartParked: true, Workspace: WorkspaceInherit,
	}); err != nil {
		t.Fatalf("SpawnMember A: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task-a", Assignee: "w-named-a",
	}); err != nil {
		t.Fatalf("ClaimTask A: %v", err)
	}
	leaveA2()
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{SnapshotDigest: digestS, NoChangeReason: contract.ReasonNoChange})

	st := meshSchedulerStateForManager(mgr)
	st.mu.Lock()
	_, stillPending := st.pendingEnvs[pendingEnvKey(snapA.SwarmID, "task-a")]
	st.mu.Unlock()
	if stillPending {
		t.Fatal("expected pending reservation for task-a handed off to live swarmEnvelopes on ClaimTask")
	}
	if bWhileActive := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-while-active", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); !errors.Is(bWhileActive, contract.ErrIncompatibleActions) {
		t.Fatalf("expected task-b blocked while live task-a is active, got %v", bWhileActive)
	}

	leaveA3 := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.CancelTask(CancelTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task-a", Reason: "terminal handoff check",
	}); err != nil {
		t.Fatalf("CancelTask A: %v", err)
	}
	leaveA3()
	mgr.RefreshMeshEnvelopeIndex()
	if bAfterLiveTerminal := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-after-live-terminal", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); bAfterLiveTerminal != nil {
		t.Fatalf("expected task-b authorized after live task-a settled terminal, got %v", bAfterLiveTerminal)
	}
}

func makeSnapshotVariantWithDigest(t *testing.T, swarmID, snapID, triggerID string) (contract.DecisionSnapshot, string) {
	t.Helper()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
	snap.SwarmID = swarmID
	snap.RootSwarmID = swarmID
	snap.SnapshotID = snapID
	snap.TriggerEventID = triggerID
	digest, err := snap.CanonicalDigest()
	if err != nil || digest == "" {
		t.Fatalf("CanonicalDigest(%s/%s) failed: digest=%q err=%v", swarmID, snapID, digest, err)
	}
	return snap, digest
}

func TestTurnLoopMeshEager_HistoricalOutboxRejectionAndTokenGuard(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 2)
	mgr.SetMeshDefaultRepo("nectere")

	now := time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	clk := contract.NewFakeClock(now, "boot-hist-outbox-guard")
	wrapped := WrapMeshEagerTurnLoopConfig(mgr, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-hist-guard.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   2,
	}, WithMeshMaxTurn1Fanout(2))
	ctrl, err := mgr.EnableTurnLoop(ctx, wrapped)
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	for _, conv := range []string{"conv-hist-hold-1", "conv-hist-hold-2"} {
		if !mgr.localActive.TryAcquire("swm-hist-hold", conv, conv, 2) {
			t.Fatalf("TryAcquire(%s) failed", conv)
		}
		c := conv
		t.Cleanup(func() { mgr.localActive.Release("swm-hist-hold", c, c) })
	}

	snapA, coordA := initTestSwarmForTurnLoop(t, mgr, "hist-a", false)
	leaveA := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "task-a", Purpose: "Own src/**", OwnedPaths: []string{"src/**"},
	}); err != nil {
		t.Fatalf("CreateTask A: %v", err)
	}
	leaveA()

	snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "hist-b", false)
	leaveB := ctrl.enterActuation(snapB.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "task-b", Purpose: "Overlap src/a.go", OwnedPaths: []string{"src/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}
	leaveB()
	mgr.RefreshMeshEnvelopeIndex()

	assertBBlocked := func(label string) {
		t.Helper()
		bErr := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
			ActionID: "act-b-" + label, Kind: contract.ActionAssignMember,
			Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
		}, contract.LiveRevisionState{})
		if !errors.Is(bErr, contract.ErrIncompatibleActions) {
			t.Fatalf("%s: expected overlapping task-b blocked, got %v", label, bErr)
		}
	}

	outbox := ctrl.svc.Outbox()
	commitOutbox := func(src contract.EventSource, decID string, snap contract.DecisionSnapshot, digest string, act contract.Action) {
		t.Helper()
		batch := contract.DecisionBatch{
			DecisionID:     decID,
			SnapshotID:     snap.SnapshotID,
			SnapshotDigest: digest,
			TriggerEventID: snap.TriggerEventID,
			SwarmID:        snap.SwarmID,
			PolicyVersion:  "test/v1",
			Actions:        []contract.Action{act},
		}
		if _, _, cErr := outbox.CommitDecisionAndOutbox(ctx, src, snap.TriggerEventID, snap, batch, []contract.Action{act}, 0, "", now); cErr != nil {
			t.Fatalf("CommitDecisionAndOutbox(%s): %v", decID, cErr)
		}
	}

	snapS2, digestS2 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s2", "ev-s2")
	snapS3, digestS3 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s3", "ev-s3")
	snapS4, digestS4 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s4", "ev-s4")
	snapS4u, digestS4u := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s4u", "ev-s4u")
	snapS4b, digestS4b := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s4b", "ev-s4b")
	snapS4r, digestS4r := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s4r", "ev-s4r")
	snapS5, digestS5 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s5", "ev-s5")

	// (a) Historical rejected A under S1 must NOT release newly reserved A under S2 (for both
	// unredacted and redacted ActionIDs) when S2 has empty/pending/omitted status and no outbox row yet.
	for _, tc := range []struct {
		name  string
		actID string
		decID string
	}{
		{name: "unredacted", actID: "act-reuse-a", decID: "dec-s1-unred"},
		{name: "redacted", actID: "elastic-expand-snap-swm-20261224-123456", decID: "dec-s1-red"},
	} {
		act := contract.Action{
			ActionID: tc.actID, Kind: contract.ActionAssignMember,
			Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
		}
		s1, d1 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s1-"+tc.name, "ev-s1-"+tc.name)
		commitOutbox(contract.SourceDriver, tc.decID, s1, d1, act)
		if err := outbox.RecordActionOutcome(ctx, contract.ActionResult{
			DecisionID: tc.decID, ActionID: tc.actID, Status: contract.ApplyRejected, Reason: contract.ReasonNoChange, RecordedAt: now,
		}, now); err != nil {
			t.Fatalf("%s RecordActionOutcome: %v", tc.name, err)
		}

		if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS2, act, contract.LiveRevisionState{}); err != nil {
			t.Fatalf("%s AuthorizeAction S2: %v", tc.name, err)
		}
		// Empty status, explicit pending, omitted status under S2, and stale S1 rejection must all preserve S2.
		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: digestS2,
			Actions:        []evidence.ActionView{{ActionID: tc.actID, Kind: contract.ActionAssignMember, Status: ""}},
		})
		assertBBlocked(tc.name + "-s2-empty")

		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: digestS2,
			Actions:        []evidence.ActionView{{ActionID: tc.actID, Kind: contract.ActionAssignMember, Status: contract.ApplyPending}},
		})
		assertBBlocked(tc.name + "-s2-pending")

		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: digestS2,
			Card:           contract.DecisionCard{DecisionID: projectedDecisionID(tc.decID)},
			Actions:        []evidence.ActionView{{ActionID: "act-1", Kind: contract.ActionAssignMember, Status: contract.ApplyPending}},
		})
		assertBBlocked(tc.name + "-s2-omitted")

		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: d1,
			Card:           contract.DecisionCard{DecisionID: projectedDecisionID(tc.decID)},
			Actions:        []evidence.ActionView{{ActionID: tc.actID, Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
		})
		assertBBlocked(tc.name + "-stale-s1-reject")

		// Even reusing the same ActionID under S1 itself after S1's decision is already terminal must fail closed.
		mgr.ReleaseMeshActionEnvelopes(snapA.SwarmID, tc.actID)
		if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, s1, act, contract.LiveRevisionState{}); err != nil {
			t.Fatalf("%s AuthorizeAction S1 reuse: %v", tc.name, err)
		}
		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: d1,
			Card:           contract.DecisionCard{DecisionID: projectedDecisionID(tc.decID)},
			Actions:        []evidence.ActionView{{ActionID: tc.actID, Kind: contract.ActionAssignMember, Status: contract.ApplyPending}},
		})
		assertBBlocked(tc.name + "-s1-reuse-pending")
		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: d1,
			Card:           contract.DecisionCard{DecisionID: projectedDecisionID(tc.decID)},
			Actions:        []evidence.ActionView{{ActionID: "act-1", Kind: contract.ActionAssignMember, Status: contract.ApplyPending}},
		})
		assertBBlocked(tc.name + "-s1-reuse-omitted")
		// Historical terminal outbox decision dec-s1 cannot release an unbound later reuse under S1 either.
		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: d1,
			Card:           contract.DecisionCard{DecisionID: projectedDecisionID(tc.decID)},
			Actions:        []evidence.ActionView{{ActionID: tc.actID, Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
		})
		assertBBlocked(tc.name + "-s1-reuse-historical-explicit-reject")
		mgr.ReleaseMeshActionEnvelopes(snapA.SwarmID, tc.actID)
	}

	// (b) Bound redacted ActionID under S3: explicit ApplyPending is never overwritten by terminal outbox,
	// while a matching redacted TurnDetail (omitting raw ActionID) DOES settle once D3 is terminal.
	redActID := "elastic-expand-snap-swm-20261224-999999"
	redAct := contract.Action{
		ActionID: redActID, Kind: contract.ActionExpand,
		Params: contract.ActionParams{SpawnBatchCount: 1, AssignTaskNames: []string{"task-a"}},
	}
	decS3 := "dec-s3-bound"
	commitOutbox(contract.SourceDriver, decS3, snapS3, digestS3, redAct)
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS3, redAct, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction S3 bound: %v", err)
	}
	// Still OutboxPending -> must not release (including on mismatched DecisionID).
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS3,
		Card:           contract.DecisionCard{DecisionID: projectedDecisionID(decS3)},
		Actions:        []evidence.ActionView{{ActionID: "act-1", Kind: contract.ActionExpand, Status: contract.ApplyPending}},
	})
	assertBBlocked("s3-outbox-pending")

	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS3,
		Card:           contract.DecisionCard{DecisionID: "dec-other"},
		Actions:        []evidence.ActionView{{ActionID: "act-1", Kind: contract.ActionExpand, Status: contract.ApplyPending}},
	})
	assertBBlocked("s3-wrong-decision-id")

	// Mark D3 terminal in outbox, then send explicit ApplyPending for raw ActionID -> MUST NOT overwrite explicit pending.
	if err := outbox.RecordActionOutcome(ctx, contract.ActionResult{
		DecisionID: decS3, ActionID: redActID, Status: contract.ApplyRejected, Reason: contract.ReasonNoChange, RecordedAt: now,
	}, now); err != nil {
		t.Fatalf("RecordActionOutcome D3: %v", err)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS3,
		Card:           contract.DecisionCard{DecisionID: projectedDecisionID(decS3)},
		Actions:        []evidence.ActionView{{ActionID: redActID, Kind: contract.ActionExpand, Status: contract.ApplyPending}},
	})
	assertBBlocked("s3-explicit-pending-not-overwritten")

	// Matching projected DecisionID + SnapshotDigest with redacted act-1 settles cleanly.
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS3,
		Card:           contract.DecisionCard{DecisionID: projectedDecisionID(decS3)},
		Actions:        []evidence.ActionView{{ActionID: "act-1", Kind: contract.ActionExpand, Status: contract.ApplyPending}},
	})
	if bErr := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-after-s3", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); bErr != nil {
		t.Fatalf("expected task-b authorized after bound D3 settled, got %v", bErr)
	}
	mgr.ReleaseMeshActionEnvelopes(snapB.SwarmID, "act-b-after-s3")

	// (c) Ambiguous duplicate incomplete outbox rows under S4 fail closed in BOTH settlement paths
	// (redacted act-1 pending, raw redacted explicit rejected, and unredacted explicit rejected).
	commitOutbox(contract.SourceDriver, "dec-s4-a", snapS4, digestS4, redAct)
	commitOutbox(contract.SourceExec, "dec-s4-b", snapS4, digestS4, redAct)
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS4, redAct, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction S4 ambig: %v", err)
	}
	_ = outbox.RecordActionOutcome(ctx, contract.ActionResult{
		DecisionID: "dec-s4-a", ActionID: redActID, Status: contract.ApplyRejected, Reason: contract.ReasonNoChange, RecordedAt: now,
	}, now)
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4,
		Card:           contract.DecisionCard{DecisionID: projectedDecisionID("dec-s4-a")},
		Actions:        []evidence.ActionView{{ActionID: "act-1", Kind: contract.ActionExpand, Status: contract.ApplyPending}},
	})
	assertBBlocked("s4-ambiguous-redacted-outbox-fail-closed")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4,
		Card:           contract.DecisionCard{DecisionID: projectedDecisionID("dec-s4-a")},
		Actions:        []evidence.ActionView{{ActionID: redActID, Kind: contract.ActionExpand, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4-ambiguous-raw-explicit-reject-fail-closed")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4,
		Actions:        []evidence.ActionView{{ActionID: redActID, Kind: contract.ActionExpand, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4-ambiguous-raw-missing-card-fail-closed")
	mgr.ReleaseMeshActionEnvelopes(snapA.SwarmID, redActID)

	// (c2) Unredacted ambiguous duplicate pending decisions under S4u must also fail closed.
	unredAmbigAct := contract.Action{
		ActionID: "act-a", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
	}
	commitOutbox(contract.SourceDriver, "dec-s4u-a", snapS4u, digestS4u, unredAmbigAct)
	commitOutbox(contract.SourceExec, "dec-s4u-b", snapS4u, digestS4u, unredAmbigAct)
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS4u, unredAmbigAct, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction S4u ambig: %v", err)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4u,
		Card:           contract.DecisionCard{DecisionID: "dec-s4u-a"},
		Actions:        []evidence.ActionView{{ActionID: "act-a", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4u-ambiguous-unredacted-explicit-reject-fail-closed")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4u,
		Actions:        []evidence.ActionView{{ActionID: "act-a", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4u-ambiguous-unredacted-missing-card-fail-closed")
	mgr.ReleaseMeshActionEnvelopes(snapA.SwarmID, "act-a")

	// (c3) Uniquely bound unredacted action requires matching nonempty Card.DecisionID and SnapshotDigest.
	unredBoundAct := contract.Action{
		ActionID: "act-s4-bound", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
	}
	commitOutbox(contract.SourceDriver, "dec-s4b-only", snapS4b, digestS4b, unredBoundAct)
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS4b, unredBoundAct, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction S4b bound: %v", err)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4b,
		Actions:        []evidence.ActionView{{ActionID: "act-s4-bound", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4b-bound-missing-card-id")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4b,
		Card:           contract.DecisionCard{DecisionID: "dec-wrong"},
		Actions:        []evidence.ActionView{{ActionID: "act-s4-bound", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4b-bound-wrong-card-id")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS2,
		Card:           contract.DecisionCard{DecisionID: "dec-s4b-only"},
		Actions:        []evidence.ActionView{{ActionID: "act-s4-bound", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4b-bound-wrong-digest")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		Card:    contract.DecisionCard{DecisionID: "dec-s4b-only"},
		Actions: []evidence.ActionView{{ActionID: "act-s4-bound", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4b-bound-missing-digest")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4b,
		Card:           contract.DecisionCard{DecisionID: "dec-s4b-only"},
		Actions:        []evidence.ActionView{{ActionID: "act-s4-bound", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	if bErr := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-after-s4b", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); bErr != nil {
		t.Fatalf("expected task-b authorized after matching bound dec-s4b-only rejection, got %v", bErr)
	}
	mgr.ReleaseMeshActionEnvelopes(snapB.SwarmID, "act-b-after-s4b")

	// (c4) Uniquely bound redacted action also rejects wrong/missing card ID on explicit raw outcome,
	// and settles only on matching nonempty decision identity.
	decS4r := "dec:swm-20261224-s4r-only"
	commitOutbox(contract.SourceDriver, decS4r, snapS4r, digestS4r, redAct)
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS4r, redAct, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction S4r bound: %v", err)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4r,
		Actions:        []evidence.ActionView{{ActionID: redActID, Kind: contract.ActionExpand, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4r-bound-raw-missing-card-id")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4r,
		Card:           contract.DecisionCard{DecisionID: projectedDecisionID("dec:swm-20261224-wrong")},
		Actions:        []evidence.ActionView{{ActionID: redActID, Kind: contract.ActionExpand, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s4r-bound-raw-wrong-card-id")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS4r,
		Card:           contract.DecisionCard{DecisionID: projectedDecisionID(decS4r)},
		Actions:        []evidence.ActionView{{ActionID: redActID, Kind: contract.ActionExpand, Status: contract.ApplyRejected}},
	})
	if bErr := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-after-s4r", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); bErr != nil {
		t.Fatalf("expected task-b authorized after matching bound decS4r raw rejection, got %v", bErr)
	}
	mgr.ReleaseMeshActionEnvelopes(snapB.SwarmID, "act-b-after-s4r")

	// (d) Conflicting duplicate ActionViews in a single TurnDetail fail closed.
	tokAct := contract.Action{
		ActionID: "act-tok", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
	}
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS5, tokAct, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction act-tok: %v", err)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS5,
		Actions: []evidence.ActionView{
			{ActionID: "act-tok", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected},
			{ActionID: "act-tok", Kind: contract.ActionAssignMember, Status: contract.ApplyPending},
		},
	})
	assertBBlocked("s5-dup-conflict-actions")

	// (e) Off-lock replacement reservation (new token) is NOT deleted by an in-flight settle that observed tok1.
	st := meshSchedulerStateForManager(mgr)
	key := pendingEnvKey(snapA.SwarmID, "task-a")
	st.mu.Lock()
	tok1 := st.pendingEnvs[key].Token
	var tok2 uint64
	swapped := false
	st.beforeSettleEnvelopeUpdate = func(sid string) {
		if sid != snapA.SwarmID || swapped {
			return
		}
		swapped = true
		mgr.ReleaseMeshActionEnvelopes(snapA.SwarmID, "act-tok")
		if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS5, tokAct, contract.LiveRevisionState{}); err != nil {
			t.Errorf("replacement AuthorizeAction failed: %v", err)
		}
		st.mu.Lock()
		tok2 = st.pendingEnvs[key].Token
		st.mu.Unlock()
	}
	st.mu.Unlock()
	t.Cleanup(func() {
		st.mu.Lock()
		st.beforeSettleEnvelopeUpdate = nil
		st.mu.Unlock()
	})
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS5,
		Actions:        []evidence.ActionView{{ActionID: "act-tok", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	if tok2 == 0 || tok2 == tok1 {
		t.Fatalf("expected distinct replacement token, got tok1=%d tok2=%d", tok1, tok2)
	}
	assertBBlocked("s5-replacement-token-preserved")

	// (f) Dispatch helpers HandoffMeshEnvelope/ReleaseMeshEnvelope reject token=0 and never delete authorizer reservations.
	mgr.HandoffMeshEnvelope(snapA.SwarmID, "task-a", 0)
	assertBBlocked("handoff-zero-authorizer")
	mgr.HandoffMeshEnvelope(snapA.SwarmID, "task-a", tok2)
	assertBBlocked("handoff-tok-authorizer")
	mgr.ReleaseMeshEnvelope(snapA.SwarmID, "task-a", 0)
	assertBBlocked("release-zero-authorizer")
	mgr.ReleaseMeshEnvelope(snapA.SwarmID, "task-a", tok2)
	assertBBlocked("release-tok-authorizer")
	mgr.ReleaseMeshActionEnvelopes(snapA.SwarmID, "act-tok")

	// Dispatch reservation ignores token=0 and releases only on matching nonzero dispatch token.
	dispTok, conf, rErr := mgr.ReserveMeshEnvelope(ctx, snapA.SwarmID, "task-a", "", meshbalance.DisjointPathEnvelope{
		SwarmID: snapA.SwarmID, Repo: "nectere", OwnedPaths: []string{"src/**"},
	})
	if rErr != nil || conf.Conflict || dispTok == 0 {
		t.Fatalf("ReserveMeshEnvelope dispatch: tok=%d conf=%+v err=%v", dispTok, conf, rErr)
	}
	mgr.ReleaseMeshEnvelope(snapA.SwarmID, "task-a", 0)
	assertBBlocked("release-zero-dispatch")
	mgr.HandoffMeshEnvelope(snapA.SwarmID, "task-a", 0)
	assertBBlocked("handoff-zero-dispatch")
	mgr.ReleaseMeshEnvelope(snapA.SwarmID, "task-a", dispTok)
	if bErr := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-after-disp-release", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); bErr != nil {
		t.Fatalf("expected task-b authorized after matching nonzero dispatch release, got %v", bErr)
	}
	mgr.ReleaseMeshActionEnvelopes(snapB.SwarmID, "act-b-after-disp-release")

	// (g) Ambiguous unredacted reservation still hands off cleanly via live ClaimTask -> active -> terminal.
	snapS6, digestS6 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-s6", "ev-s6")
	commitOutbox(contract.SourceDriver, "dec-s6-a", snapS6, digestS6, unredAmbigAct)
	commitOutbox(contract.SourceExec, "dec-s6-b", snapS6, digestS6, unredAmbigAct)
	if err := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, snapS6, unredAmbigAct, contract.LiveRevisionState{}); err != nil {
		t.Fatalf("AuthorizeAction S6 ambig: %v", err)
	}
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: digestS6,
		Card:           contract.DecisionCard{DecisionID: "dec-s6-a"},
		Actions:        []evidence.ActionView{{ActionID: "act-a", Kind: contract.ActionAssignMember, Status: contract.ApplyRejected}},
	})
	assertBBlocked("s6-ambig-before-handoff")
	mgr.localActive.Release("swm-hist-hold", "conv-hist-hold-2", "conv-hist-hold-2")
	leaveA2 := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w-hist-a", Role: RoleWorker, Brief: "worker a", StartParked: true, Workspace: WorkspaceInherit,
	}); err != nil {
		t.Fatalf("SpawnMember A: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task-a", Assignee: "w-hist-a",
	}); err != nil {
		t.Fatalf("ClaimTask A: %v", err)
	}
	leaveA2()
	mgr.RefreshMeshEnvelopeIndex()
	assertBBlocked("s6-ambig-handed-off-active")
	leaveA3 := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.CancelTask(CancelTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task-a", Reason: "terminal after ambig handoff",
	}); err != nil {
		t.Fatalf("CancelTask A: %v", err)
	}
	leaveA3()
	mgr.RefreshMeshEnvelopeIndex()
	if bErr := ctrl.AuthorizeAction(ctx, snapB.SwarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: snapB.SwarmID}, contract.Action{
		ActionID: "act-b-after-s6-terminal", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-b"}},
	}, contract.LiveRevisionState{}); bErr != nil {
		t.Fatalf("expected task-b authorized after live handoff + terminal task-a, got %v", bErr)
	}
}

func TestTurnLoopMeshEager_ResolveSpeculativeWinnerRejectsNonAcceptedAndPreservesSibling(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 4)

	coordConv := "conv-coord-spec-reject"
	autoDisp := false
	repoDir := initTestGitRepo(t, "pkg/spec/x.go")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "spec-reject-winner", GoalPurpose: "Ensure non-accepted winner never cancels live sibling",
		CoordinatorConvID: coordConv, AutoDispatch: &autoDisp, AutoSettle: false, WorkspaceURIs: []string{repoDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	for _, wn := range []string{"w-arm-1", "w-arm-2"} {
		ws := WorkspaceInherit
		if wn == "w-arm-2" {
			ws = WorkspaceWorktree
		}
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: wn, Role: RoleWorker, Brief: "arm worker", StartParked: true, Workspace: ws,
		}); err != nil {
			t.Fatalf("SpawnMember %s: %v", wn, err)
		}
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "arm-1", Purpose: "Primary arm", OwnedPaths: []string{"pkg/spec/x.go"}},
		{Name: "arm-2", Purpose: "Sibling arm", OwnedPaths: []string{"pkg/spec/x.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	ls, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	if err := mgr.lockHydrated(ls); err != nil {
		t.Fatalf("lockHydrated: %v", err)
	}
	tasks := ls.aggregate.Tasks()
	tasks["arm-1"].SpeculativeGroup = "grp-race"
	tasks["arm-1"].SpeculativeAttemptID = "attempt-1"
	tasks["arm-2"].SpeculativeGroup = "grp-race"
	tasks["arm-2"].SpeculativeAttemptID = "attempt-2"
	ls.aggregate.RestoreTasks(tasks, ls.aggregate.TaskOrder())
	ls.dirtySet.MarkTask("arm-1")
	ls.dirtySet.MarkTask("arm-2")
	_ = ls.flushDirtyLocked()
	ls.mu.Unlock()

	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "arm-1", Assignee: "w-arm-1"}); err != nil {
		t.Fatalf("ClaimTask arm-1: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "arm-2", Assignee: "w-arm-2"}); err != nil {
		t.Fatalf("ClaimTask arm-2: %v", err)
	}

	// Active (not yet reported/reviewed/accepted) winner must be rejected without cancelling arm-2.
	if _, err := mgr.ResolveSpeculativeWinner(ctx, snap.SwarmID, coordConv, "arm-1", "premature"); err == nil {
		t.Fatal("expected error resolving active (non-accepted) arm-1 as winner")
	}
	mid, _ := mgr.GetSwarm(snap.SwarmID)
	if mid.Tasks["arm-1"].Status != TaskStatusActive || mid.Tasks["arm-2"].Status != TaskStatusActive {
		t.Fatalf("expected both arms active after rejected resolve, got arm-1=%s arm-2=%s", mid.Tasks["arm-1"].Status, mid.Tasks["arm-2"].Status)
	}

	// Cancel arm-1, then call ResolveSpeculativeWinner on cancelled arm-1 -> must fail and preserve sole active arm-2.
	if _, err := mgr.CancelTask(CancelTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "arm-1", Reason: "failed attempt"}); err != nil {
		t.Fatalf("CancelTask arm-1: %v", err)
	}
	if _, err := mgr.ResolveSpeculativeWinner(ctx, snap.SwarmID, coordConv, "arm-1", "stale winner call"); err == nil {
		t.Fatal("expected error resolving cancelled arm-1 as winner")
	}
	after, _ := mgr.GetSwarm(snap.SwarmID)
	if after.Tasks["arm-2"].Status != TaskStatusActive {
		t.Fatalf("sole active sibling arm-2 must survive cancelled winner resolve, got %s", after.Tasks["arm-2"].Status)
	}

	// Even if SpeculativeWinner flag were somehow set on cancelled arm-1, CleanupSpeculativeLosers must not cancel arm-2.
	if err := mgr.lockHydrated(ls); err != nil {
		t.Fatalf("lockHydrated: %v", err)
	}
	t2 := ls.aggregate.Tasks()
	t2["arm-1"].SpeculativeWinner = true
	ls.aggregate.RestoreTasks(t2, ls.aggregate.TaskOrder())
	ls.mu.Unlock()
	cleanRes, err := mgr.CleanupSpeculativeLosers(ctx, snap.SwarmID, coordConv, "sweep")
	if err != nil {
		t.Fatalf("CleanupSpeculativeLosers: %v", err)
	}
	if len(cleanRes.CancelledLosers) != 0 {
		t.Fatalf("expected 0 cancelled losers without accepted winner, got %+v", cleanRes)
	}
	afterSweep, _ := mgr.GetSwarm(snap.SwarmID)
	if afterSweep.Tasks["arm-2"].Status != TaskStatusActive {
		t.Fatalf("sole active sibling arm-2 must survive sweep without accepted winner, got %s", afterSweep.Tasks["arm-2"].Status)
	}
}

func TestTurnLoopMeshEager_StaleRebaseAndDispatchedRecovery(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, dir := newTurnLoopTestManager(t, 2)
	mgr.SetMeshDefaultRepo("nectere")

	now := time.Date(2026, 12, 24, 19, 0, 0, 0, time.UTC)
	clk := contract.NewFakeClock(now, "boot-stale-rebase-recovery")
	wrapped := WrapMeshEagerTurnLoopConfig(mgr, TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-stale-rebase.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   2,
	}, WithMeshMaxTurn1Fanout(2))
	ctrl, err := mgr.EnableTurnLoop(ctx, wrapped)
	if err != nil {
		t.Fatalf("EnableTurnLoop: %v", err)
	}

	for _, conv := range []string{"conv-sr-hold-1", "conv-sr-hold-2"} {
		if !mgr.localActive.TryAcquire("swm-sr-hold", conv, conv, 2) {
			t.Fatalf("TryAcquire(%s) failed", conv)
		}
		c := conv
		t.Cleanup(func() { mgr.localActive.Release("swm-sr-hold", c, c) })
	}

	snapA, coordA := initTestSwarmForTurnLoop(t, mgr, "sr-a", false)
	leaveA := ctrl.enterActuation(snapA.SwarmID)
	if _, err := mgr.CreateTasksBatch(snapA.SwarmID, coordA, []CreateTaskRequest{
		{Name: "task-a", Purpose: "Own src/**", OwnedPaths: []string{"src/**"}},
		{Name: "task-d", Purpose: "Own docs/**", OwnedPaths: []string{"docs/**"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch A: %v", err)
	}
	leaveA()

	snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "sr-b", false)
	leaveB := ctrl.enterActuation(snapB.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "task-b", Purpose: "Overlap src/a.go", OwnedPaths: []string{"src/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}
	leaveB()

	snapC, coordC := initTestSwarmForTurnLoop(t, mgr, "sr-c", false)
	leaveC := ctrl.enterActuation(snapC.SwarmID)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapC.SwarmID, CallerConvID: coordC, Name: "task-c", Purpose: "Overlap docs/guide.md", OwnedPaths: []string{"docs/guide.md"},
	}); err != nil {
		t.Fatalf("CreateTask C: %v", err)
	}
	leaveC()
	mgr.RefreshMeshEnvelopeIndex()

	outbox := ctrl.svc.Outbox()
	st := meshSchedulerStateForManager(mgr)
	envB := meshbalance.DisjointPathEnvelope{SwarmID: snapB.SwarmID, Repo: "nectere", OwnedPaths: []string{"src/a.go"}}
	envC := meshbalance.DisjointPathEnvelope{SwarmID: snapC.SwarmID, Repo: "nectere", OwnedPaths: []string{"docs/guide.md"}}

	commitOutbox := func(src contract.EventSource, decID string, snap contract.DecisionSnapshot, digest string, act contract.Action) {
		t.Helper()
		batch := contract.DecisionBatch{
			DecisionID:     decID,
			SnapshotID:     snap.SnapshotID,
			SnapshotDigest: digest,
			TriggerEventID: snap.TriggerEventID,
			SwarmID:        snap.SwarmID,
			PolicyVersion:  "test/v1",
			Actions:        []contract.Action{act},
		}
		if _, _, cErr := outbox.CommitDecisionAndOutbox(ctx, src, snap.TriggerEventID, snap, batch, []contract.Action{act}, 0, "", now); cErr != nil {
			t.Fatalf("CommitDecisionAndOutbox(%s): %v", decID, cErr)
		}
	}
	recordOutcome := func(decID, actID string, status contract.ActionApplyStatus, reason contract.ReasonCode) {
		t.Helper()
		if rErr := outbox.RecordActionOutcome(ctx, contract.ActionResult{
			DecisionID: decID, ActionID: actID, Status: status, Reason: reason, RecordedAt: now,
		}, now); rErr != nil {
			t.Fatalf("RecordActionOutcome(%s, %s): %v", decID, status, rErr)
		}
	}
	assertAuthBlocked := func(label, swarmID, taskName string) {
		t.Helper()
		aErr := ctrl.AuthorizeAction(ctx, swarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: swarmID}, contract.Action{
			ActionID: "act-chk-" + label, Kind: contract.ActionAssignMember,
			Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{taskName}},
		}, contract.LiveRevisionState{})
		if !errors.Is(aErr, contract.ErrIncompatibleActions) {
			t.Fatalf("%s: expected %s blocked, got %v", label, taskName, aErr)
		}
	}
	assertAuthAllowed := func(label, swarmID, taskName string) {
		t.Helper()
		aid := "act-ok-" + label
		if aErr := ctrl.AuthorizeAction(ctx, swarmID, contract.RoleCoordinator, contract.DecisionSnapshot{SwarmID: swarmID}, contract.Action{
			ActionID: aid, Kind: contract.ActionAssignMember,
			Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{taskName}},
		}, contract.LiveRevisionState{}); aErr != nil {
			t.Fatalf("%s: expected %s allowed, got %v", label, taskName, aErr)
		}
		mgr.ReleaseMeshActionEnvelopes(swarmID, aid)
	}
	readPending := func(swarmID, taskName string) (pendingEnvelopeEntry, bool) {
		st.mu.Lock()
		defer st.mu.Unlock()
		pe, ok := st.pendingEnvs[pendingEnvKey(swarmID, taskName)]
		return pe, ok
	}

	// (1) Stale rebase & terminal settlement for both unredacted and redacted ActionIDs,
	// contrasting strictly-OutboxStale AuthorizeAction pruning with OnDecision / ReserveMeshEnvelope
	// pruning while preserving still-pending bound D3.
	for _, tc := range []struct {
		name  string
		actID string
		kind  contract.ActionKind
		red   bool
	}{
		{name: "unred", actID: "act-sr-a", kind: contract.ActionAssignMember, red: false},
		{name: "red", actID: "elastic-expand-snap-swm-20261224-777777", kind: contract.ActionExpand, red: true},
	} {
		params := contract.ActionParams{AssignTaskNames: []string{"task-a"}}
		if tc.kind == contract.ActionExpand {
			params.SpawnBatchCount = 1
		} else {
			params.ReuseIdleCount = 1
		}
		actA := contract.Action{ActionID: tc.actID, Kind: tc.kind, Params: params}

		// OutboxStale D1 is pruned strictly by AuthorizeAction so rebased D2 succeeds without
		// self-rejecting (pending_dispatch_exists), and D2 keeps blocking overlapping task-b.
		s1, d1 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-"+tc.name+"-1", "ev-"+tc.name+"-1")
		s2, d2 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-"+tc.name+"-2", "ev-"+tc.name+"-2")
		dec1 := "dec-" + tc.name + "-1"
		dec2 := "dec-" + tc.name + "-2"
		commitOutbox(contract.SourceDriver, dec1, s1, d1, actA)
		if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, s1, actA, contract.LiveRevisionState{}); aErr != nil {
			t.Fatalf("%s AuthorizeAction D1: %v", tc.name, aErr)
		}
		assertAuthBlocked(tc.name+"-d1-pending", snapB.SwarmID, "task-b")

		recordOutcome(dec1, tc.actID, contract.ApplyStale, contract.ReasonStaleDemandRevision)
		commitOutbox(contract.SourceDriver, dec2, s2, d2, actA)
		if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, s2, actA, contract.LiveRevisionState{}); aErr != nil {
			t.Fatalf("%s rebased AuthorizeAction D2 after D1 ApplyStale failed: %v", tc.name, aErr)
		}
		pe2, ok := readPending(snapA.SwarmID, "task-a")
		if !ok || !pe2.OutboxBound || pe2.OutboxAmbig || pe2.DecisionID != dec2 {
			t.Fatalf("%s expected pending entry rebound to %s, got ok=%v pe=%+v", tc.name, dec2, ok, pe2)
		}
		assertAuthBlocked(tc.name+"-d2-active", snapB.SwarmID, "task-b")

		// Unrelated OnDecision does NOT clear still-pending D2; marking D2 ApplyStale lets
		// cross-swarm AuthorizeAction proceed directly (ErrRebaseLimitExceeded path).
		_, dUnrel := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-"+tc.name+"-unrel", "ev-"+tc.name+"-unrel")
		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: dUnrel,
			Card:           contract.DecisionCard{DecisionID: "dec-unrel-" + tc.name},
			Actions:        []evidence.ActionView{{ActionID: tc.actID, Kind: tc.kind, Status: contract.ApplyPending}},
		})
		assertAuthBlocked(tc.name+"-d2-survives-unrel", snapB.SwarmID, "task-b")
		recordOutcome(dec2, tc.actID, contract.ApplyStale, contract.ReasonStaleDemandRevision)
		assertAuthAllowed(tc.name+"-d2-stale-clears-b", snapB.SwarmID, "task-b")

		// OutboxRejected D1 is NOT pruned by AuthorizeAction alone (strictly OutboxStale),
		// but IS cleared by an unrelated D2 OnDecision (even carrying [actID pending]) while
		// still-pending bound D3 on task-d remains blocked.
		s1r, d1r := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-"+tc.name+"-1r", "ev-"+tc.name+"-1r")
		s3, d3 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-"+tc.name+"-3", "ev-"+tc.name+"-3")
		dec1r := "dec-" + tc.name + "-1r"
		dec3 := "dec-" + tc.name + "-3"
		actD := contract.Action{
			ActionID: "act-sr-d-" + tc.name, Kind: contract.ActionAssignMember,
			Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-d"}},
		}
		commitOutbox(contract.SourceDriver, dec1r, s1r, d1r, actA)
		commitOutbox(contract.SourceDriver, dec3, s3, d3, actD)
		if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, s1r, actA, contract.LiveRevisionState{}); aErr != nil {
			t.Fatalf("%s AuthorizeAction D1r: %v", tc.name, aErr)
		}
		if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, s3, actD, contract.LiveRevisionState{}); aErr != nil {
			t.Fatalf("%s AuthorizeAction D3: %v", tc.name, aErr)
		}
		recordOutcome(dec1r, tc.actID, contract.ApplyRejected, contract.ReasonNoChange)
		assertAuthBlocked(tc.name+"-d1r-rejected-not-pruned-by-auth", snapB.SwarmID, "task-b")

		_, d2Other := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-"+tc.name+"-2other", "ev-"+tc.name+"-2other")
		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: d2Other,
			Card:           contract.DecisionCard{DecisionID: "dec-d2-other-" + tc.name},
			Actions:        []evidence.ActionView{{ActionID: tc.actID, Kind: tc.kind, Status: contract.ApplyPending}},
		})
		assertAuthAllowed(tc.name+"-d1r-cleared-by-d2-ondecision", snapB.SwarmID, "task-b")
		assertAuthBlocked(tc.name+"-d3-pending-stays-blocked", snapC.SwarmID, "task-c")

		// ReserveMeshEnvelope (tryReserveMeshEnvelope) keeps pending bound D3 blocked, and
		// prunes D3 once terminal with zero OnDecision (RecoverAll orphan recovery).
		if _, conf, rErr := mgr.ReserveMeshEnvelope(ctx, snapC.SwarmID, "task-c", "", envC); rErr != nil || !conf.Conflict {
			t.Fatalf("%s expected ReserveMeshEnvelope conflict while D3 pending, conf=%+v err=%v", tc.name, conf, rErr)
		}
		recordOutcome(dec3, actD.ActionID, contract.ApplyRejected, contract.ReasonNoChange)
		tokC, conf, rErr := mgr.ReserveMeshEnvelope(ctx, snapC.SwarmID, "task-c", "", envC)
		if rErr != nil || conf.Conflict || tokC == 0 {
			t.Fatalf("%s expected ReserveMeshEnvelope to prune terminal D3, tok=%d conf=%+v err=%v", tc.name, tokC, conf, rErr)
		}
		mgr.ReleaseMeshEnvelope(snapC.SwarmID, "task-c", tokC)
	}

	// Cross-swarm OnDecision clears another swarm's orphaned terminal bound entry, and
	// RunEagerMeshCycle clears a terminal bound entry directly with no OnDecision.
	actX := contract.Action{
		ActionID: "act-sr-x", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
	}
	sx1, dx1 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-sr-x1", "ev-sr-x1")
	commitOutbox(contract.SourceDriver, "dec-sr-x1", sx1, dx1, actX)
	if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, sx1, actX, contract.LiveRevisionState{}); aErr != nil {
		t.Fatalf("AuthorizeAction x1: %v", aErr)
	}
	recordOutcome("dec-sr-x1", actX.ActionID, contract.ApplyRejected, contract.ReasonNoChange)
	wrapped.OnDecision(snapC.SwarmID, evidence.TurnDetail{Card: contract.DecisionCard{DecisionID: "dec-c-cross"}})
	assertAuthAllowed("x1-cleared-by-cross-swarm-ondecision", snapB.SwarmID, "task-b")

	sx2, dx2 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-sr-x2", "ev-sr-x2")
	commitOutbox(contract.SourceDriver, "dec-sr-x2", sx2, dx2, actX)
	if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, sx2, actX, contract.LiveRevisionState{}); aErr != nil {
		t.Fatalf("AuthorizeAction x2: %v", aErr)
	}
	recordOutcome("dec-sr-x2", actX.ActionID, contract.ApplyRejected, contract.ReasonNoChange)
	if _, cycErr := mgr.RunEagerMeshCycle(ctx, snapA.SwarmID); cycErr != nil {
		t.Fatalf("RunEagerMeshCycle: %v", cycErr)
	}
	assertAuthAllowed("x2-cleared-by-eager-cycle", snapB.SwarmID, "task-b")

	// (2) OutboxDispatched crash-recovery binding (unredacted & redacted): stays bound and
	// blocked while OutboxDispatched, then clears on ApplyRejected or ApplyStale.
	for _, tc := range []struct {
		name  string
		actID string
		kind  contract.ActionKind
		red   bool
	}{
		{name: "disp-unred", actID: "act-disp-a", kind: contract.ActionAssignMember, red: false},
		{name: "disp-red", actID: "elastic-expand-snap-swm-20261224-888888", kind: contract.ActionExpand, red: true},
	} {
		params := contract.ActionParams{AssignTaskNames: []string{"task-a"}}
		if tc.kind == contract.ActionExpand {
			params.SpawnBatchCount = 1
		} else {
			params.ReuseIdleCount = 1
		}
		actA := contract.Action{ActionID: tc.actID, Kind: tc.kind, Params: params}
		sd1, dd1 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-"+tc.name+"-1", "ev-"+tc.name+"-1")
		decD1 := "dec-" + tc.name + "-1"
		commitOutbox(contract.SourceDriver, decD1, sd1, dd1, actA)
		att, mErr := outbox.MarkActionDispatched(ctx, decD1, tc.actID, now)
		if mErr != nil || att != 1 {
			t.Fatalf("%s MarkActionDispatched(1): att=%d err=%v", tc.name, att, mErr)
		}
		if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, sd1, actA, contract.LiveRevisionState{}); aErr != nil {
			t.Fatalf("%s AuthorizeAction after MarkActionDispatched: %v", tc.name, aErr)
		}
		pe, ok := readPending(snapA.SwarmID, "task-a")
		if !ok || !pe.OutboxBound || pe.OutboxAmbig || pe.DecisionID != decD1 || pe.OutboxAttempts != 1 {
			t.Fatalf("%s expected bound non-ambiguous dispatched entry (attempts=1), got ok=%v pe=%+v", tc.name, ok, pe)
		}
		// Must stay blocked while OutboxDispatched across OnDecision and ReserveMeshEnvelope.
		detailActID := tc.actID
		if tc.red {
			detailActID = "act-1"
		}
		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: dd1,
			Card:           contract.DecisionCard{DecisionID: projectedDecisionID(decD1)},
			Actions:        []evidence.ActionView{{ActionID: detailActID, Kind: tc.kind, Status: contract.ApplyPending}},
		})
		assertAuthBlocked(tc.name+"-stays-blocked-dispatched", snapB.SwarmID, "task-b")
		if _, conf, rErr := mgr.ReserveMeshEnvelope(ctx, snapB.SwarmID, "task-b", "", envB); rErr != nil || !conf.Conflict {
			t.Fatalf("%s expected ReserveMeshEnvelope conflict while OutboxDispatched, conf=%+v err=%v", tc.name, conf, rErr)
		}
		// Retry attempt + ApplyRejected clears cleanly via matching OnDecision.
		if _, mErr = outbox.MarkActionDispatched(ctx, decD1, tc.actID, now); mErr != nil {
			t.Fatalf("%s MarkActionDispatched(2): %v", tc.name, mErr)
		}
		recordOutcome(decD1, tc.actID, contract.ApplyRejected, contract.ReasonNoChange)
		detailStatus := contract.ApplyRejected
		if tc.red {
			detailStatus = contract.ApplyPending
		}
		wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
			SnapshotDigest: dd1,
			Card:           contract.DecisionCard{DecisionID: projectedDecisionID(decD1)},
			Actions:        []evidence.ActionView{{ActionID: detailActID, Kind: tc.kind, Status: detailStatus}},
		})
		assertAuthAllowed(tc.name+"-cleared-after-rejected", snapB.SwarmID, "task-b")

		// OutboxDispatched (attempts=1) -> ApplyStale clears immediately via AuthorizeAction.
		sd2, dd2 := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-"+tc.name+"-2", "ev-"+tc.name+"-2")
		decD2 := "dec-" + tc.name + "-2"
		commitOutbox(contract.SourceDriver, decD2, sd2, dd2, actA)
		if _, mErr = outbox.MarkActionDispatched(ctx, decD2, tc.actID, now); mErr != nil {
			t.Fatalf("%s MarkActionDispatched(stale): %v", tc.name, mErr)
		}
		if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, sd2, actA, contract.LiveRevisionState{}); aErr != nil {
			t.Fatalf("%s AuthorizeAction(stale): %v", tc.name, aErr)
		}
		recordOutcome(decD2, tc.actID, contract.ApplyStale, contract.ReasonStaleDemandRevision)
		assertAuthAllowed(tc.name+"-cleared-after-stale", snapB.SwarmID, "task-b")
	}

	// OutboxDispatched + OutboxPending on the same snapshot/action remains ambiguous and fails closed.
	actAmb := contract.Action{
		ActionID: "act-disp-amb", Kind: contract.ActionAssignMember,
		Params: contract.ActionParams{ReuseIdleCount: 1, AssignTaskNames: []string{"task-a"}},
	}
	sAmb, dAmb := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-disp-amb", "ev-disp-amb")
	commitOutbox(contract.SourceDriver, "dec-amb-disp", sAmb, dAmb, actAmb)
	commitOutbox(contract.SourceExec, "dec-amb-pend", sAmb, dAmb, actAmb)
	if _, mErr := outbox.MarkActionDispatched(ctx, "dec-amb-disp", actAmb.ActionID, now); mErr != nil {
		t.Fatalf("MarkActionDispatched amb: %v", mErr)
	}
	if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, sAmb, actAmb, contract.LiveRevisionState{}); aErr != nil {
		t.Fatalf("AuthorizeAction amb: %v", aErr)
	}
	peAmb, ok := readPending(snapA.SwarmID, "task-a")
	if !ok || !peAmb.OutboxAmbig || peAmb.OutboxBound {
		t.Fatalf("expected ambiguous dispatched+pending entry, got ok=%v pe=%+v", ok, peAmb)
	}
	recordOutcome("dec-amb-disp", actAmb.ActionID, contract.ApplyStale, contract.ReasonStaleDemandRevision)
	assertAuthBlocked("amb-disp-stale-stays-blocked", snapB.SwarmID, "task-b")
	wrapped.OnDecision(snapA.SwarmID, evidence.TurnDetail{
		SnapshotDigest: dAmb,
		Card:           contract.DecisionCard{DecisionID: "dec-amb-disp"},
		Actions:        []evidence.ActionView{{ActionID: actAmb.ActionID, Kind: contract.ActionAssignMember, Status: contract.ApplyStale}},
	})
	assertAuthBlocked("amb-disp-ondecision-stays-blocked", snapB.SwarmID, "task-b")
	mgr.ReleaseMeshActionEnvelopes(snapA.SwarmID, actAmb.ActionID)

	// (3) Zero-gap handoff in ReserveMeshEnvelope: when D1 reaches OutboxApplied after claiming
	// task-a (even before RefreshMeshEnvelopeIndex), pruning runs after swapEnvelopeIndexLocked so
	// overlapping task-b stays blocked by the live active task.
	sApp, dApp := makeSnapshotVariantWithDigest(t, snapA.SwarmID, "snap-sr-applied", "ev-sr-applied")
	commitOutbox(contract.SourceDriver, "dec-sr-applied", sApp, dApp, actX)
	if aErr := ctrl.AuthorizeAction(ctx, snapA.SwarmID, contract.RoleCoordinator, sApp, actX, contract.LiveRevisionState{}); aErr != nil {
		t.Fatalf("AuthorizeAction applied: %v", aErr)
	}
	mgr.localActive.Release("swm-sr-hold", "conv-sr-hold-2", "conv-sr-hold-2")
	leaveA2 := ctrl.enterActuation(snapA.SwarmID)
	if _, sErr := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w-sr-a", Role: RoleWorker, Brief: "worker a", StartParked: true, Workspace: WorkspaceInherit,
	}); sErr != nil {
		t.Fatalf("SpawnMember w-sr-a: %v", sErr)
	}
	if _, cErr := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "task-a", Assignee: "w-sr-a",
	}); cErr != nil {
		t.Fatalf("ClaimTask task-a: %v", cErr)
	}
	leaveA2()
	recordOutcome("dec-sr-applied", actX.ActionID, contract.ApplyApplied, contract.ReasonNoChange)
	if _, conf, rErr := mgr.ReserveMeshEnvelope(ctx, snapB.SwarmID, "task-b", "", envB); rErr != nil || !conf.Conflict {
		t.Fatalf("expected ReserveMeshEnvelope conflict against live active task-a after OutboxApplied, conf=%+v err=%v", conf, rErr)
	}
}
