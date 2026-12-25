package swarm

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type remoteDispatchCountingStub struct {
	gatedMeshPeerStub
	remoteDispatched atomic.Int32
	dispatchedCh     chan struct{}
}

func (s *remoteDispatchCountingStub) DispatchRemoteTask(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ []string) error {
	s.remoteDispatched.Add(1)
	if s.dispatchedCh != nil {
		select {
		case s.dispatchedCh <- struct{}{}:
		default:
		}
	}
	return nil
}

func seedMeshPeerSlotsForTest(t *testing.T, mgr *Manager, peers ...FederationPeerInfo) *remoteDispatchCountingStub {
	t.Helper()
	stub := &remoteDispatchCountingStub{
		dispatchedCh: make(chan struct{}, 8),
	}
	cp := slices.Clone(peers)
	stub.peers.Store(&cp)
	mgr.mu.Lock()
	mgr.federationDispatcher = stub
	mgr.mu.Unlock()
	t.Cleanup(func() {
		mgr.mu.Lock()
		mgr.federationDispatcher = nil
		mgr.mu.Unlock()
	})
	return stub
}

func TestGreedyFanout_MaxAutoSpawnPerBatchDynamicScaling(t *testing.T) {
	t.Setenv(EnvDAGPlanComputeFraction, "")
	ctx := context.Background()
	h := newTestHarness(t, withStoppedWaker(), withStoppedPromptSupervisor())
	h.mgr.SetMaxLocalActiveForTests(4)

	ctrl, err := h.mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:               filepath.Join(t.TempDir(), "tl-scale.sqlite"),
		HostRuntime:          contract.RuntimeCodex,
		DriverHooksWired:     true,
		MaxAutoSpawnPerBatch: 12,
		DisableAutoHooks:     true,
	})
	noErr(t, err, "EnableTurnLoop")

	f := h.initSwarm("conv-coord-scale", "Mesh Batch Scaling", "verify min(readyHeavy, freeMesh) batch scaling", func(r *InitSwarmRequest) {
		r.PlacementPolicy = PlacementPolicyAutoResource
	})

	// 1. Standalone (meshFree == 0) preserves configured MaxAutoSpawnPerBatch (never clamps to 0).
	f.task("heavy_solo", "heavy work", func(r *CreateTaskRequest) {
		r.HeavyCompute = boolPtr(true)
		r.OwnedPaths = []string{"internal/solo/a.go"}
	})
	wantEq(t, ctrl.EffectiveMaxAutoSpawnPerBatch(f.id), 12, "standalone fallback preserves MaxAutoSpawnPerBatch")

	// Occupy all 4 local active slots so localFree == 0 and scaling purely reflects mesh slots.
	for i := 0; i < 4; i++ {
		id := fmt.Sprintf("conv-busy-local-%d", i)
		h.mgr.localActive.TryAcquire("swm-sat", id, id, 4)
	}
	t.Cleanup(func() {
		for i := 0; i < 4; i++ {
			id := fmt.Sprintf("conv-busy-local-%d", i)
			h.mgr.localActive.Release("swm-sat", id, id)
		}
	})

	// Add 2 more heavy tasks -> 3 readyHeavy total.
	f.tasks(
		CreateTaskRequest{Name: "heavy_2", Purpose: "heavy work 2", HeavyCompute: boolPtr(true), OwnedPaths: []string{"internal/h2/b.go"}},
		CreateTaskRequest{Name: "heavy_3", Purpose: "heavy work 3", HeavyCompute: boolPtr(true), OwnedPaths: []string{"internal/h3/c.go"}},
	)
	stub := seedMeshPeerSlotsForTest(t, h.mgr,
		FederationPeerInfo{PeerNumber: "mesh-peer-1", Online: true, FreeSlots: 6},
		FederationPeerInfo{PeerNumber: "mesh-peer-2", Online: true, FreeSlots: 4},
	)
	// readyHeavy=3, meshFree=10, localFree=0 -> min(3, 10) = 3.
	wantEq(t, ctrl.EffectiveMaxAutoSpawnPerBatch(f.id), 3, "min(3 heavy, 10 meshFree) == 3")

	// Reduce mesh free slots to 2 -> min(3, 2) = 2.
	p2 := []FederationPeerInfo{{PeerNumber: "mesh-peer-1", Online: true, FreeSlots: 2}}
	stub.peers.Store(&p2)
	clearMeshBudgetCacheForManager(h.mgr)
	wantEq(t, ctrl.EffectiveMaxAutoSpawnPerBatch(f.id), 2, "min(3 heavy, 2 meshFree) == 2")

	// Free 1 local slot + add 2 light read-only tasks: min(3, 2) + min(2, 1) = 3.
	h.mgr.localActive.Release("swm-sat", "conv-busy-local-3", "conv-busy-local-3")
	f.tasks(
		CreateTaskRequest{Name: "light_1", Purpose: "read a", ReadOnly: true},
		CreateTaskRequest{Name: "light_2", Purpose: "read b", ReadOnly: true},
	)
	wantEq(t, ctrl.EffectiveMaxAutoSpawnPerBatch(f.id), 3, "3 heavy/2 mesh + 2 light/1 localFree == 3")

	// Policy local_only ignores mesh free slots and reverts to configured baseCap (12).
	ls := f.live()
	ls.mu.Lock()
	metaSnap := ls.aggregate.Snapshot()
	metaSnap.PlacementPolicy = PlacementPolicyLocalOnly
	ls.aggregate.RestoreMetadata(metaSnap)
	ls.mu.Unlock()
	wantEq(t, ctrl.EffectiveMaxAutoSpawnPerBatch(f.id), 12, "local_only ignores mesh slots")

	// Scale UP dynamically past default 64 cap when readyHeavy=80 and meshFree=72 under prefer_mesh.
	h2 := newTestHarness(t, withStoppedWaker(), withStoppedPromptSupervisor())
	h2.mgr.SetMaxLocalActiveForTests(2)
	for i := 0; i < 2; i++ {
		id := fmt.Sprintf("conv-h2-%d", i)
		h2.mgr.localActive.TryAcquire("swm-sat2", id, id, 2)
	}
	ctrl2, err := h2.mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-scale-up.sqlite"),
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true, // defaults MaxAutoSpawnPerBatch to 64
	})
	noErr(t, err, "EnableTurnLoop(ctrl2)")
	f2 := h2.initSwarm("conv-coord-scale-up", "Large Mesh Fanout", "scale > 64 default cap", func(r *InitSwarmRequest) {
		r.PlacementPolicy = PlacementPolicyPreferMesh
	})
	batchReqs := make([]CreateTaskRequest, 80)
	for i := 0; i < 80; i++ {
		batchReqs[i] = CreateTaskRequest{
			Name:         fmt.Sprintf("mega_%02d", i+1),
			Purpose:      "Independent heavy shard",
			HeavyCompute: boolPtr(true),
			OwnedPaths:   []string{fmt.Sprintf("internal/mega/m%02d.go", i+1)},
		}
	}
	f2.tasks(batchReqs...)
	seedMeshPeerSlotsForTest(t, h2.mgr,
		FederationPeerInfo{PeerNumber: "mesh-peer-a", Online: true, FreeSlots: 40},
		FederationPeerInfo{PeerNumber: "mesh-peer-b", Online: true, FreeSlots: 32},
	)
	wantEq(t, ctrl2.EffectiveMaxAutoSpawnPerBatch(f2.id), 72, "scaled dynamically above 64 cap to min(80, 72) == 72")
}

func clearMeshBudgetCacheForManager(m *Manager) {
	entry := meshCacheForManager(m)
	entry.mu.Lock()
	entry.hasValue = false
	entry.meshFree = 0
	entry.fetchedAt = time.Time{}
	entry.mu.Unlock()
}

func TestGreedyFanout_RemoteMeshDispatchDecoupledFromLocalCap(t *testing.T) {
	ctx := context.Background()
	for _, policy := range []string{PlacementPolicyAutoResource, PlacementPolicyPreferMesh} {
		t.Run(policy, func(t *testing.T) {
			h := newTestHarness(t, withStoppedWaker(), withStoppedPromptSupervisor())
			h.mgr.SetMaxLocalActiveForTests(2)
			for i := 0; i < 2; i++ {
				id := fmt.Sprintf("conv-local-sat-%d", i)
				h.mgr.localActive.TryAcquire("swm-sat-dec", id, id, 2)
			}

			ctrl, err := h.mgr.EnableTurnLoop(ctx, TurnLoopConfig{
				DBPath:           filepath.Join(t.TempDir(), "tl-decouple-"+policy+".sqlite"),
				HostRuntime:      contract.RuntimeCodex,
				DriverHooksWired: true,
				DisableAutoHooks: true,
			})
			noErr(t, err, "EnableTurnLoop")

			stub := seedMeshPeerSlotsForTest(t, h.mgr, FederationPeerInfo{
				PeerNumber: "mesh-peer-heavy",
				Online:     true,
				FreeSlots:  5,
			})

			f := h.initSwarm("conv-coord-"+policy, "Decoupled Mesh Dispatch", "remote Comlink bypasses NECTERE_MAX_LOCAL_ACTIVE", func(r *InitSwarmRequest) {
				r.PlacementPolicy = policy
			})

			// Spawn 1 local worker and 1 remote Comlink worker in the same equivalence class, plus 1 verifier.
			wLocal := f.spawn("w-local", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
				r.StartParked = true
			})
			wRemote := f.spawn("w-remote", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
				r.StartParked = true
			})
			_ = f.spawn("v1", RoleVerifier, "pro-next", func(r *SpawnMemberRequest) {
				r.StartParked = true
			})
			ls := f.live()
			ls.mu.Lock()
			members := ls.aggregate.Members()
			if rm := members[wRemote.Name]; rm != nil {
				rm.Transport = TransportComlink
				rm.ComlinkPeer = "mesh-peer-heavy"
			}
			ls.aggregate.RestoreMembers(members)
			ls.mu.Unlock()

			f.tasks(
				CreateTaskRequest{
					Name:         "heavy_mesh_task",
					Purpose:      "Run heavy computation off-host",
					HeavyCompute: boolPtr(true),
					OwnedPaths:   []string{"internal/heavy/calc.go"},
				},
			)

			// 1. TurnLoop ReadSwarmState opens capacity beyond NECTERE_MAX_LOCAL_ACTIVE=2 using meshFree.
			liveState, err := ctrl.ReadSwarmState(ctx, f.id)
			noErr(t, err, "ReadSwarmState")
			wantTrue(t, liveState.Pool.Envelope.CPUMilli > 2*ctrl.cfg.DefaultTaskVector.CPUMilli,
				"expected decoupled pool envelope > 2 local slots under %s, got %+v", policy, liveState.Pool.Envelope)

			// 2. ProbeWakeEligibility rejects capped local worker but keeps remote Comlink worker eligible.
			eligs, err := ctrl.ProbeWakeEligibility(ctx, f.id, []string{"heavy_mesh_task"})
			noErr(t, err, "ProbeWakeEligibility")
			wantEq(t, len(eligs), 1, "single ready heavy task")
			wantEq(t, len(eligs[0].EligibleWorkers), 1, fmt.Sprintf("only remote Comlink worker eligible under saturated local cap (rejs=%+v)", eligs[0].RejectedPairs))
			wantEq(t, eligs[0].EligibleWorkers[0], wRemote.Name, "remote Comlink worker eligible")

			foundLocalReject := false
			for _, rej := range eligs[0].RejectedPairs {
				if rej.MemberName == wLocal.Name && rej.Reason == contract.EligibilityRejectQuotaBlocked {
					foundLocalReject = true
					break
				}
			}
			wantTrue(t, foundLocalReject, "expected local worker rejected due to local active conversation cap: %+v", eligs[0].RejectedPairs)

			// 3. Auto-dispatch selects and claims the heavy task for remote Comlink worker even though
			// w-local shares its dispatchClass and NECTERE_MAX_LOCAL_ACTIVE is full.
			ls.mu.Lock()
			_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
			dispatchErr := ls.readyDispatchErr["heavy_mesh_task"]
			ls.mu.Unlock()
			snap := f.state()
			wantEq(t, dispatchErr, "", "auto-dispatch must not fail on saturated local cap")
			wantEq(t, snap.Tasks["heavy_mesh_task"].Status, TaskStatusActive, "heavy task claimed despite local cap")
			wantEq(t, snap.Tasks["heavy_mesh_task"].Assignee, wRemote.Name, "assigned to remote Comlink worker")
			select {
			case <-stub.dispatchedCh:
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for async remote Comlink dispatch")
			}
			wantEq(t, stub.remoteDispatched.Load(), int32(1), "remote Comlink dispatch executed")
		})
	}
}

func TestGreedyFanout_TurnLoopGlues_P2_P5_P6(t *testing.T) {
	ctx := context.Background()

	t.Run("p2_auto_workspace_mode_replaces_hardcoded_inherit", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newTestHarness(t, withStoppedWaker(), withStoppedPromptSupervisor())
		ctrl, err := h.mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(t.TempDir(), "tl-p2.sqlite"),
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		noErr(t, err, "EnableTurnLoop")

		f := h.initSwarm("conv-coord-p2", "P2 Auto Workspace Mode", "verify auto worktree/CoW selection in TurnLoop & Dispatch", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(true)
			r.WorkspaceURIs = []string{"file://" + repoDir}
		})

		// Spawn an active worker already holding "pkg/a.go".
		wBusy := f.spawn("w-busy", RoleWorker, "flash-next", func(r *SpawnMemberRequest) {
			r.StartParked = true
		})
		// Overlapping writable task "t_overlap" and disjoint writable task "t_clean" in same repo.
		// Because p2 selects WorkspaceWorktree/WorkspaceCoW for writable RoleWorker on single git repo,
		// TurnLoop readiness & filterAssignableReadyTasks do NOT treat them as WorkspaceInherit collisions.
		f.tasks(
			CreateTaskRequest{Name: "t_hold", Purpose: "Hold pkg/a.go", OwnedPaths: []string{"pkg/a.go"}},
			CreateTaskRequest{Name: "t_overlap", Purpose: "Isolated worktree overlap", OwnedPaths: []string{"pkg/a.go"}},
		)
		f.claim("t_hold", wBusy.Name)

		ready := ctrl.filterAssignableReadyTasks(f.id, nil)
		wantEq(t, len(ready), 1, "isolated CoW/worktree allows t_overlap as assignable")
		wantEq(t, ready[0], "t_overlap", "assignable task matches t_overlap")

		// execExpand uses ResolveMemberWorkspaceMode instead of hardcoded WorkspaceInherit.
		res, err := ctrl.execExpand(ctx, f.id, f.coordConv, "dec-p2-expand", contract.Action{
			ActionID:      "act-p2-expand",
			Kind:          contract.ActionExpand,
			AuthorityMode: contract.AuthorityAutoApply,
			Params: contract.ActionParams{
				AssignTaskNames: []string{"t_overlap"},
				SpawnBatchCount: 1,
				TargetSlots:     2,
			},
		}, actionExecPlan{SpawnBaseName: "tlw-p2"})
		noErr(t, err, "execExpand")
		wantEq(t, res.Status, contract.ApplyApplied, "execExpand applied")

		snap := f.state()
		spawned := snap.Members["tlw-p2"]
		wantTrue(t, spawned != nil, "expected tlw-p2 spawned")
		wantTrue(t, spawned.WorkspaceMode == WorkspaceWorktree || spawned.WorkspaceMode == WorkspaceCoW,
			"expected non-inherit p2 workspace mode (worktree or cow), got %q", spawned.WorkspaceMode)
	})

	t.Run("p5_guard_member_turn_and_coordinator_wake", func(t *testing.T) {
		t0 := time.Date(2026, 12, 24, 6, 0, 0, 0, time.UTC)
		h := newTestHarness(t, withClock(t0), withStoppedWaker(), withStoppedPromptSupervisor())
		h.mgr.BucketController().SetClockForTests(h.now)

		poolExhausted := lsclient.ModelInfo{ModelEnum: "MODEL_PRO_EX", Label: "pro-exhausted", BucketID: "pool-ex", QuotaKnown: true, QuotaPct: 50}
		poolHealthy := lsclient.ModelInfo{ModelEnum: "MODEL_PRO_OK", Label: "pro-healthy", BucketID: "pool-ok", QuotaKnown: true, QuotaPct: 90}
		models := []lsclient.ModelInfo{poolExhausted, poolHealthy}
		h.ls.setModels(models)
		h.mgr.BucketController().UpdateFromModels(models)
		h.mgr.SetPoolCooldown("pool-ex", t0.Add(5*time.Minute), "429 reset after 5m")

		ctrl, err := h.mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(t.TempDir(), "tl-p5.sqlite"),
			Clock:            contract.NewFakeClock(t0, "boot-p5"),
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		noErr(t, err, "EnableTurnLoop")

		f := h.initSwarm("conv-coord-p5", "P5 Turn Guard", "verify GuardMemberTurn & GuardCoordinatorWake in TurnLoop & Dispatch", func(r *InitSwarmRequest) {
			r.CoordinatorModel = poolExhausted.ModelEnum
		})
		ls := f.live()
		setMemberModelForGuardTest(t, ls, RoleCoordinator, poolExhausted, t0)

		wStrict := f.spawn("w-strict", RoleWorker, poolExhausted.ModelEnum, func(r *SpawnMemberRequest) {
			r.StartParked = true
			r.StrictModelPin = true
		})
		wFlex := f.spawn("w-flex", RoleWorker, poolExhausted.ModelEnum, func(r *SpawnMemberRequest) {
			r.StartParked = true
			r.AllowSpillover = true
		})
		setMemberModelForGuardTest(t, ls, wStrict.Name, poolExhausted, t0)
		setMemberModelForGuardTest(t, ls, wFlex.Name, poolExhausted, t0)

		f.tasks(
			CreateTaskRequest{Name: "t_p5", Purpose: "Guarded assignment 1", ReadOnly: true},
			CreateTaskRequest{Name: "t_p5_strict", Purpose: "Guarded assignment 2", ReadOnly: true},
		)

		// assignTasksToIdleWorkers calls GuardMemberTurn: w-flex switches off cooled pool and claims t_p5,
		// then w-strict (still on cooled pool-ex) hits QuotaGuardActionStrictPin -> pin_protected on t_p5_strict.
		claimed, _, rejs, aErr := ctrl.assignTasksToIdleWorkers(ctx, f.id, f.coordConv, []string{"t_p5", "t_p5_strict"}, 2)
		noErr(t, aErr, "assignTasksToIdleWorkers")
		wantEq(t, claimed, 1, "only flexible worker claimed after pool switch")
		snap := f.state()
		wantEq(t, snap.Tasks["t_p5"].Assignee, wFlex.Name, "assigned to w-flex")
		wantEq(t, snap.Members[wFlex.Name].ModelEnum, poolHealthy.ModelEnum, "w-flex switched off exhausted pool")
		wantEq(t, snap.Members[wFlex.Name].ConversationID, wFlex.ConversationID, "w-flex history preserved")
		wantEq(t, snap.Members[wStrict.Name].ModelEnum, poolExhausted.ModelEnum, "w-strict kept strict pin")

		strictRejected := false
		for _, rj := range rejs {
			if rj.MemberName == wStrict.Name && rj.Reason == contract.EligibilityRejectPinProtected {
				strictRejected = true
				break
			}
		}
		wantTrue(t, strictRejected, "expected strict-pinned worker rejection reason pin_protected, got %+v", rejs)

		// scheduleDispatchWakes invokes GuardCoordinatorWake on coordinator wakes.
		coordWk := wakeRequest{
			swarmID:      f.id,
			memberName:   RoleCoordinator,
			convID:       f.coordConv,
			modelEnum:    poolExhausted.ModelEnum,
			reason:       "verify wake guard",
			actionPrompt: "check board",
			commitment:   true,
			taskName:     "t_p5",
		}
		h.mgr.scheduleDispatchWakes([]wakeRequest{coordWk}, false)
		wantEq(t, f.state().Members[RoleCoordinator].ModelEnum, poolHealthy.ModelEnum,
			"scheduleDispatchWakes must invoke GuardCoordinatorWake and switch coordinator off exhausted pool")
		wantEq(t, f.state().Members[RoleCoordinator].ConversationID, f.coordConv, "coordinator conv preserved")
	})

	t.Run("p6_on_stall_racer_triggers_backup_without_duplicating", func(t *testing.T) {
		t0 := time.Date(2026, 12, 24, 6, 30, 0, 0, time.UTC)
		h := newTestHarness(t, withClock(t0), withStoppedWaker(), withStoppedPromptSupervisor())
		h.mgr.BucketController().SetClockForTests(h.now)

		pA := lsclient.ModelInfo{ModelEnum: "MODEL_A", Label: "pro-a", BucketID: "pool-a", QuotaKnown: true, QuotaPct: 90}
		pB := lsclient.ModelInfo{ModelEnum: "MODEL_B", Label: "pro-b", BucketID: "pool-b", QuotaKnown: true, QuotaPct: 85}
		pC := lsclient.ModelInfo{ModelEnum: "MODEL_C", Label: "pro-c", BucketID: "pool-c", QuotaKnown: true, QuotaPct: 80}
		models := []lsclient.ModelInfo{pA, pB, pC}
		h.ls.setModels(models)
		h.mgr.BucketController().UpdateFromModels(models)

		ctrl, err := h.mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(t.TempDir(), "tl-p6.sqlite"),
			Clock:            contract.NewFakeClock(t0, "boot-p6"),
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		noErr(t, err, "EnableTurnLoop")

		f := h.initSwarm("conv-coord-p6", "P6 On-Stall Racer", "verify stall & gen>=2 dissent racer triggers")
		w1 := f.spawn("w-primary", RoleWorker, pA.ModelEnum)
		v1 := f.spawn("v1", RoleVerifier, pB.ModelEnum, func(r *SpawnMemberRequest) {
			r.StartParked = true
		})
		ls := f.live()
		setMemberModelForGuardTest(t, ls, w1.Name, pA, t0)

		f.task("t_slow", "Slow active task", func(r *CreateTaskRequest) {
			r.Witnesses = []string{v1.Name}
		})
		f.claim("t_slow", w1.Name)
		h.mgr.RecordMemberTurnStart(f.id, w1.Name, t0, 1000)

		// Advance beyond 120s zero-output threshold and trigger CheckAndRaceStalledTasks.
		h.advance(DefaultStallWatchdogThreshold + 10*time.Second)
		ctrl.clk = contract.NewFakeClock(h.now(), "boot-p6")
		ctrl.CheckAndRaceStalledTasks(ctx, f.id, f.coordConv)

		snap1 := f.state()
		wantTrue(t, strings.HasPrefix(snap1.Tasks["t_slow"].SpeculativeGroup, "race:"),
			"expected t_slow enrolled in speculative race group, got %q (w1State=%s)",
			snap1.Tasks["t_slow"].SpeculativeGroup, snap1.Members[w1.Name].State)
		if _, ok := snap1.Tasks["t_slow_hedge_2"]; !ok {
			t.Fatalf("expected backup racer task t_slow_hedge_2 spawned on stall, tasks=%v", snap1.Tasks)
		}

		// Subsequent CheckAndRaceStalledTasks must NOT spawn duplicate hedges while active sibling exists.
		taskCountBefore := len(snap1.Tasks)
		ctrl.CheckAndRaceStalledTasks(ctx, f.id, f.coordConv)
		wantEq(t, len(f.state().Tasks), taskCountBefore, "must not duplicate backup racer while sibling active")

		// Separate task with gen>=2 + blocking dissent triggers directly via MaybeTriggerOnStallRacer.
		f.task("t_dissent", "Gen2 disputed task", func(r *CreateTaskRequest) {
			r.Witnesses = []string{v1.Name}
		})
		ls.mu.Lock()
		tasks := ls.aggregate.Tasks()
		if tkD := tasks["t_dissent"]; tkD != nil {
			tkD.Generation = 2
			tkD.DissentPolicy = "block_fast"
		}
		ls.aggregate.RestoreTasks(tasks, ls.aggregate.TaskOrder())
		ls.mu.Unlock()
		rRes, spawned, err := ctrl.MaybeTriggerOnStallRacer(ctx, f.id, f.coordConv, "t_dissent", false, false, true)
		noErr(t, err, "MaybeTriggerOnStallRacer(gen>=2 blocking dissent)")
		wantTrue(t, spawned && rRes.Triggered && rRes.TriggerReason == "gen_ge2_blocking_dissent",
			"expected gen_ge2_blocking_dissent trigger & spawn, got spawned=%v res=%+v", spawned, rRes)
		if _, ok := f.state().Tasks["t_dissent_hedge_2"]; !ok {
			t.Fatalf("expected t_dissent_hedge_2 spawned, got %v", f.state().Tasks)
		}
	})
}

func TestGreedyFanout_AutoSplitProposalsIntoTurnLoop(t *testing.T) {
	t.Setenv(EnvDAGPlanComputeFraction, "0.75")
	ctx := context.Background()
	h := newTestHarness(t, withStoppedWaker(), withStoppedPromptSupervisor())
	h.mgr.SetMaxLocalActiveForTests(4)

	ctrl, err := h.mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-autosplit.sqlite"),
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	noErr(t, err, "EnableTurnLoop")

	seedMeshPeerSlotsForTest(t, h.mgr, FederationPeerInfo{
		PeerNumber: "mesh-split-peer",
		Online:     true,
		FreeSlots:  4,
	})

	f := h.initSwarm("conv-coord-autosplit", "Auto Split Fanout", "wire SplitProposals into TurnLoop candidate splits")
	w1 := f.spawn("w-hold", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = true })
	v1 := f.spawn("v1", RoleVerifier, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = true })
	_ = w1

	f.tasks(
		CreateTaskRequest{
			Name:               "t_mono",
			Purpose:            "Refactor 4 independent modules in 3 packages",
			AcceptanceCriteria: "All module tests pass cleanly",
			HeavyCompute:       boolPtr(true),
			Witnesses:          []string{v1.Name},
			OwnedPaths: []string{
				"internal/pkg_a/one.go",
				"internal/pkg_a/two.go",
				"internal/pkg_b/three.go",
				"internal/pkg_c/four.go",
			},
		},
		CreateTaskRequest{
			Name:      "t_verify_all",
			Purpose:   "Run downstream integration check",
			ReadOnly:  true,
			DependsOn: []PendingTaskDep{{TaskName: "t_mono"}},
		},
		CreateTaskRequest{
			Name:      "t_release_gate",
			Purpose:   "Verify release summary",
			ReadOnly:  true,
			DependsOn: []PendingTaskDep{{TaskName: "t_mono"}},
		},
	)

	liveState, err := ctrl.ReadSwarmState(ctx, f.id)
	noErr(t, err, "ReadSwarmState")
	wantTrue(t, liveState.Frontier != nil && len(liveState.Frontier.SplitCandidates) > 0,
		"expected Frontier.SplitCandidates populated from structured SplitProposals")

	// Verify TurnLoop stored auto-generated SplitSpec in swSt.candidateSplits for SetSwarmCandidateSplits seam.
	ctrl.mu.Lock()
	cSplits := slices.Clone(ctrl.ensureSwarmStateLocked(f.id).candidateSplits)
	ctrl.mu.Unlock()
	if len(cSplits) == 0 || cSplits[0].ParentTaskName != "t_mono" {
		t.Fatalf("expected auto-populated candidateSplit for t_mono, got %+v", cSplits)
	}
	spec := cSplits[0]
	noErr(t, spec.Validate(), "auto candidateSplit Validate")

	// Execute real execSplitTask using the auto-generated SplitSpec.
	res, err := ctrl.execSplitTask(ctx, f.id, f.coordConv, "dec-autosplit", contract.Action{
		ActionID:      "act-autosplit",
		Kind:          contract.ActionSplitTask,
		AuthorityMode: contract.AuthorityAutoApply,
		Params:        contract.ActionParams{Split: &spec},
	})
	noErr(t, err, "execSplitTask")
	wantEq(t, res.Status, contract.ApplyApplied, "execSplitTask applied")

	snap := f.state()
	wantEq(t, snap.Tasks["t_mono"].Status, TaskStatusSuperseded, "t_mono superseded by parallel split shards")
	joinTask := snap.Tasks[spec.JoinTaskName]
	wantTrue(t, joinTask != nil && joinTask.Status == TaskStatusWaitingDeps, "expected join task waiting on split shards")
	for _, ch := range spec.Children {
		ct := snap.Tasks[ch.ChildTaskName]
		wantTrue(t, ct != nil && ct.Status == TaskStatusUnclaimed && ct.PlanRegistered,
			"expected ready unclaimed child shard %s, got %+v", ch.ChildTaskName, ct)
	}
}
