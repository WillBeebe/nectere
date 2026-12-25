package swarm

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestTurnLoop_AutoDispatchGatesElasticSpawn(t *testing.T) {
	t.Run("auto_dispatch_false_suppresses_elastic_spawn_preserving_idle_reuse_and_readiness", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 25, 18, 0, 0, 0, time.UTC), "boot-autodisp-off")

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-autodisp-off.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "autodisp-off", false)
		idleW, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-idle",
			Role: RoleWorker, StartParked: true, Brief: "Idle reusable worker",
		})
		if err != nil {
			t.Fatalf("SpawnMember(w-idle): %v", err)
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_reuse", Purpose: "Reuse parked worker", ReadOnly: true},
			{Name: "t_no_spawn", Purpose: "Must not trigger stray @tlw-* spawn", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		// ReadSwarmState must keep ready tasks visible even when auto_dispatch=false.
		st, err := ctrl.ReadSwarmState(ctx, snap.SwarmID)
		if err != nil {
			t.Fatalf("ReadSwarmState: %v", err)
		}
		if len(st.Frontier.ReadyTasks) != 2 {
			t.Fatalf("expected 2 ReadyTasks preserved when auto_dispatch=false, got %+v", st.Frontier.ReadyTasks)
		}

		// ProbeWakeEligibility must continue to report idle worker eligibility.
		eligs, err := ctrl.ProbeWakeEligibility(ctx, snap.SwarmID, []string{"t_reuse", "t_no_spawn"})
		if err != nil {
			t.Fatalf("ProbeWakeEligibility: %v", err)
		}
		if len(eligs) != 2 || len(eligs[0].EligibleWorkers) != 1 || eligs[0].EligibleWorkers[0] != idleW.Name {
			t.Fatalf("expected idle worker eligible in ProbeWakeEligibility, got %+v", eligs)
		}

		res, err := ctrl.execExpand(ctx, snap.SwarmID, coordConv, "dec-autodisp-off", contract.Action{
			ActionID:      "act-autodisp-off",
			Kind:          contract.ActionExpand,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				AssignTaskNames: []string{"t_reuse", "t_no_spawn"},
				SpawnBatchCount: 2,
				TargetSlots:     2,
			},
		}, actionExecPlan{SpawnBaseName: "tlw-suppressed"})
		if err != nil {
			t.Fatalf("execExpand: %v", err)
		}
		if res.Status != contract.ApplyApplied || res.Reason != contract.ReasonOK {
			t.Fatalf("expected ApplyApplied/ReasonOK, got %+v", res)
		}
		if res.PendingLaunchCount != 0 || res.ReceiptRef != "expand:reused=1,spawned=0" {
			t.Fatalf("expected expand:reused=1,spawned=0 with PendingLaunchCount=0, got %+v", res)
		}

		after, ok := mgr.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatalf("GetSwarm(%s) not found", snap.SwarmID)
		}
		if tk := after.Tasks["t_reuse"]; tk == nil || tk.Status != TaskStatusActive || tk.Assignee != idleW.Name {
			t.Fatalf("expected t_reuse claimed by idle worker %s, got %+v", idleW.Name, tk)
		}
		if tk := after.Tasks["t_no_spawn"]; tk == nil || tk.Status != TaskStatusUnclaimed {
			t.Fatalf("expected t_no_spawn to remain unclaimed when auto_dispatch=false, got %+v", tk)
		}
		for name := range after.Members {
			if strings.HasPrefix(name, "tlw-") {
				t.Fatalf("expected zero @tlw-* spawns when auto_dispatch=false, found %q", name)
			}
		}
	})

	t.Run("auto_dispatch_true_spawns_elastic_worker", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 25, 18, 5, 0, 0, time.UTC), "boot-autodisp-on")

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-autodisp-on.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "autodisp-on", true)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_spawn", Purpose: "Eligible task with auto_dispatch=true", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		res, err := ctrl.execExpand(ctx, snap.SwarmID, coordConv, "dec-autodisp-on", contract.Action{
			ActionID:      "act-autodisp-on",
			Kind:          contract.ActionExpand,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				AssignTaskNames: []string{"t_spawn"},
				SpawnBatchCount: 1,
				TargetSlots:     1,
			},
		}, actionExecPlan{SpawnBaseName: "tlw-allowed"})
		if err != nil {
			t.Fatalf("execExpand: %v", err)
		}
		if res.Status != contract.ApplyApplied || res.Reason != contract.ReasonOK {
			t.Fatalf("expected ApplyApplied/ReasonOK, got %+v", res)
		}
		if res.PendingLaunchCount != 1 || res.ReceiptRef != "expand:reused=0,spawned=1" {
			t.Fatalf("expected expand:reused=0,spawned=1 with PendingLaunchCount=1, got %+v", res)
		}

		after, ok := mgr.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatalf("GetSwarm(%s) not found", snap.SwarmID)
		}
		spawned := after.Members["tlw-allowed"]
		if spawned == nil {
			t.Fatalf("expected elastic worker tlw-allowed spawned, members=%+v", after.Members)
		}
		if tk := after.Tasks["t_spawn"]; tk == nil || tk.Status != TaskStatusActive || tk.Assignee != "tlw-allowed" {
			t.Fatalf("expected t_spawn claimed by tlw-allowed, got %+v", tk)
		}
	})
}
