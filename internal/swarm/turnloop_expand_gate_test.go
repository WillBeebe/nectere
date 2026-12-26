package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func initImplicitAutoSettleSwarm(t *testing.T, mgr *Manager, title string, autoSettle bool, autoDispatch *bool) (*SwarmSnapshot, string) {
	t.Helper()
	coordConv := "conv-coord-" + sanitizeTurnLoopToken(title, 20)
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             title,
		GoalPurpose:       "Verify elastic expand startup gate behavior",
		CoordinatorConvID: coordConv,
		AutoSettle:        autoSettle,
		AutoDispatch:      autoDispatch,
		WorkspaceURIs:     []string{t.TempDir()},
	})
	if err != nil {
		t.Fatalf("InitSwarm(%s): %v", title, err)
	}
	return snap, coordConv
}

func countElasticWorkers(snap *SwarmSnapshot) int {
	if snap == nil {
		return 0
	}
	n := 0
	for name, mem := range snap.Members {
		if mem != nil && strings.HasPrefix(name, "tlw-") {
			n++
		}
	}
	return n
}

func TestTurnLoop_ElasticExpandGate(t *testing.T) {
	t.Run("implicit_autosettle_blocks_initial_expand_during_grace_and_unblocks_on_grace_expiry", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC), "boot-gate-grace")
		mgr.SetLineageClockForTests(clk.NowUTC)

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-grace.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-grace", true, nil)
		if snap.AutoDispatchExplicit {
			t.Fatal("expected AutoDispatchExplicit=false when AutoDispatch is omitted")
		}
		if !snap.AutoDispatch {
			t.Fatal("expected AutoDispatch=true when AutoSettle=true and AutoDispatch omitted")
		}

		// Create tasks immediately -> TurnLoop runs via onTurnLoopTasksCreated -> gated during 30s grace.
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_gate_1", Purpose: "Task 1", ReadOnly: true},
			{Name: "t_gate_2", Purpose: "Task 2", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		mid, ok := mgr.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatal("GetSwarm failed")
		}
		if got := countElasticWorkers(mid); got != 0 {
			t.Fatalf("expected 0 elastic @tlw-* workers during grace window, got %d", got)
		}
		if mid.Tasks["t_gate_1"].Status != TaskStatusUnclaimed || mid.Tasks["t_gate_2"].Status != TaskStatusUnclaimed {
			t.Fatalf("expected tasks unclaimed while gated, got t1=%s t2=%s", mid.Tasks["t_gate_1"].Status, mid.Tasks["t_gate_2"].Status)
		}

		ctrl.mu.Lock()
		st := ctrl.swarms[snap.SwarmID]
		gracePending := st != nil && st.expandGracePending
		ctrl.mu.Unlock()
		if !gracePending {
			t.Fatal("expected expandGracePending=true when gated during startup grace")
		}

		// Advance fake clock past 30s grace (zero wall-clock sleep) and run periodic check.
		clk.Advance(31 * time.Second)
		mgr.onTurnLoopPeriodic(ctx)

		after, ok := mgr.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatal("GetSwarm(after) failed")
		}
		if got := countElasticWorkers(after); got != 2 {
			t.Fatalf("expected 2 elastic @tlw-* workers after grace expiry, got %d", got)
		}
		if after.Tasks["t_gate_1"].Status != TaskStatusActive || after.Tasks["t_gate_2"].Status != TaskStatusActive {
			t.Fatalf("expected both tasks claimed after grace expiry, got t1=%s t2=%s", after.Tasks["t_gate_1"].Status, after.Tasks["t_gate_2"].Status)
		}
	})

	t.Run("explicit_auto_dispatch_true_spawns_immediately", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 10, 5, 0, 0, time.UTC), "boot-gate-explicit")
		mgr.SetLineageClockForTests(clk.NowUTC)

		if _, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-explicit.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		}); err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-explicit", true, boolPtr(true))
		if !snap.AutoDispatchExplicit || !snap.AutoDispatch {
			t.Fatalf("expected AutoDispatchExplicit=true and AutoDispatch=true, got explicit=%v auto=%v", snap.AutoDispatchExplicit, snap.AutoDispatch)
		}

		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_exp_1", Purpose: "Explicit spawn task", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		after, ok := mgr.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatal("GetSwarm failed")
		}
		if got := countElasticWorkers(after); got != 1 {
			t.Fatalf("expected immediate elastic worker spawn for explicit AutoDispatch=true, got %d", got)
		}
	})

	t.Run("verifier_only_does_not_bypass_worker_pool_gate", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 10, 10, 0, 0, time.UTC), "boot-gate-verifier")
		mgr.SetLineageClockForTests(clk.NowUTC)

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-verifier.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-verifier", true, nil)
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v-only",
			Role: RoleVerifier, StartParked: true, Brief: "Independent verifier only",
		}); err != nil {
			t.Fatalf("SpawnMember(verifier): %v", err)
		}

		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_ver_1", Purpose: "Still gated with only verifier", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		mid, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(mid); got != 0 {
			t.Fatalf("expected verifier-only swarm NOT to bypass worker-pool gate, got %d @tlw-* workers", got)
		}

		// Calling execExpand directly also confirms non-error deferred receipt.
		res, err := ctrl.execExpand(ctx, snap.SwarmID, coordConv, "dec-ver-only", contract.Action{
			ActionID:      "act-ver-only",
			Kind:          contract.ActionExpand,
			Dimension:     contract.DimWorkforce,
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				AssignTaskNames: []string{"t_ver_1"},
				SpawnBatchCount: 1,
				TargetSlots:     1,
			},
		}, actionExecPlan{SpawnBaseName: "tlw-ver-only"})
		if err != nil {
			t.Fatalf("execExpand: %v", err)
		}
		if res.Status != contract.ApplyApplied || res.PendingLaunchCount != 0 || res.ReceiptRef != "expand:reused=0,spawned=0,deferred=initial_pool_grace" {
			t.Fatalf("expected deferred receipt expand:reused=0,spawned=0,deferred=initial_pool_grace, got %+v", res)
		}
	})

	t.Run("seeding_one_worker_opens_gate_immediately_and_stays_open_after_kill", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 10, 15, 0, 0, time.UTC), "boot-gate-seed")
		mgr.SetLineageClockForTests(clk.NowUTC)

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-seed.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-seed", true, nil)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_seed_1", Purpose: "Seeded task 1", ReadOnly: true},
			{Name: "t_seed_2", Purpose: "Seeded task 2", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		before, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(before); got != 0 {
			t.Fatalf("expected 0 elastic workers before seeding, got %d", got)
		}

		// Seeding 1 worker claiming t_seed_1 triggers TurnLoop re-evaluation and opens gate for t_seed_2.
		w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-seed-1",
			Role: RoleWorker, TaskName: "t_seed_1", Brief: "Seeded worker",
		})
		if err != nil {
			t.Fatalf("SpawnMember(w-seed-1): %v", err)
		}

		afterSeed, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(afterSeed); got != 1 {
			t.Fatalf("expected 1 elastic @tlw-* worker for remaining task after seeding w-seed-1, got %d", got)
		}
		if afterSeed.Tasks["t_seed_1"].Assignee != w1.Name {
			t.Fatalf("expected t_seed_1 assigned to %s, got %s", w1.Name, afterSeed.Tasks["t_seed_1"].Assignee)
		}
		if afterSeed.Tasks["t_seed_2"].Status != TaskStatusActive {
			t.Fatalf("expected t_seed_2 claimed after gate opened, got %s", afterSeed.Tasks["t_seed_2"].Status)
		}

		// Now check killed-worker rule: create a fresh gated swarm, seed a worker, kill all workers,
		// and verify the gate remains open (killed worker record keeps RoleWorker present).
		snap2, coord2 := initImplicitAutoSettleSwarm(t, mgr, "gate-seed-killed", true, nil)
		wTemp, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap2.SwarmID, CallerConvID: coord2, Name: "w-temp",
			Role: RoleWorker, StartParked: true, Brief: "Temporary worker",
		})
		if err != nil {
			t.Fatalf("SpawnMember(w-temp): %v", err)
		}
		if _, err := mgr.KillMember(ctx, snap2.SwarmID, coord2, wTemp.Name, false); err != nil {
			t.Fatalf("KillMember(w-temp): %v", err)
		}
		gateDec := ctrl.evaluateElasticExpandGate(snap2.SwarmID)
		if !gateDec.Allowed {
			t.Fatalf("expected gate to stay open after worker was killed, got %+v", gateDec)
		}

		// SpawnMemberBatch seeding 1 worker also triggers TurnLoop re-evaluation for remaining ready tasks.
		snap3, coord3 := initImplicitAutoSettleSwarm(t, mgr, "gate-seed-batch", true, nil)
		if _, err := mgr.CreateTasksBatch(snap3.SwarmID, coord3, []CreateTaskRequest{
			{Name: "t_bseed_1", Purpose: "Batch seed 1", ReadOnly: true},
			{Name: "t_bseed_2", Purpose: "Batch seed 2", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch(3): %v", err)
		}
		if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID: snap3.SwarmID, CallerConvID: coord3, Name: "w-batch-seed",
			Tasks: []string{"t_bseed_1"}, Role: RoleWorker, Brief: "Batch seeded worker",
		}); err != nil {
			t.Fatalf("SpawnMemberBatch(w-batch-seed): %v", err)
		}
		afterBatch, _ := mgr.GetSwarm(snap3.SwarmID)
		if got := countElasticWorkers(afterBatch); got != 1 || afterBatch.Tasks["t_bseed_2"].Status != TaskStatusActive {
			t.Fatalf("expected 1 elastic worker and t_bseed_2 active after SpawnMemberBatch seed, got workers=%d t2=%s",
				got, afterBatch.Tasks["t_bseed_2"].Status)
		}
	})

	t.Run("coordinator_mark_wait_opens_gate_and_triggers_expansion_immediately", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 10, 20, 0, 0, time.UTC), "boot-gate-wait")
		mgr.SetLineageClockForTests(clk.NowUTC)

		if _, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-wait.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		}); err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-wait", true, nil)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_wait_1", Purpose: "Dispatch on coordinator wait", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		before, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(before); got != 0 {
			t.Fatalf("expected 0 elastic workers before MarkWait, got %d", got)
		}

		wr, err := mgr.MarkWait(snap.SwarmID, coordConv, WakeModeEvents)
		if err != nil {
			t.Fatalf("MarkWait(coordinator): %v", err)
		}
		if !wr.Parked || !wr.MemberRecord.WaitingExplicit {
			t.Fatalf("expected coordinator parked with WaitingExplicit=true, got %+v", wr)
		}

		after, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(after); got != 1 {
			t.Fatalf("expected 1 elastic @tlw-* worker immediately after coordinator MarkWait, got %d", got)
		}
		if after.Tasks["t_wait_1"].Status != TaskStatusActive {
			t.Fatalf("expected t_wait_1 claimed after coordinator MarkWait, got %s", after.Tasks["t_wait_1"].Status)
		}
	})

	t.Run("scheduled_grace_timer_fires_automatically_and_cancels_cleanly_on_close", func(t *testing.T) {
		ctx := context.Background()
		t.Setenv(EnvElasticExpandGraceSec, "1")
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		// Real wall clock so time.AfterFunc timer advances naturally in 1s.
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-timer.sqlite"),
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-timer", true, nil)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_timer_1", Purpose: "Auto-expand via grace timer", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		mid, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(mid); got != 0 {
			t.Fatalf("expected 0 elastic workers immediately after CreateTasksBatch, got %d", got)
		}

		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			cur, _ := mgr.GetSwarm(snap.SwarmID)
			if countElasticWorkers(cur) == 1 && cur.Tasks["t_timer_1"].Status == TaskStatusActive {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(after); got != 1 || after.Tasks["t_timer_1"].Status != TaskStatusActive {
			t.Fatalf("expected grace timer to automatically spawn 1 worker and claim t_timer_1, got workers=%d status=%s",
				got, after.Tasks["t_timer_1"].Status)
		}

		// Verify pending long grace timer cancels cleanly on Close without sleeping or panicking.
		t.Setenv(EnvElasticExpandGraceSec, "30")
		snap2, coord2 := initImplicitAutoSettleSwarm(t, mgr, "gate-timer-cancel", true, nil)
		if _, err := mgr.CreateTasksBatch(snap2.SwarmID, coord2, []CreateTaskRequest{
			{Name: "t_timer_cancel", Purpose: "Cancelled on Close", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch(2): %v", err)
		}
		ctrl.mu.Lock()
		st2 := ctrl.swarms[snap2.SwarmID]
		pendingBeforeClose := st2 != nil && st2.expandGracePending && st2.expandGraceTimer != nil
		ctrl.mu.Unlock()
		if !pendingBeforeClose {
			t.Fatal("expected active grace timer before Close")
		}
		if err := mgr.DisableTurnLoop(); err != nil {
			t.Fatalf("DisableTurnLoop: %v", err)
		}
		ctrl.mu.Lock()
		st2After := ctrl.swarms[snap2.SwarmID]
		pendingAfterClose := st2After != nil && (st2After.expandGracePending || st2After.expandGraceTimer != nil)
		ctrl.mu.Unlock()
		if pendingAfterClose {
			t.Fatal("expected grace timer cancelled and cleared on Close")
		}
	})

	t.Run("grace_env_zero_disables_gate_and_invalid_negative_fall_back_safely", func(t *testing.T) {
		for _, bad := range []string{"", "not-a-number", "-5"} {
			t.Setenv(EnvElasticExpandGraceSec, bad)
			if got := elasticExpandGraceDuration(); got != 30*time.Second {
				t.Fatalf("Env=%q: expected safe 30s default fallback, got %v", bad, got)
			}
		}

		t.Setenv(EnvElasticExpandGraceSec, "0")
		if got := elasticExpandGraceDuration(); got != 0 {
			t.Fatalf("Env=0: expected 0 grace duration, got %v", got)
		}

		ctx := context.Background()
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 10, 25, 0, 0, time.UTC), "boot-gate-zero")
		mgr.SetLineageClockForTests(clk.NowUTC)

		if _, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-zero.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		}); err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-zero", true, nil)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_zero_1", Purpose: "Immediate spawn when grace=0", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(after); got != 1 {
			t.Fatalf("expected immediate elastic worker spawn when NECTERE_ELASTIC_EXPAND_GRACE_SEC=0, got %d", got)
		}
	})

	t.Run("auto_dispatch_false_never_spawns_even_after_grace_wait_or_seed", func(t *testing.T) {
		ctx := context.Background()
		t.Setenv(EnvElasticExpandGraceSec, "0")
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 10, 30, 0, 0, time.UTC), "boot-gate-off")
		mgr.SetLineageClockForTests(clk.NowUTC)

		if _, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-off.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		}); err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-off", true, boolPtr(false))
		if snap.AutoDispatch || snap.AutoDispatchExplicit {
			t.Fatalf("expected AutoDispatch=false and AutoDispatchExplicit=false, got auto=%v explicit=%v", snap.AutoDispatch, snap.AutoDispatchExplicit)
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_off_1", Purpose: "Never auto-spawned 1", ReadOnly: true},
			{Name: "t_off_2", Purpose: "Never auto-spawned 2", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-off-seed",
			Role: RoleWorker, TaskName: "t_off_1", Brief: "Manual worker",
		}); err != nil {
			t.Fatalf("SpawnMember: %v", err)
		}
		if _, err := mgr.MarkWait(snap.SwarmID, coordConv, WakeModeEvents); err != nil {
			t.Fatalf("MarkWait: %v", err)
		}
		clk.Advance(time.Minute)
		mgr.onTurnLoopPeriodic(ctx)

		after, _ := mgr.GetSwarm(snap.SwarmID)
		if got := countElasticWorkers(after); got != 0 {
			t.Fatalf("expected 0 elastic @tlw-* spawns when AutoDispatch=false, got %d", got)
		}
		if after.Tasks["t_off_2"].Status != TaskStatusUnclaimed {
			t.Fatalf("expected t_off_2 to remain unclaimed when AutoDispatch=false, got %s", after.Tasks["t_off_2"].Status)
		}
	})

	t.Run("auto_dispatch_explicit_persists_across_reopen_clone_and_legacy_defaults_false", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		mgr1, err := NewManager(newTestFakeLS(), dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager(1): %v", err)
		}
		snap, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
			Title:             "persist-explicit",
			GoalPurpose:       "Verify persistence of AutoDispatchExplicit",
			CoordinatorConvID: "conv-coord-persist-exp",
			AutoSettle:        true,
			AutoDispatch:      boolPtr(true),
			WorkspaceURIs:     []string{t.TempDir()},
		})
		if err != nil {
			t.Fatalf("InitSwarm: %v", err)
		}
		if !snap.AutoDispatchExplicit {
			t.Fatal("expected AutoDispatchExplicit=true on initial snapshot")
		}
		cloned := model.CloneSwarmSnapshot(snap)
		if cloned == nil || !cloned.AutoDispatchExplicit {
			t.Fatal("expected CloneSwarmSnapshot to preserve AutoDispatchExplicit=true")
		}
		mgr1.Close()

		// Reopen Manager from same dataDir -> persisted snapshot must preserve AutoDispatchExplicit=true.
		mgr2, err := NewManager(newTestFakeLS(), dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager(2): %v", err)
		}
		defer mgr2.Close()
		reopened, ok := mgr2.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatalf("GetSwarm(%s) after reopen not found", snap.SwarmID)
		}
		if !reopened.AutoDispatchExplicit || !reopened.AutoDispatch {
			t.Fatalf("expected reopened snapshot AutoDispatchExplicit=true and AutoDispatch=true, got explicit=%v auto=%v",
				reopened.AutoDispatchExplicit, reopened.AutoDispatch)
		}

		// Legacy JSON snapshot without auto_dispatch_explicit defaults to false.
		var legacy SwarmSnapshot
		if err := json.Unmarshal([]byte(`{"swarm_id":"swm-legacy","status":"active","auto_settle":true,"auto_dispatch":true}`), &legacy); err != nil {
			t.Fatalf("Unmarshal legacy snapshot: %v", err)
		}
		if legacy.AutoDispatchExplicit {
			t.Fatal("expected legacy snapshot without auto_dispatch_explicit to default to false")
		}
	})

	t.Run("early_callback_over_100ms_rearms_and_wakes_without_periodic", func(t *testing.T) {
		ctx := context.Background()
		t.Setenv(EnvElasticExpandGraceSec, "30")
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC), "boot-gate-early")
		mgr.SetLineageClockForTests(clk.NowUTC)

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-early.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-early", true, nil)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_early_wake", Purpose: "Auto-wake after early callback >100ms", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		ctrl.mu.Lock()
		st := ctrl.swarms[snap.SwarmID]
		if st == nil || !st.expandGracePending || st.expandGraceTimer == nil {
			ctrl.mu.Unlock()
			t.Fatal("expected pending grace timer after CreateTasksBatch")
		}
		gen1 := st.expandGraceGen
		deadlineUTC := st.expandGraceDeadline
		ctrl.mu.Unlock()

		// Advance to 200ms before deadline (>100ms, e.g. UTC stepping backward) and invoke callback early.
		clk.Advance(29*time.Second + 800*time.Millisecond)
		ctrl.onElasticExpandGraceTimer(snap.SwarmID, gen1)

		ctrl.mu.Lock()
		gen2 := st.expandGraceGen
		pendingAfterEarly := st.expandGracePending
		hasTimerAfterEarly := st.expandGraceTimer != nil
		ctrl.mu.Unlock()
		if !pendingAfterEarly || !hasTimerAfterEarly || gen2 <= gen1 {
			t.Fatalf("expected timer re-armed on >100ms early callback, got pending=%v timer=%v gen1=%d gen2=%d",
				pendingAfterEarly, hasTimerAfterEarly, gen1, gen2)
		}

		// Stale generation callback must be ignored, and same-deadline rescheduling must keep wake live.
		ctrl.onElasticExpandGraceTimer(snap.SwarmID, gen1)
		ctrl.scheduleElasticExpandGraceTimer(snap.SwarmID, 200*time.Millisecond, deadlineUTC)
		ctrl.mu.Lock()
		genAfterStale := st.expandGraceGen
		ctrl.mu.Unlock()
		if genAfterStale != gen2 {
			t.Fatalf("expected stale/same-deadline calls to preserve gen=%d, got %d", gen2, genAfterStale)
		}
		if cur, _ := mgr.GetSwarm(snap.SwarmID); countElasticWorkers(cur) != 0 {
			t.Fatalf("expected 0 elastic workers before deadline, got %d", countElasticWorkers(cur))
		}

		// Advance fake clock past deadline WITHOUT calling onTurnLoopPeriodic; re-armed timer must wake automatically.
		clk.Advance(250 * time.Millisecond)
		waitUntil := time.Now().Add(4 * time.Second)
		for time.Now().Before(waitUntil) {
			cur, _ := mgr.GetSwarm(snap.SwarmID)
			if countElasticWorkers(cur) == 1 && cur.Tasks["t_early_wake"].Status == TaskStatusActive {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		t.Fatalf("expected re-armed timer to wake and claim t_early_wake without onTurnLoopPeriodic, workers=%d status=%s",
			countElasticWorkers(after), after.Tasks["t_early_wake"].Status)
	})

	t.Run("paused_fake_clock_5ms_before_expiry_respects_min_interval_and_close", func(t *testing.T) {
		ctx := context.Background()
		t.Setenv(EnvElasticExpandGraceSec, "30")
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 11, 5, 0, 0, time.UTC), "boot-gate-backoff")
		mgr.SetLineageClockForTests(clk.NowUTC)

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-backoff.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-backoff", true, nil)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_backoff", Purpose: "Verify min re-arm interval on paused fake clock", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		ctrl.mu.Lock()
		st := ctrl.swarms[snap.SwarmID]
		gen1 := st.expandGraceGen
		ctrl.mu.Unlock()

		// Pause fake clock 5ms before expiry and trigger early callback.
		clk.Advance(29*time.Second + 995*time.Millisecond)
		ctrl.onElasticExpandGraceTimer(snap.SwarmID, gen1)

		ctrl.mu.Lock()
		gen2 := st.expandGraceGen
		dueIn := time.Until(st.expandGraceTimerDue)
		ctrl.mu.Unlock()
		if gen2 != gen1+1 || dueIn < 20*time.Millisecond {
			t.Fatalf("expected re-arm with >=min interval (50ms target), got gen=%d->%d dueIn=%v", gen1, gen2, dueIn)
		}

		// Over 200ms with frozen fake clock, backoff (50->100->200ms) prevents tight 7ms looping.
		time.Sleep(200 * time.Millisecond)
		ctrl.mu.Lock()
		genAfter := st.expandGraceGen
		ctrl.mu.Unlock()
		if genAfter-gen2 > 4 {
			t.Fatalf("expected bounded backoff re-arms over 200ms (<=4), got %d (gen2=%d genAfter=%d)",
				genAfter-gen2, gen2, genAfter)
		}
		if cur, _ := mgr.GetSwarm(snap.SwarmID); countElasticWorkers(cur) != 0 {
			t.Fatalf("expected 0 elastic workers while fake clock paused before deadline, got %d", countElasticWorkers(cur))
		}

		// Close stops timer and prevents subsequent callbacks from re-arming.
		if err := mgr.DisableTurnLoop(); err != nil {
			t.Fatalf("DisableTurnLoop: %v", err)
		}
		ctrl.mu.Lock()
		genClosed := st.expandGraceGen
		ctrl.mu.Unlock()
		ctrl.onElasticExpandGraceTimer(snap.SwarmID, genClosed)
		ctrl.mu.Lock()
		stillPending := st.expandGracePending || st.expandGraceTimer != nil
		ctrl.mu.Unlock()
		if stillPending {
			t.Fatal("expected grace timer to stay cleared after Close")
		}
	})

	t.Run("periodic_takeover_waits_in_graceWG_and_races_cleanly_with_close", func(t *testing.T) {
		ctx := context.Background()
		t.Setenv(EnvElasticExpandGraceSec, "30")

		// Side A: periodic takeover begins before Close -> Close blocks on graceWG until wake exits.
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 11, 10, 0, 0, time.UTC), "boot-gate-close-a")
		mgr.SetLineageClockForTests(clk.NowUTC)
		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-close-a.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-close-a", true, nil)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_close_a", Purpose: "Hold periodic wake across Close", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		var enterOnce sync.Once
		var armed atomic.Bool
		ctrl.SetFaultHooks(&TurnLoopFaultHooks{
			BeforeActuatorCommit: func(actCtx context.Context, _, _ string, a contract.Action) error {
				if armed.Load() && a.Kind == contract.ActionExpand {
					enterOnce.Do(func() { close(entered) })
					<-release
					return actCtx.Err()
				}
				return nil
			},
		})
		clk.Advance(31 * time.Second)
		armed.Store(true)

		periodicDone := make(chan struct{})
		go func() {
			defer close(periodicDone)
			mgr.onTurnLoopPeriodic(ctx)
		}()
		select {
		case <-entered:
		case <-time.After(4 * time.Second):
			close(release)
			t.Fatal("timed out waiting for periodic grace wake to reach BeforeActuatorCommit")
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- ctrl.Close()
		}()
		select {
		case cErr := <-closeDone:
			close(release)
			t.Fatalf("expected Close to wait on graceWG while periodic wake is active, returned early: %v", cErr)
		case <-time.After(100 * time.Millisecond):
		}

		close(release)
		select {
		case <-periodicDone:
		case <-time.After(4 * time.Second):
			t.Fatal("timed out waiting for periodic wake goroutine to finish")
		}
		select {
		case cErr := <-closeDone:
			if cErr != nil {
				t.Fatalf("Close returned error: %v", cErr)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("timed out waiting for Close after releasing periodic wake")
		}

		// Side B: concurrent onTurnLoopPeriodic and Close right at grace expiry under -race.
		for i := range 8 {
			mRace, _, dRace := newTurnLoopTestManager(t, 8)
			cClk := contract.NewFakeClock(time.Date(2026, 12, 26, 11, 20+i, 0, 0, time.UTC), fmt.Sprintf("boot-gate-race-%d", i))
			mRace.SetLineageClockForTests(cClk.NowUTC)
			cCtrl, err := mRace.EnableTurnLoop(ctx, TurnLoopConfig{
				DBPath:           filepath.Join(dRace, fmt.Sprintf("tl-gate-race-%d.sqlite", i)),
				Clock:            cClk,
				HostRuntime:      contract.RuntimeCodex,
				DriverHooksWired: true,
			})
			if err != nil {
				t.Fatalf("iter %d EnableTurnLoop: %v", i, err)
			}
			sRace, ccRace := initImplicitAutoSettleSwarm(t, mRace, fmt.Sprintf("gate-race-%d", i), true, nil)
			if _, err := mRace.CreateTasksBatch(sRace.SwarmID, ccRace, []CreateTaskRequest{
				{Name: fmt.Sprintf("t_race_%d", i), Purpose: "Race periodic vs Close", ReadOnly: true},
			}); err != nil {
				t.Fatalf("iter %d CreateTasksBatch: %v", i, err)
			}
			cClk.Advance(31 * time.Second)
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				mRace.onTurnLoopPeriodic(ctx)
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = cCtrl.Close()
			}()
			close(start)
			wg.Wait()

			cCtrl.mu.Lock()
			stRace := cCtrl.swarms[sRace.SwarmID]
			leaked := stRace != nil && (stRace.expandGracePending || stRace.expandGraceTimer != nil)
			cCtrl.mu.Unlock()
			if leaked {
				t.Fatalf("iter %d: expected no leaked grace timer after concurrent Close", i)
			}
		}
	})

	t.Run("actuation_overlap_retries_on_frozen_fake_clock", func(t *testing.T) {
		ctx := context.Background()
		t.Setenv(EnvElasticExpandGraceSec, "30")
		mgr, _, dir := newTurnLoopTestManager(t, 8)
		clk := contract.NewFakeClock(time.Date(2026, 12, 26, 11, 40, 0, 0, time.UTC), "boot-gate-act")
		mgr.SetLineageClockForTests(clk.NowUTC)

		ctrl, err := mgr.EnableTurnLoop(ctx, TurnLoopConfig{
			DBPath:           filepath.Join(dir, "tl-gate-act.sqlite"),
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
		})
		if err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}

		snap, coordConv := initImplicitAutoSettleSwarm(t, mgr, "gate-act", true, nil)
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_act_retry", Purpose: "Retry after actuation finishes", ReadOnly: true},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}

		ctrl.mu.Lock()
		gen1 := ctrl.swarms[snap.SwarmID].expandGraceGen
		ctrl.mu.Unlock()

		clk.Advance(31 * time.Second)
		leave := ctrl.enterActuation(snap.SwarmID)
		ctrl.onElasticExpandGraceTimer(snap.SwarmID, gen1)
		leave()

		// Without advancing fake clock further or calling onTurnLoopPeriodic, retry timer must claim task.
		waitUntil := time.Now().Add(4 * time.Second)
		for time.Now().Before(waitUntil) {
			cur, _ := mgr.GetSwarm(snap.SwarmID)
			if countElasticWorkers(cur) == 1 && cur.Tasks["t_act_retry"].Status == TaskStatusActive {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		after, _ := mgr.GetSwarm(snap.SwarmID)
		t.Fatalf("expected actuation-overlap retry to claim t_act_retry, workers=%d status=%s",
			countElasticWorkers(after), after.Tasks["t_act_retry"].Status)
	})
}
