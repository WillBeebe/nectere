package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestNC1_AttenuatedSubRolesAndStrictRequiredWitnessesBan(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	reg := NewAgentRegistryFromDescriptors([]AgentDescriptor{
		{
			Name:                    "conflict-arbiter",
			DefaultRole:             RoleBroker,
			QuotaClass:              QuotaClassStandard,
			CapabilityTags:          []string{"workspace_bus"},
			KickoffTemplate:         "Always check interface_reservation before handoff.",
			DefaultPermissionPolicy: schema.PermissionPolicyStrict,
		},
		{
			Name:        "liveness-healer",
			DefaultRole: RoleHealer,
			QuotaClass:  QuotaClassZeroToken,
			CommandSpec: &CommandSpec{Command: "nectere-liveness-detector"},
		},
	})
	mgr.SetAgentRegistry(reg)

	coordConv := "conv-coord-nc1"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NC-1 Sub-Roles & Witness Ban",
		GoalPurpose:       "Verify attenuated sub-roles and strict RequiredWitnesses ban",
		CoordinatorConvID: coordConv,
		PermissionPolicy:  schema.PermissionPolicyYOLO,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	// 1. Spawn verifiers + all 5 attenuated sub-roles (including registry-inferred role/quota/tags/policy).
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "ver-1", Role: RoleVerifier, Brief: "Witness 1", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "ver-2", Role: RoleVerifier, Brief: "Witness 2", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Broker inferred from AgentRegistry (Role="", QuotaClass="", PermissionPolicy="" omitted!).
	broker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "brk-1", Agent: "conflict-arbiter", Brief: "Arbitrate workspace paths",
	})
	if err != nil {
		t.Fatalf("spawn broker via registry: %v", err)
	}
	if broker.Role != RoleBroker || broker.QuotaClass != QuotaClassStandard ||
		broker.PermissionPolicy != schema.PermissionPolicyStrict || !slices.Contains(broker.CapabilityTags, "workspace_bus") {
		t.Fatalf("expected registry-inferred broker fields, got %+v", broker)
	}

	// Remaining 4 attenuated sub-roles explicitly spawned.
	for _, spec := range []struct {
		name string
		role string
	}{
		{"heal-1", RoleHealer},
		{"op-1", RoleOperator},
		{"acc-1", RoleAccordCompiler},
		{"act-1", RoleActuator},
	} {
		mem, sErr := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: sid, CallerConvID: coordConv, Name: spec.name, Role: spec.role, Brief: "Attenuated " + spec.role,
		})
		if sErr != nil {
			t.Fatalf("spawn %s (%s): %v", spec.name, spec.role, sErr)
		}
		if mem.Role != spec.role {
			t.Fatalf("spawned %s role=%q, want %q", spec.name, mem.Role, spec.role)
		}
		// Attenuated sub-roles cannot create tasks or spawn members.
		if _, cErr := mgr.CreateTask(CreateTaskRequest{
			SwarmID: sid, CallerConvID: mem.ConversationID, Name: "bad_" + spec.name, Purpose: "should fail",
		}); cErr == nil {
			t.Fatalf("attenuated sub-role %s should not be allowed to create tasks", spec.role)
		}
		if _, spErr := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: sid, CallerConvID: mem.ConversationID, Name: "child_" + spec.name, Role: RoleWorker, Brief: "should fail",
		}); spErr == nil {
			t.Fatalf("attenuated sub-role %s should not be allowed to spawn members", spec.role)
		}
	}

	// 2. Planner WITHOUT PermitAssignWitnesses vs Planner WITH coordinator-delegated PermitAssignWitnesses.
	plainPlanner, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "plan-plain", Role: RolePlanner, Brief: "Standard planner",
	})
	if err != nil {
		t.Fatal(err)
	}
	delegatedPlanner, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "plan-deleg", Role: RolePlanner,
		Permissions: []string{PermitAssignWitnesses}, Brief: "Delegated planner",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Privilege escalation check: planner MUST NOT be able to grant PermitAssignWitnesses to spawned members!
	if _, escErr := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: plainPlanner.ConversationID, Name: "escalated",
		Role: RoleWorker, Permissions: []string{PermitAssignWitnesses}, Brief: "Should fail",
	}); escErr == nil || !strings.Contains(escErr.Error(), "only coordinator may grant explicit member permissions") {
		t.Fatalf("expected coordinator-only permission grant error, got %v", escErr)
	}

	// Plain planner CANNOT set Witnesses on CreateTask!
	if _, cErr := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: plainPlanner.ConversationID, Name: "t_plan_bad",
		Purpose: "Planner tries to pick witnesses", Witnesses: []string{v1.Name},
	}); cErr == nil || !strings.Contains(cErr.Error(), PermitAssignWitnesses) {
		t.Fatalf("expected RequiredWitnesses ban error for plain planner CreateTask, got %v", cErr)
	}

	// Plain planner CAN create task with empty Witnesses (coordinator/engine selects witnesses).
	if _, cErr := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: plainPlanner.ConversationID, Name: "t_plan_ok",
		Purpose: "Planner creates task without mutating witnesses",
	}); cErr != nil {
		t.Fatalf("plain planner CreateTask without witnesses should succeed: %v", cErr)
	}

	// Coordinator pins t_pinned to ver-1.
	if _, cErr := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_pinned",
		Purpose: "Coordinator-pinned witness task", Witnesses: []string{v1.Name},
	}); cErr != nil {
		t.Fatal(cErr)
	}

	// Plain planner CANNOT override pinned witness to ver-2 in ClaimTask!
	if _, clErr := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: plainPlanner.ConversationID, TaskName: "t_pinned",
		Assignee: broker.Name, Witnesses: []string{v2.Name},
	}); clErr == nil || !strings.Contains(clErr.Error(), PermitAssignWitnesses) {
		t.Fatalf("expected RequiredWitnesses override ban for plain planner ClaimTask, got %v", clErr)
	}

	// Broker CANNOT override pinned witness to ver-2 in ClaimTask!
	if _, clErr := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: broker.ConversationID, TaskName: "t_pinned",
		Witness: v2.Name,
	}); clErr == nil || !strings.Contains(clErr.Error(), PermitAssignWitnesses) {
		t.Fatalf("expected RequiredWitnesses override ban for broker ClaimTask, got %v", clErr)
	}

	// Broker CAN claim t_pinned when echoing exact coordinator-pinned witness (or omitting witness)!
	claimed, clErr := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: broker.ConversationID, TaskName: "t_pinned",
		Witness: v1.Name,
	})
	if clErr != nil {
		t.Fatalf("broker ClaimTask echoing exact pinned witness should succeed: %v", clErr)
	}
	if !slices.Equal(claimed.RequiredWitnesses, []string{v1.Name}) {
		t.Fatalf("expected pinned witness [%s], got %v", v1.Name, claimed.RequiredWitnesses)
	}

	// Delegated planner WITH PermitAssignWitnesses CAN set & override witnesses!
	if _, cErr := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: delegatedPlanner.ConversationID, Name: "t_deleg",
		Purpose: "Delegated witness task", Witnesses: []string{v1.Name},
	}); cErr != nil {
		t.Fatalf("delegated planner CreateTask with witnesses should succeed: %v", cErr)
	}
	claimedDeleg, clErr := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: delegatedPlanner.ConversationID, TaskName: "t_deleg",
		Assignee: "op-1", Witnesses: []string{v1.Name, v2.Name},
	})
	if clErr != nil {
		t.Fatalf("delegated planner ClaimTask with witness override should succeed: %v", clErr)
	}
	if len(claimedDeleg.RequiredWitnesses) != 2 {
		t.Fatalf("expected 2 witnesses on delegated task, got %v", claimedDeleg.RequiredWitnesses)
	}
}

func TestNC1_QuotaClassRoutingAndVerifierReserve(t *testing.T) {
	// 1. Orthogonal Flash Next standard routing preserved.
	if got := resolveAutoModelWithQuotaClass(RoleWorker, QuotaClassStandard, 2, 0, 0, "", nil); got != "flash-next" {
		t.Fatalf("standard quota_class auto model = %q, want flash-next", got)
	}
	if got := resolveAutoModelWithQuotaClass(RoleBroker, "", 2, 0, 0, "", nil); got != "flash-next" {
		t.Fatalf("broker default quota_class auto model = %q, want flash-next", got)
	}
	if got := resolveAutoModelWithQuotaClass(RoleHealer, QuotaClassZeroToken, 2, 0, 0, "", nil); got != "" {
		t.Fatalf("zero_token quota_class auto model = %q, want empty", got)
	}
	if got := resolveAutoModelWithQuotaClass(RoleWorker, QuotaClassVerifier, 2, 0, 1, "", nil); got != "opus-high" {
		t.Fatalf("verifier quota_class auto model = %q, want opus-high", got)
	}

	// 2. 40% VerifierReservePct protection driven by quota_class (not just binary role == verifier).
	models := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)", QuotaKnown: true, QuotaPct: 30.0, BucketID: "anthropic-wtu"},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)", QuotaKnown: true, QuotaPct: 80.0, BucketID: "gemini-4-hydrogen"},
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", Label: "Gemini 4 Hydrogen (Medium)", QuotaKnown: true, QuotaPct: 80.0, BucketID: "gemini-4-hydrogen"},
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini 4 Flash Next", QuotaKnown: true, QuotaPct: 80.0, BucketID: "gemini-4-flash"},
		{ModelEnum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini 4 Flash Lite", QuotaKnown: true, QuotaPct: 80.0, BucketID: "gemini-4-flash-lite"},
	}
	bc := NewBucketQuotaController(4)
	bc.UpdateFromModels(models)

	// Bucket controller: standard/trivial/broker blocked at 30% <= 40% reserve; verifier allowed!
	if bc.TryAcquireForQuotaClass("anthropic-wtu", QuotaClassStandard, RoleVerifier) {
		t.Fatal("quota_class=standard MUST NOT draw from 40% verifier reserve even when role=verifier")
	}
	if bc.TryAcquireForQuotaClass("anthropic-wtu", QuotaClassTrivial, RoleBroker) {
		t.Fatal("quota_class=trivial MUST NOT draw from 40% verifier reserve")
	}
	if !bc.TryAcquireForQuotaClass("anthropic-wtu", QuotaClassVerifier, RoleWorker) {
		t.Fatal("quota_class=verifier MUST be permitted to draw from 40% verifier reserve")
	}

	// Cascade resolver: quota_class=verifier stays on Opus at 30%; quota_class=standard spills to Google!
	decVer, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:      "opus-high",
		Role:           RoleVerifier,
		QuotaClass:     QuotaClassVerifier,
		AllowSpillover: true,
		Buckets:        bc,
	})
	if err != nil {
		t.Fatalf("ResolveModelWithCascadeFromModels(verifier): %v", err)
	}
	if decVer.Resolved.Enum != "MODEL_CLAUDE_OPUS_5_5_HIGH" {
		t.Fatalf("verifier quota_class at 30%% should stay on Opus opus-high, got %s (%s)", decVer.Resolved.Enum, decVer.Note)
	}

	decStd, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:      "opus-high",
		Role:           RoleVerifier,
		QuotaClass:     QuotaClassStandard,
		AllowSpillover: true,
		Buckets:        bc,
	})
	if err != nil {
		t.Fatalf("ResolveModelWithCascadeFromModels(standard): %v", err)
	}
	if !decStd.FallbackFrom3P || decStd.Family != "google" {
		t.Fatalf("standard quota_class at 30%% <= 40%% reserve should spill to Google, got %+v", decStd)
	}

	// Cascade resolver: zero_token short-circuits cleanly.
	decZT, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:  "auto",
		Role:       RoleHealer,
		QuotaClass: QuotaClassZeroToken,
		Buckets:    bc,
	})
	if err != nil {
		t.Fatalf("ResolveModelWithCascadeFromModels(zero_token): %v", err)
	}
	if decZT.Operator != "zero_token" || decZT.Resolved.Enum != "" {
		t.Fatalf("expected zero_token short-circuit, got %+v", decZT)
	}
}

func TestNC1_WatchdogStrictReadOnlyAutoApproveVsMutatingPending(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.watchdog.Stop()
	mgr.waker.Stop()

	sink := &recordingSink{}
	telemetry.Default().SetSink(sink)
	defer telemetry.Default().SetSink(nil)

	wd := newSwarmWatchdog(mgr, ls, 20*time.Millisecond)
	coordConv := "conv-coord-strict-reconcile"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Strict Read-Only Reconciliation",
		GoalPurpose:       "Verify strict read-only auto-approves while mutating stays pending",
		PermissionPolicy:  schema.PermissionPolicyStrict,
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}

	wStrict, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:          snap.SwarmID,
		CallerConvID:     coordConv,
		Name:             "wstrict",
		Role:             RoleBroker,
		PermissionPolicy: schema.PermissionPolicyStrict,
		Brief:            "Strict read-only broker",
	})
	if err != nil {
		t.Fatal(err)
	}

	ls.mu.Lock()
	ls.statuses[wStrict.ConversationID] = "CASCADE_RUN_STATUS_RUNNING"
	ls.waitingSteps[wStrict.ConversationID] = []lsclient.WaitingStep{
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      1,
			Kind:           "permission",
			PermissionSpec: map[string]any{"tool": "read_file", "path": "internal/swarm/engine.go"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      2,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "git status"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      3,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "rm -rf /tmp/read_me"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      4,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "git diff --output=/tmp/pwn"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      5,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "rg --pre=/tmp/evil.sh pattern"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      6,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "./cat go.mod"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      7,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "git grep -Osh foo"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      8,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "git grep --open=rm foo"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      9,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "git diff --outp=/tmp/x"},
		},
	}
	ls.mu.Unlock()

	wd.tick()
	wd.wg.Wait()

	// Steps #1 and #2 (strict read-only) MUST auto-approve via EvaluatePermission; steps #3..#9 MUST remain pending manual!
	if got := sink.count("permission_resolved", "ok"); got != 2 {
		t.Fatalf("permission_resolved ok events = %d, want 2 (read_file + git status)", got)
	}
	if got := sink.count("permission_resolved", "strict_pending"); got != 7 {
		t.Fatalf("permission_resolved strict_pending events = %d, want 7 (mutating/bypass commands)", got)
	}

	cur, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm failed")
	}
	pendingCount := 0
	resolvedCount := 0
	for _, ev := range cur.Attention {
		if ev.Kind == "pending_permission" && ev.Pending {
			pendingCount++
			if ev.StepIndex < 3 || ev.StepIndex > 9 {
				t.Fatalf("expected only steps #3..#9 pending_permission, got step #%d", ev.StepIndex)
			}
		}
		if ev.Kind == "permission_resolved" {
			resolvedCount++
		}
	}
	if pendingCount != 7 || resolvedCount != 2 {
		t.Fatalf("expected 7 pending_permission and 2 permission_resolved, got pending=%d resolved=%d attention=%+v", pendingCount, resolvedCount, cur.Attention)
	}
}

func TestNC1_WaitForGraph_CyclesStallsAndLinearScale(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	// 1. Cycle + Orphan + Stall + Terminal-Dep Block detection.
	snap := &SwarmSnapshot{
		SwarmID: "swm-wf-1",
		Status:  SwarmStatusActive,
		Members: map[string]*MemberRecord{
			"coord": {Name: "coord", Role: RoleCoordinator, State: MemberStateWorking, LastActiveAt: now},
			"wdead": {Name: "wdead", Role: RoleWorker, State: MemberStateKilled, LastActiveAt: now.Add(-10 * time.Minute)},
			"vdead": {Name: "vdead", Role: RoleVerifier, State: MemberStateKilled, LastActiveAt: now.Add(-10 * time.Minute)},
			"vlive": {Name: "vlive", Role: RoleVerifier, State: MemberStateWaiting, LastActiveAt: now},
		},
		TaskOrder: []string{"t_cyc_a", "t_cyc_b", "t_orphan", "t_downstream", "t_rep", "t_failed_up", "t_blocked"},
		Tasks: map[string]*TaskRecord{
			"t_cyc_a": {
				Name: "t_cyc_a", Status: TaskStatusWaitingDeps,
				PendingDeps: []PendingTaskDep{{TaskName: "t_cyc_b"}},
				UpdatedAt:   now,
			},
			"t_cyc_b": {
				Name: "t_cyc_b", Status: TaskStatusWaitingDeps,
				PendingDeps: []PendingTaskDep{{TaskName: "t_cyc_a"}},
				UpdatedAt:   now,
			},
			"t_orphan": {
				Name: "t_orphan", Status: TaskStatusActive, Assignee: "wdead",
				UpdatedAt: now.Add(-12 * time.Minute),
			},
			"t_downstream": {
				Name: "t_downstream", Status: TaskStatusWaitingDeps,
				PendingDeps: []PendingTaskDep{{TaskName: "t_orphan"}},
				UpdatedAt:   now,
			},
			"t_rep": {
				Name: "t_rep", Status: TaskStatusReported, Assignee: "wdead",
				RequiredWitnesses: []string{"vdead"},
				UpdatedAt:         now,
			},
			"t_failed_up": {
				Name: "t_failed_up", Status: TaskStatusRejected,
				UpdatedAt: now,
			},
			"t_blocked": {
				Name: "t_blocked", Status: TaskStatusWaitingDeps,
				PendingDeps: []PendingTaskDep{{TaskName: "t_failed_up", Outcome: nex.TaskAccepted}},
				UpdatedAt:   now,
			},
		},
		Accords: map[string]*AccordRecord{
			"g1": {
				GateID:    "g1",
				Phase:     nex.AccordPhaseOpen,
				Voters:    []string{"vlive"},
				UpdatedAt: now.Add(-15 * time.Minute),
			},
		},
	}

	rep := BuildWaitForGraph(snap, now, 5*time.Minute)
	if rep.Healthy {
		t.Fatal("expected unhealthy wait-for report")
	}
	if len(rep.Cycles) != 1 || !slices.Equal(rep.Cycles[0].Nodes, []string{"task:t_cyc_a", "task:t_cyc_b"}) {
		t.Fatalf("expected 1 cycle [task:t_cyc_a task:t_cyc_b], got %+v", rep.Cycles)
	}

	gotKinds := make(map[string]WaitForStall)
	for _, st := range rep.Stalls {
		gotKinds[st.Kind] = st
	}
	for _, wantKind := range []string{"orphan_assignee", "orphan_witness", "stalled_task", "stalled_accord", "blocked_by_terminal_dep"} {
		if _, ok := gotKinds[wantKind]; !ok {
			t.Fatalf("missing expected stall kind %q in %+v", wantKind, rep.Stalls)
		}
	}
	if !slices.Contains(gotKinds["orphan_assignee"].ImpactedNodes, "task:t_downstream") {
		t.Fatalf("expected task:t_downstream in orphan_assignee ImpactedNodes, got %v", gotKinds["orphan_assignee"].ImpactedNodes)
	}

	// 2. O(V+E) scale check: 500 tasks in a chain must complete quickly and cleanly.
	big := &SwarmSnapshot{
		SwarmID:   "swm-big",
		Status:    SwarmStatusActive,
		Members:   map[string]*MemberRecord{"w1": {Name: "w1", Role: RoleWorker, State: MemberStateWorking, LastActiveAt: now}},
		TaskOrder: make([]string, 500),
		Tasks:     make(map[string]*TaskRecord, 500),
	}
	for i := 0; i < 500; i++ {
		tn := fmt.Sprintf("t_%03d", i)
		big.TaskOrder[i] = tn
		rec := &TaskRecord{Name: tn, Status: TaskStatusWaitingDeps, UpdatedAt: now}
		if i > 0 {
			rec.PendingDeps = []PendingTaskDep{{TaskName: fmt.Sprintf("t_%03d", i-1)}}
		} else {
			rec.Status = TaskStatusActive
			rec.Assignee = "w1"
		}
		big.Tasks[tn] = rec
	}
	start := time.Now()
	bigRep := BuildWaitForGraph(big, now, 5*time.Minute)
	if dur := time.Since(start); dur > 2*time.Second {
		t.Fatalf("O(V+E) wait-for graph on 500 nodes took too long: %v", dur)
	}
	if !bigRep.Healthy || bigRep.NodeCount != 501 || bigRep.EdgeCount != 500 {
		t.Fatalf("unexpected 500-node waitfor report: healthy=%v V=%d E=%d", bigRep.Healthy, bigRep.NodeCount, bigRep.EdgeCount)
	}
}
