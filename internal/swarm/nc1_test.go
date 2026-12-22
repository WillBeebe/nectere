package swarm

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestNC1_AttenuatedSubRolesAndStrictRequiredWitnessesBan(t *testing.T) {
	h := newTestHarness(t)
	h.mgr.SetAgentRegistry(NewAgentRegistryFromDescriptors([]AgentDescriptor{
		{
			Name: "conflict-arbiter", DefaultRole: RoleBroker, QuotaClass: QuotaClassStandard,
			CapabilityTags: []string{"workspace_bus"}, KickoffTemplate: "Always check interface_reservation before handoff.",
			DefaultPermissionPolicy: schema.PermissionPolicyStrict,
		},
		{
			Name: "liveness-healer", DefaultRole: RoleHealer, QuotaClass: QuotaClassZeroToken,
			CommandSpec: &CommandSpec{Command: "nectere-liveness-detector"},
		},
	}))

	f := h.initSwarm("conv-coord-nc1", "NC-1 Sub-Roles & Witness Ban", "Verify attenuated sub-roles and strict RequiredWitnesses ban",
		func(r *InitSwarmRequest) { r.PermissionPolicy = schema.PermissionPolicyYOLO })

	v1 := f.spawn("ver-1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	v2 := f.spawn("ver-2", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	broker := f.spawn("brk-1", "", "", func(r *SpawnMemberRequest) {
		r.Agent = "conflict-arbiter"
		r.Brief = "Arbitrate workspace paths"
	})
	wantTrue(t, broker.Role == RoleBroker && broker.QuotaClass == QuotaClassStandard &&
		broker.PermissionPolicy == schema.PermissionPolicyStrict && slices.Contains(broker.CapabilityTags, "workspace_bus"),
		"expected registry-inferred broker fields, got %+v", broker)

	for _, spec := range []struct{ name, role string }{
		{"heal-1", RoleHealer}, {"op-1", RoleOperator}, {"acc-1", RoleAccordCompiler}, {"act-1", RoleActuator},
	} {
		mem := f.spawn(spec.name, spec.role, "")
		wantEq(t, mem.Role, spec.role, "role "+spec.name)
		_, cErr := h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: mem.ConversationID, Name: "bad_" + spec.name, Purpose: "should fail"})
		wantErr(t, cErr)
		_, sErr := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: f.id, CallerConvID: mem.ConversationID, Name: "child_" + spec.name, Role: RoleWorker, Brief: "should fail"})
		wantErr(t, sErr)
	}

	plainPlanner := f.spawn("plan-plain", RolePlanner, "")
	delegPlanner := f.spawn("plan-deleg", RolePlanner, "", func(r *SpawnMemberRequest) { r.Permissions = []string{PermitAssignWitnesses} })

	_, escErr := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: f.id, CallerConvID: plainPlanner.ConversationID, Name: "escalated",
		Role: RoleWorker, Permissions: []string{PermitAssignWitnesses}, Brief: "Should fail",
	})
	wantErr(t, escErr, "only coordinator may grant explicit member permissions")

	_, cErr := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID: f.id, CallerConvID: plainPlanner.ConversationID, Name: "t_plan_bad", Purpose: "Planner picks witnesses", Witnesses: []string{v1.Name},
	})
	wantErr(t, cErr, PermitAssignWitnesses)

	noErr(t, drop(h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: plainPlanner.ConversationID, Name: "t_plan_ok", Purpose: "no witness"})), "plain planner CreateTask")
	f.task("t_pinned", "Coordinator-pinned witness task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })

	_, clErr := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: f.id, CallerConvID: plainPlanner.ConversationID, TaskName: "t_pinned", Assignee: broker.Name, Witnesses: []string{v2.Name},
	})
	wantErr(t, clErr, PermitAssignWitnesses)
	_, clErr2 := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: f.id, CallerConvID: broker.ConversationID, TaskName: "t_pinned", Witness: v2.Name,
	})
	wantErr(t, clErr2, PermitAssignWitnesses)

	claimed, err := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: f.id, CallerConvID: broker.ConversationID, TaskName: "t_pinned", Witness: v1.Name,
	})
	noErr(t, err, "broker ClaimTask echoing pinned witness")
	wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{v1.Name}), "got witnesses %v", claimed.RequiredWitnesses)

	noErr(t, drop(h.mgr.CreateTask(CreateTaskRequest{
		SwarmID: f.id, CallerConvID: delegPlanner.ConversationID, Name: "t_deleg", Purpose: "Delegated witness task", Witnesses: []string{v1.Name},
	})), "delegated CreateTask")
	claimedDeleg, err := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: f.id, CallerConvID: delegPlanner.ConversationID, TaskName: "t_deleg", Assignee: "op-1", Witnesses: []string{v1.Name, v2.Name},
	})
	noErr(t, err, "delegated ClaimTask")
	wantEq(t, len(claimedDeleg.RequiredWitnesses), 2, "delegated witnesses")
}

func TestNC1_QuotaClassRoutingAndVerifierReserve(t *testing.T) {
	t.Setenv(Env3PVerifierFloorPct, "")
	t.Setenv(EnvWTUOpBFloorPct, "")
	stdAlias := ModelForCostTier(CostTierStandard)
	for _, tc := range []struct{ role, qc, want string }{
		{RoleWorker, QuotaClassStandard, stdAlias},
		{RoleBroker, "", stdAlias},
		{RoleHealer, QuotaClassZeroToken, ""},
		{RoleWorker, QuotaClassVerifier, "opus-low"},
	} {
		wantEq(t, resolveAutoModelWithQuotaClass(tc.role, tc.qc, 2, 0, 0, "", nil), tc.want, tc.role+"/"+tc.qc)
	}
	wantEq(t, resolveAutoModelWithQuotaClass(RoleWorker, QuotaClassVerifier, 2, 0, 1, "", nil), "opus-low", "verifier parity")

	// The pure cascade evaluator matches the enrolled registry enums. Keep
	// the fixture on those IDs so this exercises reserve routing, not fallback
	// resolution for a missing catalog entry.
	models := []lsclient.ModelInfo{
		{ModelEnum: "opus-high", Label: "Claude Opus (High)", QuotaKnown: true, QuotaPct: 30.0, BucketID: "anthropic-3p"},
		{ModelEnum: "pro-max", Label: "Gemini Pro Max", QuotaKnown: true, QuotaPct: 80.0, BucketID: "google-pro"},
		{ModelEnum: "pro", Label: "Gemini Pro", QuotaKnown: true, QuotaPct: 80.0, BucketID: "google-pro"},
		{ModelEnum: "flash", Label: "Gemini Flash", QuotaKnown: true, QuotaPct: 80.0, BucketID: "google-flash"},
		{ModelEnum: "flash-lite", Label: "Gemini Flash Lite", QuotaKnown: true, QuotaPct: 80.0, BucketID: "google-flash-lite"},
	}
	bc := NewBucketQuotaController(4)
	bc.UpdateFromModels(models)

	wantTrue(t, !bc.TryAcquireForQuotaClass("anthropic-3p", QuotaClassStandard, RoleVerifier), "standard must not use reserve")
	wantTrue(t, !bc.TryAcquireForQuotaClass("anthropic-3p", QuotaClassTrivial, RoleBroker), "trivial must not use reserve")
	wantTrue(t, bc.TryAcquireForQuotaClass("anthropic-3p", QuotaClassVerifier, RoleWorker), "verifier must use reserve")

	decVer, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, QuotaClass: QuotaClassVerifier, AllowSpillover: true, Buckets: bc,
	})
	noErr(t, err, "cascade verifier")
	wantEq(t, decVer.Resolved.Enum, "opus-high", "verifier stays opus-high")

	decStd, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, QuotaClass: QuotaClassStandard, AllowSpillover: true, Buckets: bc,
	})
	noErr(t, err, "cascade standard")
	wantTrue(t, decStd.FallbackFrom3P && decStd.Family == "google", "standard spills to Google: %+v", decStd)

	decZT, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto", Role: RoleHealer, QuotaClass: QuotaClassZeroToken, Buckets: bc,
	})
	noErr(t, err, "cascade zero_token")
	wantTrue(t, decZT.Operator == "zero_token" && decZT.Resolved.Enum == "", "expected zero_token short-circuit: %+v", decZT)
}

func TestNC1_PromptSupervisorStrictReadOnlyAutoApproveVsMutatingPending(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	sink := newTestTelemetrySink(t)
	wd := newSwarmPromptSupervisor(h.mgr, h.ls, h.mgr.executionHost(), 20*time.Millisecond)
	defer wd.Stop()

	f := h.initSwarm("conv-coord-strict-reconcile", "Strict Read-Only Reconciliation",
		"Verify strict read-only auto-approves while mutating stays pending",
		func(r *InitSwarmRequest) { r.PermissionPolicy = schema.PermissionPolicyStrict })
	wStrict := f.spawn("wstrict", RoleBroker, "", func(r *SpawnMemberRequest) {
		r.PermissionPolicy = schema.PermissionPolicyStrict
	})

	specs := []map[string]any{
		{"tool": "read_file", "path": "internal/swarm/engine.go"},
		{"command": "git status"},
		{"command": "rm -rf /tmp/read_me"},
		{"command": "git diff --output=/tmp/pwn"},
		{"command": "rg --pre=/tmp/evil.sh pattern"},
		{"command": "./cat go.mod"},
		{"command": "git grep -Osh foo"},
		{"command": "git grep --open=rm foo"},
		{"command": "git diff --outp=/tmp/x"},
	}
	steps := make([]lsclient.WaitingStep, len(specs))
	for i, sp := range specs {
		steps[i] = lsclient.WaitingStep{
			ConversationID: wStrict.ConversationID, TrajectoryID: "traj-strict",
			StepIndex: uint32(i + 1), Kind: "permission", PermissionSpec: sp,
		}
	}
	h.ls.setStatus(wStrict.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	h.ls.setWaitingSteps(wStrict.ConversationID, steps...)

	wd.tick()
	wd.Join()

	wantEq(t, sink.count("prompt_supervisor", "permission_resolved", "ok"), 2, "permission_resolved ok")
	wantEq(t, sink.count("prompt_supervisor", "permission_resolved", "strict_pending"), 7, "permission_resolved strict_pending")

	cur := f.state()
	pendingCount, resolvedCount := 0, 0
	for _, ev := range cur.Attention {
		if ev.Kind == "pending_permission" && ev.Pending {
			pendingCount++
			wantTrue(t, ev.StepIndex >= 3 && ev.StepIndex <= 9, "unexpected pending step #%d", ev.StepIndex)
		}
		if ev.Kind == "permission_resolved" {
			resolvedCount++
		}
	}
	wantTrue(t, pendingCount == 7 && resolvedCount == 2, "pending=%d resolved=%d", pendingCount, resolvedCount)
}

func TestNC1_WaitForGraph_CyclesStallsAndLinearScale(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	snap := &SwarmSnapshot{
		SwarmID: "swm-wf-1", Status: SwarmStatusActive,
		Members: map[string]*MemberRecord{
			"coord": {Name: "coord", Role: RoleCoordinator, State: MemberStateWorking, LastActiveAt: now},
			"wdead": {Name: "wdead", Role: RoleWorker, State: MemberStateKilled, LastActiveAt: now.Add(-10 * time.Minute)},
			"vdead": {Name: "vdead", Role: RoleVerifier, State: MemberStateKilled, LastActiveAt: now.Add(-10 * time.Minute)},
			"vlive": {Name: "vlive", Role: RoleVerifier, State: MemberStateWaiting, LastActiveAt: now},
		},
		TaskOrder: []string{"t_cyc_a", "t_cyc_b", "t_orphan", "t_downstream", "t_rep", "t_failed_up", "t_blocked"},
		Tasks: map[string]*TaskRecord{
			"t_cyc_a":      {Name: "t_cyc_a", Status: TaskStatusWaitingDeps, PendingDeps: []PendingTaskDep{{TaskName: "t_cyc_b"}}, UpdatedAt: now},
			"t_cyc_b":      {Name: "t_cyc_b", Status: TaskStatusWaitingDeps, PendingDeps: []PendingTaskDep{{TaskName: "t_cyc_a"}}, UpdatedAt: now},
			"t_orphan":     {Name: "t_orphan", Status: TaskStatusActive, Assignee: "wdead", UpdatedAt: now.Add(-12 * time.Minute)},
			"t_downstream": {Name: "t_downstream", Status: TaskStatusWaitingDeps, PendingDeps: []PendingTaskDep{{TaskName: "t_orphan"}}, UpdatedAt: now},
			"t_rep":        {Name: "t_rep", Status: TaskStatusReported, Assignee: "wdead", RequiredWitnesses: []string{"vdead"}, UpdatedAt: now},
			"t_failed_up":  {Name: "t_failed_up", Status: TaskStatusRejected, UpdatedAt: now},
			"t_blocked":    {Name: "t_blocked", Status: TaskStatusWaitingDeps, PendingDeps: []PendingTaskDep{{TaskName: "t_failed_up", Outcome: nex.TaskAccepted}}, UpdatedAt: now},
		},
		Accords: map[string]*AccordRecord{
			"g1": {GateID: "g1", Phase: nex.AccordPhaseOpen, Voters: []string{"vlive"}, UpdatedAt: now.Add(-15 * time.Minute)},
		},
	}

	rep := BuildWaitForGraph(snap, now, 5*time.Minute)
	wantTrue(t, !rep.Healthy, "expected unhealthy wait-for report")
	wantTrue(t, len(rep.Cycles) == 1 && slices.Equal(rep.Cycles[0].Nodes, []string{"task:t_cyc_a", "task:t_cyc_b"}), "cycles: %+v", rep.Cycles)
	gotKinds := map[string]WaitForStall{}
	for _, st := range rep.Stalls {
		gotKinds[st.Kind] = st
	}
	for _, wantKind := range []string{"orphan_assignee", "orphan_witness", "stalled_task", "stalled_accord", "blocked_by_terminal_dep"} {
		_, ok := gotKinds[wantKind]
		wantTrue(t, ok, "missing stall kind %q in %+v", wantKind, rep.Stalls)
	}
	wantTrue(t, slices.Contains(gotKinds["orphan_assignee"].ImpactedNodes, "task:t_downstream"), "impacted: %v", gotKinds["orphan_assignee"].ImpactedNodes)

	big := &SwarmSnapshot{
		SwarmID: "swm-big", Status: SwarmStatusActive,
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
			rec.Status, rec.Assignee = TaskStatusActive, "w1"
		}
		big.Tasks[tn] = rec
	}
	start := time.Now()
	bigRep := BuildWaitForGraph(big, now, 5*time.Minute)
	wantTrue(t, time.Since(start) <= 2*time.Second, "500-node wait-for graph too slow")
	wantTrue(t, bigRep.Healthy && bigRep.NodeCount == 501 && bigRep.EdgeCount == 500,
		"unexpected 500-node report: healthy=%v V=%d E=%d", bigRep.Healthy, bigRep.NodeCount, bigRep.EdgeCount)
}
