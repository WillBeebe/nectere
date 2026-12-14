package swarm

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

func TestModelTaper_Fixes_StartRouterNoSelfCredit(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, _, runner := newTaperTestHarness(t, tr)

	// 1. Shadow mode: start decision is NOT applied, clean gen-1 accept must record baselineProfile ("frontier_heavy").
	fSh := h.initSwarm("conv-coord-fix-sh", "Shadow No Self-Credit", "Verify unacted shadow prediction records baselineProfile", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeShadow
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	wSh := spawnTaperable(fSh, "w-sh", "pro-next")
	spawnParked(fSh, "v-sh", RoleVerifier, "opus-high")
	fSh.task("t_sh_unacted", "Shadow unacted start router", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"fix/sh.go"} })
	fSh.claim("t_sh_unacted", wSh.Name)
	wantEq(t, fSh.state().Members[wSh.Name].ModelEnum, synthCodeProNext, "shadow mode must not switch model at start")
	fSh.report(wSh.Name, "t_sh_unacted", "shadow work")
	fSh.review("v-sh", "t_sh_unacted", false, "clean accept")

	// 2. A/B control arm: start decision is NOT applied, clean gen-1 accept must record baselineProfile ("frontier_heavy").
	fAB := h.initSwarm("conv-coord-fix-ab", "AB Control No Self-Credit", "Verify unacted control arm prediction records baselineProfile", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeAB
			p.TreatmentPct = 50
			p.StartRoutingEnabled = true
		})
	})
	ctrlTask := findTaskForArm("t_fix_ctrl_", fAB.id, TaperArmControl, 50)
	wCtrl := spawnTaperable(fAB, "w-ctrl", "pro-next")
	spawnParked(fAB, "v-ab", RoleVerifier, "opus-high")
	fAB.task(ctrlTask, "AB control unacted start router", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"fix/ctrl.go"} })
	fAB.claim(ctrlTask, wCtrl.Name)
	wantEq(t, fAB.state().Members[wCtrl.Name].ModelEnum, synthCodeProNext, "AB control arm must not switch model at start")
	fAB.report(wCtrl.Name, ctrlTask, "control work")
	fAB.review("v-ab", ctrlTask, false, "clean accept")

	// 3. Active mode with !prep.ShouldSwitch (CostTierCritical floor blocks step-down) vs applied start switch.
	fAct := h.initSwarm("conv-coord-fix-act", "Active ShouldSwitch Check", "Verify !ShouldSwitch records baselineProfile while applied switch records StartProfile", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	wNoSwitch := spawnTaperable(fAct, "w-nosw", "pro-next")
	wSwitched := spawnTaperable(fAct, "w-sw", "pro-next")
	spawnParked(fAct, "v-act", RoleVerifier, "opus-high")

	fAct.task("t_noswitch", "Critical floor prevents step-down", func(r *CreateTaskRequest) {
		r.CostTier = CostTierCritical
		r.OwnedPaths = []string{"fix/nosw.go"}
	})
	prepNoSw, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fAct.id, "t_noswitch", wNoSwitch.Name)
	noErr(t, err, "EvaluateTaskStart t_noswitch")
	wantTrue(t, prepNoSw != nil && !prepNoSw.ShouldSwitch, "CostTierCritical must leave prep.ShouldSwitch=false")
	fAct.claim("t_noswitch", wNoSwitch.Name)
	wantEq(t, fAct.state().Members[wNoSwitch.Name].ModelEnum, synthCodeProNext, "!ShouldSwitch must keep pro-next")
	fAct.report(wNoSwitch.Name, "t_noswitch", "done")
	fAct.review("v-act", "t_noswitch", false, "clean accept")

	fAct.task("t_applied", "Standard task switches to flash-next", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"fix/sw.go"}
	})
	fAct.claim("t_applied", wSwitched.Name)
	wantEq(t, fAct.state().Members[wSwitched.Name].ModelEnum, synthCodeFlashNext, "applied start switch moves pro-next -> flash-next")
	fAct.report(wSwitched.Name, "t_applied", "done")
	fAct.review("v-act", "t_applied", false, "clean accept")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush taper trials")
	noErr(t, runner.Flush(h.ctx), "flush shadow outcomes")

	joined, jErr := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookTaskStartRouter})
	noErr(t, jErr, "ListJoinedEvaluations task_start_router")

	byTask := make(map[string]decisions.JoinedEvaluation)
	for _, je := range joined {
		if je.Outcome != nil {
			byTask[je.Observation.TaskName] = je
		}
	}

	for _, unactedTask := range []string{"t_sh_unacted", ctrlTask, "t_noswitch"} {
		je, ok := byTask[unactedTask]
		wantTrue(t, ok, "expected joined start_router evaluation for %s", unactedTask)
		wantEq(t, je.Observation.PredictedLabel, "fast_standard", "predicted label for "+unactedTask)
		wantEq(t, je.Outcome.BaselineLabel, "frontier_heavy", "baseline label for "+unactedTask)
		wantEq(t, je.Outcome.ActualLabel, "frontier_heavy", "unacted decision must record baselineProfile as ActualLabel for "+unactedTask)
		wantTrue(t, je.Outcome.OutcomeSuccess != nil && *je.Outcome.OutcomeSuccess, "clean gen-1 accept keeps OutcomeSuccess=true for %s", unactedTask)
	}

	jeApplied, ok := byTask["t_applied"]
	wantTrue(t, ok, "expected joined start_router evaluation for t_applied")
	wantEq(t, jeApplied.Outcome.BaselineLabel, "frontier_heavy", "baseline label for t_applied")
	wantEq(t, jeApplied.Outcome.ActualLabel, "fast_standard", "applied start switch records StartProfile as ActualLabel")
	wantTrue(t, jeApplied.Outcome.OutcomeSuccess != nil && *jeApplied.Outcome.OutcomeSuccess, "t_applied OutcomeSuccess=true")
}

func TestModelTaper_Fixes_RemoteAggregateCostAndZeroTokens(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.92, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, tls, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-fix-rem", "Remote Cost & Zero-Token Tag", "Verify remote aggregate CostEstimateUSD==0 and zero-token tag", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(f, "v-rem", RoleVerifier, "opus-high")

	// 1. Remote Comlink worker with aggregate-only tokens (and stale LS cache guard for enqueueTrialFlush).
	wRemAgg := spawnTaperable(f, "w-rem-agg", "pro-next")
	ls := f.live()
	remAggConv := "comlink:peer-remote:fix-agg"
	ls.mu.Lock()
	mutateMemberForTest(ls, wRemAgg.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ConversationID = remAggConv
	})
	ls.mu.Unlock()
	f.convs[wRemAgg.Name] = remAggConv
	// Also populate local LS usageByConv with aggregate-only tokens to verify enqueueTrialFlush does not inflate cost.
	tls.locked(func() {
		tls.usageByConv[remAggConv] = &lsclient.TokenUsage{InputTokens: 60000}
	})
	h.mgr.RecordRemoteTokenUsage(f.id, remAggConv, 10000)
	f.task("t_rem_agg", "Remote aggregate token task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"rem/agg.go"} })
	f.claim("t_rem_agg", wRemAgg.Name)
	h.mgr.RecordRemoteTokenUsage(f.id, remAggConv, 52000)
	f.complete("t_rem_agg", wRemAgg.Name, "v-rem", "remote agg done")

	// 2. Local worker with split tokens -> CostEstimateUSD > 0 unchanged.
	wLocal := spawnTaperable(f, "w-local", "pro-next")
	localConv := f.conv(wLocal.Name)
	tls.setSessionState(localConv, lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_RUNNING",
		Usage: &lsclient.TokenUsage{
			InputTokens:     4000,
			OutputTokens:    1200,
			CacheReadTokens: 800,
			ThinkingTokens:  500,
			ModelCalls:      3,
		},
	})
	f.task("t_local_split", "Local split token task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"rem/local.go"} })
	f.claim("t_local_split", wLocal.Name)
	tls.setSessionState(localConv, lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_IDLE",
		Usage: &lsclient.TokenUsage{
			InputTokens:     8000,
			OutputTokens:    2400,
			CacheReadTokens: 1600,
			ThinkingTokens:  1000,
			ModelCalls:      6,
		},
	})
	f.complete("t_local_split", wLocal.Name, "v-rem", "local split done")

	// 3. Remote Comlink worker with 0 tokens finalized as incomplete -> tagged remote_tokens_unavailable, TotalModelCalls == 0.
	wRemZero := spawnTaperable(f, "w-rem-zero", "pro-next")
	remZeroConv := "comlink:peer-remote:fix-zero"
	ls.mu.Lock()
	mutateMemberForTest(ls, wRemZero.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ConversationID = remZeroConv
	})
	ls.mu.Unlock()
	f.convs[wRemZero.Name] = remZeroConv
	f.task("t_rem_zero", "Remote zero-token incomplete task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"rem/zero.go"} })
	f.claim("t_rem_zero", wRemZero.Name)
	f.resolve("t_rem_zero", "incomplete", "remote worker disconnected")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush trials")
	noErr(t, runner.Flush(h.ctx), "flush runner")

	trials, err := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, err, "ListTaperTrials")
	byTask := make(map[string]decisions.TaperTrial)
	for _, trRow := range trials {
		byTask[trRow.TaskName] = trRow
	}

	agg, ok := byTask["t_rem_agg"]
	wantTrue(t, ok, "expected t_rem_agg trial")
	wantEq(t, agg.TotalTokens, int64(42000), "t_rem_agg TotalTokens intact")
	wantEq(t, agg.InputTokens, int64(42000), "t_rem_agg InputTokens intact")
	wantEq(t, agg.TotalModelCalls, 1, "t_rem_agg TotalModelCalls == 1")
	wantEq(t, agg.CostEstimateUSD, 0.0, "remote aggregate-only tokens must leave CostEstimateUSD == 0")
	wantContains(t, agg.Notes, "remote_total_tokens_only", "t_rem_agg note preserved")

	loc, ok := byTask["t_local_split"]
	wantTrue(t, ok, "expected t_local_split trial")
	wantEq(t, loc.TotalTokens, int64(6000), "t_local_split TotalTokens delta")
	wantTrue(t, loc.CostEstimateUSD > 0, "local split-token CostEstimateUSD must remain > 0 (got %v)", loc.CostEstimateUSD)

	zero, ok := byTask["t_rem_zero"]
	wantTrue(t, ok, "expected t_rem_zero trial")
	wantEq(t, zero.OutcomeStatus, TaskStatusIncomplete, "t_rem_zero outcome status")
	wantEq(t, zero.TotalTokens, int64(0), "t_rem_zero TotalTokens == 0")
	wantEq(t, zero.TotalModelCalls, 0, "t_rem_zero TotalModelCalls == 0")
	wantEq(t, zero.CostEstimateUSD, 0.0, "t_rem_zero CostEstimateUSD == 0")
	wantContains(t, zero.Notes, "remote_tokens_unavailable", "t_rem_zero tagged remote_tokens_unavailable")
	wantEq(t, strings.Count(zero.Notes, "remote_tokens_unavailable"), 1, "remote_tokens_unavailable must be deduplicated")
}

func TestModelTaper_Fixes_StartEvalClaimableStatusGuards(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(_ string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
		},
	}
	h, _, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-fix-guard", "Start Eval Status Guards", "Block orphaned task_start_router on non-claimable statuses", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	w1 := spawnTaperable(f, "w-guard", "pro-next")
	spawnParked(f, "v-guard", RoleVerifier, "opus-high")
	ls := f.live()

	nonClaimable := []string{
		TaskStatusIncomplete,
		TaskStatusAccepted,
		TaskStatusCancelled,
		TaskStatusSuperseded,
		TaskStatusBypassed,
		TaskStatusActive,
		TaskStatusReported,
		TaskStatusWaitingHold,
		TaskStatusWaitingDeps,
		TaskStatusWaitingGate,
	}

	for _, status := range nonClaimable {
		taskName := "t_guard_" + status
		f.task(taskName, "Status "+status, func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"guard/" + status + ".go"}
		})
		ls.mu.Lock()
		mutateTaskForTest(ls, taskName, func(tk *TaskRecord) {
			tk.Status = status
		})
		rec := ls.aggregate.Task(taskName)
		mem := ls.aggregate.Member(w1.Name)
		needs := h.mgr.dynamicModel.needsStartEvalLocked(ls, rec, mem)
		ls.mu.Unlock()
		wantTrue(t, !needs, "needsStartEvalLocked must return false for status %s", status)

		beforeRPCs := len(tr.snapshotReqs(decisions.HookTaskStartRouter))
		prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, taskName, w1.Name)
		noErr(t, err, "EvaluateTaskStart "+status)
		wantTrue(t, prep == nil, "EvaluateTaskStart must return nil for status %s", status)
		afterRPCs := len(tr.snapshotReqs(decisions.HookTaskStartRouter))
		wantEq(t, afterRPCs-beforeRPCs, 0, "0 Decisions RPCs for status "+status)

		// Also verify prepareClaimTask fires 0 Decisions RPCs on non-claimable statuses.
		h.mgr.dynamicModel.prepareClaimTask(ls, w1.Name, ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.conv(w1.Name),
			TaskName:     taskName,
		})
		wantEq(t, len(tr.snapshotReqs(decisions.HookTaskStartRouter))-beforeRPCs, 0, "prepareClaimTask 0 RPCs for "+status)
	}

	// Verify claimable statuses (unclaimed and waiting_paths) still evaluate normally.
	for _, status := range []string{TaskStatusUnclaimed, TaskStatusWaitingPaths} {
		taskName := "t_allow_" + status
		f.task(taskName, "Claimable "+status, func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"guard/allow_" + status + ".go"}
		})
		ls.mu.Lock()
		mutateTaskForTest(ls, taskName, func(tk *TaskRecord) {
			tk.Status = status
		})
		rec := ls.aggregate.Task(taskName)
		mem := ls.aggregate.Member(w1.Name)
		needs := h.mgr.dynamicModel.needsStartEvalLocked(ls, rec, mem)
		ls.mu.Unlock()
		wantTrue(t, needs, "needsStartEvalLocked must return true for claimable status %s", status)

		beforeRPCs := len(tr.snapshotReqs(decisions.HookTaskStartRouter))
		prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, taskName, w1.Name)
		noErr(t, err, "EvaluateTaskStart "+status)
		wantTrue(t, prep != nil && prep.ShouldSwitch, "EvaluateTaskStart must evaluate claimable status %s", status)
		wantEq(t, len(tr.snapshotReqs(decisions.HookTaskStartRouter))-beforeRPCs, 1, "1 Decisions RPC for claimable status "+status)
	}
}
