package swarm

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func ensureTaskClaimedForTest(f *swarmFixture, taskName, worker string) {
	f.t.Helper()
	st := f.state()
	rec := st.Tasks[taskName]
	wantTrue(f.t, rec != nil, "missing task %s", taskName)
	if rec.Status == TaskStatusUnclaimed {
		f.claim(taskName, worker)
		rec = f.state().Tasks[taskName]
	}
	wantEq(f.t, rec.Status, TaskStatusActive, "task %s status before report", taskName)
	wantEq(f.t, rec.Assignee, worker, "task %s assignee", taskName)
}

func TestInfraRetryBudget_DefaultsOverridesChildSwarmsAndPersistence(t *testing.T) {
	h := newFastHarness(t)

	// 1. Default AutoSettle=true swarm uses bumped MaxAutoRework=3 and InfraRetryBudget=3.
	defSwarm := h.initSwarm("conv-coord-def", "Defaults", "Verify default rework and infra retry budgets", func(r *InitSwarmRequest) {
		r.AutoSettle = true
	})
	defSnap := defSwarm.state()
	wantEq(t, defSnap.MaxAutoRework, model.DefaultMaxAutoRework, "default MaxAutoRework")
	wantEq(t, model.DefaultMaxAutoRework, 3, "model.DefaultMaxAutoRework")
	wantEq(t, defSnap.InfraRetryBudget, model.DefaultInfraRetryBudget, "default InfraRetryBudget")
	wantEq(t, model.DefaultInfraRetryBudget, 3, "model.DefaultInfraRetryBudget")
	wantEq(t, defSwarm.live().aggregate.InfraRetryBudget(), 3, "aggregate InfraRetryBudget")

	// 2. Explicit overrides on parent swarm are preserved (never overwritten by bumped defaults).
	customSwarm := h.initSwarm("conv-coord-custom", "Overrides", "Verify explicit budget overrides", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.MaxAutoRework = 1
		r.InfraRetryBudget = 5
	})
	customSnap := customSwarm.state()
	wantEq(t, customSnap.MaxAutoRework, 1, "custom MaxAutoRework")
	wantEq(t, customSnap.InfraRetryBudget, 5, "custom InfraRetryBudget")

	// 3. Nested child swarms inherit bumped defaults and respect explicit overrides.
	defSwarm.spawn("parent-w", RoleWorker, "flash", parked)
	defSwarm.task("p-task", "delegate child swarm 1")
	defSwarm.claim("p-task", "parent-w")

	childDefault := defSwarm.sprout("parent-w", "p-task", "Child Default", func(r *InitSwarmRequest) {
		r.AutoSettle = true
	})
	wantEq(t, childDefault.state().MaxAutoRework, 3, "child default MaxAutoRework")
	wantEq(t, childDefault.state().InfraRetryBudget, 3, "child default InfraRetryBudget")

	defSwarm.task("p-task-2", "delegate child swarm 2")
	defSwarm.claim("p-task-2", "parent-w", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
	childCustom := defSwarm.sprout("parent-w", "p-task-2", "Child Custom", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.MaxAutoRework = 2
		r.InfraRetryBudget = 4
	})
	wantEq(t, childCustom.state().MaxAutoRework, 2, "child override MaxAutoRework")
	wantEq(t, childCustom.state().InfraRetryBudget, 4, "child override InfraRetryBudget")

	// 4. CloneSnapshot, CloneTask, and SQLite reopen preserve counters and budgets.
	clonedSnap := model.CloneSwarmSnapshot(customSnap)
	wantEq(t, clonedSnap.MaxAutoRework, 1, "cloned MaxAutoRework")
	wantEq(t, clonedSnap.InfraRetryBudget, 5, "cloned InfraRetryBudget")

	sampleTask := &model.TaskRecord{Name: "t", InfraRetryCount: 2, CodeReworkCount: 1, Generation: 4}
	clonedTask := model.CloneTask(sampleTask)
	wantEq(t, clonedTask.InfraRetryCount, 2, "cloned InfraRetryCount")
	wantEq(t, clonedTask.CodeReworkCount, 1, "cloned CodeReworkCount")

	reopened := h.reopen(withTiming(50*time.Millisecond, 10*time.Millisecond), withIdleWait(true))
	reloaded, ok := reopened.GetSwarm(customSwarm.id)
	wantTrue(t, ok, "reloaded custom swarm")
	wantEq(t, reloaded.MaxAutoRework, 1, "persisted MaxAutoRework")
	wantEq(t, reloaded.InfraRetryBudget, 5, "persisted InfraRetryBudget")
}

func TestInfraRetryBudget_InfraBlipsDoNotBurnReworkOrEscalateAndPreserveFirstCodeJump(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-coord-infra", "Infra vs Code Budgets", "Verify separate infra and code rework budgets", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})

	f.spawn("w1", RoleWorker, "flash-lite", parked)
	f.spawn("v1", RoleVerifier, "pro-max", parked)

	f.task("t_complex", "Fix multi-file concurrency race across storage and lifecycle modules", func(r *CreateTaskRequest) {
		r.CostTier = "complex"
		r.OwnedPaths = []string{"file_a.go", "file_b.go", "file_c.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_complex", "w1")

	infraSteps := []struct {
		name      string
		outcome   nex.WorkOutcome
		summary   string
		dissent   string
		wantInfra int
		wantGen   uint64
	}{
		{
			name:      "failed_safely WaitForConversationFullyIdle timeout",
			outcome:   nex.WorkFailedSafely,
			summary:   "rpc error: context deadline exceeded in WaitForConversationFullyIdle",
			dissent:   "worker failed_safely due to context deadline exceeded",
			wantInfra: 1,
			wantGen:   2,
		},
		{
			name:      "SSO credential expired error",
			outcome:   nex.WorkFailedSafely,
			summary:   "credential expired; SSO authentication failed",
			dissent:   "credential refresh needed for expired SSO credential",
			wantInfra: 2,
			wantGen:   3,
		},
		{
			name:      "remote verifier execution failed with code_sync unpack error",
			outcome:   nex.WorkCompleted,
			summary:   "worker finished patch",
			dissent:   "fail-closed dissent: remote verifier execution failed: code_sync unpack failed (missing Deliverable Git Worktree / commit-not-materialized)",
			wantInfra: 3,
			wantGen:   4,
		},
	}

	for _, step := range infraSteps {
		ensureTaskClaimedForTest(f, "t_complex", "w1")
		f.report("w1", "t_complex", "attempt output "+step.name, func(r *ReportWorkRequest) {
			r.Outcome = step.outcome
			r.Summary = step.summary
		})
		f.review("v1", "t_complex", true, step.dissent)

		st := f.state()
		rec := st.Tasks["t_complex"]
		wantEq(t, rec.InfraRetryCount, step.wantInfra, step.name+" InfraRetryCount")
		wantEq(t, rec.CodeReworkCount, 0, step.name+" CodeReworkCount unchanged")
		wantEq(t, rec.Generation, step.wantGen, step.name+" Generation")
		wantEq(t, rec.Status, TaskStatusActive, step.name+" status (auto-reclaimed gen+1)")

		w1 := st.Members["w1"]
		wantEq(t, w1.EscalationRung, 0, step.name+" must not escalate model on pure infra blip")
		wantEq(t, w1.ModelLabel, "Gemini Flash Lite", step.name+" model stays Gemini Flash Lite")
		wantEq(t, w1.AnnealBlockedGen, uint64(0), step.name+" must not set AnnealBlockedGen on pure infra blip")

		entries, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t_complex", "", 100)
		noErr(t, err, "ReadBoard t_complex")
		var sawInfraMeta bool
		for _, e := range entries {
			if e.Action == "task_finalized" && e.Meta["infra_retry"] == "true" {
				sawInfraMeta = true
			}
		}
		wantTrue(t, sawInfraMeta, "%s: expected task_finalized board meta infra_retry=true", step.name)
	}

	// Attempt 4 (Gen 4 after 3 infra retries): genuine code dissent MUST still consume CodeReworkCount=1
	// and trigger t21_v3 first-code-rework jump-to-ceiling (flash-lite -> pro-max) + AnnealBlockedGen (MeshBug3).
	ensureTaskClaimedForTest(f, "t_complex", "w1")
	f.report("w1", "t_complex", "patch attempt 4")
	f.review("v1", "t_complex", true, "data race in state transition handler; unit test TestStateRace failed")

	st := f.state()
	rec := st.Tasks["t_complex"]
	wantEq(t, rec.InfraRetryCount, 3, "InfraRetryCount preserved after code dissent")
	wantEq(t, rec.CodeReworkCount, 1, "CodeReworkCount incremented on first genuine code dissent")
	wantEq(t, rec.Generation, uint64(5), "Generation bumped to 5")

	w1 := st.Members["w1"]
	wantEq(t, w1.ModelLabel, "Gemini Pro Max", "t21_v3 first genuine code rework must jump to Gemini Pro Max after prior infra retries")
	wantEq(t, w1.EscalationRung, 1, "jump-to-ceiling increments EscalationRung once from 0 -> 1")
	wantEq(t, w1.AnnealBlockedGen, uint64(5), "MeshBug3 AnnealBlockedGen set for Gen 5")

	// Attempts 5 and 6 (CodeReworkCount 1->2->3) keep settling as Rework under bumped MaxAutoRework=3.
	for wantCode, wantGen := 2, uint64(6); wantCode <= 3; wantCode, wantGen = wantCode+1, wantGen+1 {
		ensureTaskClaimedForTest(f, "t_complex", "w1")
		f.report("w1", "t_complex", "patch rework")
		f.review("v1", "t_complex", true, "edge case test still failed in integration suite")
		rec = f.state().Tasks["t_complex"]
		wantEq(t, rec.CodeReworkCount, wantCode, "CodeReworkCount step")
		wantEq(t, rec.InfraRetryCount, 3, "InfraRetryCount unchanged during code rework")
		wantEq(t, rec.Generation, wantGen, "Generation during code rework")
		wantEq(t, rec.Status, TaskStatusActive, "still auto-reclaimed for code rework before exhaustion")
	}

	// Attempt 7 (4th genuine code attempt, Gen 7) succeeds and is Accepted.
	ensureTaskClaimedForTest(f, "t_complex", "w1")
	f.report("w1", "t_complex", "clean fix with passing race tests")
	f.review("v1", "t_complex", false, "all tests pass under -race")
	finalRec := f.state().Tasks["t_complex"]
	wantEq(t, finalRec.Status, TaskStatusAccepted, "4th code attempt after 3 infra retries accepted")
	wantEq(t, finalRec.InfraRetryCount, 3, "final InfraRetryCount")
	wantEq(t, finalRec.CodeReworkCount, 3, "final CodeReworkCount")
}

func TestInfraRetryBudget_ExhaustionEmitsDistinctBudgetAttention(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-coord-ex", "Exhaustion", "Verify distinct infra vs code budget exhaustion", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		// Keep start-routing off so w1 stays below top rung (flash) until infra budget exhaustion triggers final re-heat.
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = false })
	})
	f.spawn("w1", RoleWorker, "flash", parked)
	f.spawn("v1", RoleVerifier, "pro", parked)

	// Case A: 4th infra failure hits default infra_retry_budget=3 while w1 is below top rung ->
	// grants one final top-rung re-heat gen (gen 5 at pro-max), and a 5th failure auto-settles incomplete.
	f.task("t_infra_ex", "Remote runner task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	for i := 0; i < 4; i++ {
		ensureTaskClaimedForTest(f, "t_infra_ex", "w1")
		f.report("w1", "t_infra_ex", "failed safely", func(r *ReportWorkRequest) {
			r.Outcome = nex.WorkFailedSafely
			r.Summary = "context deadline exceeded during remote run"
		})
		f.review("v1", "t_infra_ex", true, "worker timed out")
	}
	stReheat := f.state()
	wantEq(t, stReheat.Tasks["t_infra_ex"].Status, TaskStatusActive, "4th infra failure grants 1 final top-rung re-heat gen")
	wantTrue(t, stReheat.Tasks["t_infra_ex"].FinalReheatGranted, "FinalReheatGranted set on t_infra_ex")
	wantEq(t, stReheat.Members["w1"].ModelLabel, "Gemini Pro Max", "w1 re-heated to top rung on final attempt")

	ensureTaskClaimedForTest(f, "t_infra_ex", "w1")
	f.report("w1", "t_infra_ex", "failed safely on final gen", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
		r.Summary = "context deadline exceeded during remote run"
	})
	f.review("v1", "t_infra_ex", true, "worker timed out on final gen")

	stA := f.state()
	recA := stA.Tasks["t_infra_ex"]
	wantEq(t, recA.Status, TaskStatusIncomplete, "final infra failure auto-settles incomplete")
	wantEq(t, recA.InfraRetryCount, 3, "InfraRetryCount capped at budget=3")
	wantEq(t, recA.CodeReworkCount, 0, "CodeReworkCount stays 0 on pure infra exhaustion")
	wantContains(t, recA.ResolutionReason, "infra_retry_budget=3", "t_infra_ex ResolutionReason")

	idxA := slices.IndexFunc(stA.Attention, func(ev AttentionEvent) bool {
		return ev.TaskName == "t_infra_ex" && ev.Kind == "rework_exhausted"
	})
	wantTrue(t, idxA >= 0, "expected rework_exhausted attention history for t_infra_ex")
	wantTrue(t, !stA.Attention[idxA].Pending, "t_infra_ex attention must be Pending=false")
	wantContains(t, stA.Attention[idxA].Summary, "infra_retry_budget=3", "infra exhaustion summary")

	// Case B: w1 is now at top rung; 4th genuine code dissent hits bumped max_auto_rework=3 and
	// immediately auto-settles incomplete without another re-heat generation.
	f.task("t_code_ex", "Code rework task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	for i := 0; i < 4; i++ {
		ensureTaskClaimedForTest(f, "t_code_ex", "w1")
		f.report("w1", "t_code_ex", "code patch")
		f.review("v1", "t_code_ex", true, "logic bug: wrong boundary condition")
	}
	stB := f.state()
	recB := stB.Tasks["t_code_ex"]
	wantEq(t, recB.Status, TaskStatusIncomplete, "4th code dissent auto-settles incomplete")
	wantTrue(t, !recB.FinalReheatGranted, "no final re-heat granted when already at top rung")
	wantEq(t, recB.CodeReworkCount, 3, "CodeReworkCount capped at max_auto_rework=3")
	wantEq(t, recB.InfraRetryCount, 0, "InfraRetryCount stays 0 on pure code exhaustion")
	wantContains(t, recB.ResolutionReason, "max_auto_rework=3", "t_code_ex ResolutionReason")

	idxB := slices.IndexFunc(stB.Attention, func(ev AttentionEvent) bool {
		return ev.TaskName == "t_code_ex" && ev.Kind == "rework_exhausted"
	})
	wantTrue(t, idxB >= 0, "expected rework_exhausted attention history for t_code_ex")
	wantTrue(t, !stB.Attention[idxB].Pending, "t_code_ex attention must be Pending=false")
	wantContains(t, stB.Attention[idxB].Summary, "max_auto_rework=3", "code exhaustion summary")

	waitFor(t, 2*time.Second, "coordinator urgent wake for autonomous incomplete settlement", func() bool {
		joined := strings.Join(f.ls.sentPrompts(f.coordConv), "\n")
		return strings.Contains(joined, "infra_retry_budget=3") &&
			strings.Contains(joined, "max_auto_rework=3") &&
			strings.Contains(joined, "AUTO-SETTLED INCOMPLETE")
	})
}

func TestInfraRetryBudget_LLMProseCitingInfraKeywordsRoutesToCodeRework(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-coord-llm-prose", "LLM Prose Guard", "LLM prose citing infra keywords must route to CodeRework, not InfraRetry", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w1", RoleWorker, "flash-lite", parked)
	f.spawn("v1", RoleVerifier, "pro-max", parked)
	f.task("t_prose", "Fix RPC timeout and auth retry logic", func(r *CreateTaskRequest) {
		r.CostTier = CostTierComplex
		r.OwnedPaths = []string{"client.go", "auth.go", "sync.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_prose", "w1")

	// Gen 1: completed report + LLM-authored review citing infra keywords -> MUST be CodeRework (not InfraRetry).
	f.report("w1", "t_prose", "implemented retry handler")
	f.review("v1", "t_prose", true, "Bug in client.go: context deadline exceeded and SSO credential expired errors are swallowed in WaitForConversationFullyIdle wrapper; code_sync failed test is missing")

	st := f.state()
	rec := st.Tasks["t_prose"]
	wantEq(t, rec.InfraRetryCount, 0, "LLM review prose must not increment InfraRetryCount")
	wantEq(t, rec.CodeReworkCount, 1, "LLM review prose must increment CodeReworkCount")
	wantEq(t, rec.Generation, uint64(2), "Generation bumped to 2 for code rework")
	wantEq(t, st.Members["w1"].ModelLabel, "Gemini Pro Max", "code rework escalates worker instead of looping unchanged code")

	// Gen 2: genuine harness-prefixed fail-closed dissent -> DOES increment InfraRetryCount.
	ensureTaskClaimedForTest(f, "t_prose", "w1")
	f.report("w1", "t_prose", "fixed error propagation")
	f.review("v1", "t_prose", true, "fail-closed dissent: remote verifier execution failed: context deadline exceeded")

	st2 := f.state()
	rec2 := st2.Tasks["t_prose"]
	wantEq(t, rec2.InfraRetryCount, 1, "harness-prefixed remote verifier failure increments InfraRetryCount")
	wantEq(t, rec2.CodeReworkCount, 1, "CodeReworkCount unchanged on harness infra failure")
	wantEq(t, rec2.Generation, uint64(3), "Generation bumped to 3 for infra retry")
}
