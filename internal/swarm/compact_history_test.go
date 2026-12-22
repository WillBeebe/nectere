package swarm

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestCompactEconomicsFirstWriteReplacesRead(t *testing.T) {
	// Rank 4: 3 warm 100k reads cost $0.30. Summarize for $0.22,
	// write 20k for $0.25, then pay $0.04 for the remaining 2 reads.
	// Cold: $1.25 + $0.20 versus $1.12 + $0.25 + $0.04.
	for _, tc := range []struct {
		cold bool
		usd  float64
	}{{false, -0.21}, {true, 0.04}} {
		tok, usd := EstimateCompactionCounterfactual(100000, 3, 4, tc.cold, decisions.MeteringClassWTU)
		if tok != 136000 || math.Abs(usd-tc.usd) > 1e-9 {
			t.Fatalf("cold=%t: got (%d, %.4f), want (136000, %.4f)", tc.cold, tok, usd, tc.usd)
		}
	}
}

func TestCompactHistoryConditionalTailAndEviction(t *testing.T) {
	var h compactHistory
	k := compactWorkload{rank: 2, tier: 1, wtu: true}
	for range compactMinSamples - 1 {
		h.observe("a", k, 8)
	}
	h.observe("a", k, 4)
	rem, n := h.remaining("a", k, 7)
	wantEq(t, n, compactMinSamples-1, "exclude tasks shorter than current progress")
	wantEq(t, rem, 0, "cold start")
	h.observe("a", k, 100)
	rem, n = h.remaining("a", k, 7)
	wantEq(t, n, compactMinSamples, "qualified sample size")
	wantEq(t, rem, 1, "p90 resists a single outlier")
	for _, other := range []compactWorkload{{rank: 2, tier: 1}, {rank: 2, tier: 1, wtu: true, remote: true}, {rank: 2, tier: 1, wtu: true, readOnly: true}, {rank: 3, tier: 1, wtu: true}, {rank: 2, tier: 3, wtu: true}} {
		if _, n := h.remaining("a", other, 7); n != 0 {
			t.Fatalf("leaked across workloads: %+v", other)
		}
	}
	for range compactHistorySize {
		h.observe("a", k, 28)
	}
	rem, n = h.remaining("a", k, 7)
	wantEq(t, rem, 21, "adapts to longer work")
	wantEq(t, n, compactHistorySize, "bounded sample count")
	h.observe("b", k, 12)
	_, n = h.remaining("a", k, 7)
	wantEq(t, n, 0, "reset across experiments")
}

func TestCompactHistoryObservationQuality(t *testing.T) {
	c := newContextCompactController(nil)
	c.policyPtr.Store(new(DefaultContextCompactPolicy()))
	st := compactTrialState{ExperimentID: DefaultCompactExperimentID, Claimed: true, Reported: true, Role: RoleWorker,
		Generation: 1, ModelRank: 4, MeteringClass: decisions.MeteringClassWTU, Mode: TaperModeAB, Arm: TaperArmControl,
		BaselineUsage: lsclient.TokenUsage{ModelCalls: 24}, LatestUsage: lsclient.TokenUsage{ModelCalls: 32}}
	c.learnCompactLength(&st, DecisionTrafficSourceStress, true)
	c.learnCompactLength(&st, DecisionTrafficSourceReplay, true)
	c.learnCompactLength(&st, DecisionTrafficSourceLive, false)
	for _, mutate := range []func(*compactTrialState){
		func(s *compactTrialState) { s.Generation++ },
		func(s *compactTrialState) { s.Claimed = false },
		func(s *compactTrialState) { s.Reported = false },
		func(s *compactTrialState) { s.Arm = TaperArmTreatment },
		func(s *compactTrialState) { s.CompactionsInGen++ },
		func(s *compactTrialState) {
			s.Events = []decisions.CompactEvalEvent{{TriggerPoint: "mid_task", CallsAtEval: 32}}
		},
	} {
		copy := st
		mutate(&copy)
		c.learnCompactLength(&copy, DecisionTrafficSourceLive, true)
	}
	wantEq(t, len(c.history.lengths), 0, "unreliable trials must not train")
	c.learnCompactLength(&st, DecisionTrafficSourceLive, true)
	wantEq(t, c.history.lengths[st.workload()].calls[0], 8, "only calls since claim")
}

func TestCompactHistoryBypassesOnlyUnprofitableTreatment(t *testing.T) {
	var calls atomic.Int64
	tr := &compactTestTransport{handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookContextCompact {
			calls.Add(1)
			return makeContextCompactResp(decisions.CompactActionCompactNow, .95, true, 4)
		}
		return makeStartRouterResp("reasoning_high", .9, 2, 2)
	}}
	h, tls, runner := newTaperTestHarness(t, tr)
	h.mgr.promptSupervisor.Stop()
	p := DefaultContextCompactPolicy()
	p.Mode, p.TreatmentPct = TaperModeActive, 100
	p.ElasticMode = "off"
	p.AllowWTUActuate = true
	h.mgr.SetContextCompactPolicy(p)
	f := h.initSwarm("coord-compact-history", "Compact history", "Check short task context", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(pol *DynamicModelPolicy) { pol.Mode = TaperModeOff })
	})
	w := spawnTaperable(f, "worker", "opus-high")
	spawnParked(f, "verifier", RoleVerifier, "pro-next")
	cid := f.conv(w.Name)
	h.mgr.usageTracker.ApplyMonotonicUsage(cid, lsclient.TokenUsage{ModelCalls: 50})
	f.task("short", "Finish local work", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"short.go"} })
	claimAndWake(f, "short", w.Name)
	key := taperTaskKey{swarmID: f.id, taskName: "short"}
	c := h.mgr.contextCompact
	c.mu.Lock()
	st := c.trials[key]
	for range compactMinSamples {
		c.history.observe(p.ExperimentID, st.workload(), 8)
	}
	c.mu.Unlock()
	var eligible bool
	for _, wm := range h.mgr.collectSupervisedMembers() {
		if wm.memberName == w.Name && wm.activeTaskName == "short" {
			eligible = true
		}
	}
	wantTrue(t, eligible, "watchdog must inspect compact even when taper is off")
	usage := lsclient.TokenUsage{ModelCalls: 57, CacheReadTokens: 500000, LastCallContextTokens: 100000, LastCallCacheReadTokens: 90000, LastCallInputTokens: 10000}
	tls.setSessionState(cid, lsclient.SessionState{Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 20, Usage: &usage})
	eval := func() (bool, string) {
		t.Helper()
		applied, action, err := h.mgr.MaybeEvaluateContextCompact(h.ctx, f.id, "short", w.Name, "mid_task")
		noErr(t, err, "evaluate compact")
		return applied, action
	}
	applied, action := eval()
	wantTrue(t, !applied && action == decisions.CompactActionKeep, "should keep short tail, action=%s", action)
	wantEq(t, calls.Load(), int64(0), "no Jev RPC")
	wantEq(t, len(tls.cancelledList()), 0, "no cancellation")
	p.Mode = TaperModeShadow
	h.mgr.SetContextCompactPolicy(p)
	applied, action = eval()
	wantTrue(t, !applied && action == decisions.CompactActionCompactNow, "shadow still evaluates Jev without acting")
	wantEq(t, calls.Load(), int64(1), "one shadow call")
	p.Mode = TaperModeActive
	h.mgr.SetContextCompactPolicy(p)
	usage.ModelCalls++ // Beyond observed support. Fall back to native decision.
	tls.setSessionState(cid, lsclient.SessionState{Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 24, Usage: &usage})
	applied, action = eval()
	wantTrue(t, applied && action == decisions.CompactActionCompactNow, "expected native compact, got %s", action)
	wantEq(t, calls.Load(), int64(2), "one additional request outside history")
	wantEq(t, len(tls.cancelledList()), 1, "one native interruption")
	f.complete("short", w.Name, "verifier", "done")
	c.wg.Wait()
	noErr(t, runner.Flush(context.Background()), "flush")
	trials, err := runner.Store().ListCompactTrials(h.ctx, decisions.CompactExperimentFilter{SwarmID: f.id})
	noErr(t, err, "trials")
	wantEq(t, len(trials), 1, "task trial")
	wantEq(t, len(trials[0].Events), 3, "local and remote decisions")
	first := trials[0].Events[0]
	wantTrue(t, first.LocalKeep && first.DecisionID == "" && first.RemainingCallsP90 == 1 && first.PredictedTokensSaved < 0, "local result: %+v", first)
	report, err := h.mgr.CompactExperimentReport(h.ctx, decisions.CompactExperimentFilter{SwarmID: f.id})
	noErr(t, err, "report")
	stats := report.Cohorts[0].Treatments[0]
	wantEq(t, stats.TotalSkippedDecisionCalls, 1, "skipped requests")
	wantEq(t, stats.TotalPredictedKeeps, 2, "shadow and treatment predictions")
}

func TestCompactSwitchHonorsCooldownAndCap(t *testing.T) {
	c := newContextCompactController(nil)
	k := taperTaskKey{swarmID: "s", taskName: "t"}
	c.trials[k] = &compactTrialState{Generation: 1}
	p := DefaultContextCompactPolicy()
	wantTrue(t, c.canCompactOnSwitch(k, 1, p), "initial model switch")
	c.recordPiggybackCompact(k.swarmID, k.taskName, 1, 70000)
	wantTrue(t, !c.canCompactOnSwitch(k, 1, p), "respect cooldown")
	st := c.trials[k]
	wantTrue(t, len(st.Events) == 1 && st.Events[0].Applied && st.Events[0].TriggerPoint == "model_switch", "track piggyback separately")
	st.LastCompactAt = st.LastCompactAt.Add(-time.Hour)
	wantTrue(t, c.canCompactOnSwitch(k, 1, p), "cooldown elapsed")
	p.MaxCompactionsPerGen = 1
	wantTrue(t, !c.canCompactOnSwitch(k, 1, p), "respect generation cap")
	p.MaxCompactionsPerGen = 2
	p.Mode = TaperModeOff
	wantTrue(t, !c.canCompactOnSwitch(k, 1, p), "off disables switch compaction")
}

func TestCompactHistoryTrainsAtSettlementUsingReportedUsage(t *testing.T) {
	h, _, _ := newTaperTestHarness(t, &compactTestTransport{})
	h.mgr.promptSupervisor.Stop()
	h.mgr.SetContextCompactPolicy(DefaultContextCompactPolicy())
	f := h.initSwarm("coord-history", "Task lengths", "Measure a completed worker", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnTaperable(f, "worker", "pro-next")
	spawnParked(f, "verifier", RoleVerifier, "opus-high")
	cid := f.conv(w.Name)
	track := func(calls int) {
		h.mgr.usageTracker.ApplyMonotonicUsage(cid, lsclient.TokenUsage{ModelCalls: calls, InputTokens: int64(calls * 1000), LastCallContextTokens: 1000})
	}
	track(20)
	f.task("learn", "Measure local task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a.go"} })
	claimAndWake(f, "learn", w.Name)
	wantTrue(t, !compactBoundaryCurrent(f.live(), "learn", w.Name, cid, 1), "freshly claimed task is not an idle boundary")
	wantTrue(t, !activeWorkerSession(f.live(), "learn", w.Name, "previous", 1), "conversation must match before interrupting")
	c := h.mgr.contextCompact
	c.mu.Lock()
	k := c.trials[taperTaskKey{swarmID: f.id, taskName: "learn"}].workload()
	c.mu.Unlock()
	track(28)
	f.report(w.Name, "learn", "complete")
	wantTrue(t, compactBoundaryCurrent(f.live(), "learn", w.Name, cid, 1), "reported worker can be checked at the boundary")
	wantTrue(t, !compactBoundaryCurrent(f.live(), "learn", w.Name, cid, 2), "discard stale generation")
	wantTrue(t, !compactBoundaryCurrent(f.live(), "learn", w.Name, "previous", 1), "discard stale conversation")
	track(33)
	f.review("verifier", "learn", false, "verified")
	f.resolve("learn", "accept", "verified")
	wantTrue(t, !compactBoundaryCurrent(f.live(), "learn", w.Name, cid, 1), "finalized task cannot schedule delayed compaction")
	c.mu.Lock()
	defer c.mu.Unlock()
	sample := c.history.lengths[k]
	if sample == nil || sample.next != 1 || sample.calls[0] != 8 {
		t.Fatalf("settlement should record exactly one 8-call task: %+v", sample)
	}
}

func TestCompactFailedSwitchRestartsWithoutCheckpoint(t *testing.T) {
	h, tls, _ := newTaperTestHarness(t, &compactTestTransport{})
	h.mgr.promptSupervisor.Stop()
	h.mgr.SetContextCompactPolicy(DefaultContextCompactPolicy())
	f := h.initSwarm("coord-compact-fallback", "Failed compact", "Verify switch retry", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = false })
	})
	w := spawnTaperable(f, "worker", "pro-next")
	spawnParked(f, "verifier", RoleVerifier, "opus-high")
	f.task("switch", "Switch model", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"b.go"} })
	claimAndWake(f, "switch", w.Name)
	cid := f.conv(w.Name)
	tls.setSessionState(cid, lsclient.SessionState{Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 15, Usage: &lsclient.TokenUsage{ModelCalls: 5, LastCallContextTokens: 100000, CacheReadTokens: 90000, InputTokens: 10000}})
	tls.locked(func() { tls.failNextSend[cid] = 1 })
	switched, _, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "switch", w.Name)
	noErr(t, err, "checkpoint failure")
	wantTrue(t, switched, "expected model change")
	sent := tls.sentFor(cid)
	last := sent[len(sent)-1]
	wantTrue(t, !last.Compact && last.CheckpointModel == "" && last.PlanModel == synthCodeFlashNext, "expected retry on committed target: %+v", last)
	wantContains(t, last.ClientMessageID, "-fallback", "idempotent retry")
	st := f.state()
	assertTaperGuide(t, last.Prompt, st.Members[w.Name], st.Tasks["switch"])
	c := h.mgr.contextCompact
	c.mu.Lock()
	defer c.mu.Unlock()
	wantEq(t, c.trials[taperTaskKey{swarmID: f.id, taskName: "switch"}].CompactionsInGen, 0, "failed checkpoint should not count")
}

func TestCompactHistoryDefersToJevOnRiskOrMissingCacheData(t *testing.T) {
	c := newContextCompactController(nil)
	p := DefaultContextCompactPolicy()
	st := compactTrialState{Claimed: true, Generation: 1, Role: RoleWorker, ModelRank: 4, ConvID: "cid", ExperimentID: p.ExperimentID, MeteringClass: decisions.MeteringClassWTU}
	for range compactMinSamples {
		c.history.observe(p.ExperimentID, st.workload(), 8)
	}
	in := decisions.ContextCompactInput{TriggerPoint: "mid_task", Generation: 1, ModelRank: 4, ModelCalls: 7, LastCallCtxTokens: 100000, CacheHitRatioPct: 90, MeteringClass: decisions.MeteringClassWTU}
	for _, edit := range []func(*decisions.ContextCompactInput){
		func(i *decisions.ContextCompactInput) { i.CacheCold = true },
		func(i *decisions.ContextCompactInput) { i.CacheHitRatioPct = 0 },
		func(i *decisions.ContextCompactInput) { i.LastCallCtxTokens = 2 * p.MinWTUCtxTokens },
		func(i *decisions.ContextCompactInput) { i.TriggerPoint = "task_boundary" },
		func(i *decisions.ContextCompactInput) { i.RecentErrorsCount = 1 },
		func(i *decisions.ContextCompactInput) { i.Generation++ },
	} {
		sample := in
		edit(&sample)
		var ev decisions.CompactEvalEvent
		c.predictCompactTail(&st, "cid", p, sample, &ev)
		if ev.WouldKeep || ev.HistorySamples > 0 {
			t.Fatalf("unsafe bypass: %+v", sample)
		}
	}
}
