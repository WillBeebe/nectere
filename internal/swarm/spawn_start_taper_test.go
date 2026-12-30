package swarm

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func TestSpawnStartTaper_SpawnWithTaskName_AutoAndSpillover(t *testing.T) {
	tr := &taperTestTransport{}
	var evalCount atomic.Int32
	var lsRef atomic.Pointer[liveSwarm]

	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter {
			evalCount.Add(1)
			if ls := lsRef.Load(); ls != nil {
				// Must be callable off-lock; deadlocks if ls.mu is held by this goroutine or waiting on Decisions.
				ls.mu.Lock()
				ls.mu.Unlock()
			}
			return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
		}
		return makeModelTaperResp("keep", 0.90, false, 1)
	}

	h, tls, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-spawn-start", "Spawn Start Router", "Verify SpawnMember TaskName start-routing", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	lsRef.Store(f.live())

	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_auto", "Auto worker spawn task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/auto.go"}
	})
	f.task("t_spill", "Spillover worker spawn task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/spill.go"}
	})

	// 1. Eligible auto worker spawned directly with TaskName invokes task_start_router
	//    off-lock, switches model on claim, updates returned MemberRecord & snapshot,
	//    and sends kickoff with the post-claim PlanModel.
	wAuto, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		Name:         "w-auto",
		Role:         RoleWorker,
		Model:        "auto",
		Brief:        "Execute t_auto",
		TaskName:     "t_auto",
	})
	noErr(t, err, "SpawnMember auto with TaskName")
	f.convs[wAuto.Name] = wAuto.ConversationID
	wantEq(t, evalCount.Load(), int32(1), "task_start_router invoked once for auto spawn")
	wantEq(t, wAuto.ModelEnum, synthCodeFlashNext, "returned MemberRecord must reflect post-claim model switch")
	wantEq(t, f.state().Members["w-auto"].ModelEnum, synthCodeFlashNext, "snapshot MemberRecord must reflect model switch")
	wantEq(t, f.state().Tasks["t_auto"].Status, TaskStatusActive, "t_auto claimed on spawn")
	wantEq(t, f.state().Tasks["t_auto"].Assignee, "w-auto", "t_auto assigned to w-auto")
	sentAuto := tls.sentFor(wAuto.ConversationID)
	wantTrue(t, len(sentAuto) > 0, "expected kickoff message for w-auto")
	wantEq(t, sentAuto[len(sentAuto)-1].PlanModel, synthCodeFlashNext, "kickoff PlanModel must reflect switched model")

	// 2. Eligible spillover worker (explicit model + AllowSpillover=true) spawned with TaskName.
	wSpill, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:        f.id,
		CallerConvID:   f.coordConv,
		Name:           "w-spill",
		Role:           RoleWorker,
		Model:          "pro-next",
		AllowSpillover: true,
		Brief:          "Execute t_spill",
		TaskName:       "t_spill",
	})
	noErr(t, err, "SpawnMember spillover with TaskName")
	f.convs[wSpill.Name] = wSpill.ConversationID
	wantEq(t, evalCount.Load(), int32(2), "task_start_router invoked for spillover spawn")
	wantEq(t, wSpill.ModelEnum, synthCodeFlashNext, "returned spillover MemberRecord must reflect post-claim switch")
	wantEq(t, f.state().Members["w-spill"].ModelEnum, synthCodeFlashNext, "snapshot spillover MemberRecord must reflect switch")
	sentSpill := tls.sentFor(wSpill.ConversationID)
	wantTrue(t, len(sentSpill) > 0, "expected kickoff message for w-spill")
	wantEq(t, sentSpill[len(sentSpill)-1].PlanModel, synthCodeFlashNext, "spillover kickoff PlanModel must reflect switched model")

	reqs := tr.snapshotReqs(decisions.HookTaskStartRouter)
	wantEq(t, len(reqs), 2, "expected 2 task_start_router invocations")

	f.report("w-auto", "t_auto", "auto done")
	f.review("v1", "t_auto", false, "approved")
	f.report("w-spill", "t_spill", "spill done")
	f.review("v1", "t_spill", false, "approved")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush spawn trials")
	noErr(t, runner.Flush(h.ctx), "flush spawn outcomes")
	trials, tErr := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, tErr, "ListTaperTrials")
	wantEq(t, len(trials), 2, "expected 2 taper trials")
	for _, trl := range trials {
		wantTrue(t, trl.StartDecisionID != "", "trial %s must record non-empty StartDecisionID", trl.TaskName)
	}
}

func TestSpawnStartTaper_SpawnWithTaskName_HardPinnedSkips(t *testing.T) {
	tr := &taperTestTransport{}
	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter {
			return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
		}
		return makeModelTaperResp("keep", 0.90, false, 1)
	}

	h, tls, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-spawn-pinned", "Spawn Hard Pin", "Verify hard-pinned SpawnMember skips task_start_router", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_pinned", "Pinned worker spawn task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/pinned.go"}
	})

	wPinned, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:          f.id,
		CallerConvID:     f.coordConv,
		Name:             "w-pinned",
		Role:             RoleWorker,
		Model:            "pro-next",
		ExplicitModelPin: true,
		AllowSpillover:   false,
		Brief:            "Execute t_pinned",
		TaskName:         "t_pinned",
	})
	noErr(t, err, "SpawnMember hard-pinned with TaskName")
	f.convs[wPinned.Name] = wPinned.ConversationID

	wantEq(t, len(tr.snapshotReqs(decisions.HookTaskStartRouter)), 0, "hard-pinned worker must skip task_start_router")
	wantEq(t, wPinned.ModelEnum, synthCodeProNext, "hard-pinned returned MemberRecord stays pro-next")
	wantEq(t, f.state().Members["w-pinned"].ModelEnum, synthCodeProNext, "hard-pinned snapshot stays pro-next")
	wantEq(t, f.state().Tasks["t_pinned"].Status, TaskStatusActive, "t_pinned claimed on spawn")
	sentPinned := tls.sentFor(wPinned.ConversationID)
	wantTrue(t, len(sentPinned) > 0, "expected kickoff for w-pinned")
	wantEq(t, sentPinned[len(sentPinned)-1].PlanModel, synthCodeProNext, "hard-pinned kickoff PlanModel stays pro-next")

	f.report("w-pinned", "t_pinned", "pinned done")
	f.review("v1", "t_pinned", false, "approved")
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush pinned trials")
	noErr(t, runner.Flush(h.ctx), "flush pinned outcomes")
	trials, tErr := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, tErr, "ListTaperTrials pinned")
	wantEq(t, len(trials), 0, "hard-pinned worker must not record taper trial")
}

func TestSpawnStartTaper_SpawnReverifyOnConcurrentKillDuringEval(t *testing.T) {
	enteredEval := make(chan struct{}, 1)
	releaseEval := make(chan struct{})
	var gateOnce atomic.Bool

	tr := &taperTestTransport{}
	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter && gateOnce.CompareAndSwap(false, true) {
			select {
			case enteredEval <- struct{}{}:
			default:
			}
			<-releaseEval
		}
		return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
	}

	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-reverify", "Spawn Reverify", "Verify identity re-check after unlocked prepareClaimTask", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_race", "Concurrent kill task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/race.go"}
	})

	type spawnRes struct {
		mem *MemberRecord
		err error
	}
	resCh := make(chan spawnRes, 1)
	go func() {
		mem, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			Name:         "w-race",
			Role:         RoleWorker,
			Model:        "auto",
			Brief:        "Race spawn",
			TaskName:     "t_race",
		})
		resCh <- spawnRes{mem: mem, err: err}
	}()

	select {
	case <-enteredEval:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for unlocked prepareClaimTask")
	}

	// Kill w-race while SpawnMember has ls.mu unlocked for task_start_router evaluation.
	var raceConv string
	waitFor(t, 2*time.Second, "w-race visible before kill", func() bool {
		st := f.state()
		m := st.Members["w-race"]
		if m != nil && m.State != MemberStateKilled {
			raceConv = m.ConversationID
			return true
		}
		return false
	})
	_, killErr := h.mgr.KillMember(h.ctx, f.id, f.coordConv, "w-race", false)
	noErr(t, killErr, "KillMember during unlocked spawn eval")

	close(releaseEval)
	got := <-resCh
	wantTrue(t, got.err != nil, "SpawnMember must fail when enrolled member is killed while unlocked")
	wantEq(t, f.state().Tasks["t_race"].Status, TaskStatusUnclaimed, "t_race must remain unclaimed after failed spawn re-verification")
	wantEq(t, len(tls.sentFor(raceConv)), 0, "killed member must not receive kickoff")
}

func TestSpawnStartTaper_WaitingPathsDrainAndPeriodicBackstopOffLock(t *testing.T) {
	tr := &taperTestTransport{}
	var lsRef atomic.Pointer[liveSwarm]

	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter {
			if ls := lsRef.Load(); ls != nil {
				// Must be callable off-lock; deadlocks if ls.mu is held by this goroutine or waiting on Decisions.
				ls.mu.Lock()
				ls.mu.Unlock()
			}
			return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
		}
		return makeModelTaperResp("keep", 0.90, false, 1)
	}

	h, _, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-wait-backstop", "Wait Drain & Backstop", "Verify waiting_paths drain and periodic backstop off-lock eval", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	ls := f.live()
	lsRef.Store(ls)

	spawnParked(f, "v1", RoleVerifier, "opus-high")
	w1 := spawnTaperable(f, "w1", "pro-next")
	wReader := spawnParked(f, "w-reader", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
	})
	f.tasks(
		CreateTaskRequest{Name: "t_wait", Purpose: "Edit pkg/wait.go", OwnedPaths: []string{"pkg/wait.go"}, Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_read", Purpose: "Read pkg/wait.go", ReadPaths: []string{"pkg/wait.go"}, ReadOnly: true, Witnesses: []string{"v1"}},
	)

	// Claim and report t_wait on gen 1, then claim t_read while t_wait is in review_pin.
	f.claim("t_wait", w1.Name)
	f.report(w1.Name, "t_wait", "gen1 output")
	f.claim("t_read", wReader.Name)

	// Reject t_wait with AutoReclaim: path conflict with t_read parks t_wait in waiting_paths.
	revRec := f.review("v1", "t_wait", true, "needs rework")
	wantTrue(t, revRec.Status == TaskStatusWaitingPaths && revRec.PendingReclaim != nil, "expected waiting_paths for t_wait, got %+v", revRec)

	// Reset w1 to pro-next so we can observe DrainWaitingPathsForSwarms pre-evaluating t_wait off-lock
	// before drainWaitingPathsLocked calls claimTaskLocked.
	ls.mu.Lock()
	mutateMemberForTest(ls, w1.Name, func(m *MemberRecord) {
		m.ModelRequested = "pro-next"
		m.ModelEnum = synthCodeProNext
		m.ModelLabel = "Gemini Pro Next"
		m.CostTier = CostTierCritical
		m.LastModelSwitchAt = time.Time{}
	})
	ls.mu.Unlock()

	reqsBeforeDrain := len(tr.snapshotReqs(decisions.HookTaskStartRouter))
	// Release t_read path lease by reporting it; wait until t_wait drains back to active gen 2.
	f.report(wReader.Name, "t_read", "reader finished")
	waitFor(t, 3*time.Second, "t_wait drained from waiting_paths to active gen 2", func() bool {
		st := f.state()
		tWait := st.Tasks["t_wait"]
		return tWait != nil && tWait.Status == TaskStatusActive && tWait.Generation == 2 && tWait.PendingReclaim == nil
	})
	reqsAfterDrain := tr.snapshotReqs(decisions.HookTaskStartRouter)
	wantTrue(t, len(reqsAfterDrain) > reqsBeforeDrain, "expected task_start_router call during waiting_paths drain")
	wantContains(t, promptInputText(reqsAfterDrain[len(reqsAfterDrain)-1]), "t_wait", "waiting_paths drain evaluated t_wait")

	// Also verify periodic AutoDispatch backstop (triggerDeferredDispatches) runs preEvaluateReadyTasks off-lock.
	wBackstop := spawnTaperable(f, "w-backstop", "pro-next")
	f.task("t_backstop", "Periodic backstop task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/backstop.go"}
	})
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) {
		st.AutoDispatch = true
	})
	ls.mu.Unlock()

	reqsBeforeBackstop := len(tr.snapshotReqs(decisions.HookTaskStartRouter))
	h.mgr.triggerDeferredDispatches(h.ctx)

	st := f.state()
	wantEq(t, st.Tasks["t_backstop"].Status, TaskStatusActive, "t_backstop claimed by periodic backstop")
	wantEq(t, st.Tasks["t_backstop"].Assignee, wBackstop.Name, "t_backstop assigned to w-backstop")
	wantEq(t, st.Members[wBackstop.Name].ModelEnum, synthCodeFlashNext, "periodic backstop start-routed w-backstop to flash-next")
	reqsAfterBackstop := tr.snapshotReqs(decisions.HookTaskStartRouter)
	wantTrue(t, len(reqsAfterBackstop) > reqsBeforeBackstop, "expected task_start_router call during periodic backstop")
	foundBackstop := false
	for _, r := range reqsAfterBackstop[reqsBeforeBackstop:] {
		if strings.Contains(promptInputText(r), "t_backstop") {
			foundBackstop = true
			break
		}
	}
	wantTrue(t, foundBackstop, "periodic backstop evaluated t_backstop")

	f.report(wBackstop.Name, "t_backstop", "backstop done")
	f.review("v1", "t_backstop", false, "approved")
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush backstop trials")
	noErr(t, runner.Flush(h.ctx), "flush backstop outcomes")
	trials, tErr := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, tErr, "ListTaperTrials backstop")
	var foundTrial bool
	for _, trl := range trials {
		if trl.TaskName == "t_backstop" {
			foundTrial = true
			wantTrue(t, trl.StartDecisionID != "", "t_backstop must record non-empty StartDecisionID")
		}
	}
	wantTrue(t, foundTrial, "expected taper trial for t_backstop")
}

func TestSpawnStartTaper_SpawnReverifyOnConcurrentDeactivationDuringEval(t *testing.T) {
	enteredEval := make(chan struct{}, 1)
	releaseEval := make(chan struct{})
	var gateOnce atomic.Bool

	tr := &taperTestTransport{}
	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter && gateOnce.CompareAndSwap(false, true) {
			select {
			case enteredEval <- struct{}{}:
			default:
			}
			<-releaseEval
		}
		return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
	}

	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-deact", "Spawn Deact", "Verify status/hydration snapshot before unlock", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_deact", "Concurrent deactivation task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/deact.go"}
	})

	type spawnRes struct {
		mem *MemberRecord
		err error
	}
	resCh := make(chan spawnRes, 1)
	go func() {
		mem, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			Name:         "w-deact",
			Role:         RoleWorker,
			Model:        "auto",
			Brief:        "Deact spawn",
			TaskName:     "t_deact",
		})
		resCh <- spawnRes{mem: mem, err: err}
	}()

	select {
	case <-enteredEval:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for unlocked prepareClaimTask")
	}

	var deactConv string
	waitFor(t, 2*time.Second, "w-deact visible before deactivation", func() bool {
		if m := f.state().Members["w-deact"]; m != nil {
			deactConv = m.ConversationID
			return true
		}
		return false
	})

	ls := f.live()
	ls.mu.Lock()
	noErr(t, ls.aggregate.SetTerminalStatus(SwarmStatusCancelled, time.Now().UTC()), "SetTerminalStatus")
	cancelledMeta := ls.aggregate.Metadata()
	ls.active.Store(false)
	ls.aggregate.RestoreMetadata(nil)
	ls.mu.Unlock()

	stopToggle := make(chan struct{})
	toggleDone := make(chan struct{})
	go func() {
		defer close(toggleDone)
		for i := 0; ; i++ {
			select {
			case <-stopToggle:
				return
			default:
			}
			ls.mu.Lock()
			if i%2 == 0 {
				ls.aggregate.RestoreMetadata(cancelledMeta)
			} else {
				ls.aggregate.RestoreMetadata(nil)
			}
			ls.mu.Unlock()
		}
	}()
	defer func() {
		close(stopToggle)
		<-toggleDone
		ls.mu.Lock()
		ls.aggregate.RestoreMetadata(cancelledMeta)
		ls.mu.Unlock()
	}()

	close(releaseEval)
	got := <-resCh
	wantTrue(t, got.err != nil, "SpawnMember must fail when swarm deactivates while unlocked")
	wantContains(t, got.err.Error(), "is no longer active", "expected inactive swarm error")
	wantEq(t, len(tls.sentFor(deactConv)), 0, "deactivated swarm member must not receive kickoff")
}

func TestSpawnStartTaper_PreEvaluateWaitingPathsRerouteReadOnlyAndRaceFree(t *testing.T) {
	runConcurrent := func(t *testing.T, name string, useLazyPool bool) {
		t.Helper()
		tr := &taperTestTransport{}
		var lsRef atomic.Pointer[liveSwarm]
		tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				if ls := lsRef.Load(); ls != nil {
					ls.mu.Lock()
					ls.mu.Unlock()
				}
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		}

		h, _, _ := newTaperTestHarness(t, tr)
		// Only the concurrent pre-evaluations should touch this fixture. The
		// watchdog can drain t_wait and the claim wake can dirty w1.
		h.mgr.promptSupervisor.Stop()
		h.mgr.waker.Stop()
		var f *swarmFixture
		if useLazyPool {
			parent := h.initSwarm("conv-coord-parent-"+name, "Parent "+name, "Parent swarm for lazy pool verifier fixture", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
			})
			pw := spawnParked(parent, "pw", RoleWorker, "pro-next")
			parent.task("p_task", "Delegate child swarm", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"pkg/"}
			})
			parent.claim("p_task", pw.Name)
			f = parent.sprout(pw.Name, "p_task", "Reroute "+name, func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
					p.StartRoutingEnabled = true
				})
			})
		} else {
			f = h.initSwarm("conv-coord-reroute-"+name, "Reroute "+name, "Verify read-only reroute pre-eval under RLock", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
					p.StartRoutingEnabled = true
				})
			})
		}
		ls := f.live()
		lsRef.Store(ls)

		var busyWitnesses []string
		if !useLazyPool {
			spawnParked(f, "v1", RoleVerifier, "opus-high")
			spawnParked(f, "v2", RoleVerifier, "opus-high")
		} else {
			vBusy := spawnParked(f, "v-busy", RoleVerifier, "opus-high")
			busyWitnesses = []string{vBusy.Name}
		}
		w1 := spawnParked(f, "w1", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
			r.ExplicitModelPin = true
		})
		w2 := spawnTaperable(f, "w2", "pro-next")
		f.tasks(
			CreateTaskRequest{Name: "t_busy", Purpose: "Hold w1 active", OwnedPaths: []string{"pkg/busy.go"}, Witnesses: busyWitnesses},
			CreateTaskRequest{Name: "t_wait", Purpose: "Waiting rework needing reroute", OwnedPaths: []string{"pkg/wait.go"}},
		)
		f.claim("t_busy", w1.Name)

		var tracker *rootTreeTracker
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_wait", func(rec *TaskRecord) {
			rec.Status = TaskStatusWaitingPaths
			rec.Generation = 1
			rec.RequiredWitnesses = []string{"v-missing"}
			rec.PendingReclaim = &PendingReclaimSpec{
				Caller:   RoleCoordinator,
				Assignee: w1.Name,
				Reason:   "needs rework",
			}
		})
		if useLazyPool {
			tracker = newRootTreeTracker(f.id, RecursionPolicy{}, TreeBudget{MaxTokens: 100000}, time.Now().UTC())
			tracker.UpsertPoolVerifier("pool-root", poolVerifierInfo{
				Name:        "v-pool",
				ConvID:      "conv-v-pool",
				PublicID:    "pub-v-pool",
				ModelFamily: "anthropic",
				ModelEnum:   "opus-high",
			})
			ls.treeTracker = tracker
			lin := *ls.aggregate.Lineage()
			lin.VerifierPoolSwarmID = "pool-root"
			ls.aggregate.InstallChildLineage(&lin)
		}
		_ = ls.flushDirtyLocked()
		preEff := ls.takePostUnlockEffectsLocked()
		rrBefore := ls.witnessRR
		ls.mu.Unlock()
		h.mgr.runPostUnlockEffects(preEff)

		const workers = 4
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				<-start
				h.mgr.preEvaluateWaitingPaths(ls)
			}()
		}
		close(start)
		wg.Wait()

		ls.mu.Lock()
		rrAfter := ls.witnessRR
		dirtyEmpty := ls.dirtySet.Empty()
		effectsEmpty := ls.pendingEffects.empty()
		poolMember := ls.aggregate.Member("v-pool")
		ls.mu.Unlock()

		wantEq(t, rrAfter, rrBefore, "preEvaluateWaitingPaths must not mutate witnessRR")
		wantTrue(t, dirtyEmpty, "preEvaluateWaitingPaths must not dirty swarm state")
		wantTrue(t, effectsEmpty, "preEvaluateWaitingPaths must not queue post-unlock effects")
		wantTrue(t, h.mgr.dynamicModel.hasPreparedStartLocked(f.id, "t_wait", w2.Name, 1), "expected prepared start for rerouted w2")
		if useLazyPool {
			wantTrue(t, poolMember == nil, "preEvaluateWaitingPaths must not enroll lazy pool verifier")
			poolList := tracker.ListPoolVerifiers("pool-root")
			wantEq(t, len(poolList), 1, "pool verifier list length")
			wantEq(t, poolList[0].InFlight, 0, "preEvaluateWaitingPaths must not increment pool verifier InFlight")
		}
	}

	t.Run("local_verifiers", func(t *testing.T) { runConcurrent(t, "local", false) })
	t.Run("lazy_pool_verifier", func(t *testing.T) { runConcurrent(t, "pool", true) })
}
