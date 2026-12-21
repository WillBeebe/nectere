package swarm

import (
	"fmt"
	"testing"
	"time"
)

func TestAutoSettleUnanimousApproveAndAutoDispatch(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("coord-auto-1", "Auto-Settle Pipeline Test",
		"Verify zero-coordinator auto-settlement and prefix-routed auto-dispatch",
		func(r *InitSwarmRequest) { r.AutoSettle = true; r.MaxAutoRework = 2 })
	wantTrue(t, f.snap.AutoSettle && f.snap.AutoDispatch && f.snap.MaxAutoRework == 2, "auto_settle config: %+v", f.snap)

	f.tasks(
		CreateTaskRequest{Name: "m1", Purpose: "Build m1", AcceptanceCriteria: "m1 done", Witnesses: []string{"ver-1"}},
		CreateTaskRequest{Name: "m2", Purpose: "Build m2", AcceptanceCriteria: "m2 done", Witnesses: []string{"ver-1"}},
		CreateTaskRequest{
			Name: "integ_a", Purpose: "Integrate m1+m2", AcceptanceCriteria: "integ_a done",
			Witnesses: []string{"ver-1"}, DependsOn: []PendingTaskDep{{TaskName: "m1"}, {TaskName: "m2"}},
		},
	)
	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "ver-1", Role: RoleVerifier, Brief: "Verify", StartParked: true},
		SpawnMemberRequest{Name: "w1", Role: RoleWorker, Brief: "Build m1", TaskName: "m1"},
		SpawnMemberRequest{Name: "w2", Role: RoleWorker, Brief: "Build m2", TaskName: "m2"},
		SpawnMemberRequest{Name: "integ-1", Role: RoleWorker, Brief: "Integrate", TaskPrefix: "integ_", StartParked: true},
	)

	f.report("w1", "m1", "m1 output")
	f.report("w2", "m2", "m2 output")
	noErr(t, drop(h.mgr.MarkWait(f.id, f.conv("w1"), WakeModeMentions)), "MarkWait w1")

	batchRes, err := h.mgr.WitnessReviewBatch(WitnessReviewBatchRequest{
		SwarmID: f.id, CallerConvID: f.conv("ver-1"),
		Reviews: []WitnessReviewRequest{
			{TaskName: "m1", Dissent: false, Assessment: "verified m1"},
			{TaskName: "m2", Dissent: false, Assessment: "verified m2"},
		},
	})
	noErr(t, err, "WitnessReviewBatch")
	wantEq(t, len(batchRes.Reviewed), 2, "batch reviewed")

	st := f.state()
	wantTrue(t, st.Tasks["m1"].Status == TaskStatusAccepted && st.Tasks["m2"].Status == TaskStatusAccepted, "m1/m2 accepted")
	wantTrue(t, st.Tasks["integ_a"].Status == TaskStatusActive && st.Tasks["integ_a"].Assignee == "integ-1", "integ_a dispatched: %+v", st.Tasks["integ_a"])

	h.ls.waitSentContains(t, f.conv("integ-1"), "integ_a", time.Second)
	waitWakerIdle(t, h.mgr, f.id, RoleCoordinator, time.Second)
	wantEq(t, len(h.ls.sentPrompts("coord-auto-1")), 0, "0 coordinator wakes before complete")

	f.report("integ-1", "integ_a", "integ_a output")
	revRec := f.review("ver-1", "integ_a", false, "verified integ_a")
	wantEq(t, revRec.Status, TaskStatusAccepted, "integ_a accepted")

	h.ls.waitSentContains(t, "coord-auto-1", "SWARM COMPLETE", time.Second)
	wantEq(t, len(h.ls.sentPrompts("coord-auto-1")), 1, "exactly 1 SWARM COMPLETE wake")
	proofs := f.verifyProofs(false)
	wantTrue(t, proofs.AllVerified && proofs.GoalPlanVerified && proofs.TotalChecked == 4, "4/4 proofs: %+v", proofs)
}

func TestAutoSettleDualWitnessDissentAutoReworkAndEscalation(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("coord-auto-2", "Auto-Rework Dual Witness Test",
		"Verify dual-witness auto-rework up to max_auto_rework and escalation beyond",
		func(r *InitSwarmRequest) { r.AutoSettle = true; r.MaxAutoRework = 1 })

	f.task("t1", "Build t1", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Zero bugs"
		r.Witnesses = []string{"ver-a", "ver-b"}
		r.DissentPolicy = "block"
	})
	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "ver-a", Role: RoleVerifier, Brief: "Anthropic reviewer", StartParked: true},
		SpawnMemberRequest{Name: "ver-b", Role: RoleVerifier, Brief: "Google reviewer", StartParked: true},
		SpawnMemberRequest{Name: "w1", Role: RoleWorker, Brief: "Build t1", TaskName: "t1"},
	)

	f.report("w1", "t1", "buggy v1")
	r1 := f.review("ver-a", "t1", true, "bug in v1")
	wantTrue(t, r1.Status == TaskStatusReported && r1.Generation == 1, "1/2 dissent: %+v", r1)
	r2 := f.review("ver-b", "t1", false, "looks ok to me")
	wantTrue(t, r2.Status == TaskStatusActive && r2.Generation == 2, "2/2 auto-reclaim: %+v", r2)
	h.ls.waitSentContains(t, f.conv("w1"), "re-leased as gen 2", time.Second)
	waitWakerIdle(t, h.mgr, f.id, RoleCoordinator, time.Second)
	wantEq(t, len(h.ls.sentPrompts("coord-auto-2")), 0, "0 coordinator wakes on gen=1 auto-rework")

	f.report("w1", "t1", "still buggy v2")
	f.review("ver-a", "t1", true, "still buggy")
	r3 := f.review("ver-b", "t1", true, "confirmed bug")
	wantTrue(t, r3.Status == TaskStatusIncomplete && r3.Generation == 2, "gen=2 dissent auto-settles incomplete: %+v", r3)
	st := f.state()
	for _, ev := range st.Attention {
		if ev.Kind == EscalationKindReworkExhausted && ev.Pending {
			t.Fatalf("unexpected pending rework_exhausted attention: %+v", ev)
		}
	}
	h.ls.waitSentContains(t, "coord-auto-2", "AUTO-SETTLED INCOMPLETE", time.Second)
}

func TestCrossFamilyWitnessSelectionAndAutoModelTiering(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	catNow := time.Now()
	cat := makePublicDefaultTestCatalog(catNow)
	setBucketQuota(cat, "google-flash", 95.0, catNow.Add(10*time.Hour))
	h.ls.setModels(cat)

	f := h.initSwarm("coord-xfam", "Cross-Family & Auto-Tier Test",
		"Test cross-family dual witness pooling and width-aware auto model tiering",
		func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.DefaultWitnessStrategy = "cross_family"
			r.DefaultWitnessCount = 2
		})
	var treqs []CreateTaskRequest
	var mreqs []SpawnMemberRequest
	for i := 1; i <= 4; i++ {
		mreqs = append(mreqs, SpawnMemberRequest{Name: fmt.Sprintf("v%d", i), Role: RoleVerifier, Model: "auto", Brief: "Verify", StartParked: true})
	}
	for i := 1; i <= 6; i++ {
		tn := fmt.Sprintf("t%d", i)
		treqs = append(treqs, CreateTaskRequest{Name: tn, Purpose: "Task", AcceptanceCriteria: "ok"})
		mreqs = append(mreqs, SpawnMemberRequest{Name: fmt.Sprintf("w%d", i), Role: RoleWorker, Model: "auto", Brief: "Do", TaskName: tn})
	}
	f.tasks(treqs...)
	mems := f.spawnMixed(nil, mreqs...)
	wantEq(t, len(mems), 10, "spawned members")

	st := f.state()
	for _, tc := range []struct{ n, fam string }{{"v1", "anthropic"}, {"v2", "google"}, {"v3", "anthropic"}, {"v4", "google"}} {
		wantEq(t, st.Members[tc.n].ModelFamily, tc.fam, tc.n+" family")
	}
	stdAlias := ModelForCostTier(CostTierStandard)
	loads := map[string]int{}
	for i := 1; i <= 6; i++ {
		wantEq(t, st.Members[fmt.Sprintf("w%d", i)].ModelRequested, stdAlias, "wide worker")
		wits := st.Tasks[fmt.Sprintf("t%d", i)].RequiredWitnesses
		wantEq(t, len(wits), 2, "2 witnesses")
		fams := map[string]bool{}
		for _, w := range wits {
			fams[st.Members[w].ModelFamily] = true
			loads[w]++
		}
		wantTrue(t, fams["anthropic"] && fams["google"], "dual-family coverage missing: %v", wits)
	}
	for _, vn := range []string{"v1", "v2", "v3", "v4"} {
		wantEq(t, loads[vn], 3, "balanced verifier load "+vn)
	}

	f2 := h.initSwarm("coord-narrow", "Narrow Auto-Tier Test", "Test narrow <=5 untagged auto-tiering")
	narrow, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID: f2.id, CallerConvID: "coord-narrow", Name: "deep", N: 3, Model: "auto", Brief: "Deep work",
	})
	noErr(t, err, "SpawnMemberBatch")
	for _, m := range narrow {
		wantEq(t, m.ModelRequested, stdAlias, "narrow worker "+m.Name)
	}
}

func TestOwnedPathsConflictGuardAndAutoRelease(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("coord-paths", "Owned Paths Shared-FS Test",
		"Verify parallel integrators share a filesystem safely via owned_paths leases",
		func(r *InitSwarmRequest) { r.AutoSettle = true; r.DefaultWitnessStrategy = "least_loaded" })

	f.tasks(
		CreateTaskRequest{Name: "integ_1", Purpose: "Edit a.py", OwnedPaths: []string{"integ/a.py"}},
		CreateTaskRequest{Name: "integ_2", Purpose: "Edit registry.json first", OwnedPaths: []string{"integ/registry.json"}},
		CreateTaskRequest{Name: "integ_3", Purpose: "Audit registry.json second", OwnedPaths: []string{"integ/registry.json", "integ/report.md"}},
		CreateTaskRequest{Name: "integ_4", Purpose: "Edit dir subtree", OwnedPaths: []string{"integ/sub/**"}},
		CreateTaskRequest{Name: "integ_5", Purpose: "Edit file inside sub", OwnedPaths: []string{"integ/sub/x.py"}},
	)
	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "ver-1", Role: RoleVerifier, Brief: "Verify", StartParked: true},
		SpawnMemberRequest{Name: "i1", Role: RoleWorker, Brief: "Int 1", TaskPrefix: "integ_", TaskName: "integ_1"},
		SpawnMemberRequest{Name: "i2", Role: RoleWorker, Brief: "Int 2", TaskPrefix: "integ_", TaskName: "integ_2"},
		SpawnMemberRequest{Name: "i3", Role: RoleWorker, Brief: "Int 3", TaskPrefix: "integ_", StartParked: true},
		SpawnMemberRequest{Name: "i4", Role: RoleWorker, Brief: "Int 4", TaskPrefix: "integ_", TaskName: "integ_4"},
	)

	for _, tn := range []string{"integ_3", "integ_5"} {
		_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv("i3"), TaskName: tn})
		wantErr(t, err, "owned_paths lease conflict")
	}
	nr, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv("i3"), NextReady: true, TaskPrefix: "integ_"})
	noErr(t, err, "NextReady")
	wantTrue(t, !nr.Claimed && nr.QueueEmpty, "expected queue_empty: %+v", nr)

	f.report("i2", "integ_2", "reg v1")
	f.review("ver-1", "integ_2", false, "ok")
	st := f.state()
	wantEq(t, st.Tasks["integ_2"].Status, TaskStatusAccepted, "integ_2 accepted")
	wantTrue(t, st.Tasks["integ_3"].Status == TaskStatusActive && st.Tasks["integ_3"].Assignee == "i3", "integ_3 auto-dispatched: %+v", st.Tasks["integ_3"])
	h.ls.waitSentContains(t, f.conv("i3"), "integ_3", time.Second)
}

func TestScaleAutoSettle100TasksDualFamilyAndParallelIntegrators(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	buildTasks, integTasks, numVer, numWork, numInteg := 60, 40, 6, 15, 5
	if testing.Short() {
		buildTasks, integTasks, numVer, numWork, numInteg = 18, 12, 4, 6, 3
	}
	totalTasks := buildTasks + integTasks
	start := time.Now()
	f := h.initSwarm("coord-scale-100", "100-Task Auto-Settle Dual-Family Scale Test",
		"Prove build + shared-FS integration tasks with zero coordinator resolves",
		func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.MaxAutoRework = 2
			r.DefaultWitnessStrategy = "cross_family"
			r.DefaultWitnessCount = 2
		})

	tasks := make([]CreateTaskRequest, 0, totalTasks)
	for i := 1; i <= buildTasks; i++ {
		tasks = append(tasks, CreateTaskRequest{
			Name: fmt.Sprintf("b%02d", i), Purpose: "Build shard", AcceptanceCriteria: "Shard ok",
			OwnedPaths: []string{fmt.Sprintf("modules/m%02d.py", i)},
		})
	}
	for i := 1; i <= integTasks; i++ {
		dep1 := fmt.Sprintf("b%02d", ((i-1)%buildTasks)+1)
		dep2 := fmt.Sprintf("b%02d", (i%buildTasks)+1)
		tasks = append(tasks, CreateTaskRequest{
			Name: fmt.Sprintf("integ_%02d", i), Purpose: "Integrate shard", AcceptanceCriteria: "Integration ok",
			DependsOn:  []PendingTaskDep{{TaskName: dep1}, {TaskName: dep2}},
			OwnedPaths: []string{fmt.Sprintf("integ/bucket_%02d.json", i%5)},
		})
	}
	f.tasks(tasks...)

	roster := make([]SpawnMemberRequest, 0, numVer+numWork+numInteg)
	for i := 1; i <= numVer; i++ {
		roster = append(roster, SpawnMemberRequest{Name: fmt.Sprintf("ver-%02d", i), Role: RoleVerifier, Model: "auto", Brief: "Verify", StartParked: true})
	}
	for i := 1; i <= numWork; i++ {
		roster = append(roster, SpawnMemberRequest{Name: fmt.Sprintf("w-%02d", i), Role: RoleWorker, Model: "auto", Brief: "Build", TaskName: fmt.Sprintf("b%02d", i)})
	}
	for i := 1; i <= numInteg; i++ {
		roster = append(roster, SpawnMemberRequest{Name: fmt.Sprintf("integ-%02d", i), Role: RoleWorker, Model: "auto", Brief: "Integrate", TaskPrefix: "integ_", StartParked: true})
	}
	f.spawnMixed(nil, roster...)

	for iter := 0; iter < 400; iter++ {
		st := f.state()
		accepted, activeFound, reportedFound := 0, 0, 0
		heldPaths := map[string]string{}
		for _, tn := range st.TaskOrder {
			tk := st.Tasks[tn]
			switch tk.Status {
			case TaskStatusAccepted:
				accepted++
			case TaskStatusActive, TaskStatusReported, TaskStatusReviewed:
				for _, p := range tk.OwnedPaths {
					if prev, dup := heldPaths[p]; dup {
						t.Fatalf("PATH CONFLICT VIOLATION: %q held by %s and %s", p, prev, tk.Name)
					}
					heldPaths[p] = tk.Name
				}
			}
			switch tk.Status {
			case TaskStatusActive:
				activeFound++
				wConv := st.Members[tk.Assignee].ConversationID
				f.report(wConv, tk.Name, "verified output for "+tk.Name)
				_, _ = h.mgr.MarkWait(f.id, wConv, WakeModeMentions)
			case TaskStatusReported:
				reportedFound++
				wantEq(t, len(tk.RequiredWitnesses), 2, tk.Name+" witnesses")
				fams := map[string]bool{}
				for _, wn := range tk.RequiredWitnesses {
					fams[st.Members[wn].ModelFamily] = true
					if !containsWitnessReview(tk.Reviews, wn) {
						f.review(st.Members[wn].ConversationID, tk.Name, false, "verified "+tk.Name)
					}
				}
				wantTrue(t, fams["anthropic"] && fams["google"], "%s lacked dual-family witnesses: %v", tk.Name, tk.RequiredWitnesses)
			}
		}
		if accepted == totalTasks {
			goto done
		}
		wantTrue(t, activeFound > 0 || reportedFound > 0, "stalled at iter=%d accepted=%d/%d", iter, accepted, totalTasks)
	}
done:
	accepted := 0
	for _, tk := range f.state().Tasks {
		if tk.Status == TaskStatusAccepted {
			accepted++
		}
	}
	wantEq(t, accepted, totalTasks, "accepted tasks")
	proofs := f.verifyProofs(false)
	wantTrue(t, proofs.AllVerified && proofs.GoalPlanVerified && proofs.TotalChecked == totalTasks+1, "proofs: %+v", proofs)
	t.Logf("%d tasks (%d build + %d shared-FS integration across 5 buckets, %d dual-family reviews, 0 coordinator resolves) verified offline in %s",
		totalTasks, buildTasks, integTasks, totalTasks*2, time.Since(start).Round(time.Millisecond))
}

func TestAutoDispatch_IndexedSemanticsAndTieBreaks(t *testing.T) {
	t.Parallel()

	t.Run("longest_prefix_rank_warmth_and_name_tiebreaks", func(t *testing.T) {
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		f := h.initSwarm("coord-disp-1", "Dispatch Tiebreaks", "Verify indexed tiebreaks",
			func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
		f.spawn("v1", RoleVerifier, "", parked)
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "w-short", Role: RoleWorker, Brief: "worker", Model: "flash-next", TaskPrefix: "integ_", StartParked: true},
			SpawnMemberRequest{Name: "w-long-b", Role: RoleWorker, Brief: "worker", Model: "flash-next", TaskPrefix: "integ_v2_", StartParked: true},
			SpawnMemberRequest{Name: "w-long-a", Role: RoleWorker, Brief: "worker", Model: "flash-next", TaskPrefix: "integ_v2_", StartParked: true},
			SpawnMemberRequest{Name: "w-cheap", Role: RoleWorker, Brief: "worker", Model: "flash-lite", TaskPrefix: "cheap_", StartParked: true},
			SpawnMemberRequest{Name: "w-pricey", Role: RoleWorker, Brief: "worker", Model: "pro-next", TaskPrefix: "cheap_", StartParked: true},
			SpawnMemberRequest{Name: "w-gen", Role: RoleWorker, Brief: "worker", Model: "flash-next", StartParked: true},
		)
		ls := f.live()
		ls.mu.Lock()
		// Mark w-long-b warmer (KickoffDelivered=true) than w-long-a so warmth beats lexicographic Name.
		mutateMemberForTest(ls, "w-long-b", func(m *MemberRecord) { m.KickoffDelivered = true })
		ls.mu.Unlock()

		f.tasks(
			CreateTaskRequest{Name: "integ_v2_release", Purpose: "Longest prefix + warmth", Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "cheap_check", Purpose: "Cost-tier rank preference", CostTier: "trivial", Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "general_work", Purpose: "Generalist fallback", Witnesses: []string{"v1"}},
		)
		ls.mu.Lock()
		_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()

		st := f.state()
		wantEq(t, st.Tasks["integ_v2_release"].Assignee, "w-long-b", "longest prefix + warm worker")
		wantEq(t, st.Tasks["cheap_check"].Assignee, "w-cheap", "lower cost rank preferred for cheap_check")
		wantEq(t, st.Tasks["general_work"].Assignee, "w-gen", "generalist assigned general_work")
	})

	t.Run("agent_caps_prior_ro_cost_qualify_and_prefix_steal", func(t *testing.T) {
		t0 := time.Now().UTC()
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker(), withClock(t0))
		f := h.initSwarm("coord-disp-2", "Dispatch Filters", "Verify agent/caps/priorRO/cost/steal filters",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.AllowPrefixStealAfterSec = 30
			})
		f.spawn("v1", RoleVerifier, "", parked)
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "w-lite", Role: RoleWorker, Brief: "worker", Model: "flash-lite", CapabilityTags: []string{"Go"}, StartParked: true},
			SpawnMemberRequest{Name: "w-crit", Role: RoleWorker, Brief: "worker", Model: "pro-next", CapabilityTags: []string{"sql"}, StartParked: true},
			SpawnMemberRequest{Name: "w-ro", Role: RoleWorker, Brief: "worker", Model: "flash-next", StartParked: true},
			SpawnMemberRequest{Name: "w-pfx", Role: RoleWorker, Brief: "worker", Model: "flash-next", TaskPrefix: "api_", StartParked: true},
		)
		f.tasks(
			CreateTaskRequest{Name: "prior_ro_seed", Purpose: "Seed PriorRO", ReadOnly: true, Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "need_cap", Purpose: "Requires go cap", CapabilityTags: []string{"go"}, CostTier: "trivial", Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "need_crit", Purpose: "Needs critical rank", CostTier: "critical", Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "api_route", Purpose: "Prefix owned", Witnesses: []string{"v1"}},
		)
		// Claim and report prior_ro_seed as w-ro so PriorTaskWasReadOnly("w-ro") is naturally true.
		f.claim("prior_ro_seed", "w-ro")
		f.report("w-ro", "prior_ro_seed", "ro done")
		noErr(t, drop(h.mgr.MarkWait(f.id, f.conv("w-ro"), WakeModeMentions)), "MarkWait w-ro")

		ls := f.live()
		ls.mu.Lock()
		_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()

		st := f.state()
		wantEq(t, st.Tasks["need_cap"].Assignee, "w-lite", "capability match dispatched to w-lite")
		wantEq(t, st.Tasks["need_crit"].Assignee, "w-crit", "critical task routed to qualifying w-crit")
		wantEq(t, st.Tasks["api_route"].Assignee, "w-pfx", "prefix owner took api_route")

		// Add writable non-prefix task with only w-ro left idle -> blocked by priorRO diagnostic.
		f.tasks(
			CreateTaskRequest{Name: "write_any", Purpose: "Writable non-prefix", Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "api_second", Purpose: "Second prefix task while w-pfx busy", Witnesses: []string{"v1"}},
		)
		ls.mu.Lock()
		_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
		errWrite := ls.readyDispatchErr["write_any"]
		ls.mu.Unlock()
		wantContains(t, errWrite, "read-only idle workers")

		// Report w-crit on need_crit, clear write_any, then keep w-crit idle & non-RO before advancing clock.
		f.report("w-crit", "need_crit", "crit done")
		f.claim("write_any", "w-crit")
		f.report("w-crit", "write_any", "write done")
		noErr(t, drop(h.mgr.MarkWait(f.id, f.conv("w-crit"), WakeModeMentions)), "MarkWait w-crit")
		ls.mu.Lock()
		_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
		errPfx := ls.readyDispatchErr["api_second"]
		ls.mu.Unlock()
		wantContains(t, errPfx, "matches task_prefix")

		h.advance(35 * time.Second)
		ls.mu.Lock()
		_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()
		wantEq(t, f.state().Tasks["api_second"].Assignee, "w-crit", "stale prefix task stolen after AllowPrefixStealAfterSec")
	})
}

func TestAutoDispatch_ScaleLinearComplexity(t *testing.T) {
	t.Parallel()
	const n = 40
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	h.mgr.SetMaxLocalActiveForTests(100)
	h.mgr.quotaCtrl = nil
	h.mgr.bucketCtrl = nil
	f := h.initSwarm("coord-disp-scale", "Dispatch Linear Scale",
		"Verify O(T+M) indexed auto-dispatch on 40 ready tasks x 40 idle workers plus 2000-worker index check",
		func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.Recursion = &RecursionPolicy{MaxTreeMembers: 100, MaxConcurrentActive: 100}
		})
	f.spawn("v1", RoleVerifier, "", parked)

	tasks := make([]CreateTaskRequest, n)
	roster := make([]SpawnMemberRequest, n)
	for i := 0; i < n; i++ {
		pfx := ""
		if i < n/2 {
			pfx = fmt.Sprintf("p%02d_", i/4)
		}
		tasks[i] = CreateTaskRequest{
			Name:       fmt.Sprintf("%stask_%03d", pfx, i),
			Purpose:    "Linear dispatch scale",
			OwnedPaths: []string{fmt.Sprintf("pkg/%03d.go", i)},
			Witnesses:  []string{"v1"},
		}
		roster[i] = SpawnMemberRequest{
			Name:        fmt.Sprintf("w-%03d", i),
			Role:        RoleWorker,
			Brief:       "worker",
			Model:       "flash-next",
			TaskPrefix:  pfx,
			StartParked: true,
		}
	}
	f.tasks(tasks...)
	f.spawnMixed(nil, roster...)

	ls := f.live()
	start := time.Now()
	ls.mu.Lock()
	wakes := h.mgr.autoDispatchUnlockedLocked(ls, true)
	ls.mu.Unlock()
	elapsed := time.Since(start)

	wantEq(t, len(wakes), n, "all 40 tasks must dispatch in one pass")
	wantTrue(t, elapsed < 15*time.Second, "expected fast indexed dispatch for 40x40, took %s", elapsed)
	st := f.state()
	for i := 0; i < n; i++ {
		tn := tasks[i].Name
		wantEq(t, st.Tasks[tn].Status, TaskStatusActive, tn+" status")
	}

	// Verify O(T+M) dispatchIndex build + prefix trie + O(1) cursor drain at 2000 workers x 2000 tasks.
	const scaleN = 2000
	members := make(map[string]*MemberRecord, scaleN)
	for i := 0; i < scaleN; i++ {
		pfx := ""
		if i < scaleN/2 {
			pfx = fmt.Sprintf("svc%03d_", i/10)
		}
		name := fmt.Sprintf("sw-%04d", i)
		members[name] = &MemberRecord{
			Name:       name,
			Role:       RoleWorker,
			State:      MemberStateWaiting,
			ModelLabel: "flash-next",
			TaskPrefix: pfx,
		}
	}
	busy := make(map[string]bool, scaleN)
	idxStart := time.Now()
	ls.mu.Lock()
	idx := buildDispatchIndex(h.mgr, ls, members, busy)
	ls.mu.Unlock()
	matched := 0
	for i := 0; i < scaleN; i++ {
		pfx := ""
		if i < scaleN/2 {
			pfx = fmt.Sprintf("svc%03d_", i/10)
		}
		tn := fmt.Sprintf("%stask_%04d", pfx, i)
		b := idx.byPrefix[""]
		if pfxs := idx.prefixTrie.match(tn); len(pfxs) > 0 {
			b = idx.byPrefix[pfxs[len(pfxs)-1]]
		}
		if b != nil {
			for _, ak := range b.agents {
				var pick *dispatchWorker
				for _, cls := range b.byAgent[ak] {
					if dw := cls.nextIdle(busy); dw != nil {
						pick = dw
						break
					}
				}
				if pick != nil {
					busy[pick.mem.Name] = true
					matched++
					break
				}
			}
		}
	}
	idxElapsed := time.Since(idxStart)
	wantEq(t, matched, scaleN, "all 2000 indexed tasks matched")
	wantTrue(t, idxElapsed < 2*time.Second, "2000x2000 dispatchIndex build+drain should stay linear (<2s), took %s", idxElapsed)
}

func containsWitnessReview(reviews []ReviewRecord, witness string) bool {
	for _, rv := range reviews {
		if rv.Witness == witness {
			return true
		}
	}
	return false
}
