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

func containsWitnessReview(reviews []ReviewRecord, witness string) bool {
	for _, rv := range reviews {
		if rv.Witness == witness {
			return true
		}
	}
	return false
}
