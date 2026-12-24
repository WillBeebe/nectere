package swarm

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestRacerPolicy_CompiledDigestAndDecisions(t *testing.T) {
	src, err := os.ReadFile("racer_policy.fari")
	if err != nil {
		t.Fatalf("read racer_policy.fari: %v", err)
	}
	gen, err := os.ReadFile("racer_policy_gen.go")
	if err != nil {
		t.Fatalf("read racer_policy_gen.go: %v", err)
	}
	if err := faribuild.CheckGenerated("swarm", src, gen); err != nil {
		t.Fatalf("CheckGenerated(racer_policy): %v", err)
	}

	def := DefaultRacerPolicyConfig()
	if def.Mode != RacerModeOnStall || def.Width != 2 || def.OptInWidth != 3 ||
		def.MaxRaceWidth != 3 || !def.DistinctPools || !def.FirstVerifiedWins {
		t.Fatalf("unexpected defaults: %+v", def)
	}

	// Off mode disables races cleanly.
	offCfg := def
	offCfg.Mode = RacerModeOff
	decOff, err := EvaluateRacerPolicy(offCfg, RacerEvalRequest{HealthyPools: 3, MaxPoolHeadroomPct: 80, Stalled: true})
	if err != nil || decOff.Allowed || decOff.ShouldSpawnRace || decOff.InitialWidth != 0 {
		t.Fatalf("unexpected off decision: dec=%+v err=%v", decOff, err)
	}

	// on_stall defaults to width=1 before any trigger.
	waitDec, err := EvaluateRacerPolicy(def, RacerEvalRequest{HealthyPools: 3, MaxPoolHeadroomPct: 90})
	if err != nil || waitDec.Allowed || waitDec.ShouldSpawnRace || waitDec.InitialWidth != 1 || waitDec.TargetWidth != 1 {
		t.Fatalf("expected on_stall to remain width=1 without trigger, got dec=%+v err=%v", waitDec, err)
	}

	// on_stall activates width=2 on stall, 429 without fast resume, or gen>=2 blocking dissent.
	for _, tc := range []struct {
		name string
		req  RacerEvalRequest
	}{
		{name: "stall", req: RacerEvalRequest{HealthyPools: 2, MaxPoolHeadroomPct: 60, Stalled: true}},
		{name: "rate_limited_no_resume", req: RacerEvalRequest{HealthyPools: 2, MaxPoolHeadroomPct: 60, RateLimitedNoResume: true}},
		{name: "gen_ge2_dissent", req: RacerEvalRequest{HealthyPools: 3, MaxPoolHeadroomPct: 60, GenGe2BlockingDissent: true}},
	} {
		dec, err := EvaluateRacerPolicy(def, tc.req)
		if err != nil || !dec.Allowed || !dec.ShouldSpawnRace || dec.TargetWidth != 2 || dec.BackupCount != 1 {
			t.Fatalf("%s: expected width=2 race launch, got dec=%+v err=%v", tc.name, dec, err)
		}
	}

	// race mode supports opt-in width 2..3 immediately.
	raceCfg := def
	raceCfg.Mode = RacerModeRace
	decRace3, err := EvaluateRacerPolicy(raceCfg, RacerEvalRequest{HealthyPools: 3, MaxPoolHeadroomPct: 80})
	if err != nil || !decRace3.Allowed || !decRace3.ShouldSpawnRace || decRace3.TargetWidth != 3 || decRace3.InitialWidth != 3 {
		t.Fatalf("expected race width=3, got dec=%+v err=%v", decRace3, err)
	}
	raceCfg.OptInWidth = 2
	decRace2, err := EvaluateRacerPolicy(raceCfg, RacerEvalRequest{HealthyPools: 3, MaxPoolHeadroomPct: 80})
	if err != nil || !decRace2.Allowed || decRace2.TargetWidth != 2 {
		t.Fatalf("expected race width=2, got dec=%+v err=%v", decRace2, err)
	}

	// Safety and cost guards: max_race_width<=3, max_concurrent_races, min_pool_headroom_pct,
	// distinct_pools=true, first_verified_wins=true.
	badMaxWidth := def
	badMaxWidth.MaxRaceWidth = 4
	if _, err := EvaluateRacerPolicy(badMaxWidth, RacerEvalRequest{HealthyPools: 4, MaxPoolHeadroomPct: 90, Stalled: true}); err == nil {
		t.Fatal("expected max_race_width=4 to fail validation")
	}

	badDistinct := def
	badDistinct.DistinctPools = false
	if _, err := EvaluateRacerPolicy(badDistinct, RacerEvalRequest{HealthyPools: 3, MaxPoolHeadroomPct: 90, Stalled: true}); err == nil {
		t.Fatal("expected distinct_pools=false to fail validation")
	}

	badFVW := def
	badFVW.FirstVerifiedWins = false
	if _, err := EvaluateRacerPolicy(badFVW, RacerEvalRequest{HealthyPools: 3, MaxPoolHeadroomPct: 90, Stalled: true}); err == nil {
		t.Fatal("expected first_verified_wins=false to fail validation")
	}

	concCap, err := EvaluateRacerPolicy(def, RacerEvalRequest{
		ActiveRaces:        def.MaxConcurrentRaces,
		HealthyPools:       3,
		MaxPoolHeadroomPct: 80,
		Stalled:            true,
	})
	if err != nil || concCap.Allowed || concCap.ShouldSpawnRace {
		t.Fatalf("expected max_concurrent_races guard denial, got dec=%+v err=%v", concCap, err)
	}

	lowHeadroom, err := EvaluateRacerPolicy(def, RacerEvalRequest{
		HealthyPools:       3,
		MaxPoolHeadroomPct: def.MinPoolHeadroomPct - 1,
		Stalled:            true,
	})
	if err != nil || lowHeadroom.Allowed || lowHeadroom.ShouldSpawnRace {
		t.Fatalf("expected min_pool_headroom_pct guard denial, got dec=%+v err=%v", lowHeadroom, err)
	}
}

func TestRacerPoolSelector_DistinctHealthyPoolsAndTelemetryWeighting(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	bc := newBucketCtrlAt(now, []lsclient.ModelInfo{
		{ModelEnum: "MODEL_A", Label: "Model A", BucketID: "pool-a", QuotaKnown: true, QuotaPct: 85},
		{ModelEnum: "MODEL_B", Label: "Model B", BucketID: "pool-b", QuotaKnown: true, QuotaPct: 80},
		{ModelEnum: "MODEL_C", Label: "Model C", BucketID: "pool-c", QuotaKnown: true, QuotaPct: 18}, // below 25% min headroom
		{ModelEnum: "MODEL_D", Label: "Model D", BucketID: "pool-d", QuotaKnown: true, QuotaPct: 75},
	})
	// Simulate higher recent burn on pool-a via BucketQuotaController + advance clock.
	bc.SetClockForTests(func() time.Time { return now.Add(30 * time.Minute) })
	bc.UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: "MODEL_A", Label: "Model A", BucketID: "pool-a", QuotaKnown: true, QuotaPct: 55}, // burned 30pp in 30m -> 60%/hr burn
		{ModelEnum: "MODEL_B", Label: "Model B", BucketID: "pool-b", QuotaKnown: true, QuotaPct: 80}, // steady 0%/hr burn
		{ModelEnum: "MODEL_C", Label: "Model C", BucketID: "pool-c", QuotaKnown: true, QuotaPct: 18},
		{ModelEnum: "MODEL_D", Label: "Model D", BucketID: "pool-d", QuotaKnown: true, QuotaPct: 75},
	})

	pct70 := 70.0
	drawdownHigh := 12.0
	rep := &QuotaReport{
		Pools: []QuotaPool{
			{BucketID: "pool-e", RemainingPct: &pct70, Models: []QuotaModel{{ID: "MODEL_E"}}},
			{BucketID: " POOL-B ", RemainingPct: &pct70, DrawdownPP: &drawdownHigh}, // alias of pool-b; must deduplicate
			{BucketID: "pool-disabled", RemainingPct: &pct70, Models: []QuotaModel{{ID: "MODEL_X", Disabled: true}}},
		},
	}

	cfg := DefaultRacerPolicyConfig()
	cfg.Mode = RacerModeRace
	cfg.OptInWidth = 3

	plan, err := SelectRacerPools(cfg, RacerPoolSelectRequest{
		Width:   3,
		Report:  rep,
		Buckets: bc,
		Now:     now.Add(30 * time.Minute),
	})
	if err != nil {
		t.Fatalf("SelectRacerPools: %v", err)
	}
	if len(plan.Assignments) != 3 {
		t.Fatalf("expected 3 assignments, got %d (%+v)", len(plan.Assignments), plan.Assignments)
	}
	seen := make(map[string]bool)
	for _, a := range plan.Assignments {
		k := normalizePoolBucketKey(a.BucketID)
		if seen[k] {
			t.Fatalf("duplicate pool assigned: %+v", plan.Assignments)
		}
		seen[k] = true
		if k == "pool-c" || k == "pool-disabled" {
			t.Fatalf("unhealthy pool %q was selected", k)
		}
	}
	if plan.Rejected["pool-c"] != "below_min_pool_headroom_pct" {
		t.Fatalf("expected pool-c rejected for min headroom, got %v", plan.Rejected)
	}
	if plan.Rejected["pool-disabled"] != "disabled" {
		t.Fatalf("expected pool-disabled rejected, got %v", plan.Rejected)
	}
	// pool-d (75%, steady) and pool-e (70%, steady) should outrank fast-burning pool-a (55% with 60%/hr burn penalty) and pool-b (drawdown).
	if plan.Assignments[0].BucketID != "pool-d" {
		t.Fatalf("expected highest telemetry-weighted score pool-d first, got %s (all: %+v)", plan.Assignments[0].BucketID, plan.Assignments)
	}
}

func TestRacerPoolSelector_SingleRacer429SwapAndShrink(t *testing.T) {
	cfg := DefaultRacerPolicyConfig()
	cfg.Mode = RacerModeRace
	cfg.OptInWidth = 3

	bc := newBucketCtrlAt(time.Now(), nil)
	plan, err := SelectRacerPools(cfg, RacerPoolSelectRequest{
		Width: 3,
		Candidates: []RacerPoolCandidate{
			{BucketID: "pool-a", Family: "google", ModelID: "m-a", QuotaKnown: true, RemainingPct: 90},
			{BucketID: "pool-b", Family: "openai", ModelID: "m-b", QuotaKnown: true, RemainingPct: 85},
			{BucketID: "pool-c", Family: "anthropic", ModelID: "m-c", QuotaKnown: true, RemainingPct: 80},
			{BucketID: "pool-d", Family: "xai", ModelID: "m-d", QuotaKnown: true, RemainingPct: 70},
		},
	})
	if err != nil {
		t.Fatalf("SelectRacerPools: %v", err)
	}
	if len(plan.Assignments) != 3 || len(plan.ReserveHealthy) != 1 {
		t.Fatalf("unexpected initial plan: assignments=%d reserve=%d", len(plan.Assignments), len(plan.ReserveHealthy))
	}

	// Only racer 1 hits 429 -> swap ONLY racer 1 to pool-d; racers 0 and 2 stay intact.
	out1, err := plan.SwapPoolOn429(1, bc)
	if err != nil {
		t.Fatalf("SwapPoolOn429 #1: %v", err)
	}
	if out1.Action != "swap_pool" || out1.SwappedPool == nil || out1.SwappedPool.BucketID != "pool-d" || out1.RemainingWidth != 3 {
		t.Fatalf("unexpected swap outcome #1: %+v", out1)
	}
	if plan.Assignments[0].BucketID != "pool-a" || plan.Assignments[1].BucketID != "pool-d" || plan.Assignments[2].BucketID != "pool-c" {
		t.Fatalf("sibling pools were disturbed on single-racer 429: %+v", plan.Assignments)
	}
	if bc.Recent429Count("pool-b") != 1 {
		t.Fatalf("expected pool-b 429 count recorded, got %d", bc.Recent429Count("pool-b"))
	}

	// Another racer hits 429 with NO unused healthy pools remaining -> continue with width-1.
	out2, err := plan.SwapPoolOn429(0, bc)
	if err != nil {
		t.Fatalf("SwapPoolOn429 #2: %v", err)
	}
	if out2.Action != "drop_racer" || out2.RemainingWidth != 2 || len(plan.Assignments) != 2 {
		t.Fatalf("expected width-1 continuation, got outcome=%+v assignments=%+v", out2, plan.Assignments)
	}
	if plan.Assignments[0].BucketID != "pool-d" || plan.Assignments[1].BucketID != "pool-c" {
		t.Fatalf("unexpected remaining pools after width-1 shrink: %+v", plan.Assignments)
	}

	// Drop again from 2 -> 1, then final 429 at width=1 must deny.
	out3, err := plan.SwapPoolOn429(0, bc)
	if err != nil || out3.Action != "drop_racer" || out3.RemainingWidth != 1 {
		t.Fatalf("expected shrink to width 1, got out=%+v err=%v", out3, err)
	}
	out4, err := plan.SwapPoolOn429(0, bc)
	if err != nil || out4.Action != "deny" || out4.RemainingWidth != 0 {
		t.Fatalf("expected deny on final width-1 429, got out=%+v err=%v", out4, err)
	}
}

func TestRacerOnStallHook_TurnLoopIntegration(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord", "Racer OnStall Swarm", "Verify exported on_stall trigger hooks", func(r *InitSwarmRequest) {
		r.AutoSettle = true
	})
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "")
	f.task("t_primary", "Primary compute task", func(r *CreateTaskRequest) {
		r.ReadOnly = true
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_primary", w1.Name)

	// Gen 1 attempted + blocking dissent moves task to gen 2!
	f.report(w1.Name, "t_primary", "initial partial work", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkAttempted
	})
	f.review(v1.Name, "t_primary", true, "needs complete fix")

	// Before gen>=2 blocking dissent or stall/429, ShouldTriggerOnStallRacer stays false.
	noTrig, err := ShouldTriggerOnStallRacer(DefaultRacerPolicyConfig(), OnStallTriggerInput{
		SwarmID:            f.id,
		TaskName:           "t_primary",
		Generation:         1,
		HealthyPools:       3,
		MaxPoolHeadroomPct: 90,
	})
	if err != nil || noTrig.ShouldTrigger {
		t.Fatalf("expected no trigger on clean gen 1, got trig=%+v err=%v", noTrig, err)
	}

	// Report gen 2 and get blocking dissent on gen>=2, then trigger via ReportStallForRacer.
	f.report(w1.Name, "t_primary", "second incomplete attempt", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkCompleted
	})
	// Temporarily turn AutoSettle=false? No, review with dissent while AutoRework bumps to gen 3 or detect stall directly:
	f.review(v1.Name, "t_primary", true, "still failing verification on gen 2")

	cands := []RacerPoolCandidate{
		{BucketID: "pool-1", Family: "google", ModelID: "m1", QuotaKnown: true, RemainingPct: 95},
		{BucketID: "pool-2", Family: "openai", ModelID: "m2", QuotaKnown: true, RemainingPct: 88},
		{BucketID: "pool-3", Family: "anthropic", ModelID: "m3", QuotaKnown: true, RemainingPct: 82},
	}

	// Also verify Manager hook ReportStallForRacer with StalledNoProgress=true spawns 1 backup in same SpeculativeGroup.
	res, err := ReportStallForRacer(h.ctx, h.mgr, RacerStallReportRequest{
		SwarmID:           f.id,
		CallerConvID:      f.coordConv,
		TaskName:          "t_primary",
		StalledNoProgress: true,
		Candidates:        cands,
		ExcludePools:      []string{"pool-1"},
		SpawnBackups:      true,
	})
	if err != nil {
		t.Fatalf("ReportStallForRacer: %v", err)
	}
	if !res.Triggered || res.TriggerReason != "stall" || len(res.Backups) != 1 || len(res.CreatedTasks) != 1 {
		t.Fatalf("unexpected stall trigger result: %+v", res)
	}
	if res.Backups[0].Assignment.BucketID == "pool-1" {
		t.Fatalf("backup reused excluded primary pool: %+v", res.Backups[0])
	}
	snap := f.state()
	prim := snap.Tasks["t_primary"]
	bak := snap.Tasks[res.CreatedTasks[0].Name]
	if prim.SpeculativeGroup == "" || bak.SpeculativeGroup != prim.SpeculativeGroup || bak.SpeculativeAttemptID != "attempt-2" {
		t.Fatalf("unexpected speculative group wiring: prim=%+v bak=%+v", prim, bak)
	}

	// Verify explicit gen>=2 blocking dissent predicate as used by p4 turnloop_actions.go.
	trigDissent, err := ShouldTriggerOnStallRacer(DefaultRacerPolicyConfig(), OnStallTriggerInput{
		SwarmID:            f.id,
		TaskName:           "t_primary",
		Generation:         2,
		HasBlockingDissent: true,
		HealthyPools:       3,
		MaxPoolHeadroomPct: 85,
	})
	if err != nil || !trigDissent.ShouldTrigger || trigDissent.TriggerReason != "gen_ge2_blocking_dissent" || trigDissent.Decision.BackupCount != 1 {
		t.Fatalf("expected gen>=2 blocking dissent trigger, got %+v err=%v", trigDissent, err)
	}
}

func TestSpeculativeFirstVerifiedWins_KeepBackupsOnReportAndCancelOnWitnessApprove(t *testing.T) {
	t.Run("explicit_resolve_keeps_siblings_alive_until_witness_approve", func(t *testing.T) {
		h := newTestHarness(t)
		f := h.initSwarm("conv-coord", "Speculative First Verified Wins", "Verify backups stay alive on report and cancel on witness approve", func(r *InitSwarmRequest) {
			r.AutoSettle = false
		})
		w1 := f.spawn("w1", RoleWorker, "")
		w2 := f.spawn("w2", RoleWorker, "")
		w3 := f.spawn("w3", RoleWorker, "")
		v1 := f.spawn("v1", RoleVerifier, "")

		const grp = "race-grp-1"
		f.tasks(
			CreateTaskRequest{Name: "race_a", Purpose: "Attempt 1", ReadOnly: true, Witnesses: []string{v1.Name}},
			CreateTaskRequest{Name: "race_b", Purpose: "Attempt 2", ReadOnly: true, Witnesses: []string{v1.Name}},
			CreateTaskRequest{Name: "race_c", Purpose: "Attempt 3", ReadOnly: true, Witnesses: []string{v1.Name}},
		)
		// Bind all three attempts into the same SpeculativeGroup upfront (matching ReportStallForRacer / race spawn).
		lsLive, err := h.mgr.getLive(f.id)
		if err != nil {
			t.Fatalf("getLive: %v", err)
		}
		if err := h.mgr.lockHydrated(lsLive); err != nil {
			t.Fatalf("lockHydrated: %v", err)
		}
		tasksMap := lsLive.aggregate.Tasks()
		for i, tn := range []string{"race_a", "race_b", "race_c"} {
			tasksMap[tn].SpeculativeGroup = grp
			tasksMap[tn].SpeculativeAttemptID = fmt.Sprintf("att-%d", i+1)
		}
		lsLive.aggregate.RestoreTasks(tasksMap, lsLive.aggregate.TaskOrder())
		lsLive.mu.Unlock()

		f.claim("race_a", w1.Name)
		f.claim("race_b", w2.Name)
		f.claim("race_c", w3.Name)

		// Racer A submits raw report (even attempting SpeculativeWinner: true):
		// 1) Sibling racers B and C MUST remain alive!
		// 2) SpeculativeWinner MUST NOT be set before witness APPROVE!
		repA := f.report(w1.Name, "race_a", "candidate output A", func(r *ReportWorkRequest) {
			r.SpeculativeGroup = grp
			r.SpeculativeAttemptID = "att-a"
			r.SpeculativeWinner = true
		})
		if repA.SpeculativeWinner {
			t.Fatal("raw report must NOT self-mark SpeculativeWinner=true when siblings exist pending witness review")
		}
		snapAfterReport := f.state()
		if snapAfterReport.Tasks["race_b"].Status != TaskStatusActive || snapAfterReport.Tasks["race_c"].Status != TaskStatusActive {
			t.Fatalf("expected siblings alive during review, got b=%s c=%s", snapAfterReport.Tasks["race_b"].Status, snapAfterReport.Tasks["race_c"].Status)
		}

		// Racer B also reports while Racer A is under review (both coexist cleanly).
		_ = f.report(w2.Name, "race_b", "candidate output B", func(r *ReportWorkRequest) {
			r.SpeculativeGroup = grp
			r.SpeculativeAttemptID = "att-b"
		})

		// Witness DISSENTS on A -> B MUST still be alive!
		f.review(v1.Name, "race_a", true, "bug in attempt A")
		if f.state().Tasks["race_b"].Status != TaskStatusReported || f.state().Tasks["race_c"].Status != TaskStatusActive {
			t.Fatalf("expected siblings alive after A dissent, got b=%s c=%s", f.state().Tasks["race_b"].Status, f.state().Tasks["race_c"].Status)
		}

		// Witness APPROVES B -> settlement marks SpeculativeWinner=true and cancels A and C!
		f.review(v1.Name, "race_b", false, "attempt B verified clean")
		settledB, actions, err := h.mgr.ResolveTaskWithCleanup(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "race_b",
			Outcome:      "accept",
			Reason:       "verified winner",
		})
		if err != nil {
			t.Fatalf("ResolveTaskWithCleanup(race_b): %v", err)
		}
		if settledB.Status != TaskStatusAccepted || !settledB.SpeculativeWinner {
			t.Fatalf("expected settled winner with SpeculativeWinner=true, got %+v", settledB)
		}
		finalSnap := f.state()
		if !finalSnap.Tasks["race_b"].SpeculativeWinner {
			t.Fatal("persisted TaskRecord missing SpeculativeWinner=true")
		}
		if finalSnap.Tasks["race_a"].Status != TaskStatusCancelled || finalSnap.Tasks["race_c"].Status != TaskStatusCancelled {
			t.Fatalf("expected losing attempts cancelled on witness approve settlement, got a=%s c=%s",
				finalSnap.Tasks["race_a"].Status, finalSnap.Tasks["race_c"].Status)
		}
		var cancelledNames []string
		for _, act := range actions {
			if act.Kind == "cancel_task" {
				cancelledNames = append(cancelledNames, act.LoserTask)
			}
		}
		slices.Sort(cancelledNames)
		if !slices.Equal(cancelledNames, []string{"race_a", "race_c"}) {
			t.Fatalf("expected cleanup actions for [race_a race_c], got %+v", actions)
		}

		// Late ReportWork from cancelled loser C must fail cleanly.
		if _, err := h.mgr.ReportWork(ReportWorkRequest{
			SwarmID:              f.id,
			CallerConvID:         w3.ConversationID,
			TaskName:             "race_c",
			Content:              "too late",
			SpeculativeGroup:     grp,
			SpeculativeAttemptID: "att-c",
		}); err == nil {
			t.Fatal("expected cancelled loser ReportWork to fail")
		}
	})

	t.Run("autosettle_witness_approve_cancels_reported_and_active_losers", func(t *testing.T) {
		h := newTestHarness(t)
		f := h.initSwarm("conv-coord", "AutoSettle Speculative Race", "Verify AutoSettle cancels losing attempts only on witness approve", func(r *InitSwarmRequest) {
			r.AutoSettle = true
		})
		w1 := f.spawn("w1", RoleWorker, "")
		w2 := f.spawn("w2", RoleWorker, "")
		v1 := f.spawn("v1", RoleVerifier, "")

		const grp = "auto-race-grp"
		f.tasks(
			CreateTaskRequest{Name: "fast_reported", Purpose: "Fast attempt", ReadOnly: true, Witnesses: []string{v1.Name}},
			CreateTaskRequest{Name: "backup_reported", Purpose: "Backup attempt", ReadOnly: true, Witnesses: []string{v1.Name}},
		)
		f.claim("fast_reported", w1.Name)
		f.claim("backup_reported", w2.Name)

		_ = f.report(w1.Name, "fast_reported", "first result", func(r *ReportWorkRequest) {
			r.SpeculativeGroup = grp
			r.SpeculativeAttemptID = "att-1"
		})
		_ = f.report(w2.Name, "backup_reported", "second result", func(r *ReportWorkRequest) {
			r.SpeculativeGroup = grp
			r.SpeculativeAttemptID = "att-2"
		})
		// Still no winner before witness review!
		midSnap := f.state()
		if midSnap.Tasks["fast_reported"].SpeculativeWinner || midSnap.Tasks["backup_reported"].Status != TaskStatusReported {
			t.Fatalf("expected backups alive & uncancelled prior to witness approve: %+v", midSnap.Tasks)
		}

		// Witness APPROVE under AutoSettle=true accepts fast_reported, sets SpeculativeWinner=true,
		// and immediately cancels backup_reported!
		approved := f.review(v1.Name, "fast_reported", false, "approved")
		if approved.Status != TaskStatusAccepted || !approved.SpeculativeWinner {
			t.Fatalf("expected AutoSettle accept + SpeculativeWinner=true, got %+v", approved)
		}
		afterSnap := f.state()
		if !afterSnap.Tasks["fast_reported"].SpeculativeWinner {
			t.Fatal("expected persisted SpeculativeWinner=true after AutoSettle witness approve")
		}
		if afterSnap.Tasks["backup_reported"].Status != TaskStatusCancelled {
			t.Fatalf("expected backup_reported cancelled after winner approval, got %s", afterSnap.Tasks["backup_reported"].Status)
		}
	})

	t.Run("batch_resolve_enforces_single_verified_winner", func(t *testing.T) {
		h := newTestHarness(t)
		f := h.initSwarm("conv-coord", "Batch Speculative Resolve", "Enforce single winner in ResolveTasksBatch", func(r *InitSwarmRequest) {
			r.AutoSettle = false
		})
		w1 := f.spawn("w1", RoleWorker, "")
		w2 := f.spawn("w2", RoleWorker, "")
		v1 := f.spawn("v1", RoleVerifier, "")

		const grp = "batch-grp"
		f.tasks(
			CreateTaskRequest{Name: "b_a", Purpose: "A", ReadOnly: true, Witnesses: []string{v1.Name}},
			CreateTaskRequest{Name: "b_b", Purpose: "B", ReadOnly: true, Witnesses: []string{v1.Name}},
		)
		f.claim("b_a", w1.Name)
		f.claim("b_b", w2.Name)
		_ = f.report(w1.Name, "b_a", "res a", func(r *ReportWorkRequest) { r.SpeculativeGroup = grp; r.SpeculativeAttemptID = "a1" })
		_ = f.report(w2.Name, "b_b", "res b", func(r *ReportWorkRequest) { r.SpeculativeGroup = grp; r.SpeculativeAttemptID = "a2" })
		f.review(v1.Name, "b_a", false, "ok a")
		f.review(v1.Name, "b_b", false, "ok b")

		batchRes, err := h.mgr.ResolveTasksBatch(ResolveTasksBatchRequest{
			SwarmID:           f.id,
			CallerConvID:      f.coordConv,
			AcceptAllReviewed: true,
			Reason:            "settle reviewed tasks",
		})
		if err != nil {
			t.Fatalf("ResolveTasksBatch: %v", err)
		}
		if len(batchRes.Resolved) != 1 || batchRes.Resolved[0].Name != "b_a" || !batchRes.Resolved[0].SpeculativeWinner {
			t.Fatalf("expected exactly one verified winner b_a, got resolved=%+v errors=%v", batchRes.Resolved, batchRes.Errors)
		}
		if len(batchRes.SpeculativeCancellations) == 0 || batchRes.SpeculativeCancellations[0].LoserTask != "b_b" {
			t.Fatalf("expected cancellation action for b_b, got %+v", batchRes.SpeculativeCancellations)
		}
		if f.state().Tasks["b_b"].Status != TaskStatusCancelled {
			t.Fatalf("expected b_b cancelled, got %s", f.state().Tasks["b_b"].Status)
		}
	})
}

func TestSpeculativeHedgePolicy_NoInternalLeaks(t *testing.T) {
	// Ensure public-repo hygiene on all Phase 6 source/generated files.
	forbidden := []string{
		"/" + "Users/",
		"/" + "home/",
		"/usr/local/" + "google",
	}
	for _, path := range []string{"racer_policy.fari", "racer_policy_gen.go", "racer.go", "racer_test.go", "fari_hedge.go", "task_report.go", "task_settlement.go"} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		lower := strings.ToLower(string(data))
		for _, tok := range forbidden {
			if strings.Contains(string(data), tok) || strings.Contains(lower, strings.ToLower(tok)) {
				t.Fatalf("%s contains forbidden string %q", path, tok)
			}
		}
	}
}
