package contextelastic

import (
	"math"
	"slices"
	"testing"
	"time"
)

func jointTestPricing() *PriceSchedule {
	return &PriceSchedule{
		PriceRevision: "price_joint_v1",
		Models: map[string]ModelPricing{
			"model-pro": {
				Model:              "model-pro",
				Metering:           MeteringToken,
				UncachedInputPer1M: 10.0,
				CacheReadPer1M:     1.0,
				CacheWritePer1M:    12.5,
				OutputPer1M:        30.0,
			},
			"model-flash": {
				Model:              "model-flash",
				Metering:           MeteringToken,
				UncachedInputPer1M: 1.0,
				CacheReadPer1M:     0.1,
				CacheWritePer1M:    1.25,
				OutputPer1M:        4.0,
			},
			"model-call": {
				Model:          "model-call",
				Metering:       MeteringCall,
				PerCallUnitUSD: 0.05,
			},
		},
	}
}

func jointTestSnapshot(mode Mode, armID ArmID, t time.Time) ContextSnapshot {
	arm, _ := ArmMaskFor(armID)
	return ContextSnapshot{
		SchemaVersion:        SchemaVersion,
		VocabularyVersion:    VocabularyVersion,
		VocabularyDigest:     VocabularyDigest(),
		SnapshotID:           "snap_joint_1",
		TriggerPoint:         TriggerPostTurn,
		EventID:              "ev_joint_1",
		StreamSeq:            1,
		SessionIncarnation:   "sess_j1",
		ScopeID:              "scope_j1",
		TaskID:               "task_j1",
		TaskGeneration:       1,
		LogicalTurn:          4,
		ToolRound:            1,
		NodePhase:            "execute",
		PlanHead:             "plan_j1",
		AuthorityEpoch:       1,
		PolicyRevision:       "pol_j1",
		ModelRevision:        "model-pro",
		PriceRevision:        "price_joint_v1",
		CapabilityRevision:   1,
		WorkingSetRevision:   4,
		BudgetRevision:       1,
		Mode:                 mode,
		Arm:                  arm,
		Metering:             MeteringToken,
		HostSurface:          HostDirectBuilder,
		Role:                 "worker",
		ObservedCoveragePct:  100,
		ActiveBlockCount:     3,
		ActiveTokensEstimate: 50000,
		HardWindowTokens:     128000,
		ElasticTargetTokens:  64000,
		ObservedAt:           t,
		TrustedSource:        true,
	}
}

func fullJointCapabilities() HostCapabilities {
	c := NewHostCapabilities(HostDirectBuilder, "worker")
	c.ObserveTurn = true
	c.ObserveUsage = true
	c.AdmitOwned = true
	c.ProjectMessages = true
	c.RestoreRef = true
	c.NativeCompact = true
	c.FreshSession = true
	c.AtomicRebind = true
	c.VerifyEffect = true
	return c
}

func TestJointSolverWarmColdUnknownCacheAndRewriteOnce(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	solver := NewJointSolver()
	ps := jointTestPricing()
	caps := fullJointCapabilities()

	// Serialized blocks:
	// [0] L0 pin (10,000 tok) - unchanged
	// [1] L2 stale block (20,000 tok) - targeted by project (first differing!)
	// [2] L1 tail block (20,000 tok) - unchanged, sits AFTER differing block -> rewritten ONCE!
	blocks := []SerializedBlock{
		{BlockID: "blk_pin", Tokens: 10000, Tier: TierL0, Pinned: true},
		{BlockID: "blk_stale", Tokens: 20000, Tier: TierL2},
		{BlockID: "blk_tail", Tokens: 20000, Tier: TierL1},
	}

	projOpt := JointOption{
		CandidateID:           "cand_project",
		Action:                ActionProject,
		TokensRemoved:         20000,
		SharedPrefixPreserved: 10000,
		BlockOps: []BlockOp{{
			Op:              BlockOpProject,
			BlockID:         "blk_stale",
			FromTier:        TierL2,
			SourceVersion:   1,
			BeforeTokens:    20000,
			AfterTokens:     0,
			PreservesGroup:  true,
			RestoreHandleID: "hdl_stale",
		}},
		Confidence: 0.95,
	}

	// 1. Warm cache, long remaining calls (Min=20): 1st call pays cache write on 20,480 suffix once,
	//    follow-up calls save $0.02/call -> avoided/rewrite > 1.1x -> WIN!
	resWarm, err := solver.Solve(JointSolveRequest{
		Snapshot:               jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:           caps,
		Pricing:                ps,
		CurrentModel:           "model-pro",
		CurrentEffort:          "high",
		CurrentContextTokens:   50000,
		ExpectedOutputTokens:   400,
		Metering:               MeteringToken,
		CacheState:             CacheContinuityWarm,
		CacheGranularityTokens: 1024,
		SerializedBlocks:       blocks,
		RemainingCalls:         Int64Range{Min: 20, Max: 24},
		CoverageComplete:       true,
		RestoreAvailable:       true,
		Options:                []JointOption{projOpt},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resWarm.Decision.SelectedCandidate.Action != ActionProject {
		t.Fatalf("warm long-tail projection should win: got %s (%v)", resWarm.Decision.SelectedCandidate.Action, resWarm.ReasonCodes)
	}
	// Shared cache rewrite counted ONCE at first differing block (20,000 aligned up to 1024 = 20,480).
	if resWarm.Selected.FirstCallRewriteTokens != 20480 {
		t.Fatalf("expected rewrite counted once (20480), got %d", resWarm.Selected.FirstCallRewriteTokens)
	}

	// 1b. Tight 1.1x break-even boundary: Min=13 (~1.096x <= 1.10) holds Keep; Min=15 (~1.25x > 1.10) wins!
	resEdgeLoss, err := solver.Solve(JointSolveRequest{
		Snapshot:               jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:           caps,
		Pricing:                ps,
		CurrentModel:           "model-pro",
		CurrentContextTokens:   50000,
		ExpectedOutputTokens:   400,
		Metering:               MeteringToken,
		CacheState:             CacheContinuityWarm,
		CacheGranularityTokens: 1024,
		SerializedBlocks:       blocks,
		RemainingCalls:         Int64Range{Min: 13, Max: 13},
		CoverageComplete:       true,
		RestoreAvailable:       true,
		Options:                []JointOption{projOpt},
	})
	if err != nil || resEdgeLoss.Decision.SelectedCandidate.Action != ActionKeep {
		t.Fatalf("1.096x must be rejected by 1.1x break-even guard: got %s err=%v", resEdgeLoss.Decision.SelectedCandidate.Action, err)
	}
	resEdgeWin, err := solver.Solve(JointSolveRequest{
		Snapshot:               jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:           caps,
		Pricing:                ps,
		CurrentModel:           "model-pro",
		CurrentContextTokens:   50000,
		ExpectedOutputTokens:   400,
		Metering:               MeteringToken,
		CacheState:             CacheContinuityWarm,
		CacheGranularityTokens: 1024,
		SerializedBlocks:       blocks,
		RemainingCalls:         Int64Range{Min: 15, Max: 15},
		CoverageComplete:       true,
		RestoreAvailable:       true,
		Options:                []JointOption{projOpt},
	})
	if err != nil || resEdgeWin.Decision.SelectedCandidate.Action != ActionProject {
		t.Fatalf("1.25x should clear 1.1x break-even guard: got %s err=%v", resEdgeWin.Decision.SelectedCandidate.Action, err)
	}

	// 2. Warm short tail (Min=1) with cache write penalty > savings -> must KEEP (1.1x guard)!
	resShort, err := solver.Solve(JointSolveRequest{
		Snapshot:               jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:           caps,
		Pricing:                ps,
		CurrentModel:           "model-pro",
		CurrentContextTokens:   50000,
		ExpectedOutputTokens:   400,
		Metering:               MeteringToken,
		CacheState:             CacheContinuityWarm,
		SerializedBlocks:       blocks,
		RemainingCalls:         Int64Range{Min: 1, Max: 2},
		CoverageComplete:       true,
		RestoreAvailable:       true,
		Options:                []JointOption{projOpt},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resShort.Decision.SelectedCandidate.Action != ActionKeep {
		t.Fatalf("warm short tail must keep under 1.1x guard, got %s", resShort.Decision.SelectedCandidate.Action)
	}

	// 3. Cold cache (even Min=1): reducing 20k uncached saves $0.20 on first call -> projection wins!
	resCold, err := solver.Solve(JointSolveRequest{
		Snapshot:             jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:         caps,
		Pricing:              ps,
		CurrentModel:         "model-pro",
		CurrentContextTokens: 50000,
		ExpectedOutputTokens: 400,
		Metering:             MeteringToken,
		CacheState:           CacheContinuityCold,
		SerializedBlocks:     blocks,
		RemainingCalls:       Int64Range{Min: 1, Max: 1},
		CoverageComplete:     true,
		RestoreAvailable:     true,
		Options:              []JointOption{projOpt},
	})
	if err != nil || resCold.Decision.SelectedCandidate.Action != ActionProject {
		t.Fatalf("cold cache projection should win: got %s err=%v", resCold.Decision.SelectedCandidate.Action, err)
	}

	// 4. Unknown cache continuity -> holds (Keep) with ReasonUnknownCostOrCache!
	resUnk, err := solver.Solve(JointSolveRequest{
		Snapshot:             jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:         caps,
		Pricing:              ps,
		CurrentModel:         "model-pro",
		CurrentContextTokens: 50000,
		Metering:             MeteringToken,
		CacheState:           CacheContinuityUnknown,
		RemainingCalls:       Int64Range{Min: 6, Max: 6},
		CoverageComplete:     true,
		RestoreAvailable:     true,
		Options:              []JointOption{projOpt},
	})
	if err != nil || resUnk.Decision.SelectedCandidate.Action != ActionKeep || !slices.Contains(resUnk.ReasonCodes, ReasonUnknownCostOrCache) {
		t.Fatalf("unknown cache must keep with ReasonUnknownCostOrCache: %+v err=%v", resUnk.ReasonCodes, err)
	}
}

func TestJointSolverSwitchAloneAndBreakEvenAndTie(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	solver := NewJointSolver()
	ps := jointTestPricing()
	caps := fullJointCapabilities()

	// Joint transition (switch to cheaper model-flash + expensive summary compact) vs switch_alone:
	// On model-flash ($0.10/M cache read), paying a costly summary call ($0.05) + retrieval makes
	// JointTransition MORE expensive than switch_alone! It must NOT beat switch_alone!
	switchOnly := JointOption{
		CandidateID:  "cand_switch_only",
		Action:       ActionChangeModel,
		TargetModel:  "model-flash",
		TargetEffort: "medium",
	}
	wastefulJoint := JointOption{
		CandidateID:            "cand_joint_wasteful",
		Action:                 ActionJointTransition,
		TargetModel:            "model-flash",
		TargetEffort:           "medium",
		TokensRemoved:          10000,
		RequiresSummaryCall:    true,
		SummaryInputTokens:     40000,
		SummaryOutputTokens:    2000,
		ExpectedRetrievalCalls: 2,
		RetrievalTokensPerCall: 5000,
	}

	res, err := solver.Solve(JointSolveRequest{
		Snapshot:                   jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:               caps,
		Pricing:                    ps,
		CurrentModel:               "model-pro",
		CurrentContextTokens:       50000,
		ExpectedOutputTokens:       400,
		Metering:                   MeteringToken,
		CacheState:                 CacheContinuityWarm,
		RemainingCalls:             Int64Range{Min: 4, Max: 6},
		CoverageComplete:           true,
		RestoreAvailable:           true,
		SwitchAloneReferenceOption: &switchOnly,
		Options:                    []JointOption{switchOnly, wastefulJoint},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Decision.SelectedCandidate.Action != ActionChangeModel {
		t.Fatalf("switch_alone must beat wasteful joint transition: got %s", res.Decision.SelectedCandidate.Action)
	}

	// Verify exact 1.1x break-even rejection and tie -> Keep.
	// Zero-savings candidate ties Keep -> Keep must win!
	zeroSave := JointOption{
		CandidateID:   "cand_zero_save",
		Action:        ActionDemote,
		TokensRemoved: 0,
	}
	resTie, err := solver.Solve(JointSolveRequest{
		Snapshot:             jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:         caps,
		Pricing:              ps,
		CurrentModel:         "model-pro",
		CurrentContextTokens: 50000,
		Metering:             MeteringToken,
		CacheState:           CacheContinuityWarm,
		RemainingCalls:       Int64Range{Min: 4, Max: 4},
		CoverageComplete:     true,
		RestoreAvailable:     true,
		Options:              []JointOption{zeroSave},
	})
	if err != nil || resTie.Decision.SelectedCandidate.Action != ActionKeep {
		t.Fatalf("tie must resolve to Keep: got %s err=%v", resTie.Decision.SelectedCandidate.Action, err)
	}
}

func TestJointSolverCallMeteredRescueCooldownAndAllArms(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	solver := NewJointSolver()
	ps := jointTestPricing()
	caps := fullJointCapabilities()

	// 1. Call-metered cohort blocks paid summary compact by default.
	snapCall := jointTestSnapshot(ModeExperiment, ArmH, t0)
	snapCall.Metering = MeteringCall
	resCall, err := solver.Solve(JointSolveRequest{
		Snapshot:             snapCall,
		Capabilities:         caps,
		Pricing:              ps,
		CurrentModel:         "model-call",
		CurrentContextTokens: 50000,
		Metering:             MeteringCall,
		CacheState:           CacheContinuityCold,
		RemainingCalls:       Int64Range{Min: 4, Max: 4},
		CoverageComplete:     true,
		RestoreAvailable:     true,
		Options: []JointOption{{
			CandidateID:         "cand_compact_paid",
			Action:              ActionCompact,
			TokensRemoved:       25000,
			RequiresSummaryCall: true,
		}},
	})
	if err != nil || resCall.Decision.SelectedCandidate.Action != ActionKeep || !slices.Contains(resCall.ReasonCodes, ReasonCallMeteredGuard) {
		t.Fatalf("call-metered route must guard against paid summary call: got %s reasons=%v err=%v",
			resCall.Decision.SelectedCandidate.Action, resCall.ReasonCodes, err)
	}

	// 2. Upward rescue bypasses cooldown, model pin, and coverage gap!
	resRescue, err := solver.Solve(JointSolveRequest{
		Snapshot:             jointTestSnapshot(ModeExperiment, ArmA, t0),
		Capabilities:         caps,
		Pricing:              ps,
		CurrentModel:         "model-flash",
		ActiveModelPinned:    true,
		CurrentContextTokens: 50000,
		Metering:             MeteringToken,
		CacheState:           CacheContinuityUnknown,
		DistressActive:       true,
		CoverageComplete:     false,
		CurrentTurn:          5,
		LastModelSwitchTurn:  4,
		ModelCooldownTurns:   5,
		RemainingCalls:       Int64Range{Min: 2, Max: 2},
		Options: []JointOption{{
			CandidateID:  "cand_escalate",
			Action:       ActionEscalate,
			TargetModel:  "model-pro",
			UpwardRescue: true,
		}},
	})
	if err != nil || resRescue.Decision.SelectedCandidate.Action != ActionEscalate {
		t.Fatalf("upward rescue must never be blocked: got %s err=%v", resRescue.Decision.SelectedCandidate.Action, err)
	}

	// 3. Anti-oscillation cooldown blocks non-rescue model switch.
	resCool, err := solver.Solve(JointSolveRequest{
		Snapshot:             jointTestSnapshot(ModeExperiment, ArmB, t0),
		Capabilities:         caps,
		Pricing:              ps,
		CurrentModel:         "model-pro",
		CurrentContextTokens: 50000,
		Metering:             MeteringToken,
		CacheState:           CacheContinuityCold,
		CoverageComplete:     true,
		RestoreAvailable:     true,
		CurrentTurn:          5,
		LastModelSwitchTurn:  4,
		ModelCooldownTurns:   3,
		RemainingCalls:       Int64Range{Min: 5, Max: 5},
		Options: []JointOption{{
			CandidateID: "cand_switch_cool",
			Action:      ActionChangeModel,
			TargetModel: "model-flash",
		}},
	})
	if err != nil || resCool.Decision.SelectedCandidate.Action != ActionKeep {
		t.Fatalf("cooldown must hold non-rescue model switch: got %s err=%v", resCool.Decision.SelectedCandidate.Action, err)
	}

	// 4. Verify all 8 ArmMasks (A..H) + ProductionRef enforce allowed actions cleanly.
	armOpts := []JointOption{
		{CandidateID: "c_admit", Action: ActionAdmit, TokensRemoved: 20000},
		{CandidateID: "c_proj", Action: ActionProject, TokensRemoved: 20000},
		{CandidateID: "c_mod", Action: ActionChangeModel, TargetModel: "model-flash"},
		{CandidateID: "c_joint", Action: ActionJointTransition, TargetModel: "model-flash", TokensRemoved: 20000},
	}
	for _, armID := range AllArmIDs() {
		snap := jointTestSnapshot(ModeExperiment, armID, t0)
		resArm, err := solver.Solve(JointSolveRequest{
			Snapshot:             snap,
			Capabilities:         caps,
			Pricing:              ps,
			CurrentModel:         "model-pro",
			CurrentContextTokens: 50000,
			ExpectedOutputTokens: 400,
			Metering:             MeteringToken,
			CacheState:           CacheContinuityCold,
			RemainingCalls:       Int64Range{Min: 5, Max: 5},
			CoverageComplete:     true,
			RestoreAvailable:     true,
			Options:              armOpts,
		})
		if err != nil {
			t.Fatalf("arm %s solve failed: %v", armID, err)
		}
		chosen := resArm.Decision.SelectedCandidate.Action
		if !snap.Arm.AllowsAction(chosen) {
			t.Fatalf("arm %s selected disallowed action %s", armID, chosen)
		}
		if armID == ArmA && chosen != ActionKeep {
			t.Fatalf("arm A fixed must choose Keep, got %s", chosen)
		}
		if armID == ArmProductionRef && chosen != ActionChangeModel && chosen != ActionKeep {
			t.Fatalf("production_ref must not emit new context actions, got %s", chosen)
		}
		if math.IsNaN(resArm.Selected.Candidate.EstimatedCost.TotalUnits) {
			t.Fatalf("arm %s produced NaN cost", armID)
		}
	}
}

func TestJointSolverGen2DefectRegressions(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	solver := NewJointSolver()
	ps := jointTestPricing()
	caps := fullJointCapabilities()

	// 1. Cold Keep with SystemToolsPrefixTokens must NOT double-count sysTokens on call 1
	//    or omit sysTokens on follow-up calls.
	resColdKeep, err := solver.Solve(JointSolveRequest{
		Snapshot:                jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:            caps,
		Pricing:                 ps,
		CurrentModel:            "model-pro",
		CurrentContextTokens:    50000,
		SystemToolsPrefixTokens: 10000,
		ExpectedOutputTokens:    400,
		Metering:                MeteringToken,
		CacheState:              CacheContinuityCold,
		RemainingCalls:          Int64Range{Min: 1, Max: 1},
		CoverageComplete:        true,
		RestoreAvailable:        true,
		Options: []JointOption{{
			CandidateID:         "cand_lossy_compact",
			Action:              ActionCompact,
			TokensRemoved:       0,
			RequiresSummaryCall: true,
			SummaryInputTokens:  5000,
			SummaryOutputTokens: 1000,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	wantCall1 := (40000*10.0 + 10000*1.0 + 400*30.0) / 1_000_000.0
	if math.Abs(resColdKeep.BaselineKeepCost.InferenceUnits-wantCall1) > 1e-12 {
		t.Fatalf("cold Keep double-counted or missed sysTokens: got %.9f want %.9f",
			resColdKeep.BaselineKeepCost.InferenceUnits, wantCall1)
	}
	if resColdKeep.Decision.SelectedCandidate.Action != ActionKeep {
		t.Fatalf("zero-reduction paid compact must not beat cold Keep: got %s", resColdKeep.Decision.SelectedCandidate.Action)
	}

	// Follow-up calls on cold Keep must include sysTokens (40k + 10k = 50k cache read).
	resColdKeep2, err := solver.Solve(JointSolveRequest{
		Snapshot:                jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:            caps,
		Pricing:                 ps,
		CurrentModel:            "model-pro",
		CurrentContextTokens:    50000,
		SystemToolsPrefixTokens: 10000,
		ExpectedOutputTokens:    400,
		Metering:                MeteringToken,
		CacheState:              CacheContinuityCold,
		RemainingCalls:          Int64Range{Min: 2, Max: 2},
		CoverageComplete:        true,
		RestoreAvailable:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	wantFollow := (50000*1.0 + 400*30.0) / 1_000_000.0
	if math.Abs(resColdKeep2.BaselineKeepCost.WarmFollowUnits-wantFollow) > 1e-12 {
		t.Fatalf("cold Keep follow-up omitted sysTokens: got %.9f want %.9f",
			resColdKeep2.BaselineKeepCost.WarmFollowUnits, wantFollow)
	}

	// 2. computeRewriteFromBlocks must include AfterTokens of modified/summarized blocks.
	// Case A: tail block [10k, 20k->5k] -> rewriteTokens = 5000.
	blocksTail := []SerializedBlock{
		{BlockID: "blk0", Tokens: 10000, Tier: TierL0, Pinned: true},
		{BlockID: "blk1", Tokens: 20000, Tier: TierL2},
	}
	if got := computeRewriteFromBlocks(blocksTail, []BlockOp{{
		Op: BlockOpProject, BlockID: "blk1", FromTier: TierL2, SourceVersion: 1,
		BeforeTokens: 20000, AfterTokens: 5000, PreservesGroup: true, RestoreHandleID: "hdl_1",
	}}, 1); got != 5000 {
		t.Fatalf("tail modified block AfterTokens omitted: got %d want 5000", got)
	}
	// Case B: middle block [10k, 20k->2k, 20k] aligned to 1024 -> 22,000 -> 22,528.
	blocksMid := []SerializedBlock{
		{BlockID: "blk0", Tokens: 10000, Tier: TierL0, Pinned: true},
		{BlockID: "blk1", Tokens: 20000, Tier: TierL2},
		{BlockID: "blk2", Tokens: 20000, Tier: TierL1},
	}
	if got := computeRewriteFromBlocks(blocksMid, []BlockOp{{
		Op: BlockOpProject, BlockID: "blk1", FromTier: TierL2, SourceVersion: 1,
		BeforeTokens: 20000, AfterTokens: 2000, PreservesGroup: true, RestoreHandleID: "hdl_1",
	}}, 1024); got != 22528 {
		t.Fatalf("middle modified block AfterTokens mismatch: got %d want 22528", got)
	}

	// 3. Multi-option switch_alone matching compares JointTransition(model-flash) against switch_alone(model-flash),
	//    NOT against an earlier ActionChangeEffort(model-pro, medium).
	resMultiSwitch, err := solver.Solve(JointSolveRequest{
		Snapshot:             jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:         caps,
		Pricing:              ps,
		CurrentModel:         "model-pro",
		CurrentEffort:        "high",
		CurrentContextTokens: 50000,
		ExpectedOutputTokens: 400,
		Metering:             MeteringToken,
		CacheState:           CacheContinuityWarm,
		RemainingCalls:       Int64Range{Min: 4, Max: 4},
		CoverageComplete:     true,
		RestoreAvailable:     true,
		Options: []JointOption{
			{CandidateID: "cand_effort_pro", Action: ActionChangeEffort, TargetModel: "model-pro", TargetEffort: "medium"},
			{
				CandidateID: "cand_joint_flash", Action: ActionJointTransition,
				TargetModel: "model-flash", TargetEffort: "medium",
				TokensRemoved: 5000, RequiresSummaryCall: true, SummaryInputTokens: 40000, SummaryOutputTokens: 2000,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range resMultiSwitch.Evaluated {
		if ev.Candidate.CandidateID == "cand_joint_flash" {
			if ev.Eligible {
				t.Fatalf("wasteful joint transition on model-flash should lose to synthesized switch_alone(model-flash)")
			}
			if ev.SwitchAloneCost == nil || math.Abs(ev.SwitchAloneCost.TotalUnits-0.0714) > 1e-9 {
				t.Fatalf("cand_joint_flash compared against wrong switch_alone baseline: %+v (want 0.0714 for model-flash)", ev.SwitchAloneCost)
			}
		}
	}

	// 4. ModelPricing.Metering mismatch & NaN/negative scalars fail closed without Solve error.
	resBadPrice, err := solver.Solve(JointSolveRequest{
		Snapshot:             jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:         caps,
		Pricing:              ps,
		CurrentModel:         "model-pro",
		CurrentContextTokens: 50000,
		Metering:             MeteringToken,
		CacheState:           CacheContinuityCold,
		RemainingCalls:       Int64Range{Min: 4, Max: 4},
		CoverageComplete:     true,
		RestoreAvailable:     true,
		Options: []JointOption{
			{CandidateID: "cand_call_model_in_token", Action: ActionChangeModel, TargetModel: "model-call"},
			{CandidateID: "cand_nan_opt", Action: ActionProject, TokensRemoved: 10000, ExpectedRetrievalCalls: math.NaN()},
		},
	})
	if err != nil {
		t.Fatalf("bad pricing/NaN option must isolate cleanly, got Solve error: %v", err)
	}
	if resBadPrice.Decision.SelectedCandidate.Action != ActionKeep {
		t.Fatalf("bad pricing/NaN option must fall back to Keep, got %s", resBadPrice.Decision.SelectedCandidate.Action)
	}

	// 5. Capabilities always enforced (including ActionRestore), and UpwardRescue cannot strip L0 pins,
	//    split groups, or bypass streaming/capabilities on mutating actions.
	noRestoreCaps := caps.Clone()
	noRestoreCaps.RestoreRef = false
	resNoRestore, err := solver.Solve(JointSolveRequest{
		Snapshot:             jointTestSnapshot(ModeExperiment, ArmH, t0),
		Capabilities:         noRestoreCaps,
		Pricing:              ps,
		CurrentModel:         "model-pro",
		CurrentContextTokens: 50000,
		Metering:             MeteringToken,
		CacheState:           CacheContinuityWarm,
		RemainingCalls:       Int64Range{Min: 4, Max: 4},
		Streaming:            true,
		CoverageComplete:     true,
		Options: []JointOption{
			{CandidateID: "cand_restore_nocap", Action: ActionRestore},
			{
				CandidateID: "cand_mut_rescue_bypass", Action: ActionCompact, UpwardRescue: true, TokensRemoved: 20000,
				BlockOps: []BlockOp{{Op: BlockOpDemote, BlockID: "blk_pin", FromTier: TierL0, ToTier: TierL1, SourceVersion: 1, PreservesGroup: false}},
			},
			{CandidateID: "cand_escalate_ok", Action: ActionEscalate, TargetModel: "model-pro", UpwardRescue: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resNoRestore.Decision.SelectedCandidate.Action != ActionEscalate {
		t.Fatalf("expected valid ActionEscalate after blocking uncapable restore and unsafe mutating rescue, got %s",
			resNoRestore.Decision.SelectedCandidate.Action)
	}
	for _, ev := range resNoRestore.Evaluated {
		if ev.Candidate.CandidateID == "cand_restore_nocap" && ev.RejectionReason != ReasonCapabilityMissing {
			t.Fatalf("ActionRestore without CapRestoreRef must fail capability check, got %s", ev.RejectionReason)
		}
		if ev.Candidate.CandidateID == "cand_mut_rescue_bypass" && ev.Eligible {
			t.Fatalf("mutating ActionCompact with UpwardRescue must NOT bypass capabilities/L0-pin/streaming")
		}
	}
}
