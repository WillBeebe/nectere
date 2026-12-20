package cogitamus

import (
	"encoding/binary"
	"math"
	"strings"
	"sync"
	"testing"
)

func TestContextModelsIDsAndNames(t *testing.T) {
	ids := []struct {
		got, prefix string
	}{
		{ContextAdmissionModelID(), "cogitamus-context-admission-v1-"},
		{ContextValueModelID(), "cogitamus-context-value-v1-"},
		{ContextTaperModelID(), "cogitamus-context-taper-v1-"},
		{ContextRestoreModelID(), "cogitamus-context-restore-v1-"},
		{ContextAffinityModelID(), "cogitamus-context-affinity-v1-"},
		{ContextArbiterV2ModelID(), "cogitamus-context-arbiter-v2-"},
	}
	for _, tc := range ids {
		if !strings.HasPrefix(tc.got, tc.prefix) || len(tc.got) != len(tc.prefix)+12 {
			t.Fatalf("unexpected model ID %q (want prefix %q + 12 hex)", tc.got, tc.prefix)
		}
	}

	if (ContextAdmissionResult{Action: ContextAdmissionFull}).ActionName() != "full" ||
		(ContextAdmissionResult{Action: ContextAdmissionExcerpt}).ActionName() != "excerpt" ||
		(ContextAdmissionResult{Action: ContextAdmissionDedupeRef}).ActionName() != "dedupe_ref" ||
		(ContextAdmissionResult{Action: ContextAdmissionBlockSplit}).ActionName() != "block_split" {
		t.Fatal("unexpected ContextAdmissionResult.ActionName")
	}
	if (ContextTaperResult{Action: ContextTaperKeep}).ActionName() != "keep" ||
		(ContextTaperResult{Action: ContextTaperDefer}).ActionName() != "defer" ||
		(ContextTaperResult{Action: ContextTaperPrune}).ActionName() != "prune" ||
		(ContextTaperResult{Action: ContextTaperCompact}).ActionName() != "compact" ||
		(ContextTaperResult{Action: ContextTaperRotate}).ActionName() != "rotate" {
		t.Fatal("unexpected ContextTaperResult.ActionName")
	}
	if (ContextRestoreResult{Action: ContextRestoreAbstain}).ActionName() != "abstain" ||
		(ContextRestoreResult{Action: ContextRestoreAdvised}).ActionName() != "advised" ||
		(ContextRestoreResult{Action: ContextRestoreImmediate}).ActionName() != "immediate" ||
		(ContextRestoreResult{Action: ContextRestoreWidenAndPin}).ActionName() != "widen_and_pin" {
		t.Fatal("unexpected ContextRestoreResult.ActionName")
	}
	if (ContextAffinityResult{Choice: ContextAffinityFreshDispatch}).ChoiceName() != "fresh_dispatch" ||
		(ContextAffinityResult{Choice: ContextAffinityReuseDirect}).ChoiceName() != "reuse_direct" ||
		(ContextAffinityResult{Choice: ContextAffinityReuseProjected}).ChoiceName() != "reuse_projected" ||
		(ContextAffinityResult{Choice: ContextAffinityAbstainFairness}).ChoiceName() != "abstain_fairness" {
		t.Fatal("unexpected ContextAffinityResult.ChoiceName")
	}
	if (ContextArbiterV2Result{Directive: ContextArbiterHold}).DirectiveName() != "hold" ||
		(ContextArbiterV2Result{Directive: ContextArbiterAdmitOnly}).DirectiveName() != "admit_only" ||
		(ContextArbiterV2Result{Directive: ContextArbiterContextStep}).DirectiveName() != "context_step" ||
		(ContextArbiterV2Result{Directive: ContextArbiterModelStep}).DirectiveName() != "model_step" ||
		(ContextArbiterV2Result{Directive: ContextArbiterJointTransition}).DirectiveName() != "joint_transition" ||
		(ContextArbiterV2Result{Directive: ContextArbiterRestore}).DirectiveName() != "restore" ||
		(ContextArbiterV2Result{Directive: ContextArbiterRescueEscalate}).DirectiveName() != "rescue_escalate" {
		t.Fatal("unexpected ContextArbiterV2Result.DirectiveName")
	}
}

func TestContextAdmissionSafetyMasks(t *testing.T) {
	// 1. Allowlisted large build_ok with valid ref -> Excerpt.
	r1, err := ContextAdmission(ContextAdmissionInput{
		Kind:        ContextAdmissionKindBuildOK,
		SizeBin:     2,
		PressureBin: 1,
		BudgetBin:   BudgetNormal,
		HasValidRef: true,
		Allowlisted: true,
	})
	if err != nil || r1.Receipt == "" || r1.Action != ContextAdmissionExcerpt || r1.Confidence < 0.75 {
		t.Fatalf("large allowlisted build_ok should excerpt: %+v, err=%v", r1, err)
	}

	// 2. Duplicate version or unchanged read -> DedupeRef.
	r2, err := ContextAdmission(ContextAdmissionInput{
		Kind:               ContextAdmissionKindUnchangedRead,
		SizeBin:            2,
		HasValidRef:        true,
		IsDuplicateVersion: true,
		Allowlisted:        true,
	})
	if err != nil || r2.Receipt == "" || r2.Receipt == r1.Receipt || r2.Action != ContextAdmissionDedupeRef {
		t.Fatalf("duplicate unchanged read should dedupe_ref: %+v, err=%v", r2, err)
	}

	// 3. Hard safety masks: unknown kind, exact request, partial/malformed, urgent obligation, missing ref, not allowlisted.
	protectedCases := []ContextAdmissionInput{
		{Kind: ContextAdmissionKindUnknown, SizeBin: 3, HasValidRef: true, Allowlisted: true},
		{Kind: ContextAdmissionKindTestFail, SizeBin: 3, HasValidRef: true, Allowlisted: true, IsExactRequest: true},
		{Kind: ContextAdmissionKindTestFail, SizeBin: 3, HasValidRef: true, Allowlisted: true, IsPartialOrMalformed: true},
		{Kind: ContextAdmissionKindBoardDelta, SizeBin: 3, HasValidRef: true, Allowlisted: true, HasUrgentObligation: true},
		{Kind: ContextAdmissionKindBuildOK, SizeBin: 3, HasValidRef: false, Allowlisted: true},
		{Kind: ContextAdmissionKindBuildOK, SizeBin: 3, HasValidRef: true, Allowlisted: false},
	}
	for i, tc := range protectedCases {
		res, err := ContextAdmission(tc)
		if err != nil || res.Action != ContextAdmissionFull {
			t.Fatalf("case %d must retain full representation: %+v, err=%v", i, res, err)
		}
		tc.ExceedsHardLimit = true
		resHard, err := ContextAdmission(tc)
		if err != nil || resHard.Action != ContextAdmissionBlockSplit || !resHard.NeedsSplit {
			t.Fatalf("case %d with ExceedsHardLimit must block_split: %+v, err=%v", i, resHard, err)
		}
	}
}

func TestContextValueMonotonicityAndPins(t *testing.T) {
	// L0 / Pinned must always keep high miss risk and reuse horizon.
	pinRes, err := ContextValue(ContextValueInput{
		Tier:             0,
		Kind:             0,
		SizeBin:          3,
		AgeLastUseBin:    3,
		LiveConsumersBin: 0,
		Recoverable:      true,
		Pinned:           true,
	})
	if err != nil || pinRes.Receipt == "" || pinRes.MissRiskProb < 0.98 || pinRes.Reuse16TurnsProb < 0.95 || !pinRes.KeepRecommended {
		t.Fatalf("pinned L0 must remain high-value: %+v, err=%v", pinRes, err)
	}

	// Superseded cold item with zero consumers and recoverable ref should decay cleanly.
	staleRes, err := ContextValue(ContextValueInput{
		Tier:             3,
		Kind:             3,
		SizeBin:          2,
		AgeLastUseBin:    3,
		LiveConsumersBin: 0,
		DepDistanceBin:   3,
		Recoverable:      true,
		Superseded:       true,
		RestoreCostBin:   1,
	})
	if err != nil || staleRes.MissRiskProb > 0.25 || staleRes.KeepRecommended {
		t.Fatalf("superseded recoverable item should have low miss risk: %+v, err=%v", staleRes, err)
	}
	if staleRes.Reuse1TurnProb > staleRes.Reuse4TurnsProb || staleRes.Reuse4TurnsProb > staleRes.Reuse16TurnsProb {
		t.Fatalf("horizon monotonicity violated: %+v", staleRes)
	}

	// Irrecoverable item must force RestoreCostClass == 3 regardless of RestoreCostBin.
	irrec, err := ContextValue(ContextValueInput{
		Tier:             2,
		Kind:             2,
		LiveConsumersBin: 2,
		Recoverable:      false,
		RestoreCostBin:   0,
	})
	if err != nil || irrec.RestoreCostClass != 3 || irrec.MissRiskProb < 0.85 {
		t.Fatalf("irrecoverable active item must force restore cost 3 and high miss risk: %+v, err=%v", irrec, err)
	}
}

func TestContextTaperSafetyAndCapabilities(t *testing.T) {
	// 1. Clean boundary + dormant groups + recoverable + clear KV win -> Prune.
	pruneRes, err := ContextTaper(ContextTaperInput{
		ContextBin:         2,
		CacheState:         1, // cold
		KVEconBin:          KVEconClearWin,
		RemainingCallsBin:  1,
		DormantGroupBin:    2,
		BudgetBin:          BudgetNormal,
		IsCleanBoundary:    true,
		HasRecoverablePath: true,
		CanPrune:           true,
	})
	if err != nil || pruneRes.Action != ContextTaperPrune {
		t.Fatalf("expected prune on clean cold dormant history: %+v, err=%v", pruneRes, err)
	}

	// 2. Coverage gap or irrecoverable or active dissent -> Keep.
	for name, tc := range map[string]ContextTaperInput{
		"coverage_gap": {ContextBin: 3, DormantGroupBin: 3, BudgetBin: BudgetCritical, IsCleanBoundary: true, HasRecoverablePath: true, HasCoverageGap: true, CanPrune: true, CanRotate: true},
		"irrecoverable": {ContextBin: 3, DormantGroupBin: 3, BudgetBin: BudgetCritical, IsCleanBoundary: true, HasRecoverablePath: false, CanPrune: true, CanRotate: true},
		"active_dissent": {ContextBin: 3, DormantGroupBin: 3, ErrorOrDissentBin: 2, BudgetBin: BudgetCritical, IsCleanBoundary: true, HasRecoverablePath: true, CanPrune: true, CanRotate: true},
	} {
		res, err := ContextTaper(tc)
		if err != nil || res.Action != ContextTaperKeep {
			t.Fatalf("%s must force keep: %+v, err=%v", name, res, err)
		}
	}

	// 3. Non-clean boundary blocks Compact/Rotate (falls back to Defer or Keep).
	dirtyBoundary := ContextTaperInput{
		ContextBin:         3,
		CacheState:         1,
		KVEconBin:          KVEconHugeWin,
		DormantGroupBin:    3,
		BudgetBin:          BudgetCritical,
		IsCleanBoundary:    false,
		HasRecoverablePath: true,
		CanNativeCompact:   true,
		CanRotate:          true,
	}
	rDirty, err := ContextTaper(dirtyBoundary)
	if err != nil || rDirty.Action == ContextTaperCompact || rDirty.Action == ContextTaperRotate {
		t.Fatalf("non-clean boundary must forbid compact/rotate: %+v, err=%v", rDirty, err)
	}

	// 4. CallMetered suppresses native compact.
	callMet := dirtyBoundary
	callMet.IsCleanBoundary = true
	callMet.CanRotate = false
	callMet.CallMetered = true
	rCall, err := ContextTaper(callMet)
	if err != nil || rCall.Action == ContextTaperCompact {
		t.Fatalf("call-metered route must suppress compact: %+v, err=%v", rCall, err)
	}
}

func TestContextRestoreAuthAndCooldown(t *testing.T) {
	// Unauthorized, stale version, or expired/missing MUST abstain with rank 0.
	forbidden := []ContextRestoreInput{
		{ExplicitRequest: true, Authorized: false, VersionExact: true, BudgetHeadroomBin: 3},
		{ExplicitRequest: true, Authorized: true, VersionExact: false, BudgetHeadroomBin: 3},
		{ExplicitRequest: true, Authorized: true, VersionExact: true, ExpiredOrMissing: true, BudgetHeadroomBin: 3},
		{ExplicitRequest: false, Authorized: true, VersionExact: true, InCooldown: true, RepeatedReadSignal: true, BudgetHeadroomBin: 3},
	}
	for i, tc := range forbidden {
		res, err := ContextRestore(tc)
		if err != nil || res.Action != ContextRestoreAbstain || res.PriorityRank != 0 {
			t.Fatalf("forbidden restore case %d must abstain with rank 0: %+v, err=%v", i, res, err)
		}
	}

	// Explicit authorized exact request -> Immediate.
	imm, err := ContextRestore(ContextRestoreInput{
		ExplicitRequest:   true,
		Authorized:        true,
		VersionExact:      true,
		BudgetHeadroomBin: 2,
		PriorTrustClass:   2,
	})
	if err != nil || imm.Action != ContextRestoreImmediate || imm.PriorityRank != 3 {
		t.Fatalf("explicit authorized request should trigger immediate restore: %+v, err=%v", imm, err)
	}

	// Repeated miss >= 2 -> WidenAndPin + DisableEviction.
	widen, err := ContextRestore(ContextRestoreInput{
		RepeatedMissCount: 2,
		Authorized:        true,
		VersionExact:      true,
		BudgetHeadroomBin: 2,
		PriorTrustClass:   2,
	})
	if err != nil || widen.Action != ContextRestoreWidenAndPin || !widen.DisableEviction {
		t.Fatalf("chronic repeated miss should trigger widen_and_pin: %+v, err=%v", widen, err)
	}
}

func TestContextAffinityEligibilityAndStarvation(t *testing.T) {
	// Ineligible, missing coverage, or pin mismatch -> AbstainFairness + savings 0.
	for i, tc := range []ContextAffinityInput{
		{OverlapBin: 3, CacheCompatBin: 2, Eligible: false, HasCoverage: true, ModelPinMatch: true},
		{OverlapBin: 3, CacheCompatBin: 2, Eligible: true, HasCoverage: false, ModelPinMatch: true},
		{OverlapBin: 3, CacheCompatBin: 2, Eligible: true, HasCoverage: true, ModelPinMatch: false},
	} {
		res, err := ContextAffinity(tc)
		if err != nil || res.Choice != ContextAffinityAbstainFairness || res.PredictedSavingsBin != 0 || !res.HighRisk {
			t.Fatalf("ineligible case %d must abstain: %+v, err=%v", i, res, err)
		}
	}

	// Starvation risk (QueueDelayBin == 3) forbids reuse.
	starved, err := ContextAffinity(ContextAffinityInput{
		OverlapBin:          3,
		StaleBaggageBin:     0,
		CacheCompatBin:      2,
		StartupCostBin:      3,
		QueueDelayBin:       3,
		ProjectedSavingsBin: 3,
		Eligible:            true,
		HasCoverage:         true,
		ModelPinMatch:       true,
	})
	if err != nil || starved.Choice != ContextAffinityFreshDispatch {
		t.Fatalf("starvation risk must fall back to fresh_dispatch: %+v, err=%v", starved, err)
	}

	// Clean direct reuse win.
	reuse, err := ContextAffinity(ContextAffinityInput{
		OverlapBin:          3,
		StaleBaggageBin:     0,
		CacheCompatBin:      2,
		StartupCostBin:      2,
		QueueDelayBin:       0,
		ProjectedSavingsBin: 3,
		Eligible:            true,
		HasCoverage:         true,
		ModelPinMatch:       true,
	})
	if err != nil || reuse.Choice != ContextAffinityReuseDirect || reuse.PredictedSavingsBin < 2 || reuse.HighRisk {
		t.Fatalf("clean high-overlap worker should reuse_direct: %+v, err=%v", reuse, err)
	}
}

func TestContextArbiterV2FactorialArmsAndInvariants(t *testing.T) {
	base := ContextArbiterV2Input{
		AdmissionProp:     ContextAdmissionExcerpt,
		ContextTaperProp:  ContextTaperPrune,
		ModelTaperProp:    TaperActionModel,
		JointBreakEvenBin: KVEconClearWin,
		BudgetBin:         BudgetNormal,
		QuotaBin:          QuotaHealthy,
		StakesBin:         1,
		IsCleanBoundary:   true,
		CanEscalate:       true,
	}

	// Verify factorial mask enforcement across all 8 cells (M=1, C=2, A=4).
	for arm := 0; arm < 8; arm++ {
		in := base
		in.ArmMask = arm
		res, err := ContextArbitrateV2(in)
		if err != nil || res.Receipt == "" {
			t.Fatalf("arm %d error: %v", arm, err)
		}
		allowM := arm&ContextArmMaskM != 0
		allowC := arm&ContextArmMaskC != 0
		allowA := arm&ContextArmMaskA != 0
		switch res.Directive {
		case ContextArbiterAdmitOnly:
			if !allowA {
				t.Fatalf("arm %d leaked admit_only", arm)
			}
		case ContextArbiterContextStep:
			if !allowC {
				t.Fatalf("arm %d leaked context_step", arm)
			}
		case ContextArbiterModelStep:
			if !allowM {
				t.Fatalf("arm %d leaked model_step", arm)
			}
		case ContextArbiterJointTransition:
			if !allowM || !allowC {
				t.Fatalf("arm %d leaked joint_transition", arm)
			}
		}
	}

	// Joint M+C arm H emits joint_transition when both are profitable.
	inH := base
	inH.ArmMask = ContextArmMaskM | ContextArmMaskC | ContextArmMaskA
	resH, err := ContextArbitrateV2(inH)
	if err != nil || resH.Directive != ContextArbiterJointTransition {
		t.Fatalf("arm H should emit joint_transition: %+v, err=%v", resH, err)
	}

	// RestoreUrgent overrides optimization even in arm A (all zeros).
	inRestore := base
	inRestore.ArmMask = 0
	inRestore.RestoreUrgent = true
	resRest, err := ContextArbitrateV2(inRestore)
	if err != nil || resRest.Directive != ContextArbiterRestore {
		t.Fatalf("restore urgent must override fixed arm: %+v, err=%v", resRest, err)
	}

	// Severe distress + CanEscalate -> RescueEscalate with TierCap=4 even under exhausted budget.
	inDistress := base
	inDistress.ArmMask = 0
	inDistress.BudgetBin = BudgetExhausted
	inDistress.QuotaBin = QuotaCritical
	inDistress.DistressBin = 3
	inDistress.StakesBin = 1
	resDist, err := ContextArbitrateV2(inDistress)
	if err != nil || resDist.Directive != ContextArbiterRescueEscalate || resDist.TierCap != 4 || resDist.EffortCap != 3 {
		t.Fatalf("distress rescue failed: %+v, err=%v", resDist, err)
	}
}

func TestContextModelsValidationAndNonFiniteGuards(t *testing.T) {
	// Exported range rejections.
	if _, err := ContextAdmission(ContextAdmissionInput{Kind: 6}); err == nil {
		t.Fatal("expected out-of-range admission kind error")
	}
	if _, err := ContextValue(ContextValueInput{Tier: 5}); err == nil {
		t.Fatal("expected out-of-range value tier error")
	}
	if _, err := ContextTaper(ContextTaperInput{StakesBin: 4}); err == nil {
		t.Fatal("expected out-of-range context_taper stakes error")
	}
	if _, err := ContextRestore(ContextRestoreInput{RepeatedMissCount: -1}); err == nil {
		t.Fatal("expected negative context_restore miss count error")
	}
	if _, err := ContextAffinity(ContextAffinityInput{CacheCompatBin: 3}); err == nil {
		t.Fatal("expected out-of-range context_affinity cache compat error")
	}
	if _, err := ContextArbitrateV2(ContextArbiterV2Input{ArmMask: 8}); err == nil {
		t.Fatal("expected out-of-range context_arbiter_v2 arm mask error")
	}

	// Graph reader misrouting rejection on all 6 ops.
	badReaderQueries := [][]uint16{
		{contextAdmissionOp, 1, 1, 0, 2, 1, 4},
		{contextValueOp, 1, 1, 1, 0, 0, 1, 0, 0, 1, 1, 1},
		{contextTaperOp, 1, 1, 2, 1, 1, 0, 2, 0, 1, 3, 1},
		{contextRestoreOp, 0, 1, 2, 1, 7, 0},
		{contextAffinityOp, 2, 0, 1, 1, 0, 2, 7},
		{contextArbiterV2Op, 7, 1, 2, 2, 3, 2, 0, 0, 1, 20},
	}
	for i, q := range badReaderQueries {
		if _, err := infer(1, q); err == nil {
			t.Fatalf("graph reader accepted query %d (%v)", i, q)
		}
		if _, err := infer(0, q[:2]); err == nil {
			t.Fatalf("short query %d accepted", i)
		}
	}

	// Non-finite weight/logit guards.
	if _, _, err := classify([]float32{float32(math.NaN()), 1}); err == nil {
		t.Fatal("classify accepted NaN")
	}
	if _, _, err := classify([]float32{float32(math.Inf(1)), 1}); err == nil {
		t.Fatal("classify accepted +Inf")
	}
	if _, err := sigmoidF32(float32(math.NaN())); err == nil {
		t.Fatal("sigmoidF32 accepted NaN")
	}
	if _, err := sigmoidF32(float32(math.Inf(-1))); err == nil {
		t.Fatal("sigmoidF32 accepted -Inf")
	}

	badWeights := make([]byte, len(contextRestoreCheckpoint))
	copy(badWeights, contextRestoreCheckpoint)
	binary.LittleEndian.PutUint32(badWeights[:4], math.Float32bits(float32(math.NaN())))
	if taperWeights[contextRestoreNetwork](badWeights) != nil {
		t.Fatal("taperWeights accepted NaN weight")
	}
}

func TestContextModelsConcurrentPoolRace(t *testing.T) {
	resetStreamPoolsForTest()
	defer resetStreamPoolsForTest()

	var wg sync.WaitGroup
	var seen sync.Map
	for g := range 16 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := range 20 {
				var receipt string
				var err error
				switch (gid + i) % 6 {
				case 0:
					r, e := ContextAdmission(ContextAdmissionInput{Kind: ContextAdmissionKindTestFail, SizeBin: 2, HasValidRef: true, Allowlisted: true})
					receipt, err = r.Receipt, e
				case 1:
					r, e := ContextValue(ContextValueInput{Tier: 1, Kind: 2, LiveConsumersBin: 1, Recoverable: true})
					receipt, err = r.Receipt, e
				case 2:
					r, e := ContextTaper(ContextTaperInput{ContextBin: 2, CacheState: 1, KVEconBin: KVEconClearWin, DormantGroupBin: 2, IsCleanBoundary: true, HasRecoverablePath: true, CanPrune: true})
					receipt, err = r.Receipt, e
				case 3:
					r, e := ContextRestore(ContextRestoreInput{Authorized: true, VersionExact: true, ExplicitRequest: true, BudgetHeadroomBin: 2})
					receipt, err = r.Receipt, e
				case 4:
					r, e := ContextAffinity(ContextAffinityInput{OverlapBin: 3, CacheCompatBin: 2, StartupCostBin: 2, ProjectedSavingsBin: 3, Eligible: true, HasCoverage: true, ModelPinMatch: true})
					receipt, err = r.Receipt, e
				case 5:
					r, e := ContextArbitrateV2(ContextArbiterV2Input{ArmMask: 7, AdmissionProp: 1, ContextTaperProp: 2, ModelTaperProp: 2, JointBreakEvenBin: 3, BudgetBin: 2, IsCleanBoundary: true})
					receipt, err = r.Receipt, e
				}
				if err != nil || receipt == "" {
					t.Errorf("concurrent call failed: receipt=%q err=%v", receipt, err)
					return
				}
				if _, dup := seen.LoadOrStore(receipt, true); dup {
					t.Errorf("duplicate signed receipt %q", receipt)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkContextElasticModels(b *testing.B) {
	b.Run("admission_v1", func(b *testing.B) {
		in := ContextAdmissionInput{Kind: ContextAdmissionKindTestFail, SizeBin: 2, PressureBin: 1, BudgetBin: 2, HasValidRef: true, Allowlisted: true}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ContextAdmission(in); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("value_v1", func(b *testing.B) {
		in := ContextValueInput{Tier: 1, Kind: 2, AgeLastUseBin: 1, LiveConsumersBin: 2, Recoverable: true}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ContextValue(in); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("taper_v1", func(b *testing.B) {
		in := ContextTaperInput{ContextBin: 2, CacheState: 1, KVEconBin: 3, DormantGroupBin: 2, IsCleanBoundary: true, HasRecoverablePath: true, CanPrune: true}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ContextTaper(in); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("restore_v1", func(b *testing.B) {
		in := ContextRestoreInput{Authorized: true, VersionExact: true, ExplicitRequest: true, BudgetHeadroomBin: 2}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ContextRestore(in); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("affinity_v1", func(b *testing.B) {
		in := ContextAffinityInput{OverlapBin: 3, CacheCompatBin: 2, StartupCostBin: 2, ProjectedSavingsBin: 3, Eligible: true, HasCoverage: true, ModelPinMatch: true}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ContextAffinity(in); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("arbiter_v2", func(b *testing.B) {
		in := ContextArbiterV2Input{ArmMask: 7, AdmissionProp: 1, ContextTaperProp: 2, ModelTaperProp: 2, JointBreakEvenBin: 3, BudgetBin: 2, IsCleanBoundary: true}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ContextArbitrateV2(in); err != nil {
				b.Fatal(err)
			}
		}
	})
}
