package contextelastic

import (
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"runtime/debug"
	"testing"
)

func raceDetectorEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestSyntheticFixturePanel_CoverageAndDeterminism(t *testing.T) {
	fixtures1, m1 := BuildSyntheticFixturePanel(20261220, 2)
	fixtures2, m2 := BuildSyntheticFixturePanel(20261220, 2)

	if m1.PanelDigest == "" || m1.PanelDigest != m2.PanelDigest {
		t.Fatalf("panel digest not deterministic: %q vs %q", m1.PanelDigest, m2.PanelDigest)
	}
	if len(fixtures1) != len(fixtures2) || len(fixtures1) != len(AllWorkloadArchetypes())*2 {
		t.Fatalf("unexpected fixture count: %d vs %d", len(fixtures1), len(AllWorkloadArchetypes())*2)
	}
	if !m1.SyntheticQualification || !m1.NotLiveCausalEvidence || m1.LiveProviderCalls != 0 {
		t.Fatalf("manifest must declare offline synthetic qualification with 0 live calls: %+v", m1)
	}

	// Criterion 1: all 10+ (12) workload archetypes present.
	for _, arch := range AllWorkloadArchetypes() {
		if m1.ArchetypeCounts[arch] != 2 {
			t.Fatalf("archetype %s count = %d, want 2", arch, m1.ArchetypeCounts[arch])
		}
	}
	if m1.LateConstraint30Roots < 2 {
		t.Fatalf("expected >= 2 late-constraint 30-turn roots, got %d", m1.LateConstraint30Roots)
	}
	if m1.HiddenCheckRoots == 0 || m1.LowReuseRoots == 0 || m1.HighReuseRoots == 0 ||
		m1.RepeatedVersionRoots == 0 || m1.InterruptedRequestRoots == 0 || m1.ForcedColdStartRoots == 0 {
		t.Fatalf("missing required fixture panel condition coverage: %+v", m1)
	}
	if len(m1.HeldOutFamilies) < 3 || m1.HeldOutFamilyRoots == 0 || m1.HeldOutInstanceRoots <= m1.HeldOutFamilyRoots {
		t.Fatalf("expected both held-out task families and held-out individual instances: %+v", m1)
	}
	if m1.MeteringCohorts[MeteringToken] == 0 || m1.MeteringCohorts[MeteringCall] == 0 {
		t.Fatalf("expected both token-metered and call-metered cohorts: %+v", m1.MeteringCohorts)
	}

	// Verify the explicit 30-turn late-constraint fixture reaches turn 30 with VerifyLatePin.
	foundLate30 := false
	for _, fx := range fixtures1 {
		if fx.Archetype == ArchetypeLateConstraint30Turn {
			foundLate30 = true
			if len(fx.Turns) != 30 {
				t.Fatalf("late_constraint_30_turn has %d turns, want 30", len(fx.Turns))
			}
			if !fx.Turns[29].VerifyLatePin {
				t.Fatalf("turn 30 must verify turn-1 late constraint pin")
			}
		}
	}
	if !foundLate30 {
		t.Fatalf("missing ArchetypeLateConstraint30Turn fixture")
	}

	// Verify ReplayEngine zero-interference on fixture replay events in ModeOff and ModeShadow.
	events := BuildReplayEventsForFixture(fixtures1[0])
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true

	offEng, err := NewReplayEngine(ReplayConfig{Mode: ModeOff, Pricing: DefaultExperimentPriceSchedule()})
	if err != nil {
		t.Fatalf("NewReplayEngine(off): %v", err)
	}
	offDriver := NewFakeDriver(caps, fixtures1[0].BaseModel, "lease_base", 0)
	offRep, err := offEng.Replay(NewEventReader(events), offDriver)
	if err != nil {
		t.Fatalf("Replay(off): %v", err)
	}

	shadowEng, err := NewReplayEngine(ReplayConfig{Mode: ModeShadow, Pricing: DefaultExperimentPriceSchedule()})
	if err != nil {
		t.Fatalf("NewReplayEngine(shadow): %v", err)
	}
	shadowDriver := NewFakeDriver(caps, fixtures1[0].BaseModel, "lease_base", 0)
	shadowRep, err := shadowEng.Replay(NewEventReader(events), shadowDriver)
	if err != nil {
		t.Fatalf("Replay(shadow): %v", err)
	}
	if err := shadowRep.VerifyZeroInterference(offRep.FinalDriverSnapshot); err != nil {
		t.Fatalf("shadow mode diverged from off baseline: %v", err)
	}
}

func TestFactorialExperiment_AllArmsAblationsAndAdherence(t *testing.T) {
	rep, err := RunFactorialExperiment(ExperimentConfig{
		Seed:               20261220,
		BlocksPerArchetype: 2,
		BootstrapResamples: 200,
		Alpha:              0.05,
		Multiplicity:       MultiplicityHolm,
		RunAblations:       true,
	})
	if err != nil {
		t.Fatalf("RunFactorialExperiment: %v", err)
	}
	if !rep.SyntheticQualification || !rep.NotLiveCausalEvidence || rep.LiveProviderCalls != 0 {
		t.Fatalf("report must assert offline synthetic qualification and 0 live calls")
	}
	if rep.ReportDigest == "" {
		t.Fatalf("expected non-empty ReportDigest")
	}
	if len(rep.ArmOrderByBlock) != rep.Manifest.TotalRoots {
		t.Fatalf("arm_order_by_block len = %d, want %d", len(rep.ArmOrderByBlock), rep.Manifest.TotalRoots)
	}

	// Every factorial arm (A..H) + ProductionRef must exist and pass strict arm adherence.
	for _, arm := range AllArmIDs() {
		cell, ok := rep.Cells[arm]
		if !ok {
			t.Fatalf("missing cell for arm %s", arm)
		}
		if err := VerifyArmAdherence(cell); err != nil {
			t.Fatalf("arm %s failed adherence: %v", arm, err)
		}
		if !cell.Scorecard.HardInvariants.AllClean() {
			t.Fatalf("arm %s had invariant violations: %+v", arm, cell.Scorecard.HardInvariants)
		}
		if cell.Scorecard.LateConstraintEvaluated == 0 || cell.Scorecard.LateConstraintPassRate != 1.0 {
			t.Fatalf("arm %s lost late constraint pin: evaluated=%d pass_rate=%v",
				arm, cell.Scorecard.LateConstraintEvaluated, cell.Scorecard.LateConstraintPassRate)
		}
		if cell.Scorecard.HiddenCheckEvaluatedRoots == 0 || cell.Scorecard.HiddenCheckFailureRate != 0 {
			t.Fatalf("arm %s had hidden check failure: %+v", arm, cell.Scorecard)
		}
	}

	// Verify strict arm isolation across A, B, C, D, H.
	assertZeroActions := func(arm ArmID, forbidden ...ActionKind) {
		cell := rep.Cells[arm]
		for _, act := range forbidden {
			if cnt := cell.ActionCounts[act]; cnt != 0 {
				t.Errorf("arm %s must have 0 %s actions, got %d", arm, act, cnt)
			}
		}
	}
	assertZeroActions(ArmA, ActionChangeModel, ActionChangeEffort, ActionProject, ActionDemote, ActionAdmit, ActionJointTransition, ActionCompact)
	assertZeroActions(ArmB, ActionProject, ActionDemote, ActionAdmit, ActionJointTransition, ActionCompact)
	assertZeroActions(ArmC, ActionChangeModel, ActionChangeEffort, ActionAdmit, ActionJointTransition)
	assertZeroActions(ArmD, ActionChangeModel, ActionChangeEffort, ActionProject, ActionDemote, ActionJointTransition)

	if rep.Cells[ArmD].Scorecard.Admission.ShortenedGroups == 0 {
		t.Fatalf("arm D expected shortened admission groups > 0")
	}
	if rep.Cells[ArmH].Scorecard.TotalProcessedTokens >= rep.Cells[ArmA].Scorecard.TotalProcessedTokens {
		t.Fatalf("expected arm H processed tokens (%d) < arm A (%d)",
			rep.Cells[ArmH].Scorecard.TotalProcessedTokens, rep.Cells[ArmA].Scorecard.TotalProcessedTokens)
	}
	if !raceDetectorEnabled() && rep.Cells[ArmH].Scorecard.Reliability.DecisionWarmP95Us >= DefaultPromotionDecisionWarmP95MaxUs {
		t.Fatalf("arm H warm decision p95 = %.2f us, want < %.2f us",
			rep.Cells[ArmH].Scorecard.Reliability.DecisionWarmP95Us, DefaultPromotionDecisionWarmP95MaxUs)
	}
	if rep.Cells[ArmH].Scorecard.Reliability.DecisionWarmP95Us <= 0 {
		t.Fatalf("expected positive measured warm decision latency")
	}

	// Verify all 3 separate ablations ran without polluting A..H factorial cells.
	abNames := make(map[string]bool)
	for _, ab := range rep.Ablations {
		abNames[ab.Name] = true
		if !ab.Exploratory {
			t.Errorf("ablation %s must be marked exploratory", ab.Name)
		}
		if !ab.TreatmentMetrics.HardInvariants.AllClean() {
			t.Errorf("ablation %s had invariant violations: %+v", ab.Name, ab.TreatmentMetrics.HardInvariants)
		}
	}
	for _, want := range []string{"joint_vs_independent", "affinity_on_vs_off", "learned_vs_deterministic"} {
		if !abNames[want] {
			t.Fatalf("missing required ablation %q", want)
		}
	}

	// Verify cohorts are separated cleanly by metering class (token vs call).
	if len(rep.Cohorts) < 2 {
		t.Fatalf("expected at least 2 cohorts (token and call), got %d", len(rep.Cohorts))
	}

	// Negative arm-adherence verification: disallowed actions must be caught fail-closed.
	badCell := rep.Cells[ArmB]
	badCell.ActionCounts = map[ActionKind]int{ActionCompact: 1}
	if err := VerifyArmAdherence(badCell); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("expected ErrPolicyDenied for ActionCompact in ArmB, got %v", err)
	}
	badCellD := rep.Cells[ArmD]
	badCellD.ActionCounts = map[ActionKind]int{ActionDemote: 2}
	if err := VerifyArmAdherence(badCellD); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("expected ErrPolicyDenied for ActionDemote in ArmD, got %v", err)
	}

	// Public-repo hygiene check on entire serialized report JSON.
	rawJSON, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	jsonText := string(rawJSON)
	if ContainsRawPath(jsonText) || ContainsEmail(jsonText) || ContainsSecret(jsonText) {
		t.Fatalf("serialized report failed ContainsRawPath/Email/Secret hygiene check")
	}
	mCodePat := regexp.MustCompile(`\bM[0-9]{2,4}\b`)
	if loc := mCodePat.FindString(jsonText); loc != "" {
		t.Fatalf("serialized report matched placeholder M-code pattern %q", loc)
	}
}

func TestFactorialEffects_ExactRecovery(t *testing.T) {
	// Construct noiseless 2x2x2 cells with exact known linear+interaction model:
	// y = 1000 + bM*xM + bC*xC + bA*xA + bMC*xM*xC + bMA*xM*xA + bCA*xC*xA + bMCA*xM*xC*xA
	// Orthogonal contrast (sum(c_i*y_i)/4) recovers exact 2*b for every term.
	const (
		base = 1000.0
		bM   = -200.0
		bC   = -150.0
		bA   = -120.0
		bMC  = 40.0
		bMA  = -30.0
		bCA  = 20.0
		bMCA = -10.0
	)
	arms := []struct {
		id         ArmID
		xM, xC, xA float64
	}{
		{ArmA, -1, -1, -1},
		{ArmB, +1, -1, -1},
		{ArmC, -1, +1, -1},
		{ArmD, -1, -1, +1},
		{ArmE, +1, +1, -1},
		{ArmF, +1, -1, +1},
		{ArmG, -1, +1, +1},
		{ArmH, +1, +1, +1},
	}

	blocks := make([]MatchedBlockOutcomes, 8)
	for i := range blocks {
		byArm := make(map[ArmID]RootRunOutcome, 8)
		for _, a := range arms {
			y := base + bM*a.xM + bC*a.xC + bA*a.xA +
				bMC*a.xM*a.xC + bMA*a.xM*a.xA + bCA*a.xC*a.xA + bMCA*a.xM*a.xC*a.xA
			byArm[a.id] = RootRunOutcome{
				BlockID:          "blk",
				CohortID:         "cohort_exact",
				ClusterID:        "cluster_exact",
				Metering:         MeteringToken,
				Arm:              a.id,
				ProcessedTokens:  int64(math.Round(y)),
				EstimatedCostUSD: y / 1000.0,
				CostKnown:        true,
				Gen1Accepted:     true,
				EventualAccepted: true,
			}
		}
		blocks[i] = MatchedBlockOutcomes{
			BlockID:   "blk",
			CohortID:  "cohort_exact",
			ClusterID: "cluster_exact",
			Metering:  MeteringToken,
			ByArm:     byArm,
		}
	}

	eff := ComputeFactorialEffects(blocks, 100, 7)
	want := map[string]float64{
		"M":   2 * bM,
		"C":   2 * bC,
		"A":   2 * bA,
		"MC":  2 * bMC,
		"MA":  2 * bMA,
		"CA":  2 * bCA,
		"MCA": 2 * bMCA,
	}
	if len(eff.TokenPerAccEffects) != 7 {
		t.Fatalf("expected 7 factorial effects, got %d", len(eff.TokenPerAccEffects))
	}
	for _, fe := range eff.TokenPerAccEffects {
		if math.Abs(fe.Estimate-want[fe.Name]) > 1e-6 {
			t.Errorf("effect %s = %.6f, want %.6f", fe.Name, fe.Estimate, want[fe.Name])
		}
	}
}

func TestPairedContrast_BootstrapAndMultiplicity(t *testing.T) {
	// Build 12 clustered blocks with moderate variance so bootstrap quantiles vary cleanly with alpha.
	blocks := make([]MatchedBlockOutcomes, 12)
	for i := 0; i < 12; i++ {
		refTok := int64(100000 + (i%4)*15000)
		treatTok := int64(float64(refTok) * (0.58 + float64(i%4)*0.04))
		refCost := float64(refTok) / 100000.0
		treatCost := refCost * (0.72 + float64(i%4)*0.03)
		refLat := 5000.0 + float64(i%5)*400.0
		treatLat := refLat * (0.98 + float64(i%3)*0.02)
		blocks[i] = MatchedBlockOutcomes{
			BlockID:   "blk_" + string(rune('a'+i)),
			CohortID:  "cohort_boot",
			ClusterID: "cluster_" + string(rune('a'+(i%6))),
			Metering:  MeteringToken,
			ByArm: map[ArmID]RootRunOutcome{
				ArmH: {
					ProcessedTokens:   treatTok,
					EstimatedCostUSD:  treatCost,
					CostKnown:         true,
					Gen1Accepted:      i != 11,
					EventualAccepted:  true,
					EndToEndLatencyMs: treatLat,
				},
				ArmProductionRef: {
					ProcessedTokens:   refTok,
					EstimatedCostUSD:  refCost,
					CostKnown:         true,
					Gen1Accepted:      i != 10,
					EventualAccepted:  true,
					EndToEndLatencyMs: refLat,
				},
			},
		}
	}

	c1 := ComputePairedContrast(blocks, ArmH, ArmProductionRef, ContrastConfig{
		Label: "m1", Primary: true, Resamples: 400, Alpha: 0.05, Multiplicity: MultiplicityBonferroni, FamilySize: 1, Seed: 99,
	})
	c4 := ComputePairedContrast(blocks, ArmH, ArmProductionRef, ContrastConfig{
		Label: "m4", Primary: true, Resamples: 400, Alpha: 0.05, Multiplicity: MultiplicityBonferroni, FamilySize: 4, Seed: 99,
	})

	if !c1.TokenRatioDefined || !c1.CostRatioDefined {
		t.Fatalf("expected defined token and cost ratios")
	}
	if c4.AdjustedAlpha >= c1.AdjustedAlpha {
		t.Fatalf("Bonferroni family=4 adjusted alpha (%v) must be < family=1 (%v)", c4.AdjustedAlpha, c1.AdjustedAlpha)
	}
	if c4.TokenReductionOneSidedLower > c1.TokenReductionOneSidedLower+1e-9 {
		t.Fatalf("Bonferroni one-sided lower bound must be <= unadjusted: %.4f vs %.4f",
			c4.TokenReductionOneSidedLower, c1.TokenReductionOneSidedLower)
	}
	if c4.LatencyP95RatioOneSidedUpper < c1.LatencyP95RatioOneSidedUpper-1e-9 {
		t.Fatalf("Bonferroni latency upper bound must be >= unadjusted: %.4f vs %.4f",
			c4.LatencyP95RatioOneSidedUpper, c1.LatencyP95RatioOneSidedUpper)
	}

	// Verify exact Holm-Bonferroni step-down.
	holm := ApplyHolmBonferroni([]float64{0.005, 0.020, 0.030, 0.200}, 0.05)
	if len(holm) != 4 {
		t.Fatalf("holm len = %d, want 4", len(holm))
	}
	if !holm[0].Rejected || holm[1].Rejected || holm[2].Rejected || holm[3].Rejected {
		t.Fatalf("unexpected Holm rejection vector: %+v", holm)
	}
	if math.Abs(holm[0].AdjustedPValue-0.020) > 1e-9 || math.Abs(holm[1].AdjustedPValue-0.060) > 1e-9 {
		t.Fatalf("unexpected Holm adjusted p-values: %+v", holm)
	}
}

func TestPowerCalculator_90PercentAndSensitivity(t *testing.T) {
	cfg := DefaultPowerAnalysisConfig()
	res, err := EstimatePower(cfg)
	if err != nil {
		t.Fatalf("EstimatePower(default): %v", err)
	}
	if res.AchievedJointPower < 0.90 {
		t.Fatalf("achieved joint power = %.3f, want >= 0.90", res.AchievedJointPower)
	}
	if res.RequiredRootsPerArm <= 0 || res.TotalRootRuns9Arms != res.RequiredRootsPerArm*9 {
		t.Fatalf("invalid required sample size: %+v", res)
	}
	if res.ForecastTotalCalls <= 0 || res.ForecastTotalTokens <= 0 || res.ForecastTotalCostUSD <= 0 {
		t.Fatalf("expected positive budget forecast: %+v", res)
	}

	// Tighter non-inferiority margin (-1pp vs -5pp) must demand larger N.
	looseCfg := cfg
	looseCfg.AcceptanceMargin = -0.05
	looseCfg.ExpectedTokenReduction = 0.45
	looseCfg.ExpectedCostReduction = 0.30
	looseRes, err := EstimatePower(looseCfg)
	if err != nil {
		t.Fatalf("EstimatePower(loose): %v", err)
	}
	if res.RequiredRootsPerArm <= looseRes.RequiredRootsPerArm {
		t.Fatalf("expected tighter margin N (%d) > looser margin N (%d)",
			res.RequiredRootsPerArm, looseRes.RequiredRootsPerArm)
	}

	// Invalid inputs fail closed.
	badCfg := cfg
	badCfg.BaselineAcceptance = 0
	if _, err := EstimatePower(badCfg); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("expected ErrInvalidRecord for invalid baseline_acceptance, got %v", err)
	}
}

func TestCohortVerdict_AllFourOutcomesAndCallMetered(t *testing.T) {
	cleanScore := ScorecardMetrics{
		AssignedRoots:         40,
		Gen1AcceptedRoots:     38,
		EventualAcceptedRoots: 39,
		Reliability: ReliabilityLatencyScorecard{
			DecisionWarmP95Us: 180.0,
		},
	}
	strongContrast := ContrastResult{
		MatchedBlocks:                40,
		TokenRatioDefined:            true,
		TokenReductionPoint:          0.42,
		TokenReductionOneSidedLower:  0.35,
		TokenReductionOneSidedUpper:  0.48,
		CostRatioDefined:             true,
		CostReductionPoint:           0.26,
		CostReductionOneSidedLower:   0.20,
		CostReductionOneSidedUpper:   0.32,
		Gen1AccDiffOneSidedLower:     -0.005,
		Gen1AccDiffOneSidedUpper:     0.02,
		EventualAccDiffOneSidedLower: -0.004,
		EventualAccDiffOneSidedUpper: 0.02,
		LatencyP95RatioOneSidedLower: 0.94,
		LatencyP95RatioOneSidedUpper: 1.02,
	}

	// 1) promote
	vPromote := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:           "cohort_tok",
		Metering:           MeteringToken,
		MinRootsPerCohort:  20,
		TreatmentScorecard: cleanScore,
		ReferenceScorecard: cleanScore,
		PrimaryContrast:    strongContrast,
	})
	if vPromote.Verdict != VerdictPromote {
		t.Fatalf("expected VerdictPromote, got %s (%v)", vPromote.Verdict, vPromote.Reasons)
	}

	// 2) retain_deterministic (learned specialist fails to beat deterministic baseline)
	vRetain := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:               "cohort_tok",
		Metering:               MeteringToken,
		MinRootsPerCohort:      20,
		TreatmentScorecard:     cleanScore,
		ReferenceScorecard:     cleanScore,
		PrimaryContrast:        strongContrast,
		LearnedCompared:        true,
		LearnedBeatsDet:        false,
		DeterministicClearsAll: true,
	})
	if vRetain.Verdict != VerdictRetainDeterministic {
		t.Fatalf("expected VerdictRetainDeterministic, got %s (%v)", vRetain.Verdict, vRetain.Reasons)
	}

	// 3a) reject on hard invariant violation even with strong savings
	badInvScore := cleanScore
	badInvScore.HardInvariants.LostPins = 1
	vRejectInv := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:           "cohort_tok",
		Metering:           MeteringToken,
		MinRootsPerCohort:  20,
		TreatmentScorecard: badInvScore,
		ReferenceScorecard: cleanScore,
		PrimaryContrast:    strongContrast,
	})
	if vRejectInv.Verdict != VerdictReject || vRejectInv.HardInvariantsOK {
		t.Fatalf("expected VerdictReject on lost pin, got %+v", vRejectInv)
	}

	// 3b) reject on warm resident decision p95 >= 1ms
	slowResScore := cleanScore
	slowResScore.Reliability.DecisionWarmP95Us = 1250.0
	vRejectSlow := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:           "cohort_tok",
		Metering:           MeteringToken,
		MinRootsPerCohort:  20,
		TreatmentScorecard: slowResScore,
		ReferenceScorecard: cleanScore,
		PrimaryContrast:    strongContrast,
	})
	if vRejectSlow.Verdict != VerdictReject {
		t.Fatalf("expected VerdictReject on slow resident p95, got %+v", vRejectSlow)
	}

	// 3c) reject on decisive quality regression
	badQual := strongContrast
	badQual.EventualAccDiffOneSidedLower = -0.06
	badQual.EventualAccDiffOneSidedUpper = -0.02
	vRejectQual := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:           "cohort_tok",
		Metering:           MeteringToken,
		MinRootsPerCohort:  20,
		TreatmentScorecard: cleanScore,
		ReferenceScorecard: cleanScore,
		PrimaryContrast:    badQual,
	})
	if vRejectQual.Verdict != VerdictReject {
		t.Fatalf("expected VerdictReject on decisive quality regression, got %+v", vRejectQual)
	}

	// 4a) insufficient_evidence on sparse sample
	sparseContrast := strongContrast
	sparseContrast.MatchedBlocks = 5
	vSparse := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:           "cohort_tok",
		Metering:           MeteringToken,
		MinRootsPerCohort:  20,
		TreatmentScorecard: cleanScore,
		ReferenceScorecard: cleanScore,
		PrimaryContrast:    sparseContrast,
	})
	if vSparse.Verdict != VerdictInsufficientEvidence {
		t.Fatalf("expected VerdictInsufficientEvidence on sparse sample, got %+v", vSparse)
	}

	// 4b) insufficient_evidence when CI straddles token gate
	straddle := strongContrast
	straddle.TokenReductionOneSidedLower = 0.24
	straddle.TokenReductionOneSidedUpper = 0.36
	vStraddle := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:           "cohort_tok",
		Metering:           MeteringToken,
		MinRootsPerCohort:  20,
		TreatmentScorecard: cleanScore,
		ReferenceScorecard: cleanScore,
		PrimaryContrast:    straddle,
	})
	if vStraddle.Verdict != VerdictInsufficientEvidence {
		t.Fatalf("expected VerdictInsufficientEvidence when CI straddles gate, got %+v", vStraddle)
	}

	// 5) Call-metered cohort clears via CallUnitReductionOneSidedLower without fictitious USD savings,
	// whereas MeteringUnknown never fabricates savings.
	callContrast := strongContrast
	callContrast.CostRatioDefined = false
	callContrast.CallUnitRatioDefined = true
	callContrast.CallUnitReductionOneSidedLower = 0.20
	vCall := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:                "cohort_call",
		Metering:                MeteringCall,
		MinRootsPerCohort:       20,
		CallUnitTargetReduction: 0.15,
		TreatmentScorecard:      cleanScore,
		ReferenceScorecard:      cleanScore,
		PrimaryContrast:         callContrast,
	})
	if vCall.Verdict != VerdictPromote {
		t.Fatalf("expected call-metered cohort with >=15%% call-unit reduction to clear, got %+v", vCall)
	}
	vUnknown := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:           "cohort_unknown",
		Metering:           MeteringUnknown,
		MinRootsPerCohort:  20,
		TreatmentScorecard: cleanScore,
		ReferenceScorecard: cleanScore,
		PrimaryContrast:    callContrast,
	})
	if vUnknown.Verdict != VerdictInsufficientEvidence {
		t.Fatalf("unknown metering cohort must never promote, got %+v", vUnknown)
	}

	// 6) DeterministicClearsAll must not be assumed true:
	// (a) deterministic fails gates + learned adds no gain -> NOT retain_deterministic.
	vDetFail := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:               "cohort_det_fail",
		Metering:               MeteringToken,
		MinRootsPerCohort:      20,
		TreatmentScorecard:     cleanScore,
		ReferenceScorecard:     cleanScore,
		PrimaryContrast:        straddle,
		LearnedCompared:        true,
		LearnedBeatsDet:        false,
		DeterministicClearsAll: false,
	})
	if vDetFail.Verdict == VerdictRetainDeterministic {
		t.Fatalf("must never return VerdictRetainDeterministic when deterministic policy fails gates: %+v", vDetFail)
	}
	// (b) learned treatment clears all gates while deterministic failed -> promote, not retain_deterministic.
	vLearnedOnly := EvaluateCohortVerdict(CohortVerdictInput{
		CohortID:               "cohort_learned_only",
		Metering:               MeteringToken,
		MinRootsPerCohort:      20,
		TreatmentScorecard:     cleanScore,
		ReferenceScorecard:     cleanScore,
		PrimaryContrast:        strongContrast,
		LearnedCompared:        true,
		LearnedBeatsDet:        false,
		DeterministicClearsAll: false,
	})
	if vLearnedOnly.Verdict != VerdictPromote {
		t.Fatalf("when DeterministicClearsAll is false and treatment clears all gates, expected VerdictPromote (not retain_deterministic), got %+v", vLearnedOnly)
	}
}

func TestHolmMultiplicity_OrderIndependenceAndStopRule(t *testing.T) {
	// Case A: alphabetical order != p-value order, and NO hypothesis clears alpha/2 = 0.025.
	// cohort_a_weak (p=0.40) comes before cohort_z_borderline (p=0.032).
	// Holm MUST rank cohort_z_borderline first (0.032 > 0.025 -> stop at R=0) so BOTH
	// cohorts receive conservative AdjustedAlpha = 0.025 (never unadjusted 0.05!).
	alphasA, holmA := HolmBoundAlphas([]float64{0.40, 0.032}, 0.05, MultiplicityHolm)
	if holmA[0].Rejected || holmA[1].Rejected {
		t.Fatalf("neither cohort should reject when min p=0.032 > 0.025: %+v", holmA)
	}
	if math.Abs(alphasA[0]-0.025) > 1e-12 || math.Abs(alphasA[1]-0.025) > 1e-12 {
		t.Fatalf("expected both non-rejected cohorts to use alpha/m=0.025, got %v", alphasA)
	}

	// Permuting input order must yield identical per-hypothesis adjusted alphas.
	alphasARev, _ := HolmBoundAlphas([]float64{0.032, 0.40}, 0.05, MultiplicityHolm)
	if math.Abs(alphasARev[0]-alphasA[1]) > 1e-12 || math.Abs(alphasARev[1]-alphasA[0]) > 1e-12 {
		t.Fatalf("HolmBoundAlphas not order-invariant: %v vs %v", alphasA, alphasARev)
	}

	// Case B: cohort_z_strong (p=0.002) comes SECOND alphabetically, clears alpha/2=0.025,
	// unlocking step 1 (alpha/1=0.05) for cohort_a_moderate (p=0.035).
	alphasB, holmB := HolmBoundAlphas([]float64{0.035, 0.002}, 0.05, MultiplicityHolm)
	if !holmB[1].Rejected || !holmB[0].Rejected {
		t.Fatalf("expected both to reject in Holm step-down: %+v", holmB)
	}
	if math.Abs(alphasB[1]-0.025) > 1e-12 || math.Abs(alphasB[0]-0.05) > 1e-12 {
		t.Fatalf("expected p=0.002 at 0.025 and p=0.035 at 0.05, got %v", alphasB)
	}

	// End-to-end RunFactorialExperiment test: swapping cohort IDs alphabetically must NOT
	// change either cohort's AdjustedAlpha (fixing the alphabetical-rank anticonservative bug).
	baseFixtures, _ := BuildSyntheticFixturePanel(20261220, 2)
	swappedFixtures := make([]SyntheticRootFixture, len(baseFixtures))
	for i, fx := range baseFixtures {
		cp := fx
		if fx.CohortID == "cohort_call_cli" {
			cp.CohortID = "cohort_zz_call"
		} else {
			cp.CohortID = "cohort_aa_token"
		}
		swappedFixtures[i] = cp
	}
	rep1, err := RunFactorialExperiment(ExperimentConfig{
		Seed: 77, BootstrapResamples: 150, Alpha: 0.05, Multiplicity: MultiplicityHolm,
		RunAblations: false, Fixtures: baseFixtures,
	})
	if err != nil {
		t.Fatalf("RunFactorialExperiment(base): %v", err)
	}
	rep2, err := RunFactorialExperiment(ExperimentConfig{
		Seed: 77, BootstrapResamples: 150, Alpha: 0.05, Multiplicity: MultiplicityHolm,
		RunAblations: false, Fixtures: swappedFixtures,
	})
	if err != nil {
		t.Fatalf("RunFactorialExperiment(swapped): %v", err)
	}
	alphaByMetering := func(r FactorialExperimentReport) map[MeteringClass]float64 {
		m := make(map[MeteringClass]float64)
		for _, c := range r.Cohorts {
			m[c.Metering] = c.PrimaryContrast.AdjustedAlpha
		}
		return m
	}
	a1 := alphaByMetering(rep1)
	a2 := alphaByMetering(rep2)
	if math.Abs(a1[MeteringToken]-a2[MeteringToken]) > 1e-12 || math.Abs(a1[MeteringCall]-a2[MeteringCall]) > 1e-12 {
		t.Fatalf("cohort Holm AdjustedAlpha depended on alphabetical cohort order: base=%v swapped=%v", a1, a2)
	}
	// Specifically, if token cohort is the smaller p-value (step 0), it must use <= alpha/2 = 0.025, NEVER unadjusted 0.05!
	if a1[MeteringToken] > 0.025+1e-12 {
		t.Fatalf("token cohort with Holm m=2 must use adjusted alpha <= 0.025 at step 0, got %v", a1[MeteringToken])
	}
}

func TestLearnedAblation_ExercisesAllFourSpecialistsAndAppliesDecisions(t *testing.T) {
	fixtures, _ := BuildSyntheticFixturePanel(20261220, 2)

	// Run 1: Arbiter vetoes joint transitions (preferJoint=false) AND Restore abstains (restoreNow=false).
	vetoHooks := &SpecialistAdviceHooks{
		ModelRevision: "test_learned_veto_v1",
		Admission: func(kind AdmissionKind, rawTokens, elasticTarget int64, recoverable bool) (bool, float64) {
			return rawTokens >= 6000 && recoverable, 0.90
		},
		Value: func(feats ContextBlockFeatures) BlockValueScore {
			return (DeterministicValueScorer{MinCertainty: 0.50}).ScoreBlock(feats)
		},
		Restore: func(missCount int, explicit, authorized, exact bool) (bool, float64) {
			return false, 0.90 // confident abstention
		},
		Arbiter: func(armMaskBits int, allowM, allowC, allowA bool, breakEvenRatio float64) (bool, float64) {
			return false, 0.90 // confident veto of joint transition
		},
	}
	repVeto, err := RunFactorialExperiment(ExperimentConfig{
		Seed: 20261220, BootstrapResamples: 100, RunAblations: true,
		SpecialistHooks: vetoHooks, Fixtures: fixtures,
	})
	if err != nil {
		t.Fatalf("RunFactorialExperiment(vetoHooks): %v", err)
	}

	// Run 2: Arbiter prefers joint transitions AND Restore approves proactive restores.
	allowHooks := &SpecialistAdviceHooks{
		ModelRevision: "test_learned_allow_v1",
		Admission:     vetoHooks.Admission,
		Value:         vetoHooks.Value,
		Restore: func(missCount int, explicit, authorized, exact bool) (bool, float64) {
			return true, 0.90
		},
		Arbiter: func(armMaskBits int, allowM, allowC, allowA bool, breakEvenRatio float64) (bool, float64) {
			return true, 0.90
		},
	}
	repAllow, err := RunFactorialExperiment(ExperimentConfig{
		Seed: 20261220, BootstrapResamples: 100, RunAblations: true,
		SpecialistHooks: allowHooks, Fixtures: fixtures,
	})
	if err != nil {
		t.Fatalf("RunFactorialExperiment(allowHooks): %v", err)
	}

	findLearned := func(rep FactorialExperimentReport) AblationComparison {
		for _, ab := range rep.Ablations {
			if ab.Name == "learned_vs_deterministic" {
				return ab
			}
		}
		t.Fatalf("missing learned_vs_deterministic ablation")
		return AblationComparison{}
	}
	abVeto := findLearned(repVeto)
	abAllow := findLearned(repAllow)

	if abVeto.SpecialistTelemetry == nil || abAllow.SpecialistTelemetry == nil {
		t.Fatalf("expected non-nil SpecialistTelemetry on learned_vs_deterministic")
	}
	// Verify ALL 4 specialist hooks were actually invoked.
	st := abVeto.SpecialistTelemetry
	if st.AdmissionCalls == 0 || st.ValueCalls == 0 || st.RestoreCalls == 0 || st.ArbiterCalls == 0 {
		t.Fatalf("expected all 4 specialist hooks invoked (>0), got %+v", st)
	}
	// Verify Arbiter veto actually overrode JointTransition decisions.
	if st.ArbiterOverrides == 0 {
		t.Fatalf("expected Arbiter veto (preferJoint=false, conf=0.90) to override at least one JointTransition, got %+v", st)
	}
	// Verify Restore abstention actually suppressed restores and recorded missing-context regret.
	if st.RestoreAbstentions == 0 || abVeto.TreatmentMetrics.EvictionRegret.MissingContextFailures == 0 {
		t.Fatalf("expected Restore abstention to suppress restores and record MissingContextFailures: stats=%+v regret=%+v",
			st, abVeto.TreatmentMetrics.EvictionRegret)
	}
	if abAllow.SpecialistTelemetry.RestoreAbstentions != 0 || abAllow.TreatmentMetrics.EvictionRegret.MissingContextFailures != 0 {
		t.Fatalf("expected Restore approval to avoid abstentions/missing-context failures: stats=%+v regret=%+v",
			abAllow.SpecialistTelemetry, abAllow.TreatmentMetrics.EvictionRegret)
	}
	if abAllow.TreatmentMetrics.Admission.ExpansionRequests <= abVeto.TreatmentMetrics.Admission.ExpansionRequests {
		t.Fatalf("expected Restore approval expansions (%d) > Restore abstention expansions (%d)",
			abAllow.TreatmentMetrics.Admission.ExpansionRequests, abVeto.TreatmentMetrics.Admission.ExpansionRequests)
	}

	// Verify call-metered cohort (where deterministic does NOT clear all gates) never emits retain_deterministic.
	for _, c := range repVeto.Cohorts {
		if c.Metering == MeteringCall && c.Verdict.Verdict == VerdictRetainDeterministic {
			t.Fatalf("call-metered cohort failed deterministic gates and must NOT emit retain_deterministic: %+v", c.Verdict)
		}
	}
}
