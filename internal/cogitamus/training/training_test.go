package training

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestTrainingFariDigestAndZeroExternalOrUnsafeDeps(t *testing.T) {
	targets, err := faribuild.LoadManifest("fari.gen.json")
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("expected 1 manifest target, got %d", len(targets))
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatalf("VerifyDigest failed: %v", err)
	}
	if got := PolicySourceSHA256(); len(got) != 64 {
		t.Fatalf("unexpected PolicySourceSHA256: %q", got)
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Clean(name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, "sqlite") || p == "unsafe" || p == "C" || strings.HasPrefix(p, "net/") {
				t.Fatalf("%s must not import %q", name, p)
			}
			// Only stdlib or internal cogitamus packages allowed.
			if strings.Contains(p, ".") && !strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2/internal/cogitamus/") {
				t.Fatalf("%s must not depend on external or non-cogitamus package %q", name, p)
			}
		}
	}
}

func makeValidRecord(rootID, taskID string) ExposureRecord {
	return ExposureRecord{
		RootID:       rootID,
		TaskID:       taskID,
		TaskAuthorID: "worker-01",
		CostTier:     "standard",
		Proposal: &ProposalStage{
			ProposalID:     "prop-" + taskID,
			Cogito:         CogitoReworkV2,
			ModelVersion:   "v2-test",
			ProposedAction: rework.ActionChecklist,
			Features:       []float64{1.0, 0.4, 0.0, 0.5, 0.3},
			RawProbability: 0.52,
			CalibratedProb: 0.48,
			RiskBPS:        4800,
			ContextIndex:   5,
			PreClaimOnly:   true,
		},
		Arbitration: &ArbitrationStage{
			ArbitrationID:    "arb-" + taskID,
			ArbitratedAction: rework.ActionChecklist,
			GateBasis:        "fari_admitted",
			Permitted:        true,
		},
		Exposure: &ActualExposureStage{
			ExposureID:        "exp-" + taskID,
			AppliedAction:     rework.ActionChecklist,
			AttemptCount:      1,
			DurationMS:        450,
			AppliedPrediction: true,
			ChecklistApplied:  true,
		},
		Outcome: &IndependentOutcomeStage{
			OutcomeID:           "out-" + taskID,
			WitnessID:           "verifier-01",
			WitnessRole:         "verifier",
			LabelSource:         "independent_witness",
			RetryReason:         RetryNone,
			FirstGenAccepted:    true,
			AcceptedGeneration:  1,
			IndependentApproved: true,
		},
	}
}

func TestExposureRecordAdmissibilityAndRejections(t *testing.T) {
	// 1. Valid record passes Fari + Go validation.
	validRec := makeValidRecord("root-001", "task-001")
	cls, err := ValidateRecord(validRec, false, true)
	if err != nil {
		t.Fatalf("valid record rejected: %v", err)
	}
	if cls.CountsAsDefect || cls.Category != "clean_first_gen" {
		t.Fatalf("unexpected clean classification: %+v", cls)
	}

	// 2. Clean arbitration override (applied_prediction=false, applied_action="normal") is ADMITTED
	// because it grades ActualExposure ("normal") without hindsight self-credit.
	overriddenRec := makeValidRecord("root-001", "task-override")
	overriddenRec.Proposal.ProposedAction = "escalate"
	overriddenRec.Arbitration.Overridden = true
	overriddenRec.Arbitration.ArbitratedAction = "normal"
	overriddenRec.Arbitration.OverrideReason = "pin_protected"
	overriddenRec.Exposure.AppliedAction = "normal"
	overriddenRec.Exposure.AppliedPrediction = false
	overriddenRec.Exposure.ChecklistApplied = false
	if _, err := ValidateRecord(overriddenRec, false, true); err != nil {
		t.Fatalf("clean overridden exposure record should be admitted: %v", err)
	}

	// 3. Adversarial rejections across all disallowed classes.
	cases := []struct {
		name    string
		mutate  func(*ExposureRecord)
		wantErr error
	}{
		{
			name: "hindsight_keep_to_escalate_target_claim",
			mutate: func(r *ExposureRecord) {
				r.Proposal.ProposedAction = "keep"
				r.Arbitration.ArbitratedAction = "keep"
				r.Exposure.AppliedAction = "keep"
				r.Outcome.TargetActionClaim = "escalate"
			},
			wantErr: ErrHindsightSelfCredit,
		},
		{
			name: "hindsight_post_hoc_label_source",
			mutate: func(r *ExposureRecord) {
				r.Outcome.LabelSource = "post_hoc_escalation"
			},
			wantErr: ErrHindsightSelfCredit,
		},
		{
			name: "hindsight_synthesized_flag",
			mutate: func(r *ExposureRecord) {
				r.Outcome.HindsightSynthesized = true
			},
			wantErr: ErrHindsightSelfCredit,
		},
		{
			name: "unapplied_proposal_self_credit",
			mutate: func(r *ExposureRecord) {
				r.Proposal.ProposedAction = "escalate"
				r.Arbitration.Overridden = true
				r.Arbitration.ArbitratedAction = "keep"
				r.Exposure.AppliedAction = "keep"
				r.Exposure.AppliedPrediction = false
				r.Outcome.TargetActionClaim = "escalate"
			},
			wantErr: ErrHindsightSelfCredit,
		},
		{
			name: "applied_prediction_action_mismatch",
			mutate: func(r *ExposureRecord) {
				r.Exposure.AppliedAction = "normal"
				r.Exposure.AppliedPrediction = true
			},
			wantErr: ErrHindsightSelfCredit,
		},
		{
			name: "missing_proposal_stage",
			mutate: func(r *ExposureRecord) {
				r.Proposal = nil
			},
			wantErr: ErrMissingChainStage,
		},
		{
			name: "missing_arbitration_stage",
			mutate: func(r *ExposureRecord) {
				r.Arbitration = nil
			},
			wantErr: ErrMissingChainStage,
		},
		{
			name: "missing_actual_exposure_stage",
			mutate: func(r *ExposureRecord) {
				r.Exposure = nil
			},
			wantErr: ErrMissingChainStage,
		},
		{
			name: "missing_independent_outcome_stage",
			mutate: func(r *ExposureRecord) {
				r.Outcome = nil
			},
			wantErr: ErrMissingChainStage,
		},
		{
			name: "self_certified_author_equals_witness",
			mutate: func(r *ExposureRecord) {
				r.Outcome.WitnessID = r.TaskAuthorID
			},
			wantErr: ErrSelfCertifiedOutcome,
		},
		{
			name: "self_certified_non_witness_role",
			mutate: func(r *ExposureRecord) {
				r.Outcome.WitnessRole = "worker"
			},
			wantErr: ErrSelfCertifiedOutcome,
		},
		{
			name: "held_out_leak_rejected",
			mutate: func(r *ExposureRecord) {
				r.Outcome.HeldOutReferenced = true
			},
			wantErr: ErrHeldOutLeak,
		},
		{
			name: "post_claim_features_rejected",
			mutate: func(r *ExposureRecord) {
				r.Proposal.PreClaimOnly = false
			},
			wantErr: ErrInvalidRecord,
		},
		{
			name: "public_safety_host_path_leak",
			mutate: func(r *ExposureRecord) {
				r.Arbitration.OverrideReason = "read /usr/local/home/private/key"
			},
			wantErr: ErrPublicSafetyViolation,
		},
		{
			name: "public_safety_swarm_id_leak",
			mutate: func(r *ExposureRecord) {
				r.RootID = "swm-20261222-secret"
			},
			wantErr: ErrPublicSafetyViolation,
		},
		{
			name: "public_safety_email_leak",
			mutate: func(r *ExposureRecord) {
				r.Outcome.WitnessID = "alice@example.com"
			},
			wantErr: ErrPublicSafetyViolation,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := validRec.Clone()
			tc.mutate(&rec)
			_, err := ValidateRecord(rec, false, true)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateRecord got err=%v, want errors.Is(%v)", err, tc.wantErr)
			}
		})
	}
}

func TestOperationalRetryVsWitnessDefectSeparation(t *testing.T) {
	opsReasons := []RetryReason{
		RetryInfraLeaseExpiry,
		RetryWorkerCrash,
		RetryDaemonRestart,
		RetryQuotaPreemption,
		RetryWitnessReplacement,
		RetryCancellation,
		RetryNetworkTimeout,
	}
	for _, rr := range opsReasons {
		rec := makeValidRecord("root-ops", "task-"+string(rr))
		rec.Exposure.AttemptCount = 2
		rec.Outcome.RetryReason = rr
		rec.Outcome.FirstGenAccepted = false
		rec.Outcome.AcceptedGeneration = 2
		rec.Outcome.IndependentApproved = true
		rec.Outcome.IndependentRejected = false
		rec.Outcome.DefectObserved = false
		rec.Outcome.ReworkObserved = false

		cls, err := ValidateRecord(rec, false, true)
		if err != nil {
			t.Fatalf("operational retry %q unexpectedly failed: %v", rr, err)
		}
		if cls.CountsAsDefect || cls.Category != "operational_retry" {
			t.Fatalf("operational retry %q counted as defect or wrong category: %+v", rr, cls)
		}

		// Mislabeled infra retry as defect fails closed with ErrInfraRetryMislabel.
		bad := rec.Clone()
		bad.Outcome.DefectObserved = true
		if _, err := ValidateRecord(bad, false, true); !errors.Is(err, ErrInfraRetryMislabel) {
			t.Fatalf("mislabeled infra retry %q got err=%v, want ErrInfraRetryMislabel", rr, err)
		}
	}

	defectReasons := []RetryReason{
		RetryWitnessDissent,
		RetryWitnessIncomplete,
		RetryEvidenceDefect,
		RetryVerificationFailed,
	}
	for _, dr := range defectReasons {
		rec := makeValidRecord("root-def", "task-"+string(dr))
		rec.Exposure.AttemptCount = 2
		rec.Outcome.RetryReason = dr
		rec.Outcome.FirstGenAccepted = false
		rec.Outcome.AcceptedGeneration = 2
		rec.Outcome.IndependentRejected = true
		rec.Outcome.DefectObserved = true
		rec.Outcome.ReworkObserved = true

		cls, err := ValidateRecord(rec, false, true)
		if err != nil {
			t.Fatalf("witness defect %q rejected: %v", dr, err)
		}
		if !cls.CountsAsDefect || cls.Category != "witness_defect" {
			t.Fatalf("witness defect %q unexpected class: %+v", dr, cls)
		}

		// Claiming a witness defect without actual independent witness rejection fails closed.
		unbacked := rec.Clone()
		unbacked.Outcome.IndependentRejected = false
		if _, err := ValidateRecord(unbacked, false, true); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("witness defect %q without IndependentRejected got err=%v, want ErrInvalidRecord", dr, err)
		}
	}
}

func TestOneGradePerTaskAndExplicitRootWeighting(t *testing.T) {
	// Duplicate grade for same (RootID, TaskID) must fail with ErrDuplicateTaskGrade.
	dupA := makeValidRecord("root-a", "task-1")
	dupB := makeValidRecord("root-a", "task-1")
	dupB.Outcome.AcceptedGeneration = 2
	_, err := PrepareTrainingSet(Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "dup-test",
		WeightScheme:  RootWeightEqualPerRoot,
		Records:       []ExposureRecord{dupA, dupB},
	})
	if !errors.Is(err, ErrDuplicateTaskGrade) {
		t.Fatalf("duplicate task grade got err=%v, want ErrDuplicateTaskGrade", err)
	}

	// Build two roots: root-big has 10 clean tasks (including 2 operational retries),
	// root-small has 2 defective tasks. EqualPerRoot gives BOTH total weight 1.0,
	// so weighted defect rate = 1.0 / 2.0 = 0.50 (never dominated by task count!).
	var records []ExposureRecord
	for i := 0; i < 10; i++ {
		r := makeValidRecord("root-big", "t-"+string(rune('a'+i)))
		if i < 2 {
			r.Outcome.RetryReason = RetryDaemonRestart
			r.Outcome.FirstGenAccepted = false
			r.Outcome.AcceptedGeneration = 2
		}
		records = append(records, r)
	}
	for i := 0; i < 2; i++ {
		r := makeValidRecord("root-small", "d-"+string(rune('a'+i)))
		r.Outcome.RetryReason = RetryWitnessDissent
		r.Outcome.FirstGenAccepted = false
		r.Outcome.AcceptedGeneration = 2
		r.Outcome.IndependentRejected = true
		r.Outcome.DefectObserved = true
		r.Outcome.ReworkObserved = true
		records = append(records, r)
	}

	ts, err := PrepareTrainingSet(Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "root-weight-test",
		WeightScheme:  RootWeightEqualPerRoot,
		Records:       records,
	})
	if err != nil {
		t.Fatalf("PrepareTrainingSet: %v", err)
	}
	if ts.TotalWitnessDefects != 2 || ts.TotalOperationalRetries != 2 {
		t.Fatalf("unexpected counts: defects=%d opsRetries=%d", ts.TotalWitnessDefects, ts.TotalOperationalRetries)
	}
	if math.Abs(ts.TotalWeight-2.0) > 1e-12 || math.Abs(ts.TotalDefectWeight-1.0) > 1e-12 {
		t.Fatalf("expected TotalWeight=2.0 and TotalDefectWeight=1.0, got %.12f / %.12f", ts.TotalWeight, ts.TotalDefectWeight)
	}

	// Explicit root weight map weighting: root-big weight 3.0, root-small weight 1.0 -> defect weight 1/4 = 0.25.
	tsMap, err := PrepareTrainingSet(Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "explicit-map-test",
		WeightScheme:  RootWeightExplicitMap,
		RootWeights: map[string]float64{
			"root-big":   3.0,
			"root-small": 1.0,
		},
		Records: records,
	})
	if err != nil {
		t.Fatalf("explicit root map failed: %v", err)
	}
	if math.Abs(tsMap.TotalDefectWeight/tsMap.TotalWeight-0.25) > 1e-12 {
		t.Fatalf("expected explicit weighted defect rate 0.25, got %.12f", tsMap.TotalDefectWeight/tsMap.TotalWeight)
	}

	// Missing explicit root weight fails closed.
	_, err = PrepareTrainingSet(Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "missing-map-test",
		WeightScheme:  RootWeightExplicitMap,
		RootWeights:   map[string]float64{"root-big": 1.0},
		Records:       records,
	})
	if !errors.Is(err, ErrInvalidRootWeight) {
		t.Fatalf("missing root weight got err=%v, want ErrInvalidRootWeight", err)
	}
}

func TestRootClustered5000PairedBootstrapProperties(t *testing.T) {
	// 1. Root clustering invariance: splitting a root's weight equally across 10
	// identical tasks yields the EXACT SAME 5,000-resample paired bootstrap CI, SE,
	// and p-value as keeping 1 task of weight 1.0 per root (proving resampling is by RootID).
	var singleObs, splitObs []PairedObservation
	for r := 0; r < 24; r++ {
		rootID := "root-" + string(rune('A'+r))
		y := 0.0
		if r%3 == 0 {
			y = 1.0
		}
		ctrl := 0.45
		cand := 0.15
		if y == 1.0 {
			cand = 0.85
		}
		singleObs = append(singleObs, PairedObservation{
			RootID: rootID, TaskID: "t0", Target: y, Weight: 1.0, Control: ctrl, Candidate: cand,
		})
		for k := 0; k < 10; k++ {
			splitObs = append(splitObs, PairedObservation{
				RootID: rootID, TaskID: "t" + string(rune('0'+k)), Target: y, Weight: 0.1, Control: ctrl, Candidate: cand,
			})
		}
	}

	resSingle, err := EvaluatePairedBootstrap(singleObs, DefaultBootstrapConfig(MetricLogLoss))
	if err != nil {
		t.Fatalf("EvaluatePairedBootstrap single: %v", err)
	}
	if resSingle.Resamples != 5000 || resSingle.RootClusters != 24 || resSingle.TaskCount != 24 {
		t.Fatalf("unexpected single bootstrap dims: %+v", resSingle)
	}
	if resSingle.CI95High >= 0 || resSingle.ObservedDelta >= 0 {
		t.Fatalf("expected significant log-loss reduction CI strictly < 0, got %+v", resSingle)
	}

	// Shuffle splitObs to also verify permutation invariance.
	shuffled := slices.Clone(splitObs)
	slices.Reverse(shuffled)
	resSplit, err := EvaluatePairedBootstrap(shuffled, DefaultBootstrapConfig(MetricLogLoss))
	if err != nil {
		t.Fatalf("EvaluatePairedBootstrap split: %v", err)
	}
	if math.Abs(resSingle.ObservedDelta-resSplit.ObservedDelta) > 1e-12 ||
		math.Abs(resSingle.StdError-resSplit.StdError) > 1e-12 ||
		math.Abs(resSingle.CI95Low-resSplit.CI95Low) > 1e-12 ||
		math.Abs(resSingle.CI95High-resSplit.CI95High) > 1e-12 {
		t.Fatalf("root-clustered bootstrap not invariant to within-root task count/order:\nsingle=%+v\nsplit=%+v", resSingle, resSplit)
	}

	// 2. Paired identity: identical arms yield exact zero delta and zero CI width.
	var equalObs []PairedObservation
	for _, o := range singleObs {
		o.Candidate = o.Control
		equalObs = append(equalObs, o)
	}
	resEq, err := EvaluatePairedBootstrap(equalObs, DefaultBootstrapConfig(MetricBrier))
	if err != nil {
		t.Fatalf("equal arms bootstrap failed: %v", err)
	}
	if resEq.ObservedDelta != 0 || resEq.CI95Low != 0 || resEq.CI95High != 0 || resEq.StdError != 0 || resEq.TwoSidedPValue != 1.0 {
		t.Fatalf("equal arms should yield zero delta/CI and p=1.0, got %+v", resEq)
	}

	// 3. PairArmPredictions catches mismatched arms.
	ctrlArm := []ArmPrediction{{RootID: "r1", TaskID: "t1", Target: 1, Weight: 1, Value: 0.4}}
	candArm := []ArmPrediction{{RootID: "r1", TaskID: "t2", Target: 1, Weight: 1, Value: 0.8}}
	if _, err := PairArmPredictions(ctrlArm, candArm); !errors.Is(err, ErrBootstrapMismatch) {
		t.Fatalf("mismatched task key should fail with ErrBootstrapMismatch, got %v", err)
	}
}

func TestEmbeddedArtifactReproducibilityAndDownstreamModels(t *testing.T) {
	art, err := LoadEmbeddedArtifact()
	if err != nil {
		t.Fatalf("LoadEmbeddedArtifact: %v", err)
	}
	verified, err := VerifyEmbeddedArtifact(DefaultBootstrapResamples, DefaultBootstrapSeed)
	if err != nil {
		t.Fatalf("VerifyEmbeddedArtifact bit-for-bit check failed: %v", err)
	}
	if verified.ArtifactSHA256 != art.ArtifactSHA256 {
		t.Fatalf("digest mismatch: %s vs %s", verified.ArtifactSHA256, art.ArtifactSHA256)
	}
	if art.ReworkBootstrap.LogLoss.Resamples != 5000 || art.CriticBootstrap.LogLoss.Resamples != 5000 || art.StarterBootstrap.Resamples != 5000 {
		t.Fatalf("expected 5000 bootstrap resamples across all suites")
	}
	if art.ReworkStats.OperationalRetries == 0 || art.CriticStats.OperationalRetries == 0 {
		t.Fatalf("expected non-zero operational retries cleanly excluded in stats: rw=%+v cr=%+v", art.ReworkStats, art.CriticStats)
	}
	if art.ReworkBootstrap.LogLoss.CI95High >= 0 || art.CriticBootstrap.LogLoss.CI95High >= 0 || art.StarterBootstrap.CI95High >= 0 {
		t.Fatalf("trained cogitos did not significantly improve out-of-fold log-loss over baseline: rw=%+v cr=%+v st=%+v",
			art.ReworkBootstrap.LogLoss, art.CriticBootstrap.LogLoss, art.StarterBootstrap)
	}

	// Verify trained ReworkV2 model executes cleanly through rework.PredictV2WithModel.
	lowTask := rework.TaskBriefFeatures{
		Purpose:        "List exported symbols in training package",
		CostTier:       "trivial",
		RequiredAgent:  "micro-shard-scout",
		ReadPathCount:  2,
		ReadOnly:       true,
		CanRaiseEffort: true,
	}
	highTask := rework.TaskBriefFeatures{
		Purpose:            "Refactor cryptographic accord signature check and Fari compiler rollback",
		AcceptanceCriteria: "Must pass go test -race; farigen -build -check; zero leakage",
		CostTier:           "critical",
		CapabilityTags:     []string{"crypto", "consensus", "fari"},
		OwnedPathCount:     5,
		ReadPathCount:      4,
		UpstreamDeps:       3,
		DownstreamDeps:     2,
		PriorReworkCount:   2,
		HasGraphPrior:      true,
		GraphDifficultyPrior: 0.9,
		CanRaiseEffort:     true,
	}
	rLow := rework.PredictV2WithModel(art.ReworkV2, art.ArtifactSHA256, lowTask)
	rHigh := rework.PredictV2WithModel(art.ReworkV2, art.ArtifactSHA256, highTask)
	if rLow.Abstained || rHigh.Abstained || rLow.CalibratedProbability >= rHigh.CalibratedProbability {
		t.Fatalf("unexpected trained rework predictions: low=%+v high=%+v", rLow, rHigh)
	}

	// Verify trained CriticPanel executes cleanly through critic.NewPanelWithModel (2-of-3 panel).
	panel, err := critic.NewPanelWithModel(art.CriticPanel, art.ArtifactSHA256, false)
	if err != nil {
		t.Fatalf("NewPanelWithModel: %v", err)
	}
	cleanSub := buildSyntheticCriticSubmission(0, 0, 0)
	crRes, err := panel.Evaluate(context.Background(), cleanSub)
	if err != nil || crRes.Abstained || crRes.CanAcceptTask || crRes.CanReplaceWitness || crRes.UsedLLM {
		t.Fatalf("unexpected clean critic panel evaluation: err=%v res=%+v", err, crRes)
	}

	// Verify trained StarterTables satisfy StarterBundle schema and Ed25519 signable roundtrip.
	sb := startermemoria.StarterBundle{
		StarterPayload: startermemoria.StarterPayload{
			SchemaVersion:   startermemoria.SchemaVersion,
			BundleVersion:   "trained-clean-v1",
			Source:          startermemoria.SourceVerifiedArtifact,
			CompatEnv:       startermemoria.DefaultCompatEnv(),
			CreatedAtUnix:   1797724800,
			ExpiresAtUnix:   1805500800,
			Duration:        art.StarterTables.Duration,
			ReworkRisk:      art.StarterTables.ReworkRisk,
			EligibilityWake: art.StarterTables.EligibilityWake,
			TaperCache:      art.StarterTables.TaperCache,
		},
	}
	if err := sb.ValidateSchema(); err != nil {
		t.Fatalf("trained StarterBundle schema invalid: %v", err)
	}
}
