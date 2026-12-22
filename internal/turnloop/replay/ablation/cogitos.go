package ablation

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

func runTargetedCogitosAblation(ctx context.Context, cfg Config) (TargetedCogitosReport, error) {
	// Keep training reference strictly separate from runtime replay evaluation below.
	art, err := training.TrainCleanTargetedCogitos(cfg.Resamples, cfg.Seed)
	if err != nil {
		return TargetedCogitosReport{}, fmt.Errorf("TrainCleanTargetedCogitos: %w", err)
	}

	rwRep, err := evaluateReworkV2Separation(cfg)
	if err != nil {
		return TargetedCogitosReport{}, err
	}
	crRep, err := evaluateCriticPanelAblation(ctx, cfg)
	if err != nil {
		return TargetedCogitosReport{}, err
	}

	trainerRef := TrainerOOFReference{
		ArtifactSHA256:     art.ArtifactSHA256,
		BootstrapResamples: art.BootstrapResamples,
		ReworkStats:        art.ReworkStats,
		ReworkLogLoss:      art.ReworkBootstrap.LogLoss,
		ReworkBrier:        art.ReworkBootstrap.Brier,
		ReworkECE:          art.ReworkBootstrap.ECE,
		CriticStats:        art.CriticStats,
		CriticLogLoss:      art.CriticBootstrap.LogLoss,
		CriticBrier:        art.CriticBootstrap.Brier,
		CriticAccuracy:     art.CriticBootstrap.Accuracy,
	}

	return TargetedCogitosReport{
		ArtifactSHA256:   art.ArtifactSHA256,
		ReworkV2:         rwRep,
		Critic:           crRep,
		TrainerReference: trainerRef,
		Passed:           rwRep.Passed && crRep.Passed,
	}, nil
}

type reworkReplayCase struct {
	rootID   string
	taskID   string
	weight   float64
	target   float64
	features rework.TaskBriefFeatures
}

func buildReworkHeldOutCohort(seed uint64) []reworkReplayCase {
	const (
		numRoots     = 24
		tasksPerRoot = 8
	)
	rng := newSplitMix64(seed ^ 0x52574b32)
	weight := 1.0 / float64(tasksPerRoot)
	out := make([]reworkReplayCase, 0, numRoots*tasksPerRoot)

	type archetypeSpec struct {
		name     string
		trueProb float64
		build    func(variant int) rework.TaskBriefFeatures
	}

	archetypes := []archetypeSpec{
		{
			name:     "ro-recon",
			trueProb: 0.05,
			build: func(v int) rework.TaskBriefFeatures {
				return rework.TaskBriefFeatures{
					Purpose:        "Read exported interface names and constants across turnloop package",
					CostTier:       "trivial",
					RequiredAgent:  "micro-shard-scout",
					ReadPathCount:  2 + (v % 2),
					ReadOnly:       true,
					CanRaiseEffort: false,
				}
			},
		},
		{
			name:     "narrow-docs",
			trueProb: 0.07,
			build: func(v int) rework.TaskBriefFeatures {
				return rework.TaskBriefFeatures{
					Purpose:            "Update doc comments and typo fix in README",
					AcceptanceCriteria: "1) docs render cleanly 2) go vet ./pkg passes",
					CostTier:           "trivial",
					OwnedPathCount:     1,
					ReadPathCount:      1 + (v % 2),
					ReadOnly:           false,
					CanRaiseEffort:     false,
				}
			},
		},
		{
			name:     "local-config",
			trueProb: 0.12,
			build: func(v int) rework.TaskBriefFeatures {
				return rework.TaskBriefFeatures{
					Purpose:            "Add narrow flag validation helper and unit test",
					AcceptanceCriteria: "Must pass go test ./pkg and keep defaults stable",
					CostTier:           "trivial",
					OwnedPathCount:     1,
					ReadPathCount:      2,
					UpstreamDeps:       v % 2,
					DAGDepth:           1,
					ReadOnly:           false,
					CanRaiseEffort:     true,
				}
			},
		},
		{
			name:     "std-race-fix",
			trueProb: 0.48,
			build: func(v int) rework.TaskBriefFeatures {
				return rework.TaskBriefFeatures{
					Purpose:            "Fix race condition and nil dereference in scheduler boundary handling",
					AcceptanceCriteria: "Must pass go test -race and preserve existing API parity",
					CostTier:           "standard",
					OwnedPathCount:     2,
					ReadPathCount:      2 + (v % 2),
					UpstreamDeps:       1,
					DAGDepth:           2,
					ReadOnly:           false,
					CanRaiseEffort:     true,
				}
			},
		},
		{
			name:     "std-no-criteria",
			trueProb: 0.62,
			build: func(v int) rework.TaskBriefFeatures {
				return rework.TaskBriefFeatures{
					Purpose:        "Refactor shared queue batching and lock acquisition across dispatcher",
					CostTier:       "standard",
					CapabilityTags: []string{"concurrency"},
					OwnedPathCount: 3,
					ReadPathCount:  2,
					UpstreamDeps:   1 + (v % 2),
					DownstreamDeps: 1,
					DAGDepth:       3,
					ReadOnly:       false,
					CanRaiseEffort: true,
				}
			},
		},
		{
			name:     "std-prior-rework",
			trueProb: 0.74,
			build: func(v int) rework.TaskBriefFeatures {
				return rework.TaskBriefFeatures{
					Purpose:            "Repair flaky lease renewal timeout and outbox retry ordering",
					AcceptanceCriteria: "1) go test -race ./pkg passes 2) zero duplicate events",
					CostTier:           "standard",
					CapabilityTags:     []string{"concurrency", "recovery"},
					OwnedPathCount:     2 + (v % 2),
					ReadPathCount:      3,
					UpstreamDeps:       2,
					PriorReworkCount:   2,
					DAGDepth:           3,
					ReadOnly:           false,
					CanRaiseEffort:     true,
				}
			},
		},
		{
			name:     "complex-protocol",
			trueProb: 0.84,
			build: func(v int) rework.TaskBriefFeatures {
				return rework.TaskBriefFeatures{
					Purpose:              "Implement atomic rollback protocol, Fari policy compilation, and calibrated replay harness across coordinator state machine",
					AcceptanceCriteria:   "Must pass go test -race; farigen -check; deterministic sha256 digest parity; zero leakage",
					CostTier:             "complex",
					CapabilityTags:       []string{"concurrency", "fari", "protocol"},
					OwnedPathCount:       4,
					ReadPathCount:        3 + (v % 2),
					UpstreamDeps:         2,
					DownstreamDeps:       2,
					ContextRefCount:      2,
					DAGDepth:             4,
					HasGraphPrior:        true,
					GraphDifficultyPrior: 0.80,
					ReadOnly:             false,
					CanRaiseEffort:       true,
				}
			},
		},
		{
			name:     "critical-rollback",
			trueProb: 0.91,
			build: func(v int) rework.TaskBriefFeatures {
				return rework.TaskBriefFeatures{
					Purpose:              "Migrate multi-witness quorum consensus and encrypted storage ledger with zero-downtime recovery",
					AcceptanceCriteria:   "Must pass go test -race; farigen -build -check; TestNoInternalLeaks; zero SQLite in CLI",
					CostTier:             "critical",
					CapabilityTags:       []string{"consensus", "fari", "security"},
					OwnedPathCount:       5,
					ReadPathCount:        4,
					UpstreamDeps:         3,
					DownstreamDeps:       2 + (v % 2),
					ContextRefCount:      3,
					PriorReworkCount:     1,
					DAGDepth:             5,
					HasGraphPrior:        true,
					GraphDifficultyPrior: 0.88,
					ReadOnly:             false,
					CanRaiseEffort:       true,
				}
			},
		},
	}

	for r := 0; r < numRoots; r++ {
		rootID := fmt.Sprintf("rw-replay-root-%02d", r)
		for i, arch := range archetypes {
			target := 0.0
			if rng.float64() < arch.trueProb {
				target = 1.0
			}
			out = append(out, reworkReplayCase{
				rootID:   rootID,
				taskID:   fmt.Sprintf("%s-%02d-%02d", arch.name, r, i),
				weight:   weight,
				target:   target,
				features: arch.build(r + i),
			})
		}
	}
	return out
}

func evaluateReworkV2Separation(cfg Config) (ReworkV2SeparationReport, error) {
	rwModel := rework.DefaultModelV2()
	rwVersion := rework.VersionV2()
	if cfg.ReworkModel != nil {
		rwModel = *cfg.ReworkModel
		dig, err := rework.ModelV2Digest(rwModel)
		if err != nil {
			return ReworkV2SeparationReport{}, fmt.Errorf("ModelV2Digest(override): %w", err)
		}
		rwVersion = dig
	}

	type boundaryCase struct {
		name     string
		features rework.TaskBriefFeatures
		wantAct  string
	}
	cases := []boundaryCase{
		{
			name: "read_only_trivial_recon",
			features: rework.TaskBriefFeatures{
				Purpose:       "Read exported interface names across turnloop",
				CostTier:      "trivial",
				RequiredAgent: "micro-shard-scout",
				ReadPathCount: 2,
				ReadOnly:      true,
			},
			wantAct: rework.ActionNormal,
		},
		{
			name: "medium_risk_checklist_without_effort",
			features: rework.TaskBriefFeatures{
				Purpose:            "Fix race condition and nil dereference in scheduler boundary handling",
				AcceptanceCriteria: "Must pass go test -race and preserve existing API parity",
				CostTier:           "standard",
				OwnedPathCount:     2,
				ReadPathCount:      2,
				UpstreamDeps:       1,
				DAGDepth:           2,
				ReadOnly:           false,
				CanRaiseEffort:     true,
			},
			wantAct: rework.ActionChecklist,
		},
		{
			name: "high_risk_effort_capped_to_checklist_when_disabled",
			features: rework.TaskBriefFeatures{
				Purpose:              "Implement atomic rollback protocol, Fari policy compilation, and calibrated replay harness across coordinator state machine",
				AcceptanceCriteria:   "Must pass go test -race; farigen -check; deterministic sha256 digest parity; zero leakage",
				CostTier:             "complex",
				CapabilityTags:       []string{"concurrency", "fari", "protocol"},
				OwnedPathCount:       4,
				ReadPathCount:        3,
				UpstreamDeps:         2,
				DownstreamDeps:       2,
				ContextRefCount:      2,
				DAGDepth:             4,
				HasGraphPrior:        true,
				GraphDifficultyPrior: 0.8,
				ReadOnly:             false,
				CanRaiseEffort:       false,
			},
			wantAct: rework.ActionChecklist,
		},
		{
			name: "high_risk_mutating_checklist_and_effort",
			features: rework.TaskBriefFeatures{
				Purpose:              "Implement atomic rollback protocol, Fari policy compilation, and calibrated replay harness across coordinator state machine",
				AcceptanceCriteria:   "Must pass go test -race; farigen -check; deterministic sha256 digest parity; zero leakage",
				CostTier:             "complex",
				CapabilityTags:       []string{"concurrency", "fari", "protocol"},
				OwnedPathCount:       4,
				ReadPathCount:        3,
				UpstreamDeps:         2,
				DownstreamDeps:       2,
				ContextRefCount:      2,
				DAGDepth:             4,
				HasGraphPrior:        true,
				GraphDifficultyPrior: 0.8,
				ReadOnly:             false,
				CanRaiseEffort:       true,
			},
			wantAct: rework.ActionChecklistAndEffort,
		},
	}

	var (
		normalCnt, checklistCnt, effortCnt int
		medSep, capChecked, roChecked      bool
	)
	for _, bc := range cases {
		res := rework.PredictV2WithModel(rwModel, rwVersion, bc.features)
		if res.Abstained || res.Action != bc.wantAct {
			continue
		}
		switch res.Action {
		case rework.ActionNormal:
			normalCnt++
			if bc.name == "read_only_trivial_recon" && !res.ChecklistRecommended && !res.EffortRecommended {
				roChecked = true
			}
		case rework.ActionChecklist:
			checklistCnt++
			if bc.name == "medium_risk_checklist_without_effort" && res.ChecklistRecommended && !res.EffortRecommended {
				medSep = true
			}
			if bc.name == "high_risk_effort_capped_to_checklist_when_disabled" && res.ChecklistRecommended && !res.EffortRecommended {
				capChecked = true
			}
		case rework.ActionChecklistAndEffort:
			effortCnt++
		}
	}

	// Verify invalid StarterPrior fails closed on the prior without corrupting core prediction.
	badPriorFeat := cases[1].features
	badPriorFeat.StarterPrior = rework.StarterPrior{
		Context:  99, // invalid out-of-range context
		BaseRate: 0.85,
		Weight:   12.0,
		Valid:    true,
	}
	badRes := rework.PredictV2WithModel(rwModel, rwVersion, badPriorFeat)
	goodRes := rework.PredictV2WithModel(rwModel, rwVersion, cases[1].features)
	invalidPriorOK := badRes.PriorAbstained && !badRes.PriorApplied && !badRes.Abstained && badRes.RiskBPS == goodRes.RiskBPS

	// Evaluate the policy on the matched 24-root held-out replay cohort and bootstrap its own scores.
	cohort := buildReworkHeldOutCohort(cfg.Seed)
	totalW := 0.0
	posW := 0.0
	defectCount := 0
	rootSet := make(map[string]struct{}, 24)
	for _, c := range cohort {
		totalW += c.weight
		if c.target >= 0.5 {
			posW += c.weight
			defectCount++
		}
		rootSet[c.rootID] = struct{}{}
	}
	baseRate := clampUnitProb(posW / totalW)

	var (
		cohortNormal, cohortChecklist, cohortEffort int
		noEffortGated                               int
	)
	obsVsBase := make([]training.PairedObservation, 0, len(cohort))
	for _, c := range cohort {
		res := rework.PredictV2WithModel(rwModel, rwVersion, c.features)
		switch res.Action {
		case rework.ActionNormal:
			cohortNormal++
		case rework.ActionChecklist:
			cohortChecklist++
		case rework.ActionChecklistAndEffort:
			cohortEffort++
		}
		noEffFeat := c.features
		noEffFeat.CanRaiseEffort = false
		noEffRes := rework.PredictV2WithModel(rwModel, rwVersion, noEffFeat)
		if res.Action == rework.ActionChecklistAndEffort && noEffRes.Action == rework.ActionChecklist {
			noEffortGated++
		}

		candProb := clampUnitProb(res.CalibratedProbability)
		if res.Abstained {
			candProb = baseRate
		}
		obsVsBase = append(obsVsBase, training.PairedObservation{
			RootID:    c.rootID,
			TaskID:    c.taskID,
			Target:    c.target,
			Weight:    c.weight,
			Control:   baseRate,
			Candidate: candProb,
		})
	}

	ctrlMetrics, candMetrics, err := training.ComputeScalarMetrics(obsVsBase)
	if err != nil {
		return ReworkV2SeparationReport{}, fmt.Errorf("rework ComputeScalarMetrics: %w", err)
	}
	bootSuite, err := training.EvaluateBootstrapSuite(obsVsBase, cfg.Resamples, cfg.Seed)
	if err != nil {
		return ReworkV2SeparationReport{}, fmt.Errorf("rework EvaluateBootstrapSuite: %w", err)
	}

	cohortStats := training.DatasetStats{
		DatasetID:          "rework-v2-paired-replay",
		WeightScheme:       training.RootWeightEqualPerRoot,
		RootClusters:       len(rootSet),
		GradedTasks:        len(cohort),
		WitnessDefects:     defectCount,
		TotalWeight:        totalW,
		WeightedDefectRate: baseRate,
	}

	passed := medSep && capChecked && roChecked && invalidPriorOK &&
		normalCnt == 1 && checklistCnt == 2 && effortCnt == 1 &&
		cohortNormal > 0 && cohortChecklist > 0 && cohortEffort > 0 && noEffortGated > 0 &&
		bootSuite.LogLoss.ObservedDelta < 0 && bootSuite.LogLoss.CI95High < 0 &&
		bootSuite.Brier.ObservedDelta < 0 && bootSuite.Brier.CI95High < 0 &&
		bootSuite.LogLoss.Resamples == cfg.Resamples

	return ReworkV2SeparationReport{
		ModelVersion:                   rwVersion,
		CohortStats:                    cohortStats,
		BaseRate:                       baseRate,
		ControlMetrics:                 ctrlMetrics,
		CandidateMetrics:               candMetrics,
		TotalBoundaryCases:             len(cases),
		NormalCount:                    normalCnt,
		ChecklistCount:                 checklistCnt,
		ChecklistAndEffortCount:        effortCnt,
		CohortNormalCount:              cohortNormal,
		CohortChecklistCount:           cohortChecklist,
		CohortChecklistAndEffortCount:  cohortEffort,
		ChecklistWithoutEffortGated:    noEffortGated,
		MediumRiskSeparatedToChecklist: medSep,
		CanRaiseEffortFalseCapped:      capChecked,
		ReadOnlySuppressedToNormal:     roChecked,
		InvalidStarterPriorIsolated:    invalidPriorOK,
		BootstrapLogLoss:               bootSuite.LogLoss,
		BootstrapBrier:                 bootSuite.Brier,
		BootstrapECE:                   bootSuite.ECE,
		BootstrapAccuracy:              bootSuite.Accuracy,
		Passed:                         passed,
	}, nil
}

type criticReplayCase struct {
	rootID string
	taskID string
	weight float64
	target float64
	in     critic.SubmissionInput
}

func buildCriticHeldOutCohort(seed uint64) []criticReplayCase {
	const (
		numRoots     = 24
		casesPerRoot = 6
	)
	rng := newSplitMix64(seed ^ 0x43525432)
	weight := 1.0 / float64(casesPerRoot)
	validDig := strings.Repeat("a", 64)
	out := make([]criticReplayCase, 0, numRoots*casesPerRoot)

	for r := 0; r < numRoots; r++ {
		rootID := fmt.Sprintf("cr-replay-root-%02d", r)
		templates := []struct {
			suffix   string
			trueProb float64
			in       critic.SubmissionInput
		}{
			{
				suffix:   "pass",
				trueProb: 0.03,
				in: critic.SubmissionInput{
					TaskName:           fmt.Sprintf("cr-%02d-pass", r),
					AcceptanceCriteria: "1) go test -race ./pkg passes 2) farigen -build -check verified 3) TestNoInternalLeaks zero findings",
					ArtifactHeadings:   []string{"Summary", "Verification"},
					Summary:            "All tests, race checks, fari codegen, and hygiene passed with signed receipts.",
					CostTier:           "standard",
					Stage:              critic.StagePreSubmission,
					Outcome:            "completed",
					OwnedPaths:         []string{"pkg/a.go"},
					EvidenceRefs:       []critic.EvidenceRef{{Kind: "work_report", RefID: "out", Digest: validDig}},
					Receipts: []critic.ReceiptSummary{
						{ReceiptID: "r1", CommandArgv: []string{"go", "test", "-race", "./pkg"}, ExitCode: 0, SignatureVerified: true},
						{ReceiptID: "r2", CommandArgv: []string{"farigen", "-build", "-check", "./pkg/fari.gen.json"}, ExitCode: 0, SignatureVerified: true},
						{ReceiptID: "r3", CommandArgv: []string{"go", "test", "./internal/schema", "-run", "TestNoInternalLeaks"}, ExitCode: 0, SignatureVerified: true},
					},
				},
			},
			{
				suffix:   "pass-clean-docs",
				trueProb: 0.04,
				in: critic.SubmissionInput{
					TaskName:           fmt.Sprintf("cr-%02d-pass-docs", r),
					AcceptanceCriteria: "1) go test ./pkg passes 2) include Verification Summary",
					ArtifactHeadings:   []string{"Verification Summary", "Evidence"},
					Summary:            "Verified package unit tests and documentation summary with valid receipt and digest.",
					CostTier:           "trivial",
					Stage:              critic.StagePreSubmission,
					Outcome:            "completed",
					OwnedPaths:         []string{"docs/guide.md"},
					EvidenceRefs:       []critic.EvidenceRef{{Kind: "work_report", RefID: "doc", Digest: validDig}},
					Receipts: []critic.ReceiptSummary{
						{ReceiptID: "r1", CommandArgv: []string{"go", "test", "./pkg"}, ExitCode: 0, SignatureVerified: true, StdoutSHA256: validDig},
					},
				},
			},
			{
				suffix:   "missing-race",
				trueProb: 0.90,
				in: critic.SubmissionInput{
					TaskName:           fmt.Sprintf("cr-%02d-missing-race", r),
					AcceptanceCriteria: "1) go test -race ./pkg passes 2) include Verification Summary section",
					ArtifactHeadings:   []string{"Summary"},
					Summary:            "Ran non-race tests only.",
					CostTier:           "complex",
					Stage:              critic.StagePreSubmission,
					Outcome:            "completed",
					OwnedPaths:         []string{"pkg/a.go", "pkg/b.go"},
					Receipts: []critic.ReceiptSummary{
						{ReceiptID: "r1", CommandArgv: []string{"go", "test", "./pkg"}, ExitCode: 0, SignatureVerified: true},
					},
				},
			},
			{
				suffix:   "failed-receipt",
				trueProb: 0.96,
				in: critic.SubmissionInput{
					TaskName:           fmt.Sprintf("cr-%02d-failed-rcpt", r),
					AcceptanceCriteria: "1) go test -race ./pkg passes 2) include Verification section",
					ArtifactHeadings:   []string{"Notes"},
					Summary:            "Race test execution failed with exit code 1 and unverified receipt.",
					CostTier:           "critical",
					Stage:              critic.StagePreReview,
					Outcome:            "completed",
					OwnedPaths:         []string{"pkg/a.go", "pkg/b.go", "pkg/c.go"},
					PriorReworkCount:   2,
					Receipts: []critic.ReceiptSummary{
						{ReceiptID: "r-fail", CommandArgv: []string{"go", "test", "-race", "./pkg"}, ExitCode: 1, SignatureVerified: false},
					},
				},
			},
			{
				suffix:   "nonexec-list",
				trueProb: 0.92,
				in: critic.SubmissionInput{
					TaskName:           fmt.Sprintf("cr-%02d-nonexec-list", r),
					AcceptanceCriteria: "1) go test -race ./pkg passes",
					ArtifactHeadings:   []string{"Summary"},
					Summary:            "Attached list command receipt without executing test suite.",
					CostTier:           "standard",
					Stage:              critic.StagePreSubmission,
					Outcome:            "completed",
					Receipts: []critic.ReceiptSummary{
						{ReceiptID: "r-list", CommandArgv: []string{"go", "test", "-race", "-list", ".", "./pkg"}, ExitCode: 0, SignatureVerified: true},
					},
				},
			},
			{
				suffix:   "disagree-attempted-risky",
				trueProb: 0.90,
				in: critic.SubmissionInput{
					TaskName:           fmt.Sprintf("cr-%02d-disagree-risky", r),
					AcceptanceCriteria: "1) go test ./pkg passes 2) include Summary section",
					ArtifactHeadings:   []string{"Summary"},
					Summary:            "attempted partial update",
					CostTier:           "critical",
					Stage:              critic.StagePreSubmission,
					Outcome:            "attempted",
					OwnedPaths:         []string{"pkg/a.go", "pkg/b.go", "pkg/c.go", "pkg/d.go", "pkg/e.go"},
					PriorReworkCount:   3,
					Receipts: []critic.ReceiptSummary{
						{ReceiptID: "r1", CommandArgv: []string{"go", "test", "./pkg"}, ExitCode: 0, SignatureVerified: true},
					},
				},
			},
		}

		for _, tc := range templates {
			target := 0.0
			if rng.float64() < tc.trueProb {
				target = 1.0
			}
			out = append(out, criticReplayCase{
				rootID: rootID,
				taskID: tc.in.TaskName,
				weight: weight,
				target: target,
				in:     tc.in,
			})
		}
	}
	return out
}

func evaluateCriticPanelAblation(ctx context.Context, cfg Config) (CriticPanelMetrics, error) {
	panelModel := critic.DefaultModel()
	modelVer := critic.Version()
	if cfg.CriticModel != nil {
		panelModel = *cfg.CriticModel
		modelVer = fmt.Sprintf("custom:%s/%s", panelModel.Primary.Name, panelModel.TieBreaker.Name)
	}

	panelCond, err := critic.NewPanelWithModel(panelModel, modelVer, false)
	if err != nil {
		return CriticPanelMetrics{}, fmt.Errorf("NewPanelWithModel(cond): %w", err)
	}
	panelAll3, err := critic.NewPanelWithModel(panelModel, modelVer, true)
	if err != nil {
		return CriticPanelMetrics{}, fmt.Errorf("NewPanelWithModel(always3): %w", err)
	}

	cohort := buildCriticHeldOutCohort(cfg.Seed)
	totalW := 0.0
	posW := 0.0
	defectCount := 0
	rootSet := make(map[string]struct{}, 24)
	for _, c := range cohort {
		totalW += c.weight
		if c.target >= 0.5 {
			posW += c.weight
			defectCount++
		}
		rootSet[c.rootID] = struct{}{}
	}
	baseRate := clampUnitProb(posW / totalW)

	var (
		chRight, lrRight, condRight, all3Right int
		condCalls, all3Calls, thirdInvoked     int
		authorityAllFalse                      = true
	)
	obsBase := make([]training.PairedObservation, 0, len(cohort))
	obsVsChecklist := make([]training.PairedObservation, 0, len(cohort))
	obsLearned := make([]training.PairedObservation, 0, len(cohort))
	obsAll3 := make([]training.PairedObservation, 0, len(cohort))

	var sampleMissRace, sampleNonExec critic.SubmissionInput
	foundMissRace, foundNonExec := false, false

	for _, tc := range cohort {
		wantVerdict := critic.VerdictPassAdvisory
		if tc.target >= 0.5 {
			wantVerdict = critic.VerdictRequestCheck
		}

		condRes, err := panelCond.Evaluate(ctx, tc.in)
		if err != nil {
			return CriticPanelMetrics{}, err
		}
		all3Res, err := panelAll3.Evaluate(ctx, tc.in)
		if err != nil {
			return CriticPanelMetrics{}, err
		}

		for _, r := range []critic.Result{condRes, all3Res} {
			if r.CanAcceptTask || r.CanReplaceWitness || r.UsedLLM {
				authorityAllFalse = false
			}
		}

		// Reader 0 = Checklist, Reader 1 = Learned Primary evaluated under the exact active PanelModel.
		chVerdict := critic.VerdictAbstain
		chRiskBPS := condRes.ChecklistRiskBPS
		lrVerdict := critic.VerdictAbstain
		lrRiskBPS := condRes.LearnedRiskBPS
		if len(condRes.ReaderVotes) >= 1 {
			chVerdict = condRes.ReaderVotes[0].Verdict
			chRiskBPS = condRes.ReaderVotes[0].RiskBPS
		}
		if len(condRes.ReaderVotes) >= 2 {
			lrVerdict = condRes.ReaderVotes[1].Verdict
			lrRiskBPS = condRes.ReaderVotes[1].RiskBPS
		}

		if chVerdict == wantVerdict {
			chRight++
		}
		if lrVerdict == wantVerdict {
			lrRight++
		}
		if condRes.Verdict == wantVerdict {
			condRight++
		}
		if all3Res.Verdict == wantVerdict {
			all3Right++
		}
		condCalls += condRes.ReaderCalls
		all3Calls += all3Res.ReaderCalls
		if condRes.ThirdReaderInvoked {
			thirdInvoked++
		}

		pCh := clampUnitProb(float64(chRiskBPS) / 10000.0)
		pLr := clampUnitProb(float64(lrRiskBPS) / 10000.0)
		pCond := clampUnitProb(float64(condRes.RiskBPS) / 10000.0)
		pAll3 := clampUnitProb(float64(all3Res.RiskBPS) / 10000.0)
		if condRes.Abstained {
			pCond = baseRate
		}
		if all3Res.Abstained {
			pAll3 = baseRate
		}

		obsBase = append(obsBase, training.PairedObservation{
			RootID:    tc.rootID,
			TaskID:    tc.taskID,
			Target:    tc.target,
			Weight:    tc.weight,
			Control:   baseRate,
			Candidate: pCond,
		})
		obsVsChecklist = append(obsVsChecklist, training.PairedObservation{
			RootID:    tc.rootID,
			TaskID:    tc.taskID,
			Target:    tc.target,
			Weight:    tc.weight,
			Control:   pCh,
			Candidate: pCond,
		})
		obsLearned = append(obsLearned, training.PairedObservation{
			RootID:    tc.rootID,
			TaskID:    tc.taskID,
			Target:    tc.target,
			Weight:    tc.weight,
			Control:   baseRate,
			Candidate: pLr,
		})
		obsAll3 = append(obsAll3, training.PairedObservation{
			RootID:    tc.rootID,
			TaskID:    tc.taskID,
			Target:    tc.target,
			Weight:    tc.weight,
			Control:   baseRate,
			Candidate: pAll3,
		})

		if !foundMissRace && strings.Contains(tc.in.TaskName, "missing-race") {
			sampleMissRace = tc.in
			foundMissRace = true
		}
		if !foundNonExec && strings.Contains(tc.in.TaskName, "nonexec-list") {
			sampleNonExec = tc.in
			foundNonExec = true
		}
	}

	// Verify held-out fail-closed abstention with 0 reader calls.
	heldOutRes, err := panelCond.Evaluate(ctx, critic.SubmissionInput{
		TaskName:            "cr-heldout-forbidden",
		AcceptanceCriteria:  "1) go test ./pkg passes",
		Summary:             "Checking submission",
		Stage:               critic.StagePreSubmission,
		HasHeldOutReference: true,
	})
	if err != nil {
		return CriticPanelMetrics{}, err
	}
	heldOutOK := heldOutRes.Verdict == critic.VerdictAbstain && heldOutRes.HeldOutRejected && heldOutRes.ReaderCalls == 0 && !heldOutRes.CanAcceptTask && !heldOutRes.CanReplaceWitness

	// Verify single-receipt atomicity guard: missing -race AND non-executing `-list` flags must trigger request_check.
	atomicityMissRace, _ := panelCond.Evaluate(ctx, sampleMissRace)
	atomicityNonExec, _ := panelCond.Evaluate(ctx, sampleNonExec)
	atomicityOK := foundMissRace && foundNonExec &&
		atomicityMissRace.Verdict == critic.VerdictRequestCheck &&
		atomicityNonExec.Verdict == critic.VerdictRequestCheck

	baseMetrics, condMetrics, err := training.ComputeScalarMetrics(obsBase)
	if err != nil {
		return CriticPanelMetrics{}, fmt.Errorf("critic ComputeScalarMetrics(base): %w", err)
	}
	_ = baseMetrics
	chMetrics, _, err := training.ComputeScalarMetrics(obsVsChecklist)
	if err != nil {
		return CriticPanelMetrics{}, fmt.Errorf("critic ComputeScalarMetrics(checklist): %w", err)
	}
	_, lrMetrics, err := training.ComputeScalarMetrics(obsLearned)
	if err != nil {
		return CriticPanelMetrics{}, fmt.Errorf("critic ComputeScalarMetrics(learned): %w", err)
	}
	_, all3Metrics, err := training.ComputeScalarMetrics(obsAll3)
	if err != nil {
		return CriticPanelMetrics{}, fmt.Errorf("critic ComputeScalarMetrics(all3): %w", err)
	}

	bootBase, err := training.EvaluateBootstrapSuite(obsBase, cfg.Resamples, cfg.Seed)
	if err != nil {
		return CriticPanelMetrics{}, fmt.Errorf("critic EvaluateBootstrapSuite(base): %w", err)
	}
	bootVsChecklist, err := training.EvaluateBootstrapSuite(obsVsChecklist, cfg.Resamples, cfg.Seed)
	if err != nil {
		return CriticPanelMetrics{}, fmt.Errorf("critic EvaluateBootstrapSuite(vs_checklist): %w", err)
	}

	cohortStats := training.DatasetStats{
		DatasetID:          "evidence-critic-paired-replay",
		WeightScheme:       training.RootWeightEqualPerRoot,
		RootClusters:       len(rootSet),
		GradedTasks:        len(cohort),
		WitnessDefects:     defectCount,
		TotalWeight:        totalW,
		WeightedDefectRate: baseRate,
	}

	n := float64(len(cohort))
	saved := all3Calls - condCalls
	passed := authorityAllFalse && heldOutOK && atomicityOK &&
		thirdInvoked > 0 && condCalls < all3Calls && saved > 0 &&
		condMetrics.Accuracy > 0.85 &&
		bootBase.LogLoss.ObservedDelta < -0.10 && bootBase.LogLoss.CI95High < 0 &&
		bootBase.Brier.ObservedDelta < -0.05 && bootBase.Brier.CI95High < 0 &&
		bootVsChecklist.LogLoss.ObservedDelta < 0 &&
		bootBase.LogLoss.Resamples == cfg.Resamples

	return CriticPanelMetrics{
		ModelVersion:                 modelVer,
		CohortStats:                  cohortStats,
		BaseRate:                     baseRate,
		SubmissionsEvaluated:         len(cohort),
		ChecklistMetrics:             chMetrics,
		LearnedMetrics:               lrMetrics,
		ConditionalPanelMetrics:      condMetrics,
		Always3ControlMetrics:        all3Metrics,
		ChecklistAccuracy:            float64(chRight) / n,
		LearnedAccuracy:              float64(lrRight) / n,
		ConditionalPanelAccuracy:     float64(condRight) / n,
		Always3ControlAccuracy:       float64(all3Right) / n,
		ConditionalTotalReaderCalls:  condCalls,
		Always3TotalReaderCalls:      all3Calls,
		ThirdReaderInvokedCount:      thirdInvoked,
		ThirdReaderCallsSaved:        saved,
		AuthorityAllFalse:            authorityAllFalse,
		HeldOutAbstainedZeroCalls:    heldOutOK,
		SingleReceiptAtomicityChecks: atomicityOK,
		BootstrapLogLoss:             bootBase.LogLoss,
		BootstrapBrier:               bootBase.Brier,
		BootstrapAccuracy:            bootBase.Accuracy,
		PanelVsChecklistLogLoss:      bootVsChecklist.LogLoss,
		PanelVsChecklistBrier:        bootVsChecklist.Brier,
		PanelVsChecklistAccuracy:     bootVsChecklist.Accuracy,
		Passed:                       passed,
	}, nil
}

func clampUnitProb(p float64) float64 {
	if math.IsNaN(p) || math.IsInf(p, 0) {
		return 0.5
	}
	if p < 1e-4 {
		return 1e-4
	}
	if p > 1.0-1e-4 {
		return 1.0 - 1e-4
	}
	return p
}

type splitMix64 struct {
	state uint64
}

func newSplitMix64(seed uint64) *splitMix64 {
	if seed == 0 {
		seed = 1
	}
	return &splitMix64{state: seed}
}

func (s *splitMix64) next() uint64 {
	s.state += 0x9e3779b97f4a7c15
	z := s.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (s *splitMix64) float64() float64 {
	return float64(s.next()>>11) / float64(uint64(1)<<53)
}
