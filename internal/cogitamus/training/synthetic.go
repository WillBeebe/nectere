package training

import (
	"fmt"
	"math"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

// BuildCleanSyntheticReworkDataset deterministically generates a clean synthetic
// exposure-graded corpus covering diverse engineering briefs (read-only recon,
// documentation, bounded bugfixes, concurrent state machines, protocol/Fari
// migrations) with operational retries cleanly separated from witness defects.
func BuildCleanSyntheticReworkDataset(seed uint64) Dataset {
	r := newSplitMix64(seed)
	type archetype struct {
		brief rework.TaskBriefFeatures
		baseZ float64
		tier  string
	}
	templates := []archetype{
		{
			brief: rework.TaskBriefFeatures{
				Purpose:       "List exported interfaces and config defaults across packages",
				CostTier:      "trivial",
				RequiredAgent: "micro-shard-scout",
				ReadPathCount: 2,
				ReadOnly:      true,
			},
			tier:  "trivial",
			baseZ: -2.4,
		},
		{
			brief: rework.TaskBriefFeatures{
				Purpose:            "Update README documentation examples and help flags",
				AcceptanceCriteria: "Verify markdown formatting and usage text",
				CostTier:           "standard",
				OwnedPathCount:     1,
				ReadPathCount:      1,
			},
			tier:  "standard",
			baseZ: -1.6,
		},
		{
			brief: rework.TaskBriefFeatures{
				Purpose:            "Fix race condition and nil dereference in scheduler boundary loop",
				AcceptanceCriteria: "Must pass go test -race; verify edge case invariants",
				CostTier:           "standard",
				CapabilityTags:     []string{"concurrency"},
				OwnedPathCount:     2,
				ReadPathCount:      2,
				UpstreamDeps:       1,
				CanRaiseEffort:     true,
			},
			tier:  "standard",
			baseZ: 0.35,
		},
		{
			brief: rework.TaskBriefFeatures{
				Purpose:            "Implement atomic rollback protocol and Fari 2 policy decision gate",
				AcceptanceCriteria: "Must pass go test -race; farigen -build -check; deterministic sha256 digest",
				CostTier:           "complex",
				CapabilityTags:     []string{"protocol", "fari", "concurrency"},
				OwnedPathCount:     4,
				ReadPathCount:      3,
				UpstreamDeps:       2,
				DownstreamDeps:     2,
				ContextRefCount:    2,
				HasGraphPrior:      true,
				GraphDifficultyPrior: 0.72,
				CanRaiseEffort:     true,
			},
			tier:  "complex",
			baseZ: 1.55,
		},
		{
			brief: rework.TaskBriefFeatures{
				Purpose:            "Refactor cryptographic verification and accord consensus boundary",
				AcceptanceCriteria: "Must pass go test -race; verify signature roundtrip; zero leakage",
				CostTier:           "critical",
				CapabilityTags:     []string{"crypto", "consensus", "signature"},
				OwnedPathCount:     5,
				ReadPathCount:      4,
				UpstreamDeps:       3,
				DownstreamDeps:     2,
				PriorReworkCount:   1,
				HasGraphPrior:      true,
				GraphDifficultyPrior: 0.85,
				CanRaiseEffort:     true,
			},
			tier:  "critical",
			baseZ: 2.15,
		},
	}

	records := make([]ExposureRecord, 0, defaultTrainRootCount*defaultTasksPerRoot)
	for rootIdx := 0; rootIdx < defaultTrainRootCount; rootIdx++ {
		rootID := fmt.Sprintf("root-%03d", rootIdx+1)
		tasksInRoot := defaultTasksPerRoot
		if rootIdx%5 == 0 {
			tasksInRoot = 4
		} else if rootIdx%5 == 3 {
			tasksInRoot = 10
		}
		for tIdx := 0; tIdx < tasksInRoot; tIdx++ {
			arch := templates[(rootIdx*3+tIdx*2+r.intn(len(templates)))%len(templates)]
			brief := arch.brief
			if tIdx%4 == 0 && !brief.ReadOnly {
				brief.PriorReworkCount++
			}
			if rootIdx%4 == 1 && !brief.ReadOnly {
				brief.OwnedPathCount += r.intn(2)
			}
			x := rework.ExtractV2(brief)
			ctx12 := rework.StarterContext12(brief)

			trueLogit := -2.1 +
				1.35*x[1] - 0.95*x[2] + 0.90*x[3] + 0.65*x[4] +
				0.55*x[5] + 0.70*x[7] + 1.05*x[9] + 0.50*x[10] +
				1.75*x[11] + 0.85*x[12] + 0.45*x[13] - 0.65*x[14] + 0.75*x[15]
			pDefect := sigmoid(trueLogit)
			isDefect := r.float64() < pDefect

			// Operational retries (daemon_restart, witness_replacement) are excluded from defect labels.
			isOpsRetry := !isDefect && (rootIdx+tIdx)%11 == 0
			retryReason := RetryNone
			firstGen := true
			acceptedGen := 1
			indepRej := false
			defectObs := false
			reworkObs := false
			attempts := 1
			if isDefect {
				if tIdx%2 == 0 {
					retryReason = RetryWitnessDissent
				} else {
					retryReason = RetryVerificationFailed
				}
				firstGen = false
				acceptedGen = 2
				indepRej = true
				defectObs = true
				reworkObs = true
				attempts = 2
			} else if isOpsRetry {
				if tIdx%2 == 0 {
					retryReason = RetryDaemonRestart
				} else {
					retryReason = RetryWitnessReplacement
				}
				firstGen = false
				acceptedGen = 2
				attempts = 2
			}

			propAction := rework.ActionNormal
			if pDefect >= 0.68 && (!brief.ReadOnly || rework.CostRank(brief.CostTier) >= 3) && brief.CanRaiseEffort {
				propAction = rework.ActionChecklistAndEffort
			} else if pDefect >= 0.42 {
				propAction = rework.ActionChecklist
			}
			taskID := fmt.Sprintf("task-rw-%03d-%02d", rootIdx+1, tIdx+1)
			riskBPS := uint64(math.Round(pDefect * 10000.0))

			records = append(records, ExposureRecord{
				RootID:       rootID,
				TaskID:       taskID,
				TaskAuthorID: fmt.Sprintf("worker-%02d", (tIdx%4)+1),
				CostTier:     arch.tier,
				ReadOnly:     brief.ReadOnly,
				Proposal: &ProposalStage{
					ProposalID:     fmt.Sprintf("prop-%s", taskID),
					Cogito:         CogitoReworkV2,
					ModelVersion:   "clean-synth-v1",
					ProposedAction: propAction,
					Features:       x[:],
					RawProbability: pDefect,
					CalibratedProb: pDefect,
					RiskBPS:        riskBPS,
					ContextIndex:   ctx12,
					PreClaimOnly:   true,
				},
				Arbitration: &ArbitrationStage{
					ArbitrationID:    fmt.Sprintf("arb-%s", taskID),
					ArbitratedAction: propAction,
					GateBasis:        "fari_admitted",
					Permitted:        true,
				},
				Exposure: &ActualExposureStage{
					ExposureID:        fmt.Sprintf("exp-%s", taskID),
					AppliedAction:     propAction,
					AttemptCount:      attempts,
					DurationMS:        int64(250 + r.intn(2000)),
					AppliedPrediction: true,
					ChecklistApplied:  propAction != rework.ActionNormal,
					EffortEscalated:   propAction == rework.ActionChecklistAndEffort,
				},
				Outcome: &IndependentOutcomeStage{
					OutcomeID:           fmt.Sprintf("out-%s", taskID),
					WitnessID:           fmt.Sprintf("verifier-%02d", ((tIdx+1)%2)+1),
					WitnessRole:         "verifier",
					LabelSource:         "independent_witness",
					RetryReason:         retryReason,
					FirstGenAccepted:    firstGen,
					AcceptedGeneration:  acceptedGen,
					IndependentApproved: true,
					IndependentRejected: indepRej,
					DefectObserved:      defectObs,
					ReworkObserved:      reworkObs,
				},
			})
		}
	}

	return Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "clean-synthetic-rework-v2",
		WeightScheme:  RootWeightEqualPerRoot,
		Records:       records,
	}
}

// BuildCleanSyntheticCriticDataset deterministically generates a clean synthetic
// exposure-graded corpus for the Evidence Critic conditional 2-of-3 panel.
func BuildCleanSyntheticCriticDataset(seed uint64) Dataset {
	r := newSplitMix64(seed)
	records := make([]ExposureRecord, 0, defaultTrainRootCount*defaultTasksPerRoot)

	for rootIdx := 0; rootIdx < defaultTrainRootCount; rootIdx++ {
		rootID := fmt.Sprintf("root-%03d", rootIdx+1)
		tasksInRoot := defaultTasksPerRoot
		if rootIdx%6 == 1 {
			tasksInRoot = 5
		}
		for tIdx := 0; tIdx < tasksInRoot; tIdx++ {
			scenario := (rootIdx + tIdx*2 + r.intn(4)) % 6
			in := buildSyntheticCriticSubmission(rootIdx, tIdx, scenario)
			snap := snapshotFromSubmission(in)
			x := critic.ExtractFeatures(snap)

			zDefect := -2.65 +
				2.85*x[1] + 1.75*x[2] + 1.80*x[3] + 2.65*x[4] +
				1.70*x[5] + 0.65*x[6] + 1.00*x[7] + 0.55*x[8] +
				1.95*x[9] + 1.85*x[10] + 1.85*x[11] + 0.90*x[12] +
				1.30*x[13] + 1.55*x[14] + 0.50*x[15]
			pDefect := sigmoid(zDefect)
			isDefect := r.float64() < pDefect
			isOpsRetry := !isDefect && (rootIdx+tIdx)%13 == 0

			retryReason := RetryNone
			firstGen := true
			acceptedGen := 1
			indepRej := false
			defectObs := false
			reworkObs := false
			attempts := 1
			if isDefect {
				retryReason = RetryEvidenceDefect
				firstGen = false
				acceptedGen = 2
				indepRej = true
				defectObs = true
				reworkObs = true
				attempts = 2
			} else if isOpsRetry {
				retryReason = RetryInfraLeaseExpiry
				firstGen = false
				acceptedGen = 2
				attempts = 2
			}

			propAction := string(critic.VerdictPassAdvisory)
			if pDefect >= 0.45 {
				propAction = string(critic.VerdictRequestCheck)
			}
			taskID := fmt.Sprintf("task-cr-%03d-%02d", rootIdx+1, tIdx+1)
			records = append(records, ExposureRecord{
				RootID:       rootID,
				TaskID:       taskID,
				TaskAuthorID: fmt.Sprintf("worker-%02d", (tIdx%4)+1),
				CostTier:     in.CostTier,
				ReadOnly:     true,
				Proposal: &ProposalStage{
					ProposalID:     fmt.Sprintf("prop-%s", taskID),
					Cogito:         CogitoEvidenceCritic,
					ModelVersion:   "clean-synth-critic-v1",
					ProposedAction: propAction,
					Features:       x[:],
					RawProbability: pDefect,
					CalibratedProb: pDefect,
					RiskBPS:        uint64(math.Round(pDefect * 10000.0)),
					PreClaimOnly:   true,
				},
				Arbitration: &ArbitrationStage{
					ArbitrationID:    fmt.Sprintf("arb-%s", taskID),
					ArbitratedAction: propAction,
					GateBasis:        "critic_advisory_only",
					Permitted:        true,
				},
				Exposure: &ActualExposureStage{
					ExposureID:        fmt.Sprintf("exp-%s", taskID),
					AppliedAction:     propAction,
					AttemptCount:      attempts,
					DurationMS:        int64(45 + r.intn(180)),
					AppliedPrediction: true,
				},
				Outcome: &IndependentOutcomeStage{
					OutcomeID:           fmt.Sprintf("out-%s", taskID),
					WitnessID:           fmt.Sprintf("verifier-%02d", ((tIdx+1)%2)+1),
					WitnessRole:         "witness",
					LabelSource:         "independent_witness",
					RetryReason:         retryReason,
					FirstGenAccepted:    firstGen,
					AcceptedGeneration:  acceptedGen,
					IndependentApproved: true,
					IndependentRejected: indepRej,
					DefectObserved:      defectObs,
					ReworkObserved:      reworkObs,
				},
			})
		}
	}
	return Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "clean-synthetic-evidence-critic",
		WeightScheme:  RootWeightEqualPerRoot,
		Records:       records,
	}
}

func buildSyntheticCriticSubmission(rootIdx, tIdx, scenario int) critic.SubmissionInput {
	validDigest := fmt.Sprintf("%064x", rootIdx*100+tIdx+1)
	switch scenario {
	case 0, 1:
		return critic.SubmissionInput{
			TaskName:           fmt.Sprintf("task-cr-%03d-%02d", rootIdx+1, tIdx+1),
			Purpose:            "Implement bounded state update with Fari and race tests",
			AcceptanceCriteria: "1) go test -race ./pkg passes 2) farigen -build -check verifies policy 3) Zero internal leaks",
			ArtifactHeadings:   []string{"Implementation", "Verification", "Hygiene"},
			Summary:            "Implemented update and ran verified race, fari, and leak checks.",
			CostTier:           "standard",
			Stage:              critic.StagePreSubmission,
			Outcome:            "completed",
			OwnedPaths:         []string{"pkg/state.go"},
			EvidenceRefs: []critic.EvidenceRef{
				{Kind: "test_race", RefID: "receipt-race-1", Digest: validDigest},
				{Kind: "fari_codegen", RefID: "receipt-fari-1", Digest: validDigest},
				{Kind: "hygiene_scan", RefID: "receipt-leak-1", Digest: validDigest},
			},
			Receipts: []critic.ReceiptSummary{
				{
					ReceiptID:         "rcpt-1",
					CommandArgv:       []string{"go", "test", "-race", "./pkg"},
					ExitCode:          0,
					SignatureVerified: true,
					StdoutSHA256:      validDigest,
				},
				{
					ReceiptID:         "rcpt-2",
					CommandArgv:       []string{"farigen", "-build", "-check", "./pkg/fari.gen.json"},
					ExitCode:          0,
					SignatureVerified: true,
				},
				{
					ReceiptID:         "rcpt-3",
					CommandArgv:       []string{"go", "test", "./internal/schema", "-run", "TestNoInternalLeaks"},
					ExitCode:          0,
					SignatureVerified: true,
				},
			},
		}
	case 2:
		return critic.SubmissionInput{
			TaskName:           fmt.Sprintf("task-cr-%03d-%02d", rootIdx+1, tIdx+1),
			AcceptanceCriteria: "1) go test -race ./pkg passes 2) Attach build receipt digest",
			ArtifactHeadings:   []string{"Summary"},
			Summary:            "Executed non-race tests only.",
			CostTier:           "complex",
			Stage:              critic.StagePreSubmission,
			Outcome:            "completed",
			OwnedPaths:         []string{"pkg/a.go", "pkg/b.go", "pkg/c.go"},
			Receipts: []critic.ReceiptSummary{
				{ReceiptID: "rcpt-1", CommandArgv: []string{"go", "test", "./pkg"}, ExitCode: 0, SignatureVerified: true},
			},
		}
	case 3:
		return critic.SubmissionInput{
			TaskName:           fmt.Sprintf("task-cr-%03d-%02d", rootIdx+1, tIdx+1),
			AcceptanceCriteria: "1) go test -race ./pkg passes 2) farigen -check verified",
			Summary:            "Check pending.",
			CostTier:           "critical",
			Stage:              critic.StagePreReview,
			Outcome:            "attempted",
			OwnedPaths:         []string{"pkg/a.go", "pkg/b.go", "pkg/c.go", "pkg/d.go"},
			PriorReworkCount:   2,
			Receipts: []critic.ReceiptSummary{
				{ReceiptID: "rcpt-fail", CommandArgv: []string{"go", "test", "-race", "./pkg"}, ExitCode: 1, SignatureVerified: false},
			},
		}
	case 4:
		return critic.SubmissionInput{
			TaskName:           fmt.Sprintf("task-cr-%03d-%02d", rootIdx+1, tIdx+1),
			AcceptanceCriteria: "1) farigen -build -check verified 2) TestNoInternalLeaks zero findings",
			CostTier:           "complex",
			Stage:              critic.StagePreSubmission,
			Outcome:            "completed",
			OwnedPaths:         []string{"pkg/policy.fari"},
			EvidenceRefs: []critic.EvidenceRef{
				{Kind: "note", RefID: "n1", Digest: "not-hex"},
			},
		}
	default:
		return critic.SubmissionInput{
			TaskName:           fmt.Sprintf("task-cr-%03d-%02d", rootIdx+1, tIdx+1),
			AcceptanceCriteria: "1) go test ./pkg passes 2) Document interface behavior",
			ArtifactHeadings:   []string{"Verification"},
			Summary:            "Verified tests with build receipt.",
			CostTier:           "standard",
			Stage:              critic.StagePreSubmission,
			Outcome:            "completed",
			OwnedPaths:         []string{"pkg/doc.go"},
			EvidenceRefs: []critic.EvidenceRef{
				{Kind: "test", RefID: "rcpt-1", Digest: validDigest},
			},
			Receipts: []critic.ReceiptSummary{
				{ReceiptID: "rcpt-1", CommandArgv: []string{"go", "test", "./pkg"}, ExitCode: 0, SignatureVerified: true},
			},
		}
	}
}

func snapshotFromSubmission(in critic.SubmissionInput) critic.ParsedSnapshot {
	clauses := critic.ParseAcceptanceClauses(in.AcceptanceCriteria)
	headings := in.ArtifactHeadings
	if len(headings) == 0 && in.ArtifactBody != "" {
		headings = critic.ExtractMarkdownHeadings(in.ArtifactBody)
	}
	ch := critic.EvaluateChecklist(in)
	permitted := make(map[critic.CheckKind]bool, 10)
	for _, ck := range critic.DefaultPermittedChecks() {
		permitted[ck] = true
	}
	return critic.ParsedSnapshot{
		Input:            in,
		Clauses:          clauses,
		Headings:         headings,
		PermittedSet:     permitted,
		Checklist:        ch,
		CheckThreshold:   critic.DefaultCheckThresholdBPS,
		DisagreeDeltaBPS: critic.DefaultDisagreeDeltaBPS,
		HeldOutDetected:  critic.DetectHeldOutInput(in),
	}
}

// BuildCleanSyntheticStarterDataset deterministically generates clean root-weighted
// exposure observations for all 4 Starter Memoria specialist context grids.
func BuildCleanSyntheticStarterDataset(seed uint64) (Dataset, StarterCountTables) {
	r := newSplitMix64(seed)
	var counts StarterCountTables
	records := make([]ExposureRecord, 0, defaultTrainRootCount*defaultTasksPerRoot)

	durBase := [9][3]float64{
		{0.72, 0.21, 0.07},
		{0.61, 0.28, 0.11},
		{0.46, 0.36, 0.18},
		{0.42, 0.39, 0.19},
		{0.31, 0.44, 0.25},
		{0.22, 0.42, 0.36},
		{0.19, 0.38, 0.43},
		{0.13, 0.34, 0.53},
		{0.08, 0.26, 0.66},
	}
	durLabels := []string{"fast_lt_60s", "medium_60_299s", "slow_ge_300s"}

	for rootIdx := 0; rootIdx < defaultTrainRootCount; rootIdx++ {
		rootID := fmt.Sprintf("root-%03d", rootIdx+1)
		tasksInRoot := defaultTasksPerRoot
		rootWeight := 1.0 / float64(tasksInRoot)
		for tIdx := 0; tIdx < tasksInRoot; tIdx++ {
			ctxDur := (rootIdx*2 + tIdx + r.intn(startermemoria.DurationContexts)) % startermemoria.DurationContexts
			p := durBase[ctxDur]
			u := r.float64()
			actualDur := 0
			if u >= p[0]+p[1] {
				actualDur = 2
			} else if u >= p[0] {
				actualDur = 1
			}
			predDur := 0
			if p[1] >= p[0] && p[1] >= p[2] {
				predDur = 1
			} else if p[2] >= p[0] && p[2] >= p[1] {
				predDur = 2
			}

			counts.Duration[ctxDur][actualDur] += rootWeight

			ctxRW := (ctxDur + tIdx) % startermemoria.ReworkRiskContexts
			rwProb := clampFloat(0.08+0.06*float64(ctxRW), 0.05, 0.85)
			isDefect := r.float64() < rwProb
			if isDefect {
				counts.ReworkRisk[ctxRW][1] += rootWeight
			} else {
				counts.ReworkRisk[ctxRW][0] += rootWeight
			}

			ctxWake := (rootIdx + tIdx) % startermemoria.EligibilityWakeContexts
			wakeSuccessProb := clampFloat(0.84-0.08*float64(ctxWake), 0.15, 0.90)
			if r.float64() < wakeSuccessProb {
				counts.EligibilityWake[ctxWake][1] += rootWeight
			} else {
				counts.EligibilityWake[ctxWake][0] += rootWeight
			}

			ctxTaper := (rootIdx*3 + tIdx) % startermemoria.TaperCacheContexts
			taperKeepProb := clampFloat(0.90-0.045*float64(ctxTaper), 0.15, 0.92)
			if r.float64() < taperKeepProb {
				counts.TaperCache[ctxTaper][1] += rootWeight
			} else {
				counts.TaperCache[ctxTaper][0] += rootWeight
			}

			retryReason := RetryNone
			firstGen := true
			acceptedGen := 1
			indepRej := false
			defectObs := false
			if isDefect {
				retryReason = RetryWitnessDissent
				firstGen = false
				acceptedGen = 2
				indepRej = true
				defectObs = true
			}

			taskID := fmt.Sprintf("task-st-%03d-%02d", rootIdx+1, tIdx+1)
			records = append(records, ExposureRecord{
				RootID:       rootID,
				TaskID:       taskID,
				TaskAuthorID: fmt.Sprintf("worker-%02d", (tIdx%4)+1),
				Proposal: &ProposalStage{
					ProposalID:     fmt.Sprintf("prop-%s", taskID),
					Cogito:         CogitoDuration,
					ModelVersion:   "clean-synth-duration-v1",
					ProposedAction: durLabels[predDur],
					Features:       []float64{1.0, float64(ctxDur%3) / 2.0, float64(ctxDur/3) / 2.0},
					RawProbability: p[predDur],
					CalibratedProb: p[predDur],
					RiskBPS:        uint64(math.Round(p[predDur] * 10000.0)),
					ContextIndex:   ctxDur,
					DurationBucket: predDur,
					PreClaimOnly:   true,
				},
				Arbitration: &ArbitrationStage{
					ArbitrationID:    fmt.Sprintf("arb-%s", taskID),
					ArbitratedAction: durLabels[predDur],
					GateBasis:        "duration_advisory_only",
					Permitted:        true,
				},
				Exposure: &ActualExposureStage{
					ExposureID:        fmt.Sprintf("exp-%s", taskID),
					AppliedAction:     durLabels[predDur],
					AttemptCount:      1,
					DurationMS:        int64(50 + actualDur*120000),
					AppliedPrediction: true,
				},
				Outcome: &IndependentOutcomeStage{
					OutcomeID:            fmt.Sprintf("out-%s", taskID),
					WitnessID:            fmt.Sprintf("verifier-%02d", ((tIdx+1)%2)+1),
					WitnessRole:          "verifier",
					LabelSource:          "independent_witness",
					RetryReason:          retryReason,
					FirstGenAccepted:     firstGen,
					AcceptedGeneration:   acceptedGen,
					IndependentApproved:  true,
					IndependentRejected:  indepRej,
					DefectObserved:       defectObs,
					ReworkObserved:       defectObs,
					ActualDurationBucket: actualDur,
				},
			})
		}
	}

	return Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "clean-synthetic-starter-memoria",
		WeightScheme:  RootWeightEqualPerRoot,
		Records:       records,
	}, counts
}
