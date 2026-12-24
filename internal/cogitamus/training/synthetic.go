package training

import (
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training/internal/trainingf5"
)

func exposureRecordsFromSynth(in []trainingf5.SynthExposureOut) []ExposureRecord {
	out := make([]ExposureRecord, len(in))
	for i, r := range in {
		out[i] = ExposureRecord{
			RootID:       r.RootId,
			TaskID:       r.TaskId,
			TaskAuthorID: r.AuthorId,
			CostTier:     r.CostTier,
			ReadOnly:     r.ReadOnly,
			Proposal: &ProposalStage{
				ProposalID:     r.ProposalId,
				Cogito:         CogitoKind(r.Cogito),
				ModelVersion:   r.ModelVersion,
				ProposedAction: r.ProposedAction,
				Features:       r.Features,
				RawProbability: r.RawProb,
				CalibratedProb: r.CalProb,
				RiskBPS:        r.RiskBps,
				ContextIndex:   int(r.ContextIndex),
				DurationBucket: int(r.DurationBucket),
				PreClaimOnly:   true,
			},
			Arbitration: &ArbitrationStage{
				ArbitrationID:    r.ArbitrationId,
				ArbitratedAction: r.ProposedAction,
				GateBasis:        r.GateBasis,
				Permitted:        true,
			},
			Exposure: &ActualExposureStage{
				ExposureID:        r.ExposureId,
				AppliedAction:     r.ProposedAction,
				AttemptCount:      int(r.AttemptCount),
				DurationMS:        r.DurationMs,
				AppliedPrediction: true,
				ChecklistApplied:  r.ChecklistApplied,
				EffortEscalated:   r.EffortEscalated,
			},
			Outcome: &IndependentOutcomeStage{
				OutcomeID:            r.OutcomeId,
				WitnessID:            r.WitnessId,
				WitnessRole:          r.WitnessRole,
				LabelSource:          "independent_witness",
				RetryReason:          RetryReason(r.RetryReason),
				FirstGenAccepted:     r.FirstGenAccepted,
				AcceptedGeneration:   int(r.AcceptedGen),
				IndependentApproved:  true,
				IndependentRejected:  r.IndepRejected,
				DefectObserved:       r.DefectObserved,
				ReworkObserved:       r.ReworkObserved,
				ActualDurationBucket: int(r.ActualDurationBucket),
			},
		}
	}
	return out
}

func criticSubmissionFromPlan(p trainingf5.SynthCriticPlanOut) critic.SubmissionInput {
	var refs []critic.EvidenceRef
	if len(p.EvidenceRefs) > 0 {
		refs = make([]critic.EvidenceRef, len(p.EvidenceRefs))
		for i, r := range p.EvidenceRefs {
			refs[i] = critic.EvidenceRef{Kind: r.Kind, RefID: r.RefId, Digest: r.Digest}
		}
	}
	var rcpts []critic.ReceiptSummary
	if len(p.Receipts) > 0 {
		rcpts = make([]critic.ReceiptSummary, len(p.Receipts))
		for i, r := range p.Receipts {
			rcpts[i] = critic.ReceiptSummary{
				ReceiptID:         r.ReceiptId,
				CommandArgv:       r.CommandArgv,
				ExitCode:          int(r.ExitCode),
				SignatureVerified: r.SignatureVerified,
				StdoutSHA256:      r.StdoutSha256,
			}
		}
	}
	return critic.SubmissionInput{
		TaskName:           p.TaskId,
		Purpose:            p.Purpose,
		AcceptanceCriteria: p.AcceptanceCriteria,
		ArtifactHeadings:   p.ArtifactHeadings,
		Summary:            p.Summary,
		CostTier:           p.CostTier,
		Stage:              critic.ReviewStage(p.Stage),
		Outcome:            p.Outcome,
		OwnedPaths:         p.OwnedPaths,
		PriorReworkCount:   int(p.PriorReworkCount),
		EvidenceRefs:       refs,
		Receipts:           rcpts,
	}
}

// BuildCleanSyntheticReworkDataset deterministically generates a clean synthetic
// exposure-graded corpus covering diverse engineering briefs (read-only recon,
// documentation, bounded bugfixes, concurrent state machines, protocol/Fari
// migrations) with operational retries cleanly separated from witness defects.
func BuildCleanSyntheticReworkDataset(seed uint64) Dataset {
	plans := trainingf5.PlanSyntheticRework(seed)
	xsFlat := make([]float64, len(plans)*rework.FeatureCountV2)
	ctx12s := make([]int64, len(plans))
	for i, p := range plans {
		brief := rework.TaskBriefFeatures{
			Purpose:              p.Purpose,
			AcceptanceCriteria:   p.AcceptanceCriteria,
			CostTier:             p.Tier,
			RequiredAgent:        p.RequiredAgent,
			CapabilityTags:       p.CapabilityTags,
			OwnedPathCount:       int(p.OwnedPathCount),
			ReadPathCount:        int(p.ReadPathCount),
			UpstreamDeps:         int(p.UpstreamDeps),
			DownstreamDeps:       int(p.DownstreamDeps),
			ContextRefCount:      int(p.ContextRefCount),
			PriorReworkCount:     int(p.PriorReworkCount),
			HasGraphPrior:        p.HasGraphPrior,
			GraphDifficultyPrior: p.GraphDifficultyPrior,
			ReadOnly:             p.ReadOnly,
			CanRaiseEffort:       p.CanRaiseEffort,
		}
		x := rework.ExtractV2(brief)
		copy(xsFlat[i*rework.FeatureCountV2:(i+1)*rework.FeatureCountV2], x[:])
		ctx12s[i] = int64(rework.StarterContext12(brief))
	}
	return Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "clean-synthetic-rework-v2",
		WeightScheme:  RootWeightEqualPerRoot,
		Records:       exposureRecordsFromSynth(trainingf5.FinalizeSyntheticRework(plans, xsFlat, ctx12s)),
	}
}

// BuildCleanSyntheticCriticDataset deterministically generates a clean synthetic
// exposure-graded corpus for the Evidence Critic conditional 2-of-3 panel.
func BuildCleanSyntheticCriticDataset(seed uint64) Dataset {
	plans := trainingf5.PlanSyntheticCritic(seed)
	xsFlat := make([]float64, len(plans)*critic.FeatureCount)
	for i, p := range plans {
		x := critic.ExtractFeatures(snapshotFromSubmission(criticSubmissionFromPlan(p)))
		copy(xsFlat[i*critic.FeatureCount:(i+1)*critic.FeatureCount], x[:])
	}
	return Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "clean-synthetic-evidence-critic",
		WeightScheme:  RootWeightEqualPerRoot,
		Records:       exposureRecordsFromSynth(trainingf5.FinalizeSyntheticCritic(plans, xsFlat)),
	}
}

func buildSyntheticCriticSubmission(rootIdx, tIdx, scenario int) critic.SubmissionInput {
	return criticSubmissionFromPlan(trainingf5.BuildSyntheticCriticItem(int64(rootIdx), int64(tIdx), int64(scenario), 0.0, 45))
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
	out := trainingf5.BuildCleanSyntheticStarter(seed)
	var counts StarterCountTables
	for i := 0; i < startermemoria.DurationContexts; i++ {
		for j := 0; j < startermemoria.DurationClasses; j++ {
			counts.Duration[i][j] = out.DurCounts[i*startermemoria.DurationClasses+j]
		}
	}
	for i := 0; i < startermemoria.ReworkRiskContexts; i++ {
		for j := 0; j < startermemoria.ReworkRiskClasses; j++ {
			counts.ReworkRisk[i][j] = out.RwCounts[i*startermemoria.ReworkRiskClasses+j]
		}
	}
	for i := 0; i < startermemoria.EligibilityWakeContexts; i++ {
		for j := 0; j < startermemoria.EligibilityWakeClasses; j++ {
			counts.EligibilityWake[i][j] = out.WakeCounts[i*startermemoria.EligibilityWakeClasses+j]
		}
	}
	for i := 0; i < startermemoria.TaperCacheContexts; i++ {
		for j := 0; j < startermemoria.TaperCacheClasses; j++ {
			counts.TaperCache[i][j] = out.TaperCounts[i*startermemoria.TaperCacheClasses+j]
		}
	}
	return Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     "clean-synthetic-starter-memoria",
		WeightScheme:  RootWeightEqualPerRoot,
		Records:       exposureRecordsFromSynth(out.Records),
	}, counts
}
