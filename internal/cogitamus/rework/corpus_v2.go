package rework

import "github.com/WillBeebe/nectere/v2/internal/cogitamus/rework/internal/trainf5"

// CanonicalTrainingCorpusV2 returns the deterministic, strictly pre-claim multi-root
// benchmark corpus (12 root clusters, 144 tasks) used to fit and verify weights_v2.json.
func CanonicalTrainingCorpusV2() []TrainingExample {
	items := trainf5.CanonicalTrainingCorpusV2(Prefix)
	out := make([]TrainingExample, len(items))
	for i, it := range items {
		var tags []string
		if len(it.CapabilityTags) > 0 {
			tags = append([]string(nil), it.CapabilityTags...)
		}
		out[i] = TrainingExample{
			RootID: it.RootId,
			TaskID: it.TaskId,
			Features: TaskBriefFeatures{
				Purpose:              it.Purpose,
				AcceptanceCriteria:   it.AcceptanceCriteria,
				CostTier:             it.CostTier,
				RequiredAgent:        it.RequiredAgent,
				CapabilityTags:       tags,
				OwnedPathCount:       int(it.OwnedPathCount),
				ReadPathCount:        int(it.ReadPathCount),
				UpstreamDeps:         int(it.UpstreamDeps),
				DownstreamDeps:       int(it.DownstreamDeps),
				ContextRefCount:      int(it.ContextRefCount),
				DAGDepth:             int(it.DagDepth),
				PriorReworkCount:     int(it.PriorReworkCount),
				HasGraphPrior:        it.HasGraphPrior,
				GraphDifficultyPrior: it.GraphDifficultyPrior,
				ReadOnly:             it.ReadOnly,
				CanRaiseEffort:       it.CanRaiseEffort,
			},
			Weight: it.Weight,
			Rework: it.Rework,
		}
	}
	return out
}

// TrainCanonicalModelV2 deterministically trains the frozen v2 model from
// CanonicalTrainingCorpusV2 with DefaultTrainConfig.
func TrainCanonicalModelV2() (TrainResult, error) {
	return TrainModelV2(CanonicalTrainingCorpusV2(), DefaultTrainConfig())
}
