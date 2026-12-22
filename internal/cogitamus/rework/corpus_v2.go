package rework

import "fmt"

// CanonicalTrainingCorpusV2 returns the deterministic, strictly pre-claim multi-root
// benchmark corpus (12 root clusters, 144 tasks) used to fit and verify weights_v2.json.
func CanonicalTrainingCorpusV2() []TrainingExample {
	type archetype struct {
		name     string
		features TaskBriefFeatures
		reworkAt []int
	}

	archetypes := []archetype{
		{
			name: "scout-readonly-list",
			features: TaskBriefFeatures{
				Purpose:        "List exported interfaces and package dependencies in target module",
				CostTier:       "trivial",
				RequiredAgent:  "micro-shard-scout",
				ReadPathCount:  2,
				DAGDepth:       0,
				ReadOnly:       true,
				CanRaiseEffort: true,
			},
			reworkAt: nil,
		},
		{
			name: "readonly-audit-summary",
			features: TaskBriefFeatures{
				Purpose:            "Summarize existing API contracts and inspect test fixture coverage",
				AcceptanceCriteria: "Verify exact file paths in summary",
				CostTier:           "standard",
				ReadPathCount:      3,
				ContextRefCount:    1,
				DAGDepth:           1,
				ReadOnly:           true,
				CanRaiseEffort:     true,
			},
			reworkAt: []int{11},
		},
		{
			name: "docs-readme-typo",
			features: TaskBriefFeatures{
				Purpose:            "Update README documentation and fix spelling typo in CLI help",
				AcceptanceCriteria: "Verify formatting and links",
				CostTier:           "trivial",
				OwnedPathCount:     1,
				DAGDepth:           0,
				ReadOnly:           false,
				CanRaiseEffort:     true,
			},
			reworkAt: []int{9},
		},
		{
			name: "narrow-comment-rename",
			features: TaskBriefFeatures{
				Purpose:            "Rename internal helper and clarify package doc comment",
				AcceptanceCriteria: "Verify go test passes cleanly",
				CostTier:           "standard",
				OwnedPathCount:     1,
				ReadPathCount:      1,
				DAGDepth:           1,
				ReadOnly:           false,
				CanRaiseEffort:     true,
			},
			reworkAt: []int{4, 10},
		},
		{
			name: "standard-single-feature",
			features: TaskBriefFeatures{
				Purpose:            "Add optional timeout flag and validation to task claim helper",
				AcceptanceCriteria: "Verify unit tests and error messages",
				CostTier:           "standard",
				OwnedPathCount:     1,
				ReadPathCount:      2,
				UpstreamDeps:       1,
				DAGDepth:           1,
				ReadOnly:           false,
				CanRaiseEffort:     true,
			},
			reworkAt: []int{1, 5, 8},
		},
		{
			name: "legacy-go-snippet-repair",
			features: TaskBriefFeatures{
				Purpose:            Prefix + "func merge(a, b []int) ([]int, error) { if len(a) == 0 { return nil, errEmpty }; for _, v := range b { a = append(a, v) }; return a, nil }",
				AcceptanceCriteria: "Verify edge case handling and unit test parity",
				CostTier:           "standard",
				OwnedPathCount:     1,
				ReadPathCount:      1,
				DAGDepth:           1,
				ReadOnly:           false,
				CanRaiseEffort:     true,
			},
			reworkAt: []int{0, 3, 6, 9},
		},
		{
			name: "standard-missing-criteria-write",
			features: TaskBriefFeatures{
				Purpose:        "Refactor routing priority ordering across two handler files",
				CostTier:       "standard",
				OwnedPathCount: 2,
				ReadPathCount:  2,
				UpstreamDeps:   2,
				DAGDepth:       2,
				ReadOnly:       false,
				CanRaiseEffort: true,
			},
			reworkAt: []int{0, 2, 4, 6, 8, 10},
		},
		{
			name: "moderate-race-boundary-fix",
			features: TaskBriefFeatures{
				Purpose:            "Fix race condition and nil dereference in scheduler boundary handling",
				AcceptanceCriteria: "Must pass go test -race and preserve existing API parity",
				CostTier:           "standard",
				CapabilityTags:     []string{"concurrency", "regression"},
				OwnedPathCount:     2,
				ReadPathCount:      2,
				UpstreamDeps:       1,
				DownstreamDeps:     1,
				DAGDepth:           2,
				ReadOnly:           false,
				CanRaiseEffort:     true,
			},
			reworkAt: []int{0, 1, 3, 5, 7, 9, 11},
		},
		{
			name: "complex-readonly-security-audit",
			features: TaskBriefFeatures{
				Purpose:              "Audit cryptographic signature verification and fail-closed boundary invariants across protocol state machine",
				AcceptanceCriteria:   "Must verify exact digest parity; check nil and overflow edge cases; document all invariant regressions",
				CostTier:             "complex",
				CapabilityTags:       []string{"security", "crypto", "audit"},
				ReadPathCount:        5,
				ContextRefCount:      3,
				UpstreamDeps:         2,
				DAGDepth:             3,
				HasGraphPrior:        true,
				GraphDifficultyPrior: 0.72,
				ReadOnly:             true,
				CanRaiseEffort:       true,
			},
			reworkAt: []int{1, 2, 4, 6, 8, 10},
		},
		{
			name: "retry-requeued-mutating-task",
			features: TaskBriefFeatures{
				Purpose:            "Fix rejected lease recovery and atomic state transition after prior witness dissent",
				AcceptanceCriteria: "Must pass go test -race; verify rollback invariant; preserve backward compatibility",
				CostTier:           "standard",
				CapabilityTags:     []string{"lease", "rollback"},
				OwnedPathCount:     2,
				ReadPathCount:      2,
				UpstreamDeps:       2,
				DownstreamDeps:     1,
				DAGDepth:           3,
				PriorReworkCount:   1,
				ReadOnly:           false,
				CanRaiseEffort:     true,
			},
			reworkAt: []int{0, 1, 2, 3, 5, 6, 7, 8, 10, 11},
		},
		{
			name: "complex-multifile-fari-protocol",
			features: TaskBriefFeatures{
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
				GraphDifficultyPrior: 0.80,
				ReadOnly:             false,
				CanRaiseEffort:       true,
			},
			reworkAt: []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 10, 11},
		},
		{
			name: "critical-deep-retry-migration",
			features: TaskBriefFeatures{
				Purpose:              "Migrate consensus accord lease lock, crypto signature verification, and deadlock recovery across six packages",
				AcceptanceCriteria:   "Must pass go test -race; integration test; exact schema and sha256 digest verification; fail-closed rollback",
				CostTier:             "critical",
				CapabilityTags:       []string{"consensus", "crypto", "migration", "deadlock"},
				OwnedPathCount:       6,
				ReadPathCount:        4,
				UpstreamDeps:         3,
				DownstreamDeps:       3,
				ContextRefCount:      3,
				DAGDepth:             5,
				PriorReworkCount:     2,
				HasGraphPrior:        true,
				GraphDifficultyPrior: 0.95,
				ReadOnly:             false,
				CanRaiseEffort:       true,
			},
			reworkAt: []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11},
		},
	}

	const numRoots = 12
	out := make([]TrainingExample, 0, numRoots*len(archetypes))
	for rootIdx := 0; rootIdx < numRoots; rootIdx++ {
		rootID := fmt.Sprintf("root-%02d", rootIdx+1)
		for aIdx, a := range archetypes {
			rework := false
			for _, r := range a.reworkAt {
				if r == rootIdx {
					rework = true
					break
				}
			}
			f := a.features
			if len(a.features.CapabilityTags) > 0 {
				f.CapabilityTags = append([]string(nil), a.features.CapabilityTags...)
			}
			out = append(out, TrainingExample{
				RootID:   rootID,
				TaskID:   fmt.Sprintf("%s-%02d-%s", rootID, aIdx+1, a.name),
				Features: f,
				Weight:   1.0,
				Rework:   rework,
			})
		}
	}
	return out
}

// TrainCanonicalModelV2 deterministically trains the frozen v2 model from
// CanonicalTrainingCorpusV2 with DefaultTrainConfig.
func TrainCanonicalModelV2() (TrainResult, error) {
	return TrainModelV2(CanonicalTrainingCorpusV2(), DefaultTrainConfig())
}
