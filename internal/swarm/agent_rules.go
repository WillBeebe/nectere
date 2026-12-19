package swarm

import "strings"

type recommendationRule struct {
	code, reason        string
	weight              int
	signals, exclusions []string
	qualifies           func(AgentFacts) bool
}

var recommendationRules = map[string]recommendationRule{
	"cross-repo-conductor": {
		"repository_handoff", "Plan the handoff across dependent repositories before the worker edits them.", 3,
		[]string{"multiple_repositories", "dependency_edges", "plan_handoff"}, []string{"single_repository", "write_required"},
		func(f AgentFacts) bool {
			if !f.PlanHandoff || f.DependencyEdges < 1 {
				return false
			}
			first := ""
			for _, raw := range f.Repositories {
				if repo := strings.TrimSpace(raw); repo != "" {
					if first != "" && first != repo {
						return true
					}
					first = repo
				}
			}
			return false
		},
	},
	"workspace-conflict-arbiter": {
		"competing_writers", "Two swarms want to write the same path. Ask for a coordination plan while retaining the current lease.", 3,
		[]string{"multiple_writers", "write_conflict"}, []string{"shared_read", "write_required"},
		func(f AgentFacts) bool { return f.WriteConflict && f.CompetingWriters >= 2 },
	},
	"batch-fast-witness": {
		"routine_queue", "An independent reviewer can batch these four to eight routine reports.", 2,
		[]string{"four_to_eight_reports", "routine_reviews"}, []string{"critical_review", "independence"},
		func(f AgentFacts) bool {
			return f.PendingReviews >= 4 && f.PendingReviews <= 8 && f.RoutineReviews && !f.CriticalReview
		},
	},
	"context-compactor-reducer": {
		"large_fan_in", "Condense the large input set into a summary with source references.", 2,
		[]string{"condense", "over_eight_inputs_or_32_kib"}, []string{"small_input", "write_required"},
		func(f AgentFacts) bool { return f.Condense && (f.InputCount > 8 || f.InputBytes > 32768) },
	},
	"accord-stage-architect": {
		"formal_vote", "Prepare a formal vote blueprint without opening or voting on it.", 1,
		[]string{"formal_vote_design"}, []string{"ordinary_choice", "write_required"},
		func(f AgentFacts) bool { return f.DesignVote },
	},
	"constitutional-invariant-guardian": {
		"locked_rules", "A locked-rule audit requires an independent reviewer.", 4,
		[]string{"audit_locked_rules"}, []string{"incidental_rule_reference", "independence"},
		func(f AgentFacts) bool { return f.AuditLockedRules || f.AuditRequested },
	},
	"zero-token-gate-witness": {
		"exact_digest", "A permitted executable can compare the single pinned SHA-256 digest.", 2,
		[]string{"exact_digest", "exec_allowed"}, []string{"semantic_review", "independence", "exec_consent"},
		func(f AgentFacts) bool { return f.ExactDigest && (f.ExecAllowed || f.GateWitnessAllowed) },
	},
	"micro-shard-scout": {
		"atomic_read_shard", "Assign this small read-only check or 1-3 file shard to a low-cost scout.", 1,
		[]string{"read_only", "trivial_or_three_or_fewer_files"}, []string{"write_required", "over_three_files", "complex_synthesis"},
		func(f AgentFacts) bool {
			return f.ReadOnlyTask && !f.NeedsWrite && !f.ComplexTask &&
				!f.DesignVote && !f.PlanHandoff && !f.Condense && !f.AuditRequested &&
				!f.ExactDigest && !f.VerifyCommand && !f.PrimePrefix &&
				((f.ReadPathCount >= 1 && f.ReadPathCount <= 3) || (f.TrivialTier && f.ReadPathCount <= 3 && f.ReconShard))
		},
	},
	"brokered-verify-worker": {
		"verify_command", "Run the allowlisted build or test command through BuildBroker for a signed receipt.", 2,
		[]string{"verify_command", "exec_allowed"}, []string{"mutating_edit", "semantic_synthesis", "exec_consent"},
		func(f AgentFacts) bool {
			return f.VerifyCommand && !f.NeedsWrite && (f.ExecAllowed || f.VerifyWorkerAllowed)
		},
	},
	"speculative-hedge-racer": {
		"straggler_hedge", "Launch a time-boxed backup worker in an isolated worktree for this critical-path straggler.", 2,
		[]string{"critical_straggler_or_hedge_group", "sufficient_budget"}, []string{"low_budget", "verifier_role"},
		func(f AgentFacts) bool { return f.SpeculativeHedge && !f.LowBudget },
	},
	"kv-prefix-primer": {
		"shared_prefix_warm", "Warm shared repository and contract context once so four or more sibling workers can fork from it.", 2,
		[]string{"read_only", "four_or_more_sibling_workers"}, []string{"write_required", "under_four_workers", "verifier_role"},
		func(f AgentFacts) bool {
			return f.ReadOnlyTask && !f.NeedsWrite &&
				((f.PrimePrefix && f.SiblingWorkers >= 4) || f.DownstreamWorkers >= 4) &&
				!f.Condense && !f.DesignVote && !f.PlanHandoff && !f.AuditRequested && !f.ExactDigest && !f.VerifyCommand
		},
	},
	"split-verdict-mediator": {
		"split_verdict", "Escalate this disputed or rework-exhausted review to an independent standby mediator.", 3,
		[]string{"split_verdict_or_rework_exhausted", "verifier_role"}, []string{"unanimous_review", "independence"},
		func(f AgentFacts) bool { return f.SplitVerdict || f.ReworkExhausted },
	},
}
