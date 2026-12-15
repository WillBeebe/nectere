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
		func(f AgentFacts) bool { return f.ExactDigest && f.ExecAllowed },
	},
}
