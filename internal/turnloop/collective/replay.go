package collective

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// ReplayPolicySummary summarizes one policy evaluator's decisions and latency
// distribution across an identical sequence of frozen DecisionSnapshots
// (Revision 5 §§2, 8.5, 8.6).
type ReplayPolicySummary struct {
	PolicyVersion      string                   `json:"policy_version"`
	CaseCount          int                      `json:"case_count"`
	TotalTargetActive  int                      `json:"total_target_active"`
	TotalPlannedStarts int                      `json:"total_planned_starts"`
	TotalActions       int                      `json:"total_actions"`
	FallbackCount      int                      `json:"fallback_count"`
	NoChangeCount      int                      `json:"no_change_count"`
	P50Latency         time.Duration            `json:"p50_latency_ns"`
	P95Latency         time.Duration            `json:"p95_latency_ns"`
	P99Latency         time.Duration            `json:"p99_latency_ns"`
	Batches            []contract.DecisionBatch `json:"batches,omitempty"`
}

// ReplayCompare replays identical cloned snapshots through every supplied
// contract.NativeLoopEvaluator (e.g. FixedPlanEvaluator, DeterministicEvaluator,
// CogitamusEvaluator) and computes side-by-side decision and latency summaries.
func ReplayCompare(
	ctx context.Context,
	snaps []contract.DecisionSnapshot,
	evaluators ...contract.NativeLoopEvaluator,
) ([]ReplayPolicySummary, error) {
	if len(evaluators) == 0 {
		return nil, fmt.Errorf("%w: replay requires at least one evaluator", contract.ErrInvalidDecision)
	}
	out := make([]ReplayPolicySummary, 0, len(evaluators))
	for _, ev := range evaluators {
		if ev == nil {
			return nil, fmt.Errorf("%w: nil evaluator in replay", contract.ErrInvalidDecision)
		}
		summary := ReplayPolicySummary{
			PolicyVersion: ev.PolicyVersion(),
			CaseCount:     len(snaps),
			Batches:       make([]contract.DecisionBatch, 0, len(snaps)),
		}
		latencies := make([]time.Duration, 0, len(snaps))
		for i, snap := range snaps {
			t0 := time.Now()
			batch, err := ev.Evaluate(ctx, snap.Clone())
			dur := time.Since(t0)
			if err != nil {
				return nil, fmt.Errorf("policy %s snap[%d] (%s): %w", ev.PolicyVersion(), i, snap.SnapshotID, err)
			}
			if err := batch.Validate(); err != nil {
				return nil, fmt.Errorf("policy %s snap[%d] invalid batch: %w", ev.PolicyVersion(), i, err)
			}
			latencies = append(latencies, dur)
			summary.Batches = append(summary.Batches, batch)
			summary.TotalTargetActive += batch.TargetActive
			summary.TotalPlannedStarts += totalPlannedStarts(batch.Actions)
			summary.TotalActions += len(batch.Actions)
			if batch.Fallback {
				summary.FallbackCount++
			}
			if len(batch.Actions) == 0 {
				summary.NoChangeCount++
			}
		}
		if len(latencies) > 0 {
			slices.Sort(latencies)
			summary.P50Latency = percentileDuration(latencies, 50)
			summary.P95Latency = percentileDuration(latencies, 95)
			summary.P99Latency = percentileDuration(latencies, 99)
		}
		out = append(out, summary)
	}
	return out, nil
}

func percentileDuration(sorted []time.Duration, pct int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := (pct*(len(sorted)-1) + 50) / 100
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
