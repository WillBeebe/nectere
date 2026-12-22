package lineage

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// ChildBudgetInput holds detached parent/root/request inputs for computing a
// nested child swarm's initial TreeBudget.
type ChildBudgetInput struct {
	RootBudget          model.TreeBudget
	ParentBudget        *model.TreeBudget
	ParentPolicy        model.RecursionPolicy
	ChildPolicy         model.RecursionPolicy
	RequestedShareBps   uint16
	RequestedBudget     *model.TreeBudget
	CoordBaselineTokens uint64
	Now                 time.Time
}

// ProjectChildBudget computes a nested child swarm's TreeBudget (shared root
// pool by default, optional per-child soft cap when budget share or explicit
// cap is specified, and hard wall-clock deadline inherited via
// min(parentDeadline, now+childPolicy.TTLSeconds)).
func ProjectChildBudget(in ChildBudgetInput) model.TreeBudget {
	childBudget := model.TreeBudget{
		IdleTTLSeconds: in.ChildPolicy.IdleTTLSeconds,
	}
	shareBps := in.RequestedShareBps
	if shareBps == 0 && in.ParentPolicy.DefaultChildShareBps > 0 {
		shareBps = in.ParentPolicy.DefaultChildShareBps
	}
	if shareBps > 10000 {
		shareBps = 10000
	}
	if shareBps > 0 {
		childBudget.BaselineTokens = in.CoordBaselineTokens
		if in.RootBudget.MaxTokens > 0 {
			childBudget.OptionalCapTokens = (in.RootBudget.MaxTokens * uint64(shareBps)) / 10000
			if childBudget.OptionalCapTokens == 0 {
				childBudget.OptionalCapTokens = 1
			}
		}
		if in.RootBudget.MaxWeightedUnits > 0 {
			childBudget.OptionalCapUnits = (in.RootBudget.MaxWeightedUnits * uint64(shareBps)) / 10000
			if childBudget.OptionalCapUnits == 0 {
				childBudget.OptionalCapUnits = 1
			}
		}
	}
	if in.RequestedBudget != nil {
		if in.RequestedBudget.OptionalCapTokens > 0 && (childBudget.OptionalCapTokens == 0 || in.RequestedBudget.OptionalCapTokens < childBudget.OptionalCapTokens) {
			childBudget.OptionalCapTokens = in.RequestedBudget.OptionalCapTokens
			if childBudget.BaselineTokens == 0 {
				childBudget.BaselineTokens = in.CoordBaselineTokens
			}
		}
		if in.RequestedBudget.OptionalCapUnits > 0 && (childBudget.OptionalCapUnits == 0 || in.RequestedBudget.OptionalCapUnits < childBudget.OptionalCapUnits) {
			childBudget.OptionalCapUnits = in.RequestedBudget.OptionalCapUnits
		}
	}
	// Hard wall-clock deadline inherited via min(parentDeadline, now+childPolicy.TTLSeconds).
	var deadline time.Time
	if in.ParentBudget != nil && in.ParentBudget.DeadlineAtUTC != "" {
		if parsed, pErr := time.Parse(time.RFC3339Nano, in.ParentBudget.DeadlineAtUTC); pErr == nil {
			deadline = parsed
		}
	}
	if in.ChildPolicy.TTLSeconds > 0 {
		reqDL := in.Now.Add(time.Duration(in.ChildPolicy.TTLSeconds) * time.Second)
		if deadline.IsZero() || reqDL.Before(deadline) {
			deadline = reqDL
		}
	}
	if !deadline.IsZero() {
		childBudget.DeadlineAtUTC = deadline.UTC().Format(time.RFC3339Nano)
	}
	return childBudget
}

// ProjectRemoteChildBudget returns a child budget initialized from a signed
// DelegationGrant's budget with child policy IdleTTLSeconds fallback.
func ProjectRemoteChildBudget(grantBudget model.TreeBudget, childPolicy model.RecursionPolicy) model.TreeBudget {
	out := grantBudget
	if out.IdleTTLSeconds == 0 {
		out.IdleTTLSeconds = childPolicy.IdleTTLSeconds
	}
	return out
}

// ApplyAllocatedChildBudget attaches signed chargeledger allocation metadata to
// a projected child TreeBudget without mutating the input.
func ApplyAllocatedChildBudget(b model.TreeBudget, amount, seq uint64, receiptHeadHex, stateRootHex string) model.TreeBudget {
	b.AllocatedTokens = amount
	b.LedgerSeq = seq
	b.LedgerReceiptHead = receiptHeadHex
	b.LedgerStateRoot = stateRootHex
	return b
}

// ProjectTreeNodeBudget computes the detached TreeBudget and clamped [0,100]
// utilization percentage for a SwarmTreeNode summary.
func ProjectTreeNodeBudget(nodeBudget *model.TreeBudget, depth int, hasTracker bool, rootBudget model.TreeBudget, liveUsedTokens uint64) (*model.TreeBudget, float64) {
	budget := model.CloneTreeBudget(nodeBudget)
	if !hasTracker {
		return budget, 0
	}
	rb := rootBudget
	if liveUsedTokens > rb.UsedTokens {
		rb.UsedTokens = liveUsedTokens
	}
	if budget == nil && (rb.MaxTokens > 0 || rb.MaxWeightedUnits > 0 || rb.UsedTokens > 0) {
		rbCopy := rb
		budget = &rbCopy
	} else if budget != nil && depth == 0 {
		if rb.UsedTokens > budget.UsedTokens {
			budget.UsedTokens = rb.UsedTokens
		}
		if rb.UsedWeightedUnits > budget.UsedWeightedUnits {
			budget.UsedWeightedUnits = rb.UsedWeightedUnits
		}
	}
	var budgetPct float64
	if rb.MaxTokens > 0 {
		budgetPct = (float64(rb.UsedTokens) * 100.0) / float64(rb.MaxTokens)
	} else if rb.MaxWeightedUnits > 0 {
		budgetPct = (float64(rb.UsedWeightedUnits) * 100.0) / float64(rb.MaxWeightedUnits)
	}
	if budgetPct > 100 {
		budgetPct = 100
	}
	return budget, budgetPct
}

// ProjectRollupTokenTotal sums deduplicated local, remote-tracked, and nested
// remote-archive token usage for a ChildSwarmProofRollup.
func ProjectRollupTokenTotal(localTokens, remoteTokens uint64, directChildren []model.ChildRollupRef) uint64 {
	total := localTokens + remoteTokens
	for _, sub := range directChildren {
		if sub.RemoteProofBundleSHA256 != "" {
			total += sub.ResourceTotals.Used
		}
	}
	return total
}

// BuildBudgetWarning80 formats the one-shot 80% TreeBudget warning message and
// corresponding AttentionEvent.
func BuildBudgetWarning80(swarmID string, boardSeq, used, maxTokens uint64, now time.Time) (string, model.AttentionEvent) {
	msg := fmt.Sprintf("TreeBudget warning: reached >=80%% utilization (%d/%d tokens)", used, maxTokens)
	ev := model.AttentionEvent{
		ID:        fmt.Sprintf("budget-80-%s-%d", swarmID, boardSeq),
		Timestamp: now,
		Kind:      "system",
		Summary:   msg,
	}
	return msg, ev
}
