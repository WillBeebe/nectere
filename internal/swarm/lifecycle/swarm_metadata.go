package lifecycle

import (
	"errors"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// RestoreMetadata imports only the swarm header and its auxiliary records.
// The member, task, Accord and attention owners hydrate independently.
func (a *Aggregate) RestoreMetadata(st *model.SwarmSnapshot) {
	if st == nil {
		a.meta = nil
		return
	}
	m := *st
	m.Attention, m.Tasks, m.TaskOrder, m.Members, m.Accords, m.AccordOrder = nil, nil, nil, nil, nil, nil
	a.meta = model.CloneSwarmSnapshot(&m)
}

func (a *Aggregate) Hydrated() bool                 { return a.meta != nil }
func (a *Aggregate) Metadata() *model.SwarmSnapshot { return model.CloneSwarmSnapshot(a.meta) }
func (a *Aggregate) Touch(now time.Time)            { a.meta.UpdatedAt = now }
func (a *Aggregate) InstallPlanHead(head string)    { a.meta.NexumPlanHead = head }
func (a *Aggregate) AdvanceCommitmentHeight(height uint64) {
	a.meta.Height = max(a.meta.Height, height)
}
func (a *Aggregate) RestorePlanPosition(height uint64, head string) {
	a.meta.Height, a.meta.NexumPlanHead = height, head
}
func (a *Aggregate) AssignSupervisor(id string) { a.meta.SupervisorConvID = id }
func (a *Aggregate) SetPaused(paused bool)      { a.meta.Paused = paused }
func (a *Aggregate) SetArchived(archived bool)  { a.meta.Archived = archived }
func (a *Aggregate) AllocateBoardEntry(e model.BoardEntry, at time.Time) model.BoardEntry {
	a.meta.BoardSeq++
	e.Seq = a.meta.BoardSeq
	if e.Timestamp.IsZero() {
		e.Timestamp = at
	}
	return e
}
func (a *Aggregate) ObserveBoardSequence(seq uint64)         { a.meta.BoardSeq = max(a.meta.BoardSeq, seq) }
func (a *Aggregate) RecordEpoch(cmd EpochStatusCommand) bool { return ApplyEpochStatus(a.meta, cmd) }
func (a *Aggregate) InstallChildLineage(lineage *model.SwarmLineage) {
	a.meta.Lineage = model.CloneSwarmLineage(lineage)
}
func (a *Aggregate) SetVerifierPool(id string) { a.meta.Lineage.VerifierPoolSwarmID = id }
func (a *Aggregate) SetRemoteParent(peer string, depth int) {
	if a.meta.Lineage == nil {
		a.meta.Lineage = &model.SwarmLineage{RootSwarmID: a.meta.SwarmID, Depth: depth}
	}
	a.meta.Lineage.RemoteParentPeer = peer
}
func (a *Aggregate) SeedBlackboard(entries []model.BlackboardEntry, at time.Time) {
	a.meta.SeededBlackboard = cloneBlackboard(entries)
	a.Touch(at)
}
func cloneBlackboard(entries []model.BlackboardEntry) []model.BlackboardEntry {
	out := slices.Clone(entries)
	for i := range out {
		out[i].Files = slices.Clone(entries[i].Files)
	}
	return out
}

type BudgetReceipt struct {
	Seq             uint64
	Head, StateRoot string
	Allocated, Cap  *uint64
}

func (a *Aggregate) RecordBudgetReceipt(r BudgetReceipt, at time.Time) bool {
	if a.meta.Budget == nil {
		a.meta.Budget = &model.TreeBudget{}
	}
	b := a.meta.Budget
	if b.LedgerSeq > r.Seq {
		return false
	}
	b.LedgerSeq, b.LedgerReceiptHead, b.LedgerStateRoot = r.Seq, r.Head, r.StateRoot
	if r.Allocated != nil {
		b.AllocatedTokens = *r.Allocated
	}
	if r.Cap != nil {
		b.OptionalCapTokens = *r.Cap
	}
	a.Touch(at)
	return true
}

func (a *Aggregate) RecordBudgetUsage(tokens, units uint64, warned bool) {
	if b := a.meta.Budget; b != nil {
		b.UsedTokens, b.UsedWeightedUnits, b.Warned80 = tokens, units, warned
	}
}
func (a *Aggregate) InitializeConstitution(text, hash string) {
	if a.meta.ConstitutionalL0 == "" || a.meta.ConstitutionalL0Hash == "" {
		a.meta.ConstitutionalL0, a.meta.ConstitutionalL0Hash = text, hash
	}
}

// AppendVerifiedDirective installs a signed receipt checked by the steering service.
func (a *Aggregate) AppendVerifiedDirective(expected uint64, record model.PersistedSteerDirective) error {
	if a.meta.SteeringEpoch != expected || record.Signed.Directive.Epoch != expected+1 {
		return errors.New("steering epoch changed before publication")
	}
	verified := model.ClonePersistedSteerDirectives([]model.PersistedSteerDirective{record})[0]
	a.meta.SteeringDirectives = append(a.meta.SteeringDirectives, verified)
	a.meta.SteeringEpoch = verified.Signed.Directive.Epoch
	a.Touch(verified.CreatedAt)
	return nil
}
func (a *Aggregate) SetTerminalStatus(status string, now time.Time) error {
	switch status {
	case model.SwarmStatusCompleted, model.SwarmStatusCancelled:
	default:
		return errors.New("invalid terminal swarm status")
	}
	a.meta.Status = status
	a.Touch(now)
	return nil
}

// SetTerminalMetadata records optional non-empty reason and disposition fields
// (such as stalled_no_progress / stalled) alongside a terminal swarm status.
func (a *Aggregate) SetTerminalMetadata(reason, disposition string) {
	if a.meta == nil {
		return
	}
	if reason != "" {
		a.meta.PruneReason = reason
	}
	if disposition != "" {
		a.meta.PruneDisposition = disposition
	}
}

// SetMetricOutcome freezes the persisted numeric root outcome once at terminal commit.
func (a *Aggregate) SetMetricOutcome(o *model.MetricRootOutcome) {
	if a == nil || a.meta == nil || o == nil || a.meta.MetricOutcome != nil {
		return
	}
	a.meta.MetricOutcome = model.CloneMetricRootOutcome(o)
}

func (a *Aggregate) MetricOutcome() *model.MetricRootOutcome {
	if a == nil || a.meta == nil {
		return nil
	}
	return model.CloneMetricRootOutcome(a.meta.MetricOutcome)
}
func (a *Aggregate) MarkPruned(reason, disposition string, now time.Time) {
	a.meta.Status, a.meta.PruneReason, a.meta.PruneDisposition = model.SwarmStatusPruned, reason, disposition
	a.meta.PrunedAt = &now
	a.Touch(now)
}

func (a *Aggregate) SwarmID() string { return a.meta.SwarmID }

func (a *Aggregate) Title() string { return a.meta.Title }

func (a *Aggregate) GoalPurpose() string { return a.meta.GoalPurpose }

func (a *Aggregate) Constraints() string { return a.meta.Constraints }

func (a *Aggregate) Status() string { return a.meta.Status }

func (a *Aggregate) PermissionPolicy() string { return a.meta.PermissionPolicy }

func (a *Aggregate) PlacementPolicy() string { return a.meta.PlacementPolicy }

func (a *Aggregate) AutoSettle() bool { return a.meta.AutoSettle }

func (a *Aggregate) AutoDispatch() bool { return a.meta.AutoDispatch }

func (a *Aggregate) AutoDispatchExplicit() bool { return a.meta.AutoDispatchExplicit }

func (a *Aggregate) AutoEscalate() bool { return a.meta.AutoEscalate }

func (a *Aggregate) EscalationLadder() []string { return slices.Clone(a.meta.EscalationLadder) }

func (a *Aggregate) MaxAutoRework() int { return a.meta.MaxAutoRework }

func (a *Aggregate) InfraRetryBudget() int { return a.meta.InfraRetryBudget }

func (a *Aggregate) AnnealingMode() string { return a.meta.AnnealingMode }

func (a *Aggregate) AutoDepthDecay() bool { return a.meta.AutoDepthDecay }

func (a *Aggregate) WTUOffloadCtxTokens() int { return a.meta.WTUOffloadCtxTokens }

func (a *Aggregate) DefaultWitnessStrategy() string { return a.meta.DefaultWitnessStrategy }

func (a *Aggregate) DefaultWitnessCount() int { return a.meta.DefaultWitnessCount }

func (a *Aggregate) RequireStrictCrossFamily() bool { return a.meta.RequireStrictCrossFamily }

func (a *Aggregate) AllowPrefixStealAfterSec() int { return a.meta.AllowPrefixStealAfterSec }

func (a *Aggregate) PathLeaseMode() string { return a.meta.PathLeaseMode }

func (a *Aggregate) ConstitutionalL0() string { return a.meta.ConstitutionalL0 }

func (a *Aggregate) ConstitutionalL0Hash() string { return a.meta.ConstitutionalL0Hash }

func (a *Aggregate) SteeringDirectives() []model.PersistedSteerDirective {
	return model.ClonePersistedSteerDirectives(a.meta.SteeringDirectives)
}

func (a *Aggregate) SteeringEpoch() uint64 { return a.meta.SteeringEpoch }

func (a *Aggregate) Lineage() *model.SwarmLineage { return model.CloneSwarmLineage(a.meta.Lineage) }

func (a *Aggregate) Recursion() *model.RecursionPolicy {
	return model.CloneRecursionPolicy(a.meta.Recursion)
}

func (a *Aggregate) Budget() *model.TreeBudget { return model.CloneTreeBudget(a.meta.Budget) }

func (a *Aggregate) PruneReason() string { return a.meta.PruneReason }

func (a *Aggregate) WorkspaceURIs() []string { return slices.Clone(a.meta.WorkspaceURIs) }

func (a *Aggregate) CoordinatorConvID() string { return a.meta.CoordinatorConvID }

func (a *Aggregate) Planner() string     { return a.meta.Planner }
func (a *Aggregate) NexumGoalID() string { return a.meta.NexumGoalID }

func (a *Aggregate) NexumPlanHead() string { return a.meta.NexumPlanHead }

func (a *Aggregate) Height() uint64 { return a.meta.Height }

func (a *Aggregate) BoardSeq() uint64 { return a.meta.BoardSeq }

func (a *Aggregate) SeededBlackboard() []model.BlackboardEntry {
	return cloneBlackboard(a.meta.SeededBlackboard)
}

func (a *Aggregate) RuntimeMetrics() *model.SwarmRuntimeMetrics { return a.Metadata().RuntimeMetrics }

func (a *Aggregate) GoalStoreMode() string { return a.meta.GoalStoreMode }

func (a *Aggregate) ConsensusMode() string { return a.meta.ConsensusMode }

func (a *Aggregate) ProtocolVersion() int { return a.meta.ProtocolVersion }

func (a *Aggregate) EpochHeight() uint64 { return a.meta.EpochHeight }

func (a *Aggregate) EpochHead() string { return a.meta.EpochHead }

func (a *Aggregate) StateRoot() string { return a.meta.StateRoot }

func (a *Aggregate) Archived() bool { return a.meta.Archived }

func (a *Aggregate) Paused() bool { return a.meta.Paused }

func (a *Aggregate) CreatedAt() time.Time { return a.meta.CreatedAt }

func (a *Aggregate) UpdatedAt() time.Time { return a.meta.UpdatedAt }

func (a *Aggregate) DynamicModelPolicy() *model.DynamicModelPolicy {
	if a == nil || a.meta == nil {
		return nil
	}
	return model.CloneDynamicModelPolicy(a.meta.DynamicModelPolicy)
}

func (a *Aggregate) SetDynamicModelPolicy(p *model.DynamicModelPolicy) {
	if a == nil || a.meta == nil {
		return
	}
	a.meta.DynamicModelPolicy = model.CloneDynamicModelPolicy(p)
}
