package model

import (
	"slices"
	"time"

	worktree "github.com/WillBeebe/nectere/v2/internal/worktree/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// CloneWorktreeInfo preserves the detached-copy behavior of the public swarm view.
func CloneWorktreeInfo(wt *worktree.Info) *worktree.Info {
	if wt == nil {
		return nil
	}
	cp := *wt
	return &cp
}

// CloneBoardEntry preserves the detached-copy behavior of the public swarm view.
func CloneBoardEntry(e BoardEntry) BoardEntry {
	cp := e
	cp.Mentions = slices.Clone(e.Mentions)
	if e.Meta != nil {
		cp.Meta = make(map[string]string, len(e.Meta))
		for k, v := range e.Meta {
			cp.Meta[k] = v
		}
	}
	return cp
}

// CloneMember preserves the detached-copy behavior of the public swarm view.
func CloneMember(m *MemberRecord) *MemberRecord {
	if m == nil {
		return nil
	}
	cp := *m
	cp.Permissions = slices.Clone(m.Permissions)
	cp.CapabilityTags = slices.Clone(m.CapabilityTags)
	cp.Worktree = CloneWorktreeInfo(m.Worktree)
	cp.Subscriptions = slices.Clone(m.Subscriptions)
	if m.ExecTokenExpiresAt != nil {
		t := *m.ExecTokenExpiresAt
		cp.ExecTokenExpiresAt = &t
	}
	return &cp
}

// ClonePendingReclaimSpec preserves the detached-copy behavior of the public swarm view.
func ClonePendingReclaimSpec(pr *PendingReclaimSpec) *PendingReclaimSpec {
	if pr == nil {
		return nil
	}
	cp := *pr
	cp.Witnesses = slices.Clone(pr.Witnesses)
	return &cp
}

// CloneTask preserves the detached-copy behavior of the public swarm view.
func CloneTask(t *TaskRecord) *TaskRecord {
	if t == nil {
		return nil
	}
	cp := *t
	cp.CapabilityTags = slices.Clone(t.CapabilityTags)
	cp.OwnedPaths = slices.Clone(t.OwnedPaths)
	cp.ReadPaths = slices.Clone(t.ReadPaths)
	cp.ChildSwarmIDs = slices.Clone(t.ChildSwarmIDs)
	cp.ChildRollupDigests = slices.Clone(t.ChildRollupDigests)
	cp.PendingReclaim = ClonePendingReclaimSpec(t.PendingReclaim)
	cp.Outputs = slices.Clone(t.Outputs)
	cp.FailureOutputs = slices.Clone(t.FailureOutputs)
	cp.PendingDeps = slices.Clone(t.PendingDeps)
	cp.PinnedDeps = slices.Clone(t.PinnedDeps)
	cp.GateDeps = slices.Clone(t.GateDeps)
	cp.ContextRefs = slices.Clone(t.ContextRefs)
	cp.PriorSplitApprovers = slices.Clone(t.PriorSplitApprovers)
	cp.RequiredWitnesses = slices.Clone(t.RequiredWitnesses)
	cp.Reviews = slices.Clone(t.Reviews)
	for i := range cp.Reviews {
		if cp.Reviews[i].Attestation != nil {
			attCp := *cp.Reviews[i].Attestation
			cp.Reviews[i].Attestation = &attCp
		}
	}
	if t.ReportAttestation != nil {
		attCp := *t.ReportAttestation
		cp.ReportAttestation = &attCp
	}
	cp.SuccessorSpecs = slices.Clone(t.SuccessorSpecs)
	cp.SupersededBy = slices.Clone(t.SupersededBy)
	cp.PriorTaskIDs = slices.Clone(t.PriorTaskIDs)
	cp.LifecycleReceipt = CloneTaskLifecycleReceiptPtr(t.LifecycleReceipt)
	cp.ReviewSlotState = CloneReviewSlotTaskState(t.ReviewSlotState)
	cp.MissingObligations = slices.Clone(t.MissingObligations)
	cp.Lease = CloneNexTaskLease(t.Lease)
	if t.ReportedAt != nil {
		rt := *t.ReportedAt
		cp.ReportedAt = &rt
	}
	if t.ClaimedAt != nil {
		ca := *t.ClaimedAt
		cp.ClaimedAt = &ca
	}
	if t.FirstReadyAt != nil {
		fr := *t.FirstReadyAt
		cp.FirstReadyAt = &fr
	}
	if t.PhaseEnteredAt != nil {
		pe := *t.PhaseEnteredAt
		cp.PhaseEnteredAt = &pe
	}
	if t.PhaseDurationsMs != nil {
		cp.PhaseDurationsMs = make(map[string]int64, len(t.PhaseDurationsMs))
		for k, v := range t.PhaseDurationsMs {
			cp.PhaseDurationsMs[k] = v
		}
	}
	if t.Artifacts != nil {
		cp.Artifacts = make(map[string]nex.ArtifactRef, len(t.Artifacts))
		for k, v := range t.Artifacts {
			cp.Artifacts[k] = v
		}
	}
	if t.Result != nil {
		resCp := *t.Result
		resCp.Lease = *CloneNexTaskLease(&t.Result.Lease)
		resCp.Artifacts = slices.Clone(t.Result.Artifacts)
		cp.Result = &resCp
	}
	return &cp
}

// CloneAccordOptionSpec preserves the detached-copy behavior of the public swarm view.
func CloneAccordOptionSpec(o AccordOptionSpec) AccordOptionSpec {
	cp := o
	cp.RequireEvidenceTasks = slices.Clone(o.RequireEvidenceTasks)
	cp.ExtraMandatoryRoles = slices.Clone(o.ExtraMandatoryRoles)
	return cp
}

// CloneOptionTally preserves the detached-copy behavior of the public swarm view.
func CloneOptionTally(t nex.OptionTally) nex.OptionTally {
	out := t
	out.SatisfiedEvidenceIDs = slices.Clone(t.SatisfiedEvidenceIDs)
	out.FailedPredicates = slices.Clone(t.FailedPredicates)
	out.Approvers = slices.Clone(t.Approvers)
	out.Dissenters = slices.Clone(t.Dissenters)
	out.Abstainers = slices.Clone(t.Abstainers)
	out.MissingRoles = slices.Clone(t.MissingRoles)
	out.Vetoers = slices.Clone(t.Vetoers)
	out.DisqualificationReasons = slices.Clone(t.DisqualificationReasons)
	return out
}

// CloneAccordOutcome preserves the detached-copy behavior of the public swarm view.
func CloneAccordOutcome(o *AccordOutcome) *AccordOutcome {
	if o == nil {
		return nil
	}
	cp := *o
	if o.WinningBinding != nil {
		wb := *o.WinningBinding
		if wb.ProtocolSpecV3 != nil {
			ps := CloneNexProtocolSpec(*wb.ProtocolSpecV3)
			wb.ProtocolSpecV3 = &ps
		}
		if wb.TaskSpec != nil {
			ts := CloneNexTaskSpec(*wb.TaskSpec)
			wb.TaskSpec = &ts
		}
		cp.WinningBinding = &wb
	}
	if o.Tallies != nil {
		cp.Tallies = make([]nex.OptionTally, len(o.Tallies))
		for i, tl := range o.Tallies {
			cp.Tallies[i] = CloneOptionTally(tl)
		}
	}
	if o.WinningOptionDissents != nil {
		cp.WinningOptionDissents = make([]nex.RecordedVote, len(o.WinningOptionDissents))
		for i, v := range o.WinningOptionDissents {
			vCp := v
			vCp.DomainRoles = slices.Clone(v.DomainRoles)
			cp.WinningOptionDissents[i] = vCp
		}
	}
	if o.WinningOptionVetoes != nil {
		cp.WinningOptionVetoes = make([]nex.RecordedVeto, len(o.WinningOptionVetoes))
		for i, v := range o.WinningOptionVetoes {
			vCp := v
			vCp.DomainRoles = slices.Clone(v.DomainRoles)
			vCp.EvidenceIDs = slices.Clone(v.EvidenceIDs)
			cp.WinningOptionVetoes[i] = vCp
		}
	}
	if o.EvidenceSummary != nil {
		cp.EvidenceSummary = make([]nex.VerifiedEvidenceFact, len(o.EvidenceSummary))
		for i, f := range o.EvidenceSummary {
			fCp := f
			fCp.DissentingWitnesses = slices.Clone(f.DissentingWitnesses)
			fCp.ReviewingWitnesses = slices.Clone(f.ReviewingWitnesses)
			fCp.MissingWitnesses = slices.Clone(f.MissingWitnesses)
			fCp.Participants = slices.Clone(f.Participants)
			fCp.Artifacts = slices.Clone(f.Artifacts)
			fCp.ArtifactRefs = slices.Clone(f.ArtifactRefs)
			fCp.SuccessorSpecs = slices.Clone(f.SuccessorSpecs)
			cp.EvidenceSummary[i] = fCp
		}
	}
	cp.TiedOptionIDs = slices.Clone(o.TiedOptionIDs)
	return &cp
}

// CloneAccord preserves the detached-copy behavior of the public swarm view.
func CloneAccord(a *AccordRecord) *AccordRecord {
	if a == nil {
		return nil
	}
	cp := *a
	if a.GatePin != nil {
		gp := *a.GatePin
		cp.GatePin = &gp
	}
	if a.ProposalPolicy != nil {
		pp := *a.ProposalPolicy
		cp.ProposalPolicy = &pp
	}
	cp.Voters = slices.Clone(a.Voters)
	cp.SubcommitteeMembers = slices.Clone(a.SubcommitteeMembers)
	cp.DeriveFromTasks = slices.Clone(a.DeriveFromTasks)
	cp.ReleasedRationales = slices.Clone(a.ReleasedRationales)
	if a.Weights != nil {
		cp.Weights = make(map[string]uint64, len(a.Weights))
		for k, v := range a.Weights {
			cp.Weights[k] = v
		}
	}
	if a.VoterRoles != nil {
		cp.VoterRoles = make(map[string][]string, len(a.VoterRoles))
		for k, v := range a.VoterRoles {
			cp.VoterRoles[k] = slices.Clone(v)
		}
	}
	cp.MandatoryRoles = slices.Clone(a.MandatoryRoles)
	cp.EvidenceTasks = slices.Clone(a.EvidenceTasks)
	cp.EvidenceProtocols = slices.Clone(a.EvidenceProtocols)
	cp.SuccessorSpecs = CloneProtocolSpecs(a.SuccessorSpecs)
	cp.GuardStatuses = CloneGuardStatuses(a.GuardStatuses)
	cp.ActuatedResults = CloneActuatedResults(a.ActuatedResults)
	if a.Options != nil {
		cp.Options = make([]AccordOptionSpec, len(a.Options))
		for i, o := range a.Options {
			cp.Options[i] = CloneAccordOptionSpec(o)
		}
	}
	cp.Ballots = slices.Clone(a.Ballots)
	if a.FinalizedVoters != nil {
		cp.FinalizedVoters = make(map[string]bool, len(a.FinalizedVoters))
		for k, v := range a.FinalizedVoters {
			cp.FinalizedVoters[k] = v
		}
	}
	if a.Vetoes != nil {
		cp.Vetoes = make([]AccordVetoRecord, len(a.Vetoes))
		for i, v := range a.Vetoes {
			vCp := v
			vCp.EvidenceIDs = slices.Clone(v.EvidenceIDs)
			cp.Vetoes[i] = vCp
		}
	}
	cp.Outcome = CloneAccordOutcome(a.Outcome)
	if a.GateResolution != nil {
		grCp := *a.GateResolution
		cp.GateResolution = &grCp
	}
	return &cp
}

// CloneDelegationGrant preserves the detached-copy behavior of the public swarm view.
func CloneDelegationGrant(g *DelegationGrant) *DelegationGrant {
	if g == nil {
		return nil
	}
	cp := *g
	cp.PathEnvelope = slices.Clone(g.PathEnvelope)
	cp.ParentAuthorityPub = nex.Public{Signing: slices.Clone(g.ParentAuthorityPub.Signing), Encryption: slices.Clone(g.ParentAuthorityPub.Encryption)}
	return &cp
}

// CloneSwarmLineage preserves the detached-copy behavior of the public swarm view.
func CloneSwarmLineage(l *SwarmLineage) *SwarmLineage {
	if l == nil {
		return nil
	}
	cp := *l
	cp.AncestorTasks = slices.Clone(l.AncestorTasks)
	cp.AncestorWitnessIDs = slices.Clone(l.AncestorWitnessIDs)
	cp.PathEnvelope = slices.Clone(l.PathEnvelope)
	cp.ParentLease = CloneNexParentLeaseRef(l.ParentLease)
	cp.SubLeaseEnvelope = CloneNexAttenuatedEnvelope(l.SubLeaseEnvelope)
	cp.DelegationGrant = CloneDelegationGrant(l.DelegationGrant)
	if len(l.GrantChain) > 0 {
		cp.GrantChain = make([]DelegationGrant, len(l.GrantChain))
		for i := range l.GrantChain {
			cp.GrantChain[i] = *CloneDelegationGrant(&l.GrantChain[i])
		}
	}
	cp.LineageConvIDs = slices.Clone(l.LineageConvIDs)
	cp.ChildSwarmIDs = slices.Clone(l.ChildSwarmIDs)
	return &cp
}

// CloneRecursionPolicy preserves the detached-copy behavior of the public swarm view.
func CloneRecursionPolicy(r *RecursionPolicy) *RecursionPolicy {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

// CloneTreeBudget preserves the detached-copy behavior of the public swarm view.
func CloneTreeBudget(b *TreeBudget) *TreeBudget {
	if b == nil {
		return nil
	}
	cp := *b
	return &cp
}

// CloneAutoPausePolicy preserves the detached-copy behavior of the public swarm view.
func CloneAutoPausePolicy(p *AutoPausePolicy) *AutoPausePolicy {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}

// CloneDynamicModelPolicy returns a detached copy of p (nil stays nil).
func CloneDynamicModelPolicy(p *DynamicModelPolicy) *DynamicModelPolicy {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}

// CloneMetricRootOutcome returns a detached copy of o (nil stays nil).
func CloneMetricRootOutcome(o *MetricRootOutcome) *MetricRootOutcome {
	if o == nil {
		return nil
	}
	cp := *o
	return &cp
}

type clonedSnapBox struct {
	snap  SwarmSnapshot
	rm    SwarmRuntimeMetrics
	mo    MetricRootOutcome
	lin   SwarmLineage
	rec   RecursionPolicy
	bud   TreeBudget
	pause AutoPausePolicy
	dmp   DynamicModelPolicy
}

func cloneStringsInto(slab []string, pos *int, src []string) []string {
	if src == nil {
		return nil
	}
	if len(src) == 0 {
		return []string{}
	}
	start := *pos
	end := start + len(src)
	*pos = end
	dst := slab[start:end:end]
	copy(dst, src)
	return dst
}

func cloneTimeInto(slab []time.Time, pos *int, src *time.Time) *time.Time {
	if src == nil {
		return nil
	}
	idx := *pos
	*pos = idx + 1
	slab[idx] = *src
	return &slab[idx]
}

// CloneSwarmSnapshot preserves the detached-copy behavior of the public swarm view
// while coalescing small heap allocations into contiguous capacity-clamped slabs.
func CloneSwarmSnapshot(st *SwarmSnapshot) *SwarmSnapshot {
	if st == nil {
		return nil
	}
	// Pre-compute exact string-slice and *time.Time slab sizes to replace dozens of small
	// heap allocations per clone with contiguous capacity-clamped slabs ([:n:n] isolation).
	strCount := len(st.EscalationLadder) + len(st.WorkspaceURIs) + len(st.TaskOrder) + len(st.AccordOrder)
	if st.Lineage != nil {
		strCount += len(st.Lineage.AncestorWitnessIDs) +
			len(st.Lineage.PathEnvelope) + len(st.Lineage.LineageConvIDs) + len(st.Lineage.ChildSwarmIDs)
	}
	for i := range st.SeededBlackboard {
		strCount += len(st.SeededBlackboard[i].Files)
	}
	timeCount := 0
	if st.PrunedAt != nil {
		timeCount++
	}
	if st.RuntimeMetrics != nil && st.RuntimeMetrics.LastSampleAt != nil {
		timeCount++
	}
	for _, mem := range st.Members {
		if mem == nil {
			continue
		}
		strCount += len(mem.Permissions) + len(mem.CapabilityTags) + len(mem.Subscriptions)
		if mem.ExecTokenExpiresAt != nil {
			timeCount++
		}
	}
	for _, t := range st.Tasks {
		if t == nil {
			continue
		}
		strCount += len(t.CapabilityTags) + len(t.OwnedPaths) + len(t.ReadPaths) +
			len(t.ChildSwarmIDs) + len(t.ChildRollupDigests) + len(t.Outputs) +
			len(t.FailureOutputs) + len(t.PriorSplitApprovers) + len(t.RequiredWitnesses) +
			len(t.SuccessorSpecs) + len(t.SupersededBy) + len(t.PriorTaskIDs) + len(t.MissingObligations)
		if t.ReportedAt != nil {
			timeCount++
		}
		if t.ClaimedAt != nil {
			timeCount++
		}
		if t.FirstReadyAt != nil {
			timeCount++
		}
		if t.PhaseEnteredAt != nil {
			timeCount++
		}
	}
	var strSlab []string
	if strCount > 0 {
		strSlab = make([]string, strCount)
	}
	strPos := 0
	var timeSlab []time.Time
	if timeCount > 0 {
		timeSlab = make([]time.Time, timeCount)
	}
	timePos := 0

	box := &clonedSnapBox{snap: *st}
	cp := &box.snap
	if st.RuntimeMetrics != nil {
		box.rm = *st.RuntimeMetrics
		box.rm.LastSampleAt = cloneTimeInto(timeSlab, &timePos, st.RuntimeMetrics.LastSampleAt)
		cp.RuntimeMetrics = &box.rm
	}
	if st.MetricOutcome != nil {
		box.mo = *st.MetricOutcome
		cp.MetricOutcome = &box.mo
	}
	if st.Lineage != nil {
		l := st.Lineage
		box.lin = *l
		box.lin.AncestorTasks = slices.Clone(l.AncestorTasks)
		box.lin.AncestorWitnessIDs = cloneStringsInto(strSlab, &strPos, l.AncestorWitnessIDs)
		box.lin.PathEnvelope = cloneStringsInto(strSlab, &strPos, l.PathEnvelope)
		box.lin.ParentLease = CloneNexParentLeaseRef(l.ParentLease)
		box.lin.SubLeaseEnvelope = CloneNexAttenuatedEnvelope(l.SubLeaseEnvelope)
		box.lin.DelegationGrant = CloneDelegationGrant(l.DelegationGrant)
		if len(l.GrantChain) > 0 {
			box.lin.GrantChain = make([]DelegationGrant, len(l.GrantChain))
			for i := range l.GrantChain {
				box.lin.GrantChain[i] = *CloneDelegationGrant(&l.GrantChain[i])
			}
		} else if l.GrantChain != nil {
			box.lin.GrantChain = []DelegationGrant{}
		}
		box.lin.LineageConvIDs = cloneStringsInto(strSlab, &strPos, l.LineageConvIDs)
		box.lin.ChildSwarmIDs = cloneStringsInto(strSlab, &strPos, l.ChildSwarmIDs)
		cp.Lineage = &box.lin
	}
	if st.Recursion != nil {
		box.rec = *st.Recursion
		cp.Recursion = &box.rec
	}
	if st.Budget != nil {
		box.bud = *st.Budget
		cp.Budget = &box.bud
	}
	if st.AutoPausePolicy != nil {
		box.pause = *st.AutoPausePolicy
		cp.AutoPausePolicy = &box.pause
	}
	if st.DynamicModelPolicy != nil {
		box.dmp = *st.DynamicModelPolicy
		cp.DynamicModelPolicy = &box.dmp
	}
	cp.EscalationLadder = cloneStringsInto(strSlab, &strPos, st.EscalationLadder)
	cp.SteeringDirectives = ClonePersistedSteerDirectives(st.SteeringDirectives)
	cp.WorkspaceURIs = cloneStringsInto(strSlab, &strPos, st.WorkspaceURIs)
	cp.DeliveryTargets = slices.Clone(st.DeliveryTargets)
	cp.PrunedAt = cloneTimeInto(timeSlab, &timePos, st.PrunedAt)
	cp.TaskOrder = cloneStringsInto(strSlab, &strPos, st.TaskOrder)
	cp.AccordOrder = cloneStringsInto(strSlab, &strPos, st.AccordOrder)
	cp.Attention = slices.Clone(st.Attention)
	for i := range cp.Attention {
		cp.Attention[i] = CloneAttentionEvent(cp.Attention[i])
	}
	if len(st.SeededBlackboard) > 0 {
		cp.SeededBlackboard = make([]BlackboardEntry, len(st.SeededBlackboard))
		for i := range st.SeededBlackboard {
			eb := st.SeededBlackboard[i]
			eb.Files = cloneStringsInto(strSlab, &strPos, eb.Files)
			cp.SeededBlackboard[i] = eb
		}
	} else if st.SeededBlackboard != nil {
		cp.SeededBlackboard = []BlackboardEntry{}
	}
	if st.Members != nil {
		cp.Members = make(map[string]*MemberRecord, len(st.Members))
		if len(st.Members) > 0 {
			memberSlab := make([]MemberRecord, len(st.Members))
			mi := 0
			for k, v := range st.Members {
				if v == nil {
					cp.Members[k] = nil
					continue
				}
				dst := &memberSlab[mi]
				mi++
				*dst = *v
				dst.Permissions = cloneStringsInto(strSlab, &strPos, v.Permissions)
				dst.CapabilityTags = cloneStringsInto(strSlab, &strPos, v.CapabilityTags)
				dst.Worktree = CloneWorktreeInfo(v.Worktree)
				dst.Subscriptions = cloneStringsInto(strSlab, &strPos, v.Subscriptions)
				dst.ExecTokenExpiresAt = cloneTimeInto(timeSlab, &timePos, v.ExecTokenExpiresAt)
				cp.Members[k] = dst
			}
		}
	}
	if st.Tasks != nil {
		cp.Tasks = make(map[string]*TaskRecord, len(st.Tasks))
		if len(st.Tasks) > 0 {
			taskSlab := make([]TaskRecord, len(st.Tasks))
			ti := 0
			for k, v := range st.Tasks {
				if v == nil {
					cp.Tasks[k] = nil
					continue
				}
				dst := &taskSlab[ti]
				ti++
				*dst = *v
				dst.CapabilityTags = cloneStringsInto(strSlab, &strPos, v.CapabilityTags)
				dst.OwnedPaths = cloneStringsInto(strSlab, &strPos, v.OwnedPaths)
				dst.ReadPaths = cloneStringsInto(strSlab, &strPos, v.ReadPaths)
				dst.ChildSwarmIDs = cloneStringsInto(strSlab, &strPos, v.ChildSwarmIDs)
				dst.ChildRollupDigests = cloneStringsInto(strSlab, &strPos, v.ChildRollupDigests)
				dst.PendingReclaim = ClonePendingReclaimSpec(v.PendingReclaim)
				dst.Outputs = cloneStringsInto(strSlab, &strPos, v.Outputs)
				dst.FailureOutputs = cloneStringsInto(strSlab, &strPos, v.FailureOutputs)
				dst.PendingDeps = slices.Clone(v.PendingDeps)
				dst.PinnedDeps = slices.Clone(v.PinnedDeps)
				dst.GateDeps = slices.Clone(v.GateDeps)
				dst.ContextRefs = slices.Clone(v.ContextRefs)
				dst.PriorSplitApprovers = cloneStringsInto(strSlab, &strPos, v.PriorSplitApprovers)
				dst.RequiredWitnesses = cloneStringsInto(strSlab, &strPos, v.RequiredWitnesses)
				dst.Reviews = slices.Clone(v.Reviews)
				for i := range dst.Reviews {
					if dst.Reviews[i].Attestation != nil {
						attCp := *dst.Reviews[i].Attestation
						dst.Reviews[i].Attestation = &attCp
					}
				}
				if v.ReportAttestation != nil {
					attCp := *v.ReportAttestation
					dst.ReportAttestation = &attCp
				}
				dst.SuccessorSpecs = cloneStringsInto(strSlab, &strPos, v.SuccessorSpecs)
				dst.SupersededBy = cloneStringsInto(strSlab, &strPos, v.SupersededBy)
				dst.PriorTaskIDs = cloneStringsInto(strSlab, &strPos, v.PriorTaskIDs)
				dst.LifecycleReceipt = CloneTaskLifecycleReceiptPtr(v.LifecycleReceipt)
				dst.MissingObligations = cloneStringsInto(strSlab, &strPos, v.MissingObligations)
				dst.Lease = CloneNexTaskLease(v.Lease)
				dst.ReportedAt = cloneTimeInto(timeSlab, &timePos, v.ReportedAt)
				dst.ClaimedAt = cloneTimeInto(timeSlab, &timePos, v.ClaimedAt)
				dst.FirstReadyAt = cloneTimeInto(timeSlab, &timePos, v.FirstReadyAt)
				dst.PhaseEnteredAt = cloneTimeInto(timeSlab, &timePos, v.PhaseEnteredAt)
				if v.PhaseDurationsMs != nil {
					dst.PhaseDurationsMs = make(map[string]int64, len(v.PhaseDurationsMs))
					for pk, pv := range v.PhaseDurationsMs {
						dst.PhaseDurationsMs[pk] = pv
					}
				}
				if v.Artifacts != nil {
					dst.Artifacts = make(map[string]nex.ArtifactRef, len(v.Artifacts))
					for ak, av := range v.Artifacts {
						dst.Artifacts[ak] = av
					}
				}
				if v.Result != nil {
					resCp := *v.Result
					resCp.Lease = *CloneNexTaskLease(&v.Result.Lease)
					resCp.Artifacts = slices.Clone(v.Result.Artifacts)
					dst.Result = &resCp
				}
				cp.Tasks[k] = dst
			}
		}
	}
	if st.Accords != nil {
		cp.Accords = make(map[string]*AccordRecord, len(st.Accords))
		if len(st.Accords) > 0 {
			accordSlab := make([]AccordRecord, len(st.Accords))
			ai := 0
			for k, v := range st.Accords {
				if v == nil {
					cp.Accords[k] = nil
					continue
				}
				clonedAcc := CloneAccord(v)
				accordSlab[ai] = *clonedAcc
				cp.Accords[k] = &accordSlab[ai]
				ai++
			}
		}
	}
	return cp
}

// CloneAttentionEvent detaches nested question options and selected answers.
func CloneAttentionEvent(event AttentionEvent) AttentionEvent {
	event.Questions = slices.Clone(event.Questions)
	for i := range event.Questions {
		event.Questions[i].Options = slices.Clone(event.Questions[i].Options)
		event.Questions[i].SelectedOptionIDs = slices.Clone(event.Questions[i].SelectedOptionIDs)
	}
	return event
}

// CloneSwarmLineagePtr preserves the detached-copy behavior of the public swarm view.
func CloneSwarmLineagePtr(lin *SwarmLineage) *SwarmLineage {
	return CloneSwarmLineage(lin)
}

// CloneTreeBudgetPtr preserves the detached-copy behavior of the public swarm view.
func CloneTreeBudgetPtr(b *TreeBudget) *TreeBudget {
	if b == nil {
		return nil
	}
	cp := *b
	return &cp
}

// CloneTaskLifecycleReceiptPtr preserves the detached-copy behavior of the public swarm view.
func CloneTaskLifecycleReceiptPtr(r *TaskLifecycleReceipt) *TaskLifecycleReceipt {
	if r == nil {
		return nil
	}
	cp := *r
	cp.SupersededBy = slices.Clone(r.SupersededBy)
	cp.AuthorityPub = nex.Public{
		Signing:    slices.Clone(r.AuthorityPub.Signing),
		Encryption: slices.Clone(r.AuthorityPub.Encryption),
	}
	return &cp
}

// ClonePersistedSteerDirectives preserves the detached-copy behavior of the public swarm view.
func ClonePersistedSteerDirectives(in []PersistedSteerDirective) []PersistedSteerDirective {
	if len(in) == 0 {
		return nil
	}
	out := make([]PersistedSteerDirective, len(in))
	for i, p := range in {
		cp := p
		cp.Signed.Signature = slices.Clone(p.Signed.Signature)
		sel := p.Signed.Directive.Selector
		sel.Roles, sel.MicroRoles, sel.Subsystems = slices.Clone(sel.Roles), slices.Clone(sel.MicroRoles), slices.Clone(sel.Subsystems)
		sel.ModelFamilies, sel.Tags, sel.AgentIDs = slices.Clone(sel.ModelFamilies), slices.Clone(sel.Tags), slices.Clone(sel.AgentIDs)
		sel.Shards = slices.Clone(sel.Shards)
		cp.Signed.Directive.Selector = sel
		out[i] = cp
	}
	return out
}

// CloneNexParentLeaseRef preserves the detached-copy behavior of the public swarm view.
func CloneNexParentLeaseRef(in *nex.ParentLeaseRef) *nex.ParentLeaseRef {
	if in == nil {
		return nil
	}
	cp := *in
	cp.AncestorWorkers, cp.AncestorWitnesses = slices.Clone(in.AncestorWorkers), slices.Clone(in.AncestorWitnesses)
	return &cp
}

// CloneNexAttenuatedEnvelope preserves the detached-copy behavior of the public swarm view.
func CloneNexAttenuatedEnvelope(in *nex.AttenuatedEnvelope) *nex.AttenuatedEnvelope {
	if in == nil {
		return nil
	}
	cp := *in
	cp.PathPrefixes, cp.ParentPathPrefixes = slices.Clone(in.PathPrefixes), slices.Clone(in.ParentPathPrefixes)
	return &cp
}

// CloneNexTaskLease preserves the detached-copy behavior of the public swarm view.
func CloneNexTaskLease(in *nex.TaskLease) *nex.TaskLease {
	if in == nil {
		return nil
	}
	cp := *in
	cp.ParentLease, cp.Envelope = CloneNexParentLeaseRef(in.ParentLease), CloneNexAttenuatedEnvelope(in.Envelope)
	return &cp
}

// CloneNexProtocolSpec preserves the detached-copy behavior of the public swarm view.
func CloneNexProtocolSpec(ps nex.ProtocolSpecV3) nex.ProtocolSpecV3 {
	cp := ps
	if len(ps.Participants) > 0 {
		cp.Participants = make([]nex.Public, len(ps.Participants))
		for i, p := range ps.Participants {
			cp.Participants[i] = nex.Public{
				Signing:    slices.Clone(p.Signing),
				Encryption: slices.Clone(p.Encryption),
			}
		}
	}
	if len(ps.Stages) > 0 {
		cp.Stages = make([]nex.StageSpec, len(ps.Stages))
		for i, s := range ps.Stages {
			sCp := s
			if s.Quorum != nil {
				qCp := *s.Quorum
				sCp.Quorum = &qCp
			}
			if s.ReviewPolicy != nil {
				rpCp := *s.ReviewPolicy
				sCp.ReviewPolicy = &rpCp
			}
			sCp.AllowedWorkers = slices.Clone(s.AllowedWorkers)
			sCp.AllowedWitnesses = slices.Clone(s.AllowedWitnesses)
			sCp.AllowedDeciders = slices.Clone(s.AllowedDeciders)
			cp.Stages[i] = sCp
		}
	}
	cp.Transitions = slices.Clone(ps.Transitions)
	return cp
}

// CloneNexTaskSpec preserves the detached-copy behavior of the public swarm view.
func CloneNexTaskSpec(ts nex.TaskSpec) nex.TaskSpec {
	cp := ts
	cp.Authority = nex.Public{
		Signing:    slices.Clone(ts.Authority.Signing),
		Encryption: slices.Clone(ts.Authority.Encryption),
	}
	cp.Outputs = slices.Clone(ts.Outputs)
	cp.FailureOutputs = slices.Clone(ts.FailureOutputs)
	cp.Dependencies = slices.Clone(ts.Dependencies)
	cp.PlannedDependencies = slices.Clone(ts.PlannedDependencies)
	cp.GateDependencies = slices.Clone(ts.GateDependencies)
	return cp
}

// CloneGuardStatuses preserves the detached-copy behavior of the public swarm view.
func CloneGuardStatuses(in []nex.OptionGuardStatus) []nex.OptionGuardStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]nex.OptionGuardStatus, len(in))
	for i, g := range in {
		cp := g
		cp.SatisfiedEvidenceIDs = slices.Clone(g.SatisfiedEvidenceIDs)
		cp.FailedPredicates = slices.Clone(g.FailedPredicates)
		out[i] = cp
	}
	return out
}

// CloneActuatedResults preserves the detached-copy behavior of the public swarm view.
func CloneActuatedResults(in []AccordActuationResult) []AccordActuationResult {
	if len(in) == 0 {
		return nil
	}
	out := make([]AccordActuationResult, len(in))
	for i, r := range in {
		cp := r
		cp.ProtocolIDs = slices.Clone(r.ProtocolIDs)
		cp.AffectedTasks = slices.Clone(r.AffectedTasks)
		out[i] = cp
	}
	return out
}

// CloneProtocolSpecs preserves the detached-copy behavior of the public swarm view.
func CloneProtocolSpecs(in []nex.ProtocolSpecV3) []nex.ProtocolSpecV3 {
	if len(in) == 0 {
		return nil
	}
	out := make([]nex.ProtocolSpecV3, len(in))
	for i, ps := range in {
		out[i] = CloneNexProtocolSpec(ps)
	}
	return out
}

// CloneReviewSlotTaskState deep-copies durable P2A review-slot state on a TaskRecord.
func CloneReviewSlotTaskState(in *ReviewSlotTaskState) *ReviewSlotTaskState {
	if in == nil {
		return nil
	}
	cp := *in
	cp.SubjectCanonicalJSON = slices.Clone(in.SubjectCanonicalJSON)
	cp.AuthorityPub.Signing = slices.Clone(in.AuthorityPub.Signing)
	cp.AuthorityPub.Encryption = slices.Clone(in.AuthorityPub.Encryption)
	cp.Slots = slices.Clone(in.Slots)
	if len(in.TransitionHistoryJSON) > 0 {
		cp.TransitionHistoryJSON = make([][]byte, len(in.TransitionHistoryJSON))
		for i, raw := range in.TransitionHistoryJSON {
			cp.TransitionHistoryJSON[i] = slices.Clone(raw)
		}
	}
	if len(in.MemberByPrincipalID) > 0 {
		cp.MemberByPrincipalID = make(map[string]string, len(in.MemberByPrincipalID))
		for k, v := range in.MemberByPrincipalID {
			cp.MemberByPrincipalID[k] = v
		}
	}
	if len(in.CountedVerdicts) > 0 {
		cp.CountedVerdicts = make([]ReviewSlotVerdictRef, len(in.CountedVerdicts))
		for i, v := range in.CountedVerdicts {
			v.CanonicalJSON = slices.Clone(v.CanonicalJSON)
			cp.CountedVerdicts[i] = v
		}
	}
	if len(in.LateAuditVerdicts) > 0 {
		cp.LateAuditVerdicts = make([]ReviewSlotVerdictRef, len(in.LateAuditVerdicts))
		for i, v := range in.LateAuditVerdicts {
			v.CanonicalJSON = slices.Clone(v.CanonicalJSON)
			cp.LateAuditVerdicts[i] = v
		}
	}
	return &cp
}
