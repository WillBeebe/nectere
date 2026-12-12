package model

import (
	worktree "github.com/WillBeebe/nectere/internal/worktree/model"
	"github.com/WillBeebe/nexum/v3/nex"
	"slices"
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
func CloneAccordOutcome(o *nex.AccordOutcome) *nex.AccordOutcome {
	if o == nil {
		return nil
	}
	cp := *o
	if o.WinningBinding != nil {
		wb := *o.WinningBinding
		if wb.ProtocolSpec != nil {
			ps := *wb.ProtocolSpec
			ps.Resources = slices.Clone(ps.Resources)
			ps.RequiredWitnesses = slices.Clone(ps.RequiredWitnesses)
			ps.Return.SuccessArtifacts = slices.Clone(ps.Return.SuccessArtifacts)
			ps.Return.FailureArtifacts = slices.Clone(ps.Return.FailureArtifacts)
			ps.Return.AllowedDisposition = slices.Clone(ps.Return.AllowedDisposition)
			wb.ProtocolSpec = &ps
		}
		if wb.TaskSpec != nil {
			ts := *wb.TaskSpec
			ts.Outputs = slices.Clone(ts.Outputs)
			ts.FailureOutputs = slices.Clone(ts.FailureOutputs)
			ts.Dependencies = slices.Clone(ts.Dependencies)
			ts.GateDependencies = slices.Clone(ts.GateDependencies)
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

// CloneSwarmSnapshot preserves the detached-copy behavior of the public swarm view.
func CloneSwarmSnapshot(st *SwarmSnapshot) *SwarmSnapshot {
	if st == nil {
		return nil
	}
	cp := *st
	cp.EscalationLadder = slices.Clone(st.EscalationLadder)
	cp.SteeringDirectives = ClonePersistedSteerDirectives(st.SteeringDirectives)
	cp.WorkspaceURIs = slices.Clone(st.WorkspaceURIs)
	cp.Lineage = CloneSwarmLineage(st.Lineage)
	cp.Recursion = CloneRecursionPolicy(st.Recursion)
	cp.Budget = CloneTreeBudget(st.Budget)
	if st.PrunedAt != nil {
		pt := *st.PrunedAt
		cp.PrunedAt = &pt
	}
	if st.RuntimeMetrics != nil {
		rm := *st.RuntimeMetrics
		if st.RuntimeMetrics.LastSampleAt != nil {
			lsAt := *st.RuntimeMetrics.LastSampleAt
			rm.LastSampleAt = &lsAt
		}
		cp.RuntimeMetrics = &rm
	}
	cp.TaskOrder = slices.Clone(st.TaskOrder)
	cp.AccordOrder = slices.Clone(st.AccordOrder)
	cp.Attention = slices.Clone(st.Attention)
	for i := range cp.Attention {
		cp.Attention[i] = CloneAttentionEvent(cp.Attention[i])
	}
	if len(st.SeededBlackboard) > 0 {
		cp.SeededBlackboard = make([]BlackboardEntry, len(st.SeededBlackboard))
		for i := range st.SeededBlackboard {
			eb := st.SeededBlackboard[i]
			eb.Files = slices.Clone(eb.Files)
			cp.SeededBlackboard[i] = eb
		}
	}
	if st.Members != nil {
		cp.Members = make(map[string]*MemberRecord, len(st.Members))
		for k, v := range st.Members {
			cp.Members[k] = CloneMember(v)
		}
	}
	if st.Tasks != nil {
		cp.Tasks = make(map[string]*TaskRecord, len(st.Tasks))
		for k, v := range st.Tasks {
			cp.Tasks[k] = CloneTask(v)
		}
	}
	if st.Accords != nil {
		cp.Accords = make(map[string]*AccordRecord, len(st.Accords))
		for k, v := range st.Accords {
			cp.Accords[k] = CloneAccord(v)
		}
	}
	return &cp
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
	if lin == nil {
		return nil
	}
	cp := *lin
	cp.AncestorWitnessIDs = slices.Clone(lin.AncestorWitnessIDs)
	cp.ChildSwarmIDs = slices.Clone(lin.ChildSwarmIDs)
	cp.PathEnvelope = slices.Clone(lin.PathEnvelope)
	cp.GrantChain = slices.Clone(lin.GrantChain)
	for i := range cp.GrantChain {
		cp.GrantChain[i] = *CloneDelegationGrant(&lin.GrantChain[i])
	}
	if lin.DelegationGrant != nil {
		cp.DelegationGrant = CloneDelegationGrant(lin.DelegationGrant)
	}
	return &cp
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
func CloneNexProtocolSpec(ps nex.ProtocolSpec) nex.ProtocolSpec {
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
	if len(ps.Roles) > 0 {
		cp.Roles = make([]nex.RoleGrant, len(ps.Roles))
		for i, r := range ps.Roles {
			rCp := r
			rCp.Permissions = slices.Clone(r.Permissions)
			cp.Roles[i] = rCp
		}
	}
	cp.Resources = slices.Clone(ps.Resources)
	cp.RequiredWitnesses = slices.Clone(ps.RequiredWitnesses)
	cp.Return.SuccessArtifacts = slices.Clone(ps.Return.SuccessArtifacts)
	cp.Return.FailureArtifacts = slices.Clone(ps.Return.FailureArtifacts)
	cp.Return.AllowedDisposition = slices.Clone(ps.Return.AllowedDisposition)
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
func CloneProtocolSpecs(in []nex.ProtocolSpec) []nex.ProtocolSpec {
	if len(in) == 0 {
		return nil
	}
	out := make([]nex.ProtocolSpec, len(in))
	for i, ps := range in {
		out[i] = CloneNexProtocolSpec(ps)
	}
	return out
}
