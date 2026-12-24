package revision

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision/internal/revw5"
)

// ProposalDigest returns the canonical SHA-256 digest of a SplitJoinProposal
// excluding Actor.Approval so explicit approvals bind cleanly to proposal content.
func (p SplitJoinProposal) ProposalDigest() (string, error) {
	norm := p
	norm.Actor.Approval = nil
	return canonicalSHA256(struct {
		Domain   string            `json:"domain"`
		Proposal SplitJoinProposal `json:"proposal"`
	}{
		Domain:   "nectere/turnloop-revision/split-join/v1",
		Proposal: norm,
	})
}

// ProposalDigest returns the canonical SHA-256 digest of a MergeProposal
// excluding Actor.Approval.
func (p MergeProposal) ProposalDigest() (string, error) {
	norm := p
	norm.Actor.Approval = nil
	return canonicalSHA256(struct {
		Domain   string        `json:"domain"`
		Proposal MergeProposal `json:"proposal"`
	}{
		Domain:   "nectere/turnloop-revision/merge/v1",
		Proposal: norm,
	})
}

// ProposalDigest returns the canonical SHA-256 digest of a ConsolidationProposal
// excluding Actor.Approval.
func (p ConsolidationProposal) ProposalDigest() (string, error) {
	norm := p
	norm.Actor.Approval = nil
	return canonicalSHA256(struct {
		Domain   string                `json:"domain"`
		Proposal ConsolidationProposal `json:"proposal"`
	}{
		Domain:   "nectere/turnloop-revision/consolidation/v1",
		Proposal: norm,
	})
}

// ToContractSplitSpec projects a rich SplitJoinProposal into the frozen
// Package B contract.SplitSpec representation.
func (p SplitJoinProposal) ToContractSplitSpec(parent *TaskNode) contract.SplitSpec {
	children := make([]contract.SplitChildSpec, len(p.Children))
	for i, c := range p.Children {
		children[i] = contract.SplitChildSpec{
			ChildTaskName:      c.Name,
			InputPinDigest:     c.InputPinDigest,
			WritePaths:         slices.Clone(c.OwnedPaths),
			IsolatedOutputSlot: c.IsolatedOutputSlot,
			AcceptanceCriteria: strings.Join(c.AcceptanceCriteria, "; "),
		}
	}
	reviewPreserved := true
	if parent != nil {
		reviewPreserved = verificationPolicyPreserved(parent.Verification, p.Join.Verification) == nil
	}
	return contract.SplitSpec{
		ParentTaskName:        p.ParentTaskName,
		ParentPlanHead:        p.Preconditions.ExpectedPlanHead,
		Children:              children,
		JoinTaskName:          p.Join.Name,
		JoinOwner:             p.Join.Owner,
		ReviewPolicyPreserved: reviewPreserved,
		SharedMutableOutput:   p.SharedMutableOutput,
		AuthorizedMergeStep:   p.AuthorizedMergeStep,
		RewritesActiveLease:   p.RewritesActiveLease,
	}
}

// ToContractMergeSpec projects a rich MergeProposal into the frozen Package B
// contract.MergeSpec representation.
func (p MergeProposal) ToContractMergeSpec(state *GraphState) contract.MergeSpec {
	convertsReviewer := false
	if state != nil {
		for _, srcName := range p.SourceTaskNames {
			if src := state.Tasks[srcName]; src != nil && src.Kind.IsVerificationLike() && !p.MergedTask.Kind.IsVerificationLike() {
				convertsReviewer = true
				break
			}
		}
		if !convertsReviewer && p.MergedTask.AssignedMember != "" {
			if mem := state.Members[p.MergedTask.AssignedMember]; mem != nil &&
				mem.Role == contract.RoleVerifier && !p.MergedTask.Kind.IsVerificationLike() {
				convertsReviewer = true
			}
		}
	}
	return contract.MergeSpec{
		SourceTaskNames:             slices.Clone(p.SourceTaskNames),
		MergedTaskName:              p.MergedTask.Name,
		PreservesAllChecks:          p.PreservesAllChecks,
		PreservesProvenanceLinks:    p.PreservesProvenanceLinks,
		ConvertsReviewerToImplement: convertsReviewer,
	}
}

// EstimateSplitCostBenefit calculates the parallel speedup factor for splitting
// parentUnits across childUnits with explicit join and coordination overheads.
func EstimateSplitCostBenefit(parentUnits uint64, childUnits []uint64, joinOverhead, coordOverhead uint64, minSpeedup float64) SplitCostBenefit {
	if len(childUnits) <= 128 {
		res, err := revw5.TryEstimateSplitCostBenefit(parentUnits, childUnits, joinOverhead, coordOverhead, minSpeedup, DefaultMinSplitSpeedup)
		if err == nil && !res.Overflow {
			return SplitCostBenefit{
				ParentEstimatedUnits:      res.ParentUnits,
				ChildrenEstimatedUnits:    res.ChildrenUnits,
				JoinOverheadUnits:         res.JoinOverhead,
				CoordinationOverheadUnits: res.CoordOverhead,
				EstimatedSpeedupFactor:    res.Speedup,
				MinSpeedupThreshold:       res.MinSpeedup,
			}
		}
	}
	var sumChildren uint64
	var maxChild uint64
	for _, u := range childUnits {
		sumChildren += u
		if u > maxChild {
			maxChild = u
		}
	}
	criticalPath := maxChild + joinOverhead + coordOverhead
	speedup := 0.0
	if criticalPath > 0 && parentUnits > 0 {
		speedup = float64(parentUnits) / float64(criticalPath)
	}
	if minSpeedup <= 0 {
		minSpeedup = DefaultMinSplitSpeedup
	}
	return SplitCostBenefit{
		ParentEstimatedUnits:      parentUnits,
		ChildrenEstimatedUnits:    sumChildren,
		JoinOverheadUnits:         joinOverhead,
		CoordinationOverheadUnits: coordOverhead,
		EstimatedSpeedupFactor:    speedup,
		MinSpeedupThreshold:       minSpeedup,
	}
}

// ProposeTestMatrixSplit constructs a concrete, pinned, isolated-output
// SplitJoinProposal for a real independent test matrix task (e.g. running
// independent adapter or package test suites in parallel and aggregating
// verified suite results in a single join task).
//
// This function is strictly pure and never mutates state.
func ProposeTestMatrixSplit(state GraphState, req TestMatrixSplitRequest) (SplitJoinProposal, error) {
	if strings.TrimSpace(req.ProposalID) == "" {
		return SplitJoinProposal{}, fmt.Errorf("%w: proposal_id required", ErrInvalidProposal)
	}
	parent, ok := state.Tasks[req.ParentTaskName]
	if !ok || parent == nil {
		return SplitJoinProposal{}, fmt.Errorf("%w: parent task %q not found", ErrInvalidProposal, req.ParentTaskName)
	}
	if len(req.Entries) < 2 {
		return SplitJoinProposal{}, fmt.Errorf("%w: test matrix split requires >= 2 independent entries", ErrInvalidProposal)
	}
	joinName := strings.TrimSpace(req.JoinTaskName)
	if joinName == "" {
		joinName = sanitizeNexumName(parent.Name + "_join")
	}
	joinOwner := strings.TrimSpace(req.JoinOwner)
	if joinOwner == "" {
		joinOwner = req.Actor.MemberName
	}

	children := make([]ProposedChildTask, 0, len(req.Entries))
	childUnits := make([]uint64, 0, len(req.Entries))
	consumedSlots := make(map[string]string, len(req.Entries))
	allChecks := slices.Clone(parent.RequiredChecks)
	allCriteria := slices.Clone(parent.AcceptanceCriteria)
	sharedMutable := false

	for i, entry := range req.Entries {
		shardID := sanitizeNexumName(entry.ShardID)
		if shardID == "" {
			return SplitJoinProposal{}, fmt.Errorf("%w: matrix entry[%d] requires shard_id", ErrInvalidProposal, i)
		}
		childName := sanitizeNexumName(parent.Name + "_" + shardID)
		slotName := sanitizeNexumName("shard_" + shardID + "_result")
		if len(entry.WritePaths) == 0 && !parent.ReadOnly {
			// Read-only matrix shard writing only to its isolated artifact slot.
		}
		readPaths := slices.Clone(entry.ReadPaths)
		if len(readPaths) == 0 {
			readPaths = slices.Clone(parent.ReadPaths)
		}
		criteria := slices.Clone(entry.AcceptanceCriteria)
		if len(criteria) == 0 {
			criteria = []string{fmt.Sprintf("pass independent test matrix suite %s (%s)", entry.SuiteName, entry.TargetLabel)}
		}
		checks := slices.Clone(entry.RequiredChecks)
		for _, chk := range checks {
			if !slices.Contains(allChecks, chk) {
				allChecks = append(allChecks, chk)
			}
		}
		for _, ac := range criteria {
			if !slices.Contains(allCriteria, ac) {
				allCriteria = append(allCriteria, ac)
			}
		}
		childCost := entry.EstimatedCostUnits
		if computedCost, err := revw5.TryComputeMatrixChildCost(entry.EstimatedCostUnits, parent.EstimatedCostUnits, int64(len(req.Entries))); err == nil {
			childCost = computedCost
		} else if childCost == 0 && parent.EstimatedCostUnits > 0 {
			childCost = max(uint64(1), parent.EstimatedCostUnits/uint64(len(req.Entries)))
		}
		childUnits = append(childUnits, childCost)
		consumedSlots[childName] = slotName

		readOnly := parent.ReadOnly || len(entry.WritePaths) == 0
		purpose := fmt.Sprintf("Run independent matrix shard %s (%s) for %s", entry.SuiteName, entry.TargetLabel, parent.Name)
		scope := fmt.Sprintf("%s [matrix:%s]", parent.Scope, entry.TargetLabel)

		children = append(children, ProposedChildTask{
			Name:               childName,
			Purpose:            purpose,
			Scope:              scope,
			InputPinDigest:     entry.InputPinDigest,
			AcceptanceCriteria: criteria,
			RequiredChecks:     checks,
			OwnedPaths:         slices.Clone(entry.WritePaths),
			ReadPaths:          readPaths,
			ReadOnly:           readOnly,
			IsolatedOutputSlot: slotName,
			EstimatedCostUnits: childCost,
			CostTier:           parent.CostTier,
		})
	}

	parentUnits := parent.EstimatedCostUnits
	if parentUnits == 0 {
		for _, u := range childUnits {
			parentUnits += u
		}
	}
	costBenefit := EstimateSplitCostBenefit(
		parentUnits,
		childUnits,
		req.JoinOverheadUnits,
		req.CoordinationOverheadUnits,
		DefaultMinSplitSpeedup,
	)

	// Net budget delta credits back the superseded parent's estimated cost so
	// we never double-charge the parent plus all children.
	var netDelta uint64
	if ndRes, err := revw5.TryComputeSplitNetDelta(parentUnits, costBenefit.ChildrenEstimatedUnits, costBenefit.JoinOverheadUnits, costBenefit.CoordinationOverheadUnits); err == nil && !ndRes.F1 {
		netDelta = ndRes.F0
	} else {
		totalNewCost := costBenefit.ChildrenEstimatedUnits + costBenefit.JoinOverheadUnits + costBenefit.CoordinationOverheadUnits
		if totalNewCost > parentUnits {
			netDelta = totalNewCost - parentUnits
		}
	}

	primaryOut := "output"
	var addOuts []string
	outs := parent.EffectiveOutputs()
	if len(outs) > 0 {
		primaryOut = outs[0]
		if len(outs) > 1 {
			addOuts = slices.Clone(outs[1:])
		}
	}

	preconds := RevisionPreconditions{
		ExpectedPlanHead:      state.PlanHead,
		ExpectedPlanHeight:    state.PlanHeight,
		ExpectedSteeringEpoch: state.SteeringEpoch,
		ExpectedWorkforceRev:  state.WorkforceRev,
		ExpectedDemandRev:     state.DemandRev,
		ExpectedPoolRev:       state.PoolRev,
	}
	if parent.Generation > 0 {
		preconds.ExpectedTaskGenerations = map[string]uint64{
			parent.Name: parent.Generation,
		}
	}

	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = fmt.Sprintf("split independent %d-shard test matrix for %s with isolated outputs and join", len(children), parent.Name)
	}

	return SplitJoinProposal{
		ProposalID:          req.ProposalID,
		SwarmID:             state.SwarmID,
		Actor:               req.Actor,
		Preconditions:       preconds,
		ParentTaskName:      parent.Name,
		Reason:              reason,
		Children:            children,
		SharedMutableOutput: sharedMutable,
		AuthorizedMergeStep: true,
		CostBenefit:         costBenefit,
		BudgetDeltaUnits:    netDelta,
		EvidenceRefs:        slices.Clone(req.EvidenceRefs),
		Join: ProposedJoinTask{
			Name:               joinName,
			Owner:              joinOwner,
			Purpose:            fmt.Sprintf("Join and verify %d independent matrix shards for %s", len(children), parent.Name),
			Scope:              parent.Scope,
			AcceptanceCriteria: allCriteria,
			RequiredChecks:     allChecks,
			OwnedPaths:         slices.Clone(parent.OwnedPaths),
			ReadPaths:          slices.Clone(parent.ReadPaths),
			ReadOnly:           parent.ReadOnly,
			OutputSlot:         primaryOut,
			AdditionalOutputs:  addOuts,
			EstimatedCostUnits: req.JoinOverheadUnits,
			CostTier:           parent.CostTier,
			Verification:       parent.Verification.Clone(),
			ConsumedChildSlots: consumedSlots,
		},
	}, nil
}

// BuildSplitActions emits validated, phase-sorted Package B contract.Actions
// corresponding to a validated SplitJoinProposal.
func BuildSplitActions(p SplitJoinProposal, parent *TaskNode, authMode contract.AuthorityMode, commitID string) ([]contract.Action, error) {
	spec := p.ToContractSplitSpec(parent)
	tag := shortDigestTag(commitID, p.ProposalID)
	preconds := toActionPreconditions(p.Preconditions, p.ParentTaskName)

	var actions []contract.Action
	if authMode == contract.AuthorityProposalOnly {
		actions = append(actions, contract.Action{
			ActionID:      ActionPrefixPropose + "split:" + sanitizeNexumName(p.ParentTaskName) + ":" + tag,
			Kind:          contract.ActionEmitProposal,
			Dimension:     contract.DimGraph,
			Subject:       contract.ActionSubject{TaskName: p.ParentTaskName},
			AuthorityMode: contract.AuthorityProposalOnly,
			Preconditions: preconds,
			Reason:        contract.ReasonAuthorityExceeded,
			EvidenceRefs:  slices.Clone(p.EvidenceRefs),
			Params: contract.ActionParams{
				Split:       &spec,
				Speculation: cloneSpeculation(p.Speculation),
			},
		})
	} else {
		actions = append(actions, contract.Action{
			ActionID:      ActionPrefixSplit + sanitizeNexumName(p.ParentTaskName) + ":" + tag,
			Kind:          contract.ActionSplitTask,
			Dimension:     contract.DimGraph,
			Subject:       contract.ActionSubject{TaskName: p.ParentTaskName},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: preconds,
			Reason:        contract.ReasonOK,
			EvidenceRefs:  slices.Clone(p.EvidenceRefs),
			Params: contract.ActionParams{
				Split:       &spec,
				Speculation: cloneSpeculation(p.Speculation),
			},
		})
	}
	return contract.SortActionsForExecution(actions)
}

// BuildMergeActions emits validated, phase-sorted Package B contract.Actions
// corresponding to a validated MergeProposal.
func BuildMergeActions(p MergeProposal, state *GraphState, authMode contract.AuthorityMode, commitID string) ([]contract.Action, error) {
	spec := p.ToContractMergeSpec(state)
	tag := shortDigestTag(commitID, p.ProposalID)
	primarySrc := ""
	if len(p.SourceTaskNames) > 0 {
		primarySrc = p.SourceTaskNames[0]
	}
	preconds := toActionPreconditions(p.Preconditions, primarySrc)

	var actions []contract.Action
	if authMode == contract.AuthorityProposalOnly {
		actions = append(actions, contract.Action{
			ActionID:      ActionPrefixPropose + "merge:" + sanitizeNexumName(p.MergedTask.Name) + ":" + tag,
			Kind:          contract.ActionEmitProposal,
			Dimension:     contract.DimGraph,
			Subject:       contract.ActionSubject{TaskName: p.MergedTask.Name},
			AuthorityMode: contract.AuthorityProposalOnly,
			Preconditions: preconds,
			Reason:        contract.ReasonAuthorityExceeded,
			EvidenceRefs:  slices.Clone(p.EvidenceRefs),
			Params: contract.ActionParams{
				Merge: &spec,
			},
		})
	} else {
		actions = append(actions, contract.Action{
			ActionID:      ActionPrefixMerge + sanitizeNexumName(p.MergedTask.Name) + ":" + tag,
			Kind:          contract.ActionMergeTasks,
			Dimension:     contract.DimGraph,
			Subject:       contract.ActionSubject{TaskName: p.MergedTask.Name},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: preconds,
			Reason:        contract.ReasonOK,
			EvidenceRefs:  slices.Clone(p.EvidenceRefs),
			Params: contract.ActionParams{
				Merge: &spec,
			},
		})
	}
	return contract.SortActionsForExecution(actions)
}

// BuildConsolidationActions emits validated, phase-sorted Package B
// contract.Actions for a ConsolidationProposal (retirements + merges +
// swarm-level consolidate or proposal_only emission).
func BuildConsolidationActions(p ConsolidationProposal, state *GraphState, authMode contract.AuthorityMode, commitID string) ([]contract.Action, error) {
	tag := shortDigestTag(commitID, p.ProposalID)
	basePre := toActionPreconditions(p.Preconditions, "")

	if authMode == contract.AuthorityProposalOnly {
		actions := []contract.Action{
			{
				ActionID:      ActionPrefixPropose + "consolidate:" + sanitizeNexumName(p.SwarmID) + ":" + tag,
				Kind:          contract.ActionEmitProposal,
				Dimension:     contract.DimGraph,
				Subject:       contract.ActionSubject{SwarmID: p.SwarmID},
				AuthorityMode: contract.AuthorityProposalOnly,
				Preconditions: basePre,
				Reason:        contract.ReasonAuthorityExceeded,
				EvidenceRefs:  slices.Clone(p.EvidenceRefs),
			},
		}
		return contract.SortActionsForExecution(actions)
	}

	actions := make([]contract.Action, 0, 1+len(p.Merges)+len(p.Retirements))
	var mergeActionIDs []string
	for i, mp := range p.Merges {
		spec := mp.ToContractMergeSpec(state)
		mID := fmt.Sprintf("%s%s:%s:%d", ActionPrefixMerge, sanitizeNexumName(mp.MergedTask.Name), tag, i)
		primarySrc := ""
		if len(mp.SourceTaskNames) > 0 {
			primarySrc = mp.SourceTaskNames[0]
		}
		actions = append(actions, contract.Action{
			ActionID:      mID,
			Kind:          contract.ActionMergeTasks,
			Dimension:     contract.DimGraph,
			Subject:       contract.ActionSubject{TaskName: mp.MergedTask.Name},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: toActionPreconditions(p.Preconditions, primarySrc),
			Reason:        contract.ReasonOK,
			EvidenceRefs:  slices.Clone(mp.EvidenceRefs),
			Params: contract.ActionParams{
				Merge: &spec,
			},
		})
		mergeActionIDs = append(mergeActionIDs, mID)
	}

	var retireActionIDs []string
	for _, ret := range p.Retirements {
		rID := ActionPrefixConsolidate + "retire:" + sanitizeNexumName(ret.MemberName) + ":" + tag
		actions = append(actions, contract.Action{
			ActionID:      rID,
			Kind:          contract.ActionRetireMember,
			Dimension:     contract.DimWorkforce,
			Subject:       contract.ActionSubject{MemberName: ret.MemberName},
			AuthorityMode: contract.AuthorityAutoApply,
			Preconditions: basePre,
			Reason:        contract.ReasonOK,
			EvidenceRefs:  slices.Clone(p.EvidenceRefs),
		})
		retireActionIDs = append(retireActionIDs, rID)
	}

	consDeps := make([]string, 0, len(mergeActionIDs)+len(retireActionIDs))
	consDeps = append(consDeps, retireActionIDs...)
	consDeps = append(consDeps, mergeActionIDs...)
	params := contract.ActionParams{}
	if p.TargetSlotsAfter != nil {
		params.TargetSlots = *p.TargetSlotsAfter
	}
	actions = append(actions, contract.Action{
		ActionID:         ActionPrefixConsolidate + sanitizeNexumName(p.SwarmID) + ":" + tag,
		Kind:             contract.ActionConsolidate,
		Dimension:        contract.DimGraph,
		Subject:          contract.ActionSubject{SwarmID: p.SwarmID},
		AuthorityMode:    contract.AuthorityAutoApply,
		Preconditions:    basePre,
		DependsOnActions: consDeps,
		Reason:           contract.ReasonOK,
		EvidenceRefs:     slices.Clone(p.EvidenceRefs),
		Params:           params,
	})
	return contract.SortActionsForExecution(actions)
}

func toActionPreconditions(p RevisionPreconditions, taskName string) contract.ActionPreconditions {
	out := contract.ActionPreconditions{
		ExpectedPlanHead:     p.ExpectedPlanHead,
		ExpectedDemandRev:    p.ExpectedDemandRev,
		ExpectedWorkforceRev: p.ExpectedWorkforceRev,
		ExpectedPoolRev:      p.ExpectedPoolRev,
		RequiresLeaseStopped: true,
	}
	if taskName != "" && p.ExpectedTaskGenerations != nil {
		out.ExpectedTaskGen = p.ExpectedTaskGenerations[taskName]
	}
	return out
}

func shortDigestTag(commitID, fallback string) string {
	s := sanitizeNexumName(commitID)
	f := sanitizeNexumName(fallback)
	tag, err := revw5.TryShortDigestTagFromSanitized(s, f)
	if err != nil {
		if len(s) >= 8 {
			return s[:8]
		}
		if s != "" {
			return s
		}
		if len(f) >= 8 {
			return f[:8]
		}
		if f != "" {
			return f
		}
		return "rev"
	}
	return tag
}

func cloneSpeculation(s *contract.SpeculationSpec) *contract.SpeculationSpec {
	if s == nil {
		return nil
	}
	cp := *s
	return &cp
}
