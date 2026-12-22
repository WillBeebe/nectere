package revision

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nexum/v3/nex"
)

// SupersededTaskPlan describes one task marked superseded by a compiled revision.
type SupersededTaskPlan struct {
	TaskName     string   `json:"task_name"`
	PriorTaskID  string   `json:"prior_task_id,omitempty"`
	SupersededBy []string `json:"superseded_by"`
	Reason       string   `json:"reason"`
}

// RewiredTaskPlan describes one downstream task rewired and (if PlanRegistered)
// re-anchored in topological order to reference new replacement TaskIDs.
type RewiredTaskPlan struct {
	TaskName        string     `json:"task_name"`
	DirectRewire    bool       `json:"direct_rewire"`
	PlanRegistered  bool       `json:"plan_registered"`
	PriorTaskID     string     `json:"prior_task_id,omitempty"`
	NewTaskID       string     `json:"new_task_id,omitempty"`
	NewSpecRevision int        `json:"new_spec_revision"`
	NewDeps         []TaskEdge `json:"new_deps"`
}

// NexumRevisionChunk is one deterministic, topologically ordered chunk of
// <=256 nex.TaskSpecs ready to be signed and applied via nex.GoalStore.Apply.
type NexumRevisionChunk struct {
	ChunkIndex int            `json:"chunk_index"`
	RequestID  string         `json:"request_id"`
	TaskNames  []string       `json:"task_names"`
	Specs      []nex.TaskSpec `json:"specs"`
}

// PreparedPlanCommit is the immutable, content-addressed handoff produced by
// pure compilation and consumed by Package I's ApplyBoundary.
//
// Creating a PreparedPlanCommit NEVER mutates GraphState or nex.GoalStore.
type PreparedPlanCommit struct {
	CommitID                           string                 `json:"commit_id"`
	ProposalID                         string                 `json:"proposal_id"`
	ProposalDigest                     string                 `json:"proposal_digest"`
	Kind                               string                 `json:"kind"` // "split_join", "merge", "consolidation"
	SwarmID                            string                 `json:"swarm_id"`
	GoalID                             string                 `json:"goal_id"`
	Reason                             string                 `json:"reason"`
	Actor                              ActorContext           `json:"actor"`
	Authority                          AuthorityDecision      `json:"authority"`
	BasePlanHead                       string                 `json:"base_plan_head"`
	BasePlanHeight                     uint64                 `json:"base_plan_height"`
	BaseSteeringEpoch                  uint64                 `json:"base_steering_epoch"`
	ExpectedWorkforceRev               uint64                 `json:"expected_workforce_rev,omitempty"`
	ExpectedDemandRev                  uint64                 `json:"expected_demand_rev,omitempty"`
	ExpectedPoolRev                    uint64                 `json:"expected_pool_rev,omitempty"`
	ExpectedTaskGenerations            map[string]uint64      `json:"expected_task_generations,omitempty"`
	BudgetDeltaUnits                   uint64                 `json:"budget_delta_units"`
	BudgetCharges                      []BudgetCharge         `json:"budget_charges,omitempty"`
	SupersededTasks                    []SupersededTaskPlan   `json:"superseded_tasks,omitempty"`
	NewTasks                           []*TaskNode            `json:"new_tasks,omitempty"`
	RewiredDownstream                  []RewiredTaskPlan      `json:"rewired_downstream,omitempty"`
	PreservedArtifacts                 []PreservedArtifact    `json:"preserved_artifacts,omitempty"`
	Handoffs                           []SafeHandoffSpec      `json:"handoffs,omitempty"`
	SpeculativeDrains                  []SpeculativeDrain     `json:"speculative_drains,omitempty"`
	Retirements                        []MemberRetirement     `json:"retirements,omitempty"`
	TargetSlotsAfter                   *int                   `json:"target_slots_after,omitempty"`
	RevisionChunks                     []NexumRevisionChunk   `json:"revision_chunks,omitempty"`
	Actions                            []contract.Action      `json:"actions,omitempty"`
	PreCommitProjectionDigest          string                 `json:"pre_commit_projection_digest"`
	ExpectedPostCommitProjectionDigest string                 `json:"expected_post_commit_projection_digest"`
	ExpectedPostCommitHeight           uint64                 `json:"expected_post_commit_height"`
}

// CanAutoApply reports whether this compiled commit is authorized to cross the
// ApplyBoundary without further human/Accord approval.
func (c *PreparedPlanCommit) CanAutoApply() bool {
	if c == nil {
		return false
	}
	return c.Authority.Mode == contract.AuthorityAutoApply && c.Actor.Role == contract.RoleCoordinator
}

// Validate checks internal structural integrity of a PreparedPlanCommit before apply.
func (c *PreparedPlanCommit) Validate() error {
	if c == nil {
		return fmt.Errorf("%w: nil PreparedPlanCommit", ErrInvalidProposal)
	}
	if !isLowerHex64(c.CommitID) || !isLowerHex64(c.ProposalDigest) {
		return fmt.Errorf("%w: commit_id and proposal_digest must be 64-hex digests", ErrInvalidProposal)
	}
	if strings.TrimSpace(c.SwarmID) == "" || strings.TrimSpace(c.GoalID) == "" || strings.TrimSpace(c.BasePlanHead) == "" {
		return fmt.Errorf("%w: commit requires swarm_id, goal_id, and base_plan_head", ErrInvalidProposal)
	}
	if !isLowerHex64(c.PreCommitProjectionDigest) || !isLowerHex64(c.ExpectedPostCommitProjectionDigest) {
		return fmt.Errorf("%w: commit requires pre and post projection digests", ErrInvalidProposal)
	}
	if err := contract.ValidateActionCompatibility(c.Actions); err != nil {
		return err
	}
	seenReq := make(map[string]bool, len(c.RevisionChunks))
	for i, ch := range c.RevisionChunks {
		if ch.ChunkIndex != i {
			return fmt.Errorf("%w: chunk index mismatch at %d (got %d)", ErrInvalidProposal, i, ch.ChunkIndex)
		}
		if !isValidNexumSlotName(ch.RequestID) || seenReq[ch.RequestID] {
			return fmt.Errorf("%w: invalid or duplicate chunk request_id %q", ErrInvalidProposal, ch.RequestID)
		}
		seenReq[ch.RequestID] = true
		if len(ch.Specs) == 0 || len(ch.Specs) > DefaultMaxRevisionChunkTasks || len(ch.Specs) != len(ch.TaskNames) {
			return fmt.Errorf("%w: chunk %d has invalid spec count %d", ErrInvalidProposal, i, len(ch.Specs))
		}
	}
	return nil
}

// Clone returns a deep copy of PreparedPlanCommit.
func (c *PreparedPlanCommit) Clone() *PreparedPlanCommit {
	if c == nil {
		return nil
	}
	cp := *c
	if c.Actor.Approval != nil {
		ap := *c.Actor.Approval
		cp.Actor.Approval = &ap
	}
	if c.ExpectedTaskGenerations != nil {
		cp.ExpectedTaskGenerations = maps.Clone(c.ExpectedTaskGenerations)
	}
	cp.BudgetCharges = slices.Clone(c.BudgetCharges)
	cp.SupersededTasks = make([]SupersededTaskPlan, len(c.SupersededTasks))
	for i, s := range c.SupersededTasks {
		s.SupersededBy = slices.Clone(s.SupersededBy)
		cp.SupersededTasks[i] = s
	}
	cp.NewTasks = make([]*TaskNode, len(c.NewTasks))
	for i, t := range c.NewTasks {
		cp.NewTasks[i] = t.Clone()
	}
	cp.RewiredDownstream = make([]RewiredTaskPlan, len(c.RewiredDownstream))
	for i, r := range c.RewiredDownstream {
		r.NewDeps = slices.Clone(r.NewDeps)
		cp.RewiredDownstream[i] = r
	}
	cp.PreservedArtifacts = slices.Clone(c.PreservedArtifacts)
	cp.Handoffs = make([]SafeHandoffSpec, len(c.Handoffs))
	for i, h := range c.Handoffs {
		h.PreservedArtifactDigests = slices.Clone(h.PreservedArtifactDigests)
		cp.Handoffs[i] = h
	}
	cp.SpeculativeDrains = make([]SpeculativeDrain, len(c.SpeculativeDrains))
	for i, d := range c.SpeculativeDrains {
		d.CancelTaskNames = slices.Clone(d.CancelTaskNames)
		cp.SpeculativeDrains[i] = d
	}
	cp.Retirements = make([]MemberRetirement, len(c.Retirements))
	for i, r := range c.Retirements {
		r.PreservedArtifactIDs = slices.Clone(r.PreservedArtifactIDs)
		r.HandoffIDs = slices.Clone(r.HandoffIDs)
		cp.Retirements[i] = r
	}
	if c.TargetSlotsAfter != nil {
		v := *c.TargetSlotsAfter
		cp.TargetSlotsAfter = &v
	}
	cp.RevisionChunks = make([]NexumRevisionChunk, len(c.RevisionChunks))
	for i, srcCh := range c.RevisionChunks {
		dstCh := srcCh
		dstCh.TaskNames = slices.Clone(srcCh.TaskNames)
		dstCh.Specs = make([]nex.TaskSpec, len(srcCh.Specs))
		for j, sp := range srcCh.Specs {
			dstCh.Specs[j] = cloneTaskSpec(sp)
		}
		cp.RevisionChunks[i] = dstCh
	}
	cp.Actions = slices.Clone(c.Actions)
	return &cp
}

// ProjectionDigest computes a deterministic SHA-256 digest of GraphState
// excluding the signature-dependent PlanHead so pure compilation can predict
// the exact post-commit projection state before signing occurs.
func (g GraphState) ProjectionDigest() (string, error) {
	norm := g.Clone()
	norm.PlanHead = ""
	return canonicalSHA256(norm)
}

// CompileSplitJoin validates and purely compiles a SplitJoinProposal into an
// immutable PreparedPlanCommit with topological nex.PlanRevision chunks.
// It never mutates state or touches nex.GoalStore.
func CompileSplitJoin(state GraphState, p SplitJoinProposal, v *Validator) (*PreparedPlanCommit, error) {
	if v == nil {
		v = NewValidator(ValidatorConfig{})
	}
	report, err := v.ValidateSplitJoinProposal(state, p)
	if err != nil {
		return nil, err
	}
	if err := validateCompilerPlanContext(state); err != nil {
		return nil, err
	}

	preDigest, err := state.ProjectionDigest()
	if err != nil {
		return nil, err
	}

	// Build projected clone strictly locally (never mutates caller's state).
	proj := state.Clone()
	parent := proj.Tasks[p.ParentTaskName]

	createdNames := make([]string, 0, len(p.Children)+1)
	for _, c := range p.Children {
		createdNames = append(createdNames, c.Name)
	}
	createdNames = append(createdNames, p.Join.Name)

	// Mark parent superseded in projected state.
	parent.Status = StatusSuperseded
	parent.SupersededBy = slices.Clone(createdNames)
	parent.SupersededReason = p.Reason
	superseded := []SupersededTaskPlan{{
		TaskName:     parent.Name,
		PriorTaskID:  parent.TaskID,
		SupersededBy: slices.Clone(createdNames),
		Reason:       p.Reason,
	}}

	// Build child TaskNodes in topological order (respecting any ExtraDeps among siblings).
	childNodes := make(map[string]*TaskNode, len(p.Children))
	childPinDigests := make(map[string]string, len(p.Children))
	for _, c := range p.Children {
		deps := slices.Clone(parent.Deps)
		for _, ed := range c.ExtraDeps {
			deps = append(deps, ed)
		}
		verif := parent.Verification.Clone()
		if c.Verification != nil {
			verif = c.Verification.Clone()
		}
		prov := slices.Clone(parent.ProvenanceLinks)
		if parent.TaskID != "" && !slices.Contains(prov, parent.TaskID) {
			prov = append(prov, parent.TaskID)
		}
		var priorIDs []string
		if parent.TaskID != "" {
			priorIDs = []string{parent.TaskID}
		}
		specGroup := parent.SpeculativeGroup
		if c.Speculation != nil {
			specGroup = c.Speculation.GroupID
		} else if p.Speculation != nil {
			specGroup = p.Speculation.GroupID
		}
		node := &TaskNode{
			Name:               c.Name,
			SpecRevision:       1,
			PlanRegistered:     true,
			Kind:               TaskKindImplementation,
			Status:             initialTaskStatus(deps, parent.GateDeps, proj.Tasks),
			Purpose:            nonEmptyStr(c.Purpose, fmt.Sprintf("Split shard %s of %s", c.Name, parent.Name)),
			Scope:              nonEmptyStr(c.Scope, parent.Scope),
			AcceptanceCriteria: slices.Clone(c.AcceptanceCriteria),
			RequiredChecks:     slices.Clone(c.RequiredChecks),
			OwnedPaths:         slices.Clone(c.OwnedPaths),
			ReadPaths:          slices.Clone(c.ReadPaths),
			ReadOnly:           c.ReadOnly,
			Outputs:            []string{c.IsolatedOutputSlot},
			FailureOutputs:     []string{"failure"},
			Deps:               deps,
			GateDeps:           slices.Clone(parent.GateDeps),
			Verification:       verif,
			Generation:         1,
			AuthorMember:       parent.AuthorMember,
			AssignedMember:     c.AssignedMember,
			EstimatedCostUnits: c.EstimatedCostUnits,
			CostTier:           nonEmptyStr(c.CostTier, parent.CostTier),
			SpeculativeGroup:   specGroup,
			ProvenanceLinks:    prov,
			PriorTaskIDs:       priorIDs,
		}
		childNodes[c.Name] = node
		childPinDigests[c.Name] = c.InputPinDigest
		proj.Tasks[c.Name] = node
		proj.TaskOrder = append(proj.TaskOrder, c.Name)
	}

	orderedChildren, err := topoSortSubset(p.Children, childNodes)
	if err != nil {
		return nil, err
	}

	// Build join TaskNode depending on EVERY child's isolated output slot.
	joinDeps := make([]TaskEdge, 0, len(orderedChildren))
	for _, childName := range orderedChildren {
		slot := p.Join.ConsumedChildSlots[childName]
		joinDeps = append(joinDeps, TaskEdge{
			TaskName:  childName,
			Slot:      slot,
			InputName: sanitizeNexumName("join_" + childName),
			Outcome:   nex.TaskAccepted,
			Required:  true,
		})
	}
	joinProv := slices.Clone(parent.ProvenanceLinks)
	if parent.TaskID != "" && !slices.Contains(joinProv, parent.TaskID) {
		joinProv = append(joinProv, parent.TaskID)
	}
	var joinPriorIDs []string
	if parent.TaskID != "" {
		joinPriorIDs = []string{parent.TaskID}
	}
	joinNode := &TaskNode{
		Name:               p.Join.Name,
		SpecRevision:       1,
		PlanRegistered:     true,
		Kind:               TaskKindJoin,
		Status:             StatusWaitingDeps,
		Purpose:            nonEmptyStr(p.Join.Purpose, fmt.Sprintf("Join shards of %s", parent.Name)),
		Scope:              nonEmptyStr(p.Join.Scope, parent.Scope),
		AcceptanceCriteria: slices.Clone(p.Join.AcceptanceCriteria),
		RequiredChecks:     slices.Clone(p.Join.RequiredChecks),
		OwnedPaths:         slices.Clone(p.Join.OwnedPaths),
		ReadPaths:          slices.Clone(p.Join.ReadPaths),
		ReadOnly:           p.Join.ReadOnly,
		Outputs:            joinEffectiveOutputs(p.Join),
		FailureOutputs:     parent.EffectiveFailureOutputs(),
		Deps:               joinDeps,
		GateDeps:           slices.Clone(parent.GateDeps),
		Verification:       p.Join.Verification.Clone(),
		Generation:         1,
		AuthorMember:       parent.AuthorMember,
		AssignedMember:     p.Join.Owner,
		EstimatedCostUnits: p.Join.EstimatedCostUnits,
		CostTier:           nonEmptyStr(p.Join.CostTier, parent.CostTier),
		ProvenanceLinks:    joinProv,
		PriorTaskIDs:       joinPriorIDs,
	}
	proj.Tasks[joinNode.Name] = joinNode
	proj.TaskOrder = append(proj.TaskOrder, joinNode.Name)

	// Rewire direct downstream tasks from parent -> join, and collect transitive
	// downstream tasks needing re-anchoring in topological order.
	rewirePlans, orderedReanchor, err := rewireAndCollectDownstream(&proj, map[string]bool{parent.Name: true}, joinNode.Name)
	if err != nil {
		return nil, err
	}

	// Compile nex.TaskSpecs in strict topological order:
	// orderedChildren -> joinNode -> orderedReanchor (PlanRegistered).
	compiledIDs := make(map[string]string, len(orderedChildren)+1+len(orderedReanchor))
	compiledNames := make([]string, 0, len(orderedChildren)+1+len(orderedReanchor))
	compiledSpecs := make([]nex.TaskSpec, 0, len(orderedChildren)+1+len(orderedReanchor))

	for _, cn := range orderedChildren {
		node := proj.Tasks[cn]
		spec, sErr := buildNexumTaskSpec(proj, node, childPinDigests[cn], compiledIDs)
		if sErr != nil {
			return nil, sErr
		}
		node.TaskID = spec.ID()
		compiledIDs[cn] = node.TaskID
		compiledNames = append(compiledNames, cn)
		compiledSpecs = append(compiledSpecs, spec)
	}

	joinSpec, err := buildNexumTaskSpec(proj, joinNode, "", compiledIDs)
	if err != nil {
		return nil, err
	}
	joinNode.TaskID = joinSpec.ID()
	compiledIDs[joinNode.Name] = joinNode.TaskID
	compiledNames = append(compiledNames, joinNode.Name)
	compiledSpecs = append(compiledSpecs, joinSpec)

	rewirePlanByName := make(map[string]int, len(rewirePlans))
	for i, rp := range rewirePlans {
		rewirePlanByName[rp.TaskName] = i
	}
	for _, dn := range orderedReanchor {
		node := proj.Tasks[dn]
		if !node.PlanRegistered {
			continue
		}
		priorID := node.TaskID
		node.SpecRevision++
		if priorID != "" && !slices.Contains(node.PriorTaskIDs, priorID) {
			node.PriorTaskIDs = append(node.PriorTaskIDs, priorID)
		}
		spec, sErr := buildNexumTaskSpec(proj, node, "", compiledIDs)
		if sErr != nil {
			return nil, sErr
		}
		node.TaskID = spec.ID()
		compiledIDs[dn] = node.TaskID
		compiledNames = append(compiledNames, dn)
		compiledSpecs = append(compiledSpecs, spec)
		if idx, ok := rewirePlanByName[dn]; ok {
			rewirePlans[idx].NewTaskID = node.TaskID
			rewirePlans[idx].NewSpecRevision = node.SpecRevision
		}
	}

	// Apply budget & plan height advance on projection clone.
	chunksCount := chunkCount(len(compiledSpecs), v.maxChunkTasks())
	proj.PlanHeight += uint64(chunksCount)
	applyBudgetCharge(&proj.Budget, p.ProposalID, p.BudgetDeltaUnits)
	if p.Speculation != nil {
		if proj.ActiveSpeculations == nil {
			proj.ActiveSpeculations = make(map[string]contract.SpeculationSpec)
		}
		proj.ActiveSpeculations[p.Speculation.GroupID] = *p.Speculation
	}
	postDigest, err := proj.ProjectionDigest()
	if err != nil {
		return nil, err
	}

	newTasks := make([]*TaskNode, 0, len(orderedChildren)+1)
	for _, cn := range orderedChildren {
		newTasks = append(newTasks, proj.Tasks[cn].Clone())
	}
	newTasks = append(newTasks, joinNode.Clone())

	commit := &PreparedPlanCommit{
		ProposalID:                         p.ProposalID,
		ProposalDigest:                     report.ProposalDigest,
		Kind:                               "split_join",
		SwarmID:                            state.SwarmID,
		GoalID:                             state.GoalID,
		Reason:                             p.Reason,
		Actor:                              p.Actor,
		Authority:                          report.Authority,
		BasePlanHead:                       state.PlanHead,
		BasePlanHeight:                     state.PlanHeight,
		BaseSteeringEpoch:                  state.SteeringEpoch,
		ExpectedWorkforceRev:               p.Preconditions.ExpectedWorkforceRev,
		ExpectedDemandRev:                  p.Preconditions.ExpectedDemandRev,
		ExpectedPoolRev:                    p.Preconditions.ExpectedPoolRev,
		ExpectedTaskGenerations:            maps.Clone(p.Preconditions.ExpectedTaskGenerations),
		BudgetDeltaUnits:                   p.BudgetDeltaUnits,
		SupersededTasks:                    superseded,
		NewTasks:                           newTasks,
		RewiredDownstream:                  rewirePlans,
		PreCommitProjectionDigest:          preDigest,
		ExpectedPostCommitProjectionDigest: postDigest,
		ExpectedPostCommitHeight:           proj.PlanHeight,
	}

	commitID, err := computeCommitID(commit, compiledSpecs)
	if err != nil {
		return nil, err
	}
	commit.CommitID = commitID
	commit.RevisionChunks = buildRevisionChunks(commitID, compiledNames, compiledSpecs, v.maxChunkTasks())

	actions, err := BuildSplitActions(p, state.Tasks[p.ParentTaskName], report.Authority.Mode, commitID)
	if err != nil {
		return nil, err
	}
	commit.Actions = actions

	if err := commit.Validate(); err != nil {
		return nil, err
	}
	return commit, nil
}

// CompileMerge validates and purely compiles a MergeProposal into an immutable
// PreparedPlanCommit with topological nex.PlanRevision chunks.
// It never mutates state or touches nex.GoalStore.
func CompileMerge(state GraphState, p MergeProposal, v *Validator) (*PreparedPlanCommit, error) {
	if v == nil {
		v = NewValidator(ValidatorConfig{})
	}
	report, err := v.ValidateMergeProposal(state, p)
	if err != nil {
		return nil, err
	}
	if err := validateCompilerPlanContext(state); err != nil {
		return nil, err
	}

	preDigest, err := state.ProjectionDigest()
	if err != nil {
		return nil, err
	}

	proj := state.Clone()
	superseded, mergedNode, rewirePlans, orderedReanchor, err := applyMergeCompilation(&proj, p)
	if err != nil {
		return nil, err
	}

	compiledIDs := make(map[string]string, 1+len(orderedReanchor))
	compiledNames := make([]string, 0, 1+len(orderedReanchor))
	compiledSpecs := make([]nex.TaskSpec, 0, 1+len(orderedReanchor))

	mergedSpec, err := buildNexumTaskSpec(proj, mergedNode, "", compiledIDs)
	if err != nil {
		return nil, err
	}
	mergedNode.TaskID = mergedSpec.ID()
	compiledIDs[mergedNode.Name] = mergedNode.TaskID
	compiledNames = append(compiledNames, mergedNode.Name)
	compiledSpecs = append(compiledSpecs, mergedSpec)

	rewirePlanByName := make(map[string]int, len(rewirePlans))
	for i, rp := range rewirePlans {
		rewirePlanByName[rp.TaskName] = i
	}
	for _, dn := range orderedReanchor {
		node := proj.Tasks[dn]
		if !node.PlanRegistered {
			continue
		}
		priorID := node.TaskID
		node.SpecRevision++
		if priorID != "" && !slices.Contains(node.PriorTaskIDs, priorID) {
			node.PriorTaskIDs = append(node.PriorTaskIDs, priorID)
		}
		spec, sErr := buildNexumTaskSpec(proj, node, "", compiledIDs)
		if sErr != nil {
			return nil, sErr
		}
		node.TaskID = spec.ID()
		compiledIDs[dn] = node.TaskID
		compiledNames = append(compiledNames, dn)
		compiledSpecs = append(compiledSpecs, spec)
		if idx, ok := rewirePlanByName[dn]; ok {
			rewirePlans[idx].NewTaskID = node.TaskID
			rewirePlans[idx].NewSpecRevision = node.SpecRevision
		}
	}

	chunksCount := chunkCount(len(compiledSpecs), v.maxChunkTasks())
	proj.PlanHeight += uint64(chunksCount)
	applyBudgetCharge(&proj.Budget, p.ProposalID, p.BudgetDeltaUnits)

	postDigest, err := proj.ProjectionDigest()
	if err != nil {
		return nil, err
	}

	commit := &PreparedPlanCommit{
		ProposalID:                         p.ProposalID,
		ProposalDigest:                     report.ProposalDigest,
		Kind:                               "merge",
		SwarmID:                            state.SwarmID,
		GoalID:                             state.GoalID,
		Reason:                             p.Reason,
		Actor:                              p.Actor,
		Authority:                          report.Authority,
		BasePlanHead:                       state.PlanHead,
		BasePlanHeight:                     state.PlanHeight,
		BaseSteeringEpoch:                  state.SteeringEpoch,
		ExpectedWorkforceRev:               p.Preconditions.ExpectedWorkforceRev,
		ExpectedDemandRev:                  p.Preconditions.ExpectedDemandRev,
		ExpectedPoolRev:                    p.Preconditions.ExpectedPoolRev,
		ExpectedTaskGenerations:            maps.Clone(p.Preconditions.ExpectedTaskGenerations),
		BudgetDeltaUnits:                   p.BudgetDeltaUnits,
		SupersededTasks:                    superseded,
		NewTasks:                           []*TaskNode{mergedNode.Clone()},
		RewiredDownstream:                  rewirePlans,
		PreCommitProjectionDigest:          preDigest,
		ExpectedPostCommitProjectionDigest: postDigest,
		ExpectedPostCommitHeight:           proj.PlanHeight,
	}

	commitID, err := computeCommitID(commit, compiledSpecs)
	if err != nil {
		return nil, err
	}
	commit.CommitID = commitID
	commit.RevisionChunks = buildRevisionChunks(commitID, compiledNames, compiledSpecs, v.maxChunkTasks())

	actions, err := BuildMergeActions(p, &state, report.Authority.Mode, commitID)
	if err != nil {
		return nil, err
	}
	commit.Actions = actions

	if err := commit.Validate(); err != nil {
		return nil, err
	}
	return commit, nil
}

// CompileConsolidation validates and purely compiles a ConsolidationProposal
// into an immutable PreparedPlanCommit covering merges, preserved artifacts,
// safe handoffs, speculative drains, and clean member retirements.
func CompileConsolidation(state GraphState, p ConsolidationProposal, v *Validator) (*PreparedPlanCommit, error) {
	if v == nil {
		v = NewValidator(ValidatorConfig{})
	}
	report, err := v.ValidateConsolidationProposal(state, p)
	if err != nil {
		return nil, err
	}
	if err := validateCompilerPlanContext(state); err != nil {
		return nil, err
	}

	preDigest, err := state.ProjectionDigest()
	if err != nil {
		return nil, err
	}

	proj := state.Clone()
	var allSuperseded []SupersededTaskPlan
	var allNewTasks []*TaskNode
	mergedNodeSet := make(map[string]bool, len(p.Merges))
	compiledIDs := make(map[string]string)
	var compiledNames []string
	var compiledSpecs []nex.TaskSpec
	replacementMap := make(map[string]string)
	budgetCharges := make([]BudgetCharge, 0, 1+len(p.Merges))
	budgetCharges = append(budgetCharges, BudgetCharge{
		ProposalID: p.ProposalID,
		Units:      p.BudgetDeltaUnits,
	})
	totalBudgetDelta := p.BudgetDeltaUnits
	expectedGens := maps.Clone(p.Preconditions.ExpectedTaskGenerations)

	// 1. Stage all merges first so replacementMap covers every superseded source
	// before any TaskSpec is compiled (handling cross-merge cascading deps cleanly).
	for i, mp := range p.Merges {
		if strings.TrimSpace(mp.ProposalID) == "" {
			mp.ProposalID = fmt.Sprintf("%s-merge-%d", p.ProposalID, i)
		}
		sup, mergedNode := stageMergeNodes(&proj, mp)
		allSuperseded = append(allSuperseded, sup...)
		for _, srcName := range mp.SourceTaskNames {
			replacementMap[srcName] = mergedNode.Name
		}
		mergedNodeSet[mergedNode.Name] = true
		allNewTasks = append(allNewTasks, mergedNode)
		budgetCharges = append(budgetCharges, BudgetCharge{
			ProposalID: mp.ProposalID,
			Units:      mp.BudgetDeltaUnits,
		})
		totalBudgetDelta += mp.BudgetDeltaUnits
		for tn, gen := range mp.Preconditions.ExpectedTaskGenerations {
			if expectedGens == nil {
				expectedGens = make(map[string]uint64)
			}
			expectedGens[tn] = gen
		}
	}

	// 2. Rewire any merged node whose declared dependencies reference a source
	// superseded by another merge in this same consolidation.
	for _, mergedNode := range allNewTasks {
		dedup := make(map[string]bool, len(mergedNode.Deps))
		newDeps := make([]TaskEdge, 0, len(mergedNode.Deps))
		for _, dep := range mergedNode.Deps {
			nextDep := dep
			if repl, ok := replacementMap[dep.TaskName]; ok {
				nextDep.TaskName = repl
			}
			key := nextDep.TaskName + "|" + nextDep.EffectiveSlot() + "|" + string(nextDep.EffectiveOutcome())
			if !dedup[key] {
				dedup[key] = true
				newDeps = append(newDeps, nextDep)
			}
		}
		mergedNode.Deps = newDeps
		mergedNode.Status = initialTaskStatus(mergedNode.Deps, mergedNode.GateDeps, proj.Tasks)
	}

	// 3. Compile all merged nodes in topological order so upstream merged nodes
	// receive their TaskSpec.ID() before dependent merged nodes reference them.
	if len(mergedNodeSet) > 0 {
		orderedMerged, tErr := topoSortTaskNames(&proj, mergedNodeSet)
		if tErr != nil {
			return nil, tErr
		}
		for _, mn := range orderedMerged {
			mergedNode := proj.Tasks[mn]
			mergedSpec, sErr := buildNexumTaskSpec(proj, mergedNode, "", compiledIDs)
			if sErr != nil {
				return nil, sErr
			}
			mergedNode.TaskID = mergedSpec.ID()
			compiledIDs[mergedNode.Name] = mergedNode.TaskID
			compiledNames = append(compiledNames, mergedNode.Name)
			compiledSpecs = append(compiledSpecs, mergedSpec)
		}
	}

	var allRewired []RewiredTaskPlan
	if len(replacementMap) > 0 {
		rewirePlans, orderedReanchor, rErr := rewireAndCollectDownstreamMap(&proj, replacementMap)
		if rErr != nil {
			return nil, rErr
		}
		rewiredIndex := make(map[string]int, len(rewirePlans))
		for i, rp := range rewirePlans {
			rewiredIndex[rp.TaskName] = i
		}
		for _, dn := range orderedReanchor {
			node := proj.Tasks[dn]
			if !node.PlanRegistered {
				continue
			}
			priorID := node.TaskID
			node.SpecRevision++
			if priorID != "" && !slices.Contains(node.PriorTaskIDs, priorID) {
				node.PriorTaskIDs = append(node.PriorTaskIDs, priorID)
			}
			spec, sErr := buildNexumTaskSpec(proj, node, "", compiledIDs)
			if sErr != nil {
				return nil, sErr
			}
			node.TaskID = spec.ID()
			compiledIDs[dn] = node.TaskID
			compiledNames = append(compiledNames, dn)
			compiledSpecs = append(compiledSpecs, spec)
			if idx, ok := rewiredIndex[dn]; ok {
				rewirePlans[idx].NewTaskID = node.TaskID
				rewirePlans[idx].NewSpecRevision = node.SpecRevision
			}
		}
		allRewired = rewirePlans
	}

	// Snapshot newly created tasks before applying consolidation side effects so
	// ApplyProjectionToGraphState reproduces the identical post-commit state.
	clonedNew := make([]*TaskNode, len(allNewTasks))
	for i, n := range allNewTasks {
		clonedNew[i] = proj.Tasks[n.Name].Clone()
	}

	// Apply speculative drains, preserved artifacts, handoffs, retirements,
	// and optional target_slots adjustment onto the projection clone.
	applyConsolidationSideEffects(&proj, p.PreservedArtifacts, p.Handoffs, p.SpeculativeDrains, p.Retirements, p.TargetSlotsAfter)

	chunksCount := chunkCount(len(compiledSpecs), v.maxChunkTasks())
	proj.PlanHeight += uint64(chunksCount)
	applyBudgetCharges(&proj.Budget, p.ProposalID, totalBudgetDelta, budgetCharges)

	postDigest, err := proj.ProjectionDigest()
	if err != nil {
		return nil, err
	}

	var targetSlotsCopy *int
	if p.TargetSlotsAfter != nil {
		val := *p.TargetSlotsAfter
		targetSlotsCopy = &val
	}

	commit := &PreparedPlanCommit{
		ProposalID:                         p.ProposalID,
		ProposalDigest:                     report.ProposalDigest,
		Kind:                               "consolidation",
		SwarmID:                            state.SwarmID,
		GoalID:                             state.GoalID,
		Reason:                             p.Reason,
		Actor:                              p.Actor,
		Authority:                          report.Authority,
		BasePlanHead:                       state.PlanHead,
		BasePlanHeight:                     state.PlanHeight,
		BaseSteeringEpoch:                  state.SteeringEpoch,
		ExpectedWorkforceRev:               p.Preconditions.ExpectedWorkforceRev,
		ExpectedDemandRev:                  p.Preconditions.ExpectedDemandRev,
		ExpectedPoolRev:                    p.Preconditions.ExpectedPoolRev,
		ExpectedTaskGenerations:            expectedGens,
		BudgetDeltaUnits:                   totalBudgetDelta,
		BudgetCharges:                      budgetCharges,
		SupersededTasks:                    allSuperseded,
		NewTasks:                           clonedNew,
		RewiredDownstream:                  allRewired,
		PreservedArtifacts:                 slices.Clone(p.PreservedArtifacts),
		Handoffs:                           slices.Clone(p.Handoffs),
		SpeculativeDrains:                  slices.Clone(p.SpeculativeDrains),
		Retirements:                        slices.Clone(p.Retirements),
		TargetSlotsAfter:                   targetSlotsCopy,
		PreCommitProjectionDigest:          preDigest,
		ExpectedPostCommitProjectionDigest: postDigest,
		ExpectedPostCommitHeight:           proj.PlanHeight,
	}

	commitID, err := computeCommitID(commit, compiledSpecs)
	if err != nil {
		return nil, err
	}
	commit.CommitID = commitID
	if len(compiledSpecs) > 0 {
		commit.RevisionChunks = buildRevisionChunks(commitID, compiledNames, compiledSpecs, v.maxChunkTasks())
	}

	actions, err := BuildConsolidationActions(p, &state, report.Authority.Mode, commitID)
	if err != nil {
		return nil, err
	}
	commit.Actions = actions

	if err := commit.Validate(); err != nil {
		return nil, err
	}
	return commit, nil
}

func validateCompilerPlanContext(state GraphState) error {
	if !isLowerHex64(state.GoalID) {
		return fmt.Errorf("%w: compilation requires valid 64-hex goal_id (got %q)", ErrInvalidProposal, state.GoalID)
	}
	if strings.TrimSpace(state.PlanHead) == "" {
		return fmt.Errorf("%w: compilation requires non-empty plan_head", ErrInvalidProposal)
	}
	if err := state.PlannerAuthority.Validate(); err != nil {
		return fmt.Errorf("%w: compilation requires valid planner_authority public key: %v", ErrInvalidProposal, err)
	}
	return nil
}

func applyMergeCompilation(proj *GraphState, p MergeProposal) ([]SupersededTaskPlan, *TaskNode, []RewiredTaskPlan, []string, error) {
	superseded, mergedNode := stageMergeNodes(proj, p)
	sourceSet := make(map[string]bool, len(p.SourceTaskNames))
	for _, srcName := range p.SourceTaskNames {
		sourceSet[srcName] = true
	}
	rewirePlans, orderedReanchor, err := rewireAndCollectDownstream(proj, sourceSet, mergedNode.Name)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return superseded, mergedNode, rewirePlans, orderedReanchor, nil
}

func stageMergeNodes(proj *GraphState, p MergeProposal) ([]SupersededTaskPlan, *TaskNode) {
	superseded := make([]SupersededTaskPlan, 0, len(p.SourceTaskNames))
	var priorIDs []string
	prov := slices.Clone(p.MergedTask.ProvenanceLinks)
	var inheritedReadPaths []string

	for _, srcName := range p.SourceTaskNames {
		src := proj.Tasks[srcName]
		src.Status = StatusSuperseded
		src.SupersededBy = []string{p.MergedTask.Name}
		src.SupersededReason = p.Reason
		superseded = append(superseded, SupersededTaskPlan{
			TaskName:     src.Name,
			PriorTaskID:  src.TaskID,
			SupersededBy: []string{p.MergedTask.Name},
			Reason:       p.Reason,
		})
		if src.TaskID != "" {
			if !slices.Contains(priorIDs, src.TaskID) {
				priorIDs = append(priorIDs, src.TaskID)
			}
			if !slices.Contains(prov, src.TaskID) {
				prov = append(prov, src.TaskID)
			}
		}
		for _, pl := range src.ProvenanceLinks {
			if !slices.Contains(prov, pl) {
				prov = append(prov, pl)
			}
		}
		for _, rp := range src.ReadPaths {
			if !slices.Contains(inheritedReadPaths, rp) {
				inheritedReadPaths = append(inheritedReadPaths, rp)
			}
		}
	}

	outs := slices.Clone(p.MergedTask.Outputs)
	if len(outs) == 0 {
		outs = []string{"output"}
	}
	readPaths := slices.Clone(p.MergedTask.ReadPaths)
	if len(readPaths) == 0 {
		readPaths = inheritedReadPaths
	}
	kind := p.MergedTask.Kind
	if kind == "" {
		kind = TaskKindImplementation
	}
	mergedNode := &TaskNode{
		Name:               p.MergedTask.Name,
		SpecRevision:       1,
		PlanRegistered:     true,
		Kind:               kind,
		Status:             initialTaskStatus(p.MergedTask.Deps, p.MergedTask.GateDeps, proj.Tasks),
		Purpose:            nonEmptyStr(p.MergedTask.Purpose, fmt.Sprintf("Merged task for %s", strings.Join(p.SourceTaskNames, ", "))),
		Scope:              nonEmptyStr(p.MergedTask.Scope, fmt.Sprintf("merged:%s", p.MergedTask.Name)),
		AcceptanceCriteria: slices.Clone(p.MergedTask.AcceptanceCriteria),
		RequiredChecks:     slices.Clone(p.MergedTask.RequiredChecks),
		OwnedPaths:         slices.Clone(p.MergedTask.OwnedPaths),
		ReadPaths:          readPaths,
		ReadOnly:           p.MergedTask.ReadOnly,
		Outputs:            outs,
		FailureOutputs:     []string{"failure"},
		Deps:               slices.Clone(p.MergedTask.Deps),
		GateDeps:           slices.Clone(p.MergedTask.GateDeps),
		Verification:       p.MergedTask.Verification.Clone(),
		Generation:         1,
		AssignedMember:     p.MergedTask.AssignedMember,
		EstimatedCostUnits: p.MergedTask.EstimatedCostUnits,
		CostTier:           p.MergedTask.CostTier,
		ProvenanceLinks:    prov,
		PriorTaskIDs:       priorIDs,
	}
	proj.Tasks[mergedNode.Name] = mergedNode
	proj.TaskOrder = append(proj.TaskOrder, mergedNode.Name)
	return superseded, mergedNode
}

func rewireAndCollectDownstream(proj *GraphState, replaced map[string]bool, replacementName string) ([]RewiredTaskPlan, []string, error) {
	replMap := make(map[string]string, len(replaced))
	for src := range replaced {
		replMap[src] = replacementName
	}
	return rewireAndCollectDownstreamMap(proj, replMap)
}

func rewireAndCollectDownstreamMap(proj *GraphState, replacementMap map[string]string) ([]RewiredTaskPlan, []string, error) {
	replacementTargets := make(map[string]bool, len(replacementMap))
	for _, dst := range replacementMap {
		replacementTargets[dst] = true
	}
	directSet := make(map[string]bool)
	for _, name := range proj.OrderedTaskNames() {
		if _, isReplaced := replacementMap[name]; isReplaced || replacementTargets[name] {
			continue
		}
		t := proj.Tasks[name]
		if t == nil || t.Status.IsTerminal() {
			continue
		}
		changed := false
		dedup := make(map[string]bool)
		newDeps := make([]TaskEdge, 0, len(t.Deps))
		for _, dep := range t.Deps {
			nextDep := dep
			if repl, ok := replacementMap[dep.TaskName]; ok {
				nextDep.TaskName = repl
				changed = true
			}
			key := nextDep.TaskName + "|" + nextDep.EffectiveSlot() + "|" + string(nextDep.EffectiveOutcome())
			if !dedup[key] {
				dedup[key] = true
				newDeps = append(newDeps, nextDep)
			}
		}
		if changed {
			t.Deps = newDeps
			t.Status = initialTaskStatus(t.Deps, t.GateDeps, proj.Tasks)
			directSet[name] = true
		}
	}

	if len(directSet) == 0 {
		return nil, nil, nil
	}

	// Collect all transitive downstream tasks reachable from directSet so any
	// PlanRegistered task whose upstream TaskID changes is also re-anchored in
	// strict topological order.
	affected := make(map[string]bool, len(directSet))
	for n := range directSet {
		affected[n] = true
	}
	changed := true
	for changed {
		changed = false
		for _, name := range proj.OrderedTaskNames() {
			if affected[name] || replacementTargets[name] {
				continue
			}
			if _, isReplaced := replacementMap[name]; isReplaced {
				continue
			}
			t := proj.Tasks[name]
			if t == nil || t.Status.IsTerminal() {
				continue
			}
			for _, dep := range t.Deps {
				if affected[dep.TaskName] {
					affected[name] = true
					changed = true
					break
				}
			}
		}
	}

	ordered, err := topoSortTaskNames(proj, affected)
	if err != nil {
		return nil, nil, err
	}

	plans := make([]RewiredTaskPlan, 0, len(ordered))
	for _, name := range ordered {
		t := proj.Tasks[name]
		plans = append(plans, RewiredTaskPlan{
			TaskName:        name,
			DirectRewire:    directSet[name],
			PlanRegistered:  t.PlanRegistered,
			PriorTaskID:     t.TaskID,
			NewTaskID:       t.TaskID,
			NewSpecRevision: t.SpecRevision,
			NewDeps:         slices.Clone(t.Deps),
		})
	}
	return plans, ordered, nil
}

func topoSortSubset(children []ProposedChildTask, nodes map[string]*TaskNode) ([]string, error) {
	subset := make(map[string]bool, len(children))
	order := make([]string, 0, len(children))
	for _, c := range children {
		subset[c.Name] = true
		order = append(order, c.Name)
	}
	inDeg := make(map[string]int, len(children))
	dependents := make(map[string][]string, len(children))
	for _, name := range order {
		inDeg[name] = 0
	}
	for _, name := range order {
		n := nodes[name]
		for _, dep := range n.Deps {
			if subset[dep.TaskName] {
				inDeg[name]++
				dependents[dep.TaskName] = append(dependents[dep.TaskName], name)
			}
		}
	}
	var ready []string
	for _, name := range order {
		if inDeg[name] == 0 {
			ready = append(ready, name)
		}
	}
	var out []string
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		out = append(out, cur)
		for _, next := range dependents[cur] {
			inDeg[next]--
			if inDeg[next] == 0 {
				ready = append(ready, next)
			}
		}
	}
	if len(out) != len(children) {
		return nil, fmt.Errorf("%w: cycle among split children", ErrGraphCycle)
	}
	return out, nil
}

func topoSortTaskNames(proj *GraphState, subset map[string]bool) ([]string, error) {
	names := make([]string, 0, len(subset))
	for _, n := range proj.OrderedTaskNames() {
		if subset[n] {
			names = append(names, n)
		}
	}
	inDeg := make(map[string]int, len(names))
	dependents := make(map[string][]string, len(names))
	for _, n := range names {
		inDeg[n] = 0
	}
	for _, n := range names {
		t := proj.Tasks[n]
		seen := make(map[string]bool)
		for _, dep := range t.Deps {
			if subset[dep.TaskName] && !seen[dep.TaskName] {
				seen[dep.TaskName] = true
				inDeg[n]++
				dependents[dep.TaskName] = append(dependents[dep.TaskName], n)
			}
		}
	}
	var ready []string
	for _, n := range names {
		if inDeg[n] == 0 {
			ready = append(ready, n)
		}
	}
	var out []string
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		out = append(out, cur)
		for _, next := range dependents[cur] {
			inDeg[next]--
			if inDeg[next] == 0 {
				ready = append(ready, next)
			}
		}
	}
	if len(out) != len(names) {
		return nil, fmt.Errorf("%w: cycle among downstream rewired tasks", ErrGraphCycle)
	}
	return out, nil
}

func buildNexumTaskSpec(proj GraphState, node *TaskNode, inputPinDigest string, compiledIDs map[string]string) (nex.TaskSpec, error) {
	specRev := node.SpecRevision
	if specRev <= 0 {
		specRev = 1
	}
	nonce := fmt.Sprintf("task-%s-r%d", sanitizeNexumName(node.Name), specRev)
	purpose := nonEmptyStr(node.Purpose, node.Name)
	scope := nonEmptyStr(node.Scope, purpose)

	specHash := node.SpecificationHash
	if !isLowerHex64(specHash) {
		specHash = nex.Hash(struct {
			Domain          string   `json:"domain"`
			Name            string   `json:"name"`
			Kind            TaskKind `json:"kind"`
			Purpose         string   `json:"purpose"`
			Scope           string   `json:"scope"`
			InputPinDigest  string   `json:"input_pin_digest,omitempty"`
			OwnedPaths      []string `json:"owned_paths,omitempty"`
			ReadPaths       []string `json:"read_paths,omitempty"`
			ReadOnly        bool     `json:"read_only,omitempty"`
			CostTier        string   `json:"cost_tier,omitempty"`
			PriorTaskIDs    []string `json:"prior_task_ids,omitempty"`
			ProvenanceLinks []string `json:"provenance_links,omitempty"`
		}{
			Domain:          "nectere/turnloop-revision/spec/v1",
			Name:            node.Name,
			Kind:            node.Kind,
			Purpose:         purpose,
			Scope:           scope,
			InputPinDigest:  inputPinDigest,
			OwnedPaths:      node.OwnedPaths,
			ReadPaths:       node.ReadPaths,
			ReadOnly:        node.ReadOnly,
			CostTier:        node.CostTier,
			PriorTaskIDs:    node.PriorTaskIDs,
			ProvenanceLinks: node.ProvenanceLinks,
		})
	}
	acceptanceHash := nex.Hash(struct {
		Domain             string             `json:"domain"`
		AcceptanceCriteria []string           `json:"acceptance_criteria,omitempty"`
		RequiredChecks     []string           `json:"required_checks,omitempty"`
		Verification       VerificationPolicy `json:"verification"`
	}{
		Domain:             "nectere/turnloop-revision/acceptance/v1",
		AcceptanceCriteria: node.AcceptanceCriteria,
		RequiredChecks:     node.RequiredChecks,
		Verification:       node.Verification,
	})
	failHash := node.FailurePolicyHash
	if !isLowerHex64(failHash) {
		failHash = nex.Hash("nectere/turnloop-revision/failure-policy/v1:" + node.Name)
	}

	var concreteDeps []nex.TaskDependency
	var plannedDeps []nex.PlannedDependency
	usedInputs := make(map[string]bool, len(node.Deps))

	for i, dep := range node.Deps {
		upID := compiledIDs[dep.TaskName]
		if upID == "" {
			if upNode := proj.Tasks[dep.TaskName]; upNode != nil {
				upID = upNode.TaskID
			}
		}
		if !isLowerHex64(upID) {
			return nex.TaskSpec{}, fmt.Errorf("%w: task %q dependency %q lacks registered Nexum TaskID",
				ErrInvalidProposal, node.Name, dep.TaskName)
		}
		inName := sanitizeNexumName(dep.InputName)
		if inName == "" || usedInputs[inName] {
			inName = fmt.Sprintf("in_%d_%s", i, sanitizeNexumName(dep.TaskName))
			if len(inName) > 64 {
				inName = inName[:64]
			}
		}
		usedInputs[inName] = true
		slot := dep.EffectiveSlot()
		outcome := dep.EffectiveOutcome()

		if isLowerHex64(dep.ArtifactDigest) && isLowerHex64(dep.ProtocolID) && isLowerHex64(dep.Head) {
			concreteDeps = append(concreteDeps, nex.TaskDependency{
				Input:      inName,
				TaskID:     upID,
				ProtocolID: dep.ProtocolID,
				Head:       dep.Head,
				Slot:       slot,
				Digest:     dep.ArtifactDigest,
				Outcome:    outcome,
			})
		} else {
			plannedDeps = append(plannedDeps, nex.PlannedDependency{
				Input:   inName,
				TaskID:  upID,
				Slot:    slot,
				Outcome: outcome,
			})
		}
	}

	var gateDeps []nex.TaskGateDependency
	for _, gd := range node.GateDeps {
		gateDeps = append(gateDeps, nex.TaskGateDependency{
			GateID:                 gd.GateID,
			RequiredPhase:          gd.RequiredPhase,
			OptionID:               gd.OptionID,
			ExpectedCommitment:     gd.ExpectedCommitment,
			ExpectedDeadlockReason: gd.ExpectedDeadlockReason,
		})
	}

	return nex.TaskSpec{
		GoalID:              proj.GoalID,
		Nonce:               nonce,
		Purpose:             purpose,
		Scope:               scope,
		SpecificationHash:   specHash,
		AcceptanceHash:      acceptanceHash,
		FailurePolicyHash:   failHash,
		Authority:           clonePublic(proj.PlannerAuthority),
		Outputs:             node.EffectiveOutputs(),
		FailureOutputs:      node.EffectiveFailureOutputs(),
		Dependencies:        concreteDeps,
		PlannedDependencies: plannedDeps,
		GateDependencies:    gateDeps,
	}, nil
}

func applyConsolidationSideEffects(
	proj *GraphState,
	artifacts []PreservedArtifact,
	handoffs []SafeHandoffSpec,
	drains []SpeculativeDrain,
	retirements []MemberRetirement,
	targetSlotsAfter *int,
) {
	for _, dr := range drains {
		for _, tn := range dr.CancelTaskNames {
			if t := proj.Tasks[tn]; t != nil {
				t.Status = StatusCancelled
				t.ActiveLease = nil
			}
		}
		if proj.ActiveSpeculations != nil {
			delete(proj.ActiveSpeculations, dr.GroupID)
		}
	}
	for _, art := range artifacts {
		if dst := proj.Tasks[art.BoundToTaskName]; dst != nil {
			already := false
			for _, existing := range dst.PreservedArtifacts {
				if existing.ArtifactID == art.ArtifactID {
					already = true
					break
				}
			}
			if !already {
				dst.PreservedArtifacts = append(dst.PreservedArtifacts, art)
			}
		}
	}
	for _, h := range handoffs {
		if src := proj.Tasks[h.FromTaskName]; src != nil && src.ActiveLease != nil {
			// Release old active lease cleanly at verified handoff point; never rewrite in place.
			src.ActiveLease = nil
			if !src.Status.IsTerminal() {
				src.Status = StatusSuperseded
				src.SupersededBy = []string{h.ToTaskName}
				src.SupersededReason = "safe_handoff:" + h.HandoffID
			}
		}
		if dst := proj.Tasks[h.ToTaskName]; dst != nil {
			dst.AssignedMember = h.ToMember
			if !slices.Contains(dst.ProvenanceLinks, h.CheckpointDigest) {
				dst.ProvenanceLinks = append(dst.ProvenanceLinks, h.CheckpointDigest)
			}
		}
	}
	for _, ret := range retirements {
		if mem := proj.Members[ret.MemberName]; mem != nil {
			mem.State = "retired"
			mem.ActiveTasks = nil
			mem.PendingReviews = nil
			mem.UnsettledArtifacts = nil
			mem.PendingHandoffs = nil
		}
	}
	if targetSlotsAfter != nil {
		proj.TargetSlots = *targetSlotsAfter
	}
}

func applyBudgetCharge(b *BudgetState, proposalID string, delta uint64) {
	if b == nil {
		return
	}
	if b.ChargedActionIDs == nil {
		b.ChargedActionIDs = make(map[string]uint64)
	}
	b.ChargedActionIDs[proposalID] = delta
	b.ReservedUnits += delta
}

func applyBudgetCharges(b *BudgetState, primaryID string, primaryDelta uint64, charges []BudgetCharge) {
	if len(charges) == 0 {
		applyBudgetCharge(b, primaryID, primaryDelta)
		return
	}
	for _, ch := range charges {
		applyBudgetCharge(b, ch.ProposalID, ch.Units)
	}
}

func initialTaskStatus(deps []TaskEdge, gates []GateDep, tasks map[string]*TaskNode) TaskStatus {
	for _, d := range deps {
		up := tasks[d.TaskName]
		if up == nil || up.Status != StatusAccepted {
			return StatusWaitingDeps
		}
	}
	if len(gates) > 0 {
		return StatusWaitingGate
	}
	return StatusUnclaimed
}

func computeCommitID(c *PreparedPlanCommit, specs []nex.TaskSpec) (string, error) {
	return canonicalSHA256(struct {
		Domain                             string             `json:"domain"`
		ProposalID                         string             `json:"proposal_id"`
		ProposalDigest                     string             `json:"proposal_digest"`
		Kind                               string             `json:"kind"`
		SwarmID                            string             `json:"swarm_id"`
		GoalID                             string             `json:"goal_id"`
		BasePlanHead                       string             `json:"base_plan_head"`
		BasePlanHeight                     uint64             `json:"base_plan_height"`
		PreCommitProjectionDigest          string             `json:"pre_commit_projection_digest"`
		ExpectedPostCommitProjectionDigest string                 `json:"expected_post_commit_projection_digest"`
		BudgetCharges                      []BudgetCharge         `json:"budget_charges,omitempty"`
		Specs                              []nex.TaskSpec         `json:"specs,omitempty"`
		AuthorityMode                      contract.AuthorityMode `json:"authority_mode"`
	}{
		Domain:                             "nectere/turnloop-revision/prepared-commit/v1",
		ProposalID:                         c.ProposalID,
		ProposalDigest:                     c.ProposalDigest,
		Kind:                               c.Kind,
		SwarmID:                            c.SwarmID,
		GoalID:                             c.GoalID,
		BasePlanHead:                       c.BasePlanHead,
		BasePlanHeight:                     c.BasePlanHeight,
		PreCommitProjectionDigest:          c.PreCommitProjectionDigest,
		ExpectedPostCommitProjectionDigest: c.ExpectedPostCommitProjectionDigest,
		BudgetCharges:                      c.BudgetCharges,
		Specs:                              specs,
		AuthorityMode:                      c.Authority.Mode,
	})
}

func buildRevisionChunks(commitID string, names []string, specs []nex.TaskSpec, maxPerChunk int) []NexumRevisionChunk {
	if len(specs) == 0 {
		return nil
	}
	if maxPerChunk <= 0 || maxPerChunk > DefaultMaxRevisionChunkTasks {
		maxPerChunk = DefaultMaxRevisionChunkTasks
	}
	tag := commitID
	if len(tag) > 12 {
		tag = tag[:12]
	}
	chunks := make([]NexumRevisionChunk, 0, chunkCount(len(specs), maxPerChunk))
	for start, idx := 0, 0; start < len(specs); start, idx = start+maxPerChunk, idx+1 {
		end := min(start+maxPerChunk, len(specs))
		chunkSpecs := make([]nex.TaskSpec, end-start)
		for i := start; i < end; i++ {
			chunkSpecs[i-start] = cloneTaskSpec(specs[i])
		}
		chunks = append(chunks, NexumRevisionChunk{
			ChunkIndex: idx,
			RequestID:  fmt.Sprintf("rev-%s-c%d", tag, idx),
			TaskNames:  slices.Clone(names[start:end]),
			Specs:      chunkSpecs,
		})
	}
	return chunks
}

func chunkCount(n, maxPerChunk int) int {
	if n <= 0 {
		return 0
	}
	if maxPerChunk <= 0 {
		maxPerChunk = DefaultMaxRevisionChunkTasks
	}
	return (n + maxPerChunk - 1) / maxPerChunk
}

func cloneTaskSpec(s nex.TaskSpec) nex.TaskSpec {
	out := s
	out.Authority = clonePublic(s.Authority)
	out.Outputs = slices.Clone(s.Outputs)
	out.FailureOutputs = slices.Clone(s.FailureOutputs)
	out.Dependencies = slices.Clone(s.Dependencies)
	out.PlannedDependencies = slices.Clone(s.PlannedDependencies)
	out.GateDependencies = slices.Clone(s.GateDependencies)
	return out
}

func nonEmptyStr(a, fallback string) string {
	if s := strings.TrimSpace(a); s != "" {
		return s
	}
	return fallback
}
