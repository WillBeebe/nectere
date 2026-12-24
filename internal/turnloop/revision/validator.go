package revision

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision/internal/revw5"
)

// ValidatorConfig configures pure read-only graph mutation validation.
type ValidatorConfig struct {
	// GraphProvider optionally supplies the full GraphState when Validator is
	// called via the lean Package B contract.GraphMutationValidator interface.
	GraphProvider func(swarmID string) (*GraphState, bool)

	// MinSplitSpeedup sets the minimum speedup factor required to justify a
	// task split over join/coordination overhead (defaults to DefaultMinSplitSpeedup).
	MinSplitSpeedup float64

	// MaxRevisionChunkTasks caps tasks per Nexum PlanRevision (defaults to 256).
	MaxRevisionChunkTasks int

	// DisableCostBenefitCheck disables the split speedup gate when callers need
	// to test structural invariants independently.
	DisableCostBenefitCheck bool
}

// Validator performs strictly read-only validation of split/join, merge, and
// consolidation proposals and implements Package B's contract.GraphMutationValidator.
type Validator struct {
	cfg ValidatorConfig
}

var _ contract.GraphMutationValidator = (*Validator)(nil)

// NewValidator creates a read-only graph mutation validator.
func NewValidator(cfg ValidatorConfig) *Validator {
	if cfg.MinSplitSpeedup <= 0 {
		cfg.MinSplitSpeedup = DefaultMinSplitSpeedup
	}
	if cfg.MaxRevisionChunkTasks <= 0 || cfg.MaxRevisionChunkTasks > DefaultMaxRevisionChunkTasks {
		cfg.MaxRevisionChunkTasks = DefaultMaxRevisionChunkTasks
	}
	return &Validator{cfg: cfg}
}

// ValidateSplit implements contract.GraphMutationValidator against a frozen
// Package B DecisionSnapshot (plus optional GraphProvider enrichment).
// It never mutates snap or any backing GraphState.
func (v *Validator) ValidateSplit(snap contract.DecisionSnapshot, spec contract.SplitSpec) error {
	if err := snap.Validate(); err != nil {
		return err
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	if spec.ParentPlanHead != snap.PlanHead {
		return fmt.Errorf("%w: split parent_plan_head %q != snapshot plan_head %q",
			ErrConflictingWriter, spec.ParentPlanHead, snap.PlanHead)
	}
	for _, al := range snap.Frontier.ActiveLeases {
		if al.TaskName == spec.ParentTaskName {
			return fmt.Errorf("%w: parent task %q holds an active lease by %q (gen %d)",
				ErrActiveLeaseMutation, spec.ParentTaskName, al.MemberName, al.Generation)
		}
	}
	for _, rev := range snap.Frontier.EligibleReviews {
		if rev.TaskName == spec.ParentTaskName {
			return fmt.Errorf("%w: cannot split active review task %q directly",
				ErrWitnessIndependenceViolation, spec.ParentTaskName)
		}
	}
	existing := snapshotTaskSet(snap)
	if existing[spec.JoinTaskName] {
		return fmt.Errorf("%w: join task %q collides with existing snapshot task", ErrInvalidProposal, spec.JoinTaskName)
	}
	for _, child := range spec.Children {
		if existing[child.ChildTaskName] {
			return fmt.Errorf("%w: split child %q collides with existing snapshot task", ErrInvalidProposal, child.ChildTaskName)
		}
	}
	if snap.Quota.BudgetRemainingPct == 0 {
		return fmt.Errorf("%w: snapshot reports 0%% budget remaining for split of %q", ErrBudgetExceeded, spec.ParentTaskName)
	}

	if v != nil && v.cfg.GraphProvider != nil {
		if gs, ok := v.cfg.GraphProvider(snap.SwarmID); ok && gs != nil {
			state := gs.Clone()
			if state.PlanHead != snap.PlanHead {
				return fmt.Errorf("%w: graph state head %q != snapshot head %q",
					ErrConflictingWriter, state.PlanHead, snap.PlanHead)
			}
			parent, exists := state.Tasks[spec.ParentTaskName]
			if !exists || parent == nil {
				return fmt.Errorf("%w: parent task %q not found in graph state", ErrInvalidProposal, spec.ParentTaskName)
			}
			if err := validateTaskEditable(parent, "split parent"); err != nil {
				return err
			}
			if snapGen, ok := snap.TaskGenerations[parent.Name]; ok && parent.Generation > 0 && snapGen != parent.Generation {
				return fmt.Errorf("%w: parent %q snapshot gen %d != live gen %d",
					ErrStaleGeneration, parent.Name, snapGen, parent.Generation)
			}
			for _, child := range spec.Children {
				if _, dup := state.Tasks[child.ChildTaskName]; dup {
					return fmt.Errorf("%w: split child %q already exists in graph state", ErrInvalidProposal, child.ChildTaskName)
				}
				if err := validateWritePathsWithinParent(child.ChildTaskName, child.WritePaths, parent.ReadOnly, parent.OwnedPaths, state.SwarmPathEnvelope); err != nil {
					return err
				}
			}
			if _, dup := state.Tasks[spec.JoinTaskName]; dup {
				return fmt.Errorf("%w: join task %q already exists in graph state", ErrInvalidProposal, spec.JoinTaskName)
			}
			if err := checkTransitiveDownstreamEditable(state, map[string]bool{parent.Name: true}); err != nil {
				return err
			}
		}
	}
	return nil
}

// ValidateMerge implements contract.GraphMutationValidator against a frozen
// Package B DecisionSnapshot (plus optional GraphProvider enrichment).
// It never mutates snap or any backing GraphState.
func (v *Validator) ValidateMerge(snap contract.DecisionSnapshot, spec contract.MergeSpec) error {
	if err := snap.Validate(); err != nil {
		return err
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	seen := make(map[string]bool, len(spec.SourceTaskNames))
	for _, src := range spec.SourceTaskNames {
		if strings.TrimSpace(src) == "" {
			return fmt.Errorf("%w: empty source task name in merge", ErrInvalidProposal)
		}
		if seen[src] {
			return fmt.Errorf("%w: duplicate source task %q in merge", ErrInvalidProposal, src)
		}
		seen[src] = true
		if src == spec.MergedTaskName {
			return fmt.Errorf("%w: merged task %q cannot reuse source task name", ErrInvalidProposal, spec.MergedTaskName)
		}
	}
	for _, al := range snap.Frontier.ActiveLeases {
		if seen[al.TaskName] {
			return fmt.Errorf("%w: merge source %q holds an active lease by %q (gen %d)",
				ErrActiveLeaseMutation, al.TaskName, al.MemberName, al.Generation)
		}
	}
	var reviewCount, nonReviewCount int
	reviewTasks := make(map[string]bool, len(snap.Frontier.EligibleReviews))
	for _, rev := range snap.Frontier.EligibleReviews {
		reviewTasks[rev.TaskName] = true
	}
	for src := range seen {
		if reviewTasks[src] {
			reviewCount++
		} else {
			nonReviewCount++
		}
	}
	if reviewCount > 0 && nonReviewCount > 0 {
		return fmt.Errorf("%w: cannot merge review/verification task with implementation task",
			ErrWitnessIndependenceViolation)
	}
	existing := snapshotTaskSet(snap)
	if existing[spec.MergedTaskName] {
		return fmt.Errorf("%w: merged task %q collides with existing snapshot task", ErrInvalidProposal, spec.MergedTaskName)
	}

	if v != nil && v.cfg.GraphProvider != nil {
		if gs, ok := v.cfg.GraphProvider(snap.SwarmID); ok && gs != nil {
			state := gs.Clone()
			if state.PlanHead != snap.PlanHead {
				return fmt.Errorf("%w: graph state head %q != snapshot head %q",
					ErrConflictingWriter, state.PlanHead, snap.PlanHead)
			}
			var hasVerif, hasImpl bool
			for _, src := range spec.SourceTaskNames {
				t, exists := state.Tasks[src]
				if !exists || t == nil {
					return fmt.Errorf("%w: merge source %q not found in graph state", ErrInvalidProposal, src)
				}
				if err := validateTaskEditable(t, "merge source"); err != nil {
					return err
				}
				if snapGen, ok := snap.TaskGenerations[t.Name]; ok && t.Generation > 0 && snapGen != t.Generation {
					return fmt.Errorf("%w: merge source %q snapshot gen %d != live gen %d",
						ErrStaleGeneration, t.Name, snapGen, t.Generation)
				}
				if t.Kind.IsVerificationLike() {
					hasVerif = true
				} else {
					hasImpl = true
				}
			}
			if hasVerif && hasImpl {
				return fmt.Errorf("%w: cannot merge verification/review tasks with implementation tasks",
					ErrWitnessIndependenceViolation)
			}
			if _, dup := state.Tasks[spec.MergedTaskName]; dup {
				return fmt.Errorf("%w: merged task %q already exists in graph state", ErrInvalidProposal, spec.MergedTaskName)
			}
			srcSet := make(map[string]bool, len(spec.SourceTaskNames))
			for _, src := range spec.SourceTaskNames {
				srcSet[src] = true
			}
			if err := checkTransitiveDownstreamEditable(state, srcSet); err != nil {
				return err
			}
			if err := checkMergeCycleProjected(state, spec.SourceTaskNames, spec.MergedTaskName, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

// EvaluateAuthority delegates the authority-mode check to frozen Package B Fari
// rules (`contract.CheckActionAuthority`) and enforces swarm budget, single-
// revision cap, and approval-attestation binding.
func (v *Validator) EvaluateAuthority(
	state GraphState,
	actor ActorContext,
	kind contract.ActionKind,
	budgetDelta uint64,
	withinScope bool,
	activeLeaseRewrite bool,
	proposalDigest string,
) (AuthorityDecision, error) {
	mem := state.Members[actor.MemberName]
	preIn := revw5.AuthorityPreIn{
		ActorNameEmpty:     strings.TrimSpace(actor.MemberName) == "",
		ActorRoleValid:     actor.Role.Valid(),
		HasMember:          mem != nil,
		ActorIsCoord:       actor.Role == contract.RoleCoordinator,
		ActiveLeaseRewrite: activeLeaseRewrite,
		HasApproval:        actor.Approval != nil,
		BudgetTotal:        state.Budget.TotalUnits,
		BudgetSpent:        state.Budget.SpentUnits,
		BudgetReserved:     state.Budget.ReservedUnits,
		BudgetMaxSingle:    state.Budget.MaxSingleRevisionUnits,
		BudgetDelta:        budgetDelta,
	}
	if mem != nil {
		preIn.MemberRoleMatches = mem.Role == actor.Role
		preIn.MemberIsAttenuatedOrPlanner = mem.IsAttenuatedOrPlanner()
	}
	approvedBy := ""
	if actor.Approval != nil {
		preIn.ApprovalIdEmpty = strings.TrimSpace(actor.Approval.ApprovalID) == ""
		preIn.ApprovalByEmpty = strings.TrimSpace(actor.Approval.ApprovedBy) == ""
		preIn.ApprovalDigestMatches = actor.Approval.ProposalDigest == proposalDigest
		preIn.ApprovalTimeZero = actor.Approval.ApprovedAt.IsZero()
		approvedBy = actor.Approval.ApprovedBy
	}
	preOut, err := revw5.TryEvaluateAuthorityPre(preIn)
	if err != nil {
		return AuthorityDecision{}, fmt.Errorf("%w: authority check failed: %v", contract.ErrAuthorityDenied, err)
	}
	switch preOut.Code {
	case 1:
		return AuthorityDecision{}, fmt.Errorf("%w: invalid actor %q (role %q)", contract.ErrAuthorityDenied, actor.MemberName, actor.Role)
	case 2:
		return AuthorityDecision{}, fmt.Errorf("%w: actor %q claims role %q but enrolled role is %q",
			contract.ErrAuthorityDenied, actor.MemberName, actor.Role, mem.Role)
	case 3:
		return AuthorityDecision{}, fmt.Errorf("%w: attenuated or planner sub-role %q cannot self-authorize graph mutation",
			contract.ErrAuthorityDenied, mem.SubRole)
	case 4:
		return AuthorityDecision{}, fmt.Errorf("%w: active lease cannot be rewritten in place", ErrActiveLeaseMutation)
	case 5:
		return AuthorityDecision{}, fmt.Errorf("%w: approval attestation missing approval_id or approved_by", contract.ErrAuthorityDenied)
	case 6:
		return AuthorityDecision{}, fmt.Errorf("%w: approval digest %q does not match proposal digest %q",
			contract.ErrAuthorityDenied, actor.Approval.ProposalDigest, proposalDigest)
	case 7:
		return AuthorityDecision{}, fmt.Errorf("%w: approval attestation missing approved_at timestamp", contract.ErrAuthorityDenied)
	case 8:
		return AuthorityDecision{}, fmt.Errorf("%w: revision delta %d exceeds remaining budget %d",
			ErrBudgetExceeded, budgetDelta, preOut.Remaining)
	}

	mode, err := contract.CheckActionAuthority(kind, actor.Role, preOut.WithinBudget, withinScope, false)
	if err != nil {
		return AuthorityDecision{}, err
	}

	rawMode := string(mode)
	var finalMode contract.AuthorityMode
	var reason contract.ReasonCode
	if len(rawMode) <= 32 && utf8.ValidString(rawMode) {
		postOut, err := revw5.TryEvaluateAuthorityPost(rawMode, preOut.Approved, actor.Role == contract.RoleCoordinator, preOut.WithinBudget)
		if err != nil {
			return AuthorityDecision{}, fmt.Errorf("%w: authority post-check failed: %v", contract.ErrAuthorityDenied, err)
		}
		finalMode = contract.AuthorityMode(postOut.FinalMode)
		reason = contract.ReasonCode(postOut.Reason)
	} else {
		finalMode = mode
		if finalMode == contract.AuthorityProposalOnly && preOut.Approved && actor.Role == contract.RoleCoordinator {
			finalMode = contract.AuthorityAutoApply
		}
		reason = contract.ReasonOK
		if finalMode == contract.AuthorityProposalOnly {
			if !preOut.WithinBudget {
				reason = contract.ReasonBudgetExhausted
			} else {
				reason = contract.ReasonAuthorityExceeded
			}
		}
	}
	return AuthorityDecision{
		Mode:           finalMode,
		WithinBudget:   preOut.WithinBudget,
		WithinScope:    withinScope,
		ApprovedBy:     approvedBy,
		ProposalDigest: proposalDigest,
		Reason:         reason,
	}, nil
}

// ValidateSplitJoinProposal performs complete, strictly read-only validation of
// a SplitJoinProposal against GraphState without mutating state.
func (v *Validator) ValidateSplitJoinProposal(state GraphState, p SplitJoinProposal) (ValidationReport, error) {
	snap := state.Clone()
	if strings.TrimSpace(p.ProposalID) == "" {
		return ValidationReport{}, fmt.Errorf("%w: split proposal requires proposal_id", ErrInvalidProposal)
	}
	if p.SwarmID != "" && snap.SwarmID != "" && p.SwarmID != snap.SwarmID {
		return ValidationReport{}, fmt.Errorf("%w: proposal swarm %q != graph swarm %q", ErrInvalidProposal, p.SwarmID, snap.SwarmID)
	}
	if err := validateEvidenceRefs(p.EvidenceRefs); err != nil {
		return ValidationReport{}, err
	}
	if err := validatePreconditions(snap, p.Preconditions, []string{p.ParentTaskName}); err != nil {
		return ValidationReport{}, err
	}
	if p.RewritesActiveLease {
		return ValidationReport{}, fmt.Errorf("%w: split of %q cannot rewrite active lease in place",
			ErrActiveLeaseMutation, p.ParentTaskName)
	}

	parent, ok := snap.Tasks[p.ParentTaskName]
	if !ok || parent == nil {
		return ValidationReport{}, fmt.Errorf("%w: parent task %q not found", ErrInvalidProposal, p.ParentTaskName)
	}
	if err := validateTaskEditable(parent, "split parent"); err != nil {
		return ValidationReport{}, err
	}
	if parent.Kind.IsVerificationLike() {
		return ValidationReport{}, fmt.Errorf("%w: cannot split verification/review task %q into implementation shards",
			ErrWitnessIndependenceViolation, parent.Name)
	}
	if len(p.Children) < 2 {
		return ValidationReport{}, fmt.Errorf("%w: split requires >= 2 children, got %d", ErrInvalidProposal, len(p.Children))
	}
	if strings.TrimSpace(p.Join.Name) == "" || strings.TrimSpace(p.Join.Owner) == "" {
		return ValidationReport{}, fmt.Errorf("%w: split requires join name and join owner", ErrInvalidProposal)
	}
	if p.Join.Name == parent.Name {
		return ValidationReport{}, fmt.Errorf("%w: join task name cannot equal parent %q", ErrGraphCycle, parent.Name)
	}
	if _, exists := snap.Tasks[p.Join.Name]; exists {
		return ValidationReport{}, fmt.Errorf("%w: join task %q already exists in graph", ErrInvalidProposal, p.Join.Name)
	}

	// Verify join preserves witness/verification policy before delegating to
	// contract.SplitSpec.Validate so callers receive specific ErrReviewPolicyWeakened.
	if err := verificationPolicyPreserved(parent.Verification, p.Join.Verification); err != nil {
		return ValidationReport{}, fmt.Errorf("join %q: %w", p.Join.Name, err)
	}

	// Enforce frozen contract.SplitSpec invariants.
	cSpec := p.ToContractSplitSpec(parent)
	if err := cSpec.Validate(); err != nil {
		return ValidationReport{}, err
	}

	// Validate children: unique names, pinned inputs, isolated slots, disjoint
	// scoped write paths, preserved read-only flag, speculation safety, and witness rules.
	childNames := make(map[string]bool, len(p.Children))
	childSlots := make(map[string]string, len(p.Children))
	usedSlots := make(map[string]bool, len(p.Children))
	seenWritePaths := make(map[string]string)
	var childCriteria []string
	var sumChildCost uint64
	var maxChildCost uint64

	for i, c := range p.Children {
		if strings.TrimSpace(c.Name) == "" || !isValidNexumSlotName(c.Name) {
			return ValidationReport{}, fmt.Errorf("%w: child[%d] invalid name %q", ErrInvalidProposal, i, c.Name)
		}
		if c.Name == parent.Name || c.Name == p.Join.Name {
			return ValidationReport{}, fmt.Errorf("%w: child %q collides with parent or join", ErrGraphCycle, c.Name)
		}
		if childNames[c.Name] {
			return ValidationReport{}, fmt.Errorf("%w: duplicate child name %q", ErrInvalidProposal, c.Name)
		}
		if _, exists := snap.Tasks[c.Name]; exists {
			return ValidationReport{}, fmt.Errorf("%w: child %q already exists in graph", ErrInvalidProposal, c.Name)
		}
		childNames[c.Name] = true

		if strings.TrimSpace(c.InputPinDigest) == "" {
			return ValidationReport{}, fmt.Errorf("%w: child %q requires pinned input_pin_digest", ErrInvalidProposal, c.Name)
		}
		if !isValidNexumSlotName(c.IsolatedOutputSlot) {
			return ValidationReport{}, fmt.Errorf("%w: child %q has invalid isolated_output_slot %q", ErrInvalidProposal, c.Name, c.IsolatedOutputSlot)
		}
		if usedSlots[c.IsolatedOutputSlot] {
			return ValidationReport{}, fmt.Errorf("%w: duplicate isolated_output_slot %q", ErrInvalidProposal, c.IsolatedOutputSlot)
		}
		usedSlots[c.IsolatedOutputSlot] = true
		childSlots[c.Name] = c.IsolatedOutputSlot

		if len(nonEmptyTrimmed(c.AcceptanceCriteria)) == 0 {
			return ValidationReport{}, fmt.Errorf("%w: child %q requires acceptance criteria", ErrAcceptanceNotPreserved, c.Name)
		}
		childCriteria = append(childCriteria, nonEmptyTrimmed(c.AcceptanceCriteria)...)

		if err := validateWritePathsWithinParent(c.Name, c.OwnedPaths, parent.ReadOnly, parent.OwnedPaths, snap.SwarmPathEnvelope); err != nil {
			return ValidationReport{}, err
		}
		if parent.ReadOnly && !c.ReadOnly {
			return ValidationReport{}, fmt.Errorf("%w: child %q cannot drop parent read_only constraint", ErrScopeWidened, c.Name)
		}
		for _, wp := range c.OwnedPaths {
			norm := normalizePath(wp)
			for prev, owner := range seenWritePaths {
				if pathsOverlap(norm, prev) {
					return ValidationReport{}, fmt.Errorf("%w: child %q write path %q overlaps child %q (%q)",
						contract.ErrIncompatibleActions, c.Name, norm, owner, prev)
				}
			}
			seenWritePaths[norm] = c.Name
		}

		if c.Speculation != nil {
			if err := c.Speculation.Validate(); err != nil {
				return ValidationReport{}, fmt.Errorf("%w: child %q: %v", ErrSpeculationUnsafe, c.Name, err)
			}
		}
		childVerif := parent.Verification
		if c.Verification != nil {
			if err := verificationPolicyPreserved(parent.Verification, *c.Verification); err != nil {
				return ValidationReport{}, fmt.Errorf("child %q: %w", c.Name, err)
			}
			if err := validateWitnessChanges(snap, p.Actor, parent.Verification, *c.Verification, c.Name); err != nil {
				return ValidationReport{}, err
			}
			childVerif = *c.Verification
		}
		if c.AssignedMember != "" {
			if mem := snap.Members[c.AssignedMember]; mem != nil && mem.Role == contract.RoleVerifier {
				return ValidationReport{}, fmt.Errorf("%w: cannot assign independent verifier %q to implement split child %q",
					ErrWitnessIndependenceViolation, mem.Name, c.Name)
			}
		}
		if err := validateWitnessIndependence(snap, c.Name, childVerif, parent.AuthorMember, c.AssignedMember); err != nil {
			return ValidationReport{}, err
		}
		sumChildCost += c.EstimatedCostUnits
		if c.EstimatedCostUnits > maxChildCost {
			maxChildCost = c.EstimatedCostUnits
		}
	}

	if p.Speculation != nil {
		if err := p.Speculation.Validate(); err != nil {
			return ValidationReport{}, fmt.Errorf("%w: %v", ErrSpeculationUnsafe, err)
		}
	}

	// Validate join task: scope, output slots, 1:1 child slot consumption,
	// acceptance & required checks preservation, and verification policy preservation.
	if !isValidNexumSlotName(p.Join.Name) {
		return ValidationReport{}, fmt.Errorf("%w: invalid join task name %q", ErrInvalidProposal, p.Join.Name)
	}
	if parent.ReadOnly && !p.Join.ReadOnly {
		return ValidationReport{}, fmt.Errorf("%w: join %q cannot drop parent read_only constraint", ErrScopeWidened, p.Join.Name)
	}
	if err := validateWritePathsWithinParent(p.Join.Name, p.Join.OwnedPaths, parent.ReadOnly, parent.OwnedPaths, snap.SwarmPathEnvelope); err != nil {
		return ValidationReport{}, err
	}
	if len(p.Join.ConsumedChildSlots) != len(p.Children) {
		return ValidationReport{}, fmt.Errorf("%w: join %q must consume all %d child slots, got %d",
			ErrInvalidProposal, p.Join.Name, len(p.Children), len(p.Join.ConsumedChildSlots))
	}
	for childName, expectedSlot := range childSlots {
		gotSlot, ok := p.Join.ConsumedChildSlots[childName]
		if !ok || gotSlot != expectedSlot {
			return ValidationReport{}, fmt.Errorf("%w: join %q must consume child %q slot %q (got %q)",
				ErrInvalidProposal, p.Join.Name, childName, expectedSlot, gotSlot)
		}
	}

	joinCriteria := nonEmptyTrimmed(p.Join.AcceptanceCriteria)
	if len(joinCriteria) == 0 {
		return ValidationReport{}, fmt.Errorf("%w: join %q requires acceptance criteria", ErrAcceptanceNotPreserved, p.Join.Name)
	}
	combinedCriteria := make([]string, 0, len(joinCriteria)+len(childCriteria))
	combinedCriteria = append(combinedCriteria, joinCriteria...)
	combinedCriteria = append(combinedCriteria, childCriteria...)
	for _, reqCrit := range nonEmptyTrimmed(parent.AcceptanceCriteria) {
		if !slices.Contains(combinedCriteria, reqCrit) {
			return ValidationReport{}, fmt.Errorf("%w: parent acceptance criterion %q missing after split",
				ErrAcceptanceNotPreserved, reqCrit)
		}
	}
	joinChecks := nonEmptyTrimmed(p.Join.RequiredChecks)
	for _, reqCheck := range nonEmptyTrimmed(parent.RequiredChecks) {
		if !slices.Contains(joinChecks, reqCheck) {
			return ValidationReport{}, fmt.Errorf("%w: parent required check %q missing from join %q",
				ErrAcceptanceNotPreserved, reqCheck, p.Join.Name)
		}
	}

	// Verify join preserves witness/verification policy and independence.
	if err := verificationPolicyPreserved(parent.Verification, p.Join.Verification); err != nil {
		return ValidationReport{}, fmt.Errorf("join %q: %w", p.Join.Name, err)
	}
	if err := validateWitnessChanges(snap, p.Actor, parent.Verification, p.Join.Verification, p.Join.Name); err != nil {
		return ValidationReport{}, err
	}
	if mem := snap.Members[p.Join.Owner]; mem != nil && mem.Role == contract.RoleVerifier {
		return ValidationReport{}, fmt.Errorf("%w: cannot assign independent verifier %q as join owner for %q",
			ErrWitnessIndependenceViolation, mem.Name, p.Join.Name)
	}
	if err := validateWitnessIndependence(snap, p.Join.Name, p.Join.Verification, parent.AuthorMember, p.Join.Owner); err != nil {
		return ValidationReport{}, err
	}

	// Verify join outputs satisfy every downstream task's consumed slot from parent.
	joinOuts := joinEffectiveOutputs(p.Join)
	rewired, err := findDownstreamTasksRewired(snap, map[string]bool{parent.Name: true}, joinOuts)
	if err != nil {
		return ValidationReport{}, err
	}

	// Validate extra deps on children and full-graph cycle detection on projected graph.
	if err := checkSplitCyclesProjected(snap, p, rewired); err != nil {
		return ValidationReport{}, err
	}

	// Prevent duplicated budget charges and verify cost-benefit threshold.
	if _, alreadyCharged := snap.Budget.ChargedActionIDs[p.ProposalID]; alreadyCharged {
		return ValidationReport{}, fmt.Errorf("%w: proposal %q already charged in swarm budget", ErrDuplicatedCharge, p.ProposalID)
	}
	bdRes, err := revw5.TryCheckSplitBudgetDelta(parent.EstimatedCostUnits, sumChildCost, p.Join.EstimatedCostUnits, p.CostBenefit.CoordinationOverheadUnits, p.BudgetDeltaUnits)
	if err != nil {
		return ValidationReport{}, fmt.Errorf("%w: split budget delta check failed: %v", ErrDuplicatedCharge, err)
	}
	if bdRes.Overflow {
		totalNewCost := sumChildCost + p.Join.EstimatedCostUnits + p.CostBenefit.CoordinationOverheadUnits
		if parent.EstimatedCostUnits > 0 && p.BudgetDeltaUnits > 0 {
			var maxExpectedDelta uint64
			if totalNewCost > parent.EstimatedCostUnits {
				maxExpectedDelta = totalNewCost - parent.EstimatedCostUnits
			}
			if p.BudgetDeltaUnits > maxExpectedDelta {
				return ValidationReport{}, fmt.Errorf("%w: split budget_delta %d exceeds net overhead %d (appears to double-charge superseded parent cost %d)",
					ErrDuplicatedCharge, p.BudgetDeltaUnits, maxExpectedDelta, parent.EstimatedCostUnits)
			}
		}
	} else if bdRes.Duplicated {
		return ValidationReport{}, fmt.Errorf("%w: split budget_delta %d exceeds net overhead %d (appears to double-charge superseded parent cost %d)",
			ErrDuplicatedCharge, p.BudgetDeltaUnits, bdRes.MaxExpectedDelta, parent.EstimatedCostUnits)
	}
	if v == nil || !v.cfg.DisableCostBenefitCheck {
		if err := validateSplitCostBenefit(parent.EstimatedCostUnits, maxChildCost, p.CostBenefit, v.minSpeedup()); err != nil {
			return ValidationReport{}, err
		}
	}

	digest, err := p.ProposalDigest()
	if err != nil {
		return ValidationReport{}, err
	}
	auth, err := v.EvaluateAuthority(snap, p.Actor, contract.ActionSplitTask, p.BudgetDeltaUnits, true, p.RewritesActiveLease, digest)
	if err != nil {
		return ValidationReport{}, err
	}

	created := make([]string, 0, len(p.Children)+1)
	for _, c := range p.Children {
		created = append(created, c.Name)
	}
	created = append(created, p.Join.Name)
	return ValidationReport{
		ProposalID:          p.ProposalID,
		ProposalDigest:      digest,
		Kind:                "split_join",
		Authority:           auth,
		RewiredDownstream:   rewired,
		SupersededTasks:     []string{parent.Name},
		CreatedTasks:        created,
		NetBudgetDeltaUnits: p.BudgetDeltaUnits,
	}, nil
}

// ValidateMergeProposal performs complete, strictly read-only validation of a
// MergeProposal against GraphState without mutating state.
func (v *Validator) ValidateMergeProposal(state GraphState, p MergeProposal) (ValidationReport, error) {
	snap := state.Clone()
	if strings.TrimSpace(p.ProposalID) == "" {
		return ValidationReport{}, fmt.Errorf("%w: merge proposal requires proposal_id", ErrInvalidProposal)
	}
	if p.SwarmID != "" && snap.SwarmID != "" && p.SwarmID != snap.SwarmID {
		return ValidationReport{}, fmt.Errorf("%w: proposal swarm %q != graph swarm %q", ErrInvalidProposal, p.SwarmID, snap.SwarmID)
	}
	if err := validateEvidenceRefs(p.EvidenceRefs); err != nil {
		return ValidationReport{}, err
	}
	if len(p.SourceTaskNames) < 2 {
		return ValidationReport{}, fmt.Errorf("%w: merge requires >= 2 source tasks", ErrInvalidProposal)
	}
	if err := validatePreconditions(snap, p.Preconditions, p.SourceTaskNames); err != nil {
		return ValidationReport{}, err
	}
	if p.RewritesActiveLease {
		return ValidationReport{}, fmt.Errorf("%w: merge cannot rewrite an active lease in place", ErrActiveLeaseMutation)
	}
	if strings.TrimSpace(p.MergedTask.Name) == "" || !isValidNexumSlotName(p.MergedTask.Name) {
		return ValidationReport{}, fmt.Errorf("%w: invalid merged task name %q", ErrInvalidProposal, p.MergedTask.Name)
	}
	if _, exists := snap.Tasks[p.MergedTask.Name]; exists {
		return ValidationReport{}, fmt.Errorf("%w: merged task %q already exists in graph", ErrInvalidProposal, p.MergedTask.Name)
	}

	sourceSet := make(map[string]bool, len(p.SourceTaskNames))
	sources := make([]*TaskNode, 0, len(p.SourceTaskNames))
	allReadOnly := true
	var unionOwnedPaths []string
	hasSourceOwnedPaths := false
	var hasVerif, hasImpl bool
	var sumSourceCost uint64

	for _, name := range p.SourceTaskNames {
		if sourceSet[name] {
			return ValidationReport{}, fmt.Errorf("%w: duplicate source task %q", ErrInvalidProposal, name)
		}
		t, ok := snap.Tasks[name]
		if !ok || t == nil {
			return ValidationReport{}, fmt.Errorf("%w: merge source %q not found", ErrInvalidProposal, name)
		}
		if err := validateTaskEditable(t, "merge source"); err != nil {
			return ValidationReport{}, err
		}
		sourceSet[name] = true
		sources = append(sources, t)
		if !t.ReadOnly {
			allReadOnly = false
		}
		if len(t.OwnedPaths) > 0 {
			hasSourceOwnedPaths = true
			unionOwnedPaths = append(unionOwnedPaths, t.OwnedPaths...)
		}
		if t.Kind.IsVerificationLike() {
			hasVerif = true
		} else {
			hasImpl = true
		}
		sumSourceCost += t.EstimatedCostUnits
	}

	// Never mix verification/review tasks with implementation tasks or convert a reviewer.
	if hasVerif && hasImpl {
		return ValidationReport{}, fmt.Errorf("%w: cannot merge verification/review tasks with implementation tasks",
			ErrWitnessIndependenceViolation)
	}
	if hasVerif && !p.MergedTask.Kind.IsVerificationLike() {
		return ValidationReport{}, fmt.Errorf("%w: merged verification task %q cannot become %q",
			ErrWitnessIndependenceViolation, p.MergedTask.Name, p.MergedTask.Kind)
	}
	if p.MergedTask.AssignedMember != "" {
		if mem := snap.Members[p.MergedTask.AssignedMember]; mem != nil &&
			mem.Role == contract.RoleVerifier && !p.MergedTask.Kind.IsVerificationLike() {
			return ValidationReport{}, fmt.Errorf("%w: cannot assign independent verifier %q to implement merged task %q",
				ErrWitnessIndependenceViolation, mem.Name, p.MergedTask.Name)
		}
	}

	cSpec := p.ToContractMergeSpec(&snap)
	if err := cSpec.Validate(); err != nil {
		return ValidationReport{}, err
	}

	// Scope & read-only preservation.
	if allReadOnly && !p.MergedTask.ReadOnly {
		return ValidationReport{}, fmt.Errorf("%w: merged task %q cannot drop read_only preserved by all sources",
			ErrScopeWidened, p.MergedTask.Name)
	}
	allowedScopePaths := unionOwnedPaths
	if !hasSourceOwnedPaths {
		allowedScopePaths = nil
	}
	if err := validateWritePathsWithinParent(p.MergedTask.Name, p.MergedTask.OwnedPaths, allReadOnly, allowedScopePaths, snap.SwarmPathEnvelope); err != nil {
		return ValidationReport{}, err
	}

	// Acceptance criteria, required checks, and provenance preservation.
	mergedChecks := nonEmptyTrimmed(p.MergedTask.RequiredChecks)
	mergedCriteria := nonEmptyTrimmed(p.MergedTask.AcceptanceCriteria)
	if len(mergedCriteria) == 0 {
		return ValidationReport{}, fmt.Errorf("%w: merged task %q requires acceptance criteria", ErrAcceptanceNotPreserved, p.MergedTask.Name)
	}
	for _, src := range sources {
		for _, chk := range nonEmptyTrimmed(src.RequiredChecks) {
			if !slices.Contains(mergedChecks, chk) {
				return ValidationReport{}, fmt.Errorf("%w: source %q required check %q dropped in merge %q",
					ErrAcceptanceNotPreserved, src.Name, chk, p.MergedTask.Name)
			}
		}
		for _, ac := range nonEmptyTrimmed(src.AcceptanceCriteria) {
			if !slices.Contains(mergedCriteria, ac) {
				return ValidationReport{}, fmt.Errorf("%w: source %q acceptance criterion %q dropped in merge %q",
					ErrAcceptanceNotPreserved, src.Name, ac, p.MergedTask.Name)
			}
		}
		if len(p.MergedTask.ProvenanceLinks) > 0 {
			for _, pl := range src.ProvenanceLinks {
				if !slices.Contains(p.MergedTask.ProvenanceLinks, pl) {
					return ValidationReport{}, fmt.Errorf("%w: source %q provenance link %q missing from merge %q",
						ErrAcceptanceNotPreserved, src.Name, pl, p.MergedTask.Name)
				}
			}
		}
	}

	// Real dependency preservation (dropping any real external dependency requires
	// explicit evidence + authorized revision).
	dropByTask := make(map[string]DependencyDropEvidence, len(p.DroppedDependencies))
	for i, dd := range p.DroppedDependencies {
		if strings.TrimSpace(dd.DroppedTaskName) == "" || strings.TrimSpace(dd.Reason) == "" || strings.TrimSpace(dd.AuthorizedRevisionID) == "" {
			return ValidationReport{}, fmt.Errorf("%w: dropped_dependencies[%d] requires dropped_task_name, reason, and authorized_revision_id",
				ErrDependencyDroppedWithoutEvidence, i)
		}
		if err := dd.EvidenceRef.Validate(); err != nil {
			return ValidationReport{}, fmt.Errorf("%w: dropped_dependencies[%d] invalid evidence_ref: %v",
				ErrDependencyDroppedWithoutEvidence, i, err)
		}
		if p.Actor.Role != contract.RoleCoordinator {
			return ValidationReport{}, fmt.Errorf("%w: only coordinator may authorize dropping dependency %q",
				contract.ErrAuthorityDenied, dd.DroppedTaskName)
		}
		dropByTask[dd.DroppedTaskName] = dd
	}
	mergedDepTasks := make(map[string]bool, len(p.MergedTask.Deps))
	for _, d := range p.MergedTask.Deps {
		if strings.TrimSpace(d.TaskName) == "" {
			return ValidationReport{}, fmt.Errorf("%w: merged task %q has empty dependency name", ErrInvalidProposal, p.MergedTask.Name)
		}
		if sourceSet[d.TaskName] {
			return ValidationReport{}, fmt.Errorf("%w: merged task %q cannot depend on superseded source %q", ErrGraphCycle, p.MergedTask.Name, d.TaskName)
		}
		if _, ok := snap.Tasks[d.TaskName]; !ok {
			return ValidationReport{}, fmt.Errorf("%w: merged task %q depends on unknown task %q", ErrInvalidProposal, p.MergedTask.Name, d.TaskName)
		}
		mergedDepTasks[d.TaskName] = true
	}
	for _, src := range sources {
		for _, dep := range src.Deps {
			if sourceSet[dep.TaskName] {
				// Internal edge between merged sources collapses naturally.
				continue
			}
			if !mergedDepTasks[dep.TaskName] {
				if _, justified := dropByTask[dep.TaskName]; !justified {
					return ValidationReport{}, fmt.Errorf("%w: real dependency %q from source %q dropped without explicit evidence and authorized revision",
						ErrDependencyDroppedWithoutEvidence, dep.TaskName, src.Name)
				}
			}
		}
		for _, gd := range src.GateDeps {
			found := false
			for _, mgd := range p.MergedTask.GateDeps {
				if mgd.GateID == gd.GateID && mgd.RequiredPhase == gd.RequiredPhase && mgd.OptionID == gd.OptionID {
					found = true
					break
				}
			}
			if !found {
				return ValidationReport{}, fmt.Errorf("%w: source %q gate dependency %q dropped in merge %q",
					ErrDependencyDroppedWithoutEvidence, src.Name, gd.GateID, p.MergedTask.Name)
			}
		}
	}

	// Verification policy preservation across ALL sources (must meet strictest policy).
	strongest := strongestVerificationPolicy(sources)
	if err := verificationPolicyPreserved(strongest, p.MergedTask.Verification); err != nil {
		return ValidationReport{}, fmt.Errorf("merged task %q: %w", p.MergedTask.Name, err)
	}
	if err := validateWitnessChanges(snap, p.Actor, strongest, p.MergedTask.Verification, p.MergedTask.Name); err != nil {
		return ValidationReport{}, err
	}
	for _, src := range sources {
		if err := validateWitnessIndependence(snap, p.MergedTask.Name, p.MergedTask.Verification, src.AuthorMember, p.MergedTask.AssignedMember); err != nil {
			return ValidationReport{}, err
		}
	}

	// Check downstream rewires & slot compatibility + full-graph cycle detection.
	mergedOuts := p.MergedTask.Outputs
	if len(mergedOuts) == 0 {
		mergedOuts = []string{"output"}
	}
	rewired, err := findDownstreamTasksRewired(snap, sourceSet, mergedOuts)
	if err != nil {
		return ValidationReport{}, err
	}
	if err := checkMergeCycleProjected(snap, p.SourceTaskNames, p.MergedTask.Name, p.MergedTask.Deps); err != nil {
		return ValidationReport{}, err
	}

	// Duplicated charge check.
	if _, alreadyCharged := snap.Budget.ChargedActionIDs[p.ProposalID]; alreadyCharged {
		return ValidationReport{}, fmt.Errorf("%w: proposal %q already charged in swarm budget", ErrDuplicatedCharge, p.ProposalID)
	}
	mbRes, err := revw5.TryCheckMergeBudgetDelta(sumSourceCost, p.MergedTask.EstimatedCostUnits, p.BudgetDeltaUnits)
	if err != nil {
		return ValidationReport{}, fmt.Errorf("%w: merge budget delta check failed: %v", ErrDuplicatedCharge, err)
	}
	if mbRes.Duplicated {
		return ValidationReport{}, fmt.Errorf("%w: merge budget_delta %d exceeds net delta %d (double-charges superseded source cost %d)",
			ErrDuplicatedCharge, p.BudgetDeltaUnits, mbRes.MaxExpectedDelta, sumSourceCost)
	}

	digest, err := p.ProposalDigest()
	if err != nil {
		return ValidationReport{}, err
	}
	auth, err := v.EvaluateAuthority(snap, p.Actor, contract.ActionMergeTasks, p.BudgetDeltaUnits, true, p.RewritesActiveLease, digest)
	if err != nil {
		return ValidationReport{}, err
	}

	return ValidationReport{
		ProposalID:          p.ProposalID,
		ProposalDigest:      digest,
		Kind:                "merge",
		Authority:           auth,
		RewiredDownstream:   rewired,
		SupersededTasks:     slices.Clone(p.SourceTaskNames),
		CreatedTasks:        []string{p.MergedTask.Name},
		NetBudgetDeltaUnits: p.BudgetDeltaUnits,
	}, nil
}
