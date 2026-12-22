package lineage

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nexum/v3/nex"
)

// DetectNestedParent inspects explicit parent hints and active memberships to
// determine whether swarm initialization should sprout a nested child swarm.
func DetectNestedParent(explicitParent, parentTaskName string, activeMems []model.ConvMembership) (parentSwarmID string, isNested bool, err error) {
	if p := strings.TrimSpace(explicitParent); p != "" {
		return p, true, nil
	}
	if strings.TrimSpace(parentTaskName) != "" {
		var workerSwarms []string
		for _, cm := range activeMems {
			if cm.Role == model.RoleWorker {
				workerSwarms = append(workerSwarms, cm.SwarmID)
			}
		}
		if len(workerSwarms) == 1 {
			return workerSwarms[0], true, nil
		}
		if len(workerSwarms) > 1 {
			return "", true, fmt.Errorf("ambiguous parent_swarm_id across %v; specify parent_swarm_id alongside parent_task_name=%q", workerSwarms, parentTaskName)
		}
		return "", true, fmt.Errorf("parent_task_name=%q specified, but caller is not an active worker in any parent swarm", parentTaskName)
	}
	// If caller is already root/active @coordinator without parent fields, keep idempotent root init.
	for _, cm := range activeMems {
		if cm.Role == model.RoleCoordinator {
			return "", false, nil
		}
	}
	// If caller is already an active RoleWorker in an active swarm, treat as nested child creation.
	var workerSwarms []string
	for _, cm := range activeMems {
		if cm.Role == model.RoleWorker {
			workerSwarms = append(workerSwarms, cm.SwarmID)
		}
	}
	if len(workerSwarms) == 1 {
		return workerSwarms[0], true, nil
	}
	if len(workerSwarms) > 1 {
		return "", true, fmt.Errorf("caller is an active worker in multiple swarms %v; specify parent_swarm_id", workerSwarms)
	}
	return "", false, nil
}

// ResolveChildPolicy monotonically narrows a child's RecursionPolicy against
// its parent's effective policy and optional request TTL overrides.
func ResolveChildPolicy(parentPolicy model.RecursionPolicy, reqPolicy *model.RecursionPolicy, idleTTLSeconds, ttlSeconds int) model.RecursionPolicy {
	req := parentPolicy
	if reqPolicy != nil {
		req = *reqPolicy
	}
	if idleTTLSeconds > 0 {
		req.IdleTTLSeconds = idleTTLSeconds
	}
	if ttlSeconds > 0 {
		req.TTLSeconds = ttlSeconds
	}
	return NarrowRecursionPolicy(parentPolicy, req)
}

// ValidateChildDepth checks that sprouting a child from parentDepth stays within
// both the parent's policy MaxDepth and HardMaxRecursionDepth.
func ValidateChildDepth(parentDepth int, parentPolicy model.RecursionPolicy) (int, error) {
	childDepth := parentDepth + 1
	if parentDepth >= parentPolicy.MaxDepth || childDepth > HardMaxRecursionDepth {
		return 0, fmt.Errorf("recursion max_depth=%d reached (parent depth=%d cannot sprout depth=%d)", parentPolicy.MaxDepth, parentDepth, childDepth)
	}
	return childDepth, nil
}

// ComputeDepthDecayedMaxRank calculates the automatic depth-decayed cost tier
// ceiling for a nested child swarm when no explicit max cost tier rank was set.
func ComputeDepthDecayedMaxRank(parentDepth, childDepth, parentRank, parentMaxRank int, parentTaskReadOnly, parentTaskTrivialOrEmpty, reqReadOnly bool) int {
	if parentRank <= 0 {
		if parentDepth == 0 {
			parentRank = 4
		} else {
			parentRank = 3
		}
	}
	if parentMaxRank > 0 && parentRank > parentMaxRank {
		parentRank = parentMaxRank
	}
	decayedRank := 2
	if childDepth <= 2 {
		decayedRank = max(2, parentRank-1)
	}
	if reqReadOnly || (parentTaskReadOnly && parentTaskTrivialOrEmpty) || parentRank <= 1 {
		decayedRank = 1
	}
	if parentMaxRank > 0 && decayedRank > parentMaxRank {
		decayedRank = parentMaxRank
	}
	return decayedRank
}

// ValidateParentBranchLimit checks per-node child count and single-branch
// exclusivity against the parent's recursion policy.
func ValidateParentBranchLimit(parentSwarmID string, parentPolicy model.RecursionPolicy, parentTask *model.TaskRecord, activeChildCount int, isChildActive func(string) bool) error {
	if activeChildCount >= parentPolicy.MaxChildrenPerNode {
		return fmt.Errorf("max_children_per_node=%d reached on parent swarm %s", parentPolicy.MaxChildrenPerNode, parentSwarmID)
	}
	if !parentPolicy.AllowParallelBranch && parentTask != nil && isChildActive != nil {
		for _, existingChild := range parentTask.ChildSwarmIDs {
			if isChildActive(existingChild) {
				return fmt.Errorf("parent task %q already has active child swarm %s (enable allow_parallel_branches to run concurrent branches)", parentTask.Name, existingChild)
			}
		}
	}
	return nil
}

// ValidateParallelBranchUncontested rechecks single-branch exclusivity on the
// parent task right before committing a new child attachment.
func ValidateParallelBranchUncontested(parentTask *model.TaskRecord, allowParallelBranch bool, isChildActive func(string) bool) error {
	if allowParallelBranch || parentTask == nil || isChildActive == nil {
		return nil
	}
	for _, existingChild := range parentTask.ChildSwarmIDs {
		if isChildActive(existingChild) {
			return fmt.Errorf("parent task %q already sprouted concurrent child swarm %s", parentTask.Name, existingChild)
		}
	}
	return nil
}

// ResolveChildPathEnvelope narrows a requested child PathEnvelope against
// parentOwnedPaths intersected with parentEnvelope.
func ResolveChildPathEnvelope(reqEnvelope, parentOwnedPaths, parentEnvelope []string) ([]string, error) {
	baseEnvelope, envErr := DeriveParentBaseEnvelope(parentOwnedPaths, parentEnvelope)
	if envErr != nil {
		return nil, fmt.Errorf("parent path_envelope invalid: %w", envErr)
	}
	if len(reqEnvelope) > 0 {
		childEnvelope, err := workspace.ValidatePathEnvelope(reqEnvelope, baseEnvelope)
		if err != nil {
			return nil, fmt.Errorf("child path_envelope invalid: %w", err)
		}
		return childEnvelope, nil
	}
	if len(baseEnvelope) > 0 {
		childEnvelope, err := workspace.ValidatePathEnvelope(baseEnvelope, parentEnvelope)
		if err != nil {
			return nil, fmt.Errorf("parent path_envelope invalid: %w", err)
		}
		return childEnvelope, nil
	}
	return nil, nil
}

// DelegationGrantDraftInput holds detached fields used to construct an unsigned
// parent -> child DelegationGrant prior to Ed25519 signing.
type DelegationGrantDraftInput struct {
	RootSwarmID      string
	ParentSwarmID    string
	ParentGoalID     string
	ParentTaskID     string
	ParentGeneration uint64
	DelegatePubID    string
	ChildSwarmID     string
	Depth            int
	PathEnvelope     []string
	Policy           model.RecursionPolicy
	Budget           model.TreeBudget
	Now              time.Time
}

// BuildDelegationGrantDraft returns an unsigned v1 DelegationGrant with a
// detached PathEnvelope copy.
func BuildDelegationGrantDraft(in DelegationGrantDraftInput) model.DelegationGrant {
	return model.DelegationGrant{
		Version:          1,
		RootSwarmID:      in.RootSwarmID,
		ParentSwarmID:    in.ParentSwarmID,
		ParentGoalID:     in.ParentGoalID,
		ParentTaskID:     in.ParentTaskID,
		ParentGeneration: in.ParentGeneration,
		DelegatePubID:    in.DelegatePubID,
		ChildSwarmID:     in.ChildSwarmID,
		Depth:            in.Depth,
		PathEnvelope:     slices.Clone(in.PathEnvelope),
		Policy:           in.Policy,
		Budget:           in.Budget,
		IssuedAtUTC:      in.Now.UTC().Format(time.RFC3339Nano),
		ExpiresAtUTC:     in.Budget.DeadlineAtUTC,
	}
}

// ValidateRollupParentBinding verifies that a terminal child swarm snapshot has
// intact lineage and DelegationGrant binding matching the expected parent task.
func ValidateRollupParentBinding(snap *model.SwarmSnapshot, childSwarmID, parentSwarmID, parentTaskName, parentTaskID string, parentGen uint64) error {
	if snap == nil {
		return fmt.Errorf("child swarm %s snapshot is nil", childSwarmID)
	}
	if snap.Status == model.SwarmStatusActive {
		return fmt.Errorf("child swarm %s is still active; finish or prune it before building rollup", childSwarmID)
	}
	if snap.Lineage == nil || strings.TrimSpace(snap.Lineage.ParentSwarmID) == "" || strings.TrimSpace(snap.Lineage.ParentTaskID) == "" {
		return fmt.Errorf("swarm %s has no valid child lineage (cannot build ChildSwarmProofRollup)", childSwarmID)
	}
	if snap.Lineage.DelegationGrant != nil {
		if snap.Lineage.DelegationGrant.ParentSwarmID != snap.Lineage.ParentSwarmID ||
			snap.Lineage.DelegationGrant.ParentTaskID != snap.Lineage.ParentTaskID ||
			snap.Lineage.DelegationGrant.ChildSwarmID != snap.SwarmID {
			return fmt.Errorf("child swarm %s lineage inconsistent with DelegationGrant", childSwarmID)
		}
	}
	if parentSwarmID != "" && snap.Lineage.ParentSwarmID != parentSwarmID {
		return fmt.Errorf("child swarm %s belongs to parent swarm %q, not %q", childSwarmID, snap.Lineage.ParentSwarmID, parentSwarmID)
	}
	if parentTaskID != "" && snap.Lineage.ParentTaskID != parentTaskID {
		return fmt.Errorf("child swarm %s belongs to parent task %q, not %q", childSwarmID, snap.Lineage.ParentTaskID, parentTaskID)
	}
	if parentTaskName != "" && snap.Lineage.ParentTaskName != "" && snap.Lineage.ParentTaskName != model.SanitizeName(parentTaskName) {
		return fmt.Errorf("child swarm %s belongs to parent task name %q, not %q", childSwarmID, snap.Lineage.ParentTaskName, parentTaskName)
	}
	if parentGen > 0 && snap.Lineage.ParentGeneration > parentGen {
		return fmt.Errorf("child swarm %s parent_generation %d exceeds caller task generation %d", childSwarmID, snap.Lineage.ParentGeneration, parentGen)
	}
	return nil
}

// VerifyDelegationBinding verifies a child DelegationGrant and its ancestor
// GrantChain against the parent handoff authority/worker and child GoalPlan.
func VerifyDelegationBinding(grant *model.DelegationGrant, grantChain []model.DelegationGrant, rootPub *nex.Public, parentAuthorityID, parentWorkerID string, plan *nex.GoalPlan) error {
	if grant == nil {
		return errors.New("missing DelegationGrant on child swarm")
	}
	grantHash := DelegationGrantHash(*grant)
	if err := VerifyGrantChain(grantChain, grant, rootPub, time.Time{}); err != nil {
		return err
	}
	if parentAuthorityID != "" && grant.ParentAuthority != parentAuthorityID {
		return fmt.Errorf("grant parent_authority %s != parent TaskSpec.Authority %s", grant.ParentAuthority, parentAuthorityID)
	}
	if parentWorkerID != "" && grant.DelegatePubID != parentWorkerID {
		return fmt.Errorf("grant delegate_pub_id %s != parent Claim.WorkerID %s", grant.DelegatePubID, parentWorkerID)
	}
	if plan != nil {
		if plan.Spec.ConstraintsHash != grantHash {
			return fmt.Errorf("child GoalSpec.ConstraintsHash %s != DelegationGrantHash %s", plan.Spec.ConstraintsHash, grantHash)
		}
		if len(plan.Spec.Planners) != 1 || plan.Spec.Planners[0].ID() != grant.DelegatePubID {
			return fmt.Errorf("child GoalSpec.Planners must contain sole planner %s", grant.DelegatePubID)
		}
	}
	return nil
}

// RestartGrantCheck describes the expected parent-side identity for adopting a
// child swarm's original DelegationGrant across daemon restart.
type RestartGrantCheck struct {
	RootSwarmID        string
	ParentSwarmID      string
	ParentGoalID       string
	ChildSwarmID       string
	ParentTaskID       string
	FenceOwner         string
	ExpectedGeneration uint64
	ParentCoordPub     *nex.Public
	CreatedAt          time.Time
}

// VerifyRestartChildGrant checks that a persisted child snapshot carries the
// exact signed DelegationGrant expected by the parent journal record.
func VerifyRestartChildGrant(child *model.SwarmSnapshot, check RestartGrantCheck) error {
	if child == nil || child.Lineage == nil || child.Lineage.DelegationGrant == nil {
		return errors.New("child snapshot missing lineage delegation grant")
	}
	if child.NexumGoalID == "" {
		return errors.New("child snapshot missing nexum goal id")
	}
	if check.ParentCoordPub == nil {
		return errors.New("missing expected parent coordinator public key")
	}
	grant := child.Lineage.DelegationGrant
	if grant.RootSwarmID != check.RootSwarmID ||
		grant.ParentGoalID != check.ParentGoalID ||
		grant.ParentSwarmID != check.ParentSwarmID ||
		grant.ChildSwarmID != check.ChildSwarmID ||
		grant.ParentTaskID != check.ParentTaskID ||
		grant.ParentGeneration != check.ExpectedGeneration ||
		grant.DelegatePubID != check.FenceOwner {
		return fmt.Errorf("child %q delegation grant does not match expected restart binding", check.ChildSwarmID)
	}
	if child.Lineage.DelegationGrantHash != DelegationGrantHash(*grant) {
		return fmt.Errorf("child %q delegation grant hash mismatch", check.ChildSwarmID)
	}
	return VerifyDelegationGrant(grant, check.ParentCoordPub, check.CreatedAt)
}

// AreConversationsForkTainted reports whether convA and convB share any
// transitive fork ancestry link across members.
func AreConversationsForkTainted(members map[string]*model.MemberRecord, convA, convB string) bool {
	a := strings.TrimSpace(convA)
	b := strings.TrimSpace(convB)
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	if len(members) == 0 {
		return false
	}
	var adj map[string][]string
	link := func(x, y string) {
		if x == "" || y == "" || x == y {
			return
		}
		if adj == nil {
			adj = make(map[string][]string, 16)
		}
		adj[x] = append(adj[x], y)
		adj[y] = append(adj[y], x)
	}
	for _, mem := range members {
		if mem == nil || (mem.ForkSourceConvID == "" && mem.ForkRootConvID == "") {
			continue
		}
		c := strings.TrimSpace(mem.ConversationID)
		src := strings.TrimSpace(mem.ForkSourceConvID)
		root := strings.TrimSpace(mem.ForkRootConvID)
		if c != "" {
			link(c, src)
			link(c, root)
		}
		link(src, root)
	}
	if len(adj[a]) == 0 {
		return false
	}
	visited := map[string]bool{a: true}
	queue := []string{a}
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		for _, nxt := range adj[cur] {
			if nxt == b {
				return true
			}
			if !visited[nxt] {
				visited[nxt] = true
				queue = append(queue, nxt)
			}
		}
	}
	return false
}

// IsBlockedAncestorWitness reports whether convID or pubID appears in
// lin.AncestorWitnessIDs (forbidding ancestor witnesses from taking worker or
// coordinator roles in descendant swarms).
func IsBlockedAncestorWitness(lin *model.SwarmLineage, convID, pubID string) bool {
	if lin == nil || len(lin.AncestorWitnessIDs) == 0 {
		return false
	}
	if convID != "" && slices.Contains(lin.AncestorWitnessIDs, convID) {
		return true
	}
	if pubID != "" && slices.Contains(lin.AncestorWitnessIDs, pubID) {
		return true
	}
	return false
}

// IsLineageWitnessDisjoint checks that a candidate witness is disjoint from
// nested child coordinator, ancestor coordinator conversations, grant chain
// delegates, and parent SubLease ancestor workers.
func IsLineageWitnessDisjoint(depth int, coordConvID, coordPubID string, lin *model.SwarmLineage, witnessName, witnessPubID, witnessConvID string) bool {
	if depth <= 0 {
		return true
	}
	if witnessName == model.RoleCoordinator {
		return false
	}
	if witnessConvID != "" && witnessConvID == coordConvID {
		return false
	}
	if witnessPubID != "" && coordPubID != "" && witnessPubID == coordPubID {
		return false
	}
	if lin != nil {
		if witnessConvID != "" && (witnessConvID == lin.ParentCoordConvID || slices.Contains(lin.LineageConvIDs, witnessConvID)) {
			return false
		}
		if witnessPubID != "" && witnessPubID == lin.ParentCoordinatorID {
			return false
		}
		if witnessPubID != "" {
			for _, g := range lin.GrantChain {
				if g.DelegatePubID != "" && witnessPubID == g.DelegatePubID {
					return false
				}
			}
			if lin.ParentLease != nil {
				if witnessPubID == lin.ParentLease.ParentWorkerID || slices.Contains(lin.ParentLease.AncestorWorkers, witnessPubID) {
					return false
				}
			}
		}
	}
	return true
}
