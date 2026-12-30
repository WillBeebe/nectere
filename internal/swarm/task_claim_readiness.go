package swarm

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/obligations"
)

func (ls *liveSwarm) buildPathLeaseReqLocked(rec *TaskRecord, assignee string) pathLeaseRequest {
	rootID := ls.aggregate.SwarmID()
	var anc []TaskRef
	if ls.aggregate.Lineage() != nil {
		if ls.aggregate.Lineage().RootSwarmID != "" {
			rootID = ls.aggregate.Lineage().RootSwarmID
		}
		anc = slices.Clone(ls.aggregate.Lineage().AncestorTasks)
	}
	return pathLeaseRequest{
		RootSwarmID:   rootID,
		SwarmID:       ls.aggregate.SwarmID(),
		AncestorTasks: anc,
		TaskName:      rec.Name,
		Assignee:      assignee,
		OwnedPaths:    rec.OwnedPaths,
		ReadPaths:     rec.ReadPaths,
	}
}

// memberBypassesLocalPathIndex reports whether mem executes in an isolated filesystem
// (local git worktree, CoW workspace, or remote Comlink host) and does not contend
// on the shared checkout pathIndex.
func memberBypassesLocalPathIndex(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	result, err := MemberAdmissionBypassPathIndex(MemberAdmissionBypassPathIndexInput{
		Worktree: mem.WorkspaceMode == WorkspaceWorktree || mem.WorkspaceMode == WorkspaceCoW,
		Comlink:  mem.Transport == TransportComlink,
	})
	return err == nil && result.Bypass
}

// memberUsesLocalAIMDQuota reports whether mem consumes local-host AIMD quotaCtrl/bucketCtrl
// concurrency windows (false for remote Comlink workers executed on peer hosts).
func memberUsesLocalAIMDQuota(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	result, err := MemberAdmissionLocalQuota(MemberAdmissionLocalQuotaInput{
		Comlink:            mem.Transport == TransportComlink,
		DispatchableWorker: IsDispatchableWorkerRole(mem.Role),
	})
	return err == nil && result.UsesLocal
}

func (m *Manager) findOwnedPathConflictForMemberLocked(ls *liveSwarm, candidate *TaskRecord, assignee *MemberRecord, assigneeWorkspaceMode string) *pathConflict {
	if memberBypassesLocalPathIndex(assignee) {
		return nil
	}
	return m.findOwnedPathConflictLocked(ls, candidate, assigneeWorkspaceMode)
}

// findOwnedPathConflictLocked delegates O(P*depth) shared-filesystem path conflict detection
// to Manager's leaf-locked lineage-aware pathLeaseIndex prefix trie, preserving conflict.SwarmID.
// Isolated git worktree workers never conflict with shared-filesystem path leases.
func (m *Manager) findOwnedPathConflictLocked(ls *liveSwarm, candidate *TaskRecord, assigneeWorkspaceMode string) *pathConflict {
	if candidate == nil || assigneeWorkspaceMode == WorkspaceWorktree || assigneeWorkspaceMode == WorkspaceCoW {
		return nil
	}
	if len(candidate.OwnedPaths) == 0 && len(candidate.ReadPaths) == 0 {
		return nil
	}
	if m == nil || m.pathIndex == nil {
		return nil
	}
	c, err := m.pathIndex.CheckConflict(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(candidate, ""))
	if err != nil {
		return &pathConflict{
			SwarmID:  ls.aggregate.SwarmID(),
			TaskName: candidate.Name,
			Path:     err.Error(),
		}
	}
	return c
}

func normalizeAgentArchetype(agent string) string {
	return strings.ToLower(strings.TrimSpace(agent))
}

func normalizeCapabilityTags(tags []string) []string {
	if len(tags) == 0 {
		return nil
	}
	out := make([]string, 0, len(tags))
	for _, raw := range tags {
		t := strings.ToLower(strings.TrimSpace(raw))
		if t != "" && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isZeroTokenExecMember(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	in := memberQuotaInput(mem.QuotaClass, mem.Role)
	in.ExecTransport = strings.EqualFold(strings.TrimSpace(mem.Transport), TransportExec)
	in.ExecutableAgent = isStyle3ExecutableAgent(mem.Agent)
	result, err := DecideMemberQuota(in)
	return err == nil && result.ZeroTokenExec
}

// memberMatchesTaskSpecialty enforces P0-7 specialist task-hijack prevention
// and Style #3 TransportExec/zero_token auto-dispatch isolation:
// a member must satisfy t.RequiredAgent (if non-empty) and possess every tag in
// t.CapabilityTags (if non-empty); Style #3 TransportExec/zero_token members NEVER
// match untagged LLM tasks (only matching when RequiredAgent, CapabilityTags, or
// mem.TaskPrefix explicitly target them).
func memberMatchesTaskSpecialty(mem *MemberRecord, t *TaskRecord) bool {
	if t == nil {
		return false
	}
	reqAgent := normalizeAgentArchetype(t.RequiredAgent)
	if reqAgent != "" {
		if mem == nil || normalizeAgentArchetype(mem.Agent) != reqAgent {
			return false
		}
	}
	hasCapTags := false
	if len(t.CapabilityTags) > 0 {
		for _, reqTag := range t.CapabilityTags {
			normReq := strings.ToLower(strings.TrimSpace(reqTag))
			if normReq == "" {
				continue
			}
			hasCapTags = true
			if mem == nil || len(mem.CapabilityTags) == 0 || !slices.ContainsFunc(mem.CapabilityTags, func(have string) bool {
				return strings.EqualFold(strings.TrimSpace(have), normReq)
			}) {
				return false
			}
		}
	}
	if isZeroTokenExecMember(mem) {
		prefixMatched := mem.TaskPrefix != "" && strings.HasPrefix(t.Name, mem.TaskPrefix)
		if reqAgent == "" && !hasCapTags && !prefixMatched {
			return false
		}
	}
	return true
}

// taskRouteScore ranks automatic candidates only after checking the task's
// hard requirements and fari/model-eligibility/v1. Nil inputs fail closed.
func taskRouteScore(mem *MemberRecord, t *TaskRecord) (int, bool) {
	return taskRouteScoreLocked(nil, mem, t)
}

func taskRouteScoreLocked(ls *liveSwarm, mem *MemberRecord, t *TaskRecord) (int, bool) {
	if mem == nil || t == nil || !memberMatchesTaskSpecialty(mem, t) {
		return 0, false
	}
	var dec modelguide.EligibilityDecision
	if ls != nil {
		dec = ls.eligibilityForTaskLocked(mem, t)
	} else {
		dec = eligibilityForTask(mem, t)
	}
	return dec.Advice.Score, dec.Allowed
}

func memberMatchesTaskRequirements(mem *MemberRecord, t *TaskRecord) bool {
	_, eligible := taskRouteScore(mem, t)
	return eligible
}

func memberMatchesTaskRequirementsLocked(ls *liveSwarm, mem *MemberRecord, t *TaskRecord) bool {
	_, eligible := taskRouteScoreLocked(ls, mem, t)
	return eligible
}

func guideTaskClaimError(mem *MemberRecord, t *TaskRecord) error {
	return guideTaskClaimErrorLocked(nil, mem, t)
}

func guideTaskClaimErrorLocked(ls *liveSwarm, mem *MemberRecord, t *TaskRecord) error {
	if mem == nil || t == nil {
		return checkEligibility(unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "missing member or task"), RoleWorker)
	}
	var dec modelguide.EligibilityDecision
	if ls != nil {
		dec = ls.eligibilityForTaskLocked(mem, t)
	} else {
		dec = eligibilityForTask(mem, t)
	}
	if !dec.Allowed {
		return fmt.Errorf("task %q: model guide excludes @%s (%s): %w", t.Name, mem.Name, nonEmpty(dec.Advice.Model, nonEmpty(mem.ModelEnum, mem.ModelRequested)), checkEligibility(dec, RoleWorker))
	}
	return nil
}

func taskRequirementMismatchErr(mem *MemberRecord, t *TaskRecord) error {
	return taskRequirementMismatchErrLocked(nil, mem, t)
}

func taskRequirementMismatchErrLocked(ls *liveSwarm, mem *MemberRecord, t *TaskRecord) error {
	if mem == nil || t == nil {
		return guideTaskClaimErrorLocked(ls, mem, t)
	}
	reqAgent := normalizeAgentArchetype(t.RequiredAgent)
	if reqAgent != "" {
		haveAgent := normalizeAgentArchetype(mem.Agent)
		if haveAgent != reqAgent {
			return fmt.Errorf("task %q requires agent %q (assignee @%s has agent %q)", t.Name, t.RequiredAgent, mem.Name, haveAgent)
		}
	}
	if len(t.CapabilityTags) > 0 && !memberMatchesTaskSpecialty(mem, t) {
		return fmt.Errorf("task %q requires capability_tags %v (assignee @%s has %v)", t.Name, t.CapabilityTags, mem.Name, mem.CapabilityTags)
	}
	return guideTaskClaimErrorLocked(ls, mem, t)
}

// findNextReadyTaskLocked prefers the highest-scoring ready task matching the
// prefix, with queue order breaking ties. Stolen tasks are the last resort.
// Unclaimed tasks must pass dependencies, AccordGate, path leases, specialist
// and guide restrictions, and any specified cost-tier requirement.
func (m *Manager) findNextReadyTaskLocked(ls *liveSwarm, prefix, assigneeWorkspaceMode string, assigneeRank int, assigneeMem *MemberRecord) (*TaskRecord, int) {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Paused() || assigneeMem == nil {
		return nil, 0
	}
	cleanPrefix := sanitizeName(prefix)
	var now time.Time
	var allLiveWorkerPrefixes []string
	stealEnabled := ls.aggregate.AllowPrefixStealAfterSec() > 0
	if stealEnabled {
		if m != nil {
			now = m.nowForLineage().UTC()
		} else {
			now = time.Now().UTC()
		}
		for _, other := range ls.aggregate.Members() {
			if other != nil && IsDispatchableWorkerRole(other.Role) && other.State != MemberStateKilled && other.TaskPrefix != "" {
				if !slices.Contains(allLiveWorkerPrefixes, other.TaskPrefix) {
					allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, other.TaskPrefix)
				}
			}
		}
	}

	var first, firstStolen *TaskRecord
	var bestScore, bestStolenScore int
	readyCount := 0
	stolenCount := 0
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || !t.PlanRegistered {
			continue
		}
		if t.Status != TaskStatusUnclaimed {
			continue
		}
		if ls.aggregate.TaskOperationToken(t.Name) != 0 {
			continue
		}
		if !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		if m.checkObligationLocked(ls, assigneeMem, t) != nil {
			continue
		}
		if m.findOwnedPathConflictForMemberLocked(ls, t, assigneeMem, assigneeWorkspaceMode) != nil {
			if m != nil && m.pathIndex != nil {
				m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, ""))
			}
			continue
		}
		score, eligible := taskRouteScoreLocked(ls, assigneeMem, t)
		if !eligible {
			continue
		}
		if normTier := NormalizeCostTier(t.CostTier); normTier != "" && assigneeRank > 0 {
			if reqRank := CostTierRank(normTier); reqRank > 0 && assigneeRank < reqRank {
				continue
			}
		}
		if cleanPrefix != "" {
			if !strings.HasPrefix(tn, cleanPrefix) {
				if stealEnabled && m.isPrefixTaskStealableLocked(ls, t, now) {
					stolenCount++
					if firstStolen == nil || score > bestStolenScore {
						firstStolen, bestStolenScore = t, score
					}
				}
				continue
			}
		} else if stealEnabled && len(allLiveWorkerPrefixes) > 0 {
			ownPfx := ""
			if assigneeMem != nil {
				ownPfx = assigneeMem.TaskPrefix
			}
			matchesOwn := ownPfx != "" && strings.HasPrefix(tn, ownPfx)
			hasDedicated := false
			for _, pfx := range allLiveWorkerPrefixes {
				if strings.HasPrefix(tn, pfx) {
					hasDedicated = true
					break
				}
			}
			if (ownPfx != "" && !matchesOwn) || (ownPfx == "" && hasDedicated) {
				if m.isPrefixTaskStealableLocked(ls, t, now) {
					stolenCount++
					if firstStolen == nil || score > bestStolenScore {
						firstStolen, bestStolenScore = t, score
					}
				}
				continue
			}
		}
		readyCount++
		if first == nil || score > bestScore {
			first, bestScore = t, score
		}
	}
	if first != nil {
		return first, readyCount + stolenCount
	}
	if firstStolen != nil {
		return firstStolen, stolenCount
	}
	return nil, 0
}

func (m *Manager) currentObligations() *obligations.Policy {
	if m == nil || m.obligations == nil {
		return nil
	}
	return m.obligations.Policy()
}

// ReloadObligations re-reads, verifies, and monotonically advances the active
// obligation snapshot without restarting the manager (wired to SIGHUP in dag-runner).
// On any validation, pin, fork, or rollback failure, the previous snapshot stays active.
func (m *Manager) ReloadObligations() (string, bool, error) {
	if m == nil || m.obligations == nil || m.closing.Load() {
		return "", false, nil
	}
	p, changed, err := m.obligations.Reload()
	if err != nil {
		return "", false, err
	}
	if p == nil {
		return "", changed, nil
	}
	return p.Head(), changed, nil
}

func (m *Manager) hasObligationsLocked(ls *liveSwarm) bool {
	pol := m.currentObligations()
	return pol != nil && pol.Protects(ls.aggregate.SwarmID())
}

func (m *Manager) checkObligationLocked(ls *liveSwarm, mem *MemberRecord, task *TaskRecord) error {
	pol := m.currentObligations()
	if pol == nil {
		return nil
	}
	var worker string
	if mem != nil {
		worker = mem.PublicID
	}
	return pol.Check(ls.aggregate.SwarmID(), worker, task)
}
