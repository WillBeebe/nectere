package swarm

import (
	"fmt"
	"slices"
	"strings"
	"time"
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
// (local git worktree or remote Comlink host) and does not contend on the shared checkout pathIndex.
func memberBypassesLocalPathIndex(mem *MemberRecord) bool {
	in := DefaultDecideWaveSwarmDInput()
	in.Mode = "bypass_path_index"
	if mem != nil {
		in.B1 = fariBool(true)
		in.B2 = fariBool(mem.WorkspaceMode == WorkspaceWorktree)
		in.B3 = fariBool(mem.Transport == TransportComlink)
	}
	out, err := DecideWaveSwarmD(in)
	return err == nil && out == "yes"
}

// memberUsesLocalAIMDQuota reports whether mem consumes local-host AIMD quotaCtrl/bucketCtrl
// concurrency windows (false for remote Comlink workers executed on peer hosts).
func memberUsesLocalAIMDQuota(mem *MemberRecord) bool {
	in := DefaultDecideWaveSwarmDInput()
	in.Mode = "local_aimd_quota"
	if mem != nil {
		in.B1 = fariBool(true)
		in.B2 = fariBool(mem.Transport == TransportComlink)
		in.B3 = fariBool(IsDispatchableWorkerRole(mem.Role))
	}
	out, err := DecideWaveSwarmD(in)
	return err == nil && out == "yes"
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
	if candidate == nil || assigneeWorkspaceMode == WorkspaceWorktree {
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
	in := DefaultDecideWaveSwarmDInput()
	in.Mode = "zero_token_exec"
	if mem != nil {
		in.B1 = fariBool(true)
		in.B2 = fariBool(strings.EqualFold(strings.TrimSpace(mem.Transport), TransportExec))
		in.B3 = fariBool(isStyle3ExecutableAgent(mem.Agent))
		in.S1 = fariStr(mem.QuotaClass, true)
		in.S2 = fariStr(mem.Role, true)
	}
	out, err := DecideWaveSwarmD(in)
	return err == nil && out == "yes"
}

// memberMatchesTaskRequirements enforces P0-7 specialist task-hijack prevention
// and Style #3 TransportExec/zero_token auto-dispatch isolation:
// a member must satisfy t.RequiredAgent (if non-empty) and possess every tag in
// t.CapabilityTags (if non-empty); Style #3 TransportExec/zero_token members NEVER
// match untagged LLM tasks (only matching when RequiredAgent, CapabilityTags, or
// mem.TaskPrefix explicitly target them).
func memberMatchesTaskRequirements(mem *MemberRecord, t *TaskRecord) bool {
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

func taskRequirementMismatchErr(mem *MemberRecord, t *TaskRecord) error {
	if t == nil {
		return nil
	}
	reqAgent := normalizeAgentArchetype(t.RequiredAgent)
	if reqAgent != "" {
		haveAgent := ""
		memName := ""
		if mem != nil {
			haveAgent = normalizeAgentArchetype(mem.Agent)
			memName = mem.Name
		}
		if haveAgent != reqAgent {
			return fmt.Errorf("task %q requires agent %q (assignee @%s has agent %q)", t.Name, t.RequiredAgent, memName, haveAgent)
		}
	}
	if len(t.CapabilityTags) > 0 && !memberMatchesTaskRequirements(mem, t) {
		memName := ""
		var have []string
		if mem != nil {
			memName = mem.Name
			have = mem.CapabilityTags
		}
		return fmt.Errorf("task %q requires capability_tags %v (assignee @%s has %v)", t.Name, t.CapabilityTags, memName, have)
	}
	return nil
}

// findNextReadyTaskLocked returns the first TaskStatusUnclaimed task matching optional prefix
// whose deps, AccordGate dependencies, shared-filesystem OwnedPaths leases, RequiredAgent /
// CapabilityTags requirements, and optional CostTier rank requirements (when assigneeRank > 0
// and task.CostTier != "") are strictly satisfied.
func (m *Manager) findNextReadyTaskLocked(ls *liveSwarm, prefix, assigneeWorkspaceMode string, assigneeRank int, assigneeMem *MemberRecord) (*TaskRecord, int) {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Paused() {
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

	var first *TaskRecord
	var firstStolen *TaskRecord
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
		if !memberMatchesTaskRequirements(assigneeMem, t) {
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
					if firstStolen == nil {
						firstStolen = t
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
					if firstStolen == nil {
						firstStolen = t
					}
				}
				continue
			}
		}
		readyCount++
		if first == nil {
			first = t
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

func (m *Manager) hasObligationsLocked(ls *liveSwarm) bool {
	return m != nil && m.obligations != nil && m.obligations.Protects(ls.aggregate.SwarmID())
}

func (m *Manager) checkObligationLocked(ls *liveSwarm, mem *MemberRecord, task *TaskRecord) error {
	if m == nil || m.obligations == nil {
		return nil
	}
	var worker string
	if mem != nil {
		worker = mem.PublicID
	}
	return m.obligations.Check(ls.aggregate.SwarmID(), worker, task)
}
