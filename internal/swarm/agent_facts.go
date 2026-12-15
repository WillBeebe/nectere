package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// RecommendForSnapshot extracts bounded evidence for advisory routing. A
// purpose can clarify intent but cannot authorize execution or require a
// reviewer. Keep user text, paths and addresses out of decision records.
func RecommendForSnapshot(snap *SwarmSnapshot, task *TaskRecord) AgentFacts {
	var f AgentFacts
	if task == nil {
		return f
	}
	f.RequiredAgent = task.RequiredAgent
	f.CapabilityTags = normalizeCapabilityTags(task.CapabilityTags)
	f.NeedsWrite = !task.ReadOnly && len(task.OwnedPaths) > 0
	f.ExactDigest = singleDigestCriterion(task.AcceptanceCriteria)
	f.DependencyEdges = max(len(task.PendingDeps), len(task.PinnedDeps))
	f.InputCount = max(f.DependencyEdges, len(task.ContextRefs))
	purpose := strings.ToLower(task.Purpose[:min(4096, len(task.Purpose))])
	purpose, _, _ = strings.Cut(purpose, ". ")
	requests := func(terms ...string) bool {
		for _, term := range terms {
			if strings.Contains(purpose, term) {
				return true
			}
		}
		return false
	}
	// Prose never creates a hard pin. Only offer advice for a positive,
	// specific planning or synthesis request.
	if !requests("do not ", "don't ", "avoid ", "without ", "no need ", "never ") {
		f.Condense = requests("condense ", "compact ", "summarize ", "summarise ", "distill ", "compress ")
		f.DesignVote = requests("compile ", "prepare ", "design ", "draft ", "create ") &&
			requests("formal vote", "sealed ballot", "sealed-ballot", "accord blueprint", "vote blueprint")
		f.PlanHandoff = requests("plan ", "sequence ", "order ", "coordinate ") &&
			requests("handoff", "release", "dependency waves") &&
			requests("cross-repo", "multi-repo", "repositories", "repos ")
		f.AuditRequested = requests("audit ", "check ", "verify ") &&
			requests("locked rules", "locked-rule", "layer-0", "constitutional lock", "immutable rule")
	}
	if snap == nil {
		return f
	}
	if snap.Recursion != nil {
		f.MaxCostTierRank = snap.Recursion.MaxCostTierRank
	}
	if l := snap.Lineage; l != nil && len(l.PathEnvelope) > 0 {
		if len(task.OwnedPaths) > 128 || len(task.ReadPaths) > 128 || len(l.PathEnvelope) > 128 {
			f.PathScopeBlocked = true
		} else {
			_, _, err := ValidateTaskPathsAgainstEnvelope(task.Name, task.OwnedPaths, task.ReadPaths, task.ReadOnly, l.Depth, l.PathEnvelope, "", false)
			f.PathScopeBlocked = err != nil
		}
	}
	if f.PlanHandoff && len(snap.WorkspaceURIs) <= 128 {
		seen := map[string]bool{}
		for _, raw := range snap.WorkspaceURIs {
			repo := strings.TrimRight(strings.TrimSpace(raw), "/")
			if repo == "" || seen[repo] {
				continue
			}
			seen[repo] = true
			// Opaque ordinals preserve uniqueness without recording workspace paths.
			f.Repositories = append(f.Repositories, fmt.Sprintf("repo-%d", len(seen)))
		}
	}
	if f.Condense {
		// Count only referenced slots. Stop at the threshold to avoid
		// overflowing an int or scanning unrelated artifact payloads.
		seen := map[[2]string]bool{}
		add := func(name, slot string) {
			key := [2]string{name, slot}
			if t := snap.Tasks[name]; t != nil && !seen[key] && f.InputBytes <= 32768 {
				f.InputBytes += int(min(t.Artifacts[slot].Size, 32769))
				seen[key] = true
			}
		}
		for _, dep := range task.PendingDeps[:min(len(task.PendingDeps), 64)] {
			add(dep.TaskName, dep.Slot)
		}
		for _, ref := range task.ContextRefs[:min(len(task.ContextRefs), 64)] {
			add(ref.TaskName, ref.Slot)
		}
	}
	// A pending review is a different assignment from the one that produced
	// the report. Don't carry the author's required agent, tags or write scope
	// into review. Never suggest changing a pinned witness list.
	if task.Status == TaskStatusReported {
		f.Role = RoleVerifier
		f.RequiredAgent, f.CapabilityTags, f.NeedsWrite = "", nil, false
		f.IndependenceBlocked = len(task.RequiredWitnesses) > 0
	}
	if task.Status == TaskStatusReported && len(snap.Tasks) <= 1024 {
		f.RoutineReviews = true
		for _, t := range snap.Tasks {
			if t == nil || t.Status != TaskStatusReported {
				continue
			}
			f.PendingReviews++
			if f.PendingReviews > 8 {
				f.CriticalReview, f.RoutineReviews = false, false
				break
			}
			if !routineReview(t) {
				f.CriticalReview = true
				f.RoutineReviews = false
			}
		}
	}
	return f
}

func routineReview(t *TaskRecord) bool {
	if t.CostTier != CostTierTrivial && t.CostTier != CostTierStandard {
		return false
	}
	if len(t.Reviews) > 0 || len(t.RequiredWitnesses) > 0 || len(t.Purpose) > 4096 || len(t.CapabilityTags) > 64 {
		return false
	}
	body := strings.ToLower(t.Purpose + " " + strings.Join(t.CapabilityTags, " "))
	for _, word := range []string{"security", "crypto", "critical", "credential", "authenticat", "authorization", "locked rule", "sealed ballot"} {
		if strings.Contains(body, word) {
			return false
		}
	}
	return true
}

// Require exactly one key, including when the JSON contains duplicate keys.
func singleDigestCriterion(raw string) bool {
	if len(raw) < 64 || len(raw) > 512 || !json.Valid([]byte(raw)) {
		return false
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	if start, _ := dec.Token(); start != json.Delim('{') {
		return false
	}
	if key, _ := dec.Token(); key != "artifact_sha256" {
		return false
	}
	var value string
	if dec.Decode(&value) != nil || dec.More() || len(value) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

// EnrichAgentFacts checks the shared lease index without reserving, releasing,
// or editing any path. Only a writer in another swarm warrants arbitration.
func (m *Manager) EnrichAgentFacts(snap *SwarmSnapshot, task *TaskRecord, f *AgentFacts) {
	if m == nil || m.pathIndex == nil || snap == nil || task == nil || f == nil || task.ReadOnly ||
		len(task.OwnedPaths) == 0 || len(task.OwnedPaths) > 128 || len(snap.WorkspaceURIs) > 128 ||
		memberBypassesLocalPathIndex(snap.Members[task.Assignee]) ||
		(task.Status != TaskStatusUnclaimed && task.Status != TaskStatusWaitingPaths) {
		return
	}
	req := pathLeaseRequest{RootSwarmID: snap.SwarmID, SwarmID: snap.SwarmID, TaskName: task.Name, OwnedPaths: task.OwnedPaths}
	if l := snap.Lineage; l != nil {
		req.RootSwarmID = firstNonEmptyStr(l.RootSwarmID, snap.SwarmID)
		req.AncestorTasks = l.AncestorTasks
	}
	c, err := m.pathIndex.CheckConflict(snap.WorkspaceURIs, req)
	if err == nil && c != nil && c.Mode == leaseModeWrite && !c.ReviewPin && !c.Pending && c.SwarmID != "" && c.SwarmID != snap.SwarmID {
		f.CompetingWriters, f.WriteConflict = 2, true
	}
}
