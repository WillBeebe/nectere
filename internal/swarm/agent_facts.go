package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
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
	f.ReadOnlyTask = task.ReadOnly
	f.ReadPathCount = len(task.ReadPaths)
	tier := NormalizeCostTier(task.CostTier)
	f.TrivialTier = tier == CostTierTrivial
	f.ComplexTask = tier == CostTierStandard || tier == CostTierComplex || tier == CostTierCritical || task.HeavyCompute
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
	negated := requests("do not ", "don't ", "avoid ", "without ", "no need ", "never ")
	// Prose never creates a hard pin. Only offer advice for a positive,
	// specific planning or synthesis request.
	if !negated {
		f.Condense = requests("condense ", "compact ", "summarize ", "summarise ", "distill ", "compress ")
		f.DesignVote = requests("compile ", "prepare ", "design ", "draft ", "create ") &&
			requests("formal vote", "sealed ballot", "sealed-ballot", "accord blueprint", "vote blueprint")
		f.PlanHandoff = requests("plan ", "sequence ", "order ", "coordinate ") &&
			requests("handoff", "release", "dependency waves") &&
			requests("cross-repo", "multi-repo", "repositories", "repos ")
		f.AuditRequested = requests("audit ", "check ", "verify ") &&
			requests("locked rules", "locked-rule", "layer-0", "constitutional lock", "immutable rule")
		f.PrimePrefix = requests("prime prefix", "warm prefix", "warm shared", "kv-cache", "kv cache", "prefix cache", "shared context", "fork_from", "fork from")
	}
	hasVerifyTag := slices.Contains(f.CapabilityTags, "verify_run") ||
		slices.Contains(f.CapabilityTags, "build_broker") ||
		slices.Contains(f.CapabilityTags, "execution_receipt")
	verifyRequested := !negated && requests("buildbroker", "build_broker", "verify_run", "allowlisted verify", "allowlisted build", "allowlisted test", "execution_receipt", "execution receipt")
	f.VerifyCommand = !f.NeedsWrite && !f.ExactDigest && task.Status != TaskStatusReported &&
		(hasVerifyTag || verifyRequested || hasVerifyCommandJSON(task.Purpose, task.AcceptanceCriteria, task.Scope))
	f.ReconShard = task.ReadOnly && !f.NeedsWrite && !f.ComplexTask &&
		!f.DesignVote && !f.PlanHandoff && !f.Condense && !f.AuditRequested &&
		!f.ExactDigest && !f.VerifyCommand && !f.PrimePrefix &&
		!negated && SuggestLiteCostTier(task.Name, task.Purpose)

	isCritical := tier == CostTierCritical || task.HeavyCompute
	hedgeRequested := !negated && requests("speculative hedge", "hedge race", "straggler", "race backup", "critical-path straggler")
	f.SpeculativeHedge = !task.SpeculativeWinner && task.Status != TaskStatusReported &&
		(strings.TrimSpace(task.SpeculativeGroup) != "" || (isCritical && (task.InfraRetryCount > 0 || hedgeRequested)))

	var approvals, dissents int
	var hasChallenge bool
	for _, rev := range task.Reviews {
		if rev.Dissent {
			dissents++
		} else {
			approvals++
		}
		if strings.TrimSpace(rev.ChallengeAssessment) != "" {
			hasChallenge = true
		}
	}
	f.SplitVerdict = (approvals > 0 && dissents > 0) || hasChallenge ||
		strings.TrimSpace(task.PriorSplitCalibration) != "" || len(task.PriorSplitApprovers) > 0

	if snap == nil {
		return f
	}
	if snap.Recursion != nil {
		f.MaxCostTierRank = snap.Recursion.MaxCostTierRank
	}
	if snap.Budget != nil {
		if snap.Budget.MaxTokens > 0 && (snap.Budget.UsedTokens >= snap.Budget.MaxTokens || (snap.Budget.MaxTokens-snap.Budget.UsedTokens)*4 < snap.Budget.MaxTokens) {
			f.LowBudget = true
		}
		if snap.Budget.MaxWeightedUnits > 0 && (snap.Budget.UsedWeightedUnits >= snap.Budget.MaxWeightedUnits || (snap.Budget.MaxWeightedUnits-snap.Budget.UsedWeightedUnits)*4 < snap.Budget.MaxWeightedUnits) {
			f.LowBudget = true
		}
	}
	if snap.MaxAutoRework > 0 && task.CodeReworkCount >= snap.MaxAutoRework && !IsTaskTerminalStatus(task.Status) && task.ReportOutcome != nex.WorkSpecDefect {
		f.ReworkExhausted = true
	}
	for _, ev := range snap.Attention {
		if ev.Pending && ev.Kind == "rework_exhausted" && ev.TaskName == task.Name {
			f.ReworkExhausted = true
			break
		}
	}
	if len(snap.Tasks) <= 1024 {
		var downstream, otherWorkerTasks, workerMembers int
		for _, other := range snap.Tasks {
			if other == nil || other.Name == task.Name {
				continue
			}
			if other.Status != TaskStatusReported {
				otherWorkerTasks++
			}
			if task.Name != "" && (slices.ContainsFunc(other.PendingDeps, func(d PendingTaskDep) bool { return d.TaskName == task.Name }) ||
				slices.ContainsFunc(other.ContextRefs, func(c ContextRef) bool { return c.TaskName == task.Name })) {
				downstream++
			}
		}
		for _, mem := range snap.Members {
			if mem != nil && mem.State != MemberStateKilled && IsDispatchableWorkerRole(mem.Role) {
				workerMembers++
			}
		}
		f.DownstreamWorkers = downstream
		f.SiblingWorkers = max(downstream, workerMembers)
		if f.PrimePrefix && otherWorkerTasks > f.SiblingWorkers {
			f.SiblingWorkers = otherWorkerTasks
		}
	}
	if nTasks := len(snap.Tasks); nTasks > 0 && nTasks <= smallSwarmTaskCap {
		f.SwarmTaskCount = nTasks
		f.ActiveArchetypes = collectSmallSwarmArchetypes(snap)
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
	if task.Status == TaskStatusReported || ((f.SplitVerdict || f.ReworkExhausted) && (task.Status == TaskStatusWaitingHold || task.Status == TaskStatusBlocked)) {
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

func memberArchetypeSlug(mem *MemberRecord) string {
	if mem == nil {
		return ""
	}
	arch := normalizeAgentArchetype(mem.Agent)
	switch arch {
	case "", "coordinator", "dag-coordinator":
		if mem.Role == RoleCoordinator || arch == "coordinator" || arch == "dag-coordinator" {
			return "dag-coordinator"
		}
	case "worker", "nexum-worker":
		return "nexum-worker"
	case "verifier", "nexum-verifier":
		return "nexum-verifier"
	}
	if arch != "" {
		return arch
	}
	switch mem.Role {
	case RoleCoordinator:
		return "dag-coordinator"
	case RoleWorker:
		return "nexum-worker"
	case RoleVerifier:
		return "nexum-verifier"
	default:
		return mem.Role
	}
}

func collectSmallSwarmArchetypes(snap *SwarmSnapshot) []string {
	if snap == nil {
		return nil
	}
	var out []string
	add := func(arch string) {
		if arch != "" && !slices.Contains(out, arch) {
			out = append(out, arch)
		}
	}
	for _, mem := range snap.Members {
		if mem != nil && mem.State != MemberStateKilled {
			add(memberArchetypeSlug(mem))
		}
	}
	for _, t := range snap.Tasks {
		if t != nil {
			add(normalizeAgentArchetype(t.RequiredAgent))
		}
	}
	slices.Sort(out)
	return out
}

func hasVerifyCommandJSON(texts ...string) bool {
	for _, raw := range texts {
		low := strings.ToLower(raw)
		if !strings.Contains(low, `"argv"`) && !strings.Contains(low, `"command_argv"`) {
			continue
		}
		trimmed := strings.TrimSpace(raw)
		if strings.HasPrefix(trimmed, "{") && decodeVerifyArgv([]byte(trimmed)) {
			return true
		}
		if idx := strings.IndexByte(raw, '{'); idx >= 0 {
			if end := strings.LastIndexByte(raw, '}'); end > idx && decodeVerifyArgv([]byte(raw[idx:end+1])) {
				return true
			}
		}
	}
	return false
}

func decodeVerifyArgv(b []byte) bool {
	var doc struct {
		Argv        []string `json:"argv"`
		CommandArgv []string `json:"command_argv"`
	}
	return json.Unmarshal(b, &doc) == nil && (len(doc.Argv) > 0 || len(doc.CommandArgv) > 0)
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
