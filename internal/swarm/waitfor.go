package swarm

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const DefaultWaitForStallThreshold = 5 * time.Minute

// WaitForNode represents one vertex in the O(V+E) swarm wait-for graph.
type WaitForNode struct {
	ID        string    `json:"id"`
	Kind      string    `json:"kind"` // task | member | accord | child_swarm
	Name      string    `json:"name"`
	Status    string    `json:"status,omitempty"`
	Role      string    `json:"role,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

// WaitForEdge represents one directed dependency/blocking edge (From waits on To).
type WaitForEdge struct {
	From   string `json:"from"`
	To     string `json:"to"`
	Reason string `json:"reason"`
}

// WaitForCycle reports one strongly connected wait-for deadlock cycle detected in O(V+E).
type WaitForCycle struct {
	Nodes   []string `json:"nodes"`
	Reasons []string `json:"reasons,omitempty"`
}

// WaitForStall reports one orphan, timeout stall, or terminal-dependency block with impacted nodes.
type WaitForStall struct {
	Kind          string   `json:"kind"`
	Node          string   `json:"node"`
	Detail        string   `json:"detail"`
	StalledSec    int64    `json:"stalled_seconds,omitempty"`
	ImpactedNodes []string `json:"impacted_nodes,omitempty"`
}

// WaitForGraphReport is returned by Manager.WaitForGraph and GET /api/swarms/{id}/waitfor.
type WaitForGraphReport struct {
	SwarmID               string         `json:"swarm_id"`
	Status                string         `json:"status"`
	GeneratedAt           time.Time      `json:"generated_at"`
	StallThresholdSeconds int            `json:"stall_threshold_seconds"`
	Healthy               bool           `json:"healthy"`
	NodeCount             int            `json:"node_count"`
	EdgeCount             int            `json:"edge_count"`
	Nodes                 []WaitForNode  `json:"nodes"`
	Edges                 []WaitForEdge  `json:"edges"`
	Cycles                []WaitForCycle `json:"cycles,omitempty"`
	Stalls                []WaitForStall `json:"stalls,omitempty"`
}

// WaitForGraph computes the O(V+E) wait-for graph, Tarjan SCC cycles, and stall findings for swarmID.
func (m *Manager) WaitForGraph(swarmID string, stallThreshold time.Duration) (*WaitForGraphReport, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	now := m.nowForLineage().UTC()
	ls.mu.RLock()
	rep := BuildWaitForGraph(ls.snapshotLocked(), now, stallThreshold)
	ls.mu.RUnlock()
	return rep, nil
}

// BuildWaitForGraph constructs the deterministic O(V+E) wait-for graph from snap,
// executing Tarjan SCC cycle detection and reverse-BFS stall impact propagation.
func BuildWaitForGraph(snap *SwarmSnapshot, now time.Time, stallThreshold time.Duration) *WaitForGraphReport {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if stallThreshold <= 0 {
		stallThreshold = DefaultWaitForStallThreshold
	}
	rep := &WaitForGraphReport{
		GeneratedAt: now.UTC(), StallThresholdSeconds: int(stallThreshold.Seconds()), Healthy: true,
		Nodes: []WaitForNode{}, Edges: []WaitForEdge{},
	}
	if snap == nil {
		return rep
	}
	rep.SwarmID, rep.Status = snap.SwarmID, snap.Status

	nodesByID := make(map[string]WaitForNode, len(snap.Tasks)+len(snap.Members)+len(snap.Accords))
	adj, rev, seenEdge := make(map[string][]WaitForEdge), make(map[string][]string), make(map[string]struct{})
	var stalls []WaitForStall
	stallRootIdx := make(map[string][]int)

	upsertNode := func(id, kind, name, status, role string, ts time.Time) {
		if id == "" {
			return
		}
		if ex, ok := nodesByID[id]; ok {
			ex.Kind, ex.Name = cmp.Or(ex.Kind, kind), cmp.Or(ex.Name, name)
			ex.Status, ex.Role = cmp.Or(ex.Status, status), cmp.Or(ex.Role, role)
			if ex.UpdatedAt.IsZero() {
				ex.UpdatedAt = ts
			}
			nodesByID[id] = ex
			return
		}
		nodesByID[id] = WaitForNode{ID: id, Kind: kind, Name: name, Status: status, Role: role, UpdatedAt: ts}
	}
	addEdge := func(from, to, reason string) {
		if from == "" || to == "" {
			return
		}
		key := from + "\x00" + to + "\x00" + reason
		if _, dup := seenEdge[key]; dup {
			return
		}
		seenEdge[key] = struct{}{}
		e := WaitForEdge{From: from, To: to, Reason: reason}
		adj[from], rev[to], rep.Edges = append(adj[from], e), append(rev[to], from), append(rep.Edges, e)
	}
	addStall := func(kind, node string, stalledSec int64, format string, args ...any) {
		stallRootIdx[node] = append(stallRootIdx[node], len(stalls))
		stalls = append(stalls, WaitForStall{Kind: kind, Node: node, StalledSec: stalledSec, Detail: fmt.Sprintf(format, args...)})
	}
	addMemberEdge := func(tID, memberName, reason, orphanKind, killedFmt, detachedFmt string, args ...any) {
		mID := "member:" + memberName
		mem := snap.Members[memberName]
		switch {
		case mem == nil || mem.State == MemberStateKilled:
			upsertNode(mID, "member", memberName, MemberStateKilled, "", time.Time{})
			addStall(orphanKind, tID, 0, killedFmt, args...)
		case mem.State == MemberStateMCPDetached:
			upsertNode(mID, "member", memberName, MemberStateMCPDetached, mem.Role, mem.LastActiveAt)
			addStall(orphanKind, tID, 0, detachedFmt, args...)
		}
		addEdge(tID, mID, reason)
	}

	for _, m := range snap.Members {
		if m != nil && m.Name != "" {
			upsertNode("member:"+m.Name, "member", m.Name, m.State, m.Role, m.LastActiveAt)
		}
	}

	activePathHolders := make(map[string][]string)
	for _, tn := range snap.TaskOrder {
		if t := snap.Tasks[tn]; t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
			for _, p := range t.OwnedPaths {
				if norm := strings.TrimSpace(p); norm != "" {
					activePathHolders[norm] = append(activePathHolders[norm], t.Name)
				}
			}
		}
	}

	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		tID := "task:" + t.Name
		upsertNode(tID, "task", t.Name, t.Status, "", t.UpdatedAt)
		if isWaitForTerminalTaskStatus(t.Status) {
			continue
		}
		for _, dep := range t.PendingDeps {
			upName := strings.TrimSpace(cmp.Or(dep.TaskName, dep.Input))
			if upName == "" {
				continue
			}
			up := snap.Tasks[upName]
			if up == nil {
				addEdge(tID, "task:"+upName, "dep")
				upsertNode("task:"+upName, "task", upName, "missing", "", time.Time{})
			} else if strings.EqualFold(strings.TrimSpace(dep.OnSkip), "continue") && IsTaskOmittedFromActiveTotal(up.Status) {
				// Soft-skipped dependency unlocked via on_skip="continue"; no blocking wait-for edge.
				continue
			} else if !isWaitForTerminalTaskStatus(up.Status) {
				addEdge(tID, "task:"+upName, "dep")
			} else if want := cmp.Or(dep.Outcome, nex.TaskAccepted); !taskStatusMatchesOutcome(up.Status, want) {
				addEdge(tID, "task:"+upName, "dep")
				addStall("blocked_by_terminal_dep", tID, 0, "task %q requires %s=%s but upstream terminated as %s", t.Name, upName, want, up.Status)
			}
		}
		for _, gd := range t.GateDeps {
			if gid := strings.TrimSpace(gd.GateID); gid != "" {
				if acc := snap.Accords[gid]; acc == nil || acc.Phase == "" || acc.Phase == nex.AccordPhaseOpen {
					upsertNode("accord:"+gid, "accord", gid, string(nex.AccordPhaseOpen), "", time.Time{})
					addEdge(tID, "accord:"+gid, "gate_dep")
				}
			}
		}
		if t.Status == TaskStatusWaitingPaths || t.Status == TaskStatusUnclaimed {
			for _, p := range t.OwnedPaths {
				for _, holder := range activePathHolders[strings.TrimSpace(p)] {
					if holder != t.Name {
						addEdge(tID, "task:"+holder, "path_lease")
					}
				}
			}
		}
		for _, cid := range t.ChildSwarmIDs {
			if c := strings.TrimSpace(cid); c != "" {
				upsertNode("swarm:"+c, "child_swarm", c, SwarmStatusActive, "", time.Time{})
				addEdge(tID, "swarm:"+c, "child_swarm")
			}
		}
		if t.Status == TaskStatusActive && t.Assignee != "" {
			addMemberEdge(tID, t.Assignee, "assignee", "orphan_assignee",
				"active task %q assigned to killed/missing member @%s",
				"active task %q assigned to mcp_detached member @%s",
				t.Name, t.Assignee)
		}
		if t.Status == TaskStatusReported || t.Status == TaskStatusReviewed {
			reviewed := make(map[string]bool, len(t.Reviews))
			for _, r := range t.Reviews {
				reviewed[r.Witness] = true
			}
			for _, wn := range t.RequiredWitnesses {
				if !reviewed[wn] {
					addMemberEdge(tID, wn, "witness_review", "orphan_witness",
						"reported task %q waiting on killed/missing witness @%s",
						"reported task %q waiting on mcp_detached witness @%s",
						t.Name, wn)
				}
			}
		}
		if t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed || t.Status == TaskStatusWaitingPaths || t.Status == TaskStatusWaitingHold {
			stallSince := t.UpdatedAt
			if stallSince.IsZero() && t.PhaseEnteredAt != nil {
				stallSince = *t.PhaseEnteredAt
			}
			if !stallSince.IsZero() {
				if age := now.Sub(stallSince); age >= stallThreshold {
					addStall("stalled_task", tID, int64(age.Seconds()), "task %q has remained in status=%s for %ds (>= %ds)", t.Name, t.Status, int64(age.Seconds()), int64(stallThreshold.Seconds()))
				}
			}
		}
	}

	for _, gid := range slices.Sorted(maps.Keys(snap.Accords)) {
		acc := snap.Accords[gid]
		if acc == nil {
			continue
		}
		aID := "accord:" + gid
		upsertNode(aID, "accord", gid, string(acc.Phase), "", acc.UpdatedAt)
		if acc.Phase != "" && acc.Phase != nex.AccordPhaseOpen {
			continue
		}
		voted := make(map[string]bool, len(acc.Ballots))
		for _, b := range acc.Ballots {
			if acc.BallotMode != nex.BallotApproval || len(acc.FinalizedVoters) == 0 || acc.FinalizedVoters[b.Voter] {
				voted[b.Voter] = true
			}
		}
		for _, v := range acc.Voters {
			if !voted[v] {
				if snap.Members[v] == nil {
					upsertNode("member:"+v, "member", v, "missing", "", time.Time{})
				}
				addEdge(aID, "member:"+v, "accord_voter")
			}
		}
		for _, evTask := range acc.EvidenceTasks {
			if t := snap.Tasks[evTask]; t != nil && !isWaitForTerminalTaskStatus(t.Status) {
				addEdge(aID, "task:"+evTask, "accord_evidence")
			}
		}
		if !acc.UpdatedAt.IsZero() {
			if age := now.Sub(acc.UpdatedAt); age >= stallThreshold {
				addStall("stalled_accord", aID, int64(age.Seconds()), "open accord %q has had no progress for %ds (>= %ds)", gid, int64(age.Seconds()), int64(stallThreshold.Seconds()))
			}
		}
	}

	if snap.Paused && (snap.Status == "" || strings.EqualFold(strings.TrimSpace(snap.Status), SwarmStatusActive)) {
		pausedSince := snap.UpdatedAt
		if pausedSince.IsZero() {
			pausedSince = snap.CreatedAt
		}
		if !pausedSince.IsZero() {
			if age := now.Sub(pausedSince); age >= stallThreshold {
				swNodeID := "swarm:" + snap.SwarmID
				upsertNode(swNodeID, "swarm", snap.SwarmID, "paused", "", pausedSince)
				for _, tn := range snap.TaskOrder {
					if t := snap.Tasks[tn]; t != nil && !isWaitForTerminalTaskStatus(t.Status) {
						addEdge("task:"+t.Name, swNodeID, "swarm_paused")
					}
				}
				addStall("paused_swarm", swNodeID, int64(age.Seconds()), "zombie paused swarm %q has remained paused for %ds (>= %ds)", snap.SwarmID, int64(age.Seconds()), int64(stallThreshold.Seconds()))
			}
		}
	}

	sortedIDs := slices.Sorted(maps.Keys(nodesByID))
	rep.Nodes = make([]WaitForNode, 0, len(sortedIDs))
	for _, id := range sortedIDs {
		rep.Nodes = append(rep.Nodes, nodesByID[id])
		slices.SortFunc(adj[id], func(a, b WaitForEdge) int { return cmp.Or(cmp.Compare(a.To, b.To), cmp.Compare(a.Reason, b.Reason)) })
	}
	slices.SortFunc(rep.Edges, func(a, b WaitForEdge) int {
		return cmp.Or(cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To), cmp.Compare(a.Reason, b.Reason))
	})

	cycles := detectWaitForCyclesTarjan(sortedIDs, adj)
	for rootNode, idxs := range stallRootIdx {
		if impacted := waitForReverseBFS(rootNode, rev); len(impacted) > 0 {
			for _, idx := range idxs {
				stalls[idx].ImpactedNodes = slices.Clone(impacted)
			}
		}
	}
	slices.SortFunc(stalls, func(a, b WaitForStall) int { return cmp.Or(cmp.Compare(a.Node, b.Node), cmp.Compare(a.Kind, b.Kind)) })

	rep.NodeCount, rep.EdgeCount, rep.Cycles, rep.Stalls = len(rep.Nodes), len(rep.Edges), cycles, stalls
	rep.Healthy = len(cycles) == 0 && len(stalls) == 0
	return rep
}

func isWaitForTerminalTaskStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case TaskStatusAccepted,
		TaskStatusRejected,
		TaskStatusIncomplete,
		TaskStatusSkipped,
		TaskStatusCancelled,
		TaskStatusSuperseded,
		TaskStatusBypassed,
		TaskStatusBlocked:
		return true
	default:
		return false
	}
}

func taskStatusMatchesOutcome(status string, want nex.TaskOutcome) bool {
	norm := strings.ToLower(strings.TrimSpace(status))
	switch want {
	case nex.TaskAccepted:
		return norm == TaskStatusAccepted
	case nex.TaskRejected:
		return norm == TaskStatusRejected
	case nex.TaskIncomplete:
		return norm == TaskStatusIncomplete
	default:
		return norm == strings.ToLower(strings.TrimSpace(string(want)))
	}
}

func detectWaitForCyclesTarjan(sortedNodes []string, adj map[string][]WaitForEdge) []WaitForCycle {
	index := 0
	indices, lowlink, onStack := make(map[string]int, len(sortedNodes)), make(map[string]int, len(sortedNodes)), make(map[string]bool, len(sortedNodes))
	var stack []string
	var sccs [][]string

	var strongConnect func(string)
	strongConnect = func(v string) {
		index++
		indices[v], lowlink[v], onStack[v] = index, index, true
		stack = append(stack, v)
		for _, e := range adj[v] {
			if indices[e.To] == 0 {
				strongConnect(e.To)
				lowlink[v] = min(lowlink[v], lowlink[e.To])
			} else if onStack[e.To] {
				lowlink[v] = min(lowlink[v], indices[e.To])
			}
		}
		if lowlink[v] == indices[v] {
			var comp []string
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				comp = append(comp, w)
				if w == v {
					break
				}
			}
			sccs = append(sccs, comp)
		}
	}
	for _, n := range sortedNodes {
		if indices[n] == 0 {
			strongConnect(n)
		}
	}

	var cycles []WaitForCycle
	for _, comp := range sccs {
		if len(comp) == 1 {
			if u := comp[0]; len(adj[u]) > 0 {
				if idx := slices.IndexFunc(adj[u], func(e WaitForEdge) bool { return e.To == u }); idx >= 0 {
					cycles = append(cycles, WaitForCycle{Nodes: []string{u, u}, Reasons: []string{adj[u][idx].Reason}})
				}
			}
			continue
		}
		slices.Sort(comp)
		compSet, reasonSet := make(map[string]bool, len(comp)), make(map[string]struct{})
		for _, n := range comp {
			compSet[n] = true
		}
		for _, u := range comp {
			for _, e := range adj[u] {
				if compSet[e.To] && e.Reason != "" {
					reasonSet[e.Reason] = struct{}{}
				}
			}
		}
		cycles = append(cycles, WaitForCycle{Nodes: comp, Reasons: slices.Sorted(maps.Keys(reasonSet))})
	}
	slices.SortFunc(cycles, func(a, b WaitForCycle) int { return cmp.Compare(a.Nodes[0], b.Nodes[0]) })
	return cycles
}

func waitForReverseBFS(start string, rev map[string][]string) []string {
	visited := map[string]bool{start: true}
	var impacted []string
	for queue := []string{start}; len(queue) > 0; queue = queue[1:] {
		for _, prev := range rev[queue[0]] {
			if !visited[prev] {
				visited[prev] = true
				impacted = append(impacted, prev)
				queue = append(queue, prev)
			}
		}
	}
	slices.Sort(impacted)
	return impacted
}
