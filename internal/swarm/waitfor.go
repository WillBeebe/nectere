package swarm

import (
	"fmt"
	"slices"
	"sort"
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
	Reason string `json:"reason"` // dep | gate_dep | path_lease | assignee | witness_review | child_swarm | accord_voter | accord_evidence
}

// WaitForCycle reports one strongly connected wait-for deadlock cycle detected in O(V+E).
type WaitForCycle struct {
	Nodes   []string `json:"nodes"`
	Reasons []string `json:"reasons,omitempty"`
}

// WaitForStall reports one orphan, timeout stall, or terminal-dependency block with
// reverse-BFS impacted downstream nodes.
type WaitForStall struct {
	Kind          string   `json:"kind"` // orphan_assignee | orphan_witness | stalled_task | stalled_accord | blocked_by_terminal_dep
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

// WaitForGraph computes the O(V+E) wait-for graph, Tarjan SCC cycles, and stall/orphan
// findings for swarmID without performing network or disk I/O under lock.
func (m *Manager) WaitForGraph(swarmID string, stallThreshold time.Duration) (*WaitForGraphReport, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	now := m.nowForLineage().UTC()
	ls.mu.RLock()
	rep := BuildWaitForGraph(ls.state, now, stallThreshold)
	ls.mu.RUnlock()
	return rep, nil
}

// BuildWaitForGraph constructs the deterministic O(V+E) wait-for graph from a SwarmSnapshot
// and executes Tarjan SCC cycle detection + reverse-BFS stall impact propagation.
func BuildWaitForGraph(snap *SwarmSnapshot, now time.Time, stallThreshold time.Duration) *WaitForGraphReport {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if stallThreshold <= 0 {
		stallThreshold = DefaultWaitForStallThreshold
	}
	rep := &WaitForGraphReport{
		GeneratedAt:           now.UTC(),
		StallThresholdSeconds: int(stallThreshold.Seconds()),
		Healthy:               true,
		Nodes:                 []WaitForNode{},
		Edges:                 []WaitForEdge{},
	}
	if snap == nil {
		return rep
	}
	rep.SwarmID = snap.SwarmID
	rep.Status = snap.Status

	nodesByID := make(map[string]WaitForNode, len(snap.Tasks)+len(snap.Members)+len(snap.Accords))
	adj := make(map[string][]WaitForEdge)
	rev := make(map[string][]string)
	seenEdge := make(map[string]struct{})

	upsertNode := func(n WaitForNode) {
		if n.ID == "" {
			return
		}
		if existing, ok := nodesByID[n.ID]; ok {
			if existing.Kind == "" {
				existing.Kind = n.Kind
			}
			if existing.Name == "" {
				existing.Name = n.Name
			}
			if existing.Status == "" {
				existing.Status = n.Status
			}
			if existing.Role == "" {
				existing.Role = n.Role
			}
			if existing.UpdatedAt.IsZero() {
				existing.UpdatedAt = n.UpdatedAt
			}
			nodesByID[n.ID] = existing
			return
		}
		nodesByID[n.ID] = n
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
		adj[from] = append(adj[from], e)
		rev[to] = append(rev[to], from)
		rep.Edges = append(rep.Edges, e)
	}

	// 1. Register members.
	for _, m := range snap.Members {
		if m == nil || m.Name == "" {
			continue
		}
		upsertNode(WaitForNode{
			ID:        "member:" + m.Name,
			Kind:      "member",
			Name:      m.Name,
			Status:    m.State,
			Role:      m.Role,
			UpdatedAt: m.LastActiveAt,
		})
	}

	// 2. Index active path lease holders in O(total owned_paths).
	activePathHolders := make(map[string][]string)
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		if t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed {
			for _, p := range t.OwnedPaths {
				norm := strings.TrimSpace(p)
				if norm != "" {
					activePathHolders[norm] = append(activePathHolders[norm], t.Name)
				}
			}
		}
	}

	var stalls []WaitForStall
	stallRootIdx := make(map[string][]int)
	addStall := func(st WaitForStall) {
		idx := len(stalls)
		stalls = append(stalls, st)
		stallRootIdx[st.Node] = append(stallRootIdx[st.Node], idx)
	}

	// 3. Register tasks and build task wait-for edges + task stall/orphan checks.
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		tID := "task:" + t.Name
		upsertNode(WaitForNode{
			ID:        tID,
			Kind:      "task",
			Name:      t.Name,
			Status:    t.Status,
			UpdatedAt: t.UpdatedAt,
		})

		if isWaitForTerminalTaskStatus(t.Status) {
			continue
		}

		// Task -> upstream pending dependencies.
		for _, dep := range t.PendingDeps {
			upName := strings.TrimSpace(dep.TaskName)
			if upName == "" {
				continue
			}
			up := snap.Tasks[upName]
			if up == nil {
				addEdge(tID, "task:"+upName, "dep")
				upsertNode(WaitForNode{ID: "task:" + upName, Kind: "task", Name: upName, Status: "missing"})
				continue
			}
			if !isWaitForTerminalTaskStatus(up.Status) {
				addEdge(tID, "task:"+upName, "dep")
				continue
			}
			// Check whether terminal upstream outcome satisfies dep.Outcome.
			wantOutcome := dep.Outcome
			if wantOutcome == "" {
				wantOutcome = nex.TaskAccepted
			}
			if !taskStatusMatchesOutcome(up.Status, wantOutcome) {
				addEdge(tID, "task:"+upName, "dep")
				addStall(WaitForStall{
					Kind:   "blocked_by_terminal_dep",
					Node:   tID,
					Detail: fmt.Sprintf("task %q requires %s=%s but upstream terminated as %s", t.Name, upName, wantOutcome, up.Status),
				})
			}
		}

		// Task -> non-terminal Accord gate dependencies.
		for _, gd := range t.GateDeps {
			gid := strings.TrimSpace(gd.GateID)
			if gid == "" {
				continue
			}
			acc := snap.Accords[gid]
			if acc == nil || acc.Phase == "" || acc.Phase == nex.AccordPhaseOpen {
				aID := "accord:" + gid
				upsertNode(WaitForNode{ID: aID, Kind: "accord", Name: gid, Status: string(nex.AccordPhaseOpen)})
				addEdge(tID, aID, "gate_dep")
			}
		}

		// Task -> path lease holders when waiting_paths or unclaimed with conflicting paths.
		if t.Status == TaskStatusWaitingPaths || t.Status == TaskStatusUnclaimed {
			for _, p := range t.OwnedPaths {
				norm := strings.TrimSpace(p)
				if norm == "" {
					continue
				}
				for _, holder := range activePathHolders[norm] {
					if holder != t.Name {
						addEdge(tID, "task:"+holder, "path_lease")
					}
				}
			}
		}

		// Task -> active child swarms.
		for _, cid := range t.ChildSwarmIDs {
			c := strings.TrimSpace(cid)
			if c == "" {
				continue
			}
			cID := "swarm:" + c
			upsertNode(WaitForNode{ID: cID, Kind: "child_swarm", Name: c, Status: SwarmStatusActive})
			addEdge(tID, cID, "child_swarm")
		}

		// Active task -> assignee.
		if t.Status == TaskStatusActive && t.Assignee != "" {
			mID := "member:" + t.Assignee
			mem := snap.Members[t.Assignee]
			if mem == nil || mem.State == MemberStateKilled {
				upsertNode(WaitForNode{ID: mID, Kind: "member", Name: t.Assignee, Status: MemberStateKilled})
				addEdge(tID, mID, "assignee")
				addStall(WaitForStall{
					Kind:   "orphan_assignee",
					Node:   tID,
					Detail: fmt.Sprintf("active task %q assigned to killed/missing member @%s", t.Name, t.Assignee),
				})
			} else {
				addEdge(tID, mID, "assignee")
			}
		}

		// Reported/Reviewed task -> pending required witnesses.
		if t.Status == TaskStatusReported || t.Status == TaskStatusReviewed {
			reviewed := make(map[string]bool, len(t.Reviews))
			for _, r := range t.Reviews {
				reviewed[r.Witness] = true
			}
			for _, wn := range t.RequiredWitnesses {
				if reviewed[wn] {
					continue
				}
				mID := "member:" + wn
				wMem := snap.Members[wn]
				if wMem == nil || wMem.State == MemberStateKilled {
					upsertNode(WaitForNode{ID: mID, Kind: "member", Name: wn, Status: MemberStateKilled})
					addEdge(tID, mID, "witness_review")
					addStall(WaitForStall{
						Kind:   "orphan_witness",
						Node:   tID,
						Detail: fmt.Sprintf("reported task %q waiting on killed/missing witness @%s", t.Name, wn),
					})
				} else {
					addEdge(tID, mID, "witness_review")
				}
			}
		}

		// Stall duration check for live in-progress / blocked tasks.
		if !t.UpdatedAt.IsZero() && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed || t.Status == TaskStatusWaitingPaths) {
			if age := now.Sub(t.UpdatedAt); age >= stallThreshold {
				addStall(WaitForStall{
					Kind:       "stalled_task",
					Node:       tID,
					Detail:     fmt.Sprintf("task %q has remained in status=%s for %ds (>= %ds)", t.Name, t.Status, int64(age.Seconds()), int64(stallThreshold.Seconds())),
					StalledSec: int64(age.Seconds()),
				})
			}
		}
	}

	// 4. Register open Accords and Accord wait-for edges + stall checks.
	accordIDs := make([]string, 0, len(snap.Accords))
	for gid := range snap.Accords {
		accordIDs = append(accordIDs, gid)
	}
	sort.Strings(accordIDs)
	for _, gid := range accordIDs {
		acc := snap.Accords[gid]
		if acc == nil {
			continue
		}
		aID := "accord:" + gid
		upsertNode(WaitForNode{
			ID:        aID,
			Kind:      "accord",
			Name:      gid,
			Status:    string(acc.Phase),
			UpdatedAt: acc.UpdatedAt,
		})
		if acc.Phase != "" && acc.Phase != nex.AccordPhaseOpen {
			continue
		}

		voted := make(map[string]bool, len(acc.Ballots))
		for _, b := range acc.Ballots {
			if acc.BallotMode == nex.BallotApproval && len(acc.FinalizedVoters) > 0 {
				if acc.FinalizedVoters[b.Voter] {
					voted[b.Voter] = true
				}
			} else {
				voted[b.Voter] = true
			}
		}
		for _, v := range acc.Voters {
			if voted[v] {
				continue
			}
			mID := "member:" + v
			if snap.Members[v] == nil {
				upsertNode(WaitForNode{ID: mID, Kind: "member", Name: v, Status: "missing"})
			}
			addEdge(aID, mID, "accord_voter")
		}
		for _, evTask := range acc.EvidenceTasks {
			t := snap.Tasks[evTask]
			if t != nil && !isWaitForTerminalTaskStatus(t.Status) {
				addEdge(aID, "task:"+evTask, "accord_evidence")
			}
		}
		if !acc.UpdatedAt.IsZero() {
			if age := now.Sub(acc.UpdatedAt); age >= stallThreshold {
				addStall(WaitForStall{
					Kind:       "stalled_accord",
					Node:       aID,
					Detail:     fmt.Sprintf("open accord %q has had no progress for %ds (>= %ds)", gid, int64(age.Seconds()), int64(stallThreshold.Seconds())),
					StalledSec: int64(age.Seconds()),
				})
			}
		}
	}

	// Deterministic node and edge ordering.
	sortedIDs := make([]string, 0, len(nodesByID))
	for id := range nodesByID {
		sortedIDs = append(sortedIDs, id)
	}
	sort.Strings(sortedIDs)
	rep.Nodes = make([]WaitForNode, 0, len(sortedIDs))
	for _, id := range sortedIDs {
		rep.Nodes = append(rep.Nodes, nodesByID[id])
		edges := adj[id]
		sort.Slice(edges, func(i, j int) bool {
			if edges[i].To != edges[j].To {
				return edges[i].To < edges[j].To
			}
			return edges[i].Reason < edges[j].Reason
		})
		adj[id] = edges
	}
	sort.Slice(rep.Edges, func(i, j int) bool {
		if rep.Edges[i].From != rep.Edges[j].From {
			return rep.Edges[i].From < rep.Edges[j].From
		}
		if rep.Edges[i].To != rep.Edges[j].To {
			return rep.Edges[i].To < rep.Edges[j].To
		}
		return rep.Edges[i].Reason < rep.Edges[j].Reason
	})

	// 5. O(V+E) Tarjan SCC cycle detection.
	cycles := detectWaitForCyclesTarjan(sortedIDs, adj)

	// 6. O(V+E) reverse-BFS impact propagation for each stalled root.
	for rootNode, idxs := range stallRootIdx {
		impacted := waitForReverseBFS(rootNode, rev)
		if len(impacted) > 0 {
			for _, idx := range idxs {
				stalls[idx].ImpactedNodes = slices.Clone(impacted)
			}
		}
	}
	sort.Slice(stalls, func(i, j int) bool {
		if stalls[i].Node != stalls[j].Node {
			return stalls[i].Node < stalls[j].Node
		}
		return stalls[i].Kind < stalls[j].Kind
	})

	rep.NodeCount = len(rep.Nodes)
	rep.EdgeCount = len(rep.Edges)
	rep.Cycles = cycles
	rep.Stalls = stalls
	rep.Healthy = len(cycles) == 0 && len(stalls) == 0
	return rep
}

func isWaitForTerminalTaskStatus(status string) bool {
	switch status {
	case TaskStatusAccepted, TaskStatusRejected, TaskStatusIncomplete:
		return true
	default:
		return false
	}
}

func taskStatusMatchesOutcome(status string, want nex.TaskOutcome) bool {
	switch want {
	case nex.TaskAccepted:
		return status == TaskStatusAccepted
	case nex.TaskRejected:
		return status == TaskStatusRejected
	case nex.TaskIncomplete:
		return status == TaskStatusIncomplete
	default:
		return status == string(want)
	}
}

// detectWaitForCyclesTarjan executes Tarjan's Strongly Connected Components algorithm
// in O(V+E) time, returning every cycle (SCC of size >= 2 or self-loop u -> u).
func detectWaitForCyclesTarjan(sortedNodes []string, adj map[string][]WaitForEdge) []WaitForCycle {
	index := 0
	indices := make(map[string]int, len(sortedNodes))
	lowlink := make(map[string]int, len(sortedNodes))
	onStack := make(map[string]bool, len(sortedNodes))
	var stack []string
	var sccs [][]string

	var strongConnect func(v string)
	strongConnect = func(v string) {
		index++
		indices[v] = index
		lowlink[v] = index
		stack = append(stack, v)
		onStack[v] = true

		for _, e := range adj[v] {
			w := e.To
			if indices[w] == 0 {
				strongConnect(w)
				if lowlink[w] < lowlink[v] {
					lowlink[v] = lowlink[w]
				}
			} else if onStack[w] {
				if indices[w] < lowlink[v] {
					lowlink[v] = indices[w]
				}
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
			u := comp[0]
			for _, e := range adj[u] {
				if e.To == u {
					cycles = append(cycles, WaitForCycle{
						Nodes:   []string{u, u},
						Reasons: []string{e.Reason},
					})
					break
				}
			}
			continue
		}
		sort.Strings(comp)
		compSet := make(map[string]bool, len(comp))
		for _, n := range comp {
			compSet[n] = true
		}
		reasonSet := make(map[string]struct{})
		for _, u := range comp {
			for _, e := range adj[u] {
				if compSet[e.To] && e.Reason != "" {
					reasonSet[e.Reason] = struct{}{}
				}
			}
		}
		reasons := make([]string, 0, len(reasonSet))
		for r := range reasonSet {
			reasons = append(reasons, r)
		}
		sort.Strings(reasons)
		cycles = append(cycles, WaitForCycle{
			Nodes:   comp,
			Reasons: reasons,
		})
	}
	sort.Slice(cycles, func(i, j int) bool {
		return cycles[i].Nodes[0] < cycles[j].Nodes[0]
	})
	return cycles
}

func waitForReverseBFS(start string, rev map[string][]string) []string {
	visited := map[string]bool{start: true}
	queue := []string{start}
	var impacted []string
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, prev := range rev[cur] {
			if !visited[prev] {
				visited[prev] = true
				impacted = append(impacted, prev)
				queue = append(queue, prev)
			}
		}
	}
	sort.Strings(impacted)
	return impacted
}
