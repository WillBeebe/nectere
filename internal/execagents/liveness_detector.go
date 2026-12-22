package execagents

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const defaultStallThresholdSeconds = 300

// LivenessTaskNode is the deterministic projection of a swarm task.
type LivenessTaskNode struct {
	Name              string   `json:"name"`
	Status            string   `json:"status"`
	Assignee          string   `json:"assignee,omitempty"`
	RequiredWitnesses []string `json:"required_witnesses,omitempty"`
	ReviewedWitnesses []string `json:"reviewed_witnesses,omitempty"`
	PendingDepTasks   []string `json:"pending_dep_tasks,omitempty"`
	GateDepIDs        []string `json:"gate_dep_ids,omitempty"`
	BlockedByTasks    []string `json:"blocked_by_tasks,omitempty"`
	OwnedPaths        []string `json:"owned_paths,omitempty"`
	ChildSwarmIDs     []string `json:"child_swarm_ids,omitempty"`
	UpdatedAtUTC      string   `json:"updated_at_utc,omitempty"`
}

// LivenessMemberNode is the deterministic projection of a swarm member.
type LivenessMemberNode struct {
	Name          string `json:"name"`
	Role          string `json:"role,omitempty"`
	State         string `json:"state"`
	WaitingOnTask string `json:"waiting_on_task,omitempty"`
	LastActiveUTC string `json:"last_active_utc,omitempty"`
}

// LivenessAccordNode is the deterministic projection of an Accord.
type LivenessAccordNode struct {
	GateID        string   `json:"gate_id"`
	Phase         string   `json:"phase"`
	Voters        []string `json:"voters,omitempty"`
	VotedMembers  []string `json:"voted_members,omitempty"`
	EvidenceTasks []string `json:"evidence_tasks,omitempty"`
	UpdatedAtUTC  string   `json:"updated_at_utc,omitempty"`
}

// WaitEdge allows explicit directed wait-for edges (From -> To).
type WaitEdge struct {
	From   string `json:"from"`
	To     string `json:"to"`
	Reason string `json:"reason,omitempty"`
}

// LivenessInput is the turn payload for liveness-detector.
type LivenessInput struct {
	SwarmID               string               `json:"swarm_id,omitempty"`
	NowUTC                string               `json:"now_utc,omitempty"`
	StallThresholdSeconds int                  `json:"stall_threshold_seconds,omitempty"`
	Tasks                 []LivenessTaskNode   `json:"tasks,omitempty"`
	Members               []LivenessMemberNode `json:"members,omitempty"`
	Accords               []LivenessAccordNode `json:"accords,omitempty"`
	ExplicitEdges         []WaitEdge           `json:"explicit_edges,omitempty"`
	FetchFromSidecar      bool                 `json:"fetch_from_sidecar,omitempty"`
	EmitAdvisory          bool                 `json:"emit_advisory,omitempty"`
}

// WaitCycle reports one strongly connected wait-for deadlock cycle.
type WaitCycle struct {
	Nodes   []string `json:"nodes"`
	Reasons []string `json:"reasons,omitempty"`
}

// StallFinding reports one deterministic orphan/stall/livelock hazard.
type StallFinding struct {
	Kind          string   `json:"kind"`
	Node          string   `json:"node"`
	Detail        string   `json:"detail"`
	StalledSec    int64    `json:"stalled_seconds,omitempty"`
	ImpactedNodes []string `json:"impacted_nodes,omitempty"`
}

// HealingAction recommends one non-destructive recovery action.
type HealingAction struct {
	Kind   string `json:"kind"`
	Target string `json:"target"`
	Reason string `json:"reason"`
}

// LivenessReport is the deterministic O(V+E) wait-for graph analysis output.
type LivenessReport struct {
	SwarmID            string          `json:"swarm_id"`
	Healthy            bool            `json:"healthy"`
	NodeCount          int             `json:"node_count"`
	EdgeCount          int             `json:"edge_count"`
	Cycles             []WaitCycle     `json:"cycles,omitempty"`
	Stalls             []StallFinding  `json:"stalls,omitempty"`
	RecommendedActions []HealingAction `json:"recommended_actions,omitempty"`
	AdvisoryPosted     bool            `json:"advisory_posted,omitempty"`
}

// LivenessDetectorEngine implements Core-20 Agent "liveness-detector".
type LivenessDetectorEngine struct{ now func() time.Time }

// NewLivenessDetectorEngine creates a deterministic O(V+E) wait-for detector.
func NewLivenessDetectorEngine() *LivenessDetectorEngine {
	return &LivenessDetectorEngine{now: func() time.Time { return time.Now().UTC() }}
}

func (e *LivenessDetectorEngine) Name() string { return "liveness-detector" }
func (e *LivenessDetectorEngine) Capabilities() []string {
	return []string{"waitfor_graph", "tarjan_scc_cycles", "orphan_detection", "stall_detection", "healing_recommendations"}
}

func (e *LivenessDetectorEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, now, errResp, err := parseTurnAndNow(req, "liveness-detector", e.now, func(p *LivenessInput) string { return p.NowUTC })
	if err != nil {
		return errResp, err
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID, "default")
	if in.FetchFromSidecar && client != nil && swarmID != "default" {
		if err := e.fetchSwarmProjection(ctx, client, swarmID, &in); err != nil {
			return TurnResponse{Action: "error", Summary: "failed to fetch swarm snapshot"}, err
		}
	}
	rep, mcpCalls := AnalyzeWaitForGraph(swarmID, in, now), 0
	if in.EmitAdvisory && !rep.Healthy && swarmID != "default" {
		lines := append(mapSlice(rep.Cycles, func(c WaitCycle) string { return "CYCLE: " + strings.Join(c.Nodes, " -> ") }),
			mapSlice(rep.Stalls, func(s StallFinding) string { return fmt.Sprintf("STALL[%s] %s: %s", s.Kind, s.Node, s.Detail) })...)
		rep.AdvisoryPosted = tryPostAdvisory(ctx, client, swarmID, "hazard", "liveness",
			fmt.Sprintf("Liveness hazard: %d cycle(s), %d stall(s)", len(rep.Cycles), len(rep.Stalls)), strings.Join(lines, "\n"), "hazards", &mcpCalls)
	}
	action := "healthy"
	if !rep.Healthy {
		if action = "stall_detected"; len(rep.Cycles) > 0 {
			action = "deadlock_detected"
		}
	}
	return TurnResponse{
		Action: action, Data: rep, MCPCalls: mcpCalls,
		Summary: fmt.Sprintf("liveness-detector %s on %s: V=%d E=%d cycles=%d stalls=%d actions=%d",
			action, swarmID, rep.NodeCount, rep.EdgeCount, len(rep.Cycles), len(rep.Stalls), len(rep.RecommendedActions)),
	}, nil
}

type graphEdge struct{ to, reason string }

// AnalyzeWaitForGraph constructs the wait-for graph and executes O(V+E) Tarjan SCC + reverse-BFS.
func AnalyzeWaitForGraph(swarmID string, in LivenessInput, now time.Time) LivenessReport {
	stallThresh := posOr(in.StallThresholdSeconds, defaultStallThresholdSeconds)
	stallDur := time.Duration(stallThresh) * time.Second
	adj, rev, nodes, edgeCount := make(map[string][]graphEdge), make(map[string][]string), make(map[string]struct{}), 0
	addEdge := func(from, to, reason string) {
		if from != "" && to != "" {
			nodes[from], nodes[to] = struct{}{}, struct{}{}
			adj[from], rev[to] = append(adj[from], graphEdge{to, reason}), append(rev[to], from)
			edgeCount++
		}
	}
	membersByName := make(map[string]LivenessMemberNode, len(in.Members))
	for _, m := range in.Members {
		if name := strings.TrimSpace(m.Name); name != "" {
			membersByName[name], nodes["member:"+name] = m, struct{}{}
			if wt := strings.TrimSpace(m.WaitingOnTask); wt != "" {
				addEdge("member:"+name, "task:"+wt, "member_waiting")
			}
		}
	}
	tasksByName, activeHolders := make(map[string]LivenessTaskNode, len(in.Tasks)), make(map[string][]string)
	for _, t := range in.Tasks {
		if name := strings.TrimSpace(t.Name); name != "" {
			tasksByName[name] = t
			if hasFoldStatus(t.Status, "claimed", "active", "reported", "reviewed") {
				for _, p := range t.OwnedPaths {
					if c := strings.TrimSpace(p); c != "" {
						activeHolders[c] = append(activeHolders[c], name)
					}
				}
			}
		}
	}
	isOpenTask := func(s string) bool {
		return !hasFoldStatus(s, "accepted", "rejected", "incomplete", "cancelled", "pruned")
	}
	addDeps := func(from, prefix, reason string, items []string, onlyOpenTasks bool) {
		for _, item := range items {
			if c := strings.TrimSpace(item); c != "" {
				if onlyOpenTasks {
					if dt, ok := tasksByName[c]; ok && !isOpenTask(dt.Status) {
						continue
					}
				}
				addEdge(from, prefix+c, reason)
			}
		}
	}

	var stalls []StallFinding
	var actions []HealingAction
	stallRoots := make(map[string][]int)
	addStall := func(kind, node, detail string, sec int64, actKind, actTarget, actReason string) {
		stallRoots[node] = append(stallRoots[node], len(stalls))
		stalls = append(stalls, StallFinding{Kind: kind, Node: node, Detail: detail, StalledSec: sec})
		actions = append(actions, HealingAction{actKind, actTarget, actReason})
	}

	for _, t := range in.Tasks {
		name := strings.TrimSpace(t.Name)
		if name == "" || !isOpenTask(t.Status) {
			continue
		}
		tNode := "task:" + name
		nodes[tNode] = struct{}{}
		addDeps(tNode, "task:", "task_dep", t.PendingDepTasks, true)
		addDeps(tNode, "accord:", "gate_dep", t.GateDepIDs, false)
		addDeps(tNode, "task:", "path_lease", t.BlockedByTasks, false)
		addDeps(tNode, "swarm:", "child_swarm", t.ChildSwarmIDs, false)
		if strings.EqualFold(t.Status, "waiting_paths") && len(t.BlockedByTasks) == 0 {
			for _, p := range t.OwnedPaths {
				for _, holder := range activeHolders[strings.TrimSpace(p)] {
					if holder != name {
						addEdge(tNode, "task:"+holder, "path_lease")
					}
				}
			}
		}
		if a := strings.TrimSpace(t.Assignee); a != "" && hasFoldStatus(t.Status, "claimed", "active") {
			addEdge(tNode, "member:"+a, "assigned_worker")
			if isKilledOrAbsent(membersByName, a) {
				addStall("orphan_assignee", tNode, fmt.Sprintf("active task %q assigned to missing/killed member @%s", name, a), 0, "reclaim_task", name, fmt.Sprintf("assignee @%s is killed or absent", a))
			}
		}
		if strings.EqualFold(t.Status, "reported") {
			reviewed := toTrimmedSet(t.ReviewedWitnesses)
			for _, w := range t.RequiredWitnesses {
				if wn := strings.TrimSpace(w); wn != "" && !reviewed[wn] {
					addEdge(tNode, "member:"+wn, "pending_witness")
					if isKilledOrAbsent(membersByName, wn) {
						addStall("orphan_witness", tNode, fmt.Sprintf("reported task %q blocked on missing/killed witness @%s", name, wn), 0, "reassign_witness", name, fmt.Sprintf("required witness @%s is killed or absent", wn))
					}
				}
			}
		}
		if sec, stalled := idleSince(t.UpdatedAtUTC, now, stallDur); stalled && len(stallRoots[tNode]) == 0 {
			addStall("stalled_task", tNode, fmt.Sprintf("task %q in status %q idle for %ds (>=%ds)", name, t.Status, sec, stallThresh), sec, "wake_member", firstNonEmpty(t.Assignee, name), fmt.Sprintf("task %q stalled for %ds", name, sec))
		}
	}

	for _, ac := range in.Accords {
		gid := strings.TrimSpace(ac.GateID)
		if gid == "" || !strings.EqualFold(ac.Phase, "open") {
			continue
		}
		aNode := "accord:" + gid
		nodes[aNode] = struct{}{}
		addDeps(aNode, "task:", "accord_evidence", ac.EvidenceTasks, true)
		voted, livePending, killedPending := toTrimmedSet(ac.VotedMembers), 0, 0
		for _, v := range ac.Voters {
			if vn := strings.TrimSpace(v); vn != "" && !voted[vn] {
				addEdge(aNode, "member:"+vn, "accord_voter")
				if isKilledOrAbsent(membersByName, vn) {
					killedPending++
				} else {
					livePending++
				}
			}
		}
		if killedPending > 0 && livePending == 0 {
			addStall("stalled_accord", aNode, fmt.Sprintf("open accord %q has %d remaining voter(s), all killed/absent", gid, killedPending), 0, "resolve_accord", gid, "no live remaining voters on open Accord")
		} else if sec, stalled := idleSince(ac.UpdatedAtUTC, now, stallDur); stalled {
			addStall("stalled_accord", aNode, fmt.Sprintf("open accord %q idle for %ds (>=%ds)", gid, sec, stallThresh), sec, "resolve_accord", gid, fmt.Sprintf("open Accord stalled for %ds", sec))
		}
	}

	for _, ex := range in.ExplicitEdges {
		addEdge(strings.TrimSpace(ex.From), strings.TrimSpace(ex.To), firstNonEmpty(ex.Reason, "explicit"))
	}
	for _, m := range in.Members {
		if name := strings.TrimSpace(m.Name); name != "" && !strings.EqualFold(m.State, "killed") && len(rev["member:"+name]) > 0 {
			if sec, stalled := idleSince(m.LastActiveUTC, now, stallDur); stalled {
				mNode := "member:" + name
				addStall("stalled_member", mNode, fmt.Sprintf("member @%s (%s) blocking %d waiter(s) idle for %ds", name, m.State, len(rev[mNode]), sec), sec, "wake_member", name, fmt.Sprintf("member @%s idle for %ds while blocking dependents", name, sec))
			}
		}
	}

	sortedNodes := slices.Sorted(maps.Keys(nodes))
	for _, n := range sortedNodes {
		slices.SortFunc(adj[n], func(a, b graphEdge) int { return cmp.Or(cmp.Compare(a.to, b.to), cmp.Compare(a.reason, b.reason)) })
	}
	cycles := findCyclesTarjan(sortedNodes, adj)
	for _, c := range cycles {
		actions = append(actions, HealingAction{"break_cycle", c.Nodes[0], "wait-for deadlock cycle detected: " + strings.Join(c.Nodes, " -> ")})
	}
	for rootNode, idxs := range stallRoots {
		if impacted := reverseBFS(rootNode, rev); len(impacted) > 0 {
			for _, idx := range idxs {
				stalls[idx].ImpactedNodes = impacted
			}
		}
	}
	slices.SortFunc(stalls, func(a, b StallFinding) int { return cmp.Or(cmp.Compare(a.Node, b.Node), cmp.Compare(a.Kind, b.Kind)) })
	slices.SortFunc(actions, func(a, b HealingAction) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Target, b.Target))
	})
	return LivenessReport{SwarmID: swarmID, Healthy: len(cycles) == 0 && len(stalls) == 0, NodeCount: len(sortedNodes), EdgeCount: edgeCount, Cycles: cycles, Stalls: stalls, RecommendedActions: actions}
}

func findCyclesTarjan(sortedNodes []string, adj map[string][]graphEdge) []WaitCycle {
	index := 0
	indices, lowlink, onStack := make(map[string]int, len(sortedNodes)), make(map[string]int, len(sortedNodes)), make(map[string]bool, len(sortedNodes))
	var stack []string
	var cycles []WaitCycle
	var visit func(string)
	visit = func(v string) {
		index++
		indices[v], lowlink[v], onStack[v], stack = index, index, true, append(stack, v)
		for _, e := range adj[v] {
			if indices[e.to] == 0 {
				visit(e.to)
				lowlink[v] = min(lowlink[v], lowlink[e.to])
			} else if onStack[e.to] {
				lowlink[v] = min(lowlink[v], indices[e.to])
			}
		}
		if lowlink[v] != indices[v] {
			return
		}
		var comp []string
		for {
			w := stack[len(stack)-1]
			stack, onStack[w], comp = stack[:len(stack)-1], false, append(comp, w)
			if w == v {
				break
			}
		}
		if len(comp) == 1 {
			for _, e := range adj[comp[0]] {
				if e.to == comp[0] {
					cycles = append(cycles, WaitCycle{Nodes: []string{comp[0], comp[0]}, Reasons: []string{e.reason}})
					break
				}
			}
			return
		}
		slices.Sort(comp)
		compSet, reasonSet := toTrimmedSet(comp), make(map[string]struct{})
		for _, u := range comp {
			for _, e := range adj[u] {
				if compSet[e.to] && e.reason != "" {
					reasonSet[e.reason] = struct{}{}
				}
			}
		}
		cycles = append(cycles, WaitCycle{Nodes: comp, Reasons: slices.Sorted(maps.Keys(reasonSet))})
	}
	for _, n := range sortedNodes {
		if indices[n] == 0 {
			visit(n)
		}
	}
	slices.SortFunc(cycles, func(a, b WaitCycle) int { return cmp.Compare(a.Nodes[0], b.Nodes[0]) })
	return cycles
}

func reverseBFS(start string, rev map[string][]string) []string {
	visited := map[string]bool{start: true}
	var impacted []string
	for q := []string{start}; len(q) > 0; q = q[1:] {
		for _, prev := range rev[q[0]] {
			if !visited[prev] {
				visited[prev], impacted, q = true, append(impacted, prev), append(q, prev)
			}
		}
	}
	slices.Sort(impacted)
	return impacted
}

func (e *LivenessDetectorEngine) fetchSwarmProjection(ctx context.Context, client SidecarClient, swarmID string, in *LivenessInput) error {
	resp, err := fetchSwarmState(ctx, client, swarmID)
	if err != nil {
		return err
	}
	for _, t := range resp.Swarm.Tasks {
		in.Tasks = append(in.Tasks, LivenessTaskNode{
			Name: t.Name, Status: t.Status, Assignee: t.Assignee, RequiredWitnesses: t.RequiredWitnesses, OwnedPaths: t.OwnedPaths, ChildSwarmIDs: t.ChildSwarmIDs,
			UpdatedAtUTC: fmtNonZeroUTC(t.UpdatedAt), PendingDepTasks: mapSlice(t.PendingDeps, func(d scDep) string { return d.TaskName }),
			GateDepIDs: mapSlice(t.GateDeps, func(g scGate) string { return g.GateID }), ReviewedWitnesses: mapSlice(t.Reviews, func(r scReview) string { return r.Witness }),
		})
	}
	for _, m := range resp.Swarm.Members {
		in.Members = append(in.Members, LivenessMemberNode{Name: m.Name, Role: m.Role, State: m.State, LastActiveUTC: fmtNonZeroUTC(m.LastActiveAt)})
	}
	for _, ac := range resp.Swarm.Accords {
		in.Accords = append(in.Accords, LivenessAccordNode{
			GateID: ac.GateID, Phase: ac.Phase, Voters: ac.Voters, EvidenceTasks: ac.EvidenceTasks, UpdatedAtUTC: fmtNonZeroUTC(ac.UpdatedAt),
			VotedMembers: mapSlice(ac.Ballots, func(b scBallot) string { return b.Voter }),
		})
	}
	return nil
}

func isKilledOrAbsent(members map[string]LivenessMemberNode, name string) bool {
	m, ok := members[name]
	return !ok || strings.EqualFold(m.State, "killed")
}

func hasFoldStatus(status string, targets ...string) bool {
	return slices.Contains(targets, strings.ToLower(strings.TrimSpace(status)))
}

func toTrimmedSet(items []string) map[string]bool {
	out := make(map[string]bool, len(items))
	for _, it := range items {
		if s := strings.TrimSpace(it); s != "" {
			out[s] = true
		}
	}
	return out
}

func idleSince(ts string, now time.Time, thresh time.Duration) (int64, bool) {
	if upd, ok := parseRFC3339UTC(ts); ok && now.Sub(upd) >= thresh {
		return int64(now.Sub(upd).Seconds()), true
	}
	return 0, false
}

func fmtNonZeroUTC(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
