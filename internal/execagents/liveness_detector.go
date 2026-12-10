package execagents

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const defaultStallThresholdSeconds = 300

// LivenessTaskNode is the minimal deterministic projection of a swarm task
// needed to build the wait-for graph in O(V+E).
type LivenessTaskNode struct {
	Name              string   `json:"name"`
	Status            string   `json:"status"` // pending | ready | waiting_gate | waiting_paths | claimed | reported | accepted | rejected | incomplete | blocked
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

// LivenessMemberNode is the minimal deterministic projection of a swarm member.
type LivenessMemberNode struct {
	Name          string `json:"name"`
	Role          string `json:"role,omitempty"`
	State         string `json:"state"` // working | waiting | killed
	WaitingOnTask string `json:"waiting_on_task,omitempty"`
	LastActiveUTC string `json:"last_active_utc,omitempty"`
}

// LivenessAccordNode is the minimal deterministic projection of an open/terminal Accord.
type LivenessAccordNode struct {
	GateID           string   `json:"gate_id"`
	Phase            string   `json:"phase"` // open | decided | deadlocked | expired
	Voters           []string `json:"voters,omitempty"`
	VotedMembers     []string `json:"voted_members,omitempty"`
	EvidenceTasks    []string `json:"evidence_tasks,omitempty"`
	UpdatedAtUTC     string   `json:"updated_at_utc,omitempty"`
}

// WaitEdge allows callers to pass explicit additional directed wait-for edges (From -> To).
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
	Kind          string   `json:"kind"` // orphan_assignee | orphan_witness | stalled_task | stalled_member | stalled_accord | blocked_by_stall
	Node          string   `json:"node"`
	Detail        string   `json:"detail"`
	StalledSec    int64    `json:"stalled_seconds,omitempty"`
	ImpactedNodes []string `json:"impacted_nodes,omitempty"`
}

// HealingAction recommends one concrete non-destructive recovery action.
type HealingAction struct {
	Kind   string `json:"kind"` // break_cycle | reclaim_task | reassign_witness | wake_member | resolve_accord | escalate_coordinator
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

// LivenessDetectorEngine implements Core-20 Agent "liveness-deadlock-healer" /
// "liveness-detector": an O(V+E) Tarjan SCC cycle and stall/orphan detector.
type LivenessDetectorEngine struct {
	now func() time.Time
}

// NewLivenessDetectorEngine creates a deterministic O(V+E) wait-for detector.
func NewLivenessDetectorEngine() *LivenessDetectorEngine {
	return &LivenessDetectorEngine{
		now: func() time.Time { return time.Now().UTC() },
	}
}

func (e *LivenessDetectorEngine) Name() string { return "liveness-detector" }

func (e *LivenessDetectorEngine) Capabilities() []string {
	return []string{"waitfor_graph", "tarjan_scc_cycles", "orphan_detection", "stall_detection", "healing_recommendations"}
}

func (e *LivenessDetectorEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	var in LivenessInput
	if err := decodePayloadOrPrompt(req, &in); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid liveness-detector payload"}, fmt.Errorf("liveness-detector: parse payload: %w", err)
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID, "default")

	if in.FetchFromSidecar && client != nil && swarmID != "default" {
		if err := e.fetchSwarmProjection(ctx, client, swarmID, &in); err != nil {
			return TurnResponse{Action: "error", Summary: "failed to fetch swarm snapshot"}, err
		}
	}

	now := e.now().UTC()
	if ts := strings.TrimSpace(in.NowUTC); ts != "" {
		parsed, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return TurnResponse{Action: "error", Summary: "invalid now_utc"}, fmt.Errorf("liveness-detector: invalid now_utc: %w", err)
		}
		now = parsed.UTC()
	}

	rep := AnalyzeWaitForGraph(swarmID, in, now)
	mcpCalls := 0

	if in.EmitAdvisory && !rep.Healthy && client != nil && swarmID != "default" {
		var lines []string
		for _, c := range rep.Cycles {
			lines = append(lines, "CYCLE: "+strings.Join(c.Nodes, " -> "))
		}
		for _, s := range rep.Stalls {
			lines = append(lines, fmt.Sprintf("STALL[%s] %s: %s", s.Kind, s.Node, s.Detail))
		}
		_, err := client.CallMCP(ctx, "nex_blackboard_put", map[string]any{
			"swarm_id":       swarmID,
			"kind":           "hazard",
			"domain":         "liveness",
			"title":          fmt.Sprintf("Liveness hazard: %d cycle(s), %d stall(s)", len(rep.Cycles), len(rep.Stalls)),
			"body":           strings.Join(lines, "\n"),
			"notify_channel": "hazards",
		})
		if err == nil {
			mcpCalls++
			rep.AdvisoryPosted = true
		}
	}

	action := "healthy"
	if !rep.Healthy {
		if len(rep.Cycles) > 0 {
			action = "deadlock_detected"
		} else {
			action = "stall_detected"
		}
	}
	summary := fmt.Sprintf("liveness-detector %s on %s: V=%d E=%d cycles=%d stalls=%d actions=%d",
		action, swarmID, rep.NodeCount, rep.EdgeCount, len(rep.Cycles), len(rep.Stalls), len(rep.RecommendedActions))
	return TurnResponse{
		Action:   action,
		Summary:  summary,
		Data:     rep,
		MCPCalls: mcpCalls,
	}, nil
}

type graphEdge struct {
	to     string
	reason string
}

// AnalyzeWaitForGraph constructs the wait-for graph and executes O(V+E) Tarjan
// SCC cycle detection, orphan/stall analysis, and reverse-BFS impact propagation.
func AnalyzeWaitForGraph(swarmID string, in LivenessInput, now time.Time) LivenessReport {
	stallThreshold := in.StallThresholdSeconds
	if stallThreshold <= 0 {
		stallThreshold = defaultStallThresholdSeconds
	}
	stallDur := time.Duration(stallThreshold) * time.Second

	adj := make(map[string][]graphEdge)
	rev := make(map[string][]string)
	nodes := make(map[string]struct{})
	edgeCount := 0

	addNode := func(id string) {
		if id != "" {
			nodes[id] = struct{}{}
		}
	}
	addEdge := func(from, to, reason string) {
		if from == "" || to == "" {
			return
		}
		addNode(from)
		addNode(to)
		adj[from] = append(adj[from], graphEdge{to: to, reason: reason})
		rev[to] = append(rev[to], from)
		edgeCount++
	}

	membersByName := make(map[string]LivenessMemberNode, len(in.Members))
	for _, m := range in.Members {
		name := strings.TrimSpace(m.Name)
		if name == "" {
			continue
		}
		membersByName[name] = m
		mNode := "member:" + name
		addNode(mNode)
		if wt := strings.TrimSpace(m.WaitingOnTask); wt != "" {
			addEdge(mNode, "task:"+wt, "member_waiting")
		}
	}

	tasksByName := make(map[string]LivenessTaskNode, len(in.Tasks))
	activePathHolders := make(map[string][]string) // normalized path -> active holder task names
	for _, t := range in.Tasks {
		name := strings.TrimSpace(t.Name)
		if name == "" {
			continue
		}
		tasksByName[name] = t
		if isActivePathHolderStatus(t.Status) {
			for _, p := range t.OwnedPaths {
				if clean := strings.TrimSpace(p); clean != "" {
					activePathHolders[clean] = append(activePathHolders[clean], name)
				}
			}
		}
	}

	var stalls []StallFinding
	var actions []HealingAction
	stallRootNodes := make(map[string][]int) // node -> indices in stalls

	for _, t := range in.Tasks {
		name := strings.TrimSpace(t.Name)
		if name == "" || isTerminalTaskStatus(t.Status) {
			continue
		}
		tNode := "task:" + name
		addNode(tNode)

		for _, dep := range t.PendingDepTasks {
			if d := strings.TrimSpace(dep); d != "" {
				if dt, ok := tasksByName[d]; !ok || !isTerminalTaskStatus(dt.Status) {
					addEdge(tNode, "task:"+d, "task_dep")
				}
			}
		}
		for _, g := range t.GateDepIDs {
			if gid := strings.TrimSpace(g); gid != "" {
				addEdge(tNode, "accord:"+gid, "gate_dep")
			}
		}
		for _, blocker := range t.BlockedByTasks {
			if b := strings.TrimSpace(blocker); b != "" {
				addEdge(tNode, "task:"+b, "path_lease")
			}
		}
		if strings.EqualFold(t.Status, "waiting_paths") && len(t.BlockedByTasks) == 0 {
			for _, p := range t.OwnedPaths {
				for _, holder := range activePathHolders[strings.TrimSpace(p)] {
					if holder != name {
						addEdge(tNode, "task:"+holder, "path_lease")
					}
				}
			}
		}
		for _, csid := range t.ChildSwarmIDs {
			if c := strings.TrimSpace(csid); c != "" {
				addEdge(tNode, "swarm:"+c, "child_swarm")
			}
		}

		// Active/claimed task waiting on assignee.
		if strings.EqualFold(t.Status, "claimed") || strings.EqualFold(t.Status, "active") {
			if assignee := strings.TrimSpace(t.Assignee); assignee != "" {
				addEdge(tNode, "member:"+assignee, "assigned_worker")
				m, exists := membersByName[assignee]
				if !exists || strings.EqualFold(m.State, "killed") {
					idx := len(stalls)
					stalls = append(stalls, StallFinding{
						Kind:   "orphan_assignee",
						Node:   tNode,
						Detail: fmt.Sprintf("active task %q assigned to missing/killed member @%s", name, assignee),
					})
					stallRootNodes[tNode] = append(stallRootNodes[tNode], idx)
					actions = append(actions, HealingAction{
						Kind:   "reclaim_task",
						Target: name,
						Reason: fmt.Sprintf("assignee @%s is killed or absent", assignee),
					})
				}
			}
		}

		// Reported task waiting on unreviewed required witnesses.
		if strings.EqualFold(t.Status, "reported") {
			reviewed := make(map[string]bool, len(t.ReviewedWitnesses))
			for _, w := range t.ReviewedWitnesses {
				reviewed[strings.TrimSpace(w)] = true
			}
			for _, w := range t.RequiredWitnesses {
				wn := strings.TrimSpace(w)
				if wn == "" || reviewed[wn] {
					continue
				}
				addEdge(tNode, "member:"+wn, "pending_witness")
				m, exists := membersByName[wn]
				if !exists || strings.EqualFold(m.State, "killed") {
					idx := len(stalls)
					stalls = append(stalls, StallFinding{
						Kind:   "orphan_witness",
						Node:   tNode,
						Detail: fmt.Sprintf("reported task %q blocked on missing/killed witness @%s", name, wn),
					})
					stallRootNodes[tNode] = append(stallRootNodes[tNode], idx)
					actions = append(actions, HealingAction{
						Kind:   "reassign_witness",
						Target: name,
						Reason: fmt.Sprintf("required witness @%s is killed or absent", wn),
					})
				}
			}
		}

		// Time-based stall detection on non-terminal tasks.
		if ts := strings.TrimSpace(t.UpdatedAtUTC); ts != "" {
			if upd, err := time.Parse(time.RFC3339, ts); err == nil {
				if idle := now.Sub(upd); idle >= stallDur {
					if len(stallRootNodes[tNode]) == 0 {
						idx := len(stalls)
						stalls = append(stalls, StallFinding{
							Kind:       "stalled_task",
							Node:       tNode,
							Detail:     fmt.Sprintf("task %q in status %q idle for %ds (>=%ds)", name, t.Status, int64(idle.Seconds()), stallThreshold),
							StalledSec: int64(idle.Seconds()),
						})
						stallRootNodes[tNode] = append(stallRootNodes[tNode], idx)
						actions = append(actions, HealingAction{
							Kind:   "wake_member",
							Target: firstNonEmpty(t.Assignee, name),
							Reason: fmt.Sprintf("task %q stalled for %ds", name, int64(idle.Seconds())),
						})
					}
				}
			}
		}
	}

	// Open Accords waiting on evidence tasks and voters.
	for _, ac := range in.Accords {
		gid := strings.TrimSpace(ac.GateID)
		if gid == "" || !strings.EqualFold(ac.Phase, "open") {
			continue
		}
		aNode := "accord:" + gid
		addNode(aNode)
		for _, et := range ac.EvidenceTasks {
			if eName := strings.TrimSpace(et); eName != "" {
				if t, ok := tasksByName[eName]; !ok || !isTerminalTaskStatus(t.Status) {
					addEdge(aNode, "task:"+eName, "accord_evidence")
				}
			}
		}
		voted := make(map[string]bool, len(ac.VotedMembers))
		for _, v := range ac.VotedMembers {
			voted[strings.TrimSpace(v)] = true
		}
		livePendingVoters := 0
		killedPendingVoters := 0
		for _, v := range ac.Voters {
			vn := strings.TrimSpace(v)
			if vn == "" || voted[vn] {
				continue
			}
			addEdge(aNode, "member:"+vn, "accord_voter")
			if m, ok := membersByName[vn]; !ok || strings.EqualFold(m.State, "killed") {
				killedPendingVoters++
			} else {
				livePendingVoters++
			}
		}
		if killedPendingVoters > 0 && livePendingVoters == 0 {
			idx := len(stalls)
			stalls = append(stalls, StallFinding{
				Kind:   "stalled_accord",
				Node:   aNode,
				Detail: fmt.Sprintf("open accord %q has %d remaining voter(s), all killed/absent", gid, killedPendingVoters),
			})
			stallRootNodes[aNode] = append(stallRootNodes[aNode], idx)
			actions = append(actions, HealingAction{
				Kind:   "resolve_accord",
				Target: gid,
				Reason: "no live remaining voters on open Accord",
			})
		} else if ts := strings.TrimSpace(ac.UpdatedAtUTC); ts != "" {
			if upd, err := time.Parse(time.RFC3339, ts); err == nil {
				if idle := now.Sub(upd); idle >= stallDur {
					idx := len(stalls)
					stalls = append(stalls, StallFinding{
						Kind:       "stalled_accord",
						Node:       aNode,
						Detail:     fmt.Sprintf("open accord %q idle for %ds (>=%ds)", gid, int64(idle.Seconds()), stallThreshold),
						StalledSec: int64(idle.Seconds()),
					})
					stallRootNodes[aNode] = append(stallRootNodes[aNode], idx)
					actions = append(actions, HealingAction{
						Kind:   "resolve_accord",
						Target: gid,
						Reason: fmt.Sprintf("open Accord stalled for %ds", int64(idle.Seconds())),
					})
				}
			}
		}
	}

	// Explicit wait edges (added before member stall checks so explicit incoming waits count).
	for _, ex := range in.ExplicitEdges {
		addEdge(strings.TrimSpace(ex.From), strings.TrimSpace(ex.To), firstNonEmpty(ex.Reason, "explicit"))
	}

	// Member inactivity stall checks (only for non-killed members that have incoming waits).
	for _, m := range in.Members {
		name := strings.TrimSpace(m.Name)
		if name == "" || strings.EqualFold(m.State, "killed") {
			continue
		}
		mNode := "member:" + name
		if len(rev[mNode]) == 0 {
			continue
		}
		if ts := strings.TrimSpace(m.LastActiveUTC); ts != "" {
			if la, err := time.Parse(time.RFC3339, ts); err == nil {
				if idle := now.Sub(la); idle >= stallDur {
					idx := len(stalls)
					stalls = append(stalls, StallFinding{
						Kind:       "stalled_member",
						Node:       mNode,
						Detail:     fmt.Sprintf("member @%s (%s) blocking %d waiter(s) idle for %ds", name, m.State, len(rev[mNode]), int64(idle.Seconds())),
						StalledSec: int64(idle.Seconds()),
					})
					stallRootNodes[mNode] = append(stallRootNodes[mNode], idx)
					actions = append(actions, HealingAction{
						Kind:   "wake_member",
						Target: name,
						Reason: fmt.Sprintf("member @%s idle for %ds while blocking dependents", name, int64(idle.Seconds())),
					})
				}
			}
		}
	}

	// Sort node list and adjacency lists for 100% deterministic Tarjan SCC traversal.
	sortedNodes := make([]string, 0, len(nodes))
	for n := range nodes {
		sortedNodes = append(sortedNodes, n)
	}
	sort.Strings(sortedNodes)
	for _, n := range sortedNodes {
		edges := adj[n]
		sort.Slice(edges, func(i, j int) bool {
			if edges[i].to != edges[j].to {
				return edges[i].to < edges[j].to
			}
			return edges[i].reason < edges[j].reason
		})
		adj[n] = edges
	}

	// O(V+E) Tarjan's Strongly Connected Components to find all wait-for cycles.
	cycles := findCyclesTarjan(sortedNodes, adj)
	for _, c := range cycles {
		actions = append(actions, HealingAction{
			Kind:   "break_cycle",
			Target: c.Nodes[0],
			Reason: fmt.Sprintf("wait-for deadlock cycle detected: %s", strings.Join(c.Nodes, " -> ")),
		})
	}

	// O(V+E) reverse-BFS propagation to identify all nodes transitively blocked by each stall root.
	for rootNode, indices := range stallRootNodes {
		impacted := reverseBFS(rootNode, rev)
		if len(impacted) > 0 {
			for _, stallIdx := range indices {
				stalls[stallIdx].ImpactedNodes = impacted
			}
		}
	}

	sort.Slice(stalls, func(i, j int) bool {
		if stalls[i].Node != stalls[j].Node {
			return stalls[i].Node < stalls[j].Node
		}
		return stalls[i].Kind < stalls[j].Kind
	})
	sort.Slice(actions, func(i, j int) bool {
		if actions[i].Kind != actions[j].Kind {
			return actions[i].Kind < actions[j].Kind
		}
		return actions[i].Target < actions[j].Target
	})

	return LivenessReport{
		SwarmID:            swarmID,
		Healthy:            len(cycles) == 0 && len(stalls) == 0,
		NodeCount:          len(sortedNodes),
		EdgeCount:          edgeCount,
		Cycles:             cycles,
		Stalls:             stalls,
		RecommendedActions: actions,
	}
}

// findCyclesTarjan runs iterative/recursive Tarjan SCC in O(V+E) and returns
// every cycle (SCC of size >= 2 or self-loop u -> u) in deterministic order.
func findCyclesTarjan(sortedNodes []string, adj map[string][]graphEdge) []WaitCycle {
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
			w := e.to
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

	var cycles []WaitCycle
	for _, comp := range sccs {
		if len(comp) == 1 {
			// Check for self-loop u -> u.
			u := comp[0]
			for _, e := range adj[u] {
				if e.to == u {
					cycles = append(cycles, WaitCycle{
						Nodes:   []string{u, u},
						Reasons: []string{e.reason},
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
				if compSet[e.to] && e.reason != "" {
					reasonSet[e.reason] = struct{}{}
				}
			}
		}
		reasons := make([]string, 0, len(reasonSet))
		for r := range reasonSet {
			reasons = append(reasons, r)
		}
		sort.Strings(reasons)
		cycles = append(cycles, WaitCycle{
			Nodes:   comp,
			Reasons: reasons,
		})
	}

	sort.Slice(cycles, func(i, j int) bool {
		return cycles[i].Nodes[0] < cycles[j].Nodes[0]
	})
	return cycles
}

func reverseBFS(start string, rev map[string][]string) []string {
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

func (e *LivenessDetectorEngine) fetchSwarmProjection(ctx context.Context, client SidecarClient, swarmID string, in *LivenessInput) error {
	var resp struct {
		Swarm struct {
			Tasks map[string]struct {
				Name              string   `json:"name"`
				Status            string   `json:"status"`
				Assignee          string   `json:"assignee"`
				RequiredWitnesses []string `json:"required_witnesses"`
				OwnedPaths        []string `json:"owned_paths"`
				ChildSwarmIDs     []string `json:"child_swarm_ids"`
				PendingDeps       []struct {
					TaskName string `json:"task_name"`
				} `json:"pending_deps"`
				GateDeps []struct {
					GateID string `json:"gate_id"`
				} `json:"gate_deps"`
				Reviews []struct {
					Witness string `json:"witness"`
				} `json:"reviews"`
				UpdatedAt time.Time `json:"updated_at"`
			} `json:"tasks"`
			Members map[string]struct {
				Name         string    `json:"name"`
				Role         string    `json:"role"`
				State        string    `json:"state"`
				LastActiveAt time.Time `json:"last_active_at"`
			} `json:"members"`
			Accords map[string]struct {
				GateID        string   `json:"gate_id"`
				Phase         string   `json:"phase"`
				Voters        []string `json:"voters"`
				EvidenceTasks []string `json:"evidence_tasks"`
				Ballots       []struct {
					Voter string `json:"voter"`
				} `json:"ballots"`
				UpdatedAt time.Time `json:"updated_at"`
			} `json:"accords"`
		} `json:"swarm"`
	}
	if err := client.GetJSON(ctx, "/api/swarms/"+url.PathEscape(swarmID), &resp); err != nil {
		return err
	}
	snap := resp.Swarm
	for _, t := range snap.Tasks {
		tn := LivenessTaskNode{
			Name:              t.Name,
			Status:            t.Status,
			Assignee:          t.Assignee,
			RequiredWitnesses: t.RequiredWitnesses,
			OwnedPaths:        t.OwnedPaths,
			ChildSwarmIDs:     t.ChildSwarmIDs,
		}
		for _, d := range t.PendingDeps {
			tn.PendingDepTasks = append(tn.PendingDepTasks, d.TaskName)
		}
		for _, g := range t.GateDeps {
			tn.GateDepIDs = append(tn.GateDepIDs, g.GateID)
		}
		for _, r := range t.Reviews {
			tn.ReviewedWitnesses = append(tn.ReviewedWitnesses, r.Witness)
		}
		if !t.UpdatedAt.IsZero() {
			tn.UpdatedAtUTC = t.UpdatedAt.UTC().Format(time.RFC3339)
		}
		in.Tasks = append(in.Tasks, tn)
	}
	for _, m := range snap.Members {
		mn := LivenessMemberNode{
			Name:  m.Name,
			Role:  m.Role,
			State: m.State,
		}
		if !m.LastActiveAt.IsZero() {
			mn.LastActiveUTC = m.LastActiveAt.UTC().Format(time.RFC3339)
		}
		in.Members = append(in.Members, mn)
	}
	for _, ac := range snap.Accords {
		an := LivenessAccordNode{
			GateID:        ac.GateID,
			Phase:         ac.Phase,
			Voters:        ac.Voters,
			EvidenceTasks: ac.EvidenceTasks,
		}
		for _, b := range ac.Ballots {
			an.VotedMembers = append(an.VotedMembers, b.Voter)
		}
		if !ac.UpdatedAt.IsZero() {
			an.UpdatedAtUTC = ac.UpdatedAt.UTC().Format(time.RFC3339)
		}
		in.Accords = append(in.Accords, an)
	}
	return nil
}

func isTerminalTaskStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "accepted", "rejected", "incomplete", "cancelled", "pruned":
		return true
	default:
		return false
	}
}

func isActivePathHolderStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "claimed", "active", "reported", "reviewed":
		return true
	default:
		return false
	}
}
