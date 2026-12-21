package server

import (
	"cmp"
	"maps"
	"math"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	wsGraphLinkBus     = "bus"
	wsGraphLinkOverlap = "overlap"
	wsGraphLinkLineage = "lineage"

	wsEventCompactionBoundary = "compaction_boundary"

	maxWorkspaceGraphEvents = 2000
	workspaceEventsPageSize = 500
	maxLinkBodyRunes        = 240
)

// WorkspaceGraphResponse is the normalized multi-swarm workspace topology payload
// returned by GET /api/workspaces/graph.
type WorkspaceGraphResponse struct {
	WSKey         string                  `json:"ws_key"`
	RepoName      string                  `json:"repo_name"`
	Branch        string                  `json:"branch"`
	HeadSHA       string                  `json:"head_sha"`
	Version       uint64                  `json:"version"`
	BusSeq        uint64                  `json:"bus_seq"`
	DirtyUnmerged bool                    `json:"dirty_unmerged"`
	GeneratedAt   time.Time               `json:"generated_at"`
	Swarms        []WorkspaceGraphSwarm   `json:"swarms"`
	Solos         []WorkspaceGraphSolo    `json:"solos"`
	Remotes       []WorkspaceGraphRemote  `json:"remotes"`
	Links         []WorkspaceGraphLink    `json:"links"`
	Overlaps      []WorkspaceGraphOverlap `json:"overlaps"`
}

// WorkspaceGraphSwarm describes one active swarm and its internal task DAG.
type WorkspaceGraphSwarm struct {
	SwarmID          string               `json:"swarm_id"`
	ParentSwarmID    string               `json:"parent_swarm_id"`
	Title            string               `json:"title"`
	Goal             string               `json:"goal"`
	Status           string               `json:"status"`
	Branch           string               `json:"branch"`
	IsolatedWorktree bool                 `json:"isolated_worktree"`
	ActiveAgents     int                  `json:"active_agents"`
	TotalAgents      int                  `json:"total_agents"`
	EffectivePct     int                  `json:"effective_pct"`
	DoneTasks        int                  `json:"done_tasks"`
	TotalTasks       int                  `json:"total_tasks"`
	TotalTokens      uint64               `json:"total_tokens"`
	DominantModel    string               `json:"dominant_model"`
	ElementKey       string               `json:"element_key"`
	UpdatedAt        time.Time            `json:"updated_at"`
	Nodes            []WorkspaceGraphNode `json:"nodes"`
	Edges            []WorkspaceGraphEdge `json:"edges"`
}

// WorkspaceGraphNode represents a task inside a swarm DAG with topological wave depth.
type WorkspaceGraphNode struct {
	Name       string   `json:"name"`
	Label      string   `json:"label"`
	Status     string   `json:"status"`
	Assignee   string   `json:"assignee"`
	Host       string   `json:"host"`
	Wave       int      `json:"wave"`
	DependsOn  []string `json:"depends_on"`
	Generation uint64   `json:"generation"`
	OwnedPaths []string `json:"owned_paths"`
}

// WorkspaceGraphEdge represents a directed task dependency edge within a swarm.
type WorkspaceGraphEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// WorkspaceGraphSolo summarizes an active solo editor/agent session in the workspace.
type WorkspaceGraphSolo struct {
	SessionID    string   `json:"session_id"`
	ConvID       string   `json:"conv_id"`
	Label        string   `json:"label"`
	Branch       string   `json:"branch"`
	Goal         string   `json:"goal"`
	ClaimedPaths []string `json:"claimed_paths"`
}

// WorkspaceGraphRemote summarizes a remote Comlink workspace peer session.
type WorkspaceGraphRemote struct {
	SessionID     string `json:"session_id"`
	FullSessionID string `json:"full_session_id"`
	PeerPrefix    string `json:"peer_prefix"`
	HostLabel     string `json:"host_label"`
	Title         string `json:"title"`
	Branch        string `json:"branch"`
	Kind          string `json:"kind"`
}

// WorkspaceGraphLink represents a cross-peer bus, overlap, or lineage relationship.
type WorkspaceGraphLink struct {
	From   string   `json:"from"`
	To     string   `json:"to"`
	Kind   string   `json:"kind"`
	Intent string   `json:"intent,omitempty"`
	Label  string   `json:"label,omitempty"`
	Paths  []string `json:"paths,omitempty"`
	Seq    uint64   `json:"seq,omitempty"`
	Body   string   `json:"body,omitempty"`
}

// WorkspaceGraphOverlap summarizes a deduplicated path overlap across workspace owners.
type WorkspaceGraphOverlap struct {
	Path   string   `json:"path"`
	Owners []string `json:"owners"`
	Seq    uint64   `json:"seq"`
	Body   string   `json:"body"`
}

func (s *Server) handleWorkspaceGraph(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	rawWS := queryFirst(q, "ws", "ws_key")
	swarmHint := queryFirst(q, "swarm_id", "swarm")

	if s.cfg.Swarms == nil {
		var emptyRep *swarm.WorkspaceStatusReport
		if rawWS != "" {
			norm := activeconv.NormalizeWorkspaceKey(rawWS)
			emptyRep = &swarm.WorkspaceStatusReport{WSKey: cmp.Or(norm, rawWS)}
		}
		writeJSON(w, http.StatusOK, buildWorkspaceGraphSnapshot(emptyRep, nil, nil))
		return
	}

	var report *swarm.WorkspaceStatusReport
	if rawWS != "" {
		rep, err := s.cfg.Swarms.WorkspaceStatus(r.Context(), swarm.WorkspaceStatusRequest{WSKey: rawWS})
		if err != nil {
			logIfDiskError("workspace_graph_status", err)
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		report = rep
	} else {
		workspaces, err := s.cfg.Swarms.ListActiveWorkspaces(r.Context())
		if err != nil {
			logIfDiskError("workspace_graph_list", err)
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		report = selectGraphWorkspaceReport(workspaces, swarmHint)
		if report == nil && swarmHint != "" {
			if snap, ok := s.cfg.Swarms.GetSwarmReadOnly(swarmHint); ok && snap != nil && len(snap.WorkspaceURIs) > 0 {
				if rep, sErr := s.cfg.Swarms.WorkspaceStatus(r.Context(), swarm.WorkspaceStatusRequest{WorkspaceURIs: snap.WorkspaceURIs}); sErr == nil {
					report = rep
				}
			}
		}
	}

	if report == nil {
		writeJSON(w, http.StatusOK, buildWorkspaceGraphSnapshot(nil, nil, nil))
		return
	}

	events := readWorkspaceGraphEvents(s.cfg.Swarms, report.WSKey)
	snapshots := collectWorkspaceSwarmSnapshots(s.cfg.Swarms, report)
	resp := buildWorkspaceGraphSnapshot(report, events, snapshots)
	enrichWorkspaceGraphTokens(s.cfg.Swarms, &resp, snapshots)
	writeJSON(w, http.StatusOK, resp)
}

func selectGraphWorkspaceReport(workspaces []*swarm.WorkspaceStatusReport, swarmHint string) *swarm.WorkspaceStatusReport {
	if len(workspaces) == 0 {
		return nil
	}
	if swarmHint != "" {
		for _, rep := range workspaces {
			if rep == nil {
				continue
			}
			for _, p := range rep.Swarms {
				if p.SwarmID == swarmHint {
					return rep
				}
			}
		}
	}
	best := workspaces[0]
	score := func(rep *swarm.WorkspaceStatusReport) int {
		if rep == nil {
			return -1
		}
		return len(rep.Swarms)*100 + len(rep.Solos)*10 + len(rep.Remotes)
	}
	for _, rep := range workspaces[1:] {
		if rep == nil {
			continue
		}
		sb, sr := score(best), score(rep)
		if sr > sb || (sr == sb && rep.UpdatedAt.After(best.UpdatedAt)) {
			best = rep
		}
	}
	return best
}

func readWorkspaceGraphEvents(m *swarm.Manager, wsKey string) []swarm.WorkspaceEvent {
	if m == nil || strings.TrimSpace(wsKey) == "" {
		return nil
	}
	var all []swarm.WorkspaceEvent
	var sinceSeq uint64
	maxPages := maxWorkspaceGraphEvents / workspaceEventsPageSize
	for range maxPages {
		res, err := m.WorkspaceRead(swarm.WorkspaceReadRequest{
			WSKey:    wsKey,
			SinceSeq: sinceSeq,
			Limit:    workspaceEventsPageSize,
		})
		if err != nil || res == nil || len(res.Events) == 0 {
			break
		}
		all = append(all, res.Events...)
		if len(res.Events) < workspaceEventsPageSize || res.NextSinceSeq <= sinceSeq {
			break
		}
		sinceSeq = res.NextSinceSeq
	}
	return all
}

func collectWorkspaceSwarmSnapshots(m *swarm.Manager, report *swarm.WorkspaceStatusReport) map[string]*swarm.SwarmSnapshot {
	out := make(map[string]*swarm.SwarmSnapshot)
	if m == nil {
		return out
	}
	if report != nil {
		for _, peer := range report.Swarms {
			if peer.SwarmID == "" {
				continue
			}
			if snap, ok := m.GetSwarmReadOnly(peer.SwarmID); ok && snap != nil {
				out[peer.SwarmID] = snap
			}
		}
	}
	wsKey := ""
	if report != nil {
		wsKey = activeconv.NormalizeWorkspaceKey(report.WSKey)
	}
	if wsKey == "" {
		return out
	}
	for _, sum := range m.ListSwarmSummaries() {
		if sum.Status != swarm.SwarmStatusActive || sum.SwarmID == "" {
			continue
		}
		if _, exists := out[sum.SwarmID]; exists {
			continue
		}
		if snap, ok := m.GetSwarmReadOnly(sum.SwarmID); ok && snap != nil && snap.Status == swarm.SwarmStatusActive && snapshotMatchesWSKey(snap, wsKey) {
			out[sum.SwarmID] = snap
		}
	}
	return out
}

func enrichWorkspaceGraphTokens(m *swarm.Manager, resp *WorkspaceGraphResponse, snapshots map[string]*swarm.SwarmSnapshot) {
	if m == nil || resp == nil {
		return
	}
	tracker := m.UsageTracker()
	if tracker == nil {
		return
	}
	for i := range resp.Swarms {
		sw := &resp.Swarms[i]
		snap := snapshots[sw.SwarmID]
		if snap == nil {
			continue
		}
		best := sw.TotalTokens
		cacheKey := "swarm:" + snap.SwarmID + ":" + snap.Status
		if rep, hit := tracker.GetCachedReport(cacheKey); hit {
			tot := uint64(max(rep.Total.InputTokens, int64(0))) + uint64(max(rep.Total.OutputTokens, int64(0)))
			best = max(best, tot)
		}
		convIDs := collectOwnSwarmConvIDs(snap)
		if len(convIDs) > 0 {
			best = max(best, tracker.TotalTokensForConvs(convIDs))
		}
		sw.TotalTokens = best
	}
}

func collectOwnSwarmConvIDs(snap *swarm.SwarmSnapshot) []string {
	if snap == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(snap.Members)+2)
	var out []string
	add := func(cid string) {
		if cid = strings.TrimSpace(cid); cid != "" {
			if _, dup := seen[cid]; !dup {
				seen[cid] = struct{}{}
				out = append(out, cid)
			}
		}
	}
	add(snap.CoordinatorConvID)
	add(snap.SupervisorConvID)
	for _, mem := range snap.Members {
		if mem != nil {
			add(mem.ConversationID)
		}
	}
	return out
}

// buildWorkspaceGraphSnapshot builds a normalized, non-null WorkspaceGraphResponse
// from a workspace status report, workspace bus events, and live swarm snapshots.
func buildWorkspaceGraphSnapshot(report *swarm.WorkspaceStatusReport, events []swarm.WorkspaceEvent, snapshots map[string]*swarm.SwarmSnapshot) WorkspaceGraphResponse {
	resp := WorkspaceGraphResponse{
		GeneratedAt: time.Now().UTC(),
		Swarms:      []WorkspaceGraphSwarm{},
		Solos:       []WorkspaceGraphSolo{},
		Remotes:     []WorkspaceGraphRemote{},
		Links:       []WorkspaceGraphLink{},
		Overlaps:    []WorkspaceGraphOverlap{},
	}
	if report != nil {
		resp.WSKey = cmp.Or(activeconv.NormalizeWorkspaceKey(report.WSKey), strings.TrimSpace(report.WSKey))
		resp.RepoName = deriveWorkspaceRepoName(resp.WSKey, report.GitCommonDir)
		resp.Branch = strings.TrimSpace(report.Branch)
		resp.HeadSHA = strings.TrimSpace(report.HeadSHA)
		resp.Version = report.Version
		resp.BusSeq = report.BusSeq
		resp.DirtyUnmerged = report.DirtyUnmerged
	}

	resp.Swarms = buildGraphSwarms(report, resp.WSKey, snapshots)
	resp.Solos = buildGraphSolos(report)
	resp.Remotes = buildGraphRemotes(report)

	resolver := newWorkspacePeerResolver(resp.Swarms, resp.Solos, resp.Remotes)
	links, overlaps := buildGraphLinksAndOverlaps(resp.Swarms, snapshots, report, events, resolver)
	resp.Links = links
	resp.Overlaps = overlaps
	return resp
}

func deriveWorkspaceRepoName(wsKey, gitCommonDir string) string {
	if gcd := strings.TrimSpace(gitCommonDir); gcd != "" {
		cleanGCD := filepath.Clean(gcd)
		if filepath.Base(cleanGCD) == ".git" {
			base := filepath.Base(filepath.Dir(cleanGCD))
			if base != "" && base != "." && base != string(filepath.Separator) {
				return base
			}
		}
	}
	if wsKey == "" {
		return ""
	}
	base := filepath.Base(filepath.Clean(wsKey))
	if base == "" || base == "." || base == string(filepath.Separator) {
		return ""
	}
	return base
}

func snapshotMatchesWSKey(snap *swarm.SwarmSnapshot, wsKey string) bool {
	if snap == nil {
		return false
	}
	if wsKey == "" {
		return true
	}
	for _, rawURI := range snap.WorkspaceURIs {
		if activeconv.NormalizeWorkspaceKey(rawURI) == wsKey {
			return true
		}
	}
	for _, mem := range snap.Members {
		if mem != nil && mem.Worktree != nil {
			if activeconv.NormalizeWorkspaceKey(mem.Worktree.RepoRoot) == wsKey || activeconv.NormalizeWorkspaceKey(mem.Worktree.Path) == wsKey {
				return true
			}
		}
	}
	return false
}

func buildGraphSwarms(report *swarm.WorkspaceStatusReport, wsKey string, snapshots map[string]*swarm.SwarmSnapshot) []WorkspaceGraphSwarm {
	out := []WorkspaceGraphSwarm{}
	seen := make(map[string]bool)

	if report != nil {
		for _, peer := range report.Swarms {
			sid := strings.TrimSpace(peer.SwarmID)
			if sid == "" || seen[sid] {
				continue
			}
			snap := snapshots[sid]
			if snap != nil && snap.Status != "" && snap.Status != swarm.SwarmStatusActive {
				continue
			}
			seen[sid] = true
			pCopy := peer
			out = append(out, buildSingleGraphSwarm(wsKey, report.Branch, report.UpdatedAt, &pCopy, snap))
		}
	}

	if len(snapshots) > 0 {
		for _, sid := range slices.Sorted(maps.Keys(snapshots)) {
			if seen[sid] {
				continue
			}
			snap := snapshots[sid]
			if snap == nil || snap.Status != swarm.SwarmStatusActive {
				continue
			}
			if !snapshotMatchesWSKey(snap, wsKey) {
				continue
			}
			seen[sid] = true
			var branch string
			var updatedAt time.Time
			if report != nil {
				branch, updatedAt = report.Branch, report.UpdatedAt
			}
			out = append(out, buildSingleGraphSwarm(wsKey, branch, updatedAt, nil, snap))
		}
	}

	return out
}

func buildSingleGraphSwarm(wsKey, reportBranch string, reportUpdatedAt time.Time, peer *swarm.WorkspaceSwarmPeer, snap *swarm.SwarmSnapshot) WorkspaceGraphSwarm {
	var swarmID, parentID, title, goal, status, branch string
	var isolatedWT bool
	var activeAgents, totalAgents, effectivePct, doneTasks, totalTasks int
	var totalTokens uint64
	var updatedAt time.Time

	if peer != nil {
		swarmID = strings.TrimSpace(peer.SwarmID)
		title = strings.TrimSpace(peer.Title)
		goal = strings.TrimSpace(peer.Goal)
		status = swarm.SwarmStatusActive
		branch = strings.TrimSpace(peer.Branch)
		isolatedWT = peer.IsolatedWorktree
		activeAgents = max(peer.ActiveMembers, 0)
		totalAgents = activeAgents
		totalTasks = max(peer.ActiveTasks, 0)
		if peer.RootSwarmID != "" && peer.RootSwarmID != swarmID {
			parentID = peer.RootSwarmID
		}
	}

	nodes := []WorkspaceGraphNode{}
	edges := []WorkspaceGraphEdge{}
	dominantModel, elementKey := "", ""

	if snap != nil {
		swarmID = cmp.Or(strings.TrimSpace(snap.SwarmID), swarmID)
		if snap.Lineage != nil {
			parentID = strings.TrimSpace(snap.Lineage.ParentSwarmID)
		} else {
			parentID = ""
		}
		title = cmp.Or(strings.TrimSpace(snap.Title), title)
		goal = cmp.Or(strings.TrimSpace(snap.GoalPurpose), goal)
		status = cmp.Or(strings.TrimSpace(snap.Status), status, swarm.SwarmStatusActive)

		if peer == nil {
			isolatedWT = isIsolatedSnapshotWorktree(snap, wsKey)
		}
		if branch == "" {
			branch = resolveSwarmBranch(snap, reportBranch, isolatedWT)
		}

		activeAgents, totalAgents = countSwarmAgents(snap)
		eff := swarm.ComputeEffectiveTaskStats(snap)
		doneTasks = eff.Accepted
		totalTasks = eff.TotalTasks
		effectivePct = computeEffectivePct(eff, status)
		if snap.Budget != nil {
			totalTokens = snap.Budget.UsedTokens
		}
		if !snap.UpdatedAt.IsZero() {
			updatedAt = snap.UpdatedAt.UTC()
		}

		var enumHint string
		dominantModel, enumHint = resolveSwarmDominantModel(snap)
		elementKey = resolveModelElementKey(dominantModel, enumHint)
		nodes, edges = buildSwarmTaskGraph(snap)
	}

	if branch == "" && !isolatedWT {
		branch = strings.TrimSpace(reportBranch)
	}
	if updatedAt.IsZero() && !reportUpdatedAt.IsZero() {
		updatedAt = reportUpdatedAt.UTC()
	}

	return WorkspaceGraphSwarm{
		SwarmID:          swarmID,
		ParentSwarmID:    parentID,
		Title:            title,
		Goal:             goal,
		Status:           cmp.Or(status, swarm.SwarmStatusActive),
		Branch:           branch,
		IsolatedWorktree: isolatedWT,
		ActiveAgents:     activeAgents,
		TotalAgents:      totalAgents,
		EffectivePct:     effectivePct,
		DoneTasks:        doneTasks,
		TotalTasks:       totalTasks,
		TotalTokens:      totalTokens,
		DominantModel:    dominantModel,
		ElementKey:       elementKey,
		UpdatedAt:        updatedAt,
		Nodes:            nodes,
		Edges:            edges,
	}
}

func isIsolatedSnapshotWorktree(snap *swarm.SwarmSnapshot, wsKey string) bool {
	if snap == nil || wsKey == "" || len(snap.WorkspaceURIs) == 0 {
		return false
	}
	for _, u := range snap.WorkspaceURIs {
		if activeconv.NormalizeWorkspaceKey(u) == wsKey {
			return false
		}
	}
	return true
}

func resolveSwarmBranch(snap *swarm.SwarmSnapshot, reportBranch string, isolated bool) string {
	if snap != nil && isolated {
		for _, name := range slices.Sorted(maps.Keys(snap.Members)) {
			if mem := snap.Members[name]; mem != nil && mem.State != swarm.MemberStateKilled && mem.Worktree != nil {
				if br := strings.TrimSpace(mem.Worktree.Branch); br != "" {
					return br
				}
			}
		}
	}
	return strings.TrimSpace(reportBranch)
}

func countSwarmAgents(snap *swarm.SwarmSnapshot) (active, total int) {
	if snap == nil {
		return 0, 0
	}
	for _, mem := range snap.Members {
		if mem == nil {
			continue
		}
		total++
		if mem.State != swarm.MemberStateKilled {
			active++
		}
	}
	return active, total
}

func computeEffectivePct(eff swarm.EffectiveTaskStats, status string) int {
	if eff.EffectiveTotal > 0 {
		pct := int(math.Round((float64(eff.Accepted) * 100.0) / float64(eff.EffectiveTotal)))
		return min(max(pct, 0), 100)
	}
	if status == swarm.SwarmStatusCompleted {
		return 100
	}
	return 0
}

func buildGraphSolos(report *swarm.WorkspaceStatusReport) []WorkspaceGraphSolo {
	if report == nil || len(report.Solos) == 0 {
		return []WorkspaceGraphSolo{}
	}
	out := make([]WorkspaceGraphSolo, 0, len(report.Solos))
	seen := make(map[string]bool, len(report.Solos))
	for _, s := range report.Solos {
		sid := strings.TrimSpace(s.SessionID)
		if sid == "" || seen[sid] {
			continue
		}
		seen[sid] = true
		refTime := cmp.Or(s.LastActiveAt, report.UpdatedAt)
		claimed := make([]string, 0, len(s.SoftClaims))
		seenPath := make(map[string]struct{}, len(s.SoftClaims))
		for k, cl := range s.SoftClaims {
			if !refTime.IsZero() && !cl.ExpiresAt.IsZero() && !cl.ExpiresAt.After(refTime) {
				continue
			}
			p := strings.TrimSpace(cmp.Or(cl.Path, k))
			if p == "" {
				continue
			}
			if _, dup := seenPath[p]; !dup {
				seenPath[p] = struct{}{}
				claimed = append(claimed, p)
			}
		}
		slices.Sort(claimed)
		out = append(out, WorkspaceGraphSolo{
			SessionID:    sid,
			ConvID:       strings.TrimSpace(s.ConvID),
			Label:        strings.TrimSpace(s.Label),
			Branch:       strings.TrimSpace(s.Branch),
			Goal:         strings.TrimSpace(s.Goal),
			ClaimedPaths: claimed,
		})
	}
	return out
}

func buildGraphRemotes(report *swarm.WorkspaceStatusReport) []WorkspaceGraphRemote {
	if report == nil || len(report.Remotes) == 0 {
		return []WorkspaceGraphRemote{}
	}
	out := make([]WorkspaceGraphRemote, 0, len(report.Remotes))
	seen := make(map[string]bool, len(report.Remotes))
	for _, r := range report.Remotes {
		sid := strings.TrimSpace(r.SessionID)
		fullID := strings.TrimSpace(r.FullSessionID)
		if fullID == "" {
			if r.PeerPrefix != "" && sid != "" {
				fullID = "peer:" + strings.TrimSpace(r.PeerPrefix) + ":" + sid
			} else {
				fullID = sid
			}
		}
		key := cmp.Or(fullID, sid)
		if key == "" || seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, WorkspaceGraphRemote{
			SessionID:     cmp.Or(sid, fullID),
			FullSessionID: fullID,
			PeerPrefix:    strings.TrimSpace(r.PeerPrefix),
			HostLabel:     strings.TrimSpace(r.HostLabel),
			Title:         strings.TrimSpace(r.Title),
			Branch:        strings.TrimSpace(r.Branch),
			Kind:          cmp.Or(strings.TrimSpace(r.Kind), "peer"),
		})
	}
	return out
}
