package server

import (
	"cmp"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"net/http"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/swarm"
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
			if snap, ok := s.cfg.Swarms.GetSwarm(swarmHint); ok && snap != nil && len(snap.WorkspaceURIs) > 0 {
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
			if snap, ok := m.GetSwarm(peer.SwarmID); ok && snap != nil {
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
		if snap, ok := m.GetSwarm(sum.SwarmID); ok && snap != nil && snap.Status == swarm.SwarmStatusActive && snapshotMatchesWSKey(snap, wsKey) {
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

func resolveSwarmDominantModel(snap *swarm.SwarmSnapshot) (display, enumHint string) {
	if snap == nil || len(snap.Members) == 0 {
		return "", ""
	}
	taskCounts := make(map[string]int, len(snap.Tasks))
	for _, t := range snap.Tasks {
		if t != nil && t.Assignee != "" {
			taskCounts[t.Assignee]++
		}
	}
	hasLive := false
	for _, m := range snap.Members {
		if m != nil && m.State != swarm.MemberStateKilled {
			hasLive = true
			break
		}
	}

	type modelScore struct {
		display  string
		enumHint string
		weight   int
		count    int
	}
	scores := make(map[string]*modelScore)
	for _, name := range slices.Sorted(maps.Keys(snap.Members)) {
		m := snap.Members[name]
		if m == nil || (hasLive && m.State == swarm.MemberStateKilled) {
			continue
		}
		disp := resolveMemberModelLabel(m)
		if disp == "" {
			continue
		}
		w := 1 + taskCounts[m.Name]
		if m.Role != swarm.RoleCoordinator {
			w++
		}
		entry := scores[disp]
		if entry == nil {
			entry = &modelScore{display: disp, enumHint: strings.TrimSpace(m.ModelEnum)}
			scores[disp] = entry
		} else if entry.enumHint == "" && strings.TrimSpace(m.ModelEnum) != "" {
			entry.enumHint = strings.TrimSpace(m.ModelEnum)
		}
		entry.weight += w
		entry.count++
	}
	var best *modelScore
	for _, s := range scores {
		if best == nil || s.weight > best.weight ||
			(s.weight == best.weight && s.count > best.count) ||
			(s.weight == best.weight && s.count == best.count && s.display < best.display) {
			best = s
		}
	}
	if best == nil {
		return "", ""
	}
	return best.display, best.enumHint
}

func isPlaceholderModelText(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "auto", "default", "default model", "agent default", "unknown":
		return true
	}
	return false
}

func resolveMemberModelLabel(m *swarm.MemberRecord) string {
	if m == nil {
		return ""
	}
	for _, cand := range []string{m.ModelLabel, m.ModelRequested} {
		clean := strings.TrimSpace(cand)
		if !isPlaceholderModelText(clean) && !strings.HasPrefix(strings.ToLower(clean), "model_") {
			return clean
		}
	}
	if rawEnum := strings.TrimSpace(m.ModelEnum); rawEnum != "" {
		return humanizeModelEnumLabel(rawEnum)
	}
	return ""
}

func humanizeModelEnumLabel(raw string) string {
	clean := strings.TrimSpace(raw)
	if clean == "" {
		return ""
	}
	trimmed := clean
	if len(trimmed) >= 6 && strings.EqualFold(trimmed[:6], "model_") {
		trimmed = trimmed[6:]
	}
	words := strings.Fields(strings.NewReplacer("_", " ", "-", " ").Replace(trimmed))
	if len(words) == 0 {
		return clean
	}
	last := ""
	hasTier := false
	if len(words) > 1 {
		last = strings.ToLower(words[len(words)-1])
		switch last {
		case "low", "medium", "med", "high", "xhigh", "max", "highest":
			hasTier = true
		}
	}
	bodyWords := words
	if hasTier {
		bodyWords = words[:len(words)-1]
	}
	if len(bodyWords) == 0 {
		return clean
	}
	out := make([]string, 0, len(bodyWords))
	for _, w := range bodyWords {
		lo := strings.ToLower(w)
		switch lo {
		case "gpt", "ai", "v2", "v3":
			out = append(out, strings.ToUpper(lo))
		default:
			if isNumericVersionToken(w) {
				out = append(out, w)
			} else {
				out = append(out, capitalizeFirst(lo))
			}
		}
	}
	if !hasTier {
		return strings.Join(out, " ")
	}
	tierLabel := capitalizeFirst(last)
	switch last {
	case "xhigh":
		tierLabel = "XHigh"
	case "med":
		tierLabel = "Medium"
	}
	return strings.Join(out, " ") + " (" + tierLabel + ")"
}

func isNumericVersionToken(s string) bool {
	if s == "" {
		return false
	}
	seenDot := false
	for _, r := range s {
		if r == '.' && !seenDot {
			seenDot = true
			continue
		}
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func capitalizeFirst(s string) string {
	if s == "" {
		return ""
	}
	runes := []rune(s)
	runes[0] = unicode.ToUpper(runes[0])
	return string(runes)
}

var (
	elementPaletteKeys = []string{"ti", "kr", "ar", "xe", "c", "b", "si", "ga", "he", "li", "h", "ne"}
	elementFullNames   = map[string]string{
		"hydrogen": "h",
		"helium":   "he",
		"lithium":  "li",
		"boron":    "b",
		"carbon":   "c",
		"neon":     "ne",
		"silicon":  "si",
		"argon":    "ar",
		"titanium": "ti",
		"gallium":  "ga",
		"krypton":  "kr",
		"xenon":    "xe",
	}
	elementShortSymbols = map[string]struct{}{
		"h": {}, "he": {}, "li": {}, "b": {}, "c": {}, "ne": {},
		"si": {}, "ar": {}, "ti": {}, "ga": {}, "kr": {}, "xe": {},
	}
	thirdPartyModelTokens = map[string]struct{}{
		"claude": {}, "opus": {}, "sonnet": {}, "haiku": {}, "anthropic": {},
		"openai": {}, "gpt": {}, "codex": {}, "llama": {}, "mistral": {},
		"qwen": {}, "deepseek": {}, "grok": {}, "3p": {}, "o1": {}, "o3": {}, "o4": {},
	}
	modelStemStopwords = map[string]struct{}{
		"low": {}, "medium": {}, "med": {}, "high": {}, "xhigh": {}, "max": {}, "highest": {},
		"gemini": {}, "claude": {}, "anthropic": {}, "openai": {}, "google": {}, "model": {},
	}
)

func resolveModelElementKey(fullLabel, enumHint string) string {
	normLabel := normalizeSpaceTokens(fullLabel)
	normEnum := normalizeSpaceTokens(enumHint)
	hay := strings.TrimSpace(normLabel + " " + normEnum)
	if hay == "" {
		return ""
	}
	tokens := strings.Fields(hay)
	for _, tok := range tokens {
		if _, ok := thirdPartyModelTokens[tok]; ok || strings.HasPrefix(tok, "o1-") || strings.HasPrefix(tok, "o3-") || strings.HasPrefix(tok, "o4-") {
			return "3p"
		}
	}
	for _, tok := range tokens {
		if el, ok := elementFullNames[tok]; ok {
			return el
		}
	}
	if strings.Contains(hay, "flash lite") || slices.Contains(tokens, "lite") || slices.Contains(tokens, "trivial") {
		return "flash-lite"
	}
	if slices.Contains(tokens, "pro") {
		return "pro-next"
	}
	if slices.Contains(tokens, "flash") || slices.Contains(tokens, "standard") {
		return "flash-next"
	}
	stem := extractModelStem(normLabel)
	if stem == "" {
		return "pro-next"
	}
	if _, ok := elementShortSymbols[stem]; ok {
		return stem
	}
	if el, ok := elementFullNames[stem]; ok {
		return el
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(stem))
	return elementPaletteKeys[int(h.Sum32())%len(elementPaletteKeys)]
}

func normalizeSpaceTokens(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if r == '_' || r == '-' || r == '(' || r == ')' || unicode.IsSpace(r) {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	return strings.TrimSpace(b.String())
}

func extractModelStem(norm string) string {
	var kept []string
	for _, tok := range strings.Fields(norm) {
		if _, skip := modelStemStopwords[tok]; skip || isNumericVersionToken(tok) {
			continue
		}
		kept = append(kept, tok)
	}
	return strings.Join(kept, " ")
}

type orderedGraphTask struct {
	name string
	task *swarm.TaskRecord
}

func orderedGraphTasks(snap *swarm.SwarmSnapshot) []orderedGraphTask {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(snap.Tasks))
	out := make([]orderedGraphTask, 0, len(snap.Tasks))
	appendTask := func(mapKey string, t *swarm.TaskRecord) {
		if t == nil {
			return
		}
		key := cmp.Or(strings.TrimSpace(t.Name), mapKey)
		if key == "" {
			return
		}
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			out = append(out, orderedGraphTask{name: key, task: t})
		}
	}
	for _, rawName := range snap.TaskOrder {
		appendTask(rawName, snap.Tasks[rawName])
	}
	if len(out) == len(snap.Tasks) {
		return out
	}
	extras := make([]string, 0, len(snap.Tasks)-len(out))
	for mapKey, t := range snap.Tasks {
		if t == nil {
			continue
		}
		if key := cmp.Or(strings.TrimSpace(t.Name), mapKey); key != "" {
			if _, ok := seen[key]; !ok {
				extras = append(extras, mapKey)
			}
		}
	}
	slices.Sort(extras)
	for _, mapKey := range extras {
		appendTask(mapKey, snap.Tasks[mapKey])
	}
	return out
}

func buildSwarmTaskGraph(snap *swarm.SwarmSnapshot) ([]WorkspaceGraphNode, []WorkspaceGraphEdge) {
	ordered := orderedGraphTasks(snap)
	if len(ordered) == 0 {
		return []WorkspaceGraphNode{}, []WorkspaceGraphEdge{}
	}

	nameByTaskID := make(map[string]string, len(ordered))
	taskNames := make(map[string]struct{}, len(ordered))
	for _, item := range ordered {
		taskNames[item.name] = struct{}{}
		if item.task.TaskID != "" {
			nameByTaskID[item.task.TaskID] = item.name
		}
	}

	depsByName := make(map[string][]string, len(ordered))
	edges := []WorkspaceGraphEdge{}
	for _, item := range ordered {
		deps := extractNormalizedTaskDeps(item.name, item.task, nameByTaskID)
		depsByName[item.name] = deps
		for _, dep := range deps {
			if _, ok := taskNames[dep]; ok && dep != item.name {
				edges = append(edges, WorkspaceGraphEdge{From: dep, To: item.name})
			}
		}
	}

	waves := computeCycleSafeWaves(ordered, depsByName, taskNames)
	nodes := make([]WorkspaceGraphNode, 0, len(ordered))
	for _, item := range ordered {
		t := item.task
		var assigneeMem *swarm.MemberRecord
		if t.Assignee != "" {
			assigneeMem = snap.Members[t.Assignee]
		}
		ownedPaths := []string{}
		if len(t.OwnedPaths) > 0 {
			ownedPaths = slices.Clone(t.OwnedPaths)
		}
		nodes = append(nodes, WorkspaceGraphNode{
			Name:       item.name,
			Label:      humanizeGraphTaskLabel(item.name),
			Status:     cmp.Or(strings.TrimSpace(t.Status), "pending"),
			Assignee:   strings.TrimSpace(t.Assignee),
			Host:       compactComlinkHostTag(assigneeMem),
			Wave:       waves[item.name],
			DependsOn:  depsByName[item.name],
			Generation: t.Generation,
			OwnedPaths: ownedPaths,
		})
	}
	return nodes, edges
}

func extractNormalizedTaskDeps(taskName string, t *swarm.TaskRecord, nameByTaskID map[string]string) []string {
	if t == nil {
		return []string{}
	}
	out := make([]string, 0, len(t.PendingDeps)+len(t.PinnedDeps))
	seen := make(map[string]struct{}, len(t.PendingDeps)+len(t.PinnedDeps))
	add := func(raw string) {
		dep := strings.TrimSpace(raw)
		if dep == "" || dep == taskName {
			return
		}
		if _, dup := seen[dep]; !dup {
			seen[dep] = struct{}{}
			out = append(out, dep)
		}
	}
	for _, d := range t.PendingDeps {
		add(cmp.Or(d.TaskName, d.Input))
	}
	for _, d := range t.PinnedDeps {
		depName := nameByTaskID[d.TaskID]
		if depName == "" {
			depName = d.Input
		}
		add(depName)
	}
	return out
}

func computeCycleSafeWaves(ordered []orderedGraphTask, depsByName map[string][]string, validTasks map[string]struct{}) map[string]int {
	waves := make(map[string]int, len(ordered))
	inDeg := make(map[string]int, len(ordered))
	dependents := make(map[string][]string, len(ordered))

	for _, item := range ordered {
		for _, dep := range depsByName[item.name] {
			if _, ok := validTasks[dep]; ok && dep != item.name {
				inDeg[item.name]++
				dependents[dep] = append(dependents[dep], item.name)
			}
		}
	}

	queue := make([]string, 0, len(ordered))
	visited := make(map[string]bool, len(ordered))
	for _, item := range ordered {
		if inDeg[item.name] == 0 {
			queue = append(queue, item.name)
		}
	}

	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		visited[u] = true
		for _, v := range dependents[u] {
			waves[v] = max(waves[v], waves[u]+1)
			inDeg[v]--
			if inDeg[v] == 0 {
				queue = append(queue, v)
			}
		}
	}

	if len(visited) == len(validTasks) {
		return waves
	}

	// Fallback for cyclic graphs: compute bounded cycle-safe depth for remaining nodes.
	visiting := make(map[string]bool, len(validTasks))
	var resolve func(name string) int
	resolve = func(name string) int {
		if visited[name] {
			return waves[name]
		}
		if visiting[name] {
			return 0
		}
		visiting[name] = true
		w := 0
		for _, dep := range depsByName[name] {
			if _, ok := validTasks[dep]; !ok || dep == name || visiting[dep] {
				continue
			}
			w = max(w, resolve(dep)+1)
		}
		visiting[name] = false
		visited[name] = true
		waves[name] = w
		return w
	}
	for _, item := range ordered {
		if !visited[item.name] {
			resolve(item.name)
		}
	}
	return waves
}

var graphLabelAcronyms = map[string]string{
	"ui": "UI", "sse": "SSE", "mcp": "MCP", "api": "API", "db": "DB",
	"wal": "WAL", "sql": "SQL", "sha": "SHA", "json": "JSON", "html": "HTML",
	"css": "CSS", "js": "JS", "id": "ID", "url": "URL", "uri": "URI",
	"bft": "BFT", "sod": "SoD", "wtu": "WTU", "rtt": "RTT", "ls": "LS",
	"dag": "DAG", "v2": "V2", "v3": "V3", "pr": "PR", "cl": "CL",
	"vfs": "VFS", "rpc": "RPC", "cpu": "CPU", "gpu": "GPU", "io": "IO",
	"e2e": "E2E", "qa": "QA", "cli": "CLI", "sqlite": "SQLite", "lsclient": "LSClient",
}

func humanizeGraphTaskLabel(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	base := s
	if stripped := stripTaskPrefix(s); len(stripped) >= 2 {
		base = stripped
	}
	words := strings.FieldsFunc(base, func(r rune) bool {
		return r == '_' || r == '-' || unicode.IsSpace(r)
	})
	if len(words) == 0 {
		return s
	}
	out := make([]string, 0, len(words))
	for _, w := range words {
		lo := strings.ToLower(w)
		if acr, ok := graphLabelAcronyms[lo]; ok {
			out = append(out, acr)
		} else {
			out = append(out, capitalizeFirst(w))
		}
	}
	return strings.Join(out, " ")
}

func stripTaskPrefix(s string) string {
	lo := strings.ToLower(s)
	if (strings.HasPrefix(lo, "v2") || strings.HasPrefix(lo, "v3")) && len(lo) > 2 && isTaskPrefixSep(lo[2]) {
		return s
	}
	if len(s) < 3 || !((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) {
		return s
	}
	i := 1
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i < len(s) && ((s[i] >= 'a' && s[i] <= 'z') || (s[i] >= 'A' && s[i] <= 'Z')) {
		i++
	}
	sepStart := i
	for i < len(s) && isTaskPrefixSep(s[i]) {
		i++
	}
	if i == sepStart || i >= len(s) {
		return s
	}
	return s[i:]
}

func isTaskPrefixSep(b byte) bool {
	return b == '_' || b == '-' || b == ' ' || b == '\t'
}

func compactComlinkHostTag(mem *swarm.MemberRecord) string {
	if mem == nil || !strings.EqualFold(strings.TrimSpace(mem.Transport), swarm.TransportComlink) {
		return ""
	}
	raw := strings.TrimSpace(mem.ComlinkPeer)
	if raw == "" {
		return "comlink"
	}
	if len(raw) >= 48 && isASCIIAlphaNum(raw) {
		return raw[:8] + "…" + raw[len(raw)-4:]
	}
	hostPart := stripPortSuffix(raw)
	_, ipErr := netip.ParseAddr(strings.Trim(hostPart, "[]"))
	isIP := ipErr == nil || strings.Contains(hostPart, ":")
	clean := raw
	if !isIP && strings.Contains(hostPart, ".") {
		if first, _, ok := strings.Cut(hostPart, "."); ok && first != "" {
			clean = first
		}
	}
	return truncateRunesEllipsis(clean, 16)
}

func isASCIIAlphaNum(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			return false
		}
	}
	return true
}

func stripPortSuffix(raw string) string {
	idx := strings.LastIndexByte(raw, ':')
	if idx <= 0 || idx == len(raw)-1 {
		return raw
	}
	for i := idx + 1; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return raw
		}
	}
	return raw[:idx]
}

func truncateRunesEllipsis(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes == 1 {
		return "…"
	}
	return string(runes[:maxRunes-1]) + "…"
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

type workspacePeerResolver struct {
	knownPeers map[string]bool
	aliases    map[string]string
	allIDs     []string
}

func newWorkspacePeerResolver(swarms []WorkspaceGraphSwarm, solos []WorkspaceGraphSolo, remotes []WorkspaceGraphRemote) workspacePeerResolver {
	r := workspacePeerResolver{
		knownPeers: make(map[string]bool, len(swarms)+len(solos)+len(remotes)),
		aliases:    make(map[string]string),
	}
	addPeer := func(canonical string, extraAliases ...string) {
		if canonical == "" {
			return
		}
		if !r.knownPeers[canonical] {
			r.knownPeers[canonical] = true
			r.allIDs = append(r.allIDs, canonical)
		}
		r.aliases[canonical] = canonical
		for _, al := range extraAliases {
			if al = strings.TrimSpace(al); al != "" {
				if _, exists := r.aliases[al]; !exists {
					r.aliases[al] = canonical
				}
			}
		}
	}
	for _, sw := range swarms {
		addPeer(sw.SwarmID)
	}
	for _, so := range solos {
		addPeer(so.SessionID, so.ConvID)
	}
	for _, rem := range remotes {
		canonical := cmp.Or(rem.FullSessionID, rem.SessionID)
		var extra []string
		if rem.SessionID != "" && rem.SessionID != canonical {
			extra = append(extra, rem.SessionID)
		}
		if rem.PeerPrefix != "" && rem.SessionID != "" {
			extra = append(extra, "peer:"+rem.PeerPrefix+":"+rem.SessionID)
		}
		addPeer(canonical, extra...)
	}
	slices.Sort(r.allIDs)
	return r
}

func stripPeerOwnerSuffix(s string) string {
	s = strings.TrimSpace(s)
	if base, _, ok := strings.Cut(s, " ("); ok {
		s = strings.TrimSpace(base)
	}
	if base, _, ok := strings.Cut(s, "/@"); ok {
		s = strings.TrimSpace(base)
	}
	return s
}

func (r workspacePeerResolver) resolve(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "unattributed") || strings.EqualFold(s, "all") || strings.EqualFold(s, "system") {
		return "", false
	}
	if canonical, ok := r.aliases[s]; ok {
		return canonical, true
	}
	// Strip member suffix ("swm-1/@w1") or tag suffix ("solo-1 (label)", "swm-1 (worktree)").
	if cand := stripPeerOwnerSuffix(s); cand != "" {
		if canonical, hit := r.aliases[cand]; hit {
			return canonical, true
		}
	}
	return "", false
}

func (r workspacePeerResolver) cleanOwnerTag(raw string) string {
	if resolved, ok := r.resolve(raw); ok {
		return resolved
	}
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "unattributed") {
		return ""
	}
	return stripPeerOwnerSuffix(s)
}

type graphLinkKey struct{ from, to, kind string }

type graphOverlapAcc struct {
	path   string
	owners []string
	seq    uint64
	body   string
}

type graphTopologyAcc struct {
	resolver workspacePeerResolver
	linkMap  map[graphLinkKey]*WorkspaceGraphLink
	overlaps map[string]*graphOverlapAcc
}

func newGraphTopologyAcc(resolver workspacePeerResolver) *graphTopologyAcc {
	return &graphTopologyAcc{
		resolver: resolver,
		linkMap:  make(map[graphLinkKey]*WorkspaceGraphLink),
		overlaps: make(map[string]*graphOverlapAcc),
	}
}

func (a *graphTopologyAcc) upsertLink(from, to, kind, intent, label, body string, seq uint64, paths []string) {
	if from == "" || to == "" || from == to {
		return
	}
	if kind == wsGraphLinkOverlap && from > to {
		from, to = to, from
	}
	k := graphLinkKey{from: from, to: to, kind: kind}
	cur := a.linkMap[k]
	if cur == nil {
		cur = &WorkspaceGraphLink{From: from, To: to, Kind: kind}
		a.linkMap[k] = cur
	}
	if seq >= cur.Seq {
		cur.Seq = max(cur.Seq, seq)
		if intent != "" {
			cur.Intent = intent
		}
		if label != "" {
			cur.Label = label
		}
		if body != "" {
			cur.Body = truncateRunesEllipsis(strings.TrimSpace(body), maxLinkBodyRunes)
		}
	}
	for _, p := range paths {
		if p = strings.TrimSpace(p); p != "" && !slices.Contains(cur.Paths, p) {
			cur.Paths = append(cur.Paths, p)
		}
	}
}

func (a *graphTopologyAcc) recordOverlap(key, path string, owners []string, seq uint64, body string) {
	acc := a.overlaps[key]
	if acc == nil {
		acc = &graphOverlapAcc{path: path, owners: []string{}}
		a.overlaps[key] = acc
	}
	for _, o := range owners {
		if o = strings.TrimSpace(o); o != "" && !slices.Contains(acc.owners, o) {
			acc.owners = append(acc.owners, o)
		}
	}
	if seq > acc.seq || (acc.seq == 0 && seq == 0 && acc.body == "" && body != "") {
		acc.seq = max(acc.seq, seq)
		if body != "" {
			acc.body = strings.TrimSpace(body)
		}
	}
}

func (a *graphTopologyAcc) linkOverlapOwners(owners []string, path, body string, seq uint64) {
	var known []string
	for _, o := range owners {
		if resolved, ok := a.resolver.resolve(o); ok && !slices.Contains(known, resolved) {
			known = append(known, resolved)
		}
	}
	slices.Sort(known)
	var paths []string
	if path != "" {
		paths = []string{path}
	}
	for i := 0; i < len(known); i++ {
		for j := i + 1; j < len(known); j++ {
			a.upsertLink(known[i], known[j], wsGraphLinkOverlap, "", path, body, seq, paths)
		}
	}
}

func buildGraphLinksAndOverlaps(
	swarms []WorkspaceGraphSwarm,
	snapshots map[string]*swarm.SwarmSnapshot,
	report *swarm.WorkspaceStatusReport,
	events []swarm.WorkspaceEvent,
	resolver workspacePeerResolver,
) ([]WorkspaceGraphLink, []WorkspaceGraphOverlap) {
	acc := newGraphTopologyAcc(resolver)
	knownSwarms, rootOf := addLineageGraphLinks(acc, swarms, snapshots)
	collectBusAndOverlapEvents(acc, events, knownSwarms, rootOf)
	collectLeaseAndDirtyOverlaps(acc, report)
	return finalizeGraphLinksAndOverlaps(acc)
}

func addLineageGraphLinks(
	acc *graphTopologyAcc,
	swarms []WorkspaceGraphSwarm,
	snapshots map[string]*swarm.SwarmSnapshot,
) (map[string]bool, func(string) string) {
	knownSwarms := make(map[string]bool, len(swarms))
	parentOf := make(map[string]string, len(swarms))
	for _, sw := range swarms {
		knownSwarms[sw.SwarmID] = true
		if sw.ParentSwarmID != "" {
			parentOf[sw.SwarmID] = sw.ParentSwarmID
		}
	}
	for _, sw := range swarms {
		if sw.ParentSwarmID != "" && knownSwarms[sw.ParentSwarmID] {
			acc.upsertLink(sw.ParentSwarmID, sw.SwarmID, wsGraphLinkLineage, "", "child", "", 0, nil)
		}
		if snap := snapshots[sw.SwarmID]; snap != nil && snap.Lineage != nil {
			for _, childID := range snap.Lineage.ChildSwarmIDs {
				if childID != "" && knownSwarms[childID] {
					if parentOf[childID] == "" {
						parentOf[childID] = sw.SwarmID
					}
					acc.upsertLink(sw.SwarmID, childID, wsGraphLinkLineage, "", "child", "", 0, nil)
				}
			}
		}
	}
	rootOf := func(id string) string {
		if snap := snapshots[id]; snap != nil && snap.Lineage != nil && snap.Lineage.RootSwarmID != "" {
			return snap.Lineage.RootSwarmID
		}
		cur := id
		for step := 0; step < len(swarms) && parentOf[cur] != ""; step++ {
			cur = parentOf[cur]
		}
		return cur
	}
	return knownSwarms, rootOf
}

func collectBusAndOverlapEvents(acc *graphTopologyAcc, events []swarm.WorkspaceEvent, knownSwarms map[string]bool, rootOf func(string) string) {
	for _, ev := range events {
		if ev.Kind == wsEventCompactionBoundary {
			continue
		}
		if ev.Kind == swarm.WorkspaceEventOverlapNotice {
			owners := make([]string, 0, 2)
			if o1 := acc.resolver.cleanOwnerTag(ev.FromSession); o1 != "" {
				owners = append(owners, o1)
			}
			if toClean := strings.TrimSpace(ev.ToSession); toClean != "" && !strings.EqualFold(toClean, "all") {
				if o2 := acc.resolver.cleanOwnerTag(toClean); o2 != "" && !slices.Contains(owners, o2) {
					owners = append(owners, o2)
				}
			}
			if len(ev.Paths) == 0 {
				acc.recordOverlap(fmt.Sprintf("__notice_%d", ev.Seq), "", owners, ev.Seq, ev.Body)
				acc.linkOverlapOwners(owners, "", ev.Body, ev.Seq)
				continue
			}
			for _, p := range ev.Paths {
				p = strings.TrimSpace(p)
				acc.recordOverlap(p, p, owners, ev.Seq, ev.Body)
				acc.linkOverlapOwners(owners, p, ev.Body, ev.Seq)
			}
			continue
		}

		isBusEvent := ev.Kind == swarm.WorkspaceEventMessage ||
			ev.Kind == swarm.WorkspaceEventLeaseRequest ||
			ev.Kind == swarm.WorkspaceEventLeaseYielded ||
			(ev.Kind == swarm.WorkspaceEventNote && strings.EqualFold(ev.Intent, "handoff"))
		fromID, fromKnown := acc.resolver.resolve(ev.FromSession)
		if !isBusEvent || !fromKnown {
			continue
		}

		intent := strings.TrimSpace(ev.Intent)
		lbl := cmp.Or(intent, ev.Kind)
		body := cmp.Or(strings.TrimSpace(ev.Body), strings.TrimSpace(ev.Title))
		toRaw := strings.TrimSpace(ev.ToSession)
		if toRaw != "" && !strings.EqualFold(toRaw, "all") {
			if toID, toKnown := acc.resolver.resolve(toRaw); toKnown && toID != fromID {
				acc.upsertLink(fromID, toID, wsGraphLinkBus, intent, lbl, body, ev.Seq, ev.Paths)
			}
			continue
		}
		fromRoot := ""
		if knownSwarms[fromID] {
			fromRoot = rootOf(fromID)
		}
		for _, peerID := range acc.resolver.allIDs {
			if peerID == fromID || (fromRoot != "" && knownSwarms[peerID] && rootOf(peerID) == fromRoot) {
				continue
			}
			acc.upsertLink(fromID, peerID, wsGraphLinkBus, intent, lbl, body, ev.Seq, ev.Paths)
		}
	}
}

func collectLeaseAndDirtyOverlaps(acc *graphTopologyAcc, report *swarm.WorkspaceStatusReport) {
	if report == nil {
		return
	}
	if len(report.Leases) > 0 {
		type leaseItem struct{ path, owner string }
		items := make([]leaseItem, 0, len(report.Leases))
		exactOwners := make(map[string][]string)
		for _, l := range report.Leases {
			p := strings.TrimSpace(l.Path)
			owner := acc.resolver.cleanOwnerTag(l.SwarmID)
			if p == "" || owner == "" {
				continue
			}
			items = append(items, leaseItem{path: p, owner: owner})
			if !slices.Contains(exactOwners[p], owner) {
				exactOwners[p] = append(exactOwners[p], owner)
			}
		}
		for p, owners := range exactOwners {
			if len(owners) >= 2 {
				acc.recordOverlap(p, p, owners, 0, "")
				acc.linkOverlapOwners(owners, p, "", 0)
			}
		}
		for i := 0; i < len(items); i++ {
			for j := i + 1; j < len(items); j++ {
				if items[i].owner == items[j].owner || items[i].path == items[j].path || !pathsPrefixOverlap(items[i].path, items[j].path) {
					continue
				}
				specific := moreSpecificPath(items[i].path, items[j].path)
				pair := []string{items[i].owner, items[j].owner}
				acc.recordOverlap(specific, specific, pair, 0, "")
				acc.linkOverlapOwners(pair, specific, "", 0)
			}
		}
	}

	for _, df := range report.DirtyFiles {
		p := strings.TrimSpace(df.Path)
		if p == "" {
			continue
		}
		var owners []string
		for _, rawOwner := range df.Owners {
			if clean := acc.resolver.cleanOwnerTag(rawOwner); clean != "" && !slices.Contains(owners, clean) {
				owners = append(owners, clean)
			}
		}
		if len(owners) >= 2 {
			acc.recordOverlap(p, p, owners, 0, "")
			acc.linkOverlapOwners(owners, p, "", 0)
		}
	}
}

func finalizeGraphLinksAndOverlaps(acc *graphTopologyAcc) ([]WorkspaceGraphLink, []WorkspaceGraphOverlap) {
	links := make([]WorkspaceGraphLink, 0, len(acc.linkMap))
	for _, l := range acc.linkMap {
		if len(l.Paths) > 1 {
			slices.Sort(l.Paths)
		}
		links = append(links, *l)
	}
	slices.SortFunc(links, func(a, b WorkspaceGraphLink) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
	})

	overlaps := make([]WorkspaceGraphOverlap, 0, len(acc.overlaps))
	for _, ov := range acc.overlaps {
		slices.Sort(ov.owners)
		body := ov.body
		if body == "" {
			body = fmt.Sprintf("Shared path overlap (%s)", strings.Join(ov.owners, ", "))
		}
		overlaps = append(overlaps, WorkspaceGraphOverlap{
			Path:   ov.path,
			Owners: ov.owners,
			Seq:    ov.seq,
			Body:   body,
		})
	}
	slices.SortFunc(overlaps, func(a, b WorkspaceGraphOverlap) int {
		return cmp.Or(cmp.Compare(b.Seq, a.Seq), cmp.Compare(a.Path, b.Path))
	})
	return links, overlaps
}

func pathsPrefixOverlap(a, b string) bool {
	if a == "." || b == "." || a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func moreSpecificPath(a, b string) string {
	if a == "." {
		return b
	}
	if b == "." {
		return a
	}
	if len(b) > len(a) {
		return b
	}
	return a
}
