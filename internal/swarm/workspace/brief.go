package workspace

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

var workspaceBriefTmpSeq atomic.Uint64

type BriefMemoriaSummary struct {
	Room         string   `json:"room,omitempty"`
	VersionPin   string   `json:"version_pin,omitempty"`
	DomainCells  int      `json:"domain_cells,omitempty"`
	PartnerCells int      `json:"partner_cells,omitempty"`
	Shifted      []string `json:"shifted,omitempty"`
}

type BriefContractEntry struct {
	ID           string    `json:"id"`
	Kind         string    `json:"kind"`
	Domain       string    `json:"domain,omitempty"`
	Title        string    `json:"title"`
	Body         string    `json:"body,omitempty"`
	Files        []string  `json:"files,omitempty"`
	Status       string    `json:"status,omitempty"`
	SupersedesID string    `json:"supersedes_id,omitempty"`
	Author       string    `json:"author,omitempty"`
	SwarmID      string    `json:"swarm_id,omitempty"`
	UpdatedAt    time.Time `json:"updated_at,omitempty"`
}

type CompletedSwarmSummary struct {
	SwarmID      string               `json:"swarm_id"`
	Title        string               `json:"title"`
	FinalStatus  string               `json:"final_status"`
	TouchedPaths []string             `json:"touched_paths,omitempty"`
	Packages     []string             `json:"packages,omitempty"`
	SubRepoHEADs map[string]string    `json:"sub_repo_heads,omitempty"`
	Contracts    []BriefContractEntry `json:"contracts,omitempty"`
	CompletedAt  time.Time            `json:"completed_at"`
}

type BriefSwarmSummary struct {
	SwarmID          string   `json:"swarm_id"`
	RootSwarmID      string   `json:"root_swarm_id,omitempty"`
	Title            string   `json:"title"`
	Branch           string   `json:"branch,omitempty"`
	IsolatedWorktree bool     `json:"isolated_worktree,omitempty"`
	ActiveTasks      int      `json:"active_tasks"`
	ActiveMembers    int      `json:"active_members"`
	WriteCount       int      `json:"write_count"`
	ReadCount        int      `json:"read_count"`
	OwnedPackages    []string `json:"owned_packages,omitempty"`
	BlockedPaths     []string `json:"blocked_paths,omitempty"`
}

type BriefWaitBlocker struct {
	WaitingSwarmID string `json:"waiting_swarm_id"`
	WaitingTask    string `json:"waiting_task"`
	Path           string `json:"path"`
	HolderSwarmID  string `json:"holder_swarm_id,omitempty"`
	HolderTask     string `json:"holder_task,omitempty"`
	HolderAssignee string `json:"holder_assignee,omitempty"`
	Mode           string `json:"mode,omitempty"`
}

type BriefRepoDirty struct {
	Repo       string   `json:"repo"`
	DirtyCount int      `json:"dirty_count"`
	TopDirs    []string `json:"top_dirs,omitempty"`
}

type WorkspaceBriefRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id,omitempty"`
	RootConvID    string   `json:"root_conv_id,omitempty"`
	IncludeDirty  *bool    `json:"include_dirty,omitempty"`
	Limit         int      `json:"limit,omitempty"`
}

type WorkspaceBrief struct {
	WSKey           string                   `json:"ws_key"`
	IsMultiRepo     bool                     `json:"is_multi_repo,omitempty"`
	Branch          string                   `json:"branch,omitempty"`
	HeadSHA         string                   `json:"head_sha,omitempty"`
	RepoFingerprint string                   `json:"repo_fingerprint,omitempty"`
	Version         uint64                   `json:"version"`
	BusSeq          uint64                   `json:"bus_seq"`
	UnreadCount     int                      `json:"unread_count"`
	SubRepos        []WorkspaceSubRepo       `json:"sub_repos,omitempty"`
	ActiveSwarms    []BriefSwarmSummary      `json:"active_swarms,omitempty"`
	WaitingBlockers []BriefWaitBlocker       `json:"waiting_blockers,omitempty"`
	RecentCompleted []CompletedSwarmSummary  `json:"recent_completed,omitempty"`
	Solos           []WorkspaceSoloSession   `json:"solos,omitempty"`
	Remotes         []RemoteWorkspaceSession `json:"remotes,omitempty"`
	Contracts       []BriefContractEntry     `json:"contracts,omitempty"`
	OpenNotes       []WorkspaceEvent         `json:"open_notes,omitempty"`
	DirtyTotal      int                      `json:"dirty_total,omitempty"`
	DirtySummary    []BriefRepoDirty         `json:"dirty_summary,omitempty"`
	Memoria         *BriefMemoriaSummary     `json:"memoria,omitempty"`
	UpdatedAt       time.Time                `json:"updated_at"`
}

func cloneCompletedSummary(s CompletedSwarmSummary) CompletedSwarmSummary {
	cp := s
	cp.TouchedPaths = slices.Clone(s.TouchedPaths)
	cp.Packages = slices.Clone(s.Packages)
	cp.SubRepoHEADs = maps.Clone(s.SubRepoHEADs)
	cp.Contracts = slices.Clone(s.Contracts)
	for i := range cp.Contracts {
		cp.Contracts[i].Files = slices.Clone(cp.Contracts[i].Files)
	}
	return cp
}

func (wb *workspaceBus) roomBriefPath(wsKey string) (dir, briefPath string) {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" || norm == "" {
		return "", ""
	}
	sum := sha256.Sum256([]byte(norm))
	dir = filepath.Join(wb.pluginDataDir, "workspaces")
	return dir, filepath.Join(dir, hex.EncodeToString(sum[:])+".brief.json")
}

func (wb *workspaceBus) hydrateBriefLocked(r *workspaceRoom) {
	if wb == nil || r == nil || r.briefLoaded {
		return
	}
	r.briefLoaded = true
	_, p := wb.roomBriefPath(r.wsKey)
	if p == "" {
		return
	}
	fi, err := os.Lstat(p)
	if err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() || fi.Size() > 512*1024 {
		return
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return
	}
	var items []CompletedSwarmSummary
	if json.Unmarshal(raw, &items) == nil && len(items) > 0 {
		if len(items) > maxCompletedSummariesPerRoom {
			items = items[len(items)-maxCompletedSummariesPerRoom:]
		}
		r.completed = items
	}
}

func (wb *workspaceBus) flushBriefDisk(wsKey string, items []CompletedSwarmSummary) {
	if wb == nil || wsKey == "" {
		return
	}
	dir, p := wb.roomBriefPath(wsKey)
	if dir == "" || p == "" {
		return
	}
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return
		}
		info, err = os.Lstat(dir)
	}
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return
	}
	_ = atomicWriteStream0600(p, &workspaceBriefTmpSeq, func(w io.Writer) error {
		_, wErr := w.Write(raw)
		return wErr
	})
}

func (wb *workspaceBus) recordCompletedSwarmLocked(r *workspaceRoom, sum CompletedSwarmSummary) {
	if wb == nil || r == nil || sum.SwarmID == "" {
		return
	}
	wb.hydrateBriefLocked(r)
	if len(sum.Contracts) == 0 && len(sum.TouchedPaths) == 0 {
		return
	}
	filtered := make([]CompletedSwarmSummary, 0, len(r.completed)+1)
	for _, cur := range r.completed {
		if cur.SwarmID != sum.SwarmID {
			filtered = append(filtered, cur)
		}
	}
	filtered = append(filtered, cloneCompletedSummary(sum))
	if len(filtered) > maxCompletedSummariesPerRoom {
		filtered = filtered[len(filtered)-maxCompletedSummariesPerRoom:]
	}
	r.completed = filtered
	wb.stateEpoch.Add(1)
}

func (wb *workspaceBus) liveCompletedForRoomLocked(r *workspaceRoom, now time.Time, dirtyPaths []string) []CompletedSwarmSummary {
	if wb == nil || r == nil {
		return nil
	}
	wb.hydrateBriefLocked(r)
	if len(r.completed) == 0 {
		return nil
	}
	curHeads := make(map[string]string, len(r.subRepos)+1)
	if r.headSHA != "" {
		curHeads["."] = r.headSHA
	}
	for _, sr := range r.subRepos {
		if sr.Name != "" && sr.HeadSHA != "" {
			curHeads[sr.Name] = sr.HeadSHA
		}
	}
	var kept []CompletedSwarmSummary
	for _, cs := range r.completed {
		age := now.Sub(cs.CompletedAt)
		if age > completedSummaryRetentionTTL {
			continue
		}
		hasLiveDirty := len(dirtyPaths) > 0 && len(cs.TouchedPaths) > 0 && slices.ContainsFunc(cs.TouchedPaths, func(tp string) bool {
			return slices.ContainsFunc(dirtyPaths, func(dp string) bool { return canonicalPathsOverlap(tp, dp) })
		})
		headKnown := len(cs.SubRepoHEADs) > 0 && len(curHeads) > 0
		headUnchanged := false
		if headKnown {
			for k, oldHead := range cs.SubRepoHEADs {
				if curH := curHeads[k]; curH != "" && curH == oldHead {
					headUnchanged = true
					break
				}
			}
		}
		keep := false
		if len(cs.TouchedPaths) > 0 {
			keep = hasLiveDirty || (age <= completedSummaryGraceTTL && (!headKnown || headUnchanged))
		} else {
			keep = age <= completedSummaryGraceTTL || (headKnown && headUnchanged)
		}
		if keep {
			kept = append(kept, cloneCompletedSummary(cs))
		}
	}
	if len(kept) != len(r.completed) {
		r.completed = kept
	}
	return kept
}

func collapseBriefContracts(entries []BriefContractEntry) []BriefContractEntry {
	if len(entries) == 0 {
		return nil
	}
	superseded := make(map[string]bool)
	for _, e := range entries {
		if e.SupersedesID != "" {
			superseded[e.SupersedesID] = true
		}
	}
	seen := make(map[string]BriefContractEntry)
	var order []string
	for _, e := range entries {
		st := strings.ToLower(strings.TrimSpace(e.Status))
		if st == collaboration.BlackboardStatusSuperseded || st == collaboration.BlackboardStatusResolved {
			continue
		}
		if e.ID != "" && superseded[e.ID] {
			continue
		}
		key := e.ID
		if key == "" {
			key = e.SwarmID + "|" + e.Kind + "|" + e.Title
		}
		if prev, ok := seen[key]; ok {
			if !e.UpdatedAt.Before(prev.UpdatedAt) {
				seen[key] = e
			}
			continue
		}
		seen[key] = e
		order = append(order, key)
	}
	out := make([]BriefContractEntry, 0, len(order))
	for _, k := range order {
		out = append(out, seen[k])
	}
	slices.SortFunc(out, func(a, b BriefContractEntry) int {
		if !a.UpdatedAt.Equal(b.UpdatedAt) {
			if a.UpdatedAt.After(b.UpdatedAt) {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID))
	})
	return out
}

func summarizeOwnedPackages(leases []ActivePathLease, maxPkgs int) (pkgs []string, writes, reads int) {
	seenPath := make(map[string]bool)
	dirCounts := make(map[string]int)
	for _, l := range leases {
		if l.Pending {
			continue
		}
		if !seenPath[l.Path] {
			seenPath[l.Path] = true
			if l.Mode == string(leaseModeWrite) || l.ReviewPin {
				writes++
			} else {
				reads++
			}
		}
		d := HookPathDir(l.Path)
		dirCounts[d]++
	}
	type dc struct {
		dir   string
		count int
	}
	list := make([]dc, 0, len(dirCounts))
	for d, c := range dirCounts {
		list = append(list, dc{d, c})
	}
	slices.SortFunc(list, func(a, b dc) int {
		return cmp.Or(cmp.Compare(b.count, a.count), cmp.Compare(a.dir, b.dir))
	})
	limit := min(maxPkgs, len(list))
	for i := 0; i < limit; i++ {
		if list[i].count > 1 {
			pkgs = append(pkgs, fmt.Sprintf("%s(%d)", list[i].dir, list[i].count))
		} else {
			pkgs = append(pkgs, list[i].dir)
		}
	}
	if len(list) > limit {
		pkgs = append(pkgs, fmt.Sprintf("+%d dirs", len(list)-limit))
	}
	return pkgs, writes, reads
}

func (m *Coordinator) collectCompletedSwarmSnapshot(swarmID string) (CompletedSwarmSummary, []string) {
	ls, err := m.readSwarm(swarmID)
	if err != nil || ls == nil || ls.State == nil {
		return CompletedSwarmSummary{}, nil
	}
	st := ls.State
	sum := CompletedSwarmSummary{
		SwarmID:     st.SwarmID,
		Title:       truncateText(st.Title, 100),
		FinalStatus: st.Status,
		CompletedAt: cmp.Or(st.UpdatedAt, m.wsBus.now()),
	}
	pathSeen := make(map[string]struct{})
	pkgSeen := make(map[string]struct{})
	for _, t := range st.Tasks {
		if t == nil || t.ReadOnly {
			continue
		}
		if t.Status != model.TaskStatusAccepted && t.Status != model.TaskStatusReported && t.Status != model.TaskStatusReviewed {
			continue
		}
		for _, p := range t.OwnedPaths {
			if canon, _, err := SanitizePathPattern(p); err == nil && canon != "" {
				if _, ok := pathSeen[canon]; !ok {
					pathSeen[canon] = struct{}{}
					sum.TouchedPaths = append(sum.TouchedPaths, canon)
				}
				d := HookPathDir(canon)
				if _, ok := pkgSeen[d]; !ok {
					pkgSeen[d] = struct{}{}
					sum.Packages = append(sum.Packages, d)
				}
			}
		}
	}
	slices.Sort(sum.TouchedPaths)
	slices.Sort(sum.Packages)
	if len(sum.TouchedPaths) > 64 {
		sum.TouchedPaths = sum.TouchedPaths[:64]
	}
	if len(sum.Packages) > 12 {
		sum.Packages = sum.Packages[:12]
	}
	if m.views != nil {
		entries := m.views.Blackboard(swarmID, []string{
			collaboration.BlackboardKindContract,
			collaboration.BlackboardKindHazard,
			collaboration.BlackboardKindInterfaceReservation,
		})
		var rawContracts []BriefContractEntry
		for _, e := range entries {
			rawContracts = append(rawContracts, BriefContractEntry{
				ID:           e.ID,
				Kind:         e.Kind,
				Domain:       e.Domain,
				Title:        truncateText(e.Title, 120),
				Body:         truncateText(e.Body, 240),
				Files:        slices.Clone(e.Files),
				Status:       e.Status,
				SupersedesID: e.SupersedesID,
				Author:       e.Author,
				SwarmID:      cmp.Or(e.SwarmID, swarmID),
				UpdatedAt:    e.CreatedAt,
			})
		}
		sum.Contracts = collapseBriefContracts(rawContracts)
		if len(sum.Contracts) > 16 {
			sum.Contracts = sum.Contracts[:16]
		}
	}
	return sum, NormalizeBusWSKeys(st.WorkspaceURIs)
}

// RecentCompletedBlackboard returns collapsed non-superseded BlackboardEntry items
// from recently completed swarms whose uncommitted changes or recent grace period
// still overlap this workspace.
func (m *Coordinator) RecentCompletedBlackboard(excludeSwarmID string, wsURIs []string) []model.BlackboardEntry {
	keys := NormalizeBusWSKeys(wsURIs)
	if m == nil || m.wsBus == nil || len(keys) == 0 {
		return nil
	}
	m.wsBus.hydrateRooms(keys)
	now := m.wsBus.now()
	var dirty []string
	if d, _, _, dErr := m.wsBus.cachedDirtyPaths(context.Background(), keys[0]); dErr == nil {
		dirty = d
	}
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	seen := make(map[string]struct{})
	var out []model.BlackboardEntry
	for _, wk := range keys {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		for _, cs := range m.wsBus.liveCompletedForRoomLocked(r, now, dirty) {
			if cs.SwarmID == excludeSwarmID {
				continue
			}
			for _, c := range cs.Contracts {
				key := c.SwarmID + "|" + c.ID
				if _, dup := seen[key]; dup {
					continue
				}
				seen[key] = struct{}{}
				out = append(out, model.BlackboardEntry{
					ID:           c.ID,
					SwarmID:      c.SwarmID,
					Author:       c.Author,
					Kind:         c.Kind,
					Domain:       c.Domain,
					Files:        slices.Clone(c.Files),
					Title:        c.Title,
					Body:         c.Body,
					Status:       cmp.Or(c.Status, collaboration.BlackboardStatusOpen),
					SupersedesID: c.SupersedesID,
					CreatedAt:    c.UpdatedAt,
				})
			}
		}
	}
	return out
}

// WorkspaceBrief computes a compact, multi-repo-aware situational brief for a workspace.
func (m *Coordinator) WorkspaceBrief(ctx context.Context, req WorkspaceBriefRequest) (*WorkspaceBrief, error) {
	callerConvID, wsKey, err := m.requireBusAndWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "")
	if err != nil {
		return nil, err
	}
	ctx = cmp.Or(ctx, context.Background())
	limit := req.Limit
	if limit <= 0 {
		limit = 20
	} else if limit > 100 {
		limit = 100
	}
	rHydrated := m.wsBus.hydrateRoom(wsKey)
	id := m.wsBus.resolveRepoIdentity(ctx, wsKey, repoIdentityTimeout)
	now := m.wsBus.now()

	includeDirty := req.IncludeDirty == nil || *req.IncludeDirty
	var dirtyPaths []string
	var perRepoDirty map[string]int
	if includeDirty {
		if d, _, prd, dErr := m.wsBus.cachedDirtyPaths(ctx, wsKey); dErr == nil {
			dirtyPaths, perRepoDirty = d, prd
		}
	}

	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(rHydrated, wsKey, id, now)
	snap := m.wsBus.snapshotRoomPeersLocked(r, wsKey, now, false)
	effectiveNotes, closedNoteIDs := LatestEffectiveWorkspaceNotes(r.events)
	var openNotes []WorkspaceEvent
	for _, ev := range effectiveNotes {
		nid := workspaceNoteCanonicalID(ev)
		if nid != "" && closedNoteIDs[nid] {
			continue
		}
		openNotes = append(openNotes, ev)
	}
	if len(openNotes) > 15 {
		openNotes = openNotes[len(openNotes)-15:]
	}
	recentCompleted := m.wsBus.liveCompletedForRoomLocked(r, now, dirtyPaths)
	isMulti := r.isMultiRepo
	subRepos := slices.Clone(r.subRepos)
	m.wsBus.mu.Unlock()
	m.syncRoomRepoMounts(wsKey)

	if isMulti && len(subRepos) > 0 && len(perRepoDirty) > 0 {
		for i := range subRepos {
			subRepos[i].DirtyCount = perRepoDirty[subRepos[i].Name]
		}
	}

	allLeasesRaw := m.pathIndex.Snapshot(append([]string{wsKey}, snap.siblingWSKeys...))
	allLeases := make([]ActivePathLease, 0, len(allLeasesRaw))
	leasesBySwarm := make(map[string][]ActivePathLease)
	for _, l := range allLeasesRaw {
		tl, ok := translateSiblingLease(l, snap.sibMaps, wsKey)
		if !ok {
			continue
		}
		allLeases = append(allLeases, tl)
		leasesBySwarm[tl.SwarmID] = append(leasesBySwarm[tl.SwarmID], tl)
	}

	var activeSwarms []BriefSwarmSummary
	var rawContracts []BriefContractEntry
	for _, sid := range snap.localSwarmIDs {
		peer, bbEntries, ok := m.buildSwarmPeerSummary(ctx, sid, wsKey, snap.branch, leasesBySwarm[sid])
		if !ok {
			continue
		}
		pkgs, wCnt, rCnt := summarizeOwnedPackages(peer.Leases, 5)
		var blockedPaths []string
		for _, l := range peer.Leases {
			if l.Pending && !slices.Contains(blockedPaths, l.Path) {
				blockedPaths = append(blockedPaths, l.Path)
			}
		}
		activeSwarms = append(activeSwarms, BriefSwarmSummary{
			SwarmID:          peer.SwarmID,
			RootSwarmID:      peer.RootSwarmID,
			Title:            truncateText(peer.Title, 64),
			Branch:           peer.Branch,
			IsolatedWorktree: peer.IsolatedWorktree,
			ActiveTasks:      peer.ActiveTasks,
			ActiveMembers:    peer.ActiveMembers,
			WriteCount:       wCnt,
			ReadCount:        rCnt,
			OwnedPackages:    pkgs,
			BlockedPaths:     blockedPaths,
		})
		for _, e := range bbEntries {
			rawContracts = append(rawContracts, BriefContractEntry{
				ID:           e.ID,
				Kind:         e.Kind,
				Domain:       e.Domain,
				Title:        truncateText(e.Title, 120),
				Body:         truncateText(e.Body, 200),
				Files:        slices.Clone(e.Files),
				Status:       e.Status,
				SupersedesID: e.SupersedesID,
				Author:       e.Author,
				SwarmID:      cmp.Or(e.SwarmID, sid),
				UpdatedAt:    e.CreatedAt,
			})
		}
	}
	for _, cs := range recentCompleted {
		rawContracts = append(rawContracts, cs.Contracts...)
	}
	for _, n := range openNotes {
		rawContracts = append(rawContracts, BriefContractEntry{
			ID:           n.ID,
			Kind:         cmp.Or(n.Intent, "note"),
			Title:        truncateText(cmp.Or(n.Title, n.Body), 120),
			Body:         truncateText(n.Body, 200),
			Files:        slices.Clone(n.Paths),
			Status:       cmp.Or(n.Status, collaboration.BlackboardStatusOpen),
			SupersedesID: n.SupersedesID,
			Author:       n.FromSession,
			SwarmID:      n.FromSession,
			UpdatedAt:    n.Timestamp,
		})
	}
	contracts := collapseBriefContracts(rawContracts)
	if len(contracts) > limit {
		contracts = contracts[:limit]
	}

	var waiters []BriefWaitBlocker
	seenWait := make(map[string]struct{})
	for _, l := range allLeases {
		if !l.Pending {
			continue
		}
		for _, h := range allLeases {
			if h.Pending || h.SwarmID == l.SwarmID {
				continue
			}
			if !canonicalPathsOverlap(l.Path, h.Path) {
				continue
			}
			wk := l.SwarmID + "|" + l.TaskName + "|" + l.Path + "|" + h.SwarmID + "|" + h.TaskName
			if _, dup := seenWait[wk]; dup {
				continue
			}
			seenWait[wk] = struct{}{}
			waiters = append(waiters, BriefWaitBlocker{
				WaitingSwarmID: l.SwarmID,
				WaitingTask:    l.TaskName,
				Path:           l.Path,
				HolderSwarmID:  h.SwarmID,
				HolderTask:     h.TaskName,
				HolderAssignee: h.Assignee,
				Mode:           h.Mode,
			})
		}
	}

	var dirtySummary []BriefRepoDirty
	if len(dirtyPaths) > 0 {
		if isMulti && len(perRepoDirty) > 0 {
			for _, name := range slices.Sorted(maps.Keys(perRepoDirty)) {
				cnt := perRepoDirty[name]
				if cnt == 0 {
					continue
				}
				var repoPaths []ActivePathLease
				pfx := name + "/"
				for _, dp := range dirtyPaths {
					if rest, ok := strings.CutPrefix(dp, pfx); ok {
						repoPaths = append(repoPaths, ActivePathLease{Path: rest})
					}
				}
				topDirs, _, _ := summarizeOwnedPackages(repoPaths, 4)
				dirtySummary = append(dirtySummary, BriefRepoDirty{Repo: name, DirtyCount: cnt, TopDirs: topDirs})
			}
		} else {
			var repoPaths []ActivePathLease
			for _, dp := range dirtyPaths {
				repoPaths = append(repoPaths, ActivePathLease{Path: dp})
			}
			topDirs, _, _ := summarizeOwnedPackages(repoPaths, 5)
			dirtySummary = append(dirtySummary, BriefRepoDirty{Repo: filepath.Base(wsKey), DirtyCount: len(dirtyPaths), TopDirs: topDirs})
		}
	}

	return &WorkspaceBrief{
		WSKey:           wsKey,
		IsMultiRepo:     isMulti,
		Branch:          snap.branch,
		HeadSHA:         snap.headSHA,
		RepoFingerprint: snap.repoFP,
		Version:         snap.version,
		BusSeq:          snap.busSeq,
		UnreadCount:     m.computeCallerUnreadCount(wsKey, callerConvID),
		SubRepos:        subRepos,
		ActiveSwarms:    activeSwarms,
		WaitingBlockers: waiters,
		RecentCompleted: recentCompleted,
		Solos:           snap.solos,
		Remotes:         snap.remotes,
		Contracts:       contracts,
		OpenNotes:       openNotes,
		DirtyTotal:      len(dirtyPaths),
		DirtySummary:    dirtySummary,
		Memoria:         m.getMemoriaBriefSummary(),
		UpdatedAt:       snap.updatedAt,
	}, nil
}

func FormatWorkspaceBrief(b *WorkspaceBrief) string {
	if b == nil {
		return "Workspace brief unavailable."
	}
	var out strings.Builder
	fmt.Fprintf(&out, "## Workspace Brief (`%s`)\n", b.WSKey)
	if b.IsMultiRepo {
		fmt.Fprintf(&out, "- **Multi-Repo Parent:** %d repositories | **Dirty:** %d files | **BusSeq:** #%d (unread=%d)\n",
			len(b.SubRepos), b.DirtyTotal, b.BusSeq, b.UnreadCount)
		if len(b.SubRepos) > 0 {
			var parts []string
			for _, sr := range b.SubRepos {
				if sr.DirtyCount > 0 || sr.Branch != "" {
					parts = append(parts, fmt.Sprintf("`%s`(%s, dirty=%d)", sr.Name, cmp.Or(sr.Branch, "-"), sr.DirtyCount))
				}
			}
			if len(parts) > 0 {
				fmt.Fprintf(&out, "- **Repositories:** %s\n", strings.Join(parts, ", "))
			}
		}
	} else {
		fmt.Fprintf(&out, "- **Branch:** `%s` | **Head:** `%.12s` | **Dirty:** %d | **BusSeq:** #%d (unread=%d)\n",
			cmp.Or(b.Branch, "-"), cmp.Or(b.HeadSHA, "-"), b.DirtyTotal, b.BusSeq, b.UnreadCount)
	}
	if b.Memoria != nil && (b.Memoria.VersionPin != "" || b.Memoria.DomainCells > 0 || b.Memoria.PartnerCells > 0) {
		pin := b.Memoria.VersionPin
		if len(pin) > 12 {
			pin = pin[:12]
		}
		fmt.Fprintf(&out, "- **Memoria [advisory]:** room=`%s` pin=`%s` domains=%d partners=%d",
			cmp.Or(b.Memoria.Room, "default"), cmp.Or(pin, "live"), b.Memoria.DomainCells, b.Memoria.PartnerCells)
		if len(b.Memoria.Shifted) > 0 {
			fmt.Fprintf(&out, " shifted=[%s]", strings.Join(b.Memoria.Shifted, ", "))
		}
		out.WriteString("\n")
	}
	if len(b.ActiveSwarms) > 0 {
		fmt.Fprintf(&out, "\n### Active Swarms (%d)\n", len(b.ActiveSwarms))
		for _, sw := range b.ActiveSwarms {
			pkgStr := "no active path leases"
			if len(sw.OwnedPackages) > 0 {
				pkgStr = strings.Join(sw.OwnedPackages, ", ")
			}
			fmt.Fprintf(&out, "- `%s` %q (tasks=%d, members=%d, %dw/%dr): [%s]\n",
				sw.SwarmID, sw.Title, sw.ActiveTasks, sw.ActiveMembers, sw.WriteCount, sw.ReadCount, pkgStr)
		}
	}
	if len(b.WaitingBlockers) > 0 {
		fmt.Fprintf(&out, "\n### Waiting / Blocked Paths (%d)\n", len(b.WaitingBlockers))
		for _, wb := range b.WaitingBlockers {
			fmt.Fprintf(&out, "- `%s` task `%s` waiting on `%s` (held by `%s` `%s` @%s)\n",
				wb.WaitingSwarmID, wb.WaitingTask, wb.Path, wb.HolderSwarmID, wb.HolderTask, wb.HolderAssignee)
		}
	}
	if len(b.RecentCompleted) > 0 {
		fmt.Fprintf(&out, "\n### Recently Completed / Uncommitted (%d)\n", len(b.RecentCompleted))
		for _, cs := range b.RecentCompleted {
			pkgs := strings.Join(cs.Packages, ", ")
			if pkgs == "" {
				pkgs = "none"
			}
			fmt.Fprintf(&out, "- `%s` %q [%s] pkgs=[%s] contracts=%d\n",
				cs.SwarmID, cs.Title, cs.FinalStatus, pkgs, len(cs.Contracts))
		}
	}
	if len(b.Solos) > 0 || len(b.Remotes) > 0 {
		fmt.Fprintf(&out, "\n### Other Active Sessions (solo=%d, remote=%d)\n", len(b.Solos), len(b.Remotes))
		for _, s := range b.Solos {
			claimed := activeSoftClaimPaths(s, time.Now().UTC())
			if len(claimed) > 4 {
				claimed = append(claimed[:4], fmt.Sprintf("+%d", len(claimed)-4))
			}
			fmt.Fprintf(&out, "- [solo] `%s` %s\n", soloOwnerTag(&s), strings.Join(claimed, ", "))
		}
		for _, rs := range b.Remotes {
			fmt.Fprintf(&out, "- [remote:%s] `%s` (branch=`%s`)\n", cmp.Or(rs.HostLabel, rs.PeerPrefix), rs.FullSessionID, cmp.Or(rs.Branch, "-"))
		}
	}
	if len(b.Contracts) > 0 {
		fmt.Fprintf(&out, "\n### Active Contracts, Hazards & Reservations (%d)\n", len(b.Contracts))
		for _, c := range b.Contracts {
			fmt.Fprintf(&out, "- `%s` [%s/%s] (%s): %s\n", c.ID, c.Kind, cmp.Or(c.Domain, "-"), cmp.Or(c.SwarmID, c.Author), c.Title)
		}
	}
	if len(b.DirtySummary) > 0 {
		out.WriteString("\n### Dirty Working-Tree Summary\n")
		for _, ds := range b.DirtySummary {
			fmt.Fprintf(&out, "- `%s`: %d files (%s)\n", ds.Repo, ds.DirtyCount, strings.Join(ds.TopDirs, ", "))
		}
	}
	return out.String()
}
