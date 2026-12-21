package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

// --- Workspace Status, Attribution & Active Listing (SWR Cached) ---

func cloneWorkspaceStatusReport(rep *WorkspaceStatusReport) *WorkspaceStatusReport {
	if rep == nil {
		return nil
	}
	cp := *rep
	cp.Swarms = slices.Clone(rep.Swarms)
	for i := range cp.Swarms {
		cp.Swarms[i].Leases = slices.Clone(cp.Swarms[i].Leases)
	}
	cp.Solos = make([]WorkspaceSoloSession, len(rep.Solos))
	for i := range rep.Solos {
		cp.Solos[i] = cloneSoloSession(&rep.Solos[i])
	}
	cp.Remotes = make([]RemoteWorkspaceSession, len(rep.Remotes))
	for i := range rep.Remotes {
		cp.Remotes[i] = cloneRemoteSession(&rep.Remotes[i])
	}
	cp.Leases, cp.Notes, cp.PeerBlackboard = slices.Clone(rep.Leases), slices.Clone(rep.Notes), slices.Clone(rep.PeerBlackboard)
	cp.SubRepos = slices.Clone(rep.SubRepos)
	cp.DirtyFiles = slices.Clone(rep.DirtyFiles)
	for i := range cp.DirtyFiles {
		cp.DirtyFiles[i].Owners = slices.Clone(rep.DirtyFiles[i].Owners)
		if rep.DirtyFiles[i].LastTouchedAt != nil {
			t := *rep.DirtyFiles[i].LastTouchedAt
			cp.DirtyFiles[i].LastTouchedAt = &t
		}
	}
	return &cp
}

func cloneWorkspaceStatusReports(list []*WorkspaceStatusReport) []*WorkspaceStatusReport {
	out := make([]*WorkspaceStatusReport, len(list))
	for i, rep := range list {
		out[i] = cloneWorkspaceStatusReport(rep)
	}
	return out
}

func (m *Coordinator) computeCallerUnreadCount(wsKey, callerConvID string) (unread int) {
	if callerConvID = strings.TrimSpace(callerConvID); m == nil || m.wsBus == nil || wsKey == "" || callerConvID == "" {
		return 0
	}
	callerSwarmID, _ := m.SwarmIDForConversation(callerConvID)
	rHydrated := m.wsBus.hydrateRoom(wsKey)
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	r := cmp.Or(rHydrated, m.wsBus.rooms[wsKey])
	if r == nil {
		return 0
	}
	lastRead := callerLastReadLocked(r, callerConvID, callerSwarmID)
	if lastRead >= r.busSeq {
		return 0
	}
	for i := unreadEventsStart(r.events, lastRead); i < len(r.events); i++ {
		if r.events[i].Kind != workspaceEventCompactionBoundary && r.events[i].Seq > lastRead {
			unread++
		}
	}
	return unread
}

func (m *Coordinator) WorkspaceStatus(ctx context.Context, req WorkspaceStatusRequest) (*WorkspaceStatusReport, error) {
	callerConvID, wsKey, err := m.requireBusAndWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "")
	if err != nil {
		return nil, err
	}
	ctx = cmp.Or(ctx, context.Background())
	includeDirty := req.IncludeDirty == nil || *req.IncludeDirty
	cacheKey := wsKey + "|dirty=" + strconv.FormatBool(includeDirty)
	rep, err := m.wsBus.statusCache.resolve(m.wsBus, cacheKey, 5*time.Second, func(rCtx context.Context, bg bool) (*WorkspaceStatusReport, uint64, bool, error) {
		startEpoch := m.wsBus.stateEpoch.Load()
		if !bg {
			rCtx = ctx
		}
		fresh, cErr := m.computeWorkspaceStatus(rCtx, WorkspaceStatusRequest{WSKey: wsKey, IncludeDirty: &includeDirty})
		return fresh, startEpoch, cErr == nil && fresh != nil, cErr
	})
	if err == nil && rep != nil && callerConvID != "" {
		rep.UnreadCount = m.computeCallerUnreadCount(wsKey, callerConvID)
	}
	return rep, err
}

type roomPeersSnapshot struct {
	gitCommonDir, repoFP, branch, headSHA string
	isMultiRepo                           bool
	subRepos                              []WorkspaceSubRepo
	version, busSeq                       uint64
	minExpiryNano                         int64
	updatedAt                             time.Time
	localSwarmIDs, siblingWSKeys          []string
	swarmRoots, swarmTitles, branchBySib  map[string]string
	sibMaps                               map[string]roomPathMapping
	solos, siblingSolos                   []WorkspaceSoloSession
	remotes                               []RemoteWorkspaceSession
	recentTouches                         []recentPathTouch
}

func translateSiblingLease(l ActivePathLease, sibMaps map[string]roomPathMapping, baseWSKey string) (ActivePathLease, bool) {
	if l.WorkspaceKey == "" || l.WorkspaceKey == baseWSKey {
		return l, true
	}
	mp, ok := sibMaps[l.WorkspaceKey]
	if !ok || (mp.addPrefix == "" && mp.filterPrefix == "") {
		return l, true
	}
	tp, ok := translateRoomPath(l.Path, mp.addPrefix, mp.filterPrefix)
	if !ok {
		return l, false
	}
	l.Path = tp
	return l, true
}

func (wb *workspaceBus) snapshotRoomPeersLocked(r *workspaceRoom, wsKey string, now time.Time, includeSiblingSolos bool) roomPeersSnapshot {
	snap := roomPeersSnapshot{
		gitCommonDir: r.gitCommonDir, repoFP: r.repoFingerprint, branch: r.branch, headSHA: r.headSHA,
		isMultiRepo: r.isMultiRepo, subRepos: slices.Clone(r.subRepos),
		version: r.version, busSeq: r.busSeq, updatedAt: r.updatedAt, recentTouches: snapshotRecentTouchesLocked(r, now),
		swarmRoots: make(map[string]string), swarmTitles: make(map[string]string), branchBySib: make(map[string]string),
		sibMaps: make(map[string]roomPathMapping),
	}
	trackExp := func(exp time.Time) {
		if !exp.IsZero() && (snap.minExpiryNano == 0 || exp.UnixNano() < snap.minExpiryNano) {
			snap.minExpiryNano = exp.UnixNano()
		}
	}
	seenSwarm := make(map[string]struct{})
	addSwarms := func(rm *workspaceRoom) {
		for sid := range rm.localSwarms {
			snap.swarmRoots[sid], snap.swarmTitles[sid] = cmp.Or(wb.swarms[sid].RootSwarmID, sid), wb.swarms[sid].Title
			if _, dup := seenSwarm[sid]; !dup {
				seenSwarm[sid] = struct{}{}
				snap.localSwarmIDs = append(snap.localSwarmIDs, sid)
			}
		}
	}
	addSwarms(r)
	for _, s := range r.solos {
		if s != nil && !isExpiredAt(s.ExpiresAt, now) {
			trackExp(s.ExpiresAt)
			for _, cl := range s.SoftClaims {
				if cl.ExpiresAt.After(now) {
					trackExp(cl.ExpiresAt)
				}
			}
			snap.solos = append(snap.solos, cloneSoloSession(s))
		}
	}
	for _, otherWK := range wb.relatedRoomKeysLocked(r, wsKey)[1:] {
		snap.siblingWSKeys = append(snap.siblingWSKeys, otherWK)
		if sr := wb.rooms[otherWK]; sr != nil {
			snap.branchBySib[otherWK] = sr.branch
			mp := wb.roomPathMappingLocked(r, sr)
			snap.sibMaps[otherWK] = mp
			addSwarms(sr)
			for _, rt := range snapshotRecentTouchesLocked(sr, now) {
				if mp.addPrefix != "" || mp.filterPrefix != "" {
					tp, ok := translateRoomPath(rt.Path, mp.addPrefix, mp.filterPrefix)
					if !ok {
						continue
					}
					rt.Path = tp
				}
				snap.recentTouches = append(snap.recentTouches, rt)
			}
			if includeSiblingSolos {
				for _, s := range sr.solos {
					if s != nil && !isExpiredAt(s.ExpiresAt, now) {
						snap.siblingSolos = append(snap.siblingSolos, translateSoloSession(s, mp.addPrefix, mp.filterPrefix))
					}
				}
			}
		}
	}
	snap.remotes = wb.collectRemotesForRoomLocked(r, now, trackExp)
	slices.Sort(snap.localSwarmIDs)
	slices.Sort(snap.siblingWSKeys)
	slices.SortFunc(snap.solos, func(a, b WorkspaceSoloSession) int { return cmp.Compare(a.SessionID, b.SessionID) })
	return snap
}

func (m *Coordinator) buildSwarmPeerSummary(ctx context.Context, sid, wsKey, defaultBranch string, leases []ActivePathLease) (WorkspaceSwarmPeer, []model.BlackboardEntry, bool) {
	ls, err := m.readSwarm(sid)
	if err != nil || ls == nil || !ls.Active {
		return WorkspaceSwarmPeer{}, nil, false
	}
	if ls.State.Status != model.SwarmStatusActive {
		return WorkspaceSwarmPeer{}, nil, false
	}
	rootID := ls.State.SwarmID
	if ls.State.Lineage != nil && ls.State.Lineage.RootSwarmID != "" {
		rootID = ls.State.Lineage.RootSwarmID
	}
	peerWS, isIsolated := wsKey, true
	for _, u := range ls.State.WorkspaceURIs {
		if nk := activeconv.NormalizeWorkspaceKey(u); nk == wsKey {
			peerWS, isIsolated = nk, false
			break
		} else if nk != "" {
			peerWS = nk
		}
	}
	activeTasks, activeMembers := 0, 0
	for _, t := range ls.State.Tasks {
		if t != nil && (t.Status == model.TaskStatusActive || t.Status == model.TaskStatusReported || t.Status == model.TaskStatusReviewed) {
			activeTasks++
		}
	}
	for _, mem := range ls.State.Members {
		if mem != nil && mem.State != model.MemberStateKilled {
			activeMembers++
		}
	}
	peer := WorkspaceSwarmPeer{
		SwarmID: ls.State.SwarmID, RootSwarmID: rootID, Title: ls.State.Title,
		Goal: truncateText(ls.State.GoalPurpose, 200), WSKey: peerWS, IsolatedWorktree: isIsolated,
		ActiveTasks: activeTasks, ActiveMembers: activeMembers, Leases: leases,
	}

	if isIsolated && peerWS != "" {
		peer.Branch = m.wsBus.resolveRepoIdentity(ctx, peerWS, 80*time.Millisecond).branch
	} else {
		peer.Branch = defaultBranch
	}
	var bbEntries []model.BlackboardEntry
	if m.views != nil {
		bbEntries = m.views.Blackboard(sid, []string{collaboration.BlackboardKindContract, collaboration.BlackboardKindHazard, collaboration.BlackboardKindInterfaceReservation})
	}
	return peer, bbEntries, true
}

func (m *Coordinator) computeWorkspaceStatus(ctx context.Context, req WorkspaceStatusRequest) (*WorkspaceStatusReport, error) {
	wsKey := cmp.Or(req.WSKey, m.resolveWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID))
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	rHydrated, id, now := m.wsBus.hydrateRoom(wsKey), m.wsBus.resolveRepoIdentity(ctx, wsKey, repoIdentityTimeout), m.wsBus.now()
	var notes []WorkspaceEvent
	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(rHydrated, wsKey, id, now)
	effectiveNotes, closedNoteIDs := LatestEffectiveWorkspaceNotes(r.events)
	for _, ev := range effectiveNotes {
		id := workspaceNoteCanonicalID(ev)
		if id != "" && closedNoteIDs[id] {
			continue
		}
		notes = append(notes, ev)
	}
	if len(notes) > 50 {
		notes = notes[len(notes)-50:]
	}
	snap := m.wsBus.snapshotRoomPeersLocked(r, wsKey, now, false)
	m.wsBus.mu.Unlock()
	m.syncRoomRepoMounts(wsKey)

	leases := m.pathIndex.Snapshot([]string{wsKey})
	leasesBySwarm := make(map[string][]ActivePathLease)
	for _, l := range m.pathIndex.Snapshot(append([]string{wsKey}, snap.siblingWSKeys...)) {
		tl, ok := translateSiblingLease(l, snap.sibMaps, wsKey)
		if !ok {
			continue
		}
		leasesBySwarm[tl.SwarmID] = append(leasesBySwarm[tl.SwarmID], tl)
	}
	var swarmPeers []WorkspaceSwarmPeer
	var bbLayers [][]model.BlackboardEntry
	for _, sid := range snap.localSwarmIDs {
		if peer, bbEntries, ok := m.buildSwarmPeerSummary(ctx, sid, wsKey, snap.branch, leasesBySwarm[sid]); ok {
			swarmPeers = append(swarmPeers, peer)
			if len(bbEntries) > 0 {
				bbLayers = append(bbLayers, bbEntries)
			}
		}
	}
	var peerBB []model.BlackboardEntry
	if len(bbLayers) > 0 {
		peerBB = collaboration.MergeAncestorEntries(model.BlackboardQuery{Limit: 100}, bbLayers...)
	}
	var dirtyFiles []WorkspaceDirtyFile
	var dirtyUnmerged bool
	subRepos := slices.Clone(snap.subRepos)
	if req.IncludeDirty == nil || *req.IncludeDirty {
		if dPaths, hasUnmerged, perRepoDirty, dErr := m.wsBus.cachedDirtyPaths(ctx, wsKey); dErr == nil {
			dirtyUnmerged = hasUnmerged
			if snap.isMultiRepo && len(subRepos) > 0 && len(perRepoDirty) > 0 {
				for i := range subRepos {
					subRepos[i].DirtyCount = perRepoDirty[subRepos[i].Name]
				}
			}
			if len(dPaths) > 0 {
				snap.recentTouches = append(snap.recentTouches, m.collectSettledPathTouches(wsKey, now)...)
			}
			for _, dp := range dPaths {
				owners, scope, touchedAt := m.attributePathOwners(wsKey, dp, snap.siblingWSKeys, snap.sibMaps, snap.solos, snap.remotes, snap.recentTouches)
				dirtyFiles = append(dirtyFiles, WorkspaceDirtyFile{Path: dp, Owners: owners, Scope: scope, LastTouchedAt: touchedAt})
			}
		}
	}
	return &WorkspaceStatusReport{
		WSKey: wsKey, GitCommonDir: snap.gitCommonDir, RepoFingerprint: snap.repoFP, Branch: snap.branch, HeadSHA: snap.headSHA,
		IsMultiRepo: snap.isMultiRepo, SubRepos: subRepos,
		Version: snap.version, BusSeq: snap.busSeq, UnreadCount: m.computeCallerUnreadCount(wsKey, req.CallerConvID),
		Swarms: swarmPeers, Solos: snap.solos, Remotes: snap.remotes, Leases: leases,
		DirtyFiles: dirtyFiles, DirtyUnmerged: dirtyUnmerged, Notes: notes, PeerBlackboard: peerBB, UpdatedAt: snap.updatedAt,
	}, nil
}

func soloOwnerTag(s *WorkspaceSoloSession) string {
	if s == nil {
		return ""
	}
	if s.Label != "" {
		return s.SessionID + " (" + s.Label + ")"
	}
	return s.SessionID
}

func recordRecentTouchLocked(r *workspaceRoom, rawPath, owner string, touchedAt time.Time, exactEdit bool, now time.Time) {
	if r == nil || owner == "" {
		return
	}
	canon, _, err := SanitizePathPattern(rawPath)
	if err != nil || canon == "" {
		return
	}
	touchedAt = cmp.Or(touchedAt, now)
	if !touchedAt.Add(defaultRecentTouchTTL).After(now) {
		return
	}
	if prev, ok := r.recentTouches[canon]; ok {
		if prev.TouchedAt.After(touchedAt) || (prev.TouchedAt.Equal(touchedAt) && prev.ExactEdit && !exactEdit) {
			return
		}
		if prev.TouchedAt.Equal(touchedAt) && prev.ExactEdit == exactEdit && prev.Owner != "" && !strings.Contains(prev.Owner, owner) {
			owner = prev.Owner + ", " + owner
		}
	}
	if len(r.recentTouches) >= maxRecentTouchesPerRoom {
		var oldestPath string
		var oldestTime time.Time
		for k, v := range r.recentTouches {
			if !v.TouchedAt.Add(defaultRecentTouchTTL).After(now) {
				delete(r.recentTouches, k)
			} else if oldestPath == "" || v.TouchedAt.Before(oldestTime) {
				oldestPath, oldestTime = k, v.TouchedAt
			}
		}
		if len(r.recentTouches) >= maxRecentTouchesPerRoom && oldestPath != "" {
			delete(r.recentTouches, oldestPath)
		}
	}
	r.recentTouches[canon] = recentPathTouch{Path: canon, Owner: owner, TouchedAt: touchedAt, ExactEdit: exactEdit}
}

func snapshotRecentTouchesLocked(r *workspaceRoom, now time.Time) []recentPathTouch {
	if r == nil || len(r.recentTouches) == 0 {
		return nil
	}
	out := make([]recentPathTouch, 0, len(r.recentTouches))
	for _, rt := range r.recentTouches {
		if rt.TouchedAt.Add(defaultRecentTouchTTL).After(now) {
			out = append(out, rt)
		}
	}
	return out
}

func (m *Coordinator) collectSettledPathTouches(wsKey string, now time.Time) []recentPathTouch {
	if m == nil || wsKey == "" {
		return nil
	}
	cutoff := now.Add(-defaultRecentTouchTTL)
	candidates := m.readSwarmsForSettledTouches(cutoff, wsKey)
	var out []recentPathTouch
	for _, ls := range candidates {
		if ls == nil {
			continue
		}
		if st := ls.State; st != nil && (st.UpdatedAt.IsZero() || st.UpdatedAt.After(cutoff)) && slices.Contains(NormalizeBusWSKeys(st.WorkspaceURIs), wsKey) {
			for _, t := range st.Tasks {
				if t == nil || t.ReadOnly || len(t.OwnedPaths) == 0 || t.Status == model.TaskStatusUnclaimed || t.Status == model.TaskStatusWaitingDeps || t.Status == model.TaskStatusWaitingGate {
					continue
				}
				if t.Assignee != "" && st.Members[t.Assignee] != nil && st.Members[t.Assignee].WorkspaceMode == model.WorkspaceWorktree {
					continue
				}
				if ts := cmp.Or(t.UpdatedAt, st.UpdatedAt); ts.After(cutoff) {
					owner := st.SwarmID
					if t.Assignee != "" {
						owner = st.SwarmID + "/@" + t.Assignee
					}
					for _, raw := range t.OwnedPaths {
						if canon, _, err := SanitizePathPattern(raw); err == nil && canon != "" {
							out = append(out, recentPathTouch{Path: canon, Owner: owner, TouchedAt: ts})
						}
					}
				}
			}
		}
	}
	return out
}

func (m *Coordinator) attributePathOwners(wsKey, relPath string, siblingWSKeys []string, sibMaps map[string]roomPathMapping, solos []WorkspaceSoloSession, remotes []RemoteWorkspaceSession, recentTouches []recentPathTouch) ([]string, string, *time.Time) {
	canon, _, err := SanitizePathPattern(relPath)
	if err != nil {
		return []string{"unattributed"}, "unattributed", nil
	}
	var owners []string
	scope := ""
	addOwner := func(o, s string) {
		if o != "" && !slices.Contains(owners, o) {
			owners = append(owners, o)
		}
		scope = cmp.Or(scope, s)
	}
	for _, l := range m.pathIndex.MatchPath(wsKey, canon) {
		tag := l.SwarmID
		if l.Assignee != "" {
			tag = l.SwarmID + "/@" + l.Assignee
		}
		addOwner(tag, "local_hard")
	}
	now := m.wsBus.now()
	for _, s := range solos {
		if _, ok := matchSoloSoftPath(canon, s, now); ok {
			addOwner(soloOwnerTag(&s), "local_soft")
		}
	}
	for _, sibWK := range siblingWSKeys {
		sibPath := canon
		label := " (worktree)"
		if mp, ok := sibMaps[sibWK]; ok && (mp.addPrefix != "" || mp.filterPrefix != "") {
			tp, ok := translateRoomPath(canon, mp.filterPrefix, mp.addPrefix)
			if !ok {
				continue
			}
			sibPath = tp
			if mp.addPrefix != "" {
				label = " (sub-repo)"
			} else if mp.filterPrefix != "" {
				label = " (parent-ws)"
			}
		}
		for _, l := range m.pathIndex.MatchPath(sibWK, sibPath) {
			addOwner(l.SwarmID+label, "isolated_worktree")
		}
	}
	for _, rs := range remotes {
		if _, ok := pathsOverlapAny(canon, rs.WritePaths); ok {
			addOwner(rs.FullSessionID, "remote_host")
		} else if _, ok := pathsOverlapAny(canon, rs.SoftPaths); ok {
			addOwner(rs.FullSessionID, "remote_host")
		}
	}
	if len(owners) > 0 {
		return owners, scope, nil
	}
	var bestOwners []string
	var bestTime time.Time
	var bestExact bool
	for _, rt := range recentTouches {
		if rt.Owner == "" || !rt.TouchedAt.Add(defaultRecentTouchTTL).After(now) || !canonicalPathsOverlap(canon, rt.Path) {
			continue
		}
		if len(bestOwners) == 0 || rt.TouchedAt.After(bestTime) || (rt.TouchedAt.Equal(bestTime) && rt.ExactEdit && !bestExact) {
			bestOwners, bestTime, bestExact = []string{rt.Owner}, rt.TouchedAt, rt.ExactEdit
		} else if rt.TouchedAt.Equal(bestTime) && rt.ExactEdit == bestExact && !slices.Contains(bestOwners, rt.Owner) {
			bestOwners = append(bestOwners, rt.Owner)
		}
	}
	if len(bestOwners) > 0 {
		slices.Sort(bestOwners)
		return bestOwners, "last_touched", &bestTime
	}
	return []string{"unattributed"}, "unattributed", nil
}

func (m *Coordinator) computeActiveWorkspaces(ctx context.Context, bypassStatusCache bool) []*WorkspaceStatusReport {
	now := m.wsBus.now()
	var keys []string
	m.wsBus.mu.Lock()
	for wk, r := range m.wsBus.rooms {
		if m.wsBus.isRoomActiveLocked(r, now) {
			keys = append(keys, wk)
		}
	}
	m.wsBus.mu.Unlock()
	slices.Sort(keys)
	if len(keys) == 0 {
		return []*WorkspaceStatusReport{}
	}
	results := make([]*WorkspaceStatusReport, len(keys))
	sem := make(chan struct{}, min(listWorkspacesWorkers, len(keys)))
	var wg sync.WaitGroup
	for i, wk := range keys {
		wg.Add(1)
		go func(idx int, key string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			var rep *WorkspaceStatusReport
			var err error
			if bypassStatusCache {
				rep, err = m.computeWorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: key})
			} else {
				rep, err = m.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: key})
			}
			if err == nil && rep != nil {
				results[idx] = rep
			}
		}(i, wk)
	}
	wg.Wait()
	return slices.DeleteFunc(results, func(r *WorkspaceStatusReport) bool { return r == nil })
}

func (m *Coordinator) ListActiveWorkspaces(ctx context.Context) ([]*WorkspaceStatusReport, error) {
	if m == nil || m.wsBus == nil {
		return nil, nil
	}
	ctx = cmp.Or(ctx, context.Background())
	return m.wsBus.listCache.resolve(m.wsBus, "active", 5*time.Second, func(rCtx context.Context, bg bool) ([]*WorkspaceStatusReport, uint64, bool, error) {
		startEpoch := m.wsBus.stateEpoch.Load()
		if !bg {
			rCtx = ctx
		}
		return m.computeActiveWorkspaces(rCtx, bg), startEpoch, true, nil
	})
}

func (m *Coordinator) AnnotateDirtyOverlapError(parentWT string, err error) error {
	var overlapErr *worktree.DirtyOverlapError
	if !errors.As(err, &overlapErr) || overlapErr == nil || len(overlapErr.Paths) == 0 {
		return err
	}
	wsKey := activeconv.NormalizeWorkspaceKey(parentWT)
	if wsKey == "" || m == nil || m.wsBus == nil {
		return err
	}
	now := m.wsBus.now()
	var snap roomPeersSnapshot
	m.wsBus.mu.Lock()
	if r := m.wsBus.rooms[wsKey]; r != nil {
		snap = m.wsBus.snapshotRoomPeersLocked(r, wsKey, now, false)
	}
	m.wsBus.mu.Unlock()
	snap.recentTouches = append(snap.recentTouches, m.collectSettledPathTouches(wsKey, now)...)
	var hints, pingTargets []string
	for _, p := range overlapErr.Paths {
		owners, _, _ := m.attributePathOwners(wsKey, p, snap.siblingWSKeys, snap.sibMaps, snap.solos, snap.remotes, snap.recentTouches)
		hints = append(hints, fmt.Sprintf("%s (owner: %s)", p, strings.Join(owners, ", ")))
		for _, o := range owners {
			if target := strings.Split(strings.Split(o, "/")[0], " ")[0]; o != "unattributed" && target != "" && !slices.Contains(pingTargets, target) {
				pingTargets = append(pingTargets, target)
			}
		}
	}
	ping := ""
	if len(pingTargets) > 0 {
		ping = fmt.Sprintf("; coordinate via nex_workspace(action=\"message\", to=%q, intent=\"request_reply\", paths=%q, text=\"...\")", pingTargets[0], overlapErr.Paths)
	}
	return fmt.Errorf("%w [overlap owners: %s%s]", err, strings.Join(hints, "; "), ping)
}
