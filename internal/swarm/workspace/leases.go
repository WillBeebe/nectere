package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

// --- Swarm Workspace Registration & Lease Notifications ---

func (m *Coordinator) RegisterSwarmWorkspace(swarmID, title, goal string, wsURIs []string) {
	m.RegisterSwarmWorkspaceWithRoot(swarmID, swarmID, title, goal, wsURIs)
}

func (m *Coordinator) RegisterSwarmWorkspaceWithRoot(swarmID, rootSwarmID, title, goal string, wsURIs []string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	rootSwarmID = cmp.Or(strings.TrimSpace(rootSwarmID), swarmID)
	isChild, keys := rootSwarmID != swarmID, NormalizeBusWSKeys(wsURIs)
	if len(keys) == 0 {
		return
	}
	m.wsBus.hydrateRooms(keys)
	now := m.wsBus.now()
	var changedWS []string
	var seqs []uint64
	m.wsBus.mu.Lock()
	m.wsBus.swarms[swarmID] = localSwarmMeta{SwarmID: swarmID, RootSwarmID: rootSwarmID, Title: title, Goal: goal, WSKeys: slices.Clone(keys)}
	for _, wk := range keys {
		r := m.wsBus.ensureRoomLocked(wk)
		if r == nil {
			continue
		}
		_, rootPresent := r.localSwarms[rootSwarmID]
		r.localSwarms[swarmID] = struct{}{}
		m.wsBus.stateEpoch.Add(1)
		if !isChild || !rootPresent {
			m.wsBus.bumpRoomLocked(r, now, true)
			changedWS, seqs = append(changedWS, wk), append(seqs, r.busSeq)
		}
	}
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(changedWS, seqs, swarmID, true)
}

func (m *Coordinator) RegisterWorktreeWorkspace(swarmID string, wt *worktree.Info) {
	if m == nil || m.wsBus == nil || wt == nil {
		return
	}
	wtKey := activeconv.NormalizeWorkspaceKey(wt.Path)
	if wtKey == "" || wtKey == defaultWorkspaceTrieKey {
		return
	}
	commonDir, repoRootKey, now := activeconv.NormalizeWorkspaceKey(wt.CommonGitDir), activeconv.NormalizeWorkspaceKey(wt.RepoRoot), m.wsBus.now()
	m.wsBus.mu.Lock()
	if r := m.wsBus.ensureRoomLocked(wtKey); r != nil {
		var repoFP string
		if pr := m.wsBus.rooms[repoRootKey]; pr != nil && repoRootKey != "" {
			commonDir, repoFP = cmp.Or(commonDir, pr.gitCommonDir), pr.repoFingerprint
		}
		m.wsBus.updateRoomRepoIdentityLocked(r, repoIdentityInfo{topLevel: wtKey, commonDir: commonDir, branch: wt.Branch, headSHA: wt.BaseCommit, fingerprint: repoFP, fetchedAt: now}, now)
	}
	m.wsBus.mu.Unlock()
}

func (m *Coordinator) UnregisterSwarmWorkspace(swarmID string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	var finalStatus string
	var completedSum CompletedSwarmSummary
	var hasCompleted bool
	if ls, err := m.readSwarm(swarmID); err == nil && ls != nil {
		if ls.State != nil {
			finalStatus = ls.State.Status
		}
		if isTerminalNoteResolveStatus(finalStatus) {
			_ = m.ResolveSwarmWorkspaceNotes(swarmID, finalStatus)
		}
		var wsKeys []string
		completedSum, wsKeys = m.collectCompletedSwarmSnapshot(swarmID)
		for _, wk := range wsKeys {
			_ = m.wsBus.resolveRepoIdentity(context.Background(), wk, 200*time.Millisecond)
		}
		completedSum.FinalStatus = cmp.Or(completedSum.FinalStatus, cmp.Or(finalStatus, "ended"))
		hasCompleted = completedSum.SwarmID != "" && (len(completedSum.TouchedPaths) > 0 || len(completedSum.Contracts) > 0)
	}
	now := m.wsBus.now()
	var changedWS []string
	var seqs []uint64
	type briefFlushRec struct {
		wsKey string
		items []CompletedSwarmSummary
	}
	var briefFlushes []briefFlushRec

	recordSummaryForRoomLocked := func(targetR, sourceR *workspaceRoom) {
		if !hasCompleted || targetR == nil {
			return
		}
		sum := cloneCompletedSummary(completedSum)
		if sourceR != nil && targetR != sourceR {
			mp := m.wsBus.roomPathMappingLocked(targetR, sourceR)
			if mp.addPrefix == "" && mp.filterPrefix == "" && sourceR.gitCommonDir != targetR.gitCommonDir {
				return
			}
			if mp.addPrefix != "" || mp.filterPrefix != "" {
				sum.TouchedPaths = translateRoomPaths(sum.TouchedPaths, mp.addPrefix, mp.filterPrefix)
				pkgSeen := make(map[string]struct{})
				sum.Packages = nil
				for _, tp := range sum.TouchedPaths {
					d := HookPathDir(tp)
					if _, dup := pkgSeen[d]; !dup {
						pkgSeen[d] = struct{}{}
						sum.Packages = append(sum.Packages, d)
					}
				}
				slices.Sort(sum.Packages)
				for i := range sum.Contracts {
					sum.Contracts[i].Files = translateRoomPaths(sum.Contracts[i].Files, mp.addPrefix, mp.filterPrefix)
				}
			}
		}
		heads := make(map[string]string, len(targetR.subRepos)+1)
		if targetR.headSHA != "" {
			heads["."] = targetR.headSHA
		}
		for _, sr := range targetR.subRepos {
			if sr.Name != "" && sr.HeadSHA != "" {
				heads[sr.Name] = sr.HeadSHA
			}
		}
		if len(heads) > 0 {
			sum.SubRepoHEADs = heads
		}
		m.wsBus.recordCompletedSwarmLocked(targetR, sum)
		briefFlushes = append(briefFlushes, briefFlushRec{wsKey: targetR.wsKey, items: slices.Clone(targetR.completed)})
	}

	m.wsBus.mu.Lock()
	delete(m.wsBus.swarms, swarmID)
	var unregisteredRooms []*workspaceRoom
	for wk, r := range m.wsBus.rooms {
		if r != nil {
			if _, had := r.localSwarms[swarmID]; had {
				delete(r.localSwarms, swarmID)
				delete(r.swarmCursors, swarmID)
				m.wsBus.bumpRoomLocked(r, now, true)
				changedWS, seqs = append(changedWS, wk), append(seqs, r.busSeq)
				unregisteredRooms = append(unregisteredRooms, r)
			}
		}
	}
	if hasCompleted {
		recordedRooms := make(map[string]struct{}, len(unregisteredRooms))
		for _, r := range unregisteredRooms {
			recordedRooms[r.wsKey] = struct{}{}
			recordSummaryForRoomLocked(r, r)
			for _, relWK := range m.wsBus.relatedRoomKeysLocked(r, r.wsKey)[1:] {
				if _, done := recordedRooms[relWK]; done {
					continue
				}
				if parentR := m.wsBus.rooms[relWK]; parentR != nil && parentR.isMultiRepo {
					recordedRooms[relWK] = struct{}{}
					recordSummaryForRoomLocked(parentR, r)
				}
			}
		}
	}
	m.wsBus.mu.Unlock()
	for _, bf := range briefFlushes {
		m.wsBus.flushBriefDisk(bf.wsKey, bf.items)
	}
	m.notifyWorkspaceChanges(changedWS, seqs, swarmID, false)
	m.fireSoftLeaseWatchers(changedWS, swarmID, nil, fmt.Sprintf("swarm %s finished (%s)", swarmID, cmp.Or(finalStatus, "ended")))
}

func (m *Coordinator) NotifyWorkspaceLeaseChanged(swarmID string, wsURIs []string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	keys, now := NormalizeBusWSKeys(wsURIs), m.wsBus.now()
	if len(keys) == 0 {
		m.wsBus.mu.Lock()
		keys = slices.Clone(m.wsBus.swarms[swarmID].WSKeys)
		m.wsBus.mu.Unlock()
	}
	var leases []ActivePathLease
	if m.pathIndex != nil && len(keys) > 0 {
		leases = m.pathIndex.Snapshot(keys)
	}
	seqs := make([]uint64, len(keys))
	m.wsBus.mu.Lock()
	for i, wk := range keys {
		m.wsBus.invalidateLeaseCachesLocked(wk)
		if r := m.wsBus.ensureRoomLocked(wk); r != nil {
			for _, l := range leases {
				if l.WorkspaceKey == wk && l.Mode == "write" && !l.Pending {
					owner := l.SwarmID
					if l.Assignee != "" {
						owner = l.SwarmID + "/@" + l.Assignee
					}
					recordRecentTouchLocked(r, l.Path, owner, now, false, now)
				}
			}
			m.wsBus.bumpRoomLocked(r, now, false)
			seqs[i] = r.busSeq
		}
	}
	m.wsBus.mu.Unlock()
	if len(keys) > 0 {
		m.syncRoomRepoMounts(keys[0])
	}
	m.notifyWorkspaceChanges(keys, seqs, swarmID, false)
	m.fireSoftLeaseWatchers(keys, swarmID, nil, fmt.Sprintf("swarm %s updated or released path leases", swarmID))
}

// --- Inbound Comlink v2 Mesh Ingestion & Outbound Export ---

func (wb *workspaceBus) peerRepoAndSessionCountsLocked(peerNum, repoFP string) (otherRepos, otherSessions, sameRepoSessions int) {
	for fp, sessions := range wb.remoteByFP {
		hasPeer := false
		for _, s := range sessions {
			if s != nil && s.PeerNumber == peerNum {
				hasPeer = true
				if fp == repoFP {
					sameRepoSessions++
				} else {
					otherSessions++
				}
			}
		}
		if hasPeer && fp != repoFP {
			otherRepos++
		}
	}
	return
}

func (wb *workspaceBus) bumpLocalRoomsForFPLocked(repoFP string, now time.Time) []string {
	var touched []string
	wb.stateEpoch.Add(1)
	for wk := range wb.byRepoFP[repoFP] {
		if r := wb.rooms[wk]; r != nil {
			r.version, r.updatedAt = r.version+1, now
			wb.syncRoomMarkerLocked(r, now)
			touched = append(touched, wk)
		}
	}
	return touched
}

func newRemoteWorkspaceSessionRecord(peerNum, peerPrefix, peerPubID, repoFP, sid, hostLabel, kind, title, goal, branch, headSHA string, w, r, s []string, leaseSeq uint64, now, exp time.Time) *RemoteWorkspaceSession {
	rem := maxPathsPerRemoteSession
	wp, u1 := sanitizeRemotePaths(w, rem)
	rp, u2 := sanitizeRemotePaths(r, rem-u1)
	sp, _ := sanitizeRemotePaths(s, rem-u1-u2)
	return &RemoteWorkspaceSession{
		PeerNumber: peerNum, PeerPrefix: peerPrefix, PeerPubID: peerPubID, HostLabel: strings.TrimSpace(hostLabel), RepoFingerprint: repoFP,
		SessionID: sid, FullSessionID: "peer:" + peerPrefix + ":" + sid, Kind: cmp.Or(strings.TrimSpace(kind), "swarm"),
		Title: truncateText(strings.TrimSpace(title), 120), Goal: truncateText(strings.TrimSpace(goal), 240),
		Branch: strings.TrimSpace(branch), HeadSHA: strings.TrimSpace(headSHA), WritePaths: wp, ReadPaths: rp, SoftPaths: sp,
		LeaseSeq: leaseSeq, UpdatedAt: now, ExpiresAt: exp,
	}
}

func (m *Coordinator) IngestRemoteWorkspaceAnnounce(peerNum, peerPubID string, msg RemoteWorkspaceAnnounce) bool {
	peerNum, repoFP := strings.TrimSpace(peerNum), strings.TrimSpace(msg.RepoFingerprint)
	if m == nil || m.wsBus == nil || peerNum == "" || repoFP == "" {
		return false
	}
	peerPrefix, now := shortStr(peerNum, 12), m.wsBus.now()
	exp := now.Add(clampTTLSec(msg.TTLSeconds, defaultRemoteSessionTTL, minRemoteSessionTTL, maxRemoteSessionTTL))

	m.wsBus.mu.Lock()
	existingRepos, otherSessions, _ := m.wsBus.peerRepoAndSessionCountsLocked(peerNum, repoFP)
	if len(msg.Sessions) > 0 && existingRepos >= maxRemoteReposPerPeer {
		m.wsBus.mu.Unlock()
		return false
	}
	fpMap := m.wsBus.remoteByFP[repoFP]
	if fpMap == nil && len(msg.Sessions) > 0 {
		fpMap = make(map[string]*RemoteWorkspaceSession)
		m.wsBus.remoteByFP[repoFP] = fpMap
	}
	prevLive := make(map[string]*RemoteWorkspaceSession)
	for k, s := range fpMap {
		if s != nil && s.PeerNumber == peerNum {
			if s.ExpiresAt.IsZero() || s.ExpiresAt.After(now) {
				prevLive[k] = s
			}
			delete(fpMap, k)
		}
	}
	budget, nextLive := max(maxRemoteSessionsLimit()-otherSessions, 0), make(map[string]*RemoteWorkspaceSession)
	for _, s := range msg.Sessions {
		if len(nextLive) >= budget {
			break
		}
		sid := strings.TrimSpace(s.SessionID)
		key := peerNum + "|" + sid
		if sid == "" || nextLive[key] != nil {
			continue
		}
		rec := newRemoteWorkspaceSessionRecord(peerNum, peerPrefix, peerPubID, repoFP, sid, cmp.Or(strings.TrimSpace(s.HostLabel), strings.TrimSpace(msg.HostLabel)),
			s.Kind, s.Title, s.Goal, cmp.Or(strings.TrimSpace(s.Branch), strings.TrimSpace(msg.Branch)), cmp.Or(strings.TrimSpace(s.HeadSHA), strings.TrimSpace(msg.HeadSHA)),
			s.WritePaths, s.ReadPaths, s.SoftPaths, s.LeaseSeq, now, exp)
		fpMap[key], nextLive[key] = rec, rec
	}
	if fpMap != nil && len(fpMap) == 0 {
		delete(m.wsBus.remoteByFP, repoFP)
	}
	changed := len(prevLive) != len(nextLive)
	for k, nv := range nextLive {
		if changed || !remoteSessionProjectionEqual(prevLive[k], nv) {
			changed = true
			break
		}
	}
	var touched []string
	if changed {
		touched = m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
	} else if len(nextLive) > 0 || len(prevLive) > 0 {
		m.wsBus.stateEpoch.Add(1)
	}
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(touched, nil, "", false)
	return false
}

func (m *Coordinator) IngestRemoteWorkspaceLeaseDelta(peerNum, peerPubID string, delta RemoteWorkspaceLeaseDelta) bool {
	peerNum, repoFP, sid := strings.TrimSpace(peerNum), strings.TrimSpace(delta.RepoFingerprint), strings.TrimSpace(delta.SessionID)
	if m == nil || m.wsBus == nil || peerNum == "" || repoFP == "" || sid == "" {
		return false
	}
	peerPrefix, now, key, needFullSync := shortStr(peerNum, 12), m.wsBus.now(), peerNum+"|"+sid, false

	m.wsBus.mu.Lock()
	fpMap := m.wsBus.remoteByFP[repoFP]
	existing := fpMap[key]
	if existing != nil && delta.LeaseSeq <= existing.LeaseSeq {
		m.wsBus.mu.Unlock()
		return false
	}
	if delta.Removed {
		if existing == nil {
			m.wsBus.mu.Unlock()
			return false
		}
		if delete(fpMap, key); len(fpMap) == 0 {
			delete(m.wsBus.remoteByFP, repoFP)
		}
		touched := m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
		m.wsBus.mu.Unlock()
		m.notifyWorkspaceChanges(touched, nil, "", false)
		return false
	}
	if existing == nil {
		existingRepos, otherSessions, sameRepoSessions := m.wsBus.peerRepoAndSessionCountsLocked(peerNum, repoFP)
		if (sameRepoSessions == 0 && existingRepos >= maxRemoteReposPerPeer) || otherSessions+sameRepoSessions >= maxRemoteSessionsLimit() {
			m.wsBus.mu.Unlock()
			return false
		}
		needFullSync = delta.LeaseSeq > 1
		if fpMap == nil {
			fpMap = make(map[string]*RemoteWorkspaceSession)
			m.wsBus.remoteByFP[repoFP] = fpMap
		}
	} else {
		needFullSync = delta.LeaseSeq > existing.LeaseSeq+1
	}
	hostLabel, title, goal := strings.TrimSpace(delta.HostLabel), strings.TrimSpace(delta.Title), strings.TrimSpace(delta.Goal)
	branch, headSHA, kind := strings.TrimSpace(delta.Branch), strings.TrimSpace(delta.HeadSHA), strings.TrimSpace(delta.Kind)
	if existing != nil {
		hostLabel, title, goal = cmp.Or(hostLabel, existing.HostLabel), cmp.Or(title, existing.Title), cmp.Or(goal, existing.Goal)
		branch, headSHA, kind = cmp.Or(branch, existing.Branch), cmp.Or(headSHA, existing.HeadSHA), cmp.Or(kind, existing.Kind)
	}
	fpMap[key] = newRemoteWorkspaceSessionRecord(peerNum, peerPrefix, peerPubID, repoFP, sid, hostLabel, kind, title, goal, branch, headSHA,
		delta.WritePaths, delta.ReadPaths, delta.SoftPaths, delta.LeaseSeq, now, now.Add(defaultRemoteSessionTTL))
	touched := m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(touched, nil, "", false)
	return needFullSync
}

func (m *Coordinator) ingestRemoteEventForRepoFP(peerNum, peerPubID string, ev WorkspaceEvent, prep func(*WorkspaceEvent), perRoom func(*workspaceRoom, *WorkspaceEvent)) ([]wsBusSeq, []WorkspaceEvent, error) {
	peerNum, repoFP := strings.TrimSpace(peerNum), strings.TrimSpace(ev.RepoFingerprint)
	if m == nil || m.wsBus == nil {
		return nil, nil, errors.New("workspace bus unavailable")
	}
	if peerNum == "" || repoFP == "" {
		return nil, nil, errors.New("peer number and repo_fingerprint are required")
	}
	peerPrefix, now := shortStr(peerNum, 12), m.wsBus.now()
	ev.Paths, _ = SanitizePathList(ev.Paths)
	ev.FromHost, ev.OriginPubID = peerPrefix, peerPubID
	if expectedPrefix := "peer:" + peerPrefix + ":"; ev.FromSession == "" {
		ev.FromSession = "peer:" + peerPrefix
	} else if !strings.HasPrefix(ev.FromSession, expectedPrefix) {
		ev.FromSession = expectedPrefix + ev.FromSession
	}
	prep(&ev)

	m.wsBus.mu.Lock()
	fpKeys := slices.Sorted(maps.Keys(m.wsBus.byRepoFP[repoFP]))
	m.wsBus.mu.Unlock()
	m.wsBus.hydrateRooms(fpKeys)

	var wsSeqs []wsBusSeq
	var events []WorkspaceEvent
	var flushed []*workspaceRoom
	m.wsBus.mu.Lock()
	for _, wk := range fpKeys {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		if _, dup := r.originMsgIDs[ev.OriginMsgID]; ev.OriginMsgID != "" && dup {
			continue
		}
		inEv := ev
		inEv.Timestamp = now
		if r.isMultiRepo {
			if subName := r.subRepoByFP[repoFP]; subName != "" {
				inEv.Paths = translateRoomPaths(inEv.Paths, subName, "")
			}
		}
		if perRoom != nil {
			perRoom(r, &inEv)
		}
		if stored, err := m.wsBus.appendEventLocked(r, inEv); err == nil {
			flushed, wsSeqs, events = append(flushed, r), append(wsSeqs, wsBusSeq{wk, stored.Seq}), append(events, stored)
		}
	}
	m.wsBus.mu.Unlock()
	for _, r := range flushed {
		_ = m.wsBus.flushRoomDisk(r)
	}
	return wsSeqs, events, nil
}

func (m *Coordinator) IngestRemoteWorkspaceMessage(peerNum, peerPubID string, ev WorkspaceEvent) error {
	wsSeqs, events, err := m.ingestRemoteEventForRepoFP(peerNum, peerPubID, ev, func(e *WorkspaceEvent) {
		if e.Kind != WorkspaceEventMessage && e.Kind != WorkspaceEventLeaseRequest && e.Kind != WorkspaceEventLeaseYielded && e.Kind != WorkspaceEventOverlapNotice {
			// The compatibility normalization below must not turn an unknown
			// event into a suppressible FYI. Preserve an explicit wake request.
			if e.Wake != nil && !*e.Wake {
				e.Wake = nil
			}
			e.Kind = WorkspaceEventMessage
			if e.Intent == "lease_request" {
				e.Kind = WorkspaceEventLeaseRequest
			} else if e.Intent == "lease_yielded" {
				e.Kind = WorkspaceEventLeaseYielded
			}
		}
		if strings.HasPrefix(e.ToSession, "peer:") {
			if parts := strings.SplitN(e.ToSession, ":", 3); len(parts) == 3 && parts[2] != "" {
				e.ToSession = parts[2]
			} else {
				e.ToSession = "all"
			}
			// A message to a particular peer is directed even when the
			// receiver normalizes its local target to all sessions.
			if e.ToSession == "all" && e.Wake != nil && !*e.Wake {
				e.Wake = nil
			}
		}
	}, func(r *workspaceRoom, e *WorkspaceEvent) {
		reqTTL := e.TTLHops
		e.TTLHops, e.Silent = m.wsBus.resolveThreadTTLLocked(r, e.ThreadID, &reqTTL, e.Silent)
	})
	if err != nil {
		return err
	}
	seenSwarm, seenSolo := make(map[string]struct{}), make(map[string]struct{})
	for i, d := range wsSeqs {
		m.notifyChange("workspace:"+d.wsKey, d.busSeq)
		m.deliverWorkspaceEventLocalDedup(d.wsKey, events[i], "", "", seenSwarm, seenSolo)
	}
	return nil
}

func (m *Coordinator) IngestRemoteWorkspaceBlackboard(peerNum, peerPubID string, ev WorkspaceEvent) error {
	wsSeqs, _, err := m.ingestRemoteEventForRepoFP(peerNum, peerPubID, ev, func(e *WorkspaceEvent) {
		e.Kind, e.ID = WorkspaceEventNote, cmp.Or(e.ID, randomWorkspaceID("rnote"))
	}, nil)
	if err != nil {
		return err
	}
	for _, d := range wsSeqs {
		m.notifyChange("workspace:"+d.wsKey, d.busSeq)
	}
	return nil
}

func (m *Coordinator) ClearRemoteWorkspacePeer(peerNum string) {
	if peerNum = strings.TrimSpace(peerNum); m == nil || m.wsBus == nil || peerNum == "" {
		return
	}
	now := m.wsBus.now()
	var touched []string
	m.wsBus.mu.Lock()
	for fp, sessions := range m.wsBus.remoteByFP {
		removed := false
		for k, s := range sessions {
			if s != nil && s.PeerNumber == peerNum {
				delete(sessions, k)
				removed = true
			}
		}
		if len(sessions) == 0 {
			delete(m.wsBus.remoteByFP, fp)
		}
		if removed {
			touched = append(touched, m.wsBus.bumpLocalRoomsForFPLocked(fp, now)...)
		}
	}
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(touched, nil, "", false)
}

func partitionSwarmLeasePaths(leases []ActivePathLease) (writeBySwarm, readBySwarm map[string][]string) {
	writeBySwarm, readBySwarm = make(map[string][]string), make(map[string][]string)
	for _, l := range leases {
		dst := readBySwarm
		if l.Mode == string(leaseModeWrite) || l.ReviewPin {
			dst = writeBySwarm
		}
		if !slices.Contains(dst[l.SwarmID], l.Path) {
			dst[l.SwarmID] = append(dst[l.SwarmID], l.Path)
		}
	}
	return
}

func (wb *workspaceBus) projectLocalSessionLocked(r *workspaceRoom, sessionID string, writeBySwarm, readBySwarm map[string][]string, now time.Time) (RemoteWorkspaceSession, bool) {
	base := RemoteWorkspaceSession{HostLabel: wb.hostLabel, RepoFingerprint: r.repoFingerprint, SessionID: sessionID, HeadSHA: r.headSHA, LeaseSeq: r.leaseSeqs[sessionID], UpdatedAt: now}
	if _, ok := r.localSwarms[sessionID]; ok {
		meta := wb.swarms[sessionID]
		base.Kind, base.Title, base.Goal, base.Branch = "swarm", meta.Title, meta.Goal, r.branch
		base.WritePaths, base.ReadPaths = slices.Clone(writeBySwarm[sessionID]), slices.Clone(readBySwarm[sessionID])
		return base, true
	}
	for _, s := range r.solos {
		if s != nil && s.SessionID == sessionID && !isExpiredAt(s.ExpiresAt, now) {
			base.Kind, base.Title, base.Goal, base.Branch = "solo", s.Label, s.Goal, cmp.Or(s.Branch, r.branch)
			base.SoftPaths = activeSoftClaimPaths(*s, now)
			return base, true
		}
	}
	return base, false
}

func (m *Coordinator) ExportLocalWorkspaceAnnounces() []RemoteWorkspaceAnnounce {
	if m == nil || m.wsBus == nil {
		return nil
	}
	now := m.wsBus.now()
	var wsKeys []string
	m.wsBus.mu.Lock()
	for wk, r := range m.wsBus.rooms {
		if r != nil && (len(r.localSwarms) > 0 || m.wsBus.countActiveSolosLocked(r, now) > 0) {
			wsKeys = append(wsKeys, wk)
		}
	}
	m.wsBus.mu.Unlock()
	slices.Sort(wsKeys)
	for _, wk := range wsKeys {
		_ = m.wsBus.resolveRepoIdentity(context.Background(), wk, repoIdentityTimeout)
	}
	wBy, rBy := partitionSwarmLeasePaths(m.pathIndex.Snapshot(wsKeys))

	byFP := make(map[string]*RemoteWorkspaceAnnounce)
	ensureAnn := func(fp, branch, head string) *RemoteWorkspaceAnnounce {
		ann := byFP[fp]
		if ann == nil {
			ann = &RemoteWorkspaceAnnounce{HostLabel: m.wsBus.hostLabel, RepoFingerprint: fp, Branch: branch, HeadSHA: head, Timestamp: now, TTLSeconds: int(defaultRemoteSessionTTL / time.Second)}
			byFP[fp] = ann
		}
		return ann
	}
	m.wsBus.mu.Lock()
	for _, wk := range wsKeys {
		r := m.wsBus.rooms[wk]
		if r == nil || r.repoFingerprint == "" {
			continue
		}
		if r.isMultiRepo && len(r.subRepos) > 0 {
			for _, sr := range r.subRepos {
				if sr.RepoFingerprint == "" {
					continue
				}
				ann := ensureAnn(sr.RepoFingerprint, sr.Branch, sr.HeadSHA)
				addSubProj := func(proj RemoteWorkspaceSession) {
					proj.RepoFingerprint = sr.RepoFingerprint
					proj.Branch = cmp.Or(sr.Branch, proj.Branch)
					proj.HeadSHA = sr.HeadSHA
					proj.WritePaths = translateRoomPaths(proj.WritePaths, "", sr.Name)
					proj.ReadPaths = translateRoomPaths(proj.ReadPaths, "", sr.Name)
					proj.SoftPaths = translateRoomPaths(proj.SoftPaths, "", sr.Name)
					if len(proj.WritePaths)+len(proj.ReadPaths)+len(proj.SoftPaths) > 0 {
						ann.Sessions = append(ann.Sessions, proj)
					}
				}
				for sid := range r.localSwarms {
					if proj, ok := m.wsBus.projectLocalSessionLocked(r, sid, wBy, rBy, now); ok {
						addSubProj(proj)
					}
				}
				for _, s := range r.solos {
					if s != nil && !isExpiredAt(s.ExpiresAt, now) {
						if proj, ok := m.wsBus.projectLocalSessionLocked(r, s.SessionID, wBy, rBy, now); ok {
							addSubProj(proj)
						}
					}
				}
			}
			continue
		}
		ann := ensureAnn(r.repoFingerprint, r.branch, r.headSHA)
		for sid := range r.localSwarms {
			if proj, ok := m.wsBus.projectLocalSessionLocked(r, sid, wBy, rBy, now); ok {
				ann.Sessions = append(ann.Sessions, proj)
			}
		}
		for _, s := range r.solos {
			if s != nil && !isExpiredAt(s.ExpiresAt, now) {
				if proj, ok := m.wsBus.projectLocalSessionLocked(r, s.SessionID, wBy, rBy, now); ok {
					ann.Sessions = append(ann.Sessions, proj)
				}
			}
		}
	}
	m.wsBus.mu.Unlock()

	var out []RemoteWorkspaceAnnounce
	for _, fp := range slices.Sorted(maps.Keys(byFP)) {
		ann := byFP[fp]
		slices.SortFunc(ann.Sessions, func(a, b RemoteWorkspaceSession) int { return cmp.Compare(a.SessionID, b.SessionID) })
		out = append(out, *ann)
	}
	return out
}

func (m *Coordinator) BuildLocalWorkspaceLeaseDelta(wsKey, sessionID string) (RemoteWorkspaceLeaseDelta, bool) {
	if m == nil || m.wsBus == nil {
		return RemoteWorkspaceLeaseDelta{}, false
	}
	now := m.wsBus.now()
	wBy, rBy := partitionSwarmLeasePaths(m.pathIndex.Snapshot([]string{wsKey}))
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	r := m.wsBus.rooms[wsKey]
	if r == nil || r.repoFingerprint == "" {
		return RemoteWorkspaceLeaseDelta{}, false
	}
	r.leaseSeqs[sessionID]++
	proj, ok := m.wsBus.projectLocalSessionLocked(r, sessionID, wBy, rBy, now)
	return RemoteWorkspaceLeaseDelta{
		HostLabel: proj.HostLabel, RepoFingerprint: proj.RepoFingerprint, SessionID: sessionID,
		Kind: proj.Kind, Title: proj.Title, Goal: proj.Goal, Branch: proj.Branch, HeadSHA: proj.HeadSHA,
		LeaseSeq: r.leaseSeqs[sessionID], WritePaths: proj.WritePaths, ReadPaths: proj.ReadPaths, SoftPaths: proj.SoftPaths,
		Removed: !ok, Timestamp: now,
	}, true
}
