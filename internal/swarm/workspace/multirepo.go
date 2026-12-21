package workspace

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	maxSoftLeaseWatchers = 32
	softLeaseWatcherTTL  = 30 * time.Minute
)

type roomPathMapping struct {
	addPrefix    string
	filterPrefix string
	related      bool
}

type softLeaseWatcher struct {
	WSKey          string
	WatcherSession string
	WatcherConvID  string
	TargetSession  string
	Paths          []string
	CreatedAt      time.Time
}

func cloneRepoIdentityInfo(id repoIdentityInfo) repoIdentityInfo {
	id.subRepos = slices.Clone(id.subRepos)
	return id
}

func cloneDirtyPathsResult(d dirtyPathsResult) dirtyPathsResult {
	d.paths = slices.Clone(d.paths)
	d.perRepoDirty = maps.Clone(d.perRepoDirty)
	return d
}

// translateRoomPath maps a canonical path p from a source room into a viewer room's path space.
// When filterPrefix != "", only paths inside filterPrefix (or ".") match and filterPrefix/ is stripped.
// When addPrefix != "", paths are prefixed with addPrefix/.
func translateRoomPath(p, addPrefix, filterPrefix string) (string, bool) {
	if addPrefix == "" && filterPrefix == "" {
		return p, p != ""
	}
	canon := strings.Trim(strings.TrimSpace(p), "/")
	if canon == "" {
		return "", false
	}
	if filterPrefix != "" {
		if canon == "." || canon == filterPrefix {
			return ".", true
		}
		if rest, ok := strings.CutPrefix(canon, filterPrefix+"/"); ok && rest != "" {
			return rest, true
		}
		return "", false
	}
	if canon == "." {
		return addPrefix, true
	}
	return addPrefix + "/" + canon, true
}

func translateSoloSession(s *WorkspaceSoloSession, addPrefix, filterPrefix string) WorkspaceSoloSession {
	cp := cloneSoloSession(s)
	if addPrefix == "" && filterPrefix == "" || len(cp.SoftClaims) == 0 {
		return cp
	}
	next := make(map[string]SoftPathClaim, len(cp.SoftClaims))
	for _, cl := range cp.SoftClaims {
		if tp, ok := translateRoomPath(cl.Path, addPrefix, filterPrefix); ok {
			cl.Path = tp
			next[tp] = cl
		}
	}
	cp.SoftClaims = next
	return cp
}

func translateRoomPaths(paths []string, addPrefix, filterPrefix string) []string {
	if len(paths) == 0 || (addPrefix == "" && filterPrefix == "") {
		return slices.Clone(paths)
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		if tp, ok := translateRoomPath(p, addPrefix, filterPrefix); ok && !slices.Contains(out, tp) {
			out = append(out, tp)
		}
	}
	return out
}

func (wb *workspaceBus) roomPathMappingLocked(viewer, peer *workspaceRoom) roomPathMapping {
	if viewer == nil || peer == nil {
		return roomPathMapping{}
	}
	if viewer.wsKey == peer.wsKey {
		return roomPathMapping{related: true}
	}
	if !viewer.isMultiRepo && !peer.isMultiRepo {
		if viewer.gitCommonDir != "" && viewer.gitCommonDir == peer.gitCommonDir {
			return roomPathMapping{related: true}
		}
		return roomPathMapping{}
	}
	if viewer.isMultiRepo && !peer.isMultiRepo {
		if name := viewer.matchSubRepoLocked(peer.wsKey, peer.gitCommonDir, peer.repoFingerprint); name != "" {
			return roomPathMapping{addPrefix: name, related: true}
		}
	}
	if !viewer.isMultiRepo && peer.isMultiRepo {
		if name := peer.matchSubRepoLocked(viewer.wsKey, viewer.gitCommonDir, viewer.repoFingerprint); name != "" {
			return roomPathMapping{filterPrefix: name, related: true}
		}
	}
	return roomPathMapping{}
}

func (r *workspaceRoom) matchSubRepoLocked(wsKey, commonDir, repoFP string) string {
	if r == nil || !r.isMultiRepo {
		return ""
	}
	if commonDir != "" {
		if name := r.subRepoByCommonDir[commonDir]; name != "" {
			return name
		}
	}
	if repoFP != "" {
		if name := r.subRepoByFP[repoFP]; name != "" {
			return name
		}
	}
	if wsKey != "" {
		if name := r.subRepoByWSKey[wsKey]; name != "" {
			return name
		}
	}
	return ""
}

func (wb *workspaceBus) roomSubReposChanged(r *workspaceRoom, next []WorkspaceSubRepo) bool {
	if len(r.subRepos) != len(next) {
		return true
	}
	for i := range next {
		if r.subRepos[i].Name != next[i].Name ||
			r.subRepos[i].WSKey != next[i].WSKey ||
			r.subRepos[i].CommonDir != next[i].CommonDir ||
			r.subRepos[i].RepoFingerprint != next[i].RepoFingerprint ||
			r.subRepos[i].Branch != next[i].Branch ||
			r.subRepos[i].HeadSHA != next[i].HeadSHA {
			return true
		}
	}
	return false
}

func (wb *workspaceBus) syncMultiRepoMounts(m *Coordinator, wsKey string, id repoIdentityInfo) {
	if m == nil || m.pathIndex == nil || !id.isMultiRepo || len(id.subRepos) == 0 {
		return
	}
	mounts := make([]RepoMount, 0, len(id.subRepos))
	for _, sr := range id.subRepos {
		if sr.WSKey != "" && sr.Name != "" {
			mounts = append(mounts, RepoMount{ChildWSKey: sr.WSKey, Prefix: sr.Name})
		}
	}
	m.pathIndex.RegisterRepoMounts(wsKey, mounts)
}

func (m *Coordinator) syncRoomRepoMounts(wsKey string) {
	if m == nil || m.wsBus == nil || m.pathIndex == nil || wsKey == "" {
		return
	}
	m.wsBus.mu.Lock()
	r := m.wsBus.rooms[wsKey]
	var mounts []RepoMount
	if r != nil && r.isMultiRepo && len(r.subRepos) > 0 {
		mounts = make([]RepoMount, 0, len(r.subRepos))
		for _, sr := range r.subRepos {
			if sr.WSKey != "" && sr.Name != "" {
				mounts = append(mounts, RepoMount{ChildWSKey: sr.WSKey, Prefix: sr.Name})
			}
		}
	}
	m.wsBus.mu.Unlock()
	if len(mounts) > 0 {
		m.pathIndex.RegisterRepoMounts(wsKey, mounts)
	}
}

func (wb *workspaceBus) refreshMultiRepoIndicesLocked(r *workspaceRoom, id repoIdentityInfo, now time.Time) {
	for _, oldSR := range r.subRepos {
		if oldSR.CommonDir != "" && oldSR.CommonDir != r.gitCommonDir {
			setMapDelKey(wb.byCommonDir, oldSR.CommonDir, r.wsKey)
		}
		if oldSR.RepoFingerprint != "" && oldSR.RepoFingerprint != r.repoFingerprint {
			setMapDelKey(wb.byRepoFP, oldSR.RepoFingerprint, r.wsKey)
		}
	}
	if !id.isMultiRepo || len(id.subRepos) == 0 {
		if r.isMultiRepo {
			r.isMultiRepo = false
			r.subRepos = nil
			r.subRepoByCommonDir, r.subRepoByFP, r.subRepoByWSKey = nil, nil, nil
			wb.stateEpoch.Add(1)
		}
		return
	}

	changed := !r.isMultiRepo || wb.roomSubReposChanged(r, id.subRepos)
	r.isMultiRepo = true
	r.subRepos = slices.Clone(id.subRepos)
	r.subRepoByCommonDir = make(map[string]string, len(id.subRepos))
	r.subRepoByFP = make(map[string]string, len(id.subRepos))
	r.subRepoByWSKey = make(map[string]string, len(id.subRepos))
	remoteHit := false
	for _, sr := range r.subRepos {
		if sr.CommonDir != "" {
			r.subRepoByCommonDir[sr.CommonDir] = sr.Name
			setMapAddKey(wb.byCommonDir, sr.CommonDir, r.wsKey)
		}
		if sr.RepoFingerprint != "" {
			r.subRepoByFP[sr.RepoFingerprint] = sr.Name
			setMapAddKey(wb.byRepoFP, sr.RepoFingerprint, r.wsKey)
			if wb.countActiveRemotesForFPLocked(sr.RepoFingerprint, now) > 0 {
				remoteHit = true
			}
		}
		if wk := activeconv.NormalizeWorkspaceKey(sr.WSKey); wk != "" {
			r.subRepoByWSKey[wk] = sr.Name
		}
	}
	if changed {
		if remoteHit {
			r.version++
		}
		wb.stateEpoch.Add(1)
	}
}

func (wb *workspaceBus) hasAnyActiveRemotesForRoomLocked(r *workspaceRoom, now time.Time) bool {
	if r == nil {
		return false
	}
	if wb.countActiveRemotesForFPLocked(r.repoFingerprint, now) > 0 {
		return true
	}
	for _, sr := range r.subRepos {
		if sr.RepoFingerprint != "" && wb.countActiveRemotesForFPLocked(sr.RepoFingerprint, now) > 0 {
			return true
		}
	}
	return false
}

func (wb *workspaceBus) collectRemotesForRoomLocked(r *workspaceRoom, now time.Time, trackExp func(time.Time)) []RemoteWorkspaceSession {
	if r == nil {
		return nil
	}
	var out []RemoteWorkspaceSession
	addFP := func(fp, addPrefix string) {
		if fp == "" {
			return
		}
		for _, rs := range wb.remoteByFP[fp] {
			if rs == nil || isExpiredAt(rs.ExpiresAt, now) {
				continue
			}
			if trackExp != nil {
				trackExp(rs.ExpiresAt)
			}
			cp := cloneRemoteSession(rs)
			if addPrefix != "" {
				cp.WritePaths = translateRoomPaths(cp.WritePaths, addPrefix, "")
				cp.ReadPaths = translateRoomPaths(cp.ReadPaths, addPrefix, "")
				cp.SoftPaths = translateRoomPaths(cp.SoftPaths, addPrefix, "")
			}
			out = append(out, cp)
		}
	}
	addFP(r.repoFingerprint, "")
	for _, sr := range r.subRepos {
		if sr.RepoFingerprint != "" && sr.RepoFingerprint != r.repoFingerprint {
			addFP(sr.RepoFingerprint, sr.Name)
		}
	}
	slices.SortFunc(out, func(a, b RemoteWorkspaceSession) int {
		return cmp.Or(cmp.Compare(a.FullSessionID, b.FullSessionID), cmp.Compare(a.RepoFingerprint, b.RepoFingerprint))
	})
	return out
}

func (wb *workspaceBus) registerSoftLeaseWatcherLocked(r *workspaceRoom, w softLeaseWatcher, now time.Time) {
	if wb == nil || r == nil || (w.WatcherConvID == "" && w.WatcherSession == "") {
		return
	}
	w.WSKey = cmp.Or(w.WSKey, r.wsKey)
	w.CreatedAt = cmp.Or(w.CreatedAt, now)
	w.Paths = slices.Clone(w.Paths)
	slices.Sort(w.Paths)

	cutoff := now.Add(-softLeaseWatcherTTL)
	kept := r.leaseWatchers[:0]
	for _, cur := range r.leaseWatchers {
		if cur.CreatedAt.Before(cutoff) {
			continue
		}
		if cur.WatcherConvID == w.WatcherConvID && cur.WatcherSession == w.WatcherSession &&
			cur.TargetSession == w.TargetSession && slices.Equal(cur.Paths, w.Paths) {
			continue
		}
		kept = append(kept, cur)
	}
	if len(kept) >= maxSoftLeaseWatchers {
		kept = kept[len(kept)-maxSoftLeaseWatchers+1:]
	}
	r.leaseWatchers = append(kept, w)
}

func (m *Coordinator) fireSoftLeaseWatchers(wsKeys []string, releasedSession string, releasedPaths []string, releaseSummary string) {
	if m == nil || m.wsBus == nil || len(wsKeys) == 0 {
		return
	}
	now := m.wsBus.now()
	cutoff := now.Add(-softLeaseWatcherTTL)

	// Collect all related workspace keys without holding wb.mu across pathIndex reads.
	m.wsBus.mu.Lock()
	relSet := make(map[string]struct{}, len(wsKeys))
	var anyWatchers bool
	for _, rawWK := range wsKeys {
		wk := activeconv.NormalizeWorkspaceKey(rawWK)
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		for _, rwk := range m.wsBus.relatedRoomKeysLocked(r, wk) {
			relSet[rwk] = struct{}{}
			if rm := m.wsBus.rooms[rwk]; rm != nil && len(rm.leaseWatchers) > 0 {
				anyWatchers = true
			}
		}
	}
	m.wsBus.mu.Unlock()
	if !anyWatchers {
		return
	}
	allKeys := slices.Sorted(maps.Keys(relSet))

	var allLeases []ActivePathLease
	if m.pathIndex != nil {
		allLeases = m.pathIndex.Snapshot(allKeys)
	}

	var fired []softLeaseWatcher
	m.wsBus.mu.Lock()
	for _, wk := range allKeys {
		r := m.wsBus.rooms[wk]
		if r == nil || len(r.leaseWatchers) == 0 {
			continue
		}
		relKeys := m.wsBus.relatedRoomKeysLocked(r, wk)
		sibMaps := make(map[string]roomPathMapping, len(relKeys))
		for _, rwk := range relKeys {
			if sr := m.wsBus.rooms[rwk]; sr != nil {
				sibMaps[rwk] = m.wsBus.roomPathMappingLocked(r, sr)
			}
		}

		isBlockedLocked := func(w softLeaseWatcher) bool {
			// Check solo soft claims across related rooms.
			for _, rwk := range relKeys {
				sr := m.wsBus.rooms[rwk]
				if sr == nil {
					continue
				}
				mp := sibMaps[rwk]
				for _, s := range sr.solos {
					if s == nil || isExpiredAt(s.ExpiresAt, now) {
						continue
					}
					if s.SessionID == w.WatcherSession || (w.WatcherConvID != "" && s.ConvID == w.WatcherConvID) {
						continue
					}
					if w.TargetSession != "" && s.SessionID != w.TargetSession && s.ConvID != w.TargetSession {
						continue
					}
					ts := translateSoloSession(s, mp.addPrefix, mp.filterPrefix)
					if len(w.Paths) == 0 {
						if len(activeSoftClaimPaths(ts, now)) > 0 {
							return true
						}
						continue
					}
					for _, wp := range w.Paths {
						if _, ok := matchSoloSoftPath(wp, ts, now); ok {
							return true
						}
					}
				}
			}
			// Check hard PathIndex leases from snapshot.
			for _, rawL := range allLeases {
				if rawL.Pending || rawL.SwarmID == w.WatcherSession {
					continue
				}
				if w.TargetSession != "" && rawL.SwarmID != w.TargetSession && rawL.Assignee != w.TargetSession {
					continue
				}
				tl, ok := translateSiblingLease(rawL, sibMaps, wk)
				if !ok {
					continue
				}
				if len(w.Paths) == 0 {
					if tl.Mode == string(leaseModeWrite) || tl.ReviewPin {
						return true
					}
					continue
				}
				if slices.ContainsFunc(w.Paths, func(wp string) bool { return canonicalPathsOverlap(wp, tl.Path) }) {
					if tl.Mode == string(leaseModeWrite) || tl.ReviewPin {
						return true
					}
				}
			}
			return false
		}

		kept := r.leaseWatchers[:0]
		for _, w := range r.leaseWatchers {
			if w.CreatedAt.Before(cutoff) {
				continue
			}
			if w.TargetSession != "" && releasedSession != "" && w.TargetSession != releasedSession {
				kept = append(kept, w)
				continue
			}
			if len(releasedPaths) > 0 && len(w.Paths) > 0 && !slices.ContainsFunc(w.Paths, func(wp string) bool {
				return slices.ContainsFunc(releasedPaths, func(rp string) bool { return canonicalPathsOverlap(wp, rp) })
			}) {
				kept = append(kept, w)
				continue
			}
			if isBlockedLocked(w) {
				kept = append(kept, w)
				continue
			}
			fired = append(fired, w)
		}
		if len(kept) == 0 {
			r.leaseWatchers = nil
		} else {
			r.leaseWatchers = slices.Clone(kept)
		}
	}
	m.wsBus.mu.Unlock()

	if len(fired) == 0 || m.delivery == nil {
		return
	}
	body := strings.TrimSpace(releaseSummary)
	if body == "" {
		body = fmt.Sprintf("Requested workspace lease held by %s has been released.", cmp.Or(releasedSession, "peer"))
	}
	for _, fw := range fired {
		if ls, err := m.readSwarm(fw.WatcherSession); err == nil && ls != nil && ls.Active {
			m.delivery.DeliverSwarm(fw.WatcherSession, WorkspaceEvent{
				Timestamp:   now,
				WSKey:       fw.WSKey,
				Kind:        WorkspaceEventLeaseYielded,
				Intent:      "lease_yielded",
				FromSession: cmp.Or(releasedSession, cmp.Or(fw.TargetSession, "workspace")),
				FromHost:    "local",
				ToSession:   fw.WatcherSession,
				Paths:       slices.Clone(fw.Paths),
				Body:        body,
			}, fw.WSKey, now)
			continue
		}
		if m.delivery.WakeEnabled() && fw.WatcherConvID != "" && !activeconv.IsSyntheticConvID(fw.WatcherConvID) {
			pathInfo := strings.Join(fw.Paths, ", ")
			if pathInfo == "" {
				pathInfo = "(any)"
			}
			m.delivery.DeliverSolo(WakeIntent{
				SwarmID:    "workspace:" + fw.WSKey,
				MemberName: fw.WatcherSession,
				ConvID:     fw.WatcherConvID,
				Reason:     "requested workspace lease released",
				UrgentPeer: true,
				ActionPrompt: fmt.Sprintf("- Workspace lease released [paths: %s]: %s\n- Re-check or claim via `nex_workspace(action=\"status\"|\"claim\", paths=...)`.",
					pathInfo, truncateText(body, 220)),
			})
		}
	}
}
