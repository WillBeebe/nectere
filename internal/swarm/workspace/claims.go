package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// --- Room Activity Counting & Reaping ---

func (wb *workspaceBus) countActiveSolosLocked(r *workspaceRoom, now time.Time) (n int) {
	for _, s := range r.solos {
		if s != nil && !isExpiredAt(s.ExpiresAt, now) {
			n++
		}
	}
	return n
}

func (wb *workspaceBus) countActiveRemotesForFPLocked(repoFP string, now time.Time) (n int) {
	for _, rs := range wb.remoteByFP[repoFP] {
		if rs != nil && !isExpiredAt(rs.ExpiresAt, now) {
			n++
		}
	}
	return n
}

func (wb *workspaceBus) isRoomActiveLocked(r *workspaceRoom, now time.Time) bool {
	return r != nil && (len(r.localSwarms) > 0 || wb.countActiveSolosLocked(r, now) > 0 || wb.hasAnyActiveRemotesForRoomLocked(r, now))
}

func (wb *workspaceBus) bumpRoomLocked(r *workspaceRoom, now time.Time, bumpEpoch bool) {
	r.version, r.updatedAt = r.version+1, now
	if bumpEpoch {
		wb.stateEpoch.Add(1)
	}
	wb.syncRoomMarkerLocked(r, now)
}

func flushSoftClaimsToTouchesLocked(r *workspaceRoom, s *WorkspaceSoloSession, now time.Time, only []string) {
	if s == nil || len(s.SoftClaims) == 0 {
		return
	}
	ownerTag := soloOwnerTag(s)
	record := func(p string, c SoftPathClaim) {
		recordRecentTouchLocked(r, p, ownerTag, cmp.Or(c.UpdatedAt, now), c.Source == "post_tool_use", now)
	}
	if len(only) == 0 {
		for p, c := range s.SoftClaims {
			record(p, c)
		}
		s.SoftClaims = clearOrShrinkMap(s.SoftClaims)
		return
	}
	for _, p := range only {
		if c, ok := s.SoftClaims[p]; ok {
			record(p, c)
			delete(s.SoftClaims, p)
		}
	}
}

func pruneWakeTimestampsLocked(hist []time.Time, cutoff time.Time) []time.Time {
	return slices.DeleteFunc(hist, func(ts time.Time) bool { return !ts.After(cutoff) })
}

func (wb *workspaceBus) ReapExpired(now time.Time) []string {
	return wb.reapExpiredWithWindow(now, defaultPeerWakeWindow)
}

func (wb *workspaceBus) reapExpiredWithWindow(now time.Time, wakeWindow time.Duration) []string {
	if wb == nil {
		return nil
	}
	if now.IsZero() {
		now = wb.now()
	}
	if wakeWindow <= 0 {
		wakeWindow = defaultPeerWakeWindow
	}
	wakeCutoff := now.Add(-wakeWindow)
	var changedWS []string
	wb.mu.Lock()
	defer wb.mu.Unlock()

	expiredFPs := make(map[string]struct{})
	for fp, sessions := range wb.remoteByFP {
		maps.DeleteFunc(sessions, func(_ string, s *RemoteWorkspaceSession) bool {
			if s == nil || isExpiredAt(s.ExpiresAt, now) {
				expiredFPs[fp] = struct{}{}
				return true
			}
			return false
		})
		if len(sessions) == 0 {
			delete(wb.remoteByFP, fp)
		}
	}
	if len(expiredFPs) > 0 {
		wb.stateEpoch.Add(1)
	}

	for wk, r := range wb.rooms {
		if r == nil {
			continue
		}
		_, mutated := expiredFPs[r.repoFingerprint]
		for convID, s := range r.solos {
			if s == nil {
				delete(r.solos, convID)
				mutated = true
				continue
			}
			expSess, ownerTag := isExpiredAt(s.ExpiresAt, now), soloOwnerTag(s)
			for p, c := range s.SoftClaims {
				if expSess || isExpiredAt(c.ExpiresAt, now) {
					fb := c.ExpiresAt
					if !isExpiredAt(c.ExpiresAt, now) {
						fb = s.LastActiveAt
					}
					recordRecentTouchLocked(r, p, ownerTag, cmp.Or(c.UpdatedAt, fb), c.Source == "post_tool_use", now)
					delete(s.SoftClaims, p)
					mutated = true
				}
			}
			if expSess {
				delete(r.solos, convID)
				mutated = true
			}
		}
		maps.DeleteFunc(r.recentTouches, func(_ string, rt recentPathTouch) bool { return !rt.TouchedAt.Add(defaultRecentTouchTTL).After(now) })
		maps.DeleteFunc(r.overlapCooldown, func(_ string, exp time.Time) bool { return !exp.After(now) })
		for wkKey, hist := range r.soloWakeLog {
			if kept := pruneWakeTimestampsLocked(hist, wakeCutoff); len(kept) == 0 {
				delete(r.soloWakeLog, wkKey)
			} else {
				r.soloWakeLog[wkKey] = kept
			}
		}
		if mutated {
			wb.bumpRoomLocked(r, now, true)
			changedWS = append(changedWS, wk)
		}
	}
	memberCutoff := now.Add(-workspaceSeenMaxAge).UnixNano()
	wb.memberActivity.Range(func(k, v any) bool {
		if ts, ok := v.(*atomic.Int64); ok && ts != nil && ts.Load() < memberCutoff {
			wb.memberActivity.Delete(k)
		}
		return true
	})
	return changedWS
}

func (m *Coordinator) ReapWorkspaceBus(now time.Time) {
	if m == nil || m.wsBus == nil {
		return
	}
	_, wakeWindow := m.wakeLimits()
	m.notifyWorkspaceChanges(m.wsBus.reapExpiredWithWindow(now, wakeWindow), nil, "", false)
	_ = activeconv.PruneWorkspaceSeen(m.pluginDataDir, workspaceSeenMaxAge)
}

func (wb *workspaceBus) allocateSoloSessionIDLocked(r *workspaceRoom, convID string) string {
	if existing := r.solos[convID]; existing != nil && existing.SessionID != "" {
		return existing.SessionID
	}
	clean := strings.TrimSpace(convID)
	for _, n := range []int{8, 12, 16, len(clean)} {
		cand := "conv:" + clean[:min(n, len(clean))]
		clash := false
		for otherConv, s := range r.solos {
			if otherConv != convID && s != nil && s.SessionID == cand {
				clash = true
				break
			}
		}
		if !clash {
			return cand
		}
	}
	return "conv:" + clean
}

// --- Solo Session Join, Claim, Release & Leave ---

func (m *Coordinator) resolveWSKey(wsKey string, wsURIs []string, callerConvID string) string {
	if k := activeconv.NormalizeWorkspaceKey(wsKey); k != "" && k != defaultWorkspaceTrieKey {
		return k
	}
	if keys := NormalizeBusWSKeys(wsURIs); len(keys) > 0 {
		return keys[0]
	}
	if strings.TrimSpace(callerConvID) == "" {
		return ""
	}
	var found string
	m.visitActiveMemberSwarms(callerConvID, func(_ model.ConvMembership, ls *SwarmView) bool {
		if keys := NormalizeBusWSKeys(ls.State.WorkspaceURIs); len(keys) > 0 {
			found = keys[0]
			return false
		}
		return true
	})
	if found != "" {
		return found
	}
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	for wk, r := range m.wsBus.rooms {
		if r != nil && r.solos[callerConvID] != nil {
			return wk
		}
	}
	return ""
}

func (m *Coordinator) requireBusAndWSKey(rawWSKey string, wsURIs []string, callerConvID, requireConvAction string) (convID, wsKey string, err error) {
	if m == nil || m.wsBus == nil {
		return "", "", errors.New("workspace bus unavailable")
	}
	convID = strings.TrimSpace(callerConvID)
	if requireConvAction != "" && activeconv.IsSyntheticConvID(convID) {
		return "", "", fmt.Errorf("caller_conv_id is required to %s workspace", requireConvAction)
	}
	if wsKey = m.resolveWSKey(rawWSKey, wsURIs, convID); wsKey == "" {
		return "", "", errors.New("ws_key or workspace_uris is required")
	}
	return convID, wsKey, nil
}

func (wb *workspaceBus) upsertSoloSessionLocked(r *workspaceRoom, wsKey, convID, rootConvID, label, goal, singlePath string, multiPaths []string, source string, now time.Time, ttl time.Duration, explicitJoin, bumpEpoch bool) *WorkspaceSoloSession {
	s := r.solos[convID]
	if s == nil {
		s = &WorkspaceSoloSession{SessionID: wb.allocateSoloSessionIDLocked(r, convID), ConvID: convID, WSKey: wsKey, SoftClaims: make(map[string]SoftPathClaim)}
		r.solos[convID] = s
	}
	s.RootConvID, s.Label, s.Branch = cmp.Or(strings.TrimSpace(rootConvID), s.RootConvID), cmp.Or(label, s.Label), cmp.Or(r.branch, s.Branch)
	if g := strings.TrimSpace(goal); g != "" {
		s.Goal = truncateText(g, 240)
	}
	if explicitJoin {
		s.JoinedExplicit, s.ExpiresAt = true, now.Add(ttl)
	} else if s.ExpiresAt.Before(now.Add(ttl)) {
		s.ExpiresAt = now.Add(ttl)
	}
	s.LastActiveAt = now
	if s.SoftClaims == nil {
		s.SoftClaims = make(map[string]SoftPathClaim)
	}
	for _, p := range multiPaths {
		s.SoftClaims[p] = SoftPathClaim{Path: p, Source: source, UpdatedAt: now, ExpiresAt: now.Add(ttl)}
	}
	if singlePath != "" {
		s.SoftClaims[singlePath] = SoftPathClaim{Path: singlePath, Source: source, UpdatedAt: now, ExpiresAt: now.Add(ttl)}
	}
	wb.bumpRoomLocked(r, now, bumpEpoch)
	return s
}

// HasActiveSoloSession reports whether wsKey holds a non-expired solo session
// for a non-synthetic local convID whose SessionID matches expectedSessionID.
func (c *Coordinator) HasActiveSoloSession(wsKey, convID, expectedSessionID string, now time.Time) bool {
	if c == nil || c.wsBus == nil {
		return false
	}
	cleanWS := strings.TrimSpace(wsKey)
	cleanConv := strings.TrimSpace(convID)
	cleanSess := strings.TrimSpace(expectedSessionID)
	if cleanWS == "" || cleanConv == "" || cleanSess == "" || activeconv.IsSyntheticConvID(cleanConv) {
		return false
	}
	if now.IsZero() {
		now = c.wsBus.now()
	}
	c.wsBus.mu.Lock()
	defer c.wsBus.mu.Unlock()
	r := c.wsBus.rooms[cleanWS]
	if r == nil {
		return false
	}
	s := r.solos[cleanConv]
	if s == nil || isExpiredAt(s.ExpiresAt, now) {
		return false
	}
	return strings.TrimSpace(s.SessionID) != "" && s.SessionID == cleanSess
}

func (m *Coordinator) WorkspaceJoin(req WorkspaceJoinRequest) (*WorkspaceSoloSession, error) {
	convID, wsKey, err := m.requireBusAndWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "join")
	if err != nil {
		return nil, err
	}
	cleanPaths, err := SanitizePathList(req.Paths)
	if err != nil {
		return nil, fmt.Errorf("invalid paths: %w", err)
	}
	id := m.wsBus.resolveRepoIdentity(context.Background(), wsKey, repoIdentityTimeout)
	now, ttl := m.wsBus.now(), clampTTLSec(req.TTLSeconds, defaultSoloSessionTTL, minSoloSessionTTL, maxSoloSessionTTL)
	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(nil, wsKey, id, now)
	s := m.wsBus.upsertSoloSessionLocked(r, wsKey, convID, req.RootConvID, truncateText(strings.TrimSpace(req.Label), 80), req.Goal, "", cleanPaths, "claim", now, ttl, true, true)
	out, busSeq := cloneSoloSession(s), r.busSeq
	m.wsBus.mu.Unlock()
	m.syncRoomRepoMounts(wsKey)
	m.notifyWorkspaceChanges([]string{wsKey}, []uint64{busSeq}, out.SessionID, false)
	return &out, nil
}

func (m *Coordinator) WorkspaceClaim(req WorkspaceClaimRequest) (*WorkspaceSoloSession, error) {
	if len(req.Paths) == 0 {
		return nil, errors.New("paths is required for workspace claim")
	}
	return m.WorkspaceJoin(WorkspaceJoinRequest{
		WSKey: req.WSKey, WorkspaceURIs: req.WorkspaceURIs, CallerConvID: req.CallerConvID,
		RootConvID: req.RootConvID, Label: req.Label, Goal: req.Goal, Paths: req.Paths, TTLSeconds: req.TTLSeconds,
	})
}

func (m *Coordinator) updateSoloRoom(rawWSKey string, wsURIs []string, callerConvID, errAction string, paths []string, dropAll bool) (*WorkspaceSoloSession, string, error) {
	convID, wsKey, err := m.requireBusAndWSKey(rawWSKey, wsURIs, callerConvID, errAction)
	if err != nil {
		return nil, "", err
	}
	var cleanPaths []string
	if !dropAll {
		if cleanPaths, err = SanitizePathList(paths); err != nil {
			return nil, "", fmt.Errorf("invalid paths: %w", err)
		}
	}
	now := m.wsBus.now()
	var out *WorkspaceSoloSession
	var sid string
	var busSeq uint64
	var releasedPaths []string
	m.wsBus.mu.Lock()
	if r := m.wsBus.rooms[wsKey]; r != nil && r.solos[convID] != nil {
		s := r.solos[convID]
		sid = s.SessionID
		if dropAll {
			releasedPaths = activeSoftClaimPaths(*s, now)
		} else {
			for _, cp := range cleanPaths {
				if _, ok := s.SoftClaims[cp]; ok {
					releasedPaths = append(releasedPaths, cp)
				}
			}
		}
		flushSoftClaimsToTouchesLocked(r, s, now, cleanPaths)
		if dropAll {
			delete(r.solos, convID)
		} else {
			s.LastActiveAt = now
			cp := cloneSoloSession(s)
			out = &cp
		}
		m.wsBus.bumpRoomLocked(r, now, true)
		busSeq = r.busSeq
	}
	m.wsBus.mu.Unlock()
	if sid != "" {
		m.notifyWorkspaceChanges([]string{wsKey}, []uint64{busSeq}, sid, false)
		if len(releasedPaths) > 0 {
			m.fireSoftLeaseWatchers([]string{wsKey}, sid, releasedPaths, fmt.Sprintf("session %s released soft claims on %s", sid, strings.Join(releasedPaths, ", ")))
		}
	}
	return out, convID + "|" + wsKey, nil
}

func (m *Coordinator) WorkspaceRelease(req WorkspaceReleaseRequest) (*WorkspaceSoloSession, error) {
	out, convWS, err := m.updateSoloRoom(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "release claims from", req.Paths, false)
	if err != nil {
		return nil, err
	}
	if out == nil {
		c, w, _ := strings.Cut(convWS, "|")
		return &WorkspaceSoloSession{ConvID: c, WSKey: w}, nil
	}
	return out, nil
}

func (m *Coordinator) WorkspaceLeave(req WorkspaceLeaveRequest) error {
	_, _, err := m.updateSoloRoom(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "leave", nil, true)
	return err
}

func activeSoftClaimPaths(s WorkspaceSoloSession, now time.Time) []string {
	var paths []string
	for p, claim := range s.SoftClaims {
		if !isExpiredAt(claim.ExpiresAt, now) {
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	return paths
}

func matchSoloSoftPath(canon string, s WorkspaceSoloSession, now time.Time) (string, bool) {
	for p, claim := range s.SoftClaims {
		if !isExpiredAt(claim.ExpiresAt, now) && canonicalPathsOverlap(canon, p) {
			return p, true
		}
	}
	return "", false
}
