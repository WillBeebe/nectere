package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// --- Workspace Notes, Messages, Delivery & Reads ---

func isTerminalNoteResolveStatus(finalStatus string) bool {
	res, err := DecideWorkspaceNoteTerminal(DecideWorkspaceNoteTerminalInput{
		Status: safeWorkspaceExactText(strings.ToLower(strings.TrimSpace(finalStatus))),
	})
	return err == nil && res.Terminal
}

func isArchivableWorkspaceNoteKind(intent string) bool {
	res, err := DecideWorkspaceNoteArchivable(DecideWorkspaceNoteArchivableInput{
		Intent: safeWorkspaceExactText(strings.ToLower(strings.TrimSpace(intent))),
	})
	return err == nil && res.Archivable
}

func safeWorkspaceExactText(s string) string {
	if len(s) > 2048 {
		return "__invalid__"
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7E {
			return "__invalid__"
		}
	}
	return s
}

func workspaceNoteCanonicalID(ev WorkspaceEvent) string {
	if id := strings.TrimSpace(ev.ID); id != "" {
		return id
	}
	if ev.Seq > 0 {
		return fmt.Sprintf("ws-note-%d", ev.Seq)
	}
	return ""
}

// LatestEffectiveWorkspaceNotes scans an append-only room event log and returns the
// latest state of each note ID alongside whether it has been resolved or superseded.
func LatestEffectiveWorkspaceNotes(events []WorkspaceEvent) ([]WorkspaceEvent, map[string]bool) {
	order := make([]string, 0)
	byID := make(map[string]WorkspaceEvent)
	closedIDs := make(map[string]bool)
	for _, ev := range events {
		if ev.Kind != WorkspaceEventNote {
			continue
		}
		id := workspaceNoteCanonicalID(ev)
		if id == "" {
			continue
		}
		sup := strings.TrimSpace(ev.SupersedesID)
		if sup != "" && sup != id {
			closedIDs[sup] = true
		}
		if _, seen := byID[id]; !seen {
			order = append(order, id)
		}
		byID[id] = ev
		st := strings.ToLower(strings.TrimSpace(ev.Status))
		if st == collaboration.BlackboardStatusResolved || st == collaboration.BlackboardStatusSuperseded {
			closedIDs[id] = true
		} else if sup == id {
			delete(closedIDs, id)
		}
	}
	effective := make([]WorkspaceEvent, 0, len(order))
	for _, id := range order {
		ev := byID[id]
		if ev.SupersedesID != "" && ev.SupersedesID != id && closedIDs[id] {
			continue
		}
		effective = append(effective, ev)
	}
	return effective, closedIDs
}

// ResolveSwarmWorkspaceNotes auto-marks a swarm's open contract/handoff workspace notes as
// resolved on completion or cancellation, persisting hash-chained archive events to JSONL.
func (m *Coordinator) ResolveSwarmWorkspaceNotes(swarmID, finalStatus string) int {
	swarmID = strings.TrimSpace(swarmID)
	statusNorm := strings.ToLower(strings.TrimSpace(finalStatus))
	if m == nil || m.wsBus == nil || swarmID == "" || !isTerminalNoteResolveStatus(statusNorm) {
		return 0
	}

	wsSet := make(map[string]struct{})
	if ls, err := m.readSwarm(swarmID); err == nil && ls != nil {
		if ls.State != nil {
			for _, wk := range NormalizeBusWSKeys(ls.State.WorkspaceURIs) {
				wsSet[wk] = struct{}{}
			}
			for _, mem := range ls.State.Members {
				if mem != nil && mem.Worktree != nil {
					if wtKey := activeconv.NormalizeWorkspaceKey(mem.Worktree.Path); wtKey != "" && wtKey != defaultWorkspaceTrieKey {
						wsSet[wtKey] = struct{}{}
					}
				}
			}
		}
	}

	m.wsBus.mu.Lock()
	for _, wk := range m.wsBus.swarms[swarmID].WSKeys {
		if wk != "" {
			wsSet[wk] = struct{}{}
		}
	}
	for wk, r := range m.wsBus.rooms {
		if r == nil {
			continue
		}
		if _, has := r.localSwarms[swarmID]; has || slices.ContainsFunc(r.events, func(ev WorkspaceEvent) bool {
			return ev.Kind == WorkspaceEventNote && ev.FromSession == swarmID
		}) {
			wsSet[wk] = struct{}{}
		}
	}
	m.wsBus.mu.Unlock()

	wsKeys := slices.Sorted(maps.Keys(wsSet))
	if len(wsKeys) == 0 {
		return 0
	}
	m.wsBus.hydrateRooms(wsKeys)

	now := m.wsBus.now()
	var resolvedCount int
	var flushed []*workspaceRoom
	var notifies []wsBusSeq

	m.wsBus.mu.Lock()
	for _, wk := range wsKeys {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		effective, closedIDs := LatestEffectiveWorkspaceNotes(r.events)
		var lastSeq uint64
		for _, ev := range effective {
			noteID := workspaceNoteCanonicalID(ev)
			if noteID == "" || closedIDs[noteID] || ev.FromSession != swarmID || !isArchivableWorkspaceNoteKind(ev.Intent) {
				continue
			}
			evSt := strings.ToLower(strings.TrimSpace(ev.Status))
			if evSt != "" && evSt != collaboration.BlackboardStatusOpen {
				continue
			}
			stored, aErr := m.wsBus.appendEventLocked(r, WorkspaceEvent{
				Timestamp:       now,
				RepoFingerprint: r.repoFingerprint,
				Kind:            WorkspaceEventNote,
				Intent:          cmp.Or(strings.ToLower(strings.TrimSpace(ev.Intent)), "contract"),
				Title:           ev.Title,
				Status:          collaboration.BlackboardStatusResolved,
				SupersedesID:    noteID,
				ID:              noteID,
				FromSession:     swarmID,
				FromHost:        "local",
				FromLabel:       cmp.Or(ev.FromLabel, m.wsBus.swarms[swarmID].Title, swarmID),
				Paths:           slices.Clone(ev.Paths),
				Body:            fmt.Sprintf("auto-resolved on swarm %s (%s)", statusNorm, noteID),
				Branch:          r.branch,
				CommitSHA:       r.headSHA,
			})
			if aErr == nil {
				resolvedCount++
				lastSeq = stored.Seq
			}
		}
		if lastSeq > 0 {
			flushed = append(flushed, r)
			notifies = append(notifies, wsBusSeq{wk, lastSeq})
		}
	}
	m.wsBus.mu.Unlock()

	for _, r := range flushed {
		_ = m.wsBus.flushRoomDisk(r)
	}
	for _, n := range notifies {
		m.notifyChange("workspace:"+n.wsKey, n.busSeq)
	}
	return resolvedCount
}

func validateWorkspaceChoice(raw, fallback, kind string, allowed ...string) (string, error) {
	v := cmp.Or(strings.ToLower(strings.TrimSpace(raw)), fallback)
	if slices.Contains(allowed, v) {
		return v, nil
	}
	return "", fmt.Errorf("invalid workspace %s %q", kind, raw)
}

func (m *Coordinator) resolveCallerSessionIdentity(wsKey, swarmIDHint, callerConvID, fromLabel string) (string, string) {
	trimLbl := strings.TrimSpace(fromLabel)
	if sid := strings.TrimSpace(swarmIDHint); sid != "" {
		return sid, cmp.Or(trimLbl, cmp.Or(m.wsBus.SwarmTitle(sid), sid))
	}
	if strings.TrimSpace(callerConvID) == "" {
		lbl := cmp.Or(trimLbl, "operator")
		return lbl, lbl
	}
	var fromSession, label, firstSwarm string
	m.visitActiveMemberSwarms(callerConvID, func(cm model.ConvMembership, ls *SwarmView) bool {
		firstSwarm = cmp.Or(firstSwarm, cm.SwarmID)
		if wsKey != "" && !slices.Contains(NormalizeBusWSKeys(ls.State.WorkspaceURIs), wsKey) {
			return true
		}
		lbl := trimLbl
		if lbl == "" {
			lbl = cmp.Or(ls.State.Title, cm.SwarmID)
			if cm.MemberName != "" && cm.MemberName != model.RoleCoordinator {
				lbl = "@" + cm.MemberName + "@" + lbl
			}
		}
		fromSession, label = cm.SwarmID, lbl
		return false
	})
	if fromSession != "" {
		return fromSession, label
	}
	if firstSwarm != "" {
		return firstSwarm, cmp.Or(trimLbl, firstSwarm)
	}
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	if r := m.wsBus.ensureRoomLocked(wsKey); r != nil {
		if s := r.solos[callerConvID]; s != nil {
			return s.SessionID, cmp.Or(trimLbl, s.Label)
		}
		return m.wsBus.allocateSoloSessionIDLocked(r, callerConvID), trimLbl
	}
	return "conv:" + shortStr(callerConvID, 8), trimLbl
}

func (m *Coordinator) prepareAndAppendWorkspaceEvent(rawWSKey string, wsURIs []string, callerConvID, swarmID, fromLabel string, paths []string, build func(r *workspaceRoom, fromSession, fromLabel string, cleanPaths []string, now time.Time) WorkspaceEvent) (*workspaceRoom, string, WorkspaceEvent, error) {
	convID, wsKey, err := m.requireBusAndWSKey(rawWSKey, wsURIs, callerConvID, "")
	if err != nil {
		return nil, "", WorkspaceEvent{}, err
	}
	cleanPaths, err := SanitizePathList(paths)
	if err != nil {
		return nil, "", WorkspaceEvent{}, fmt.Errorf("invalid paths: %w", err)
	}
	if _, _, err := m.wsBus.ensureRoomLogWritable(wsKey); err != nil {
		return nil, "", WorkspaceEvent{}, err
	}
	rHydrated, id := m.wsBus.hydrateRoom(wsKey), m.wsBus.resolveRepoIdentity(context.Background(), wsKey, repoIdentityTimeout)
	fromSession, resolvedLabel := m.resolveCallerSessionIdentity(wsKey, swarmID, convID, fromLabel)
	now := m.wsBus.now()

	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(rHydrated, wsKey, id, now)
	stored, aErr := m.wsBus.appendEventLocked(r, build(r, fromSession, resolvedLabel, cleanPaths, now))
	m.wsBus.mu.Unlock()
	if aErr != nil {
		return nil, "", WorkspaceEvent{}, aErr
	}
	if fErr := m.wsBus.flushRoomDisk(r); fErr != nil {
		return nil, "", WorkspaceEvent{}, fErr
	}
	m.notifyChange("workspace:"+wsKey, stored.Seq)
	return r, wsKey, stored, nil
}

func (m *Coordinator) WorkspaceNote(req WorkspaceNoteRequest) (*WorkspaceEvent, error) {
	if strings.TrimSpace(req.Title) == "" && strings.TrimSpace(req.Body) == "" {
		return nil, errors.New("title or body is required for workspace note")
	}
	noteKind, err := validateWorkspaceChoice(req.Kind, "contract", "note kind", "contract", "hazard", "interface_reservation", "handoff")
	if err != nil {
		return nil, err
	}
	status := cmp.Or(strings.ToLower(strings.TrimSpace(req.Status)), collaboration.BlackboardStatusOpen)
	if err := collaboration.ValidateBlackboardStatus(status); err != nil {
		return nil, err
	}
	noteID := cmp.Or(strings.TrimSpace(req.ID), randomWorkspaceID("note"))
	_, _, stored, err := m.prepareAndAppendWorkspaceEvent(req.WSKey, req.WorkspaceURIs, req.CallerConvID, req.SwarmID, req.FromLabel, req.Paths, func(r *workspaceRoom, fromSession, fromLabel string, cleanPaths []string, now time.Time) WorkspaceEvent {
		return WorkspaceEvent{
			Timestamp: now, RepoFingerprint: r.repoFingerprint, Kind: WorkspaceEventNote, Intent: noteKind,
			Title: strings.TrimSpace(req.Title), Status: status, SupersedesID: strings.TrimSpace(req.SupersedesID), ID: noteID,
			FromSession: fromSession, FromHost: "local", FromLabel: fromLabel, Paths: cleanPaths, Body: req.Body,
			Branch: cmp.Or(strings.TrimSpace(req.Branch), r.branch), CommitSHA: cmp.Or(strings.TrimSpace(req.CommitSHA), r.headSHA),
			ArtifactRef: req.ArtifactRef,
		}
	})
	if err != nil {
		return nil, err
	}
	if stored.RepoFingerprint != "" {
		evCopy := stored
		evCopy.WSKey = ""
		m.dispatchWorkspaceAsync(func(ctx context.Context, disp MeshPublisher) {
			_ = disp.BroadcastWorkspaceBlackboard(ctx, evCopy)
		})
	}
	return &stored, nil
}

func (wb *workspaceBus) resolveThreadTTLLocked(r *workspaceRoom, threadID string, reqTTL *int, explicitSilent bool) (int, bool) {
	if explicitSilent {
		if threadID != "" {
			r.threadTTL[threadID] = 0
		}
		return 0, true
	}
	eff := defaultThreadRootTTLHops
	if threadID != "" {
		if prev, exists := r.threadTTL[threadID]; exists {
			eff = max(prev-1, 0)
		}
		if reqTTL != nil {
			eff = min(eff, collaboration.ClampTTLHops(*reqTTL))
		}
		r.threadTTL[threadID] = eff
		return eff, eff == 0
	}
	if reqTTL != nil {
		eff = collaboration.ClampTTLHops(*reqTTL)
	}
	return eff, eff == 0
}

func (wb *workspaceBus) allowSoloWakeLocked(r *workspaceRoom, sender, recipientConv string, now time.Time, maxCap int, window time.Duration) bool {
	if maxCap <= 0 {
		maxCap = defaultPeerWakeCap
	}
	if window <= 0 {
		window = defaultPeerWakeWindow
	}
	key := sender + "->" + recipientConv
	kept := pruneWakeTimestampsLocked(r.soloWakeLog[key], now.Add(-window))
	r.soloWakeLog[key] = kept
	if len(kept) >= maxCap {
		return false
	}
	r.soloWakeLog[key] = append(kept, now)
	return true
}

func (m *Coordinator) WorkspaceMessage(req WorkspaceMessageRequest) (*WorkspaceEvent, error) {
	text := strings.TrimSpace(req.Text)
	if text == "" {
		return nil, errors.New("message text is required")
	}
	to := cmp.Or(strings.TrimSpace(req.To), "all")
	intent, err := validateWorkspaceChoice(req.Intent, "fyi", "message intent",
		"fyi", "request_reply", "lease_request", "lease_yielded", "handoff", "contract", "hazard", "interface_reservation")
	if err != nil {
		return nil, err
	}
	// A defaulted intent is not evidence that an older caller sent an FYI.
	var wake *bool
	if req.Wake || strings.TrimSpace(req.Intent) != "" {
		wake = &req.Wake
	}
	evKind := WorkspaceEventMessage
	if intent == "lease_request" {
		evKind = WorkspaceEventLeaseRequest
	} else if intent == "lease_yielded" {
		evKind = WorkspaceEventLeaseYielded
	}
	threadID := strings.TrimSpace(req.ThreadID)
	_, wsKey, stored, err := m.prepareAndAppendWorkspaceEvent(req.WSKey, req.WorkspaceURIs, req.CallerConvID, req.SwarmID, req.FromLabel, req.Paths, func(r *workspaceRoom, fromSession, fromLabel string, cleanPaths []string, now time.Time) WorkspaceEvent {
		effTTL, effSilent := m.wsBus.resolveThreadTTLLocked(r, threadID, req.TTLHops, req.Silent)
		ev := WorkspaceEvent{
			Timestamp: now, RepoFingerprint: r.repoFingerprint, Kind: evKind, Intent: intent, Wake: wake,
			FromSession: fromSession, FromHost: "local", FromLabel: fromLabel, ToSession: to, ToMember: normalizeMemberName(req.ToMember),
			ThreadID: threadID, TTLHops: effTTL, Silent: effSilent, Paths: cleanPaths, Body: text,
			Branch: cmp.Or(strings.TrimSpace(req.Branch), r.branch), CommitSHA: cmp.Or(strings.TrimSpace(req.CommitSHA), r.headSHA),
			ArtifactRef: req.ArtifactRef,
		}
		if intent == "lease_request" {
			target := strings.TrimSpace(req.To)
			if target == "all" {
				target = ""
			}
			m.wsBus.registerSoftLeaseWatcherLocked(r, softLeaseWatcher{
				WSKey:          r.wsKey,
				WatcherSession: fromSession,
				WatcherConvID:  cmp.Or(strings.TrimSpace(req.CallerConvID), strings.TrimSpace(req.RootConvID)),
				TargetSession:  target,
				Paths:          cleanPaths,
				CreatedAt:      now,
			}, now)
		}
		return ev
	})
	if err != nil {
		return nil, err
	}
	m.deliverWorkspaceEventLocalDedup(wsKey, stored, req.CallerConvID, req.RootConvID, make(map[string]struct{}), make(map[string]struct{}))
	m.deliverWorkspaceEventRemote(stored)
	if intent == "lease_yielded" {
		m.fireSoftLeaseWatchers([]string{wsKey}, stored.FromSession, stored.Paths, truncateText(stored.Body, 180))
	}
	out := cloneWorkspaceEvent(stored)
	return &out, nil
}

func (m *Coordinator) deliverWorkspaceEventLocalDedup(wsKey string, ev WorkspaceEvent, senderConvID, senderRootConvID string, seenSwarm, seenSolo map[string]struct{}) {
	to := cmp.Or(strings.TrimSpace(ev.ToSession), "all")
	if m == nil || m.wsBus == nil || strings.HasPrefix(to, "peer:") {
		return
	}
	now, isLocalSender := m.wsBus.now(), ev.FromHost == "" || ev.FromHost == "local"
	type swarmDeliverTarget struct {
		sid string
		ev  WorkspaceEvent
	}
	var targetSwarms []swarmDeliverTarget
	type soloDeliverTarget struct {
		solo  WorkspaceSoloSession
		paths []string
	}
	var targetSolos []soloDeliverTarget

	m.wsBus.mu.Lock()
	var fromRoot string
	if isLocalSender {
		fromRoot = cmp.Or(m.wsBus.swarms[ev.FromSession].RootSwarmID, ev.FromSession)
		if _, ok := m.wsBus.swarms[ev.FromSession]; !ok {
			fromRoot = ""
		}
	}
	if r := m.wsBus.rooms[wsKey]; r != nil {
		for _, wk := range m.wsBus.relatedRoomKeysLocked(r, wsKey) {
			rm := m.wsBus.rooms[wk]
			if rm == nil {
				continue
			}
			mp := m.wsBus.roomPathMappingLocked(rm, r)
			rmPaths := ev.Paths
			if len(ev.Paths) > 0 && (mp.addPrefix != "" || mp.filterPrefix != "") {
				rmPaths = translateRoomPaths(ev.Paths, mp.addPrefix, mp.filterPrefix)
				if len(rmPaths) == 0 && to == "all" {
					continue
				}
			}
			rmEv := cloneWorkspaceEvent(ev)
			rmEv.Paths = rmPaths
			for sid := range rm.localSwarms {
				if sid == ev.FromSession || (to != "all" && to != sid) {
					continue
				}
				if to == "all" {
					targetRoot := cmp.Or(m.wsBus.swarms[sid].RootSwarmID, sid)
					if targetRoot != sid || (fromRoot != "" && targetRoot == fromRoot) {
						continue
					}
				}
				if _, dup := seenSwarm[sid]; !dup {
					seenSwarm[sid] = struct{}{}
					targetSwarms = append(targetSwarms, swarmDeliverTarget{sid: sid, ev: rmEv})
				}
			}
			for _, s := range rm.solos {
				if s == nil || isExpiredAt(s.ExpiresAt, now) || s.SessionID == ev.FromSession || s.ConvID == senderConvID ||
					(senderRootConvID != "" && (s.RootConvID == senderRootConvID || s.ConvID == senderRootConvID)) || (to != "all" && to != s.SessionID && to != s.ConvID) {
					continue
				}
				if _, dup := seenSolo[s.ConvID]; !dup {
					seenSolo[s.ConvID] = struct{}{}
					targetSolos = append(targetSolos, soloDeliverTarget{solo: cloneSoloSession(s), paths: rmPaths})
				}
			}
		}
	}
	m.wsBus.mu.Unlock()

	slices.SortFunc(targetSwarms, func(a, b swarmDeliverTarget) int { return cmp.Compare(a.sid, b.sid) })
	if isLocalSender && to != "all" && !strings.HasPrefix(to, "conv:") && len(targetSwarms) == 0 && to != ev.FromSession {
		if _, dup := seenSwarm[to]; !dup {
			if ls, err := m.readSwarm(to); err == nil && ls != nil && ls.Active {
				seenSwarm[to] = struct{}{}
				targetSwarms = append(targetSwarms, swarmDeliverTarget{sid: to, ev: ev})
			}
		}
	}

	hostTag, intentLabel := cmp.Or(ev.FromHost, "local"), cmp.Or(ev.Intent, "fyi")
	wakeSenderKey := cmp.Or(func() string {
		if !isLocalSender {
			return "host:" + ev.FromHost
		}
		return ""
	}(), ev.FromSession)
	wakeReason, promptBody := fmt.Sprintf("workspace peer %s (%s)", ev.FromSession, intentLabel), truncateText(ev.Body, 240)

	for _, target := range targetSwarms {
		if m.delivery != nil {
			m.delivery.DeliverSwarm(target.sid, target.ev, wsKey, now)
		}
	}

	explicitWake := ev.Wake != nil && *ev.Wake
	if !ev.Silent && (ev.Intent == "request_reply" || ev.Intent == "lease_request" || explicitWake) && m.delivery != nil && m.delivery.WakeEnabled() && len(targetSolos) > 0 {
		capCount, window := m.wakeLimits()
		for _, target := range targetSolos {
			solo := target.solo
			if activeconv.IsSyntheticConvID(solo.ConvID) {
				continue
			}
			pathNote := ""
			if len(target.paths) > 0 {
				pathNote = " [paths: " + strings.Join(target.paths, ", ") + "]"
			}
			m.wsBus.mu.Lock()
			rm := m.wsBus.rooms[solo.WSKey]
			allowed := rm != nil && m.wsBus.allowSoloWakeLocked(rm, wakeSenderKey, solo.ConvID, now, capCount, window)
			m.wsBus.mu.Unlock()
			if allowed {
				m.delivery.DeliverSolo(WakeIntent{
					SwarmID: "workspace:" + solo.WSKey, MemberName: solo.SessionID, ConvID: solo.ConvID, Seq: ev.Seq, Reason: wakeReason, UrgentPeer: true,
					ActionPrompt: fmt.Sprintf("- Workspace peer %q (%s, intent=%s) sent message #%d%s: %s\n- Reply via `call_mcp_tool(ServerName=\"nectere_nectere\", ToolName=\"nex_workspace\", Arguments={\"action\":\"message\",\"to\":%q,\"intent\":\"fyi\",\"text\":\"...\"})`.",
						ev.FromSession, hostTag, intentLabel, ev.Seq, pathNote, promptBody, ev.FromSession),
				})
			}
		}
	}
}

func (m *Coordinator) deliverWorkspaceEventRemote(ev WorkspaceEvent) {
	if m == nil || m.wsBus == nil || ev.RepoFingerprint == "" {
		return
	}
	to := strings.TrimSpace(ev.ToSession)
	var peerPrefixes []string
	if strings.HasPrefix(to, "peer:") {
		if parts := strings.SplitN(to, ":", 3); len(parts) >= 2 && strings.TrimSpace(parts[1]) != "" {
			peerPrefixes = []string{strings.TrimSpace(parts[1])}
		}
	} else if to == "" || to == "all" {
		now := m.wsBus.now()
		m.wsBus.mu.Lock()
		for _, rs := range m.wsBus.remoteByFP[ev.RepoFingerprint] {
			if rs != nil && !isExpiredAt(rs.ExpiresAt, now) && rs.PeerPrefix != "" && !slices.Contains(peerPrefixes, rs.PeerPrefix) {
				peerPrefixes = append(peerPrefixes, rs.PeerPrefix)
			}
		}
		m.wsBus.mu.Unlock()
		slices.Sort(peerPrefixes)
	}
	if len(peerPrefixes) == 0 {
		return
	}
	evWire := ev
	evWire.WSKey, evWire.OriginMsgID = "", cmp.Or(evWire.OriginMsgID, randomWorkspaceID("wmsg"))
	for _, pfx := range peerPrefixes {
		target := pfx
		m.dispatchWorkspaceAsync(func(ctx context.Context, disp MeshPublisher) {
			_ = disp.SendWorkspaceMessage(ctx, target, evWire)
		})
	}
}

func callerLastReadLocked(r *workspaceRoom, callerConvID, swarmID string) (lastRead uint64) {
	if callerConvID != "" && r.solos[callerConvID] != nil {
		lastRead = r.solos[callerConvID].LastReadSeq
	}
	if swarmID != "" {
		lastRead = max(lastRead, r.swarmCursors[swarmID])
	}
	return lastRead
}

func unreadEventsStart(events []WorkspaceEvent, seq uint64) int {
	if seq == 0 || len(events) == 0 {
		return 0
	}
	return sort.Search(len(events), func(i int) bool { return events[i].Seq > seq })
}

func (m *Coordinator) WorkspaceRead(req WorkspaceReadRequest) (*WorkspaceReadResult, error) {
	convID, wsKey, err := m.requireBusAndWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "")
	if err != nil {
		return nil, err
	}
	kindFilter, fromFilter, pathFilter := strings.ToLower(strings.TrimSpace(req.Kind)), strings.TrimSpace(req.From), ""
	if strings.TrimSpace(req.Path) != "" {
		if pathFilter, _, err = SanitizePathPattern(req.Path); err != nil {
			return nil, fmt.Errorf("invalid path filter: %w", err)
		}
	}
	isFiltered, swarmID := kindFilter != "" || pathFilter != "" || fromFilter != "", strings.TrimSpace(req.SwarmID)
	if swarmID == "" && convID != "" {
		swarmID, _ = m.SwarmIDForConversation(convID)
	}
	limit := min(max(req.Limit, 1), 500)
	if req.Limit <= 0 {
		limit = 50
	}

	rHydrated := m.wsBus.hydrateRoom(wsKey)
	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(rHydrated, wsKey, repoIdentityInfo{}, m.wsBus.now())
	appliedSince := req.SinceSeq
	if req.UnreadOnly && appliedSince == 0 {
		appliedSince = callerLastReadLocked(r, convID, swarmID)
	}
	var out []WorkspaceEvent
	for i := unreadEventsStart(r.events, appliedSince); i < len(r.events); i++ {
		ev := r.events[i]
		if ev.Kind == workspaceEventCompactionBoundary || ev.Seq <= appliedSince ||
			(kindFilter != "" && strings.ToLower(ev.Kind) != kindFilter && strings.ToLower(ev.Intent) != kindFilter) ||
			(fromFilter != "" && ev.FromSession != fromFilter && ev.FromLabel != fromFilter) {
			continue
		}
		if pathFilter != "" {
			if _, ok := pathsOverlapAny(pathFilter, ev.Paths); !ok {
				continue
			}
		}
		out = append(out, cloneWorkspaceEvent(ev))
		if len(out) >= limit {
			break
		}
	}
	nextSince := appliedSince
	if len(out) > 0 {
		nextSince = out[len(out)-1].Seq
	} else if !isFiltered {
		nextSince = max(nextSince, r.busSeq)
	}
	cursorAdvanced := false
	if !isFiltered && nextSince > 0 {
		if convID != "" && r.solos[convID] != nil && nextSince > r.solos[convID].LastReadSeq {
			r.solos[convID].LastReadSeq, cursorAdvanced = nextSince, true
		}
		if swarmID != "" && nextSince > r.swarmCursors[swarmID] {
			r.swarmCursors[swarmID], cursorAdvanced = nextSince, true
		}
	}
	headSeq := r.busSeq
	m.wsBus.mu.Unlock()
	return &WorkspaceReadResult{WSKey: wsKey, HeadSeq: headSeq, AppliedSince: appliedSince, NextSinceSeq: nextSince, CursorAdvanced: cursorAdvanced, Events: out}, nil
}

func (m *Coordinator) CollectWorkspacePeerBlackboardSeed(swarmID string, wsURIs []string) (siblingSwarmIDs []string, noteEntries []model.BlackboardEntry) {
	keys := NormalizeBusWSKeys(wsURIs)
	if m == nil || m.wsBus == nil || len(keys) == 0 {
		return nil, nil
	}
	seenWS, seenSwarm, seenNote := make(map[string]struct{}), map[string]struct{}{swarmID: {}}, make(map[string]struct{})
	m.wsBus.mu.Lock()
	for _, wk := range keys {
		seenWS[wk] = struct{}{}
		for _, otherWK := range m.wsBus.relatedRoomKeysLocked(m.wsBus.rooms[wk], wk) {
			seenWS[otherWK] = struct{}{}
		}
	}
	m.wsBus.mu.Unlock()
	allWS := slices.Sorted(maps.Keys(seenWS))
	m.wsBus.hydrateRooms(allWS)

	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	for _, wk := range allWS {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		for sid := range r.localSwarms {
			if _, skip := seenSwarm[sid]; !skip {
				seenSwarm[sid] = struct{}{}
				siblingSwarmIDs = append(siblingSwarmIDs, sid)
			}
		}
		effectiveNotes, _ := LatestEffectiveWorkspaceNotes(r.events)
		for _, ev := range effectiveNotes {
			host := cmp.Or(ev.FromHost, "local")
			nKey := host + "|" + ev.FromSession + "|" + cmp.Or(ev.ID, strconv.FormatUint(ev.Seq, 10))
			if _, dup := seenNote[nKey]; dup {
				continue
			}
			seenNote[nKey] = struct{}{}
			bbKind, bbStatus := ev.Intent, ev.Status
			if collaboration.ValidateBlackboardKind(bbKind) != nil {
				bbKind = collaboration.BlackboardKindContract
			}
			if collaboration.ValidateBlackboardStatus(bbStatus) != nil {
				bbStatus = collaboration.BlackboardStatusOpen
			}
			noteEntries = append(noteEntries, model.BlackboardEntry{
				Seq: ev.Seq, SwarmID: "workspace:" + host + ":" + ev.FromSession, ID: cmp.Or(ev.ID, fmt.Sprintf("ws-note-%d", ev.Seq)),
				Kind: bbKind, Domain: "workspace", Files: slices.Clone(ev.Paths), Title: ev.Title, Body: ev.Body,
				Status: bbStatus, SupersedesID: ev.SupersedesID, Author: ev.FromSession, CreatedAt: ev.Timestamp,
				PrevSHA256: ev.PrevSHA256, EntrySHA256: ev.EntrySHA256,
			})
		}
	}
	slices.Sort(siblingSwarmIDs)
	return
}
