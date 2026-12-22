package workspace

import (
	"cmp"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// --- Hook Summary & Delta Injection (-99% Bloat: SessionStart-only Full Summary, Delta/Repo/Audience-Filtered PreInvocation) ---

func appendCappedLines(lines []string, limit int, overflowFmt string) []string {
	if len(lines) <= limit {
		return lines
	}
	return append(slices.Clone(lines[:limit]), fmt.Sprintf(overflowFmt, len(lines)-limit))
}

func renderHookWorkspaceBlock(wk string, curVer, curSeq uint64, peerCount int, isSessionStart bool, leaseBodyLines []string, unreadEvents []WorkspaceEvent) string {
	bodyLines := slices.Clone(leaseBodyLines)
	if len(unreadEvents) > 0 {
		start := max(len(unreadEvents)-maxWorkspaceHookEventLines, 0)
		for _, ev := range unreadEvents[start:] {
			bodyLines = append(bodyLines, fmt.Sprintf("- [#%d %s/%s] %s: %s", ev.Seq, ev.Kind, cmp.Or(ev.Intent, "fyi"), ev.FromSession, truncateText(cmp.Or(ev.Title, ev.Body), 140)))
		}
		if start > 0 {
			bodyLines = append(bodyLines, fmt.Sprintf("- (+%d earlier unread workspace events; call `nex_workspace(action=\"read\", unread_only=true)`)", start))
		}
	}
	if len(bodyLines) == 0 {
		return ""
	}
	if !isSessionStart {
		return fmt.Sprintf("<nectere_workspace ws_key=%q version=%d bus_seq=%d peers=%d mode=\"delta\">\n%s\n</nectere_workspace>",
			wk, curVer, curSeq, peerCount, strings.Join(bodyLines, "\n"))
	}
	return fmt.Sprintf("<nectere_workspace ws_key=%q version=%d bus_seq=%d peers=%d>\n%s\n%s\n</nectere_workspace>",
		wk, curVer, curSeq, peerCount, strings.Join(bodyLines, "\n"), workspaceHookGuidance)
}

func isWellKnownDotlessFile(base string) bool {
	switch base {
	case "Makefile", "Dockerfile", "Containerfile", "Jenkinsfile", "Vagrantfile", "Procfile",
		"Gemfile", "Rakefile", "Justfile", "BUILD", "WORKSPACE", "LICENSE", "COPYING",
		"NOTICE", "README", "CHANGELOG", "CONTRIBUTING", "CODEOWNERS", "OWNERS", "AUTHORS":
		return true
	default:
		return false
	}
}

func HookPathDir(raw string) string {
	norm := filepath.ToSlash(strings.TrimSpace(raw))
	for strings.HasPrefix(norm, "./") {
		norm = strings.TrimPrefix(norm, "./")
	}
	explicitDir := norm == "." || norm == ".." || norm == "/" ||
		strings.HasSuffix(norm, "/") || strings.HasSuffix(norm, "/**") || strings.HasSuffix(norm, "/*")
	canon := strings.TrimSuffix(norm, "/**")
	canon = strings.TrimSuffix(canon, "/*")
	canon = strings.Trim(canon, "/")
	for strings.HasPrefix(canon, "./") {
		canon = strings.TrimPrefix(canon, "./")
	}
	if canon == "" || canon == "." || canon == "**" || canon == "*" {
		return "."
	}
	if explicitDir {
		return canon
	}
	idx := strings.LastIndexByte(canon, '/')
	base := canon
	if idx >= 0 {
		base = canon[idx+1:]
	}
	if strings.ContainsAny(base, ".*?[{") || isWellKnownDotlessFile(base) {
		if idx < 0 {
			return "."
		}
		return canon[:idx]
	}
	return canon
}

func PathsOverlapDirPkg(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if canonicalPathsOverlap(a, b) {
		return true
	}
	da, db := HookPathDir(a), HookPathDir(b)
	if da == "" || db == "" {
		return false
	}
	if da == db {
		return true
	}
	return da != "." && db != "." && (strings.HasPrefix(da, db+"/") || strings.HasPrefix(db, da+"/"))
}

func eventPathsOverlapCaller(evPaths, callerPaths []string) bool {
	for _, ep := range evPaths {
		if canon, _, err := SanitizePathPattern(ep); err == nil && canon != "" {
			for _, cp := range callerPaths {
				if PathsOverlapDirPkg(canon, cp) {
					return true
				}
			}
		} else {
			for _, cp := range callerPaths {
				if PathsOverlapDirPkg(ep, cp) {
					return true
				}
			}
		}
	}
	return false
}

type hookCallerProfile struct {
	callerSwarms       map[string]struct{}
	callerRoots        map[string]struct{}
	callerMemberNames  map[string]bool
	callerMemberLabels map[string]bool
	callerSoloIDs      map[string]bool
	soloExempt         soloExemptContext
	targetRepos        map[string]bool
	hasActiveTask      bool
	isCoordinator      bool
	callerScopePaths   []string
	hasCallerTask      bool
}

func (m *Coordinator) collectHookCallerProfile(convID, rootConvID string, keys []string, synthetic bool) hookCallerProfile {
	prof := hookCallerProfile{
		callerSwarms:       make(map[string]struct{}),
		callerRoots:        make(map[string]struct{}),
		callerMemberNames:  make(map[string]bool),
		callerMemberLabels: make(map[string]bool),
		callerSoloIDs:      make(map[string]bool),
		targetRepos:        make(map[string]bool),
	}
	if synthetic {
		return prof
	}
	prof.callerSoloIDs[convID] = true
	mems := m.MembershipsForConversation(convID)
	callerSwarmBool := make(map[string]bool, len(mems))
	activeTaskRepos := make(map[string]bool)
	allSwarmRepos := make(map[string]bool)
	scopeSeen := make(map[string]bool)
	addScope := func(paths ...string) {
		for _, p := range paths {
			if canon, _, err := SanitizePathPattern(p); err == nil && canon != "" && !scopeSeen[canon] {
				scopeSeen[canon] = true
				prof.callerScopePaths = append(prof.callerScopePaths, canon)
			}
		}
	}

	m.wsBus.mu.Lock()
	for _, cm := range mems {
		prof.callerSwarms[cm.SwarmID] = struct{}{}
		callerSwarmBool[cm.SwarmID] = true
		root := cmp.Or(m.wsBus.swarms[cm.SwarmID].RootSwarmID, cm.SwarmID)
		prof.callerRoots[root] = struct{}{}
	}
	m.wsBus.mu.Unlock()

	for _, cm := range mems {
		if cm.Role == model.RoleCoordinator || cm.MemberName == model.RoleCoordinator {
			prof.isCoordinator = true
		}
		if nm := normalizeMemberName(cm.MemberName); nm != "" {
			prof.callerMemberNames[nm] = true
		}
		ls, err := m.readSwarm(cm.SwarmID)
		if err != nil || ls == nil || !ls.Active {
			continue
		}
		if ls.State != nil && ls.State.Status == model.SwarmStatusActive {
			if ls.State.Lineage != nil && ls.State.Lineage.RootSwarmID != "" {
				prof.callerRoots[ls.State.Lineage.RootSwarmID] = struct{}{}
			}
			if ls.State.CoordinatorConvID == convID {
				prof.isCoordinator = true
				prof.callerMemberNames[model.RoleCoordinator] = true
			}
			if ls.State.Title != "" && cm.MemberName != "" {
				prof.callerMemberLabels["@"+cm.MemberName+"@"+ls.State.Title] = true
			}
			swKeys := NormalizeBusWSKeys(ls.State.WorkspaceURIs)
			for _, wk := range swKeys {
				allSwarmRepos[wk] = true
			}
			mem := ls.State.Members[cm.MemberName]
			if mem != nil && mem.State != model.MemberStateKilled {
				if mem.Role == model.RoleCoordinator {
					prof.isCoordinator = true
				}
				if mem.Worktree != nil {
					if wtk := activeconv.NormalizeWorkspaceKey(mem.Worktree.Path); wtk != "" && wtk != defaultWorkspaceTrieKey {
						swKeys = append(swKeys, wtk)
						allSwarmRepos[wtk] = true
					}
				}
			}
			for _, t := range ls.State.Tasks {
				if t == nil {
					continue
				}
				isMine := t.Assignee == cm.MemberName && (t.Status == model.TaskStatusActive || t.Status == model.TaskStatusReported || t.Status == model.TaskStatusReviewed)
				if t.Status == model.TaskStatusActive && t.Assignee == cm.MemberName {
					prof.hasActiveTask = true
					for _, wk := range swKeys {
						activeTaskRepos[wk] = true
					}
				}
				if isMine {
					prof.hasCallerTask = true
					addScope(t.OwnedPaths...)
					addScope(t.ReadPaths...)
					for _, dep := range t.PendingDeps {
						if dt := ls.State.Tasks[sanitizeName(dep.TaskName)]; dt != nil {
							addScope(dt.OwnedPaths...)
							addScope(dt.ReadPaths...)
						}
					}
					for _, dep := range t.PinnedDeps {
						if dep.TaskID == "" {
							continue
						}
						if dt := ls.State.Tasks[sanitizeName(dep.TaskID)]; dt != nil {
							addScope(dt.OwnedPaths...)
							addScope(dt.ReadPaths...)
							continue
						}
						for _, cand := range ls.State.Tasks {
							if cand != nil && cand.TaskID == dep.TaskID {
								addScope(cand.OwnedPaths...)
								addScope(cand.ReadPaths...)
							}
						}
					}
					for _, cr := range t.ContextRefs {
						if ct := ls.State.Tasks[sanitizeName(cr.TaskName)]; ct != nil {
							addScope(ct.OwnedPaths...)
							addScope(ct.ReadPaths...)
						}
					}
				}
			}
		}
	}

	if len(activeTaskRepos) > 0 {
		prof.targetRepos = activeTaskRepos
	} else {
		prof.targetRepos = allSwarmRepos
	}
	if m.pathIndex != nil && len(prof.callerSwarms) > 0 {
		snapKeys := slices.Clone(keys)
		for wk := range allSwarmRepos {
			if !slices.Contains(snapKeys, wk) {
				snapKeys = append(snapKeys, wk)
			}
		}
		for _, l := range m.pathIndex.Snapshot(snapKeys) {
			if _, isSelf := prof.callerSwarms[l.SwarmID]; isSelf && l.Path != "" {
				addScope(l.Path)
			}
		}
	}
	slices.Sort(prof.callerScopePaths)
	prof.soloExempt = m.collectSoloExemptContext(convID, rootConvID, callerSwarmBool)
	return prof
}

func (wb *workspaceBus) callerTargetsRoomLocked(wk string, r *workspaceRoom, targetRepos map[string]bool) bool {
	if len(targetRepos) == 0 || targetRepos[wk] {
		return true
	}
	for tw := range targetRepos {
		if tr := wb.rooms[tw]; tr != nil {
			if (r != nil && r.gitCommonDir != "" && r.gitCommonDir == tr.gitCommonDir) ||
				(r != nil && r.repoFingerprint != "" && r.repoFingerprint == tr.repoFingerprint) {
				return true
			}
		}
	}
	return false
}

func filterHookEventsForAudience(events []WorkspaceEvent, prevSeq uint64, preInv bool, prof *hookCallerProfile, closedNoteIDs map[string]bool) []WorkspaceEvent {
	var out []WorkspaceEvent
	for _, ev := range events {
		if ev.Kind == workspaceEventCompactionBoundary || (preInv && ev.Seq <= prevSeq) {
			continue
		}
		// Drop self-originated events.
		if ev.FromSession != "" {
			if _, selfSw := prof.callerSwarms[ev.FromSession]; selfSw {
				continue
			}
			if prof.callerSoloIDs[ev.FromSession] {
				continue
			}
		}
		if ev.FromLabel != "" && prof.callerMemberLabels[ev.FromLabel] {
			continue
		}
		// Drop resolved/superseded archive notes from active push.
		if ev.Kind == WorkspaceEventNote {
			evSt := strings.ToLower(strings.TrimSpace(ev.Status))
			if evSt == collaboration.BlackboardStatusResolved || evSt == collaboration.BlackboardStatusSuperseded {
				continue
			}
			if noteID := workspaceNoteCanonicalID(ev); noteID != "" && closedNoteIDs[noteID] {
				continue
			}
		}
		// Drop events explicitly addressed to a different swarm/session.
		toSess := strings.TrimSpace(ev.ToSession)
		if toSess != "" && toSess != "all" {
			_, toCallerSw := prof.callerSwarms[toSess]
			if !toCallerSw && !prof.callerSoloIDs[toSess] {
				continue
			}
		}
		if !preInv {
			out = append(out, ev)
			continue
		}
		// Audience filter for non-coordinator workers: suppress irrelevant coordinator/other-member chatter.
		// Solo conversations (not enrolled in any swarm) are top-level sessions and receive workspace broadcasts.
		if !prof.isCoordinator && len(prof.callerSwarms) > 0 {
			toMem := normalizeMemberName(ev.ToMember)
			toMe := toMem != "" && prof.callerMemberNames[toMem]
			overlaps := len(ev.Paths) > 0 && eventPathsOverlapCaller(ev.Paths, prof.callerScopePaths)
			if toMem != "" && !toMe && !overlaps {
				continue
			}
			if ev.Silent && !toMe && !overlaps {
				continue
			}
			intent := strings.ToLower(strings.TrimSpace(ev.Intent))
			if (intent == "" || intent == "fyi" || intent == "handoff") && (ev.Kind == WorkspaceEventMessage || ev.Kind == WorkspaceEventNote) {
				if !toMe && !overlaps {
					continue
				}
			}
			if len(ev.Paths) > 0 && !toMe && !overlaps {
				continue
			}
		}
		out = append(out, ev)
	}
	return out
}

func formatCompactSwarmLeaseLine(wk, rootID, title string, leases []ActivePathLease, callerPaths []string) (line string, minRank, modeRank int) {
	hasWrite, hasIso := false, false
	writeCnt, readCnt, minRank := 0, 0, 3
	type dirStat struct {
		dir       string
		count     int
		hasWrite  bool
		minRank   int
		firstPath string
	}
	byDir := make(map[string]*dirStat)
	seenPath := make(map[string]bool)
	for _, l := range leases {
		isW := strings.EqualFold(string(l.Mode), string(leaseModeWrite)) || l.ReviewPin
		if isW {
			hasWrite = true
		}
		if l.WorkspaceKey != wk {
			hasIso = true
		}
		r := WorkspacePathRelevanceRank(l.Path, callerPaths)
		if r < minRank {
			minRank = r
		}
		pk := l.Path
		if seenPath[pk] {
			continue
		}
		seenPath[pk] = true
		if isW {
			writeCnt++
		} else {
			readCnt++
		}
		d := HookPathDir(l.Path)
		st := byDir[d]
		if st == nil {
			st = &dirStat{dir: d, minRank: r, firstPath: l.Path}
			byDir[d] = st
		}
		st.count++
		if isW {
			st.hasWrite = true
		}
		if r < st.minRank {
			st.minRank = r
		}
	}
	dirs := make([]*dirStat, 0, len(byDir))
	for _, st := range byDir {
		dirs = append(dirs, st)
	}
	slices.SortFunc(dirs, func(a, b *dirStat) int {
		aw, bw := 1, 1
		if a.hasWrite {
			aw = 0
		}
		if b.hasWrite {
			bw = 0
		}
		return cmp.Or(cmp.Compare(a.minRank, b.minRank), cmp.Compare(aw, bw), cmp.Compare(b.count, a.count), cmp.Compare(a.dir, b.dir))
	})
	totalUnique := writeCnt + readCnt
	parts := make([]string, 0, min(len(dirs), 4)+1)
	for i, d := range dirs {
		if i >= 4 {
			parts = append(parts, fmt.Sprintf("+%d dirs", len(dirs)-4))
			break
		}
		if d.count == 1 && (totalUnique <= 2 || d.minRank <= 1) {
			parts = append(parts, d.firstPath)
		} else {
			parts = append(parts, fmt.Sprintf("%s(%d)", d.dir, d.count))
		}
	}
	modeTag, modeRank := "read", 1
	if hasWrite {
		modeTag, modeRank = "write", 0
	}
	scopeTag := ""
	if hasIso {
		scopeTag = " [isolated_worktree]"
	}
	titleTag := ""
	if title != "" {
		titleTag = fmt.Sprintf(" %q", truncateText(title, 36))
	}
	counts := ""
	switch {
	case writeCnt > 0 && readCnt > 0:
		counts = fmt.Sprintf("%dw/%dr", writeCnt, readCnt)
	case writeCnt > 0:
		counts = fmt.Sprintf("%dw", writeCnt)
	default:
		counts = fmt.Sprintf("%dr", readCnt)
	}
	line = fmt.Sprintf("- [lease:%s]%s %s%s: %s [%s]", modeTag, scopeTag, rootID, titleTag, counts, strings.Join(parts, ", "))
	return line, minRank, modeRank
}

func (m *Coordinator) buildHookSummaryLines(wk string, snap roomPeersSnapshot, convID, rootConvID string, prof *hookCallerProfile, isSameTree func(sid, root string) bool, now time.Time) ([]string, int) {
	var peerSwarmIDs []string
	for _, sid := range snap.localSwarmIDs {
		if !isSameTree(sid, snap.swarmRoots[sid]) {
			peerSwarmIDs = append(peerSwarmIDs, sid)
		}
	}
	var peerSolos []WorkspaceSoloSession
	for _, s := range snap.solos {
		if !isSoloSelfExemptWithContext(s, convID, rootConvID, &prof.soloExempt) {
			peerSolos = append(peerSolos, s)
		}
	}
	if len(peerSwarmIDs)+len(peerSolos)+len(snap.remotes) == 0 {
		return nil, 0
	}

	leasesByRoot := make(map[string][]ActivePathLease)
	for _, l := range m.pathIndex.Snapshot(append([]string{wk}, snap.siblingWSKeys...)) {
		tl, ok := translateSiblingLease(l, snap.sibMaps, wk)
		if !ok {
			continue
		}
		rootID := cmp.Or(tl.RootSwarmID, cmp.Or(snap.swarmRoots[tl.SwarmID], tl.SwarmID))
		if isSameTree(tl.SwarmID, rootID) {
			continue
		}
		leasesByRoot[rootID] = append(leasesByRoot[rootID], tl)
	}

	rootChildCounts, seenRoot := make(map[string]int), make(map[string]bool)
	var unleasedRoots []string
	for _, sid := range peerSwarmIDs {
		rootID := cmp.Or(snap.swarmRoots[sid], sid)
		if sid != rootID {
			rootChildCounts[rootID]++
		}
		if !seenRoot[rootID] {
			seenRoot[rootID] = true
			if len(leasesByRoot[rootID]) == 0 {
				unleasedRoots = append(unleasedRoots, rootID)
			}
		}
	}
	for rootID := range leasesByRoot {
		if !seenRoot[rootID] {
			seenRoot[rootID] = true
		}
	}
	peerCount := len(seenRoot) + len(peerSolos) + len(snap.remotes)
	if peerCount == 0 {
		return nil, 0
	}

	type rankedLine struct {
		rank, modeRank int
		line           string
	}
	var ranked []rankedLine
	for _, rootID := range slices.Sorted(maps.Keys(leasesByRoot)) {
		title := cmp.Or(snap.swarmTitles[rootID], snap.swarmTitles[leasesByRoot[rootID][0].SwarmID])
		line, minR, mRank := formatCompactSwarmLeaseLine(wk, rootID, title, leasesByRoot[rootID], prof.callerScopePaths)
		ranked = append(ranked, rankedLine{rank: minR, modeRank: mRank, line: line})
	}
	slices.SortStableFunc(ranked, func(a, b rankedLine) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.modeRank, b.modeRank), cmp.Compare(a.line, b.line))
	})

	lines := make([]string, 0, len(ranked)+len(unleasedRoots)+len(peerSolos)+len(snap.remotes))
	for _, rl := range ranked {
		lines = append(lines, rl.line)
	}
	slices.Sort(unleasedRoots)
	for _, rootID := range unleasedRoots {
		title, extra := "", " (active)"
		if t := snap.swarmTitles[rootID]; t != "" {
			title = fmt.Sprintf(" %q", truncateText(t, 48))
		}
		if ch := rootChildCounts[rootID]; ch > 0 {
			extra = fmt.Sprintf(" (active, +%d child swarms)", ch)
		}
		lines = append(lines, fmt.Sprintf("- [swarm] %s%s%s", rootID, title, extra))
	}
	for _, s := range peerSolos {
		lbl, suffix := soloOwnerTag(&s), " (active)"
		if paths := activeSoftClaimPaths(s, now); len(paths) > 0 {
			suffix = " -> " + strings.Join(paths, ", ")
		}
		lines = append(lines, "- [solo] "+lbl+suffix)
	}
	for _, rs := range snap.remotes {
		allP, br := append(slices.Clone(rs.WritePaths), rs.SoftPaths...), ""
		if rs.Branch != "" {
			br = " branch=" + rs.Branch
		}
		suffix := " (active)"
		if len(allP) > 0 {
			suffix = " -> " + strings.Join(allP, ", ")
		}
		lines = append(lines, fmt.Sprintf("- [remote:%s%s] %s%s", cmp.Or(rs.HostLabel, rs.PeerPrefix), br, rs.FullSessionID, suffix))
	}
	return appendCappedLines(lines, maxWorkspaceHookLeaseLines, "- (+%d more peer leases/sessions; call `nex_workspace(action=\"status\")`)"), peerCount
}

func (m *Coordinator) collectRelevantPeerLeaseMap(wk string, snap roomPeersSnapshot, convID, rootConvID string, prof *hookCallerProfile, isSameTree func(sid, root string) bool, now time.Time) (map[string]hookLeaseEntry, int) {
	cur := make(map[string]hookLeaseEntry)
	peerRoots := make(map[string]bool)
	for _, sid := range snap.localSwarmIDs {
		rootID := cmp.Or(snap.swarmRoots[sid], sid)
		if !isSameTree(sid, rootID) {
			peerRoots[rootID] = true
		}
	}
	peerSolos := 0
	for _, s := range snap.solos {
		if !isSoloSelfExemptWithContext(s, convID, rootConvID, &prof.soloExempt) {
			peerSolos++
		}
	}
	peerCount := len(peerRoots) + peerSolos + len(snap.remotes)

	matchesCaller := func(p string) bool {
		if len(prof.callerScopePaths) == 0 {
			return prof.isCoordinator
		}
		for _, cp := range prof.callerScopePaths {
			if PathsOverlapDirPkg(p, cp) {
				return true
			}
		}
		return false
	}

	for _, l := range m.pathIndex.Snapshot(append([]string{wk}, snap.siblingWSKeys...)) {
		tl, ok := translateSiblingLease(l, snap.sibMaps, wk)
		if !ok {
			continue
		}
		rootID := cmp.Or(tl.RootSwarmID, cmp.Or(snap.swarmRoots[tl.SwarmID], tl.SwarmID))
		if isSameTree(tl.SwarmID, rootID) {
			continue
		}
		if !matchesCaller(tl.Path) {
			continue
		}
		scopeTag := ""
		if tl.WorkspaceKey != wk {
			scopeTag = " [isolated_worktree]"
			if mp := snap.sibMaps[tl.WorkspaceKey]; mp.addPrefix != "" {
				scopeTag = " [sub-repo]"
			} else if mp.filterPrefix != "" {
				scopeTag = " [parent-ws]"
			}
		}
		key := "hard|" + tl.SwarmID + "|" + tl.TaskName + "|" + tl.Path
		sig := string(tl.Mode) + "|" + tl.Assignee + "|" + scopeTag + "|" + strconv.FormatBool(tl.ReviewPin)
		line := fmt.Sprintf("- [lease:%s]%s %s task=%s @%s -> %s", tl.Mode, scopeTag, tl.SwarmID, tl.TaskName, tl.Assignee, tl.Path)
		cur[key] = hookLeaseEntry{sig: sig, line: line}
	}
	for _, s := range snap.solos {
		if isSoloSelfExemptWithContext(s, convID, rootConvID, &prof.soloExempt) {
			continue
		}
		for _, p := range activeSoftClaimPaths(s, now) {
			if !matchesCaller(p) {
				continue
			}
			key := "solo|" + s.SessionID + "|" + p
			cur[key] = hookLeaseEntry{sig: s.Label + "|" + p, line: "- [solo:+] " + soloOwnerTag(&s) + " -> " + p}
		}
	}
	for _, rs := range snap.remotes {
		for _, p := range rs.WritePaths {
			if !matchesCaller(p) {
				continue
			}
			key := "remw|" + rs.FullSessionID + "|" + p
			cur[key] = hookLeaseEntry{sig: "w|" + rs.Branch, line: fmt.Sprintf("- [remote:%s] %s -> %s", cmp.Or(rs.HostLabel, rs.PeerPrefix), rs.FullSessionID, p)}
		}
		for _, p := range rs.SoftPaths {
			if !matchesCaller(p) {
				continue
			}
			key := "rems|" + rs.FullSessionID + "|" + p
			cur[key] = hookLeaseEntry{sig: "s|" + rs.Branch, line: fmt.Sprintf("- [remote:%s] %s -> %s", cmp.Or(rs.HostLabel, rs.PeerPrefix), rs.FullSessionID, p)}
		}
	}
	return cur, peerCount
}

func computeLeaseDeltaLines(prev, cur map[string]hookLeaseEntry) []string {
	var added, released []string
	for k, cEnt := range cur {
		if pEnt, ok := prev[k]; !ok || pEnt.sig != cEnt.sig {
			added = append(added, cEnt.line)
		}
	}
	for k, pEnt := range prev {
		if _, ok := cur[k]; !ok {
			if rel := strings.TrimPrefix(pEnt.line, "- "); strings.HasPrefix(rel, "[lease:") {
				if idx := strings.IndexByte(rel, ']'); idx > 0 {
					rel = "[lease:released" + rel[idx:]
				}
				released = append(released, "- "+rel)
			} else if strings.HasPrefix(rel, "[solo:+]") {
				released = append(released, "- [solo:released]"+strings.TrimPrefix(rel, "[solo:+]"))
			} else {
				released = append(released, "- [released] "+rel)
			}
		}
	}
	slices.Sort(added)
	slices.Sort(released)
	all := append(added, released...)
	return appendCappedLines(all, maxWorkspaceHookLeaseLines, "- (+%d more peer lease deltas; call `nex_workspace(action=\"status\")`)")
}

func (m *Coordinator) BuildWorkspaceContextForHook(convID, rootConvID string, wsPaths []string, event string, invocationNum int) string {
	keys := NormalizeBusWSKeys(wsPaths)
	if m == nil || m.wsBus == nil || len(keys) == 0 {
		return ""
	}
	m.wsBus.hydrateRooms(keys)

	var seen activeconv.WorkspaceSeen
	synthetic := activeconv.IsSyntheticConvID(convID)
	if !synthetic {
		m.wsBus.mu.Lock()
		cachedSeen, ok := m.wsBus.loadSeenCachedLocked(convID)
		m.wsBus.mu.Unlock()
		if ok {
			seen = cachedSeen
		} else if m.pluginDataDir != "" {
			seen, _, _ = activeconv.ReadWorkspaceSeen(m.pluginDataDir, convID)
		}
	}
	if seen.Versions == nil {
		seen.Versions = make(map[string]uint64)
	}
	if seen.BusSeqs == nil {
		seen.BusSeqs = make(map[string]uint64)
	}

	explicitSessionStart := strings.EqualFold(strings.TrimSpace(event), "SessionStart") ||
		strings.EqualFold(strings.TrimSpace(event), "session-start")
	isSessionStart := explicitSessionStart || invocationNum <= 1

	prof := m.collectHookCallerProfile(convID, rootConvID, keys, synthetic)
	isSameTree := func(sid, explicitRoot string) bool {
		if _, ok := prof.callerSwarms[sid]; ok {
			return true
		}
		_, ok := prof.callerRoots[explicitRoot]
		return explicitRoot != "" && ok
	}
	callerSigParts := strings.Join(slices.Sorted(maps.Keys(prof.callerSwarms)), ",") + "|" + strings.Join(slices.Sorted(maps.Keys(prof.callerRoots)), ",") + "|" + strings.Join(prof.callerScopePaths, ",")

	now, seenDirty := m.wsBus.now(), false
	nowNano := now.UnixNano()
	var blocks []string
	advanceSeen := func(wk string, curVer, curSeq uint64) {
		if curVer > seen.Versions[wk] {
			seen.Versions[wk], seenDirty = curVer, true
		}
		if curSeq > seen.BusSeqs[wk] {
			seen.BusSeqs[wk], seenDirty = curSeq, true
		}
	}

	curTrieEpoch := m.pathIndex.Epoch()
	for _, wk := range keys {
		m.wsBus.mu.Lock()
		r := m.wsBus.rooms[wk]
		if r == nil || !m.wsBus.isRoomActiveLocked(r, now) {
			m.wsBus.mu.Unlock()
			continue
		}
		// Repo scope gating: if caller's active task / swarm explicitly targets another repo, emit 0 bytes.
		if !m.wsBus.callerTargetsRoomLocked(wk, r, prof.targetRepos) {
			m.wsBus.mu.Unlock()
			continue
		}
		sibKeys := m.wsBus.relatedRoomKeysLocked(r, wk)[1:]
		var curSibVerSum uint64
		for _, sibWK := range sibKeys {
			if sr := m.wsBus.rooms[sibWK]; sr != nil {
				curSibVerSum += sr.version + sr.busSeq
			}
		}
		leaseKey := hookLeaseKey{convID: convID, wsKey: wk}
		prevState, hadState := m.wsBus.loadHookRoomStateLocked(leaseKey)
		curState := hookRoomState{trieEpoch: curTrieEpoch, sibVerSum: curSibVerSum}
		alreadySeen := seen.Versions[wk] > 0 && r.version <= seen.Versions[wk] && r.busSeq <= seen.BusSeqs[wk] &&
			(!hadState || prevState == curState)
		if !explicitSessionStart && alreadySeen {
			m.wsBus.mu.Unlock()
			continue
		}
		if !synthetic {
			for _, rm := range append([]*workspaceRoom{r}, func() []*workspaceRoom {
				var out []*workspaceRoom
				for _, sibWK := range sibKeys {
					if sr := m.wsBus.rooms[sibWK]; sr != nil {
						out = append(out, sr)
					}
				}
				return out
			}()...) {
				if solo := rm.solos[convID]; solo != nil && solo.SessionID != "" {
					prof.callerSoloIDs[solo.SessionID] = true
				}
				if rootConvID != "" {
					if rsolo := rm.solos[rootConvID]; rsolo != nil && rsolo.SessionID != "" {
						prof.callerSoloIDs[rsolo.SessionID] = true
					}
				}
			}
		}

		curVer, curSeq, prevSeq := r.version, r.busSeq, seen.BusSeqs[wk]
		eventsSlice := r.events
		if !isSessionStart {
			eventsSlice = r.events[unreadEventsStart(r.events, prevSeq):]
		}
		_, closedNotes := LatestEffectiveWorkspaceNotes(r.events)
		filteredEvents := filterHookEventsForAudience(eventsSlice, prevSeq, !isSessionStart, &prof, closedNotes)

		type sibSeqRec struct {
			wk       string
			ver, seq uint64
		}
		var sibSeqs []sibSeqRec
		for _, sibWK := range sibKeys {
			sr := m.wsBus.rooms[sibWK]
			if sr == nil {
				continue
			}
			sibPrevSeq := seen.BusSeqs[sibWK]
			sibSeqs = append(sibSeqs, sibSeqRec{wk: sibWK, ver: sr.version, seq: sr.busSeq})
			sibSlice := sr.events
			if !isSessionStart {
				sibSlice = sr.events[unreadEventsStart(sr.events, sibPrevSeq):]
			}
			_, sibClosed := LatestEffectiveWorkspaceNotes(sr.events)
			if sibEvs := filterHookEventsForAudience(sibSlice, sibPrevSeq, !isSessionStart, &prof, sibClosed); len(sibEvs) > 0 {
				mp := m.wsBus.roomPathMappingLocked(r, sr)
				for _, sev := range sibEvs {
					if len(sev.Paths) > 0 && (mp.addPrefix != "" || mp.filterPrefix != "") {
						mapped := translateRoomPaths(sev.Paths, mp.addPrefix, mp.filterPrefix)
						if len(mapped) == 0 {
							continue
						}
						sev.Paths = mapped
					}
					filteredEvents = append(filteredEvents, sev)
				}
			}
		}
		if len(sibKeys) > 0 && len(filteredEvents) > 1 {
			slices.SortStableFunc(filteredEvents, func(a, b WorkspaceEvent) int {
				return cmp.Or(a.Timestamp.Compare(b.Timestamp), cmp.Compare(a.Seq, b.Seq))
			})
		}

		if isSessionStart {
			recentCompleted := m.wsBus.liveCompletedForRoomLocked(r, now, nil)
			busEpoch, hookCallerKey := m.wsBus.stateEpoch.Load(), callerSigParts
			if m.wsBus.countActiveSolosLocked(r, now) > 0 {
				hookCallerKey = convID + "|" + rootConvID + "|" + callerSigParts
			}
			summaryKey := wk + "\x00" + hookCallerKey
			if cached, ok := m.wsBus.lookupHookSummaryLocked(summaryKey, busEpoch, curTrieEpoch, nowNano); ok {
				snap := m.wsBus.snapshotRoomPeersLocked(r, wk, now, false)
				m.wsBus.mu.Unlock()
				m.syncRoomRepoMounts(wk)
				relMap, _ := m.collectRelevantPeerLeaseMap(wk, snap, convID, rootConvID, &prof, isSameTree, now)
				if !synthetic {
					m.wsBus.storeHookLeaseBaseline(convID, wk, relMap, curState)
				}
				advanceSeen(wk, curVer, curSeq)
				for _, ss := range sibSeqs {
					advanceSeen(ss.wk, ss.ver, ss.seq)
				}
				lines := append(slices.Clone(cached.leaseBodyLines), m.buildHookSessionStartEnrichment(wk, snap, recentCompleted, isSameTree)...)
				if blk := renderHookWorkspaceBlock(wk, curVer, curSeq, cached.peerCount, true, lines, filteredEvents); blk != "" {
					blocks = append(blocks, blk)
				}
				continue
			}
			snap := m.wsBus.snapshotRoomPeersLocked(r, wk, now, false)
			m.wsBus.mu.Unlock()
			m.syncRoomRepoMounts(wk)

			relMap, _ := m.collectRelevantPeerLeaseMap(wk, snap, convID, rootConvID, &prof, isSameTree, now)
			if !synthetic {
				m.wsBus.storeHookLeaseBaseline(convID, wk, relMap, curState)
			}
			advanceSeen(wk, curVer, curSeq)
			for _, ss := range sibSeqs {
				advanceSeen(ss.wk, ss.ver, ss.seq)
			}
			bodyLines, peerCount := m.buildHookSummaryLines(wk, snap, convID, rootConvID, &prof, isSameTree, now)
			enrichLines := m.buildHookSessionStartEnrichment(wk, snap, recentCompleted, isSameTree)
			if peerCount == 0 && len(filteredEvents) == 0 && len(enrichLines) == 0 {
				continue
			}
			m.wsBus.storeHookSummary(summaryKey, bodyLines, peerCount, busEpoch, curTrieEpoch, snap.minExpiryNano, m.pathIndex.Epoch())
			allLines := append(slices.Clone(bodyLines), enrichLines...)
			if blk := renderHookWorkspaceBlock(wk, curVer, curSeq, peerCount, true, allLines, filteredEvents); blk != "" {
				blocks = append(blocks, blk)
			}
			continue
		}

		// PreInvocation (invocationNum > 1): strict delta-only, audience/path-filtered output.
		snap := m.wsBus.snapshotRoomPeersLocked(r, wk, now, false)
		prevRel, hadBaseline := m.wsBus.loadHookLeaseBaselineLocked(leaseKey)
		m.wsBus.mu.Unlock()

		advanceSeen(wk, curVer, curSeq)
		for _, ss := range sibSeqs {
			advanceSeen(ss.wk, ss.ver, ss.seq)
		}
		curRel, peerCount := m.collectRelevantPeerLeaseMap(wk, snap, convID, rootConvID, &prof, isSameTree, now)
		var leaseDeltaLines []string
		if !synthetic {
			if hadBaseline || len(curRel) > 0 {
				leaseDeltaLines = computeLeaseDeltaLines(prevRel, curRel)
			}
			m.wsBus.storeHookLeaseBaseline(convID, wk, curRel, curState)
		}
		if len(leaseDeltaLines) == 0 && len(filteredEvents) == 0 {
			continue
		}
		if blk := renderHookWorkspaceBlock(wk, curVer, curSeq, peerCount, false, leaseDeltaLines, filteredEvents); blk != "" {
			blocks = append(blocks, blk)
		}
	}

	if !synthetic {
		seen.ConversationID, seen.UpdatedAt = convID, now
		m.wsBus.mu.Lock()
		firstWrite := m.wsBus.putSeenCachedLocked(convID, seen)
		m.wsBus.mu.Unlock()
		if seenDirty && m.pluginDataDir != "" {
			m.wsBus.scheduleSeenWrite(convID, seen, firstWrite)
		}
	}
	return strings.Join(blocks, "\n")
}

func WorkspacePathRelevanceRank(peerPath string, callerPaths []string) int {
	if len(callerPaths) == 0 || peerPath == "" {
		return 3
	}
	pp := strings.Trim(filepath.ToSlash(peerPath), "/")
	pTop, _, _ := strings.Cut(pp, "/")
	pDir := HookPathDir(pp)
	best := 3
	for _, raw := range callerPaths {
		cp := strings.Trim(filepath.ToSlash(raw), "/")
		if cp == "" {
			continue
		}
		if cp == pp {
			return 0
		}
		if cp == "." || pp == "." || strings.HasPrefix(pp, cp+"/") || strings.HasPrefix(cp, pp+"/") {
			best = min(best, 1)
			continue
		}
		cDir := HookPathDir(cp)
		if pDir == cDir || (pDir != "." && cDir != "." && (strings.HasPrefix(pDir, cDir+"/") || strings.HasPrefix(cDir, pDir+"/"))) {
			best = min(best, 1)
	} else if cTop, _, _ := strings.Cut(cp, "/"); cTop == pTop {
			best = min(best, 2)
		}
	}
	return best
}

func (m *Coordinator) buildHookSessionStartEnrichment(wk string, snap roomPeersSnapshot, recentCompleted []CompletedSwarmSummary, isSameTree func(sid, root string) bool) []string {
	var lines []string
	if snap.isMultiRepo && len(snap.subRepos) > 0 {
		parts := make([]string, 0, min(len(snap.subRepos), 6))
		limit := min(len(snap.subRepos), 6)
		for i := 0; i < limit; i++ {
			sr := snap.subRepos[i]
			parts = append(parts, fmt.Sprintf("%s(%s)", sr.Name, cmp.Or(sr.Branch, "-")))
		}
		if len(snap.subRepos) > limit {
			parts = append(parts, fmt.Sprintf("+%d", len(snap.subRepos)-limit))
		}
		lines = append(lines, fmt.Sprintf("- [multi-repo] %d git sub-repos: %s (call `nex_workspace(action=\"brief\")`)", len(snap.subRepos), strings.Join(parts, ", ")))
	}

	var allLeases []ActivePathLease
	if m.pathIndex != nil {
		for _, l := range m.pathIndex.Snapshot(append([]string{wk}, snap.siblingWSKeys...)) {
			if tl, ok := translateSiblingLease(l, snap.sibMaps, wk); ok {
				allLeases = append(allLeases, tl)
			}
		}
	}
	waitCount := 0
	seenWait := make(map[string]struct{})
	for _, l := range allLeases {
		if !l.Pending {
			continue
		}
		for _, h := range allLeases {
			if h.Pending || h.SwarmID == l.SwarmID || !canonicalPathsOverlap(l.Path, h.Path) {
				continue
			}
			key := l.SwarmID + "|" + l.TaskName + "|" + h.SwarmID + "|" + l.Path
			if _, dup := seenWait[key]; dup {
				continue
			}
			seenWait[key] = struct{}{}
			if waitCount < 4 {
				lines = append(lines, fmt.Sprintf("- [waiting] %s task=%s blocked on %s (held by %s task=%s @%s)",
					l.SwarmID, l.TaskName, l.Path, h.SwarmID, h.TaskName, h.Assignee))
			}
			waitCount++
		}
	}
	if waitCount > 4 {
		lines = append(lines, fmt.Sprintf("- (+%d more waiting blockers; call `nex_workspace(action=\"brief\")`)", waitCount-4))
	}

	if len(recentCompleted) > 0 {
		limit := min(len(recentCompleted), 3)
		for i := 0; i < limit; i++ {
			cs := recentCompleted[len(recentCompleted)-1-i]
			pkgs := "none"
			if len(cs.Packages) > 0 {
				pkgs = strings.Join(cs.Packages[:min(len(cs.Packages), 4)], ", ")
			}
			lines = append(lines, fmt.Sprintf("- [recent-done] %s %q [%s] pkgs=[%s] contracts=%d (call `nex_workspace(action=\"brief\")`)",
				cs.SwarmID, truncateText(cs.Title, 44), cs.FinalStatus, pkgs, len(cs.Contracts)))
		}
	}

	var rawContracts []BriefContractEntry
	if m.views != nil {
		for _, sid := range snap.localSwarmIDs {
			rootID := cmp.Or(snap.swarmRoots[sid], sid)
			if isSameTree != nil && isSameTree(sid, rootID) {
				continue
			}
			for _, e := range m.views.Blackboard(sid, []string{
				collaboration.BlackboardKindContract,
				collaboration.BlackboardKindHazard,
				collaboration.BlackboardKindInterfaceReservation,
			}) {
				rawContracts = append(rawContracts, BriefContractEntry{
					ID:           e.ID,
					Kind:         e.Kind,
					Domain:       e.Domain,
					Title:        truncateText(e.Title, 90),
					Status:       e.Status,
					SupersedesID: e.SupersedesID,
					Author:       e.Author,
					SwarmID:      cmp.Or(e.SwarmID, sid),
					UpdatedAt:    e.CreatedAt,
				})
			}
		}
	}
	for _, cs := range recentCompleted {
		rawContracts = append(rawContracts, cs.Contracts...)
	}
	collapsed := collapseBriefContracts(rawContracts)
	if len(collapsed) > 0 {
		limit := min(len(collapsed), 4)
		for i := 0; i < limit; i++ {
			c := collapsed[i]
			lines = append(lines, fmt.Sprintf("- [contract:%s] %s (%s): %s", c.Kind, cmp.Or(c.SwarmID, c.Author), c.ID, c.Title))
		}
		if len(collapsed) > limit {
			lines = append(lines, fmt.Sprintf("- (+%d more active contracts/hazards; call `nex_workspace(action=\"brief\")`)", len(collapsed)-limit))
		}
	}
	return lines
}
