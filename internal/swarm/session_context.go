package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nexum/v3/nex"
)

// BuildSessionStartContext returns a concise briefing injected by cmd/nectere-hook SessionStart,
// iterating all active memberships in ascending (Depth, SwarmID) order.
func (m *Manager) BuildSessionStartContext(convID string) string {
	mems := m.MembershipsForConversation(convID)
	if len(mems) == 0 {
		return ""
	}
	var blocks []string
	for _, cm := range mems {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
			if mem := ls.aggregate.Member(cm.MemberName); mem != nil && mem.State != MemberStateKilled {
				blocks = append(blocks, fmt.Sprintf("<nectere_member swarm_id=%q name=%q role=%q goal=%q public_id=%q>\nYou are enrolled in an active Nectere Nexum Swarm. Use `nectere` MCP tools (`nex_board_read`, `nex_work_report`, `nex_witness_review`, `nex_accord_vote`, `nex_wait`). Call `nex_wait` when pausing for teammates.\n</nectere_member>",
					ls.aggregate.SwarmID(), mem.Name, mem.Role, truncateText(ls.aggregate.GoalPurpose(), 160), shortStr(mem.PublicID, 16)))
			}
		}
		ls.mu.RUnlock()
	}
	return strings.Join(blocks, "\n")
}

// BuildSessionStartContextWithWorkspace returns the standard swarm membership
// SessionStart context plus any active Peer Workspace Bus briefing for wsPaths.
func (m *Manager) BuildSessionStartContextWithWorkspace(convID, rootConvID string, wsPaths []string) string {
	var parts []string
	if s := m.BuildSessionStartContext(convID); s != "" {
		parts = append(parts, s)
	}
	if ws := m.BuildWorkspaceContextForHook(convID, rootConvID, wsPaths, "session-start", 0); ws != "" {
		parts = append(parts, ws)
	}
	return strings.Join(parts, "\n")
}

// BuildPreInvocationDelta returns recipient-routed unread board/Nexum deltas for PreInvocation hook injection
// across all active memberships in ascending Depth order (parent urgent/abort/mention deltas FIRST),
// capped at at most 8 swarms per turn prioritizing pending reviews/ballots -> unread mentions -> passive subscribed deltas,
// advancing LastSeenPromptSeq ONLY on emitted swarms and embedding explicit swarm_id in MCP snippets.
func (m *Manager) BuildPreInvocationDelta(convID string) string {
	mems := m.MembershipsForConversation(convID)
	if len(mems) == 0 {
		return ""
	}
	preNow := m.nowForLineage().UTC()
	m.touchMemberActivityAtomic("", "", convID, preNow)
	for _, cm := range mems {
		m.touchMemberActivityAtomic(cm.SwarmID, cm.MemberName, convID, preNow)
	}
	const maxDeltaSwarms = 8
	const maxDeltaEntries = 8

	type swarmDeltaBlock struct {
		ls         *liveSwarm
		memberName string
		expected   lifecycle.EnrollmentObservation
		depth      int
		swarmID    string
		newSeenSeq uint64
		block      string
	}
	var reviewBallotBlocks []swarmDeltaBlock
	var mentionBlocks []swarmDeltaBlock
	var passiveBlocks []swarmDeltaBlock
	anyCursorAdvanced := false

	for _, cm := range mems {
		// Once we already collected 8 tier-1 review/ballot blocks in ascending depth order,
		// stop scanning so a 200-swarm lazy verifier never locks 200 swarms or injects 1,600 lines.
		if len(reviewBallotBlocks) >= maxDeltaSwarms {
			break
		}
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.Lock()
		if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
			ls.mu.Unlock()
			continue
		}
		mem := ls.aggregate.Member(cm.MemberName)
		if mem == nil {
			for _, cand := range ls.aggregate.Members() {
				if cand != nil && cand.ConversationID == convID {
					mem = cand
					break
				}
			}
		}
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.Unlock()
			continue
		}

		sid := ls.aggregate.SwarmID()
		memberName := mem.Name
		var lines []string
		hasReviewOrBallot := false
		hasMention := false
		var candidateSeenSeq uint64

		if mem.RelevantBoardSeq > mem.LastSeenPromptSeq {
			entries, rErr := ls.readBoardLocked()
			if rErr == nil {
				var relevant []BoardEntry
				var highPri []BoardEntry
				var lowPri []BoardEntry
				for i := len(entries) - 1; i >= 0; i-- {
					e := entries[i]
					if e.Seq <= mem.LastSeenPromptSeq {
						break
					}
					if !ls.isEntryRelevantLocked(mem, e) {
						continue
					}
					relevant = append(relevant, e)
					isDirectMention := !isSilentEntry(e) && (slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all"))
					if isDirectMention {
						hasMention = true
					}
					eIntent := entryIntent(e)
					isHighSignal := isDirectMention ||
						eIntent == BoardIntentRequestReply ||
						eIntent == BoardIntentCritique ||
						eIntent == BoardIntentContract ||
						(e.Kind == BoardKindChat && e.Action == "post") ||
						e.Action == "work_reported" ||
						e.Action == "witness_reviewed" ||
						e.Action == "witness_thread" ||
						e.Action == "witness_challenged" ||
						e.Action == "accord_opened" ||
						e.Action == "accord_resolved" ||
						e.Action == "child_swarm_pruned" ||
						e.Action == "package_build_recovered" ||
						e.Action == "workspace_peer_message"
					if isHighSignal {
						highPri = append(highPri, e)
					} else {
						lowPri = append(lowPri, e)
					}
				}
				selected := make([]BoardEntry, 0, maxDeltaEntries)
				selectedSeqs := make(map[uint64]bool, maxDeltaEntries)
				for i := 0; i < len(highPri) && len(selected) < maxDeltaEntries; i++ {
					selected = append(selected, highPri[i])
					selectedSeqs[highPri[i].Seq] = true
				}
				for i := 0; i < len(lowPri) && len(selected) < maxDeltaEntries; i++ {
					selected = append(selected, lowPri[i])
					selectedSeqs[lowPri[i].Seq] = true
				}
				sort.Slice(selected, func(i, j int) bool { return selected[i].Seq < selected[j].Seq })

				pol := m.ContextCompactPolicy()
				elasticMode := EffectiveContextElasticMode(pol)
				cursorAdvanceAllowed := true
				if elasticMode != contextelastic.ModeOff {
					el := m.ContextElastic()
					effArm := EffectiveContextElasticArm(pol, sid, mem.Name)
					oldestFirst := make([]BoardEntry, len(relevant))
					for i := range relevant {
						oldestFirst[i] = relevant[len(relevant)-1-i]
					}
					if admitOut, admitErr := el.AdmitBoardDelta(context.Background(), time.Now().UTC(), sid, mem.Name, convID, effArm, oldestFirst, mem.LastSeenPromptSeq, maxDeltaEntries); admitErr == nil {
						cursorAdvanceAllowed = admitOut.CursorAdvanceAllowed
						if admitOut.Enabled {
							selected = admitOut.KeptEntries
							selectedSeqs = make(map[uint64]bool, len(selected))
							for _, se := range selected {
								selectedSeqs[se.Seq] = true
							}
						}
					}
				}

				for _, e := range selected {
					chTag := ""
					if ch := entryChannel(e); ch != "" {
						chTag = " [#" + ch + "]"
					}
					silentTag := ""
					if isSilentEntry(e) {
						silentTag = " (silent)"
					}
					line := fmt.Sprintf("- #%d [%s/%s]%s%s @%s: %s", e.Seq, e.Kind, e.Action, chTag, silentTag, e.Author, truncateText(e.Text, 160))
					if e.Digest != "" {
						line += fmt.Sprintf(" [sha256:%s]", e.Digest)
					}
					lines = append(lines, line)
				}
				var earliestOmittedOblig uint64
				if omitted := len(relevant) - len(selected); omitted > 0 {
					var oldestOmitted uint64
					for _, e := range relevant {
						if selectedSeqs[e.Seq] {
							continue
						}
						if oldestOmitted == 0 || e.Seq < oldestOmitted {
							oldestOmitted = e.Seq
						}
						isDirectMention := !isSilentEntry(e) && (slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all"))
						ei := entryIntent(e)
						isOblig := isDirectMention || ei == BoardIntentCritique || ei == BoardIntentContract || ei == BoardIntentRequestReply ||
							e.Action == "witness_reviewed" || e.Action == "witness_thread" || e.Action == "witness_challenged" ||
							e.Action == "accord_opened" || e.Action == "accord_resolved" || e.Action == "dissent" || e.Action == "correction"
						if isOblig && (earliestOmittedOblig == 0 || e.Seq < earliestOmittedOblig) {
							earliestOmittedOblig = e.Seq
						}
					}
					sinceCursor := uint64(0)
					if oldestOmitted > 0 {
						sinceCursor = oldestOmitted - 1
					}
					lines = append(lines, fmt.Sprintf("- (+%d relevant omitted; call `nex_board_read(swarm_id=%q, since_seq=%d)`)", omitted, sid, sinceCursor))
				}
				// When Context Elasticity is mutating, respect both admitOut.CursorAdvanceAllowed
				// and omitted mandatory obligations. In ModeShadow, EvaluateAdmission always returns
				// CursorAdvanceAllowed=false (preview-only) while legacy maxDeltaEntries delivers
				// the delta, so only clamp the live cursor when a mandatory obligation was omitted.
				if elasticMode != contextelastic.ModeOff && (earliestOmittedOblig > 0 || (elasticMode.CanMutate() && !cursorAdvanceAllowed)) {
					if earliestOmittedOblig > 0 && earliestOmittedOblig-1 > mem.LastSeenPromptSeq {
						candidateSeenSeq = earliestOmittedOblig - 1
					} else {
						candidateSeenSeq = mem.LastSeenPromptSeq
					}
				} else {
					candidateSeenSeq = ls.aggregate.BoardSeq()
				}
			} else {
				candidateSeenSeq = ls.aggregate.BoardSeq()
			}
		}

		// Highlight pending witness reviews (including partially-reviewed TaskStatusReviewed, excluding fast-rejected!)
		// with digest, criteria, split calibration, & explicit swarm_id.
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil {
				continue
			}
			if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
				alreadyReviewed := slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name })
				if !alreadyReviewed {
					hasReviewOrBallot = true
					dig, slot, _ := primaryTaskArtifact(t)
					var sz uint64
					if ref, ok := t.Artifacts[slot]; ok {
						sz = ref.Size
					}
					cal := ls.formatSplitCalibrationForWitnessLocked(t, mem.Name)
					n6Suffix := buildLocalWitnessReviewSuffixLocked(ls, t)
					lines = append(lines, fmt.Sprintf("- [ACTION NEEDED] Task %q (assignee=@%s, sha256=%s, %d bytes) awaits your WitnessReview. Criteria: %s -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.%s%s",
						t.Name, t.Assignee, dig, sz, formatWakeAcceptanceCriteria(ls, t.Name, t.AcceptanceCriteria, maxWakeTaskTextLen), sid, t.Name, sid, t.Name, cal, n6Suffix))
				}
			}
		}
		for _, gid := range ls.aggregate.Accords().Order() {
			ac := ls.aggregate.Accords().Record(gid)
			if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
				alreadyVoted := slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name })
				if !alreadyVoted {
					hasReviewOrBallot = true
					var optIDs []string
					for _, o := range ac.Options {
						optIDs = append(optIDs, o.ID)
					}
					lines = append(lines, fmt.Sprintf("- [BALLOT NEEDED] Accord %q (%s, options=[%s]) awaits your vote -> call `nex_accord_vote(swarm_id=%q, gate_id=%q, option_id=\"<id>\", rationale=\"...\")`.",
						ac.GateID, ac.Privacy, strings.Join(optIDs, ", "), sid, ac.GateID))
				}
			}
		}
		bridge := m.fariSessionBridge()
		if currentFari, ok := ls.fariParticipantLocked(bridge, mem); ok && currentFari.SessionID == "" {
			if unreadFari := ls.fariUnreadThreadsLocked(mem, RemoteFariSession{}, bridge); len(unreadFari) > 0 {
				hasMention = true
				for _, ut := range unreadFari {
					callArgs := fmt.Sprintf("swarm_id=%q, action=\"read\", peer=%q", sid, ut.Peer)
					if ut.TaskName != "" {
						callArgs += fmt.Sprintf(", task_name=%q", ut.TaskName)
					}
					if ut.Decision != "" {
						callArgs += fmt.Sprintf(", decision=%q", ut.Decision)
					}
					lines = append(lines, fmt.Sprintf("- [UNREAD FARI] @%s (%d unread, count=%d, acked=%d) -> call `nex_fari(%s, unread_only=true)`.",
						ut.Peer, ut.UnreadCount, ut.Count, ut.Acked, callArgs))
				}
			}
		}
		headSeq := ls.aggregate.BoardSeq()
		depth := ls.depth
		if len(lines) == 0 && ls.aggregate.AdvancePromptCursor(lifecycle.ObserveEnrollment(mem), candidateSeenSeq) {
			m.markDirtyCursorLocked(ls, memberName)
			anyCursorAdvanced = true
		}
		ls.mu.Unlock()

		if len(lines) == 0 {
			continue
		}
		blk := swarmDeltaBlock{
			ls:         ls,
			memberName: memberName,
			expected:   lifecycle.ObserveEnrollment(mem),
			depth:      depth,
			swarmID:    sid,
			newSeenSeq: candidateSeenSeq,
			block:      fmt.Sprintf("<nectere_board_delta swarm_id=%q head_seq=%d>\n%s\n</nectere_board_delta>", sid, headSeq, strings.Join(lines, "\n")),
		}
		switch {
		case hasReviewOrBallot:
			reviewBallotBlocks = append(reviewBallotBlocks, blk)
		case hasMention:
			mentionBlocks = append(mentionBlocks, blk)
		default:
			passiveBlocks = append(passiveBlocks, blk)
		}
	}

	if len(reviewBallotBlocks) == 0 && len(mentionBlocks) == 0 && len(passiveBlocks) == 0 {
		if anyCursorAdvanced {
			m.scheduleActiveConvsSync()
		}
		return ""
	}
	chosen := make([]swarmDeltaBlock, 0, maxDeltaSwarms)
	for i := 0; i < len(reviewBallotBlocks) && len(chosen) < maxDeltaSwarms; i++ {
		chosen = append(chosen, reviewBallotBlocks[i])
	}
	for i := 0; i < len(mentionBlocks) && len(chosen) < maxDeltaSwarms; i++ {
		chosen = append(chosen, mentionBlocks[i])
	}
	for i := 0; i < len(passiveBlocks) && len(chosen) < maxDeltaSwarms; i++ {
		chosen = append(chosen, passiveBlocks[i])
	}
	// Preserve ascending (Depth, SwarmID) order so parent urgent/abort deltas appear FIRST.
	sort.Slice(chosen, func(i, j int) bool {
		if chosen[i].depth != chosen[j].depth {
			return chosen[i].depth < chosen[j].depth
		}
		return chosen[i].swarmID < chosen[j].swarmID
	})
	// Advance LastSeenPromptSeq ONLY on the <=8 actually emitted swarms so unemitted passive
	// swarms retain their unread cursors for subsequent turns.
	for _, c := range chosen {
		if c.newSeenSeq == 0 || c.ls == nil {
			continue
		}
		c.ls.mu.Lock()
		if c.ls.aggregate.AdvancePromptCursor(c.expected, c.newSeenSeq) {
			m.markDirtyCursorLocked(c.ls, c.memberName)
			anyCursorAdvanced = true
		}
		c.ls.mu.Unlock()
	}
	if anyCursorAdvanced {
		m.scheduleActiveConvsSync()
	}

	out := make([]string, len(chosen))
	for i, c := range chosen {
		out[i] = c.block
	}
	return strings.Join(out, "\n")
}

// BuildPreInvocationDeltaWithWorkspace returns the standard swarm PreInvocation
// delta plus any coordinator context-bloat advisory and version-gated Peer Workspace Bus delta for wsPaths.
func (m *Manager) BuildPreInvocationDeltaWithWorkspace(convID, rootConvID string, wsPaths []string, invocationNum int) string {
	var parts []string
	if s := m.BuildPreInvocationDelta(convID); s != "" {
		parts = append(parts, s)
	}
	if adv := m.buildCoordinatorContextAdvisory(convID); adv != "" {
		parts = append(parts, adv)
	}
	if ws := m.BuildWorkspaceContextForHook(convID, rootConvID, wsPaths, "pre-invocation", invocationNum); ws != "" {
		parts = append(parts, ws)
	}
	return strings.Join(parts, "\n")
}

const (
	// EnvCompactCoordNudgeCtxTokens configures the coordinator context-bloat advisory threshold (0 disables).
	EnvCompactCoordNudgeCtxTokens     = "NECTERE_COMPACT_COORD_NUDGE_CTX_TOKENS"
	DefaultCompactCoordNudgeCtxTokens = int64(150_000)
	coordNudgeTier2CtxTokens          = int64(300_000)
	coordNudgeTier3CtxTokens          = int64(500_000)
	coordNudgeResetCtxTokens          = int64(100_000)
	coordNudgeCooldown                = 15 * time.Minute
	coordNudgeUsageRefreshStale       = 2 * time.Minute
)

type coordNudgeEntry struct {
	lastTier        int
	lastNotifiedAt  time.Time
	lastRefreshAt   time.Time
	refreshInFlight bool
}

type coordContextNudgeState struct {
	mu     sync.Mutex
	byConv map[string]*coordNudgeEntry
}

var (
	coordNudgeStatesMu sync.Mutex
	coordNudgeStates   = make(map[weak.Pointer[Manager]]*coordContextNudgeState)
)

func cleanupCoordNudgeState(wp weak.Pointer[Manager]) {
	coordNudgeStatesMu.Lock()
	delete(coordNudgeStates, wp)
	coordNudgeStatesMu.Unlock()
}

func (m *Manager) getOrCreateCoordNudgeState() *coordContextNudgeState {
	defer runtime.KeepAlive(m)
	wp := weak.Make(m)
	coordNudgeStatesMu.Lock()
	st := coordNudgeStates[wp]
	existed := st != nil
	if !existed {
		st = &coordContextNudgeState{byConv: make(map[string]*coordNudgeEntry)}
		coordNudgeStates[wp] = st
	}
	coordNudgeStatesMu.Unlock()
	if !existed {
		runtime.AddCleanup(m, cleanupCoordNudgeState, wp)
	}
	return st
}

func compactCoordNudgeCtxThreshold() int64 {
	raw := strings.TrimSpace(os.Getenv(EnvCompactCoordNudgeCtxTokens))
	if raw == "" {
		return DefaultCompactCoordNudgeCtxTokens
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return DefaultCompactCoordNudgeCtxTokens
	}
	if v <= 0 {
		return 0
	}
	return v
}

func coordNudgeResetThreshold(threshold int64) int64 {
	if threshold >= DefaultCompactCoordNudgeCtxTokens {
		return coordNudgeResetCtxTokens
	}
	resetBelow := (threshold * 2) / 3
	if resetBelow < 1 {
		return 1
	}
	return resetBelow
}

func coordNudgeTier(ctxTok, threshold int64) int {
	if threshold <= 0 || ctxTok < threshold {
		return 0
	}
	t2 := max(coordNudgeTier2CtxTokens, threshold*2)
	t3 := max(coordNudgeTier3CtxTokens, (threshold*10)/3)
	switch {
	case ctxTok >= t3:
		return 3
	case ctxTok >= t2:
		return 2
	default:
		return 1
	}
}

func (m *Manager) isActiveCoordinatorConv(convID string) bool {
	mems := m.MembershipsForConversation(convID)
	if len(mems) == 0 {
		return false
	}
	for _, cm := range mems {
		if cm.Role != RoleCoordinator {
			continue
		}
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		ok := ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive
		if ok {
			mem := ls.aggregate.Member(cm.MemberName)
			if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleCoordinator {
				ok = false
			}
		}
		ls.mu.RUnlock()
		if ok {
			return true
		}
	}
	return false
}

func (m *Manager) isCoordUsageStale(convID string) bool {
	if m == nil || m.usageTracker == nil || convID == "" {
		return false
	}
	ut := m.usageTracker
	utNow := ut.now().UTC()
	ut.mu.Lock()
	entry, hasEntry := ut.cache["conv:"+convID]
	ut.mu.Unlock()
	if !hasEntry || entry.lastAccess.IsZero() {
		return true
	}
	return utNow.Sub(entry.lastAccess) > coordNudgeUsageRefreshStale
}

func (m *Manager) scheduleCoordUsageRefresh(nudgeState *coordContextNudgeState, convID string) {
	if m == nil || nudgeState == nil || convID == "" {
		return
	}
	provider, ok := m.ls.(lsclient.TokenUsageProvider)
	if !ok {
		nudgeState.mu.Lock()
		if cur := nudgeState.byConv[convID]; cur != nil {
			cur.refreshInFlight = false
		}
		nudgeState.mu.Unlock()
		return
	}
	started := m.launchAsync(func() {
		defer func() {
			nudgeState.mu.Lock()
			if cur := nudgeState.byConv[convID]; cur != nil {
				cur.refreshInFlight = false
			}
			nudgeState.mu.Unlock()
		}()
		rCtx, cancel := context.WithTimeout(context.Background(), UsagePerConvTimeout)
		u, uErr := provider.GetCascadeTokenUsage(rCtx, convID)
		cancel()
		if uErr == nil && u != nil && m.usageTracker != nil {
			m.usageTracker.ApplyMonotonicUsage(convID, *u)
		}
	})
	if !started {
		nudgeState.mu.Lock()
		if cur := nudgeState.byConv[convID]; cur != nil {
			cur.refreshInFlight = false
		}
		nudgeState.mu.Unlock()
	}
}

func (m *Manager) buildCoordinatorContextAdvisory(convID string) string {
	cid := strings.TrimSpace(convID)
	if m == nil || cid == "" || m.usageTracker == nil {
		return ""
	}
	threshold := compactCoordNudgeCtxThreshold()
	if threshold <= 0 || !m.isActiveCoordinatorConv(cid) {
		return ""
	}
	now := m.nowForLineage().UTC()
	ctxTok := m.usageTracker.HighWater(cid).LastCallContextTokens
	stale := m.isCoordUsageStale(cid)
	nudgeState := m.getOrCreateCoordNudgeState()

	shouldRefresh := false
	emitAdvisory := false
	nudgeState.mu.Lock()
	st := nudgeState.byConv[cid]
	if st == nil {
		st = &coordNudgeEntry{}
		nudgeState.byConv[cid] = st
	}
	if stale && !st.refreshInFlight && (st.lastRefreshAt.IsZero() || now.Sub(st.lastRefreshAt) > coordNudgeUsageRefreshStale) {
		if _, ok := m.ls.(lsclient.TokenUsageProvider); ok && !m.closing.Load() {
			st.refreshInFlight = true
			st.lastRefreshAt = now
			shouldRefresh = true
		}
	}
	if ctxTok < coordNudgeResetThreshold(threshold) {
		st.lastTier = 0
		st.lastNotifiedAt = time.Time{}
	} else if ctxTok >= threshold {
		tier := coordNudgeTier(ctxTok, threshold)
		crossedTier := tier > st.lastTier
		cooldownElapsed := !st.lastNotifiedAt.IsZero() && now.Sub(st.lastNotifiedAt) >= coordNudgeCooldown
		if crossedTier || cooldownElapsed {
			if tier > st.lastTier {
				st.lastTier = tier
			}
			st.lastNotifiedAt = now
			emitAdvisory = true
		}
	}
	nudgeState.mu.Unlock()

	if shouldRefresh {
		m.scheduleCoordUsageRefresh(nudgeState, cid)
	}
	if !emitAdvisory {
		return ""
	}
	return fmt.Sprintf("<nectere_context_advisory ctx_tokens=%d threshold=%d>Coordinator context is high (%dk tokens); delegate sub-tasks cleanly or compact/rotate at the next boundary.</nectere_context_advisory>",
		ctxTok, threshold, ctxTok/1000)
}

// CheckStopGuard implements the swarm_park_guard equivalent for Nexum Swarms across
// all active memberships in ascending (Depth, SwarmID) order:
// prevents a member from exiting silently while holding an unreturned non-delegated
// TaskLease, pending WitnessReview/Accord ballot, active workers, OR when a new unread
// targeted event arrived after MarkWait set WaitingExplicit=true.
// Exempts delegated parent tasks (TaskStatusActive with an active child swarm in
// DelegatedChildSwarmID/ChildSwarmIDs) while requiring WaitingExplicit across active child swarms.
func (m *Manager) CheckStopGuard(convID string) (bool, string) {
	mems := m.MembershipsForConversation(convID)
	if len(mems) == 0 {
		m.stopGuardMu.Lock()
		delete(m.stopGuard, strings.TrimSpace(convID))
		m.stopGuardMu.Unlock()
		return false, ""
	}

	cid := strings.TrimSpace(convID)
	curSeq := m.mcpSuccessCount(cid)
	m.stopGuardMu.Lock()
	var prevSG stopGuardState
	hasPrevSG := false
	if sg := m.stopGuard[cid]; sg != nil {
		prevSG = *sg
		hasPrevSG = true
	}
	m.stopGuardMu.Unlock()

	hasActiveChildCoord := false
	for _, cm := range mems {
		if cm.Depth > 0 && cm.Role == RoleCoordinator {
			hasActiveChildCoord = true
			break
		}
	}

	var blockReason, blockSwarmID, blockMemberName, blockTaskName string
	var blockEnrollment lifecycle.EnrollmentObservation
	for _, cm := range mems {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		m.refreshChildEligibilitySnapshot(ls)
		ls.mu.Lock()
		if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
			ls.mu.Unlock()
			continue
		}
		mem := ls.aggregate.Member(cm.MemberName)
		if mem == nil {
			for _, cand := range ls.aggregate.Members() {
				if cand != nil && cand.ConversationID == convID {
					mem = cand
					break
				}
			}
		}
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.Unlock()
			continue
		}
		if mem.State == MemberStateMCPDetached {
			stillDetached := (hasPrevSG && prevSG.strikes >= 3 && prevSG.lastMCPSeq == curSeq) || (!hasPrevSG && curSeq == 0)
			if stillDetached {
				ls.mu.Unlock()
				continue
			}
			guard := ls.memberCursorGuardLocked(mem, "", mem.Role == RoleVerifier)
			updated, rErr := ls.aggregate.ResumeMemberForWorkGuarded(lifecycle.ObserveEnrollment(mem), false, m.nowForLineage().UTC(), guard)
			if rErr != nil {
				ls.mu.Unlock()
				continue
			}
			mem = updated
			for _, ev := range ls.aggregate.Attention() {
				if ev.Pending && ev.Kind == "mcp_detached" && ev.MemberName == mem.Name {
					_, _ = ls.aggregate.ResolveAttention(ev, " [auto-resolved: member MCP activity resumed]")
				}
			}
			m.markDirtyLocked(ls)
		}

		// Post-wait race guard: even when WaitingExplicit==true, if BoardSeq > LastReadSeq AND
		// a new unread mention, review, finalization, or Accord ballot targets mem, clear
		// WaitingExplicit and return continue so the turn handles it immediately!
		if mem.WaitingExplicit {
			if ls.aggregate.BoardSeq() > mem.LastReadSeq {
				if reason := ls.checkPostWaitEventTargetingLocked(mem); reason != "" {
					guard := ls.memberCursorGuardLocked(mem, "", mem.Role == RoleVerifier)
					updated, rErr := ls.aggregate.ResumeMemberForWorkGuarded(lifecycle.ObserveEnrollment(mem), true, time.Now().UTC(), guard)
					if rErr != nil {
						ls.mu.Unlock()
						continue
					}
					mem = updated
					m.markDirtyLocked(ls)
					blockReason = reason
					blockSwarmID = ls.aggregate.SwarmID()
					blockMemberName = mem.Name
					blockEnrollment = lifecycle.ObserveEnrollment(mem)
					ls.mu.Unlock()
					break
				}
			}
			ls.mu.Unlock()
			continue
		}

		// 1. Worker holding an active (unreported, non-delegated) TaskLease, or witness with unreviewed Reported/Reviewed task.
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil {
				continue
			}
			if t.Status == TaskStatusActive && t.Assignee == mem.Name {
				if ls.hasActiveChildSwarmLocked(t) || !ls.memberCursorGuardLocked(mem, t.Name, false).Allowed {
					continue
				}
				blockReason = fmt.Sprintf("You still hold active Nexum TaskLease %q (gen %d). Submit your deliverable with `nex_work_report` (or call `nex_wait(allow_park_with_active_lease=true, blocked_on_pkg=..., blocked_on_task=..., blocked_on_member=..., max_wait_sec=180)` if blocked on a teammate or broken package).", t.Name, t.Generation)
				blockSwarmID = ls.aggregate.SwarmID()
				blockMemberName = mem.Name
				blockEnrollment = lifecycle.ObserveEnrollment(mem)
				blockTaskName = t.Name
				break
			}
			if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
				if !ls.memberCursorGuardLocked(mem, t.Name, true).Allowed {
					continue
				}
				if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
					blockReason = fmt.Sprintf("Task %q is awaiting your independent WitnessReview. Call `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")` before stopping.", t.Name, ls.aggregate.SwarmID(), t.Name)
					blockSwarmID = ls.aggregate.SwarmID()
					blockMemberName = mem.Name
					blockEnrollment = lifecycle.ObserveEnrollment(mem)
					blockTaskName = t.Name
					break
				}
			}
		}
		if blockReason != "" {
			ls.mu.Unlock()
			break
		}

		// 2. Voter with an uncast ballot on an open Accord (only once voting is open — bb-22a).
		for _, gid := range ls.aggregate.Accords().Order() {
			ac := ls.aggregate.Accords().Record(gid)
			if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
				if checkProposalWindowBeforeVoteLocked(ls.aggregate.SwarmID(), ac) != nil {
					continue
				}
				if !slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) {
					blockReason = fmt.Sprintf("Open Accord %q (%s) is awaiting your ballot. Cast it with `nex_accord_vote(swarm_id=%q, gate_id=%q, option_id=\"<id>\", rationale=\"...\")` before stopping.", ac.GateID, ac.Privacy, ls.aggregate.SwarmID(), ac.GateID)
					blockSwarmID = ls.aggregate.SwarmID()
					blockMemberName = mem.Name
					blockEnrollment = lifecycle.ObserveEnrollment(mem)
					break
				}
			}
		}
		if blockReason != "" {
			ls.mu.Unlock()
			break
		}

		// 3. Coordinator ending turn with unreported/unresolved active workers or open Accords without calling nex_wait.
		if mem.Name == RoleCoordinator {
			var working []string
			for _, other := range ls.aggregate.Members() {
				if other.Name != RoleCoordinator && other.State == MemberStateWorking {
					working = append(working, "@"+other.Name)
				}
			}
			if len(working) > 0 && ls.aggregate.BoardSeq() > mem.LastReadSeq {
				const maxStopGuardWorkingNames = 10
				workingList := strings.Join(working, ", ")
				if len(working) > maxStopGuardWorkingNames {
					workingList = fmt.Sprintf("%s (+%d more)", strings.Join(working[:maxStopGuardWorkingNames], ", "), len(working)-maxStopGuardWorkingNames)
				}
				blockReason = fmt.Sprintf("Unread Nexum board updates exist through #%d while workers (%s) are active. Call `nex_board_read` or `nex_wait`.", ls.aggregate.BoardSeq(), workingList)
				blockSwarmID = ls.aggregate.SwarmID()
				blockMemberName = mem.Name
				blockEnrollment = lifecycle.ObserveEnrollment(mem)
				ls.mu.Unlock()
				break
			}
			if ls.hasOpenAccordsLocked() {
				blockReason = "Open Accord(s) are still awaiting voter ballots or resolution. Call `nex_wait` to park cleanly until the Accord resolves (or close/resolve it if ready)."
				blockSwarmID = ls.aggregate.SwarmID()
				blockMemberName = mem.Name
				blockEnrollment = lifecycle.ObserveEnrollment(mem)
				ls.mu.Unlock()
				break
			}
			// Dual-enrolled parent worker coordinating an active child swarm MUST explicitly park on child swarm via nex_wait.
			if hasActiveChildCoord && cm.Depth > 0 && !mem.WaitingExplicit {
				blockReason = fmt.Sprintf("You are coordinating active child swarm %s without parking. Call `nex_wait(swarm_id=\"all\")` before stopping.", ls.aggregate.SwarmID())
				blockSwarmID = ls.aggregate.SwarmID()
				blockMemberName = mem.Name
				blockEnrollment = lifecycle.ObserveEnrollment(mem)
				ls.mu.Unlock()
				break
			}
		}
		ls.mu.Unlock()
	}

	if blockReason == "" {
		m.stopGuardMu.Lock()
		if sg := m.stopGuard[cid]; sg != nil && (sg.strikes < 3 || sg.lastMCPSeq != curSeq) {
			delete(m.stopGuard, cid)
		}
		m.stopGuardMu.Unlock()
		return false, ""
	}

	m.stopGuardMu.Lock()
	if m.stopGuard == nil {
		m.stopGuard = make(map[string]*stopGuardState)
	}
	sg := m.stopGuard[cid]
	if sg == nil || sg.lastMCPSeq != curSeq {
		m.stopGuard[cid] = &stopGuardState{strikes: 1, lastMCPSeq: curSeq}
		m.stopGuardMu.Unlock()
		return true, blockReason
	}
	sg.strikes++
	strike := sg.strikes
	m.stopGuardMu.Unlock()

	if strike == 2 {
		taskArg := nonEmpty(blockTaskName, "<task_name>")
		cliFallback := fmt.Sprintf(
			"\n\n[MCP Circuit Breaker Strike 2/3] If Nectere MCP calls fail in your environment, run the signed CLI fallback (uses `NECTERE_EXEC_TOKEN` from your kickoff environment):\n"+
				"- Report work: `NECTERE_EXEC_TOKEN=\"$NECTERE_EXEC_TOKEN\" dag-ctl swarm work-report --swarm %q --task %q --summary \"...\" --file <report.md>`\n"+
				"- Or park cleanly: `NECTERE_EXEC_TOKEN=\"$NECTERE_EXEC_TOKEN\" dag-ctl swarm wait --swarm %q`",
			blockSwarmID, taskArg, blockSwarmID,
		)
		return true, blockReason + cliFallback
	}

	// Strike 3+: fail-open allow, mark member mcp_detached, emit high-priority AttentionEvent,
	// and wake @coordinator immediately.
	if blockSwarmID != "" {
		if ls, err := m.getLiveShallow(blockSwarmID); err == nil && m.lockHydrated(ls) == nil {
			now := m.nowForLineage().UTC()
			var escEv *EscalationEvent
			var coordWake *wakeRequest
			if mem := ls.aggregate.Member(blockMemberName); mem != nil && mem.State != MemberStateKilled && blockEnrollment.Matches(mem) {
				if mem.State != MemberStateMCPDetached {
					if updated, err := ls.aggregate.MarkMemberMCPDetached(blockEnrollment, now); err == nil {
						mem = updated
					}
					evID := fmt.Sprintf("mcp-detached-%s-%d", mem.Name, ls.aggregate.BoardSeq()+1)
					summary := fmt.Sprintf("Member @%s marked mcp_detached after %d consecutive StopGuard failures with 0 intervening MCP calls", mem.Name, strike)
					detail := blockReason
					if blockTaskName != "" {
						detail = fmt.Sprintf("task=%q: %s", blockTaskName, blockReason)
					}
					ls.aggregate.AppendAttention(AttentionEvent{
						ID:         evID,
						Timestamp:  now,
						MemberName: mem.Name,
						TaskName:   blockTaskName,
						Kind:       "mcp_detached",
						Summary:    summary,
						Detail:     truncateText(detail, 400),
						Pending:    true,
					})

					entry, _ := m.appendBoardLocked(ls, BoardEntry{
						Kind:     BoardKindSystem,
						Action:   "member_mcp_detached",
						Author:   RoleCoordinator,
						Mentions: []string{RoleCoordinator, mem.Name},
						TaskName: blockTaskName,
						Text:     summary,
						Meta: map[string]string{
							"member": mem.Name,
							"state":  MemberStateMCPDetached,
							"strike": strconv.Itoa(strike),
						},
					})
					ls.aggregate.Touch(now)
					m.markDirtyLocked(ls)
					escEv = &EscalationEvent{
						SwarmID:    ls.aggregate.SwarmID(),
						EventID:    evID,
						Kind:       "mcp_detached",
						MemberName: mem.Name,
						TaskName:   blockTaskName,
						Summary:    summary,
						Detail:     truncateText(detail, 400),
					}
					if cm := ls.aggregate.Member(RoleCoordinator); cm != nil && cm.State != MemberStateKilled && cm.ConversationID != "" && cm.ConversationID != cid {
						coordWake = &wakeRequest{
							swarmID:      ls.aggregate.SwarmID(),
							memberName:   RoleCoordinator,
							convID:       cm.ConversationID,
							modelEnum:    cm.ModelEnum,
							seq:          entry.Seq,
							reason:       fmt.Sprintf("@%s mcp_detached after 3 StopGuard strikes", mem.Name),
							actionPrompt: fmt.Sprintf("- [MCP DETACHED] Worker @%s hit 3 consecutive StopGuard strikes with 0 MCP calls (state=%q, task=%q). Check logs, recover/reassign via `nex_task_resolve`, or check CLI work-report.", mem.Name, MemberStateMCPDetached, nonEmpty(blockTaskName, "none")),
							urgent:       true,
							commitment:   true,
						}
					}
				}
			}
			ls.mu.Unlock()
			if escEv != nil {
				m.notifyEscalation(*escEv)
			}
			if coordWake != nil {
				m.waker.ScheduleEvent(*coordWake)
			}
			if escEv != nil || coordWake != nil {
				m.scheduleActiveConvsSync()
			}
		}
	}
	return false, ""
}

// checkPostWaitEventTargetingLocked inspects entries > mem.LastReadSeq after MarkWait to catch
// race-window mentions, review requests, witness completions, task finalizations, or Accord ballots.
func (ls *liveSwarm) checkPostWaitEventTargetingLocked(mem *MemberRecord) string {
	entries, err := ls.readBoardLocked()
	if err != nil {
		return ""
	}
	startIdx := 0
	if mem.LastReadSeq > 0 && len(entries) > 0 {
		startIdx = sort.Search(len(entries), func(i int) bool { return entries[i].Seq > mem.LastReadSeq })
	}
	for i := startIdx; i < len(entries); i++ {
		e := entries[i]
		if e.Seq <= mem.LastReadSeq {
			continue
		}
		if e.Meta != nil && e.Meta["silent"] == "true" {
			continue
		}
		mentioned := slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all")
		switch {
		case e.Kind == BoardKindChat && e.Action == "post" && e.Author != mem.Name && mentioned:
			return fmt.Sprintf("New @%s board mention arrived at #%d from @%s after nex_wait: %s", mem.Name, e.Seq, e.Author, truncateText(e.Text, 140))
		case e.Action == "work_reported" && e.Author != mem.Name && mentioned:
			t := ls.aggregate.Task(e.TaskName)
			if t == nil || ((t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) &&
				!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name })) {
				return fmt.Sprintf("New work_reported arrived at #%d on task %q targeting @%s. Review it before parking.", e.Seq, e.TaskName, mem.Name)
			}
		case e.Action == "witness_reviewed" && e.Author != mem.Name && mem.Name == RoleCoordinator:
			if t := ls.aggregate.Task(e.TaskName); t != nil && t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
				return fmt.Sprintf("Witness review completed on task %q at #%d after nex_wait. Resolve it with `nex_task_resolve`.", e.TaskName, e.Seq)
			}
		case e.Action == "task_claimed" && ls.isActionableClaimedEntryLocked(mem, e):
			t := ls.aggregate.Task(e.TaskName)
			return fmt.Sprintf("New task lease %q (gen %d) was assigned to @%s at #%d after nex_wait. Execute and report it via `nex_work_report` before parking.", t.Name, t.Generation, mem.Name, e.Seq)
		case e.Action == "task_finalized" && e.Author != mem.Name && mentioned:
			return fmt.Sprintf("Task %q was finalized at #%d after nex_wait. Inspect the outcome via `nex_board_read(unread_only=true)`.", e.TaskName, e.Seq)
		case e.Action == "accord_opened" && e.Author != mem.Name && mentioned:
			if ac := ls.aggregate.Accords().Record(e.AccordGateID); ac != nil && ac.Phase == nex.AccordPhaseOpen &&
				checkProposalWindowBeforeVoteLocked(ls.aggregate.SwarmID(), ac) != nil {
				continue
			}
			return fmt.Sprintf("Open Accord %q arrived at #%d targeting @%s. Cast your ballot with `nex_accord_vote`.", e.AccordGateID, e.Seq, mem.Name)
		case e.Action == "accord_proposals_closed" && e.Author != mem.Name && mentioned:
			if ac := ls.aggregate.Accords().Record(e.AccordGateID); ac != nil && ac.Phase == nex.AccordPhaseOpen &&
				!slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) {
				return fmt.Sprintf("Proposal window closed on Accord %q at #%d targeting @%s. Cast your ballot with `nex_accord_vote`.", e.AccordGateID, e.Seq, mem.Name)
			}
		case e.Action == "package_build_recovered" && e.Author != mem.Name && mentioned:
			return fmt.Sprintf("Blocked package/task recovered at #%d after nex_wait (%s). Resume and submit via `nex_work_report`.", e.Seq, truncateText(e.Text, 140))
		case e.Action == "accord_resolved" && (mentioned || mem.Name == RoleCoordinator):
			return fmt.Sprintf("Accord %q resolved at #%d after nex_wait. Inspect the decision via `nex_board_read(unread_only=true)`.", e.AccordGateID, e.Seq)
		}
	}
	return ""
}

// ErrHookScopeInvalid reports that an interactive hook request attempted to
// target a swarm or member outside the conversation's active enrollment.
var ErrHookScopeInvalid = errors.New("swarm/turnloop: interactive hook scope does not match active conversation membership")

const maxHookOpaqueTokenLen = 64

func isValidHookOpaqueToken(s string) bool {
	if s == "" {
		return true
	}
	if len(s) > maxHookOpaqueTokenLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '_' || c == '-' || c == '.' || c == ':' {
			continue
		}
		return false
	}
	return true
}

// NormalizeInteractiveHookHost validates an interactive hook host identifier.
// Returns ("", true) for portable/unspecified hosts so Manager resolves the
// member's actual runtime, rejects "exec" and unknown hosts.
func NormalizeInteractiveHookHost(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "agent-plugins":
		return "", true
	case strings.ToLower(activeconv.AntigravityHostID), "antigravity", "agy":
		return "antigravity", true
	case "claude", "claude-code", "claude_code", "claude-cli":
		return "claude", true
	case "codex", "openai-codex":
		return "codex", true
	case "cursor", "cursor-cli", "cursor-agent":
		return "cursor", true
	case "opencode", "opencode-cli":
		return "opencode", true
	default:
		return "", false
	}
}

// NormalizeInteractiveHookEvent validates and canonicalizes an interactive hook
// event name for Manager.ObserveInteractiveHookEvent.
func NormalizeInteractiveHookEvent(raw string) (string, bool) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	norm = strings.ReplaceAll(norm, "-", "_")
	switch norm {
	case "session_start", "sessionstart", "hook_session_start":
		return "session_start", true
	case "pre_invocation", "preinvocation", "hook_pre_invocation",
		"user_prompt_submit", "userpromptsubmit", "hook_user_prompt_submit",
		"before_submit_prompt", "beforesubmitprompt", "hook_before_submit_prompt",
		"pre_model_request", "premodelrequest":
		return "pre_invocation", true
	case "post_tool_use", "posttooluse", "hook_post_tool_use":
		return "post_tool_use", true
	case "post_tool_use_failure", "posttoolusefailure", "hook_post_tool_use_failure":
		return "post_tool_use_failure", true
	case "stop", "hook_stop":
		return "stop", true
	case "session_error", "session.error", "hook_session_error":
		return "session_error", true
	case "message_aborted", "message.aborted", "hook_message_aborted", "hook_aborted", "hook_canceled":
		return "message_aborted", true
	default:
		return "", false
	}
}

func isHookPreOrStartupEvent(canon string) bool {
	switch canon {
	case "hook_session_start", "hook_pre_invocation", "hook_user_prompt_submit", "hook_before_submit_prompt":
		return true
	default:
		return false
	}
}

func isHookFailureEvent(canon string, isError bool) bool {
	switch canon {
	case "hook_post_tool_use_failure", "hook_session_error":
		return true
	case "hook_post_tool_use":
		return isError
	default:
		return false
	}
}

// shouldSuppressInteractiveHookForMember prevents interactive CLI/IDE hooks
// from duplicating events already emitted by a live Go driver (SourceDriver)
// or executable runner (SourceExec) for that (runtime, memberRole).
func shouldSuppressInteractiveHookForMember(
	ctrl *TurnLoopController,
	rt contract.RuntimeKind,
	role contract.MemberRole,
	canonEvent string,
	isError bool,
) bool {
	if rt == contract.RuntimeExec || role == contract.RoleExec {
		return true
	}
	if ctrl == nil {
		return false
	}
	var status contract.DriverCoverageStatus
	var found bool
	for _, st := range ctrl.DriverCoverage() {
		if st.Runtime == rt && st.MemberRole == role {
			status = st
			found = true
			break
		}
	}
	if !found {
		return false
	}
	mode := inferAdapterModeFromStatus(rt, role, cogito.ModeHookInteractive, status)
	if mode != cogito.ModeDriver {
		return false
	}
	// Fully driver-covered runtimes (claude/codex/cursor/opencode workers &
	// verifiers) emit all turn boundaries directly from their Go driver streams.
	if !status.CoverageGap {
		return true
	}
	// Partially driver-covered runtimes (Antigravity spawned workers): driver
	// covers SendUserCascadeMessage (pre_turn) and cancel, but lacks push
	// post_turn and failure streams. Suppress only driver-covered boundaries.
	if isHookPreOrStartupEvent(canonEvent) && status.SupportsPreTurn {
		return true
	}
	if canonEvent == "hook_message_aborted" && status.SupportsCancel {
		return true
	}
	if isHookFailureEvent(canonEvent, isError) && status.SupportsFailure {
		return true
	}
	return false
}

// ObserveScopedInteractiveHookEvent validates request privacy and active
// conversation membership scope, suppresses interactive hooks that would
// duplicate an active Go driver stream for spawned workers/verifiers (or
// worker-bearer bypasses), and forwards eligible targets through the shared
// TurnLoopController ingestion path.
//
// Return semantics:
//   - ErrTurnLoopDisabled when Manager is nil/closing or TurnLoop is disabled;
//   - ErrTurnLoopInvalidConfig on malformed conversation_id, host, event, or
//     non-opaque signal/error_class;
//   - ErrHookScopeInvalid when explicit swarm_id/member_name does not match an
//     active non-killed enrollment for conversation_id;
//   - (nil, true, nil) when suppressed as driver-covered or worker-bearer;
//   - (nil, false, nil) when conversation_id has no active enrollment and no
//     explicit swarm_id/member_name was requested.
func (m *Manager) ObserveScopedInteractiveHookEvent(ctx context.Context, req HookTurnEvent) ([]DriverTurnIngestionOutcome, bool, error) {
	if m == nil || m.closing.Load() {
		return nil, false, ErrTurnLoopDisabled
	}
	ctrl := m.TurnLoop()
	if ctrl == nil || ctrl.closed.Load() {
		return nil, false, ErrTurnLoopDisabled
	}

	convID := strings.TrimSpace(req.ConversationID)
	if convID == "" || activeconv.IsSyntheticConvID(convID) || strings.ContainsAny(convID, "/\\\r\n\x00") {
		return nil, false, fmt.Errorf("%w: invalid conversation_id", ErrTurnLoopInvalidConfig)
	}
	normHost, ok := NormalizeInteractiveHookHost(req.Host)
	if !ok {
		return nil, false, fmt.Errorf("%w: unsupported interactive hook host %q", ErrTurnLoopInvalidConfig, req.Host)
	}
	normEvent, ok := NormalizeInteractiveHookEvent(req.Event)
	if !ok {
		return nil, false, fmt.Errorf("%w: unsupported interactive hook event %q", ErrTurnLoopInvalidConfig, req.Event)
	}
	if !isValidHookOpaqueToken(strings.TrimSpace(req.ErrorClass)) {
		return nil, false, fmt.Errorf("%w: error_class must be an opaque classification token", ErrTurnLoopInvalidConfig)
	}
	if !isValidHookOpaqueToken(strings.TrimSpace(req.Signal)) {
		return nil, false, fmt.Errorf("%w: signal must be an opaque token", ErrTurnLoopInvalidConfig)
	}
	if len(req.EventSeq) > 128 || strings.ContainsAny(req.EventSeq, "\r\n\x00") {
		return nil, false, fmt.Errorf("%w: invalid event_seq", ErrTurnLoopInvalidConfig)
	}
	if len(req.LogicalTurnID) > 128 || strings.ContainsAny(req.LogicalTurnID, "\r\n\x00") {
		return nil, false, fmt.Errorf("%w: invalid logical_turn_id", ErrTurnLoopInvalidConfig)
	}

	reqSwarm := strings.TrimSpace(req.SwarmID)
	reqMember := strings.TrimSpace(req.MemberName)
	hasExplicitScope := reqSwarm != "" || reqMember != ""

	mems := m.MembershipsForConversation(convID)
	var activeTargets []turnResolveTarget
	seen := make(map[string]bool, len(mems))
	for _, cm := range mems {
		if cm.SwarmID == "" || cm.MemberName == "" || seen[cm.SwarmID] {
			continue
		}
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		alive := ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive
		var isExec bool
		if alive {
			mem := ls.aggregate.Member(cm.MemberName)
			alive = mem != nil && mem.State != MemberStateKilled
			if alive {
				isExec = mem.Transport == TransportExec || activeconv.IsExecConvID(mem.ConversationID)
			}
		}
		ls.mu.RUnlock()
		if !alive {
			continue
		}
		if reqSwarm != "" && cm.SwarmID != reqSwarm {
			continue
		}
		if reqMember != "" && cm.MemberName != reqMember {
			continue
		}
		if isExec {
			if hasExplicitScope {
				return nil, false, fmt.Errorf("%w: exec member cannot ingest interactive hooks", ErrHookScopeInvalid)
			}
			continue
		}
		seen[cm.SwarmID] = true
		activeTargets = append(activeTargets, turnResolveTarget{
			swarmID:    cm.SwarmID,
			memberName: cm.MemberName,
			depth:      cm.Depth,
		})
	}
	if len(activeTargets) == 0 {
		if hasExplicitScope {
			return nil, false, ErrHookScopeInvalid
		}
		return nil, false, nil
	}

	// Spawned workers running under bearer isolation / disabled hooks never
	// duplicate driver turn streams via interactive hooks.
	if req.WorkerBearer || req.DisableAllHooks {
		return nil, true, nil
	}

	sort.Slice(activeTargets, func(i, j int) bool {
		if activeTargets[i].depth != activeTargets[j].depth {
			return activeTargets[i].depth < activeTargets[j].depth
		}
		return activeTargets[i].swarmID < activeTargets[j].swarmID
	})

	eventSeq := strings.TrimSpace(req.EventSeq)
	if eventSeq == "" {
		eventSeq = strings.TrimSpace(req.LogicalTurnID)
	}
	flags := harness.DriverTurnEvent{
		IsError:            req.IsError || normEvent == "post_tool_use_failure" || normEvent == "session_error",
		VerifiedCheckpoint: req.VerifiedCheckpoint,
	}

	type eligibleHookTarget struct {
		tgt        turnResolveTarget
		rt         contract.RuntimeKind
		role       contract.MemberRole
		canonEvent string
	}
	var eligible []eligibleHookTarget
	suppressedCount := 0
	hasUnsupportedAntigravityErr := false
	for _, tgt := range activeTargets {
		rt := ctrl.hostRT
		if normHost != "" {
			rt = mapHostKindToRuntime(normHost)
		} else {
			rt = m.memberRuntimeKind(tgt.swarmID, tgt.memberName, ctrl.hostRT)
		}
		role := m.memberContractRole(tgt.swarmID, tgt.memberName, contract.RoleCoordinator)
		canonEvent := canonicalHookEventForRuntime(rt, normEvent)
		if shouldSuppressInteractiveHookForMember(ctrl, rt, role, canonEvent, flags.IsError) {
			suppressedCount++
			continue
		}
		if rt == contract.RuntimeAntigravity && flags.IsError {
			hasUnsupportedAntigravityErr = true
		}
		eligible = append(eligible, eligibleHookTarget{
			tgt:        tgt,
			rt:         rt,
			role:       role,
			canonEvent: canonEvent,
		})
	}
	if len(eligible) == 0 {
		return nil, suppressedCount > 0, nil
	}

	// When all active memberships are eligible and no subset filter was asked,
	// delegate straight to WS-1's shared ObserveInteractiveHookEvent.
	if !hasExplicitScope && suppressedCount == 0 && !hasUnsupportedAntigravityErr && len(eligible) == len(mems) {
		cleanReq := HookTurnEvent{
			Host:                 normHost,
			ConversationID:       convID,
			Event:                normEvent,
			EventSeq:             eventSeq,
			LogicalTurnID:        strings.TrimSpace(req.LogicalTurnID),
			IsError:              flags.IsError,
			VerifiedCheckpoint:   req.VerifiedCheckpoint,
			PreInvocationSkipped: req.PreInvocationSkipped,
			Signal:               strings.TrimSpace(req.Signal),
			ErrorClass:           strings.TrimSpace(req.ErrorClass),
			ObservedAtUTC:        req.ObservedAtUTC,
		}
		outcomes, err := m.ObserveInteractiveHookEvent(ctx, cleanReq)
		return outcomes, false, err
	}

	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = m.turnLoopHookContext()
		defer cancel()
	}
	outcomes := make([]DriverTurnIngestionOutcome, 0, len(eligible))
	var firstErr error
	for _, et := range eligible {
		if et.rt == contract.RuntimeAntigravity && flags.IsError {
			uErr := fmt.Errorf("%w: antigravity interactive hooks do not support mid-turn failure events", cogito.ErrUnsupportedRawEvent)
			if firstErr == nil {
				firstErr = uErr
			}
			outcomes = append(outcomes, DriverTurnIngestionOutcome{SwarmID: et.tgt.swarmID, MemberName: et.tgt.memberName, Err: uErr})
			continue
		}
		meta := cogito.RawMetadata{
			NativeEventID:   HookNativeEventID(et.rt, et.tgt.swarmID, et.tgt.memberName, convID, et.canonEvent, eventSeq),
			LogicalTurnID:   strings.TrimSpace(req.LogicalTurnID),
			ObservedAtUTC:   req.ObservedAtUTC,
			BootElapsed:     ctrl.clk.BootElapsed(),
			Signal:          strings.TrimSpace(req.Signal),
			RawErrorMessage: strings.TrimSpace(req.ErrorClass),
		}
		raw, rErr := buildRuntimeRawEvent(et.rt, et.canonEvent, meta, flags, req.PreInvocationSkipped)
		if rErr != nil {
			if firstErr == nil {
				firstErr = rErr
			}
			outcomes = append(outcomes, DriverTurnIngestionOutcome{SwarmID: et.tgt.swarmID, MemberName: et.tgt.memberName, Err: rErr})
			continue
		}
		id := cogito.StreamIdentity{
			Runtime:            et.rt,
			Source:             contract.SourceHook,
			Mode:               cogito.ModeHookInteractive,
			SessionIncarnation: ctrl.incID,
			SwarmID:            et.tgt.swarmID,
			RootSwarmID:        ctrl.rootSwarmIDFor(et.tgt.swarmID),
			MemberName:         et.tgt.memberName,
			MemberRole:         et.role,
		}
		norm, cyc, oErr := ctrl.ObserveDriverEvent(ctx, id, raw)
		if oErr != nil && firstErr == nil {
			firstErr = oErr
		}
		outcomes = append(outcomes, DriverTurnIngestionOutcome{
			SwarmID:    et.tgt.swarmID,
			MemberName: et.tgt.memberName,
			Normalized: norm,
			Cycle:      cyc,
			Err:        oErr,
		})
	}
	return outcomes, false, firstErr
}
