package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	// DefaultChannelContracts and DefaultChannelHazards are auto-subscribed for every swarm member.
	DefaultChannelContracts = "contracts"
	DefaultChannelHazards   = "hazards"

	defaultThreadRootTTLHops = 2
	maxThreadTTLHops         = 6

	defaultPeerWakeCap    = 4
	defaultPeerWakeWindow = 60 * time.Second

	maxWitnessChallengeExchangesPerGen = 1
)

// normalizeChannelName normalizes scoped board channel names while preserving
// colon-delimited namespaces such as "task:<name>", "witness:<name>", and "domain:<name>".
func normalizeChannelName(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "#")
	if s == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range s {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == ':' || r == '.' || r == '/':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-:/")
	if len(out) > 96 {
		out = out[:96]
	}
	return out
}

func normalizeThreadID(raw string) string {
	return sanitizeName(raw)
}

func validateBoardIntent(raw string) (string, error) {
	intent := strings.ToLower(strings.TrimSpace(raw))
	switch intent {
	case "", BoardIntentFYI, BoardIntentContract, BoardIntentRequestReply, BoardIntentCritique:
		return intent, nil
	default:
		return "", fmt.Errorf("invalid board intent %q (want fyi, contract, request_reply, or critique)", raw)
	}
}

func entryChannel(e BoardEntry) string {
	if ch := normalizeChannelName(e.Channel); ch != "" {
		return ch
	}
	if len(e.Meta) > 0 {
		return normalizeChannelName(e.Meta["channel"])
	}
	return ""
}

func entryThreadID(e BoardEntry) string {
	if th := normalizeThreadID(e.ThreadID); th != "" {
		return th
	}
	if len(e.Meta) > 0 {
		return normalizeThreadID(e.Meta["thread_id"])
	}
	return ""
}

func entryIntent(e BoardEntry) string {
	if in := strings.ToLower(strings.TrimSpace(e.Intent)); in != "" {
		return in
	}
	if len(e.Meta) > 0 {
		return strings.ToLower(strings.TrimSpace(e.Meta["intent"]))
	}
	return ""
}

func entryTTLHops(e BoardEntry) (int, bool) {
	if e.TTLHops > 0 {
		return e.TTLHops, true
	}
	if len(e.Meta) > 0 {
		if raw, ok := e.Meta["ttl_hops"]; ok && strings.TrimSpace(raw) != "" {
			if parsed, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
				return parsed, true
			}
		}
	}
	if entryThreadID(e) != "" || entryIntent(e) != "" {
		return e.TTLHops, true
	}
	return 0, false
}

func isSilentEntry(e BoardEntry) bool {
	return e.Meta != nil && e.Meta["silent"] == "true"
}

func defaultMemberSubscriptions(extra ...string) []string {
	raw := make([]string, 0, 2+len(extra))
	raw = append(raw, DefaultChannelContracts, DefaultChannelHazards)
	raw = append(raw, extra...)
	return normalizeSubscriptions(raw)
}

func normalizeSubscriptions(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		norm := normalizeChannelName(s)
		if norm == "" {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (ls *liveSwarm) memberSubscribedLocked(mem *MemberRecord, channel string) bool {
	if mem == nil {
		return false
	}
	ch := normalizeChannelName(channel)
	if ch == "" {
		return false
	}
	if ch == DefaultChannelContracts || ch == DefaultChannelHazards {
		return true
	}
	for _, sub := range mem.Subscriptions {
		if normalizeChannelName(sub) == ch {
			return true
		}
	}
	return false
}

func (ls *liveSwarm) addMemberSubscriptionsLocked(mem *MemberRecord, channels ...string) bool {
	if mem == nil {
		return false
	}
	merged := make([]string, 0, len(mem.Subscriptions)+len(channels)+2)
	merged = append(merged, DefaultChannelContracts, DefaultChannelHazards)
	merged = append(merged, mem.Subscriptions...)
	merged = append(merged, channels...)
	norm := normalizeSubscriptions(merged)
	if slices.Equal(mem.Subscriptions, norm) {
		return false
	}
	mem.Subscriptions = norm
	ls.dirtySet.MarkMember(mem.Name)
	return true
}

func isTerminalTaskStatus(status string) bool {
	switch status {
	case TaskStatusAccepted, TaskStatusIncomplete, TaskStatusBlocked:
		return true
	default:
		return false
	}
}

// syncTaskSubscriptionsOnClaimLocked auto-subscribes the leased worker and assigned
// witnesses to task:<name>, upstream dependency/ContextRef task channels, and witness:<name>.
// Caller must hold ls.mu.Lock().
func (ls *liveSwarm) syncTaskSubscriptionsOnClaimLocked(rec *TaskRecord, assignee string, witnesses []string) {
	if rec == nil || ls == nil || ls.state == nil {
		return
	}
	taskCh := "task:" + rec.Name
	witnessCh := "witness:" + rec.Name

	if am := ls.state.Members[assignee]; am != nil && am.State != MemberStateKilled {
		chs := make([]string, 0, 1+len(rec.PendingDeps)+len(rec.ContextRefs))
		chs = append(chs, taskCh)
		for _, dep := range rec.PendingDeps {
			if dep.TaskName != "" {
				chs = append(chs, "task:"+dep.TaskName)
			}
		}
		for _, cr := range rec.ContextRefs {
			if cr.TaskName != "" {
				chs = append(chs, "task:"+cr.TaskName)
			}
		}
		ls.addMemberSubscriptionsLocked(am, chs...)
	}
	for _, wn := range witnesses {
		if wm := ls.state.Members[wn]; wm != nil && wm.State != MemberStateKilled {
			ls.addMemberSubscriptionsLocked(wm, taskCh, witnessCh)
		}
	}
}

// pruneTaskSubscriptionsLocked removes completed task:<name> and witness:<name>
// subscriptions from members on terminal task settlement to prevent unbounded subscription
// growth across 200+ reviews, while preserving task:<name> for any member that still
// owns or witnesses another active/unsettled task depending on or referencing taskName.
// Caller must hold ls.mu.Lock().
func (ls *liveSwarm) pruneTaskSubscriptionsLocked(taskName string) {
	if ls == nil || ls.state == nil || taskName == "" {
		return
	}
	taskCh := "task:" + taskName
	witnessCh := "witness:" + taskName

	stillNeedsTask := make(map[string]bool)
	stillNeedsWitness := make(map[string]bool)
	for _, t := range ls.state.Tasks {
		if t == nil || isTerminalTaskStatus(t.Status) {
			continue
		}
		if t.Name == taskName {
			if t.Assignee != "" {
				stillNeedsTask[t.Assignee] = true
			}
			for _, wn := range t.RequiredWitnesses {
				stillNeedsTask[wn] = true
				stillNeedsWitness[wn] = true
			}
			continue
		}
		refsTask := false
		for _, dep := range t.PendingDeps {
			if dep.TaskName == taskName {
				refsTask = true
				break
			}
		}
		if !refsTask {
			for _, cr := range t.ContextRefs {
				if cr.TaskName == taskName {
					refsTask = true
					break
				}
			}
		}
		if refsTask && t.Assignee != "" {
			stillNeedsTask[t.Assignee] = true
		}
	}

	for _, mem := range ls.state.Members {
		if mem == nil || len(mem.Subscriptions) == 0 {
			continue
		}
		kept := make([]string, 0, len(mem.Subscriptions))
		changed := false
		for _, sub := range mem.Subscriptions {
			norm := normalizeChannelName(sub)
			if norm == taskCh && !stillNeedsTask[mem.Name] {
				changed = true
				continue
			}
			if norm == witnessCh && !stillNeedsWitness[mem.Name] {
				changed = true
				continue
			}
			kept = append(kept, sub)
		}
		if changed {
			mem.Subscriptions = kept
			ls.dirtySet.MarkMember(mem.Name)
		}
	}
}

// SubscribeChannels adds one or more scoped channels to caller's Subscriptions.
func (m *Manager) SubscribeChannels(swarmID, callerConvID string, channels []string) (*MemberRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	mem := ls.state.Members[caller]
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return nil, fmt.Errorf("member @%s is not active", caller)
	}
	if ls.addMemberSubscriptionsLocked(mem, channels...) {
		_ = ls.flushDirtyLocked()
	}
	cp := cloneMember(mem)
	ls.mu.Unlock()
	return cp, nil
}

// isEntryRelevantLocked determines whether board entry e should advance mem's
// RelevantBoardSeq and appear in mem's recipient-routed PreInvocation delta.
// Caller must hold ls.mu (RLock or Lock).
func (ls *liveSwarm) isEntryRelevantLocked(mem *MemberRecord, e BoardEntry) bool {
	if mem == nil || mem.State == MemberStateKilled {
		return false
	}
	if e.Author == mem.Name {
		return false
	}

	ch := entryChannel(e)
	if isSilentEntry(e) {
		// Passive delivery for silent:true posts ONLY on subscribed channels;
		// unsubscribed silent posts stay strictly hidden (even with @mentions).
		return ch != "" && ls.memberSubscribedLocked(mem, ch)
	}

	// @coordinator retains full summary visibility for all non-silent entries in its own swarm.
	if mem.Name == RoleCoordinator {
		return true
	}

	// Direct mention (@mem or @all).
	if slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all") {
		return true
	}

	// Subscribed scoped channel (e.g. contracts, hazards, task:<name>, witness:<name>, domain:*).
	if ch != "" && ls.memberSubscribedLocked(mem, ch) {
		return true
	}

	// Task ownership, witness assignment, hard dependency, or non-blocking ContextRef match.
	if e.TaskName != "" {
		if t := ls.state.Tasks[e.TaskName]; t != nil {
			if t.Assignee == mem.Name || slices.Contains(t.RequiredWitnesses, mem.Name) {
				return true
			}
		}
		for _, t := range ls.state.Tasks {
			if t == nil || isTerminalTaskStatus(t.Status) {
				continue
			}
			if t.Assignee != mem.Name && !slices.Contains(t.RequiredWitnesses, mem.Name) {
				continue
			}
			for _, dep := range t.PendingDeps {
				if dep.TaskName == e.TaskName {
					return true
				}
			}
			for _, cr := range t.ContextRefs {
				if cr.TaskName == e.TaskName {
					return true
				}
			}
		}
	}

	// Accord voter relevance.
	if e.AccordGateID != "" {
		if ac := ls.state.Accords[e.AccordGateID]; ac != nil && slices.Contains(ac.Voters, mem.Name) {
			return true
		}
	}

	return false
}

// advanceRelevantBoardSeqLocked updates per-member RelevantBoardSeq ONLY for members
// to whom newly appended entry e is relevant, preserving O(1) active_convs shard skips
// for all unaffected idle members. Caller must hold ls.mu.Lock().
func (ls *liveSwarm) advanceRelevantBoardSeqLocked(e BoardEntry) bool {
	if ls == nil || ls.state == nil || e.Seq == 0 {
		return false
	}
	anyAdvanced := false
	for _, mem := range ls.state.Members {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if ls.isEntryRelevantLocked(mem, e) && e.Seq > mem.RelevantBoardSeq {
			mem.RelevantBoardSeq = e.Seq
			ls.dirtySet.MarkMember(mem.Name)
			anyAdvanced = true
		}
	}
	return anyAdvanced
}

// activeConvDirtyKey builds a deterministic comparison key for activeconv.Meta that
// ignores pure global BoardSeq increments once BoardSeq > 0, so syncActiveConvsIndex
// ONLY rewrites shards for members whose RelevantBoardSeq, LastSeenSeq, HasPendingAction,
// status, or membership stack actually changed.
func activeConvDirtyKey(meta activeconv.Meta) string {
	type normEntry struct {
		SwarmID          string `json:"s"`
		MemberName       string `json:"m"`
		Role             string `json:"r"`
		Status           string `json:"st"`
		Depth            int    `json:"d"`
		ParentSwarmID    string `json:"p,omitempty"`
		RelevantBoardSeq uint64 `json:"rel"`
		HasBoardSeq      bool   `json:"hb"`
		LastSeenSeq      uint64 `json:"ls"`
		HasPendingAction bool   `json:"pa"`
	}
	type normMeta struct {
		ConversationID   string      `json:"c"`
		AnyUnread        bool        `json:"u"`
		AnyPendingAction bool        `json:"pa"`
		Swarms           []normEntry `json:"sw"`
	}
	nm := normMeta{
		ConversationID:   meta.ConversationID,
		AnyUnread:        meta.AnyUnread,
		AnyPendingAction: meta.AnyPendingAction,
		Swarms:           make([]normEntry, len(meta.Swarms)),
	}
	for i, e := range meta.Swarms {
		nm.Swarms[i] = normEntry{
			SwarmID:          e.SwarmID,
			MemberName:       e.MemberName,
			Role:             e.Role,
			Status:           e.Status,
			Depth:            e.Depth,
			ParentSwarmID:    e.ParentSwarmID,
			RelevantBoardSeq: e.RelevantBoardSeq,
			HasBoardSeq:      e.BoardSeq > 0,
			LastSeenSeq:      e.LastSeenSeq,
			HasPendingAction: e.HasPendingAction,
		}
	}
	raw, err := json.Marshal(nm)
	if err != nil {
		return ""
	}
	return string(raw)
}

// --- Server-authoritative monotonic ttl_hops & per-(sender, recipient) wake rate cap ---

func clampTTLHops(v int) int {
	if v < 0 {
		return 0
	}
	if v > maxThreadTTLHops {
		return maxThreadTTLHops
	}
	return v
}

// resolveThreadTTLLocked computes server-authoritative monotonic ttl_hops for a chat post:
//   - For replies in an existing thread: effectiveTTL = min(clamp(reqTTL, 0, 6), max(0, prevTTL - 1))
//   - For thread roots / standalone posts with intent or ttl_hops: default 2 (clamped to 0..6)
//   - When effectiveTTL == 0 (for threaded/explicit-TTL/silent posts), downgrades to silent: true.
//
// Caller must hold ls.mu.Lock().
func (ls *liveSwarm) resolveThreadTTLLocked(threadID string, reqTTL *int, explicitSilent bool, intent string) (effectiveTTL int, recordTTL bool, downgradeSilent bool) {
	if explicitSilent {
		if threadID != "" {
			if ls.threadTTL == nil {
				ls.threadTTL = make(map[string]int)
			}
			ls.threadTTL[threadID] = 0
		}
		return 0, threadID != "" || reqTTL != nil || intent != "", true
	}

	if threadID != "" {
		if ls.threadTTL == nil {
			ls.threadTTL = make(map[string]int)
		}
		prevTTL, exists := ls.threadTTL[threadID]
		if !exists {
			// Hydrate thread TTL across daemon restarts from persisted board feed.
			var threadFound bool
			if ls.sqlState != nil {
				if entries, err := ls.sqlState.QueryBoard(BoardPageQuery{ThreadID: threadID, Tail: true, Limit: 1}); err == nil && len(entries) > 0 {
					if t, ok := entryTTLHops(entries[len(entries)-1]); ok {
						prevTTL = t
						exists = true
					}
					threadFound = true
				}
			}
			if !threadFound {
				if entries, err := ls.readBoardLocked(); err == nil {
					for i := len(entries) - 1; i >= 0; i-- {
						if entryThreadID(entries[i]) == threadID {
							if t, ok := entryTTLHops(entries[i]); ok {
								prevTTL = t
								exists = true
							}
							break
						}
					}
				}
			}
		}
		if exists {
			maxAllowed := prevTTL - 1
			if maxAllowed < 0 {
				maxAllowed = 0
			}
			if reqTTL != nil {
				clamped := clampTTLHops(*reqTTL)
				if clamped < maxAllowed {
					effectiveTTL = clamped
				} else {
					effectiveTTL = maxAllowed
				}
			} else {
				effectiveTTL = maxAllowed
			}
		} else {
			if reqTTL != nil {
				effectiveTTL = clampTTLHops(*reqTTL)
			} else {
				effectiveTTL = defaultThreadRootTTLHops
			}
		}
		ls.threadTTL[threadID] = effectiveTTL
		return effectiveTTL, true, effectiveTTL == 0
	}

	if reqTTL != nil {
		effectiveTTL = clampTTLHops(*reqTTL)
		return effectiveTTL, true, effectiveTTL == 0
	}
	if intent != "" {
		return defaultThreadRootTTLHops, true, false
	}
	return defaultThreadRootTTLHops, false, false
}

// allowPeerWakeLocked enforces a sliding-window per-(sender, recipient) wake rate cap
// for non-coordinator peer chat messages so an LLM omitting thread_id or passing ttl_hops
// repeatedly cannot trigger ping-pong wake storms. Caller must hold ls.mu.Lock().
func (ls *liveSwarm) allowPeerWakeLocked(sender, recipient string, now time.Time) bool {
	if sender == RoleCoordinator || sender == "" || recipient == "" {
		return true
	}
	capCount := defaultPeerWakeCap
	window := defaultPeerWakeWindow
	if ls.mgr != nil {
		if ls.mgr.peerWakeCap > 0 {
			capCount = ls.mgr.peerWakeCap
		}
		if ls.mgr.peerWakeWindow > 0 {
			window = ls.mgr.peerWakeWindow
		}
	}
	if ls.peerWakeLog == nil {
		ls.peerWakeLog = make(map[string][]time.Time)
	}
	key := sender + "->" + recipient
	cutoff := now.Add(-window)
	history := ls.peerWakeLog[key]
	kept := history[:0]
	for _, ts := range history {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= capCount {
		ls.peerWakeLog[key] = kept
		return false
	}
	kept = append(kept, now)
	ls.peerWakeLog[key] = kept
	return true
}

// SetPeerWakeRateLimitForTests overrides the per-(sender, recipient) peer chat wake rate cap for tests.
func (m *Manager) SetPeerWakeRateLimitForTests(maxWakes int, window time.Duration) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.peerWakeCap = maxWakes
	m.peerWakeWindow = window
	m.mu.Unlock()
}

// --- Non-blocking ContextRefs[] helpers ---

func normalizeContextRefs(in []ContextRef) []ContextRef {
	if len(in) == 0 {
		return nil
	}
	out := make([]ContextRef, 0, len(in))
	for _, cr := range in {
		clean := ContextRef{
			TaskName:     sanitizeName(cr.TaskName),
			Slot:         sanitizeName(cr.Slot),
			BlackboardID: strings.TrimSpace(cr.BlackboardID),
			Note:         truncateText(cr.Note, 200),
		}
		if clean.TaskName == "" && clean.BlackboardID == "" {
			continue
		}
		out = append(out, clean)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ResolvedContextRef holds the latest available SHA-256 digest & summary for one
// non-blocking ContextRef at claim/dispatch or query time.
type ResolvedContextRef struct {
	TaskName     string `json:"task_name,omitempty"`
	Slot         string `json:"slot,omitempty"`
	BlackboardID string `json:"blackboard_id,omitempty"`
	Digest       string `json:"digest,omitempty"`
	Summary      string `json:"summary,omitempty"`
	Status       string `json:"status,omitempty"`
	Note         string `json:"note,omitempty"`
	Resolved     bool   `json:"resolved"`
}

func (ls *liveSwarm) resolveContextRefsLocked(rec *TaskRecord) []ResolvedContextRef {
	if ls == nil || ls.state == nil || rec == nil || len(rec.ContextRefs) == 0 {
		return nil
	}
	out := make([]ResolvedContextRef, 0, len(rec.ContextRefs))
	for _, cr := range rec.ContextRefs {
		item := ResolvedContextRef{
			TaskName:     cr.TaskName,
			Slot:         cr.Slot,
			BlackboardID: cr.BlackboardID,
			Note:         cr.Note,
		}
		if cr.TaskName != "" {
			if up := ls.state.Tasks[cr.TaskName]; up != nil {
				item.Status = up.Status
				var dig, slot string
				var ok bool
				if cr.Slot != "" {
					if ref, exists := up.Artifacts[cr.Slot]; exists && ref.Digest != "" {
						dig, slot, ok = ref.Digest, cr.Slot, true
					}
				} else {
					dig, slot, ok = primaryTaskArtifact(up)
				}
				if ok {
					item.Slot = slot
					item.Digest = dig
					item.Summary = truncateText(nonEmpty(up.ReportSummary, up.Purpose), 160)
					item.Resolved = true
				}
			}
		} else if cr.BlackboardID != "" {
			if bb, err := ls.getOrInitBlackboardLocked(); err == nil && bb != nil {
				if entry, ok := bb.GetByID(cr.BlackboardID); ok {
					item.Digest = entry.EntrySHA256
					item.Summary = truncateText(fmt.Sprintf("[%s/%s] %s: %s", entry.Kind, entry.Domain, entry.Title, entry.Body), 160)
					item.Status = entry.Status
					item.Resolved = true
				}
			}
		}
		out = append(out, item)
	}
	return out
}

func (ls *liveSwarm) formatContextRefsSnippetLocked(rec *TaskRecord) string {
	resolved := ls.resolveContextRefsLocked(rec)
	if len(resolved) == 0 {
		return ""
	}
	parts := make([]string, 0, len(resolved))
	for _, r := range resolved {
		switch {
		case r.TaskName != "" && r.Resolved:
			seg := fmt.Sprintf("task:%s(%s sha256=%s): %s", r.TaskName, nonEmpty(r.Slot, "output"), shortStr(r.Digest, 16), truncateText(r.Summary, 100))
			if r.Note != "" {
				seg += " [" + r.Note + "]"
			}
			parts = append(parts, seg)
		case r.TaskName != "":
			seg := fmt.Sprintf("task:%s(pending; subscribed)", r.TaskName)
			if r.Note != "" {
				seg += " [" + r.Note + "]"
			}
			parts = append(parts, seg)
		case r.BlackboardID != "" && r.Resolved:
			seg := fmt.Sprintf("bb:%s(sha256=%s): %s", r.BlackboardID, shortStr(r.Digest, 16), truncateText(r.Summary, 100))
			if r.Note != "" {
				seg += " [" + r.Note + "]"
			}
			parts = append(parts, seg)
		case r.BlackboardID != "":
			parts = append(parts, fmt.Sprintf("bb:%s(pending)", r.BlackboardID))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return "Context refs: " + strings.Join(parts, "; ")
}

// ResolveTaskContextRefs returns the latest available SHA-256 digests and summaries for
// every non-blocking ContextRef attached to taskName.
func (m *Manager) ResolveTaskContextRefs(swarmID, taskName string) ([]ResolvedContextRef, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	cleanName := sanitizeName(taskName)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	rec := ls.state.Tasks[cleanName]
	if rec == nil {
		return nil, fmt.Errorf("task %q not found", taskName)
	}
	return ls.resolveContextRefsLocked(rec), nil
}

// --- block_fast readiness, safe sibling-witness early-cancel & split-verdict calibration ---

// isFastRejectReady reports whether a block_fast task already has a required-witness
// blocking dissent and can be resolved/rejected immediately without waiting for remaining witnesses.
func isFastRejectReady(t *TaskRecord) bool {
	if t == nil || t.DissentPolicy != "block_fast" {
		return false
	}
	for _, r := range t.Reviews {
		if r.Dissent && slices.Contains(t.RequiredWitnesses, r.Witness) {
			return true
		}
	}
	return false
}

type siblingWitnessCancel struct {
	swarmID    string
	memberName string
	convID     string
	modelEnum  string
	taskName   string
	generation uint64
	dissenter  string
	seq        uint64
}

// memberHasOtherInFlightWork checks across all active memberships of convID whether
// the member has any other active task or pending witness review besides (excludeSwarmID, excludeTaskName).
// Enforces strict global lock hierarchy: Manager.mu (via MembershipsForConversation) -> single ls.mu.RLock().
func (m *Manager) memberHasOtherInFlightWork(convID, excludeSwarmID, excludeTaskName string) bool {
	if m == nil || strings.TrimSpace(convID) == "" {
		return false
	}
	mems := m.MembershipsForConversation(convID)
	for _, cm := range mems {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if ls.state.Status == SwarmStatusActive {
			mName := cm.MemberName
			if mem := ls.state.Members[mName]; mem != nil && mem.State != MemberStateKilled {
				for _, tn := range ls.state.TaskOrder {
					if cm.SwarmID == excludeSwarmID && tn == excludeTaskName {
						continue
					}
					t := ls.state.Tasks[tn]
					if t == nil {
						continue
					}
					if t.Status == TaskStatusActive && t.Assignee == mName {
						ls.mu.RUnlock()
						return true
					}
					if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
						!isFastRejectReady(t) &&
						slices.Contains(t.RequiredWitnesses, mName) &&
						!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mName }) {
						ls.mu.RUnlock()
						return true
					}
				}
			}
		}
		ls.mu.RUnlock()
	}
	return false
}

// executeSiblingWitnessCancels runs AFTER ls.mu is released when block_fast triggers on
// the first blocking dissent. Calls CancelCascadeInvocation(..., false) ONLY if the
// sibling witness has NO other in-flight assigned review or active task across all swarms;
// otherwise sends a short non-interrupting supersede notice.
func (m *Manager) executeSiblingWitnessCancels(cancels []siblingWitnessCancel) {
	if m == nil || len(cancels) == 0 {
		return
	}
	for _, cand := range cancels {
		if cand.convID == "" || activeconv.IsSyntheticConvID(cand.convID) {
			continue
		}
		hasOther := m.memberHasOtherInFlightWork(cand.convID, cand.swarmID, cand.taskName)
		if !hasOther {
			if m.waker != nil && cand.seq > 0 {
				m.waker.CancelStale(cand.swarmID, cand.memberName, cand.seq)
			}
			if m.ls != nil {
				cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = m.ls.CancelCascadeInvocation(cCtx, cand.convID, false)
				cancel()
			}
			continue
		}
		// Sibling witness has another active task or pending review: DO NOT cancel its cascade;
		// send a concise supersede notice instead.
		if m.ls != nil {
			notice := fmt.Sprintf("[Nectere Supersede swarm=%s] Task %q (gen %d) was fast-rejected (block_fast) by @%s; your gen-%d review of %q is superseded — continue your other assigned work and skip reviewing %q (gen %d).",
				cand.swarmID, cand.taskName, cand.generation, cand.dissenter, cand.generation, cand.taskName, cand.taskName, cand.generation)
			sCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = m.ls.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{
				CascadeID:       cand.convID,
				Prompt:          notice,
				PlanModel:       cand.modelEnum,
				ClientMessageID: fmt.Sprintf("nectere-supersede-%s-%s-g%d-%s", cand.swarmID, cand.taskName, cand.generation, cand.memberName),
			})
			cancel()
		}
	}
}

// formatSplitCalibrationForWitnessLocked returns a concise calibration block to inject
// into a previously-approving witness's gen-2 review brief after a split verdict.
// Caller must hold ls.mu (RLock or Lock).
func (ls *liveSwarm) formatSplitCalibrationForWitnessLocked(rec *TaskRecord, witnessName string) string {
	if rec == nil || rec.PriorSplitCalibration == "" || len(rec.PriorSplitApprovers) == 0 {
		return ""
	}
	if !slices.Contains(rec.PriorSplitApprovers, witnessName) {
		return ""
	}
	return fmt.Sprintf(" [WITNESS CALIBRATION from prior split verdict gen %d: %s — verify every cited defect is resolved before approving]",
		rec.PriorSplitGeneration, truncateText(rec.PriorSplitCalibration, 220))
}

// --- Manager Typed Blackboard Integration ---

// PutBlackboardRequest appends one hash-chained typed blackboard record to a swarm,
// optionally mirroring it to the immediate parent swarm and/or posting a silent channel alert.
type PutBlackboardRequest struct {
	SwarmID         string   `json:"swarm_id"`
	CallerConvID    string   `json:"caller_conv_id"`
	ID              string   `json:"id,omitempty"`
	Kind            string   `json:"kind"` // finding | contract | hazard | interface_reservation
	Domain          string   `json:"domain"`
	Files           []string `json:"files,omitempty"`
	Title           string   `json:"title"`
	Body            string   `json:"body"`
	Status          string   `json:"status,omitempty"` // open (default) | confirmed | superseded | resolved
	SupersedesID    string   `json:"supersedes_id,omitempty"`
	EvidenceRef     string   `json:"evidence_ref,omitempty"`
	PromoteToParent bool     `json:"promote_to_parent,omitempty"`
	NotifyChannel   string   `json:"notify_channel,omitempty"`
}

// QueryBlackboardRequest filters blackboard entries across a swarm and (by default
// for depth > 0 child swarms) its ancestor chain or remote seeded snapshot.
type QueryBlackboardRequest struct {
	SwarmID               string `json:"swarm_id"`
	CallerConvID          string `json:"caller_conv_id,omitempty"`
	Kind                  string `json:"kind,omitempty"`
	Domain                string `json:"domain,omitempty"`
	Status                string `json:"status,omitempty"`
	FilePrefix            string `json:"file_prefix,omitempty"`
	SinceSeq              uint64 `json:"since_seq,omitempty"`
	Limit                 int    `json:"limit,omitempty"`
	IncludeAncestors      *bool  `json:"include_ancestors,omitempty"`       // nil -> default true when depth > 0
	IncludeWorkspacePeers bool   `json:"include_workspace_peers,omitempty"` // include sibling swarms' contract/hazard/interface_reservation entries + workspace notes
}

// getOrInitBlackboardLocked lazily initializes ls.blackboard using ls.bbMu (leaf lock strictly below ls.mu).
// Safe to call either under ls.mu or without holding ls.mu once ls.stateStore is initialized.
func (ls *liveSwarm) getOrInitBlackboardLocked() (*BlackboardStore, error) {
	if ls == nil {
		return nil, errors.New("nil swarm")
	}
	ls.bbMu.Lock()
	defer ls.bbMu.Unlock()
	if ls.blackboard != nil {
		return ls.blackboard, nil
	}
	stStore := ls.stateStore
	if stStore == nil {
		stStore = newFlatFileStateStore(ls.dir)
	}
	bb, err := NewBlackboardStore(ls.swarmID, stStore)
	if err != nil {
		return nil, err
	}
	ls.blackboard = bb
	return bb, nil
}

// getOrInitBlackboard acquires ls.mu briefly only if stateStore is nil, then opens ls.blackboard under leaf lock ls.bbMu.
func (ls *liveSwarm) getOrInitBlackboard() (*BlackboardStore, error) {
	if ls == nil {
		return nil, errors.New("nil swarm")
	}
	ls.bbMu.Lock()
	if ls.blackboard != nil {
		bb := ls.blackboard
		ls.bbMu.Unlock()
		return bb, nil
	}
	ls.bbMu.Unlock()

	ls.mu.Lock()
	stStore := ls.ensureStateStoreLocked()
	sid := ls.swarmID
	ls.mu.Unlock()

	ls.bbMu.Lock()
	defer ls.bbMu.Unlock()
	if ls.blackboard != nil {
		return ls.blackboard, nil
	}
	bb, err := NewBlackboardStore(sid, stStore)
	if err != nil {
		return nil, err
	}
	ls.blackboard = bb
	return bb, nil
}

// SetRemoteParentPeer binds the verified remote Comlink parent peer number on a remote
// child swarm so promote_to_parent can relay blackboard_promote over Comlink v2.
func (m *Manager) SetRemoteParentPeer(swarmID, peer string) error {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	ls.mu.Lock()
	if ls.state.Lineage == nil {
		ls.state.Lineage = &SwarmLineage{RootSwarmID: ls.state.SwarmID, Depth: ls.depth}
	}
	ls.state.Lineage.RemoteParentPeer = strings.TrimSpace(peer)
	ls.dirtySet.MarkMeta()
	err = ls.flushDirtyLocked()
	ls.mu.Unlock()
	return err
}

// PutBlackboardEntry appends a tamper-evident hash-chained entry to the swarm's
// typed blackboard (SQLite blackboard_entries or 0600 blackboard.jsonl), touches
// subtree activity, optionally promotes to the immediate parent swarm (locally when
// authorized by an active parent lease, or over Comlink v2 returning ErrRemoteParentUnsupported
// on v1), and optionally posts a passive silent notification onto notify_channel.
func (m *Manager) PutBlackboardEntry(ctx context.Context, req PutBlackboardRequest) (*BlackboardEntry, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Title) == "" {
		return nil, errors.New("blackboard entry title is required")
	}
	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if err := ValidateBlackboardKind(kind); err != nil {
		return nil, err
	}
	status := strings.ToLower(strings.TrimSpace(req.Status))
	if status == "" {
		status = BlackboardStatusOpen
	}
	if err := ValidateBlackboardStatus(status); err != nil {
		return nil, err
	}

	// Read child lineage metadata under RLock and immediately release before any parent lookup
	// (strict global lock hierarchy: zero child->parent lock edges!).
	ls.mu.RLock()
	swarmID := ls.state.SwarmID
	depth := ls.depth
	tracker := ls.treeTracker
	var parentSwarmID, parentTaskName, remoteParentPeer string
	if ls.state.Lineage != nil {
		parentSwarmID = ls.state.Lineage.ParentSwarmID
		parentTaskName = ls.state.Lineage.ParentTaskName
		remoteParentPeer = ls.state.Lineage.RemoteParentPeer
	}
	ls.mu.RUnlock()

	var localParentLS *liveSwarm
	var rawFedDisp FederationRawHookDispatcher
	if req.PromoteToParent {
		if depth == 0 || parentSwarmID == "" {
			return nil, errors.New("promote_to_parent requires a nested child swarm with a parent")
		}
		if strings.TrimSpace(remoteParentPeer) == "" {
			if pLS, pErr := m.getLiveShallow(parentSwarmID); pErr == nil && pLS != nil {
				// Verify authorization via active parent lease (holding NO child lock!).
				pLS.mu.RLock()
				parentActive := pLS.state.Status == SwarmStatusActive
				leaseAuthorized := false
				if parentActive {
					if parentTaskName != "" {
						if pt := pLS.state.Tasks[parentTaskName]; pt != nil && pt.Status == TaskStatusActive &&
							(pt.DelegatedChildSwarmID == swarmID || slices.Contains(pt.ChildSwarmIDs, swarmID)) {
							leaseAuthorized = true
						}
					}
					if !leaseAuthorized {
						for _, pt := range pLS.state.Tasks {
							if pt != nil && pt.Status == TaskStatusActive &&
								(pt.DelegatedChildSwarmID == swarmID || slices.Contains(pt.ChildSwarmIDs, swarmID)) {
								leaseAuthorized = true
								break
							}
						}
					}
				}
				pLS.mu.RUnlock()
				if !leaseAuthorized {
					return nil, fmt.Errorf("promote_to_parent unauthorized: parent swarm %q has no active delegated task lease for child %q", parentSwarmID, swarmID)
				}
				localParentLS = pLS
			}
		}
		if localParentLS == nil {
			// Remote Comlink parent: require v2 FederationRawHookDispatcher + peer.
			disp := m.getFederationDispatcher()
			if disp == nil {
				return nil, ErrRemoteParentUnsupported
			}
			rd, ok := disp.(FederationRawHookDispatcher)
			if !ok || strings.TrimSpace(remoteParentPeer) == "" {
				return nil, ErrRemoteParentUnsupported
			}
			rawFedDisp = rd
		}
	}

	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return nil, err
	}
	stored, err := bb.Put(BlackboardEntry{
		SwarmID:      swarmID,
		ID:           req.ID,
		Kind:         kind,
		Domain:       strings.TrimSpace(req.Domain),
		Files:        req.Files,
		Title:        strings.TrimSpace(req.Title),
		Body:         req.Body,
		Status:       status,
		SupersedesID: strings.TrimSpace(req.SupersedesID),
		EvidenceRef:  strings.TrimSpace(req.EvidenceRef),
		Author:       caller,
		CreatedAt:    m.nowForLineage().UTC(),
	})
	if err != nil {
		return nil, err
	}
	if tracker != nil {
		tracker.touchSubtreeActivity(swarmID, stored.CreatedAt)
	}

	if req.PromoteToParent {
		promotedID := fmt.Sprintf("%s:%s", swarmID, stored.ID)
		promotedSupersedes := ""
		if stored.SupersedesID != "" {
			promotedSupersedes = fmt.Sprintf("%s:%s", swarmID, stored.SupersedesID)
		}
		promoted := BlackboardEntry{
			SwarmID:      parentSwarmID,
			ID:           promotedID,
			Kind:         stored.Kind,
			Domain:       stored.Domain,
			Files:        slices.Clone(stored.Files),
			Title:        stored.Title,
			Body:         stored.Body,
			Status:       stored.Status,
			SupersedesID: promotedSupersedes,
			EvidenceRef:  stored.EvidenceRef,
			Author:       fmt.Sprintf("%s@%s", caller, swarmID),
			CreatedAt:    stored.CreatedAt,
		}
		if localParentLS != nil {
			parentBB, pErr := localParentLS.getOrInitBlackboard()
			if pErr != nil {
				return &stored, fmt.Errorf("open parent blackboard %q: %w", parentSwarmID, pErr)
			}
			if _, pErr := parentBB.Put(promoted); pErr != nil {
				return &stored, fmt.Errorf("promote blackboard entry to parent %q: %w", parentSwarmID, pErr)
			}
			if tracker != nil {
				tracker.touchSubtreeActivity(parentSwarmID, stored.CreatedAt)
			}
		} else if rawFedDisp != nil {
			raw, mErr := json.Marshal(promoted)
			if mErr != nil {
				return &stored, fmt.Errorf("marshal promoted blackboard entry: %w", mErr)
			}
			if ctx == nil {
				ctx = context.Background()
			}
			if pErr := rawFedDisp.PromoteBlackboardRaw(ctx, remoteParentPeer, parentSwarmID, raw); pErr != nil {
				if errors.Is(pErr, ErrRemoteParentUnsupported) || strings.Contains(strings.ToLower(pErr.Error()), "v1") {
					return &stored, fmt.Errorf("%w: %v", ErrRemoteParentUnsupported, pErr)
				}
				return &stored, fmt.Errorf("remote blackboard_promote to parent %q: %w", parentSwarmID, pErr)
			}
		}
	}

	if notifyCh := normalizeChannelName(req.NotifyChannel); notifyCh != "" {
		ls.mu.Lock()
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:    BoardKindChat,
			Action:  "blackboard_put",
			Author:  caller,
			Channel: notifyCh,
			Intent:  BoardIntentContract,
			Text:    fmt.Sprintf("[bb:%s %s/%s] %s", stored.ID, stored.Kind, nonEmpty(stored.Domain, "general"), stored.Title),
			Digest:  stored.EntrySHA256,
			Meta: map[string]string{
				"silent":        "true",
				"blackboard_id": stored.ID,
				"bb_kind":       stored.Kind,
				"bb_domain":     stored.Domain,
				"bb_status":     stored.Status,
			},
		})
		_ = ls.flushDirtyLocked()
		ls.mu.Unlock()
		m.scheduleActiveConvsSync()
	}

	return &stored, nil
}

// QueryBlackboard queries blackboard entries for a swarm, optionally walking local
// ancestors (or reading the remote seeded snapshot) without acquiring child->parent locks.
// Defaults include_ancestors to true when depth > 0.
func (m *Manager) QueryBlackboard(req QueryBlackboardRequest) ([]BlackboardEntry, error) {
	swarmID := strings.TrimSpace(req.SwarmID)
	if swarmID == "" && strings.TrimSpace(req.CallerConvID) != "" {
		swarmID, _ = m.SwarmIDForConversation(req.CallerConvID)
	}
	if swarmID == "" {
		return nil, errors.New("swarm_id is required to query blackboard")
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	q := BlackboardQuery{
		Kind:       req.Kind,
		Domain:     req.Domain,
		Status:     req.Status,
		FilePrefix: req.FilePrefix,
		SinceSeq:   req.SinceSeq,
		Limit:      req.Limit,
	}
	if err := validateBlackboardQueryFilters(q); err != nil {
		return nil, err
	}

	ls.mu.RLock()
	depth := ls.depth
	parentSwarmID := ""
	if ls.state.Lineage != nil {
		parentSwarmID = ls.state.Lineage.ParentSwarmID
	}
	wsURIs := slices.Clone(ls.state.WorkspaceURIs)
	var seeded []BlackboardEntry
	if len(ls.state.SeededBlackboard) > 0 {
		seeded = make([]BlackboardEntry, len(ls.state.SeededBlackboard))
		for i, e := range ls.state.SeededBlackboard {
			seeded[i] = cloneBlackboardEntry(e)
		}
	}
	ls.mu.RUnlock()

	includeAncestors := depth > 0
	if req.IncludeAncestors != nil {
		includeAncestors = *req.IncludeAncestors
	}

	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return nil, err
	}
	if !includeAncestors && !req.IncludeWorkspacePeers {
		return bb.Query(q)
	}

	// Collect local ancestor liveSwarm handles lock-by-lock (ZERO nested locks!).
	var ancestorSwarms []*liveSwarm
	visited := map[string]bool{swarmID: true}
	if includeAncestors {
		curParent := parentSwarmID
		for hops := 0; curParent != "" && hops <= HardMaxRecursionDepth+2; hops++ {
			if visited[curParent] {
				break
			}
			visited[curParent] = true
			ancLS, aErr := m.getLiveShallow(curParent)
			if aErr != nil || ancLS == nil {
				break
			}
			ancestorSwarms = append(ancestorSwarms, ancLS)
			ancLS.mu.RLock()
			nextParent := ""
			if ancLS.state.Lineage != nil {
				nextParent = ancLS.state.Lineage.ParentSwarmID
			}
			ancLS.mu.RUnlock()
			curParent = nextParent
		}
	}

	// Layer order: remote seeded snapshot (if any) -> root ... parent -> child -> workspace peer entries.
	qNoLimit := q
	qNoLimit.Limit = 0
	layers := make([][]BlackboardEntry, 0, len(ancestorSwarms)+4)
	if includeAncestors && len(seeded) > 0 {
		layers = append(layers, seeded)
	}
	for i := len(ancestorSwarms) - 1; i >= 0; i-- {
		ancBB, aErr := ancestorSwarms[i].getOrInitBlackboard()
		if aErr != nil {
			return nil, fmt.Errorf("load ancestor blackboard %q: %w", ancestorSwarms[i].swarmID, aErr)
		}
		ancEntries, qErr := ancBB.Query(qNoLimit)
		if qErr != nil {
			return nil, fmt.Errorf("query ancestor blackboard %q: %w", ancestorSwarms[i].swarmID, qErr)
		}
		layers = append(layers, ancEntries)
	}
	ownEntries, qErr := bb.Query(qNoLimit)
	if qErr != nil {
		return nil, qErr
	}
	layers = append(layers, ownEntries)

	if req.IncludeWorkspacePeers {
		siblingIDs, wsNotes := m.collectWorkspacePeerBlackboardSeed(swarmID, wsURIs)
		for _, sibID := range siblingIDs {
			if visited[sibID] {
				continue
			}
			visited[sibID] = true
			sibLS, sErr := m.getLiveShallow(sibID)
			if sErr != nil || sibLS == nil || !sibLS.active.Load() {
				continue
			}
			sibBB, bErr := sibLS.getOrInitBlackboard()
			if bErr != nil || sibBB == nil {
				continue
			}
			entries := sibBB.SnapshotForKinds(BlackboardKindContract, BlackboardKindHazard, BlackboardKindInterfaceReservation)
			if len(entries) > 0 {
				layers = append(layers, entries)
			}
		}
		if len(wsNotes) > 0 {
			layers = append(layers, wsNotes)
		}
	}
	return MergeAncestorEntries(q, layers...), nil
}

// SnapshotBlackboardForChild returns cloned blackboard entries for the requested kinds
// (defaulting to contract + hazard) so Comlink v2 child dispatch can seed remote children.
func (m *Manager) SnapshotBlackboardForChild(swarmID string, kinds ...string) ([]BlackboardEntry, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if len(kinds) == 0 {
		kinds = []string{BlackboardKindContract, BlackboardKindHazard}
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return nil, err
	}
	return bb.SnapshotForKinds(kinds...), nil
}

// SeedBlackboardSnapshot installs a parent's contract/hazard blackboard snapshot onto a
// remote Comlink child swarm so QueryBlackboard(include_ancestors=true) returns ancestor
// contracts/hazards completely offline.
func (m *Manager) SeedBlackboardSnapshot(swarmID string, entries []BlackboardEntry) error {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	cloned := make([]BlackboardEntry, 0, len(entries))
	for _, e := range entries {
		normKind := strings.ToLower(strings.TrimSpace(e.Kind))
		if err := ValidateBlackboardKind(normKind); err != nil {
			return err
		}
		normStatus := strings.ToLower(strings.TrimSpace(e.Status))
		if normStatus == "" {
			normStatus = BlackboardStatusOpen
		}
		if err := ValidateBlackboardStatus(normStatus); err != nil {
			return err
		}
		cp := cloneBlackboardEntry(e)
		cp.Kind = normKind
		cp.Status = normStatus
		cloned = append(cloned, cp)
	}
	ls.mu.Lock()
	ls.state.SeededBlackboard = cloned
	ls.state.UpdatedAt = m.nowForLineage().UTC()
	ls.dirtySet.MarkMeta()
	err = ls.flushDirtyLocked()
	ls.mu.Unlock()
	return err
}

// ReceiveRemoteBlackboardPromote accepts an inbound Comlink v2 blackboard_promote write
// from an authorized active remote child swarm and appends it into parentSwarmID's blackboard.
func (m *Manager) ReceiveRemoteBlackboardPromote(parentSwarmID, childSwarmID string, entry BlackboardEntry) (*BlackboardEntry, error) {
	parentSwarmID = strings.TrimSpace(parentSwarmID)
	childSwarmID = strings.TrimSpace(childSwarmID)
	if parentSwarmID == "" || childSwarmID == "" {
		return nil, errors.New("parent_swarm_id and child_swarm_id are required")
	}
	parentLS, err := m.getLiveShallow(parentSwarmID)
	if err != nil {
		return nil, err
	}
	parentLS.mu.RLock()
	parentActive := parentLS.state.Status == SwarmStatusActive
	authorized := false
	if parentActive {
		for _, pt := range parentLS.state.Tasks {
			if pt != nil && pt.Status == TaskStatusActive &&
				(pt.DelegatedChildSwarmID == childSwarmID || slices.Contains(pt.ChildSwarmIDs, childSwarmID)) {
				authorized = true
				break
			}
		}
	}
	tracker := parentLS.treeTracker
	parentLS.mu.RUnlock()
	if !authorized {
		return nil, fmt.Errorf("unauthorized remote blackboard_promote: parent %q has no active delegated lease for child %q", parentSwarmID, childSwarmID)
	}

	entry.SwarmID = parentSwarmID
	if entry.ID != "" && !strings.HasPrefix(entry.ID, childSwarmID+":") {
		entry.ID = childSwarmID + ":" + entry.ID
	}
	if entry.SupersedesID != "" && !strings.HasPrefix(entry.SupersedesID, childSwarmID+":") {
		entry.SupersedesID = childSwarmID + ":" + entry.SupersedesID
	}
	if strings.TrimSpace(entry.Author) == "" {
		entry.Author = "remote@" + childSwarmID
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = m.nowForLineage().UTC()
	}

	parentBB, err := parentLS.getOrInitBlackboard()
	if err != nil {
		return nil, err
	}
	stored, err := parentBB.Put(entry)
	if err != nil {
		return nil, err
	}
	if tracker != nil {
		tracker.touchSubtreeActivity(parentSwarmID, stored.CreatedAt)
	}
	return &stored, nil
}

// VerifyBlackboardChain verifies the full SHA-256 hash-chain integrity of swarmID's blackboard.
func (m *Manager) VerifyBlackboardChain(swarmID string) error {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return err
	}
	return bb.VerifyChain()
}

// sortUniqueChannelNames is a deterministic helper for tests and diagnostics.
func sortUniqueChannelNames(in []string) []string {
	out := normalizeSubscriptions(in)
	sort.Strings(out)
	return out
}
