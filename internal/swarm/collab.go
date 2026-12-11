package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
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

	defaultThreadRootTTLHops           = 2
	maxThreadTTLHops                   = 6
	defaultPeerWakeCap                 = 4
	defaultPeerWakeWindow              = 60 * time.Second
	maxWitnessChallengeExchangesPerGen = 1
)

func normalizeChannelName(raw string) string {
	s := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(raw)), "#")
	if s == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == ':' || r == '.' || r == '/' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-:/")
	if len(out) > 96 {
		return out[:96]
	}
	return out
}

func normalizeThreadID(raw string) string { return sanitizeName(raw) }

// NormalizeBoardIntent maps canonical and forgiving alias board intents
// (status->fyi, handoff->contract, question->request_reply, blocker->critique)
// onto the canonical Two-Plane Board intent taxonomy.
func NormalizeBoardIntent(raw string) (string, error) {
	switch intent := strings.ToLower(strings.TrimSpace(raw)); intent {
	case "", BoardIntentFYI, BoardIntentContract, BoardIntentRequestReply, BoardIntentCritique:
		return intent, nil
	case "status":
		return BoardIntentFYI, nil
	case "handoff":
		return BoardIntentContract, nil
	case "question":
		return BoardIntentRequestReply, nil
	case "blocker":
		return BoardIntentCritique, nil
	default:
		return "", fmt.Errorf("invalid board intent %q (want fyi, contract, request_reply, critique, or alias status, handoff, question, blocker)", raw)
	}
}

func validateBoardIntent(raw string) (string, error) {
	return NormalizeBoardIntent(raw)
}

func entryMetaField(direct, metaKey string, meta map[string]string, norm func(string) string) string {
	if v := norm(direct); v != "" {
		return v
	}
	return norm(meta[metaKey])
}

func entryChannel(e BoardEntry) string {
	return entryMetaField(e.Channel, "channel", e.Meta, normalizeChannelName)
}
func entryThreadID(e BoardEntry) string {
	return entryMetaField(e.ThreadID, "thread_id", e.Meta, normalizeThreadID)
}
func entryIntent(e BoardEntry) string {
	return entryMetaField(e.Intent, "intent", e.Meta, func(s string) string { return strings.ToLower(strings.TrimSpace(s)) })
}

func entryTTLHops(e BoardEntry) (int, bool) {
	if e.TTLHops > 0 {
		return e.TTLHops, true
	}
	if raw := strings.TrimSpace(e.Meta["ttl_hops"]); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			return parsed, true
		}
	}
	if entryThreadID(e) != "" || entryIntent(e) != "" {
		return e.TTLHops, true
	}
	return 0, false
}

func isSilentEntry(e BoardEntry) bool { return e.Meta != nil && e.Meta["silent"] == "true" }

func defaultMemberSubscriptions(extra ...string) []string {
	return normalizeSubscriptions(append([]string{DefaultChannelContracts, DefaultChannelHazards}, extra...))
}

func normalizeSubscriptions(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		if norm := normalizeChannelName(s); norm != "" {
			if _, dup := seen[norm]; !dup {
				seen[norm] = struct{}{}
				out = append(out, norm)
			}
		}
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
	return ch == DefaultChannelContracts || ch == DefaultChannelHazards ||
		slices.ContainsFunc(mem.Subscriptions, func(sub string) bool { return normalizeChannelName(sub) == ch })
}

func (ls *liveSwarm) addMemberSubscriptionsLocked(mem *MemberRecord, channels ...string) bool {
	if mem == nil {
		return false
	}
	norm := normalizeSubscriptions(append(append([]string{DefaultChannelContracts, DefaultChannelHazards}, mem.Subscriptions...), channels...))
	if slices.Equal(mem.Subscriptions, norm) {
		return false
	}
	mem.Subscriptions = norm
	ls.dirtySet.MarkMember(mem.Name)
	return true
}

func isTerminalTaskStatus(status string) bool {
	return status == TaskStatusAccepted || status == TaskStatusIncomplete || status == TaskStatusBlocked
}

func taskRefsName(t *TaskRecord, target string) bool {
	return slices.ContainsFunc(t.PendingDeps, func(d PendingTaskDep) bool { return d.TaskName == target }) ||
		slices.ContainsFunc(t.ContextRefs, func(c ContextRef) bool { return c.TaskName == target })
}

func (ls *liveSwarm) syncTaskSubscriptionsOnClaimLocked(rec *TaskRecord, assignee string, witnesses []string) {
	if rec == nil || ls == nil || ls.state == nil {
		return
	}
	taskCh, witnessCh := "task:"+rec.Name, "witness:"+rec.Name
	if am := ls.state.Members[assignee]; am != nil && am.State != MemberStateKilled {
		chs := []string{taskCh}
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

func (ls *liveSwarm) pruneTaskSubscriptionsLocked(taskName string) {
	if ls == nil || ls.state == nil || taskName == "" {
		return
	}
	taskCh, witnessCh := "task:"+taskName, "witness:"+taskName
	stillTask, stillWit := make(map[string]bool), make(map[string]bool)
	for _, t := range ls.state.Tasks {
		if t == nil || isTerminalTaskStatus(t.Status) {
			continue
		}
		if t.Name == taskName {
			if t.Assignee != "" {
				stillTask[t.Assignee] = true
			}
			for _, wn := range t.RequiredWitnesses {
				stillTask[wn], stillWit[wn] = true, true
			}
		} else if taskRefsName(t, taskName) && t.Assignee != "" {
			stillTask[t.Assignee] = true
		}
	}
	for _, mem := range ls.state.Members {
		if mem == nil || len(mem.Subscriptions) == 0 {
			continue
		}
		kept := slices.DeleteFunc(slices.Clone(mem.Subscriptions), func(sub string) bool {
			norm := normalizeChannelName(sub)
			return (norm == taskCh && !stillTask[mem.Name]) || (norm == witnessCh && !stillWit[mem.Name])
		})
		if len(kept) != len(mem.Subscriptions) {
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
	defer ls.mu.Unlock()
	mem := ls.state.Members[caller]
	if mem == nil || mem.State == MemberStateKilled {
		return nil, fmt.Errorf("member @%s is not active", caller)
	}
	if ls.addMemberSubscriptionsLocked(mem, channels...) {
		_ = ls.flushDirtyLocked()
	}
	return cloneMember(mem), nil
}

func (ls *liveSwarm) isEntryRelevantLocked(mem *MemberRecord, e BoardEntry) bool {
	if mem == nil || mem.State == MemberStateKilled || e.Author == mem.Name {
		return false
	}
	ch := entryChannel(e)
	if isSilentEntry(e) {
		return ch != "" && ls.memberSubscribedLocked(mem, ch)
	}
	if mem.Name == RoleCoordinator || slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all") ||
		(ch != "" && ls.memberSubscribedLocked(mem, ch)) {
		return true
	}
	if e.TaskName != "" {
		if t := ls.state.Tasks[e.TaskName]; t != nil && (t.Assignee == mem.Name || slices.Contains(t.RequiredWitnesses, mem.Name)) {
			return true
		}
		for _, t := range ls.state.Tasks {
			if t != nil && !isTerminalTaskStatus(t.Status) &&
				(t.Assignee == mem.Name || slices.Contains(t.RequiredWitnesses, mem.Name)) && taskRefsName(t, e.TaskName) {
				return true
			}
		}
	}
	ac := ls.state.Accords[e.AccordGateID]
	return e.AccordGateID != "" && ac != nil && slices.Contains(ac.Voters, mem.Name)
}

func (ls *liveSwarm) advanceRelevantBoardSeqLocked(e BoardEntry) bool {
	if ls == nil || ls.state == nil || e.Seq == 0 {
		return false
	}
	anyAdvanced := false
	for _, mem := range ls.state.Members {
		if mem != nil && mem.State != MemberStateKilled && ls.isEntryRelevantLocked(mem, e) && e.Seq > mem.RelevantBoardSeq {
			mem.RelevantBoardSeq = e.Seq
			ls.dirtySet.MarkMember(mem.Name)
			anyAdvanced = true
		}
	}
	return anyAdvanced
}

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
	nm := struct {
		ConversationID   string      `json:"c"`
		AnyUnread        bool        `json:"u"`
		AnyPendingAction bool        `json:"pa"`
		Swarms           []normEntry `json:"sw"`
	}{meta.ConversationID, meta.AnyUnread, meta.AnyPendingAction, make([]normEntry, len(meta.Swarms))}
	for i, e := range meta.Swarms {
		nm.Swarms[i] = normEntry{
			e.SwarmID, e.MemberName, e.Role, e.Status, e.Depth, e.ParentSwarmID,
			e.RelevantBoardSeq, e.BoardSeq > 0, e.LastSeenSeq, e.HasPendingAction,
		}
	}
	raw, _ := json.Marshal(nm)
	return string(raw)
}

func clampTTLHops(v int) int { return min(maxThreadTTLHops, max(0, v)) }

func (ls *liveSwarm) hydrateThreadTTLLocked(threadID string) (int, bool) {
	if ls.sqlState != nil {
		if entries, err := ls.sqlState.QueryBoard(BoardPageQuery{ThreadID: threadID, Tail: true, Limit: 1}); err == nil && len(entries) > 0 {
			return entryTTLHops(entries[len(entries)-1])
		}
	}
	if entries, err := ls.readBoardLocked(); err == nil {
		for i := len(entries) - 1; i >= 0; i-- {
			if entryThreadID(entries[i]) == threadID {
				return entryTTLHops(entries[i])
			}
		}
	}
	return 0, false
}

func (ls *liveSwarm) resolveThreadTTLLocked(threadID string, reqTTL *int, explicitSilent bool, intent string) (effectiveTTL int, recordTTL bool, downgradeSilent bool) {
	if ls.threadTTL == nil && threadID != "" {
		ls.threadTTL = make(map[string]int)
	}
	if explicitSilent {
		if threadID != "" {
			ls.threadTTL[threadID] = 0
		}
		return 0, threadID != "" || reqTTL != nil || intent != "", true
	}
	if threadID != "" {
		prevTTL, exists := ls.threadTTL[threadID]
		if !exists {
			prevTTL, exists = ls.hydrateThreadTTLLocked(threadID)
		}
		if exists {
			effectiveTTL = max(0, prevTTL-1)
			if reqTTL != nil {
				effectiveTTL = min(clampTTLHops(*reqTTL), effectiveTTL)
			}
		} else if reqTTL != nil {
			effectiveTTL = clampTTLHops(*reqTTL)
		} else {
			effectiveTTL = defaultThreadRootTTLHops
		}
		ls.threadTTL[threadID] = effectiveTTL
		return effectiveTTL, true, effectiveTTL == 0
	}
	if reqTTL != nil {
		effectiveTTL = clampTTLHops(*reqTTL)
		return effectiveTTL, true, effectiveTTL == 0
	}
	return defaultThreadRootTTLHops, intent != "", false
}

func (ls *liveSwarm) allowPeerWakeLocked(sender, recipient string, now time.Time) bool {
	if sender == RoleCoordinator || sender == "" || recipient == "" {
		return true
	}
	capCount, window := defaultPeerWakeCap, defaultPeerWakeWindow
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
	key, cutoff := sender+"->"+recipient, now.Add(-window)
	kept := slices.DeleteFunc(ls.peerWakeLog[key], func(ts time.Time) bool { return !ts.After(cutoff) })
	if len(kept) >= capCount {
		ls.peerWakeLog[key] = kept
		return false
	}
	ls.peerWakeLog[key] = append(kept, now)
	return true
}

// SetPeerWakeRateLimitForTests overrides the per-(sender, recipient) peer chat wake rate cap for tests.
func (m *Manager) SetPeerWakeRateLimitForTests(maxWakes int, window time.Duration) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.peerWakeCap, m.peerWakeWindow = maxWakes, window
	m.mu.Unlock()
}

func normalizeContextRefs(in []ContextRef) []ContextRef {
	var out []ContextRef
	for _, cr := range in {
		clean := ContextRef{
			TaskName: sanitizeName(cr.TaskName), Slot: sanitizeName(cr.Slot),
			BlackboardID: strings.TrimSpace(cr.BlackboardID), Note: truncateText(cr.Note, 200),
		}
		if clean.TaskName != "" || clean.BlackboardID != "" {
			out = append(out, clean)
		}
	}
	return out
}

// ResolvedContextRef holds the latest SHA-256 digest & summary for one non-blocking ContextRef.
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
		item := ResolvedContextRef{TaskName: cr.TaskName, Slot: cr.Slot, BlackboardID: cr.BlackboardID, Note: cr.Note}
		if cr.TaskName != "" {
			if up := ls.state.Tasks[cr.TaskName]; up != nil {
				item.Status = up.Status
				var dig, slot string
				var ok bool
				if cr.Slot != "" {
					ref, exists := up.Artifacts[cr.Slot]
					dig, slot, ok = ref.Digest, cr.Slot, exists && ref.Digest != ""
				} else {
					dig, slot, ok = primaryTaskArtifact(up)
				}
				if ok {
					item.Slot, item.Digest, item.Resolved = slot, dig, true
					item.Summary = truncateText(nonEmpty(up.ReportSummary, up.Purpose), 160)
				}
			}
		} else if bb, err := ls.getOrInitBlackboardLocked(); err == nil && bb != nil {
			if entry, ok := bb.GetByID(cr.BlackboardID); ok {
				item.Digest, item.Status, item.Resolved = entry.EntrySHA256, entry.Status, true
				item.Summary = truncateText(fmt.Sprintf("[%s/%s] %s: %s", entry.Kind, entry.Domain, entry.Title, entry.Body), 160)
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
		var seg string
		switch {
		case r.TaskName != "" && r.Resolved:
			seg = fmt.Sprintf("task:%s(%s sha256=%s): %s", r.TaskName, nonEmpty(r.Slot, "output"), shortStr(r.Digest, 16), truncateText(r.Summary, 100))
		case r.TaskName != "":
			seg = fmt.Sprintf("task:%s(pending; subscribed)", r.TaskName)
		case r.BlackboardID != "" && r.Resolved:
			seg = fmt.Sprintf("bb:%s(sha256=%s): %s", r.BlackboardID, shortStr(r.Digest, 16), truncateText(r.Summary, 100))
		case r.BlackboardID != "":
			parts = append(parts, fmt.Sprintf("bb:%s(pending)", r.BlackboardID))
			continue
		default:
			continue
		}
		if r.Note != "" {
			seg += " [" + r.Note + "]"
		}
		parts = append(parts, seg)
	}
	if len(parts) == 0 {
		return ""
	}
	return "Context refs: " + strings.Join(parts, "; ")
}

// ResolveTaskContextRefs returns latest SHA-256 digests and summaries for taskName's ContextRefs.
func (m *Manager) ResolveTaskContextRefs(swarmID, taskName string) ([]ResolvedContextRef, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	rec := ls.state.Tasks[sanitizeName(taskName)]
	if rec == nil {
		return nil, fmt.Errorf("task %q not found", taskName)
	}
	return ls.resolveContextRefsLocked(rec), nil
}

func isFastRejectReady(t *TaskRecord) bool {
	return t != nil && t.DissentPolicy == "block_fast" && slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool {
		return r.Dissent && slices.Contains(t.RequiredWitnesses, r.Witness)
	})
}

type siblingWitnessCancel struct {
	swarmID, memberName, convID, modelEnum, taskName, dissenter string
	generation, seq                                             uint64
}

func (m *Manager) memberHasOtherInFlightWork(convID, excludeSwarmID, excludeTaskName string) bool {
	if m == nil || strings.TrimSpace(convID) == "" {
		return false
	}
	for _, cm := range m.MembershipsForConversation(convID) {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		busy := ls.state.Status == SwarmStatusActive &&
			ls.state.Members[cm.MemberName] != nil && ls.state.Members[cm.MemberName].State != MemberStateKilled &&
			slices.ContainsFunc(ls.state.TaskOrder, func(tn string) bool {
				if cm.SwarmID == excludeSwarmID && tn == excludeTaskName {
					return false
				}
				t := ls.state.Tasks[tn]
				if t == nil {
					return false
				}
				return (t.Status == TaskStatusActive && t.Assignee == cm.MemberName) ||
					((t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) &&
						slices.Contains(t.RequiredWitnesses, cm.MemberName) &&
						!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == cm.MemberName }))
			})
		ls.mu.RUnlock()
		if busy {
			return true
		}
	}
	return false
}

func (m *Manager) executeSiblingWitnessCancels(cancels []siblingWitnessCancel) {
	if m == nil {
		return
	}
	for _, cand := range cancels {
		if strings.HasPrefix(cand.convID, "comlink:") {
			if m.waker != nil && cand.seq > 0 {
				m.waker.CancelStale(cand.swarmID, cand.memberName, cand.seq)
			}
			reason := "block_fast_superseded"
			if strings.TrimSpace(cand.dissenter) != "" {
				reason = "block_fast_superseded_by:@" + strings.TrimSpace(cand.dissenter)
			}
			cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = m.cancelRemoteTask(cCtx, RemoteTaskCancelRequest{
				SwarmID:    cand.swarmID,
				MemberName: cand.memberName,
				TaskName:   cand.taskName,
				Generation: cand.generation,
				ConvID:     cand.convID,
				Dissenter:  cand.dissenter,
				Reason:     reason,
			})
			cancel()
			continue
		}
		if cand.convID == "" || activeconv.IsSyntheticConvID(cand.convID) {
			continue
		}
		if !m.memberHasOtherInFlightWork(cand.convID, cand.swarmID, cand.taskName) {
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
		if m.ls != nil {
			notice := fmt.Sprintf("[Nectere Supersede swarm=%s] Task %q (gen %d) was fast-rejected (block_fast) by @%s; your gen-%d review of %q is superseded — continue your other assigned work and skip reviewing %q (gen %d).",
				cand.swarmID, cand.taskName, cand.generation, cand.dissenter, cand.generation, cand.taskName, cand.taskName, cand.generation)
			sCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = m.ls.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{
				CascadeID: cand.convID, Prompt: notice, PlanModel: cand.modelEnum,
				ClientMessageID: fmt.Sprintf("nectere-supersede-%s-%s-g%d-%s", cand.swarmID, cand.taskName, cand.generation, cand.memberName),
			})
			cancel()
		}
	}
}

func (ls *liveSwarm) formatSplitCalibrationForWitnessLocked(rec *TaskRecord, witnessName string) string {
	if rec == nil || rec.PriorSplitCalibration == "" || !slices.Contains(rec.PriorSplitApprovers, witnessName) {
		return ""
	}
	return fmt.Sprintf(" [WITNESS CALIBRATION from prior split verdict gen %d: %s — verify every cited defect is resolved before approving]",
		rec.PriorSplitGeneration, truncateText(rec.PriorSplitCalibration, 220))
}

// PutBlackboardRequest appends one hash-chained typed blackboard record to a swarm.
type PutBlackboardRequest struct {
	SwarmID         string   `json:"swarm_id"`
	CallerConvID    string   `json:"caller_conv_id"`
	ID              string   `json:"id,omitempty"`
	Kind            string   `json:"kind"`
	Domain          string   `json:"domain"`
	Files           []string `json:"files,omitempty"`
	Title           string   `json:"title"`
	Body            string   `json:"body"`
	Status          string   `json:"status,omitempty"`
	SupersedesID    string   `json:"supersedes_id,omitempty"`
	EvidenceRef     string   `json:"evidence_ref,omitempty"`
	PromoteToParent bool     `json:"promote_to_parent,omitempty"`
	NotifyChannel   string   `json:"notify_channel,omitempty"`
}

// QueryBlackboardRequest filters blackboard entries across a swarm and its ancestor chain.
type QueryBlackboardRequest struct {
	SwarmID               string `json:"swarm_id"`
	CallerConvID          string `json:"caller_conv_id,omitempty"`
	Kind                  string `json:"kind,omitempty"`
	Domain                string `json:"domain,omitempty"`
	Status                string `json:"status,omitempty"`
	FilePrefix            string `json:"file_prefix,omitempty"`
	SinceSeq              uint64 `json:"since_seq,omitempty"`
	Limit                 int    `json:"limit,omitempty"`
	IncludeAncestors      *bool  `json:"include_ancestors,omitempty"`
	IncludeWorkspacePeers bool   `json:"include_workspace_peers,omitempty"`
}

func (ls *liveSwarm) openBlackboardLocked(sid string, stStore SwarmStateStore) (*BlackboardStore, error) {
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

func (ls *liveSwarm) getOrInitBlackboardLocked() (*BlackboardStore, error) {
	if ls == nil {
		return nil, errors.New("nil swarm")
	}
	stStore := ls.stateStore
	if stStore == nil {
		stStore = newFlatFileStateStore(ls.dir)
	}
	return ls.openBlackboardLocked(ls.swarmID, stStore)
}

func (ls *liveSwarm) getOrInitBlackboard() (*BlackboardStore, error) {
	if ls == nil {
		return nil, errors.New("nil swarm")
	}
	ls.bbMu.Lock()
	if bb := ls.blackboard; bb != nil {
		ls.bbMu.Unlock()
		return bb, nil
	}
	ls.bbMu.Unlock()
	ls.mu.Lock()
	stStore, sid := ls.ensureStateStoreLocked(), ls.swarmID
	ls.mu.Unlock()
	return ls.openBlackboardLocked(sid, stStore)
}

// SetRemoteParentPeer binds the remote Comlink parent peer number on a remote child swarm.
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

func normalizeBlackboardKindStatus(kind, status string) (string, string, error) {
	k := strings.ToLower(strings.TrimSpace(kind))
	if err := ValidateBlackboardKind(k); err != nil {
		return "", "", err
	}
	st := nonEmpty(strings.ToLower(strings.TrimSpace(status)), BlackboardStatusOpen)
	if err := ValidateBlackboardStatus(st); err != nil {
		return "", "", err
	}
	return k, st, nil
}

func hasActiveChildLeaseLocked(parentLS *liveSwarm, childSwarmID, parentTaskName string) bool {
	if parentLS.state.Status != SwarmStatusActive {
		return false
	}
	matches := func(pt *TaskRecord) bool {
		return pt != nil && pt.Status == TaskStatusActive &&
			(pt.DelegatedChildSwarmID == childSwarmID || slices.Contains(pt.ChildSwarmIDs, childSwarmID))
	}
	if parentTaskName != "" && matches(parentLS.state.Tasks[parentTaskName]) {
		return true
	}
	for _, pt := range parentLS.state.Tasks {
		if matches(pt) {
			return true
		}
	}
	return false
}

func (m *Manager) resolvePromoteTarget(depth int, parentSwarmID, parentTaskName, swarmID, remoteParentPeer string) (*liveSwarm, FederationRawHookDispatcher, bool, error) {
	if depth == 0 || parentSwarmID == "" {
		return nil, nil, false, nil
	}
	if strings.TrimSpace(remoteParentPeer) == "" {
		if pLS, err := m.getLiveShallow(parentSwarmID); err == nil && pLS != nil {
			pLS.mu.RLock()
			authorized := hasActiveChildLeaseLocked(pLS, swarmID, parentTaskName)
			pLS.mu.RUnlock()
			if !authorized {
				return nil, nil, false, fmt.Errorf("promote_to_parent unauthorized: parent swarm %q has no active delegated task lease for child %q", parentSwarmID, swarmID)
			}
			return pLS, nil, true, nil
		}
	}
	rd := m.getFederationRawDispatcher()
	if rd == nil || strings.TrimSpace(remoteParentPeer) == "" {
		return nil, nil, false, ErrRemoteParentUnsupported
	}
	return nil, rd, true, nil
}

// PutBlackboardEntry appends a hash-chained entry to the swarm's typed blackboard.
// At depth=0 (root swarm without a parent), PromoteToParent emits a soft warning and
// stores the entry locally rather than failing the request.
func (m *Manager) PutBlackboardEntry(ctx context.Context, req PutBlackboardRequest) (*BlackboardEntry, error) {
	stored, _, err := m.PutBlackboardEntryWithWarnings(ctx, req)
	return stored, err
}

// PutBlackboardEntryWithWarnings appends a hash-chained blackboard entry and returns any
// non-fatal ergonomics warnings (such as promote_to_parent ignored at depth=0).
func (m *Manager) PutBlackboardEntryWithWarnings(ctx context.Context, req PutBlackboardRequest) (*BlackboardEntry, []string, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if strings.TrimSpace(req.Title) == "" {
		return nil, nil, errors.New("blackboard entry title is required")
	}
	kind, status, err := normalizeBlackboardKindStatus(req.Kind, req.Status)
	if err != nil {
		return nil, nil, err
	}

	ls.mu.RLock()
	swarmID, depth, tracker := ls.state.SwarmID, ls.depth, ls.treeTracker
	var parentSwarmID, parentTaskName, remoteParentPeer string
	if ls.state.Lineage != nil {
		parentSwarmID, parentTaskName, remoteParentPeer = ls.state.Lineage.ParentSwarmID, ls.state.Lineage.ParentTaskName, ls.state.Lineage.RemoteParentPeer
	}
	ls.mu.RUnlock()

	var localParentLS *liveSwarm
	var rawFedDisp FederationRawHookDispatcher
	var canPromote bool
	var warnings []string
	if req.PromoteToParent {
		localParentLS, rawFedDisp, canPromote, err = m.resolvePromoteTarget(depth, parentSwarmID, parentTaskName, swarmID, remoteParentPeer)
		if err != nil {
			return nil, nil, err
		}
		if !canPromote {
			warn := fmt.Sprintf("soft-warn: promote_to_parent ignored at depth=0 (swarm %q has no parent); entry stored locally", swarmID)
			warnings = append(warnings, warn)
			log.Printf("[swarm] %s", warn)
		}
	}

	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return nil, nil, err
	}
	stored, err := bb.Put(BlackboardEntry{
		SwarmID: swarmID, ID: req.ID, Kind: kind, Domain: strings.TrimSpace(req.Domain), Files: req.Files,
		Title: strings.TrimSpace(req.Title), Body: req.Body, Status: status,
		SupersedesID: strings.TrimSpace(req.SupersedesID), EvidenceRef: strings.TrimSpace(req.EvidenceRef),
		Author: caller, CreatedAt: m.nowForLineage().UTC(),
	})
	if err != nil {
		return nil, nil, err
	}
	if tracker != nil {
		tracker.touchSubtreeActivity(swarmID, stored.CreatedAt)
	}

	if err := m.promoteBlackboardToParent(ctx, canPromote, swarmID, parentSwarmID, remoteParentPeer, caller, stored, localParentLS, rawFedDisp, tracker); err != nil {
		return &stored, warnings, err
	}
	if notifyCh := normalizeChannelName(req.NotifyChannel); notifyCh != "" {
		m.postBlackboardNotify(ls, caller, notifyCh, stored)
	}
	return &stored, warnings, nil
}

func (m *Manager) postBlackboardNotify(ls *liveSwarm, caller, notifyCh string, stored BlackboardEntry) {
	ls.mu.Lock()
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind: BoardKindChat, Action: "blackboard_put", Author: caller, Channel: notifyCh, Intent: BoardIntentContract,
		Text:   fmt.Sprintf("[bb:%s %s/%s] %s", stored.ID, stored.Kind, nonEmpty(stored.Domain, "general"), stored.Title),
		Digest: stored.EntrySHA256,
		Meta: map[string]string{
			"silent": "true", "blackboard_id": stored.ID, "bb_kind": stored.Kind, "bb_domain": stored.Domain, "bb_status": stored.Status,
		},
	})
	_ = ls.flushDirtyLocked()
	ls.mu.Unlock()
	m.scheduleActiveConvsSync()
}

func (m *Manager) promoteBlackboardToParent(ctx context.Context, doPromote bool, swarmID, parentSwarmID, remoteParentPeer, caller string, stored BlackboardEntry, localParentLS *liveSwarm, rawFedDisp FederationRawHookDispatcher, tracker *rootTreeTracker) error {
	if !doPromote {
		return nil
	}
	promotedSupersedes := ""
	if stored.SupersedesID != "" {
		promotedSupersedes = swarmID + ":" + stored.SupersedesID
	}
	promoted := BlackboardEntry{
		SwarmID: parentSwarmID, ID: swarmID + ":" + stored.ID, Kind: stored.Kind, Domain: stored.Domain,
		Files: slices.Clone(stored.Files), Title: stored.Title, Body: stored.Body, Status: stored.Status,
		SupersedesID: promotedSupersedes, EvidenceRef: stored.EvidenceRef, Author: caller + "@" + swarmID, CreatedAt: stored.CreatedAt,
	}
	if localParentLS != nil {
		parentBB, err := localParentLS.getOrInitBlackboard()
		if err != nil {
			return fmt.Errorf("open parent blackboard %q: %w", parentSwarmID, err)
		}
		if _, err := parentBB.Put(promoted); err != nil {
			return fmt.Errorf("promote blackboard entry to parent %q: %w", parentSwarmID, err)
		}
		if tracker != nil {
			tracker.touchSubtreeActivity(parentSwarmID, stored.CreatedAt)
		}
		return nil
	}
	if rawFedDisp == nil {
		return nil
	}
	raw, err := json.Marshal(promoted)
	if err != nil {
		return fmt.Errorf("marshal promoted blackboard entry: %w", err)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := rawFedDisp.PromoteBlackboardRaw(ctx, remoteParentPeer, parentSwarmID, raw); err != nil {
		if errors.Is(err, ErrRemoteParentUnsupported) || strings.Contains(strings.ToLower(err.Error()), "v1") {
			return fmt.Errorf("%w: %v", ErrRemoteParentUnsupported, err)
		}
		return fmt.Errorf("remote blackboard_promote to parent %q: %w", parentSwarmID, err)
	}
	return nil
}

// QueryBlackboard queries blackboard entries across a swarm and optional ancestor/peer layers.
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
	q := BlackboardQuery{Kind: req.Kind, Domain: req.Domain, Status: req.Status, FilePrefix: req.FilePrefix, SinceSeq: req.SinceSeq, Limit: req.Limit}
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
	for _, e := range ls.state.SeededBlackboard {
		seeded = append(seeded, cloneBlackboardEntry(e))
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
	layers, err := m.collectBlackboardLayers(swarmID, parentSwarmID, bb, includeAncestors, req.IncludeWorkspacePeers, seeded, wsURIs, q)
	if err != nil {
		return nil, err
	}
	return MergeAncestorEntries(q, layers...), nil
}

func (m *Manager) collectBlackboardLayers(swarmID, parentSwarmID string, ownBB *BlackboardStore, includeAncestors, includePeers bool, seeded []BlackboardEntry, wsURIs []string, q BlackboardQuery) ([][]BlackboardEntry, error) {
	qNoLimit := q
	qNoLimit.Limit = 0
	var ancestorSwarms []*liveSwarm
	visited := map[string]bool{swarmID: true}
	if includeAncestors {
		for curParent, hops := parentSwarmID, 0; curParent != "" && hops <= HardMaxRecursionDepth+2 && !visited[curParent]; hops++ {
			visited[curParent] = true
			ancLS, aErr := m.getLiveShallow(curParent)
			if aErr != nil || ancLS == nil {
				break
			}
			ancestorSwarms = append(ancestorSwarms, ancLS)
			ancLS.mu.RLock()
			curParent = ""
			if ancLS.state.Lineage != nil {
				curParent = ancLS.state.Lineage.ParentSwarmID
			}
			ancLS.mu.RUnlock()
		}
	}
	layers := make([][]BlackboardEntry, 0, len(ancestorSwarms)+4)
	if includeAncestors && len(seeded) > 0 {
		layers = append(layers, seeded)
	}
	for i := len(ancestorSwarms) - 1; i >= 0; i-- {
		ancBB, err := ancestorSwarms[i].getOrInitBlackboard()
		if err != nil {
			return nil, fmt.Errorf("load ancestor blackboard %q: %w", ancestorSwarms[i].swarmID, err)
		}
		ancEntries, err := ancBB.Query(qNoLimit)
		if err != nil {
			return nil, fmt.Errorf("query ancestor blackboard %q: %w", ancestorSwarms[i].swarmID, err)
		}
		layers = append(layers, ancEntries)
	}
	ownEntries, err := ownBB.Query(qNoLimit)
	if err != nil {
		return nil, err
	}
	layers = append(layers, ownEntries)
	if includePeers {
		siblingIDs, wsNotes := m.collectWorkspacePeerBlackboardSeed(swarmID, wsURIs)
		for _, sibID := range siblingIDs {
			if visited[sibID] {
				continue
			}
			visited[sibID] = true
			if sibLS, err := m.getLiveShallow(sibID); err == nil && sibLS != nil && sibLS.active.Load() {
				if sibBB, err := sibLS.getOrInitBlackboard(); err == nil && sibBB != nil {
					if entries := sibBB.SnapshotForKinds(BlackboardKindContract, BlackboardKindHazard, BlackboardKindInterfaceReservation); len(entries) > 0 {
						layers = append(layers, entries)
					}
				}
			}
		}
		if len(wsNotes) > 0 {
			layers = append(layers, wsNotes)
		}
	}
	return layers, nil
}

// SnapshotBlackboardForChild returns cloned blackboard entries for the requested kinds.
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

// SeedBlackboardSnapshot installs a parent's contract/hazard blackboard snapshot onto a remote child.
func (m *Manager) SeedBlackboardSnapshot(swarmID string, entries []BlackboardEntry) error {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	cloned := make([]BlackboardEntry, 0, len(entries))
	for _, e := range entries {
		normKind, normStatus, err := normalizeBlackboardKindStatus(e.Kind, e.Status)
		if err != nil {
			return err
		}
		cp := cloneBlackboardEntry(e)
		cp.Kind, cp.Status = normKind, normStatus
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

// ReceiveRemoteBlackboardPromote accepts an inbound Comlink v2 blackboard_promote write from an authorized child.
func (m *Manager) ReceiveRemoteBlackboardPromote(parentSwarmID, childSwarmID string, entry BlackboardEntry) (*BlackboardEntry, error) {
	parentSwarmID, childSwarmID = strings.TrimSpace(parentSwarmID), strings.TrimSpace(childSwarmID)
	if parentSwarmID == "" || childSwarmID == "" {
		return nil, errors.New("parent_swarm_id and child_swarm_id are required")
	}
	parentLS, err := m.getLiveShallow(parentSwarmID)
	if err != nil {
		return nil, err
	}
	parentLS.mu.RLock()
	authorized, tracker := hasActiveChildLeaseLocked(parentLS, childSwarmID, ""), parentLS.treeTracker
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
	entry.Author = nonEmpty(strings.TrimSpace(entry.Author), "remote@"+childSwarmID)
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

func sortUniqueChannelNames(in []string) []string {
	out := normalizeSubscriptions(in)
	slices.Sort(out)
	return out
}

// TaskArtifactDigestWithDiagnostic resolves taskName's artifact digest and slot like
// TaskArtifactDigest, returning an enriched miss error carrying task.Status, Gen,
// and available_slots when the task or requested slot has no reported artifact.
func (m *Manager) TaskArtifactDigestWithDiagnostic(swarmID, taskName, slot string) (digest string, resolvedSlot string, err error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", "", err
	}
	cleanTask := sanitizeName(taskName)
	cleanSlot := sanitizeName(slot)
	if err := m.lockHydrated(ls); err != nil {
		return "", "", err
	}
	defer ls.mu.Unlock()

	t := ls.state.Tasks[cleanTask]
	if t == nil {
		t = ls.state.Tasks[strings.TrimSpace(taskName)]
	}
	if t == nil {
		return "", "", fmt.Errorf("no reported artifact found for task %q in swarm %q (task_status=not_found)", taskName, swarmID)
	}

	availSlots := make([]string, 0, len(t.Artifacts))
	for k, ref := range t.Artifacts {
		if ref.Digest != "" {
			availSlots = append(availSlots, k)
		}
	}
	slices.Sort(availSlots)

	if cleanSlot != "" {
		if ref, exists := t.Artifacts[cleanSlot]; exists && ref.Digest != "" {
			return ref.Digest, cleanSlot, nil
		}
		return "", "", fmt.Errorf("no reported artifact found for task %q slot %q (status=%s, gen=%d, available_slots=%v)",
			t.Name, cleanSlot, t.Status, t.Generation, availSlots)
	}
	if dig, sl, ok := primaryTaskArtifact(t); ok {
		return dig, sl, nil
	}
	return "", "", fmt.Errorf("no reported artifact found for task %q (status=%s, gen=%d, available_slots=%v)",
		t.Name, t.Status, t.Generation, availSlots)
}

// TaskArtifactMissError builds an enriched diagnostic error for nex_artifact_read misses
// when an artifact or slot is unavailable on taskName.
func (m *Manager) TaskArtifactMissError(swarmID, taskName, slot string) error {
	_, _, err := m.TaskArtifactDigestWithDiagnostic(swarmID, taskName, slot)
	if err != nil {
		return err
	}
	if strings.TrimSpace(slot) != "" {
		return fmt.Errorf("no reported artifact found for task %q slot %q", taskName, slot)
	}
	return fmt.Errorf("no reported artifact found for task %q", taskName)
}
