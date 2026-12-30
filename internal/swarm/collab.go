package swarm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration/boardpolicy"
	"log"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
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

func normalizeChannelName(raw string) string { return collaboration.NormalizeChannelName(raw) }

func normalizeThreadID(raw string) string { return collaboration.NormalizeThreadID(raw) }

// NormalizeBoardIntent maps canonical and forgiving alias board intents
// (status->fyi, handoff->contract, question->request_reply, blocker->critique)
// onto the canonical Two-Plane Board intent taxonomy.
func NormalizeBoardIntent(raw string) (string, error) { return collaboration.NormalizeBoardIntent(raw) }

func validateBoardIntent(raw string) (string, error) {
	return NormalizeBoardIntent(raw)
}

func entryMetaField(direct, metaKey string, meta map[string]string, norm func(string) string) string {
	return collaboration.EntryMetaField(direct, metaKey, meta, norm)
}

func entryChannel(e BoardEntry) string  { return collaboration.EntryChannel(e) }
func entryThreadID(e BoardEntry) string { return collaboration.EntryThreadID(e) }
func entryIntent(e BoardEntry) string   { return collaboration.EntryIntent(e) }

func entryTTLHops(e BoardEntry) (int, bool) { return collaboration.EntryTTLHops(e) }

func isSilentEntry(e BoardEntry) bool { return collaboration.IsSilentEntry(e) }

func defaultMemberSubscriptions(extra ...string) []string {
	return collaboration.DefaultMemberSubscriptions(extra...)
}

func normalizeSubscriptions(in []string) []string { return collaboration.NormalizeSubscriptions(in) }

func (ls *liveSwarm) memberSubscribedLocked(mem *MemberRecord, channel string) bool {
	return boardpolicy.MemberSubscribed(mem, channel)
}

func (ls *liveSwarm) addMemberSubscriptionsLocked(mem *MemberRecord, channels ...string) bool {
	changed := ls.aggregate.AddSubscriptions(mem.Name, channels...)
	if changed {
		ls.dirtySet.MarkMember(mem.Name)
	}
	return changed
}

func isTerminalTaskStatus(status string) bool { return collaboration.IsTerminalTaskStatus(status) }

func taskRefsName(t *TaskRecord, target string) bool { return collaboration.TaskRefsName(t, target) }

func (ls *liveSwarm) syncTaskSubscriptionsOnClaimLocked(rec *TaskRecord, assignee string, witnesses []string) {
	if ls == nil {
		return
	}
	for _, name := range ls.aggregate.SyncClaimSubscriptions(rec, assignee, witnesses) {
		ls.dirtySet.MarkMember(name)
	}
}

func (ls *liveSwarm) pruneTaskSubscriptionsLocked(taskName string) {
	if ls == nil {
		return
	}
	for _, name := range ls.aggregate.PruneTaskSubscriptions(taskName) {
		ls.dirtySet.MarkMember(name)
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
	mem := ls.aggregate.Member(caller)
	if mem == nil || mem.State == MemberStateKilled {
		return nil, fmt.Errorf("member @%s is not active", caller)
	}
	if ls.addMemberSubscriptionsLocked(mem, channels...) {
		_ = ls.flushDirtyLocked()
	}
	return ls.aggregate.Member(caller), nil
}

func (ls *liveSwarm) isEntryRelevantLocked(mem *MemberRecord, e BoardEntry) bool {
	return ls.aggregate.RelevantToMember(mem, e)
}

func (ls *liveSwarm) advanceRelevantBoardSeqLocked(e BoardEntry) bool {
	if ls == nil {
		return false
	}
	changed := ls.aggregate.AdvanceRelevantBoardSeq(e)
	for _, name := range changed {
		ls.dirtySet.MarkMember(name)
	}
	return len(changed) > 0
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

func clampTTLHops(v int) int { return collaboration.ClampTTLHops(v) }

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
	d := ls.discussionLocked()
	prev, exists := d.ThreadTTL(threadID)
	if !exists && threadID != "" && !explicitSilent {
		prev, exists = ls.hydrateThreadTTLLocked(threadID)
	}
	return d.ResolveThreadTTL(threadID, reqTTL, explicitSilent, intent, prev, exists)
}

func (m *Manager) allowPeerWakeLocked(ls *liveSwarm, sender, recipient string, now time.Time) bool {
	capCount, window := defaultPeerWakeCap, defaultPeerWakeWindow
	if m != nil {
		if m.peerWakeCap > 0 {
			capCount = m.peerWakeCap
		}
		if m.peerWakeWindow > 0 {
			window = m.peerWakeWindow
		}
	}
	return ls.discussionLocked().AllowPeerWake(sender, recipient, now, capCount, window)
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
	return collaboration.NormalizeContextRefs(in)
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
	if ls == nil || !ls.aggregate.Hydrated() || rec == nil || len(rec.ContextRefs) == 0 {
		return nil
	}
	out := make([]ResolvedContextRef, 0, len(rec.ContextRefs))
	for _, cr := range rec.ContextRefs {
		item := ResolvedContextRef{TaskName: cr.TaskName, Slot: cr.Slot, BlackboardID: cr.BlackboardID, Note: cr.Note}
		if cr.TaskName != "" {
			if up := ls.aggregate.Task(cr.TaskName); up != nil {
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
	rec := ls.aggregate.Task(sanitizeName(taskName))
	if rec == nil {
		return nil, fmt.Errorf("task %q not found", taskName)
	}
	return ls.resolveContextRefsLocked(rec), nil
}

func isFastRejectReady(t *TaskRecord) bool {
	return reviewpolicy.FastRejectReady(t)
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
		busy := ls.aggregate.Status() == SwarmStatusActive &&
			ls.aggregate.Member(cm.MemberName) != nil && ls.aggregate.Member(cm.MemberName).State != MemberStateKilled &&
			slices.ContainsFunc(ls.aggregate.TaskOrder(), func(tn string) bool {
				if cm.SwarmID == excludeSwarmID && tn == excludeTaskName {
					return false
				}
				t := ls.aggregate.Task(tn)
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
			if !m.allowSiblingWitnessSupersedeSend(cand) {
				if m.waker != nil && cand.seq > 0 {
					m.waker.CancelStale(cand.swarmID, cand.memberName, cand.seq)
				}
				log.Printf("[swarm] skipping sibling witness supersede message for ineligible member @%s on %s/%s (gen %d)", cand.memberName, cand.swarmID, cand.taskName, cand.generation)
				continue
			}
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

func (m *Manager) allowSiblingWitnessSupersedeSend(cand siblingWitnessCancel) bool {
	if m == nil {
		return false
	}
	ls, err := m.getLiveShallow(cand.swarmID)
	if err != nil || ls == nil {
		return false
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() {
		return false
	}
	mem := ls.aggregate.Member(cand.memberName)
	task := ls.aggregate.Task(cand.taskName)
	if mem == nil || mem.State == MemberStateKilled || task == nil {
		return false
	}
	if cand.convID != "" && mem.ConversationID != "" && mem.ConversationID != cand.convID {
		return false
	}
	if !ls.reviewEligibilityLocked(mem, task).Allowed {
		return false
	}
	if mem.Role != RoleVerifier && !ls.eligibilityForTaskLocked(mem, task).Allowed {
		return false
	}
	if staleEnum := strings.TrimSpace(cand.modelEnum); staleEnum != "" && !strings.EqualFold(staleEnum, strings.TrimSpace(mem.ModelEnum)) {
		staleMem := memberWithModelOverride(mem, staleEnum, "", "", "")
		if !ls.reviewEligibilityLocked(staleMem, task).Allowed {
			return false
		}
		if mem.Role != RoleVerifier && !ls.eligibilityForTaskLocked(staleMem, task).Allowed {
			return false
		}
	}
	return true
}

func (ls *liveSwarm) formatSplitCalibrationForWitnessLocked(rec *TaskRecord, witnessName string) string {
	if rec == nil || rec.PriorSplitCalibration == "" || !slices.Contains(rec.PriorSplitApprovers, witnessName) {
		return ""
	}
	return fmt.Sprintf(" [WITNESS CALIBRATION from prior split verdict gen %d: %s — verify every cited defect is resolved before approving]",
		rec.PriorSplitGeneration, truncateText(rec.PriorSplitCalibration, 512))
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
	Signed          bool     `json:"signed,omitempty"`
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
	ls.aggregate.SetRemoteParent(strings.TrimSpace(peer), ls.depth)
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
	if parentLS.aggregate.Status() != SwarmStatusActive {
		return false
	}
	matches := func(pt *TaskRecord) bool {
		return pt != nil && pt.Status == TaskStatusActive &&
			(pt.DelegatedChildSwarmID == childSwarmID || slices.Contains(pt.ChildSwarmIDs, childSwarmID))
	}
	if parentTaskName != "" && matches(parentLS.aggregate.Task(parentTaskName)) {
		return true
	}
	for _, pt := range parentLS.aggregate.Tasks() {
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

// VerifyBlackboardEntrySignature verifies an entry's Ed25519 signature against pub.
func VerifyBlackboardEntrySignature(entry BlackboardEntry, pub nex.Public) error {
	return collaboration.VerifyBlackboardEntrySignature(entry, pub)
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
	swarmID, depth, tracker := ls.aggregate.SwarmID(), ls.depth, ls.treeTracker
	var parentSwarmID, parentTaskName, remoteParentPeer string
	if ls.aggregate.Lineage() != nil {
		parentSwarmID, parentTaskName, remoteParentPeer = ls.aggregate.Lineage().ParentSwarmID, ls.aggregate.Lineage().ParentTaskName, ls.aggregate.Lineage().RemoteParentPeer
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
		}
	}

	ls.mu.RLock()
	delivery, err := ls.coordinateLocked(ls.mu.RLocker(), localCommand{Op: "blackboard_put", From: caller, Request: req}, req.CallerConvID, nil)
	ls.mu.RUnlock()
	if err != nil {
		return nil, nil, err
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return nil, nil, err
	}
	var normFiles []string
	for _, f := range req.Files {
		if norm := normalizeBlackboardFilePath(f); norm != "" {
			normFiles = append(normFiles, norm)
		}
	}
	entry := BlackboardEntry{
		SwarmID: swarmID, ID: strings.TrimSpace(req.ID), Kind: kind, Domain: strings.TrimSpace(req.Domain), Files: normFiles,
		Title: strings.TrimSpace(req.Title), Body: req.Body, Status: status,
		SupersedesID: strings.TrimSpace(req.SupersedesID), EvidenceRef: strings.TrimSpace(req.EvidenceRef),
		Author: caller, CreatedAt: m.nowForLineage().UTC().Round(0),
	}
	if req.Signed {
		if entry.ID == "" {
			var buf [8]byte
			if _, rErr := rand.Read(buf[:]); rErr != nil {
				return nil, nil, fmt.Errorf("blackboard: generate signed entry ID: %w", rErr)
			}
			entry.ID = "bb-sig-" + hex.EncodeToString(buf[:])
		}
		ls.mu.RLock()
		mem := ls.aggregate.Member(caller)
		var (
			key  nex.Identity
			pub  nex.Public
			ok   bool
			kErr error
		)
		if mem != nil && mem.State != MemberStateKilled && ls.vault != nil {
			key, pub, ok, kErr = ls.memberVaultLocked(caller).Identity(caller)
		}
		ls.mu.RUnlock()
		if kErr != nil || !ok || mem == nil || pub.ID() != mem.PublicID {
			return nil, nil, errors.New("blackboard: active local signing identity required for signed=true")
		}
		if err := collaboration.SignBlackboardEntry(&entry, key, pub); err != nil {
			return nil, nil, err
		}
	}
	stored, err := bb.Put(entry)
	if err != nil {
		return nil, nil, err
	}
	for _, warn := range warnings {
		log.Printf("[swarm] %s", warn)
	}
	if tracker != nil {
		tracker.touchSubtreeActivity(swarmID, stored.CreatedAt)
	}

	if err := m.promoteBlackboardToParent(ctx, canPromote, swarmID, parentSwarmID, remoteParentPeer, caller, stored, localParentLS, rawFedDisp, tracker); err != nil {
		return &stored, warnings, err
	}
	if notifyCh := normalizeChannelName(req.NotifyChannel); notifyCh != "" {
		m.postBlackboardNotify(ls, caller, notifyCh, stored, delivery)
	}
	return &stored, warnings, nil
}

func (m *Manager) postBlackboardNotify(ls *liveSwarm, caller, notifyCh string, stored BlackboardEntry, delivery localReceipt) {
	ls.mu.Lock()
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind: BoardKindChat, Action: "blackboard_put", Author: caller, Channel: notifyCh, Intent: BoardIntentContract,
		Text:   fmt.Sprintf("[bb:%s %s/%s] %s", stored.ID, stored.Kind, nonEmpty(stored.Domain, "general"), stored.Title),
		Digest: stored.EntrySHA256,
		Meta: delivery.meta(map[string]string{
			"silent": "true", "blackboard_id": stored.ID, "bb_kind": stored.Kind, "bb_domain": stored.Domain, "bb_status": stored.Status,
		}),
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

// CountBlackboard returns the blackboard entry count for swarmID (optionally
// including its ancestor chain) without decoding entry_json payloads or
// hydrating cold BlackboardStore slices into memory.
func (m *Manager) CountBlackboard(swarmID string, includeAncestors bool) int {
	swarmID = strings.TrimSpace(swarmID)
	if m == nil || swarmID == "" {
		return 0
	}
	ls, err := m.getLiveRaw(swarmID)
	if err != nil || ls == nil {
		return 0
	}
	total := m.countSingleSwarmBlackboard(ls)
	if !includeAncestors {
		return total
	}

	type seededKey struct{ swarmID, id string }
	var (
		parentSwarmID string
		seededKeys    []seededKey
	)
	ls.mu.RLock()
	if ls.aggregate.Hydrated() {
		if lin := ls.aggregate.Lineage(); lin != nil {
			parentSwarmID = lin.ParentSwarmID
		}
		for _, e := range ls.aggregate.SeededBlackboard() {
			seededKeys = append(seededKeys, seededKey{swarmID: e.SwarmID, id: e.ID})
		}
	}
	ls.mu.RUnlock()
	if parentSwarmID == "" {
		if lv := ls.lightView.Load(); lv != nil && lv.Lineage != nil {
			parentSwarmID = lv.Lineage.ParentSwarmID
		}
	}

	visited := map[string]bool{ls.swarmID: true}
	countedSwarms := map[string]bool{ls.swarmID: true}
	for curParent, hops := parentSwarmID, 0; curParent != "" && hops <= HardMaxRecursionDepth+2 && !visited[curParent]; hops++ {
		visited[curParent] = true
		ancLS, aErr := m.getLiveRaw(curParent)
		if aErr != nil || ancLS == nil {
			break
		}
		countedSwarms[ancLS.swarmID] = true
		total += m.countSingleSwarmBlackboard(ancLS)

		nextParent := ""
		ancLS.mu.RLock()
		if ancLS.aggregate.Hydrated() && ancLS.aggregate.Lineage() != nil {
			nextParent = ancLS.aggregate.Lineage().ParentSwarmID
		}
		ancLS.mu.RUnlock()
		if nextParent == "" {
			if lv := ancLS.lightView.Load(); lv != nil && lv.Lineage != nil {
				nextParent = lv.Lineage.ParentSwarmID
			}
		}
		curParent = nextParent
	}

	if len(seededKeys) > 0 {
		seenSeeded := make(map[seededKey]struct{}, len(seededKeys))
		for _, sk := range seededKeys {
			if countedSwarms[sk.swarmID] {
				continue
			}
			if _, dup := seenSeeded[sk]; dup {
				continue
			}
			seenSeeded[sk] = struct{}{}
			total++
		}
	}
	return total
}

func (m *Manager) countSingleSwarmBlackboard(ls *liveSwarm) int {
	if ls == nil {
		return 0
	}
	ls.bbMu.Lock()
	bb := ls.blackboard
	ls.bbMu.Unlock()
	if bb != nil {
		return bb.Len()
	}

	if ls.stateStore != nil {
		if counter, ok := ls.stateStore.(collaboration.BlackboardCounter); ok && counter != nil {
			if n, err := counter.CountBlackboard(ls.swarmID); err == nil {
				return n
			}
		}
	}

	if ls.sqlState != nil {
		lease, err := ls.sqlState.acquireLease()
		if err == nil && lease != nil {
			defer func() {
				_ = lease.Release()
				if !ls.active.Load() {
					m.closeColdSwarmDBIfUnpinned(ls)
				}
			}()
			if db := lease.ReadDB(); db != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				exists, tErr := statebackend.CachedTableExists(ctx, lease, db, nil, "blackboard_entries")
				if tErr == nil && !exists {
					return 0
				}
				var n int
				if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM blackboard_entries WHERE swarm_id = ?`, ls.swarmID).Scan(&n); err == nil {
					return n
				}
			}
		}
	}

	if ls.dir != "" {
		if n, err := collaboration.CountJSONLBlackboardLines(filepath.Join(ls.dir, "blackboard.jsonl")); err == nil {
			return n
		}
	}
	return 0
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
	if ls.aggregate.Lineage() != nil {
		parentSwarmID = ls.aggregate.Lineage().ParentSwarmID
	}
	wsURIs := slices.Clone(ls.aggregate.WorkspaceURIs())
	var seeded []BlackboardEntry
	for _, e := range ls.aggregate.SeededBlackboard() {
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
			if ancLS.aggregate.Lineage() != nil {
				curParent = ancLS.aggregate.Lineage().ParentSwarmID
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
		if recentBB := m.recentCompletedBlackboard(swarmID, wsURIs); len(recentBB) > 0 {
			layers = append(layers, recentBB)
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
	ls.aggregate.SeedBlackboard(cloned, m.nowForLineage().UTC())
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

func sortUniqueChannelNames(in []string) []string { return collaboration.SortUniqueChannelNames(in) }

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

	t := ls.aggregate.Task(cleanTask)
	if t == nil {
		t = ls.aggregate.Task(strings.TrimSpace(taskName))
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

type siblingWitnessCancel struct {
	swarmID, memberName, convID, modelEnum, taskName, dissenter string
	generation, seq                                             uint64
}

func (ls *liveSwarm) discussionLocked() *collaboration.Discussion {
	if ls.discussion == nil {
		ls.discussion = &collaboration.Discussion{}
	}
	return ls.discussion
}
