package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/weaverw5"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	UnifiedQuestionStatusUnresolved = memoria.HandoffQuestionUnresolved
	UnifiedQuestionStatusAnswered   = memoria.HandoffQuestionAnswered
	UnifiedQuestionStatusDismissed  = memoria.HandoffQuestionDismissed
	UnifiedQuestionStatusSuperseded = memoria.HandoffQuestionSuperseded

	UnifiedQuestionSourceLive    = "live_attention"
	UnifiedQuestionSourceMemoria = "memoria_handoff"
	UnifiedQuestionSourceUnified = "unified"
)

var (
	// ErrQuestionNotFound indicates no matching question exists in live swarm attention or Memoria handoffs.
	ErrQuestionNotFound = errors.New("swarm: unified inbox question not found")
	// ErrQuestionRevisionConflict indicates a stale revision, ambiguous selector, or conflicting request_id replay.
	ErrQuestionRevisionConflict = errors.New("swarm: unified inbox question revision conflict")
	// ErrQuestionAlreadyAnswered indicates the question was already answered, dismissed, or superseded.
	ErrQuestionAlreadyAnswered = errors.New("swarm: unified inbox question already answered")
)

// UnifiedQuestion represents a deduplicated, revision-guarded human question
// aggregated across live swarm attention events and durable Memoria handoffs.
type UnifiedQuestion struct {
	QuestionID            string                          `json:"question_id"`
	DedupKey              string                          `json:"dedup_key"`
	Revision              string                          `json:"revision"`
	LiveRevision          string                          `json:"live_revision,omitempty"`
	MemoriaRevision       string                          `json:"memoria_revision,omitempty"`
	MemoriaRecordRevision uint64                          `json:"memoria_record_revision,omitempty"`
	SwarmID               string                          `json:"swarm_id"`
	RootSwarmID           string                          `json:"root_swarm_id,omitempty"`
	SwarmTitle            string                          `json:"swarm_title,omitempty"`
	SwarmStatus           string                          `json:"swarm_status"`
	SwarmPaused           bool                            `json:"swarm_paused,omitempty"`
	TaskName              string                          `json:"task_name,omitempty"`
	MemberName            string                          `json:"member_name,omitempty"`
	AttentionEventID      string                          `json:"attention_event_id,omitempty"`
	ConversationID        string                          `json:"conversation_id,omitempty"`
	TrajectoryID          string                          `json:"trajectory_id,omitempty"`
	StepIndex             uint32                          `json:"step_index,omitempty"`
	Source                string                          `json:"source"`
	HasLiveAttention      bool                            `json:"has_live_attention,omitempty"`
	HasMemoriaRecord      bool                            `json:"has_memoria_record,omitempty"`
	HasSourceConflict     bool                            `json:"has_source_conflict,omitempty"`
	Summary               string                          `json:"summary"`
	Prompt                string                          `json:"prompt,omitempty"`
	Prompts               []memoria.HandoffQuestionPrompt `json:"prompts,omitempty"`
	Status                string                          `json:"status"`
	Answer                string                          `json:"answer,omitempty"`
	Answers               []memoria.HandoffQuestionAnswer `json:"answers,omitempty"`
	AnsweredBy            string                          `json:"answered_by,omitempty"`
	AnswerRequestID       string                          `json:"answer_request_id,omitempty"`
	AnsweredAt            *time.Time                      `json:"answered_at,omitempty"`
	DependentFollowUpIDs  []string                        `json:"dependent_follow_up_ids,omitempty"`
	CreatedAt             time.Time                       `json:"created_at,omitzero"`
	UpdatedAt             time.Time                       `json:"updated_at,omitzero"`
}

// UnifiedQuestionInboxFilter narrows cross-swarm inbox queries.
type UnifiedQuestionInboxFilter struct {
	SwarmID         string `json:"swarm_id,omitempty"`
	DedupKey        string `json:"dedup_key,omitempty"`
	IncludeResolved bool   `json:"include_resolved,omitempty"`
	Limit           int    `json:"limit,omitempty"`
}

type inboxSwarmMeta struct {
	title     string
	rootID    string
	status    string
	paused    bool
	followUps []memoria.HandoffFollowUp
}

type unifiedQuestionEntry struct {
	swarmID        string
	dedupKey       string
	hasLive        bool
	liveEvent      AttentionEvent
	livePending    bool
	liveStatus     string
	liveHQ         memoria.HandoffQuestion
	hasMem         bool
	memRecRevision uint64
	memHQ          memoria.HandoffQuestion
	meta           inboxSwarmMeta
}

// ComputeUnifiedQuestionRevision binds the currently active live-attention and
// unresolved Memoria revisions into a single deterministic CAS token.
func ComputeUnifiedQuestionRevision(liveRev, memoriaRev string) string {
	lr := strings.TrimSpace(liveRev)
	mr := strings.TrimSpace(memoriaRev)
	switch {
	case lr != "" && mr != "":
		h := nex.Hash([2]string{lr, mr})
		if len(h) > 32 {
			h = h[:32]
		}
		return "u1:" + h
	case lr != "":
		return lr
	default:
		return mr
	}
}

// ListUnifiedQuestionInbox aggregates and deduplicates open (and optionally resolved)
// human questions across all active, parked/paused, and recently completed swarms.
func (m *Manager) ListUnifiedQuestionInbox(filter UnifiedQuestionInboxFilter) ([]UnifiedQuestion, error) {
	if m == nil {
		return nil, nil
	}
	entries, err := m.collectUnifiedQuestions(strings.TrimSpace(filter.SwarmID))
	if err != nil {
		return nil, err
	}
	dedupFilter := strings.TrimSpace(filter.DedupKey)

	out := make([]UnifiedQuestion, 0, len(entries))
	for _, entry := range entries {
		uq := materializeUnifiedQuestion(entry)
		if dedupFilter != "" && uq.DedupKey != dedupFilter {
			continue
		}
		if !filter.IncludeResolved && uq.Status != UnifiedQuestionStatusUnresolved {
			continue
		}
		out = append(out, uq)
	}
	sortUnifiedQuestions(out)
	if filter.Limit > 0 && len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return cloneUnifiedQuestions(out), nil
}

// GetUnifiedQuestion returns a single unified question identified by swarmID (optional
// if unambiguous across swarms) and questionID or dedupKey.
func (m *Manager) GetUnifiedQuestion(swarmID, questionIDOrDedupKey string) (*UnifiedQuestion, error) {
	if m == nil {
		return nil, ErrQuestionNotFound
	}
	sel := strings.TrimSpace(questionIDOrDedupKey)
	if sel == "" {
		return nil, fmt.Errorf("%w: empty question selector", ErrQuestionNotFound)
	}
	return m.lookupUnifiedQuestion(strings.TrimSpace(swarmID), sel, false)
}

func (m *Manager) lookupUnifiedQuestion(sidFilter, sel string, wsLocked bool) (*UnifiedQuestion, error) {
	entries, err := m.collectUnifiedQuestionsWithLocked(sidFilter, wsLocked)
	if err != nil {
		return nil, err
	}
	var matches []UnifiedQuestion
	for _, entry := range entries {
		uq := materializeUnifiedQuestion(entry)
		if uq.QuestionID == sel || uq.AttentionEventID == sel || uq.DedupKey == sel {
			matches = append(matches, uq)
		}
	}
	if len(matches) == 0 {
		return nil, ErrQuestionNotFound
	}
	if len(matches) > 1 {
		return nil, fmt.Errorf("%w: selector %q matches %d swarms; specify swarm_id", ErrQuestionRevisionConflict, sel, len(matches))
	}
	cp := cloneUnifiedQuestion(matches[0])
	return &cp, nil
}

func (m *Manager) lookupUnifiedQuestionExact(sid, qID, dedupKey string, wsLocked bool) (*UnifiedQuestion, error) {
	entries, err := m.collectUnifiedQuestionsWithLocked(sid, wsLocked)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		uq := materializeUnifiedQuestion(entry)
		if dedupKey != "" && uq.DedupKey == dedupKey {
			cp := cloneUnifiedQuestion(uq)
			return &cp, nil
		}
		if dedupKey == "" && qID != "" && (uq.QuestionID == qID || uq.AttentionEventID == qID) {
			cp := cloneUnifiedQuestion(uq)
			return &cp, nil
		}
	}
	return nil, ErrQuestionNotFound
}

func (m *Manager) collectUnifiedQuestions(sidFilter string) ([]*unifiedQuestionEntry, error) {
	return m.collectUnifiedQuestionsWithLocked(sidFilter, false)
}

func (m *Manager) collectUnifiedQuestionsLocked(sidFilter string) ([]*unifiedQuestionEntry, error) {
	return m.collectUnifiedQuestionsWithLocked(sidFilter, true)
}

func (m *Manager) collectUnifiedQuestionsWithLocked(sidFilter string, wsLocked bool) ([]*unifiedQuestionEntry, error) {
	var handoffs []*memoria.SwarmHandoffRecord
	if m.handoffs != nil && m.handoffs.store != nil {
		var err error
		handoffs, err = m.handoffs.store.List()
		if err != nil {
			return nil, err
		}
	}

	stagedFollowUps := m.snapshotStagedFollowUpsLocked(sidFilter)
	ws := weaverStateForManager(m)
	ws.syncFromDisk(wsLocked)

	entryMap := make(map[string]*unifiedQuestionEntry)
	metaMap := make(map[string]inboxSwarmMeta)
	hasMemSwarm := make(map[string]bool, len(handoffs))

	ensureMeta := func(sid string) inboxSwarmMeta {
		if mVal, ok := metaMap[sid]; ok {
			return mVal
		}
		return inboxSwarmMeta{followUps: stagedFollowUps[sid]}
	}

	for _, rec := range handoffs {
		if rec == nil {
			continue
		}
		sid := strings.TrimSpace(rec.SwarmID)
		if sid == "" || (sidFilter != "" && sid != sidFilter) {
			continue
		}
		hasMemSwarm[sid] = true
		meta := ensureMeta(sid)
		meta.title = nonEmpty(rec.Title, meta.title)
		meta.rootID = nonEmpty(rec.RootSwarmID, meta.rootID)
		if rec.FinalStatus != "" {
			meta.status = rec.FinalStatus
		}
		meta.followUps = mergeInboxFollowUps(rec.FollowUps, meta.followUps)
		metaMap[sid] = meta

		for _, hq := range rec.AllQuestions() {
			q := memoria.CloneHandoffQuestion(hq)
			dk := ensureQuestionDedupKey(sid, q)
			q.DedupKey = dk
			key := unifiedQuestionMapKey(sid, dk)
			ent := entryMap[key]
			if ent == nil {
				ent = &unifiedQuestionEntry{swarmID: sid, dedupKey: dk}
				entryMap[key] = ent
			}
			// Prefer unresolved or latest if duplicates exist inside one ledger.
			if !ent.hasMem || (ent.memHQ.Status == UnifiedQuestionStatusUnresolved && q.Status != UnifiedQuestionStatusUnresolved) || q.UpdatedAt.After(ent.memHQ.UpdatedAt) {
				ent.hasMem = true
				ent.memRecRevision = rec.Revision
				ent.memHQ = q
			}
		}
	}

	var fallbackIDs []string
	if sidFilter == "" {
		fallbackIDs = ws.indexedSwarmIDs(wsLocked)
		for sid := range stagedFollowUps {
			fallbackIDs = append(fallbackIDs, sid)
		}
	}
	snaps := m.collectInboxSwarmSnapshots(sidFilter, hasMemSwarm, fallbackIDs)

	now := m.nowForLineage().UTC()
	for _, snap := range snaps {
		if snap == nil {
			continue
		}
		sid := strings.TrimSpace(snap.SwarmID)
		if sid == "" || (sidFilter != "" && sid != sidFilter) {
			continue
		}
		meta := ensureMeta(sid)
		meta.title = nonEmpty(snap.Title, meta.title)
		if snap.Lineage != nil && snap.Lineage.RootSwarmID != "" {
			meta.rootID = snap.Lineage.RootSwarmID
		}
		if meta.rootID == "" {
			meta.rootID = sid
		}
		meta.status = nonEmpty(snap.Status, meta.status)
		meta.paused = snap.Paused
		meta.followUps = mergeInboxFollowUps(meta.followUps, stagedFollowUps[sid])
		metaMap[sid] = meta

		for _, ev := range snap.Attention {
			if ev.Kind != EscalationKindPendingQuestion {
				continue
			}
			resStatus, resolved := attentionEventResolvedStatus(ev)
			status := UnifiedQuestionStatusUnresolved
			if resolved {
				status = resStatus
			}
			hq := attentionEventToHandoffQuestion(sid, ev, status, now)
			genRev := liveAttentionGenerationKey(sid, ev, hq.DedupKey)
			// Preserve recorded weaver metadata (AnsweredBy/AnswerRequestID/AnsweredAt) and durable
			// closed-live resolutions strictly scoped to this event generation.
			var (
				recorded memoria.HandoffQuestion
				recOK    bool
			)
			if wsLocked {
				recorded, recOK = ws.lookupResolvedLiveForEventLocked(sid, hq.QuestionID, hq.DedupKey, ev.ID, genRev)
			} else {
				recorded, recOK = ws.lookupResolvedLiveForEvent(sid, hq.QuestionID, hq.DedupKey, ev.ID, genRev)
			}
			if recOK && recorded.Status != "" && recorded.Status != UnifiedQuestionStatusUnresolved {
				hq.Status = recorded.Status
				hq.Answer = nonEmpty(recorded.Answer, hq.Answer)
				if len(recorded.Answers) > 0 {
					hq.Answers = cloneHandoffAnswers(recorded.Answers)
				}
				hq.AnsweredBy = nonEmpty(recorded.AnsweredBy, hq.AnsweredBy)
				hq.AnswerRequestID = nonEmpty(recorded.AnswerRequestID, hq.AnswerRequestID)
				if recorded.AnsweredAt != nil {
					t := recorded.AnsweredAt.UTC().Round(0)
					hq.AnsweredAt = &t
				}
				status = hq.Status
				resolved = true
			}
			// Skip superseded/historical non-pending attention entries already captured cleanly
			// into Memoria or replaced by a reopened question with the same ID.
			if !ev.Pending && !resolved {
				if hasMemSwarm[sid] || (ev.DecisionState == "" && !strings.Contains(ev.Summary, "[SWARM ")) {
					continue
				}
			}

			key := unifiedQuestionMapKey(sid, hq.DedupKey)
			ent := entryMap[key]
			if ent == nil {
				ent = &unifiedQuestionEntry{swarmID: sid, dedupKey: hq.DedupKey}
				entryMap[key] = ent
			}
			if shouldPreferLiveEvent(ent, ev, status) {
				ent.hasLive = true
				ent.liveEvent = modelCloneAttentionEvent(ev)
				ent.livePending = ev.Pending && status == UnifiedQuestionStatusUnresolved
				ent.liveStatus = status
				ent.liveHQ = memoria.CloneHandoffQuestion(hq)
			}
		}
	}

	keys := slices.Sorted(maps.Keys(entryMap))
	out := make([]*unifiedQuestionEntry, 0, len(keys))
	for _, k := range keys {
		ent := entryMap[k]
		if meta, ok := metaMap[ent.swarmID]; ok {
			ent.meta = meta
		} else {
			ent.meta = inboxSwarmMeta{followUps: stagedFollowUps[ent.swarmID]}
		}
		out = append(out, ent)
	}
	return out, nil
}

func shouldPreferLiveEvent(ent *unifiedQuestionEntry, ev AttentionEvent, status string) bool {
	if !ent.hasLive {
		return true
	}
	// Active pending events always win over stale non-pending ones; otherwise resolved beats closed-unresolved.
	if ev.Pending != ent.livePending {
		return ev.Pending
	}
	if status != UnifiedQuestionStatusUnresolved && ent.liveStatus == UnifiedQuestionStatusUnresolved {
		return true
	}
	return ev.Timestamp.After(ent.liveEvent.Timestamp)
}

func materializeUnifiedQuestion(ent *unifiedQuestionEntry) UnifiedQuestion {
	liveStatus := ""
	if ent.hasLive {
		liveStatus = ent.liveStatus
	}
	memStatus := ""
	if ent.hasMem {
		memStatus = ent.memHQ.Status
	}
	mergeOut, _ := weaverw5.TryAppEvalQuestionSourceMerge(
		ent.hasLive,
		ent.livePending,
		ClampF5UTF8(liveStatus, 32),
		ent.hasMem,
		ClampF5UTF8(memStatus, 32),
	)

	var primary memoria.HandoffQuestion
	switch {
	case ent.hasMem && (!ent.livePending || mergeOut.Status != UnifiedQuestionStatusUnresolved):
		primary = ent.memHQ
	case ent.hasLive:
		primary = ent.liveHQ
	default:
		primary = ent.memHQ
	}

	var liveRev, memRev string
	closedLiveUnresolved := ent.hasLive && !ent.livePending && !ent.hasMem && ent.liveStatus == UnifiedQuestionStatusUnresolved
	if ent.hasLive && (ent.livePending || closedLiveUnresolved) && mergeOut.IsOpen {
		liveRev = effectiveLiveRevision(ent)
	}
	if ent.hasMem && ent.memHQ.Status == UnifiedQuestionStatusUnresolved && mergeOut.IsOpen {
		memRev = strings.TrimSpace(ent.memHQ.Revision)
	}
	rev := ComputeUnifiedQuestionRevision(liveRev, memRev)
	if !mergeOut.IsOpen {
		rev = firstNonEmpty(memRev, strings.TrimSpace(ent.memHQ.Revision), effectiveLiveRevision(ent), primary.Revision)
	}

	qID := firstNonEmpty(primary.QuestionID, ent.memHQ.QuestionID, ent.liveHQ.QuestionID, ent.dedupKey)
	attnID := firstNonEmpty(ent.liveEvent.ID, ent.memHQ.AttentionEventID, ent.liveHQ.AttentionEventID)
	convID := nonEmpty(ent.liveEvent.ConversationID, ent.memHQ.ConversationID)
	trajID := nonEmpty(ent.liveEvent.TrajectoryID, ent.memHQ.TrajectoryID)
	stepIdx := ent.liveEvent.StepIndex
	if stepIdx == 0 {
		stepIdx = ent.memHQ.StepIndex
	}
	prompts := cloneHandoffPrompts(ent.memHQ.Prompts)
	if len(prompts) == 0 {
		prompts = cloneHandoffPrompts(ent.liveHQ.Prompts)
	}
	answers := cloneHandoffAnswers(ent.memHQ.Answers)
	if len(answers) == 0 {
		answers = cloneHandoffAnswers(ent.liveHQ.Answers)
	}
	ansText := firstNonEmpty(ent.memHQ.Answer, ent.liveHQ.Answer, summarizeHandoffAnswers(answers, prompts))
	ansBy := nonEmpty(ent.memHQ.AnsweredBy, ent.liveHQ.AnsweredBy)
	ansReqID := nonEmpty(ent.memHQ.AnswerRequestID, ent.liveHQ.AnswerRequestID)
	answeredAt := cloneTimePtr(ent.memHQ.AnsweredAt)
	if answeredAt == nil {
		answeredAt = cloneTimePtr(ent.liveHQ.AnsweredAt)
	}
	createdAt := ent.liveHQ.CreatedAt
	if !ent.memHQ.CreatedAt.IsZero() && (createdAt.IsZero() || ent.memHQ.CreatedAt.Before(createdAt)) {
		createdAt = ent.memHQ.CreatedAt
	}
	updatedAt := ent.liveHQ.UpdatedAt
	if ent.memHQ.UpdatedAt.After(updatedAt) {
		updatedAt = ent.memHQ.UpdatedAt
	}

	depFUs := collectDependentFollowUpIDs(qID, ent.dedupKey, ent.meta.followUps)
	src := mergeOut.Source
	if src == "" {
		src = UnifiedQuestionSourceLive
	}
	status := mergeOut.Status
	if status == "" {
		status = UnifiedQuestionStatusUnresolved
	}

	return UnifiedQuestion{
		QuestionID:            qID,
		DedupKey:              ent.dedupKey,
		Revision:              rev,
		LiveRevision:          liveRev,
		MemoriaRevision:       memRev,
		MemoriaRecordRevision: ent.memRecRevision,
		SwarmID:               ent.swarmID,
		RootSwarmID:           nonEmpty(ent.meta.rootID, ent.swarmID),
		SwarmTitle:            ent.meta.title,
		SwarmStatus:           ent.meta.status,
		SwarmPaused:           ent.meta.paused,
		TaskName:              firstNonEmpty(primary.TaskName, ent.liveHQ.TaskName, ent.memHQ.TaskName),
		MemberName:            firstNonEmpty(primary.MemberName, ent.liveHQ.MemberName, ent.memHQ.MemberName),
		AttentionEventID:      attnID,
		ConversationID:        convID,
		TrajectoryID:          trajID,
		StepIndex:             stepIdx,
		Source:                src,
		HasLiveAttention:      ent.hasLive,
		HasMemoriaRecord:      ent.hasMem,
		HasSourceConflict:     mergeOut.HasConflict,
		Summary:               firstNonEmpty(primary.Summary, ent.liveHQ.Summary, ent.memHQ.Summary),
		Prompt:                firstNonEmpty(primary.Prompt, ent.liveHQ.Prompt, ent.memHQ.Prompt),
		Prompts:               prompts,
		Status:                status,
		Answer:                ansText,
		Answers:               answers,
		AnsweredBy:            ansBy,
		AnswerRequestID:       ansReqID,
		AnsweredAt:            answeredAt,
		DependentFollowUpIDs:  depFUs,
		CreatedAt:             createdAt,
		UpdatedAt:             updatedAt,
	}
}

func sortUnifiedQuestions(items []UnifiedQuestion) {
	sort.SliceStable(items, func(i, j int) bool {
		a, b := items[i], items[j]
		aOpen := a.Status == UnifiedQuestionStatusUnresolved
		bOpen := b.Status == UnifiedQuestionStatusUnresolved
		if aOpen != bOpen {
			return aOpen
		}
		aLive := a.SwarmStatus == SwarmStatusActive && !a.SwarmPaused
		bLive := b.SwarmStatus == SwarmStatusActive && !b.SwarmPaused
		if aLive != bLive {
			return aLive
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.After(b.CreatedAt)
		}
		if a.SwarmID != b.SwarmID {
			return a.SwarmID < b.SwarmID
		}
		if a.DedupKey != b.DedupKey {
			return a.DedupKey < b.DedupKey
		}
		return a.QuestionID < b.QuestionID
	})
}

func (m *Manager) snapshotStagedFollowUpsLocked(sidFilter string) map[string][]memoria.HandoffFollowUp {
	out := make(map[string][]memoria.HandoffFollowUp)
	if m == nil || m.handoffs == nil {
		return out
	}
	m.handoffs.mu.Lock()
	defer m.handoffs.mu.Unlock()
	for sid, fus := range m.handoffs.followUps {
		if sidFilter != "" && sid != sidFilter {
			continue
		}
		out[sid] = cloneFollowUps(fus)
	}
	return out
}

func mergeInboxFollowUps(primary, secondary []memoria.HandoffFollowUp) []memoria.HandoffFollowUp {
	if len(secondary) == 0 {
		return cloneFollowUps(primary)
	}
	out := cloneFollowUps(primary)
	seen := make(map[string]bool, len(out))
	for _, fu := range out {
		if id := strings.TrimSpace(fu.FollowUpID); id != "" {
			seen[id] = true
		}
	}
	for _, fu := range secondary {
		id := strings.TrimSpace(fu.FollowUpID)
		if id != "" && seen[id] {
			continue
		}
		if id != "" {
			seen[id] = true
		}
		out = append(out, memoria.CloneHandoffFollowUp(fu))
	}
	return out
}

func collectDependentFollowUpIDs(qID, dedupKey string, followUps []memoria.HandoffFollowUp) []string {
	var ids []string
	for _, fu := range followUps {
		fuID := strings.TrimSpace(fu.FollowUpID)
		if fuID == "" {
			continue
		}
		for _, dep := range fu.DependsOnQuestions {
			d := strings.TrimSpace(dep)
			if d != "" && (d == qID || (dedupKey != "" && d == dedupKey)) {
				if !slices.Contains(ids, fuID) {
					ids = append(ids, fuID)
				}
				break
			}
		}
	}
	sort.Strings(ids)
	return ids
}

func unifiedQuestionMapKey(swarmID, dedupKey string) string {
	return swarmID + "\x00" + dedupKey
}

func ensureQuestionDedupKey(swarmID string, q memoria.HandoffQuestion) string {
	if dk := strings.TrimSpace(q.DedupKey); dk != "" {
		return dk
	}
	var opts []string
	if len(q.Prompts) > 0 {
		for _, opt := range q.Prompts[0].Options {
			opts = append(opts, opt.Text)
		}
	}
	return memoria.ComputeQuestionDedupKey(swarmID, nonEmpty(q.AttentionEventID, q.QuestionID), q.TaskName, nonEmpty(q.Prompt, q.Summary), opts)
}

func summarizeHandoffAnswers(answers []memoria.HandoffQuestionAnswer, prompts []memoria.HandoffQuestionPrompt) string {
	if len(answers) == 0 {
		return ""
	}
	parts := make([]string, 0, len(answers))
	for _, ans := range answers {
		switch {
		case ans.Skipped:
			parts = append(parts, "skipped")
		case strings.TrimSpace(ans.WriteInResponse) != "" && len(ans.SelectedOptionIDs) > 0:
			parts = append(parts, fmt.Sprintf("%s (%s)", strings.Join(ans.SelectedOptionIDs, ","), strings.TrimSpace(ans.WriteInResponse)))
		case strings.TrimSpace(ans.WriteInResponse) != "":
			parts = append(parts, strings.TrimSpace(ans.WriteInResponse))
		case len(ans.SelectedOptionIDs) > 0:
			resolved := make([]string, 0, len(ans.SelectedOptionIDs))
			var optText map[string]string
			if ans.QuestionIndex >= 0 && ans.QuestionIndex < len(prompts) {
				optText = make(map[string]string, len(prompts[ans.QuestionIndex].Options))
				for _, o := range prompts[ans.QuestionIndex].Options {
					optText[o.ID] = o.Text
				}
			}
			for _, id := range ans.SelectedOptionIDs {
				if txt := strings.TrimSpace(optText[id]); txt != "" && txt != id {
					resolved = append(resolved, fmt.Sprintf("%s [%s]", txt, id))
				} else {
					resolved = append(resolved, id)
				}
			}
			parts = append(parts, strings.Join(resolved, ", "))
		}
	}
	return strings.Join(parts, "; ")
}

func modelCloneAttentionEvent(ev AttentionEvent) AttentionEvent {
	cp := ev
	cp.Questions = make([]lsclient.AskQuestionEntry, len(ev.Questions))
	for i, q := range ev.Questions {
		qc := q
		qc.Options = slices.Clone(q.Options)
		qc.SelectedOptionIDs = slices.Clone(q.SelectedOptionIDs)
		cp.Questions[i] = qc
	}
	return cp
}

// ClampF5UTF8 truncates s on a valid UTF-8 boundary when fitting Fari 5 bounded strings.
func ClampF5UTF8(s string, maxBytes int) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) <= maxBytes {
		return trimmed
	}
	return truncateText(trimmed, maxBytes)
}

func closedLiveQuestionRevision(swarmID string, ev AttentionEvent, dedupKey string) string {
	if rev := strings.TrimSpace(ev.Revision); rev != "" {
		return rev
	}
	h := nex.Hash([4]string{"closed-live-v1", strings.TrimSpace(swarmID), strings.TrimSpace(ev.ID), strings.TrimSpace(dedupKey)})
	if len(h) > 24 {
		h = h[:24]
	}
	return "clv1:" + h
}

func liveAttentionGenerationKey(swarmID string, ev AttentionEvent, dedupKey string) string {
	if rev := strings.TrimSpace(ev.Revision); rev != "" {
		return rev
	}
	if ev.Pending {
		return "p0:" + ev.Timestamp.UTC().Format(time.RFC3339Nano) + ":" + strings.TrimSpace(ev.ID)
	}
	return closedLiveQuestionRevision(swarmID, ev, dedupKey)
}

func effectiveLiveRevision(ent *unifiedQuestionEntry) string {
	if ent == nil || !ent.hasLive {
		return ""
	}
	if rev := strings.TrimSpace(ent.liveEvent.Revision); rev != "" {
		return rev
	}
	return liveAttentionGenerationKey(ent.swarmID, ent.liveEvent, ent.dedupKey)
}

func cloneHandoffPrompts(in []memoria.HandoffQuestionPrompt) []memoria.HandoffQuestionPrompt {
	if len(in) == 0 {
		return nil
	}
	out := make([]memoria.HandoffQuestionPrompt, len(in))
	for i, p := range in {
		pc := p
		pc.Options = slices.Clone(p.Options)
		out[i] = pc
	}
	return out
}

func cloneHandoffAnswers(in []memoria.HandoffQuestionAnswer) []memoria.HandoffQuestionAnswer {
	if len(in) == 0 {
		return nil
	}
	out := make([]memoria.HandoffQuestionAnswer, len(in))
	for i, a := range in {
		out[i] = memoria.HandoffQuestionAnswer{
			QuestionIndex:     a.QuestionIndex,
			SelectedOptionIDs: slices.Clone(a.SelectedOptionIDs),
			WriteInResponse:   strings.TrimSpace(a.WriteInResponse),
			Skipped:           a.Skipped,
		}
	}
	return out
}

func cloneUnifiedQuestion(q UnifiedQuestion) UnifiedQuestion {
	cp := q
	cp.Prompts = cloneHandoffPrompts(q.Prompts)
	cp.Answers = cloneHandoffAnswers(q.Answers)
	cp.AnsweredAt = cloneTimePtr(q.AnsweredAt)
	cp.DependentFollowUpIDs = slices.Clone(q.DependentFollowUpIDs)
	return cp
}

func cloneUnifiedQuestions(in []UnifiedQuestion) []UnifiedQuestion {
	if len(in) == 0 {
		return nil
	}
	out := make([]UnifiedQuestion, len(in))
	for i, q := range in {
		out[i] = cloneUnifiedQuestion(q)
	}
	return out
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

const (
	maxWeaverReceiptCache = 1024
	weaverJournalFilename = "question_inbox_weaver.json"
	weaverDiskSchema      = 1
)

type weaveRequestReceipt struct {
	decisionDigest string
	result         AnswerQuestionAndWeaveResult
}

type resolvedLiveRecord struct {
	Key           string                  `json:"key"`
	SwarmID       string                  `json:"swarm_id"`
	QuestionID    string                  `json:"question_id,omitempty"`
	DedupKey      string                  `json:"dedup_key,omitempty"`
	EventID       string                  `json:"event_id,omitempty"`
	EventRevision string                  `json:"event_revision"`
	Question      memoria.HandoffQuestion `json:"question"`
}

type followUpReservation struct {
	Key                 string                   `json:"key"`
	OperationID         string                   `json:"operation_id,omitempty"`
	OriginSwarmID       string                   `json:"origin_swarm_id"`
	FollowUpID          string                   `json:"follow_up_id"`
	Action              string                   `json:"action,omitempty"`
	PlannedTaskName     string                   `json:"planned_task_name,omitempty"`
	CoordConvID         string                   `json:"coord_conv_id,omitempty"`
	TargetSwarmID       string                   `json:"target_swarm_id,omitempty"`
	ContinuationSwarmID string                   `json:"continuation_swarm_id,omitempty"`
	WovenTaskNames      []string                 `json:"woven_task_names,omitempty"`
	FollowUp            *memoria.HandoffFollowUp `json:"follow_up,omitempty"`
	Dispatched          bool                     `json:"dispatched,omitempty"`
	ChainedInMemoria    bool                     `json:"chained_in_memoria,omitempty"`
	Completed           bool                     `json:"completed,omitempty"`
	Outcome             *WeaveOutcome            `json:"outcome,omitempty"`
}

type weaveTargetJournal struct {
	SwarmID             string                    `json:"swarm_id"`
	QuestionID          string                    `json:"question_id"`
	MemoriaQuestionID   string                    `json:"memoria_question_id,omitempty"`
	DedupKey            string                    `json:"dedup_key"`
	IsPrimary           bool                      `json:"is_primary,omitempty"`
	EventID             string                    `json:"event_id,omitempty"`
	LiveGenKey          string                    `json:"live_gen_key,omitempty"`
	ExpectedLiveRev     string                    `json:"expected_live_rev,omitempty"`
	ExpectedMemRev      string                    `json:"expected_mem_rev,omitempty"`
	WantResolveLive     bool                      `json:"want_resolve_live,omitempty"`
	WantUpdateMemoria   bool                      `json:"want_update_memoria,omitempty"`
	LivePending         bool                      `json:"live_pending,omitempty"`
	LiveDone            bool                      `json:"live_done,omitempty"`
	LiveApplied         bool                      `json:"live_applied,omitempty"`
	MemoriaDone         bool                      `json:"memoria_done,omitempty"`
	MemoriaApplied      bool                      `json:"memoria_applied,omitempty"`
	MemoriaIndexVersion string                    `json:"memoria_index_version,omitempty"`
	MemoriaRecRevision  uint64                    `json:"memoria_record_revision,omitempty"`
	UnblockedFollowUps  []memoria.HandoffFollowUp `json:"unblocked_follow_ups,omitempty"`
	WeaveDone           bool                      `json:"weave_done,omitempty"`
	Outcomes            []WeaveOutcome            `json:"outcomes,omitempty"`
}

type weaveJournalEntry struct {
	ReqKey                 string                          `json:"req_key"`
	RequestID              string                          `json:"request_id,omitempty"`
	DecisionDigest         string                          `json:"decision_digest"`
	ExpectedRev            string                          `json:"expected_rev,omitempty"`
	TrustedBypassRevision  bool                            `json:"trusted_bypass_revision,omitempty"`
	TargetStatus           string                          `json:"target_status"`
	Answer                 string                          `json:"answer,omitempty"`
	Answers                []memoria.HandoffQuestionAnswer `json:"answers,omitempty"`
	AnsweredBy             string                          `json:"answered_by,omitempty"`
	SkipWeave              bool                            `json:"skip_weave,omitempty"`
	VerifyHostAction       bool                            `json:"verify_host_action,omitempty"`
	CoordinatorConvID      string                          `json:"coordinator_conv_id,omitempty"`
	ContinuationAutoSettle *bool                           `json:"continuation_auto_settle,omitempty"`
	ExplicitFollowUps      []memoria.HandoffFollowUp       `json:"explicit_follow_ups,omitempty"`
	Now                    time.Time                       `json:"now"`
	Completed              bool                            `json:"completed,omitempty"`
	Targets                []weaveTargetJournal            `json:"targets,omitempty"`
	Result                 *AnswerQuestionAndWeaveResult   `json:"result,omitempty"`
}

type weaverDiskState struct {
	Schema       int                             `json:"schema"`
	Revision     uint64                          `json:"revision"`
	Journal      map[string]*weaveJournalEntry   `json:"journal,omitempty"`
	JournalOrder []string                        `json:"journal_order,omitempty"`
	ResolvedLive map[string]resolvedLiveRecord   `json:"resolved_live,omitempty"`
	FollowUpResv map[string]*followUpReservation `json:"follow_up_resv,omitempty"`
}

type managerWeaverState struct {
	mu           sync.Mutex
	dataDir      string
	loadedDisk   bool
	diskRevision uint64
	receipts     map[string]*weaveRequestReceipt
	receiptOrder []string
	journal      map[string]*weaveJournalEntry
	journalOrder []string
	deletedJour  map[string]bool
	resolvedLive map[string]resolvedLiveRecord
	wovenFollow  map[string]WeaveOutcome
	followUpResv map[string]*followUpReservation
	deletedResv  map[string]bool

	// Package-internal deterministic failure hooks used strictly by unit tests.
	testBeforeWeaveErr    func() error
	testPausePersistErr   func() error
	testBeforeBatchErr    func() error
	testPathConflictErr   error
	testBeforeMarkChained func(originSwarmID, fuID string)
	testPersistErr        func(stage string) error
	testAfterReserveErr   func(originSwarmID, fuID string) error
	testBeforeInPlaceErr  func(originSwarmID string) error
}

var (
	weaverManagerStates sync.Map // weak.Pointer[Manager] -> *managerWeaverState
	weaverDirMutexes    sync.Map // clean dataDir -> *sync.Mutex
)

func weaverDirMu(dataDir string) *sync.Mutex {
	clean := filepath.Clean(dataDir)
	if v, ok := weaverDirMutexes.Load(clean); ok {
		return v.(*sync.Mutex)
	}
	mu := &sync.Mutex{}
	actual, _ := weaverDirMutexes.LoadOrStore(clean, mu)
	return actual.(*sync.Mutex)
}

func newManagerWeaverState(dataDir string) *managerWeaverState {
	return &managerWeaverState{
		dataDir:      strings.TrimSpace(dataDir),
		receipts:     make(map[string]*weaveRequestReceipt),
		journal:      make(map[string]*weaveJournalEntry),
		deletedJour:  make(map[string]bool),
		resolvedLive: make(map[string]resolvedLiveRecord),
		wovenFollow:  make(map[string]WeaveOutcome),
		followUpResv: make(map[string]*followUpReservation),
		deletedResv:  make(map[string]bool),
	}
}

func weaverStateForManager(m *Manager) *managerWeaverState {
	if m == nil {
		return newManagerWeaverState("")
	}
	wp := weak.Make(m)
	if v, ok := weaverManagerStates.Load(wp); ok {
		return v.(*managerWeaverState)
	}
	st := newManagerWeaverState(m.dataDir)
	actual, loaded := weaverManagerStates.LoadOrStore(wp, st)
	if !loaded {
		runtime.AddCleanup(m, func(key weak.Pointer[Manager]) {
			weaverManagerStates.Delete(key)
		}, wp)
	}
	return actual.(*managerWeaverState)
}

func cloneWeaveTargetJournal(t weaveTargetJournal) weaveTargetJournal {
	cp := t
	cp.UnblockedFollowUps = cloneFollowUps(t.UnblockedFollowUps)
	cp.Outcomes = cloneWeaveOutcomes(t.Outcomes)
	return cp
}

func cloneWeaveJournalEntry(e *weaveJournalEntry) *weaveJournalEntry {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Answers = cloneHandoffAnswers(e.Answers)
	if e.ContinuationAutoSettle != nil {
		v := *e.ContinuationAutoSettle
		cp.ContinuationAutoSettle = &v
	}
	cp.ExplicitFollowUps = cloneFollowUps(e.ExplicitFollowUps)
	if len(e.Targets) > 0 {
		cp.Targets = make([]weaveTargetJournal, len(e.Targets))
		for i, t := range e.Targets {
			cp.Targets[i] = cloneWeaveTargetJournal(t)
		}
	}
	cp.Result = cloneWeaveResultPtr(e.Result)
	return &cp
}

func resolvedLiveStorageKey(sid, genRev, kind, val string) string {
	return sid + "\x00" + genRev + "\x00" + kind + ":" + val
}

func (s *managerWeaverState) journalFilePath() string {
	if s == nil || s.dataDir == "" {
		return ""
	}
	return filepath.Join(s.dataDir, weaverJournalFilename)
}

func (s *managerWeaverState) readDiskLocked() (*weaverDiskState, error) {
	path := s.journalFilePath()
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var disk weaverDiskState
	if err := json.Unmarshal(raw, &disk); err != nil {
		return nil, err
	}
	return &disk, nil
}

func (s *managerWeaverState) mergeDiskLocked(disk *weaverDiskState) {
	if disk == nil {
		s.loadedDisk = true
		return
	}
	for k, rec := range disk.ResolvedLive {
		rec.Question = memoria.CloneHandoffQuestion(rec.Question)
		s.resolvedLive[k] = rec
	}
	for k, r := range disk.FollowUpResv {
		if s.deletedResv[k] || r == nil {
			continue
		}
		cur := s.followUpResv[k]
		if cur == nil || r.Completed || (!cur.Completed && r.ChainedInMemoria && !cur.ChainedInMemoria) ||
			(!cur.Completed && r.Dispatched && !cur.Dispatched) {
			cp := cloneFollowUpReservation(r)
			s.followUpResv[k] = cp
			if cp.Completed && cp.Outcome != nil && cp.OriginSwarmID != "" && cp.FollowUpID != "" {
				s.wovenFollow[cp.OriginSwarmID+"\x00"+cp.FollowUpID] = cloneWeaveOutcome(*cp.Outcome)
			}
		}
	}
	for _, k := range disk.JournalOrder {
		if s.deletedJour[k] {
			continue
		}
		if e := disk.Journal[k]; e != nil {
			s.mergeJournalEntryLocked(k, e)
		}
	}
	for k, e := range disk.Journal {
		if s.deletedJour[k] || e == nil {
			continue
		}
		s.mergeJournalEntryLocked(k, e)
	}
	s.diskRevision = disk.Revision
	s.loadedDisk = true
}

func (s *managerWeaverState) mergeJournalEntryLocked(k string, e *weaveJournalEntry) {
	cur := s.journal[k]
	if cur != nil && cur.Completed && !e.Completed {
		return
	}
	if cur == nil || (e.Completed && !cur.Completed) || journalProgressScore(e) >= journalProgressScore(cur) {
		cp := cloneWeaveJournalEntry(e)
		s.journal[k] = cp
		if !slices.Contains(s.journalOrder, k) {
			s.journalOrder = append(s.journalOrder, k)
		}
		if cp.Completed && cp.Result != nil {
			s.recordReceiptInMemLocked(k, cp.DecisionDigest, *cp.Result)
		}
	}
}

func journalProgressScore(e *weaveJournalEntry) int {
	if e == nil {
		return -1
	}
	score := 0
	if e.Completed {
		score += 1000
	}
	for _, t := range e.Targets {
		if t.LiveDone {
			score++
		}
		if t.MemoriaDone {
			score += 2
		}
		if t.WeaveDone {
			score += 4
		}
	}
	return score
}

func (s *managerWeaverState) syncFromDisk(wsLocked bool) {
	if s == nil || s.dataDir == "" {
		return
	}
	if !wsLocked {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	dmu := weaverDirMu(s.dataDir)
	dmu.Lock()
	defer dmu.Unlock()
	disk, err := s.readDiskLocked()
	if err != nil {
		return
	}
	if disk == nil {
		s.loadedDisk = true
		return
	}
	if !s.loadedDisk || disk.Revision != s.diskRevision {
		s.mergeDiskLocked(disk)
	}
}

func (s *managerWeaverState) persistLocked() error {
	if s == nil || s.dataDir == "" {
		return nil
	}
	dmu := weaverDirMu(s.dataDir)
	dmu.Lock()
	defer dmu.Unlock()

	if err := os.MkdirAll(s.dataDir, 0o700); err != nil {
		return err
	}
	disk, err := s.readDiskLocked()
	if err != nil {
		return err
	}
	if disk == nil {
		disk = &weaverDiskState{Schema: weaverDiskSchema}
	}
	if disk.Journal == nil {
		disk.Journal = make(map[string]*weaveJournalEntry)
	}
	if disk.ResolvedLive == nil {
		disk.ResolvedLive = make(map[string]resolvedLiveRecord)
	}
	if disk.FollowUpResv == nil {
		disk.FollowUpResv = make(map[string]*followUpReservation)
	}
	for k := range s.deletedJour {
		delete(disk.Journal, k)
	}
	for k, e := range s.journal {
		if e != nil {
			disk.Journal[k] = cloneWeaveJournalEntry(e)
		}
	}
	for _, k := range s.journalOrder {
		if _, ok := disk.Journal[k]; ok && !slices.Contains(disk.JournalOrder, k) {
			disk.JournalOrder = append(disk.JournalOrder, k)
		}
	}
	for len(disk.JournalOrder) > maxWeaverReceiptCache {
		evict := disk.JournalOrder[0]
		disk.JournalOrder = disk.JournalOrder[1:]
		if ent := disk.Journal[evict]; ent != nil && ent.Completed {
			delete(disk.Journal, evict)
		}
	}
	for k, rec := range s.resolvedLive {
		rec.Question = memoria.CloneHandoffQuestion(rec.Question)
		disk.ResolvedLive[k] = rec
	}
	for k := range s.deletedResv {
		delete(disk.FollowUpResv, k)
	}
	for k, r := range s.followUpResv {
		if r != nil {
			disk.FollowUpResv[k] = cloneFollowUpReservation(r)
		}
	}

	disk.Schema = weaverDiskSchema
	disk.Revision++
	raw, err := json.Marshal(disk)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dataDir, "question_inbox_weaver.*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.journalFilePath()); err != nil {
		return err
	}
	cleanupTmp = false
	clear(s.deletedJour)
	clear(s.deletedResv)
	s.diskRevision = disk.Revision
	s.loadedDisk = true
	return nil
}

func (s *managerWeaverState) recordReceiptInMemLocked(reqKey, decisionDigest string, res AnswerQuestionAndWeaveResult) {
	if s == nil || reqKey == "" {
		return
	}
	if _, exists := s.receipts[reqKey]; !exists && len(s.receiptOrder) >= maxWeaverReceiptCache {
		evict := s.receiptOrder[0]
		s.receiptOrder = s.receiptOrder[1:]
		delete(s.receipts, evict)
	}
	s.receipts[reqKey] = &weaveRequestReceipt{
		decisionDigest: decisionDigest,
		result:         cloneWeaveResult(res),
	}
	if !slices.Contains(s.receiptOrder, reqKey) {
		s.receiptOrder = append(s.receiptOrder, reqKey)
	}
}

func (s *managerWeaverState) recordResolvedLiveLocked(sid, evID, genRev string, q memoria.HandoffQuestion) {
	if s == nil || sid == "" || genRev == "" {
		return
	}
	cp := memoria.CloneHandoffQuestion(q)
	cp.Revision = nonEmpty(cp.Revision, genRev)
	rec := resolvedLiveRecord{
		SwarmID:       sid,
		QuestionID:    strings.TrimSpace(cp.QuestionID),
		DedupKey:      strings.TrimSpace(cp.DedupKey),
		EventID:       strings.TrimSpace(evID),
		EventRevision: genRev,
		Question:      cp,
	}
	if rec.EventID != "" {
		k := resolvedLiveStorageKey(sid, genRev, "ev", rec.EventID)
		rec.Key = k
		s.resolvedLive[k] = rec
	}
	if rec.QuestionID != "" {
		k := resolvedLiveStorageKey(sid, genRev, "id", rec.QuestionID)
		rec.Key = k
		s.resolvedLive[k] = rec
	}
	if rec.DedupKey != "" {
		k := resolvedLiveStorageKey(sid, genRev, "dk", rec.DedupKey)
		rec.Key = k
		s.resolvedLive[k] = rec
	}
}

func (s *managerWeaverState) lookupResolvedLiveForEvent(sid, qID, dedupKey, evID, genRev string) (memoria.HandoffQuestion, bool) {
	if s == nil || sid == "" || genRev == "" {
		return memoria.HandoffQuestion{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookupResolvedLiveForEventLocked(sid, qID, dedupKey, evID, genRev)
}

func (s *managerWeaverState) lookupResolvedLiveForEventLocked(sid, qID, dedupKey, evID, genRev string) (memoria.HandoffQuestion, bool) {
	if s == nil || sid == "" || genRev == "" {
		return memoria.HandoffQuestion{}, false
	}
	checkKey := func(kind, val string) (memoria.HandoffQuestion, bool) {
		if val == "" {
			return memoria.HandoffQuestion{}, false
		}
		if rec, ok := s.resolvedLive[resolvedLiveStorageKey(sid, genRev, kind, val)]; ok &&
			rec.SwarmID == sid && rec.EventRevision == genRev {
			return memoria.CloneHandoffQuestion(rec.Question), true
		}
		return memoria.HandoffQuestion{}, false
	}
	if q, ok := checkKey("ev", strings.TrimSpace(evID)); ok {
		return q, true
	}
	if q, ok := checkKey("id", strings.TrimSpace(qID)); ok {
		return q, true
	}
	if q, ok := checkKey("dk", strings.TrimSpace(dedupKey)); ok {
		return q, true
	}
	return memoria.HandoffQuestion{}, false
}

func (s *managerWeaverState) lookupWovenFollowUpLocked(sid, fuID string) (WeaveOutcome, bool) {
	if s == nil || sid == "" || fuID == "" {
		return WeaveOutcome{}, false
	}
	out, ok := s.wovenFollow[sid+"\x00"+fuID]
	if !ok {
		return WeaveOutcome{}, false
	}
	return cloneWeaveOutcome(out), true
}

func (s *managerWeaverState) indexedSwarmIDs(wsLocked bool) []string {
	if s == nil {
		return nil
	}
	if !wsLocked {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	seen := make(map[string]bool)
	var out []string
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id != "" && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, rec := range s.resolvedLive {
		add(rec.SwarmID)
	}
	for _, ent := range s.journal {
		if ent == nil {
			continue
		}
		for _, t := range ent.Targets {
			add(t.SwarmID)
		}
	}
	for _, r := range s.followUpResv {
		if r == nil {
			continue
		}
		add(r.OriginSwarmID)
		add(r.TargetSwarmID)
	}
	return out
}

func (s *managerWeaverState) recordWovenFollowUpLocked(sid, fuID string, out WeaveOutcome) {
	if s == nil || sid == "" || fuID == "" {
		return
	}
	s.wovenFollow[sid+"\x00"+fuID] = cloneWeaveOutcome(out)
}

func (s *managerWeaverState) lookupFollowUpReservationLocked(sid, fuID string) (*followUpReservation, bool) {
	if s == nil || sid == "" || fuID == "" {
		return nil, false
	}
	r, ok := s.followUpResv[sid+"\x00"+fuID]
	if !ok || r == nil {
		return nil, false
	}
	return cloneFollowUpReservation(r), true
}

func (s *managerWeaverState) putFollowUpReservationLocked(r *followUpReservation, stage string) error {
	if s == nil || r == nil || r.OriginSwarmID == "" || r.FollowUpID == "" {
		return nil
	}
	if s.testPersistErr != nil {
		if err := s.testPersistErr(stage); err != nil {
			return err
		}
	}
	k := r.OriginSwarmID + "\x00" + r.FollowUpID
	prev, hadPrev := s.followUpResv[k]
	_, hadDel := s.deletedResv[k]
	cp := cloneFollowUpReservation(r)
	cp.Key = k
	delete(s.deletedResv, k)
	s.followUpResv[k] = cp
	if err := s.persistLocked(); err != nil {
		if hadPrev {
			s.followUpResv[k] = prev
		} else {
			delete(s.followUpResv, k)
		}
		if hadDel {
			s.deletedResv[k] = true
		}
		return err
	}
	return nil
}

func (s *managerWeaverState) deleteFollowUpReservationLocked(sid, fuID string) error {
	if s == nil || sid == "" || fuID == "" {
		return nil
	}
	k := sid + "\x00" + fuID
	delete(s.followUpResv, k)
	s.deletedResv[k] = true
	return s.persistLocked()
}

func (s *managerWeaverState) putJournalEntryLocked(entry *weaveJournalEntry) error {
	if s == nil || entry == nil || entry.ReqKey == "" {
		return nil
	}
	delete(s.deletedJour, entry.ReqKey)
	if _, exists := s.journal[entry.ReqKey]; !exists {
		s.journalOrder = append(s.journalOrder, entry.ReqKey)
	}
	cp := cloneWeaveJournalEntry(entry)
	s.journal[entry.ReqKey] = cp
	if cp.Completed && cp.Result != nil {
		s.recordReceiptInMemLocked(entry.ReqKey, cp.DecisionDigest, *cp.Result)
	}
	return s.persistLocked()
}

func (s *managerWeaverState) deleteJournalEntryLocked(reqKey string) {
	if s == nil || reqKey == "" {
		return
	}
	delete(s.journal, reqKey)
	delete(s.receipts, reqKey)
	s.deletedJour[reqKey] = true
	_ = s.persistLocked()
}

func (m *Manager) applyLiveQuestionResolution(
	ctx context.Context,
	swarmID string,
	ent *unifiedQuestionEntry,
	targetStatus, reqID, decisionDigest string,
	resolvedQS []lsclient.AskQuestionEntry,
	verifyHost bool,
	now time.Time,
) error {
	if !ent.livePending {
		return nil
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return err
	}
	if verifyHost {
		if vErr := m.verifyWaitingAttention(ctx, ent.liveEvent); vErr != nil {
			return fmt.Errorf("%w: %v", ErrQuestionRevisionConflict, vErr)
		}
	}

	reqDigest := attentionDigest(swarmID, reqID)
	ls.mu.Lock()
	ev, found := ls.aggregate.PendingAttention(ent.liveEvent.ID)
	if !found {
		ls.mu.Unlock()
		return fmt.Errorf("%w: %w: attention %q no longer pending", ErrQuestionAlreadyAnswered, ErrQuestionRevisionConflict, ent.liveEvent.ID)
	}
	if ev.Revision != ent.liveEvent.Revision || ev.DecisionState != "" || !ls.aggregate.AttentionCurrent(ev) {
		ls.mu.Unlock()
		return ErrQuestionRevisionConflict
	}
	if receipt, dup := ls.aggregate.AttentionReceipt(reqDigest); dup {
		if receipt.DecisionDigest == decisionDigest && receipt.DecisionState == "applied" {
			ls.mu.Unlock()
			return nil
		}
		ls.mu.Unlock()
		return fmt.Errorf("%w: %w", ErrQuestionAlreadyAnswered, ErrQuestionRevisionConflict)
	}

	reserved, ok := ls.aggregate.ReserveAttention(ev, reqDigest, decisionDigest)
	if !ok {
		ls.mu.Unlock()
		return ErrQuestionRevisionConflict
	}
	if m.ls != nil && targetStatus == UnifiedQuestionStatusAnswered && reserved.ConversationID != "" && reserved.TrajectoryID != "" {
		if pErr := ls.persistStateLocked(); pErr != nil {
			ls.aggregate.CancelAttentionReservation(reserved)
			ls.mu.Unlock()
			return pErr
		}
		seq := ls.aggregate.BoardSeq()
		ls.mu.Unlock()
		m.notifyChange(swarmID, seq)

		if hErr := m.ls.HandleAskQuestion(ctx, reserved.ConversationID, reserved.TrajectoryID, reserved.StepIndex, resolvedQS); hErr != nil {
			ls.mu.Lock()
			ls.aggregate.CancelAttentionReservation(reserved)
			_ = ls.persistStateLocked()
			ls.mu.Unlock()
			return fmt.Errorf("%w: host acknowledgement failed: %v", ErrQuestionRevisionConflict, hErr)
		}

		ls.mu.Lock()
		if !ls.aggregate.AttentionCurrent(reserved) {
			ls.mu.Unlock()
			return ErrQuestionRevisionConflict
		}
	}

	if targetStatus == UnifiedQuestionStatusDismissed {
		_, err = ls.aggregate.ResolveAttention(reserved, " [DISMISSED BY USER]")
	} else {
		qs := resolvedQS
		if len(qs) == 0 {
			qs = []lsclient.AskQuestionEntry{{Question: nonEmpty(reserved.Summary, ent.liveHQ.Summary), Skipped: true}}
		}
		err = ls.aggregate.AnswerAttention(reserved, qs)
	}
	if err != nil {
		ls.mu.Unlock()
		return ErrQuestionRevisionConflict
	}
	ls.aggregate.Touch(now)
	err = ls.persistStateLocked()
	seq := ls.aggregate.BoardSeq()
	coord := ls.aggregate.Member(RoleCoordinator)
	swarmActive := ls.aggregate.Status() == SwarmStatusActive
	ls.mu.Unlock()
	m.notifyChange(swarmID, seq)
	if err != nil {
		return err
	}
	if swarmActive && coord != nil && coord.State != MemberStateKilled && coord.ConversationID != "" && m.waker != nil {
		m.waker.ScheduleEvent(wakeRequest{
			swarmID:    swarmID,
			memberName: RoleCoordinator,
			convID:     coord.ConversationID,
			modelEnum:  coord.ModelEnum,
			seq:        seq,
			reason:     fmt.Sprintf("human %s question %s", targetStatus, reserved.ID),
			urgent:     true,
			commitment: true,
		})
	}
	m.jevOnAttentionResolved(swarmID, reserved.ID, reserved.Kind, reserved.TaskName, targetStatus == UnifiedQuestionStatusAnswered, true)
	return nil
}
