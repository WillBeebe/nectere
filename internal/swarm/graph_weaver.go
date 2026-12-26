package swarm

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/weaverw5"
)

const (
	WeaveActionNoop              = "noop"
	WeaveActionParkBlocked       = "park_blocked"
	WeaveActionWeaveInPlace      = "weave_in_place"
	WeaveActionSpawnContinuation = "spawn_continuation"
	WeaveActionParkReady         = "park_ready"
)

// AnswerQuestionAndWeaveRequest resolves a unified human question across live
// attention and shared Memoria with optimistic CAS, then invokes the Fari 5
// Graph Weaver to either weave newly unblocked follow-up tasks in place or
// spawn a continuation swarm.
type AnswerQuestionAndWeaveRequest struct {
	SwarmID                string                          `json:"swarm_id,omitempty"`
	QuestionID             string                          `json:"question_id,omitempty"`
	DedupKey               string                          `json:"dedup_key,omitempty"`
	ExpectedRevision       string                          `json:"expected_revision,omitempty"`
	TrustedBypassRevision  bool                            `json:"-"`
	MatchAllByDedupKey     bool                            `json:"match_all_by_dedup_key,omitempty"`
	RequestID              string                          `json:"request_id,omitempty"`
	Status                 string                          `json:"status,omitempty"` // answered (default) | dismissed
	Answer                 string                          `json:"answer,omitempty"`
	Answers                []memoria.HandoffQuestionAnswer `json:"answers,omitempty"`
	AnsweredBy             string                          `json:"answered_by,omitempty"`
	SkipWeave              bool                            `json:"skip_weave,omitempty"`
	VerifyHostAction       bool                            `json:"verify_host_action,omitempty"`
	CoordinatorConvID      string                          `json:"coordinator_conversation_id,omitempty"`
	ContinuationAutoSettle *bool                           `json:"continuation_auto_settle,omitempty"`
	FollowUps              []memoria.HandoffFollowUp       `json:"-"`
}

// WeaveOutcome describes the Fari 5 weaver decision and actuation result for one
// unblocked follow-up.
type WeaveOutcome struct {
	FollowUpID               string   `json:"follow_up_id"`
	OriginSwarmID            string   `json:"origin_swarm_id"`
	Action                   string   `json:"action"`
	Reason                   string   `json:"reason,omitempty"`
	TargetSwarmID            string   `json:"target_swarm_id,omitempty"`
	WovenTaskNames           []string `json:"woven_task_names,omitempty"`
	ContinuationSwarmID      string   `json:"continuation_swarm_id,omitempty"`
	WaitingForOriginConflict bool     `json:"waiting_for_origin_conflict,omitempty"`
	WakeTurnLoop             bool     `json:"wake_turnloop,omitempty"`
}

// AnswerQuestionAndWeaveResult reports the resolved question state, storage
// mutations, and Graph Weaver outcomes.
type AnswerQuestionAndWeaveResult struct {
	Question              UnifiedQuestion   `json:"question"`
	Questions             []UnifiedQuestion `json:"questions,omitempty"`
	ResolvedLiveAttention bool              `json:"resolved_live_attention,omitempty"`
	UpdatedMemoria        bool              `json:"updated_memoria,omitempty"`
	IdempotentReplay      bool              `json:"idempotent_replay,omitempty"`
	MemoriaIndexVersion   string            `json:"memoria_index_version,omitempty"`
	RecordRevision        uint64            `json:"record_revision,omitempty"`
	Outcomes              []WeaveOutcome    `json:"outcomes,omitempty"`
	WovenSwarmIDs         []string          `json:"woven_swarm_ids,omitempty"`
	ContinuationSwarmIDs  []string          `json:"continuation_swarm_ids,omitempty"`
}

// AnswerUnifiedQuestion is an alias for AnswerQuestionAndWeave for unified inbox callers.
func (m *Manager) AnswerUnifiedQuestion(ctx context.Context, req AnswerQuestionAndWeaveRequest) (*AnswerQuestionAndWeaveResult, error) {
	return m.AnswerQuestionAndWeave(ctx, req)
}

// AnswerQuestionAndWeave atomically answers or dismisses a unified question across live
// attention and shared Memoria with optimistic CAS, then invokes the Fari 5 Graph Weaver.
func (m *Manager) AnswerQuestionAndWeave(ctx context.Context, req AnswerQuestionAndWeaveRequest) (*AnswerQuestionAndWeaveResult, error) {
	if m == nil {
		return nil, ErrQuestionNotFound
	}
	reqAnswers := cloneHandoffAnswers(req.Answers)
	reqFollowUps := cloneFollowUps(req.FollowUps)

	sidFilter := strings.TrimSpace(req.SwarmID)
	qIDFilter := strings.TrimSpace(req.QuestionID)
	dedupFilter := strings.TrimSpace(req.DedupKey)
	if qIDFilter == "" && dedupFilter == "" {
		return nil, fmt.Errorf("%w: question_id or dedup_key is required", memoria.ErrHandoffInvalid)
	}
	if req.MatchAllByDedupKey && dedupFilter == "" {
		return nil, fmt.Errorf("%w: match_all_by_dedup_key requires dedup_key", memoria.ErrHandoffInvalid)
	}
	targetStatus := strings.TrimSpace(req.Status)
	if targetStatus == "" {
		targetStatus = UnifiedQuestionStatusAnswered
	}
	if targetStatus != UnifiedQuestionStatusAnswered && targetStatus != UnifiedQuestionStatusDismissed {
		return nil, fmt.Errorf("%w: unsupported status %q", memoria.ErrHandoffInvalid, targetStatus)
	}
	if targetStatus == UnifiedQuestionStatusAnswered && strings.TrimSpace(req.Answer) == "" && len(reqAnswers) == 0 {
		return nil, fmt.Errorf("%w: answer or answers required", memoria.ErrHandoffInvalid)
	}
	if targetStatus == UnifiedQuestionStatusDismissed && len(reqAnswers) > 0 {
		return nil, fmt.Errorf("%w: structured answers not allowed when dismissing", memoria.ErrHandoffInvalid)
	}
	reqID := strings.TrimSpace(req.RequestID)
	if len(reqID) > 160 {
		return nil, fmt.Errorf("%w: request_id exceeds 160 characters", ErrQuestionRevisionConflict)
	}
	expRev := strings.TrimSpace(req.ExpectedRevision)
	if !req.TrustedBypassRevision && (reqID == "" || expRev == "") {
		return nil, fmt.Errorf("%w: expected_revision and request_id are required", ErrQuestionRevisionConflict)
	}
	if req.TrustedBypassRevision && reqID == "" {
		reqID = "trusted:" + rand.Text()
	}

	reqKey := attentionDigest(sidFilter, qIDFilter, dedupFilter, req.MatchAllByDedupKey, reqID)
	decisionDigest := attentionDigest(sidFilter, qIDFilter, dedupFilter, req.MatchAllByDedupKey, targetStatus, strings.TrimSpace(req.Answer), reqAnswers)

	ws := weaverStateForManager(m)
	ws.mu.Lock()
	defer ws.mu.Unlock()
	ws.syncFromDisk(true)

	if prevJ, ok := ws.journal[reqKey]; ok && prevJ != nil {
		if prevJ.DecisionDigest != decisionDigest {
			return nil, fmt.Errorf("%w: %w: request_id reused with conflicting answer payload", ErrQuestionAlreadyAnswered, ErrQuestionRevisionConflict)
		}
		if prevJ.Completed && prevJ.Result != nil {
			res := cloneWeaveResult(*prevJ.Result)
			res.IdempotentReplay = true
			return &res, nil
		}
		if !req.TrustedBypassRevision && expRev != "" && prevJ.ExpectedRev != "" && expRev != prevJ.ExpectedRev {
			return nil, fmt.Errorf("%w: expected_revision mismatch on retry", ErrQuestionRevisionConflict)
		}
		// Resume an incomplete partially-applied request without re-delivering completed steps.
		return m.executeWeaveJournalLocked(ctx, ws, prevJ, nil, nil, false)
	}
	if prev, ok := ws.receipts[reqKey]; ok {
		if prev.decisionDigest != decisionDigest {
			return nil, fmt.Errorf("%w: %w: request_id reused with conflicting answer payload", ErrQuestionAlreadyAnswered, ErrQuestionRevisionConflict)
		}
		cp := cloneWeaveResult(prev.result)
		cp.IdempotentReplay = true
		return &cp, nil
	}

	// Conjunctive primary target resolution; validate primary before cross-swarm fanout.
	type selectedTarget struct {
		entry     *unifiedQuestionEntry
		isPrimary bool
	}
	var selected []selectedTarget
	if !req.MatchAllByDedupKey {
		entries, err := m.collectUnifiedQuestionsLocked(sidFilter)
		if err != nil {
			return nil, err
		}
		for _, ent := range entries {
			uq := materializeUnifiedQuestion(ent)
			if matchesPrimarySelector(uq, qIDFilter, dedupFilter) {
				selected = append(selected, selectedTarget{entry: ent, isPrimary: true})
			}
		}
		if len(selected) == 0 {
			return nil, ErrQuestionNotFound
		}
		if len(selected) > 1 {
			return nil, fmt.Errorf("%w: selector matched %d swarms; specify swarm_id or match_all_by_dedup_key", ErrQuestionRevisionConflict, len(selected))
		}
	} else {
		allEntries, err := m.collectUnifiedQuestionsLocked("")
		if err != nil {
			return nil, err
		}
		seenPtr := make(map[*unifiedQuestionEntry]bool)
		for _, ent := range allEntries {
			if sidFilter != "" && ent.swarmID != sidFilter {
				continue
			}
			uq := materializeUnifiedQuestion(ent)
			if matchesPrimarySelector(uq, qIDFilter, dedupFilter) {
				seenPtr[ent] = true
				selected = append(selected, selectedTarget{entry: ent, isPrimary: true})
			}
		}
		if len(selected) == 0 {
			return nil, ErrQuestionNotFound
		}
		if sidFilter == "" && qIDFilter != "" && len(selected) > 1 {
			return nil, fmt.Errorf("%w: primary question_id matched %d swarms; specify swarm_id", ErrQuestionRevisionConflict, len(selected))
		}
		for _, ent := range allEntries {
			if seenPtr[ent] {
				continue
			}
			uq := materializeUnifiedQuestion(ent)
			if uq.DedupKey == dedupFilter && uq.Status == UnifiedQuestionStatusUnresolved {
				selected = append(selected, selectedTarget{entry: ent, isPrimary: false})
			}
		}
	}

	// Phase 1: Pre-validate ALL targets before reserving or mutating any live/host/Memoria state.
	preEntries := make(map[string]*unifiedQuestionEntry, len(selected))
	preQS := make(map[string][]lsclient.AskQuestionEntry, len(selected))
	targetsJournal := make([]weaveTargetJournal, 0, len(selected))

	for _, sel := range selected {
		ent := sel.entry
		uq := materializeUnifiedQuestion(ent)
		livePending := ent.hasLive && ent.livePending
		memUnres := ent.hasMem && ent.memHQ.Status == UnifiedQuestionStatusUnresolved
		liveRev := effectiveLiveRevision(ent)
		memRev := strings.TrimSpace(ent.memHQ.Revision)
		compRev := ComputeUnifiedQuestionRevision(liveRev, memRev)
		effectiveLivePending := livePending || (ent.hasLive && !ent.livePending && !ent.hasMem && ent.liveStatus == UnifiedQuestionStatusUnresolved)

		liveMatch := false
		memMatch := false
		if sel.isPrimary {
			if effectiveLivePending && expRev != "" {
				if memUnres && memRev != "" {
					liveMatch = expRev == compRev
				} else {
					liveMatch = expRev == liveRev
				}
			}
			if memUnres && expRev != "" {
				if effectiveLivePending && liveRev != "" {
					memMatch = expRev == compRev
				} else {
					memMatch = expRev == memRev
				}
			}
		} else {
			// Primary target passed CAS on expRev; validate each unresolved sibling against its own current state.
			liveMatch = effectiveLivePending
			memMatch = memUnres
		}

		evalOut, fErr := weaverw5.TryAppEvalWeaveAttention(weaverw5.F5WeaveAttentionIn{
			HasLiveAttention:    ent.hasLive,
			AttentionPending:    effectiveLivePending,
			LiveRevMatch:        liveMatch,
			HasMemoriaQuestion:  ent.hasMem,
			MemoriaUnresolved:   memUnres,
			MemoriaRevMatch:     memMatch,
			ReqIdPresent:        reqID != "",
			ExpectedRevPresent:  expRev != "",
			SameReqSameDecision: false,
			SameReqDiffDecision: false,
			TrustedBypass:       req.TrustedBypassRevision || !sel.isPrimary,
		})
		if fErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrQuestionRevisionConflict, fErr)
		}
		if evalOut.NotFound {
			return nil, ErrQuestionNotFound
		}
		if evalOut.AlreadyAnswered {
			return nil, fmt.Errorf("%w: %w: %s", ErrQuestionAlreadyAnswered, ErrQuestionRevisionConflict, uq.QuestionID)
		}
		if evalOut.RevisionConflict || !evalOut.Allowed {
			return nil, fmt.Errorf("%w: %s", ErrQuestionRevisionConflict, evalOut.Reason)
		}

		var resolvedQS []lsclient.AskQuestionEntry
		if evalOut.ResolveLive && ent.livePending && targetStatus == UnifiedQuestionStatusAnswered {
			attAnswers := toAttentionQuestionAnswers(req.Answer, reqAnswers)
			qs, vErr := validatedAnswers(ent.liveEvent, attAnswers)
			if vErr != nil {
				return nil, fmt.Errorf("%w: %v", memoria.ErrHandoffInvalid, vErr)
			}
			if req.VerifyHostAction {
				if vErr := m.verifyWaitingAttention(ctx, ent.liveEvent); vErr != nil {
					return nil, fmt.Errorf("%w: %v", ErrQuestionRevisionConflict, vErr)
				}
			}
			resolvedQS = qs
		}
		if evalOut.UpdateMemoria {
			if m.handoffs == nil || m.handoffs.store == nil || strings.TrimSpace(ent.memHQ.QuestionID) == "" {
				return nil, memoria.ErrHandoffNotFound
			}
			effAnsText := nonEmpty(strings.TrimSpace(req.Answer), summarizeHandoffAnswers(reqAnswers, uq.Prompts))
			if vErr := validateMemoriaQuestionAnswer(ent.memHQ, targetStatus, effAnsText, reqAnswers); vErr != nil {
				return nil, vErr
			}
		}

		var stagedDeps []memoria.HandoffFollowUp
		for _, fu := range m.snapshotStagedFollowUpsLocked(ent.swarmID)[ent.swarmID] {
			if followUpDependsOn(fu, uq.QuestionID, uq.DedupKey) ||
				(strings.TrimSpace(ent.liveEvent.ID) != "" && followUpDependsOn(fu, strings.TrimSpace(ent.liveEvent.ID), uq.DedupKey)) {
				stagedDeps = append(stagedDeps, memoria.CloneHandoffFollowUp(fu))
			}
		}
		tKey := unifiedQuestionMapKey(ent.swarmID, uq.DedupKey)
		preEntries[tKey] = ent
		preQS[tKey] = resolvedQS
		targetsJournal = append(targetsJournal, weaveTargetJournal{
			SwarmID:            ent.swarmID,
			QuestionID:         uq.QuestionID,
			MemoriaQuestionID:  strings.TrimSpace(ent.memHQ.QuestionID),
			DedupKey:           uq.DedupKey,
			IsPrimary:          sel.isPrimary,
			EventID:            strings.TrimSpace(ent.liveEvent.ID),
			LiveGenKey:         liveAttentionGenerationKey(ent.swarmID, ent.liveEvent, uq.DedupKey),
			ExpectedLiveRev:    liveRev,
			ExpectedMemRev:     memRev,
			WantResolveLive:    evalOut.ResolveLive,
			WantUpdateMemoria:  evalOut.UpdateMemoria,
			LivePending:        ent.livePending,
			UnblockedFollowUps: stagedDeps,
		})
	}

	now := m.nowForLineage().UTC().Round(0)
	var contAutoSettle *bool
	if req.ContinuationAutoSettle != nil {
		v := *req.ContinuationAutoSettle
		contAutoSettle = &v
	}
	jEntry := &weaveJournalEntry{
		ReqKey:                 reqKey,
		RequestID:              reqID,
		DecisionDigest:         decisionDigest,
		ExpectedRev:            expRev,
		TrustedBypassRevision:  req.TrustedBypassRevision,
		TargetStatus:           targetStatus,
		Answer:                 strings.TrimSpace(req.Answer),
		Answers:                reqAnswers,
		AnsweredBy:             strings.TrimSpace(req.AnsweredBy),
		SkipWeave:              req.SkipWeave,
		VerifyHostAction:       req.VerifyHostAction,
		CoordinatorConvID:      strings.TrimSpace(req.CoordinatorConvID),
		ContinuationAutoSettle: contAutoSettle,
		ExplicitFollowUps:      reqFollowUps,
		Now:                    now,
		Targets:                targetsJournal,
	}
	// Phase 2: Reserve durable journal state BEFORE any live/host or Memoria mutation.
	if pErr := ws.putJournalEntryLocked(jEntry); pErr != nil {
		return nil, pErr
	}
	return m.executeWeaveJournalLocked(ctx, ws, jEntry, preEntries, preQS, req.VerifyHostAction)
}

func validateMemoriaQuestionAnswer(q memoria.HandoffQuestion, targetStatus, trimmedAns string, reqAnswers []memoria.HandoffQuestionAnswer) error {
	trimmedAns = strings.TrimSpace(trimmedAns)
	if targetStatus == UnifiedQuestionStatusDismissed {
		if len(reqAnswers) > 0 {
			return fmt.Errorf("%w: structured answers not allowed when dismissing", memoria.ErrHandoffInvalid)
		}
		return nil
	}
	if len(q.Prompts) == 0 {
		if len(reqAnswers) > 0 {
			return fmt.Errorf("%w: structured answers require question prompts", memoria.ErrHandoffInvalid)
		}
		if trimmedAns == "" {
			return fmt.Errorf("%w: answer required", memoria.ErrHandoffInvalid)
		}
		return nil
	}
	if len(reqAnswers) == 0 {
		if len(q.Prompts) > 1 {
			return fmt.Errorf("%w: structured answers required for multi-prompt question", memoria.ErrHandoffInvalid)
		}
		if trimmedAns == "" {
			return fmt.Errorf("%w: answer required", memoria.ErrHandoffInvalid)
		}
		return nil
	}
	seen := make(map[int]bool, len(q.Prompts))
	for _, ans := range reqAnswers {
		if ans.QuestionIndex < 0 || ans.QuestionIndex >= len(q.Prompts) {
			return fmt.Errorf("%w: question_index %d out of range", memoria.ErrHandoffInvalid, ans.QuestionIndex)
		}
		if seen[ans.QuestionIndex] {
			return fmt.Errorf("%w: duplicate answer for question_index %d", memoria.ErrHandoffInvalid, ans.QuestionIndex)
		}
		seen[ans.QuestionIndex] = true
		if ans.Skipped {
			continue
		}
		p := q.Prompts[ans.QuestionIndex]
		validOpts := make(map[string]bool, len(p.Options))
		for _, o := range p.Options {
			validOpts[o.ID] = true
		}
		dedup := make([]string, 0, len(ans.SelectedOptionIDs))
		picked := make(map[string]bool, len(ans.SelectedOptionIDs))
		for _, rawID := range ans.SelectedOptionIDs {
			id := strings.TrimSpace(rawID)
			if id == "" || picked[id] {
				continue
			}
			if !validOpts[id] {
				return fmt.Errorf("%w: unknown option %q", memoria.ErrHandoffInvalid, id)
			}
			picked[id] = true
			dedup = append(dedup, id)
		}
		if !p.IsMultiSelect && len(dedup) > 1 {
			return fmt.Errorf("%w: multiple options selected for single-select prompt", memoria.ErrHandoffInvalid)
		}
		if len(dedup) == 0 && strings.TrimSpace(ans.WriteInResponse) == "" {
			return fmt.Errorf("%w: answer requires selection, write-in, or skip", memoria.ErrHandoffInvalid)
		}
	}
	for i := range q.Prompts {
		if !seen[i] {
			return fmt.Errorf("%w: missing answer for question_index %d", memoria.ErrHandoffInvalid, i)
		}
	}
	return nil
}

func matchesPrimarySelector(uq UnifiedQuestion, qIDFilter, dedupFilter string) bool {
	if qIDFilter != "" && uq.QuestionID != qIDFilter && uq.AttentionEventID != qIDFilter {
		return false
	}
	if dedupFilter != "" && uq.DedupKey != dedupFilter {
		return false
	}
	return qIDFilter != "" || dedupFilter != ""
}

func hasAnyJournalProgress(j *weaveJournalEntry) bool {
	if j == nil {
		return false
	}
	for _, t := range j.Targets {
		if t.LiveDone || t.MemoriaDone || t.WeaveDone {
			return true
		}
	}
	return false
}

func (m *Manager) executeWeaveJournalLocked(
	ctx context.Context,
	ws *managerWeaverState,
	jEntry *weaveJournalEntry,
	preEntries map[string]*unifiedQuestionEntry,
	preQS map[string][]lsclient.AskQuestionEntry,
	preverifiedHost bool,
) (*AnswerQuestionAndWeaveResult, error) {
	now := jEntry.Now
	if now.IsZero() {
		now = m.nowForLineage().UTC().Round(0)
		jEntry.Now = now
	}
	reqID := jEntry.RequestID
	ansText := strings.TrimSpace(jEntry.Answer)
	answers := cloneHandoffAnswers(jEntry.Answers)
	explicitFollowUps := cloneFollowUps(jEntry.ExplicitFollowUps)
	targetStatus := jEntry.TargetStatus

	needLookup := false
	for i := range jEntry.Targets {
		jt := &jEntry.Targets[i]
		tKey := unifiedQuestionMapKey(jt.SwarmID, jt.DedupKey)
		if preEntries[tKey] == nil {
			needLookup = true
			break
		}
	}
	if needLookup {
		entries, err := m.collectUnifiedQuestionsLocked("")
		if err != nil {
			return nil, err
		}
		if preEntries == nil {
			preEntries = make(map[string]*unifiedQuestionEntry, len(entries))
		}
		for _, ent := range entries {
			tKey := unifiedQuestionMapKey(ent.swarmID, ent.dedupKey)
			if preEntries[tKey] == nil {
				preEntries[tKey] = ent
			}
		}
	}

	result := AnswerQuestionAndWeaveResult{}
	resolvedQuestions := make([]UnifiedQuestion, 0, len(jEntry.Targets))

	persistOrClean := func() {
		if hasAnyJournalProgress(jEntry) {
			_ = ws.putJournalEntryLocked(jEntry)
		} else {
			ws.deleteJournalEntryLocked(jEntry.ReqKey)
		}
	}

	for i := range jEntry.Targets {
		jt := &jEntry.Targets[i]
		sid := jt.SwarmID
		tKey := unifiedQuestionMapKey(sid, jt.DedupKey)
		ent := preEntries[tKey]

		var uq UnifiedQuestion
		if ent != nil {
			uq = materializeUnifiedQuestion(ent)
		} else {
			uq = UnifiedQuestion{
				QuestionID:       jt.QuestionID,
				DedupKey:         jt.DedupKey,
				SwarmID:          sid,
				AttentionEventID: jt.EventID,
			}
		}
		effAnsText := nonEmpty(ansText, summarizeHandoffAnswers(answers, uq.Prompts))

		// Phase 3a: Live attention resolution (run once; skip cleanly on retry if LiveDone).
		if jt.WantResolveLive && !jt.LiveDone {
			if ent == nil || !ent.hasLive {
				persistOrClean()
				return nil, ErrQuestionNotFound
			}
			// Guard against concurrent revision shift between attempts.
			curLiveRev := effectiveLiveRevision(ent)
			if jt.ExpectedLiveRev != "" && curLiveRev != jt.ExpectedLiveRev && (ent.livePending || jt.LivePending) {
				persistOrClean()
				return nil, ErrQuestionRevisionConflict
			}
			resolvedQS := preQS[tKey]
			if len(resolvedQS) == 0 && ent.livePending && targetStatus == UnifiedQuestionStatusAnswered {
				attAnswers := toAttentionQuestionAnswers(ansText, answers)
				qs, vErr := validatedAnswers(ent.liveEvent, attAnswers)
				if vErr != nil {
					persistOrClean()
					return nil, fmt.Errorf("%w: %v", memoria.ErrHandoffInvalid, vErr)
				}
				resolvedQS = qs
			}
			if err := m.applyLiveQuestionResolution(ctx, sid, ent, targetStatus, reqID, jEntry.DecisionDigest, resolvedQS, jEntry.VerifyHostAction && !preverifiedHost, now); err != nil {
				persistOrClean()
				return nil, err
			}
			updatedHQ := attentionEventToHandoffQuestion(sid, ent.liveEvent, targetStatus, now)
			updatedHQ.Answer = effAnsText
			updatedHQ.Answers = cloneHandoffAnswers(answers)
			updatedHQ.AnsweredBy = jEntry.AnsweredBy
			updatedHQ.AnswerRequestID = reqID
			tNow := now
			updatedHQ.AnsweredAt = &tNow
			updatedHQ.Revision = firstNonEmpty(jt.ExpectedLiveRev, jt.LiveGenKey, updatedHQ.Revision)
			ws.recordResolvedLiveLocked(sid, firstNonEmpty(jt.EventID, ent.liveEvent.ID), jt.LiveGenKey, updatedHQ)

			jt.LiveDone = true
			jt.LiveApplied = true
			if pErr := ws.putJournalEntryLocked(jEntry); pErr != nil {
				return nil, pErr
			}
		}
		if jt.LiveDone && jt.LiveApplied {
			result.ResolvedLiveAttention = true
		}

		// Phase 3b: Memoria update (preserve captured CAS and original trust policy across retries).
		unblocked := cloneFollowUps(jt.UnblockedFollowUps)
		if jt.WantUpdateMemoria && !jt.MemoriaDone {
			memReq := memoria.AnswerHandoffQuestionRequest{
				SwarmID:               sid,
				QuestionID:            firstNonEmpty(jt.MemoriaQuestionID, jt.QuestionID),
				ExpectedQuestionRev:   jt.ExpectedMemRev,
				TrustedBypassRevision: jEntry.TrustedBypassRevision,
				RequestID:             "inbox:" + reqID + ":" + sid,
				Status:                targetStatus,
				Answer:                effAnsText,
				Answers:               cloneHandoffAnswers(answers),
				AnsweredBy:            jEntry.AnsweredBy,
				Now:                   now,
			}
			ansRes, aErr := m.AnswerMemoriaHandoffQuestion(memReq)
			if aErr != nil {
				persistOrClean()
				if errors.Is(aErr, memoria.ErrHandoffRevisionConflict) {
					return nil, fmt.Errorf("%w: %v", ErrQuestionRevisionConflict, aErr)
				}
				return nil, aErr
			}
			jt.MemoriaDone = true
			jt.MemoriaApplied = true
			jt.MemoriaIndexVersion = ansRes.IndexVersion
			for _, rec := range ansRes.UpdatedRecords {
				if rec != nil && rec.SwarmID == sid {
					jt.MemoriaRecRevision = rec.Revision
				}
			}
			var newlyUnblocked []memoria.HandoffFollowUp
			for _, fv := range ansRes.UnblockedFollowUp {
				if fv.SwarmID == sid {
					newlyUnblocked = append(newlyUnblocked, memoria.CloneHandoffFollowUp(fv.FollowUp))
				}
			}
			mergedUnblocked := make([]memoria.HandoffFollowUp, 0, len(newlyUnblocked)+len(jt.UnblockedFollowUps))
			seenFU := make(map[string]bool)
			for _, f := range newlyUnblocked {
				if id := strings.TrimSpace(f.FollowUpID); id != "" {
					seenFU[id] = true
				}
				mergedUnblocked = append(mergedUnblocked, memoria.CloneHandoffFollowUp(f))
			}
			for _, f := range jt.UnblockedFollowUps {
				if id := strings.TrimSpace(f.FollowUpID); id != "" && seenFU[id] {
					continue
				}
				mergedUnblocked = append(mergedUnblocked, memoria.CloneHandoffFollowUp(f))
			}
			jt.UnblockedFollowUps = mergedUnblocked
			unblocked = cloneFollowUps(mergedUnblocked)
			if pErr := ws.putJournalEntryLocked(jEntry); pErr != nil {
				return nil, pErr
			}
		}
		if jt.MemoriaDone && jt.MemoriaApplied {
			result.UpdatedMemoria = true
			if jt.MemoriaIndexVersion != "" {
				result.MemoriaIndexVersion = jt.MemoriaIndexVersion
			}
			if jt.MemoriaRecRevision > 0 {
				result.RecordRevision = jt.MemoriaRecRevision
			}
		}

		// Phase 3c: Dynamic Graph Weaving (resumable per follow-up; skips if already WeaveDone).
		var outcomes []WeaveOutcome
		if !jEntry.SkipWeave {
			if jt.WeaveDone {
				outcomes = cloneWeaveOutcomes(jt.Outcomes)
			} else {
				var wErr error
				outcomes, wErr = m.weaveUnblockedFollowUpsLocked(ctx, ws, sid, uq.QuestionID, uq.DedupKey, uq.Summary, effAnsText, targetStatus, jEntry.CoordinatorConvID, jEntry.ContinuationAutoSettle, unblocked, explicitFollowUps, now)
				if wErr != nil {
					persistOrClean()
					return nil, wErr
				}
				jt.WeaveDone = true
				jt.Outcomes = cloneWeaveOutcomes(outcomes)
				if pErr := ws.putJournalEntryLocked(jEntry); pErr != nil {
					return nil, pErr
				}
			}
			for _, o := range outcomes {
				result.Outcomes = append(result.Outcomes, cloneWeaveOutcome(o))
				if o.Action == WeaveActionWeaveInPlace && o.TargetSwarmID != "" && !slices.Contains(result.WovenSwarmIDs, o.TargetSwarmID) {
					result.WovenSwarmIDs = append(result.WovenSwarmIDs, o.TargetSwarmID)
				}
				if o.Action == WeaveActionSpawnContinuation && o.ContinuationSwarmID != "" && !slices.Contains(result.ContinuationSwarmIDs, o.ContinuationSwarmID) {
					result.ContinuationSwarmIDs = append(result.ContinuationSwarmIDs, o.ContinuationSwarmID)
				}
			}
		}

		after := cloneUnifiedQuestion(uq)
		after.Status = targetStatus
		after.Answer = effAnsText
		after.Answers = cloneHandoffAnswers(answers)
		after.AnsweredBy = jEntry.AnsweredBy
		after.AnswerRequestID = reqID
		tNow := now
		after.AnsweredAt = &tNow
		after.UpdatedAt = now
		if result.RecordRevision > 0 {
			after.MemoriaRecordRevision = result.RecordRevision
		}
		if refreshed, rErr := m.lookupUnifiedQuestionExact(sid, uq.QuestionID, uq.DedupKey, true); rErr == nil && refreshed != nil {
			after = cloneUnifiedQuestion(*refreshed)
		}
		resolvedQuestions = append(resolvedQuestions, after)
	}

	if len(resolvedQuestions) > 0 {
		result.Question = cloneUnifiedQuestion(resolvedQuestions[0])
		result.Questions = cloneUnifiedQuestions(resolvedQuestions)
	}
	jEntry.Completed = true
	jEntry.Result = cloneWeaveResultPtr(&result)
	if pErr := ws.putJournalEntryLocked(jEntry); pErr != nil {
		return nil, pErr
	}
	out := cloneWeaveResult(result)
	return &out, nil
}

// WeaveFollowUpsForSwarm runs the Fari 5 Graph Weaver directly for resolved follow-ups
// of swarmID without re-answering a question.
func (m *Manager) WeaveFollowUpsForSwarm(
	ctx context.Context,
	swarmID, resolvedQuestionID, resolvedDedupKey, resolvedAnswerText string,
	explicitFollowUps []memoria.HandoffFollowUp,
	continuationAutoSettle *bool,
) ([]WeaveOutcome, error) {
	if m == nil || strings.TrimSpace(swarmID) == "" {
		return nil, memoria.ErrHandoffInvalid
	}
	ws := weaverStateForManager(m)
	ws.mu.Lock()
	defer ws.mu.Unlock()
	ws.syncFromDisk(true)
	now := m.nowForLineage().UTC().Round(0)
	outcomes, err := m.weaveUnblockedFollowUpsLocked(ctx, ws, strings.TrimSpace(swarmID), strings.TrimSpace(resolvedQuestionID), strings.TrimSpace(resolvedDedupKey), resolvedQuestionID, strings.TrimSpace(resolvedAnswerText), UnifiedQuestionStatusAnswered, "", continuationAutoSettle, nil, cloneFollowUps(explicitFollowUps), now)
	if err != nil {
		return nil, err
	}
	return cloneWeaveOutcomes(outcomes), nil
}

func (m *Manager) weaveUnblockedFollowUpsLocked(
	ctx context.Context,
	ws *managerWeaverState,
	originSwarmID, qID, dedupKey, qSummary, answerText, targetStatus, callerCoordConv string,
	continuationAutoSettle *bool,
	unblockedFromMem, explicitFollowUps []memoria.HandoffFollowUp,
	now time.Time,
) ([]WeaveOutcome, error) {
	if ws != nil && ws.testBeforeWeaveErr != nil {
		if tErr := ws.testBeforeWeaveErr(); tErr != nil {
			return nil, tErr
		}
	}
	// Gather all candidate follow-ups for originSwarmID without duplicating.
	byID := make(map[string]memoria.HandoffFollowUp)
	var rec *memoria.SwarmHandoffRecord
	if m.handoffs != nil && m.handoffs.store != nil {
		if loaded, err := m.handoffs.store.Load(originSwarmID); err == nil && loaded != nil {
			rec = loaded
		}
	}
	var repoReceipts []memoria.RepoReceipt
	var allQuestions []memoria.HandoffQuestion
	if rec != nil {
		repoReceipts = cloneRepoReceipts(rec.RepoReceipts)
		allQuestions = rec.AllQuestions()
		for _, fu := range rec.FollowUps {
			byID[strings.TrimSpace(fu.FollowUpID)] = memoria.CloneHandoffFollowUp(fu)
		}
	}
	for _, fu := range unblockedFromMem {
		if id := strings.TrimSpace(fu.FollowUpID); id != "" {
			byID[id] = memoria.CloneHandoffFollowUp(fu)
		}
	}
	staged := m.snapshotStagedFollowUpsLocked(originSwarmID)[originSwarmID]
	for _, fu := range staged {
		if id := strings.TrimSpace(fu.FollowUpID); id != "" {
			if _, exists := byID[id]; !exists {
				byID[id] = memoria.CloneHandoffFollowUp(fu)
			}
		}
	}
	for _, fu := range explicitFollowUps {
		if id := strings.TrimSpace(fu.FollowUpID); id != "" {
			if _, exists := byID[id]; !exists {
				byID[id] = memoria.CloneHandoffFollowUp(fu)
			}
		}
	}
	if ws != nil {
		for _, resv := range ws.followUpResv {
			if resv == nil || resv.Completed || resv.OriginSwarmID != originSwarmID || resv.FollowUp == nil {
				continue
			}
			if id := strings.TrimSpace(resv.FollowUpID); id != "" {
				if _, exists := byID[id]; !exists {
					byID[id] = memoria.CloneHandoffFollowUp(*resv.FollowUp)
				}
			}
		}
	}
	if len(byID) == 0 {
		return nil, nil
	}

	// Build unified question status list for this swarm so live-swarm follow-ups evaluate deps accurately.
	entries, _ := m.collectUnifiedQuestionsLocked(originSwarmID)
	mergedQuestions := make([]memoria.HandoffQuestion, 0, len(entries)+len(allQuestions))
	seenQ := make(map[string]bool)
	for _, ent := range entries {
		uq := materializeUnifiedQuestion(ent)
		hq := memoria.HandoffQuestion{
			QuestionID: uq.QuestionID,
			DedupKey:   uq.DedupKey,
			Status:     uq.Status,
		}
		if qID != "" && (uq.QuestionID == qID || uq.AttentionEventID == qID) || (dedupKey != "" && uq.DedupKey == dedupKey) {
			hq.Status = targetStatus
		}
		seenQ[hq.DedupKey] = true
		mergedQuestions = append(mergedQuestions, hq)
	}
	for _, hq := range allQuestions {
		if !seenQ[hq.DedupKey] {
			mergedQuestions = append(mergedQuestions, hq)
		}
	}

	ids := slices.Sorted(maps.Keys(byID))
	var outcomes []WeaveOutcome
	for _, fuID := range ids {
		fu := byID[fuID]
		if !followUpDependsOn(fu, qID, dedupKey) {
			continue
		}
		if _, alreadyWoven := ws.lookupWovenFollowUpLocked(originSwarmID, fuID); alreadyWoven {
			continue
		}
		if fu.Status == memoria.HandoffFollowUpStatusChained || fu.Status == memoria.HandoffFollowUpStatusCompleted ||
			fu.Status == memoria.HandoffFollowUpStatusCancelled || strings.TrimSpace(fu.ChainedSwarmID) != "" {
			continue
		}

		// Reconcile any previously reserved/dispatched follow-up by stable operation identity before re-dispatching.
		resv, hasResv := ws.lookupFollowUpReservationLocked(originSwarmID, fuID)
		if hasResv && resv.Completed {
			continue
		}
		if hasResv {
			if resv.Dispatched && resv.TargetSwarmID != "" {
				if mErr := m.reconcileDispatchedFollowUpLocked(ctx, ws, originSwarmID, fuID, resv, &rec, now); mErr != nil {
					return nil, mErr
				}
				if resv.Outcome != nil {
					outcomes = append(outcomes, cloneWeaveOutcome(*resv.Outcome))
				}
				continue
			}
			recovered, recOutcome, rErr := m.recoverPreDispatchWorkLocked(ctx, ws, originSwarmID, fuID, fu, resv, &rec, now)
			if rErr != nil {
				return nil, rErr
			}
			if recovered {
				if recOutcome != nil {
					outcomes = append(outcomes, cloneWeaveOutcome(*recOutcome))
				}
				continue
			}
		}

		classified := ClassifyFollowUpWithFari5(fu, mergedQuestions, repoReceipts)
		allDepsResolved := true
		for _, dep := range fu.DependsOnQuestions {
			d := strings.TrimSpace(dep)
			if d == "" {
				continue
			}
			foundDep := false
			for _, hq := range mergedQuestions {
				if hq.QuestionID == d || (hq.DedupKey != "" && hq.DedupKey == d) {
					foundDep = true
					if hq.Status != UnifiedQuestionStatusAnswered && hq.Status != UnifiedQuestionStatusDismissed {
						allDepsResolved = false
					}
					break
				}
			}
			if !foundDep {
				allDepsResolved = false
			}
		}

		originSnap, originExists := m.inspectOriginSwarmForWeave(originSwarmID)
		pathsValid := true
		for _, p := range fu.OwnedPaths {
			if hasInvalidFollowUpPath(p) {
				pathsValid = false
				break
			}
		}
		var cleanOwned []string
		if pathsValid && len(fu.OwnedPaths) > 0 {
			var pErr error
			cleanOwned, pErr = SanitizePathList(fu.OwnedPaths)
			if pErr != nil {
				pathsValid = false
			}
		}

		pathsConflict := false
		exceedsBudget := false
		originActive := originExists && originSnap.status == SwarmStatusActive
		originPaused := originExists && originSnap.paused
		originClosing := !originExists || (originSnap.status != SwarmStatusActive)
		originHasCoord := originExists && originSnap.coordConvID != ""

		if originExists && pathsValid && len(cleanOwned) > 0 {
			if len(originSnap.pathEnvelope) > 0 {
				if _, _, envErr := ValidateTaskPathsAgainstEnvelope(fuID, cleanOwned, nil, false, originSnap.depth, originSnap.pathEnvelope, "", false); envErr != nil {
					pathsConflict = true
				}
			}
			if !pathsConflict {
				pathsConflict = m.checkOriginAndMeshPathConflict(ws, originSwarmID, cleanOwned)
			}
		}
		if originExists && originSnap.taskCount+1 > maxNexumPlanRevisionTasks {
			exceedsBudget = true
		}

		decOut, dErr := weaverw5.TryAppDecideWeaveAction(weaverw5.F5WeaveDecisionIn{
			HasFollowup:             true,
			SkipWeave:               false,
			AlreadyChainedOrWoven:   false,
			AllQuestionDepsResolved: allDepsResolved,
			RequiresCleanRepos:      fu.RequiresCleanRepos,
			RepoBlocked:             classified.Classification == memoria.HandoffFollowUpClassParkWeaving && classified.Status == memoria.HandoffFollowUpStatusParked && allDepsResolved && fu.RequiresCleanRepos,
			PathsValid:              pathsValid,
			OriginSwarmExists:       originExists,
			OriginSwarmActive:       originActive,
			OriginSwarmPaused:       originPaused,
			OriginSwarmClosing:      originClosing,
			OriginHasCoordinator:    originHasCoord,
			PathsConflictInflight:   pathsConflict,
			ExceedsLiveTaskBudget:   exceedsBudget,
			AutoSpawnContinuation:   fu.AutoChain,
		})
		if dErr != nil {
			return nil, dErr
		}

		outcome := WeaveOutcome{
			FollowUpID:               fuID,
			OriginSwarmID:            originSwarmID,
			Action:                   decOut.Action,
			Reason:                   decOut.Reason,
			WaitingForOriginConflict: decOut.WaitOriginConflict,
			WakeTurnLoop:             decOut.WakeTurnloop,
		}

		boundLabel := formatQuestionResolutionLabel(nonEmpty(qSummary, qID), targetStatus, answerText)
		if decOut.Action != WeaveActionWeaveInPlace && decOut.Action != WeaveActionSpawnContinuation {
			outcomes = append(outcomes, outcome)
			continue
		}

		// Reserve follow-up with deterministic operation identity BEFORE dispatch or continuation spawn.
		opID := computeWeaveOperationID(originSwarmID, fuID)
		resv = &followUpReservation{
			OperationID:   opID,
			OriginSwarmID: originSwarmID,
			FollowUpID:    fuID,
			Action:        decOut.Action,
			FollowUp:      cloneFollowUpPtr(&fu),
		}
		if decOut.Action == WeaveActionWeaveInPlace {
			resv.PlannedTaskName = chooseWeaveTaskName(originSnap, fu)
			resv.TargetSwarmID = originSwarmID
		} else {
			resv.PlannedTaskName = plannedContinuationTaskName(fu)
			resv.CoordConvID = chooseContinuationCoordConvID(m, originSwarmID, originSnap.coordConvID, callerCoordConv, fuID, opID)
		}
		if rErr := ws.putFollowUpReservationLocked(resv, "reserve"); rErr != nil {
			return nil, rErr
		}
		if ws.testAfterReserveErr != nil {
			if aErr := ws.testAfterReserveErr(originSwarmID, fuID); aErr != nil {
				return nil, aErr
			}
		}

		switch decOut.Action {
		case WeaveActionWeaveInPlace:
			taskName, wErr := m.executeWeaveInPlace(ws, originSwarmID, fu, resv.PlannedTaskName, originSnap.coordConvID, opID, cleanOwned, boundLabel, now)
			if wErr != nil {
				// Reconcile only if our exact planned task carrying our operation identity exists.
				if resv.PlannedTaskName != "" && m.verifiedWovenTaskExists(originSwarmID, resv.PlannedTaskName, opID) {
					outcome.TargetSwarmID = originSwarmID
					outcome.WovenTaskNames = []string{resv.PlannedTaskName}
					resv.Dispatched = true
					resv.TargetSwarmID = originSwarmID
					resv.WovenTaskNames = []string{resv.PlannedTaskName}
					resv.Outcome = cloneWeaveOutcomePtr(&outcome)
					break
				}
				// If a concurrent unrelated same-name task appeared in origin between plan & create,
				// choose a non-colliding suffixed task name and retry live weave when origin is still active/disjoint.
				if resv.PlannedTaskName != "" && m.hasAnyTaskNamed(originSwarmID, resv.PlannedTaskName) {
					if reSnap, reExists := m.inspectOriginSwarmForWeave(originSwarmID); reExists && reSnap.status == SwarmStatusActive && !reSnap.paused && reSnap.coordConvID != "" {
						altName := chooseWeaveTaskName(reSnap, fu)
						if altName != resv.PlannedTaskName && !m.checkOriginAndMeshPathConflict(ws, originSwarmID, cleanOwned) {
							resv.PlannedTaskName = altName
							if rpErr := ws.putFollowUpReservationLocked(resv, "reserve_rename"); rpErr != nil {
								return nil, rpErr
							}
							if altCreated, altErr := m.executeWeaveInPlace(ws, originSwarmID, fu, resv.PlannedTaskName, reSnap.coordConvID, opID, cleanOwned, boundLabel, now); altErr == nil {
								outcome.TargetSwarmID = originSwarmID
								outcome.WovenTaskNames = []string{altCreated}
								resv.Dispatched = true
								resv.TargetSwarmID = originSwarmID
								resv.WovenTaskNames = []string{altCreated}
								resv.Outcome = cloneWeaveOutcomePtr(&outcome)
								break
							} else {
								wErr = altErr
							}
						}
					}
				}
				// Recheck live path conflicts cleanly before falling back; fail closed if AutoChain is disabled.
				fallbackWaitConflict := false
				if reSnap, reExists := m.inspectOriginSwarmForWeave(originSwarmID); reExists {
					if reSnap.status == SwarmStatusActive && len(cleanOwned) > 0 {
						if len(reSnap.pathEnvelope) > 0 {
							if _, _, envErr := ValidateTaskPathsAgainstEnvelope(fuID, cleanOwned, nil, false, reSnap.depth, reSnap.pathEnvelope, "", false); envErr != nil {
								fallbackWaitConflict = true
							}
						}
						if !fallbackWaitConflict {
							fallbackWaitConflict = m.checkOriginAndMeshPathConflict(ws, originSwarmID, cleanOwned)
						}
					}
				} else if len(cleanOwned) > 0 {
					fallbackWaitConflict = true
				}
				if !fu.AutoChain {
					_ = ws.deleteFollowUpReservationLocked(originSwarmID, fuID)
					return nil, wErr
				}
				resv.Action = WeaveActionSpawnContinuation
				resv.TargetSwarmID = ""
				resv.PlannedTaskName = plannedContinuationTaskName(fu)
				resv.CoordConvID = chooseContinuationCoordConvID(m, originSwarmID, originSnap.coordConvID, callerCoordConv, fuID, opID)
				if pErr := ws.putFollowUpReservationLocked(resv, "fallback"); pErr != nil {
					_ = ws.deleteFollowUpReservationLocked(originSwarmID, fuID)
					return nil, pErr
				}
				contID, sErr := m.executeSpawnContinuation(ctx, ws, originSwarmID, originSnap, rec, fu, cleanOwned, resv.PlannedTaskName, resv.CoordConvID, opID, boundLabel, continuationAutoSettle, fallbackWaitConflict, now)
				if sErr != nil {
					_ = ws.deleteFollowUpReservationLocked(originSwarmID, fuID)
					return nil, sErr
				}
				outcome.Action = WeaveActionSpawnContinuation
				outcome.Reason = "live weave deferred to continuation swarm: " + wErr.Error()
				outcome.WaitingForOriginConflict = fallbackWaitConflict
				outcome.ContinuationSwarmID = contID
				outcome.TargetSwarmID = contID
				resv.Dispatched = true
				resv.TargetSwarmID = contID
				resv.ContinuationSwarmID = contID
				resv.WovenTaskNames = []string{resv.PlannedTaskName}
				resv.Outcome = cloneWeaveOutcomePtr(&outcome)
			} else {
				outcome.TargetSwarmID = originSwarmID
				outcome.WovenTaskNames = []string{taskName}
				resv.Dispatched = true
				resv.TargetSwarmID = originSwarmID
				resv.WovenTaskNames = []string{taskName}
				resv.Outcome = cloneWeaveOutcomePtr(&outcome)
			}

		case WeaveActionSpawnContinuation:
			contID, sErr := m.executeSpawnContinuation(ctx, ws, originSwarmID, originSnap, rec, fu, cleanOwned, resv.PlannedTaskName, resv.CoordConvID, opID, boundLabel, continuationAutoSettle, decOut.WaitOriginConflict, now)
			if sErr != nil {
				_ = ws.deleteFollowUpReservationLocked(originSwarmID, fuID)
				return nil, sErr
			}
			outcome.ContinuationSwarmID = contID
			outcome.TargetSwarmID = contID
			resv.Dispatched = true
			resv.TargetSwarmID = contID
			resv.ContinuationSwarmID = contID
			resv.WovenTaskNames = []string{resv.PlannedTaskName}
			resv.Outcome = cloneWeaveOutcomePtr(&outcome)
		}

		// Persist dispatched target before attempting Memoria chaining so retries reconcile this exact target.
		if pErr := ws.putFollowUpReservationLocked(resv, "dispatched"); pErr != nil {
			return nil, pErr
		}
		if cErr := m.finalizeFollowUpReservationLocked(ctx, ws, originSwarmID, fuID, resv, &rec, now); cErr != nil {
			return nil, cErr
		}
		outcomes = append(outcomes, outcome)
	}
	return outcomes, nil
}

type weaveOriginInfo struct {
	title               string
	status              string
	paused              bool
	depth               int
	taskCount           int
	coordConvID         string
	workspaceURIs       []string
	pathEnvelope        []string
	existingTaskNames   map[string]bool
	defaultWitnessCount int
	defaultWitnessStrat string
	strictCrossFamily   bool
	guidedReview        bool
	permissionPolicy    string
	placementPolicy     string
	pathLeaseMode       string
	autoSettle          bool
	autoDispatch        bool
	autoEscalate        bool
	maxAutoRework       int
	infraRetryBudget    int
}

func (m *Manager) inspectOriginSwarmForWeave(swarmID string) (weaveOriginInfo, bool) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return weaveOriginInfo{}, false
	}
	if err := m.rlockHydrated(ls); err != nil {
		return weaveOriginInfo{}, false
	}
	defer ls.mu.RUnlock()

	coordConv := ls.aggregate.CoordinatorConvID()
	if coord := ls.aggregate.Member(RoleCoordinator); coord != nil && coord.State != MemberStateKilled && coord.ConversationID != "" {
		coordConv = coord.ConversationID
	} else {
		coordConv = ""
	}
	var envelope []string
	if lin := ls.aggregate.Lineage(); lin != nil {
		envelope = slices.Clone(lin.PathEnvelope)
	}
	existing := make(map[string]bool, ls.aggregate.TaskCount())
	for _, tn := range ls.aggregate.TaskOrder() {
		existing[tn] = true
	}
	return weaveOriginInfo{
		title:               ls.aggregate.Title(),
		status:              ls.aggregate.Status(),
		paused:              ls.aggregate.Paused(),
		depth:               ls.depth,
		taskCount:           ls.aggregate.TaskCount(),
		coordConvID:         coordConv,
		workspaceURIs:       ls.aggregate.WorkspaceURIs(),
		pathEnvelope:        envelope,
		existingTaskNames:   existing,
		defaultWitnessCount: ls.aggregate.DefaultWitnessCount(),
		defaultWitnessStrat: ls.aggregate.DefaultWitnessStrategy(),
		strictCrossFamily:   ls.aggregate.RequireStrictCrossFamily(),
		guidedReview:        ls.aggregate.GuidedReview(),
		permissionPolicy:    ls.aggregate.PermissionPolicy(),
		placementPolicy:     ls.aggregate.PlacementPolicy(),
		pathLeaseMode:       ls.aggregate.PathLeaseMode(),
		autoSettle:          ls.aggregate.AutoSettle(),
		autoDispatch:        ls.aggregate.AutoDispatch(),
		autoEscalate:        ls.aggregate.AutoEscalate(),
		maxAutoRework:       ls.aggregate.MaxAutoRework(),
		infraRetryBudget:    ls.aggregate.InfraRetryBudget(),
	}, true
}

func (m *Manager) checkOriginAndMeshPathConflict(ws *managerWeaverState, originSwarmID string, cleanOwned []string) bool {
	if len(cleanOwned) == 0 {
		return false
	}
	if ws != nil && ws.testPathConflictErr != nil {
		return true
	}
	ls, err := m.getLiveShallow(originSwarmID)
	if err != nil {
		return true
	}
	if rErr := m.rlockHydrated(ls); rErr != nil {
		return true
	}
	conflict := findLocalTaskPathOverlapLocked(ls, "", cleanOwned)
	wsURIs := ls.aggregate.WorkspaceURIs()
	probeReq := ls.buildPathLeaseReqLocked(&TaskRecord{
		Name:       "weave_probe_" + sanitizeName(cleanOwned[0]),
		OwnedPaths: cleanOwned,
	}, "")
	ls.mu.RUnlock()
	if conflict != nil {
		return true
	}
	if m.pathIndex != nil {
		if c, cErr := m.pathIndex.CheckConflict(wsURIs, probeReq); cErr != nil || c != nil {
			return true
		}
	}
	return false
}

func computeWeaveOperationID(originSwarmID, fuID string) string {
	d := attentionDigest("weave-op-v1", originSwarmID, fuID)
	if len(d) > 16 {
		d = d[:16]
	}
	return "wop-" + d
}

func chooseWeaveTaskName(origin weaveOriginInfo, fu memoria.HandoffFollowUp) string {
	baseName := sanitizeName("weave_" + firstNonEmpty(fu.FollowUpID, fu.Title, "followup"))
	if baseName == "" {
		baseName = "weave_followup"
	}
	taskName := baseName
	for suffix := 2; origin.existingTaskNames[taskName]; suffix++ {
		taskName = fmt.Sprintf("%s_%d", baseName, suffix)
	}
	return taskName
}

func plannedContinuationTaskName(fu memoria.HandoffFollowUp) string {
	t := sanitizeName("weave_" + nonEmpty(fu.FollowUpID, "continuation"))
	if t == "" {
		return "weave_continuation"
	}
	return t
}

func weaveOperationTag(opID string) string {
	op := strings.TrimSpace(opID)
	if op == "" {
		return ""
	}
	return "[weave_op:" + op + "]"
}

func weaveTaskScope(opID string) string {
	op := strings.TrimSpace(opID)
	if op == "" {
		return ""
	}
	return "weave/" + op
}

func taskHasOperationID(t *TaskRecord, opID string) bool {
	if t == nil || strings.TrimSpace(opID) == "" {
		return false
	}
	return strings.TrimSpace(t.Scope) == weaveTaskScope(opID) &&
		strings.Contains(t.AcceptanceCriteria, weaveOperationTag(opID))
}

func swarmMatchesOperation(s *SwarmSnapshot, originSwarmID, fuID, opID string) bool {
	op := strings.TrimSpace(opID)
	if s == nil || s.SwarmID == originSwarmID || s.Status == SwarmStatusCancelled || op == "" {
		return false
	}
	if !strings.Contains(s.Constraints, weaveOperationTag(op)) {
		return false
	}
	if originSwarmID != "" && !strings.Contains(s.Constraints, "Continuation of swarm "+originSwarmID) {
		return false
	}
	if id := strings.TrimSpace(fuID); id != "" && !strings.Contains(s.Constraints, "follow_up="+id) {
		return false
	}
	return true
}

func chooseContinuationCoordConvID(m *Manager, originSwarmID, originCoordConv, callerCoordConv, fuID, opID string) string {
	base := strings.TrimSpace(callerCoordConv)
	if base == "" {
		base = strings.TrimSpace(originCoordConv)
	}
	if base == "" {
		base = "weaver-coord-" + sanitizeName(originSwarmID)
	}
	if callerCoordConv == "" {
		return fmt.Sprintf("%s:weave:%s:%s", base, sanitizeName(fuID), opID)
	}
	if existing, role, ok := m.ResolveByConversation(base); ok && role == RoleCoordinator && existing != nil &&
		existing.Status != SwarmStatusCancelled && !swarmMatchesOperation(existing, originSwarmID, fuID, opID) {
		return fmt.Sprintf("%s:weave:%s:%s", base, sanitizeName(fuID), opID)
	}
	// Filter lightweight summaries first so unrelated cold historical swarms are never
	// hydrated; only inspect non-cancelled historical/active swarms whose CoordinatorConvID
	// matches base (non-active history must still be checked to avoid reusing a retired coordinator conv).
	for _, sum := range m.ListSwarmSummaries() {
		if sum.SwarmID == "" || sum.CoordinatorConvID != base || sum.Status == SwarmStatusCancelled {
			continue
		}
		if s, ok := m.GetSwarmReadOnly(sum.SwarmID); ok && s != nil &&
			s.Status != SwarmStatusCancelled && !swarmMatchesOperation(s, originSwarmID, fuID, opID) {
			return fmt.Sprintf("%s:weave:%s:%s", base, sanitizeName(fuID), opID)
		}
	}
	return base
}

func (m *Manager) hasAnyTaskNamed(swarmID, taskName string) bool {
	if m == nil || swarmID == "" || taskName == "" {
		return false
	}
	snap, ok := m.GetSwarm(swarmID)
	if !ok || snap == nil {
		return false
	}
	_, exists := snap.Tasks[taskName]
	return exists
}

func (m *Manager) verifiedWovenTaskExists(swarmID, taskName, opID string) bool {
	if m == nil || swarmID == "" || taskName == "" || opID == "" {
		return false
	}
	snap, ok := m.GetSwarm(swarmID)
	if !ok || snap == nil {
		return false
	}
	tRec, exists := snap.Tasks[taskName]
	return exists && taskHasOperationID(tRec, opID)
}

func findVerifiedContinuationByOpID(m *Manager, originSwarmID, fuID, opID, coordConvID, plannedTaskName string) *SwarmSnapshot {
	if m == nil || opID == "" {
		return nil
	}
	var fallback *SwarmSnapshot
	if coordConvID != "" {
		if snap, role, ok := m.ResolveByConversation(coordConvID); ok && role == RoleCoordinator &&
			swarmMatchesOperation(snap, originSwarmID, fuID, opID) {
			if plannedTaskName != "" {
				if tr, ok := snap.Tasks[plannedTaskName]; ok && taskHasOperationID(tr, opID) {
					return snap
				}
			}
			fallback = snap
		}
	}
	var candidates []*SwarmSnapshot
	if coordConvID != "" {
		// Filter summaries first so unrelated cold historical swarms are never hydrated,
		// while still recovering completed/historical continuations matching coordConvID.
		for _, sum := range m.ListSwarmSummaries() {
			if sum.SwarmID != "" && sum.CoordinatorConvID == coordConvID && sum.Status != SwarmStatusCancelled {
				if s, ok := m.GetSwarmReadOnly(sum.SwarmID); ok && s != nil {
					candidates = append(candidates, s)
				}
			}
		}
	} else {
		// Empty coordConvID prefers active swarms; fall back to full history only if no active match exists.
		candidates = m.ListActiveSwarms()
		if !slices.ContainsFunc(candidates, func(s *SwarmSnapshot) bool {
			return swarmMatchesOperation(s, originSwarmID, fuID, opID)
		}) {
			candidates = m.ListSwarms()
		}
	}
	for _, s := range candidates {
		if !swarmMatchesOperation(s, originSwarmID, fuID, opID) {
			continue
		}
		if coordConvID != "" && s.CoordinatorConvID != coordConvID {
			continue
		}
		if plannedTaskName != "" {
			if tr, ok := s.Tasks[plannedTaskName]; ok && taskHasOperationID(tr, opID) {
				return s
			}
		}
		if fallback == nil {
			fallback = s
		}
	}
	return fallback
}

func (m *Manager) recoverPreDispatchWorkLocked(
	ctx context.Context,
	ws *managerWeaverState,
	originSwarmID, fuID string,
	fu memoria.HandoffFollowUp,
	resv *followUpReservation,
	recPtr **memoria.SwarmHandoffRecord,
	now time.Time,
) (bool, *WeaveOutcome, error) {
	if resv == nil || resv.Dispatched || strings.TrimSpace(resv.OperationID) == "" {
		return false, nil, nil
	}
	switch resv.Action {
	case WeaveActionWeaveInPlace:
		if resv.PlannedTaskName == "" || !m.verifiedWovenTaskExists(originSwarmID, resv.PlannedTaskName, resv.OperationID) {
			return false, nil, nil
		}
		out := WeaveOutcome{
			FollowUpID:     fuID,
			OriginSwarmID:  originSwarmID,
			Action:         WeaveActionWeaveInPlace,
			Reason:         "origin swarm active with disjoint paths: weaving into live DAG",
			TargetSwarmID:  originSwarmID,
			WovenTaskNames: []string{resv.PlannedTaskName},
			WakeTurnLoop:   true,
		}
		resv.Dispatched = true
		resv.TargetSwarmID = originSwarmID
		resv.WovenTaskNames = []string{resv.PlannedTaskName}
		resv.Outcome = cloneWeaveOutcomePtr(&out)
		if pErr := ws.putFollowUpReservationLocked(resv, "dispatched"); pErr != nil {
			return false, nil, pErr
		}
		if fErr := m.finalizeFollowUpReservationLocked(ctx, ws, originSwarmID, fuID, resv, recPtr, now); fErr != nil {
			return false, nil, fErr
		}
		return true, &out, nil

	case WeaveActionSpawnContinuation:
		if resv.CoordConvID == "" {
			return false, nil, nil
		}
		taskName := nonEmpty(resv.PlannedTaskName, plannedContinuationTaskName(fu))
		contSnap := findVerifiedContinuationByOpID(m, originSwarmID, fuID, resv.OperationID, resv.CoordConvID, taskName)
		if contSnap == nil {
			return false, nil, nil
		}
		taskRec, hasTask := contSnap.Tasks[taskName]
		if !hasTask || !taskHasOperationID(taskRec, resv.OperationID) {
			if len(contSnap.Tasks) == 0 && swarmMatchesOperation(contSnap, originSwarmID, fuID, resv.OperationID) {
				m.cleanupOrphanContinuationSwarm(ctx, contSnap.SwarmID, contSnap.CoordinatorConvID)
				return false, nil, nil
			}
			return false, nil, fmt.Errorf("%w: continuation swarm %s missing verified planned task %q (%s)", ErrQuestionRevisionConflict, contSnap.SwarmID, taskName, resv.OperationID)
		}
		out := WeaveOutcome{
			FollowUpID:               fuID,
			OriginSwarmID:            originSwarmID,
			Action:                   WeaveActionSpawnContinuation,
			Reason:                   "recovered spawned continuation swarm by operation identity",
			TargetSwarmID:            contSnap.SwarmID,
			ContinuationSwarmID:      contSnap.SwarmID,
			WovenTaskNames:           []string{taskName},
			WaitingForOriginConflict: contSnap.Paused,
			WakeTurnLoop:             true,
		}
		resv.Dispatched = true
		resv.TargetSwarmID = contSnap.SwarmID
		resv.ContinuationSwarmID = contSnap.SwarmID
		resv.WovenTaskNames = []string{taskName}
		resv.Outcome = cloneWeaveOutcomePtr(&out)
		if pErr := ws.putFollowUpReservationLocked(resv, "dispatched"); pErr != nil {
			return false, nil, pErr
		}
		if fErr := m.finalizeFollowUpReservationLocked(ctx, ws, originSwarmID, fuID, resv, recPtr, now); fErr != nil {
			return false, nil, fErr
		}
		return true, &out, nil
	}
	return false, nil, nil
}

func (m *Manager) executeWeaveInPlace(
	ws *managerWeaverState,
	originSwarmID string,
	fu memoria.HandoffFollowUp,
	taskName, coordConvID, opID string,
	cleanOwned []string,
	boundLabel string,
	now time.Time,
) (string, error) {
	if ws != nil && ws.testBeforeInPlaceErr != nil {
		if err := ws.testBeforeInPlaceErr(originSwarmID); err != nil {
			return "", err
		}
	}
	req := CreateTaskRequest{
		SwarmID:            originSwarmID,
		CallerConvID:       coordConvID,
		Name:               taskName,
		Scope:              weaveTaskScope(opID),
		Purpose:            formatWeavePurpose(fu, boundLabel),
		AcceptanceCriteria: formatWeaveAcceptance(fu, boundLabel, opID),
		OwnedPaths:         slices.Clone(cleanOwned),
		ReadOnly:           len(cleanOwned) == 0,
	}
	created, err := m.CreateTasksBatch(originSwarmID, coordConvID, []CreateTaskRequest{req})
	if err != nil {
		return "", err
	}
	if len(created) > 0 {
		taskName = created[0].Name
	}

	if ls, lErr := m.getLiveShallow(originSwarmID); lErr == nil && m.lockHydrated(ls) == nil {
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindChat,
			Action:   "graph_woven",
			Author:   "graph-weaver",
			TaskName: taskName,
			Text:     fmt.Sprintf("Graph Weaver dynamically wove task %q for follow-up %q (%s).", taskName, fu.FollowUpID, boundLabel),
		})
		ls.aggregate.Touch(now)
		ls.dirtySet.MarkMeta()
		_ = ls.persistStateLocked()
		seq := ls.aggregate.BoardSeq()
		coord := ls.aggregate.Member(RoleCoordinator)
		active := ls.aggregate.Status() == SwarmStatusActive
		ls.mu.Unlock()
		m.notifyChange(originSwarmID, seq)
		if active && coord != nil && coord.State != MemberStateKilled && coord.ConversationID != "" && m.waker != nil {
			m.waker.ScheduleEvent(wakeRequest{
				swarmID:    originSwarmID,
				memberName: RoleCoordinator,
				convID:     coord.ConversationID,
				modelEnum:  coord.ModelEnum,
				seq:        seq,
				reason:     fmt.Sprintf("graph_weaver wove task %s", taskName),
				urgent:     true,
				commitment: true,
			})
		}
	}
	return taskName, nil
}

func (m *Manager) executeSpawnContinuation(
	ctx context.Context,
	ws *managerWeaverState,
	originSwarmID string,
	origin weaveOriginInfo,
	rec *memoria.SwarmHandoffRecord,
	fu memoria.HandoffFollowUp,
	cleanOwned []string,
	taskName, coordConv, opID, boundLabel string,
	continuationAutoSettle *bool,
	waitOriginConflict bool,
	now time.Time,
) (string, error) {
	if opID == "" {
		opID = computeWeaveOperationID(originSwarmID, fu.FollowUpID)
	}
	if coordConv == "" {
		coordConv = chooseContinuationCoordConvID(m, originSwarmID, origin.coordConvID, "", fu.FollowUpID, opID)
	}
	if taskName == "" {
		taskName = plannedContinuationTaskName(fu)
	}

	var env []string
	if len(cleanOwned) > 0 {
		validated, err := ValidatePathEnvelope(cleanOwned, nil)
		if err != nil {
			return "", err
		}
		env = validated
	}
	autoSettle := origin.autoSettle
	if continuationAutoSettle != nil {
		autoSettle = *continuationAutoSettle
	}
	autoDisp := origin.autoDispatch
	if !origin.autoSettle && continuationAutoSettle == nil {
		autoSettle = true
	}

	wsURIs := slices.Clone(origin.workspaceURIs)
	if len(wsURIs) == 0 && rec != nil {
		for _, rr := range rec.RepoReceipts {
			if k := strings.TrimSpace(rr.WorkspaceKey); k != "" && !slices.Contains(wsURIs, k) {
				wsURIs = append(wsURIs, k)
			}
		}
	}

	title := nonEmpty(strings.TrimSpace(fu.Title), "Continuation: "+nonEmpty(origin.title, originSwarmID))
	purpose := formatWeavePurpose(fu, boundLabel)
	constraints := formatWeaveConstraints(fu, boundLabel, originSwarmID, waitOriginConflict, opID)

	initReq := InitSwarmRequest{
		Title:                    title,
		GoalPurpose:              purpose,
		Constraints:              constraints,
		PermissionPolicy:         origin.permissionPolicy,
		PlacementPolicy:          origin.placementPolicy,
		PathLeaseMode:            origin.pathLeaseMode,
		AutoSettle:               autoSettle,
		AutoDispatch:             &autoDisp,
		AutoEscalate:             boolPtrVal(origin.autoEscalate || autoSettle),
		MaxAutoRework:            origin.maxAutoRework,
		InfraRetryBudget:         origin.infraRetryBudget,
		DefaultWitnessStrategy:   origin.defaultWitnessStrat,
		DefaultWitnessCount:      origin.defaultWitnessCount,
		RequireStrictCrossFamily: origin.strictCrossFamily,
		GuidedReview:             origin.guidedReview,
		WorkspaceURIs:            wsURIs,
		PathEnvelope:             env,
		CoordinatorConvID:        coordConv,
	}
	contSnap, err := m.InitSwarm(ctx, initReq)
	if err != nil {
		return "", err
	}

	if waitOriginConflict {
		ls, lErr := m.getLiveShallow(contSnap.SwarmID)
		if lErr != nil {
			m.cleanupOrphanContinuationSwarm(ctx, contSnap.SwarmID, contSnap.CoordinatorConvID)
			return "", fmt.Errorf("graph_weaver: lookup continuation %s for conflict pause: %w", contSnap.SwarmID, lErr)
		}
		if lockErr := m.lockHydrated(ls); lockErr != nil {
			m.cleanupOrphanContinuationSwarm(ctx, contSnap.SwarmID, contSnap.CoordinatorConvID)
			return "", fmt.Errorf("graph_weaver: lock continuation %s for conflict pause: %w", contSnap.SwarmID, lockErr)
		}
		ls.aggregate.SetPaused(true)
		ls.aggregate.Touch(now)
		ls.dirtySet.MarkMeta()
		var pErr error
		if ws != nil && ws.testPausePersistErr != nil {
			pErr = ws.testPausePersistErr()
		}
		if pErr == nil {
			pErr = ls.persistStateLocked()
		}
		ls.mu.Unlock()
		if pErr != nil {
			m.cleanupOrphanContinuationSwarm(ctx, contSnap.SwarmID, contSnap.CoordinatorConvID)
			return "", fmt.Errorf("graph_weaver: persist conflict pause on continuation %s: %w", contSnap.SwarmID, pErr)
		}
	}

	if ws != nil && ws.testBeforeBatchErr != nil {
		err = ws.testBeforeBatchErr()
	} else {
		_, err = m.CreateTasksBatch(contSnap.SwarmID, contSnap.CoordinatorConvID, []CreateTaskRequest{{
			SwarmID:            contSnap.SwarmID,
			CallerConvID:       contSnap.CoordinatorConvID,
			Name:               taskName,
			Scope:              weaveTaskScope(opID),
			Purpose:            purpose,
			AcceptanceCriteria: formatWeaveAcceptance(fu, boundLabel, opID),
			OwnedPaths:         slices.Clone(cleanOwned),
			ReadOnly:           len(cleanOwned) == 0,
		}})
	}
	if err != nil {
		m.cleanupOrphanContinuationSwarm(ctx, contSnap.SwarmID, contSnap.CoordinatorConvID)
		return "", err
	}

	if ls, lErr := m.getLiveShallow(contSnap.SwarmID); lErr == nil && m.lockHydrated(ls) == nil {
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindChat,
			Action:   "continuation_spawned",
			Author:   "graph-weaver",
			TaskName: taskName,
			Text:     fmt.Sprintf("Spawned continuation swarm %s for origin %s follow-up %q (%s).", contSnap.SwarmID, originSwarmID, fu.FollowUpID, boundLabel),
			Meta: map[string]string{
				"origin_swarm_id": originSwarmID,
				"follow_up_id":    fu.FollowUpID,
			},
		})
		ls.aggregate.Touch(now)
		ls.dirtySet.MarkMeta()
		_ = ls.persistStateLocked()
		seq := ls.aggregate.BoardSeq()
		ls.mu.Unlock()
		m.notifyChange(contSnap.SwarmID, seq)
	}
	return contSnap.SwarmID, nil
}

func (m *Manager) cleanupOrphanContinuationSwarm(ctx context.Context, contSwarmID, coordConvID string) {
	if m == nil || strings.TrimSpace(contSwarmID) == "" {
		return
	}
	if coordConvID == "" {
		if snap, ok := m.GetSwarm(contSwarmID); ok {
			coordConvID = snap.CoordinatorConvID
		}
	}
	if coordConvID != "" {
		_, _ = m.FinishSwarmWithOptions(ctx, contSwarmID, coordConvID, SwarmStatusCancelled, true)
	}
}

func hasFollowUpInRecord(rec *memoria.SwarmHandoffRecord, fuID string) bool {
	if rec == nil || fuID == "" {
		return false
	}
	for _, fu := range rec.FollowUps {
		if strings.TrimSpace(fu.FollowUpID) == fuID {
			return true
		}
	}
	return false
}

func (m *Manager) reconcileDispatchedFollowUpLocked(
	ctx context.Context,
	ws *managerWeaverState,
	originSwarmID, fuID string,
	resv *followUpReservation,
	recPtr **memoria.SwarmHandoffRecord,
	now time.Time,
) error {
	if resv == nil || !resv.Dispatched || resv.TargetSwarmID == "" {
		return nil
	}
	if resv.ContinuationSwarmID != "" {
		if snap, ok := m.GetSwarm(resv.ContinuationSwarmID); !ok || snap.Status == SwarmStatusCancelled {
			// Prior continuation is gone; clear stale reservation cleanly.
			_ = ws.deleteFollowUpReservationLocked(originSwarmID, fuID)
			return fmt.Errorf("%w: prior continuation swarm %s no longer exists", ErrQuestionRevisionConflict, resv.ContinuationSwarmID)
		}
	}
	return m.finalizeFollowUpReservationLocked(ctx, ws, originSwarmID, fuID, resv, recPtr, now)
}

func (m *Manager) finalizeFollowUpReservationLocked(
	ctx context.Context,
	ws *managerWeaverState,
	originSwarmID, fuID string,
	resv *followUpReservation,
	recPtr **memoria.SwarmHandoffRecord,
	now time.Time,
) error {
	if err := m.markFollowUpWoven(ctx, ws, originSwarmID, fuID, resv.TargetSwarmID, resv.ContinuationSwarmID, recPtr, now); err != nil {
		return err
	}
	resv.ChainedInMemoria = true
	resv.Completed = true
	if resv.Outcome != nil {
		ws.recordWovenFollowUpLocked(originSwarmID, fuID, *resv.Outcome)
	}
	return ws.putFollowUpReservationLocked(resv, "final")
}

func (m *Manager) markFollowUpWoven(
	ctx context.Context,
	ws *managerWeaverState,
	originSwarmID, fuID, targetSwarmID, contSwarmID string,
	recPtr **memoria.SwarmHandoffRecord,
	now time.Time,
) error {
	if m.handoffs == nil {
		return nil
	}
	if recPtr != nil && *recPtr != nil && hasFollowUpInRecord(*recPtr, fuID) {
		if ws != nil && ws.testBeforeMarkChained != nil {
			ws.testBeforeMarkChained(originSwarmID, fuID)
		}
		updatedRec, err := m.MarkHandoffFollowUpChained(memoria.MarkFollowUpChainedRequest{
			SwarmID:                originSwarmID,
			FollowUpID:             fuID,
			ExpectedRecordRevision: (*recPtr).Revision,
			ChainedSwarmID:         targetSwarmID,
			RequestID:              "weave:" + originSwarmID + ":" + fuID + ":" + targetSwarmID,
			Now:                    now,
		})
		if err != nil {
			if errors.Is(err, memoria.ErrHandoffRevisionConflict) && m.handoffs.store != nil {
				if latest, lErr := m.handoffs.store.Load(originSwarmID); lErr == nil && latest != nil {
					*recPtr = latest
					for _, fu := range latest.FollowUps {
						if strings.TrimSpace(fu.FollowUpID) != fuID {
							continue
						}
						if (fu.ChainedSwarmID != "" && fu.ChainedSwarmID != targetSwarmID) ||
							fu.Status == memoria.HandoffFollowUpStatusCompleted ||
							fu.Status == memoria.HandoffFollowUpStatusCancelled {
							// Another manager won the race cleanly: discard our orphan continuation and sync local cache.
							if contSwarmID != "" {
								m.cleanupOrphanContinuationSwarm(ctx, contSwarmID, "")
							}
							_ = ws.deleteFollowUpReservationLocked(originSwarmID, fuID)
							m.handoffs.mu.Lock()
							m.handoffs.followUps[originSwarmID] = cloneFollowUps(latest.FollowUps)
							m.handoffs.mu.Unlock()
						}
						break
					}
				}
				return fmt.Errorf("%w: mark follow-up %s chained: %v", ErrQuestionRevisionConflict, fuID, err)
			}
			return err
		}
		if updatedRec != nil {
			*recPtr = updatedRec
		}
	}

	m.handoffs.mu.Lock()
	fus := m.handoffs.followUps[originSwarmID]
	for i := range fus {
		if strings.TrimSpace(fus[i].FollowUpID) == fuID {
			fus[i].Status = memoria.HandoffFollowUpStatusChained
			fus[i].ChainedSwarmID = targetSwarmID
			tNow := now
			fus[i].WovenAt = &tNow
		}
	}
	m.handoffs.mu.Unlock()
	return nil
}

func followUpDependsOn(fu memoria.HandoffFollowUp, qID, dedupKey string) bool {
	if len(fu.DependsOnQuestions) == 0 {
		return false
	}
	for _, dep := range fu.DependsOnQuestions {
		d := strings.TrimSpace(dep)
		if d != "" && ((qID != "" && d == qID) || (dedupKey != "" && d == dedupKey)) {
			return true
		}
	}
	return false
}

func formatQuestionResolutionLabel(summary, status, answerText string) string {
	s := ClampF5UTF8(summary, 96)
	a := ClampF5UTF8(answerText, 160)
	if status == UnifiedQuestionStatusDismissed {
		if a == "" {
			return fmt.Sprintf("Human dismissed [%s]", s)
		}
		return fmt.Sprintf("Human dismissed [%s]: %s", s, a)
	}
	return fmt.Sprintf("Human answer [%s]: %s", s, a)
}

func formatWeavePurpose(fu memoria.HandoffFollowUp, boundLabel string) string {
	base := strings.TrimSpace(fu.GoalPurpose)
	if base == "" {
		base = strings.TrimSpace(fu.Title)
	}
	return base + " | " + boundLabel
}

func formatWeaveAcceptance(fu memoria.HandoffFollowUp, boundLabel, opID string) string {
	var parts []string
	parts = append(parts, boundLabel)
	if c := strings.TrimSpace(fu.Constraints); c != "" {
		parts = append(parts, "Constraints: "+c)
	}
	if tag := weaveOperationTag(opID); tag != "" {
		parts = append(parts, tag)
	}
	parts = append(parts, "Verify cleanly with tests and independent witness review.")
	return strings.Join(parts, "; ")
}

func formatWeaveConstraints(fu memoria.HandoffFollowUp, boundLabel, originSwarmID string, waitOriginConflict bool, opID string) string {
	var parts []string
	parts = append(parts, "Continuation of swarm "+originSwarmID)
	if id := strings.TrimSpace(fu.FollowUpID); id != "" {
		parts = append(parts, "follow_up="+id)
	}
	if tag := weaveOperationTag(opID); tag != "" {
		parts = append(parts, tag)
	}
	parts = append(parts, boundLabel)
	if waitOriginConflict {
		parts = append(parts, "Wait on active conflicting leases from "+originSwarmID)
	}
	if c := strings.TrimSpace(fu.Constraints); c != "" {
		parts = append(parts, c)
	}
	return strings.Join(parts, "; ")
}

func toAttentionQuestionAnswers(answer string, answers []memoria.HandoffQuestionAnswer) []AttentionQuestionAnswer {
	if len(answers) == 0 {
		return []AttentionQuestionAnswer{{QuestionIndex: 0, WriteInResponse: strings.TrimSpace(answer)}}
	}
	out := make([]AttentionQuestionAnswer, 0, len(answers))
	for _, a := range answers {
		out = append(out, AttentionQuestionAnswer{
			QuestionIndex:     a.QuestionIndex,
			SelectedOptionIDs: slices.Clone(a.SelectedOptionIDs),
			WriteInResponse:   strings.TrimSpace(a.WriteInResponse),
			Skipped:           a.Skipped,
		})
	}
	return out
}

func cloneWeaveOutcome(o WeaveOutcome) WeaveOutcome {
	cp := o
	cp.WovenTaskNames = slices.Clone(o.WovenTaskNames)
	return cp
}

func cloneWeaveOutcomePtr(o *WeaveOutcome) *WeaveOutcome {
	if o == nil {
		return nil
	}
	cp := cloneWeaveOutcome(*o)
	return &cp
}

func cloneWeaveOutcomes(in []WeaveOutcome) []WeaveOutcome {
	if len(in) == 0 {
		return nil
	}
	out := make([]WeaveOutcome, len(in))
	for i, o := range in {
		out[i] = cloneWeaveOutcome(o)
	}
	return out
}

func cloneWeaveResult(res AnswerQuestionAndWeaveResult) AnswerQuestionAndWeaveResult {
	cp := res
	cp.Question = cloneUnifiedQuestion(res.Question)
	cp.Questions = cloneUnifiedQuestions(res.Questions)
	cp.Outcomes = cloneWeaveOutcomes(res.Outcomes)
	cp.WovenSwarmIDs = slices.Clone(res.WovenSwarmIDs)
	cp.ContinuationSwarmIDs = slices.Clone(res.ContinuationSwarmIDs)
	return cp
}

func cloneWeaveResultPtr(res *AnswerQuestionAndWeaveResult) *AnswerQuestionAndWeaveResult {
	if res == nil {
		return nil
	}
	cp := cloneWeaveResult(*res)
	return &cp
}

func cloneFollowUpPtr(fu *memoria.HandoffFollowUp) *memoria.HandoffFollowUp {
	if fu == nil {
		return nil
	}
	cp := memoria.CloneHandoffFollowUp(*fu)
	return &cp
}

func cloneFollowUpReservation(r *followUpReservation) *followUpReservation {
	if r == nil {
		return nil
	}
	cp := *r
	cp.WovenTaskNames = slices.Clone(r.WovenTaskNames)
	cp.FollowUp = cloneFollowUpPtr(r.FollowUp)
	cp.Outcome = cloneWeaveOutcomePtr(r.Outcome)
	return &cp
}

func boolPtrVal(v bool) *bool { return &v }
