package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

// ResolvePendingAttention and ResolvePendingAttentionAnswers serve trusted
// in-process callers. Interactive clients must use ResolveAttentionDecision.
func (m *Manager) ResolvePendingAttention(ctx context.Context, swarmID, eventID string, allow bool, answerText string) error {
	return m.resolveAttentionDecision(ctx, swarmID, eventID, AttentionDecision{Allow: &allow, Answer: answerText}, true)
}

func (m *Manager) ResolvePendingAttentionAnswers(ctx context.Context, swarmID, eventID string, answers []AttentionQuestionAnswer) error {
	if len(answers) == 0 {
		return errors.New("at least one question answer is required")
	}
	return m.resolveAttentionDecision(ctx, swarmID, eventID, AttentionDecision{Answers: answers}, true)
}

func (m *Manager) postAttentionGuidanceLocked(ls *liveSwarm, ev AttentionEvent, postGuidance string) (*wakeRequest, error) {
	swarmID, eventID := ls.swarmID, ev.ID
	var wakeCoord *wakeRequest
	if postGuidance != "" {
		msgText := fmt.Sprintf("@%s [User guidance for %s (%s)]: %s", RoleCoordinator, eventID, ev.Kind, postGuidance)
		entry, err := m.appendBoardLocked(ls, BoardEntry{
			Kind:         BoardKindChat,
			Action:       "attention_guidance",
			Author:       "user",
			Mentions:     []string{RoleCoordinator},
			TaskName:     ev.TaskName,
			AccordGateID: ev.GateID,
			Text:         msgText,
			Meta: map[string]string{
				"attention_id":   eventID,
				"attention_kind": ev.Kind,
			},
		})
		if err != nil {
			return nil, err
		}
		if ls.aggregate.Status() == SwarmStatusActive {
			if coord := ls.aggregate.Member(RoleCoordinator); coord != nil && coord.State != MemberStateKilled && coord.ConversationID != "" {
				wakeCoord = &wakeRequest{
					swarmID:      swarmID,
					memberName:   RoleCoordinator,
					convID:       coord.ConversationID,
					modelEnum:    coord.ModelEnum,
					seq:          entry.Seq,
					reason:       fmt.Sprintf("user guidance on %s (%s): %s", ev.Kind, eventID, truncateText(postGuidance, 120)),
					actionPrompt: fmt.Sprintf("- [USER ESCALATION GUIDANCE] Event %q (%s): %s. Act on this guidance and update the swarm accordingly.", eventID, ev.Kind, postGuidance),
					urgent:       true,
					commitment:   true,
				}
			}
		}
	}
	return wakeCoord, nil
}

// DismissSwarmAttention lets @coordinator (or an ancestor @coordinator) dismiss a
// non-human-gated pending escalation (such as a budget_threshold,
// effect_quarantined, or custom alert). Human-gated strict-mode events
// (pending_permission, pending_question) fail closed and must be resolved by a
// human via the Nectere UI or Comlink.
func (m *Manager) DismissSwarmAttention(swarmID, callerConvID, eventID, reason string) (*AttentionEvent, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, errors.New("only @coordinator (or an ancestor @coordinator) may dismiss attention events")
	}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return nil, errors.New("event_id is required")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	if !m.isCoordinatorOrAncestor(ls, callerConvID) {
		return nil, errors.New("only @coordinator (or an ancestor @coordinator) may dismiss attention events")
	}
	ls.mu.Lock()
	ev, found := ls.aggregate.PendingAttention(eventID)
	if !found {
		ls.mu.Unlock()
		return nil, fmt.Errorf("pending attention event %q not found", eventID)
	}
	switch ev.Kind {
	case "pending_permission", "pending_question":
		kind := ev.Kind
		ls.mu.Unlock()
		return nil, fmt.Errorf("cannot dismiss human-gated attention event %q (%s) via MCP; resolve in the Nectere UI or Comlink", eventID, kind)
	}
	now := m.nowForLineage().UTC()
	statusTag := " [DISMISSED BY @coordinator]"
	trimmedReason := strings.TrimSpace(reason)
	if trimmedReason != "" {
		statusTag = fmt.Sprintf(" [DISMISSED BY @coordinator: %s]", truncateText(trimmedReason, 160))
	} else {
		statusTag = " [DISMISSED BY @coordinator]"
	}
	ls.aggregate.Touch(now)
	cp, err := ls.aggregate.ResolveAttention(ev, statusTag)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	_ = ls.persistStateLocked()
	boardSeq := ls.aggregate.BoardSeq()
	ls.mu.Unlock()
	m.notifyChange(swarmID, boardSeq)
	return &cp, nil
}

func validatedAnswers(ev AttentionEvent, answers []AttentionQuestionAnswer) ([]lsclient.AskQuestionEntry, error) {
	var qs []lsclient.AskQuestionEntry
	if len(ev.Questions) > 0 {
		qs = make([]lsclient.AskQuestionEntry, len(ev.Questions))
		copy(qs, ev.Questions)
	} else if trimmed := strings.TrimSpace(ev.Detail); strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &qs); err != nil {
			return nil, fmt.Errorf("invalid stored question payload: %w", err)
		}
	} else {
		qs = []lsclient.AskQuestionEntry{{Question: nonEmpty(trimmed, ev.Summary)}}
	}
	if len(qs) == 0 {
		return nil, errors.New("pending question contains no entries")
	}

	seen := make(map[int]bool, len(answers))
	for _, ans := range answers {
		qi := ans.QuestionIndex
		if qi < 0 || qi >= len(qs) {
			return nil, fmt.Errorf("question_index %d out of range (0..%d)", qi, len(qs)-1)
		}
		if seen[qi] {
			return nil, fmt.Errorf("duplicate answer for question_index %d", qi)
		}
		seen[qi] = true

		if ans.Skipped {
			qs[qi].SelectedOptionIDs = nil
			qs[qi].WriteInResponse = ""
			qs[qi].Skipped = true
			continue
		}

		validIDs := make(map[string]bool, len(qs[qi].Options))
		for _, opt := range qs[qi].Options {
			validIDs[opt.ID] = true
		}
		dedup := make([]string, 0, len(ans.SelectedOptionIDs))
		picked := make(map[string]bool, len(ans.SelectedOptionIDs))
		for _, rawID := range ans.SelectedOptionIDs {
			id := strings.TrimSpace(rawID)
			if id == "" || picked[id] {
				continue
			}
			if !validIDs[id] {
				return nil, fmt.Errorf("question %d: unknown option %q", qi+1, id)
			}
			picked[id] = true
			dedup = append(dedup, id)
		}
		if !qs[qi].IsMultiSelect && len(dedup) > 1 {
			return nil, fmt.Errorf("question %d allows only one selected option", qi+1)
		}
		writeIn := strings.TrimSpace(ans.WriteInResponse)
		if len(dedup) == 0 && writeIn == "" {
			return nil, fmt.Errorf("question %d requires a selection, write-in response, or skip", qi+1)
		}
		qs[qi].SelectedOptionIDs = dedup
		qs[qi].WriteInResponse = writeIn
		qs[qi].Skipped = false
	}
	for i := range qs {
		if !seen[i] {
			return nil, fmt.Errorf("missing answer for question %d", i+1)
		}
	}
	return qs, nil
}

func (m *Manager) setSupervisorConv(swarmID, convID string) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return
	}
	ls.aggregate.AssignSupervisor(convID)
	_ = ls.persistStateLocked()
	ls.mu.Unlock()
}

func (m *Manager) recordAttention(swarmID string, ev AttentionEvent) {
	m.recordAttentionForConversation(swarmID, "", "", ev)
}

func (m *Manager) recordAttentionForConversation(swarmID, memberName, expectedConversation string, ev AttentionEvent) {
	if IsCoordinatorOnlyAttentionKind(ev.Kind) {
		ev.Pending = false
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return
	}
	var applied bool
	ev, applied = ls.aggregate.ApplyAttention(lifecycle.AttentionCommand{
		Member:        lifecycle.MemberIdentity{Name: memberName, ConversationID: expectedConversation},
		RequireMember: expectedConversation != "", Event: ev, Now: time.Now().UTC(),
	})
	if !applied {
		ls.mu.Unlock()
		return
	}
	m.markDirtyLocked(ls)
	ls.mu.Unlock()
	if ev.Pending && IsEscalatableAttentionKind(ev.Kind) {
		m.notifyEscalation(EscalationEvent{
			Revision:   ev.Revision,
			SwarmID:    swarmID,
			EventID:    ev.ID,
			Kind:       ev.Kind,
			MemberName: ev.MemberName,
			TaskName:   ev.TaskName,
			GateID:     ev.GateID,
			Summary:    ev.Summary,
			Detail:     ev.Detail,
		})
	}
}

func (m *Manager) recordWorkerResolution(swarmID, memberName, expectedConversation string, isPerm, isQuestion bool, ev AttentionEvent) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return
	}
	var applied bool
	ev, applied = ls.aggregate.ApplyWorkerResolution(lifecycle.WorkerResolutionCommand{
		Member:     lifecycle.MemberIdentity{Name: memberName, ConversationID: expectedConversation},
		Permission: isPerm, Question: isQuestion, Event: ev, Now: time.Now().UTC(),
	})
	if !applied {
		ls.mu.Unlock()
		return
	}
	m.markDirtyLocked(ls)
	ls.mu.Unlock()
	if ev.Pending && IsEscalatableAttentionKind(ev.Kind) {
		m.notifyEscalation(EscalationEvent{
			Revision:   ev.Revision,
			SwarmID:    swarmID,
			EventID:    ev.ID,
			Kind:       ev.Kind,
			MemberName: ev.MemberName,
			TaskName:   ev.TaskName,
			GateID:     ev.GateID,
			Summary:    ev.Summary,
			Detail:     ev.Detail,
		})
	}
}

func (m *Manager) onMemberWokenForConversation(swarmID, memberName, expectedConversation string, seq uint64, reason string) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return
	}
	if !ls.aggregate.ApplyWakeDelivered(lifecycle.WakeDeliveredCommand{
		Member: lifecycle.MemberIdentity{Name: memberName, ConversationID: expectedConversation},
		Seq:    seq, Reason: reason, Now: time.Now().UTC(),
	}) {
		ls.mu.Unlock()
		return
	}
	m.markDirtyLocked(ls)
	ls.mu.Unlock()
}
