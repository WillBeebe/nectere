package swarm

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

var ErrAttentionConflict = errors.New("attention changed, already submitted or unavailable; refresh the current decision")

type AttentionDecision struct {
	ExpectedRevision string                    `json:"expected_revision"`
	RequestID        string                    `json:"request_id"`
	Allow            *bool                     `json:"allow,omitempty"`
	Answer           string                    `json:"answer,omitempty"`
	Answers          []AttentionQuestionAnswer `json:"answers,omitempty"`
}

// ResolveAttentionDecision is the single revision-aware command used by
// authenticated dashboard and remote action-card clients.
func (m *Manager) ResolveAttentionDecision(ctx context.Context, swarmID, eventID string, decision AttentionDecision) error {
	return m.resolveAttentionDecision(ctx, swarmID, eventID, decision, false)
}

func attentionDigest(values ...any) string {
	b, _ := json.Marshal(values)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (m *Manager) resolveAttentionDecision(ctx context.Context, swarmID, eventID string, d AttentionDecision, trusted bool) error {
	if d.Answers != nil && len(d.Answers) == 0 {
		return errors.New("at least one question answer is required")
	}
	if !trusted && (strings.TrimSpace(d.ExpectedRevision) == "" || strings.TrimSpace(d.RequestID) == "" || len(d.RequestID) > 160) {
		return fmt.Errorf("%w (expected_revision and request_id required)", ErrAttentionConflict)
	}
	if d.Answers != nil && d.Answer != "" {
		return errors.New("supply either answers or a single response")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return err
	}
	ls.mu.Lock()
	ev, found := ls.aggregate.PendingAttention(eventID)
	if trusted {
		d.RequestID = rand.Text()
		d.ExpectedRevision = ev.Revision
	}
	requestDigest := attentionDigest(swarmID, d.RequestID)
	decisionDigest := attentionDigest(swarmID, eventID, d)
	duplicate := func() (bool, error) {
		if receipt, ok := ls.aggregate.AttentionReceipt(requestDigest); ok {
			if receipt.DecisionDigest == decisionDigest && receipt.DecisionState == "applied" {
				return true, nil
			}
			return true, ErrAttentionConflict
		}
		return false, nil
	}
	if done, err := duplicate(); done {
		ls.mu.Unlock()
		return err
	}
	if !found || ev.Revision != d.ExpectedRevision || ev.DecisionState != "" ||
		!IsEscalatableAttentionKind(ev.Kind) || !ls.aggregate.AttentionCurrent(ev) {
		ls.mu.Unlock()
		return ErrAttentionConflict
	}
	ls.mu.Unlock()

	allow := d.Allow != nil && *d.Allow
	permission, question := ev.Kind == "pending_permission", ev.Kind == "pending_question"
	external := permission || question
	if external && m.ls == nil {
		return errors.New("language server unavailable")
	}
	if d.Answers != nil && !question {
		return fmt.Errorf("event %q is not a pending question", eventID)
	}
	if permission && d.Allow == nil {
		return errors.New("permission decision requires allow")
	}
	var qs []lsclient.AskQuestionEntry
	if question {
		if d.Answers == nil {
			if strings.TrimSpace(d.Answer) == "" {
				return errors.New("question requires an explicit response")
			}
			d.Answers = []AttentionQuestionAnswer{{QuestionIndex: 0, WriteInResponse: d.Answer}}
		}
		qs, err = validatedAnswers(ev, d.Answers)
		if err != nil {
			return err
		}
	}
	if external && !trusted {
		if err = m.verifyWaitingAttention(ctx, ev); err != nil {
			return err
		}
	}

	ls.mu.Lock()
	if done, err := duplicate(); done {
		ls.mu.Unlock()
		return err
	}
	if ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.Unlock()
		return ErrAttentionConflict
	}
	ev, ok := ls.aggregate.ReserveAttention(ev, requestDigest, decisionDigest)
	if !ok {
		ls.mu.Unlock()
		return ErrAttentionConflict
	}
	status := " [RESOLVED BY USER]"
	var wake *wakeRequest
	if external {
		// Persist the reservation before crossing the host boundary. The lock
		// is never held over RPC. A lost acknowledgement must not re-approve.
		if err = ls.persistStateLocked(); err != nil {
			ls.aggregate.CancelAttentionReservation(ev)
			ls.mu.Unlock()
			return err
		}
		seq := ls.aggregate.BoardSeq()
		ls.mu.Unlock()
		m.notifyChange(swarmID, seq)
		if permission {
			deny := ""
			if !allow {
				deny = nonEmpty(d.Answer, "Denied from Nectere UI")
			}
			err = m.ls.HandlePermission(ctx, ev.ConversationID, ev.TrajectoryID, ev.StepIndex, allow, "PERMISSION_SCOPE_ONCE", deny)
		} else {
			err = m.ls.HandleAskQuestion(ctx, ev.ConversationID, ev.TrajectoryID, ev.StepIndex, qs)
		}
		if err != nil {
			return fmt.Errorf("%w (host acknowledgement uncertain, check the original step)", ErrAttentionConflict)
		}
		ls.mu.Lock()
		if !ls.aggregate.AttentionCurrent(ev) {
			ls.mu.Unlock()
			return ErrAttentionConflict
		}
	} else {
		guidance := strings.TrimSpace(d.Answer)
		if guidance == "" {
			status = " [DISMISSED BY USER]"
		}
		wake, err = m.postAttentionGuidanceLocked(ls, ev, guidance)
		if err != nil {
			ls.aggregate.CancelAttentionReservation(ev)
			ls.mu.Unlock()
			return err
		}
	}
	if question {
		err = ls.aggregate.AnswerAttention(ev, qs)
	} else {
		_, err = ls.aggregate.ResolveAttention(ev, status)
	}
	if err != nil {
		ls.mu.Unlock()
		return ErrAttentionConflict
	}
	ls.aggregate.Touch(m.nowForLineage().UTC())
	err = ls.persistStateLocked()
	seq := ls.aggregate.BoardSeq()
	ls.mu.Unlock()
	m.notifyChange(swarmID, seq)
	if err != nil {
		return err
	}
	if wake != nil && m.waker != nil {
		m.waker.ScheduleEvent(*wake)
	}
	m.jevOnAttentionResolved(swarmID, eventID, ev.Kind, ev.TaskName, allow || question, question || wake != nil)
	return nil
}

// The watchdog can lag behind a host. Check both the exact step identity and
// its original input before accepting an interactive answer.
func (m *Manager) verifyWaitingAttention(ctx context.Context, ev AttentionEvent) error {
	if ev.ConversationID == "" || ev.TrajectoryID == "" || m.hostRuntime == nil {
		return ErrAttentionConflict
	}
	all, err := m.hostRuntime.GetAllCascadeTrajectoriesFresh(ctx)
	if err != nil {
		return fmt.Errorf("cannot verify pending host action: %w", err)
	}
	for _, ws := range all[ev.ConversationID].WaitingSteps {
		if ws.ConversationID != ev.ConversationID || ws.TrajectoryID != ev.TrajectoryID || ws.StepIndex != ev.StepIndex {
			continue
		}
		var raw []byte
		switch {
		case ev.Kind == "pending_permission" && ws.Kind == "permission" && len(ws.PermissionSpec) > 0:
			raw, err = json.Marshal(ws.PermissionSpec)
		case ev.Kind == "pending_question" && ws.Kind == "ask_question" && len(ws.Questions) > 0:
			raw, err = json.Marshal(ws.Questions)
		default:
			return ErrAttentionConflict
		}
		if err == nil && string(raw) == ev.Detail {
			return nil
		}
	}
	return ErrAttentionConflict
}
