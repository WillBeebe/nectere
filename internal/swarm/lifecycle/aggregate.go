package lifecycle

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// Aggregate owns authoritative swarm records and operation reservations.
// The enclosing swarm lock serializes commands and projection reads. Public
// queries return detached values.
type Aggregate struct {
	accordOperations    map[*AccordOperationLease]struct{}
	members             map[string]*model.MemberRecord
	meta                *model.SwarmSnapshot
	tasks               map[string]*model.TaskRecord
	taskOrder           []string
	accords             AccordRecords
	attention           []model.AttentionEvent
	operations          TaskOperations
	enrollments         EnrollmentReservations
	nextAccordOperation uint64
}

// RestoreAttention imports a durable projection during initial load/hydration.
// The aggregate detaches the input and owns all subsequent changes.
func (a *Aggregate) RestoreAttention(events []model.AttentionEvent) {
	a.attention = cloneAttention(events)
	// Upgrade old snapshots on hydration. Repeated historical IDs can only
	// address their most recent pending occurrence.
	seen := make(map[string]bool)
	for i := len(a.attention) - 1; i >= 0; i-- {
		ev := &a.attention[i]
		if !ev.Pending || ev.ID == "" {
			continue
		}
		if seen[ev.ID] {
			ev.Pending = false
			continue
		}
		seen[ev.ID] = true
		if ev.Revision == "" && a.meta != nil {
			ev.Revision = a.newAttentionRevision(*ev)
		}
	}
}

func cloneAttention(events []model.AttentionEvent) []model.AttentionEvent {
	if events == nil {
		return nil
	}
	out := make([]model.AttentionEvent, len(events))
	for i, event := range events {
		out[i] = model.CloneAttentionEvent(event)
	}
	return out
}

func (a *Aggregate) Attention() []model.AttentionEvent { return cloneAttention(a.attention) }

func (a *Aggregate) AppendAttention(event model.AttentionEvent) {
	a.appendAttention(event, true)
}

func (a *Aggregate) AppendBudgetAttention(event model.AttentionEvent) {
	a.appendAttention(event, false)
}

// HasAttentionID reports whether any retained attention event (pending or not) has id.
func (a *Aggregate) HasAttentionID(id string) bool {
	for i := range a.attention {
		if a.attention[i].ID == id {
			return true
		}
	}
	return false
}

func (a *Aggregate) PendingAttention(id string) (model.AttentionEvent, bool) {
	for _, event := range a.attention {
		if event.ID == id && event.Pending {
			return model.CloneAttentionEvent(event), true
		}
	}
	return model.AttentionEvent{}, false
}

func (a *Aggregate) pendingAttentionIndex(expected model.AttentionEvent) int {
	for i, event := range a.attention {
		if event.ID == expected.ID && event.Pending && reflect.DeepEqual(event, expected) {
			return i
		}
	}
	return -1
}

// ResolveAttention acknowledges exactly the event observed before external I/O.
// A replacement with the same ID is a different command target.
func (a *Aggregate) ResolveAttention(expected model.AttentionEvent, suffix string) (model.AttentionEvent, error) {
	i := a.pendingAttentionIndex(expected)
	if i < 0 {
		return model.AttentionEvent{}, fmt.Errorf("pending attention event %q changed or not found", expected.ID)
	}
	a.attention[i].Pending = false
	if expected.DecisionState == "submitting" {
		a.attention[i].DecisionState = "applied"
	}
	a.attention[i].Summary += suffix
	return model.CloneAttentionEvent(a.attention[i]), nil
}

func (a *Aggregate) AnswerAttention(expected model.AttentionEvent, questions []model.AttentionQuestion) error {
	i := a.pendingAttentionIndex(expected)
	if i < 0 || expected.Kind != "pending_question" {
		return fmt.Errorf("pending question event %q changed or not found", expected.ID)
	}
	noun := "questions"
	if len(questions) == 1 {
		noun = "question"
	}
	event := model.CloneAttentionEvent(a.attention[i])
	event.Pending = false
	if expected.DecisionState == "submitting" {
		event.DecisionState = "applied"
	}
	event.Questions = model.CloneAttentionEvent(model.AttentionEvent{Questions: questions}).Questions
	event.Summary = fmt.Sprintf("Answered %d %s [RESOLVED BY USER]", len(questions), noun)
	a.attention[i] = event
	return nil
}

func (a *Aggregate) ResolveTaskAttention(taskName string) {
	prefix := fmt.Sprintf("rework-exhausted-%s-g", taskName)
	for i := range a.attention {
		event := &a.attention[i]
		if !event.Pending || (event.Kind != "rework_exhausted" && event.Kind != "spec_defect_reported" && event.Kind != "spec_defect_renegotiate") {
			continue
		}
		match := event.TaskName == taskName
		if !match && event.Kind == "rework_exhausted" && event.TaskName == "" && strings.HasPrefix(event.ID, prefix) {
			rest := event.ID[len(prefix):]
			match = len(rest) > 0 && rest[0] >= '0' && rest[0] <= '9'
		}
		if match {
			event.Pending = false
			event.Summary += " [RESOLVED BY TASK RESOLUTION]"
		}
	}
}

func (a *Aggregate) CloseSwarmAttention(status string) {
	for i := range a.attention {
		if a.attention[i].Pending {
			a.attention[i].Pending = false
			a.attention[i].Summary += fmt.Sprintf(" [SWARM %s]", strings.ToUpper(status))
		}
	}
}

func (a *Aggregate) AcquireTaskOperation(task string, inherited uint64) (uint64, bool, error) {
	return a.operations.Acquire(task, inherited)
}
func (a *Aggregate) ReleaseTaskOperation(task string, token uint64, owned bool) {
	a.operations.Release(task, token, owned)
}
func (a *Aggregate) TaskOperationToken(task string) uint64 { return a.operations.Token(task) }
func (a *Aggregate) TaskOperationCount() int               { return a.operations.Len() }
func (a *Aggregate) SetTaskWitnesses(task string, token uint64, witnesses []string) error {
	return a.operations.SetWitnesses(task, token, witnesses)
}
func (a *Aggregate) ClearTaskWitnesses(task string, token uint64) {
	a.operations.ClearWitnesses(task, token)
}
func (a *Aggregate) HoldTaskOperation(task string, token uint64, id string) error {
	return a.operations.Hold(task, token, id)
}
func (a *Aggregate) CompleteTaskOperationHold(task string, token uint64, id string) error {
	return a.operations.CompleteHold(task, token, id)
}
func (a *Aggregate) HeldTaskOperation(task string) string { return a.operations.HeldOperation(task) }
func (a *Aggregate) ProvisionalWitnessLoads(tasks map[string]*model.TaskRecord, eligible []string) map[string]int {
	return a.operations.ProvisionalWitnessLoads(tasks, eligible)
}

func (a *Aggregate) GuidedReview() bool {
	return a != nil && a.meta != nil && a.meta.GuidedReview
}
