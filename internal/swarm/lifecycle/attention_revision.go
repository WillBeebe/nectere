package lifecycle

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// Bind the original input, host, enrollment and task generation. Observation
// time and retry receipts are not material changes to a pending question.
func (a *Aggregate) attentionBinding(ev model.AttentionEvent) string {
	ev.Timestamp = time.Time{}
	ev.Revision, ev.RequestDigest, ev.DecisionDigest, ev.DecisionState = "", "", "", ""
	var swarmID, peer, publicID, conversation string
	var generation uint64
	var created time.Time
	if a.meta != nil {
		swarmID = a.meta.SwarmID
	}
	if m := a.members[ev.MemberName]; m != nil {
		peer, publicID, conversation, created = m.ComlinkPeer, m.PublicID, m.ConversationID, m.CreatedAt.UTC()
	}
	if task := a.tasks[ev.TaskName]; task != nil {
		generation = task.Generation
	}
	input, _ := json.Marshal([]any{swarmID, ev, peer, publicID, conversation, created, generation})
	sum := sha256.Sum256(input)
	return hex.EncodeToString(sum[:])
}

func (a *Aggregate) newAttentionRevision(ev model.AttentionEvent) string {
	return a.attentionBinding(ev) + "." + rand.Text()
}

func (a *Aggregate) AttentionCurrent(ev model.AttentionEvent) bool {
	if !ev.Pending || !strings.HasPrefix(ev.Revision, a.attentionBinding(ev)+".") {
		return false
	}
	if m := a.members[ev.MemberName]; m != nil && m.State == model.MemberStateKilled &&
		(ev.Kind == "pending_permission" || ev.Kind == "pending_question") {
		return false
	}
	return a.pendingAttentionIndex(ev) >= 0
}

// Keep pending work across routine traffic and coalesce consecutive identical
// observations. Reopening an identical prompt always gets a fresh revision.
func (a *Aggregate) appendAttention(event model.AttentionEvent, compact bool) (model.AttentionEvent, bool) {
	ev := model.CloneAttentionEvent(event)
	ev.Revision, ev.RequestDigest, ev.DecisionDigest, ev.DecisionState = "", "", "", ""
	if ev.Pending && ev.ID != "" {
		for i := range a.attention {
			old := &a.attention[i]
			if old.Pending && old.ID == ev.ID {
				if strings.HasPrefix(old.Revision, a.attentionBinding(ev)+".") {
					return model.CloneAttentionEvent(*old), false
				}
				old.Pending = false
			}
		}
		ev.Revision = a.newAttentionRevision(ev)
	}
	if compact {
		for len(a.attention) >= MaxAttentionEvents {
			index := slices.IndexFunc(a.attention, func(x model.AttentionEvent) bool { return !x.Pending || x.Kind == "wake" })
			if index < 0 {
				// This is a history cap. Do not evict actionable decisions.
				if !ev.Pending || ev.Kind == "wake" {
					return model.AttentionEvent{}, false
				}
				break
			}
			a.attention = slices.Delete(a.attention, index, index+1)
		}
	}
	a.attention = append(a.attention, ev)
	return model.CloneAttentionEvent(ev), true
}

func (a *Aggregate) AttentionReceipt(requestDigest string) (model.AttentionEvent, bool) {
	for _, ev := range a.attention {
		if requestDigest != "" && ev.RequestDigest == requestDigest {
			return model.CloneAttentionEvent(ev), true
		}
	}
	return model.AttentionEvent{}, false
}

// Reserve under the aggregate owner's lock before doing external work. A
// surviving 'submitting' record has an uncertain outcome and cannot be replayed.
func (a *Aggregate) ReserveAttention(ev model.AttentionEvent, requestDigest, decisionDigest string) (model.AttentionEvent, bool) {
	i := a.pendingAttentionIndex(ev)
	if i < 0 || ev.DecisionState != "" || !a.AttentionCurrent(ev) {
		return model.AttentionEvent{}, false
	}
	event := &a.attention[i]
	event.RequestDigest, event.DecisionDigest, event.DecisionState = requestDigest, decisionDigest, "submitting"
	return model.CloneAttentionEvent(*event), true
}

func (a *Aggregate) CancelAttentionReservation(ev model.AttentionEvent) {
	if i := a.pendingAttentionIndex(ev); i >= 0 && ev.DecisionState == "submitting" {
		a.attention[i].RequestDigest, a.attention[i].DecisionDigest, a.attention[i].DecisionState = "", "", ""
	}
}
