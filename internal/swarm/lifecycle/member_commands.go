package lifecycle

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const MaxAttentionEvents = 200

// MemberIdentity binds an observation to the enrollment that produced it.
// Conversation-bound observations use MatchesConversation; authenticated
// workspace observations additionally bind the member's public identity.
type MemberIdentity struct {
	Name, ConversationID, PublicID string
	CreatedAt                      time.Time `json:"CreatedAt,omitzero"`
}

func (id MemberIdentity) MatchesConversation(mem *model.MemberRecord) bool {
	return mem != nil && mem.State != model.MemberStateKilled && mem.ConversationID == id.ConversationID
}

func (id MemberIdentity) MatchesEnrollment(mem *model.MemberRecord) bool {
	return id.MatchesConversation(mem) && mem.PublicID == id.PublicID && (id.CreatedAt.IsZero() || id.CreatedAt.Equal(mem.CreatedAt))
}

type WakeDeliveredCommand struct {
	Member MemberIdentity
	Seq    uint64
	Reason string
	Now    time.Time
}

// ApplyWakeDelivered is a bounded state command. The current aggregate owner
// invokes it under its lock; the command retains no record or runtime handle.
func (a *Aggregate) ApplyWakeDelivered(cmd WakeDeliveredCommand) bool {
	if a.meta == nil || a.meta.Status != model.SwarmStatusActive || cmd.Now.IsZero() {
		return false
	}
	mem := a.members[cmd.Member.Name]
	if !cmd.Member.MatchesConversation(mem) || (cmd.Seq != 0 && cmd.Seq <= mem.LastWokenSeq) {
		return false
	}
	a.setOwnedMemberState(mem, model.MemberStateWorking, cmd.Now)
	mem.WaitingExplicit = false
	if cmd.Seq > mem.LastWokenSeq {
		mem.LastWokenSeq = cmd.Seq
	}
	if mem.PendingWakeSeq > 0 && mem.PendingWakeSeq <= cmd.Seq {
		mem.PendingWakeSeq = 0
	}
	if mem.StartParked && !mem.KickoffDelivered {
		mem.KickoffDelivered = true
	}
	mem.LastActiveAt = cmd.Now
	a.AppendAttention(model.AttentionEvent{
		ID: fmt.Sprintf("wake-%s-%d", cmd.Member.Name, cmd.Seq), Timestamp: cmd.Now,
		MemberName: cmd.Member.Name, Kind: "wake", Summary: fmt.Sprintf("Woke @%s at #%d", cmd.Member.Name, cmd.Seq), Detail: cmd.Reason,
	})
	return true
}

type WakeDeferredCommand struct {
	Member MemberIdentity
	Seq    uint64
}

func (a *Aggregate) ApplyWakeDeferred(cmd WakeDeferredCommand) bool {
	if a.meta == nil || a.meta.Status != model.SwarmStatusActive {
		return false
	}
	mem := a.members[cmd.Member.Name]
	if !cmd.Member.MatchesConversation(mem) {
		return false
	}
	if cmd.Seq <= mem.PendingWakeSeq || cmd.Seq <= mem.LastReadSeq || cmd.Seq <= mem.LastWokenSeq {
		return false
	}
	mem.PendingWakeSeq = cmd.Seq
	return true
}

type AttentionCommand struct {
	Member        MemberIdentity
	RequireMember bool
	Event         model.AttentionEvent
	Now           time.Time
}

func (a *Aggregate) ApplyAttention(cmd AttentionCommand) (model.AttentionEvent, bool) {
	if a.meta == nil || (cmd.RequireMember && !cmd.Member.MatchesConversation(a.members[cmd.Member.Name])) {
		return model.AttentionEvent{}, false
	}
	ev := model.CloneAttentionEvent(cmd.Event)
	if ev.Timestamp.IsZero() {
		ev.Timestamp = cmd.Now
	}
	if ev.Timestamp.IsZero() {
		return model.AttentionEvent{}, false
	}
	var changed bool
	ev, changed = a.appendAttention(ev, true)
	if !changed {
		return ev, false
	}
	a.meta.UpdatedAt = ev.Timestamp
	return model.CloneAttentionEvent(ev), true
}

type WorkerResolutionCommand struct {
	Member               MemberIdentity
	Permission, Question bool
	Event                model.AttentionEvent
	Now                  time.Time
}

func (a *Aggregate) ApplyWorkerResolution(cmd WorkerResolutionCommand) (model.AttentionEvent, bool) {
	if a.meta == nil || !cmd.Member.MatchesConversation(a.members[cmd.Member.Name]) {
		return model.AttentionEvent{}, false
	}
	ev, applied := a.ApplyAttention(AttentionCommand{Event: cmd.Event, Now: cmd.Now})
	if !applied {
		return ev, false
	}
	mem := a.members[cmd.Member.Name]
	if cmd.Permission {
		mem.PermissionsSolved++
	}
	if cmd.Question {
		mem.QuestionsAnswered++
	}
	mem.LastActiveAt = ev.Timestamp
	return ev, true
}

type MemberActivityCommand struct {
	Member MemberIdentity
	Now    time.Time
}

func (a *Aggregate) ApplyMemberActivity(cmd MemberActivityCommand) bool {
	if a.meta == nil || a.meta.Status != model.SwarmStatusActive {
		return false
	}
	mem := a.members[cmd.Member.Name]
	if !cmd.Member.MatchesEnrollment(mem) {
		return false
	}
	if cmd.Now.After(mem.LastActiveAt) {
		mem.LastActiveAt = cmd.Now
	}
	return true
}

type ContractPostedCommand struct {
	Author, Kind string
	CreatedAt    time.Time
}

func (a *Aggregate) ApplyContractPosted(cmd ContractPostedCommand) bool {
	if a.meta == nil || a.meta.Status != model.SwarmStatusActive || (cmd.Kind != "contract" && cmd.Kind != "interface_reservation") {
		return false
	}
	mem := a.members[cmd.Author]
	if mem == nil || mem.State == model.MemberStateKilled || mem.ContractPosted || cmd.CreatedAt.IsZero() || cmd.CreatedAt.Before(mem.CreatedAt) {
		return false
	}
	mem.ContractPosted = true
	return true
}
