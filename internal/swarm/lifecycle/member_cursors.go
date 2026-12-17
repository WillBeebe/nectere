package lifecycle

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

type WaitDecision string

const (
	WaitBlocked   WaitDecision = "blocked"
	WaitWorkReady WaitDecision = "work_ready"
	WaitPark      WaitDecision = "park"
)

type MemberWaitCommand struct {
	Expected   EnrollmentObservation
	Decision   WaitDecision
	WakeMode   string
	MentionSeq uint64
	FlushSeq   uint64
	Now        time.Time
}

func (a *Aggregate) ApplyMemberWait(cmd MemberWaitCommand) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(cmd.Expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	if a.meta == nil || cmd.Now.IsZero() {
		return nil, fmt.Errorf("wait requires metadata and timestamp")
	}
	switch cmd.Decision {
	case WaitBlocked:
		a.setOwnedMemberState(member, model.MemberStateWorking, cmd.Now)
		member.WaitingExplicit = false
		member.LastReadSeq = max(member.LastReadSeq, cmd.MentionSeq)
		member.LastSeenPromptSeq = max(member.LastSeenPromptSeq, cmd.MentionSeq)
	case WaitWorkReady, WaitPark:
		state := model.MemberStateWorking
		if cmd.Decision == WaitPark {
			state = model.MemberStateWaiting
		}
		a.setOwnedMemberState(member, state, cmd.Now)
		member.WaitingExplicit = cmd.Decision == WaitPark
		if cmd.Decision == WaitPark && cmd.FlushSeq > 0 {
			member.PendingWakeSeq = max(member.PendingWakeSeq, cmd.FlushSeq)
		} else {
			member.LastReadSeq = a.meta.BoardSeq
			member.LastSeenPromptSeq = a.meta.BoardSeq
			member.PendingWakeSeq = 0
		}
	default:
		return nil, fmt.Errorf("invalid wait decision %q", cmd.Decision)
	}
	member.WakeMode = cmd.WakeMode
	member.LastActiveAt = cmd.Now
	return model.CloneMember(member), nil
}

func (a *Aggregate) RecordBoardPost(expected EnrollmentObservation, now time.Time) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	member.PostCount++
	member.LastActiveAt = now
	a.setOwnedMemberState(member, model.MemberStateWorking, now)
	member.WaitingExplicit = false
	return model.CloneMember(member), nil
}

func (a *Aggregate) AdvanceReadCursor(expected EnrollmentObservation, seq uint64) (changed, pendingCleared bool) {
	member, err := a.requireEnrollment(expected)
	if err != nil || seq == 0 || member.State == model.MemberStateKilled {
		return
	}
	if seq > member.LastReadSeq {
		member.LastReadSeq = seq
		changed = true
	}
	if seq > member.LastSeenPromptSeq {
		member.LastSeenPromptSeq = seq
		changed = true
	}
	if member.PendingWakeSeq > 0 && member.PendingWakeSeq <= member.LastReadSeq {
		member.PendingWakeSeq = 0
		changed = true
		pendingCleared = true
	}
	return
}

func (a *Aggregate) AdvancePromptCursor(expected EnrollmentObservation, seq uint64) bool {
	member, err := a.requireEnrollment(expected)
	if err != nil || seq <= member.LastSeenPromptSeq || member.State == model.MemberStateKilled {
		return false
	}
	member.LastSeenPromptSeq = seq
	return true
}

// ResumeMemberForWork and MarkMemberMCPDetached are the stop-guard state
// decisions. Neither acknowledges unread board entries or clears pending wakes.
func (a *Aggregate) ResumeMemberForWork(expected EnrollmentObservation, clearWait bool, now time.Time) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	a.setOwnedMemberState(member, model.MemberStateWorking, now)
	if clearWait {
		member.WaitingExplicit = false
	}
	return model.CloneMember(member), nil
}
func (a *Aggregate) MarkMemberMCPDetached(expected EnrollmentObservation, now time.Time) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	a.setOwnedMemberState(member, "mcp_detached", now)
	return model.CloneMember(member), nil
}

// RecoverGhostWorkingMember transitions a 0-lease LS-IDLE member stuck in working
// state back to explicit waiting so auto-dispatch can assign ready tasks.
func (a *Aggregate) RecoverGhostWorkingMember(expected EnrollmentObservation, now time.Time) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(expected)
	if err != nil {
		return nil, err
	}
	if a.meta == nil || now.IsZero() {
		return nil, fmt.Errorf("ghost working recovery requires metadata and timestamp")
	}
	if member.State != model.MemberStateWorking {
		return nil, fmt.Errorf("member @%s is not working", expected.Name)
	}
	a.setOwnedMemberState(member, model.MemberStateWaiting, now)
	member.WaitingExplicit = true
	member.LastActiveAt = now
	a.meta.UpdatedAt = now
	return model.CloneMember(member), nil
}
