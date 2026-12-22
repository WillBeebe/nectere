package lifecycle

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// MultiSwarmWait preserves the separate inspect/park decisions made while a
// conversation has memberships in several swarms. Only parking updates activity
// and wake mode; refusals acknowledge the observed work without hiding a wake.
type MultiSwarmWait struct {
	Expected             EnrollmentObservation
	Decision             WaitDecision
	MentionSeq, FlushSeq uint64
	WakeMode             string
	Now                  time.Time
}

func (a *Aggregate) ApplyMultiSwarmWait(cmd MultiSwarmWait) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(cmd.Expected)
	if err != nil {
		return nil, err
	}
	if member.State == model.MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed", member.Name)
	}
	if a.meta == nil || cmd.Now.IsZero() {
		return nil, fmt.Errorf("multi-swarm wait requires metadata and time")
	}
	switch cmd.Decision {
	case WaitBlocked:
		member.LastReadSeq = max(member.LastReadSeq, cmd.MentionSeq)
		member.LastSeenPromptSeq = max(member.LastSeenPromptSeq, cmd.MentionSeq)
		a.setOwnedMemberState(member, model.MemberStateWorking, cmd.Now)
		member.WaitingExplicit = false
	case WaitWorkReady:
		a.setOwnedMemberState(member, model.MemberStateWorking, cmd.Now)
		member.WaitingExplicit = false
		member.LastReadSeq, member.LastSeenPromptSeq, member.PendingWakeSeq = a.meta.BoardSeq, a.meta.BoardSeq, 0
	case WaitPark:
		a.setOwnedMemberState(member, model.MemberStateWaiting, cmd.Now)
		member.WaitingExplicit = true
		member.WakeMode = cmd.WakeMode
		if cmd.FlushSeq > 0 {
			member.PendingWakeSeq = max(member.PendingWakeSeq, cmd.FlushSeq)
		} else {
			member.LastReadSeq, member.LastSeenPromptSeq, member.PendingWakeSeq = a.meta.BoardSeq, a.meta.BoardSeq, 0
		}
		member.LastActiveAt = cmd.Now
	default:
		return nil, fmt.Errorf("invalid multi-swarm wait decision")
	}
	return model.CloneMember(member), nil
}
