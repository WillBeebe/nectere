package lifecycle

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func (a *Aggregate) EnrollInheritedVerifier(member *model.MemberRecord, now time.Time) (*model.MemberRecord, error) {
	if member == nil || member.Role != model.RoleVerifier || !member.Inherited || a.meta == nil || now.IsZero() {
		return nil, fmt.Errorf("inherited verifier enrollment requires verifier identity and timestamp")
	}
	if err := a.CanEnrollMember(member.Name); err != nil {
		return nil, err
	}
	copy := model.CloneMember(member)
	a.SampleMemberOccupancy(now)
	if a.members == nil {
		a.members = make(map[string]*model.MemberRecord)
	}
	a.members[copy.Name] = copy
	a.SampleMemberOccupancy(now)
	return model.CloneMember(copy), nil
}

// FinishMembers follows the metadata finish command; the pre-finish occupancy
// sample must be taken before metadata switches the swarm to terminal status.
func (a *Aggregate) FinishMembers(now time.Time) []string {
	var conversations []string
	for _, member := range a.members {
		if member == nil {
			continue
		}
		if member.State == model.MemberStateWorking {
			a.setOwnedMemberState(member, model.MemberStateWaiting, now)
		}
		member.PendingWakeSeq = 0
		if member.ConversationID != "" {
			conversations = append(conversations, member.ConversationID)
		}
	}
	return conversations
}
func (a *Aggregate) PruneMembers(now time.Time) {
	for _, member := range a.members {
		if member == nil {
			continue
		}
		if member.Name != model.RoleCoordinator {
			a.setOwnedMemberState(member, model.MemberStateKilled, now)
		} else if member.State == model.MemberStateWorking {
			a.setOwnedMemberState(member, model.MemberStateWaiting, now)
		}
		member.WaitingExplicit = false
		member.PendingWakeSeq = 0
		member.LastActiveAt = now
	}
}

type MemberWorktreeMerge struct {
	Expected EnrollmentObservation
	Before   model.WorktreeInfo
	After    *model.WorktreeInfo
}

func (a *Aggregate) InstallMemberWorktreeMerge(cmd MemberWorktreeMerge) (*model.MemberRecord, error) {
	member, err := a.requireEnrollment(cmd.Expected)
	if err != nil {
		return nil, err
	}
	if member.Worktree == nil || *member.Worktree != cmd.Before || cmd.After == nil {
		return nil, fmt.Errorf("member @%s worktree changed before metadata installation", cmd.Expected.Name)
	}
	member.Worktree = model.CloneWorktreeInfo(cmd.After)
	return model.CloneMember(member), nil
}
