package lifecycle

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration/boardpolicy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// Board policy uses these records synchronously under the aggregate lock.
// No routing query or command exposes a mutable task or member.
func (a *Aggregate) boardParticipants() model.SwarmSnapshot {
	return model.SwarmSnapshot{Members: a.members, Tasks: a.tasks}
}

func (a *Aggregate) AddSubscriptions(member string, channels ...string) bool {
	return boardpolicy.AddSubscriptions(a.members[member], channels...)
}
func (a *Aggregate) SyncClaimSubscriptions(task *model.TaskRecord, assignee string, witnesses []string) []string {
	st := a.boardParticipants()
	return boardpolicy.SyncTaskSubscriptions(&st, task, assignee, witnesses)
}
func (a *Aggregate) PruneTaskSubscriptions(task string) []string {
	st := a.boardParticipants()
	return boardpolicy.PruneTaskSubscriptions(&st, task)
}
func (a *Aggregate) RelevantToMember(member *model.MemberRecord, entry model.BoardEntry) bool {
	st := a.boardParticipants()
	return boardpolicy.EntryRelevant(&st, member, entry, a.accords.Voters(entry.AccordGateID))
}
func (a *Aggregate) AdvanceRelevantBoardSeq(entry model.BoardEntry) []string {
	st := a.boardParticipants()
	return boardpolicy.AdvanceRelevantBoardSeq(&st, entry, a.accords.Voters(entry.AccordGateID))
}
