package swarm

import (
	"testing"
	"time"
)

type annealReplacementPersistence struct{ appendEntry func(BlackboardEntry) }

func (p *annealReplacementPersistence) LoadBlackboard(string) ([]BlackboardEntry, error) {
	return nil, nil
}
func (p *annealReplacementPersistence) QueryBlackboard(string, BlackboardQuery) ([]BlackboardEntry, error) {
	return nil, nil
}
func (p *annealReplacementPersistence) AppendBlackboard(_ string, entry BlackboardEntry) error {
	if p.appendEntry != nil {
		p.appendEntry(entry)
	}
	return nil
}

func TestBlackboardAnnealHookRejectsPriorEnrollment(t *testing.T) {
	for _, kind := range []string{BlackboardKindContract, BlackboardKindInterfaceReservation} {
		t.Run(kind, func(t *testing.T) {
			h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
			f := h.initSwarm("coord", "contract enrollment", "preserve replacement")
			worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
			live := f.live()
			var replacementTime time.Time
			persistence := &annealReplacementPersistence{appendEntry: func(entry BlackboardEntry) {
				// Replace after the entry is normalized and persisted but before
				// BlackboardStore.Put invokes the registered annealing hook.
				live.mu.Lock()
				defer live.mu.Unlock()
				replacement := cloneMember(live.aggregate.Member(worker.Name))
				replacement.ConversationID = "replacement-conversation"
				replacement.CreatedAt = entry.CreatedAt.Add(time.Nanosecond)
				replacement.ContractPosted = false
				replacementTime = replacement.CreatedAt
				mutateMemberForTest(live, worker.Name, func(member *MemberRecord) { *member = *replacement })
			}}
			bb, err := NewBlackboardStore(f.id, persistence)
			noErr(t, err, "create blackboard")
			_, err = bb.Put(BlackboardEntry{Kind: kind, Domain: "api", Author: worker.Name, Title: "old contract", Body: "old enrollment"})
			noErr(t, err, "post old contract")
			if f.state().Members[worker.Name].ContractPosted {
				t.Fatal("late entry marked replacement as having posted a contract")
			}
			persistence.appendEntry = nil
			_, err = bb.Put(BlackboardEntry{Kind: kind, Domain: "api", Author: worker.Name, Title: "new contract", Body: "current enrollment", CreatedAt: replacementTime.Add(time.Nanosecond)})
			noErr(t, err, "post current contract")
			if !f.state().Members[worker.Name].ContractPosted {
				t.Fatal("current enrollment contract was not applied")
			}
		})
	}
}
