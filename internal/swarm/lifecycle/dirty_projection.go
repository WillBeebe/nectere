package lifecycle

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

// DirtySnapshot returns only the independently owned records named by a dirty
// selection. It may only be sent to a SelectiveDirtySnapshotWriter. All=true
// remains a full projection so row replacement/deletion semantics are unchanged.
func (a *Aggregate) DirtySnapshot(dirty state.SwarmDirtySet) *model.SwarmSnapshot {
	if !a.Hydrated() {
		return nil
	}
	if dirty.All {
		return a.Snapshot()
	}
	snap := &model.SwarmSnapshot{SwarmID: a.meta.SwarmID}
	if dirty.Meta {
		snap = a.Metadata()
		snap.TaskOrder = a.TaskOrder()
		snap.AccordOrder = a.accords.Order()
		snap.Attention = a.Attention()
	}
	if len(dirty.Members)+len(dirty.CursorMembers) > 0 {
		snap.Members = make(map[string]*model.MemberRecord, len(dirty.Members)+len(dirty.CursorMembers))
		for _, names := range []map[string]struct{}{dirty.Members, dirty.CursorMembers} {
			for name := range names {
				if _, deleted := dirty.DeletedMembers[name]; deleted {
					continue
				}
				if _, exists := snap.Members[name]; exists {
					continue
				}
				if member := a.Member(name); member != nil {
					snap.Members[name] = member
				}
			}
		}
	}
	if len(dirty.Tasks) > 0 {
		snap.Tasks = make(map[string]*model.TaskRecord, len(dirty.Tasks))
		for name := range dirty.Tasks {
			if task := a.Task(name); task != nil {
				snap.Tasks[name] = task
			}
		}
	}
	if len(dirty.Accords) > 0 {
		snap.Accords = make(map[string]*model.AccordRecord, len(dirty.Accords))
		for name := range dirty.Accords {
			if accord := a.accords.Record(name); accord != nil {
				snap.Accords[name] = accord
			}
		}
	}
	return snap
}
