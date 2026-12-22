package swarm

import "github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"

// taskAnchorObservation binds an off-lock authority anchor to the task that
// supplied its evidence. A valid historical checkpoint remains a valid result
// when the live task moves on; it must not annotate the replacement attempt.
type taskAnchorObservation = lifecycle.TaskAnchorObservation

// applyTaskAnchorProjectionLocked installs observations under the sole aggregate
// lock. The authority log already committed; this is a versioned projection,
// not another task lifecycle transition or a second authority owner.
func (ls *liveSwarm) applyTaskAnchorProjectionLocked(name string, observed taskAnchorObservation, st *V3AuthorityClusterStatus) bool {
	if ls == nil || !ls.aggregate.Hydrated() || st == nil {
		return false
	}
	cmd := lifecycle.TaskAnchorCommand{TaskName: name, Observed: observed, Status: lifecycle.EpochStatusCommand{Height: st.Height, HeadHash: st.HeadHash, StateRoot: st.StateRoot}}
	result := lifecycle.TaskAnchorResult{MetaChanged: ls.aggregate.RecordEpoch(cmd.Status), TaskChanged: ls.aggregate.ObserveTaskAnchor(cmd)}
	if result.MetaChanged {
		ls.dirtySet.MarkMeta()
	}
	if result.TaskChanged {
		ls.dirtySet.MarkTask(name)
	}
	return result.MetaChanged || result.TaskChanged
}
