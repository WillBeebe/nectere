package swarm

import "github.com/WillBeebe/nectere/internal/swarm/lifecycle"

// taskAnchorObservation binds an off-lock authority anchor to the task that
// supplied its evidence. A valid historical checkpoint remains a valid result
// when the live task moves on; it must not annotate the replacement attempt.
type taskAnchorObservation struct {
	Version            lifecycle.TaskVersion
	TaskID, ProtocolID string
}

// applyTaskAnchorProjectionLocked installs observations under the sole aggregate
// lock. The authority log already committed; this is a versioned projection,
// not another task lifecycle transition or a second authority owner.
func (ls *liveSwarm) applyTaskAnchorProjectionLocked(name string, observed taskAnchorObservation, st *V3AuthorityClusterStatus) bool {
	if ls == nil || ls.state == nil || st == nil {
		return false
	}
	changed := false
	if st.Height >= ls.state.EpochHeight {
		ls.applyEpochStatusLocked(st)
		ls.dirtySet.MarkMeta()
		changed = true
	}
	if current := ls.state.Tasks[name]; current != nil && observed.Version.Matches(current) && current.TaskID == observed.TaskID && current.ProtocolID == observed.ProtocolID && st.Height > current.EpochHeight {
		current.EpochHeight = st.Height
		ls.dirtySet.MarkTask(name)
		changed = true
	}
	return changed
}
