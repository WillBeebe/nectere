package swarm

import "github.com/WillBeebe/nectere/internal/swarm/state"

// dirtySnapshotLocked narrows copying only when the store explicitly guarantees
// selected-row semantics. Whole-file stores and unknown adapters receive the
// complete detached projection, as do full replacement writes.
func (ls *liveSwarm) dirtySnapshotLocked(store SwarmStateStore, dirty SwarmDirtySet) *SwarmSnapshot {
	if selected, ok := store.(state.SelectiveDirtySnapshotWriter); ok && selected.SupportsSelectiveDirtySnapshot() && !dirty.All {
		return ls.aggregate.DirtySnapshot(dirty)
	}
	return ls.snapshotLocked()
}
