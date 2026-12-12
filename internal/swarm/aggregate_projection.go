package swarm

// snapshotLocked materializes a detached snapshot under the live swarm lock.
func (ls *liveSwarm) snapshotLocked() *SwarmSnapshot { return ls.aggregate.Snapshot() }
