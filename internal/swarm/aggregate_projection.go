package swarm

// adoptAttentionLocked transfers a loaded projection into its sole record owner.
// Initial constructors call it before publishing the liveSwarm; hydration calls
// it under ls.mu. The live DTO never retains an alias of the private log.
func (ls *liveSwarm) adoptAttentionLocked() {
	if ls.state == nil {
		return
	}
	ls.aggregate.RestoreAttention(ls.state.Attention)
	ls.state.Attention = nil
	ls.aggregate.Accords().Restore(ls.state.Accords, ls.state.AccordOrder)
	ls.state.Accords, ls.state.AccordOrder = nil, nil
}

// projectionSnapshotLocked materializes migrated record groups for synchronous
// persistence/read-only projections while the enclosing aggregate lock is held.
// The attention slice is detached; un-migrated fields retain their existing owner.
func (ls *liveSwarm) projectionSnapshotLocked() *SwarmSnapshot {
	if ls.state == nil {
		return nil
	}
	projection := *ls.state
	projection.Attention = ls.aggregate.Attention()
	projection.Accords, projection.AccordOrder = ls.aggregate.Accords().Snapshot(), ls.aggregate.Accords().Order()
	return &projection
}

func (ls *liveSwarm) snapshotLocked() *SwarmSnapshot {
	return cloneSwarmSnapshot(ls.projectionSnapshotLocked())
}
