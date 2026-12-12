package sqlstore

// SaveDirtyWithLease selects exactly the dirty entity keys and preserves all
// unselected SQL rows; dirty.All remains a complete-snapshot operation.
func (*Store) SupportsSelectiveDirtySnapshot() bool { return true }
