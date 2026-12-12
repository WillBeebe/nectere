package state

// SelectiveDirtySnapshotWriter explicitly promises that SaveDirty with All=false
// reads only named entity rows and, when Meta=true, the complete metadata header.
// Cursor members require full fallback records because the row may be absent.
// Stores replacing a whole snapshot, including flatfile, must not opt in.
type SelectiveDirtySnapshotWriter interface {
	SupportsSelectiveDirtySnapshot() bool
}
