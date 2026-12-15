package workspace

import (
	"context"
	"slices"
	"time"
)

// RoomSnapshot exposes detached diagnostics without sharing the room's maps or lock.
type RoomSnapshot struct {
	Version         uint64
	SoloWakeBuckets int
	Events          []WorkspaceEvent
}

func (c *Coordinator) RoomSnapshot(key string) RoomSnapshot {
	c.wsBus.mu.Lock()
	defer c.wsBus.mu.Unlock()
	r := c.wsBus.rooms[key]
	if r == nil {
		return RoomSnapshot{}
	}
	out := RoomSnapshot{Version: r.version, SoloWakeBuckets: len(r.soloWakeLog)}
	for _, e := range r.events {
		out.Events = append(out.Events, cloneWorkspaceEvent(e))
	}
	return out
}
func (c *Coordinator) StateEpoch() uint64             { return c.wsBus.stateEpoch.Load() }
func (c *Coordinator) ClearMemberActivity(key string) { c.wsBus.memberActivity.Delete(key) }
func (c *Coordinator) ClearRecentTouches(key string) {
	c.wsBus.mu.Lock()
	defer c.wsBus.mu.Unlock()
	if r := c.wsBus.rooms[key]; r != nil {
		clear(r.recentTouches)
	}
}
func (c *Coordinator) WaitAsync() { c.wsBus.waitAsyncForTests() }

// SetDirtyPathsReader installs the repository reader before serving requests.
func (c *Coordinator) SetDirtyPathsReader(fn func(context.Context, string) ([]string, bool, error)) {
	c.wsBus.mu.Lock()
	defer c.wsBus.mu.Unlock()
	c.wsBus.dirtyPathsFn = fn
}
func (c *Coordinator) RefreshDirtyPaths(ctx context.Context, key string) error {
	c.wsBus.mu.Lock()
	fn := c.wsBus.dirtyPathsFn
	c.wsBus.mu.Unlock()
	_, err := c.wsBus.fetchAndStoreDirtyPaths(ctx, key, fn)
	return err
}
func (c *Coordinator) RefreshRepoIdentity(ctx context.Context, key string, timeout time.Duration) {
	c.wsBus.fetchAndStoreRepoIdentity(ctx, key, timeout)
}

func cloneWorkspaceEvent(e WorkspaceEvent) WorkspaceEvent {
	if e.Wake != nil {
		wake := *e.Wake
		e.Wake = &wake
	}
	e.Paths = slices.Clone(e.Paths)
	e.OriginSig = slices.Clone(e.OriginSig)
	if e.ArtifactRef != nil {
		cp := *e.ArtifactRef
		e.ArtifactRef = &cp
	}
	return e
}
