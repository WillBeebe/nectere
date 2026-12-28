package workspace

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

// SwarmView is a detached snapshot. Readers must not return live aggregate state.
type SwarmView struct {
	ID     string
	Depth  int
	Active bool
	State  *model.SwarmSnapshot
}
type SwarmViews interface {
	Swarm(string) (*SwarmView, error)
	Swarms() []*SwarmView
	MembershipsForConversation(string) []model.ConvMembership
	SwarmIDForConversation(string) (string, bool)
	Blackboard(string, []string) []model.BlackboardEntry
}

// FilteredSwarmViews is an optional narrowing interface avoiding cold historical
// snapshot hydration and deep cloning on hot workspace-bus and hook paths.
type FilteredSwarmViews interface {
	ActiveTreeSwarms(treeIDs, rootIDs map[string]bool) []*SwarmView
	SwarmsForSettledTouches(cutoff time.Time, wsKey string) []*SwarmView
}
type ActivityRecorder interface {
	TouchMember(swarmID, memberName, expectedConversationID, expectedPublicID string, now time.Time) bool
}
type WakeIntent struct {
	SwarmID, MemberName, ConvID string
	Seq                         uint64
	Reason, ActionPrompt        string
	UrgentPeer                  bool
}
type Delivery interface {
	DeliverSwarm(string, WorkspaceEvent, string, time.Time)
	DeliverSolo(WakeIntent)
	WakeEnabled() bool
	WakeLimits() (int, time.Duration)
}
type Notifications interface {
	Changed(string, uint64)
	LeaseChanged(string, string)
}

// MeshSource snapshots the enabled transport before scheduling asynchronous work.
type MeshSource interface{ Publisher() MeshPublisher }
type MeshPublisher interface {
	BroadcastWorkspaceAnnounce(context.Context, RemoteWorkspaceAnnounce) error
	BroadcastWorkspaceLeaseDelta(context.Context, RemoteWorkspaceLeaseDelta) error
	SendWorkspaceMessage(context.Context, string, WorkspaceEvent) error
	BroadcastWorkspaceBlackboard(context.Context, WorkspaceEvent) error
}

// Worktrees uses the existing Git/registry owner; the coordinator adds workspace
// registration and overlap attribution without another lock or metadata ledger.
type Worktrees interface {
	Create(context.Context, string, string, string) (*worktree.Info, error)
	CreateWithOptions(context.Context, string, string, string, worktree.CreateOptions) (*worktree.Info, error)
	MergeChildWithOptions(context.Context, string, *worktree.Info, worktree.MergeOptions) (*worktree.Info, error)
	Remove(context.Context, string, string, string, bool) (*worktree.Status, error)
	CleanupSwarmDir(string) error
}

// MemoriaBriefProvider supplies an optional read-only advisory Memoria summary
// for WorkspaceBrief without coupling workspace to memrouting.
type MemoriaBriefProvider interface {
	MemoriaBriefSummary() *BriefMemoriaSummary
}

// Coordinator owns workspace sessions, events, cache/persistence lifecycle, and
// the shared path index. Aggregate reads and commands are separate narrow ports.
type Coordinator struct {
	pluginDataDir string
	wsBus         *workspaceBus
	pathIndex     *PathIndex
	views         SwarmViews
	activity      ActivityRecorder
	delivery      Delivery
	notifications Notifications
	mesh          MeshSource
	trees         Worktrees
	memoriaBrief  atomic.Pointer[MemoriaBriefProvider]
	closeHooksMu  sync.Mutex
	closeHooks    []func()
}

func (c *Coordinator) SetMemoriaBriefProvider(p MemoriaBriefProvider) {
	if c == nil {
		return
	}
	if p == nil {
		c.memoriaBrief.Store(nil)
		return
	}
	c.memoriaBrief.Store(&p)
}

func (c *Coordinator) GetMemoriaBriefProvider() MemoriaBriefProvider {
	if c == nil {
		return nil
	}
	if p := c.memoriaBrief.Load(); p != nil {
		return *p
	}
	return nil
}

func (c *Coordinator) OnClose(fn func()) {
	if c == nil || fn == nil {
		return
	}
	c.closeHooksMu.Lock()
	c.closeHooks = append(c.closeHooks, fn)
	c.closeHooksMu.Unlock()
}

func (c *Coordinator) getMemoriaBriefSummary() *BriefMemoriaSummary {
	if c == nil {
		return nil
	}
	if p := c.memoriaBrief.Load(); p != nil && *p != nil {
		return (*p).MemoriaBriefSummary()
	}
	if mp, ok := c.views.(MemoriaBriefProvider); ok {
		return mp.MemoriaBriefSummary()
	}
	return nil
}

func NewCoordinator(dir string, now func() time.Time, paths *PathIndex, trees Worktrees, views SwarmViews, activity ActivityRecorder, delivery Delivery, notifications Notifications, mesh MeshSource) *Coordinator {
	if paths == nil {
		paths = NewPathIndex()
	}
	return &Coordinator{pluginDataDir: dir, wsBus: newWorkspaceBus(dir, now), pathIndex: paths, trees: trees, views: views, activity: activity, delivery: delivery, notifications: notifications, mesh: mesh}
}
func (c *Coordinator) Close() {
	if c != nil {
		c.closeHooksMu.Lock()
		hooks := c.closeHooks
		c.closeHooks = nil
		c.closeHooksMu.Unlock()
		for _, fn := range hooks {
			fn()
		}
		c.wsBus.close()
	}
}
func (c *Coordinator) ReconcileMarkersOnStartup() {
	if c != nil {
		c.wsBus.ReconcileMarkersOnStartup()
	}
}
func (c *Coordinator) SwarmTitle(id string) string {
	if c == nil {
		return ""
	}
	return c.wsBus.SwarmTitle(id)
}
func (c *Coordinator) TouchMemberActivity(swarmID, memberName, convID string, now time.Time) {
	if c != nil {
		c.wsBus.touchMemberActivityAtomic(swarmID, memberName, convID, now)
	}
}
func (c *Coordinator) LoadMemberActivityNano(key any) int64 {
	if c == nil || c.wsBus == nil || key == nil {
		return 0
	}
	if raw, ok := c.wsBus.memberActivity.Load(key); ok {
		if ptr, ok := raw.(*atomic.Int64); ok && ptr != nil {
			return ptr.Load()
		}
	}
	return 0
}
func (c *Coordinator) DeleteMemberActivityKey(key any) {
	if c != nil && c.wsBus != nil && key != nil {
		c.wsBus.memberActivity.Delete(key)
	}
}
func (c *Coordinator) readSwarm(id string) (*SwarmView, error) {
	if c == nil || c.views == nil {
		return nil, errors.New("swarm unavailable")
	}
	return c.views.Swarm(id)
}
func (c *Coordinator) readSwarms() []*SwarmView {
	if c == nil || c.views == nil {
		return nil
	}
	return c.views.Swarms()
}
func (c *Coordinator) readActiveTreeSwarms(treeIDs, rootIDs map[string]bool) []*SwarmView {
	if c == nil || c.views == nil {
		return nil
	}
	if fv, ok := c.views.(FilteredSwarmViews); ok {
		return fv.ActiveTreeSwarms(treeIDs, rootIDs)
	}
	return c.views.Swarms()
}
func (c *Coordinator) readSwarmsForSettledTouches(cutoff time.Time, wsKey string) []*SwarmView {
	if c == nil || c.views == nil {
		return nil
	}
	if fv, ok := c.views.(FilteredSwarmViews); ok {
		return fv.SwarmsForSettledTouches(cutoff, wsKey)
	}
	return c.views.Swarms()
}
func (c *Coordinator) MembershipsForConversation(conv string) []model.ConvMembership {
	if c == nil || c.views == nil {
		return nil
	}
	return c.views.MembershipsForConversation(conv)
}
func (c *Coordinator) SwarmIDForConversation(conv string) (string, bool) {
	if c == nil || c.views == nil {
		return "", false
	}
	return c.views.SwarmIDForConversation(conv)
}
func (c *Coordinator) notifyChange(id string, seq uint64) {
	if c.notifications != nil {
		c.notifications.Changed(id, seq)
	}
}
func (c *Coordinator) scheduleWorkspaceLeaseBroadcast(ws, session string) {
	if c.notifications != nil {
		c.notifications.LeaseChanged(ws, session)
	}
}
func (c *Coordinator) wakeLimits() (int, time.Duration) {
	if c.delivery == nil {
		return 0, 0
	}
	return c.delivery.WakeLimits()
}
func (c *Coordinator) Create(ctx context.Context, repo, swarm, member string) (*worktree.Info, error) {
	return c.trees.Create(ctx, repo, swarm, member)
}
func (c *Coordinator) CreateWithOptions(ctx context.Context, repo, swarm, member string, opts worktree.CreateOptions) (*worktree.Info, error) {
	return c.trees.CreateWithOptions(ctx, repo, swarm, member, opts)
}
func (c *Coordinator) MergeChildWithOptions(ctx context.Context, parent string, child *worktree.Info, opts worktree.MergeOptions) (*worktree.Info, error) {
	info, err := c.trees.MergeChildWithOptions(ctx, parent, child, opts)
	if err != nil {
		return nil, c.AnnotateDirtyOverlapError(parent, err)
	}
	return info, nil
}
func (c *Coordinator) Remove(ctx context.Context, repo, path, base string, force bool) (*worktree.Status, error) {
	return c.RemoveMemberWorkspace(ctx, repo, path, base, force, false, "", "")
}
func (c *Coordinator) CleanupSwarmDir(id string) error { return c.trees.CleanupSwarmDir(id) }
