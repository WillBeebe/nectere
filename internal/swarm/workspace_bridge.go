package swarm

import (
	"cmp"
	"context"
	"errors"
	"path/filepath"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nectere/v2/internal/workspacecow"
)

type workspaceBus struct{ *workspace.Coordinator }

func newWorkspaceBus(m *Manager) *workspaceBus {
	b := workspaceBridge{manager: m}
	coord := workspace.NewCoordinator(m.pluginDataDir, m.nowForLineage, m.pathIndex, m.wt, b, b, b, b, b)
	rt := workspaceBridgeCoWRuntime{manager: m}
	coord.AttachCoWRuntime(rt)
	coord.AttachCoWPathRuntime(rt)
	return &workspaceBus{coord}
}

type workspaceBridgeCoWRuntime struct{ manager *Manager }

func (r workspaceBridgeCoWRuntime) cowManager() *workspacecow.Manager {
	if r.manager == nil {
		return nil
	}
	ent, err := r.manager.cowEntry(false)
	if err != nil || ent == nil {
		return nil
	}
	ent.mu.Lock()
	mgr := ent.mgr
	ent.mu.Unlock()
	return mgr
}

func (r workspaceBridgeCoWRuntime) TeardownWorkspace(ctx context.Context, wsID string) error {
	mgr := r.cowManager()
	if mgr == nil {
		return nil
	}
	err := mgr.Teardown(ctx, wsID)
	if errors.Is(err, workspacecow.ErrNotFound) {
		return nil
	}
	return err
}

func (r workspaceBridgeCoWRuntime) TeardownSwarm(ctx context.Context, swarmID string) error {
	mgr := r.cowManager()
	if mgr == nil {
		return nil
	}
	return mgr.TeardownSwarm(ctx, swarmID)
}

func (r workspaceBridgeCoWRuntime) Close(ctx context.Context) error {
	mgr := r.cowManager()
	if mgr == nil {
		return nil
	}
	return mgr.Close(ctx)
}

func (r workspaceBridgeCoWRuntime) TeardownCoWPath(ctx context.Context, req workspace.CoWPathTeardownRequest) (bool, error) {
	cowReq := workspacecow.TeardownRequest{
		RepoRoot:     req.RepoRoot,
		Path:         req.Path,
		Branch:       req.Branch,
		RootDir:      req.CoWRootDir,
		ForceOverlay: req.ForceOverlay,
	}
	if req.Record != nil {
		cowReq.ID = req.Record.ID
		cowReq.RepoRoot = cmp.Or(cowReq.RepoRoot, req.Record.RepoRoot)
		cowReq.CommonGitDir = req.Record.CommonGitDir
		cowReq.Path = cmp.Or(cowReq.Path, req.Record.Path)
		cowReq.Branch = cmp.Or(cowReq.Branch, req.Record.Branch)
		cowReq.Backend = req.Record.Backend
		if req.Record.OverlayUpperDir != "" {
			cowReq.SlotDir = filepath.Dir(filepath.Clean(req.Record.OverlayUpperDir))
		} else if req.Record.OverlayWorkDir != "" {
			cowReq.SlotDir = filepath.Dir(filepath.Clean(req.Record.OverlayWorkDir))
		}
		if cowReq.Backend == workspacecow.BackendOverlay || filepath.Base(filepath.Clean(cowReq.Path)) == "merged" {
			cowReq.MergedDir = cowReq.Path
		}
	}
	if mgr := r.cowManager(); mgr != nil {
		return mgr.TeardownByRequest(ctx, cowReq)
	}
	return workspacecow.TeardownCoWSlot(ctx, cowReq)
}
func (b *workspaceBus) close() {
	if b != nil {
		b.Coordinator.Close()
	}
}
func (b *workspaceBus) touchMemberActivityAtomic(swarm, member, conv string, now time.Time) {
	if b != nil {
		b.TouchMemberActivity(swarm, member, conv, now)
	}
}
func (m *Manager) workspaceCoordinator() *workspace.Coordinator {
	if m == nil || m.wsBus == nil {
		return nil
	}
	return m.wsBus.Coordinator
}

type workspaceBridge struct{ manager *Manager }

func (b workspaceBridge) Swarm(id string) (*workspace.SwarmView, error) {
	ls, err := b.manager.getLiveRaw(id)
	if err != nil {
		return nil, err
	}
	snap, ok := b.manager.GetSwarm(id)
	if !ok {
		return nil, nil
	}
	ls.mu.RLock()
	depth := ls.depth
	ls.mu.RUnlock()
	return &workspace.SwarmView{ID: ls.swarmID, Depth: depth, Active: ls.active.Load(), State: snap}, nil
}
func (b workspaceBridge) Swarms() []*workspace.SwarmView {
	return b.SwarmsForSettledTouches(time.Time{}, "")
}
func (b workspaceBridge) ActiveTreeSwarms(treeIDs, rootIDs map[string]bool) []*workspace.SwarmView {
	if len(treeIDs) == 0 && len(rootIDs) == 0 {
		return nil
	}
	b.manager.mu.RLock()
	ids := make([]string, 0, len(treeIDs)+2)
	for id, ls := range b.manager.swarms {
		if ls == nil || !ls.active.Load() {
			continue
		}
		if treeIDs[id] || rootIDs[id] {
			ids = append(ids, id)
			continue
		}
		if lv := ls.lightView.Load(); lv != nil && lv.Lineage != nil && lv.Lineage.RootSwarmID != "" {
			if treeIDs[lv.Lineage.RootSwarmID] || rootIDs[lv.Lineage.RootSwarmID] {
				ids = append(ids, id)
			}
			continue
		}
		// Unknown lineage (e.g. cold or pre-lightView): include conservatively.
		if ls.lightView.Load() == nil {
			ids = append(ids, id)
		}
	}
	b.manager.mu.RUnlock()
	out := make([]*workspace.SwarmView, 0, len(ids))
	for _, id := range ids {
		if v, err := b.Swarm(id); err == nil && v != nil {
			out = append(out, v)
		}
	}
	return out
}
func (b workspaceBridge) SwarmsForSettledTouches(cutoff time.Time, wsKey string) []*workspace.SwarmView {
	b.manager.mu.RLock()
	ids := make([]string, 0, 16)
	for id, ls := range b.manager.swarms {
		if ls == nil {
			continue
		}
		isActive := ls.active.Load()
		lv := ls.lightView.Load()
		if lv != nil {
			if !isActive && !cutoff.IsZero() && !lv.Summary.UpdatedAt.IsZero() && !lv.Summary.UpdatedAt.After(cutoff) {
				continue
			}
			if wsKey != "" && len(lv.WorkspaceKeys) > 0 && !slices.Contains(lv.WorkspaceKeys, wsKey) {
				continue
			}
			if !cutoff.IsZero() && lv.HasOwnedPathsKnown && !lv.HasOwnedPaths {
				continue
			}
		}
		ids = append(ids, id)
	}
	b.manager.mu.RUnlock()
	out := make([]*workspace.SwarmView, 0, len(ids))
	for _, id := range ids {
		if v, err := b.Swarm(id); err == nil && v != nil {
			out = append(out, v)
		}
	}
	return out
}
func (b workspaceBridge) MembershipsForConversation(conv string) []model.ConvMembership {
	return b.manager.MembershipsForConversation(conv)
}
func (b workspaceBridge) SwarmIDForConversation(conv string) (string, bool) {
	return b.manager.SwarmIDForConversation(conv)
}
func (b workspaceBridge) Blackboard(id string, kinds []string) []model.BlackboardEntry {
	ls, err := b.manager.getLiveShallow(id)
	if err != nil {
		return nil
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil || bb == nil {
		return nil
	}
	return bb.SnapshotForKinds(kinds...)
}
func (b workspaceBridge) TouchMember(swarm, member, expectedConversationID, expectedPublicID string, now time.Time) bool {
	ls, err := b.manager.getLiveShallow(swarm)
	if err != nil {
		return false
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || !ls.active.Load() {
		return false
	}
	return ls.aggregate.ApplyMemberActivity(lifecycle.MemberActivityCommand{Member: lifecycle.MemberIdentity{Name: member, ConversationID: expectedConversationID, PublicID: expectedPublicID}, Now: now})
}

func (b workspaceBridge) DeliverSolo(w workspace.WakeIntent) {
	if b.manager.waker != nil {
		b.manager.waker.ScheduleEvent(wakeRequest{swarmID: w.SwarmID, memberName: w.MemberName, convID: w.ConvID, seq: w.Seq, reason: w.Reason, actionPrompt: w.ActionPrompt, urgentPeer: w.UrgentPeer})
	}
}
func (b workspaceBridge) WakeEnabled() bool { return b.manager.waker != nil }
func (b workspaceBridge) WakeLimits() (int, time.Duration) {
	b.manager.mu.RLock()
	defer b.manager.mu.RUnlock()
	return b.manager.peerWakeCap, b.manager.peerWakeWindow
}
func (b workspaceBridge) Changed(id string, seq uint64) { b.manager.notifyChange(id, seq) }
func (b workspaceBridge) LeaseChanged(ws, session string) {
	b.manager.scheduleWorkspaceLeaseBroadcast(ws, session)
}
func (b workspaceBridge) Publisher() workspace.MeshPublisher {
	if b.manager.closing.Load() {
		return nil
	}
	return b.manager.getWorkspaceMeshDispatcher()
}
