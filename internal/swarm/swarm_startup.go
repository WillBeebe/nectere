package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/resources"
	"github.com/WillBeebe/nectere/internal/swarm/reviewpolicy"
	sqlstore "github.com/WillBeebe/nectere/internal/swarm/state/sql"
	"github.com/WillBeebe/nectere/internal/swarm/views"
	"github.com/WillBeebe/nectere/internal/worktree"
)

type bootConvEntry struct {
	convID         string
	memberName     string
	role           string
	depth          int
	parentSwarmID  string
	parentTaskName string
}

type bootActiveSlot struct {
	convID   string
	taskName string
}

type bootActiveMemberInfo struct {
	name             string
	convID           string
	role             string
	inherited        bool
	worktree         *worktree.Info
	poolVerifierInfo poolVerifierInfo
}

type bootLoadedSwarm struct {
	swarmID       string
	depth         int
	dir           string
	ls            *liveSwarm
	isActive      bool
	parentID      string
	parentTask    string
	rootID        string
	poolID        string
	coordConvID   string
	policy        RecursionPolicy
	hasBudget     bool
	budget        TreeBudget
	updatedAt     time.Time
	workspaceURIs []string
	title         string
	goalPurpose   string
	convEntries   []bootConvEntry
	activeMembers []bootActiveMemberInfo
	activeSlots   []bootActiveSlot
}

func cloneSwarmLineagePtr(lin *SwarmLineage) *SwarmLineage {
	return model.CloneSwarmLineagePtr(lin)
}

func cloneTreeBudgetPtr(b *TreeBudget) *TreeBudget {
	return model.CloneTreeBudgetPtr(b)
}

func buildSwarmSummaryFromState(st *SwarmSnapshot, depth int) SwarmSummary {
	return views.BuildSwarmSummaryFromState(st, depth)
}

func (ls *liveSwarm) refreshLightViewLocked() {
	if ls == nil || !ls.aggregate.Hydrated() {
		return
	}
	lv := &swarmLightView{
		Summary:     ls.aggregate.Summary(ls.depth),
		Lineage:     ls.aggregate.Lineage(),
		Budget:      ls.aggregate.Budget(),
		CoordConvID: ls.aggregate.CoordinatorConvID(),
	}
	ls.lightView.Store(lv)
}

// restoreTerminalHeader rebuilds runtime indexes without hydrating historical records.
func restoreTerminalHeader(header *sqlstore.TerminalHeader, dir, statePath string, backend StoreBackend) *bootLoadedSwarm {
	metaSnap := header.Metadata
	parentID := ""
	parentTask := ""
	rootID := metaSnap.SwarmID
	poolID := ""
	depth := 0
	if metaSnap.Lineage != nil {
		parentID = metaSnap.Lineage.ParentSwarmID
		parentTask = metaSnap.Lineage.ParentTaskName
		if metaSnap.Lineage.RootSwarmID != "" {
			rootID = metaSnap.Lineage.RootSwarmID
		}
		poolID = metaSnap.Lineage.VerifierPoolSwarmID
		if metaSnap.Lineage.Depth > 0 {
			depth = metaSnap.Lineage.Depth
		}
	}

	var convEntries []bootConvEntry
	if metaSnap.CoordinatorConvID != "" {
		convEntries = append(convEntries, bootConvEntry{
			convID:         metaSnap.CoordinatorConvID,
			memberName:     RoleCoordinator,
			role:           RoleCoordinator,
			depth:          depth,
			parentSwarmID:  parentID,
			parentTaskName: parentTask,
		})
	}
	activeMembers := 0
	for _, member := range header.Members {
		if member.State != MemberStateKilled {
			activeMembers++
		}
		if member.ConversationID != "" {
			convEntries = append(convEntries, bootConvEntry{convID: member.ConversationID, memberName: member.Name, role: member.Role, depth: depth, parentSwarmID: parentID, parentTaskName: parentTask})
		}
	}

	pendingAtt := 0
	for _, ev := range metaSnap.Attention {
		if ev.Pending {
			pendingAtt++
		}
	}

	stateStore, sErr := NewSwarmStateStore(dir, metaSnap.SwarmID, depth, backend)
	if sErr != nil {
		return nil
	}
	sqlSt, _ := stateStore.(*sqlStateStore)

	sum := SwarmSummary{
		SwarmID:           metaSnap.SwarmID,
		Title:             metaSnap.Title,
		GoalPurpose:       metaSnap.GoalPurpose,
		Status:            metaSnap.Status,
		PermissionPolicy:  metaSnap.PermissionPolicy,
		CoordinatorConvID: metaSnap.CoordinatorConvID,
		NexumGoalID:       metaSnap.NexumGoalID,
		NexumPlanHead:     metaSnap.NexumPlanHead,
		BoardSeq:          metaSnap.BoardSeq,
		MemberCount:       len(header.Members),
		ActiveMembers:     activeMembers,
		TaskCount:         header.Tasks,
		AcceptedTasks:     header.AcceptedTasks,
		OpenAccords:       header.OpenAccords,
		TotalAccords:      header.Accords,
		PendingAttention:  pendingAtt,
		Depth:             depth,
		ParentSwarmID:     parentID,
		ParentTaskName:    parentTask,
		PruneReason:       metaSnap.PruneReason,
		PruneDisposition:  metaSnap.PruneDisposition,
		GoalStoreMode:     metaSnap.GoalStoreMode,
		ConsensusMode:     metaSnap.ConsensusMode,
		ProtocolVersion:   metaSnap.ProtocolVersion,
		EpochHeight:       metaSnap.EpochHeight,
		CreatedAt:         metaSnap.CreatedAt,
		UpdatedAt:         metaSnap.UpdatedAt,
	}

	ls := &liveSwarm{
		swarmID: metaSnap.SwarmID,
		depth:   depth,
		dir:     dir,

		stateStore: stateStore,
		sqlState:   sqlSt,
		boardPath:  filepath.Join(dir, "board.jsonl"),
		statePath:  statePath,

		shardedOpts: swarmStoreOpenOpts(&metaSnap),
	}
	if !metaSnap.UpdatedAt.IsZero() {
		ls.lastActivityUnixNano.Store(metaSnap.UpdatedAt.UnixNano())
	} else {
		ls.lastActivityUnixNano.Store(time.Now().UnixNano())
	}
	if authCfg, ok := loadAuthorityClusterConfig(dir); ok {
		ls.v3ClusterID = authCfg.ClusterID
		ls.v3AuthorityMembers = slices.Clone(authCfg.Members)
	}
	ls.active.Store(false)
	ls.lightView.Store(&swarmLightView{
		Summary:     sum,
		Lineage:     cloneSwarmLineagePtr(metaSnap.Lineage),
		Budget:      cloneTreeBudgetPtr(metaSnap.Budget),
		CoordConvID: metaSnap.CoordinatorConvID,
	})

	out := &bootLoadedSwarm{
		swarmID:     metaSnap.SwarmID,
		depth:       depth,
		dir:         dir,
		ls:          ls,
		isActive:    false,
		parentID:    parentID,
		parentTask:  parentTask,
		rootID:      rootID,
		poolID:      poolID,
		coordConvID: metaSnap.CoordinatorConvID,
		policy:      effectiveRecursionPolicy(metaSnap.Recursion),
		updatedAt:   metaSnap.UpdatedAt,
		convEntries: convEntries,
	}
	if metaSnap.Budget != nil {
		out.hasBudget = true
		out.budget = *metaSnap.Budget
	}
	return out
}

func (m *Manager) loadExistingSwarms() error {
	swarmsRoot := filepath.Join(m.dataDir, "swarms")
	entries, err := os.ReadDir(swarmsRoot)
	if err != nil {
		return nil
	}
	dirs := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() && e.Name() != "archive" {
			dirs = append(dirs, e.Name())
		}
	}
	if len(dirs) == 0 {
		return nil
	}

	var headers sqlstore.TerminalHeaders
	defer headers.Close()

	loadOne := func(swarmDirName string) *bootLoadedSwarm {
		dir := filepath.Join(swarmsRoot, swarmDirName)
		statePath := filepath.Join(dir, "state.json")

		stateStore, sErr := NewSwarmStateStore(dir, swarmDirName, 0, m.backend)
		if sErr != nil {
			return nil
		}

		// Fast path: header-only read for terminal SQLite swarms (skips full JSON unmarshal,
		// schema DDL, Nexum stores, KeyVault, ArtifactStore, and WAL checkpoint/TRUNCATE).
		if stateStore.BackendMode() == StoreBackendSQLite {
			dbPath := filepath.Join(dir, "nexum.db")
			if owner, oErr := readDBOwnerMarker(dir); oErr == nil && owner != "" {
				dbPath = filepath.Join(swarmsRoot, owner, "nexum.db")
			}
			if info, stErr := os.Stat(dbPath); stErr == nil && !info.IsDir() {
				if header, err := headers.Read(context.Background(), dbPath, swarmDirName); err == nil && header != nil {
					if row := restoreTerminalHeader(header, dir, statePath, m.backend); row != nil {
						return row
					}
				}
			}
		}

		st, loadErr := stateStore.LoadSnapshot()
		if loadErr != nil && errors.Is(loadErr, os.ErrNotExist) && stateStore.BackendMode() == StoreBackendSQLite {
			ff := newFlatFileStateStore(dir)
			if ffSnap, ffErr := ff.LoadSnapshot(); ffErr == nil && ffSnap != nil && ffSnap.SwarmID != "" {
				st = ffSnap
				loadErr = nil
				stateStore = ff
			}
		}
		if loadErr != nil || st == nil || st.SwarmID == "" {
			_ = closeBackendSwarmDB(m.backend, swarmDirName)
			return nil
		}
		normalizeLoadedSnapshot(st)
		rehydrateAccordProposalPolicies(st.SwarmID, st.Accords)
		depth := 0
		if st.Lineage != nil && st.Lineage.Depth > 0 {
			depth = st.Lineage.Depth
			if stateStore.BackendMode() == StoreBackendSQLite {
				if reStore, rErr := NewSwarmStateStore(dir, st.SwarmID, depth, m.backend); rErr == nil {
					stateStore = reStore
				}
			}
		}
		sqlSt, _ := stateStore.(*sqlStateStore)

		ls := &liveSwarm{
			swarmID: st.SwarmID,
			depth:   depth,
			dir:     dir,

			stateStore: stateStore,
			sqlState:   sqlSt,
			boardPath:  filepath.Join(dir, "board.jsonl"),
			statePath:  statePath,
		}
		if !st.UpdatedAt.IsZero() {
			ls.lastActivityUnixNano.Store(st.UpdatedAt.UnixNano())
		} else {
			ls.lastActivityUnixNano.Store(time.Now().UnixNano())
		}
		ls.shardedOpts = swarmStoreOpenOpts(st)
		if authCfg, ok := loadAuthorityClusterConfig(dir); ok {
			ls.v3ClusterID = authCfg.ClusterID
			ls.v3AuthorityMembers = slices.Clone(authCfg.Members)
		}

		rootID := st.SwarmID
		parentID := ""
		parentTask := ""
		poolID := ""
		if st.Lineage != nil {
			if st.Lineage.RootSwarmID != "" {
				rootID = st.Lineage.RootSwarmID
			}
			parentID = st.Lineage.ParentSwarmID
			parentTask = st.Lineage.ParentTaskName
			poolID = st.Lineage.VerifierPoolSwarmID
		}

		ls.aggregate.Restore(st)
		ls.refreshLightViewLocked()
		out := &bootLoadedSwarm{
			swarmID:       st.SwarmID,
			depth:         depth,
			dir:           dir,
			ls:            ls,
			parentID:      parentID,
			parentTask:    parentTask,
			rootID:        rootID,
			poolID:        poolID,
			coordConvID:   st.CoordinatorConvID,
			policy:        effectiveRecursionPolicy(st.Recursion),
			updatedAt:     st.UpdatedAt,
			workspaceURIs: slices.Clone(st.WorkspaceURIs),
			title:         st.Title,
			goalPurpose:   st.GoalPurpose,
		}
		if st.Budget != nil {
			out.hasBudget = true
			out.budget = *st.Budget
		}

		if st.Status == SwarmStatusActive {
			stores, lease, err := openSwarmStoresWithOptionsAtDepth(m.backend, st.SwarmID, depth, ls.shardedOpts)
			if err != nil {
				return nil
			}
			if m.storeRegistry.PerSwarmCacheBytes() != 0 {
				applyNexumCacheBudget(stores, m.storeRegistry.PerSwarmCacheBytes())
			}
			vault, err := OpenKeyVault(filepath.Join(dir, "vault.enc"), st.SwarmID, m.vaultKey)
			if err != nil {
				if lease != nil {
					_ = lease.Release()
				}
				return nil
			}
			arts, err := OpenArtifactStore(filepath.Join(dir, "artifacts"))
			if err != nil {
				if lease != nil {
					_ = lease.Release()
				}
				return nil
			}
			if err := m.registerSwarmResidency(ls, stores, lease, true); err != nil {
				_ = closeStoresLease(stores, lease)
				return nil
			}
			ls.vault = vault
			ls.artifacts = arts
			ls.active.Store(true)
			ls.idxDirty.Store(true)
			out.isActive = true

			if st.CoordinatorConvID != "" {
				out.convEntries = append(out.convEntries, bootConvEntry{
					convID:         st.CoordinatorConvID,
					memberName:     RoleCoordinator,
					role:           RoleCoordinator,
					depth:          depth,
					parentSwarmID:  parentID,
					parentTaskName: parentTask,
				})
			}
			for _, mem := range ls.aggregate.Members() {
				if mem == nil {
					continue
				}
				if mem.ConversationID != "" && mem.State != MemberStateKilled {
					out.convEntries = append(out.convEntries, bootConvEntry{
						convID:         mem.ConversationID,
						memberName:     mem.Name,
						role:           mem.Role,
						depth:          depth,
						parentSwarmID:  parentID,
						parentTaskName: parentTask,
					})
					out.activeMembers = append(out.activeMembers, bootActiveMemberInfo{
						name:      mem.Name,
						convID:    mem.ConversationID,
						role:      mem.Role,
						inherited: mem.Inherited,
						worktree:  cloneWorktreeInfo(mem.Worktree),
						poolVerifierInfo: poolVerifierInfo{
							Name:             mem.Name,
							ConvID:           mem.ConversationID,
							ForkSourceConvID: mem.ForkSourceConvID,
							ForkRootConvID:   mem.ForkRootConvID,
							PublicID:         mem.PublicID,
							ModelEnum:        mem.ModelEnum,
							ModelLabel:       mem.ModelLabel,
							ModelRequested:   mem.ModelRequested,
							ModelFamily:      nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)),
							CostTier:         mem.CostTier,
							Transport:        mem.Transport,
							ComlinkPeer:      mem.ComlinkPeer,
							ComlinkCallID:    mem.ComlinkCallID,
							ReviewsCompleted: mem.ReviewsCompleted,
						},
					})
				}
			}
			for _, t := range ls.aggregate.Tasks() {
				if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
					if am := ls.aggregate.Member(t.Assignee); am != nil && am.State != MemberStateKilled && am.ConversationID != "" {
						out.activeSlots = append(out.activeSlots, bootActiveSlot{
							convID:   am.ConversationID,
							taskName: t.Name,
						})
					}
				}
			}
			return out
		}

		// Terminal (non-active) flat-file / fallback swarm: keep header view in RAM and drop full snapshot.
		if st.CoordinatorConvID != "" {
			out.convEntries = append(out.convEntries, bootConvEntry{
				convID:         st.CoordinatorConvID,
				memberName:     RoleCoordinator,
				role:           RoleCoordinator,
				depth:          depth,
				parentSwarmID:  parentID,
				parentTaskName: parentTask,
			})
		}
		for _, mem := range ls.aggregate.Members() {
			if mem != nil && mem.ConversationID != "" {
				out.convEntries = append(out.convEntries, bootConvEntry{
					convID:         mem.ConversationID,
					memberName:     mem.Name,
					role:           mem.Role,
					depth:          depth,
					parentSwarmID:  parentID,
					parentTaskName: parentTask,
				})
			}
		}
		ls.active.Store(false)
		ls.aggregate.Restore(nil)
		_ = closeBackendSwarmDB(m.backend, st.SwarmID)
		return out
	}

	results := make([]*bootLoadedSwarm, len(dirs))
	numWorkers := min(8, max(1, runtime.NumCPU()))
	if numWorkers > len(dirs) {
		numWorkers = len(dirs)
	}
	if numWorkers <= 1 {
		for i, d := range dirs {
			results[i] = loadOne(d)
		}
	} else {
		var nextIdx atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < numWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= len(dirs) {
						return
					}
					results[idx] = loadOne(dirs[idx])
				}
			}()
		}
		wg.Wait()
	}

	loaded := make([]*bootLoadedSwarm, 0, len(results))
	var historical []*bootLoadedSwarm
	for _, r := range results {
		if r == nil || r.ls == nil {
			continue
		}
		if r.ls.residency == nil {
			if err := m.registerSwarmResidency(r.ls, nil, nil, r.isActive); err != nil {
				log.Printf("[swarm] register store residency %q: %v", r.swarmID, err)
				continue
			}
		}
		m.swarms[r.swarmID] = r.ls
		loaded = append(loaded, r)
		if r.isActive {
			m.registerBlackboardAnnealHook(r.swarmID)
			for _, ce := range r.convEntries {
				m.addConvMembershipLocked(ce.convID, ConvMembership{
					SwarmID:        r.swarmID,
					MemberName:     ce.memberName,
					Role:           ce.role,
					Depth:          ce.depth,
					ParentSwarmID:  ce.parentSwarmID,
					ParentTaskName: ce.parentTaskName,
				})
			}
			for _, am := range r.activeMembers {
				if am.worktree != nil {
					m.registerWorktreeWorkspace(r.swarmID, am.worktree)
				}
			}
			if m.pathIndex != nil {
				m.pathIndex.RegisterSwarmWorkspaces(r.swarmID, r.workspaceURIs)
				m.restoreSwarmPathLeasesLocked(r.ls)
			}
			m.registerSwarmWorkspaceWithRoot(r.swarmID, r.rootID, r.title, r.goalPurpose, r.workspaceURIs)
		} else {
			historical = append(historical, r)
		}
	}

	// Pass 2: Initialize per-root treeTrackers, pool verifier mirrors, and active execution slots
	// in strictly ascending (Depth, SwarmID) order so root vaults & trackers exist before children attach.
	sort.Slice(loaded, func(i, j int) bool {
		if loaded[i].depth != loaded[j].depth {
			return loaded[i].depth < loaded[j].depth
		}
		return loaded[i].swarmID < loaded[j].swarmID
	})
	for _, item := range loaded {
		tr := m.treeTrackers[item.rootID]
		if tr == nil {
			tr = newRootTreeTracker(item.rootID, item.policy, item.budget, m.nowForLineage())
			m.treeTrackers[item.rootID] = tr
		}
		item.ls.treeTracker = tr
		actTime := item.updatedAt
		if actTime.IsZero() {
			actTime = m.nowForLineage().UTC()
		}
		tr.RegisterSwarm(item.swarmID, item.parentID, &item.ls.lastActivityUnixNano, item.isActive, actTime)
		if item.isActive && item.depth > 0 && item.hasBudget {
			tr.RegisterChildBudget(item.swarmID, item.budget)
		}
		if item.isActive && item.ls.vault != nil {
			tr.SetPoolVault(item.swarmID, item.ls.vault, item.coordConvID)
		}
		if item.poolID != "" {
			item.ls.verifierPoolVault = tr.PoolVault(item.poolID)
		}
		if item.isActive {
			for _, am := range item.activeMembers {
				if am.convID != "" {
					tr.RegisterExistingMember(item.swarmID, am.convID)
				}
				if am.role == RoleVerifier && !am.inherited {
					tr.UpsertPoolVerifier(item.swarmID, am.poolVerifierInfo)
				}
			}
			for _, slot := range item.activeSlots {
				var generation uint64
				var host *resources.HostActive
				if item.ls.aggregate.Hydrated() {
					if task := item.ls.aggregate.Task(slot.taskName); task != nil {
						generation = task.Generation
						if member := item.ls.aggregate.Member(task.Assignee); member != nil && isLocalActiveConvEligible(member.ConversationID, member.Transport) {
							host = m.localActive
						}
					}
				}
				scope := resources.Scope{SwarmID: item.swarmID, TaskName: slot.taskName, Generation: generation}
				m.taskResources.SetExecution(scope, resources.RestoreExecution(scope, slot.convID, tr.RootResources, host, m.maxLocalActiveLimit()))
			}
		}
	}

	sort.Slice(historical, func(i, j int) bool {
		return historical[i].swarmID < historical[j].swarmID
	})
	for _, item := range historical {
		for _, ce := range item.convEntries {
			if ce.convID != "" && len(m.byConv[ce.convID]) == 0 {
				m.addConvMembershipLocked(ce.convID, ConvMembership{
					SwarmID:        item.swarmID,
					MemberName:     ce.memberName,
					Role:           ce.role,
					Depth:          ce.depth,
					ParentSwarmID:  ce.parentSwarmID,
					ParentTaskName: ce.parentTaskName,
				})
			}
		}
	}
	return nil
}

func (m *Manager) restoreSwarmPathLeasesLocked(ls *liveSwarm) {
	if m == nil || m.pathIndex == nil || ls == nil || !ls.aggregate.Hydrated() {
		return
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		switch t.Status {
		case TaskStatusActive, TaskStatusReported, TaskStatusReviewed, TaskStatusWaitingPaths, TaskStatusUnclaimed:
		default:
			continue
		}
		if t.Assignee != "" {
			if memberBypassesLocalPathIndex(ls.aggregate.Member(t.Assignee)) {
				continue
			}
		}
		if len(t.OwnedPaths) == 0 && len(t.ReadPaths) == 0 {
			continue
		}
		req := ls.buildPathLeaseReqLocked(t, t.Assignee)
		m.pathIndex.RestoreTaskLease(ls.aggregate.WorkspaceURIs(), req, t.Status, ls.aggregate.PathLeaseMode())
	}
}

// ensureHydrated lazily opens NexumStores, KeyVault, and ArtifactStore for historical swarms on demand.
func (m *Manager) ensureHydrated(ls *liveSwarm) error {
	if ls == nil {
		return errors.New("nil swarm")
	}
	releasePin := ls.residency.Pin()
	defer releasePin()
	if err := m.ensureSnapshotHydrated(ls); err != nil {
		return err
	}
	if err := m.lockHydrated(ls); err != nil {
		return err
	}
	defer ls.mu.Unlock()

	if !ls.residency.Snapshot().Resident {
		ls.mu.Unlock()
		err := ls.residency.EnsureResident()
		ls.mu.Lock()
		if err != nil {
			return fmt.Errorf("lazy open nexum stores for %q: %w", ls.swarmID, err)
		}
		if err := m.ensureStateLocked(ls); err != nil {
			return err
		}
	}
	if ls.vault == nil {
		vault, err := OpenKeyVault(filepath.Join(ls.dir, "vault.enc"), ls.swarmID, m.vaultKey)
		if err != nil {
			return fmt.Errorf("lazy open keyvault for %q: %w", ls.swarmID, err)
		}
		ls.vault = vault
	}
	if ls.artifacts == nil {
		arts, err := OpenArtifactStore(filepath.Join(ls.dir, "artifacts"))
		if err != nil {
			return fmt.Errorf("lazy open artifact store for %q: %w", ls.swarmID, err)
		}
		ls.artifacts = arts
	}
	return nil
}

func (m *Manager) ensureArtifacts(ls *liveSwarm) (*ArtifactStore, error) {
	if ls == nil {
		return nil, errors.New("nil swarm")
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if ls.artifacts == nil {
		arts, err := OpenArtifactStore(filepath.Join(ls.dir, "artifacts"))
		if err != nil {
			return nil, err
		}
		ls.artifacts = arts
	}
	return ls.artifacts, nil
}

func allRequiredWitnessesReviewed(t *TaskRecord) bool {
	return reviewpolicy.AllReviewed(t)
}

func missingRequiredWitnesses(t *TaskRecord) []string {
	return reviewpolicy.MissingWitnesses(t)
}

func (ls *liveSwarm) hasPendingActionLocked(mem *MemberRecord) bool {
	if mem == nil || mem.State == MemberStateKilled {
		return false
	}
	if mem.PendingWakeSeq > mem.LastReadSeq {
		return true
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
			if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
				return true
			}
		}
		if mem.Name == RoleCoordinator && t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
			return true
		}
	}
	return ls.aggregate.Accords().NeedsBallot(mem.Name)
}

// scheduleActiveConvsSync coalesces high-frequency active_convs.json updates
// onto the background flusher goroutine without blocking concurrent worker RPCs.
func (m *Manager) scheduleActiveConvsSync() {
	if m == nil || m.idxSyncCh == nil {
		return
	}
	select {
	case m.idxSyncCh <- struct{}{}:
	default:
	}
}

func (m *Manager) collectActiveConvMetas() map[string]activeconv.Meta {
	if m.swarmConvEntries == nil {
		m.swarmConvEntries = make(map[string]map[string]activeconv.SwarmMetaEntry)
	}

	m.mu.RLock()
	dirtyList := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		// Fast-path skip clean swarms without acquiring ls.mu.Lock().
		if ls.idxDirty.Load() {
			dirtyList = append(dirtyList, ls)
		}
	}
	for sid := range m.swarmConvEntries {
		ls, exists := m.swarms[sid]
		if !exists || ls == nil || !ls.active.Load() {
			delete(m.swarmConvEntries, sid)
		}
	}
	m.mu.RUnlock()

	// Sort only idxDirty swarms by (depth asc, swarmID asc) to maintain strict global lock order.
	sort.Slice(dirtyList, func(i, j int) bool {
		if dirtyList[i].depth != dirtyList[j].depth {
			return dirtyList[i].depth < dirtyList[j].depth
		}
		return dirtyList[i].swarmID < dirtyList[j].swarmID
	})

	for _, ls := range dirtyList {
		ls.mu.Lock()
		m.idxSyncLockedSwarms.Add(1)
		ls.idxDirty.Store(false)
		if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
			boardSeq := ls.aggregate.BoardSeq()
			parentID := ""
			depth := ls.depth
			if ls.aggregate.Lineage() != nil {
				parentID = ls.aggregate.Lineage().ParentSwarmID
				if ls.aggregate.Lineage().Depth > depth {
					depth = ls.aggregate.Lineage().Depth
				}
			}
			perConv := make(map[string]activeconv.SwarmMetaEntry, len(ls.aggregate.Members()))
			for _, mem := range ls.aggregate.Members() {
				if mem == nil || mem.State == MemberStateKilled || activeconv.IsSyntheticConvID(mem.ConversationID) {
					continue
				}
				perConv[mem.ConversationID] = activeconv.SwarmMetaEntry{
					SwarmID:          ls.aggregate.SwarmID(),
					MemberName:       mem.Name,
					Role:             mem.Role,
					Status:           mem.State,
					Depth:            depth,
					ParentSwarmID:    parentID,
					RelevantBoardSeq: mem.RelevantBoardSeq,
					BoardSeq:         boardSeq,
					LastSeenSeq:      mem.LastSeenPromptSeq,
					HasPendingAction: ls.hasPendingActionLocked(mem),
				}
			}
			m.swarmConvEntries[ls.swarmID] = perConv
		} else {
			delete(m.swarmConvEntries, ls.swarmID)
		}
		ls.mu.Unlock()
	}

	byConvEntries := make(map[string][]activeconv.SwarmMetaEntry)
	for _, perConv := range m.swarmConvEntries {
		for convID, entry := range perConv {
			byConvEntries[convID] = append(byConvEntries[convID], entry)
		}
	}

	out := make(map[string]activeconv.Meta, len(byConvEntries))
	for convID, entries := range byConvEntries {
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].Depth != entries[j].Depth {
				return entries[i].Depth < entries[j].Depth
			}
			return entries[i].SwarmID < entries[j].SwarmID
		})
		out[convID] = activeconv.NormalizeMeta(convID, activeconv.Meta{
			ConversationID: convID,
			Swarms:         entries,
		})
	}
	return out
}

func (m *Manager) reconcileActiveConvsOnStartup() {
	m.syncIdxMu.Lock()
	defer m.syncIdxMu.Unlock()

	cur := m.collectActiveConvMetas()
	activeSet := make(map[string]struct{}, len(cur))
	for convID, meta := range cur {
		activeSet[convID] = struct{}{}
		dirtyKey := activeConvDirtyKey(meta)
		if dirtyKey == "" {
			if raw, err := json.Marshal(meta); err == nil {
				dirtyKey = string(raw)
			}
		}
		if err := activeconv.WriteConvMeta(m.pluginDataDir, convID, meta); err == nil {
			m.writtenActiveConv[convID] = dirtyKey
		}
	}
	_ = activeconv.ReconcileShards(m.pluginDataDir, activeSet)
	if m.wsBus != nil {
		m.wsBus.ReconcileMarkersOnStartup()
	}
}

func (m *Manager) syncActiveConvsIndex() {
	m.syncIdxMu.Lock()
	defer m.syncIdxMu.Unlock()

	cur := m.collectActiveConvMetas()

	// Dirty-tracked per-conversation shard writes (zero O(N) monolithic rewrites; skips comlink: IDs
	// and unaffected members whose RelevantBoardSeq/LastSeenSeq/HasPendingAction did not change).
	for convID, meta := range cur {
		dirtyKey := activeConvDirtyKey(meta)
		if dirtyKey == "" {
			raw, err := json.Marshal(meta)
			if err != nil {
				continue
			}
			dirtyKey = string(raw)
		}
		if prev, ok := m.writtenActiveConv[convID]; ok && prev == dirtyKey {
			continue
		}
		if err := activeconv.WriteConvMeta(m.pluginDataDir, convID, meta); err == nil {
			m.writtenActiveConv[convID] = dirtyKey
		}
	}
	for convID := range m.writtenActiveConv {
		if _, alive := cur[convID]; alive {
			continue
		}
		_ = activeconv.RemoveConvMeta(m.pluginDataDir, convID)
		delete(m.writtenActiveConv, convID)
	}
}

func (m *Manager) getLiveRaw(swarmID string) (*liveSwarm, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	m.mu.RLock()
	ls, ok := m.swarms[swarmID]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("swarm %q not found", swarmID)
	}
	return ls, nil
}
