package swarm

import (
	"context"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/workspacecow"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

const envLocalCoW = "NECTERE_LOCAL_COW"

// isLocalCoWAutoEnabled reports whether opt-in NECTERE_LOCAL_COW=auto is active.
func isLocalCoWAutoEnabled() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv(envLocalCoW)), "auto")
}

// resolveMemberCoWMode upgrades blank/default local worker enrollment to
// WorkspaceCoW when NECTERE_LOCAL_COW=auto and >=2 local workers/tasks target
// the same Go package, leaving default behavior unchanged when disabled.
func (m *Manager) resolveMemberCoWMode(ls *liveSwarm, req SpawnMemberRequest, role, transportMode, wsMode string, baseWS []string) string {
	if wsMode != WorkspaceInherit || strings.TrimSpace(req.Workspace) != "" {
		return wsMode
	}
	if !isLocalCoWAutoEnabled() || transportMode == TransportComlink || !IsWorkerLikeRole(role) {
		return wsMode
	}
	if strings.TrimSpace(req.ForkFrom) != "" || len(baseWS) == 0 || ls == nil {
		return wsMode
	}
	repoDir := firstLocalPathFromURIs(baseWS)

	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		return wsMode
	}
	if shouldAutoEnableCoWLocked(&ls.aggregate, req, repoDir) {
		return WorkspaceCoW
	}
	return wsMode
}

func shouldAutoEnableCoWLocked(agg *lifecycle.Aggregate, req SpawnMemberRequest, repoDir string) bool {
	if agg == nil {
		return false
	}
	tasks := agg.Tasks()
	if len(tasks) < 2 {
		return false
	}

	// Count distinct active/pending tasks targeting each Go package dir, plus
	// check which Go packages this worker is bound to (via TaskName or TaskPrefix).
	pkgTaskCount := make(map[string]int)
	reqTask := sanitizeName(req.TaskName)
	reqPrefix := sanitizeName(req.TaskPrefix)
	workerPkgs := make(map[string]bool)

	for _, t := range tasks {
		if t == nil || t.ReadOnly || len(t.OwnedPaths) == 0 {
			continue
		}
		if t.Status == TaskStatusAccepted || t.Status == TaskStatusSkipped ||
			t.Status == TaskStatusCancelled || t.Status == TaskStatusSuperseded ||
			t.Status == TaskStatusBypassed {
			continue
		}
		// Skip tasks leased exclusively to remote Comlink workers.
		if t.Assignee != "" {
			if am := agg.Member(t.Assignee); am != nil && am.Transport == TransportComlink {
				continue
			}
		}
		pkgs := affectedGoPackages(repoDir, t.OwnedPaths)
		if len(pkgs) == 0 {
			continue
		}
		matchesWorker := (reqTask != "" && t.Name == reqTask) ||
			(reqPrefix != "" && strings.HasPrefix(t.Name, reqPrefix))
		for _, pkg := range pkgs {
			pkgTaskCount[pkg]++
			if matchesWorker {
				workerPkgs[pkg] = true
			}
		}
	}

	if len(workerPkgs) > 0 {
		for pkg := range workerPkgs {
			if pkgTaskCount[pkg] >= 2 {
				return true
			}
		}
		return false
	}

	// Unbound worker (empty TaskName and TaskPrefix): upgrade if >=2 tasks share a Go
	// package AND at least one other local worker exists or is active in the swarm.
	sharedPkg := false
	for _, n := range pkgTaskCount {
		if n >= 2 {
			sharedPkg = true
			break
		}
	}
	if !sharedPkg {
		return false
	}
	for _, mem := range agg.Members() {
		if mem != nil && mem.State != MemberStateKilled && mem.Transport != TransportComlink && IsWorkerLikeRole(mem.Role) {
			return true
		}
	}
	return false
}

// prepareMemberCoWOrWorktree provisions either an isolated git worktree or a
// local CoW workspace (including NECTERE_LOCAL_COW=auto promotion) for a local/exec
// member, returning updated wsMode, worktree metadata projection, workspace URIs,
// and an idempotent rollback cleanup closure.
func (m *Manager) prepareMemberCoWOrWorktree(
	ctx context.Context,
	ls *liveSwarm,
	swarmID, name, role string,
	req SpawnMemberRequest,
	wsMode string,
	baseWS []string,
	transportMode string,
) (string, *worktree.Info, []string, func(), error) {
	workerWS := baseWS
	if transportMode == TransportComlink {
		return wsMode, nil, workerWS, func() {}, nil
	}
	wsMode = m.resolveMemberCoWMode(ls, req, role, transportMode, wsMode, baseWS)
	if wsMode != WorkspaceWorktree && wsMode != WorkspaceCoW {
		return wsMode, nil, workerWS, func() {}, nil
	}
	if len(baseWS) == 0 {
		return wsMode, nil, workerWS, func() {}, fmt.Errorf("workspace=%s requires an active git workspace on the swarm", wsMode)
	}

	if wsMode == WorkspaceCoW {
		repoDir := firstLocalPathFromURIs(baseWS)
		if !worktree.IsGitRepoDir(repoDir) {
			candidates := req.ScopedPaths
			if len(candidates) == 0 && strings.TrimSpace(req.TaskName) != "" && ls != nil {
				ls.mu.RLock()
				if t := ls.aggregate.Task(sanitizeName(req.TaskName)); t != nil {
					candidates = slices.Clone(t.OwnedPaths)
				}
				ls.mu.RUnlock()
			}
			if resolvedRepo, _, _, isMulti, rErr := worktree.ResolveChildRepoForScopedPaths(repoDir, candidates); isMulti {
				if rErr != nil {
					return wsMode, nil, workerWS, func() {}, rErr
				}
				repoDir = resolvedRepo
			}
		}
		ws, err := m.ProvisionWorkerCoW(ctx, workspacecow.ProvisionRequest{
			RepoDir:    repoDir,
			SwarmID:    swarmID,
			WorkerName: name,
			TaskName:   sanitizeName(req.TaskName),
		})
		if err != nil {
			return wsMode, nil, workerWS, func() {}, err
		}
		info := cowRecordFromWorkspace(ws).WorktreeInfo()
		cleanup := func() {
			_ = m.TeardownWorkerCoW(context.Background(), swarmID, name)
		}
		return wsMode, info, []string{info.URI}, cleanup, nil
	}

	var (
		info *worktree.Info
		err  error
	)
	targetRepo := baseWS[0]
	if len(req.ScopedPaths) == 0 && strings.TrimSpace(req.TaskName) != "" && ls != nil {
		if plain := firstLocalPathFromURIs(baseWS); plain != "" && !worktree.IsGitRepoDir(plain) {
			var taskOwned []string
			ls.mu.RLock()
			if t := ls.aggregate.Task(sanitizeName(req.TaskName)); t != nil {
				taskOwned = slices.Clone(t.OwnedPaths)
			}
			ls.mu.RUnlock()
			if resolvedRepo, _, _, isMulti, rErr := worktree.ResolveChildRepoForScopedPaths(plain, taskOwned); isMulti {
				if rErr != nil {
					return wsMode, nil, workerWS, func() {}, rErr
				}
				targetRepo = resolvedRepo
			}
		}
	}
	if len(req.ScopedPaths) > 0 || req.IncludeDirtyPaths || req.AllowDisjointDirty {
		info, err = m.workspaceCoordinator().CreateWithOptions(ctx, targetRepo, swarmID, name, worktree.CreateOptions{
			ScopedPaths:        req.ScopedPaths,
			IncludeDirtyPaths:  req.IncludeDirtyPaths,
			AllowDisjointDirty: req.AllowDisjointDirty || len(req.ScopedPaths) > 0,
		})
	} else {
		info, err = m.workspaceCoordinator().Create(ctx, targetRepo, swarmID, name)
	}
	if err != nil {
		return wsMode, nil, workerWS, func() {}, err
	}
	cleanup := func() {
		_, _ = m.workspaceCoordinator().Remove(context.Background(), info.RepoRoot, info.Path, info.BaseCommit, true)
	}
	return wsMode, info, []string{info.URI}, cleanup, nil
}

// landAcceptedTaskCoWIfActive atomically 3-way merges and lands a CoW worker's
// changes upon task acceptance without affecting inherit/worktree defaults.
func (m *Manager) notifyAndLandAcceptedTasks(swarmID string, accepted ...[2]string) {
	for _, at := range accepted {
		if at[0] == "" {
			continue
		}
		m.NotifyTaskReportedOrAccepted(swarmID, at[0])
		m.landAcceptedTaskCoWIfActive(context.Background(), swarmID, at[0], at[1])
	}
}

func (m *Manager) landAcceptedTaskCoWIfActive(ctx context.Context, swarmID, taskName, workerName string) {
	if m == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(taskName) == "" {
		return
	}
	worker := normalizeMemberName(workerName)
	if worker == "" {
		ls, err := m.getLiveShallow(swarmID)
		if err == nil && ls != nil {
			ls.mu.RLock()
			if t := ls.aggregate.Task(sanitizeName(taskName)); t != nil {
				worker = t.Assignee
			}
			ls.mu.RUnlock()
		}
	}
	if worker == "" {
		return
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return
	}
	ls.mu.RLock()
	mem := ls.aggregate.Member(worker)
	wsMode := ""
	if mem != nil {
		wsMode = mem.WorkspaceMode
	}
	ls.mu.RUnlock()
	if wsMode != model.WorkspaceCoW {
		return
	}
	ent, err := m.cowEntry(false)
	if err != nil || ent == nil {
		return
	}
	ent.mu.Lock()
	mgr := ent.mgr
	ent.mu.Unlock()
	if mgr == nil {
		return
	}
	ws, ok := mgr.LookupByWorker(swarmID, worker)
	if !ok || ws == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, lErr := m.LandAcceptedTaskCoW(ctx, CoWLandTaskRequest{
		SwarmID:    swarmID,
		TaskName:   taskName,
		WorkerName: worker,
		Workspace:  ws,
	}); lErr != nil {
		log.Printf("[swarm/cow] continuous landing for %s/%s (@%s): %v", swarmID, taskName, worker, lErr)
	}
}
