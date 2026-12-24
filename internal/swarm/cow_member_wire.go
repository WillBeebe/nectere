package swarm

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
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

// isLocalCoWPolicyEnabled reports whether NECTERE_LOCAL_COW opts into full
// Fari workspace_mode_policy promotion (policy|on|1|true|always) for blank
// SpawnMember workspace requests.
func isLocalCoWPolicyEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(envLocalCoW))) {
	case "policy", "on", "1", "true", "always":
		return true
	default:
		return false
	}
}

// resolveMemberCoWMode upgrades blank/default local worker enrollment using
// the Fari workspace_mode_policy (when NECTERE_LOCAL_COW=policy|on|1|true|always)
// or the same-package CoW trigger (when NECTERE_LOCAL_COW=auto), while leaving
// legacy unset defaults unchanged so zero-regression callers stay on inherit.
func (m *Manager) resolveMemberCoWMode(ls *liveSwarm, req SpawnMemberRequest, role, transportMode, wsMode string, baseWS []string) string {
	if wsMode != WorkspaceInherit || strings.TrimSpace(req.Workspace) != "" {
		return wsMode
	}
	policyMode := isLocalCoWPolicyEnabled()
	autoMode := isLocalCoWAutoEnabled()
	if (!policyMode && !autoMode) || transportMode == TransportComlink || !IsWorkerLikeRole(role) {
		return wsMode
	}
	if strings.TrimSpace(req.ForkFrom) != "" || len(baseWS) == 0 || ls == nil {
		return wsMode
	}
	repoDir := firstLocalPathFromURIs(baseWS)

	if policyMode {
		dec := m.ResolveMemberWorkspaceMode(context.Background(), WorkspaceModePlacementRequest{
			SwarmID:       ls.swarmID,
			Role:          role,
			TaskName:      req.TaskName,
			TaskPrefix:    req.TaskPrefix,
			HasForkFrom:   strings.TrimSpace(req.ForkFrom) != "",
			ScopedPaths:   req.ScopedPaths,
			TransportMode: transportMode,
			ComlinkPeer:   req.ComlinkPeer,
			WorkspaceURIs: baseWS,
		})
		if dec.Mode != "" {
			return dec.Mode
		}
		return wsMode
	}

	ls.mu.RLock()
	if !ls.aggregate.Hydrated() {
		ls.mu.RUnlock()
		return wsMode
	}
	ownedPaths, readPaths, readOnly := collectMemberTaskPathsLocked(&ls.aggregate, req)
	promote := shouldAutoEnableCoWLocked(&ls.aggregate, req, repoDir)
	ls.mu.RUnlock()
	if !promote {
		return wsMode
	}
	dec, err := EvaluateWorkspaceMode(WorkspaceModeInput{
		Role:                   role,
		ReadOnly:               readOnly,
		HasForkFrom:            strings.TrimSpace(req.ForkFrom) != "",
		WorkspaceDir:           repoDir,
		OwnedPaths:             ownedPaths,
		ReadPaths:              readPaths,
		TargetHasFuseOverlayFS: true,
	})
	if err != nil || dec.Mode == WorkspaceInherit {
		return wsMode
	}
	return WorkspaceCoW
}

func collectMemberTaskPathsLocked(agg *lifecycle.Aggregate, req SpawnMemberRequest) (ownedPaths, readPaths []string, readOnly bool) {
	if agg == nil {
		return slices.Clone(req.ScopedPaths), nil, false
	}
	ownedPaths = slices.Clone(req.ScopedPaths)
	if rawTask := strings.TrimSpace(req.TaskName); rawTask != "" {
		t := agg.Task(sanitizeName(rawTask))
		if t == nil {
			t = agg.Task(rawTask)
		}
		if t != nil {
			if len(ownedPaths) == 0 {
				ownedPaths = slices.Clone(t.OwnedPaths)
			}
			readPaths = slices.Clone(t.ReadPaths)
			return ownedPaths, readPaths, t.ReadOnly
		}
	}
	if prefix := sanitizeName(req.TaskPrefix); prefix != "" {
		matched := 0
		allRO := true
		for _, tn := range agg.TaskOrder() {
			t := agg.Task(tn)
			if t == nil || IsTaskTerminalStatus(t.Status) || !strings.HasPrefix(t.Name, prefix) {
				continue
			}
			matched++
			if !t.ReadOnly {
				allRO = false
			}
			if len(req.ScopedPaths) == 0 {
				for _, p := range t.OwnedPaths {
					if !slices.Contains(ownedPaths, p) {
						ownedPaths = append(ownedPaths, p)
					}
				}
			}
			for _, p := range t.ReadPaths {
				if !slices.Contains(readPaths, p) {
					readPaths = append(readPaths, p)
				}
			}
		}
		if matched > 0 {
			return ownedPaths, readPaths, allRO
		}
	}
	return ownedPaths, readPaths, false
}

func buildIsolatedWorkerWorkspaceURIs(primaryURI string, baseWS []string, sub SubRepoResolution) []string {
	out := make([]string, 0, 1+len(sub.SiblingReadRepos)+max(0, len(baseWS)-1))
	add := func(uri string) {
		u := strings.TrimSpace(uri)
		if u == "" || slices.Contains(out, u) {
			return
		}
		out = append(out, u)
	}
	add(primaryURI)
	if sub.IsMultiRepoParent && sub.ContainerDir != "" {
		for _, sib := range sub.SiblingReadRepos {
			add(fileURIForLocalDir(filepath.Join(sub.ContainerDir, sib)))
		}
	}
	for i := 1; i < len(baseWS); i++ {
		add(baseWS[i])
	}
	return out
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
		if sub := ResolveSubRepoTarget(repoDir, t.OwnedPaths, t.ReadPaths); sub.IsMultiRepoParent && !sub.SingleGitRepo {
			continue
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
	origWSMode := wsMode
	wsMode = m.resolveMemberCoWMode(ls, req, role, transportMode, wsMode, baseWS)
	autoPromoted := origWSMode == WorkspaceInherit && strings.TrimSpace(req.Workspace) == "" && wsMode != WorkspaceInherit
	if wsMode != WorkspaceWorktree && wsMode != WorkspaceCoW {
		return wsMode, nil, workerWS, func() {}, nil
	}
	if len(baseWS) == 0 {
		return wsMode, nil, workerWS, func() {}, fmt.Errorf("workspace=%s requires an active git workspace on the swarm", wsMode)
	}

	var (
		ownedPaths []string
		readPaths  []string
	)
	if ls != nil {
		ls.mu.RLock()
		if ls.aggregate.Hydrated() {
			ownedPaths, readPaths, _ = collectMemberTaskPathsLocked(&ls.aggregate, req)
		}
		ls.mu.RUnlock()
	} else {
		ownedPaths = slices.Clone(req.ScopedPaths)
	}
	plainRoot := firstLocalPathFromURIs(baseWS)
	sub := ResolveSubRepoTarget(plainRoot, ownedPaths, readPaths)
	if sub.IsMultiRepoParent && sub.Err != nil {
		if autoPromoted {
			return WorkspaceInherit, nil, workerWS, func() {}, nil
		}
		return wsMode, nil, workerWS, func() {}, sub.Err
	}

	if wsMode == WorkspaceCoW {
		repoDir := plainRoot
		if sub.IsMultiRepoParent && sub.ResolvedRepoDir != "" {
			repoDir = sub.ResolvedRepoDir
		}
		ws, err := m.ProvisionWorkerCoW(ctx, workspacecow.ProvisionRequest{
			RepoDir:      repoDir,
			SwarmID:      swarmID,
			WorkerName:   name,
			TaskName:     sanitizeName(req.TaskName),
			OwnedPaths:   ownedPaths,
			ContainerDir: sub.ContainerDir,
			SubRepoName:  sub.SubRepoName,
			SiblingRepos: sub.SiblingReadRepos,
		})
		if err != nil {
			return wsMode, nil, workerWS, func() {}, err
		}
		info := cowRecordFromWorkspace(ws).WorktreeInfo()
		cleanup := func() {
			_ = m.TeardownWorkerCoW(context.Background(), swarmID, name)
		}
		return wsMode, info, buildIsolatedWorkerWorkspaceURIs(info.URI, baseWS, sub), cleanup, nil
	}

	var (
		info *worktree.Info
		err  error
	)
	targetRepo := baseWS[0]
	scopedForWT := req.ScopedPaths
	if sub.IsMultiRepoParent && sub.ResolvedRepoDir != "" {
		targetRepo = sub.ResolvedRepoDir
		if len(scopedForWT) > 0 && len(sub.StrippedOwnedPaths) > 0 {
			scopedForWT = sub.StrippedOwnedPaths
		}
	}
	if len(scopedForWT) > 0 || req.IncludeDirtyPaths || req.AllowDisjointDirty {
		info, err = m.workspaceCoordinator().CreateWithOptions(ctx, targetRepo, swarmID, name, worktree.CreateOptions{
			ScopedPaths:        scopedForWT,
			IncludeDirtyPaths:  req.IncludeDirtyPaths,
			AllowDisjointDirty: req.AllowDisjointDirty || len(scopedForWT) > 0,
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
	return wsMode, info, buildIsolatedWorkerWorkspaceURIs(info.URI, baseWS, sub), cleanup, nil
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
	var (
		wsMode  string
		taskGen uint64
	)
	ls.mu.RLock()
	if mem := ls.aggregate.Member(worker); mem != nil {
		wsMode = mem.WorkspaceMode
	}
	if t := ls.aggregate.Task(sanitizeName(taskName)); t != nil {
		taskGen = t.Generation
	}
	ls.mu.RUnlock()
	if wsMode != model.WorkspaceCoW {
		return
	}
	if m.isCoWTaskGenLanded(swarmID, taskName, taskGen) {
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
	landRes, lErr := m.LandAcceptedTaskCoW(ctx, CoWLandTaskRequest{
		SwarmID:    swarmID,
		TaskName:   taskName,
		WorkerName: worker,
		Workspace:  ws,
		Verify:     m.effectiveCoWVerifyFunc(),
	})
	if lErr != nil {
		log.Printf("[swarm/cow] continuous landing for %s/%s (@%s): %v", swarmID, taskName, worker, lErr)
		return
	}
	if landRes != nil && landRes.Landing != nil {
		m.markCoWTaskGenLanded(swarmID, taskName, taskGen, landRes.Landing.LandedCommit)
	}
}
