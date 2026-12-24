package swarm

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nectere/v2/internal/workspacecow"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

type swarmCoWEntry struct {
	mu             sync.Mutex
	mgr            *workspacecow.Manager
	queue          *workspacecow.LandingQueue
	verifyFn       workspacecow.VerifyFunc
	verifySet      bool
	landedTaskGens map[string]string // "swarmID\x00taskName\x00gen" -> landedCommit
}

var swarmCoWRegistry sync.Map // *Manager -> *swarmCoWEntry

type swarmCoWRuntimeAdapter struct {
	mgr *workspacecow.Manager
}

func (a swarmCoWRuntimeAdapter) TeardownWorkspace(ctx context.Context, wsID string) error {
	err := a.mgr.Teardown(ctx, wsID)
	if errors.Is(err, workspacecow.ErrNotFound) {
		return nil
	}
	return err
}

func (a swarmCoWRuntimeAdapter) TeardownSwarm(ctx context.Context, swarmID string) error {
	return a.mgr.TeardownSwarm(ctx, swarmID)
}

func (a swarmCoWRuntimeAdapter) Close(ctx context.Context) error {
	return a.mgr.Close(ctx)
}

func cowRecordFromWorkspace(ws *workspacecow.Workspace) workspace.CoWWorkspaceRecord {
	if ws == nil {
		return workspace.CoWWorkspaceRecord{}
	}
	return workspace.CoWWorkspaceRecord{
		ID:              ws.ID,
		SwarmID:         ws.SwarmID,
		WorkerName:      ws.WorkerName,
		TaskName:        ws.TaskName,
		RepoRoot:        ws.RepoRoot,
		CommonGitDir:    ws.CommonGitDir,
		Path:            ws.Path,
		Backend:         string(ws.Backend),
		BaseCommit:      ws.BaseCommit,
		Branch:          ws.Branch,
		GoCacheDir:      ws.GoCacheDir,
		OverlayLowerDir: ws.LowerDir,
		OverlayUpperDir: ws.UpperDir,
		OverlayWorkDir:  ws.WorkDir,
		CreatedAt:       ws.CreatedAt,
	}
}

func (m *Manager) cowEntry(create bool) (*swarmCoWEntry, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if raw, ok := swarmCoWRegistry.Load(m); ok {
		return raw.(*swarmCoWEntry), nil
	}
	if !create {
		return nil, nil
	}
	ent := &swarmCoWEntry{}
	actual, _ := swarmCoWRegistry.LoadOrStore(m, ent)
	return actual.(*swarmCoWEntry), nil
}

func (m *Manager) ensureCoW(cfgOverride *workspacecow.Config) (*workspacecow.Manager, *workspacecow.LandingQueue, error) {
	ent, err := m.cowEntry(true)
	if err != nil {
		return nil, nil, err
	}
	coord := m.workspaceCoordinator()
	ent.mu.Lock()
	defer ent.mu.Unlock()
	if ent.mgr != nil && ent.queue != nil {
		return ent.mgr, ent.queue, nil
	}
	cfg := workspacecow.Config{}
	if cfgOverride != nil {
		cfg = *cfgOverride
	}
	if strings.TrimSpace(cfg.RootDir) == "" {
		if coord != nil {
			cfg.RootDir = coord.CoWRootDir()
		}
		if strings.TrimSpace(cfg.RootDir) == "" && strings.TrimSpace(m.pluginDataDir) != "" {
			cfg.RootDir = filepath.Join(m.pluginDataDir, "cow")
		}
		if strings.TrimSpace(cfg.RootDir) == "" {
			return nil, nil, errors.New("swarm/cow: pluginDataDir is required for CoW storage root")
		}
	}
	mgr, err := workspacecow.NewManager(cfg)
	if err != nil {
		return nil, nil, err
	}
	q, err := workspacecow.NewLandingQueue(mgr)
	if err != nil {
		_ = mgr.Close(context.Background())
		return nil, nil, err
	}
	ent.mgr = mgr
	ent.queue = q
	if coord != nil {
		coord.AttachCoWRuntime(swarmCoWRuntimeAdapter{mgr: mgr})
	}
	return mgr, q, nil
}

// CoWLandTaskRequest describes an atomic CoW landing triggered on task acceptance.
type CoWLandTaskRequest struct {
	SwarmID            string
	TaskName           string
	WorkerName         string // optional; inferred from TaskRecord.Assignee when empty
	RepoDir            string // optional; inferred from Workspace or swarm WorkspaceURIs when empty
	Workspace          *workspacecow.Workspace
	SourceCommitSHA    string
	SourceRef          string
	BaseCommit         string
	Patch              []byte
	TouchedPaths       []string
	DeletedPaths       []string
	Mode               workspacecow.LandingMode
	CommitMessage      string
	AuthorName         string
	AuthorEmail        string
	Verify             workspacecow.VerifyFunc
	AllowDisjointDirty *bool
	TeardownAfterLand  bool
	// AllowUnaccepted bypasses the TaskStatusAccepted gate (intended for explicit caller overrides).
	AllowUnaccepted bool
}

// CoWLandTaskResult bundles the atomic landing outcome and optional board sequence.
type CoWLandTaskResult struct {
	Landing  *workspacecow.LandingResult `json:"landing"`
	BoardSeq uint64                      `json:"board_seq,omitempty"`
}

// ConfigureCoW initializes the Manager's local CoW Manager and Atomic Landing
// Queue with explicit configuration (primarily for custom backend/GOCACHE wiring).
func (m *Manager) ConfigureCoW(cfg workspacecow.Config) (*workspacecow.Manager, *workspacecow.LandingQueue, error) {
	return m.ensureCoW(&cfg)
}

// CoWManager returns the Manager's local CoW workspace Manager.
func (m *Manager) CoWManager() (*workspacecow.Manager, error) {
	mgr, _, err := m.ensureCoW(nil)
	return mgr, err
}

// CoWLandingQueue returns the Manager's Continuous Atomic Landing Queue.
func (m *Manager) CoWLandingQueue() (*workspacecow.LandingQueue, error) {
	_, q, err := m.ensureCoW(nil)
	return q, err
}

// SetCoWLandingVerifier overrides the incremental verification hook run by
// automatic CoW acceptance landings (passing nil disables verification). When
// never set, settlement landings default to workspacecow.IncrementalGoTestVerifier().
func (m *Manager) SetCoWLandingVerifier(fn workspacecow.VerifyFunc) {
	ent, err := m.cowEntry(true)
	if err != nil || ent == nil {
		return
	}
	ent.mu.Lock()
	ent.verifyFn = fn
	ent.verifySet = true
	ent.mu.Unlock()
}

func (m *Manager) effectiveCoWVerifyFunc() workspacecow.VerifyFunc {
	ent, err := m.cowEntry(false)
	if err == nil && ent != nil {
		ent.mu.Lock()
		set := ent.verifySet
		fn := ent.verifyFn
		ent.mu.Unlock()
		if set {
			return fn
		}
	}
	return workspacecow.IncrementalGoTestVerifier()
}

func cowTaskGenKey(swarmID, taskName string, gen uint64) string {
	return fmt.Sprintf("%s\x00%s\x00%d", strings.TrimSpace(swarmID), sanitizeName(taskName), gen)
}

func (m *Manager) markCoWTaskGenLanded(swarmID, taskName string, gen uint64, commit string) {
	ent, err := m.cowEntry(true)
	if err != nil || ent == nil {
		return
	}
	ent.mu.Lock()
	if ent.landedTaskGens == nil {
		ent.landedTaskGens = make(map[string]string)
	}
	ent.landedTaskGens[cowTaskGenKey(swarmID, taskName, gen)] = commit
	ent.mu.Unlock()
}

func (m *Manager) isCoWTaskGenLanded(swarmID, taskName string, gen uint64) bool {
	ent, err := m.cowEntry(false)
	if err != nil || ent == nil {
		return false
	}
	ent.mu.Lock()
	_, ok := ent.landedTaskGens[cowTaskGenKey(swarmID, taskName, gen)]
	ent.mu.Unlock()
	return ok
}

type settlementCoWLandingPlan struct {
	ws         *workspacecow.Workspace
	repoDir    string
	ownedPaths []string
	wsURIs     []string
	workerName string
	gen        uint64
}

// prepareCoWLandingForSettlementLocked inspects whether an accepted task is
// backed by a live local WorkspaceCoW checkout that has not yet been landed
// for this generation. Caller MUST hold ls.mu.
func (m *Manager) prepareCoWLandingForSettlementLocked(ls *liveSwarm, taskName, workerName string, rec *TaskRecord) *settlementCoWLandingPlan {
	if m == nil || ls == nil || rec == nil || workerName == "" {
		return nil
	}
	mem := ls.aggregate.Member(workerName)
	if mem == nil || mem.WorkspaceMode != WorkspaceCoW {
		return nil
	}
	ent, err := m.cowEntry(false)
	if err != nil || ent == nil {
		return nil
	}
	key := cowTaskGenKey(ls.swarmID, taskName, rec.Generation)
	ent.mu.Lock()
	mgr := ent.mgr
	_, alreadyLanded := ent.landedTaskGens[key]
	ent.mu.Unlock()
	if alreadyLanded || mgr == nil {
		return nil
	}
	ws, ok := mgr.LookupByWorker(ls.swarmID, workerName)
	if !ok || ws == nil {
		return nil
	}
	wsURIs := slices.Clone(ls.aggregate.WorkspaceURIs())
	ownedPaths := slices.Clone(rec.OwnedPaths)
	repoDir := strings.TrimSpace(ws.RepoRoot)
	if repoDir == "" {
		repoDir = firstLocalPathFromURIs(wsURIs)
	}
	if repoDir != "" && !worktree.IsGitRepoDir(repoDir) {
		if sub := ResolveSubRepoTarget(repoDir, ownedPaths, rec.ReadPaths); sub.IsMultiRepoParent && sub.SingleGitRepo && sub.ResolvedRepoDir != "" {
			repoDir = sub.ResolvedRepoDir
		}
	}
	return &settlementCoWLandingPlan{
		ws:         ws,
		repoDir:    repoDir,
		ownedPaths: ownedPaths,
		wsURIs:     wsURIs,
		workerName: workerName,
		gen:        rec.Generation,
	}
}

// executeCoWLandingForSettlement runs atomic 3-way hunk merge + incremental
// verification through the Continuous Atomic Landing Queue outside ls.mu.
func (m *Manager) executeCoWLandingForSettlement(ctx context.Context, swarmID, taskName string, plan *settlementCoWLandingPlan) (*workspacecow.LandingResult, error) {
	if plan == nil {
		return nil, nil
	}
	_, q, err := m.ensureCoW(nil)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	landRes, landErr := q.Land(ctx, workspacecow.LandingRequest{
		RepoDir:    plan.repoDir,
		SwarmID:    swarmID,
		TaskName:   taskName,
		WorkerName: plan.workerName,
		Generation: plan.gen,
		Workspace:  plan.ws,
		OwnedPaths: plan.ownedPaths,
		Verify:     m.effectiveCoWVerifyFunc(),
	})
	if landErr != nil {
		if coord := m.workspaceCoordinator(); coord != nil && plan.repoDir != "" {
			landErr = coord.AnnotateCoWLandingError(plan.repoDir, landErr)
		}
		return nil, landErr
	}
	return landRes, nil
}

// ProvisionWorkerCoW provisions a local CoW workspace (fuse-overlayfs on Linux
// with automatic git worktree fallback) for a swarm worker and registers it on
// the Workspace Bus. When the swarm workspace is a multi-repo container
// directory and owned_paths resolve to one git sub-repo, RepoDir resolves to
// <workspace>/<subrepo> while keeping sibling repos readable.
func (m *Manager) ProvisionWorkerCoW(ctx context.Context, req workspacecow.ProvisionRequest) (*workspacecow.Workspace, error) {
	mgr, _, err := m.ensureCoW(nil)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.RepoDir) == "" && strings.TrimSpace(req.SwarmID) != "" {
		if repoDir := m.primarySwarmRepoDir(req.SwarmID); repoDir != "" {
			req.RepoDir = repoDir
		}
	}
	var readPaths []string
	if strings.TrimSpace(req.SwarmID) != "" && strings.TrimSpace(req.TaskName) != "" {
		if ls, lErr := m.getLiveShallow(req.SwarmID); lErr == nil && ls != nil {
			ls.mu.RLock()
			if ls.aggregate.Hydrated() {
				if t := ls.aggregate.Task(sanitizeName(req.TaskName)); t != nil {
					if len(req.OwnedPaths) == 0 {
						req.OwnedPaths = slices.Clone(t.OwnedPaths)
					}
					readPaths = slices.Clone(t.ReadPaths)
				}
			}
			ls.mu.RUnlock()
		}
	}
	if strings.TrimSpace(req.RepoDir) != "" && !worktree.IsGitRepoDir(req.RepoDir) {
		sub := ResolveSubRepoTarget(req.RepoDir, req.OwnedPaths, readPaths)
		if sub.IsMultiRepoParent {
			if sub.Err != nil {
				return nil, sub.Err
			}
			req.RepoDir = sub.ResolvedRepoDir
			req.ContainerDir = sub.ContainerDir
			req.SubRepoName = sub.SubRepoName
			for _, sib := range sub.SiblingReadRepos {
				if !slices.Contains(req.SiblingRepos, sib) {
					req.SiblingRepos = append(req.SiblingRepos, sib)
				}
			}
		}
	}
	ws, err := mgr.Provision(ctx, req)
	if err != nil {
		return nil, err
	}
	if coord := m.workspaceCoordinator(); coord != nil {
		_ = coord.RegisterCoWWorkspace(cowRecordFromWorkspace(ws))
	}
	return ws, nil
}

// TeardownWorkerCoW cleanly unmounts and removes a worker's active CoW workspace.
func (m *Manager) TeardownWorkerCoW(ctx context.Context, swarmID, workerName string) error {
	if m == nil {
		return nil
	}
	if coord := m.workspaceCoordinator(); coord != nil {
		if rec, ok := coord.LookupCoWWorkspace(swarmID, workerName); ok {
			coord.UnregisterCoWWorkspace(rec.ID)
		}
	}
	ent, err := m.cowEntry(false)
	if err != nil || ent == nil {
		return nil
	}
	ent.mu.Lock()
	mgr := ent.mgr
	ent.mu.Unlock()
	if mgr == nil {
		return nil
	}
	ws, ok := mgr.LookupByWorker(swarmID, workerName)
	if !ok || ws == nil {
		return nil
	}
	err = mgr.Teardown(ctx, ws.ID)
	if errors.Is(err, workspacecow.ErrNotFound) {
		return nil
	}
	return err
}

// TeardownSwarmCoW tears down all active CoW workspaces associated with swarmID.
func (m *Manager) TeardownSwarmCoW(ctx context.Context, swarmID string) error {
	if m == nil {
		return nil
	}
	if coord := m.workspaceCoordinator(); coord != nil {
		return coord.TeardownSwarmCoW(ctx, swarmID)
	}
	ent, err := m.cowEntry(false)
	if err != nil || ent == nil {
		return nil
	}
	ent.mu.Lock()
	mgr := ent.mgr
	ent.mu.Unlock()
	if mgr == nil {
		return nil
	}
	return mgr.TeardownSwarm(ctx, swarmID)
}

// CloseCoW unmounts and removes all active CoW workspaces owned by this Manager.
func (m *Manager) CloseCoW(ctx context.Context) error {
	if m == nil {
		return nil
	}
	raw, loaded := swarmCoWRegistry.LoadAndDelete(m)
	var coordErr error
	if coord := m.workspaceCoordinator(); coord != nil {
		coordErr = coord.CloseCoW(ctx)
	}
	if !loaded {
		return coordErr
	}
	ent := raw.(*swarmCoWEntry)
	ent.mu.Lock()
	mgr := ent.mgr
	ent.mgr = nil
	ent.queue = nil
	ent.mu.Unlock()
	if mgr == nil {
		return coordErr
	}
	if err := mgr.Close(ctx); err != nil {
		return err
	}
	return coordErr
}

// LandAcceptedTaskCoW executes atomic 3-way landing for an accepted swarm task
// through the Continuous Atomic Landing Queue, recording Commitment Plane cards
// on clean landing, structured HunkConflict remediation (Scriptum / 1-turn rebase),
// or incremental verification failure.
func (m *Manager) LandAcceptedTaskCoW(ctx context.Context, req CoWLandTaskRequest) (*CoWLandTaskResult, error) {
	mgr, q, err := m.ensureCoW(nil)
	if err != nil {
		return nil, err
	}
	coord := m.workspaceCoordinator()

	swarmID := strings.TrimSpace(req.SwarmID)
	taskName := sanitizeName(req.TaskName)
	workerName := normalizeMemberName(req.WorkerName)
	var (
		ls             *liveSwarm
		gen            uint64
		wsURIs         []string
		taskOwnedPaths []string
	)
	if swarmID != "" && taskName != "" {
		ls, err = m.getLiveShallow(swarmID)
		if err != nil {
			return nil, err
		}
		ls.mu.RLock()
		if !ls.aggregate.Hydrated() {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("swarm %q is not hydrated", swarmID)
		}
		rec, ok := ls.aggregate.LookupTask(taskName)
		if !ok || rec == nil {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("task %q not found in swarm %q", req.TaskName, swarmID)
		}
		if !req.AllowUnaccepted && rec.Status != TaskStatusAccepted {
			status := rec.Status
			ls.mu.RUnlock()
			return nil, fmt.Errorf("task %q cannot land before acceptance (status=%s)", taskName, status)
		}
		if workerName == "" {
			workerName = rec.Assignee
		}
		gen = rec.Generation
		wsURIs = append([]string(nil), ls.aggregate.WorkspaceURIs()...)
		taskOwnedPaths = slices.Clone(rec.OwnedPaths)
		ls.mu.RUnlock()
	}

	ws := req.Workspace
	if ws == nil && swarmID != "" && workerName != "" {
		if found, ok := mgr.LookupByWorker(swarmID, workerName); ok {
			ws = found
		}
	}
	repoDir := strings.TrimSpace(req.RepoDir)
	if repoDir == "" && ws != nil {
		repoDir = ws.RepoRoot
	}
	if repoDir == "" {
		repoDir = firstLocalPathFromURIs(wsURIs)
	}
	if repoDir != "" && !worktree.IsGitRepoDir(repoDir) {
		if ws != nil && worktree.IsGitRepoDir(ws.RepoRoot) {
			repoDir = ws.RepoRoot
		} else {
			candidates := taskOwnedPaths
			if len(candidates) == 0 {
				candidates = req.TouchedPaths
			}
			if sub := ResolveSubRepoTarget(repoDir, candidates, nil); sub.IsMultiRepoParent {
				if sub.Err != nil {
					return nil, sub.Err
				}
				repoDir = sub.ResolvedRepoDir
			}
		}
	}

	landRes, err := q.Land(ctx, workspacecow.LandingRequest{
		RepoDir:            repoDir,
		SwarmID:            swarmID,
		TaskName:           taskName,
		WorkerName:         workerName,
		Generation:         gen,
		Workspace:          ws,
		SourceCommitSHA:    req.SourceCommitSHA,
		SourceRef:          req.SourceRef,
		BaseCommit:         req.BaseCommit,
		Patch:              req.Patch,
		OwnedPaths:         taskOwnedPaths,
		TouchedPaths:       req.TouchedPaths,
		DeletedPaths:       req.DeletedPaths,
		Mode:               req.Mode,
		CommitMessage:      req.CommitMessage,
		AuthorName:         req.AuthorName,
		AuthorEmail:        req.AuthorEmail,
		Verify:             req.Verify,
		AllowDisjointDirty: req.AllowDisjointDirty,
		TeardownAfterLand:  req.TeardownAfterLand,
	})
	if err != nil {
		if coord != nil && repoDir != "" {
			err = coord.AnnotateCoWLandingError(repoDir, err)
		}
		if ls != nil {
			m.recordCoWLandingFailure(ls, taskName, workerName, gen, err)
		}
		return nil, err
	}
	if req.TeardownAfterLand && ws != nil && coord != nil {
		coord.UnregisterCoWWorkspace(ws.ID)
	}

	var boardSeq uint64
	if ls != nil {
		boardSeq = m.recordCoWLandingSuccess(ls, taskName, workerName, gen, landRes)
		if !landRes.EmptyDiff && len(wsURIs) > 0 {
			m.notifyWorkspaceLeaseChanged(swarmID, wsURIs)
		}
	}
	return &CoWLandTaskResult{Landing: landRes, BoardSeq: boardSeq}, nil
}

func (m *Manager) recordCoWLandingSuccess(ls *liveSwarm, taskName, workerName string, gen uint64, res *workspacecow.LandingResult) uint64 {
	if ls == nil || res == nil {
		return 0
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	return m.recordCoWLandingSuccessLocked(ls, taskName, workerName, gen, res, false)
}

func (m *Manager) recordCoWLandingSuccessLocked(ls *liveSwarm, taskName, workerName string, gen uint64, res *workspacecow.LandingResult, deferPersist bool) uint64 {
	if ls == nil || res == nil || !ls.aggregate.Hydrated() {
		return 0
	}
	summary := fmt.Sprintf("Atomically landed task %q (gen %d, @%s) onto %s", taskName, gen, nonEmpty(workerName, RoleCoordinator), shortStr(res.LandedCommit, 12))
	if res.EmptyDiff {
		summary = fmt.Sprintf("Task %q (gen %d, @%s) produced empty diff against %s (no-op landing)", taskName, gen, nonEmpty(workerName, RoleCoordinator), shortStr(res.PriorHEAD, 12))
	} else if res.ThreeWayMerged {
		summary += fmt.Sprintf(" via 3-way merge (%s)", strings.Join(res.MergedFiles, ","))
	}
	meta := map[string]string{
		"prior_head":       res.PriorHEAD,
		"landed_commit":    res.LandedCommit,
		"mode":             string(res.Mode),
		"three_way_merged": fmt.Sprintf("%t", res.ThreeWayMerged),
		"empty_diff":       fmt.Sprintf("%t", res.EmptyDiff),
		"verified":         fmt.Sprintf("%t", res.Verified),
		"staging_backend":  res.StagingBackend,
		"touched_paths":    strings.Join(res.TouchedPaths, ","),
	}
	if res.SubRepoName != "" {
		meta["sub_repo"] = res.SubRepoName
	}
	entry, err := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "cow_task_landed",
		Author:   RoleCoordinator,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     summary,
		Meta:     meta,
	})
	if err != nil {
		return 0
	}
	ls.aggregate.Touch(time.Now().UTC())
	ls.dirtySet.MarkMeta()
	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}
	return entry.Seq
}

func (m *Manager) recordCoWLandingFailure(ls *liveSwarm, taskName, workerName string, gen uint64, landErr error) {
	if ls == nil || landErr == nil {
		return
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	m.recordCoWLandingFailureLocked(ls, taskName, workerName, gen, landErr, false)
}

func (m *Manager) recordCoWLandingFailureLocked(ls *liveSwarm, taskName, workerName string, gen uint64, landErr error, deferPersist bool) {
	if ls == nil || landErr == nil || !ls.aggregate.Hydrated() {
		return
	}
	var hc *workspacecow.HunkConflictError
	var vf *workspacecow.VerifyFailedError
	mentions := []string{RoleCoordinator}
	if workerName != "" && workerName != RoleCoordinator {
		mentions = append(mentions, workerName)
	}
	switch {
	case errors.As(landErr, &hc):
		paths := make([]string, 0, len(hc.Conflicts))
		for _, c := range hc.Conflicts {
			paths = append(paths, c.Path)
		}
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindCommitment,
			Action:   "cow_landing_conflict",
			Author:   RoleCoordinator,
			TaskName: taskName,
			Channel:  DefaultChannelHazards,
			Intent:   BoardIntentRequestReply,
			Mentions: mentions,
			Text:     fmt.Sprintf("CoW landing hunk conflict on task %q (gen %d, base=%s, paths=%s): %s", taskName, gen, shortStr(hc.BaseHEAD, 12), strings.Join(paths, ","), hc.SuggestedAction),
			Meta: map[string]string{
				"base_head":        hc.BaseHEAD,
				"worker_base":      hc.WorkerBaseCommit,
				"conflict_paths":   strings.Join(paths, ","),
				"suggested_action": hc.SuggestedAction,
				"rebase_hint":      hc.RebaseHint,
			},
		})
	case errors.As(landErr, &vf):
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindCommitment,
			Action:   "cow_landing_verify_failed",
			Author:   RoleCoordinator,
			TaskName: taskName,
			Channel:  DefaultChannelHazards,
			Intent:   BoardIntentRequestReply,
			Mentions: mentions,
			Text:     fmt.Sprintf("CoW landing incremental verification failed on task %q (gen %d): %v", taskName, gen, vf.Err),
			Meta: map[string]string{
				"verify_error": fmt.Sprintf("%v", vf.Err),
			},
		})
	default:
		return
	}
	ls.aggregate.Touch(time.Now().UTC())
	ls.dirtySet.MarkMeta()
	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}
}

func (m *Manager) primarySwarmRepoDir(swarmID string) string {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return ""
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		return ""
	}
	return firstLocalPathFromURIs(ls.aggregate.WorkspaceURIs())
}

func firstLocalPathFromURIs(uris []string) string {
	for _, raw := range uris {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if strings.HasPrefix(raw, "file://") {
			if u, err := url.Parse(raw); err == nil && u.Path != "" {
				return filepath.Clean(u.Path)
			}
			continue
		}
		if filepath.IsAbs(raw) {
			return filepath.Clean(raw)
		}
	}
	return ""
}
