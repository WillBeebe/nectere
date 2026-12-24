// Package workspacecow provides fast local Copy-on-Write (CoW) worker workspaces
// backed by fuse-overlayfs on Linux (with automatic git worktree fallback on
// darwin or non-FUSE hosts), shared host BuildBroker GOCACHE + -trimpath reuse,
// and a Continuous Atomic Landing Queue with 3-way hunk merging.
package workspacecow

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

const (
	// BackendAuto selects fuse-overlayfs on Linux when supported and falls back
	// to isolated git worktrees on darwin or non-FUSE Linux environments.
	BackendAuto = worktree.BackendAuto
	// BackendOverlay requires fuse-overlayfs (failing closed if unavailable).
	BackendOverlay = worktree.BackendOverlay
	// BackendWorktree forces isolated git worktrees.
	BackendWorktree = worktree.BackendWorktree

	// EnvBrokerTrimpath disables automatic -trimpath injection when set to "0".
	EnvBrokerTrimpath = "NECTERE_BROKER_TRIMPATH"

	defaultGitOpTimeout = 30 * time.Second
)

var (
	// ErrInvalidRequest indicates a missing or invalid CoW workspace/landing input.
	ErrInvalidRequest = errors.New("workspacecow: invalid request")
	// ErrNotFound indicates a workspace ID is not tracked by this Manager.
	ErrNotFound = errors.New("workspacecow: workspace not found")
)

// Config configures a CoW workspace Manager.
type Config struct {
	// RootDir holds immutable overlay lowerdir bases, per-worker slots, and fallback worktrees.
	RootDir string
	// Backend selects default provisioning mode: auto (default) | overlay | worktree.
	Backend string
	// GoCacheDir overrides the shared BuildBroker GOCACHE directory injected into BuildEnv.
	// When empty, ResolveSharedGoCacheDir resolves the host's BuildBroker-compatible cache.
	GoCacheDir string
	// DisableTrimpath suppresses automatic `-trimpath` GOFLAGS injection when true.
	DisableTrimpath bool
	// UntrustedGit restricts git operations with worktree.UntrustedGitFlags (disabling symlinks/LFS).
	UntrustedGit bool
}

// ProvisionRequest describes one isolated worker CoW workspace to provision.
type ProvisionRequest struct {
	RepoDir      string
	SwarmID      string
	WorkerName   string
	TaskName     string
	BaseCommit   string   // optional; defaults to RepoDir HEAD
	Branch       string   // optional branch name; empty => detached HEAD
	Backend      string   // optional override: auto | overlay | worktree
	OwnedPaths   []string // optional; resolves sub-repo root when RepoDir is a multi-repo container
	ContainerDir string   // optional; multi-repo parent dir when RepoDir was already resolved to <container>/<subrepo>
	SubRepoName  string   // optional; child git repo directory name under ContainerDir
	SiblingRepos []string // optional; sibling directory names under ContainerDir to expose read-only alongside ws.Path
}

// Workspace represents a live provisioned local CoW worker workspace.
type Workspace struct {
	ID              string            `json:"id"`
	SwarmID         string            `json:"swarm_id,omitempty"`
	WorkerName      string            `json:"worker_name,omitempty"`
	TaskName        string            `json:"task_name,omitempty"`
	Backend         string            `json:"backend"` // "overlay" | "worktree"
	RepoRoot        string            `json:"repo_root"`
	ContainerDir    string            `json:"container_dir,omitempty"`
	SubRepoName     string            `json:"sub_repo_name,omitempty"`
	SiblingReadDirs map[string]string `json:"sibling_read_dirs,omitempty"`
	CommonGitDir    string            `json:"common_git_dir"`
	RepoFingerprint string            `json:"repo_fingerprint"`
	BaseCommit      string            `json:"base_commit"`
	Branch          string            `json:"branch,omitempty"`
	Path            string            `json:"path"` // working directory visible to the worker (MergedDir on overlay)
	SlotDir         string            `json:"slot_dir"`
	LowerDir        string            `json:"lower_dir,omitempty"`
	UpperDir        string            `json:"upper_dir,omitempty"`
	WorkDir         string            `json:"work_dir,omitempty"`
	MergedDir       string            `json:"merged_dir,omitempty"`
	GoCacheDir      string            `json:"gocache_dir,omitempty"`
	BuildEnv        []string          `json:"-"`
	CreatedAt       time.Time         `json:"created_at"`
	ProvisionMs     int64             `json:"provision_ms"`

	siblingLinks []string
	releaseBase  func()
	teardownMu   sync.Mutex
	tornDown     bool
}

// WorktreeInfo returns a worktree.Info projection suitable for Workspace Bus registration.
func (w *Workspace) WorktreeInfo() *worktree.Info {
	if w == nil {
		return nil
	}
	return &worktree.Info{
		RepoRoot:     w.RepoRoot,
		CommonGitDir: w.CommonGitDir,
		Path:         w.Path,
		URI:          (&url.URL{Scheme: "file", Path: w.Path}).String(),
		Branch:       w.Branch,
		BaseCommit:   w.BaseCommit,
	}
}

// ExtractedDiff captures the minimal unified diff and file-path inventory from a
// worker CoW workspace or commit pair relative to BaseCommit.
type ExtractedDiff struct {
	BaseCommit    string   `json:"base_commit"`
	TipCommit     string   `json:"tip_commit,omitempty"`
	Patch         []byte   `json:"-"`
	TouchedPaths  []string `json:"touched_paths,omitempty"`
	AddedPaths    []string `json:"added_paths,omitempty"`
	ModifiedPaths []string `json:"modified_paths,omitempty"`
	DeletedPaths  []string `json:"deleted_paths,omitempty"`
}

// Empty reports whether the extracted diff carries zero file changes.
func (d *ExtractedDiff) Empty() bool {
	return d == nil || (len(bytes.TrimSpace(d.Patch)) == 0 && len(d.TouchedPaths) == 0)
}

// Manager provisions, tracks, extracts diffs from, and tears down local CoW worker workspaces.
type Manager struct {
	rootDir       string
	backend       string
	goCacheDir    string
	trimpath      bool
	allowSymlinks bool
	gitFlags      []string
	baseCache     *worktree.OverlayBaseCache

	mu         sync.Mutex
	repoLocks  map[string]*sync.Mutex
	workspaces map[string]*Workspace
}

// NewManager initializes a local CoW workspace Manager rooted at cfg.RootDir.
func NewManager(cfg Config) (*Manager, error) {
	root := strings.TrimSpace(cfg.RootDir)
	if root == "" {
		return nil, fmt.Errorf("%w: RootDir is required", ErrInvalidRequest)
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("workspacecow: resolve RootDir: %w", err)
	}
	absRoot = filepath.Clean(absRoot)
	if err := os.MkdirAll(absRoot, 0o700); err != nil {
		return nil, fmt.Errorf("workspacecow: create RootDir: %w", err)
	}

	backend := worktree.NormalizeBackendMode(cfg.Backend)
	if strings.TrimSpace(cfg.Backend) == "" {
		backend = worktree.ResolveBackendMode()
	}
	goCacheDir := strings.TrimSpace(cfg.GoCacheDir)
	if goCacheDir == "" {
		goCacheDir = ResolveSharedGoCacheDir()
	} else if absGC, gcErr := filepath.Abs(goCacheDir); gcErr == nil {
		goCacheDir = filepath.Clean(absGC)
	}

	flags := worktree.LocalSafeGitFlags
	allowSymlinks := true
	if cfg.UntrustedGit {
		flags = worktree.UntrustedGitFlags
		allowSymlinks = false
	}

	return &Manager{
		rootDir:       absRoot,
		backend:       backend,
		goCacheDir:    goCacheDir,
		trimpath:      !cfg.DisableTrimpath,
		allowSymlinks: allowSymlinks,
		gitFlags:      slices.Clone(flags),
		baseCache:     worktree.NewOverlayBaseCache(filepath.Join(absRoot, "bases")),
		repoLocks:     make(map[string]*sync.Mutex),
		workspaces:    make(map[string]*Workspace),
	}, nil
}

// RootDir returns the Manager's storage root directory.
func (m *Manager) RootDir() string {
	if m == nil {
		return ""
	}
	return m.rootDir
}

// GoCacheDir returns the shared host BuildBroker GOCACHE path reused by provisioned workspaces.
func (m *Manager) GoCacheDir() string {
	if m == nil {
		return ""
	}
	return m.goCacheDir
}

// BaseCacheStats returns overlay lowerdir base cache metrics.
func (m *Manager) BaseCacheStats() worktree.OverlayBaseCacheStats {
	if m == nil || m.baseCache == nil {
		return worktree.OverlayBaseCacheStats{}
	}
	return m.baseCache.Stats()
}

func (m *Manager) repoMutex(commonDir string) *sync.Mutex {
	key := filepath.Clean(strings.TrimSpace(commonDir))
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.repoLocks == nil {
		m.repoLocks = make(map[string]*sync.Mutex)
	}
	lk, ok := m.repoLocks[key]
	if !ok {
		lk = &sync.Mutex{}
		m.repoLocks[key] = lk
	}
	return lk
}

func (m *Manager) lockCommonDir(commonDir string) func(context.Context) (func(), error) {
	return func(ctx context.Context) (func(), error) {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		lk := m.repoMutex(commonDir)
		lk.Lock()
		return lk.Unlock, nil
	}
}

// ResolveRepoDir resolves repoDir directly when it is a Git repository, or
// resolves the single child Git sub-repo (<repoDir>/<subrepo>) when repoDir is
// a multi-repo container directory and all ownedPaths share one child prefix.
func ResolveRepoDir(repoDir string, ownedPaths []string) (resolvedRepoDir, containerDir, subRepoName string, strippedPaths []string, isMultiRepo bool, err error) {
	raw := strings.TrimSpace(repoDir)
	if raw == "" {
		return "", "", "", nil, false, fmt.Errorf("%w: RepoDir is required", ErrInvalidRequest)
	}
	if strings.HasPrefix(raw, "file://") {
		if u, uErr := url.Parse(raw); uErr == nil && strings.TrimSpace(u.Path) != "" {
			raw = u.Path
		}
	}
	cleanDir := filepath.Clean(raw)
	if absDir, aErr := filepath.Abs(cleanDir); aErr == nil {
		cleanDir = filepath.Clean(absDir)
	}
	if worktree.IsGitRepoDir(cleanDir) {
		return cleanDir, "", "", slices.Clone(ownedPaths), false, nil
	}
	children, cErr := worktree.DiscoverChildGitRepos(cleanDir)
	if cErr == nil && len(children) > 0 {
		resolved, stripped, childName, _, rErr := worktree.ResolveChildRepoForScopedPaths(cleanDir, ownedPaths)
		if rErr != nil {
			return "", cleanDir, "", nil, true, rErr
		}
		if absResolved, aErr := filepath.Abs(resolved); aErr == nil {
			resolved = filepath.Clean(absResolved)
		}
		return filepath.Clean(resolved), cleanDir, childName, stripped, true, nil
	}
	return cleanDir, "", "", slices.Clone(ownedPaths), false, nil
}

// Provision creates an isolated local CoW workspace for a worker. On Linux when
// fuse-overlayfs is supported (and backend is auto or overlay), it mounts an
// upperdir over the cached clean lowerdir (~5ms on warm base). On darwin or
// non-FUSE hosts (or backend=worktree), it falls back cleanly to git worktree.
// When req.RepoDir is a multi-repo container directory and req.OwnedPaths all
// resolve under one child Git repository, Provision targets <container>/<subrepo>
// and links sibling directories read-only alongside the slot checkout so
// relative ../<sibling> references continue to work.
func (m *Manager) Provision(ctx context.Context, req ProvisionRequest) (*Workspace, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: manager is nil", ErrInvalidRequest)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	resolvedRepoDir, containerDir, subRepoName, _, _, err := ResolveRepoDir(req.RepoDir, req.OwnedPaths)
	if err != nil {
		return nil, err
	}
	if containerDir == "" && strings.TrimSpace(req.ContainerDir) != "" {
		candContainer := filepath.Clean(strings.TrimSpace(req.ContainerDir))
		if absC, aErr := filepath.Abs(candContainer); aErr == nil {
			candContainer = filepath.Clean(absC)
		}
		if rel, rErr := filepath.Rel(candContainer, resolvedRepoDir); rErr == nil && rel != "." && rel != ".." && !strings.Contains(rel, string(filepath.Separator)) {
			containerDir = candContainer
			if subRepoName == "" {
				subRepoName = strings.TrimSpace(req.SubRepoName)
			}
			if subRepoName == "" {
				subRepoName = rel
			}
		}
	}
	start := time.Now()
	repoRoot, commonDir, headSHA, repoFP, err := m.inspectRepo(ctx, resolvedRepoDir)
	if err != nil {
		return nil, err
	}
	baseCommit := strings.TrimSpace(req.BaseCommit)
	if baseCommit == "" {
		baseCommit = headSHA
	} else {
		resolved, rErr := m.resolveCommit(ctx, repoRoot, baseCommit)
		if rErr != nil {
			return nil, fmt.Errorf("workspacecow: resolve base commit %q: %w", baseCommit, rErr)
		}
		baseCommit = resolved
	}

	mode := m.backend
	if strings.TrimSpace(req.Backend) != "" {
		mode = worktree.NormalizeBackendMode(req.Backend)
	}
	wsID := buildWorkspaceID(req.SwarmID, req.WorkerName, req.TaskName)
	slotDir := filepath.Join(m.rootDir, "slots", wsID)

	useOverlay := false
	switch mode {
	case BackendOverlay:
		useOverlay = true
	case BackendWorktree:
		useOverlay = false
	default:
		if runtime.GOOS == "linux" && worktree.ProbeOverlaySupport(ctx).Supported {
			useOverlay = true
		}
	}

	var ws *Workspace
	if useOverlay {
		ovRes, ovErr := worktree.ProvisionOverlayGitWorktree(ctx, worktree.ProvisionOverlayWorktreeRequest{
			BaseRepoDir:      repoRoot,
			RepoFP:           repoFP,
			CommitSHA:        baseCommit,
			SlotDir:          slotDir,
			Branch:           strings.TrimSpace(req.Branch),
			GitFlags:         m.gitFlags,
			AllowSymlinks:    m.allowSymlinks,
			LockCommonGitDir: m.lockCommonDir(commonDir),
			BaseCache:        m.baseCache,
		})
		if ovErr == nil {
			// Refresh index stat entries populated by `git read-tree HEAD` so subsequent
			// `git apply --index` and `git status` calls in the overlay never hit stale stat cache.
			_, _ = m.runGit(ctx, ovRes.MergedDir, nil, nil, "update-index", "-q", "--refresh")
			ws = &Workspace{
				ID:              wsID,
				SwarmID:         strings.TrimSpace(req.SwarmID),
				WorkerName:      strings.TrimSpace(req.WorkerName),
				TaskName:        strings.TrimSpace(req.TaskName),
				Backend:         BackendOverlay,
				RepoRoot:        repoRoot,
				CommonGitDir:    commonDir,
				RepoFingerprint: repoFP,
				BaseCommit:      baseCommit,
				Branch:          strings.TrimSpace(req.Branch),
				Path:            ovRes.MergedDir,
				SlotDir:         ovRes.SlotDir,
				LowerDir:        ovRes.LowerDir,
				UpperDir:        ovRes.UpperDir,
				WorkDir:         ovRes.WorkDir,
				MergedDir:       ovRes.MergedDir,
				GoCacheDir:      m.goCacheDir,
				BuildEnv:        SharedBuildEnv(os.Environ(), m.goCacheDir, m.trimpath),
				CreatedAt:       time.Now().UTC(),
				ProvisionMs:     time.Since(start).Milliseconds(),
				releaseBase:     ovRes.ReleaseBase,
			}
		} else if mode == BackendOverlay {
			return nil, fmt.Errorf("workspacecow: overlay provision failed (backend=overlay): %w", ovErr)
		}
	}

	if ws == nil {
		wtPath, wtErr := m.provisionWorktreeFallback(ctx, repoRoot, commonDir, slotDir, baseCommit, strings.TrimSpace(req.Branch))
		if wtErr != nil {
			return nil, wtErr
		}
		ws = &Workspace{
			ID:              wsID,
			SwarmID:         strings.TrimSpace(req.SwarmID),
			WorkerName:      strings.TrimSpace(req.WorkerName),
			TaskName:        strings.TrimSpace(req.TaskName),
			Backend:         BackendWorktree,
			RepoRoot:        repoRoot,
			CommonGitDir:    commonDir,
			RepoFingerprint: repoFP,
			BaseCommit:      baseCommit,
			Branch:          strings.TrimSpace(req.Branch),
			Path:            wtPath,
			SlotDir:         slotDir,
			GoCacheDir:      m.goCacheDir,
			BuildEnv:        SharedBuildEnv(os.Environ(), m.goCacheDir, m.trimpath),
			CreatedAt:       time.Now().UTC(),
			ProvisionMs:     time.Since(start).Milliseconds(),
		}
	}

	if containerDir != "" {
		ws.ContainerDir = containerDir
		ws.SubRepoName = subRepoName
		ws.SiblingReadDirs, ws.siblingLinks = m.exposeContainerSiblings(containerDir, subRepoName, ws.SlotDir, req.SiblingRepos)
	}

	m.mu.Lock()
	m.workspaces[ws.ID] = ws
	m.mu.Unlock()
	return ws, nil
}

func isReservedSlotEntryName(name string) bool {
	switch name {
	case "", ".", "..", "merged", "upper", "work", "wt", ".git", worktree.OverlaySidecarFilename:
		return true
	}
	return strings.HasPrefix(name, ".") || strings.ContainsAny(name, "/\\\x00")
}

// exposeContainerSiblings records read-only sibling directory paths under
// containerDir and (when symlinks are allowed) creates safe sibling symlinks
// directly under slotDir so relative ../<sibling> references from ws.Path
// (<slotDir>/merged or <slotDir>/wt) remain readable without entering the git
// working tree or affecting ExtractDiff.
func (m *Manager) exposeContainerSiblings(containerDir, subRepoName, slotDir string, requested []string) (map[string]string, []string) {
	if containerDir == "" || slotDir == "" {
		return nil, nil
	}
	candidates := make(map[string]struct{})
	if childRepos, err := worktree.DiscoverChildGitRepos(containerDir); err == nil {
		for _, ch := range childRepos {
			if ch != subRepoName && !isReservedSlotEntryName(ch) {
				candidates[ch] = struct{}{}
			}
		}
	}
	for _, raw := range requested {
		name := strings.TrimSpace(raw)
		if name != subRepoName && !isReservedSlotEntryName(name) {
			candidates[name] = struct{}{}
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	names := make([]string, 0, len(candidates))
	for name := range candidates {
		names = append(names, name)
	}
	slices.Sort(names)

	readDirs := make(map[string]string, len(names))
	var links []string
	for _, name := range names {
		target := filepath.Join(containerDir, name)
		rel, rErr := filepath.Rel(containerDir, target)
		if rErr != nil || rel != name {
			continue
		}
		fi, err := os.Lstat(target)
		if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		readDirs[name] = target
		if !m.allowSymlinks {
			continue
		}
		linkPath := filepath.Join(slotDir, name)
		if _, lErr := os.Lstat(linkPath); lErr == nil {
			continue
		}
		if err := os.Symlink(target, linkPath); err == nil {
			links = append(links, linkPath)
		}
	}
	if len(readDirs) == 0 {
		return nil, nil
	}
	return readDirs, links
}

func (m *Manager) provisionWorktreeFallback(ctx context.Context, repoRoot, commonDir, slotDir, baseCommit, branch string) (string, error) {
	wtDir := filepath.Join(slotDir, "wt")
	if err := os.MkdirAll(slotDir, 0o700); err != nil {
		return "", fmt.Errorf("workspacecow: mkdir fallback slot %s: %w", slotDir, err)
	}
	lk := m.repoMutex(commonDir)
	lk.Lock()
	args := []string{"-c", "worktree.useRelativePaths=false", "worktree", "add"}
	if branch != "" {
		args = append(args, "-b", branch)
	} else {
		args = append(args, "--detach")
	}
	args = append(args, "--", wtDir, baseCommit)
	_, err := m.runGit(ctx, repoRoot, nil, nil, args...)
	lk.Unlock()
	if err != nil {
		_ = os.RemoveAll(slotDir)
		return "", fmt.Errorf("workspacecow: git worktree fallback add: %w", err)
	}
	return wtDir, nil
}

// Lookup returns a tracked live Workspace by ID.
func (m *Manager) Lookup(id string) (*Workspace, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ws, ok := m.workspaces[id]
	return ws, ok
}

// LookupByWorker returns the tracked live Workspace for (swarmID, workerName), if any.
func (m *Manager) LookupByWorker(swarmID, workerName string) (*Workspace, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ws := range m.workspaces {
		if ws.SwarmID == swarmID && ws.WorkerName == workerName {
			return ws, true
		}
	}
	return nil, false
}

// List returns active workspaces tracked by this Manager (optionally filtered by swarmID).
func (m *Manager) List(swarmID string) []*Workspace {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*Workspace, 0, len(m.workspaces))
	for _, ws := range m.workspaces {
		if swarmID != "" && ws.SwarmID != swarmID {
			continue
		}
		out = append(out, ws)
	}
	slices.SortFunc(out, func(a, b *Workspace) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// Teardown unmounts and removes a tracked workspace by ID cleanly without leaks.
func (m *Manager) Teardown(ctx context.Context, id string) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	ws, ok := m.workspaces[id]
	if ok {
		delete(m.workspaces, id)
	}
	m.mu.Unlock()
	if !ok {
		return ErrNotFound
	}
	return m.teardownWorkspaceInternal(ctx, ws)
}

// TeardownWorkspace idempotently unmounts and cleans up ws.
func (m *Manager) TeardownWorkspace(ctx context.Context, ws *Workspace) error {
	if m == nil || ws == nil {
		return nil
	}
	m.mu.Lock()
	if cur, ok := m.workspaces[ws.ID]; ok && cur == ws {
		delete(m.workspaces, ws.ID)
	}
	m.mu.Unlock()
	return m.teardownWorkspaceInternal(ctx, ws)
}

func (m *Manager) teardownWorkspaceInternal(ctx context.Context, ws *Workspace) error {
	if ws == nil {
		return nil
	}
	ws.teardownMu.Lock()
	if ws.tornDown {
		ws.teardownMu.Unlock()
		return nil
	}
	ws.tornDown = true
	ws.teardownMu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	for _, linkPath := range ws.siblingLinks {
		if fi, err := os.Lstat(linkPath); err == nil && fi.Mode()&os.ModeSymlink != 0 {
			_ = os.Remove(linkPath)
		}
	}
	if ws.Backend == BackendOverlay {
		return worktree.TeardownOverlayGitWorktree(ctx, worktree.TeardownOverlayWorktreeRequest{
			BaseRepoDir:      ws.RepoRoot,
			SlotDir:          ws.SlotDir,
			MergedDir:        ws.MergedDir,
			Branch:           ws.Branch,
			GitFlags:         m.gitFlags,
			LockCommonGitDir: m.lockCommonDir(ws.CommonGitDir),
			ReleaseBase:      ws.releaseBase,
		})
	}

	var firstErr error
	lk := m.repoMutex(ws.CommonGitDir)
	lk.Lock()
	if ws.Path != "" {
		if _, err := m.runGit(ctx, ws.RepoRoot, nil, nil, "worktree", "remove", "--force", "--", ws.Path); err != nil {
			// Fallback to direct remove + prune if git worktree remove errored (e.g., already partially removed).
			if rmErr := os.RemoveAll(ws.Path); rmErr != nil && firstErr == nil {
				firstErr = rmErr
			}
		}
	}
	if ws.SlotDir != "" {
		if err := os.RemoveAll(ws.SlotDir); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	_, _ = m.runGit(ctx, ws.RepoRoot, nil, nil, "worktree", "prune")
	if ws.Branch != "" {
		_, _ = m.runGit(ctx, ws.RepoRoot, nil, nil, "branch", "-D", "--", ws.Branch)
	}
	lk.Unlock()
	return firstErr
}

// TeardownSwarm tears down all workspaces belonging to swarmID.
func (m *Manager) TeardownSwarm(ctx context.Context, swarmID string) error {
	var firstErr error
	for _, ws := range m.List(swarmID) {
		if err := m.TeardownWorkspace(ctx, ws); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SweepOrphans unmounts and removes any leaked fuse-overlayfs mounts under RootDir
// that are not actively tracked by this Manager.
func (m *Manager) SweepOrphans(ctx context.Context) (*worktree.OverlaySweepResult, error) {
	if m == nil {
		return &worktree.OverlaySweepResult{}, nil
	}
	keep := make(map[string]bool)
	m.mu.Lock()
	for _, ws := range m.workspaces {
		if ws.MergedDir != "" {
			keep[filepath.Clean(ws.MergedDir)] = true
		}
	}
	m.mu.Unlock()
	return worktree.SweepOrphanOverlays(ctx, []string{m.rootDir}, keep)
}

// Close tears down all active workspaces and drains cached overlay bases.
func (m *Manager) Close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	var firstErr error
	for _, ws := range m.List("") {
		if err := m.TeardownWorkspace(ctx, ws); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if m.baseCache != nil {
		m.baseCache.DrainUnused()
	}
	return firstErr
}

// ExtractDiff extracts the minimal unified diff (including untracked files,
// deletions/whiteouts, modifications, and committed edits) from ws relative to
// ws.BaseCommit without mutating the worker's index or HEAD.
func (m *Manager) ExtractDiff(ctx context.Context, ws *Workspace) (*ExtractedDiff, error) {
	if m == nil || ws == nil || strings.TrimSpace(ws.Path) == "" || strings.TrimSpace(ws.BaseCommit) == "" {
		return nil, fmt.Errorf("%w: workspace with Path and BaseCommit is required", ErrInvalidRequest)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tmpDir, err := os.MkdirTemp("", "nectere-cow-idx-*")
	if err != nil {
		return nil, fmt.Errorf("workspacecow: create temp index dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	idxEnv := []string{"GIT_INDEX_FILE=" + filepath.Join(tmpDir, "index")}

	if _, err := m.runGit(ctx, ws.Path, idxEnv, nil, "read-tree", ws.BaseCommit); err != nil {
		return nil, fmt.Errorf("workspacecow: read-tree base %s: %w", ws.BaseCommit, err)
	}
	if _, err := m.runGit(ctx, ws.Path, idxEnv, nil, "add", "-A"); err != nil {
		return nil, fmt.Errorf("workspacecow: stage workspace edits: %w", err)
	}
	patch, err := m.runGit(ctx, ws.Path, idxEnv, nil, "diff", "--cached", "--binary", "--full-index", "--no-renames", ws.BaseCommit)
	if err != nil {
		return nil, fmt.Errorf("workspacecow: extract diff: %w", err)
	}
	nameStatusRaw, err := m.runGit(ctx, ws.Path, idxEnv, nil, "diff", "--cached", "--name-status", "--no-renames", "-z", ws.BaseCommit)
	if err != nil {
		return nil, fmt.Errorf("workspacecow: extract name-status: %w", err)
	}
	tip, _ := m.resolveCommit(ctx, ws.Path, "HEAD")
	diff := &ExtractedDiff{
		BaseCommit: ws.BaseCommit,
		TipCommit:  tip,
		Patch:      patch,
	}
	parseNameStatusZ(nameStatusRaw, diff)
	return diff, nil
}

// ExtractCommitDiff extracts the minimal unified diff between baseCommit and
// tipCommit in repoDir (used for committed branches and Comlink fetched git refs).
// When baseCommit is empty, merge-base(HEAD, tipCommit) is used.
func (m *Manager) ExtractCommitDiff(ctx context.Context, repoDir, baseCommit, tipCommit string) (*ExtractedDiff, error) {
	if m == nil || strings.TrimSpace(repoDir) == "" || strings.TrimSpace(tipCommit) == "" {
		return nil, fmt.Errorf("%w: repoDir and tipCommit are required", ErrInvalidRequest)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tipSHA, err := m.resolveCommit(ctx, repoDir, tipCommit)
	if err != nil {
		return nil, fmt.Errorf("workspacecow: resolve tip commit %q: %w", tipCommit, err)
	}
	baseSHA := strings.TrimSpace(baseCommit)
	if baseSHA == "" {
		headSHA, hErr := m.resolveCommit(ctx, repoDir, "HEAD")
		if hErr != nil {
			return nil, fmt.Errorf("workspacecow: resolve HEAD: %w", hErr)
		}
		mbRaw, mbErr := m.runGit(ctx, repoDir, nil, nil, "merge-base", "--", headSHA, tipSHA)
		if mbErr != nil {
			return nil, fmt.Errorf("workspacecow: compute merge-base(%s, %s): %w", headSHA, tipSHA, mbErr)
		}
		baseSHA = strings.TrimSpace(string(mbRaw))
	} else {
		resolved, rErr := m.resolveCommit(ctx, repoDir, baseSHA)
		if rErr != nil {
			return nil, fmt.Errorf("workspacecow: resolve base commit %q: %w", baseSHA, rErr)
		}
		baseSHA = resolved
	}
	if baseSHA == tipSHA {
		return &ExtractedDiff{BaseCommit: baseSHA, TipCommit: tipSHA}, nil
	}
	patch, err := m.runGit(ctx, repoDir, nil, nil, "diff", "--binary", "--full-index", "--no-renames", baseSHA, tipSHA)
	if err != nil {
		return nil, fmt.Errorf("workspacecow: diff %s..%s: %w", baseSHA, tipSHA, err)
	}
	nameStatusRaw, err := m.runGit(ctx, repoDir, nil, nil, "diff", "--name-status", "--no-renames", "-z", baseSHA, tipSHA)
	if err != nil {
		return nil, fmt.Errorf("workspacecow: name-status %s..%s: %w", baseSHA, tipSHA, err)
	}
	diff := &ExtractedDiff{
		BaseCommit: baseSHA,
		TipCommit:  tipSHA,
		Patch:      patch,
	}
	parseNameStatusZ(nameStatusRaw, diff)
	return diff, nil
}

func parseNameStatusZ(raw []byte, out *ExtractedDiff) {
	if len(raw) == 0 || out == nil {
		return
	}
	fields := bytes.Split(raw, []byte{0})
	seen := make(map[string]struct{})
	for i := 0; i+1 < len(fields); i += 2 {
		status := strings.TrimSpace(string(fields[i]))
		path := filepath.ToSlash(strings.TrimSpace(string(fields[i+1])))
		if status == "" || path == "" {
			continue
		}
		if _, dup := seen[path]; dup {
			continue
		}
		seen[path] = struct{}{}
		out.TouchedPaths = append(out.TouchedPaths, path)
		switch status[0] {
		case 'A':
			out.AddedPaths = append(out.AddedPaths, path)
		case 'D':
			out.DeletedPaths = append(out.DeletedPaths, path)
		default:
			out.ModifiedPaths = append(out.ModifiedPaths, path)
		}
	}
	slices.Sort(out.TouchedPaths)
	slices.Sort(out.AddedPaths)
	slices.Sort(out.ModifiedPaths)
	slices.Sort(out.DeletedPaths)
}

func (m *Manager) inspectRepo(ctx context.Context, dir string) (repoRoot, commonDir, headSHA, repoFP string, err error) {
	raw, err := m.runGit(ctx, dir, nil, nil, "rev-parse", "--show-toplevel", "--git-common-dir", "HEAD")
	if err != nil {
		return "", "", "", "", fmt.Errorf("workspacecow: inspect git repo %q: %w", dir, err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) < 3 {
		return "", "", "", "", fmt.Errorf("workspacecow: unexpected rev-parse output for %q", dir)
	}
	repoRoot = filepath.Clean(strings.TrimSpace(lines[0]))
	commonDir = strings.TrimSpace(lines[1])
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(repoRoot, commonDir)
	}
	commonDir = filepath.Clean(commonDir)
	headSHA = strings.TrimSpace(lines[2])

	fpRaw, fpErr := m.runGit(ctx, repoRoot, nil, nil, "rev-list", "--max-parents=0", "HEAD")
	if fpErr == nil {
		if roots := strings.Fields(strings.TrimSpace(string(fpRaw))); len(roots) > 0 {
			repoFP = roots[0]
		}
	}
	if repoFP == "" {
		sum := sha256.Sum256([]byte(commonDir))
		repoFP = hex.EncodeToString(sum[:12])
	}
	return repoRoot, commonDir, headSHA, repoFP, nil
}

func (m *Manager) resolveCommit(ctx context.Context, dir, rev string) (string, error) {
	raw, err := m.runGit(ctx, dir, nil, nil, "rev-parse", "--verify", "--end-of-options", strings.TrimSpace(rev)+"^{commit}")
	if err != nil {
		return "", err
	}
	sha := strings.TrimSpace(string(raw))
	if sha == "" {
		return "", fmt.Errorf("empty commit resolution for %q", rev)
	}
	return sha, nil
}

func (m *Manager) runGit(ctx context.Context, dir string, extraEnv []string, stdin []byte, args ...string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultGitOpTimeout)
		defer cancel()
	}
	fullArgs := make([]string, 0, len(m.gitFlags)+len(args))
	fullArgs = append(fullArgs, m.gitFlags...)
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Dir = dir
	cmd.Env = sanitizedGitEnv(os.Environ(), extraEnv)
	if len(stdin) > 0 {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, &gitExecError{args: args, err: err, stdout: stdout.String(), stderr: stderr.String()}
	}
	return stdout.Bytes(), nil
}

type gitExecError struct {
	args   []string
	err    error
	stdout string
	stderr string
}

func (e *gitExecError) Error() string {
	msg := strings.TrimSpace(e.stderr)
	if msg == "" {
		msg = strings.TrimSpace(e.stdout)
	}
	if msg == "" {
		return fmt.Sprintf("git %s: %v", strings.Join(e.args, " "), e.err)
	}
	return fmt.Sprintf("git %s: %v (%s)", strings.Join(e.args, " "), e.err, msg)
}

func (e *gitExecError) Unwrap() error { return e.err }

func sanitizedGitEnv(base, extra []string) []string {
	out := make([]string, 0, len(base)+len(extra)+1)
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		switch k {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_TERMINAL_PROMPT":
			continue
		}
		out = append(out, kv)
	}
	out = append(out, "GIT_TERMINAL_PROMPT=0")
	out = append(out, extra...)
	return out
}

// ResolveSharedGoCacheDir resolves the host's BuildBroker-compatible shared
// GOCACHE directory strictly inside $HOME without spawning `go env`.
func ResolveSharedGoCacheDir() string {
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	absHome, err := filepath.Abs(home)
	if err != nil {
		return ""
	}
	absHome = filepath.Clean(absHome)
	inHome := func(cand string) (string, bool) {
		cand = strings.TrimSpace(cand)
		if cand == "" || cand == "off" || !filepath.IsAbs(cand) {
			return "", false
		}
		clean := filepath.Clean(cand)
		rel, rErr := filepath.Rel(absHome, clean)
		if rErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "", false
		}
		return clean, true
	}
	if v, ok := inHome(os.Getenv("GOCACHE")); ok {
		return v
	}
	if xdg := strings.TrimSpace(os.Getenv("XDG_CACHE_HOME")); xdg != "" {
		if v, ok := inHome(filepath.Join(xdg, "go-build")); ok {
			return v
		}
	}
	if uc, err := os.UserCacheDir(); err == nil && strings.TrimSpace(uc) != "" {
		if v, ok := inHome(filepath.Join(uc, "go-build")); ok {
			return v
		}
	}
	if runtime.GOOS == "darwin" {
		return filepath.Join(absHome, "Library", "Caches", "go-build")
	}
	return filepath.Join(absHome, ".cache", "go-build")
}

// SharedBuildEnv returns a copy of baseEnv configured to reuse goCacheDir and
// `-trimpath` in GOFLAGS so isolated CoW/worktree paths share compiled build objects.
func SharedBuildEnv(baseEnv []string, goCacheDir string, trimpath bool) []string {
	out := make([]string, 0, len(baseEnv)+2)
	existingGoFlags := ""
	for _, kv := range baseEnv {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		switch k {
		case "GOCACHE":
			if goCacheDir != "" {
				continue
			}
		case "GOFLAGS":
			existingGoFlags = v
			if trimpath {
				continue
			}
		}
		out = append(out, kv)
	}
	if goCacheDir != "" {
		out = append(out, "GOCACHE="+goCacheDir)
	}
	if trimpath {
		out = append(out, "GOFLAGS="+injectTrimpath(existingGoFlags))
	}
	return out
}

func injectTrimpath(goflags string) string {
	if strings.TrimSpace(os.Getenv(EnvBrokerTrimpath)) == "0" {
		return goflags
	}
	for _, f := range strings.Fields(goflags) {
		if f == "-trimpath" || strings.HasPrefix(f, "-trimpath=") {
			return goflags
		}
	}
	return strings.TrimSpace(goflags + " -trimpath")
}

func buildWorkspaceID(swarmID, workerName, taskName string) string {
	parts := make([]string, 0, 4)
	for _, raw := range []string{swarmID, workerName, taskName} {
		if tok := sanitizeToken(raw); tok != "" {
			parts = append(parts, tok)
		}
	}
	if len(parts) == 0 {
		parts = append(parts, "cow")
	}
	parts = append(parts, randomHex(6))
	return strings.Join(parts, "-")
}

func sanitizeToken(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range raw {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "_-")
	if len(out) > 24 {
		out = out[:24]
	}
	return out
}

func randomHex(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}
