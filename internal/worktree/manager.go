// Package worktree manages isolated Git worktrees for parallel Nectere swarm
// coding workers, protecting unmerged edits from silent deletion on teardown.
package worktree

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/worktree/model"
)

var (
	// ErrUnmergedChanges is returned by Remove when a worktree has dirty files or
	// unmerged commits and force is false.
	ErrUnmergedChanges = errors.New("worktree has uncommitted or unmerged changes")
	// ErrHasActiveChildren is returned by Remove when a parent worktree still has
	// active child worktrees tracked in .nectere-wt-meta.json.
	ErrHasActiveChildren = errors.New("worktree has active child worktrees")
	// ErrDirtyBase is returned when creating a nested child or merging onto a dirty base worktree.
	ErrDirtyBase = errors.New("base worktree has uncommitted changes")
	// ErrMergeConflict is returned by MergeChild when cherry-picking hits a conflict
	// (after running git cherry-pick --abort to leave the parent clean).
	ErrMergeConflict = errors.New("worktree merge conflict")

	// LocalSafeGitFlags disables repository-controlled hooks, fsmonitor, ext::
	// protocol, and recursive submodules while preserving legitimate repo-tracked
	// symlinks on local checkouts.
	LocalSafeGitFlags = []string{
		"-c", "core.hooksPath=/dev/null",
		"-c", "core.fsmonitor=false",
		"-c", "protocol.ext.allow=never",
		"-c", "protocol.file.allow=user",
		"-c", "submodule.recurse=false",
	}

	// UntrustedGitFlags extends LocalSafeGitFlags with symlink and LFS filter
	// disabling for untrusted remote bundles and cross-host git sync operations.
	UntrustedGitFlags = []string{
		"-c", "core.hooksPath=/dev/null",
		"-c", "core.fsmonitor=false",
		"-c", "core.symlinks=false",
		"-c", "protocol.ext.allow=never",
		"-c", "protocol.file.allow=user",
		"-c", "submodule.recurse=false",
		"-c", "filter.lfs.smudge=",
		"-c", "filter.lfs.process=",
	}
)

const (
	metaFileName     = ".nectere-wt-meta.json"
	argMaxBatchCount = 256
	argMaxBatchBytes = 32 * 1024
)

// CreateOptions configures optional behavior when provisioning a worktree.
type CreateOptions struct {
	AutoCheckpoint     bool     `json:"auto_checkpoint,omitempty"`
	ScopedPaths        []string `json:"scoped_paths,omitempty"`
	IncludeDirtyPaths  bool     `json:"include_dirty_paths,omitempty"`
	AllowDisjointDirty bool     `json:"allow_disjoint_dirty,omitempty"`
	SparseCheckout     bool     `json:"sparse_checkout,omitempty"`
}

// MergeOptions configures optional behavior when merging a child worktree back
// into its parent checkout.
type MergeOptions struct {
	AllowDisjointDirty bool `json:"allow_disjoint_dirty,omitempty"`
}

// DirtyOverlapError is returned when uncommitted files in ParentRoot overlap
// paths targeted by a scoped worktree creation or disjoint dirty merge.
type DirtyOverlapError struct {
	ParentRoot string   `json:"parent_root,omitempty"`
	Paths      []string `json:"paths,omitempty"`
}

func (e *DirtyOverlapError) Error() string {
	if e == nil {
		return ErrDirtyBase.Error()
	}
	return fmt.Sprintf("%s: parent worktree %q has dirty files overlapping target paths: %s",
		ErrDirtyBase.Error(), e.ParentRoot, strings.Join(e.Paths, ", "))
}

func (e *DirtyOverlapError) Unwrap() error { return ErrDirtyBase }

// Info describes a provisioned per-worker Git worktree.
type Info = model.Info

// Status summarizes dirty state and commits ahead of the worktree's base commit.
type Status struct {
	Dirty        bool     `json:"dirty"`
	ChangedFiles []string `json:"changed_files,omitempty"`
	CommitsAhead int      `json:"commits_ahead"`
	DiffStat     string   `json:"diff_stat,omitempty"`
}

// Manager creates, inspects, and cleans up per-swarm Git worktrees under baseDir.
type Manager struct {
	baseDir        string
	mu             sync.Mutex
	repoLocks      map[string]*sync.Mutex
	metaMu         sync.Mutex
	reg            *sqliteRegistry
	fastReg        atomic.Pointer[sqliteRegistry]
	legacyMigrated atomic.Bool
	useLegacyFS    bool
}

// NewManager initializes a Manager storing worktrees under baseDir.
func NewManager(baseDir string) *Manager {
	return &Manager{baseDir: baseDir, repoLocks: make(map[string]*sync.Mutex)}
}

// Close releases any open SQLite registry handles held by the Manager.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.metaMu.Lock()
	reg := m.reg
	m.reg = nil
	m.fastReg.Store(nil)
	m.legacyMigrated.Store(false)
	m.metaMu.Unlock()
	if reg != nil {
		return reg.close()
	}
	return nil
}

func (m *Manager) repoMutex(commonDir string) *sync.Mutex {
	key := cleanAbsPath(commonDir)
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

func cleanAbsPath(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return ""
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return filepath.Clean(trimmed)
	}
	abs = filepath.Clean(abs)
	if _, lErr := os.Lstat(abs); lErr == nil {
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			return filepath.Clean(resolved)
		}
		return abs
	}
	// Walk up via single Lstat calls to the deepest existing ancestor, resolve symlinks once, and re-join.
	cur := abs
	var tail []string
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if _, lErr := os.Lstat(cur); lErr == nil {
			resolved := cur
			if eval, err := filepath.EvalSymlinks(cur); err == nil {
				resolved = eval
			}
			slices.Reverse(tail)
			return filepath.Clean(filepath.Join(append([]string{resolved}, tail...)...))
		}
	}
}

func (m *Manager) basePath(name string) string {
	if strings.TrimSpace(m.baseDir) == "" {
		return ""
	}
	return filepath.Join(m.baseDir, name)
}

// Create provisions a new flat Git worktree + branch for (swarmID, memberName)
// rooted at the Git repository (or parent worktree) containing repoDir.
func (m *Manager) Create(ctx context.Context, repoDir, swarmID, memberName string) (*Info, error) {
	return m.CreateWithOptions(ctx, repoDir, swarmID, memberName, CreateOptions{})
}

// CreateWithOptions provisions a flat Git worktree under <baseDir>/<swarmID>/<member>
// and persists nested parent/common-dir metadata.
func (m *Manager) CreateWithOptions(ctx context.Context, repoDir, swarmID, memberName string, opts CreateOptions) (*Info, error) {
	repoDir = cleanRepoDirInput(repoDir)
	if repoDir == "" {
		return nil, errors.New("worktree: repoDir is required")
	}
	cleanScoped, err := sanitizeScopedPaths(opts.ScopedPaths)
	if err != nil {
		return nil, fmt.Errorf("worktree: invalid scoped_paths: %w", err)
	}
	if !IsGitRepoDir(repoDir) {
		resolvedRepo, stripped, _, isMulti, rErr := ResolveChildRepoForScopedPaths(repoDir, cleanScoped)
		if isMulti {
			if rErr != nil {
				return nil, rErr
			}
			repoDir = resolvedRepo
			cleanScoped = stripped
		}
	}
	root, commonDir, baseCommit, err := parseRevParseInfo(ctx, repoDir)
	if err != nil {
		return nil, fmt.Errorf("worktree: %q is not a git repository or has no HEAD: %w", repoDir, err)
	}

	safeSwarm, safeMember := sanitizeSegment(swarmID), sanitizeSegment(memberName)
	swarmTag := swarmBranchTag(safeSwarm)

	_, trackedParent := m.getMeta(root)
	isNested := trackedParent || isLinkedWorktree(root, commonDir)
	var parentWorktree, parentBranch, snapshotParent string
	if isNested {
		parentWorktree, parentBranch = root, readWorktreeBranch(ctx, root)
	}

	rmu := m.repoMutex(commonDir)
	needNestedMutatingLock := isNested && len(cleanScoped) == 0
	if needNestedMutatingLock {
		rmu.Lock()
	}

	if len(cleanScoped) > 0 {
		if opts.IncludeDirtyPaths || (isNested && opts.AutoCheckpoint) {
			snapSHA, _, err := BuildScopedSnapshotCommit(ctx, root, baseCommit, cleanScoped, "wip(nectere): scoped snapshot", LocalSafeGitFlags)
			if err != nil {
				return nil, fmt.Errorf("worktree: build scoped snapshot: %w", err)
			}
			if snapSHA != baseCommit {
				snapshotParent, baseCommit = baseCommit, snapSHA
			}
		} else if isNested {
			dirty, hasUnmerged, err := DirtyPaths(ctx, root)
			if err != nil {
				return nil, fmt.Errorf("worktree: check parent clean base: %w", err)
			}
			if hasUnmerged {
				return nil, fmt.Errorf("%w: parent worktree %q has unmerged entries or in-progress git operation", ErrDirtyBase, root)
			}
			if len(dirty) > 0 {
				if !opts.AllowDisjointDirty {
					return nil, fmt.Errorf("%w: parent worktree %q is dirty (commit or enable autoCheckpoint)", ErrDirtyBase, root)
				}
				if overlap := intersectPathSets(dirty, cleanScoped); len(overlap) > 0 {
					return nil, &DirtyOverlapError{ParentRoot: root, Paths: overlap}
				}
			}
		}
	} else if isNested {
		var cpErr error
		if baseCommit, cpErr = ensureNestedParentBaseLocked(ctx, root, baseCommit, opts.AutoCheckpoint); cpErr != nil {
			rmu.Unlock()
			return nil, cpErr
		}
	}

	// Always place worktrees flat under <baseDir>/<swarmID>/<member> (never nested inside parentWT).
	parent := filepath.Join(m.baseDir, safeSwarm)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		if needNestedMutatingLock {
			rmu.Unlock()
		}
		return nil, fmt.Errorf("worktree: mkdir %q: %w", parent, err)
	}

	// Narrow repoMutex strictly around .git/worktrees metadata registration & branch reservation.
	if !needNestedMutatingLock {
		rmu.Lock()
	}
	if snapshotParent == "" && len(cleanScoped) == 0 && !isNested {
		if headNow, headErr := gitOutWithFlags(ctx, root, LocalSafeGitFlags, "rev-parse", "HEAD"); headErr == nil && headNow != "" {
			baseCommit = headNow
		}
	}

	wtPath := filepath.Join(parent, safeMember)
	branch := fmt.Sprintf("nectere/%s/%s", swarmTag, safeMember)
	for suffix := 2; branchExists(ctx, root, branch) || pathExists(wtPath); suffix++ {
		branch = fmt.Sprintf("nectere/%s/%s-%d", swarmTag, safeMember, suffix)
		wtPath = filepath.Join(parent, fmt.Sprintf("%s-%d", safeMember, suffix))
	}
	if _, err := gitOutWithFlags(ctx, root, LocalSafeGitFlags, "worktree", "add", "--no-checkout", "-b", branch, "--", wtPath, baseCommit); err != nil {
		rmu.Unlock()
		return nil, fmt.Errorf("worktree: git worktree add failed: %w", err)
	}
	rmu.Unlock()

	rollbackWT := func() {
		rmu.Lock()
		_, _ = gitOutWithFlags(context.Background(), root, LocalSafeGitFlags, "worktree", "remove", "--force", "--", wtPath)
		_, _ = gitOutWithFlags(context.Background(), root, LocalSafeGitFlags, "branch", "-D", "--", branch)
		rmu.Unlock()
	}

	// Materialize checkout (and optional sparse-checkout) in parallel outside repoMutex.
	absWT := cleanAbsPath(wtPath)
	if opts.SparseCheckout && len(cleanScoped) > 0 {
		scArgs := append([]string{"sparse-checkout", "set", "--no-cone", "--"}, cleanScoped...)
		if _, err := gitOutWithFlags(ctx, absWT, LocalSafeGitFlags, scArgs...); err != nil {
			rollbackWT()
			return nil, fmt.Errorf("worktree: sparse-checkout set failed: %w", err)
		}
	}
	if _, err := gitRawOutWithFlags(ctx, absWT, LocalSafeGitFlags, nil, nil, false, "-c", "checkout.workers=0", "reset", "--hard", "-q", "HEAD"); err != nil {
		rollbackWT()
		return nil, fmt.Errorf("worktree: git checkout failed: %w", err)
	}
	info := Info{
		RepoRoot:       root,
		CommonGitDir:   commonDir,
		Path:           absWT,
		URI:            "file://" + absWT,
		Branch:         branch,
		BaseCommit:     baseCommit,
		SnapshotParent: snapshotParent,
		ParentWorktree: parentWorktree,
		ParentBranch:   parentBranch,
	}
	if err := m.upsertMeta(info); err != nil {
		rollbackWT()
		return nil, fmt.Errorf("worktree: persist metadata: %w", err)
	}
	return &info, nil
}

func ensureNestedParentBaseLocked(ctx context.Context, root, baseCommit string, autoCheckpoint bool) (string, error) {
	if headNow, err := gitOutWithFlags(ctx, root, LocalSafeGitFlags, "rev-parse", "HEAD"); err == nil && headNow != "" {
		baseCommit = headNow
	}
	porcelain, err := gitOut(ctx, root, "status", "--porcelain")
	if err != nil {
		return "", fmt.Errorf("worktree: check parent clean base: %w", err)
	}
	if porcelain == "" {
		return baseCommit, nil
	}
	if !autoCheckpoint {
		return "", fmt.Errorf("%w: parent worktree %q is dirty (commit or enable autoCheckpoint)", ErrDirtyBase, root)
	}
	if _, err := gitOut(ctx, root, "add", "-A"); err != nil {
		return "", fmt.Errorf("worktree: auto-checkpoint add failed: %w", err)
	}
	if _, err := gitOutWithFlagsAndIdentity(ctx, root, LocalSafeGitFlags, "commit", "-m", "wip(nectere): parent checkpoint"); err != nil {
		return "", fmt.Errorf("worktree: auto-checkpoint commit failed: %w", err)
	}
	newHead, err := gitOut(ctx, root, "rev-parse", "HEAD")
	if err != nil {
		return "", fmt.Errorf("worktree: read checkpoint HEAD: %w", err)
	}
	return newHead, nil
}

// Inspect checks dirty files and commits ahead of baseCommit inside wtPath.
func (m *Manager) Inspect(ctx context.Context, wtPath, baseCommit string) (*Status, error) {
	return m.inspect(ctx, wtPath, baseCommit, true)
}

func (m *Manager) inspect(ctx context.Context, wtPath, baseCommit string, includeDiffStat bool) (*Status, error) {
	if strings.TrimSpace(wtPath) == "" {
		return nil, errors.New("worktree: path is required")
	}
	trimmedBase := strings.TrimSpace(baseCommit)
	if strings.HasPrefix(trimmedBase, "-") {
		return nil, fmt.Errorf("worktree: invalid baseCommit %q", baseCommit)
	}
	if _, err := os.Stat(wtPath); err != nil {
		return nil, err
	}
	porcelain, err := gitOut(ctx, wtPath, "status", "--porcelain")
	if err != nil {
		return nil, fmt.Errorf("worktree: git status failed: %w", err)
	}
	var changed []string
	for _, line := range strings.Split(porcelain, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			changed = append(changed, t)
		}
	}
	var ahead int
	var diffStat string
	if trimmedBase != "" {
		if cntStr, err := gitOut(ctx, wtPath, "rev-list", "--count", trimmedBase+"..HEAD", "--"); err == nil {
			ahead, _ = strconv.Atoi(cntStr)
		}
		if includeDiffStat {
			diffStat, _ = gitOut(ctx, wtPath, "diff", "--stat", trimmedBase, "--")
		}
	}
	return &Status{Dirty: len(changed) > 0, ChangedFiles: changed, CommitsAhead: ahead, DiffStat: diffStat}, nil
}

// Remove removes wtPath from repoRoot, refusing when dirty/unmerged (unless force=true)
// or when active child worktrees still reference wtPath.
func (m *Manager) Remove(ctx context.Context, repoRoot, wtPath, baseCommit string, force bool) (*Status, error) {
	if strings.TrimSpace(wtPath) == "" {
		return nil, errors.New("worktree: path is required")
	}
	trimmedBase := strings.TrimSpace(baseCommit)
	if strings.HasPrefix(trimmedBase, "-") {
		return nil, fmt.Errorf("worktree: invalid baseCommit %q", baseCommit)
	}
	metaInfo, hasMeta := m.getMeta(wtPath)
	commonDir := ""
	if hasMeta {
		commonDir = metaInfo.CommonGitDir
	}
	if commonDir == "" {
		commonDir = cmp.Or(resolveGitCommonDir(ctx, wtPath), resolveGitCommonDir(ctx, repoRoot))
	}
	rmu := m.repoMutex(cmp.Or(commonDir, strings.TrimSpace(repoRoot), wtPath))
	rmu.Lock()
	defer rmu.Unlock()

	if hasChildren, childPaths := m.hasChildrenInMeta(wtPath); hasChildren {
		return nil, fmt.Errorf("%w: %v", ErrHasActiveChildren, childPaths)
	}

	branch := readWorktreeBranch(ctx, wtPath)
	if branch == "" && hasMeta {
		branch = metaInfo.Branch
	}
	gitExecDir := strings.TrimSpace(repoRoot)
	if gitExecDir == "" && commonDir != "" {
		gitExecDir = filepath.Dir(commonDir)
	}

	var (
		st          *Status
		inspectErr  error
		mergedClean bool
	)
	effectiveBase := cmp.Or(trimmedBase, strings.TrimSpace(metaInfo.BaseCommit))
	if force {
		_, inspectErr = os.Stat(wtPath)
	} else {
		st, inspectErr = m.inspect(ctx, wtPath, effectiveBase, false)
		if inspectErr != nil && !os.IsNotExist(inspectErr) {
			return st, inspectErr
		}
		if inspectErr == nil {
			unmerged := st.CommitsAhead > 0
			if (unmerged || effectiveBase == "") && gitExecDir != "" {
				if wtHead, err := gitOut(ctx, wtPath, "rev-parse", "HEAD"); err == nil && wtHead != "" && isWorktreeMerged(ctx, gitExecDir, wtHead, effectiveBase, metaInfo, hasMeta) {
					unmerged, mergedClean = false, true
				} else if effectiveBase == "" {
					unmerged = true
				}
			}
			if st.Dirty || unmerged {
				if effectiveBase != "" {
					st.DiffStat, _ = gitOut(ctx, wtPath, "diff", "--stat", effectiveBase, "--")
				}
				return st, fmt.Errorf("%w: %d dirty file(s), %d commit(s) ahead of base (pass force=true to discard)",
					ErrUnmergedChanges, len(st.ChangedFiles), st.CommitsAhead)
			}
		}
	}

	args := []string{"worktree", "remove"}
	if force {
		args = append(args, "--force")
	}
	if _, err := gitOut(ctx, gitExecDir, append(args, "--", wtPath)...); err != nil {
		if !os.IsNotExist(inspectErr) {
			return st, fmt.Errorf("worktree: git worktree remove failed: %w", err)
		}
		_, _ = gitOut(ctx, gitExecDir, "worktree", "prune")
	}

	if strings.HasPrefix(branch, "nectere/") && gitExecDir != "" {
		flag := "-d"
		if force || mergedClean {
			flag = "-D"
		}
		_, _ = gitOut(ctx, gitExecDir, "branch", flag, "--", branch)
	}

	_ = m.deleteMeta(wtPath)
	m.pruneEmptyParentDir(wtPath)
	return st, nil
}

func isWorktreeMerged(ctx context.Context, gitDir, wtHead, baseCommit string, metaInfo Info, hasMeta bool) bool {
	wtHead = strings.TrimSpace(wtHead)
	if wtHead == "" || strings.HasPrefix(wtHead, "-") || strings.TrimSpace(gitDir) == "" {
		return false
	}
	base := strings.TrimSpace(baseCommit)
	if base == "" && hasMeta {
		base = strings.TrimSpace(metaInfo.BaseCommit)
	}
	if strings.HasPrefix(base, "-") {
		base = ""
	}
	targetRef := "HEAD"
	if hasMeta {
		if specific := cmp.Or(strings.TrimSpace(metaInfo.MergedIntoBranch), strings.TrimSpace(metaInfo.ParentBranch)); specific != "" {
			targetRef = specific
		}
	}
	if strings.HasPrefix(targetRef, "-") {
		return false
	}
	return isCommitMergedIntoRef(ctx, gitDir, wtHead, base, targetRef, metaInfo)
}

func isCommitMergedIntoRef(ctx context.Context, gitDir, wtHead, baseCommit, targetRef string, metaInfo Info) bool {
	if gitIsAncestor(ctx, gitDir, LocalSafeGitFlags, wtHead, targetRef) {
		return true
	}
	if metaInfo.MergedCommit != "" && !strings.HasPrefix(metaInfo.MergedCommit, "-") &&
		gitIsAncestor(ctx, gitDir, LocalSafeGitFlags, metaInfo.MergedCommit, targetRef) &&
		metaInfo.MergedChildTip != "" && wtHead == metaInfo.MergedChildTip {
		return true
	}

	hasValidBase := baseCommit != "" && gitIsAncestor(ctx, gitDir, LocalSafeGitFlags, baseCommit, wtHead)
	cherryArgs := []string{"cherry", "--", targetRef, wtHead}
	if hasValidBase {
		cherryArgs = append(cherryArgs, baseCommit)
	}
	if cherryOut, err := gitOutWithFlags(ctx, gitDir, LocalSafeGitFlags, cherryArgs...); err == nil {
		hasMinus, hasOther := false, false
		for _, line := range strings.Split(cherryOut, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" {
				continue
			}
			if strings.HasPrefix(trimmed, "- ") {
				hasMinus = true
			} else {
				hasOther = true
				break
			}
		}
		if hasMinus && !hasOther {
			return true
		}
	}

	// Fallback for squashed commits (e.g. git merge --squash): match combined
	// patch-ID of base..wtHead against commits in merge-base(targetRef, wtHead)..targetRef.
	mb, mbErr := gitOutWithFlags(ctx, gitDir, LocalSafeGitFlags, "merge-base", "--", targetRef, wtHead)
	if mbErr != nil || mb == "" || strings.HasPrefix(mb, "-") {
		return false
	}
	diffBase := mb
	if hasValidBase {
		diffBase = baseCommit
	}
	if diffBase == wtHead {
		return false
	}
	diffRaw, err := gitRawOutWithFlags(ctx, gitDir, LocalSafeGitFlags, nil, nil, false,
		"-c", "diff.relative=false", "diff", "--no-ext-diff", diffBase, wtHead, "--")
	if err != nil || len(bytes.TrimSpace(diffRaw)) == 0 {
		return false
	}
	wtPatchID := gitPatchID(ctx, gitDir, diffRaw)
	if wtPatchID == "" {
		return false
	}
	logRaw, err := gitRawOutWithFlags(ctx, gitDir, LocalSafeGitFlags, nil, nil, false,
		"-c", "diff.relative=false", "log", "-p", "--no-ext-diff", "--no-merges", "-n", "256", mb+".."+targetRef, "--")
	if err != nil || len(bytes.TrimSpace(logRaw)) == 0 {
		return false
	}
	patchOut, err := gitRawOutWithFlags(ctx, gitDir, LocalSafeGitFlags, nil, logRaw, false, "patch-id", "--stable")
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(patchOut), "\n") {
		if fields := strings.Fields(line); len(fields) >= 1 && fields[0] == wtPatchID {
			return true
		}
	}
	return false
}

func gitPatchID(ctx context.Context, gitDir string, diffBytes []byte) string {
	out, err := gitRawOutWithFlags(ctx, gitDir, LocalSafeGitFlags, nil, diffBytes, false, "patch-id", "--stable")
	if err != nil {
		return ""
	}
	if fields := strings.Fields(string(out)); len(fields) >= 1 && isHex(fields[0], true) {
		return fields[0]
	}
	return ""
}

func removeDirIfEmpty(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if len(entries) > 0 {
		return nil
	}
	if err := os.Remove(dir); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// CleanupSwarmDir removes the empty worktrees/<swarmID> parent directory if no
// worktrees remain inside it. It is a safe no-op if missing, symlinked, or non-empty.
func (m *Manager) CleanupSwarmDir(swarmID string) error {
	if m == nil || strings.TrimSpace(m.baseDir) == "" {
		return nil
	}
	trimmed := strings.TrimSpace(swarmID)
	if trimmed == "" || trimmed == "." || trimmed == ".." || strings.ContainsAny(trimmed, `/\`) {
		return nil
	}
	absBase := cleanAbsPath(m.baseDir)
	if absBase == "" {
		return nil
	}
	target := filepath.Join(absBase, sanitizeSegment(trimmed))
	if filepath.Dir(target) != absBase {
		return nil
	}
	fi, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return nil
	}
	return removeDirIfEmpty(target)
}
