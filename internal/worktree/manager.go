// Package worktree manages isolated Git worktrees for parallel Nectere swarm
// coding workers, protecting unmerged edits from silent deletion on teardown.
package worktree

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// ErrUnmergedChanges is returned by Remove when a worktree has dirty files or
// unmerged commits and force is false.
var ErrUnmergedChanges = errors.New("worktree has uncommitted or unmerged changes")

// ErrHasActiveChildren is returned by Remove when a parent worktree still has
// active child worktrees tracked in .nectere-wt-meta.json.
var ErrHasActiveChildren = errors.New("worktree has active child worktrees")

// ErrDirtyBase is returned when creating a nested child or merging onto a dirty base worktree.
var ErrDirtyBase = errors.New("base worktree has uncommitted changes")

// ErrMergeConflict is returned by MergeChild when cherry-picking hits a conflict
// (after running git cherry-pick --abort to leave the parent clean).
var ErrMergeConflict = errors.New("worktree merge conflict")

const metaFileName = ".nectere-wt-meta.json"

// CreateOptions configures optional behavior when provisioning a worktree.
type CreateOptions struct {
	AutoCheckpoint bool `json:"auto_checkpoint,omitempty"`
}

// Info describes a provisioned per-worker Git worktree.
type Info struct {
	RepoRoot         string `json:"repo_root"`
	CommonGitDir     string `json:"common_git_dir,omitempty"`
	Path             string `json:"path"`
	URI              string `json:"uri"`
	Branch           string `json:"branch"`
	BaseCommit       string `json:"base_commit"`
	ParentWorktree   string `json:"parent_worktree,omitempty"`
	ParentBranch     string `json:"parent_branch,omitempty"`
	MergedIntoBranch string `json:"merged_into_branch,omitempty"`
	MergedCommit     string `json:"merged_commit,omitempty"`
	MergedChildTip   string `json:"merged_child_tip,omitempty"`
}

// Status summarizes dirty state and commits ahead of the worktree's base commit.
type Status struct {
	Dirty        bool     `json:"dirty"`
	ChangedFiles []string `json:"changed_files,omitempty"`
	CommitsAhead int      `json:"commits_ahead"`
	DiffStat     string   `json:"diff_stat,omitempty"`
}

type worktreeMetaFile struct {
	Version   int             `json:"version"`
	Worktrees map[string]Info `json:"worktrees"`
}

// Manager creates, inspects, and cleans up per-swarm Git worktrees under baseDir.
type Manager struct {
	baseDir   string
	mu        sync.Mutex
	repoLocks map[string]*sync.Mutex
	metaMu    sync.Mutex
}

// NewManager initializes a Manager storing worktrees under baseDir.
func NewManager(baseDir string) *Manager {
	return &Manager{
		baseDir:   baseDir,
		repoLocks: make(map[string]*sync.Mutex),
	}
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
	if abs, err := filepath.Abs(trimmed); err == nil {
		return filepath.Clean(abs)
	}
	return filepath.Clean(trimmed)
}

func (m *Manager) metaPath() string {
	if strings.TrimSpace(m.baseDir) == "" {
		return ""
	}
	return filepath.Join(m.baseDir, metaFileName)
}

func (m *Manager) loadMetaLocked() (*worktreeMetaFile, error) {
	mf := &worktreeMetaFile{
		Version:   1,
		Worktrees: make(map[string]Info),
	}
	p := m.metaPath()
	if p == "" {
		return mf, nil
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return mf, nil
		}
		return nil, err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return mf, nil
	}
	if err := json.Unmarshal(raw, mf); err != nil {
		return nil, err
	}
	if mf.Worktrees == nil {
		mf.Worktrees = make(map[string]Info)
	}
	return mf, nil
}

func (m *Manager) saveMetaLocked(mf *worktreeMetaFile) error {
	p := m.metaPath()
	if p == "" {
		return nil
	}
	if err := os.MkdirAll(m.baseDir, 0o700); err != nil {
		return err
	}
	mf.Version = 1
	if mf.Worktrees == nil {
		mf.Worktrees = make(map[string]Info)
	}
	b, err := json.MarshalIndent(mf, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(m.baseDir, ".nectere-wt-meta-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, p)
}

func (m *Manager) upsertMeta(info Info) error {
	key := cleanAbsPath(info.Path)
	if key == "" {
		return nil
	}
	info.Path = key
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	mf, err := m.loadMetaLocked()
	if err != nil {
		return err
	}
	mf.Worktrees[key] = info
	return m.saveMetaLocked(mf)
}

func (m *Manager) getMeta(wtPath string) (Info, bool) {
	key := cleanAbsPath(wtPath)
	if key == "" {
		return Info{}, false
	}
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	mf, err := m.loadMetaLocked()
	if err != nil {
		return Info{}, false
	}
	info, ok := mf.Worktrees[key]
	return info, ok
}

func (m *Manager) deleteMeta(wtPath string) error {
	key := cleanAbsPath(wtPath)
	if key == "" {
		return nil
	}
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	mf, err := m.loadMetaLocked()
	if err != nil {
		return err
	}
	if _, ok := mf.Worktrees[key]; !ok {
		return nil
	}
	delete(mf.Worktrees, key)
	return m.saveMetaLocked(mf)
}

func (m *Manager) hasChildrenInMeta(parentWT string) (bool, []string) {
	key := cleanAbsPath(parentWT)
	if key == "" {
		return false, nil
	}
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	mf, err := m.loadMetaLocked()
	if err != nil {
		return false, nil
	}
	var children []string
	for _, info := range mf.Worktrees {
		if info.ParentWorktree != "" && cleanAbsPath(info.ParentWorktree) == key {
			children = append(children, info.Path)
		}
	}
	return len(children) > 0, children
}

// GetMetadata returns the persisted worktree metadata for wtPath if tracked.
func (m *Manager) GetMetadata(wtPath string) (*Info, bool) {
	info, ok := m.getMeta(wtPath)
	if !ok {
		return nil, false
	}
	cp := info
	return &cp, true
}

func parseRevParseInfo(ctx context.Context, dir string) (root, commonDir, headCommit string, err error) {
	revOut, err := gitOut(ctx, dir, "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir", "HEAD")
	if err != nil {
		return "", "", "", err
	}
	revLines := strings.Split(revOut, "\n")
	if len(revLines) < 3 {
		return "", "", "", fmt.Errorf("worktree: unexpected rev-parse output %q", revOut)
	}
	return cleanAbsPath(revLines[0]), cleanAbsPath(revLines[1]), strings.TrimSpace(revLines[2]), nil
}

func resolveGitCommonDir(ctx context.Context, dir string) string {
	d := strings.TrimPrefix(strings.TrimSpace(dir), "file://")
	if d == "" {
		return ""
	}
	if st, err := os.Stat(d); err != nil || !st.IsDir() {
		return ""
	}
	out, err := gitOut(ctx, d, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return ""
	}
	return cleanAbsPath(out)
}

func isLinkedWorktree(root, commonDir string) bool {
	dotGit := filepath.Join(root, ".git")
	st, err := os.Stat(dotGit)
	if err != nil || st.IsDir() {
		return false
	}
	raw, err := os.ReadFile(dotGit)
	if err != nil {
		return false
	}
	line := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(line, "gitdir:") {
		return false
	}
	target := strings.TrimSpace(strings.TrimPrefix(line, "gitdir:"))
	if !filepath.IsAbs(target) {
		target = filepath.Join(root, target)
	}
	target = filepath.Clean(target)
	wtAdminRoot := filepath.Join(cleanAbsPath(commonDir), "worktrees") + string(filepath.Separator)
	return strings.HasPrefix(target, wtAdminRoot)
}

// Create provisions a new flat Git worktree + branch for (swarmID, memberName)
// rooted at the Git repository (or parent worktree) containing repoDir.
func (m *Manager) Create(ctx context.Context, repoDir, swarmID, memberName string) (*Info, error) {
	return m.CreateWithOptions(ctx, repoDir, swarmID, memberName, CreateOptions{})
}

// CreateWithOptions provisions a flat Git worktree under <baseDir>/<swarmID>/<member>
// and persists nested parent/common-dir metadata in .nectere-wt-meta.json.
func (m *Manager) CreateWithOptions(ctx context.Context, repoDir, swarmID, memberName string, opts CreateOptions) (*Info, error) {
	repoDir = strings.TrimPrefix(strings.TrimSpace(repoDir), "file://")
	if repoDir == "" {
		return nil, errors.New("worktree: repoDir is required")
	}
	root, commonDir, baseCommit, err := parseRevParseInfo(ctx, repoDir)
	if err != nil {
		return nil, fmt.Errorf("worktree: %q is not a git repository or has no HEAD: %w", repoDir, err)
	}

	safeSwarm := sanitizeSegment(swarmID)
	safeMember := sanitizeSegment(memberName)
	swarmTag := swarmBranchTag(safeSwarm)

	rmu := m.repoMutex(commonDir)
	rmu.Lock()
	defer rmu.Unlock()

	_, trackedParent := m.getMeta(root)
	isNested := trackedParent || isLinkedWorktree(root, commonDir)
	var parentWorktree, parentBranch string
	if isNested {
		parentWorktree = root
		parentBranch = readWorktreeBranch(ctx, root)
		porcelain, err := gitOut(ctx, root, "status", "--porcelain")
		if err != nil {
			return nil, fmt.Errorf("worktree: check parent clean base: %w", err)
		}
		if strings.TrimSpace(porcelain) != "" {
			if !opts.AutoCheckpoint {
				return nil, fmt.Errorf("%w: parent worktree %q is dirty (commit or enable autoCheckpoint)", ErrDirtyBase, root)
			}
			if _, err := gitOut(ctx, root, "add", "-A"); err != nil {
				return nil, fmt.Errorf("worktree: auto-checkpoint add failed: %w", err)
			}
			if _, err := gitOutWithIdentityFallback(ctx, root, "commit", "-m", "wip(nectere): parent checkpoint"); err != nil {
				return nil, fmt.Errorf("worktree: auto-checkpoint commit failed: %w", err)
			}
			newHead, err := gitOut(ctx, root, "rev-parse", "HEAD")
			if err != nil {
				return nil, fmt.Errorf("worktree: read checkpoint HEAD: %w", err)
			}
			baseCommit = strings.TrimSpace(newHead)
		}
	}

	// Always place worktrees flat under <baseDir>/<swarmID>/<member> (never nested inside parentWT).
	parent := filepath.Join(m.baseDir, safeSwarm)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return nil, fmt.Errorf("worktree: mkdir %q: %w", parent, err)
	}

	wtPath := filepath.Join(parent, safeMember)
	branch := fmt.Sprintf("nectere/%s/%s", swarmTag, safeMember)

	// Avoid branch/path collisions if a worker name is reused within the same swarm.
	for suffix := 2; branchExists(ctx, root, branch) || pathExists(wtPath); suffix++ {
		branch = fmt.Sprintf("nectere/%s/%s-%d", swarmTag, safeMember, suffix)
		wtPath = filepath.Join(parent, fmt.Sprintf("%s-%d", safeMember, suffix))
	}

	if _, err := gitOut(ctx, root, "worktree", "add", "-b", branch, "--", wtPath, baseCommit); err != nil {
		return nil, fmt.Errorf("worktree: git worktree add failed: %w", err)
	}
	absWT := cleanAbsPath(wtPath)
	info := Info{
		RepoRoot:       root,
		CommonGitDir:   commonDir,
		Path:           absWT,
		URI:            "file://" + absWT,
		Branch:         branch,
		BaseCommit:     baseCommit,
		ParentWorktree: parentWorktree,
		ParentBranch:   parentBranch,
	}
	if err := m.upsertMeta(info); err != nil {
		return nil, fmt.Errorf("worktree: persist metadata: %w", err)
	}
	return &info, nil
}

// MergeChild merges commits from childInfo onto parentWT's current branch
// (fast-forward if possible, else cherry-pick commit range; running
// git cherry-pick --abort on conflict so parentWT is never left wedged).
func (m *Manager) MergeChild(ctx context.Context, parentWT string, childInfo *Info) (*Info, error) {
	parentWT = strings.TrimPrefix(strings.TrimSpace(parentWT), "file://")
	if parentWT == "" {
		return nil, errors.New("worktree: parentWT is required")
	}
	if childInfo == nil {
		return nil, errors.New("worktree: childInfo is required")
	}
	parentRoot, commonDir, parentHEAD, err := parseRevParseInfo(ctx, parentWT)
	if err != nil {
		return nil, fmt.Errorf("worktree: invalid parent worktree %q: %w", parentWT, err)
	}

	rmu := m.repoMutex(commonDir)
	rmu.Lock()
	defer rmu.Unlock()

	if porcelain, err := gitOut(ctx, parentRoot, "status", "--porcelain"); err != nil {
		return nil, fmt.Errorf("worktree: check parent cleanliness: %w", err)
	} else if strings.TrimSpace(porcelain) != "" {
		return nil, fmt.Errorf("%w: parent worktree %q has uncommitted changes", ErrDirtyBase, parentRoot)
	}

	childPath := strings.TrimPrefix(strings.TrimSpace(childInfo.Path), "file://")
	if childPath != "" {
		if _, statErr := os.Stat(childPath); statErr == nil {
			porcelain, err := gitOut(ctx, childPath, "status", "--porcelain")
			if err != nil {
				return nil, fmt.Errorf("worktree: check child cleanliness: %w", err)
			}
			if strings.TrimSpace(porcelain) != "" {
				return nil, fmt.Errorf("%w: child worktree %q has uncommitted changes", ErrUnmergedChanges, childPath)
			}
		}
	}

	branch := strings.TrimSpace(childInfo.Branch)
	if branch == "" && childPath != "" {
		branch = readWorktreeBranch(ctx, childPath)
	}
	var childTip string
	if branch != "" {
		tip, err := gitOut(ctx, parentRoot, "rev-parse", "--verify", "refs/heads/"+branch)
		if err != nil {
			return nil, fmt.Errorf("worktree: resolve child branch %q: %w", branch, err)
		}
		childTip = strings.TrimSpace(tip)
	} else if childPath != "" {
		tip, err := gitOut(ctx, childPath, "rev-parse", "HEAD")
		if err != nil {
			return nil, fmt.Errorf("worktree: resolve child HEAD: %w", err)
		}
		childTip = strings.TrimSpace(tip)
	} else {
		return nil, errors.New("worktree: childInfo must specify Branch or Path")
	}

	parentBranch := readWorktreeBranch(ctx, parentRoot)
	if parentBranch == "" {
		parentBranch = "HEAD"
	}

	var mergedCommit string
	if childTip == parentHEAD {
		mergedCommit = parentHEAD
	} else if _, err := gitOut(ctx, parentRoot, "merge-base", "--is-ancestor", childTip, parentHEAD); err == nil {
		mergedCommit = parentHEAD
	} else if _, err := gitOut(ctx, parentRoot, "merge-base", "--is-ancestor", parentHEAD, childTip); err == nil {
		if _, err := gitOut(ctx, parentRoot, "merge", "--ff-only", "--", childTip); err != nil {
			return nil, fmt.Errorf("worktree: fast-forward merge failed: %w", err)
		}
		head, err := gitOut(ctx, parentRoot, "rev-parse", "HEAD")
		if err != nil {
			return nil, err
		}
		mergedCommit = strings.TrimSpace(head)
	} else {
		base := strings.TrimSpace(childInfo.BaseCommit)
		if base != "" {
			if _, err := gitOut(ctx, parentRoot, "merge-base", "--is-ancestor", base, childTip); err != nil {
				base = ""
			}
		}
		if base == "" {
			mb, err := gitOut(ctx, parentRoot, "merge-base", parentHEAD, childTip)
			if err != nil {
				return nil, fmt.Errorf("worktree: compute merge-base: %w", err)
			}
			base = strings.TrimSpace(mb)
		}
		cntStr, err := gitOut(ctx, parentRoot, "rev-list", "--count", base+".."+childTip, "--")
		if err != nil {
			return nil, fmt.Errorf("worktree: count child commits: %w", err)
		}
		cnt, _ := strconv.Atoi(strings.TrimSpace(cntStr))
		if cnt > 0 {
			if _, err := gitOutWithIdentityFallback(ctx, parentRoot, "cherry-pick", "--", base+".."+childTip); err != nil {
				_, _ = gitOut(ctx, parentRoot, "cherry-pick", "--abort")
				return nil, fmt.Errorf("%w: %v", ErrMergeConflict, err)
			}
		}
		head, err := gitOut(ctx, parentRoot, "rev-parse", "HEAD")
		if err != nil {
			return nil, err
		}
		mergedCommit = strings.TrimSpace(head)
	}

	childInfo.MergedIntoBranch = parentBranch
	childInfo.MergedCommit = mergedCommit
	childInfo.MergedChildTip = childTip
	if childInfo.CommonGitDir == "" {
		childInfo.CommonGitDir = commonDir
	}
	if meta, ok := m.getMeta(childInfo.Path); ok {
		meta.MergedIntoBranch = parentBranch
		meta.MergedCommit = mergedCommit
		meta.MergedChildTip = childTip
		if meta.CommonGitDir == "" {
			meta.CommonGitDir = commonDir
		}
		if err := m.upsertMeta(meta); err != nil {
			return nil, fmt.Errorf("worktree: persist merge metadata: %w", err)
		}
		cp := meta
		return &cp, nil
	}
	if childInfo.Path != "" {
		_ = m.upsertMeta(*childInfo)
	}
	cp := *childInfo
	return &cp, nil
}

// Inspect checks dirty files and commits ahead of baseCommit inside wtPath.
func (m *Manager) Inspect(ctx context.Context, wtPath, baseCommit string) (*Status, error) {
	return m.inspect(ctx, wtPath, baseCommit, true)
}

func (m *Manager) inspect(ctx context.Context, wtPath, baseCommit string, includeDiffStat bool) (*Status, error) {
	if strings.TrimSpace(wtPath) == "" {
		return nil, errors.New("worktree: path is required")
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
	ahead := 0
	var diffStat string
	if strings.TrimSpace(baseCommit) != "" {
		if cntStr, err := gitOut(ctx, wtPath, "rev-list", "--count", baseCommit+"..HEAD", "--"); err == nil {
			if n, err := strconv.Atoi(strings.TrimSpace(cntStr)); err == nil {
				ahead = n
			}
		}
		if includeDiffStat {
			if stat, err := gitOut(ctx, wtPath, "diff", "--stat", baseCommit, "--"); err == nil {
				diffStat = strings.TrimSpace(stat)
			}
		}
	}
	return &Status{
		Dirty:        len(changed) > 0,
		ChangedFiles: changed,
		CommitsAhead: ahead,
		DiffStat:     diffStat,
	}, nil
}

// Remove removes wtPath from repoRoot. When force is false and the worktree has
// uncommitted files or unmerged commits not yet reachable from ParentBranch,
// verified MergedCommit, or repoRoot's HEAD, Remove refuses removal and returns
// ErrUnmergedChanges along with the inspected Status. Remove also refuses
// removing a parent worktree while any active child references it in
// .nectere-wt-meta.json.
func (m *Manager) Remove(ctx context.Context, repoRoot, wtPath, baseCommit string, force bool) (*Status, error) {
	metaInfo, hasMeta := m.getMeta(wtPath)
	commonDir := ""
	if hasMeta && metaInfo.CommonGitDir != "" {
		commonDir = metaInfo.CommonGitDir
	}
	if commonDir == "" {
		commonDir = resolveGitCommonDir(ctx, wtPath)
	}
	if commonDir == "" {
		commonDir = resolveGitCommonDir(ctx, repoRoot)
	}
	lockKey := commonDir
	if lockKey == "" {
		lockKey = strings.TrimSpace(repoRoot)
	}
	if lockKey == "" {
		lockKey = wtPath
	}
	rmu := m.repoMutex(lockKey)
	rmu.Lock()
	defer rmu.Unlock()

	if hasChildren, childPaths := m.hasChildrenInMeta(wtPath); hasChildren {
		return nil, fmt.Errorf("%w: %v", ErrHasActiveChildren, childPaths)
	}

	// Capture local nectere/* branch name before removing the worktree.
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
	if force {
		_, inspectErr = os.Stat(wtPath)
	} else {
		st, inspectErr = m.inspect(ctx, wtPath, baseCommit, false)
		if inspectErr == nil {
			unmerged := st.CommitsAhead > 0
			if unmerged && gitExecDir != "" {
				if wtHead, err := gitOut(ctx, wtPath, "rev-parse", "HEAD"); err == nil && wtHead != "" {
					wtHead = strings.TrimSpace(wtHead)
					if isWorktreeMerged(ctx, gitExecDir, wtHead, metaInfo, hasMeta) {
						unmerged = false
						mergedClean = true
					}
				}
			}
			if st.Dirty || unmerged {
				if strings.TrimSpace(baseCommit) != "" {
					if stat, err := gitOut(ctx, wtPath, "diff", "--stat", baseCommit, "--"); err == nil {
						st.DiffStat = strings.TrimSpace(stat)
					}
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
	args = append(args, "--", wtPath)
	if _, err := gitOut(ctx, gitExecDir, args...); err != nil {
		if !os.IsNotExist(inspectErr) {
			return st, fmt.Errorf("worktree: git worktree remove failed: %w", err)
		}
		// Directory was already missing; prune stale git admin metadata.
		_, _ = gitOut(ctx, gitExecDir, "worktree", "prune")
	}

	// Clean up local nectere/* branch when merged or force-removed.
	if strings.HasPrefix(branch, "nectere/") && gitExecDir != "" {
		if force || mergedClean {
			_, _ = gitOut(ctx, gitExecDir, "branch", "-D", "--", branch)
		} else {
			_, _ = gitOut(ctx, gitExecDir, "branch", "-d", "--", branch)
		}
	}

	_ = m.deleteMeta(wtPath)

	// Remove empty worktrees/<swarmID> parent directory if wtPath lived under baseDir.
	m.pruneEmptyParentDir(wtPath)
	return st, nil
}

func isWorktreeMerged(ctx context.Context, gitDir, wtHead string, metaInfo Info, hasMeta bool) bool {
	if hasMeta {
		targetRef := strings.TrimSpace(metaInfo.MergedIntoBranch)
		if targetRef == "" {
			targetRef = strings.TrimSpace(metaInfo.ParentBranch)
		}
		if targetRef != "" {
			if _, err := gitOut(ctx, gitDir, "merge-base", "--is-ancestor", wtHead, targetRef); err == nil {
				return true
			}
			if metaInfo.MergedCommit != "" {
				if _, err := gitOut(ctx, gitDir, "merge-base", "--is-ancestor", metaInfo.MergedCommit, targetRef); err == nil {
					if metaInfo.MergedChildTip != "" && wtHead == metaInfo.MergedChildTip {
						return true
					}
					if cherryOut, err := gitOut(ctx, gitDir, "cherry", targetRef, wtHead); err == nil {
						hasUnmerged := false
						for _, line := range strings.Split(cherryOut, "\n") {
							if strings.HasPrefix(strings.TrimSpace(line), "+ ") {
								hasUnmerged = true
								break
							}
						}
						if !hasUnmerged {
							return true
						}
					}
				}
			}
			return false
		}
	}
	if _, err := gitOut(ctx, gitDir, "merge-base", "--is-ancestor", wtHead, "HEAD"); err == nil {
		return true
	}
	return false
}

// CleanupSwarmDir removes the empty worktrees/<swarmID> parent directory if no
// worktrees remain inside it. It is a safe no-op if missing or non-empty.
func (m *Manager) CleanupSwarmDir(swarmID string) error {
	if strings.TrimSpace(m.baseDir) == "" || strings.TrimSpace(swarmID) == "" {
		return nil
	}
	parent := filepath.Join(m.baseDir, sanitizeSegment(swarmID))
	entries, err := os.ReadDir(parent)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if len(entries) > 0 {
		return nil
	}
	if err := os.Remove(parent); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (m *Manager) pruneEmptyParentDir(wtPath string) {
	if strings.TrimSpace(m.baseDir) == "" || strings.TrimSpace(wtPath) == "" {
		return
	}
	absBase, err1 := filepath.Abs(m.baseDir)
	absParent, err2 := filepath.Abs(filepath.Dir(wtPath))
	if err1 != nil || err2 != nil {
		return
	}
	if filepath.Dir(absParent) != absBase {
		return
	}
	entries, err := os.ReadDir(absParent)
	if err == nil && len(entries) == 0 {
		_ = os.Remove(absParent)
	}
}

func readWorktreeBranch(ctx context.Context, wtPath string) string {
	if strings.TrimSpace(wtPath) == "" {
		return ""
	}
	// Fast path for files ref backend: read .git -> gitdir -> HEAD directly.
	if raw, err := os.ReadFile(filepath.Join(wtPath, ".git")); err == nil {
		line := strings.TrimSpace(string(raw))
		if strings.HasPrefix(line, "gitdir:") {
			gitDir := strings.TrimSpace(strings.TrimPrefix(line, "gitdir:"))
			if !filepath.IsAbs(gitDir) {
				gitDir = filepath.Join(wtPath, gitDir)
			}
			if headRaw, err := os.ReadFile(filepath.Join(gitDir, "HEAD")); err == nil {
				head := strings.TrimSpace(string(headRaw))
				const prefix = "ref: refs/heads/"
				if strings.HasPrefix(head, prefix) {
					if b := strings.TrimPrefix(head, prefix); b != "" && b != ".invalid" {
						return b
					}
				}
			}
		}
	}
	// Reftable backend (HEAD is "ref: refs/heads/.invalid") or fallback.
	if b, err := gitOut(ctx, wtPath, "symbolic-ref", "--quiet", "--short", "HEAD"); err == nil {
		return strings.TrimSpace(b)
	}
	return ""
}

func swarmBranchTag(safeSwarm string) string {
	if idx := strings.LastIndexByte(safeSwarm, '-'); idx >= 0 && idx+1 < len(safeSwarm) {
		tail := safeSwarm[idx+1:]
		if len(tail) == 8 && isHex(tail) {
			return strings.ToLower(tail)
		}
	}
	if len(safeSwarm) > 8 {
		return safeSwarm[len(safeSwarm)-8:]
	}
	return safeSwarm
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return len(s) > 0
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func branchExists(ctx context.Context, repoRoot, branch string) bool {
	_, err := gitOut(ctx, repoRoot, "show-ref", "--verify", "--quiet", "refs/heads/"+branch)
	return err == nil
}

func gitOutWithIdentityFallback(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	env := os.Environ()
	if os.Getenv("GIT_AUTHOR_NAME") == "" {
		if out, err := gitOut(ctx, dir, "config", "user.name"); err != nil || strings.TrimSpace(out) == "" {
			env = append(env,
				"GIT_AUTHOR_NAME=Nectere",
				"GIT_AUTHOR_EMAIL=nectere@local",
				"GIT_COMMITTER_NAME=Nectere",
				"GIT_COMMITTER_EMAIL=nectere@local",
			)
		}
	}
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("git %s: %s", strings.Join(args, " "), msg)
	}
	return strings.TrimSpace(stdout.String()), nil
}

func gitOut(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("git %s: %s", strings.Join(args, " "), msg)
	}
	return strings.TrimSpace(stdout.String()), nil
}

func sanitizeSegment(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "wt"
	}
	return out
}
