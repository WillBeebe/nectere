// Package worktree manages isolated Git worktrees for parallel Nectere swarm
// coding workers, protecting unmerged edits from silent deletion on teardown.
package worktree

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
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

// LocalSafeGitFlags disables repository-controlled hooks, fsmonitor, ext::
// protocol, and recursive submodules while preserving legitimate repo-tracked
// symlinks on local checkouts.
var LocalSafeGitFlags = []string{
	"-c", "core.hooksPath=/dev/null",
	"-c", "core.fsmonitor=false",
	"-c", "protocol.ext.allow=never",
	"-c", "submodule.recurse=false",
}

// UntrustedGitFlags extends LocalSafeGitFlags with symlink and LFS filter
// disabling for untrusted remote bundles and cross-host git sync operations.
var UntrustedGitFlags = []string{
	"-c", "core.hooksPath=/dev/null",
	"-c", "core.fsmonitor=false",
	"-c", "core.symlinks=false",
	"-c", "protocol.ext.allow=never",
	"-c", "submodule.recurse=false",
	"-c", "filter.lfs.smudge=",
	"-c", "filter.lfs.process=",
}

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

func (e *DirtyOverlapError) Unwrap() error {
	return ErrDirtyBase
}

// testBeforeMaterializeCheckoutHook is an optional test-only seam invoked during
// disjoint dirty merge materialization (after CAS update-ref and deleted-path
// removal, before checking out present paths) to deterministically test CAS
// rollback and partial-materialization recovery.
var (
	testHookMu                        sync.Mutex
	testBeforeMaterializeCheckoutHook func(parentRoot, newHEAD string) error
	testBeforeCASUpdateRefHook        func(parentRoot, newHEAD string) error
)

// Info describes a provisioned per-worker Git worktree.
type Info struct {
	RepoRoot         string `json:"repo_root"`
	CommonGitDir     string `json:"common_git_dir,omitempty"`
	Path             string `json:"path"`
	URI              string `json:"uri"`
	Branch           string `json:"branch"`
	BaseCommit       string `json:"base_commit"`
	SnapshotParent   string `json:"snapshot_parent,omitempty"`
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
	baseDir     string
	mu          sync.Mutex
	repoLocks   map[string]*sync.Mutex
	metaMu      sync.Mutex
	reg         *sqliteRegistry
	useLegacyFS bool
}

// NewManager initializes a Manager storing worktrees under baseDir.
func NewManager(baseDir string) *Manager {
	return &Manager{
		baseDir:   baseDir,
		repoLocks: make(map[string]*sync.Mutex),
	}
}

// Close releases any open SQLite registry handles held by the Manager.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.metaMu.Lock()
	reg := m.reg
	m.reg = nil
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
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved)
	}
	// If the leaf path does not exist yet (e.g., a future worktree destination
	// under a symlinked parent such as macOS /var -> /private/var), resolve
	// symlinks on the deepest existing ancestor and re-join trailing segments.
	cur := abs
	var tail []string
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := make([]string, 0, 1+len(tail))
			parts = append(parts, resolved)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...))
		}
	}
}

func (m *Manager) metaPath() string {
	if strings.TrimSpace(m.baseDir) == "" {
		return ""
	}
	return filepath.Join(m.baseDir, metaFileName)
}

func (m *Manager) dbPath() string {
	if strings.TrimSpace(m.baseDir) == "" {
		return ""
	}
	return filepath.Join(m.baseDir, worktreeDBFileName)
}

func (m *Manager) ensureRegistry(createIfMissing bool) (*sqliteRegistry, error) {
	dbPath := m.dbPath()
	if dbPath == "" {
		return nil, nil
	}
	jsonPath := m.metaPath()

	m.metaMu.Lock()
	defer m.metaMu.Unlock()

	if m.useLegacyFS {
		return nil, nil
	}
	if m.reg == nil {
		_, jsonErr := os.Stat(jsonPath)
		jsonExists := jsonErr == nil
		if !createIfMissing && !jsonExists {
			if _, dbErr := os.Stat(dbPath); dbErr != nil {
				return nil, nil
			}
		}
		reg, err := openSQLiteRegistry(dbPath)
		if err != nil {
			if errors.Is(err, errNoSQLiteDriver) {
				m.useLegacyFS = true
				return nil, nil
			}
			return nil, err
		}
		m.reg = reg
	}
	if _, err := os.Stat(jsonPath); err == nil {
		if _, err := m.reg.importLegacyJSON(context.Background(), jsonPath); err != nil {
			return nil, err
		}
	}
	return m.reg, nil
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
	norm := make(map[string]Info, len(mf.Worktrees))
	for k, info := range mf.Worktrees {
		key := cleanAbsPath(info.Path)
		if key == "" {
			key = cleanAbsPath(k)
		}
		if key == "" {
			continue
		}
		info.Path = key
		if strings.HasPrefix(info.URI, "file://") {
			info.URI = "file://" + key
		}
		if info.RepoRoot != "" {
			info.RepoRoot = cleanAbsPath(info.RepoRoot)
		}
		if info.CommonGitDir != "" {
			info.CommonGitDir = cleanAbsPath(info.CommonGitDir)
		}
		if info.ParentWorktree != "" {
			info.ParentWorktree = cleanAbsPath(info.ParentWorktree)
		}
		if _, exists := norm[key]; !exists || k == key {
			norm[key] = info
		}
	}
	mf.Worktrees = norm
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
	reg, err := m.ensureRegistry(true)
	if err != nil {
		return err
	}
	if reg != nil {
		return reg.upsert(context.Background(), info)
	}
	if strings.TrimSpace(m.baseDir) == "" {
		return nil
	}
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	if !m.useLegacyFS {
		return nil
	}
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
	reg, err := m.ensureRegistry(false)
	if err != nil {
		return Info{}, false
	}
	if reg != nil {
		info, ok, gErr := reg.get(context.Background(), key)
		if gErr != nil {
			return Info{}, false
		}
		return info, ok
	}
	if strings.TrimSpace(m.baseDir) == "" {
		return Info{}, false
	}
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	if !m.useLegacyFS {
		return Info{}, false
	}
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
	reg, err := m.ensureRegistry(false)
	if err != nil {
		return err
	}
	if reg != nil {
		return reg.delete(context.Background(), key)
	}
	if strings.TrimSpace(m.baseDir) == "" {
		return nil
	}
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	if !m.useLegacyFS {
		return nil
	}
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
	reg, err := m.ensureRegistry(false)
	if err != nil {
		return false, nil
	}
	if reg != nil {
		children, cErr := reg.children(context.Background(), key)
		if cErr != nil {
			return false, nil
		}
		return len(children) > 0, children
	}
	if strings.TrimSpace(m.baseDir) == "" {
		return false, nil
	}
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	if !m.useLegacyFS {
		return false, nil
	}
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

func cleanRepoDirInput(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(s), "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			s = u.Path
		} else {
			s = strings.TrimPrefix(s, "file://")
		}
	}
	return s
}

func isGitSHA(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func normalizeRelGitPath(raw string) string {
	if raw == "" {
		return ""
	}
	s := raw
	for strings.HasPrefix(s, "./") {
		s = strings.TrimPrefix(s, "./")
	}
	s = strings.TrimRight(s, "/")
	if s == "" || s == "." {
		return ""
	}
	return s
}

// sanitizeScopedPattern validates and canonicalizes a relative path pattern
// matching swarm.SanitizePathPattern rules (rejects empty, NUL, absolute paths,
// file:// URIs, drive letters, and ".." segments; strips trailing "/**"/"/*",
// rejects leading/repo-wide wildcards like "*", "**", "*.go", "**/x" unless
// explicit "." is passed, and collapses remaining globs within their literal
// parent directory prefix).
func sanitizeScopedPattern(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("empty path pattern")
	}
	if strings.ContainsRune(s, '\x00') {
		return "", fmt.Errorf("invalid path pattern %q: contains NUL byte", raw)
	}
	low := strings.ToLower(s)
	if strings.HasPrefix(low, "file://") {
		return "", fmt.Errorf("invalid path pattern %q: URI/absolute paths are forbidden", raw)
	}
	if strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`) {
		return "", fmt.Errorf("invalid path pattern %q: absolute paths are forbidden", raw)
	}
	if len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':' {
		return "", fmt.Errorf("invalid path pattern %q: drive-qualified absolute paths are forbidden", raw)
	}

	slash := strings.ReplaceAll(s, `\`, "/")
	rawSegs := strings.Split(slash, "/")
	nonEmptySegs := make([]string, 0, len(rawSegs))
	for _, seg := range rawSegs {
		if seg == ".." {
			return "", fmt.Errorf("invalid path pattern %q: parent directory traversal ('..') is forbidden", raw)
		}
		if seg == "" || seg == "." {
			continue
		}
		nonEmptySegs = append(nonEmptySegs, seg)
	}
	if len(nonEmptySegs) == 0 {
		// Explicit "." or "./" requested whole-repo scope.
		return ".", nil
	}

	for len(nonEmptySegs) > 0 && (nonEmptySegs[len(nonEmptySegs)-1] == "**" || nonEmptySegs[len(nonEmptySegs)-1] == "*") {
		nonEmptySegs = nonEmptySegs[:len(nonEmptySegs)-1]
	}
	if len(nonEmptySegs) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: wildcard would match entire repository (pass explicit \".\" to scope whole repo)", raw)
	}

	literal := make([]string, 0, len(nonEmptySegs))
	for _, seg := range nonEmptySegs {
		if strings.ContainsAny(seg, "*?[{") {
			break
		}
		literal = append(literal, seg)
	}
	if len(literal) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: leading wildcard would match entire repository (pass a literal directory prefix or explicit \".\")", raw)
	}
	return strings.Join(literal, "/"), nil
}

func sanitizeScopedPaths(paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		canon, err := sanitizeScopedPattern(raw)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[canon]; !ok {
			seen[canon] = struct{}{}
			out = append(out, canon)
		}
	}
	sort.Strings(out)
	return out, nil
}

func pathsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == "." || b == "." || a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// intersectPathSets returns the sorted deduplicated subset of primaryPaths that
// overlap any path in targetPaths (including exact matches and file-vs-directory
// ancestor/descendant collisions).
func intersectPathSets(primaryPaths, targetPaths []string) []string {
	if len(primaryPaths) == 0 || len(targetPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	var overlap []string
	for _, p := range primaryPaths {
		if p == "" {
			continue
		}
		for _, t := range targetPaths {
			if pathsOverlap(p, t) {
				if _, ok := seen[p]; !ok {
					seen[p] = struct{}{}
					overlap = append(overlap, p)
				}
				break
			}
		}
	}
	sort.Strings(overlap)
	return overlap
}

// RepoIdentity resolves the repository top-level directory, shared git common
// directory, current branch (empty if detached), HEAD commit SHA, and stable
// SHA-256 repository fingerprint computed over sorted root commits using the
// exact "nectere-repo-fp/v1:" prefix matching comlinkbridge.ComputeRepoFingerprint.
func RepoIdentity(ctx context.Context, dir string) (topLevel, commonDir, branch, headSHA, fingerprint string, err error) {
	d := cleanRepoDirInput(dir)
	if d == "" {
		return "", "", "", "", "", errors.New("worktree: dir is required")
	}
	revOut, err := gitOutWithFlags(ctx, d, UntrustedGitFlags, "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir", "HEAD")
	if err != nil {
		return "", "", "", "", "", fmt.Errorf("worktree: repo identity %q: %w", d, err)
	}
	revLines := strings.Split(revOut, "\n")
	if len(revLines) < 3 {
		return "", "", "", "", "", fmt.Errorf("worktree: unexpected rev-parse output %q", revOut)
	}
	topLevel = cleanAbsPath(revLines[0])
	commonDir = cleanAbsPath(revLines[1])
	headSHA = strings.TrimSpace(revLines[2])

	if b, bErr := gitOutWithFlags(ctx, topLevel, UntrustedGitFlags, "symbolic-ref", "--quiet", "--short", "HEAD"); bErr == nil {
		branch = strings.TrimSpace(b)
	}

	// Exclude machine-local ephemeral refs (notably refs/stash from `git stash -u`,
	// whose untracked-files parent commit has zero parents, plus refs/notes/*,
	// refs/original/*, and refs/nectere/*) so local stashes never poison cross-host
	// repo fingerprints.
	rootsOut, err := gitOutWithFlags(ctx, topLevel, UntrustedGitFlags,
		"rev-list", "--max-parents=0",
		"--exclude=refs/stash",
		"--exclude=refs/nectere/*",
		"--exclude=refs/notes/*",
		"--exclude=refs/original/*",
		"--all", "HEAD", "--")
	if err != nil {
		return "", "", "", "", "", fmt.Errorf("worktree: list root commits: %w", err)
	}
	seenRoots := make(map[string]struct{})
	var roots []string
	for _, line := range strings.Split(rootsOut, "\n") {
		s := strings.TrimSpace(line)
		if s == "" || !isGitSHA(s) {
			continue
		}
		if _, ok := seenRoots[s]; !ok {
			seenRoots[s] = struct{}{}
			roots = append(roots, s)
		}
	}
	if len(roots) == 0 {
		return "", "", "", "", "", fmt.Errorf("worktree: compute repo fingerprint: repository has no commits")
	}
	sort.Strings(roots)
	h := sha256.Sum256([]byte("nectere-repo-fp/v1:" + strings.Join(roots, ",")))
	fingerprint = hex.EncodeToString(h[:])
	return topLevel, commonDir, branch, headSHA, fingerprint, nil
}

// DirtyPaths returns the sorted deduplicated list of repo-relative dirty paths
// (staged, unstaged, untracked, and both source & destination paths of renames/copies)
// and reports whether unmerged index entries (U, AA, DD) or an in-progress git
// operation (MERGE_HEAD, CHERRY_PICK_HEAD, REBASE_HEAD, REVERT_HEAD, rebase-merge,
// rebase-apply) are present.
func DirtyPaths(ctx context.Context, repoDir string) (paths []string, hasUnmerged bool, err error) {
	return dirtyPathsWithFlags(ctx, repoDir, LocalSafeGitFlags)
}

func dirtyPathsWithFlags(ctx context.Context, repoDir string, flags []string) ([]string, bool, error) {
	d := cleanRepoDirInput(repoDir)
	if d == "" {
		return nil, false, errors.New("worktree: repoDir is required")
	}
	if len(flags) == 0 {
		flags = LocalSafeGitFlags
	}
	raw, err := gitRawOutWithFlags(ctx, d, flags, nil, nil, false, "status", "--porcelain=v1", "-z", "--untracked-files=all")
	if err != nil {
		return nil, false, fmt.Errorf("worktree: dirty status failed: %w", err)
	}
	paths, hasUnmerged := parsePorcelainV1Z(raw)

	if !hasUnmerged {
		gitDir, gdErr := gitOutWithFlags(ctx, d, flags, "rev-parse", "--path-format=absolute", "--git-dir")
		if gdErr != nil {
			return nil, false, fmt.Errorf("worktree: resolve git dir for in-progress op check: %w", gdErr)
		}
		if strings.TrimSpace(gitDir) == "" {
			return nil, false, errors.New("worktree: empty git dir from rev-parse")
		}
		hasUnmerged = hasInProgressGitOp(cleanAbsPath(gitDir))
	}
	return paths, hasUnmerged, nil
}

func parsePorcelainV1Z(raw []byte) (paths []string, hasUnmerged bool) {
	if len(raw) == 0 {
		return nil, false
	}
	tokens := bytes.Split(raw, []byte{0})
	seen := make(map[string]struct{})
	addPath := func(p string) {
		norm := normalizeRelGitPath(p)
		if norm == "" {
			return
		}
		if _, ok := seen[norm]; !ok {
			seen[norm] = struct{}{}
			paths = append(paths, norm)
		}
	}

	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if len(tok) < 4 {
			continue
		}
		x, y := tok[0], tok[1]
		if tok[2] != ' ' {
			continue
		}
		if x == '!' && y == '!' {
			continue
		}
		if x == 'U' || y == 'U' || (x == 'A' && y == 'A') || (x == 'D' && y == 'D') {
			hasUnmerged = true
		}
		addPath(string(tok[3:]))
		if x == 'R' || x == 'C' || y == 'R' || y == 'C' {
			if i+1 < len(tokens) && len(tokens[i+1]) > 0 {
				i++
				addPath(string(tokens[i]))
			}
		}
	}
	sort.Strings(paths)
	return paths, hasUnmerged
}

func hasInProgressGitOp(gitDir string) bool {
	if gitDir == "" {
		return false
	}
	markers := []string{
		"MERGE_HEAD",
		"CHERRY_PICK_HEAD",
		"REBASE_HEAD",
		"REVERT_HEAD",
		"rebase-merge",
		"rebase-apply",
	}
	for _, name := range markers {
		if _, err := os.Stat(filepath.Join(gitDir, name)); err == nil {
			return true
		}
	}
	return false
}

// BuildScopedSnapshotCommit constructs a detached snapshot commit rooted at
// baseRef containing ONLY uncommitted working-tree changes matching scopedPaths,
// using a private temporary GIT_INDEX_FILE so the repository's .git/index,
// HEAD, and files outside scopedPaths are never mutated.
//
// If no dirty paths intersect scopedPaths (or the resulting tree equals
// baseRef's tree), it returns (resolvedBaseSHA, nil, nil) without creating a commit.
func BuildScopedSnapshotCommit(ctx context.Context, repoDir, baseRef string, scopedPaths []string, message string, flags []string) (commitSHA string, dirtyMatched []string, err error) {
	d := cleanRepoDirInput(repoDir)
	if d == "" {
		return "", nil, errors.New("worktree: repoDir is required")
	}
	if len(flags) == 0 {
		flags = LocalSafeGitFlags
	}
	cleanScoped, err := sanitizeScopedPaths(scopedPaths)
	if err != nil {
		return "", nil, fmt.Errorf("worktree: invalid scopedPaths: %w", err)
	}
	baseRef = strings.TrimSpace(baseRef)
	if baseRef == "" {
		baseRef = "HEAD"
	}
	if strings.HasPrefix(baseRef, "-") {
		return "", nil, fmt.Errorf("worktree: invalid baseRef %q", baseRef)
	}
	message = strings.TrimSpace(message)
	if message == "" {
		message = "wip(nectere): scoped snapshot"
	}

	topOut, err := gitOutWithFlags(ctx, d, flags, "rev-parse", "--path-format=absolute", "--show-toplevel")
	if err != nil {
		return "", nil, fmt.Errorf("worktree: resolve repo root: %w", err)
	}
	topLevel := cleanAbsPath(topOut)

	resolvedBaseSHA, err := gitOutWithFlags(ctx, topLevel, flags, "rev-parse", "--verify", baseRef+"^{commit}")
	if err != nil {
		return "", nil, fmt.Errorf("worktree: resolve baseRef %q: %w", baseRef, err)
	}
	resolvedBaseSHA = strings.TrimSpace(resolvedBaseSHA)
	if len(cleanScoped) == 0 {
		return resolvedBaseSHA, nil, nil
	}

	dirty, hasUnmerged, err := dirtyPathsWithFlags(ctx, topLevel, flags)
	if err != nil {
		return "", nil, err
	}
	if hasUnmerged {
		return "", nil, fmt.Errorf("%w: repository %q has unmerged entries or in-progress git operation", ErrDirtyBase, topLevel)
	}
	dirtyMatched = intersectPathSets(dirty, cleanScoped)
	if len(dirtyMatched) == 0 {
		return resolvedBaseSHA, nil, nil
	}

	baseTreeSHA, err := gitOutWithFlags(ctx, topLevel, flags, "rev-parse", "--verify", resolvedBaseSHA+"^{tree}")
	if err != nil {
		return "", nil, fmt.Errorf("worktree: resolve base tree: %w", err)
	}
	baseTreeSHA = strings.TrimSpace(baseTreeSHA)

	tmpDir, err := os.MkdirTemp("", "nectere-scoped-idx-*")
	if err != nil {
		return "", nil, fmt.Errorf("worktree: create temp index dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	tmpIdx := filepath.Join(tmpDir, "index")
	idxEnv := []string{"GIT_INDEX_FILE=" + tmpIdx}

	if _, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, nil, false, "read-tree", resolvedBaseSHA); err != nil {
		return "", nil, fmt.Errorf("worktree: read-tree into temp index: %w", err)
	}

	var stdinBuf bytes.Buffer
	for _, p := range dirtyMatched {
		stdinBuf.WriteString(p)
		stdinBuf.WriteByte(0)
	}
	if _, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, stdinBuf.Bytes(), false, "update-index", "--add", "--remove", "--replace", "-z", "--stdin"); err != nil {
		return "", nil, fmt.Errorf("worktree: update temp index for scoped paths: %w", err)
	}

	treeOut, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, nil, false, "write-tree")
	if err != nil {
		return "", nil, fmt.Errorf("worktree: write-tree from temp index: %w", err)
	}
	treeSHA := strings.TrimSpace(string(treeOut))
	if treeSHA == baseTreeSHA {
		return resolvedBaseSHA, nil, nil
	}

	commitOut, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, nil, true, "commit-tree", treeSHA, "-p", resolvedBaseSHA, "-m", message)
	if err != nil {
		return "", nil, fmt.Errorf("worktree: commit-tree scoped snapshot: %w", err)
	}
	return strings.TrimSpace(string(commitOut)), dirtyMatched, nil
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
	target = cleanAbsPath(target)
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
	repoDir = cleanRepoDirInput(repoDir)
	if repoDir == "" {
		return nil, errors.New("worktree: repoDir is required")
	}
	cleanScoped, err := sanitizeScopedPaths(opts.ScopedPaths)
	if err != nil {
		return nil, fmt.Errorf("worktree: invalid scoped_paths: %w", err)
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

	if headNow, headErr := gitOutWithFlags(ctx, root, LocalSafeGitFlags, "rev-parse", "HEAD"); headErr == nil && strings.TrimSpace(headNow) != "" {
		baseCommit = strings.TrimSpace(headNow)
	}

	_, trackedParent := m.getMeta(root)
	isNested := trackedParent || isLinkedWorktree(root, commonDir)
	var parentWorktree, parentBranch string
	if isNested {
		parentWorktree = root
		parentBranch = readWorktreeBranch(ctx, root)
	}

	var snapshotParent string
	if len(cleanScoped) > 0 {
		if opts.IncludeDirtyPaths || (isNested && opts.AutoCheckpoint) {
			origBase := baseCommit
			snapSHA, _, err := BuildScopedSnapshotCommit(ctx, root, baseCommit, cleanScoped, "wip(nectere): scoped snapshot", LocalSafeGitFlags)
			if err != nil {
				return nil, fmt.Errorf("worktree: build scoped snapshot: %w", err)
			}
			if snapSHA != origBase {
				snapshotParent = origBase
			}
			baseCommit = snapSHA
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

	if _, err := gitOutWithFlags(ctx, root, LocalSafeGitFlags, "worktree", "add", "-b", branch, "--", wtPath, baseCommit); err != nil {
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
		SnapshotParent: snapshotParent,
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
// Legacy MergeChild enforces a strict clean-parent requirement.
func (m *Manager) MergeChild(ctx context.Context, parentWT string, childInfo *Info) (*Info, error) {
	return m.MergeChildWithOptions(ctx, parentWT, childInfo, MergeOptions{})
}

// MergeChildWithOptions merges commits from childInfo onto parentWT. When
// opts.AllowDisjointDirty is true and parentWT has uncommitted changes that do
// not overlap the child's touched paths, the merge/cherry-pick runs in an
// ephemeral detached worktree, atomically updates the parent ref via CAS, and
// materializes only the child's touched paths into parentWT.
func (m *Manager) MergeChildWithOptions(ctx context.Context, parentWT string, childInfo *Info, opts MergeOptions) (*Info, error) {
	parentWT = cleanRepoDirInput(parentWT)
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

	m.sweepStaleMergeTmpsLocked(ctx, parentRoot, commonDir)

	if headNow, headErr := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "HEAD"); headErr == nil && strings.TrimSpace(headNow) != "" {
		parentHEAD = strings.TrimSpace(headNow)
	}

	dirtyParent, hasUnmerged, err := DirtyPaths(ctx, parentRoot)
	if err != nil {
		return nil, fmt.Errorf("worktree: check parent cleanliness: %w", err)
	}
	if hasUnmerged {
		return nil, fmt.Errorf("%w: parent worktree %q has unmerged entries or in-progress git operation", ErrDirtyBase, parentRoot)
	}
	if len(dirtyParent) > 0 && !opts.AllowDisjointDirty {
		return nil, fmt.Errorf("%w: parent worktree %q has uncommitted changes", ErrDirtyBase, parentRoot)
	}

	childPath := cleanRepoDirInput(childInfo.Path)
	if childPath != "" {
		if _, statErr := os.Stat(childPath); statErr == nil {
			dirtyChild, childUnmerged, err := DirtyPaths(ctx, childPath)
			if err != nil {
				return nil, fmt.Errorf("worktree: check child cleanliness: %w", err)
			}
			if childUnmerged || len(dirtyChild) > 0 {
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
		tip, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "refs/heads/"+branch)
		if err != nil {
			return nil, fmt.Errorf("worktree: resolve child branch %q: %w", branch, err)
		}
		childTip = strings.TrimSpace(tip)
	} else if childPath != "" {
		tip, err := gitOutWithFlags(ctx, childPath, LocalSafeGitFlags, "rev-parse", "HEAD")
		if err != nil {
			return nil, fmt.Errorf("worktree: resolve child HEAD: %w", err)
		}
		childTip = strings.TrimSpace(tip)
	} else {
		return nil, errors.New("worktree: childInfo must specify Branch or Path")
	}

	parentBranch := readWorktreeBranch(ctx, parentRoot)
	parentDetached := parentBranch == ""
	displayParentBranch := parentBranch
	if parentDetached {
		displayParentBranch = "HEAD"
	}

	snapshotParentHint := strings.TrimSpace(childInfo.SnapshotParent)
	if snapshotParentHint == "" && childInfo.Path != "" {
		if meta, ok := m.getMeta(childInfo.Path); ok {
			snapshotParentHint = strings.TrimSpace(meta.SnapshotParent)
		}
	}

	var mergedCommit string
	if len(dirtyParent) == 0 {
		mergedCommit, err = m.mergeChildInPlaceCleanLocked(ctx, parentRoot, parentHEAD, childInfo, snapshotParentHint, childTip)
		if err != nil {
			return nil, err
		}
	} else {
		mergedCommit, err = m.mergeChildDisjointDirtyLocked(ctx, parentRoot, parentBranch, parentDetached, parentHEAD, dirtyParent, childInfo, snapshotParentHint, branch, childTip)
		if err != nil {
			return nil, err
		}
	}

	return m.persistMergeMeta(childInfo, commonDir, displayParentBranch, mergedCommit, childTip)
}

func (m *Manager) mergeChildInPlaceCleanLocked(ctx context.Context, parentRoot, parentHEAD string, childInfo *Info, snapshotParentHint, childTip string) (string, error) {
	if childTip == parentHEAD {
		return parentHEAD, nil
	}
	isPrivateSnap, snapshotSHA, snapshotParentSHA := detectPrivateSnapshotBase(ctx, parentRoot, parentHEAD, childInfo.BaseCommit, snapshotParentHint, childTip)
	if isPrivateSnap && childTip == snapshotSHA {
		return parentHEAD, nil
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", "--is-ancestor", childTip, parentHEAD); err == nil {
		return parentHEAD, nil
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", "--is-ancestor", parentHEAD, childTip); err == nil {
		if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge", "--ff-only", "--", childTip); err != nil {
			return "", fmt.Errorf("worktree: fast-forward merge failed: %w", err)
		}
		head, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "HEAD")
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(head), nil
	}

	var base string
	if isPrivateSnap {
		snapDiff, err := diffTwoTrees(ctx, parentRoot, snapshotParentSHA, snapshotSHA)
		if err != nil {
			return "", fmt.Errorf("worktree: diff private snapshot %s..%s: %w", snapshotParentSHA, snapshotSHA, err)
		}
		redundant, err := isSnapshotRedundantOnRef(ctx, parentRoot, parentHEAD, snapshotSHA, snapDiff.allTouched)
		if err != nil {
			return "", fmt.Errorf("worktree: check snapshot redundancy on parentHEAD: %w", err)
		}
		if redundant {
			base = snapshotSHA
		} else {
			base = snapshotParentSHA
		}
	} else {
		var err error
		base, err = resolveCherryPickBase(ctx, parentRoot, parentHEAD, childInfo.BaseCommit, childTip)
		if err != nil {
			return "", err
		}
	}
	cntStr, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-list", "--count", base+".."+childTip, "--")
	if err != nil {
		return "", fmt.Errorf("worktree: count child commits: %w", err)
	}
	cnt, _ := strconv.Atoi(strings.TrimSpace(cntStr))
	if cnt > 0 {
		if _, err := gitOutWithFlagsAndIdentity(ctx, parentRoot, LocalSafeGitFlags, "cherry-pick", "--", base+".."+childTip); err != nil {
			conflicted := collectConflictedPaths(ctx, parentRoot, LocalSafeGitFlags)
			_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "cherry-pick", "--abort")
			if len(conflicted) > 0 {
				return "", fmt.Errorf("%w (conflicted paths: %s): %v", ErrMergeConflict, strings.Join(conflicted, ", "), err)
			}
			return "", fmt.Errorf("%w: %v", ErrMergeConflict, err)
		}
	}
	head, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(head), nil
}

func (m *Manager) mergeChildDisjointDirtyLocked(
	ctx context.Context,
	parentRoot, parentBranch string,
	parentDetached bool,
	parentHEAD string,
	dirtyParent []string,
	childInfo *Info,
	snapshotParentHint, childBranch, childTip string,
) (string, error) {
	if childTip == parentHEAD {
		return parentHEAD, nil
	}
	isPrivateSnap, snapshotSHA, snapshotParentSHA := detectPrivateSnapshotBase(ctx, parentRoot, parentHEAD, childInfo.BaseCommit, snapshotParentHint, childTip)
	if isPrivateSnap && childTip == snapshotSHA {
		return parentHEAD, nil
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", "--is-ancestor", childTip, parentHEAD); err == nil {
		return parentHEAD, nil
	}

	isFF := false
	var rangeStart string
	var snapshotTouched []string
	if isPrivateSnap {
		snapDiff, err := diffTwoTrees(ctx, parentRoot, snapshotParentSHA, snapshotSHA)
		if err != nil {
			return "", fmt.Errorf("worktree: diff private snapshot %s..%s: %w", snapshotParentSHA, snapshotSHA, err)
		}
		snapshotTouched = snapDiff.allTouched
	}

	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", "--is-ancestor", parentHEAD, childTip); err == nil {
		isFF = true
		rangeStart = parentHEAD
	} else {
		var base string
		if isPrivateSnap {
			redundant, err := isSnapshotRedundantOnRef(ctx, parentRoot, parentHEAD, snapshotSHA, snapshotTouched)
			if err != nil {
				return "", fmt.Errorf("worktree: check snapshot redundancy on parentHEAD: %w", err)
			}
			if redundant {
				base = snapshotSHA
			} else {
				base = snapshotParentSHA
			}
		} else {
			var err error
			base, err = resolveCherryPickBase(ctx, parentRoot, parentHEAD, childInfo.BaseCommit, childTip)
			if err != nil {
				return "", err
			}
		}
		cntStr, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-list", "--count", base+".."+childTip, "--")
		if err != nil {
			return "", fmt.Errorf("worktree: count child commits: %w", err)
		}
		cnt, _ := strconv.Atoi(strings.TrimSpace(cntStr))
		if cnt == 0 {
			return parentHEAD, nil
		}
		rangeStart = base
	}

	// Step 2 & 3: Compute touched path set T over rangeStart..childTip and verify disjointness
	// (exempting parent dirty paths that are byte/mode-identical to a private scoped snapshot base).
	preTouched, err := rangeTouchedPaths(ctx, parentRoot, rangeStart, childTip)
	if err != nil {
		return "", fmt.Errorf("worktree: compute touched paths for %s..%s: %w", rangeStart, childTip, err)
	}
	if overlap := intersectPathSets(dirtyParent, preTouched); len(overlap) > 0 {
		remaining, _, _, filtErr := filterSnapshotExemptOverlap(ctx, parentRoot, parentHEAD, snapshotSHA, snapshotTouched, overlap)
		if filtErr != nil {
			return "", fmt.Errorf("worktree: verify snapshot overlap exemption: %w", filtErr)
		}
		if len(remaining) > 0 {
			return "", &DirtyOverlapError{ParentRoot: parentRoot, Paths: remaining}
		}
	}

	// Step 4: Create ephemeral detached worktree at parentHEAD under <baseDir>/.merge-tmp/<randHex>.
	mergeTmpRoot := filepath.Join(m.baseDir, ".merge-tmp")
	if strings.TrimSpace(m.baseDir) == "" {
		mergeTmpRoot = filepath.Join(os.TempDir(), "nectere-merge-tmp")
	}
	if err := os.MkdirAll(mergeTmpRoot, 0o700); err != nil {
		return "", fmt.Errorf("worktree: mkdir merge-tmp %q: %w", mergeTmpRoot, err)
	}
	tmpWT := filepath.Join(mergeTmpRoot, randomHex(12))
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "worktree", "add", "--detach", "--", tmpWT, parentHEAD); err != nil {
		_ = os.RemoveAll(tmpWT)
		_ = os.Remove(mergeTmpRoot)
		return "", fmt.Errorf("worktree: create ephemeral merge worktree: %w", err)
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, _ = gitOutWithFlags(cleanCtx, parentRoot, LocalSafeGitFlags, "worktree", "remove", "--force", "--", tmpWT)
		_ = os.RemoveAll(tmpWT)
		_, _ = gitOutWithFlags(cleanCtx, parentRoot, LocalSafeGitFlags, "worktree", "prune")
		_ = os.Remove(mergeTmpRoot)
	}()

	// Step 5: Execute fast-forward or cherry-pick inside the clean ephemeral worktree.
	if isFF {
		if _, err := gitOutWithFlags(ctx, tmpWT, LocalSafeGitFlags, "merge", "--ff-only", "--", childTip); err != nil {
			return "", fmt.Errorf("worktree: ephemeral fast-forward merge failed: %w", err)
		}
	} else {
		if _, err := gitOutWithFlagsAndIdentity(ctx, tmpWT, LocalSafeGitFlags, "cherry-pick", "--", rangeStart+".."+childTip); err != nil {
			conflicted := collectConflictedPaths(ctx, tmpWT, LocalSafeGitFlags)
			_, _ = gitOutWithFlags(ctx, tmpWT, LocalSafeGitFlags, "cherry-pick", "--abort")
			if len(conflicted) > 0 {
				return "", fmt.Errorf("%w (conflicted paths: %s): %v", ErrMergeConflict, strings.Join(conflicted, ", "), err)
			}
			return "", fmt.Errorf("%w: %v", ErrMergeConflict, err)
		}
	}

	newHeadRaw, err := gitOutWithFlags(ctx, tmpWT, LocalSafeGitFlags, "rev-parse", "HEAD")
	if err != nil {
		return "", fmt.Errorf("worktree: read ephemeral merge HEAD: %w", err)
	}
	newHEAD := strings.TrimSpace(newHeadRaw)
	if newHEAD == parentHEAD {
		return parentHEAD, nil
	}

	// Compute exact result diff between parentHEAD and newHEAD (catches any 3-way
	// rename-following paths in addition to preTouched).
	resDiff, err := diffTwoTrees(ctx, parentRoot, parentHEAD, newHEAD)
	if err != nil {
		return "", fmt.Errorf("worktree: diff merge result %s..%s: %w", parentHEAD, newHEAD, err)
	}
	allTouched := unionSortedStrings(preTouched, resDiff.allTouched)

	testHookMu.Lock()
	beforeCAS := testBeforeCASUpdateRefHook
	testHookMu.Unlock()
	if beforeCAS != nil {
		if err := beforeCAS(parentRoot, newHEAD); err != nil {
			return "", err
		}
	}

	// Step 6: Re-verify DirtyPaths immediately before CAS update-ref.
	dirtyNow, unmergedNow, err := DirtyPaths(ctx, parentRoot)
	if err != nil {
		return "", fmt.Errorf("worktree: re-check parent cleanliness before CAS: %w", err)
	}
	if unmergedNow {
		return "", fmt.Errorf("%w: parent worktree %q entered unmerged/in-progress state before merge commit", ErrDirtyBase, parentRoot)
	}
	var exemptedStaged, exemptedUnstaged []string
	if overlap := intersectPathSets(dirtyNow, allTouched); len(overlap) > 0 {
		remaining, exStaged, exUnstaged, filtErr := filterSnapshotExemptOverlap(ctx, parentRoot, parentHEAD, snapshotSHA, snapshotTouched, overlap)
		if filtErr != nil {
			return "", fmt.Errorf("worktree: re-verify snapshot overlap exemption before CAS: %w", filtErr)
		}
		if len(remaining) > 0 {
			return "", &DirtyOverlapError{ParentRoot: parentRoot, Paths: remaining}
		}
		exemptedStaged = exStaged
		exemptedUnstaged = exUnstaged
	}
	exemptedPaths := unionSortedStrings(exemptedStaged, exemptedUnstaged)

	// If any snapshotted parent dirty path was reverted back to parentHEAD (or an
	// untracked snapshotted file was deleted) by the child's commits, include it in
	// materialization so parentRoot matches newHEAD cleanly.
	var removeUntrackedExempt []string
	if len(exemptedPaths) > 0 && snapshotSHA != "" {
		snapToNew, err := diffTwoTrees(ctx, parentRoot, snapshotSHA, newHEAD)
		if err != nil {
			return "", fmt.Errorf("worktree: diff snapshot to merge result %s..%s: %w", snapshotSHA, newHEAD, err)
		}
		exemptSet := toStringSet(exemptedPaths)
		presentSet := toStringSet(resDiff.presentInResult)
		deletedSet := toStringSet(resDiff.deletedInResult)
		for _, p := range snapToNew.presentInResult {
			if _, ok := exemptSet[p]; ok {
				presentSet[p] = struct{}{}
				delete(deletedSet, p)
			}
		}
		for _, p := range snapToNew.deletedInResult {
			if _, ok := exemptSet[p]; ok {
				if _, inPresent := presentSet[p]; !inPresent {
					deletedSet[p] = struct{}{}
					removeUntrackedExempt = append(removeUntrackedExempt, p)
				}
			}
		}
		resDiff.presentInResult = sortedKeys(presentSet)
		resDiff.deletedInResult = sortedKeys(deletedSet)
		sort.Strings(removeUntrackedExempt)
	}

	// Step 7: Compare-and-swap parent ref from parentHEAD -> newHEAD.
	branchLabel := childBranch
	if branchLabel == "" {
		if len(childTip) > 12 {
			branchLabel = childTip[:12]
		} else {
			branchLabel = childTip
		}
	}
	reflogMsg := fmt.Sprintf("nectere: disjoint merge %s", branchLabel)
	if err := casUpdateParentRef(ctx, parentRoot, parentBranch, parentDetached, newHEAD, parentHEAD, reflogMsg); err != nil {
		return "", fmt.Errorf("worktree: CAS update-ref failed: %w", err)
	}

	// Step 8: Materialize ONLY resDiff paths into parentRoot in ARG_MAX-safe batches.
	if matErr := materializeDisjointMerge(ctx, parentRoot, newHEAD, resDiff, removeUntrackedExempt); matErr != nil {
		rbCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rbMsg := fmt.Sprintf("nectere: rollback disjoint merge %s", branchLabel)
		if rbErr := casUpdateParentRef(rbCtx, parentRoot, parentBranch, parentDetached, parentHEAD, newHEAD, rbMsg); rbErr != nil {
			return "", fmt.Errorf("worktree: materialize disjoint merge failed: %w (CAS rollback also failed: %v)", matErr, rbErr)
		}
		// Best-effort restore strictly within resDiff paths (never touching unrelated dirty files;
		// restore exempted snapshot paths preserving both bytes and original staged vs unstaged index state).
		exemptSet := toStringSet(exemptedPaths)
		var rbRemove, rbCheckoutParent []string
		for _, p := range resDiff.addedOnlyResult {
			if _, ok := exemptSet[p]; !ok {
				rbRemove = append(rbRemove, p)
			}
		}
		for _, p := range resDiff.presentInParent {
			if _, ok := exemptSet[p]; !ok {
				rbCheckoutParent = append(rbCheckoutParent, p)
			}
		}
		if len(rbRemove) > 0 {
			for _, chunk := range chunkPathsForArgMax(rbRemove, argMaxBatchCount, argMaxBatchBytes) {
				args := append([]string{"--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--"}, chunk...)
				_, _ = gitOutWithFlags(rbCtx, parentRoot, LocalSafeGitFlags, args...)
			}
			pruneEmptyDirsBeneath(parentRoot, rbRemove)
		}
		if len(rbCheckoutParent) > 0 {
			for _, chunk := range chunkPathsForArgMax(rbCheckoutParent, argMaxBatchCount, argMaxBatchBytes) {
				args := append([]string{"--literal-pathspecs", "checkout", parentHEAD, "--"}, chunk...)
				_, _ = gitOutWithFlags(rbCtx, parentRoot, LocalSafeGitFlags, args...)
			}
		}
		if len(exemptedPaths) > 0 && snapshotSHA != "" {
			restoreExemptedSnapshotPathsOnRollback(rbCtx, parentRoot, parentHEAD, snapshotSHA, exemptedStaged, exemptedUnstaged)
		}
		return "", fmt.Errorf("worktree: materialize disjoint merge failed (rolled back ref to %s): %w", parentHEAD, matErr)
	}

	return newHEAD, nil
}

func casUpdateParentRef(ctx context.Context, parentRoot, parentBranch string, parentDetached bool, newVal, expectedOldVal, msg string) error {
	var args []string
	if parentDetached {
		args = []string{"update-ref", "--no-deref", "-m", msg, "HEAD", newVal, expectedOldVal}
	} else {
		args = []string{"update-ref", "-m", msg, "refs/heads/" + parentBranch, newVal, expectedOldVal}
	}
	_, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, args...)
	return err
}

func materializeDisjointMerge(ctx context.Context, parentRoot, newHEAD string, resDiff diffPathSummary, removeUntrackedExempt []string) error {
	// Remove deleted paths first + prune newly empty dirs so dir->file and file->dir swaps succeed cleanly.
	if len(resDiff.deletedInResult) > 0 {
		for _, chunk := range chunkPathsForArgMax(resDiff.deletedInResult, argMaxBatchCount, argMaxBatchBytes) {
			args := append([]string{"--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--"}, chunk...)
			if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, args...); err != nil {
				return fmt.Errorf("git rm deleted merge paths: %w", err)
			}
		}
		for _, rel := range removeUntrackedExempt {
			full := filepath.Join(parentRoot, filepath.FromSlash(rel))
			if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("remove deleted exempted path %q: %w", rel, err)
			}
		}
		pruneEmptyDirsBeneath(parentRoot, resDiff.deletedInResult)
	}

	testHookMu.Lock()
	beforeCheckout := testBeforeMaterializeCheckoutHook
	testHookMu.Unlock()
	if beforeCheckout != nil {
		if err := beforeCheckout(parentRoot, newHEAD); err != nil {
			return err
		}
	}

	if len(resDiff.presentInResult) > 0 {
		for _, chunk := range chunkPathsForArgMax(resDiff.presentInResult, argMaxBatchCount, argMaxBatchBytes) {
			args := append([]string{"--literal-pathspecs", "checkout", newHEAD, "--"}, chunk...)
			if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, args...); err != nil {
				return fmt.Errorf("git checkout present merge paths: %w", err)
			}
		}
	}
	return nil
}

// detectPrivateSnapshotBase reports whether childBase is an explicitly recorded
// private scoped snapshot commit S (SnapshotParent == S^1, S is an ancestor of
// childTip, S is NOT an ancestor of parentHEAD, and S^1 IS an ancestor of parentHEAD).
func detectPrivateSnapshotBase(ctx context.Context, parentRoot, parentHEAD, childBase, snapshotParent, childTip string) (ok bool, snapshotSHA, snapshotParentSHA string) {
	base := strings.TrimSpace(childBase)
	wantParent := strings.TrimSpace(snapshotParent)
	if base == "" || wantParent == "" || base == wantParent || strings.HasPrefix(base, "-") || strings.HasPrefix(wantParent, "-") {
		return false, "", ""
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", "--is-ancestor", base, childTip); err != nil {
		return false, "", ""
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", "--is-ancestor", base, parentHEAD); err == nil {
		return false, "", ""
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "--quiet", base+"^2"); err == nil {
		return false, "", ""
	}
	parentOut, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "--quiet", base+"^1")
	if err != nil {
		return false, "", ""
	}
	snapParent := strings.TrimSpace(parentOut)
	if snapParent == "" || snapParent != wantParent {
		return false, "", ""
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", "--is-ancestor", snapParent, parentHEAD); err != nil {
		return false, "", ""
	}
	return true, base, snapParent
}

// isSnapshotRedundantOnRef reports whether every path in snapshotTouched already
// has identical tree content/mode on targetRef and snapshotSHA (so cherry-picking
// snapshotSHA onto targetRef would produce an empty commit).
func isSnapshotRedundantOnRef(ctx context.Context, parentRoot, targetRef, snapshotSHA string, snapshotTouched []string) (bool, error) {
	if len(snapshotTouched) == 0 {
		return true, nil
	}
	for _, chunk := range chunkPathsForArgMax(snapshotTouched, argMaxBatchCount, argMaxBatchBytes) {
		args := append([]string{"-c", "diff.relative=false", "--literal-pathspecs", "diff", "--no-renames", "--name-only", "-z", targetRef, snapshotSHA, "--"}, chunk...)
		raw, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, args...)
		if err != nil {
			return false, err
		}
		if len(raw) > 0 {
			return false, nil
		}
	}
	return true, nil
}

// filterSnapshotExemptOverlap partitions overlap into paths that truly conflict
// (remaining) vs. paths that are byte- and mode-identical to the private scoped
// snapshot commit snapshotSHA (split into exemptedStaged vs exemptedUnstaged
// according to whether real .git/index differed from parentHEAD).
func filterSnapshotExemptOverlap(
	ctx context.Context,
	parentRoot, parentHEAD, snapshotSHA string,
	snapshotTouched, overlap []string,
) (remaining, exemptedStaged, exemptedUnstaged []string, err error) {
	if snapshotSHA == "" || len(overlap) == 0 || len(snapshotTouched) == 0 {
		return overlap, nil, nil, nil
	}
	candidates := intersectPathSets(overlap, snapshotTouched)
	if len(candidates) == 0 {
		return overlap, nil, nil, nil
	}
	candSet := toStringSet(candidates)
	remSet := make(map[string]struct{})
	for _, p := range overlap {
		if _, ok := candSet[p]; !ok {
			remSet[p] = struct{}{}
		}
	}

	// Verify working-tree byte & mode identity against snapshotSHA via private temp GIT_INDEX_FILE.
	tmpDir, err := os.MkdirTemp("", "nectere-snap-verify-*")
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create temp snapshot verify dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	tmpIdx := filepath.Join(tmpDir, "index")
	idxEnv := []string{"GIT_INDEX_FILE=" + tmpIdx}

	if _, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, idxEnv, nil, false, "read-tree", snapshotSHA); err != nil {
		return nil, nil, nil, fmt.Errorf("read-tree snapshot %s: %w", snapshotSHA, err)
	}
	var stdinBuf bytes.Buffer
	for _, p := range candidates {
		stdinBuf.WriteString(p)
		stdinBuf.WriteByte(0)
	}
	if _, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, idxEnv, stdinBuf.Bytes(), false, "update-index", "--add", "--remove", "--replace", "-z", "--stdin"); err != nil {
		return nil, nil, nil, fmt.Errorf("update-index snapshot verify: %w", err)
	}
	diffRaw, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, idxEnv, nil, false, "diff-index", "--cached", "--name-only", "-z", snapshotSHA)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("diff-index snapshot verify: %w", err)
	}
	wtDiffers := sortedKeys(parseNulPathSet(diffRaw))

	var wtMatched []string
	for _, p := range candidates {
		differs := false
		for _, d := range wtDiffers {
			if pathsOverlap(p, d) {
				differs = true
				break
			}
		}
		if differs {
			remSet[p] = struct{}{}
		} else {
			wtMatched = append(wtMatched, p)
		}
	}

	// Also verify real .git/index does not hold a third staged version differing from
	// both parentHEAD (unstaged) and snapshotSHA (staged identically to snapshot).
	idxDiffParent := make(map[string]struct{})
	idxDiffSnap := make(map[string]struct{})
	if len(wtMatched) > 0 {
		for _, chunk := range chunkPathsForArgMax(wtMatched, argMaxBatchCount, argMaxBatchBytes) {
			pArgs := append([]string{"-c", "diff.relative=false", "--literal-pathspecs", "diff", "--cached", "--no-renames", "--name-only", "-z", parentHEAD, "--"}, chunk...)
			pRaw, pErr := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, pArgs...)
			if pErr != nil {
				return nil, nil, nil, fmt.Errorf("diff cached vs parentHEAD: %w", pErr)
			}
			for k := range parseNulPathSet(pRaw) {
				idxDiffParent[k] = struct{}{}
			}
			sArgs := append([]string{"-c", "diff.relative=false", "--literal-pathspecs", "diff", "--cached", "--no-renames", "--name-only", "-z", snapshotSHA, "--"}, chunk...)
			sRaw, sErr := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, sArgs...)
			if sErr != nil {
				return nil, nil, nil, fmt.Errorf("diff cached vs snapshot: %w", sErr)
			}
			for k := range parseNulPathSet(sRaw) {
				idxDiffSnap[k] = struct{}{}
			}
		}
	}

	stagedSet := make(map[string]struct{})
	unstagedSet := make(map[string]struct{})
	for _, p := range wtMatched {
		_, diffP := idxDiffParent[p]
		_, diffS := idxDiffSnap[p]
		if diffP && diffS {
			remSet[p] = struct{}{}
		} else if diffP {
			stagedSet[p] = struct{}{}
		} else {
			unstagedSet[p] = struct{}{}
		}
	}
	return sortedKeys(remSet), sortedKeys(stagedSet), sortedKeys(unstagedSet), nil
}

// restoreExemptedSnapshotPathsOnRollback restores exempted snapshot paths after
// a failed Step 8 materialization, preserving both working-tree content/mode
// from snapshotSHA and original staged vs. unstaged/untracked .git/index state.
func restoreExemptedSnapshotPathsOnRollback(ctx context.Context, parentRoot, parentHEAD, snapshotSHA string, exemptedStaged, exemptedUnstaged []string) {
	// Staged exempted paths: checkout from snapshotSHA restores both index and worktree;
	// paths deleted in snapshotSHA are removed from both.
	var stagedPresent, stagedDeleted []string
	for _, p := range exemptedStaged {
		if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "cat-file", "-e", snapshotSHA+":"+p); err == nil {
			stagedPresent = append(stagedPresent, p)
		} else {
			stagedDeleted = append(stagedDeleted, p)
		}
	}
	if len(stagedDeleted) > 0 {
		for _, chunk := range chunkPathsForArgMax(stagedDeleted, argMaxBatchCount, argMaxBatchBytes) {
			args := append([]string{"--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--"}, chunk...)
			_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, args...)
		}
		pruneEmptyDirsBeneath(parentRoot, stagedDeleted)
	}
	if len(stagedPresent) > 0 {
		for _, chunk := range chunkPathsForArgMax(stagedPresent, argMaxBatchCount, argMaxBatchBytes) {
			args := append([]string{"--literal-pathspecs", "checkout", snapshotSHA, "--"}, chunk...)
			_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, args...)
		}
	}

	// Unstaged/untracked exempted paths: restore .git/index to parentHEAD (or unstage
	// if absent in parentHEAD), then write working-tree bytes/mode from snapshotSHA.
	for _, p := range exemptedUnstaged {
		if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "cat-file", "-e", parentHEAD+":"+p); err == nil {
			_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "--literal-pathspecs", "checkout", parentHEAD, "--", p)
		} else {
			_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "--literal-pathspecs", "rm", "--cached", "-f", "--quiet", "--ignore-unmatch", "--", p)
		}
		full := filepath.Join(parentRoot, filepath.FromSlash(p))
		lsOut, lsErr := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, "--literal-pathspecs", "ls-tree", "-z", snapshotSHA, "--", p)
		if lsErr != nil || len(lsOut) == 0 {
			_ = os.Remove(full)
			continue
		}
		blob, bErr := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, "cat-file", "blob", snapshotSHA+":"+p)
		if bErr != nil {
			continue
		}
		modeStr := ""
		if sp := bytes.IndexByte(lsOut, ' '); sp > 0 {
			modeStr = string(lsOut[:sp])
		}
		_ = os.MkdirAll(filepath.Dir(full), 0o755)
		if modeStr == "120000" {
			_ = os.Remove(full)
			_ = os.Symlink(string(blob), full)
		} else {
			perm := os.FileMode(0o644)
			if modeStr == "100755" {
				perm = 0o755
			}
			_ = os.WriteFile(full, blob, perm)
		}
	}
}

func parseNulPathSet(raw []byte) map[string]struct{} {
	out := make(map[string]struct{})
	if len(raw) == 0 {
		return out
	}
	for _, tok := range bytes.Split(raw, []byte{0}) {
		if p := normalizeRelGitPath(string(tok)); p != "" {
			out[p] = struct{}{}
		}
	}
	return out
}

func toStringSet(items []string) map[string]struct{} {
	s := make(map[string]struct{}, len(items))
	for _, item := range items {
		if item != "" {
			s[item] = struct{}{}
		}
	}
	return s
}

// sweepStaleMergeTmpsLocked removes and prunes any orphaned .merge-tmp/<hex>
// detached worktrees belonging to commonDir left behind by an earlier crash.
// Must be called while holding m.repoMutex(commonDir).
func (m *Manager) sweepStaleMergeTmpsLocked(ctx context.Context, parentRoot, commonDir string) {
	if strings.TrimSpace(m.baseDir) == "" {
		return
	}
	mergeTmpRoot := filepath.Join(m.baseDir, ".merge-tmp")
	entries, err := os.ReadDir(mergeTmpRoot)
	if err != nil {
		return
	}
	wtAdminRoot := filepath.Join(cleanAbsPath(commonDir), "worktrees") + string(filepath.Separator)
	prunedAny := false
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		cand := filepath.Join(mergeTmpRoot, ent.Name())
		raw, rErr := os.ReadFile(filepath.Join(cand, ".git"))
		if rErr == nil {
			line := strings.TrimSpace(string(raw))
			if strings.HasPrefix(line, "gitdir:") {
				target := strings.TrimSpace(strings.TrimPrefix(line, "gitdir:"))
				if !filepath.IsAbs(target) {
					target = filepath.Join(cand, target)
				}
				target = cleanAbsPath(target)
				if strings.HasPrefix(target, wtAdminRoot) {
					_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "worktree", "remove", "--force", "--", cand)
					_ = os.RemoveAll(cand)
					prunedAny = true
				}
			}
			continue
		}
		if fi, sErr := ent.Info(); sErr == nil && time.Since(fi.ModTime()) > 5*time.Minute {
			_ = os.RemoveAll(cand)
			prunedAny = true
		}
	}
	if prunedAny {
		_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "worktree", "prune")
		_ = os.Remove(mergeTmpRoot)
	}
}

func (m *Manager) persistMergeMeta(childInfo *Info, commonDir, parentBranch, mergedCommit, childTip string) (*Info, error) {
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

func resolveCherryPickBase(ctx context.Context, parentRoot, parentHEAD, childBaseCommit, childTip string) (string, error) {
	base := strings.TrimSpace(childBaseCommit)
	if strings.HasPrefix(base, "-") {
		base = ""
	}
	if base != "" {
		if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", "--is-ancestor", base, childTip); err != nil {
			base = ""
		}
	}
	if base == "" {
		mb, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", parentHEAD, childTip)
		if err != nil {
			return "", fmt.Errorf("worktree: compute merge-base: %w", err)
		}
		base = strings.TrimSpace(mb)
	}
	return base, nil
}

type diffPathSummary struct {
	allTouched      []string
	presentInResult []string
	deletedInResult []string
	presentInParent []string
	addedOnlyResult []string
}

func parseDiffNameStatusZ(raw []byte) diffPathSummary {
	if len(raw) == 0 {
		return diffPathSummary{}
	}
	tokens := bytes.Split(raw, []byte{0})
	allSet := make(map[string]struct{})
	presentSet := make(map[string]struct{})
	deletedSet := make(map[string]struct{})
	parentSet := make(map[string]struct{})
	addedSet := make(map[string]struct{})

	for i := 0; i < len(tokens); {
		if len(tokens[i]) == 0 {
			i++
			continue
		}
		status := string(tokens[i])
		i++
		code := status[0]
		switch code {
		case 'R', 'C':
			if i+1 >= len(tokens) {
				i = len(tokens)
				continue
			}
			oldP := normalizeRelGitPath(string(tokens[i]))
			newP := normalizeRelGitPath(string(tokens[i+1]))
			i += 2
			if oldP != "" {
				allSet[oldP] = struct{}{}
				if code == 'R' {
					deletedSet[oldP] = struct{}{}
					parentSet[oldP] = struct{}{}
				}
			}
			if newP != "" {
				allSet[newP] = struct{}{}
				presentSet[newP] = struct{}{}
				addedSet[newP] = struct{}{}
			}
		default:
			if i >= len(tokens) {
				continue
			}
			p := normalizeRelGitPath(string(tokens[i]))
			i++
			if p == "" {
				continue
			}
			allSet[p] = struct{}{}
			switch code {
			case 'A':
				presentSet[p] = struct{}{}
				addedSet[p] = struct{}{}
			case 'M', 'T':
				presentSet[p] = struct{}{}
				parentSet[p] = struct{}{}
			case 'D':
				deletedSet[p] = struct{}{}
				parentSet[p] = struct{}{}
			default:
				presentSet[p] = struct{}{}
				parentSet[p] = struct{}{}
			}
		}
	}

	// Chained renames (e.g. a->b, c->a): if a path exists in the destination tree,
	// it must be checked out (not deleted); if it existed in the parent tree,
	// rollback must restore it from parentHEAD (not delete it).
	for p := range presentSet {
		delete(deletedSet, p)
	}
	for p := range parentSet {
		delete(addedSet, p)
	}

	return diffPathSummary{
		allTouched:      sortedKeys(allSet),
		presentInResult: sortedKeys(presentSet),
		deletedInResult: sortedKeys(deletedSet),
		presentInParent: sortedKeys(parentSet),
		addedOnlyResult: sortedKeys(addedSet),
	}
}

func diffTwoTrees(ctx context.Context, repoRoot, fromRef, toRef string) (diffPathSummary, error) {
	raw, err := gitRawOutWithFlags(ctx, repoRoot, LocalSafeGitFlags, nil, nil, false,
		"-c", "diff.relative=false", "diff", "--name-status", "-z", "--find-renames", fromRef, toRef, "--")
	if err != nil {
		return diffPathSummary{}, err
	}
	return parseDiffNameStatusZ(raw), nil
}

func rangeTouchedPaths(ctx context.Context, repoRoot, fromRef, toRef string) ([]string, error) {
	netSummary, err := diffTwoTrees(ctx, repoRoot, fromRef, toRef)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(netSummary.allTouched))
	for _, p := range netSummary.allTouched {
		seen[p] = struct{}{}
	}
	revOut, err := gitOutWithFlags(ctx, repoRoot, LocalSafeGitFlags, "rev-list", "--reverse", fromRef+".."+toRef, "--")
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(revOut, "\n") {
		sha := strings.TrimSpace(line)
		if sha == "" {
			continue
		}
		raw, err := gitRawOutWithFlags(ctx, repoRoot, LocalSafeGitFlags, nil, nil, false,
			"-c", "diff.relative=false", "diff-tree", "--no-commit-id", "--name-status", "-r", "-m", "--first-parent", "--root", "-z", "--find-renames", sha)
		if err != nil {
			return nil, err
		}
		perCommit := parseDiffNameStatusZ(raw)
		for _, p := range perCommit.allTouched {
			seen[p] = struct{}{}
		}
	}
	return sortedKeys(seen), nil
}

func collectConflictedPaths(ctx context.Context, dir string, flags []string) []string {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, false, "diff", "--name-only", "--diff-filter=U", "-z")
	if err != nil || len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	for _, tok := range bytes.Split(raw, []byte{0}) {
		if p := normalizeRelGitPath(string(tok)); p != "" {
			seen[p] = struct{}{}
		}
	}
	return sortedKeys(seen)
}

func chunkPathsForArgMax(paths []string, maxCount, maxBytes int) [][]string {
	if len(paths) == 0 {
		return nil
	}
	if maxCount <= 0 {
		maxCount = argMaxBatchCount
	}
	if maxBytes <= 0 {
		maxBytes = argMaxBatchBytes
	}
	var chunks [][]string
	var cur []string
	curBytes := 0
	for _, p := range paths {
		pLen := len(p) + 1
		if len(cur) > 0 && (len(cur) >= maxCount || curBytes+pLen > maxBytes) {
			chunks = append(chunks, cur)
			cur = nil
			curBytes = 0
		}
		cur = append(cur, p)
		curBytes += pLen
	}
	if len(cur) > 0 {
		chunks = append(chunks, cur)
	}
	return chunks
}

func pruneEmptyDirsBeneath(root string, relPaths []string) {
	absRoot := cleanAbsPath(root)
	if absRoot == "" || len(relPaths) == 0 {
		return
	}
	rootPrefix := absRoot + string(filepath.Separator)
	dirSet := make(map[string]struct{})
	for _, rel := range relPaths {
		norm := normalizeRelGitPath(rel)
		if norm == "" {
			continue
		}
		dir := filepath.Dir(filepath.Join(absRoot, filepath.FromSlash(norm)))
		for strings.HasPrefix(dir, rootPrefix) && dir != absRoot {
			dirSet[dir] = struct{}{}
			next := filepath.Dir(dir)
			if next == dir {
				break
			}
			dir = next
		}
	}
	if len(dirSet) == 0 {
		return
	}
	ordered := make([]string, 0, len(dirSet))
	for d := range dirSet {
		ordered = append(ordered, d)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if len(ordered[i]) != len(ordered[j]) {
			return len(ordered[i]) > len(ordered[j])
		}
		return ordered[i] > ordered[j]
	})
	for _, d := range ordered {
		if !strings.HasPrefix(d, rootPrefix) || d == absRoot {
			continue
		}
		if filepath.Base(d) == ".git" {
			continue
		}
		fi, err := os.Lstat(d)
		if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		entries, err := os.ReadDir(d)
		if err == nil && len(entries) == 0 {
			_ = os.Remove(d)
		}
	}
}

func sortedKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func unionSortedStrings(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, s := range a {
		if s != "" {
			seen[s] = struct{}{}
		}
	}
	for _, s := range b {
		if s != "" {
			seen[s] = struct{}{}
		}
	}
	return sortedKeys(seen)
}

func randomHex(nBytes int) string {
	if nBytes <= 0 {
		nBytes = 12
	}
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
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
	ahead := 0
	var diffStat string
	if trimmedBase != "" {
		if cntStr, err := gitOut(ctx, wtPath, "rev-list", "--count", trimmedBase+"..HEAD", "--"); err == nil {
			if n, err := strconv.Atoi(strings.TrimSpace(cntStr)); err == nil {
				ahead = n
			}
		}
		if includeDiffStat {
			if stat, err := gitOut(ctx, wtPath, "diff", "--stat", trimmedBase, "--"); err == nil {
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
	if strings.TrimSpace(wtPath) == "" {
		return nil, errors.New("worktree: path is required")
	}
	trimmedBase := strings.TrimSpace(baseCommit)
	if strings.HasPrefix(trimmedBase, "-") {
		return nil, fmt.Errorf("worktree: invalid baseCommit %q", baseCommit)
	}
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
		st, inspectErr = m.inspect(ctx, wtPath, trimmedBase, false)
		if inspectErr != nil && !os.IsNotExist(inspectErr) {
			return st, inspectErr
		}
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
				if trimmedBase != "" {
					if stat, err := gitOut(ctx, wtPath, "diff", "--stat", trimmedBase, "--"); err == nil {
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
	absBase := cleanAbsPath(m.baseDir)
	absParent := cleanAbsPath(filepath.Dir(wtPath))
	if absBase == "" || absParent == "" {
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
	return gitOutWithFlagsAndIdentity(ctx, dir, nil, args...)
}

func gitOutWithFlags(ctx context.Context, dir string, flags []string, args ...string) (string, error) {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, false, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func gitOutWithFlagsAndIdentity(ctx context.Context, dir string, flags []string, args ...string) (string, error) {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, true, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func gitRawOutWithFlags(ctx context.Context, dir string, flags []string, extraEnv []string, stdin []byte, identityFallback bool, args ...string) ([]byte, error) {
	fullArgs := make([]string, 0, len(flags)+len(args))
	fullArgs = append(fullArgs, flags...)
	fullArgs = append(fullArgs, args...)

	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Dir = dir

	env := buildGitEnv(ctx, dir, flags, extraEnv, identityFallback)
	cmd.Env = env
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return nil, fmt.Errorf("git %s: %s", strings.Join(args, " "), msg)
	}
	return stdout.Bytes(), nil
}

func buildGitEnv(ctx context.Context, dir string, flags []string, extraEnv []string, identityFallback bool) []string {
	mergedExtra := make([]string, 0, len(extraEnv)+2)
	mergedExtra = append(mergedExtra, "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0")
	mergedExtra = append(mergedExtra, extraEnv...)
	env := activeconv.SanitizedSubprocessEnv(os.Environ(), mergedExtra)

	if identityFallback {
		needName := os.Getenv("GIT_AUTHOR_NAME") == ""
		if needName {
			if out, err := gitOutWithFlags(ctx, dir, flags, "config", "user.name"); err == nil && strings.TrimSpace(out) != "" {
				needName = false
			}
		}
		needEmail := os.Getenv("GIT_AUTHOR_EMAIL") == ""
		if needEmail {
			if out, err := gitOutWithFlags(ctx, dir, flags, "config", "user.email"); err == nil && strings.TrimSpace(out) != "" {
				needEmail = false
			}
		}
		if needName {
			env = append(env, "GIT_AUTHOR_NAME=Nectere")
			if os.Getenv("GIT_COMMITTER_NAME") == "" {
				env = append(env, "GIT_COMMITTER_NAME=Nectere")
			}
		}
		if needEmail {
			env = append(env, "GIT_AUTHOR_EMAIL=nectere@local")
			if os.Getenv("GIT_COMMITTER_EMAIL") == "" {
				env = append(env, "GIT_COMMITTER_EMAIL=nectere@local")
			}
		}
	}
	return env
}

func gitOut(ctx context.Context, dir string, args ...string) (string, error) {
	return gitOutWithFlags(ctx, dir, nil, args...)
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
