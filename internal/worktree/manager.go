// Package worktree manages isolated Git worktrees for parallel Nectere swarm
// coding workers, protecting unmerged edits from silent deletion on teardown.
package worktree

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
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

type mergeTestHook func(parentRoot, newHEAD string) error

var (
	testHookMu                        sync.Mutex
	testBeforeMaterializeCheckoutHook mergeTestHook
	testBeforeCASUpdateRefHook        mergeTestHook
	testBeforeMaterializeCheckoutMap  = make(map[string]mergeTestHook)
	testBeforeCASUpdateRefMap         = make(map[string]mergeTestHook)
)

func setTestHook(m map[string]mergeTestHook, repoRoot string, fn mergeTestHook) {
	key := cleanAbsPath(repoRoot)
	testHookMu.Lock()
	if fn == nil {
		delete(m, key)
	} else {
		m[key] = fn
	}
	testHookMu.Unlock()
}

func runTestHook(m map[string]mergeTestHook, fallback mergeTestHook, parentRoot, newHEAD string) error {
	testHookMu.Lock()
	fn := m[cleanAbsPath(parentRoot)]
	if fn == nil {
		fn = fallback
	}
	testHookMu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(parentRoot, newHEAD)
}

func setTestCASHookForRepo(repoRoot string, fn mergeTestHook) {
	setTestHook(testBeforeCASUpdateRefMap, repoRoot, fn)
}

func setTestCheckoutHookForRepo(repoRoot string, fn mergeTestHook) {
	setTestHook(testBeforeMaterializeCheckoutMap, repoRoot, fn)
}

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

func (m *Manager) ensureRegistry(createIfMissing bool) (*sqliteRegistry, error) {
	if reg := m.fastReg.Load(); reg != nil && m.legacyMigrated.Load() {
		return reg, nil
	}
	dbPath := m.basePath(worktreeDBFileName)
	if dbPath == "" {
		return nil, nil
	}
	jsonPath := m.basePath(metaFileName)

	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	if m.useLegacyFS {
		return nil, nil
	}
	if m.reg == nil {
		if !createIfMissing && !pathExists(jsonPath) && !pathExists(dbPath) {
			return nil, nil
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
	if !m.legacyMigrated.Load() {
		if pathExists(jsonPath) {
			if _, err := m.reg.importLegacyJSON(context.Background(), jsonPath); err != nil {
				return nil, err
			}
		}
		m.legacyMigrated.Store(true)
	}
	m.fastReg.Store(m.reg)
	return m.reg, nil
}

func (m *Manager) loadMetaLocked() (*worktreeMetaFile, error) {
	mf := &worktreeMetaFile{Version: 1, Worktrees: make(map[string]Info)}
	p := m.basePath(metaFileName)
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
	norm := make(map[string]Info, len(mf.Worktrees))
	for k, info := range mf.Worktrees {
		if n, ok := normalizeWorktreeInfo(k, info); ok {
			if _, exists := norm[n.Path]; !exists || k == n.Path {
				norm[n.Path] = n
			}
		}
	}
	mf.Worktrees = norm
	return mf, nil
}

func (m *Manager) saveMetaLocked(mf *worktreeMetaFile) error {
	p := m.basePath(metaFileName)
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
	defer func() {
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, p); err != nil {
		return err
	}
	tmpPath = ""
	return nil
}

func (m *Manager) withLegacyMeta(fn func(*worktreeMetaFile) (dirty bool)) error {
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
	if fn(mf) {
		return m.saveMetaLocked(mf)
	}
	return nil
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
	return m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		mf.Worktrees[key] = info
		return true
	})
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
		return info, gErr == nil && ok
	}
	var info Info
	var ok bool
	_ = m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		info, ok = mf.Worktrees[key]
		return false
	})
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
	return m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		if _, ok := mf.Worktrees[key]; !ok {
			return false
		}
		delete(mf.Worktrees, key)
		return true
	})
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
	var children []string
	_ = m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		for _, info := range mf.Worktrees {
			if info.ParentWorktree != "" && cleanAbsPath(info.ParentWorktree) == key {
				children = append(children, info.Path)
			}
		}
		return false
	})
	return len(children) > 0, children
}

// GetMetadata returns the persisted worktree metadata for wtPath if tracked.
func (m *Manager) GetMetadata(wtPath string) (*Info, bool) {
	info, ok := m.getMeta(wtPath)
	if !ok {
		return nil, false
	}
	return &info, true
}

type worktreeMetaEntry struct {
	info      Info
	updatedAt time.Time
}

func (m *Manager) listAllMeta(ctx context.Context) (map[string]worktreeMetaEntry, error) {
	out := make(map[string]worktreeMetaEntry)
	if m == nil || strings.TrimSpace(m.baseDir) == "" {
		return out, nil
	}
	reg, err := m.ensureRegistry(false)
	if err != nil {
		return nil, err
	}
	if reg != nil {
		err := retrySQLiteBusy(ctx, func() error {
			clear(out)
			rows, qErr := reg.readDB.QueryContext(ctx, "SELECT "+worktreeCols+", updated_at_ns FROM worktrees ORDER BY path ASC")
			if qErr != nil {
				return qErr
			}
			defer rows.Close()
			for rows.Next() {
				var info Info
				var updatedNS int64
				if sErr := rows.Scan(
					&info.Path, &info.RepoRoot, &info.CommonGitDir, &info.URI, &info.Branch, &info.BaseCommit,
					&info.SnapshotParent, &info.ParentWorktree, &info.ParentBranch, &info.MergedIntoBranch,
					&info.MergedCommit, &info.MergedChildTip, &updatedNS,
				); sErr != nil {
					return sErr
				}
				if norm, ok := normalizeWorktreeInfo("", info); ok {
					var updatedAt time.Time
					if updatedNS > 0 {
						updatedAt = time.Unix(0, updatedNS).UTC()
					}
					out[norm.Path] = worktreeMetaEntry{info: norm, updatedAt: updatedAt}
				}
			}
			return rows.Err()
		})
		return out, err
	}
	if err := m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		for k, info := range mf.Worktrees {
			if norm, ok := normalizeWorktreeInfo(k, info); ok {
				out[norm.Path] = worktreeMetaEntry{info: norm}
			}
		}
		return false
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func cleanRepoDirInput(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(s), "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			return u.Path
		}
		return strings.TrimPrefix(s, "file://")
	}
	return s
}

func isHex(s string, lowerOnly bool) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (!lowerOnly && c >= 'A' && c <= 'F')
		if !ok {
			return false
		}
	}
	return len(s) > 0
}

func isGitSHA(s string) bool {
	return (len(s) == 40 || len(s) == 64) && isHex(s, true)
}

func normalizeRelGitPath(raw string) string {
	s := raw
	for strings.HasPrefix(s, "./") {
		s = strings.TrimPrefix(s, "./")
	}
	s = strings.TrimRight(s, "/")
	if s == "." {
		return ""
	}
	return s
}

// sanitizeScopedPattern validates and canonicalizes a relative path pattern
// matching swarm.SanitizePathPattern rules.
func sanitizeScopedPattern(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	switch {
	case s == "":
		return "", errors.New("empty path pattern")
	case strings.ContainsRune(s, '\x00'):
		return "", fmt.Errorf("invalid path pattern %q: contains NUL byte", raw)
	case strings.HasPrefix(strings.ToLower(s), "file://"):
		return "", fmt.Errorf("invalid path pattern %q: URI/absolute paths are forbidden", raw)
	case strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`):
		return "", fmt.Errorf("invalid path pattern %q: absolute paths are forbidden", raw)
	case len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':':
		return "", fmt.Errorf("invalid path pattern %q: drive-qualified absolute paths are forbidden", raw)
	}

	rawSegs := strings.Split(strings.ReplaceAll(s, `\`, "/"), "/")
	segs := make([]string, 0, len(rawSegs))
	for _, seg := range rawSegs {
		if seg == ".." {
			return "", fmt.Errorf("invalid path pattern %q: parent directory traversal ('..') is forbidden", raw)
		}
		if seg != "" && seg != "." {
			segs = append(segs, seg)
		}
	}
	if len(segs) == 0 {
		return ".", nil
	}
	for len(segs) > 0 && (segs[len(segs)-1] == "**" || segs[len(segs)-1] == "*") {
		segs = segs[:len(segs)-1]
	}
	if len(segs) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: wildcard would match entire repository (pass explicit \".\" to scope whole repo)", raw)
	}
	literal := make([]string, 0, len(segs))
	for _, seg := range segs {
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
	for _, raw := range paths {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		canon, err := sanitizeScopedPattern(raw)
		if err != nil {
			return nil, err
		}
		seen[canon] = struct{}{}
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

func pathsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	return a == "." || b == "." || a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// intersectPathSets returns the sorted deduplicated subset of primaryPaths that
// overlap any path in targetPaths.
func intersectPathSets(primaryPaths, targetPaths []string) []string {
	if len(primaryPaths) == 0 || len(targetPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	for _, p := range primaryPaths {
		if p == "" {
			continue
		}
		if slices.ContainsFunc(targetPaths, func(t string) bool { return pathsOverlap(p, t) }) {
			seen[p] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

type fileStatStamp struct {
	mtimeNS int64
	size    int64
}

func statStamp(path string) fileStatStamp {
	st, err := os.Stat(path)
	if err != nil {
		return fileStatStamp{mtimeNS: -1, size: -1}
	}
	return fileStatStamp{mtimeNS: st.ModTime().UnixNano(), size: st.Size()}
}

type repoFPStamp struct {
	headSHA      string
	refsHeads    fileStatStamp
	refsTags     fileStatStamp
	refsRemotes  fileStatStamp
	packedRefs   fileStatStamp
	reftableDir  fileStatStamp
	reftableList fileStatStamp
}

type cachedRepoFPEntry struct {
	stamp       repoFPStamp
	fingerprint string
}

var (
	repoFPCacheMu sync.Mutex
	repoFPCache   = make(map[string]cachedRepoFPEntry)
)

func computeRepoFPStamp(commonDir, headSHA string) repoFPStamp {
	return repoFPStamp{
		headSHA:      headSHA,
		refsHeads:    statStamp(filepath.Join(commonDir, "refs", "heads")),
		refsTags:     statStamp(filepath.Join(commonDir, "refs", "tags")),
		refsRemotes:  statStamp(filepath.Join(commonDir, "refs", "remotes")),
		packedRefs:   statStamp(filepath.Join(commonDir, "packed-refs")),
		reftableDir:  statStamp(filepath.Join(commonDir, "reftable")),
		reftableList: statStamp(filepath.Join(commonDir, "reftable", "tables.list")),
	}
}

func readBranchFromGitDir(ctx context.Context, dir, gitDir string, flags []string) string {
	if gitDir != "" {
		if raw, err := os.ReadFile(filepath.Join(gitDir, "HEAD")); err == nil {
			line := strings.TrimSpace(string(raw))
			if ref, ok := strings.CutPrefix(line, "ref: "); ok {
				if short, ok := strings.CutPrefix(strings.TrimSpace(ref), "refs/heads/"); ok && short != "" && short != ".invalid" {
					return short
				}
			} else if isGitSHA(line) {
				return ""
			}
		}
	}
	if b, err := gitOutWithFlags(ctx, dir, flags, "symbolic-ref", "--quiet", "--short", "HEAD"); err == nil {
		return strings.TrimSpace(b)
	}
	return ""
}

func readWorktreeBranch(ctx context.Context, wtPath string) string {
	if strings.TrimSpace(wtPath) == "" {
		return ""
	}
	return readBranchFromGitDir(ctx, wtPath, resolveGitDirFast(wtPath), LocalSafeGitFlags)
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
	revOut, err := gitOutWithFlags(ctx, d, UntrustedGitFlags, "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir", "--git-dir", "HEAD")
	if err != nil {
		return "", "", "", "", "", fmt.Errorf("worktree: repo identity %q: %w", d, err)
	}
	revLines := strings.Split(revOut, "\n")
	if len(revLines) < 4 {
		return "", "", "", "", "", fmt.Errorf("worktree: unexpected rev-parse output %q", revOut)
	}
	topLevel, commonDir = cleanAbsPath(revLines[0]), cleanAbsPath(revLines[1])
	gitDir, headSHA := cleanAbsPath(revLines[2]), strings.TrimSpace(revLines[3])
	branch = readBranchFromGitDir(ctx, topLevel, gitDir, UntrustedGitFlags)

	fpStamp := computeRepoFPStamp(commonDir, headSHA)
	repoFPCacheMu.Lock()
	if cached, ok := repoFPCache[commonDir]; ok && cached.stamp == fpStamp && cached.fingerprint != "" {
		repoFPCacheMu.Unlock()
		return topLevel, commonDir, branch, headSHA, cached.fingerprint, nil
	}
	repoFPCacheMu.Unlock()

	// Exclude machine-local ephemeral refs so local stashes/notes never poison cross-host fingerprints.
	rootsOut, err := gitOutWithFlags(ctx, topLevel, UntrustedGitFlags,
		"rev-list", "--max-parents=0",
		"--exclude=refs/stash", "--exclude=refs/nectere/*", "--exclude=refs/notes/*", "--exclude=refs/original/*",
		"--all", "HEAD", "--")
	if err != nil {
		return "", "", "", "", "", fmt.Errorf("worktree: list root commits: %w", err)
	}
	seenRoots := make(map[string]struct{})
	for _, line := range strings.Split(rootsOut, "\n") {
		if s := strings.TrimSpace(line); isGitSHA(s) {
			seenRoots[s] = struct{}{}
		}
	}
	if len(seenRoots) == 0 {
		return "", "", "", "", "", fmt.Errorf("worktree: compute repo fingerprint: repository has no commits")
	}
	roots := slices.Sorted(maps.Keys(seenRoots))
	h := sha256.Sum256([]byte("nectere-repo-fp/v1:" + strings.Join(roots, ",")))
	fingerprint = hex.EncodeToString(h[:])

	repoFPCacheMu.Lock()
	if len(repoFPCache) >= 256 {
		clear(repoFPCache)
	}
	repoFPCache[commonDir] = cachedRepoFPEntry{stamp: fpStamp, fingerprint: fingerprint}
	repoFPCacheMu.Unlock()
	return topLevel, commonDir, branch, headSHA, fingerprint, nil
}

// DirtyPaths returns the sorted deduplicated list of repo-relative dirty paths
// and reports whether unmerged index entries or an in-progress git operation are present.
func DirtyPaths(ctx context.Context, repoDir string) (paths []string, hasUnmerged bool, err error) {
	return dirtyPathsWithFlagsKnownGitDir(ctx, repoDir, LocalSafeGitFlags, "")
}

func dirtyPathsWithFlagsKnownGitDir(ctx context.Context, repoDir string, flags []string, knownGitDir string) ([]string, bool, error) {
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
		gitDir := strings.TrimSpace(knownGitDir)
		if gitDir == "" {
			if fastGD := resolveGitDirFast(d); fastGD != "" {
				gitDir = cleanAbsPath(fastGD)
			}
		}
		if gitDir == "" {
			gdOut, gdErr := gitOutWithFlags(ctx, d, flags, "rev-parse", "--path-format=absolute", "--git-dir")
			if gdErr != nil {
				return nil, false, fmt.Errorf("worktree: resolve git dir for in-progress op check: %w", gdErr)
			}
			if gitDir = cleanAbsPath(strings.TrimSpace(gdOut)); gitDir == "" {
				return nil, false, errors.New("worktree: empty git dir from rev-parse")
			}
		}
		hasUnmerged = hasInProgressGitOp(gitDir)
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
		if norm := normalizeRelGitPath(p); norm != "" {
			seen[norm] = struct{}{}
		}
	}
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if len(tok) < 4 || tok[2] != ' ' || (tok[0] == '!' && tok[1] == '!') {
			continue
		}
		x, y := tok[0], tok[1]
		if x == 'U' || y == 'U' || (x == 'A' && y == 'A') || (x == 'D' && y == 'D') {
			hasUnmerged = true
		}
		addPath(string(tok[3:]))
		if (x == 'R' || x == 'C' || y == 'R' || y == 'C') && i+1 < len(tokens) && len(tokens[i+1]) > 0 {
			i++
			addPath(string(tokens[i]))
		}
	}
	return slices.Sorted(maps.Keys(seen)), hasUnmerged
}

func hasInProgressGitOp(gitDir string) bool {
	if gitDir == "" {
		return false
	}
	for _, name := range []string{"MERGE_HEAD", "CHERRY_PICK_HEAD", "REBASE_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply"} {
		if pathExists(filepath.Join(gitDir, name)) {
			return true
		}
	}
	return false
}

// BuildScopedSnapshotCommit constructs a detached snapshot commit rooted at
// baseRef containing ONLY uncommitted working-tree changes matching scopedPaths,
// using a private temporary GIT_INDEX_FILE so the repository's .git/index,
// HEAD, and files outside scopedPaths are never mutated.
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
	baseRef = cmp.Or(strings.TrimSpace(baseRef), "HEAD")
	if strings.HasPrefix(baseRef, "-") {
		return "", nil, fmt.Errorf("worktree: invalid baseRef %q", baseRef)
	}
	message = cmp.Or(strings.TrimSpace(message), "wip(nectere): scoped snapshot")

	revOut, err := gitOutWithFlags(ctx, d, flags, "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-dir", baseRef+"^{commit}", baseRef+"^{tree}")
	if err != nil {
		topOut, topErr := gitOutWithFlags(ctx, d, flags, "rev-parse", "--path-format=absolute", "--show-toplevel")
		if topErr != nil {
			return "", nil, fmt.Errorf("worktree: resolve repo root: %w", topErr)
		}
		if _, refErr := gitOutWithFlags(ctx, cleanAbsPath(topOut), flags, "rev-parse", "--verify", baseRef+"^{commit}"); refErr != nil {
			return "", nil, fmt.Errorf("worktree: resolve baseRef %q: %w", baseRef, refErr)
		}
		return "", nil, fmt.Errorf("worktree: resolve base tree: %w", err)
	}
	revLines := strings.Split(revOut, "\n")
	if len(revLines) < 4 {
		return "", nil, fmt.Errorf("worktree: unexpected rev-parse output %q", revOut)
	}
	topLevel, gitDir := cleanAbsPath(revLines[0]), cleanAbsPath(revLines[1])
	resolvedBaseSHA, baseTreeSHA := strings.TrimSpace(revLines[2]), strings.TrimSpace(revLines[3])
	if len(cleanScoped) == 0 {
		return resolvedBaseSHA, nil, nil
	}

	dirty, hasUnmerged, err := dirtyPathsWithFlagsKnownGitDir(ctx, topLevel, flags, gitDir)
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

	tmpDir, err := os.MkdirTemp("", "nectere-scoped-idx-*")
	if err != nil {
		return "", nil, fmt.Errorf("worktree: create temp index dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	idxEnv := []string{"GIT_INDEX_FILE=" + filepath.Join(tmpDir, "index")}

	if _, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, nil, false, "read-tree", resolvedBaseSHA); err != nil {
		return "", nil, fmt.Errorf("worktree: read-tree into temp index: %w", err)
	}
	if err := batchUpdateScopedTempIndex(ctx, topLevel, flags, idxEnv, dirtyMatched); err != nil {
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

func batchUpdateScopedTempIndex(ctx context.Context, topLevel string, flags, idxEnv, dirtyMatched []string) error {
	type fileEntry struct{ path, mode string }
	var (
		present      []fileEntry
		hashStdin    bytes.Buffer
		indexInfoBuf bytes.Buffer
		useFallback  bool
	)
	const zeroOID = "0000000000000000000000000000000000000000"
	for _, p := range dirtyMatched {
		if p == "" || strings.HasPrefix(p, `"`) || strings.ContainsAny(p, "\n\r\t") {
			useFallback = true
			break
		}
		st, err := os.Lstat(filepath.Join(topLevel, filepath.FromSlash(p)))
		if err != nil {
			if os.IsNotExist(err) {
				fmt.Fprintf(&indexInfoBuf, "0 %s\t%s\n", zeroOID, p)
				continue
			}
			return err
		}
		if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
			useFallback = true
			break
		}
		mode := "100644"
		if st.Mode().Perm()&0o111 != 0 {
			mode = "100755"
		}
		present = append(present, fileEntry{path: p, mode: mode})
		hashStdin.WriteString(p)
		hashStdin.WriteByte('\n')
	}
	if useFallback {
		return updateTempIndexNulStdin(ctx, topLevel, flags, idxEnv, dirtyMatched)
	}
	if len(present) > 0 {
		out, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, hashStdin.Bytes(), false, "hash-object", "-w", "--stdin-paths")
		if err != nil {
			return err
		}
		lines := strings.Split(strings.TrimRight(string(out), "\r\n"), "\n")
		if len(lines) != len(present) {
			return fmt.Errorf("hash-object count mismatch: got %d, want %d", len(lines), len(present))
		}
		for i, ent := range present {
			sha := strings.TrimSpace(lines[i])
			if !isGitSHA(sha) {
				return fmt.Errorf("unexpected hash-object SHA %q for %q", sha, ent.path)
			}
			fmt.Fprintf(&indexInfoBuf, "%s %s\t%s\n", ent.mode, sha, ent.path)
		}
	}
	if indexInfoBuf.Len() == 0 {
		return nil
	}
	_, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, indexInfoBuf.Bytes(), false, "update-index", "--index-info")
	return err
}

func updateTempIndexNulStdin(ctx context.Context, topLevel string, flags, idxEnv, paths []string) error {
	var stdinBuf bytes.Buffer
	for _, p := range paths {
		stdinBuf.WriteString(p)
		stdinBuf.WriteByte(0)
	}
	_, err := gitRawOutWithFlags(ctx, topLevel, flags, idxEnv, stdinBuf.Bytes(), false, "update-index", "--add", "--remove", "--replace", "-z", "--stdin")
	return err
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
	if st, err := os.Stat(d); d == "" || err != nil || !st.IsDir() {
		return ""
	}
	out, err := gitOut(ctx, d, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return ""
	}
	return cleanAbsPath(out)
}

// readGitDirPointer inspects <dir>/.git and returns the resolved gitdir path
// plus whether .git was a gitdir pointer file (as opposed to a .git directory).
func readGitDirPointer(dir string) (gitDir string, isPointerFile bool) {
	dotGit := filepath.Join(dir, ".git")
	st, err := os.Stat(dotGit)
	if err != nil {
		return "", false
	}
	if st.IsDir() {
		return dotGit, false
	}
	raw, err := os.ReadFile(dotGit)
	if err != nil {
		return "", false
	}
	rest, ok := strings.CutPrefix(strings.TrimSpace(string(raw)), "gitdir:")
	if !ok {
		return "", false
	}
	gd := strings.TrimSpace(rest)
	if gd == "" {
		return "", false
	}
	if !filepath.IsAbs(gd) {
		gd = filepath.Join(dir, gd)
	}
	return filepath.Clean(gd), true
}

func resolveGitDirFast(dir string) string {
	gd, _ := readGitDirPointer(dir)
	return gd
}

func isLinkedWorktree(root, commonDir string) bool {
	gd, isFile := readGitDirPointer(root)
	if !isFile || gd == "" {
		return false
	}
	return strings.HasPrefix(cleanAbsPath(gd), filepath.Join(cleanAbsPath(commonDir), "worktrees")+string(filepath.Separator))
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

// MergeChild merges commits from childInfo onto parentWT's current branch
// enforcing a strict clean-parent requirement.
func (m *Manager) MergeChild(ctx context.Context, parentWT string, childInfo *Info) (*Info, error) {
	return m.MergeChildWithOptions(ctx, parentWT, childInfo, MergeOptions{})
}

// MergeChildWithOptions merges commits from childInfo onto parentWT. When
// opts.AllowDisjointDirty is true and parentWT has uncommitted changes that do
// not overlap the child's touched paths, the merge runs in an ephemeral detached
// worktree, atomically updates the parent ref via CAS, and materializes only
// the child's touched paths into parentWT.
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
	if headNow, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "HEAD"); err == nil && headNow != "" {
		parentHEAD = headNow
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
	if childPath != "" && pathExists(childPath) {
		dirtyChild, childUnmerged, err := DirtyPaths(ctx, childPath)
		if err != nil {
			return nil, fmt.Errorf("worktree: check child cleanliness: %w", err)
		}
		if childUnmerged || len(dirtyChild) > 0 {
			return nil, fmt.Errorf("%w: child worktree %q has uncommitted changes", ErrUnmergedChanges, childPath)
		}
	}

	branch := strings.TrimSpace(childInfo.Branch)
	if branch == "" && childPath != "" {
		branch = readWorktreeBranch(ctx, childPath)
	}
	var childTip string
	switch {
	case branch != "":
		if childTip, err = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "refs/heads/"+branch); err != nil {
			return nil, fmt.Errorf("worktree: resolve child branch %q: %w", branch, err)
		}
	case childPath != "":
		if childTip, err = gitOutWithFlags(ctx, childPath, LocalSafeGitFlags, "rev-parse", "HEAD"); err != nil {
			return nil, fmt.Errorf("worktree: resolve child HEAD: %w", err)
		}
	default:
		return nil, errors.New("worktree: childInfo must specify Branch or Path")
	}

	parentBranch := readWorktreeBranch(ctx, parentRoot)
	parentDetached := parentBranch == ""
	displayParentBranch := cmp.Or(parentBranch, "HEAD")

	snapshotParentHint := strings.TrimSpace(childInfo.SnapshotParent)
	if snapshotParentHint == "" && childInfo.Path != "" {
		if meta, ok := m.getMeta(childInfo.Path); ok {
			snapshotParentHint = strings.TrimSpace(meta.SnapshotParent)
		}
	}

	var mergedCommit string
	if len(dirtyParent) == 0 {
		mergedCommit, err = m.mergeChildInPlaceCleanLocked(ctx, parentRoot, parentHEAD, childInfo, snapshotParentHint, childTip)
	} else {
		mergedCommit, err = m.mergeChildDisjointDirtyLocked(ctx, parentRoot, parentBranch, parentDetached, parentHEAD, dirtyParent, childInfo, snapshotParentHint, branch, childTip)
	}
	if err != nil {
		return nil, err
	}
	return m.persistMergeMeta(childInfo, commonDir, displayParentBranch, mergedCommit, childTip)
}

type childMergePlan struct {
	noop            bool
	isFF            bool
	rangeStart      string
	snapshotSHA     string
	snapshotTouched []string
}

func planChildMerge(ctx context.Context, parentRoot, parentHEAD string, childInfo *Info, snapshotParentHint, childTip string, needSnapshotTouched bool) (childMergePlan, error) {
	if childTip == parentHEAD {
		return childMergePlan{noop: true}, nil
	}
	isPrivateSnap, snapshotSHA, snapshotParentSHA := detectPrivateSnapshotBase(ctx, parentRoot, parentHEAD, childInfo.BaseCommit, snapshotParentHint, childTip)
	if (isPrivateSnap && childTip == snapshotSHA) || gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, childTip, parentHEAD) {
		return childMergePlan{noop: true}, nil
	}

	isFF := gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, parentHEAD, childTip)
	plan := childMergePlan{isFF: isFF, snapshotSHA: snapshotSHA}
	if isPrivateSnap && (needSnapshotTouched || !isFF) {
		snapDiff, err := diffTwoTrees(ctx, parentRoot, snapshotParentSHA, snapshotSHA)
		if err != nil {
			return childMergePlan{}, fmt.Errorf("worktree: diff private snapshot %s..%s: %w", snapshotParentSHA, snapshotSHA, err)
		}
		plan.snapshotTouched = snapDiff.allTouched
	}
	if isFF {
		plan.rangeStart = parentHEAD
		return plan, nil
	}

	var base string
	if isPrivateSnap {
		redundant, err := isSnapshotRedundantOnRef(ctx, parentRoot, parentHEAD, snapshotSHA, plan.snapshotTouched)
		if err != nil {
			return childMergePlan{}, fmt.Errorf("worktree: check snapshot redundancy on parentHEAD: %w", err)
		}
		base = snapshotParentSHA
		if redundant {
			base = snapshotSHA
		}
	} else {
		var err error
		if base, err = resolveCherryPickBase(ctx, parentRoot, parentHEAD, childInfo.BaseCommit, childTip); err != nil {
			return childMergePlan{}, err
		}
	}
	cntStr, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-list", "--count", base+".."+childTip, "--")
	if err != nil {
		return childMergePlan{}, fmt.Errorf("worktree: count child commits: %w", err)
	}
	if cnt, _ := strconv.Atoi(cntStr); cnt == 0 {
		return childMergePlan{noop: true}, nil
	}
	plan.rangeStart = base
	return plan, nil
}

func applyChildMergePlan(ctx context.Context, targetWT string, plan childMergePlan, childTip, ffErrPrefix string) (string, error) {
	if plan.isFF {
		if _, err := gitOutWithFlags(ctx, targetWT, LocalSafeGitFlags, "merge", "--ff-only", "--", childTip); err != nil {
			return "", fmt.Errorf("worktree: %s: %w", ffErrPrefix, err)
		}
	} else if _, err := gitOutWithFlagsAndIdentity(ctx, targetWT, LocalSafeGitFlags, "cherry-pick", "--", plan.rangeStart+".."+childTip); err != nil {
		conflicted := collectConflictedPaths(ctx, targetWT, LocalSafeGitFlags)
		_, _ = gitOutWithFlags(ctx, targetWT, LocalSafeGitFlags, "cherry-pick", "--abort")
		if len(conflicted) > 0 {
			return "", fmt.Errorf("%w (conflicted paths: %s): %v", ErrMergeConflict, strings.Join(conflicted, ", "), err)
		}
		return "", fmt.Errorf("%w: %v", ErrMergeConflict, err)
	}
	return gitOutWithFlags(ctx, targetWT, LocalSafeGitFlags, "rev-parse", "HEAD")
}

func (m *Manager) mergeChildInPlaceCleanLocked(ctx context.Context, parentRoot, parentHEAD string, childInfo *Info, snapshotParentHint, childTip string) (string, error) {
	plan, err := planChildMerge(ctx, parentRoot, parentHEAD, childInfo, snapshotParentHint, childTip, false)
	if err != nil || plan.noop {
		return parentHEAD, err
	}
	return applyChildMergePlan(ctx, parentRoot, plan, childTip, "fast-forward merge failed")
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
	plan, err := planChildMerge(ctx, parentRoot, parentHEAD, childInfo, snapshotParentHint, childTip, true)
	if err != nil || plan.noop {
		return parentHEAD, err
	}

	// Step 2 & 3: Verify disjointness over rangeStart..childTip (exempting snapshot-identical dirty paths).
	preTouched, err := rangeTouchedPaths(ctx, parentRoot, plan.rangeStart, childTip)
	if err != nil {
		return "", fmt.Errorf("worktree: compute touched paths for %s..%s: %w", plan.rangeStart, childTip, err)
	}
	if overlap := intersectPathSets(dirtyParent, preTouched); len(overlap) > 0 {
		remaining, _, _, filtErr := filterSnapshotExemptOverlap(ctx, parentRoot, parentHEAD, plan.snapshotSHA, plan.snapshotTouched, overlap)
		if filtErr != nil {
			return "", fmt.Errorf("worktree: verify snapshot overlap exemption: %w", filtErr)
		}
		if len(remaining) > 0 {
			return "", &DirtyOverlapError{ParentRoot: parentRoot, Paths: remaining}
		}
	}

	// Step 4: Create ephemeral detached worktree at parentHEAD under <baseDir>/.merge-tmp/<randHex>.
	mergeTmpRoot := filepath.Join(os.TempDir(), "nectere-merge-tmp")
	if strings.TrimSpace(m.baseDir) != "" {
		mergeTmpRoot = filepath.Join(m.baseDir, ".merge-tmp")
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
	newHEAD, err := applyChildMergePlan(ctx, tmpWT, plan, childTip, "ephemeral fast-forward merge failed")
	if err != nil {
		return "", err
	}
	if newHEAD == parentHEAD {
		return parentHEAD, nil
	}

	resDiff, err := diffTwoTrees(ctx, parentRoot, parentHEAD, newHEAD)
	if err != nil {
		return "", fmt.Errorf("worktree: diff merge result %s..%s: %w", parentHEAD, newHEAD, err)
	}
	allTouched := unionSortedStrings(preTouched, resDiff.allTouched)
	if err := runTestHook(testBeforeCASUpdateRefMap, testBeforeCASUpdateRefHook, parentRoot, newHEAD); err != nil {
		return "", err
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
		remaining, exStaged, exUnstaged, filtErr := filterSnapshotExemptOverlap(ctx, parentRoot, parentHEAD, plan.snapshotSHA, plan.snapshotTouched, overlap)
		if filtErr != nil {
			return "", fmt.Errorf("worktree: re-verify snapshot overlap exemption before CAS: %w", filtErr)
		}
		if len(remaining) > 0 {
			return "", &DirtyOverlapError{ParentRoot: parentRoot, Paths: remaining}
		}
		exemptedStaged, exemptedUnstaged = exStaged, exUnstaged
	}
	exemptedPaths := unionSortedStrings(exemptedStaged, exemptedUnstaged)

	var removeUntrackedExempt []string
	if len(exemptedPaths) > 0 && plan.snapshotSHA != "" {
		if removeUntrackedExempt, err = mergeExemptSnapshotDiff(ctx, parentRoot, plan.snapshotSHA, newHEAD, exemptedPaths, &resDiff); err != nil {
			return "", err
		}
	}

	// Step 7: Compare-and-swap parent ref from parentHEAD -> newHEAD.
	branchLabel := childBranch
	if branchLabel == "" {
		branchLabel = childTip[:min(len(childTip), 12)]
	}
	if err := casUpdateParentRef(ctx, parentRoot, parentBranch, parentDetached, newHEAD, parentHEAD, "nectere: disjoint merge "+branchLabel); err != nil {
		return "", fmt.Errorf("worktree: CAS update-ref failed: %w", err)
	}

	// Step 8: Materialize ONLY resDiff paths into parentRoot in ARG_MAX-safe batches.
	if matErr := materializeDisjointMerge(ctx, parentRoot, newHEAD, resDiff, removeUntrackedExempt); matErr != nil {
		rbCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if rbErr := casUpdateParentRef(rbCtx, parentRoot, parentBranch, parentDetached, parentHEAD, newHEAD, "nectere: rollback disjoint merge "+branchLabel); rbErr != nil {
			return "", fmt.Errorf("worktree: materialize disjoint merge failed: %w (CAS rollback also failed: %v)", matErr, rbErr)
		}
		rollbackMaterializedPaths(rbCtx, parentRoot, parentHEAD, plan.snapshotSHA, resDiff, exemptedPaths, exemptedStaged, exemptedUnstaged)
		return "", fmt.Errorf("worktree: materialize disjoint merge failed (rolled back ref to %s): %w", parentHEAD, matErr)
	}
	return newHEAD, nil
}

func mergeExemptSnapshotDiff(ctx context.Context, parentRoot, snapshotSHA, newHEAD string, exemptedPaths []string, resDiff *diffPathSummary) ([]string, error) {
	snapToNew, err := diffTwoTrees(ctx, parentRoot, snapshotSHA, newHEAD)
	if err != nil {
		return nil, fmt.Errorf("worktree: diff snapshot to merge result %s..%s: %w", snapshotSHA, newHEAD, err)
	}
	exemptSet := toStringSet(exemptedPaths)
	presentSet := toStringSet(resDiff.presentInResult)
	deletedSet := toStringSet(resDiff.deletedInResult)
	var removeUntrackedExempt []string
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
	resDiff.presentInResult = slices.Sorted(maps.Keys(presentSet))
	resDiff.deletedInResult = slices.Sorted(maps.Keys(deletedSet))
	slices.Sort(removeUntrackedExempt)
	return removeUntrackedExempt, nil
}

func rollbackMaterializedPaths(ctx context.Context, parentRoot, parentHEAD, snapshotSHA string, resDiff diffPathSummary, exemptedPaths, exemptedStaged, exemptedUnstaged []string) {
	exemptSet := toStringSet(exemptedPaths)
	filterNonExempt := func(src []string) (out []string) {
		for _, p := range src {
			if _, ok := exemptSet[p]; !ok {
				out = append(out, p)
			}
		}
		return out
	}
	if rbRemove := filterNonExempt(resDiff.addedOnlyResult); len(rbRemove) > 0 {
		_ = gitBatchPaths(ctx, parentRoot, rbRemove, "--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--")
		pruneEmptyDirsBeneath(parentRoot, rbRemove)
	}
	if rbCheckout := filterNonExempt(resDiff.presentInParent); len(rbCheckout) > 0 {
		_ = gitBatchPaths(ctx, parentRoot, rbCheckout, "--literal-pathspecs", "checkout", parentHEAD, "--")
	}
	if len(exemptedPaths) > 0 && snapshotSHA != "" {
		restoreExemptedSnapshotPathsOnRollback(ctx, parentRoot, parentHEAD, snapshotSHA, exemptedStaged, exemptedUnstaged)
	}
}

func casUpdateParentRef(ctx context.Context, parentRoot, parentBranch string, parentDetached bool, newVal, expectedOldVal, msg string) error {
	args := []string{"update-ref", "-m", msg, "refs/heads/" + parentBranch, newVal, expectedOldVal}
	if parentDetached {
		args = []string{"update-ref", "--no-deref", "-m", msg, "HEAD", newVal, expectedOldVal}
	}
	_, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, args...)
	return err
}

func gitBatchPaths(ctx context.Context, dir string, paths []string, prefixArgs ...string) error {
	for _, chunk := range chunkPathsForArgMax(paths, argMaxBatchCount, argMaxBatchBytes) {
		args := append(slices.Clone(prefixArgs), chunk...)
		if _, err := gitOutWithFlags(ctx, dir, LocalSafeGitFlags, args...); err != nil {
			return err
		}
	}
	return nil
}

func materializeDisjointMerge(ctx context.Context, parentRoot, newHEAD string, resDiff diffPathSummary, removeUntrackedExempt []string) error {
	if len(resDiff.deletedInResult) > 0 {
		if err := gitBatchPaths(ctx, parentRoot, resDiff.deletedInResult, "--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--"); err != nil {
			return fmt.Errorf("git rm deleted merge paths: %w", err)
		}
		for _, rel := range removeUntrackedExempt {
			if err := os.Remove(filepath.Join(parentRoot, filepath.FromSlash(rel))); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("remove deleted exempted path %q: %w", rel, err)
			}
		}
		pruneEmptyDirsBeneath(parentRoot, resDiff.deletedInResult)
	}
	if err := runTestHook(testBeforeMaterializeCheckoutMap, testBeforeMaterializeCheckoutHook, parentRoot, newHEAD); err != nil {
		return err
	}
	if len(resDiff.presentInResult) > 0 {
		if err := gitBatchPaths(ctx, parentRoot, resDiff.presentInResult, "--literal-pathspecs", "checkout", newHEAD, "--"); err != nil {
			return fmt.Errorf("git checkout present merge paths: %w", err)
		}
	}
	return nil
}

func detectPrivateSnapshotBase(ctx context.Context, parentRoot, parentHEAD, childBase, snapshotParent, childTip string) (ok bool, snapshotSHA, snapshotParentSHA string) {
	base, wantParent := strings.TrimSpace(childBase), strings.TrimSpace(snapshotParent)
	if base == "" || wantParent == "" || base == wantParent || strings.HasPrefix(base, "-") || strings.HasPrefix(wantParent, "-") {
		return false, "", ""
	}
	if !gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, base, childTip) || gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, base, parentHEAD) {
		return false, "", ""
	}
	if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "--quiet", base+"^2"); err == nil {
		return false, "", ""
	}
	snapParent, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "rev-parse", "--verify", "--quiet", base+"^1")
	if err != nil || snapParent == "" || snapParent != wantParent || !gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, snapParent, parentHEAD) {
		return false, "", ""
	}
	return true, base, snapParent
}

func isSnapshotRedundantOnRef(ctx context.Context, parentRoot, targetRef, snapshotSHA string, snapshotTouched []string) (bool, error) {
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

func diffCachedPathsAgainstRef(ctx context.Context, parentRoot, ref string, paths []string) (map[string]struct{}, error) {
	out := make(map[string]struct{})
	for _, chunk := range chunkPathsForArgMax(paths, argMaxBatchCount, argMaxBatchBytes) {
		args := append([]string{"-c", "diff.relative=false", "--literal-pathspecs", "diff", "--cached", "--no-renames", "--name-only", "-z", ref, "--"}, chunk...)
		raw, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, nil, nil, false, args...)
		if err != nil {
			return nil, err
		}
		maps.Copy(out, parseNulPathSet(raw))
	}
	return out, nil
}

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

	tmpDir, err := os.MkdirTemp("", "nectere-snap-verify-*")
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create temp snapshot verify dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	idxEnv := []string{"GIT_INDEX_FILE=" + filepath.Join(tmpDir, "index")}

	if _, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, idxEnv, nil, false, "read-tree", snapshotSHA); err != nil {
		return nil, nil, nil, fmt.Errorf("read-tree snapshot %s: %w", snapshotSHA, err)
	}
	if err := updateTempIndexNulStdin(ctx, parentRoot, LocalSafeGitFlags, idxEnv, candidates); err != nil {
		return nil, nil, nil, fmt.Errorf("update-index snapshot verify: %w", err)
	}
	diffRaw, err := gitRawOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, idxEnv, nil, false, "diff-index", "--cached", "--name-only", "-z", snapshotSHA)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("diff-index snapshot verify: %w", err)
	}
	wtDiffers := slices.Sorted(maps.Keys(parseNulPathSet(diffRaw)))

	var wtMatched []string
	for _, p := range candidates {
		if slices.ContainsFunc(wtDiffers, func(d string) bool { return pathsOverlap(p, d) }) {
			remSet[p] = struct{}{}
		} else {
			wtMatched = append(wtMatched, p)
		}
	}

	var idxDiffParent, idxDiffSnap map[string]struct{}
	if len(wtMatched) > 0 {
		if idxDiffParent, err = diffCachedPathsAgainstRef(ctx, parentRoot, parentHEAD, wtMatched); err != nil {
			return nil, nil, nil, fmt.Errorf("diff cached vs parentHEAD: %w", err)
		}
		if idxDiffSnap, err = diffCachedPathsAgainstRef(ctx, parentRoot, snapshotSHA, wtMatched); err != nil {
			return nil, nil, nil, fmt.Errorf("diff cached vs snapshot: %w", err)
		}
	}

	stagedSet, unstagedSet := make(map[string]struct{}), make(map[string]struct{})
	for _, p := range wtMatched {
		_, diffP := idxDiffParent[p]
		_, diffS := idxDiffSnap[p]
		switch {
		case diffP && diffS:
			remSet[p] = struct{}{}
		case diffP:
			stagedSet[p] = struct{}{}
		default:
			unstagedSet[p] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(remSet)), slices.Sorted(maps.Keys(stagedSet)), slices.Sorted(maps.Keys(unstagedSet)), nil
}

func restoreExemptedSnapshotPathsOnRollback(ctx context.Context, parentRoot, parentHEAD, snapshotSHA string, exemptedStaged, exemptedUnstaged []string) {
	var stagedPresent, stagedDeleted []string
	for _, p := range exemptedStaged {
		if _, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "cat-file", "-e", snapshotSHA+":"+p); err == nil {
			stagedPresent = append(stagedPresent, p)
		} else {
			stagedDeleted = append(stagedDeleted, p)
		}
	}
	if len(stagedDeleted) > 0 {
		_ = gitBatchPaths(ctx, parentRoot, stagedDeleted, "--literal-pathspecs", "rm", "-f", "--quiet", "--ignore-unmatch", "--")
		pruneEmptyDirsBeneath(parentRoot, stagedDeleted)
	}
	if len(stagedPresent) > 0 {
		_ = gitBatchPaths(ctx, parentRoot, stagedPresent, "--literal-pathspecs", "checkout", snapshotSHA, "--")
	}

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

func (m *Manager) sweepStaleMergeTmpsLocked(ctx context.Context, parentRoot, commonDir string) {
	mergeTmpRoot := m.basePath(".merge-tmp")
	entries, err := os.ReadDir(mergeTmpRoot)
	if mergeTmpRoot == "" || err != nil {
		return
	}
	wtAdminRoot := filepath.Join(cleanAbsPath(commonDir), "worktrees") + string(filepath.Separator)
	prunedAny := false
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		cand := filepath.Join(mergeTmpRoot, ent.Name())
		if pathExists(filepath.Join(cand, ".git")) {
			if gd, isFile := readGitDirPointer(cand); isFile && strings.HasPrefix(cleanAbsPath(gd), wtAdminRoot) {
				_, _ = gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "worktree", "remove", "--force", "--", cand)
				_ = os.RemoveAll(cand)
				prunedAny = true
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
	apply := func(dst *Info) {
		dst.MergedIntoBranch, dst.MergedCommit, dst.MergedChildTip = parentBranch, mergedCommit, childTip
		dst.CommonGitDir = cmp.Or(dst.CommonGitDir, commonDir)
	}
	apply(childInfo)
	if meta, ok := m.getMeta(childInfo.Path); ok {
		apply(&meta)
		if err := m.upsertMeta(meta); err != nil {
			return nil, fmt.Errorf("worktree: persist merge metadata: %w", err)
		}
		return &meta, nil
	}
	if childInfo.Path != "" {
		_ = m.upsertMeta(*childInfo)
	}
	cp := *childInfo
	return &cp, nil
}

func resolveCherryPickBase(ctx context.Context, parentRoot, parentHEAD, childBaseCommit, childTip string) (string, error) {
	base := strings.TrimSpace(childBaseCommit)
	if strings.HasPrefix(base, "-") || (base != "" && !gitIsAncestor(ctx, parentRoot, LocalSafeGitFlags, base, childTip)) {
		base = ""
	}
	if base != "" {
		return base, nil
	}
	mb, err := gitOutWithFlags(ctx, parentRoot, LocalSafeGitFlags, "merge-base", parentHEAD, childTip)
	if err != nil {
		return "", fmt.Errorf("worktree: compute merge-base: %w", err)
	}
	return mb, nil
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
	allSet, presentSet := make(map[string]struct{}), make(map[string]struct{})
	deletedSet, parentSet, addedSet := make(map[string]struct{}), make(map[string]struct{}), make(map[string]struct{})

	for i := 0; i < len(tokens); {
		if len(tokens[i]) == 0 {
			i++
			continue
		}
		code := tokens[i][0]
		i++
		if code == 'R' || code == 'C' {
			if i+1 >= len(tokens) {
				break
			}
			oldP, newP := normalizeRelGitPath(string(tokens[i])), normalizeRelGitPath(string(tokens[i+1]))
			i += 2
			if oldP != "" {
				allSet[oldP] = struct{}{}
				if code == 'R' {
					deletedSet[oldP], parentSet[oldP] = struct{}{}, struct{}{}
				}
			}
			if newP != "" {
				allSet[newP], presentSet[newP], addedSet[newP] = struct{}{}, struct{}{}, struct{}{}
			}
			continue
		}
		if i >= len(tokens) {
			break
		}
		p := normalizeRelGitPath(string(tokens[i]))
		i++
		if p == "" {
			continue
		}
		allSet[p] = struct{}{}
		switch code {
		case 'A':
			presentSet[p], addedSet[p] = struct{}{}, struct{}{}
		case 'D':
			deletedSet[p], parentSet[p] = struct{}{}, struct{}{}
		default:
			presentSet[p], parentSet[p] = struct{}{}, struct{}{}
		}
	}
	for p := range presentSet {
		delete(deletedSet, p)
	}
	for p := range parentSet {
		delete(addedSet, p)
	}
	return diffPathSummary{
		allTouched:      slices.Sorted(maps.Keys(allSet)),
		presentInResult: slices.Sorted(maps.Keys(presentSet)),
		deletedInResult: slices.Sorted(maps.Keys(deletedSet)),
		presentInParent: slices.Sorted(maps.Keys(parentSet)),
		addedOnlyResult: slices.Sorted(maps.Keys(addedSet)),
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
	seen := toStringSet(netSummary.allTouched)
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
		for _, p := range parseDiffNameStatusZ(raw).allTouched {
			seen[p] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

func collectConflictedPaths(ctx context.Context, dir string, flags []string) []string {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, false, "diff", "--name-only", "--diff-filter=U", "-z")
	if err != nil || len(raw) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(parseNulPathSet(raw)))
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
			cur, curBytes = nil, 0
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
		for dir := filepath.Dir(filepath.Join(absRoot, filepath.FromSlash(norm))); strings.HasPrefix(dir, rootPrefix) && dir != absRoot; {
			dirSet[dir] = struct{}{}
			next := filepath.Dir(dir)
			if next == dir {
				break
			}
			dir = next
		}
	}
	ordered := slices.Collect(maps.Keys(dirSet))
	slices.SortFunc(ordered, func(a, b string) int {
		if len(a) != len(b) {
			return cmp.Compare(len(b), len(a))
		}
		return cmp.Compare(b, a)
	})
	for _, d := range ordered {
		if !strings.HasPrefix(d, rootPrefix) || d == absRoot || filepath.Base(d) == ".git" {
			continue
		}
		fi, err := os.Lstat(d)
		if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if entries, err := os.ReadDir(d); err == nil && len(entries) == 0 {
			_ = os.Remove(d)
		}
	}
}

func unionSortedStrings(a, b []string) []string {
	seen := toStringSet(a)
	for _, s := range b {
		if s != "" {
			seen[s] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(seen))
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

// WorktreeEntry describes a worktree discovered under Manager.baseDir and/or
// tracked in Manager's metadata registry.
type WorktreeEntry struct {
	Info       Info      `json:"info"`
	SwarmID    string    `json:"swarm_id,omitempty"`
	MemberName string    `json:"member_name,omitempty"`
	Exists     bool      `json:"exists"`
	Tracked    bool      `json:"tracked"`
	Dirty      bool      `json:"dirty"`
	Merged     bool      `json:"merged"`
	Orphan     bool      `json:"orphan"`
	ModTime    time.Time `json:"mod_time,omitempty"`
	Status     *Status   `json:"status,omitempty"`
	InspectErr string    `json:"inspect_err,omitempty"`
}

// PruneOptions configures dry-run and force behavior for PruneOrphanWorktreesWithOptions.
type PruneOptions struct {
	DryRun bool `json:"dry_run,omitempty"`
	Force  bool `json:"force,omitempty"`
}

// PruneResult summarizes an orphan worktree GC pass.
type PruneResult struct {
	Pruned             []string `json:"pruned,omitempty"`
	SkippedActive      []string `json:"skipped_active,omitempty"`
	SkippedRecent      []string `json:"skipped_recent,omitempty"`
	SkippedDirty       []string `json:"skipped_dirty,omitempty"`
	SkippedUnmerged    []string `json:"skipped_unmerged,omitempty"`
	SkippedHasChildren []string `json:"skipped_has_children,omitempty"`
	SkippedErrors      []string `json:"skipped_errors,omitempty"`
	EmptyDirsRemoved   []string `json:"empty_dirs_removed,omitempty"`
	StaleMetaRemoved   []string `json:"stale_meta_removed,omitempty"`
}

func resolveGitExecDirForInfo(info Info) string {
	if r := strings.TrimSpace(info.RepoRoot); r != "" {
		return r
	}
	if cd := strings.TrimSpace(info.CommonGitDir); cd != "" {
		if filepath.Base(cd) == ".git" {
			return filepath.Dir(cd)
		}
		return cd
	}
	return ""
}

func deriveSwarmMemberFromRel(absBase, wtPath, branch string) (swarmID, memberName string) {
	if absBase != "" && wtPath != "" {
		if rel, err := filepath.Rel(absBase, wtPath); err == nil && rel != "." && !strings.HasPrefix(rel, "..") {
			parts := strings.Split(filepath.ToSlash(rel), "/")
			if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
				return parts[0], parts[1]
			}
		}
	}
	if rest, ok := strings.CutPrefix(branch, "nectere/"); ok {
		if idx := strings.IndexByte(rest, '/'); idx > 0 && idx+1 < len(rest) {
			return rest[:idx], rest[idx+1:]
		}
	}
	return "", ""
}

func (m *Manager) inspectEntry(ctx context.Context, absBase, swarmID, memberName, wtPath string, modTime time.Time, meta *worktreeMetaEntry) WorktreeEntry {
	entry := WorktreeEntry{
		SwarmID:    swarmID,
		MemberName: memberName,
		Exists:     true,
		ModTime:    modTime,
	}
	if meta != nil {
		entry.Tracked = true
		entry.Info = meta.info
	} else {
		entry.Orphan = true
		entry.Info = Info{
			Path:   wtPath,
			URI:    "file://" + wtPath,
			Branch: readWorktreeBranch(ctx, wtPath),
		}
		if cd := resolveCommonGitDirFast(wtPath); cd != "" {
			entry.Info.CommonGitDir = cleanAbsPath(cd)
			if filepath.Base(entry.Info.CommonGitDir) == ".git" {
				entry.Info.RepoRoot = filepath.Dir(entry.Info.CommonGitDir)
			}
		}
	}
	if entry.SwarmID == "" || entry.MemberName == "" {
		s, mem := deriveSwarmMemberFromRel(absBase, wtPath, entry.Info.Branch)
		entry.SwarmID = cmp.Or(entry.SwarmID, s)
		entry.MemberName = cmp.Or(entry.MemberName, mem)
	}

	gitExecDir := resolveGitExecDirForInfo(entry.Info)
	if !pathExists(filepath.Join(wtPath, ".git")) {
		entry.Orphan = true
		if ents, rErr := os.ReadDir(wtPath); rErr == nil && len(ents) == 0 {
			entry.Merged = true
		} else {
			entry.InspectErr = "not a git worktree"
		}
		return entry
	}
	if gitExecDir == "" || !pathExists(gitExecDir) {
		entry.Orphan = true
	}

	st, iErr := m.inspect(ctx, wtPath, entry.Info.BaseCommit, false)
	if iErr != nil {
		entry.InspectErr = iErr.Error()
		return entry
	}
	entry.Status = st
	entry.Dirty = st.Dirty
	if entry.Info.BaseCommit != "" && st.CommitsAhead == 0 {
		entry.Merged = true
	} else if gitExecDir != "" && pathExists(gitExecDir) {
		if wtHead, hErr := gitOut(ctx, wtPath, "rev-parse", "HEAD"); hErr == nil && wtHead != "" {
			entry.Merged = isWorktreeMerged(ctx, gitExecDir, wtHead, entry.Info.BaseCommit, entry.Info, entry.Tracked)
		}
	}
	return entry
}

// ListWorktrees discovers all worktrees under Manager.baseDir and/or tracked in
// Manager's metadata registry, returning their dirty, merged, and orphan status.
func (m *Manager) ListWorktrees(ctx context.Context) ([]WorktreeEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if m == nil || strings.TrimSpace(m.baseDir) == "" {
		return nil, nil
	}
	absBase := cleanAbsPath(m.baseDir)
	metaMap, err := m.listAllMeta(ctx)
	if err != nil {
		return nil, err
	}

	diskSeen := make(map[string]bool)
	var entries []WorktreeEntry

	if baseEnts, rdErr := os.ReadDir(absBase); rdErr == nil {
		for _, swEnt := range baseEnts {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if !swEnt.IsDir() || swEnt.Type()&os.ModeSymlink != 0 || strings.HasPrefix(swEnt.Name(), ".") {
				continue
			}
			swarmDir := filepath.Join(absBase, swEnt.Name())
			subEnts, subErr := os.ReadDir(swarmDir)
			if subErr != nil {
				continue
			}
			for _, memEnt := range subEnts {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if !memEnt.IsDir() || memEnt.Type()&os.ModeSymlink != 0 || strings.HasPrefix(memEnt.Name(), ".") {
					continue
				}
				wtPath := cleanAbsPath(filepath.Join(swarmDir, memEnt.Name()))
				diskSeen[wtPath] = true
				var modTime time.Time
				if fi, fErr := memEnt.Info(); fErr == nil {
					modTime = fi.ModTime()
				}
				var metaPtr *worktreeMetaEntry
				if me, ok := metaMap[wtPath]; ok {
					cp := me
					metaPtr = &cp
				}
				entries = append(entries, m.inspectEntry(ctx, absBase, swEnt.Name(), memEnt.Name(), wtPath, modTime, metaPtr))
			}
		}
	} else if !os.IsNotExist(rdErr) {
		return nil, fmt.Errorf("worktree: read baseDir %q: %w", absBase, rdErr)
	}

	for wtPath, me := range metaMap {
		if diskSeen[wtPath] {
			continue
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if fi, sErr := os.Stat(wtPath); sErr == nil && fi.IsDir() {
			cp := me
			entries = append(entries, m.inspectEntry(ctx, absBase, "", "", wtPath, fi.ModTime(), &cp))
			continue
		}
		swID, memName := deriveSwarmMemberFromRel(absBase, wtPath, me.info.Branch)
		entries = append(entries, WorktreeEntry{
			Info:       me.info,
			SwarmID:    swID,
			MemberName: memName,
			Exists:     false,
			Tracked:    true,
			Orphan:     true,
			ModTime:    me.updatedAt,
		})
	}

	slices.SortFunc(entries, func(a, b WorktreeEntry) int {
		return cmp.Compare(a.Info.Path, b.Info.Path)
	})
	return entries, nil
}

// PruneOrphanWorktrees garbage-collects clean, merged worktrees (and stale metadata
// or empty swarm directories) whose swarm ID is not in activeSwarmIDs and whose
// modification time is at least maxAge old. Dirty and unmerged worktrees are
// always preserved.
func (m *Manager) PruneOrphanWorktrees(ctx context.Context, activeSwarmIDs map[string]bool, maxAge time.Duration) (*PruneResult, error) {
	return m.PruneOrphanWorktreesWithOptions(ctx, activeSwarmIDs, maxAge, PruneOptions{})
}

// PruneOrphanWorktreesWithOptions extends PruneOrphanWorktrees with DryRun and Force options.
func (m *Manager) PruneOrphanWorktreesWithOptions(ctx context.Context, activeSwarmIDs map[string]bool, maxAge time.Duration, opts PruneOptions) (*PruneResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	res := &PruneResult{}
	if m == nil || strings.TrimSpace(m.baseDir) == "" {
		return res, nil
	}
	absBase := cleanAbsPath(m.baseDir)
	entries, err := m.ListWorktrees(ctx)
	if err != nil {
		return res, err
	}

	activeSet := make(map[string]bool, len(activeSwarmIDs)*2)
	for sid, active := range activeSwarmIDs {
		if active && strings.TrimSpace(sid) != "" {
			activeSet[sid] = true
			activeSet[sanitizeSegment(sid)] = true
		}
	}

	now := time.Now()
	var candidates []WorktreeEntry
	for _, entry := range entries {
		if entry.SwarmID != "" && activeSet[entry.SwarmID] {
			res.SkippedActive = append(res.SkippedActive, entry.Info.Path)
			continue
		}
		if maxAge > 0 && !entry.ModTime.IsZero() && now.Sub(entry.ModTime) < maxAge {
			res.SkippedRecent = append(res.SkippedRecent, entry.Info.Path)
			continue
		}
		if entry.Exists && !opts.Force {
			if entry.InspectErr != "" {
				res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
				continue
			}
			if entry.Dirty {
				res.SkippedDirty = append(res.SkippedDirty, entry.Info.Path)
				continue
			}
			if !entry.Merged {
				res.SkippedUnmerged = append(res.SkippedUnmerged, entry.Info.Path)
				continue
			}
		}
		candidates = append(candidates, entry)
	}

	dryRemoved := make(map[string]bool)
	var errs []error
	for len(candidates) > 0 {
		var deferred []WorktreeEntry
		progressed := false
		for _, entry := range candidates {
			hasChildren, childPaths := m.hasChildrenInMeta(entry.Info.Path)
			if opts.DryRun && hasChildren {
				hasChildren = slices.ContainsFunc(childPaths, func(cp string) bool {
					return !dryRemoved[cleanAbsPath(cp)]
				})
			}
			if hasChildren {
				deferred = append(deferred, entry)
				continue
			}
			if !entry.Exists {
				if opts.DryRun {
					dryRemoved[cleanAbsPath(entry.Info.Path)] = true
				} else {
					if delErr := m.deleteMeta(entry.Info.Path); delErr != nil {
						errs = append(errs, delErr)
						res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
						continue
					}
					if gitExecDir := resolveGitExecDirForInfo(entry.Info); gitExecDir != "" && pathExists(gitExecDir) {
						_, _ = gitOut(ctx, gitExecDir, "worktree", "prune")
					}
					m.pruneEmptyParentDir(entry.Info.Path)
				}
				res.StaleMetaRemoved = append(res.StaleMetaRemoved, entry.Info.Path)
				progressed = true
				continue
			}

			if opts.DryRun {
				dryRemoved[cleanAbsPath(entry.Info.Path)] = true
				res.Pruned = append(res.Pruned, entry.Info.Path)
				progressed = true
				continue
			}

			gitExecDir := resolveGitExecDirForInfo(entry.Info)
			if !pathExists(filepath.Join(entry.Info.Path, ".git")) || gitExecDir == "" || !pathExists(gitExecDir) {
				emptyDir := false
				if ents, rErr := os.ReadDir(entry.Info.Path); rErr == nil && len(ents) == 0 {
					emptyDir = true
				}
				if !opts.Force && !emptyDir {
					res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
					continue
				}
				if rmErr := os.RemoveAll(entry.Info.Path); rmErr != nil {
					errs = append(errs, rmErr)
					res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
					continue
				}
				_ = m.deleteMeta(entry.Info.Path)
				m.pruneEmptyParentDir(entry.Info.Path)
				res.Pruned = append(res.Pruned, entry.Info.Path)
				progressed = true
				continue
			}

			_, rmErr := m.Remove(ctx, gitExecDir, entry.Info.Path, entry.Info.BaseCommit, opts.Force)
			if rmErr != nil {
				if errors.Is(rmErr, ErrHasActiveChildren) {
					deferred = append(deferred, entry)
					continue
				}
				errs = append(errs, rmErr)
				res.SkippedErrors = append(res.SkippedErrors, entry.Info.Path)
				continue
			}
			res.Pruned = append(res.Pruned, entry.Info.Path)
			progressed = true
		}
		if !progressed {
			for _, entry := range deferred {
				res.SkippedHasChildren = append(res.SkippedHasChildren, entry.Info.Path)
			}
			break
		}
		candidates = deferred
	}

	if baseEnts, rdErr := os.ReadDir(absBase); rdErr == nil {
		for _, swEnt := range baseEnts {
			if !swEnt.IsDir() || swEnt.Type()&os.ModeSymlink != 0 || strings.HasPrefix(swEnt.Name(), ".") {
				continue
			}
			if activeSet[swEnt.Name()] {
				continue
			}
			swarmDir := filepath.Join(absBase, swEnt.Name())
			if maxAge > 0 {
				if fi, fErr := swEnt.Info(); fErr == nil && now.Sub(fi.ModTime()) < maxAge {
					continue
				}
			}
			if subEnts, sErr := os.ReadDir(swarmDir); sErr == nil {
				wouldBeEmpty := len(subEnts) == 0
				if !wouldBeEmpty && opts.DryRun {
					wouldBeEmpty = !slices.ContainsFunc(subEnts, func(se os.DirEntry) bool {
						return !dryRemoved[cleanAbsPath(filepath.Join(swarmDir, se.Name()))]
					})
				}
				if wouldBeEmpty {
					if opts.DryRun {
						res.EmptyDirsRemoved = append(res.EmptyDirsRemoved, swarmDir)
					} else if cErr := m.CleanupSwarmDir(swEnt.Name()); cErr != nil {
						errs = append(errs, cErr)
					} else if !pathExists(swarmDir) {
						res.EmptyDirsRemoved = append(res.EmptyDirsRemoved, swarmDir)
					}
				}
			}
		}
	}
	return res, errors.Join(errs...)
}

func (m *Manager) pruneEmptyParentDir(wtPath string) {
	absBase, absParent := cleanAbsPath(m.baseDir), cleanAbsPath(filepath.Dir(wtPath))
	if absBase != "" && absParent != "" && filepath.Dir(absParent) == absBase {
		_ = removeDirIfEmpty(absParent)
	}
}

func swarmBranchTag(safeSwarm string) string {
	if idx := strings.LastIndexByte(safeSwarm, '-'); idx >= 0 && idx+1 < len(safeSwarm) {
		if tail := safeSwarm[idx+1:]; len(tail) == 8 && isHex(tail, false) {
			return strings.ToLower(tail)
		}
	}
	if len(safeSwarm) > 8 {
		return safeSwarm[len(safeSwarm)-8:]
	}
	return safeSwarm
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func branchExists(ctx context.Context, repoRoot, branch string) bool {
	refName := "refs/heads/" + branch
	if cd := resolveCommonGitDirFast(repoRoot); cd != "" {
		if _, err := os.Stat(filepath.Join(cd, "reftable")); os.IsNotExist(err) {
			if pathExists(filepath.Join(cd, filepath.FromSlash(refName))) {
				return true
			}
			rawPacked, pErr := os.ReadFile(filepath.Join(cd, "packed-refs"))
			if os.IsNotExist(pErr) || (pErr == nil && !bytes.Contains(rawPacked, []byte(refName))) {
				return false
			}
		}
	}
	_, err := gitOut(ctx, repoRoot, "show-ref", "--verify", "--quiet", refName)
	return err == nil
}

func gitIsAncestor(ctx context.Context, dir string, flags []string, ancestor, descendant string) bool {
	if len(flags) == 0 {
		flags = LocalSafeGitFlags
	}
	if ancestor == "" || descendant == "" || strings.HasPrefix(ancestor, "-") || strings.HasPrefix(descendant, "-") {
		return false
	}
	_, err := gitOutWithFlags(ctx, dir, flags, "merge-base", "--is-ancestor", "--", ancestor, descendant)
	return err == nil
}

func gitOut(ctx context.Context, dir string, args ...string) (string, error) {
	return gitOutWithFlags(ctx, dir, LocalSafeGitFlags, args...)
}

func gitOutWithFlags(ctx context.Context, dir string, flags []string, args ...string) (string, error) {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, false, args...)
	return strings.TrimSpace(string(raw)), err
}

func gitOutWithFlagsAndIdentity(ctx context.Context, dir string, flags []string, args ...string) (string, error) {
	raw, err := gitRawOutWithFlags(ctx, dir, flags, nil, nil, true, args...)
	return strings.TrimSpace(string(raw)), err
}

var (
	gitBinOnce sync.Once
	gitBinPath = "git"
)

func resolvedGitBin() string {
	gitBinOnce.Do(func() {
		if p, err := exec.LookPath("git"); err == nil && p != "" {
			gitBinPath = p
		}
	})
	return gitBinPath
}

func gitRawOutWithFlags(ctx context.Context, dir string, flags, extraEnv []string, stdin []byte, identityFallback bool, args ...string) ([]byte, error) {
	fullArgs := append(slices.Clone(flags), args...)
	cmd := exec.CommandContext(ctx, resolvedGitBin(), fullArgs...)
	cmd.Dir = dir
	cmd.Env = buildGitEnv(ctx, dir, flags, extraEnv, identityFallback)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		msg := cmp.Or(strings.TrimSpace(stderr.String()), err.Error())
		return nil, fmt.Errorf("git %s: %s", strings.Join(args, " "), msg)
	}
	return stdout.Bytes(), nil
}

type gitIdentityKey struct{ dir, home, globalCfg string }

type cachedGitIdentity struct {
	repoCfg, homeCfg, xdgCfg, globalCfg fileStatStamp
	needName, needEmail                 bool
}

var (
	gitIdentityCacheMu sync.Mutex
	gitIdentityCache   = make(map[gitIdentityKey]cachedGitIdentity)
)

func resolveCommonGitDirFast(dir string) string {
	gd := resolveGitDirFast(dir)
	if gd == "" {
		return ""
	}
	if commonRaw, err := os.ReadFile(filepath.Join(gd, "commondir")); err == nil {
		cd := strings.TrimSpace(string(commonRaw))
		if !filepath.IsAbs(cd) {
			cd = filepath.Join(gd, cd)
		}
		return filepath.Clean(cd)
	}
	return gd
}

func resolveGitIdentityNeeded(ctx context.Context, dir string, flags []string) (needName, needEmail bool) {
	cleanDir := cleanAbsPath(dir)
	home, globalCfg := os.Getenv("HOME"), os.Getenv("GIT_CONFIG_GLOBAL")
	key := gitIdentityKey{dir: cleanDir, home: home, globalCfg: globalCfg}

	var repoCfgPath string
	if cd := resolveCommonGitDirFast(cleanDir); cd != "" {
		repoCfgPath = filepath.Join(cd, "config")
	}
	repoSt := statStamp(repoCfgPath)
	var homeSt, xdgSt, globalSt fileStatStamp
	if home != "" {
		homeSt = statStamp(filepath.Join(home, ".gitconfig"))
		xdgSt = statStamp(filepath.Join(home, ".config", "git", "config"))
	}
	if globalCfg != "" {
		globalSt = statStamp(globalCfg)
	}

	gitIdentityCacheMu.Lock()
	if c, ok := gitIdentityCache[key]; ok && c.repoCfg == repoSt && c.homeCfg == homeSt && c.xdgCfg == xdgSt && c.globalCfg == globalSt {
		gitIdentityCacheMu.Unlock()
		return c.needName, c.needEmail
	}
	gitIdentityCacheMu.Unlock()

	needName, needEmail = true, true
	if out, err := gitOutWithFlags(ctx, dir, flags, "config", "--get-regexp", `^user\.(name|email)$`); err == nil || out != "" {
		for _, line := range strings.Split(out, "\n") {
			line = strings.TrimSpace(line)
			if v, ok := strings.CutPrefix(line, "user.name "); ok && strings.TrimSpace(v) != "" {
				needName = false
			} else if v, ok := strings.CutPrefix(line, "user.email "); ok && strings.TrimSpace(v) != "" {
				needEmail = false
			}
		}
	}

	gitIdentityCacheMu.Lock()
	if len(gitIdentityCache) >= 256 {
		clear(gitIdentityCache)
	}
	gitIdentityCache[key] = cachedGitIdentity{repoCfg: repoSt, homeCfg: homeSt, xdgCfg: xdgSt, globalCfg: globalSt, needName: needName, needEmail: needEmail}
	gitIdentityCacheMu.Unlock()
	return needName, needEmail
}

func buildGitEnv(ctx context.Context, dir string, flags, extraEnv []string, identityFallback bool) []string {
	mergedExtra := append([]string{"GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0"}, extraEnv...)
	env := activeconv.SanitizedSubprocessEnv(os.Environ(), mergedExtra)
	if !identityFallback {
		return env
	}
	needName, needEmail := os.Getenv("GIT_AUTHOR_NAME") == "", os.Getenv("GIT_AUTHOR_EMAIL") == ""
	if needName || needEmail {
		cfgName, cfgEmail := resolveGitIdentityNeeded(ctx, dir, flags)
		needName, needEmail = needName && cfgName, needEmail && cfgEmail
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
	return env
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
	return cmp.Or(strings.Trim(b.String(), "-"), "wt")
}
