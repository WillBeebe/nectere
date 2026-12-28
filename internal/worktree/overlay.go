package worktree

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// BackendAuto probes live fuse-overlayfs support at runtime and falls back to git worktree.
	BackendAuto = "auto"
	// BackendOverlay requires fuse-overlayfs (failing closed if unavailable).
	BackendOverlay = "overlay"
	// BackendWorktree forces classic git worktree checkouts (instant kill switch).
	BackendWorktree = "worktree"

	// EnvWorktreeBackend selects the workspace provisioning backend: auto (default) | overlay | worktree.
	EnvWorktreeBackend = "NECTERE_WORKTREE_BACKEND"
	// EnvFuseOverlayFSBin overrides the fuse-overlayfs executable path (primarily for testing/custom installs).
	EnvFuseOverlayFSBin = "NECTERE_FUSE_OVERLAYFS_BIN"
	// EnvFusermountBin overrides the fusermount3/fusermount executable path.
	EnvFusermountBin = "NECTERE_FUSERMOUNT_BIN"
	// EnvOverlayBaseCacheMaxBases sets max cached immutable commit bases per repoFP (default 6).
	EnvOverlayBaseCacheMaxBases = "NECTERE_OVERLAY_BASE_CACHE_MAX_BASES"
	// EnvOverlayBaseCacheTTLSec sets idle TTL in seconds for unreferenced base checkouts (default 1800).
	EnvOverlayBaseCacheTTLSec = "NECTERE_OVERLAY_BASE_CACHE_TTL_SEC"

	// OverlaySidecarFilename stores crash-recovery metadata alongside upper/work/merged.
	OverlaySidecarFilename = ".nectere-overlay.json"

	defaultOverlayProbeTTL        = 5 * time.Minute
	defaultOverlayBaseMaxPerRepo  = 6
	defaultOverlayBaseTTL         = 30 * time.Minute
	defaultOverlayUnmountTimeout  = 5 * time.Second
	defaultOverlayMountTimeout    = 10 * time.Second
	defaultOverlayGitSetupTimeout = 30 * time.Second
)

var (
	// ErrOverlayUnsupported is returned when fuse-overlayfs cannot mount on this host.
	ErrOverlayUnsupported = errors.New("worktree: fuse-overlayfs overlay backend is not supported on this host")
)

// NormalizeBackendMode normalizes a requested workspace backend mode.
func NormalizeBackendMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case BackendOverlay, "fuse", "fuse-overlayfs", "fuse_overlayfs":
		return BackendOverlay
	case BackendWorktree, "git", "git-worktree", "git_worktree":
		return BackendWorktree
	default:
		return BackendAuto
	}
}

// ResolveBackendMode returns the active backend mode from NECTERE_WORKTREE_BACKEND (default: auto).
func ResolveBackendMode() string {
	return NormalizeBackendMode(os.Getenv(EnvWorktreeBackend))
}

// OverlayProbeResult summarizes whether live unprivileged fuse-overlayfs mounts work on this host.
type OverlayProbeResult struct {
	Supported         bool      `json:"supported"`
	FuseOverlayFSPath string    `json:"fuse_overlayfs_path,omitempty"`
	FusermountPath    string    `json:"fusermount_path,omitempty"`
	Reason            string    `json:"reason,omitempty"`
	CheckedAt         time.Time `json:"checked_at"`
}

type cachedOverlayProbe struct {
	mu      sync.Mutex
	envKey  string
	result  OverlayProbeResult
	hasVal  bool
	pending chan struct{}
}

var overlayProbeState cachedOverlayProbe

// ResetOverlayProbeCache clears the cached live probe result (intended for tests).
func ResetOverlayProbeCache() {
	overlayProbeState.mu.Lock()
	overlayProbeState.hasVal = false
	overlayProbeState.envKey = ""
	overlayProbeState.result = OverlayProbeResult{}
	overlayProbeState.mu.Unlock()
}

func currentOverlayProbeEnvKey() string {
	return strings.TrimSpace(os.Getenv(EnvFuseOverlayFSBin)) + "\x00" + strings.TrimSpace(os.Getenv(EnvFusermountBin))
}

// ProbeOverlaySupport runs a cached, single-flight live mount+CoW+unmount probe to verify
// fuse-overlayfs actually works inside the current host/sandbox environment.
func ProbeOverlaySupport(ctx context.Context) OverlayProbeResult {
	if ctx == nil {
		ctx = context.Background()
	}
	envKey := currentOverlayProbeEnvKey()
	for {
		overlayProbeState.mu.Lock()
		if overlayProbeState.hasVal && overlayProbeState.envKey == envKey && time.Since(overlayProbeState.result.CheckedAt) < defaultOverlayProbeTTL {
			res := overlayProbeState.result
			overlayProbeState.mu.Unlock()
			return res
		}
		if overlayProbeState.pending != nil {
			ch := overlayProbeState.pending
			overlayProbeState.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return OverlayProbeResult{Supported: false, Reason: "probe_canceled", CheckedAt: time.Now().UTC()}
			}
		}
		ch := make(chan struct{})
		overlayProbeState.pending = ch
		overlayProbeState.mu.Unlock()

		probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		res := probeOverlayLive(probeCtx)
		cancel()
		res.CheckedAt = time.Now().UTC()

		overlayProbeState.mu.Lock()
		// Only cache if env did not change while probing and context wasn't canceled mid-probe.
		if currentOverlayProbeEnvKey() == envKey && ctx.Err() == nil {
			overlayProbeState.result = res
			overlayProbeState.envKey = envKey
			overlayProbeState.hasVal = true
		}
		close(ch)
		overlayProbeState.pending = nil
		overlayProbeState.mu.Unlock()
		return res
	}
}

// OverlayMountSpec describes one fuse-overlayfs mountpoint.
type OverlayMountSpec struct {
	LowerDir  string
	UpperDir  string
	WorkDir   string
	MergedDir string
}

// OverlaySidecarMeta persists crash-recovery mount metadata in <slotDir>/.nectere-overlay.json.
type OverlaySidecarMeta struct {
	Backend     string    `json:"backend"`
	SlotDir     string    `json:"slot_dir"`
	MergedDir   string    `json:"merged_dir"`
	LowerDir    string    `json:"lower_dir"`
	UpperDir    string    `json:"upper_dir"`
	WorkDir     string    `json:"work_dir"`
	BaseRepoDir string    `json:"base_repo_dir,omitempty"`
	CommitSHA   string    `json:"commit_sha,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// MountedOverlay represents an active fuse.fuse-overlayfs entry parsed from /proc/self/mountinfo.
type MountedOverlay struct {
	MountPoint string
	FSType     string
}

// OverlaySweepResult summarizes mounts and orphaned slot directories cleaned by SweepOrphanOverlays.
type OverlaySweepResult struct {
	Unmounted     []string
	RemovedSlots  []string
	SkippedActive []string
	Errors        []string
}

func validateOverlayOptionPath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("worktree/overlay: path is empty")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return "", fmt.Errorf("worktree/overlay: abs path %q: %w", raw, err)
	}
	abs = filepath.Clean(abs)
	if strings.ContainsAny(abs, ",:\n\r\x00") {
		return "", fmt.Errorf("worktree/overlay: path %q contains forbidden overlay option character", abs)
	}
	return abs, nil
}

// WriteOverlaySidecar atomically writes crash-recovery metadata to <slotDir>/.nectere-overlay.json.
func WriteOverlaySidecar(slotDir string, meta OverlaySidecarMeta) error {
	if strings.TrimSpace(slotDir) == "" {
		return errors.New("worktree/overlay: slotDir is required")
	}
	if meta.Backend == "" {
		meta.Backend = BackendOverlay
	}
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = time.Now().UTC()
	}
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	dst := filepath.Join(slotDir, OverlaySidecarFilename)
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

// ReadOverlaySidecar reads crash-recovery metadata from <slotDir>/.nectere-overlay.json if present.
func ReadOverlaySidecar(slotDir string) (OverlaySidecarMeta, bool) {
	raw, err := os.ReadFile(filepath.Join(strings.TrimSpace(slotDir), OverlaySidecarFilename))
	if err != nil {
		return OverlaySidecarMeta{}, false
	}
	var meta OverlaySidecarMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return OverlaySidecarMeta{}, false
	}
	return meta, true
}

// OverlayBaseCacheStats reports hit/miss/eviction metrics for OverlayBaseCache.
type OverlayBaseCacheStats struct {
	Hits        int64
	Misses      int64
	Evictions   int64
	CachedBases int
	ActiveRefs  int
}

type overlayBaseKey struct {
	repoFP    string
	commitSHA string
}

type overlayBaseEntry struct {
	key        overlayBaseKey
	dir        string
	refCount   int
	lastUsedAt time.Time
}

type overlayBaseBuild struct {
	done chan struct{}
	dir  string
	err  error
}

// OverlayBaseCache maintains immutable, read-only per-(repoFP, commitSHA) base working trees
// shared as fuse-overlayfs lowerdirs across up to 64+ concurrent workers and verifiers.
type OverlayBaseCache struct {
	rootDir        string
	maxBasesPerRep int
	idleTTL        time.Duration

	mu       sync.Mutex
	entries  map[overlayBaseKey]*overlayBaseEntry
	inFlight map[overlayBaseKey]*overlayBaseBuild

	hits      atomic.Int64
	misses    atomic.Int64
	evictions atomic.Int64
}

// NewOverlayBaseCache initializes an immutable lowerdir cache rooted at rootDir.
func NewOverlayBaseCache(rootDir string) *OverlayBaseCache {
	maxBases := defaultOverlayBaseMaxPerRepo
	if raw := strings.TrimSpace(os.Getenv(EnvOverlayBaseCacheMaxBases)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			maxBases = n
		}
	}
	ttl := defaultOverlayBaseTTL
	if raw := strings.TrimSpace(os.Getenv(EnvOverlayBaseCacheTTLSec)); raw != "" {
		if sec, err := strconv.Atoi(raw); err == nil && sec > 0 {
			ttl = time.Duration(sec) * time.Second
		}
	}
	return &OverlayBaseCache{
		rootDir:        filepath.Clean(strings.TrimSpace(rootDir)),
		maxBasesPerRep: maxBases,
		idleTTL:        ttl,
		entries:        make(map[overlayBaseKey]*overlayBaseEntry),
		inFlight:       make(map[overlayBaseKey]*overlayBaseBuild),
	}
}

// RootDir returns the cache root directory.
func (c *OverlayBaseCache) RootDir() string {
	if c == nil {
		return ""
	}
	return c.rootDir
}

// Stats returns a point-in-time snapshot of base cache hits, misses, and refcounts.
func (c *OverlayBaseCache) Stats() OverlayBaseCacheStats {
	if c == nil {
		return OverlayBaseCacheStats{}
	}
	c.mu.Lock()
	cached := len(c.entries)
	refs := 0
	for _, e := range c.entries {
		refs += e.refCount
	}
	c.mu.Unlock()
	return OverlayBaseCacheStats{
		Hits:        c.hits.Load(),
		Misses:      c.misses.Load(),
		Evictions:   c.evictions.Load(),
		CachedBases: cached,
		ActiveRefs:  refs,
	}
}

func sanitizeOverlayToken(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "default"
	}
	var b strings.Builder
	for _, r := range trimmed {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), ".")
	if out == "" {
		return "default"
	}
	if len(out) > 64 {
		out = out[:64]
	}
	return out
}

func randomHexBytes(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b)
}

// EnsureBase returns an immutable, read-only directory containing the exact working tree of
// commitSHA from repoDir (with NO .git entry inside) plus an idempotent release function.
// Concurrent callers for the same (repoFP, commitSHA) coalesce via single-flight so the
// checkout is materialized only once.
func (c *OverlayBaseCache) EnsureBase(
	ctx context.Context,
	repoDir, repoFP, commitSHA string,
	gitFlags []string,
	allowSymlinks bool,
) (baseDir string, release func(), err error) {
	if c == nil || c.rootDir == "" {
		return "", nil, errors.New("worktree/overlay: base cache is not initialized")
	}
	sha := strings.TrimSpace(commitSHA)
	if !isGitSHA(sha) {
		return "", nil, fmt.Errorf("worktree/overlay: invalid commit SHA %q", commitSHA)
	}
	safeFP := sanitizeOverlayToken(repoFP)
	if safeFP == "default" {
		sum := sha256.Sum256([]byte(cleanAbsPath(repoDir)))
		safeFP = hex.EncodeToString(sum[:12])
	}
	key := overlayBaseKey{repoFP: safeFP, commitSHA: sha}
	targetDir := filepath.Join(c.rootDir, safeFP, sha)

	for {
		c.mu.Lock()
		if ent, ok := c.entries[key]; ok {
			if st, statErr := os.Stat(ent.dir); statErr == nil && st.IsDir() {
				ent.refCount++
				ent.lastUsedAt = time.Now().UTC()
				c.hits.Add(1)
				c.mu.Unlock()
				return ent.dir, c.makeRelease(key), nil
			}
			delete(c.entries, key)
		}
		if inflight, ok := c.inFlight[key]; ok {
			c.mu.Unlock()
			select {
			case <-inflight.done:
				if inflight.err != nil {
					return "", nil, inflight.err
				}
				continue
			case <-ctx.Done():
				return "", nil, ctx.Err()
			}
		}
		// Check if a sealed base directory already exists on disk from a prior process.
		if st, statErr := os.Stat(targetDir); statErr == nil && st.IsDir() {
			if _, sealErr := os.Stat(filepath.Join(filepath.Dir(targetDir), "."+sha+".ready")); sealErr == nil {
				ent := &overlayBaseEntry{key: key, dir: targetDir, refCount: 1, lastUsedAt: time.Now().UTC()}
				c.entries[key] = ent
				c.hits.Add(1)
				c.mu.Unlock()
				return ent.dir, c.makeRelease(key), nil
			}
		}

		build := &overlayBaseBuild{done: make(chan struct{})}
		c.inFlight[key] = build
		c.misses.Add(1)
		c.mu.Unlock()

		dir, bErr := materializeImmutableBaseTree(ctx, repoDir, sha, targetDir, gitFlags, allowSymlinks)

		c.mu.Lock()
		build.dir = dir
		build.err = bErr
		delete(c.inFlight, key)
		if bErr == nil {
			ent := &overlayBaseEntry{key: key, dir: dir, refCount: 1, lastUsedAt: time.Now().UTC()}
			c.entries[key] = ent
		}
		close(build.done)
		c.mu.Unlock()

		if bErr != nil {
			return "", nil, bErr
		}
		return dir, c.makeRelease(key), nil
	}
}

func (c *OverlayBaseCache) makeRelease(key overlayBaseKey) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			if ent, ok := c.entries[key]; ok {
				if ent.refCount > 0 {
					ent.refCount--
				}
				ent.lastUsedAt = time.Now().UTC()
			}
			evictDirs := c.collectEvictionsLocked(key.repoFP, false)
			c.mu.Unlock()
			for _, d := range evictDirs {
				removeImmutableBaseDir(d)
			}
		})
	}
}

// DrainUnused evicts all currently unreferenced (refCount == 0) base trees from disk.
func (c *OverlayBaseCache) DrainUnused() {
	if c == nil {
		return
	}
	c.mu.Lock()
	evictDirs := c.collectEvictionsLocked("", true)
	c.mu.Unlock()
	for _, d := range evictDirs {
		removeImmutableBaseDir(d)
	}
}

func (c *OverlayBaseCache) collectEvictionsLocked(repoFP string, drainAll bool) []string {
	now := time.Now().UTC()
	var victims []string

	byRepo := make(map[string][]*overlayBaseEntry)
	for _, ent := range c.entries {
		if repoFP != "" && ent.key.repoFP != repoFP {
			continue
		}
		if ent.refCount > 0 {
			continue
		}
		if drainAll || (c.idleTTL > 0 && now.Sub(ent.lastUsedAt) > c.idleTTL) {
			delete(c.entries, ent.key)
			victims = append(victims, ent.dir)
			c.evictions.Add(1)
			continue
		}
		byRepo[ent.key.repoFP] = append(byRepo[ent.key.repoFP], ent)
	}
	if !drainAll && c.maxBasesPerRep > 0 {
		for fp, list := range byRepo {
			activeInRepo := 0
			for _, ent := range c.entries {
				if ent.key.repoFP == fp && ent.refCount > 0 {
					activeInRepo++
				}
			}
			allowedIdle := c.maxBasesPerRep - activeInRepo
			if allowedIdle < 0 {
				allowedIdle = 0
			}
			if len(list) <= allowedIdle {
				continue
			}
			sort.Slice(list, func(i, j int) bool {
				return list[i].lastUsedAt.Before(list[j].lastUsedAt)
			})
			dropCount := len(list) - allowedIdle
			for i := 0; i < dropCount; i++ {
				delete(c.entries, list[i].key)
				victims = append(victims, list[i].dir)
				c.evictions.Add(1)
			}
		}
	}
	return victims
}

func removeImmutableBaseDir(baseDir string) {
	if strings.TrimSpace(baseDir) == "" {
		return
	}
	sha := filepath.Base(baseDir)
	_ = os.Remove(filepath.Join(filepath.Dir(baseDir), "."+sha+".ready"))
	makeTreeWritable(baseDir)
	_ = os.RemoveAll(baseDir)
	_ = os.Remove(filepath.Dir(baseDir))
}

func makeTreeWritable(root string) {
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil || info == nil {
			return nil
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		if info.IsDir() {
			_ = os.Chmod(p, info.Mode().Perm()|0o700)
		} else {
			_ = os.Chmod(p, info.Mode().Perm()|0o600)
		}
		return nil
	})
}

// materializeImmutableBaseTree extracts commitSHA from repoDir into targetDir using lock-free
// `git archive --format=tar`, strips any .git entry, seals files/dirs read-only, and atomically
// renames into place with a .<sha>.ready sentinel.
func materializeImmutableBaseTree(
	ctx context.Context,
	repoDir, commitSHA, targetDir string,
	gitFlags []string,
	allowSymlinks bool,
) (string, error) {
	parentDir := filepath.Dir(targetDir)
	if err := os.MkdirAll(parentDir, 0o700); err != nil {
		return "", fmt.Errorf("worktree/overlay: mkdir base parent: %w", err)
	}
	stageDir := filepath.Join(parentDir, fmt.Sprintf(".stage-%s-%s", commitSHA[:min(12, len(commitSHA))], randomHexBytes(4)))
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		return "", fmt.Errorf("worktree/overlay: mkdir stage: %w", err)
	}
	cleanupStage := func() {
		makeTreeWritable(stageDir)
		_ = os.RemoveAll(stageDir)
	}

	flags := gitFlags
	if len(flags) == 0 {
		flags = UntrustedGitFlags
	}
	args := make([]string, 0, len(flags)+5)
	args = append(args, "-C", repoDir)
	args = append(args, flags...)
	args = append(args, "archive", "--format=tar", commitSHA)

	cmd := exec.CommandContext(ctx, "git", args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cleanupStage()
		return "", fmt.Errorf("worktree/overlay: git archive pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		cleanupStage()
		return "", fmt.Errorf("worktree/overlay: start git archive: %w", err)
	}

	extractErr := extractSafeGitArchiveTar(stdout, stageDir, allowSymlinks)
	waitErr := cmd.Wait()
	if extractErr != nil {
		cleanupStage()
		return "", fmt.Errorf("worktree/overlay: extract archive for %s: %w", commitSHA, extractErr)
	}
	if waitErr != nil {
		cleanupStage()
		return "", fmt.Errorf("worktree/overlay: git archive %s failed: %w (%s)", commitSHA, waitErr, strings.TrimSpace(stderr.String()))
	}

	// Keep normal 0755/0644/0755 owner-writable mode bits in lowerdir: fuse-overlayfs enforces
	// strict read-only lowerdir semantics at the VFS layer while preserving POSIX mode bits on
	// copy-up, so chmod 0555/0444 would block unprivileged workers from writing inside subdirs
	// or editing existing files via CoW.
	// If another process raced and already installed targetDir, reuse it cleanly.
	if err := os.Rename(stageDir, targetDir); err != nil {
		cleanupStage()
		if st, statErr := os.Stat(targetDir); statErr == nil && st.IsDir() {
			return targetDir, nil
		}
		return "", fmt.Errorf("worktree/overlay: commit immutable base %s: %w", targetDir, err)
	}
	_ = os.WriteFile(filepath.Join(parentDir, "."+commitSHA+".ready"), []byte(commitSHA+"\n"), 0o600)
	return targetDir, nil
}

func extractSafeGitArchiveTar(r io.Reader, dstRoot string, allowSymlinks bool) error {
	tr := tar.NewReader(r)
	cleanRoot := filepath.Clean(dstRoot)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader || hdr.Typeflag == tar.TypeXHeader {
			continue
		}
		cleanRel := filepath.Clean(filepath.FromSlash(hdr.Name))
		if cleanRel == "." || cleanRel == "" {
			continue
		}
		if filepath.IsAbs(cleanRel) || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
			return fmt.Errorf("archive path escapes root: %q", hdr.Name)
		}
		// Never materialize .git metadata inside the shared read-only lowerdir.
		firstSeg := strings.SplitN(filepath.ToSlash(cleanRel), "/", 2)[0]
		if firstSeg == ".git" {
			continue
		}
		target := filepath.Join(cleanRoot, cleanRel)
		relCheck, rErr := filepath.Rel(cleanRoot, target)
		if rErr != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(os.PathSeparator)) {
			return fmt.Errorf("archive target escapes root: %q", hdr.Name)
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			mode := os.FileMode(0o644)
			if hdr.Mode&0o111 != 0 {
				mode = 0o755
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, tr); err != nil {
				_ = f.Close()
				return err
			}
			if err := f.Close(); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if !allowSymlinks {
				// Match git core.symlinks=false behavior: materialize symlink target path as plain text file.
				if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
					return err
				}
				if err := os.WriteFile(target, []byte(hdr.Linkname), 0o644); err != nil {
					return err
				}
				continue
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
				return err
			}
			if err := os.Symlink(hdr.Linkname, target); err != nil {
				return err
			}
		}
	}
}

// ProvisionOverlayWorktreeRequest describes one 4-step CoW overlay git worktree setup.
type ProvisionOverlayWorktreeRequest struct {
	BaseRepoDir      string
	RepoFP           string
	CommitSHA        string
	SlotDir          string // owns upper/, work/, .nectere-overlay.json (and merged/ when MergedDir is empty)
	MergedDir        string // optional explicit mountpoint (e.g. ws/<relMount> for multi-repo go.work)
	Branch           string // empty => detached HEAD
	GitFlags         []string
	AllowSymlinks    bool
	LockCommonGitDir func(ctx context.Context) (func(), error)
	BaseCache        *OverlayBaseCache
}

// OverlayWorktreeResult describes a provisioned fuse-overlayfs git worktree.
type OverlayWorktreeResult struct {
	SlotDir     string
	LowerDir    string
	UpperDir    string
	WorkDir     string
	MergedDir   string
	CommitSHA   string
	ReleaseBase func()
}

// ProvisionOverlayGitWorktree registers a linked worktree in its writable upper
// layer, mounts the shared base, and initializes the private index without a checkout.
func ProvisionOverlayGitWorktree(ctx context.Context, req ProvisionOverlayWorktreeRequest) (*OverlayWorktreeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req.BaseCache == nil {
		return nil, errors.New("worktree/overlay: BaseCache is required")
	}
	if strings.TrimSpace(req.BaseRepoDir) == "" || strings.TrimSpace(req.SlotDir) == "" {
		return nil, errors.New("worktree/overlay: BaseRepoDir and SlotDir are required")
	}
	if !isGitSHA(strings.TrimSpace(req.CommitSHA)) {
		return nil, fmt.Errorf("worktree/overlay: invalid CommitSHA %q", req.CommitSHA)
	}
	probe := ProbeOverlaySupport(ctx)
	if !probe.Supported {
		return nil, fmt.Errorf("%w: %s", ErrOverlayUnsupported, probe.Reason)
	}
	return provisionOverlayGitWorktree(ctx, req, MountOverlay)
}

func provisionOverlayGitWorktree(ctx context.Context, req ProvisionOverlayWorktreeRequest, mount func(context.Context, OverlayMountSpec) error) (*OverlayWorktreeResult, error) {
	flags := req.GitFlags
	if len(flags) == 0 {
		flags = UntrustedGitFlags
	}

	slotDir := filepath.Clean(req.SlotDir)
	upperDir := filepath.Join(slotDir, "upper")
	workDir := filepath.Join(slotDir, "work")
	mergedDir := strings.TrimSpace(req.MergedDir)
	if mergedDir == "" {
		mergedDir = filepath.Join(slotDir, "merged")
	} else {
		mergedDir = filepath.Clean(mergedDir)
	}

	// Git checks that the upper layer is empty. Check the separate mountpoint
	// as well, before taking ownership of any existing contents.
	entries, err := os.ReadDir(mergedDir)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("worktree/overlay: inspect mountpoint: %w", err)
	}
	if len(entries) > 0 {
		return nil, fmt.Errorf("worktree/overlay: mountpoint %s is not empty", mergedDir)
	}

	lowerDir, releaseBase, err := req.BaseCache.EnsureBase(ctx, req.BaseRepoDir, req.RepoFP, req.CommitSHA, flags, req.AllowSymlinks)
	if err != nil {
		return nil, err
	}

	mounted := false
	wtRegistered := false
	rollback := func() {
		rCtx, cancel := context.WithTimeout(context.Background(), defaultOverlayUnmountTimeout)
		defer cancel()
		if mounted {
			_ = UnmountOverlay(rCtx, mergedDir)
		}
		if mergedDir != filepath.Join(slotDir, "merged") {
			makeTreeWritable(mergedDir)
			_ = os.RemoveAll(mergedDir)
		}
		makeTreeWritable(slotDir)
		_ = os.RemoveAll(slotDir)
		if wtRegistered {
			var unlock func()
			if req.LockCommonGitDir != nil {
				if u, lErr := req.LockCommonGitDir(rCtx); lErr == nil {
					unlock = u
				}
			}
			_, _ = gitOutWithFlags(rCtx, req.BaseRepoDir, flags, "worktree", "prune")
			if req.Branch != "" {
				_, _ = gitOutWithFlags(rCtx, req.BaseRepoDir, flags, "branch", "-D", "--", req.Branch)
			}
			if unlock != nil {
				unlock()
			}
		}
		if releaseBase != nil {
			releaseBase()
		}
	}

	for _, d := range []string{upperDir, workDir, mergedDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			rollback()
			return nil, fmt.Errorf("worktree/overlay: mkdir %s: %w", d, err)
		}
	}

	// Keep the registered .git file reachable while the mountpoint is empty.
	// Otherwise a concurrent prune can free the ID and a sibling may reuse its index.
	var unlock func()
	if req.LockCommonGitDir != nil {
		u, lErr := req.LockCommonGitDir(ctx)
		if lErr != nil {
			rollback()
			return nil, fmt.Errorf("worktree/overlay: lock common git dir: %w", lErr)
		}
		unlock = u
	}
	// An absolute .git pointer works at both the upper path and a custom mountpoint.
	wtArgs := []string{"-c", "worktree.useRelativePaths=false", "worktree", "add", "--no-checkout"}
	if strings.TrimSpace(req.Branch) != "" {
		wtArgs = append(wtArgs, "-b", strings.TrimSpace(req.Branch))
	} else {
		wtArgs = append(wtArgs, "--detach")
	}
	wtArgs = append(wtArgs, "--", cleanAbsPath(upperDir), req.CommitSHA)
	_, wtErr := gitOutWithFlags(ctx, req.BaseRepoDir, flags, wtArgs...)
	if unlock != nil {
		unlock()
	}
	if wtErr != nil {
		rollback()
		return nil, fmt.Errorf("worktree/overlay: git worktree add --no-checkout: %w", wtErr)
	}
	wtRegistered = true
	gitDir, linked := readGitDirPointer(upperDir)
	if !linked {
		rollback()
		return nil, fmt.Errorf("worktree/overlay: missing linked worktree pointer in %s", upperDir)
	}
	if err := WriteOverlaySidecar(slotDir, OverlaySidecarMeta{
		Backend:     BackendOverlay,
		SlotDir:     slotDir,
		MergedDir:   mergedDir,
		LowerDir:    lowerDir,
		UpperDir:    upperDir,
		WorkDir:     workDir,
		BaseRepoDir: req.BaseRepoDir,
		CommitSHA:   req.CommitSHA,
	}); err != nil {
		rollback()
		return nil, fmt.Errorf("worktree/overlay: write sidecar meta: %w", err)
	}

	mountCtx, mountCancel := context.WithTimeout(ctx, defaultOverlayMountTimeout)
	err = mount(mountCtx, OverlayMountSpec{
		LowerDir:  lowerDir,
		UpperDir:  upperDir,
		WorkDir:   workDir,
		MergedDir: mergedDir,
	})
	mountCancel()
	if err != nil {
		rollback()
		return nil, fmt.Errorf("worktree/overlay: mount fuse-overlayfs: %w", err)
	}
	mounted = true

	// Publish the mounted path only after its .git file is visible. Update this
	// worktree's backlink atomically so a concurrent prune always sees a valid path.
	// Git's worktree repair also rewrites registrations belonging to other callers.
	backlink := filepath.Join(gitDir, "gitdir")
	nextBacklink := backlink + ".nectere-tmp"
	if err := os.WriteFile(nextBacklink, []byte(cleanAbsPath(filepath.Join(mergedDir, ".git"))+"\n"), 0o666); err != nil {
		rollback()
		return nil, fmt.Errorf("worktree/overlay: write mounted worktree backlink: %w", err)
	}
	if err := os.Rename(nextBacklink, backlink); err != nil {
		rollback()
		return nil, fmt.Errorf("worktree/overlay: register mounted worktree path: %w", err)
	}
	rtCtx, rtCancel := context.WithTimeout(ctx, defaultOverlayGitSetupTimeout)
	_, rtErr := gitOutWithFlags(rtCtx, mergedDir, flags, "read-tree", "HEAD")
	rtCancel()
	if rtErr != nil {
		rollback()
		return nil, fmt.Errorf("worktree/overlay: git read-tree HEAD: %w", rtErr)
	}

	return &OverlayWorktreeResult{
		SlotDir:     slotDir,
		LowerDir:    lowerDir,
		UpperDir:    upperDir,
		WorkDir:     workDir,
		MergedDir:   mergedDir,
		CommitSHA:   req.CommitSHA,
		ReleaseBase: releaseBase,
	}, nil
}

// TeardownOverlayWorktreeRequest describes teardown for a provisioned overlay git worktree.
type TeardownOverlayWorktreeRequest struct {
	BaseRepoDir      string
	SlotDir          string
	MergedDir        string
	Branch           string
	GitFlags         []string
	LockCommonGitDir func(ctx context.Context) (func(), error)
	ReleaseBase      func()
}

// TeardownOverlayGitWorktree strictly unmounts fuse-overlayfs BEFORE deleting slotDir and
// pruning Git worktree metadata so git never hits EBUSY on a mounted FUSE path.
func TeardownOverlayGitWorktree(ctx context.Context, req TeardownOverlayWorktreeRequest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	mergedDir := strings.TrimSpace(req.MergedDir)
	slotDir := strings.TrimSpace(req.SlotDir)
	if slotDir == "" && mergedDir != "" && filepath.Base(filepath.Clean(mergedDir)) == "merged" {
		slotDir = filepath.Dir(filepath.Clean(mergedDir))
	}
	if mergedDir == "" && slotDir != "" {
		mergedDir = filepath.Join(slotDir, "merged")
	}

	baseRepoDir := strings.TrimSpace(req.BaseRepoDir)
	if baseRepoDir == "" && slotDir != "" {
		if sidecar, ok := ReadOverlaySidecar(slotDir); ok && strings.TrimSpace(sidecar.BaseRepoDir) != "" {
			baseRepoDir = strings.TrimSpace(sidecar.BaseRepoDir)
		}
	}
	if baseRepoDir == "" {
		var cands []string
		if slotDir != "" {
			cands = append(cands, filepath.Join(slotDir, "upper"))
		}
		if mergedDir != "" {
			cands = append(cands, mergedDir)
		}
		for _, cand := range cands {
			if gitDir, isPtr := readGitDirPointer(cand); isPtr {
				// Linked worktrees point to <commonGitDir>/worktrees/<name>.
				wtDir := filepath.Dir(filepath.Clean(gitDir))
				if filepath.Base(wtDir) == "worktrees" {
					commonDir := filepath.Dir(wtDir)
					if filepath.Base(commonDir) == ".git" {
						baseRepoDir = filepath.Dir(commonDir)
						break
					}
				}
			}
		}
	}

	var firstErr error
	if mergedDir != "" {
		umCtx, umCancel := context.WithTimeout(ctx, defaultOverlayUnmountTimeout)
		if err := UnmountOverlay(umCtx, mergedDir); err != nil {
			firstErr = err
		}
		umCancel()
		if firstErr == nil && (slotDir == "" || filepath.Clean(mergedDir) != filepath.Join(filepath.Clean(slotDir), "merged")) {
			makeTreeWritable(mergedDir)
			if err := os.RemoveAll(mergedDir); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	if slotDir != "" && firstErr == nil {
		makeTreeWritable(slotDir)
		if err := os.RemoveAll(slotDir); err != nil && firstErr == nil {
			firstErr = err
		}
		_ = os.Remove(filepath.Dir(slotDir))
	}

	if baseRepoDir != "" && IsGitRepoDir(baseRepoDir) {
		flags := req.GitFlags
		if len(flags) == 0 {
			flags = UntrustedGitFlags
		}
		pCtx, pCancel := context.WithTimeout(ctx, 10*time.Second)
		var unlock func()
		if req.LockCommonGitDir != nil {
			if u, lErr := req.LockCommonGitDir(pCtx); lErr == nil {
				unlock = u
			}
		}
		_, _ = gitOutWithFlags(pCtx, baseRepoDir, flags, "worktree", "prune")
		if strings.TrimSpace(req.Branch) != "" {
			_, _ = gitOutWithFlags(pCtx, baseRepoDir, flags, "branch", "-D", "--", strings.TrimSpace(req.Branch))
		}
		if unlock != nil {
			unlock()
		}
		pCancel()
	}

	if req.ReleaseBase != nil {
		req.ReleaseBase()
	}
	return firstErr
}
