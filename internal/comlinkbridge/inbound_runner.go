package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// EnvInboundTimeoutSec configures the default per-task timeout (in seconds) for
	// inbound Comlink task_dispatch and review_request executions (default 20m).
	EnvInboundTimeoutSec = "NECTERE_COMLINK_INBOUND_TIMEOUT_SEC"
	// EnvInboundPolicy configures the host-side fail-closed PermissionPolicy ceiling
	// for inbound Comlink executions ("strict" < "bounded_research" < "yolo").
	EnvInboundPolicy = "NECTERE_COMLINK_INBOUND_POLICY"

	// EnvRemoteGoCache configures the explicit sticky GOCACHE directory used by
	// remote Comlink tasks (defaults to ~/.cache/nectere-go-build/<repo_fp_short>).
	EnvRemoteGoCache = "NECTERE_REMOTE_GOCACHE"
	// EnvRemoteGoCacheRoot optionally overrides the parent root directory under
	// which per-repo <repo_fp_short> sticky build caches are stored.
	EnvRemoteGoCacheRoot       = "NECTERE_REMOTE_GOCACHE_ROOT"
	defaultRemoteGoCacheSubdir = "nectere-go-build"

	defaultInboundTaskTimeout           = 35 * time.Minute
	defaultInboundWaitPollInterval      = 500 * time.Millisecond
	defaultTaskProgressInterval         = 2 * time.Second
	defaultMidTaskSafeStepTimeout       = 5 * time.Second
	defaultMidTaskSafeStepPoll          = 150 * time.Millisecond
	defaultMidTaskWaitIdleTimeout       = 4 * time.Second
	defaultMidTaskActionTimeout         = 3 * time.Second
	maxProgressRecentSteps              = 8
	maxProgressReplyExcerpt             = 240
	maxProgressErrorExcerpt             = 512
	maxProgressStepDetail               = 160
	defaultInboundShutdownCancelTimeout = 5 * time.Second
	defaultInboundReportSendTimeout     = 30 * time.Second
	defaultInboundCodeSyncSendTimeout   = 2 * time.Minute
	defaultInboundReportMaxAttempts     = 3
	defaultInboundDedupTTL              = 15 * time.Minute
	maxInboundCompletedDedup            = 4096
	maxReviewAssessmentRunes            = 16000
	defaultWorkerAgentName              = "nexum-worker"
	defaultVerifierAgentName            = "nexum-verifier"
)

type inboundExecKey struct {
	peerNumber string
	swarmID    string
	memberName string
	taskName   string
	generation uint64
	opKind     string
}

// inboundMemberLockKey serializes concurrent inbound task/review executions for the
// same logical member BEFORE acquiring h.execSem so one member cannot burn >1 host slot.
type inboundMemberLockKey struct {
	peerNumber string
	swarmID    string
	memberName string
}

type inboundMemberLockEntry struct {
	sem  chan struct{} // cap 1 mutex channel supporting context cancellation
	refs int           // guarded by h.memberLocksMu (holder + queued waiters)
}

func (h *InboundDaemonHandler) acquireMemberLock(ctx context.Context, peerNumber, swarmID, memberName string) (func(), bool) {
	if h == nil {
		return func() {}, true
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, false
	}
	key := inboundMemberLockKey{
		peerNumber: strings.TrimSpace(peerNumber),
		swarmID:    strings.TrimSpace(swarmID),
		memberName: normalizeMember(memberName),
	}

	h.memberLocksMu.Lock()
	if h.memberLocks == nil {
		h.memberLocks = make(map[inboundMemberLockKey]*inboundMemberLockEntry)
	}
	ent := h.memberLocks[key]
	if ent == nil {
		ent = &inboundMemberLockEntry{sem: make(chan struct{}, 1)}
		h.memberLocks[key] = ent
	}
	ent.refs++
	h.memberLocksMu.Unlock()

	decrementRef := func() {
		h.memberLocksMu.Lock()
		ent.refs--
		if ent.refs == 0 && h.memberLocks[key] == ent {
			delete(h.memberLocks, key)
		}
		h.memberLocksMu.Unlock()
	}

	if ctx == nil {
		ent.sem <- struct{}{}
	} else {
		select {
		case ent.sem <- struct{}{}:
		case <-ctx.Done():
			decrementRef()
			return nil, false
		}
	}

	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			<-ent.sem
			decrementRef()
		})
	}, true
}

const (
	defaultROCacheMaxPerRepo = 8
	defaultROCacheIdleTTL    = 30 * time.Minute
)

type roWorktreeKey struct {
	repoFP    string
	commitSHA string
}

type roWorktreeEntry struct {
	key        roWorktreeKey
	repoDir    string
	dir        string
	readyPath  string
	refCount   int
	lastUsedAt time.Time
}

type roWorktreeFlight struct {
	done chan struct{}
	dir  string
	err  error
}

type roWorktreeCacheStats struct {
	Hits          int64
	Misses        int64
	Evictions     int64
	CachedEntries int
	ActiveRefs    int
}

// roWorktreeCache maintains shared, immutable, refcounted detached git worktrees under
// <rootDir>/<repoFP>-<sha12> so 64+ concurrent read-only remote workers and reviews on
// the same host share a single checkout in <1ms with zero extra disk/overlayfs overhead.
type roWorktreeCache struct {
	rootDir    string
	maxPerRepo int
	idleTTL    time.Duration

	mu       sync.Mutex
	entries  map[roWorktreeKey]*roWorktreeEntry
	inFlight map[roWorktreeKey]*roWorktreeFlight
	closed   bool

	hits      atomic.Int64
	misses    atomic.Int64
	evictions atomic.Int64
}

func newROWorktreeCache(rootDir string) *roWorktreeCache {
	return &roWorktreeCache{
		rootDir:    filepath.Clean(strings.TrimSpace(rootDir)),
		maxPerRepo: defaultROCacheMaxPerRepo,
		idleTTL:    defaultROCacheIdleTTL,
		entries:    make(map[roWorktreeKey]*roWorktreeEntry),
		inFlight:   make(map[roWorktreeKey]*roWorktreeFlight),
	}
}

func (c *roWorktreeCache) Stats() roWorktreeCacheStats {
	if c == nil {
		return roWorktreeCacheStats{}
	}
	c.mu.Lock()
	cached := len(c.entries)
	refs := 0
	for _, ent := range c.entries {
		refs += ent.refCount
	}
	c.mu.Unlock()
	return roWorktreeCacheStats{
		Hits:          c.hits.Load(),
		Misses:        c.misses.Load(),
		Evictions:     c.evictions.Load(),
		CachedEntries: cached,
		ActiveRefs:    refs,
	}
}

func roCacheDirName(repoFP, commitSHA string, fullSHA bool) string {
	shortFP := RepoShortFingerprint(repoFP)
	shaTok := strings.TrimSpace(commitSHA)
	if !fullSHA && len(shaTok) > 12 {
		shaTok = shaTok[:12]
	}
	return fmt.Sprintf("%s-%s", shortFP, shaTok)
}

// chmodReadOnlyTree strips all write bits across root (files -> 0444 preserving +x as 0555,
// dirs -> 0555 bottom-up) so shared ro-cache checkouts are kernel-enforced read-only.
func chmodReadOnlyTree(root string) error {
	var dirs []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			dirs = append(dirs, p)
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return infoErr
		}
		mode := (info.Mode().Perm() &^ 0o222) | 0o444
		return os.Chmod(p, mode)
	})
	if err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if chErr := os.Chmod(dirs[i], 0o555); chErr != nil {
			return chErr
		}
	}
	return nil
}

// chmodWritableTree restores owner write/traverse permissions top-down across root
// before removing a read-only worktree checkout.
func chmodWritableTree(root string) {
	if strings.TrimSpace(root) == "" {
		return
	}
	_ = os.Chmod(root, 0o700)
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			_ = os.Chmod(p, 0o700)
			return nil
		}
		if d.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o700)
			return nil
		}
		_ = os.Chmod(p, 0o600)
		return nil
	})
}

// isROWorktreeClean verifies that dir is checked out at wantSHA and has a completely
// clean working tree (zero modified, staged, or untracked files).
func isROWorktreeClean(ctx context.Context, dir, wantSHA string) bool {
	gotSHA, err := resolveCommitSHA(ctx, dir, "HEAD")
	if err != nil || gotSHA != wantSHA {
		return false
	}
	out, err := runHardenedGit(ctx, dir, "status", "--porcelain", "--untracked-files=all", "--ignored")
	if err != nil {
		return false
	}
	return strings.TrimSpace(out) == ""
}

func (c *roWorktreeCache) Acquire(ctx context.Context, baseRepoDir, repoFP, commitSHA string) (string, func(), error) {
	if c == nil || c.rootDir == "" {
		return "", nil, errors.New("comlinkbridge: ro-cache is not initialized")
	}
	commitSHA = strings.TrimSpace(commitSHA)
	if err := ValidateGitSHA(commitSHA); err != nil {
		return "", nil, err
	}
	baseRepoDir = filepath.Clean(strings.TrimSpace(baseRepoDir))
	key := roWorktreeKey{repoFP: strings.TrimSpace(repoFP), commitSHA: commitSHA}

	for {
		var (
			idleVerifyEnt *roWorktreeEntry
			targetDir     string
			readyPath     string
			fl            *roWorktreeFlight
		)

		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return "", nil, context.Canceled
		}
		if existingFl, ok := c.inFlight[key]; ok {
			c.mu.Unlock()
			select {
			case <-existingFl.done:
				if existingFl.err != nil {
					if ctx.Err() != nil {
						return "", nil, ctx.Err()
					}
					return "", nil, existingFl.err
				}
				continue
			case <-ctx.Done():
				return "", nil, ctx.Err()
			}
		}
		if ent, ok := c.entries[key]; ok {
			if st, statErr := os.Stat(ent.dir); statErr == nil && st.IsDir() {
				if ent.refCount > 0 {
					// Active read-only holders already verified clean & chmod a-w: <1ms fast-path hit.
					ent.refCount++
					ent.lastUsedAt = time.Now().UTC()
					c.hits.Add(1)
					dir := ent.dir
					c.mu.Unlock()
					return dir, c.makeRelease(key), nil
				}
				// Idle entry (refCount == 0): promote into single-flight verification outside c.mu
				// so git status cleanliness check & dirty-tree eviction never race concurrent callers.
				delete(c.entries, key)
				idleVerifyEnt = ent
				targetDir = ent.dir
				readyPath = ent.readyPath
				fl = &roWorktreeFlight{done: make(chan struct{})}
				c.inFlight[key] = fl
				c.mu.Unlock()
			} else {
				delete(c.entries, key)
			}
		}

		if fl == nil {
			dirName := roCacheDirName(repoFP, commitSHA, false)
			targetDir = filepath.Join(c.rootDir, dirName)
			readyPath = filepath.Join(c.rootDir, "."+dirName+".ready")

			// Check if another cached entry already occupies the 12-char short name (prefix collision guard).
			collision := false
			for k, e := range c.entries {
				if k != key && e.dir == targetDir {
					collision = true
					break
				}
			}
			if collision {
				dirName = roCacheDirName(repoFP, commitSHA, true)
				targetDir = filepath.Join(c.rootDir, dirName)
				readyPath = filepath.Join(c.rootDir, "."+dirName+".ready")
			}

			fl = &roWorktreeFlight{done: make(chan struct{})}
			c.inFlight[key] = fl
			c.mu.Unlock()
		}

		// Verify cleanliness on idle hit (refCount == 0) AND on disk adoption.
		// Any dirty working tree or permission drift is treated as a miss -> evict & rebuild.
		adopted := false
		if idleVerifyEnt != nil {
			if isROWorktreeClean(ctx, targetDir, commitSHA) && chmodReadOnlyTree(targetDir) == nil {
				adopted = true
			} else {
				c.evictions.Add(1)
			}
		} else if st, statErr := os.Stat(targetDir); statErr == nil && st.IsDir() {
			if _, readyErr := os.Stat(readyPath); readyErr == nil {
				if isROWorktreeClean(ctx, targetDir, commitSHA) && chmodReadOnlyTree(targetDir) == nil {
					adopted = true
				}
			}
		}

		var buildErr error
		if !adopted {
			c.misses.Add(1)
			unlock, lErr := lockGitCommonDir(ctx, baseRepoDir)
			if lErr != nil {
				buildErr = fmt.Errorf("lock remote repo git dir for ro-cache: %w", lErr)
			} else {
				if err := os.MkdirAll(c.rootDir, 0o700); err != nil {
					buildErr = err
				} else {
					_ = os.Remove(readyPath)
					if _, statErr := os.Stat(targetDir); statErr == nil {
						chmodWritableTree(targetDir)
						_, _ = runHardenedGit(ctx, baseRepoDir, "worktree", "remove", "--force", "--", targetDir)
						_ = os.RemoveAll(targetDir)
						_, _ = runHardenedGit(ctx, baseRepoDir, "worktree", "prune")
					}
					if _, err := runHardenedGit(ctx, baseRepoDir, "worktree", "add", "--detach", "--", targetDir, commitSHA); err != nil {
						chmodWritableTree(targetDir)
						_ = os.RemoveAll(targetDir)
						buildErr = fmt.Errorf("create shared ro-cache worktree: %w", err)
					}
				}
				unlock()
			}
			if buildErr == nil {
				resolvedHead, err := resolveCommitSHA(ctx, targetDir, "HEAD")
				if err != nil || resolvedHead != commitSHA {
					cleanupRemoteWorktree(baseRepoDir, targetDir)
					buildErr = fmt.Errorf("verify shared ro-cache HEAD=%s (want %s): %v", resolvedHead, commitSHA, err)
				} else if chErr := chmodReadOnlyTree(targetDir); chErr != nil {
					cleanupRemoteWorktree(baseRepoDir, targetDir)
					buildErr = fmt.Errorf("chmod shared ro-cache read-only: %w", chErr)
				} else {
					_ = os.WriteFile(readyPath, []byte(commitSHA+"\n"), 0o600)
				}
			}
		} else {
			c.hits.Add(1)
		}

		var evictList []*roWorktreeEntry
		var cleanupAborted bool
		c.mu.Lock()
		fl.dir = targetDir
		fl.err = buildErr
		delete(c.inFlight, key)
		if buildErr == nil {
			if c.closed {
				cleanupAborted = true
				fl.err = context.Canceled
				buildErr = context.Canceled
			} else {
				c.entries[key] = &roWorktreeEntry{
					key:        key,
					repoDir:    baseRepoDir,
					dir:        targetDir,
					readyPath:  readyPath,
					refCount:   1,
					lastUsedAt: time.Now().UTC(),
				}
				evictList = c.collectEvictionsLocked(key.repoFP)
			}
		}
		close(fl.done)
		c.mu.Unlock()

		for _, ev := range evictList {
			_ = os.Remove(ev.readyPath)
			cleanupRemoteWorktree(ev.repoDir, ev.dir)
		}
		if cleanupAborted {
			_ = os.Remove(readyPath)
			cleanupRemoteWorktree(baseRepoDir, targetDir)
			return "", nil, context.Canceled
		}
		if buildErr != nil {
			return "", nil, buildErr
		}
		return targetDir, c.makeRelease(key), nil
	}
}

func (c *roWorktreeCache) makeRelease(key roWorktreeKey) func() {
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
			evictList := c.collectEvictionsLocked(key.repoFP)
			c.mu.Unlock()
			for _, ev := range evictList {
				_ = os.Remove(ev.readyPath)
				cleanupRemoteWorktree(ev.repoDir, ev.dir)
			}
		})
	}
}

func (c *roWorktreeCache) collectEvictionsLocked(repoFP string) []*roWorktreeEntry {
	now := time.Now().UTC()
	var evicted []*roWorktreeEntry
	var repoIdle []*roWorktreeEntry
	repoCount := 0
	for k, ent := range c.entries {
		if ent.refCount == 0 && c.idleTTL > 0 && now.Sub(ent.lastUsedAt) > c.idleTTL {
			delete(c.entries, k)
			evicted = append(evicted, ent)
			c.evictions.Add(1)
			continue
		}
		if k.repoFP == repoFP {
			repoCount++
			if ent.refCount == 0 {
				repoIdle = append(repoIdle, ent)
			}
		}
	}
	for repoCount > c.maxPerRepo && len(repoIdle) > 0 {
		oldestIdx := 0
		for i := 1; i < len(repoIdle); i++ {
			if repoIdle[i].lastUsedAt.Before(repoIdle[oldestIdx].lastUsedAt) {
				oldestIdx = i
			}
		}
		victim := repoIdle[oldestIdx]
		repoIdle = append(repoIdle[:oldestIdx], repoIdle[oldestIdx+1:]...)
		delete(c.entries, victim.key)
		evicted = append(evicted, victim)
		repoCount--
		c.evictions.Add(1)
	}
	return evicted
}

func (c *roWorktreeCache) Close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	all := make([]*roWorktreeEntry, 0, len(c.entries))
	for k, ent := range c.entries {
		all = append(all, ent)
		delete(c.entries, k)
	}
	rootDir := c.rootDir
	c.mu.Unlock()
	for _, ent := range all {
		_ = os.Remove(ent.readyPath)
		cleanupRemoteWorktree(ent.repoDir, ent.dir)
	}
	if rootDir != "" {
		_ = os.Remove(rootDir)
	}
}

type inboundCommitImport struct {
	done chan struct{}
	err  error
}

func (h *InboundDaemonHandler) broadcastCommitImportDone() {
	h.commitImportMu.Lock()
	if h.commitImportCh != nil {
		close(h.commitImportCh)
		h.commitImportCh = nil
	}
	h.commitImportMu.Unlock()
}

func (h *InboundDaemonHandler) commitImportWaitCh() <-chan struct{} {
	h.commitImportMu.Lock()
	if h.commitImportCh == nil {
		h.commitImportCh = make(chan struct{})
	}
	ch := h.commitImportCh
	h.commitImportMu.Unlock()
	return ch
}

// kickoffPreloadedBundleImports eagerly imports any preloaded git_bundle bytes into the local
// base repository under single-flight BEFORE tasks/reviews queue on memberLocks or execSem,
// so concurrent TransferID="" fast-path tasks/reviews for the same commit never race unbundle.
func (h *InboundDaemonHandler) kickoffPreloadedBundleImports(op remoteOpMessage, bundles []remoteRepoBundle) {
	if h == nil || len(bundles) == 0 {
		return
	}
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	for _, b := range bundles {
		if b.PreloadErr != nil || len(b.BundleBytes) == 0 {
			continue
		}
		sha := strings.TrimSpace(b.Spec.CommitSHA)
		if ValidateGitSHA(sha) != nil {
			continue
		}
		key := roWorktreeKey{repoFP: strings.TrimSpace(b.Spec.RepoFingerprint), commitSHA: sha}

		h.commitImportMu.Lock()
		if h.commitImports == nil {
			h.commitImports = make(map[roWorktreeKey]*inboundCommitImport)
		}
		if _, active := h.commitImports[key]; active {
			h.commitImportMu.Unlock()
			continue
		}
		imp := &inboundCommitImport{done: make(chan struct{})}
		h.commitImports[key] = imp
		h.commitImportMu.Unlock()

		specCopy := b.Spec
		bundleCopy := b.BundleBytes
		wsURIs := append([]string(nil), op.WorkspaceURIs...)
		swarmID, taskName := op.SwarmID, op.TaskName

		h.mu.Lock()
		if h.closed {
			h.mu.Unlock()
			h.commitImportMu.Lock()
			if h.commitImports[key] == imp {
				imp.err = context.Canceled
				delete(h.commitImports, key)
				close(imp.done)
			}
			h.commitImportMu.Unlock()
			h.broadcastCommitImportDone()
			continue
		}
		parentCtx := h.execCtx
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		h.execWG.Add(1)
		h.mu.Unlock()

		go func() {
			defer h.execWG.Done()
			var err error
			baseDir, baseFP := h.resolveInboundRepoForSpec(parentCtx, swarmID, taskName, &specCopy, wsURIs, true)
			if baseDir == "" {
				err = errors.New("no matching local git repository for eager code_sync import")
			} else if key.repoFP != "" && baseFP != "" && key.repoFP != baseFP {
				err = fmt.Errorf("repo fingerprint mismatch: local=%s incoming=%s", baseFP, key.repoFP)
			} else {
				err = ApplyCodeSync(parentCtx, ApplyCodeSyncRequest{
					RepoDir:        baseDir,
					SwarmID:        swarmID,
					TaskName:       taskName,
					Generation:     gen,
					Spec:           specCopy,
					BundleBytes:    bundleCopy,
					MaxBundleBytes: h.maxTransferBytes,
					LocalGitRemote: h.gitRemote,
				})
				if err == nil {
					if isoRef, rErr := buildIsolatedBundleFetchRef(swarmID, taskName, gen); rErr == nil && isoRef != "" {
						if uLock, lErr := lockGitCommonDir(parentCtx, baseDir); lErr == nil {
							_, _ = runHardenedGit(parentCtx, baseDir, "update-ref", "-d", "--", isoRef)
							uLock()
						}
					}
				}
			}
			h.commitImportMu.Lock()
			imp.err = err
			if h.commitImports[key] == imp {
				delete(h.commitImports, key)
			}
			close(imp.done)
			h.commitImportMu.Unlock()
			h.broadcastCommitImportDone()
		}()
	}
}

func (h *InboundDaemonHandler) waitActiveCommitImport(ctx context.Context, repoFP, commitSHA string) (waited bool, err error) {
	if h == nil {
		return false, nil
	}
	key := roWorktreeKey{repoFP: strings.TrimSpace(repoFP), commitSHA: strings.TrimSpace(commitSHA)}
	h.commitImportMu.Lock()
	imp := h.commitImports[key]
	if imp == nil && key.repoFP != "" {
		// Also check empty-repoFP fallback key.
		imp = h.commitImports[roWorktreeKey{commitSHA: key.commitSHA}]
	}
	h.commitImportMu.Unlock()
	if imp == nil {
		return false, nil
	}
	select {
	case <-imp.done:
		return true, imp.err
	case <-ctx.Done():
		return true, ctx.Err()
	}
}

func (h *InboundDaemonHandler) ensureInboundCommitReady(
	ctx context.Context,
	baseRepoDir, baseRepoFP string,
	op remoteOpMessage,
	gen int,
	spec CodeSyncSpec,
	bundleBytes []byte,
) error {
	commitSHA := strings.TrimSpace(spec.CommitSHA)
	if err := ValidateGitSHA(commitSHA); err != nil {
		return fmt.Errorf("invalid incoming code_sync commit_sha: %w", err)
	}
	keyFP := strings.TrimSpace(spec.RepoFingerprint)
	if keyFP == "" {
		keyFP = strings.TrimSpace(baseRepoFP)
	}

	// If an eager background import is already running for this (repoFP, commitSHA), wait for it.
	if waited, impErr := h.waitActiveCommitImport(ctx, keyFP, commitSHA); waited {
		if impErr == nil {
			if got, err := resolveCommitSHA(ctx, baseRepoDir, commitSHA); err == nil && got == commitSHA {
				return nil
			}
		} else if len(bundleBytes) == 0 && spec.TransferID == "" {
			return fmt.Errorf("apply incoming code_sync into base repo: %w", impErr)
		}
	}

	// Fast-path: commit already exists in base repo ODB!
	if len(bundleBytes) == 0 && spec.TransferID == "" && spec.Mode == CodeSyncModeGitBundle {
		if got, err := resolveCommitSHA(ctx, baseRepoDir, commitSHA); err == nil && got == commitSHA {
			return nil
		}
		// Under concurrent single-flight O(1) commit sync (or dual-lane bulk vs control ordering),
		// leader op1's bundle may still be reassembling/importing a few ms behind op2 (TransferID=="").
		if h != nil && h.fed != nil {
			deadline := time.Now().Add(10 * time.Second)
			graceUntil := time.Now().Add(250 * time.Millisecond)
			for time.Now().Before(deadline) {
				if waited, _ := h.waitActiveCommitImport(ctx, keyFP, commitSHA); waited {
					if got, err := resolveCommitSHA(ctx, baseRepoDir, commitSHA); err == nil && got == commitSHA {
						return nil
					}
				}
				if got, err := resolveCommitSHA(ctx, baseRepoDir, commitSHA); err == nil && got == commitSHA {
					return nil
				}
				pending := h.fed.hasPendingInboundCommitSync(keyFP, commitSHA)
				if !pending && time.Now().After(graceUntil) {
					break
				}
				waitCh := h.commitImportWaitCh()
				timer := time.NewTimer(25 * time.Millisecond)
				select {
				case <-waitCh:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
				case <-timer.C:
				case <-ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return ctx.Err()
				}
			}
		}
	}

	var packetMesh PacketMeshFetcher
	if h != nil && h.fed != nil {
		packetMesh = h.fed.PacketMeshFetcher()
	}
	if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:        baseRepoDir,
		SwarmID:        op.SwarmID,
		TaskName:       op.TaskName,
		Generation:     gen,
		Spec:           spec,
		BundleBytes:    bundleBytes,
		TargetBranch:   "",
		MaxBundleBytes: h.maxTransferBytes,
		LocalGitRemote: h.gitRemote,
		PacketMesh:     packetMesh,
	}); err != nil {
		return fmt.Errorf("apply incoming code_sync into base repo: %w", err)
	}
	if isoRef, rErr := buildIsolatedBundleFetchRef(op.SwarmID, op.TaskName, gen); rErr == nil && isoRef != "" {
		if uLock, lErr := lockGitCommonDir(ctx, baseRepoDir); lErr == nil {
			_, _ = runHardenedGit(ctx, baseRepoDir, "update-ref", "-d", "--", isoRef)
			uLock()
		}
	}
	h.broadcastCommitImportDone()
	return nil
}

// inboundTaskRun aliases inboundRunHandle for active inbound worker/verifier task runs.
type inboundTaskRun = inboundRunHandle

type inboundTaperState uint32

const (
	taperStatePending inboundTaperState = iota
	taperStateActive
	taperStateClosed
)

type inboundRunHandle struct {
	key               inboundExecKey
	ctx               context.Context
	cancel            context.CancelFunc
	cascadeID         string
	canceled          bool
	cascadeCanceled   bool
	midTaskSwitching  atomic.Bool
	taperBusy         atomic.Bool
	taperState        atomic.Uint32
	switchEpoch       atomic.Uint64
	switchMu          sync.Mutex
	switchDone        chan struct{}
	switchErr         error
	currentModelEnum  string
	currentModelLabel string
}

func (r *inboundRunHandle) setCurrentModel(enum, label string) {
	if r == nil {
		return
	}
	r.switchMu.Lock()
	r.currentModelEnum = strings.TrimSpace(enum)
	r.currentModelLabel = strings.TrimSpace(label)
	r.switchMu.Unlock()
}

func (r *inboundRunHandle) currentModel() (enum, label string) {
	if r == nil {
		return "", ""
	}
	r.switchMu.Lock()
	enum = r.currentModelEnum
	label = r.currentModelLabel
	r.switchMu.Unlock()
	return enum, label
}

func (r *inboundRunHandle) openForTaper() {
	if r == nil {
		return
	}
	r.switchMu.Lock()
	if inboundTaperState(r.taperState.Load()) == taperStatePending {
		r.taperState.Store(uint32(taperStateActive))
	}
	r.switchMu.Unlock()
}

func (r *inboundRunHandle) closeForTaper() {
	if r == nil {
		return
	}
	r.switchMu.Lock()
	r.taperState.Store(uint32(taperStateClosed))
	r.switchMu.Unlock()
}

func (r *inboundRunHandle) isTaperActive() bool {
	return r != nil && inboundTaperState(r.taperState.Load()) == taperStateActive
}

func (r *inboundRunHandle) switchFailure() error {
	if r == nil {
		return nil
	}
	r.switchMu.Lock()
	err := r.switchErr
	r.switchMu.Unlock()
	return err
}

// tryCloseForTaper atomically transitions an active run to taperStateClosed
// iff no mid-task switch is in progress, no new switch epoch occurred since
// epochBefore, and no unrecovered switch error was recorded.
func (r *inboundRunHandle) tryCloseForTaper(epochBefore uint64) (closed bool, switchErr error) {
	if r == nil {
		return true, nil
	}
	r.switchMu.Lock()
	defer r.switchMu.Unlock()
	if r.switchErr != nil {
		r.taperState.Store(uint32(taperStateClosed))
		return false, r.switchErr
	}
	if r.midTaskSwitching.Load() || r.switchEpoch.Load() != epochBefore {
		return false, nil
	}
	r.taperState.Store(uint32(taperStateClosed))
	return true, nil
}

func (r *inboundRunHandle) beginMidTaskSwitch() (func(didResume bool, switchErr error), bool) {
	if r == nil {
		return nil, false
	}
	r.switchMu.Lock()
	if inboundTaperState(r.taperState.Load()) != taperStateActive || r.switchErr != nil {
		r.switchMu.Unlock()
		return nil, false
	}
	ch := make(chan struct{})
	r.switchDone = ch
	r.midTaskSwitching.Store(true)
	r.switchMu.Unlock()

	var once sync.Once
	return func(didResume bool, switchErr error) {
		once.Do(func() {
			r.switchMu.Lock()
			if switchErr != nil && r.switchErr == nil {
				r.switchErr = switchErr
				r.taperState.Store(uint32(taperStateClosed))
			}
			if didResume {
				r.switchEpoch.Add(1)
			}
			r.midTaskSwitching.Store(false)
			if r.switchDone == ch {
				close(ch)
				r.switchDone = nil
			}
			r.switchMu.Unlock()
		})
	}, true
}

func (r *inboundRunHandle) waitIfMidTaskSwitching(ctx context.Context) error {
	if r == nil || !r.midTaskSwitching.Load() {
		return nil
	}
	r.switchMu.Lock()
	if !r.midTaskSwitching.Load() || r.switchDone == nil {
		r.switchMu.Unlock()
		return nil
	}
	ch := r.switchDone
	r.switchMu.Unlock()
	if ctx == nil {
		<-ch
		return nil
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func inboundTaskProgressInterval(explicit time.Duration) time.Duration {
	if explicit > 0 {
		return explicit
	}
	return defaultTaskProgressInterval
}

func inboundTaskTimeoutFromEnv(explicit time.Duration) time.Duration {
	if explicit > 0 {
		return explicit
	}
	if raw := strings.TrimSpace(os.Getenv(EnvInboundTimeoutSec)); raw != "" {
		if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	return defaultInboundTaskTimeout
}

func inboundWaitPollInterval(explicit time.Duration) time.Duration {
	if explicit > 0 {
		return explicit
	}
	return defaultInboundWaitPollInterval
}

func isNilLS(ls lsclient.API) bool {
	if ls == nil {
		return true
	}
	rv := reflect.ValueOf(ls)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

func (h *InboundDaemonHandler) isClosing() bool {
	if h == nil {
		return true
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return true
	}
	return h.execCtx != nil && h.execCtx.Err() != nil
}

func (h *InboundDaemonHandler) beginInboundExec(key inboundExecKey) (handle *inboundRunHandle, started bool, err error) {
	now := h.clock().UTC()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) {
		return nil, false, errors.New("comlinkbridge: inbound daemon handler is closed")
	}
	if h.inFlightExecs[key] {
		return nil, false, nil
	}
	if doneAt, ok := h.completedExecs[key]; ok {
		if now.Sub(doneAt) <= defaultInboundDedupTTL {
			return nil, false, nil
		}
		delete(h.completedExecs, key)
	}
	if h.activeRuns == nil {
		h.activeRuns = make(map[inboundExecKey]*inboundRunHandle)
	}
	baseCtx := h.execCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	runCtx, cancel := context.WithCancel(baseCtx)
	handle = &inboundRunHandle{
		key:    key,
		ctx:    runCtx,
		cancel: cancel,
	}
	h.inFlightExecs[key] = true
	h.activeRuns[key] = handle
	h.execWG.Add(1)
	return handle, true, nil
}

func (h *InboundDaemonHandler) finishInboundExec(key inboundExecKey, handle *inboundRunHandle, recordCompleted bool) {
	now := h.clock().UTC()
	h.mu.Lock()
	delete(h.inFlightExecs, key)
	if handle != nil && h.activeRuns[key] == handle {
		delete(h.activeRuns, key)
	}
	if recordCompleted && !h.closed && (h.execCtx == nil || h.execCtx.Err() == nil) {
		if h.completedExecs == nil {
			h.completedExecs = make(map[inboundExecKey]time.Time)
		}
		if len(h.completedExecs) >= maxInboundCompletedDedup {
			var oldestKey inboundExecKey
			var oldestAt time.Time
			for k, ts := range h.completedExecs {
				if now.Sub(ts) > defaultInboundDedupTTL {
					delete(h.completedExecs, k)
					continue
				}
				if oldestAt.IsZero() || ts.Before(oldestAt) {
					oldestKey = k
					oldestAt = ts
				}
			}
			if len(h.completedExecs) >= maxInboundCompletedDedup && !oldestAt.IsZero() {
				delete(h.completedExecs, oldestKey)
			}
		}
		h.completedExecs[key] = now
	}
	h.mu.Unlock()
	if handle != nil && handle.cancel != nil {
		handle.cancel()
	}
	h.execWG.Done()
}

func (h *InboundDaemonHandler) attachRunCascade(handle *inboundRunHandle, cascadeID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) || (handle != nil && handle.canceled) {
		if handle != nil && strings.TrimSpace(cascadeID) != "" {
			handle.cascadeCanceled = true
		}
		return false
	}
	if handle != nil {
		handle.cascadeID = cascadeID
	}
	if strings.TrimSpace(cascadeID) != "" {
		if h.activeCascades == nil {
			h.activeCascades = make(map[string]struct{})
		}
		h.activeCascades[cascadeID] = struct{}{}
	}
	return true
}

func (h *InboundDaemonHandler) isRunCanceled(handle *inboundRunHandle) bool {
	if h == nil || handle == nil {
		return false
	}
	h.mu.Lock()
	canceled := handle.canceled || h.closed
	h.mu.Unlock()
	if canceled {
		return true
	}
	return handle.ctx != nil && handle.ctx.Err() != nil
}

func (h *InboundDaemonHandler) ensureRunCascadeCanceled(handle *inboundRunHandle, cascadeID string) {
	if h == nil || strings.TrimSpace(cascadeID) == "" {
		return
	}
	shouldCancel := false
	h.mu.Lock()
	if !h.closed && handle != nil && !handle.cascadeCanceled {
		handle.cascadeCanceled = true
		shouldCancel = true
	}
	h.mu.Unlock()
	if shouldCancel {
		cancelCascadeBounded(h.opts.LS, cascadeID)
	}
}

func (h *InboundDaemonHandler) registerActiveCascade(cascadeID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) {
		return false
	}
	h.activeCascades[cascadeID] = struct{}{}
	return true
}

func (h *InboundDaemonHandler) unregisterActiveCascade(cascadeID string) {
	h.mu.Lock()
	delete(h.activeCascades, cascadeID)
	h.mu.Unlock()
}

// RepoShortFingerprint returns a short filesystem-safe fingerprint token (up to
// 16 characters) for sticky per-repo remote build cache directories.
func RepoShortFingerprint(repoFP string) string {
	s := strings.TrimSpace(repoFP)
	s = strings.TrimPrefix(s, "nectere-repo-fp/v1:")
	if s == "" {
		return "default"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
			if b.Len() >= 16 {
				break
			}
		}
	}
	if b.Len() == 0 {
		return "default"
	}
	return b.String()
}

func expandLeadingTilde(p string) string {
	p = strings.TrimSpace(p)
	if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			if p == "~" {
				return filepath.Clean(home)
			}
			return filepath.Clean(filepath.Join(home, p[2:]))
		}
	}
	return p
}

// ResolveRemoteGoCacheDir returns the sticky per-repo GOCACHE path for remote
// Comlink task execution, honoring NECTERE_REMOTE_GOCACHE (with optional
// <repo_fp_short> / {repo_fp_short} substitution) or NECTERE_REMOTE_GOCACHE_ROOT,
// and defaulting to ~/.cache/nectere-go-build/<repo_fp_short>.
func ResolveRemoteGoCacheDir(repoFP string) string {
	shortFP := RepoShortFingerprint(repoFP)
	if raw := strings.TrimSpace(os.Getenv(EnvRemoteGoCache)); raw != "" {
		resolved := strings.ReplaceAll(raw, "{repo_fp_short}", shortFP)
		resolved = strings.ReplaceAll(resolved, "<repo_fp_short>", shortFP)
		return filepath.Clean(expandLeadingTilde(resolved))
	}
	if root := strings.TrimSpace(os.Getenv(EnvRemoteGoCacheRoot)); root != "" {
		return filepath.Clean(filepath.Join(expandLeadingTilde(root), shortFP))
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		home = os.TempDir()
	}
	return filepath.Clean(filepath.Join(home, ".cache", defaultRemoteGoCacheSubdir, shortFP))
}

func ensureRemoteGoCacheDir(repoFP string) string {
	dir := ResolveRemoteGoCacheDir(repoFP)
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			log.Printf("[comlinkbridge/inbound_runner] warning: create sticky NECTERE_REMOTE_GOCACHE %q failed: %v", dir, err)
		}
	}
	return dir
}

func (h *InboundDaemonHandler) registerActiveWorktree(repoDir, wtPath string) bool {
	return h.registerActiveWorktreeEntry(activeRemoteWorktree{
		repoDir: repoDir,
		wtPath:  wtPath,
	})
}

func (h *InboundDaemonHandler) registerActiveWorktreeEntry(rec activeRemoteWorktree) bool {
	rec.wtPath = strings.TrimSpace(rec.wtPath)
	if rec.wtPath == "" {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) {
		return false
	}
	if h.activeWorktrees == nil {
		h.activeWorktrees = make(map[string]activeRemoteWorktree)
	}
	h.activeWorktrees[rec.wtPath] = rec
	return true
}

func (h *InboundDaemonHandler) removeActiveWorktree(wtPath string) {
	if h == nil || strings.TrimSpace(wtPath) == "" {
		return
	}
	h.mu.Lock()
	rec, ok := h.activeWorktrees[wtPath]
	if ok {
		delete(h.activeWorktrees, wtPath)
	}
	h.mu.Unlock()
	if ok {
		cleanupRemoteWorktreeRecord(rec)
	}
}

func (h *InboundDaemonHandler) removeTaskWorktrees(wt *remoteTaskWorktree) {
	if h == nil || wt == nil {
		return
	}
	if wt.readOnly {
		if wt.goWorkPath != "" {
			h.mu.Lock()
			delete(h.activeWorktrees, wt.goWorkPath)
			delete(h.activeWorktrees, wt.goWorkPath+".sum")
			h.mu.Unlock()
			_ = os.RemoveAll(filepath.Dir(wt.goWorkPath))
		}
		if wt.releaseRO != nil {
			wt.releaseRO()
		}
		return
	}
	var keys []string
	if wt.path != "" {
		keys = append(keys, wt.path)
	}
	for _, m := range wt.mounts {
		if m.MountDir != "" {
			keys = append(keys, m.MountDir)
		}
	}
	if wt.goWorkPath != "" {
		keys = append(keys, wt.goWorkPath, wt.goWorkPath+".sum")
	}
	for _, k := range keys {
		h.mu.Lock()
		delete(h.activeWorktrees, k)
		h.mu.Unlock()
	}
	if len(wt.mounts) > 0 {
		CleanupAppliedMultiRepoWorktrees(&AppliedMultiRepoCodeSync{
			WorkspaceRoot: wt.wsRoot,
			GoWorkPath:    wt.goWorkPath,
			Mounts:        wt.mounts,
		})
		return
	}
	if wt.path != "" {
		cleanupRemoteWorktreeRecord(activeRemoteWorktree{
			repoDir:     wt.repoDir,
			wtPath:      wt.path,
			backend:     wt.backend,
			slotDir:     wt.overlaySlotDir,
			releaseBase: wt.releaseBase,
		})
	}
	if wt.goWorkPath != "" {
		_ = os.RemoveAll(filepath.Dir(wt.goWorkPath))
	}
}

func cleanupRemoteWorktreeRecord(rec activeRemoteWorktree) {
	wtPath := strings.TrimSpace(rec.wtPath)
	if wtPath == "" {
		return
	}
	isOverlay := rec.backend == worktree.BackendOverlay
	slotDir := strings.TrimSpace(rec.slotDir)
	if !isOverlay && filepath.Base(filepath.Clean(wtPath)) == "merged" {
		candSlot := filepath.Dir(filepath.Clean(wtPath))
		if _, ok := worktree.ReadOverlaySidecar(candSlot); ok {
			isOverlay = true
			if slotDir == "" {
				slotDir = candSlot
			}
		}
	}
	if isOverlay {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		baseRepo := strings.TrimSpace(rec.repoDir)
		var lockFn func(context.Context) (func(), error)
		if baseRepo != "" {
			lockFn = func(lctx context.Context) (func(), error) {
				return lockGitCommonDir(lctx, baseRepo)
			}
		}
		_ = worktree.TeardownOverlayGitWorktree(cleanCtx, worktree.TeardownOverlayWorktreeRequest{
			BaseRepoDir:      baseRepo,
			SlotDir:          slotDir,
			MergedDir:        wtPath,
			GitFlags:         worktree.UntrustedGitFlags,
			LockCommonGitDir: lockFn,
			ReleaseBase:      rec.releaseBase,
		})
		return
	}
	cleanupRemoteWorktree(rec.repoDir, wtPath)
}

func cleanupRemoteWorktree(repoDir, wtPath string) {
	wtPath = strings.TrimSpace(wtPath)
	if wtPath == "" {
		return
	}
	chmodWritableTree(wtPath)
	cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	repoDir = strings.TrimSpace(repoDir)
	if repoDir != "" {
		if unlock, err := lockGitCommonDir(cleanCtx, repoDir); err == nil {
			defer unlock()
		}
		if _, err := runHardenedGit(cleanCtx, repoDir, "worktree", "remove", "--force", "--", wtPath); err != nil {
			_ = os.RemoveAll(wtPath)
			_, _ = runHardenedGit(cleanCtx, repoDir, "worktree", "prune")
		}
	} else {
		_ = os.RemoveAll(wtPath)
	}
	// Best-effort prune of empty <dataDir>/remote-worktrees/<safeSwarm> (and .../ws) directories.
	parent := filepath.Dir(wtPath)
	_ = os.Remove(parent)
	if filepath.Base(parent) == "ws" {
		_ = os.Remove(filepath.Dir(parent))
	}
}

func (h *InboundDaemonHandler) kickoffRemoteChildCoordinatorAsync(childSwarmID, coordConvID, planModel, prompt, msgID string) {
	if h == nil || isNilLS(h.opts.LS) || strings.TrimSpace(coordConvID) == "" {
		return
	}
	h.mu.Lock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) {
		h.mu.Unlock()
		return
	}
	h.execWG.Add(1)
	h.mu.Unlock()

	go func() {
		defer h.execWG.Done()
		sendCtx, cancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
		defer cancel()
		if err := h.opts.LS.SendUserCascadeMessage(sendCtx, lsclient.SendMessageParams{
			CascadeID:       coordConvID,
			Prompt:          prompt,
			PlanModel:       planModel,
			ClientMessageID: msgID,
		}); err != nil && !h.isClosing() {
			log.Printf("[comlinkbridge/daemon_handler] auto-boot child coordinator SendUserCascadeMessage failed (child=%s conv=%s): %v",
				childSwarmID, coordConvID, err)
		}
	}()
}

type remoteTaskWorktree struct {
	repoDir        string
	repoFP         string
	path           string
	wsRoot         string
	uri            string
	wsURIs         []string
	baseSHA        string
	gen            int
	goCacheDir     string
	goWorkPath     string
	backend        string
	overlaySlotDir string
	releaseBase    func()
	readOnly       bool
	releaseRO      func()
	mounts         []AppliedMultiRepoMount
	// seedRef / seedGen are set when this writable worktree was pre-seeded at baseSHA from the
	// prior deliverable refs/nectere/<swarm>/<task>/g<seedGen>/out (gen+1 rework dispatch).
	seedRef string
	seedGen int
}

// inboundTaskSeed extracts validated gen+1 seed provenance from an incoming task_dispatch
// CodeSyncSpec. It returns ("", 0) for read-only tasks, unseeded specs, and any spec whose
// seed_ref is not exactly this task's strictly-prior g<prev>/out ref, so only regex-constrained
// components ever reach the worker prompt.
func inboundTaskSeed(op remoteOpMessage, spec *CodeSyncSpec, gen int) (seedRef string, seedGen int) {
	if op.ReadOnly || spec == nil || strings.TrimSpace(spec.SeedRef) == "" || spec.SeedGeneration < 1 {
		return "", 0
	}
	if spec.Mode == "" || spec.Mode == CodeSyncModeNone || ValidateGitSHA(spec.CommitSHA) != nil {
		return "", 0
	}
	if err := ValidateCodeSyncSeed(*spec, op.SwarmID, op.TaskName, gen); err != nil {
		return "", 0
	}
	return spec.SeedRef, spec.SeedGeneration
}

func (w *remoteTaskWorktree) envVars() []string {
	if w == nil {
		return nil
	}
	var env []string
	if strings.TrimSpace(w.goCacheDir) != "" {
		env = append(env, EnvRemoteGoCache+"="+w.goCacheDir, "GOCACHE="+w.goCacheDir)
	}
	if strings.TrimSpace(w.goWorkPath) != "" {
		env = append(env, "GOWORK="+w.goWorkPath)
	}
	return env
}

// remoteRepoBundle couples one incoming CodeSyncSpec with optional preloaded git_bundle bytes.
type remoteRepoBundle struct {
	Spec        CodeSyncSpec
	BundleBytes []byte
	PreloadErr  error
}

func resolveLocalGitRepoDir(ctx context.Context, rawDir string) (topLevel, repoFP string) {
	localPath := workspaceURIToLocalPath(rawDir)
	if localPath == "" {
		return "", ""
	}
	st, err := os.Stat(localPath)
	if err != nil || !st.IsDir() {
		return "", ""
	}
	top, _, _, _, fp, err := worktree.RepoIdentity(ctx, localPath)
	if err != nil || strings.TrimSpace(top) == "" || strings.TrimSpace(fp) == "" {
		return "", ""
	}
	return filepath.Clean(top), strings.TrimSpace(fp)
}

func resolveLocalGitRepoFromURIsMatchingFP(ctx context.Context, wsURIs []string, wantFP string) (repoDir, repoFP string) {
	wantFP = strings.TrimSpace(wantFP)
	var firstDir, firstFP string
	for _, raw := range wsURIs {
		dir, fp := resolveLocalGitRepoDir(ctx, raw)
		if dir == "" {
			continue
		}
		if wantFP != "" && fp == wantFP {
			return dir, fp
		}
		if firstDir == "" {
			firstDir, firstFP = dir, fp
		}
	}
	if wantFP != "" {
		return "", ""
	}
	return firstDir, firstFP
}

func (h *InboundDaemonHandler) resolveInboundRepoForSpec(ctx context.Context, swarmID, taskName string, cs *CodeSyncSpec, workspaceURIs []string, allowFallback bool) (repoDir, repoFP string) {
	wantFP := ""
	if cs != nil {
		wantFP = strings.TrimSpace(cs.RepoFingerprint)
	}
	configured := h.resolveRepoDir(swarmID, taskName, "", "", cs)
	var cfgDir, cfgFP string
	if configured != "" {
		cfgDir, cfgFP = resolveLocalGitRepoDir(ctx, configured)
	}
	if wantFP != "" {
		if cfgDir != "" && cfgFP == wantFP {
			return cfgDir, cfgFP
		}
		if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, workspaceURIs, wantFP); dir != "" {
			return dir, fp
		}
		if swarmDir := h.resolveRepoDirForSwarm(ctx, swarmID, taskName, "", "", cs); swarmDir != "" {
			if dir, fp := resolveLocalGitRepoDir(ctx, swarmDir); dir != "" && fp == wantFP {
				return dir, fp
			}
		}
		if probedDir := h.resolveRepoDirForProbe(ctx, wantFP, workspaceURIs); probedDir != "" {
			if dir, fp := resolveLocalGitRepoDir(ctx, probedDir); dir != "" && fp == wantFP {
				return dir, fp
			}
		}
		if !allowFallback {
			return "", ""
		}
		if cfgDir != "" {
			return cfgDir, cfgFP
		}
		return resolveLocalGitRepoFromURIsMatchingFP(ctx, workspaceURIs, "")
	}
	if cfgDir != "" {
		return cfgDir, cfgFP
	}
	return resolveLocalGitRepoFromURIsMatchingFP(ctx, workspaceURIs, "")
}

func (h *InboundDaemonHandler) resolveInboundTaskGitRepo(ctx context.Context, op remoteOpMessage) (repoDir, repoFP string) {
	return h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, op.CodeSync, op.WorkspaceURIs, true)
}

func collectSiblingGoReplacesFromURIs(wtPath string, wsURIs []string) map[string]string {
	goModPath := filepath.Join(wtPath, "go.mod")
	parsed, err := parseGoModInfo(goModPath)
	if err != nil || len(parsed.localReplaces) == 0 {
		return nil
	}
	needMods := make(map[string]struct{}, len(parsed.localReplaces))
	for _, rep := range parsed.localReplaces {
		if rep.oldMod != "" && rep.oldMod != parsed.modulePath {
			needMods[rep.oldMod] = struct{}{}
		}
	}
	if len(needMods) == 0 {
		return nil
	}
	replaces := make(map[string]string)
	for _, rawURI := range wsURIs {
		localDir := workspaceURIToLocalPath(rawURI)
		if localDir == "" {
			continue
		}
		absDir, aErr := filepath.Abs(localDir)
		if aErr != nil {
			continue
		}
		absDir = filepath.Clean(absDir)
		if absDir == filepath.Clean(wtPath) {
			continue
		}
		sibMod, sErr := parseGoModInfo(filepath.Join(absDir, "go.mod"))
		if sErr != nil || sibMod.modulePath == "" {
			continue
		}
		if _, wanted := needMods[sibMod.modulePath]; wanted {
			replaces[sibMod.modulePath] = absDir
		}
	}
	if len(replaces) == 0 {
		return nil
	}
	return replaces
}

func (h *InboundDaemonHandler) acquireSharedROWorktrees(
	ctx context.Context,
	op remoteOpMessage,
	bundles []remoteRepoBundle,
) (*remoteTaskWorktree, error) {
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	roCache := h.getROWorktreeCache()
	if roCache == nil {
		return nil, errors.New("comlinkbridge: ro-cache unavailable")
	}

	// Normalize bundle list (include op.CodeSync if bundles was not populated).
	workBundles := bundles
	if len(workBundles) == 0 && op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		workBundles = []remoteRepoBundle{{Spec: *op.CodeSync}}
	}
	if len(workBundles) == 0 {
		return nil, nil
	}

	var (
		releases []func()
		mounts   []AppliedMultiRepoMount
		wsURIs   []string
	)
	releaseAll := func() {
		for _, fn := range releases {
			if fn != nil {
				fn()
			}
		}
	}

	multi := len(workBundles) > 1 || (len(workBundles) == 1 && strings.TrimSpace(workBundles[0].Spec.RelMount) != "")
	for i, b := range workBundles {
		if b.PreloadErr != nil {
			releaseAll()
			return nil, fmt.Errorf("remote read-only code_sync transfer failed: %w", b.PreloadErr)
		}
		if b.Spec.Mode == "" || b.Spec.Mode == CodeSyncModeNone {
			continue
		}
		baseRepoDir, baseRepoFP := h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, &b.Spec, op.WorkspaceURIs, !multi)
		if baseRepoDir == "" {
			releaseAll()
			return nil, fmt.Errorf("remote read-only code_sync entry[%d] (fp=%q): no matching local git repository found on worker host", i, b.Spec.RepoFingerprint)
		}
		if wantFP := strings.TrimSpace(b.Spec.RepoFingerprint); wantFP != "" && baseRepoFP != "" && baseRepoFP != wantFP {
			releaseAll()
			return nil, fmt.Errorf("remote read-only code_sync repo fingerprint mismatch: local=%s incoming=%s", baseRepoFP, wantFP)
		}
		if err := h.ensureInboundCommitReady(ctx, baseRepoDir, baseRepoFP, op, gen, b.Spec, b.BundleBytes); err != nil {
			releaseAll()
			return nil, err
		}
		roDir, rel, err := roCache.Acquire(ctx, baseRepoDir, baseRepoFP, b.Spec.CommitSHA)
		if err != nil {
			releaseAll()
			return nil, err
		}
		releases = append(releases, rel)
		absRO := roDir
		if abs, aErr := filepath.Abs(roDir); aErr == nil {
			absRO = filepath.Clean(abs)
		}
		wsURIs = append(wsURIs, "file://"+absRO)
		relMount := strings.TrimSpace(b.Spec.RelMount)
		if relMount == "" {
			relMount = filepath.Base(baseRepoDir)
		}
		mounts = append(mounts, AppliedMultiRepoMount{
			RelMount:    relMount,
			BaseRepoDir: baseRepoDir,
			MountDir:    absRO,
			RepoFP:      baseRepoFP,
			CommitSHA:   b.Spec.CommitSHA,
			Worktree:    true,
			Backend:     "ro-cache",
		})
	}
	if len(mounts) == 0 {
		releaseAll()
		return nil, nil
	}

	primary := mounts[0]
	if op.CodeSync != nil && strings.TrimSpace(op.CodeSync.RepoFingerprint) != "" {
		for _, m := range mounts {
			if m.RepoFP == strings.TrimSpace(op.CodeSync.RepoFingerprint) {
				primary = m
				break
			}
		}
	}
	goCacheDir := ensureRemoteGoCacheDir(primary.RepoFP)

	var goWorkPath string
	var goModDirs []string
	for _, m := range mounts {
		if st, err := os.Stat(filepath.Join(m.MountDir, "go.mod")); err == nil && !st.IsDir() {
			goModDirs = append(goModDirs, m.MountDir)
		}
	}
	extraReplaces := collectSiblingGoReplacesFromURIs(primary.MountDir, op.WorkspaceURIs)
	if len(goModDirs) >= 2 || len(extraReplaces) > 0 {
		safeSwarm := sanitizeIDToken(op.SwarmID)
		safeTask := sanitizeIDToken(op.TaskName)
		goWorkDir := filepath.Join(h.remoteWorktreesBaseDir(), safeSwarm, fmt.Sprintf("%s-g%d-%s-ro-gowork", safeTask, gen, generateRandomHex(6)))
		if res, gwErr := WriteTransientGoWork(goWorkDir, goModDirs, extraReplaces); gwErr == nil {
			goWorkPath = res.GoWorkPath
			_ = h.registerActiveWorktree("", res.GoWorkPath)
			_ = h.registerActiveWorktree("", res.GoWorkPath+".sum")
		}
	}

	var combinedOnce sync.Once
	combinedRelease := func() {
		combinedOnce.Do(releaseAll)
	}
	wt := &remoteTaskWorktree{
		repoDir:    primary.BaseRepoDir,
		repoFP:     primary.RepoFP,
		path:       primary.MountDir,
		uri:        "file://" + primary.MountDir,
		wsURIs:     wsURIs,
		baseSHA:    primary.CommitSHA,
		gen:        gen,
		goCacheDir: goCacheDir,
		goWorkPath: goWorkPath,
		backend:    "ro-cache",
		readOnly:   true,
		releaseRO:  combinedRelease,
	}
	if multi {
		wt.mounts = mounts
	}
	return wt, nil
}

func (h *InboundDaemonHandler) unpackRemoteTaskWorktrees(
	ctx context.Context,
	op remoteOpMessage,
	bundles []remoteRepoBundle,
) (*remoteTaskWorktree, error) {
	hasIncoming := len(bundles) > 0 || (op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone)
	if op.ReadOnly && hasIncoming {
		return h.acquireSharedROWorktrees(ctx, op, bundles)
	}
	if len(bundles) > 1 || (len(bundles) == 1 && strings.TrimSpace(bundles[0].Spec.RelMount) != "") {
		return h.createRemoteMultiRepoWorktree(ctx, op, bundles)
	}
	var bundleBytes []byte
	if len(bundles) == 1 {
		if bundles[0].PreloadErr != nil {
			return nil, fmt.Errorf("remote worker code_sync transfer failed: %w", bundles[0].PreloadErr)
		}
		bundleBytes = bundles[0].BundleBytes
		if op.CodeSync == nil {
			specCopy := bundles[0].Spec
			op.CodeSync = &specCopy
		}
	}
	hasIncomingCS := op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone
	baseRepoDir, baseRepoFP := h.resolveInboundTaskGitRepo(ctx, op)
	if baseRepoDir == "" {
		if hasIncomingCS {
			return nil, errors.New("remote worker task carried code_sync but no matching local git repository was found on worker host")
		}
		return nil, nil
	}
	if hasIncomingCS && strings.TrimSpace(op.CodeSync.RepoFingerprint) != "" && baseRepoFP != "" && strings.TrimSpace(op.CodeSync.RepoFingerprint) != baseRepoFP {
		return nil, fmt.Errorf("remote worker code_sync repo fingerprint mismatch: local=%s incoming=%s", baseRepoFP, op.CodeSync.RepoFingerprint)
	}
	return h.createRemoteTaskWorktree(ctx, baseRepoDir, baseRepoFP, op, bundleBytes)
}

func (h *InboundDaemonHandler) createRemoteMultiRepoWorktree(
	ctx context.Context,
	op remoteOpMessage,
	bundles []remoteRepoBundle,
) (*remoteTaskWorktree, error) {
	if len(bundles) == 0 {
		return nil, nil
	}
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	entries := make([]MultiRepoApplyEntry, 0, len(bundles))
	for i, b := range bundles {
		if b.PreloadErr != nil {
			return nil, fmt.Errorf("multi-repo entry[%d] code_sync transfer failed: %w", i, b.PreloadErr)
		}
		baseRepoDir, baseRepoFP := h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, &b.Spec, op.WorkspaceURIs, false)
		if baseRepoDir == "" {
			return nil, fmt.Errorf("multi-repo entry[%d] (fp=%q mount=%q): no matching local git repository found on worker host",
				i, b.Spec.RepoFingerprint, b.Spec.RelMount)
		}
		if wantFP := strings.TrimSpace(b.Spec.RepoFingerprint); wantFP != "" && baseRepoFP != wantFP {
			return nil, fmt.Errorf("multi-repo entry[%d] repo fingerprint mismatch: local=%s incoming=%s", i, baseRepoFP, wantFP)
		}
		entries = append(entries, MultiRepoApplyEntry{
			RelMount:       b.Spec.RelMount,
			RepoDir:        baseRepoDir,
			Spec:           b.Spec,
			BundleBytes:    b.BundleBytes,
			MaxBundleBytes: h.maxTransferBytes,
			LocalGitRemote: h.gitRemote,
		})
	}

	safeSwarm := sanitizeIDToken(op.SwarmID)
	safeTask := sanitizeIDToken(op.TaskName)
	nonce := generateRandomHex(6)
	wsRoot := filepath.Join(h.remoteWorktreesBaseDir(), safeSwarm, fmt.Sprintf("%s-g%d-%s", safeTask, gen, nonce), "ws")

	applied, err := ApplyMultiRepoCodeSync(ctx, ApplyMultiRepoCodeSyncRequest{
		WorkspaceRoot:    wsRoot,
		SwarmID:          op.SwarmID,
		TaskName:         op.TaskName,
		Generation:       gen,
		Entries:          entries,
		WriteGoWork:      true,
		OverlayBaseCache: h.getOverlayBaseCache(),
		BackendMode:      worktree.ResolveBackendMode(),
	})
	if err != nil {
		return nil, err
	}
	for i, m := range applied.Mounts {
		if !h.registerActiveWorktreeEntry(activeRemoteWorktree{
			repoDir:     m.BaseRepoDir,
			wtPath:      m.MountDir,
			backend:     m.Backend,
			slotDir:     m.OverlaySlotDir,
			releaseBase: m.ReleaseBase,
		}) {
			for j := 0; j < i; j++ {
				h.mu.Lock()
				delete(h.activeWorktrees, applied.Mounts[j].MountDir)
				h.mu.Unlock()
			}
			CleanupAppliedMultiRepoWorktrees(applied)
			return nil, context.Canceled
		}
	}
	if applied.GoWorkPath != "" {
		_ = h.registerActiveWorktree("", applied.GoWorkPath)
		_ = h.registerActiveWorktree("", applied.GoWorkPath+".sum")
	}

	primary := applied.Mounts[0]
	if op.CodeSync != nil && strings.TrimSpace(op.CodeSync.RepoFingerprint) != "" {
		for _, m := range applied.Mounts {
			if m.RepoFP == strings.TrimSpace(op.CodeSync.RepoFingerprint) {
				primary = m
				break
			}
		}
	}
	wsURIs := make([]string, 0, len(applied.Mounts))
	for _, m := range applied.Mounts {
		wsURIs = append(wsURIs, "file://"+m.MountDir)
	}
	goCacheDir := ensureRemoteGoCacheDir(primary.RepoFP)
	var seedRef string
	var seedGen int
	for i := range bundles {
		spec := &bundles[i].Spec
		if spec.CommitSHA == primary.CommitSHA && (spec.RepoFingerprint == "" || spec.RepoFingerprint == primary.RepoFP) {
			seedRef, seedGen = inboundTaskSeed(op, spec, gen)
			break
		}
	}
	return &remoteTaskWorktree{
		repoDir:    primary.BaseRepoDir,
		repoFP:     primary.RepoFP,
		path:       primary.MountDir,
		wsRoot:     wsRoot,
		uri:        "file://" + primary.MountDir,
		wsURIs:     wsURIs,
		baseSHA:    primary.CommitSHA,
		gen:        gen,
		goCacheDir: goCacheDir,
		goWorkPath: applied.GoWorkPath,
		mounts:     applied.Mounts,
		seedRef:    seedRef,
		seedGen:    seedGen,
	}, nil
}

func (h *InboundDaemonHandler) createRemoteTaskWorktree(
	ctx context.Context,
	baseRepoDir, baseRepoFP string,
	op remoteOpMessage,
	codeSyncBundle []byte,
) (*remoteTaskWorktree, error) {
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	safeSwarm := sanitizeIDToken(op.SwarmID)
	safeTask := sanitizeIDToken(op.TaskName)
	nonce := generateRandomHex(6)
	wtRoot := filepath.Join(h.remoteWorktreesBaseDir(), safeSwarm, fmt.Sprintf("%s-g%d-%s", safeTask, gen, nonce))

	hasIncomingCS := op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone
	targetSHA := ""
	var isoRefToClean string
	if hasIncomingCS {
		if err := h.ensureInboundCommitReady(ctx, baseRepoDir, baseRepoFP, op, gen, *op.CodeSync, codeSyncBundle); err != nil {
			return nil, err
		}
		targetSHA = op.CodeSync.CommitSHA
		if isoRef, rErr := buildIsolatedBundleFetchRef(op.SwarmID, op.TaskName, gen); rErr == nil {
			isoRefToClean = isoRef
		}
	} else {
		var err error
		targetSHA, err = resolveCommitSHA(ctx, baseRepoDir, "HEAD")
		if err != nil {
			return nil, fmt.Errorf("resolve base repo HEAD: %w", err)
		}
	}
	cleanupIsoRef := func() {
		if isoRefToClean == "" {
			return
		}
		if uLock, lErr := lockGitCommonDir(ctx, baseRepoDir); lErr == nil {
			_, _ = runHardenedGit(ctx, baseRepoDir, "update-ref", "-d", "--", isoRefToClean)
			uLock()
		}
	}

	var (
		workPath       string
		backendUsed    = worktree.BackendWorktree
		overlaySlotDir string
		releaseBase    func()
	)
	backendMode := worktree.ResolveBackendMode()
	if backendMode != worktree.BackendWorktree {
		ovRes, ovErr := worktree.ProvisionOverlayGitWorktree(ctx, worktree.ProvisionOverlayWorktreeRequest{
			BaseRepoDir:   baseRepoDir,
			RepoFP:        baseRepoFP,
			CommitSHA:     targetSHA,
			SlotDir:       wtRoot,
			GitFlags:      worktree.UntrustedGitFlags,
			AllowSymlinks: false,
			LockCommonGitDir: func(lctx context.Context) (func(), error) {
				return lockGitCommonDir(lctx, baseRepoDir)
			},
			BaseCache: h.getOverlayBaseCache(),
		})
		if ovErr == nil {
			cleanupIsoRef()
			if !h.registerActiveWorktreeEntry(activeRemoteWorktree{
				repoDir:     baseRepoDir,
				wtPath:      ovRes.MergedDir,
				backend:     worktree.BackendOverlay,
				slotDir:     ovRes.SlotDir,
				releaseBase: ovRes.ReleaseBase,
			}) {
				cleanupRemoteWorktreeRecord(activeRemoteWorktree{
					repoDir:     baseRepoDir,
					wtPath:      ovRes.MergedDir,
					backend:     worktree.BackendOverlay,
					slotDir:     ovRes.SlotDir,
					releaseBase: ovRes.ReleaseBase,
				})
				return nil, context.Canceled
			}
			workPath = ovRes.MergedDir
			backendUsed = worktree.BackendOverlay
			overlaySlotDir = ovRes.SlotDir
			releaseBase = ovRes.ReleaseBase
		} else if backendMode == worktree.BackendOverlay {
			cleanupIsoRef()
			return nil, fmt.Errorf("provision fuse-overlayfs worktree (mode=overlay): %w", ovErr)
		} else {
			log.Printf("[comlinkbridge/overlay] falling back to git worktree (swarm=%s task=%s): %v", op.SwarmID, op.TaskName, ovErr)
		}
	}

	if workPath == "" {
		unlock, err := lockGitCommonDir(ctx, baseRepoDir)
		if err != nil {
			cleanupIsoRef()
			return nil, fmt.Errorf("lock remote repo git dir: %w", err)
		}
		if err = os.MkdirAll(filepath.Dir(wtRoot), 0o700); err == nil {
			_, err = runHardenedGit(ctx, baseRepoDir, "worktree", "add", "--detach", "--", wtRoot, targetSHA)
		}
		unlock()
		cleanupIsoRef()
		if err != nil {
			_ = os.RemoveAll(wtRoot)
			return nil, fmt.Errorf("create isolated detached worktree: %w", err)
		}
		if !h.registerActiveWorktree(baseRepoDir, wtRoot) {
			cleanupRemoteWorktree(baseRepoDir, wtRoot)
			return nil, context.Canceled
		}
		resolvedHead, err := resolveCommitSHA(ctx, wtRoot, "HEAD")
		if err != nil || resolvedHead != targetSHA {
			h.removeActiveWorktree(wtRoot)
			return nil, fmt.Errorf("verify isolated worktree HEAD=%s (want %s): %v", resolvedHead, targetSHA, err)
		}
		workPath = wtRoot
	}

	absWT := workPath
	if abs, aErr := filepath.Abs(workPath); aErr == nil {
		absWT = filepath.Clean(abs)
	}
	goCacheDir := ensureRemoteGoCacheDir(baseRepoFP)

	var goWorkPath string
	if extraReplaces := collectSiblingGoReplacesFromURIs(absWT, op.WorkspaceURIs); len(extraReplaces) > 0 {
		goWorkDir := wtRoot + "-gowork"
		if res, gwErr := WriteTransientGoWork(goWorkDir, []string{absWT}, extraReplaces); gwErr == nil {
			goWorkPath = res.GoWorkPath
			_ = h.registerActiveWorktree("", res.GoWorkPath)
			_ = h.registerActiveWorktree("", res.GoWorkPath+".sum")
		}
	}

	// A gen+1 dispatch seeded from the prior deliverable (TargetRev = g<prev>/out) lands here with
	// targetSHA == that deliverable commit: the detached worktree (or overlay upper layer) is a
	// normal writable checkout, so the worker can patch incrementally and `git commit` on top;
	// reverse code_sync then bundles only <seed>..HEAD back to the parent.
	var seedRef string
	var seedGen int
	if hasIncomingCS {
		if seedRef, seedGen = inboundTaskSeed(op, op.CodeSync, gen); seedRef != "" {
			log.Printf("[comlinkbridge/inbound_runner] worktree pre-seeded from g%d/out (%s) (swarm=%s task=%s gen=%d backend=%s)",
				seedGen, shortSeedSHA(targetSHA), op.SwarmID, op.TaskName, gen, backendUsed)
		}
	}

	return &remoteTaskWorktree{
		repoDir:        baseRepoDir,
		repoFP:         baseRepoFP,
		path:           workPath,
		uri:            "file://" + absWT,
		wsURIs:         []string{"file://" + absWT},
		baseSHA:        targetSHA,
		gen:            gen,
		goCacheDir:     goCacheDir,
		goWorkPath:     goWorkPath,
		backend:        backendUsed,
		overlaySlotDir: overlaySlotDir,
		releaseBase:    releaseBase,
		seedRef:        seedRef,
		seedGen:        seedGen,
	}, nil
}

func (h *InboundDaemonHandler) captureRemoteTaskReverseCodeSync(
	ctx context.Context,
	meta InboundMessageContext,
	op remoteOpMessage,
	wt *remoteTaskWorktree,
) (*PreparedCodeSync, error) {
	if wt == nil || strings.TrimSpace(wt.path) == "" {
		return nil, nil
	}
	dirty, err := IsWorktreeDirty(ctx, wt.path)
	if err != nil {
		return nil, fmt.Errorf("inspect isolated worktree dirty state: %w", err)
	}
	headSHA, err := resolveCommitSHA(ctx, wt.path, "HEAD")
	if err != nil {
		return nil, fmt.Errorf("resolve isolated worktree HEAD: %w", err)
	}
	if !dirty && headSHA == wt.baseSHA {
		return nil, nil
	}

	maxTips := MaxRepoSyncTipsFromEnv()
	seenTips := make(map[string]struct{}, maxTips)
	peerTips := make([]string, 0, maxTips)
	addTip := func(sha string) {
		sha = strings.TrimSpace(sha)
		if sha == "" || len(peerTips) >= maxTips || ValidateGitSHA(sha) != nil {
			return
		}
		if _, dup := seenTips[sha]; dup {
			return
		}
		seenTips[sha] = struct{}{}
		peerTips = append(peerTips, sha)
	}
	if h.fed != nil && wt.repoFP != "" && strings.TrimSpace(meta.PeerNumber) != "" {
		probeCtx, probeCancel := context.WithTimeout(ctx, defaultRepoSyncProbeTimeout)
		probedTips, probeErr := h.fed.ProbeRepoHeadsWithURIs(probeCtx, meta.PeerNumber, wt.repoFP, op.WorkspaceURIs)
		probeCancel()
		if probeErr == nil {
			for _, tip := range probedTips {
				addTip(tip)
			}
		}
	}
	if op.CodeSync != nil {
		addTip(op.CodeSync.CommitSHA)
		addTip(op.CodeSync.BaseSHA)
	}
	addTip(wt.baseSHA)

	peerSupportsGitRef := false
	if h.fed != nil && strings.TrimSpace(meta.PeerNumber) != "" {
		if capInfo, ok := h.fed.PeerCapacity(meta.PeerNumber); ok {
			peerSupportsGitRef = capInfo.SupportsGitRefRemote
		}
	}

	scopedPaths := append([]string(nil), op.OwnedPaths...)
	excludePaths := append(append([]string(nil), DefaultArtifactExcludePaths...), "go.work", "go.work.sum")
	checkpointMsg := fmt.Sprintf("nectere: remote worker %s/%s/g%d", op.SwarmID, op.TaskName, wt.gen)
	prepared, err := PrepareWorkspaceSnapshot(ctx, PrepareWorkspaceSnapshotRequest{
		Mode:                     CodeSyncModeGitBundle,
		RepoDir:                  wt.path,
		SwarmID:                  op.SwarmID,
		TaskName:                 op.TaskName,
		Generation:               wt.gen,
		Direction:                CodeSyncDirectionOut,
		PeerTips:                 peerTips,
		ScopedPaths:              scopedPaths,
		ExcludePaths:             excludePaths,
		AutoCheckpoint:           true,
		AutoCheckpointWorkspace:  len(scopedPaths) == 0,
		CheckpointMessage:        checkpointMsg,
		MaxBundleBytes:           h.maxTransferBytes,
		LocalGitRemote:           h.gitRemote,
		PeerSupportsGitRefRemote: peerSupportsGitRef,
	})
	if err != nil {
		return nil, err
	}
	// If only excluded artifacts (bin/, dist/, sidecars/) or out-of-scope files were dirty
	// and HEAD never moved past baseSHA, skip reverse sync cleanly.
	if prepared != nil && prepared.Spec.Mode == CodeSyncModeGitBundle &&
		prepared.Spec.CommitSHA == wt.baseSHA && prepared.Spec.TransferID == "" && len(prepared.BundleBytes) == 0 {
		return nil, nil
	}
	return prepared, nil
}

func appendCodeSyncSummaryLine(summary, swarmID, taskName string, gen int, spec CodeSyncSpec) string {
	stagingRef := strings.TrimSpace(spec.RefName)
	if stagingRef == "" {
		if ref, err := BuildDisjointRefName(swarmID, taskName, gen, CodeSyncDirectionOut); err == nil {
			stagingRef = ref
		}
	}
	if stagingRef == "" {
		return summary
	}
	shortSHA := strings.TrimSpace(spec.CommitSHA)
	if len(shortSHA) > 12 {
		shortSHA = shortSHA[:12]
	}
	refLine := fmt.Sprintf("[code_sync: %s @ %s (%s)]", stagingRef, shortSHA, spec.Mode)
	trimmed := strings.TrimSpace(summary)
	if trimmed == "" {
		return refLine
	}
	return trimmed + "\n" + refLine
}

func collectInboundTaskCodeSyncSpecs(op remoteOpMessage) []CodeSyncSpec {
	if op.CodeSync == nil && len(op.CodeSyncs) == 0 {
		return nil
	}
	specs := make([]CodeSyncSpec, 0, len(op.CodeSyncs)+1)
	addSpec := func(cand CodeSyncSpec) {
		for i := range specs {
			prev := &specs[i]
			if cand == *prev {
				return
			}
			sameTID := cand.TransferID != "" && cand.TransferID == prev.TransferID
			sameRepo := cand.RepoFingerprint != "" &&
				cand.RepoFingerprint == prev.RepoFingerprint &&
				cand.CommitSHA == prev.CommitSHA &&
				cand.Mode == prev.Mode
			compatibleMount := cand.RelMount == prev.RelMount || cand.RelMount == "" || prev.RelMount == ""
			if (sameTID || sameRepo) && compatibleMount {
				if prev.RelMount == "" && cand.RelMount != "" {
					prev.RelMount = cand.RelMount
				}
				if prev.TransferID == "" && cand.TransferID != "" {
					prev.TransferID = cand.TransferID
				}
				return
			}
		}
		specs = append(specs, cand)
	}
	if op.CodeSync != nil {
		addSpec(*op.CodeSync)
	}
	for _, spec := range op.CodeSyncs {
		addSpec(spec)
	}
	return specs
}

func preloadInboundTaskBundles(fed *FederationBridge, peerNumber string, op remoteOpMessage, drainOnly bool) []remoteRepoBundle {
	specs := collectInboundTaskCodeSyncSpecs(op)
	if len(specs) == 0 {
		return nil
	}
	type cachedTransfer struct {
		data []byte
		err  error
	}
	taken := make(map[string]cachedTransfer, len(specs))
	takeTransfer := func(tid string) ([]byte, error) {
		if c, ok := taken[tid]; ok {
			return c.data, c.err
		}
		kind, _, data, ok := fed.TakeCompletedTransfer(peerNumber, tid)
		var err error
		if !ok {
			err = fmt.Errorf("missing completed git_bundle transfer %q from peer %.16s", tid, peerNumber)
		} else if kind != "" && kind != ChunkKindGitBundle {
			err = fmt.Errorf("transfer %q has kind %q, want %q", tid, kind, ChunkKindGitBundle)
		}
		taken[tid] = cachedTransfer{data: data, err: err}
		return data, err
	}

	if drainOnly {
		if fed != nil {
			for _, spec := range specs {
				if tid := strings.TrimSpace(spec.TransferID); tid != "" {
					if _, seen := taken[tid]; !seen {
						_, _, _, _ = fed.TakeCompletedTransfer(peerNumber, tid)
						taken[tid] = cachedTransfer{}
					}
				}
			}
		}
		return nil
	}

	bundles := make([]remoteRepoBundle, 0, len(specs))
	for _, spec := range specs {
		var data []byte
		var preloadErr error
		if tid := strings.TrimSpace(spec.TransferID); tid != "" && fed != nil {
			if spec.Mode == "" || spec.Mode == CodeSyncModeNone {
				if _, seen := taken[tid]; !seen {
					_, _, _, _ = fed.TakeCompletedTransfer(peerNumber, tid)
					taken[tid] = cachedTransfer{}
				}
			} else {
				data, preloadErr = takeTransfer(tid)
			}
		}
		bundles = append(bundles, remoteRepoBundle{
			Spec:        spec,
			BundleBytes: data,
			PreloadErr:  preloadErr,
		})
	}
	return bundles
}

func (h *InboundDaemonHandler) dispatchInboundTaskAsync(meta InboundMessageContext, op remoteOpMessage) error {
	key := inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    strings.TrimSpace(op.SwarmID),
		memberName: normalizeMember(op.MemberName),
		taskName:   strings.TrimSpace(op.TaskName),
		generation: op.Generation,
		opKind:     OpTaskDispatch,
	}
	handle, started, err := h.beginInboundExec(key)
	if err != nil {
		return err
	}
	if !started {
		_ = preloadInboundTaskBundles(h.fed, meta.PeerNumber, op, true)
		log.Printf("[comlinkbridge/inbound_runner] deduplicated task_dispatch (peer=%.16s swarm=%s member=%s task=%s gen=%d)",
			key.peerNumber, key.swarmID, key.memberName, key.taskName, key.generation)
		return nil
	}
	// Consume all incoming git_bundle transfers (primary + sibling CodeSyncs) synchronously
	// so they cannot be evicted while queued on execSem before executeInboundTask runs.
	bundles := preloadInboundTaskBundles(h.fed, meta.PeerNumber, op, false)
	h.kickoffPreloadedBundleImports(op, bundles)
	go func() {
		recordDone := false
		defer func() {
			h.finishInboundExec(key, handle, recordDone)
		}()
		recordDone = h.executeInboundTask(meta, op, bundles, handle)
	}()
	return nil
}

func (h *InboundDaemonHandler) dispatchInboundReviewAsync(meta InboundMessageContext, op remoteOpMessage) error {
	key := inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    strings.TrimSpace(op.SwarmID),
		memberName: normalizeMember(op.MemberName),
		taskName:   strings.TrimSpace(op.TaskName),
		generation: op.Generation,
		opKind:     OpReviewRequest,
	}
	handle, started, err := h.beginInboundExec(key)
	if err != nil {
		return err
	}
	if !started {
		_ = preloadInboundTaskBundles(h.fed, meta.PeerNumber, op, true)
		log.Printf("[comlinkbridge/inbound_runner] deduplicated review_request (peer=%.16s swarm=%s member=%s task=%s gen=%d)",
			key.peerNumber, key.swarmID, key.memberName, key.taskName, key.generation)
		return nil
	}
	// Consume all incoming git_bundle transfers synchronously so they cannot be
	// evicted while queued on execSem before executeInboundReview runs.
	bundles := preloadInboundTaskBundles(h.fed, meta.PeerNumber, op, false)
	h.kickoffPreloadedBundleImports(op, bundles)
	go func() {
		recordDone := false
		defer func() {
			h.finishInboundExec(key, handle, recordDone)
		}()
		recordDone = h.executeInboundReview(meta, op, bundles, handle)
	}()
	return nil
}

func (h *InboundDaemonHandler) executeInboundTask(meta InboundMessageContext, op remoteOpMessage, bundles []remoteRepoBundle, handle *inboundRunHandle) bool {
	baseCtx := h.execCtx
	if handle != nil && handle.ctx != nil {
		baseCtx = handle.ctx
	}
	releaseMember, ok := h.acquireMemberLock(baseCtx, meta.PeerNumber, op.SwarmID, op.MemberName)
	if !ok {
		return false
	}
	defer releaseMember()
	select {
	case h.execSem <- struct{}{}:
		defer func() { <-h.execSem }()
	case <-baseCtx.Done():
		return false
	}
	if h.isRunCanceled(handle) {
		return false
	}

	runCtx, cancel := context.WithTimeout(baseCtx, h.taskTimeout)
	defer cancel()

	resolved := resolveInboundModel(runCtx, h.opts.LS, op, false)
	if handle != nil {
		handle.setCurrentModel(resolved.Enum, resolved.Label)
	}
	att := buildInboundAttestation(op, resolved)
	effectivePolicy := clampInboundPermissionPolicy(op.PermissionPolicy, h.opts.PermissionPolicy, op.ReadOnly, false)
	fallbackDir := h.resolveRepoDir(op.SwarmID, op.TaskName, "", "", op.CodeSync)
	wsURIs := filterLocalWorkspaceURIs(op.WorkspaceURIs, fallbackDir)

	agentName := nonEmptyString(op.Agent, defaultWorkerAgentName)
	memberNorm := normalizeMember(op.MemberName)

	sendFailure := func(reason string, tokenUsage map[string]uint64, usageDetail *lsclient.TokenUsage) {
		if h.isClosing() || h.fed == nil {
			return
		}
		sendCtx, sendCancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
		defer sendCancel()
		summary := firstLineSummary(reason, 240)
		if err := h.fed.SendWorkReport(sendCtx, meta.PeerNumber, WorkReportRequest{
			SwarmID:     op.SwarmID,
			MemberName:  op.MemberName,
			TaskName:    op.TaskName,
			Generation:  op.Generation,
			Content:     reason,
			Summary:     summary,
			Outcome:     nex.WorkFailedSafely,
			Attestation: att,
			TokenUsage:  tokenUsage,
			UsageDetail: usageDetail,
		}); err != nil {
			log.Printf("[comlinkbridge/inbound_runner] SendWorkReport(failed_safely swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
		}
	}

	if h.isRunCanceled(handle) {
		return false
	}
	if op.ArtifactPacketRef != nil && op.ArtifactPreview == "" {
		verified, err := h.fetchInboundArtifactPacket(runCtx, meta, *op.ArtifactPacketRef, op.ArtifactSHA256)
		if err != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] packet_mesh task artifact verification failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
			sendFailure(fmt.Sprintf("remote worker packet_mesh artifact verification failed: %v", err), nil, nil)
			return true
		}
		op.ArtifactPreview = string(verified.Payload)
	}

	var taskWT *remoteTaskWorktree
	hasIncomingCS := len(bundles) > 0 || (op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone)
	if !op.ReadOnly || hasIncomingCS {
		wt, wtErr := h.unpackRemoteTaskWorktrees(runCtx, op, bundles)
		if wtErr != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] isolated worktree setup failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, wtErr)
			sendFailure(fmt.Sprintf("remote worker isolated git worktree setup failed: %v", wtErr), nil, nil)
			return true
		}
		if wt != nil {
			taskWT = wt
			defer func() {
				if taskWT != nil {
					h.removeTaskWorktrees(taskWT)
				}
			}()
			if len(taskWT.wsURIs) > 0 {
				wsURIs = append([]string(nil), taskWT.wsURIs...)
			} else {
				wsURIs = []string{taskWT.uri}
			}
		}
	}
	if h.isRunCanceled(handle) {
		return false
	}

	cascadeID, err := h.opts.LS.StartCascade(runCtx, lsclient.StartCascadeParams{
		AgentName:      agentName,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  wsURIs,
		Tags:           BuildRemoteSingleTaskTags(op.SwarmID, op.MemberName, op.TaskName, false, h.hasRemoteSingleTaskBridge(op.SwarmID)),
		Title:          fmt.Sprintf("[Nectere Remote @%s] %s", memberNorm, truncateRunes(op.TaskName, 48)),
	})
	if err != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] worker StartCascade failed (swarm=%s member=%s task=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, err)
		sendFailure(fmt.Sprintf("remote worker StartCascade failed: %v", err), nil, nil)
		return true
	}

	if !h.attachRunCascade(handle, cascadeID) {
		cancelCascadeBounded(h.opts.LS, cascadeID)
		return false
	}
	defer h.unregisterActiveCascade(cascadeID)

	prompt := buildInboundWorkerPromptWithWorktree(op, effectivePolicy, taskWT)
	msgID := fmt.Sprintf("comlink-in-%s-%s-%s-g%d-task",
		sanitizeIDToken(op.SwarmID), sanitizeIDToken(memberNorm), sanitizeIDToken(op.TaskName), op.Generation)
	if err := h.opts.LS.SendUserCascadeMessage(runCtx, lsclient.SendMessageParams{
		CascadeID:       cascadeID,
		Prompt:          prompt,
		PlanModel:       resolved.Enum,
		ClientMessageID: msgID,
	}); err != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			h.ensureRunCascadeCanceled(handle, cascadeID)
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] worker SendUserCascadeMessage failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, err)
		usageDetail := collectCascadeTokenUsageDetail(h.execCtx, h.opts.LS, cascadeID)
		sendFailure(fmt.Sprintf("remote worker SendUserCascadeMessage failed: %v", err), tokenUsageDetailToMap(usageDetail), usageDetail)
		return true
	}

	snap, waitErr := h.driveInboundCascade(runCtx, handle, cascadeID, effectivePolicy)
	if waitErr != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			h.ensureRunCascadeCanceled(handle, cascadeID)
			return false
		}
		if errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			cancelCascadeBounded(h.opts.LS, cascadeID)
		}
		usageDetail := collectCascadeTokenUsageDetail(h.execCtx, h.opts.LS, cascadeID)
		log.Printf("[comlinkbridge/inbound_runner] worker execution failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, waitErr)
		sendFailure(fmt.Sprintf("remote worker execution failed: %v", waitErr), tokenUsageDetailToMap(usageDetail), usageDetail)
		return true
	}

	if h.isClosing() || h.isRunCanceled(handle) {
		return false
	}

	if handle != nil && handle.switchEpoch.Load() > 0 {
		if curEnum, curLabel := handle.currentModel(); curEnum != "" {
			if updated := buildInboundAttestation(op, lsclient.ResolvedModel{Enum: curEnum, Label: curLabel}); updated != nil {
				att = updated
			}
		}
	}

	usageDetail := collectCascadeTokenUsageDetail(h.execCtx, h.opts.LS, cascadeID)
	tokenUsage := tokenUsageDetailToMap(usageDetail)
	lastReply := ""
	lastError := ""
	if snap != nil {
		lastReply = strings.TrimSpace(snap.LastReply)
		lastError = strings.TrimSpace(snap.LastError)
	}
	if lastReply == "" {
		reason := "remote worker completed with empty reply"
		if lastError != "" {
			reason = fmt.Sprintf("remote worker executor error: %s", lastError)
		}
		sendFailure(reason, tokenUsage, usageDetail)
		return true
	}

	content, summary, outcome := parseWorkerReportReply(lastReply)
	slot := ""
	if outcome == nex.WorkCompleted && len(op.Outputs) > 0 {
		slot = strings.TrimSpace(op.Outputs[0])
	}

	var preparedCS *PreparedCodeSync
	if !op.ReadOnly && taskWT != nil && !taskWT.readOnly && (outcome == nex.WorkCompleted || outcome == nex.WorkAttempted) {
		syncCtx, syncCancel := context.WithTimeout(h.execCtx, defaultInboundCodeSyncSendTimeout)
		cs, syncErr := h.captureRemoteTaskReverseCodeSync(syncCtx, meta, op, taskWT)
		syncCancel()
		if syncErr != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] reverse code_sync failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, syncErr)
			sendFailure(fmt.Sprintf("remote worker reverse code_sync failed: %v", syncErr), tokenUsage, usageDetail)
			return true
		}
		if cs != nil && cs.Spec.Mode != "" && cs.Spec.Mode != CodeSyncModeNone {
			preparedCS = cs
			summary = appendCodeSyncSummaryLine(summary, op.SwarmID, op.TaskName, taskWT.gen, cs.Spec)
		}
	}

	// Release read-only ro-cache ref BEFORE emitting OpWorkReport so any immediate
	// follow-up review on the same host observes refCount==0 and runs git status verification.
	if taskWT != nil && taskWT.readOnly {
		h.removeTaskWorktrees(taskWT)
		taskWT = nil
	}

	if h.fed != nil && !h.isRunCanceled(handle) {
		reportTimeout := defaultInboundReportSendTimeout
		if preparedCS != nil {
			reportTimeout = defaultInboundCodeSyncSendTimeout
		}
		req := WorkReportRequest{
			SwarmID:     op.SwarmID,
			MemberName:  op.MemberName,
			TaskName:    op.TaskName,
			Generation:  op.Generation,
			Slot:        slot,
			Content:     content,
			Summary:     summary,
			Outcome:     outcome,
			Attestation: att,
			TokenUsage:  tokenUsage,
			UsageDetail: usageDetail,
			CodeSync:    preparedCS,
		}
		var lastSendErr error
		for attempt := 1; attempt <= defaultInboundReportMaxAttempts; attempt++ {
			if h.isClosing() || h.isRunCanceled(handle) {
				break
			}
			sendCtx, sendCancel := context.WithTimeout(h.execCtx, reportTimeout)
			lastSendErr = h.fed.SendWorkReport(sendCtx, meta.PeerNumber, req)
			sendCancel()
			if lastSendErr == nil || errors.Is(lastSendErr, context.Canceled) || strings.Contains(lastSendErr.Error(), "no comlink circuit") {
				break
			}
			log.Printf("[comlinkbridge/inbound_runner] SendWorkReport attempt %d/%d failed (swarm=%s member=%s task=%s): %v",
				attempt, defaultInboundReportMaxAttempts, op.SwarmID, memberNorm, op.TaskName, lastSendErr)
			if attempt < defaultInboundReportMaxAttempts {
				backoff := time.Duration(attempt*attempt) * 2 * time.Second
				timer := time.NewTimer(backoff)
				select {
				case <-timer.C:
				case <-h.execCtx.Done():
					timer.Stop()
					return false
				}
			}
		}
	}
	return true
}

func (h *InboundDaemonHandler) executeInboundReview(meta InboundMessageContext, op remoteOpMessage, bundles []remoteRepoBundle, handle *inboundRunHandle) bool {
	baseCtx := h.execCtx
	if handle != nil && handle.ctx != nil {
		baseCtx = handle.ctx
	}
	releaseMember, ok := h.acquireMemberLock(baseCtx, meta.PeerNumber, op.SwarmID, op.MemberName)
	if !ok {
		return false
	}
	defer releaseMember()
	select {
	case h.execSem <- struct{}{}:
		defer func() { <-h.execSem }()
	case <-baseCtx.Done():
		return false
	}
	if h.isRunCanceled(handle) {
		return false
	}

	runCtx, cancel := context.WithTimeout(baseCtx, h.taskTimeout)
	defer cancel()

	resolved := resolveInboundModel(runCtx, h.opts.LS, op, true)
	att := buildInboundAttestation(op, resolved)
	// Verifiers are ALWAYS clamped <= bounded_research (read-only), even if op or host allows yolo.
	effectivePolicy := clampInboundPermissionPolicy(op.PermissionPolicy, h.opts.PermissionPolicy, true, true)
	fallbackDir := h.resolveRepoDir(op.SwarmID, op.TaskName, "", "", op.CodeSync)
	wsURIs := filterLocalWorkspaceURIs(op.WorkspaceURIs, fallbackDir)

	agentName := nonEmptyString(op.Agent, defaultVerifierAgentName)
	memberNorm := normalizeMember(op.MemberName)

	sendReview := func(dissent bool, assessment string) {
		if h.isClosing() || h.fed == nil {
			return
		}
		assessment = strings.TrimSpace(assessment)
		if assessment == "" {
			if dissent {
				assessment = "fail-closed dissent: remote verifier provided no assessment"
			} else {
				assessment = "Approved by remote verifier."
			}
		}
		assessment = truncateRunes(assessment, maxReviewAssessmentRunes)
		reviewReq := WitnessReviewRequest{
			SwarmID:     op.SwarmID,
			MemberName:  op.MemberName,
			TaskName:    op.TaskName,
			Dissent:     dissent,
			Assessment:  assessment,
			Attestation: att,
		}
		for attempt := 1; attempt <= defaultInboundReportMaxAttempts; attempt++ {
			if h.isClosing() {
				break
			}
			sendCtx, sendCancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
			err := h.fed.SendWitnessReview(sendCtx, meta.PeerNumber, reviewReq)
			sendCancel()
			if err == nil || errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "no comlink circuit") {
				break
			}
			log.Printf("[comlinkbridge/inbound_runner] SendWitnessReview attempt %d/%d failed (swarm=%s member=%s task=%s): %v",
				attempt, defaultInboundReportMaxAttempts, op.SwarmID, memberNorm, op.TaskName, err)
			if attempt < defaultInboundReportMaxAttempts {
				backoff := time.Duration(attempt*attempt) * 2 * time.Second
				timer := time.NewTimer(backoff)
				select {
				case <-timer.C:
				case <-h.execCtx.Done():
					timer.Stop()
					return
				}
			}
		}
	}

	if h.isRunCanceled(handle) {
		return false
	}

	if op.ArtifactPacketRef != nil && op.ArtifactPreview == "" {
		verified, err := h.fetchInboundArtifactPacket(runCtx, meta, *op.ArtifactPacketRef, op.ArtifactSHA256)
		if err != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] packet_mesh review artifact verification failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
			sendReview(true, fmt.Sprintf("fail-closed dissent: packet_mesh artifact verification failed: %v", err))
			return true
		}
		op.ArtifactPreview = string(verified.Payload)
	}

	var reviewWT *remoteTaskWorktree
	hasIncomingCS := len(bundles) > 0 || (op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone)
	if hasIncomingCS {
		wt, wtErr := h.unpackRemoteTaskWorktrees(runCtx, op, bundles)
		if wtErr != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] verifier code_sync unpack failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, wtErr)
			sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier code_sync worktree unpack failed: %v", wtErr))
			return true
		}
		if wt != nil {
			reviewWT = wt
			defer h.removeTaskWorktrees(reviewWT)
			if len(reviewWT.wsURIs) > 0 {
				wsURIs = reviewWT.wsURIs
			} else if reviewWT.uri != "" {
				wsURIs = []string{reviewWT.uri}
			}
		}
	}

	cascadeID, err := h.opts.LS.StartCascade(runCtx, lsclient.StartCascadeParams{
		AgentName:      agentName,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  wsURIs,
		Tags:           BuildRemoteSingleTaskTags(op.SwarmID, op.MemberName, op.TaskName, true, h.hasRemoteSingleTaskBridge(op.SwarmID)),
		Title:          fmt.Sprintf("[Nectere Remote Review @%s] %s", memberNorm, truncateRunes(op.TaskName, 44)),
	})
	if err != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] verifier StartCascade failed (swarm=%s member=%s task=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, err)
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier StartCascade failed: %v", err))
		return true
	}

	if !h.attachRunCascade(handle, cascadeID) {
		cancelCascadeBounded(h.opts.LS, cascadeID)
		return false
	}
	defer h.unregisterActiveCascade(cascadeID)

	prompt := buildInboundReviewPrompt(op, effectivePolicy, reviewWT)
	msgID := fmt.Sprintf("comlink-in-%s-%s-%s-g%d-review",
		sanitizeIDToken(op.SwarmID), sanitizeIDToken(memberNorm), sanitizeIDToken(op.TaskName), op.Generation)
	if err := h.opts.LS.SendUserCascadeMessage(runCtx, lsclient.SendMessageParams{
		CascadeID:       cascadeID,
		Prompt:          prompt,
		PlanModel:       resolved.Enum,
		ClientMessageID: msgID,
	}); err != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			h.ensureRunCascadeCanceled(handle, cascadeID)
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] verifier SendUserCascadeMessage failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, err)
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier SendUserCascadeMessage failed: %v", err))
		return true
	}

	snap, waitErr := h.driveInboundCascade(runCtx, handle, cascadeID, effectivePolicy)
	if waitErr != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			h.ensureRunCascadeCanceled(handle, cascadeID)
			return false
		}
		if errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			cancelCascadeBounded(h.opts.LS, cascadeID)
		}
		log.Printf("[comlinkbridge/inbound_runner] verifier execution failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, waitErr)
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier execution failed: %v", waitErr))
		return true
	}

	if h.isClosing() || h.isRunCanceled(handle) {
		return false
	}

	lastReply := ""
	lastError := ""
	if snap != nil {
		lastReply = strings.TrimSpace(snap.LastReply)
		lastError = strings.TrimSpace(snap.LastError)
	}
	if lastReply == "" && lastError != "" {
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier executor error: %s", lastError))
		return true
	}

	dissent, assessment := parseReviewVerdictReply(lastReply)
	sendReview(dissent, assessment)
	return true
}

// driveInboundCascade drives cascadeID to completion while running a concurrent
// WaitingSteps watcher so permission/question steps NEVER deadlock behind a
// blocking WaitForConversationFullyIdle RPC, emitting periodic best-effort
// OpTaskProgress telemetry and looping cleanly across mid-task model switches.
func (h *InboundDaemonHandler) driveInboundCascade(
	runCtx context.Context,
	handle *inboundRunHandle,
	cascadeID string,
	effectivePolicy string,
) (*lsclient.TrajectorySnapshot, error) {
	pollInterval := h.waitPollInterval
	if pollInterval <= 0 {
		pollInterval = defaultInboundWaitPollInterval
	}
	progressInterval := h.taskProgressInterval
	if progressInterval <= 0 {
		progressInterval = defaultTaskProgressInterval
	}

	var handledMu sync.Mutex
	handledSteps := make(map[string]bool)

	handleStep := func(stepCtx context.Context, ws lsclient.WaitingStep) bool {
		convID := nonEmptyString(ws.ConversationID, cascadeID)
		key := fmt.Sprintf("%s:%d", convID, ws.StepIndex)
		handledMu.Lock()
		if handledSteps[key] {
			handledMu.Unlock()
			return false
		}
		handledSteps[key] = true
		handledMu.Unlock()

		switch ws.Kind {
		case "permission":
			dec := coordinator.EvaluatePermission(effectivePolicy, ws)
			if err := h.opts.LS.HandlePermission(stepCtx, convID, ws.TrajectoryID, ws.StepIndex, dec.Allow, dec.Scope, dec.DenyInstruction); err != nil {
				handledMu.Lock()
				delete(handledSteps, key)
				handledMu.Unlock()
				return false
			}
			return true

		case "ask_question":
			answers := buildAutonomousQuestionAnswers(ws.Questions)
			if err := h.opts.LS.HandleAskQuestion(stepCtx, convID, ws.TrajectoryID, ws.StepIndex, answers); err != nil {
				handledMu.Lock()
				delete(handledSteps, key)
				handledMu.Unlock()
				return false
			}
			return true

		default:
			return false
		}
	}

	emitProgressEnabled := handle != nil && handle.key.opKind == OpTaskDispatch && handle.key.peerNumber != "" && h.fed != nil
	if handle != nil && handle.key.opKind == OpTaskDispatch {
		handle.openForTaper()
		defer handle.closeForTaper()
	}
	driveStartedAt := h.clock().UTC()
	var lastProgressSentAt time.Time
	lastProgressStep := -1

	var pollTick uint64
	const childSweepEveryNTicks = 10
	pollOnce := func(watchCtx context.Context) int {
		if watchCtx.Err() != nil {
			return 0
		}
		pollTick++
		handled := 0
		selfOK := false
		if snap, sErr := h.opts.LS.GetCascadeTrajectory(watchCtx, cascadeID); sErr == nil && snap != nil {
			selfOK = true
			for _, ws := range snap.WaitingSteps {
				if ws.ConversationID == "" {
					ws.ConversationID = cascadeID
				}
				if ws.TrajectoryID == "" {
					ws.TrajectoryID = snap.TrajectoryID
				}
				if handleStep(watchCtx, ws) {
					handled++
				}
			}
			if emitProgressEnabled && !h.isRunCanceled(handle) && !handle.midTaskSwitching.Load() {
				now := h.clock().UTC()
				curStep := int(snap.StepCount)
				shouldEmit := false
				if curStep > 0 && curStep != lastProgressStep {
					shouldEmit = true
				} else if lastProgressSentAt.IsZero() {
					if now.Sub(driveStartedAt) >= progressInterval {
						shouldEmit = true
					}
				} else if now.Sub(lastProgressSentAt) >= progressInterval {
					shouldEmit = true
				}
				if shouldEmit {
					prog := h.buildRemoteTaskProgress(watchCtx, handle, cascadeID, snap, now)
					lastProgressSentAt = now
					lastProgressStep = prog.StepCount
					sendCtx, sendCancel := context.WithTimeout(watchCtx, time.Second)
					_ = h.fed.SendTaskProgress(sendCtx, handle.key.peerNumber, prog)
					sendCancel()
				}
			}
		}
		// Avoid hammering GetAllCascadeTrajectories on every poll tick; only scan all
		// trajectories on GetCascadeTrajectory failure or every Nth tick to catch any
		// spawned child subagent waiting steps.
		if !selfOK || pollTick%childSweepEveryNTicks == 0 {
			if summaries, err := h.opts.LS.GetAllCascadeTrajectories(watchCtx); err == nil {
				for cid, sum := range summaries {
					if selfOK && cid == cascadeID {
						continue
					}
					if cid != cascadeID && sum.ParentConversationID != cascadeID && sum.RootConversationID != cascadeID {
						continue
					}
					for _, ws := range sum.WaitingSteps {
						if ws.ConversationID == "" {
							ws.ConversationID = cid
						}
						if ws.TrajectoryID == "" {
							ws.TrajectoryID = sum.TrajectoryID
						}
						if handleStep(watchCtx, ws) {
							handled++
						}
					}
				}
			}
		}
		return handled
	}

	for {
		if runCtx.Err() != nil {
			return nil, runCtx.Err()
		}
		var epochBefore uint64
		if handle != nil {
			if err := handle.waitIfMidTaskSwitching(runCtx); err != nil {
				return nil, err
			}
			if swErr := handle.switchFailure(); swErr != nil {
				return nil, swErr
			}
			epochBefore = handle.switchEpoch.Load()
		}

		watchCtx, stopWatch := context.WithCancel(runCtx)
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			ticker := time.NewTicker(pollInterval)
			defer ticker.Stop()
			pollOnce(watchCtx)
			for {
				select {
				case <-watchCtx.Done():
					return
				case <-ticker.C:
					pollOnce(watchCtx)
				}
			}
		}()

		timedOut, waitErr := h.opts.LS.WaitForConversationFullyIdle(runCtx, cascadeID, true)
		stopWatch()
		<-watchDone

		if handle != nil {
			if h.isClosing() || h.isRunCanceled(handle) || runCtx.Err() != nil {
				if waitErr != nil {
					return nil, waitErr
				}
				if runCtx.Err() != nil {
					return nil, runCtx.Err()
				}
				return nil, context.Canceled
			}
			if handle.midTaskSwitching.Load() {
				if err := handle.waitIfMidTaskSwitching(runCtx); err != nil {
					return nil, err
				}
			}
			if swErr := handle.switchFailure(); swErr != nil {
				return nil, swErr
			}
			if handle.switchEpoch.Load() != epochBefore {
				continue
			}
		}

		if waitErr != nil {
			return nil, waitErr
		}

		snap, err := h.opts.LS.GetCascadeTrajectory(runCtx, cascadeID)
		if err != nil {
			return nil, err
		}

		// Handle any residual waiting steps (e.g., if a non-blocking mock returned early).
		handledNew := 0
		if snap != nil && len(snap.WaitingSteps) > 0 {
			for _, ws := range snap.WaitingSteps {
				if ws.ConversationID == "" {
					ws.ConversationID = cascadeID
				}
				if ws.TrajectoryID == "" {
					ws.TrajectoryID = snap.TrajectoryID
				}
				if handleStep(runCtx, ws) {
					handledNew++
				}
			}
			if handledNew > 0 {
				continue
			}
		}

		if handle != nil {
			if handle.midTaskSwitching.Load() {
				if err := handle.waitIfMidTaskSwitching(runCtx); err != nil {
					return nil, err
				}
			}
			if swErr := handle.switchFailure(); swErr != nil {
				return nil, swErr
			}
			if handle.switchEpoch.Load() != epochBefore {
				if h.isClosing() || h.isRunCanceled(handle) || runCtx.Err() != nil {
					if runCtx.Err() != nil {
						return nil, runCtx.Err()
					}
					return nil, context.Canceled
				}
				continue
			}
		}

		if timedOut && snap != nil && isRunningCascadeStatus(snap.Status) && runCtx.Err() == nil {
			timer := time.NewTimer(pollInterval)
			select {
			case <-timer.C:
			case <-runCtx.Done():
				timer.Stop()
				return nil, runCtx.Err()
			}
			continue
		}

		if handle != nil && handle.key.opKind == OpTaskDispatch {
			closed, swErr := handle.tryCloseForTaper(epochBefore)
			if swErr != nil {
				return nil, swErr
			}
			if !closed {
				continue
			}
		}
		return snap, nil
	}
}

func compactSessionRecentSteps(steps []lsclient.SessionStepSummary) []lsclient.SessionStepSummary {
	if len(steps) == 0 {
		return nil
	}
	start := 0
	if len(steps) > maxProgressRecentSteps {
		start = len(steps) - maxProgressRecentSteps
	}
	out := make([]lsclient.SessionStepSummary, 0, len(steps)-start)
	for _, s := range steps[start:] {
		out = append(out, lsclient.SessionStepSummary{
			Type:      truncateRunes(strings.TrimSpace(s.Type), 64),
			Status:    truncateRunes(strings.TrimSpace(s.Status), 64),
			Category:  truncateRunes(strings.TrimSpace(s.Category), 32),
			ToolName:  truncateRunes(strings.TrimSpace(s.ToolName), maxProgressStepDetail),
			Target:    truncateRunes(strings.TrimSpace(s.Target), maxProgressStepDetail),
			Error:     truncateRunes(strings.TrimSpace(s.Error), maxProgressStepDetail),
			StepIndex: s.StepIndex,
			Mutating:  s.Mutating,
		})
	}
	return out
}

func (h *InboundDaemonHandler) buildRemoteTaskProgress(
	ctx context.Context,
	handle *inboundRunHandle,
	cascadeID string,
	snap *lsclient.TrajectorySnapshot,
	now time.Time,
) RemoteTaskProgress {
	curEnum, curLabel := handle.currentModel()
	prog := RemoteTaskProgress{
		SwarmID:           handle.key.swarmID,
		MemberName:        handle.key.memberName,
		TaskName:          handle.key.taskName,
		CascadeID:         cascadeID,
		CurrentModel:      nonEmptyString(curEnum, curLabel),
		CurrentModelLabel: curLabel,
		Generation:        handle.key.generation,
		ObservedAtUnixMs:  now.UnixMilli(),
	}

	pCtx, pCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer pCancel()

	var ss *lsclient.SessionState
	if ssp, ok := h.opts.LS.(lsclient.SessionStateProvider); ok {
		if fetched, err := ssp.GetCascadeSessionState(pCtx, cascadeID); err == nil && fetched != nil {
			ss = fetched
		}
	}

	if ss != nil {
		prog.Status = ss.Status
		if prog.Status == "" && snap != nil {
			prog.Status = snap.Status
		}
		prog.StepCount = ss.StepCount
		if snap != nil && int(snap.StepCount) > prog.StepCount {
			prog.StepCount = int(snap.StepCount)
		}
		prog.UserTurns = ss.UserTurns
		prog.PlannerResponses = ss.PlannerResponses
		prog.ReadSteps = ss.ReadSteps
		prog.EditSteps = ss.EditSteps
		prog.CommandSteps = ss.CommandSteps
		prog.MCPSteps = ss.MCPSteps
		prog.ErrorSteps = ss.ErrorSteps
		prog.RecentErrors = ss.RecentErrors
		prog.WaitingStepCount = ss.WaitingStepCount
		if snap != nil && len(snap.WaitingSteps) > prog.WaitingStepCount {
			prog.WaitingStepCount = len(snap.WaitingSteps)
		}
		prog.ActiveMutatingTool = ss.ActiveMutatingTool
		prog.ReportingWork = ss.ReportingWork
		prog.ContractToolCalled = ss.ContractToolCalled
		reply := strings.TrimSpace(ss.LastReplyExcerpt)
		if reply == "" && snap != nil {
			reply = strings.TrimSpace(snap.LastReply)
		}
		prog.LastReplyExcerpt = truncateRunes(reply, maxProgressReplyExcerpt)
		errText := strings.TrimSpace(ss.LastError)
		if errText == "" && snap != nil {
			errText = strings.TrimSpace(snap.LastError)
		}
		prog.LastError = truncateRunes(errText, maxProgressErrorExcerpt)
		prog.RecentSteps = compactSessionRecentSteps(ss.RecentSteps)
		if hasNonZeroTokenUsage(ss.Usage) {
			prog.Usage = cloneTokenUsage(ss.Usage)
		}
	} else if snap != nil {
		prog.Status = snap.Status
		prog.StepCount = int(snap.StepCount)
		prog.WaitingStepCount = len(snap.WaitingSteps)
		if prog.WaitingStepCount == 0 && strings.Contains(strings.ToUpper(strings.TrimSpace(snap.Status)), "WAITING") {
			prog.WaitingStepCount = 1
		}
		prog.LastReplyExcerpt = truncateRunes(strings.TrimSpace(snap.LastReply), maxProgressReplyExcerpt)
		prog.LastError = truncateRunes(strings.TrimSpace(snap.LastError), maxProgressErrorExcerpt)
		if prog.LastError != "" {
			prog.ErrorSteps = 1
			prog.RecentErrors = 1
		}
	}

	if prog.Usage == nil {
		prog.Usage = collectCascadeTokenUsageDetail(pCtx, h.opts.LS, cascadeID)
	}
	return prog
}

func fetchInboundSessionState(ctx context.Context, ls lsclient.API, cascadeID string) (*lsclient.SessionState, error) {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return nil, errors.New("comlinkbridge: language server unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if ssp, ok := ls.(lsclient.SessionStateProvider); ok {
		return ssp.GetCascadeSessionState(sCtx, cascadeID)
	}
	traj, err := ls.GetCascadeTrajectory(sCtx, cascadeID)
	if err != nil || traj == nil {
		return nil, err
	}
	ss := &lsclient.SessionState{
		CascadeID:        cascadeID,
		TrajectoryID:     traj.TrajectoryID,
		Status:           traj.Status,
		LastReplyExcerpt: truncateRunes(strings.TrimSpace(traj.LastReply), maxProgressReplyExcerpt),
		LastError:        truncateRunes(strings.TrimSpace(traj.LastError), maxProgressErrorExcerpt),
		StepCount:        int(traj.StepCount),
		WaitingStepCount: len(traj.WaitingSteps),
	}
	if ss.WaitingStepCount == 0 && strings.Contains(strings.ToUpper(strings.TrimSpace(traj.Status)), "WAITING") {
		ss.WaitingStepCount = 1
	}
	if traj.LastError != "" {
		ss.ErrorSteps = 1
		ss.RecentErrors = 1
	}
	if u := collectCascadeTokenUsageDetail(sCtx, ls, cascadeID); u != nil {
		ss.Usage = u
	}
	return ss, nil
}

func isInboundSessionUnsafeToInterrupt(ss *lsclient.SessionState) (reporting, unsafe bool) {
	if ss == nil {
		return false, true
	}
	if ss.ReportingWork {
		return true, true
	}
	upper := strings.ToUpper(strings.TrimSpace(ss.Status))
	unsafe = ss.WaitingStepCount > 0 || ss.ActiveMutatingTool || strings.Contains(upper, "WAITING")
	return false, unsafe
}

func isTerminalCascadeStatus(status string) bool {
	up := strings.ToUpper(strings.TrimSpace(status))
	return strings.Contains(up, "IDLE") ||
		strings.Contains(up, "DONE") ||
		strings.Contains(up, "COMPLETE") ||
		strings.Contains(up, "FAIL") ||
		strings.Contains(up, "CANCEL") ||
		strings.Contains(up, "ERROR")
}

func confirmInboundCascadeIdle(ctx context.Context, ls lsclient.API, cascadeID string) bool {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return false
	}
	qCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	traj, err := ls.GetCascadeTrajectory(qCtx, cascadeID)
	if err != nil || traj == nil || len(traj.WaitingSteps) > 0 {
		return false
	}
	st := strings.ToUpper(strings.TrimSpace(traj.Status))
	return st != "" && strings.Contains(st, "IDLE")
}

func buildRemoteMidTaskContinuationPrompt(prevLabel, prevEnum, targetLabel, targetEnum, taskName string, gen uint64) string {
	fromStr := nonEmptyString(prevLabel, nonEmptyString(prevEnum, "previous"))
	toStr := nonEmptyString(targetLabel, targetEnum)
	return fmt.Sprintf(
		"[Dynamic Model Transition: %s -> %s (%s)]\nContinue executing your remote task %q (gen %d) from the exact step where you left off without redoing finished work.\nDo NOT call nex_* MCP tools; return your final deliverable as your final message.",
		fromStr, toStr, targetEnum, taskName, gen,
	)
}

func (h *InboundDaemonHandler) isRunActiveForTaper(key inboundExecKey, run *inboundRunHandle) bool {
	if h == nil || run == nil || !run.isTaperActive() {
		return false
	}
	h.mu.Lock()
	active := !h.closed && h.activeRuns[key] == run && !run.canceled && !run.cascadeCanceled && run.cascadeID != ""
	h.mu.Unlock()
	if !active {
		return false
	}
	if h.execCtx != nil && h.execCtx.Err() != nil {
		return false
	}
	return run.ctx == nil || run.ctx.Err() == nil
}

// HandleMidTaskTaper processes an inbound OpMidTaskTaper command strictly fail-closed:
// verifies NECTERE_COMLINK_ALLOWED_PARENTS, validates active (swarmID, memberName,
// taskName, generation) and !canceled, waits <=5s for a safe step, pauses non-destructively
// via CancelCascadeInvocation(ctx, cascadeID, false), waits <=4s for IDLE, resumes with
// SendUserCascadeMessage on TargetModelEnum, and replies with OpMidTaskTaperAck.
func (h *InboundDaemonHandler) HandleMidTaskTaper(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	if h == nil {
		return nil
	}
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if h.opts.OnInboundMidTaskTaper != nil {
		return h.opts.OnInboundMidTaskTaper(ctx, meta, op)
	}
	if op.MidTaskTaper == nil {
		return errors.New("comlinkbridge: missing mid_task_taper payload")
	}

	req := *op.MidTaskTaper
	reqID := strings.TrimSpace(req.RequestID)
	swarmID := nonEmptyString(strings.TrimSpace(req.SwarmID), strings.TrimSpace(op.SwarmID))
	memberName := normalizeMember(nonEmptyString(req.MemberName, op.MemberName))
	taskName := nonEmptyString(strings.TrimSpace(req.TaskName), strings.TrimSpace(op.TaskName))
	gen := req.Generation
	if gen == 0 {
		gen = op.Generation
	}
	targetEnum := strings.TrimSpace(req.TargetModelEnum)
	targetLabel := strings.TrimSpace(req.TargetModelLabel)

	sendAck := func(ack MidTaskTaperAck) {
		if h.fed == nil || reqID == "" || h.isClosing() {
			return
		}
		ack.RequestID = reqID
		ack.SwarmID = swarmID
		ack.MemberName = memberName
		ack.TaskName = taskName
		ack.Generation = gen
		base := h.execCtx
		if base == nil {
			base = context.Background()
		}
		ackCtx, ackCancel := context.WithTimeout(base, 5*time.Second)
		_ = h.fed.SendMidTaskTaperAck(ackCtx, meta.PeerNumber, ack)
		ackCancel()
	}

	if swarmID == "" || memberName == "" || taskName == "" || gen == 0 || targetEnum == "" {
		sendAck(MidTaskTaperAck{
			Switched: false,
			Skipped:  true,
			Reason:   "invalid_request",
			Error:    "swarm_id, member_name, task_name, generation, and target_model_enum are required",
		})
		return nil
	}
	if isNilLS(h.opts.LS) {
		sendAck(MidTaskTaperAck{
			Switched: false,
			Skipped:  true,
			Reason:   "ls_unavailable",
			Error:    "language server unavailable",
		})
		return nil
	}

	key := inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    swarmID,
		memberName: memberName,
		taskName:   taskName,
		generation: gen,
		opKind:     OpTaskDispatch,
	}

	h.mu.Lock()
	run := h.activeRuns[key]
	active := !h.closed && run != nil && !run.canceled && !run.cascadeCanceled && run.cascadeID != ""
	var cascadeID string
	if active {
		cascadeID = run.cascadeID
	}
	h.mu.Unlock()
	if !active || !run.isTaperActive() || (run.ctx != nil && run.ctx.Err() != nil) {
		sendAck(MidTaskTaperAck{
			Switched: false,
			Skipped:  true,
			Reason:   "task_not_active",
		})
		return nil
	}
	if !run.taperBusy.CompareAndSwap(false, true) {
		sendAck(MidTaskTaperAck{
			Switched:  false,
			Skipped:   true,
			Reason:    "taper_in_flight",
			CascadeID: cascadeID,
		})
		return nil
	}
	defer run.taperBusy.Store(false)

	if ctx == nil {
		ctx = context.Background()
	}
	taperCtx, taperCancel := context.WithCancel(ctx)
	defer taperCancel()
	if run.ctx != nil {
		stopRunLink := context.AfterFunc(run.ctx, taperCancel)
		defer stopRunLink()
	}

	prevEnum, prevLabel := run.currentModel()
	if prevEnum == "" {
		prevEnum = strings.TrimSpace(req.FromModel)
	}

	safeStepTimeout := defaultMidTaskSafeStepTimeout
	if req.SafeStepTimeoutMs > 0 {
		if d := time.Duration(req.SafeStepTimeoutMs) * time.Millisecond; d < safeStepTimeout {
			safeStepTimeout = d
		}
	}
	waitIdleTimeout := defaultMidTaskWaitIdleTimeout
	if req.WaitIdleTimeoutMs > 0 {
		if d := time.Duration(req.WaitIdleTimeoutMs) * time.Millisecond; d < waitIdleTimeout {
			waitIdleTimeout = d
		}
	}
	pollEvery := defaultMidTaskSafeStepPoll
	if h.waitPollInterval > 0 && h.waitPollInterval < pollEvery {
		pollEvery = h.waitPollInterval
	}

	// 1. Wait <= 5s for a safe step boundary (never interrupt WaitingSteps, ActiveMutatingTool, or ReportingWork).
	safeDeadline := time.Now().Add(safeStepTimeout)
	var ss *lsclient.SessionState
	for {
		if !h.isRunActiveForTaper(key, run) {
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "task_not_active", CascadeID: cascadeID, PreviousModelEnum: prevEnum})
			return nil
		}
		curSS, ssErr := fetchInboundSessionState(taperCtx, h.opts.LS, cascadeID)
		if ssErr != nil || curSS == nil {
			errMsg := "session state unavailable"
			if ssErr != nil {
				errMsg = ssErr.Error()
			}
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "session_state_unavailable", Error: errMsg, CascadeID: cascadeID, PreviousModelEnum: prevEnum})
			return nil
		}
		ss = curSS
		if isTerminalCascadeStatus(ss.Status) {
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "cascade_already_finished", CascadeID: cascadeID, PreviousModelEnum: prevEnum, StepCount: ss.StepCount, Usage: cloneTokenUsage(ss.Usage)})
			return nil
		}
		reporting, unsafe := isInboundSessionUnsafeToInterrupt(ss)
		if reporting {
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "reporting_work", CascadeID: cascadeID, PreviousModelEnum: prevEnum, StepCount: ss.StepCount, Usage: cloneTokenUsage(ss.Usage)})
			return nil
		}
		if !unsafe {
			break
		}
		rem := time.Until(safeDeadline)
		if rem <= 0 {
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "unsafe_step_timeout", CascadeID: cascadeID, PreviousModelEnum: prevEnum, StepCount: ss.StepCount, Usage: cloneTokenUsage(ss.Usage)})
			return nil
		}
		timer := time.NewTimer(min(pollEvery, rem))
		select {
		case <-timer.C:
		case <-taperCtx.Done():
			timer.Stop()
			reason := "context_canceled"
			if !h.isRunActiveForTaper(key, run) {
				reason = "task_canceled"
			}
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: reason, Error: taperCtx.Err().Error(), CascadeID: cascadeID, PreviousModelEnum: prevEnum})
			return nil
		}
	}

	if !h.isRunActiveForTaper(key, run) {
		sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "task_not_active", CascadeID: cascadeID, PreviousModelEnum: prevEnum})
		return nil
	}

	// 2. Mark midTaskSwitching BEFORE pausing so driveInboundCascade loops cleanly instead of exiting early.
	endSwitch, ok := run.beginMidTaskSwitch()
	if !ok {
		sendAck(MidTaskTaperAck{
			Switched:          false,
			Skipped:           true,
			Reason:            "task_not_active",
			CascadeID:         cascadeID,
			PreviousModelEnum: prevEnum,
			StepCount:         ss.StepCount,
			Usage:             cloneTokenUsage(ss.Usage),
		})
		return nil
	}
	paused := false
	resumed := false
	var switchErr error
	defer func() {
		if paused && !resumed && switchErr == nil {
			switchErr = errors.New("mid-task taper paused cascade without resuming")
		}
		endSwitch(resumed, switchErr)
	}()

	interruptStart := time.Now()
	cCtx, cCancel := context.WithTimeout(taperCtx, defaultMidTaskActionTimeout)
	cancelErr := h.opts.LS.CancelCascadeInvocation(cCtx, cascadeID, false)
	cCancel()
	if cancelErr != nil {
		sendAck(MidTaskTaperAck{
			Switched:          false,
			Skipped:           true,
			Reason:            "cancel_failed",
			Error:             cancelErr.Error(),
			CascadeID:         cascadeID,
			PreviousModelEnum: prevEnum,
			StepCount:         ss.StepCount,
			Usage:             cloneTokenUsage(ss.Usage),
		})
		return nil
	}
	paused = true

	// 3. Wait <= 4s for IDLE.
	wCtx, wCancel := context.WithTimeout(taperCtx, waitIdleTimeout)
	timedOut, waitErr := h.opts.LS.WaitForConversationFullyIdle(wCtx, cascadeID, true)
	wCancel()
	if waitErr != nil || timedOut {
		if !h.isRunActiveForTaper(key, run) {
			switchErr = errors.New("mid-task taper aborted: task became inactive while waiting for IDLE")
			sendAck(MidTaskTaperAck{
				Switched:            false,
				Skipped:             true,
				Reason:              "task_canceled_during_pause",
				CascadeID:           cascadeID,
				PreviousModelEnum:   prevEnum,
				InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
				StepCount:           ss.StepCount,
				Usage:               cloneTokenUsage(ss.Usage),
			})
			return nil
		}
		if !confirmInboundCascadeIdle(taperCtx, h.opts.LS, cascadeID) {
			// Cascade did not transition to IDLE (still running); bump switchEpoch so
			// driveInboundCascade loops back into WaitForConversationFullyIdle.
			resumed = true
			errMsg := "timed out waiting for cascade IDLE"
			if waitErr != nil {
				errMsg = waitErr.Error()
			}
			sendAck(MidTaskTaperAck{
				Switched:            false,
				Skipped:             true,
				Reason:              "wait_idle_timeout",
				Error:               errMsg,
				CascadeID:           cascadeID,
				PreviousModelEnum:   prevEnum,
				InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
				StepCount:           ss.StepCount,
				Usage:               cloneTokenUsage(ss.Usage),
			})
			return nil
		}
	}

	// 4. TOCTOU guard: re-verify task is still active & uncanceled before sending continuation prompt.
	if !h.isRunActiveForTaper(key, run) {
		switchErr = errors.New("mid-task taper aborted: task became inactive during pause")
		sendAck(MidTaskTaperAck{
			Switched:            false,
			Skipped:             true,
			Reason:              "task_canceled_during_pause",
			CascadeID:           cascadeID,
			PreviousModelEnum:   prevEnum,
			InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
		})
		return nil
	}

	contPrompt := strings.TrimSpace(req.ContinuationPrompt)
	if contPrompt == "" {
		contPrompt = buildRemoteMidTaskContinuationPrompt(prevLabel, prevEnum, targetLabel, targetEnum, taskName, gen)
	}
	msgID := strings.TrimSpace(req.ClientMessageID)
	if msgID == "" {
		msgID = fmt.Sprintf("comlink-taper-%s-%s-g%d-%s",
			sanitizeIDToken(swarmID), sanitizeIDToken(taskName), gen, sanitizeIDToken(nonEmptyString(reqID, generateRandomHex(6))))
	}

	sCtx, sCancel := context.WithTimeout(taperCtx, defaultMidTaskActionTimeout)
	sendErr := h.opts.LS.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{
		CascadeID:       cascadeID,
		Prompt:          contPrompt,
		PlanModel:       targetEnum,
		ClientMessageID: msgID,
	})
	sCancel()
	if sendErr != nil {
		// Best-effort fallback resume on previous model so the paused cascade is not left stranded.
		var fallbackErr error
		if prevEnum != "" && !strings.EqualFold(prevEnum, targetEnum) && h.isRunActiveForTaper(key, run) {
			fCtx, fCancel := context.WithTimeout(taperCtx, defaultMidTaskActionTimeout)
			fallbackErr = h.opts.LS.SendUserCascadeMessage(fCtx, lsclient.SendMessageParams{
				CascadeID:       cascadeID,
				Prompt:          buildRemoteMidTaskContinuationPrompt(prevLabel, prevEnum, prevLabel, prevEnum, taskName, gen),
				PlanModel:       prevEnum,
				ClientMessageID: msgID + "-fallback",
			})
			fCancel()
			if fallbackErr == nil {
				if h.isRunActiveForTaper(key, run) {
					resumed = true
				} else {
					cancelCascadeBounded(h.opts.LS, cascadeID)
				}
			}
		}
		if !resumed {
			if fallbackErr != nil {
				switchErr = fmt.Errorf("mid-task taper resume failed after non-destructive pause (target=%s: %w; fallback=%s: %v)",
					targetEnum, sendErr, prevEnum, fallbackErr)
			} else {
				switchErr = fmt.Errorf("mid-task taper resume failed after non-destructive pause (target=%s): %w",
					targetEnum, sendErr)
			}
		}
		sendAck(MidTaskTaperAck{
			Switched:            false,
			Skipped:             false,
			Reason:              "resume_send_failed",
			Error:               sendErr.Error(),
			CascadeID:           cascadeID,
			PreviousModelEnum:   prevEnum,
			InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
			StepCount:           ss.StepCount,
			Usage:               cloneTokenUsage(ss.Usage),
		})
		return nil
	}

	if !h.isRunActiveForTaper(key, run) {
		cancelCascadeBounded(h.opts.LS, cascadeID)
		switchErr = errors.New("mid-task taper aborted: task became inactive during resume")
		sendAck(MidTaskTaperAck{
			Switched:            false,
			Skipped:             true,
			Reason:              "task_canceled_during_pause",
			CascadeID:           cascadeID,
			PreviousModelEnum:   prevEnum,
			InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
		})
		return nil
	}

	appliedLabel := nonEmptyString(targetLabel, targetEnum)
	run.setCurrentModel(targetEnum, appliedLabel)
	usage := collectCascadeTokenUsageDetail(taperCtx, h.opts.LS, cascadeID)
	if usage == nil {
		usage = cloneTokenUsage(ss.Usage)
	}
	resumed = true
	endSwitch(true, nil)

	sendAck(MidTaskTaperAck{
		Switched:            true,
		CascadeID:           cascadeID,
		PreviousModelEnum:   prevEnum,
		AppliedModelEnum:    targetEnum,
		AppliedModelLabel:   appliedLabel,
		InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
		StepCount:           ss.StepCount,
		Usage:               usage,
	})
	return nil
}

func isRunningCascadeStatus(status string) bool {
	up := strings.ToUpper(strings.TrimSpace(status))
	return strings.Contains(up, "RUNNING") || strings.Contains(up, "WAITING")
}

func buildAutonomousQuestionAnswers(questions []lsclient.AskQuestionEntry) []lsclient.AskQuestionEntry {
	out := make([]lsclient.AskQuestionEntry, len(questions))
	for i, q := range questions {
		ans := q
		if len(q.Options) > 0 {
			chosenID := q.Options[0].ID
			for _, opt := range q.Options {
				if strings.Contains(strings.ToLower(opt.Text), "recommended") {
					chosenID = opt.ID
					break
				}
			}
			if chosenID == "" {
				chosenID = q.Options[0].Text
			}
			ans.SelectedOptionIDs = []string{chosenID}
		} else {
			ans.WriteInResponse = "Proceed autonomously with the most pragmatic, goal-aligned approach without waiting for confirmation."
		}
		out[i] = ans
	}
	return out
}

func cancelCascadeBounded(ls lsclient.API, cascadeID string) {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultInboundShutdownCancelTimeout)
	defer cancel()
	_ = ls.CancelCascadeInvocation(ctx, cascadeID, true)
}

func cancelCascadesBounded(ls lsclient.API, cascadeIDs []string) {
	if isNilLS(ls) || len(cascadeIDs) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultInboundShutdownCancelTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, cid := range cascadeIDs {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			continue
		}
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			_ = ls.CancelCascadeInvocation(ctx, id, true)
		}(cid)
	}
	wg.Wait()
}

func hasModelEnumMarker(s string) bool {
	return strings.Contains(strings.ToUpper(strings.TrimSpace(s)), "MODEL_")
}

func isComposerHostModelID(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	return low == "composer" || strings.HasPrefix(low, "composer-")
}

func hasNonCodexInboundMarker(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return false
	}
	for _, tok := range []string{
		"gemini", "claude", "opus", "sonnet", "haiku",
		"flash-lite", "flash lite", "flash-next", "flash next", "flash",
		"pro-next", "pro next", "pro-max", "pro max", "pro-high", "pro high",
		"pro-orchestrator", "pro orchestrator",
	} {
		if strings.Contains(low, tok) {
			return true
		}
	}
	return low == "pro"
}

func isClaudeInboundModelID(s string) bool {
	base := strings.TrimSpace(s)
	if idx := strings.IndexAny(base, ":@["); idx >= 0 {
		base = strings.TrimSpace(base[:idx])
	}
	return swarm.IsClaudeModelID(base)
}

func receivingHostKind(ls lsclient.API, models []lsclient.ModelInfo) string {
	modelIDs := make([]string, 0, len(models))
	hasModelEnum := false
	for _, m := range models {
		id := strings.TrimSpace(m.ModelEnum)
		if id == "" {
			continue
		}
		if hasModelEnumMarker(id) {
			hasModelEnum = true
		}
		modelIDs = append(modelIDs, id)
	}
	if kinds := localHostKinds(ls, modelIDs); len(kinds) > 0 {
		if hk := swarm.NormalizeHostKind(kinds[0]); hk != "" {
			return hk
		}
	}
	if hasModelEnum {
		return harness.HostAntigravity
	}
	return ""
}

func catalogContainsModel(models []lsclient.ModelInfo, query string) bool {
	q := strings.TrimSpace(query)
	if q == "" {
		return false
	}
	for _, m := range models {
		if strings.EqualFold(strings.TrimSpace(m.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(m.Label), q) {
			return true
		}
	}
	return false
}

func catalogContainsEnabledEnum(models []lsclient.ModelInfo, enum string) bool {
	for _, m := range models {
		if !m.Disabled && strings.EqualFold(strings.TrimSpace(m.ModelEnum), enum) {
			return true
		}
	}
	return false
}

func catalogLabelForEnum(models []lsclient.ModelInfo, enum string) string {
	for _, m := range models {
		if strings.EqualFold(strings.TrimSpace(m.ModelEnum), enum) {
			return strings.TrimSpace(m.Label)
		}
	}
	return ""
}

func isModelCandidateCompatibleWithHost(hostKind, cand string, models []lsclient.ModelInfo) bool {
	trimmed := strings.TrimSpace(cand)
	if trimmed == "" {
		return false
	}
	low := strings.ToLower(trimmed)
	isEnum := hasModelEnumMarker(trimmed)
	if hostKind != "" && hostKind != harness.HostAntigravity && isEnum {
		return false
	}
	switch hostKind {
	case harness.HostAntigravity:
		return !swarm.IsCodexModelID(trimmed) && !swarm.IsOpenCodeModelID(trimmed) && !isComposerHostModelID(trimmed)
	case harness.HostCodex:
		if swarm.IsOpenCodeModelID(trimmed) || isComposerHostModelID(trimmed) {
			return false
		}
		if catalogContainsModel(models, trimmed) {
			return true
		}
		if hasNonCodexInboundMarker(trimmed) {
			return false
		}
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(trimmed); ok && swarm.NormalizeProviderFamily(fam) != "openai" {
			return false
		}
		switch low {
		case "codex", "codex-default", "codex-mini", "mini", "openai-codex", "default":
			return true
		}
		return swarm.IsCodexModelID(trimmed)
	case harness.HostCursor:
		return !swarm.IsOpenCodeModelID(trimmed)
	case harness.HostClaude:
		if swarm.IsOpenCodeModelID(trimmed) || isComposerHostModelID(trimmed) || swarm.IsCodexModelID(trimmed) {
			return false
		}
		if catalogContainsModel(models, trimmed) {
			return true
		}
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(trimmed); ok && swarm.NormalizeProviderFamily(fam) != "anthropic" {
			return false
		}
		return isClaudeInboundModelID(trimmed)
	case harness.HostOpenCode:
		return !isComposerHostModelID(trimmed)
	default:
		return true
	}
}

func isResolvedModelCompatibleWithHost(hostKind string, res lsclient.ResolvedModel, models []lsclient.ModelInfo) bool {
	enum := strings.TrimSpace(res.Enum)
	label := strings.TrimSpace(res.Label)
	if enum == "" && label == "" {
		return false
	}
	if enum != "" {
		lowEnum := strings.ToLower(enum)
		if strings.HasPrefix(lowEnum, "auto:") {
			return false
		}
		if lowEnum == "auto" {
			return hostKind == harness.HostCursor || catalogContainsEnabledEnum(models, "auto")
		}
		if !isModelCandidateCompatibleWithHost(hostKind, enum, models) {
			return false
		}
	}
	return true
}

func pickDefaultEnabledModel(models []lsclient.ModelInfo, hostKind string) (lsclient.ResolvedModel, bool) {
	var firstEnabled lsclient.ResolvedModel
	for _, m := range models {
		enum := strings.TrimSpace(m.ModelEnum)
		if m.Disabled || enum == "" {
			continue
		}
		cand := lsclient.ResolvedModel{Enum: enum, Label: strings.TrimSpace(m.Label)}
		if !isResolvedModelCompatibleWithHost(hostKind, cand, models) {
			continue
		}
		if m.IsDefault {
			return cand, true
		}
		if firstEnabled.Enum == "" {
			firstEnabled = cand
		}
	}
	return firstEnabled, firstEnabled.Enum != ""
}

// resolveInboundModel resolves the inbound model against the receiving host's
// compatibility rules and live catalog in order:
// compatible explicit candidates (ModelRequested -> ModelEnum -> ModelLabel) ->
// receiving host auto:<cost_tier> -> auto -> enabled IsDefault -> first enabled model.
// Hardcoded "pro"/"flash" fallbacks run only on Antigravity when the live catalog is empty.
func resolveInboundModel(ctx context.Context, ls lsclient.API, op remoteOpMessage, isVerifier bool) lsclient.ResolvedModel {
	if isNilLS(ls) {
		return lsclient.ResolvedModel{}
	}
	models, _ := ls.GetModels(ctx)
	hostKind := receivingHostKind(ls, models)

	tried := make(map[string]struct{}, 5)
	tryResolve := func(raw string) (lsclient.ResolvedModel, bool) {
		q := strings.TrimSpace(raw)
		if q == "" {
			return lsclient.ResolvedModel{}, false
		}
		key := strings.ToLower(q)
		if _, seen := tried[key]; seen {
			return lsclient.ResolvedModel{}, false
		}
		tried[key] = struct{}{}
		res, err := ls.ResolveModel(ctx, q)
		if err != nil {
			return lsclient.ResolvedModel{}, false
		}
		res.Enum = strings.TrimSpace(res.Enum)
		res.Label = strings.TrimSpace(res.Label)
		if !isResolvedModelCompatibleWithHost(hostKind, res, models) {
			return lsclient.ResolvedModel{}, false
		}
		if res.Enum != "" && res.Label == "" {
			res.Label = catalogLabelForEnum(models, res.Enum)
		}
		return res, true
	}

	var requestedAutoTier string
	for _, raw := range []string{op.ModelRequested, op.ModelEnum, op.ModelLabel} {
		cand := strings.TrimSpace(raw)
		if cand == "" {
			continue
		}
		low := strings.ToLower(cand)
		if tier, ok := strings.CutPrefix(low, "auto:"); ok {
			if norm := swarm.NormalizeCostTier(tier); norm != "" && requestedAutoTier == "" {
				requestedAutoTier = norm
			}
			continue
		}
		if low == "auto" {
			continue
		}
		if !isModelCandidateCompatibleWithHost(hostKind, cand, models) {
			continue
		}
		if res, ok := tryResolve(cand); ok {
			return res
		}
	}

	costTier := requestedAutoTier
	if costTier == "" {
		costTier = swarm.NormalizeCostTier(op.CostTier)
	}
	if costTier != "" {
		if res, ok := tryResolve("auto:" + costTier); ok {
			return res
		}
	}
	if res, ok := tryResolve("auto"); ok {
		return res
	}
	if def, ok := pickDefaultEnabledModel(models, hostKind); ok {
		return def
	}

	// Offline Antigravity compatibility only (never pass hardcoded pro/flash or MODEL_* off Antigravity).
	if hostKind == harness.HostAntigravity && len(models) == 0 {
		for _, raw := range []string{op.ModelRequested, op.ModelEnum, op.ModelLabel} {
			cand := strings.TrimSpace(raw)
			if cand == "" || !isModelCandidateCompatibleWithHost(hostKind, cand, nil) {
				continue
			}
			if cEnum, cLabel, _, _, ok := swarm.CanonicalModelSpec(cand); ok {
				return lsclient.ResolvedModel{Enum: cEnum, Label: cLabel}
			}
		}
		defaultAlias := "pro"
		if isVerifier {
			defaultAlias = "flash"
		}
		if res, ok := tryResolve(defaultAlias); ok {
			return res
		}
	}
	return lsclient.ResolvedModel{}
}

func inferInboundProviderFamily(label, enum, requested string) string {
	for _, cand := range []string{enum, label, requested} {
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(cand); ok && fam != "" {
			return fam
		}
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return ""
	}
	switch {
	case strings.Contains(joined, "claude") ||
		strings.Contains(joined, "opus") ||
		strings.Contains(joined, "sonnet") ||
		strings.Contains(joined, "haiku"):
		return "anthropic"
	case strings.Contains(joined, "gemini") ||
		strings.Contains(joined, "flash") ||
		strings.Contains(joined, "pro-max") ||
		strings.Contains(joined, "pro max") ||
		strings.Contains(joined, "pro-high") ||
		strings.Contains(joined, "pro high") ||
		strings.Contains(joined, "pro-next") ||
		strings.Contains(joined, "pro next") ||
		strings.Contains(joined, "pro-orchestrator") ||
		slices.Contains(strings.Fields(joined), "pro"):
		return "google"
	case swarm.IsCodexModelID(enum) ||
		swarm.IsCodexModelID(label) ||
		strings.Contains(joined, "openai") ||
		strings.Contains(joined, "gpt") ||
		strings.Contains(joined, "o1-") ||
		strings.Contains(joined, "o3-") ||
		strings.Contains(joined, "o4-") ||
		strings.Contains(joined, "codex"):
		return "openai"
	case isComposerHostModelID(enum) || isComposerHostModelID(label) || strings.Contains(joined, "composer"):
		return "composer"
	default:
		if prov, _, ok := strings.Cut(strings.TrimSpace(enum), "/"); ok && strings.TrimSpace(prov) != "" && !hasModelEnumMarker(enum) {
			if norm := swarm.NormalizeProviderFamily(prov); norm != "" {
				return norm
			}
		}
		return "other"
	}
}

// buildInboundAttestation stamps ExecutionAttestation strictly from the resolved
// local model, ignoring op's requested/foreign model fields and cost tier so
// cross-host fallback never fabricates a provider family, model ID, or tier.
func buildInboundAttestation(_ remoteOpMessage, resolved lsclient.ResolvedModel) *nex.ExecutionAttestation {
	resEnum := strings.TrimSpace(resolved.Enum)
	resLabel := strings.TrimSpace(resolved.Label)
	if resEnum == "" && resLabel == "" {
		return nil
	}
	modelID := nonEmptyString(resEnum, resLabel)
	family := inferInboundProviderFamily(resLabel, resEnum, "")
	costTier := swarm.CostTierFromRank(swarm.InferModelCostRank(resLabel, resEnum, ""))
	return &nex.ExecutionAttestation{
		ProviderFamily: truncateRunes(strings.TrimSpace(family), 64),
		ModelID:        truncateRunes(strings.TrimSpace(modelID), 128),
		CostTier:       truncateRunes(strings.TrimSpace(costTier), 32),
	}
}

func permissionPolicyRank(policy string, defaultIfEmpty int) int {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "":
		return defaultIfEmpty
	case schema.PermissionPolicyStrict:
		return 0
	case schema.PermissionPolicyBoundedResearch:
		return 1
	case schema.PermissionPolicyYOLO:
		return 2
	default:
		// Unrecognized policy string: fail closed to strict.
		return 0
	}
}

func permissionPolicyFromRank(rank int) string {
	switch {
	case rank <= 0:
		return schema.PermissionPolicyStrict
	case rank == 1:
		return schema.PermissionPolicyBoundedResearch
	default:
		return schema.PermissionPolicyYOLO
	}
}

// clampInboundPermissionPolicy clamps requested against hostPolicy fail-closed:
// strict (0) < bounded_research (1) < yolo (2).
// Unset hostPolicy defaults to bounded_research (blocking destructive shell patterns
// unless the host explicitly opts into NECTERE_COMLINK_INBOUND_POLICY=yolo).
// readOnly tasks and verifiers ALWAYS clamp <= bounded_research.
func clampInboundPermissionPolicy(requested, hostPolicy string, readOnly, isVerifier bool) string {
	reqRank := permissionPolicyRank(requested, 1)
	hostRank := permissionPolicyRank(hostPolicy, 1)
	effective := min(reqRank, hostRank)
	if readOnly || isVerifier {
		if effective > 1 {
			effective = 1
		}
	}
	return permissionPolicyFromRank(effective)
}

func workspaceURIToLocalPath(raw string) string {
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

func filterLocalWorkspaceURIs(uris []string, fallbackDir string) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, raw := range uris {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		localPath := workspaceURIToLocalPath(raw)
		if localPath == "" {
			continue
		}
		if _, err := os.Stat(localPath); err != nil {
			continue
		}
		clean := filepath.Clean(localPath)
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		out = append(out, raw)
	}
	if len(out) > 0 {
		return out
	}
	fb := strings.TrimSpace(fallbackDir)
	if fb != "" {
		localPath := workspaceURIToLocalPath(fb)
		if localPath != "" {
			if _, err := os.Stat(localPath); err == nil {
				if strings.HasPrefix(strings.ToLower(fb), "file://") {
					return []string{fb}
				}
				if abs, aErr := filepath.Abs(localPath); aErr == nil {
					return []string{"file://" + filepath.Clean(abs)}
				}
				return []string{"file://" + filepath.Clean(localPath)}
			}
		}
	}
	return nil
}

func hasNonZeroTokenUsage(u *lsclient.TokenUsage) bool {
	return u != nil && (u.InputTokens > 0 || u.OutputTokens > 0 || u.CacheReadTokens > 0 || u.CacheWriteTokens > 0 || u.ThinkingTokens > 0 || u.ModelCalls > 0)
}

func tokenUsageDetailToMap(u *lsclient.TokenUsage) map[string]uint64 {
	if u == nil {
		return nil
	}
	var total uint64
	if u.InputTokens > 0 {
		total += uint64(u.InputTokens)
	}
	if u.OutputTokens > 0 {
		total += uint64(u.OutputTokens)
	}
	if u.CacheReadTokens > 0 {
		total += uint64(u.CacheReadTokens)
	}
	if u.CacheWriteTokens > 0 {
		total += uint64(u.CacheWriteTokens)
	}
	if u.ThinkingTokens > 0 {
		total += uint64(u.ThinkingTokens)
	}
	if total == 0 {
		return nil
	}
	return map[string]uint64{"total": total}
}

func collectCascadeTokenUsageDetail(ctx context.Context, ls lsclient.API, cascadeID string) *lsclient.TokenUsage {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return nil
	}
	prov, ok := ls.(lsclient.TokenUsageProvider)
	if !ok {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	uCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	u, err := prov.GetCascadeTokenUsage(uCtx, cascadeID)
	if err != nil || !hasNonZeroTokenUsage(u) {
		return nil
	}
	return cloneTokenUsage(u)
}

func collectCascadeTokenUsage(ctx context.Context, ls lsclient.API, cascadeID string) map[string]uint64 {
	return tokenUsageDetailToMap(collectCascadeTokenUsageDetail(ctx, ls, cascadeID))
}

func buildInboundWorkerPrompt(op remoteOpMessage, effectivePolicy string) string {
	return buildInboundWorkerPromptWithWorktree(op, effectivePolicy, nil)
}

// buildInboundSeedNote renders the crisp gen+1 pre-seed note for a writable worktree that was
// unpacked at the prior deliverable g<prev>/out, steering the worker toward targeted
// incremental patches instead of a from-scratch rewrite. Returns "" for unseeded worktrees.
func buildInboundSeedNote(taskWT *remoteTaskWorktree) string {
	if taskWT == nil || taskWT.readOnly || taskWT.seedGen < 1 || strings.TrimSpace(taskWT.seedRef) == "" ||
		ValidateGitRefName(taskWT.seedRef) != nil || ValidateGitSHA(taskWT.baseSHA) != nil {
		return ""
	}
	shortSHA := shortSeedSHA(taskWT.baseSHA)
	var b strings.Builder
	b.WriteString("## Pre-Seeded Worktree (Apply Incremental Patches)\n")
	fmt.Fprintf(&b, "Your worktree is pre-seeded from g%d/out (%s): `HEAD` is the previous generation's deliverable commit (`%s`), so its edits are already checked out.\n",
		taskWT.seedGen, shortSHA, taskWT.seedRef)
	b.WriteString("- Apply targeted incremental patches on top of that work; do NOT rewrite the deliverable from scratch.\n")
	fmt.Fprintf(&b, "- Review what already exists with `git show --stat %s` and `git log --oneline -5` before editing.\n", shortSHA)
	b.WriteString("- The worktree is writable: edit files in place and `git commit` (or leave edits uncommitted); only your changes on top of the seed are synced back.\n\n")
	return b.String()
}

func buildInboundWorkerPromptWithWorktree(op remoteOpMessage, effectivePolicy string, taskWT *remoteTaskWorktree) string {
	var b strings.Builder
	member := normalizeMember(op.MemberName)
	fmt.Fprintf(&b, "You are remote Comlink worker @%s executing task %q (generation %d) for Nexum Swarm %s.\n\n",
		member, op.TaskName, op.Generation, op.SwarmID)
	if strings.TrimSpace(op.ReworkNotes) != "" {
		fmt.Fprintf(&b, "## Rework Notes (IMPORTANT — Address All Feedback)\n%s\n\n", strings.TrimSpace(op.ReworkNotes))
	}
	if note := buildInboundSeedNote(taskWT); note != "" {
		b.WriteString(note)
	}
	if strings.TrimSpace(op.Purpose) != "" {
		fmt.Fprintf(&b, "## Task Purpose\n%s\n\n", strings.TrimSpace(op.Purpose))
	}
	if strings.TrimSpace(op.AcceptanceCriteria) != "" {
		fmt.Fprintf(&b, "## Acceptance Criteria\n%s\n\n", strings.TrimSpace(op.AcceptanceCriteria))
	}
	if strings.TrimSpace(op.Brief) != "" {
		fmt.Fprintf(&b, "## Assignment Brief\n%s\n\n", strings.TrimSpace(op.Brief))
	}
	if len(op.Outputs) > 0 {
		fmt.Fprintf(&b, "## Declared Output Slots\n%s\n\n", strings.Join(op.Outputs, ", "))
	}
	if len(op.OwnedPaths) > 0 {
		fmt.Fprintf(&b, "## Owned Paths (Edit ONLY these paths)\n%s\n\n", strings.Join(op.OwnedPaths, ", "))
	}
	if len(op.ReadPaths) > 0 {
		fmt.Fprintf(&b, "## Read-Only Reference Paths\n%s\n\n", strings.Join(op.ReadPaths, ", "))
	}
	if op.ReadOnly {
		b.WriteString("## Mode\nThis task is READ-ONLY. Do NOT modify repository files.\n\n")
	}
	if taskWT != nil && (taskWT.goCacheDir != "" || taskWT.goWorkPath != "" || len(taskWT.mounts) > 0 || taskWT.readOnly) {
		b.WriteString("## Remote Build & Workspace Environment\n")
		if taskWT.readOnly && taskWT.path != "" {
			fmt.Fprintf(&b, "- Read-Only Checkout Path: `%s` (commit `%s`)\n", taskWT.path, taskWT.baseSHA)
		}
		if taskWT.goCacheDir != "" {
			fmt.Fprintf(&b, "- NECTERE_REMOTE_GOCACHE / GOCACHE: `%s` (sticky per-repo build cache; pass `GOCACHE=%s` on `go build` / `go test` commands)\n",
				taskWT.goCacheDir, taskWT.goCacheDir)
		}
		if taskWT.goWorkPath != "" {
			fmt.Fprintf(&b, "- GOWORK: `%s` (transient multi-repo `go.work`; pass `GOWORK=%s` and do NOT modify tracked `go.mod` / `go.sum`)\n",
				taskWT.goWorkPath, taskWT.goWorkPath)
		}
		for _, m := range taskWT.mounts {
			fmt.Fprintf(&b, "- Mounted Worktree `%s`: `%s`\n", m.RelMount, m.MountDir)
		}
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "## Effective Permission Policy\n%s\n\n", effectivePolicy)
	b.WriteString(`## Remote Comlink Direct-Response Protocol (MANDATORY)
- You are running on a remote Comlink worker host without local enrollment in the parent swarm's MCP database.
- DO NOT call nex_work_report, nex_wait, nex_task_claim, nex_board_read, or any other nex_* swarm MCP tools.
- Complete the task directly and return your final deliverable as your final message. The Comlink daemon automatically signs and transmits your OpWorkReport back to the parent swarm.
- You may respond either in plain markdown/text OR as a JSON object:
  {"summary": "<concise 1-2 sentence summary>", "outcome": "completed", "content": "<full deliverable>"}
  (Valid outcome values: "completed", "attempted", "failed_safely", "specification_defect_reported".)
`)
	return b.String()
}

func buildInboundReviewPrompt(op remoteOpMessage, effectivePolicy string, reviewWT *remoteTaskWorktree) string {
	var b strings.Builder
	member := normalizeMember(op.MemberName)
	fmt.Fprintf(&b, "You are independent read-only remote Comlink witness @%s reviewing task %q (generation %d, assignee @%s) for Nexum Swarm %s.\n\n",
		member, op.TaskName, op.Generation, normalizeMember(op.Assignee), op.SwarmID)
	if strings.TrimSpace(op.Purpose) != "" {
		fmt.Fprintf(&b, "## Task Purpose\n%s\n\n", strings.TrimSpace(op.Purpose))
	}
	if strings.TrimSpace(op.AcceptanceCriteria) != "" {
		fmt.Fprintf(&b, "## Acceptance Criteria\n%s\n\n", strings.TrimSpace(op.AcceptanceCriteria))
	}
	if strings.TrimSpace(op.Brief) != "" {
		fmt.Fprintf(&b, "## Verifier Brief\n%s\n\n", strings.TrimSpace(op.Brief))
	}
	if strings.TrimSpace(op.ReportSummary) != "" {
		fmt.Fprintf(&b, "## Worker Report Summary\n%s\n\n", strings.TrimSpace(op.ReportSummary))
	}
	if strings.TrimSpace(op.ArtifactDigest) != "" {
		fmt.Fprintf(&b, "## Artifact SHA-256 Digest\n%s\n\n", strings.TrimSpace(op.ArtifactDigest))
	}
	if len(op.OwnedPaths) > 0 {
		fmt.Fprintf(&b, "## Task Owned Paths\n%s\n\n", strings.Join(op.OwnedPaths, ", "))
	}
	if len(op.ReadPaths) > 0 {
		fmt.Fprintf(&b, "## Task Read Paths\n%s\n\n", strings.Join(op.ReadPaths, ", "))
	}
	fmt.Fprintf(&b, "## Effective Permission Policy\n%s (strictly read-only)\n\n", effectivePolicy)
	if reviewWT != nil {
		b.WriteString("## Deliverable Git Worktree (Read-Only Inspection)\n")
		b.WriteString("The worker's exact submitted git commit has been unpacked into an isolated read-only worktree for direct inspection:\n")
		if reviewWT.path != "" {
			fmt.Fprintf(&b, "- Worktree Path: `%s`\n", reviewWT.path)
		}
		if reviewWT.baseSHA != "" {
			fmt.Fprintf(&b, "- Submitted Commit SHA (`HEAD`): `%s`\n", reviewWT.baseSHA)
		}
		if op.CodeSync != nil && strings.TrimSpace(op.CodeSync.BaseSHA) != "" {
			fmt.Fprintf(&b, "- Base Commit SHA: `%s` (inspect changes with `git diff %s..HEAD` or `git show --stat HEAD`)\n",
				strings.TrimSpace(op.CodeSync.BaseSHA), strings.TrimSpace(op.CodeSync.BaseSHA))
		}
		if reviewWT.goCacheDir != "" {
			fmt.Fprintf(&b, "- GOCACHE: `%s`\n", reviewWT.goCacheDir)
		}
		if reviewWT.goWorkPath != "" {
			fmt.Fprintf(&b, "- GOWORK: `%s`\n", reviewWT.goWorkPath)
		}
		for _, m := range reviewWT.mounts {
			fmt.Fprintf(&b, "- Mounted Worktree `%s`: `%s`\n", m.RelMount, m.MountDir)
		}
		b.WriteString("- Inspect the files and git diff directly inside this worktree (read-only) to independently verify every acceptance criterion.\n\n")
	}
	b.WriteString("## Full Deliverable Content\n")
	if op.ArtifactPreview != "" {
		b.WriteString(op.ArtifactPreview)
		if !strings.HasSuffix(op.ArtifactPreview, "\n") {
			b.WriteByte('\n')
		}
	} else {
		b.WriteString("(empty artifact payload)\n")
	}
	fmt.Fprintf(&b, `
## Remote Comlink Witness Review Protocol (MANDATORY)
- You are strictly READ-ONLY. Never edit or create files.
- DO NOT call nex_witness_review, nex_wait, nex_board_read, or any other nex_* swarm MCP tools. The Comlink daemon automatically transmits your signed OpWitnessReview back to the parent swarm.
- Respond ONLY with a valid JSON object containing an explicit boolean "dissent" and a concise evidence-backed "assessment":
  {"dissent": false, "assessment": "<evidence-backed verdict verifying every acceptance criterion or listing concrete blocking defects>"}
- Set "dissent": false ONLY when ALL acceptance criteria are verified; otherwise set "dissent": true. Any non-JSON reply or missing boolean "dissent" fails closed as dissent=true.
- Assessment budget (MANDATORY): keep "assessment" strictly <= %d bytes (~400 words max, concise evidence bullets only) so it fits inline cleanly alongside Nexum's %d-byte GradedReview cap (assessments > %d bytes trigger packet-stream overflow fallback).
`, DefaultReviewPromptBudgetBytes, DefaultReviewInlineMaxBytes, DefaultReviewInlineMaxBytes)
	return b.String()
}

func buildRemoteChildCoordinatorPrompt(
	childSwarmID, parentSwarmID, parentTaskName, title, goalPurpose, constraints, permPolicy string,
	grant swarm.DelegationGrant,
	seedEntries []swarm.BlackboardEntry,
) string {
	var b strings.Builder
	fmt.Fprintf(&b, "You are the coordinator of delegated remote child Nexum Swarm %q", childSwarmID)
	if strings.TrimSpace(title) != "" {
		fmt.Fprintf(&b, " (%s)", strings.TrimSpace(title))
	}
	fmt.Fprintf(&b, " for parent swarm %q", parentSwarmID)
	if strings.TrimSpace(parentTaskName) != "" {
		fmt.Fprintf(&b, " (parent task %q)", strings.TrimSpace(parentTaskName))
	}
	b.WriteString(".\n\n")

	fmt.Fprintf(&b, "## Goal\n%s\n\n", strings.TrimSpace(goalPurpose))

	if strings.TrimSpace(constraints) != "" {
		fmt.Fprintf(&b, "## Constraints\n%s\n\n", strings.TrimSpace(constraints))
	}
	if len(grant.PathEnvelope) > 0 {
		fmt.Fprintf(&b, "## Path Envelope (Edit ONLY within these paths)\n%s\n\n", strings.Join(grant.PathEnvelope, ", "))
	}
	if grant.RemoteMemberQuota > 0 || permPolicy != "" || grant.Depth > 0 {
		b.WriteString("## Delegation Policy\n")
		if permPolicy != "" {
			fmt.Fprintf(&b, "- Permission Policy: %s\n", permPolicy)
		}
		if grant.RemoteMemberQuota > 0 {
			fmt.Fprintf(&b, "- Remote Member Quota: %d\n", grant.RemoteMemberQuota)
		}
		if grant.Depth > 0 {
			fmt.Fprintf(&b, "- Nesting Depth: %d\n", grant.Depth)
		}
		b.WriteByte('\n')
	}
	if len(seedEntries) > 0 {
		fmt.Fprintf(&b, "## Seeded Blackboard Summary (%d entries)\n", len(seedEntries))
		const maxSeedSummary = 20
		for i, ent := range seedEntries {
			if i >= maxSeedSummary {
				fmt.Fprintf(&b, "- ... (+%d more entries; inspect via nex_blackboard_query)\n", len(seedEntries)-maxSeedSummary)
				break
			}
			line := fmt.Sprintf("- [%s/%s] %s",
				nonEmptyString(ent.Kind, "entry"),
				nonEmptyString(ent.Domain, "general"),
				truncateRunes(strings.TrimSpace(ent.Title), 120))
			if body := truncateRunes(strings.TrimSpace(ent.Body), 240); body != "" {
				line += ": " + body
			}
			b.WriteString(line + "\n")
		}
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "## Execution & Completion Protocol (MANDATORY)\n"+
		"- Your delegated child swarm %q is already initialized and enrolled in the local Nectere MCP server.\n"+
		"- Plan and execute child tasks, workers, and independent verifiers using nex_* MCP tools (nex_task_create, nex_worker_spawn, nex_blackboard_query, nex_swarm_status, nex_wait).\n"+
		"- When all child tasks have settled and deliverables are verified, finish the child swarm via `nex_worker_manage(swarm_id=%q, action=\"finish\", status=\"completed\")` so the daemon automatically streams the signed RemoteChildProofArchive and reverse code sync back to the parent swarm.\n",
		childSwarmID, childSwarmID)
	return b.String()
}

var fencedJSONBlockRe = regexp.MustCompile("(?s)^```(?:json)?\\s*(\\{.*\\})\\s*```$")
var anyFencedBlockRe = regexp.MustCompile("(?s)```([a-zA-Z0-9_-]*)\\s*(.*?)\\s*```")

type workerReportEnvelope struct {
	Summary string `json:"summary"`
	Outcome string `json:"outcome"`
	Content string `json:"content"`
}

func parseWorkerOutcome(raw string) (nex.WorkOutcome, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return nex.WorkCompleted, true
	case string(nex.WorkCompleted):
		return nex.WorkCompleted, true
	case string(nex.WorkAttempted):
		return nex.WorkAttempted, true
	case string(nex.WorkFailedSafely):
		return nex.WorkFailedSafely, true
	case string(nex.WorkSpecDefect):
		return nex.WorkSpecDefect, true
	default:
		return "", false
	}
}

var workerSummaryFieldRe = regexp.MustCompile(`"summary"\s*:\s*("(?:[^"\\]|\\.)*")`)

// escapeControlCharsInJSONStrings escapes raw literal newlines, carriage returns, and tabs
// inside JSON string literals so multiline JSON envelopes emitted by smaller LLMs parse cleanly.
func escapeControlCharsInJSONStrings(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 32)
	inString := false
	escaped := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !inString {
			if ch == '"' {
				inString = true
			}
			b.WriteByte(ch)
			continue
		}
		if escaped {
			escaped = false
			b.WriteByte(ch)
			continue
		}
		switch ch {
		case '\\':
			escaped = true
			b.WriteByte(ch)
		case '"':
			inString = false
			b.WriteByte(ch)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if ch < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, ch)
			} else {
				b.WriteByte(ch)
			}
		}
	}
	return b.String()
}

func isStructuralNoiseLine(line string) bool {
	if line == "" {
		return true
	}
	if strings.HasPrefix(line, "```") || strings.HasPrefix(line, "~~~") {
		return true
	}
	switch line {
	case "{", "}", "[", "]", "},", "],", "---", "===", "***":
		return true
	}
	return false
}

func cleanWorkerFallbackSummary(s string, maxRunes int) string {
	// If a broken/truncated JSON envelope still has an intact "summary": "..." field, recover it.
	if m := workerSummaryFieldRe.FindStringSubmatch(s); len(m) >= 2 {
		var recovered string
		if err := json.Unmarshal([]byte(m[1]), &recovered); err == nil {
			recovered = strings.TrimSpace(recovered)
			if recovered != "" {
				return truncateRunes(recovered, maxRunes)
			}
		}
	}
	for _, rawLine := range strings.Split(s, "\n") {
		l := strings.TrimSpace(rawLine)
		if isStructuralNoiseLine(l) {
			continue
		}
		return truncateRunes(l, maxRunes)
	}
	return firstLineSummary(s, maxRunes)
}

func tryParseWorkerReportEnvelope(cand, fullTrimmed string) (content, summary string, outcome nex.WorkOutcome, ok bool) {
	cand = strings.TrimSpace(cand)
	if !strings.HasPrefix(cand, "{") || !strings.HasSuffix(cand, "}") {
		return "", "", "", false
	}
	var env workerReportEnvelope
	if err := json.Unmarshal([]byte(cand), &env); err != nil {
		fixed := escapeControlCharsInJSONStrings(cand)
		if fixed == cand || json.Unmarshal([]byte(fixed), &env) != nil {
			return "", "", "", false
		}
	}
	outVal, validOut := parseWorkerOutcome(env.Outcome)
	envContent := strings.TrimSpace(env.Content)
	envSummary := strings.TrimSpace(env.Summary)
	if envContent == "" && !(envSummary != "" && validOut && env.Outcome != "") {
		return "", "", "", false
	}
	if !validOut {
		outVal = nex.WorkCompleted
	}
	if envContent == "" {
		envContent = fullTrimmed
	}
	if envSummary == "" {
		envSummary = cleanWorkerFallbackSummary(envContent, 240)
	}
	return envContent, envSummary, outVal, true
}

// parseWorkerReportReply parses an optional top-level JSON envelope {summary, outcome, content}
// (raw, multiline, fenced ```json block, or prefixed/suffixed by prose) and falls back cleanly
// without ever yielding bare structural punctuation like "{" or "```json" as the summary.
func parseWorkerReportReply(lastReply string) (content, summary string, outcome nex.WorkOutcome) {
	trimmed := strings.TrimSpace(lastReply)
	if trimmed == "" {
		return "", "", nex.WorkCompleted
	}

	// 1. Standalone JSON object fast path.
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		if c, s, o, ok := tryParseWorkerReportEnvelope(trimmed, trimmed); ok {
			return c, s, o
		}
	}

	// 2. Standalone fenced ```json block fast path.
	if m := fencedJSONBlockRe.FindStringSubmatch(trimmed); len(m) >= 2 {
		if c, s, o, ok := tryParseWorkerReportEnvelope(m[1], trimmed); ok {
			return c, s, o
		}
	}

	// 3. Prefixed/suffixed fenced JSON blocks (check last-to-first so final report block wins).
	if fenceMatches := anyFencedBlockRe.FindAllStringSubmatch(trimmed, -1); len(fenceMatches) > 0 {
		for i := len(fenceMatches) - 1; i >= 0; i-- {
			lang := strings.TrimSpace(fenceMatches[i][1])
			body := strings.TrimSpace(fenceMatches[i][2])
			if strings.EqualFold(lang, "json") || (lang == "" && strings.HasPrefix(body, "{")) {
				if c, s, o, ok := tryParseWorkerReportEnvelope(body, trimmed); ok {
					return c, s, o
				}
			}
		}
	}

	// 4. Inline JSON objects embedded in prose (prefixed or suffixed text).
	inlineObjs := extractInlineJSONObjects(trimmed)
	for i := len(inlineObjs) - 1; i >= 0; i-- {
		if c, s, o, ok := tryParseWorkerReportEnvelope(inlineObjs[i], trimmed); ok {
			return c, s, o
		}
	}

	// 5. Outermost '{'..'}' span (catches prefixed/fenced multiline JSON with raw control chars).
	if start := strings.IndexByte(trimmed, '{'); start >= 0 {
		if end := strings.LastIndexByte(trimmed, '}'); end > start {
			if c, s, o, ok := tryParseWorkerReportEnvelope(trimmed[start:end+1], trimmed); ok {
				return c, s, o
			}
		}
	}

	return trimmed, cleanWorkerFallbackSummary(trimmed, 240), nex.WorkCompleted
}

type reviewVerdictEnvelope struct {
	Dissent    *bool  `json:"dissent"`
	Assessment string `json:"assessment"`
}

var (
	reviewDissentFirstRe      = regexp.MustCompile(`(?s)^\{\s*"dissent"\s*:\s*(true|false)\s*,\s*"assessment"\s*:\s*"(.*)"\s*\}$`)
	reviewAssessmentFirstRe   = regexp.MustCompile(`(?s)^\{\s*"assessment"\s*:\s*"(.*)"\s*,\s*"dissent"\s*:\s*(true|false)\s*\}$`)
	reviewNestedObjectCloseRe = regexp.MustCompile(`"\s*\}`)
	reviewDissentKeyRe        = regexp.MustCompile(`(?i)"dissent"\s*:`)
)

func hasOddTrailingBackslashes(s string) bool {
	n := 0
	for i := len(s) - 1; i >= 0 && s[i] == '\\'; i-- {
		n++
	}
	return n%2 == 1
}

func isHexByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

// escapeMalformedJSONStringBody preserves valid JSON escapes, doubles stray backslashes,
// escapes unescaped double quotes, and escapes raw ASCII control characters.
func escapeMalformedJSONStringBody(inner string) string {
	var b strings.Builder
	b.Grow(len(inner) + 16)
	for i := 0; i < len(inner); i++ {
		ch := inner[i]
		switch ch {
		case '\\':
			if i+1 < len(inner) {
				next := inner[i+1]
				switch next {
				case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
					b.WriteByte('\\')
					b.WriteByte(next)
					i++
					continue
				case 'u':
					if i+5 < len(inner) && isHexByte(inner[i+2]) && isHexByte(inner[i+3]) && isHexByte(inner[i+4]) && isHexByte(inner[i+5]) {
						b.WriteString(inner[i : i+6])
						i += 5
						continue
					}
				}
			}
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if ch < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, ch)
			} else {
				b.WriteByte(ch)
			}
		}
	}
	return b.String()
}

// repairReviewJSONObject performs strictly fail-closed recovery for a single complete
// two-key {"dissent": bool, "assessment": "..."} object whose assessment contains
// unescaped double quotes, stray backslashes, or raw control chars. Rejects escaped
// closing quotes, code fences, nested "}", or embedded "dissent": keys so it can never
// bridge across two verdict objects or mask a dissenting verdict.
func repairReviewJSONObject(cand string) (string, bool) {
	trimmed := strings.TrimSpace(cand)
	var dissentLit, inner string
	if m := reviewDissentFirstRe.FindStringSubmatch(trimmed); len(m) == 3 {
		dissentLit, inner = m[1], m[2]
	} else if m := reviewAssessmentFirstRe.FindStringSubmatch(trimmed); len(m) == 3 {
		inner, dissentLit = m[1], m[2]
	} else {
		return "", false
	}
	if hasOddTrailingBackslashes(inner) ||
		strings.Contains(inner, "```") ||
		reviewNestedObjectCloseRe.MatchString(inner) ||
		reviewDissentKeyRe.MatchString(inner) {
		return "", false
	}
	return `{"dissent": ` + dissentLit + `, "assessment": "` + escapeMalformedJSONStringBody(inner) + `"}`, true
}

func unmarshalReviewJSONObject(cand string) (isObj bool, hasBool bool, dissent bool, assessment string) {
	var rawObj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(cand), &rawObj); err != nil || rawObj == nil {
		return false, false, true, ""
	}
	var env reviewVerdictEnvelope
	if err := json.Unmarshal([]byte(cand), &env); err != nil || env.Dissent == nil {
		return true, false, true, ""
	}
	return true, true, *env.Dissent, strings.TrimSpace(env.Assessment)
}

func evaluateReviewJSONObject(cand string) (isObj bool, hasBool bool, dissent bool, assessment string) {
	if isObj, hasBool, dissent, assessment = unmarshalReviewJSONObject(cand); isObj {
		return isObj, hasBool, dissent, assessment
	}
	if fixed := escapeControlCharsInJSONStrings(cand); fixed != cand {
		if isObj, hasBool, dissent, assessment = unmarshalReviewJSONObject(fixed); isObj {
			return isObj, hasBool, dissent, assessment
		}
	}
	if repaired, ok := repairReviewJSONObject(cand); ok {
		return unmarshalReviewJSONObject(repaired)
	}
	return false, false, true, ""
}

func extractInlineJSONObjects(s string) []string {
	var out []string
	for i := 0; i < len(s); i++ {
		if s[i] != '{' {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(s[i:]))
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			continue
		}
		trimmed := strings.TrimSpace(string(raw))
		if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
			out = append(out, trimmed)
		}
		if off := int(dec.InputOffset()); off > 1 {
			i += off - 1
		}
	}
	return out
}

// parseReviewVerdictReply parses a verifier reply strictly FAIL-CLOSED:
//   - If the entire trimmed reply is a single valid JSON object, evaluates it directly.
//   - Otherwise inspects EVERY JSON fenced block, the first-{-to-last-} span, and any
//     inline JSON objects outside fenced blocks.
//   - Returns dissent=false ONLY if at least one JSON object parsed, zero JSON fenced
//     blocks were malformed, and EVERY parsed JSON object contained an explicit JSON
//     boolean "dissent": false. Any conflicting dissent=true, missing/null/non-bool
//     dissent, malformed JSON fence, or unparseable reply fails closed as dissent=true.
func parseReviewVerdictReply(lastReply string) (dissent bool, assessment string) {
	trimmed := strings.TrimSpace(lastReply)
	if trimmed == "" {
		return true, "fail-closed dissent: remote verifier returned empty reply"
	}

	// Fast path: when the entire trimmed reply is a single standalone JSON object,
	// evaluate it directly so escaped markdown fences inside "assessment" cannot interfere.
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		if isObj, hasBool, d, a := evaluateReviewJSONObject(trimmed); isObj {
			if !hasBool {
				return true, fmt.Sprintf("fail-closed dissent: verifier JSON missing explicit boolean \"dissent\" field (raw: %s)",
					truncateRunes(trimmed, 400))
			}
			if a == "" {
				if d {
					a = "Dissenting verdict from remote verifier."
				} else {
					a = "Approved by remote verifier."
				}
			}
			return d, a
		}
	}

	var candidates []string
	seenCand := make(map[string]struct{})
	addCandidate := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		if _, dup := seenCand[s]; dup {
			return
		}
		seenCand[s] = struct{}{}
		candidates = append(candidates, s)
	}

	// Inspect ALL fenced blocks; strip all fenced spans before scanning inline JSON.
	hasMalformedJSONFence := false
	fenceMatches := anyFencedBlockRe.FindAllStringSubmatchIndex(trimmed, -1)
	var outsideBuf strings.Builder
	cursor := 0
	for _, loc := range fenceMatches {
		outsideBuf.WriteString(trimmed[cursor:loc[0]])
		outsideBuf.WriteByte(' ')
		cursor = loc[1]

		lang := strings.TrimSpace(trimmed[loc[2]:loc[3]])
		body := strings.TrimSpace(trimmed[loc[4]:loc[5]])
		if strings.EqualFold(lang, "json") || (lang == "" && strings.HasPrefix(body, "{")) {
			if isObj, _, _, _ := evaluateReviewJSONObject(body); !isObj {
				hasMalformedJSONFence = true
			} else {
				addCandidate(body)
			}
		}
	}
	outsideBuf.WriteString(trimmed[cursor:])
	outsideText := outsideBuf.String()
	if strings.Contains(outsideText, "```") {
		hasMalformedJSONFence = true
	}

	// Also consider first-{-to-last-} span and any inline JSON objects outside fences.
	if start := strings.IndexByte(trimmed, '{'); start >= 0 {
		if end := strings.LastIndexByte(trimmed, '}'); end > start {
			addCandidate(trimmed[start : end+1])
		}
	}
	for _, inlineObj := range extractInlineJSONObjects(outsideText) {
		addCandidate(inlineObj)
	}

	parsedCount := 0
	sawDissentTrue := false
	sawInvalidOrMissing := false
	lastDissentAssessment := ""
	lastApproveAssessment := ""

	for _, cand := range candidates {
		isObj, hasBool, d, a := evaluateReviewJSONObject(cand)
		if !isObj {
			continue
		}
		parsedCount++
		if !hasBool {
			sawInvalidOrMissing = true
			continue
		}
		if d {
			sawDissentTrue = true
			if a != "" {
				lastDissentAssessment = a
			}
		} else if a != "" {
			lastApproveAssessment = a
		}
	}

	if sawDissentTrue {
		if lastDissentAssessment == "" {
			lastDissentAssessment = "Dissenting verdict from remote verifier."
		}
		return true, lastDissentAssessment
	}
	if hasMalformedJSONFence {
		return true, fmt.Sprintf("fail-closed dissent: verifier reply contained malformed JSON fenced block (raw: %s)",
			truncateRunes(trimmed, 400))
	}
	if parsedCount == 0 {
		return true, fmt.Sprintf("fail-closed dissent: unparseable verifier response (expected JSON {\"dissent\": bool, \"assessment\": string}): %s",
			truncateRunes(trimmed, 400))
	}
	if sawInvalidOrMissing {
		return true, fmt.Sprintf("fail-closed dissent: verifier JSON missing explicit boolean \"dissent\" field (raw: %s)",
			truncateRunes(trimmed, 400))
	}
	if lastApproveAssessment == "" {
		lastApproveAssessment = "Approved by remote verifier."
	}
	return false, lastApproveAssessment
}

func firstLineSummary(s string, maxRunes int) string {
	for _, line := range strings.Split(s, "\n") {
		l := strings.TrimSpace(line)
		if l != "" {
			return truncateRunes(l, maxRunes)
		}
	}
	return ""
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	var b strings.Builder
	count := 0
	for _, r := range s {
		if count >= maxRunes {
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
}

func sanitizeIDToken(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "x"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return truncateRunes(b.String(), 40)
}

func (h *InboundDaemonHandler) hasRemoteSingleTaskBridge(swarmID string) bool {
	if h == nil || h.swarms == nil {
		return false
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return false
	}
	_, enrolled := h.swarms.GetSwarmReadOnly(sid)
	return enrolled
}

func (h *InboundDaemonHandler) fetchInboundArtifactPacket(
	ctx context.Context,
	meta InboundMessageContext,
	ref RemoteArtifactPacketRef,
	expectedSHA string,
) (VerifiedRemoteArtifactPacket, error) {
	if h == nil || h.fed == nil {
		return VerifiedRemoteArtifactPacket{}, ErrPacketSpillUnavailable
	}
	fetcher := h.fed.PacketMeshFetcher()
	if fetcher == nil {
		return VerifiedRemoteArtifactPacket{}, ErrPacketSpillUnavailable
	}
	var expectedPub ed25519.PublicKey
	if meta.PeerPub != nil && len(meta.PeerPub.Signing) == ed25519.PublicKeySize {
		expectedPub = ed25519.PublicKey(slices.Clone(meta.PeerPub.Signing))
	} else {
		expectedPub = h.fed.peerDaemonPublicKey(meta.PeerNumber)
	}
	verified, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
		Fetcher:           fetcher,
		Ref:               ref,
		ExpectedAuthorPub: expectedPub,
		MaxBytes:          h.maxTransferBytes,
	})
	if err != nil {
		return VerifiedRemoteArtifactPacket{}, err
	}
	if want := strings.TrimSpace(expectedSHA); want != "" && !strings.EqualFold(verified.Ref.TotalSHA256, want) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: artifact digest %s != expected %s", ErrPacketDigest, verified.Ref.TotalSHA256, want)
	}
	return verified, nil
}
