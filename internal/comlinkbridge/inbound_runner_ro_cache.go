package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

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

// evictIdleRepo removes all unreferenced cached worktrees for repoFP if no entry
// for repoFP is currently referenced or building. Returns false if repoFP is busy.
func (c *roWorktreeCache) evictIdleRepo(repoFP string) bool {
	if c == nil || strings.TrimSpace(repoFP) == "" {
		return true
	}
	fp := strings.TrimSpace(repoFP)
	c.mu.Lock()
	for k, ent := range c.entries {
		if k.repoFP == fp && ent.refCount > 0 {
			c.mu.Unlock()
			return false
		}
	}
	for k := range c.inFlight {
		if k.repoFP == fp {
			c.mu.Unlock()
			return false
		}
	}
	var evicted []*roWorktreeEntry
	for k, ent := range c.entries {
		if k.repoFP == fp {
			evicted = append(evicted, ent)
			delete(c.entries, k)
			c.evictions.Add(1)
		}
	}
	c.mu.Unlock()
	for _, ent := range evicted {
		_ = os.Remove(ent.readyPath)
		cleanupRemoteWorktree(ent.repoDir, ent.dir)
	}
	return true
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
