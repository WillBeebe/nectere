package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

type coldBootstrapStats struct {
	Attempts  atomic.Int64
	Succeeded atomic.Int64
	Failures  atomic.Int64
	CacheHits atomic.Int64
	Evictions atomic.Int64
	SeedBytes atomic.Int64
}

func parseBootstrapBoolEnv(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

func (f *PeerSessions) coldBootstrapSendEnabled() bool {
	if f == nil {
		return false
	}
	if f.allowColdBootstrapSend != nil {
		return *f.allowColdBootstrapSend
	}
	return parseBootstrapBoolEnv(EnvComlinkColdBootstrapSend)
}

func (h *InboundDaemonHandler) coldBootstrapEnabled() bool {
	if h == nil {
		return false
	}
	if h.coldBootstrapRepos != nil {
		return *h.coldBootstrapRepos
	}
	return parseBootstrapBoolEnv(EnvComlinkColdBootstrapRepos)
}

func (h *InboundDaemonHandler) managedRepoCacheMaxBytes() int64 {
	if h != nil && h.repoCacheMaxBytes != 0 {
		return h.repoCacheMaxBytes
	}
	if raw := strings.TrimSpace(os.Getenv(EnvComlinkRepoCacheMaxBytes)); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return n
		}
	}
	return DefaultRepoCacheMaxBytes
}

// managedRepoCacheDir returns the persistent, owner-only root directory for
// first-dispatch bootstrapped bare repositories and their daemon-only anchors.
// Non-protected custom/test DataDirs store caches at <DataDir>/repos. When
// DataDir lies inside a protected agent configuration subtree (or is unset),
// the cache routes to <os.UserCacheDir()>/nectere/repos so it stays both
// persistent across daemon restarts/reboots and outside the protected subtree.
func (h *InboundDaemonHandler) managedRepoCacheDir() string {
	if h != nil && h.repoCacheDir != "" {
		return filepath.Clean(h.repoCacheDir)
	}
	if envDir := strings.TrimSpace(os.Getenv(EnvComlinkRepoCacheDir)); envDir != "" {
		return filepath.Clean(envDir)
	}
	var dataDir string
	if h != nil {
		dataDir = strings.TrimSpace(h.opts.DataDir)
		if dataDir == "" && h.fed != nil {
			if sp := strings.TrimSpace(h.fed.StatePath()); sp != "" {
				dataDir = filepath.Dir(sp)
			}
		}
	}
	if dataDir != "" && !isProtectedAgentConfigPath(dataDir) {
		return filepath.Join(filepath.Clean(dataDir), "repos")
	}
	if uc, err := os.UserCacheDir(); err == nil {
		uc = strings.TrimSpace(uc)
		if uc != "" && !isProtectedAgentConfigPath(uc) {
			return filepath.Join(filepath.Clean(uc), "nectere", "repos")
		}
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("nectere-repo-cache-%d", os.Getuid()))
}

func managedRepoBareDir(root, fp string) string      { return filepath.Join(root, fp+".git") }
func managedRepoAnchorDir(root, fp string) string    { return filepath.Join(root, fp+".anchor") }
func managedRepoReadyFile(root, fp string) string    { return filepath.Join(root, fp+".ready") }
func managedRepoLastUsedFile(root, fp string) string { return filepath.Join(root, fp+".lastused") }
func managedRepoLockFile(root, fp string) string     { return filepath.Join(root, fp+".lock") }

func ensureNoSymlinkPath(path string, wantDir bool) (bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return true, fmt.Errorf("comlinkbridge/bootstrap: refusing symlink path %q", path)
	}
	if wantDir && !info.IsDir() {
		return true, fmt.Errorf("comlinkbridge/bootstrap: expected directory at %q", path)
	}
	if !wantDir && !info.Mode().IsRegular() {
		return true, fmt.Errorf("comlinkbridge/bootstrap: expected regular file at %q", path)
	}
	return true, nil
}

func ensureManagedRepoCacheRoot(root string) error {
	if _, err := ensureNoSymlinkPath(root, true); err != nil {
		return err
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return fmt.Errorf("comlinkbridge/bootstrap: create cache root %q: %w", root, err)
	}
	if _, err := ensureNoSymlinkPath(root, true); err != nil {
		return err
	}
	_ = os.Chmod(root, 0o700)
	return nil
}

func sameCanonicalPath(a, b string) bool {
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if ca == cb {
		return true
	}
	if ra, err := filepath.EvalSymlinks(ca); err == nil {
		ca = filepath.Clean(ra)
	}
	if rb, err := filepath.EvalSymlinks(cb); err == nil {
		cb = filepath.Clean(rb)
	}
	return ca == cb
}

func (h *InboundDaemonHandler) managedBootstrapFPForDir(dir string) (root, fp string, ok bool) {
	if h == nil || strings.TrimSpace(dir) == "" {
		return "", "", false
	}
	root = filepath.Clean(h.managedRepoCacheDir())
	clean := filepath.Clean(dir)
	if !strings.HasSuffix(clean, ".anchor") {
		return "", "", false
	}
	if !sameCanonicalPath(filepath.Dir(clean), root) {
		return "", "", false
	}
	cand := strings.TrimSuffix(filepath.Base(clean), ".anchor")
	if ValidateRepoFingerprint(cand) != nil {
		return "", "", false
	}
	return root, cand, true
}

func (h *InboundDaemonHandler) isManagedBootstrapRepo(dir string) bool {
	_, _, ok := h.managedBootstrapFPForDir(dir)
	return ok
}

func (h *InboundDaemonHandler) getBootstrapSem(fp string) chan struct{} {
	h.bootstrapLocksMu.Lock()
	defer h.bootstrapLocksMu.Unlock()
	if h.bootstrapLocks == nil {
		h.bootstrapLocks = make(map[string]chan struct{})
	}
	sem := h.bootstrapLocks[fp]
	if sem == nil {
		sem = make(chan struct{}, 1)
		h.bootstrapLocks[fp] = sem
	}
	return sem
}

func (h *InboundDaemonHandler) hasActiveBootstrap(fp string) bool {
	if h == nil || fp == "" {
		return false
	}
	h.bootstrapLocksMu.Lock()
	defer h.bootstrapLocksMu.Unlock()
	return h.bootstrapActive[fp] > 0
}

func (h *InboundDaemonHandler) lockBootstrapFingerprint(ctx context.Context, root, fp string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sem := h.getBootstrapSem(fp)
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	f, err := lockRepoBootstrapFile(ctx, managedRepoLockFile(root, fp))
	if err != nil {
		<-sem
		return nil, err
	}
	h.bootstrapLocksMu.Lock()
	if h.bootstrapActive == nil {
		h.bootstrapActive = make(map[string]int)
	}
	h.bootstrapActive[fp]++
	h.bootstrapLocksMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			h.bootstrapLocksMu.Lock()
			if h.bootstrapActive[fp] <= 1 {
				delete(h.bootstrapActive, fp)
			} else {
				h.bootstrapActive[fp]--
			}
			h.bootstrapLocksMu.Unlock()
			unlockRepoBootstrapFile(f)
			<-sem
		})
	}, nil
}

func (h *InboundDaemonHandler) tryLockBootstrapForEvict(root, fp string) (func(), bool) {
	sem := h.getBootstrapSem(fp)
	select {
	case sem <- struct{}{}:
	default:
		return nil, false
	}
	f, ok, err := tryLockRepoBootstrapFile(managedRepoLockFile(root, fp))
	if err != nil || !ok {
		<-sem
		return nil, false
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			unlockRepoBootstrapFile(f)
			<-sem
		})
	}, true
}

func computeBareRepoFingerprint(ctx context.Context, bareDir, commitSHA string) (string, error) {
	out, err := runHardenedGit(ctx, bareDir, "rev-list", "--max-parents=0", commitSHA, "--")
	if err != nil {
		return "", fmt.Errorf("list root commits: %w", err)
	}
	seen := make(map[string]struct{})
	for _, line := range strings.Split(out, "\n") {
		s := strings.TrimSpace(line)
		if s != "" && ValidateGitSHA(s) == nil {
			seen[s] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return "", errors.New("repository commit has no root commits")
	}
	roots := slices.Sorted(maps.Keys(seen))
	sum := sha256.Sum256([]byte("nectere-repo-fp/v1:" + strings.Join(roots, ",")))
	return hex.EncodeToString(sum[:]), nil
}

func validateManagedBootstrapStore(ctx context.Context, root, fp string) (string, bool) {
	if ValidateRepoFingerprint(fp) != nil {
		return "", false
	}
	if ok, err := ensureNoSymlinkPath(root, true); err != nil || !ok {
		return "", false
	}
	if ok, err := ensureNoSymlinkPath(managedRepoReadyFile(root, fp), false); err != nil || !ok {
		return "", false
	}
	bareDir := managedRepoBareDir(root, fp)
	if ok, err := ensureNoSymlinkPath(bareDir, true); err != nil || !ok {
		return "", false
	}
	anchorDir := managedRepoAnchorDir(root, fp)
	if ok, err := ensureNoSymlinkPath(anchorDir, true); err != nil || !ok {
		return "", false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	_, commonDir, _, headSHA, gotFP, err := worktree.RepoIdentity(ctx, anchorDir)
	if err != nil || gotFP != fp || headSHA == "" || !sameCanonicalPath(commonDir, bareDir) {
		return "", false
	}
	return anchorDir, true
}

// lookupManagedBootstrapRepo performs a read-only O(1) lookup of a verified,
// published managed bootstrap anchor for wantFP. It continues to serve already
// published stores even when new cold seeds are disabled (safe rollback).
func (h *InboundDaemonHandler) lookupManagedBootstrapRepo(ctx context.Context, wantFP string) string {
	if h == nil {
		return ""
	}
	fp := strings.TrimSpace(wantFP)
	if ValidateRepoFingerprint(fp) != nil {
		return ""
	}
	root := h.managedRepoCacheDir()
	anchorDir, ok := validateManagedBootstrapStore(ctx, root, fp)
	if !ok {
		return ""
	}
	return anchorDir
}

// managedBootstrapReadyHints returns canonical fingerprints and anchor paths for
// ready managed caches via a single ReadDir (no git subprocesses) so heartbeats
// advertise warm bootstrapped repos immediately after a daemon restart.
func (h *InboundDaemonHandler) managedBootstrapReadyHints() (fps, dirs []string) {
	if h == nil {
		return nil, nil
	}
	root := h.managedRepoCacheDir()
	if ok, err := ensureNoSymlinkPath(root, true); err != nil || !ok {
		return nil, nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, nil
	}
	for _, ent := range entries {
		name := ent.Name()
		if !strings.HasSuffix(name, ".ready") || !ent.Type().IsRegular() {
			continue
		}
		fp := strings.TrimSuffix(name, ".ready")
		if ValidateRepoFingerprint(fp) != nil {
			continue
		}
		bareDir := managedRepoBareDir(root, fp)
		anchorDir := managedRepoAnchorDir(root, fp)
		if ok, err := ensureNoSymlinkPath(bareDir, true); err != nil || !ok {
			continue
		}
		if ok, err := ensureNoSymlinkPath(anchorDir, true); err != nil || !ok {
			continue
		}
		fps = append(fps, fp)
		dirs = append(dirs, anchorDir)
	}
	return fps, dirs
}

func touchManagedRepoLastUsed(root, fp string) {
	p := managedRepoLastUsedFile(root, fp)
	if _, err := ensureNoSymlinkPath(p, false); err != nil {
		return
	}
	now := time.Now()
	if err := os.Chtimes(p, now, now); err == nil {
		return
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY, 0o600)
	if err == nil {
		_ = f.Close()
		_ = os.Chtimes(p, now, now)
	}
}

// advanceManagedBootstrapTip monotonically advances the daemon-only --no-checkout
// anchor HEAD and bare HEAD when a newer descendant commit is imported, keeping
// subsequent repo_sync_probe tips accurate without modifying any checked-out tree.
func (h *InboundDaemonHandler) advanceManagedBootstrapTip(ctx context.Context, baseRepoDir, _, commitSHA string) {
	root, fp, ok := h.managedBootstrapFPForDir(baseRepoDir)
	if !ok || ValidateGitSHA(commitSHA) != nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	touchManagedRepoLastUsed(root, fp)
	unlock, err := lockGitCommonDir(ctx, baseRepoDir)
	if err != nil {
		return
	}
	defer unlock()
	if got, err := resolveCommitSHA(ctx, baseRepoDir, commitSHA); err != nil || got != commitSHA {
		return
	}
	oldHead, err := resolveCommitSHA(ctx, baseRepoDir, "HEAD")
	if err == nil && oldHead == commitSHA {
		return
	}
	if err == nil && oldHead != "" {
		if _, ancErr := runHardenedGit(ctx, baseRepoDir, "merge-base", "--is-ancestor", oldHead, commitSHA); ancErr != nil {
			return
		}
	}
	if _, err := runHardenedGit(ctx, baseRepoDir, "update-ref", "--no-deref", "HEAD", commitSHA); err != nil {
		return
	}
	bareDir := managedRepoBareDir(root, fp)
	if exists, sErr := ensureNoSymlinkPath(bareDir, true); sErr == nil && exists {
		_, _ = runHardenedGit(ctx, bareDir, "update-ref", "--no-deref", "HEAD", commitSHA)
	}
}

// resolveOrBootstrapInboundRepo resolves an exact-fingerprint local checkout or
// verified managed cache first; if absent and cold bootstrap is enabled and
// authorized for meta, it lazily bootstraps the bare store and daemon-only anchor
// from the incoming bundle (or waits for an in-flight leader bootstrap when
// bundleBytes is empty). When cold bootstrap is disabled, legacy allowFallback
// behavior is preserved unchanged.
func (h *InboundDaemonHandler) resolveOrBootstrapInboundRepo(
	ctx context.Context,
	meta InboundMessageContext,
	op remoteOpMessage,
	gen int,
	spec CodeSyncSpec,
	bundleBytes []byte,
	skipCommitImportWait bool,
	allowFallback bool,
) (repoDir, repoFP string, alreadyImported bool, err error) {
	if h == nil {
		return "", "", false, nil
	}
	wantFP := strings.TrimSpace(spec.RepoFingerprint)
	bootstrapOn := h.coldBootstrapEnabled()

	// Exact match first whenever a fingerprint is pinned: when cold bootstrap is
	// enabled, a fallback checkout with a different fingerprint is never a match.
	if wantFP != "" {
		if dir, fp := h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, &spec, op.WorkspaceURIs, false); dir != "" && fp == wantFP {
			if root, mfp, isManaged := h.managedBootstrapFPForDir(dir); isManaged {
				touchManagedRepoLastUsed(root, mfp)
				h.bootstrapStats.CacheHits.Add(1)
			}
			return dir, fp, false, nil
		}
	}
	if !bootstrapOn || wantFP == "" {
		dir, fp := h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, &spec, op.WorkspaceURIs, allowFallback)
		return dir, fp, false, nil
	}

	commitSHA := strings.TrimSpace(spec.CommitSHA)
	// Wait for an in-flight eager import unless we are the eager-import goroutine itself.
	if !skipCommitImportWait && ValidateGitSHA(commitSHA) == nil {
		if waited, _ := h.waitActiveCommitImport(ctx, wantFP, commitSHA); waited {
			if dir, fp := h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, &spec, op.WorkspaceURIs, false); dir != "" && fp == wantFP {
				if root, mfp, isManaged := h.managedBootstrapFPForDir(dir); isManaged {
					touchManagedRepoLastUsed(root, mfp)
				}
				return dir, fp, false, nil
			}
		}
	}

	mode := strings.TrimSpace(spec.Mode)
	hasPacketMesh := mode == CodeSyncModePacketMesh && h.fed != nil && h.fed.PacketMeshFetcher() != nil && (spec.PacketStreamID != "" || len(bundleBytes) > 0)
	hasPayload := len(bundleBytes) > 0 || hasPacketMesh

	// Concurrent follower arriving with TransferID=="" (no bundle payload): wait
	// briefly for the leader's in-flight transfer/bootstrap to publish the store.
	if !hasPayload && spec.TransferID == "" && mode == CodeSyncModeGitBundle && ValidateGitSHA(commitSHA) == nil {
		deadline := time.Now().Add(10 * time.Second)
		graceUntil := time.Now().Add(250 * time.Millisecond)
		for time.Now().Before(deadline) {
			if !skipCommitImportWait {
				if waited, _ := h.waitActiveCommitImport(ctx, wantFP, commitSHA); waited {
					if dir, fp := h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, &spec, op.WorkspaceURIs, false); dir != "" && fp == wantFP {
						return dir, fp, false, nil
					}
				}
			}
			if dir, fp := h.resolveInboundRepoForSpec(ctx, op.SwarmID, op.TaskName, &spec, op.WorkspaceURIs, false); dir != "" && fp == wantFP {
				return dir, fp, false, nil
			}
			pending := h.hasActiveBootstrap(wantFP) || (h.fed != nil && h.fed.hasPendingInboundCommitSync(wantFP, commitSHA))
			if !pending && time.Now().After(graceUntil) {
				break
			}
			waitCh := h.commitImportWaitCh()
			timer := time.NewTimer(25 * time.Millisecond)
			select {
			case <-waitCh:
				timer.Stop()
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return "", "", false, ctx.Err()
			}
		}
		return "", "", false, nil
	}

	if mode == "" || mode == CodeSyncModeNone {
		return "", "", false, nil
	}
	return h.bootstrapManagedRepo(ctx, meta, op, gen, spec, bundleBytes)
}

func (h *InboundDaemonHandler) bootstrapManagedRepo(
	ctx context.Context,
	meta InboundMessageContext,
	op remoteOpMessage,
	gen int,
	spec CodeSyncSpec,
	bundleBytes []byte,
) (anchorDir, repoFP string, alreadyImported bool, retErr error) {
	wantFP := strings.TrimSpace(spec.RepoFingerprint)
	commitSHA := strings.TrimSpace(spec.CommitSHA)
	if err := ValidateRepoFingerprint(wantFP); err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, fmt.Errorf("cold bootstrap rejected: %w", err)
	}
	if err := ValidateGitSHA(commitSHA); err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, fmt.Errorf("cold bootstrap rejected: %w", err)
	}
	if !h.coldBootstrapEnabled() {
		return "", "", false, nil
	}
	if err := h.requireAllowedParent(meta); err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, fmt.Errorf("cold bootstrap rejected: %w", err)
	}
	if err := h.checkColdBootstrapAllowed(meta.PeerNumber, wantFP); err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, fmt.Errorf("cold bootstrap rejected: %w", err)
	}
	mode := strings.TrimSpace(spec.Mode)
	var packetMesh PacketMeshFetcher
	if h.fed != nil {
		packetMesh = h.fed.PacketMeshFetcher()
	}
	switch mode {
	case CodeSyncModeGitBundle:
		if len(bundleBytes) == 0 {
			h.bootstrapStats.Failures.Add(1)
			return "", "", false, fmt.Errorf("cold bootstrap for %s requires a self-contained git_bundle seed", wantFP[:12])
		}
	case CodeSyncModePacketMesh:
		if len(bundleBytes) == 0 && (packetMesh == nil || spec.PacketStreamID == "") {
			h.bootstrapStats.Failures.Add(1)
			return "", "", false, fmt.Errorf("cold bootstrap for %s requires packet_mesh bundle data", wantFP[:12])
		}
	case CodeSyncModeGitRef:
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, fmt.Errorf("cold bootstrap for %s does not support git_ref without a preconfigured local remote", wantFP[:12])
	default:
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, fmt.Errorf("%w: unsupported cold bootstrap mode %q", ErrInvalidGitSpec, mode)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	root := h.managedRepoCacheDir()
	if err := ensureManagedRepoCacheRoot(root); err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, err
	}

	unlock, err := h.lockBootstrapFingerprint(ctx, root, wantFP)
	if err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, err
	}
	unlocked := false
	releaseLock := func() {
		if !unlocked {
			unlocked = true
			unlock()
		}
	}
	defer releaseLock()

	// Recheck after acquiring the cross-process lock: another worker/process may have published it.
	if existing, ok := validateManagedBootstrapStore(ctx, root, wantFP); ok {
		h.bootstrapStats.CacheHits.Add(1)
		touchManagedRepoLastUsed(root, wantFP)
		h.rememberRepoDir(wantFP, existing)
		hasCommit := false
		if got, cErr := resolveCommitSHA(ctx, existing, commitSHA); cErr == nil && got == commitSHA {
			hasCommit = true
		}
		releaseLock()
		return existing, wantFP, hasCommit, nil
	}

	// Refuse symlink/unexpected entries at any destination path before staging.
	bareDir := managedRepoBareDir(root, wantFP)
	anchorDir = managedRepoAnchorDir(root, wantFP)
	readyPath := managedRepoReadyFile(root, wantFP)
	if _, err := ensureNoSymlinkPath(bareDir, true); err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, err
	}
	if _, err := ensureNoSymlinkPath(anchorDir, true); err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, err
	}
	if _, err := ensureNoSymlinkPath(readyPath, false); err != nil {
		h.bootstrapStats.Failures.Add(1)
		return "", "", false, err
	}

	h.bootstrapStats.Attempts.Add(1)
	h.bootstrapStats.SeedBytes.Add(int64(len(bundleBytes)))
	defer func() {
		if retErr != nil {
			h.bootstrapStats.Failures.Add(1)
			log.Printf("[comlinkbridge/bootstrap] failed fp=%.12s commit=%.12s peer=%.16s err=%v", wantFP, commitSHA, meta.PeerNumber, retErr)
		}
	}()

	tmpBare := filepath.Join(root, fmt.Sprintf("%s.git.tmp-%s", wantFP, generateRandomHex(8)))
	if strings.HasPrefix(tmpBare, "-") {
		return "", "", false, fmt.Errorf("invalid staging directory %q", tmpBare)
	}
	renamed := false
	published := false
	defer func() {
		if !renamed {
			_ = os.RemoveAll(tmpBare)
		} else if !published {
			_ = os.Remove(readyPath)
			_ = os.RemoveAll(anchorDir)
			_ = os.RemoveAll(bareDir)
		}
	}()

	if _, err := runHardenedGit(ctx, "", "init", "--bare", "--initial-branch=main", tmpBare); err != nil {
		return "", "", false, fmt.Errorf("cold bootstrap init bare: %w", err)
	}
	_ = os.Chmod(tmpBare, 0o700)

	if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:        tmpBare,
		SwarmID:        op.SwarmID,
		TaskName:       op.TaskName,
		Generation:     gen,
		Spec:           spec,
		BundleBytes:    bundleBytes,
		TargetBranch:   "",
		MaxBundleBytes: h.maxTransferBytes,
		PacketMesh:     packetMesh,
	}); err != nil {
		return "", "", false, fmt.Errorf("cold bootstrap unpack seed: %w", err)
	}

	gotCommit, err := resolveCommitSHA(ctx, tmpBare, commitSHA)
	if err != nil || gotCommit != commitSHA {
		return "", "", false, fmt.Errorf("cold bootstrap verify commit %s: %v", commitSHA, err)
	}
	if _, err := runHardenedGit(ctx, tmpBare, "rev-list", "--count", commitSHA, "--"); err != nil {
		return "", "", false, fmt.Errorf("cold bootstrap verify history: %w", err)
	}
	gotFP, err := computeBareRepoFingerprint(ctx, tmpBare, commitSHA)
	if err != nil {
		return "", "", false, fmt.Errorf("cold bootstrap compute fingerprint: %w", err)
	}
	if gotFP != wantFP {
		return "", "", false, fmt.Errorf("%w: cold bootstrap fingerprint mismatch: got=%s want=%s (target commit may not include all identity root commits)", ErrInvalidGitSpec, gotFP, wantFP)
	}

	if _, err := runHardenedGit(ctx, tmpBare, "update-ref", "--no-deref", "HEAD", commitSHA); err != nil {
		return "", "", false, fmt.Errorf("cold bootstrap pin bare HEAD: %w", err)
	}
	if isoRef, rErr := buildIsolatedBundleFetchRef(op.SwarmID, op.TaskName, gen); rErr == nil && isoRef != "" {
		_, _ = runHardenedGit(ctx, tmpBare, "update-ref", "-d", "--", isoRef)
	}

	// Recover any incomplete store from an interrupted prior run (already verified non-symlink).
	_ = os.Remove(readyPath)
	_ = os.RemoveAll(anchorDir)
	_ = os.RemoveAll(bareDir)

	if err := os.Rename(tmpBare, bareDir); err != nil {
		return "", "", false, fmt.Errorf("cold bootstrap publish bare store: %w", err)
	}
	renamed = true

	// Create daemon-only detached --no-checkout linked worktree anchor so existing
	// checkout-based identity (worktree.RepoIdentity), TTL revalidation, and probes
	// operate unchanged without mounting the anchor as a task workspace.
	if _, err := runHardenedGit(ctx, bareDir, "-c", "worktree.useRelativePaths=false", "worktree", "add", "--detach", "--no-checkout", "--", anchorDir, commitSHA); err != nil {
		return "", "", false, fmt.Errorf("cold bootstrap create anchor worktree: %w", err)
	}
	_ = os.Chmod(anchorDir, 0o700)

	_, commonDir, _, anchorHead, anchorFP, err := worktree.RepoIdentity(ctx, anchorDir)
	if err != nil {
		return "", "", false, fmt.Errorf("cold bootstrap validate anchor identity: %w", err)
	}
	if anchorFP != wantFP || anchorHead != commitSHA || !sameCanonicalPath(commonDir, bareDir) {
		return "", "", false, fmt.Errorf("%w: cold bootstrap anchor mismatch (fp=%s head=%s)", ErrInvalidGitSpec, anchorFP, anchorHead)
	}

	touchManagedRepoLastUsed(root, wantFP)
	readyTmp := filepath.Join(root, fmt.Sprintf(".%s.ready.tmp-%s", wantFP, generateRandomHex(6)))
	readyBody := fmt.Sprintf("%s\n%s\n", wantFP, commitSHA)
	if err := os.WriteFile(readyTmp, []byte(readyBody), 0o600); err != nil {
		_ = os.Remove(readyTmp)
		return "", "", false, fmt.Errorf("cold bootstrap write ready marker: %w", err)
	}
	if err := os.Rename(readyTmp, readyPath); err != nil {
		_ = os.Remove(readyTmp)
		return "", "", false, fmt.Errorf("cold bootstrap publish ready marker: %w", err)
	}
	published = true
	h.bootstrapStats.Succeeded.Add(1)
	h.rememberRepoDir(wantFP, anchorDir)
	log.Printf("[comlinkbridge/bootstrap] published managed repo fp=%.12s commit=%.12s peer=%.16s seed_bytes=%d", wantFP, commitSHA, meta.PeerNumber, len(bundleBytes))

	releaseLock()
	h.broadcastCommitImportDone()
	h.evictManagedBootstrapRepos(ctx, root, wantFP)
	return anchorDir, wantFP, true, nil
}

func (h *InboundDaemonHandler) hasActiveCommitImportForRepo(fp string) bool {
	h.commitImportMu.Lock()
	defer h.commitImportMu.Unlock()
	for k := range h.commitImports {
		if k.repoFP == fp {
			return true
		}
	}
	return false
}

func (h *InboundDaemonHandler) hasActiveWorktreeForRepo(anchorDir, bareDir string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, rec := range h.activeWorktrees {
		if rec.repoDir == "" {
			continue
		}
		if sameCanonicalPath(rec.repoDir, anchorDir) || sameCanonicalPath(rec.repoDir, bareDir) {
			return true
		}
	}
	return false
}

func hasOtherLiveLinkedWorktree(ctx context.Context, bareDir, anchorDir string) bool {
	out, err := runHardenedGit(ctx, bareDir, "worktree", "list", "--porcelain")
	if err != nil {
		// Fail safe: if we cannot inspect worktrees, assume busy and skip eviction.
		return true
	}
	for _, line := range strings.Split(out, "\n") {
		if !strings.HasPrefix(line, "worktree ") {
			continue
		}
		wt := strings.TrimSpace(strings.TrimPrefix(line, "worktree "))
		if wt == "" || sameCanonicalPath(wt, bareDir) || sameCanonicalPath(wt, anchorDir) {
			continue
		}
		if _, err := os.Stat(wt); err == nil {
			return true
		}
	}
	return false
}

func dirDiskUsageBytes(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&os.ModeSymlink != 0 || d.IsDir() {
			return nil
		}
		if info, iErr := d.Info(); iErr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func (h *InboundDaemonHandler) evictManagedBootstrapRepos(ctx context.Context, root, protectFP string) {
	maxBytes := h.managedRepoCacheMaxBytes()
	if maxBytes <= 0 {
		return
	}
	if ok, err := ensureNoSymlinkPath(root, true); err != nil || !ok {
		return
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	fpSet := make(map[string]struct{})
	for _, ent := range entries {
		name := ent.Name()
		for _, suffix := range []string{".git", ".ready"} {
			if strings.HasSuffix(name, suffix) {
				cand := strings.TrimSuffix(name, suffix)
				if ValidateRepoFingerprint(cand) == nil {
					fpSet[cand] = struct{}{}
				}
			}
		}
	}
	type candidate struct {
		fp       string
		size     int64
		lastUsed time.Time
	}
	var cands []candidate
	var total int64
	for fp := range fpSet {
		bareDir := managedRepoBareDir(root, fp)
		anchorDir := managedRepoAnchorDir(root, fp)
		sz := dirDiskUsageBytes(bareDir) + dirDiskUsageBytes(anchorDir)
		total += sz
		var lu time.Time
		for _, p := range []string{managedRepoLastUsedFile(root, fp), managedRepoReadyFile(root, fp), bareDir} {
			if info, sErr := os.Lstat(p); sErr == nil && info.Mode()&os.ModeSymlink == 0 {
				lu = info.ModTime()
				break
			}
		}
		cands = append(cands, candidate{fp: fp, size: sz, lastUsed: lu})
	}
	if total <= maxBytes {
		return
	}
	sort.Slice(cands, func(i, j int) bool {
		if !cands[i].lastUsed.Equal(cands[j].lastUsed) {
			return cands[i].lastUsed.Before(cands[j].lastUsed)
		}
		return cands[i].fp < cands[j].fp
	})
	if ctx == nil {
		ctx = context.Background()
	}
	for _, cand := range cands {
		if total <= maxBytes {
			break
		}
		if cand.fp == protectFP {
			continue
		}
		bareDir := managedRepoBareDir(root, cand.fp)
		anchorDir := managedRepoAnchorDir(root, cand.fp)
		readyPath := managedRepoReadyFile(root, cand.fp)
		if h.hasActiveBootstrap(cand.fp) || h.hasActiveCommitImportForRepo(cand.fp) || h.hasActiveWorktreeForRepo(anchorDir, bareDir) {
			continue
		}
		unlock, ok := h.tryLockBootstrapForEvict(root, cand.fp)
		if !ok {
			continue
		}
		evicted := false
		if !h.hasActiveCommitImportForRepo(cand.fp) && !h.hasActiveWorktreeForRepo(anchorDir, bareDir) {
			h.mu.Lock()
			roCache := h.roWorktreeCache
			h.mu.Unlock()
			if roCache.evictIdleRepo(cand.fp) {
				_, bErr := ensureNoSymlinkPath(bareDir, true)
				_, aErr := ensureNoSymlinkPath(anchorDir, true)
				_, rErr := ensureNoSymlinkPath(readyPath, false)
				if bErr == nil && aErr == nil && rErr == nil && !hasOtherLiveLinkedWorktree(ctx, bareDir, anchorDir) {
					_ = os.Remove(readyPath)
					h.mu.Lock()
					if cached, exists := h.repoDirCache[cand.fp]; exists && sameCanonicalPath(cached, anchorDir) {
						delete(h.repoDirCache, cand.fp)
						delete(h.repoDirVerifiedAt, cand.fp)
					}
					h.mu.Unlock()
					_ = os.RemoveAll(anchorDir)
					_ = os.RemoveAll(bareDir)
					_ = os.Remove(managedRepoLastUsedFile(root, cand.fp))
					evicted = true
				}
			}
		}
		unlock()
		if evicted {
			total -= cand.size
			h.bootstrapStats.Evictions.Add(1)
			log.Printf("[comlinkbridge/bootstrap] evicted idle managed repo fp=%.12s freed_bytes=%d", cand.fp, cand.size)
		}
	}
}
