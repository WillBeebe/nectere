package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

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
func (h *InboundDaemonHandler) kickoffPreloadedBundleImports(meta InboundMessageContext, op remoteOpMessage, bundles []remoteRepoBundle) {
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
		opMeta := remoteOpMessage{SwarmID: swarmID, TaskName: taskName, WorkspaceURIs: wsURIs}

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
			baseDir, baseFP, alreadyImported, rErr := h.resolveOrBootstrapInboundRepo(parentCtx, meta, opMeta, gen, specCopy, bundleCopy, true, true)
			if rErr != nil {
				err = rErr
			} else if baseDir == "" {
				err = errors.New("no matching local git repository for eager code_sync import")
			} else if key.repoFP != "" && baseFP != "" && key.repoFP != baseFP {
				err = fmt.Errorf("repo fingerprint mismatch: local=%s incoming=%s", baseFP, key.repoFP)
			} else if !alreadyImported {
				var packetMesh PacketMeshFetcher
				if h.fed != nil {
					packetMesh = h.fed.PacketMeshFetcher()
				}
				err = ApplyCodeSync(parentCtx, ApplyCodeSyncRequest{
					RepoDir:        baseDir,
					SwarmID:        swarmID,
					TaskName:       taskName,
					Generation:     gen,
					Spec:           specCopy,
					BundleBytes:    bundleCopy,
					MaxBundleBytes: h.maxTransferBytes,
					LocalGitRemote: h.gitRemote,
					PacketMesh:     packetMesh,
				})
				if err == nil {
					if isoRef, rErr := buildIsolatedBundleFetchRef(swarmID, taskName, gen); rErr == nil && isoRef != "" {
						if uLock, lErr := lockGitCommonDir(parentCtx, baseDir); lErr == nil {
							_, _ = runHardenedGit(parentCtx, baseDir, "update-ref", "-d", "--", isoRef)
							uLock()
						}
					}
					h.advanceManagedBootstrapTip(parentCtx, baseDir, baseFP, specCopy.CommitSHA)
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
	h.advanceManagedBootstrapTip(ctx, baseRepoDir, keyFP, commitSHA)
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
	key                 inboundExecKey
	ctx                 context.Context
	cancel              context.CancelFunc
	cascadeID           string
	canceled            bool
	cascadeCanceled     bool
	midTaskSwitching    atomic.Bool
	taperBusy           atomic.Bool
	taperState          atomic.Uint32
	switchEpoch         atomic.Uint64
	switchMu            sync.Mutex
	switchDone          chan struct{}
	switchErr           error
	guideWork           modelguide.Work
	eligibilityFacts    *modelguide.EligibilityFacts
	eligibilityScope    modelguide.ProtectedScope
	parentRevision      string
	specRevision        int
	eligibilityDenyCode string
	eligibilityDenyMsg  string
	eligibilityDenied   bool
	currentModelEnum    string
	currentModelLabel   string
}

func (r *inboundRunHandle) setEligibilityState(work modelguide.Work, res remoteEligibilityResult, specRevision int) {
	if r == nil {
		return
	}
	r.switchMu.Lock()
	r.guideWork = work
	if res.facts.Schema != "" {
		r.eligibilityFacts = cloneEligibilityFacts(&res.facts)
	}
	r.eligibilityScope = mergeMonotonicScope(r.eligibilityScope, res.decision.EffectiveScope)
	if r.parentRevision == "" && strings.TrimSpace(res.facts.ParentLinkage.Revision) != "" {
		r.parentRevision = strings.TrimSpace(res.facts.ParentLinkage.Revision)
	}
	if r.specRevision == 0 && specRevision > 0 {
		r.specRevision = specRevision
	}
	if !res.allowed() && !r.eligibilityDenied {
		r.eligibilityDenied = true
		r.eligibilityDenyCode = res.decision.Code
		r.eligibilityDenyMsg = res.failureReason()
	}
	r.switchMu.Unlock()
}

func (r *inboundRunHandle) recordEligibilityDenial(code, reason string) {
	if r == nil {
		return
	}
	r.switchMu.Lock()
	if !r.eligibilityDenied {
		r.eligibilityDenied = true
		r.eligibilityDenyCode = code
		r.eligibilityDenyMsg = reason
	}
	r.switchMu.Unlock()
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

func (h *InboundDaemonHandler) isInboundExecDuplicate(key inboundExecKey) bool {
	if h == nil {
		return false
	}
	now := h.clock().UTC()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inFlightExecs[key] {
		return true
	}
	if doneAt, ok := h.completedExecs[key]; ok {
		return now.Sub(doneAt) <= defaultInboundDedupTTL
	}
	return false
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
