package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

type syncedCommitKey struct {
	peerNum   string
	repoFP    string
	commitSHA string
}

type syncedCommitEntry struct {
	mode     string
	baseSHA  string
	refName  string
	syncedAt time.Time
}

type syncedCommitFlight struct {
	done    chan struct{}
	mode    string
	baseSHA string
	refName string
	err     error
}

type bundleCreateKey struct {
	repoFP    string
	tipsKey   string
	commitSHA string
	allowRef  bool
	fullSeed  bool
}

type bundleCacheEntry struct {
	prepared  PreparedCodeSync
	createdAt time.Time
}

type bundleCreateFlight struct {
	done     chan struct{}
	prepared *PreparedCodeSync
	err      error
}

func (f *PeerSessions) peerSupportsROCommitSync(peerNum string) bool {
	if f == nil || peerNum == "" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.circuits[peerNum]; c != nil {
		return capabilitySliceContains(c.peerCapabilities, ComlinkCapROCommitSync)
	}
	return false
}

func (f *PeerSessions) invalidateSyncedCommitsForPeer(peerNum string) {
	if f == nil || peerNum == "" {
		return
	}
	f.syncCommitMu.Lock()
	for k := range f.syncedCommits {
		if k.peerNum == peerNum {
			delete(f.syncedCommits, k)
		}
	}
	f.syncCommitMu.Unlock()
}

func (f *PeerSessions) invalidateGitRefSyncedCommitsForPeer(peerNum string) {
	if f == nil || peerNum == "" {
		return
	}
	f.syncCommitMu.Lock()
	for k, ent := range f.syncedCommits {
		if k.peerNum == peerNum && ent.mode == CodeSyncModeGitRef {
			delete(f.syncedCommits, k)
		}
	}
	f.syncCommitMu.Unlock()
}

func (f *PeerSessions) invalidateSyncedCommitsForPeerRepo(peerNum, repoFP string) {
	if f == nil || peerNum == "" || repoFP == "" {
		return
	}
	f.syncCommitMu.Lock()
	for k := range f.syncedCommits {
		if k.peerNum == peerNum && k.repoFP == repoFP {
			delete(f.syncedCommits, k)
		}
	}
	f.syncCommitMu.Unlock()
}

func (f *PeerSessions) hasPendingInboundCommitSync(repoFP, commitSHA string) bool {
	if f == nil {
		return false
	}
	if f.reassembler != nil && f.reassembler.ActiveCount() > 0 {
		return true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.pendingXferOps) > 0 {
		return true
	}
	for _, ent := range f.completedXfers {
		if ent != nil && ent.kind == ChunkKindGitBundle {
			return true
		}
	}
	return false
}

// prepareCommittedBundleSingleFlight coalesces local PrepareCodeSync (git bundle create)
// across concurrent dispatches targeting the same immutable (repoFP, peerTips, commitSHA).
func (f *PeerSessions) prepareCommittedBundleSingleFlight(
	ctx context.Context,
	repoDir, repoFP, swarmID, taskName string,
	gen int,
	commitSHA string,
	peerTips []string,
	peerSupportsGitRef bool,
	allowFullSeed bool,
) (*PreparedCodeSync, error) {
	sortedTips := append([]string(nil), peerTips...)
	sort.Strings(sortedTips)
	bkey := bundleCreateKey{
		repoFP:    repoFP,
		tipsKey:   strings.Join(sortedTips, ","),
		commitSHA: commitSHA,
		allowRef:  peerSupportsGitRef && !allowFullSeed,
		fullSeed:  allowFullSeed,
	}

	for attempt := range 2 {
		f.bundleCreateMu.Lock()
		if ent, ok := f.bundleCache[bkey]; ok && time.Since(ent.createdAt) < defaultBundleCacheTTL {
			cp := ent.prepared
			f.bundleCreateMu.Unlock()
			return &cp, nil
		}
		if fl := f.bundleFlight[bkey]; fl != nil {
			f.bundleCreateMu.Unlock()
			select {
			case <-fl.done:
				if fl.err == nil && fl.prepared != nil {
					cp := *fl.prepared
					return &cp, nil
				}
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if attempt == 0 {
					continue
				}
				return nil, fl.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if f.bundleFlight == nil {
			f.bundleFlight = make(map[bundleCreateKey]*bundleCreateFlight)
		}
		fl := &bundleCreateFlight{done: make(chan struct{})}
		f.bundleFlight[bkey] = fl
		f.bundleCreateMu.Unlock()

		prepared, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
			Mode:                     CodeSyncModeGitBundle,
			RepoDir:                  repoDir,
			SwarmID:                  swarmID,
			TaskName:                 taskName,
			Generation:               gen,
			Direction:                CodeSyncDirectionIn,
			BaseSHA:                  resolveTrueBaseSHA(ctx, repoDir, commitSHA),
			PeerTips:                 peerTips,
			TargetRev:                commitSHA,
			AutoCheckpoint:           false,
			MaxBundleBytes:           f.maxTransferBytes,
			PeerSupportsGitRefRemote: peerSupportsGitRef && !allowFullSeed,
			DisableGitRefFallback:    allowFullSeed,
			AllowFullSeed:            allowFullSeed,
		})

		f.bundleCreateMu.Lock()
		fl.prepared = prepared
		fl.err = err
		if f.bundleFlight[bkey] == fl {
			delete(f.bundleFlight, bkey)
		}
		if err == nil && prepared != nil && len(prepared.BundleBytes) <= 16<<20 {
			if f.bundleCache == nil {
				f.bundleCache = make(map[bundleCreateKey]bundleCacheEntry)
			}
			if len(f.bundleCache) >= maxBundleCacheEntries {
				var oldestKey bundleCreateKey
				var oldestAt time.Time
				for k, v := range f.bundleCache {
					if oldestAt.IsZero() || v.createdAt.Before(oldestAt) {
						oldestKey, oldestAt = k, v.createdAt
					}
				}
				if !oldestAt.IsZero() {
					delete(f.bundleCache, oldestKey)
				}
			}
			f.bundleCache[bkey] = bundleCacheEntry{
				prepared:  *prepared,
				createdAt: time.Now(),
			}
		}
		close(fl.done)
		f.bundleCreateMu.Unlock()

		if err != nil {
			return nil, err
		}
		if prepared == nil {
			return nil, nil
		}
		cp := *prepared
		return &cp, nil
	}
	return nil, ctx.Err()
}

func (f *PeerSessions) augmentPeerTipsForCommit(ctx context.Context, peerNum, repoDir, repoFP, commitSHA string, peerTips []string) []string {
	if f == nil || peerNum == "" || repoFP == "" || commitSHA == "" {
		return peerTips
	}
	now := time.Now()
	ttl := f.syncedCommitTTL
	if ttl == 0 {
		ttl = defaultSyncedCommitTTL
	}
	// Check up to 8 recent ancestors of commitSHA (including commitSHA itself) against commits
	// already confirmed synced to this peer on the live circuit. Remote RepoTips only walks HEAD,
	// so synced refs under refs/nectere/* would otherwise be missed and re-shipped on every review.
	out, err := runHardenedGit(ctx, repoDir, "rev-list", "--max-count=8", commitSHA, "--")
	if err != nil {
		return peerTips
	}
	var extra []string
	f.syncCommitMu.Lock()
	for _, line := range strings.Split(out, "\n") {
		sha := strings.TrimSpace(line)
		if sha == "" || slices.Contains(peerTips, sha) || slices.Contains(extra, sha) {
			continue
		}
		k := syncedCommitKey{peerNum: peerNum, repoFP: repoFP, commitSHA: sha}
		if ent, ok := f.syncedCommits[k]; ok && (ttl < 0 || now.Sub(ent.syncedAt) < ttl) && ent.mode != "" && ent.mode != CodeSyncModeNone {
			if ent.mode == CodeSyncModeGitRef && !isPeerGitRefHealthyAt(peerNum, now) {
				continue
			}
			ent.syncedAt = now
			f.syncedCommits[k] = ent
			extra = append(extra, sha)
		}
	}
	f.syncCommitMu.Unlock()
	if len(extra) == 0 {
		return peerTips
	}
	capTips := MaxRepoSyncTipsFromEnv()
	merged := make([]string, 0, min(len(extra)+len(peerTips), capTips))
	merged = append(merged, extra...)
	for _, t := range peerTips {
		if len(merged) >= capTips {
			break
		}
		if !slices.Contains(merged, t) {
			merged = append(merged, t)
		}
	}
	return merged
}

// syncCommittedRepoToPeerSingleFlight performs O(1) single-flight commit sync for an immutable
// committed SHA (read-only tasks and reviews) keyed by (peerNum, repoFP, commitSHA).
// When the peer already has commitSHA (confirmed via ProbeRepoHeadsWithURIs) or advertises
// ComlinkCapROCommitSync (upgraded inbound commit-import waiter), at most 1 git bundle is sent
// and concurrent waiters #2..#64 receive CodeSyncSpec with empty TransferID="".
// Unupgraded peers without ComlinkCapROCommitSync never receive premature TransferID="" before
// confirming commitSHA via probe, while still coalescing local git bundle creation to 1x.
func (f *PeerSessions) syncCommittedRepoToPeerSingleFlight(
	ctx context.Context,
	peerNum, swarmID, normMem, taskName string,
	gen int,
	repoDir, repoFP, commitSHA string,
	wsURIs []string,
	peerSupportsGitRef, peerSupportsROSync bool,
) (CodeSyncSpec, string, func(error), error) {
	noop := func(error) {}
	commitSHA = strings.TrimSpace(commitSHA)
	if err := ValidateGitSHA(commitSHA); err != nil {
		return CodeSyncSpec{}, "", noop, err
	}
	key := syncedCommitKey{peerNum: peerNum, repoFP: repoFP, commitSHA: commitSHA}

	for attempt := range 2 {
		f.syncCommitMu.Lock()
		ttl := f.syncedCommitTTL
		if ttl == 0 {
			ttl = defaultSyncedCommitTTL
		}
		if ent, ok := f.syncedCommits[key]; ok && (ttl < 0 || time.Since(ent.syncedAt) < ttl) && (peerSupportsGitRef || ent.mode != CodeSyncModeGitRef) {
			ent.syncedAt = time.Now()
			f.syncedCommits[key] = ent
			f.syncCommitMu.Unlock()
			return CodeSyncSpec{
				Mode:            ent.mode,
				RepoFingerprint: repoFP,
				BaseSHA:         ent.baseSHA,
				CommitSHA:       commitSHA,
				RefName:         ent.refName,
				TransferID:      "",
			}, "", noop, nil
		}
		var fl *syncedCommitFlight
		if peerSupportsROSync {
			if existing := f.syncCommitFlight[key]; existing != nil {
				f.syncCommitMu.Unlock()
				select {
				case <-existing.done:
					if existing.err == nil && (peerSupportsGitRef || existing.mode != CodeSyncModeGitRef) {
						return CodeSyncSpec{
							Mode:            existing.mode,
							RepoFingerprint: repoFP,
							BaseSHA:         existing.baseSHA,
							CommitSHA:       commitSHA,
							RefName:         existing.refName,
							TransferID:      "",
						}, "", noop, nil
					}
					if ctx.Err() != nil {
						return CodeSyncSpec{}, "", noop, ctx.Err()
					}
					if attempt == 0 {
						continue
					}
					return CodeSyncSpec{}, "", noop, existing.err
				case <-ctx.Done():
					return CodeSyncSpec{}, "", noop, ctx.Err()
				}
			}
			if f.syncCommitFlight == nil {
				f.syncCommitFlight = make(map[syncedCommitKey]*syncedCommitFlight)
			}
			fl = &syncedCommitFlight{done: make(chan struct{})}
			f.syncCommitFlight[key] = fl
		}
		f.syncCommitMu.Unlock()

		var finishOnce sync.Once
		finishLeader := func(mode, baseSHA, refName string, cacheIt bool, finalErr error) {
			finishOnce.Do(func() {
				f.syncCommitMu.Lock()
				if finalErr == nil && cacheIt && mode != "" && mode != CodeSyncModeNone && (mode != CodeSyncModeGitRef || isPeerGitRefHealthyAt(peerNum, time.Now())) {
					if f.syncedCommits == nil {
						f.syncedCommits = make(map[syncedCommitKey]syncedCommitEntry)
					}
					if len(f.syncedCommits) >= maxSyncedCommitEntries {
						var oldestKey syncedCommitKey
						var oldestAt time.Time
						for k, v := range f.syncedCommits {
							if oldestAt.IsZero() || v.syncedAt.Before(oldestAt) {
								oldestKey, oldestAt = k, v.syncedAt
							}
						}
						if !oldestAt.IsZero() {
							delete(f.syncedCommits, oldestKey)
						}
					}
					f.syncedCommits[key] = syncedCommitEntry{
						mode:     mode,
						baseSHA:  baseSHA,
						refName:  refName,
						syncedAt: time.Now(),
					}
				}
				if fl != nil {
					fl.mode = mode
					fl.baseSHA = baseSHA
					fl.refName = refName
					fl.err = finalErr
					if f.syncCommitFlight[key] == fl {
						delete(f.syncCommitFlight, key)
					}
					close(fl.done)
				}
				f.syncCommitMu.Unlock()
			})
		}

		probeCtx, probeCancel := context.WithTimeout(ctx, defaultRepoSyncProbeTimeout)
		probeRes, probeErr := f.ProbeRepoHeadsStatusWithURIs(probeCtx, peerNum, repoFP, wsURIs)
		probeCancel()
		if probeErr != nil {
			finishLeader("", "", "", false, probeErr)
			return CodeSyncSpec{}, "", noop, fmt.Errorf("comlinkbridge: repo_sync_probe failed for %s (%s): %w", repoDir, repoFP, probeErr)
		}
		peerTips := probeRes.Tips
		explicitMiss := probeRes.RepoMissing && len(peerTips) == 0
		allowSeed := explicitMiss && f.coldBootstrapSendEnabled()
		if peerSupportsROSync && !explicitMiss {
			peerTips = f.augmentPeerTipsForCommit(ctx, peerNum, repoDir, repoFP, commitSHA, peerTips)
		}

		trueBaseSHA := resolveTrueBaseSHA(ctx, repoDir, commitSHA)

		// Zero-commit fast-path when peer already advertises commitSHA in its probed tips.
		if !explicitMiss && slices.Contains(peerTips, commitSHA) {
			fastBase := trueBaseSHA
			if fastBase == "" {
				fastBase = commitSHA
			}
			finishLeader(CodeSyncModeGitBundle, fastBase, "", true, nil)
			return CodeSyncSpec{
				Mode:            CodeSyncModeGitBundle,
				RepoFingerprint: repoFP,
				BaseSHA:         fastBase,
				CommitSHA:       commitSHA,
				TransferID:      "",
			}, "", noop, nil
		}

		prepared, prepErr := f.prepareCommittedBundleSingleFlight(ctx, repoDir, repoFP, swarmID, taskName, gen, commitSHA, peerTips, peerSupportsGitRef && !allowSeed, allowSeed)
		if prepErr != nil {
			if explicitMiss && !allowSeed && errors.Is(prepErr, ErrNoCommonGitBase) {
				prepErr = fmt.Errorf("%w (peer authorized cold bootstrap; set %s=1 on sender to export a full seed)", prepErr, EnvComlinkColdBootstrapSend)
			}
			finishLeader("", "", "", false, prepErr)
			return CodeSyncSpec{}, "", noop, fmt.Errorf("comlinkbridge: PrepareCodeSync failed for %s (%s): %w", repoDir, repoFP, prepErr)
		}
		if prepared == nil || prepared.Spec.Mode == "" || prepared.Spec.Mode == CodeSyncModeNone {
			finishLeader("", "", "", false, nil)
			return CodeSyncSpec{}, "", noop, nil
		}

		specCopy := prepared.Spec
		if specCopy.RepoFingerprint == "" {
			specCopy.RepoFingerprint = repoFP
		}
		if trueBaseSHA != "" {
			specCopy.BaseSHA = trueBaseSHA
		}
		if len(prepared.BundleBytes) == 0 {
			// Either commonBase == commitSHA (zero-commit fast-path) or CodeSyncModeGitRef.
			finishLeader(specCopy.Mode, specCopy.BaseSHA, specCopy.RefName, true, nil)
			return specCopy, "", noop, nil
		}

		if allowSeed && len(prepared.BundleBytes) > 0 {
			log.Printf("[comlinkbridge/codesync] prepared cold-bootstrap seed peer=%.16s fp=%.12s commit=%.12s bytes=%d",
				peerNum, repoFP, shortSeedSHA(commitSHA), len(prepared.BundleBytes))
		}
		xferID, totalSHA, sErr := f.sendTransfer(ctx, peerNum, swarmID, normMem, taskName, ChunkKindGitBundle, prepared.BundleBytes, false)
		if sErr != nil {
			finishLeader("", "", "", false, sErr)
			return CodeSyncSpec{}, "", noop, fmt.Errorf("comlinkbridge: SendTransfer(git_bundle) failed for %s (%s): %w", repoDir, repoFP, sErr)
		}
		specCopy.TransferID = xferID

		if peerSupportsROSync {
			// Release single-flight waiters only after the caller puts the leader's dispatch/review
			// frame (carrying TransferID) on the wire so wire ordering stays strictly leader-first.
			rel := func(dispatchErr error) {
				finishLeader(specCopy.Mode, specCopy.BaseSHA, specCopy.RefName, dispatchErr == nil, dispatchErr)
			}
			return specCopy, totalSHA, rel, nil
		}

		// Unupgraded peer: do not cache TransferID="" until a subsequent probe confirms commitSHA.
		finishLeader(specCopy.Mode, specCopy.BaseSHA, specCopy.RefName, false, nil)
		return specCopy, totalSHA, noop, nil
	}
	return CodeSyncSpec{}, "", noop, ctx.Err()
}

func combineReleaseFuncs(fns []func(error)) func(error) {
	if len(fns) == 0 {
		return nil
	}
	var once sync.Once
	return func(err error) {
		once.Do(func() {
			for _, fn := range fns {
				if fn != nil {
					fn(err)
				}
			}
		})
	}
}
