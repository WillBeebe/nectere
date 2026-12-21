package workspace

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

type (
	repoIdentityInfo struct {
		topLevel, commonDir, branch, headSHA, fingerprint string
		isMultiRepo                                       bool
		subRepos                                          []WorkspaceSubRepo
		fetchedAt                                         time.Time
	}
	dirtyPathsResult struct {
		paths        []string
		perRepoDirty map[string]int
		hasUnmerged  bool
		fetchedAt    time.Time
	}
	seenCacheLRUEntry struct {
		convID string
		seen   activeconv.WorkspaceSeen
	}
	workspaceHookSummaryEntry struct {
		leaseBodyLines      []string
		peerCount           int
		busEpoch, trieEpoch uint64
		minExpiryNano       int64
	}
	hookLeaseKey struct {
		convID, wsKey string
	}
	hookLeaseEntry struct {
		sig, line string
	}
	hookRoomState struct {
		trieEpoch uint64
		sibVerSum uint64
	}
	swrEntry[V any] struct {
		val       V
		fetchedAt time.Time
		epoch     uint64
	}
)

type swrCache[K comparable, V any] struct {
	entries    map[K]swrEntry[V]
	refreshing map[K]bool
	freshTTL   time.Duration
	staleTTL   time.Duration
	epochGated bool
	clone      func(V) V
}

func newSWRCache[K comparable, V any](freshTTL, staleTTL time.Duration, epochGated bool, clone func(V) V) swrCache[K, V] {
	return swrCache[K, V]{
		entries: make(map[K]swrEntry[V]), refreshing: make(map[K]bool),
		freshTTL: freshTTL, staleTTL: staleTTL, epochGated: epochGated, clone: clone,
	}
}

func (c *swrCache[K, V]) cloneVal(v V) V {
	if c.clone != nil {
		return c.clone(v)
	}
	return v
}

func (c *swrCache[K, V]) putLocked(key K, val V, now time.Time, epoch uint64) {
	c.entries[key] = swrEntry[V]{val: c.cloneVal(val), fetchedAt: now, epoch: epoch}
}

func (c *swrCache[K, V]) resolve(wb *workspaceBus, key K, bgTimeout time.Duration, compute func(ctx context.Context, bg bool) (V, uint64, bool, error)) (V, error) {
	now, curEpoch := wb.now(), uint64(0)
	if c.epochGated {
		curEpoch = wb.stateEpoch.Load()
	}
	wb.mu.Lock()
	ent, ok := c.entries[key]
	hit, needRefresh := false, false
	if ok && !ent.fetchedAt.IsZero() && (!c.epochGated || ent.epoch == curEpoch) {
		age := now.Sub(ent.fetchedAt)
		if age < c.freshTTL {
			hit = true
		} else if age < c.staleTTL {
			hit = true
			if !c.refreshing[key] {
				c.refreshing[key], needRefresh = true, true
			}
		}
	}
	wb.mu.Unlock()
	if hit {
		if needRefresh {
			runBG := func() {
				defer func() {
					wb.mu.Lock()
					delete(c.refreshing, key)
					wb.mu.Unlock()
				}()
				bgCtx, cancel := context.WithTimeout(context.Background(), bgTimeout)
				defer cancel()
				if fresh, startEpoch, store, err := compute(bgCtx, true); err == nil && store {
					wb.mu.Lock()
					if !c.epochGated || wb.stateEpoch.Load() == startEpoch {
						c.putLocked(key, fresh, wb.now(), startEpoch)
					}
					wb.mu.Unlock()
				}
			}
			if !wb.spawnAsync(runBG) {
				wb.mu.Lock()
				delete(c.refreshing, key)
				wb.mu.Unlock()
			}
		}
		return c.cloneVal(ent.val), nil
	}
	fresh, startEpoch, store, err := compute(context.Background(), false)
	if err == nil && store {
		wb.mu.Lock()
		if !c.epochGated || wb.stateEpoch.Load() == startEpoch {
			c.putLocked(key, fresh, wb.now(), startEpoch)
		}
		wb.mu.Unlock()
	}
	return fresh, err
}

// --- LRU WorkspaceSeen Cache & Debounced Persistence ---

func cloneWorkspaceSeenCopy(s activeconv.WorkspaceSeen) activeconv.WorkspaceSeen {
	return activeconv.WorkspaceSeen{ConversationID: s.ConversationID, UpdatedAt: s.UpdatedAt, Versions: maps.Clone(s.Versions), BusSeqs: maps.Clone(s.BusSeqs)}
}

func (wb *workspaceBus) loadSeenCachedLocked(convID string) (activeconv.WorkspaceSeen, bool) {
	if wb == nil || convID == "" {
		return activeconv.WorkspaceSeen{}, false
	}
	elem := wb.seenCache[convID]
	if elem == nil {
		return activeconv.WorkspaceSeen{}, false
	}
	wb.seenLRU.MoveToFront(elem)
	return cloneWorkspaceSeenCopy(elem.Value.(*seenCacheLRUEntry).seen), true
}

func (wb *workspaceBus) flushPendingSeenWrites() {
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return
	}
	wb.mu.Lock()
	pending := wb.seenDiskPending
	if len(pending) > 0 {
		wb.seenDiskPending = make(map[string]activeconv.WorkspaceSeen)
		for convID := range pending {
			wb.seenDiskWritten[convID] = true
		}
	}
	wb.mu.Unlock()
	for convID, s := range pending {
		_ = activeconv.WriteWorkspaceSeen(wb.pluginDataDir, convID, s)
	}
}

func (wb *workspaceBus) scheduleSeenWrite(convID string, seen activeconv.WorkspaceSeen, forceSync bool) {
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" || convID == "" || activeconv.IsSyntheticConvID(convID) {
		return
	}
	wb.mu.Lock()
	if forceSync || wb.bgClosing {
		if forceSync {
			wb.seenDiskWritten[convID] = true
			delete(wb.seenDiskPending, convID)
		}
		wb.mu.Unlock()
		_ = activeconv.WriteWorkspaceSeen(wb.pluginDataDir, convID, seen)
		return
	}
	wb.seenDiskPending[convID] = seen
	if wb.seenTimer == nil {
		wb.seenTimer = time.AfterFunc(seenWriteDebounce, func() {
			wb.mu.Lock()
			if wb.bgClosing {
				wb.seenTimer = nil
				wb.mu.Unlock()
				return
			}
			wb.seenTimer = nil
			wb.bgWG.Add(1)
			wb.mu.Unlock()
			defer wb.bgWG.Done()
			wb.flushPendingSeenWrites()
		})
	}
	wb.mu.Unlock()
}

func (wb *workspaceBus) putSeenCachedLocked(convID string, seen activeconv.WorkspaceSeen) bool {
	if wb == nil || convID == "" {
		return false
	}
	firstDiskWrite, cp := !wb.seenDiskWritten[convID], cloneWorkspaceSeenCopy(seen)
	if elem := wb.seenCache[convID]; elem != nil {
		elem.Value.(*seenCacheLRUEntry).seen = cp
		wb.seenLRU.MoveToFront(elem)
		return firstDiskWrite
	}
	for wb.seenLRU.Len() >= maxWorkspaceSeenCache {
		if oldest := wb.seenLRU.Back(); oldest != nil {
			wb.seenLRU.Remove(oldest)
			if oldEnt, ok := oldest.Value.(*seenCacheLRUEntry); ok {
				delete(wb.seenCache, oldEnt.convID)
			}
		} else {
			break
		}
	}
	wb.seenCache[convID] = wb.seenLRU.PushFront(&seenCacheLRUEntry{convID: convID, seen: cp})
	return firstDiskWrite
}

// --- SWR Git Dirty Paths, Repo Identity & Epoch Invalidation ---

func (wb *workspaceBus) invalidateSnapshotCachesLocked(wsKey string) {
	maps.DeleteFunc(wb.statusCache.entries, func(k string, _ swrEntry[*WorkspaceStatusReport]) bool { return strings.HasPrefix(k, wsKey+"|") })
	wb.listCache.entries = clearOrShrinkMap(wb.listCache.entries)
	wb.stateEpoch.Add(1)
}

func (wb *workspaceBus) invalidateLeaseCachesLocked(wsKey string) {
	wb.invalidateSnapshotCachesLocked(wsKey)
	delete(wb.dirtyCache.entries, wsKey)
}

func (wb *workspaceBus) fetchAndStoreDirtyPaths(ctx context.Context, wsKey string, fn func(context.Context, string) ([]string, bool, error)) (dirtyPathsResult, error) {
	return wb.dirtyFlight.do(ctx, wsKey, func(fctx context.Context) (dirtyPathsResult, error) {
		dirtyCtx, cancel := context.WithTimeout(fctx, 500*time.Millisecond)
		defer cancel()
		var (
			dPaths       []string
			perRepoDirty map[string]int
			hasUnmerged  bool
			dErr         error
		)
		if fn != nil {
			dPaths, hasUnmerged, dErr = fn(dirtyCtx, wsKey)
		} else {
			dPaths, hasUnmerged, _, perRepoDirty, dErr = worktree.DirtyPathsOrChildren(dirtyCtx, wsKey)
		}
		if dErr != nil {
			return dirtyPathsResult{}, dErr
		}
		out := dirtyPathsResult{paths: slices.Clone(dPaths), perRepoDirty: maps.Clone(perRepoDirty), hasUnmerged: hasUnmerged, fetchedAt: wb.now()}
		wb.mu.Lock()
		wb.dirtyCache.putLocked(wsKey, out, out.fetchedAt, 0)
		wb.invalidateSnapshotCachesLocked(wsKey)
		wb.mu.Unlock()
		return out, nil
	})
}

func (wb *workspaceBus) cachedDirtyPaths(ctx context.Context, wsKey string) ([]string, bool, map[string]int, error) {
	if wb == nil || wsKey == "" {
		return nil, false, nil, nil
	}
	wb.mu.Lock()
	fn := wb.dirtyPathsFn
	wb.mu.Unlock()
	res, err := wb.dirtyCache.resolve(wb, wsKey, 2*time.Second, func(rCtx context.Context, bg bool) (dirtyPathsResult, uint64, bool, error) {
		if !bg {
			rCtx = ctx
		}
		out, fErr := wb.fetchAndStoreDirtyPaths(rCtx, wsKey, fn)
		return out, 0, false, fErr
	})
	return res.paths, res.hasUnmerged, res.perRepoDirty, err
}

func (wb *workspaceBus) updateRoomRepoIdentityLocked(r *workspaceRoom, id repoIdentityInfo, now time.Time) {
	if r == nil {
		return
	}
	updateIdx := func(idx map[string]map[string]struct{}, field *string, next string) bool {
		if next == "" || next == *field {
			return false
		}
		if *field != "" {
			setMapDelKey(idx, *field, r.wsKey)
		}
		*field = next
		setMapAddKey(idx, next, r.wsKey)
		return true
	}
	updateIdx(wb.byCommonDir, &r.gitCommonDir, id.commonDir)
	if updateIdx(wb.byRepoFP, &r.repoFingerprint, id.fingerprint) && wb.countActiveRemotesForFPLocked(id.fingerprint, now) > 0 {
		r.version++
	}
	if id.branch != "" && id.branch != r.branch {
		r.branch = id.branch
		wb.stateEpoch.Add(1)
	}
	if id.headSHA != "" && id.headSHA != r.headSHA {
		r.headSHA = id.headSHA
		wb.stateEpoch.Add(1)
	}
	wb.refreshMultiRepoIndicesLocked(r, id, now)
	wb.syncRoomMarkerLocked(r, now)
}

func (wb *workspaceBus) fetchAndStoreRepoIdentity(ctx context.Context, norm string, maxWait time.Duration) repoIdentityInfo {
	ctx = cmp.Or(ctx, context.Background())
	if maxWait > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, maxWait)
		defer cancel()
	}
	info, err := wb.repoFlight.do(ctx, norm, func(fctx context.Context) (repoIdentityInfo, error) {
		top, common, br, head, fp, gErr := worktree.RepoIdentity(fctx, norm)
		if gErr == nil {
			return repoIdentityInfo{
				topLevel: activeconv.NormalizeWorkspaceKey(top), commonDir: activeconv.NormalizeWorkspaceKey(common),
				branch: br, headSHA: head, fingerprint: fp, fetchedAt: wb.now(),
			}, nil
		}
		children, cErr := worktree.ChildRepoIdentities(fctx, norm)
		if cErr != nil || len(children) == 0 {
			return repoIdentityInfo{fetchedAt: wb.now()}, gErr
		}
		subRepos := make([]WorkspaceSubRepo, 0, len(children))
		for _, ch := range children {
			subRepos = append(subRepos, WorkspaceSubRepo{
				Name:            ch.Name,
				WSKey:           activeconv.NormalizeWorkspaceKey(ch.TopLevel),
				CommonDir:       activeconv.NormalizeWorkspaceKey(ch.CommonDir),
				RepoFingerprint: ch.Fingerprint,
				Branch:          ch.Branch,
				HeadSHA:         ch.HeadSHA,
			})
		}
		return repoIdentityInfo{
			topLevel:    norm,
			fingerprint: worktree.CompositeRepoFingerprint(children),
			isMultiRepo: true,
			subRepos:    subRepos,
			fetchedAt:   wb.now(),
		}, nil
	})
	if err != nil {
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			wb.mu.Lock()
			now := wb.now()
			wb.repoCache.putLocked(norm, repoIdentityInfo{fetchedAt: now}, now, 0)
			wb.mu.Unlock()
		}
		return repoIdentityInfo{}
	}
	wb.mu.Lock()
	wb.repoCache.putLocked(norm, info, info.fetchedAt, 0)
	if r := wb.rooms[norm]; r != nil {
		wb.updateRoomRepoIdentityLocked(r, info, wb.now())
	}
	wb.invalidateSnapshotCachesLocked(norm)
	wb.mu.Unlock()
	return info
}

func (wb *workspaceBus) resolveRepoIdentityNonBlocking(wsKey string) repoIdentityInfo {
	if wb == nil {
		return repoIdentityInfo{}
	}
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if norm == "" || norm == defaultWorkspaceTrieKey {
		return repoIdentityInfo{}
	}
	now := wb.now()
	wb.mu.Lock()
	if ent, ok := wb.repoCache.entries[norm]; ok && !ent.fetchedAt.IsZero() && now.Sub(ent.fetchedAt) < repoIdentityCacheTTL {
		if r := wb.rooms[norm]; r != nil && (ent.val.commonDir != "" || ent.val.fingerprint != "" || ent.val.branch != "" || ent.val.isMultiRepo) {
			wb.updateRoomRepoIdentityLocked(r, ent.val, now)
		}
		wb.mu.Unlock()
		return ent.val
	}
	needRefresh := !wb.repoCache.refreshing[norm]
	wb.repoCache.refreshing[norm] = true
	wb.mu.Unlock()
	if needRefresh {
		started := wb.spawnAsync(func() {
			defer func() { wb.mu.Lock(); delete(wb.repoCache.refreshing, norm); wb.mu.Unlock() }()
			bgCtx, cancel := context.WithTimeout(context.Background(), repoIdentityTimeout)
			defer cancel()
			_ = wb.fetchAndStoreRepoIdentity(bgCtx, norm, repoIdentityTimeout)
		})
		if !started {
			wb.mu.Lock()
			delete(wb.repoCache.refreshing, norm)
			wb.mu.Unlock()
		}
	}
	return repoIdentityInfo{}
}

func (wb *workspaceBus) resolveRepoIdentity(ctx context.Context, wsKey string, maxWait time.Duration) repoIdentityInfo {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if wb == nil || norm == "" || norm == defaultWorkspaceTrieKey {
		return repoIdentityInfo{}
	}
	res, _ := wb.repoCache.resolve(wb, norm, repoIdentityTimeout, func(rCtx context.Context, bg bool) (repoIdentityInfo, uint64, bool, error) {
		wait := repoIdentityTimeout
		if !bg {
			rCtx, wait = ctx, maxWait
		}
		return wb.fetchAndStoreRepoIdentity(rCtx, norm, wait), 0, false, nil
	})
	return res
}

// --- Hook Summary & Lease Baseline Caches ---

func (wb *workspaceBus) lookupHookSummaryLocked(summaryKey string, busEpoch, trieEpoch uint64, nowNano int64) (workspaceHookSummaryEntry, bool) {
	cached, ok := wb.hookSummaryCache[summaryKey]
	if !ok || cached.busEpoch != busEpoch || cached.trieEpoch != trieEpoch {
		return workspaceHookSummaryEntry{}, false
	}
	if cached.minExpiryNano != 0 && nowNano >= cached.minExpiryNano {
		return workspaceHookSummaryEntry{}, false
	}
	return cached, true
}

func (wb *workspaceBus) storeHookSummary(summaryKey string, bodyLines []string, peerCount int, busEpoch, trieEpoch uint64, minExpiryNano int64, curTrieEpoch uint64) {
	wb.mu.Lock()
	if len(wb.hookSummaryCache) >= maxWorkspaceHookSummaryCache {
		wb.hookSummaryCache = clearOrShrinkMap(wb.hookSummaryCache)
	}
	if wb.stateEpoch.Load() == busEpoch && curTrieEpoch == trieEpoch {
		wb.hookSummaryCache[summaryKey] = workspaceHookSummaryEntry{
			leaseBodyLines: slices.Clone(bodyLines),
			peerCount:      peerCount,
			busEpoch:       busEpoch,
			trieEpoch:      trieEpoch,
			minExpiryNano:  minExpiryNano,
		}
	}
	wb.mu.Unlock()
}

func (wb *workspaceBus) loadHookRoomStateLocked(k hookLeaseKey) (hookRoomState, bool) {
	st, ok := wb.hookRoomStates[k]
	return st, ok
}

func (wb *workspaceBus) loadHookLeaseBaselineLocked(k hookLeaseKey) (map[string]hookLeaseEntry, bool) {
	return maps.Clone(wb.hookLeaseSnapshots[k]), wb.hookLeaseSeen[k]
}

func (wb *workspaceBus) storeHookLeaseBaseline(convID, wk string, relMap map[string]hookLeaseEntry, st hookRoomState) {
	if wb == nil || convID == "" || wk == "" {
		return
	}
	k := hookLeaseKey{convID: convID, wsKey: wk}
	wb.mu.Lock()
	if wb.hookLeaseSnapshots == nil {
		wb.hookLeaseSnapshots = make(map[hookLeaseKey]map[string]hookLeaseEntry)
	}
	if wb.hookLeaseSeen == nil {
		wb.hookLeaseSeen = make(map[hookLeaseKey]bool)
	}
	if wb.hookRoomStates == nil {
		wb.hookRoomStates = make(map[hookLeaseKey]hookRoomState)
	}
	if len(wb.hookLeaseSnapshots) >= maxWorkspaceSeenCache {
		wb.hookLeaseSnapshots = clearOrShrinkMap(wb.hookLeaseSnapshots)
		wb.hookLeaseSeen = clearOrShrinkMap(wb.hookLeaseSeen)
		wb.hookRoomStates = clearOrShrinkMap(wb.hookRoomStates)
	}
	wb.hookLeaseSnapshots[k] = maps.Clone(relMap)
	wb.hookLeaseSeen[k] = true
	wb.hookRoomStates[k] = st
	wb.mu.Unlock()
}
