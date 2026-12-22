package swarm

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const (
	MaxUsageCacheEntries  = 512
	UsageFetchWorkers     = 24
	UsageTransitivePasses = 12
	UsagePerConvTimeout   = 1500 * time.Millisecond
	usageReportActiveTTL  = 15 * time.Second
	usageChangeLogCap     = 4096
	usageConvTTL          = 30 * time.Minute
)

type (
	usageTokenChange struct {
		epoch  uint64
		convID string
		total  uint64
	}
	// UsageBreakdownRow summarizes aggregated token usage for one member, stage, or coordinator.
	UsageBreakdownRow struct {
		Label string `json:"label"`
		lsclient.TokenUsage
		Conversations int `json:"conversations"`
	}
	// UsageReport summarizes deduplicated token usage across conversations in a Swarm or DAG run.
	UsageReport struct {
		Total                   lsclient.TokenUsage `json:"total"`
		Conversations           int                 `json:"conversations"`
		DirectSeedCount         int                 `json:"direct_seed_count,omitempty"`
		TransitiveSubagentCount int                 `json:"transitive_subagent_count,omitempty"`
		EffectiveMaxDepth       int                 `json:"effective_max_depth,omitempty"`
		EffectiveMaxWidth       int                 `json:"effective_max_width,omitempty"`
		EffectiveMaxBranching   int                 `json:"effective_max_branching,omitempty"`
		Breakdown               []UsageBreakdownRow `json:"breakdown,omitempty"`
		Partial                 bool                `json:"partial,omitempty"`
		UpdatedAtUTC            time.Time           `json:"updated_at_utc"`
	}
	usageCacheEntry struct {
		hasReport, terminal, hasConv bool
		report                       UsageReport
		expires, lastAccess          time.Time
		convStepCount                uint32
		convUsage, highWater         lsclient.TokenUsage
	}
	usageFlightGroup[T any] lsclient.FlightGroup[T]
	usageConvResult         struct {
		label           string
		usage           lsclient.TokenUsage
		partialFallback bool
		err             error
	}
	// UsageTracker deduplicates token-usage polling and tracks monotonic high-water totals.
	UsageTracker struct {
		mu             sync.Mutex
		cache          map[string]usageCacheEntry
		swrRefreshing  map[string]bool
		bgWG           sync.WaitGroup
		nowFn          func() time.Time
		perConvTimeout time.Duration
		tokenEpoch     atomic.Uint64
		tokenRing      []usageTokenChange
		convFlight     usageFlightGroup[lsclient.TokenUsage]
		reportFlight   usageFlightGroup[UsageReport]
	}
)

func (g *usageFlightGroup[T]) do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	return (*lsclient.FlightGroup[T])(g).Do(ctx, key, fn)
}

// NewUsageTracker constructs a bounded UsageTracker.
func NewUsageTracker() *UsageTracker {
	return &UsageTracker{cache: make(map[string]usageCacheEntry), swrRefreshing: make(map[string]bool)}
}

func (ut *UsageTracker) now() time.Time {
	if ut != nil && ut.nowFn != nil {
		return ut.nowFn()
	}
	return time.Now()
}

func (ut *UsageTracker) WaitBGForTests() {
	if ut != nil {
		ut.bgWG.Wait()
	}
}

func (ut *UsageTracker) CacheLen() int {
	if ut == nil {
		return 0
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	return len(ut.cache)
}

func (ut *UsageTracker) ExpireConvForTests(convID string) {
	if ut == nil {
		return
	}
	ut.mu.Lock()
	if e, ok := ut.cache["conv:"+convID]; ok {
		e.expires = time.Now().Add(-time.Second)
		ut.cache["conv:"+convID] = e
	}
	ut.mu.Unlock()
}

func (ut *UsageTracker) setEntryLocked(key string, entry usageCacheEntry, now time.Time) {
	if ut.cache == nil {
		ut.cache = make(map[string]usageCacheEntry)
	}
	if _, exists := ut.cache[key]; !exists {
		ut.pruneCacheLocked(now)
	}
	ut.cache[key] = entry
}

func (ut *UsageTracker) lookupReportLocked(key string, now time.Time) (UsageReport, bool, bool) {
	hit, ok := ut.cache[key]
	if !ok || !hit.hasReport {
		return UsageReport{}, false, false
	}
	fresh := hit.terminal || (!hit.expires.IsZero() && !now.After(hit.expires))
	hit.lastAccess = now
	ut.cache[key] = hit
	return hit.report, fresh, !fresh
}

func (ut *UsageTracker) GetCachedReport(key string) (UsageReport, bool) {
	if ut == nil {
		return UsageReport{}, false
	}
	now := ut.now()
	ut.mu.Lock()
	defer ut.mu.Unlock()
	rep, fresh, _ := ut.lookupReportLocked(key, now)
	return rep, fresh
}

func (ut *UsageTracker) PutCachedReport(key string, rep UsageReport, terminal bool) {
	if ut == nil {
		return
	}
	now := ut.now()
	isPermanent := terminal && !rep.Partial
	var expires time.Time
	if !isPermanent {
		expires = now.Add(usageReportActiveTTL)
	}
	ut.mu.Lock()
	ut.setEntryLocked(key, usageCacheEntry{hasReport: true, terminal: isPermanent, report: rep, expires: expires, lastAccess: now}, now)
	ut.mu.Unlock()
}

func clampMonotonicTokenUsage(cur, hw lsclient.TokenUsage) lsclient.TokenUsage {
	out := lsclient.TokenUsage{
		InputTokens: max(cur.InputTokens, hw.InputTokens), CacheReadTokens: max(cur.CacheReadTokens, hw.CacheReadTokens),
		CacheWriteTokens: max(cur.CacheWriteTokens, hw.CacheWriteTokens), OutputTokens: max(cur.OutputTokens, hw.OutputTokens),
		ThinkingTokens: max(cur.ThinkingTokens, hw.ThinkingTokens), ModelCalls: max(cur.ModelCalls, hw.ModelCalls),
		LastCallInputTokens: hw.LastCallInputTokens, LastCallCacheReadTokens: hw.LastCallCacheReadTokens,
		LastCallCacheWriteTokens: hw.LastCallCacheWriteTokens, LastCallOutputTokens: hw.LastCallOutputTokens,
		LastCallContextTokens: hw.LastCallContextTokens,
	}
	// LastCall* counters are point-in-time and legitimately drop after compaction;
	// take cur's values whenever cur is at least as recent and carries a reading.
	hasCurLast := cur.LastCallContextTokens > 0 || cur.LastCallInputTokens > 0 || cur.LastCallOutputTokens > 0
	if cur.ModelCalls > hw.ModelCalls || (cur.ModelCalls == hw.ModelCalls && hasCurLast) {
		out.LastCallInputTokens = cur.LastCallInputTokens
		out.LastCallCacheReadTokens = cur.LastCallCacheReadTokens
		out.LastCallCacheWriteTokens = cur.LastCallCacheWriteTokens
		out.LastCallOutputTokens = cur.LastCallOutputTokens
		out.LastCallContextTokens = cur.LastCallContextTokens
	}
	return out
}

func convTotalTokens(hw lsclient.TokenUsage) uint64 {
	return uint64(max(hw.InputTokens, int64(0))) + uint64(max(hw.OutputTokens, int64(0)))
}

func (ut *UsageTracker) HighWater(convID string) lsclient.TokenUsage {
	if ut == nil || convID == "" {
		return lsclient.TokenUsage{}
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	return ut.cache["conv:"+convID].highWater
}

func (ut *UsageTracker) TokenEpoch() uint64 {
	if ut == nil {
		return 0
	}
	return ut.tokenEpoch.Load()
}

func (ut *UsageTracker) ChangesSince(sinceEpoch uint64) ([]usageTokenChange, uint64, bool) {
	if ut == nil {
		return nil, 0, true
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	cur := ut.tokenEpoch.Load()
	if cur == sinceEpoch {
		return nil, cur, true
	}
	if cur < sinceEpoch || cur-sinceEpoch > usageChangeLogCap {
		return nil, cur, false
	}
	out := make([]usageTokenChange, 0, int(cur-sinceEpoch))
	for seq := sinceEpoch + 1; seq <= cur; seq++ {
		out = append(out, ut.tokenRing[int((seq-1)%usageChangeLogCap)])
	}
	return out, cur, true
}

func (ut *UsageTracker) TokensForConvsWithEpoch(convIDs []string) (map[string]uint64, uint64) {
	out := make(map[string]uint64, len(convIDs))
	if ut == nil {
		return out, 0
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	for _, cid := range convIDs {
		if cid = strings.TrimSpace(cid); cid != "" {
			if _, exists := out[cid]; !exists {
				out[cid] = convTotalTokens(ut.cache["conv:"+cid].highWater)
			}
		}
	}
	return out, ut.tokenEpoch.Load()
}

func (ut *UsageTracker) TotalTokensForConvs(convIDs []string) uint64 {
	perConv, _ := ut.TokensForConvsWithEpoch(convIDs)
	var total uint64
	for _, v := range perConv {
		total += v
	}
	return total
}

func (ut *UsageTracker) upsertConvLocked(convID string, u lsclient.TokenUsage, stepCount uint32, now time.Time) lsclient.TokenUsage {
	key := "conv:" + convID
	entry := ut.cache[key]
	oldHW := entry.highWater
	clamped := clampMonotonicTokenUsage(u, oldHW)
	entry.highWater, entry.lastAccess = clamped, now
	if stepCount > 0 {
		entry.hasConv, entry.convStepCount, entry.convUsage = true, stepCount, clamped
		entry.expires = now.Add(usageConvTTL)
	} else if entry.expires.IsZero() {
		entry.expires = now.Add(usageConvTTL)
	}
	ut.setEntryLocked(key, entry, now)
	if newTotal := convTotalTokens(clamped); newTotal > convTotalTokens(oldHW) {
		if len(ut.tokenRing) < usageChangeLogCap {
			ut.tokenRing = make([]usageTokenChange, usageChangeLogCap)
		}
		nextEpoch := ut.tokenEpoch.Load() + 1
		ut.tokenRing[int((nextEpoch-1)%usageChangeLogCap)] = usageTokenChange{epoch: nextEpoch, convID: convID, total: newTotal}
		ut.tokenEpoch.Store(nextEpoch)
	}
	return clamped
}

func (ut *UsageTracker) ApplyMonotonicUsage(convID string, u lsclient.TokenUsage) lsclient.TokenUsage {
	if ut == nil || convID == "" {
		return u
	}
	now := ut.now()
	ut.mu.Lock()
	defer ut.mu.Unlock()
	return ut.upsertConvLocked(convID, u, 0, now)
}

func (ut *UsageTracker) RecordExternalUsage(convID string, u lsclient.TokenUsage) lsclient.TokenUsage {
	return ut.ApplyMonotonicUsage(convID, u)
}

func (ut *UsageTracker) convStepLocked(convID string, stepCount uint32, now time.Time) (lsclient.TokenUsage, bool) {
	key := "conv:" + convID
	hit, ok := ut.cache[key]
	if !ok || !hit.hasConv || hit.convStepCount != stepCount {
		return lsclient.TokenUsage{}, false
	}
	if !hit.expires.IsZero() && now.After(hit.expires) {
		hit.hasConv, hit.convStepCount, hit.convUsage = false, 0, lsclient.TokenUsage{}
		if hit.highWater == (lsclient.TokenUsage{}) {
			delete(ut.cache, key)
		} else {
			ut.cache[key] = hit
		}
		return lsclient.TokenUsage{}, false
	}
	hit.lastAccess = now
	ut.cache[key] = hit
	return hit.convUsage, true
}

func (ut *UsageTracker) GetConvUsageByStep(convID string, stepCount uint32) (lsclient.TokenUsage, bool) {
	if ut == nil || stepCount == 0 {
		return lsclient.TokenUsage{}, false
	}
	now := ut.now()
	ut.mu.Lock()
	defer ut.mu.Unlock()
	return ut.convStepLocked(convID, stepCount, now)
}

func (ut *UsageTracker) PutConvUsageByStep(convID string, stepCount uint32, u lsclient.TokenUsage) {
	if ut != nil && stepCount > 0 {
		now := ut.now()
		ut.mu.Lock()
		ut.upsertConvLocked(convID, u, stepCount, now)
		ut.mu.Unlock()
	}
}

func (ut *UsageTracker) pruneCacheLocked(now time.Time) {
	if len(ut.cache) < MaxUsageCacheEntries {
		return
	}
	for k, v := range ut.cache {
		if !v.terminal && !v.expires.IsZero() && now.After(v.expires) {
			delete(ut.cache, k)
		}
	}
	for len(ut.cache) >= MaxUsageCacheEntries {
		var victimKey string
		var victimTS time.Time
		var victimReport bool
		for k, v := range ut.cache {
			ts := cmp.Or(v.lastAccess, v.expires)
			if victimKey == "" || (!v.hasReport && victimReport) || (v.hasReport == victimReport && ts.Before(victimTS)) {
				victimKey, victimTS, victimReport = k, ts, v.hasReport
			}
		}
		if victimKey == "" {
			return
		}
		delete(ut.cache, victimKey)
	}
}

func (ut *UsageTracker) getConvsUsageByStepBatch(cids []string, allTrajs map[string]lsclient.TrajectorySummary) (map[int]lsclient.TokenUsage, map[int]uint32) {
	if ut == nil || len(cids) == 0 || len(allTrajs) == 0 {
		return nil, nil
	}
	hits, idleStep := make(map[int]lsclient.TokenUsage), make(map[int]uint32)
	now := ut.now()
	ut.mu.Lock()
	defer ut.mu.Unlock()
	for i, cid := range cids {
		traj, ok := allTrajs[cid]
		st := strings.ToUpper(strings.TrimSpace(traj.Status))
		if !ok || traj.StepCount == 0 || traj.NotFullyIdle || st == "" || strings.Contains(st, "RUNNING") || strings.Contains(st, "PENDING") {
			continue
		}
		idleStep[i] = traj.StepCount
		if u, ok := ut.convStepLocked(cid, traj.StepCount, now); ok {
			hits[i] = u
		}
	}
	return hits, idleStep
}

func (ut *UsageTracker) computeCachedReport(ctx context.Context, ls lsclient.API, cacheKey string, terminal, checkFresh bool, seeds map[string]string) (UsageReport, error) {
	return ut.reportFlight.do(ctx, cacheKey, func(fctx context.Context) (UsageReport, error) {
		if checkFresh {
			if hitRep, hit := ut.GetCachedReport(cacheKey); hit {
				return hitRep, nil
			}
		}
		r := ut.Aggregate(fctx, ls, seeds)
		ut.PutCachedReport(cacheKey, r, terminal)
		return r, nil
	})
}

// AggregateCached returns a fresh cached report, or serves stale while refreshing asynchronously.
func (ut *UsageTracker) AggregateCached(ctx context.Context, ls lsclient.API, cacheKey string, terminal bool, seeds map[string]string) UsageReport {
	if ut == nil {
		return NewUsageTracker().Aggregate(ctx, ls, seeds)
	}
	if cacheKey == "" {
		return ut.Aggregate(ctx, ls, seeds)
	}
	now := ut.now()
	ut.mu.Lock()
	if rep, fresh, stale := ut.lookupReportLocked(cacheKey, now); fresh {
		ut.mu.Unlock()
		return rep
	} else if stale {
		if ut.swrRefreshing == nil {
			ut.swrRefreshing = make(map[string]bool)
		}
		if !ut.swrRefreshing[cacheKey] {
			ut.swrRefreshing[cacheKey] = true
			ut.bgWG.Add(1)
			seedsCopy := maps.Clone(seeds)
			ut.mu.Unlock()
			go func() {
				defer ut.bgWG.Done()
				defer func() { ut.mu.Lock(); delete(ut.swrRefreshing, cacheKey); ut.mu.Unlock() }()
				bgCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				_, _ = ut.computeCachedReport(bgCtx, ls, cacheKey, terminal, false, seedsCopy)
			}()
			return rep
		}
		ut.mu.Unlock()
		return rep
	}
	ut.mu.Unlock()

	if rep, err := ut.computeCachedReport(ctx, ls, cacheKey, terminal, true, seeds); err == nil {
		return rep
	}
	return UsageReport{Partial: true, UpdatedAtUTC: time.Now().UTC()}
}

func expandUsageFrontier(convToLabel map[string]string, frontier []string, adj map[string][]string, passes int, collectAll bool) []string {
	var all []string
	if collectAll {
		all = slices.Clone(frontier)
	}
	for pass := 0; pass < passes && len(frontier) > 0; pass++ {
		var next []string
		for _, parent := range frontier {
			lbl := convToLabel[parent]
			for _, child := range adj[parent] {
				if _, seen := convToLabel[child]; !seen {
					convToLabel[child] = lbl
					next = append(next, child)
				}
			}
		}
		if collectAll {
			all = append(all, next...)
		}
		frontier = next
	}
	if collectAll {
		return all
	}
	return frontier
}

func (ut *UsageTracker) fetchSingleConvUsage(qCtx context.Context, provider lsclient.TokenUsageProvider, convTimeout time.Duration, convID, label string, steps uint32, cacheable bool) usageConvResult {
	cCtx, cancel := context.WithTimeout(qCtx, convTimeout)
	defer cancel()
	clamped, err := ut.convFlight.do(cCtx, convID, func(fctx context.Context) (lsclient.TokenUsage, error) {
		if cacheable {
			if cached, ok := ut.GetConvUsageByStep(convID, steps); ok {
				return cached, nil
			}
		}
		u, uErr := provider.GetCascadeTokenUsage(fctx, convID)
		if uErr != nil {
			return lsclient.TokenUsage{}, uErr
		}
		if u == nil {
			return ut.HighWater(convID), nil
		}
		res := ut.ApplyMonotonicUsage(convID, *u)
		if cacheable {
			ut.PutConvUsageByStep(convID, steps, res)
		}
		return res, nil
	})
	if err != nil {
		if hw := ut.HighWater(convID); hw != (lsclient.TokenUsage{}) {
			return usageConvResult{label: label, usage: hw, partialFallback: true}
		}
		return usageConvResult{label: label, err: err}
	}
	return usageConvResult{label: label, usage: clamped}
}

// Aggregate resolves transitive subagent conversations and sums deduplicated token usage.
func (ut *UsageTracker) Aggregate(ctx context.Context, ls lsclient.API, seeds map[string]string) UsageReport {
	if ut == nil {
		ut = NewUsageTracker()
	}
	rep := UsageReport{UpdatedAtUTC: time.Now().UTC()}
	provider, ok := ls.(lsclient.TokenUsageProvider)
	if len(seeds) == 0 || ls == nil || !ok {
		return rep
	}
	convToLabel, seedSet, seedList := make(map[string]string, len(seeds)), make(map[string]struct{}, len(seeds)), make([]string, 0, len(seeds))
	for cid, lbl := range seeds {
		if cid = strings.TrimSpace(cid); cid != "" {
			convToLabel[cid], seedSet[cid] = lbl, struct{}{}
			seedList = append(seedList, cid)
		}
	}
	if len(convToLabel) == 0 {
		return rep
	}
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	trajCtx, trajCancel := context.WithTimeout(qCtx, 3*time.Second)
	allTrajs, trajErr := ls.GetAllCascadeTrajectories(trajCtx)
	trajCancel()
	if trajErr != nil {
		allTrajs = nil
	} else if len(allTrajs) > 0 {
		byParent, byRoot := make(map[string][]string, len(allTrajs)), make(map[string][]string)
		for cid, tr := range allTrajs {
			if tr.ParentConversationID != "" && tr.ParentConversationID != cid {
				byParent[tr.ParentConversationID] = append(byParent[tr.ParentConversationID], cid)
			}
			if tr.RootConversationID != "" && tr.RootConversationID != cid && tr.RootConversationID != tr.ParentConversationID {
				byRoot[tr.RootConversationID] = append(byRoot[tr.RootConversationID], cid)
			}
		}
		discovered := expandUsageFrontier(convToLabel, seedList, byParent, UsageTransitivePasses, true)
		if len(byRoot) > 0 {
			expandUsageFrontier(convToLabel, expandUsageFrontier(convToLabel, discovered, byRoot, 1, false), byParent, UsageTransitivePasses, false)
		}
	}

	rep.DirectSeedCount, rep.TransitiveSubagentCount, rep.EffectiveMaxDepth, rep.EffectiveMaxWidth, rep.EffectiveMaxBranching =
		computeUsageTopology(seedSet, convToLabel, allTrajs)

	cids := slices.Collect(maps.Keys(convToLabel))
	results, sem := make([]usageConvResult, len(cids)), make(chan struct{}, UsageFetchWorkers)
	convTimeout := cmp.Or(ut.perConvTimeout, UsagePerConvTimeout)
	stepHits, idleSteps := ut.getConvsUsageByStepBatch(cids, allTrajs)
	var wg sync.WaitGroup
	for i, cid := range cids {
		label := convToLabel[cid]
		if cached, hit := stepHits[i]; hit {
			results[i] = usageConvResult{label: label, usage: cached}
			continue
		}
		stepCount, idle := idleSteps[i]
		wg.Add(1)
		go func(idx int, convID, lbl string, steps uint32, cacheable bool) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			results[idx] = ut.fetchSingleConvUsage(qCtx, provider, convTimeout, convID, lbl, steps, cacheable)
		}(i, cid, label, stepCount, idle)
	}
	wg.Wait()

	byLabel := make(map[string]*UsageBreakdownRow)
	for _, res := range results {
		if res.err != nil {
			rep.Partial = true
			continue
		}
		rep.Partial = rep.Partial || res.partialFallback
		rep.Conversations++
		rep.Total.Add(res.usage)
		row, exists := byLabel[res.label]
		if !exists {
			row = &UsageBreakdownRow{Label: res.label}
			byLabel[res.label] = row
		}
		row.Add(res.usage)
		row.Conversations++
	}
	for _, row := range byLabel {
		if row.ModelCalls > 0 || row.InputTokens > 0 || row.OutputTokens > 0 || row.CacheReadTokens > 0 {
			rep.Breakdown = append(rep.Breakdown, *row)
		}
	}
	slices.SortFunc(rep.Breakdown, func(a, b UsageBreakdownRow) int {
		return cmp.Or(cmp.Compare(b.InputTokens+b.OutputTokens, a.InputTokens+a.OutputTokens), strings.Compare(a.Label, b.Label))
	})
	return rep
}

func computeUsageTopology(seedSet map[string]struct{}, convToLabel map[string]string, allTrajs map[string]lsclient.TrajectorySummary) (directSeeds, transitiveSubagents, maxDepth, maxWidth, maxBranching int) {
	directSeeds = len(seedSet)
	if directSeeds == 0 {
		return 0, 0, 0, 0, 0
	}
	transitiveSubagents = max(len(convToLabel)-directSeeds, 0)
	if len(allTrajs) == 0 || transitiveSubagents == 0 {
		return directSeeds, transitiveSubagents, 0, directSeeds, 0
	}

	depth := make(map[string]int, len(convToLabel))
	levelCounts, childCounts := make(map[int]int), make(map[string]int)
	queue := make([]string, 0, len(convToLabel))
	visit := func(cid, parent string, d int) {
		depth[cid] = d
		levelCounts[d]++
		maxDepth, maxWidth = max(maxDepth, d), max(maxWidth, levelCounts[d])
		if parent != "" {
			childCounts[parent]++
			maxBranching = max(maxBranching, childCounts[parent])
		}
		queue = append(queue, cid)
	}
	for cid := range seedSet {
		visit(cid, "", 0)
	}

	nonSeeds := make([]string, 0, transitiveSubagents)
	hasPrimary, rootFallback := make(map[string]bool, transitiveSubagents), make(map[string]string, transitiveSubagents)
	primaryChildren := make(map[string][]string, len(convToLabel))
	for cid := range convToLabel {
		if _, isSeed := seedSet[cid]; isSeed {
			continue
		}
		nonSeeds = append(nonSeeds, cid)
		traj, ok := allTrajs[cid]
		if !ok {
			continue
		}
		if p := strings.TrimSpace(traj.ParentConversationID); p != "" && p != cid {
			if _, inGraph := convToLabel[p]; inGraph {
				hasPrimary[cid] = true
				primaryChildren[p] = append(primaryChildren[p], cid)
			}
		}
		if r := strings.TrimSpace(traj.RootConversationID); r != "" && r != cid {
			if _, inGraph := convToLabel[r]; inGraph {
				rootFallback[cid] = r
			}
		}
	}
	slices.Sort(nonSeeds)

	drainBFS := func() {
		for ; len(queue) > 0; queue = queue[1:] {
			cur := queue[0]
			for _, child := range primaryChildren[cur] {
				if _, seen := depth[child]; !seen {
					visit(child, cur, depth[cur]+1)
				}
			}
		}
	}
	drainBFS()

	stepFallback := func(requireNoPrimary bool) bool {
		progressed := false
		for _, cid := range nonSeeds {
			if _, resolved := depth[cid]; resolved || (requireNoPrimary && hasPrimary[cid]) {
				continue
			}
			if r := rootFallback[cid]; r != "" {
				if rd, ok := depth[r]; ok {
					visit(cid, r, rd+1)
					drainBFS()
					if !requireNoPrimary {
						return true
					}
					progressed = true
				}
			}
		}
		return progressed
	}
	for len(depth) < len(convToLabel) && (stepFallback(true) || stepFallback(false)) {
	}
	return directSeeds, transitiveSubagents, maxDepth, maxWidth, maxBranching
}

func AddUsageSeed(seeds map[string]string, convID, label string, skipComlink bool) {
	if convID = strings.TrimSpace(convID); convID == "" || (skipComlink && strings.HasPrefix(convID, "comlink:")) {
		return
	}
	if _, exists := seeds[convID]; !exists {
		seeds[convID] = label
	}
}

// CollectSwarmUsageSeeds maps deduplicated conversation IDs to labels.
// Keep the dashboard and the optional swarm quota report on the same scope.
func CollectSwarmUsageSeeds(seeds map[string]string, sw *SwarmSnapshot, prefix string, fixedLabel bool) {
	if sw == nil {
		return
	}
	lbl := func(suffix string) string {
		if fixedLabel {
			return prefix
		}
		return prefix + suffix
	}
	AddUsageSeed(seeds, sw.CoordinatorConvID, lbl("@coordinator"), !fixedLabel)
	AddUsageSeed(seeds, sw.SupervisorConvID, lbl("Watchdog"), !fixedLabel)
	for _, name := range slices.Sorted(maps.Keys(sw.Members)) {
		if m := sw.Members[name]; m != nil {
			AddUsageSeed(seeds, m.ConversationID, lbl("@"+m.Name), !fixedLabel)
		}
	}
}
