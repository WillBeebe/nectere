package swarm

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	// MaxUsageCacheEntries caps the UsageTracker entry map (bounded sweep on overflow).
	MaxUsageCacheEntries = 32768
	// UsageFetchWorkers bounds concurrent GetCascadeTokenUsage RPCs inside UsageTracker.
	UsageFetchWorkers = 24
	// UsageTransitivePasses bounds transitive subagent discovery passes (>= HardMaxRecursionDepth).
	UsageTransitivePasses = 12
	// usageChangeLogCap bounds the incremental high-water change ring used for O(1) tree budget sync.
	usageChangeLogCap = 4096
)

type usageTokenChange struct {
	epoch  uint64
	convID string
	total  uint64
}

// UsageBreakdownRow summarizes aggregated token usage for one member, stage, or coordinator.
type UsageBreakdownRow struct {
	Label string `json:"label"`
	lsclient.TokenUsage
	Conversations int `json:"conversations"`
}

// UsageReport summarizes deduplicated token usage across all conversations in a Swarm or DAG run.
type UsageReport struct {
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

type usageCacheEntry struct {
	hasReport     bool
	report        UsageReport
	expires       time.Time
	hasConv       bool
	convStepCount uint32
	convUsage     lsclient.TokenUsage
	highWater     lsclient.TokenUsage
}

type usageFlightCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

type usageFlightGroup[T any] struct {
	mu    sync.Mutex
	calls map[string]*usageFlightCall[T]
}

func (g *usageFlightGroup[T]) do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	for {
		g.mu.Lock()
		if g.calls == nil {
			g.calls = make(map[string]*usageFlightCall[T])
		}
		if existing, ok := g.calls[key]; ok {
			g.mu.Unlock()
			select {
			case <-existing.done:
				if existing.err != nil && (errors.Is(existing.err, context.Canceled) || errors.Is(existing.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return existing.val, existing.err
			case <-ctx.Done():
				return zero, ctx.Err()
			}
		}
		call := &usageFlightCall[T]{done: make(chan struct{})}
		g.calls[key] = call
		g.mu.Unlock()

		val, err := func() (res T, ferr error) {
			defer func() {
				if r := recover(); r != nil {
					ferr = fmt.Errorf("usage singleflight panic: %v", r)
				}
				call.val = res
				call.err = ferr
				g.mu.Lock()
				delete(g.calls, key)
				close(call.done)
				g.mu.Unlock()
			}()
			return fn(ctx)
		}()
		return val, err
	}
}

// UsageTracker is a shared, singleflight-deduplicated token-usage poller and
// monotonic high-water cache shared between swarm.Manager (TreeBudget polling)
// and internal/server (HTTP usage endpoints).
type UsageTracker struct {
	mu           sync.Mutex
	cache        map[string]usageCacheEntry
	tokenEpoch   atomic.Uint64
	tokenRing    []usageTokenChange
	convFlight   usageFlightGroup[lsclient.TokenUsage]
	reportFlight usageFlightGroup[UsageReport]
}

// NewUsageTracker constructs a fresh bounded UsageTracker.
func NewUsageTracker() *UsageTracker {
	return &UsageTracker{
		cache: make(map[string]usageCacheEntry),
	}
}

// CacheLen returns the current number of cached entries (reports + per-conv entries).
func (ut *UsageTracker) CacheLen() int {
	if ut == nil {
		return 0
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	return len(ut.cache)
}

// ExpireConvForTests forces convID's cached StepCount entry to expire immediately for deterministic tests.
func (ut *UsageTracker) ExpireConvForTests(convID string) {
	if ut == nil {
		return
	}
	key := "conv:" + convID
	ut.mu.Lock()
	if entry, ok := ut.cache[key]; ok {
		entry.expires = time.Now().Add(-1 * time.Second)
		ut.cache[key] = entry
	}
	ut.mu.Unlock()
}

// GetCachedReport returns a non-expired cached UsageReport for key.
func (ut *UsageTracker) GetCachedReport(key string) (UsageReport, bool) {
	if ut == nil {
		return UsageReport{}, false
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	hit, ok := ut.cache[key]
	if !ok || !hit.hasReport || time.Now().After(hit.expires) {
		return UsageReport{}, false
	}
	return hit.report, true
}

// PutCachedReport stores a UsageReport under key (15s TTL active, 10m TTL terminal).
func (ut *UsageTracker) PutCachedReport(key string, rep UsageReport, terminal bool) {
	if ut == nil {
		return
	}
	now := time.Now()
	ttl := 15 * time.Second
	if terminal {
		ttl = 10 * time.Minute
	}
	ut.mu.Lock()
	if ut.cache == nil {
		ut.cache = make(map[string]usageCacheEntry)
	}
	if _, exists := ut.cache[key]; !exists {
		ut.pruneCacheLocked(now)
	}
	ut.cache[key] = usageCacheEntry{hasReport: true, report: rep, expires: now.Add(ttl)}
	ut.mu.Unlock()
}

func isUsageTrajectoryIdle(traj lsclient.TrajectorySummary, hasTraj bool) bool {
	if !hasTraj || traj.StepCount == 0 || traj.NotFullyIdle {
		return false
	}
	st := strings.ToUpper(strings.TrimSpace(traj.Status))
	if st == "" || strings.Contains(st, "RUNNING") || strings.Contains(st, "PENDING") {
		return false
	}
	return true
}

func clampMonotonicTokenUsage(cur, hw lsclient.TokenUsage) lsclient.TokenUsage {
	if cur.InputTokens < hw.InputTokens {
		cur.InputTokens = hw.InputTokens
	}
	if cur.CacheReadTokens < hw.CacheReadTokens {
		cur.CacheReadTokens = hw.CacheReadTokens
	}
	if cur.CacheWriteTokens < hw.CacheWriteTokens {
		cur.CacheWriteTokens = hw.CacheWriteTokens
	}
	if cur.OutputTokens < hw.OutputTokens {
		cur.OutputTokens = hw.OutputTokens
	}
	if cur.ThinkingTokens < hw.ThinkingTokens {
		cur.ThinkingTokens = hw.ThinkingTokens
	}
	if cur.ModelCalls < hw.ModelCalls {
		cur.ModelCalls = hw.ModelCalls
	}
	return cur
}

// HighWater returns the monotonic high-water TokenUsage observed for convID.
func (ut *UsageTracker) HighWater(convID string) lsclient.TokenUsage {
	if ut == nil || convID == "" {
		return lsclient.TokenUsage{}
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	return ut.cache["conv:"+convID].highWater
}

func convTotalTokens(hw lsclient.TokenUsage) uint64 {
	var total uint64
	if hw.InputTokens > 0 {
		total += uint64(hw.InputTokens)
	}
	if hw.OutputTokens > 0 {
		total += uint64(hw.OutputTokens)
	}
	return total
}

// TokenEpoch returns the monotonically increasing epoch incremented whenever any
// conversation's tracked InputTokens + OutputTokens high-water mark increases.
func (ut *UsageTracker) TokenEpoch() uint64 {
	if ut == nil {
		return 0
	}
	return ut.tokenEpoch.Load()
}

func (ut *UsageTracker) recordHighWaterChangeLocked(convID string, oldHW, newHW lsclient.TokenUsage) {
	newTotal := convTotalTokens(newHW)
	if newTotal <= convTotalTokens(oldHW) {
		return
	}
	if len(ut.tokenRing) < usageChangeLogCap {
		ut.tokenRing = make([]usageTokenChange, usageChangeLogCap)
	}
	nextEpoch := ut.tokenEpoch.Load() + 1
	ut.tokenRing[int((nextEpoch-1)%usageChangeLogCap)] = usageTokenChange{
		epoch:  nextEpoch,
		convID: convID,
		total:  newTotal,
	}
	ut.tokenEpoch.Store(nextEpoch)
}

// ChangesSince returns incremental high-water token updates recorded strictly
// after sinceEpoch. Returns ok=false if the bounded ring wrapped and a full resync is needed.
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
	n := int(cur - sinceEpoch)
	out := make([]usageTokenChange, 0, n)
	for seq := sinceEpoch + 1; seq <= cur; seq++ {
		out = append(out, ut.tokenRing[int((seq-1)%usageChangeLogCap)])
	}
	return out, cur, true
}

// TokensForConvsWithEpoch returns per-conversation high-water totals for convIDs
// atomically paired with the matching TokenEpoch.
func (ut *UsageTracker) TokensForConvsWithEpoch(convIDs []string) (map[string]uint64, uint64) {
	out := make(map[string]uint64, len(convIDs))
	if ut == nil {
		return out, 0
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	for _, cid := range convIDs {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			continue
		}
		if _, exists := out[cid]; exists {
			continue
		}
		out[cid] = convTotalTokens(ut.cache["conv:"+cid].highWater)
	}
	return out, ut.tokenEpoch.Load()
}

// TotalTokensForConvs returns the deduplicated sum of monotonic InputTokens + OutputTokens
// across convIDs (used by TreeBudget accounting).
func (ut *UsageTracker) TotalTokensForConvs(convIDs []string) uint64 {
	if ut == nil || len(convIDs) == 0 {
		return 0
	}
	seen := make(map[string]struct{}, len(convIDs))
	var total uint64
	ut.mu.Lock()
	defer ut.mu.Unlock()
	for _, cid := range convIDs {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			continue
		}
		if _, dup := seen[cid]; dup {
			continue
		}
		seen[cid] = struct{}{}
		total += convTotalTokens(ut.cache["conv:"+cid].highWater)
	}
	return total
}

// ApplyMonotonicUsage clamps u against convID's stored highWater mark, persists
// the new high-water mark, and returns the monotonically non-decreasing result.
func (ut *UsageTracker) ApplyMonotonicUsage(convID string, u lsclient.TokenUsage) lsclient.TokenUsage {
	if ut == nil || convID == "" {
		return u
	}
	now := time.Now()
	key := "conv:" + convID
	ut.mu.Lock()
	defer ut.mu.Unlock()
	if ut.cache == nil {
		ut.cache = make(map[string]usageCacheEntry)
	}
	entry, exists := ut.cache[key]
	oldHW := entry.highWater
	clamped := clampMonotonicTokenUsage(u, oldHW)
	entry.highWater = clamped
	if entry.expires.IsZero() {
		entry.expires = now.Add(30 * time.Minute)
	}
	if !exists {
		ut.pruneCacheLocked(now)
	}
	ut.cache[key] = entry
	ut.recordHighWaterChangeLocked(convID, oldHW, clamped)
	return clamped
}

// RecordExternalUsage records externally reported usage (e.g. remote Comlink
// host_heartbeat/work_report TokenUsage deltas) into convID's monotonic high-water tracker.
func (ut *UsageTracker) RecordExternalUsage(convID string, u lsclient.TokenUsage) lsclient.TokenUsage {
	return ut.ApplyMonotonicUsage(convID, u)
}

// GetConvUsageByStep looks up a cached idle conversation's TokenUsage if StepCount matches and entry is unexpired.
func (ut *UsageTracker) GetConvUsageByStep(convID string, stepCount uint32) (lsclient.TokenUsage, bool) {
	if ut == nil || stepCount == 0 {
		return lsclient.TokenUsage{}, false
	}
	ut.mu.Lock()
	defer ut.mu.Unlock()
	if ut.cache == nil {
		return lsclient.TokenUsage{}, false
	}
	key := "conv:" + convID
	hit, ok := ut.cache[key]
	if !ok || !hit.hasConv || hit.convStepCount != stepCount {
		return lsclient.TokenUsage{}, false
	}
	if time.Now().After(hit.expires) {
		hit.hasConv = false
		hit.convStepCount = 0
		hit.convUsage = lsclient.TokenUsage{}
		if hit.highWater == (lsclient.TokenUsage{}) {
			delete(ut.cache, key)
		} else {
			ut.cache[key] = hit
		}
		return lsclient.TokenUsage{}, false
	}
	return hit.convUsage, true
}

// PutConvUsageByStep stores a monotonically clamped TokenUsage snapshot keyed by (convID, stepCount).
func (ut *UsageTracker) PutConvUsageByStep(convID string, stepCount uint32, u lsclient.TokenUsage) {
	if ut == nil || stepCount == 0 {
		return
	}
	now := time.Now()
	key := "conv:" + convID
	ut.mu.Lock()
	if ut.cache == nil {
		ut.cache = make(map[string]usageCacheEntry)
	}
	entry, exists := ut.cache[key]
	oldHW := entry.highWater
	clamped := clampMonotonicTokenUsage(u, oldHW)
	entry.hasConv = true
	entry.convStepCount = stepCount
	entry.convUsage = clamped
	entry.highWater = clamped
	entry.expires = now.Add(30 * time.Minute)
	if !exists {
		ut.pruneCacheLocked(now)
	}
	ut.cache[key] = entry
	ut.recordHighWaterChangeLocked(convID, oldHW, clamped)
	ut.mu.Unlock()
}

func (ut *UsageTracker) pruneCacheLocked(now time.Time) {
	if len(ut.cache) < MaxUsageCacheEntries {
		return
	}
	for k, v := range ut.cache {
		if now.After(v.expires) {
			delete(ut.cache, k)
		}
	}
	if len(ut.cache) < MaxUsageCacheEntries {
		return
	}
	need := len(ut.cache) - MaxUsageCacheEntries + 1
	if need == 1 {
		oldestKey := ""
		var oldestExp time.Time
		oldestIsReport := true
		for k, v := range ut.cache {
			if oldestKey == "" || (!v.hasReport && oldestIsReport) || (v.hasReport == oldestIsReport && v.expires.Before(oldestExp)) {
				oldestKey = k
				oldestExp = v.expires
				oldestIsReport = v.hasReport
			}
		}
		if oldestKey != "" {
			delete(ut.cache, oldestKey)
		}
		return
	}
	type evictCand struct {
		key       string
		expires   time.Time
		hasReport bool
	}
	cands := make([]evictCand, 0, len(ut.cache))
	for k, v := range ut.cache {
		cands = append(cands, evictCand{key: k, expires: v.expires, hasReport: v.hasReport})
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].hasReport != cands[j].hasReport {
			return !cands[i].hasReport
		}
		return cands[i].expires.Before(cands[j].expires)
	})
	for i := 0; i < need && i < len(cands); i++ {
		delete(ut.cache, cands[i].key)
	}
}

func (ut *UsageTracker) getConvsUsageByStepBatch(cids []string, allTrajs map[string]lsclient.TrajectorySummary) (hits map[int]lsclient.TokenUsage, idleStep map[int]uint32) {
	if ut == nil || len(cids) == 0 || len(allTrajs) == 0 {
		return nil, nil
	}
	now := time.Now()
	ut.mu.Lock()
	defer ut.mu.Unlock()
	for i, cid := range cids {
		traj, hasTraj := allTrajs[cid]
		if !isUsageTrajectoryIdle(traj, hasTraj) {
			continue
		}
		if idleStep == nil {
			idleStep = make(map[int]uint32)
		}
		idleStep[i] = traj.StepCount
		if ut.cache == nil {
			continue
		}
		key := "conv:" + cid
		hit, ok := ut.cache[key]
		if !ok || !hit.hasConv || hit.convStepCount != traj.StepCount {
			continue
		}
		if now.After(hit.expires) {
			hit.hasConv = false
			hit.convStepCount = 0
			hit.convUsage = lsclient.TokenUsage{}
			if hit.highWater == (lsclient.TokenUsage{}) {
				delete(ut.cache, key)
			} else {
				ut.cache[key] = hit
			}
			continue
		}
		if hits == nil {
			hits = make(map[int]lsclient.TokenUsage)
		}
		hits[i] = hit.convUsage
	}
	return hits, idleStep
}

// AggregateCached returns a cached report if fresh, otherwise coalesces concurrent
// polls for cacheKey via singleflight and caches the aggregated report.
func (ut *UsageTracker) AggregateCached(ctx context.Context, ls lsclient.API, cacheKey string, terminal bool, seeds map[string]string) UsageReport {
	if ut == nil {
		return NewUsageTracker().Aggregate(ctx, ls, seeds)
	}
	if rep, hit := ut.GetCachedReport(cacheKey); hit {
		return rep
	}
	if cacheKey == "" {
		return ut.Aggregate(ctx, ls, seeds)
	}
	rep, err := ut.reportFlight.do(ctx, cacheKey, func(fctx context.Context) (UsageReport, error) {
		if hitRep, hit := ut.GetCachedReport(cacheKey); hit {
			return hitRep, nil
		}
		r := ut.Aggregate(fctx, ls, seeds)
		ut.PutCachedReport(cacheKey, r, terminal)
		return r, nil
	})
	if err != nil {
		return UsageReport{Partial: true, UpdatedAtUTC: time.Now().UTC()}
	}
	return rep
}

// Aggregate discovers transitive subagent conversations (up to 12 passes),
// fetches per-conversation token usage with 24 bounded workers + singleflight
// deduplication, enforces monotonic high-water marks, and returns an aggregated UsageReport.
func (ut *UsageTracker) Aggregate(ctx context.Context, ls lsclient.API, seeds map[string]string) UsageReport {
	if ut == nil {
		ut = NewUsageTracker()
	}
	rep := UsageReport{
		UpdatedAtUTC: time.Now().UTC(),
	}
	if len(seeds) == 0 || ls == nil {
		return rep
	}
	provider, ok := ls.(lsclient.TokenUsageProvider)
	if !ok {
		return rep
	}

	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	convToLabel := make(map[string]string, len(seeds))
	seedSet := make(map[string]struct{}, len(seeds))
	for cid, lbl := range seeds {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			continue
		}
		convToLabel[cid] = lbl
		seedSet[cid] = struct{}{}
	}
	if len(convToLabel) == 0 {
		return rep
	}

	var allTrajs map[string]lsclient.TrajectorySummary
	if fetched, err := ls.GetAllCascadeTrajectories(qCtx); err == nil && len(fetched) > 0 {
		allTrajs = fetched
		for pass := 0; pass < UsageTransitivePasses; pass++ {
			added := 0
			for cid, traj := range allTrajs {
				if _, seen := convToLabel[cid]; seen {
					continue
				}
				if lbl, ok := convToLabel[traj.ParentConversationID]; ok {
					convToLabel[cid] = lbl
					added++
					continue
				}
				if lbl, ok := convToLabel[traj.RootConversationID]; ok {
					convToLabel[cid] = lbl
					added++
				}
			}
			if added == 0 {
				break
			}
		}
	}

	rep.DirectSeedCount, rep.TransitiveSubagentCount, rep.EffectiveMaxDepth, rep.EffectiveMaxWidth, rep.EffectiveMaxBranching =
		computeUsageTopology(seedSet, convToLabel, allTrajs)

	type convResult struct {
		label string
		usage lsclient.TokenUsage
		err   error
	}
	cids := make([]string, 0, len(convToLabel))
	for cid := range convToLabel {
		cids = append(cids, cid)
	}
	results := make([]convResult, len(cids))

	sem := make(chan struct{}, UsageFetchWorkers)
	var wg sync.WaitGroup
	stepHits, idleSteps := ut.getConvsUsageByStepBatch(cids, allTrajs)
	for i, cid := range cids {
		label := convToLabel[cid]
		if cached, ok := stepHits[i]; ok {
			results[i] = convResult{label: label, usage: cached}
			continue
		}
		stepCount, idle := idleSteps[i]
		wg.Add(1)
		go func(idx int, convID, lbl string, steps uint32, cacheable bool) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			clamped, err := ut.convFlight.do(qCtx, convID, func(fctx context.Context) (lsclient.TokenUsage, error) {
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
				results[idx] = convResult{label: lbl, err: err}
				return
			}
			results[idx] = convResult{label: lbl, usage: clamped}
		}(i, cid, label, stepCount, idle)
	}
	wg.Wait()

	byLabel := make(map[string]*UsageBreakdownRow)
	for _, res := range results {
		if res.err != nil {
			rep.Partial = true
			continue
		}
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
	sort.Slice(rep.Breakdown, func(i, j int) bool {
		ti := rep.Breakdown[i].InputTokens + rep.Breakdown[i].OutputTokens
		tj := rep.Breakdown[j].InputTokens + rep.Breakdown[j].OutputTokens
		if ti != tj {
			return ti > tj
		}
		return rep.Breakdown[i].Label < rep.Breakdown[j].Label
	})
	return rep
}

// computeUsageTopology derives effective transitive conversation depth, max level width,
// max direct branching, direct seed count, and transitive subagent count from the already-fetched
// allTrajs map without issuing additional LS RPCs.
func computeUsageTopology(
	seedSet map[string]struct{},
	convToLabel map[string]string,
	allTrajs map[string]lsclient.TrajectorySummary,
) (directSeeds, transitiveSubagents, maxDepth, maxWidth, maxBranching int) {
	directSeeds = len(seedSet)
	if directSeeds == 0 {
		return 0, 0, 0, 0, 0
	}
	if len(convToLabel) > directSeeds {
		transitiveSubagents = len(convToLabel) - directSeeds
	}
	if len(allTrajs) == 0 || transitiveSubagents == 0 {
		return directSeeds, transitiveSubagents, 0, directSeeds, 0
	}

	depth := make(map[string]int, len(convToLabel))
	queue := make([]string, 0, len(convToLabel))
	for cid := range seedSet {
		depth[cid] = 0
		queue = append(queue, cid)
	}

	nonSeeds := make([]string, 0, transitiveSubagents)
	for cid := range convToLabel {
		if _, isSeed := seedSet[cid]; !isSeed {
			nonSeeds = append(nonSeeds, cid)
		}
	}
	sort.Strings(nonSeeds)

	primaryParent := make(map[string]string, len(nonSeeds))
	rootFallback := make(map[string]string, len(nonSeeds))
	primaryChildren := make(map[string][]string, len(convToLabel))

	for _, cid := range nonSeeds {
		traj, ok := allTrajs[cid]
		if !ok {
			continue
		}
		if p := strings.TrimSpace(traj.ParentConversationID); p != "" && p != cid {
			if _, inGraph := convToLabel[p]; inGraph {
				primaryParent[cid] = p
				primaryChildren[p] = append(primaryChildren[p], cid)
			}
		}
		if r := strings.TrimSpace(traj.RootConversationID); r != "" && r != cid {
			if _, inGraph := convToLabel[r]; inGraph {
				rootFallback[cid] = r
			}
		}
	}

	effectiveParent := make(map[string]string, len(nonSeeds))
	drainPrimaryBFS := func() {
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			curDepth := depth[cur]
			for _, child := range primaryChildren[cur] {
				if _, seen := depth[child]; seen {
					continue
				}
				depth[child] = curDepth + 1
				effectiveParent[child] = cur
				queue = append(queue, child)
			}
		}
	}

	// Phase 1: resolve all nodes reachable strictly via ParentConversationID from seeds.
	drainPrimaryBFS()

	tryRootFallback := func(cid string) bool {
		r, hasRoot := rootFallback[cid]
		if !hasRoot {
			return false
		}
		rd, rootResolved := depth[r]
		if !rootResolved {
			return false
		}
		depth[cid] = rd + 1
		effectiveParent[cid] = r
		queue = append(queue, cid)
		drainPrimaryBFS()
		return true
	}

	// Phase 2: resolve remaining nodes via RootConversationID fallback (first nodes without
	// a valid primary parent, then deterministic cycle-breaking in sorted order), propagating
	// primary-edge BFS after each fallback resolution so no node is ever poisoned.
	for len(depth) < len(convToLabel) {
		progressed := false
		for _, cid := range nonSeeds {
			if _, resolved := depth[cid]; resolved {
				continue
			}
			if _, hasPrimary := primaryParent[cid]; hasPrimary {
				continue
			}
			if tryRootFallback(cid) {
				progressed = true
			}
		}
		if progressed {
			continue
		}

		brokeCycle := false
		for _, cid := range nonSeeds {
			if _, resolved := depth[cid]; resolved {
				continue
			}
			if tryRootFallback(cid) {
				brokeCycle = true
				break
			}
		}
		if !brokeCycle {
			break
		}
	}

	levelCounts := make(map[int]int)
	for _, d := range depth {
		levelCounts[d]++
		if d > maxDepth {
			maxDepth = d
		}
	}
	for _, w := range levelCounts {
		if w > maxWidth {
			maxWidth = w
		}
	}

	childCounts := make(map[string]int)
	for _, parent := range effectiveParent {
		childCounts[parent]++
		if childCounts[parent] > maxBranching {
			maxBranching = childCounts[parent]
		}
	}

	return directSeeds, transitiveSubagents, maxDepth, maxWidth, maxBranching
}
