package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

const (
	maxConvMetaCacheEntries  = 1024
	convMetaActiveTTL        = 5 * time.Second
	convMetaTerminalTTL      = 10 * time.Minute
	convMetaNegativeTTL      = 30 * time.Second
	convMetaSummaryKeyPrefix = "summary:"
)

type (
	convMetaResult struct {
		Snapshot               *lsclient.TrajectorySnapshot
		SummaryOnly, Truncated bool
	}
	convMetaEntry struct {
		result                convMetaResult
		err                   error
		expiresAt, lastAccess time.Time
	}
	convMetaFlight struct {
		done chan struct{}
		res  convMetaResult
		err  error
	}
	convMetaCache struct {
		mu         sync.Mutex
		entries    map[string]*convMetaEntry
		inflight   map[string]*convMetaFlight
		maxEntries int
		now        func() time.Time
		bgWG       sync.WaitGroup
	}
)

func newConvMetaCache() *convMetaCache {
	return &convMetaCache{entries: make(map[string]*convMetaEntry), inflight: make(map[string]*convMetaFlight), maxEntries: maxConvMetaCacheEntries, now: time.Now}
}

func (c *convMetaCache) waitBGForTests() {
	if c != nil {
		c.bgWG.Wait()
	}
}

func isSummaryOnlyRequest(r *http.Request) bool {
	return r != nil && r.URL != nil && queryBool(r.URL.Query(), "summary_only", "summaryOnly")
}

func isTerminalStatus(status string) bool {
	return status == swarm.SwarmStatusCompleted || status == swarm.SwarmStatusCancelled || status == swarm.SwarmStatusPruned
}

func (c *convMetaCache) getOrFetch(ctx context.Context, convID string, isTerminal func() bool, fetch func(context.Context) (convMetaResult, error)) (convMetaResult, error) {
	return c.getOrFetchKey(ctx, convID, "", false, isTerminal, fetch)
}

func (c *convMetaCache) getOrFetchWithOptions(ctx context.Context, convID string, summaryOnly bool, isTerminal func() bool, fetch func(context.Context) (convMetaResult, error)) (convMetaResult, error) {
	trimmed := strings.TrimSpace(convID)
	if trimmed == "" {
		return convMetaResult{}, errors.New("conversationId is required")
	}
	if !summaryOnly {
		return c.getOrFetchKey(ctx, trimmed, "", true, isTerminal, fetch)
	}
	return c.getOrFetchKey(ctx, convMetaSummaryKeyPrefix+trimmed, trimmed, true, isTerminal, fetch)
}

func (c *convMetaCache) runFetch(ctx context.Context, cacheKey string, isSWR bool, isTerminal func() bool, fetch func(context.Context) (convMetaResult, error), f *convMetaFlight) (r convMetaResult, ferr error) {
	defer func() {
		if p := recover(); p != nil {
			ferr = fmt.Errorf("conv metadata singleflight panic: %v", p)
		}
		if ferr == nil && r.Snapshot == nil {
			ferr = errors.New("conv metadata fetch returned nil snapshot")
		}
		doneAt := c.now()
		var entry *convMetaEntry
		if ferr == nil {
			ttl := convMetaActiveTTL
			if isTerminal != nil && isTerminal() {
				ttl = convMetaTerminalTTL
			}
			entry = &convMetaEntry{result: r, expiresAt: doneAt.Add(ttl), lastAccess: doneAt}
		} else if !isSWR && !(ctx.Err() != nil && (errors.Is(ferr, context.Canceled) || errors.Is(ferr, context.DeadlineExceeded))) {
			entry = &convMetaEntry{err: ferr, expiresAt: doneAt.Add(convMetaNegativeTTL), lastAccess: doneAt}
		}
		c.mu.Lock()
		if entry != nil {
			c.putLocked(cacheKey, entry, doneAt)
		} else if isSWR && ferr != nil {
			if cur, ok := c.entries[cacheKey]; ok && cur.err == nil && cur.result.Snapshot != nil {
				cur.expiresAt, cur.lastAccess = doneAt.Add(convMetaActiveTTL), doneAt
			}
		}
		f.res, f.err = r, ferr
		delete(c.inflight, cacheKey)
		close(f.done)
		c.mu.Unlock()
	}()
	return fetch(ctx)
}

func (c *convMetaCache) getOrFetchKey(ctx context.Context, cacheKey, fullFallbackKey string, allowSWR bool, isTerminal func() bool, fetch func(context.Context) (convMetaResult, error)) (convMetaResult, error) {
	if err := ctx.Err(); err != nil {
		return convMetaResult{}, err
	}
	if strings.TrimSpace(cacheKey) == "" {
		return convMetaResult{}, errors.New("cache key is required")
	}
	for {
		now := c.now()
		c.mu.Lock()
		if c.entries == nil {
			c.entries = make(map[string]*convMetaEntry)
		}
		if c.inflight == nil {
			c.inflight = make(map[string]*convMetaFlight)
		}
		if e, ok := c.entries[cacheKey]; ok {
			if now.Before(e.expiresAt) {
				e.lastAccess = now
				res, err := e.result, e.err
				c.mu.Unlock()
				return res, err
			}
			if allowSWR && e.err == nil && e.result.Snapshot != nil {
				e.lastAccess = now
				staleRes := e.result
				if _, active := c.inflight[cacheKey]; !active {
					f := &convMetaFlight{done: make(chan struct{})}
					c.inflight[cacheKey] = f
					c.bgWG.Add(1)
					c.mu.Unlock()
					go func() {
						defer c.bgWG.Done()
						bgCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
						defer cancel()
						_, _ = c.runFetch(bgCtx, cacheKey, true, isTerminal, fetch, f)
					}()
					return staleRes, nil
				}
				c.mu.Unlock()
				return staleRes, nil
			}
			delete(c.entries, cacheKey)
		}
		if fullFallbackKey != "" {
			if fe, ok := c.entries[fullFallbackKey]; ok && now.Before(fe.expiresAt) && fe.err == nil && fe.result.Snapshot != nil {
				fe.lastAccess = now
				proj := convMetaResult{Snapshot: lightweightSnapshot(fullFallbackKey, fe.result.Snapshot), SummaryOnly: true, Truncated: fe.result.Truncated}
				c.mu.Unlock()
				return proj, nil
			}
		}
		if f, ok := c.inflight[cacheKey]; ok {
			c.mu.Unlock()
			select {
			case <-f.done:
				if f.err != nil && (errors.Is(f.err, context.Canceled) || errors.Is(f.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return f.res, f.err
			case <-ctx.Done():
				return convMetaResult{}, ctx.Err()
			}
		}
		f := &convMetaFlight{done: make(chan struct{})}
		c.inflight[cacheKey] = f
		c.mu.Unlock()
		return c.runFetch(ctx, cacheKey, false, isTerminal, fetch, f)
	}
}

func (c *convMetaCache) putLocked(convID string, entry *convMetaEntry, now time.Time) {
	limit := cmp.Or(c.maxEntries, maxConvMetaCacheEntries)
	if _, exists := c.entries[convID]; !exists && len(c.entries) >= limit {
		for k, e := range c.entries {
			if !now.Before(e.expiresAt) {
				delete(c.entries, k)
			}
		}
		for len(c.entries) >= limit {
			var oldestKey string
			var oldestTime time.Time
			for k, e := range c.entries {
				if oldestKey == "" || e.lastAccess.Before(oldestTime) {
					oldestKey, oldestTime = k, e.lastAccess
				}
			}
			if oldestKey == "" {
				break
			}
			delete(c.entries, oldestKey)
		}
	}
	c.entries[convID] = entry
}

func (s *Server) convMetadataCache() *convMetaCache {
	s.convMetaOnce.Do(func() { s.convMeta = newConvMetaCache() })
	return s.convMeta
}

func (s *Server) isTerminalSwarmConv(convID string) bool {
	if s == nil || s.cfg.Swarms == nil || strings.TrimSpace(convID) == "" {
		return false
	}
	if snap, _, ok := s.cfg.Swarms.ResolveByConversation(convID); ok && snap != nil {
		return isTerminalStatus(snap.Status)
	}
	for _, sum := range s.cfg.Swarms.ListSwarmSummaries() {
		if sum.Status != swarm.SwarmStatusPruned {
			continue
		}
		if sum.CoordinatorConvID == convID {
			return true
		}
		if sw, ok := s.cfg.Swarms.GetSwarm(sum.SwarmID); ok && sw != nil {
			for _, mem := range sw.Members {
				if mem != nil && mem.ConversationID == convID {
					return true
				}
			}
		}
	}
	return false
}

func clampStepCount(n uint32) int32 { return int32(min(n, uint32(math.MaxInt32))) }

func buildLightSnap(convID, cid, trajID, status string, steps int32, wait []lsclient.WaitingStep) *lsclient.TrajectorySnapshot {
	return &lsclient.TrajectorySnapshot{
		CascadeID: firstNonEmpty(cid, convID), TrajectoryID: trajID, Status: status,
		StepCount: max(steps, int32(0)), WaitingSteps: slices.Clone(wait),
	}
}

func lightweightSnapshot(convID string, snap *lsclient.TrajectorySnapshot) *lsclient.TrajectorySnapshot {
	if snap == nil {
		return &lsclient.TrajectorySnapshot{CascadeID: convID}
	}
	return buildLightSnap(convID, snap.CascadeID, snap.TrajectoryID, snap.Status, snap.StepCount, snap.WaitingSteps)
}

func snapshotFromSummary(convID string, sum lsclient.TrajectorySummary) *lsclient.TrajectorySnapshot {
	return buildLightSnap(convID, sum.CascadeID, sum.TrajectoryID, sum.Status, clampStepCount(sum.StepCount), sum.WaitingSteps)
}

func isConvMetaRecoverableErr(err error) bool {
	if errors.Is(err, lsclient.ErrResponseTooLarge) {
		return true
	}
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var synErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	var invErr *json.InvalidUnmarshalError
	if errors.As(err, &synErr) || errors.As(err, &typeErr) || errors.As(err, &invErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	lo := strings.ToLower(err.Error())
	return (strings.Contains(lo, "decode ") && strings.Contains(lo, "response")) ||
		containsAnyFold(lo, "json:", "unmarshal", "unexpected end of", "invalid character", "unexpected eof")
}

func (s *Server) swarmConvSummaryFallback(convID string, truncated bool) (convMetaResult, bool) {
	if s == nil || s.cfg.Swarms == nil || strings.TrimSpace(convID) == "" {
		return convMetaResult{}, false
	}
	snap, memberName, ok := s.cfg.Swarms.ResolveByConversation(convID)
	if !ok || snap == nil {
		return convMetaResult{}, false
	}
	status := "CASCADE_RUN_STATUS_RUNNING"
	if m := snap.Members[memberName]; isTerminalStatus(snap.Status) || (m != nil && (m.State == swarm.MemberStateWaiting || m.State == swarm.MemberStateKilled)) {
		status = "CASCADE_RUN_STATUS_IDLE"
	}
	return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: convID, Status: status}, SummaryOnly: true, Truncated: truncated}, true
}

func (s *Server) getConvMetadata(ctx context.Context, convID string, summaryOnly bool) (convMetaResult, error) {
	return s.convMetadataCache().getOrFetchWithOptions(
		ctx, convID, summaryOnly,
		func() bool { return s.isTerminalSwarmConv(convID) },
		func(fctx context.Context) (convMetaResult, error) {
			return s.fetchConvMetadataMode(fctx, convID, summaryOnly)
		},
	)
}

func (s *Server) fetchConvMetadataMode(ctx context.Context, convID string, summaryOnly bool) (convMetaResult, error) {
	if s == nil || s.cfg.LS == nil {
		return convMetaResult{}, errors.New("language server unavailable")
	}
	var origErr error
	if !summaryOnly {
		snap, err := s.cfg.LS.GetCascadeTrajectory(ctx, convID)
		if err == nil && snap != nil {
			if strings.TrimSpace(snap.CascadeID) == "" || snap.StepCount < 0 {
				cp := *snap
				cp.CascadeID, cp.StepCount = firstNonEmpty(cp.CascadeID, convID), max(cp.StepCount, int32(0))
				snap = &cp
			}
			return convMetaResult{Snapshot: snap}, nil
		}
		if err != nil && !isConvMetaRecoverableErr(err) {
			return convMetaResult{}, err
		}
		origErr = err
	}
	truncated := origErr != nil
	trajs, sumErr := s.cfg.LS.GetAllCascadeTrajectories(ctx)
	if sumErr == nil && trajs != nil {
		if sum, ok := trajs[convID]; ok {
			return convMetaResult{Snapshot: snapshotFromSummary(convID, sum), SummaryOnly: true, Truncated: truncated}, nil
		}
	}
	if sumErr == nil || !summaryOnly || isConvMetaRecoverableErr(sumErr) {
		if fb, ok := s.swarmConvSummaryFallback(convID, truncated || (summaryOnly && sumErr != nil)); ok {
			return fb, nil
		}
	}
	if summaryOnly {
		if sumErr != nil {
			return convMetaResult{}, sumErr
		}
		return convMetaResult{}, fmt.Errorf("conversation %s missing from trajectory summaries", convID)
	}
	if origErr == nil {
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: convID}, SummaryOnly: true}, nil
	}
	if sumErr != nil {
		return convMetaResult{}, fmt.Errorf("%w (summary fallback failed: %v)", origErr, sumErr)
	}
	return convMetaResult{}, fmt.Errorf("%w: conversation %s missing from trajectory summaries", origErr, convID)
}
