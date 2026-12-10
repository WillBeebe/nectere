package server

import (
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
	maxConvMetaCacheEntries   = 1024
	convMetaActiveTTL         = 5 * time.Second
	convMetaTerminalTTL       = 10 * time.Minute
	convMetaNegativeTTL       = 30 * time.Second
	convMetaSummaryKeyPrefix  = "summary:"
)

type convMetaResult struct {
	Snapshot    *lsclient.TrajectorySnapshot
	SummaryOnly bool
	Truncated   bool
}

type convMetaEntry struct {
	result     convMetaResult
	err        error
	expiresAt  time.Time
	lastAccess time.Time
}

type convMetaFlight struct {
	done chan struct{}
	res  convMetaResult
	err  error
}

type convMetaCache struct {
	mu         sync.Mutex
	entries    map[string]*convMetaEntry
	inflight   map[string]*convMetaFlight
	maxEntries int
	now        func() time.Time
}

func newConvMetaCache() *convMetaCache {
	return &convMetaCache{
		entries:    make(map[string]*convMetaEntry),
		inflight:   make(map[string]*convMetaFlight),
		maxEntries: maxConvMetaCacheEntries,
		now:        time.Now,
	}
}

func summaryMetaCacheKey(convID string) string {
	return convMetaSummaryKeyPrefix + convID
}

// isSummaryOnlyRequest parses ?summary_only=true (or 1/yes) and camelCase
// ?summaryOnly=true for callers requesting lightweight metadata handling.
func isSummaryOnlyRequest(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	q := r.URL.Query()
	for _, key := range []string{"summary_only", "summaryOnly"} {
		val := strings.ToLower(strings.TrimSpace(q.Get(key)))
		switch val {
		case "1", "true", "yes":
			return true
		}
	}
	return false
}

func (c *convMetaCache) getOrFetch(
	ctx context.Context,
	convID string,
	isTerminal func() bool,
	fetch func(context.Context) (convMetaResult, error),
) (convMetaResult, error) {
	return c.getOrFetchKey(ctx, convID, "", isTerminal, fetch)
}

func (c *convMetaCache) getOrFetchWithOptions(
	ctx context.Context,
	convID string,
	summaryOnly bool,
	isTerminal func() bool,
	fetch func(context.Context) (convMetaResult, error),
) (convMetaResult, error) {
	trimmed := strings.TrimSpace(convID)
	if trimmed == "" {
		return convMetaResult{}, errors.New("conversationId is required")
	}
	if !summaryOnly {
		return c.getOrFetchKey(ctx, trimmed, "", isTerminal, fetch)
	}
	return c.getOrFetchKey(ctx, summaryMetaCacheKey(trimmed), trimmed, isTerminal, fetch)
}

func (c *convMetaCache) getOrFetchKey(
	ctx context.Context,
	cacheKey string,
	fullFallbackKey string,
	isTerminal func() bool,
	fetch func(context.Context) (convMetaResult, error),
) (convMetaResult, error) {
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
			delete(c.entries, cacheKey)
		}
		// Summary-only fast path: if a fresh full entry is already cached, project a
		// lightweight summary copy without issuing an extra LS RPC.
		if fullFallbackKey != "" {
			if fe, ok := c.entries[fullFallbackKey]; ok {
				if now.Before(fe.expiresAt) && fe.err == nil && fe.result.Snapshot != nil {
					fe.lastAccess = now
					proj := convMetaResult{
						Snapshot:    lightweightSnapshot(fullFallbackKey, fe.result.Snapshot),
						SummaryOnly: true,
						Truncated:   fe.result.Truncated,
					}
					c.mu.Unlock()
					return proj, nil
				}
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

		res, err := func() (r convMetaResult, ferr error) {
			defer func() {
				if p := recover(); p != nil {
					ferr = fmt.Errorf("conv metadata singleflight panic: %v", p)
				}
				if ferr == nil && r.Snapshot == nil {
					ferr = errors.New("conv metadata fetch returned nil snapshot")
				}
				doneAt := c.now()
				var entry *convMetaEntry
				if ferr != nil {
					if !(ctx.Err() != nil && (errors.Is(ferr, context.Canceled) || errors.Is(ferr, context.DeadlineExceeded))) {
						entry = &convMetaEntry{
							err:        ferr,
							expiresAt:  doneAt.Add(convMetaNegativeTTL),
							lastAccess: doneAt,
						}
					}
				} else {
					ttl := convMetaActiveTTL
					if isTerminal != nil && isTerminal() {
						ttl = convMetaTerminalTTL
					}
					entry = &convMetaEntry{
						result:     r,
						expiresAt:  doneAt.Add(ttl),
						lastAccess: doneAt,
					}
				}

				c.mu.Lock()
				if entry != nil {
					c.putLocked(cacheKey, entry, doneAt)
				}
				f.res = r
				f.err = ferr
				delete(c.inflight, cacheKey)
				close(f.done)
				c.mu.Unlock()
			}()
			return fetch(ctx)
		}()
		return res, err
	}
}

func (c *convMetaCache) putLocked(convID string, entry *convMetaEntry, now time.Time) {
	maxEntries := c.maxEntries
	if maxEntries <= 0 {
		maxEntries = maxConvMetaCacheEntries
	}
	if _, exists := c.entries[convID]; !exists && len(c.entries) >= maxEntries {
		for k, e := range c.entries {
			if !now.Before(e.expiresAt) {
				delete(c.entries, k)
			}
		}
		for len(c.entries) >= maxEntries {
			var oldestKey string
			var oldestTime time.Time
			first := true
			for k, e := range c.entries {
				if first || e.lastAccess.Before(oldestTime) {
					oldestKey = k
					oldestTime = e.lastAccess
					first = false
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
	s.convMetaOnce.Do(func() {
		s.convMeta = newConvMetaCache()
	})
	return s.convMeta
}

func (s *Server) isTerminalSwarmConv(convID string) bool {
	if s == nil || s.cfg.Swarms == nil {
		return false
	}
	snap, _, ok := s.cfg.Swarms.ResolveByConversation(convID)
	if !ok || snap == nil {
		return false
	}
	return snap.Status == swarm.SwarmStatusCompleted || snap.Status == swarm.SwarmStatusCancelled
}

func clampStepCount(n uint32) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(n)
}

func lightweightSnapshot(convID string, snap *lsclient.TrajectorySnapshot) *lsclient.TrajectorySnapshot {
	if snap == nil {
		return &lsclient.TrajectorySnapshot{CascadeID: convID}
	}
	cid := strings.TrimSpace(snap.CascadeID)
	if cid == "" {
		cid = convID
	}
	steps := snap.StepCount
	if steps < 0 {
		steps = 0
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID:    cid,
		TrajectoryID: snap.TrajectoryID,
		Status:       snap.Status,
		StepCount:    steps,
		WaitingSteps: slices.Clone(snap.WaitingSteps),
	}
}

func snapshotFromSummary(convID string, sum lsclient.TrajectorySummary) *lsclient.TrajectorySnapshot {
	cid := strings.TrimSpace(sum.CascadeID)
	if cid == "" {
		cid = convID
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID:    cid,
		TrajectoryID: sum.TrajectoryID,
		Status:       sum.Status,
		StepCount:    clampStepCount(sum.StepCount),
		WaitingSteps: slices.Clone(sum.WaitingSteps),
	}
}

func isConvMetaDecodeError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var synErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	var invErr *json.InvalidUnmarshalError
	if errors.As(err, &synErr) || errors.As(err, &typeErr) || errors.As(err, &invErr) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	lo := strings.ToLower(err.Error())
	return (strings.Contains(lo, "decode ") && strings.Contains(lo, "response")) ||
		strings.Contains(lo, "json:") ||
		strings.Contains(lo, "unmarshal") ||
		strings.Contains(lo, "unexpected end of") ||
		strings.Contains(lo, "invalid character") ||
		strings.Contains(lo, "unexpected eof")
}

func isConvMetaRecoverableErr(err error) bool {
	return errors.Is(err, lsclient.ErrResponseTooLarge) || isConvMetaDecodeError(err)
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
	if snap.Status == swarm.SwarmStatusCompleted || snap.Status == swarm.SwarmStatusCancelled || snap.Status == swarm.SwarmStatusPruned {
		status = "CASCADE_RUN_STATUS_IDLE"
	} else if memberName != "" {
		for _, m := range snap.Members {
			if m.Name == memberName && (m.State == swarm.MemberStateWaiting || m.State == swarm.MemberStateKilled) {
				status = "CASCADE_RUN_STATUS_IDLE"
				break
			}
		}
	}
	return convMetaResult{
		Snapshot: &lsclient.TrajectorySnapshot{
			CascadeID: convID,
			Status:    status,
		},
		SummaryOnly: true,
		Truncated:   truncated,
	}, true
}

// getConvMetadata resolves conversation metadata via the singleflight/TTL cache,
// routing summaryOnly=true requests directly to the lightweight GetAllCascadeTrajectories
// fast path without fetching full trajectories.
func (s *Server) getConvMetadata(ctx context.Context, convID string, summaryOnly bool) (convMetaResult, error) {
	return s.convMetadataCache().getOrFetchWithOptions(
		ctx,
		convID,
		summaryOnly,
		func() bool { return s.isTerminalSwarmConv(convID) },
		func(fctx context.Context) (convMetaResult, error) {
			if summaryOnly {
				return s.fetchConvMetadataSummaryOnly(fctx, convID)
			}
			return s.fetchConvMetadata(fctx, convID)
		},
	)
}

func (s *Server) fetchConvMetadataSummaryOnly(ctx context.Context, convID string) (convMetaResult, error) {
	if s == nil || s.cfg.LS == nil {
		return convMetaResult{}, errors.New("language server unavailable")
	}
	trajs, sumErr := s.cfg.LS.GetAllCascadeTrajectories(ctx)
	if sumErr == nil && trajs != nil {
		if sum, ok := trajs[convID]; ok {
			return convMetaResult{
				Snapshot:    snapshotFromSummary(convID, sum),
				SummaryOnly: true,
				Truncated:   false,
			}, nil
		}
	}
	if sumErr == nil || isConvMetaRecoverableErr(sumErr) {
		if fb, ok := s.swarmConvSummaryFallback(convID, sumErr != nil); ok {
			return fb, nil
		}
	}
	if sumErr != nil {
		return convMetaResult{}, sumErr
	}
	return convMetaResult{}, fmt.Errorf("conversation %s missing from trajectory summaries", convID)
}

func (s *Server) fetchConvMetadata(ctx context.Context, convID string) (convMetaResult, error) {
	if s == nil || s.cfg.LS == nil {
		return convMetaResult{}, errors.New("language server unavailable")
	}
	snap, err := s.cfg.LS.GetCascadeTrajectory(ctx, convID)
	if err == nil && snap != nil {
		if strings.TrimSpace(snap.CascadeID) == "" || snap.StepCount < 0 {
			cp := *snap
			if strings.TrimSpace(cp.CascadeID) == "" {
				cp.CascadeID = convID
			}
			if cp.StepCount < 0 {
				cp.StepCount = 0
			}
			snap = &cp
		}
		return convMetaResult{Snapshot: snap}, nil
	}
	if err != nil && !isConvMetaRecoverableErr(err) {
		return convMetaResult{}, err
	}

	trajs, sumErr := s.cfg.LS.GetAllCascadeTrajectories(ctx)
	if sumErr == nil && trajs != nil {
		if sum, ok := trajs[convID]; ok {
			return convMetaResult{
				Snapshot:    snapshotFromSummary(convID, sum),
				SummaryOnly: true,
				Truncated:   err != nil,
			}, nil
		}
	}
	if fb, ok := s.swarmConvSummaryFallback(convID, err != nil); ok {
		return fb, nil
	}
	if err == nil {
		return convMetaResult{
			Snapshot:    &lsclient.TrajectorySnapshot{CascadeID: convID},
			SummaryOnly: true,
		}, nil
	}
	if sumErr != nil {
		return convMetaResult{}, fmt.Errorf("%w (summary fallback failed: %v)", err, sumErr)
	}
	return convMetaResult{}, fmt.Errorf("%w: conversation %s missing from trajectory summaries", err, convID)
}
