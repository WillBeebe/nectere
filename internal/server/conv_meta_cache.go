package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

const (
	maxConvMetaCacheEntries = 1024
	convMetaActiveTTL       = 5 * time.Second
	convMetaTerminalTTL     = 10 * time.Minute
	convMetaNegativeTTL     = 30 * time.Second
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

func (c *convMetaCache) getOrFetch(
	ctx context.Context,
	convID string,
	isTerminal func() bool,
	fetch func(context.Context) (convMetaResult, error),
) (convMetaResult, error) {
	if err := ctx.Err(); err != nil {
		return convMetaResult{}, err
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
		if e, ok := c.entries[convID]; ok {
			if now.Before(e.expiresAt) {
				e.lastAccess = now
				res, err := e.result, e.err
				c.mu.Unlock()
				return res, err
			}
			delete(c.entries, convID)
		}
		if f, ok := c.inflight[convID]; ok {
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
		c.inflight[convID] = f
		c.mu.Unlock()

		res, err := func() (r convMetaResult, ferr error) {
			defer func() {
				if p := recover(); p != nil {
					ferr = fmt.Errorf("conv metadata singleflight panic: %v", p)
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
					c.putLocked(convID, entry, doneAt)
				}
				f.res = r
				f.err = ferr
				delete(c.inflight, convID)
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

func (s *Server) fetchConvMetadata(ctx context.Context, convID string) (convMetaResult, error) {
	snap, err := s.cfg.LS.GetCascadeTrajectory(ctx, convID)
	if err == nil {
		return convMetaResult{Snapshot: snap}, nil
	}
	if !errors.Is(err, lsclient.ErrResponseTooLarge) {
		return convMetaResult{}, err
	}
	trajs, sumErr := s.cfg.LS.GetAllCascadeTrajectories(ctx)
	if sumErr != nil {
		return convMetaResult{}, sumErr
	}
	sum, ok := trajs[convID]
	if !ok {
		return convMetaResult{}, fmt.Errorf("%w: conversation %s missing from trajectory summaries", lsclient.ErrResponseTooLarge, convID)
	}
	cid := sum.CascadeID
	if cid == "" {
		cid = convID
	}
	return convMetaResult{
		Snapshot: &lsclient.TrajectorySnapshot{
			CascadeID:    cid,
			TrajectoryID: sum.TrajectoryID,
			Status:       sum.Status,
			StepCount:    int32(sum.StepCount),
			WaitingSteps: sum.WaitingSteps,
		},
		SummaryOnly: true,
		Truncated:   true,
	}, nil
}
