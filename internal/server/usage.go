package server

import (
	"context"
	"net/http"
	"slices"

	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type (
	UsageBreakdownRow = swarm.UsageBreakdownRow
	UsageReport       = swarm.UsageReport
	cachedUsage       struct{ tracker *swarm.UsageTracker }
)

const (
	maxUsageCacheEntries  = swarm.MaxUsageCacheEntries
	usageFetchWorkers     = swarm.UsageFetchWorkers
	usageTransitivePasses = swarm.UsageTransitivePasses
	serverUsageTrackerKey = "__usage_tracker__"
)

func (s *Server) usageTracker() *swarm.UsageTracker {
	if s != nil && s.cfg.Swarms != nil {
		if t := s.cfg.Swarms.UsageTracker(); t != nil {
			return t
		}
	}
	s.usageMu.Lock()
	defer s.usageMu.Unlock()
	if s.usageCache == nil {
		s.usageCache = make(map[string]cachedUsage)
	}
	if hit := s.usageCache[serverUsageTrackerKey]; hit.tracker != nil {
		return hit.tracker
	}
	t := swarm.NewUsageTracker()
	s.usageCache[serverUsageTrackerKey] = cachedUsage{tracker: t}
	return t
}

func (s *Server) putConvUsageByStep(convID string, stepCount uint32, u lsclient.TokenUsage) {
	s.usageTracker().PutConvUsageByStep(convID, stepCount, u)
}

func (s *Server) serveUsage(w http.ResponseWriter, r *http.Request, cacheKey string, build func() (bool, map[string]string)) {
	tracker := s.usageTracker()
	if rep, hit := tracker.GetCachedReport(cacheKey); hit {
		writeJSON(w, http.StatusOK, rep)
		return
	}
	terminal, seeds := build()
	writeJSON(w, http.StatusOK, tracker.AggregateCached(r.Context(), s.cfg.LS, cacheKey, terminal, seeds))
}

func (s *Server) handleSwarmUsage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	swarms, snap, ok := s.requireSwarm(w, id)
	if !ok {
		return
	}
	includeChildren := queryBool(r.URL.Query(), "include_children")
	cacheKey := "swarm:" + id + ":" + snap.Status
	if includeChildren {
		cacheKey += ":tree"
	}
	s.serveUsage(w, r, cacheKey, func() (bool, map[string]string) {
		terminal, seeds := snap.Status != swarm.SwarmStatusActive, make(map[string]string)
		swarm.CollectSwarmUsageSeeds(seeds, snap, "", false)
		if includeChildren && snap.Lineage != nil {
			visited := map[string]bool{snap.SwarmID: true}
			for queue := slices.Clone(snap.Lineage.ChildSwarmIDs); len(queue) > 0; queue = queue[1:] {
				cid := queue[0]
				if cid == "" || visited[cid] {
					continue
				}
				visited[cid] = true
				if child, ok := swarms.GetSwarm(cid); ok && child != nil {
					terminal = terminal && child.Status != swarm.SwarmStatusActive
					swarm.CollectSwarmUsageSeeds(seeds, child, cid+":", false)
					if child.Lineage != nil {
						queue = append(queue, child.Lineage.ChildSwarmIDs...)
					}
				}
			}
		}
		return terminal, seeds
	})
}

func (s *Server) handleRunUsage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	run, ok := s.cfg.Manager.GetRun(id)
	if !ok {
		writeErr(w, http.StatusNotFound, "run not found")
		return
	}
	terminal := run.Status != engine.RunStatusRunning && run.Status != engine.RunStatusCancelling && run.Status != engine.RunStatusPending
	s.serveUsage(w, r, "run:"+id+":"+run.Status, func() (bool, map[string]string) {
		seeds := make(map[string]string)
		for _, spec := range run.Pipeline.Nodes {
			if nr := run.Nodes[spec.ID]; nr != nil {
				label := firstNonEmpty(spec.Name, spec.ID)
				swarm.AddUsageSeed(seeds, nr.ConversationID, label, false)
				if nr.NexumSwarmID != "" && s.cfg.Swarms != nil {
					if sw, ok := s.cfg.Swarms.GetSwarm(nr.NexumSwarmID); ok {
						swarm.CollectSwarmUsageSeeds(seeds, sw, label, true)
					}
				}
			}
		}
		swarm.AddUsageSeed(seeds, run.CoordinatorConvID, "Coordinator", false)
		return terminal, seeds
	})
}

func (s *Server) aggregateConversationUsage(ctx context.Context, seeds map[string]string) UsageReport {
	return s.usageTracker().Aggregate(ctx, s.cfg.LS, seeds)
}
