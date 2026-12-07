package server

import (
	"context"
	"net/http"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

// UsageBreakdownRow aliases swarm.UsageBreakdownRow for backward compatibility.
type UsageBreakdownRow = swarm.UsageBreakdownRow

// UsageReport aliases swarm.UsageReport for backward compatibility.
type UsageReport = swarm.UsageReport

const (
	maxUsageCacheEntries  = swarm.MaxUsageCacheEntries
	usageFetchWorkers     = swarm.UsageFetchWorkers
	usageTransitivePasses = swarm.UsageTransitivePasses
)

const serverUsageTrackerKey = "__usage_tracker__"

// cachedUsage holds the Server's fallback *swarm.UsageTracker when s.cfg.Swarms is nil,
// preserving Server's existing struct layout in server.go with zero cross-file edits.
type cachedUsage struct {
	tracker *swarm.UsageTracker
}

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
	if hit, ok := s.usageCache[serverUsageTrackerKey]; ok && hit.tracker != nil {
		return hit.tracker
	}
	t := swarm.NewUsageTracker()
	s.usageCache[serverUsageTrackerKey] = cachedUsage{tracker: t}
	return t
}

func (s *Server) getCachedUsage(key string) (UsageReport, bool) {
	return s.usageTracker().GetCachedReport(key)
}

func (s *Server) putCachedUsage(key string, rep UsageReport, terminal bool) {
	s.usageTracker().PutCachedReport(key, rep, terminal)
}

func (s *Server) getConvUsageByStep(convID string, stepCount uint32) (lsclient.TokenUsage, bool) {
	return s.usageTracker().GetConvUsageByStep(convID, stepCount)
}

func (s *Server) putConvUsageByStep(convID string, stepCount uint32, u lsclient.TokenUsage) {
	s.usageTracker().PutConvUsageByStep(convID, stepCount, u)
}

func (s *Server) handleSwarmUsage(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	snap, ok := s.cfg.Swarms.GetSwarm(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "swarm not found"})
		return
	}
	includeChildren := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("include_children")), "true") ||
		strings.TrimSpace(r.URL.Query().Get("include_children")) == "1"

	terminal := snap.Status != swarm.SwarmStatusActive
	cacheKey := "swarm:" + id + ":" + snap.Status
	if includeChildren {
		cacheKey += ":tree"
	}

	seeds := make(map[string]string) // convID -> owner label (deduplicates shared inherited verifiers)
	addSeed := func(convID, label string) {
		convID = strings.TrimSpace(convID)
		if convID == "" || strings.HasPrefix(convID, "comlink:") {
			return
		}
		if _, exists := seeds[convID]; !exists {
			seeds[convID] = label
		}
	}
	collectSwarmSeeds := func(sw *swarm.SwarmSnapshot, prefix string) {
		if sw == nil {
			return
		}
		addSeed(sw.CoordinatorConvID, prefix+"@coordinator")
		addSeed(sw.SupervisorConvID, prefix+"Watchdog")
		memberNames := make([]string, 0, len(sw.Members))
		for name := range sw.Members {
			memberNames = append(memberNames, name)
		}
		sort.Strings(memberNames)
		for _, name := range memberNames {
			if m := sw.Members[name]; m != nil {
				addSeed(m.ConversationID, prefix+"@"+m.Name)
			}
		}
	}

	collectSwarmSeeds(snap, "")
	if includeChildren {
		visited := map[string]bool{snap.SwarmID: true}
		var queue []string
		if snap.Lineage != nil {
			queue = append(queue, snap.Lineage.ChildSwarmIDs...)
		}
		for len(queue) > 0 {
			cid := queue[0]
			queue = queue[1:]
			if cid == "" || visited[cid] {
				continue
			}
			visited[cid] = true
			childSnap, ok := s.cfg.Swarms.GetSwarm(cid)
			if !ok || childSnap == nil {
				continue
			}
			if childSnap.Status == swarm.SwarmStatusActive {
				terminal = false
			}
			collectSwarmSeeds(childSnap, cid+":")
			if childSnap.Lineage != nil {
				queue = append(queue, childSnap.Lineage.ChildSwarmIDs...)
			}
		}
	}

	rep := s.usageTracker().AggregateCached(r.Context(), s.cfg.LS, cacheKey, terminal, seeds)
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleRunUsage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	run, ok := s.cfg.Manager.GetRun(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "run not found"})
		return
	}
	terminal := run.Status != engine.RunStatusRunning && run.Status != engine.RunStatusCancelling && run.Status != engine.RunStatusPending
	cacheKey := "run:" + id + ":" + run.Status

	seeds := make(map[string]string) // convID -> stage/owner label
	addSeed := func(convID, label string) {
		convID = strings.TrimSpace(convID)
		if convID == "" {
			return
		}
		if _, exists := seeds[convID]; !exists {
			seeds[convID] = label
		}
	}

	// Preserve pipeline node order so continue_session attribution stays deterministic.
	for _, spec := range run.Pipeline.Nodes {
		nr := run.Nodes[spec.ID]
		if nr == nil {
			continue
		}
		label := spec.Name
		if label == "" {
			label = spec.ID
		}
		addSeed(nr.ConversationID, label)
		if nr.NexumSwarmID != "" && s.cfg.Swarms != nil {
			if sw, ok := s.cfg.Swarms.GetSwarm(nr.NexumSwarmID); ok && sw != nil {
				addSeed(sw.CoordinatorConvID, label)
				addSeed(sw.SupervisorConvID, label)
				for _, m := range sw.Members {
					if m != nil {
						addSeed(m.ConversationID, label)
					}
				}
			}
		}
	}
	addSeed(run.CoordinatorConvID, "Coordinator")

	rep := s.usageTracker().AggregateCached(r.Context(), s.cfg.LS, cacheKey, terminal, seeds)
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) aggregateConversationUsage(ctx context.Context, seeds map[string]string) UsageReport {
	return s.usageTracker().Aggregate(ctx, s.cfg.LS, seeds)
}
