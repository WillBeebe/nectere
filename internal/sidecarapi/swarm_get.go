package sidecarapi

import (
	"net/http"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// NonNilSlice returns an empty non-nil slice when s is nil.
func NonNilSlice[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

// SwarmBlackboardCount returns the blackboard entry count for swarmID (0 when m or swarmID is empty).
func SwarmBlackboardCount(m *swarm.Manager, swarmID string) int {
	if m == nil || strings.TrimSpace(swarmID) == "" {
		return 0
	}
	return m.CountBlackboard(swarmID, true)
}

// HasNonTerminalOrUnheldTask reports whether snap has any non-terminal, unheld task.
func HasNonTerminalOrUnheldTask(snap *swarm.SwarmSnapshot) bool {
	if snap == nil || len(snap.Tasks) == 0 {
		return false
	}
	for _, t := range snap.Tasks {
		if t != nil && t.Status != swarm.TaskStatusWaitingHold && !swarm.IsTaskTerminalStatus(t.Status) {
			return true
		}
	}
	return false
}

// MayHaveOrphanTaskHints reports whether snap can contain orphan task hints.
func MayHaveOrphanTaskHints(snap *swarm.SwarmSnapshot) bool {
	if snap == nil || len(snap.Tasks) == 0 {
		return false
	}
	var hasAccepted, hasCandidate bool
	for _, t := range snap.Tasks {
		if t == nil || len(t.OwnedPaths) == 0 {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(t.Status)) {
		case swarm.TaskStatusAccepted:
			hasAccepted = true
		case swarm.TaskStatusUnclaimed, swarm.TaskStatusWaitingDeps, swarm.TaskStatusWaitingGate, swarm.TaskStatusWaitingPaths, swarm.TaskStatusWaitingHold:
			hasCandidate = true
		}
		if hasAccepted && hasCandidate {
			return true
		}
	}
	return false
}

// ComputeSwarmReadinessAndOrphans computes ready_tasks, effective_stats, and orphan_hints for snap.
func ComputeSwarmReadinessAndOrphans(m *swarm.Manager, snap *swarm.SwarmSnapshot) ([]string, swarm.EffectiveTaskStats, []swarm.OrphanTaskHint) {
	var ready []string
	switch {
	case snap.Paused:
		ready = []string{}
	case HasNonTerminalOrUnheldTask(snap):
		ready, _ = m.ReadyTasks(snap.SwarmID)
	}
	stats := swarm.ComputeEffectiveTaskStats(snap)
	orphans := []swarm.OrphanTaskHint{}
	if MayHaveOrphanTaskHints(snap) {
		orphans = NonNilSlice(swarm.DetectOrphanTaskHints(snap))
	}
	return ready, stats, orphans
}

// SwarmOutcomeResponseWithStats builds the caller-scoped swarm response envelope.
// Scoped member credentials never receive operator-only outcome or routing metadata.
func SwarmOutcomeResponseWithStats(m *swarm.Manager, snap *swarm.SwarmSnapshot, stats swarm.EffectiveTaskStats, r *http.Request) map[string]any {
	operator := ""
	if _, scoped := ExecContextFromRequest(r); !scoped && r != nil && snap != nil {
		if conv := r.PathValue("convId"); conv == "" || conv == snap.CoordinatorConvID {
			operator = snap.CoordinatorConvID
		}
	}
	response := map[string]any{
		"swarm":           snap,
		"effective_stats": stats,
		"outcome":         m.OutcomeForCaller(snap, stats, operator),
	}
	if operator != "" {
		if routing := swarm.RoutingSummary(m, snap); routing != nil {
			response["routing"] = routing
		}
	}
	return response
}

// BuildSwarmDetailResponse builds the full (non-UI-projected) swarm detail payload
// shared by internal/server and internal/extcheck.
func BuildSwarmDetailResponse(m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, bbCount int) map[string]any {
	ready, stats, orphans := ComputeSwarmReadinessAndOrphans(m, snap)
	response := SwarmOutcomeResponseWithStats(m, snap, stats, r)
	response["ready_tasks"] = ready
	response["orphan_hints"] = orphans
	response["blackboard_count"] = bbCount
	return response
}

// HandleGetSwarm serves GET /api/swarms/{id} (and HEAD via ServeMux GET matching)
// using the shared read-only snapshot lookup, remote-fallback hook, caller-scope
// isolation, and either the caller's ServeSwarmDetail hook or BuildSwarmDetailResponse.
func (c Config) HandleGetSwarm(w http.ResponseWriter, r *http.Request) {
	if c.Swarms == nil {
		WriteErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	id := r.PathValue("id")
	snap, found := c.Swarms.GetSwarmReadOnly(id)
	if !found || snap == nil {
		if c.TryServeRemoteSwarm != nil && c.TryServeRemoteSwarm(w, r, id) {
			return
		}
		WriteErr(w, http.StatusNotFound, "swarm not found")
		return
	}
	_, scoped := ExecContextFromRequest(r)
	operator := !scoped
	bbCount := SwarmBlackboardCount(c.Swarms, snap.SwarmID)
	if c.ServeSwarmDetail != nil {
		c.ServeSwarmDetail(w, r, c.Swarms, snap, operator, bbCount)
		return
	}
	response := BuildSwarmDetailResponse(c.Swarms, snap, r, bbCount)
	reviewhttp.WriteJSON(w, http.StatusOK, response)
}
