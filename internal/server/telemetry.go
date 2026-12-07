package server

import (
	"net/http"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

// SwarmUsageTopology summarizes cached numeric token/topology metrics without member labels.
type SwarmUsageTopology struct {
	Total                   lsclient.TokenUsage `json:"total"`
	Conversations           int                 `json:"conversations"`
	DirectSeedCount         int                 `json:"direct_seed_count,omitempty"`
	TransitiveSubagentCount int                 `json:"transitive_subagent_count,omitempty"`
	EffectiveMaxDepth       int                 `json:"effective_max_depth,omitempty"`
	EffectiveMaxWidth       int                 `json:"effective_max_width,omitempty"`
	EffectiveMaxBranching   int                 `json:"effective_max_branching,omitempty"`
	Partial                 bool                `json:"partial,omitempty"`
	UpdatedAtUTC            time.Time           `json:"updated_at_utc"`
}

// SwarmTelemetryRollup is the sanitized, PII-free telemetry rollup returned by
// GET /api/swarms/{id}/telemetry. It intentionally contains zero names, IDs,
// titles, purposes, briefs, paths, peer numbers, emails, or unsanitized free text.
type SwarmTelemetryRollup struct {
	CollectedAt             time.Time                  `json:"collected_at"`
	Depth                   int                        `json:"depth"`
	DirectChildren          int                        `json:"direct_children"`
	MemberCount             int                        `json:"member_count"`
	RoleCounts              map[string]int             `json:"role_counts"`
	TransportCounts         map[string]int             `json:"transport_counts"`
	WorkspaceCounts         map[string]int             `json:"workspace_counts"`
	RecursionPolicy         *swarm.RecursionPolicy     `json:"recursion_policy,omitempty"`
	Status                  string                     `json:"status"`
	PruneReason             string                     `json:"prune_reason,omitempty"`
	WallClockMs             int64                      `json:"wall_clock_ms"`
	RuntimeMetrics          *swarm.SwarmRuntimeMetrics `json:"runtime_metrics,omitempty"`
	TaskCount               int                        `json:"task_count"`
	TaskStatusCounts        map[string]int             `json:"task_status_counts"`
	TaskPhaseDurationsSumMs map[string]int64           `json:"task_phase_durations_sum_ms"`
	TaskPhaseDurationsMaxMs map[string]int64           `json:"task_phase_durations_max_ms"`
	TotalGenerations        uint64                     `json:"total_generations"`
	TotalChallenges         int                        `json:"total_challenges"`
	TotalDissents           int                        `json:"total_dissents"`
	MissingObligationsCount int                        `json:"missing_obligations_count"`
	PendingReclaimCount     int                        `json:"pending_reclaim_count"`
	AccordCount             int                        `json:"accord_count"`
	AccordPrivacyCounts     map[string]int             `json:"accord_privacy_counts"`
	AccordPhaseCounts       map[string]int             `json:"accord_phase_counts"`
	TotalBallots            int                        `json:"total_ballots"`
	TotalVetoes             int                        `json:"total_vetoes"`
	TamperedRationales      int                        `json:"tampered_rationales"`
	BoardKindCounts         map[string]int             `json:"board_kind_counts"`
	BoardActionCounts       map[string]int             `json:"board_action_counts"`
	BoardIntentCounts       map[string]int             `json:"board_intent_counts"`
	AttentionKindCounts     map[string]int             `json:"attention_kind_counts"`
	BudgetPct               *float64                   `json:"budget_pct,omitempty"`
	Warned80                *bool                      `json:"warned_80,omitempty"`
	UsageTopology           *SwarmUsageTopology        `json:"usage_topology,omitempty"`
}

func (s *Server) handleTelemetry(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, telemetry.Default().Snapshot())
}

func (s *Server) handleSwarmTelemetry(w http.ResponseWriter, r *http.Request) {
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

	now := time.Now().UTC()
	boardEntries := s.readAllBoardEntries(id)
	rollup := buildSwarmTelemetryRollup(snap, boardEntries, now)

	if tracker := s.cfg.Swarms.UsageTracker(); tracker != nil {
		cacheKey := "swarm:" + id + ":" + snap.Status
		rep, hit := tracker.GetCachedReport(cacheKey + ":tree")
		if !hit {
			rep, hit = tracker.GetCachedReport(cacheKey)
		}
		if hit {
			rollup.UsageTopology = &SwarmUsageTopology{
				Total:                   rep.Total,
				Conversations:           rep.Conversations,
				DirectSeedCount:         rep.DirectSeedCount,
				TransitiveSubagentCount: rep.TransitiveSubagentCount,
				EffectiveMaxDepth:       rep.EffectiveMaxDepth,
				EffectiveMaxWidth:       rep.EffectiveMaxWidth,
				EffectiveMaxBranching:   rep.EffectiveMaxBranching,
				Partial:                 rep.Partial,
				UpdatedAtUTC:            rep.UpdatedAtUTC,
			}
		}
	}

	writeJSON(w, http.StatusOK, rollup)
}

func (s *Server) readAllBoardEntries(swarmID string) []swarm.BoardEntry {
	const (
		pageLimit = 1000
		maxPages  = 100
	)
	unreadFalse := false
	tailFalse := false
	var (
		sinceSeq uint64
		all      []swarm.BoardEntry
	)
	for range maxPages {
		res, err := s.cfg.Swarms.ReadBoardWithOptions(swarm.ReadBoardOptions{
			SwarmID:          swarmID,
			SinceSeq:         sinceSeq,
			SinceSeqExplicit: true,
			UnreadOnly:       &unreadFalse,
			Tail:             &tailFalse,
			Format:           "compact",
			Limit:            pageLimit,
		})
		if err != nil || res == nil || len(res.Entries) == 0 {
			break
		}
		all = append(all, res.Entries...)
		if !res.HasMore || res.NextSinceSeq <= sinceSeq {
			break
		}
		sinceSeq = res.NextSinceSeq
	}
	return all
}

func isTerminalSwarmStatus(status string) bool {
	return status != "" && status != swarm.SwarmStatusActive
}

func swarmTerminalEndTime(snap *swarm.SwarmSnapshot) (time.Time, bool) {
	if snap == nil || !isTerminalSwarmStatus(snap.Status) {
		return time.Time{}, false
	}
	if snap.Status == swarm.SwarmStatusPruned && snap.PrunedAt != nil && !snap.PrunedAt.IsZero() {
		return *snap.PrunedAt, true
	}
	if !snap.UpdatedAt.IsZero() {
		return snap.UpdatedAt, true
	}
	if snap.PrunedAt != nil && !snap.PrunedAt.IsZero() {
		return *snap.PrunedAt, true
	}
	if snap.RuntimeMetrics != nil && snap.RuntimeMetrics.LastSampleAt != nil && !snap.RuntimeMetrics.LastSampleAt.IsZero() {
		return *snap.RuntimeMetrics.LastSampleAt, true
	}
	if !snap.CreatedAt.IsZero() {
		return snap.CreatedAt, true
	}
	return time.Time{}, false
}

func computeSwarmWallClockMs(snap *swarm.SwarmSnapshot, now time.Time) int64 {
	if snap == nil || snap.CreatedAt.IsZero() {
		return 0
	}
	end := now
	if isTerminalSwarmStatus(snap.Status) {
		termEnd, ok := swarmTerminalEndTime(snap)
		if !ok {
			return 0
		}
		end = termEnd
	}
	if !end.After(snap.CreatedAt) {
		return 0
	}
	ms := end.Sub(snap.CreatedAt).Milliseconds()
	if ms < 0 {
		return 0
	}
	return ms
}

func computeBudgetPct(b *swarm.TreeBudget) float64 {
	var pct float64
	if b.MaxTokens > 0 {
		pct = (float64(b.UsedTokens) * 100.0) / float64(b.MaxTokens)
	} else if b.MaxWeightedUnits > 0 {
		pct = (float64(b.UsedWeightedUnits) * 100.0) / float64(b.MaxWeightedUnits)
	}
	if pct > 100 {
		pct = 100
	}
	if pct < 0 {
		pct = 0
	}
	return pct
}

func buildSwarmTelemetryRollup(snap *swarm.SwarmSnapshot, boardEntries []swarm.BoardEntry, now time.Time) SwarmTelemetryRollup {
	rollup := SwarmTelemetryRollup{
		CollectedAt:             now,
		RoleCounts:              make(map[string]int),
		TransportCounts:         make(map[string]int),
		WorkspaceCounts:         make(map[string]int),
		TaskStatusCounts:        make(map[string]int),
		TaskPhaseDurationsSumMs: make(map[string]int64),
		TaskPhaseDurationsMaxMs: make(map[string]int64),
		AccordPrivacyCounts:     make(map[string]int),
		AccordPhaseCounts:       make(map[string]int),
		BoardKindCounts:         make(map[string]int),
		BoardActionCounts:       make(map[string]int),
		BoardIntentCounts:       make(map[string]int),
		AttentionKindCounts:     make(map[string]int),
	}
	if snap == nil {
		return rollup
	}

	rollup.Status = telemetry.SanitizeOrOther(snap.Status)
	if strings.TrimSpace(snap.PruneReason) != "" {
		rollup.PruneReason = telemetry.SanitizeOrOther(snap.PruneReason)
	}
	terminal := isTerminalSwarmStatus(snap.Status)
	terminalEnd, hasTerminalEnd := swarmTerminalEndTime(snap)
	effectiveNow := now
	if terminal && hasTerminalEnd {
		effectiveNow = terminalEnd
	}
	rollup.WallClockMs = computeSwarmWallClockMs(snap, now)
	rollup.RuntimeMetrics = swarm.SnapshotRuntimeMetrics(snap, effectiveNow)

	if snap.Lineage != nil {
		rollup.Depth = snap.Lineage.Depth
		rollup.DirectChildren = len(snap.Lineage.ChildSwarmIDs)
	}
	if snap.Recursion != nil {
		rp := *snap.Recursion
		rollup.RecursionPolicy = &rp
	}
	if snap.Budget != nil {
		pct := computeBudgetPct(snap.Budget)
		w80 := snap.Budget.Warned80
		rollup.BudgetPct = &pct
		rollup.Warned80 = &w80
	}

	for _, mem := range snap.Members {
		if mem == nil {
			continue
		}
		rollup.MemberCount++
		rollup.RoleCounts[telemetry.SanitizeOrOther(mem.Role)]++
		transport := mem.Transport
		if transport == "" {
			transport = swarm.TransportLocal
		}
		rollup.TransportCounts[telemetry.SanitizeOrOther(transport)]++
		ws := mem.WorkspaceMode
		if ws == "" {
			ws = swarm.WorkspaceInherit
		}
		rollup.WorkspaceCounts[telemetry.SanitizeOrOther(ws)]++
	}

	for _, task := range snap.Tasks {
		if task == nil {
			continue
		}
		rollup.TaskCount++
		rollup.TaskStatusCounts[telemetry.SanitizeOrOther(task.Status)]++
		rollup.TotalGenerations += task.Generation
		rollup.TotalChallenges += task.ChallengeCount
		for _, rev := range task.Reviews {
			if rev.Dissent {
				rollup.TotalDissents++
			}
		}
		rollup.MissingObligationsCount += len(task.MissingObligations)
		if task.PendingReclaim != nil {
			rollup.PendingReclaimCount++
		}
		var durations map[string]int64
		if terminal && !hasTerminalEnd {
			// Terminal swarm with no persisted end timestamp: return stored
			// durations only so SnapshotTaskPhaseDurations never falls back to time.Now().
			durations = make(map[string]int64, len(task.PhaseDurationsMs))
			for phase, ms := range task.PhaseDurationsMs {
				if ms < 0 {
					ms = 0
				}
				durations[phase] = ms
			}
		} else {
			durations = swarm.SnapshotTaskPhaseDurations(task, effectiveNow)
		}
		for phase, ms := range durations {
			normPhase := telemetry.SanitizeOrOther(phase)
			rollup.TaskPhaseDurationsSumMs[normPhase] += ms
			if ms > rollup.TaskPhaseDurationsMaxMs[normPhase] {
				rollup.TaskPhaseDurationsMaxMs[normPhase] = ms
			}
		}
	}

	for _, ac := range snap.Accords {
		if ac == nil {
			continue
		}
		rollup.AccordCount++
		privacy := string(ac.Privacy)
		if privacy == "" {
			privacy = "public"
		}
		rollup.AccordPrivacyCounts[telemetry.SanitizeOrOther(privacy)]++
		rollup.AccordPhaseCounts[telemetry.SanitizeOrOther(string(ac.Phase))]++
		rollup.TotalBallots += len(ac.Ballots)
		rollup.TotalVetoes += len(ac.Vetoes)
		rollup.TamperedRationales += ac.TamperedRationales
	}

	for _, entry := range boardEntries {
		if strings.TrimSpace(entry.Kind) != "" {
			rollup.BoardKindCounts[telemetry.SanitizeOrOther(entry.Kind)]++
		}
		if strings.TrimSpace(entry.Action) != "" {
			rollup.BoardActionCounts[telemetry.SanitizeOrOther(entry.Action)]++
		}
		if strings.TrimSpace(entry.Intent) != "" {
			rollup.BoardIntentCounts[telemetry.SanitizeOrOther(entry.Intent)]++
		}
	}

	for _, ev := range snap.Attention {
		if strings.TrimSpace(ev.Kind) != "" {
			rollup.AttentionKindCounts[telemetry.SanitizeOrOther(ev.Kind)]++
		}
	}

	return rollup
}
