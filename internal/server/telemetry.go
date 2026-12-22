package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultGraphsCacheTTL     = 10 * time.Second
	maxGraphsCacheEntries     = 16
	maxGraphLeaderboardTopN   = 500
	defaultJevDisagreementLim = 20
	maxJevDisagreementLim     = 500
)

type graphsCacheKey struct {
	swarmsDir string
	topN      int
}

type graphsCacheEntry struct {
	leaderboard *swarm.GraphMetricsLeaderboard
	expiresAt   time.Time
}

// JevReportFilter configures BuildTelemetryJevReport.
type JevReportFilter struct {
	Source            string
	Experiment        string
	DisagreementLimit int
	HideDisagreements bool
}

// JevReportResponse is returned by GET /api/telemetry/jev and dag-runner --jev-report.
type JevReportResponse struct {
	Source        string                         `json:"source"`
	Experiment    string                         `json:"experiment"`
	Scorecard     decisions.Scorecard            `json:"scorecard"`
	Experiments   []decisions.Scorecard          `json:"experiments"`
	Disagreements []decisions.DisagreementRecord `json:"disagreements"`
	RunnerStats   decisions.RunnerStats          `json:"runner_stats"`
}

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
	DAGTopology             *swarm.DAGTopology         `json:"dag_topology,omitempty"`
}

func (s *Server) handleTelemetry(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, struct {
		telemetry.Snapshot
		Cogitamus cogitamus.RuntimeStats `json:"cogitamus"`
	}{telemetry.Default().Snapshot(), cogitamus.Stats()})
}

func (s *Server) graphsCurrentTime() time.Time {
	if s != nil && s.graphsNow != nil {
		return s.graphsNow()
	}
	return time.Now()
}

func cloneGraphMetricsLeaderboard(lb *swarm.GraphMetricsLeaderboard, includeMutations bool) *swarm.GraphMetricsLeaderboard {
	if lb == nil {
		return nil
	}
	cp := *lb
	cp.TopLargest = slices.Clone(lb.TopLargest)
	cp.TopDeepest = slices.Clone(lb.TopDeepest)
	if includeMutations {
		cp.TopMostMutated = slices.Clone(lb.TopMostMutated)
	} else {
		cp.TopMostMutated = []swarm.SwarmGraphRecord{}
	}
	if cp.TopLargest == nil {
		cp.TopLargest = []swarm.SwarmGraphRecord{}
	}
	if cp.TopDeepest == nil {
		cp.TopDeepest = []swarm.SwarmGraphRecord{}
	}
	if cp.TopMostMutated == nil {
		cp.TopMostMutated = []swarm.SwarmGraphRecord{}
	}
	cp.ScanErrors = slices.Clone(lb.ScanErrors)
	return &cp
}

func (s *Server) handleTelemetryGraphs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	topN := swarm.DefaultGraphLeaderboardTopN
	if rawTop := strings.TrimSpace(q.Get("top")); rawTop != "" {
		n, err := strconv.Atoi(rawTop)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "top must be a non-negative integer")
			return
		}
		topN = min(n, maxGraphLeaderboardTopN)
	}

	includeMutations := true
	if rawMut := strings.TrimSpace(q.Get("mutations")); rawMut != "" {
		b, err := parseStrictBoolParam(rawMut)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "mutations must be a boolean")
			return
		}
		includeMutations = b
	}
	refresh := queryBool(q, "refresh")

	dataDir := strings.TrimSpace(s.cfg.DataDir)
	if dataDir == "" {
		writeJSON(w, http.StatusOK, swarm.AggregateGraphMetrics(nil, topN))
		return
	}
	swarmsDir := filepath.Join(dataDir, "swarms")
	if fi, err := os.Stat(swarmsDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			lb := swarm.AggregateGraphMetrics(nil, topN)
			lb.SwarmsDir = swarmsDir
			writeJSON(w, http.StatusOK, lb)
			return
		}
		logIfDiskError("telemetry_graphs_stat", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	} else if !fi.IsDir() {
		writeErr(w, http.StatusInternalServerError, "swarms path is not a directory")
		return
	}

	now := s.graphsCurrentTime()
	key := graphsCacheKey{swarmsDir: swarmsDir, topN: topN}
	if !refresh {
		s.graphsMu.Lock()
		if entry, ok := s.graphsCache[key]; ok && entry.leaderboard != nil && now.Before(entry.expiresAt) {
			cached := cloneGraphMetricsLeaderboard(entry.leaderboard, includeMutations)
			s.graphsMu.Unlock()
			writeJSON(w, http.StatusOK, cached)
			return
		}
		s.graphsMu.Unlock()
	}

	s.graphsScanMu.Lock()
	defer s.graphsScanMu.Unlock()

	now = s.graphsCurrentTime()
	if !refresh {
		s.graphsMu.Lock()
		if entry, ok := s.graphsCache[key]; ok && entry.leaderboard != nil && now.Before(entry.expiresAt) {
			cached := cloneGraphMetricsLeaderboard(entry.leaderboard, includeMutations)
			s.graphsMu.Unlock()
			writeJSON(w, http.StatusOK, cached)
			return
		}
		s.graphsMu.Unlock()
	}

	lb, err := swarm.ScanSwarmsGraphLeaderboard(swarmsDir, topN)
	if err != nil {
		logIfDiskError("telemetry_graphs_scan", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.graphsMu.Lock()
	if s.graphsCache == nil {
		s.graphsCache = make(map[graphsCacheKey]graphsCacheEntry)
	}
	if len(s.graphsCache) >= maxGraphsCacheEntries {
		for k, e := range s.graphsCache {
			if !now.Before(e.expiresAt) {
				delete(s.graphsCache, k)
			}
		}
		if len(s.graphsCache) >= maxGraphsCacheEntries {
			clear(s.graphsCache)
		}
	}
	s.graphsCache[key] = graphsCacheEntry{
		leaderboard: lb,
		expiresAt:   now.Add(defaultGraphsCacheTTL),
	}
	s.graphsMu.Unlock()

	writeJSON(w, http.StatusOK, cloneGraphMetricsLeaderboard(lb, includeMutations))
}

func parseStrictBoolParam(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes":
		return true, nil
	case "0", "false", "no":
		return false, nil
	default:
		return false, errors.New("invalid boolean")
	}
}

func normalizeJevSource(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "all":
		return "all", true
	case "live":
		return "live", true
	case "replay":
		return "replay", true
	default:
		return "", false
	}
}

func isReplayEvaluation(ev decisions.JoinedEvaluation) bool {
	runID := strings.ToLower(strings.TrimSpace(ev.Observation.RunID))
	if runID == "replay" || strings.HasPrefix(runID, "replay:") {
		return true
	}
	decID := strings.ToLower(strings.TrimSpace(ev.Observation.DecisionID))
	if strings.HasPrefix(decID, "replay-") || strings.HasPrefix(decID, "jev-replay-") {
		return true
	}
	return ev.Outcome != nil && strings.Contains(strings.ToLower(ev.Outcome.Notes), "source=replay")
}

// BuildTelemetryJevReport constructs the Keep/Tune/Toss scorecard report from runner or jev_shadow.db.
func BuildTelemetryJevReport(ctx context.Context, runner *decisions.ShadowRunner, dataDir string, filter JevReportFilter) (JevReportResponse, error) {
	source, ok := normalizeJevSource(filter.Source)
	if !ok {
		return JevReportResponse{}, errors.New("invalid source (want all, live, or replay)")
	}
	experiment := strings.TrimSpace(filter.Experiment)
	disLimit := filter.DisagreementLimit
	if disLimit <= 0 {
		disLimit = defaultJevDisagreementLim
	}
	disLimit = min(disLimit, maxJevDisagreementLim)

	var stats decisions.RunnerStats
	var store *decisions.Store
	if runner != nil {
		stats = runner.Stats()
		store = runner.Store()
	}
	var ownedStore *decisions.Store
	if store == nil && strings.TrimSpace(dataDir) != "" {
		dbPath := decisions.ResolveShadowDBPath(dataDir)
		if fi, err := os.Stat(dbPath); err == nil && !fi.IsDir() {
			if st, oErr := decisions.OpenStore(dbPath); oErr == nil {
				ownedStore = st
				store = st
				defer func() { _ = ownedStore.Close() }()
			}
		}
	}

	var evals []decisions.JoinedEvaluation
	if store != nil {
		rawEvals, err := store.ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: experiment})
		if err != nil {
			return JevReportResponse{}, err
		}
		if source == "all" {
			evals = rawEvals
		} else {
			evals = make([]decisions.JoinedEvaluation, 0, len(rawEvals))
			wantReplay := source == "replay"
			for _, ev := range rawEvals {
				if isReplayEvaluation(ev) == wantReplay {
					evals = append(evals, ev)
				}
			}
		}
	}

	scFilter := decisions.ScorecardFilter{
		Hook:              experiment,
		DisagreementLimit: disLimit,
	}
	thresholds := decisions.DefaultScorecardThresholds()
	overall := decisions.ComputeScorecardFromEvaluations(evals, scFilter, thresholds)
	if store == nil {
		overall.VerdictReason = "shadow runner/store disabled"
	}
	if filter.HideDisagreements {
		overall.RecentDisagreements = nil
	}

	var experiments []decisions.Scorecard
	if experiment != "" {
		experiments = []decisions.Scorecard{overall}
	} else {
		byHook := make(map[string][]decisions.JoinedEvaluation, len(decisions.AllHooks))
		for _, ev := range evals {
			h := strings.TrimSpace(ev.Observation.Hook)
			byHook[h] = append(byHook[h], ev)
		}
		hookOrder := slices.Clone(decisions.AllHooks)
		var extras []string
		for h := range byHook {
			if h != "" && !slices.Contains(hookOrder, h) {
				extras = append(extras, h)
			}
		}
		slices.Sort(extras)
		hookOrder = append(hookOrder, extras...)

		experiments = make([]decisions.Scorecard, 0, len(hookOrder))
		for _, h := range hookOrder {
			hf := decisions.ScorecardFilter{
				Hook:              h,
				DisagreementLimit: disLimit,
			}
			sc := decisions.ComputeScorecardFromEvaluations(byHook[h], hf, thresholds)
			if store == nil {
				sc.VerdictReason = "shadow runner/store disabled"
			}
			if filter.HideDisagreements {
				sc.RecentDisagreements = nil
			}
			experiments = append(experiments, sc)
		}
	}

	return JevReportResponse{
		Source:        source,
		Experiment:    experiment,
		Scorecard:     overall,
		Experiments:   experiments,
		Disagreements: nonNilSlice(overall.RecentDisagreements),
		RunnerStats:   stats,
	}, nil
}

func (s *Server) handleTelemetryJev(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	source, ok := normalizeJevSource(q.Get("source"))
	if !ok {
		writeErr(w, http.StatusBadRequest, "source must be all, live, or replay")
		return
	}
	experiment := queryFirst(q, "experiment", "hook")

	disLimit := defaultJevDisagreementLim
	hideDis := false
	if rawDis := strings.TrimSpace(q.Get("disagreements")); rawDis != "" {
		n, err := strconv.Atoi(rawDis)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "disagreements must be a non-negative integer")
			return
		}
		if n == 0 {
			hideDis = true
		} else {
			disLimit = min(n, maxJevDisagreementLim)
		}
	}

	rep, err := BuildTelemetryJevReport(r.Context(), s.getJev(), s.cfg.DataDir, JevReportFilter{
		Source:            source,
		Experiment:        experiment,
		DisagreementLimit: disLimit,
		HideDisagreements: hideDis,
	})
	if err != nil {
		logIfDiskError("telemetry_jev", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func normalizeTaperExperimentCategory(raw string) (string, bool) {
	cat := strings.ToLower(strings.TrimSpace(raw))
	switch cat {
	case "":
		return "", true
	case decisions.CategoryThinkingEffort, decisions.CategoryModelTier:
		return cat, true
	default:
		return "", false
	}
}

func emptyTaperExperimentReport() decisions.TaperExperimentReport {
	return decisions.TaperExperimentReport{
		Cohorts:          []decisions.TaperCohortReport{},
		CategoryCounts:   map[string]int{},
		GeneratedAt:      time.Now().UTC(),
		CategoryIsolated: true,
	}
}

// BuildTelemetryJevExperimentsReport constructs the strictly category-isolated
// dynamic model/thinking tapering experiment report from runner or jev_shadow.db.
func BuildTelemetryJevExperimentsReport(ctx context.Context, runner *decisions.ShadowRunner, dataDir string, filter decisions.TaperExperimentFilter) (decisions.TaperExperimentReport, error) {
	cat, ok := normalizeTaperExperimentCategory(filter.Category)
	if !ok {
		return decisions.TaperExperimentReport{}, errors.New("category must be thinking_effort or model_tier")
	}
	if filter.Limit < 0 {
		return decisions.TaperExperimentReport{}, errors.New("limit must be a non-negative integer")
	}
	filter.ExperimentID = strings.TrimSpace(filter.ExperimentID)
	filter.Category = cat
	filter.CheckpointGroup = strings.ToLower(strings.TrimSpace(filter.CheckpointGroup))
	filter.Arm = strings.TrimSpace(filter.Arm)
	filter.SwarmID = strings.TrimSpace(filter.SwarmID)
	filter.Mode = strings.TrimSpace(filter.Mode)
	if !filter.Since.IsZero() {
		filter.Since = filter.Since.UTC()
	}

	var store *decisions.Store
	if runner != nil {
		store = runner.Store()
	}
	var ownedStore *decisions.Store
	if store == nil && strings.TrimSpace(dataDir) != "" {
		dbPath := decisions.ResolveShadowDBPath(dataDir)
		if fi, err := os.Stat(dbPath); err == nil && !fi.IsDir() {
			if st, oErr := decisions.OpenStore(dbPath); oErr == nil {
				ownedStore = st
				store = st
				defer func() { _ = ownedStore.Close() }()
			}
		}
	}
	if store == nil {
		return emptyTaperExperimentReport(), nil
	}

	rep, err := decisions.ComputeTaperExperimentReport(ctx, store, filter)
	if err != nil {
		return decisions.TaperExperimentReport{}, err
	}
	if rep.Cohorts == nil {
		rep.Cohorts = []decisions.TaperCohortReport{}
	}
	if rep.CategoryCounts == nil {
		rep.CategoryCounts = map[string]int{}
	}
	rep.CategoryIsolated = true
	return rep, nil
}

func (s *Server) handleTelemetryJevExperiments(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	cat, ok := normalizeTaperExperimentCategory(q.Get("category"))
	if !ok {
		writeErr(w, http.StatusBadRequest, "category must be thinking_effort or model_tier")
		return
	}

	var since time.Time
	if rawSince := strings.TrimSpace(q.Get("since")); rawSince != "" {
		parsed, err := time.Parse(time.RFC3339Nano, rawSince)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "since must be a valid RFC3339 timestamp")
			return
		}
		since = parsed.UTC()
	}

	limit := 0
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		limit = n
	}

	filter := decisions.TaperExperimentFilter{
		Since:           since,
		ExperimentID:    queryFirst(q, "experiment_id", "experiment"),
		Category:        cat,
		CheckpointGroup: strings.ToLower(strings.TrimSpace(q.Get("checkpoint_group"))),
		Arm:             strings.TrimSpace(q.Get("arm")),
		SwarmID:         strings.TrimSpace(q.Get("swarm_id")),
		Mode:            strings.TrimSpace(q.Get("mode")),
		Limit:           limit,
	}

	var (
		rep decisions.TaperExperimentReport
		err error
	)
	runner := s.getJev()
	if s.cfg.Swarms != nil {
		if swarmRunner := s.cfg.Swarms.JevRunner(); swarmRunner != nil && (runner == nil || runner == swarmRunner) {
			rep, err = s.cfg.Swarms.TaperExperimentReport(r.Context(), filter)
			if err == nil {
				if rep.Cohorts == nil {
					rep.Cohorts = []decisions.TaperCohortReport{}
				}
				if rep.CategoryCounts == nil {
					rep.CategoryCounts = map[string]int{}
				}
				rep.CategoryIsolated = true
			}
		} else {
			rep, err = BuildTelemetryJevExperimentsReport(r.Context(), runner, s.cfg.DataDir, filter)
		}
	} else {
		rep, err = BuildTelemetryJevExperimentsReport(r.Context(), runner, s.cfg.DataDir, filter)
	}
	if err != nil {
		logIfDiskError("telemetry_jev_experiments", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func emptyCompactExperimentReport() decisions.CompactExperimentReport {
	return decisions.CompactExperimentReport{
		Cohorts:          []decisions.CompactCohortReport{},
		MeteringCounts:   map[string]int{},
		GeneratedAt:      time.Now().UTC(),
		MeteringIsolated: true,
	}
}

func (s *Server) handleTelemetryJevCompaction(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var since time.Time
	if rawSince := strings.TrimSpace(q.Get("since")); rawSince != "" {
		parsed, err := time.Parse(time.RFC3339Nano, rawSince)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "since must be a valid RFC3339 timestamp")
			return
		}
		since = parsed.UTC()
	}
	limit := 0
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		limit = n
	}
	filter := decisions.CompactExperimentFilter{
		Since:         since,
		ExperimentID:  queryFirst(q, "experiment_id", "experiment"),
		MeteringClass: strings.ToLower(strings.TrimSpace(q.Get("metering_class"))),
		Role:          strings.TrimSpace(q.Get("role")),
		Arm:           strings.TrimSpace(q.Get("arm")),
		SwarmID:       strings.TrimSpace(q.Get("swarm_id")),
		Mode:          strings.TrimSpace(q.Get("mode")),
		Limit:         limit,
	}
	rep := emptyCompactExperimentReport()
	var err error
	if s.cfg.Swarms != nil && s.cfg.Swarms.JevRunner() != nil {
		rep, err = s.cfg.Swarms.CompactExperimentReport(r.Context(), filter)
	} else if runner := s.getJev(); runner != nil {
		rep, err = runner.CompactExperimentReport(r.Context(), filter)
	} else if strings.TrimSpace(s.cfg.DataDir) != "" {
		dbPath := decisions.ResolveShadowDBPath(s.cfg.DataDir)
		if fi, sErr := os.Stat(dbPath); sErr == nil && !fi.IsDir() {
			if st, oErr := decisions.OpenStore(dbPath); oErr == nil {
				defer func() { _ = st.Close() }()
				rep, err = decisions.ComputeCompactExperimentReport(r.Context(), st, filter)
			}
		}
	}
	if err != nil {
		logIfDiskError("telemetry_jev_compaction", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rep.Cohorts == nil {
		rep.Cohorts = []decisions.CompactCohortReport{}
	}
	if rep.MeteringCounts == nil {
		rep.MeteringCounts = map[string]int{}
	}
	rep.MeteringIsolated = true
	writeJSON(w, http.StatusOK, rep)
}

type telemetryJevReplayReq struct {
	SwarmsDir    string   `json:"swarms_dir"`
	Experiments  []string `json:"experiments"`
	Model        string   `json:"model"`
	ABModel      string   `json:"ab_model"`
	Limit        int      `json:"limit"`
	MaxDecisions int      `json:"max_decisions"`
	DryRun       bool     `json:"dry_run"`
}

func (s *Server) handleTelemetryJevReplay(w http.ResponseWriter, r *http.Request) {
	var req telemetryJevReplayReq
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	if req.Limit < 0 || req.MaxDecisions < 0 {
		writeErr(w, http.StatusBadRequest, "limit and max_decisions must be non-negative")
		return
	}

	runner := s.getJev()
	if runner == nil && !req.DryRun {
		writeErr(w, http.StatusServiceUnavailable, "jev shadow runner unavailable (enable NECTERE_JEV_MODE=shadow or pass dry_run=true)")
		return
	}

	exps, err := normalizeReplayExperiments(req.Experiments)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	explicitDir := strings.TrimSpace(req.SwarmsDir)
	swarmsDir := explicitDir
	if swarmsDir == "" {
		if strings.TrimSpace(s.cfg.DataDir) == "" {
			writeErr(w, http.StatusBadRequest, "swarms_dir is required when server data_dir is empty")
			return
		}
		swarmsDir = filepath.Join(s.cfg.DataDir, "swarms")
		if _, statErr := os.Stat(swarmsDir); errors.Is(statErr, os.ErrNotExist) {
			model := cmp.Or(strings.TrimSpace(req.Model), decisions.DefaultModel)
			abModel := cmp.Or(strings.TrimSpace(req.ABModel), decisions.DefaultABModel)
			emptySC := decisions.ComputeScorecardFromEvaluations(nil, decisions.ScorecardFilter{}, decisions.DefaultScorecardThresholds())
			emptyExps := make([]decisions.Scorecard, 0, len(exps))
			for _, h := range exps {
				emptyExps = append(emptyExps, decisions.ComputeScorecardFromEvaluations(nil, decisions.ScorecardFilter{Hook: h}, decisions.DefaultScorecardThresholds()))
			}
			writeJSON(w, http.StatusOK, &ReplayResult{
				Model:         model,
				ABModel:       abModel,
				Scorecard:     emptySC,
				Experiments:   emptyExps,
				Disagreements: []decisions.DisagreementRecord{},
				DryRun:        req.DryRun,
			})
			return
		}
	} else if fi, statErr := os.Stat(swarmsDir); statErr != nil || !fi.IsDir() {
		writeErr(w, http.StatusBadRequest, "swarms_dir must be an existing directory")
		return
	}

	res, err := runIsolatedJevReplay(r.Context(), runner, swarmsDir, ReplayOptions{
		Experiments:  exps,
		Model:        req.Model,
		ABModel:      req.ABModel,
		Limit:        req.Limit,
		MaxDecisions: req.MaxDecisions,
		DryRun:       req.DryRun,
	})
	if err != nil {
		if errors.Is(err, decisions.ErrShadowRunnerClosed) {
			writeErr(w, http.StatusServiceUnavailable, "jev shadow runner unavailable (closed)")
			return
		}
		if errors.Is(err, context.Canceled) {
			writeErr(w, http.StatusRequestTimeout, err.Error())
			return
		}
		if errors.Is(err, context.DeadlineExceeded) {
			writeErr(w, http.StatusGatewayTimeout, err.Error())
			return
		}
		logIfDiskError("telemetry_jev_replay", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSwarmTelemetry(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "swarm manager unavailable"})
		return
	}
	id := r.PathValue("id")
	snap, ok := s.cfg.Swarms.GetSwarmReadOnly(id)
	if !ok || snap == nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "swarm not found"})
		return
	}

	now := time.Now().UTC()
	rollup := buildSwarmTelemetryRollup(snap, nil, now)
	s.streamBoardTelemetry(id, snap, &rollup)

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

type boardTelemetryAggregator struct {
	snap                     *swarm.SwarmSnapshot
	kindCounts               map[string]int
	actionCounts             map[string]int
	intentCounts             map[string]int
	surgeryCounts            map[string]int
	totalSurgeryActions      int
	seenFirstClaim           bool
	preClaimCreates          int
	nodesAddedMidFlight      int
	planRevisionWaves        int
	seenPlanHeads            map[string]bool
	coordActionsAfterClaim   int
	hasSettle                bool
	coordActionsAtLastSettle int
}

func newBoardTelemetryAggregator(snap *swarm.SwarmSnapshot) *boardTelemetryAggregator {
	return &boardTelemetryAggregator{
		snap:          snap,
		kindCounts:    make(map[string]int),
		actionCounts:  make(map[string]int),
		intentCounts:  make(map[string]int),
		surgeryCounts: make(map[string]int),
		seenPlanHeads: make(map[string]bool),
	}
}

func isTelemetrySurgeryAction(act string) bool {
	switch act {
	case "task_skipped", "task_superseded", "task_cancelled", "task_split",
		"task_rewired", "task_updated", "task_held", "task_resumed",
		"swarm_paused", "swarm_resumed":
		return true
	default:
		return false
	}
}

func isTelemetryCoordinatorAuthor(author string, snap *swarm.SwarmSnapshot) bool {
	trimmed := strings.TrimSpace(author)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, swarm.RoleCoordinator) {
		return true
	}
	if snap != nil {
		if mem := snap.Members[trimmed]; mem != nil && mem.Role == swarm.RoleCoordinator {
			return true
		}
		for _, mem := range snap.Members {
			if mem != nil && mem.Role == swarm.RoleCoordinator && strings.EqualFold(mem.Name, trimmed) {
				return true
			}
		}
	}
	return false
}

func isTelemetryManualCoordMidRun(e swarm.BoardEntry, act string, snap *swarm.SwarmSnapshot) bool {
	if !isTelemetryCoordinatorAuthor(e.Author, snap) {
		return false
	}
	kind := strings.ToLower(strings.TrimSpace(e.Kind))
	if kind == swarm.BoardKindSystem && act != "swarm_paused" && act != "swarm_resumed" {
		return false
	}
	switch {
	case act == "post" && (kind == "" || kind == swarm.BoardKindChat):
		return true
	case kind == swarm.BoardKindChat && act == "":
		return true
	case act == "task_created" || act == "tasks_batch_created":
		return true
	case isTelemetrySurgeryAction(act):
		return true
	default:
		return false
	}
}

func parseTelemetryCreatedTaskCount(e swarm.BoardEntry, act string, snap *swarm.SwarmSnapshot) int {
	switch act {
	case "task_created":
		return 1
	case "tasks_batch_created":
		if e.Meta != nil {
			if c, err := strconv.Atoi(strings.TrimSpace(e.Meta["count"])); err == nil && c > 0 {
				return c
			}
		}
		var parsed int
		if n, err := fmt.Sscanf(e.Text, "Batch declared %d ", &parsed); err == nil && n == 1 && parsed > 0 {
			return parsed
		}
		return 1
	case "task_split":
		if e.Meta != nil {
			if raw := strings.TrimSpace(e.Meta["superseded_by"]); raw != "" {
				cnt := 0
				for _, part := range strings.Split(raw, ",") {
					if strings.TrimSpace(part) != "" {
						cnt++
					}
				}
				if cnt > 0 {
					return cnt
				}
			}
		}
		if snap != nil && e.TaskName != "" {
			if parent := snap.Tasks[e.TaskName]; parent != nil && len(parent.SupersededBy) > 0 {
				return len(parent.SupersededBy)
			}
			cnt := 0
			for _, t := range snap.Tasks {
				if t != nil && t.SupersededFrom == e.TaskName {
					cnt++
				}
			}
			if cnt > 0 {
				return cnt
			}
		}
		return 0
	case "accord_binding_actuated":
		if e.Meta != nil && strings.TrimSpace(e.Meta["created_task"]) != "" {
			return 1
		}
		if strings.TrimSpace(e.TaskName) != "" && (e.Meta == nil || e.Meta["binding_kind"] != string(nex.BindingDisposition)) {
			return 1
		}
		return 0
	default:
		return 0
	}
}

func (a *boardTelemetryAggregator) add(entry swarm.BoardEntry) {
	if strings.TrimSpace(entry.Kind) != "" {
		a.kindCounts[telemetry.SanitizeOrOther(entry.Kind)]++
	}
	if strings.TrimSpace(entry.Action) != "" {
		a.actionCounts[telemetry.SanitizeOrOther(entry.Action)]++
	}
	if strings.TrimSpace(entry.Intent) != "" {
		a.intentCounts[telemetry.SanitizeOrOther(entry.Intent)]++
	}

	act := strings.ToLower(strings.TrimSpace(entry.Action))
	wasAfterClaim := a.seenFirstClaim
	if !a.seenFirstClaim && act == "task_claimed" {
		a.seenFirstClaim = true
	}
	if wasAfterClaim && (act == "swarm_completed" || act == "swarm_cancelled" || act == "swarm_pruned") {
		a.hasSettle = true
		a.coordActionsAtLastSettle = a.coordActionsAfterClaim
	}

	if isTelemetrySurgeryAction(act) {
		a.surgeryCounts[act]++
		a.totalSurgeryActions++
	}

	created := parseTelemetryCreatedTaskCount(entry, act, a.snap)
	if created > 0 {
		if wasAfterClaim {
			a.nodesAddedMidFlight += created
		} else {
			a.preClaimCreates += created
		}
	}

	switch act {
	case "task_created", "tasks_batch_created", "task_split", "task_rewired", "task_updated", "accord_binding_actuated":
		if act == "accord_binding_actuated" && created == 0 {
			break
		}
		head := strings.TrimSpace(entry.Head)
		if head != "" {
			if !a.seenPlanHeads[head] {
				a.seenPlanHeads[head] = true
				a.planRevisionWaves++
			}
		} else if act == "task_updated" {
			if entry.Meta == nil || strings.TrimSpace(entry.Meta["spec_revision"]) != "0" {
				a.planRevisionWaves++
			}
		} else {
			a.planRevisionWaves++
		}
	}

	if wasAfterClaim && isTelemetryManualCoordMidRun(entry, act, a.snap) {
		a.coordActionsAfterClaim++
	}
}

func (a *boardTelemetryAggregator) applyTo(rollup *SwarmTelemetryRollup) {
	rollup.BoardKindCounts = a.kindCounts
	rollup.BoardActionCounts = a.actionCounts
	rollup.BoardIntentCounts = a.intentCounts
	if rollup.DAGTopology == nil {
		topo := swarm.ComputeDAGTopology(a.snap, nil)
		rollup.DAGTopology = &topo
	}
	topo := rollup.DAGTopology
	topo.SurgeryCounts = a.surgeryCounts
	topo.TotalSurgeryActions = a.totalSurgeryActions
	topo.PlanRevisionWaves = a.planRevisionWaves
	if a.hasSettle {
		topo.CoordinatorMidRunActions = a.coordActionsAtLastSettle
	} else {
		topo.CoordinatorMidRunActions = a.coordActionsAfterClaim
	}
	if !a.seenFirstClaim {
		topo.NodesAddedMidFlight = 0
		if a.snap != nil {
			topo.InitialNodes = topo.FinalNodes
		} else {
			topo.InitialNodes = a.preClaimCreates
		}
	} else {
		topo.NodesAddedMidFlight = a.nodesAddedMidFlight
		if a.preClaimCreates > 0 {
			topo.InitialNodes = a.preClaimCreates
		} else if a.snap != nil {
			topo.InitialNodes = max(0, topo.FinalNodes-topo.NodesAddedMidFlight)
		}
	}
	topo.MutationScore = topo.TotalSurgeryActions + topo.NodesAddedMidFlight + topo.NodesRemovedMidFlight
}

// streamBoardTelemetry aggregates board counts and mid-flight DAG topology one
// bounded page at a time so GET /api/swarms/{id}/telemetry never materializes
// up to 100k BoardEntry structs in a single slice.
func (s *Server) streamBoardTelemetry(swarmID string, snap *swarm.SwarmSnapshot, rollup *SwarmTelemetryRollup) {
	const (
		pageLimit = 500
		maxPages  = 200
	)
	unreadFalse := false
	tailFalse := false
	agg := newBoardTelemetryAggregator(snap)
	var sinceSeq uint64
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
		for i := range res.Entries {
			agg.add(res.Entries[i])
		}
		if !res.HasMore || res.NextSinceSeq <= sinceSeq {
			break
		}
		sinceSeq = res.NextSinceSeq
	}
	agg.applyTo(rollup)
}

func isTerminalSwarmStatus(status string) bool {
	if len(status) > 2048 || !isPrintableASCIISwarmStatus(status) {
		return true
	}
	in := DefaultDecideTerminalSwarmStatusInput()
	in.Status = status
	res, err := DecideTerminalSwarmStatus(in)
	return err == nil && res == "yes"
}

func isPrintableASCIISwarmStatus(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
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

	topo := swarm.ComputeDAGTopology(snap, boardEntries)
	rollup.DAGTopology = &topo

	for _, ev := range snap.Attention {
		if strings.TrimSpace(ev.Kind) != "" {
			rollup.AttentionKindCounts[telemetry.SanitizeOrOther(ev.Kind)]++
		}
	}

	return rollup
}
