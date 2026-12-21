package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

const (
	defaultGraphTopN            = 10
	defaultJevDisagreements     = 20
	defaultJevReportTimeout     = 60 * time.Second
	defaultJevReplayTimeout     = 15 * time.Minute
	maxCLIOutputJSONBytes       = 32 << 20
	offlineFallbackHeaderTag    = "offline"
	taperCategoryThinkingEffort = "thinking_effort"
	taperCategoryModelTier      = "model_tier"
)

type httpStatusError struct {
	StatusCode int
	Body       string
}

func (e *httpStatusError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Body)
}

type jevDeps struct {
	loadRuntime  func() (*mcp.RuntimeInfo, error)
	httpClient   *http.Client
	replayClient *http.Client
	resolveBin   func() (string, error)
	execRunner   func(ctx context.Context, bin string, args []string) ([]byte, error)
}

func defaultJevDeps() jevDeps {
	return jevDeps{
		loadRuntime:  loadRuntime,
		httpClient:   dagHTTPClient,
		replayClient: dagVerifyHTTPClient,
		resolveBin:   resolveSiblingDagRunner,
		execRunner:   execDagRunnerCommand,
	}
}

func (d jevDeps) withDefaults() jevDeps {
	def := defaultJevDeps()
	if d.loadRuntime == nil {
		d.loadRuntime = def.loadRuntime
	}
	if d.httpClient == nil {
		d.httpClient = def.httpClient
	}
	if d.replayClient == nil {
		d.replayClient = def.replayClient
	}
	if d.resolveBin == nil {
		d.resolveBin = def.resolveBin
	}
	if d.execRunner == nil {
		d.execRunner = def.execRunner
	}
	return d
}

// --- JSON DTOs decoupled from internal/decisions and internal/swarm to preserve 0 B SQLite deps ---

type graphIntPercentilesDTO struct {
	Count int     `json:"count"`
	Min   int     `json:"min"`
	P50   int     `json:"p50"`
	P90   int     `json:"p90"`
	P95   int     `json:"p95"`
	Max   int     `json:"max"`
	Sum   int64   `json:"sum"`
	Mean  float64 `json:"mean"`
}

type graphPercentilesDTO struct {
	InitialNodes             graphIntPercentilesDTO `json:"initial_nodes"`
	FinalNodes               graphIntPercentilesDTO `json:"final_nodes"`
	DAGDepth                 graphIntPercentilesDTO `json:"dag_depth"`
	MaxPathEdges             graphIntPercentilesDTO `json:"max_path_edges"`
	DAGEdges                 graphIntPercentilesDTO `json:"dag_edges"`
	GateDepEdges             graphIntPercentilesDTO `json:"gate_dep_edges"`
	ContextRefEdges          graphIntPercentilesDTO `json:"context_ref_edges"`
	MaxWidth                 graphIntPercentilesDTO `json:"max_width"`
	RootCount                graphIntPercentilesDTO `json:"root_count"`
	LeafCount                graphIntPercentilesDTO `json:"leaf_count"`
	MaxInDegree              graphIntPercentilesDTO `json:"max_in_degree"`
	MaxOutDegree             graphIntPercentilesDTO `json:"max_out_degree"`
	NodesAddedMidFlight      graphIntPercentilesDTO `json:"nodes_added_mid_flight"`
	NodesRemovedMidFlight    graphIntPercentilesDTO `json:"nodes_removed_mid_flight"`
	PlanRevisionWaves        graphIntPercentilesDTO `json:"plan_revision_waves"`
	SurgeryActions           graphIntPercentilesDTO `json:"surgery_actions"`
	CoordinatorMidRunActions graphIntPercentilesDTO `json:"coordinator_mid_run_actions"`
}

type dagTopologyDTO struct {
	DAGDepth                 int            `json:"dag_depth"`
	MaxPathEdges             int            `json:"max_path_edges"`
	DAGEdges                 int            `json:"dag_edges"`
	GateDepEdges             int            `json:"gate_dep_edges"`
	ContextRefEdges          int            `json:"context_ref_edges"`
	MaxWidth                 int            `json:"max_width"`
	RootCount                int            `json:"root_count"`
	LeafCount                int            `json:"leaf_count"`
	MaxInDegree              int            `json:"max_in_degree"`
	MaxOutDegree             int            `json:"max_out_degree"`
	HasCycle                 bool           `json:"has_cycle"`
	InitialNodes             int            `json:"initial_nodes"`
	FinalNodes               int            `json:"final_nodes"`
	NodesAddedMidFlight      int            `json:"nodes_added_mid_flight"`
	NodesRemovedMidFlight    int            `json:"nodes_removed_mid_flight"`
	PlanRevisionWaves        int            `json:"plan_revision_waves"`
	SurgeryCounts            map[string]int `json:"surgery_counts"`
	TotalSurgeryActions      int            `json:"total_surgery_actions"`
	CoordinatorMidRunActions int            `json:"coordinator_mid_run_actions"`
	MutationScore            int            `json:"mutation_score"`
	RemovedStatusCounts      map[string]int `json:"removed_status_counts"`
}

type swarmGraphRecordDTO struct {
	SwarmID         string         `json:"swarm_id"`
	Status          string         `json:"status"`
	LineageDepth    int            `json:"lineage_depth"`
	Backend         string         `json:"backend"`
	WallClockMs     int64          `json:"wall_clock_ms"`
	MemberCount     int            `json:"member_count"`
	AccordCount     int            `json:"accord_count"`
	BoardEntryCount int            `json:"board_entry_count"`
	BlackboardCount int            `json:"blackboard_count"`
	Topology        dagTopologyDTO `json:"topology"`
}

type graphScanErrorDTO struct {
	SwarmID string `json:"swarm_id"`
	Error   string `json:"error"`
}

type graphMetricsLeaderboardDTO struct {
	SwarmsDir                     string                `json:"swarms_dir"`
	SwarmCount                    int                   `json:"swarm_count"`
	SkippedCount                  int                   `json:"skipped_count"`
	ScanErrors                    []graphScanErrorDTO   `json:"scan_errors"`
	Percentiles                   graphPercentilesDTO   `json:"percentiles"`
	DepthHistogram                map[int]int           `json:"depth_histogram"`
	LineageDepthHistogram         map[int]int           `json:"lineage_depth_histogram"`
	TopLargest                    []swarmGraphRecordDTO `json:"top_largest"`
	TopDeepest                    []swarmGraphRecordDTO `json:"top_deepest"`
	TopMostMutated                []swarmGraphRecordDTO `json:"top_most_mutated"`
	SwarmStatusCounts             map[string]int        `json:"swarm_status_counts"`
	TaskStatusCounts              map[string]int        `json:"task_status_counts"`
	SurgeryActionCounts           map[string]int        `json:"surgery_action_counts"`
	RemovedStatusCounts           map[string]int        `json:"removed_status_counts"`
	BackendCounts                 map[string]int        `json:"backend_counts"`
	CycleSwarmCount               int                   `json:"cycle_swarm_count"`
	MutatedSwarmCount             int                   `json:"mutated_swarm_count"`
	TotalInitialNodes             int                   `json:"total_initial_nodes"`
	TotalFinalNodes               int                   `json:"total_final_nodes"`
	TotalDAGEdges                 int                   `json:"total_dag_edges"`
	TotalGateDepEdges             int                   `json:"total_gate_dep_edges"`
	TotalContextRefEdges          int                   `json:"total_context_ref_edges"`
	TotalNodesAddedMidFlight      int                   `json:"total_nodes_added_mid_flight"`
	TotalNodesRemovedMidFlight    int                   `json:"total_nodes_removed_mid_flight"`
	TotalPlanRevisionWaves        int                   `json:"total_plan_revision_waves"`
	TotalSurgeryActions           int                   `json:"total_surgery_actions"`
	TotalCoordinatorMidRunActions int                   `json:"total_coordinator_mid_run_actions"`
	TotalBoardEntries             int                   `json:"total_board_entries"`
	TotalBlackboardEntries        int                   `json:"total_blackboard_entries"`
}

type disagreementRecordDTO struct {
	CreatedAt      time.Time `json:"created_at"`
	DecisionID     string    `json:"decision_id"`
	Hook           string    `json:"hook"`
	Model          string    `json:"model"`
	QuestionType   string    `json:"question_type"`
	PredictedLabel string    `json:"predicted_label"`
	BaselineLabel  string    `json:"baseline_label"`
	ActualLabel    string    `json:"actual_label"`
	TargetLabel    string    `json:"target_label"`
	SwarmID        string    `json:"swarm_id"`
	TaskName       string    `json:"task_name"`
	Confidence     float64   `json:"confidence"`
}

type abArmStatsDTO struct {
	Model              string  `json:"model"`
	N                  int     `json:"n"`
	ErrorCount         int     `json:"error_count"`
	ErrorRate          float64 `json:"error_rate"`
	P50LatencyMs       float64 `json:"p50_latency_ms"`
	P95LatencyMs       float64 `json:"p95_latency_ms"`
	AgreementPct       float64 `json:"agreement_pct"`
	OutcomeAccuracyPct float64 `json:"outcome_accuracy_pct"`
	PrecisionHiConf    float64 `json:"precision_hi_conf"`
	Brier              float64 `json:"brier"`
	ECE                float64 `json:"ece"`
}

type abDeltaDTO struct {
	AgreementPct       float64 `json:"agreement_pct"`
	OutcomeAccuracyPct float64 `json:"outcome_accuracy_pct"`
	PrecisionHiConf    float64 `json:"precision_hi_conf"`
	P50LatencyMs       float64 `json:"p50_latency_ms"`
	P95LatencyMs       float64 `json:"p95_latency_ms"`
	Brier              float64 `json:"brier"`
	ECE                float64 `json:"ece"`
	ErrorRate          float64 `json:"error_rate"`
}

type abComparisonDTO struct {
	V5XS  abArmStatsDTO `json:"v5xs"`
	V4XS  abArmStatsDTO `json:"v4xs"`
	Delta abDeltaDTO    `json:"delta"`
}

type eceBinDTO struct {
	BinIndex      int     `json:"bin_index"`
	Lower         float64 `json:"lower"`
	Upper         float64 `json:"upper"`
	Count         int     `json:"count"`
	AvgConfidence float64 `json:"avg_confidence"`
	Accuracy      float64 `json:"accuracy"`
}

type scorecardDTO struct {
	RecentDisagreements  []disagreementRecordDTO `json:"recent_disagreements"`
	ECEBins              []eceBinDTO             `json:"ece_bins"`
	Hook                 string                  `json:"hook"`
	Verdict              string                  `json:"verdict"`
	VerdictReason        string                  `json:"verdict_reason"`
	AB                   abComparisonDTO         `json:"ab"`
	N                    int                     `json:"n"`
	ErrorCount           int                     `json:"error_count"`
	BlockedCount         int                     `json:"blocked_count"`
	MatchedBaselineCount int                     `json:"matched_baseline_count"`
	AgreementCount       int                     `json:"agreement_count"`
	MatchedOutcomeCount  int                     `json:"matched_outcome_count"`
	OutcomeCorrectCount  int                     `json:"outcome_correct_count"`
	HiConfCount          int                     `json:"hi_conf_count"`
	HiConfCorrectCount   int                     `json:"hi_conf_correct_count"`
	FalseAcceptCount     int                     `json:"false_accept_count"`
	FalseDenyCount       int                     `json:"false_deny_count"`
	ErrorRate            float64                 `json:"error_rate"`
	ErrorRatePct         float64                 `json:"error_rate_pct"`
	P50LatencyMs         float64                 `json:"p50_latency_ms"`
	P95LatencyMs         float64                 `json:"p95_latency_ms"`
	P50Tokens            float64                 `json:"p50_tokens"`
	P95Tokens            float64                 `json:"p95_tokens"`
	AgreementPct         float64                 `json:"agreement_pct"`
	OutcomeAccuracyPct   float64                 `json:"outcome_accuracy_pct"`
	HiConfThreshold      float64                 `json:"hi_conf_threshold"`
	PrecisionHiConf      float64                 `json:"precision_hi_conf"`
	PrecisionHiConfPct   float64                 `json:"precision_hi_conf_pct"`
	FalseAcceptRate      float64                 `json:"false_accept_rate"`
	FalseDenyRate        float64                 `json:"false_deny_rate"`
	Brier                float64                 `json:"brier"`
	ECE                  float64                 `json:"ece"`
}

type runnerStatsDTO struct {
	Enqueued         uint64 `json:"enqueued"`
	Dropped          uint64 `json:"dropped"`
	Completed        uint64 `json:"completed"`
	Errors           uint64 `json:"errors"`
	Fallbacks        uint64 `json:"fallbacks"`
	ABSampled        uint64 `json:"ab_sampled"`
	OutcomesRecorded uint64 `json:"outcomes_recorded"`
	OutcomesDropped  uint64 `json:"outcomes_dropped"`
	QueueDepth       int    `json:"queue_depth"`
	QueueCap         int    `json:"queue_cap"`
	InFlight         int64  `json:"in_flight"`
}

type jevReportResponseDTO struct {
	Source             string                  `json:"source"`
	Experiment         string                  `json:"experiment"`
	Scorecard          scorecardDTO            `json:"scorecard"`
	Experiments        []scorecardDTO          `json:"experiments"`
	Disagreements      []disagreementRecordDTO `json:"disagreements"`
	RunnerStats        *runnerStatsDTO         `json:"runner_stats"`
	SwarmsScanned      int                     `json:"swarms_scanned"`
	SwarmsReplayed     int                     `json:"swarms_replayed"`
	DecisionsEvaluated int                     `json:"decisions_evaluated"`
	DryRun             bool                    `json:"dry_run"`
	Model              string                  `json:"model"`
	ABModel            string                  `json:"ab_model"`
}

type taperArmStatsDTO struct {
	Arm                     string  `json:"arm"`
	Verdict                 string  `json:"verdict"`
	VerdictReason           string  `json:"verdict_reason,omitempty"`
	N                       int     `json:"n"`
	CostValidCount          int     `json:"cost_valid_count"`
	AcceptedCount           int     `json:"accepted_count"`
	Gen1AcceptedCount       int     `json:"gen1_accepted_count"`
	AcceptRatePct           float64 `json:"accept_rate_pct"`
	Gen1AcceptRatePct       float64 `json:"gen1_accept_rate_pct"`
	TotalCostUSD            float64 `json:"total_cost_usd"`
	MeanCostUSD             float64 `json:"mean_cost_usd"`
	MedianCostUSD           float64 `json:"median_cost_usd"`
	TrimmedMeanCostUSD      float64 `json:"trimmed_mean_cost_usd"`
	MeanHeavyCalls          float64 `json:"mean_heavy_calls"`
	MeanTotalCalls          float64 `json:"mean_total_calls"`
	HeavyCallSharePct       float64 `json:"heavy_call_share_pct"`
	MeanThinkingTokens      float64 `json:"mean_thinking_tokens"`
	MeanTotalTokens         float64 `json:"mean_total_tokens"`
	MedianInputTokens       float64 `json:"median_input_tokens"`
	MeanDurationMs          float64 `json:"mean_duration_ms"`
	MedianDurationMs        float64 `json:"median_duration_ms"`
	P50DurationMs           float64 `json:"p50_duration_ms"`
	P95DurationMs           float64 `json:"p95_duration_ms"`
	MeanSwitches            float64 `json:"mean_switches"`
	MeanInterruptOverheadMs float64 `json:"mean_interrupt_overhead_ms"`
	MeanDissents            float64 `json:"mean_dissents"`
	MeanReworks             float64 `json:"mean_reworks"`
	EscalationRatePct       float64 `json:"escalation_rate_pct"`
	CostSavedPct            float64 `json:"cost_saved_pct"`
	MedianCostSavedPct      float64 `json:"median_cost_saved_pct"`
	TrimmedCostSavedPct     float64 `json:"trimmed_cost_saved_pct"`
	HeavyCallReductionPct   float64 `json:"heavy_call_reduction_pct"`
	ThinkingTokenSavedPct   float64 `json:"thinking_token_saved_pct"`
	Gen1AcceptDeltaPct      float64 `json:"gen1_accept_delta_pct"`
	DurationDeltaPct        float64 `json:"duration_delta_pct"`
	CacheHitPct             float64 `json:"cache_hit_pct"`
	TotalCacheBustTokens    int64   `json:"total_cache_bust_tokens"`
	CachePreservedCount     int     `json:"cache_preserved_count"`
	CacheObservedCount      int     `json:"cache_observed_count"`
	DeferredSwitchCount     int     `json:"deferred_switch_count"`
	CanceledCallCount       int     `json:"canceled_call_count"`
}

type taperCohortReportDTO struct {
	Treatments      []taperArmStatsDTO `json:"treatments"`
	Control         taperArmStatsDTO   `json:"control"`
	ExperimentID    string             `json:"experiment_id"`
	Category        string             `json:"category"`
	CheckpointGroup string             `json:"checkpoint_group"`
	Mode            string             `json:"mode,omitempty"`
	Verdict         string             `json:"verdict"`
	VerdictReason   string             `json:"verdict_reason,omitempty"`
	TotalTrials     int                `json:"total_trials"`
}

type taperExperimentReportDTO struct {
	Cohorts               []taperCohortReportDTO `json:"cohorts"`
	CategoryCounts        map[string]int         `json:"category_counts,omitempty"`
	GeneratedAt           time.Time              `json:"generated_at"`
	TotalTrials           int                    `json:"total_trials"`
	CrossCategoryRejected int                    `json:"cross_category_rejected,omitempty"`
	CategoryIsolated      bool                   `json:"category_isolated"`
}

// --- Top-level CLI entrypoints ---

func cmdJev(args []string) {
	if err := runJev(args, os.Stdout, defaultJevDeps()); err != nil {
		fatalf("%v", err)
	}
}

func runSwarmGraphs(args []string, stdout io.Writer) error {
	return runSwarmGraphsWithDeps(args, stdout, defaultJevDeps())
}

func runSwarmGraphsWithDeps(args []string, stdout io.Writer, deps jevDeps) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	deps = deps.withDefaults()

	fs := flag.NewFlagSet("swarm graphs", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	top := fs.Int("top", defaultGraphTopN, "number of top-K swarms per leaderboard")
	mutations := fs.Bool("mutations", false, "highlight mid-flight DAG mutation telemetry")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("usage: dag-ctl swarm graphs [--top N] [--mutations] [--json]: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for swarm graphs: %s", strings.Join(fs.Args(), " "))
	}
	if *top < 0 {
		return errors.New("--top must be non-negative")
	}

	topSet := flagWasSet(fs, "top")
	q := url.Values{}
	if topSet || *top > 0 {
		q.Set("top", strconv.Itoa(*top))
	}
	if *mutations {
		q.Set("mutations", "true")
	}
	apiPath := "/api/telemetry/graphs"
	if enc := q.Encode(); enc != "" {
		apiPath += "?" + enc
	}

	offlineArgs := []string{"--swarm-graphs"}
	if topSet || *top > 0 {
		offlineArgs = append(offlineArgs, "--top", strconv.Itoa(*top))
	}
	if *mutations {
		offlineArgs = append(offlineArgs, "--mutations")
	}

	raw, _, err := fetchJSONWithFallback(deps, deps.httpClient, defaultJevReportTimeout, http.MethodGet, apiPath, nil, offlineArgs)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}

	var lb graphMetricsLeaderboardDTO
	if err := json.Unmarshal(raw, &lb); err != nil {
		return fmt.Errorf("decode graph metrics leaderboard: %w", err)
	}
	renderGraphMetricsLeaderboard(stdout, lb, *top, *mutations)
	return nil
}

func runJev(args []string, stdout io.Writer, deps jevDeps) error {
	if len(args) < 1 {
		return errors.New("usage: dag-ctl jev <report|replay|experiments|policy> [flags]")
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	rest := args[1:]
	switch sub {
	case "report":
		return runJevReportWithDeps(rest, stdout, deps)
	case "replay":
		return runJevReplayWithDeps(rest, stdout, deps)
	case "experiments":
		return runJevExperimentsWithDeps(rest, stdout, deps)
	case "policy":
		return runJevPolicyWithDeps(rest, stdout, deps)
	default:
		return fmt.Errorf("unknown jev subcommand %q (want report|replay|experiments|policy)", sub)
	}
}

func runJevReportWithDeps(args []string, stdout io.Writer, deps jevDeps) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	deps = deps.withDefaults()

	fs := flag.NewFlagSet("jev report", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	experiment := fs.String("experiment", "", "optional experiment/hook ID filter")
	disagreements := fs.Int("disagreements", defaultJevDisagreements, "max disagreement samples to show")
	source := fs.String("source", "all", "evaluation source: all|live|replay")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("usage: dag-ctl jev report [--experiment ID] [--disagreements N] [--source all|live|replay] [--json]: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for jev report: %s", strings.Join(fs.Args(), " "))
	}
	if *disagreements < 0 {
		return errors.New("--disagreements must be non-negative")
	}

	normSource := strings.ToLower(strings.TrimSpace(*source))
	switch normSource {
	case "all", "live", "replay":
	default:
		return fmt.Errorf("invalid --source %q (want all|live|replay)", *source)
	}
	expID := strings.TrimSpace(*experiment)
	disSet := flagWasSet(fs, "disagreements")

	q := url.Values{}
	if expID != "" {
		q.Set("experiment", expID)
	}
	if disSet || *disagreements > 0 {
		q.Set("disagreements", strconv.Itoa(*disagreements))
	}
	q.Set("source", normSource)
	apiPath := "/api/telemetry/jev?" + q.Encode()

	offlineArgs := []string{"--jev-report", "--source", normSource}
	if expID != "" {
		offlineArgs = append(offlineArgs, "--experiment", expID)
	}
	if disSet || *disagreements > 0 {
		offlineArgs = append(offlineArgs, "--disagreements", strconv.Itoa(*disagreements))
	}

	raw, viaOffline, err := fetchJSONWithFallback(deps, deps.httpClient, defaultJevReportTimeout, http.MethodGet, apiPath, nil, offlineArgs)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}

	resp, err := decodeJevResponse(raw)
	if err != nil {
		return fmt.Errorf("decode jev report: %w", err)
	}
	if resp.Source == "" {
		resp.Source = normSource
	}
	if resp.Experiment == "" {
		resp.Experiment = expID
	}
	renderJevReport(stdout, resp, *disagreements, viaOffline, false)
	return nil
}

func runJevReplayWithDeps(args []string, stdout io.Writer, deps jevDeps) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	deps = deps.withDefaults()

	fs := flag.NewFlagSet("jev replay", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	swarmsDir := fs.String("swarms-dir", "", "swarms directory to replay (default: sidecar swarms dir)")
	experiments := fs.String("experiments", "", "comma-separated experiment/hook IDs to replay")
	limit := fs.Int("limit", 0, "max number of historical swarms to replay (0 = default)")
	model := fs.String("model", "", "primary Beyond Decisions model override")
	abModel := fs.String("ab-model", "", "A/B baseline model override")
	dryRun := fs.Bool("dry-run", false, "run replay feature/prompt extraction without remote RPCs")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("usage: dag-ctl jev replay [--swarms-dir DIR] [--experiments CSV] [--limit N] [--model M] [--ab-model M] [--dry-run] [--json]: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for jev replay: %s", strings.Join(fs.Args(), " "))
	}
	if *limit < 0 {
		return errors.New("--limit must be non-negative")
	}

	dirArg := strings.TrimSpace(*swarmsDir)
	if dirArg != "" {
		if abs, err := filepath.Abs(dirArg); err == nil {
			dirArg = abs
		}
	}
	expList := splitCSVFlags([]string{*experiments})
	modelArg := strings.TrimSpace(*model)
	abModelArg := strings.TrimSpace(*abModel)

	reqPayload := map[string]any{"dry_run": *dryRun}
	offlineArgs := []string{"--jev-replay"}
	addStrOpt := func(key, flagName, val string) {
		if val != "" {
			reqPayload[key] = val
			offlineArgs = append(offlineArgs, flagName, val)
		}
	}
	addStrOpt("swarms_dir", "--swarms-dir", dirArg)
	if len(expList) > 0 {
		reqPayload["experiments"] = expList
		offlineArgs = append(offlineArgs, "--experiments", strings.Join(expList, ","))
	}
	if *limit > 0 {
		reqPayload["limit"] = *limit
		offlineArgs = append(offlineArgs, "--limit", strconv.Itoa(*limit))
	}
	addStrOpt("model", "--model", modelArg)
	addStrOpt("ab_model", "--ab-model", abModelArg)
	if *dryRun {
		offlineArgs = append(offlineArgs, "--dry-run")
	}

	raw, viaOffline, err := fetchJSONWithFallback(deps, deps.replayClient, defaultJevReplayTimeout, http.MethodPost, "/api/telemetry/jev/replay", reqPayload, offlineArgs)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}

	resp, err := decodeJevResponse(raw)
	if err != nil {
		return fmt.Errorf("decode jev replay response: %w", err)
	}
	renderJevReport(stdout, resp, defaultJevDisagreements, viaOffline, true)
	return nil
}

func runJevExperimentsWithDeps(args []string, stdout io.Writer, deps jevDeps) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	deps = deps.withDefaults()

	fs := flag.NewFlagSet("jev experiments", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	experimentID := fs.String("experiment-id", "", "optional experiment ID filter")
	category := fs.String("category", "", "optional category filter: thinking_effort|model_tier")
	checkpointGroup := fs.String("checkpoint-group", "", "optional checkpoint group filter")
	since := fs.String("since", "", "optional RFC3339 lower-bound timestamp filter")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("usage: dag-ctl jev experiments [--experiment-id ID] [--category thinking_effort|model_tier] [--checkpoint-group G] [--since RFC3339] [--json]: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for jev experiments: %s", strings.Join(fs.Args(), " "))
	}

	expID := strings.TrimSpace(*experimentID)
	normCat := strings.ToLower(strings.TrimSpace(*category))
	if normCat != "" && normCat != taperCategoryThinkingEffort && normCat != taperCategoryModelTier {
		return fmt.Errorf("invalid --category %q (want %s|%s)", *category, taperCategoryThinkingEffort, taperCategoryModelTier)
	}
	normGroup := strings.ToLower(strings.TrimSpace(*checkpointGroup))
	sinceStr := strings.TrimSpace(*since)
	if sinceStr != "" {
		if _, err := time.Parse(time.RFC3339Nano, sinceStr); err != nil {
			return fmt.Errorf("invalid --since %q (want RFC3339 timestamp): %w", sinceStr, err)
		}
	}

	q := url.Values{}
	offlineArgs := []string{"--jev-experiments"}
	for _, f := range []struct {
		queryKey string
		flagName string
		val      string
	}{
		{"experiment_id", "--experiment", expID},
		{"category", "--category", normCat},
		{"checkpoint_group", "--checkpoint-group", normGroup},
		{"since", "--since", sinceStr},
	} {
		if f.val != "" {
			q.Set(f.queryKey, f.val)
			offlineArgs = append(offlineArgs, f.flagName, f.val)
		}
	}
	apiPath := "/api/telemetry/jev/experiments"
	if enc := q.Encode(); enc != "" {
		apiPath += "?" + enc
	}

	raw, viaOffline, err := fetchJSONWithFallback(deps, deps.httpClient, defaultJevReportTimeout, http.MethodGet, apiPath, nil, offlineArgs)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}

	var rep taperExperimentReportDTO
	if err := json.Unmarshal(raw, &rep); err != nil {
		return fmt.Errorf("decode jev experiments report: %w", err)
	}
	renderJevExperimentsReport(stdout, rep, viaOffline)
	return nil
}

func flagWasSet(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

// --- HTTP primary path + graceful offline sibling dag-runner fallback ---

func fetchJSONWithFallback(
	deps jevDeps,
	client *http.Client,
	offlineTimeout time.Duration,
	method string,
	apiPath string,
	body any,
	offlineArgs []string,
) (raw []byte, viaOffline bool, err error) {
	var primaryErr error
	rt, rtErr := deps.loadRuntime()
	if rtErr == nil && rt != nil && rt.Port > 0 {
		raw, primaryErr = doJevSidecarHTTP(client, rt, method, apiPath, body)
		if primaryErr == nil {
			return raw, false, nil
		}
		if !shouldFallbackToRunner(primaryErr) {
			return nil, false, primaryErr
		}
	} else if rtErr != nil {
		primaryErr = rtErr
	} else {
		primaryErr = errors.New("dag-runner runtime unavailable")
	}

	bin, binErr := deps.resolveBin()
	if binErr != nil {
		return nil, false, fmt.Errorf("%v; offline fallback unavailable: %w", primaryErr, binErr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), offlineTimeout)
	defer cancel()
	out, execErr := deps.execRunner(ctx, bin, offlineArgs)
	if execErr != nil {
		return nil, false, fmt.Errorf("sidecar HTTP failed (%v); offline dag-runner fallback failed: %w", primaryErr, execErr)
	}
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return nil, false, fmt.Errorf("offline dag-runner returned invalid JSON (%d bytes): %s", len(trimmed), shortStr(string(trimmed), 240))
	}
	return trimmed, true, nil
}

func doJevSidecarHTTP(client *http.Client, rt *mcp.RuntimeInfo, method, apiPath string, body any) ([]byte, error) {
	if client == nil {
		client = dagHTTPClient
	}
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, fmt.Sprintf("http://127.0.0.1:%d%s", rt.Port, apiPath), rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(rt.Token) != "" {
		req.Header.Set("X-Sidecar-Token", rt.Token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, readErr := io.ReadAll(io.LimitReader(resp.Body, maxCLIOutputJSONBytes))
	if readErr != nil {
		return nil, readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &httpStatusError{
			StatusCode: resp.StatusCode,
			Body:       strings.TrimSpace(string(out)),
		}
	}
	return bytes.TrimSpace(out), nil
}

func shouldFallbackToRunner(err error) bool {
	if err == nil {
		return false
	}
	var stErr *httpStatusError
	if errors.As(err, &stErr) {
		return stErr.StatusCode == http.StatusNotFound
	}
	return true
}

func isExecutableRegularFile(p string) bool {
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Mode()&0o111 != 0
}

func resolveSiblingDagRunner() (string, error) {
	var candidates []string
	addCand := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		cleaned := filepath.Clean(p)
		if !slices.Contains(candidates, cleaned) {
			candidates = append(candidates, cleaned)
		}
	}

	if envBin := strings.TrimSpace(os.Getenv("NECTERE_DAG_RUNNER")); envBin != "" {
		addCand(envBin)
	}
	for _, rootEnv := range []string{"PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT"} {
		if root := strings.TrimSpace(os.Getenv(rootEnv)); root != "" {
			addCand(filepath.Join(root, "sidecars", "dag_runner", "dag-runner"))
			addCand(filepath.Join(root, "bin", "dag-runner"))
		}
	}
	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		exeDir := filepath.Dir(filepath.Clean(exe))
		addCand(filepath.Join(exeDir, "dag-runner"))
		addCand(filepath.Join(exeDir, "..", "sidecars", "dag_runner", "dag-runner"))
		addCand(filepath.Join(exeDir, "..", "..", "sidecars", "dag_runner", "dag-runner"))
	}
	if binDir := strings.TrimSpace(os.Getenv("NECTERE_BIN_DIR")); binDir != "" {
		addCand(filepath.Join(binDir, "dag-runner"))
	}

	for _, cand := range candidates {
		if isExecutableRegularFile(cand) {
			return cand, nil
		}
	}
	if found, err := exec.LookPath("dag-runner"); err == nil && isExecutableRegularFile(found) {
		return found, nil
	}
	return "", fmt.Errorf("unable to locate executable sibling dag-runner (checked %v and PATH)", candidates)
}

func execDagRunnerCommand(ctx context.Context, bin string, args []string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, bin, args...)
	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	if err := cmd.Run(); err != nil {
		errTail := strings.TrimSpace(stderrBuf.String())
		if errTail != "" {
			return nil, fmt.Errorf("%s %s: %w (%s)", filepath.Base(bin), strings.Join(args, " "), err, shortStr(errTail, 300))
		}
		return nil, fmt.Errorf("%s %s: %w", filepath.Base(bin), strings.Join(args, " "), err)
	}
	return stdoutBuf.Bytes(), nil
}

// --- Decoding & ASCII Rendering ---

func decodeJevResponse(raw []byte) (jevReportResponseDTO, error) {
	var resp jevReportResponseDTO
	if err := json.Unmarshal(raw, &resp); err != nil {
		return jevReportResponseDTO{}, err
	}
	// Tolerate a bare Scorecard JSON payload if an older endpoint returns Scorecard directly.
	if len(resp.Experiments) == 0 && resp.Scorecard.N == 0 && resp.Scorecard.Verdict == "" {
		var single scorecardDTO
		if json.Unmarshal(raw, &single) == nil && (single.N > 0 || single.Verdict != "" || single.Hook != "") {
			resp.Scorecard = single
		}
	}
	return resp, nil
}

type asciiColumn struct {
	header     string
	rightAlign bool
}

func renderASCIITable(w io.Writer, cols []asciiColumn, rows [][]string) {
	widths := make([]int, len(cols))
	for i, c := range cols {
		widths[i] = len(c.header)
	}
	for _, r := range rows {
		if len(r) == 0 {
			continue // separator marker
		}
		for i := 0; i < len(cols) && i < len(r); i++ {
			if len(r[i]) > widths[i] {
				widths[i] = len(r[i])
			}
		}
	}

	writeRow := func(cells []string, isHeader bool) {
		for i, c := range cols {
			if i > 0 {
				fmt.Fprint(w, " | ")
			}
			val := ""
			if i < len(cells) {
				val = cells[i]
			}
			if !isHeader && c.rightAlign {
				fmt.Fprintf(w, "%*s", widths[i], val)
			} else {
				fmt.Fprintf(w, "%-*s", widths[i], val)
			}
		}
		fmt.Fprintln(w)
	}

	writeSep := func() {
		for i := range cols {
			if i > 0 {
				fmt.Fprint(w, "-+-")
			}
			fmt.Fprint(w, strings.Repeat("-", widths[i]))
		}
		fmt.Fprintln(w)
	}

	headers := make([]string, len(cols))
	for i, c := range cols {
		headers[i] = c.header
	}
	writeRow(headers, true)
	writeSep()
	for _, r := range rows {
		if len(r) == 0 {
			writeSep()
			continue
		}
		writeRow(r, false)
	}
}

func renderJevReport(w io.Writer, resp jevReportResponseDTO, disagreementLimit int, viaOffline, isReplay bool) {
	modeLabel := "live-http"
	if viaOffline {
		modeLabel = offlineFallbackHeaderTag
	}
	if isReplay {
		fmt.Fprintf(w, "Jev Historical Replay (%s): swarms_scanned=%d swarms_replayed=%d decisions_evaluated=%d dry_run=%t",
			modeLabel, resp.SwarmsScanned, resp.SwarmsReplayed, resp.DecisionsEvaluated, resp.DryRun)
		if resp.Model != "" {
			fmt.Fprintf(w, " model=%s", resp.Model)
		}
		if resp.ABModel != "" {
			fmt.Fprintf(w, " ab_model=%s", resp.ABModel)
		}
		fmt.Fprintln(w)
	} else {
		fmt.Fprintf(w, "Jev Shadow Scorecard (%s): source=%s experiment=%s\n",
			modeLabel, nonEmptyStr(resp.Source, "all"), nonEmptyStr(resp.Experiment, "all"))
		if rs := resp.RunnerStats; rs != nil && (rs.Enqueued > 0 || rs.Completed > 0 || rs.Errors > 0 || rs.Dropped > 0) {
			fmt.Fprintf(w, "RunnerStats: enqueued=%d completed=%d errors=%d fallbacks=%d ab_sampled=%d dropped=%d outcomes_ok=%d queue=%d/%d in_flight=%d\n",
				rs.Enqueued, rs.Completed, rs.Errors, rs.Fallbacks, rs.ABSampled, rs.Dropped,
				rs.OutcomesRecorded, rs.QueueDepth, rs.QueueCap, rs.InFlight)
		}
	}

	cols := []asciiColumn{
		{header: "Experiment"},
		{header: "N", rightAlign: true},
		{header: "p50/p95 ms", rightAlign: true},
		{header: "Agree%", rightAlign: true},
		{header: "HiConf Prec", rightAlign: true},
		{header: "FalsePos%", rightAlign: true},
		{header: "Brier", rightAlign: true},
		{header: "ECE", rightAlign: true},
		{header: "A/B"},
		{header: "Verdict"},
	}

	var rows [][]string
	var verdictNotes []string
	appendScorecardRow := func(label string, sc scorecardDTO) {
		rows = append(rows, formatScorecardRow(label, sc))
		if strings.TrimSpace(sc.VerdictReason) != "" {
			verdictNotes = append(verdictNotes, fmt.Sprintf("  %-15s [%s] %s", label, nonEmptyStr(sc.Verdict, "-"), sc.VerdictReason))
		}
	}

	if len(resp.Experiments) > 0 {
		for _, exp := range resp.Experiments {
			label := nonEmptyStr(exp.Hook, nonEmptyStr(resp.Experiment, "overall"))
			appendScorecardRow(label, exp)
		}
		showOverall := resp.Scorecard.N > 0 && (len(resp.Experiments) > 1 ||
			(resp.Experiments[0].Hook != "" && resp.Scorecard.Hook != resp.Experiments[0].Hook))
		if showOverall {
			rows = append(rows, nil) // separator line
			appendScorecardRow(nonEmptyStr(resp.Scorecard.Hook, "overall"), resp.Scorecard)
		}
	} else {
		sc := resp.Scorecard
		if sc.Verdict == "" && sc.N == 0 {
			sc.Verdict = "INSUFFICIENT_DATA"
		}
		label := nonEmptyStr(sc.Hook, nonEmptyStr(resp.Experiment, "overall"))
		appendScorecardRow(label, sc)
	}

	fmt.Fprintln(w)
	renderASCIITable(w, cols, rows)

	if len(verdictNotes) > 0 {
		fmt.Fprintln(w, "\nVerdict Notes:")
		for _, note := range verdictNotes {
			fmt.Fprintln(w, note)
		}
	}

	if disagreementLimit != 0 {
		disagrees := collectUniqueDisagreements(resp, disagreementLimit)
		fmt.Fprintf(w, "\nDisagreement Samples (%d):\n", len(disagrees))
		if len(disagrees) == 0 {
			fmt.Fprintln(w, "  (none)")
		} else {
			for _, d := range disagrees {
				target := nonEmptyStr(d.TargetLabel, nonEmptyStr(d.ActualLabel, d.BaselineLabel))
				extra := ""
				if d.SwarmID != "" {
					extra += " swarm=" + d.SwarmID
				}
				if d.TaskName != "" {
					extra += " task=" + d.TaskName
				}
				if d.Model != "" {
					extra += " model=" + d.Model
				}
				fmt.Fprintf(w, "  [%-14s] id=%-16s pred=%-16s target=%-16s conf=%.2f%s\n",
					nonEmptyStr(d.Hook, "-"), shortStr(nonEmptyStr(d.DecisionID, "-"), 16),
					nonEmptyStr(d.PredictedLabel, "-"), nonEmptyStr(target, "-"), d.Confidence, extra)
			}
		}
	}
}

func formatScorecardRow(label string, sc scorecardDTO) []string {
	latStr := "-"
	if sc.N > 0 {
		latStr = fmt.Sprintf("%.0f/%.0f", sc.P50LatencyMs, sc.P95LatencyMs)
	}
	agreeStr := "-"
	if sc.MatchedBaselineCount > 0 {
		agreeStr = fmt.Sprintf("%.1f%%", sc.AgreementPct)
	} else if sc.MatchedOutcomeCount > 0 {
		agreeStr = fmt.Sprintf("%.1f%%*", sc.OutcomeAccuracyPct)
	}
	hiConfStr := "-"
	if sc.HiConfCount > 0 {
		pct := sc.PrecisionHiConfPct
		if pct == 0 && sc.PrecisionHiConf > 0 {
			pct = sc.PrecisionHiConf * 100.0
		}
		hiConfStr = fmt.Sprintf("%.1f%%", pct)
	}
	falsePosStr := "-"
	if sc.MatchedBaselineCount > 0 || sc.MatchedOutcomeCount > 0 {
		falsePosStr = fmt.Sprintf("%.1f%%", sc.FalseAcceptRate*100.0)
	}
	brierStr := "-"
	eceStr := "-"
	if len(sc.ECEBins) > 0 || sc.MatchedBaselineCount > 0 || sc.MatchedOutcomeCount > 0 {
		brierStr = fmt.Sprintf("%.3f", sc.Brier)
		eceStr = fmt.Sprintf("%.3f", sc.ECE)
	}
	abStr := formatABColumn(sc)
	verdictStr := nonEmptyStr(sc.Verdict, "-")
	return []string{
		label,
		strconv.Itoa(sc.N),
		latStr,
		agreeStr,
		hiConfStr,
		falsePosStr,
		brierStr,
		eceStr,
		abStr,
		verdictStr,
	}
}

func formatABColumn(sc scorecardDTO) string {
	v5 := sc.AB.V5XS.N
	v4 := sc.AB.V4XS.N
	switch {
	case v5 > 0 && v4 > 0:
		delta := sc.AB.Delta.AgreementPct
		if delta == 0 && sc.AB.Delta.OutcomeAccuracyPct != 0 {
			delta = sc.AB.Delta.OutcomeAccuracyPct
		}
		return fmt.Sprintf("%+.1f%% (%d/%d)", delta, v5, v4)
	case v5 > 0:
		return fmt.Sprintf("v5:%d/v4:0", v5)
	case v4 > 0:
		return fmt.Sprintf("v5:0/v4:%d", v4)
	default:
		return "-"
	}
}

func collectUniqueDisagreements(resp jevReportResponseDTO, limit int) []disagreementRecordDTO {
	seen := make(map[string]struct{})
	var out []disagreementRecordDTO
	appendItem := func(d disagreementRecordDTO) {
		key := d.DecisionID
		if key == "" {
			key = d.Hook + "|" + d.SwarmID + "|" + d.TaskName + "|" + d.PredictedLabel + "|" + d.TargetLabel
		}
		if _, exists := seen[key]; exists {
			return
		}
		seen[key] = struct{}{}
		out = append(out, d)
	}
	for _, d := range resp.Disagreements {
		appendItem(d)
	}
	for _, d := range resp.Scorecard.RecentDisagreements {
		appendItem(d)
	}
	for _, exp := range resp.Experiments {
		for _, d := range exp.RecentDisagreements {
			appendItem(d)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func renderGraphMetricsLeaderboard(w io.Writer, lb graphMetricsLeaderboardDTO, topN int, focusMutations bool) {
	fmt.Fprintf(w, "Swarm Graph Metrics: swarms=%d skipped=%d mutated=%d cycles=%d",
		lb.SwarmCount, lb.SkippedCount, lb.MutatedSwarmCount, lb.CycleSwarmCount)
	if lb.SwarmsDir != "" {
		fmt.Fprintf(w, " dir=%s", lb.SwarmsDir)
	}
	fmt.Fprintln(w)
	fmt.Fprintf(w, "Totals: init_nodes=%d final_nodes=%d dag_edges=%d gate_deps=%d ctx_refs=%d added_mid=%d removed_mid=%d rev_waves=%d surgery=%d coord_mid=%d\n",
		lb.TotalInitialNodes, lb.TotalFinalNodes, lb.TotalDAGEdges, lb.TotalGateDepEdges, lb.TotalContextRefEdges,
		lb.TotalNodesAddedMidFlight, lb.TotalNodesRemovedMidFlight, lb.TotalPlanRevisionWaves,
		lb.TotalSurgeryActions, lb.TotalCoordinatorMidRunActions)

	type pRow struct {
		name string
		p    graphIntPercentilesDTO
	}
	shapeRows := []pRow{
		{"final_nodes", lb.Percentiles.FinalNodes},
		{"initial_nodes", lb.Percentiles.InitialNodes},
		{"dag_depth", lb.Percentiles.DAGDepth},
		{"max_path_edges", lb.Percentiles.MaxPathEdges},
		{"dag_edges", lb.Percentiles.DAGEdges},
		{"gate_dep_edges", lb.Percentiles.GateDepEdges},
		{"context_ref_edges", lb.Percentiles.ContextRefEdges},
		{"max_width", lb.Percentiles.MaxWidth},
		{"root_count", lb.Percentiles.RootCount},
		{"leaf_count", lb.Percentiles.LeafCount},
		{"max_in_degree", lb.Percentiles.MaxInDegree},
		{"max_out_degree", lb.Percentiles.MaxOutDegree},
	}
	mutRows := []pRow{
		{"nodes_added_mid", lb.Percentiles.NodesAddedMidFlight},
		{"nodes_removed_mid", lb.Percentiles.NodesRemovedMidFlight},
		{"plan_rev_waves", lb.Percentiles.PlanRevisionWaves},
		{"surgery_actions", lb.Percentiles.SurgeryActions},
		{"coord_mid_actions", lb.Percentiles.CoordinatorMidRunActions},
	}

	orderedMetrics := append(shapeRows, mutRows...)
	if focusMutations {
		orderedMetrics = append(mutRows, shapeRows...)
	}

	pCols := []asciiColumn{
		{header: "Metric"},
		{header: "N", rightAlign: true},
		{header: "Min", rightAlign: true},
		{header: "p50", rightAlign: true},
		{header: "p90", rightAlign: true},
		{header: "p95", rightAlign: true},
		{header: "Max", rightAlign: true},
		{header: "Mean", rightAlign: true},
	}
	pTableRows := make([][]string, 0, len(orderedMetrics))
	for _, m := range orderedMetrics {
		pTableRows = append(pTableRows, []string{
			m.name,
			strconv.Itoa(m.p.Count),
			strconv.Itoa(m.p.Min),
			strconv.Itoa(m.p.P50),
			strconv.Itoa(m.p.P90),
			strconv.Itoa(m.p.P95),
			strconv.Itoa(m.p.Max),
			fmt.Sprintf("%.2f", m.p.Mean),
		})
	}
	fmt.Fprintln(w)
	renderASCIITable(w, pCols, pTableRows)

	if s := formatSortedCounts(lb.DepthHistogram); s != "" {
		fmt.Fprintf(w, "\nDepth Histogram: %s\n", s)
	}
	if s := formatSortedCounts(lb.LineageDepthHistogram); s != "" {
		fmt.Fprintf(w, "Lineage Depth:   %s\n", s)
	}
	if s := formatSortedCounts(lb.SwarmStatusCounts); s != "" {
		fmt.Fprintf(w, "Swarm Statuses:  %s\n", s)
	}
	if s := formatSortedCounts(lb.TaskStatusCounts); s != "" {
		fmt.Fprintf(w, "Task Statuses:   %s\n", s)
	}
	if s := formatSortedCounts(lb.BackendCounts); s != "" {
		fmt.Fprintf(w, "Backends:        %s\n", s)
	}
	if s := formatSortedCounts(lb.SurgeryActionCounts); s != "" {
		fmt.Fprintf(w, "Surgery Actions: %s\n", s)
	}
	if s := formatSortedCounts(lb.RemovedStatusCounts); s != "" {
		fmt.Fprintf(w, "Removed Status:  %s\n", s)
	}

	renderTopSection := func(title string, recs []swarmGraphRecordDTO) {
		if len(recs) == 0 {
			return
		}
		if topN > 0 && len(recs) > topN {
			recs = recs[:topN]
		}
		fmt.Fprintf(w, "\n%s (%d):\n", title, len(recs))
		tCols := []asciiColumn{
			{header: "SwarmID"},
			{header: "Status"},
			{header: "Init->Final", rightAlign: true},
			{header: "Depth", rightAlign: true},
			{header: "Width", rightAlign: true},
			{header: "Edges", rightAlign: true},
			{header: "+/-Mid", rightAlign: true},
			{header: "Waves", rightAlign: true},
			{header: "Surgery", rightAlign: true},
			{header: "MutScore", rightAlign: true},
		}
		tRows := make([][]string, 0, len(recs))
		for _, rec := range recs {
			tp := rec.Topology
			tRows = append(tRows, []string{
				rec.SwarmID,
				nonEmptyStr(rec.Status, "-"),
				fmt.Sprintf("%d->%d", tp.InitialNodes, tp.FinalNodes),
				strconv.Itoa(tp.DAGDepth),
				strconv.Itoa(tp.MaxWidth),
				strconv.Itoa(tp.DAGEdges),
				fmt.Sprintf("+%d/-%d", tp.NodesAddedMidFlight, tp.NodesRemovedMidFlight),
				strconv.Itoa(tp.PlanRevisionWaves),
				strconv.Itoa(tp.TotalSurgeryActions),
				strconv.Itoa(tp.MutationScore),
			})
		}
		renderASCIITable(w, tCols, tRows)
	}

	if focusMutations {
		renderTopSection("Top Most Mutated Swarms", lb.TopMostMutated)
		renderTopSection("Top Largest Swarms", lb.TopLargest)
		renderTopSection("Top Deepest Swarms", lb.TopDeepest)
	} else {
		renderTopSection("Top Largest Swarms", lb.TopLargest)
		renderTopSection("Top Deepest Swarms", lb.TopDeepest)
		if lb.MutatedSwarmCount > 0 || len(lb.TopMostMutated) > 0 {
			renderTopSection("Top Most Mutated Swarms", lb.TopMostMutated)
		}
	}

	if len(lb.ScanErrors) > 0 {
		fmt.Fprintf(w, "\nScan Errors (%d):\n", len(lb.ScanErrors))
		for _, se := range lb.ScanErrors {
			fmt.Fprintf(w, "  - %s: %s\n", se.SwarmID, se.Error)
		}
	}
}

func renderJevExperimentsReport(w io.Writer, rep taperExperimentReportDTO, viaOffline bool) {
	modeLabel := "live-http"
	if viaOffline {
		modeLabel = offlineFallbackHeaderTag
	}
	fmt.Fprintf(w, "Jev Taper Experiments (%s): total_trials=%d cohorts=%d category_isolated=%t",
		modeLabel, rep.TotalTrials, len(rep.Cohorts), rep.CategoryIsolated)
	if rep.CrossCategoryRejected > 0 {
		fmt.Fprintf(w, " cross_category_rejected=%d", rep.CrossCategoryRejected)
	}
	if s := formatSortedCounts(rep.CategoryCounts); s != "" {
		fmt.Fprintf(w, " categories=(%s)", s)
	}
	fmt.Fprintln(w)

	if len(rep.Cohorts) == 0 {
		fmt.Fprintln(w, "\n  (no taper experiment trials recorded)")
		return
	}

	byCategory := map[string][]taperCohortReportDTO{
		taperCategoryThinkingEffort: nil,
		taperCategoryModelTier:      nil,
	}
	for _, c := range rep.Cohorts {
		cat := strings.ToLower(strings.TrimSpace(c.Category))
		if cat != taperCategoryThinkingEffort && cat != taperCategoryModelTier {
			continue
		}
		byCategory[cat] = append(byCategory[cat], c)
	}

	cols := []asciiColumn{
		{header: "Arm"},
		{header: "N", rightAlign: true},
		{header: "Accept%", rightAlign: true},
		{header: "Gen1%", rightAlign: true},
		{header: "Cost$", rightAlign: true},
		{header: "MedCost$", rightAlign: true},
		{header: "Saved%", rightAlign: true},
		{header: "TrimSaved%", rightAlign: true},
		{header: "HeavyCut%", rightAlign: true},
		{header: "ThinkCut%", rightAlign: true},
		{header: "Switches", rightAlign: true},
		{header: "Defer", rightAlign: true},
		{header: "CacheHit%", rightAlign: true},
		{header: "CacheKeep", rightAlign: true},
		{header: "BustTok", rightAlign: true},
		{header: "Esc%", rightAlign: true},
		{header: "Verdict"},
	}

	categoryOrder := []struct {
		key    string
		banner string
	}{
		{
			key:    taperCategoryThinkingEffort,
			banner: "=== Category: thinking_effort (isolated; never mixed with model_tier) ===",
		},
		{
			key:    taperCategoryModelTier,
			banner: "=== Category: model_tier (isolated; never mixed with thinking_effort) ===",
		},
	}

	renderedAny := false
	for _, catSpec := range categoryOrder {
		cohorts := byCategory[catSpec.key]
		if len(cohorts) == 0 {
			continue
		}
		renderedAny = true
		slices.SortFunc(cohorts, func(a, b taperCohortReportDTO) int {
			if cmpGrp := strings.Compare(a.CheckpointGroup, b.CheckpointGroup); cmpGrp != 0 {
				return cmpGrp
			}
			return strings.Compare(a.ExperimentID, b.ExperimentID)
		})

		fmt.Fprintf(w, "\n%s\n", catSpec.banner)
		for _, cohort := range cohorts {
			fmt.Fprintf(w, "\nCohort: category=%s checkpoint_group=%s experiment=%s",
				catSpec.key, nonEmptyStr(cohort.CheckpointGroup, "-"), nonEmptyStr(cohort.ExperimentID, "default"))
			if mode := strings.TrimSpace(cohort.Mode); mode != "" {
				fmt.Fprintf(w, " mode=%s", mode)
			}
			fmt.Fprintf(w, " trials=%d verdict=%s\n",
				cohort.TotalTrials, nonEmptyStr(cohort.Verdict, "-"))
			if strings.TrimSpace(cohort.VerdictReason) != "" {
				fmt.Fprintf(w, "  Summary: %s\n", cohort.VerdictReason)
			}

			var rows [][]string
			var notes []string
			ctrl := cohort.Control
			rows = append(rows, formatTaperArmRow(ctrl, true))
			if ctrl.N == 0 && strings.TrimSpace(ctrl.VerdictReason) != "" {
				notes = append(notes, fmt.Sprintf("  %-14s [%s] %s", nonEmptyStr(ctrl.Arm, "control"), nonEmptyStr(ctrl.Verdict, "INSUFFICIENT_DATA"), ctrl.VerdictReason))
			}
			if len(cohort.Treatments) > 0 {
				rows = append(rows, nil) // visual separator between control baseline and treatment arms
				for _, tr := range cohort.Treatments {
					rows = append(rows, formatTaperArmRow(tr, false))
					if strings.TrimSpace(tr.VerdictReason) != "" {
						notes = append(notes, fmt.Sprintf("  %-14s [%s] %s", nonEmptyStr(tr.Arm, "treatment"), nonEmptyStr(tr.Verdict, "-"), tr.VerdictReason))
					}
				}
			}

			renderASCIITable(w, cols, rows)
			if len(notes) > 0 {
				fmt.Fprintln(w, "  Verdict Notes:")
				for _, note := range notes {
					fmt.Fprintln(w, note)
				}
			}
		}
	}

	if !renderedAny {
		fmt.Fprintln(w, "\n  (no category-valid taper experiment cohorts recorded)")
	}
}

func formatTaperArmRow(st taperArmStatsDTO, isControl bool) []string {
	armName := st.Arm
	if strings.TrimSpace(armName) == "" {
		if isControl {
			armName = "control"
		} else {
			armName = "treatment"
		}
	}
	verdict := strings.TrimSpace(st.Verdict)
	if st.N == 0 {
		if verdict == "" {
			verdict = "INSUFFICIENT_DATA"
		}
		return []string{armName, "0", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", verdict}
	}
	acceptStr := fmt.Sprintf("%.1f%%", st.AcceptRatePct)
	gen1Str := fmt.Sprintf("%.1f%%", st.Gen1AcceptRatePct)
	costStr := fmt.Sprintf("$%.4f", st.MeanCostUSD)
	medCostStr := "-"
	if st.MedianCostUSD > 0 || st.CostValidCount > 0 {
		medCostStr = fmt.Sprintf("$%.4f", st.MedianCostUSD)
	}
	switchesStr := fmt.Sprintf("%.2f", st.MeanSwitches)
	deferStr := strconv.Itoa(st.DeferredSwitchCount)
	cacheHitStr := "-"
	if st.CacheObservedCount > 0 {
		cacheHitStr = fmt.Sprintf("%.1f%%", st.CacheHitPct)
	}
	cacheKeepStr := fmt.Sprintf("%d/%d", st.CachePreservedCount, st.CacheObservedCount)
	bustTokStr := strconv.FormatInt(st.TotalCacheBustTokens, 10)
	escStr := fmt.Sprintf("%.1f%%", st.EscalationRatePct)

	savedStr := "-"
	trimSavedStr := "-"
	heavyCutStr := "-"
	thinkCutStr := "-"
	if isControl {
		if verdict == "" {
			verdict = "BASELINE"
		}
	} else {
		savedStr = fmt.Sprintf("%+.1f%%", st.CostSavedPct)
		if st.TrimmedCostSavedPct != 0 || st.MedianCostSavedPct != 0 || st.CostValidCount > 0 || st.MedianCostUSD > 0 {
			trimSavedStr = fmt.Sprintf("%+.1f%%", st.TrimmedCostSavedPct)
		}
		heavyCutStr = fmt.Sprintf("%+.1f%%", st.HeavyCallReductionPct)
		thinkCutStr = fmt.Sprintf("%+.1f%%", st.ThinkingTokenSavedPct)
		if verdict == "" {
			verdict = "-"
		}
	}
	return []string{
		armName,
		strconv.Itoa(st.N),
		acceptStr,
		gen1Str,
		costStr,
		medCostStr,
		savedStr,
		trimSavedStr,
		heavyCutStr,
		thinkCutStr,
		switchesStr,
		deferStr,
		cacheHitStr,
		cacheKeepStr,
		bustTokStr,
		escStr,
		verdict,
	}
}

func formatSortedCounts[K cmp.Ordered](m map[K]int) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%v=%d", k, m[k]))
	}
	return strings.Join(parts, ", ")
}
