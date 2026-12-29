package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

const expUsageText = `Usage: dag-ctl exp <subcommand> [arguments] [flags]

Manage layered SQLite experiments, sequential mSPRT evaluation, and runtime epochs.

Subcommands:
  list [--state S] [--layer L] [--flag F] [--json]
      List registered experiments and current runtime epoch.
  create --id ID --flag FLAG [flags] [--json]
      Create or upsert an experiment (run 'dag-ctl exp create --help' for all flags).
  status <id> [--json]
      Inspect experiment config, aggregated trial stats, evaluation, and transitions.
  set <id> --pct N [--bucket-start N] [--bucket-end M] [--reason R] [--actor A] [--json]
      Update treatment percentage and optional exclusive-layer slice bounds.
  pause <id> [--reason R] [--actor A] [--json]
      Pause an experiment (existing sticky units retained; new units fail closed).
  resume <id> [--reason R] [--actor A] [--json]
      Resume an experiment into the running state.
  kill <id> [--reason R] [--actor A] [--json]
      Emergency-kill an experiment (immediately fails closed to control for all units).
  graduate <id> [--reason R] [--actor A] [--json]
      Mark an experiment graduated (serves treatment to all units).
  evaluate [--id ID] [--apply] [--actor A] [--json]
      Dry-run (default) or apply (--apply) sequential SRM/mSPRT/guardrail evaluation.
  epoch [--json]
      Inspect current runtime epoch and epoch history.
  epoch bump --reason R [--runtime-version V] [--git-sha SHA] [--graduated-id ID] [--actor A] [--json]
      Increment the monotonic runtime epoch.
  schedule [show|sync|history|verify|replay] [flags] [--json]
      Inspect, sync, verify, or replay the hash-pinned Fari 2 experiment schedule.
  telemetry [routing|overshoots|cycles|burn|fari-candidates] [flags] [--json]
      Query quota routing events, overshoots, cycle summaries, burn ticks, and Fari candidates.
  bandit [status|retrain [--reason R]] [--json]
      Inspect or retrain the contextual bandit (LinUCB/Thompson) from jev_experiment_trials.
  memoria --dir DIR --room ROOM --version SHA256 --history ABC
      Read a pinned local Memoria forecast as JSON. No daemon or model required.
  memoria-recall --reader PATH --snapshot PATH --scope SCOPE [--list]
      Read local Memoria evidence for room selections on standard input (JSON lines).
  memoria-trial --data-dir DIR [--protocol ID [--sign-off FILE] [--protocol-digest SHA256] [--as-of RFC3339] [--resamples N] [--seed N] [--cost-source NAME] [--pilot-only] [--fixture-only]]
      Compare assisted and forecast-only roots for the local routing trial (omit --protocol for legacy only).
`

const expScheduleUsageText = `Usage: dag-ctl exp schedule <subcommand> [flags]

Inspect, sync, verify, or replay the cryptographically hash-pinned Fari 2 experiment schedule.

Subcommands:
  show [--json]
      Show the compiled Fari 2 experiment schedule and SHA-256 digest (default).
  sync [--force] [--json]
      Sync jev_experiments from the compiled Fari 2 schedule and append history if changed.
  history [--limit N] [--json]
      List append-only SHA-256 hash-chained schedule sync history and verify chain integrity.
  verify [--json]
      Verify the SHA-256 hash chain of jev_experiment_schedule_history.
  replay --id ID [--at-sec N] [--sha SHA] [--json]
      Deterministically replay an experiment schedule evaluation at a Unix timestamp.
`

const expTelemetryUsageText = `Usage: dag-ctl exp telemetry <subcommand> [flags]

Query quota telemetry tables and pure go/ast Fari migration candidates.

Subcommands:
  routing [--bucket B] [--reason R] [--experiment ID] [--since-ns N] [--limit N] [--json]
      List routing events and WTU avoidance summary.
  overshoots [--bucket B] [--origin O] [--since-ns N] [--limit N] [--json]
      List quota-floor overshoots and WTU overshoot summary.
  cycles [--bucket B] [--since-ns N] [--limit N] [--json]
      List end-of-cycle quota utilization and pacing summaries.
  burn [--bucket B] [--since-ns N] [--limit N] [--json]
      List periodic quota burn attribution ticks.
  fari-candidates [--min-score N] [--limit N] [--json]
      List pure go/ast Go decision functions scored for Fari 2 migration.
`

// --- Decoupled JSON DTOs (no internal/decisions or internal/swarm import; 0 B SQLite deps) ---

type expConfigDTO struct {
	RequireApprovalForGraduate *bool   `json:"require_approval_for_graduate,omitempty"`
	RampSteps                  []int   `json:"ramp_steps,omitempty"`
	CooldownSec                int64   `json:"cooldown_sec,omitempty"`
	BakeHours                  float64 `json:"bake_hours,omitempty"`
	SRMAlpha                   float64 `json:"srm_alpha,omitempty"`
	MSPRTAlpha                 float64 `json:"msprt_alpha,omitempty"`
	MSPRTTau                   float64 `json:"msprt_tau,omitempty"`
	BakeMinTrials              int     `json:"bake_min_trials,omitempty"`
	MinTrialsPerArm            int     `json:"min_trials_per_arm,omitempty"`
}

type expSpecDTO struct {
	ExperimentID       string       `json:"experiment_id"`
	FlagKey            string       `json:"flag_key"`
	Layer              string       `json:"layer"`
	LayerMode          string       `json:"layer_mode"`
	Salt               string       `json:"salt,omitempty"`
	State              string       `json:"state"`
	Description        string       `json:"description,omitempty"`
	Owner              string       `json:"owner,omitempty"`
	PrimaryMetric      string       `json:"primary_metric"`
	Config             expConfigDTO `json:"config"`
	RuntimeEpoch       int64        `json:"runtime_epoch"`
	BakeStartedAtNs    int64        `json:"bake_started_at_ns,omitempty"`
	LastTransitionAtNs int64        `json:"last_transition_at_ns,omitempty"`
	BucketStart        int          `json:"bucket_start"`
	BucketEnd          int          `json:"bucket_end"`
	TreatmentPct       int          `json:"treatment_pct"`
}

type expEpochDTO struct {
	RuntimeVersion        string `json:"runtime_version,omitempty"`
	GitSHA                string `json:"git_sha,omitempty"`
	Reason                string `json:"reason,omitempty"`
	GraduatedExperimentID string `json:"graduated_experiment_id,omitempty"`
	Actor                 string `json:"actor,omitempty"`
	Epoch                 int64  `json:"epoch"`
	CreatedAtNs           int64  `json:"created_at_ns,omitempty"`
}

type expArmStatsDTO struct {
	BucketCounts        map[string]int `json:"bucket_counts,omitempty"`
	AcceptRate          float64        `json:"accept_rate"`
	Gen1AcceptRate      float64        `json:"gen1_accept_rate"`
	ErrorRate           float64        `json:"error_rate"`
	MeanCostUSD         float64        `json:"mean_cost_usd"`
	MedianCostUSD       float64        `json:"median_cost_usd"`
	TrimmedMeanCostUSD  float64        `json:"trimmed_mean_cost_usd"`
	MeanDurationMs      float64        `json:"mean_duration_ms"`
	P95DurationMs       float64        `json:"p95_duration_ms"`
	MeanWTUConsumed     float64        `json:"mean_wtu_consumed,omitempty"`
	TotalWTUConsumed    float64        `json:"total_wtu_consumed,omitempty"`
	WTUStdDev           float64        `json:"wtu_stddev,omitempty"`
	TotalWTUAvoidedEst  float64        `json:"total_wtu_avoided_est,omitempty"`
	N                   int            `json:"n"`
	Accepted            int            `json:"accepted"`
	Gen1Accepted        int            `json:"gen1_accepted"`
	ErrorTasks          int            `json:"error_tasks"`
	CostValidN          int            `json:"cost_valid_n"`
	WTUValidN           int            `json:"wtu_valid_n,omitempty"`
	TotalBucket429s     int            `json:"total_bucket_429s,omitempty"`
	FlashPrecheckCaught int            `json:"flash_precheck_caught,omitempty"`
}

type expStatsDTO struct {
	ExperimentID string         `json:"experiment_id"`
	Control      expArmStatsDTO `json:"control"`
	Treatment    expArmStatsDTO `json:"treatment"`
	TotalTrials  int            `json:"total_trials"`
	MultiEpoch   bool           `json:"multi_epoch"`
}

type expSRMDTO struct {
	Chi2     float64 `json:"chi2"`
	PValue   float64 `json:"p_value"`
	Checked  bool    `json:"checked"`
	Detected bool    `json:"detected"`
}

type expPValuesDTO struct {
	AcceptRate     float64 `json:"accept_rate"`
	Gen1AcceptRate float64 `json:"gen1_accept_rate"`
	CostUSD        float64 `json:"cost_usd"`
	DurationMs     float64 `json:"duration_ms"`
	WTUConsumedEst float64 `json:"wtu_consumed_est"`
}

type expEvalDTO struct {
	ExperimentID      string        `json:"experiment_id"`
	FlagKey           string        `json:"flag_key"`
	PrimaryMetric     string        `json:"primary_metric"`
	Action            string        `json:"action"`
	Reason            string        `json:"reason"`
	FromState         string        `json:"from_state"`
	ToState           string        `json:"to_state"`
	Stats             expStatsDTO   `json:"stats"`
	SRM               expSRMDTO     `json:"srm"`
	PValues           expPValuesDTO `json:"p_values"`
	CostSavedPct      float64       `json:"cost_saved_pct"`
	WTUSavedPct       float64       `json:"wtu_saved_pct,omitempty"`
	AcceptDeltaPP     float64       `json:"accept_delta_pp"`
	Gen1AcceptDeltaPP float64       `json:"gen1_accept_delta_pp"`
	ErrorDeltaPP      float64       `json:"error_delta_pp"`
	FromPct           int           `json:"from_pct"`
	ToPct             int           `json:"to_pct"`
	EpochDriftWarning bool          `json:"epoch_drift_warning"`
}

type expScheduleEntryDTO struct {
	ExperimentID   string `json:"experiment_id"`
	FlagKey        string `json:"flag_key"`
	Layer          string `json:"layer"`
	LayerMode      string `json:"layer_mode"`
	State          string `json:"state"`
	PrimaryMetric  string `json:"primary_metric"`
	Reason         string `json:"reason"`
	ScheduleSHA256 string `json:"schedule_sha256"`
	Description    string `json:"description"`
	WindowStartSec uint64 `json:"window_start_sec"`
	WindowEndSec   uint64 `json:"window_end_sec"`
	TreatmentPct   int    `json:"treatment_pct"`
	BucketStart    int    `json:"bucket_start"`
	BucketEnd      int    `json:"bucket_end"`
}

type expScheduleHistoryDTO struct {
	ScheduleSHA256  string `json:"schedule_sha256"`
	PrevEntrySHA256 string `json:"prev_entry_sha256"`
	EntrySHA256     string `json:"entry_sha256"`
	Actor           string `json:"actor"`
	Seq             int64  `json:"seq"`
	RuntimeEpoch    int64  `json:"runtime_epoch"`
	AppliedAtNs     int64  `json:"applied_at_ns"`
	AppliedCount    int    `json:"applied_count"`
}

type expRoutingEventDTO struct {
	SwarmID        string  `json:"swarm_id,omitempty"`
	TaskName       string  `json:"task_name,omitempty"`
	MemberName     string  `json:"member_name,omitempty"`
	Role           string  `json:"role,omitempty"`
	CostTier       string  `json:"cost_tier,omitempty"`
	RequestedModel string  `json:"requested_model,omitempty"`
	ChosenModel    string  `json:"chosen_model,omitempty"`
	BucketID       string  `json:"bucket_id,omitempty"`
	Reason         string  `json:"reason,omitempty"`
	ExperimentID   string  `json:"experiment_id,omitempty"`
	Arm            string  `json:"arm,omitempty"`
	BucketPct      float64 `json:"bucket_pct"`
	HoursToReset   float64 `json:"hours_to_reset,omitempty"`
	TargetPacePct  float64 `json:"target_pace_pct,omitempty"`
	WTUWeight      float64 `json:"wtu_weight,omitempty"`
	WTUAvoidedEst  float64 `json:"wtu_avoided_est,omitempty"`
	ID             int64   `json:"id"`
	CreatedAtNs    int64   `json:"created_at_ns"`
}

type expRoutingSummaryDTO struct {
	ByReason            map[string]int `json:"by_reason"`
	ByBucket            map[string]int `json:"by_bucket"`
	ByModel             map[string]int `json:"by_model"`
	TotalWTUAvoidedEst  float64        `json:"total_wtu_avoided_est"`
	Total               int            `json:"total"`
	FlashPrecheckCaught int            `json:"flash_precheck_caught"`
}

type expQuotaOvershootDTO struct {
	BucketID        string  `json:"bucket_id"`
	Family          string  `json:"family,omitempty"`
	Origin          string  `json:"origin,omitempty"`
	SwarmID         string  `json:"swarm_id,omitempty"`
	TaskName        string  `json:"task_name,omitempty"`
	MemberName      string  `json:"member_name,omitempty"`
	ModelID         string  `json:"model_id,omitempty"`
	BucketPct       float64 `json:"bucket_pct"`
	FreezeFloorPct  float64 `json:"freeze_floor_pct"`
	StalePollAgeSec float64 `json:"stale_poll_age_sec,omitempty"`
	WTUEst          float64 `json:"wtu_est,omitempty"`
	ID              int64   `json:"id"`
	CreatedAtNs     int64   `json:"created_at_ns"`
}

type expQuotaOvershootSummaryDTO struct {
	ByOrigin    map[string]int `json:"by_origin"`
	ByBucket    map[string]int `json:"by_bucket"`
	TotalWTUEst float64        `json:"total_wtu_est"`
	Total       int            `json:"total"`
}

type expQuotaCycleDTO struct {
	BucketID             string  `json:"bucket_id"`
	Family               string  `json:"family,omitempty"`
	ExpiredUnusedPct     float64 `json:"expired_unused_pct"`
	ResetToPct           float64 `json:"reset_to_pct"`
	MinutesAtOrBelowSoft float64 `json:"minutes_at_or_below_soft"`
	MinutesFrozen        float64 `json:"minutes_frozen"`
	Peak5mBurnPct        float64 `json:"peak_5m_burn_pct"`
	Peak1hBurnPct        float64 `json:"peak_1h_burn_pct"`
	TimeToFirstFloorHr   float64 `json:"time_to_first_floor_hr"`
	PaceAreaError        float64 `json:"pace_area_error"`
	ID                   int64   `json:"id"`
	CycleStartNs         int64   `json:"cycle_start_ns"`
	CycleEndNs           int64   `json:"cycle_end_ns"`
	SampleCount          int     `json:"sample_count"`
}

type expQuotaBurnTickDTO struct {
	BucketID                   string  `json:"bucket_id"`
	RemainingPct               float64 `json:"remaining_pct"`
	TotalDeltaPct              float64 `json:"total_delta_pct"`
	TotalDeltaWTUEst           float64 `json:"total_delta_wtu_est"`
	NectereWorkerWTUDelta      float64 `json:"nectere_worker_wtu_delta"`
	NectereVerifierWTUDelta    float64 `json:"nectere_verifier_wtu_delta"`
	NectereCoordinatorWTUDelta float64 `json:"nectere_coordinator_wtu_delta"`
	UnattributedExternalDelta  float64 `json:"unattributed_external_delta"`
	ID                         int64   `json:"id"`
	TsNs                       int64   `json:"ts_ns"`
	ActiveWorkers              int     `json:"active_workers"`
	ActiveVerifiers            int     `json:"active_verifiers"`
	ActiveCoordinators         int     `json:"active_coordinators"`
}

type expFariCandidateDTO struct {
	Reasons     []string `json:"reasons,omitempty"`
	SwarmID     string   `json:"swarm_id,omitempty"`
	TaskName    string   `json:"task_name,omitempty"`
	MemberName  string   `json:"member_name,omitempty"`
	FilePath    string   `json:"file_path"`
	FuncName    string   `json:"func_name"`
	ID          int64    `json:"id"`
	Line        int      `json:"line"`
	BranchCount int      `json:"branch_count"`
	ParamCount  int      `json:"param_count"`
	Score       int      `json:"score"`
}

type expTransitionDTO struct {
	ExperimentID string `json:"experiment_id"`
	Action       string `json:"action"`
	FromState    string `json:"from_state"`
	ToState      string `json:"to_state"`
	Actor        string `json:"actor"`
	Reason       string `json:"reason,omitempty"`
	ID           int64  `json:"id"`
	RuntimeEpoch int64  `json:"runtime_epoch"`
	FromPct      int    `json:"from_pct"`
	ToPct        int    `json:"to_pct"`
}

type expEvalItemDTO struct {
	Conflict   string            `json:"conflict,omitempty"`
	Transition *expTransitionDTO `json:"transition,omitempty"`
	Experiment *expSpecDTO       `json:"experiment,omitempty"`
	Evaluation expEvalDTO        `json:"evaluation"`
	Applied    bool              `json:"applied"`
}

func cmdExp(args []string) {
	if err := runExp(args, os.Stdout, defaultJevDeps()); err != nil && !errors.Is(err, flag.ErrHelp) {
		fatalf("%v", err)
	}
}

func newExpFlagSet(name, header string, out io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(out)
	fs.Usage = func() {
		fmt.Fprintln(out, header)
		fs.PrintDefaults()
	}
	return fs
}

func callExpHTTP(deps jevDeps, method, apiPath string, body any) ([]byte, error) {
	rt, err := deps.loadRuntime()
	if err != nil || rt == nil || rt.Port <= 0 {
		if err != nil {
			return nil, fmt.Errorf("dag-ctl exp requires a running dag-runner (start via 'dag-ctl daemon start'): %w", err)
		}
		return nil, errors.New("dag-ctl exp requires a running dag-runner (start via 'dag-ctl daemon start')")
	}
	return doJevSidecarHTTP(deps.httpClient, rt, method, apiPath, body)
}

// splitExpIDAndFlags extracts a leading positional experiment ID before flags
// so both 'exp set my-exp --pct 50' and 'exp set --pct 50 my-exp' parse cleanly.
func splitExpIDAndFlags(args []string) (string, []string) {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		return strings.TrimSpace(args[0]), args[1:]
	}
	return "", args
}

func parseRampStepsCSV(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		t := strings.TrimSpace(p)
		if t == "" {
			continue
		}
		n, err := strconv.Atoi(t)
		if err != nil || n < 1 || n > 100 {
			return nil, fmt.Errorf("--ramp-steps entries must be integers in [1, 100] (got %q)", t)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("--ramp-steps must contain at least one integer in [1, 100]")
	}
	return out, nil
}

func runExp(args []string, stdout io.Writer, deps jevDeps) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	deps = deps.withDefaults()
	if len(args) == 0 {
		fmt.Fprint(stdout, expUsageText)
		return errors.New("dag-ctl exp requires a subcommand")
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	rest := args[1:]
	switch sub {
	case "-h", "--help", "help":
		fmt.Fprint(stdout, expUsageText)
		return nil
	case "list":
		return runExpList(rest, stdout, deps)
	case "create":
		return runExpCreate(rest, stdout, deps)
	case "status":
		return runExpStatus(rest, stdout, deps)
	case "set":
		return runExpSet(rest, stdout, deps)
	case "pause":
		return runExpStateTransition("pause", "paused", rest, stdout, deps)
	case "resume":
		return runExpStateTransition("resume", "running", rest, stdout, deps)
	case "kill":
		return runExpStateTransition("kill", "killed", rest, stdout, deps)
	case "graduate":
		return runExpStateTransition("graduate", "graduated", rest, stdout, deps)
	case "evaluate":
		return runExpEvaluate(rest, stdout, deps)
	case "epoch":
		return runExpEpoch(rest, stdout, deps)
	case "schedule":
		return runExpSchedule(rest, stdout, deps)
	case "telemetry":
		return runExpTelemetry(rest, stdout, deps)
	case "bandit":
		return runExpBandit(rest, stdout, deps)
	case "memoria":
		return runExpMemoria(rest, stdout)
	case "memoria-recall":
		return runMemoriaRecall(rest, os.Stdin, stdout)
	case "memoria-trial":
		return runMemoriaTrial(rest, stdout)
	default:
		fmt.Fprint(stdout, expUsageText)
		return fmt.Errorf("unknown exp subcommand %q", sub)
	}
}

func runExpList(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp list", "Usage: dag-ctl exp list [--state STATE] [--layer LAYER] [--flag FLAG] [--json]", stdout)
	state := fs.String("state", "", "filter by lifecycle state")
	layer := fs.String("layer", "", "filter by layer name")
	flagKey := fs.String("flag", "", "filter by flag key")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp list: %s", strings.Join(fs.Args(), " "))
	}
	q := url.Values{}
	if v := strings.TrimSpace(*state); v != "" {
		q.Set("state", v)
	}
	if v := strings.TrimSpace(*layer); v != "" {
		q.Set("layer", v)
	}
	if v := strings.TrimSpace(*flagKey); v != "" {
		q.Set("flag_key", v)
	}
	apiPath := "/api/telemetry/experiments"
	if enc := q.Encode(); enc != "" {
		apiPath += "?" + enc
	}
	raw, err := callExpHTTP(deps, http.MethodGet, apiPath, nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Experiments  []expSpecDTO `json:"experiments"`
		CurrentEpoch expEpochDTO  `json:"current_epoch"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp list response: %w", err)
	}
	fmt.Fprintf(stdout, "Experiments (%d) | current_epoch=%d\n", len(resp.Experiments), resp.CurrentEpoch.Epoch)
	if len(resp.Experiments) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, e := range resp.Experiments {
		fmt.Fprintf(stdout, "  %-28s state=%-28s pct=%3d%% layer=%s(%s) slice=[%d,%d) flag=%s epoch=%d\n",
			e.ExperimentID, e.State, e.TreatmentPct, e.Layer, e.LayerMode, e.BucketStart, e.BucketEnd, e.FlagKey, e.RuntimeEpoch)
	}
	return nil
}

func runExpCreate(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp create", "Usage: dag-ctl exp create --id ID --flag FLAG [flags]", stdout)
	id := fs.String("id", "", "unique experiment ID (required)")
	flagKey := fs.String("flag", "", "feature flag key (required)")
	layer := fs.String("layer", "default", "experiment layer name")
	layerMode := fs.String("layer-mode", "orthogonal", "layer mode: orthogonal|exclusive")
	salt := fs.String("salt", "", "optional explicit hash salt")
	bucketStart := fs.Int("bucket-start", 0, "inclusive bucket start [0..100]")
	bucketEnd := fs.Int("bucket-end", 100, "exclusive bucket end [0..100]")
	pct := fs.Int("pct", 0, "treatment percentage [0..100]")
	state := fs.String("state", "draft", "initial state: draft|running")
	desc := fs.String("description", "", "experiment description")
	owner := fs.String("owner", "", "experiment owner")
	rampStepsRaw := fs.String("ramp-steps", "10,25,50,75,100", "comma-separated ramp percentage rungs in [1..100]")
	cooldownSec := fs.Int64("cooldown-sec", 1800, "cooldown seconds between non-kill automated transitions")
	bakeHours := fs.Float64("bake-hours", 6, "minimum bake duration in hours at 100%")
	bakeMinTrials := fs.Int("bake-min-trials", 20, "minimum treatment trials during bake")
	minTrials := fs.Int("min-trials", 20, "minimum trials per arm before promotion/soft guardrails")
	primaryMetric := fs.String("primary-metric", "trimmed_mean_cost_usd", "primary metric: trimmed_mean_cost_usd|wtu_consumed_est|accept_rate|gen1_accept_rate|duration_ms")
	requireApproval := fs.Bool("require-approval", true, "require manual approval before graduation")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp create: %s", strings.Join(fs.Args(), " "))
	}
	if strings.TrimSpace(*id) == "" {
		return errors.New("exp create: --id is required")
	}
	if strings.TrimSpace(*flagKey) == "" {
		return errors.New("exp create: --flag is required")
	}
	lm := strings.ToLower(strings.TrimSpace(*layerMode))
	if lm != "orthogonal" && lm != "exclusive" {
		return fmt.Errorf("--layer-mode must be orthogonal or exclusive (got %q)", *layerMode)
	}
	st := strings.ToLower(strings.TrimSpace(*state))
	if st != "draft" && st != "running" {
		return fmt.Errorf("--state must be draft or running (got %q)", *state)
	}
	if *pct < 0 || *pct > 100 {
		return fmt.Errorf("--pct must be in [0, 100] (got %d)", *pct)
	}
	if *bucketStart < 0 || *bucketEnd > 100 || *bucketStart > *bucketEnd {
		return fmt.Errorf("bucket range [%d, %d) must satisfy 0 <= bucket-start <= bucket-end <= 100", *bucketStart, *bucketEnd)
	}
	rampSteps, err := parseRampStepsCSV(*rampStepsRaw)
	if err != nil {
		return err
	}
	reqApproval := *requireApproval
	payload := map[string]any{
		"experiment_id":  strings.TrimSpace(*id),
		"flag_key":       strings.TrimSpace(*flagKey),
		"layer":          strings.TrimSpace(*layer),
		"layer_mode":     lm,
		"salt":           strings.TrimSpace(*salt),
		"bucket_start":   *bucketStart,
		"bucket_end":     *bucketEnd,
		"treatment_pct":  *pct,
		"state":          st,
		"description":    strings.TrimSpace(*desc),
		"owner":          strings.TrimSpace(*owner),
		"primary_metric": strings.TrimSpace(*primaryMetric),
		"config": map[string]any{
			"ramp_steps":                    rampSteps,
			"cooldown_sec":                  *cooldownSec,
			"bake_hours":                    *bakeHours,
			"bake_min_trials":               *bakeMinTrials,
			"min_trials_per_arm":            *minTrials,
			"require_approval_for_graduate": reqApproval,
		},
	}
	raw, err := callExpHTTP(deps, http.MethodPost, "/api/telemetry/experiments", payload)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Experiment expSpecDTO `json:"experiment"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp create response: %w", err)
	}
	e := resp.Experiment
	fmt.Fprintf(stdout, "Created/updated experiment %s: state=%s pct=%d%% layer=%s(%s) slice=[%d,%d) flag=%s epoch=%d\n",
		e.ExperimentID, e.State, e.TreatmentPct, e.Layer, e.LayerMode, e.BucketStart, e.BucketEnd, e.FlagKey, e.RuntimeEpoch)
	return nil
}

func runExpStatus(args []string, stdout io.Writer, deps jevDeps) error {
	id, flagArgs := splitExpIDAndFlags(args)
	fs := newExpFlagSet("exp status", "Usage: dag-ctl exp status <id> [--json]", stdout)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if id == "" && fs.NArg() == 1 {
		id = strings.TrimSpace(fs.Arg(0))
	} else if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp status: %s", strings.Join(fs.Args(), " "))
	}
	if id == "" {
		fs.Usage()
		return errors.New("exp status: <id> is required")
	}
	raw, err := callExpHTTP(deps, http.MethodGet, "/api/telemetry/experiments/"+url.PathEscape(id), nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Experiment   expSpecDTO         `json:"experiment"`
		Stats        expStatsDTO        `json:"stats"`
		Evaluation   expEvalDTO         `json:"evaluation"`
		Transitions  []expTransitionDTO `json:"transitions"`
		CurrentEpoch expEpochDTO        `json:"current_epoch"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp status response: %w", err)
	}
	e := resp.Experiment
	fmt.Fprintf(stdout, "=== Experiment: %s ===\n", e.ExperimentID)
	fmt.Fprintf(stdout, "flag=%s  state=%s  pct=%d%%  layer=%s(%s)  slice=[%d,%d)  metric=%s  epoch=%d (current=%d)\n",
		e.FlagKey, e.State, e.TreatmentPct, e.Layer, e.LayerMode, e.BucketStart, e.BucketEnd, e.PrimaryMetric, e.RuntimeEpoch, resp.CurrentEpoch.Epoch)
	if e.Description != "" {
		fmt.Fprintf(stdout, "description=%s\n", e.Description)
	}
	c, tr := resp.Stats.Control, resp.Stats.Treatment
	fmt.Fprintf(stdout, "control  : n=%d accept=%.1f%% gen1=%.1f%% err=%.1f%% trimmed_cost=$%.4f (valid=%d) p95_ms=%.0f\n",
		c.N, c.AcceptRate*100, c.Gen1AcceptRate*100, c.ErrorRate*100, c.TrimmedMeanCostUSD, c.CostValidN, c.P95DurationMs)
	fmt.Fprintf(stdout, "treatment: n=%d accept=%.1f%% gen1=%.1f%% err=%.1f%% trimmed_cost=$%.4f (valid=%d) p95_ms=%.0f\n",
		tr.N, tr.AcceptRate*100, tr.Gen1AcceptRate*100, tr.ErrorRate*100, tr.TrimmedMeanCostUSD, tr.CostValidN, tr.P95DurationMs)
	if c.WTUValidN > 0 || tr.WTUValidN > 0 || c.FlashPrecheckCaught > 0 || tr.FlashPrecheckCaught > 0 ||
		c.TotalWTUAvoidedEst > 0 || tr.TotalWTUAvoidedEst > 0 || c.TotalBucket429s > 0 || tr.TotalBucket429s > 0 {
		fmt.Fprintf(stdout, "wtu/ctrl : valid=%d mean_wtu=%.3f total_wtu=%.3f 429s=%d flash_caught=%d wtu_avoided=%.3f\n",
			c.WTUValidN, c.MeanWTUConsumed, c.TotalWTUConsumed, c.TotalBucket429s, c.FlashPrecheckCaught, c.TotalWTUAvoidedEst)
		fmt.Fprintf(stdout, "wtu/trt  : valid=%d mean_wtu=%.3f total_wtu=%.3f 429s=%d flash_caught=%d wtu_avoided=%.3f\n",
			tr.WTUValidN, tr.MeanWTUConsumed, tr.TotalWTUConsumed, tr.TotalBucket429s, tr.FlashPrecheckCaught, tr.TotalWTUAvoidedEst)
	}
	ev := resp.Evaluation
	fmt.Fprintf(stdout, "eval     : action=%s (%s@%d%% -> %s@%d%%) reason=%s srm_detected=%v epoch_drift=%v\n",
		ev.Action, ev.FromState, ev.FromPct, ev.ToState, ev.ToPct, ev.Reason, ev.SRM.Detected, ev.EpochDriftWarning)
	fmt.Fprintf(stdout, "p_values : accept=%.4g gen1=%.4g cost=%.4g duration=%.4g wtu=%.4g\n",
		ev.PValues.AcceptRate, ev.PValues.Gen1AcceptRate, ev.PValues.CostUSD, ev.PValues.DurationMs, ev.PValues.WTUConsumedEst)
	if len(resp.Transitions) > 0 {
		fmt.Fprintf(stdout, "transitions (%d):\n", len(resp.Transitions))
		for _, t := range resp.Transitions {
			fmt.Fprintf(stdout, "  #%d %s %s@%d%% -> %s@%d%% actor=%s epoch=%d reason=%q\n",
				t.ID, t.Action, t.FromState, t.FromPct, t.ToState, t.ToPct, t.Actor, t.RuntimeEpoch, t.Reason)
		}
	}
	return nil
}

func runExpSet(args []string, stdout io.Writer, deps jevDeps) error {
	id, flagArgs := splitExpIDAndFlags(args)
	fs := newExpFlagSet("exp set", "Usage: dag-ctl exp set <id> --pct N [--bucket-start N] [--bucket-end M] [--reason R] [--actor A] [--json]", stdout)
	pct := fs.Int("pct", 0, "treatment percentage [0..100] (required)")
	bucketStart := fs.Int("bucket-start", 0, "optional inclusive bucket start [0..100]")
	bucketEnd := fs.Int("bucket-end", 100, "optional exclusive bucket end [0..100]")
	reason := fs.String("reason", "", "audit reason")
	actor := fs.String("actor", "dag-ctl", "actor label")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if id == "" && fs.NArg() == 1 {
		id = strings.TrimSpace(fs.Arg(0))
	} else if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp set: %s", strings.Join(fs.Args(), " "))
	}
	if id == "" {
		fs.Usage()
		return errors.New("exp set: <id> is required")
	}
	if !flagWasSet(fs, "pct") {
		return errors.New("exp set: --pct is required")
	}
	if *pct < 0 || *pct > 100 {
		return fmt.Errorf("--pct must be in [0, 100] (got %d)", *pct)
	}
	payload := map[string]any{
		"treatment_pct": *pct,
		"reason":        strings.TrimSpace(*reason),
		"actor":         strings.TrimSpace(*actor),
	}
	if flagWasSet(fs, "bucket-start") {
		payload["bucket_start"] = *bucketStart
	}
	if flagWasSet(fs, "bucket-end") {
		payload["bucket_end"] = *bucketEnd
	}
	raw, err := callExpHTTP(deps, http.MethodPost, "/api/telemetry/experiments/"+url.PathEscape(id)+"/pct", payload)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	return renderExpMutation(stdout, raw)
}

func runExpStateTransition(sub, targetState string, args []string, stdout io.Writer, deps jevDeps) error {
	id, flagArgs := splitExpIDAndFlags(args)
	fs := newExpFlagSet("exp "+sub, fmt.Sprintf("Usage: dag-ctl exp %s <id> [--reason R] [--actor A] [--json]", sub), stdout)
	reason := fs.String("reason", "", "audit reason")
	actor := fs.String("actor", "dag-ctl", "actor label")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if id == "" && fs.NArg() == 1 {
		id = strings.TrimSpace(fs.Arg(0))
	} else if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp %s: %s", sub, strings.Join(fs.Args(), " "))
	}
	if id == "" {
		fs.Usage()
		return fmt.Errorf("exp %s: <id> is required", sub)
	}
	payload := map[string]any{
		"state":  targetState,
		"reason": strings.TrimSpace(*reason),
		"actor":  strings.TrimSpace(*actor),
	}
	raw, err := callExpHTTP(deps, http.MethodPost, "/api/telemetry/experiments/"+url.PathEscape(id)+"/state", payload)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	return renderExpMutation(stdout, raw)
}

func renderExpMutation(w io.Writer, raw []byte) error {
	var resp struct {
		Experiment expSpecDTO        `json:"experiment"`
		Transition *expTransitionDTO `json:"transition"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode experiment update response: %w", err)
	}
	e := resp.Experiment
	if resp.Transition == nil {
		fmt.Fprintf(w, "Experiment %s unchanged: state=%s pct=%d%% slice=[%d,%d)\n",
			e.ExperimentID, e.State, e.TreatmentPct, e.BucketStart, e.BucketEnd)
		return nil
	}
	t := resp.Transition
	fmt.Fprintf(w, "Experiment %s updated: %s@%d%% -> %s@%d%% slice=[%d,%d) (transition #%d, action=%s)\n",
		e.ExperimentID, t.FromState, t.FromPct, t.ToState, t.ToPct, e.BucketStart, e.BucketEnd, t.ID, t.Action)
	return nil
}

func runExpEvaluate(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp evaluate", "Usage: dag-ctl exp evaluate [--id ID] [--apply] [--actor A] [--json]", stdout)
	id := fs.String("id", "", "optional single experiment ID (default: all active)")
	apply := fs.Bool("apply", false, "apply non-hold evaluation transitions atomically")
	actor := fs.String("actor", "dag-ctl", "actor label recorded when --apply is set")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp evaluate: %s", strings.Join(fs.Args(), " "))
	}
	payload := map[string]any{
		"experiment_id": strings.TrimSpace(*id),
		"apply":         *apply,
		"actor":         strings.TrimSpace(*actor),
	}
	raw, err := callExpHTTP(deps, http.MethodPost, "/api/telemetry/experiments/evaluate", payload)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Results      []expEvalItemDTO `json:"results"`
		CurrentEpoch expEpochDTO      `json:"current_epoch"`
		DryRun       bool             `json:"dry_run"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp evaluate response: %w", err)
	}
	mode := "dry-run"
	if !resp.DryRun {
		mode = "apply"
	}
	fmt.Fprintf(stdout, "Evaluation (%s, %d result(s)) | current_epoch=%d\n", mode, len(resp.Results), resp.CurrentEpoch.Epoch)
	for _, item := range resp.Results {
		ev := item.Evaluation
		line := fmt.Sprintf("  %-24s action=%-27s %s@%d%% -> %s@%d%% reason=%s",
			ev.ExperimentID, ev.Action, ev.FromState, ev.FromPct, ev.ToState, ev.ToPct, ev.Reason)
		if item.Applied && item.Transition != nil {
			line += fmt.Sprintf(" [applied #%d]", item.Transition.ID)
		} else if item.Conflict != "" {
			line += fmt.Sprintf(" [conflict: %s]", item.Conflict)
		}
		if ev.SRM.Detected {
			line += " [SRM]"
		}
		if ev.EpochDriftWarning {
			line += " [EPOCH_DRIFT]"
		}
		fmt.Fprintln(stdout, line)
	}
	return nil
}

func runExpEpoch(args []string, stdout io.Writer, deps jevDeps) error {
	if len(args) > 0 && strings.EqualFold(strings.TrimSpace(args[0]), "bump") {
		return runExpEpochBump(args[1:], stdout, deps)
	}
	fs := newExpFlagSet("exp epoch", "Usage: dag-ctl exp epoch [--json]\n       dag-ctl exp epoch bump --reason R [--runtime-version V] [--git-sha SHA] [--graduated-id ID] [--actor A] [--json]", stdout)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		fs.Usage()
		return fmt.Errorf("unknown exp epoch subcommand %q", fs.Arg(0))
	}
	raw, err := callExpHTTP(deps, http.MethodGet, "/api/telemetry/experiments/epochs", nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Epochs       []expEpochDTO `json:"epochs"`
		CurrentEpoch expEpochDTO   `json:"current_epoch"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp epoch response: %w", err)
	}
	fmt.Fprintf(stdout, "Current runtime epoch: %d (reason=%q version=%q sha=%q)\n",
		resp.CurrentEpoch.Epoch, resp.CurrentEpoch.Reason, resp.CurrentEpoch.RuntimeVersion, resp.CurrentEpoch.GitSHA)
	for _, ep := range resp.Epochs {
		fmt.Fprintf(stdout, "  epoch=%d version=%q sha=%q graduated=%q actor=%s reason=%q\n",
			ep.Epoch, ep.RuntimeVersion, ep.GitSHA, ep.GraduatedExperimentID, ep.Actor, ep.Reason)
	}
	return nil
}

func runExpEpochBump(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp epoch bump", "Usage: dag-ctl exp epoch bump --reason R [--runtime-version V] [--git-sha SHA] [--graduated-id ID] [--actor A] [--json]", stdout)
	reason := fs.String("reason", "", "reason for runtime epoch bump (required)")
	runtimeVersion := fs.String("runtime-version", "", "runtime version label")
	gitSHA := fs.String("git-sha", "", "git commit SHA")
	graduatedID := fs.String("graduated-id", "", "graduated experiment ID")
	actor := fs.String("actor", "dag-ctl", "actor label")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp epoch bump: %s", strings.Join(fs.Args(), " "))
	}
	if strings.TrimSpace(*reason) == "" {
		return errors.New("exp epoch bump: --reason is required")
	}
	payload := map[string]any{
		"reason":                  strings.TrimSpace(*reason),
		"runtime_version":         strings.TrimSpace(*runtimeVersion),
		"git_sha":                 strings.TrimSpace(*gitSHA),
		"graduated_experiment_id": strings.TrimSpace(*graduatedID),
		"actor":                   strings.TrimSpace(*actor),
	}
	raw, err := callExpHTTP(deps, http.MethodPost, "/api/telemetry/experiments/epochs/bump", payload)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Epoch expEpochDTO `json:"epoch"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp epoch bump response: %w", err)
	}
	ep := resp.Epoch
	fmt.Fprintf(stdout, "Bumped runtime epoch to %d (reason=%q version=%q sha=%q graduated=%q)\n",
		ep.Epoch, ep.Reason, ep.RuntimeVersion, ep.GitSHA, ep.GraduatedExperimentID)
	return nil
}

func shortDigest(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

func runExpSchedule(args []string, stdout io.Writer, deps jevDeps) error {
	if len(args) == 0 || strings.HasPrefix(strings.TrimSpace(args[0]), "-") {
		for _, a := range args {
			if a == "-h" || a == "--help" {
				fmt.Fprint(stdout, expScheduleUsageText)
				return nil
			}
		}
		return runExpScheduleShow(args, stdout, deps)
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	rest := args[1:]
	switch sub {
	case "help", "-h", "--help":
		fmt.Fprint(stdout, expScheduleUsageText)
		return nil
	case "show":
		return runExpScheduleShow(rest, stdout, deps)
	case "sync":
		return runExpScheduleSync(rest, stdout, deps)
	case "history":
		return runExpScheduleHistory(rest, stdout, deps)
	case "verify":
		return runExpScheduleVerify(rest, stdout, deps)
	case "replay":
		return runExpScheduleReplay(rest, stdout, deps)
	default:
		fmt.Fprint(stdout, expScheduleUsageText)
		return fmt.Errorf("unknown exp schedule subcommand %q", sub)
	}
}

func runExpScheduleShow(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp schedule show", "Usage: dag-ctl exp schedule show [--json]", stdout)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp schedule show: %s", strings.Join(fs.Args(), " "))
	}
	raw, err := callExpHTTP(deps, http.MethodGet, "/api/telemetry/experiments/schedule", nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		ScheduleSHA256 string                `json:"schedule_sha256"`
		NowUTC         string                `json:"now_utc"`
		Experiments    []expScheduleEntryDTO `json:"experiments"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp schedule response: %w", err)
	}
	fmt.Fprintf(stdout, "Fari 2 Experiment Schedule | sha256=%s | now=%s | count=%d\n",
		resp.ScheduleSHA256, resp.NowUTC, len(resp.Experiments))
	for _, e := range resp.Experiments {
		fmt.Fprintf(stdout, "  %-28s state=%-8s pct=%3d%% layer=%s(%s) slice=[%d,%d) metric=%s flag=%s\n",
			e.ExperimentID, e.State, e.TreatmentPct, e.Layer, e.LayerMode, e.BucketStart, e.BucketEnd, e.PrimaryMetric, e.FlagKey)
	}
	return nil
}

func runExpScheduleSync(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp schedule sync", "Usage: dag-ctl exp schedule sync [--force] [--json]", stdout)
	force := fs.Bool("force", false, "reapply schedule even to protected states")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp schedule sync: %s", strings.Join(fs.Args(), " "))
	}
	raw, err := callExpHTTP(deps, http.MethodPost, "/api/telemetry/experiments/schedule/sync", map[string]any{
		"force": *force,
	})
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		ScheduleSHA256  string   `json:"schedule_sha256"`
		EntrySHA256     string   `json:"entry_sha256"`
		Applied         []string `json:"applied"`
		Skipped         []string `json:"skipped"`
		HistorySeq      int64    `json:"history_seq"`
		RuntimeEpoch    int64    `json:"runtime_epoch"`
		AppliedCount    int      `json:"applied_count"`
		SkippedCount    int      `json:"skipped_count"`
		HistoryAppended bool     `json:"history_appended"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp schedule sync response: %w", err)
	}
	fmt.Fprintf(stdout, "Schedule sync complete: sha256=%s epoch=%d applied=%d skipped=%d history_appended=%v seq=%d\n",
		shortDigest(resp.ScheduleSHA256), resp.RuntimeEpoch, resp.AppliedCount, resp.SkippedCount, resp.HistoryAppended, resp.HistorySeq)
	if len(resp.Applied) > 0 {
		fmt.Fprintf(stdout, "  applied: %s\n", strings.Join(resp.Applied, ", "))
	}
	if len(resp.Skipped) > 0 {
		fmt.Fprintf(stdout, "  skipped: %s\n", strings.Join(resp.Skipped, ", "))
	}
	return nil
}

func runExpScheduleHistory(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp schedule history", "Usage: dag-ctl exp schedule history [--limit N] [--json]", stdout)
	limit := fs.Int("limit", 50, "maximum history entries to return")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp schedule history: %s", strings.Join(fs.Args(), " "))
	}
	if *limit < 0 {
		return errors.New("--limit must be non-negative")
	}
	raw, err := callExpHTTP(deps, http.MethodGet, fmt.Sprintf("/api/telemetry/experiments/schedule/history?limit=%d", *limit), nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		History  []expScheduleHistoryDTO `json:"history"`
		Verified bool                    `json:"verified"`
		Count    int                     `json:"count"`
		Error    string                  `json:"error"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp schedule history response: %w", err)
	}
	fmt.Fprintf(stdout, "Schedule History (%d total entries, verified=%v)\n", resp.Count, resp.Verified)
	if resp.Error != "" {
		fmt.Fprintf(stdout, "  verification_error: %s\n", resp.Error)
	}
	if len(resp.History) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, h := range resp.History {
		fmt.Fprintf(stdout, "  #%d sha=%s prev=%s entry=%s applied=%d epoch=%d actor=%s\n",
			h.Seq, shortDigest(h.ScheduleSHA256), shortDigest(h.PrevEntrySHA256), shortDigest(h.EntrySHA256),
			h.AppliedCount, h.RuntimeEpoch, h.Actor)
	}
	return nil
}

func runExpScheduleVerify(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp schedule verify", "Usage: dag-ctl exp schedule verify [--json]", stdout)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp schedule verify: %s", strings.Join(fs.Args(), " "))
	}
	raw, err := callExpHTTP(deps, http.MethodGet, "/api/telemetry/experiments/schedule/history?limit=1", nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Verified bool   `json:"verified"`
		Count    int    `json:"count"`
		Error    string `json:"error"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp schedule verify response: %w", err)
	}
	if !resp.Verified {
		return fmt.Errorf("schedule history verification failed (%d entries): %s", resp.Count, resp.Error)
	}
	fmt.Fprintf(stdout, "Schedule history verified OK (%d entries)\n", resp.Count)
	return nil
}

func runExpScheduleReplay(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp schedule replay", "Usage: dag-ctl exp schedule replay --id ID [--at-sec N] [--sha SHA] [--json]", stdout)
	id := fs.String("id", "", "experiment ID to replay (required)")
	atSec := fs.Uint64("at-sec", 0, "Unix timestamp in seconds to evaluate")
	sha := fs.String("sha", "", "recorded Fari schedule SHA-256 to compare against")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp schedule replay: %s", strings.Join(fs.Args(), " "))
	}
	if strings.TrimSpace(*id) == "" {
		return errors.New("exp schedule replay: --id is required")
	}
	raw, err := callExpHTTP(deps, http.MethodPost, "/api/telemetry/experiments/schedule/replay", map[string]any{
		"experiment_id":   strings.TrimSpace(*id),
		"now_sec":         *atSec,
		"schedule_sha256": strings.TrimSpace(*sha),
	})
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Status             string              `json:"status"`
		CurrentScheduleSHA string              `json:"current_schedule_sha256"`
		Error              string              `json:"error,omitempty"`
		Entry              expScheduleEntryDTO `json:"entry"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode exp schedule replay response: %w", err)
	}
	fmt.Fprintf(stdout, "Replay %s at %d: status=%s state=%s pct=%d%% metric=%s current_sha=%s\n",
		strings.TrimSpace(*id), *atSec, resp.Status, resp.Entry.State, resp.Entry.TreatmentPct,
		resp.Entry.PrimaryMetric, shortDigest(resp.CurrentScheduleSHA))
	if resp.Error != "" {
		fmt.Fprintf(stdout, "  detail: %s\n", resp.Error)
	}
	return nil
}

func runExpTelemetry(args []string, stdout io.Writer, deps jevDeps) error {
	if len(args) == 0 {
		fmt.Fprint(stdout, expTelemetryUsageText)
		return errors.New("dag-ctl exp telemetry requires a subcommand")
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	rest := args[1:]
	switch sub {
	case "-h", "--help", "help":
		fmt.Fprint(stdout, expTelemetryUsageText)
		return nil
	case "routing":
		return runExpTelemetryRouting(rest, stdout, deps)
	case "overshoots":
		return runExpTelemetryOvershoots(rest, stdout, deps)
	case "cycles":
		return runExpTelemetryCycles(rest, stdout, deps)
	case "burn":
		return runExpTelemetryBurn(rest, stdout, deps)
	case "fari-candidates":
		return runExpTelemetryFariCandidates(rest, stdout, deps)
	default:
		fmt.Fprint(stdout, expTelemetryUsageText)
		return fmt.Errorf("unknown exp telemetry subcommand %q", sub)
	}
}

func fetchExpTelemetryQuery(
	deps jevDeps,
	stdout io.Writer,
	basePath string,
	bucket, extraKey, extraVal, extra2Key, extra2Val string,
	sinceNs int64,
	limit int,
	asJSON bool,
) ([]byte, bool, error) {
	if limit < 0 || sinceNs < 0 {
		return nil, false, errors.New("--limit and --since-ns must be non-negative")
	}
	q := url.Values{}
	if v := strings.TrimSpace(bucket); v != "" {
		q.Set("bucket_id", v)
	}
	if extraKey != "" && strings.TrimSpace(extraVal) != "" {
		q.Set(extraKey, strings.TrimSpace(extraVal))
	}
	if extra2Key != "" && strings.TrimSpace(extra2Val) != "" {
		q.Set(extra2Key, strings.TrimSpace(extra2Val))
	}
	if sinceNs > 0 {
		q.Set("since_ns", strconv.FormatInt(sinceNs, 10))
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	apiPath := basePath
	if enc := q.Encode(); enc != "" {
		apiPath += "?" + enc
	}
	raw, err := callExpHTTP(deps, http.MethodGet, apiPath, nil)
	if err != nil {
		return nil, false, err
	}
	if asJSON {
		writePrettyJSON(stdout, raw)
		return raw, true, nil
	}
	return raw, false, nil
}

func runExpTelemetryRouting(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp telemetry routing", "Usage: dag-ctl exp telemetry routing [--bucket B] [--reason R] [--experiment ID] [--since-ns N] [--limit N] [--json]", stdout)
	bucket := fs.String("bucket", "", "filter by bucket ID")
	reason := fs.String("reason", "", "filter by routing reason")
	expID := fs.String("experiment", "", "filter by experiment ID")
	sinceNs := fs.Int64("since-ns", 0, "filter events with created_at_ns >= since-ns")
	limit := fs.Int("limit", 100, "maximum events to return")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp telemetry routing: %s", strings.Join(fs.Args(), " "))
	}
	raw, printed, err := fetchExpTelemetryQuery(deps, stdout, "/api/telemetry/quota/routing", *bucket, "reason", *reason, "experiment_id", *expID, *sinceNs, *limit, *asJSON)
	if err != nil || printed {
		return err
	}
	var resp struct {
		Summary expRoutingSummaryDTO `json:"summary"`
		Events  []expRoutingEventDTO `json:"events"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode routing telemetry response: %w", err)
	}
	fmt.Fprintf(stdout, "Routing Events (total=%d, flash_precheck_caught=%d, wtu_avoided_est=%.3f)\n",
		resp.Summary.Total, resp.Summary.FlashPrecheckCaught, resp.Summary.TotalWTUAvoidedEst)
	if len(resp.Events) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, ev := range resp.Events {
		fmt.Fprintf(stdout, "  #%d reason=%s bucket=%s(%.1f%%) %s->%s swarm=%s task=%s wtu_avoided=%.3f exp=%s/%s\n",
			ev.ID, ev.Reason, ev.BucketID, ev.BucketPct, ev.RequestedModel, ev.ChosenModel,
			ev.SwarmID, ev.TaskName, ev.WTUAvoidedEst, ev.ExperimentID, ev.Arm)
	}
	return nil
}

func runExpTelemetryOvershoots(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp telemetry overshoots", "Usage: dag-ctl exp telemetry overshoots [--bucket B] [--origin O] [--since-ns N] [--limit N] [--json]", stdout)
	bucket := fs.String("bucket", "", "filter by bucket ID")
	origin := fs.String("origin", "", "filter by overshoot origin")
	sinceNs := fs.Int64("since-ns", 0, "filter overshoots with created_at_ns >= since-ns")
	limit := fs.Int("limit", 100, "maximum overshoots to return")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp telemetry overshoots: %s", strings.Join(fs.Args(), " "))
	}
	raw, printed, err := fetchExpTelemetryQuery(deps, stdout, "/api/telemetry/quota/overshoots", *bucket, "origin", *origin, "", "", *sinceNs, *limit, *asJSON)
	if err != nil || printed {
		return err
	}
	var resp struct {
		Summary    expQuotaOvershootSummaryDTO `json:"summary"`
		Overshoots []expQuotaOvershootDTO      `json:"overshoots"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode quota overshoots response: %w", err)
	}
	fmt.Fprintf(stdout, "Quota Overshoots (total=%d, total_wtu_est=%.3f)\n",
		resp.Summary.Total, resp.Summary.TotalWTUEst)
	if len(resp.Overshoots) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, ov := range resp.Overshoots {
		fmt.Fprintf(stdout, "  #%d bucket=%s pct=%.1f%% floor=%.1f%% origin=%s poll_age=%.0fs model=%s wtu=%.3f swarm=%s task=%s\n",
			ov.ID, ov.BucketID, ov.BucketPct, ov.FreezeFloorPct, ov.Origin, ov.StalePollAgeSec, ov.ModelID, ov.WTUEst, ov.SwarmID, ov.TaskName)
	}
	return nil
}

func runExpTelemetryCycles(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp telemetry cycles", "Usage: dag-ctl exp telemetry cycles [--bucket B] [--since-ns N] [--limit N] [--json]", stdout)
	bucket := fs.String("bucket", "", "filter by bucket ID")
	sinceNs := fs.Int64("since-ns", 0, "filter cycles with cycle_end_ns >= since-ns")
	limit := fs.Int("limit", 100, "maximum cycles to return")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp telemetry cycles: %s", strings.Join(fs.Args(), " "))
	}
	raw, printed, err := fetchExpTelemetryQuery(deps, stdout, "/api/telemetry/quota/cycles", *bucket, "", "", "", "", *sinceNs, *limit, *asJSON)
	if err != nil || printed {
		return err
	}
	var resp struct {
		Cycles []expQuotaCycleDTO `json:"cycles"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode quota cycles response: %w", err)
	}
	fmt.Fprintf(stdout, "Quota Cycle Summaries (%d)\n", len(resp.Cycles))
	if len(resp.Cycles) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, c := range resp.Cycles {
		fmt.Fprintf(stdout, "  #%d bucket=%s expired_unused=%.1f%% reset_to=%.1f%% soft_min=%.1f frozen_min=%.1f peak5m=%.1f%% peak1h=%.1f%% pace_err=%.2f samples=%d\n",
			c.ID, c.BucketID, c.ExpiredUnusedPct, c.ResetToPct, c.MinutesAtOrBelowSoft, c.MinutesFrozen, c.Peak5mBurnPct, c.Peak1hBurnPct, c.PaceAreaError, c.SampleCount)
	}
	return nil
}

func runExpTelemetryBurn(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp telemetry burn", "Usage: dag-ctl exp telemetry burn [--bucket B] [--since-ns N] [--limit N] [--json]", stdout)
	bucket := fs.String("bucket", "", "filter by bucket ID")
	sinceNs := fs.Int64("since-ns", 0, "filter ticks with ts_ns >= since-ns")
	limit := fs.Int("limit", 100, "maximum ticks to return")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp telemetry burn: %s", strings.Join(fs.Args(), " "))
	}
	raw, printed, err := fetchExpTelemetryQuery(deps, stdout, "/api/telemetry/quota/burn", *bucket, "", "", "", "", *sinceNs, *limit, *asJSON)
	if err != nil || printed {
		return err
	}
	var resp struct {
		Ticks []expQuotaBurnTickDTO `json:"ticks"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode quota burn response: %w", err)
	}
	fmt.Fprintf(stdout, "Quota Burn Ticks (%d)\n", len(resp.Ticks))
	if len(resp.Ticks) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, tk := range resp.Ticks {
		fmt.Fprintf(stdout, "  #%d bucket=%s rem=%.1f%% delta_pct=%.2f%% total_wtu=%.3f worker=%.3f verifier=%.3f coord=%.3f ext=%.3f active=%d/%d/%d\n",
			tk.ID, tk.BucketID, tk.RemainingPct, tk.TotalDeltaPct, tk.TotalDeltaWTUEst,
			tk.NectereWorkerWTUDelta, tk.NectereVerifierWTUDelta, tk.NectereCoordinatorWTUDelta, tk.UnattributedExternalDelta,
			tk.ActiveWorkers, tk.ActiveVerifiers, tk.ActiveCoordinators)
	}
	return nil
}

func runExpTelemetryFariCandidates(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp telemetry fari-candidates", "Usage: dag-ctl exp telemetry fari-candidates [--min-score N] [--limit N] [--json]", stdout)
	minScore := fs.Int("min-score", 60, "minimum candidate score [0..100]")
	limit := fs.Int("limit", 50, "maximum candidates to return")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp telemetry fari-candidates: %s", strings.Join(fs.Args(), " "))
	}
	if *minScore < 0 || *minScore > 100 {
		return errors.New("--min-score must be in [0, 100]")
	}
	if *limit < 0 {
		return errors.New("--limit must be non-negative")
	}
	apiPath := fmt.Sprintf("/api/telemetry/fari/candidates?min_score=%d&limit=%d", *minScore, *limit)
	raw, err := callExpHTTP(deps, http.MethodGet, apiPath, nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Candidates []expFariCandidateDTO `json:"candidates"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode fari candidates response: %w", err)
	}
	fmt.Fprintf(stdout, "Fari Migration Candidates (%d)\n", len(resp.Candidates))
	if len(resp.Candidates) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, c := range resp.Candidates {
		fmt.Fprintf(stdout, "  score=%3d %s:%d %s (branches=%d params=%d) reasons=%s\n",
			c.Score, c.FilePath, c.Line, c.FuncName, c.BranchCount, c.ParamCount, strings.Join(c.Reasons, ","))
	}
	return nil
}
