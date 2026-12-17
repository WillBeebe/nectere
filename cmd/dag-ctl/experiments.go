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
	AcceptRate         float64 `json:"accept_rate"`
	Gen1AcceptRate     float64 `json:"gen1_accept_rate"`
	ErrorRate          float64 `json:"error_rate"`
	MeanCostUSD        float64 `json:"mean_cost_usd"`
	MedianCostUSD      float64 `json:"median_cost_usd"`
	TrimmedMeanCostUSD float64 `json:"trimmed_mean_cost_usd"`
	MeanDurationMs     float64 `json:"mean_duration_ms"`
	P95DurationMs      float64 `json:"p95_duration_ms"`
	N                  int     `json:"n"`
	Accepted           int     `json:"accepted"`
	Gen1Accepted       int     `json:"gen1_accepted"`
	ErrorTasks         int     `json:"error_tasks"`
	CostValidN         int     `json:"cost_valid_n"`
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
	AcceptDeltaPP     float64       `json:"accept_delta_pp"`
	Gen1AcceptDeltaPP float64       `json:"gen1_accept_delta_pp"`
	ErrorDeltaPP      float64       `json:"error_delta_pp"`
	FromPct           int           `json:"from_pct"`
	ToPct             int           `json:"to_pct"`
	EpochDriftWarning bool          `json:"epoch_drift_warning"`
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
	primaryMetric := fs.String("primary-metric", "trimmed_mean_cost_usd", "primary metric: trimmed_mean_cost_usd|accept_rate|gen1_accept_rate|duration_ms")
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
	ev := resp.Evaluation
	fmt.Fprintf(stdout, "eval     : action=%s (%s@%d%% -> %s@%d%%) reason=%s srm_detected=%v epoch_drift=%v\n",
		ev.Action, ev.FromState, ev.FromPct, ev.ToState, ev.ToPct, ev.Reason, ev.SRM.Detected, ev.EpochDriftWarning)
	fmt.Fprintf(stdout, "p_values : accept=%.4g gen1=%.4g cost=%.4g duration=%.4g\n",
		ev.PValues.AcceptRate, ev.PValues.Gen1AcceptRate, ev.PValues.CostUSD, ev.PValues.DurationMs)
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
