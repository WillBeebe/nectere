package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"strings"
	"unicode"
)

type jevTaperPolicyDTO struct {
	Mode                        string  `json:"mode"`
	ExperimentID                string  `json:"experiment_id"`
	MinConfThinking             float64 `json:"min_conf_thinking"`
	MinConfModel                float64 `json:"min_conf_model"`
	MinConfEscalate             float64 `json:"min_conf_escalate"`
	MinModelCallsBeforeTaper    int     `json:"min_model_calls_before_taper"`
	MinStepsBeforeTaper         int     `json:"min_steps_before_taper"`
	CheckIntervalCalls          int     `json:"check_interval_calls"`
	CheckIntervalSteps          int     `json:"check_interval_steps"`
	SwitchCooldownSec           int     `json:"switch_cooldown_sec"`
	MaxSwitchesPerGen           int     `json:"max_switches_per_gen"`
	SyncDecisionTimeoutMs       int     `json:"sync_decision_timeout_ms"`
	TreatmentPct                int     `json:"treatment_pct"`
	SafeStepGate                bool    `json:"safe_step_gate"`
	StartRoutingEnabled         bool    `json:"start_routing_enabled"`
	GraphPropagationEnabled     bool    `json:"graph_propagation_enabled"`
	AllowLiteTail               bool    `json:"allow_lite_tail"`
	ParentMidTaskComlinkEnabled bool    `json:"parent_mid_task_comlink_enabled"`
	CacheBreakEvenGate          bool    `json:"cache_break_even_gate"`
	SingleJumpOnCacheBust       bool    `json:"single_jump_on_cache_bust"`
	CrossTierEscalation         bool    `json:"cross_tier_escalation"`
	EscalationAllRoles          bool    `json:"escalation_all_roles"`
}

type jevCompactPolicyDTO struct {
	Mode                    string  `json:"mode"`
	ExperimentID            string  `json:"experiment_id"`
	CheckpointModel         string  `json:"checkpoint_model,omitempty"`
	MinConfCompact          float64 `json:"min_conf_compact"`
	MinConfRotate           float64 `json:"min_conf_rotate"`
	MinWTUCtxTokens         int64   `json:"min_wtu_ctx_tokens"`
	MinCallCtxTokens        int64   `json:"min_call_ctx_tokens"`
	RotateBoundaryCtxTokens int64   `json:"rotate_boundary_ctx_tokens"`
	MinStepsSinceCheckpoint int     `json:"min_steps_since_checkpoint"`
	CheckIntervalSteps      int     `json:"check_interval_steps"`
	CooldownSec             int     `json:"cooldown_sec"`
	MaxCompactionsPerGen    int     `json:"max_compactions_per_gen"`
	CacheColdIdleSec        int64   `json:"cache_cold_idle_sec"`
	TreatmentPct            int     `json:"treatment_pct"`
	SyncTimeoutMs           int     `json:"sync_timeout_ms"`
	SafeStepGate            bool    `json:"safe_step_gate"`
	AllowCoordinatorShadow  bool    `json:"allow_coordinator_shadow"`
	AllowCoordinatorActuate bool    `json:"allow_coordinator_actuate"`
	CompactOnModelSwitch    bool    `json:"compact_on_model_switch"`
	OffloadCheckpointModel  bool    `json:"offload_checkpoint_model"`
	Adaptive                bool    `json:"adaptive"`
}

type jevPolicyOverrideMetaDTO struct {
	UpdatedAtUTC string         `json:"updated_at_utc,omitempty"`
	UpdatedBy    string         `json:"updated_by,omitempty"`
	Taper        map[string]any `json:"taper,omitempty"`
	Compact      map[string]any `json:"compact,omitempty"`
}

type jevRuntimePolicyResponseDTO struct {
	Taper               jevTaperPolicyDTO         `json:"taper"`
	Compact             jevCompactPolicyDTO       `json:"compact"`
	EnvTaper            jevTaperPolicyDTO         `json:"env_taper"`
	EnvCompact          jevCompactPolicyDTO       `json:"env_compact"`
	Override            *jevPolicyOverrideMetaDTO `json:"override,omitempty"`
	HasOverride         bool                      `json:"has_override"`
	Persisted           bool                      `json:"persisted"`
	PolicyPath          string                    `json:"policy_path,omitempty"`
	Reset               bool                      `json:"reset,omitempty"`
	ApplyToActiveSwarms bool                      `json:"apply_to_active_swarms,omitempty"`
	AppliedActiveSwarms int                       `json:"applied_active_swarms,omitempty"`
	UpdatedSwarmIDs     []string                  `json:"updated_swarm_ids,omitempty"`
}

func normalizePolicyModeFlag(raw, flagName string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	switch norm {
	case "off", "shadow", "ab", "active":
		return norm, nil
	default:
		return "", fmt.Errorf("--%s must be one of off, shadow, ab, or active (got %q)", flagName, raw)
	}
}

func validateConfFlag(v float64, flagName string) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 || v > 1.0 {
		return fmt.Errorf("--%s must be finite and in (0, 1] (got %v)", flagName, v)
	}
	return nil
}

func runJevPolicyWithDeps(args []string, stdout io.Writer, deps jevDeps) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	deps = deps.withDefaults()

	action := "show"
	rest := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		action = strings.ToLower(strings.TrimSpace(args[0]))
		rest = args[1:]
	}

	switch action {
	case "show", "get":
		return runJevPolicyShow(rest, stdout, deps)
	case "set":
		return runJevPolicySet(rest, stdout, deps)
	case "reset":
		return runJevPolicyReset(rest, stdout, deps)
	default:
		return fmt.Errorf("unknown jev policy subcommand %q (want show|set|reset)", action)
	}
}

func callJevPolicyHTTP(deps jevDeps, method string, body any) ([]byte, error) {
	rt, err := deps.loadRuntime()
	if err != nil || rt == nil || rt.Port <= 0 {
		if err != nil {
			return nil, fmt.Errorf("dag-ctl jev policy requires a running dag-runner (start via 'dag-ctl daemon start'): %w", err)
		}
		return nil, errors.New("dag-ctl jev policy requires a running dag-runner (start via 'dag-ctl daemon start')")
	}
	return doJevSidecarHTTP(deps.httpClient, rt, method, "/api/telemetry/jev/policy", body)
}

func runJevPolicyShow(args []string, stdout io.Writer, deps jevDeps) error {
	fs := flag.NewFlagSet("jev policy show", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("usage: dag-ctl jev policy [show] [--json]: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for jev policy show: %s", strings.Join(fs.Args(), " "))
	}

	raw, err := callJevPolicyHTTP(deps, http.MethodGet, nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	return renderJevPolicy(stdout, raw)
}

func runJevPolicyReset(args []string, stdout io.Writer, deps jevDeps) error {
	fs := flag.NewFlagSet("jev policy reset", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	applyActive := fs.Bool("apply-active", false, "propagate reset policy to active swarms with explicit overrides")
	updatedBy := fs.String("updated-by", "dag-ctl", "operator label recorded on runtime policy change")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("usage: dag-ctl jev policy reset [--apply-active] [--updated-by NAME] [--json]: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for jev policy reset: %s", strings.Join(fs.Args(), " "))
	}

	payload := map[string]any{
		"reset":                  true,
		"apply_to_active_swarms": *applyActive,
	}
	if who := strings.TrimSpace(*updatedBy); who != "" {
		payload["updated_by"] = who
	}
	raw, err := callJevPolicyHTTP(deps, http.MethodPost, payload)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	return renderJevPolicy(stdout, raw)
}

func runJevPolicySet(args []string, stdout io.Writer, deps jevDeps) error {
	fs := flag.NewFlagSet("jev policy set", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	taperMode := fs.String("taper-mode", "", "dynamic taper mode: off|shadow|ab|active")
	taperExpID := fs.String("taper-experiment-id", "", "taper experiment ID (empty clears override back to default)")
	treatmentPct := fs.Int("treatment-pct", 0, "taper treatment percentage [0..100]")
	startRouting := fs.Bool("start-routing", false, "enable task-start model routing")
	graphProp := fs.Bool("graph-propagation", false, "enable graph-aware taper propagation")
	allowLiteTail := fs.Bool("allow-lite-tail", false, "allow flash-lite tail switches on trivial steps")
	safeStepGate := fs.Bool("safe-step-gate", false, "enforce safe-step gate before mid-task taper")
	parentComlink := fs.Bool("parent-comlink", false, "enable parent mid-task Comlink taper")
	cacheBreakEven := fs.Bool("cache-break-even", false, "block downward switches when KV-cache bust exceeds expected remaining savings")
	singleJumpCacheBust := fs.Bool("single-jump-cache-bust", false, "jump directly to lowest eligible rung above rank floor on warm cache bust")
	crossTierEscalation := fs.Bool("cross-tier-escalation", false, "allow upward escalation to cross tiers when stuck")
	escalationAllRoles := fs.Bool("escalation-all-roles", false, "allow upward-only same-family mid-task escalation for verifiers")
	minConfThinking := fs.Float64("min-conf-thinking", 0, "minimum confidence for thinking-effort taper (0, 1]")
	minConfModel := fs.Float64("min-conf-model", 0, "minimum confidence for model-tier taper (0, 1]")
	minConfEscalate := fs.Float64("min-conf-escalate", 0, "minimum confidence for upward escalation (0, 1]")
	minModelCalls := fs.Int("min-model-calls", 0, "minimum model calls before mid-task taper (>= 1)")
	minSteps := fs.Int("min-steps", 0, "minimum steps before mid-task taper (>= 1)")
	checkIntCalls := fs.Int("check-interval-calls", 0, "mid-task taper check interval in calls (>= 1)")
	checkIntSteps := fs.Int("check-interval-steps", 0, "mid-task taper check interval in steps (>= 1)")
	cooldownSec := fs.Int("switch-cooldown-sec", 0, "cooldown between taper switches in seconds (>= 1)")
	maxSwitches := fs.Int("max-switches", 0, "max taper switches per generation (>= 1)")
	syncTimeoutMs := fs.Int("sync-timeout-ms", 0, "synchronous decision timeout in ms (>= 1)")

	compactMode := fs.String("compact-mode", "", "context compaction mode: off|shadow|ab|active")
	compactPct := fs.Int("compact-treatment-pct", 0, "compaction treatment percentage [0..100]")
	compactExpID := fs.String("compact-experiment-id", "", "compaction experiment ID")
	compactCkptModel := fs.String("compact-checkpoint-model", "", "compaction checkpoint summarizer model")
	compactCoordShadow := fs.Bool("compact-allow-coord-shadow", false, "allow coordinator compaction shadow logging")
	compactCoordActuate := fs.Bool("compact-allow-coord-actuate", false, "allow coordinator compaction actuation")
	compactOnSwitch := fs.Bool("compact-on-model-switch", false, "trigger compaction check on model switch")
	compactAdaptive := fs.Bool("compact-adaptive", false, "learn from completed tasks to skip uneconomic warm compactions")
	compactOffload := fs.Bool("compact-offload-checkpoint", false, "offload checkpoint summarization to smaller model")

	applyActive := fs.Bool("apply-active", false, "propagate taper update to active swarms with explicit overrides")
	resetFirst := fs.Bool("reset-first", false, "reset previous runtime overrides before applying this patch")
	updatedBy := fs.String("updated-by", "dag-ctl", "operator label recorded on runtime policy change")
	asJSON := fs.Bool("json", false, "output JSON")

	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("usage: dag-ctl jev policy set [flags]: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for jev policy set: %s", strings.Join(fs.Args(), " "))
	}

	taperPatch := make(map[string]any)
	compactPatch := make(map[string]any)

	if flagWasSet(fs, "taper-mode") {
		m, err := normalizePolicyModeFlag(*taperMode, "taper-mode")
		if err != nil {
			return err
		}
		taperPatch["mode"] = m
	}
	if flagWasSet(fs, "taper-experiment-id") {
		trimmed := strings.TrimSpace(*taperExpID)
		if len(trimmed) > 128 {
			return fmt.Errorf("--taper-experiment-id must be at most 128 bytes (got %d)", len(trimmed))
		}
		for _, r := range trimmed {
			if unicode.IsControl(r) {
				return fmt.Errorf("--taper-experiment-id must not contain control characters (got %q)", trimmed)
			}
		}
		taperPatch["experiment_id"] = trimmed
	}
	if flagWasSet(fs, "treatment-pct") {
		if *treatmentPct < 0 || *treatmentPct > 100 {
			return fmt.Errorf("--treatment-pct must be in [0, 100] (got %d)", *treatmentPct)
		}
		taperPatch["treatment_pct"] = *treatmentPct
	}
	for _, bf := range []struct {
		flag string
		key  string
		val  bool
	}{
		{"start-routing", "start_routing_enabled", *startRouting},
		{"graph-propagation", "graph_propagation_enabled", *graphProp},
		{"allow-lite-tail", "allow_lite_tail", *allowLiteTail},
		{"safe-step-gate", "safe_step_gate", *safeStepGate},
		{"parent-comlink", "parent_mid_task_comlink_enabled", *parentComlink},
		{"cache-break-even", "cache_break_even_gate", *cacheBreakEven},
		{"single-jump-cache-bust", "single_jump_on_cache_bust", *singleJumpCacheBust},
		{"cross-tier-escalation", "cross_tier_escalation", *crossTierEscalation},
		{"escalation-all-roles", "escalation_all_roles", *escalationAllRoles},
	} {
		if flagWasSet(fs, bf.flag) {
			taperPatch[bf.key] = bf.val
		}
	}
	for _, ff := range []struct {
		flag string
		key  string
		val  float64
	}{
		{"min-conf-thinking", "min_conf_thinking", *minConfThinking},
		{"min-conf-model", "min_conf_model", *minConfModel},
		{"min-conf-escalate", "min_conf_escalate", *minConfEscalate},
	} {
		if flagWasSet(fs, ff.flag) {
			if err := validateConfFlag(ff.val, ff.flag); err != nil {
				return err
			}
			taperPatch[ff.key] = ff.val
		}
	}
	for _, inf := range []struct {
		flag string
		key  string
		val  int
	}{
		{"min-model-calls", "min_model_calls_before_taper", *minModelCalls},
		{"min-steps", "min_steps_before_taper", *minSteps},
		{"check-interval-calls", "check_interval_calls", *checkIntCalls},
		{"check-interval-steps", "check_interval_steps", *checkIntSteps},
		{"switch-cooldown-sec", "switch_cooldown_sec", *cooldownSec},
		{"max-switches", "max_switches_per_gen", *maxSwitches},
		{"sync-timeout-ms", "sync_decision_timeout_ms", *syncTimeoutMs},
	} {
		if flagWasSet(fs, inf.flag) {
			if inf.val < 1 {
				return fmt.Errorf("--%s must be >= 1 (got %d)", inf.flag, inf.val)
			}
			taperPatch[inf.key] = inf.val
		}
	}

	if flagWasSet(fs, "compact-mode") {
		m, err := normalizePolicyModeFlag(*compactMode, "compact-mode")
		if err != nil {
			return err
		}
		compactPatch["mode"] = m
	}
	if flagWasSet(fs, "compact-treatment-pct") {
		if *compactPct < 0 || *compactPct > 100 {
			return fmt.Errorf("--compact-treatment-pct must be in [0, 100] (got %d)", *compactPct)
		}
		compactPatch["treatment_pct"] = *compactPct
	}
	if flagWasSet(fs, "compact-experiment-id") {
		trimmed := strings.TrimSpace(*compactExpID)
		if trimmed == "" {
			return errors.New("--compact-experiment-id must be non-empty")
		}
		compactPatch["experiment_id"] = trimmed
	}
	if flagWasSet(fs, "compact-checkpoint-model") {
		compactPatch["checkpoint_model"] = strings.TrimSpace(*compactCkptModel)
	}
	for _, bf := range []struct {
		flag string
		key  string
		val  bool
	}{
		{"compact-allow-coord-shadow", "allow_coordinator_shadow", *compactCoordShadow},
		{"compact-allow-coord-actuate", "allow_coordinator_actuate", *compactCoordActuate},
		{"compact-on-model-switch", "compact_on_model_switch", *compactOnSwitch},
		{"compact-adaptive", "adaptive", *compactAdaptive},
		{"compact-offload-checkpoint", "offload_checkpoint_model", *compactOffload},
	} {
		if flagWasSet(fs, bf.flag) {
			compactPatch[bf.key] = bf.val
		}
	}

	if len(taperPatch) == 0 && len(compactPatch) == 0 && !*applyActive && !*resetFirst {
		return errors.New("dag-ctl jev policy set: specify at least one policy flag (e.g. --taper-mode active --treatment-pct 100 --start-routing=false) or --apply-active")
	}

	payload := map[string]any{}
	if len(taperPatch) > 0 {
		payload["taper"] = taperPatch
	}
	if len(compactPatch) > 0 {
		payload["compact"] = compactPatch
	}
	if *applyActive {
		payload["apply_to_active_swarms"] = true
	}
	if *resetFirst {
		payload["reset"] = true
	}
	if who := strings.TrimSpace(*updatedBy); who != "" {
		payload["updated_by"] = who
	}

	raw, err := callJevPolicyHTTP(deps, http.MethodPost, payload)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	return renderJevPolicy(stdout, raw)
}

func renderJevPolicy(w io.Writer, raw []byte) error {
	var resp jevRuntimePolicyResponseDTO
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode jev policy response: %w", err)
	}

	statusLine := "env_default (no runtime override active)"
	if resp.HasOverride {
		statusLine = "override_active"
		if resp.Override != nil && resp.Override.UpdatedBy != "" {
			statusLine += fmt.Sprintf(" by=%s", resp.Override.UpdatedBy)
		}
		if resp.Override != nil && resp.Override.UpdatedAtUTC != "" {
			statusLine += fmt.Sprintf(" at=%s", resp.Override.UpdatedAtUTC)
		}
	}
	if resp.Reset {
		statusLine = "reset_to_env_default"
	}

	fmt.Fprintln(w, "=== Jev Runtime Policy ===")
	fmt.Fprintf(w, "status          : %s\n", statusLine)
	if resp.PolicyPath != "" {
		fmt.Fprintf(w, "override_file   : %s (persisted=%v)\n", resp.PolicyPath, resp.Persisted)
	} else {
		fmt.Fprintf(w, "override_file   : (in-memory only; persisted=%v)\n", resp.Persisted)
	}
	if resp.ApplyToActiveSwarms {
		fmt.Fprintf(w, "active_swarms   : updated_explicit=%d", resp.AppliedActiveSwarms)
		if len(resp.UpdatedSwarmIDs) > 0 {
			fmt.Fprintf(w, " (%s)", strings.Join(resp.UpdatedSwarmIDs, ", "))
		}
		fmt.Fprintln(w)
	}

	t := resp.Taper
	et := resp.EnvTaper
	fmt.Fprintln(w, "\n[DynamicModelPolicy (taper)]")
	fmt.Fprintf(w, "  mode=%s (%d%% treatment)  env_baseline=%s (%d%%)", t.Mode, t.TreatmentPct, et.Mode, et.TreatmentPct)
	if expID := strings.TrimSpace(t.ExperimentID); expID != "" {
		fmt.Fprintf(w, "  experiment_id=%s", expID)
	}
	fmt.Fprintln(w)
	fmt.Fprintf(w, "  start_routing=%v (env=%v)  graph_prop=%v  allow_lite_tail=%v  safe_step_gate=%v  parent_comlink=%v\n",
		t.StartRoutingEnabled, et.StartRoutingEnabled, t.GraphPropagationEnabled, t.AllowLiteTail, t.SafeStepGate, t.ParentMidTaskComlinkEnabled)
	fmt.Fprintf(w, "  cache_break_even_gate=%v (env=%v)  single_jump_on_cache_bust=%v (env=%v)  cross_tier_escalation=%v (env=%v)  escalation_all_roles=%v (env=%v)\n",
		t.CacheBreakEvenGate, et.CacheBreakEvenGate, t.SingleJumpOnCacheBust, et.SingleJumpOnCacheBust,
		t.CrossTierEscalation, et.CrossTierEscalation, t.EscalationAllRoles, et.EscalationAllRoles)
	fmt.Fprintf(w, "  min_conf: thinking=%.2f model=%.2f escalate=%.2f  min_calls=%d min_steps=%d interval=%dc/%ds cooldown=%ds max_switches=%d timeout=%dms\n",
		t.MinConfThinking, t.MinConfModel, t.MinConfEscalate,
		t.MinModelCallsBeforeTaper, t.MinStepsBeforeTaper,
		t.CheckIntervalCalls, t.CheckIntervalSteps,
		t.SwitchCooldownSec, t.MaxSwitchesPerGen, t.SyncDecisionTimeoutMs)

	c := resp.Compact
	ec := resp.EnvCompact
	fmt.Fprintln(w, "\n[ContextCompactPolicy (compact)]")
	fmt.Fprintf(w, "  mode=%s (%d%% treatment)  env_baseline=%s (%d%%)  experiment_id=%s  ckpt_model=%q\n",
		c.Mode, c.TreatmentPct, ec.Mode, ec.TreatmentPct, c.ExperimentID, c.CheckpointModel)
	fmt.Fprintf(w, "  coord_shadow=%v  coord_actuate=%v  compact_on_switch=%v  offload_ckpt=%v  adaptive=%v  safe_step_gate=%v\n",
		c.AllowCoordinatorShadow, c.AllowCoordinatorActuate, c.CompactOnModelSwitch, c.OffloadCheckpointModel, c.Adaptive, c.SafeStepGate)
	fmt.Fprintf(w, "  min_conf: compact=%.2f rotate=%.2f  wtu=%d call=%d rotate_boundary=%d min_steps=%d interval=%ds cooldown=%ds max=%d cold=%ds timeout=%dms\n",
		c.MinConfCompact, c.MinConfRotate, c.MinWTUCtxTokens, c.MinCallCtxTokens, c.RotateBoundaryCtxTokens,
		c.MinStepsSinceCheckpoint, c.CheckIntervalSteps, c.CooldownSec, c.MaxCompactionsPerGen, c.CacheColdIdleSec, c.SyncTimeoutMs)
	return nil
}
