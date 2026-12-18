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
	"slices"
	"strings"
	"time"
)

const swarmWakeScheduleUsageText = `Usage: dag-ctl swarm wake-schedule <subcommand> [arguments] [flags]

Manage durable scheduled swarm wakes (once_at, 5-field UTC cron, on_quota_reset).

Subcommands:
  list <swarm_id> [--all] [--json]
      List scheduled wakes for a swarm (enabled only by default; pass --all to include disabled).
  add <swarm_id> --trigger once_at|cron|on_quota_reset [flags] [--json]
      Create a scheduled wake:
        --at RFC3339            UTC/RFC3339 timestamp for once_at
        --cron EXPR             5-field UTC cron expression for cron
        --bucket "*"            quota bucket ID or "*" wildcard for on_quota_reset
        --action KIND           wake_member | evaluate_and_retrain | evaluate_retrain_and_wake
        --member NAME           target member to wake (default: coordinator)
        --always-wake           always wake member on evaluate_retrain_and_wake
        --apply-eval            apply non-hold evaluation transitions during evaluate_and_retrain
        --min-fari-candidates N Fari candidate threshold (>=60 score) for conditional wake (default: 3)
        --prompt TEXT           optional wake prompt
  delete <swarm_id> <schedule_id> [--json]
      Delete a scheduled wake and cancel its runtime timers.
  fire <swarm_id> <schedule_id> [--json]
      Immediately trigger a scheduled wake's action.
`

const expBanditUsageText = `Usage: dag-ctl exp bandit [status|retrain] [flags]

Inspect or retrain the in-memory LinUCB/Thompson contextual bandit backed by SHA-256 SQLite snapshots.

Subcommands:
  status [--limit N] [--json]
      Show active bandit model weights summary and persisted snapshots (default).
  retrain [--reason R] [--json]
      Retrain the contextual bandit from jev_experiment_trials and persist a new SHA-256 snapshot.
`

// Decoupled JSON DTOs (no internal/decisions or internal/swarm import).

type scheduledWakeDTO struct {
	ScheduleID         string `json:"schedule_id"`
	SwarmID            string `json:"swarm_id"`
	MemberName         string `json:"member_name"`
	TriggerKind        string `json:"trigger_kind"`
	TriggerExpr        string `json:"trigger_expr,omitempty"`
	BucketID           string `json:"bucket_id,omitempty"`
	ActionKind         string `json:"action_kind"`
	Prompt             string `json:"prompt,omitempty"`
	LastStatus         string `json:"last_status,omitempty"`
	NextFireAtNs       int64  `json:"next_fire_at_ns,omitempty"`
	LastFiredAtNs      int64  `json:"last_fired_at_ns,omitempty"`
	LastFiredResetAtNs int64  `json:"last_fired_reset_at_ns,omitempty"`
	CreatedAtNs        int64  `json:"created_at_ns,omitempty"`
	UpdatedAtNs        int64  `json:"updated_at_ns,omitempty"`
	MinFariCandidates  int    `json:"min_fari_candidates"`
	FireCount          int    `json:"fire_count"`
	AlwaysWake         bool   `json:"always_wake"`
	ApplyEval          bool   `json:"apply_eval"`
	Enabled            bool   `json:"enabled"`
}

type banditArmStateDTO struct {
	MeanReward float64 `json:"mean_reward"`
	Count      int     `json:"count"`
}

type banditExpStateDTO struct {
	Control      *banditArmStateDTO `json:"control,omitempty"`
	Treatment    *banditArmStateDTO `json:"treatment,omitempty"`
	ExperimentID string             `json:"experiment_id"`
}

type banditModelDTO struct {
	Experiments   map[string]*banditExpStateDTO `json:"experiments,omitempty"`
	WeightsSHA256 string                        `json:"weights_sha256"`
	Algorithm     string                        `json:"algorithm"`
	SnapshotID    int64                         `json:"snapshot_id"`
	RuntimeEpoch  int64                         `json:"runtime_epoch"`
	TrainedAtNs   int64                         `json:"trained_at_ns"`
	TotalTrials   int                           `json:"total_trials"`
}

type banditSnapshotMetaDTO struct {
	Algorithm       string `json:"algorithm"`
	WeightsSHA256   string `json:"weights_sha256"`
	Reason          string `json:"reason,omitempty"`
	SnapshotID      int64  `json:"snapshot_id"`
	RuntimeEpoch    int64  `json:"runtime_epoch"`
	TrainedAtNs     int64  `json:"trained_at_ns"`
	TotalTrials     int    `json:"total_trials"`
	ExperimentCount int    `json:"experiment_count"`
}

func cmdSwarmWakeSchedule(args []string) {
	if err := runSwarmWakeSchedule(args, os.Stdout, defaultJevDeps()); err != nil && !errors.Is(err, flag.ErrHelp) {
		fatalf("%v", err)
	}
}

func runSwarmWakeSchedule(args []string, stdout io.Writer, deps jevDeps) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	deps = deps.withDefaults()
	if len(args) == 0 {
		fmt.Fprint(stdout, swarmWakeScheduleUsageText)
		return errors.New("dag-ctl swarm wake-schedule requires a subcommand (list|add|delete|fire)")
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	rest := args[1:]
	switch sub {
	case "-h", "--help", "help":
		fmt.Fprint(stdout, swarmWakeScheduleUsageText)
		return nil
	case "list":
		return runSwarmWakeScheduleList(rest, stdout, deps)
	case "add":
		return runSwarmWakeScheduleAdd(rest, stdout, deps)
	case "delete", "rm":
		return runSwarmWakeScheduleDelete(rest, stdout, deps)
	case "fire":
		return runSwarmWakeScheduleFire(rest, stdout, deps)
	default:
		fmt.Fprint(stdout, swarmWakeScheduleUsageText)
		return fmt.Errorf("unknown wake-schedule subcommand %q", sub)
	}
}

func splitLeadingPositionals(args []string, maxPos int) ([]string, []string) {
	var pos []string
	i := 0
	for i < len(args) && len(pos) < maxPos && !strings.HasPrefix(args[i], "-") {
		pos = append(pos, strings.TrimSpace(args[i]))
		i++
	}
	return pos, args[i:]
}

func formatWakeNs(ns int64) string {
	if ns <= 0 {
		return "-"
	}
	return time.Unix(0, ns).UTC().Format(time.RFC3339)
}

func printScheduledWakeLine(w io.Writer, s scheduledWakeDTO) {
	state := "disabled"
	if s.Enabled {
		state = "enabled"
	}
	triggerDetail := s.TriggerKind
	if s.TriggerKind == "on_quota_reset" {
		triggerDetail += "(" + s.BucketID + ")"
	} else if s.TriggerExpr != "" {
		triggerDetail += "(" + s.TriggerExpr + ")"
	}
	fmt.Fprintf(w, "  %-20s [%-8s] trigger=%-28s action=%-26s member=@%-12s fires=%d next=%s",
		s.ScheduleID, state, triggerDetail, s.ActionKind, s.MemberName, s.FireCount, formatWakeNs(s.NextFireAtNs))
	if s.LastStatus != "" {
		fmt.Fprintf(w, " status=%q", s.LastStatus)
	}
	fmt.Fprintln(w)
}

func runSwarmWakeScheduleList(args []string, stdout io.Writer, deps jevDeps) error {
	pos, flagArgs := splitLeadingPositionals(args, 1)
	fs := newExpFlagSet("swarm wake-schedule list", "Usage: dag-ctl swarm wake-schedule list <swarm_id> [--all] [--json]", stdout)
	showAll := fs.Bool("all", false, "include disabled scheduled wakes")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	for _, a := range fs.Args() {
		pos = append(pos, strings.TrimSpace(a))
	}
	if len(pos) != 1 || pos[0] == "" {
		return errors.New("usage: dag-ctl swarm wake-schedule list <swarm_id> [--all] [--json]")
	}
	swarmID := pos[0]
	apiPath := "/api/swarms/" + url.PathEscape(swarmID) + "/schedules"
	if *showAll {
		apiPath += "?all=true"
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
		Schedules []scheduledWakeDTO `json:"schedules"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode schedules response: %w", err)
	}
	fmt.Fprintf(stdout, "Scheduled Wakes for %s (%d)\n", swarmID, len(resp.Schedules))
	if len(resp.Schedules) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, s := range resp.Schedules {
		printScheduledWakeLine(stdout, s)
	}
	return nil
}

func runSwarmWakeScheduleAdd(args []string, stdout io.Writer, deps jevDeps) error {
	pos, flagArgs := splitLeadingPositionals(args, 1)
	fs := newExpFlagSet("swarm wake-schedule add",
		"Usage: dag-ctl swarm wake-schedule add <swarm_id> --trigger once_at|cron|on_quota_reset [--at RFC3339] [--cron EXPR] [--bucket \"*\"] [--action wake_member|evaluate_and_retrain|evaluate_retrain_and_wake] [--member coordinator] [--always-wake] [--apply-eval] [--min-fari-candidates 3] [--prompt \"...\"] [--json]",
		stdout)
	trigger := fs.String("trigger", "", "trigger kind: once_at | cron | on_quota_reset")
	atExpr := fs.String("at", "", "RFC3339 timestamp for once_at")
	cronExpr := fs.String("cron", "", "5-field UTC cron expression for cron")
	bucket := fs.String("bucket", "*", "quota bucket ID or '*' wildcard for on_quota_reset")
	action := fs.String("action", "wake_member", "action kind: wake_member | evaluate_and_retrain | evaluate_retrain_and_wake")
	member := fs.String("member", "coordinator", "target member name to wake")
	alwaysWake := fs.Bool("always-wake", false, "always wake member on evaluate_retrain_and_wake")
	applyEval := fs.Bool("apply-eval", false, "apply non-hold evaluation transitions during evaluate_and_retrain")
	minFari := fs.Int("min-fari-candidates", 3, "minimum Fari candidates (score >= 60) to trigger conditional wake")
	prompt := fs.String("prompt", "", "optional prompt included in wake notification")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	for _, a := range fs.Args() {
		pos = append(pos, strings.TrimSpace(a))
	}
	if len(pos) != 1 || pos[0] == "" {
		return errors.New("usage: dag-ctl swarm wake-schedule add <swarm_id> --trigger once_at|cron|on_quota_reset [flags]")
	}
	swarmID := pos[0]
	trigKind := strings.ToLower(strings.TrimSpace(*trigger))
	var triggerExpr string
	switch trigKind {
	case "once_at":
		if strings.TrimSpace(*cronExpr) != "" {
			return errors.New("--cron cannot be used with --trigger=once_at")
		}
		triggerExpr = strings.TrimSpace(*atExpr)
		if triggerExpr == "" {
			return errors.New("--at RFC3339 is required when --trigger=once_at")
		}
	case "cron":
		if strings.TrimSpace(*atExpr) != "" {
			return errors.New("--at cannot be used with --trigger=cron")
		}
		triggerExpr = strings.TrimSpace(*cronExpr)
		if triggerExpr == "" {
			return errors.New("--cron EXPR is required when --trigger=cron")
		}
	case "on_quota_reset":
		if strings.TrimSpace(*atExpr) != "" || strings.TrimSpace(*cronExpr) != "" {
			return errors.New("--at and --cron cannot be used with --trigger=on_quota_reset")
		}
	default:
		return fmt.Errorf("--trigger must be once_at, cron, or on_quota_reset (got %q)", *trigger)
	}

	actKind := strings.ToLower(strings.TrimSpace(*action))
	switch actKind {
	case "wake_member", "evaluate_and_retrain", "evaluate_retrain_and_wake":
	default:
		return fmt.Errorf("--action must be wake_member, evaluate_and_retrain, or evaluate_retrain_and_wake (got %q)", *action)
	}
	if *minFari < 1 {
		return errors.New("--min-fari-candidates must be >= 1")
	}

	payload := map[string]any{
		"trigger_kind":        trigKind,
		"trigger_expr":        triggerExpr,
		"bucket_id":           strings.TrimSpace(*bucket),
		"action_kind":         actKind,
		"member_name":         strings.TrimSpace(*member),
		"always_wake":         *alwaysWake,
		"apply_eval":          *applyEval,
		"min_fari_candidates": *minFari,
		"prompt":              strings.TrimSpace(*prompt),
	}
	apiPath := "/api/swarms/" + url.PathEscape(swarmID) + "/schedules"
	raw, err := callExpHTTP(deps, http.MethodPost, apiPath, payload)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Schedule scheduledWakeDTO `json:"schedule"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode create schedule response: %w", err)
	}
	fmt.Fprintf(stdout, "Created scheduled wake for %s:\n", swarmID)
	printScheduledWakeLine(stdout, resp.Schedule)
	return nil
}

func runSwarmWakeScheduleDelete(args []string, stdout io.Writer, deps jevDeps) error {
	pos, flagArgs := splitLeadingPositionals(args, 2)
	fs := newExpFlagSet("swarm wake-schedule delete", "Usage: dag-ctl swarm wake-schedule delete <swarm_id> <schedule_id> [--json]", stdout)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	for _, a := range fs.Args() {
		pos = append(pos, strings.TrimSpace(a))
	}
	if len(pos) != 2 || pos[0] == "" || pos[1] == "" {
		return errors.New("usage: dag-ctl swarm wake-schedule delete <swarm_id> <schedule_id> [--json]")
	}
	swarmID, schedID := pos[0], pos[1]
	apiPath := "/api/swarms/" + url.PathEscape(swarmID) + "/schedules/" + url.PathEscape(schedID)
	raw, err := callExpHTTP(deps, http.MethodDelete, apiPath, nil)
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	fmt.Fprintf(stdout, "Deleted scheduled wake %s (swarm=%s)\n", schedID, swarmID)
	return nil
}

func runSwarmWakeScheduleFire(args []string, stdout io.Writer, deps jevDeps) error {
	pos, flagArgs := splitLeadingPositionals(args, 2)
	fs := newExpFlagSet("swarm wake-schedule fire", "Usage: dag-ctl swarm wake-schedule fire <swarm_id> <schedule_id> [--json]", stdout)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	for _, a := range fs.Args() {
		pos = append(pos, strings.TrimSpace(a))
	}
	if len(pos) != 2 || pos[0] == "" || pos[1] == "" {
		return errors.New("usage: dag-ctl swarm wake-schedule fire <swarm_id> <schedule_id> [--json]")
	}
	swarmID, schedID := pos[0], pos[1]
	apiPath := "/api/swarms/" + url.PathEscape(swarmID) + "/schedules/" + url.PathEscape(schedID) + "/fire"
	raw, err := callExpHTTP(deps, http.MethodPost, apiPath, map[string]any{})
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode fire schedule response: %w", err)
	}
	fmt.Fprintf(stdout, "Fired scheduled wake %s (swarm=%s): %s\n", schedID, swarmID, resp.Status)
	return nil
}

func runExpBandit(args []string, stdout io.Writer, deps jevDeps) error {
	if len(args) == 0 {
		return runExpBanditStatus(nil, stdout, deps)
	}
	first := strings.ToLower(strings.TrimSpace(args[0]))
	switch first {
	case "-h", "--help", "help":
		fmt.Fprint(stdout, expBanditUsageText)
		return nil
	case "status":
		return runExpBanditStatus(args[1:], stdout, deps)
	case "retrain":
		return runExpBanditRetrain(args[1:], stdout, deps)
	default:
		if strings.HasPrefix(first, "-") {
			return runExpBanditStatus(args, stdout, deps)
		}
		fmt.Fprint(stdout, expBanditUsageText)
		return fmt.Errorf("unknown exp bandit subcommand %q (want status or retrain)", first)
	}
}

func printBanditModelSummary(w io.Writer, m *banditModelDTO) {
	if m == nil {
		fmt.Fprintln(w, "Contextual Bandit: not loaded (no snapshots yet)")
		return
	}
	fmt.Fprintf(w, "Contextual Bandit (algo=%s snapshot=#%d epoch=%d trials=%d sha=%s trained=%s)\n",
		m.Algorithm, m.SnapshotID, m.RuntimeEpoch, m.TotalTrials, shortStr(m.WeightsSHA256, 12), formatWakeNs(m.TrainedAtNs))
	if len(m.Experiments) == 0 {
		fmt.Fprintln(w, "  Experiments: (none)")
		return
	}
	ids := make([]string, 0, len(m.Experiments))
	for id := range m.Experiments {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		st := m.Experiments[id]
		if st == nil {
			continue
		}
		var cn, tn int
		var cm, tm float64
		if st.Control != nil {
			cn, cm = st.Control.Count, st.Control.MeanReward
		}
		if st.Treatment != nil {
			tn, tm = st.Treatment.Count, st.Treatment.MeanReward
		}
		fmt.Fprintf(w, "  - %-28s control(n=%d mean=%.3f) treatment(n=%d mean=%.3f)\n", id, cn, cm, tn, tm)
	}
}

func runExpBanditStatus(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp bandit status", "Usage: dag-ctl exp bandit [status] [--limit N] [--json]", stdout)
	limit := fs.Int("limit", 20, "maximum snapshots to list")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp bandit status: %s", strings.Join(fs.Args(), " "))
	}
	if *limit < 0 {
		return errors.New("--limit must be non-negative")
	}
	apiPath := "/api/telemetry/experiments/bandit"
	if *limit > 0 {
		apiPath = fmt.Sprintf("%s?limit=%d", apiPath, *limit)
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
		Model     *banditModelDTO         `json:"model"`
		Snapshots []banditSnapshotMetaDTO `json:"snapshots"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode bandit status response: %w", err)
	}
	printBanditModelSummary(stdout, resp.Model)
	fmt.Fprintf(stdout, "Snapshots (%d)\n", len(resp.Snapshots))
	if len(resp.Snapshots) == 0 {
		fmt.Fprintln(stdout, "  (none)")
		return nil
	}
	for _, snap := range resp.Snapshots {
		fmt.Fprintf(stdout, "  #%d algo=%s epoch=%d trials=%d exps=%d sha=%s reason=%q at=%s\n",
			snap.SnapshotID, snap.Algorithm, snap.RuntimeEpoch, snap.TotalTrials, snap.ExperimentCount,
			shortStr(snap.WeightsSHA256, 12), snap.Reason, formatWakeNs(snap.TrainedAtNs))
	}
	return nil
}

func runExpBanditRetrain(args []string, stdout io.Writer, deps jevDeps) error {
	fs := newExpFlagSet("exp bandit retrain", "Usage: dag-ctl exp bandit retrain [--reason R] [--json]", stdout)
	reason := fs.String("reason", "cli_retrain", "audit reason recorded on the bandit snapshot")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for exp bandit retrain: %s", strings.Join(fs.Args(), " "))
	}
	raw, err := callExpHTTP(deps, http.MethodPost, "/api/telemetry/experiments/bandit/retrain", map[string]any{
		"reason": strings.TrimSpace(*reason),
	})
	if err != nil {
		return err
	}
	if *asJSON {
		writePrettyJSON(stdout, raw)
		return nil
	}
	var resp struct {
		Model    *banditModelDTO        `json:"model"`
		Snapshot *banditSnapshotMetaDTO `json:"snapshot"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode bandit retrain response: %w", err)
	}
	printBanditModelSummary(stdout, resp.Model)
	if resp.Snapshot != nil {
		fmt.Fprintf(stdout, "Persisted snapshot #%d sha=%s reason=%q\n",
			resp.Snapshot.SnapshotID, shortStr(resp.Snapshot.WeightsSHA256, 12), resp.Snapshot.Reason)
	}
	return nil
}
