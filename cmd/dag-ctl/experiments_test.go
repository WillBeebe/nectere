package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func TestExpCLI_SubcommandsHelpValidationAndRendering(t *testing.T) {
	type capturedReq struct {
		method string
		path   string
		query  string
		body   map[string]any
	}
	var got []capturedReq

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		if len(bytes.TrimSpace(raw)) > 0 {
			_ = json.Unmarshal(raw, &decoded)
		}
		got = append(got, capturedReq{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			body:   decoded,
		})
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"current_epoch": map[string]any{"epoch": 2, "reason": "release"},
				"experiments": []map[string]any{{
					"experiment_id": "exp-1", "flag_key": "f-1", "layer": "routing",
					"layer_mode": "exclusive", "bucket_start": 0, "bucket_end": 50,
					"treatment_pct": 25, "state": "running", "runtime_epoch": 1,
				}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"experiment": map[string]any{
					"experiment_id": decoded["experiment_id"], "flag_key": decoded["flag_key"],
					"layer": decoded["layer"], "layer_mode": decoded["layer_mode"],
					"bucket_start": decoded["bucket_start"], "bucket_end": decoded["bucket_end"],
					"treatment_pct": decoded["treatment_pct"], "state": decoded["state"], "runtime_epoch": 2,
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments/exp-1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"experiment": map[string]any{
					"experiment_id": "exp-1", "flag_key": "f-1", "layer": "default", "layer_mode": "orthogonal",
					"bucket_start": 0, "bucket_end": 100, "treatment_pct": 50, "state": "running",
					"primary_metric": "trimmed_mean_cost_usd", "runtime_epoch": 1, "description": "test",
				},
				"stats": map[string]any{
					"control":   map[string]any{"n": 40, "accept_rate": 0.95, "gen1_accept_rate": 0.90, "error_rate": 0.0, "trimmed_mean_cost_usd": 0.10, "cost_valid_n": 40, "p95_duration_ms": 1200, "wtu_valid_n": 40, "mean_wtu_consumed": 1.0, "total_wtu_consumed": 40.0, "total_bucket_429s": 2},
					"treatment": map[string]any{"n": 40, "accept_rate": 0.975, "gen1_accept_rate": 0.925, "error_rate": 0.0, "trimmed_mean_cost_usd": 0.07, "cost_valid_n": 40, "p95_duration_ms": 1100, "wtu_valid_n": 40, "mean_wtu_consumed": 0.5, "total_wtu_consumed": 20.0, "flash_precheck_caught": 5, "total_wtu_avoided_est": 5.0},
				},
				"evaluation": map[string]any{
					"experiment_id": "exp-1", "action": "ramp_up", "from_state": "running", "to_state": "running",
					"from_pct": 50, "to_pct": 75, "reason": "primary_win", "srm": map[string]any{"detected": false},
					"p_values":            map[string]any{"accept_rate": 0.5, "gen1_accept_rate": 0.6, "cost_usd": 0.001, "duration_ms": 0.4, "wtu_consumed_est": 0.002},
					"epoch_drift_warning": true,
				},
				"transitions":   []map[string]any{{"id": 1, "action": "manual_set_pct", "from_state": "running", "to_state": "running", "from_pct": 10, "to_pct": 50, "actor": "dag-ctl", "runtime_epoch": 1, "reason": "ramp"}},
				"current_epoch": map[string]any{"epoch": 2},
			})
		case r.Method == http.MethodPost && (strings.HasSuffix(r.URL.Path, "/pct") || strings.HasSuffix(r.URL.Path, "/state")):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"experiment": map[string]any{"experiment_id": "exp-1", "state": "paused", "treatment_pct": 50, "bucket_start": 0, "bucket_end": 50},
				"transition": map[string]any{"id": 2, "action": "manual_update", "from_state": "running", "to_state": "paused", "from_pct": 25, "to_pct": 50},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments/evaluate":
			apply, _ := decoded["apply"].(bool)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"dry_run":       !apply,
				"current_epoch": map[string]any{"epoch": 2},
				"results": []map[string]any{{
					"applied":    apply,
					"transition": map[string]any{"id": 3},
					"evaluation": map[string]any{
						"experiment_id": "exp-1", "action": "ramp_up", "from_state": "running", "to_state": "running",
						"from_pct": 50, "to_pct": 75, "reason": "primary_win", "srm": map[string]any{"detected": false}, "epoch_drift_warning": true,
					},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments/epochs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"current_epoch": map[string]any{"epoch": 2, "reason": "release", "runtime_version": "v1.14.0", "git_sha": "abc123"},
				"epochs":        []map[string]any{{"epoch": 2, "reason": "release", "runtime_version": "v1.14.0", "git_sha": "abc123", "actor": "ops"}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments/epochs/bump":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"epoch": map[string]any{"epoch": 3, "reason": decoded["reason"], "runtime_version": decoded["runtime_version"], "git_sha": decoded["git_sha"], "graduated_experiment_id": decoded["graduated_experiment_id"]},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments/schedule":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"schedule_sha256": "abc123def4567890",
				"now_utc":         "2026-12-18T03:00:00Z",
				"experiments": []map[string]any{
					{"experiment_id": "exp-3p-verifier-tiering", "flag_key": "3p_verifier_tiering", "layer": "verification", "layer_mode": "exclusive", "bucket_start": 0, "bucket_end": 100, "treatment_pct": 50, "state": "running", "primary_metric": "wtu_consumed_est"},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments/schedule/sync":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"schedule_sha256": "abc123def4567890", "applied": []string{"exp-3p-verifier-tiering"}, "skipped": []string{},
				"applied_count": 1, "skipped_count": 0, "history_appended": true, "history_seq": 1, "runtime_epoch": 2,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments/schedule/history":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"verified": true, "count": 1, "error": "",
				"history": []map[string]any{{"seq": 1, "schedule_sha256": "abc123def4567890", "prev_entry_sha256": "genesis", "entry_sha256": "fedcba987654", "applied_count": 1, "runtime_epoch": 2, "actor": "fari-schedule"}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments/schedule/replay":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "match", "current_schedule_sha256": "abc123def4567890",
				"entry": map[string]any{"experiment_id": decoded["experiment_id"], "state": "running", "treatment_pct": 50, "primary_metric": "wtu_consumed_est"},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/quota/routing":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"summary": map[string]any{"total": 1, "flash_precheck_caught": 1, "total_wtu_avoided_est": 0.6},
				"events":  []map[string]any{{"id": 1, "reason": "verifier_tiering", "bucket_id": "anthropic_opus", "bucket_pct": 70.0, "requested_model": "opus-high", "chosen_model": "opus-low", "swarm_id": "s1", "task_name": "t1", "wtu_avoided_est": 0.6, "experiment_id": "exp-3p-verifier-tiering", "arm": "treatment"}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/quota/overshoots":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"summary":    map[string]any{"total": 1, "total_wtu_est": 0.4},
				"overshoots": []map[string]any{{"id": 1, "bucket_id": "anthropic_opus", "bucket_pct": 8.0, "freeze_floor_pct": 10.0, "origin": "stale_quota_poll", "stale_poll_age_sec": 700, "model_id": "opus-low", "wtu_est": 0.4, "swarm_id": "s1", "task_name": "t1"}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/quota/cycles":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cycles": []map[string]any{{"id": 1, "bucket_id": "anthropic_opus", "expired_unused_pct": 12.0, "reset_to_pct": 100.0, "sample_count": 30}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/quota/burn":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ticks": []map[string]any{{"id": 1, "bucket_id": "anthropic_opus", "remaining_pct": 65.0, "total_delta_pct": -2.0, "total_delta_wtu_est": 1.5, "nectere_worker_wtu_delta": 1.0, "nectere_verifier_wtu_delta": 0.5, "active_workers": 2, "active_verifiers": 1}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/fari/candidates":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{"id": 1, "score": 88, "file_path": "internal/swarm/policy.go", "line": 22, "func_name": "pickTier", "branch_count": 6, "param_count": 2, "reasons": []string{"pure_no_io_or_concurrency"}}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	rt := runtimeForTestServer(t, srv, "tok-exp-cli")
	deps := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt, nil },
		httpClient:  srv.Client(),
	}

	// 1. Readable --help output (never discarded) on root and subcommands.
	for _, helpArgs := range [][]string{
		{"--help"}, {"-h"}, {"help"}, {"list", "--help"}, {"create", "--help"},
		{"status", "--help"}, {"set", "--help"}, {"pause", "--help"}, {"evaluate", "--help"},
		{"epoch", "--help"}, {"epoch", "bump", "--help"},
		{"schedule", "--help"}, {"schedule", "show", "--help"}, {"schedule", "sync", "--help"},
		{"schedule", "history", "--help"}, {"schedule", "verify", "--help"}, {"schedule", "replay", "--help"},
		{"telemetry", "--help"}, {"telemetry", "routing", "--help"}, {"telemetry", "overshoots", "--help"},
		{"telemetry", "cycles", "--help"}, {"telemetry", "burn", "--help"}, {"telemetry", "fari-candidates", "--help"},
	} {
		var out bytes.Buffer
		if err := runExp(helpArgs, &out, deps); err != nil {
			t.Fatalf("runExp(%v) unexpected err: %v", helpArgs, err)
		}
		if !strings.Contains(out.String(), "Usage:") {
			t.Fatalf("runExp(%v) missing Usage text, got:\n%s", helpArgs, out.String())
		}
	}
	var unkOut bytes.Buffer
	if err := runExp([]string{"bogus"}, &unkOut, deps); err == nil || !strings.Contains(unkOut.String(), "Usage:") {
		t.Fatalf("unknown subcommand should print usage and fail: err=%v out=%q", err, unkOut.String())
	}

	// 2. list with filters + text rendering.
	var out bytes.Buffer
	if err := runExp([]string{"list", "--state", "running", "--layer", "routing"}, &out, deps); err != nil {
		t.Fatalf("exp list: %v", err)
	}
	if !strings.Contains(out.String(), "exp-1") || !strings.Contains(out.String(), "current_epoch=2") {
		t.Fatalf("unexpected list output:\n%s", out.String())
	}
	if got[len(got)-1].query != "layer=routing&state=running" {
		t.Fatalf("unexpected list query: %s", got[len(got)-1].query)
	}

	// 3. create parses ramp-steps and config flags (including --require-approval=false).
	out.Reset()
	if err := runExp([]string{
		"create", "--id", "exp-new", "--flag", "f-new", "--layer", "routing", "--layer-mode", "exclusive",
		"--bucket-start", "0", "--bucket-end", "50", "--pct", "10", "--state", "running",
		"--ramp-steps", "10,50,100", "--cooldown-sec", "900", "--bake-hours", "4",
		"--bake-min-trials", "15", "--min-trials", "25", "--primary-metric", "duration_ms",
		"--require-approval=false", "--json",
	}, &out, deps); err != nil {
		t.Fatalf("exp create: %v", err)
	}
	cfg := got[len(got)-1].body["config"].(map[string]any)
	if cfg["require_approval_for_graduate"] != false || cfg["cooldown_sec"] != float64(900) || cfg["min_trials_per_arm"] != float64(25) {
		t.Fatalf("unexpected create config: %+v", cfg)
	}
	if steps := cfg["ramp_steps"].([]any); len(steps) != 3 || steps[0] != float64(10) || steps[2] != float64(100) {
		t.Fatalf("unexpected ramp_steps: %+v", steps)
	}

	// 4. status <id> renders stats, evaluation, and transitions.
	out.Reset()
	if err := runExp([]string{"status", "exp-1"}, &out, deps); err != nil {
		t.Fatalf("exp status: %v", err)
	}
	if !strings.Contains(out.String(), "action=ramp_up") || !strings.Contains(out.String(), "manual_set_pct") ||
		!strings.Contains(out.String(), "flash_caught=5") || !strings.Contains(out.String(), "wtu=") {
		t.Fatalf("unexpected status output:\n%s", out.String())
	}

	// 5. set <id> --pct N (positional id BEFORE flags) omits unset bucket flags and sends set ones.
	out.Reset()
	if err := runExp([]string{"set", "exp-1", "--pct", "0", "--reason", "drain"}, &out, deps); err != nil {
		t.Fatalf("exp set pct=0: %v", err)
	}
	setBody := got[len(got)-1].body
	if setBody["treatment_pct"] != float64(0) {
		t.Fatalf("expected treatment_pct=0, got %+v", setBody)
	}
	if _, has := setBody["bucket_start"]; has {
		t.Fatalf("unset bucket_start leaked: %+v", setBody)
	}

	out.Reset()
	if err := runExp([]string{"set", "exp-1", "--pct", "50", "--bucket-start", "10", "--bucket-end", "60"}, &out, deps); err != nil {
		t.Fatalf("exp set buckets: %v", err)
	}
	setBody2 := got[len(got)-1].body
	if setBody2["bucket_start"] != float64(10) || setBody2["bucket_end"] != float64(60) {
		t.Fatalf("expected bucket bounds, got %+v", setBody2)
	}

	// 6. pause, resume, kill, graduate map to exact target states.
	for _, tc := range [][2]string{{"pause", "paused"}, {"resume", "running"}, {"kill", "killed"}, {"graduate", "graduated"}} {
		out.Reset()
		if err := runExp([]string{tc[0], "exp-1", "--reason", "op"}, &out, deps); err != nil {
			t.Fatalf("exp %s: %v", tc[0], err)
		}
		last := got[len(got)-1]
		if last.path != "/api/telemetry/experiments/exp-1/state" || last.body["state"] != tc[1] {
			t.Fatalf("exp %s sent %+v, want state=%s", tc[0], last, tc[1])
		}
	}

	// 7. evaluate dry-run vs --apply.
	out.Reset()
	if err := runExp([]string{"evaluate", "--id", "exp-1"}, &out, deps); err != nil {
		t.Fatalf("exp evaluate dry-run: %v", err)
	}
	if !strings.Contains(out.String(), "dry-run") || !strings.Contains(out.String(), "[EPOCH_DRIFT]") {
		t.Fatalf("unexpected evaluate dry-run output:\n%s", out.String())
	}
	out.Reset()
	if err := runExp([]string{"evaluate", "--apply", "--json"}, &out, deps); err != nil {
		t.Fatalf("exp evaluate apply: %v", err)
	}
	if !strings.Contains(out.String(), `"dry_run": false`) {
		t.Fatalf("unexpected evaluate apply JSON:\n%s", out.String())
	}

	// 8. epoch and epoch bump.
	out.Reset()
	if err := runExp([]string{"epoch"}, &out, deps); err != nil {
		t.Fatalf("exp epoch: %v", err)
	}
	if !strings.Contains(out.String(), "Current runtime epoch: 2") {
		t.Fatalf("unexpected epoch output:\n%s", out.String())
	}
	out.Reset()
	if err := runExp([]string{"epoch", "bump", "--reason", "grad exp-1", "--runtime-version", "v1.15.0", "--git-sha", "def456", "--graduated-id", "exp-1", "--json"}, &out, deps); err != nil {
		t.Fatalf("exp epoch bump: %v", err)
	}
	bump := got[len(got)-1].body
	if bump["reason"] != "grad exp-1" || bump["runtime_version"] != "v1.15.0" || bump["git_sha"] != "def456" || bump["graduated_experiment_id"] != "exp-1" {
		t.Fatalf("unexpected bump payload: %+v", bump)
	}

	// 9. Validation errors & offline message.
	for _, bad := range [][]string{
		{},
		{"create"},
		{"create", "--id", "e1"},
		{"create", "--id", "e1", "--flag", "f1", "--layer-mode", "bad"},
		{"create", "--id", "e1", "--flag", "f1", "--state", "killed"},
		{"create", "--id", "e1", "--flag", "f1", "--ramp-steps", "10,abc"},
		{"status"},
		{"set", "exp-1"},
		{"set", "--pct", "50"},
		{"set", "exp-1", "--pct", "101"},
		{"pause"},
		{"epoch", "bump"},
	} {
		out.Reset()
		if err := runExp(bad, &out, deps); err == nil {
			t.Fatalf("expected error for runExp(%v)", bad)
		}
	}
	offline := jevDeps{loadRuntime: func() (*mcp.RuntimeInfo, error) { return nil, errors.New("offline") }}
	if err := runExp([]string{"list"}, &out, offline); err == nil || !strings.Contains(err.Error(), "dag-ctl daemon start") {
		t.Fatalf("expected offline error, got %v", err)
	}

	// 10. exp schedule [show|sync|history|verify|replay].
	out.Reset()
	if err := runExp([]string{"schedule"}, &out, deps); err != nil {
		t.Fatalf("exp schedule: %v", err)
	}
	if !strings.Contains(out.String(), "exp-3p-verifier-tiering") || !strings.Contains(out.String(), "wtu_consumed_est") {
		t.Fatalf("unexpected exp schedule output:\n%s", out.String())
	}
	out.Reset()
	if err := runExp([]string{"schedule", "sync", "--force"}, &out, deps); err != nil {
		t.Fatalf("exp schedule sync: %v", err)
	}
	if got[len(got)-1].body["force"] != true || !strings.Contains(out.String(), "Schedule sync complete") {
		t.Fatalf("unexpected exp schedule sync: body=%+v out=%s", got[len(got)-1].body, out.String())
	}
	out.Reset()
	if err := runExp([]string{"schedule", "history", "--limit", "10"}, &out, deps); err != nil {
		t.Fatalf("exp schedule history: %v", err)
	}
	if !strings.Contains(out.String(), "verified=true") || got[len(got)-1].query != "limit=10" {
		t.Fatalf("unexpected exp schedule history: query=%s out=%s", got[len(got)-1].query, out.String())
	}
	out.Reset()
	if err := runExp([]string{"schedule", "verify"}, &out, deps); err != nil {
		t.Fatalf("exp schedule verify: %v", err)
	}
	if !strings.Contains(out.String(), "verified OK") {
		t.Fatalf("unexpected exp schedule verify: %s", out.String())
	}
	out.Reset()
	if err := runExp([]string{"schedule", "replay", "--id", "exp-3p-verifier-tiering", "--at-sec", "1797552000", "--sha", "abc123def4567890"}, &out, deps); err != nil {
		t.Fatalf("exp schedule replay: %v", err)
	}
	if !strings.Contains(out.String(), "status=match") || got[len(got)-1].body["now_sec"] != float64(1797552000) {
		t.Fatalf("unexpected exp schedule replay: body=%+v out=%s", got[len(got)-1].body, out.String())
	}

	// 11. exp telemetry [routing|overshoots|cycles|burn|fari-candidates].
	out.Reset()
	if err := runExp([]string{"telemetry", "routing", "--bucket", "anthropic_opus", "--reason", "verifier_tiering", "--limit", "20"}, &out, deps); err != nil {
		t.Fatalf("exp telemetry routing: %v", err)
	}
	if !strings.Contains(out.String(), "flash_precheck_caught=1") || !strings.Contains(got[len(got)-1].query, "reason=verifier_tiering") {
		t.Fatalf("unexpected routing telemetry: query=%s out=%s", got[len(got)-1].query, out.String())
	}
	out.Reset()
	if err := runExp([]string{"telemetry", "overshoots", "--bucket", "anthropic_opus", "--origin", "stale_quota_poll"}, &out, deps); err != nil {
		t.Fatalf("exp telemetry overshoots: %v", err)
	}
	if !strings.Contains(out.String(), "origin=stale_quota_poll") {
		t.Fatalf("unexpected overshoots output: %s", out.String())
	}
	out.Reset()
	if err := runExp([]string{"telemetry", "cycles", "--bucket", "anthropic_opus"}, &out, deps); err != nil {
		t.Fatalf("exp telemetry cycles: %v", err)
	}
	if !strings.Contains(out.String(), "expired_unused=12.0%") {
		t.Fatalf("unexpected cycles output: %s", out.String())
	}
	out.Reset()
	if err := runExp([]string{"telemetry", "burn", "--bucket", "anthropic_opus"}, &out, deps); err != nil {
		t.Fatalf("exp telemetry burn: %v", err)
	}
	if !strings.Contains(out.String(), "total_wtu=1.500") {
		t.Fatalf("unexpected burn output: %s", out.String())
	}
	out.Reset()
	if err := runExp([]string{"telemetry", "fari-candidates", "--min-score", "80", "--limit", "10"}, &out, deps); err != nil {
		t.Fatalf("exp telemetry fari-candidates: %v", err)
	}
	if !strings.Contains(out.String(), "pickTier") || got[len(got)-1].query != "min_score=80&limit=10" {
		t.Fatalf("unexpected fari-candidates output: query=%s out=%s", got[len(got)-1].query, out.String())
	}

	// Additional error validation on new subcommands.
	for _, bad := range [][]string{
		{"schedule", "bogus"},
		{"schedule", "replay"},
		{"telemetry"},
		{"telemetry", "bogus"},
		{"telemetry", "fari-candidates", "--min-score", "101"},
	} {
		out.Reset()
		if err := runExp(bad, &out, deps); err == nil {
			t.Fatalf("expected error for runExp(%v)", bad)
		}
	}
}
