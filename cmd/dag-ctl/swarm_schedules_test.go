package main

import (
	"bytes"
	"encoding/json"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func TestSwarmSchedulesCLI_DecoupledNoDecisionsOrSQLiteImports(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "swarm_schedules.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse swarm_schedules.go: %v", err)
	}
	for _, imp := range file.Imports {
		p := strings.ToLower(strings.Trim(imp.Path.Value, `"`))
		if strings.Contains(p, "internal/decisions") || strings.Contains(p, "internal/swarm") || strings.Contains(p, "sqlite") {
			t.Fatalf("swarm_schedules.go must stay decoupled from SQLite/decisions/swarm, found import %q", p)
		}
	}
}

func TestSwarmWakeScheduleAndExpBanditCLI(t *testing.T) {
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
		case r.Method == http.MethodGet && r.URL.Path == "/api/swarms/swm-1/schedules":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"schedules": []map[string]any{{
					"schedule_id":  "swk-1",
					"swarm_id":     "swm-1",
					"member_name":  "coordinator",
					"trigger_kind": "on_quota_reset",
					"bucket_id":    "*",
					"action_kind":  "evaluate_retrain_and_wake",
					"enabled":      true,
					"fire_count":   2,
					"last_status":  "eval=1 non_hold=0",
				}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/swarms/swm-1/schedules":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"schedule": map[string]any{
					"schedule_id":         "swk-new",
					"swarm_id":            "swm-1",
					"member_name":         decoded["member_name"],
					"trigger_kind":        decoded["trigger_kind"],
					"trigger_expr":        decoded["trigger_expr"],
					"bucket_id":           decoded["bucket_id"],
					"action_kind":         decoded["action_kind"],
					"always_wake":         decoded["always_wake"],
					"apply_eval":          decoded["apply_eval"],
					"min_fari_candidates": decoded["min_fari_candidates"],
					"enabled":             true,
				},
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/swarms/swm-1/schedules/swk-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
		case r.Method == http.MethodPost && r.URL.Path == "/api/swarms/swm-1/schedules/swk-1/fire":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "woke:@coordinator"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments/bandit":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"loaded": true,
				"model": map[string]any{
					"algorithm":      "linucb",
					"snapshot_id":    3,
					"runtime_epoch":  2,
					"total_trials":   40,
					"weights_sha256": strings.Repeat("a", 64),
					"experiments": map[string]any{
						"exp-1": map[string]any{
							"experiment_id": "exp-1",
							"control":       map[string]any{"count": 20, "mean_reward": 0.45},
							"treatment":     map[string]any{"count": 20, "mean_reward": 0.82},
						},
					},
				},
				"snapshots": []map[string]any{{
					"snapshot_id":      3,
					"algorithm":        "linucb",
					"runtime_epoch":    2,
					"total_trials":     40,
					"experiment_count": 1,
					"weights_sha256":   strings.Repeat("a", 64),
					"reason":           "scheduled_wake:swk-1",
				}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments/bandit/retrain":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"loaded": true,
				"model": map[string]any{
					"algorithm":      "linucb",
					"snapshot_id":    4,
					"runtime_epoch":  2,
					"total_trials":   42,
					"weights_sha256": strings.Repeat("b", 64),
				},
				"snapshot": map[string]any{
					"snapshot_id":      4,
					"algorithm":        "linucb",
					"runtime_epoch":    2,
					"total_trials":     42,
					"experiment_count": 1,
					"weights_sha256":   strings.Repeat("b", 64),
					"reason":           decoded["reason"],
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse test server url: %v", err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("parse test server port: %v", err)
	}
	deps := jevDeps{
		httpClient: srv.Client(),
		loadRuntime: func() (*mcp.RuntimeInfo, error) {
			return &mcp.RuntimeInfo{Port: port, Token: "tok"}, nil
		},
	}

	// 1. Help & validation errors.
	var buf bytes.Buffer
	if err := runSwarmWakeSchedule([]string{"--help"}, &buf, deps); err != nil || !strings.Contains(buf.String(), "wake-schedule") {
		t.Fatalf("wake-schedule --help err=%v out=%q", err, buf.String())
	}
	if err := runSwarmWakeSchedule(nil, &buf, deps); err == nil {
		t.Fatal("expected error when wake-schedule has no subcommand")
	}
	for _, bad := range [][]string{
		{"list"},
		{"add", "swm-1"},
		{"add", "swm-1", "--trigger", "once_at"},
		{"add", "swm-1", "--trigger", "once_at", "--at", "2026-12-20T12:00:00Z", "--cron", "*/5 * * * *"},
		{"add", "swm-1", "--trigger", "cron"},
		{"add", "swm-1", "--trigger", "cron", "--cron", "*/5 * * * *", "--at", "2026-12-20T12:00:00Z"},
		{"add", "swm-1", "--trigger", "on_quota_reset", "--cron", "*/5 * * * *"},
		{"add", "swm-1", "--trigger", "on_quota_reset", "--action", "bogus"},
		{"add", "swm-1", "--trigger", "on_quota_reset", "--min-fari-candidates", "0"},
		{"delete", "swm-1"},
		{"fire", "swm-1"},
	} {
		buf.Reset()
		if err := runSwarmWakeSchedule(bad, &buf, deps); err == nil {
			t.Fatalf("expected validation error for %v", bad)
		}
	}

	// 2. list (default & --all & --json).
	buf.Reset()
	if err := runSwarmWakeSchedule([]string{"list", "swm-1", "--all"}, &buf, deps); err != nil {
		t.Fatalf("wake-schedule list: %v", err)
	}
	if !strings.Contains(buf.String(), "swk-1") || !strings.Contains(buf.String(), "on_quota_reset(*)") {
		t.Fatalf("unexpected list output: %q", buf.String())
	}
	last := got[len(got)-1]
	if last.method != http.MethodGet || last.path != "/api/swarms/swm-1/schedules" || last.query != "all=true" {
		t.Fatalf("unexpected list req: %+v", last)
	}

	// 3. add on_quota_reset with all flags + --json.
	buf.Reset()
	if err := runSwarmWakeSchedule([]string{
		"add", "swm-1",
		"--trigger", "on_quota_reset",
		"--bucket", "*",
		"--action", "evaluate_retrain_and_wake",
		"--member", "coordinator",
		"--always-wake",
		"--apply-eval",
		"--min-fari-candidates", "4",
		"--prompt", "check experiments",
		"--json",
	}, &buf, deps); err != nil {
		t.Fatalf("wake-schedule add: %v", err)
	}
	last = got[len(got)-1]
	if last.method != http.MethodPost || last.path != "/api/swarms/swm-1/schedules" ||
		last.body["trigger_kind"] != "on_quota_reset" || last.body["action_kind"] != "evaluate_retrain_and_wake" ||
		last.body["always_wake"] != true || last.body["apply_eval"] != true ||
		last.body["min_fari_candidates"] != float64(4) || last.body["prompt"] != "check experiments" {
		t.Fatalf("unexpected add req: %+v", last)
	}
	if !strings.Contains(buf.String(), `"schedule_id": "swk-new"`) {
		t.Fatalf("unexpected add JSON output: %q", buf.String())
	}

	// 4. add cron & once_at.
	buf.Reset()
	if err := runSwarmWakeSchedule([]string{"add", "swm-1", "--trigger", "cron", "--cron", "*/15 * * * *"}, &buf, deps); err != nil {
		t.Fatalf("wake-schedule add cron: %v", err)
	}
	if got[len(got)-1].body["trigger_expr"] != "*/15 * * * *" {
		t.Fatalf("cron trigger_expr = %v", got[len(got)-1].body["trigger_expr"])
	}

	buf.Reset()
	if err := runSwarmWakeSchedule([]string{"add", "swm-1", "--trigger", "once_at", "--at", "2026-12-20T12:00:00Z"}, &buf, deps); err != nil {
		t.Fatalf("wake-schedule add once_at: %v", err)
	}
	if got[len(got)-1].body["trigger_expr"] != "2026-12-20T12:00:00Z" {
		t.Fatalf("once_at trigger_expr = %v", got[len(got)-1].body["trigger_expr"])
	}

	// 5. fire & delete.
	buf.Reset()
	if err := runSwarmWakeSchedule([]string{"fire", "swm-1", "swk-1"}, &buf, deps); err != nil {
		t.Fatalf("wake-schedule fire: %v", err)
	}
	if !strings.Contains(buf.String(), "woke:@coordinator") || got[len(got)-1].method != http.MethodPost {
		t.Fatalf("unexpected fire out=%q req=%+v", buf.String(), got[len(got)-1])
	}

	buf.Reset()
	if err := runSwarmWakeSchedule([]string{"delete", "swm-1", "swk-1"}, &buf, deps); err != nil {
		t.Fatalf("wake-schedule delete: %v", err)
	}
	if !strings.Contains(buf.String(), "Deleted scheduled wake swk-1") || got[len(got)-1].method != http.MethodDelete {
		t.Fatalf("unexpected delete out=%q req=%+v", buf.String(), got[len(got)-1])
	}

	// 6. dag-ctl exp bandit [status|retrain] via runExp.
	buf.Reset()
	if err := runExp([]string{"bandit"}, &buf, deps); err != nil {
		t.Fatalf("exp bandit default status: %v", err)
	}
	if !strings.Contains(buf.String(), "algo=linucb snapshot=#3") || !strings.Contains(buf.String(), "exp-1") {
		t.Fatalf("unexpected exp bandit output: %q", buf.String())
	}

	buf.Reset()
	if err := runExp([]string{"bandit", "status", "--limit", "5", "--json"}, &buf, deps); err != nil {
		t.Fatalf("exp bandit status --json: %v", err)
	}
	last = got[len(got)-1]
	if last.method != http.MethodGet || last.path != "/api/telemetry/experiments/bandit" || last.query != "limit=5" {
		t.Fatalf("unexpected bandit status req: %+v", last)
	}

	buf.Reset()
	if err := runExp([]string{"bandit", "retrain", "--reason", "manual_ops"}, &buf, deps); err != nil {
		t.Fatalf("exp bandit retrain: %v", err)
	}
	last = got[len(got)-1]
	if last.method != http.MethodPost || last.path != "/api/telemetry/experiments/bandit/retrain" || last.body["reason"] != "manual_ops" {
		t.Fatalf("unexpected bandit retrain req: %+v", last)
	}
	if !strings.Contains(buf.String(), "Persisted snapshot #4") {
		t.Fatalf("unexpected bandit retrain output: %q", buf.String())
	}

	buf.Reset()
	if err := runExp([]string{"bandit", "bogus"}, &buf, deps); err == nil {
		t.Fatal("expected error for unknown exp bandit subcommand")
	}
}
