package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func TestDagCtlHasZeroModerncSQLiteImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, "modernc.org/sqlite") || p == "database/sql" {
				t.Fatalf("cmd/dag-ctl/%s MUST NOT import %q", name, p)
			}
			if (name == "jev_cmd.go" || name == "jev_policy.go" || name == "jev_cmd_test.go" || name == "jev_policy_test.go") &&
				strings.Contains(p, "internal/swarm") {
				t.Fatalf("cmd/dag-ctl/%s MUST NOT import %q", name, p)
			}
		}
	}

	if goBin, err := exec.LookPath("go"); err == nil {
		for _, args := range [][]string{
			{"list", "-f", `{{join .Deps "\n"}}`, "."},
			{"list", "-test", "-f", `{{join .Deps "\n"}}`, "."},
		} {
			out, err := exec.Command(goBin, args...).CombinedOutput()
			if err != nil {
				t.Fatalf("go %v: %v\n%s", args, err, string(out))
			}
			for _, dep := range strings.Split(string(out), "\n") {
				d := strings.TrimSpace(dep)
				if strings.Contains(d, "modernc.org/sqlite") || strings.Contains(d, "sqlite") {
					t.Fatalf("cmd/dag-ctl transitive dependency forbidden (%v): %q", args, d)
				}
			}
		}
	}
}

func writeMockOfflineDagRunner(t *testing.T, argsLogPath string, payloadJSON string, exitCode int) string {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "dag-runner")
	payloadFile := filepath.Join(dir, "payload.json")
	if err := os.WriteFile(payloadFile, []byte(payloadJSON), 0o600); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	script := `#!/bin/sh
set -eu
printf '%s\n' "$@" > "` + argsLogPath + `"
if [ ` + strconv.Itoa(exitCode) + ` -ne 0 ]; then
  echo "mock runner error" >&2
  exit ` + strconv.Itoa(exitCode) + `
fi
cat "` + payloadFile + `"
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock dag-runner: %v", err)
	}
	return bin
}

func runtimeForTestServer(t *testing.T, srv *httptest.Server, token string) *mcp.RuntimeInfo {
	t.Helper()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}
	_, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("atoi port: %v", err)
	}
	return &mcp.RuntimeInfo{Port: port, Token: token}
}

func sampleGraphLeaderboardJSON() string {
	return `{
  "swarms_dir": "/tmp/nectere/swarms",
  "swarm_count": 40,
  "skipped_count": 2,
  "cycle_swarm_count": 0,
  "mutated_swarm_count": 12,
  "total_initial_nodes": 180,
  "total_final_nodes": 215,
  "total_dag_edges": 196,
  "total_gate_dep_edges": 24,
  "total_context_ref_edges": 68,
  "total_nodes_added_mid_flight": 41,
  "total_nodes_removed_mid_flight": 6,
  "total_plan_revision_waves": 19,
  "total_surgery_actions": 15,
  "total_coordinator_mid_run_actions": 27,
  "depth_histogram": {"1": 10, "2": 18, "3": 9, "4": 3},
  "lineage_depth_histogram": {"0": 32, "1": 8},
  "swarm_status_counts": {"completed": 34, "cancelled": 4, "active": 2},
  "task_status_counts": {"accepted": 190, "cancelled": 15, "skipped": 10},
  "surgery_action_counts": {"task_skipped": 9, "task_cancelled": 4, "task_added": 2},
  "removed_status_counts": {"cancelled": 4, "skipped": 2},
  "backend_counts": {"sqlite": 36, "local": 4},
  "percentiles": {
    "initial_nodes": {"count": 40, "min": 1, "p50": 4, "p90": 8, "p95": 10, "max": 12, "mean": 4.5},
    "final_nodes": {"count": 40, "min": 1, "p50": 5, "p90": 9, "p95": 11, "max": 14, "mean": 5.38},
    "dag_depth": {"count": 40, "min": 1, "p50": 2, "p90": 3, "p95": 4, "max": 4, "mean": 2.12},
    "max_path_edges": {"count": 40, "min": 0, "p50": 1, "p90": 2, "p95": 3, "max": 3, "mean": 1.12},
    "dag_edges": {"count": 40, "min": 0, "p50": 4, "p90": 9, "p95": 12, "max": 15, "mean": 4.9},
    "gate_dep_edges": {"count": 40, "min": 0, "p50": 0, "p90": 2, "p95": 3, "max": 4, "mean": 0.6},
    "context_ref_edges": {"count": 40, "min": 0, "p50": 1, "p90": 4, "p95": 5, "max": 8, "mean": 1.7},
    "max_width": {"count": 40, "min": 1, "p50": 3, "p90": 5, "p95": 6, "max": 8, "mean": 3.1},
    "root_count": {"count": 40, "min": 1, "p50": 2, "p90": 4, "p95": 4, "max": 5, "mean": 2.0},
    "leaf_count": {"count": 40, "min": 1, "p50": 1, "p90": 3, "p95": 4, "max": 5, "mean": 1.6},
    "max_in_degree": {"count": 40, "min": 0, "p50": 2, "p90": 4, "p95": 5, "max": 6, "mean": 2.1},
    "max_out_degree": {"count": 40, "min": 0, "p50": 2, "p90": 4, "p95": 4, "max": 6, "mean": 2.0},
    "nodes_added_mid_flight": {"count": 40, "min": 0, "p50": 0, "p90": 3, "p95": 4, "max": 6, "mean": 1.02},
    "nodes_removed_mid_flight": {"count": 40, "min": 0, "p50": 0, "p90": 1, "p95": 2, "max": 3, "mean": 0.15},
    "plan_revision_waves": {"count": 40, "min": 0, "p50": 0, "p90": 2, "p95": 2, "max": 3, "mean": 0.48},
    "surgery_actions": {"count": 40, "min": 0, "p50": 0, "p90": 2, "p95": 3, "max": 5, "mean": 0.38},
    "coordinator_mid_run_actions": {"count": 40, "min": 0, "p50": 0, "p90": 3, "p95": 4, "max": 7, "mean": 0.68}
  },
  "top_largest": [
    {
      "swarm_id": "swm-big-01",
      "status": "completed",
      "topology": {"initial_nodes": 10, "final_nodes": 14, "dag_depth": 4, "max_width": 6, "dag_edges": 15, "nodes_added_mid_flight": 4, "nodes_removed_mid_flight": 0, "plan_revision_waves": 2, "total_surgery_actions": 1, "mutation_score": 5}
    }
  ],
  "top_deepest": [
    {
      "swarm_id": "swm-deep-01",
      "status": "completed",
      "topology": {"initial_nodes": 8, "final_nodes": 8, "dag_depth": 4, "max_width": 3, "dag_edges": 9, "nodes_added_mid_flight": 0, "nodes_removed_mid_flight": 0, "plan_revision_waves": 0, "total_surgery_actions": 0, "mutation_score": 0}
    }
  ],
  "top_most_mutated": [
    {
      "swarm_id": "swm-mut-01",
      "status": "completed",
      "topology": {"initial_nodes": 6, "final_nodes": 9, "dag_depth": 3, "max_width": 4, "dag_edges": 10, "nodes_added_mid_flight": 5, "nodes_removed_mid_flight": 2, "plan_revision_waves": 3, "total_surgery_actions": 5, "mutation_score": 12}
    }
  ]
}`
}

func sampleJevReportJSON() string {
	return `{
  "source": "all",
  "experiment": "",
  "runner_stats": {"enqueued": 70, "completed": 68, "errors": 2, "fallbacks": 1, "ab_sampled": 7, "dropped": 0, "outcomes_recorded": 60, "queue_depth": 0, "queue_cap": 128, "in_flight": 0},
  "scorecard": {
    "hook": "",
    "verdict": "TUNE",
    "verdict_reason": "cost_router below keep accuracy",
    "n": 70,
    "matched_baseline_count": 68,
    "agreement_count": 60,
    "agreement_pct": 88.2,
    "matched_outcome_count": 60,
    "outcome_correct_count": 53,
    "outcome_accuracy_pct": 88.3,
    "hi_conf_count": 48,
    "hi_conf_correct_count": 45,
    "precision_hi_conf": 0.9375,
    "precision_hi_conf_pct": 93.8,
    "false_accept_count": 2,
    "false_accept_rate": 0.04,
    "p50_latency_ms": 44,
    "p95_latency_ms": 115,
    "brier": 0.089,
    "ece": 0.042,
    "ece_bins": [{"bin_index": 9, "lower": 0.9, "upper": 1.0, "count": 48, "avg_confidence": 0.95, "accuracy": 0.938}],
    "ab": {
      "v5xs": {"model": "models/gemini-v5xs-decision", "n": 63, "agreement_pct": 88.9},
      "v4xs": {"model": "models/gemini-v4xs-decisions", "n": 7, "agreement_pct": 85.7},
      "delta": {"agreement_pct": 3.2}
    }
  },
  "experiments": [
    {
      "hook": "dag_reflex",
      "verdict": "KEEP",
      "verdict_reason": "healthy (outcome_accuracy=92.5%, brier=0.068, ece=0.031, n=40)",
      "n": 40,
      "matched_baseline_count": 40,
      "agreement_count": 37,
      "agreement_pct": 92.5,
      "hi_conf_count": 25,
      "hi_conf_correct_count": 24,
      "precision_hi_conf": 0.96,
      "precision_hi_conf_pct": 96.0,
      "false_accept_rate": 0.025,
      "p50_latency_ms": 45,
      "p95_latency_ms": 98,
      "brier": 0.068,
      "ece": 0.031,
      "ece_bins": [{"bin_index": 9, "lower": 0.9, "upper": 1.0, "count": 25, "avg_confidence": 0.95, "accuracy": 0.96}],
      "ab": {"v5xs": {"n": 36}, "v4xs": {"n": 4}, "delta": {"agreement_pct": 2.5}}
    },
    {
      "hook": "cost_router",
      "verdict": "TUNE",
      "verdict_reason": "baseline_agreement 77.8% < 85.0%",
      "n": 18,
      "matched_baseline_count": 18,
      "agreement_count": 14,
      "agreement_pct": 77.8,
      "hi_conf_count": 10,
      "hi_conf_correct_count": 8,
      "precision_hi_conf": 0.80,
      "precision_hi_conf_pct": 80.0,
      "false_accept_rate": 0.05,
      "p50_latency_ms": 38,
      "p95_latency_ms": 110,
      "brier": 0.175,
      "ece": 0.095,
      "ece_bins": [{"bin_index": 8, "lower": 0.8, "upper": 0.9, "count": 10, "avg_confidence": 0.85, "accuracy": 0.80}],
      "ab": {"v5xs": {"n": 16}, "v4xs": {"n": 2}, "delta": {"agreement_pct": -5.0}}
    },
    {
      "hook": "wake_router",
      "verdict": "TOSS",
      "verdict_reason": "outcome_accuracy 50.0% below toss floor 55.0%",
      "n": 10,
      "matched_baseline_count": 10,
      "agreement_count": 5,
      "agreement_pct": 50.0,
      "hi_conf_count": 4,
      "hi_conf_correct_count": 2,
      "precision_hi_conf": 0.50,
      "false_accept_rate": 0.40,
      "p50_latency_ms": 52,
      "p95_latency_ms": 145,
      "brier": 0.360,
      "ece": 0.220,
      "ece_bins": [{"bin_index": 7, "lower": 0.7, "upper": 0.8, "count": 4, "avg_confidence": 0.75, "accuracy": 0.50}],
      "ab": {"v5xs": {"n": 9}, "v4xs": {"n": 1}, "delta": {"agreement_pct": -10.0}}
    },
    {
      "hook": "perm_triage",
      "verdict": "INSUFFICIENT_DATA",
      "verdict_reason": "insufficient observations (2 < 10)",
      "n": 2,
      "p50_latency_ms": 33,
      "p95_latency_ms": 40
    }
  ],
  "disagreements": [
    {
      "decision_id": "dec-dis-01",
      "hook": "cost_router",
      "model": "models/gemini-v5xs-decision",
      "predicted_label": "flash",
      "baseline_label": "pro",
      "target_label": "pro",
      "swarm_id": "swm-001",
      "task_name": "t_hard",
      "confidence": 0.87
    },
    {
      "decision_id": "dec-dis-02",
      "hook": "wake_router",
      "model": "models/gemini-v4xs-decisions",
      "predicted_label": "normal",
      "baseline_label": "urgent",
      "target_label": "urgent",
      "swarm_id": "swm-002",
      "task_name": "t_wake",
      "confidence": 0.91
    }
  ]
}`
}

func TestSwarmGraphs_LiveHTTPAndMutationsAndJSON(t *testing.T) {
	var mu sync.Mutex
	var gotPath, gotTop, gotMut, gotTok string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotTop = r.URL.Query().Get("top")
		gotMut = r.URL.Query().Get("mutations")
		gotTok = r.Header.Get("X-Sidecar-Token")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(sampleGraphLeaderboardJSON()))
	}))
	defer srv.Close()

	rt := runtimeForTestServer(t, srv, "tok-graph-123")
	deps := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt, nil },
		httpClient:  srv.Client(),
	}

	var out bytes.Buffer
	if err := runSwarmGraphsWithDeps([]string{"--top", "5", "--mutations"}, &out, deps); err != nil {
		t.Fatalf("runSwarmGraphsWithDeps: %v", err)
	}

	mu.Lock()
	if gotPath != "/api/telemetry/graphs" || gotTop != "5" || gotMut != "true" || gotTok != "tok-graph-123" {
		mu.Unlock()
		t.Fatalf("unexpected HTTP request: path=%q top=%q mut=%q tok=%q", gotPath, gotTop, gotMut, gotTok)
	}
	mu.Unlock()

	txt := out.String()
	for _, want := range []string{
		"Swarm Graph Metrics: swarms=40 skipped=2 mutated=12 cycles=0",
		"Surgery Actions: task_added=2, task_cancelled=4, task_skipped=9",
		"Top Most Mutated Swarms",
		"swm-mut-01",
		"Top Largest Swarms",
		"swm-big-01",
		"Top Deepest Swarms",
		"swm-deep-01",
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("swarm graphs output missing %q:\n%s", want, txt)
		}
	}
	if strings.Index(txt, "Top Most Mutated Swarms") > strings.Index(txt, "Top Largest Swarms") {
		t.Fatalf("expected --mutations to prioritize Top Most Mutated Swarms before Top Largest:\n%s", txt)
	}

	var jsonOut bytes.Buffer
	if err := runSwarmGraphsWithDeps([]string{"--json"}, &jsonOut, deps); err != nil {
		t.Fatalf("runSwarmGraphsWithDeps --json: %v", err)
	}
	var decoded graphMetricsLeaderboardDTO
	if err := json.Unmarshal(jsonOut.Bytes(), &decoded); err != nil {
		t.Fatalf("invalid JSON output: %v\n%s", err, jsonOut.String())
	}
	if decoded.SwarmCount != 40 || decoded.MutatedSwarmCount != 12 {
		t.Fatalf("unexpected decoded leaderboard: %+v", decoded)
	}
}

func TestSwarmGraphs_OfflineAnd404Fallback(t *testing.T) {
	argsLog := filepath.Join(t.TempDir(), "args.txt")
	mockBin := writeMockOfflineDagRunner(t, argsLog, sampleGraphLeaderboardJSON(), 0)

	// 1. Offline sidecar (loadRuntime error) triggers sibling dag-runner --swarm-graphs.
	depsOffline := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return nil, errors.New("sidecar down") },
		resolveBin:  func() (string, error) { return mockBin, nil },
	}
	var out bytes.Buffer
	if err := runSwarmGraphsWithDeps([]string{"--top", "3", "--mutations"}, &out, depsOffline); err != nil {
		t.Fatalf("offline fallback failed: %v", err)
	}
	rawArgs, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatalf("read argsLog: %v", err)
	}
	gotArgs := strings.Fields(strings.TrimSpace(string(rawArgs)))
	wantArgs := []string{"--swarm-graphs", "--top", "3", "--mutations"}
	if strings.Join(gotArgs, "|") != strings.Join(wantArgs, "|") {
		t.Fatalf("offline dag-runner args = %v, want %v", gotArgs, wantArgs)
	}

	// 2. HTTP 404 also triggers graceful fallback.
	srv404 := httptest.NewServer(http.NotFoundHandler())
	defer srv404.Close()
	rt404 := runtimeForTestServer(t, srv404, "tok-404")
	deps404 := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt404, nil },
		httpClient:  srv404.Client(),
		resolveBin:  func() (string, error) { return mockBin, nil },
	}
	var out404 bytes.Buffer
	if err := runSwarmGraphsWithDeps([]string{"--json"}, &out404, deps404); err != nil {
		t.Fatalf("404 fallback failed: %v", err)
	}
	if !strings.Contains(out404.String(), `"swarm_count": 40`) {
		t.Fatalf("expected 404 fallback JSON, got:\n%s", out404.String())
	}

	// 3. HTTP 500 must NOT silently fall back.
	srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer srv500.Close()
	rt500 := runtimeForTestServer(t, srv500, "tok-500")
	deps500 := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt500, nil },
		httpClient:  srv500.Client(),
		resolveBin:  func() (string, error) { return mockBin, nil },
	}
	var out500 bytes.Buffer
	if err := runSwarmGraphsWithDeps(nil, &out500, deps500); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("expected HTTP 500 error without fallback, got err=%v", err)
	}
}

func TestJevReport_ScorecardTableDisagreementsAndFallback(t *testing.T) {
	var mu sync.Mutex
	var gotPath, gotExp, gotDis, gotSrc string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotExp = r.URL.Query().Get("experiment")
		gotDis = r.URL.Query().Get("disagreements")
		gotSrc = r.URL.Query().Get("source")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(sampleJevReportJSON()))
	}))
	defer srv.Close()

	rt := runtimeForTestServer(t, srv, "tok-jev")
	deps := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt, nil },
		httpClient:  srv.Client(),
	}

	var out bytes.Buffer
	if err := runJev([]string{"report", "--experiment", "cost_router", "--disagreements", "5", "--source", "live"}, &out, deps); err != nil {
		t.Fatalf("runJev report: %v", err)
	}

	mu.Lock()
	if gotPath != "/api/telemetry/jev" || gotExp != "cost_router" || gotDis != "5" || gotSrc != "live" {
		mu.Unlock()
		t.Fatalf("unexpected query params: path=%q exp=%q dis=%q src=%q", gotPath, gotExp, gotDis, gotSrc)
	}
	mu.Unlock()

	txt := out.String()
	for _, want := range []string{
		"Jev Shadow Scorecard (live-http): source=all experiment=cost_router",
		"RunnerStats: enqueued=70 completed=68 errors=2 fallbacks=1 ab_sampled=7 dropped=0",
		"Experiment", "N", "p50/p95 ms", "Agree%", "HiConf Prec", "FalsePos%", "Brier", "ECE", "A/B", "Verdict",
		"dag_reflex", "45/98", "92.5%", "96.0%", "2.5%", "0.068", "0.031", "+2.5% (36/4)", "KEEP",
		"cost_router", "77.8%", "80.0%", "5.0%", "0.175", "0.095", "-5.0% (16/2)", "TUNE",
		"wake_router", "50.0%", "40.0%", "0.360", "0.220", "TOSS",
		"perm_triage", "INSUFFICIENT_DATA",
		"overall",
		"Verdict Notes:",
		"Disagreement Samples (2):",
		"dec-dis-01",
		"pred=flash",
		"target=pro",
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("jev report ASCII output missing %q:\n%s", want, txt)
		}
	}

	// Verify --disagreements 0 hides Disagreement Samples and passes 0.
	var noDisOut bytes.Buffer
	if err := runJev([]string{"report", "--disagreements", "0"}, &noDisOut, deps); err != nil {
		t.Fatalf("runJev report --disagreements 0: %v", err)
	}
	if strings.Contains(noDisOut.String(), "Disagreement Samples") {
		t.Fatalf("expected --disagreements 0 to hide Disagreement Samples:\n%s", noDisOut.String())
	}

	// Verify 404 falls back to dag-runner --jev-report + JSON output.
	argsLog := filepath.Join(t.TempDir(), "jev_report_args.txt")
	mockBin := writeMockOfflineDagRunner(t, argsLog, sampleJevReportJSON(), 0)
	srv404 := httptest.NewServer(http.NotFoundHandler())
	defer srv404.Close()
	rt404 := runtimeForTestServer(t, srv404, "tok")
	depsFallback := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt404, nil },
		httpClient:  srv404.Client(),
		resolveBin:  func() (string, error) { return mockBin, nil },
	}
	var offOut bytes.Buffer
	if err := runJev([]string{"report", "--source", "replay", "--experiment", "dag_reflex", "--disagreements", "7"}, &offOut, depsFallback); err != nil {
		t.Fatalf("jev report 404 fallback failed: %v", err)
	}
	if !strings.Contains(offOut.String(), "Jev Shadow Scorecard (offline):") {
		t.Fatalf("expected offline header tag, got:\n%s", offOut.String())
	}
	rawArgs, _ := os.ReadFile(argsLog)
	gotArgs := strings.Fields(strings.TrimSpace(string(rawArgs)))
	wantArgs := []string{"--jev-report", "--source", "replay", "--experiment", "dag_reflex", "--disagreements", "7"}
	if strings.Join(gotArgs, "|") != strings.Join(wantArgs, "|") {
		t.Fatalf("offline --jev-report args = %v, want %v", gotArgs, wantArgs)
	}
}

func TestJevReplay_LiveHTTPAndOfflineFallbackAndJSON(t *testing.T) {
	replayRespJSON := `{
  "swarms_scanned": 40,
  "swarms_replayed": 40,
  "decisions_evaluated": 312,
  "dry_run": true,
  "model": "models/gemini-v5xs-decision",
  "ab_model": "models/gemini-v4xs-decisions",
  "scorecard": {
    "verdict": "KEEP",
    "n": 312,
    "matched_baseline_count": 312,
    "agreement_pct": 91.3,
    "hi_conf_count": 210,
    "precision_hi_conf": 0.952,
    "false_accept_rate": 0.032,
    "p50_latency_ms": 0,
    "p95_latency_ms": 0,
    "brier": 0.071,
    "ece": 0.034,
    "ece_bins": [{"bin_index": 9, "lower": 0.9, "upper": 1.0, "count": 210, "avg_confidence": 0.95, "accuracy": 0.952}],
    "ab": {"v5xs": {"n": 281}, "v4xs": {"n": 31}, "delta": {"agreement_pct": 4.1}}
  },
  "experiments": [
    {
      "hook": "dag_reflex",
      "verdict": "KEEP",
      "n": 156,
      "matched_baseline_count": 156,
      "agreement_pct": 92.3,
      "hi_conf_count": 110,
      "precision_hi_conf": 0.96,
      "false_accept_rate": 0.025,
      "brier": 0.064,
      "ece": 0.028,
      "ece_bins": [{"bin_index": 9, "lower": 0.9, "upper": 1.0, "count": 110, "avg_confidence": 0.95, "accuracy": 0.96}],
      "ab": {"v5xs": {"n": 140}, "v4xs": {"n": 16}, "delta": {"agreement_pct": 3.5}}
    }
  ],
  "disagreements": [
    {"decision_id": "rep-dis-1", "hook": "dag_reflex", "predicted_label": "retry", "target_label": "escalate_model", "swarm_id": "swm-r1", "confidence": 0.84}
  ]
}`

	var mu sync.Mutex
	var gotMethod, gotPath string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotBody = body
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(replayRespJSON))
	}))
	defer srv.Close()

	swarmsDir := t.TempDir()
	rt := runtimeForTestServer(t, srv, "tok-rep")
	deps := jevDeps{
		loadRuntime:  func() (*mcp.RuntimeInfo, error) { return rt, nil },
		replayClient: srv.Client(),
	}

	var out bytes.Buffer
	err := runJev([]string{
		"replay",
		"--swarms-dir", swarmsDir,
		"--experiments", "dag_reflex, cost_router",
		"--limit", "40",
		"--model", "models/gemini-v5xs-decision",
		"--ab-model", "models/gemini-v4xs-decisions",
		"--dry-run",
	}, &out, deps)
	if err != nil {
		t.Fatalf("runJev replay: %v", err)
	}

	mu.Lock()
	if gotMethod != http.MethodPost || gotPath != "/api/telemetry/jev/replay" {
		mu.Unlock()
		t.Fatalf("unexpected method/path: %s %s", gotMethod, gotPath)
	}
	if gotBody["swarms_dir"] != swarmsDir || gotBody["dry_run"] != true || gotBody["model"] != "models/gemini-v5xs-decision" || gotBody["ab_model"] != "models/gemini-v4xs-decisions" {
		mu.Unlock()
		t.Fatalf("unexpected POST body: %#v", gotBody)
	}
	exps, _ := gotBody["experiments"].([]any)
	if len(exps) != 2 || exps[0] != "dag_reflex" || exps[1] != "cost_router" {
		mu.Unlock()
		t.Fatalf("unexpected experiments in POST body: %#v", gotBody["experiments"])
	}
	mu.Unlock()

	txt := out.String()
	for _, want := range []string{
		"Jev Historical Replay (live-http): swarms_scanned=40 swarms_replayed=40 decisions_evaluated=312 dry_run=true model=models/gemini-v5xs-decision ab_model=models/gemini-v4xs-decisions",
		"dag_reflex",
		"+3.5% (140/16)",
		"KEEP",
		"rep-dis-1",
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("jev replay output missing %q:\n%s", want, txt)
		}
	}

	// Offline fallback for jev replay + --json passthrough.
	argsLog := filepath.Join(t.TempDir(), "replay_args.txt")
	mockBin := writeMockOfflineDagRunner(t, argsLog, replayRespJSON, 0)
	depsOffline := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return nil, errors.New("offline") },
		resolveBin:  func() (string, error) { return mockBin, nil },
	}
	var jsonOut bytes.Buffer
	err = runJev([]string{
		"replay",
		"--swarms-dir", swarmsDir,
		"--experiments", "dag_reflex,cost_router",
		"--limit", "40",
		"--model", "models/gemini-v5xs-decision",
		"--ab-model", "models/gemini-v4xs-decisions",
		"--dry-run",
		"--json",
	}, &jsonOut, depsOffline)
	if err != nil {
		t.Fatalf("offline jev replay --json failed: %v", err)
	}
	if !strings.Contains(jsonOut.String(), `"decisions_evaluated": 312`) {
		t.Fatalf("expected JSON passthrough, got:\n%s", jsonOut.String())
	}
	rawArgs, _ := os.ReadFile(argsLog)
	gotArgs := strings.Fields(strings.TrimSpace(string(rawArgs)))
	wantArgs := []string{
		"--jev-replay",
		"--swarms-dir", swarmsDir,
		"--experiments", "dag_reflex,cost_router",
		"--limit", "40",
		"--model", "models/gemini-v5xs-decision",
		"--ab-model", "models/gemini-v4xs-decisions",
		"--dry-run",
	}
	if strings.Join(gotArgs, "|") != strings.Join(wantArgs, "|") {
		t.Fatalf("offline --jev-replay args = %v, want %v", gotArgs, wantArgs)
	}
}

func TestJevAndGraphs_ValidationAndFailurePaths(t *testing.T) {
	var sink bytes.Buffer
	deps := defaultJevDeps()

	badJev := [][]string{
		{},
		{"bogus"},
		{"report", "--source", "bogus"},
		{"report", "--disagreements", "-1"},
		{"report", "extra"},
		{"replay", "--limit", "-5"},
		{"replay", "extra"},
	}
	for _, args := range badJev {
		if err := runJev(args, &sink, deps); err == nil {
			t.Fatalf("expected error for runJev(%v)", args)
		}
	}

	for _, args := range [][]string{
		{"--top", "-1"},
		{"extra"},
	} {
		if err := runSwarmGraphsWithDeps(args, &sink, deps); err == nil {
			t.Fatalf("expected error for runSwarmGraphsWithDeps(%v)", args)
		}
	}

	// Missing fallback binary surfaces actionable error.
	depsNoBin := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return nil, errors.New("no runtime.json") },
		resolveBin:  func() (string, error) { return "", errors.New("not found") },
	}
	if err := runJev([]string{"report"}, &sink, depsNoBin); err == nil || !strings.Contains(err.Error(), "offline fallback unavailable") {
		t.Fatalf("expected fallback unavailable error, got %v", err)
	}

	// Failing dag-runner process surfaces stderr.
	argsLog := filepath.Join(t.TempDir(), "fail_args.txt")
	failBin := writeMockOfflineDagRunner(t, argsLog, "{}", 2)
	depsFailBin := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return nil, errors.New("offline") },
		resolveBin:  func() (string, error) { return failBin, nil },
	}
	if err := runJev([]string{"report"}, &sink, depsFailBin); err == nil || !strings.Contains(err.Error(), "mock runner error") {
		t.Fatalf("expected mock runner stderr in error, got %v", err)
	}
}

func TestResolveSiblingDagRunner_PriorityOrder(t *testing.T) {
	tmp := t.TempDir()
	envRunner := filepath.Join(tmp, "custom-runner")
	pluginRoot := filepath.Join(tmp, "plugin")
	sidecarRunner := filepath.Join(pluginRoot, "sidecars", "dag_runner", "dag-runner")
	binRunner := filepath.Join(pluginRoot, "bin", "dag-runner")
	if err := os.MkdirAll(filepath.Dir(sidecarRunner), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(binRunner), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{envRunner, sidecarRunner, binRunner} {
		if err := os.WriteFile(p, []byte("#!/bin/sh\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}

	t.Setenv("NECTERE_DAG_RUNNER", envRunner)
	t.Setenv("PLUGIN_ROOT", pluginRoot)
	t.Setenv("CURSOR_PLUGIN_ROOT", "")
	t.Setenv("NECTERE_BIN_DIR", "")

	got, err := resolveSiblingDagRunner()
	if err != nil || got != envRunner {
		t.Fatalf("expected envRunner %q, got (%q, %v)", envRunner, got, err)
	}

	t.Setenv("NECTERE_DAG_RUNNER", "")
	got, err = resolveSiblingDagRunner()
	if err != nil || got != sidecarRunner {
		t.Fatalf("expected sidecarRunner %q, got (%q, %v)", sidecarRunner, got, err)
	}
}

func sampleJevExperimentsJSON() string {
	return `{
  "category_isolated": true,
  "total_trials": 20,
  "category_counts": {"thinking_effort": 10, "model_tier": 10},
  "generated_at": "2026-12-13T06:00:00Z",
  "cohorts": [
    {
      "experiment_id": "exp-next-1",
      "category": "model_tier",
      "checkpoint_group": "next-tier",
      "verdict": "TUNE",
      "verdict_reason": "arm \"treatment-tier\": savings below keep bar",
      "total_trials": 10,
      "control": {
        "arm": "control",
        "verdict": "BASELINE",
        "n": 5,
        "cost_valid_count": 5,
        "accept_rate_pct": 100.0,
        "gen1_accept_rate_pct": 80.0,
        "mean_cost_usd": 0.0800,
        "median_cost_usd": 0.0800,
        "trimmed_mean_cost_usd": 0.0800,
        "mean_switches": 0.00,
        "escalation_rate_pct": 20.0
      },
      "treatments": [
        {
          "arm": "treatment-tier",
          "verdict": "TUNE",
          "verdict_reason": "savings below keep bar (cost=8.0%, heavy=12.5%, think=5.0%)",
          "n": 5,
          "cost_valid_count": 5,
          "accept_rate_pct": 100.0,
          "gen1_accept_rate_pct": 80.0,
          "mean_cost_usd": 0.0736,
          "median_cost_usd": 0.0720,
          "trimmed_mean_cost_usd": 0.0720,
          "mean_switches": 0.80,
          "escalation_rate_pct": 0.0,
          "cost_saved_pct": 8.0,
          "median_cost_saved_pct": 10.0,
          "trimmed_cost_saved_pct": 9.5,
          "heavy_call_reduction_pct": 12.5,
          "thinking_token_saved_pct": 5.0,
          "cache_hit_pct": 50.0,
          "total_cache_bust_tokens": 42000,
          "cache_preserved_count": 1,
          "cache_observed_count": 2,
          "deferred_switch_count": 1,
          "canceled_call_count": 1
        }
      ]
    },
    {
      "experiment_id": "exp-hydro-1",
      "category": "thinking_effort",
      "checkpoint_group": "alpha",
      "mode": "ab",
      "verdict": "KEEP",
      "verdict_reason": "arm \"treatment-think\": promoted (cost_saved=38.0%, heavy_cut=60.0%, think_saved=55.0%, gen1_delta=+0.0pp)",
      "total_trials": 10,
      "control": {
        "arm": "control",
        "verdict": "BASELINE",
        "n": 5,
        "cost_valid_count": 5,
        "accept_rate_pct": 100.0,
        "gen1_accept_rate_pct": 100.0,
        "mean_cost_usd": 0.1000,
        "median_cost_usd": 0.0980,
        "trimmed_mean_cost_usd": 0.0980,
        "mean_switches": 0.00,
        "escalation_rate_pct": 0.0
      },
      "treatments": [
        {
          "arm": "treatment-think",
          "verdict": "KEEP",
          "verdict_reason": "promoted (cost_saved=38.0%, heavy_cut=60.0%, think_saved=55.0%, gen1_delta=+0.0pp)",
          "n": 5,
          "cost_valid_count": 5,
          "accept_rate_pct": 100.0,
          "gen1_accept_rate_pct": 100.0,
          "mean_cost_usd": 0.0620,
          "median_cost_usd": 0.0590,
          "trimmed_mean_cost_usd": 0.0590,
          "mean_switches": 1.20,
          "escalation_rate_pct": 10.0,
          "cost_saved_pct": 38.0,
          "median_cost_saved_pct": 39.8,
          "trimmed_cost_saved_pct": 39.8,
          "heavy_call_reduction_pct": 60.0,
          "thinking_token_saved_pct": 55.0,
          "cache_hit_pct": 75.0,
          "total_cache_bust_tokens": 84000,
          "cache_preserved_count": 3,
          "cache_observed_count": 4,
          "deferred_switch_count": 2,
          "canceled_call_count": 0
        }
      ]
    }
  ]
}`
}

func TestJevExperiments_LiveHTTPTableIsolationAndJSON(t *testing.T) {
	var mu sync.Mutex
	var gotPath, gotExp, gotCat, gotGrp, gotSince, gotTok string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotExp = r.URL.Query().Get("experiment_id")
		gotCat = r.URL.Query().Get("category")
		gotGrp = r.URL.Query().Get("checkpoint_group")
		gotSince = r.URL.Query().Get("since")
		gotTok = r.Header.Get("X-Sidecar-Token")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(sampleJevExperimentsJSON()))
	}))
	defer srv.Close()

	rt := runtimeForTestServer(t, srv, "tok-exp-123")
	deps := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt, nil },
		httpClient:  srv.Client(),
	}

	var out bytes.Buffer
	err := runJev([]string{
		"experiments",
		"--experiment-id", "exp-hydro-1",
		"--category", "thinking_effort",
		"--checkpoint-group", "alpha",
		"--since", "2026-12-13T00:00:00Z",
	}, &out, deps)
	if err != nil {
		t.Fatalf("runJev experiments: %v", err)
	}

	mu.Lock()
	if gotPath != "/api/telemetry/jev/experiments" || gotExp != "exp-hydro-1" || gotCat != "thinking_effort" ||
		gotGrp != "alpha" || gotSince != "2026-12-13T00:00:00Z" || gotTok != "tok-exp-123" {
		mu.Unlock()
		t.Fatalf("unexpected HTTP request: path=%q exp=%q cat=%q grp=%q since=%q tok=%q",
			gotPath, gotExp, gotCat, gotGrp, gotSince, gotTok)
	}
	mu.Unlock()

	txt := out.String()
	for _, want := range []string{
		"Jev Taper Experiments (live-http): total_trials=20 cohorts=2 category_isolated=true",
		"=== Category: thinking_effort (isolated; never mixed with model_tier) ===",
		"=== Category: model_tier (isolated; never mixed with thinking_effort) ===",
		"Cohort: category=thinking_effort checkpoint_group=alpha experiment=exp-hydro-1 mode=ab trials=10 verdict=KEEP",
		"Cohort: category=model_tier checkpoint_group=next-tier experiment=exp-next-1 trials=10 verdict=TUNE",
		"Arm", "N", "Accept%", "Gen1%", "Cost$", "MedCost$", "Saved%", "TrimSaved%", "HeavyCut%", "ThinkCut%", "Switches", "Defer", "CacheHit%", "CacheKeep", "BustTok", "Esc%", "Verdict",
		"control", "0/0", "20.0%", "BASELINE",
		"treatment-think", "$0.0620", "$0.0590", "+38.0%", "+39.8%", "+60.0%", "+55.0%", "1.20", "75.0%", "3/4", "84000", "10.0%", "KEEP",
		"treatment-tier", "$0.0736", "$0.0720", "+8.0%", "+9.5%", "+12.5%", "+5.0%", "0.80", "50.0%", "1/2", "42000", "0.0%", "TUNE",
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("jev experiments ASCII output missing %q:\n%s", want, txt)
		}
	}

	// Verify strict category isolation in rendered table sections (thinking_effort never mixes with model_tier).
	teIdx := strings.Index(txt, "=== Category: thinking_effort")
	mtIdx := strings.Index(txt, "=== Category: model_tier")
	if teIdx < 0 || mtIdx < 0 || teIdx >= mtIdx {
		t.Fatalf("expected thinking_effort section before model_tier section:\n%s", txt)
	}
	teSection := txt[teIdx:mtIdx]
	mtSection := txt[mtIdx:]
	if strings.Contains(teSection, "treatment-tier") || strings.Contains(teSection, "next-tier") {
		t.Fatalf("thinking_effort section leaked model_tier arm/group:\n%s", teSection)
	}
	if strings.Contains(mtSection, "treatment-think") || strings.Contains(mtSection, "alpha") {
		t.Fatalf("model_tier section leaked thinking_effort arm/group:\n%s", mtSection)
	}

	// --json passthrough outputs valid JSON.
	var jsonOut bytes.Buffer
	if err := runJev([]string{"experiments", "--json"}, &jsonOut, deps); err != nil {
		t.Fatalf("runJev experiments --json: %v", err)
	}
	var decoded taperExperimentReportDTO
	if err := json.Unmarshal(jsonOut.Bytes(), &decoded); err != nil {
		t.Fatalf("invalid experiments JSON output: %v\n%s", err, jsonOut.String())
	}
	if !decoded.CategoryIsolated || decoded.TotalTrials != 20 || len(decoded.Cohorts) != 2 {
		t.Fatalf("unexpected decoded experiments DTO: %+v", decoded)
	}
	if decoded.Cohorts[1].Mode != "ab" || decoded.Cohorts[1].Treatments[0].MedianCostUSD != 0.0590 ||
		decoded.Cohorts[1].Treatments[0].TrimmedCostSavedPct != 39.8 || decoded.Cohorts[1].Treatments[0].CacheHitPct != 75.0 ||
		decoded.Cohorts[1].Treatments[0].TotalCacheBustTokens != 84000 || decoded.Cohorts[1].Treatments[0].CachePreservedCount != 3 ||
		decoded.Cohorts[1].Treatments[0].CacheObservedCount != 4 || decoded.Cohorts[1].Treatments[0].DeferredSwitchCount != 2 ||
		decoded.Cohorts[1].Treatments[0].EscalationRatePct != 10.0 {
		t.Fatalf("unexpected decoded v2 fields on experiments DTO: %+v", decoded.Cohorts[1])
	}

	// Empty cohorts report renders cleanly.
	srvEmpty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"cohorts":[],"category_counts":{},"total_trials":0,"category_isolated":true}`))
	}))
	defer srvEmpty.Close()
	rtEmpty := runtimeForTestServer(t, srvEmpty, "tok-empty")
	var emptyOut bytes.Buffer
	if err := runJev([]string{"experiments"}, &emptyOut, jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rtEmpty, nil },
		httpClient:  srvEmpty.Client(),
	}); err != nil {
		t.Fatalf("empty experiments render failed: %v", err)
	}
	if !strings.Contains(emptyOut.String(), "(no taper experiment trials recorded)") {
		t.Fatalf("expected empty experiments message, got:\n%s", emptyOut.String())
	}

	// Zero-trial control arm + zero-valid-cost treatment arm align cleanly across all 17 columns.
	srvPartial := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"category_isolated": true,
			"total_trials": 2,
			"cohorts": [{
				"experiment_id": "exp-partial",
				"category": "model_tier",
				"checkpoint_group": "next-tier",
				"verdict": "INSUFFICIENT_DATA",
				"total_trials": 2,
				"control": {"arm": "control", "n": 0, "verdict": "INSUFFICIENT_DATA"},
				"treatments": [{"arm": "treatment", "n": 2, "cost_valid_count": 0, "verdict": "INSUFFICIENT_DATA"}]
			}]
		}`))
	}))
	defer srvPartial.Close()
	var partialOut bytes.Buffer
	if err := runJev([]string{"experiments"}, &partialOut, jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return runtimeForTestServer(t, srvPartial, "tok-part"), nil },
		httpClient:  srvPartial.Client(),
	}); err != nil {
		t.Fatalf("partial experiments render failed: %v", err)
	}
	for _, line := range strings.Split(partialOut.String(), "\n") {
		if strings.Contains(line, " | ") && !strings.Contains(line, "Verdict") {
			if cols := strings.Split(line, " | "); len(cols) != 17 {
				t.Fatalf("expected 17 aligned columns in row %q, got %d", line, len(cols))
			}
		}
	}
}

func TestJevExperiments_OfflineFallbackAndValidation(t *testing.T) {
	argsLog := filepath.Join(t.TempDir(), "exp_args.txt")
	mockBin := writeMockOfflineDagRunner(t, argsLog, sampleJevExperimentsJSON(), 0)

	// 1. Offline sidecar triggers sibling dag-runner --jev-experiments with exact filter args.
	depsOffline := jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return nil, errors.New("sidecar offline") },
		resolveBin:  func() (string, error) { return mockBin, nil },
	}
	var offOut bytes.Buffer
	if err := runJev([]string{
		"experiments",
		"--experiment-id", "exp-hydro-1",
		"--category", "thinking_effort",
		"--checkpoint-group", "alpha",
		"--since", "2026-12-13T00:00:00Z",
	}, &offOut, depsOffline); err != nil {
		t.Fatalf("offline jev experiments failed: %v", err)
	}
	if !strings.Contains(offOut.String(), "Jev Taper Experiments (offline):") {
		t.Fatalf("expected offline header tag, got:\n%s", offOut.String())
	}
	rawArgs, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatalf("read argsLog: %v", err)
	}
	gotArgs := strings.Fields(strings.TrimSpace(string(rawArgs)))
	wantArgs := []string{
		"--jev-experiments",
		"--experiment", "exp-hydro-1",
		"--category", "thinking_effort",
		"--checkpoint-group", "alpha",
		"--since", "2026-12-13T00:00:00Z",
	}
	if strings.Join(gotArgs, "|") != strings.Join(wantArgs, "|") {
		t.Fatalf("offline --jev-experiments args = %v, want %v", gotArgs, wantArgs)
	}

	// 2. HTTP 404 falls back to offline dag-runner.
	srv404 := httptest.NewServer(http.NotFoundHandler())
	defer srv404.Close()
	rt404 := runtimeForTestServer(t, srv404, "tok-404")
	var out404 bytes.Buffer
	if err := runJev([]string{"experiments", "--json"}, &out404, jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt404, nil },
		httpClient:  srv404.Client(),
		resolveBin:  func() (string, error) { return mockBin, nil },
	}); err != nil {
		t.Fatalf("404 fallback failed: %v", err)
	}
	if !strings.Contains(out404.String(), `"category_isolated": true`) {
		t.Fatalf("expected 404 fallback JSON, got:\n%s", out404.String())
	}

	// 3. HTTP 400 must NOT silently fall back.
	srv400 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad filter", http.StatusBadRequest)
	}))
	defer srv400.Close()
	rt400 := runtimeForTestServer(t, srv400, "tok-400")
	var out400 bytes.Buffer
	if err := runJev([]string{"experiments"}, &out400, jevDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) { return rt400, nil },
		httpClient:  srv400.Client(),
		resolveBin:  func() (string, error) { return mockBin, nil },
	}); err == nil || !strings.Contains(err.Error(), "HTTP 400") {
		t.Fatalf("expected HTTP 400 error without fallback, got err=%v", err)
	}

	// 4. Local CLI validation rejects invalid category, invalid since, and unexpected positional args.
	var sink bytes.Buffer
	for _, bad := range [][]string{
		{"experiments", "--category", "invalid"},
		{"experiments", "--since", "not-a-timestamp"},
		{"experiments", "unexpected-arg"},
	} {
		if err := runJev(bad, &sink, depsOffline); err == nil {
			t.Fatalf("expected validation error for runJev(%v)", bad)
		}
	}
}
