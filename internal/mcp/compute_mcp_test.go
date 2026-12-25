package mcp_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/relay"
)

type stubComputeClient struct {
	mu    sync.Mutex
	calls []mcp.ComputeRequest
	fn    func(context.Context, mcp.ComputeRequest) (mcp.ComputeResponse, error)
}

func (s *stubComputeClient) ExecuteCompute(ctx context.Context, req mcp.ComputeRequest) (mcp.ComputeResponse, error) {
	s.mu.Lock()
	s.calls = append(s.calls, req)
	fn := s.fn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return mcp.ComputeResponse{Data: map[string]any{"ok": true, "action": req.Action}}, nil
}

func (s *stubComputeClient) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *stubComputeClient) lastCall() mcp.ComputeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[len(s.calls)-1]
}

func TestNexCompute_SchemaAndRelayOperatorReadBlocking(t *testing.T) {
	t.Parallel()

	defs := mcp.ToolDefinitions()
	if len(defs) != 38 {
		t.Fatalf("ToolDefinitions() len = %d, want 38", len(defs))
	}
	var compDef *mcp.ToolDef
	for i := range defs {
		if defs[i].Name == "nex_compute" {
			compDef = &defs[i]
			break
		}
	}
	if compDef == nil {
		t.Fatal("missing nex_compute tool definition")
	}
	props, _ := compDef.InputSchema["properties"].(map[string]any)
	actionProp, _ := props["action"].(map[string]any)
	gotEnum, _ := actionProp["enum"].([]string)
	wantEnum := []string{
		"paired", "availability", "profiles", "offer", "reserve",
		"start", "status", "release", "report", "run", "balances", "fetch",
	}
	if !slices.Equal(gotEnum, wantEnum) {
		t.Fatalf("nex_compute.action enum = %v, want %v", gotEnum, wantEnum)
	}
	for _, field := range []string{"peer", "profile", "request_id", "fence", "job", "out_dir", "max_wait_sec"} {
		if _, ok := props[field]; !ok {
			t.Fatalf("nex_compute schema missing property %q", field)
		}
	}

	// Hard-blocked from relay scopes (including prefixed names & all scopes).
	for _, name := range []string{"nex_compute", "mcp_nectere_nex_compute", "mcp_nectere_nectere_nex_compute"} {
		if err := relay.AuthorizeToolCall([]string{relay.ScopeRead, relay.ScopeCoord}, name, map[string]any{"action": "paired"}); !errors.Is(err, relay.ErrToolHardBlocked) {
			t.Fatalf("AuthorizeToolCall(%q) = %v, want ErrToolHardBlocked", name, err)
		}
	}
	for _, scope := range []string{relay.ScopeRead, relay.ScopeCoord} {
		for _, td := range relay.FilterToolsForScopes(mcp.AppToolDefinitions(), []string{scope}) {
			if td.Name == "nex_compute" {
				t.Fatalf("FilterToolsForScopes([%s]) exposed hard-blocked nex_compute", scope)
			}
		}
	}

	// Rejected by Comlink OpOperatorRead allowlist across all actions.
	for _, rawParams := range []string{"", `{"action":"paired"}`, `{"action":"availability"}`, `{"action":"profiles"}`, `{"action":"balances"}`, `{"action":"run"}`} {
		if comlinkbridge.IsAllowedOperatorRead("nex_compute", json.RawMessage(rawParams)) {
			t.Fatalf("IsAllowedOperatorRead(nex_compute, %s) = true, want false", rawParams)
		}
	}
}

func TestNexCompute_UnconfiguredFailClosedAndValidation(t *testing.T) {
	stub := &stubComputeClient{}
	t.Setenv("NECTERE_COMPUTE_CONFIG", "/tmp/should-not-be-read.json")

	// Empty ComputeConfigPath fails closed even when ComputeClient is populated.
	for _, tc := range []struct {
		name string
		exec *mcp.Executor
		args map[string]any
	}{
		{
			name: "allow_unverified_empty_config",
			exec: &mcp.Executor{ComputeClient: stub, AllowUnverified: true},
			args: map[string]any{"action": "paired"},
		},
		{
			name: "strict_caller_empty_config",
			exec: &mcp.Executor{ComputeClient: stub},
			args: map[string]any{"action": "run"},
		},
		{
			name: "configured_path_nil_compute_client",
			exec: &mcp.Executor{ComputeConfigPath: "/tmp/compute.json", AllowUnverified: true},
			args: map[string]any{"action": "paired"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := tc.exec.Execute(context.Background(), "nex_compute", tc.args)
			if !res.IsError || len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, "compute exchange is not configured; set NECTERE_COMPUTE_CONFIG") {
				t.Fatalf("%s: got %+v", tc.name, res)
			}
		})
	}
	if calls := stub.callCount(); calls != 0 {
		t.Fatalf("fail-closed guards called ComputeClient %d times, want 0", calls)
	}

	// Validation & unverified mutating guards execute before invoking ComputeClient.
	strictExec := &mcp.Executor{ComputeConfigPath: "/tmp/compute.json", ComputeClient: stub}
	if res := strictExec.Execute(context.Background(), "nex_compute", map[string]any{"action": "run"}); !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller identity") {
		t.Fatalf("unverified action=run should fail closed, got %+v", res)
	}
	if res := strictExec.Execute(context.Background(), "nex_compute", map[string]any{"action": "fetch", "request_id": "req-1", "out_dir": "/tmp/out"}); !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller identity") {
		t.Fatalf("unverified action=fetch should fail closed, got %+v", res)
	}

	// Unverified action=report MUST reject out_dir (including alias) without calling ComputeClient or touching disk.
	unverifiedOut := filepath.Join(t.TempDir(), "must-not-be-created")
	for _, key := range []string{"out_dir", "output_dir"} {
		res := strictExec.Execute(context.Background(), "nex_compute", map[string]any{
			"action":     "report",
			"request_id": "req-1",
			key:          unverifiedOut,
		})
		if !res.IsError || len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, "out_dir is only supported for action=fetch and action=run") {
			t.Fatalf("unverified report with %s should reject out_dir, got %+v", key, res)
		}
	}
	if _, err := os.Stat(unverifiedOut); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected report+out_dir touched disk: err=%v", err)
	}

	exec := &mcp.Executor{ComputeConfigPath: "/tmp/compute.json", ComputeClient: stub, AllowUnverified: true}
	badInputs := []struct {
		name    string
		args    map[string]any
		wantSub string
	}{
		{"wait_zero", map[string]any{"action": "run", "max_wait_sec": 0}, "max_wait_sec must be between 1 and 300"},
		{"wait_neg", map[string]any{"action": "run", "max_wait_sec": -1}, "max_wait_sec must be between 1 and 300"},
		{"wait_over", map[string]any{"action": "run", "max_wait_sec": 301}, "max_wait_sec must be between 1 and 300"},
		{"report_with_outdir", map[string]any{"action": "report", "request_id": "req-1", "out_dir": unverifiedOut}, "out_dir is only supported for action=fetch and action=run"},
		{"status_with_outdir", map[string]any{"action": "status", "request_id": "req-1", "out_dir": unverifiedOut}, "out_dir is only supported for action=fetch and action=run"},
		{"reserve_missing_job", map[string]any{"action": "reserve"}, "job is required"},
		{"start_missing_id", map[string]any{"action": "start", "fence": 1}, "request_id is required"},
		{"start_bad_fence", map[string]any{"action": "start", "request_id": "req-1", "fence": 0}, "fence must be positive"},
		{"status_missing_id", map[string]any{"action": "status"}, "request_id is required"},
		{"release_missing_id", map[string]any{"action": "release"}, "request_id is required"},
		{"report_missing_id", map[string]any{"action": "report"}, "request_id is required"},
		{"fetch_missing_id", map[string]any{"action": "fetch", "out_dir": "/tmp/out"}, "request_id is required"},
		{"fetch_missing_outdir", map[string]any{"action": "fetch", "request_id": "req-1"}, "out_dir is required"},
	}
	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			res := exec.Execute(context.Background(), "nex_compute", tc.args)
			if !res.IsError || len(res.Content) == 0 || !strings.Contains(res.Content[0].Text, tc.wantSub) {
				t.Fatalf("%s: got %+v (want %q)", tc.name, res, tc.wantSub)
			}
		})
	}
	if calls := stub.callCount(); calls != 0 {
		t.Fatalf("validation errors called ComputeClient %d times, want 0", calls)
	}

	// Unverified read-only action=report without out_dir passes with empty OutDir.
	if res := strictExec.Execute(context.Background(), "nex_compute", map[string]any{"action": "report", "request_id": "req-ro"}); res.IsError {
		t.Fatalf("unverified read-only report failed: %+v", res)
	}
	if last := stub.lastCall(); last.Action != "report" || last.OutDir != "" || last.RequestID != "req-ro" {
		t.Fatalf("unexpected read-only report request: %+v", last)
	}
}

func TestNexCompute_AllActionsDispatchOverComputeClient(t *testing.T) {
	t.Parallel()
	const cfgPath = "/tmp/test-compute.json"

	stub := &stubComputeClient{
		fn: func(_ context.Context, req mcp.ComputeRequest) (mcp.ComputeResponse, error) {
			switch req.Action {
			case "offer":
				return mcp.ComputeResponse{
					Data:    map[string]any{"selected_peer": "peer-1", "offer": map[string]any{"profile": req.Profile, "request": map[string]any{"request_id": "req-offer-1"}}},
					Summary: "offer ready",
				}, nil
			default:
				return mcp.ComputeResponse{
					Data:    map[string]any{"action": req.Action, "peer": req.Peer, "profile": req.Profile, "request_id": req.RequestID, "fence": req.Fence, "out_dir": req.OutDir},
					Summary: "ok " + req.Action,
				}, nil
			}
		},
	}

	exec := &mcp.Executor{
		ComputeConfigPath: cfgPath,
		ComputeClient:     stub,
		AllowUnverified:   true,
	}
	ctx := context.Background()

	sampleJob := map[string]any{
		"provider": "peer-1",
		"profile":  "cpu-small",
		"request":  map[string]any{"request_id": "req-1", "owner": "owner-1"},
	}
	cases := []struct {
		action string
		args   map[string]any
		check  func(*testing.T, mcp.ComputeRequest)
	}{
		{"paired", map[string]any{"action": "paired"}, func(t *testing.T, r mcp.ComputeRequest) {}},
		{"availability", map[string]any{"action": "availability", "peer": "auto", "profile": "cpu-small"}, func(t *testing.T, r mcp.ComputeRequest) {
			if r.Peer != "auto" || r.Profile != "cpu-small" {
				t.Fatalf("unexpected availability req: %+v", r)
			}
		}},
		{"profiles", map[string]any{"action": "profiles"}, func(t *testing.T, r mcp.ComputeRequest) {}},
		{"balances", map[string]any{"action": "balances"}, func(t *testing.T, r mcp.ComputeRequest) {}},
		{"offer", map[string]any{"action": "offer", "peer": "auto", "profile": "cpu-small"}, func(t *testing.T, r mcp.ComputeRequest) {
			if r.Peer != "auto" || r.Profile != "cpu-small" {
				t.Fatalf("unexpected offer req: %+v", r)
			}
		}},
		{"reserve", map[string]any{"action": "reserve", "peer": "peer-1", "job": sampleJob}, func(t *testing.T, r mcp.ComputeRequest) {
			if r.Job["provider"] != "peer-1" {
				t.Fatalf("reserve missing job payload: %+v", r)
			}
		}},
		{"start", map[string]any{"action": "start", "peer": "peer-1", "request_id": "req-1", "fence": 2}, func(t *testing.T, r mcp.ComputeRequest) {
			if r.RequestID != "req-1" || r.Fence != 2 {
				t.Fatalf("unexpected start req: %+v", r)
			}
		}},
		{"status", map[string]any{"action": "status", "peer": "peer-1", "request_id": "req-1"}, func(t *testing.T, r mcp.ComputeRequest) {}},
		{"release", map[string]any{"action": "release", "peer": "peer-1", "request_id": "req-1"}, func(t *testing.T, r mcp.ComputeRequest) {}},
		{"report", map[string]any{"action": "report", "peer": "peer-1", "request_id": "req-1"}, func(t *testing.T, r mcp.ComputeRequest) {}},
		{"run", map[string]any{"action": "run", "peer": "auto", "profile": "cpu-small", "out_dir": "/tmp/out", "max_wait_sec": 15}, func(t *testing.T, r mcp.ComputeRequest) {
			if r.MaxWait != 15*time.Second || r.OutDir != "/tmp/out" {
				t.Fatalf("unexpected run req: %+v", r)
			}
		}},
		{"fetch", map[string]any{"action": "fetch", "peer": "peer-1", "request_id": "req-1", "out_dir": "/tmp/out"}, func(t *testing.T, r mcp.ComputeRequest) {
			if r.RequestID != "req-1" || r.OutDir != "/tmp/out" {
				t.Fatalf("unexpected fetch req: %+v", r)
			}
		}},
	}

	for _, tc := range cases {
		t.Run(tc.action, func(t *testing.T) {
			res := exec.Execute(ctx, "nex_compute", tc.args)
			if res.IsError {
				t.Fatalf("%s returned error: %+v", tc.action, res.Content)
			}
			last := stub.lastCall()
			if last.ConfigPath != cfgPath || last.Action != tc.action {
				t.Fatalf("last req = %+v, want ConfigPath=%q Action=%q", last, cfgPath, tc.action)
			}
			if tc.action != "run" && last.MaxWait != 60*time.Second {
				t.Fatalf("default MaxWait = %s, want 60s", last.MaxWait)
			}
			tc.check(t, last)
		})
	}
}
