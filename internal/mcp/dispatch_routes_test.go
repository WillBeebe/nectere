package mcp

import (
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type routeTestRemoteBridge struct {
	mu       sync.Mutex
	listReqs []swarm.RemoteSwarmListRequest
	initReqs []swarm.RemoteSwarmInitRequest
	rpcReqs  []swarm.RemoteSwarmRPCRequest
}

func (b *routeTestRemoteBridge) ListRemoteSwarms(_ context.Context, peer string, req swarm.RemoteSwarmListRequest) (swarm.RemoteSwarmListResult, error) {
	b.mu.Lock()
	b.listReqs = append(b.listReqs, req)
	b.mu.Unlock()
	return swarm.RemoteSwarmListResult{
		Swarms:   []swarm.SwarmSummary{{SwarmID: "swm-remote-list-1", Title: "Remote List", Status: swarm.SwarmStatusActive}},
		HostKind: "codex",
		Peer:     peer,
		ListedAt: time.Now().UTC(),
	}, nil
}

func (b *routeTestRemoteBridge) InitRemoteSwarm(_ context.Context, _ string, req swarm.RemoteSwarmInitRequest) (swarm.RemoteSwarmInitResult, error) {
	b.mu.Lock()
	b.initReqs = append(b.initReqs, req)
	n := len(b.initReqs)
	b.mu.Unlock()
	sid := "swm-remote-init-" + strconv.Itoa(n)
	return swarm.RemoteSwarmInitResult{
		SwarmID:       sid,
		CoordinatorID: "conv-rem-coord-" + sid,
		SessionToken:  "nst1.route-test." + sid,
		HostKind:      "codex",
		Summary: &swarm.SwarmSummary{
			SwarmID: sid,
			Title:   req.InitRequest.Title,
			Status:  swarm.SwarmStatusActive,
		},
	}, nil
}

func (b *routeTestRemoteBridge) JoinRemoteSwarm(_ context.Context, _ string, req swarm.JoinExternalMemberRequest) (swarm.JoinExternalMemberResult, error) {
	return swarm.JoinExternalMemberResult{
		SwarmID:      req.SwarmID,
		PublicID:     "pub-route-test",
		ConvID:       nonEmpty(req.RemoteConvID, "conv-remote-join"),
		SessionToken: "nst1.route-join",
		HostKind:     req.HostKind,
		JoinedAt:     time.Now().UTC(),
		Member: &swarm.MemberRecord{
			Name:     req.MemberName,
			Role:     req.Role,
			HostKind: req.HostKind,
		},
	}, nil
}

func (b *routeTestRemoteBridge) CallRemoteSwarmRPC(_ context.Context, peer string, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	b.mu.Lock()
	b.rpcReqs = append(b.rpcReqs, req)
	b.mu.Unlock()
	payload, _ := json.Marshal(map[string]any{
		"proxied":  true,
		"peer":     peer,
		"swarm_id": req.SwarmID,
		"method":   req.Method,
	})
	return swarm.RemoteSwarmRPCResult{
		SwarmID: req.SwarmID,
		Method:  req.Method,
		OK:      true,
		Result:  payload,
	}, nil
}

func (b *routeTestRemoteBridge) WakeRemoteMember(_ context.Context, _ string, _ swarm.MemberWakeNotification) error {
	return nil
}

func (b *routeTestRemoteBridge) rpcCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.rpcReqs)
}

func (b *routeTestRemoteBridge) lastRPC() swarm.RemoteSwarmRPCRequest {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.rpcReqs) == 0 {
		return swarm.RemoteSwarmRPCRequest{}
	}
	return b.rpcReqs[len(b.rpcReqs)-1]
}

// inspectExecutorDispatchRoutes parses executor.go and returns the separate
// pre-manager verify route and all primary switch case routes in (*Executor).dispatch.
func inspectExecutorDispatchRoutes(t *testing.T) (preManagerTool string, switchCases []string) {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	thisFile := filepath.Join(wd, "_")
	execPath := filepath.Join(filepath.Dir(thisFile), "executor.go")
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, execPath, nil, 0)
	if err != nil {
		t.Fatalf("parse executor.go: %v", err)
	}

	var dispatchFn *ast.FuncDecl
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil || fn.Name == nil || fn.Name.Name != "dispatch" {
			continue
		}
		dispatchFn = fn
		break
	}
	if dispatchFn == nil || dispatchFn.Body == nil {
		t.Fatal("(*Executor).dispatch not found in executor.go")
	}

	swarmsNilIdx := -1
	verifyIfIdx := -1
	var primarySwitch *ast.SwitchStmt
	for idx, stmt := range dispatchFn.Body.List {
		switch s := stmt.(type) {
		case *ast.IfStmt:
			if bin, ok := s.Cond.(*ast.BinaryExpr); ok && bin.Op == token.EQL {
				if id, ok := bin.X.(*ast.Ident); ok && id.Name == "name" {
					if lit, ok := bin.Y.(*ast.BasicLit); ok && lit.Kind == token.STRING {
						if unq, err := strconv.Unquote(lit.Value); err == nil {
							preManagerTool = unq
							verifyIfIdx = idx
						}
					}
				}
				if sel, ok := bin.X.(*ast.SelectorExpr); ok && sel.Sel.Name == "Swarms" {
					if id, ok := bin.Y.(*ast.Ident); ok && id.Name == "nil" {
						swarmsNilIdx = idx
					}
				}
			}
		case *ast.SwitchStmt:
			if id, ok := s.Tag.(*ast.Ident); ok && id.Name == "name" {
				// The primary routing switch is the final switch on name in dispatch.
				primarySwitch = s
			}
		}
	}

	if verifyIfIdx < 0 || swarmsNilIdx < 0 || verifyIfIdx >= swarmsNilIdx {
		t.Fatalf("expected separate pre-manager verify check before e.Swarms == nil (verifyIdx=%d, swarmsNilIdx=%d)", verifyIfIdx, swarmsNilIdx)
	}
	if primarySwitch == nil || primarySwitch.Body == nil {
		t.Fatal("primary switch name not found in (*Executor).dispatch")
	}

	seen := make(map[string]bool)
	for _, stmt := range primarySwitch.Body.List {
		cc, ok := stmt.(*ast.CaseClause)
		if !ok || len(cc.List) == 0 {
			continue
		}
		for _, expr := range cc.List {
			lit, ok := expr.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				t.Fatalf("non-string case expression in dispatch switch: %T", expr)
			}
			val, err := strconv.Unquote(lit.Value)
			if err != nil {
				t.Fatalf("unquote case %s: %v", lit.Value, err)
			}
			if seen[val] {
				t.Fatalf("duplicate dispatch case %q", val)
			}
			seen[val] = true
			switchCases = append(switchCases, val)
		}
	}
	return preManagerTool, switchCases
}

func TestDispatchRoutes_MatchToolDefinitionsAndDashboardBoundary(t *testing.T) {
	preManagerTool, switchCases := inspectExecutorDispatchRoutes(t)
	if preManagerTool != "nex_verify_run" {
		t.Fatalf("pre-manager separate route = %q, want %q", preManagerTool, "nex_verify_run")
	}
	if len(switchCases) != 37 {
		t.Fatalf("primary dispatch switch has %d cases, want 37", len(switchCases))
	}

	routed := append([]string{preManagerTool}, switchCases...)
	slices.Sort(routed)

	defs := ToolDefinitions()
	defined := make([]string, 0, len(defs))
	for _, d := range defs {
		defined = append(defined, d.Name)
	}
	slices.Sort(defined)

	if !reflect.DeepEqual(routed, defined) {
		t.Fatalf("dispatch routes mismatch ToolDefinitions:\nrouted:  %v\ndefined: %v", routed, defined)
	}
	if slices.Contains(defined, DashboardLinkTool) {
		t.Fatalf("%s must not appear in ToolDefinitions()", DashboardLinkTool)
	}

	appDefs := AppToolDefinitions()
	if len(appDefs) != len(defs)+1 {
		t.Fatalf("AppToolDefinitions() len = %d, want %d", len(appDefs), len(defs)+1)
	}
	var dashDef *ToolDef
	for i := range appDefs {
		if appDefs[i].Name == DashboardLinkTool {
			dashDef = &appDefs[i]
			break
		}
	}
	if dashDef == nil {
		t.Fatalf("AppToolDefinitions() missing %s", DashboardLinkTool)
	}
	uiMeta, _ := dashDef.Meta["ui"].(map[string]any)
	vis, _ := uiMeta["visibility"].([]string)
	if !slices.Equal(vis, []string{"app"}) {
		t.Fatalf("%s _meta.ui.visibility = %v, want [app]", DashboardLinkTool, vis)
	}
}

func TestDispatchRoutes_EveryToolDefinitionIsRouted(t *testing.T) {
	ls := &tkMCPStubLS{
		models: []lsclient.ModelInfo{
			{Label: "Test Model", ModelEnum: "MODEL_TEST", QuotaKnown: true, QuotaPct: 100},
		},
	}
	h := newMCPTestHarnessWithLS(t, ls, true)
	coord := "conv-routes-coord"
	sid := h.init(t, coord, "Route Coverage", "Verify every ToolDefinition routes cleanly", nil).SwarmID

	perToolArgs := map[string]map[string]any{
		"nex_swarm_init":       {"title": "Second", "goal_purpose": "check route"},
		"nex_swarm_status":     {"swarm_id": sid},
		"nex_worker_spawn":     {"swarm_id": sid, "name": "w1", "role": "worker"},
		"nex_worker_manage":    {"action": "models"},
		"nex_task_create":      {"swarm_id": sid, "name": "t1", "purpose": "p1"},
		"nex_task_claim":       {"swarm_id": sid, "task_name": "t1"},
		"nex_work_report":      {"swarm_id": sid, "task_name": "t1", "content": "done"},
		"nex_witness_review":   {"swarm_id": sid, "task_name": "t1", "dissent": false},
		"nex_task_resolve":     {"swarm_id": sid, "task_name": "t1", "outcome": "accept"},
		"nex_task_mutate":      {"swarm_id": sid, "action": "hold", "task_name": "t1"},
		"nex_accord_open":      {"swarm_id": sid, "gate_id": "g1", "purpose": "decide"},
		"nex_accord_propose":   {"swarm_id": sid, "gate_id": "g1", "id": "opt1", "title": "Option 1"},
		"nex_accord_vote":      {"swarm_id": sid, "gate_id": "g1", "option_id": "opt1"},
		"nex_accord_resolve":   {"swarm_id": sid, "gate_id": "g1"},
		"nex_accord_attest":    {"swarm_id": sid, "gate_id": "g1", "task_name": "t1"},
		"nex_codex":            {"swarm_id": sid, "action": "status"},
		"nex_fari":             {"swarm_id": sid, "action": "inbox"},
		"nex_board_post":       {"swarm_id": sid, "text": "hello board"},
		"nex_board_read":       {"swarm_id": sid},
		"nex_artifact_read":    {"swarm_id": sid, "task_name": "t1"},
		"nex_wait":             {"swarm_id": sid},
		"nex_blackboard_put":   {"swarm_id": sid, "title": "note", "body": "body"},
		"nex_blackboard_query": {"swarm_id": sid},
		"nex_accord_promote":   {"swarm_id": sid, "source_gate_id": "g1", "gate_id": "g2"},
		"nex_workspace":        {"action": "status"},
		"nex_scriptum":         {"swarm_id": sid, "task_name": "t1", "action": "read"},
		"nex_proof_export":     {"swarm_id": sid},
		"nex_external_effect":  {"swarm_id": sid, "action": "list"},
		"nex_federation_peers": {},
		"nex_budget_transfer":  {"swarm_id": sid, "action": "status"},
		"nex_steer":            {"swarm_id": sid, "action": "list"},
		"nex_verify_run":       {"argv": []string{"true"}},
		"nex_swarm_join":       {"action": "list"},
		"nex_decision_eval":    {"swarm_id": sid},
		"nex_compute":          {"action": "paired"},
		"nex_tool_discover":    {"query": "swarm status"},
		"nex_inbox":            {"action": "list"},
		"nex_continuity":       {"action": "handoffs"},
	}

	for _, def := range ToolDefinitions() {
		def := def
		t.Run(def.Name, func(t *testing.T) {
			args, ok := perToolArgs[def.Name]
			if !ok {
				t.Fatalf("test table missing tool %q from ToolDefinitions()", def.Name)
			}
			res := h.call(coord, def.Name, args)
			txt := firstTextBlock(res.Content)
			if strings.Contains(txt, "unknown nectere MCP tool") {
				t.Fatalf("%s fell through to unknown tool error: %s", def.Name, txt)
			}
		})
	}
}

func TestDispatchRoutes_SeparateVerifyAndNilSwarmManager(t *testing.T) {
	tok := "mcp-route-nil-swarms-32-bytes!!!"
	exec := &Executor{Token: tok}
	call := func(tool string, args map[string]any) CallResult {
		cp := mergeArgs(args, map[string]any{
			CallerConvField: "conv-nil",
			CallerStepField: 1,
			CallerSigField:  SignCaller(tok, "conv-nil", 1, tool),
		})
		return exec.Execute(context.Background(), tool, cp)
	}

	cases := []struct {
		name    string
		tool    string
		args    map[string]any
		wantSub string
	}{
		{
			name:    "verify_run_skips_swarm_manager_check",
			tool:    "nex_verify_run",
			args:    map[string]any{"argv": []string{"true"}},
			wantSub: "build broker unavailable",
		},
		{
			name:    "swarm_status_requires_swarm_manager",
			tool:    "nex_swarm_status",
			args:    map[string]any{"swarm_id": "swm-none"},
			wantSub: "swarm manager unavailable",
		},
		{
			name:    "dashboard_link_requires_swarm_manager_or_unknown",
			tool:    DashboardLinkTool,
			args:    map[string]any{},
			wantSub: "swarm manager unavailable",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := call(tc.tool, tc.args)
			txt := firstTextBlock(res.Content)
			if !res.IsError || !strings.Contains(txt, tc.wantSub) {
				t.Fatalf("%s: got IsError=%t text=%q, want substring %q", tc.tool, res.IsError, txt, tc.wantSub)
			}
		})
	}
}

func TestDispatchRoutes_UnknownToolsDashboardAndCallerHandling(t *testing.T) {
	ls := &tkMCPStubLS{
		models: []lsclient.ModelInfo{{Label: "Model A", ModelEnum: "MODEL_A"}},
	}
	h := newMCPTestHarnessWithLS(t, ls, true)
	coord := "conv-auth-routes"
	sid := h.init(t, coord, "Unknown Tool Check", "Verify unknown and dashboard tools", nil).SwarmID

	unknownCases := []struct {
		name    string
		tool    string
		wantSub string
	}{
		{"bare_unknown", "nex_does_not_exist", `unknown nectere MCP tool "nex_does_not_exist"`},
		{"prefixed_unknown", "mcp_nectere_nectere_nex_does_not_exist", `unknown nectere MCP tool "nex_does_not_exist"`},
		{"dashboard_link_handled_outside_executor", DashboardLinkTool, `unknown nectere MCP tool "nex_dashboard_link"`},
	}
	for _, tc := range unknownCases {
		t.Run(tc.name, func(t *testing.T) {
			h.assertErr(t, coord, tc.tool, map[string]any{"swarm_id": sid}, tc.wantSub)
		})
	}

	t.Run("dashboard_url_for_tool", func(t *testing.T) {
		sidecarCtx := WithSidecarTokenAuth(context.Background())
		baseExec := &Executor{DashboardBaseURL: "http://127.0.0.1:18080/", Host: "codex"}
		agyExec := &Executor{DashboardBaseURL: "http://127.0.0.1:18080", Host: harness.HostAntigravity}

		urlCases := []struct {
			name    string
			exec    *Executor
			ctx     context.Context
			execTok bool
			tool    string
			swarmID string
			wantURL string
		}{
			{"init_with_swarm", baseExec, sidecarCtx, false, "nex_swarm_init", "swm-1", "http://127.0.0.1:18080/?swarm=swm-1"},
			{"proof_export_with_swarm", baseExec, sidecarCtx, false, "nex_proof_export", "swm-1", "http://127.0.0.1:18080/?swarm=swm-1&subtab=proofs"},
			{"federation_peers", baseExec, sidecarCtx, false, "nex_federation_peers", "", "http://127.0.0.1:18080/"},
			{"other_tool_empty", baseExec, sidecarCtx, false, "nex_swarm_status", "swm-1", ""},
			{"exec_token_suppressed", baseExec, sidecarCtx, true, "nex_swarm_init", "swm-1", ""},
			{"no_sidecar_auth_suppressed", baseExec, context.Background(), false, "nex_swarm_init", "swm-1", ""},
			{"antigravity_host_suppressed", agyExec, sidecarCtx, false, "nex_swarm_init", "swm-1", ""},
		}
		for _, uc := range urlCases {
			t.Run(uc.name, func(t *testing.T) {
				got := uc.exec.dashboardURLForTool(uc.ctx, uc.execTok, uc.tool, uc.swarmID)
				if got != uc.wantURL {
					t.Fatalf("dashboardURLForTool(%s) = %q, want %q", uc.tool, got, uc.wantURL)
				}
			})
		}
	})

	t.Run("unverified_caller_gating", func(t *testing.T) {
		res := h.Exec.Execute(context.Background(), "nex_federation_peers", nil)
		if res.IsError {
			t.Fatalf("unverified nex_federation_peers should succeed, got %+v", res)
		}
		res = h.Exec.Execute(context.Background(), "nex_worker_manage", map[string]any{"action": "models"})
		if res.IsError {
			t.Fatalf("unverified nex_worker_manage(models) should succeed, got %+v", res)
		}
		res = h.Exec.Execute(context.Background(), "nex_worker_manage", map[string]any{"action": "kill", "name": "w1"})
		if !res.IsError || !strings.Contains(firstTextBlock(res.Content), "unverified caller identity") {
			t.Fatalf("unverified nex_worker_manage(kill) expected unverified caller error, got %+v", res)
		}
		res = h.Exec.Execute(context.Background(), "nex_task_create", map[string]any{"name": "t1", "purpose": "p1"})
		if !res.IsError || !strings.Contains(firstTextBlock(res.Content), "unverified caller identity") {
			t.Fatalf("unverified nex_task_create expected unverified caller error, got %+v", res)
		}
	})
}

func TestDispatchRoutes_BatchCallsMissingContextAndNormalizationOrder(t *testing.T) {
	ls := &tkMCPStubLS{
		models: []lsclient.ModelInfo{{Label: "Model A", ModelEnum: "MODEL_A"}},
	}
	h := newMCPTestHarnessWithLS(t, ls, true)
	coord := "conv-batch-coord"

	t.Run("missing_swarm_context", func(t *testing.T) {
		missingCases := []struct {
			tool string
			args map[string]any
		}{
			{"nex_swarm_status", map[string]any{}},
			{"nex_task_create", map[string]any{"name": "t1", "purpose": "p1"}},
			{"nex_board_read", map[string]any{}},
			{"nex_accord_open", map[string]any{"gate_id": "g1", "purpose": "p"}},
			{"nex_task_claim", map[string]any{"claims": []map[string]any{{"swarm_id": "swm-missing", "task_name": "t1"}}}},
			{"nex_witness_review", map[string]any{"reviews": []map[string]any{{"swarm_id": "swm-missing", "task_name": "t1", "dissent": false}}}},
		}
		for _, mc := range missingCases {
			t.Run(mc.tool, func(t *testing.T) {
				res := h.call(coord, mc.tool, mc.args)
				txt := firstTextBlock(res.Content)
				if !res.IsError {
					t.Fatalf("%s without swarm expected error, got %+v", mc.tool, res)
				}
				if strings.Contains(txt, "unknown nectere MCP tool") {
					t.Fatalf("%s returned unknown tool error instead of missing-swarm error: %s", mc.tool, txt)
				}
			})
		}
	})

	sid := h.init(t, coord, "Batch Swarm", "Test batch calls and normalization order", nil).SwarmID

	t.Run("batch_task_create_and_artifact_read", func(t *testing.T) {
		res := h.mustCall(t, coord, "nex_task_create", map[string]any{
			"swarm_id": sid,
			"tasks": []map[string]any{
				{"name": "bt1", "purpose": "batch task 1"},
				{"name": "bt2", "purpose": "batch task 2"},
			},
		})
		assertHasText(t, "nex_task_create batch", firstTextBlock(res.Content), "Batch created **2** Nexum tasks")

		artRes := h.mustCall(t, coord, "nex_artifact_read", map[string]any{
			"swarm_id":   sid,
			"task_names": []string{"bt1", "bt2"},
		})
		assertHasText(t, "nex_artifact_read batch", firstTextBlock(artRes.Content), "Batch verified artifacts (2 requested)")
	})

	t.Run("worker_spawn_pin_conflict_validation", func(t *testing.T) {
		h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
			"swarm_id":         sid,
			"name":             "w-conflict",
			"model":            "MODEL_A",
			"strict_model_pin": true,
			"allow_spillover":  true,
		}, "mutually exclusive")
	})

	t.Run("normalization_runs_before_dispatch", func(t *testing.T) {
		res := h.mustCall(t, coord, "nex_board_post", map[string]any{
			"SwarmID": sid,
			"Message": "normalized board post",
		})
		assertHasText(t, "nex_board_post normalized", firstTextBlock(res.Content), "[normalized aliases:")

		h.assertErr(t, coord, "nex_witness_review", map[string]any{
			"swarm_id":  sid,
			"task_name": "bt1",
			"verdict":   "definitely_not_a_verdict",
		}, "unrecognized witness review verdict")
	})
}

func TestDispatchRoutes_LocalVsRemoteForwarding(t *testing.T) {
	h := newMCPTestHarness(t)
	rc := &routeTestRemoteBridge{}
	h.Mgr.SetRemoteControlBridge(rc)

	coord := "conv-local-vs-remote"
	localSID := h.init(t, coord, "Local Swarm", "Stays local", nil).SwarmID

	// Initialize a remote swarm via host_peer; this persists a remote attachment.
	remInit := h.mustCall(t, coord, "nex_swarm_init", map[string]any{
		"title":        "Remote Swarm",
		"goal_purpose": "Runs on peer",
		"host_peer":    "peer-alpha",
	})
	remMap, ok := remInit.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("remote nex_swarm_init structuredContent type = %T, want map[string]any", remInit.StructuredContent)
	}
	remoteSID, _ := remMap["swarm_id"].(string)
	if remoteSID == "" {
		t.Fatalf("remote nex_swarm_init missing swarm_id: %+v", remMap)
	}

	// Local swarm call stays local (zero remote RPC calls).
	h.mustCall(t, coord, "nex_swarm_status", map[string]any{"swarm_id": localSID})
	if got := rc.rpcCount(); got != 0 {
		t.Fatalf("local nex_swarm_status triggered %d remote RPC calls, want 0", got)
	}

	// Remote swarm call proxies through CallRemoteSwarmRPC with normalized args and stripped _caller_* fields.
	proxiedCases := []struct {
		name    string
		tool    string
		args    map[string]any
		wantKey string
		wantVal string
	}{
		{
			name:    "remote_status",
			tool:    "nex_swarm_status",
			args:    map[string]any{"SwarmID": remoteSID},
			wantKey: "swarm_id",
			wantVal: remoteSID,
		},
		{
			name:    "remote_board_post_normalized_before_forward",
			tool:    "nex_board_post",
			args:    map[string]any{"swarm_id": remoteSID, "message": "hello remote"},
			wantKey: "text",
			wantVal: "hello remote",
		},
		{
			name:    "remote_worker_spawn",
			tool:    "nex_worker_spawn",
			args:    map[string]any{"swarm_id": remoteSID, "name": "rw1", "role": "worker"},
			wantKey: "name",
			wantVal: "rw1",
		},
	}

	prevCount := 0
	for _, tc := range proxiedCases {
		t.Run(tc.name, func(t *testing.T) {
			res := h.mustCall(t, coord, tc.tool, tc.args)
			if got := rc.rpcCount(); got != prevCount+1 {
				t.Fatalf("%s: remote RPC count = %d, want %d", tc.tool, got, prevCount+1)
			}
			prevCount = rc.rpcCount()
			req := rc.lastRPC()
			if req.Method != tc.tool || req.SwarmID != remoteSID {
				t.Fatalf("%s: remote RPC req = {Method:%q SwarmID:%q}, want {%q %q}", tc.tool, req.Method, req.SwarmID, tc.tool, remoteSID)
			}
			var params map[string]any
			if err := json.Unmarshal(req.Params, &params); err != nil {
				t.Fatalf("unmarshal remote params: %v", err)
			}
			for k := range params {
				if strings.HasPrefix(k, "_caller_") {
					t.Fatalf("%s leaked internal caller key %q to remote RPC", tc.tool, k)
				}
			}
			if got, _ := params[tc.wantKey].(string); got != tc.wantVal {
				t.Fatalf("%s remote params[%q] = %q, want %q (all=%v)", tc.tool, tc.wantKey, got, tc.wantVal, params)
			}
			assertHasText(t, tc.tool, firstTextBlock(res.Content), remoteSID)
		})
	}

	// Normalization errors must fail BEFORE remote proxying.
	beforeErrCount := rc.rpcCount()
	h.assertErr(t, coord, "nex_witness_review", map[string]any{
		"swarm_id":  remoteSID,
		"task_name": "t1",
		"verdict":   "bogus_verdict",
	}, "unrecognized witness review verdict")
	if got := rc.rpcCount(); got != beforeErrCount {
		t.Fatalf("invalid normalized args still proxied to remote (%d -> %d)", beforeErrCount, got)
	}

	// Non-proxyable tools must never resolve a remote attachment even for a sole remote attachment.
	remoteOnlyConv := "conv-remote-only"
	store, err := h.Mgr.RemoteAttachmentStore()
	if err != nil {
		t.Fatalf("RemoteAttachmentStore: %v", err)
	}
	if err := store.Set(swarm.RemoteAttachment{
		LocalConvID:   remoteOnlyConv,
		SwarmID:       remoteSID,
		Peer:          "peer-alpha",
		RemoteSwarmID: remoteSID,
		MemberName:    swarm.RoleCoordinator,
		Role:          swarm.RoleCoordinator,
		SessionToken:  "nst1.sole-remote",
	}); err != nil {
		t.Fatalf("store.Set: %v", err)
	}
	nonProxyTools := []string{
		"nex_swarm_init",
		"nex_swarm_join",
		"nex_decision_eval",
		"nex_federation_peers",
		"nex_workspace",
		"nex_verify_run",
		"nex_compute",
		"nex_codex",
		"nex_fari",
		DashboardLinkTool,
	}
	for _, tool := range nonProxyTools {
		if _, attached := h.Exec.resolveRemoteAttachment(remoteOnlyConv, remoteSID, tool, "", "", ""); attached {
			t.Fatalf("resolveRemoteAttachment(%s) = true, want false (non-proxyable)", tool)
		}
	}

	// A sole remote attachment must not receive private arguments from Execute.
	beforePrivateRPC := rc.rpcCount()
	h.assertErr(t, remoteOnlyConv, "nex_codex", map[string]any{"swarm_id": remoteSID, "action": "put", "value": "private record"}, "")
	h.assertErr(t, remoteOnlyConv, "nex_workspace", map[string]any{"swarm_id": remoteSID, "action": "scriptum_open", "task_name": "draft", "backend": "codex"}, "")
	if rc.rpcCount() != beforePrivateRPC {
		t.Fatal("private arguments reached OpSwarmRPC")
	}

	// Live Execute of nex_compute with an attached remote swarm_id must stay local and never invoke OpSwarmRPC.
	beforeComputeRPC := rc.rpcCount()
	compRes := h.call(remoteOnlyConv, "nex_compute", map[string]any{"swarm_id": remoteSID, "action": "paired"})
	if got := rc.rpcCount(); got != beforeComputeRPC {
		t.Fatalf("nex_compute on attached remote swarm triggered OpSwarmRPC (%d -> %d)", beforeComputeRPC, got)
	}
	if !compRes.IsError || !strings.Contains(firstTextBlock(compRes.Content), computeUnconfiguredMsg) {
		t.Fatalf("expected local unconfigured error for nex_compute, got %+v", compRes)
	}
}
