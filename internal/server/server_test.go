package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type stubLS struct{}

func (stubLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{Label: "Gemini 4 Neon (XHigh)", ModelEnum: "MODEL_TEST_NEON_XHIGH"},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH"},
	}, nil
}
func (stubLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_HIGH", Label: q}, nil
}
func (stubLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "conv-1", nil
}
func (stubLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error { return nil }
func (stubLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, nil
}
func (stubLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (stubLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{CascadeID: cid, LastReply: `{"verdict":"ACCEPT","assessment":"ok"}`}, nil
}
func (stubLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (stubLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (stubLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }
func (stubLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	switch cid {
	case "conv-coord-99":
		return &lsclient.TokenUsage{InputTokens: 12000, CacheReadTokens: 8000, OutputTokens: 1500, ModelCalls: 3}, nil
	case "conv-sub-1":
		return &lsclient.TokenUsage{InputTokens: 4000, CacheReadTokens: 2500, OutputTokens: 600, ModelCalls: 2}, nil
	default:
		return &lsclient.TokenUsage{InputTokens: 2000, CacheReadTokens: 1000, OutputTokens: 300, ModelCalls: 1}, nil
	}
}

func TestServer_AuthAndAPIRoutes(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(pluginRoot, "pipelines"), 0o700)
	_ = os.WriteFile(filepath.Join(pluginRoot, "pipelines", "demo.yaml"), []byte(`
version: 1
name: demo
nodes:
  - id: n1
    prompt: "hello"
`), 0o600)

	mgr, err := engine.NewManager(stubLS{}, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      "secret-tok",
		LS:         stubLS{},
		Manager:    mgr,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Unauthenticated static assets succeed and serve the Nectere UI.
	resp, err := http.Get(ts.URL + "/")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET / got %v err=%v", resp, err)
	}
	indexBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(indexBody), "<title>Nectere</title>") {
		t.Fatalf("GET / missing Nectere title")
	}

	// Unauthenticated API must fail closed (401).
	resp, err = http.Get(ts.URL + "/api/health")
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %v err=%v", resp, err)
	}
	resp.Body.Close()

	// Authenticated API succeeds.
	req, _ := http.NewRequest("GET", ts.URL+"/api/pipelines", nil)
	req.Header.Set("X-Sidecar-Token", "secret-tok")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/pipelines got %v err=%v", resp, err)
	}
	var plist struct {
		Pipelines []PipelineSummary `json:"pipelines"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&plist)
	resp.Body.Close()
	if len(plist.Pipelines) != 1 || plist.Pipelines[0].ID != "demo" {
		t.Fatalf("unexpected pipelines: %+v", plist.Pipelines)
	}

	// Start run via POST /api/runs
	body, _ := json.Marshal(map[string]any{"pipeline_id": "demo"})
	req, _ = http.NewRequest("POST", ts.URL+"/api/runs", bytes.NewReader(body))
	req.Header.Set("X-Sidecar-Token", "secret-tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/runs got %v err=%v", resp, err)
	}
	resp.Body.Close()
	mgr.WaitAll()
}

func TestServer_SwarmMCPAndHookEndpoints(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	token := "sidecar-tok-123"

	mgr, err := engine.NewManager(stubLS{}, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	swarmMgr, err := swarm.NewManager(stubLS{}, dataDir, dataDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      token,
		LS:         stubLS{},
		Manager:    mgr,
		Swarms:     swarmMgr,
		MCP:        &mcp.Executor{Swarms: swarmMgr, LS: stubLS{}, Token: token},
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	doJSON := func(method, path string, body any) (int, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, ts.URL+path, rdr)
		req.Header.Set("X-Sidecar-Token", token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, out
	}

	// 1. Unauthenticated /api/swarms and POST /api/mcp/call fail closed (401).
	if resp, err := http.Get(ts.URL + "/api/swarms"); err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauth GET /api/swarms, got %v err=%v", resp, err)
	} else {
		resp.Body.Close()
	}
	if resp, err := http.Post(ts.URL+"/api/mcp/call", "application/json", strings.NewReader(`{}`)); err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauth POST /api/mcp/call, got %v err=%v", resp, err)
	} else {
		resp.Body.Close()
	}

	// 2. Unsigned MCP call must be rejected by HMAC anti-spoofing.
	code, out := doJSON("POST", "/api/mcp/call", map[string]any{
		"name":      "nex_swarm_init",
		"arguments": map[string]any{"title": "Spoof", "goal": "No sig"},
	})
	if code != http.StatusOK || !strings.Contains(string(out), `"isError":true`) {
		t.Fatalf("expected MCP error for unsigned call, got code=%d body=%s", code, out)
	}

	// 3. HMAC-signed nex_swarm_init via /api/mcp/call succeeds.
	coordConv := "conv-coord-99"
	sig := mcp.SignCaller(token, coordConv, 1, "nex_swarm_init")
	code, out = doJSON("POST", "/api/mcp/call", map[string]any{
		"name": "nex_swarm_init",
		"arguments": map[string]any{
			"title":            "API Swarm",
			"goal":             "Verify REST + MCP + Hooks",
			"_caller_conv_id":  coordConv,
			"_caller_step_idx": 1,
			"_caller_sig":      sig,
		},
	})
	if code != http.StatusOK || strings.Contains(string(out), `"isError":true`) {
		t.Fatalf("signed nex_swarm_init failed: code=%d body=%s", code, out)
	}

	// 4. Lookup swarm by conversation ID.
	code, out = doJSON("GET", "/api/conversations/"+coordConv+"/swarm", nil)
	if code != http.StatusOK {
		t.Fatalf("GET by-conversation got %d: %s", code, out)
	}
	var byConv struct {
		Member string              `json:"member"`
		Swarm  swarm.SwarmSnapshot `json:"swarm"`
	}
	if err := json.Unmarshal(out, &byConv); err != nil {
		t.Fatal(err)
	}
	if byConv.Member != "coordinator" || byConv.Swarm.Title != "API Swarm" {
		t.Fatalf("unexpected by-conversation payload: %+v", byConv)
	}
	sid := byConv.Swarm.SwarmID

	// 5. Board read (verifying non-breaking metadata alongside entries & head_seq), health stats, session-start hook, and offline verify.
	code, out = doJSON("GET", "/api/swarms/"+sid+"/board?tail=true&limit=10", nil)
	if code != http.StatusOK {
		t.Fatalf("GET board failed: %d %s", code, out)
	}
	var boardResp swarm.BoardWindowResult
	if err := json.Unmarshal(out, &boardResp); err != nil {
		t.Fatalf("unmarshal GET board failed: %v body=%s", err, out)
	}
	if boardResp.HeadSeq == 0 || len(boardResp.Entries) == 0 || boardResp.Mode != "tail" || !boardResp.TailRequested || boardResp.TotalMatching != len(boardResp.Entries) || boardResp.Truncated || boardResp.HasMore || boardResp.CursorAdvanced {
		t.Fatalf("unexpected GET board metadata: %+v raw=%s", boardResp, out)
	}
	for _, key := range []string{`"entries"`, `"head_seq"`, `"mode"`, `"tail_requested"`, `"total_matching"`, `"truncated"`, `"has_more"`, `"omitted_count"`, `"omitted_before_seq"`, `"next_since_seq"`, `"cursor_advanced"`} {
		if !strings.Contains(string(out), key) {
			t.Fatalf("GET board JSON missing key %s: %s", key, out)
		}
	}

	code, out = doJSON("GET", "/api/health", nil)
	if code != http.StatusOK || !strings.Contains(string(out), `"active_swarms":1`) {
		t.Fatalf("GET health missing active_swarms=1: %d %s", code, out)
	}

	code, out = doJSON("POST", "/api/hooks/session-start", map[string]any{"conversationId": coordConv})
	var hookResp struct {
		InjectSteps []struct {
			SystemMessage struct {
				SystemMessage string `json:"systemMessage"`
			} `json:"systemMessage"`
		} `json:"injectSteps"`
	}
	if code != http.StatusOK || json.Unmarshal(out, &hookResp) != nil || len(hookResp.InjectSteps) != 1 || !strings.Contains(hookResp.InjectSteps[0].SystemMessage.SystemMessage, "<nectere_member") {
		t.Fatalf("session-start hook failed: %d %s", code, out)
	}

	code, out = doJSON("POST", "/api/swarms/"+sid+"/verify", map[string]any{"raw": true})
	if code != http.StatusOK || !strings.Contains(string(out), `"all_verified":true`) {
		t.Fatalf("verify failed: %d %s", code, out)
	}

	// 5.5 Token usage aggregation rolls up swarm conversations cleanly.
	code, out = doJSON("GET", "/api/swarms/"+sid+"/usage", nil)
	if code != http.StatusOK {
		t.Fatalf("GET swarm usage failed: %d %s", code, out)
	}
	var uRep UsageReport
	if err := json.Unmarshal(out, &uRep); err != nil {
		t.Fatal(err)
	}
	if uRep.Total.InputTokens != 12000 || uRep.Total.CacheReadTokens != 8000 || uRep.Total.OutputTokens != 1500 || uRep.Conversations != 1 {
		t.Fatalf("unexpected swarm usage report: %+v", uRep)
	}

	// 6. Finish swarm via REST.
	code, out = doJSON("POST", "/api/swarms/"+sid+"/finish", map[string]any{"status": "completed"})
	if code != http.StatusOK || !strings.Contains(string(out), `"status":"completed"`) {
		t.Fatalf("finish failed: %d %s", code, out)
	}
}

func TestServer_EmbeddedUIDistilledContracts(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	mgr, err := engine.NewManager(stubLS{}, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      "tok",
		LS:         stubLS{},
		Manager:    mgr,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	fetchAsset := func(path string) string {
		t.Helper()
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d", path, resp.StatusCode)
		}
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}

	indexHTML := fetchAsset("/")
	stylesCSS := fetchAsset("/styles.css")
	appJS := fetchAsset("/app.js")

	// Core landmarks, simplified 2-tab + 4-subtab IA, and accessibility hooks.
	for _, want := range []string{
		"<title>Nectere</title>",
		`role="tablist"`,
		`role="tab"`,
		`data-tab="swarm"`,
		`data-tab="run"`,
		`data-subtab="overview"`,
		`data-subtab="board"`,
		`data-subtab="members"`,
		`data-subtab="proofs"`,
		`id="freshness-btn"`,
		`id="swarm-loading"`,
		`id="swarm-blockers"`,
		`id="swarm-title"`,
		`id="btn-swarm-switcher"`,
		`id="pipeline-pills"`,
		`id="dag-launcher"`,
		`id="confirm-dialog"`,
		`id="graph-live-region"`,
		`id="toast-region"`,
	} {
		if !strings.Contains(indexHTML, want) {
			t.Errorf("index.html missing %q", want)
		}
	}
	for _, removed := range []string{
		`data-tab="compose"`,
		`data-tab="history"`,
		`data-subtab="graph"`,
		`class="brand-title"`,
		`id="btn-swarm-verify-primary"`,
		`id="menu-swarm-verify"`,
		`id="btn-follow-chat"`,
		`id="btn-dag-clear-run"`,
		`id="menu-dag-new-run"`,
		`id="dag-composer-view"`,
		`id="board-filter-author"`,
		`id="board-include-system"`,
		`id="mem-filter-role"`,
		`id="proofs-include-raw"`,
		`id="board-autofollow"`,
		`id="swarm-select"`,
		`id="pipeline-select"`,
	} {
		if strings.Contains(indexHTML, removed) {
			t.Errorf("index.html should not contain removed clutter %q", removed)
		}
	}

	// Strict >= 12px type floor, modern root tokens only (no --vscode-*), focus visibility, and calm motion.
	for _, want := range []string{
		"--text-xs: 12px;",
		"--text-lg:",
		"tabular-nums",
		":focus-visible",
		"prefers-reduced-motion",
		"color-mix(",
		".workspace-split",
		".g-dock",
		".dock-stack-layer",
		".dock-drawer-bg",
		".node-token",
		".g-node.is-dense",
		".node-model-pill",
		".node-model-bg",
		".node-wit-pip",
		".node-footer-line",
		".node-footer-gen.is-retry",
		".dock-chevron",
		".dock-task.is-dense",
	} {
		if !strings.Contains(stylesCSS, want) {
			t.Errorf("styles.css missing %q", want)
		}
	}
	if strings.Contains(stylesCSS, "--vscode-") {
		t.Errorf("styles.css must not reference legacy --vscode-* tokens")
	}
	fontRe := regexp.MustCompile(`font-size:\s*([0-9]+(?:\.[0-9]+)?)px`)
	for _, m := range fontRe.FindAllStringSubmatch(stylesCSS, -1) {
		sz, err := strconv.ParseFloat(m[1], 64)
		if err == nil && sz < 12.0 {
			t.Errorf("styles.css has sub-12px font-size: %s", m[0])
		}
	}
	if strings.Contains(fetchAsset("/preload.js"), "host-keybindings-change") == false {
		t.Errorf("preload.js missing synced host-keybindings-change listener")
	}

	// No native alert/confirm/prompt dialogs, modular concatenated bundle, retained-mode graph, and host bridge helpers.
	for _, forbidden := range []string{"alert(", "confirm(", "prompt("} {
		if strings.Contains(appJS, forbidden) {
			t.Errorf("app.js must not call native %q", forbidden)
		}
	}
	for _, mod := range appJSModules {
		marker := "/* --- " + filepath.Base(mod) + " --- */"
		if !strings.Contains(appJS, marker) {
			t.Errorf("app.js missing module %q", mod)
		}
	}
	for _, want := range []string{
		"r.dissent",
		"r.assessment",
		"data-hop-conv",
		"parseAttentionQuestions",
		"__ANTIGRAVITY_SIDECAR_SEARCH__",
		"requestCredentialRefresh",
		"createGraphController",
		"clusterGraph",
		"renderTokenPopover",
		"waiting_gate",
		"redactPaths",
		"pagehide",
		"beforeunload",
		"pageshow",
		"BroadcastChannel",
		"refreshSeq",
		"abortInFlight",
		"fastSwitch",
		"MAX_BG_CONCURRENT",
		"evicted",
		"recycle",
		"data-dock-toggle",
		"data-folded-toggle",
		"buildDockFromChildIds",
		"buildUsageIndex",
		"onToggleSubSwarm",
		"onToggleFoldedDone",
		"node-token",
		"compactModelTag",
		"buildWitnessPips",
		"witnessPips",
		"populateWitnessPips",
		"is-dense",
		"node-model-pill",
		"node-footer-line",
		"dock-chevron",
	} {
		if !strings.Contains(appJS, want) {
			t.Errorf("app.js missing %q", want)
		}
	}
}

type subagentUsageLS struct {
	stubLS
}

func (subagentUsageLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{
		"conv-1":     {CascadeID: "conv-1"},
		"conv-sub-1": {CascadeID: "conv-sub-1", ParentConversationID: "conv-1", RootConversationID: "conv-1"},
	}, nil
}

func TestServer_RunUsageSubagentRollupAndDedupe(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(pluginRoot, "pipelines"), 0o700)
	_ = os.WriteFile(filepath.Join(pluginRoot, "pipelines", "cont.yaml"), []byte(`
version: 1
name: cont
nodes:
  - id: n1
    name: Research
    prompt: "step 1"
  - id: n2
    name: Synthesize
    depends_on: [n1]
    session_mode: continue_session
    session_from: n1
    prompt: "step 2"
`), 0o600)

	mgr, err := engine.NewManager(subagentUsageLS{}, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      "tok",
		LS:         subagentUsageLS{},
		Manager:    mgr,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	body, _ := json.Marshal(map[string]any{"pipeline_id": "cont"})
	req, _ := http.NewRequest("POST", ts.URL+"/api/runs", bytes.NewReader(body))
	req.Header.Set("X-Sidecar-Token", "tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/runs got %v err=%v", resp, err)
	}
	var started struct {
		Run struct {
			RunID string `json:"run_id"`
		} `json:"run"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&started)
	resp.Body.Close()
	mgr.WaitAll()

	req, _ = http.NewRequest("GET", ts.URL+"/api/runs/"+started.Run.RunID+"/usage", nil)
	req.Header.Set("X-Sidecar-Token", "tok")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/runs/{id}/usage got %v err=%v", resp, err)
	}
	var uRep UsageReport
	_ = json.NewDecoder(resp.Body).Decode(&uRep)
	resp.Body.Close()

	// conv-1 (2000/1000/300, shared by n1+n2 via continue_session — MUST NOT double count!)
	// + conv-sub-1 (4000/2500/600, rolled up via ParentConversationID)
	// = 6000 in, 3500 cache, 900 out across 2 unique conversations!
	if uRep.Conversations != 2 || uRep.Total.InputTokens != 6000 || uRep.Total.CacheReadTokens != 3500 || uRep.Total.OutputTokens != 900 {
		t.Fatalf("expected deduplicated subagent rollup (2 convs, 6000/3500/900), got %+v", uRep)
	}
}

func TestServer_PreviousTokenGraceWindowAndExecutorWiring(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	mgr, err := engine.NewManager(stubLS{}, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	swarmMgr, err := swarm.NewManager(stubLS{}, dataDir, dataDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	mcpExec := &mcp.Executor{Swarms: swarmMgr, LS: stubLS{}}
	exp := time.Now().UTC().Add(30 * time.Second)
	srv := New(Config{
		PluginRoot:             pluginRoot,
		DataDir:                dataDir,
		Token:                  "new-token-xyz",
		HMACKey:                "persisted-hmac-secret-0123456789abcdef",
		PreviousToken:          "old-token-abc",
		PreviousTokenExpiresAt: exp,
		LS:                     stubLS{},
		Manager:                mgr,
		Swarms:                 swarmMgr,
		MCP:                    mcpExec,
	})
	if mcpExec.Token != "new-token-xyz" || mcpExec.HMACKey != "persisted-hmac-secret-0123456789abcdef" || mcpExec.PreviousToken != "old-token-abc" || !mcpExec.PreviousTokenExpiresAt.Equal(exp) {
		t.Fatalf("Config failed to wire tokens/HMACKey into mcp.Executor: %+v", mcpExec)
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Non-expired PreviousToken accepted via X-Sidecar-Token and Authorization: Bearer.
	for _, hdr := range []struct{ k, v string }{
		{"X-Sidecar-Token", "old-token-abc"},
		{"Authorization", "Bearer old-token-abc"},
		{"Authorization", "Bearer new-token-xyz"},
	} {
		req, _ := http.NewRequest("GET", ts.URL+"/api/health", nil)
		req.Header.Set(hdr.k, hdr.v)
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 with %s=%s, got %v err=%v", hdr.k, hdr.v, resp, err)
		}
		resp.Body.Close()
	}

	// Expired PreviousToken must fail closed (401).
	expiredSrv := New(Config{
		PluginRoot:             pluginRoot,
		DataDir:                dataDir,
		Token:                  "new-token-xyz",
		PreviousToken:          "old-token-abc",
		PreviousTokenExpiresAt: time.Now().UTC().Add(-1 * time.Second),
		LS:                     stubLS{},
		Manager:                mgr,
		Swarms:                 swarmMgr,
	})
	tsExp := httptest.NewServer(expiredSrv.Handler())
	defer tsExp.Close()

	req, _ := http.NewRequest("GET", tsExp.URL+"/api/health", nil)
	req.Header.Set("Authorization", "Bearer old-token-abc")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for expired previous token, got %v err=%v", resp, err)
	}
	resp.Body.Close()
}

func TestServer_SummariesStatsDiscoveryFinishKillAndStructuredLogs(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	token := "tok-obs-1"

	mgr, err := engine.NewManager(stubLS{}, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	swarmMgr, err := swarm.NewManager(stubLS{}, dataDir, dataDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	snap, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Observability Swarm",
		GoalPurpose:       "Verify summaries, stats, discovery, and finish kill_members",
		CoordinatorConvID: "conv-coord-obs",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = swarmMgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-obs",
		Name:         "worker-obs",
		Role:         swarm.RoleWorker,
		Brief:        "Work",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = swarmMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-obs",
		Name:         "task_one",
		Purpose:      "Do one task",
	})
	if err != nil {
		t.Fatal(err)
	}

	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(origOut)

	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      token,
		LS:         stubLS{},
		Manager:    mgr,
		Swarms:     swarmMgr,
		MCP:        &mcp.Executor{Swarms: swarmMgr, LS: stubLS{}, Token: token},
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	doJSON := func(method, path string, body any) (int, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, ts.URL+path, rdr)
		req.Header.Set("X-Sidecar-Token", token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, out
	}

	// 1. /api/health exposes swarm_counts and store_stats.
	code, out := doJSON("GET", "/api/health", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/health status=%d body=%s", code, out)
	}
	var health struct {
		ActiveSwarms int                   `json:"active_swarms"`
		TotalSwarms  int                   `json:"total_swarms"`
		SwarmCounts  swarm.SwarmCounts     `json:"swarm_counts"`
		StoreStats   swarm.SwarmStoreStats `json:"store_stats"`
	}
	if err := json.Unmarshal(out, &health); err != nil {
		t.Fatal(err)
	}
	if health.ActiveSwarms != 1 || health.TotalSwarms != 1 || health.SwarmCounts.Active != 1 {
		t.Fatalf("unexpected health counts: %+v", health)
	}
	if health.StoreStats.Total.CheckpointWrites == 0 {
		t.Fatalf("expected non-zero aggregate store_stats checkpoint_writes: %+v", health.StoreStats)
	}

	// 2. /api/swarms returns lightweight SwarmSummary objects.
	code, out = doJSON("GET", "/api/swarms", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/swarms status=%d body=%s", code, out)
	}
	var listResp struct {
		Swarms []swarm.SwarmSummary `json:"swarms"`
	}
	if err := json.Unmarshal(out, &listResp); err != nil {
		t.Fatal(err)
	}
	if len(listResp.Swarms) != 1 || listResp.Swarms[0].SwarmID != snap.SwarmID || listResp.Swarms[0].MemberCount != 2 || listResp.Swarms[0].TaskCount != 1 {
		t.Fatalf("unexpected SwarmSummary list: %+v raw=%s", listResp.Swarms, out)
	}

	// 3. /api/swarms/{id}/stats returns store_stats + discovery.
	code, out = doJSON("GET", "/api/swarms/"+snap.SwarmID+"/stats", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/swarms/{id}/stats status=%d body=%s", code, out)
	}
	var statsResp struct {
		SwarmID    string                   `json:"swarm_id"`
		StoreStats swarm.SwarmStoreStats    `json:"store_stats"`
		Discovery  swarm.SwarmGoalDiscovery `json:"discovery"`
	}
	if err := json.Unmarshal(out, &statsResp); err != nil {
		t.Fatal(err)
	}
	if statsResp.SwarmID != snap.SwarmID || statsResp.Discovery.GoalID == "" || len(statsResp.Discovery.Tasks) != 1 {
		t.Fatalf("unexpected stats/discovery response: %+v raw=%s", statsResp, out)
	}

	// 4. /api/swarms/{id}/discovery also returns SwarmGoalDiscovery.
	code, out = doJSON("GET", "/api/swarms/"+snap.SwarmID+"/discovery", nil)
	if code != http.StatusOK || !strings.Contains(string(out), `"task_one"`) {
		t.Fatalf("GET /api/swarms/{id}/discovery failed: %d %s", code, out)
	}

	// 5. POST /api/swarms/{id}/finish with kill_members=true kills non-coordinator members.
	code, out = doJSON("POST", "/api/swarms/"+snap.SwarmID+"/finish", map[string]any{
		"status":       "completed",
		"kill_members": true,
	})
	if code != http.StatusOK {
		t.Fatalf("POST finish kill_members failed: %d %s", code, out)
	}
	var finResp struct {
		Swarm swarm.SwarmSnapshot `json:"swarm"`
	}
	if err := json.Unmarshal(out, &finResp); err != nil {
		t.Fatal(err)
	}
	if finResp.Swarm.Status != swarm.SwarmStatusCompleted || finResp.Swarm.Members["worker-obs"].State != swarm.MemberStateKilled {
		t.Fatalf("expected worker-obs killed on finish kill_members=true, got %+v", finResp.Swarm.Members["worker-obs"])
	}

	// 6. Structured logging catches HMAC rejection and disk/ENOSPC errors.
	_, _ = doJSON("POST", "/api/mcp/call", map[string]any{
		"name":      "nex_swarm_init",
		"arguments": map[string]any{"_caller_conv_id": "forged", "_caller_sig": "deadbeef"},
	})
	logIfDiskError("test_op", errors.Join(errors.New("write failed"), syscall.ENOSPC))

	logged := logBuf.String()
	if !strings.Contains(logged, "[nectere/error] hmac_rejected") {
		t.Fatalf("expected hmac_rejected log entry, got: %s", logged)
	}
	if !strings.Contains(logged, "[nectere/error] disk_error") {
		t.Fatalf("expected disk_error log entry, got: %s", logged)
	}

	// 7. Reopen swarm.Manager to verify lazy-hydrated historical swarms still serve
	// /api/health (without hydrating), /api/swarms (summaries), /api/swarms/{id}/stats,
	// and /api/swarms/{id}/verify cleanly.
	swarmMgr.Close()
	reloadedMgr, err := swarm.NewManager(stubLS{}, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("reload swarm.Manager: %v", err)
	}
	defer reloadedMgr.Close()

	origThresh := slowRPCLatencyThreshold
	slowRPCLatencyThreshold = time.Nanosecond
	defer func() { slowRPCLatencyThreshold = origThresh }()

	srvReload := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      token,
		LS:         stubLS{},
		Manager:    mgr,
		Swarms:     reloadedMgr,
	})
	tsReload := httptest.NewServer(srvReload.Handler())
	defer tsReload.Close()

	doReload := func(method, path string, body any) (int, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, tsReload.URL+path, rdr)
		req.Header.Set("X-Sidecar-Token", token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, out
	}

	if code, out = doReload("GET", "/api/swarms/"+snap.SwarmID+"/stats", nil); code != http.StatusOK || !strings.Contains(string(out), `"store_stats"`) {
		t.Fatalf("lazy historical /stats failed: %d %s", code, out)
	}
	if code, out = doReload("POST", "/api/swarms/"+snap.SwarmID+"/verify", map[string]any{"raw": false}); code != http.StatusOK || !strings.Contains(string(out), `"all_verified":true`) {
		t.Fatalf("lazy historical /verify failed: %d %s", code, out)
	}
	if !strings.Contains(logBuf.String(), "[nectere/rpc] slow_http") {
		t.Fatalf("expected slow_http log entry, got: %s", logBuf.String())
	}
}

type recordingLS struct {
	stubLS
	startedTitle string
	sentConv     string
	sentPrompt   string
}

func (r *recordingLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	r.startedTitle = p.Title
	return "conv-new-42", nil
}

func (r *recordingLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	r.sentConv = p.CascadeID
	r.sentPrompt = p.Prompt
	return nil
}

func TestServer_SidecarAgentProxyRoutes(t *testing.T) {
	rec := &recordingLS{}
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok-xyz",
		LS:         rec,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Must fail closed without auth token.
	resp, err := http.Post(ts.URL+"/_sidecar/send-message", "application/json", strings.NewReader(`{"conversationId":"c1","message":"hi"}`))
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %v err=%v", resp, err)
	}
	resp.Body.Close()

	post := func(path, body string) (int, map[string]any) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, ts.URL+path, strings.NewReader(body))
		req.Header.Set("X-Sidecar-Token", "tok-xyz")
		req.Header.Set("Content-Type", "application/json")
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s failed: %v", path, err)
		}
		defer r.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(r.Body).Decode(&out)
		return r.StatusCode, out
	}

	if code, out := post("/_sidecar/send-message", `{"conversationId":"c-coord","message":"diagnose t1"}`); code != http.StatusOK || out["ok"] != true {
		t.Fatalf("send-message got %d %+v", code, out)
	}
	if rec.sentConv != "c-coord" || rec.sentPrompt != "diagnose t1" {
		t.Fatalf("unexpected send params: conv=%q prompt=%q", rec.sentConv, rec.sentPrompt)
	}

	if code, out := post("/_sidecar/new-conversation", `{"title":"New swarm","message":"/nectere"}`); code != http.StatusOK || out["conversationId"] != "conv-new-42" {
		t.Fatalf("new-conversation got %d %+v", code, out)
	}
	if rec.startedTitle != "New swarm" || rec.sentConv != "conv-new-42" || rec.sentPrompt != "/nectere" {
		t.Fatalf("unexpected new-conversation params: title=%q conv=%q prompt=%q", rec.startedTitle, rec.sentConv, rec.sentPrompt)
	}

	if code, out := post("/_sidecar/get-conversation-metadata", `{"conversationId":"c-coord"}`); code != http.StatusOK || out["conversationId"] != "c-coord" {
		t.Fatalf("get-conversation-metadata got %d %+v", code, out)
	}
}

func TestServer_EventsSSEStream(t *testing.T) {
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "sse-tok",
		LS:         stubLS{},
	})
	srv.events.coalesce = 15 * time.Millisecond
	srv.events.ping = time.Second
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Unauthenticated fails closed.
	unauth, err := http.Get(ts.URL + "/api/events")
	if err != nil || unauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %v err=%v", unauth, err)
	}
	unauth.Body.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/events", nil)
	req.Header.Set("X-Sidecar-Token", "sse-tok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/events failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected SSE response: %d %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}

	br := bufio.NewReader(resp.Body)
	line, err := br.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, ": connected") {
		t.Fatalf("expected connected comment, got %q err=%v", line, err)
	}
	_, _ = br.ReadString('\n')

	// Burst two swarm updates and verify coalescing delivers the latest board_seq.
	srv.events.PublishSwarm("sw-1", 3)
	srv.events.PublishSwarm("sw-1", 4)
	evLine, err := br.ReadString('\n')
	if err != nil || strings.TrimSpace(evLine) != "event: swarm" {
		t.Fatalf("expected event: swarm, got %q err=%v", evLine, err)
	}
	dataLine, err := br.ReadString('\n')
	if err != nil || !strings.Contains(dataLine, `"board_seq":4`) {
		t.Fatalf("expected coalesced board_seq 4, got %q err=%v", dataLine, err)
	}
	_, _ = br.ReadString('\n')

	// Urgent terminal run event flushes promptly.
	srv.events.PublishRun("run-9", "failed")
	evLine, err = br.ReadString('\n')
	if err != nil || strings.TrimSpace(evLine) != "event: run" {
		t.Fatalf("expected event: run, got %q err=%v", evLine, err)
	}
	dataLine, err = br.ReadString('\n')
	if err != nil || !strings.Contains(dataLine, `"status":"failed"`) {
		t.Fatalf("expected failed run payload, got %q err=%v", dataLine, err)
	}
	cancel()
}

func TestServer_ResolveAttentionEmptyAnswersRejected(t *testing.T) {
	dir := t.TempDir()
	swarmMgr, err := swarm.NewManager(stubLS{}, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()
	snap, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Attn route test",
		GoalPurpose:       "Verify structured attention route",
		CoordinatorConvID: "conv-c",
		PermissionPolicy:  "strict",
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      "attn-tok",
		LS:         stubLS{},
		Swarms:     swarmMgr,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/swarms/"+snap.SwarmID+"/attention/ev-missing", strings.NewReader(`{"answers":[]}`))
	req.Header.Set("X-Sidecar-Token", "attn-tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "at least one question answer is required") {
		t.Fatalf("expected 400 from ResolvePendingAttentionAnswers dispatch, got %d %s", resp.StatusCode, string(body))
	}
}

func TestServer_AgentsFallbackToAgentMD(t *testing.T) {
	pluginRoot := t.TempDir()
	agentsDir := filepath.Join(pluginRoot, "agents")

	// 1. Agent with both agent.json and agent.md: agent.json takes precedence.
	jsonAgentDir := filepath.Join(agentsDir, "worker-json")
	if err := os.MkdirAll(jsonAgentDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(jsonAgentDir, "agent.json"), []byte(`{"name":"worker-json","description":"Configured via JSON manifest"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(jsonAgentDir, "agent.md"), []byte("---\nname: worker-json-md\ndescription: Should not override JSON\n---\n# Body\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 2. Agent with only agent.md (agent.json absent): parses YAML frontmatter (name + description).
	mdAgentDir := filepath.Join(agentsDir, "researcher-md")
	if err := os.MkdirAll(mdAgentDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mdAgentDir, "agent.md"), []byte("\xef\xbb\xbf---\r\nname: researcher-md\r\ndescription: \"Fallback YAML frontmatter: reads name and description\"\r\ntools:\r\n  - read_file\r\n---\r\n\r\n# Researcher\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 3. Agent with agent.json missing name and valid agent.md: falls back to agent.md.
	emptyJSONDir := filepath.Join(agentsDir, "fallback-empty-json")
	if err := os.MkdirAll(emptyJSONDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(emptyJSONDir, "agent.json"), []byte(`{"name":"","description":"incomplete"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(emptyJSONDir, "agent.md"), []byte("---\nname: fallback-empty-json\ndescription: Recovered from agent.md\n---\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 4. Invalid agent.md (missing frontmatter) and stray non-directory file: skipped cleanly.
	invalidDir := filepath.Join(agentsDir, "broken-md")
	if err := os.MkdirAll(invalidDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(invalidDir, "agent.md"), []byte("# Missing YAML frontmatter\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agentsDir, "README.txt"), []byte("ignore non-dir"), 0o600); err != nil {
		t.Fatal(err)
	}

	const tok = "agents-fallback-tok"
	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    t.TempDir(),
		Token:      tok,
		LS:         stubLS{},
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/agents", nil)
	req.Header.Set("X-Sidecar-Token", tok)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /api/agents failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/agents status = %d, want 200", resp.StatusCode)
	}

	var out struct {
		Agents []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
			Path        string `json:"path"`
		} `json:"agents"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode /api/agents: %v", err)
	}
	if len(out.Agents) != 3 {
		t.Fatalf("expected 3 agents, got %d: %+v", len(out.Agents), out.Agents)
	}

	got := make(map[string]struct {
		Description string
		Path        string
	}, len(out.Agents))
	for _, a := range out.Agents {
		got[a.Name] = struct {
			Description string
			Path        string
		}{Description: a.Description, Path: a.Path}
	}

	wantJSONPath := filepath.Join(jsonAgentDir, "agent.json")
	if a, ok := got["worker-json"]; !ok || a.Description != "Configured via JSON manifest" || a.Path != wantJSONPath {
		t.Fatalf("unexpected worker-json entry: %+v (want path %q)", a, wantJSONPath)
	}
	wantMDPath := filepath.Join(mdAgentDir, "agent.md")
	if a, ok := got["researcher-md"]; !ok || a.Description != "Fallback YAML frontmatter: reads name and description" || a.Path != wantMDPath {
		t.Fatalf("unexpected researcher-md entry: %+v (want path %q)", a, wantMDPath)
	}
	wantFallbackPath := filepath.Join(emptyJSONDir, "agent.md")
	if a, ok := got["fallback-empty-json"]; !ok || a.Description != "Recovered from agent.md" || a.Path != wantFallbackPath {
		t.Fatalf("unexpected fallback-empty-json entry: %+v (want path %q)", a, wantFallbackPath)
	}
}
