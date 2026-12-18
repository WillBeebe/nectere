package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type stubLS struct {
	startFn func(context.Context, lsclient.StartCascadeParams) (string, error)
	sendFn  func(context.Context, lsclient.SendMessageParams) error
	trajsFn func(context.Context) (map[string]lsclient.TrajectorySummary, error)
	usageFn func(context.Context, string) (*lsclient.TokenUsage, error)
}

func (stubLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{{Label: "Gemini Pro Max", ModelEnum: "MODEL_GEMINI_PRO_MAX"}, {Label: "Gemini Pro (High)", ModelEnum: "MODEL_GEMINI_PRO_HIGH"}}, nil
}
func (stubLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO_HIGH", Label: q}, nil
}
func (s stubLS) StartCascade(ctx context.Context, p lsclient.StartCascadeParams) (string, error) {
	if s.startFn != nil {
		return s.startFn(ctx, p)
	}
	return "conv-1", nil
}
func (s stubLS) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	if s.sendFn != nil {
		return s.sendFn(ctx, p)
	}
	return nil
}
func (stubLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, nil
}
func (s stubLS) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if s.trajsFn != nil {
		return s.trajsFn(ctx)
	}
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
func (s stubLS) GetCascadeTokenUsage(ctx context.Context, cid string) (*lsclient.TokenUsage, error) {
	if s.usageFn != nil {
		return s.usageFn(ctx, cid)
	}
	switch cid {
	case "conv-coord-99":
		return &lsclient.TokenUsage{InputTokens: 12000, CacheReadTokens: 8000, OutputTokens: 1500, ModelCalls: 3}, nil
	case "conv-sub-1":
		return &lsclient.TokenUsage{InputTokens: 4000, CacheReadTokens: 2500, OutputTokens: 600, ModelCalls: 2}, nil
	default:
		return &lsclient.TokenUsage{InputTokens: 2000, CacheReadTokens: 1000, OutputTokens: 300, ModelCalls: 1}, nil
	}
}

func srvMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newEngineMgr(t *testing.T, ls lsclient.API, dataDir string) *engine.Manager {
	t.Helper()
	mgr, err := engine.NewManager(ls, dataDir)
	srvMust(t, err)
	return mgr
}

func assertUnauth(t *testing.T, h *serverTestHarness, srvURL, method, path string, body any) {
	t.Helper()
	if code, _, _ := h.doLive(t, srvURL, method, path, body, ""); code != http.StatusUnauthorized {
		t.Fatalf("unauth %s %s got %d, want 401", method, path, code)
	}
}

func mustLiveOK(t *testing.T, h *serverTestHarness, srvURL, method, path string, body, dst any) {
	t.Helper()
	if code := h.liveJSON(t, srvURL, method, path, body, dst); code != http.StatusOK {
		t.Fatalf("%s %s got status %d", method, path, code)
	}
}

func liveCheck(t *testing.T, h *serverTestHarness, srvURL, method, path string, body any, wantCode int, wantSubstrs ...string) []byte {
	t.Helper()
	code, _, out := h.doLive(t, srvURL, method, path, body)
	if code != wantCode {
		t.Fatalf("%s %s status=%d want %d body=%s", method, path, code, wantCode, out)
	}
	if len(wantSubstrs) > 0 {
		assertContainsAll(t, method+" "+path, string(out), wantSubstrs...)
	}
	return out
}

func TestServer_AuthAndAPIRoutes(t *testing.T) {
	var mgr *engine.Manager
	h := newServerTestHarness(t, false, func(c *Config) {
		c.LS, c.Token = &stubLS{}, "secret-tok"
		mustWriteTestFile(t, filepath.Join(c.PluginRoot, "pipelines", "demo.yaml"), []byte("version: 1\nname: demo\nnodes:\n  - id: n1\n    prompt: \"hello\"\n"))
		mgr = newEngineMgr(t, &stubLS{}, c.DataDir)
		c.Manager = mgr
	})
	ts := mustLiveServer(t, h.Handler)
	if !strings.Contains(fetchLiveText(t, ts.URL, "/"), "<title>Nectere — nectere</title>") {
		t.Fatalf("GET / missing Nectere title")
	}
	assertUnauth(t, h, ts.URL, http.MethodGet, "/api/health", nil)
	var plist struct {
		Pipelines []PipelineSummary `json:"pipelines"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/pipelines", nil, &plist)
	if len(plist.Pipelines) != 1 || plist.Pipelines[0].ID != "demo" {
		t.Fatalf("unexpected pipelines: %+v", plist.Pipelines)
	}
	liveCheck(t, h, ts.URL, http.MethodPost, "/api/runs", map[string]any{"pipeline_id": "demo"}, http.StatusAccepted)
	mgr.WaitAll()
}

func TestServer_SwarmMCPAndHookEndpoints(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS, c.Token = &stubLS{}, "sidecar-tok-123"
		c.Manager = newEngineMgr(t, &stubLS{}, c.DataDir)
		c.MCP = &mcp.Executor{LS: &stubLS{}, Token: c.Token}
	})
	ts := mustLiveServer(t, h.Handler)
	assertUnauth(t, h, ts.URL, http.MethodGet, "/api/swarms", nil)
	assertUnauth(t, h, ts.URL, http.MethodPost, "/api/mcp/call", "{}")

	liveCheck(t, h, ts.URL, http.MethodPost, "/api/mcp/call", map[string]any{"name": "nex_swarm_init", "arguments": map[string]any{"title": "Spoof", "goal": "No sig"}}, http.StatusOK, `"isError":true`)
	coordConv := "conv-coord-99"
	sig := mcp.SignCaller(h.Token, coordConv, 1, "nex_swarm_init")
	if out := liveCheck(t, h, ts.URL, http.MethodPost, "/api/mcp/call", map[string]any{
		"name": "nex_swarm_init", "arguments": map[string]any{"title": "API Swarm", "goal": "Verify REST + MCP + Hooks", "_caller_conv_id": coordConv, "_caller_step_idx": 1, "_caller_sig": sig},
	}, http.StatusOK); strings.Contains(string(out), `"isError":true`) {
		t.Fatalf("signed nex_swarm_init failed: %s", out)
	}
	var byConv struct {
		Member string              `json:"member"`
		Swarm  swarm.SwarmSnapshot `json:"swarm"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/conversations/"+coordConv+"/swarm", nil, &byConv)
	if byConv.Member != "coordinator" || byConv.Swarm.Title != "API Swarm" {
		t.Fatalf("by-conversation mismatch: %+v", byConv)
	}
	sid := byConv.Swarm.SwarmID
	out := liveCheck(t, h, ts.URL, http.MethodGet, "/api/swarms/"+sid+"/board?tail=true&limit=10", nil, http.StatusOK,
		`"entries"`, `"head_seq"`, `"mode"`, `"tail_requested"`, `"total_matching"`, `"truncated"`, `"has_more"`, `"omitted_count"`, `"omitted_before_seq"`, `"next_since_seq"`, `"cursor_advanced"`)
	var boardResp swarm.BoardWindowResult
	if json.Unmarshal(out, &boardResp) != nil || boardResp.HeadSeq == 0 || len(boardResp.Entries) == 0 ||
		boardResp.Mode != "tail" || !boardResp.TailRequested || boardResp.TotalMatching != len(boardResp.Entries) || boardResp.Truncated || boardResp.HasMore || boardResp.CursorAdvanced {
		t.Fatalf("GET board metadata mismatch: %+v raw=%s", boardResp, out)
	}

	liveCheck(t, h, ts.URL, http.MethodGet, "/api/health", nil, http.StatusOK, `"active_swarms":1`)
	var hookResp preInvHookPayload
	mustLiveOK(t, h, ts.URL, http.MethodPost, "/api/hooks/session-start", map[string]any{"conversationId": coordConv}, &hookResp)
	if len(hookResp.InjectSteps) != 1 || !strings.Contains(hookResp.InjectSteps[0].SystemMessage.SystemMessage, "<nectere_member") {
		t.Fatalf("session-start hook mismatch: %+v", hookResp)
	}
	liveCheck(t, h, ts.URL, http.MethodPost, "/api/swarms/"+sid+"/verify", map[string]any{"raw": true}, http.StatusOK, `"all_verified":true`)
	var uRep UsageReport
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms/"+sid+"/usage", nil, &uRep)
	if uRep.Total.InputTokens != 12000 || uRep.Total.CacheReadTokens != 8000 || uRep.Total.OutputTokens != 1500 || uRep.Conversations != 1 {
		t.Fatalf("usage report mismatch: %+v", uRep)
	}
	liveCheck(t, h, ts.URL, http.MethodPost, "/api/swarms/"+sid+"/finish", map[string]any{"status": "completed"}, http.StatusOK, `"status":"completed"`)
}

func TestServer_EmbeddedUIDistilledContracts(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "")
	h := newServerTestHarness(t, false, func(c *Config) { c.LS, c.Token, c.Manager = &stubLS{}, "tok", newEngineMgr(t, &stubLS{}, c.DataDir) })
	ts := mustLiveServer(t, h.Handler)

	indexHTML, stylesCSS, appJS := fetchLiveText(t, ts.URL, "/"), fetchLiveText(t, ts.URL, "/styles.css"), fetchLiveText(t, ts.URL, "/app.js")
	assertContainsAll(t, "index.html", indexHTML,
		"<title>Nectere — nectere</title>", `id="example-graph"`, `id="btn-swarm-peek-coord"`, `id="btn-swarm-peek-origin"`, `id="btn-swarm-team"`,
		`id="subtab-overview" class="subtab-panel active"`, `id="plan-detail"`, `id="swarm-graph-box"`,
		`id="freshness-btn"`, `id="swarm-loading"`, `id="swarm-blockers"`, `id="swarm-title"`, `id="btn-swarm-switcher"`,
		`id="swarm-lineage-bar"`, `id="swarm-breadcrumb"`, `id="btn-prune-branch"`, `id="menu-swarm-prune"`, `id="subtab-blackboard"`,
		`id="board-channel-pills"`, `id="board-thread-pills"`, `id="btn-verify-tree"`, `id="blackboard-list"`,
		`id="confirm-dialog"`, `id="graph-live-region"`, `id="toast-region"`,
		`data-pref-icon-pack="elements"`, `data-pref-icon-pack="physics"`, `data-pref-icon-pack="text"`,
		`data-pref-progress-style="breakout"`, `id="swarm-switcher-bar"`,
		`id="btn-ov-orient-td"`, `aria-label="Top to bottom"`, `id="btn-ov-orient-lr"`, `aria-label="Left to right"`,
	)
	for _, removed := range []string{
		`data-tab="compose"`, `data-tab="history"`, `data-tab="run"`, `data-tab="swarm"`, `id="tab-run"`,
		`id="pipeline-pills"`, `id="dag-launcher"`, `id="btn-empty-browse-dags"`,
		`data-subtab="graph"`, `class="brand-title"`, `role="tablist"`, `id="menu-swarm-proofs"`, `id="subtab-btn-board"`,
		`id="btn-swarm-verify-primary"`, `id="menu-swarm-verify"`, `id="btn-follow-chat"`, `id="btn-dag-clear-run"`,
		`id="menu-dag-new-run"`, `id="dag-composer-view"`, `id="board-filter-author"`, `id="board-include-system"`,
		`id="mem-filter-role"`, `id="proofs-include-raw"`, `id="board-autofollow"`, `id="swarm-select"`, `id="pipeline-select"`,
		`id="btn-ov-scope-all"`, `id="btn-ov-scope-issues"`, `data-ov-scope=`, `>Graph TD</button>`, `>Graph LR</button>`,
		`<div class="popover-head"><span>Swarms</span></div>`,
		`id="plan-chat"`, `id="chat-form"`, `id="chat-draft"`, `id="chat-log"`, `id="chat-team"`,
	} {
		if strings.Contains(indexHTML, removed) {
			t.Errorf("index.html contains removed clutter %q", removed)
		}
	}
	assertContainsAll(t, "styles.css", stylesCSS,
		"--text-xs:12px;", "--text-lg:", "tabular-nums", ":focus-visible", "prefers-reduced-motion", "color-mix(",
		".workspace-split", ".g-dock", ".dock-stack-layer", ".dock-drawer-bg", ".node-token", ".g-node.is-dense",
		".node-model-pill", ".node-model-bg", ".node-host-bg", ".node-wit-pip", ".node-footer-line", ".node-footer-gen.is-retry",
		".dock-chevron", ".dock-task.is-dense", `[data-model-tone="h"]`, `[data-model-tone="ne"]`, `[data-model-tone="ti"]`,
		`[data-model-tone="kr"]`, `[data-model-tone="xe"]`, `[data-model-tone="pro"]`, `[data-model-tone="flash"]`,
		"#f43f5e", "#ff5722", "#60a5fa", "#34d399", "#818cf8", ".gyro-atom-canvas", ".el-badge.is-gyro",
		".node-model-sheen", ".node-model-symbol", ".node-model-orbit",
		".runs-popover,#swarm-switcher-popover", "width:min(440px,calc(100vw - 16px));", "max-height:min(82vh,760px);",
		".switcher-triage-bar", ".filter-chip", ".switcher-fleet-agents", ".switcher-card-top", ".run-picker-item.is-err",
		"@media (hover:none),(pointer:coarse)", ".run-picker-item:not(.is-archived) .switcher-archive-btn",
		".style-breakout", ".style-studio", ".style-pulse", ".style-equalizer", ".style-hatch", ".style-charge",
		".stripe-ok", ".stripe-active", ".stripe-warn", ".stripe-err", ".stripe-sealed", ".stripe-muted",
		".inspector-meta-grid", ".dock-prog-bar", ".dock-prog-seg", ".dock-prog-rail", ".dock-prog-ball", ".dock-task-accent",
	)
	for _, check := range []struct {
		name, body string
		re         *regexp.Regexp
	}{
		{"styles.css", stylesCSS, regexp.MustCompile(`font-size:\s*([0-9]+(?:\.[0-9]+)?)px`)},
		{"app.js", appJS, regexp.MustCompile(`font-size\s*[:=]\s*["']?([0-9]+(?:\.[0-9]+)?)`)},
	} {
		for _, m := range check.re.FindAllStringSubmatch(check.body, -1) {
			if sz, err := strconv.ParseFloat(m[1], 64); err == nil && sz < 12.0 {
				t.Errorf("%s has sub-12px font-size: %s", check.name, m[0])
			}
		}
	}
	if strings.Contains(stylesCSS, "--vscode-") || !strings.Contains(fetchLiveText(t, ts.URL, "/preload.js"), "host-keybindings-change") {
		t.Errorf("styles/preload check failed")
	}
	for _, forbidden := range []string{"alert(", "confirm(", "prompt("} {
		if strings.Contains(appJS, forbidden) {
			t.Errorf("app.js calls %q", forbidden)
		}
	}
	for _, mod := range appJSModules {
		if !strings.Contains(appJS, "/* --- "+filepath.Base(mod)+" --- */") {
			t.Errorf("app.js missing module %q", mod)
		}
	}
	if hasEmbeddedStore() {
		assertContainsAll(t, "app.js", appJS,
			"/* --- 00_store.js --- */", "N.store", "createStore", "subscribe", "dispatch",
		)
	}
	assertContainsAll(t, "app.js", appJS,
		"r.dissent", "r.assessment", "data-hop-conv", "parseAttentionQuestions", "__ANTIGRAVITY_SIDECAR_SEARCH__",
		"initialSwarmId", "initialSubTab", "initialTaskName", "requestCredentialRefresh", "createGraphController",
		"compactHostTag", "clusterGraph", "renderTokenPopover", "waiting_gate", "redactPaths", "getSwarmTree",
		"pruneSwarm", "getSwarmBlackboard", "renderSwarmBreadcrumb", "data-subswarm-id", "data-dock-toggle",
		"data-folded-toggle", "buildDockFromChildIds", "buildUsageIndex", "onToggleSubSwarm", "onToggleFoldedDone",
		"node-token", "released_rationales", "renderSwarmBlackboard", "data-tree-toggle", "include_children=true",
		"pagehide", "beforeunload", "pageshow", "BroadcastChannel", "refreshSeq", "abortInFlight", "fastSwitch",
		"MAX_BG_CONCURRENT", "evicted", "recycle", "Force complete swarm", "compactModelTag", "buildWitnessPips",
		"witnessPips", "populateWitnessPips", "is-dense", "node-model-pill", "node-footer-line", "dock-chevron",
		"ELEMENT_MODEL_MAP", "ELEMENT_PLASMA", "drawGyroElement", "gyro-atom-canvas", "resolveModelBadge", "populateModelBadge", "setModelIconPack", "getPrefs", "savePrefs", "/api/prefs",
		"syncFreshnessPlacement", "resolveSwitcherTaskBuckets", "summarizeSwarmSwitcher", "renderSwarmSwitcherList", "memberModelBadgeHtml",
		"stripeClassForBucket", "hMetricsHtml", "humanizeTaskTitle", "setProgressStyle", "data-switcher-filter",
		"computeEffectiveProgress", "isGhostStatus", "apiSkipTask", "apiCancelTask", "apiHoldTask", "apiResumeTask", "apiArchiveSwarm",
		"Skip task", "Also bypass downstream", "Skip as superseded", "Cancel &amp; release leases",
		"sw-orphan-hint-banner", "Signed receipt", "Superseded by", "Bypassed by",
		"data-cancel-stack", "data-archive-swarm", "Archived (",
	)
	assertUnauth(t, h, ts.URL, http.MethodGet, "/api/prefs", nil)
	for _, step := range [][3]string{
		{http.MethodGet, "", mcp.ModelIconPackElements}, {http.MethodPost, `{"model_icon_pack":"physics"}`, mcp.ModelIconPackPhysics},
		{http.MethodGet, "", mcp.ModelIconPackPhysics}, {http.MethodPost, `{"model_icon_pack":"elements"}`, mcp.ModelIconPackElements},
	} {
		var p mcp.UIPrefs
		mustLiveOK(t, h, ts.URL, step[0], "/api/prefs", step[1], &p)
		if p.ModelIconPack != step[2] {
			t.Fatalf("%s /api/prefs = %+v, want %s", step[0], p, step[2])
		}
	}
}

func TestServer_RunUsageSubagentRollupAndDedupe(t *testing.T) {
	ls := &stubLS{trajsFn: func(context.Context) (map[string]lsclient.TrajectorySummary, error) {
		return map[string]lsclient.TrajectorySummary{"conv-1": {CascadeID: "conv-1"}, "conv-sub-1": {CascadeID: "conv-sub-1", ParentConversationID: "conv-1", RootConversationID: "conv-1"}}, nil
	}}
	var mgr *engine.Manager
	h := newServerTestHarness(t, false, func(c *Config) {
		c.LS, c.Token = ls, "tok"
		mustWriteTestFile(t, filepath.Join(c.PluginRoot, "pipelines", "cont.yaml"), []byte(
			"version: 1\nname: cont\nnodes:\n  - id: n1\n    name: Research\n    prompt: \"step 1\"\n  - id: n2\n    name: Synthesize\n    depends_on: [n1]\n    session_mode: continue_session\n    session_from: n1\n    prompt: \"step 2\"\n",
		))
		mgr = newEngineMgr(t, ls, c.DataDir)
		c.Manager = mgr
	})
	ts := mustLiveServer(t, h.Handler)
	var started struct {
		Run struct {
			RunID string `json:"run_id"`
		} `json:"run"`
	}
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/runs", map[string]any{"pipeline_id": "cont"}, &started); code != http.StatusAccepted {
		t.Fatalf("POST /api/runs got %d", code)
	}
	mgr.WaitAll()
	var uRep UsageReport
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/runs/"+started.Run.RunID+"/usage", nil, &uRep)
	if uRep.Conversations != 2 || uRep.Total.InputTokens != 6000 || uRep.Total.CacheReadTokens != 3500 || uRep.Total.OutputTokens != 900 {
		t.Fatalf("unexpected run usage: %+v", uRep)
	}
}

func TestServer_PreviousTokenGraceWindowAndExecutorWiring(t *testing.T) {
	exp := time.Now().UTC().Add(30 * time.Second)
	mcpExec := &mcp.Executor{LS: &stubLS{}}
	var dataDir, pluginRoot string
	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS, c.Token, c.HMACKey = &stubLS{}, "new-token-xyz", "persisted-hmac-secret-0123456789abcdef"
		c.PreviousToken, c.PreviousTokenExpiresAt = "old-token-abc", exp
		c.Manager, c.MCP, dataDir, pluginRoot = newEngineMgr(t, &stubLS{}, c.DataDir), mcpExec, c.DataDir, c.PluginRoot
	})
	if mcpExec.Token != "new-token-xyz" || mcpExec.HMACKey != "persisted-hmac-secret-0123456789abcdef" || mcpExec.PreviousToken != "old-token-abc" || !mcpExec.PreviousTokenExpiresAt.Equal(exp) {
		t.Fatalf("executor wiring mismatch: %+v", mcpExec)
	}
	doHdr := func(base, k, v string, want int) {
		req, _ := http.NewRequest(http.MethodGet, base+"/api/health", nil)
		req.Header.Set(k, v)
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != want {
			t.Fatalf("%s=%s got %v err=%v, want %d", k, v, resp, err, want)
		}
		resp.Body.Close()
	}
	ts := mustLiveServer(t, h.Handler)
	for _, hdr := range [][2]string{{"X-Sidecar-Token", "old-token-abc"}, {"Authorization", "Bearer old-token-abc"}, {"Authorization", "Bearer new-token-xyz"}} {
		doHdr(ts.URL, hdr[0], hdr[1], http.StatusOK)
	}
	expiredSrv := New(Config{
		PluginRoot: pluginRoot, DataDir: dataDir, Token: "new-token-xyz", PreviousToken: "old-token-abc",
		PreviousTokenExpiresAt: time.Now().UTC().Add(-time.Second), LS: &stubLS{}, Manager: h.Srv.cfg.Manager, Swarms: h.Swarms,
	})
	defer expiredSrv.Close()
	doHdr(mustLiveServer(t, expiredSrv.Handler()).URL, "Authorization", "Bearer old-token-abc", http.StatusUnauthorized)
}

func TestServer_SummariesStatsDiscoveryFinishKillAndStructuredLogs(t *testing.T) {
	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(origOut)

	h := newServerTestHarness(t, true, func(c *Config) {
		c.LS, c.Token, c.Manager = &stubLS{}, "tok-obs-1", newEngineMgr(t, &stubLS{}, c.DataDir)
		c.MCP = &mcp.Executor{LS: &stubLS{}, Token: c.Token}
	})
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Observability Swarm", GoalPurpose: "Verify summaries & stats", CoordinatorConvID: "conv-coord-obs"})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: "conv-coord-obs", Name: "worker-obs", Role: swarm.RoleWorker, Brief: "Work"})
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: "conv-coord-obs", Name: "task_one", Purpose: "Do one task"})
	srvMust(t, err)
	ts := mustLiveServer(t, h.Handler)

	liveCheck(t, h, ts.URL, http.MethodGet, "/api/health", nil, http.StatusOK, `"active_swarms":1`, `"total_swarms":1`, `"store_stats"`, `"CheckpointWrites"`)
	var listResp struct {
		Swarms []swarm.SwarmSummary `json:"swarms"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms", nil, &listResp)
	if len(listResp.Swarms) != 1 || listResp.Swarms[0].SwarmID != snap.SwarmID || listResp.Swarms[0].MemberCount != 2 || listResp.Swarms[0].TaskCount != 1 {
		t.Fatalf("unexpected summaries: %+v", listResp.Swarms)
	}
	var statsResp struct {
		SwarmID   string                   `json:"swarm_id"`
		Discovery swarm.SwarmGoalDiscovery `json:"discovery"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms/"+snap.SwarmID+"/stats", nil, &statsResp)
	if statsResp.SwarmID != snap.SwarmID || statsResp.Discovery.GoalID == "" || len(statsResp.Discovery.Tasks) != 1 {
		t.Fatalf("unexpected stats: %+v", statsResp)
	}
	liveCheck(t, h, ts.URL, http.MethodGet, "/api/swarms/"+snap.SwarmID+"/discovery", nil, http.StatusOK, `"task_one"`)
	liveCheck(t, h, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/finish", map[string]any{"status": "completed", "kill_members": true}, http.StatusBadRequest)
	if cur, ok := h.Swarms.GetSwarm(snap.SwarmID); !ok || cur.Status != swarm.SwarmStatusActive || cur.Members["worker-obs"].State == swarm.MemberStateKilled {
		t.Fatalf("expected active swarm after rejected finish: %+v", cur)
	}
	var finResp struct {
		Swarm swarm.SwarmSnapshot `json:"swarm"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/finish", map[string]any{"status": "completed", "kill_members": true, "force": true}, &finResp)
	if finResp.Swarm.Status != swarm.SwarmStatusCompleted || finResp.Swarm.Members["worker-obs"].State != swarm.MemberStateKilled {
		t.Fatalf("force finish mismatch: %+v", finResp.Swarm)
	}

	_, _, _ = h.doLive(t, ts.URL, http.MethodPost, "/api/mcp/call", map[string]any{"name": "nex_swarm_init", "arguments": map[string]any{"_caller_conv_id": "forged", "_caller_sig": "deadbeef"}})
	logIfDiskError("test_op", errors.Join(errors.New("write failed"), syscall.ENOSPC))
	assertContainsAll(t, "logBuf", logBuf.String(), "[nectere/error] hmac_rejected", "[nectere/error] disk_error")

	h.Swarms.Close()
	reloadedMgr, err := swarm.NewManager(&stubLS{}, h.DataDir, h.DataDir, nil)
	srvMust(t, err)
	defer reloadedMgr.Close()
	origThresh := slowRPCLatencyThreshold
	slowRPCLatencyThreshold = time.Nanosecond
	defer func() { slowRPCLatencyThreshold = origThresh }()

	srvReload := New(Config{PluginRoot: h.PluginRoot, DataDir: h.DataDir, Token: h.Token, LS: &stubLS{}, Manager: h.Srv.cfg.Manager, Swarms: reloadedMgr})
	defer srvReload.Close()
	tsReload := mustLiveServer(t, srvReload.Handler())
	liveCheck(t, h, tsReload.URL, http.MethodGet, "/api/swarms/"+snap.SwarmID+"/stats", nil, http.StatusOK, `"store_stats"`)
	liveCheck(t, h, tsReload.URL, http.MethodPost, "/api/swarms/"+snap.SwarmID+"/verify", map[string]any{"raw": false}, http.StatusOK, `"all_verified":true`)
	assertContainsAll(t, "slow_http", logBuf.String(), "[nectere/rpc] slow_http")
}

func TestServer_SidecarAgentProxyRoutes(t *testing.T) {
	var startedTitle, sentConv, sentPrompt string
	ls := &stubLS{
		startFn: func(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
			startedTitle = p.Title
			return "conv-new-42", nil
		},
		sendFn: func(_ context.Context, p lsclient.SendMessageParams) error {
			sentConv, sentPrompt = p.CascadeID, p.Prompt
			return nil
		},
	}
	h := newServerTestHarness(t, false, func(c *Config) { c.LS, c.Token = ls, "tok-xyz" })
	ts := mustLiveServer(t, h.Handler)
	assertUnauth(t, h, ts.URL, http.MethodPost, "/_sidecar/send-message", `{"conversationId":"c1","message":"hi"}`)
	for _, tc := range []struct {
		path, body, key string
		val             any
	}{
		{"/_sidecar/send-message", `{"conversationId":"c-coord","message":"diagnose t1"}`, "ok", true},
		{"/_sidecar/new-conversation", `{"title":"New swarm","message":"/nectere"}`, "conversationId", "conv-new-42"},
		{"/_sidecar/get-conversation-metadata", `{"conversationId":"c-coord"}`, "conversationId", "c-coord"},
	} {
		var out map[string]any
		mustLiveOK(t, h, ts.URL, http.MethodPost, tc.path, tc.body, &out)
		if out[tc.key] != tc.val {
			t.Fatalf("POST %s got %+v", tc.path, out)
		}
	}
	if startedTitle != "New swarm" || sentConv != "conv-new-42" || sentPrompt != "/nectere" {
		t.Fatalf("recording mismatch: %q %q %q", startedTitle, sentConv, sentPrompt)
	}
}

func TestServer_EventsSSEStream(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) { c.LS, c.Token = &stubLS{}, "sse-tok" })
	h.Srv.events.coalesce, h.Srv.events.ping = 15*time.Millisecond, time.Second
	ts := mustLiveServer(t, h.Handler)
	assertUnauth(t, h, ts.URL, http.MethodGet, "/api/events", nil)
	sse := openSSEStream(t, http.DefaultClient, ts.URL, h.Token, 3*time.Second)
	defer sse.close()
	if !strings.Contains(sse.resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected Content-Type: %q", sse.resp.Header.Get("Content-Type"))
	}
	h.Srv.events.PublishSwarm("sw-1", 3)
	h.Srv.events.PublishSwarm("sw-1", 4)
	if ev, data, err := readSSEEvent(t, sse.br); err != nil || ev != "swarm" || !strings.Contains(data, `"board_seq":4`) {
		t.Fatalf("swarm SSE mismatch: ev=%q data=%q err=%v", ev, data, err)
	}
	h.Srv.events.PublishRun("run-9", "failed")
	if ev, data, err := readSSEEvent(t, sse.br); err != nil || ev != "run" || !strings.Contains(data, `"status":"failed"`) {
		t.Fatalf("run SSE mismatch: ev=%q data=%q err=%v", ev, data, err)
	}
}

func TestServer_ResolveAttentionEmptyAnswersRejected(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.LS, c.Token = &stubLS{}, "attn-tok" })
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Attn route test", GoalPurpose: "Verify structured attention route", CoordinatorConvID: "conv-c", PermissionPolicy: "strict"})
	if rec := h.doRec(http.MethodPost, "/api/swarms/"+snap.SwarmID+"/attention/ev-missing", `{"answers":[]}`); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "at least one question answer is required") {
		t.Fatalf("expected 400, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestServer_NestedTreePruneVerifyBlackboardAndUsage(t *testing.T) {
	var seq atomic.Int64
	tokens := map[string]lsclient.TokenUsage{
		"conv-root-coord": {InputTokens: 1000, CacheReadTokens: 200, OutputTokens: 100, ModelCalls: 1},
		"conv-tree-1":     {InputTokens: 500, CacheReadTokens: 100, OutputTokens: 50, ModelCalls: 1},
		"conv-tree-2":     {InputTokens: 300, CacheReadTokens: 50, OutputTokens: 25, ModelCalls: 1},
	}
	ls := &stubLS{
		startFn: func(context.Context, lsclient.StartCascadeParams) (string, error) {
			return "conv-tree-" + strconv.FormatInt(seq.Add(1), 10), nil
		},
		usageFn: func(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
			if u, ok := tokens[cid]; ok {
				return &u, nil
			}
			return &lsclient.TokenUsage{InputTokens: 200, OutputTokens: 20, ModelCalls: 1}, nil
		},
	}
	ctx := context.Background()
	h := newServerTestHarness(t, true, func(c *Config) { c.LS, c.Token = ls, "tree-tok" })
	rootCoord := "conv-root-coord"
	s0 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Root Tree Swarm", GoalPurpose: "Verify nested routes", CoordinatorConvID: rootCoord})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: swarm.RoleWorker, Brief: "Parent worker"})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "v1", Role: swarm.RoleVerifier, Model: "Gemini Pro (High)", Brief: "V1", StartParked: true})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "v2", Role: swarm.RoleVerifier, Model: "Claude Opus (High)", Brief: "V2", StartParked: true})
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_parent", Purpose: "Delegate", OwnedPaths: []string{"pkg/"}, Witnesses: []string{"v1", "v2"}})
	srvMust(t, err)
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_parent"})
	srvMust(t, err)
	inheritTrue := true
	s1 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Child Branch S1", GoalPurpose: "Child execution", CoordinatorConvID: w1.ConversationID,
		ParentSwarmID: s0.SwarmID, ParentTaskName: "t_parent", InheritVerifiers: &inheritTrue, Budget: &swarm.TreeBudget{MaxTokens: 10000},
	})
	cw1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "cw1", Role: swarm.RoleWorker, Brief: "Child worker"})
	_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "c1", Purpose: "Child leaf", OwnedPaths: []string{"pkg/sub/"}})
	srvMust(t, err)
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: cw1.ConversationID, TaskName: "c1"})
	srvMust(t, err)
	for _, bb := range []swarm.PutBlackboardRequest{
		{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Kind: swarm.BlackboardKindContract, Domain: "api", Files: []string{"pkg/api.go"}, Title: "Root API contract", Body: "Keep interface stable"},
		{SwarmID: s1.SwarmID, CallerConvID: cw1.ConversationID, Kind: swarm.BlackboardKindFinding, Domain: "impl", Files: []string{"pkg/sub/impl.go"}, Title: "Child finding", Body: "Verified sub-module"},
	} {
		_, err = h.Swarms.PutBlackboardEntry(ctx, bb)
		srvMust(t, err)
	}
	_, err = h.Swarms.PostBoard(swarm.PostBoardRequest{SwarmID: s0.SwarmID, CallerConvID: w1.ConversationID, Text: "contract posted", Channel: "contracts", ThreadID: "th-api", Intent: swarm.BoardIntentContract})
	srvMust(t, err)
	ts := mustLiveServer(t, h.Handler)

	var tree swarm.SwarmTreeNode
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms/"+s0.SwarmID+"/tree", nil, &tree)
	if tree.Summary.SwarmID != s0.SwarmID || len(tree.Children) != 1 || tree.Children[0].Summary.SwarmID != s1.SwarmID {
		t.Fatalf("tree mismatch: %+v", tree)
	}
	var byConv struct {
		Member      string                 `json:"member"`
		Swarm       swarm.SwarmSnapshot    `json:"swarm"`
		Memberships []swarm.ConvMembership `json:"memberships"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/conversations/"+w1.ConversationID+"/swarm", nil, &byConv)
	if byConv.Swarm.SwarmID != s1.SwarmID || byConv.Member != swarm.RoleCoordinator || len(byConv.Memberships) != 2 {
		t.Fatalf("by-conv mismatch: %+v", byConv)
	}
	var bbResp struct {
		Entries []swarm.BlackboardEntry `json:"entries"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms/"+s1.SwarmID+"/blackboard?include_ancestors=true", nil, &bbResp)
	if len(bbResp.Entries) != 2 {
		t.Fatalf("blackboard ancestors mismatch: %+v", bbResp.Entries)
	}
	bbResp.Entries = nil
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms/"+s1.SwarmID+"/blackboard?kind=finding&domain=impl&file=pkg/sub/&include_ancestors=false", nil, &bbResp)
	if len(bbResp.Entries) != 1 || bbResp.Entries[0].Title != "Child finding" {
		t.Fatalf("blackboard filtered mismatch: %+v", bbResp.Entries)
	}
	liveCheck(t, h, ts.URL, http.MethodGet, "/api/swarms/"+s0.SwarmID+"/board?channel=contracts&thread_id=th-api", nil, http.StatusOK, "contract posted")
	var uRep UsageReport
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/swarms/"+s0.SwarmID+"/usage?include_children=true", nil, &uRep)
	if uRep.Conversations != 5 || uRep.Total.InputTokens != 2200 {
		t.Fatalf("tree usage mismatch: %+v", uRep)
	}
	var pruneResp struct {
		Swarm swarm.SwarmSnapshot `json:"swarm"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodPost, "/api/swarms/"+s1.SwarmID+"/prune", map[string]any{"reason": "branch_superseded", "keep_partial": true}, &pruneResp)
	if pruneResp.Swarm.Status != swarm.SwarmStatusPruned || pruneResp.Swarm.PruneReason != "branch_superseded" {
		t.Fatalf("prune mismatch: %+v", pruneResp.Swarm)
	}
	var verifyRep swarm.SwarmProofReport
	mustLiveOK(t, h, ts.URL, http.MethodPost, "/api/swarms/"+s0.SwarmID+"/verify", map[string]any{"recursive": true, "raw": false}, &verifyRep)
	if verifyRep.SwarmID != s0.SwarmID || !verifyRep.GoalPlanVerified {
		t.Fatalf("recursive verify mismatch: %+v", verifyRep)
	}
}

func TestServer_AgentsFallbackToAgentMD(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) {
		c.LS, c.Token = &stubLS{}, "agents-fallback-tok"
		agentsDir := filepath.Join(c.PluginRoot, "agents")
		for _, f := range [][2]string{
			{"worker-json/agent.json", `{"name":"worker-json","description":"Configured via JSON manifest"}`},
			{"worker-json/agent.md", "---\nname: worker-json-md\ndescription: Should not override JSON\n---\n# Body\n"},
			{"researcher-md/agent.md", "\xef\xbb\xbf---\r\nname: researcher-md\r\ndescription: \"Fallback YAML frontmatter: reads name and description\"\r\ntools:\r\n  - read_file\r\n---\r\n\r\n# Researcher\r\n"},
			{"fallback-empty-json/agent.json", `{"name":"","description":"incomplete"}`},
			{"fallback-empty-json/agent.md", "---\nname: fallback-empty-json\ndescription: Recovered from agent.md\n---\n"},
			{"broken-md/agent.md", "# Missing YAML frontmatter\n"}, {"README.txt", "ignore non-dir"},
		} {
			mustWriteTestFile(t, filepath.Join(agentsDir, f[0]), []byte(f[1]))
		}
	})
	ts := mustLiveServer(t, h.Handler)
	var out struct {
		Agents []struct{ Name, Description, Path string } `json:"agents"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/agents", nil, &out)
	if len(out.Agents) != 3 {
		t.Fatalf("GET /api/agents got %+v", out.Agents)
	}
	got := make(map[string][2]string, len(out.Agents))
	for _, a := range out.Agents {
		got[a.Name] = [2]string{a.Description, a.Path}
	}
	agentsDir := filepath.Join(h.PluginRoot, "agents")
	for _, w := range [][3]string{
		{"worker-json", "Configured via JSON manifest", filepath.Join("worker-json", "agent.json")},
		{"researcher-md", "Fallback YAML frontmatter: reads name and description", filepath.Join("researcher-md", "agent.md")},
		{"fallback-empty-json", "Recovered from agent.md", filepath.Join("fallback-empty-json", "agent.md")},
	} {
		if a, ok := got[w[0]]; !ok || a != [2]string{w[1], filepath.Join(agentsDir, w[2])} {
			t.Fatalf("%s = %+v, want (%q, %s)", w[0], a, w[1], w[2])
		}
	}
}

func TestAuxPaneDeepLink_JSRuntimeBehavior(t *testing.T) {
	auxMocks := `
const auxExtra = { hidden: false, disabled: false, value: '', scrollTop: 0, scrollHeight: 0, children: [], firstChild: null, firstElementChild: null, parentNode: null, content: {}, appendChild: (c) => c, insertBefore: (c) => c, removeChild: (c) => c, scrollIntoView: () => {}, querySelector: () => null, focus: () => {} };
const makeAuxEl = (id, cls, dataset) => Object.assign(makeEl(id, cls || ''), auxExtra, { dataset: dataset || {}, content: {} });
const domIds = {};
for (const [id, cls] of [['tab-swarm', 'tab-panel active'], ['subtab-overview', 'subtab-panel active'], ['swarm-detached-bar', 'detached-bar hidden'], ['swarm-loading', 'loading-state']]) domIds[id] = makeAuxEl(id, cls);
for (const id of 'subtab-board,subtab-members,subtab-proofs,subtab-blackboard'.split(',')) domIds[id] = makeAuxEl(id, 'subtab-panel');
for (const id of 'swarm-empty,swarm-hero-header,swarm-workspace,swarm-blockers,swarm-lineage-bar,swarm-v3-badges,sw-ov-goal-wide,sw-ov-list-view,swarm-graph-empty,swarm-graph-legend-popover,sw-detail-inspector,sw-tokens-popover'.split(',')) domIds[id] = makeAuxEl(id, 'hidden');
for (const id of 'swarm-title,btn-swarm-switcher,swarm-switcher-text,swarm-status-glyph,sw-ov-graph-view,swarm-svg,swarm-graph-box,swarm-graph-controls,sw-ov-list,board-feed,members-list,proofs-body,btn-sw-tokens,subtab-board-badge,subtab-members-badge,subtab-blackboard-badge'.split(',')) domIds[id] = makeAuxEl(id, '');
const subtabs = ['overview', 'board', 'members', 'proofs', 'blackboard'];
const subtabBtns = subtabs.map((st) => makeAuxEl('subtab-btn-' + st, st === 'overview' ? 'subtab active' : 'subtab', { subtab: st }));
globalThis.document = {
  hidden: false, hasFocus: () => true, getElementById: (id) => (domIds[id] ||= makeAuxEl(id, '')), querySelector: () => null, addEventListener: () => {}, createElement: (tag) => makeAuxEl(tag, ''),
  querySelectorAll: (sel) => ({ '.subtab': subtabBtns, '.subtab-panel': subtabs.map((st) => domIds['subtab-' + st]), '.tab-panel': [domIds['tab-swarm']] }[sel] || []),
};`
	auxBindings := `
const N = window.__nectere, noop = () => {}, res = (v = {}) => () => Promise.resolve(v);
const toasts = [], outages = [], focusedKeys = [], selectedKeys = [];
let verifyCalls = 0;
N.ui = { readLocalModelIconPack: () => 'elements', setModelIconPack: noop, getPrefsEpoch: () => 0, setOutage: (m) => outages.push(m), showToast: (msg, opts) => toasts.push({ msg, opts }), updateFreshnessUI: noop, syncConnectionBanner: noop, syncSheetBodyPadding: noop, closeAllPopovers: noop, bindConfirmDialog: noop, bindPopovers: noop, bindEscapeHandler: noop, bindTablistKeyboard: noop, bindPrefsControls: noop, renderFederationMesh: noop };
N.graph = { createGraphController: () => ({ update: noop, render: noop, resize: noop, focusNode: (k) => focusedKeys.push(k), setSelectedKey: (k) => selectedKeys.push(k), resetView: noop, zoomIn: noop, zoomOut: noop, fit: noop, setDirection: noop, getDirection: () => 'TD' }) };
const swarmsById = {
  'swm-chat': { swarm_id: 'swm-chat', title: 'Chat Swarm', status: 'active', board_seq: 1, tasks: { t_chat: { name: 't_chat', status: 'active', assignee: 'w-chat' } }, task_order: ['t_chat'], members: { 'w-chat': { name: 'w-chat', role: 'worker', state: 'working', model_requested: 'flash-next' } }, accords: {}, attention: [] },
  'swm-target': { swarm_id: 'swm-target', title: 'Target Pro Next Swarm', status: 'completed', board_seq: 2, tasks: { t_pro: { name: 't_pro', status: 'accepted', assignee: 'fn-cfg' } }, task_order: ['t_pro'], members: { 'fn-cfg': { name: 'fn-cfg', role: 'worker', state: 'killed', model_requested: 'pro-next', model_label: 'Gemini Pro Next' } }, accords: {}, attention: [] },
};
const routes = { '/api/health': { ls_connected: true, model_count: 1, active_swarms: 1, active_runs: 0 }, '/api/models': { models: [] }, '/api/prefs': { model_icon_pack: 'elements' }, '/api/mcp/call': { isError: false, structuredContent: { configured: false } }, '/api/swarms': { swarms: [swarmsById['swm-chat'], swarmsById['swm-target']] }, '/api/conversations/conv-chat-1/swarm': { swarm: swarmsById['swm-chat'], ready_tasks: [] }, '/api/swarms/swm-target': { swarm: swarmsById['swm-target'], ready_tasks: [] }, '/api/swarms/swm-chat': { swarm: swarmsById['swm-chat'], ready_tasks: [] } };
N.api.fetch = (path) => {
  const cleanPath = String(path).split('?')[0];
  if (routes[cleanPath]) return Promise.resolve(routes[cleanPath]);
  if (cleanPath === '/api/swarms/swm-missing') { const e = new Error('swarm not found'); e.status = 404; return Promise.reject(e); }
  if (path.includes('/verify')) { verifyCalls += 1; return Promise.resolve({ all_verified: true, task_handoffs: [], accord_bundles: [] }); }
  if (path.includes('/tree')) return Promise.resolve({ summary: swarmsById['swm-target'], children: [] });
  return Promise.resolve({ entries: [], head_seq: 0, total_tokens: 0, workspaces: [], events: [] });
};
Object.assign(N.api, { createEventStream: () => ({ start: noop, stop: noop, pause: noop, resume: noop, nudge: noop }), getPrefs: res({ model_icon_pack: 'elements' }), getSwarmTree: res({ summary: swarmsById['swm-target'], children: [] }), getSwarmUsage: res({ total_tokens: 0 }), getSwarmBlackboard: res({ entries: [] }), listWorkspaces: res({ workspaces: [] }), getWorkspaceEvents: res({ events: [] }), verifySwarm: () => { verifyCalls += 1; return Promise.resolve({ all_verified: true, task_handoffs: [], accord_bundles: [] }); } });`
	for _, tc := range [][3]string{
		{"pins_explicit_swarm_over_chat_swarm", "?view=aux&swarm=swm-target", `assert(N.state.consecutiveErrors === 0 && N.api.isAuxView === true && N.api.initialSwarmId === 'swm-target', 'init mismatch'); assert(N.state.autoFollowConv === false && N.state.selectedSwarmId === 'swm-target' && N.state.activeSwarm?.swarm_id === 'swm-target', 'pinned target mismatch'); assert(N.state.chatSwarmId === 'swm-chat' && !domIds['swarm-detached-bar'].classList.contains('hidden'), 'detached bar mismatch');`},
		{"same_swarm_as_chat_hides_detached_bar", "?view=aux&swarm=swm-chat", `assert(N.state.consecutiveErrors === 0 && N.state.selectedSwarmId === 'swm-chat' && N.state.activeSwarm?.swarm_id === 'swm-chat', 'same swarm mismatch'); assert(domIds['swarm-detached-bar'].classList.contains('hidden'), 'detached bar should stay hidden');`},
		{"missing_swarm_404_falls_back_cleanly", "?view=aux&swarm=swm-missing", `assert(N.state.consecutiveErrors === 0 && N.state.selectedSwarmId === 'swm-chat' && N.state.activeSwarm?.swarm_id === 'swm-chat', '404 fallback mismatch'); assert(N.state.autoFollowConv === true && toasts.some((x) => x.msg.includes('swm-missing')), 'toast/autoFollow mismatch'); assert(!outages.some((m) => m && m.length > 0), 'unexpected outage banner on 404');`},
		{"subtab_proofs_and_task_focus", "?view=aux&swarm=swm-target&subtab=proofs&task=t_pro", `assert(N.state.consecutiveErrors === 0 && N.api.initialSubTab === 'proofs' && N.api.initialTaskName === 't_pro', 'deeplink init mismatch'); assert(domIds['subtab-proofs'].classList.contains('active') && verifyCalls >= 1, 'proofs subtab/verify mismatch'); assert(N.state.selectedSwarmItem?.id === 't_pro' && focusedKeys.includes('task:t_pro') && N.state.pendingDeepLinkTask === '', 'task focus mismatch');`},
	} {
		t.Run(tc[0], func(t *testing.T) {
			prelude := jsDOMShim + "\nwindow.__ANTIGRAVITY_SIDECAR_SEARCH__ = " + strconv.Quote(tc[1]) + ";\nwindow.location = { search: '', href: 'http://127.0.0.1:46599/' };\nwindow.sidecar = { conversationId: 'conv-chat-1' };\nwindow.addEventListener = () => {};\n" + auxMocks
			body := "runPromise(Promise.resolve().then(() => Promise.resolve()).then(() => Promise.resolve()).then(() => Promise.resolve()).then(() => Promise.resolve()).then(() => Promise.resolve()).then(() => Promise.resolve()).then(() => {\n" + tc[2] + "\n}));\n"
			runJSHarness(t, "aux_"+tc[0], withOptionalStore(appJSFixtureAssets("format", "api", "js:"+auxBindings, "swarm", "boot")...), false, prelude, body)
		})
	}
}

func TestBoardChromeAndSubtabs_JSRuntimeBehavior(t *testing.T) {
	prelude := jsDOMShim + `
const store = new Map();
globalThis.localStorage = { getItem: (k) => (store.has(k) ? store.get(k) : null), setItem: (k, v) => store.set(k, String(v)), removeItem: (k) => store.delete(k) };
globalThis.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.window.__ANTIGRAVITY_SIDECAR_SEARCH__ = '';
globalThis.addEventListener = () => {};
globalThis.innerWidth = 1100;
const makeBoardEl = (id, cls) => {
  const el = makeEl(id, cls);
  el.children = [];
  el.parentNode = null;
  el.firstChild = null;
  el.firstElementChild = null;
  el.value = '';
  el.disabled = false;
  el.hidden = false;
  el.open = false;
  el.scrollTop = 0;
  el.scrollHeight = 0;
  el.clientHeight = 100;
  el.focus = () => {};
  el.scrollIntoView = () => {};
  el.contains = () => false;
  el.querySelector = () => null;
  el.removeChild = (c) => {
    const i = el.children.indexOf(c);
    if (i >= 0) el.children.splice(i, 1);
    if (c && c.parentNode === el) c.parentNode = null;
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  el.appendChild = (c) => {
    if (c && c.parentNode && c.parentNode !== el && c.parentNode.removeChild) c.parentNode.removeChild(c);
    if (c && !el.children.includes(c)) el.children.push(c);
    if (c) c.parentNode = el;
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  el.insertBefore = (c, ref) => {
    if (ref !== null && ref !== undefined && ref.parentNode !== el) {
      throw new Error("Failed to execute 'insertBefore' on 'Node': The node before which the new node is to be inserted is not a child of this node.");
    }
    if (c && c.parentNode && c.parentNode.removeChild) c.parentNode.removeChild(c);
    const idx = ref ? el.children.indexOf(ref) : -1;
    if (idx >= 0) el.children.splice(idx, 0, c);
    else el.children.push(c);
    if (c) c.parentNode = el;
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  return el;
};
const domIds = {};
const getOrMake = (id) => (domIds[id] ||= makeBoardEl(id, ''));
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'], ['subtab-overview', 'subtab-panel active'],
  ['app-topbar', 'topbar'], ['freshness-anchor', 'popover-anchor'], ['freshness-btn', 'freshness-btn'],
  ['freshness-dot', 'status-dot muted'], ['freshness-label', 'freshness-label tnum'],
  ['freshness-mesh-badge', 'mesh-badge tnum hidden'], ['freshness-popover', 'popover hidden'],
  ['swarm-hero-header', 'topic-header hidden'], ['swarm-hero-actions', 'header-actions'],
  ['swarm-workspace', 'board-surface hidden'], ['swarm-switcher-popover', 'popover runs-popover hidden'],
  ['swarm-switcher-bar', 'switcher-triage-bar'], ['swarm-switcher-list', 'runs-list'],
  ['sw-inspector-panel', 'inspector-surface hidden'], ['sw-inspector-head', 'inspector-head'],
  ['sw-detail-status-pill', 'pill hidden'], ['sw-detail-hmetrics', 'h-metrics tnum hidden'],
]) domIds[id] = makeBoardEl(id, cls);
for (const id of 'subtab-board,subtab-members,subtab-proofs,subtab-blackboard'.split(',')) domIds[id] = makeBoardEl(id, 'subtab-panel');
domIds['app-topbar'].appendChild(domIds['freshness-anchor']);
domIds['swarm-hero-actions'].appendChild(getOrMake('btn-swarm-peek-coord'));
domIds['swarm-hero-actions'].appendChild(getOrMake('btn-swarm-more'));
globalThis.document = {
  hidden: false, hasFocus: () => true, activeElement: null,
  getElementById: (id) => getOrMake(id),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => makeBoardEl(tag, ''),
};
`
	body := `
runPromise((async () => {
const N = window.__nectere;
const noop = () => {};
N.state = {
  health: { ls_connected: true, model_count: 2, active_swarms: 2 },
  federationMesh: { configured: true, count: 3, eligible_count: 3, peers: [{ online: true, state: 'online', eligible: true }, { online: true, state: 'online', eligible: true }, { online: true, state: 'online', eligible: true }] },
  federationError: '', models: [], workspaceUris: [], streamMode: 'sse', lastSyncAt: Date.now(), consecutiveErrors: 0,
  swarmsLoaded: false, swarms: [], selectedSwarmId: null, chatSwarmId: null, activeSwarm: null, activeSwarmReady: [],
  autoFollowConv: false, overviewMode: 'graph', selectedSwarmItem: null,
  attentionDrafts: {}, boardEntries: [], boardHeadSeq: 0, boardSwarmId: null, boardKind: 'all',
  boardShowAll: false, boardAutoScroll: true, memberStateFilter: 'all', expandedMembers: new Set(),
  proofReport: null, proofSwarmId: null, expandedProofs: new Set(),
  swarmUsage: { total: { input_tokens: 12000, cache_read_tokens: 4000, output_tokens: 1500 }, breakdown: [{ label: '@w1', input_tokens: 12000, cache_read_tokens: 4000, output_tokens: 1500 }] },
  swarmUsageCache: new Map(),
};
N.graph = {
  createGraphController: () => ({ update: noop, resize: noop, focusNode: noop, setSelectedKey: noop, getOrientation: () => 'TD' }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
  extractTaskDeps: () => [],
};
const activeSwarmObj = {
  swarm_id: 'swm-main', title: 'Main Sweep Swarm', status: 'active', board_seq: 3,
  created_at: '2026-12-11T08:00:00Z', coordinator_conversation_id: 'conv-coord',
  task_order: ['t1_build_core_api', 't2_verify_wal'],
  tasks: {
    t1_build_core_api: { name: 't1_build_core_api', status: 'active', assignee: 'w1', generation: 1, required_witnesses: ['v1'], owned_paths: ['internal/server/server.go'], reviews: [{ witness: 'v1', dissent: false, assessment: 'LGTM', receipt_hash: 'abc123def456' }] },
    t2_verify_wal: { name: 't2_verify_wal', status: 'accepted', assignee: 'w1', generation: 1 },
  },
  members: {
    coordinator: { name: 'coordinator', role: 'coordinator', state: 'waiting', conversation_id: 'conv-c' },
    w1: { name: 'w1', role: 'worker', state: 'working', model_requested: 'pro-max', model_label: 'Gemini Pro Max', conversation_id: 'conv-w1' },
    v1: { name: 'v1', role: 'verifier', state: 'waiting', model_requested: 'flash-next', model_label: 'Gemini Flash Next', conversation_id: 'conv-v1' },
  },
  accords: {}, attention: [],
};
const summaries = [
  { swarm_id: 'swm-main', title: 'Main Sweep Swarm', status: 'active', task_count: 5, accepted_tasks: 2, active_tasks: 1, blocked_tasks: 0, failed_tasks: 1, pending_attention: 1, member_count: 3, task_buckets: ['ok', 'ok', 'running', 'failed', 'pending'] },
  { swarm_id: 'swm-warn', title: 'Blocked Branch', status: 'active', task_count: 3, accepted_tasks: 1, active_tasks: 0, blocked_tasks: 1, failed_tasks: 0, member_count: 2, task_buckets: ['ok', 'blocked', 'pending'] },
  { swarm_id: 'swm-done', title: 'Completed Deck', status: 'completed', task_count: 4, accepted_tasks: 4, active_tasks: 0, blocked_tasks: 0, failed_tasks: 0, member_count: 2, task_buckets: ['ok', 'ok', 'ok', 'skipped'] },
];
let apiMode = 'empty';
N.api.fetch = (path) => {
  const cleanPath = String(path).split('?')[0];
  if (cleanPath === '/api/swarms') return Promise.resolve({ swarms: apiMode === 'empty' ? [] : summaries });
  if (cleanPath === '/api/swarms/swm-main') return Promise.resolve({ swarm: activeSwarmObj, ready_tasks: [] });
  if (path.includes('/board')) return Promise.resolve({ entries: [
    { seq: 1, kind: 'commitment', action: 'witness_reviewed', author: 'v1', task_name: 't1_build_core_api', text: 'Witness approved build check', timestamp: '2026-12-11T08:05:00Z', digest: 'abcdef1234567890' },
    { seq: 2, kind: 'chat', intent: 'critique', author: 'v1', task_name: 't1_build_core_api', channel: 'reviews', text: 'Check edge case', timestamp: '2026-12-11T08:06:00Z' },
  ], head_seq: 2 });
  return Promise.resolve({ entries: [], workspaces: [], events: [] });
};
Object.assign(N.api, {
  getPrefs: () => Promise.resolve({ progress_style: 'breakout' }),
  savePrefs: () => Promise.resolve({}),
  getSwarmUsage: () => Promise.resolve(N.state.swarmUsage),
  getSwarmBlackboard: () => Promise.resolve({ entries: [
    { swarm_id: 'swm-main', id: 'bb-1', seq: 1, kind: 'contract', domain: 'ui', title: 'Shared CSS tokens', body: 'Use only allowlisted tokens', author: 'coordinator', status: 'confirmed', files: ['internal/server/assets/styles.css'], entry_sha256: '1234567890abcdef' },
    { swarm_id: 'swm-main', id: 'bb-2', seq: 2, kind: 'hazard', domain: 'css', title: 'Button min-height trap', body: 'Set min-height: 0', author: 'w1', status: 'open', files: ['internal/server/assets/styles.css'], entry_sha256: 'fedcba0987654321' },
  ] }),
  listWorkspaces: () => Promise.resolve({ workspaces: [] }),
  getWorkspaceEvents: () => Promise.resolve({ events: [] }),
});

// 1. Empty state keeps #freshness-btn visible in #app-topbar
await N.swarm.refresh();
assert(!domIds['app-topbar'].classList.contains('hidden'), 'empty state keeps topbar visible');
assert(domIds['freshness-anchor'].parentNode === domIds['app-topbar'], 'empty state keeps freshness in topbar');

// 2. Active swarm folds #freshness-btn + #freshness-popover into unified hero bar
apiMode = 'active';
N.state.selectedSwarmId = 'swm-main';
await N.swarm.refresh();
assert(domIds['app-topbar'].classList.contains('hidden'), 'active swarm hides stacked topbar');
assert(domIds['freshness-anchor'].parentNode === domIds['swarm-hero-actions'], 'active swarm moves freshness into hero actions');
assert(domIds['subtab-blackboard-badge'].textContent === '2', 'blackboard badge populates before clicking tab');
N.ui.updateFreshnessUI();
N.ui.renderFederationMesh();
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 3/3' && domIds['freshness-mesh-badge'].classList.contains('is-ok'), 'unified live mesh badge');

// 3. Design #4 Mission Sheet Switcher + all 6 skins via setProgressStyle -> onPrefsChanged
domIds['swarm-switcher-popover'].classList.remove('hidden');
for (const skin of ['breakout', 'studio', 'pulse', 'equalizer', 'hatch', 'charge']) {
  N.ui.setProgressStyle(skin, { persist: false });
  const barHtml = domIds['swarm-switcher-bar'].innerHTML;
  assert(barHtml.includes('All 3') && barHtml.includes('Issues 2') && barHtml.includes('Done 1') && barHtml.includes('5 active'), 'switcher triage bar counts & active agents');
  assert(barHtml.includes('chip-issue-dot'), 'switcher red issue dot chip');
  const swHtml = domIds['swarm-switcher-list'].innerHTML;
  assert(!swHtml.includes('list-group-label'), 'no legacy list-group-label inside switcher');
  assert(swHtml.includes('switcher-sec-divider is-active') && swHtml.includes('Active · 2') && swHtml.includes('Recent · 1'), 'switcher Active & Recent dividers');
  assert(swHtml.includes('is-paused'), 'non-active swarms pause animations');
  assert(swHtml.includes('run-picker-item') && swHtml.includes('is-err') && swHtml.includes('active'), 'switcher card classes');
  assert(swHtml.includes('width="20" height="20"'), 'switcher 20px radial progress rings');
  assert(swHtml.includes('board-step-bar is-mini style-' + skin), 'switcher renders skin ' + skin);
  assert(swHtml.includes('is-failed') && swHtml.includes('is-issue') && !swHtml.includes('is-skipped'), 'switcher renders failed & blocked segments and omits ghost skipped segments for ' + skin);
  if (skin === 'equalizer') assert(swHtml.includes('is-ok"><span class="ps-eq-p3"'), 'completed/paused equalizer bars still render stacked eq bars');
  assert(swHtml.includes('pill-err') && swHtml.includes('1 fail') && swHtml.includes('#ef4444'), 'switcher error ring & pill');
  assert(swHtml.includes('pill-warn') && swHtml.includes('1 block') && swHtml.includes('#f59e0b'), 'switcher warn ring & pill');
  assert(swHtml.includes('pill-ok') && swHtml.includes('100%'), 'switcher done pill');
  assert(domIds['sw-step-bar'].classList.contains('style-' + skin), 'hero step bar renders skin ' + skin);
}
N.state.switcherFilter = 'issues';
N.swarm.renderSwitcherList();
const issuesHtml = domIds['swarm-switcher-list'].innerHTML;
assert(issuesHtml.includes('Main Sweep Swarm') && issuesHtml.includes('Blocked Branch') && !issuesHtml.includes('Completed Deck'), 'switcher issues filter');
N.state.switcherFilter = 'done';
N.swarm.renderSwitcherList();
const doneHtml = domIds['swarm-switcher-list'].innerHTML;
assert(doneHtml.includes('Completed Deck') && !doneHtml.includes('Main Sweep Swarm') && !doneHtml.includes('Blocked Branch'), 'switcher done filter');
N.state.switcherFilter = 'all';
N.swarm.renderSwitcherList();

// 4. Secondary subtabs: Board, Members, Proofs, Blackboard + Slide-Out Inspector
const activateSub = (id) => {
  for (const s of ['overview', 'board', 'members', 'proofs', 'blackboard']) {
    domIds['subtab-' + s].classList.toggle('active', 'subtab-' + s === id);
  }
};
activateSub('subtab-board');
N.swarm.renderSubTab('board');
await Promise.resolve(); await Promise.resolve();
const boardHtml = domIds['board-feed'].innerHTML;
assert(boardHtml.includes('stripe-card stripe-ok') && boardHtml.includes('stripe-warn'), 'board stripe accents');
assert(boardHtml.includes('Task: Build Core API') && boardHtml.includes('data-board-jump-id="t1_build_core_api"'), 'board humanizes task title & keeps raw id');
assert(boardHtml.includes('h-metrics') && boardHtml.includes('sha:abcd…7890'), 'board hairline metrics');

activateSub('subtab-members');
N.swarm.renderSubTab('members');
const memHtml = domIds['members-list'].innerHTML;
assert(memHtml.includes('stripe-card stripe-active') && memHtml.includes('stripe-ok') && memHtml.includes('el-badge'), 'members stripe & elemental badges');
assert(memHtml.includes('Task: Build Core API') && memHtml.includes('t1_build_core_api'), 'members humanized task with raw tooltip');

activateSub('subtab-proofs');
N.state.proofSwarmId = 'swm-main';
N.state.proofReport = {
  all_verified: false, total_checked: 2, epoch_height: 4, verified_at_utc: '2026-12-11T08:10:00Z',
  items: [
    { name: 't1_build_core_api', kind: 'streaming_work_report', outcome: 'completed', verified: true, head: '1122334455667788', artifacts_verified: 2 },
    { name: 'cutover_gate', kind: 'two_phase_threshold_accord', outcome: 'decided', verified: true, sealed: true, head: '9988776655443322' },
  ],
};
N.swarm.renderSubTab('proofs');
const proofHtml = domIds['proofs-list'].innerHTML;
assert(proofHtml.includes('stripe-card ok stripe-ok') && proofHtml.includes('stripe-sealed'), 'proofs stripe accents');
assert(proofHtml.includes('Build Core API') && proofHtml.includes('title="t1_build_core_api"'), 'proofs humanized title & raw tooltip');

activateSub('subtab-blackboard');
N.state.bbSwarmId = 'swm-main';
N.state.bbEntries = [
  { swarm_id: 'swm-main', id: 'bb-1', seq: 1, kind: 'contract', domain: 'ui', title: 'Shared CSS tokens', body: 'ok', author: 'coordinator', status: 'confirmed', files: ['styles.css'], entry_sha256: '1234567890abcdef' },
  { swarm_id: 'swm-main', id: 'bb-2', seq: 2, kind: 'hazard', domain: 'css', title: 'Button min-height trap', body: 'set 0', author: 'w1', status: 'open', files: ['styles.css'], entry_sha256: 'fedcba0987654321' },
];
N.swarm.renderSubTab('blackboard');
const bbHtml = domIds['blackboard-list'].innerHTML;
assert(bbHtml.includes('stripe-card stripe-active') && bbHtml.includes('stripe-warn') && bbHtml.includes('h-metrics'), 'blackboard stripe & hairline metrics');

activateSub('subtab-overview');
N.state.selectedSwarmItem = { kind: 'task', id: 't1_build_core_api' };
N.swarm.onPrefsChanged();
assert(domIds['sw-inspector-head'].classList.contains('stripe-active'), 'inspector header left stripe');
assert(domIds['sw-detail-title'].textContent === 'Build Core API' && domIds['sw-detail-title'].title === 't1_build_core_api', 'inspector humanized title + raw tooltip');
assert(domIds['sw-detail-hmetrics'].innerHTML.includes('@w1') && domIds['sw-detail-body'].innerHTML.includes('t1_build_core_api'), 'inspector hairline metrics & raw task ID');
})());
`
	runJSHarness(t, "board_chrome_and_subtabs",
		withOptionalStore(appJSFamilyModules("format", "api", "ui", "swarm")...),
		true, prelude, body)
}

func hasEmbeddedStore() bool {
	mods := appJSFamilyModules("store")
	if len(mods) == 0 {
		return false
	}
	for _, mod := range mods {
		if _, err := embeddedAssets.ReadFile(mod); err != nil {
			return false
		}
	}
	return true
}

func withOptionalStore(assets ...string) []string {
	if hasEmbeddedStore() {
		return append(appJSFamilyModules("store"), assets...)
	}
	return assets
}

func TestBoardChromeAndSubtabs_JSRuntimeBehavior_DagSurgery(t *testing.T) {
	prelude := jsDOMShim + `
const store = new Map();
globalThis.localStorage = { getItem: (k) => (store.has(k) ? store.get(k) : null), setItem: (k, v) => store.set(k, String(v)), removeItem: (k) => store.delete(k) };
globalThis.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.window.__ANTIGRAVITY_SIDECAR_SEARCH__ = '';
globalThis.addEventListener = () => {};
globalThis.innerWidth = 1100;
const parseAttrs = (raw) => {
  const attrs = {};
  const re = /([a-zA-Z0-9_:-]+)(?:="([^"]*)")?/g;
  let m;
  while ((m = re.exec(raw || '')) !== null) {
    attrs[m[1]] = m[2] !== undefined ? m[2].replace(/&quot;/g, '"').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&#39;/g, "'") : '';
  }
  return attrs;
};
const toCamel = (k) => k.replace(/^data-/, '').replace(/-([a-z])/g, (_, c) => c.toUpperCase());
const makeVNode = (tag, rawAttrs, owner) => {
  const attrs = parseAttrs(rawAttrs);
  const el = makeEl(attrs.id || '', attrs.class || '');
  el.tagName = String(tag || 'DIV').toUpperCase();
  el.checked = Object.prototype.hasOwnProperty.call(attrs, 'checked');
  el.disabled = Object.prototype.hasOwnProperty.call(attrs, 'disabled');
  el.attrs = attrs;
  el.dataset = {};
  for (const [k, v] of Object.entries(attrs)) {
    if (k.startsWith('data-')) el.dataset[toCamel(k)] = v;
  }
  el._listeners = {};
  el.addEventListener = (ev, fn) => { (el._listeners[ev] = el._listeners[ev] || []).push(fn); };
  el.click = () => {
    const ev = { type: 'click', target: el, stopPropagation() {}, preventDefault() {} };
    for (const fn of (el._listeners.click || [])) fn(ev);
    if (owner && typeof owner.onclick === 'function') owner.onclick(ev);
  };
  el.closest = (sel) => (matchSel(el, sel) ? el : null);
  return el;
};
const matchSel = (el, sel) => {
  if (!el || !sel) return false;
  for (const part of String(sel).split(',').map((s) => s.trim()).filter(Boolean)) {
    if (part.startsWith('#') && el.id === part.slice(1)) return true;
    if (part.startsWith('.') && el.classList.contains(part.slice(1))) return true;
    const am = part.match(/^\[([^=\]]+)(?:="([^"]*)")?\]$/);
    if (am) {
      const k = am[1];
      if (Object.prototype.hasOwnProperty.call(el.attrs || {}, k) && (am[2] === undefined || el.attrs[k] === am[2])) return true;
    }
  }
  return false;
};
const makeInteractiveEl = (id, cls) => {
  const el = makeEl(id, cls);
  el.children = [];
  el.parentNode = null;
  el.firstChild = null;
  el.firstElementChild = null;
  el.removeChild = (c) => {
    const i = el.children.indexOf(c);
    if (i >= 0) el.children.splice(i, 1);
    if (c && c.parentNode === el) c.parentNode = null;
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  el.appendChild = (c) => {
    if (c && c.parentNode && c.parentNode !== el && c.parentNode.removeChild) c.parentNode.removeChild(c);
    if (c && !el.children.includes(c)) el.children.push(c);
    if (c) c.parentNode = el;
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  el.insertBefore = (c, ref) => {
    if (ref !== null && ref !== undefined) {
      if (el.children.indexOf(ref) < 0 || ref.parentNode !== el) {
        throw new Error("Failed to execute 'insertBefore' on 'Node': The node before which the new node is to be inserted is not a child of this node.");
      }
      if (c === ref) return c;
      if (c && c.parentNode && c.parentNode.removeChild) c.parentNode.removeChild(c);
      el.children.splice(el.children.indexOf(ref), 0, c);
    } else {
      if (c && c.parentNode && c.parentNode.removeChild) c.parentNode.removeChild(c);
      el.children.push(c);
    }
    if (c) c.parentNode = el;
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  let html = '';
  let vnodes = [];
  const parseNodes = (src) => {
    const out = [];
    const re = /<([a-zA-Z0-9]+)(\s[^>]*)?>/g;
    let m;
    while ((m = re.exec(src || '')) !== null) out.push(makeVNode(m[1], m[2] || '', el));
    return out;
  };
  Object.defineProperty(el, 'innerHTML', {
    configurable: true,
    get: () => html,
    set: (v) => { html = String(v || ''); vnodes = parseNodes(html); },
  });
  el.querySelectorAll = (sel) => vnodes.filter((n) => matchSel(n, sel));
  el.querySelector = (sel) => el.querySelectorAll(sel)[0] || null;
  return el;
};
const domIds = {};
const getOrMake = (id) => (domIds[id] ||= makeInteractiveEl(id, ''));
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'], ['subtab-overview', 'subtab-panel active'],
  ['swarm-hero-header', 'topic-header'], ['swarm-workspace', 'board-surface'],
  ['swarm-status-glyph', 'glyph-slot'], ['sw-summary-text', 'summary-text'], ['sw-step-bar', 'board-step-bar'],
  ['swarm-switcher-popover', 'popover runs-popover'], ['swarm-switcher-bar', 'switcher-triage-bar'], ['swarm-switcher-list', 'runs-list'],
  ['sw-ov-list-view', 'flat-list hidden'], ['sw-ov-graph-view', 'graph-surface'],
  ['sw-inspector-panel', 'inspector-surface hidden'], ['sw-inspector-head', 'inspector-head'],
  ['sw-detail-title', 'inspector-title'], ['sw-detail-status-pill', 'pill hidden'],
  ['sw-detail-hmetrics', 'h-metrics tnum hidden'], ['sw-detail-body', 'inspector-body'],
]) domIds[id] = makeInteractiveEl(id, cls);
globalThis.document = {
  hidden: false, hasFocus: () => true, activeElement: null,
  getElementById: (id) => getOrMake(id),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => makeInteractiveEl(tag, ''),
};
`
	body := `
const N = window.__nectere;
const noop = () => {};
const toasts = [];
let lastGraphPayload = null;
const focusedKeys = [];
N.state = {
  models: [], workspaceUris: [], swarmsLoaded: true, swarms: [], selectedSwarmId: 'swm-dag',
  chatSwarmId: null, autoFollowConv: false, overviewMode: 'graph', selectedSwarmItem: null,
  activeSwarm: null, activeSwarmReady: [], activeEffectiveStats: null, activeOrphanHints: [],
  switcherFilter: 'all', swarmUsage: null, swarmUsageCache: new Map(),
};
N.ui = {
  getProgressStyle: () => 'breakout', getModelIconPack: () => 'elements', getGraphOrientation: () => 'TD',
  setOutage: noop, showToast: (msg, opts) => toasts.push({ msg, opts }), syncSheetBodyPadding: noop,
  closeAllPopovers: noop,
};
N.graph = {
  createGraphController: () => ({
    update: (payload) => { lastGraphPayload = payload; },
    resize: noop,
    focusNode: (k) => focusedKeys.push(k),
    setSelectedKey: noop,
    getOrientation: () => 'TD',
  }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
  extractTaskDeps: () => [],
};

// Track both direct N.api.* calls and N.api.postJson fallback calls.
const apiCalls = [];
const postCalls = [];
N.api.postJson = (url, body) => {
  postCalls.push({ url, body });
  if (String(url).endsWith('/archive')) return Promise.resolve({ archived: Boolean(body?.archived) });
  return Promise.resolve({ swarm: N.state.activeSwarm, ready_tasks: [], effective_stats: N.state.activeEffectiveStats, orphan_hints: N.state.activeOrphanHints });
};
N.api.fetch = () => Promise.resolve({ swarms: N.state.swarms || [], entries: [], workspaces: [], events: [] });
const surgeryResp = () => ({ swarm: N.state.activeSwarm, ready_tasks: [], effective_stats: N.state.activeEffectiveStats, orphan_hints: N.state.activeOrphanHints });
const installDirectApi = () => {
  N.api.skipTask = (id, name, body) => { apiCalls.push({ fn: 'skipTask', id, name, body }); return Promise.resolve(surgeryResp()); };
  N.api.cancelTask = (id, name, body) => { apiCalls.push({ fn: 'cancelTask', id, name, body }); return Promise.resolve(surgeryResp()); };
  N.api.holdTask = (id, name, body) => { apiCalls.push({ fn: 'holdTask', id, name, body }); return Promise.resolve(surgeryResp()); };
  N.api.resumeTask = (id, name, body) => { apiCalls.push({ fn: 'resumeTask', id, name, body }); return Promise.resolve(surgeryResp()); };
  N.api.archiveSwarm = (id, archived) => { apiCalls.push({ fn: 'archiveSwarm', id, archived }); return Promise.resolve({ archived }); };
};
const removeDirectApi = () => {
  delete N.api.skipTask;
  delete N.api.cancelTask;
  delete N.api.holdTask;
  delete N.api.resumeTask;
  delete N.api.archiveSwarm;
};

// Build a 13-task swarm: 8 accepted + 2 active (10 effective) + 3 ghost tasks (skipped, cancelled, superseded).
const tasks13 = {};
const order13 = [];
for (let i = 1; i <= 8; i++) {
  const n = 't_acc_' + i;
  order13.push(n);
  tasks13[n] = { name: n, status: 'accepted', assignee: 'w1', generation: 1, owned_paths: ['pkg/a.go'] };
}
order13.push('t_act_9', 't_act_10', 't_ghost_skip', 't_ghost_cancel', 't_ghost_sup');
tasks13.t_act_9 = { name: 't_act_9', status: 'active', assignee: 'w1', generation: 1 };
tasks13.t_act_10 = { name: 't_act_10', status: 'reported', assignee: 'w2', generation: 1 };
tasks13.t_ghost_skip = {
  name: 't_ghost_skip', status: 'skipped', resolution_reason: 'redundant <img src=x onerror=alert(1)>',
  lifecycle_receipt: {
    version: 1, from_status: 'unclaimed', to_status: 'skipped', actor: 'coord"<script>',
    authority_pub_id: 'auth-pub-1234', signature: 'deadbeef00112233445566778899aabb',
  },
};
tasks13.t_ghost_cancel = { name: 't_ghost_cancel', status: 'cancelled', resolution_reason: 'lease released' };
tasks13.t_ghost_sup = {
  name: 't_ghost_sup', status: 'superseded', superseded_by: ['t_acc_1'],
  lifecycle_receipt: {
    version: 1, from_status: 'waiting_deps', to_status: 'superseded', actor: 'coordinator',
    authority_pub_id: 'auth-pub-5678', signature: 'cafebabe11223344556677889900ffaa',
  },
};

const sw = {
  swarm_id: 'swm-dag', title: 'Wave 3 Parity', status: 'active',
  task_order: order13, tasks: tasks13,
  members: {
    w1: { name: 'w1', role: 'worker', state: 'working', conversation_id: 'conv-w1' },
    w2: { name: 'w2', role: 'worker', state: 'waiting', conversation_id: 'conv-w2' },
  },
  accords: { gate_rel: { gate_id: 'gate_rel', phase: 'decided', voters: ['v1'], options: [{ id: 'go', title: 'Go' }] } },
  attention: [],
};
N.state.activeSwarm = sw;

// 1. Unified effective_stats progress parity: 8/10 · 3 skipped, hero ring 80%, #sw-step-bar omits 3 ghosts.
N.state.activeEffectiveStats = {
  total_tasks: 13, effective_total: 10, accepted: 8, active: 2, pending: 0,
  blocked: 0, failed: 0, skipped: 3, issue_count: 0,
  task_buckets: ['ok', 'ok', 'ok', 'ok', 'ok', 'ok', 'ok', 'ok', 'running', 'running'],
};
N.swarm.renderChrome();
N.swarm.renderSubTab('overview');
assert(domIds['sw-summary-text'].innerHTML.includes('8/10 · 3 skipped'), 'metrics row renders 8/10 · 3 skipped, got: ' + domIds['sw-summary-text'].innerHTML);
assert(domIds['sw-summary-text'].innerHTML.includes('80%'), 'metrics row renders 80%');
assert(domIds['swarm-status-glyph'].innerHTML.includes('80% (8/10 · 3 skipped)'), 'hero ring title uses effective_stats');
const stepBtns = domIds['sw-step-bar'].querySelectorAll('[data-step-task]');
assert(stepBtns.length === 10, 'step bar omits 3 ghost tasks (expected 10 segments, got ' + stepBtns.length + ')');
assert(!domIds['sw-step-bar'].innerHTML.includes('is-skipped'), 'step bar contains zero ghost segments');
assert(domIds['sw-step-bar'].getAttribute('aria-valuenow') === '80', 'step bar aria-valuenow=80');

// 1b. Clean local fallback when effective_stats is omitted.
N.state.activeEffectiveStats = null;
N.swarm.renderChrome();
assert(domIds['sw-summary-text'].innerHTML.includes('8/10 · 3 skipped'), 'local fallback renders 8/10 · 3 skipped');
assert(domIds['sw-step-bar'].querySelectorAll('[data-step-task]').length === 10, 'local fallback omits 3 ghost segments');

// 1c. 100% green completion cleanly when all 10 effective tasks accepted and 3 ghosts remain.
tasks13.t_act_9.status = 'accepted';
tasks13.t_act_10.status = 'accepted';
N.swarm.renderChrome();
assert(domIds['sw-summary-text'].innerHTML.includes('10/10 · 3 skipped') && domIds['sw-summary-text'].innerHTML.includes('100%'), '100% effective completion text');
assert(domIds['swarm-status-glyph'].innerHTML.includes('#22c55e'), 'hero ring turns 100% green (#22c55e)');
assert(domIds['sw-step-bar'].getAttribute('aria-valuenow') === '100', 'step bar reaches 100%');
assert(domIds['sw-step-bar'].querySelectorAll('.is-ok').length === 10 && !domIds['sw-step-bar'].innerHTML.includes('is-skipped'), 'all 10 step segments green with 0 ghost segments');
tasks13.t_act_9.status = 'active';
tasks13.t_act_10.status = 'reported';

// 2. Ghost node rendering in graph + list + N.fmt.isGhostTaskStatus override check.
tasks13.t_ghost_byp = {
  name: 't_ghost_byp', status: 'bypassed', bypassed_by_task: 't_ghost_skip', bypassed_by_gate: 'gate_rel',
  lifecycle_receipt: { version: 1, from_status: 'waiting_deps', to_status: 'bypassed', actor: 'coordinator', signature: '1122334455667788' },
};
tasks13.t_unclaimed = { name: 't_unclaimed', status: 'unclaimed', owned_paths: ['pkg/a.go'] };
tasks13.t_held = { name: 't_held', status: 'waiting_hold', hold_reason: 'wait for <img src=x onerror=alert(1)>' };
order13.push('t_ghost_byp', 't_unclaimed', 't_held');
N.swarm.renderSubTab('overview');
const byKey = Object.fromEntries((lastGraphPayload?.nodes || []).map((n) => [n.id, n]));
assert(byKey.t_ghost_skip?.bucket === 'skipped' && byKey.t_ghost_skip?.isGhost === true, 'graph renders skipped ghost node');
assert(byKey.t_ghost_cancel?.bucket === 'cancelled' && byKey.t_ghost_cancel?.isGhost === true, 'graph renders cancelled ghost node');
assert(byKey.t_ghost_sup?.bucket === 'superseded' && byKey.t_ghost_sup?.subtitle.includes('Superseded → t_acc_1'), 'graph renders superseded ghost node');
assert(byKey.t_ghost_byp?.bucket === 'bypassed' && byKey.t_ghost_byp?.subtitle.includes('Bypassed · gate_rel'), 'graph renders bypassed ghost node');
assert(byKey.t_held?.subtitle === 'Held', 'graph renders Held subtitle');
let customGhostCalled = 0;
N.fmt.isGhostTaskStatus = (s) => { customGhostCalled += 1; return ['skipped', 'cancelled', 'superseded', 'bypassed'].includes(String(s || '').toLowerCase()); };
assert(N.swarm.isGhostStatus('superseded') === true && customGhostCalled >= 1, 'isGhostStatus delegates to N.fmt.isGhostTaskStatus');
delete N.fmt.isGhostTaskStatus;
assert(N.swarm.isGhostStatus('bypassed') === true && N.swarm.isGhostStatus('active') === false, 'isGhostStatus local fallback works');

// 3. Slide-Out Inspector: orphan_hints banner, Skip/Cascade/Hold/Resume, two-step Cancel, Ghost links & receipt, XSS hygiene.
const runAsync = (fn) => {
  const p = fn();
  p.catch((e) => { if (typeof process !== 'undefined') { console.error(e); process.exit(1); } });
  runPromise(p);
};
runAsync(async () => {
  installDirectApi();
  N.state.activeOrphanHints = [{
    task_name: 't_unclaimed', status: 'unclaimed',
    covered_by_tasks: ['t_acc_1'], covered_paths: ['pkg/<img src=x>.go'],
  }];
  N.state.selectedSwarmItem = { kind: 'task', id: 't_unclaimed' };
  N.swarm.renderDetailInspector();
  const bodyEl = domIds['sw-detail-body'];
  assert(bodyEl.innerHTML.includes('sw-orphan-hint-banner') && bodyEl.innerHTML.includes('Skip as superseded'), 'orphan_hints banner rendered');
  assert(!bodyEl.innerHTML.includes('<img src=x>') && bodyEl.innerHTML.includes('&lt;img src=x&gt;'), 'orphan covered_paths strictly escaped');
  assert(bodyEl.innerHTML.includes('Skip task') && bodyEl.innerHTML.includes('Also bypass downstream') && bodyEl.innerHTML.includes('Hold'), 'Skip + Cascade + Hold controls rendered');

  // One-click Skip as superseded (direct N.api.skipTask)
  bodyEl.querySelector('#btn-sw-skip-superseded').click();
  await Promise.resolve();
  assert(apiCalls.at(-1)?.fn === 'skipTask' && apiCalls.at(-1)?.name === 't_unclaimed' && apiCalls.at(-1)?.body?.superseded_by?.[0] === 't_acc_1', 'Skip as superseded calls N.api.skipTask with superseded_by');

  // Skip task with Also bypass downstream checked + postJson fallback
  removeDirectApi();
  bodyEl.querySelector('#chk-sw-task-cascade').checked = true;
  bodyEl.querySelector('#btn-sw-task-skip').click();
  await Promise.resolve();
  assert(postCalls.at(-1)?.url === '/api/swarms/swm-dag/tasks/t_unclaimed/skip?view=ui' && postCalls.at(-1)?.body?.cascade === true, 'Skip task falls back to postJson with cascade=true');

  // Hold task (direct N.api.holdTask)
  installDirectApi();
  bodyEl.querySelector('#btn-sw-task-hold').click();
  await Promise.resolve();
  assert(apiCalls.at(-1)?.fn === 'holdTask' && apiCalls.at(-1)?.name === 't_unclaimed', 'Hold calls N.api.holdTask');

  // Held task shows Resume + escaped hold_reason
  N.state.selectedSwarmItem = { kind: 'task', id: 't_held' };
  N.swarm.renderDetailInspector();
  assert(bodyEl.innerHTML.includes('Resume') && !bodyEl.innerHTML.includes('id="btn-sw-task-hold"'), 'Held task shows Resume instead of Hold');
  assert(!bodyEl.innerHTML.includes('<img src=x onerror=alert(1)>') && bodyEl.innerHTML.includes('&lt;img src=x onerror=alert(1)&gt;'), 'hold_reason strictly escaped');
  bodyEl.querySelector('#btn-sw-task-resume').click();
  await Promise.resolve();
  assert(apiCalls.at(-1)?.fn === 'resumeTask' && apiCalls.at(-1)?.name === 't_held', 'Resume calls N.api.resumeTask');

  // Active task shows Cancel task with inline two-step confirm ("Cancel & release leases")
  N.state.selectedSwarmItem = { kind: 'task', id: 't_act_9' };
  N.swarm.renderDetailInspector();
  assert(bodyEl.innerHTML.includes('Cancel task') && bodyEl.innerHTML.includes('Cancel &amp; release leases'), 'Active task renders two-step Cancel controls');
  const cancelConfirmBox = bodyEl.querySelector('#sw-task-cancel-confirm');
  assert(cancelConfirmBox.classList.contains('hidden'), 'two-step cancel confirm starts hidden');
  const callsBeforeArm = apiCalls.length;
  bodyEl.querySelector('#btn-sw-task-cancel').click();
  assert(!cancelConfirmBox.classList.contains('hidden') && apiCalls.length === callsBeforeArm, 'first Cancel click reveals inline confirm without firing API');
  bodyEl.querySelector('#btn-sw-task-cancel-confirm').click();
  await Promise.resolve();
  assert(apiCalls.at(-1)?.fn === 'cancelTask' && apiCalls.at(-1)?.name === 't_act_9', 'Cancel & release leases calls N.api.cancelTask');

  // Reported task also gets Cancel task & postJson fallback
  removeDirectApi();
  N.state.selectedSwarmItem = { kind: 'task', id: 't_act_10' };
  N.swarm.renderDetailInspector();
  bodyEl.querySelector('#btn-sw-task-cancel').click();
  bodyEl.querySelector('#btn-sw-task-cancel-confirm').click();
  await Promise.resolve();
  assert(postCalls.at(-1)?.url === '/api/swarms/swm-dag/tasks/t_act_10/cancel?view=ui', 'Cancel task falls back to postJson');

  // Terminal ghost tasks: Superseded by / Bypassed by links + signed receipt + strict XSS escaping
  N.state.selectedSwarmItem = { kind: 'task', id: 't_ghost_sup' };
  N.swarm.renderDetailInspector();
  assert(bodyEl.innerHTML.includes('Superseded by') && bodyEl.innerHTML.includes('data-jump-task="t_acc_1"'), 'Superseded by jump link rendered');
  assert(bodyEl.innerHTML.includes('Signed receipt') && bodyEl.innerHTML.includes('cafe…ffaa'), 'Signed receipt status & hex edge rendered');
  assert(!bodyEl.innerHTML.includes('id="btn-sw-task-skip"') && !bodyEl.innerHTML.includes('id="btn-sw-task-cancel"'), 'no surgery buttons on terminal ghost task');

  N.state.selectedSwarmItem = { kind: 'task', id: 't_ghost_byp' };
  N.swarm.renderDetailInspector();
  assert(bodyEl.innerHTML.includes('Bypassed by') && bodyEl.innerHTML.includes('data-jump-task="t_ghost_skip"') && bodyEl.innerHTML.includes('data-jump-accord="gate_rel"'), 'Bypassed by task & accord links rendered');
  assert(bodyEl.innerHTML.includes('Signed receipt'), 'Bypassed task shows signed receipt');

  N.state.selectedSwarmItem = { kind: 'task', id: 't_ghost_skip' };
  N.swarm.renderDetailInspector();
  assert(!bodyEl.innerHTML.includes('<img src=x onerror=alert(1)>') && !bodyEl.innerHTML.includes('<script>'), 'ghost reason & receipt actor strictly escaped');

  // 4. Mission Sheet dropdown: effective counts, ×N cancelled folding, hover Archive button + Archived (N) chip
  installDirectApi();
  N.state.swarms = [
    {
      swarm_id: 'swm-dag', title: 'Wave 3 Parity', status: 'active', updated_at: '2026-12-11T10:10:00Z',
      task_count: 13, effective_task_count: 10, accepted_tasks: 8, skipped_tasks: 3, active_tasks: 2,
      blocked_tasks: 0, failed_tasks: 0, issue_count: 0, member_count: 2,
      task_buckets: ['ok', 'ok', 'ok', 'ok', 'ok', 'ok', 'ok', 'ok', 'running', 'running'],
    },
    { swarm_id: 'swm-c3', title: 'Wave 3 Rollout <bad>', status: 'cancelled', updated_at: '2026-12-11T09:03:00Z', task_count: 2, effective_task_count: 0, skipped_tasks: 2, member_count: 1 },
    { swarm_id: 'swm-c2', title: 'Wave 3 Rollout <bad>', status: 'cancelled', updated_at: '2026-12-11T09:02:00Z', task_count: 2, effective_task_count: 0, skipped_tasks: 2, member_count: 1 },
    { swarm_id: 'swm-c1', title: 'Wave 3 Rollout <bad>', status: 'cancelled', updated_at: '2026-12-11T09:01:00Z', task_count: 2, effective_task_count: 0, skipped_tasks: 2, member_count: 1 },
    { swarm_id: 'swm-done', title: 'Clean Release', status: 'completed', updated_at: '2026-12-11T08:00:00Z', task_count: 4, effective_task_count: 3, accepted_tasks: 3, skipped_tasks: 1, issue_count: 0, member_count: 2, task_buckets: ['ok', 'ok', 'ok'] },
    { swarm_id: 'swm-arch', title: 'Old Archived Run', status: 'completed', archived: true, updated_at: '2026-12-11T07:00:00Z', task_count: 2, effective_task_count: 2, accepted_tasks: 2, member_count: 1 },
  ];
  N.state.switcherFilter = 'all';
  N.swarm.renderSwitcherList();
  const barEl = domIds['swarm-switcher-bar'];
  const listEl = domIds['swarm-switcher-list'];
  assert(barEl.innerHTML.includes('All 5') && barEl.innerHTML.includes('Issues 0') && barEl.innerHTML.includes('Done 1') && barEl.innerHTML.includes('Archived (1)'), 'switcher triage bar shows Archived (1) and excludes archived from All');
  assert(listEl.innerHTML.includes('8/10 · 3 skipped') && listEl.innerHTML.includes('80%'), 'switcher card shows effective_task_count 8/10 · 3 skipped');
  assert(!listEl.innerHTML.includes('Old Archived Run'), 'archived swarm hidden from All filter');
  assert(!listEl.innerHTML.includes('<bad>') && listEl.innerHTML.includes('&lt;bad&gt;'), 'folded cancel title strictly escaped');
  assert(listEl.innerHTML.includes('×3 cancelled') && !listEl.innerHTML.includes('data-switch-swarm="swm-c2"'), '3 consecutive same-title cancelled runs folded into ×3 cancelled stack pill');

  // Click ×3 cancelled stack pill to expand -> reveals swm-c1/c2/c3; click again to fold
  listEl.querySelector('[data-cancel-stack]').click();
  assert(listEl.innerHTML.includes('data-switch-swarm="swm-c1"') && listEl.innerHTML.includes('data-switch-swarm="swm-c2"') && listEl.innerHTML.includes('data-switch-swarm="swm-c3"'), 'clicking ×3 cancelled stack expands all 3 runs');
  listEl.querySelector('[data-cancel-stack]').click();
  assert(!listEl.innerHTML.includes('data-switch-swarm="swm-c2"'), 'second click folds ×3 cancelled stack back');

  const flushTicks = async () => { for (let i = 0; i < 4; i++) await Promise.resolve(); };
  // Hover Archive button calls N.api.archiveSwarm and moves swarm to Archived (2)
  const archBtn = listEl.querySelector('[data-archive-swarm="swm-done"]');
  assert(Boolean(archBtn), 'Archive button rendered on switcher card');
  archBtn.click();
  await flushTicks();
  assert(apiCalls.at(-1)?.fn === 'archiveSwarm' && apiCalls.at(-1)?.id === 'swm-done' && apiCalls.at(-1)?.archived === true, 'Archive button calls N.api.archiveSwarm(id, true)');
  assert(barEl.innerHTML.includes('Archived (2)') && !listEl.innerHTML.includes('Clean Release'), 'archiving updates Archived (2) chip and hides card from All');

  // Switch to Archived (2) chip and verify Unarchive fallback to postJson
  barEl.querySelector('[data-switcher-filter="archived"]').click();
  assert(listEl.innerHTML.includes('Old Archived Run') && listEl.innerHTML.includes('Clean Release') && listEl.innerHTML.includes('Unarchive'), 'Archived chip displays archived swarms with Unarchive action');
  removeDirectApi();
  listEl.querySelector('[data-archive-swarm="swm-done"]').click();
  await flushTicks();
  assert(postCalls.at(-1)?.url === '/api/swarms/swm-done/archive?view=ui' && postCalls.at(-1)?.body?.archived === false, 'Unarchive falls back to postJson({ archived: false })');
  assert(barEl.innerHTML.includes('Archived (1)'), 'Unarchiving decrements Archived (1)');
});
`
	runJSHarness(t, "board_dag_surgery",
		withOptionalStore(appJSFamilyModules("format", "api", "ui", "swarm")...),
		true, prelude, body)
}

func TestStore_ReactiveSSERuntimeIntegration(t *testing.T) {
	if !hasEmbeddedStore() {
		t.Skip("assets/js/00_store.js not embedded in this build")
	}
	prelude := `
globalThis.URLSearchParams ??= function (raw) {
  this._map = {};
  String(raw || '').replace(/^\?/, '').split('&').filter(Boolean).forEach((kv) => {
    const i = kv.indexOf('='), k = i >= 0 ? kv.slice(0, i) : kv, v = i >= 0 ? kv.slice(i + 1) : '';
    if (k) this._map[decodeURIComponent(k)] = decodeURIComponent(v);
  });
  this.get = (k) => (Object.prototype.hasOwnProperty.call(this._map, k) ? this._map[k] : null);
  this.set = (k, v) => { this._map[k] = String(v); };
  this.toString = () => Object.keys(this._map).map((k) => encodeURIComponent(k) + '=' + encodeURIComponent(this._map[k])).join('&');
};
globalThis.AbortController ??= class {
  constructor() { this.signal = { aborted: false, addEventListener() {}, removeEventListener() {} }; }
  abort() { this.signal.aborted = true; }
};
const byIdMap = (globalThis.__domById = {});
function mkClassList() {
  const s = new Set();
  return {
    add: (...c) => c.forEach((x) => x && s.add(x)),
    remove: (...c) => c.forEach((x) => s.delete(x)),
    toggle: (c, f) => { if (f === undefined) { if (s.has(c)) { s.delete(c); return false; } s.add(c); return true; } if (f) s.add(c); else s.delete(c); return Boolean(f); },
    contains: (c) => s.has(c),
  };
}
function ensureEl(id, tag = 'div') {
  if (id && byIdMap[id]) return byIdMap[id];
  const ls = {};
  const el = {
    id: id || '', tagName: tag.toUpperCase(), dataset: {}, style: {}, value: '', disabled: false, open: false,
    scrollTop: 0, scrollHeight: 100, clientHeight: 100, children: [], parentNode: null, title: '',
    innerHTML: '', textContent: '', classList: mkClassList(),
    setAttribute(k, v) { el['attr_' + k] = String(v); },
    getAttribute(k) { return el['attr_' + k] ?? null; },
    removeAttribute(k) { delete el['attr_' + k]; },
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    click() { for (const fn of (ls.click || [])) fn({ type: 'click', target: el, preventDefault() {}, stopPropagation() {} }); },
    appendChild(c) { el.children.push(c); c.parentNode = el; return c; },
    removeChild(c) { const i = el.children.indexOf(c); if (i >= 0) el.children.splice(i, 1); },
    insertBefore(c, ref) {
      if (ref !== null && ref !== undefined && ref.parentNode !== el) {
        throw new Error("Failed to execute 'insertBefore' on 'Node': The node before which the new node is to be inserted is not a child of this node.");
      }
      if (c && c.parentNode && c.parentNode !== el && c.parentNode.removeChild) c.parentNode.removeChild(c);
      const idx = ref ? el.children.indexOf(ref) : -1;
      if (idx >= 0) el.children.splice(idx, 0, c);
      else if (!el.children.includes(c)) el.children.push(c);
      if (c) c.parentNode = el;
      return c;
    },
    contains(o) { return o === el; }, closest() { return null; }, querySelector() { return null; }, querySelectorAll() { return []; },
    getBoundingClientRect() { return { width: 800, height: 600, top: 0, left: 0, right: 800, bottom: 600 }; },
    getBBox() { return { x: 0, y: 0, width: 120, height: 40 }; },
    focus() {}, scrollIntoView() {},
  };
  if (id) byIdMap[id] = el;
  return el;
}
globalThis.ensureEl = ensureEl;
globalThis.document = {
  activeElement: null, body: ensureEl('body'), hidden: false,
  addEventListener() {}, removeEventListener() {},
  getElementById: (id) => byIdMap[id] || null,
  querySelector: (s) => (s.startsWith('#') ? byIdMap[s.slice(1)] || null : null),
  querySelectorAll: () => [],
  createElement: (tag) => ensureEl('', tag),
  createElementNS: (_ns, tag) => ensureEl('', tag),
};
globalThis.localStorage ??= (() => { const m = {}; return { getItem: (k) => m[k] ?? null, setItem: (k, v) => { m[k] = String(v); } }; })();
globalThis.requestAnimationFrame ??= (fn) => { try { fn(); } catch (_) {} return 1; };
globalThis.setInterval ??= () => 1;
globalThis.clearInterval ??= () => {};
globalThis.CSS ??= { escape: (x) => String(x) };
globalThis.addEventListener ??= () => {};
const mockSwarms = {
  'swm-a': {
    swarm: {
      swarm_id: 'swm-a', title: 'Swarm Alpha', status: 'active', board_seq: 2, updated_at: '2026-12-11T19:00:00Z',
      task_order: ['ta1'],
      tasks: { ta1: { name: 'ta1', status: 'active', assignee: 'alice' } },
      members: { coordinator: { name: 'coordinator', role: 'coordinator', state: 'working' }, alice: { name: 'alice', role: 'worker', state: 'working', model_label: 'Gemini 4' } },
      accord_order: [], accords: {}, attention: [],
    },
    ready_tasks: [],
    blackboard_count: 1,
    board: [{ seq: 1, kind: 'chat', author: 'alice', channel: 'dev', text: 'alpha-1' }, { seq: 2, kind: 'commitment', action: 'work_reported', author: 'alice', task_name: 'ta1', text: 'alpha-2' }],
    bb: [{ swarm_id: 'swm-a', id: 'bb-a1', seq: 1, kind: 'contract', domain: 'sse', title: 'Alpha Contract', body: 'ok', author: 'alice', status: 'open', entry_sha256: 'aa11' }],
  },
  'swm-b': {
    swarm: {
      swarm_id: 'swm-b', title: 'Swarm Beta', status: 'active', board_seq: 1, updated_at: '2026-12-11T19:00:00Z',
      task_order: ['tb1'],
      tasks: { tb1: { name: 'tb1', status: 'accepted', assignee: 'bob' } },
      members: { coordinator: { name: 'coordinator', role: 'coordinator', state: 'waiting' }, bob: { name: 'bob', role: 'worker', state: 'waiting', model_label: 'Flash Next' } },
      accord_order: [], accords: {}, attention: [],
    },
    ready_tasks: [],
    blackboard_count: 1,
    board: [{ seq: 1, kind: 'chat', author: 'bob', channel: 'ops', text: 'beta-1' }],
    bb: [{ swarm_id: 'swm-b', id: 'bb-b1', seq: 1, kind: 'hazard', domain: 'db', title: 'Beta Hazard', body: 'warn', author: 'bob', status: 'open', entry_sha256: 'bb22' }],
  },
};
const resp = (obj) => Promise.resolve({ ok: true, status: 200, headers: { get: () => 'application/json' }, text: async () => JSON.stringify(obj), json: async () => obj });
globalThis.fetch = (url) => {
  const u = String(url);
  if (u === '/api/swarms') return resp({ swarms: [
    { swarm_id: 'swm-a', title: 'Swarm Alpha', status: 'active', board_seq: 2, task_count: 1, accepted_tasks: 0, member_count: 2, blackboard_count: 1 },
    { swarm_id: 'swm-b', title: 'Swarm Beta', status: 'active', board_seq: 1, task_count: 1, accepted_tasks: 1, member_count: 2, blackboard_count: 1 },
  ] });
  if (u.includes('/conversations/') && u.includes('/swarm')) return resp({ swarm: mockSwarms['swm-a'].swarm, ready_tasks: [], blackboard_count: 1 });
  if (/\/api\/swarms\/(swm-[ab])(?:\?.*)?$/.test(u)) return resp({ swarm: mockSwarms[RegExp.$1].swarm, ready_tasks: [], blackboard_count: mockSwarms[RegExp.$1].blackboard_count });
  if (/\/api\/swarms\/(swm-[ab])\/board/.test(u)) return resp({ entries: mockSwarms[RegExp.$1].board, head_seq: mockSwarms[RegExp.$1].swarm.board_seq });
  if (/\/api\/swarms\/(swm-[ab])\/blackboard/.test(u)) return resp({ entries: mockSwarms[RegExp.$1].bb });
  if (/\/api\/swarms\/(swm-[ab])\/usage/.test(u)) return resp({ total: { input_tokens: 100 }, breakdown: [] });
  if (u.startsWith('/api/workspaces')) return resp({ workspaces: [] });
  if (u === '/api/models') return resp({ models: [{ model_enum: 'MODEL_GEMINI_FLASH_NEXT', label: 'Flash Next', symbol: 'Fl' }] });
  if (u === '/api/prefs') return resp({});
  return resp({});
};
globalThis.window.location = { search: '?view=aux&swarm=swm-a', hash: '', pathname: '/' };
`
	body := `
runPromise((async () => {
const N = window.__nectere;
const byId = globalThis.__domById;
const tabSw = ensureEl('tab-swarm');
tabSw.classList.add('active');
for (const id of [
  'subtab-overview', 'subtab-board', 'subtab-members', 'subtab-proofs', 'subtab-blackboard',
  'subtab-board-badge', 'subtab-members-badge', 'subtab-proofs-badge', 'subtab-blackboard-badge',
  'sw-ov-right-pill', 'btn-sw-contextual',
  'swarm-loading', 'swarm-empty', 'swarm-workspace', 'swarm-hero-header', 'swarm-hero-actions',
  'swarm-detached-bar', 'swarm-blockers', 'swarm-details-drawer', 'swarm-lineage-bar', 'swarm-breadcrumb',
  'swarm-v3-badges', 'swarm-title', 'btn-swarm-switcher', 'swarm-switcher-text', 'swarm-switcher-popover',
  'swarm-switcher-bar', 'swarm-switcher-list', 'swarm-status-glyph', 'menu-swarm-finish',
  'btn-swarm-peek-coord', 'btn-prune-branch', 'menu-swarm-prune', 'menu-swarm-details',
  'sw-summary-text', 'sw-summary-elapsed', 'sw-summary-agents', 'sw-summary-peers', 'sw-step-bar',
  'sw-ov-goal', 'sw-ov-goal-wide', 'sw-ov-goal-expanded', 'sw-ov-graph-view', 'sw-ov-list-view',
  'sw-workspace-split', 'sw-inspector-panel', 'sw-inspector-head', 'sw-detail-title',
  'sw-detail-status-pill', 'sw-detail-hmetrics', 'sw-detail-body', 'btn-sw-inspector-chat', 'btn-sw-inspector-close',
  'board-feed', 'board-facet-bar', 'board-channel-pills', 'board-thread-pills', 'board-members-datalist',
  'board-filter-text', 'board-window-bar', 'board-window-info', 'btn-board-show-all', 'btn-board-jump-latest',
  'members-list', 'members-toolbar', 'mem-filter-text',
  'proofs-bar', 'proofs-summary-text', 'btn-run-verify', 'btn-verify-tree', 'proofs-list', 'proofs-v3-strip',
  'blackboard-list', 'btn-bb-ancestors', 'bb-filter-text', 'btn-sw-tokens', 'sw-tokens-popover',
  'freshness-anchor', 'app-topbar', 'connection-banner', 'connection-banner-text',
  'freshness-mesh-badge', 'freshness-mesh-section', 'freshness-mesh-summary', 'freshness-mesh-alert', 'freshness-mesh-peers',
  'freshness-popover', 'btn-popover-refresh-creds', 'outage-banner', 'outage-text', 'last-sync-text',
  'swarm-svg', 'swarm-graph-box', 'swarm-graph-empty',
]) ensureEl(id);
byId['subtab-overview'].classList.add('active');
byId['swarm-switcher-popover'].classList.add('hidden');
byId['swarm-hero-header'].parentNode = ensureEl('root-parent');

N.ui.bindStoreSubscriptions?.();
N.swarm.bindEvents();
byId['subtab-board'].classList.add('active');
await N.swarm.refresh();
byId['subtab-board'].classList.remove('active');
await N.swarm.refreshBlackboard(false);
await new Promise((r) => setTimeout(r, 15));

// (a) Blackboard SSE/entry updates #subtab-blackboard-badge without clicking the tab, and updates #blackboard-list when visible.
assert(byId['subtab-blackboard-badge'].textContent === '1', 'initial bb badge 1, got ' + byId['subtab-blackboard-badge'].textContent);
N.store.dispatch(N.actions.blackboardSseEvent({
  swarm_id: 'swm-a',
  blackboard_count: 2,
  entry: { swarm_id: 'swm-a', id: 'bb-a2', seq: 2, kind: 'finding', domain: 'sse', title: 'Alpha Live Finding', body: 'ok', author: 'alice', status: 'open', entry_sha256: 'aa22' },
}));
assert(byId['subtab-blackboard-badge'].textContent === '2', 'bb badge updated reactively to 2 without clicking tab, got ' + byId['subtab-blackboard-badge'].textContent);
byId['subtab-overview'].classList.remove('active');
byId['subtab-blackboard'].classList.add('active');
N.switchSubTab('blackboard');
assert(byId['blackboard-list'].innerHTML.includes('Alpha Live Finding'), 'visible #blackboard-list includes reactive SSE entry');
// Keep subtab-blackboard visible and dispatch a SECOND SSE event with NO switchSubTab/renderSubTab call to prove pure store-subscriber list updates:
N.store.dispatch(N.actions.blackboardSseEvent({
  swarm_id: 'swm-a',
  blackboard_count: 3,
  entry: { swarm_id: 'swm-a', id: 'bb-a3', seq: 3, kind: 'contract', domain: 'sse', title: 'Alpha Live Finding 2', body: 'ok', author: 'alice', status: 'open', entry_sha256: 'aa33' },
}));
assert(byId['subtab-blackboard-badge'].textContent === '3', 'bb badge updated reactively to 3 on second SSE event, got ' + byId['subtab-blackboard-badge'].textContent);
assert(byId['blackboard-list'].innerHTML.includes('Alpha Live Finding 2'), '#blackboard-list updated reactively via store subscription without switchSubTab/renderSubTab');

// (b) Prefs SSE/action updates progress skin & icon pack across hero + switcher.
byId['subtab-blackboard'].classList.remove('active');
byId['subtab-overview'].classList.add('active');
N.switchSubTab('overview');
byId['swarm-switcher-popover'].classList.remove('hidden');
N.swarm.renderSwitcherList();
N.store.dispatch(N.actions.prefsUpdated({ model_icon_pack: 'text', progress_style: 'equalizer' }, { fromServer: true }));
assert(byId['sw-step-bar'].className.includes('style-equalizer') && byId['sw-step-bar'].dataset.progressStyle === 'equalizer', 'hero step bar updated progress style to equalizer');
assert(byId['swarm-switcher-list'].innerHTML.includes('style-equalizer'), 'switcher updated progress style to equalizer');
assert(N.ui.getModelIconPack() === 'text', 'icon pack updated to text');
byId['swarm-switcher-popover'].classList.add('hidden');

// (c) SWARM_SELECTED switches Swarm A -> Swarm B -> Swarm A preserving cached per-swarm blackboard/board slices with zero bleed.
N.store.dispatch(N.actions.swarmSelected('swm-b'));
await N.swarm.refresh();
await N.swarm.refreshBlackboard(false);
await new Promise((r) => setTimeout(r, 15));
N.store.dispatch(N.actions.boardFilterChanged('swm-b', { kind: 'commitment', filterText: 'beta-only' }));
N.store.dispatch(N.actions.blackboardFilterChanged('swm-b', { kind: 'hazard', filterText: 'hazard-only' }));
assert(N.selectors.selectActiveSwarm(N.store.getState())?.swarm_id === 'swm-b', 'swm-b active');

N.store.dispatch(N.actions.swarmSelected('swm-a'));
const stRestored = N.store.getState();
assert(N.selectors.selectActiveSwarm(stRestored)?.swarm_id === 'swm-a', 'swm-a active immediately on SWARM_SELECTED');
assert(N.selectors.selectActiveBoard(stRestored).entries.length === 2, 'swm-a board entries preserved (2)');
assert(N.selectors.selectActiveBoard(stRestored).kind === 'all' && N.selectors.selectActiveBoard(stRestored).filterText === '', 'swm-a board filters isolated from swm-b');
assert(N.selectors.selectActiveBlackboard(stRestored).entries.length === 3, 'swm-a blackboard entries preserved (3)');
assert(N.selectors.selectActiveBlackboard(stRestored).kind === '' && N.selectors.selectActiveBlackboard(stRestored).filterText === '', 'swm-a blackboard filters isolated from swm-b');
assert(byId['subtab-blackboard-badge'].textContent === '3', 'swm-a blackboard badge restored to 3');

// (c2) Proofs badge updates reactively via Redux store (PROOFS_LOADED + swarm switch) and completed swarms omit floating "Verify proofs" button.
N.store.dispatch(N.actions.proofsLoaded('swm-a', { all_verified: true, total_checked: 4, items: [{}, {}, {}, {}] }));
assert(byId['subtab-proofs-badge'].textContent === '4', 'swm-a proofs badge updated reactively to 4, got ' + byId['subtab-proofs-badge'].textContent);
N.store.dispatch(N.actions.swarmDetailLoaded({
  swarm_id: 'swm-a', status: 'completed', title: 'Alpha Done', board_seq: 2,
  nexum_goal_id: 'g-a', nexum_plan_head: 'p-a', members: { coordinator: {} }, tasks: {}, accords: {},
}, []));
assert(byId['btn-sw-contextual'].textContent !== 'Verify proofs' && byId['sw-ov-right-pill'].classList.contains('hidden'), 'completed swarm must not render floating Verify proofs button');

// (d) Two identical meshLoaded dispatches trigger only 1 mesh summary render.
const sumEl = byId['freshness-mesh-summary'];
let sumWrites = 0;
let sumHtml = sumEl.innerHTML || '';
Object.defineProperty(sumEl, 'innerHTML', {
  configurable: true,
  get: () => sumHtml,
  set: (v) => { sumWrites += 1; sumHtml = String(v); },
});
const snap = {
  configured: true, count: 1, online_count: 1, eligible_count: 1,
  peers: [{ peer_number: 'p1', host_label: 'h1', state: 'online', free_slots: 2, max_local_workers: 4, rtt_ms: 10 }],
};
N.store.dispatch(N.actions.meshLoaded(JSON.parse(JSON.stringify(snap)), '', 1000));
assert(sumWrites === 1, 'first meshLoaded rendered summary once, got ' + sumWrites);
N.store.dispatch(N.actions.meshLoaded(JSON.parse(JSON.stringify(snap)), '', 2000));
assert(sumWrites === 1, 'second identical meshLoaded triggered zero extra renders, got ' + sumWrites);
})());
`
	runJSHarness(t, "store_reactive_sse_integ",
		appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm", "boot"),
		true, prelude, body)
}

func TestModelFormatting_GenericAndDataDriven(t *testing.T) {
	body := `
const fmt = window.__nectere.fmt;
const bLite = fmt.resolveModelBadge('Gemini Flash Lite', [], 'elements');
assert(bLite.kind === 'flash-next' && bLite.tone === 'lite' && bLite.text === 'lite' && bLite.isNext === false, 'flash-lite badge');
assert(fmt.resolveGyroKey(bLite) === 'flash-lite', 'flash-lite gyro key');
assert(fmt.ELEMENT_PLASMA['flash-lite'].z === 1 && fmt.ELEMENT_PLASMA['flash-lite'].shells.length === 1, 'flash-lite single orbiter');
const bFlash = fmt.resolveModelBadge('Gemini Flash Next', [], 'elements');
assert(bFlash.kind === 'flash-next' && bFlash.tone === 'flash' && bFlash.text === 'flash' && bFlash.isNext === true, 'flash-next badge');
assert(fmt.resolveGyroKey(bFlash) === 'flash-next:next', 'flash-next gyro key');
const bFlashText = fmt.resolveModelBadge('Gemini Flash Next', [], 'text');
assert(bFlashText.kind === 'pill' && bFlashText.isNext === false, 'text pack suppresses isNext');
const bProNext = fmt.resolveModelBadge('Gemini Pro Next', [], 'elements');
assert(bProNext.kind === 'pro-next' && bProNext.tone === 'pro' && bProNext.isNext === true, 'pro-next badge');
assert(fmt.resolveGyroKey(bProNext) === 'pro-next:next', 'pro-next gyro key');
const bPro = fmt.resolveModelBadge('Gemini Pro Max', [], 'elements');
assert(bPro.kind === 'pro-next' && bPro.tone === 'pro' && bPro.text === 'pro-max' && bPro.isNext === false, 'pro-max badge');
const bArNext = fmt.resolveModelBadge('Gemini Ar Next', [], 'physics');
assert(bArNext.key === 'ar' && bArNext.isNext === true && fmt.resolveGyroKey(bArNext) === 'ar:next', 'element next gyro key');
const bArgonBase = fmt.resolveModelBadge('Gemini Argon', [], 'elements');
const bArgonNext = fmt.resolveModelBadge('Gemini Argon Next', [], 'elements');
assert(bArgonNext.key === bArgonBase.key && bArgonNext.symbol === bArgonBase.symbol && bArgonNext.isNext === true, 'named element next preserves stem');
assert(fmt.resolveGyroKey(bArgonNext) === bArgonBase.key + ':next', 'named element next gyro key');
const bOpus = fmt.resolveModelBadge('Claude Opus (High)', [], 'elements');
assert(bOpus.kind === 'cathedral' && bOpus.key === 'opus' && bOpus.tone === 'opus' && bOpus.symbol === 'Op' && bOpus.isNext === false, 'opus cathedral badge');
const bSonnet = fmt.resolveModelBadge('Claude Sonnet (Medium)', [], 'elements');
assert(bSonnet.kind === 'cathedral' && bSonnet.key === 'sonnet' && bSonnet.tone === 'sonnet' && bSonnet.symbol === 'So', 'sonnet cathedral badge');
const bHaiku = fmt.resolveModelBadge('Claude Haiku', [], 'elements');
assert(bHaiku.kind === 'cathedral' && bHaiku.key === 'haiku' && bHaiku.tone === 'haiku' && bHaiku.symbol === 'Ha', 'haiku cathedral badge');
fmt.setModelIconAliases({ synthalpha: 'lancet', synthomega: 'octagram' });
const bAliasA = fmt.resolveModelBadge('Claude SynthAlpha 5.2 (High)', [], 'physics');
const bAliasB = fmt.resolveModelBadge('Claude SynthOmega (Max)', [], 'physics');
const bAliasNoSub = fmt.resolveModelBadge('Claude Unsynthalpha (Low)', [], 'physics');
assert(bAliasA.kind === 'cathedral' && bAliasA.key === 'lancet' && bAliasA.tone === 'lancet', 'overlay alias maps to lancet');
assert(bAliasB.kind === 'cathedral' && bAliasB.key === 'octagram' && bAliasB.tone === 'octagram', 'overlay alias maps to octagram');
assert(bAliasNoSub.kind === '3p', 'overlay alias requires whole-word match');
const bMetaIcon = fmt.resolveModelBadge({ model_enum: 'MODEL_SYNTH_OVERRIDE', model_label: 'Custom Synth' }, [{ model_enum: 'MODEL_SYNTH_OVERRIDE', label: 'Custom Synth', icon: 'star-rose' }], 'physics');
assert(bMetaIcon.kind === 'cathedral' && bMetaIcon.key === 'octagram', 'meta.icon canonicalizes star-rose to octagram');
fmt.setModelIconAliases({});
const bAstra = fmt.resolveModelBadge('gpt-6.3-astra', [], 'physics');
assert(bAstra.kind === 'celestial' && bAstra.key === 'astra' && bAstra.tone === 'astra' && bAstra.text === 'astra' && bAstra.symbol === '✧', 'astra celestial badge');
const bSol = fmt.resolveModelBadge('OpenAI GPT-6.2 Sol (High)', [], 'elements');
assert(bSol.kind === 'celestial' && bSol.key === 'sol' && bSol.tone === 'sol' && bSol.text === 'sol' && bSol.symbol === '☉', 'sol celestial badge');
const bTerra = fmt.resolveModelBadge('gpt-6.1-terra', [], 'physics');
assert(bTerra.kind === 'celestial' && bTerra.key === 'terra' && bTerra.tone === 'terra' && bTerra.text === 'terra' && bTerra.symbol === '⊕', 'terra celestial badge');
const bLuna = fmt.resolveModelBadge('gpt-6-luna', [], 'physics');
assert(bLuna.kind === 'celestial' && bLuna.key === 'luna' && bLuna.tone === 'luna' && bLuna.text === 'luna' && bLuna.symbol === '☾', 'luna celestial badge');
const bAstraText = fmt.resolveModelBadge('gpt-6.3-astra', [], 'text');
assert(bAstraText.kind === 'pill' && bAstraText.text === 'astra', 'astra text pill');
const bGpt5 = fmt.resolveModelBadge('gpt-5.4', [], 'physics');
assert(bGpt5.kind === '3p' && bGpt5.symbol === 'GP', 'non-celestial gpt stays 3p');
const bCustom = fmt.resolveModelBadge('Aurora (XHigh)', [], 'elements');
const bCustomLow = fmt.resolveModelBadge('Aurora (Low)', [], 'elements');
assert(bCustom.kind === 'element' && bCustom.symbol === 'Au' && bCustom.tone === bCustomLow.tone, 'custom family deterministic tone & symbol');
const bEnum = fmt.resolveModelBadge({ model_enum: 'MODEL_CUSTOM_ENGINE_HIGH' }, [], 'elements');
assert(bEnum.fullLabel === 'Custom Engine (High)' && bEnum.symbol === 'CE', 'humanized enum fallback');
assert(fmt.shortBucketLabel('google-flash-lite') === 'flash-lite', 'shortBucketLabel google-flash-lite');
assert(fmt.shortBucketLabel('google-pro') === 'pro', 'shortBucketLabel google-pro');
assert(fmt.shortBucketLabel('anthropic-3p') === '3p', 'shortBucketLabel anthropic-3p');
assert(fmt.shortBucketLabel('custom-pool-v2') === 'custom-pool', 'shortBucketLabel custom-pool-v2');
assert(fmt.redactPaths('/home/user/repo/a.go') === '…/repo/a.go', 'redactPaths home');
`
	runJSHarness(t, "model_formatting_generic",
		appJSFamilyModules("format"),
		false, jsDOMShim+"\nglobalThis.window = globalThis;\n", body)
}

func TestCelestialBadges_LazyInitAndStaticFallback(t *testing.T) {
	body := `
const N = window.__nectere;
assert(N._graphCelestial && typeof N._graphCelestial.draw === 'function', 'celestial module exported');
assert(N._graphCelestial.isInitialized() === false, 'celestial atlases stay uninitialized until first draw');
for (const name of ['gpt-6.3-astra', 'gpt-6.2-sol', 'gpt-6.1-terra', 'gpt-6-luna']) {
  const badge = N.fmt.resolveModelBadge(name, [], 'elements');
  assert(badge.kind === 'celestial', name + ' resolves to celestial');
  const host = document.createElementNS('http://www.w3.org/2000/svg', 'g');
  const dims = N.graph.populateModelBadge(host, badge, { variant: 'node' });
  assert(dims.w === 24 && dims.h === 24, name + ' static badge stays 24x24');
  assert(host.getAttribute('data-model-tone') === badge.key, name + ' sets tone');
  assert((host.children || []).length >= 4, name + ' draws bespoke celestial SVG glyph');
}
assert(N._graphCelestial.isInitialized() === false, 'static elements pack must not initialize raster atlases');
assert(N._graphCelestial.draw({}, 24, 'terra', 0, 0, false, 1) === false, 'draw returns false cleanly without 2d canvas imageData');
`
	runJSHarness(t, "celestial_badges_lazy_fallback",
		appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"),
		false, graphDOMShim, body)
}

func TestCathedralAndTierBadges_RenderAndStaticFallback(t *testing.T) {
	body := `
const N = window.__nectere;
const cat = N._graphCathedral;
assert(cat && typeof cat.draw === 'function' && typeof cat.drawQuasar === 'function' && typeof cat.drawBolt === 'function' && typeof cat.drawCornerFold === 'function', 'cathedral renderer exported');
assert(cat.draw({}, 24, 'opus', 0, false, 1) === false, 'cathedral draw returns false cleanly without radial gradient');
assert(cat.drawQuasar({}, 24, 0, false, 1) === false, 'quasar draw returns false cleanly without radial gradient');
assert(cat.drawBolt({}, 12, 12, 24, [20, 184, 166], [94, 234, 212], [240, 253, 250], '#f0fdfa', true) === false, 'bolt draw returns false cleanly without radial gradient');
assert(cat.drawCornerFold({}, 24, [251, 191, 36]) === false, 'corner fold returns false cleanly without beginPath');

N.fmt.setModelIconAliases({ synthalpha: 'lancet', synthomega: 'octagram' });
try {
  for (const [label, wantKey] of [
    ['Claude SynthOmega', 'octagram'],
    ['Claude Opus 5.5', 'opus'],
    ['Claude SynthAlpha 5.2', 'lancet'],
    ['Claude Sonnet 4.5', 'sonnet'],
    ['Claude Haiku 4.5', 'haiku'],
  ]) {
    const badge = N.fmt.resolveModelBadge(label, [], 'elements');
    assert(badge.kind === 'cathedral' && badge.key === wantKey, label + ' resolves to ' + wantKey);
    const host = document.createElementNS('http://www.w3.org/2000/svg', 'g');
    const dims = N.graph.populateModelBadge(host, badge, { variant: 'node', allowGyro: false });
    assert(dims.w === 24 && dims.h === 24, wantKey + ' static badge is 24x24');
    assert(host.getAttribute('data-model-tone') === wantKey, wantKey + ' sets tone');
    assert((host.children || []).length >= 4, wantKey + ' renders bespoke SVG glyph');
  }

  const proNext = N.fmt.resolveModelBadge('Gemini Pro Next', [], 'physics');
  const proHost = document.createElementNS('http://www.w3.org/2000/svg', 'g');
  const proDims = N.graph.populateModelBadge(proHost, proNext, { variant: 'node', allowGyro: false });
  assert(proDims.w === 24 && proDims.h === 24, 'pro-next static physics badge is 24x24');
  assert((proHost.children || []).some((el) => el.getAttribute && el.getAttribute('data-next-fold') === 'true'), 'pro-next static badge includes corner fold');

  const proMax = N.fmt.resolveModelBadge('Gemini Pro Max', [], 'physics');
  const proMaxHost = document.createElementNS('http://www.w3.org/2000/svg', 'g');
  N.graph.populateModelBadge(proMaxHost, proMax, { variant: 'node', allowGyro: false });
  assert(!(proMaxHost.children || []).some((el) => el.getAttribute && el.getAttribute('data-next-fold') === 'true'), 'pro-max omits corner fold');

  const lite = N.fmt.resolveModelBadge('Gemini Flash Lite', [], 'physics');
  assert(N.fmt.resolveGyroKey(lite) === 'flash-lite', 'flash-lite gyroKey omits :next');
  const liteHost = document.createElementNS('http://www.w3.org/2000/svg', 'g');
  N.graph.populateModelBadge(liteHost, lite, { variant: 'node', allowGyro: false });
  assert(!(liteHost.children || []).some((el) => el.getAttribute && el.getAttribute('data-next-fold') === 'true'), 'flash-lite omits corner fold');

  const flashNext = N.fmt.resolveModelBadge('Gemini Flash Next', [], 'physics');
  assert(N.fmt.resolveGyroKey(flashNext) === 'flash-next:next', 'flash-next gyroKey includes :next');
  const flashHost = document.createElementNS('http://www.w3.org/2000/svg', 'g');
  N.graph.populateModelBadge(flashHost, flashNext, { variant: 'node', allowGyro: false });
  assert((flashHost.children || []).some((el) => el.getAttribute && el.getAttribute('data-next-fold') === 'true'), 'flash-next includes corner fold');
} finally {
  N.fmt.setModelIconAliases({});
}
`
	runJSHarness(t, "cathedral_and_tier_badges",
		appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"),
		false, graphDOMShim, body)
}

func decodeRecBody(t *testing.T, rec *httptest.ResponseRecorder) []byte {
	t.Helper()
	if strings.EqualFold(rec.Header().Get("Content-Encoding"), "gzip") {
		gr, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
		if err != nil {
			t.Fatalf("gzip.NewReader: %v", err)
		}
		defer gr.Close()
		raw, err := io.ReadAll(gr)
		if err != nil {
			t.Fatalf("gzip read: %v", err)
		}
		return raw
	}
	return rec.Body.Bytes()
}

func TestServer_UIMemoryRoutes_ChunksDetailsAccordsDeltaAndListCache(t *testing.T) {
	t.Setenv("NECTERE_LIVE_ASSETS", "0")
	ctx := context.Background()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-ui-mem-routes"
		c.LS = &stubLS{}
		c.Manager = newEngineMgr(t, c.LS, c.DataDir)
	})
	ts := mustLiveServer(t, h.Handler)

	// 1. Lazy static asset chunk routes + /app.js + /shared-worker.js.
	for _, route := range []string{
		"/app.js",
		"/app-core.js",
		"/app-backdrop.js",
		"/app-celestial.js",
		"/app-workspace-graph.js",
		"/app-panels.js",
		"/app-example.js",
		"/shared-worker.js",
	} {
		req := httptest.NewRequest(http.MethodGet, route, nil)
		req.Header.Set("Accept-Encoding", "gzip")
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status=%d", route, rec.Code)
		}
		if !strings.Contains(rec.Header().Get("Content-Type"), "javascript") {
			t.Fatalf("GET %s content-type=%q", route, rec.Header().Get("Content-Type"))
		}
		etag := rec.Header().Get("ETag")
		if etag == "" {
			t.Fatalf("GET %s missing ETag", route)
		}
		if len(decodeRecBody(t, rec)) == 0 {
			t.Fatalf("GET %s empty body", route)
		}
		req304 := httptest.NewRequest(http.MethodGet, route, nil)
		req304.Header.Set("If-None-Match", etag)
		rec304 := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec304, req304)
		if rec304.Code != http.StatusNotModified {
			t.Fatalf("GET %s ETag 304 got %d", route, rec304.Code)
		}
	}

	// 2. Initialize swarm with L0, accord, and multiple tasks so ?view=ui, /details, /accords/{gate}, delta, and /api/swarms are exercised.
	coordConv := "conv-uimem-coord"
	s1 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "UI Memory Swarm 1",
		GoalPurpose:       "Verify Go wire contract routes",
		CoordinatorConvID: coordConv,
		ConstitutionalL0:  "NEVER leak secrets or bypass witness independence.",
	})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: s1.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: strings.Repeat("worker brief ", 120),
	})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: s1.SwarmID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Brief: "verifier", StartParked: true,
	})
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: coordConv, Name: "t1", Purpose: "first task " + strings.Repeat("details ", 160), Witnesses: []string{"v1"},
	})
	srvMust(t, err)
	_, err = h.Swarms.OpenAccord(swarm.OpenAccordRequest{
		SwarmID: s1.SwarmID, CallerConvID: coordConv, GateID: "gate-arch", Purpose: "Pick architecture",
		Options: []swarm.AccordOptionSpec{{ID: "a", Title: "Option A"}, {ID: "b", Title: "Option B"}},
		Voters:  []string{"w1", "v1"}, Quorum: 2,
	})
	srvMust(t, err)
	_, err = h.Swarms.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, GateID: "gate-arch", OptionID: "a",
		Rationale: strings.Repeat("detailed rationale ", 20),
	})
	srvMust(t, err)
	_, err = h.Swarms.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID: s1.SwarmID, CallerConvID: coordConv, Kind: swarm.BlackboardKindContract, Domain: "wire", Title: "Wire contract", Body: "ok",
	})
	srvMust(t, err)

	authedGet := func(path string, extra map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Sidecar-Token", "tok-ui-mem-routes")
		req.Header.Set("Accept-Encoding", "gzip")
		for k, v := range extra {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		return rec
	}

	// 3. GET /api/swarms/{id}/details (compressed + ETag + 304 + X-Uncompressed-Bytes).
	detRec := authedGet("/api/swarms/"+s1.SwarmID+"/details", nil)
	if detRec.Code != http.StatusOK {
		t.Fatalf("GET /details status=%d body=%s", detRec.Code, detRec.Body.String())
	}
	if detRec.Header().Get("X-Uncompressed-Bytes") == "" || detRec.Header().Get("ETag") == "" {
		t.Fatalf("GET /details missing headers: uncomp=%q etag=%q", detRec.Header().Get("X-Uncompressed-Bytes"), detRec.Header().Get("ETag"))
	}
	if !strings.Contains(detRec.Header().Get("Cache-Control"), "must-revalidate") {
		t.Fatalf("GET /details Cache-Control=%q", detRec.Header().Get("Cache-Control"))
	}
	var detPayload struct {
		ConstitutionalL0 string `json:"constitutional_l0"`
	}
	if err := json.Unmarshal(decodeRecBody(t, detRec), &detPayload); err != nil || !strings.Contains(detPayload.ConstitutionalL0, "NEVER leak secrets") {
		t.Fatalf("GET /details payload=%+v err=%v", detPayload, err)
	}
	if rec304 := authedGet("/api/swarms/"+s1.SwarmID+"/details", map[string]string{"If-None-Match": detRec.Header().Get("ETag")}); rec304.Code != http.StatusNotModified {
		t.Fatalf("GET /details 304 got %d", rec304.Code)
	}

	// 4. GET /api/swarms/{id}/accords/{gate} (full accord with rationale + ETag + 304 + X-Uncompressed-Bytes).
	acRec := authedGet("/api/swarms/"+s1.SwarmID+"/accords/gate-arch", nil)
	if acRec.Code != http.StatusOK || acRec.Header().Get("ETag") == "" || acRec.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("GET /accords/gate-arch code=%d etag=%q uncomp=%q", acRec.Code, acRec.Header().Get("ETag"), acRec.Header().Get("X-Uncompressed-Bytes"))
	}
	var acPayload struct {
		Accord swarm.AccordRecord `json:"accord"`
	}
	if err := json.Unmarshal(decodeRecBody(t, acRec), &acPayload); err != nil || acPayload.Accord.GateID != "gate-arch" || len(acPayload.Accord.Ballots) != 1 || !strings.Contains(acPayload.Accord.Ballots[0].Rationale, "detailed rationale") {
		t.Fatalf("GET /accords/gate-arch unexpected payload=%+v err=%v", acPayload, err)
	}
	if rec304 := authedGet("/api/swarms/"+s1.SwarmID+"/accords/gate-arch", map[string]string{"If-None-Match": acRec.Header().Get("ETag")}); rec304.Code != http.StatusNotModified {
		t.Fatalf("GET /accords/gate-arch 304 got %d", rec304.Code)
	}
	if rec404 := authedGet("/api/swarms/"+s1.SwarmID+"/accords/nonexistent", nil); rec404.Code != http.StatusNotFound {
		t.Fatalf("GET /accords/nonexistent got %d, want 404", rec404.Code)
	}

	// 5. GET /api/swarms/{id}?view=ui baseline -> Cache-Control + ETag/304 + delta hit after mutation + delta miss fallback.
	uiRec := authedGet("/api/swarms/"+s1.SwarmID+"?view=ui", nil)
	if uiRec.Code != http.StatusOK {
		t.Fatalf("GET /swarms?view=ui status=%d", uiRec.Code)
	}
	if uiRec.Header().Get("Cache-Control") != "private, max-age=0, must-revalidate" {
		t.Fatalf("GET /swarms?view=ui Cache-Control=%q", uiRec.Header().Get("Cache-Control"))
	}
	if uiRec.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("GET /swarms?view=ui missing X-Uncompressed-Bytes")
	}
	var uiSnap struct {
		View  string `json:"view"`
		Swarm struct {
			SwarmID                 string `json:"swarm_id"`
			BoardSeq                uint64 `json:"board_seq"`
			ConstitutionalL0Omitted bool   `json:"constitutional_l0_omitted"`
		} `json:"swarm"`
		BlackboardCount int `json:"blackboard_count"`
	}
	if err := json.Unmarshal(decodeRecBody(t, uiRec), &uiSnap); err != nil || uiSnap.View != "ui" || !uiSnap.Swarm.ConstitutionalL0Omitted || uiSnap.BlackboardCount != 1 {
		t.Fatalf("unexpected ?view=ui payload=%+v err=%v", uiSnap, err)
	}
	if rec304 := authedGet("/api/swarms/"+s1.SwarmID+"?view=ui", map[string]string{"If-None-Match": uiRec.Header().Get("ETag")}); rec304.Code != http.StatusNotModified {
		t.Fatalf("GET /swarms?view=ui 304 got %d", rec304.Code)
	}

	// Mutate swarm (board_seq advances) -> ?view=ui&since_seq=<prev> returns delta:true.
	_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: coordConv, Name: "t2", Purpose: "second task", Witnesses: []string{"v1"},
	})
	srvMust(t, err)
	deltaRec := authedGet("/api/swarms/"+s1.SwarmID+"?view=ui&since_seq="+strconv.FormatUint(uiSnap.Swarm.BoardSeq, 10), nil)
	if deltaRec.Code != http.StatusOK || deltaRec.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("delta GET code=%d uncomp=%q", deltaRec.Code, deltaRec.Header().Get("X-Uncompressed-Bytes"))
	}
	var deltaResp struct {
		Delta       bool           `json:"delta"`
		FromSeq     uint64         `json:"from_seq"`
		BoardSeq    uint64         `json:"board_seq"`
		TasksUpsert map[string]any `json:"tasks_upsert"`
		ReadyTasks  []string       `json:"ready_tasks"`
	}
	if err := json.Unmarshal(decodeRecBody(t, deltaRec), &deltaResp); err != nil || !deltaResp.Delta || deltaResp.FromSeq != uiSnap.Swarm.BoardSeq || deltaResp.BoardSeq <= uiSnap.Swarm.BoardSeq || deltaResp.TasksUpsert["t2"] == nil || deltaResp.ReadyTasks == nil {
		t.Fatalf("unexpected delta response=%+v err=%v", deltaResp, err)
	}

	// Unknown since_seq misses baseline -> cleanly falls back to full ?view=ui snapshot.
	missRec := authedGet("/api/swarms/"+s1.SwarmID+"?view=ui&since_seq=999999", nil)
	if missRec.Code != http.StatusOK {
		t.Fatalf("delta miss fallback code=%d", missRec.Code)
	}
	var missResp struct {
		Delta bool   `json:"delta"`
		View  string `json:"view"`
	}
	if err := json.Unmarshal(decodeRecBody(t, missRec), &missResp); err != nil || missResp.Delta || missResp.View != "ui" {
		t.Fatalf("delta miss should return full ui view, got %+v err=%v", missResp, err)
	}

	// 6. GET /api/conversations/{convId}/swarm?view=ui (+ ETag/304 + since_seq delta).
	convRec := authedGet("/api/conversations/"+coordConv+"/swarm?view=ui", nil)
	if convRec.Code != http.StatusOK || convRec.Header().Get("ETag") == "" || convRec.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("conv swarm ?view=ui code=%d etag=%q uncomp=%q", convRec.Code, convRec.Header().Get("ETag"), convRec.Header().Get("X-Uncompressed-Bytes"))
	}
	if convRec.Header().Get("Cache-Control") != "private, max-age=0, must-revalidate" {
		t.Fatalf("conv swarm Cache-Control=%q", convRec.Header().Get("Cache-Control"))
	}
	var convSnap struct {
		View            string                 `json:"view"`
		Member          string                 `json:"member"`
		Memberships     []swarm.ConvMembership `json:"memberships"`
		BlackboardCount int                    `json:"blackboard_count"`
		Swarm           struct {
			SwarmID  string `json:"swarm_id"`
			BoardSeq uint64 `json:"board_seq"`
		} `json:"swarm"`
	}
	if err := json.Unmarshal(decodeRecBody(t, convRec), &convSnap); err != nil || convSnap.View != "ui" || convSnap.Member != swarm.RoleCoordinator || convSnap.Swarm.SwarmID != s1.SwarmID || len(convSnap.Memberships) != 1 || convSnap.BlackboardCount != 1 {
		t.Fatalf("conv swarm payload=%+v err=%v", convSnap, err)
	}
	if rec304 := authedGet("/api/conversations/"+coordConv+"/swarm?view=ui", map[string]string{"If-None-Match": convRec.Header().Get("ETag")}); rec304.Code != http.StatusNotModified {
		t.Fatalf("conv swarm 304 got %d", rec304.Code)
	}
	_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: coordConv, Name: "t3", Purpose: "third task", Witnesses: []string{"v1"},
	})
	srvMust(t, err)
	convDeltaRec := authedGet("/api/conversations/"+coordConv+"/swarm?view=ui&since_seq="+strconv.FormatUint(convSnap.Swarm.BoardSeq, 10), nil)
	var convDelta struct {
		Delta       bool           `json:"delta"`
		TasksUpsert map[string]any `json:"tasks_upsert"`
	}
	if convDeltaRec.Code != http.StatusOK || json.Unmarshal(decodeRecBody(t, convDeltaRec), &convDelta) != nil || !convDelta.Delta || convDelta.TasksUpsert["t3"] == nil {
		t.Fatalf("conv delta failed code=%d payload=%+v", convDeltaRec.Code, convDelta)
	}

	// 7. GET /api/swarms caching, ETag/304, invalidation on new swarm, and ?limit/?offset pagination.
	list1 := authedGet("/api/swarms", nil)
	if list1.Code != http.StatusOK || list1.Header().Get("ETag") == "" || list1.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("GET /api/swarms code=%d etag=%q uncomp=%q", list1.Code, list1.Header().Get("ETag"), list1.Header().Get("X-Uncompressed-Bytes"))
	}
	if rec304 := authedGet("/api/swarms", map[string]string{"If-None-Match": list1.Header().Get("ETag")}); rec304.Code != http.StatusNotModified {
		t.Fatalf("GET /api/swarms 304 got %d", rec304.Code)
	}
	_ = mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "UI Memory Swarm 2", GoalPurpose: "Pagination check", CoordinatorConvID: "conv-uimem-2"})
	_ = mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "UI Memory Swarm 3", GoalPurpose: "Pagination check", CoordinatorConvID: "conv-uimem-3"})
	list2 := authedGet("/api/swarms", map[string]string{"If-None-Match": list1.Header().Get("ETag")})
	if list2.Code != http.StatusOK {
		t.Fatalf("GET /api/swarms after new swarm should invalidate cache, got %d", list2.Code)
	}
	pageRec := authedGet("/api/swarms?limit=1&offset=1", nil)
	var pageResp struct {
		Swarms []swarmListSummary `json:"swarms"`
		Total  int                `json:"total"`
		Offset int                `json:"offset"`
		Limit  int                `json:"limit"`
	}
	if pageRec.Code != http.StatusOK || json.Unmarshal(decodeRecBody(t, pageRec), &pageResp) != nil || len(pageResp.Swarms) != 1 || pageResp.Total != 3 || pageResp.Offset != 1 || pageResp.Limit != 1 {
		t.Fatalf("GET /api/swarms paginated mismatch code=%d resp=%+v", pageRec.Code, pageResp)
	}

	// 8. Mutation routes with ?view=ui return projected swarm + X-Uncompressed-Bytes.
	postUI := func(path string, body any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
		req.Header.Set("X-Sidecar-Token", "tok-ui-mem-routes")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept-Encoding", "gzip")
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		return rec
	}
	holdRec := postUI("/api/swarms/"+s1.SwarmID+"/tasks/t1/hold?view=ui", map[string]any{"reason": "pause"})
	var mutResp struct {
		View  string `json:"view"`
		Swarm struct {
			ConstitutionalL0Omitted bool `json:"constitutional_l0_omitted"`
		} `json:"swarm"`
	}
	if holdRec.Code != http.StatusOK || holdRec.Header().Get("X-Uncompressed-Bytes") == "" || json.Unmarshal(decodeRecBody(t, holdRec), &mutResp) != nil || mutResp.View != "ui" || !mutResp.Swarm.ConstitutionalL0Omitted {
		t.Fatalf("hold ?view=ui mismatch code=%d uncomp=%q resp=%+v", holdRec.Code, holdRec.Header().Get("X-Uncompressed-Bytes"), mutResp)
	}
	archTrue := true
	archRec := postUI("/api/swarms/"+s1.SwarmID+"/archive?view=ui", map[string]any{"archived": &archTrue})
	mutResp = struct {
		View  string `json:"view"`
		Swarm struct {
			ConstitutionalL0Omitted bool `json:"constitutional_l0_omitted"`
		} `json:"swarm"`
	}{}
	if archRec.Code != http.StatusOK || archRec.Header().Get("X-Uncompressed-Bytes") == "" || json.Unmarshal(decodeRecBody(t, archRec), &mutResp) != nil || mutResp.View != "ui" || !mutResp.Swarm.ConstitutionalL0Omitted {
		t.Fatalf("archive ?view=ui mismatch code=%d uncomp=%q resp=%+v", archRec.Code, archRec.Header().Get("X-Uncompressed-Bytes"), mutResp)
	}

	// 9. Health endpoint uses CountRuns (zero-clone) and reports exact counts.
	totalRuns, activeRuns := h.Srv.cfg.Manager.CountRuns()
	if totalRuns != 0 || activeRuns != 0 {
		t.Fatalf("expected 0/0 runs initially, got %d/%d", totalRuns, activeRuns)
	}
	var healthResp struct {
		TotalRuns  int `json:"total_runs"`
		ActiveRuns int `json:"active_runs"`
	}
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/health", nil, &healthResp)
	if healthResp.TotalRuns != 0 || healthResp.ActiveRuns != 0 {
		t.Fatalf("health runs mismatch: %+v", healthResp)
	}

	// 10. GET /tasks/{task}, /members/{name}, and /api/workspaces/graph compress with exact X-Uncompressed-Bytes.
	for _, tc := range []struct {
		name string
		path string
	}{
		{"task_detail", "/api/swarms/" + s1.SwarmID + "/tasks/t1"},
		{"member_detail", "/api/swarms/" + s1.SwarmID + "/members/w1"},
	} {
		rec := authedGet(tc.path, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", tc.name, rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Content-Encoding") != "gzip" {
			t.Fatalf("%s expected gzip encoding, got %q", tc.name, rec.Header().Get("Content-Encoding"))
		}
		decoded := decodeRecBody(t, rec)
		if gotLen := rec.Header().Get("X-Uncompressed-Bytes"); gotLen != strconv.Itoa(len(decoded)) {
			t.Fatalf("%s X-Uncompressed-Bytes=%q, want %d", tc.name, gotLen, len(decoded))
		}
		if rec.Header().Get("Cache-Control") != "private, max-age=0, must-revalidate" {
			t.Fatalf("%s Cache-Control=%q", tc.name, rec.Header().Get("Cache-Control"))
		}
		etag := rec.Header().Get("ETag")
		if etag == "" {
			t.Fatalf("%s missing ETag", tc.name)
		}
		if rec304 := authedGet(tc.path, map[string]string{"If-None-Match": etag}); rec304.Code != http.StatusNotModified {
			t.Fatalf("%s ETag 304 got %d", tc.name, rec304.Code)
		}
	}
	if pinRec := authedGet("/api/swarms/"+s1.SwarmID+"/members/w1/pin-replay", nil); pinRec.Code != http.StatusOK || pinRec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("pin-replay must retain no-store: code=%d cc=%q", pinRec.Code, pinRec.Header().Get("Cache-Control"))
	}

	wsDir := t.TempDir()
	sWS := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Workspace Graph Compression Swarm",
		GoalPurpose:       strings.Repeat("workspace graph compression payload ", 60),
		CoordinatorConvID: "conv-uimem-ws",
		WorkspaceURIs:     []string{"file://" + wsDir},
	})
	wsRec := authedGet("/api/workspaces/graph?swarm_id="+sWS.SwarmID, nil)
	if wsRec.Code != http.StatusOK {
		t.Fatalf("GET /api/workspaces/graph status=%d body=%s", wsRec.Code, wsRec.Body.String())
	}
	wsDecoded := decodeRecBody(t, wsRec)
	if gotLen := wsRec.Header().Get("X-Uncompressed-Bytes"); gotLen != strconv.Itoa(len(wsDecoded)) {
		t.Fatalf("GET /api/workspaces/graph X-Uncompressed-Bytes=%q, want %d", gotLen, len(wsDecoded))
	}
	if len(wsDecoded) >= gzipMinJSONBytes && wsRec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("GET /api/workspaces/graph (%d bytes) expected gzip, got %q", len(wsDecoded), wsRec.Header().Get("Content-Encoding"))
	}
	if wsRec.Header().Get("Vary") != "Accept-Encoding" || wsRec.Header().Get("ETag") == "" || wsRec.Header().Get("Cache-Control") != "private, max-age=0, must-revalidate" {
		t.Fatalf("GET /api/workspaces/graph headers=%v", wsRec.Header())
	}
	wsEmptyRec := authedGet("/api/workspaces/graph?ws=nonexistent_ws", nil)
	wsEmptyDecoded := decodeRecBody(t, wsEmptyRec)
	if wsEmptyRec.Code != http.StatusOK || wsEmptyRec.Header().Get("X-Uncompressed-Bytes") != strconv.Itoa(len(wsEmptyDecoded)) {
		t.Fatalf("GET /api/workspaces/graph empty status=%d uncomp=%q want=%d", wsEmptyRec.Code, wsEmptyRec.Header().Get("X-Uncompressed-Bytes"), len(wsEmptyDecoded))
	}
}

func TestServer_MCPHTTPDoneChannelAndCacheInvalidation(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-mcp-done-inv"
		c.HMACKey = "hmac-mcp-done-inv-secret"
		c.LS = &stubLS{}
		c.MCP = &mcp.Executor{Swarms: c.Swarms, LS: c.LS, Token: c.Token, HMACKey: c.HMACKey}
	})
	ts := mustLiveServer(t, h.Handler)

	// 1. GET /mcp SSE stream shuts down immediately via eventHub.doneCh() on Server.Close() (no 100ms ticker).
	sseReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/mcp", nil)
	sseReq.Header.Set("X-Sidecar-Token", "tok-mcp-done-inv")
	sseReq.Header.Set("Accept", "text/event-stream")
	sseResp, err := http.DefaultClient.Do(sseReq)
	srvMust(t, err)
	buf := make([]byte, 64)
	n, err := sseResp.Body.Read(buf)
	srvMust(t, err)
	if !strings.Contains(string(buf[:n]), ": connected") {
		t.Fatalf("expected : connected banner, got %q", string(buf[:n]))
	}
	closedCh := make(chan error, 1)
	go func() {
		_, rerr := io.ReadAll(sseResp.Body)
		_ = sseResp.Body.Close()
		closedCh <- rerr
	}()
	start := time.Now()
	h.Srv.Close()
	select {
	case <-closedCh:
		if dur := time.Since(start); dur > 500*time.Millisecond {
			t.Fatalf("GET /mcp took too long to close on Server.Close(): %v", dur)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("GET /mcp did not close promptly when Server.Close() closed eventHub.doneCh()")
	}

	// 2. Fresh server: POST /mcp tools/call nex_blackboard_put invalidates snapshotCache and swarmListCache.
	h2 := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-mcp-inv2"
		c.HMACKey = "hmac-mcp-inv2-secret"
		c.LS = &stubLS{}
		c.MCP = &mcp.Executor{Swarms: c.Swarms, LS: c.LS, Token: c.Token, HMACKey: c.HMACKey}
	})
	coordConv := "conv-mcp-inv-coord"
	sw := mustInitSwarm(t, h2.Swarms, swarm.InitSwarmRequest{
		Title: "MCP Inv Swarm", GoalPurpose: "Verify MCP HTTP invalidates caches", CoordinatorConvID: coordConv,
	})
	// Prime both snapshotCache and swarmListCache.
	r1 := httptest.NewRequest(http.MethodGet, "/api/swarms/"+sw.SwarmID+"?view=ui", nil)
	r1.Header.Set("X-Sidecar-Token", "tok-mcp-inv2")
	rec1 := httptest.NewRecorder()
	h2.Handler.ServeHTTP(rec1, r1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("prime swarm status=%d", rec1.Code)
	}
	etagBefore := rec1.Header().Get("ETag")
	l1 := httptest.NewRequest(http.MethodGet, "/api/swarms", nil)
	l1.Header.Set("X-Sidecar-Token", "tok-mcp-inv2")
	lRec1 := httptest.NewRecorder()
	h2.Handler.ServeHTTP(lRec1, l1)
	listETagBefore := lRec1.Header().Get("ETag")

	// Call nex_blackboard_put via /mcp using X-Nectere-Conv-ID + HMAC signature.
	rpcBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "nex_blackboard_put",
			"arguments": map[string]any{
				"swarm_id": sw.SwarmID,
				"kind":     "finding",
				"domain":   "test",
				"title":    "MCP HTTP Finding",
				"body":     "invalidates caches",
			},
		},
	})
	mcpReq := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(rpcBody))
	mcpReq.Header.Set("X-Sidecar-Token", "tok-mcp-inv2")
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpReq.Header.Set(HeaderConvID, coordConv)
	mcpReq.Header.Set(HeaderConvSig, activeconv.SignCaller("hmac-mcp-inv2-secret", coordConv, 0, "mcp_conv_header"))
	mcpRec := httptest.NewRecorder()
	h2.Handler.ServeHTTP(mcpRec, mcpReq)
	if mcpRec.Code != http.StatusOK {
		t.Fatalf("POST /mcp status=%d body=%s", mcpRec.Code, mcpRec.Body.String())
	}

	// Snapshot ETag and list ETag must both have changed!
	r2 := httptest.NewRequest(http.MethodGet, "/api/swarms/"+sw.SwarmID+"?view=ui", nil)
	r2.Header.Set("X-Sidecar-Token", "tok-mcp-inv2")
	r2.Header.Set("If-None-Match", etagBefore)
	rec2 := httptest.NewRecorder()
	h2.Handler.ServeHTTP(rec2, r2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 after MCP blackboard put invalidated snapshotCache, got %d", rec2.Code)
	}
	l2 := httptest.NewRequest(http.MethodGet, "/api/swarms", nil)
	l2.Header.Set("X-Sidecar-Token", "tok-mcp-inv2")
	l2.Header.Set("If-None-Match", listETagBefore)
	lRec2 := httptest.NewRecorder()
	h2.Handler.ServeHTTP(lRec2, l2)
	if lRec2.Code != http.StatusOK {
		t.Fatalf("expected 200 after MCP blackboard put invalidated swarmListCache, got %d", lRec2.Code)
	}
}
