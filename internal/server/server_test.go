package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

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
	return []lsclient.ModelInfo{{Label: "Gemini 4 Neon (XHigh)", ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH"}, {Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH"}}, nil
}
func (stubLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: q}, nil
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
		"<title>Nectere — nectere</title>", `role="tablist"`, `role="tab"`,
		`data-subtab="overview"`, `data-subtab="board"`, `data-subtab="members"`, `data-subtab="proofs"`, `data-subtab="blackboard"`,
		`id="freshness-btn"`, `id="swarm-loading"`, `id="swarm-blockers"`, `id="swarm-title"`, `id="btn-swarm-switcher"`,
		`id="swarm-lineage-bar"`, `id="swarm-breadcrumb"`, `id="btn-prune-branch"`, `id="menu-swarm-prune"`, `id="subtab-blackboard"`,
		`id="board-channel-pills"`, `id="board-thread-pills"`, `id="btn-verify-tree"`, `id="blackboard-list"`,
		`id="confirm-dialog"`, `id="graph-live-region"`, `id="toast-region"`,
		`data-pref-icon-pack="elements"`, `data-pref-icon-pack="physics"`, `data-pref-icon-pack="text"`,
		`data-pref-progress-style="breakout"`, `id="swarm-switcher-bar"`,
		`id="btn-ov-orient-td"`, `>TD</button>`, `id="btn-ov-orient-lr"`, `>LR</button>`,
	)
	for _, removed := range []string{
		`data-tab="compose"`, `data-tab="history"`, `data-tab="run"`, `data-tab="swarm"`, `id="tab-run"`,
		`id="pipeline-pills"`, `id="dag-launcher"`, `id="btn-empty-browse-dags"`,
		`data-subtab="graph"`, `class="brand-title"`,
		`id="btn-swarm-verify-primary"`, `id="menu-swarm-verify"`, `id="btn-follow-chat"`, `id="btn-dag-clear-run"`,
		`id="menu-dag-new-run"`, `id="dag-composer-view"`, `id="board-filter-author"`, `id="board-include-system"`,
		`id="mem-filter-role"`, `id="proofs-include-raw"`, `id="board-autofollow"`, `id="swarm-select"`, `id="pipeline-select"`,
		`id="btn-ov-scope-all"`, `id="btn-ov-scope-issues"`, `data-ov-scope=`, `>Graph TD</button>`, `>Graph LR</button>`,
		`<div class="popover-head"><span>Swarms</span></div>`,
	} {
		if strings.Contains(indexHTML, removed) {
			t.Errorf("index.html contains removed clutter %q", removed)
		}
	}
	assertContainsAll(t, "styles.css", stylesCSS,
		"--text-xs: 12px;", "--text-lg:", "tabular-nums", ":focus-visible", "prefers-reduced-motion", "color-mix(",
		".workspace-split", ".g-dock", ".dock-stack-layer", ".dock-drawer-bg", ".node-token", ".g-node.is-dense",
		".node-model-pill", ".node-model-bg", ".node-host-bg", ".node-wit-pip", ".node-footer-line", ".node-footer-gen.is-retry",
		".dock-chevron", ".dock-task.is-dense", `[data-model-tone="h"]`, `[data-model-tone="ne"]`, `[data-model-tone="ti"]`,
		`[data-model-tone="kr"]`, `[data-model-tone="xe"]`, `[data-model-tone="pro"]`, `[data-model-tone="flash"]`,
		"#f43f5e", "#ff5722", "#60a5fa", "#34d399", "#818cf8", ".gyro-atom-canvas", ".el-badge.is-gyro",
		".node-model-sheen", ".node-model-symbol", ".node-model-orbit",
		".runs-popover, #swarm-switcher-popover", "width: min(440px, calc(100vw - 16px));", "max-height: min(82vh, 760px);",
		".switcher-triage-bar", ".filter-chip", ".switcher-fleet-agents", ".switcher-card-top", ".run-picker-item.is-err",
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

	liveCheck(t, h, ts.URL, http.MethodGet, "/api/health", nil, http.StatusOK, `"active_swarms":1`, `"total_swarms":1`, `"checkpoint_writes"`)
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
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "v1", Role: swarm.RoleVerifier, Model: "Gemini 4 Hydrogen (High)", Brief: "V1", StartParked: true})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "v2", Role: swarm.RoleVerifier, Model: "Claude Opus 5.5 (High)", Brief: "V2", StartParked: true})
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
  if (routes[path]) return Promise.resolve(routes[path]);
  if (path === '/api/swarms/swm-missing') { const e = new Error('swarm not found'); e.status = 404; return Promise.reject(e); }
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
			runJSHarness(t, "aux_"+tc[0], []string{"assets/js/01_format.js", "assets/js/02_api.js", "js:" + auxBindings, "assets/js/05_swarm.js", "assets/js/07_boot.js"}, false, prelude, body)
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
    w1: { name: 'w1', role: 'worker', state: 'working', model_requested: 'hydrogen-xhigh', model_label: 'Gemini 4 Hydrogen (XHigh)', conversation_id: 'conv-w1' },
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
  if (path === '/api/swarms') return Promise.resolve({ swarms: apiMode === 'empty' ? [] : summaries });
  if (path === '/api/swarms/swm-main') return Promise.resolve({ swarm: activeSwarmObj, ready_tasks: [] });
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
runPromise(N.swarm.refresh());
assert(!domIds['app-topbar'].classList.contains('hidden'), 'empty state keeps topbar visible');
assert(domIds['freshness-anchor'].parentNode === domIds['app-topbar'], 'empty state keeps freshness in topbar');

// 2. Active swarm folds #freshness-btn + #freshness-popover into unified hero bar
apiMode = 'active';
N.state.selectedSwarmId = 'swm-main';
runPromise(N.swarm.refresh());
assert(domIds['app-topbar'].classList.contains('hidden'), 'active swarm hides stacked topbar');
assert(domIds['freshness-anchor'].parentNode === domIds['swarm-hero-actions'], 'active swarm moves freshness into hero actions');
assert(domIds['subtab-blackboard-badge'].textContent === '2', 'blackboard badge populates before clicking tab');
N.ui.updateFreshnessUI();
N.ui.renderFederationMesh();
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 3/3' && domIds['freshness-mesh-badge'].classList.contains('is-ok'), 'unified live mesh badge');

// 3. Design #4 Mission Sheet Switcher + all 6 skins via setProgressStyle -> onPrefsChanged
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
  assert(swHtml.includes('is-failed') && swHtml.includes('is-issue') && swHtml.includes('is-skipped'), 'switcher renders failed, blocked & skipped segments for ' + skin);
  if (skin === 'equalizer') assert(swHtml.includes('is-skipped"><span class="ps-eq-p3"'), 'completed/paused equalizer bars still render stacked eq bars');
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
`
	runJSHarness(t, "board_chrome_and_subtabs",
		[]string{"assets/js/01_format.js", "assets/js/02_api.js", "assets/js/03_ui.js", "assets/js/05_swarm.js"},
		true, prelude, body)
}
