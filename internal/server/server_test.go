package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"html"
	"io"
	"log"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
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
	if enum, label, _, _, ok := swarm.CanonicalModelSpec(q); ok && enum != "" {
		return lsclient.ResolvedModel{Enum: enum, Label: label}, nil
	}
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
		"name": "nex_swarm_init", "arguments": map[string]any{"title": "API Swarm", "goal": "Verify REST + MCP + Hooks", "planner": "manual", "_caller_conv_id": coordConv, "_caller_step_idx": 1, "_caller_sig": sig},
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
		`id="swarm-lineage-bar"`, `id="swarm-breadcrumb"`, `id="btn-prune-branch"`, `id="menu-swarm-archive"`, `id="menu-swarm-prune"`,
		`id="confirm-dialog"`, `id="graph-live-region"`, `id="toast-region"`,
		`id="fari-icon_pack"`, `id="fari-bg_theme"`, `id="fari-bg_texture"`, `id="fari-scale_picker"`,
		`id="fari-style_picker"`, `id="swarm-switcher-bar"`,
		`id="btn-ov-orient-td"`, `aria-label="Top to bottom"`, `id="btn-ov-orient-lr"`, `aria-label="Left to right"`,
		`id="sw-ov-key-pill"`, `id="btn-graph-key"`, `aria-label="How to read a task"`, `aria-expanded="false"`, `id="graph-key-popover"`,
		`id="swarm-notice-slot"`, `id="swarm-input-bar"`, `id="swarm-input-text"`, `id="btn-review-input"`, `id="swarm-blockers-panel"`, `id="btn-close-blockers-panel"`, `id="swarm-failed-bar"`, `id="btn-inspect-failed"`, `id="confirm-error-text"`,
		`id="g-recover"`, `id="g-input"`, `id="g-sealed"`, `id="g-info"`,
	)
	for _, removed := range []string{
		`data-tab="compose"`, `data-tab="history"`, `data-tab="run"`, `data-tab="swarm"`, `id="tab-run"`,
		`id="subtab-blackboard"`, `id="subtab-proofs"`, `id="subtab-board"`, `id="btn-verify-tree"`, `id="blackboard-list"`,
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
		".node-shelf", ".node-meter-track", ".node-meter-fill", ".node-worker-text", ".is-chain", ".gmt-icon", ".gmt-ver", ".gmt-tokens",
		".dock-chevron", ".dock-task.is-dense", `[data-model-tone="h"]`, `[data-model-tone="ne"]`, `[data-model-tone="ti"]`,
		`[data-model-tone="kr"]`, `[data-model-tone="xe"]`, `[data-model-tone="pro"]`, `[data-model-tone="flash"]`,
		"#f43f5e", "#ff5722", "#60a5fa", "#34d399", "#818cf8", ".gyro-atom-canvas", ".el-badge.is-gyro",
		".node-model-sheen", ".node-model-symbol", ".node-model-orbit",
		".runs-popover,#swarm-switcher-popover", "width:min(440px,calc(100vw - 16px));", "max-height:min(82vh,760px);",
		".switcher-triage-bar", ".filter-chip", ".switcher-fleet-agents", ".switcher-card-top", ".run-picker-item.is-err",
		".style-breakout", ".style-studio", ".style-pulse", ".style-equalizer", ".style-hatch", ".style-charge",
		".stripe-ok", ".stripe-active", ".stripe-warn", ".stripe-err", ".stripe-sealed", ".stripe-muted",
		".inspector-meta-grid", ".dock-prog-bar", ".dock-prog-seg", ".dock-prog-rail", ".dock-prog-ball", ".dock-task-accent",
		".step-mark", ".is-pointed", "#graph-key-popover", ".key-card", ".key-pin", ".key-list",
		"--err-solid:", "--input-solid:", "--warn-solid:", "--ok-solid:", "--recover-solid:", "--review-solid:", "--info-solid:", "--sealed-solid:", "--err-solid-fg:#ff97a5",
		".notice-slot", ".notice-suppressed", ".notice-overlay", "#swarm-input-bar", ".callout", ".callout-glyph", ".callout-err", ".callout-input", ".callout-recover", ".callout-waiting", ".tone-review", ".tone-input", ".tone-recover",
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
		"node-token", "released_rationales", "renderSwarmMembers", "data-tree-toggle", "include_children=true",
		"pagehide", "beforeunload", "pageshow", "BroadcastChannel", "refreshSeq", "abortInFlight", "fastSwitch",
		"MAX_BG_CONCURRENT", "evicted", "recycle", "Force complete swarm", "compactModelTag", "buildWitnessPips",
		"witnessPips", "populateWitnessPips", "is-dense", "node-model-pill", "node-footer-line", "dock-chevron",
		"ELEMENT_MODEL_MAP", "ELEMENT_PLASMA", "drawGyroElement", "gyro-atom-canvas", "resolveModelBadge", "populateModelBadge", "setModelIconPack", "getPrefs", "savePrefs", "/api/prefs",
		"syncFreshnessPlacement", "resolveSwitcherTaskBuckets", "summarizeSwarmSwitcher", "renderSwarmSwitcherList", "memberModelBadgeHtml",
		"stripeClassForBucket", "hMetricsHtml", "humanizeTaskTitle", "setProgressStyle", "data-switcher-filter",
		"computeEffectiveProgress", "isGhostStatus", "apiSkipTask", "apiCancelTask", "apiHoldTask", "apiResumeTask", "apiArchiveSwarm",
		"Skip task", "Also bypass downstream", "Skip as superseded", "Cancel &amp; release leases",
		"sw-orphan-hint-banner", "Signed receipt", "Superseded by", "Bypassed by",
		"data-cancel-stack", "menu-swarm-archive", "Archive swarm", "Unarchive swarm", "Archived (",
	)
	if strings.Contains(stylesCSS, ".switcher-archive-btn") {
		t.Errorf("styles.css still contains removed .switcher-archive-btn")
	}
	if strings.Contains(appJS, "switcher-archive-btn") || strings.Contains(appJS, "data-archive-swarm") {
		t.Errorf("app.js still contains removed switcher inline archive button")
	}
	assertUnauth(t, h, ts.URL, http.MethodGet, "/api/prefs", nil)
	for _, step := range [][3]string{
		{http.MethodGet, "", mcp.ModelIconPackPhysics}, {http.MethodPost, `{"model_icon_pack":"elements"}`, mcp.ModelIconPackElements},
		{http.MethodGet, "", mcp.ModelIconPackElements}, {http.MethodPost, `{"model_icon_pack":"physics"}`, mcp.ModelIconPackPhysics},
		{http.MethodGet, "", mcp.ModelIconPackPhysics},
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
for (const id of 'subtab-members'.split(',')) domIds[id] = makeAuxEl(id, 'subtab-panel');
for (const id of 'swarm-empty,swarm-hero-header,swarm-workspace,swarm-blockers,swarm-lineage-bar,swarm-v3-badges,sw-ov-goal-wide,sw-ov-list-view,swarm-graph-empty,swarm-graph-legend-popover,sw-detail-inspector,sw-tokens-popover'.split(',')) domIds[id] = makeAuxEl(id, 'hidden');
for (const id of 'swarm-title,btn-swarm-switcher,swarm-switcher-text,swarm-status-glyph,sw-ov-graph-view,swarm-svg,swarm-graph-box,swarm-graph-controls,sw-ov-list,members-list,btn-sw-tokens,subtab-members-badge'.split(',')) domIds[id] = makeAuxEl(id, '');
const subtabs = ['overview', 'members'];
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
		{"retired_proofs_link_preserves_task_focus", "?view=aux&swarm=swm-target&subtab=proofs&task=t_pro", `assert(N.state.consecutiveErrors === 0 && N.api.initialSubTab === 'proofs' && N.api.initialTaskName === 't_pro', 'deeplink init mismatch'); assert(domIds['subtab-overview'].classList.contains('active') && verifyCalls === 0, 'retired link opens overview without fetching proofs'); assert(N.state.selectedSwarmItem?.id === 't_pro' && focusedKeys.includes('task:t_pro') && N.state.pendingDeepLinkTask === '', 'task focus mismatch');`},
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
for (const id of 'subtab-members'.split(',')) domIds[id] = makeBoardEl(id, 'subtab-panel');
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
  listWorkspaces: () => Promise.resolve({ workspaces: [] }),
  getWorkspaceEvents: () => Promise.resolve({ events: [] }),
});

// 1. Empty state keeps #freshness-btn visible in #app-topbar
await N.swarm.refresh();
assert(!domIds['app-topbar'].classList.contains('hidden'), 'empty state keeps topbar visible');
assert(domIds['freshness-anchor'].parentNode === domIds['app-topbar'], 'empty state keeps freshness in topbar');

// 2. Active swarm keeps #app-topbar and #freshness-anchor pinned in Band 1
apiMode = 'active';
N.state.selectedSwarmId = 'swm-main';
await N.swarm.refresh();
assert(!domIds['app-topbar'].classList.contains('hidden'), 'active swarm keeps topbar visible');
assert(domIds['freshness-anchor'].parentNode === domIds['app-topbar'], 'active swarm keeps freshness in topbar');
assert(!domIds['swarm-identity'].classList.contains('hidden'), 'active swarm unhides swarm identity in topbar');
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
  if (skin === 'equalizer') assert(swHtml.includes('is-ok') && swHtml.includes('class="ps-eq-bar"'), 'completed/paused equalizer bars still render eq bars');
  assert(swHtml.includes('pill-err') && swHtml.includes('1 fail') && swHtml.includes('stroke="var(--stripe-err)"'), 'switcher error ring & pill');
  assert(swHtml.includes('pill-warn') && swHtml.includes('1 block') && swHtml.includes('stroke="var(--stripe-warn)"'), 'switcher warn ring & pill');
  assert(swHtml.includes('pill-ok') && swHtml.includes('>Done<'), 'switcher done pill without percent: ' + swHtml);
  const swTextOnly = swHtml.replace(/<[^>]+>/g, ' ');
  const swTitles = Array.from(swHtml.matchAll(/title="([^"]*)"/g), (m) => m[1]).join(' | ');
  assert(!swTextOnly.includes('%') && !swTitles.includes('%'), 'switcher rows contain no progress percent: text=' + swTextOnly + ' titles=' + swTitles);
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

// 4. Team and slide-out inspector
const activateSub = (id) => {
  for (const s of ['overview', 'members']) {
    domIds['subtab-' + s].classList.toggle('active', 'subtab-' + s === id);
  }
  getOrMake('plan-detail').classList.toggle('hidden', id !== 'subtab-members');
};
activateSub('subtab-members');
N.swarm.renderSubTab('members');
const memHtml = domIds['members-list'].innerHTML;
assert(memHtml.includes('stripe-card stripe-active') && memHtml.includes('stripe-ok') && memHtml.includes('el-badge'), 'members stripe & elemental badges');
assert(memHtml.includes('Task: Build Core API') && memHtml.includes('t1_build_core_api'), 'members humanized task with raw tooltip');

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
assert(!domIds['sw-summary-text'].innerHTML.includes('m-pct') && !domIds['sw-summary-text'].innerHTML.includes('%'), 'metrics row omits m-pct and percent: ' + domIds['sw-summary-text'].innerHTML);
assert(domIds['sw-summary-text'].innerHTML.includes('1 running'), 'metrics row shows plain running count: ' + domIds['sw-summary-text'].innerHTML);
assert(domIds['swarm-status-glyph'].innerHTML.includes('8/10 accepted · 3 skipped') && !Array.from(domIds['swarm-status-glyph'].innerHTML.matchAll(/title="([^"]*)"/g), (m) => m[1]).join(' ').includes('%'), 'hero ring title uses fraction without percent: ' + domIds['swarm-status-glyph'].innerHTML);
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
assert(domIds['sw-summary-text'].innerHTML.includes('10/10 · 3 skipped') && !domIds['sw-summary-text'].innerHTML.includes('%'), '100% effective completion text omits percent: ' + domIds['sw-summary-text'].innerHTML);
assert(domIds['swarm-status-glyph'].innerHTML.includes('stroke="var(--stripe-ok)"'), 'hero ring turns 100% Aurora ok (var(--stripe-ok))');
assert(domIds['sw-step-bar'].getAttribute('aria-valuenow') === '100', 'step bar reaches 100%');
assert(domIds['sw-step-bar'].querySelectorAll('.is-ok').length === 10 && !domIds['sw-step-bar'].innerHTML.includes('is-skipped'), 'all 10 step segments green with 0 ghost segments');
assert(domIds['sw-step-bar'].classList.contains('is-sweeping') && domIds['sw-step-bar'].getAttribute('data-swept-swarm') === 'swm-dag', 'live active->complete transition runs one-shot sweep');
N.ui.setProgressStyle = (s) => { N.state._pStyle = s; };
N.ui.getProgressStyle = () => N.state._pStyle || 'breakout';
N.ui.setProgressStyle('studio');
N.swarm.renderChrome();
assert(!domIds['sw-step-bar'].classList.contains('is-sweeping') && domIds['sw-step-bar'].getAttribute('data-swept-swarm') === 'swm-dag', 'one-shot sweep does not replay on style change and keeps swept swarm attribute');
// 1d. Cancelled swarm with failed tasks renders muted ring & pill-cancelled in both hero and switcher.
const prevSwarmStatus = sw.status;
const prevSwarmList = N.state.swarms;
const prevTask9Status = tasks13.t_act_9.status;
sw.status = 'cancelled';
tasks13.t_act_9.status = 'failed';
N.state.swarms = [{
  swarm_id: sw.swarm_id, title: sw.title, status: 'cancelled',
  task_count: 10, accepted_tasks: 8, active_tasks: 0, blocked_tasks: 0, failed_tasks: 1,
  member_count: 1, task_buckets: ['ok', 'failed'],
}];
N.swarm.renderChrome();
assert(domIds['swarm-status-glyph'].innerHTML.includes('stroke="var(--ink-muted)"') && !domIds['swarm-status-glyph'].innerHTML.includes('var(--stripe-err)'), 'cancelled+failed hero ring uses muted tone');
domIds['swarm-switcher-popover'].classList.remove('hidden');
N.state.switcherFilter = 'all';
N.swarm.renderSwitcherList();
const cancelHtml = domIds['swarm-switcher-list'].innerHTML;
assert(cancelHtml.includes('pill-cancelled') && cancelHtml.includes('stroke="var(--ink-muted)"') && !cancelHtml.includes('stroke="var(--stripe-err)"'), 'cancelled+failed switcher card uses muted ring and pill-cancelled');
sw.status = prevSwarmStatus;
tasks13.t_act_9.status = prevTask9Status;
N.state.swarms = prevSwarmList;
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

  // 4. Mission Sheet dropdown: effective counts, ×N cancelled folding, no inline Archive button, Archived (N) chip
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
  assert(listEl.innerHTML.includes('8/10 · 3 skipped') && listEl.innerHTML.includes('>8/10<'), 'switcher card shows effective_task_count 8/10 · 3 skipped and fraction pill');
  assert(listEl.innerHTML.includes('title="8/10 accepted · 3 skipped"'), 'switcher ring tooltip shows fraction without percentage');
  assert(!listEl.innerHTML.replace(/<[^>]+>/g, ' ').includes('%'), 'switcher visible text omits percentage');
  assert(!Array.from(listEl.innerHTML.matchAll(/\btitle="([^"]*)"/g), (m) => m[1]).some((v) => v.includes('%')), 'switcher tooltips omit percentage');
  assert(!listEl.innerHTML.includes('Old Archived Run'), 'archived swarm hidden from All filter');
  assert(!listEl.innerHTML.includes('<bad>') && listEl.innerHTML.includes('&lt;bad&gt;'), 'folded cancel title strictly escaped');
  assert(listEl.innerHTML.includes('×3 cancelled') && !listEl.innerHTML.includes('data-switch-swarm="swm-c2"'), '3 consecutive same-title cancelled runs folded into ×3 cancelled stack pill');

  // Click ×3 cancelled stack pill to expand -> reveals swm-c1/c2/c3; click again to fold
  listEl.querySelector('[data-cancel-stack]').click();
  assert(listEl.innerHTML.includes('data-switch-swarm="swm-c1"') && listEl.innerHTML.includes('data-switch-swarm="swm-c2"') && listEl.innerHTML.includes('data-switch-swarm="swm-c3"'), 'clicking ×3 cancelled stack expands all 3 runs');
  listEl.querySelector('[data-cancel-stack]').click();
  assert(!listEl.innerHTML.includes('data-switch-swarm="swm-c2"'), 'second click folds ×3 cancelled stack back');

  const flushTicks = async () => { for (let i = 0; i < 4; i++) await Promise.resolve(); };
  // Switcher cards must not render inline Archive/Unarchive buttons (moved to More menu #menu-swarm-archive)
  assert(!listEl.innerHTML.includes('data-archive-swarm') && !listEl.innerHTML.includes('switcher-archive-btn'), 'switcher cards omit inline Archive button');

  // Bind More menu click and verify archiving/unarchiving active local swarm via #menu-swarm-archive
  globalThis.addEventListener ??= noop;
  globalThis.removeEventListener ??= noop;
  let popoversClosed = 0;
  N.ui.closeAllPopovers = () => { popoversClosed += 1; };
  N.swarm.bindEvents();
  const doneSwarm = {
    swarm_id: 'swm-done', title: 'Clean Release', status: 'completed', archived: false,
    updated_at: '2026-12-11T08:00:00Z', task_order: [], tasks: {}, members: {},
  };
  if (N.store) {
    N.store.dispatch(N.actions.swarmSelected('swm-done'));
    N.store.dispatch(N.actions.swarmDetailLoaded(doneSwarm, [], { activate: true }));
  } else {
    N.state.selectedSwarmId = 'swm-done';
    N.state.activeSwarm = doneSwarm;
  }
  N.swarm.renderChrome();
  const menuArchBtn = domIds['menu-swarm-archive'];
  assert(Boolean(menuArchBtn) && !menuArchBtn.classList.contains('hidden') && menuArchBtn.textContent === 'Archive swarm', 'More menu shows Archive swarm for active local swarm');
  menuArchBtn.dispatchClick();
  await flushTicks();
  assert(popoversClosed === 1, 'clicking Archive swarm closes popover menu');
  assert(apiCalls.at(-1)?.fn === 'archiveSwarm' && apiCalls.at(-1)?.id === 'swm-done' && apiCalls.at(-1)?.archived === true, 'Archive menu item calls N.api.archiveSwarm(id, true)');
  assert(barEl.innerHTML.includes('Archived (2)') && !listEl.innerHTML.includes('Clean Release'), 'archiving updates Archived (2) chip and hides card from All');
  assert(menuArchBtn.textContent === 'Unarchive swarm', 'More menu flips to Unarchive swarm after archiving');
  assert(toasts.at(-1)?.opts?.undoLabel === 'Undo' && typeof toasts.at(-1)?.opts?.onUndo === 'function', 'archive toast exposes Undo action');

  // Switch to Archived (2) chip (still no inline Unarchive button) and verify Unarchive fallback to postJson via More menu
  barEl.querySelector('[data-switcher-filter="archived"]').click();
  assert(listEl.innerHTML.includes('Old Archived Run') && listEl.innerHTML.includes('Clean Release'), 'Archived chip displays archived swarms');
  assert(!listEl.innerHTML.includes('data-archive-swarm') && !listEl.innerHTML.includes('switcher-archive-btn'), 'Archived chip omits inline Unarchive button');
  removeDirectApi();
  menuArchBtn.dispatchClick();
  await flushTicks();
  assert(postCalls.at(-1)?.url === '/api/swarms/swm-done/archive?view=ui' && postCalls.at(-1)?.body?.archived === false, 'Unarchive falls back to postJson({ archived: false })');
  assert(barEl.innerHTML.includes('Archived (1)') && menuArchBtn.textContent === 'Archive swarm', 'Unarchiving decrements Archived (1) and restores Archive swarm label');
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
  'subtab-overview', 'subtab-members',
  'subtab-members-badge',
  'sw-ov-right-pill', 'btn-sw-contextual',
  'swarm-loading', 'swarm-empty', 'swarm-workspace', 'swarm-hero-header', 'swarm-hero-actions',
  'swarm-detached-bar', 'swarm-blockers', 'swarm-details-drawer', 'swarm-lineage-bar', 'swarm-breadcrumb',
  'swarm-v3-badges', 'swarm-title', 'btn-swarm-switcher', 'swarm-switcher-text', 'swarm-switcher-popover',
  'swarm-switcher-bar', 'swarm-switcher-list', 'swarm-status-glyph', 'menu-swarm-archive', 'menu-swarm-finish',
  'btn-swarm-peek-coord', 'btn-prune-branch', 'menu-swarm-prune', 'menu-swarm-details',
  'sw-summary-text', 'sw-summary-elapsed', 'sw-summary-agents', 'sw-summary-peers', 'sw-step-bar',
  'sw-ov-goal', 'sw-ov-goal-wide', 'sw-ov-goal-expanded', 'sw-ov-graph-view', 'sw-ov-list-view',
  'sw-workspace-split', 'sw-inspector-panel', 'sw-inspector-head', 'sw-detail-title',
  'sw-detail-status-pill', 'sw-detail-hmetrics', 'sw-detail-body', 'btn-sw-inspector-chat', 'btn-sw-inspector-close',
  'members-list', 'members-toolbar', 'mem-filter-text',
  'btn-sw-tokens', 'sw-tokens-popover',
  'freshness-anchor', 'app-topbar', 'connection-banner', 'connection-banner-text',
  'freshness-mesh-badge', 'freshness-mesh-section', 'freshness-mesh-summary', 'freshness-mesh-peers',
  'freshness-popover', 'btn-popover-refresh-creds', 'outage-banner', 'outage-text', 'last-sync-text',
  'swarm-svg', 'swarm-graph-box', 'swarm-graph-empty',
]) ensureEl(id);
byId['subtab-overview'].classList.add('active');
byId['swarm-switcher-popover'].classList.add('hidden');
byId['swarm-hero-header'].parentNode = ensureEl('root-parent');

N.ui.bindStoreSubscriptions?.();
N.swarm.bindEvents();
N.runPlayback = { ...N.runPlayback, isListening: () => true, liveRunId: () => "", sync() {}, refresh() {}, bind() {} };
await N.swarm.refresh();
await new Promise((r) => setTimeout(r, 15));

// (b) Prefs SSE/action updates progress skin & icon pack across hero + switcher.
byId['subtab-overview'].classList.add('active');
N.switchSubTab('overview');
byId['swarm-switcher-popover'].classList.remove('hidden');
N.swarm.renderSwitcherList();
N.store.dispatch(N.actions.prefsUpdated({ model_icon_pack: 'text', progress_style: 'equalizer' }, { fromServer: true }));
assert(byId['sw-step-bar'].className.includes('style-equalizer') && byId['sw-step-bar'].dataset.progressStyle === 'equalizer', 'hero step bar updated progress style to equalizer');
assert(byId['swarm-switcher-list'].innerHTML.includes('style-equalizer'), 'switcher updated progress style to equalizer');
assert(N.ui.getModelIconPack() === 'text', 'icon pack updated to text');
byId['swarm-switcher-popover'].classList.add('hidden');

// (c) Playback preserves per-swarm board entries and filters across switches.
N.store.dispatch(N.actions.swarmSelected('swm-b'));
await N.swarm.refresh();
await new Promise((r) => setTimeout(r, 15));
N.store.dispatch(N.actions.boardFilterChanged('swm-b', { kind: 'commitment', filterText: 'beta-only' }));
assert(N.selectors.selectActiveSwarm(N.store.getState())?.swarm_id === 'swm-b', 'swm-b active');

N.store.dispatch(N.actions.swarmSelected('swm-a'));
const stRestored = N.store.getState();
assert(N.selectors.selectActiveSwarm(stRestored)?.swarm_id === 'swm-a', 'swm-a active immediately on SWARM_SELECTED');
assert(N.selectors.selectActiveBoard(stRestored).entries.length === 2, 'swm-a board entries preserved (2)');
assert(N.selectors.selectActiveBoard(stRestored).kind === 'all' && N.selectors.selectActiveBoard(stRestored).filterText === '', 'swm-a board filters isolated from swm-b');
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
assert(bCustom.kind === '3p' && bCustom.key === '3p' && bCustom.tone === '3p' && bCustom.symbol === '3P' && bCustom.fullLabel === 'Aurora (XHigh)' && bCustom.tone === bCustomLow.tone, 'unknown nonempty model returns neutral 3p pill and retains label');
const bEnum = fmt.resolveModelBadge({ model_enum: 'MODEL_CUSTOM_ENGINE_HIGH' }, [], 'elements');
assert(bEnum.fullLabel === 'Custom Engine (High)' && bEnum.kind === '3p' && bEnum.key === '3p' && bEnum.tone === '3p' && bEnum.symbol === '3P', 'humanized unknown enum fallback retains label with neutral 3p pill');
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

func TestProviderEmblemBadges_ResolutionRenderAndFallback(t *testing.T) {
	body := `
const N = window.__nectere;
const fmt = N.fmt;
const prov = N._graphProviders;
assert(prov && typeof prov.draw === 'function' && typeof prov.drawChitCanvas === 'function', 'provider renderer exported');
assert(fmt.ELEMENT_PLASMA['3p'].colors[0] === '#94a3b8', '3p fallback uses neutral slate');

const cases = [
  ['Grok', 'grok', 'xai', 'grok', 'Grok'],
  ['xAI Grok 4', 'grok', 'xai', 'grok', 'xAI Grok 4'],
  ['Grok 4 Heavy', 'grok-heavy', 'xai', 'grok-h', 'Grok 4 Heavy'],
  ['Grok 4 Fast', 'grok-fast', 'xai', 'grok-f', 'Grok 4 Fast'],
  ['Composer', 'composer', 'xai', 'comp', 'Composer'],
  ['grok-composer-2.5', 'composer', 'xai', 'comp', 'grok-composer-2.5'],
  ['composer-2-fast', 'composer-fast', 'xai', 'comp-f', 'composer-2-fast'],
  ['DeepSeek', 'deepseek', 'deepseek', 'ds', 'DeepSeek'],
  ['DeepSeek-V4-Pro', 'deepseek', 'deepseek', 'ds', 'DeepSeek-V4-Pro'],
  ['DeepSeek-V4.1-Flash', 'deepseek-fast', 'deepseek', 'ds-fast', 'DeepSeek-V4.1-Flash'],
  ['Qwen', 'qwen', 'qwen', 'qwen', 'Qwen'],
  ['Qwen4-35B-A3B', 'qwen', 'qwen', 'qwen', 'Qwen4-35B-A3B'],
  ['ollama/qwen2.5:32b', 'qwen', 'qwen', 'qwen', 'ollama/qwen2.5:32b'],
  ['Kimi K3.1 Pro', 'kimi', 'kimi', 'kimi', 'Kimi K3.1 Pro'],
  ['GLM-5.3-Flash', 'glm', 'glm', 'glm', 'GLM-5.3-Flash'],
  ['MiniMax M3.1-Flash', 'minimax', 'minimax', 'minimax', 'MiniMax M3.1-Flash'],
  ['Mistral Small 4', 'mistral', 'mistral', 'mistral', 'Mistral Small 4'],
  ['Devstral', 'mistral', 'mistral', 'mistral', 'Devstral'],
  ['Llama', 'llama', 'meta', 'llama', 'Llama'],
  ['Llama 4 Maverick', 'llama', 'meta', 'llama', 'Llama 4 Maverick'],
  ['Gemma 3', 'gemma', 'gemini', 'gemma', 'Gemma 3'],
  ['openai/gpt-oss-120b-maas', 'gpt-oss', 'openai', 'gpt-oss', 'openai/gpt-oss-120b-maas'],
  ['Nemotron', 'nemotron', 'nvidia', 'nemo', 'Nemotron'],
];
const seenKeys = new Set();
for (const [label, wantKey, wantProv, wantTag, wantFull] of cases) {
  const b = fmt.resolveModelBadge(label, [], 'physics');
  assert(b.kind === 'emblem', label + ' kind=' + b.kind);
  assert(b.key === wantKey && b.tone === wantKey, label + ' key=' + b.key);
  assert(b.provider === wantProv, label + ' provider=' + b.provider);
  assert(b.text === wantTag, label + ' tag=' + b.text);
  assert(b.fullLabel === wantFull, label + ' fullLabel=' + b.fullLabel);
  assert(fmt.ELEMENT_PLASMA[wantKey]?.emblem === true, wantKey + ' plasma.emblem');
  seenKeys.add(wantKey);
  const host = document.createElementNS('http://www.w3.org/2000/svg', 'g');
  const dims = N.graph.populateModelBadge(host, b, { variant: 'node', allowGyro: false });
  assert(dims.w === 24 && dims.h === 24, label + ' static 24x24');
  assert(host.getAttribute('data-model-tone') === wantKey, label + ' tone attr');
  assert(host.getAttribute('data-provider') === wantProv, label + ' provider attr');
  const chit = host.querySelector('.node-provider-chit');
  assert(chit && chit.getAttribute('data-provider') === wantProv, label + ' mounts provider chit');
}
assert(seenKeys.size === 16, 'covered all 16 emblem keys, got ' + seenKeys.size);

// Bare public model names keep their label; artwork-only keys stay masked.
for (const name of ['Grok', 'Composer', 'DeepSeek', 'Qwen', 'Llama']) {
  assert(fmt.isArtworkIconKey(name) === false, name + ' is not treated as artwork-only key');
}
for (const art of ['octagram', 'star-rose', 'h', 'pro-next']) {
  assert(fmt.isArtworkIconKey(art) === true, art + ' stays artwork-only key');
}

// Local and unknown fallbacks.
const bLocal = fmt.resolveModelBadge('ollama/custom-mix', [], 'physics');
assert(bLocal.kind === '3p' && bLocal.key === '3p' && bLocal.provider === 'local', 'ollama unknown gets local chit');
const bLocalQwen = fmt.resolveModelBadge({ provider_family: 'ollama', model_label: 'qwen2.5:32b' }, [], 'physics');
assert(bLocalQwen.key === 'qwen' && bLocalQwen.provider === 'qwen', 'explicit local provider defers to specific model provider');
const bLmStudio = fmt.resolveModelBadge({ provider_family: 'lmstudio', model_label: 'custom-mix' }, [], 'physics');
assert(bLmStudio.key === '3p' && bLmStudio.provider === 'local', 'lmstudio unknown gets local chit');
const bUnk = fmt.resolveModelBadge('Zorblax 42', [], 'physics');
assert(bUnk.kind === '3p' && bUnk.key === '3p' && bUnk.symbol === '3P' && bUnk.provider === '', 'unknown model omits provider chit');
const bGpt5 = fmt.resolveModelBadge('gpt-5.4', [], 'physics');
assert(bGpt5.kind === '3p' && bGpt5.symbol === 'GP' && bGpt5.provider === 'openai', 'gpt-5.4 stays 3p GP openai');

// Hover sheet hides corner chit; 3p keeps 24x24 orbital emblem and 26x24 tile.
const sheetHost = document.createElementNS('http://www.w3.org/2000/svg', 'g');
N.graph.populateModelBadge(sheetHost, fmt.resolveModelBadge('Grok 4', [], 'physics'), { variant: 'sheet', size: 44, allowGyro: false, hideChit: true });
assert(sheetHost.getAttribute('data-model-tone') === 'grok' && !sheetHost.querySelector('.node-provider-chit'), 'sheet variant omits corner chit');
const p3Host = document.createElementNS('http://www.w3.org/2000/svg', 'g');
const p3Dims = N.graph.populateModelBadge(p3Host, bUnk, { variant: 'node', allowGyro: false });
assert(p3Dims.w === 24 && p3Dims.h === 24 && !p3Host.querySelector('.node-provider-chit'), '3p orbital fallback is 24x24 without chit');
const p3TileDims = N.graph.populateModelBadge(p3Host, fmt.resolveModelBadge('Zorblax 42', [], 'elements'), { variant: 'node', allowGyro: false });
assert(p3TileDims.w === 26 && p3TileDims.h === 24, '3p elements tile stays 26x24');

// Canvas + SVG chit and emblem draw coverage.
assert(prov.draw({}, 32, 'grok', 0, false, 1) === false, 'draw returns false on incomplete ctx');
assert(prov.drawChitCanvas({}, 0, 0, 1, 'xai') === false, 'drawChitCanvas returns false on incomplete ctx');
let ops = 0;
const makeGrad = () => ({ addColorStop: () => { ops++; } });
const mockCtx = {
  save: () => { ops++; }, restore: () => { ops++; }, translate: () => { ops++; },
  rotate: () => { ops++; }, scale: () => { ops++; }, transform: () => { ops++; },
  beginPath: () => { ops++; }, closePath: () => { ops++; }, clip: () => { ops++; },
  moveTo: () => { ops++; }, lineTo: () => { ops++; }, arc: () => { ops++; },
  arcTo: () => { ops++; }, ellipse: () => { ops++; }, rect: () => { ops++; },
  roundRect: () => { ops++; }, quadraticCurveTo: () => { ops++; }, bezierCurveTo: () => { ops++; },
  fill: () => { ops++; }, stroke: () => { ops++; }, fillRect: () => { ops++; },
  createRadialGradient: makeGrad, createLinearGradient: makeGrad,
};
assert(prov.draw(mockCtx, 32, 'nonexistent', 0, false, 1) === false, 'draw returns false on unknown key');
const allKeys = [...seenKeys, '3p'];
for (const k of allKeys) {
  for (const sz of [24, 34, 44]) {
    const before = ops;
    assert(prov.draw(mockCtx, sz, k, 0.7, false, 1.15) === true, 'draw ' + k + ' @' + sz);
    assert(ops > before, 'draw emitted canvas ops for ' + k);
  }
  assert(prov.staticHtmlSpecs(k, { c1: [148, 163, 184], c2: [203, 213, 225], coreHex: '#fff' }).length > 1, 'staticHtmlSpecs ' + k);
}
N.gyro.drawElement(mockCtx, 34, { key: 'grok', emblem: true, isNext: false, c1: [226, 232, 240], c2: [203, 213, 225], core: [255, 255, 255], coreHex: '#ffffff', planes: [] }, 0.5, false, 1);

const allProviders = ['gemini', 'claude', 'openai', 'xai', 'deepseek', 'qwen', 'kimi', 'glm', 'minimax', 'mistral', 'meta', 'nvidia', 'local'];
for (const p of allProviders) {
  assert(fmt.providerLabel(p).length > 0, 'providerLabel ' + p);
  const svg = fmt.providerChitSvg(p, 10);
  assert(svg.includes('<svg') && svg.includes('is-' + p) && svg.includes('</svg>'), 'providerChitSvg ' + p);
  const before = ops;
  N._graphInternals.drawProviderChitCanvas(mockCtx, 32, 32, p, false);
  assert(ops > before, 'drawProviderChitCanvas ' + p);
  if (p !== 'gemini' && p !== 'claude' && p !== 'openai') {
    assert(prov.hasChit(p) === true && prov.chitSvgSpecs(p).length > 0, 'extra chit specs ' + p);
  }
}
`
	runJSHarness(t, "provider_emblem_badges",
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
		"/app-playback.js",
		"/app-audio.js",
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

func TestStage7HeaderNoticeSlotAndCallouts(t *testing.T) {
	solidTokens := []string{
		"ok_solid", "active_solid", "waiting_solid", "hold_solid",
		"review_solid", "input_solid", "recover_solid", "warn_solid",
		"err_solid", "err_solid_fg", "sealed_solid", "info_solid",
		"superseded_solid", "callout_bg",
	}
	for _, fariPath := range []string{"styles/00_tokens.fari", "themes/aurora.fari"} {
		raw, err := os.ReadFile(fariPath)
		if err != nil {
			t.Fatalf("read %s: %v", fariPath, err)
		}
		txt := string(raw)
		for _, tok := range solidTokens {
			if !strings.Contains(txt, "token "+tok+" =") {
				t.Fatalf("%s missing Stage 7 token %q", fariPath, tok)
			}
		}
	}
	for _, cssPath := range []string{"assets/styles.css", "assets/aurora.css"} {
		raw, err := os.ReadFile(cssPath)
		if err != nil {
			t.Fatalf("read %s: %v", cssPath, err)
		}
		txt := strings.Join(strings.Fields(string(raw)), " ")
		if !strings.Contains(txt, "--err-solid:") || !strings.Contains(txt, "--err-solid-fg: #ff97a5;") {
			t.Fatalf("%s missing compiled --err-solid / --err-solid-fg: #ff97a5", cssPath)
		}
		if !strings.Contains(txt, "--input-solid:") || !strings.Contains(txt, "--recover-solid:") || !strings.Contains(txt, "--review-solid:") {
			t.Fatalf("%s missing compiled input/recover/review solid tokens", cssPath)
		}
	}
	qiCSSRaw, err := os.ReadFile("assets/question_inbox.css")
	if err != nil {
		t.Fatalf("read assets/question_inbox.css: %v", err)
	}
	qiCSS := string(qiCSSRaw)
	for _, want := range []string{"var(--info-solid)", "var(--warn-solid)", "var(--err-solid)", "var(--ok-solid)", "var(--input-solid)", "var(--waiting-solid)"} {
		if !strings.Contains(qiCSS, want) {
			t.Fatalf("question_inbox.css missing opaque token %q", want)
		}
	}
	idxRaw, err := os.ReadFile("assets/index.html")
	if err != nil {
		t.Fatalf("read assets/index.html: %v", err)
	}
	idx := string(idxRaw)
	for _, sym := range []string{`id="g-recover"`, `id="g-input"`, `id="g-sealed"`, `id="g-info"`, `id="swarm-notice-slot"`, `id="swarm-input-bar"`, `id="btn-review-input"`, `id="swarm-blockers-panel"`, `id="btn-close-blockers-panel"`, `id="swarm-failed-bar"`, `id="btn-inspect-failed"`} {
		if !strings.Contains(idx, sym) {
			t.Fatalf("index.html missing %s", sym)
		}
	}

	prelude := `
function assert(cond, msg) { if (!cond) throw new Error('ASSERT FAILED: ' + msg); }
const domIds = {};
class CL {
  constructor(init) { this.s = new Set(String(init || '').split(/\s+/).filter(Boolean)); }
  add(...xs) { for (const x of xs) if (x) this.s.add(x); }
  remove(...xs) { for (const x of xs) this.s.delete(x); }
  toggle(x, f) { const on = f === undefined ? !this.s.has(x) : Boolean(f); if (on) this.s.add(x); else this.s.delete(x); return on; }
  contains(x) { return this.s.has(x); }
  toString() { return Array.from(this.s).join(' '); }
}
let summaryWrites = 0;
function mkEl(id, cls = '', tag = 'div') {
  const el = {
    id, tagName: tag.toUpperCase(), nodeType: 1, hidden: false, isConnected: true, inert: false,
    classList: new CL(cls), dataset: {}, style: { setProperty() {}, removeProperty() {} },
    _attrs: new Map(), _text: '', _html: '', _listeners: new Map(), children: [], parentNode: null,
    get className() { return this.classList.toString(); },
    set className(v) { this.classList = new CL(v); },
    get textContent() { return this.children.length ? this.children.map(c => c.textContent).join('') : this._text; },
    set textContent(v) { this.children = []; this._text = String(v ?? ''); },
    get innerHTML() { return this._html; },
    set innerHTML(v) {
      if (this.id === 'sw-summary-text') summaryWrites += 1;
      this._html = String(v ?? '');
      if (!this._html) this.children = [];
    },
    setAttribute(k, v) { this._attrs.set(k, String(v)); if (k === 'hidden') this.hidden = true; if (k === 'role') this.role = String(v); },
    getAttribute(k) { return this._attrs.has(k) ? this._attrs.get(k) : null; },
    removeAttribute(k) { this._attrs.delete(k); if (k === 'hidden') this.hidden = false; },
    addEventListener(ev, fn) { const l = this._listeners.get(ev) || []; l.push(fn); this._listeners.set(ev, l); },
    removeEventListener(ev, fn) { this._listeners.set(ev, (this._listeners.get(ev) || []).filter(f => f !== fn)); },
    dispatchClick(target) { for (const fn of (this._listeners.get('click') || [])) fn({ target: target || this, preventDefault() {}, stopPropagation() {} }); },
    appendChild(c) { c.parentNode = this; this.children.push(c); return c; },
    removeChild(c) { const i = this.children.indexOf(c); if (i >= 0) this.children.splice(i, 1); c.parentNode = null; return c; },
    remove() { if (this.parentNode) this.parentNode.removeChild(this); },
    querySelector() { return null; },
    querySelectorAll() { return []; },
    closest() { return null; },
    contains(n) { let c = n; while (c) { if (c === this) return true; c = c.parentNode; } return false; },
    scrollIntoView() {},
    focus() { el._focused = true; if (globalThis.document) globalThis.document.activeElement = el; },
  };
  if (id) domIds[id] = el;
  return el;
}
for (const [id, cls, tag] of [
  ['connection-banner', 'inline-banner err callout callout-err hidden', 'div'],
  ['connection-banner-text', 'callout-body', 'span'],
  ['btn-refresh-creds', 'btn-primary btn-sm hidden', 'button'],
  ['btn-retry-connection', 'btn-secondary btn-sm', 'button'],
  ['swarm-notice-slot', 'notice-slot hidden', 'div'],
  ['swarm-input-bar', 'inline-banner input callout callout-input hidden', 'div'],
  ['swarm-input-text', 'callout-body', 'span'],
  ['btn-review-input', 'btn-secondary btn-sm', 'button'],
  ['swarm-blockers-panel', 'notice-overlay hidden', 'div'],
  ['btn-close-blockers-panel', 'btn-ghost btn-icon', 'button'],
  ['swarm-blockers', 'blocker-region hidden', 'section'],
  ['swarm-failed-bar', 'inline-banner err callout callout-err hidden', 'div'],
  ['swarm-failed-text', 'callout-body', 'span'],
  ['btn-inspect-failed', 'btn-secondary btn-sm hidden', 'button'],
  ['swarm-detached-bar', 'detached-bar hidden', 'div'],
  ['swarm-detached-text', 'muted-text', 'span'],
  ['btn-follow-chat-inline', 'btn-link', 'button'],
  ['swarm-lineage-bar', 'lineage-bar hidden', 'div'],
  ['swarm-breadcrumb', 'breadcrumb-strip', 'nav'],
  ['btn-prune-branch', 'btn-danger-soft btn-sm hidden', 'button'],
  ['sw-ov-goal-bar', 'goal-bar hidden', 'div'],
  ['sw-ov-goal', 'goal-caption hidden', 'button'],
  ['sw-ov-goal-expanded', 'goal-expanded hidden', 'div'],
  ['board-caption', 'sound-caption', 'div'],
  ['replay-caption', 'sound-caption', 'div'],
  ['tape-caption', 'sound-caption', 'div'],
  ['sw-summary-text', 'summary-text', 'span'],
  ['sw-summary-elapsed', 'summary-elapsed hidden', 'span'],
  ['sw-step-bar', 'board-step-bar hidden', 'div'],
  ['swarm-status-glyph', 'glyph-slot', 'span'],
  ['swarm-title', 'topic-title', 'h1'],
  ['btn-swarm-switcher', 'title-switcher hidden', 'button'],
  ['swarm-switcher-text', 'topic-title', 'span'],
  ['swarm-switcher-popover', 'popover runs-popover', 'div'],
  ['swarm-switcher-bar', 'switcher-triage-bar', 'div'],
  ['swarm-switcher-list', 'runs-list', 'div'],
  ['swarm-loading', 'hidden', 'div'],
  ['swarm-empty', 'hidden', 'section'],
  ['swarm-workspace', '', 'div'],
  ['swarm-hero-header', '', 'div'],
  ['swarm-identity', '', 'div'],
  ['swarm-host-badge', 'hidden', 'span'],
  ['tab-swarm', 'tab-panel active', 'section'],
  ['subtab-overview', 'subtab-panel active', 'div'],
  ['subtab-members', 'subtab-panel', 'div'],
  ['graph-live-region', 'sr-only', 'div'],
  ['toast-region', 'toast-region', 'div'],
  ['freshness-dot', 'status-dot muted', 'span'],
  ['freshness-label', 'freshness-label', 'span'],
  ['freshness-btn', 'freshness-btn', 'button'],
  ['freshness-popover-body', 'popover-body', 'div'],
  ['freshness-mesh-badge', 'hidden', 'span'],
  ['freshness-mesh-section', 'hidden', 'div'],
]) mkEl(id, cls, tag);
domIds['connection-banner'].setAttribute('role', 'alert');
domIds['swarm-input-bar'].setAttribute('role', 'status');
domIds['swarm-input-bar'].setAttribute('aria-live', 'polite');
domIds['swarm-failed-bar'].setAttribute('role', 'alert');
domIds['board-caption'].hidden = true;
domIds['replay-caption'].hidden = true;
domIds['tape-caption'].hidden = true;
domIds['swarm-notice-slot'].setAttribute('data-notice-empty', '1');
domIds['swarm-blockers-panel'].appendChild(domIds['btn-close-blockers-panel']);
domIds['swarm-blockers-panel'].appendChild(domIds['swarm-blockers']);
domIds['sw-ov-goal-bar'].appendChild(domIds['sw-ov-goal']);
domIds['sw-ov-goal-bar'].appendChild(domIds['sw-ov-goal-expanded']);
domIds['swarm-detached-bar'].appendChild(domIds['swarm-detached-text']);
domIds['swarm-detached-bar'].appendChild(domIds['btn-follow-chat-inline']);
domIds['sw-step-bar'].setAttribute('aria-valuenow', '0');

const docRoot = mkEl('__html', '', 'html');
globalThis.window = globalThis;
globalThis.document = {
  hidden: false, title: '', activeElement: null, documentElement: docRoot, body: mkEl('__body', '', 'body'),
  getElementById: (id) => domIds[id] || null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => mkEl('', '', tag),
};
globalThis.location = { search: '', pathname: '/', href: 'http://localhost/' };
globalThis.addEventListener = () => {};
globalThis.removeEventListener = () => {};
globalThis.innerWidth = 1024;
globalThis.innerHeight = 768;
globalThis.navigator = { onLine: true };
globalThis.localStorage = { getItem: () => null, setItem: () => {}, removeItem: () => {} };
globalThis.fetch = () => Promise.resolve({ ok: true, status: 200, json: async () => ({}) });
globalThis.setTimeout = (fn) => 1;
globalThis.clearTimeout = () => {};
const focusedKeys = [];
window.__nectere = {
  graph: {
    createGraphController: () => ({
      setModel() {}, setSelectedKey(k) { focusedKeys.push('sel:' + k); }, focusNode(k) { focusedKeys.push('foc:' + k); },
      setOrientation() {}, setPointedKey() {}, clearManualOrientation() {},
    }),
  },
};
`
	script := `
const N = window.__nectere;
const C = N._swarmInternals;
C.renderSwarmDetailInspector = () => {};
C.renderSwarmList = () => {};
C.renderWorkspacePeersChip = () => {};
C.hideWorkspacePeersUI = () => {};
C.renderSwarmMembers = () => {};
C.syncDecisionCardsPanel = () => {};

const visibleText = (h) => String(h || '').replace(/<[^>]+>/g, ' ');
const titleTexts = (h) => Array.from(String(h || '').matchAll(/title="([^"]*)"/g), (m) => m[1]).join(' | ');
const hasVisiblePct = (h) => visibleText(h).includes('%') || titleTexts(h).includes('%');

// 1. No visible progress % including default swarmProgressRingHtml title and switcher rows.
const defaultRing = C.swarmProgressRingHtml(42);
assert(!hasVisiblePct(defaultRing) && defaultRing.includes('title="Swarm progress"'), 'default ring title omits %: ' + defaultRing);

const sw = {
  swarm_id: 'swm-s7', title: 'Stage 7', status: 'active', goal_purpose: 'Ship clean header notices',
  lineage: { depth: 1, parent_swarm_id: 'swm-root', child_swarm_ids: [] },
  task_order: ['t_ok', 't_old', 't_beta', 't_gamma', 't_done_w2', 't_hold'],
  tasks: {
    t_ok: { name: 't_ok', status: 'accepted', assignee: 'w1' },
    t_old: { name: 't_old', status: 'superseded', superseded_by: ['t_beta'], assignee: '' },
    t_beta: { name: 't_beta', status: 'active', assignee: 'w1' },
    t_gamma: { name: 't_gamma', status: 'active', assignee: 'w2' },
    t_done_w2: { name: 't_done_w2', status: 'accepted', assignee: 'w2' },
    t_hold: { name: 't_hold', status: 'waiting_hold' },
  },
  members: {
    w1: { name: 'w1', role: 'worker', state: 'working' },
    w2: { name: 'w2', role: 'worker', state: 'working' },
  },
  accords: {},
  attention: [
    { id: 'ev-stale', kind: 'pending_question', pending: true, revision: 'r0', member_name: 'w0', task_name: 't_old', summary: 'stale on superseded' },
    { id: 'ev-auto', kind: 'recovery_started', pending: true, revision: 'ra', member_name: 'w1', task_name: 't_beta', summary: 'silent recovery' },
    { id: 'ev-1', kind: 'pending_question', pending: true, revision: 'r1', member_name: 'w1', task_name: 't_beta', summary: 'Confirm schema' },
    { id: 'ev-1', kind: 'pending_question', pending: true, revision: 'r1', member_name: 'w1', task_name: 't_beta', summary: 'Confirm schema' },
    { id: 'ev-2', kind: 'pending_permission', pending: true, revision: 'r2', member_name: 'w2', summary: 'Run tool' },
  ],
};
const swRoot = { swarm_id: 'swm-root', title: 'Root', status: 'active', task_count: 5, accepted_tasks: 2, active_tasks: 2, blocked_tasks: 0, failed_tasks: 0, member_count: 2 };
const swDone = { swarm_id: 'swm-done', title: 'Finished', status: 'completed', task_count: 4, accepted_tasks: 4, active_tasks: 0, blocked_tasks: 0, failed_tasks: 0, member_count: 1 };
Object.assign(C.S, {
  swarmsLoaded: true, swarms: [swRoot, sw, swDone], activeSwarm: sw, selectedSwarmId: 'swm-s7',
  chatSwarmId: 'swm-root', autoFollowConv: false, switcherFilter: 'all', overviewMode: 'graph',
});

C.renderSwarmChrome();
const sumHtml = domIds['sw-summary-text'].innerHTML;
assert(!sumHtml.includes('m-pct') && !sumHtml.includes('%'), 'header omits m-pct and %: ' + sumHtml);
assert(!sumHtml.includes('issue') && !sumHtml.includes('held'), 'header omits issues/held: ' + sumHtml);
assert(sumHtml.includes('>2 needs input</button>'), 'deduped actionable count excludes duplicate, superseded, and silent recovery: ' + sumHtml);
assert(sumHtml.includes('data-attn-target="t_beta"'), 'header target matches first pending task t_beta: ' + sumHtml);
assert(domIds['sw-step-bar'].getAttribute('aria-valuenow') === '40', 'step bar aria-valuenow preserved: ' + domIds['sw-step-bar'].getAttribute('aria-valuenow'));
assert(!hasVisiblePct(domIds['swarm-status-glyph'].innerHTML) && domIds['swarm-status-glyph'].innerHTML.includes('2/5 accepted · 1 skipped'), 'hero ring title omits %: ' + domIds['swarm-status-glyph'].innerHTML);

// Duplicate cached render must not rewrite #sw-summary-text DOM.
const writesBefore = summaryWrites;
C.renderBoardHeaderBar(sw);
assert(summaryWrites === writesBefore, 'duplicate cached render avoids rewriting #sw-summary-text');

// Click selects matching pending task t_beta.
const fakeBtn = { closest: () => ({ dataset: { headerAttn: 'input', attnKind: 'task', attnTarget: 't_beta' }, getAttribute: () => '' }) };
domIds['sw-summary-text'].dispatchClick(fakeBtn);
assert(C.S.selectedSwarmItem?.kind === 'task' && C.S.selectedSwarmItem?.id === 't_beta', 'click selects t_beta: ' + JSON.stringify(C.S.selectedSwarmItem));

// Stale click target does not overwrite selection.
const staleBtn = { closest: () => ({ dataset: { headerAttn: 'input', attnKind: 'task', attnTarget: 't_missing' }, getAttribute: () => '' }) };
domIds['sw-summary-text'].dispatchClick(staleBtn);
assert(C.S.selectedSwarmItem?.id === 't_beta', 'stale target ignored');

// Unscoped attention on w2 resolves to active t_gamma (not accepted t_done_w2).
sw.attention = [{ id: 'ev-2', kind: 'pending_permission', pending: true, revision: 'r2', member_name: 'w2', summary: 'Run tool' }];
C.renderBoardHeaderBar(sw);
assert(domIds['sw-summary-text'].innerHTML.includes('>1 needs input</button>') && domIds['sw-summary-text'].innerHTML.includes('data-attn-target="t_gamma"'),
  'unscoped attention matches active t_gamma: ' + domIds['sw-summary-text'].innerHTML);

// Switcher rows omit % for both active and completed swarms.
C.renderSwarmSwitcherList();
const swListHtml = domIds['swarm-switcher-list'].innerHTML;
assert(!hasVisiblePct(swListHtml), 'switcher rows contain zero %: text=' + visibleText(swListHtml) + ' titles=' + titleTexts(swListHtml));
assert(swListHtml.includes('>2/5<') && swListHtml.includes('>Done<'), 'switcher shows fraction for active and Done for completed: ' + swListHtml);

// 2. Failed -> silent recovery -> running -> in review -> clean completion transitions.
sw.attention = [];
sw.tasks.t_gamma.status = 'rejected';
sw.tasks.t_gamma.resolution_reason = 'boom';
C.renderBoardHeaderBar(sw);
assert(domIds['sw-summary-text'].innerHTML.includes('>1 failed</button>') && domIds['sw-summary-text'].innerHTML.includes('data-attn-target="t_gamma"'),
  'failed task renders actionable 1 failed: ' + domIds['sw-summary-text'].innerHTML);
assert(!domIds['swarm-failed-bar'].classList.contains('hidden'), 'failed notice bar becomes wanted');

// Silent recovery: t_gamma superseded by t_rec -> plain text 1 recovering (no button, no failed notice).
sw.tasks.t_gamma.status = 'superseded';
sw.tasks.t_gamma.superseded_by = ['t_rec'];
sw.task_order.push('t_rec');
sw.tasks.t_rec = { name: 't_rec', status: 'active', assignee: 'w2', superseded_from: 't_gamma' };
C.renderBoardHeaderBar(sw);
const recHtml = domIds['sw-summary-text'].innerHTML;
assert(recHtml.includes('<span class="m-recover">1 recovering</span>') && !recHtml.includes('<button'), 'silent recovery is plain text, never actionable: ' + recHtml);
assert(domIds['swarm-failed-bar'].classList.contains('hidden'), 'failed notice clears on silent recovery');

// Running only (t_rec accepted, t_beta active).
sw.tasks.t_rec.status = 'accepted';
C.renderBoardHeaderBar(sw);
assert(domIds['sw-summary-text'].innerHTML.includes('<span class="m-active">1 running</span>'), 'running state shown: ' + domIds['sw-summary-text'].innerHTML);

// In review only.
sw.tasks.t_beta.status = 'reported';
C.renderBoardHeaderBar(sw);
assert(domIds['sw-summary-text'].innerHTML.includes('<span class="m-review">1 in review</span>'), 'in review state shown: ' + domIds['sw-summary-text'].innerHTML);

// All accepted -> no attention item.
sw.tasks.t_beta.status = 'accepted';
sw.tasks.t_hold.status = 'accepted';
C.renderBoardHeaderBar(sw);
assert(!domIds['sw-summary-text'].innerHTML.includes('v-sep'), 'all accepted omits attention item: ' + domIds['sw-summary-text'].innerHTML);

// 3. Single priority-ordered notice slot across all 7 tiers + out-of-flow overlays.
const noticeIds = ['connection-banner', 'swarm-input-bar', 'swarm-failed-bar', 'swarm-detached-bar', 'swarm-lineage-bar', 'sw-ov-goal-bar', 'board-caption'];
const assertWinner = (wantId, label) => {
  for (const id of noticeIds) {
    const el = domIds[id];
    const isWin = id === wantId;
    const isSup = el.classList.contains('notice-suppressed');
    const isOwnHidden = el.hidden || el.classList.contains('hidden');
    if (isWin) assert(!isOwnHidden && !isSup && el.getAttribute('aria-hidden') !== 'true' && el.getAttribute('data-notice-winner') === '1', label + ': expected winner ' + id);
    else assert(isOwnHidden || (isSup && el.getAttribute('aria-hidden') === 'true'), label + ': expected ' + id + ' hidden or suppressed');
  }
};
sw.tasks.t_beta.status = 'rejected';
sw.attention = [{ id: 'ev-9', kind: 'pending_permission', pending: true, revision: 'r9', member_name: 'w1', task_name: 't_beta', summary: 'Approve' }];
C.renderSwarmChrome();
C.renderSwarmBlockers(sw);
C.syncGoalCaption(sw);
N.soundPicker.caption('Live narration line');
N.ui.setOutage('Lost sidecar connection');
assertWinner('connection-banner', 'tier 1 connection');
assert(domIds['swarm-notice-slot'].classList.contains('hidden') && domIds['swarm-notice-slot'].getAttribute('data-notice-empty') === '1', 'slot collapsed when connection banner wins');
assert(!domIds['swarm-detached-bar'].classList.contains('hidden'), 'producer own hidden state preserved while suppressed');
assert(domIds['connection-banner'].getAttribute('role') === 'alert' && domIds['swarm-failed-bar'].getAttribute('role') === 'alert', 'alert roles preserved');

// Disconnected element ignored by coordinator.
domIds['connection-banner'].isConnected = false;
assert(N.ui.syncNoticeSlot() === 'input', 'disconnected banner ignored');
domIds['connection-banner'].isConnected = true;
N.ui.syncNoticeSlot();

N.ui.setOutage('');
assertWinner('swarm-input-bar', 'tier 2 input');
assert(domIds['swarm-notice-slot'].getAttribute('data-notice-active') === 'input', 'slot tracks active input');
assert(domIds['swarm-input-text'].textContent.includes('1 needs input') && domIds['swarm-input-text'].textContent.includes('@w1'), 'input summary text shown: ' + domIds['swarm-input-text'].textContent);
assert(domIds['swarm-blockers-panel'].classList.contains('hidden') && domIds['btn-review-input'].getAttribute('aria-expanded') === 'false', 'blockers overlay starts closed');
domIds['btn-review-input'].dispatchClick();
assert(!domIds['swarm-blockers-panel'].classList.contains('hidden') && domIds['btn-review-input'].getAttribute('aria-expanded') === 'true', 'Review opens blockers overlay');
assert(domIds['swarm-notice-slot'].getAttribute('data-notice-overlay') === '1', 'open blockers overlay marks data-notice-overlay');
assert(N.ui.hasOpenPopover(), 'hasOpenPopover includes open blockers overlay');
// Connection outage suppresses open overlay without losing open state; clearing restores it.
N.ui.setOutage('Transient drop');
assert(domIds['swarm-blockers-panel'].classList.contains('notice-suppressed') && domIds['swarm-blockers-panel'].inert === true && domIds['btn-review-input'].getAttribute('aria-expanded') === 'false', 'outage suppresses open blockers overlay');
N.ui.setOutage('');
assert(!domIds['swarm-blockers-panel'].classList.contains('notice-suppressed') && domIds['btn-review-input'].getAttribute('aria-expanded') === 'true', 'clearing outage restores blockers overlay');
// Close button closes overlay and returns focus to Review button.
domIds['btn-close-blockers-panel'].dispatchClick();
assert(domIds['swarm-blockers-panel'].classList.contains('hidden') && domIds['btn-review-input'].getAttribute('aria-expanded') === 'false' && globalThis.document.activeElement === domIds['btn-review-input'], 'Close button closes overlay and restores focus');
// Duplicate pending IDs yield matching 1-count across header, input summary, and blocker cards.
sw.attention = [
  { id: 'ev-9', kind: 'pending_permission', pending: true, revision: 'r9', member_name: 'w1', task_name: 't_beta', summary: 'Approve' },
  { id: 'ev-9', kind: 'pending_permission', pending: true, revision: 'r9', member_name: 'w1', task_name: 't_beta', summary: 'Approve dup' },
];
C.renderBoardHeaderBar(sw);
C.renderSwarmBlockers(sw);
assert(domIds['sw-summary-text'].innerHTML.includes('1 needs input') && !domIds['sw-summary-text'].innerHTML.includes('2 needs input'), 'header deduplicates duplicate pending IDs: ' + domIds['sw-summary-text'].innerHTML);
assert(domIds['swarm-input-text'].textContent.includes('1 needs input') && !domIds['swarm-input-text'].textContent.includes('2 needs input'), 'input summary matches deduplicated header count: ' + domIds['swarm-input-text'].textContent);
assert(domIds['swarm-blockers'].children.length === 1, 'blocker list deduplicates duplicate pending IDs, got ' + domIds['swarm-blockers'].children.length);
assertWinner('swarm-input-bar', 'tier 2 input (dedup)');
// Stale attention on a superseded task must not suppress a current failure or contradict header.
const origBetaAssignee = sw.tasks.t_beta.assignee;
sw.tasks.t_beta.assignee = 'w1';
sw.tasks.t_sup_stale = { name: 't_sup_stale', status: 'superseded', assignee: '' };
sw.attention = [
  { id: 'ev-stale-sup', kind: 'pending_permission', pending: true, revision: 'rs', member_name: 'w1', task_name: 't_sup_stale', summary: 'Stale prompt' },
];
C.renderBoardHeaderBar(sw);
C.renderSwarmBlockers(sw);
assert(domIds['sw-summary-text'].innerHTML.includes('1 failed') && !domIds['sw-summary-text'].innerHTML.includes('needs input'), 'header ignores superseded task attention: ' + domIds['sw-summary-text'].innerHTML);
assert(domIds['swarm-input-bar'].classList.contains('hidden') && domIds['swarm-blockers'].classList.contains('hidden') && domIds['swarm-blockers'].children.length === 0 && domIds['swarm-blockers-panel'].classList.contains('hidden'), 'input bar and blockers ignore superseded task attention');
assertWinner('swarm-failed-bar', 'superseded attention yields to current failure');
// In-place lineage recovery (status still incomplete/active, superseded via superseded_from) also updates blockerContentSig and yields to current failure.
const prevLineageFn = N.graph.computeTaskRecoveryLineage;
const origTaskOrder = sw.task_order.slice();
sw.tasks.t_sup_stale = { name: 't_sup_stale', status: 'incomplete', assignee: '' };
sw.task_order = [...origTaskOrder, 't_sup_stale'];
N.graph.computeTaskRecoveryLineage = (s) => {
  const supersededBy = new Map();
  for (const t of Object.values(s?.tasks || {})) if (t?.superseded_from) supersededBy.set(t.superseded_from, t);
  return { supersededBy, bypassedBy: new Map() };
};
assert(C.blockerContentSig(sw) !== '', 'active/incomplete target keeps non-empty blockerContentSig');
sw.tasks.t_rec_new = { name: 't_rec_new', status: 'active', assignee: 'w2', superseded_from: 't_sup_stale' };
sw.task_order = [...origTaskOrder, 't_sup_stale', 't_rec_new'];
assert(C.blockerContentSig(sw) === '', 'adding superseding recovery task clears blockerContentSig: ' + C.blockerContentSig(sw));
C.renderBoardHeaderBar(sw);
C.renderSwarmBlockers(sw);
assert(domIds['sw-summary-text'].innerHTML.includes('1 failed') && !domIds['sw-summary-text'].innerHTML.includes('needs input'), 'header ignores lineage-recovered task attention: ' + domIds['sw-summary-text'].innerHTML);
assert(domIds['swarm-input-bar'].classList.contains('hidden') && domIds['swarm-blockers'].children.length === 0, 'input bar and blockers ignore lineage-recovered task attention');
assertWinner('swarm-failed-bar', 'lineage-recovered attention yields to current failure');
N.graph.computeTaskRecoveryLineage = prevLineageFn;
sw.task_order = origTaskOrder;
// Cancelled swarm hides both header needs-input and input notice/blockers.
sw.attention = [{ id: 'ev-9', kind: 'pending_permission', pending: true, revision: 'r9', member_name: 'w1', task_name: 't_beta', summary: 'Approve' }];
const origStatus = sw.status;
sw.status = 'cancelled';
C.renderBoardHeaderBar(sw);
C.renderSwarmBlockers(sw);
assert(!domIds['sw-summary-text'].innerHTML.includes('needs input') && domIds['swarm-input-bar'].classList.contains('hidden') && domIds['swarm-blockers'].children.length === 0, 'cancelled swarm hides needs-input in header and notice slot');
sw.status = origStatus;
delete sw.tasks.t_sup_stale;
delete sw.tasks.t_rec_new;
sw.tasks.t_beta.assignee = origBetaAssignee;
C.renderBoardHeaderBar(sw);
C.renderSwarmBlockers(sw);
// Re-open, then clear blockers -> auto-hides bar and auto-closes overlay.
domIds['btn-review-input'].dispatchClick();
sw.attention = [];
C.renderSwarmBlockers(sw);
assert(domIds['swarm-input-bar'].classList.contains('hidden') && domIds['swarm-blockers-panel'].classList.contains('hidden'), 'clearing attention auto-hides input bar and closes overlay');
assertWinner('swarm-failed-bar', 'tier 3 failed');
domIds['btn-inspect-failed'].dispatchClick();
assert(C.S.selectedSwarmItem?.kind === 'task' && C.S.selectedSwarmItem?.id === 't_beta', 'inspect failed button selects failed task');

sw.tasks.t_beta.status = 'accepted';
C.renderBoardHeaderBar(sw);
assertWinner('swarm-detached-bar', 'tier 4 detached');

C.updateDetachedBar(sw, 'swm-s7', 'swm-s7');
assertWinner('swarm-lineage-bar', 'tier 5 lineage');

sw.lineage = { depth: 0, parent_swarm_id: '', child_swarm_ids: [] };
C.renderSwarmBreadcrumb(sw);
assertWinner('sw-ov-goal-bar', 'tier 6 goal');
C.S.goalExpanded = true;
C.syncGoalCaption(sw);
assert(domIds['swarm-notice-slot'].getAttribute('data-notice-expanded') === '1', 'expanded goal sets data-notice-expanded');
C.S.goalExpanded = false;
C.syncGoalCaption(sw);
assert(domIds['swarm-notice-slot'].getAttribute('data-notice-expanded') === null, 'collapsed goal clears data-notice-expanded');

sw.goal_purpose = '';
C.syncGoalCaption(sw);
assertWinner('board-caption', 'tier 7 caption');

N.soundPicker.caption('');
assert(domIds['swarm-notice-slot'].classList.contains('hidden') && domIds['swarm-notice-slot'].getAttribute('data-notice-empty') === '1', 'empty slot hides when all clear');

// 4. Toasts remain separate with shared callout class and glyph slot.
N.ui.showToast('Disk full', { variant: 'err' });
assert(domIds['toast-region'].children.length === 1, 'toast rendered in separate toast-region');
const tEl = domIds['toast-region'].children[0];
assert(tEl.classList.contains('toast') && tEl.classList.contains('callout') && tEl.classList.contains('callout-err'), 'toast uses shared callout-err class: ' + tEl.className);
assert(tEl.children[0].classList.contains('callout-glyph') && tEl.children[0].innerHTML.includes('g-err'), 'toast prepends callout glyph: ' + tEl.children[0].innerHTML);
assert(tEl.children[1].textContent === 'Disk full', 'toast body preserved');
`
	runJSHarness(t, t.Name(), []string{
		"assets/js/01_format.js",
		"assets/js/02_api.js",
		"assets/js/03_ui.js",
		"assets/js/03_ui_prefs.js",
		"assets/js/03_sound_picker.js",
		"assets/js/05_swarm.js",
		"assets/js/05_swarm_chrome.js",
		"assets/js/05_swarm_overview.js",
	}, false, prelude, script)
}

func TestStage7NoticeSlotAndCalloutsChromeLayout(t *testing.T) {
	browser := os.Getenv("NECTERE_TEST_CHROME")
	if browser == "" {
		t.Skip("set NECTERE_TEST_CHROME to run 400px notice-slot and callout layout checks")
	}
	dir := t.TempDir()
	for _, f := range []string{"styles.css", "plan.css", "aurora.css", "question_inbox.css"} {
		data, err := os.ReadFile(filepath.Join("assets", f))
		if err != nil {
			t.Fatalf("read assets/%s: %v", f, err)
		}
		if err := os.WriteFile(filepath.Join(dir, f), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{
		"01_format.js", "02_api.js", "03_ui.js", "03_ui_prefs.js",
		"05_swarm.js", "05_swarm_chrome.js", "05_swarm_outcome.js", "05_swarm_overview.js",
	} {
		data, err := os.ReadFile(filepath.Join("assets", "js", f))
		if err != nil {
			t.Fatalf("read assets/js/%s: %v", f, err)
		}
		if err := os.WriteFile(filepath.Join(dir, f), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	page := `<!doctype html><html lang="en" data-theme="aurora"><head><meta charset="utf-8">
<link rel="stylesheet" href="styles.css">
<link rel="stylesheet" href="plan.css">
<link rel="stylesheet" href="aurora.css">
<link rel="stylesheet" href="question_inbox.css">
</head><body>
<div class="app">
  <div id="connection-banner" class="inline-banner err callout callout-err" role="alert">
    <span class="callout-glyph" aria-hidden="true"></span>
    <span id="connection-banner-text" class="callout-body">Very long sidecar disconnection error message that would normally wrap across three lines at 400px width.</span>
    <div class="banner-actions"><button type="button" class="btn-secondary btn-sm">Retry</button></div>
  </div>
  <main>
    <section id="tab-swarm" class="tab-panel active">
      <div id="swarm-notice-slot" class="notice-slot" data-notice-active="">
        <div id="board-caption" class="sound-caption" dir="auto" role="region">Very long live audio caption text that must stay on one line at 400px width without resizing the header slot.</div>
        <div id="swarm-lineage-bar" class="lineage-bar"><nav id="swarm-breadcrumb" class="breadcrumb-strip"><button class="crumb-btn">Root Swarm Name</button><span class="crumb-sep">›</span><span class="crumb-current">Child Branch [d=1]</span></nav><button id="btn-prune-branch" class="btn-danger-soft btn-sm">Prune Branch</button></div>
        <div id="swarm-detached-bar" class="detached-bar"><span id="swarm-detached-text" class="muted-text">Viewing run from very-long-remote-host.example (read-only · cached)</span><button id="btn-follow-chat-inline" class="btn-link">Follow active chat</button></div>
        <div id="swarm-failed-bar" class="inline-banner err callout callout-err" role="alert"><span class="callout-glyph" aria-hidden="true"></span><span id="swarm-failed-text" class="callout-body">3 failed — very long task title that must truncate cleanly at 400px</span><div class="banner-actions"><button id="btn-inspect-failed" class="btn-secondary btn-sm">Inspect</button></div></div>
        <div id="swarm-input-bar" class="inline-banner input callout callout-input hidden" role="status" aria-live="polite" aria-atomic="true"><span class="callout-glyph" aria-hidden="true"></span><span id="swarm-input-text" class="callout-body">5 needs input — @w1: Approve very long command that must stay on one line at 400px width</span><div class="banner-actions"><button id="btn-review-input" type="button" class="btn-secondary btn-sm" aria-expanded="false" aria-controls="swarm-blockers-panel">Review</button></div></div>
        <div id="swarm-blockers-panel" class="notice-overlay hidden" role="region" aria-label="Pending input requests"><div class="notice-overlay-head"><span class="notice-overlay-title">Action needed</span><button id="btn-close-blockers-panel" type="button" class="btn-ghost btn-icon" aria-label="Close pending input">✕</button></div><section id="swarm-blockers" class="blocker-region hidden" aria-label="Action needed"><div class="blocker-card callout callout-input"><div class="blocker-head"><span class="blocker-head-main">@w1 needs permission</span></div><div class="blocker-detail">Run command 1</div><div class="blocker-controls"><button id="allow-btn" class="btn-ok-soft btn-sm">Allow</button><button class="btn-danger-soft btn-sm">Deny</button></div></div><div class="blocker-card callout callout-input"><div class="blocker-head"><span class="blocker-head-main">@w2 needs permission</span></div><div class="blocker-detail">Run command 2</div><div class="blocker-controls"><button class="btn-ok-soft btn-sm">Allow</button></div></div><div class="blocker-card callout callout-input"><div class="blocker-head"><span class="blocker-head-main">@w3 needs permission</span></div><div class="blocker-detail">Run command 3</div><div class="blocker-controls"><button class="btn-ok-soft btn-sm">Allow</button></div></div><div class="blocker-card callout callout-input"><div class="blocker-head"><span class="blocker-head-main">@w4 needs permission</span></div><div class="blocker-detail">Run command 4</div><div class="blocker-controls"><button class="btn-ok-soft btn-sm">Allow</button></div></div><div class="blocker-card callout callout-input"><div class="blocker-head"><span class="blocker-head-main">@w5 needs permission</span></div><div class="blocker-detail">Run command 5</div><div class="blocker-controls"><button class="btn-ok-soft btn-sm">Allow</button></div></div></section></div>
        <div id="sw-ov-goal-bar" class="goal-bar"><button id="sw-ov-goal" type="button" class="goal-caption" aria-expanded="false" aria-controls="sw-ov-goal-expanded">Very long swarm goal description that must stay visible on one line at 400px inside the notice slot.</button><div id="sw-ov-goal-expanded" class="goal-expanded hidden" role="region" aria-label="Swarm goal details"><div>Full multi-line swarm goal text explaining every requirement and constraint across several wrapped lines at 400px viewport width so we verify the expanded overlay never displaces the graph canvas below.</div><div class="goal-constraints">Constraints: zero layout shift, fixed 38px slot, accessible overlay dismissal.</div></div></div>
      </div>
      <div id="swarm-workspace" style="height:200px"></div>
      <div id="samples">
        <div id="c-err" class="callout callout-err">Err</div>
        <div id="c-info" class="callout callout-info">Info</div>
        <div id="c-input" class="callout callout-input">Input</div>
        <div id="c-toast" class="toast err callout callout-err">Toast</div>
        <div id="c-qi" class="qi-banner is-err callout callout-err">QI</div>
        <div id="c-qicard" class="qi-card is-unresolved callout callout-input">QICard</div>
        <div id="c-dc" class="inline-banner err dc-error-banner callout callout-err">DC</div>
        <div id="c-insp" class="inspector-callout callout callout-err">Insp</div>
      </div>
    </section>
  </main>
</div>
<script src="01_format.js"></script>
<script>window.__nectere.api = {}; window.__nectere.dom = {};</script>
<script src="03_ui.js"></script>
<script>
const N = window.__nectere;
const ids = ['connection-banner', 'swarm-input-bar', 'swarm-failed-bar', 'swarm-detached-bar', 'swarm-lineage-bar', 'sw-ov-goal-bar', 'board-caption'];
const slot = document.getElementById('swarm-notice-slot');
const panel = document.getElementById('swarm-blockers-panel');
const region = document.getElementById('swarm-blockers');
const inputBar = document.getElementById('swarm-input-bar');
const revBtn = document.getElementById('btn-review-input');
const goalExp = document.getElementById('sw-ov-goal-expanded');
const goalBtn = document.getElementById('sw-ov-goal');
const ws = document.getElementById('swarm-workspace');
const conn = document.getElementById('connection-banner');
const measureSlot = (curId) => (curId === 'connection-banner' ? conn : slot).getBoundingClientRect();

// First verify transition from caption-only -> 5 pending inputs -> overlay open -> overlay closed without shifting graph.
for (const id of ids) { if (id !== 'board-caption') document.getElementById(id).classList.add('hidden'); }
N.ui.syncNoticeSlot();
const capSlotR = slot.getBoundingClientRect();
const capWsTop = ws.getBoundingClientRect().top;
region.classList.remove('hidden');
inputBar.classList.remove('hidden');
N.ui.syncNoticeSlot();
const inpClosedSlotR = slot.getBoundingClientRect();
const inpClosedWsTop = ws.getBoundingClientRect().top;
revBtn.click();
const inpOpenSlotR = slot.getBoundingClientRect();
const inpOpenWsTop = ws.getBoundingClientRect().top;
const panelR = panel.getBoundingClientRect();
const panelCS = getComputedStyle(panel);
const allowR = document.getElementById('allow-btn').getBoundingClientRect();
const inputOpen = {
  slotH: inpOpenSlotR.height, wsTop: inpOpenWsTop, expanded: revBtn.getAttribute('aria-expanded'),
  panelH: panelR.height, panelTop: panelR.top, slotBottom: inpOpenSlotR.bottom,
  panelLeft: panelR.left, panelRight: panelR.right, pos: panelCS.position, ovY: panelCS.overflowY, allowH: allowR.height,
};
// Outage interrupts while blocker overlay is open.
conn.classList.remove('hidden');
N.ui.syncNoticeSlot();
const outageDuringOverlay = {
  panelDisplay: getComputedStyle(panel).display,
  expanded: revBtn.getAttribute('aria-expanded'),
  wsTop: ws.getBoundingClientRect().top,
  connH: conn.getBoundingClientRect().height,
};
conn.classList.add('hidden');
N.ui.syncNoticeSlot();
document.getElementById('btn-close-blockers-panel').click();
const inpReclosedDisplay = getComputedStyle(panel).display;

// Now enable all 7 tiers and walk highest -> lowest.
for (const id of ids) document.getElementById(id).classList.remove('hidden');
const tiers = [];
let goalOpen = null;
for (const curId of ids) {
  const key = N.ui.syncNoticeSlot();
  const visible = ids.filter(id => getComputedStyle(document.getElementById(id)).display !== 'none');
  const r = measureSlot(curId);
  const wsTop = ws.getBoundingClientRect().top;
  tiers.push({ curId, key, visible, h: r.height, wsTop });
  if (curId === 'sw-ov-goal-bar') {
    goalExp.classList.remove('hidden');
    goalBtn.setAttribute('aria-expanded', 'true');
    N.ui.syncNoticeSlot();
    const gSlotR = slot.getBoundingClientRect();
    const gExpR = goalExp.getBoundingClientRect();
    const gExpCS = getComputedStyle(goalExp);
    goalOpen = {
      slotH: gSlotR.height, wsTop: ws.getBoundingClientRect().top,
      expH: gExpR.height, expTop: gExpR.top, slotBottom: gSlotR.bottom,
      expLeft: gExpR.left, expRight: gExpR.right, pos: gExpCS.position,
    };
    goalExp.classList.add('hidden');
    goalBtn.setAttribute('aria-expanded', 'false');
    N.ui.syncNoticeSlot();
  }
  if (curId === 'board-caption') document.getElementById(curId).hidden = true;
  else {
    document.getElementById(curId).classList.add('hidden');
    if (curId === 'swarm-input-bar') region.classList.add('hidden');
  }
}
const colors = {};
for (const sid of ['c-err', 'c-info', 'c-input', 'c-toast', 'c-qi', 'c-qicard', 'c-dc', 'c-insp']) {
  const cs = getComputedStyle(document.getElementById(sid));
  colors[sid] = { bg: cs.backgroundColor, fg: cs.color };
}
document.title = 'S7_LAYOUT:' + JSON.stringify({
  vw: window.innerWidth,
  capToInput: { capH: capSlotR.height, capWsTop, inpH: inpClosedSlotR.height, inpWsTop: inpClosedWsTop, reclosed: inpReclosedDisplay },
  inputOpen, outageDuringOverlay, goalOpen, tiers, colors,
});
</script></body></html>`
	p := filepath.Join(dir, "s7.html")
	if err := os.WriteFile(p, []byte(page), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(browser, "--headless", "--disable-gpu", "--no-first-run", "--no-default-browser-check",
		"--window-size=400,800", "--user-data-dir="+filepath.Join(dir, "prof"), "--dump-dom", "file://"+p).CombinedOutput()
	if err != nil {
		t.Fatalf("Chrome S7 layout run: %v\n%s", err, out)
	}
	raw := string(out)
	const marker = "<title>S7_LAYOUT:"
	s := strings.Index(raw, marker)
	if s < 0 {
		t.Fatalf("missing S7_LAYOUT marker:\n%s", raw)
	}
	rest := raw[s+len(marker):]
	e := strings.Index(rest, "</title>")
	var res struct {
		VW         int `json:"vw"`
		CapToInput struct {
			CapH     float64 `json:"capH"`
			CapWSTop float64 `json:"capWsTop"`
			InpH     float64 `json:"inpH"`
			InpWSTop float64 `json:"inpWsTop"`
			Reclosed string  `json:"reclosed"`
		} `json:"capToInput"`
		InputOpen struct {
			SlotH      float64 `json:"slotH"`
			WSTop      float64 `json:"wsTop"`
			Expanded   string  `json:"expanded"`
			PanelH     float64 `json:"panelH"`
			PanelTop   float64 `json:"panelTop"`
			SlotBottom float64 `json:"slotBottom"`
			PanelLeft  float64 `json:"panelLeft"`
			PanelRight float64 `json:"panelRight"`
			Pos        string  `json:"pos"`
			OvY        string  `json:"ovY"`
			AllowH     float64 `json:"allowH"`
		} `json:"inputOpen"`
		OutageDuringOverlay struct {
			PanelDisplay string  `json:"panelDisplay"`
			Expanded     string  `json:"expanded"`
			WSTop        float64 `json:"wsTop"`
			ConnH        float64 `json:"connH"`
		} `json:"outageDuringOverlay"`
		GoalOpen struct {
			SlotH      float64 `json:"slotH"`
			WSTop      float64 `json:"wsTop"`
			ExpH       float64 `json:"expH"`
			ExpTop     float64 `json:"expTop"`
			SlotBottom float64 `json:"slotBottom"`
			ExpLeft    float64 `json:"expLeft"`
			ExpRight   float64 `json:"expRight"`
			Pos        string  `json:"pos"`
		} `json:"goalOpen"`
		Tiers []struct {
			CurID   string   `json:"curId"`
			Key     string   `json:"key"`
			Visible []string `json:"visible"`
			H       float64  `json:"h"`
			WSTop   float64  `json:"wsTop"`
		} `json:"tiers"`
		Colors map[string]struct {
			BG string `json:"bg"`
			FG string `json:"fg"`
		} `json:"colors"`
	}
	if err := json.Unmarshal([]byte(html.UnescapeString(rest[:e])), &res); err != nil {
		t.Fatalf("decode S7_LAYOUT: %v", err)
	}
	var refH, refWSTop float64
	checkFixed := func(label string, h, wsTop float64) {
		if math.Abs(h-38) > 1.5 {
			t.Fatalf("%s height=%.2f at 400px, want ~38px", label, h)
		}
		if refH == 0 {
			refH, refWSTop = h, wsTop
		} else if math.Abs(h-refH) > 1 || math.Abs(wsTop-refWSTop) > 1 {
			t.Fatalf("%s resized/shifted at 400px: h=%.2f (ref %.2f) wsTop=%.2f (ref %.2f)", label, h, refH, wsTop, refWSTop)
		}
	}
	checkFixed("caption-only", res.CapToInput.CapH, res.CapToInput.CapWSTop)
	checkFixed("caption->5-inputs", res.CapToInput.InpH, res.CapToInput.InpWSTop)
	checkFixed("input-overlay-open", res.InputOpen.SlotH, res.InputOpen.WSTop)
	checkFixed("outage-during-overlay", res.OutageDuringOverlay.ConnH, res.OutageDuringOverlay.WSTop)
	checkFixed("goal-expanded-open", res.GoalOpen.SlotH, res.GoalOpen.WSTop)
	if res.InputOpen.Pos != "absolute" || res.InputOpen.Expanded != "true" || res.InputOpen.PanelH < 100 || res.InputOpen.PanelTop < res.InputOpen.SlotBottom || res.InputOpen.PanelLeft < 0 || res.InputOpen.PanelRight > float64(res.VW)+0.5 || res.InputOpen.AllowH < 20 {
		t.Fatalf("blockers overlay layout broken at 400px: %+v", res.InputOpen)
	}
	if res.OutageDuringOverlay.PanelDisplay != "none" || res.OutageDuringOverlay.Expanded != "false" || res.CapToInput.Reclosed != "none" {
		t.Fatalf("blockers overlay suppression/close broken: outage=%+v reclosed=%q", res.OutageDuringOverlay, res.CapToInput.Reclosed)
	}
	if res.GoalOpen.Pos != "absolute" || res.GoalOpen.ExpH < 40 || res.GoalOpen.ExpTop < res.GoalOpen.SlotBottom || res.GoalOpen.ExpLeft < 0 || res.GoalOpen.ExpRight > float64(res.VW)+0.5 {
		t.Fatalf("goal expanded overlay layout broken at 400px: %+v", res.GoalOpen)
	}
	for _, tr := range res.Tiers {
		if len(tr.Visible) != 1 || tr.Visible[0] != tr.CurID {
			t.Fatalf("tier %s stacked or wrong winner: visible=%v key=%q", tr.CurID, tr.Visible, tr.Key)
		}
		checkFixed("tier "+tr.CurID, tr.H, tr.WSTop)
	}
	for id, c := range res.Colors {
		if strings.Contains(c.BG, "rgba(") && !strings.HasSuffix(c.BG, ", 1)") {
			t.Fatalf("callout %s background is not opaque: %q", id, c.BG)
		}
		if c.BG == "" || c.BG == "transparent" || c.BG == "rgb(12, 13, 22)" {
			t.Fatalf("callout %s missing saturated fill: %q", id, c.BG)
		}
	}
	if res.Colors["c-err"].FG != "rgb(255, 151, 165)" {
		t.Fatalf("c-err fg=%q, want rgb(255, 151, 165) (#ff97a5)", res.Colors["c-err"].FG)
	}
	if res.Colors["c-err"].BG == res.Colors["c-info"].BG || res.Colors["c-err"].BG == res.Colors["c-input"].BG {
		t.Fatalf("callout tones collided: %+v", res.Colors)
	}
	t.Logf("Stage 7 400px layout OK: capToInput=%+v inputOpen=%+v outage=%+v goalOpen=%+v tiers=%+v colors=%+v", res.CapToInput, res.InputOpen, res.OutageDuringOverlay, res.GoalOpen, res.Tiers, res.Colors)

	// Verify real bindPopovers() + bindEscapeHandler() with bubbling clicks on all 3 external
	// blockers-panel triggers plus scoped header selection, outside-click dismissal, and Escape.
	trigPage := `<!doctype html><html lang="en" data-theme="aurora"><head><meta charset="utf-8">
<link rel="stylesheet" href="styles.css">
<link rel="stylesheet" href="plan.css">
<link rel="stylesheet" href="aurora.css">
</head><body>
<div class="app">
  <div id="connection-banner" class="inline-banner err callout callout-err hidden" role="alert"><span id="connection-banner-text" class="callout-body"></span></div>
  <main>
    <section id="tab-swarm" class="tab-panel active">
      <div class="topic-header">
        <div class="popover-anchor">
          <button id="btn-swarm-switcher" type="button" aria-expanded="false" aria-controls="swarm-switcher-popover">Swarm</button>
          <div id="swarm-switcher-popover" class="popover runs-popover hidden"><div id="swarm-switcher-bar"></div><div id="swarm-switcher-list"></div></div>
        </div>
        <div id="swarm-hero-actions" class="header-actions">
          <button id="sw-outcome-toggle" type="button" class="btn-ghost btn-sm hidden">Progress</button>
          <div class="summary-meta board-metrics tnum">
            <span id="sw-summary-text" class="summary-text"></span>
            <span id="sw-summary-elapsed" class="summary-elapsed hidden"></span>
          </div>
        </div>
        <div id="sw-step-bar" class="board-step-bar hidden" role="progressbar" aria-valuenow="0" aria-valuemin="0" aria-valuemax="100"></div>
      </div>
      <div id="swarm-notice-slot" class="notice-slot hidden" data-notice-empty="1">
        <div id="board-caption" class="sound-caption" hidden></div>
        <div id="swarm-lineage-bar" class="lineage-bar hidden"><nav id="swarm-breadcrumb" class="breadcrumb-strip"></nav><button id="btn-prune-branch" class="hidden"></button></div>
        <div id="swarm-detached-bar" class="detached-bar hidden"><span id="swarm-detached-text"></span><button id="btn-follow-chat-inline" class="hidden"></button></div>
        <div id="swarm-failed-bar" class="inline-banner err callout callout-err hidden" role="alert"><span id="swarm-failed-text" class="callout-body"></span><div class="banner-actions"><button id="btn-inspect-failed" class="btn-secondary btn-sm hidden">Inspect</button></div></div>
        <div id="swarm-input-bar" class="inline-banner input callout callout-input hidden" role="status" aria-live="polite" aria-atomic="true">
          <span class="callout-glyph" aria-hidden="true"></span>
          <span id="swarm-input-text" class="callout-body"></span>
          <div class="banner-actions"><button id="btn-review-input" type="button" class="btn-secondary btn-sm" aria-expanded="false" aria-controls="swarm-blockers-panel">Review</button></div>
        </div>
        <div id="swarm-blockers-panel" class="notice-overlay hidden" role="region" aria-label="Pending input requests">
          <div class="notice-overlay-head"><span class="notice-overlay-title">Action needed</span><button id="btn-close-blockers-panel" type="button" class="btn-ghost btn-icon" aria-label="Close pending input">✕</button></div>
          <section id="swarm-blockers" class="blocker-region hidden" aria-label="Action needed"></section>
        </div>
        <div id="sw-ov-goal-bar" class="goal-bar hidden"><button id="sw-ov-goal" type="button" class="goal-caption hidden" aria-expanded="false" aria-controls="sw-ov-goal-expanded"></button><div id="sw-ov-goal-expanded" class="goal-expanded hidden" role="region" aria-label="Swarm goal details"></div></div>
      </div>
      <div id="swarm-workspace" style="height:200px">
        <div id="subtab-overview" class="subtab-panel active">
          <dialog id="sw-outcome" class="plan-dialog" aria-label="Plan progress">
            <div class="plan-dialog-head"><button id="sw-outcome-team" type="button" class="btn-ghost" aria-expanded="false">Why?</button></div>
            <div id="sw-outcome-routing" class="hidden"></div>
            <div id="sw-outcome-body"></div>
          </dialog>
          <div id="sw-ov-right-pill" class="graph-glass-pill"><button id="btn-sw-contextual" type="button" class="hidden"></button></div>
        </div>
      </div>
      <div id="outside-target" style="height:40px" tabindex="0">outside</div>
      <div id="toast-region" class="toast-region"></div>
      <div id="graph-live-region" class="sr-only"></div>
    </section>
  </main>
</div>
<script src="01_format.js"></script>
<script src="02_api.js"></script>
<script src="03_ui.js"></script>
<script src="03_ui_prefs.js"></script>
<script src="05_swarm.js"></script>
<script src="05_swarm_chrome.js"></script>
<script src="05_swarm_outcome.js"></script>
<script src="05_swarm_overview.js"></script>
<script>
try {
  const N = window.__nectere;
  const C = N._swarmInternals;
  const selected = [];
  N.graph = {
    createGraphController: () => ({
      setModel() {}, setSelectedKey() {}, focusNode() {}, setOrientation() {}, setPointedKey() {}, clearManualOrientation() {}, resize() {}, update() {},
    }),
    computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
    extractTaskDeps: () => [],
  };
  C.renderSwarmDetailInspector = () => {};
  C.renderSwarmList = () => {};
  C.renderWorkspacePeersChip = () => {};
  C.hideWorkspacePeersUI = () => {};
  C.renderSwarmMembers = () => {};
  C.syncDecisionCardsPanel = () => {};
  C.selectAndFocusSwarmTask = (_sw, id) => { selected.push(id); };

  N.ui.bindPopovers();
  N.ui.bindEscapeHandler();

  const sw = {
    swarm_id: 'swm-trig', title: 'Triggers', status: 'active', board_seq: 1,
    task_order: ['t_a'],
    tasks: { t_a: { name: 't_a', status: 'active', assignee: 'w1' } },
    members: { w1: { name: 'w1', role: 'worker', state: 'working' } },
    accords: {},
    attention: [{ id: 'att-u1', kind: 'pending_permission', pending: true, revision: 'r1', member_name: 'w_unscoped', summary: 'Approve command' }],
    outcome: {
      version: 1, work: 'running', acceptance: 'pending', verification: 'pending',
      summary: 'Waiting on approval', view_token: 'v1',
      attention: [{ id: 'att-u1', kind: 'pending_permission', pending: true }],
    },
  };
  C.S.activeSwarm = sw;
  C.S.selectedSwarmId = sw.swarm_id;
  C.renderSwarmBlockers(sw);
  C.renderSwarmOverview(true);

  const panel = document.getElementById('swarm-blockers-panel');
  const revBtn = document.getElementById('btn-review-input');
  const outside = document.getElementById('outside-target');
  const switcher = document.getElementById('swarm-switcher-popover');
  const outcomeDlg = document.getElementById('sw-outcome');
  const outcomeToggle = document.getElementById('sw-outcome-toggle');
  const clickBubble = (el) => el.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
  const snap = () => ({
    visible: getComputedStyle(panel).display !== 'none' && !panel.classList.contains('hidden'),
    expanded: revBtn.getAttribute('aria-expanded'),
    focusInPanel: panel.contains(document.activeElement),
    focusOnRev: document.activeElement === revBtn,
    switcherHidden: switcher.classList.contains('hidden'),
    dlgOpen: Boolean(outcomeDlg.open),
    selected: selected.slice(),
  });

  // 1. #btn-sw-contextual ("Jump to blocker")
  switcher.classList.remove('hidden');
  const cta = document.getElementById('btn-sw-contextual');
  clickBubble(cta);
  const ctaOpen = snap();
  clickBubble(outside);
  const ctaAfterOutside = snap();

  // 2. Unscoped header [data-header-attn="input"] + Escape dismissal
  const hdrBtn = document.querySelector('#sw-summary-text [data-header-attn="input"]');
  if (!hdrBtn || hdrBtn.getAttribute('data-attn-target')) throw new Error('expected unscoped header attn button');
  clickBubble(hdrBtn);
  const hdrOpen = snap();
  (document.activeElement || document.body).dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true, cancelable: true }));
  const hdrAfterEsc = snap();

  // 3. #sw-outcome [data-work="attention"] (real showModal -> close -> open panel)
  clickBubble(outcomeToggle);
  if (!outcomeDlg.open) throw new Error('expected sw-outcome dialog open');
  const outBtn = document.querySelector('#sw-outcome-body [data-work="attention"]');
  if (!outBtn) throw new Error('expected sw-outcome [data-work="attention"] button');
  clickBubble(outBtn);
  const outOpen = snap();
  clickBubble(outside);
  const outAfterOutside = snap();

  // 4. Scoped header [data-header-attn="input"][data-attn-target="t_a"]
  sw.board_seq = 2;
  sw.attention = [{ id: 'att-s1', kind: 'pending_permission', pending: true, revision: 'r2', member_name: 'w1', task_name: 't_a', summary: 'Approve scoped' }];
  C.renderSwarmBlockers(sw);
  C.renderBoardHeaderBar(sw);
  switcher.classList.remove('hidden');
  const scopedBtn = document.querySelector('#sw-summary-text [data-header-attn="input"]');
  if (!scopedBtn || scopedBtn.getAttribute('data-attn-target') !== 't_a') throw new Error('expected scoped header attn button');
  clickBubble(scopedBtn);
  const scopedAfter = snap();

  document.title = 'S7_TRIG:' + JSON.stringify({ ctaLabel: cta.textContent, ctaOpen, ctaAfterOutside, hdrOpen, hdrAfterEsc, outOpen, outAfterOutside, scopedAfter });
} catch (err) {
  document.title = 'S7_TRIG_ERR:' + String(err && err.stack || err);
}
</script></body></html>`
	tp := filepath.Join(dir, "s7_triggers.html")
	if err := os.WriteFile(tp, []byte(trigPage), 0600); err != nil {
		t.Fatal(err)
	}
	tOut, err := exec.Command(browser, "--headless", "--disable-gpu", "--no-first-run", "--no-default-browser-check",
		"--window-size=800,800", "--user-data-dir="+filepath.Join(dir, "prof-trig"), "--dump-dom", "file://"+tp).CombinedOutput()
	if err != nil {
		t.Fatalf("Chrome S7 triggers run: %v\n%s", err, tOut)
	}
	tRaw := string(tOut)
	if es := strings.Index(tRaw, "<title>S7_TRIG_ERR:"); es >= 0 {
		ee := strings.Index(tRaw[es:], "</title>")
		t.Fatalf("S7 triggers JS error: %s", html.UnescapeString(tRaw[es:es+ee]))
	}
	const tMarker = "<title>S7_TRIG:"
	tsIdx := strings.Index(tRaw, tMarker)
	if tsIdx < 0 {
		t.Fatalf("missing S7_TRIG marker:\n%s", tRaw)
	}
	tRest := tRaw[tsIdx+len(tMarker):]
	teIdx := strings.Index(tRest, "</title>")
	type trigSnap struct {
		Visible        bool     `json:"visible"`
		Expanded       string   `json:"expanded"`
		FocusInPanel   bool     `json:"focusInPanel"`
		FocusOnRev     bool     `json:"focusOnRev"`
		SwitcherHidden bool     `json:"switcherHidden"`
		DlgOpen        bool     `json:"dlgOpen"`
		Selected       []string `json:"selected"`
	}
	var tRes struct {
		CTALabel        string   `json:"ctaLabel"`
		CTAOpen         trigSnap `json:"ctaOpen"`
		CTAAfterOutside trigSnap `json:"ctaAfterOutside"`
		HDROpen         trigSnap `json:"hdrOpen"`
		HDRAfterEsc     trigSnap `json:"hdrAfterEsc"`
		OutOpen         trigSnap `json:"outOpen"`
		OutAfterOutside trigSnap `json:"outAfterOutside"`
		ScopedAfter     trigSnap `json:"scopedAfter"`
	}
	if err := json.Unmarshal([]byte(html.UnescapeString(tRest[:teIdx])), &tRes); err != nil {
		t.Fatalf("decode S7_TRIG: %v", err)
	}
	checkOpen := func(name string, s trigSnap) {
		if !s.Visible || s.Expanded != "true" || !s.FocusInPanel || !s.SwitcherHidden || s.DlgOpen {
			t.Fatalf("%s did not stay open with focus after bubbling click: %+v", name, s)
		}
	}
	checkClosed := func(name string, s trigSnap) {
		if s.Visible || s.Expanded != "false" {
			t.Fatalf("%s did not close cleanly: %+v", name, s)
		}
	}
	if tRes.CTALabel != "Jump to blocker" {
		t.Fatalf("expected Jump to blocker CTA, got %q", tRes.CTALabel)
	}
	checkOpen("btn-sw-contextual", tRes.CTAOpen)
	checkClosed("btn-sw-contextual outside", tRes.CTAAfterOutside)
	if !tRes.CTAAfterOutside.FocusOnRev {
		t.Fatalf("expected focus restored to btn-review-input on outside close: %+v", tRes.CTAAfterOutside)
	}
	checkOpen("header-attn-unscoped", tRes.HDROpen)
	checkClosed("header-attn-unscoped escape", tRes.HDRAfterEsc)
	if !tRes.HDRAfterEsc.FocusOnRev {
		t.Fatalf("expected focus restored to btn-review-input on Escape: %+v", tRes.HDRAfterEsc)
	}
	checkOpen("outcome-attention", tRes.OutOpen)
	checkClosed("outcome-attention outside", tRes.OutAfterOutside)
	if tRes.ScopedAfter.Visible || tRes.ScopedAfter.Expanded != "false" || !tRes.ScopedAfter.SwitcherHidden || len(tRes.ScopedAfter.Selected) != 1 || tRes.ScopedAfter.Selected[0] != "t_a" {
		t.Fatalf("scoped header click broken: %+v", tRes.ScopedAfter)
	}
	t.Logf("Stage 7 external triggers OK: %+v", tRes)
}

func TestStage7CalloutGlyphsChrome(t *testing.T) {
	browser := os.Getenv("NECTERE_TEST_CHROME")
	if browser == "" {
		t.Skip("set NECTERE_TEST_CHROME to run Stage 7 rendered callout glyph checks")
	}
	idxRaw, err := os.ReadFile(filepath.Join("assets", "index.html"))
	if err != nil {
		t.Fatalf("read assets/index.html: %v", err)
	}
	validSymbols := map[string]bool{}
	for _, m := range regexp.MustCompile(`<symbol\s+id="([^"]+)"`).FindAllSubmatch(idxRaw, -1) {
		validSymbols["#"+string(m[1])] = true
	}
	dir := t.TempDir()
	for _, f := range []string{"styles.css", "plan.css", "aurora.css", "question_inbox.css", "posta_invitations.css"} {
		data, err := os.ReadFile(filepath.Join("assets", f))
		if err != nil {
			t.Fatalf("read assets/%s: %v", f, err)
		}
		if err := os.WriteFile(filepath.Join(dir, f), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{
		"01_format.js", "02_api.js", "03_ui.js", "03_ui_prefs.js",
		"05_swarm.js", "05_swarm_chrome.js", "05_question_inbox.js", "06_posta_invitations.js",
	} {
		data, err := os.ReadFile(filepath.Join("assets", "js", f))
		if err != nil {
			t.Fatalf("read assets/js/%s: %v", f, err)
		}
		if err := os.WriteFile(filepath.Join(dir, f), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	page := `<!doctype html><html lang="en" data-theme="aurora"><head><meta charset="utf-8">
<link rel="stylesheet" href="styles.css">
<link rel="stylesheet" href="plan.css">
<link rel="stylesheet" href="aurora.css">
<link rel="stylesheet" href="question_inbox.css">
<link rel="stylesheet" href="posta_invitations.css">
</head><body>
<div class="app">
  <button id="btn-inbox-toggle" type="button" aria-expanded="false">Inbox <span id="inbox-open-badge" class="hidden">0</span></button>
  <section id="all-swarms-inbox" class="qi-panel hidden"></section>
  <div id="swarm-notice-slot" class="notice-slot hidden" data-notice-empty="1">
    <div id="swarm-input-bar" class="inline-banner input callout callout-input hidden"><span id="swarm-input-text"></span><button id="btn-review-input" type="button">Review</button></div>
    <div id="swarm-blockers-panel" class="notice-overlay hidden"><button id="btn-close-blockers-panel" type="button">✕</button><section id="swarm-blockers" class="blocker-region hidden"></section></div>
  </div>
  <dialog id="confirm-dialog">
    <h3 id="confirm-title"></h3>
    <p id="confirm-body"></p>
    <div id="confirm-error" class="inline-banner err callout callout-err hidden" role="alert"><span class="callout-glyph" aria-hidden="true"><svg class="glyph tone-err" width="14" height="14" viewBox="0 0 12 12"><use href="#g-err"/></svg></span><span id="confirm-error-text" class="callout-body"></span></div>
    <button id="btn-confirm-cancel" type="button">Cancel</button>
    <button id="btn-confirm-ok" type="button">OK</button>
  </dialog>
  <div id="toast-region" class="toast-region"></div>
  <div id="graph-live-region" class="sr-only"></div>
</div>
<script src="01_format.js"></script>
<script src="02_api.js"></script>
<script src="03_ui.js"></script>
<script src="03_ui_prefs.js"></script>
<script src="05_swarm.js"></script>
<script src="05_swarm_chrome.js"></script>
<script>
const N = window.__nectere;
let failInbox = false;
let failPostaSync = false;
const fixtures = {
  questions: [
    { swarm_id: 's1', swarm_title: 'Alpha', question_id: 'q1', status: 'unresolved', revision: 'rev1', summary: 'Need choice', prompt: 'Pick one' },
    { swarm_id: 's1', swarm_title: 'Alpha', question_id: 'q2', status: 'answered', revision: 'rev2', summary: 'Done choice', answer: 'Yes' },
    { swarm_id: 's1', swarm_title: 'Alpha', question_id: 'q3', status: 'dismissed', revision: 'rev3', summary: 'Skipped choice' },
  ],
  continuity: {
    waiting_swarms: [
      { swarm_id: 'sw-wait-default', wait_for_swarm_ids: ['s1'] },
      { swarm_id: 'sw-wait-blocked', status: 'blocked_upstream_failed', wait_for_swarm_ids: ['s1'], block_reason: 'upstream failed' },
    ],
    immediate_follow_ups: [
      { swarm_id: 's1', follow_up: { follow_up_id: 'fu1', title: 'Pending FU', status: 'pending' } },
    ],
    weaving_follow_ups: [
      { swarm_id: 's1', follow_up: { follow_up_id: 'fu2', title: 'Ready FU', status: 'ready_to_chain' } },
    ],
    handoffs: [
      { swarm_id: 'h-ok', title: 'Completed HO', final_status: 'completed', revision: 1 },
      { swarm_id: 'h-fail', title: 'Failed HO', final_status: 'failed', revision: 2 },
      { swarm_id: 'h-rec', title: 'Recorded HO', revision: 3 },
    ],
  },
  invitations: {
    enabled: true, pending: 2,
    invitations: [
      { envelope_id: 'e1', sender_id: 'alice', contact_name: 'Alice', contact_verified: true, state: 'received', sender_fingerprint: 'aa:bb', effective_expires_at: '2027-01-01T00:00:00Z', actions: [] },
      { envelope_id: 'e2', sender_id: 'bob', contact_name: 'Bob', contact_verified: false, state: 'received', blocked: 'contact_not_approved', sender_fingerprint: 'cc:dd', effective_expires_at: '2027-01-01T00:00:00Z', actions: [] },
    ],
  },
};
const routeData = (url) => {
  if (url.includes('/api/inbox/questions')) {
    if (failInbox) return Promise.reject(new Error('inbox fetch boom'));
    return Promise.resolve({ questions: fixtures.questions });
  }
  if (url.includes('/api/continuity/handoffs')) return Promise.resolve(fixtures.continuity);
  if (url.includes('/api/mesh/saturation')) return Promise.resolve({ total_nodes: 1, healthy_nodes: 1, total_active_workers: 0, total_max_workers: 4, total_free_slots: 4, waiting_swarms: [] });
  if (url.includes('/api/inbox/invitations/sync')) {
    if (failPostaSync) return Promise.reject(new Error('sync boom'));
    return Promise.resolve(fixtures.invitations);
  }
  if (url.includes('/api/inbox/invitations')) return Promise.resolve(fixtures.invitations);
  if (url.includes('/api/posta/outbox')) return Promise.resolve({ outbox: [] });
  return Promise.resolve({});
};
N.api.fetch = (url) => routeData(String(url));
N.api.getJson = (url) => routeData(String(url));
N.api.postJson = (url) => routeData(String(url));
N.api.isHostOccluded = () => false;
window.fetch = (url) => routeData(String(url)).then((d) => ({ ok: true, status: 200, text: () => Promise.resolve(JSON.stringify(d)) }));
</script>
<script src="05_question_inbox.js"></script>
<script src="06_posta_invitations.js"></script>
<script>
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const inspectGlyphs = (el) => {
  const wraps = el.querySelectorAll('.callout-glyph');
  const uses = el.querySelectorAll('.callout-glyph svg use');
  const hrefs = Array.from(uses, (u) => u.getAttribute('href') || '');
  return { wraps: wraps.length, hrefs, cls: el.className, text: (el.textContent || '').trim().slice(0, 120) };
};
const assertOne = (el, wantHref, label) => {
  if (!el) throw new Error(label + ': missing element');
  const info = inspectGlyphs(el);
  if (info.wraps !== 1 || info.hrefs.length !== 1 || info.hrefs[0] !== wantHref) {
    throw new Error(label + ': want 1 glyph ' + wantHref + ', got ' + JSON.stringify(info));
  }
  return info;
};
(async () => {
  try {
    if (document.readyState === 'loading') {
      await new Promise((r) => document.addEventListener('DOMContentLoaded', r, { once: true }));
    }
    await sleep(20);
    const seen = [];
    const check = (el, href, label) => { const i = assertOne(el, href, label); seen.push({ label, href: i.hrefs[0], wraps: i.wraps }); return i; };

    // 1. Question inbox: questions tab (unresolved, answered, dismissed) + rerender.
    N.questionInbox.open();
    const sel = document.querySelector('#all-swarms-inbox select');
    if (sel) { sel.value = ''; sel.dispatchEvent(new Event('change', { bubbles: true })); }
    await N.questionInbox.refresh();
    await sleep(20);
    const checkQuestions = (phase) => {
      const cards = document.querySelectorAll('#all-swarms-inbox .qi-card');
      if (cards.length !== 3) throw new Error(phase + ': expected 3 question cards, got ' + cards.length);
      check(cards[0], '#g-input', phase + '.q.unresolved');
      check(cards[1], '#g-ok', phase + '.q.answered');
      check(cards[2], '#g-info', phase + '.q.dismissed');
    };
    checkQuestions('init');
    await N.questionInbox.refresh();
    await sleep(20);
    checkQuestions('rerender');

    // 2. Question inbox: continuity tab (waiting swarms, immediate/weaving follow-ups, handoffs) + rerender.
    N.questionInbox.setTab('continuity');
    await sleep(20);
    const checkContinuity = (phase) => {
      const cards = document.querySelectorAll('#all-swarms-inbox .qi-card');
      if (cards.length !== 7) throw new Error(phase + ': expected 7 continuity cards, got ' + cards.length);
      check(cards[0], '#g-waiting', phase + '.wait.default');
      check(cards[1], '#g-err', phase + '.wait.blocked');
      check(cards[2], '#g-warn', phase + '.fu.pending');
      check(cards[3], '#g-ok', phase + '.fu.ready');
      check(cards[4], '#g-ok', phase + '.ho.completed');
      check(cards[5], '#g-err', phase + '.ho.failed');
      check(cards[6], '#g-info', phase + '.ho.recorded');
    };
    checkContinuity('init');
    await N.questionInbox.refresh();
    await sleep(20);
    checkContinuity('rerender');

    // 3. Question inbox error banner + rerender.
    failInbox = true;
    await N.questionInbox.refresh();
    await sleep(20);
    check(document.querySelector('#all-swarms-inbox .qi-banner'), '#g-err', 'qi.banner.err');
    await N.questionInbox.refresh();
    await sleep(20);
    check(document.querySelector('#all-swarms-inbox .qi-banner'), '#g-err', 'qi.banner.err.rerender');
    failInbox = false;

    // 4. Posta invitations tab cards + notice banner + rerender.
    const invTab = Array.from(document.querySelectorAll('#all-swarms-inbox button')).find((b) => (b.textContent || '').includes('Invitations'));
    if (!invTab) throw new Error('missing Posta Invitations tab button');
    invTab.click();
    await N.postaInvitations.refresh();
    await sleep(20);
    const piCards = document.querySelectorAll('#all-swarms-inbox .pi-list .qi-card');
    if (piCards.length !== 2) throw new Error('expected 2 posta cards, got ' + piCards.length + ' html=' + (document.querySelector('.pi-view')?.innerHTML || '').slice(0, 200));
    check(piCards[0], '#g-input', 'pi.card.unblocked');
    check(piCards[1], '#g-err', 'pi.card.blocked');
    failPostaSync = true;
    const syncBtn = Array.from(document.querySelectorAll('#all-swarms-inbox .pi-toolbar button')).find((b) => (b.textContent || '').includes('Check for mail'));
    if (!syncBtn) throw new Error('missing Posta Check for mail button');
    syncBtn.click();
    await sleep(40);
    const piBanner = document.querySelector('#all-swarms-inbox .pi-view .qi-banner');
    if (!piBanner) throw new Error('expected posta error banner after sync failure');
    check(piBanner, '#g-err', 'pi.banner.err');
    const piCards2 = document.querySelectorAll('#all-swarms-inbox .pi-list .qi-card');
    check(piCards2[0], '#g-input', 'pi.card.unblocked.rerender');
    check(piCards2[1], '#g-err', 'pi.card.blocked.rerender');

    // 5. Blocker cards: perm, multi-step question (incl. redraw rerenders), no-rev, submitting, unknown actionable, remote.
    const C = N._swarmInternals;
    const region = document.getElementById('swarm-blockers');
    const origAct = N.fmt.isActionableAttention;
    N.fmt.isActionableAttention = (ev) => Boolean(ev && ev.pending && (origAct(ev) || ev.kind === 'pending_custom'));
    const sw = {
      swarm_id: 'sw-blk', status: 'active', board_seq: 1, tasks: {}, members: {}, accords: {},
      attention: [
        { id: 'b-perm', kind: 'pending_permission', pending: true, revision: 'r1', member_name: 'w1', summary: 'Run cmd' },
        { id: 'b-q', kind: 'pending_question', pending: true, revision: 'r2', member_name: 'w2', summary: 'Two questions', questions: [
          { question: 'Step 1?', options: [{ id: 'a', text: 'Opt A' }] },
          { question: 'Step 2?', options: [{ id: 'b', text: 'Opt B' }] },
        ] },
        { id: 'b-norev', kind: 'pending_permission', pending: true, revision: '', member_name: 'w3', summary: 'No rev' },
        { id: 'b-sub', kind: 'pending_permission', pending: true, revision: 'r4', decision_state: 'submitting', member_name: 'w4', summary: 'Sending' },
        { id: 'b-unk', kind: 'pending_custom', pending: true, revision: 'r5', member_name: 'w5', summary: 'Custom prompt' },
      ],
    };
    C.S.activeSwarm = sw;
    const checkLocalBlockers = (phase) => {
      const cards = region.querySelectorAll('.blocker-card');
      if (cards.length !== 5) throw new Error(phase + ': expected 5 blocker cards, got ' + cards.length);
      check(cards[0], '#g-input', phase + '.blk.perm');
      check(cards[1], '#g-input', phase + '.blk.question');
      const nr = check(cards[2], '#g-warn', phase + '.blk.norev');
      if (!nr.text.includes('Refresh this request or answer in the originating chat.') || !cards[2].classList.contains('callout-warn')) {
        throw new Error(phase + '.blk.norev mismatch: ' + JSON.stringify(nr));
      }
      const sub = check(cards[3], '#g-waiting', phase + '.blk.submitting');
      if (!sub.text.includes('Waiting for confirmation. This action will not be sent twice.') || !cards[3].classList.contains('callout-waiting')) {
        throw new Error(phase + '.blk.submitting mismatch: ' + JSON.stringify(sub));
      }
      check(cards[4], '#g-input', phase + '.blk.custom');
    };
    C.renderSwarmBlockers(sw);
    checkLocalBlockers('init');
    // Interact with mountQuestionCard to trigger internal redraw rerenders.
    const qCard = region.querySelectorAll('.blocker-card')[1];
    qCard.querySelector('[data-q-opt="a"]').click();
    check(qCard, '#g-input', 'blk.question.after_opt');
    qCard.querySelector('[data-q-next]').click();
    check(qCard, '#g-input', 'blk.question.after_next');
    qCard.querySelector('[data-q-submit]').click();
    check(qCard, '#g-input', 'blk.question.after_validation');
    // Full blocker rerender on summary update.
    sw.board_seq = 2;
    sw.attention[0].summary = 'Run cmd 2';
    C.renderSwarmBlockers(sw);
    checkLocalBlockers('rerender');
    // Remote read-only blocker card.
    const remSw = {
      swarm_id: 'sw-rem', status: 'active', is_remote: true, origin_host: 'remote-box', board_seq: 1, tasks: {}, members: {}, accords: {},
      attention: [{ id: 'b-r1', kind: 'pending_permission', pending: true, revision: 'rr1', member_name: 'wr', summary: 'Remote ask' }],
    };
    C.S.activeSwarm = remSw;
    C.renderSwarmBlockers(remSw);
    const remCards = region.querySelectorAll('.blocker-card');
    if (remCards.length !== 1) throw new Error('expected 1 remote blocker card, got ' + remCards.length);
    check(remCards[0], '#g-input', 'blk.remote');
    N.fmt.isActionableAttention = origAct;

    // 6. Confirm dialog error callout + toasts (incl. rerender).
    N.ui.openConfirmDialog({ title: 'Delete', body: 'Sure?', error: 'First failure' });
    const ce1 = check(document.getElementById('confirm-error'), '#g-err', 'confirm.err.1');
    if (!ce1.text.includes('First failure')) throw new Error('confirm error text missing: ' + ce1.text);
    N.ui.openConfirmDialog({ title: 'Delete', body: 'Sure?', error: 'Second failure' });
    const ce2 = check(document.getElementById('confirm-error'), '#g-err', 'confirm.err.2');
    if (!ce2.text.includes('Second failure')) throw new Error('confirm error rerender text missing: ' + ce2.text);
    N.ui.showToast('Saved', { variant: 'ok' });
    N.ui.showToast('Broken', { variant: 'err' });
    const toasts = document.querySelectorAll('#toast-region .toast');
    if (toasts.length !== 2) throw new Error('expected 2 toasts, got ' + toasts.length);
    check(toasts[0], '#g-ok', 'toast.ok');
    check(toasts[1], '#g-err', 'toast.err');

    document.title = 'S7_GLYPHS:' + JSON.stringify({ count: seen.length, seen });
  } catch (err) {
    document.title = 'S7_GLYPHS_ERR:' + String(err && err.stack || err);
  }
})();
</script></body></html>`
	cp := filepath.Join(dir, "s7_callouts.html")
	if err := os.WriteFile(cp, []byte(page), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(browser, "--headless", "--disable-gpu", "--no-first-run", "--no-default-browser-check",
		"--window-size=900,800", "--virtual-time-budget=3000", "--user-data-dir="+filepath.Join(dir, "prof"), "--dump-dom", "file://"+cp).CombinedOutput()
	if err != nil {
		t.Fatalf("Chrome S7 glyphs run: %v\n%s", err, out)
	}
	raw := string(out)
	if es := strings.Index(raw, "<title>S7_GLYPHS_ERR:"); es >= 0 {
		ee := strings.Index(raw[es:], "</title>")
		t.Fatalf("S7 glyphs JS error: %s", html.UnescapeString(raw[es:es+ee]))
	}
	const marker = "<title>S7_GLYPHS:"
	si := strings.Index(raw, marker)
	if si < 0 {
		t.Fatalf("missing S7_GLYPHS marker:\n%s", raw)
	}
	rest := raw[si+len(marker):]
	ei := strings.Index(rest, "</title>")
	var res struct {
		Count int `json:"count"`
		Seen  []struct {
			Label string `json:"label"`
			Href  string `json:"href"`
			Wraps int    `json:"wraps"`
		} `json:"seen"`
	}
	if err := json.Unmarshal([]byte(html.UnescapeString(rest[:ei])), &res); err != nil {
		t.Fatalf("decode S7_GLYPHS: %v", err)
	}
	if res.Count < 35 {
		t.Fatalf("expected >=35 glyph assertions, got %d", res.Count)
	}
	for _, s := range res.Seen {
		if s.Wraps != 1 {
			t.Fatalf("%s wraps=%d, want 1", s.Label, s.Wraps)
		}
		if !validSymbols[s.Href] {
			t.Fatalf("%s references missing SVG symbol %q (not in index.html)", s.Label, s.Href)
		}
	}
	t.Logf("Stage 7 rendered callout glyphs OK: count=%d", res.Count)
}
