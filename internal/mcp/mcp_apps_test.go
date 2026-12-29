package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func TestToolDefinitions_EagerAlwaysLoadAndMCPApps(t *testing.T) {
	defs := ToolDefinitions()
	if len(defs) != 38 {
		t.Fatalf("expected 38 tools, got %d", len(defs))
	}

	wantEager := map[string]bool{
		"nex_swarm_init":   true,
		"nex_swarm_status": true,
		"nex_wait":         true,
		"nex_work_report":  true,
		"nex_board_read":   true,
		"nex_codex":        true,
		"nex_fari":         true,
	}
	wantUI := map[string]string{
		"nex_swarm_init":       MCPAppSwarmCardURI,
		"nex_federation_peers": MCPAppMeshCardURI,
		"nex_proof_export":     MCPAppProofCardURI,
	}

	gotEager := make(map[string]bool)
	gotUI := make(map[string]string)

	for _, d := range defs {
		raw, err := json.Marshal(d)
		if err != nil {
			t.Fatalf("marshal %s: %v", d.Name, err)
		}
		var wire map[string]any
		if err := json.Unmarshal(raw, &wire); err != nil {
			t.Fatalf("unmarshal %s: %v", d.Name, err)
		}

		meta, hasMeta := wire["_meta"].(map[string]any)
		if !hasMeta {
			if wantEager[d.Name] {
				t.Fatalf("eager tool %s missing _meta", d.Name)
			}
			if wantURI, ok := wantUI[d.Name]; ok {
				t.Fatalf("UI tool %s missing _meta for %s", d.Name, wantURI)
			}
			continue
		}

		if always, ok := meta["antigravity/alwaysLoad"]; ok {
			b, isBool := always.(bool)
			if !isBool || !b {
				t.Fatalf("tool %s has unexpected antigravity/alwaysLoad=%v", d.Name, always)
			}
			gotEager[d.Name] = true
		}

		if _, hasAntigravityUI := meta["com.google.antigravity/ui"]; hasAntigravityUI {
			t.Fatalf("tool %s must remain inline-only without com.google.antigravity/ui entrypoints", d.Name)
		}

		if uiMap, ok := meta["ui"].(map[string]any); ok {
			uri, _ := uiMap["resourceUri"].(string)
			if uri == "" {
				t.Fatalf("tool %s has _meta.ui without resourceUri: %+v", d.Name, uiMap)
			}
			gotUI[d.Name] = uri
			if flatURI, _ := meta["ui/resourceUri"].(string); flatURI != uri {
				t.Fatalf("tool %s _meta[\"ui/resourceUri\"] = %q, want %q", d.Name, flatURI, uri)
			}
			if tpl, _ := meta["openai/outputTemplate"].(string); tpl != uri {
				t.Fatalf("tool %s _meta[\"openai/outputTemplate\"] = %q, want %q", d.Name, tpl, uri)
			}
			if acc, _ := meta["openai/widgetAccessible"].(bool); !acc {
				t.Fatalf("tool %s _meta[\"openai/widgetAccessible\"] = %v, want true", d.Name, meta["openai/widgetAccessible"])
			}
			if pb, _ := meta["openai/widgetPrefersBorder"].(bool); !pb {
				t.Fatalf("tool %s _meta[\"openai/widgetPrefersBorder\"] = %v, want true", d.Name, meta["openai/widgetPrefersBorder"])
			}
		} else {
			if _, hasFlat := meta["ui/resourceUri"]; hasFlat {
				t.Fatalf("tool %s must not declare flat _meta[\"ui/resourceUri\"] without _meta.ui", d.Name)
			}
			if _, hasTpl := meta["openai/outputTemplate"]; hasTpl {
				t.Fatalf("tool %s must not declare _meta[\"openai/outputTemplate\"] without _meta.ui", d.Name)
			}
		}
		if d.Name == "nex_swarm_status" {
			if acc, _ := meta["openai/widgetAccessible"].(bool); !acc {
				t.Fatalf("nex_swarm_status _meta[\"openai/widgetAccessible\"] = %v, want true", meta["openai/widgetAccessible"])
			}
			for _, forbidden := range []string{"ui", "ui/resourceUri", "openai/outputTemplate", "openai/widgetPrefersBorder"} {
				if _, exists := meta[forbidden]; exists {
					t.Fatalf("nex_swarm_status must not declare _meta[%q]", forbidden)
				}
			}
		}
	}

	if len(gotEager) != len(wantEager) {
		t.Fatalf("expected exactly %d eager tools, got %d (%v)", len(wantEager), len(gotEager), gotEager)
	}
	for name := range wantEager {
		if !gotEager[name] {
			t.Fatalf("expected %s to declare _meta[\"antigravity/alwaysLoad\"]=true", name)
		}
	}
	for _, d := range defs {
		if d.Name == "nex_swarm_init" {
			raw, err := json.Marshal(d)
			if err != nil {
				t.Fatalf("marshal nex_swarm_init: %v", err)
			}
			if len(raw) > 8500 {
				t.Fatalf("nex_swarm_init marshaled size = %d bytes, want <= 8500", len(raw))
			}
			t.Logf("nex_swarm_init marshaled size = %d bytes", len(raw))
		}
	}

	if len(gotUI) != len(wantUI) {
		t.Fatalf("expected %d UI-attached tools, got %d (%v)", len(wantUI), len(gotUI), gotUI)
	}
	for name, wantURI := range wantUI {
		if gotUI[name] != wantURI {
			t.Fatalf("tool %s _meta.ui.resourceUri = %q, want %q", name, gotUI[name], wantURI)
		}
	}
	if _, hasStatusUI := gotUI["nex_swarm_status"]; hasStatusUI || !gotEager["nex_swarm_status"] {
		t.Fatalf("nex_swarm_status must remain eager without _meta.ui.resourceUri (gotEager=%v, gotUI=%v)", gotEager["nex_swarm_status"], gotUI["nex_swarm_status"])
	}
}

func TestMCPAppResources_ListReadAndContentContracts(t *testing.T) {
	t.Setenv(EnvSidecarHost, "")
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))

	defs := MCPAppResourceDefinitions()
	if len(defs) != 3 {
		t.Fatalf("expected 3 MCP App resources, got %d", len(defs))
	}

	expectedSpecs := map[string]struct {
		refreshTool string
		markers     []string
	}{
		MCPAppSwarmCardURI: {
			refreshTool: "nex_swarm_status",
			markers: []string{
				"comlink_peer",
				"progressbar",
				`viewMode = "TD"`,
				`segBtn("data-view", "TD", viewMode, "TD")`,
				`segBtn("data-view", "LR", viewMode, "LR")`,
				"applyGraphHighlights",
				"hexPoints",
				"wit-pip",
				"ui_prefs",
				"model_icon_pack",
				"node-model-pill",
				"node-model-bg",
				"node-model-text",
				"data-model-tone",
				"ELEMENT_MODEL_MAP",
				"resolveModelBadge",
				"persistUIPrefs",
				"set_ui_prefs",
				"Breakout",
				"effective_stats",
				"effective_total",
				"ghost_count",
				"issue_count",
				"is-ghost",
				"opacity:0.58",
				"text-decoration:line-through",
				"stroke-dasharray",
				"waiting_hold",
				"On hold",
				"node-pause",
			},
		},
		MCPAppMeshCardURI: {
			refreshTool: "nex_federation_peers",
			markers: []string{
				"free_slots",
				"max_local_workers",
				"rtt_ms",
				"git_ref",
				"dual_lane",
				"outcomes_v1",
				"stripe-card",
				"h-metrics",
				"renderSkinBarHTML",
				"ringSVGHTML",
				"persistUIPrefs",
				"mesh-live-refresh",
				"mesh-toggle-fold",
				"mesh-open-board",
			},
		},
		MCPAppProofCardURI: {
			refreshTool: "nex_proof_export",
			markers: []string{
				"TaskHandoffs",
				"AccordBundles",
				"GuardStatuses",
				"ChildSwarmProofRollups",
				"sha256:",
				"stripe-card",
				"h-metrics",
				"renderSkinBarHTML",
				"ringSVGHTML",
				"humanizeTaskTitle",
				"proof-live-refresh",
				"proof-toggle-fold",
				"proof-open-board",
			},
		},
	}

	fontSizeRe := regexp.MustCompile(`font-size\s*:\s*([0-9]+(?:\.[0-9]+)?)px`)
	attrFontRe := regexp.MustCompile(`font-size\s*=\s*["']?([0-9]+(?:\.[0-9]+)?)`)
	externalRefRe := regexp.MustCompile(`(?i)(?:src|href)\s*=\s*["']https?://|@import\s+url\(|fetch\(|XMLHttpRequest|new\s+WebSocket`)

	seen := make(map[string]bool, len(defs))
	for _, r := range defs {
		seen[r.URI] = true
		if r.MimeType != MCPAppMimeType {
			t.Fatalf("resource %s mimeType = %q, want %q", r.URI, r.MimeType, MCPAppMimeType)
		}
		assertPrefersBorderTrue(t, r.URI, r.Meta)

		content, err := ReadMCPAppResource(r.URI)
		if err != nil {
			t.Fatalf("ReadMCPAppResource(%s): %v", r.URI, err)
		}
		if content.URI != r.URI || content.MimeType != MCPAppMimeType {
			t.Fatalf("unexpected ResourceContent header for %s: %+v", r.URI, content)
		}
		assertPrefersBorderTrue(t, r.URI, content.Meta)

		if len(content.Text) == 0 || len(content.Text) >= MCPAppMaxHTMLBytes {
			t.Fatalf("resource %s HTML length %d out of bounds (0, %d)", r.URI, len(content.Text), MCPAppMaxHTMLBytes)
		}
		if externalRefRe.MatchString(content.Text) {
			t.Fatalf("resource %s contains external network/CDN reference violating default CSP", r.URI)
		}
		if strings.Contains(content.Text, "--vscode-") {
			t.Fatalf("resource %s contains forbidden --vscode-* CSS variable", r.URI)
		}

		for _, m := range fontSizeRe.FindAllStringSubmatch(content.Text, -1) {
			px, err := strconv.ParseFloat(m[1], 64)
			if err != nil {
				t.Fatalf("parse font-size %q in %s: %v", m[0], r.URI, err)
			}
			if px < 12.0 {
				t.Fatalf("resource %s uses unreadable font-size %.1fpx (<12px)", r.URI, px)
			}
		}
		for _, m := range attrFontRe.FindAllStringSubmatch(content.Text, -1) {
			px, err := strconv.ParseFloat(m[1], 64)
			if err != nil || px < 12.0 {
				t.Fatalf("resource %s SVG font-size %q below 12px", r.URI, m[0])
			}
		}
		if strings.Contains(content.Text, `<footer class="actions">`) {
			t.Fatalf("resource %s must not contain bottom footer.actions", r.URI)
		}

		commonMarkers := []string{
			"ui/initialize",
			MCPAppProtocolVersion,
			"ui/notifications/initialized",
			"ui/notifications/tool-input",
			"ui/notifications/tool-result",
			"ui/notifications/host-context-changed",
			"ui/notifications/size-changed",
			"ResizeObserver",
			"ui/resource-teardown",
			`"ping"`,
			"styles.variables",
			"setProperty",
			"structuredContent",
			"com.google.antigravity/toggle-aux-pane",
			"sidecarView",
			NectereAuxPaneURI,
			"tools/call",
			"ui/update-model-context",
			"updateModelContext",
			"com.google.antigravity/ui",
			"Open Nectere Board",
			"Refresh",
		}
		for _, tok := range commonMarkers {
			if !strings.Contains(content.Text, tok) {
				t.Errorf("resource %s missing SEP-1865/Antigravity token %q", r.URI, tok)
			}
		}

		spec, ok := expectedSpecs[r.URI]
		if !ok {
			t.Fatalf("unexpected resource URI %q", r.URI)
		}
		if !strings.Contains(content.Text, spec.refreshTool) {
			t.Errorf("resource %s missing refresh tool %q", r.URI, spec.refreshTool)
		}
		for _, marker := range spec.markers {
			if !strings.Contains(content.Text, marker) {
				t.Errorf("resource %s missing card-specific marker %q", r.URI, marker)
			}
		}
	}

	for uri := range expectedSpecs {
		if !seen[uri] {
			t.Fatalf("missing resource %s in MCPAppResourceDefinitions()", uri)
		}
	}

	if _, err := ReadMCPAppResource("ui://nectere/does-not-exist.html"); !errors.Is(err, ErrResourceNotFound) {
		t.Fatalf("expected ErrResourceNotFound for unknown URI, got %v", err)
	}
	if _, err := ReadMCPAppResource(""); !errors.Is(err, ErrResourceNotFound) {
		t.Fatalf("expected ErrResourceNotFound for empty URI, got %v", err)
	}
}

func assertPrefersBorderTrue(t *testing.T, uri string, meta map[string]any) {
	t.Helper()
	raw, err := json.Marshal(meta)
	if err != nil {
		t.Fatalf("marshal meta for %s: %v", uri, err)
	}
	var wire map[string]any
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatalf("unmarshal meta for %s: %v", uri, err)
	}
	uiMap, ok := wire["ui"].(map[string]any)
	if !ok {
		t.Fatalf("resource %s missing _meta.ui: %+v", uri, wire)
	}
	if pb, ok := uiMap["prefersBorder"].(bool); !ok || !pb {
		t.Fatalf("resource %s _meta.ui.prefersBorder = %v, want true", uri, uiMap["prefersBorder"])
	}
	csp, ok := uiMap["csp"].(map[string]any)
	if !ok {
		t.Fatalf("resource %s missing _meta.ui.csp: %+v", uri, uiMap)
	}
	for _, k := range []string{"connectDomains", "resourceDomains"} {
		arr, ok := csp[k].([]any)
		if !ok || len(arr) != 0 {
			t.Fatalf("resource %s _meta.ui.csp.%s = %#v, want empty JSON array []", uri, k, csp[k])
		}
	}
	if pb, ok := wire["openai/widgetPrefersBorder"].(bool); !ok || !pb {
		t.Fatalf("resource %s _meta[\"openai/widgetPrefersBorder\"] = %v, want true", uri, wire["openai/widgetPrefersBorder"])
	}
	oaiCSP, ok := wire["openai/widgetCSP"].(map[string]any)
	if !ok {
		t.Fatalf("resource %s missing _meta[\"openai/widgetCSP\"]: %+v", uri, wire)
	}
	for _, k := range []string{"connect_domains", "resource_domains"} {
		arr, ok := oaiCSP[k].([]any)
		if !ok || len(arr) != 0 {
			t.Fatalf("resource %s _meta[\"openai/widgetCSP\"].%s = %#v, want empty JSON array []", uri, k, oaiCSP[k])
		}
	}
}

func TestSwarmCard_UIPrefsAndElementIcons(t *testing.T) {
	res, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(%s): %v", MCPAppSwarmCardURI, err)
	}
	if len(res.Text) >= MCPAppMaxHTMLBytes {
		t.Fatalf("swarm-card.html size %d >= MCPAppMaxHTMLBytes %d", len(res.Text), MCPAppMaxHTMLBytes)
	}

	requiredTokens := []string{
		"sc.ui_prefs",
		"normalizeIconPack",
		"ELEMENT_MODEL_MAP",
		"resolveModelBadge",
		"renderModelBadgeSVG",
		"NUM_GLYPHS_3X5",
		"bitmapNumPath",
		"novaPath",
		"boltPath",
		"node-model-pill",
		"node-model-bg",
		"node-model-text",
		"node-model-sheen",
		"node-model-orbit",
		"node-model-num",
		`modelIconPack = "elements"`,
		"8.1,3.2 15.9,3.2 20.8,8.1",
		"5.8,1.1 27.9,1.1 23.2,20.9 1.1,20.9",
		"5.5,1.1 26.9,1.1 22.5,20.9 1.1,20.9",
		"17.1",
		"6.9",
		"EL_PLASMA",
		"drawGyroElement",
		"gyro-atom-canvas",
		"#f43f5e",
		"#ff5722",
		"#60a5fa",
		"#34d399",
		"#818cf8",
		"step-bar",
		"live-refresh",
		"toggle-fold",
		"humanizeTaskTitle",
		"formatTokens",
	}
	for _, tok := range requiredTokens {
		if !strings.Contains(res.Text, tok) {
			t.Errorf("swarm-card.html missing element/physics/prefs token %q", tok)
		}
	}
	if strings.Contains(res.Text, "data-zoom") || strings.Contains(res.Text, "toggle-icon-pack") || strings.Contains(res.Text, "cycle-progress-style") {
		t.Errorf("swarm-card.html should not contain zoom controls (data-zoom), inline icon toggle (toggle-icon-pack), or inline skin cycler (cycle-progress-style)")
	}
	if strings.Contains(res.Text, "data-scope") || strings.Contains(res.Text, "Graph TD") || strings.Contains(res.Text, "Graph LR") {
		t.Errorf("swarm-card.html should use TD/LR labels without data-scope filter")
	}

	// Ensure no SVG font-size attributes or CSS font-size rules drop below 12px.
	attrFontRe := regexp.MustCompile(`font-size\s*=\s*["']?([0-9]+(?:\.[0-9]+)?)`)
	for _, m := range attrFontRe.FindAllStringSubmatch(res.Text, -1) {
		px, err := strconv.ParseFloat(m[1], 64)
		if err != nil || px < 12.0 {
			t.Fatalf("swarm-card.html SVG font-size %q below 12px", m[0])
		}
	}

	// Verify nex_swarm_status exposes ui_prefs while nex_swarm_init keeps *swarm.SwarmSnapshot.
	t.Setenv(EnvModelIcons, ModelIconPackText)
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	tok := "app-prefs-tok"
	exec := &Executor{Swarms: mgr, DataDir: dir, Token: tok}
	sig := SignCaller(tok, "conv-app-coord", 1, "nex_swarm_init")
	initRes := exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"title":         "Card Prefs",
		"goal_purpose":  "Verify swarm-card ui_prefs",
		CallerConvField: "conv-app-coord",
		CallerStepField: 1,
		CallerSigField:  sig,
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init error: %+v", initRes)
	}
	snap, ok := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || snap == nil {
		t.Fatalf("nex_swarm_init StructuredContent = %T, want *swarm.SwarmSnapshot", initRes.StructuredContent)
	}

	stRes := exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": snap.SwarmID})
	if stRes.IsError {
		t.Fatalf("nex_swarm_status error: %+v", stRes)
	}
	scMap, ok := stRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("nex_swarm_status StructuredContent = %T, want map[string]any", stRes.StructuredContent)
	}
	gotPrefs, ok := scMap["ui_prefs"].(UIPrefs)
	if !ok || gotPrefs.ModelIconPack != ModelIconPackText {
		t.Fatalf("nex_swarm_status ui_prefs = %#v, want text", scMap["ui_prefs"])
	}

	if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackPhysics}); err != nil {
		t.Fatal(err)
	}
	stRes2 := exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": snap.SwarmID})
	if stRes2.IsError {
		t.Fatalf("nex_swarm_status after SaveUIPrefs error: %+v", stRes2)
	}
	scMap2, _ := stRes2.StructuredContent.(map[string]any)
	if got2, ok := scMap2["ui_prefs"].(UIPrefs); !ok || got2.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("nex_swarm_status ui_prefs after SaveUIPrefs = %#v, want physics", scMap2["ui_prefs"])
	}

	// Verify nex_swarm_status exposes total_tokens when tracked in UsageTracker.
	mgr.UsageTracker().ApplyMonotonicUsage("conv-app-coord", lsclient.TokenUsage{InputTokens: 120000, OutputTokens: 22000})
	stRes3 := exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": snap.SwarmID})
	if stRes3.IsError {
		t.Fatalf("nex_swarm_status with tokens error: %+v", stRes3)
	}
	scMap3, _ := stRes3.StructuredContent.(map[string]any)
	if gotTok, ok := scMap3["total_tokens"].(uint64); !ok || gotTok != 142000 {
		t.Fatalf("nex_swarm_status total_tokens = %#v, want 142000", scMap3["total_tokens"])
	}
}

func TestMCPAppResources_CompositionAndMarkers(t *testing.T) {
	baseCSS, err := mcpAppAssetsFS.ReadFile(mcpAppBaseCSSPath)
	if err != nil || len(baseCSS) == 0 {
		t.Fatalf("missing or empty %s: err=%v", mcpAppBaseCSSPath, err)
	}
	baseJS, err := mcpAppAssetsFS.ReadFile(mcpAppBaseJSPath)
	if err != nil || len(baseJS) == 0 {
		t.Fatalf("missing or empty %s: err=%v", mcpAppBaseJSPath, err)
	}

	// All 3 card resources (swarm-card, mesh-card, proof-card) must expand both
	// markers cleanly and never leak raw placeholders into served HTML.
	for _, uri := range []string{MCPAppSwarmCardURI, MCPAppMeshCardURI, MCPAppProofCardURI} {
		res, err := ReadMCPAppResource(uri)
		if err != nil {
			t.Fatalf("ReadMCPAppResource(%s): %v", uri, err)
		}
		if strings.Contains(res.Text, mcpAppBaseCSSMarker) || strings.Contains(res.Text, mcpAppBaseJSMarker) {
			t.Fatalf("resource %s contains unreplaced base marker", uri)
		}
		if !strings.Contains(res.Text, "--fb-bg-primary") || !strings.Contains(res.Text, "function mountMCPApp") || !strings.Contains(res.Text, "renderSkinBarHTML") || !strings.Contains(res.Text, "persistUIPrefs") {
			t.Fatalf("resource %s missing composed base.css or base.js content", uri)
		}
		if len(res.Text) >= MCPAppMaxHTMLBytes {
			t.Fatalf("composed resource %s length %d >= %d", uri, len(res.Text), MCPAppMaxHTMLBytes)
		}
	}

	// Size cap must be enforced on the COMPOSED output, even when raw template < MCPAppMaxHTMLBytes.
	padLen := MCPAppMaxHTMLBytes - len(baseCSS) + 64
	oversizedTemplate := []byte("<html><style>" + mcpAppBaseCSSMarker + "</style>" + strings.Repeat("a", padLen) + "</html>")
	if len(oversizedTemplate) > MCPAppMaxHTMLBytes {
		t.Fatalf("test setup error: raw template %d > %d", len(oversizedTemplate), MCPAppMaxHTMLBytes)
	}
	if _, err := composeMCPAppHTML("ui://nectere/test-oversized.html", oversizedTemplate); err == nil {
		t.Fatalf("expected composeMCPAppHTML to reject composed output exceeding %d bytes", MCPAppMaxHTMLBytes)
	}

	plainVerbatim := []byte("<html><body>plain</body></html>")
	if got, err := composeMCPAppHTML("ui://nectere/plain.html", plainVerbatim); err != nil || string(got) != string(plainVerbatim) {
		t.Fatalf("marker-less composeMCPAppHTML = (%q, %v), want (%q, nil)", string(got), err, string(plainVerbatim))
	}
}

type stubMeshPrefsDispatcher struct{}

func (stubMeshPrefsDispatcher) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "", nil
}
func (stubMeshPrefsDispatcher) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}
func (stubMeshPrefsDispatcher) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}
func (stubMeshPrefsDispatcher) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}
func (stubMeshPrefsDispatcher) FederationStatus() swarm.FederationStatusSnapshot {
	return swarm.FederationStatusSnapshot{Configured: true, HostLabel: "test-host", SelfNumber: "mother00self111122223333", DualLaneEnabled: true}
}
func (stubMeshPrefsDispatcher) ListFederationPeersForSwarm(context.Context, swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	return []swarm.FederationPeerInfo{{PeerNumber: "peer00112233445566778899", HostLabel: "gpu-west", Online: true, State: "online", Eligible: true, FreeSlots: 4, MaxLocalWorkers: 8}}, nil
}

func TestUIPrefs_MetaAttachmentAndTwoWayPatch(t *testing.T) {
	t.Setenv(EnvModelIcons, "")
	t.Setenv(EnvMeshPlacementPolicy, "")
	t.Setenv(EnvGraphOrientation, "")
	t.Setenv(EnvProgressStyle, "")
	t.Setenv(EnvGraphBgTheme, "")
	t.Setenv(EnvGraphBgTexture, "")
	t.Setenv(EnvPlasmaBrightness, "")
	t.Setenv(EnvUIScale, "")

	h := newMCPTestHarnessWithLS(t, nil, true)
	h.Mgr.SetFederationDispatcher(stubMeshPrefsDispatcher{})
	coord := "conv-meta-prefs"
	sid := h.init(t, coord, "Two-Way Prefs", "Verify _meta.ui_prefs and set_ui_prefs", nil).SwarmID

	assertMetaPrefs := func(res CallResult, want UIPrefs) {
		t.Helper()
		if res.IsError {
			t.Fatalf("unexpected tool error: %+v", res)
		}
		if res.Meta == nil {
			t.Fatalf("expected _meta on CallResult, got nil")
		}
		got, ok := res.Meta["ui_prefs"].(UIPrefs)
		if !ok || got != want {
			t.Fatalf("_meta.ui_prefs = %#v, want %#v", res.Meta["ui_prefs"], want)
		}
		raw, err := json.Marshal(res)
		if err != nil {
			t.Fatal(err)
		}
		var wire map[string]any
		if err := json.Unmarshal(raw, &wire); err != nil {
			t.Fatal(err)
		}
		metaWire, ok := wire["_meta"].(map[string]any)
		if !ok || metaWire["ui_prefs"] == nil {
			t.Fatalf("JSON wire payload missing _meta.ui_prefs: %s", raw)
		}
	}

	// 1. nex_swarm_status attaches _meta.ui_prefs and accepts set_ui_prefs patch.
	res1 := h.Exec.Execute(context.Background(), "nex_swarm_status", map[string]any{
		"swarm_id": sid,
		"set_ui_prefs": map[string]any{
			"progress_style":    "pulse",
			"graph_orientation": "LR",
		},
	})
	want1 := UIPrefs{ModelIconPack: DefaultModelIconPack, GraphOrientation: GraphOrientationLR, ProgressStyle: ProgressStylePulse, GraphBgTheme: DefaultGraphBgTheme, GraphBgTexture: DefaultGraphBgTexture, GraphStatePools: DefaultGraphStatePools, PlasmaBrightness: DefaultPlasmaBrightness, UIScale: DefaultUIScale}
	assertMetaPrefs(res1, want1)
	if sc, ok := res1.StructuredContent.(map[string]any); !ok || sc["ui_prefs"] != want1 {
		t.Fatalf("nex_swarm_status ui_prefs = %#v, want %#v", res1.StructuredContent, want1)
	}

	// 2. nex_federation_peers keeps concrete swarm.FederationPeersSnapshot and merges mesh_placement_policy.
	res2 := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{
		"set_ui_prefs": map[string]any{"mesh_placement_policy": "mesh_only"},
	})
	want2 := UIPrefs{ModelIconPack: DefaultModelIconPack, MeshPlacementPolicy: MeshPlacementMeshOnly, GraphOrientation: GraphOrientationLR, ProgressStyle: ProgressStylePulse, GraphBgTheme: DefaultGraphBgTheme, GraphBgTexture: DefaultGraphBgTexture, GraphStatePools: DefaultGraphStatePools, PlasmaBrightness: DefaultPlasmaBrightness, UIScale: DefaultUIScale}
	assertMetaPrefs(res2, want2)
	if snapSC, ok := res2.StructuredContent.(swarm.FederationPeersSnapshot); !ok || !snapSC.Configured || snapSC.Count != 1 {
		t.Fatalf("nex_federation_peers StructuredContent = %T (%+v), want swarm.FederationPeersSnapshot", res2.StructuredContent, res2.StructuredContent)
	}

	// 3. nex_proof_export keeps concrete *swarm.V3ProofExportBundle and merges model_icon_pack + graph_bg_theme + plasma_brightness + ui_scale.
	res3 := h.Exec.Execute(context.Background(), "nex_proof_export", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"model_icon_pack": "text", "graph_bg_theme": "hydrogen", "plasma_brightness": 165, "ui_scale": "125%"},
	})
	want3 := UIPrefs{ModelIconPack: ModelIconPackText, MeshPlacementPolicy: MeshPlacementMeshOnly, GraphOrientation: GraphOrientationLR, ProgressStyle: ProgressStylePulse, GraphBgTheme: GraphBgThemeHydrogen, GraphBgTexture: DefaultGraphBgTexture, GraphStatePools: DefaultGraphStatePools, PlasmaBrightness: 165, UIScale: UIScale125}
	assertMetaPrefs(res3, want3)
	if bundleSC, ok := res3.StructuredContent.(*swarm.V3ProofExportBundle); !ok || bundleSC == nil || bundleSC.SwarmID != sid {
		t.Fatalf("nex_proof_export StructuredContent = %T (%+v), want *swarm.V3ProofExportBundle", res3.StructuredContent, res3.StructuredContent)
	}

	// Verify disk persistence via LoadUIPrefs and readback without set_ui_prefs.
	if disk := LoadUIPrefs(h.Dir); disk != want3 {
		t.Fatalf("LoadUIPrefs after patches = %#v, want %#v", disk, want3)
	}
	if _, err := os.Stat(filepath.Join(h.Dir, uiPrefsFileName)); err != nil {
		t.Fatalf("expected ui_prefs.json on disk: %v", err)
	}
	assertMetaPrefs(h.Exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": sid}), want3)

	// Invalid patches fail cleanly without overwriting persisted prefs.
	for _, bad := range []any{
		map[string]any{"progress_style": "bogus"},
		map[string]any{"graph_orientation": "RL"},
		map[string]any{"model_icon_pack": "retro"},
		map[string]any{"mesh_placement_policy": "remote_only"},
		map[string]any{"plasma_brightness": 10},
		map[string]any{"plasma_brightness": 250},
		map[string]any{"plasma_brightness": 100.5},
		map[string]any{"plasma_brightness": "bright"},
		map[string]any{"ui_scale": "200"},
		map[string]any{"ui_scale": 125},
		map[string]any{"graph_bg_texture": "sparkle"},
		map[string]any{"graph_bg_texture": 99},
		map[string]any{"progress_style": 42},
		123,
	} {
		errRes := h.Exec.Execute(context.Background(), "nex_swarm_status", map[string]any{
			"swarm_id":     sid,
			"set_ui_prefs": bad,
		})
		if !errRes.IsError {
			t.Fatalf("expected error for invalid set_ui_prefs %#v, got %+v", bad, errRes)
		}
	}
	if diskAfter := LoadUIPrefs(h.Dir); diskAfter != want3 {
		t.Fatalf("invalid set_ui_prefs mutated persisted prefs: got %#v, want %#v", diskAfter, want3)
	}

	// 4. Patch graph_bg_texture (via alias) and verify _meta.ui_prefs + StructuredContent + disk persistence.
	res4 := h.Exec.Execute(context.Background(), "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"graph_bg_texture": "matrix"},
	})
	want4 := want3
	want4.GraphBgTexture = GraphBgTextureKatakana
	assertMetaPrefs(res4, want4)
	if sc, ok := res4.StructuredContent.(map[string]any); !ok || sc["ui_prefs"] != want4 {
		t.Fatalf("nex_swarm_status graph_bg_texture ui_prefs = %#v, want %#v", res4.StructuredContent, want4)
	}
	if disk := LoadUIPrefs(h.Dir); disk != want4 {
		t.Fatalf("LoadUIPrefs after graph_bg_texture patch = %#v, want %#v", disk, want4)
	}

	// Empty DataDir rejects set_ui_prefs write cleanly.
	noDirExec := &Executor{Swarms: h.Mgr, AllowUnverified: true}
	if noDirRes := noDirExec.Execute(context.Background(), "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"progress_style": "studio"},
	}); !noDirRes.IsError {
		t.Fatalf("expected error saving set_ui_prefs with empty DataDir, got %+v", noDirRes)
	}
}

func TestMCPApp_SwarmAndProofRuntimeJS(t *testing.T) {
	swarmRes, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatal(err)
	}
	sStart, sEnd := strings.LastIndex(swarmRes.Text, "<script>"), strings.LastIndex(swarmRes.Text, "</script>")
	if sStart < 0 || sEnd <= sStart {
		t.Fatal("swarm-card.html missing script")
	}
	swarmJS := swarmRes.Text[sStart+len("<script>") : sEnd]

	proofRes, err := ReadMCPAppResource(MCPAppProofCardURI)
	if err != nil {
		t.Fatal(err)
	}
	pStart, pEnd := strings.LastIndex(proofRes.Text, "<script>"), strings.LastIndex(proofRes.Text, "</script>")
	if pStart < 0 || pEnd <= pStart {
		t.Fatal("proof-card.html missing script")
	}
	proofJS := proofRes.Text[pStart+len("<script>") : pEnd]

	meshRes, err := ReadMCPAppResource(MCPAppMeshCardURI)
	if err != nil {
		t.Fatal(err)
	}
	mStart, mEnd := strings.LastIndex(meshRes.Text, "<script>"), strings.LastIndex(meshRes.Text, "</script>")
	if mStart < 0 || mEnd <= mStart {
		t.Fatal("mesh-card.html missing script")
	}
	meshJS := meshRes.Text[mStart+len("<script>") : mEnd]

	runGJSTestScript(t, `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
const posted = [];
window.parent = { postMessage: (msg) => posted.push(msg) };
window.ResizeObserver = undefined;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1;
globalThis.clearInterval = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
const mkEl = (id) => {
  const ls = {};
  const el = {
    id, value: "auto_resource", textContent: "", innerHTML: "", hidden: false, disabled: false, style: {},
    setAttribute: () => {}, getAttribute: () => null,
    addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
    getBoundingClientRect: () => ({ height: 320 }),
    dispatch: (ev, val) => { if (val !== undefined) el.value = val; (ls[ev] || []).forEach((fn) => fn({ target: el })); },
  };
  return el;
};
const elMap = {
  content: mkEl("content"),
  "mesh-policy-select": mkEl("mesh-policy-select"),
  "mesh-policy-pill": mkEl("mesh-policy-pill"),
  app: mkEl("app"),
};
globalThis.document = {
  documentElement: { style: {}, clientWidth: 640, getBoundingClientRect: () => ({ height: 320 }) },
  body: { scrollHeight: 320 },
  head: { appendChild: () => {} },
  getElementById: (id) => elMap[id] || null,
  createElement: () => mkEl("dyn"),
};
let msgHandler = null;
window.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
`+meshJS+`
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      _meta: { ui_prefs: { progress_style: "charge", mesh_placement_policy: "prefer_mesh" } },
      structuredContent: {
        configured: true, count: 1, eligible_count: 1,
        peers: [{ peer_number: "peer00112233445566778899", host_label: "gpu-west", online: true, state: "online", eligible: true, free_slots: 8, max_local_workers: 16 }]
      }
    }
  }
});
assert(elMap.content.innerHTML.includes('data-progress-style="charge"'), "mesh-card adopted _meta progress_style=charge");
assert(elMap.content.innerHTML.includes('stripe-ok'), "mesh-card rendered stripe-ok");
assert(elMap.content.innerHTML.includes('is-ok'), "mesh-card rendered step-seg is-ok");
assert(elMap.content.innerHTML.includes('>Auto<') && elMap.content.innerHTML.includes('>Mesh<') && elMap.content.innerHTML.includes('>Local<') && elMap.content.innerHTML.includes('>Mesh only<'), "mesh-card uses Auto/Mesh/Local/Mesh only labels");
assert(elMap.content.innerHTML.includes('aria-label="Open Nectere Board"'), "mesh-card Open aria-label");
assert(!elMap.content.innerHTML.includes('<footer class="actions">'), "mesh-card has no footer.actions");
posted.length = 0;
elMap["mesh-policy-select"].dispatch("change", "local_only");
const calls = posted.filter((m) => m.method === "tools/call");
assert(calls.length === 1 && calls[0].params.name === "nex_federation_peers", "mesh-card called nex_federation_peers");
assert(calls[0].params.arguments.set_ui_prefs.mesh_placement_policy === "local_only", "persisted mesh_placement_policy=local_only");
`)

	runGJSTestScript(t, `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
const posted = [];
window.parent = { postMessage: (msg) => posted.push(msg) };
window.ResizeObserver = undefined;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1;
globalThis.clearInterval = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
const mkEl = (id) => {
  const ls = {};
  const el = {
    id, value: "", textContent: "", innerHTML: "", hidden: false, disabled: false, style: {},
    setAttribute: () => {}, getAttribute: () => null,
    addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
    getBoundingClientRect: () => ({ height: 320 }),
    querySelector: () => null,
    querySelectorAll: () => [],
  };
  return el;
};
const elMap = { content: mkEl("content"), app: mkEl("app") };
const clickHooks = {};
elMap.content.querySelector = (sel) => {
  const btn = mkEl(sel);
  btn.addEventListener = (_ev, fn) => { clickHooks[sel] = fn; };
  return btn;
};
elMap.content.querySelectorAll = (sel) => {
  if (sel === "[data-view]") {
    const td = mkEl("td"); td.getAttribute = () => "TD"; td.addEventListener = (_ev, fn) => { clickHooks["view:TD"] = fn; };
    const lr = mkEl("lr"); lr.getAttribute = () => "LR"; lr.addEventListener = (_ev, fn) => { clickHooks["view:LR"] = fn; };
    return [td, lr];
  }
  return [];
};
globalThis.document = {
  documentElement: { style: {}, clientWidth: 640, getBoundingClientRect: () => ({ height: 320 }) },
  body: { scrollHeight: 320 },
  head: { appendChild: () => {} },
  getElementById: (id) => elMap[id] || null,
  createElement: () => mkEl("dyn"),
};
let msgHandler = null;
window.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
`+swarmJS+`
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      _meta: { ui_prefs: { progress_style: "equalizer", graph_orientation: "LR", model_icon_pack: "elements" } },
      structuredContent: {
        swarm: {
          swarm_id: "swm-rt-1",
          title: "Runtime Test Swarm",
          status: "active",
          task_order: ["t1_audit_locks"],
          tasks: { t1_audit_locks: { name: "t1_audit_locks", status: "active", assignee: "w1" } },
          members: { w1: { name: "w1", role: "worker", model_label: "Gemini Pro Max" } },
        },
        ready_tasks: []
      }
    }
  }
});
assert(elMap.content.innerHTML.includes('data-progress-style="equalizer"'), "adopted _meta progress_style=equalizer");
assert(!elMap.content.innerHTML.includes('cycle-progress-style'), "skin button removed from inline card");
assert(!elMap.content.innerHTML.includes('toggle-icon-pack'), "elemental toggle removed from inline card");
assert(elMap.content.innerHTML.includes('data-icon-pack="elements"'), "adopted _meta model_icon_pack=elements");
const hdrIdx = elMap.content.innerHTML.indexOf('</header>');
const liveIdx = elMap.content.innerHTML.indexOf('data-act="live-refresh"');
assert(liveIdx > 0 && liveIdx < hdrIdx, "live indicator sits in card header above progress bar");
posted.length = 0;
clickHooks['view:TD']();
const calls = posted.filter((m) => m.method === "tools/call");
assert(calls.length === 1, "expected 1 persist tools/call message, got " + calls.length);
assert(calls[0].params.arguments.set_ui_prefs.graph_orientation === "TD", "persisted graph_orientation=TD");
const card = window.__nectereCard;
const bLite = card.resolveModelBadge("Gemini Flash Lite", "elements");
assert(bLite.kind === "flash-next" && bLite.tone === "lite" && bLite.text === "lite", "swarm-card flash-lite badge");
const bPro = card.resolveModelBadge("Gemini Pro Max", "elements");
assert(bPro.kind === "pro-next" && bPro.tone === "pro" && bPro.text === "pro-max", "swarm-card pro-max badge");
const bOpus = card.resolveModelBadge("Claude Opus (High)", "elements");
assert(bOpus.kind === "3p" && bOpus.tone === "3p" && bOpus.symbol === "Op", "swarm-card opus badge");
const bCustomHi = card.resolveModelBadge("Aurora (XHigh)", "elements");
const bCustomLo = card.resolveModelBadge("Aurora (Low)", "elements");
assert(bCustomHi.kind === "element" && bCustomHi.symbol === "Au" && bCustomHi.tone === bCustomLo.tone, "swarm-card custom family deterministic badge");
const bEnum = card.resolveModelBadge({ model_enum: "MODEL_CUSTOM_ENGINE_HIGH" }, "elements");
assert(bEnum.fullLabel === "Custom Engine (High)" && bEnum.symbol === "CE", "swarm-card humanized enum fallback");
`)

	runGJSTestScript(t, `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
window.parent = { postMessage: () => {} };
window.ResizeObserver = undefined;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
const mkEl = (id) => ({
  id, value: "", textContent: "", innerHTML: "", hidden: false, disabled: false, style: {},
  setAttribute: () => {}, getAttribute: () => null, addEventListener: () => {},
  getBoundingClientRect: () => ({ height: 320 }),
});
const elMap = { content: mkEl("content"), app: mkEl("app") };
globalThis.document = {
  documentElement: { style: {}, clientWidth: 640, getBoundingClientRect: () => ({ height: 320 }) },
  body: { scrollHeight: 320 },
  head: { appendChild: () => {} },
  getElementById: (id) => elMap[id] || null,
  createElement: () => mkEl("dyn"),
};
let msgHandler = null;
window.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
`+proofJS+`
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      _meta: { ui_prefs: { progress_style: "pulse" } },
      structuredContent: {
        swarm_id: "swm-proof-rt",
        all_verified: false,
        state_root: "8f3a1c0011223344d92e",
        task_handoffs: [{ task_name: "t1_audit_locks", outcome: "accepted", verified: true, head: "4b9100112233e01a", result_hash: "9c200011223377a4" }],
        accord_bundles: [{ gate_id: "g_cutover_gate", sealed: true, verified: true, phase: "decided", head: "a11100223344b222", accord_id: "e712001122333c0f", guard_statuses: [{ option_id: "approve", passed: true, satisfied_evidence_ids: ["e1"] }] }],
        child_rollups: [{ child_swarm_id: "swm-child-1", parent_task_name: "t2_migration_tests", verified: false, error: "artifact stale" }]
      }
    }
  }
});
const html = elMap.content.innerHTML;
for (const tok of [
  'data-progress-style="pulse"',
  'aria-label="Open Nectere Board"',
  'proof-toggle-fold',
  'proof-live-refresh',
  'stripe-ok',
  'stripe-sealed',
  'stripe-err',
  'Audit Locks',
  '4b91…e01a',
  '9c20…77a4',
  'e712…3c0f',
]) {
  assert(html.includes(tok), "proof-card HTML missing " + tok + " in: " + html);
}
assert(!html.includes('<footer class="actions">'), "proof-card must not render footer.actions");
`)
}

func TestSwarmCard_MonotonicCardGenAndReadOnlyStatus(t *testing.T) {
	h := newMCPTestHarnessWithLS(t, nil, true)
	exec := h.Exec

	// Direct tracker invariants: per-(conv, swarm) isolation + fallback to swarm_id when conv_id empty.
	if got := exec.latestCardGen("conv-a", "swm-1"); got != 0 {
		t.Fatalf("initial latestCardGen = %d, want 0", got)
	}
	for want := uint64(1); want <= 3; want++ {
		if got := exec.nextCardGen("conv-a", "swm-1"); got != want {
			t.Fatalf("nextCardGen #%d = %d, want %d", want, got, want)
		}
	}
	if got := exec.latestCardGen("conv-a", "swm-1"); got != 3 {
		t.Fatalf("latestCardGen after 3 increments = %d, want 3", got)
	}
	if got := exec.latestCardGen("conv-b", "swm-1"); got != 0 {
		t.Fatalf("different conv latestCardGen = %d, want 0", got)
	}
	if got := exec.latestCardGen("conv-a", "swm-2"); got != 0 {
		t.Fatalf("different swarm latestCardGen = %d, want 0", got)
	}
	if got := exec.nextCardGen("", "swm-fallback"); got != 1 {
		t.Fatalf("empty conv fallback nextCardGen = %d, want 1", got)
	}
	if got := exec.nextCardGen("   ", "swm-fallback"); got != 2 {
		t.Fatalf("whitespace conv fallback nextCardGen = %d, want 2", got)
	}
	if got := exec.latestCardGen("", "swm-fallback"); got != 2 {
		t.Fatalf("empty conv fallback latestCardGen = %d, want 2", got)
	}

	// Concurrent safety under parallel nextCardGen + latestCardGen calls.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = exec.nextCardGen("conv-conc", "swm-conc")
			_ = exec.latestCardGen("conv-conc", "swm-conc")
		}()
	}
	wg.Wait()
	if got := exec.latestCardGen("conv-conc", "swm-conc"); got != 16 {
		t.Fatalf("concurrent latestCardGen = %d, want 16", got)
	}

	// End-to-end nex_swarm_init + nex_swarm_status behavior.
	coordConv := "conv-card-coord"
	initRes := h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
		"title":        "Card Gen Test",
		"goal_purpose": "Verify monotonic card_gen and read-only status",
	})
	snap, ok := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || snap == nil {
		t.Fatalf("nex_swarm_init StructuredContent = %T, want *swarm.SwarmSnapshot", initRes.StructuredContent)
	}
	if initRes.Meta == nil || initRes.Meta["card_gen"] != uint64(1) || initRes.Meta["latest_card_gen"] != uint64(1) {
		t.Fatalf("nex_swarm_init _meta = %#v, want card_gen=1 latest_card_gen=1", initRes.Meta)
	}
	wireInit, err := json.Marshal(initRes)
	if err != nil {
		t.Fatal(err)
	}
	var initJSON map[string]any
	if err := json.Unmarshal(wireInit, &initJSON); err != nil {
		t.Fatal(err)
	}
	metaInit, _ := initJSON["_meta"].(map[string]any)
	if metaInit["card_gen"] != float64(1) || metaInit["latest_card_gen"] != float64(1) {
		t.Fatalf("wire _meta = %#v, want card_gen=1 latest_card_gen=1", metaInit)
	}

	// Repeated nex_swarm_status calls (both verified caller and unverified inline card refresh)
	// must NOT increment card_gen and must stamp latest_card_gen on both _meta and structuredContent.
	for i := 0; i < 3; i++ {
		stCoord := h.mustCall(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": snap.SwarmID})
		if stCoord.Meta["latest_card_gen"] != uint64(1) {
			t.Fatalf("verified status #%d _meta.latest_card_gen = %#v, want 1", i, stCoord.Meta["latest_card_gen"])
		}
		if sc, ok := stCoord.StructuredContent.(map[string]any); !ok || sc["latest_card_gen"] != uint64(1) {
			t.Fatalf("verified status #%d structuredContent.latest_card_gen = %#v, want 1", i, stCoord.StructuredContent)
		}

		stApp := exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": snap.SwarmID})
		if stApp.IsError || stApp.Meta["latest_card_gen"] != uint64(1) {
			t.Fatalf("unverified app status #%d = %+v, want latest_card_gen=1", i, stApp)
		}
		if sc, ok := stApp.StructuredContent.(map[string]any); !ok || sc["latest_card_gen"] != uint64(1) {
			t.Fatalf("unverified app status #%d structuredContent.latest_card_gen = %#v, want 1", i, stApp.StructuredContent)
		}
	}
	if got := exec.latestCardGen(coordConv, snap.SwarmID); got != 1 {
		t.Fatalf("latestCardGen incremented unexpectedly by nex_swarm_status: got %d, want 1", got)
	}

	// Different verified conversation sees 0 (per-(conversation_id, swarm_id) isolation).
	stOther := h.mustCall(t, "conv-other", "nex_swarm_status", map[string]any{"swarm_id": snap.SwarmID})
	if stOther.Meta["latest_card_gen"] != uint64(0) {
		t.Fatalf("other conv _meta.latest_card_gen = %#v, want 0", stOther.Meta["latest_card_gen"])
	}

	// Superseding generation bumps latest_card_gen reported by nex_swarm_status.
	if next := exec.nextCardGen(coordConv, snap.SwarmID); next != 2 {
		t.Fatalf("bumped card_gen = %d, want 2", next)
	}
	stAfter := exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": snap.SwarmID})
	if stAfter.IsError || stAfter.Meta["latest_card_gen"] != uint64(2) {
		t.Fatalf("status after bump _meta = %#v, want latest_card_gen=2", stAfter.Meta)
	}
	if scAfter, ok := stAfter.StructuredContent.(map[string]any); !ok || scAfter["latest_card_gen"] != uint64(2) {
		t.Fatalf("status after bump structuredContent.latest_card_gen = %#v, want 2", stAfter.StructuredContent)
	}
}

func TestSwarmCard_SupersededRuntimeJS(t *testing.T) {
	swarmRes, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatal(err)
	}
	if len(swarmRes.Text) >= MCPAppMaxHTMLBytes {
		t.Fatalf("composed swarm-card.html size %d >= %d", len(swarmRes.Text), MCPAppMaxHTMLBytes)
	}
	sStart, sEnd := strings.LastIndex(swarmRes.Text, "<script>"), strings.LastIndex(swarmRes.Text, "</script>")
	if sStart < 0 || sEnd <= sStart {
		t.Fatal("swarm-card.html missing script")
	}
	swarmJS := swarmRes.Text[sStart+len("<script>") : sEnd]

	runJS := func(body string) {
		t.Helper()
		runGJSTestScript(t, `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
const posted = [];
window.parent = { postMessage: (msg) => posted.push(msg) };
window.ResizeObserver = undefined;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
let nextTid = 10;
const activeIntervals = new Set();
const clearedIntervals = [];
globalThis.setInterval = () => { const id = ++nextTid; activeIntervals.add(id); return id; };
globalThis.clearInterval = (id) => { clearedIntervals.push(id); activeIntervals.delete(id); };
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
const mkEl = (id) => ({
  id, value: "", textContent: "", innerHTML: "", hidden: false, disabled: false, style: {},
  setAttribute: () => {}, getAttribute: () => null, addEventListener: () => {},
  getBoundingClientRect: () => ({ height: 320 }),
  querySelector: () => null, querySelectorAll: () => [],
});
const elMap = { content: mkEl("content"), app: mkEl("app") };
const clickHooks = {};
elMap.content.querySelector = (sel) => {
  const btn = mkEl(sel);
  btn.addEventListener = (_ev, fn) => { clickHooks[sel] = fn; };
  return btn;
};
elMap.content.querySelectorAll = (sel) => {
  if (sel === '[data-act="toggle-fold"]') {
    const b = mkEl("fold");
    b.addEventListener = (_ev, fn) => { clickHooks["toggle-fold"] = fn; };
    return [b];
  }
  return [];
};
globalThis.document = {
  documentElement: { style: {}, clientWidth: 640, getBoundingClientRect: () => ({ height: 320 }) },
  body: { scrollHeight: 320 },
  head: { appendChild: () => {} },
  visibilityState: "visible",
  getElementById: (id) => elMap[id] || null,
  createElement: () => mkEl("dyn"),
};
let msgHandler = null;
window.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
`+swarmJS+"\n"+body)
	}

	swarmPayload := `outcome: {version:1, work:"active", summary:"Waiting for <review>", attention_count:1, attention:[{summary:"Choose <target>"}], acceptance:"in_progress",verification:"reported",deliveries:[{target:"release",state:"unknown"}]}, swarm: {
  swarm_id: "swm-sup-1",
  title: "Supersede Test Swarm",
  status: "active",
  task_order: ["t1_work"],
  tasks: { t1_work: { name: "t1_work", status: "active", assignee: "w1" } },
  members: { w1: { name: "w1", role: "worker", model_label: "Gemini Flash Next" } },
}, ready_tasks: []`

	// Scenario 1: _meta.card_gen=1 on initial result -> Live + polling -> latest_card_gen=2 -> auto-fold + stop polling + Superseded pill.
	runJS(`
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      _meta: { card_gen: 1, latest_card_gen: 1 },
      structuredContent: { ` + swarmPayload + ` }
    }
  }
});
assert(activeIntervals.size === 1, "expected 1 active polling interval after init");
const initial = elMap.content.innerHTML, graph = initial.indexOf('id="graph-viewport"');
assert(graph > 0 && !initial.includes('data-act="toggle-fold"'), "current plan appears immediately with no reveal button");
assert(initial.indexOf("Choose &lt;target&gt;") > graph && initial.indexOf("Choose &lt;target&gt;") < initial.indexOf("<details"), "attention remains visible outside details");
assert(initial.indexOf("Waiting for &lt;review&gt;") > graph && initial.includes("release · unknown"), "escaped outcome and delivery follow graph");
assert(elMap.content.innerHTML.includes('>Live<'), "initial active card should show Live");

// Same generation refresh stays Live and expanded.
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      _meta: { latest_card_gen: 1 },
      structuredContent: { latest_card_gen: 1, ` + swarmPayload + ` }
    }
  }
});
assert(activeIntervals.size === 1, "expected polling to continue while latest_card_gen == myCardGen");
assert(elMap.content.innerHTML.includes('id="graph-viewport"'), "same-gen card should stay expanded");
assert(elMap.content.innerHTML.includes('>Live<'), "same-gen card should stay Live");

// Superseded by card_gen=2 -> stops polling, auto-folds, shows Superseded instead of Live.
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      _meta: { latest_card_gen: 2 },
      structuredContent: { latest_card_gen: 2, ` + swarmPayload + ` }
    }
  }
});
assert(activeIntervals.size === 0 && clearedIntervals.length === 1, "superseded card must stop auto-refresh interval");
const supHTML = elMap.content.innerHTML;
assert(!supHTML.includes('id="graph-viewport"'), "superseded card must auto-fold graph");
assert(supHTML.includes('aria-expanded="false"'), "superseded card fold aria-expanded=false");
assert(supHTML.includes('is-superseded') && supHTML.includes('data-superseded="true"'), "superseded class/attr missing");
assert(supHTML.includes('>Superseded<') && !supHTML.includes('>Live<'), "expected Superseded pill instead of Live in: " + supHTML);
assert(supHTML.includes('data-active="false"'), "live-btn data-active must be false when superseded");

// Manual expand and manual refresh remain functional without restarting auto-refresh polling.
clickHooks["toggle-fold"]();
assert(elMap.content.innerHTML.includes('id="graph-viewport"'), "user can still manually re-expand superseded card");
assert(elMap.content.innerHTML.includes('>Superseded<'), "manually re-expanded card stays Superseded");
assert(activeIntervals.size === 0, "manual re-expand must not restart polling");

posted.length = 0;
clickHooks['[data-act="live-refresh"]']();
const calls = posted.filter((m) => m.method === "tools/call");
assert(calls.length === 1 && calls[0].params.name === "nex_swarm_status", "clicking Superseded still triggers manual refresh");
assert(activeIntervals.size === 0, "manual refresh must not restart polling");
`)

	// Scenario 2: structuredContent.card_gen fallback when _meta.card_gen is omitted.
	runJS(`
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      structuredContent: { card_gen: 1, latest_card_gen: 1, ` + swarmPayload + ` }
    }
  }
});
assert(activeIntervals.size === 1 && elMap.content.innerHTML.includes('>Live<'), "structuredContent.card_gen fallback starts Live");
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      structuredContent: { latest_card_gen: 3, ` + swarmPayload + ` }
    }
  }
});
assert(activeIntervals.size === 0, "structuredContent.latest_card_gen > myCardGen stops polling");
assert(!elMap.content.innerHTML.includes('id="graph-viewport"'), "structuredContent.latest_card_gen > myCardGen auto-folds");
assert(elMap.content.innerHTML.includes('>Superseded<'), "structuredContent fallback renders Superseded");
`)
}
func TestSwarmCard_EffectiveStatsGhostAndHoldRuntimeJS(t *testing.T) {
	swarmRes, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatal(err)
	}
	if len(swarmRes.Text) >= MCPAppMaxHTMLBytes {
		t.Fatalf("composed swarm-card.html size %d >= MCPAppMaxHTMLBytes %d", len(swarmRes.Text), MCPAppMaxHTMLBytes)
	}
	if strings.Contains(swarmRes.Text, "--vscode-") {
		t.Fatalf("swarm-card.html must not contain --vscode-* CSS variables")
	}
	for _, cssTok := range []string{
		".g-node.is-ghost{opacity:0.58}",
		"stroke-dasharray:4 3",
		"text-decoration:line-through",
		".pill-ghost",
		`.g-node[data-bucket="waiting_hold"]`,
		".node-pause",
		".step-seg.is-held",
		`[data-model-tone="he"]{--mh:#fbbf24}`,
		`.wit-pip[data-verdict="approve"]`,
	} {
		if !strings.Contains(swarmRes.Text, cssTok) {
			t.Errorf("swarm-card.html missing ghost/hold CSS contract %q", cssTok)
		}
	}

	sStart, sEnd := strings.LastIndex(swarmRes.Text, "<script>"), strings.LastIndex(swarmRes.Text, "</script>")
	if sStart < 0 || sEnd <= sStart {
		t.Fatal("swarm-card.html missing script")
	}
	swarmJS := swarmRes.Text[sStart+len("<script>") : sEnd]

	runGJSTestScript(t, `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
const posted = [];
window.parent = { postMessage: (msg) => posted.push(msg) };
window.ResizeObserver = undefined;
window.innerWidth = 720;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1;
globalThis.clearInterval = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };

const mkNode = (tag) => {
  const attrs = {}, children = [], listeners = {};
  const clsSet = new Set();
  const node = {
    tagName: tag, attrs, children, listeners, textContent: "", innerHTML: "",
    clientWidth: 680, scrollLeft: 0, scrollTop: 0, style: {},
    setAttribute(k, v) {
      attrs[k] = String(v);
      if (k === "class") { clsSet.clear(); String(v).split(/\s+/).filter(Boolean).forEach((c) => clsSet.add(c)); }
    },
    getAttribute(k) { return k in attrs ? attrs[k] : null; },
    classList: {
      toggle(c, on) { if (on) clsSet.add(c); else clsSet.delete(c); attrs.class = [...clsSet].join(" "); },
      contains(c) { return clsSet.has(c); }
    },
    appendChild(ch) { children.push(ch); return ch; },
    append(...chs) { chs.forEach((c) => children.push(c)); },
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    getBoundingClientRect: () => ({ height: 320 }),
    querySelector: () => null,
    querySelectorAll(sel) {
      const out = [];
      const walk = (n) => {
        if (!n || !n.children) return;
        for (const ch of n.children) {
          if (sel === "[data-key]" && ch.getAttribute("data-key") !== null) out.push(ch);
          else if (sel === "[data-edge-key]" && ch.getAttribute("data-edge-key") !== null) out.push(ch);
          else if (sel === "[data-edge-lbl-key]" && ch.getAttribute("data-edge-lbl-key") !== null) out.push(ch);
          walk(ch);
        }
      };
      walk(node);
      return out;
    },
  };
  Object.defineProperty(node, "innerHTML", {get() {return node.html || "";}, set(v) {node.html = v; children.length = 0;}});
  return node;
};
const findAll = (root, pred, out = []) => {
  if (!root) return out;
  if (pred(root)) out.push(root);
  for (const ch of (root.children || [])) findAll(ch, pred, out);
  return out;
};
const elMap = {
  content: mkNode("div"),
  app: mkNode("main"),
  "graph-viewport": mkNode("div"),
  "graph-inspector": mkNode("div"),
};
globalThis.document = {
  documentElement: { style: {}, clientWidth: 720, getBoundingClientRect: () => ({ height: 320 }) },
  body: { scrollHeight: 320 },
  head: { appendChild: () => {} },
  visibilityState: "visible",
  getElementById: (id) => elMap[id] || null,
  createElement: (tag) => mkNode(tag),
  createElementNS: (_ns, tag) => mkNode(tag),
};
let msgHandler = null;
window.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
`+swarmJS+`
// 1. effective_stats consumption: 8/10 · 3 skipped, issue_count, waiting_hold, ghost segments omitted.
const tasks13 = {};
const order13 = [];
for (let i = 1; i <= 8; i++) {
  const k = "t_done_" + i; order13.push(k);
  tasks13[k] = { name: k, status: "accepted", assignee: "w1" };
}
order13.push("t_run", "t_hold", "t_skip", "t_cancel", "t_super");
tasks13.t_run = { name: "t_run", status: "active", assignee: "w2", purpose: "Check <layout>", pending_deps:[{task_name:"t_done_1"}] };
tasks13.t_hold = { name: "t_hold", status: "waiting_hold" };
tasks13.t_skip = { name: "t_skip", status: "skipped" };
tasks13.t_cancel = { name: "t_cancel", status: "cancelled" };
tasks13.t_super = { name: "t_super", status: "superseded" };

msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      structuredContent: {
        swarm: {
          swarm_id: "swm-eff-1",
          title: "DAG Surgery Swarm",
          status: "active",
          task_order: order13,
          tasks: tasks13,
          members: { w1: { name: "w1", role: "worker" }, w2: { name: "w2", role: "worker", model_label:"Gemini Flash Next" } },
        },
        ready_tasks: [],
        effective_stats: {
          total_tasks: 13, effective_total: 10, accepted: 8, active: 1, pending: 1, held: 1,
          blocked: 0, failed: 0, skipped: 3, issue_count: 1,
          all_task_buckets: {
            t_done_1: "ok", t_done_2: "ok", t_done_3: "ok", t_done_4: "ok",
            t_done_5: "ok", t_done_6: "ok", t_done_7: "ok", t_done_8: "ok",
            t_run: "running", t_hold: "pending", t_skip: "skipped", t_cancel: "cancelled", t_super: "superseded"
          }
        }
      }
    }
  }
});
const h1 = elMap.content.innerHTML;
const viewport = elMap["graph-viewport"];
const running = viewport.querySelectorAll("[data-key]").find(n => n.getAttribute("data-key") === "task:t_run");
assert(h1.includes('id="graph-viewport"') && running, "raw snapshot draws tasks on the first result");
assert(viewport.querySelectorAll("[data-edge-key]").some(e => e.getAttribute("data-edge-key") === "task:t_done_1->task:t_run:dep"), "dependency is in the initial graph");
assert(running.getAttribute("aria-label").includes("Active · @w2 · Gemini Flash Next"), "assigned step names status, worker and model");
assert(findAll(running, n => n.getAttribute("class") === "node-model-pill").length === 1, "inline model icon");
assert(findAll(running, n => n.textContent === "Check <layout>").length === 1, "purpose is text on the step");
running.listeners.keydown[0]({key:"Enter",preventDefault(){}});
assert(elMap["graph-inspector"].innerHTML.includes("Check &lt;layout&gt;"), "keyboard opens escaped step detail");
assert(h1.includes("8/10 · 3 skipped"), "expected '8/10 · 3 skipped' metric in: " + h1);
assert(h1.includes('aria-valuenow="80"'), "expected 80% progress (8/10) not 62% (8/13) in: " + h1);
assert(h1.includes("⏸ 1 On hold"), "expected '⏸ 1 On hold' metric in: " + h1);
assert(h1.includes("1 issue"), "expected '1 issue' metric from issue_count in: " + h1);
const segKeys1 = [...h1.matchAll(/data-step-key="([^"]+)"/g)].map((m) => m[1]);
assert(segKeys1.length === 10, "expected 10 effective step segments (omitting 3 ghosts), got " + segKeys1.length);
for (const g of ["task:t_skip", "task:t_cancel", "task:t_super"]) {
  assert(!segKeys1.includes(g), "ghost segment must be omitted from progress bar: " + g);
}
assert(h1.includes('step-seg is-held') && h1.includes('(On hold)'), "expected held segment with On hold title");

// 2. All 4 ghost statuses (skipped/cancelled/superseded/bypassed including lineage overrides) + ghost_count alias + SVG nodes & inspector.
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      structuredContent: {
        swarm: {
          swarm_id: "swm-eff-2",
          title: "Ghost & Hold Parity <img src=x>",
          status: "active",
          task_order: ["t_ok", "t_hold", "t_skip", "t_cancel", "t_super_lin", "t_byp_lin"],
          tasks: {
            t_ok: { name: "t_ok", status: "accepted", assignee: "w1" },
            t_hold: { name: "t_hold", status: "waiting_hold", purpose: "Paused for operator review" },
            t_skip: { name: "t_skip", status: "skipped" },
            t_cancel: { name: "t_cancel", status: "cancelled" },
            t_super_lin: { name: "t_super_lin", status: "incomplete" },
            t_byp_lin: { name: "t_byp_lin", status: "waiting_deps" },
          },
          members: { w1: { name: "w1", role: "worker" } },
        },
        ready_tasks: [],
        effective_stats: {
          effective_total: 2, accepted: 1, ghost_count: 4, issue_count: 0,
          all_task_buckets: {
            t_ok: "ok", t_hold: "pending",
            t_skip: "skipped", t_cancel: "cancelled", t_super_lin: "superseded", t_byp_lin: "bypassed"
          }
        }
      }
    }
  }
});
const h2 = elMap.content.innerHTML;
assert(h2.includes("1/2 · 4 skipped"), "expected ghost_count alias '1/2 · 4 skipped' in: " + h2);
assert(h2.includes('aria-valuenow="50"'), "expected 50% progress in: " + h2);
assert(!h2.includes("<img src=x>") && h2.includes("&lt;img src=x&gt;"), "dynamic title must be HTML-escaped");
const segKeys2 = [...h2.matchAll(/data-step-key="([^"]+)"/g)].map((m) => m[1]);
assert(segKeys2.length === 2, "expected 2 effective segments (omitting all 4 ghosts), got " + segKeys2.length);

assert(elMap.content.innerHTML.includes('id="graph-viewport"'), "graph stays visible during refresh");
// Verify rendered SVG nodes for all 4 ghost statuses and waiting_hold pause indicator.
const svgNodes = findAll(elMap["graph-viewport"], (n) => n.tagName === "g" && n.getAttribute("data-key"));
const byKey = new Map(svgNodes.map((n) => [n.getAttribute("data-key"), n]));
for (const [k, st, badge] of [
  ["task:t_skip", "skipped", "Skipped"],
  ["task:t_cancel", "cancelled", "Cancelled"],
  ["task:t_super_lin", "superseded", "Superseded"],
  ["task:t_byp_lin", "bypassed", "Bypassed"],
]) {
  const g = byKey.get(k);
  assert(g, "missing SVG node " + k);
  assert(g.classList.contains("is-ghost"), k + " missing is-ghost class");
  assert(g.getAttribute("data-ghost") === "true", k + " missing data-ghost=true");
  assert(g.getAttribute("data-status") === st, k + " data-status=" + g.getAttribute("data-status") + " want " + st);
  const badgeTxt = findAll(g, (c) => c.tagName === "text" && (c.getAttribute("class") || "").includes("node-badge-txt"));
  assert(badgeTxt.length === 1 && badgeTxt[0].textContent === badge, k + " badge=" + (badgeTxt[0] && badgeTxt[0].textContent) + " want " + badge);
}
const gHold = byKey.get("task:t_hold");
assert(gHold && gHold.classList.contains("is-held") && gHold.getAttribute("data-bucket") === "waiting_hold" && gHold.getAttribute("data-status") === "waiting_hold", "waiting_hold SVG node attrs missing");
assert(findAll(gHold, (c) => c.tagName === "path" && c.getAttribute("class") === "node-pause").length === 1, "waiting_hold missing SVG pause bars (.node-pause)");
const holdBadge = findAll(gHold, (c) => c.tagName === "text" && (c.getAttribute("class") || "").includes("node-badge-txt"));
assert(holdBadge.length === 1 && holdBadge[0].textContent === "⏸ On hold", "waiting_hold badge must show '⏸ On hold'");

// Clicking ghost & waiting_hold nodes updates inspector with clear badges.
(byKey.get("task:t_byp_lin").listeners.click || [])[0]();
assert(elMap["graph-inspector"].innerHTML.includes("pill-ghost") && elMap["graph-inspector"].innerHTML.includes("Bypassed"), "ghost inspector pill missing");
(gHold.listeners.click || [])[0]();
assert(elMap["graph-inspector"].innerHTML.includes("pill-warn") && elMap["graph-inspector"].innerHTML.includes("⏸ On hold"), "waiting_hold inspector pill missing");

// 3. Clean local fallback when effective_stats is omitted + swarm-wide paused indicator.
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      structuredContent: {
        swarm_id: "swm-local-fb",
        title: "Local Fallback Swarm",
        status: "active",
        paused: true,
        task_order: ["a1", "a2", "r1", "h1", "g1", "g2", "g3", "g4"],
        tasks: {
          a1: { name: "a1", status: "accepted" },
          a2: { name: "a2", status: "accepted" },
          r1: { name: "r1", status: "active", assignee: "w1" },
          h1: { name: "h1", status: "waiting_hold" },
          g1: { name: "g1", status: "skipped" },
          g2: { name: "g2", status: "cancelled" },
          g3: { name: "g3", status: "superseded" },
          g4: { name: "g4", status: "bypassed" },
        },
        members: { w1: { name: "w1", role: "worker" } },
      }
    }
  }
});
const h3 = elMap.content.innerHTML;
assert(h3.includes("2/4 · 4 skipped"), "local fallback expected '2/4 · 4 skipped' in: " + h3);
assert(h3.includes('aria-valuenow="50"'), "local fallback expected 50% in: " + h3);
assert(h3.includes("⏸ On hold"), "swarm-wide paused should show '⏸ On hold' pill");
assert(h3.includes("⏸ 1 On hold"), "local fallback should count held task");
const segKeys3 = [...h3.matchAll(/data-step-key="([^"]+)"/g)].map((m) => m[1]);
assert(segKeys3.length === 4, "local fallback must omit all 4 ghost segments, got " + segKeys3.length);

// Independent branches must still read as parallel steps on a phone, even
// when the task map contains more entries than the display order.
viewport.clientWidth = 373;
const plan = {swarm_id:"swm-mobile", status:"completed", task_order:["schema","api","results"], tasks:{
  schema:{status:"accepted", purpose:"Choose schema", report_summary:"Query format agreed"},
  api:{status:"accepted", depends_on:["schema"]},
  results:{status:"accepted", depends_on:["schema"]},
  verify:{status:"accepted", depends_on:["api","results"]},
}};
const showPlan = () => msgHandler({source: window.parent, data:{
  jsonrpc:"2.0", method:"ui/notifications/tool-result", params:{structuredContent:plan},
}});
showPlan();
const positions = new Map(viewport.querySelectorAll("[data-key]").map(n =>
  [n.getAttribute("data-key"), n.getAttribute("transform").match(/\d+/g).map(Number)]));
const [apiX, apiY] = positions.get("task:api"), [resultsX, resultsY] = positions.get("task:results");
assert(apiY === resultsY && apiX < resultsX && positions.get("task:verify")[1] > apiY, "parallel steps share a row before their join");
assert(Number(viewport.children[0].getAttribute("width")) <= viewport.clientWidth - 12, "two branches fit the phone viewport");
assert(findAll(viewport, n => n.textContent === "Query format agreed").length === 1, "reported message replaces the task prompt");
assert(!elMap.content.innerHTML.includes('class="inspector"'), "new swarm clears the old inspector");
`)
}

func TestCardOpensBoardThroughHost(t *testing.T) {
	base, err := mcpAppAssetsFS.ReadFile(mcpAppBaseJSPath)
	if err != nil {
		t.Fatal(err)
	}
	script := string(base) + `
const window = globalThis;
const note = {textContent:""};
const document = {getElementById:id=>id==="board-note"?note:null,documentElement:{},body:{}};
let receive, hostName, refuse, calls;
window.addEventListener = (event,fn) => {if(event==="message") receive=fn};
const reply = (id,result) => receive({source:window.parent,data:{jsonrpc:"2.0",id,result}});
window.parent = {postMessage(msg) {
  if (!msg.id) return;
  calls.push(msg);
  const result = msg.method==="ui/initialize" ? {hostInfo:{name:hostName},hostCapabilities:{openLinks:{}}}
    : msg.method==="tools/call" ? {_meta:{dashboard_url:"http://127.0.0.1:9000/dashboard/open/test"}}
    : {isError:refuse};
  reply(msg.id,result);
}};
for (const host of ["codex","cursor-fixture","Antigravity"]) {
  hostName=host; calls=[]; refuse=false;
  const app=mountMCPApp({getBoardArgs:()=>({swarm_id:"sample",subtab:"proofs"})});
  await app.openBoard();
  const methods=calls.map(c=>c.method).join(",");
  if(host==="Antigravity") {
    if(methods!=="ui/initialize,com.google.antigravity/toggle-aux-pane" || !calls[1].params.uri.includes("swarm=sample&subtab=proofs")) throw Error(methods);
  } else {
    if(methods!=="ui/initialize,tools/call,ui/open-link" || calls[1].params.name!=="nex_dashboard_link" || calls[1].params.arguments.subtab!=="proofs" || !calls[2].params.url.endsWith("/dashboard/open/test")) throw Error(methods);
  }
  refuse=true;
  await app.openBoard();
  if(!note.textContent.includes("declined")) throw Error("host rejection was silent");
}
`
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node unavailable")
	}
	cmd := exec.Command(node, "--input-type=module")
	cmd.Stdin = strings.NewReader(script)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("card host navigation: %v %s", err, out)
	}
}

func TestMCPApp_PortableBridgeAndOpenAIAdapterJS(t *testing.T) {
	baseCSSBytes, err := mcpAppAssetsFS.ReadFile(mcpAppBaseCSSPath)
	if err != nil {
		t.Fatal(err)
	}
	baseCSS := string(baseCSSBytes)
	for _, tok := range []string{"--sa-top", "--sa-right", "--sa-bottom", "--sa-left", `:root[data-display-mode="fullscreen"] .list-scroll`} {
		if !strings.Contains(baseCSS, tok) {
			t.Fatalf("base.css missing portable host token %q", tok)
		}
	}

	for _, uri := range []string{MCPAppSwarmCardURI, MCPAppProofCardURI, MCPAppMeshCardURI} {
		res, err := ReadMCPAppResource(uri)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Text) >= MCPAppMaxHTMLBytes {
			t.Fatalf("composed %s %d >= %d", uri, len(res.Text), MCPAppMaxHTMLBytes)
		}
		t.Logf("composed %s: %d bytes (< %d)", uri, len(res.Text), MCPAppMaxHTMLBytes)
	}

	swarmRes, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatal(err)
	}
	sStart, sEnd := strings.LastIndex(swarmRes.Text, "<script>"), strings.LastIndex(swarmRes.Text, "</script>")
	if sStart < 0 || sEnd <= sStart {
		t.Fatal("swarm-card.html missing script")
	}
	swarmJS := swarmRes.Text[sStart+len("<script>") : sEnd]

	harnessPrefix := `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
const runHostHarness = async (setupFn, bodyFn) => {
  const posted = [];
  const attrs = {};
  const cssProps = {};
  const listeners = {};
  const elAttrs = (el) => {
    el._attrs = {};
    el.setAttribute = (k, v) => { el._attrs[k] = String(v); if (k === "hidden") el.hidden = true; };
    el.getAttribute = (k) => (k in el._attrs ? el._attrs[k] : null);
    el.removeAttribute = (k) => { delete el._attrs[k]; if (k === "hidden") el.hidden = false; };
  };
  const mkEl = (id) => {
    const ls = {};
    let _html = "";
    const el = {
      id, value: "", textContent: id === "btn-board" ? "Open" : "", hidden: false, disabled: false, style: {},
      _openBoards: [], _folds: [], _views: [], _dynByAct: {},
      addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
      getBoundingClientRect: () => ({ height: globalThis.__mockAppHeight || 320 }),
      querySelector: (sel) => {
        if (id === "content") {
          const m = /^\[data-act="([^"]+)"\]$/.exec(sel);
          if (m) return el._dynByAct[m[1]] || (m[1] === "open-board" ? el._openBoards[0] : null) || null;
        }
        return null;
      },
      querySelectorAll: (sel) => {
        if (sel === '[data-act="open-board"]') {
          return el._openBoards.length ? el._openBoards : (elMap["open-board-inline"] ? [elMap["open-board-inline"]] : []);
        }
        if (sel === '[data-act="toggle-fold"]') return el._folds;
        if (sel === '[data-view]') return el._views;
        return [];
      },
      click: async () => { for (const f of (ls.click || [])) await f({ target: el }); },
    };
    elAttrs(el);
    Object.defineProperty(el, "innerHTML", {
      get: () => _html,
      set: (v) => {
        _html = String(v || "");
        if (id !== "content") return;
        el._openBoards = [];
        el._folds = [];
        el._views = [];
        el._dynByAct = {};
        for (const m of _html.matchAll(/<button\b([^>]*)>([\s\S]*?)<\/button>/gi)) {
          const rawAttrs = m[1] || "", inner = m[2].replace(/<[^>]+>/g, "");
          const actM = /data-act="([^"]+)"/.exec(rawAttrs);
          const viewM = /data-view="([^"]+)"/.exec(rawAttrs);
          const b = mkEl(actM ? ("dyn-" + actM[1]) : (viewM ? ("dyn-view-" + viewM[1]) : "dyn-btn"));
          b.textContent = inner;
          b.hidden = /\bhidden\b/i.test(rawAttrs);
          if (viewM) b.setAttribute("data-view", viewM[1]);
          if (actM) {
            b.setAttribute("data-act", actM[1]);
            if (actM[1] === "open-board") el._openBoards.push(b);
            else if (actM[1] === "toggle-fold") el._folds.push(b);
            else el._dynByAct[actM[1]] = b;
          }
          if (viewM) el._views.push(b);
        }
      },
    });
    return el;
  };
  const elMap = {
    content: mkEl("content"),
    "btn-board": mkEl("btn-board"),
    "btn-refresh": mkEl("btn-refresh"),
    "btn-attach": mkEl("btn-attach"),
    "action-note": mkEl("action-note"),
    "open-board-inline": mkEl("open-board-inline"),
    app: mkEl("app"),
  };
  globalThis.__mockAppHeight = 320;
  delete globalThis.openai;
  globalThis.window = globalThis;
  if (typeof globalThis.URL !== "function") {
    globalThis.URL = function(raw) {
      const s = String(raw || "");
      const hi = s.indexOf("#");
      const hash = hi >= 0 ? s.slice(hi) : "";
      const noHash = hi >= 0 ? s.slice(0, hi) : s;
      const qi = noHash.indexOf("?");
      const base = qi >= 0 ? noHash.slice(0, qi) : noHash;
      const map = new Map();
      if (qi >= 0) {
        for (const kv of noHash.slice(qi + 1).split("&")) {
          if (!kv) continue;
          const eq = kv.indexOf("=");
          const k = decodeURIComponent((eq >= 0 ? kv.slice(0, eq) : kv).replace(/\+/g, " "));
          const v = decodeURIComponent((eq >= 0 ? kv.slice(eq + 1) : "").replace(/\+/g, " "));
          map.set(k, v);
        }
      }
      this.searchParams = {
        get: (k) => (map.has(String(k)) ? map.get(String(k)) : null),
        set: (k, v) => { map.set(String(k), String(v)); },
        delete: (k) => { map.delete(String(k)); },
        toString: () => Array.from(map.entries()).map(([k, v]) => encodeURIComponent(k) + "=" + encodeURIComponent(v)).join("&"),
      };
      Object.defineProperty(this, "href", {
        get: () => {
          const qs = this.searchParams.toString();
          return base + (qs ? "?" + qs : "") + hash;
        },
      });
    };
  }
  globalThis.parent = { postMessage: (msg) => posted.push(msg) };
  globalThis.ResizeObserver = undefined;
  globalThis.setTimeout = () => 1;
  globalThis.clearTimeout = () => {};
  globalThis.setInterval = () => 1;
  globalThis.clearInterval = () => {};
  globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
  globalThis.document = {
    documentElement: {
      style: { setProperty: (k, v) => { cssProps[k] = v; } },
      setAttribute: (k, v) => { attrs[k] = String(v); },
      getAttribute: (k) => attrs[k] || null,
      clientWidth: 640,
      getBoundingClientRect: () => ({ height: globalThis.__mockAppHeight || 320 }),
    },
    body: { scrollHeight: 320 },
    head: { appendChild: () => {} },
    visibilityState: "visible",
    getElementById: (id) => elMap[id] || null,
    createElement: () => mkEl("dyn"),
  };
  globalThis.addEventListener = (ev, fn) => { (listeners[ev] = listeners[ev] || []).push(fn); };
  if (setupFn) setupFn({ posted, attrs, cssProps, listeners, elMap });
  ` + swarmJS + `
  const replyRPC = (method, resultOrFn) => {
    const req = posted.find((m) => m.method === method && m.id !== undefined);
    if (!req) return null;
    const res = typeof resultOrFn === "function" ? resultOrFn(req) : resultOrFn;
    (listeners.message || []).forEach((fn) => fn({ source: window.parent, data: { jsonrpc: "2.0", id: req.id, result: res } }));
    return req;
  };
  const replyAll = (handlerFn) => {
    for (const m of posted.slice()) {
      if (m.method && m.id !== undefined && !m._replied) {
        m._replied = true;
        const r = handlerFn(m);
        if (r !== undefined) {
          (listeners.message || []).forEach((fn) => fn({ source: window.parent, data: { jsonrpc: "2.0", id: m.id, result: r } }));
        }
      }
    }
  };
  const sendNotif = (method, params) => {
    (listeners.message || []).forEach((fn) => fn({ source: window.parent, data: { jsonrpc: "2.0", method, params } }));
  };
  await bodyFn({ posted, attrs, cssProps, listeners, elMap, replyRPC, replyAll, sendNotif });
};
`

	runGJSTestScript(t, harnessPrefix+`
const runPromise = (p) => {
  let done = false, err = null;
  p.then(() => { done = true; }, (e) => { err = e; done = true; });
  if (typeof imports !== "undefined" && imports.gi && imports.gi.GLib) {
    const ctx = imports.gi.GLib.MainContext.default();
    while (!done) ctx.iteration(true);
  }
  if (err) throw err;
};
runPromise((async () => {
  // 1. Cursor / non-Antigravity host: fullscreen fallback, safeAreaInsets, maxHeight clamping, stripped _meta, ui/message fallback.
  await runHostHarness(null, async ({ posted, attrs, cssProps, elMap, replyRPC, replyAll, sendNotif }) => {
    replyRPC("ui/initialize", {
      hostInfo: { name: "Cursor", version: "2.6.0" },
      hostCapabilities: { updateModelContext: {}, message: {}, openLinks: {} },
      hostContext: {
        theme: "dark",
        displayMode: "inline",
        availableDisplayModes: ["inline", "fullscreen"],
        containerDimensions: { maxHeight: 540 },
        safeAreaInsets: { top: 12, right: 8, bottom: 16, left: 4 },
      },
    });
    await Promise.resolve();
    assert(attrs["data-theme"] === "dark", "theme applied");
    assert(attrs["data-display-mode"] === "inline", "display mode inline");
    assert(cssProps["--sa-top"] === "12px" && cssProps["--sa-right"] === "8px" && cssProps["--sa-bottom"] === "16px" && cssProps["--sa-left"] === "4px", "safeAreaInsets CSS vars applied");
    assert(elMap["btn-board"].hidden === false && elMap["btn-board"].textContent === "Expand", "fullscreen fallback sets btn-board Expand");
    assert(elMap["btn-attach"].hidden === false, "attach button enabled when updateModelContext supported");
    assert(elMap["open-board-inline"].hidden === false && elMap["open-board-inline"].textContent === "Expand", "inline [data-act=open-board] shows Expand");

    // Size clamping to containerDimensions.maxHeight (540 < 800).
    posted.length = 0;
    globalThis.__mockAppHeight = 950;
    sendNotif("ui/notifications/host-context-changed", { containerDimensions: { maxHeight: 540 } });
    const sz = posted.find((m) => m.method === "ui/notifications/size-changed");
    assert(sz && sz.params.height === 540, "height clamped to containerDimensions.maxHeight=540, got " + (sz && sz.params.height));

    // Default maxHeight=800 when containerDimensions.maxHeight omitted.
    posted.length = 0;
    globalThis.__mockAppHeight = 950;
    sendNotif("ui/notifications/host-context-changed", { containerDimensions: {} });
    const szDef = posted.find((m) => m.method === "ui/notifications/size-changed");
    assert(szDef && szDef.params.height === 800, "default clamp 800, got " + (szDef && szDef.params.height));

    // Clicking btn-board sends ui/request-display-mode fullscreen (NEVER com.google.antigravity/toggle-aux-pane).
    posted.length = 0;
    const pOpen = elMap["btn-board"].click();
    replyAll((m) => m.method === "ui/request-display-mode" ? { mode: m.params.mode } : undefined);
    await pOpen;
    assert(!posted.some((m) => m.method === "com.google.antigravity/toggle-aux-pane"), "Cursor host must never invoke toggle-aux-pane");
    assert(posted.some((m) => m.method === "ui/request-display-mode" && m.params.mode === "fullscreen"), "sent ui/request-display-mode fullscreen");
    assert(attrs["data-display-mode"] === "fullscreen" && elMap["btn-board"].textContent === "Collapse", "entered fullscreen Collapse");

    // Local re-renders (data-view TD/LR) replace content.innerHTML with fresh Open HTML;
    // sr() must re-apply su() so dynamic [data-act="open-board"] retains Collapse/Expand and does not revert to Open.
    sendNotif("ui/notifications/tool-result", {
      structuredContent: {
        swarm: {
          swarm_id: "swm-rerender-1", title: "Cursor Re-render Swarm", status: "active",
          task_order: ["t1"], tasks: { t1: { name: "t1", status: "active", assignee: "w1" } },
          members: { w1: { name: "w1", role: "worker", model_label: "GPT-5" } },
        },
        ready_tasks: [],
      },
    });
    assert(elMap.content._openBoards.length === 1 && elMap.content._openBoards[0].textContent === "Collapse" && elMap.content._openBoards[0].hidden === false, "tool-result preserves fullscreen Collapse on rendered open-board");
    const lrBtn = elMap.content._views.find((v) => v.getAttribute("data-view") === "LR");
    assert(Boolean(lrBtn), "expected LR view toggle button when graphOpen=true");
    await lrBtn.click();
    assert(elMap.content._openBoards.length === 1 && elMap.content._openBoards[0].textContent === "Collapse" && elMap.content._openBoards[0].hidden === false, "data-view LR re-render preserves Collapse");
    assert(!elMap.content._folds.length && elMap.content.innerHTML.includes('id="graph-viewport"'), "orientation changes keep the graph visible");

    // Stripped Antigravity _meta on non-Antigravity ui/update-model-context.
    posted.length = 0;
    const pAtt = elMap["btn-attach"].click();
    replyAll((m) => m.method === "ui/update-model-context" ? {} : undefined);
    await pAtt;
    const upd = posted.find((m) => m.method === "ui/update-model-context");
    assert(upd && upd.params.content[0].text.includes("swm-rerender-1") && !upd.params.content[0]._meta, "stripped _meta on non-Antigravity ui/update-model-context");
  });

  // 2. Host with only message + openLinks (no aux, no fullscreen/pip, no updateModelContext):
  // blocks sidecar: URIs on non-Antigravity hosts, allows https dashboard_url via ui/open-link.
  await runHostHarness(null, async ({ posted, elMap, replyRPC, replyAll, sendNotif }) => {
    replyRPC("ui/initialize", {
      hostInfo: { name: "Cursor-LinkOnly" },
      hostCapabilities: { message: {}, openLinks: {} },
      hostContext: { availableDisplayModes: ["inline"] },
    });
    await Promise.resolve();
    assert(elMap["btn-board"].hidden === false && elMap["btn-board"].textContent === "Open", "openLinks keeps btn-board visible");
    assert(elMap["btn-board"].getAttribute("aria-label") === "Open Nectere graph", "host uses the swarm graph label");
    assert(elMap["btn-attach"].hidden === false, "attach button enabled via message capability");

    // Without an external dashboard_url, fallback URL is sidecar://... which MUST be blocked on non-Antigravity hosts.
    posted.length = 0;
    await elMap["btn-board"].click();
    assert(!posted.some((m) => m.method === "ui/open-link"), "non-Antigravity host must block ui/open-link for sidecar: URI");
    assert(elMap["action-note"].textContent === "Link unavailable", "blocked sidecar: URI sets Link unavailable note");

    // With an http(s) dashboard_url in tool-result, ui/open-link succeeds.
    sendNotif("ui/notifications/tool-result", {
      structuredContent: {
        dashboard_url: "https://nectere.local/board",
        swarm: { swarm_id: "swm-link-1", title: "Link Swarm", status: "active", task_order: [], tasks: {}, members: {} },
        ready_tasks: [],
      },
    });
    posted.length = 0;
    const pBoard = elMap["btn-board"].click();
    replyRPC("tools/call", {isError:true});
    await Promise.resolve();
    replyAll((m) => m.method === "ui/open-link" ? {} : undefined);
    await pBoard;
    assert(posted.some((m) => m.method === "ui/open-link" && m.params.url === "https://nectere.local/board"), "fallback to ui/open-link for https dashboard_url");

    posted.length = 0;
    const pMsg = elMap["btn-attach"].click();
    replyAll((m) => m.method === "ui/message" ? {} : undefined);
    await pMsg;
    const msgReq = posted.find((m) => m.method === "ui/message");
    assert(msgReq && msgReq.params.role === "user" && msgReq.params.content[0].text.includes("swm-link-1"), "fallback to ui/message");

    sendNotif("ui/notifications/tool-result", {
      structuredContent: {swarm: {swarm_id:"swm-link-2", status:"completed", tasks:{}}},
      _meta: {dashboard_url:"http://127.0.0.1:9000/?swarm=swm-link-2"}
    });
    posted.length = 0;
    const pGraph = elMap["btn-board"].click();
    const request = replyRPC("tools/call", {_meta:{dashboard_url:"http://127.0.0.1:9000/dashboard/open/example"}});
    assert(request && request.params.name === "nex_dashboard_link" && request.params.arguments.swarm_id === "swm-link-2", "Open requests the current graph through the host");
    await Promise.resolve();
    const link = replyRPC("ui/open-link", {});
    assert(link && link.params.url.endsWith("/dashboard/open/example"), "Open uses the link returned by the host");
    await pGraph;
  });

  // 3. Minimal host (no aux, no fullscreen/pip, no openLinks): hides btnBoard and keeps it hidden across local re-renders.
  await runHostHarness(null, async ({ elMap, replyRPC, sendNotif }) => {
    replyRPC("ui/initialize", {
      hostInfo: { name: "MinimalHost" },
      hostCapabilities: {},
      hostContext: {},
    });
    await Promise.resolve();
    assert(elMap["btn-board"].hidden === true && elMap["open-board-inline"].hidden === true, "minimal host hides board buttons");
    sendNotif("ui/notifications/tool-result", {
      structuredContent: {
        swarm: {
          swarm_id: "swm-min-1", title: "Minimal Re-render Swarm", status: "active",
          task_order: ["t1"], tasks: { t1: { name: "t1", status: "active", assignee: "w1" } },
          members: { w1: { name: "w1", role: "worker", model_label: "GPT-5" } },
        },
        ready_tasks: [],
      },
    });
    assert(elMap.content._openBoards.length === 1 && elMap.content._openBoards[0].hidden === true && elMap.content._openBoards[0].getAttribute("hidden") !== null, "minimal host hides dynamic open-board after tool-result");
    assert(elMap.content.innerHTML.includes('id="graph-viewport"'), "minimal host displays plan without external navigation");
  });

  // 4. Antigravity host keeps toggle-aux-pane & _meta["com.google.antigravity/ui"].
  await runHostHarness(null, async ({ posted, elMap, replyRPC, replyAll }) => {
    replyRPC("ui/initialize", {
      hostInfo: { name: "Antigravity" },
      hostCapabilities: { updateModelContext: {}, experimental: { "com.google.antigravity/toggle-aux-pane": {} } },
      hostContext: {},
    });
    await Promise.resolve();
    assert(elMap["btn-board"].hidden === false && elMap["btn-board"].textContent === "Open", "Antigravity keeps Open");
    posted.length = 0;
    const pAux = elMap["btn-board"].click();
    replyAll((m) => m.method === "com.google.antigravity/toggle-aux-pane" ? {} : undefined);
    await pAux;
    assert(posted.some((m) => m.method === "com.google.antigravity/toggle-aux-pane"), "Antigravity calls toggle-aux-pane");
    posted.length = 0;
    const pAtt = elMap["btn-attach"].click();
    replyAll((m) => m.method === "ui/update-model-context" ? {} : undefined);
    await pAtt;
    const upd = posted.find((m) => m.method === "ui/update-model-context");
    assert(upd && upd.params.content[0]._meta && upd.params.content[0]._meta["com.google.antigravity/ui"].label === "Nectere Swarm", "Antigravity preserves _meta");
  });

  // 5. ChatGPT window.openai dual-bridge adapter.
  const oaCalls = [];
  await runHostHarness(() => {
    globalThis.__mockAppHeight = 700;
    globalThis.openai = {
      theme: "dark",
      displayMode: "inline",
      maxHeight: 620,
      safeArea: { insets: { top: 6, right: 0, bottom: 10, left: 0 } },
      toolInput: { swarm_id: "swm-oa-1" },
      toolOutput: {
        swarm: {
          swarm_id: "swm-oa-1", title: "OpenAI Bridge Swarm", status: "active",
          task_order: ["t1"], tasks: { t1: { name: "t1", status: "active", assignee: "w1" } },
          members: { w1: { name: "w1", role: "worker", model_label: "GPT-5" } },
        },
        ready_tasks: [],
      },
      callTool: async (name, args) => { oaCalls.push({ op: "callTool", name, args }); return { structuredContent: { swarm: { swarm_id: "swm-oa-1", title: "Refreshed", status: "completed", task_order: [], tasks: {}, members: {} } } }; },
      sendFollowUpMessage: async (p) => { oaCalls.push({ op: "sendFollowUp", p }); },
      requestDisplayMode: async (p) => { oaCalls.push({ op: "displayMode", p }); return { mode: p.mode }; },
      notifyIntrinsicHeight: (h) => { oaCalls.push({ op: "height", h }); },
    };
  }, async ({ posted, attrs, cssProps, elMap, replyRPC }) => {
    await Promise.resolve();
    assert(posted.filter(m => m.method === "ui/initialize").length === 1, "Codex must initialize even with window.openai");
    assert(!posted.some(m => m.method === "ui/notifications/initialized"), "must wait for host response");
    replyRPC("ui/initialize", {hostInfo:{name:"Codex"},hostCapabilities:{openLinks:{}}});
    await Promise.resolve();
    assert(posted.filter(m => m.method === "ui/notifications/initialized").length === 1, "Codex sandbox waits for initialized");
    assert(attrs["data-theme"] === "dark" && cssProps["--sa-top"] === "6px", "window.openai applied theme and safeArea");
    assert(elMap.content.innerHTML.includes("OpenAI Bridge Swarm"), "window.openai hydrated toolOutput immediately");
    assert(oaCalls.some((c) => c.op === "height" && c.h === 620), "notifyIntrinsicHeight clamped to maxHeight=620");
    await elMap["btn-refresh"].click();
    assert(oaCalls.some((c) => c.op === "callTool" && c.name === "nex_swarm_status"), "refresh routed to window.openai.callTool");
    await elMap["btn-attach"].click();
    assert(oaCalls.some((c) => c.op === "sendFollowUp" && c.p.prompt.includes("Refreshed") && c.p.prompt.includes("swm-oa-1")), "attachContext routed to sendFollowUpMessage");
    await elMap["btn-board"].click();
    assert(oaCalls.some((c) => c.op === "displayMode" && c.p.mode === "fullscreen") && attrs["data-display-mode"] === "fullscreen", "openBoard routed to requestDisplayMode");
  });

  // A globals update after negotiation must not turn an attach into a new chat turn.
  let followUps = 0;
  await runHostHarness(() => {
    globalThis.openai = { theme: "light", sendFollowUpMessage: async () => { followUps++; } };
  }, async ({ posted, listeners, elMap, replyRPC }) => {
    replyRPC("ui/initialize", { hostCapabilities: { updateModelContext: {} }, hostContext: { availableDisplayModes: ["inline", "pip"] } });
    await Promise.resolve();
    for (const fn of listeners["openai:set_globals"]) fn({});
    const attaching = elMap["btn-attach"].click();
    assert(posted.some(m => m.method === "ui/update-model-context"), "late globals must preserve context attachment");
    replyRPC("ui/update-model-context", {});
    await attaching;
    assert(followUps === 0, "attach must not send a new message");
    assert(elMap["btn-board"].textContent === "Expand", "late globals must preserve host display modes");
  });

  // 6. Claude / OpenCode pip display mode fallback (availableDisplayModes includes "pip" without "fullscreen").
  await runHostHarness(null, async ({ posted, attrs, elMap, replyRPC, replyAll, sendNotif }) => {
    replyRPC("ui/initialize", {
      hostInfo: { name: "Claude", version: "1.0" },
      hostCapabilities: { openLinks: {} },
      hostContext: {
        theme: "light",
        displayMode: "inline",
        availableDisplayModes: ["inline", "pip"],
      },
    });
    await Promise.resolve();
    assert(elMap["btn-board"].hidden === false && elMap["btn-board"].textContent === "Expand", "pip fallback sets btn-board Expand");
    assert(elMap["btn-board"].getAttribute("aria-label") === "Expand card to pip", "pip aria-label Expand card to pip");

    posted.length = 0;
    const pPip = elMap["btn-board"].click();
    replyAll((m) => m.method === "ui/request-display-mode" ? { mode: m.params.mode } : undefined);
    await pPip;
    assert(!posted.some((m) => m.method === "com.google.antigravity/toggle-aux-pane"), "pip host must never invoke toggle-aux-pane");
    assert(posted.some((m) => m.method === "ui/request-display-mode" && m.params.mode === "pip"), "sent ui/request-display-mode pip");
    assert(attrs["data-display-mode"] === "pip" && elMap["btn-board"].textContent === "Collapse", "entered pip Collapse");
    assert(elMap["btn-board"].getAttribute("aria-label") === "Exit pip", "pip aria-label Exit pip");

    sendNotif("ui/notifications/tool-result", {
      structuredContent: {
        swarm: {
          swarm_id: "swm-pip-1", title: "PiP Swarm", status: "active",
          task_order: ["t1"], tasks: { t1: { name: "t1", status: "active", assignee: "w1" } },
          members: { w1: { name: "w1", role: "worker", model_label: "Claude" } },
        },
        ready_tasks: [],
      },
    });
    assert(elMap.content._openBoards.length === 1 && elMap.content._openBoards[0].textContent === "Collapse", "tool-result preserves pip Collapse on rendered open-board");

    posted.length = 0;
    const pInline = elMap["btn-board"].click();
    replyAll((m) => m.method === "ui/request-display-mode" ? { mode: m.params.mode } : undefined);
    await pInline;
    assert(posted.some((m) => m.method === "ui/request-display-mode" && m.params.mode === "inline"), "toggled pip back to inline");
    assert(attrs["data-display-mode"] === "inline" && elMap["btn-board"].textContent === "Expand", "returned to inline Expand");
  });

  // 7. Non-Antigravity window.openai openExternal guard blocks sidecar: URIs and allows https URLs.
  const extCalls = [];
  await runHostHarness(() => {
    globalThis.openai = {
      theme: "light",
      displayMode: "inline",
      toolOutput: {
        swarm: { swarm_id: "swm-ext-1", title: "OpenExternal Guard", status: "active", task_order: [], tasks: {}, members: {} },
        ready_tasks: [],
      },
      openExternal: async (p) => { extCalls.push(p); },
    };
  }, async ({ elMap }) => {
    await Promise.resolve();
    await elMap["btn-board"].click();
    assert(extCalls.length === 0, "openExternal must block sidecar: URI on non-Antigravity host");
    assert(elMap["action-note"].textContent === "Link unavailable", "openExternal sidecar: block sets Link unavailable note");

    globalThis.openai.toolOutput = {
      dashboard_url: "https://nectere.local/ext-board",
      swarm: { swarm_id: "swm-ext-1", title: "OpenExternal Guard", status: "active", task_order: [], tasks: {}, members: {} },
      ready_tasks: [],
    };
    globalThis.openai.openExternal = async (p) => { extCalls.push(p); };
    // Trigger syncOA via openai:set_globals listener
    await elMap["btn-board"].click();
    assert(extCalls.length === 0, "still blocked before set_globals updates toolOutput");
  });
  const extCalls2 = [];
  await runHostHarness(() => {
    globalThis.openai = {
      theme: "light",
      displayMode: "inline",
      toolOutput: {
        dashboard_url: "https://nectere.local/ext-board",
        swarm: { swarm_id: "swm-ext-2", title: "OpenExternal HTTPS", status: "active", task_order: [], tasks: {}, members: {} },
        ready_tasks: [],
      },
      openExternal: async (p) => { extCalls2.push(p); },
    };
  }, async ({ elMap }) => {
    await Promise.resolve();
    await elMap["btn-board"].click();
    assert(extCalls2.length === 1 && extCalls2[0].href === "https://nectere.local/ext-board", "openExternal allows https dashboard_url");
  });
})());
`)
}

func TestMCPApp_ScaleParityAndSupersededTeardown(t *testing.T) {
	for _, uri := range []string{MCPAppSwarmCardURI, MCPAppProofCardURI, MCPAppMeshCardURI} {
		res, err := ReadMCPAppResource(uri)
		if err != nil {
			t.Fatalf("ReadMCPAppResource(%s): %v", uri, err)
		}
		if len(res.Text) > MCPAppMaxHTMLBytes {
			t.Fatalf("%s exceeds %d bytes (%d)", uri, MCPAppMaxHTMLBytes, len(res.Text))
		}
	}

	swarmRes, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(swarm): %v", err)
	}
	swarmHTML := swarmRes.Text
	for _, want := range []string{
		"GYRO_MAX_ACTIVE=8",
		"GYRO_MAX_DPR=1.5",
		"LAYOUT_MAX_PER_ROW=6",
		"IntersectionObserver",
		"gyroPlateCache",
		"gyroDotCache",
		"after_seq",
		"status_digest",
		`html[data-pb="1"]`,
		"BroadcastChannel",
		`closest?.("[data-step-key]")`,
	} {
		if !strings.Contains(swarmHTML, want) {
			t.Fatalf("swarm-card missing %q", want)
		}
	}
	if strings.Contains(swarmHTML, `querySelectorAll("[data-step-key]").forEach((b)=>b.addEventListener`) {
		t.Fatalf("swarm-card must use delegated step-bar click listener instead of per-element listeners")
	}
	if strings.Contains(swarmHTML, "backdrop-filter") {
		t.Fatalf("swarm-card must not contain backdrop-filter")
	}

	proofRes, err := ReadMCPAppResource(MCPAppProofCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(proof): %v", err)
	}
	proofHTML := proofRes.Text
	for _, want := range []string{"PROOF_SEC_CAP = 30", "VER_SEGS_CAP = 48", "data-proof-more"} {
		if !strings.Contains(proofHTML, want) {
			t.Fatalf("proof-card missing %q", want)
		}
	}

	meshRes, err := ReadMCPAppResource(MCPAppMeshCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(mesh): %v", err)
	}
	meshHTML := meshRes.Text
	if !strings.Contains(meshHTML, "visibilitychange") {
		t.Fatalf("mesh-card missing visibilitychange polling pause")
	}

	gjsPath, err := exec.LookPath("gjs")
	if err != nil {
		t.Skip("gjs not installed; skipping MCP card scale parity JS runtime test")
	}
	sStart := strings.Index(swarmHTML, "<script>")
	sEnd := strings.LastIndex(swarmHTML, "</script>")
	if sStart < 0 || sEnd <= sStart {
		t.Fatalf("swarm-card missing <script> block")
	}
	swarmScript := swarmHTML[sStart+len("<script>") : sEnd]
	script := `
const assert = (cond, msg) => { if (!cond) throw new Error("ASSERTION FAILED: " + msg); };
const bcPeers = [];
globalThis.BroadcastChannel = class {
  constructor(name) { this.name = name; this.onmessage = null; bcPeers.push(this); }
  postMessage(data) { for (const p of bcPeers) if (p !== this && p.name === this.name && p.onmessage) p.onmessage({ data }); }
  close() {}
};
const createdCanvases = [];
const noop = () => {};
const mkCtx = () => ({
  setTransform: noop, clearRect: noop, beginPath: noop, moveTo: noop, lineTo: noop,
  closePath: noop, arc: noop, rect: noop, roundRect: noop, fill: noop, stroke: noop,
  save: noop, restore: noop, drawImage: noop,
  createRadialGradient: () => ({ addColorStop: noop }),
  createLinearGradient: () => ({ addColorStop: noop }),
});
const elMap = {};
const mkEl = (id, tag) => {
  const attrs = {}, listeners = {};
  const tUpper = (tag || "DIV").toUpperCase();
  const el = {
    id, tagName: tUpper, style: { setProperty() {}, removeProperty() {} },
    className: "", textContent: "", innerHTML: "", children: [], width: 0, height: 0, isConnected: true,
    classList: { _s: new Set(), add(c) { this._s.add(c); }, remove(c) { this._s.delete(c); }, toggle(c, b) { b ? this._s.add(c) : this._s.delete(c); }, contains(c) { return this._s.has(c); } },
    setAttribute(k, v) { attrs[k] = String(v); }, getAttribute(k) { return attrs[k] ?? null; }, removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    _listeners: listeners,
    appendChild(c) { el.children.push(c); return c; }, append(...cs) { el.children.push(...cs); },
    querySelector() { return null; }, querySelectorAll() { return []; },
    getBoundingClientRect() { return { width: 640, height: 320 }; },
    get firstChild() { return el.children[0] || (el.innerHTML ? {} : null); },
  };
  if (tUpper === "CANVAS") {
    el.getContext = () => mkCtx();
    createdCanvases.push(el);
  }
  if (id) elMap[id] = el;
  return el;
};
mkEl("app"); mkEl("content"); mkEl("action-note"); mkEl("graph-viewport");
let msgHandler = null;
globalThis.document = {
  hidden: false, visibilityState: "visible",
  documentElement: mkEl("html", "html"), body: mkEl("body", "body"), head: mkEl("head", "head"),
  getElementById: (id) => elMap[id] || null,
  createElement: (t) => mkEl("", t), createElementNS: (_ns, t) => mkEl("", t),
  addEventListener() {},
};
globalThis.window = globalThis;
globalThis.parent = { postMessage() {} };
globalThis.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
globalThis.setTimeout = () => 1; globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1; globalThis.clearInterval = () => {};
globalThis.requestAnimationFrame = () => 1; globalThis.cancelAnimationFrame = () => {};
` + swarmScript + `
const C = window.__nectereCard;
assert(C.GYRO_MAX_ACTIVE === 8, "GYRO_MAX_ACTIVE must be 8");
assert(C.GYRO_MAX_DPR === 1.5, "GYRO_MAX_DPR must be 1.5");
assert(C.LAYOUT_MAX_PER_ROW === 6, "LAYOUT_MAX_PER_ROW must be 6");
assert(C.MAX_CARD_NODES === 64 && C.MAX_CARD_EDGES === 128, "node/edge caps 64/128");
const wideNodes = Array.from({ length: 14 }, (_, i) => ({ key: "t:" + i }));
const lay = C.layoutGraph(wideNodes, [], "TD", 620);
const ys = new Set(Array.from(lay.pos.values()).map((p) => p.y));
assert(ys.size >= 3, "14 nodes in one layer must wrap into >=3 rows at maxPerRow=6, got " + ys.size);
assert((elMap.content._listeners.click || []).length === 1, "contentEl must have 1 delegated click listener");

// Verify gyro canvases zero on loading, isError&&!norm, and !norm.
const emitResult = (params) => msgHandler({ source: window.parent, data: { jsonrpc: "2.0", method: "ui/notifications/tool-result", params } });
const physicsSwarm = {
  _meta: { card_gen: 1, latest_card_gen: 1, ui_prefs: { model_icon_pack: "physics" } },
  structuredContent: {
    swarm: {
      swarm_id: "swm-zero-1", title: "Zero Test", status: "active",
      task_order: ["t1"], tasks: { t1: { name: "t1", status: "active", assignee: "w1" } },
      members: { w1: { name: "w1", role: "worker", model_label: "Titanium" } },
    },
    ready_tasks: []
  }
};
emitResult(physicsSwarm);
assert(createdCanvases.some((c) => c.width > 0 && c.height > 0), "expected active gyro canvas");
emitResult({ isError: true, content: [{ type: "text", text: "boom" }] });
assert(createdCanvases.every((c) => c.width === 0 && c.height === 0), "isError && !norm must zero all canvases");

emitResult(physicsSwarm);
assert(createdCanvases.some((c) => c.width > 0), "expected gyro canvas re-created");
emitResult({ content: [{ type: "text", text: "plain text only" }] });
assert(createdCanvases.every((c) => c.width === 0 && c.height === 0), "!norm must zero all canvases");

// Verify loading clears canvases when triggered (before tr is set, i.e., fresh mount).
msgHandler({ source: window.parent, data: { jsonrpc: "2.0", method: "ui/resource-teardown", id: 99 } });
msgHandler({ source: window.parent, data: { jsonrpc: "2.0", method: "ui/notifications/tool-input", params: { arguments: { swarm_id: "swm-zero-1" } } } });
assert(createdCanvases.every((c) => c.width === 0 && c.height === 0), "loading path must leave canvases zeroed");

// Verify delegated step-key click selects task:t1 via closest().
emitResult(physicsSwarm);
const stepBtn = { getAttribute: (k) => (k === "data-step-key" ? "task:t1" : null), closest: (s) => (s === "[data-step-key]" ? stepBtn : null) };
elMap.content._listeners.click[0]({ target: stepBtn });
assert(elMap.content.innerHTML.includes("t1") && elMap.content.innerHTML.includes("inspector"), "delegated click must select task and render inspector");
`
	tmp := filepath.Join(t.TempDir(), "scale_parity.js")
	if err := os.WriteFile(tmp, []byte(script), 0o600); err != nil {
		t.Fatalf("write script: %v", err)
	}
	out, err := exec.Command(gjsPath, tmp).CombinedOutput()
	if err != nil {
		t.Fatalf("gjs scale parity test failed: %v\n%s", err, string(out))
	}
}
