package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestToolDefinitions_EagerAlwaysLoadAndMCPApps(t *testing.T) {
	defs := ToolDefinitions()
	if len(defs) != 29 {
		t.Fatalf("expected 29 tools, got %d", len(defs))
	}

	wantEager := map[string]bool{
		"nex_swarm_status": true,
		"nex_wait":         true,
		"nex_work_report":  true,
		"nex_board_read":   true,
	}
	wantUI := map[string]string{
		"nex_swarm_init":       MCPAppSwarmCardURI,
		"nex_swarm_status":     MCPAppSwarmCardURI,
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

	if len(gotUI) != len(wantUI) {
		t.Fatalf("expected %d UI-attached tools, got %d (%v)", len(wantUI), len(gotUI), gotUI)
	}
	for name, wantURI := range wantUI {
		if gotUI[name] != wantURI {
			t.Fatalf("tool %s _meta.ui.resourceUri = %q, want %q", name, gotUI[name], wantURI)
		}
	}
}

func TestMCPAppResources_ListReadAndContentContracts(t *testing.T) {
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
	uiMap, ok := meta["ui"].(map[string]any)
	if !ok {
		t.Fatalf("resource %s missing _meta.ui: %+v", uri, meta)
	}
	pb, ok := uiMap["prefersBorder"].(bool)
	if !ok || !pb {
		t.Fatalf("resource %s _meta.ui.prefersBorder = %v, want true", uri, uiMap["prefersBorder"])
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
	want1 := UIPrefs{ModelIconPack: ModelIconPackElements, GraphOrientation: GraphOrientationLR, ProgressStyle: ProgressStylePulse}
	assertMetaPrefs(res1, want1)
	if sc, ok := res1.StructuredContent.(map[string]any); !ok || sc["ui_prefs"] != want1 {
		t.Fatalf("nex_swarm_status ui_prefs = %#v, want %#v", res1.StructuredContent, want1)
	}

	// 2. nex_federation_peers keeps concrete swarm.FederationPeersSnapshot and merges mesh_placement_policy.
	res2 := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{
		"set_ui_prefs": map[string]any{"mesh_placement_policy": "mesh_only"},
	})
	want2 := UIPrefs{ModelIconPack: ModelIconPackElements, MeshPlacementPolicy: MeshPlacementMeshOnly, GraphOrientation: GraphOrientationLR, ProgressStyle: ProgressStylePulse}
	assertMetaPrefs(res2, want2)
	if snapSC, ok := res2.StructuredContent.(swarm.FederationPeersSnapshot); !ok || !snapSC.Configured || snapSC.Count != 1 {
		t.Fatalf("nex_federation_peers StructuredContent = %T (%+v), want swarm.FederationPeersSnapshot", res2.StructuredContent, res2.StructuredContent)
	}

	// 3. nex_proof_export keeps concrete *swarm.ProofExportBundle and merges model_icon_pack.
	res3 := h.Exec.Execute(context.Background(), "nex_proof_export", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"model_icon_pack": "text"},
	})
	want3 := UIPrefs{ModelIconPack: ModelIconPackText, MeshPlacementPolicy: MeshPlacementMeshOnly, GraphOrientation: GraphOrientationLR, ProgressStyle: ProgressStylePulse}
	assertMetaPrefs(res3, want3)
	if bundleSC, ok := res3.StructuredContent.(*swarm.ProofExportBundle); !ok || bundleSC == nil || bundleSC.SwarmID != sid {
		t.Fatalf("nex_proof_export StructuredContent = %T (%+v), want *swarm.ProofExportBundle", res3.StructuredContent, res3.StructuredContent)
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
          members: { w1: { name: "w1", role: "worker", model_label: "Gemini 4 Hydrogen (XHigh)" } },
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
