package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestToolDefinitions_EagerAlwaysLoadAndMCPApps(t *testing.T) {
	defs := ToolDefinitions()
	if len(defs) != 27 {
		t.Fatalf("expected 27 tools, got %d", len(defs))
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
				"witnesses:",
				"Open Accords",
				"Attention",
				"progressbar",
				`viewMode = "TD"`,
				"Graph TD",
				"Graph LR",
				"applyGraphHighlights",
				"hexPoints",
				"wit-pip",
				"ui_prefs",
				"model_icon_pack",
				"node-model-pill",
				"node-model-bg",
				"node-model-text",
				"data-model-tone",
				"toggle-icon-pack",
				"ELEMENT_MODEL_MAP",
				"resolveModelBadge",
				"Nerd #7",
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
			},
		},
	}

	fontSizeRe := regexp.MustCompile(`font-size\s*:\s*([0-9]+(?:\.[0-9]+)?)px`)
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
		`data-act="toggle-icon-pack"`,
		"8.1,3.2 15.9,3.2 20.8,8.1",
		"5.8,1.1 27.9,1.1 23.2,20.9 1.1,20.9",
		"5.5,1.1 26.9,1.1 22.5,20.9 1.1,20.9",
		"17.1",
		"6.9",
		"Nerd #7",
	}
	for _, tok := range requiredTokens {
		if !strings.Contains(res.Text, tok) {
			t.Errorf("swarm-card.html missing element/physics/prefs token %q", tok)
		}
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
}
