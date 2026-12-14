package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestUIPrefsMeshPlacement_NormalizeValidationAndEnvFallback(t *testing.T) {
	for _, valid := range []string{
		"",
		"   ",
		MeshPlacementAutoResource,
		" AUTO_RESOURCE ",
		MeshPlacementPreferMesh,
		"Prefer_Mesh",
		MeshPlacementLocalOnly,
		"LOCAL_ONLY",
		MeshPlacementMeshOnly,
		" mesh_only ",
	} {
		if !IsValidMeshPlacementPolicy(valid) {
			t.Fatalf("expected IsValidMeshPlacementPolicy(%q) = true", valid)
		}
	}
	for _, bad := range []string{"auto", "local", "mesh", "remote_only", "bogus"} {
		if IsValidMeshPlacementPolicy(bad) {
			t.Fatalf("expected IsValidMeshPlacementPolicy(%q) = false", bad)
		}
	}

	for _, tc := range []struct{ in, want string }{
		{"", ""},
		{"   ", ""},
		{"unknown", ""},
		{"AUTO_RESOURCE", MeshPlacementAutoResource},
		{" prefer_mesh ", MeshPlacementPreferMesh},
		{"LOCAL_ONLY", MeshPlacementLocalOnly},
		{"Mesh_Only", MeshPlacementMeshOnly},
	} {
		if got := NormalizeMeshPlacementPolicy(tc.in); got != tc.want {
			t.Fatalf("NormalizeMeshPlacementPolicy(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	for _, tc := range []struct {
		env     string
		want    string
		wantEff string
	}{
		{"", "", MeshPlacementAutoResource},
		{"prefer_mesh", MeshPlacementPreferMesh, MeshPlacementPreferMesh},
		{" LOCAL_ONLY ", MeshPlacementLocalOnly, MeshPlacementLocalOnly},
		{"mesh_only", MeshPlacementMeshOnly, MeshPlacementMeshOnly},
		{"auto_resource", MeshPlacementAutoResource, MeshPlacementAutoResource},
		{"invalid-policy", "", MeshPlacementAutoResource},
	} {
		t.Setenv(EnvMeshPlacementPolicy, tc.env)
		got := LoadUIPrefs("")
		if got.MeshPlacementPolicy != tc.want {
			t.Fatalf("LoadUIPrefs(\"\") env=%q policy=%q, want %q", tc.env, got.MeshPlacementPolicy, tc.want)
		}
		if eff := got.EffectiveMeshPlacementPolicy(); eff != tc.wantEff {
			t.Fatalf("EffectiveMeshPlacementPolicy() env=%q = %q, want %q", tc.env, eff, tc.wantEff)
		}
	}
}

func TestUIPrefsMeshPlacement_SaveLoadJSONAndFallback(t *testing.T) {
	dir := t.TempDir()
	prefsPath := filepath.Join(dir, "ui_prefs.json")

	// Empty policy omits mesh_placement_policy in JSON and falls back to env when set.
	t.Setenv(EnvMeshPlacementPolicy, MeshPlacementPreferMesh)
	if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackPhysics}); err != nil {
		t.Fatalf("SaveUIPrefs without policy: %v", err)
	}
	raw, err := os.ReadFile(prefsPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "mesh_placement_policy") {
		t.Fatalf("expected empty mesh_placement_policy omitted via omitempty, got %s", raw)
	}
	if got := LoadUIPrefs(dir); got.MeshPlacementPolicy != MeshPlacementPreferMesh || got.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("LoadUIPrefs with unset disk policy and env fallback = %+v", got)
	}

	// Explicit disk policy overrides env fallback and persists atomically with mode 0600.
	for _, tc := range []struct{ in, want string }{
		{"auto_resource", MeshPlacementAutoResource},
		{" LOCAL_ONLY ", MeshPlacementLocalOnly},
		{"mesh_only", MeshPlacementMeshOnly},
		{"prefer_mesh", MeshPlacementPreferMesh},
	} {
		if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackText, MeshPlacementPolicy: tc.in}); err != nil {
			t.Fatalf("SaveUIPrefs(%q): %v", tc.in, err)
		}
		if info, statErr := os.Stat(prefsPath); statErr != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("ui_prefs.json stat err=%v mode=%v, want 0600", statErr, info)
		}
		got := LoadUIPrefs(dir)
		if got.MeshPlacementPolicy != tc.want || got.ModelIconPack != ModelIconPackText {
			t.Fatalf("LoadUIPrefs(%q) = %+v, want policy=%q pack=%q", tc.in, got, tc.want, ModelIconPackText)
		}
		var rawMap map[string]any
		b, readErr := os.ReadFile(prefsPath)
		if readErr != nil || json.Unmarshal(b, &rawMap) != nil {
			t.Fatalf("unmarshal saved ui_prefs.json failed: err=%v body=%s", readErr, b)
		}
		if rawMap["mesh_placement_policy"] != tc.want {
			t.Fatalf("saved json mesh_placement_policy = %v, want %q", rawMap["mesh_placement_policy"], tc.want)
		}
	}

	// Partial JSON with only mesh_placement_policy preserves policy and defaults ModelIconPack.
	t.Setenv(EnvModelIcons, "")
	t.Setenv(EnvMeshPlacementPolicy, "")
	if err := os.WriteFile(prefsPath, []byte(`{"mesh_placement_policy":"local_only"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	gotPartial := LoadUIPrefs(dir)
	if gotPartial.ModelIconPack != ModelIconPackElements || gotPartial.MeshPlacementPolicy != MeshPlacementLocalOnly {
		t.Fatalf("LoadUIPrefs partial = %+v, want pack=elements policy=local_only", gotPartial)
	}

	// Unrecognized disk policy falls back cleanly to env.
	t.Setenv(EnvMeshPlacementPolicy, MeshPlacementPreferMesh)
	if err := os.WriteFile(prefsPath, []byte(`{"model_icon_pack":"physics","mesh_placement_policy":"unknown"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	gotInvalid := LoadUIPrefs(dir)
	if gotInvalid.ModelIconPack != ModelIconPackPhysics || gotInvalid.MeshPlacementPolicy != MeshPlacementPreferMesh {
		t.Fatalf("LoadUIPrefs unrecognized disk policy = %+v, want pack=physics policy=prefer_mesh", gotInvalid)
	}
}

func TestUIPrefsMeshPlacement_MeshCardContractMarkers(t *testing.T) {
	content, err := ReadMCPAppResource(MCPAppMeshCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(%s): %v", MCPAppMeshCardURI, err)
	}
	for _, want := range []string{
		"eligible_count",
		"host_label",
		"cpu_cores",
		"cpu_idle_pct",
		"mem_avail_bytes",
		"swap_used_bytes",
		"dual_lane_ready",
		"dual_lane_active",
		"ineligible_reason",
		"inbound_unallowlisted",
		"workspace_only_peer",
		"peer_rejects_self",
		"auto_resource",
		"prefer_mesh",
		"local_only",
		"mesh_only",
		"mesh-policy-select",
		"isPeerDegraded",
	} {
		if !strings.Contains(content.Text, want) {
			t.Errorf("mesh-card.html missing expected token %q", want)
		}
	}
	if strings.Contains(content.Text, "fetch(") {
		t.Fatalf("mesh-card.html must remain CSP-clean without fetch(")
	}
}

func runGJSTestScript(t *testing.T, script string) {
	t.Helper()
	jsBin := ""
	for _, cand := range []string{"gjs", "node"} {
		if p, err := exec.LookPath(cand); err == nil {
			jsBin = p
			break
		}
	}
	if jsBin == "" {
		t.Skip("no JS runtime (gjs or node) on PATH")
	}
	if filepath.Base(jsBin) == "node" {
		// Await the body and its microtasks before terminating native browser-like
		// resources (notably BroadcastChannel) that otherwise keep Node alive.
		script = "const nextTurn = setImmediate; setInterval(() => {}, 1000);\n(async () => {\n" + script + "\n})().then(() => new Promise(nextTurn)).then(() => process.exit(0), (e) => { console.error(e); process.exit(1); });\n"
	}
	tmp := filepath.Join(t.TempDir(), "test.js")
	if err := os.WriteFile(tmp, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, jsBin, tmp)
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s failed: %v\noutput:\n%s", filepath.Base(jsBin), err, out.String())
	}
}

func TestUIPrefsMeshPlacement_AuxPaneAndMeshCardRuntime(t *testing.T) {
	content, err := ReadMCPAppResource(MCPAppMeshCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(%s): %v", MCPAppMeshCardURI, err)
	}
	sStart := strings.LastIndex(content.Text, "<script>")
	sEnd := strings.LastIndex(content.Text, "</script>")
	if sStart < 0 || sEnd <= sStart {
		t.Fatalf("mesh-card.html missing inline <script> block")
	}
	meshCardJS := content.Text[sStart+len("<script>") : sEnd]

	runGJSTestScript(t, `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
window.parent = { postMessage: () => {} };
window.addEventListener = () => {};
window.ResizeObserver = undefined;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };

const mkEl = (id) => {
  const listeners = {};
  return {
    id, value: "auto_resource", textContent: "", innerHTML: "", hidden: false, disabled: false, style: {},
    setAttribute: () => {}, addEventListener: (ev, fn) => { (listeners[ev] = listeners[ev] || []).push(fn); },
    getBoundingClientRect: () => ({ height: 320 }),
    dispatch: (ev, val) => { if (val !== undefined) elMap[id].value = val; (listeners[ev] || []).forEach((fn) => fn({ target: elMap[id] })); },
  };
};
const elMap = {
  content: mkEl("content"),
  "btn-board": mkEl("btn-board"),
  "btn-refresh": mkEl("btn-refresh"),
  "btn-attach": mkEl("btn-attach"),
  "action-note": mkEl("action-note"),
  "mesh-policy-select": mkEl("mesh-policy-select"),
  "mesh-policy-pill": mkEl("mesh-policy-pill"),
  app: mkEl("app"),
};
globalThis.document = {
  documentElement: { style: {}, clientWidth: 420, getBoundingClientRect: () => ({ height: 320 }) },
  body: { scrollHeight: 320 },
  head: { appendChild: () => {} },
  getElementById: (id) => elMap[id] || null,
  createElement: () => mkEl("dyn"),
};
let msgHandler = null;
window.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
`+meshCardJS+`
assert(typeof msgHandler === "function", "mesh-card registered message listener");
msgHandler({
  source: window.parent,
  data: {
    jsonrpc: "2.0",
    method: "ui/notifications/tool-result",
    params: {
      structuredContent: {
        configured: true,
        host_label: "self-box",
        self_number: "mother00self000011112222",
        dual_lane_enabled: true,
        outcomes_negotiated: true,
        mesh_placement_policy: "prefer_mesh",
        count: 3,
        eligible_count: 1,
        peers: [
          { peer_number: "peer001111222233334444", host_label: "compute-64c", online: true, state: "online", eligible: true, hello_verified: true, free_slots: 12, max_local_workers: 16, cpu_cores: 64, cpu_idle_pct: 88, mem_avail_bytes: 48 * 1024 * 1024 * 1024, swap_used_bytes: 0, dual_lane_active: true },
          { peer_number: "peer00aaaaaabbbbbbcccc", online: true, state: "online", eligible: false, ineligible_reason: "peer_rejects_self", free_slots: 4, max_local_workers: 8, cpu_cores: 8, cpu_idle_pct: 12, mem_avail_bytes: 2 * 1024 * 1024 * 1024, swap_used_bytes: 2 * 1024 * 1024 * 1024, dual_lane_ready: true },
          { peer_number: "peer00dddddddeeeeeffff", host_label: "ws-peer", online: true, state: "online", eligible: false, ineligible_reason: "workspace_only_peer", free_slots: 2, max_local_workers: 4 }
        ]
      }
    }
  }
});
const html = elMap.content.innerHTML;
for (const tok of [
  "1/3 eligible (3 online)",
  "pill-warn",
  "compute-64c",
  "peer00aa…cccc",
  "64c",
  "idle 88%",
  "RAM 48G",
  "swap 2.0G",
  "dual_lane:active",
  "dual_lane:ready",
  "Reason: peer_rejects_self",
  "Reason: workspace_only_peer",
  "mesh-policy-select",
  'value="prefer_mesh" selected',
]) {
  assert(html.includes(tok), "mesh-card HTML missing " + tok + " in: " + html);
}
elMap["mesh-policy-select"].dispatch("change", "mesh_only");
assert(elMap["mesh-policy-pill"].textContent === "mesh_only", "policy pill updated to mesh_only");
`)

	jsDir := filepath.Join("..", "server", "assets", "js")
	uiFiles, uiErr := filepath.Glob(filepath.Join(jsDir, "03_ui*.js"))
	var uiBuf bytes.Buffer
	if uiErr == nil && len(uiFiles) == 0 {
		uiErr = os.ErrNotExist
	}
	for _, p := range uiFiles {
		b, err := os.ReadFile(p)
		if err != nil {
			uiErr = err
			break
		}
		uiBuf.Write(b)
		uiBuf.WriteByte('\n')
	}
	uiBytes := uiBuf.Bytes()
	fmtBytes, fmtErr := os.ReadFile(filepath.Join(jsDir, "01_format.js"))
	apiBytes, apiErr := os.ReadFile(filepath.Join(jsDir, "02_api.js"))
	if uiErr != nil || fmtErr != nil || apiErr != nil {
		t.Skipf("server assets unavailable from %s", filepath.Join("..", "server"))
	}

	runGJSTestScript(t, `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
globalThis.location = { search: "", href: "http://127.0.0.1:46599/" };
globalThis.innerWidth = 480;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
if (typeof globalThis.URLSearchParams !== "function") {
  globalThis.URLSearchParams = function () { this._m = {}; };
  globalThis.URLSearchParams.prototype.get = function (k) { return this._m[k] ?? null; };
  globalThis.URLSearchParams.prototype.set = function (k, v) { this._m[k] = String(v); };
  globalThis.URLSearchParams.prototype.toString = function () { return ""; };
}
const makeCL = (cls) => {
  const s = new Set(String(cls || "").split(/\s+/).filter(Boolean));
  return {
    add: (...a) => a.forEach((x) => s.add(x)),
    remove: (...a) => a.forEach((x) => s.delete(x)),
    toggle: (k, f) => f === undefined ? (s.has(k) ? (s.delete(k), false) : (s.add(k), true)) : (f ? (s.add(k), true) : (s.delete(k), false)),
    contains: (k) => s.has(k),
    _reset: (next) => { s.clear(); String(next || "").split(/\s+/).filter(Boolean).forEach((x) => s.add(x)); },
  };
};
const makeEl = (id, cls) => {
  const attrs = {}, ls = {};
  let _cls = cls || "";
  const cl = makeCL(_cls);
  const el = {
    id, classList: cl, dataset: {}, style: {}, textContent: "", innerHTML: "", value: "", hidden: false,
    setAttribute: (k, v) => { attrs[k] = String(v); }, removeAttribute: (k) => { delete attrs[k]; }, getAttribute: (k) => attrs[k] ?? null,
    addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
    dispatch: (ev, val) => { if (val !== undefined) el.value = val; (ls[ev] || []).forEach((fn) => fn({ target: el, stopPropagation: () => {} })); },
    querySelector: (sel) => sel === "[data-pref-mesh-policy]" ? dom["mesh-pol-mesh-only"] : null,
    querySelectorAll: (sel) => sel === "[data-pref-mesh-policy]" ? [dom["mesh-pol-auto"], dom["mesh-pol-prefer"], dom["mesh-pol-local"], dom["mesh-pol-mesh-only"]] : [],
    getBoundingClientRect: () => ({ right: 300, left: 20, height: 200 }),
  };
  Object.defineProperty(el, "className", {
    get: () => _cls,
    set: (v) => { _cls = String(v || ""); cl._reset(_cls); },
  });
  return el;
};
const dom = {};
for (const id of ["freshness-btn", "freshness-dot", "freshness-label", "freshness-mesh-badge", "freshness-popover", "freshness-popover-body", "freshness-mesh-section", "freshness-mesh-summary", "freshness-mesh-alert", "freshness-mesh-peers", "btn-popover-refresh-creds", "connection-banner", "connection-banner-text", "btn-refresh-creds", "btn-retry-connection", "mesh-pol-auto", "mesh-pol-prefer", "mesh-pol-local", "mesh-pol-mesh-only"]) {
  dom[id] = makeEl(id, "");
}
dom["mesh-pol-auto"].dataset.prefMeshPolicy = "auto_resource";
dom["mesh-pol-prefer"].dataset.prefMeshPolicy = "prefer_mesh";
dom["mesh-pol-local"].dataset.prefMeshPolicy = "local_only";
dom["mesh-pol-mesh-only"].dataset.prefMeshPolicy = "mesh_only";
globalThis.document = {
  hidden: false,
  getElementById: (id) => dom[id] || null,
  querySelector: () => null,
  querySelectorAll: (sel) => sel === "[data-pref-mesh-policy]" ? [dom["mesh-pol-auto"], dom["mesh-pol-prefer"], dom["mesh-pol-local"], dom["mesh-pol-mesh-only"]] : [],
  addEventListener: () => {},
};
`+string(fmtBytes)+"\n"+string(apiBytes)+"\n"+string(uiBytes)+`
const N = window.__nectere;
N.state = N.state || {};
N.state.lastSyncAt = Date.now();
N.state.streamMode = "sse";
const savedPosts = [];
N.api.getPrefs = () => Promise.resolve({ model_icon_pack: "elements", mesh_placement_policy: "prefer_mesh" });
N.api.savePrefs = (body) => { savedPosts.push(body); return Promise.resolve({ model_icon_pack: "elements", ...body }); };

// 1. Degraded checks in isPeerDegraded.
assert(N.ui.isPeerDegraded({ online: true, state: "online", ineligible_reason: "inbound_unallowlisted" }), "inbound_unallowlisted degraded");
assert(N.ui.isPeerDegraded({ online: true, state: "online", ineligible_reason: "workspace_only_peer" }), "workspace_only_peer degraded");
assert(N.ui.isPeerDegraded({ online: true, state: "online", ineligible_reason: "peer_rejects_self" }), "peer_rejects_self degraded");
assert(!N.ui.isPeerDegraded({ online: true, state: "online", hello_verified: true }), "healthy online not degraded");

// 2. Render with online=3, eligible=1 -> amber degraded badge (is-warn), OS pills, DualLane ready/active, ineligible_reason.
N.state.federationMesh = {
  configured: true,
  host_label: "local-dev",
  self_number: "mother00self000011112222",
  dual_lane_enabled: true,
  outcomes_negotiated: true,
  count: 3,
  eligible_count: 1,
  peers: [
    { peer_number: "peer001111222233334444", host_label: "compute-64c", online: true, state: "online", eligible: true, hello_verified: true, free_slots: 12, max_local_workers: 16, rtt_ms: 9, cpu_cores: 64, cpu_idle_pct: 91, mem_avail_bytes: 32 * 1024 * 1024 * 1024, swap_used_bytes: 0, dual_lane_active: true, supports_git_ref_remote: true },
    { peer_number: "peer00aaaaaabbbbbbcccc", online: true, state: "online", eligible: false, ineligible_reason: "inbound_unallowlisted", hello_verified: true, free_slots: 4, max_local_workers: 8, cpu_cores: 8, cpu_idle_pct: 10, mem_avail_bytes: 3 * 1024 * 1024 * 1024, swap_used_bytes: 2 * 1024 * 1024 * 1024, dual_lane_ready: true },
    { peer_number: "peer00dddddddeeeeeffff", online: true, state: "online", eligible: false, ineligible_reason: "workspace_only_peer", hello_verified: true, free_slots: 1, max_local_workers: 4 },
  ],
};
N.ui.renderFederationMesh();
assert(dom["freshness-mesh-badge"].textContent === "Mesh 1/3", "badge shows 1/3 eligible");
assert(dom["freshness-mesh-badge"].classList.contains("is-warn"), "amber degraded badge is-warn when eligible < online");
const sumHTML = dom["freshness-mesh-summary"].innerHTML;
assert(sumHTML.includes("1/3") && sumHTML.includes("3 online") && sumHTML.includes("mesh-policy-seg") && sumHTML.includes('data-pref-mesh-policy="mesh_only"'), "summary includes eligible/total + segmented policy buttons");
const peersHTML = dom["freshness-mesh-peers"].innerHTML;
for (const tok of ["compute-64c", "peer00aaaaaabbbbb…", "mesh-slot-crown", "mesh-card-edge", "mesh-heat-wash", "64c · 91% · 32G", "dual_lane: active", "dual_lane: ready", "ineligible: inbound_unallowlisted", "ineligible: workspace_only_peer"]) {
  assert(peersHTML.includes(tok), "peersHTML missing " + tok + " in: " + peersHTML);
}

// 3. Interactive segmented policy button fires /api/prefs save.
dom["mesh-pol-mesh-only"].dispatch("click");
assert(N.ui.getMeshPlacementPolicy() === "mesh_only", "policy updated to mesh_only");
assert(savedPosts.length === 1 && savedPosts[0].mesh_placement_policy === "mesh_only", "savePrefs posted mesh_placement_policy=mesh_only");
`)
}
