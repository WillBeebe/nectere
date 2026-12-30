package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

const (
	contractActionsMaxBytes = 65536
	contractActionsMaxLen   = 64
	contractActionsMaxMs    = 60000
	contractStdoutMaxBytes  = 1 << 20
	contractTraceBegin      = "__NECTERE_CONTRACT_TRACE_BEGIN__"
	contractTraceEnd        = "__NECTERE_CONTRACT_TRACE_END__"
)

var (
	contractChainAEdges = []string{"task:A->task:A1:handoff"}
	contractChainBEdges = []string{"task:B->task:B1:handoff"}
)

type contractAction struct {
	AtMs   int64  `json:"at_ms"`
	Verb   string `json:"verb"`
	Target string `json:"target"`
}

type contractTrace struct {
	Schema       string               `json:"schema"`
	Surface      string               `json:"surface"`
	Clock        string               `json:"clock"`
	Capabilities contractCapabilities `json:"capabilities"`
	Frames       []contractFrame      `json:"frames"`
}

type contractCapabilities struct {
	Mode        string   `json:"mode"`
	Dimmed      string   `json:"dimmed"`
	CameraMoved string   `json:"camera_moved"`
	Chain       string   `json:"chain"`
	Geometry    string   `json:"geometry"`
	Notes       []string `json:"notes"`
}

type contractFrame struct {
	Seq         int                 `json:"seq"`
	AtMs        int64               `json:"at_ms"`
	Detail      string              `json:"detail,omitempty"`
	Observation contractObservation `json:"observation"`
}

type contractObservation struct {
	Owner       *string `json:"owner"`
	Chain       *string `json:"chain"`
	Focus       *string `json:"focus"`
	Sheets      *int    `json:"sheets"`
	Dimmed      *bool   `json:"dimmed"`
	CameraMoved *bool   `json:"camera_moved"`
}

type contractRawSheet struct {
	Open    bool   `json:"open"`
	NodeKey string `json:"node_key"`
}

type contractCameraSnapshot struct {
	VPTransform *string  `json:"vp_transform"`
	ViewBox     *string  `json:"view_box"`
	Width       *string  `json:"width"`
	Height      *string  `json:"height"`
	MarginTop   *string  `json:"margin_top"`
	ScrollLeft  *float64 `json:"scroll_left"`
	ScrollTop   *float64 `json:"scroll_top"`
}

type contractSentinelSnapshot struct {
	Present           bool  `json:"present"`
	HasDimmedClass    *bool `json:"has_dimmed_class"`
	SVGHasHoveringDim *bool `json:"svg_has_hovering_dim"`
}

type contractRawSnapshot struct {
	SurfacePresent          bool                      `json:"surface_present"`
	SVGPresent              bool                      `json:"svg_present"`
	OpenSheets              *[]contractRawSheet       `json:"sheets"`
	AllEdgeKeys             *[]string                 `json:"all_edge_keys"`
	HighlightedEdges        *[]string                 `json:"highlighted_edges"`
	KeylessHighlightedEdges int                       `json:"keyless_highlighted_edges"`
	MountedNodes            *[]string                 `json:"mounted_nodes"`
	ChainNodes              *[]string                 `json:"chain_nodes"`
	ActiveElementNodeKey    *string                   `json:"active_element_node_key"`
	Sentinel                *contractSentinelSnapshot `json:"sentinel"`
	InitialCamera           *contractCameraSnapshot   `json:"initial_camera"`
	Camera                  *contractCameraSnapshot   `json:"camera"`
	InspectorOpen           *bool                     `json:"inspector_open"`
	Detail                  string                    `json:"detail"`
}

type contractRawOutput struct {
	Snapshots []contractRawSnapshot `json:"snapshots"`
	Notes     []string              `json:"notes"`
}

func isCanonicalNonNegInt(s string) bool {
	if s == "" {
		return false
	}
	if s == "0" {
		return true
	}
	if s[0] < '1' || s[0] > '9' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseContractActionsStrict(actionsJSON []byte) ([]contractAction, error) {
	if len(actionsJSON) > contractActionsMaxBytes {
		return nil, fmt.Errorf("actionsJSON exceeds max %d bytes (got %d)", contractActionsMaxBytes, len(actionsJSON))
	}
	if !utf8.Valid(actionsJSON) {
		return nil, errors.New("actionsJSON must be valid UTF-8")
	}

	dec := json.NewDecoder(bytes.NewReader(actionsJSON))
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("parse actionsJSON start: %w", err)
	}
	if d, ok := tok.(json.Delim); !ok || d != '[' {
		return nil, fmt.Errorf("actionsJSON must be a JSON array, got %T", tok)
	}

	actions := make([]contractAction, 0, 8)
	var prevAt int64
	for dec.More() {
		if len(actions) >= contractActionsMaxLen {
			return nil, fmt.Errorf("actionsJSON exceeds max %d actions", contractActionsMaxLen)
		}
		idx := len(actions)
		act, err := decodeContractActionObject(dec, idx)
		if err != nil {
			return nil, err
		}
		if idx > 0 && act.AtMs < prevAt {
			return nil, fmt.Errorf("action[%d].at_ms=%d precedes previous at_ms=%d", idx, act.AtMs, prevAt)
		}
		prevAt = act.AtMs
		actions = append(actions, act)
	}

	endTok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("parse actionsJSON end: %w", err)
	}
	if d, ok := endTok.(json.Delim); !ok || d != ']' {
		return nil, fmt.Errorf("expected closing ']', got %v", endTok)
	}
	if extra, err := dec.Token(); err != io.EOF {
		if err != nil {
			return nil, fmt.Errorf("trailing bytes after actionsJSON array: %w", err)
		}
		return nil, fmt.Errorf("unexpected trailing token after actionsJSON array: %v", extra)
	}
	if len(actions) == 0 {
		return nil, errors.New("actionsJSON must contain at least 1 action")
	}
	return actions, nil
}

func decodeContractActionObject(dec *json.Decoder, idx int) (contractAction, error) {
	tok, err := dec.Token()
	if err != nil {
		return contractAction{}, fmt.Errorf("action[%d]: %w", idx, err)
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return contractAction{}, fmt.Errorf("action[%d] must be a JSON object", idx)
	}

	var act contractAction
	seen := make(map[string]bool, 3)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return contractAction{}, fmt.Errorf("action[%d] key: %w", idx, err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return contractAction{}, fmt.Errorf("action[%d] key must be string", idx)
		}
		if seen[key] {
			return contractAction{}, fmt.Errorf("action[%d] has duplicate key %q", idx, key)
		}
		seen[key] = true

		valTok, err := dec.Token()
		if err != nil {
			return contractAction{}, fmt.Errorf("action[%d].%s value: %w", idx, key, err)
		}
		if valTok == nil {
			return contractAction{}, fmt.Errorf("action[%d].%s must not be null", idx, key)
		}
		switch key {
		case "at_ms":
			num, ok := valTok.(json.Number)
			if !ok {
				return contractAction{}, fmt.Errorf("action[%d].at_ms must be JSON integer", idx)
			}
			raw := num.String()
			if !isCanonicalNonNegInt(raw) {
				return contractAction{}, fmt.Errorf("action[%d].at_ms=%q must be a non-negative integer without fraction or exponent", idx, raw)
			}
			ms, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || ms < 0 || ms > contractActionsMaxMs {
				return contractAction{}, fmt.Errorf("action[%d].at_ms=%q out of range [0, %d]", idx, raw, contractActionsMaxMs)
			}
			act.AtMs = ms
		case "verb":
			s, ok := valTok.(string)
			if !ok {
				return contractAction{}, fmt.Errorf("action[%d].verb must be string", idx)
			}
			act.Verb = s
		case "target":
			s, ok := valTok.(string)
			if !ok {
				return contractAction{}, fmt.Errorf("action[%d].target must be string", idx)
			}
			act.Target = s
		default:
			return contractAction{}, fmt.Errorf("action[%d] has unknown key %q", idx, key)
		}
	}

	endTok, err := dec.Token()
	if err != nil {
		return contractAction{}, fmt.Errorf("action[%d] end: %w", idx, err)
	}
	if d, ok := endTok.(json.Delim); !ok || d != '}' {
		return contractAction{}, fmt.Errorf("action[%d] expected closing '}'", idx)
	}
	if !seen["at_ms"] || !seen["verb"] || !seen["target"] {
		return contractAction{}, fmt.Errorf("action[%d] missing required key (need at_ms, verb, target)", idx)
	}
	switch act.Target {
	case "none", "A", "B":
	default:
		return contractAction{}, fmt.Errorf("action[%d].target=%q unsupported", idx, act.Target)
	}
	switch act.Verb {
	case "reset", "observe":
		if act.Target != "none" {
			return contractAction{}, fmt.Errorf("action[%d] verb %q requires target \"none\", got %q", idx, act.Verb, act.Target)
		}
	case "pointer_enter", "pointer_leave", "keyboard_focus", "keyboard_blur":
		if act.Target != "A" && act.Target != "B" {
			return contractAction{}, fmt.Errorf("action[%d] verb %q requires target \"A\" or \"B\", got %q", idx, act.Verb, act.Target)
		}
	default:
		return contractAction{}, fmt.Errorf("action[%d].verb=%q unsupported", idx, act.Verb)
	}
	return act, nil
}

func ptrStr(s string) *string { return &s }
func ptrInt(n int) *int       { return &n }
func ptrBool(b bool) *bool    { return &b }

func extractContractObservation(raw contractRawSnapshot) contractObservation {
	return extractContractObservationWithChains(raw, contractChainAEdges, contractChainBEdges)
}

func extractContractObservationWithChains(raw contractRawSnapshot, chainAEdges, chainBEdges []string) contractObservation {
	var obs contractObservation

	if raw.SurfacePresent && raw.OpenSheets != nil {
		openCount := 0
		singleKey := ""
		for _, s := range *raw.OpenSheets {
			if s.Open {
				openCount++
				singleKey = s.NodeKey
			}
		}
		obs.Sheets = ptrInt(openCount)
		switch openCount {
		case 0:
			obs.Owner = ptrStr("none")
		case 1:
			switch singleKey {
			case "":
				obs.Owner = ptrStr("unknown")
			case "task:A":
				obs.Owner = ptrStr("A")
			case "task:B":
				obs.Owner = ptrStr("B")
			default:
				obs.Owner = ptrStr("other")
			}
		default:
			obs.Owner = ptrStr("multi")
		}
	}

	if raw.SVGPresent && raw.HighlightedEdges != nil && raw.AllEdgeKeys != nil {
		chainVal := inferChainFromEdges(*raw.AllEdgeKeys, *raw.HighlightedEdges, raw.KeylessHighlightedEdges, chainAEdges, chainBEdges)
		obs.Chain = ptrStr(chainVal)
	}

	if raw.ActiveElementNodeKey != nil {
		switch *raw.ActiveElementNodeKey {
		case "":
			obs.Focus = ptrStr("none")
		case "task:A":
			obs.Focus = ptrStr("A")
		case "task:B":
			obs.Focus = ptrStr("B")
		default:
			obs.Focus = ptrStr("other")
		}
	}

	if raw.Sentinel != nil && raw.Sentinel.Present &&
		raw.Sentinel.HasDimmedClass != nil && raw.Sentinel.SVGHasHoveringDim != nil {
		obs.Dimmed = ptrBool(*raw.Sentinel.HasDimmedClass || *raw.Sentinel.SVGHasHoveringDim)
	}

	if moved, ok := compareCameraSnapshots(raw.InitialCamera, raw.Camera); ok {
		obs.CameraMoved = ptrBool(moved)
	}

	return obs
}

func inferChainFromEdges(allEdgeKeys, highlightedEdges []string, keylessHighlightedCount int, chainAEdges, chainBEdges []string) string {
	mounted := make(map[string]bool, len(allEdgeKeys))
	for _, k := range allEdgeKeys {
		if k != "" {
			mounted[k] = true
		}
	}
	setA := make(map[string]bool, len(chainAEdges))
	for _, k := range chainAEdges {
		setA[k] = true
	}
	setB := make(map[string]bool, len(chainBEdges))
	for _, k := range chainBEdges {
		setB[k] = true
	}
	if keylessHighlightedCount > 0 {
		return "unknown"
	}
	hi := make(map[string]bool, len(highlightedEdges))
	for _, k := range highlightedEdges {
		if k == "" {
			return "unknown"
		}
		hi[k] = true
	}
	if len(hi) == 0 {
		for _, k := range chainAEdges {
			if !mounted[k] {
				return "missing"
			}
		}
		for _, k := range chainBEdges {
			if !mounted[k] {
				return "missing"
			}
		}
		return "none"
	}

	hitA, hitB, hitOther := 0, 0, 0
	for k := range hi {
		switch {
		case setA[k]:
			hitA++
		case setB[k]:
			hitB++
		default:
			hitOther++
		}
	}
	if (hitA > 0 && hitB > 0) || (hitOther > 0 && (hitA > 0 || hitB > 0)) {
		return "mixed"
	}
	if hitOther > 0 {
		return "other"
	}
	if hitA == len(chainAEdges) && len(chainAEdges) > 0 && hitB == 0 {
		return "A"
	}
	if hitB == len(chainBEdges) && len(chainBEdges) > 0 && hitA == 0 {
		return "B"
	}
	if hitA > 0 || hitB > 0 {
		return "partial"
	}
	return "unknown"
}

func compareCameraSnapshots(initCam, curCam *contractCameraSnapshot) (bool, bool) {
	if initCam == nil || curCam == nil {
		return false, false
	}
	if initCam.VPTransform == nil || initCam.ViewBox == nil || initCam.Width == nil ||
		initCam.Height == nil || initCam.MarginTop == nil || initCam.ScrollLeft == nil || initCam.ScrollTop == nil {
		return false, false
	}
	if curCam.VPTransform == nil || curCam.ViewBox == nil || curCam.Width == nil ||
		curCam.Height == nil || curCam.MarginTop == nil || curCam.ScrollLeft == nil || curCam.ScrollTop == nil {
		return false, false
	}
	equal := *initCam.VPTransform == *curCam.VPTransform &&
		*initCam.ViewBox == *curCam.ViewBox &&
		*initCam.Width == *curCam.Width &&
		*initCam.Height == *curCam.Height &&
		*initCam.MarginTop == *curCam.MarginTop &&
		*initCam.ScrollLeft == *curCam.ScrollLeft &&
		*initCam.ScrollTop == *curCam.ScrollTop
	return !equal, true
}

func replayContractProduct(t *testing.T, actionsJSON []byte) []byte {
	t.Helper()
	out, err := replayContractProductStrict(actionsJSON)
	if err != nil {
		t.Fatalf("replayContractProduct: %v", err)
	}
	return out
}

func replayContractProductStrict(actionsJSON []byte) ([]byte, error) {
	actions, err := parseContractActionsStrict(actionsJSON)
	if err != nil {
		return nil, err
	}
	jsBin, jsName := findJSRuntime()
	if jsBin == "" {
		return nil, errors.New("no local JS runtime (gjs or node) found on PATH")
	}

	rawOut, err := runContractProductJS(jsBin, jsName, actions)
	if err != nil {
		return nil, err
	}
	if len(rawOut.Snapshots) != len(actions) {
		return nil, fmt.Errorf("snapshot count mismatch: got %d, want %d", len(rawOut.Snapshots), len(actions))
	}

	notes := rawOut.Notes
	if notes == nil {
		notes = []string{}
	}
	frames := make([]contractFrame, len(actions))
	for i, act := range actions {
		snap := rawOut.Snapshots[i]
		frames[i] = contractFrame{
			Seq:         i,
			AtMs:        act.AtMs,
			Detail:      snap.Detail,
			Observation: extractContractObservation(snap),
		}
	}

	trace := contractTrace{
		Schema:  "design-trace/v1",
		Surface: "product-svg",
		Clock:   "virtual-ms",
		Capabilities: contractCapabilities{
			Mode:        "dom-shim",
			Dimmed:      "structural-class",
			CameraMoved: "structural-attr",
			Chain:       "rendered-edges",
			Geometry:    "unsupported",
			Notes:       notes,
		},
		Frames: frames,
	}
	return json.MarshalIndent(trace, "", "  ")
}

type limitedWriter struct {
	buf bytes.Buffer
	max int
	hit bool
}

func (w *limitedWriter) Write(p []byte) (int, error) {
	if w.buf.Len()+len(p) > w.max {
		rem := w.max - w.buf.Len()
		if rem > 0 {
			w.buf.Write(p[:rem])
		}
		w.hit = true
		return 0, fmt.Errorf("stdout exceeded %d bytes", w.max)
	}
	return w.buf.Write(p)
}

func runContractProductJS(jsBin, jsName string, actions []contractAction) (contractRawOutput, error) {
	return runContractProductJSWithHook(jsBin, jsName, actions, "")
}

func runContractProductJSWithHook(jsBin, jsName string, actions []contractAction, extraHookJS string) (contractRawOutput, error) {
	actionsEncoded, err := json.Marshal(actions)
	if err != nil {
		return contractRawOutput{}, fmt.Errorf("marshal actions: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "nectere-contract-probe-*")
	if err != nil {
		return contractRawOutput{}, fmt.Errorf("create temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	var script bytes.Buffer
	script.WriteString(jsPromiseHarness)
	script.WriteString("globalThis.window = globalThis;\n")
	script.WriteString("Object.defineProperty(globalThis, 'navigator', { value: { hardwareConcurrency: 8, deviceMemory: 8 }, configurable: true, writable: true });\n")
	script.WriteString("function assert(cond, msg) { if (!cond) { throw new Error('ASSERTION FAILED: ' + msg); } }\n")
	script.WriteString(graphDOMShim)
	script.WriteString(contractProductPreludeJS)

	for _, asset := range appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm") {
		if strings.HasPrefix(asset, "js:") {
			script.WriteString(strings.TrimPrefix(asset, "js:"))
			script.WriteByte('\n')
			continue
		}
		data, err := fs.ReadFile(embeddedAssets, asset)
		if err != nil {
			return contractRawOutput{}, fmt.Errorf("read embedded %s: %w", asset, err)
		}
		script.Write(data)
		script.WriteByte('\n')
	}

	if extraHookJS != "" {
		script.WriteString(extraHookJS)
		script.WriteByte('\n')
	}

	script.WriteString("const __CONTRACT_ACTIONS__ = JSON.parse(")
	script.WriteString(strconv.Quote(string(actionsEncoded)))
	script.WriteString(");\n")
	script.WriteString("const __CONTRACT_RUNTIME__ = ")
	script.WriteString(strconv.Quote(jsName))
	script.WriteString(";\n")
	script.WriteString(contractProductDriverJS)
	// The harness holds Node open until its work is handed to runPromise. Hand
	// it a stdout flush (pipes are asynchronous on Linux), then let it exit.
	script.WriteString("\nif (typeof process !== 'undefined') runPromise(new Promise((done) => process.stdout.write('', done)));\n")
	script.WriteString(jsPromiseHarnessFinish)

	testPath := filepath.Join(tmpDir, "contract_probe.js")
	if err := os.WriteFile(testPath, script.Bytes(), 0o600); err != nil {
		return contractRawOutput{}, fmt.Errorf("write probe script: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, jsBin, testPath)
	stdout := &limitedWriter{max: contractStdoutMaxBytes}
	stderr := &limitedWriter{max: 65536}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		if stdout.hit {
			return contractRawOutput{}, errors.New("JS probe stdout exceeded bound")
		}
		return contractRawOutput{}, fmt.Errorf("%s contract probe failed: %w (stderr: %s)", jsName, err, strings.TrimSpace(stderr.buf.String()))
	}

	outStr := stdout.buf.String()
	bIdx := strings.Index(outStr, contractTraceBegin)
	eIdx := strings.Index(outStr, contractTraceEnd)
	if bIdx < 0 || eIdx < 0 || eIdx <= bIdx+len(contractTraceBegin) {
		return contractRawOutput{}, fmt.Errorf("%s contract probe missing bounded output markers (stderr: %s)", jsName, strings.TrimSpace(stderr.buf.String()))
	}
	payload := strings.TrimSpace(outStr[bIdx+len(contractTraceBegin) : eIdx])
	var raw contractRawOutput
	if err := json.Unmarshal([]byte(payload), &raw); err != nil {
		return contractRawOutput{}, fmt.Errorf("decode JS probe snapshot: %w", err)
	}
	return raw, nil
}

const contractProductPreludeJS = `
// Deterministic virtual clock installed before any product module loads.
const __vc = {
  now: 0,
  nextId: 1,
  timers: new Map(),
  microtasks: [],
  origSetTimeout: globalThis.setTimeout,
  origClearTimeout: globalThis.clearTimeout,
  origSetInterval: globalThis.setInterval,
  origClearInterval: globalThis.clearInterval,
  origQueueMicrotask: globalThis.queueMicrotask,
  origDateNow: Date.now,
  origPerfNow: (globalThis.performance && typeof globalThis.performance.now === 'function') ? () => globalThis.performance.now() : null,
};

globalThis.setTimeout = (fn, ms) => {
  if (typeof fn !== 'function') return 0;
  const delay = Math.max(0, Number(ms) || 0);
  const id = __vc.nextId++;
  __vc.timers.set(id, { id, fn, due: __vc.now + delay });
  return id;
};
globalThis.clearTimeout = (id) => { __vc.timers.delete(Number(id)); };
globalThis.setInterval = () => 0;
globalThis.clearInterval = () => {};
globalThis.queueMicrotask = (fn) => {
  if (typeof fn === 'function') __vc.microtasks.push(fn);
};
Date.now = () => __vc.now;
if (!globalThis.performance) globalThis.performance = { now: () => __vc.now };
else globalThis.performance.now = () => __vc.now;

function __vcDrainMicrotasks() {
  let steps = 0;
  while (__vc.microtasks.length > 0 && steps < 1000) {
    steps += 1;
    const fn = __vc.microtasks.shift();
    fn();
  }
  if (steps >= 1000) throw new Error('virtual microtask queue did not settle');
  if (typeof imports !== 'undefined' && imports.gi && imports.gi.GLib) {
    const ctx = imports.gi.GLib.MainContext.default();
    for (let i = 0; i < 64 && ctx.pending(); i += 1) {
      ctx.iteration(false);
    }
  }
}

function __vcAdvanceTo(targetMs) {
  let steps = 0;
  while (steps < 10000) {
    let best = null;
    for (const ent of __vc.timers.values()) {
      if (ent.due <= targetMs) {
        if (!best || ent.due < best.due || (ent.due === best.due && ent.id < best.id)) {
          best = ent;
        }
      }
    }
    if (!best) break;
    steps += 1;
    __vc.timers.delete(best.id);
    __vc.now = best.due;
    best.fn();
    __vcDrainMicrotasks();
  }
  if (steps >= 10000) throw new Error('virtual timer queue did not settle');
  __vc.now = targetMs;
  __vcDrainMicrotasks();
}

function __vcReset() {
  __vc.timers.clear();
  __vc.microtasks.length = 0;
  __vc.now = 0;
  __vc.nextId = 1;
}

// Upgrade DOM shim nodes with closest, contains, removeEventListener, focus/blur, and parent cleanup.
function __matchesSimple(el, part) {
  if (!el || !part) return false;
  if (part.startsWith('.')) return Boolean(el.classList && el.classList.contains(part.slice(1)));
  const am = part.match(/^\[([^\]=]+)(?:="([^"]*)")?\]$/);
  if (am) {
    const v = el.getAttribute ? el.getAttribute(am[1]) : null;
    return am[2] !== undefined ? v === am[2] : v !== null;
  }
  return Boolean(el.tagName && el.tagName.toLowerCase() === part.toLowerCase());
}

function __upgradeNode(el) {
  if (!el || el.__contractUpgraded) return el;
  el.__contractUpgraded = true;
  const ls = el.listeners || {};
  el.listeners = ls;
  el.addEventListener = (ev, fn) => {
    const list = (ls[ev] = ls[ev] || []);
    if (!list.includes(fn)) list.push(fn);
  };
  el.removeEventListener = (ev, fn) => {
    const list = ls[ev];
    if (!list) return;
    const i = list.indexOf(fn);
    if (i >= 0) list.splice(i, 1);
  };
  el.dispatchEvent = (ev) => {
    const list = ls[ev.type];
    if (!list || !list.length) return true;
    const snap = list.slice();
    for (const fn of snap) fn(ev);
    return true;
  };
  const origRemoveChild = el.removeChild;
  if (typeof origRemoveChild === 'function') {
    el.removeChild = (c) => {
      const res = origRemoveChild.call(el, c);
      if (c && c.parentNode === el) {
        c.parentNode = null;
        c.parentElement = null;
      }
      return res;
    };
  }
  el.closest = (sel) => {
    const parts = String(sel || '').split(',').map((s) => s.trim()).filter(Boolean);
    for (let cur = el; cur; cur = cur.parentNode) {
      for (const p of parts) {
        if (__matchesSimple(cur, p)) return cur;
      }
    }
    return null;
  };
  el.contains = (other) => {
    for (let cur = other; cur; cur = cur.parentNode) {
      if (cur === el) return true;
    }
    return false;
  };
  el.focus = () => {
    document.activeElement = el;
  };
  el.blur = () => {
    if (document.activeElement === el) document.activeElement = document.body;
  };
  Object.defineProperty(el, 'isConnected', {
    configurable: true,
    get() {
      for (let cur = el; cur; cur = cur.parentNode) {
        if (cur === document.body) return true;
      }
      return false;
    },
  });
  return el;
}

const __origCreateElement = document.createElement;
const __origCreateElementNS = document.createElementNS;
document.createElement = (tag) => __upgradeNode(__origCreateElement(tag));
document.createElementNS = (ns, tag) => __upgradeNode(__origCreateElementNS(ns, tag));
__upgradeNode(document.body);
__upgradeNode(document.head);
__upgradeNode(surfaceEl);
__upgradeNode(vpEl);
__upgradeNode(svgEl);
__upgradeNode(emptyEl);
__upgradeNode(controlsEl);
document.activeElement = document.body;
`

const contractProductDriverJS = `
(function () {
  const N = window.__nectere;
  const emit = typeof print === 'function' ? print : console.log;
  const origCreate = N.graph.createGraphController;
  let activeCtrl = null;
  let resetGen = 0;
  let curSurface = null;
  let curVp = null;
  let curSvg = null;
  let curEmpty = null;
  let curInspector = null;
  let initialCamera = null;
  let pointerTarget = '';

  // Match graph_step_ui_test: bypass only the 180ms live-update coalesce timer on mount.
  N.graph.createGraphController = (opts) => {
    const ctrl = origCreate(opts);
    activeCtrl = ctrl;
    return { ...ctrl, update: (payload) => ctrl.update(payload, { immediate: true }) };
  };
  N.api.openConversation = () => {};

  const readCamera = () => {
    if (!curSvg || !curVp) return null;
    const vpG = curSvg.querySelector('.g-viewport');
    const getAttrOrNull = (el, k) => {
      if (!el || typeof el.getAttribute !== 'function') return null;
      const v = el.getAttribute(k);
      return v === null || v === undefined ? null : String(v);
    };
    const mt = (curSvg.style && curSvg.style.marginTop !== undefined) ? String(curSvg.style.marginTop) : null;
    return {
      vp_transform: getAttrOrNull(vpG, 'transform'),
      view_box: getAttrOrNull(curSvg, 'viewBox'),
      width: getAttrOrNull(curSvg, 'width'),
      height: getAttrOrNull(curSvg, 'height'),
      margin_top: mt,
      scroll_left: typeof curVp.scrollLeft === 'number' ? curVp.scrollLeft : null,
      scroll_top: typeof curVp.scrollTop === 'number' ? curVp.scrollTop : null,
    };
  };

  const resetScene = () => {
    if (activeCtrl && typeof activeCtrl.destroy === 'function') {
      activeCtrl.destroy();
    }
    activeCtrl = null;
    if (N._swarmInternals) N._swarmInternals.swarmGraph = null;
    __vcReset();
    pointerTarget = '';
    resetGen += 1;

    // Clear previous DOM nodes under body and mount a clean graph scene.
    document.body.children.length = 0;
    for (const k of Object.keys(byIdMap)) delete byIdMap[k];

    curSurface = document.createElement('div');
    curVp = document.createElement('div');
    curSvg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    curEmpty = document.createElement('div');
    curInspector = document.createElement('div');
    curInspector.className = 'hidden';

    curSurface.appendChild(curVp);
    curVp.appendChild(curSvg);
    document.body.appendChild(curSurface);
    document.body.appendChild(curEmpty);
    document.body.appendChild(curInspector);

    curSurface.clientWidth = curVp.clientWidth = 1600;
    curSurface.clientHeight = curVp.clientHeight = 900;
    curSurface.getBoundingClientRect = () => ({ left: 0, top: 0, width: 1600, height: 900, right: 1600, bottom: 900 });
    curVp.getBoundingClientRect = () => ({ left: 0, top: 0, width: 1600, height: 900, right: 1600, bottom: 900 });
    curSvg.getBoundingClientRect = () => {
      const mt = parseFloat(curSvg.style.marginTop || '0') || 0;
      return {
        left: 0, top: mt,
        width: Number(curSvg.getAttribute('width') || 0),
        height: Number(curSvg.getAttribute('height') || 0),
        right: Number(curSvg.getAttribute('width') || 0),
        bottom: mt + Number(curSvg.getAttribute('height') || 0),
      };
    };

    Object.assign(byIdMap, {
      'swarm-svg': curSvg,
      'swarm-graph-box': curVp,
      'swarm-graph-empty': curEmpty,
      'sw-inspector-panel': curInspector,
    });
    document.getElementById = (id) => byIdMap[id] || null;
    document.activeElement = document.body;

    globalThis.getComputedStyle = (el) => ({ paddingTop: el === curVp ? '52px' : '0px' });

    const sw = {
      swarm_id: 'contract-scene-' + resetGen,
      status: 'active',
      board_seq: resetGen,
      task_order: ['A', 'A1', 'B', 'B1', 'S'],
      members: {
        alpha: { name: 'alpha', state: 'working', model_label: 'Claude Opus (High)', conversation_id: 'chat-a' },
        beta: { name: 'beta', state: 'working', model_label: 'Gemini 3.1 Pro (Medium)', conversation_id: 'chat-b' },
        sent: { name: 'sent', state: 'working', model_label: 'GPT-5 Codex', conversation_id: 'chat-s' },
      },
      tasks: {
        A: { name: 'A', purpose: 'Chain A root', status: 'active', assignee: 'alpha' },
        A1: { name: 'A1', purpose: 'Chain A child', status: 'waiting_deps', depends_on: ['A'] },
        B: { name: 'B', purpose: 'Chain B root', status: 'active', assignee: 'beta' },
        B1: { name: 'B1', purpose: 'Chain B child', status: 'waiting_deps', depends_on: ['B'] },
        S: { name: 'S', purpose: 'Unrelated sentinel', status: 'waiting_deps', assignee: 'sent' },
      },
    };
    N.state = {
      models: [
        { label: 'Claude Opus (High)', quota_pct: 82, version: '4.6' },
        { label: 'Gemini 3.1 Pro (Medium)', quota_pct: 91, version: '3.1' },
        { label: 'GPT-5 Codex', quota_pct: 77 },
      ],
      swarms: [sw],
      activeSwarm: sw,
      selectedSwarmId: sw.swarm_id,
      selectedSwarmItem: null,
      overviewMode: 'graph',
      swarmUsage: {
        breakdown: [
          { label: '@alpha', input_tokens: 1200 },
          { label: '@beta', input_tokens: 800 },
          { label: '@sent', input_tokens: 400 },
        ],
      },
    };
    N.swarm.renderSubTab('overview');
    __vcAdvanceTo(0);
    initialCamera = readCamera();
  };

  const findCard = (target) => (curSvg ? curSvg.querySelector('[data-node-key="task:' + target + '"]') : null);

  const applyAction = (act) => {
    if (act.verb === 'reset') {
      resetScene();
      return '';
    }
    if (act.verb === 'observe') {
      return '';
    }
    const card = findCard(act.target);
    if (!card) {
      return 'missing target card task:' + act.target;
    }
    if (act.verb === 'pointer_enter') {
      pointerTarget = act.target;
      const inner = card.querySelector('.node-title') || card;
      curSvg.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: inner });
      return '';
    }
    if (act.verb === 'pointer_leave') {
      if (!pointerTarget || pointerTarget === act.target) {
        pointerTarget = '';
        curSvg.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse', target: card });
      }
      return '';
    }
    if (act.verb === 'keyboard_focus') {
      document.activeElement = card;
      curSvg.dispatchEvent({ type: 'focusin', target: card, relatedTarget: null });
      return '';
    }
    if (act.verb === 'keyboard_blur') {
      if (document.activeElement === card) {
        document.activeElement = document.body;
        curSvg.dispatchEvent({ type: 'focusout', target: card, relatedTarget: null });
      }
      return '';
    }
    return '';
  };

  const snapshotDOM = (detail) => {
    const sheets = curSurface
      ? curSurface.querySelectorAll('.graph-model-tooltip').map((el) => ({
          open: el.getAttribute('data-open') === 'true' && (!el.style || el.style.display !== 'none'),
          node_key: el.getAttribute('data-node-key') || '',
        }))
      : null;

    const edgeElSet = new Set();
    if (curSvg) {
      for (const el of curSvg.querySelectorAll('.g-edge')) edgeElSet.add(el);
      for (const el of curSvg.querySelectorAll('[data-edge-key]')) edgeElSet.add(el);
      const edgesLayer = curSvg.querySelector('.g-edges');
      if (edgesLayer) {
        for (const el of (edgesLayer.children || [])) edgeElSet.add(el);
      }
      for (const el of curSvg.querySelectorAll('.is-highlighted')) {
        if (!el.classList?.contains('edge-label-group') && el.getAttribute?.('data-edge-label-key') === null) {
          edgeElSet.add(el);
        }
      }
    }
    const allEdgeEls = curSvg ? Array.from(edgeElSet) : null;
    const allEdgeKeys = allEdgeEls ? allEdgeEls.map((el) => el.getAttribute('data-edge-key') || '') : null;
    const highlightedEdgeEls = allEdgeEls
      ? allEdgeEls.filter((el) => el.classList && el.classList.contains('is-highlighted'))
      : null;
    const highlightedEdges = highlightedEdgeEls
      ? highlightedEdgeEls.map((el) => el.getAttribute('data-edge-key') || '')
      : null;
    const keylessHighlightedEdges = highlightedEdgeEls
      ? highlightedEdgeEls.filter((el) => !(el.getAttribute('data-edge-key') || '')).length
      : 0;

    const nodeEls = curSvg ? curSvg.querySelectorAll('[data-node-key]') : null;
    const mountedNodes = nodeEls ? nodeEls.map((el) => el.getAttribute('data-node-key') || '') : null;
    const chainNodes = nodeEls
      ? nodeEls.filter((el) => el.classList && el.classList.contains('is-chain')).map((el) => el.getAttribute('data-node-key') || '')
      : null;

    let activeKey = null;
    if (document.activeElement !== undefined && document.activeElement !== null) {
      const host = typeof document.activeElement.closest === 'function' ? document.activeElement.closest('[data-node-key]') : null;
      activeKey = host ? (host.getAttribute('data-node-key') || '') : '';
    }

    const sentinelEl = curSvg ? curSvg.querySelector('[data-node-key="task:S"]') : null;
    const sentinel = sentinelEl
      ? {
          present: true,
          has_dimmed_class: Boolean(sentinelEl.classList && sentinelEl.classList.contains('is-dimmed')),
          svg_has_hovering_dim: curSvg.getAttribute('data-hovering') !== null,
        }
      : { present: false, has_dimmed_class: null, svg_has_hovering_dim: null };

    const inspectorOpen = curInspector ? !curInspector.classList.contains('hidden') : null;

    return {
      surface_present: Boolean(curSurface),
      svg_present: Boolean(curSvg),
      sheets,
      all_edge_keys: allEdgeKeys,
      highlighted_edges: highlightedEdges,
      keyless_highlighted_edges: keylessHighlightedEdges,
      mounted_nodes: mountedNodes,
      chain_nodes: chainNodes,
      active_element_node_key: activeKey,
      sentinel,
      initial_camera: initialCamera,
      camera: readCamera(),
      inspector_open: inspectorOpen,
      detail: detail || '',
    };
  };

  // Start with a clean mounted scene before action[0].
  resetScene();
  const snapshots = [];
  for (let i = 0; i < __CONTRACT_ACTIONS__.length; i += 1) {
    const act = __CONTRACT_ACTIONS__[i];
    if (act.verb === 'reset') {
      resetScene();
      __vcAdvanceTo(0);
      snapshots.push(snapshotDOM(''));
      continue;
    }
    __vcAdvanceTo(act.at_ms);
    const detail = applyAction(act);
    __vcDrainMicrotasks();
    __vcAdvanceTo(act.at_ms);
    snapshots.push(snapshotDOM(detail));
  }

  emit('__NECTERE_CONTRACT_TRACE_BEGIN__');
  emit(JSON.stringify({
    snapshots,
    notes: [__CONTRACT_RUNTIME__ + ' dom-shim without CSS computed styles or layout geometry'],
  }));
  emit('__NECTERE_CONTRACT_TRACE_END__');
})();
`

func validateContractTraceForTest(t *testing.T, data []byte, wantActions int, wantAtMs []int64) contractTrace {
	t.Helper()
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawMap); err != nil {
		t.Fatalf("trace JSON invalid: %v\n%s", err, data)
	}
	wantTop := map[string]bool{"schema": true, "surface": true, "clock": true, "capabilities": true, "frames": true}
	if len(rawMap) != len(wantTop) {
		t.Fatalf("trace top-level key count=%d, want %d: %v", len(rawMap), len(wantTop), rawMap)
	}
	for k := range wantTop {
		if _, ok := rawMap[k]; !ok {
			t.Fatalf("trace missing top-level key %q", k)
		}
	}

	var capMap map[string]json.RawMessage
	if err := json.Unmarshal(rawMap["capabilities"], &capMap); err != nil {
		t.Fatalf("capabilities JSON invalid: %v", err)
	}
	wantCaps := map[string]bool{"mode": true, "dimmed": true, "camera_moved": true, "chain": true, "geometry": true, "notes": true}
	if len(capMap) != len(wantCaps) {
		t.Fatalf("capabilities key count=%d, want %d", len(capMap), len(wantCaps))
	}
	for k := range wantCaps {
		if _, ok := capMap[k]; !ok {
			t.Fatalf("capabilities missing key %q", k)
		}
	}
	if bytes.Equal(bytes.TrimSpace(capMap["notes"]), []byte("null")) {
		t.Fatalf("capabilities.notes must be array, not null")
	}

	var trace contractTrace
	if err := json.Unmarshal(data, &trace); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	if trace.Schema != "design-trace/v1" || trace.Surface != "product-svg" || trace.Clock != "virtual-ms" {
		t.Fatalf("unexpected header: schema=%q surface=%q clock=%q", trace.Schema, trace.Surface, trace.Clock)
	}
	if trace.Capabilities.Mode != "dom-shim" || trace.Capabilities.Dimmed != "structural-class" ||
		trace.Capabilities.CameraMoved != "structural-attr" || trace.Capabilities.Chain != "rendered-edges" ||
		trace.Capabilities.Geometry != "unsupported" {
		t.Fatalf("unexpected capabilities: %+v", trace.Capabilities)
	}
	if len(trace.Frames) != wantActions {
		t.Fatalf("frame count=%d, want %d", len(trace.Frames), wantActions)
	}
	for i, f := range trace.Frames {
		if f.Seq != i || f.AtMs != wantAtMs[i] {
			t.Fatalf("frame[%d] seq=%d at_ms=%d, want seq=%d at_ms=%d", i, f.Seq, f.AtMs, i, wantAtMs[i])
		}
	}
	// Verify every frame observation has the exact 6 keys.
	var frameMaps []map[string]json.RawMessage
	if err := json.Unmarshal(rawMap["frames"], &frameMaps); err != nil {
		t.Fatalf("unmarshal frame maps: %v", err)
	}
	wantObs := map[string]bool{"owner": true, "chain": true, "focus": true, "sheets": true, "dimmed": true, "camera_moved": true}
	for i, fm := range frameMaps {
		var om map[string]json.RawMessage
		if err := json.Unmarshal(fm["observation"], &om); err != nil {
			t.Fatalf("frame[%d].observation invalid: %v", i, err)
		}
		if len(om) != len(wantObs) {
			t.Fatalf("frame[%d].observation key count=%d, want %d", i, len(om), len(wantObs))
		}
		for k := range wantObs {
			if _, ok := om[k]; !ok {
				t.Fatalf("frame[%d].observation missing key %q", i, k)
			}
		}
	}
	return trace
}

func TestContractProbe_StrictActionValidation(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
	}{
		{"unsupported_target_C", []byte(`[{"at_ms":0,"verb":"pointer_enter","target":"C"}]`)},
		{"unknown_verb", []byte(`[{"at_ms":0,"verb":"hover","target":"A"}]`)},
		{"duplicate_key", []byte(`[{"at_ms":0,"at_ms":0,"verb":"reset","target":"none"}]`)},
		{"unknown_field", []byte(`[{"at_ms":0,"verb":"reset","target":"none","extra":1}]`)},
		{"missing_field", []byte(`[{"at_ms":0,"verb":"reset"}]`)},
		{"backwards_time", []byte(`[{"at_ms":10,"verb":"reset","target":"none"},{"at_ms":5,"verb":"observe","target":"none"}]`)},
		{"oversized_payload", append([]byte(`[{"at_ms":0,"verb":"reset","target":"none"}]`), bytes.Repeat([]byte(" "), contractActionsMaxBytes)...)},
		{"bad_pair_reset_A", []byte(`[{"at_ms":0,"verb":"reset","target":"A"}]`)},
		{"bad_pair_observe_B", []byte(`[{"at_ms":0,"verb":"observe","target":"B"}]`)},
		{"bad_pair_enter_none", []byte(`[{"at_ms":0,"verb":"pointer_enter","target":"none"}]`)},
		{"bad_pair_focus_none", []byte(`[{"at_ms":0,"verb":"keyboard_focus","target":"none"}]`)},
		{"empty_array", []byte(`[]`)},
		{"float_at_ms", []byte(`[{"at_ms":1.0,"verb":"reset","target":"none"}]`)},
		{"exp_at_ms", []byte(`[{"at_ms":1e2,"verb":"reset","target":"none"}]`)},
		{"string_at_ms", []byte(`[{"at_ms":"0","verb":"reset","target":"none"}]`)},
		{"null_value", []byte(`[{"at_ms":0,"verb":null,"target":"none"}]`)},
		{"trailing_token", []byte(`[{"at_ms":0,"verb":"reset","target":"none"}] {}`)},
		{"invalid_utf8", []byte{0xff, '[', ']'}},
		{"too_many_actions", func() []byte {
			var buf bytes.Buffer
			buf.WriteByte('[')
			for i := 0; i < contractActionsMaxLen+1; i++ {
				if i > 0 {
					buf.WriteByte(',')
				}
				fmt.Fprintf(&buf, `{"at_ms":%d,"verb":"observe","target":"none"}`, i)
			}
			buf.WriteByte(']')
			return buf.Bytes()
		}()},
		{"over_max_ms", []byte(`[{"at_ms":60001,"verb":"observe","target":"none"}]`)},
		{"leading_zero_ms", []byte(`[{"at_ms":01,"verb":"observe","target":"none"}]`)},
		{"negative_zero_ms", []byte(`[{"at_ms":-0,"verb":"observe","target":"none"}]`)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := replayContractProductStrict(tc.payload); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestContractProbe_ObservationExtraction(t *testing.T) {
	cam := func(tx string, sl float64) *contractCameraSnapshot {
		return &contractCameraSnapshot{
			VPTransform: ptrStr(tx),
			ViewBox:     ptrStr("0 0 800 400"),
			Width:       ptrStr("800"),
			Height:      ptrStr("400"),
			MarginTop:   ptrStr("0px"),
			ScrollLeft:  ptrFloat(sl),
			ScrollTop:   ptrFloat(0),
		}
	}
	baseEdges := []string{"task:A->task:A1:handoff", "task:B->task:B1:handoff"}
	cleanSentinel := &contractSentinelSnapshot{
		Present:           true,
		HasDimmedClass:    ptrBool(false),
		SVGHasHoveringDim: ptrBool(false),
	}
	emptySheets := []contractRawSheet{}
	emptyHi := []string{}

	t.Run("clean_empty", func(t *testing.T) {
		obs := extractContractObservation(contractRawSnapshot{
			SurfacePresent:       true,
			SVGPresent:           true,
			OpenSheets:           &emptySheets,
			AllEdgeKeys:          &baseEdges,
			HighlightedEdges:     &emptyHi,
			ActiveElementNodeKey: ptrStr(""),
			Sentinel:             cleanSentinel,
			InitialCamera:        cam("scale(1.000)", 0),
			Camera:               cam("scale(1.000)", 0),
		})
		if obs.Owner == nil || *obs.Owner != "none" || obs.Chain == nil || *obs.Chain != "none" ||
			obs.Focus == nil || *obs.Focus != "none" || obs.Sheets == nil || *obs.Sheets != 0 ||
			obs.Dimmed == nil || *obs.Dimmed || obs.CameraMoved == nil || *obs.CameraMoved {
			t.Fatalf("unexpected clean observation: %+v", obs)
		}
	})

	t.Run("chain_independent_of_owner", func(t *testing.T) {
		sheetsA := []contractRawSheet{{Open: true, NodeKey: "task:A"}}
		obs := extractContractObservation(contractRawSnapshot{
			SurfacePresent:       true,
			SVGPresent:           true,
			OpenSheets:           &sheetsA,
			AllEdgeKeys:          &baseEdges,
			HighlightedEdges:     &emptyHi,
			ActiveElementNodeKey: ptrStr("task:A"),
			Sentinel:             cleanSentinel,
			InitialCamera:        cam("scale(1.000)", 0),
			Camera:               cam("scale(1.000)", 0),
		})
		if *obs.Owner != "A" || *obs.Chain != "none" || *obs.Focus != "A" || *obs.Sheets != 1 {
			t.Fatalf("chain must not copy owner: %+v", obs)
		}
	})

	t.Run("partial_mixed_other_missing", func(t *testing.T) {
		chainA2 := []string{"task:A->task:A1:handoff", "task:A1->task:A2:handoff"}
		chainB1 := []string{"task:B->task:B1:handoff"}
		all2 := []string{"task:A->task:A1:handoff", "task:A1->task:A2:handoff", "task:B->task:B1:handoff"}
		partialHi := []string{"task:A->task:A1:handoff"}
		obsPartial := extractContractObservationWithChains(contractRawSnapshot{
			SVGPresent: true, AllEdgeKeys: &all2, HighlightedEdges: &partialHi,
		}, chainA2, chainB1)
		if obsPartial.Chain == nil || *obsPartial.Chain != "partial" {
			t.Fatalf("want partial chain, got %+v", obsPartial.Chain)
		}

		mixedHi := []string{"task:A->task:A1:handoff", "task:B->task:B1:handoff"}
		obsMixed := extractContractObservation(contractRawSnapshot{
			SVGPresent: true, AllEdgeKeys: &baseEdges, HighlightedEdges: &mixedHi,
		})
		if obsMixed.Chain == nil || *obsMixed.Chain != "mixed" {
			t.Fatalf("want mixed chain, got %+v", obsMixed.Chain)
		}

		otherHi := []string{"task:S->task:X:handoff"}
		obsOther := extractContractObservation(contractRawSnapshot{
			SVGPresent: true, AllEdgeKeys: &baseEdges, HighlightedEdges: &otherHi,
		})
		if obsOther.Chain == nil || *obsOther.Chain != "other" {
			t.Fatalf("want other chain, got %+v", obsOther.Chain)
		}

		missingEdges := []string{"task:A->task:A1:handoff"}
		obsMissing := extractContractObservation(contractRawSnapshot{
			SVGPresent: true, AllEdgeKeys: &missingEdges, HighlightedEdges: &emptyHi,
		})
		if obsMissing.Chain == nil || *obsMissing.Chain != "missing" {
			t.Fatalf("want missing chain, got %+v", obsMissing.Chain)
		}
	})

	t.Run("multi_sheet_and_unmeasurable_nulls", func(t *testing.T) {
		multi := []contractRawSheet{
			{Open: true, NodeKey: "task:A"},
			{Open: true, NodeKey: "task:B"},
			{Open: false, NodeKey: "task:S"},
		}
		obs := extractContractObservation(contractRawSnapshot{
			SurfacePresent: true,
			SVGPresent:     true,
			OpenSheets:     &multi,
		})
		if obs.Owner == nil || *obs.Owner != "multi" || obs.Sheets == nil || *obs.Sheets != 2 {
			t.Fatalf("want multi-sheet count=2, got owner=%v sheets=%v", obs.Owner, obs.Sheets)
		}
		if obs.Chain != nil || obs.Focus != nil || obs.Dimmed != nil || obs.CameraMoved != nil {
			t.Fatalf("unmeasurable fields must be nil (JSON null), got %+v", obs)
		}
	})

	t.Run("camera_moved_and_dimmed_sentinel", func(t *testing.T) {
		obs := extractContractObservation(contractRawSnapshot{
			Sentinel: &contractSentinelSnapshot{
				Present:           true,
				HasDimmedClass:    ptrBool(true),
				SVGHasHoveringDim: ptrBool(false),
			},
			InitialCamera: cam("scale(1.000)", 0),
			Camera:        cam("scale(1.250)", 0),
		})
		if obs.Dimmed == nil || !*obs.Dimmed {
			t.Fatalf("want dimmed=true, got %v", obs.Dimmed)
		}
		if obs.CameraMoved == nil || !*obs.CameraMoved {
			t.Fatalf("want camera_moved=true, got %v", obs.CameraMoved)
		}

		obsScroll := extractContractObservation(contractRawSnapshot{
			Sentinel: &contractSentinelSnapshot{
				Present:           true,
				HasDimmedClass:    ptrBool(false),
				SVGHasHoveringDim: ptrBool(true),
			},
			InitialCamera: cam("scale(1.000)", 0),
			Camera:        cam("scale(1.000)", 12),
		})
		if obsScroll.Dimmed == nil || !*obsScroll.Dimmed || obsScroll.CameraMoved == nil || !*obsScroll.CameraMoved {
			t.Fatalf("want dimmed=true & camera_moved=true for scroll/hovering, got %+v", obsScroll)
		}
	})

	t.Run("empty_key_and_keyless_highlighted_edges", func(t *testing.T) {
		emptyAlone := []string{""}
		obsEmptyAlone := extractContractObservation(contractRawSnapshot{
			SVGPresent:              true,
			AllEdgeKeys:             &baseEdges,
			HighlightedEdges:        &emptyAlone,
			KeylessHighlightedEdges: 1,
		})
		if obsEmptyAlone.Chain == nil || *obsEmptyAlone.Chain != "unknown" {
			t.Fatalf("empty highlighted edge alone must be unknown (not none), got %+v", obsEmptyAlone.Chain)
		}

		aPlusEmpty := []string{"task:A->task:A1:handoff", ""}
		obsAPlusEmpty := extractContractObservation(contractRawSnapshot{
			SVGPresent:              true,
			AllEdgeKeys:             &baseEdges,
			HighlightedEdges:        &aPlusEmpty,
			KeylessHighlightedEdges: 1,
		})
		if obsAPlusEmpty.Chain == nil || *obsAPlusEmpty.Chain != "unknown" {
			t.Fatalf("A plus empty highlighted edge must be unknown (not A), got %+v", obsAPlusEmpty.Chain)
		}

		onlyAKey := []string{"task:A->task:A1:handoff"}
		obsKeylessCount := extractContractObservation(contractRawSnapshot{
			SVGPresent:              true,
			AllEdgeKeys:             &baseEdges,
			HighlightedEdges:        &onlyAKey,
			KeylessHighlightedEdges: 1,
		})
		if obsKeylessCount.Chain == nil || *obsKeylessCount.Chain != "unknown" {
			t.Fatalf("keyless highlighted edge alongside A must be unknown, got %+v", obsKeylessCount.Chain)
		}

		obsUnmeasurable := extractContractObservation(contractRawSnapshot{
			SVGPresent:              false,
			AllEdgeKeys:             &baseEdges,
			HighlightedEdges:        &emptyAlone,
			KeylessHighlightedEdges: 1,
		})
		if obsUnmeasurable.Chain != nil {
			t.Fatalf("unmeasurable SVG must yield nil chain, got %+v", obsUnmeasurable.Chain)
		}
	})
}

func ptrFloat(f float64) *float64 { return &f }

func TestContractProbe_ResetAndClockInvariants(t *testing.T) {
	if jsBin, _ := findJSRuntime(); jsBin == "" {
		t.Skip("no local JS runtime found on PATH")
	}
	actions := []byte(`[
		{"at_ms":0,"verb":"reset","target":"none"},
		{"at_ms":0,"verb":"pointer_enter","target":"B"},
		{"at_ms":249,"verb":"observe","target":"none"},
		{"at_ms":250,"verb":"observe","target":"none"},
		{"at_ms":260,"verb":"reset","target":"none"},
		{"at_ms":300,"verb":"pointer_enter","target":"A"},
		{"at_ms":350,"verb":"reset","target":"none"},
		{"at_ms":700,"verb":"observe","target":"none"}
	]`)
	out := replayContractProduct(t, actions)
	trace := validateContractTraceForTest(t, out, 8, []int64{0, 0, 249, 250, 260, 300, 350, 700})

	// Before 250ms, hover B timer must not have fired.
	if *trace.Frames[1].Observation.Owner != "none" || *trace.Frames[2].Observation.Owner != "none" {
		t.Fatalf("hover B opened prematurely: f1=%+v f2=%+v", trace.Frames[1].Observation, trace.Frames[2].Observation)
	}
	// At 250ms, hover B timer fires and highlights chain B from rendered edges.
	if *trace.Frames[3].Observation.Owner != "B" || *trace.Frames[3].Observation.Chain != "B" || *trace.Frames[3].Observation.Sheets != 1 {
		t.Fatalf("hover B did not open cleanly at 250ms: %+v", trace.Frames[3].Observation)
	}
	// Reset at 260 clears B; reset at 350 cancels pending A timer so t=700 stays clean.
	if *trace.Frames[4].Observation.Owner != "none" || *trace.Frames[4].Observation.Chain != "none" {
		t.Fatalf("reset at 260 did not clear scene: %+v", trace.Frames[4].Observation)
	}
	if *trace.Frames[7].Observation.Owner != "none" || *trace.Frames[7].Observation.Chain != "none" {
		t.Fatalf("reset at 350 did not cancel pending timer: %+v", trace.Frames[7].Observation)
	}
}

func TestContractProbe_Replay(t *testing.T) {
	if jsBin, _ := findJSRuntime(); jsBin == "" {
		t.Skip("no local JS runtime found on PATH")
	}
	actionsPath := os.Getenv("NECTERE_CONTRACT_ACTIONS")
	traceOutPath := os.Getenv("NECTERE_CONTRACT_TRACE_OUT")

	var actionsJSON []byte
	var err error
	if actionsPath != "" {
		actionsJSON, err = os.ReadFile(actionsPath)
		if err != nil {
			t.Fatalf("read NECTERE_CONTRACT_ACTIONS: %v", err)
		}
	} else {
		actionsJSON = []byte(`[
			{"at_ms":0,"verb":"reset","target":"none"},
			{"at_ms":0,"verb":"pointer_enter","target":"A"},
			{"at_ms":250,"verb":"observe","target":"none"},
			{"at_ms":260,"verb":"pointer_leave","target":"A"}
		]`)
	}

	actions, err := parseContractActionsStrict(actionsJSON)
	if err != nil {
		t.Fatalf("invalid actionsJSON: %v", err)
	}
	wantAtMs := make([]int64, len(actions))
	for i, a := range actions {
		wantAtMs[i] = a.AtMs
	}

	out := replayContractProduct(t, actionsJSON)
	validateContractTraceForTest(t, out, len(actions), wantAtMs)

	if traceOutPath != "" {
		if err := os.MkdirAll(filepath.Dir(traceOutPath), 0o755); err != nil {
			t.Fatalf("mkdir trace out: %v", err)
		}
		if err := os.WriteFile(traceOutPath, out, 0o600); err != nil {
			t.Fatalf("write NECTERE_CONTRACT_TRACE_OUT: %v", err)
		}
	}
}

func TestContractProbe_KeylessHighlightedEdgeDOM(t *testing.T) {
	jsBin, jsName := findJSRuntime()
	if jsBin == "" {
		t.Skip("no local JS runtime found on PATH")
	}
	actions := []contractAction{
		{AtMs: 0, Verb: "reset", Target: "none"},
		{AtMs: 0, Verb: "keyboard_focus", Target: "A"},
		{AtMs: 10, Verb: "keyboard_blur", Target: "A"},
	}
	for _, tc := range []struct {
		name   string
		edgeJS string
	}{
		{
			name: "missing_data_edge_key_attr",
			edgeJS: `
const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');
g.setAttribute('class', 'g-edge is-highlighted');
layer.appendChild(g);
`,
		},
		{
			name: "empty_data_edge_key_attr",
			edgeJS: `
const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');
g.setAttribute('class', 'g-edge is-highlighted');
g.setAttribute('data-edge-key', '');
layer.appendChild(g);
`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hook := `
(function() {
  const N = window.__nectere;
  const prevCreate = N.graph.createGraphController;
  N.graph.createGraphController = (opts) => {
    const ctrl = prevCreate(opts);
    return {
      ...ctrl,
      update(payload, uopts) {
        ctrl.update(payload, uopts);
        const layer = opts.svg && opts.svg.querySelector('.g-edges');
        if (layer && !layer.querySelector('.contract-test-keyless')) {
          ` + tc.edgeJS + `
          g.classList.add('contract-test-keyless');
        }
      },
    };
  };
})();
`
			raw, err := runContractProductJSWithHook(jsBin, jsName, actions, hook)
			if err != nil {
				t.Fatalf("runContractProductJSWithHook: %v", err)
			}
			if len(raw.Snapshots) != len(actions) {
				t.Fatalf("snapshots=%d, want %d", len(raw.Snapshots), len(actions))
			}
			// Frame 0 (reset): keyless/empty highlighted edge alone must be unknown (never none).
			obs0 := extractContractObservation(raw.Snapshots[0])
			if obs0.Chain == nil || *obs0.Chain != "unknown" {
				t.Fatalf("frame 0 keyless highlighted edge alone: want chain=unknown, got %+v (raw=%+v)", obs0.Chain, raw.Snapshots[0].HighlightedEdges)
			}
			// Frame 1 (focus A): chain A + keyless/empty highlighted edge must be unknown (never A).
			obs1 := extractContractObservation(raw.Snapshots[1])
			if obs1.Chain == nil || *obs1.Chain != "unknown" {
				t.Fatalf("frame 1 A + keyless highlighted edge: want chain=unknown, got %+v (raw=%+v)", obs1.Chain, raw.Snapshots[1].HighlightedEdges)
			}
			// Frame 2 (blur A): back to keyless/empty highlighted edge alone -> unknown.
			obs2 := extractContractObservation(raw.Snapshots[2])
			if obs2.Chain == nil || *obs2.Chain != "unknown" {
				t.Fatalf("frame 2 keyless highlighted edge after blur: want chain=unknown, got %+v", obs2.Chain)
			}
		})
	}
}

func TestContractProbe_ZeroDelayCallbackOnReset(t *testing.T) {
	jsBin, jsName := findJSRuntime()
	if jsBin == "" {
		t.Skip("no local JS runtime found on PATH")
	}
	actions := []contractAction{
		{AtMs: 0, Verb: "reset", Target: "none"},
		{AtMs: 1, Verb: "observe", Target: "none"},
	}
	hook := `
(function() {
  const N = window.__nectere;
  const prevCreate = N.graph.createGraphController;
  N.graph.createGraphController = (opts) => {
    const ctrl = prevCreate(opts);
    return {
      ...ctrl,
      update(payload, uopts) {
        ctrl.update(payload, uopts);
        // Zero-delay callback due now at reset (t=0) must run before reset snapshot.
        setTimeout(() => {
          const s = opts.svg && opts.svg.querySelector('[data-node-key="task:S"]');
          if (s) s.classList.add('is-dimmed');
        }, 0);
        // 1ms callback must NOT run during reset (only when clock advances to 1ms).
        setTimeout(() => {
          const e = opts.svg && opts.svg.querySelector('[data-edge-key="task:A->task:A1:handoff"]');
          if (e) e.classList.add('is-highlighted');
        }, 1);
      },
    };
  };
})();
`
	raw, err := runContractProductJSWithHook(jsBin, jsName, actions, hook)
	if err != nil {
		t.Fatalf("runContractProductJSWithHook: %v", err)
	}
	if len(raw.Snapshots) != len(actions) {
		t.Fatalf("snapshots=%d, want %d", len(raw.Snapshots), len(actions))
	}
	obs0 := extractContractObservation(raw.Snapshots[0])
	if obs0.Dimmed == nil || !*obs0.Dimmed {
		t.Fatalf("zero-delay callback during reset remount was not drained before reset snapshot: dimmed=%v", obs0.Dimmed)
	}
	if obs0.Chain == nil || *obs0.Chain != "none" {
		t.Fatalf("1ms future callback must not fire during reset: chain=%v", obs0.Chain)
	}
	obs1 := extractContractObservation(raw.Snapshots[1])
	if obs1.Chain == nil || *obs1.Chain != "A" {
		t.Fatalf("1ms callback did not fire at at_ms=1: chain=%v", obs1.Chain)
	}
}
