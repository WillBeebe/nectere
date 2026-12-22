package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

func TestDecisionCardsRegistration_AssetsManifestAndBothJSBundles(t *testing.T) {
	iCards := slices.Index(appJSModules, "assets/js/05_decision_cards.js")
	iEvents := slices.Index(appJSModules, "assets/js/05_swarm_events.js")
	if iCards < 0 || iEvents < 0 || iCards >= iEvents {
		t.Fatalf("expected 05_decision_cards.js before 05_swarm_events.js in appJSModules, got cards=%d events=%d", iCards, iEvents)
	}

	var coreChunk []string
	for _, c := range appJSChunkManifest {
		if c.name == "app-core.js" {
			coreChunk = c.modules
			break
		}
	}
	iCoreCards := slices.Index(coreChunk, "assets/js/05_decision_cards.js")
	iCoreEvents := slices.Index(coreChunk, "assets/js/05_swarm_events.js")
	if iCoreCards < 0 || iCoreEvents < 0 || iCoreCards >= iCoreEvents {
		t.Fatalf("expected 05_decision_cards.js before 05_swarm_events.js in app-core.js chunk, got cards=%d events=%d", iCoreCards, iCoreEvents)
	}

	t.Setenv("NECTERE_LIVE_ASSETS", "0")
	h := newServerTestHarness(t, false)

	// Verify index.html contains the AuxPane toggle button and read-only mount section.
	idxRec := h.doRec(http.MethodGet, "/", nil, "")
	if idxRec.Code != http.StatusOK {
		t.Fatalf("GET / status=%d", idxRec.Code)
	}
	idxHTML := idxRec.Body.String()
	assertContainsAll(t, "index.html", idxHTML,
		`id="sw-decision-cards-toggle"`,
		`aria-expanded="false"`,
		`aria-controls="sw-decision-cards"`,
		`id="sw-decision-cards"`,
		`aria-label="Turn decision cards"`,
		`<script src="/app-core.js"></script>`,
	)

	// Verify both monolithic /app.js and chunked /app-core.js serve 200 + ETag + 304 and include registered symbols.
	for _, bundlePath := range []string{"/app.js", "/app-core.js"} {
		rec := h.doRec(http.MethodGet, bundlePath, nil, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status=%d", bundlePath, rec.Code)
		}
		etag := rec.Header().Get("ETag")
		if etag == "" {
			t.Fatalf("GET %s missing ETag", bundlePath)
		}
		body := rec.Body.String()
		assertContainsAll(t, bundlePath, body,
			"nectere/turnloop-decision-cards/v1",
			"getSwarmDecisionCards",
			"getSwarmDecisionCardDetail",
			"syncDecisionCardsPanel",
			"openDecisionCards",
		)
		req304, _ := http.NewRequest(http.MethodGet, bundlePath, nil)
		req304.Header.Set("If-None-Match", etag)
		rec304 := h.doRecWithReq(req304)
		if rec304.Code != http.StatusNotModified {
			t.Fatalf("GET %s with If-None-Match status=%d, want 304", bundlePath, rec304.Code)
		}
	}
}

func (h *serverTestHarness) doRecWithReq(req *http.Request) *responseRec {
	rec := newResponseRec()
	h.Handler.ServeHTTP(rec, req)
	return rec
}

type responseRec struct {
	hdr  http.Header
	Code int
	Body bytes.Buffer
}

func newResponseRec() *responseRec                 { return &responseRec{hdr: make(http.Header), Code: http.StatusOK} }
func (r *responseRec) Header() http.Header         { return r.hdr }
func (r *responseRec) WriteHeader(code int)        { r.Code = code }
func (r *responseRec) Write(p []byte) (int, error) { return r.Body.Write(p) }

func TestDecisionCardsRegistration_RealRoutesAuthCrossSwarmRedactionAndSSE(t *testing.T) {
	iss, err := execauth.NewIssuer("dc-register-exec-key-test-0123456789")
	srvMust(t, err)

	h := newServerTestHarness(t, true, func(cfg *Config) {
		cfg.Token = "tok-dc-register"
		cfg.MCP = &mcp.Executor{ExecAuth: iss, Token: cfg.Token}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	snapA := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Swarm Alpha Registered",
		GoalPurpose:       "Verify production decision-cards route registration",
		CoordinatorConvID: "conv-reg-a",
	})
	snapB := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Swarm Beta Registered",
		GoalPurpose:       "Verify cross-swarm isolation on production routes",
		CoordinatorConvID: "conv-reg-b",
	})

	pathA := "/api/swarms/" + snapA.SwarmID + "/decision-cards"
	pathB := "/api/swarms/" + snapB.SwarmID + "/decision-cards"

	// 1. Auth & method enforcement on the real (*Server).routes() mux.
	if rec := h.doRec(http.MethodGet, pathA, nil, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated GET %s, got %d", pathA, rec.Code)
	}
	if rec := h.doRec(http.MethodPost, pathA, nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 POST %s, got %d", pathA, rec.Code)
	}
	if rec := h.doRec(http.MethodGet, "/api/swarms/no-such-swarm/decision-cards", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 unknown swarm, got %d", rec.Code)
	}

	// Real member-scoped exec bearer token must be rejected fail-closed with 403.
	wA := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-reg-a", Name: "w-exec-1", Role: swarm.RoleWorker, Brief: "Exec guard",
	})
	execTok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:        snapA.SwarmID,
		MemberName:     wA.Name,
		PublicID:       wA.PublicID,
		ConversationID: wA.ConversationID,
		Role:           string(swarm.RoleWorker),
		TTL:            5 * time.Minute,
	})
	srvMust(t, err)
	for _, target := range []string{pathA, pathA + "/dec-any"} {
		for _, hdr := range []struct{ k, v string }{
			{execauth.HeaderExecToken, execTok},
			{"Authorization", "Bearer " + execTok},
		} {
			req, _ := http.NewRequest(http.MethodGet, target, nil)
			req.Header.Set(hdr.k, hdr.v)
			rec := h.doRecWithReq(req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("expected 403 for exec token via %s on %s, got %d (%s)", hdr.k, target, rec.Code, rec.Body.String())
			}
		}
	}

	// 2. Disabled turn-loop state via real routes: 200 Available:false, ETag/304, HEAD, detail 503.
	recDis := h.doRec(http.MethodGet, pathA, nil)
	if recDis.Code != http.StatusOK {
		t.Fatalf("GET %s disabled status=%d body=%s", pathA, recDis.Code, recDis.Body.String())
	}
	var disResp DecisionCardsResponse
	srvMust(t, json.Unmarshal(recDis.Body.Bytes(), &disResp))
	if disResp.Available || !disResp.ReadOnly || disResp.UnavailableReason != "turnloop_disabled" || len(disResp.CoverageGaps) == 0 {
		t.Fatalf("unexpected disabled payload via real route: %+v", disResp)
	}
	etagDis := recDis.Header().Get("ETag")
	if etagDis == "" {
		t.Fatal("missing ETag on disabled decision-cards response")
	}
	req304, _ := h.buildReq(http.MethodGet, pathA, nil)
	req304.Header.Set("If-None-Match", etagDis)
	if rec304 := h.doRecWithReq(req304); rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 on matching ETag, got %d", rec304.Code)
	}
	if recHead := h.doRec(http.MethodHead, pathA, nil); recHead.Code != http.StatusOK || recHead.Body.Len() != 0 || recHead.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("HEAD %s mismatch: code=%d len=%d hdr=%q", pathA, recHead.Code, recHead.Body.Len(), recHead.Header().Get("X-Uncompressed-Bytes"))
	}
	if recDetDis := h.doRec(http.MethodGet, pathA+"/dec-disabled", nil); recDetDis.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 detail when turnloop disabled, got %d", recDetDis.Code)
	}

	// 3. Enable live TurnLoop, record isolated decisions for Swarm A and Swarm B, verify cross-swarm redaction & SSE.
	baseUTC := time.Date(2026, 12, 20, 15, 0, 0, 0, time.UTC)
	clk := contract.NewFakeClock(baseUTC, "boot-reg-01")
	_, err = h.Swarms.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(h.DataDir, "tl-register.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
	})
	srvMust(t, err)

	evStore := h.Swarms.TurnLoopEvidence()
	snapTurnA, batchTurnA := makeCustomTestDecision(snapA.SwarmID, "dec-reg-a1", "cogitamus-v5", 1, "", "alpha safe summary", baseUTC.Add(time.Second))
	snapTurnB, batchTurnB := makeCustomTestDecision(snapB.SwarmID, "dec-reg-b1", "cogitamus-v5", 1, "", "beta private summary", baseUTC.Add(2*time.Second))
	srvMust(t, evStore.RecordDecision(context.Background(), snapTurnA, batchTurnA))
	srvMust(t, evStore.RecordDecision(context.Background(), snapTurnB, batchTurnB))

	recA := h.doRec(http.MethodGet, pathA+"?limit=50", nil)
	if recA.Code != http.StatusOK {
		t.Fatalf("GET %s live status=%d body=%s", pathA, recA.Code, recA.Body.String())
	}
	rawA := recA.Body.String()
	for _, leak := range []string{snapA.SwarmID, snapB.SwarmID, "dec-reg-b1", "beta private summary", "conv-reg-a", "conv-reg-b"} {
		if strings.Contains(rawA, leak) {
			t.Fatalf("live route leaked %q into Swarm A payload: %s", leak, rawA)
		}
	}
	var respA DecisionCardsResponse
	srvMust(t, json.Unmarshal(recA.Body.Bytes(), &respA))
	if !respA.Available || !respA.ReadOnly || len(respA.Cards) != 1 || respA.Cards[0].DecisionID != "dec-reg-a1" || len(respA.Timeline) != 1 || respA.RetainedTurnCount != 1 {
		t.Fatalf("unexpected Swarm A payload: %+v", respA)
	}
	if err := evidence.AuditPublicPayload(respA); err != nil {
		t.Fatalf("AuditPublicPayload(respA): %v", err)
	}

	// Cross-swarm detail lookup must return 404; own detail returns 200 with all 8 checks; invalid ID returns 400.
	if recCross := h.doRec(http.MethodGet, pathA+"/dec-reg-b1", nil); recCross.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for Swarm B detail via Swarm A route, got %d", recCross.Code)
	}
	if recBad := h.doRec(http.MethodGet, pathA+"/bad..id", nil); recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 invalid decision_id, got %d", recBad.Code)
	}
	recDetA := h.doRec(http.MethodGet, pathA+"/dec-reg-a1", nil)
	if recDetA.Code != http.StatusOK {
		t.Fatalf("expected 200 for Swarm A detail, got %d: %s", recDetA.Code, recDetA.Body.String())
	}
	var detA DecisionCardDetailResponse
	srvMust(t, json.Unmarshal(recDetA.Body.Bytes(), &detA))
	if !detA.ReadOnly || detA.Detail.Card.DecisionID != "dec-reg-a1" || len(detA.Detail.Dispositions) != 8 {
		t.Fatalf("unexpected Swarm A detail: %+v", detA)
	}

	// Verify Swarm B gets only its own decision card.
	recB := h.doRec(http.MethodGet, pathB, nil)
	if recB.Code != http.StatusOK {
		t.Fatalf("GET %s live status=%d", pathB, recB.Code)
	}
	var respB DecisionCardsResponse
	srvMust(t, json.Unmarshal(recB.Body.Bytes(), &respB))
	if len(respB.Cards) != 1 || respB.Cards[0].DecisionID != "dec-reg-b1" || len(respB.Timeline) != 1 {
		t.Fatalf("unexpected Swarm B payload: %+v", respB)
	}

	// 4. Verify NotifyDecisionCard publishes a coalesced SSE event with zero extra inference calls.
	ts := mustLiveServer(t, h.Handler)
	sse := openSSEStream(t, ts.Client(), ts.URL, h.Token, 5*time.Second)
	defer sse.close()
	waitActiveCount(t, h.Srv.events, 1, 2*time.Second)
	h.Srv.NotifyDecisionCard(snapA.SwarmID)
	evName, evData, err := readSSEEvent(t, sse.br)
	if err != nil {
		t.Fatalf("readSSEEvent: %v", err)
	}
	if evName != "swarm" || !strings.Contains(evData, snapA.SwarmID) || !strings.Contains(evData, "decision_card") {
		t.Fatalf("unexpected decision SSE event: event=%q data=%q", evName, evData)
	}

	if stats, ok := h.Swarms.TurnLoopStats(); !ok || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("expected 0 extra inference calls from read-only routes/SSE, got ok=%v stats=%+v", ok, stats)
	}
}

func TestDecisionCardsRegistration_AuxPaneMountSwitchDisabledAndBoundedUpdates(t *testing.T) {
	prelude := jsDOMShim + `
let intervalCount = 0;
let nextTimerId = 1;
const clearedTimers = new Set();
globalThis.setInterval = () => { intervalCount += 1; return intervalCount; };
globalThis.setTimeout = (fn, ms) => {
  const id = nextTimerId++;
  if ((Number(ms) || 0) <= 50) {
    Promise.resolve().then(() => { if (!clearedTimers.has(id)) fn(); });
  }
  return id;
};
globalThis.clearTimeout = (id) => { clearedTimers.add(id); };
globalThis.AbortController = class {
  constructor() {
    const ls = [];
    this._ls = ls;
    this.signal = {
      aborted: false,
      addEventListener(ev, fn) { if (ev === 'abort' && typeof fn === 'function') ls.push(fn); },
      removeEventListener(ev, fn) { const i = ls.indexOf(fn); if (i >= 0) ls.splice(i, 1); },
    };
  }
  abort() {
    if (this.signal.aborted) return;
    this.signal.aborted = true;
    for (const fn of this._ls.slice()) fn();
  }
};

function makeRichNode(id, tagName, cls) {
  const attrs = {};
  const listeners = {};
  let ownText = '';
  const node = {
    id: id || '',
    tagName: String(tagName || 'div').toLowerCase(),
    children: [],
    parentNode: null,
    ownerDocument: null,
    dataset: {},
    style: {},
    hidden: false,
    listeners,
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    setAttribute(k, v) {
      const sv = String(v);
      attrs[k] = sv;
      if (k === 'id') node.id = sv;
      if (k === 'class') node.classList = makeClassList(sv);
      if (k === 'hidden') node.hidden = true;
    },
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
    removeAttribute(k) { delete attrs[k]; if (k === 'hidden') node.hidden = false; },
    append(...items) {
      for (const item of items) {
        if (item === null || item === undefined) continue;
        item.parentNode = node;
        node.children.push(item);
      }
    },
    appendChild(item) { node.append(item); return item; },
    removeChild(item) {
      const i = node.children.indexOf(item);
      if (i >= 0) { node.children.splice(i, 1); item.parentNode = null; }
      return item;
    },
    replaceChildren(...items) {
      node.children.forEach((c) => { c.parentNode = null; });
      node.children = [];
      node.append(...items);
    },
    click() {
      const ev = { target: node, stopPropagation() {}, preventDefault() {} };
      (listeners.click || []).slice().forEach((fn) => fn(ev));
      if (typeof node.onclick === 'function') node.onclick(ev);
    },
    dispatchEvent(ev) {
      const type = ev && ev.type ? ev.type : '';
      let cur = node;
      while (cur) {
        (cur.listeners[type] || []).slice().forEach((fn) => fn(ev));
        cur = cur.parentNode;
      }
    },
    focus() { if (node.ownerDocument) node.ownerDocument.activeElement = node; },
    closest: () => null,
    querySelector: () => null,
    querySelectorAll: () => [],
  };
  node.classList = makeClassList(cls || '');
  Object.defineProperty(node, 'className', {
    get: () => node.classList.toString(),
    set: (v) => { node.classList = makeClassList(v); attrs['class'] = node.className; },
  });
  Object.defineProperty(node, 'firstChild', { get: () => node.children[0] || null });
  Object.defineProperty(node, 'textContent', {
    get: () => ownText + node.children.map((c) => c.textContent).join(' '),
    set: (v) => { ownText = String(v ?? ''); node.children = []; },
  });
  return node;
}

function walkNodes(root, pred, out = []) {
  if (!root) return out;
  if (pred(root)) out.push(root);
  for (const c of (root.children || [])) walkNodes(c, pred, out);
  return out;
}

const elsById = {};
const doc = {
  activeElement: null,
  hidden: false,
  getElementById(id) { return elsById[id] || null; },
  querySelectorAll: () => [],
  createElement(tag) { const n = makeRichNode('', tag, ''); n.ownerDocument = doc; return n; },
  createElementNS(_ns, tag) { const n = makeRichNode('', tag, ''); n.ownerDocument = doc; return n; },
  addEventListener() {},
};
globalThis.document = doc;
function regEl(id, tag, cls) {
  const n = makeRichNode(id, tag, cls);
  n.ownerDocument = doc;
  elsById[id] = n;
  return n;
}
regEl('tab-swarm', 'section', 'active');
regEl('subtab-overview', 'div', 'subtab-panel active');
regEl('sw-decision-cards-toggle', 'button', 'btn-ghost btn-sm hidden');
regEl('sw-decision-cards', 'section', 'details-drawer hidden');
regEl('sw-ov-graph-view', 'div', 'graph-surface');
regEl('sw-ov-list-view', 'div', 'flat-list hidden');
regEl('swarm-graph-box', 'div', 'graph-viewport');
regEl('workspace-graph-box', 'div', 'ws-graph-viewport hidden');
regEl('sw-ov-right-pill', 'div', 'graph-glass-pill hidden');
regEl('btn-ws-clear-focus', 'button', 'hidden');
regEl('btn-sw-contextual', 'button', 'hidden');
regEl('sw-inspector-panel', 'aside', 'hidden');
regEl('sw-step-bar', 'div', 'hidden');
regEl('sw-summary-text', 'span', '');
regEl('sw-summary-elapsed', 'span', 'hidden');
regEl('sw-summary-agents', 'span', 'hidden');
regEl('sw-summary-peers', 'span', 'hidden');

const fetchLog = [];
let nextFetchImpl = null;
globalThis.fetch = async (url, opts = {}) => {
  const method = String(opts.method || 'GET').toUpperCase();
  const rec = { url: String(url), method, headers: opts.headers || {}, signal: opts.signal || null };
  fetchLog.push(rec);
  if (!nextFetchImpl) throw new Error('unexpected fetch: ' + url);
  return nextFetchImpl(rec);
};
globalThis.location = { href: 'http://127.0.0.1:7777/?view=aux', search: '?view=aux', origin: 'http://127.0.0.1:7777', protocol: 'http:' };

window.__nectere = {
  ui: { closeAllPopovers() {}, showToast() {}, setAuthExpired() {}, getProgressStyle: () => 'breakout', getModelIconPack: () => 'elements', getGraphOrientation: () => 'TD', getUIScale: () => 'auto' },
  graph: { create: () => ({ update() {}, resize() {}, setSelectedKey() {}, focusNode() {}, setOrientation() {}, clearLayers() {}, releaseTransient() {}, reflow() {}, clearManualOrientation() {} }) },
};
`

	body := `
runPromise((async () => {
  const N = window.__nectere;
  assert(N.api && typeof N.api.getSwarmDecisionCards === 'function' && typeof N.api.getSwarmDecisionCardDetail === 'function', '02_api.js registered decision card GET helpers');
  assert(N.decisionCards && typeof N.decisionCards.attach === 'function', '05_decision_cards.js registered');
  assert(N.swarm && typeof N.swarm.openDecisionCards === 'function' && typeof N.swarm.closeDecisionCards === 'function', '05_swarm_events.js registered AuxPane hooks');

  const C = N._swarmInternals;
  N.state = {
    swarmsLoaded: true, swarms: [], activeSwarm: null, selectedSwarmId: null,
    overviewMode: 'list', graphScope: 'swarm', activeSubTab: 'overview',
    swarmDetailsOpen: false, expandedMembers: new Set(),
  };
  N.swarm.bindEvents();
  const baseIntervals = intervalCount;

  const makeSwarm = (id, seq, extra = {}) => ({
    swarm_id: id, title: 'Swarm ' + id, status: 'active', board_seq: seq, updated_at: '2026-12-20T15:00:0' + seq + 'Z',
    task_order: [], tasks: {}, accord_order: [], accords: {}, members: {}, attention: [], ...extra,
  });
  const makeResp = (status, bodyObj, etag) => ({
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (String(k).toLowerCase() === 'etag' ? (etag || '') : (String(k).toLowerCase() === 'content-type' ? 'application/json' : '')) },
    json: async () => bodyObj,
  });

  // 1. Collapsed local swarm: toggle visible, panel hidden, ZERO implicit fetches and ZERO polling intervals.
  const swA1 = makeSwarm('swarm-a', 1);
  N.state.activeSwarm = swA1;
  N.state.selectedSwarmId = swA1.swarm_id;
  C.renderSwarmOverview(true);
  const toggleBtn = elsById['sw-decision-cards-toggle'];
  const panelEl = elsById['sw-decision-cards'];
  assert(!toggleBtn.classList.contains('hidden') && toggleBtn.getAttribute('aria-expanded') === 'false', 'local swarm shows collapsed Decisions toggle');
  assert(panelEl.classList.contains('hidden'), 'decision cards section hidden while collapsed');
  assert(fetchLog.length === 0, 'zero implicit fetches while collapsed');
  assert(intervalCount === baseIntervals, 'zero polling intervals added by decision cards');

  // 2. Open on disabled turn-loop state + verify 02_api.js ETag 304 unwrapping.
  const disabledPayload = {
    schema_version: N.decisionCards.SCHEMA_VERSION,
    available: false,
    unavailable_reason: 'turnloop_disabled',
    read_only: true,
    swarm_cohort: 'cohort-aaaa-1111',
    revision: 0,
    history_bounded: true,
    history_limit: 50,
    cards: [],
    timeline: [],
    coverage_gaps: [{ runtime: 'codex', role: 'worker', coverage_gap: true, gap_reason: 'missing_hooks', observed_turns: 0, evaluated_all_eight: 0 }],
  };
  const flush = async () => { for (let i = 0; i < 20; i += 1) await Promise.resolve(); };
  let disabledCalls = 0;
  nextFetchImpl = async (rec) => {
    disabledCalls += 1;
    if (disabledCalls === 1) return makeResp(200, disabledPayload, '"etag-dis-1"');
    assert(rec.headers['If-None-Match'] === '"etag-dis-1"', '02_api.js sends ETag If-None-Match');
    return makeResp(304, null, '"etag-dis-1"');
  };
  toggleBtn.click();
  await flush();
  assert(toggleBtn.getAttribute('aria-expanded') === 'true' && !panelEl.classList.contains('hidden'), 'clicking toggle opens AuxPane panel');
  assert(fetchLog.length === 1 && fetchLog[0].url === '/api/swarms/swarm-a/decision-cards?limit=50' && fetchLog[0].method === 'GET', 'single bounded GET on open');
  assert(panelEl.textContent.includes('Native Turn Loop Unavailable') && panelEl.textContent.includes('codex/worker: gap'), 'disabled state rendered cleanly (got: ' + panelEl.textContent + ')');

  // Calling renderSwarmOverview again with identical board_seq must NOT issue duplicate polling requests.
  C.renderSwarmOverview(false);
  await flush();
  assert(fetchLog.length === 1, 'no duplicate fetch when board_seq/updated_at unchanged');

  // Direct 02_api.js ETag 304 unwrap check returns cached payload object, never {_notModified: true}.
  const cachedRes = await N.api.getSwarmDecisionCards('swarm-a', { limit: 50 });
  assert(cachedRes && cachedRes.unavailable_reason === 'turnloop_disabled' && !cachedRes._notModified, '02_api.js unwraps 304 response cleanly');

  // 3. Bounded delta update on SSE / board_seq advance (5+60 card) + lazy detail GET.
  const payloadA = N.decisionCards.exampleFivePlusSixty();
  nextFetchImpl = async (rec) => {
    if (rec.url.includes('/decision-cards/dec-5p60-1b')) {
      const c = payloadA.cards[0];
      return makeResp(200, {
        schema_version: N.decisionCards.SCHEMA_VERSION, read_only: true, swarm_cohort: payloadA.swarm_cohort, revision: 147,
        detail: { seq: 147, evaluated_at: c.evaluated_at, card: c.card, dispositions: c.card.dispositions, actions: [], outcomes: [], why_not_expanded: c.why_not_expanded, rendered_text: 'COGITAMUS Turn 147' },
      }, '"etag-det-a"');
    }
    return makeResp(200, payloadA, '"etag-a-147"');
  };
  N.state.activeSwarm = makeSwarm('swarm-a', 2);
  C.renderSwarmOverview(false);
  await flush();
  assert(panelEl.textContent.includes('5 active') && panelEl.textContent.includes('60 additional openings') && panelEl.textContent.includes('Workforce: act'), '5+60 rendered inside AuxPane mount');

  // Advance board_seq again -> delta query carries since_seq=147 (bounded delta update).
  const fetchCountBeforeDelta = fetchLog.length;
  N.state.activeSwarm = makeSwarm('swarm-a', 3);
  C.renderSwarmOverview(false);
  await flush();
  assert(fetchLog.length === fetchCountBeforeDelta + 1 && fetchLog[fetchLog.length - 1].url.includes('since_seq=147') && fetchLog[fetchLog.length - 1].url.includes('limit=50'), 'subsequent refresh uses bounded since_seq delta');

  // Expand a turn card -> closeDetails() does NOT prematurely close panel while inner turn is expanded.
  const cardToggle = walkNodes(panelEl, (n) => n.tagName === 'button' && n.getAttribute('data-decision-id') === 'dec-5p60-1b')[0];
  cardToggle.click();
  await flush();
  assert(N.swarm.closeDetails() === false && N.swarm.isDecisionCardsOpen(), 'closeDetails defers while inner turn detail is expanded');

  // 4. Visibility-boundary interruption on swarm switch (Swarm A -> Swarm B):
  //    In-flight Swarm A request aborts; late Swarm A resolution is ignored; Swarm B renders cleanly.
  let resolveStaleA = null;
  let staleSignalA = null;
  const payloadB = N.decisionCards.exampleFivePlusSixty();
  payloadB.swarm_cohort = 'cohort-bbbb-2222';
  payloadB.revision = 202;
  payloadB.cards[0].seq = 202;
  payloadB.cards[0].decision_id = 'dec-swarm-b-202';
  payloadB.cards[0].turn_sequence = 202;
  payloadB.cards[0].card.decision_id = 'dec-swarm-b-202';
  payloadB.cards[0].card.turn_sequence = 202;
  payloadB.cards[0].outcome_summary = 'Swarm B clean observed outcome';
  payloadB.cards[0].card.outcome_summary = 'Swarm B clean observed outcome';

  let failBOnce = true;
  nextFetchImpl = (rec) => {
    if (rec.url.includes('/api/swarms/swarm-a/')) {
      staleSignalA = rec.signal;
      return new Promise((resolve) => { resolveStaleA = () => resolve(makeResp(200, payloadA, '"etag-stale-a"')); });
    }
    if (rec.url.includes('/api/swarms/swarm-b/')) {
      if (failBOnce) {
        failBOnce = false;
        return Promise.reject(new Error('transient pre-visibility error'));
      }
      return Promise.resolve(makeResp(200, payloadB, '"etag-b-202"'));
    }
    throw new Error('unexpected url ' + rec.url);
  };

  N.state.activeSwarm = makeSwarm('swarm-a', 4);
  C.renderSwarmOverview(false);
  // Let scheduleBg dispatch Swarm A's HTTP fetch so it is genuinely in flight.
  await Promise.resolve();
  await Promise.resolve();
  assert(staleSignalA && staleSignalA.aborted === false, 'Swarm A fetch is actively in flight before switch');
  // Switch to Swarm B while Swarm A fetch is in flight (pre-visibility interruption + first Swarm B fetch fails).
  N.state.activeSwarm = makeSwarm('swarm-b', 1);
  N.state.selectedSwarmId = 'swarm-b';
  C.renderSwarmOverview(true);
  assert(staleSignalA.aborted === true, 'switching swarms aborts in-flight Swarm A request');
  await flush();
  // Resolve stale Swarm A response late -> must NEVER overwrite Swarm B scope.
  resolveStaleA();
  await flush();
  assert(!panelEl.textContent.includes('dec-5p60-1b'), 'stale Swarm A payload dropped after switching to Swarm B');
  // Retry after pre-visibility failure -> lastSyncKey was not prematurely advanced, so overview re-sync converges cleanly.
  C.renderSwarmOverview(false);
  await flush();
  assert(panelEl.textContent.includes('dec-swarm-b-202') && panelEl.textContent.includes('Swarm B clean observed outcome'), 'recovery after pre-visibility failure renders Swarm B consistently');

  // 5. Close via closeDetails() restores focus to toggle; remote swarm & workspace scope tear down cleanly.
  assert(N.swarm.closeDetails() === true && !N.swarm.isDecisionCardsOpen(), 'closeDetails closes panel when no inner turn expanded');
  assert(panelEl.classList.contains('hidden') && panelEl.children.length === 0 && doc.activeElement === toggleBtn, 'close clears DOM and restores focus to toggle');

  // Re-open on Swarm B, then switch to remote swarm -> tears down toggle & panel cleanly.
  N.swarm.openDecisionCards();
  await flush();
  assert(N.swarm.isDecisionCardsOpen() && !panelEl.classList.contains('hidden'), 're-opened on Swarm B');

  N.state.activeSwarm = makeSwarm('swarm-remote', 1, { is_remote: true });
  C.renderSwarmOverview(true);
  assert(!N.swarm.isDecisionCardsOpen() && panelEl.classList.contains('hidden') && toggleBtn.classList.contains('hidden') && panelEl.children.length === 0, 'remote swarm tears down decision cards mount cleanly');

  // Switch back to local Swarm B, open, then switch to workspace graph scope -> tears down cleanly.
  N.state.activeSwarm = makeSwarm('swarm-b', 1);
  C.renderSwarmOverview(true);
  N.swarm.openDecisionCards();
  await flush();
  N.state.graphScope = 'workspace';
  C.renderSwarmOverview(true);
  assert(!N.swarm.isDecisionCardsOpen() && panelEl.classList.contains('hidden') && toggleBtn.classList.contains('hidden'), 'workspace graph scope tears down decision cards mount cleanly');

  // 6. Strict read-only / zero wakes / zero polling assertions across entire lifecycle.
  assert(fetchLog.length > 0 && fetchLog.every((r) => r.method === 'GET'), 'all AuxPane requests strictly read-only GET');
  assert(intervalCount === baseIntervals, 'zero duplicate polling timers registered');
})());
`

	runJSHarness(t, "decision-cards-auxpane-register", []string{
		"assets/js/01_format.js",
		"assets/js/02_api.js",
		"assets/js/05_swarm.js",
		"assets/js/05_swarm_chrome.js",
		"assets/js/05_swarm_overview.js",
		"assets/js/05_decision_cards.js",
		"assets/js/05_swarm_events.js",
	}, true, prelude, body)
}

type fariManifestSnapshot struct {
	SchemaVersion int                 `json:"schema_version"`
	AppJSManifest []string            `json:"app_js_manifest"`
	AppJSChunks   map[string][]string `json:"app_js_chunks"`
	StaticAssets  []string            `json:"static_assets"`
}

func cloneFariManifestSnapshot(m fariManifestSnapshot) fariManifestSnapshot {
	cp := fariManifestSnapshot{
		SchemaVersion: m.SchemaVersion,
		AppJSManifest: slices.Clone(m.AppJSManifest),
		AppJSChunks:   make(map[string][]string, len(m.AppJSChunks)),
		StaticAssets:  slices.Clone(m.StaticAssets),
	}
	for k, v := range m.AppJSChunks {
		cp.AppJSChunks[k] = slices.Clone(v)
	}
	return cp
}

func verifyDecisionCardsManifestParity(m fariManifestSnapshot, modules []string, chunks []appJSFamily, embeddedJS []string) error {
	if m.SchemaVersion != 1 {
		return fmt.Errorf("fariui/manifest.json schema_version=%d, want 1", m.SchemaVersion)
	}
	stripAssets := func(list []string) []string {
		out := make([]string, len(list))
		for i, p := range list {
			out[i] = strings.TrimPrefix(p, "assets/")
		}
		return out
	}
	wantManifest := stripAssets(modules)
	if !slices.Equal(m.AppJSManifest, wantManifest) {
		return fmt.Errorf("fariui/manifest.json app_js_manifest out of sync with assets.go (got %d entries, want %d)", len(m.AppJSManifest), len(wantManifest))
	}
	iCards := slices.Index(m.AppJSManifest, "js/05_decision_cards.js")
	iEvents := slices.Index(m.AppJSManifest, "js/05_swarm_events.js")
	if iCards < 0 || iEvents < 0 || iCards >= iEvents {
		return fmt.Errorf("fariui/manifest.json app_js_manifest ordering invalid: cards=%d events=%d", iCards, iEvents)
	}
	wantChunks := make(map[string][]string, len(chunks))
	for _, chunk := range chunks {
		key := "/" + chunk.name
		wantChunks[key] = stripAssets(chunk.modules)
	}
	for key := range m.AppJSChunks {
		if _, ok := wantChunks[key]; !ok {
			return fmt.Errorf("fariui/manifest.json unexpected chunk %q", key)
		}
	}
	for _, chunk := range chunks {
		key := "/" + chunk.name
		wantMods := wantChunks[key]
		gotMods, ok := m.AppJSChunks[key]
		if !ok {
			return fmt.Errorf("fariui/manifest.json missing chunk %q", key)
		}
		if !slices.Equal(gotMods, wantMods) {
			return fmt.Errorf("fariui/manifest.json chunk %q out of sync with assets.go", key)
		}
	}
	dcChunkHits := 0
	for key, gotMods := range m.AppJSChunks {
		if slices.Contains(gotMods, "js/05_decision_cards.js") {
			dcChunkHits++
			if key != "/app-core.js" {
				return fmt.Errorf("js/05_decision_cards.js unexpectedly placed in chunk %q (must stay in /app-core.js)", key)
			}
		}
	}
	if dcChunkHits != 1 {
		return fmt.Errorf("js/05_decision_cards.js appeared in %d chunks, want exactly 1 (/app-core.js)", dcChunkHits)
	}
	if !slices.Contains(wantChunks["/app-core.js"], "js/05_decision_cards.js") {
		return fmt.Errorf("assets.go /app-core.js chunk missing js/05_decision_cards.js")
	}
	if !slices.Contains(m.StaticAssets, "js/05_decision_cards.js") {
		return fmt.Errorf("fariui/manifest.json static_assets missing js/05_decision_cards.js")
	}
	for _, emb := range embeddedJS {
		rel := strings.TrimPrefix(emb, "assets/")
		if !slices.Contains(m.StaticAssets, rel) {
			return fmt.Errorf("fariui/manifest.json static_assets missing embedded JS %q", rel)
		}
	}
	return nil
}

func TestDecisionCardsRegistration_FariManifestParityAndSchemaCompatibility(t *testing.T) {
	discovered, err := fs.Glob(embeddedAssets, "assets/js/*.js")
	if err != nil {
		t.Fatalf("glob embedded assets/js/*.js: %v", err)
	}
	if err := validateAppJSModuleOrder(appJSModules, discovered); err != nil {
		t.Fatalf("unchanged appJSModules policy check failed: %v", err)
	}

	rawJS, err := fs.ReadFile(embeddedAssets, "assets/js/05_decision_cards.js")
	if err != nil {
		t.Fatalf("read embedded 05_decision_cards.js: %v", err)
	}
	wantSchemaDecl := "const SCHEMA_VERSION = '" + DecisionCardsSchemaVersion + "';"
	if !strings.Contains(string(rawJS), wantSchemaDecl) {
		t.Fatalf("05_decision_cards.js schema mismatch: expected %q", wantSchemaDecl)
	}

	manifestPath := filepath.Join("..", "..", "fariui", "manifest.json")
	rawManifest, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read %s: %v", manifestPath, err)
	}
	var manifest fariManifestSnapshot
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		t.Fatalf("parse %s: %v", manifestPath, err)
	}

	// Visibility invariant: checked-in fariui/manifest.json matches assets.go + embeddedAssets.
	if err := verifyDecisionCardsManifestParity(manifest, appJSModules, appJSChunkManifest, discovered); err != nil {
		t.Fatalf("checked-in fariui/manifest.json parity failed: %v", err)
	}

	// Pre-visibility interruption simulations: stale manifest missing 05_decision_cards.js fails deterministically.
	dropEntry := func(src []string, target string) []string {
		out := make([]string, 0, len(src))
		for _, s := range src {
			if s != target {
				out = append(out, s)
			}
		}
		return out
	}
	staleAppManifest := cloneFariManifestSnapshot(manifest)
	staleAppManifest.AppJSManifest = dropEntry(staleAppManifest.AppJSManifest, "js/05_decision_cards.js")
	if err := verifyDecisionCardsManifestParity(staleAppManifest, appJSModules, appJSChunkManifest, discovered); err == nil {
		t.Fatal("expected parity failure when js/05_decision_cards.js is missing from app_js_manifest")
	}

	staleCoreChunk := cloneFariManifestSnapshot(manifest)
	staleCoreChunk.AppJSChunks["/app-core.js"] = dropEntry(staleCoreChunk.AppJSChunks["/app-core.js"], "js/05_decision_cards.js")
	if err := verifyDecisionCardsManifestParity(staleCoreChunk, appJSModules, appJSChunkManifest, discovered); err == nil {
		t.Fatal("expected parity failure when js/05_decision_cards.js is missing from /app-core.js chunk")
	}

	staleStatic := cloneFariManifestSnapshot(manifest)
	staleStatic.StaticAssets = dropEntry(staleStatic.StaticAssets, "js/05_decision_cards.js")
	if err := verifyDecisionCardsManifestParity(staleStatic, appJSModules, appJSChunkManifest, discovered); err == nil {
		t.Fatal("expected parity failure when js/05_decision_cards.js is missing from static_assets")
	}

	// Post-visibility partition violation: duplicating into /app-panels.js must fail.
	dupChunk := cloneFariManifestSnapshot(manifest)
	dupChunk.AppJSChunks["/app-panels.js"] = append(dupChunk.AppJSChunks["/app-panels.js"], "js/05_decision_cards.js")
	if err := verifyDecisionCardsManifestParity(dupChunk, appJSModules, appJSChunkManifest, discovered); err == nil {
		t.Fatal("expected parity failure when js/05_decision_cards.js is duplicated into /app-panels.js")
	}

	// Recovery: canonical manifest passes cleanly with consistent state.
	if err := verifyDecisionCardsManifestParity(manifest, appJSModules, appJSChunkManifest, discovered); err != nil {
		t.Fatalf("expected clean recovery on canonical manifest, got %v", err)
	}
}
