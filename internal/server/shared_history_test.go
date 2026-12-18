package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

type stubSharedHistory struct {
	mu           sync.Mutex
	runs         map[string]SharedHistoryRun
	snaps        map[string]SharedHistorySnapshot
	status       SharedHistoryStatus
	refreshCalls atomic.Int64
	snapCalls    atomic.Int64
}

func newStubSharedHistory() *stubSharedHistory {
	return &stubSharedHistory{
		runs:   make(map[string]SharedHistoryRun),
		snaps:  make(map[string]SharedHistorySnapshot),
		status: SharedHistoryStatus{Configured: true, Role: "leaf", RegistryOnline: true, RegistryHost: "hub-host", OnlinePeers: 1},
	}
}

func (s *stubSharedHistory) ListSummaries() []SharedHistoryRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SharedHistoryRun, 0, len(s.runs))
	for _, r := range s.runs {
		out = append(out, r)
	}
	return out
}

func (s *stubSharedHistory) HasRun(swarmID string) (SharedHistoryRun, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[swarmID]
	return r, ok
}

func (s *stubSharedHistory) RefreshIndex(_ context.Context, _ bool) SharedHistoryStatus {
	s.refreshCalls.Add(1)
	return s.Status()
}

func (s *stubSharedHistory) GetSnapshot(_ context.Context, swarmID string, _ bool) (SharedHistorySnapshot, error) {
	s.snapCalls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if snap, ok := s.snaps[swarmID]; ok {
		return snap, nil
	}
	if r, ok := s.runs[swarmID]; ok {
		return SharedHistorySnapshot{}, fmt.Errorf("%w: run lives on %s, currently offline", ErrSharedHistoryUnavailable, r.OriginHost)
	}
	return SharedHistorySnapshot{}, ErrSharedHistoryNotFound
}

func (s *stubSharedHistory) GetCachedSnapshot(swarmID string) (SharedHistorySnapshot, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap, ok := s.snaps[swarmID]
	return snap, ok
}

func (s *stubSharedHistory) Status() SharedHistoryStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.status
	st.RemoteCount = len(s.runs)
	return st
}

func (s *stubSharedHistory) NotifyLocalChange(string) {}

func TestSharedHistory_HTTPMergeLazyLoadReadOnlyAndRedaction(t *testing.T) {
	sh := newStubSharedHistory()
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "tok-shared-hist"
		c.HostLabel = "edge-host"
		c.HostKind = "antigravity"
		c.SharedHistory = sh
	})
	ts := mustLiveServer(t, h.Handler)

	// Create a local swarm with a coordinator conversation ID.
	localSnap, err := h.Swarms.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Local Build",
		GoalPurpose:       "Verify local link stays enabled",
		CoordinatorConvID: "conv-local-secret-123",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Verify export helpers strip conversation IDs.
	sumRaw, err := BuildSharedSwarmSummaryJSON(swarm.SwarmSummary{
		SwarmID: localSnap.SwarmID, Title: "Local Build", CoordinatorConvID: "conv-local-secret-123",
	}, 0)
	if err != nil || strings.Contains(string(sumRaw), "conv-local-secret-123") {
		t.Fatalf("BuildSharedSwarmSummaryJSON leaked conv ID: err=%v raw=%s", err, sumRaw)
	}
	uiRaw, err := BuildSharedSwarmUISnapshotJSON(h.Swarms, localSnap, 0)
	if err != nil || strings.Contains(string(uiRaw), "conv-local-secret-123") {
		t.Fatalf("BuildSharedSwarmUISnapshotJSON leaked conv ID: err=%v raw=%s", err, uiRaw)
	}

	now := time.Now().UTC()
	sh.runs[localSnap.SwarmID] = SharedHistoryRun{
		SwarmID: localSnap.SwarmID, OriginHost: "stale-remote-shadow", Title: "Shadowed",
		Status: swarm.SwarmStatusActive, UpdatedAt: now.Add(time.Hour),
		SummaryJSON: json.RawMessage(`{"swarm_id":"` + localSnap.SwarmID + `","title":"Shadowed","status":"active"}`),
	}
	sh.runs["swm-remote-1"] = SharedHistoryRun{
		SwarmID: "swm-remote-1", OriginPeer: "peerhub", OriginHost: "hub-host", OriginHostKind: "antigravity",
		Title: "Hub Deploy", Status: swarm.SwarmStatusActive, BoardSeq: 7,
		CreatedAt: now.Add(-time.Minute), UpdatedAt: now, SyncedAt: now, HistorySource: "registry",
		SummaryJSON: json.RawMessage(`{"swarm_id":"swm-remote-1","title":"Hub Deploy","status":"active","board_seq":7,"coordinator_conversation_id":"conv-should-strip"}`),
	}
	sh.runs["swm-remote-child"] = SharedHistoryRun{
		SwarmID: "swm-remote-child", ParentSwarmID: "swm-remote-1", OriginHost: "hub-host",
		Title: "Child Step", Status: swarm.SwarmStatusCompleted, BoardSeq: 2,
		CreatedAt: now, UpdatedAt: now,
		SummaryJSON: json.RawMessage(`{"swarm_id":"swm-remote-child","parent_swarm_id":"swm-remote-1","title":"Child Step","status":"completed"}`),
	}
	sh.runs["swm-offline-1"] = SharedHistoryRun{
		SwarmID: "swm-offline-1", OriginHost: "worker-2", Title: "Offline Job",
		Status: swarm.SwarmStatusCompleted, BoardSeq: 4, UpdatedAt: now.Add(-time.Hour),
		SummaryJSON: json.RawMessage(`{"swarm_id":"swm-offline-1","title":"Offline Job","status":"completed"}`),
	}
	sh.snaps["swm-remote-1"] = SharedHistorySnapshot{
		SwarmID: "swm-remote-1", OriginHost: "hub-host", OriginHostKind: "antigravity",
		BoardSeq: 7, UpdatedAt: now, SyncedAt: now, Source: "registry",
		PayloadJSON: json.RawMessage(`{
			"swarm": {
				"swarm_id": "swm-remote-1",
				"title": "Hub Deploy",
				"status": "active",
				"board_seq": 7,
				"coordinator_conversation_id": "conv-leak-coord",
				"task_order": ["t1"],
				"tasks": {"t1": {"name": "t1", "status": "active", "assignee": "w1"}},
				"members": {"w1": {"name": "w1", "role": "worker", "state": "working", "conversation_id": "conv-leak-w1"}}
			},
			"ready_tasks": [],
			"orphan_hints": [],
			"blackboard_count": 0
		}`),
	}

	// 1. GET /api/swarms?refresh_history=1 triggers RefreshIndex, merges local + remote, local wins collision.
	var listResp struct {
		HostLabel string              `json:"host_label"`
		History   SharedHistoryStatus `json:"history"`
		Swarms    []swarmListSummary  `json:"swarms"`
	}
	if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/swarms?refresh_history=1", nil, &listResp); code != http.StatusOK {
		t.Fatalf("GET /api/swarms got %d", code)
	}
	if sh.refreshCalls.Load() != 1 || listResp.HostLabel != "edge-host" || !listResp.History.Configured {
		t.Fatalf("unexpected list metadata: calls=%d host=%q hist=%+v", sh.refreshCalls.Load(), listResp.HostLabel, listResp.History)
	}
	byID := map[string]swarmListSummary{}
	for _, sw := range listResp.Swarms {
		byID[sw.SwarmID] = sw
	}
	if loc := byID[localSnap.SwarmID]; !loc.IsLocal || loc.IsRemote || loc.OriginHost != "edge-host" || loc.Title != "Local Build" {
		t.Fatalf("local swarm must win collision: %+v", loc)
	}
	if rem := byID["swm-remote-1"]; !rem.IsRemote || rem.IsLocal || rem.OriginHost != "hub-host" || rem.CoordinatorConvID != "" {
		t.Fatalf("unexpected remote summary: %+v", rem)
	}
	if sh.snapCalls.Load() != 0 {
		t.Fatalf("listing swarms must NOT fetch snapshots; got %d", sh.snapCalls.Load())
	}

	// 2. GET /api/swarms/swm-remote-1?view=ui lazy-loads snapshot, annotates read-only, strips conv IDs.
	var detail map[string]any
	if code := h.liveJSON(t, ts.URL, http.MethodGet, "/api/swarms/swm-remote-1?view=ui", nil, &detail); code != http.StatusOK {
		t.Fatalf("GET remote swarm got %d", code)
	}
	rawDetail, _ := json.Marshal(detail)
	if strings.Contains(string(rawDetail), "conv-leak-") {
		t.Fatalf("remote detail leaked conversation IDs: %s", rawDetail)
	}
	swObj := detail["swarm"].(map[string]any)
	if swObj["is_remote"] != true || swObj["read_only"] != true || swObj["origin_host"] != "hub-host" {
		t.Fatalf("unexpected remote detail metadata: %+v", swObj)
	}
	if sh.snapCalls.Load() != 1 {
		t.Fatalf("expected 1 lazy snapshot fetch, got %d", sh.snapCalls.Load())
	}

	// 3. Offline uncached remote swarm returns 503 with machine name (not 404).
	code, _, body := h.doLive(t, ts.URL, http.MethodGet, "/api/swarms/swm-offline-1?view=ui", nil)
	if code != http.StatusServiceUnavailable || !strings.Contains(string(body), "worker-2") {
		t.Fatalf("expected 503 with worker-2, got %d: %s", code, body)
	}

	// 4. Secondary read endpoints return 200 cleanly for remote swarms.
	for _, path := range []string{
		"/api/swarms/swm-remote-1/tasks/t1",
		"/api/swarms/swm-remote-1/members/w1",
		"/api/swarms/swm-remote-1/details",
		"/api/swarms/swm-remote-1/tree",
		"/api/swarms/swm-remote-1/board",
		"/api/swarms/swm-remote-1/blackboard",
		"/api/swarms/swm-remote-1/usage",
		"/api/swarms/swm-remote-1/routing",
	} {
		if c, _, b := h.doLive(t, ts.URL, http.MethodGet, path, nil); c != http.StatusOK {
			t.Fatalf("GET %s got %d: %s", path, c, b)
		}
	}

	// 5. Mutations return 403 read-only for remote swarms.
	for _, path := range []string{
		"/api/swarms/swm-remote-1/finish",
		"/api/swarms/swm-remote-1/archive",
		"/api/swarms/swm-remote-1/verify",
		"/api/swarms/swm-remote-1/attention/ev-1",
		"/api/swarms/swm-remote-1/tasks/t1/skip",
		"/api/swarms/swm-remote-1/routing/decline",
	} {
		if c, _, b := h.doLive(t, ts.URL, http.MethodPost, path, map[string]any{}); c != http.StatusForbidden {
			t.Fatalf("POST %s got %d, want 403: %s", path, c, b)
		}
	}
}

func TestSharedHistory_UIRuntimeDropdownGraphAndLocalLinks(t *testing.T) {
	prelude := jsDOMShim + `
globalThis.setTimeout = () => 1; globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1; globalThis.clearInterval = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
globalThis.cancelAnimationFrame = () => {};
globalThis.BroadcastChannel = undefined;
const domIds = {};
const _baseMakeEl = makeEl;
function mkEl(id, cls) {
  const el = _baseMakeEl(id, cls);
  el.children = [];
  el.parentNode = null;
  el.value = '';
  el.scrollTop = 0;
  el.clientHeight = 600;
  el.appendChild = (ch) => {
    ch.parentNode = el;
    el.children.push(ch);
    if (ch.id) domIds[ch.id] = ch;
    return ch;
  };
  el.insertBefore = (ch, ref) => {
    ch.parentNode = el;
    const idx = el.children.indexOf(ref);
    if (idx >= 0) el.children.splice(idx, 0, ch);
    else el.children.push(ch);
    if (ch.id) domIds[ch.id] = ch;
    return ch;
  };
  el.querySelector = () => null;
  return el;
}
for (const [id, cls] of [
  ['swarm-loading', 'hidden'], ['swarm-empty', 'hidden'], ['swarm-workspace', ''], ['swarm-hero-header', ''],
  ['swarm-status-glyph', ''], ['swarm-title', 'topic-title'], ['btn-swarm-switcher', 'title-switcher hidden'],
  ['swarm-switcher-text', 'topic-title'], ['swarm-switcher-popover', 'popover runs-popover'],
  ['swarm-switcher-bar', 'switcher-triage-bar'], ['swarm-switcher-list', 'runs-list'],
  ['swarm-host-badge', 'pill pill-host swarm-host-badge hidden'], ['swarm-v3-badges', 'meta-row hidden'],
  ['sw-ov-goal-wide', 'hidden'], ['sw-ov-goal', 'hidden'], ['swarm-hero-actions', 'header-actions'],
  ['btn-swarm-peek-coord', 'btn-ghost btn-sm hidden'], ['btn-swarm-peek-origin', 'btn-ghost btn-sm hidden'],
  ['menu-swarm-prune', 'menu-item hidden'], ['menu-swarm-finish', 'menu-item hidden'],
  ['swarm-lineage-bar', 'lineage-bar hidden'], ['swarm-breadcrumb', 'breadcrumb-strip'], ['btn-prune-branch', 'hidden'],
  ['swarm-detached-bar', 'detached-bar hidden'], ['swarm-detached-text', 'muted-text'], ['btn-follow-chat-inline', 'btn-link'],
  ['swarm-details-drawer', 'details-drawer hidden'], ['swarm-blockers', 'blocker-region hidden'],
  ['swarm-svg', 'dag-svg'], ['swarm-graph-box', 'graph-viewport'], ['swarm-graph-empty', 'hidden'],
  ['workspace-graph-box', 'hidden'], ['sw-ov-list-view', 'hidden'], ['subtab-overview', 'active'],
  ['subtab-board', 'hidden'], ['subtab-members', 'hidden'], ['subtab-proofs', 'hidden'], ['subtab-blackboard', 'hidden'],
  ['sw-workspace-split', ''], ['sw-inspector-panel', ''], ['sw-detail-title', ''], ['sw-detail-body', ''], ['btn-sw-inspector-chat', 'hidden'],
  ['sw-detail-status-pill', ''], ['sw-detail-hmetrics', ''], ['sw-inspector-head', ''],
  ['members-list', ''], ['members-role-summary', ''], ['freshness-anchor', ''], ['app-topbar', ''],
  ['btn-run-verify', ''], ['btn-verify-tree', 'hidden'], ['proofs-bar', ''], ['proofs-summary-text', ''], ['proofs-list', ''], ['proofs-v3-strip', 'hidden'],
  ['subtab-board-badge', ''], ['subtab-members-badge', ''], ['subtab-proofs-badge', ''], ['subtab-blackboard-badge', ''],
]) domIds[id] = mkEl(id, cls);
domIds['swarm-switcher-popover'].appendChild(domIds['swarm-switcher-bar']);
domIds['swarm-switcher-popover'].appendChild(domIds['swarm-switcher-list']);
domIds['swarm-detached-bar'].appendChild(domIds['swarm-detached-text']);
domIds['swarm-detached-bar'].appendChild(domIds['btn-follow-chat-inline']);
globalThis.document = {
  hidden: false, title: '', activeElement: null,
  getElementById: (id) => domIds[id] || null,
  querySelector: () => null, querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => mkEl('', ''),
};
globalThis.location = { search: '', pathname: '/' };
globalThis.addEventListener = () => {};
globalThis.innerWidth = 1024;
globalThis.localStorage = { getItem: () => null, setItem: () => {}, removeItem: () => {} };
globalThis.sidecar = { ui: { toggleAuxPane: () => {} }, auth: { requestCredentialRefresh: () => {} } };
globalThis.fetch = () => Promise.resolve({ ok: true, status: 200, headers: { get: () => '' }, json: () => Promise.resolve({}) });
const openedConvs = [];
let lastGraphModel = null;
let graphCallbacks = null;
window.__nectere = window.__nectere || {};
window.__nectere.graph = {
  createGraphController: (cfg) => {
    graphCallbacks = cfg;
    return {
      update: (m) => { lastGraphModel = m; },
      setSelectedKey: () => {},
      resize: () => {},
      reflow: () => {},
      releaseTransient: () => {},
      clearManualOrientation: () => {},
    };
  },
};
`
	body := `
runPromise((async () => {
const N = window.__nectere;
const C = N._swarmInternals;
N.api.openConversation = (cid) => { openedConvs.push(cid); };
N.api.resolveOwnedPathUri = (p) => 'file:///repo/' + p;
N.api.openWorkspaceFile = () => { throw new Error('must not open remote file'); };
N.api.fetch = (url) => Promise.resolve({ ok: true, entries: [], swarms: [] });

const localSwarm = {
  swarm_id: 'swm-local', title: 'Local Work', status: 'active', board_seq: 3,
  updated_at: '2026-12-18T02:00:00Z', is_local: true, is_remote: false, origin_host: 'edge-host', origin_host_kind: 'antigravity',
  coordinator_conversation_id: 'conv-local-coord',
  task_order: ['t1'],
  tasks: { t1: { name: 't1', status: 'active', assignee: 'w1', owned_paths: ['a.go'] } },
  members: {
    coordinator: { name: 'coordinator', role: 'coordinator', state: 'waiting', conversation_id: 'conv-local-coord' },
    w1: { name: 'w1', role: 'worker', state: 'working', conversation_id: 'conv-local-w1' },
  },
  attention: [],
};
const remoteSwarm = {
  swarm_id: 'swm-remote', title: 'Hub Work', status: 'active', board_seq: 5,
  updated_at: '2026-12-18T03:00:00Z', is_local: false, is_remote: true, read_only: true, origin_host: 'hub-host', origin_host_kind: 'antigravity',
  synced_at: '2026-12-18T03:01:00Z', history_source: 'registry',
  coordinator_conversation_id: 'conv-should-be-ignored',
  task_order: ['t1'],
  tasks: { t1: { name: 't1', status: 'failed', assignee: 'w1', owned_paths: ['b.go'], resolution_reason: 'boom' } },
  members: {
    coordinator: { name: 'coordinator', role: 'coordinator', state: 'waiting' },
    w1: { name: 'w1', role: 'worker', state: 'working', conversation_id: 'conv-remote-ignored' },
  },
  attention: [{ id: 'ev-1', kind: 'pending_permission', pending: true, revision: 'r1', member_name: 'w1', summary: 'Run cmd' }],
};

// 1. Render dropdown with both runs (using store if present, else N.state).
const swarmsList = [localSwarm, remoteSwarm];
if (N.store) {
  N.store.dispatch(N.actions.swarmsLoaded(swarmsList, { at: Date.now() }));
  N.store.dispatch(N.actions.chatSwarmResolved('swm-local', { follow: true, swarm: localSwarm }));
} else {
  Object.assign(N.state, { swarms: swarmsList, swarmsLoaded: true, chatSwarmId: 'swm-local', selectedSwarmId: 'swm-local', activeSwarm: localSwarm });
}
C.renderSwarmSwitcherList();
const listHtml = domIds['swarm-switcher-list'].innerHTML;
assert(listHtml.includes('hub-host') && listHtml.includes('edge-host'), 'dropdown shows machine badges: ' + listHtml);
assert(domIds['swarm-switcher-bar'].innerHTML.includes('Local 1'), 'dropdown shows Local filter chip when remote runs exist');
assert(listHtml.includes('data-archive-swarm="swm-local"'), 'local run keeps archive button');
assert(!listHtml.includes('data-archive-swarm="swm-remote"'), 'remote run hides archive button');

// 2. Filter dropdown by machine name.
const inp = domIds['switcher-filter-text'];
assert(inp, 'search input created');
inp.value = 'hub-host';
C.renderSwarmSwitcherList();
const filteredHtml = domIds['swarm-switcher-list'].innerHTML;
assert(filteredHtml.includes('swm-remote') && !filteredHtml.includes('swm-local'), 'machine search filters dropdown: ' + filteredHtml);
inp.value = '';

// 3. View local run: conversation links enabled.
C.renderSwarm(true);
assert(!domIds['btn-swarm-peek-coord'].classList.contains('hidden'), 'local run shows Coordinator button');
const localCoord = lastGraphModel.nodes.find((n) => n.kind === 'coordinator');
const localTask = lastGraphModel.nodes.find((n) => n.kind === 'task');
assert(localCoord && localCoord.convId === 'conv-local-coord' && localCoord.openChatOnSelect === true, 'local coordinator node opens chat');
assert(localTask && localTask.convId === 'conv-local-w1', 'local task node carries convId');
graphCallbacks.onSelect(localCoord);
assert(openedConvs.length === 1 && openedConvs[0] === 'conv-local-coord', 'local coordinator click opens conversation');

// 4. Switch to remote run: read-only chrome, machine label, Coordinator node without convId, Follow active chat kept.
if (N.store) {
  N.store.dispatch(N.actions.swarmSelected('swm-remote'));
  N.store.dispatch(N.actions.swarmDetailLoaded(remoteSwarm, [], { activate: true }));
} else {
  Object.assign(N.state, { selectedSwarmId: 'swm-remote', activeSwarm: remoteSwarm });
}
C.renderSwarm(true);
assert(domIds['btn-swarm-peek-coord'].classList.contains('hidden'), 'remote run hides Coordinator button');
assert(domIds['btn-swarm-peek-origin'].classList.contains('hidden'), 'remote run hides Originating button');
assert(domIds['menu-swarm-finish'].classList.contains('hidden'), 'remote run hides Complete swarm menu item');
assert(!domIds['swarm-host-badge'].classList.contains('hidden') && domIds['swarm-host-badge'].textContent.includes('hub-host'), 'header shows remote machine badge');
assert(!domIds['swarm-detached-bar'].classList.contains('hidden') && domIds['swarm-detached-text'].textContent.includes('hub-host'), 'detached banner shows origin machine');
assert(!domIds['btn-follow-chat-inline'].classList.contains('hidden'), 'Follow active chat remains enabled when chatSwarmId is local');

const remoteCoord = lastGraphModel.nodes.find((n) => n.kind === 'coordinator');
const remoteTask = lastGraphModel.nodes.find((n) => n.kind === 'task');
assert(remoteCoord && remoteCoord.convId === '' && remoteCoord.openChatOnSelect === false && remoteCoord.durationLabel === 'hub-host', 'remote coordinator node rendered read-only with host label: ' + JSON.stringify(remoteCoord));
assert(remoteTask && remoteTask.convId === '' && !remoteTask.tooltip.includes('Double-click to open chat'), 'remote task node omits convId and open-chat tooltip');
graphCallbacks.onSelect(remoteCoord);
graphCallbacks.onOpenChat('conv-should-be-ignored');
assert(openedConvs.length === 1, 'remote graph clicks must not open conversations');

// 5. Blockers rendered read-only without Allow/Deny buttons.
const blkHtml = domIds['swarm-blockers'].children.map((c) => c.innerHTML || c.textContent || '').join('\n');
assert(blkHtml.includes('hub-host') && !blkHtml.includes('data-attn-allow') && !blkHtml.includes('data-attn-deny'), 'remote blocker is read-only: ' + blkHtml);

// 6. Task inspector for remote run: no Chat, no diagnose, no surgery, no data-open-file, Host = hub-host.
if (N.store) N.store.dispatch(N.actions.itemSelected({ kind: 'task', id: 't1' }));
else N.state.selectedSwarmItem = { kind: 'task', id: 't1' };
C.renderSwarmDetailInspector();
assert(domIds['btn-sw-inspector-chat'].classList.contains('hidden'), 'remote task inspector hides Chat button');
const inspHtml = domIds['sw-detail-body'].innerHTML;
assert(inspHtml.includes('hub-host'), 'remote task inspector shows origin host: ' + JSON.stringify(inspHtml.slice(0, 300)));
assert(!inspHtml.includes('btn-sw-diagnose'), 'remote task inspector hides diagnose button');
assert(!inspHtml.includes('sw-task-surgery-bar'), 'remote task inspector hides surgery bar');
assert(!inspHtml.includes('data-open-file'), 'remote task inspector disables local file open');

// 7. Members panel for remote run: no Chat ↗, no model select / kill.
domIds['subtab-members'].classList.remove('hidden');
if (N.store) N.store.dispatch(N.actions.memberExpandedToggled('w1'));
else N.state.expandedMembers = new Set(['w1']);
C.renderSwarmMembers();
const memHtml = domIds['members-list'].innerHTML;
assert(!memHtml.includes('data-mem-open') && !memHtml.includes('data-mem-kill'), 'remote members panel hides Chat and Remove');
})());
`
	runJSHarness(t, "shared_history_ui_runtime",
		appJSFixtureAssets("store", "format", "api", "ui", "assets/js/05_swarm.js", "assets/js/05_swarm_chrome.js", "assets/js/05_swarm_overview.js", "assets/js/05_swarm_panels.js", "assets/js/05_swarm_peers.js", "assets/js/05_swarm_events.js"),
		false, prelude, body)
}
