package server

import (
	"io/fs"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fariui/surfaces/bgtexture"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/bgtheme"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/iconpack"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/scalepicker"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/memberfilter"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/stylepicker"
)

func fariTestPlansJSON() string {
	return `{member_filter:` + memberfilter.PlanJSON() +
		`,style_picker:` + stylepicker.PlanJSON() +
		`,icon_pack:` + iconpack.PlanJSON() +
		`,bg_theme:` + bgtheme.PlanJSON() +
		`,bg_texture:` + bgtexture.PlanJSON() +
		`,scale_picker:` + scalepicker.PlanJSON() + `}`
}

func TestFariControls(t *testing.T) {
	plans := `const plans = ` + fariTestPlansJSON() + `;`
	runJSHarness(t, t.Name(), []string{"assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js"}, false, fariSurfaceDOMHarness, plans+`
runPromise((async () => {
  const N = window.__nectere, names = Object.keys(plans), listeners = new Set(), actions = [], saves = [];
  let state = {sid:'one', ui:{memberStateFilter:'all'}, prefs:{progressStyle:'breakout', modelIconPack:'elements', graphBgTheme:'krypton', graphBgTexture:'strokes', uiScale:'auto'}};
  const changed = patch => { state = {...state, ...patch}; for (const fn of Array.from(listeners)) fn(state); };
  N.actions = {
    uiUpdated:patch => ({type:'ui',patch}),
  };
  N.store = {
    getState:() => state,
    subscribe:fn => { listeners.add(fn); return () => listeners.delete(fn); },
    dispatch:a => {
      actions.push(a);
      if (a.type === 'ui') changed({ui:{...state.ui,...a.patch}});
    }
  };
  N._swarmInternals = {view:() => ({activeSwarm:state.sid ? {swarm_id:state.sid} : null,
    memberStateFilter:state.ui.memberStateFilter})};
  N.ui = {
    setProgressStyle:(v,opts) => { assert(opts.persist === false,'optimistic style does not persist'); changed({prefs:{...state.prefs,progressStyle:v}}); },
    setModelIconPack:(v,opts) => { assert(opts.persist === false,'optimistic icon pack does not persist'); changed({prefs:{...state.prefs,modelIconPack:v}}); },
    setGraphBgTexture:(v,opts) => { assert(opts.persist === false,'optimistic bg texture does not persist'); changed({prefs:{...state.prefs,graphBgTexture:v}}); },
    setUIScale:(v,opts) => { assert(opts.persist === false,'optimistic ui scale does not persist'); changed({prefs:{...state.prefs,uiScale:v}}); },
    setPlasmaSliderHue:() => {},
  };
  N.livingGrid = {
    getTheme:() => state.prefs.graphBgTheme,
    setTheme:(v,opts) => { assert(opts.persist === false,'optimistic bg theme does not persist'); changed({prefs:{...state.prefs,graphBgTheme:v}}); },
  };
  N.api = {savePrefs:v => { saves.push(v); return Promise.resolve(); }};
  N.fariControlPlans = plans;
  const outer = document.createElement('div'); let bubbled = 0;
  outer.addEventListener('click',() => {bubbled++;});
  const hosts = {};
  for (const name of names) { const h = hosts[name] = document.createElement('div'); h.id = 'fari-'+name; outer.appendChild(h); }
  const buttons = name => hosts[name].querySelectorAll('button');
  const pressed = (name,i) => buttons(name)[i].getAttribute('aria-pressed') === 'true';
  const label = (name,i) => buttons(name)[i].getAttribute('aria-label');
  const click = (name,i) => { buttons(name)[i].click(); flush(); };
  N.fariControls.start(); N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 6 && listeners.size === 1, 'idempotent start and one subscriber');
  assert(pressed('member_filter',0) && pressed('icon_pack',1) && pressed('bg_theme',0) && pressed('bg_texture',0) && pressed('scale_picker',0), 'initial state');
  click('member_filter',1);
  assert(state.ui.memberStateFilter === 'working' && pressed('member_filter',1), 'member state');
  changed({ui:{...state.ui,memberStateFilter:'all'},prefs:{...state.prefs,progressStyle:'studio',modelIconPack:'text',graphBgTheme:'neon',graphBgTexture:'ascii',uiScale:'125'}}); flush();
  assert(pressed('member_filter',0) && pressed('style_picker',1) && pressed('icon_pack',2) && pressed('bg_theme',3) && pressed('bg_texture',1) && pressed('scale_picker',2), 'external updates');
  N.fariControls.setMemberCounts(9,4); flush();
  assert(label('member_filter',0) === 'All (9)' && label('member_filter',1) === 'Working (4)', 'member counts');
  N.fariControls.setMemberCounts(4,2); flush();
  assert(label('member_filter',0) === 'All' && label('member_filter',1) === 'Working', 'small member count');
  N.fariControls.setMemberCounts(9,4); flush();
  changed({sid:'two'}); flush();
  assert(label('member_filter',0) === 'All' && label('member_filter',1) === 'Working', 'counts do not leak scopes');
  N.fariControls.setMemberCounts(8,3); flush();
  assert(label('member_filter',0) === 'All (8)', 'counts for new swarm');
  changed({sid:''}); flush();
  click('style_picker',4);
  click('icon_pack',0);
  click('bg_theme',1);
  click('bg_texture',5);
  click('scale_picker',3);
  assert(state.prefs.progressStyle === 'hatch' && state.prefs.modelIconPack === 'physics' && state.prefs.graphBgTheme === 'hydrogen' && state.prefs.graphBgTexture === 'circuit' && state.prefs.uiScale === '150', 'optimistic state updates');
  assert(saves.map(v => Object.entries(v)[0].join('=')).join(',') === 'progress_style=hatch,model_icon_pack=physics,graph_bg_theme=hydrogen,graph_bg_texture=circuit,ui_scale=150', 'each setting sends one savePrefs call');
  assert(bubbled === 0, 'clicks do not reach outer popover');
  const stale = buttons('member_filter')[1];
  N.fariControls.stop(); assert(listeners.size === 0 && !N.fariControls.status().running, 'stop unsubscribes');
  const prev = actions.length; stale.click(); assert(actions.length === prev, 'detached button inactive');
  delete byIdMap['fari-style_picker'];
  N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 5, 'partial page');
  byIdMap['fari-style_picker'] = hosts.style_picker;
  N.fariControls.start(); N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 6 && listeners.size === 1, 'partial mount retries idempotently');
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  click('style_picker',5);
  assert(saves.filter(v => v.progress_style).map(v => v.progress_style).join(',') === 'hatch,charge', 'restart has one effect');
  N.fariControls.stop();
})());
`)
}

func TestFariControlsRealStore(t *testing.T) {
	plans := `const plans = ` + fariTestPlansJSON() + `;`
	runJSHarness(t, t.Name(), []string{"assets/js/00_store.js", "assets/js/00_store_reducers.js", "assets/js/00_store_selectors.js", "assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js"}, false, fariSurfaceDOMHarness, plans+`
const N = window.__nectere;
N.fariControlPlans = plans;
N._swarmInternals = {view:() => {
  const s = N.store.getState(), sw = N.selectors.selectActiveSwarm(s);
  return {activeSwarm:sw, memberStateFilter:s.ui.memberStateFilter};
}};
N.ui = {
  setProgressStyle:(style,opts) => { assert(opts.persist === false,'no duplicate save'); N.store.dispatch(N.actions.prefsUpdated({progressStyle:style})); },
  setModelIconPack:(pack,opts) => { assert(opts.persist === false,'no duplicate icon pack save'); N.store.dispatch(N.actions.prefsUpdated({modelIconPack:pack})); },
  setGraphBgTexture:(tex,opts) => { assert(opts.persist === false,'no duplicate texture save'); N.store.dispatch(N.actions.prefsUpdated({graphBgTexture:tex})); },
  setUIScale:(scale,opts) => { assert(opts.persist === false,'no duplicate scale save'); N.store.dispatch(N.actions.prefsUpdated({uiScale:scale})); },
};
let saves = [];
N.api = {savePrefs:value => {saves.push(value); return Promise.resolve();}};
for (const name of Object.keys(plans)) { const h = document.createElement('div'); h.id = 'fari-'+name; }
N.store.dispatch(N.actions.swarmSelected('one'));
N.store.dispatch(N.actions.swarmDetailLoaded({swarm_id:'one'}));
N.fariControls.start(); flush();
const button = (name,i) => document.getElementById('fari-'+name).querySelectorAll('button')[i];
button('member_filter',1).click(); flush();
assert(N.store.getState().ui.memberStateFilter === 'working','real member action');
button('style_picker',4).click(); flush();
button('icon_pack',2).click(); flush();
button('bg_theme',6).click(); flush();
button('bg_texture',3).click(); flush();
button('scale_picker',2).click(); flush();
const prefs = N.store.getState().prefs;
assert(prefs.progressStyle === 'hatch' && prefs.modelIconPack === 'text' && prefs.graphBgTheme === 'off' && prefs.graphBgTexture === 'hex' && prefs.uiScale === '125', 'real preference actions');
assert(saves.map(v => Object.entries(v)[0].join('=')).join(',') === 'progress_style=hatch,model_icon_pack=text,graph_bg_theme=off,graph_bg_texture=hex,ui_scale=125', 'real savePrefs payloads');
N.store.dispatch(N.actions.uiUpdated({memberStateFilter:'all'}));
N.store.dispatch(N.actions.prefsUpdated({uiScale:'auto'}, {fromServer:true})); flush();
assert(button('member_filter',0).getAttribute('aria-pressed') === 'true' && button('scale_picker',0).getAttribute('aria-pressed') === 'true','real store subscription');
N.fariControls.stop();
`)
}

func TestFariControlsStylePickerSamples(t *testing.T) {
	cssRaw, err := fs.ReadFile(embeddedAssets, "assets/styles.css")
	if err != nil {
		t.Fatalf("read embedded styles.css: %v", err)
	}
	cssText := string(cssRaw)
	for _, want := range []string{
		".progress-style-grid",
		".progress-style-grid .seg-btn",
		".style-picker-sample",
		".style-picker-sample .board-step-bar.is-mini",
	} {
		if !strings.Contains(cssText, want) {
			t.Fatalf("styles.css missing Stage 4 step 10 style picker rule %q", want)
		}
	}

	plans := `const plans = ` + fariTestPlansJSON() + `;`
	prelude := `
function assert(c,m){if(!c)throw new Error(m);}
function matchSel(el, sel) {
  if (!el || el.nodeType !== 1) return false;
  if (sel.includes(',')) return sel.split(',').some(s => matchSel(el, s.trim()));
  if (sel.startsWith('#')) return el.id === sel.slice(1);
  if (sel.startsWith('.')) return el.classList.contains(sel.slice(1));
  return String(el.tagName || '').toLowerCase() === sel.toLowerCase();
}
function mkEl(tag) {
  const attrs = {};
  const ls = new Map();
  let cls = new Set();
  const children = [];
  let text = '';
  const el = {
    tagName: String(tag).toUpperCase(),
    nodeType: 1,
    parentNode: null,
    style: {},
    children,
    get childNodes() { return children; },
    get firstChild() { return children[0] || null; },
    insertBefore(c, ref) {
      if (!c) return c;
      if (c.parentNode) c.parentNode.removeChild(c);
      c.parentNode = el;
      const i = ref ? children.indexOf(ref) : -1;
      if (i >= 0) children.splice(i, 0, c);
      else children.push(c);
      if (el.id === 'fari-style_picker' || el.closest?.('#fari-style_picker')) notifyStyleMut();
      return c;
    },
    classList: {
      add(...xs) { for (const x of xs) if (x) cls.add(x); attrs.class = Array.from(cls).join(' '); },
      remove(...xs) { for (const x of xs) cls.delete(x); attrs.class = Array.from(cls).join(' '); },
      contains(x) { return cls.has(x); },
    },
    dataset: new Proxy({}, {
      get: (_, p) => attrs['data-' + String(p).replace(/[A-Z]/g, m => '-' + m.toLowerCase())],
      set: (_, p, v) => { el.setAttribute('data-' + String(p).replace(/[A-Z]/g, m => '-' + m.toLowerCase()), String(v)); return true; },
    }),
    get id() { return attrs.id || ''; },
    set id(v) { attrs.id = String(v); byId.set(String(v), el); },
    get className() { return Array.from(cls).join(' '); },
    set className(v) { cls = new Set(String(v || '').split(/\s+/).filter(Boolean)); attrs.class = Array.from(cls).join(' '); },
    get textContent() {
      if (this.nodeType === 3) return text;
      return children.map(c => c.textContent || '').join('') + (children.length ? '' : text);
    },
    set textContent(v) { children.length = 0; text = String(v ?? ''); },
    setAttribute(k, v) {
      if (k === 'class') { this.className = v; return; }
      if (k === 'id') { this.id = v; return; }
      attrs[k] = String(v);
    },
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
    removeAttribute(k) { delete attrs[k]; },
    appendChild(c) {
      if (!c) return c;
      if (c.parentNode) c.parentNode.removeChild(c);
      c.parentNode = el;
      children.push(c);
      if (el.id === 'fari-style_picker' || el.closest?.('#fari-style_picker')) notifyStyleMut();
      return c;
    },
    removeChild(c) { const i = children.indexOf(c); if (i >= 0) { children.splice(i, 1); c.parentNode = null; } return c; },
    remove() { if (el.parentNode) el.parentNode.removeChild(el); },
    replaceChildren(...xs) { while (children.length) el.removeChild(children[0]); for (const x of xs) el.appendChild(x); },
    contains(n) { let cur = n; while (cur) { if (cur === el) return true; cur = cur.parentNode; } return false; },
    closest(sel) { let cur = el; while (cur && cur.nodeType === 1) { if (matchSel(cur, sel)) return cur; cur = cur.parentNode; } return null; },
    querySelectorAll(sel) {
      const out = [];
      const walk = n => { for (const c of n.children || []) { if (c.nodeType === 1) { if (matchSel(c, sel)) out.push(c); walk(c); } } };
      walk(el);
      return out;
    },
    querySelector(sel) { return el.querySelectorAll(sel)[0] || null; },
    addEventListener(t, fn) { if (!ls.has(t)) ls.set(t, []); ls.get(t).push(fn); },
    removeEventListener(t, fn) { ls.set(t, (ls.get(t) || []).filter(f => f !== fn)); },
    click() {
      let stopped = false;
      const ev = {
        type: 'click',
        bubbles: true,
        target: el,
        currentTarget: el,
        stopPropagation() { stopped = true; },
        preventDefault() {},
      };
      let cur = el;
      while (cur && !stopped) {
        ev.currentTarget = cur;
        for (const fn of (cur._listeners?.get('click') || [])) fn(ev);
        cur = cur.parentNode;
      }
    },
    _listeners: ls,
    focus() {},
  };
  return el;
}
const byId = new Map();
const rootObservers = [];
let pendingRecords = [];
function notifyStyleMut() {
  pendingRecords.push({ type: 'childList' });
}
globalThis.MutationObserver = class {
  constructor(cb) { this.cb = cb; this.disconnected = false; rootObservers.push(this); }
  observe(t) { this.target = t; }
  disconnect() { this.disconnected = true; }
  takeRecords() { const r = pendingRecords; pendingRecords = []; return r; }
  flush() { if (!this.disconnected && pendingRecords.length) { pendingRecords = []; this.cb([{ type: 'childList' }]); } }
};
const docRoot = mkEl('html');
const docBody = mkEl('body');
docRoot.appendChild(docBody);
globalThis.document = {
  documentElement: docRoot,
  body: docBody,
  getElementById(id) { return byId.get(id) || null; },
  createElement: mkEl,
  createElementNS(ns, tag) { return mkEl(tag); },
  createTextNode(t) { return { nodeType: 3, textContent: String(t ?? ''), parentNode: null, remove() { if (this.parentNode) this.parentNode.removeChild(this); } }; },
  addEventListener() {},
  removeEventListener() {},
};
globalThis.window = globalThis;
globalThis.location = { search: '', href: 'http://localhost/', protocol: 'http:' };
globalThis.fetch = () => Promise.resolve({ ok: true, json: async () => ({}) });
globalThis.innerWidth = 1024;
globalThis.innerHeight = 768;
globalThis.AbortController = class {
  constructor() { this.signal = { aborted: false, addEventListener() {}, removeEventListener() {} }; }
  abort() { this.signal.aborted = true; }
};
globalThis.requestAnimationFrame = fn => { fn(0); return 1; };
globalThis.cancelAnimationFrame = () => {};
globalThis.localStorage = { getItem: () => null, setItem() {} };
const queues = [];
function flush() { while (queues.length) queues.shift()(); }
globalThis.queueMicrotask = fn => queues.push(fn);
`
	body := plans + `
const N = window.__nectere;
N.fariControlPlans = plans;
N.ui = {
  setProgressStyle: (style, opts) => { assert(opts.persist === false, 'no duplicate save'); N.store.dispatch(N.actions.prefsUpdated({ progressStyle: style })); },
  setModelIconPack: (pack) => N.store.dispatch(N.actions.prefsUpdated({ modelIconPack: pack })),
  setGraphBgTexture: (tex) => N.store.dispatch(N.actions.prefsUpdated({ graphBgTexture: tex })),
  setUIScale: (scale) => N.store.dispatch(N.actions.prefsUpdated({ uiScale: scale })),
};
N.api = { savePrefs: () => Promise.resolve() };
for (const name of Object.keys(plans)) {
  const h = document.createElement('div');
  h.id = 'fari-' + name;
  document.body.appendChild(h);
}
N.fariControls.start(); flush();

const host = document.getElementById('fari-style_picker');
const btns = host.querySelectorAll('button');
const want = [
  ['Breakout', 'breakout'],
  ['Studio', 'studio'],
  ['Pulse', 'pulse'],
  ['Equalizer', 'equalizer'],
  ['Hatch', 'hatch'],
  ['Charge', 'charge'],
];
assert(btns.length === 6, 'expected 6 style picker buttons, got ' + btns.length);
assert(typeof N._swarmInternals?.decorateStepBar === 'function', 'decorateStepBar loaded');
const initialSamples = [];
for (let i = 0; i < want.length; i++) {
  const [label, style] = want[i];
  const btn = btns[i];
  assert(btn.textContent.trim() === label, 'button text preserved for aria/contracts: ' + btn.textContent);
  assert(btn.getAttribute('aria-label') === label, 'aria-label preserved: ' + btn.getAttribute('aria-label'));
  const sample = btn.querySelector('.style-picker-sample');
  assert(sample && sample.getAttribute('aria-hidden') === 'true', 'sample aria-hidden');
  const bar = sample.querySelector('.board-step-bar');
  assert(bar && bar.classList.contains('is-mini') && bar.classList.contains('style-' + style), 'mini bar style-' + style);
  const seg = bar.querySelector('.board-step-seg');
  assert(seg && seg.classList.contains('is-work') && seg.getAttribute('data-ps-decorated'), 'segment decorated by shared Stage 4 decorator for ' + style);
  initialSamples.push(sample);
}

btns[4].click(); flush();
for (const obs of rootObservers) obs.flush();
assert(N.store.getState().prefs.progressStyle === 'hatch', 'Hatch click updates store');
for (let i = 0; i < want.length; i++) {
  const btn = btns[i];
  assert(btn.textContent.trim() === want[i][0], 'text unchanged after re-render');
  const found = btn.querySelectorAll('.style-picker-sample');
  assert(found.length === 1 && found[0] === initialSamples[i], 'sample reused idempotently without duplication');
}

N.fariControls.stop();
const styleObs = rootObservers.find(o => o.target === host);
assert(styleObs && styleObs.disconnected, 'stop() disconnects style picker observer');
`
	runJSHarness(t, t.Name(), []string{
		"assets/js/00_store.js",
		"assets/js/00_store_reducers.js",
		"assets/js/00_store_selectors.js",
		"assets/js/01_format.js",
		"assets/js/02_api.js",
		"assets/js/03_fari_surface.js",
		"assets/js/03_fari_application.js",
		"assets/js/05_swarm.js",
		"assets/js/05_swarm_chrome.js",
		"assets/js/05_swarm_overview.js",
		"assets/js/05_fari_controls.js",
	}, false, prelude, body)
}
