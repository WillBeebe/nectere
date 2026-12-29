package server

import (
	"io/fs"
	"testing"
)

func TestBackdrop_ViscousMercuryPhysicsAndMemoryContracts(t *testing.T) {
	backdropBytes, err := fs.ReadFile(embeddedAssets, "assets/js/04_graph_backdrop.js")
	if err != nil {
		t.Fatalf("read 04_graph_backdrop.js: %v", err)
	}
	backdrop := string(backdropBytes)
	motion, err := fs.ReadFile(embeddedAssets, "assets/js/04_graph_motion_gen.js")
	if err != nil {
		t.Fatal(err)
	}
	assertContainsAll(t, "generated motion", string(motion),
		"uniform vec4 uSlosh;", "uniform vec4 uSloshMeta;", "function fari_field", "function fari_mercury")
	assertContainsAll(t, "04_graph_backdrop.js", backdrop,
		"MAX_BACKDROP_PIXELS_DESKTOP",
		"MAX_BACKDROP_PIXELS_MOBILE",
		"releaseBackingStore",
		"motion.mercury",
		"motion.cadence",
		"injectSlosh",
		"setGravityTarget",
		"recalibrateTilt",
		"getPerfStats",
		"deleteTexture",
		"deleteBuffer",
		"deleteProgram",
		"WEBGL_lose_context",
		"releaseNow",
		"#sw-ov-graph-view",
		"#swarm-workspace",
		"#swarm-empty",
	)

	atlasBytes, err := fs.ReadFile(embeddedAssets, "assets/js/04_graph_atlas.js")
	if err != nil {
		t.Fatalf("read 04_graph_atlas.js: %v", err)
	}
	assertContainsAll(t, "04_graph_atlas.js", string(atlasBytes),
		"G.motion.field",
		"resetStrokeBins",
	)

	ctrlBytes, err := fs.ReadFile(embeddedAssets, "assets/js/04_graph_controller.js")
	if err != nil {
		t.Fatalf("read 04_graph_controller.js: %v", err)
	}
	assertContainsAll(t, "04_graph_controller.js", string(ctrlBytes), "injectSlosh")

	graphBytes, err := fs.ReadFile(embeddedAssets, "assets/js/04_graph.js")
	if err != nil {
		t.Fatalf("read 04_graph.js: %v", err)
	}
	assertContainsAll(t, "04_graph.js", string(graphBytes),
		"GYRO_FRAME_MS",
		"gyroSpriteCache",
		"IntersectionObserver",
		"getStats",
		"releaseBuffers",
		"setOverlayHost",
		"clearOverlayHost",
		"tickOverlay",
		"sw-outcome",
		"confirm-dialog",
	)

	celBytes, err := fs.ReadFile(embeddedAssets, "assets/js/04_graph_celestial.js")
	if err != nil {
		t.Fatalf("read 04_graph_celestial.js: %v", err)
	}
	assertContainsAll(t, "04_graph_celestial.js", string(celBytes),
		"_celestialLoaded",
		"N.celestial",
	)

	exBytes, err := fs.ReadFile(embeddedAssets, "assets/js/05_example_plan.js")
	if err != nil {
		t.Fatalf("read 05_example_plan.js: %v", err)
	}
	assertContainsAll(t, "05_example_plan.js", string(exBytes), "graph.destroy")

	cssBytes, err := fs.ReadFile(embeddedAssets, "assets/styles.css")
	if err != nil {
		t.Fatalf("read styles.css: %v", err)
	}
	assertContainsAll(t, "styles.css", string(cssBytes),
		"image-rendering: pixelated;",
		`html[data-plasma-boost="1"] .node-model-pill.is-gyro[data-model-tone]`,
	)
}

func TestBackdrop_ViscousPhysicsAndMemoryBudgetRuntime(t *testing.T) {
	prelude := `
let fakeNow = 1000;
const rafQueue = [];
globalThis.performance = { now: () => fakeNow };
globalThis.requestAnimationFrame = (fn) => { rafQueue.push(fn); return rafQueue.length; };
globalThis.cancelAnimationFrame = () => {};
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.matchMedia = (q) => ({ matches: q.includes('coarse') ? false : false });
globalThis.localStorage = { getItem: () => null, setItem: () => {} };

const glCalls = { created: 0, draws: 0, deletedTex: 0, deletedBuf: 0, deletedProg: 0, lostCtx: 0, sloshUniforms: [] };
function makeMockGL() {
  glCalls.created++;
  return {
    VERTEX_SHADER: 1, FRAGMENT_SHADER: 2, COMPILE_STATUS: 3, LINK_STATUS: 4,
    ARRAY_BUFFER: 5, STATIC_DRAW: 6, FLOAT: 7, TEXTURE0: 8, TEXTURE_2D: 9,
    UNPACK_ALIGNMENT: 10, TEXTURE_MIN_FILTER: 11, TEXTURE_MAG_FILTER: 12,
    NEAREST: 13, TEXTURE_WRAP_S: 14, TEXTURE_WRAP_T: 15, CLAMP_TO_EDGE: 16,
    RGBA: 17, UNSIGNED_BYTE: 18, TRIANGLE_STRIP: 19,
    createShader: () => ({}), shaderSource: () => {}, compileShader: () => {},
    getShaderParameter: () => true, deleteShader: () => {},
    createProgram: () => ({}), attachShader: () => {}, linkProgram: () => {},
    getProgramParameter: () => true, deleteProgram: () => { glCalls.deletedProg++; },
    createBuffer: () => ({}), bindBuffer: () => {}, bufferData: () => {},
    deleteBuffer: () => { glCalls.deletedBuf++; },
    getAttribLocation: () => 0, enableVertexAttribArray: () => {}, vertexAttribPointer: () => {},
    createTexture: () => ({}), activeTexture: () => {}, bindTexture: () => {},
    pixelStorei: () => {}, texParameteri: () => {}, texImage2D: () => {},
    deleteTexture: () => { glCalls.deletedTex++; },
    getUniformLocation: (_, name) => name,
    viewport: () => {}, useProgram: () => {},
    uniform1i: () => {}, uniform1f: () => {}, uniform2f: () => {}, uniform3f: () => {},
    uniform4f: (loc, a, b, c, d) => {
      assert(Number.isFinite(a) && Number.isFinite(b) && Number.isFinite(c) && Number.isFinite(d), 'non-finite uniform4f ' + loc);
      if (loc === 'uSlosh') glCalls.sloshUniforms.push([a, b, c, d]);
    },
    uniform4fv: () => {},
    drawArrays: () => { glCalls.draws++; },
    getExtension: (name) => (name === 'WEBGL_lose_context' ? { loseContext: () => { glCalls.lostCtx++; } } : null),
  };
}

function makeMockEl(tag) {
  return {
    tagName: tag.toUpperCase(),
    style: {},
    dataset: {},
    className: '',
    isConnected: true,
    width: 0, height: 0,
    clientWidth: 2560, clientHeight: 1440,
    scrollLeft: 0, scrollTop: 0,
    children: [],
    classList: { contains: () => false, toggle: () => {}, add: () => {}, remove: () => {} },
    setAttribute: () => {},
    removeAttribute: () => {},
    getAttribute: () => null,
    addEventListener: () => {},
    removeEventListener: () => {},
    insertBefore(child) { this.children.unshift(child); return child; },
    appendChild(child) { this.children.push(child); return child; },
    remove() { this.isConnected = false; },
    closest: () => null,
    getBoundingClientRect() { return { left: 0, top: 0, width: this.clientWidth, height: this.clientHeight }; },
    getContext(kind) {
      if (this._ctxMode && this._ctxMode !== kind) return null;
      if (kind === 'webgl') { this._ctxMode = 'webgl'; return makeMockGL(); }
      if (kind === '2d') {
        this._ctxMode = '2d';
        return {
          setTransform() {}, translate() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
          arc() {}, fill() {}, stroke() {}, save() {}, restore() {}, roundRect() {}, arcTo() {}, closePath() {},
          drawImage() {},
          createRadialGradient: () => ({ addColorStop() {} }),
          createLinearGradient: () => ({ addColorStop() {} }),
        };
      }
      return null;
    },
  };
}

globalThis.document = {
  hidden: false,
  documentElement: makeMockEl('html'),
  createElement: (tag) => makeMockEl(tag),
  createElementNS: (_, tag) => makeMockEl(tag),
  querySelectorAll: () => [],
  addEventListener: () => {},
  removeEventListener: () => {},
};
`

	body := `
const N = window.__nectere;
const surface = makeMockEl('div');
surface.clientWidth = 2560;
surface.clientHeight = 1440;
const viewport = makeMockEl('div');
viewport.parentElement = surface;
const svg = makeMockEl('svg');
svg.clientWidth = 2560;
svg.clientHeight = 1440;

// Create controller (also exercises createLivingAsciiGrid with 4K surface!)
window.devicePixelRatio = 2;
N.graph.createGraphController({ svg, viewport, prefix: 'test' });
const lg = N.livingGrid;
assert(lg && typeof lg.getPerfStats === 'function', 'livingGrid missing');

const st4k = lg.getPerfStats();
assert(st4k.webgl === true, 'expected WebGL active');
const px4k = st4k.backingW * st4k.backingH;
assert(px4k > 10000 && px4k <= 420000, '4K backing canvas exceeded memory cap: ' + st4k.backingW + 'x' + st4k.backingH + ' (' + px4k + ' px)');

// Inject viscous mercury slosh impulse and advance frames
lg.injectSlosh(2.2, -1.5);
for (let i = 0; i < 6; i++) {
  fakeNow += 40;
  const fn = rafQueue.shift();
  if (fn) fn(fakeNow);
}
assert(glCalls.sloshUniforms.length > 0, 'expected uSlosh uniform updates');
const peakSlosh = glCalls.sloshUniforms.reduce((m, u) => Math.max(m, Math.hypot(u[0], u[1])), 0);
assert(peakSlosh > 0.05, 'expected viscous mercury slosh displacement, got ' + peakSlosh);

// Verify adaptive low-frequency pacing skips rapid 16ms ticks during steady drift
lg.setTheme('titanium', { persist: false, instant: true });
for (let i = 0; i < 40; i++) {
  fakeNow += 80;
  const fn = rafQueue.shift();
  if (fn) fn(fakeNow);
}
const drawsBeforeRapid = glCalls.draws;
for (let i = 0; i < 4; i++) {
  fakeNow += 10; // 10ms intervals (< 55ms ambient cadence) should skip redundant GPU draws
  const fn = rafQueue.shift();
  if (fn) fn(fakeNow);
}
assert(glCalls.draws <= drawsBeforeRapid + 1, 'ambient cadence should throttle rapid 10ms rAF ticks (draws ' + drawsBeforeRapid + ' -> ' + glCalls.draws + ')');

// Verify theme="off" releases backing buffer and tears down GL context/resources
const initialCanvas = surface.children[0];
lg.setTheme('off', { persist: false });
const stOff = lg.getPerfStats();
assert(stOff.backingW === 0 && stOff.backingH === 0, 'theme=off must release backing buffer, got ' + stOff.backingW + 'x' + stOff.backingH);
assert(glCalls.deletedTex === 1 && glCalls.deletedBuf === 1 && glCalls.deletedProg === 1 && glCalls.lostCtx === 1, 'theme=off must free GL resources and call WEBGL_lose_context');

// Verify restore swaps <canvas> & reallocates cleanly, and destroy frees all GL resources
lg.setTheme('helium', { persist: false });
const stBack = lg.getPerfStats();
assert(stBack.backingW > 0 && stBack.backingH > 0, 'restored theme must reallocate backing buffer');
assert(surface.children[0] !== initialCanvas, 'restored theme must swap to a fresh <canvas>');
lg.destroy();
assert(glCalls.deletedTex === 2 && glCalls.deletedBuf === 2 && glCalls.deletedProg === 2 && glCalls.lostCtx === 2, 'destroy must free GL tex/buf/prog and call WEBGL_lose_context');
assert(N.livingGrid === null, 'destroy must clear N.livingGrid');
`

	assets := append(appJSFamilyModules("format"), appJSFamilyModules("graph")...)
	runJSHarness(t, "backdrop_viscous_perf_runtime", assets, true, prelude, body)
}

func TestBackdrop_LifecycleScalingAndCanvasSwapRuntime(t *testing.T) {
	prelude := `
let fakeNow = 1000;
let rafQueue = [];
let nextTimerId = 1;
const timers = new Map();
globalThis.performance = { now: () => fakeNow };
globalThis.requestAnimationFrame = (fn) => { rafQueue.push(fn); return rafQueue.length; };
globalThis.cancelAnimationFrame = () => {};
globalThis.setTimeout = (fn, ms) => { const id = nextTimerId++; timers.set(id, { fn, at: fakeNow + (ms || 0) }); return id; };
globalThis.clearTimeout = (id) => { timers.delete(id); };
globalThis.matchMedia = () => ({ matches: false });
globalThis.localStorage = { getItem: () => null, setItem: () => {} };

const moRecords = [];
globalThis.MutationObserver = class {
  constructor(cb) { this.cb = cb; this.targets = []; this.disconnected = false; moRecords.push(this); }
  observe(el, opts) { this.targets.push({ el, opts }); }
  disconnect() { this.disconnected = true; }
};

const glCalls = { created: 0, lostCtx: 0, deleted: 0, zooms: [] };
let syncFireLostOnLose = false;
function makeMockGL(cv) {
  glCalls.created++;
  return {
    VERTEX_SHADER: 1, FRAGMENT_SHADER: 2, COMPILE_STATUS: 3, LINK_STATUS: 4,
    ARRAY_BUFFER: 5, STATIC_DRAW: 6, FLOAT: 7, TEXTURE0: 8, TEXTURE_2D: 9,
    UNPACK_ALIGNMENT: 10, TEXTURE_MIN_FILTER: 11, TEXTURE_MAG_FILTER: 12,
    NEAREST: 13, TEXTURE_WRAP_S: 14, TEXTURE_WRAP_T: 15, CLAMP_TO_EDGE: 16,
    RGBA: 17, UNSIGNED_BYTE: 18, TRIANGLE_STRIP: 19,
    createShader: () => ({}), shaderSource: () => {}, compileShader: () => {},
    getShaderParameter: () => true, deleteShader: () => {},
    createProgram: () => ({}), attachShader: () => {}, linkProgram: () => {},
    getProgramParameter: () => true, deleteProgram: () => { glCalls.deleted++; },
    createBuffer: () => ({}), bindBuffer: () => {}, bufferData: () => {},
    deleteBuffer: () => { glCalls.deleted++; },
    getAttribLocation: () => 0, enableVertexAttribArray: () => {}, vertexAttribPointer: () => {},
    createTexture: () => ({}), activeTexture: () => {}, bindTexture: () => {},
    pixelStorei: () => {}, texParameteri: () => {}, texImage2D: () => {},
    deleteTexture: () => { glCalls.deleted++; },
    getUniformLocation: (_, name) => name,
    viewport: () => {}, useProgram: () => {},
    uniform1i: () => {},
    uniform1f: (loc, v) => { if (loc === 'uZoom') glCalls.zooms.push(v); },
    uniform2f: () => {}, uniform3f: () => {}, uniform4f: () => {}, uniform4fv: () => {},
    drawArrays: () => {},
    getExtension: (name) => name === 'WEBGL_lose_context' ? {
      loseContext: () => {
        glCalls.lostCtx++;
        if (syncFireLostOnLose) cv.dispatch('webglcontextlost', {});
      },
    } : null,
  };
}

let ctx2dCount = 0;
let ctx2dNullAfterGl = 0;
function makeMockEl(tag) {
  const listeners = new Map();
  const attrs = {};
  const classes = new Set();
  const el = {
    tagName: tag.toUpperCase(),
    id: '',
    style: {},
    dataset: {},
    className: '',
    isConnected: true,
    width: 0, height: 0,
    clientWidth: 1280, clientHeight: 720,
    scrollLeft: 0, scrollTop: 0,
    children: [],
    parentNode: null,
    parentElement: null,
    firstChild: null,
    listeners,
    closestMap: {},
    classList: {
      contains: (c) => classes.has(c),
      toggle: (c, on) => (on === undefined ? (classes.has(c) ? (classes.delete(c), false) : (classes.add(c), true)) : (on ? (classes.add(c), true) : (classes.delete(c), false))),
      add: (c) => classes.add(c),
      remove: (c) => classes.delete(c),
    },
    setAttribute: (k, v) => { attrs[k] = String(v); },
    removeAttribute: (k) => { delete attrs[k]; },
    getAttribute: (k) => (k in attrs ? attrs[k] : null),
    addEventListener(ev, fn) {
      if (!listeners.has(ev)) listeners.set(ev, []);
      listeners.get(ev).push(fn);
    },
    removeEventListener(ev, fn) {
      const arr = listeners.get(ev);
      if (arr) listeners.set(ev, arr.filter((x) => x !== fn));
    },
    dispatch(ev, payload) {
      for (const fn of [...(listeners.get(ev) || [])]) fn(payload);
    },
    insertBefore(child) {
      child.parentNode = el;
      child.parentElement = el;
      el.children.unshift(child);
      el.firstChild = el.children[0] || null;
      return child;
    },
    appendChild(child) {
      child.parentNode = el;
      child.parentElement = el;
      el.children.push(child);
      el.firstChild = el.children[0] || null;
      return child;
    },
    remove() {
      el.isConnected = false;
      if (el.parentNode) {
        el.parentNode.children = el.parentNode.children.filter((c) => c !== el);
        el.parentNode.firstChild = el.parentNode.children[0] || null;
      }
      el.parentNode = null;
      el.parentElement = null;
    },
    closest(sel) {
      if (sel in el.closestMap) return el.closestMap[sel];
      if (sel.includes('.hidden') && el._isHidden) return el;
      return null;
    },
    getBoundingClientRect() { return { left: 0, top: 0, width: el.clientWidth, height: el.clientHeight }; },
    getContext(kind) {
      if (el._ctxMode === 'webgl' && kind === '2d') { ctx2dNullAfterGl++; return null; }
      if (el._ctxMode && el._ctxMode !== kind) return null;
      if (kind === 'webgl') { el._ctxMode = 'webgl'; return makeMockGL(el); }
      if (kind === '2d') {
        el._ctxMode = '2d';
        ctx2dCount++;
        return {
          setTransform() {}, translate() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
          arc() {}, fill() {}, stroke() {}, save() {}, restore() {}, closePath() {},
        };
      }
      return null;
    },
  };
  return el;
}

const docListeners = new Map();
const bgBtn = makeMockEl('button');
bgBtn.setAttribute('data-pref-graph-bg', 'helium');
const texBtn = makeMockEl('button');
texBtn.setAttribute('data-pref-graph-tex', 'ascii');
globalThis.document = {
  hidden: true,
  documentElement: makeMockEl('html'),
  createElement: (tag) => makeMockEl(tag),
  createElementNS: (_, tag) => makeMockEl(tag),
  querySelectorAll: (sel) => sel.includes('data-pref-graph-bg]') ? [bgBtn] : (sel.includes('data-pref-graph-tex') ? [texBtn] : []),
  addEventListener: (ev, fn) => {
    if (!docListeners.has(ev)) docListeners.set(ev, []);
    docListeners.get(ev).push(fn);
  },
  removeEventListener: () => {},
};
`

	body := `
const N = window.__nectere;
const G = N._graphInternals;
const ovView = makeMockEl('div'); ovView.id = 'sw-ov-graph-view';
const wsView = makeMockEl('div'); wsView.id = 'swarm-workspace';
const emptyView = makeMockEl('div'); emptyView.id = 'swarm-empty';
const surface = makeMockEl('div');
surface.closestMap = { '#sw-ov-graph-view': ovView, '#swarm-workspace': wsView, '#swarm-empty': emptyView };
const viewport = makeMockEl('div');
viewport.parentElement = surface;
const svg = makeMockEl('svg');

// 1) Deferred init while document.hidden is true
const lg = G.createLivingAsciiGrid(viewport, svg);
assert(glCalls.created === 0, 'ensureRenderer must be deferred while document.hidden');
assert(lg.getPerfStats().backingW === 0 && lg.getPerfStats().backingH === 0, 'deferred backdrop must stay 0x0');

// Verify visibility MutationObserver registered on #sw-ov-graph-view, #swarm-workspace, #swarm-empty
const observedEls = new Set(moRecords.flatMap((m) => m.targets.map((x) => x.el)));
assert(observedEls.has(ovView) && observedEls.has(wsView) && observedEls.has(emptyView), 'must observe #sw-ov-graph-view, #swarm-workspace, #swarm-empty');

// Reveal document -> initializes WebGL lazily
document.hidden = false;
for (const fn of (docListeners.get('visibilitychange') || [])) fn();
assert(glCalls.created === 1, 'unhiding document must lazily create WebGL context, got ' + glCalls.created);
assert(lg.getPerfStats().webgl === true && lg.getPerfStats().backingW > 0, 'expected active WebGL after unhide');

// 2) 4K (3840x2160) and 5K (5120x2880) CSS pixel caps with 0.28 floor removed
for (const [w, h] of [[3840, 2160], [5120, 2880]]) {
  surface.clientWidth = w; surface.clientHeight = h;
  lg.resize();
  const st = lg.getPerfStats();
  const px = st.backingW * st.backingH;
  assert(px > 0 && px <= 400000 && px <= 420000, w + 'x' + h + ' exceeded desktop pixel cap: ' + st.backingW + 'x' + st.backingH + ' (' + px + ')');
  assert(st.renderScale < 0.28, w + 'x' + h + ' must drop 0.28 floor, got ' + st.renderScale);
}

// 3) syncViewport clamps zoom to [0.65, 2.0]
const runTick = () => {
  fakeNow += 200;
  for (const [id, t] of [...timers.entries()]) {
    if (t.at <= fakeNow) { timers.delete(id); t.fn(); }
  }
  while (rafQueue.length) rafQueue.shift()(fakeNow);
};
glCalls.zooms.length = 0;
lg.syncViewport(0.1);
runTick();
assert(glCalls.zooms[glCalls.zooms.length - 1] === 0.65, 'zoom must clamp low to 0.65, got ' + glCalls.zooms[glCalls.zooms.length - 1]);
lg.syncViewport(9.5);
runTick();
assert(glCalls.zooms[glCalls.zooms.length - 1] === 2.0, 'zoom must clamp high to 2.0, got ' + glCalls.zooms[glCalls.zooms.length - 1]);

// 4) resize() releases backing store when w<8 || h<8 and hides canvas
const lostBeforeTiny = glCalls.lostCtx;
surface.clientWidth = 4; surface.clientHeight = 720;
lg.resize();
assert(lg.getPerfStats().backingW === 0 && lg.getPerfStats().backingH === 0, 'resize w<8 must release backing store');
assert(surface.children[0]?.style?.display === 'none', 'resize w<8 must hide released canvas');
assert(glCalls.lostCtx === lostBeforeTiny + 1, 'resize w<8 must call WEBGL_lose_context');

// Restore surface size
surface.clientWidth = 1280; surface.clientHeight = 720;
lg.resize();
assert(lg.getPerfStats().webgl === true && lg.getPerfStats().backingW > 0 && surface.children[0]?.style?.display !== 'none', 'resize back to visible must recreate WebGL and unhide canvas');

// 5) releaseNow() with synchronous webglcontextlost must NOT fall back to 2D
syncFireLostOnLose = true;
const c2dBeforeRelease = ctx2dCount;
lg.releaseNow();
syncFireLostOnLose = false;
assert(lg.getPerfStats().backingW === 0 && ctx2dCount === c2dBeforeRelease, 'intentional releaseNow must not trigger Canvas2D fallback');

// 6) Ancestor hidden mutation pauses & releases; unhiding resumes
surface._isHidden = false;
for (const m of moRecords) if (m.targets.some((x) => x.el === wsView)) m.cb();
assert(lg.getPerfStats().webgl === true && lg.getPerfStats().backingW > 0, 'visDomMo show must resume WebGL');
surface._isHidden = true;
for (const m of moRecords) if (m.targets.some((x) => x.el === wsView)) m.cb();
assert(lg.getPerfStats().backingW === 0 && surface.children[0]?.style?.display === 'none', 'visDomMo hide must pause, release, and hide canvas immediately');
surface._isHidden = false;
for (const m of moRecords) if (m.targets.some((x) => x.el === wsView)) m.cb();

// 7) Unexpected webglcontextlost swaps <canvas> before getContext('2d') (no null)
const lostCanvas = surface.children[0];
let prevented = false;
lostCanvas.dispatch('webglcontextlost', { target: lostCanvas, preventDefault: () => { prevented = true; } });
assert(prevented === true, 'webglcontextlost must call preventDefault');
assert(surface.children[0] !== lostCanvas, 'webglcontextlost must swap to a fresh <canvas>');
assert(ctx2dNullAfterGl === 0, 'must never call getContext(2d) on a WebGL-bound canvas');
assert(lg.getPerfStats().webgl === false && lg.getPerfStats().backingW > 0, '2D fallback must activate on swapped canvas');

// 8) N.livingGrid guard & pref listener cleanup in destroy()
const fakeOther = { sentinel: true };
N.livingGrid = fakeOther;
assert((bgBtn.listeners.get('click') || []).length === 1 && (texBtn.listeners.get('click') || []).length === 1, 'pref listeners must be bound');
lg.destroy();
assert(N.livingGrid === fakeOther, 'destroy must not clobber a newer N.livingGrid');
assert((bgBtn.listeners.get('click') || []).length === 0 && (texBtn.listeners.get('click') || []).length === 0, 'destroy must remove pref button listeners');
assert(!bgBtn.dataset.prefGraphBgBound && !texBtn.dataset.prefGraphTexBound, 'destroy must clear pref bound dataset flags');

// 9) Deferred init when surface starts 0x0 or hidden
const surface2 = makeMockEl('div'); surface2.clientWidth = 0; surface2.clientHeight = 0;
const vp2 = makeMockEl('div'); vp2.parentElement = surface2;
const createdBeforeHidden = glCalls.created;
const lg2 = G.createLivingAsciiGrid(vp2, svg);
assert(glCalls.created === createdBeforeHidden, '0x0 surface must defer ensureRenderer');
lg2.destroy();
assert(N.livingGrid === null, 'destroy clears matching N.livingGrid');

// 10) drawBackdropCanvas2D caps cells at 4096 and resets/shrinks strokeBins
const bins = Array.from({ length: 16 }, () => new Array(1500).fill(0));
const bigBin0 = bins[0];
let segs = 0;
const mock2d = {
  setTransform() {}, fillRect() {}, beginPath() {}, stroke() {},
  moveTo() {}, lineTo() { segs++; },
};
const cells = G.drawBackdropCanvas2D(mock2d, {
  baseBg: [0, 0, 0], cssW: 5120, cssH: 2880, dpr: 1, zoom: 0.65,
  curWindAng: 0.5, simTime: 1, light: false, curBright: 1,
  curPri: [0.2, 0.8, 0.6], curSec: [0.6, 0.4, 0.9], lut2d: new Array(16), strokeBins: bins,
  originX: 0, originY: 0, sloshX: 0, sloshY: 0, sloshAdvX: 0, sloshAdvY: 0,
  sloshWavePhase: 0, sloshSpeed: 0, sloshSplash: 0, mouseX: -999, mouseY: -999, mouseEnergy: 0,
  texture: 'strokes', activeAtlas: null,
});
assert(cells <= 4096 && segs <= 4096, 'Canvas2D fallback must cap cells at 4096, got cells=' + cells + ' segs=' + segs);
assert(bins.every((b) => b.length === 0), 'strokeBins must be cleared after draw');
assert(bins[0] !== bigBin0 || bigBin0.length === 0, 'oversized strokeBin must be shrunk/cleared');
bins[3] = new Array(2000).fill(1);
G.resetStrokeBins(bins);
assert(bins[3].length === 0, 'resetStrokeBins must replace non-empty bins');
`

	assets := []string{
		"assets/js/01_format.js",
		"assets/js/04_graph.js",
		"assets/js/04_graph_motion_gen.js",
		"assets/js/04_graph_atlas.js",
		"assets/js/04_graph_backdrop.js",
	}
	runJSHarness(t, "backdrop_lifecycle_scaling_canvas_swap", assets, true, prelude, body)
}

func TestBackdrop_GyroOverlayCelestialLazyAndExamplePlanRuntime(t *testing.T) {
	prelude := `
let fakeNow = 1000;
let nextTimerId = 1;
const timers = new Map();
const rafQueue = [];
globalThis.performance = { now: () => fakeNow };
globalThis.requestAnimationFrame = (fn) => { rafQueue.push(fn); return rafQueue.length; };
globalThis.cancelAnimationFrame = () => {};
globalThis.setTimeout = (fn, ms) => { const id = nextTimerId++; timers.set(id, { fn, at: fakeNow + (ms || 0) }); return id; };
globalThis.clearTimeout = (id) => { timers.delete(id); };
globalThis.advanceClock = (ms) => {
  fakeNow += ms;
  for (const [id, t] of [...timers.entries()]) {
    if (t.at <= fakeNow) { timers.delete(id); t.fn(); }
  }
};
globalThis.matchMedia = () => ({ matches: false });
globalThis.localStorage = { getItem: () => null, setItem: () => {} };

const moRecords = [];
globalThis.MutationObserver = class {
  constructor(cb) { this.cb = cb; this.targets = []; moRecords.push(this); }
  observe(el, opts) { this.targets.push({ el, opts }); }
  disconnect() {}
};
const roRecords = [];
globalThis.ResizeObserver = class {
  constructor(cb) { this.cb = cb; this.observed = []; this.disconnected = false; roRecords.push(this); }
  observe(el) { this.observed.push(el); }
  disconnect() { this.disconnected = true; }
};

const winListeners = new Map();
globalThis.addEventListener = (ev, fn) => {
  if (!winListeners.has(ev)) winListeners.set(ev, []);
  winListeners.get(ev).push(fn);
};
globalThis.removeEventListener = (ev, fn) => {
  const arr = winListeners.get(ev);
  if (arr) winListeners.set(ev, arr.filter((x) => x !== fn));
};
globalThis.emitWin = (ev, payload) => {
  for (const fn of [...(winListeners.get(ev) || [])]) fn(payload);
};

const createdCanvases = [];
const gradStats = { radial: 0, linear: 0 };
const maskState = { zeroedAfterGetImageData: null, canvas: null };
let translateLog = [];

function make2DCtx(owner) {
  return {
    globalAlpha: 1,
    setTransform() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
    arc() {}, fill() {}, stroke() {}, save() {}, restore() {}, roundRect() {}, arcTo() {},
    closePath() {}, clip() {}, rotate() {}, scale() {}, quadraticCurveTo() {}, drawImage() {},
    translate(x, y) { if (owner._trackTranslate) translateLog.push([x, y]); },
    createRadialGradient() { gradStats.radial++; return { addColorStop() {} }; },
    createLinearGradient() { gradStats.linear++; return { addColorStop() {} }; },
    getImageData(x, y, w, h) {
      if (w === 256 && h === 128) maskState.canvas = owner;
      return { data: new Uint8ClampedArray(w * h * 4) };
    },
    createImageData(w, h) { return { data: new Uint8ClampedArray(w * h * 4) }; },
    putImageData() {
      if (maskState.canvas && maskState.zeroedAfterGetImageData === null) {
        maskState.zeroedAfterGetImageData = maskState.canvas.width === 0 && maskState.canvas.height === 0;
      }
    },
  };
}

function makeMockEl(tag) {
  const attrs = {};
  const classes = new Set();
  const listeners = new Map();
  let ctx2d = null;
  const el = {
    tagName: String(tag).toUpperCase(),
    id: '', style: {}, dataset: {}, className: '', textContent: '',
    isConnected: true, open: false,
    width: 0, height: 0, clientWidth: 400, clientHeight: 300,
    children: [], parentNode: null, parentElement: null, firstChild: null,
    classList: {
      contains: (c) => classes.has(c),
      add: (c) => classes.add(c),
      remove: (c) => classes.delete(c),
    },
    setAttribute: (k, v) => { attrs[k] = String(v); },
    removeAttribute: (k) => { delete attrs[k]; },
    getAttribute: (k) => (k in attrs ? attrs[k] : null),
    addEventListener(ev, fn) { if (!listeners.has(ev)) listeners.set(ev, []); listeners.get(ev).push(fn); },
    removeEventListener(ev, fn) { const a = listeners.get(ev); if (a) listeners.set(ev, a.filter((x) => x !== fn)); },
    appendChild(c) { c.parentNode = el; c.parentElement = el; el.children.push(c); el.firstChild = el.children[0] || null; return c; },
    removeChild(c) { el.children = el.children.filter((x) => x !== c); c.parentNode = null; el.firstChild = el.children[0] || null; },
    insertBefore(c) { c.parentNode = el; el.children.unshift(c); el.firstChild = el.children[0] || null; return c; },
    remove() { el.isConnected = false; },
    closest: () => null,
    querySelectorAll: () => [],
    getBoundingClientRect() { return { left: 0, top: 0, width: el.clientWidth, height: el.clientHeight }; },
    getContext(kind) {
      if (kind === '2d') { if (!ctx2d) ctx2d = make2DCtx(el); return ctx2d; }
      return null;
    },
  };
  if (el.tagName === 'CANVAS') createdCanvases.push(el);
  return el;
}

const byId = {};
globalThis.document = {
  hidden: false,
  documentElement: makeMockEl('html'),
  getElementById: (id) => byId[id] || null,
  createElement: (tag) => makeMockEl(tag),
  createElementNS: (_, tag) => makeMockEl(tag),
  querySelectorAll: () => [],
  addEventListener: () => {},
  removeEventListener: () => {},
};
`

	body := `
const N = window.__nectere;
const G = N._graphInternals;

// 1) Celestial lazy per-body init, maskCv zeroing, cached gradients, release()
assert(N._celestialLoaded === true, 'N._celestialLoaded must be true');
assert(N.celestial && typeof N.celestial.draw === 'function' && typeof N.celestial.release === 'function', 'N.celestial contract');
assert(N._graphCelestial.isInitialized() === false, 'celestial must start uninitialized');

const celCv = makeMockEl('canvas');
const celCtx = celCv.getContext('2d');
const beforeAstra = gradStats.radial + gradStats.linear;
assert(N.celestial.draw(celCtx, 'astra', 32, 0.5, false, 1) === true, 'astra draw must succeed');
const afterAstra1 = gradStats.radial + gradStats.linear;
const stAstra = N.celestial.getStats();
assert(stAstra.terra === false && stAstra.luna === false && stAstra.sol === false && stAstra.lut === false && stAstra.buffers === 0,
  'drawing astra must allocate zero planet atlases/buffers: ' + JSON.stringify(stAstra));
assert(N._graphCelestial.isInitialized() === false, 'astra must not mark planet atlases initialized');
// Second astra frame at same size/light/bright should reuse cached gradients (0 new)
assert(N.celestial.draw(celCtx, 'astra', 32, 1.25, false, 1) === true, 'astra second draw');
assert(gradStats.radial + gradStats.linear === afterAstra1 && afterAstra1 > beforeAstra,
  'astra frame 2+ must reuse cached gradients (before=' + beforeAstra + ', f1=' + afterAstra1 + ', f2=' + (gradStats.radial + gradStats.linear) + ')');

// Terra builds only terra atlas + 1 buffer, zeroes maskCv right after getImageData
assert(N.celestial.draw(celCtx, 'terra', 32, 0.1, false, 1) === true, 'terra draw');
const stTerra = N.celestial.getStats();
assert(stTerra.terra === true && stTerra.luna === false && stTerra.sol === false && stTerra.lut === true && stTerra.buffers === 1,
  'terra must lazily build only terra: ' + JSON.stringify(stTerra));
assert(maskState.zeroedAfterGetImageData === true, 'maskCv must be zeroed immediately after getImageData');
// Warm terra front+back moon phases then verify 0 new gradients
for (let i = 0; i < 8; i++) N.celestial.draw(celCtx, 'terra', 32, i * 0.9, false, 1);
const terraWarmGrads = gradStats.radial + gradStats.linear;
for (let i = 8; i < 20; i++) N.celestial.draw(celCtx, 'terra', 32, i * 0.9, false, 1);
assert(gradStats.radial + gradStats.linear === terraWarmGrads, 'terra steady frames must not allocate gradients');

// Sol builds only sol (+ existing terra), leaving luna null
assert(N.celestial.draw(celCtx, 'sol', 32, 0.1, false, 1) === true, 'sol draw');
const stSol = N.celestial.getStats();
assert(stSol.sol === true && stSol.luna === false && stSol.buffers === 2, 'sol must leave luna unallocated: ' + JSON.stringify(stSol));
const bufsBeforeRelease = createdCanvases.filter((c) => c.width === 96 && c.height === 96);
assert(bufsBeforeRelease.length === 2, 'expected 2 active 96x96 sphere buffers');

N.celestial.release();
assert(N._graphCelestial.isInitialized() === false && N.celestial.getStats().buffers === 0, 'release() must clear celestial cache');
assert(bufsBeforeRelease.every((c) => c.width === 0 && c.height === 0), 'release() must zero 96x96 buffer canvases');

// 2) gyroPtPool high-water mark (never truncated on smaller element)
const gCv = makeMockEl('canvas');
const gCtx = gCv.getContext('2d');
assert(N.gyro.registerCanvas(gCv, 'xe', 32, 'seed-xe') === true, 'register xe');
const highPool = N.gyro.getStats().poolSize;
assert(highPool >= 40, 'expected xe pool >= 40, got ' + highPool);
assert(N.gyro.registerCanvas(gCv, 'h', 32, 'seed-h') === true, 'register h');
assert(N.gyro.getStats().poolSize === highPool, 'gyroPtPool must not truncate from ' + highPool + ' to ' + N.gyro.getStats().poolSize);

// 3) #sw-outcome and #confirm-dialog observed alongside #plan-detail
const dlgDetail = makeMockEl('dialog'); dlgDetail.id = 'plan-detail';
const dlgOutcome = makeMockEl('dialog'); dlgOutcome.id = 'sw-outcome';
const dlgConfirm = makeMockEl('dialog'); dlgConfirm.id = 'confirm-dialog';
byId['plan-detail'] = dlgDetail; byId['sw-outcome'] = dlgOutcome; byId['confirm-dialog'] = dlgConfirm;
const detailEvents = [];
G.subscribeDetail((open) => detailEvents.push(open));
const obsTargets = new Set(moRecords.flatMap((m) => m.targets.map((x) => x.el)));
assert(obsTargets.has(dlgDetail) && obsTargets.has(dlgOutcome) && obsTargets.has(dlgConfirm), 'must observe all 3 modal dialogs');
dlgOutcome.open = true;
for (const m of moRecords) if (m.targets.some((x) => x.el === dlgOutcome)) m.cb();
assert(G.isPlanDetailOpen() === true && detailEvents[detailEvents.length - 1] === true, '#sw-outcome open must notify');
dlgOutcome.open = false;
dlgConfirm.open = true;
for (const m of moRecords) if (m.targets.some((x) => x.el === dlgOutcome)) m.cb();
assert(G.isPlanDetailOpen() === true, '#confirm-dialog open must keep detailOpen true');
dlgConfirm.open = false;
for (const m of moRecords) if (m.targets.some((x) => x.el === dlgConfirm)) m.cb();
assert(G.isPlanDetailOpen() === false && detailEvents[detailEvents.length - 1] === false, 'closing all dialogs must notify false');

// 4) populateModelBadge useSharedOverlay + allowGyro:false fallback
const hostG = document.createElementNS('http://www.w3.org/2000/svg', 'g');
const physBadge = { pack: 'physics', kind: 'element', key: 'kr', tone: 'kr', text: 'Kr', fullLabel: 'Krypton' };
const ovRes = G.populateModelBadge(hostG, physBadge, { useSharedOverlay: true, size: 28, seed: 'n-1' });
assert(ovRes.w === 28 && ovRes.h === 28 && ovRes.overlayBadge?.elKey === 'kr' && ovRes.overlayBadge?.size === 28 && ovRes.overlayBadge?.seed === 'n-1',
  'useSharedOverlay must return overlayBadge descriptor');
assert(!hostG.children.some((c) => c.tagName === 'FOREIGNOBJECT'), 'useSharedOverlay must not create <foreignObject>');
const staticRes = G.populateModelBadge(hostG, physBadge, { useSharedOverlay: true, allowGyro: false, size: 28 });
assert(!staticRes.overlayBadge && hostG.children.length >= 2, 'allowGyro=false must render static SVG fallback');

// 5) Shared overlay host caps at 24 highest-priority entries, and releaseBuffers zeroes + resumes
const ovCv = makeMockEl('canvas');
ovCv._trackTranslate = true;
const entries = Array.from({ length: 30 }, (_, i) => ({ key: 'k' + i, elKey: 'h', x: i * 10, y: 20, size: 24, seed: 's' + i, priority: i }));
translateLog = [];
assert(N.gyro.setOverlayHost('main', ovCv, () => entries) === true, 'setOverlayHost must succeed');
assert(translateLog.length === 24, 'overlay must draw at most 24 entries, drew ' + translateLog.length);
assert(translateLog.every(([x]) => x >= 60), 'overlay must select top 24 priority entries (x >= 60)');
assert(ovCv.width > 0 && ovCv.height > 0 && gCv.width > 0, 'overlay and gyro canvases must be sized');

let celReleases = 0;
const origRelease = N.celestial.release;
N.celestial.release = () => { celReleases++; origRelease(); };
// While blurred (still visible), gyro buffers stay painted and tickOverlay can statically reposition without restarting animation.
emitWin('blur');
advanceClock(4500);
assert(N.visibility.isBlurred() === true && gCv.width > 0 && ovCv.width > 0, 'visible blur must keep gyro + overlay canvases painted');
translateLog = [];
assert(N.gyro.tickOverlay('main') === 24 && translateLog.length === 24, 'tickOverlay while blurred must statically reposition badges');
emitWin('focus');
// Also ensure sprite cache is populated, then test occlusion pause delay (2000ms)
assert(N.gyro.getStats().sprites > 0, 'expected non-empty gyroSpriteCache');
emitWin('nectere:host-visibility', { detail: { occluded: true } });
advanceClock(1000);
assert(gCv.width > 0 && ovCv.width > 0, 'gyro buffers kept during 2000ms occlusion grace');
advanceClock(1100);
assert(gCv.width === 0 && gCv.height === 0 && ovCv.width === 0 && ovCv.height === 0, 'pause delay must release gyro + overlay canvases');
assert(N.gyro.getStats().sprites === 0 && celReleases >= 1, 'releaseBuffers must clear sprites and call N.celestial.release()');
emitWin('nectere:host-visibility', { detail: { visible: true } });
N.gyro.redrawAll();
assert(gCv.width > 0 && ovCv.width > 0, 'resume/redrawAll must restore connected gyro + overlay canvases');
N.gyro.clearOverlayHost('main');
assert(ovCv.width === 0 && N.gyro.getStats().overlayHosts === 0, 'clearOverlayHost must zero canvas and remove host');

// 6) gyroSpriteCache true LRU eviction
N.gyro.releaseBuffers();
const lruCtx = makeMockEl('canvas').getContext('2d');
const spriteStart = createdCanvases.length;
for (let i = 0; i < 48; i++) {
  // Unique brightness via direct getGyroPlateSprite / drawElement key
  N.gyro.drawElement(lruCtx, 24, { key: 'lru' + i, z: 1, coreType: 'nucleus', c1: [10 + i, 20, 30], c2: [10 + i, 40, 50], core: [255, 255, 255], coreHex: '#fff', planes: [] }, 0, false, 1, 0);
}
const lruSprites = createdCanvases.slice(spriteStart);
assert(lruSprites.length === 48 && N.gyro.getStats().sprites === 48, 'expected 48 cached sprites, got ' + N.gyro.getStats().sprites);
// Touch lru0 so lru1 becomes least-recently used
N.gyro.drawElement(lruCtx, 24, { key: 'lru0', z: 1, coreType: 'nucleus', c1: [10, 20, 30], c2: [10, 40, 50], core: [255, 255, 255], coreHex: '#fff', planes: [] }, 0, false, 1, 0);
// Insert lru48 -> evicts lru1, keeps lru0
N.gyro.drawElement(lruCtx, 24, { key: 'lru48', z: 1, coreType: 'nucleus', c1: [90, 20, 30], c2: [90, 40, 50], core: [255, 255, 255], coreHex: '#fff', planes: [] }, 0, false, 1, 0);
assert(lruSprites[0].width > 0, 'recently touched LRU entry lru0 must remain cached');
assert(lruSprites[1].width === 0, 'least-recently used entry lru1 must be evicted and zeroed');

// 7) Lazy N.chunks.load('celestial') on first physics celestial badge
const savedGC = N._graphCelestial;
const savedC = N.celestial;
const savedLoaded = N._celestialLoaded;
delete N._graphCelestial; delete N.celestial; N._celestialLoaded = false;
const chunkLoads = [];
N.chunks = { load: (name) => { chunkLoads.push(name); return Promise.resolve(false); } };
G.populateModelBadge(hostG, { pack: 'elements', kind: 'celestial', key: 'terra', tone: 'terra', text: 'Tr' }, { useSharedOverlay: true });
assert(chunkLoads.length === 0, 'static elements celestial badge must not trigger chunk load');
G.populateModelBadge(hostG, { pack: 'physics', kind: 'celestial', key: 'terra', tone: 'terra', text: 'Tr' }, { useSharedOverlay: true });
assert(chunkLoads.length === 1 && chunkLoads[0] === 'celestial', 'first physics celestial badge must call N.chunks.load(celestial)');
N._graphCelestial = savedGC; N.celestial = savedC; N._celestialLoaded = savedLoaded;
N.celestial.release = origRelease;

// 8) 05_example_plan.js show(false) destroys controller and nulls refs
const exParent = makeMockEl('div');
const exBox = makeMockEl('div'); exBox.parentElement = exParent;
const exSvg = makeMockEl('svg');
const exSpeaker = makeMockEl('div');
const exMsg = makeMockEl('div');
byId['example-graph-box'] = exBox;
byId['example-graph'] = exSvg;
byId['example-speaker'] = exSpeaker;
byId['example-message'] = exMsg;
let createdCtrls = 0, destroyedCtrls = 0, unsubCount = 0;
N.store = { subscribe: () => () => { unsubCount++; } };
N.graph = {
  optionCScaleMetrics: () => ({ denseLrMin: 120, lrGapX: 24 }),
  createGraphController: () => {
    createdCtrls++;
    return { update() {}, setSelectedKey() {}, destroy() { destroyedCtrls++; } };
  },
};
const roBefore = roRecords.length;
N.examplePlan.show(true);
assert(createdCtrls === 1 && roRecords.length === roBefore + 1, 'show(true) must create controller and ResizeObserver');
N.examplePlan.show(false);
assert(destroyedCtrls === 1 && unsubCount === 1 && roRecords[roBefore].disconnected === true, 'show(false) must destroy graph, unsubscribe, and disconnect observer');
N.examplePlan.show(false);
assert(destroyedCtrls === 1 && unsubCount === 1, 'repeated show(false) must be a no-op');
N.examplePlan.show(true);
assert(createdCtrls === 2, 'subsequent show(true) after show(false) must create a fresh controller');
N.examplePlan.show(false);
assert(destroyedCtrls === 2, 'second show(false) must destroy second controller');
`

	assets := []string{
		"assets/js/01_format.js",
		"assets/js/04_graph.js",
		"assets/js/04_graph_celestial.js",
		"assets/js/04_graph_motion_gen.js",
		"assets/js/04_graph_atlas.js",
		"assets/js/05_example_plan.js",
	}
	runJSHarness(t, "backdrop_gyro_overlay_celestial_example", assets, true, prelude, body)
}

func TestBackdrop_ReplayModalAndSwiftShaderLowPowerRuntime(t *testing.T) {
	prelude := `
let fakeNow = 1000;
let nextTimerId = 1;
const timers = new Map();
const rafQueue = [];
globalThis.performance = { now: () => fakeNow };
globalThis.requestAnimationFrame = (fn) => { rafQueue.push(fn); return rafQueue.length; };
globalThis.cancelAnimationFrame = () => {};
globalThis.setTimeout = (fn, ms) => { const id = nextTimerId++; timers.set(id, { fn, at: fakeNow + (ms || 0) }); return id; };
globalThis.clearTimeout = (id) => { timers.delete(id); };
globalThis.advanceClock = (ms) => {
  fakeNow += ms;
  for (const [id, t] of [...timers.entries()]) {
    if (t.at <= fakeNow) { timers.delete(id); t.fn(); }
  }
  while (rafQueue.length) rafQueue.shift()(fakeNow);
};
globalThis.matchMedia = () => ({ matches: false });
const lsData = new Map([['nectere_graph_bg_theme', 'krypton']]);
globalThis.localStorage = {
  getItem: (k) => (lsData.has(k) ? lsData.get(k) : null),
  setItem: (k, v) => lsData.set(k, String(v)),
  removeItem: (k) => lsData.delete(k),
};

const moRecords = [];
globalThis.MutationObserver = class {
  constructor(cb) { this.cb = cb; this.targets = []; moRecords.push(this); }
  observe(el, opts) { this.targets.push({ el, opts }); }
  disconnect() {}
};

const glCalls = {
  created: 0, draws: 0, fboCreated: 0, texCreated: 0, progCreated: 0, lostCtx: 0,
  rendererStr: 'ANGLE (Apple, Apple M3 Pro, OpenGL 4.1)',
  enableFbo: true,
};
function makeMockGL() {
  glCalls.created++;
  return {
    VERTEX_SHADER: 1, FRAGMENT_SHADER: 2, COMPILE_STATUS: 3, LINK_STATUS: 4,
    ARRAY_BUFFER: 5, STATIC_DRAW: 6, FLOAT: 7, TEXTURE0: 8, TEXTURE1: 9, TEXTURE_2D: 10,
    UNPACK_ALIGNMENT: 11, TEXTURE_MIN_FILTER: 12, TEXTURE_MAG_FILTER: 13,
    NEAREST: 14, LINEAR: 15, TEXTURE_WRAP_S: 16, TEXTURE_WRAP_T: 17, CLAMP_TO_EDGE: 18,
    RGBA: 19, UNSIGNED_BYTE: 20, TRIANGLE_STRIP: 21,
    FRAMEBUFFER: 22, COLOR_ATTACHMENT0: 23, FRAMEBUFFER_COMPLETE: 24,
    createShader: () => ({}), shaderSource: () => {}, compileShader: () => {},
    getShaderParameter: () => true, deleteShader: () => {},
    createProgram: () => { glCalls.progCreated++; return {}; },
    attachShader: () => {}, linkProgram: () => {},
    getProgramParameter: () => true, deleteProgram: () => {},
    createBuffer: () => ({}), bindBuffer: () => {}, bufferData: () => {}, deleteBuffer: () => {},
    getAttribLocation: () => 0, enableVertexAttribArray: () => {}, vertexAttribPointer: () => {},
    createTexture: () => { glCalls.texCreated++; return {}; },
    activeTexture: () => {}, bindTexture: () => {}, pixelStorei: () => {}, texParameteri: () => {}, texImage2D: () => {}, deleteTexture: () => {},
    createFramebuffer: () => { glCalls.fboCreated++; return {}; },
    bindFramebuffer: () => {}, framebufferTexture2D: () => {},
    checkFramebufferStatus: () => (glCalls.enableFbo ? 24 : 0),
    deleteFramebuffer: () => {},
    getUniformLocation: (_, name) => name, viewport: () => {}, useProgram: () => {},
    uniform1i: () => {}, uniform1f: () => {}, uniform2f: () => {}, uniform3f: () => {}, uniform4f: () => {}, uniform4fv: () => {},
    drawArrays: () => { glCalls.draws++; },
    getParameter: (p) => (p === 0x9246 ? glCalls.rendererStr : ''),
    getExtension: (name) => {
      if (name === 'WEBGL_lose_context') return { loseContext: () => { glCalls.lostCtx++; } };
      if (name === 'WEBGL_debug_renderer_info') return { UNMASKED_RENDERER_WEBGL: 0x9246 };
      return null;
    },
  };
}

const byId = {};
function makeMockEl(tag) {
  const attrs = {};
  const classes = new Set();
  const listeners = new Map();
  const el = {
    tagName: String(tag).toUpperCase(), id: '', style: {}, dataset: {}, className: '',
    isConnected: true, open: false, width: 0, height: 0, clientWidth: 1280, clientHeight: 720,
    scrollLeft: 0, scrollTop: 0, children: [], parentNode: null, parentElement: null, firstChild: null,
    classList: { contains: (c) => classes.has(c), add: (c) => classes.add(c), remove: (c) => classes.delete(c), toggle: () => {} },
    setAttribute: (k, v) => { attrs[k] = String(v); },
    removeAttribute: (k) => { delete attrs[k]; },
    getAttribute: (k) => (k in attrs ? attrs[k] : null),
    addEventListener: (ev, fn) => { if (!listeners.has(ev)) listeners.set(ev, []); listeners.get(ev).push(fn); },
    removeEventListener: (ev, fn) => { const a = listeners.get(ev); if (a) listeners.set(ev, a.filter((x) => x !== fn)); },
    appendChild(c) { c.parentNode = el; c.parentElement = el; el.children.push(c); el.firstChild = el.children[0] || null; return c; },
    removeChild(c) { el.children = el.children.filter((x) => x !== c); c.parentNode = null; el.firstChild = el.children[0] || null; },
    insertBefore(c) { c.parentNode = el; c.parentElement = el; el.children.unshift(c); el.firstChild = el.children[0] || null; return c; },
    remove() { el.isConnected = false; },
    closest: () => null,
    querySelectorAll: () => [],
    getBoundingClientRect() { return { left: 0, top: 0, width: el.clientWidth, height: el.clientHeight }; },
    getContext(kind) {
      if (this._ctxMode && this._ctxMode !== kind) return null;
      if (kind === 'webgl') { this._ctxMode = 'webgl'; return makeMockGL(); }
      if (kind === '2d') {
        this._ctxMode = '2d';
        return {
          setTransform() {}, translate() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
          arc() {}, fill() {}, stroke() {}, save() {}, restore() {}, roundRect() {}, arcTo() {}, closePath() {},
          drawImage() {},
          createRadialGradient: () => ({ addColorStop() {} }),
          createLinearGradient: () => ({ addColorStop() {} }),
        };
      }
      return null;
    },
  };
  return el;
}

const dlgReplay = makeMockEl('dialog');
dlgReplay.id = 'replay';
byId['replay'] = dlgReplay;

globalThis.document = {
  hidden: false,
  documentElement: makeMockEl('html'),
  getElementById: (id) => byId[id] || null,
  createElement: (tag) => makeMockEl(tag),
  createElementNS: (_, tag) => makeMockEl(tag),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  removeEventListener: () => {},
};
`

	body := `
const N = window.__nectere;
const G = N._graphInternals;

// 1) 2-pass WebGL FBO active on hardware GPU & example-plan does not overwrite primary N.livingGrid
const surface = makeMockEl('div');
const viewport = makeMockEl('div'); viewport.parentElement = surface;
const svg = makeMockEl('svg');
const lg = G.createLivingAsciiGrid(viewport, svg);
assert(lg.getPerfStats().webgl === true && glCalls.fboCreated >= 1 && glCalls.texCreated >= 2 && glCalls.progCreated >= 2,
  'expected 2-pass WebGL FBO init on hardware GL, fbos=' + glCalls.fboCreated + ' tex=' + glCalls.texCreated + ' prog=' + glCalls.progCreated);
assert(N.livingGrid === lg, 'primary livingGrid set');

const exSurf = makeMockEl('div');
const exVp = makeMockEl('div'); exVp.parentElement = exSurf;
const exLg = G.createLivingAsciiGrid(exVp, makeMockEl('svg'), { isPrimary: false });
assert(N.livingGrid === lg, 'secondary example-plan livingGrid must not overwrite N.livingGrid');
exLg.destroy();
assert(N.livingGrid === lg, 'destroying secondary livingGrid must not null primary N.livingGrid');

// 2) #replay open pauses backdrop/gyro, sets data-ui-paused=1, soft-releases without loseContext, and resumes on close
const ovCv = makeMockEl('canvas');
ovCv.clientWidth = 3840; ovCv.clientHeight = 2160;
const ovEntries = [{ key: 'k1', elKey: 'kr', x: 40, y: 40, size: 28, seed: 's1', priority: 100 }];
assert(N.gyro.setOverlayHost('main', ovCv, () => ovEntries) === true, 'setOverlayHost active');
assert(ovCv.width * ovCv.height <= 700000 && ovCv.width * ovCv.height > 0,
  'shared gyro overlay pixel area must cap at <=700000 px on 4K, got ' + (ovCv.width * ovCv.height));

const lostBeforeReplay = glCalls.lostCtx;
const canvasBeforeReplay = surface.children[0];
dlgReplay.open = true;
for (const m of moRecords) if (m.targets.some((x) => x.el === dlgReplay)) m.cb();
assert(N.isPlanDetailOpen() === true && N.graph.isPlanDetailOpen() === true, '#replay open must make isPlanDetailOpen() true');
assert(document.documentElement.getAttribute('data-ui-paused') === '1', '#replay open must set data-ui-paused=1');
assert(ovCv.width === 0 && ovCv.height === 0, '#replay open must zero gyro overlay canvas');
advanceClock(350);
assert(lg.getPerfStats().backingW === 0 && lg.getPerfStats().backingH === 0, '#replay open must soft-release backdrop buffer after ~300ms');
assert(glCalls.lostCtx === lostBeforeReplay && surface.children[0] === canvasBeforeReplay, 'modal soft-release must not loseContext or swap canvas');

dlgReplay.open = false;
for (const m of moRecords) if (m.targets.some((x) => x.el === dlgReplay)) m.cb();
assert(N.graph.isPlanDetailOpen() === false, '#replay close must clear isPlanDetailOpen()');
assert(!document.documentElement.getAttribute('data-ui-paused'), '#replay close must clear data-ui-paused');
assert(lg.getPerfStats().backingW > 0 && ovCv.width > 0, '#replay close must resume backdrop and overlay canvas');

// Empty overlay entries zeroes overlay canvas cleanly
ovEntries.length = 0;
N.gyro.tickOverlay('main');
assert(ovCv.width === 0 && ovCv.height === 0, 'empty overlay entries must zero overlay canvas to 0x0');
N.gyro.clearOverlayHost('main');

// 3) SwiftShader renderer string triggers loseContext + software 2D fallback + data-low-power=1 without touching graph-bg pref
lg.destroy();
lsData.set(G.LA_STORAGE_KEY, 'krypton');
glCalls.lostCtx = 0;
glCalls.rendererStr = 'ANGLE (Google, Vulkan 1.3.0 (SwiftShader Device (Subzero) (0x0000C0DE)), SwiftShader driver)';
const swSurf = makeMockEl('div');
const swVp = makeMockEl('div'); swVp.parentElement = swSurf;
const swLg = G.createLivingAsciiGrid(swVp, makeMockEl('svg'));
const swSt = swLg.getPerfStats();
assert(glCalls.lostCtx >= 1, 'SwiftShader WebGL must call loseContext() immediately');
assert(swSt.webgl === false && swLg.getTheme() === 'krypton', 'SwiftShader must fall back to 2D without overwriting saved theme');
assert(lsData.get(G.LA_STORAGE_KEY) === 'krypton', 'SwiftShader fallback must preserve saved graph-bg pref in localStorage');
assert(document.documentElement.getAttribute('data-low-power') === '1' && G.isLowPowerMode() === true, 'SwiftShader must set data-low-power=1');
swLg.destroy();
`

	assets := []string{
		"assets/js/01_format.js",
		"assets/js/04_graph.js",
		"assets/js/04_graph_motion_gen.js",
		"assets/js/04_graph_atlas.js",
		"assets/js/04_graph_backdrop.js",
	}
	runJSHarness(t, "backdrop_replay_modal_swiftshader", assets, true, prelude, body)
}

// Values captured from the classic canvas with a moving pointer and a tilted field.
func TestBackdropFariClassicFrame(t *testing.T) {
	runJSHarness(t, "fari_classic_frame", []string{
		"js:window.__nectere = { _graphInternals: {} };", "assets/js/04_graph_motion_gen.js",
	}, true, "", `
const m = window.__nectere._graphInternals.motion;
const s = {cssW:320,cssH:250,zoom:0.79,curWindAng:0.81,simTime:35.01,originX:-37.2,originY:100.7,
  sloshX:0.83,sloshY:-0.44,sloshAdvX:1.34,sloshAdvY:-2.56,sloshWavePhase:3.5,
  sloshSpeed:0.9,sloshSplash:0.3,mouseX:155,mouseY:180,mouseEnergy:0.69,isStrokes:1};
const near = (a, b) => a.length === b.length && a.every((v,i)=>Math.abs(v-b[i])<1e-8);
let count = 0, sample;
function record(...args) { if (count++ === 510) sample = args; }
assert(m.field(s,{line:record}) === 735 && count === 735, "stroke count");
assert(near(sample,[179.8861685504,176.2102385825,185.7138314496,181.1897614175,11]), "classic stroke");
s.isStrokes = 0;
count = 0;
assert(m.field(s,{stamp:record}) === 735 && count === 735, "stamp count");
assert(near(sample,[32,180.3,175.2,1,11]), "classic stamp");
s.cssW = 1e7;
s.cssH = 35;
assert(m.field(s,{stamp:record}) === 4096, "panoramic cell limit");
s.cssH = 0;
assert(m.field(s,{}) === 0, "empty height");
`)
}

func TestBackdrop_Stage8StatePoolsRuntime(t *testing.T) {
	prelude := `
let fakeNow = 1000;
let reducedMotion = false;
let webglEnabled = true;
const rafQueue = [];
globalThis.performance = { now: () => fakeNow };
globalThis.requestAnimationFrame = (fn) => { rafQueue.push(fn); return rafQueue.length; };
globalThis.cancelAnimationFrame = () => {};
globalThis.setTimeout = (fn) => 1;
globalThis.clearTimeout = () => {};
globalThis.matchMedia = (q) => ({ matches: q.includes('reduced-motion') ? reducedMotion : false });
const lsData = new Map();
globalThis.localStorage = {
  getItem: (k) => (lsData.has(k) ? lsData.get(k) : null),
  setItem: (k, v) => lsData.set(k, String(v)),
  removeItem: (k) => lsData.delete(k),
};
const glCalls = { zooms: [], draws: 0 };
function makeMockGL() {
  return {
    VERTEX_SHADER: 1, FRAGMENT_SHADER: 2, COMPILE_STATUS: 3, LINK_STATUS: 4,
    ARRAY_BUFFER: 5, STATIC_DRAW: 6, FLOAT: 7, TEXTURE0: 8, TEXTURE_2D: 10,
    UNPACK_ALIGNMENT: 11, TEXTURE_MIN_FILTER: 12, TEXTURE_MAG_FILTER: 13,
    NEAREST: 14, TEXTURE_WRAP_S: 16, TEXTURE_WRAP_T: 17, CLAMP_TO_EDGE: 18,
    RGBA: 19, UNSIGNED_BYTE: 20, TRIANGLE_STRIP: 21,
    createShader: () => ({}), shaderSource: () => {}, compileShader: () => {},
    getShaderParameter: () => true, deleteShader: () => {},
    createProgram: () => ({}), attachShader: () => {}, linkProgram: () => {},
    getProgramParameter: () => true, deleteProgram: () => {},
    createBuffer: () => ({}), bindBuffer: () => {}, bufferData: () => {}, deleteBuffer: () => {},
    getAttribLocation: () => 0, enableVertexAttribArray: () => {}, vertexAttribPointer: () => {},
    createTexture: () => ({}), activeTexture: () => {}, bindTexture: () => {}, pixelStorei: () => {},
    texParameteri: () => {}, texImage2D: () => {}, deleteTexture: () => {},
    getUniformLocation: (_, name) => name, viewport: () => {}, useProgram: () => {},
    uniform1i: () => {},
    uniform1f: (loc, v) => { if (loc === 'uZoom') glCalls.zooms.push(v); },
    uniform2f: () => {}, uniform3f: () => {}, uniform4f: () => {}, uniform4fv: () => {},
    drawArrays: () => { glCalls.draws++; },
    getParameter: () => 'ANGLE (Test GPU)',
    getExtension: (n) => (n === 'WEBGL_lose_context' ? { loseContext() {} } : null),
  };
}
let gradCreates = 0;
const draws2d = [];
let ctx2dNullAfterGl = 0;
function makeMockEl(tag) {
  const attrs = {};
  const classes = new Set();
  const el = {
    tagName: String(tag).toUpperCase(), style: {}, dataset: {}, className: '',
    isConnected: true, width: 0, height: 0, clientWidth: 1200, clientHeight: 800,
    scrollLeft: 0, scrollTop: 0, children: [], parentNode: null, parentElement: null, firstChild: null,
    _rect: null,
    classList: { contains: (c) => classes.has(c), add: (c) => classes.add(c), remove: (c) => classes.delete(c), toggle: () => {} },
    setAttribute: (k, v) => { attrs[k] = String(v); },
    removeAttribute: (k) => { delete attrs[k]; },
    getAttribute: (k) => (k in attrs ? attrs[k] : null),
    addEventListener: () => {}, removeEventListener: () => {},
    appendChild(c) { c.parentNode = el; c.parentElement = el; el.children.push(c); el.firstChild = el.children[0] || null; return c; },
    removeChild(c) { el.children = el.children.filter((x) => x !== c); c.parentNode = null; el.firstChild = el.children[0] || null; },
    insertBefore(c) { c.parentNode = el; c.parentElement = el; el.children.unshift(c); el.firstChild = el.children[0] || null; return c; },
    remove() { el.isConnected = false; if (el.parentNode) el.parentNode.removeChild(el); },
    closest: () => null, querySelectorAll: () => [],
    getBoundingClientRect() { return el._rect || { left: 0, top: 0, width: el.clientWidth, height: el.clientHeight }; },
    getContext(kind) {
      if (this._ctxMode && this._ctxMode !== kind) { if (kind === '2d') ctx2dNullAfterGl++; return null; }
      if (kind === 'webgl') { if (!webglEnabled) return null; this._ctxMode = 'webgl'; return makeMockGL(); }
      if (kind === '2d') {
        this._ctxMode = '2d';
        let curTx = [1, 0, 0, 1, 0, 0];
        const ctx = {
          canvas: el, globalCompositeOperation: 'source-over', globalAlpha: 1, fillStyle: '',
          save() {}, restore() {}, clearRect() {},
          setTransform(a, b, c, d, e, f) { curTx = [a, b, c, d, e, f]; },
          fillRect(x, y, w, h) {
            if (ctx.globalCompositeOperation === 'screen') {
              draws2d.push({ cls: el.className, alpha: ctx.globalAlpha, stop0: ctx.fillStyle?.stop0 || '', tx: curTx.slice(), bw: el.width, bh: el.height });
            }
          },
          beginPath() {}, moveTo() {}, lineTo() {}, stroke() {},
          createRadialGradient() {
            gradCreates++;
            const g = { stop0: '', addColorStop(off, col) { if (off === 0) g.stop0 = col; } };
            return g;
          },
        };
        return ctx;
      }
      return null;
    },
  };
  return el;
}
globalThis.document = {
  hidden: false, documentElement: makeMockEl('html'),
  createElement: (tag) => makeMockEl(tag), createElementNS: (_, tag) => makeMockEl(tag),
  getElementById: () => null, querySelectorAll: () => [], addEventListener: () => {}, removeEventListener: () => {},
};
`
	body := `
const N = window.__nectere;
const G = N._graphInternals;
const flushRaf = (dt = 100) => { fakeNow += dt; while (rafQueue.length) rafQueue.shift()(fakeNow); };

const surface = makeMockEl('div');
const viewport = makeMockEl('div'); viewport.parentElement = surface;
const svg = makeMockEl('svg'); svg._rect = { left: 20, top: 40, width: 1000, height: 600 };
const lg = G.createLivingAsciiGrid(viewport, svg);
assert(lg.getTheme() === 'titanium' && lg.getTexture() === 'ascii' && lg.getStatePools() === true, 'fresh backdrop defaults');
assert(surface.children.length === 1, 'empty scene does not lazily allocate pool canvas');

const nodes = [
  { key: 't:run', bucket: 'running' },
  { key: 't:ok', bucket: 'ok' },
  { key: 't:wait', bucket: 'waiting' },
  { key: 't:ghost', bucket: 'skipped' },
];
const pos = new Map([
  ['t:run', { x: 100, y: 100, w: 220, h: 114 }],
  ['t:ok', { x: 400, y: 100, w: 220, h: 114 }],
  ['t:wait', { x: 700, y: 100, w: 220, h: 114 }],
  ['t:ghost', { x: 900, y: 100, w: 220, h: 114 }],
]);

// Reduced motion -> static strengths (0.49, 0.29, 0.115), ghost omitted.
reducedMotion = true;
draws2d.length = 0;
lg.syncGraph({ orientation: 'TD', zoom: 1, nodes, pos });
assert(ctx2dNullAfterGl === 0, 'never calls getContext(2d) on WebGL canvas');
assert(surface.children.length === 2 && surface.children[0].className === 'living-grid-canvas' && surface.children[1].className === 'living-grid-pools-canvas',
  'pool canvas mounted lazily after main WebGL canvas');
const st1 = lg.getPerfStats();
assert(st1.poolCount === 3 && st1.poolBackingW * st1.poolBackingH > 0 && st1.poolBackingW * st1.poolBackingH <= 65536,
  '3 pools drawn within 64k px cap: ' + JSON.stringify(st1));
assert(draws2d.length === 3, 'expected 3 screen-blended pool draws, got ' + draws2d.length);
assert(Math.abs(draws2d[0].alpha - 0.49) < 0.005, 'running strength ~0.49, got ' + draws2d[0].alpha);
assert(Math.abs(draws2d[1].alpha - 0.29) < 0.005, 'ok strength ~0.29, got ' + draws2d[1].alpha);
assert(Math.abs(draws2d[2].alpha - 0.115) < 0.005, 'waiting strength ~0.115, got ' + draws2d[2].alpha);

// Brightness scales strength and caches gradients across redraws.
const gradsAfterFirst = gradCreates;
draws2d.length = 0;
lg.setBrightness(200, { instant: true });
assert(draws2d.length === 3 && Math.abs(draws2d[0].alpha - 0.9) < 0.005 && Math.abs(draws2d[1].alpha - 0.58) < 0.005,
  'brightness 200% scales and clamps pool strength: ' + JSON.stringify(draws2d.map((d) => d.alpha)));
assert(gradCreates === gradsAfterFirst, 'radial gradients reused from cache');

// Zoom below 0.65 clamps WebGL uZoom to 0.65 while pool center follows true zoom 0.4 + pan.
glCalls.zooms.length = 0;
draws2d.length = 0;
viewport.scrollLeft = 50;
viewport.scrollTop = 25;
svg._rect = { left: 20 - 50, top: 40 - 25, width: 400, height: 240 };
lg.syncViewport(0.4);
assert(glCalls.zooms[glCalls.zooms.length - 1] === 0.65, 'WebGL uZoom stays clamped to 0.65');
const d0 = draws2d[0];
const wantCx = (20 - 50) + (100 + 110) * 0.4;
const wantCy = (40 - 25) + (100 + 57) * 0.4;
const gotCx = d0.tx[4] * (1200 / d0.bw);
const gotCy = d0.tx[5] * (800 / d0.bh);
assert(Math.abs(gotCx - wantCx) < 1 && Math.abs(gotCy - wantCy) < 1,
  'pool center must follow true zoom+pan: got (' + gotCx + ',' + gotCy + ') want (' + wantCx + ',' + wantCy + ')');

// Toggle off releases pool canvas; toggle on restores.
lg.setStatePools(false, { persist: false });
assert(lg.getPerfStats().poolBackingW === 0 && lg.getPerfStats().poolCount === 0, 'setStatePools(false) releases pool canvas');
lg.setStatePools(true, { persist: false });
assert(lg.getPerfStats().poolBackingW > 0 && lg.getPerfStats().poolCount === 3, 'setStatePools(true) restores pool canvas');

// Theme off releases pool canvas; restore recovers.
lg.setTheme('off', { persist: false });
assert(lg.getPerfStats().poolBackingW === 0 && lg.getPerfStats().statePools === false, 'theme=off disables and releases pools');
lg.setTheme('titanium', { persist: false, instant: true });
assert(lg.getPerfStats().poolBackingW > 0 && lg.getPerfStats().poolCount === 3, 'restoring theme restores pools');

// 100-node scene caps rendered pools at <= BACKDROP_MAX_POOL_NODES (36).
const manyNodes = Array.from({ length: 100 }, (_, i) => ({ key: 'n:' + i, bucket: i % 3 === 0 ? 'running' : i % 3 === 1 ? 'ok' : 'waiting' }));
const manyPos = new Map(manyNodes.map((n, i) => [n.key, { x: (i % 10) * 80, y: Math.floor(i / 10) * 60, w: 60, h: 40 }]));
viewport.scrollLeft = 0; viewport.scrollTop = 0; svg._rect = { left: 0, top: 0, width: 1000, height: 800 };
lg.syncGraph({ orientation: 'TD', zoom: 1, nodes: manyNodes, pos: manyPos });
assert(lg.getPerfStats().poolCount === G.BACKDROP_MAX_POOL_NODES, '100-node scene caps pools at ' + G.BACKDROP_MAX_POOL_NODES + ', got ' + lg.getPerfStats().poolCount);

// Empty scene releases pool canvas.
lg.syncGraph({ orientation: 'TD', zoom: 1, nodes: [], pos: null });
assert(lg.getPerfStats().poolBackingW === 0 && lg.getPerfStats().poolCount === 0, 'empty scene releases pool canvas');

// Derived visualState parity with production 05_swarm_overview.js / 04_graph_nodes.js:
// precedence recovering > needs_input > review (status or witnessPips) > bucket, excluding ghosts.
lg.setBrightness(100, { instant: true });
const derivedNodes = [
  { key: 'd:rec', bucket: 'running', isRecovering: true },
  { key: 'd:inp', bucket: 'blocked', needsInput: true },
  { key: 'd:rev_st', bucket: 'waiting', status: 'reported' },
  { key: 'd:rev_wit', bucket: 'waiting', status: 'waiting_deps', witnessPips: [{ state: 'approve' }] },
  { key: 'd:prec', bucket: 'blocked', status: 'reported', needsInput: true, isRecovering: true },
  { key: 'd:prec_ir', bucket: 'waiting', status: 'reported', needsInput: true },
  { key: 'd:ghost_flag', bucket: 'running', isGhost: true, isRecovering: true },
  { key: 'd:ghost_st', bucket: 'waiting', status: 'superseded', needsInput: true },
];
const derivedPos = new Map(derivedNodes.map((n, i) => [n.key, { x: i * 100, y: 100, w: 80, h: 60 }]));
draws2d.length = 0;
lg.syncGraph({ orientation: 'TD', zoom: 1, nodes: derivedNodes, pos: derivedPos });
assert(draws2d.length === 6, 'derived scene draws 6 non-ghost pools (2 ghosts excluded), got ' + draws2d.length);
const stopByCx = (idx) => {
  const wantX = idx * 100 + 40;
  return draws2d.find((d) => Math.abs(d.tx[4] * (1200 / d.bw) - wantX) < 1);
};
assert(stopByCx(0)?.stop0 === 'rgba(39,232,192,1)' && Math.abs(stopByCx(0).alpha - 0.49) < 0.005, 'running+isRecovering -> heal teal');
assert(stopByCx(1)?.stop0 === 'rgba(255,119,112,1)' && Math.abs(stopByCx(1).alpha - 0.49) < 0.005, 'blocked+needsInput -> need coral');
assert(stopByCx(2)?.stop0 === 'rgba(252,182,49,1)' && Math.abs(stopByCx(2).alpha - 0.49) < 0.005, 'waiting+reported -> review amber');
assert(stopByCx(3)?.stop0 === 'rgba(252,182,49,1)' && Math.abs(stopByCx(3).alpha - 0.49) < 0.005, 'waiting+witnessPips approve -> review amber');
assert(stopByCx(4)?.stop0 === 'rgba(39,232,192,1)', 'precedence recovering > needs_input > review');
assert(stopByCx(5)?.stop0 === 'rgba(255,119,112,1)', 'precedence needs_input > review');

// Bucket-stable state change under reduced motion invalidates cached static pool signature and updates hue/strength.
const singlePos = new Map([['s:1', { x: 200, y: 200, w: 220, h: 114 }]]);
draws2d.length = 0;
lg.syncGraph({ orientation: 'TD', zoom: 1, nodes: [{ key: 's:1', bucket: 'waiting', status: 'waiting_deps' }], pos: singlePos });
assert(draws2d.length === 1 && draws2d[0].stop0 === 'rgba(86,154,212,1)' && Math.abs(draws2d[0].alpha - 0.115) < 0.005, 'initial waiting_deps -> queued');
draws2d.length = 0;
lg.syncGraph({ orientation: 'TD', zoom: 1, nodes: [{ key: 's:1', bucket: 'waiting', status: 'reported' }], pos: singlePos });
assert(draws2d.length === 1 && draws2d[0].stop0 === 'rgba(252,182,49,1)' && Math.abs(draws2d[0].alpha - 0.49) < 0.005, 'bucket-stable waiting_deps->reported updates to review');

// >128 node sampling prioritizes derived visual states ahead of plain waiting nodes and excludes ghosts.
const bigNodes = Array.from({ length: 150 }, (_, i) => ({ key: 'w:' + i, bucket: 'waiting', status: 'waiting_deps' }));
bigNodes.push(
  { key: 'hot:rec', bucket: 'running', isRecovering: true },
  { key: 'hot:inp', bucket: 'blocked', needsInput: true },
  { key: 'hot:rev', bucket: 'waiting', status: 'reported' },
  { key: 'hot:ghost', bucket: 'superseded', isGhost: true, isRecovering: true },
);
const bigPos = new Map(bigNodes.map((n, i) => [n.key, { x: (i % 15) * 60, y: Math.floor(i / 15) * 50, w: 40, h: 30 }]));
const { sampled } = G.sampleBackdropNodes(bigNodes, bigPos);
const sampledKeys = new Set(sampled.map((n) => n.key));
assert(sampled.length === G.BACKDROP_MAX_SYNC_NODES, '>128 sampling caps at ' + G.BACKDROP_MAX_SYNC_NODES);
assert(sampledKeys.has('hot:rec') && sampledKeys.has('hot:inp') && sampledKeys.has('hot:rev'), '>128 sampling retains derived hot states');
assert(!sampledKeys.has('hot:ghost'), '>128 sampling excludes ghost');
draws2d.length = 0;
lg.syncGraph({ orientation: 'TD', zoom: 1, nodes: bigNodes, pos: bigPos });
const bigStops = new Set(draws2d.map((d) => d.stop0));
assert(draws2d.length === G.BACKDROP_MAX_POOL_NODES && bigStops.has('rgba(39,232,192,1)') && bigStops.has('rgba(255,119,112,1)') && bigStops.has('rgba(252,182,49,1)'),
  '>128 end-to-end pool draw keeps derived hot hues within cap');

// Low-power mode suppresses pools.
lg.syncGraph({ orientation: 'TD', zoom: 1, nodes, pos });
G.setLowPowerMode(true);
lg.resize();
assert(lg.getPerfStats().poolBackingW === 0 && lg.getPerfStats().statePools === false, 'low-power suppresses pools');
G.setLowPowerMode(false);
lg.destroy();

// Canvas2D renderer draws pools directly on main canvas with 0 sibling pool canvas.
webglEnabled = false;
reducedMotion = false;
draws2d.length = 0;
const s2 = makeMockEl('div');
const v2 = makeMockEl('div'); v2.parentElement = s2;
const lg2 = G.createLivingAsciiGrid(v2, svg);
lg2.syncGraph({ orientation: 'TD', zoom: 1, nodes, pos });
flushRaf(120);
assert(lg2.getPerfStats().webgl === false && lg2.getPerfStats().poolCount === 3, 'Canvas2D draws 3 pools');
assert(s2.children.length === 1 && s2.children[0].className === 'living-grid-canvas', 'Canvas2D creates no sibling pool canvas');
assert(draws2d.some((d) => d.cls === 'living-grid-canvas'), 'Canvas2D pools rendered onto main canvas');
// Non-reduced motion pulses active strength slightly around 0.49 across frames.
const a1 = draws2d[0].alpha;
draws2d.length = 0;
flushRaf(600);
if (draws2d.length > 0) {
  assert(draws2d[0].alpha !== a1 && draws2d[0].alpha >= 0.43 && draws2d[0].alpha <= 0.55,
    'active pool should pulse gently around 0.49: ' + a1 + ' -> ' + draws2d[0].alpha);
}
// Occlusion/hidden releases pool canvas & pauses draws.
const drawsBeforeHide = draws2d.length;
document.hidden = true;
lg2.releaseNow();
assert(lg2.getPerfStats().poolCount === 0 && lg2.getPerfStats().poolBackingW === 0, 'releaseNow zeroes pools on Canvas2D');
document.hidden = false;
lg2.destroy();
`
	assets := []string{
		"assets/js/01_format.js",
		"assets/js/04_graph.js",
		"assets/js/04_graph_motion_gen.js",
		"assets/js/04_graph_atlas.js",
		"assets/js/04_graph_backdrop.js",
	}
	runJSHarness(t, "backdrop_stage8_state_pools", assets, true, prelude, body)
}
