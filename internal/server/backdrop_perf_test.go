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
	assertContainsAll(t, "04_graph_backdrop.js", backdrop,
		"uniform vec4 uSlosh;",
		"uniform vec4 uSloshMeta;",
		"MAX_BACKDROP_PIXELS_DESKTOP",
		"MAX_BACKDROP_PIXELS_MOBILE",
		"releaseBackingStore",
		"stepViscousPhysics",
		"targetFrameIntervalMs",
		"injectSlosh",
		"setGravityTarget",
		"recalibrateTilt",
		"getPerfStats",
		"deleteTexture",
		"deleteBuffer",
		"deleteProgram",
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
	)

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

const glCalls = { draws: 0, deletedTex: 0, deletedBuf: 0, deletedProg: 0, sloshUniforms: [] };
function makeMockGL() {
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
    getExtension: () => ({ loseContext: () => {} }),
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
      if (kind === 'webgl') return makeMockGL();
      if (kind === '2d') {
        return {
          setTransform() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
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

// Verify theme="off" releases backing buffer to 0x0
lg.setTheme('off', { persist: false });
const stOff = lg.getPerfStats();
assert(stOff.backingW === 0 && stOff.backingH === 0, 'theme=off must release backing buffer, got ' + stOff.backingW + 'x' + stOff.backingH);

// Verify restore reallocates cleanly & destroy frees all GL resources
lg.setTheme('helium', { persist: false });
const stBack = lg.getPerfStats();
assert(stBack.backingW > 0 && stBack.backingH > 0, 'restored theme must reallocate backing buffer');
lg.destroy();
assert(glCalls.deletedTex === 1 && glCalls.deletedBuf === 1 && glCalls.deletedProg === 1, 'destroy must free GL tex/buf/prog');
`

	assets := append(appJSFamilyModules("format"), appJSFamilyModules("graph")...)
	runJSHarness(t, "backdrop_viscous_perf_runtime", assets, true, prelude, body)
}
