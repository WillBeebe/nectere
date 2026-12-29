package server

import "testing"

func TestGraphScale_VirtualRenderCacheLODGyroAndParity_JSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
const realNow = () => Date.now();
let fakeNow = 10000;
Object.defineProperty(globalThis, 'performance', {
  value: { now: () => fakeNow },
  configurable: true,
  writable: true,
});

const rafQueue = new Map();
let rafSeq = 0;
globalThis.requestAnimationFrame = (fn) => {
  const id = ++rafSeq;
  rafQueue.set(id, fn);
  return id;
};
globalThis.cancelAnimationFrame = (id) => { rafQueue.delete(id); };
function flushRaf(limit = 32) {
  let ran = 0;
  while (rafQueue.size && ran < limit) {
    const batch = Array.from(rafQueue.entries());
    rafQueue.clear();
    for (const [, fn] of batch) { fn(fakeNow); ran += 1; }
  }
  return ran;
}

const timers = new Map();
let timerSeq = 0;
const timerLog = [];
globalThis.setTimeout = (fn, ms = 0) => {
  const id = ++timerSeq;
  timers.set(id, { fn, delay: ms });
  timerLog.push(ms);
  return id;
};
globalThis.clearTimeout = (id) => { timers.delete(id); };
function flushTimers() {
  let ran = 0;
  const batch = Array.from(timers.entries());
  timers.clear();
  for (const [, entry] of batch) { entry.fn(); ran += 1; }
  return ran;
}

const lsMap = new Map();
globalThis.localStorage = {
  getItem: (k) => (lsMap.has(k) ? lsMap.get(k) : null),
  setItem: (k, v) => lsMap.set(k, String(v)),
  removeItem: (k) => lsMap.delete(k),
};
globalThis.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.matchMedia = () => ({ matches: false });
globalThis.CSS = { escape: (x) => String(x) };
globalThis.innerWidth = 1000;
globalThis.devicePixelRatio = 1;

function makeMock2D() {
  return {
    globalAlpha: 1, globalCompositeOperation: 'source-over',
    fillStyle: '', strokeStyle: '', lineWidth: 1, lineCap: 'butt', lineJoin: 'miter',
    font: '', textBaseline: 'alphabetic',
    setTransform() {}, translate() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
    bezierCurveTo() {}, quadraticCurveTo() {}, setLineDash() {},
    arc() {}, arcTo() {}, roundRect() {}, closePath() {}, fill() {}, stroke() {}, save() {}, restore() {},
    fillText() {}, measureText: (s) => ({ width: String(s || '').length * 7 }),
    drawImage() {},
    createRadialGradient: () => ({ addColorStop() {} }),
    createLinearGradient: () => ({ addColorStop() {} }),
  };
}

let fragAppendCount = 0;
let domWriteSpy = false;
const idIndex = new Map();
function setConnected(node, on) {
  if (!node || typeof node !== 'object') return;
  node.isConnected = on;
  const id = node._attrs && node._attrs.id;
  if (id) {
    if (on) idIndex.set(id, node);
    else if (idIndex.get(id) === node) idIndex.delete(id);
  }
  const kids = node.children || [];
  for (let i = 0; i < kids.length; i++) setConnected(kids[i], on);
}

function makeTrackedClassList(el, initial) {
  const set = new Set(String(initial || '').split(/\s+/).filter(Boolean));
  const bump = () => { if (domWriteSpy) el._writes += 1; };
  return {
    add: (...c) => { bump(); c.forEach((x) => set.add(x)); },
    remove: (...c) => { bump(); c.forEach((x) => set.delete(x)); },
    toggle: (c, f) => {
      bump();
      if (f === undefined) { if (set.has(c)) { set.delete(c); return false; } set.add(c); return true; }
      if (f) set.add(c); else set.delete(c);
      return Boolean(f);
    },
    contains: (c) => set.has(c),
    toString: () => Array.from(set).join(' '),
  };
}

function matchSimpleSelector(el, sel) {
  const s = sel.trim();
  if (!s) return false;
  let rest = s;
  const tagM = rest.match(/^([a-zA-Z0-9_-]+)/);
  if (tagM) {
    if (el.tagName !== tagM[1].toUpperCase()) return false;
    rest = rest.slice(tagM[0].length);
  }
  while (rest.length) {
    const idM = rest.match(/^#([a-zA-Z0-9_-]+)/);
    if (idM) {
      if (el.getAttribute('id') !== idM[1]) return false;
      rest = rest.slice(idM[0].length);
      continue;
    }
    const notM = rest.match(/^:not\(\.([a-zA-Z0-9_-]+)\)/);
    if (notM) {
      if (el.classList && el.classList.contains(notM[1])) return false;
      rest = rest.slice(notM[0].length);
      continue;
    }
    const clsM = rest.match(/^\.([a-zA-Z0-9_-]+)/);
    if (clsM) {
      if (!el.classList || !el.classList.contains(clsM[1])) return false;
      rest = rest.slice(clsM[0].length);
      continue;
    }
    const attrM = rest.match(/^\[([^\]=]+)(?:="([^"]*)")?\]/);
    if (attrM) {
      const val = (attrM[1] === 'open' && el.open) ? '' : el.getAttribute(attrM[1]);
      if (attrM[2] !== undefined ? val !== attrM[2] : val === null) return false;
      rest = rest.slice(attrM[0].length);
      continue;
    }
    return false;
  }
  return true;
}

function makeNode(tag, connected = false) {
  const attrs = {};
  const ls = {};
  const children = [];
  let textVal = '';
  let rawHTML = '';
  let displayVal = '';
  const el = {
    nodeType: 1,
    tagName: String(tag || 'div').toUpperCase(),
    dataset: {},
    children,
    parentNode: null,
    parentElement: null,
    isConnected: connected,
    scrollLeft: 0,
    scrollTop: 0,
    scrollWidth: 0,
    scrollHeight: 0,
    clientWidth: 0,
    clientHeight: 0,
    width: 0,
    height: 0,
    listeners: ls,
    _writes: 0,
    _innerHTMLWrites: 0,
    _attrs: attrs,
    get firstChild() { return children[0] || null; },
    get firstElementChild() { return children[0] || null; },
    setAttribute(k, v) {
      if (domWriteSpy) el._writes += 1;
      if (k === 'id' && attrs.id && idIndex.get(attrs.id) === el) idIndex.delete(attrs.id);
      attrs[k] = String(v);
      if (k === 'id' && el.isConnected && attrs.id) idIndex.set(attrs.id, el);
      if (k === 'class') el.classList = makeTrackedClassList(el, v);
      if (k === 'style') {
        const m = String(v).match(/display\s*:\s*([^;]+)/);
        if (m) displayVal = m[1].trim();
      }
      if (k.startsWith('data-')) {
        const camel = k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
        el.dataset[camel] = String(v);
      }
    },
    getAttribute: (k) => (Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null),
    removeAttribute(k) {
      if (domWriteSpy) el._writes += 1;
      delete attrs[k];
    },
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener(ev, fn) {
      const arr = ls[ev];
      if (!arr) return;
      const i = arr.indexOf(fn);
      if (i >= 0) arr.splice(i, 1);
    },
    dispatchEvent(ev) {
      const list = (ls[ev.type] || []).slice();
      for (let i = 0; i < list.length; i++) list[i](ev);
    },
    appendChild(c) {
      if (!c) return c;
      if (domWriteSpy) el._writes += 1;
      if (c.nodeType === 11) {
        fragAppendCount += 1;
        const moved = c.children.splice(0, c.children.length);
        for (let i = 0; i < moved.length; i++) {
          const ch = moved[i];
          if (ch.parentNode && ch.parentNode !== el) ch.parentNode.removeChild(ch);
          ch.parentNode = ch.parentElement = el;
          children.push(ch);
          setConnected(ch, el.isConnected);
        }
        return c;
      }
      if (c.parentNode && c.parentNode !== el) c.parentNode.removeChild(c);
      children.push(c);
      c.parentNode = c.parentElement = el;
      setConnected(c, el.isConnected);
      return c;
    },
    insertBefore(c, ref) {
      if (!c) return c;
      if (domWriteSpy) el._writes += 1;
      if (c.parentNode && c.parentNode !== el) c.parentNode.removeChild(c);
      const idx = ref ? children.indexOf(ref) : -1;
      if (idx >= 0) children.splice(idx, 0, c);
      else children.push(c);
      c.parentNode = c.parentElement = el;
      setConnected(c, el.isConnected);
      return c;
    },
    removeChild(c) {
      if (domWriteSpy) el._writes += 1;
      const i = children.indexOf(c);
      if (i >= 0) children.splice(i, 1);
      if (c && c.parentNode === el) c.parentNode = c.parentElement = null;
      setConnected(c, false);
      return c;
    },
    remove() {
      if (el.parentNode) el.parentNode.removeChild(el);
      else setConnected(el, false);
    },
    focus() {},
    closest(sel) {
      const parts = String(sel || '').split(',');
      let cur = el;
      while (cur && cur.nodeType === 1) {
        for (let i = 0; i < parts.length; i++) if (matchSimpleSelector(cur, parts[i])) return cur;
        cur = cur.parentNode;
      }
      return null;
    },
    querySelector(sel) { return el.querySelectorAll(sel)[0] || null; },
    querySelectorAll(sel) {
      const parts = String(sel || '').split(',');
      const out = [];
      const walk = (node) => {
        const kids = node.children || [];
        for (let i = 0; i < kids.length; i++) {
          const c = kids[i];
          for (let j = 0; j < parts.length; j++) {
            if (matchSimpleSelector(c, parts[j])) { out.push(c); break; }
          }
          walk(c);
        }
      };
      walk(el);
      return out;
    },
    getBoundingClientRect() {
      const w = el.tagName === 'SVG' ? Number(attrs.width || 0) : (el.clientWidth || 0);
      const h = el.tagName === 'SVG' ? Number(attrs.height || 0) : (el.clientHeight || 0);
      return { left: 0, top: 0, width: w, height: h, right: w, bottom: h };
    },
    getContext(kind) {
      if (kind === '2d') return makeMock2D();
      return null;
    },
  };
  el.style = {
    setProperty(k, v) { if (domWriteSpy) el._writes += 1; el.style[k] = v; },
    get display() { return displayVal; },
    set display(v) { if (domWriteSpy) el._writes += 1; displayVal = String(v ?? ''); },
  };
  el.classList = makeTrackedClassList(el, '');
  Object.defineProperty(el, 'className', {
    get: () => el.classList.toString(),
    set: (v) => { el.classList = makeTrackedClassList(el, v); },
  });
  Object.defineProperty(el, 'textContent', {
    get: () => textVal,
    set: (v) => { if (domWriteSpy) el._writes += 1; textVal = String(v ?? ''); },
  });
  Object.defineProperty(el, 'innerHTML', {
    get: () => rawHTML,
    set: (v) => {
      if (domWriteSpy) el._writes += 1;
      el._innerHTMLWrites += 1;
      rawHTML = String(v ?? '');
      if (rawHTML === '') {
        for (let i = 0; i < children.length; i++) {
          children[i].parentNode = children[i].parentElement = null;
          setConnected(children[i], false);
        }
        children.length = 0;
      }
    },
  });
  return el;
}

function makeFragment() {
  return {
    nodeType: 11,
    children: [],
    appendChild(c) { this.children.push(c); return c; },
  };
}

function subtreeWrites(el) {
  let total = el._writes || 0;
  const kids = el.children || [];
  for (let i = 0; i < kids.length; i++) total += subtreeWrites(kids[i]);
  return total;
}

function resetSubtreeWrites(el) {
  el._writes = 0;
  const kids = el.children || [];
  for (let i = 0; i < kids.length; i++) resetSubtreeWrites(kids[i]);
}

function countListeners(el) {
  return Object.values(el.listeners || {}).reduce((s, arr) => s + arr.length, 0);
}

const headEl = makeNode('head', true);
const bodyEl = makeNode('body', true);
globalThis.getComputedStyle = () => ({ paddingTop: '0px' });
globalThis.document = {
  hidden: false,
  activeElement: null,
  documentElement: makeNode('html', true),
  head: headEl,
  body: bodyEl,
  createElement: (tag) => makeNode(tag, false),
  createElementNS: (_ns, tag) => makeNode(tag, false),
  createTextNode: (txt) => ({ nodeType: 3, textContent: String(txt ?? ''), isConnected: false, remove() {} }),
  createDocumentFragment: () => makeFragment(),
  getElementById: (id) => {
    const hit = idIndex.get(id);
    return (hit && hit.isConnected) ? hit : null;
  },
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  removeEventListener: () => {},
};
`

	body := `
const N = window.__nectere;
const { createGraphController } = N.graph;
const physBadge = {
  pack: 'physics', key: 'ti', kind: 'element', tone: 'ti',
  text: 'Ti', fullLabel: 'Titanium', sig: 'phys:ti', symbol: 'Ti', atomicNum: 22,
};

function makeHarness(w = 1000, h = 600, opts = {}) {
  const surface = makeNode('div', true);
  const viewport = makeNode('div', true);
  const svg = makeNode('svg', true);
  const emptyEl = makeNode('div', true);
  const controlsEl = makeNode('div', true);
  const legendEl = makeNode('div', true);
  surface.appendChild(viewport);
  viewport.appendChild(svg);
  bodyEl.appendChild(surface);
  const setSize = (nw, nh) => {
    surface.clientWidth = viewport.clientWidth = nw;
    surface.clientHeight = viewport.clientHeight = nh;
  };
  setSize(w, h);
  const ctrl = createGraphController({ svg, viewport, emptyEl, controlsEl, legendEl, prefix: 'sc', ...opts });
  return { surface, viewport, svg, emptyEl, controlsEl, legendEl, setSize, ctrl };
}

function makeLayeredGraph(layers, perLayer, opts = {}) {
  const nodes = [];
  const edges = [];
  let idx = 0;
  for (let l = 0; l < layers; l++) {
    for (let c = 0; c < perLayer; c++) {
      const id = 'n' + idx;
      const key = 'task:' + id;
      const bucket = typeof opts.bucketAt === 'function' ? opts.bucketAt(idx, l, c) : 'running';
      nodes.push({
        key, id, kind: 'task', shape: opts.shape || 'rect', dense: opts.dense !== false,
        title: 'Step ' + idx, subtitle: bucket + ' · @w' + idx, bucket, status: bucket === 'running' ? 'active' : bucket,
        modelBadge: opts.physics ? physBadge : null,
        modelTag: opts.physics ? 'Ti' : '',
      });
      if (l > 0) {
        const prevKey = 'task:n' + ((l - 1) * perLayer + c);
        edges.push({ key: prevKey + '->' + key + ':handoff', from: prevKey, to: key, kind: 'handoff', label: '' });
      }
      idx += 1;
    }
  }
  return {
    graphId: opts.graphId || 'swm-scale',
    nodes,
    edges,
    legend: [{ swatch: '<span/>', label: 'Handoff' }],
  };
}

// 1. 1000-node layout speed (chain, flat parallel, star fan-out, layered).
const origComputeLayout = N.graph.computeLayout;
let layoutCalls = 0;
N.graph.computeLayout = function (...args) {
  layoutCalls += 1;
  return origComputeLayout.apply(this, args);
};

{
  const chain = makeLayeredGraph(1000, 1);
  const t0 = realNow();
  const lc = origComputeLayout(chain.nodes, chain.edges, 1200, 'TD', 800, 'auto', 1220);
  const dtChain = realNow() - t0;
  assert(lc.pos.size === 1000 && lc.layers.length === 1000, '1000-node chain layout complete');
  assert(dtChain < 1500, '1000-node chain layout too slow: ' + dtChain + 'ms');

  const flat = makeLayeredGraph(1, 1000);
  const t1 = realNow();
  const lf = origComputeLayout(flat.nodes, flat.edges, 1200, 'TD', 800, 'auto', 1220);
  const dtFlat = realNow() - t1;
  assert(lf.pos.size === 1000 && lf.layers.length === 1, '1000-node flat layout complete');
  assert(dtFlat < 1500, '1000-node flat layout too slow: ' + dtFlat + 'ms');

  const starNodes = [{ key: 'root', id: 'root', kind: 'task', shape: 'rect', dense: true, title: 'Root', bucket: 'ok' }];
  const starEdges = [];
  for (let i = 0; i < 999; i++) {
    const k = 'leaf:' + i;
    starNodes.push({ key: k, id: 'l' + i, kind: 'task', shape: 'rect', dense: true, title: 'Leaf ' + i, bucket: 'running' });
    starEdges.push({ key: 'root->' + k, from: 'root', to: k, kind: 'handoff', label: '' });
  }
  const t2 = realNow();
  const ls = origComputeLayout(starNodes, starEdges, 1200, 'TD', 800, 'auto', 1220);
  const dtStar = realNow() - t2;
  assert(ls.pos.size === 1000 && ls.layers.length === 2, '1000-node star layout complete');
  assert(dtStar < 1500, '1000-node star layout too slow: ' + dtStar + 'ms');
}

// 2. Small-graph (<=48) parity, layout cache, innerHTML cache, dirty-sig 0 DOM writes, and Gyro <=24 cap.
{
  const h = makeHarness(400, 300);
  // All 48 nodes use physics badges; 10 running, 1 selected ok, remaining alternating waiting/ok (so settled-chain clustering leaves all 48 distinct).
  const model48 = makeLayeredGraph(12, 4, {
    graphId: 'swm-48',
    physics: true,
    bucketAt: (i, l) => (i === 47 ? 'ok' : i < 10 ? 'running' : (l % 2 === 0 ? 'waiting' : 'ok')),
  });
  model48.selectedKey = 'task:n47';
  layoutCalls = 0;
  h.ctrl.update(model48, { immediate: true });
  assert(layoutCalls === 1, 'initial 48-node render calls computeLayout once, got ' + layoutCalls);
  assert(h.svg.querySelectorAll('[data-node-key]').length === 48, '48-node graph must full-mount all 48 nodes');
  assert(h.svg.querySelectorAll('[data-lod="proxy"]').length === 0, '48-node graph must never use proxy LOD');
  assert(h.ctrl.getPerfStats().isVirtualized === false, '48-node graph must not virtualize');

  const gyroStats = N.gyro.getStats();
  const canvasCount = h.svg.querySelectorAll('.gyro-atom-canvas').length;
  const overlayCvs = h.surface.querySelectorAll('.gyro-overlay-canvas');
  assert(canvasCount === 0, 'expected 0 per-node .gyro-atom-canvas inside SVG, got ' + canvasCount);
  assert(overlayCvs.length === 1 && gyroStats.overlayHosts === 1, 'expected 1 shared .gyro-overlay-canvas, got dom=' + overlayCvs.length + ' hosts=' + gyroStats.overlayHosts);
  assert(gyroStats.active <= 24, 'Gyro active <=24 violated: active=' + gyroStats.active);
  const gyroPills = h.svg.querySelectorAll('.node-model-pill.is-gyro');
  assert(gyroPills.length === 24, 'expected all 24 shared Gyro overlay slots utilized for 48 physics nodes, got ' + gyroPills.length);
  assert(h.svg.querySelector('[data-node-key="task:n47"]')?.querySelector('.node-model-pill.is-gyro'), 'selected node must keep Gyro overlay slot');
  for (let i = 0; i < 10; i++) {
    assert(h.svg.querySelector('[data-node-key="task:n' + i + '"]')?.querySelector('.node-model-pill.is-gyro'), 'running node n' + i + ' must keep Gyro overlay slot');
  }
  // Non-gyro physics nodes still render static SVG badge art; overlay-backed pills keep <title> child.
  for (let i = 0; i < 48; i++) {
    const pill = h.svg.querySelector('[data-node-key="task:n' + i + '"]')?.querySelector('.node-model-pill');
    assert(pill && pill.children.length > 0, 'node n' + i + ' model pill should have static fallback or gyro title');
    if (!pill.classList.contains('is-gyro')) {
      assert(pill.children.length > 1, 'non-gyro node n' + i + ' should have static SVG fallback art');
    }
  }
  // Every SVG edge has a lightweight zero-filter .edge-halo <path> behind _refs.path.
  const edges48 = h.svg.querySelectorAll('.g-edge');
  assert(edges48.length > 0 && edges48.every((e) => e.querySelector('.edge-halo') && e._refs && e._refs.path), 'every SVG edge must have .edge-halo and _refs.path');
  // Plain running dense node omits optional hidden sub-elements and dead .node-wit-pips until needed.
  const plainCard = h.svg.querySelector('[data-node-key="task:n0"]');
  for (const sel of ['.node-ghost-ring', '.node-host-pill', '.node-retry-pill', '.node-status-pill', '.node-subswarm-badge', '.node-wit-badge', '.node-wit-pips']) {
    assert(plainCard.querySelector(sel) === null, 'plain node must lazily omit ' + sel);
  }
  assert(plainCard.querySelector('.node-hop') !== null, '.node-hop stays eagerly created for step UI contracts');

  // Small graph minZoom stays 0.65 and ctrl+wheel coalesces DOM writes into 1 rAF.
  flushRaf();
  const svgWBeforeWheel = h.svg.getAttribute('width');
  const rafBeforeWheel = rafQueue.size;
  for (let i = 0; i < 15; i++) {
    h.viewport.dispatchEvent({ type: 'wheel', ctrlKey: true, deltaY: 120, clientX: 200, clientY: 150, preventDefault() {} });
  }
  assert(Math.abs(h.ctrl.getZoom() - 0.65) < 0.001, 'small graph minZoom must stay 0.65, got ' + h.ctrl.getZoom());
  assert(h.svg.getAttribute('width') === svgWBeforeWheel, 'ctrl+wheel must defer SVG transform writes to rAF');
  assert(rafQueue.size <= rafBeforeWheel + 1, '15 ctrl+wheel events must coalesce into at most 1 wheel rAF');
  flushRaf();
  assert(h.svg.getAttribute('width') !== svgWBeforeWheel, 'flushing wheel rAF applies SVG transform');

  // Status-only update touching only 1 node (n12, not changing Gyro budget): 0 layout calls, 0 innerHTML writes, 0 DOM writes on unchanged nodes.
  const ctrlHtmlBefore = h.controlsEl._innerHTMLWrites;
  const legHtmlBefore = h.legendEl._innerHTMLWrites;
  resetSubtreeWrites(h.svg);
  domWriteSpy = true;
  const model48Next = makeLayeredGraph(12, 4, {
    graphId: 'swm-48',
    physics: true,
    bucketAt: (i, l) => (i === 47 ? 'ok' : i < 10 ? 'running' : (l % 2 === 0 ? 'waiting' : 'ok')),
  });
  model48Next.selectedKey = 'task:n47';
  model48Next.nodes[12].title = 'Updated Step Twelve';
  h.ctrl.update(model48Next, { immediate: true });
  domWriteSpy = false;
  assert(layoutCalls === 1, 'status-only update must hit layout cache, layoutCalls=' + layoutCalls);
  assert(h.ctrl.getPerfStats().layoutCacheHits >= 1, 'expected layoutCacheHits >= 1');
  assert(h.controlsEl._innerHTMLWrites === ctrlHtmlBefore, 'controlsEl.innerHTML must be cached by signature');
  assert(h.legendEl._innerHTMLWrites === legHtmlBefore, 'legendEl.innerHTML must be cached by signature');
  assert(subtreeWrites(h.svg.querySelector('[data-node-key="task:n12"]')) > 0, 'changed node must update DOM');
  for (let i = 0; i < 48; i++) {
    if (i === 12) continue;
    const w = subtreeWrites(h.svg.querySelector('[data-node-key="task:n' + i + '"]'));
    assert(w === 0, 'unchanged node n' + i + ' performed ' + w + ' DOM writes');
  }
  for (const edgeEl of h.svg.querySelectorAll('.g-edge')) {
    const w = subtreeWrites(edgeEl);
    assert(w === 0, 'unchanged edge performed ' + w + ' DOM writes');
  }

  // Resize invalidates layout cache; within-bucket 32px change hits quantized cache.
  h.setSize(900, 500);
  h.ctrl.resize();
  assert(layoutCalls === 2, 'width resize must recompute layout, got ' + layoutCalls);
  h.setSize(904, 500);
  h.ctrl.resize();
  assert(layoutCalls === 2, '32px-quantized layoutW must reuse cached layout, got ' + layoutCalls);

  // Incremental keyed reconciliation: add/remove/shape change without wiping sibling DOM elements.
  const refN5 = h.svg.querySelector('[data-node-key="task:n5"]');
  const refN6 = h.svg.querySelector('[data-node-key="task:n6"]');
  const refN0 = h.svg.querySelector('[data-node-key="task:n0"]');
  const topoNext = {
    graphId: 'swm-48',
    nodes: model48Next.nodes.slice(1).concat([{
      key: 'task:n48', id: 'n48', kind: 'task', shape: 'rect', dense: true,
      title: 'Added', subtitle: 'ok', bucket: 'ok', status: 'accepted',
    }]),
    edges: model48Next.edges.filter((e) => e.from !== 'task:n0'),
    legend: model48Next.legend,
  };
  h.ctrl.update(topoNext, { immediate: true });
  assert(h.svg.querySelector('[data-node-key="task:n5"]') === refN5, 'unchanged node n5 must be reused on topology change');
  assert(h.svg.querySelector('[data-node-key="task:n6"]') === refN6, 'unchanged node n6 must be reused on topology change');
  assert(h.svg.querySelector('[data-node-key="task:n0"]') === null && !refN0.isConnected, 'removed node n0 must be detached');
  assert(h.svg.querySelector('[data-node-key="task:n48"]') !== null, 'added node n48 must be mounted');

  // Shape change replaces only n5, keeps n6.
  const shapeNext = {
    ...topoNext,
    nodes: topoNext.nodes.map((n) => (n.key === 'task:n5' ? { ...n, shape: 'hex', dense: false } : { ...n })),
  };
  h.ctrl.update(shapeNext, { immediate: true });
  assert(h.svg.querySelector('[data-node-key="task:n5"]') !== refN5, 'shape change must replace node n5');
  assert(h.svg.querySelector('[data-node-key="task:n6"]') === refN6, 'sibling n6 must stay reused when n5 changes shape');

  // Destroy cleans up all DOM, Gyro entries, and listeners.
  assert(countListeners(h.viewport) > 0 && countListeners(h.svg) > 0, 'listeners attached before destroy');
  h.ctrl.destroy();
  assert(N.gyro.getStats().active === 0 && N.gyro.getStats().overlayHosts === 0, 'destroy must release all Gyro entries and overlay hosts');
  assert(h.surface.querySelectorAll('.gyro-overlay-canvas').length === 0, 'destroy must remove shared overlay canvas');
  assert(h.svg.children.length === 0, 'destroy must clear SVG');
  assert(countListeners(h.viewport) === 0 && countListeners(h.svg) === 0 && countListeners(h.controlsEl) === 0, 'destroy must remove all listeners');
}

// 3. SVG fallback virtualization (>48, preferCanvas: false), tight overscan, DocumentFragment batching, rAF-throttled scroll, LOD proxy & upgrade, backdrop <=128.
{
  const h = makeHarness(1000, 600, { preferCanvas: false });
  // 200 layers x 5 columns = 1000 nodes (non-collapsible because alternating buckets + unique per-col chain).
  const model1k = makeLayeredGraph(200, 5, {
    graphId: 'swm-1k',
    physics: true,
    bucketAt: (i) => (i % 3 === 0 ? 'running' : i % 5 === 0 ? 'failed' : 'ok'),
  });
  fragAppendCount = 0;
  flushRaf();
  const t0 = realNow();
  h.ctrl.update(model1k, { immediate: true });
  const dtMount = realNow() - t0;
  const st0 = h.ctrl.getPerfStats();
  assert(st0.isVirtualized === true, '1000-node graph must virtualize');
  assert(st0.mountedNodes > 0 && st0.mountedNodes < 120, 'expected small virtualized node window at top, got ' + st0.mountedNodes);
  assert(st0.mountedEdges < model1k.edges.length / 4, 'expected virtualized edge window, got ' + st0.mountedEdges);
  assert(fragAppendCount > 0, 'expected DocumentFragment batching on mount');
  assert(dtMount < 2000, '1000-node initial virtualized render too slow: ' + dtMount + 'ms');
  assert(N.gyro.getStats().active <= 24, '1000-node Gyro cap <=24 violated: ' + N.gyro.getStats().active);
  assert(h.svg.querySelector('[data-node-key="task:n995"]') === null, 'far-bottom node must not be mounted at scrollTop=0');
  assert(N.livingGrid.getPerfStats().sampledNodes <= 128 && N.livingGrid.getPerfStats().sampledNodes > 0,
    'backdrop syncGraph must sample <=128 nodes, got ' + N.livingGrid.getPerfStats().sampledNodes);

  // Rapid scrolls coalesce into a single rAF callback.
  flushRaf();
  const beforeScrollMounted = h.svg.querySelectorAll('[data-node-key]').map((el) => el.getAttribute('data-node-key'));
  h.viewport.scrollTop = 4000;
  h.viewport.dispatchEvent({ type: 'scroll' });
  const rafAfter1 = rafQueue.size;
  h.viewport.scrollTop = 6000;
  h.viewport.dispatchEvent({ type: 'scroll' });
  h.viewport.scrollTop = 10000;
  h.viewport.dispatchEvent({ type: 'scroll' });
  assert(rafQueue.size <= rafAfter1 + 1, 'scroll events must be rAF-throttled');
  // Before flush, mounted DOM has not jumped yet.
  assert(h.svg.querySelector('[data-node-key="task:n0"]') !== null || beforeScrollMounted.length > 0, 'pre-rAF snapshot valid');
  flushRaf();
  assert(h.svg.querySelector('[data-node-key="task:n1"]') === null, 'unpinned top node n1 must unmount after scrolling to 10000');
  assert(h.ctrl.getPerfStats().mountedNodes > 0 && h.ctrl.getPerfStats().mountedNodes < 180, 'mid-scroll mounted window stays bounded: ' + h.ctrl.getPerfStats().mountedNodes);
  assert(N.gyro.getStats().active <= 24, 'Gyro cap <=24 after scroll: ' + N.gyro.getStats().active);

  // Scroll back to top and test zoom-out LOD switch (< 0.48).
  h.viewport.scrollTop = 0;
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  assert(h.svg.querySelectorAll('[data-lod="proxy"]').length === 0, 'at k>=1 and <=120 visible nodes, cards stay full');
  for (let i = 0; i < 12; i++) {
    h.viewport.dispatchEvent({ type: 'wheel', ctrlKey: true, deltaY: 120, clientX: 500, clientY: 300, preventDefault() {} });
  }
  flushRaf();
  assert(h.ctrl.getZoom() < 0.48, 'large graph must zoom below 0.48, got ' + h.ctrl.getZoom());
  const proxies = h.svg.querySelectorAll('[data-lod="proxy"]');
  assert(proxies.length > 0 && proxies.length === h.svg.querySelectorAll('[data-node-key]').length, 'all unselected/unhovered nodes must render as proxy cards when k < 0.48');
  for (let i = 0; i < Math.min(20, proxies.length); i++) {
    assert(proxies[i].children.length <= 4, 'proxy card must have <=4 SVG primitive children, got ' + proxies[i].children.length);
    assert(proxies[i].querySelectorAll('clipPath').length === 0, 'proxy card must have zero clipPath');
    assert(proxies[i].querySelectorAll('canvas').length === 0, 'proxy card must have zero canvas');
    assert(proxies[i].querySelectorAll('.node-crown').length === 0, 'proxy card must have zero crown bars');
  }
  assert(N.gyro.getStats().active === 0, 'proxy LOD must deactivate Gyro canvases, got ' + N.gyro.getStats().active);

  // Selecting and hovering a proxy upgrades only that card to full.
  const pickKey = proxies[0].getAttribute('data-node-key');
  const hoverKey = proxies[1].getAttribute('data-node-key');
  h.ctrl.setSelectedKey(pickKey);
  assert(h.svg.querySelector('[data-node-key="' + pickKey + '"]').getAttribute('data-lod') === 'full', 'selected proxy must upgrade to full');
  assert(h.svg.querySelector('[data-node-key="' + hoverKey + '"]').getAttribute('data-lod') === 'proxy', 'unselected sibling stays proxy');

  h.svg.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: h.svg.querySelector('[data-node-key="' + hoverKey + '"]') });
  assert(h.svg.querySelector('[data-node-key="' + hoverKey + '"]').getAttribute('data-lod') === 'full', 'hovered proxy must upgrade to full');
  h.svg.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse', target: h.svg });
  assert(h.svg.querySelector('[data-node-key="' + hoverKey + '"]').getAttribute('data-lod') === 'proxy', 'unhovered proxy must downgrade back to proxy');
  h.ctrl.setSelectedKey(null);

  // Zooming back in upgrades all back to full.
  h.ctrl.resetViewport();
  flushRaf();
  assert(h.ctrl.getZoom() >= 0.48 && h.svg.querySelectorAll('[data-lod="proxy"]').length === 0, 'resetViewport upgrades back to full cards');

  // Tight overscan: min(240, vh*0.25)/k keeps mounted nodes bounded at 1440x1100 mid-scroll and <=64 strictly visible stays FULL.
  h.setSize(1440, 1100);
  h.ctrl.resize();
  h.viewport.scrollTop = 4500;
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  assert(h.ctrl.getZoom() >= 0.48, '1440x1100 viewport keeps k >= 0.48');
  assert(h.ctrl.getPerfStats().mountedNodes > 0 && h.ctrl.getPerfStats().mountedNodes <= 90, 'tight overscan must keep mountedNodes <=90 at 1440x1100 mid-scroll, got ' + h.ctrl.getPerfStats().mountedNodes);
  assert(h.ctrl.getPerfStats().useProxyLod === false, 'strictly visible <=64 stays FULL');

  // VisibleNodes > 64 (strictly visible) at k >= 0.48 switches to proxy LOD.
  h.viewport.scrollTop = 0;
  h.setSize(1600, 4000);
  h.ctrl.resize();
  flushRaf();
  assert(h.ctrl.getZoom() >= 0.48, 'tall viewport keeps k >= 0.48');
  assert(h.ctrl.getPerfStats().mountedNodes > 64, 'expected >64 mounted nodes in 1600x4000 viewport, got ' + h.ctrl.getPerfStats().mountedNodes);
  assert(h.ctrl.getPerfStats().useProxyLod === true, 'strictly visibleNodes > 64 must enable proxy LOD');

  // Defect #1 regression: width round-trip (1000 -> 620 -> 1000) hits layoutCache AND restores the 1000-width spatialIndex.
  h.setSize(1000, 600);
  h.ctrl.resize();
  h.viewport.scrollTop = 0;
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  const y1000 = origComputeLayout(model1k.nodes, model1k.edges, 992, 'TD', 608, 'auto', 992).pos.get('task:n500').y;
  const y620 = origComputeLayout(model1k.nodes, model1k.edges, 608, 'TD', 608, 'auto', 608).pos.get('task:n500').y;
  assert(Math.abs(y620 - y1000) > 2000, 'expected distinct y for n500 between 1000w and 620w: ' + y1000 + ' vs ' + y620);
  h.setSize(620, 600);
  h.ctrl.resize();
  const hitsBeforeRoundTrip = h.ctrl.getPerfStats().layoutCacheHits;
  h.setSize(1000, 600);
  h.ctrl.resize();
  assert(h.ctrl.getPerfStats().layoutCacheHits > hitsBeforeRoundTrip, 'round-trip back to 1000w must hit layoutCache');
  assert(h.ctrl.getPerfStats().layoutCacheSize <= 2, 'LAYOUT_CACHE_MAX must be 2, got ' + h.ctrl.getPerfStats().layoutCacheSize);
  // Third distinct quantized width evicts LRU entry (620w).
  h.setSize(1400, 600);
  h.ctrl.resize();
  assert(h.ctrl.getPerfStats().layoutCacheSize === 2, 'layoutCache must cap at 2 entries');
  const missesBeforeEvicted = h.ctrl.getPerfStats().layoutCacheMisses;
  h.setSize(620, 600);
  h.ctrl.resize();
  assert(h.ctrl.getPerfStats().layoutCacheMisses === missesBeforeEvicted + 1, 'evicted 620w entry must miss layoutCache');
  h.setSize(1400, 600);
  h.ctrl.resize();
  h.setSize(1000, 600);
  h.ctrl.resize();
  h.viewport.scrollTop = Math.max(0, Math.round(y1000 - 300));
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  assert(h.svg.querySelector('[data-node-key="task:n500"]') !== null, 'after width round-trip, n500 must be mounted at its 1000w coordinate');

  // Hovering an edge sets data-hover without data-hovering dimming, and scrolling it out clears data-hover cleanly.
  const anyEdge = h.svg.querySelector('.g-edge');
  assert(anyEdge !== null, 'expected a mounted edge');
  h.svg.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: anyEdge });
  assert(anyEdge.getAttribute('data-hover') === 'true' && h.svg.getAttribute('data-hovering') === null, 'hovering edge sets data-hover without svg data-hovering');
  h.viewport.scrollTop = 0;
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  assert(anyEdge.getAttribute('data-hover') === null && h.svg.getAttribute('data-hovering') === null, 'scrolling hovered edge out clears data-hover');

  // Empty model clears all mounted nodes and Gyro entries.
  h.ctrl.focusNode('task:n995');
  assert(h.svg.querySelector('[data-node-key="task:n995"]') !== null, 'focusNode must mount far off-screen node');
  h.ctrl.update({ graphId: 'swm-1k', nodes: [], edges: [] }, { immediate: true });
  assert(h.ctrl.getPerfStats().mountedNodes === 0 && N.gyro.getStats().active === 0, 'empty update clears mounted nodes and Gyro');
  h.ctrl.destroy();
}

// 4. Huge parallel layer collapse (matching 801-task mixed-bucket shape) + expand virtualization.
{
  const h = makeHarness(1000, 600);
  const nodes801 = [];
  for (let i = 0; i < 801; i++) {
    const bucket = i < 7 ? 'failed' : i < 202 ? 'running' : i < 414 ? 'ok' : 'waiting';
    nodes801.push({
      key: 'task:s' + i, id: 's' + i, kind: 'task', shape: 'rect', dense: true,
      title: 's' + i, subtitle: bucket, bucket, status: bucket,
    });
  }
  const t0 = realNow();
  h.ctrl.update({ graphId: 'swm-801', nodes: nodes801, edges: [] }, { immediate: true });
  const dt801 = realNow() - t0;
  const st = h.ctrl.getPerfStats();
  assert(st.totalNodes <= 20, '801-task parallel layer must collapse cleanly, got ' + st.totalNodes);
  assert(dt801 < 1000, '801-task collapsed render too slow: ' + dt801 + 'ms');

  // Click the 387-waiting cluster to expand it; must virtualize cleanly without mounting all 387.
  const clusterEl = h.svg.querySelectorAll('[data-kind="cluster"]').find((el) => String(el.getAttribute('data-node-key')).includes(':waiting'));
  assert(clusterEl, 'expected waiting bucket cluster card');
  h.svg.dispatchEvent({ type: 'click', target: clusterEl, clientX: 50, clientY: 50, shiftKey: false });
  const stExp = h.ctrl.getPerfStats();
  assert(stExp.totalNodes > 380 && stExp.isVirtualized === true && stExp.useCanvasScene === true, 'expanded cluster must activate canvas scene');
  assert(stExp.mountedNodes >= 1 && stExp.mountedNodes <= 3, 'canvas scene must mount only 1-3 accessible SVG overlay nodes, got ' + stExp.mountedNodes);
  // Zoom out while expanded, then collapse back to <=48: vp.k must clamp back up to >=0.65.
  for (let i = 0; i < 10; i++) {
    h.viewport.dispatchEvent({ type: 'wheel', ctrlKey: true, deltaY: 120, clientX: 500, clientY: 300, preventDefault() {} });
  }
  assert(h.ctrl.getZoom() < 0.65, 'expanded >48 graph zooms below 0.65');
  const collapseBtn = makeNode('button', true);
  collapseBtn.setAttribute('data-gc', 'collapse');
  h.controlsEl.dispatchEvent({ type: 'click', target: collapseBtn, stopPropagation() {} });
  assert(h.ctrl.getPerfStats().isVirtualized === false && h.ctrl.getPerfStats().useCanvasScene === false && h.ctrl.getZoom() >= 0.65 - 0.001, 'collapsing back to <=48 must exit canvas mode and clamp zoom >= 0.65, got ' + h.ctrl.getZoom());
  h.ctrl.destroy();
}

// 5. Adaptive update() coalescing (180 / 400 / 750) and rate-limited crit flush (500ms when > 60 nodes).
{
  const h = makeHarness(1000, 600);
  const checkDelay = (count, wantMs, gid) => {
    const m = makeLayeredGraph(1, count, { graphId: gid });
    h.ctrl.update(m, { immediate: true });
    timers.clear();
    timerLog.length = 0;
    const m2 = makeLayeredGraph(1, count, { graphId: gid });
    m2.nodes[0].title = 'Changed';
    h.ctrl.update(m2);
    assert(timerLog.length === 1 && timerLog[0] === wantMs, 'expected coalesce delay ' + wantMs + 'ms for ' + count + ' nodes, got ' + JSON.stringify(timerLog));
    flushTimers();
  };
  checkDelay(30, 180, 'swm-c30');
  checkDelay(100, 400, 'swm-c100');
  checkDelay(300, 750, 'swm-c300');

  // Mass failure burst of 801 tasks: only 1 synchronous crit flush per 500ms.
  const base801 = makeLayeredGraph(1, 801, { graphId: 'swm-burst', bucketAt: () => 'running' });
  h.ctrl.update(base801, { immediate: true });
  timers.clear();
  timerLog.length = 0;
  fakeNow = 50000;
  const commitsBefore = h.ctrl.getPerfStats().commits;
  for (let i = 0; i < 801; i++) {
    base801.nodes[i].bucket = 'failed';
    h.ctrl.update({ graphId: 'swm-burst', nodes: base801.nodes.slice(), edges: [] });
  }
  const syncCommits = h.ctrl.getPerfStats().commits - commitsBefore;
  assert(syncCommits === 1, '801 mass failures must flush synchronously at most once per 500ms, got ' + syncCommits);
  assert(timerLog.length === 1 && timerLog[0] === 500, 'expected 1 deferred crit timer at 500ms, got ' + JSON.stringify(timerLog));
  fakeNow = 50500;
  flushTimers();
  assert(h.ctrl.getPerfStats().commits - commitsBefore === 2, 'deferred flush completes burst in 1 additional commit');
  // Shortening an existing 750ms non-crit timer when a rate-limited crit arrives (respecting 500ms cooldown).
  fakeNow = 70000;
  const base300 = makeLayeredGraph(1, 300, { graphId: 'swm-shorten', bucketAt: () => 'running' });
  h.ctrl.update(base300, { immediate: true });
  base300.nodes[0].bucket = 'failed';
  h.ctrl.update({ graphId: 'swm-shorten', nodes: base300.nodes.map((n) => ({ ...n })), edges: [] });
  timers.clear();
  timerLog.length = 0;
  fakeNow = 70020;
  base300.nodes[1].title = 'Non-crit';
  h.ctrl.update({ graphId: 'swm-shorten', nodes: base300.nodes.map((n) => ({ ...n })), edges: [] });
  assert(timerLog[0] === 750, 'non-crit on 300 nodes schedules 750ms');
  fakeNow = 70050;
  base300.nodes[2].bucket = 'failed';
  h.ctrl.update({ graphId: 'swm-shorten', nodes: base300.nodes.map((n) => ({ ...n })), edges: [] });
  assert(timerLog.length === 2 && timerLog[1] === 450 && timers.size === 1, 'rate-limited crit shortens 750ms timer to remaining 450ms cooldown: ' + JSON.stringify(timerLog));
  timers.clear();

  // Small graph (<=60) crit transitions still flush immediately without 500ms suppression.
  const small20 = makeLayeredGraph(5, 4, { graphId: 'swm-small-crit', bucketAt: () => 'running' });
  h.ctrl.update(small20, { immediate: true });
  const scBefore = h.ctrl.getPerfStats().commits;
  fakeNow = 60000;
  small20.nodes[0].bucket = 'failed';
  h.ctrl.update({ graphId: 'swm-small-crit', nodes: small20.nodes.map((n) => ({ ...n })), edges: small20.edges });
  small20.nodes[1].bucket = 'blocked';
  h.ctrl.update({ graphId: 'swm-small-crit', nodes: small20.nodes.map((n) => ({ ...n })), edges: small20.edges });
  assert(h.ctrl.getPerfStats().commits - scBefore === 2, 'small graph (<=60) crit flushes immediately');
  h.ctrl.destroy();
}

// 6. Defect #3 regressions: N.gyro.scan global <=24 cap, non-blank static SVG fallback, promotion on free slot, and hidden-tab/dialog priority.
{
  const makeBadgeCanvas = (parent, elKey = 'ti') => {
    const wrap = makeNode('span', parent.isConnected);
    wrap.setAttribute('class', 'el-badge is-gyro');
    wrap.setAttribute('data-model-tone', elKey);
    const cv = makeNode('canvas', parent.isConnected);
    cv.setAttribute('class', 'gyro-atom-canvas');
    cv.setAttribute('data-gyro-el', elKey);
    cv.setAttribute('data-gyro-size', '24');
    wrap.appendChild(cv);
    parent.appendChild(wrap);
    return { wrap, cv };
  };

  // (a) 40 visible HTML badges: 24 stay active canvas, 16 replaced with non-blank static SVG (0 blank 0x0 canvases).
  const host = makeNode('div', true);
  bodyEl.appendChild(host);
  for (let i = 0; i < 40; i++) makeBadgeCanvas(host, 'ti');
  N.gyro.scan(host);
  assert(N.gyro.getStats().active === 24, 'N.gyro.scan must cap active canvases to 24, got ' + N.gyro.getStats().active);
  assert(host.querySelectorAll('canvas.gyro-atom-canvas').length === 24, 'expected exactly 24 live HTML canvases, got ' + host.querySelectorAll('canvas.gyro-atom-canvas').length);
  assert(host.querySelectorAll('svg.gyro-static-svg').length === 16, 'expected 16 capped badges swapped to static SVG fallback, got ' + host.querySelectorAll('svg.gyro-static-svg').length);

  // Removing 10 active canvases frees slots; re-scanning promotes 10 static SVGs back to canvas.
  const activeWraps = host.querySelectorAll('canvas.gyro-atom-canvas').slice(0, 10).map((c) => c.parentNode);
  for (const w of activeWraps) w.remove();
  N.gyro.scan(host);
  assert(N.gyro.getStats().active === 24 && host.querySelectorAll('canvas.gyro-atom-canvas').length === 24, 'freed slots promote static SVG badges back to canvas');
  assert(host.querySelectorAll('svg.gyro-static-svg').length === 6, 'remaining 6 stay static SVG');
  host.remove();
  N.gyro.prune();
  assert(N.gyro.getStats().active === 0, 'removed canvases pruned cleanly');

  // (b) Hidden-tab graph canvases (and canvases occluded behind open #plan-detail dialog) must NOT starve visible active Members canvases.
  const ovPanel = makeNode('div', true);
  ovPanel.setAttribute('id', 'subtab-overview');
  ovPanel.setAttribute('class', 'subtab-panel active');
  const h = makeHarness(1440, 1100);
  bodyEl.removeChild(h.surface);
  ovPanel.appendChild(h.surface);
  bodyEl.appendChild(ovPanel);
  const m30 = makeLayeredGraph(6, 5, { graphId: 'swm-prio', physics: true, bucketAt: () => 'running' });
  m30.selectedKey = 'task:n0';
  h.ctrl.update(m30, { immediate: true });
  const ovCv = h.surface.querySelector('.gyro-overlay-canvas');
  assert(ovCv && N.gyro.getStats().overlayHosts === 1, 'overview graph mounts 1 shared gyro overlay host');
  assert(h.svg.querySelectorAll('.gyro-atom-canvas').length === 0, 'overview graph uses 0 per-node SVG gyro canvases');
  assert(h.svg.querySelectorAll('.node-model-pill.is-gyro').length === 24, 'overview graph marks 24 overlay gyro pills');

  // Hidden-tab Members scan must NOT evict visible graph overlay host.
  const memHidden = makeNode('div', true);
  memHidden.setAttribute('class', 'subtab-panel');
  bodyEl.appendChild(memHidden);
  for (let i = 0; i < 24; i++) makeBadgeCanvas(memHidden, 'ti');
  N.gyro.scan(memHidden);
  assert(N.gyro.getStats().overlayHosts === 1, 'hidden panel scan must keep shared overlay host');
  memHidden.remove();

  // Open #plan-detail modal dialog while subtab-overview remains .active (matching 07_boot.js showDetail).
  const dlg = makeNode('dialog', true);
  dlg.setAttribute('id', 'plan-detail');
  dlg.open = true;
  bodyEl.appendChild(dlg);
  for (let i = 0; i < 24; i++) makeBadgeCanvas(dlg, 'ti');
  N.gyro.scan(dlg);
  N.gyro.tickOverlay();
  assert(N.gyro.getStats().active === 24, 'total active stays <=24');
  assert(dlg.querySelectorAll('canvas.gyro-atom-canvas').length === 24, 'open plan-detail modal canvases claim all 24 slots, got ' + dlg.querySelectorAll('canvas.gyro-atom-canvas').length);
  assert(ovCv.width === 0 && ovCv.height === 0, 'occluded overview shared overlay canvas must zero to 0x0 when dialog opens');
  // Evicting active HTML canvases when another active panel takes over swaps evicted HTML canvases to static SVG (not blank).
  const activeTab2 = makeNode('div', true);
  activeTab2.setAttribute('class', 'subtab-panel active');
  bodyEl.appendChild(activeTab2);
  dlg.open = false;
  dlg.removeAttribute('open');
  for (let i = 0; i < 24; i++) makeBadgeCanvas(activeTab2, 'ne');
  N.gyro.scan(activeTab2);
  assert(activeTab2.querySelectorAll('canvas.gyro-atom-canvas').length === 24, 'active tab2 claims 24 slots from closed dialog');
  assert(dlg.querySelectorAll('svg.gyro-static-svg').length === 24 && dlg.querySelectorAll('canvas.gyro-atom-canvas').length === 0, 'evicted HTML canvases swapped to static SVG fallback');
  dlg.remove();
  // Inactive subtab-panel (without .active) yields to active panel and preserves explicit low priority across scan.
  activeTab2.setAttribute('class', 'subtab-panel');
  const activeTab3 = makeNode('div', true);
  activeTab3.setAttribute('class', 'subtab-panel active');
  bodyEl.appendChild(activeTab3);
  for (let i = 0; i < 24; i++) makeBadgeCanvas(activeTab3, 'ti');
  N.gyro.scan(activeTab3);
  assert(activeTab3.querySelectorAll('canvas.gyro-atom-canvas').length === 24, 'active tab3 evicts inactive subtab-panel canvases');
  activeTab2.remove();
  activeTab3.remove();
  // Dock explicit low priority (5, inViewport=false) is preserved across N.gyro.scan (does not get overwritten to 500).
  N.gyro.prune();
  const dockHost = makeNode('div', true);
  bodyEl.appendChild(dockHost);
  const dockCv = makeBadgeCanvas(dockHost, 'ti').cv;
  N.gyro.registerCanvas(dockCv, 'ti', 24, 'dock-1', { priority: 5, inViewport: false });
  N.gyro.scan(dockHost);
  for (let i = 0; i < 24; i++) makeBadgeCanvas(dockHost, 'ti');
  N.gyro.scan(dockHost);
  assert(!dockCv.isConnected || dockCv.width === 0, 'low-priority dock canvas yielded to 24 visible canvases after scan');
  dockHost.remove();
  // Gen-2 dissent regression: single scan over [active0, hiddenPanel(24 registered), active1] must NOT zombie-evict active1.
  N.gyro.prune();
  const zWrap = makeNode('div', true);
  bodyEl.appendChild(zWrap);
  const zActive0 = makeNode('div', true);
  zActive0.setAttribute('class', 'subtab-panel active');
  const zHidden = makeNode('div', true);
  zHidden.setAttribute('class', 'subtab-panel active');
  const zActive1 = makeNode('div', true);
  zActive1.setAttribute('class', 'subtab-panel active');
  zWrap.appendChild(zActive0);
  zWrap.appendChild(zHidden);
  zWrap.appendChild(zActive1);
  for (let i = 0; i < 24; i++) makeBadgeCanvas(zHidden, 'ti');
  N.gyro.scan(zHidden);
  assert(N.gyro.getStats().active === 24, 'hidden panel pre-registered 24 canvases');
  zHidden.setAttribute('class', 'subtab-panel');
  const a0 = makeBadgeCanvas(zActive0, 'ti');
  const a1 = makeBadgeCanvas(zActive1, 'ti');
  N.gyro.scan(zWrap);
  assert(a0.wrap.querySelector('canvas.gyro-atom-canvas') !== null && a0.wrap.querySelector('svg.gyro-static-svg') === null, 'active0 must stay a live canvas');
  assert(a1.wrap.querySelector('canvas.gyro-atom-canvas') !== null && a1.wrap.querySelector('svg.gyro-static-svg') === null, 'active1 must stay a live canvas (no detached-canvas zombie cascade)');
  assert(zHidden.querySelectorAll('svg.gyro-static-svg').length === 2, 'only the 2 evicted hidden canvases downgrade to static SVG, got ' + zHidden.querySelectorAll('svg.gyro-static-svg').length);
  assert(N.gyro.getStats().active === 24, 'active Gyro count stays capped at 24');
  zWrap.remove();
  h.ctrl.destroy();
  ovPanel.remove();
  N.gyro.prune();
  assert(N.gyro.getStats().active === 0 && N.gyro.getStats().overlayHosts === 0, 'all Gyro entries and overlay hosts cleaned up');
}

// 7. Retained TypedArray Canvas2D scene, releaseTransient/resume, empty syncGraph, dock paging + shared defs, spatialIndex cap, lazy backdrop load.
{
  const G = N._graphInternals;
  assert(G && typeof G.createCanvasGraphScene === 'function', 'N._graphInternals must remain alive for lazy chunks');
  assert(typeof G.buildSpatialIndex === 'function', 'buildSpatialIndex exported on N._graphInternals');

  // (a) Graceful no-op when Canvas2D is unavailable.
  const origCreateEl = document.createElement;
  document.createElement = (tag) => {
    const el = origCreateEl(tag);
    if (String(tag).toLowerCase() === 'canvas') el.getContext = () => null;
    return el;
  };
  const noopScene = G.createCanvasGraphScene({ container: makeNode('div', true) });
  document.createElement = origCreateEl;
  assert(noopScene.isSupported === false && noopScene.hitTest(10, 10) === null && noopScene.getStats().active === false, 'missing Canvas2D yields graceful no-op scene');

  // (b) spatialIndex caps edge replication at <=16 cells (spilling giant edge to longEdges).
  const posBig = new Map([
    ['a', { x: 0, y: 0, w: 40, h: 40 }],
    ['b', { x: 6400, y: 6400, w: 40, h: 40 }],
  ]);
  const sIdx = G.buildSpatialIndex([{ key: 'a' }, { key: 'b' }], [{ key: 'a->b', from: 'a', to: 'b' }], posBig, 320);
  const sStats = sIdx.getStats();
  assert(sStats.longEdges === 1 && sStats.edgeRefs === 0, 'giant edge spanning >16 cells must spill to longEdges: ' + JSON.stringify(sStats));
  assert(sIdx.query(3000, 3000, 3500, 3500).edgeKeys.has('a->b'), 'spilled longEdge still matches intersecting query');

  // (c) Retained Canvas2D scene on >48 nodes, DPR cap <=1.5, hitTest click, releaseTransient & resume, empty syncGraph, sharedDefs clear.
  const prevDpr = globalThis.devicePixelRatio;
  globalThis.devicePixelRatio = 3;
  let selectedFromCanvas = null;
  const h = makeHarness(1000, 600, { onSelect: (n) => { selectedFromCanvas = n.key; } });
  const m1000 = makeLayeredGraph(200, 5, {
    graphId: 'swm-canvas-1k',
    bucketAt: (i) => (i % 3 === 0 ? 'running' : i % 5 === 0 ? 'failed' : 'ok'),
  });
  h.ctrl.update(m1000, { immediate: true });
  const cs = h.ctrl.getPerfStats();
  assert(cs.useCanvasScene === true && cs.canvasStats && cs.canvasStats.active === true, '1000-node graph activates Canvas2D scene');
  assert(cs.mountedNodes >= 1 && cs.mountedNodes <= 3 && cs.mountedEdges === 0, 'Canvas2D mode mounts only 1-3 SVG nodes and 0 edges, got n=' + cs.mountedNodes + ' e=' + cs.mountedEdges);
  assert(cs.canvasStats.backingW === 1500 && cs.canvasStats.backingH === 900, 'Canvas2D DPR must cap at 1.5, got ' + cs.canvasStats.backingW + 'x' + cs.canvasStats.backingH);
  assert(h.surface.querySelectorAll('.dag-canvas-layer').length === 1, 'expected 1 .dag-canvas-layer');
  const lay = origComputeLayout(m1000.nodes, m1000.edges, 992, 'TD', 608, 'auto', 992);
  const b1 = lay.pos.get('task:n1');
  h.svg.dispatchEvent({ type: 'click', target: h.svg, clientX: b1.x + b1.w / 2, clientY: b1.y + b1.h / 2, shiftKey: false, stopPropagation() {} });
  assert(selectedFromCanvas === 'task:n1', 'clicking over canvas hits task:n1 via O(1) hitTest, got ' + selectedFromCanvas);
  h.ctrl.setSelectedKey('task:n1');
  assert(h.svg.querySelector('[data-node-key="task:n1"]') !== null && h.ctrl.getPerfStats().mountedNodes <= 3, 'selected node mounted in SVG overlay');

  // releaseTransient zeroes canvas backing store, clears layoutCache/sharedDefs/mounted nodes, and resume via resize remounts.
  h.ctrl.releaseTransient();
  const rel = h.ctrl.getPerfStats();
  assert(rel.mountedNodes === 0 && rel.layoutCacheSize === 0 && rel.sharedDefsCount === 0 && rel.canvasStats.backingW === 0 && rel.useCanvasScene === false, 'releaseTransient clears transient state: ' + JSON.stringify(rel));
  assert(N.livingGrid.getPerfStats().backingW === 0, 'releaseTransient triggers livingGrid.releaseNow()');
  h.ctrl.resize();
  const res = h.ctrl.getPerfStats();
  assert(res.useCanvasScene === true && res.mountedNodes >= 1 && res.mountedNodes <= 3 && res.canvasStats.backingW === 1500, 'resize after releaseTransient remounts scene');

  // Empty model clears sharedDefs (preserving <marker>) and invokes livingGrid.syncGraph with empty nodes.
  const origSyncGraph = N.livingGrid.syncGraph;
  let lastEmptyPayload = null;
  N.livingGrid.syncGraph = (p) => { lastEmptyPayload = p; return origSyncGraph(p); };
  h.ctrl.update({ graphId: 'swm-canvas-1k', nodes: [], edges: [] }, { immediate: true });
  N.livingGrid.syncGraph = origSyncGraph;
  assert(lastEmptyPayload && Array.isArray(lastEmptyPayload.nodes) && lastEmptyPayload.nodes.length === 0 && lastEmptyPayload.pos === null, 'empty model must call livingGrid.syncGraph({nodes:[],pos:null})');
  const defsEl = h.svg.querySelector('defs');
  assert(defsEl && defsEl.children.length === 1 && defsEl.children[0].tagName === 'MARKER', 'clearLayers preserves only <marker> in shared defs');
  h.ctrl.destroy();
  globalThis.devicePixelRatio = prevDpr;

  {
    // Canvas2D onPointerMove path: focus A (task:n0) -> hover B (task:n1) -> leave -> blur.
    const origSetTimeout = globalThis.setTimeout;
    const origClearTimeout = globalThis.clearTimeout;
    const origCreateEl = document.createElement;
    const localTimers = new Map();
    let localTid = 1;
    let chainEdgeStarts = [];
    globalThis.setTimeout = (fn, ms = 0) => {
      const id = localTid++;
      localTimers.set(id, { fn, at: fakeNow + (Number(ms) || 0) });
      return id;
    };
    globalThis.clearTimeout = (id) => { localTimers.delete(id); };
    const advanceClock = (ms) => {
      fakeNow += ms;
      for (const [id, ent] of [...localTimers.entries()]) {
        if (ent.at <= fakeNow) { localTimers.delete(id); ent.fn(); }
      }
    };
    document.createElement = function (tag) {
      const el = origCreateEl.call(this, tag);
      if (String(tag).toLowerCase() === 'canvas') {
        const origGetCtx = el.getContext;
        let cachedCtx = null;
        el.getContext = function (kind) {
          if (kind === '2d') {
            if (!cachedCtx) {
              cachedCtx = origGetCtx.call(this, kind);
              const origBegin = cachedCtx.beginPath;
              const origMove = cachedCtx.moveTo;
              const origStroke = cachedCtx.stroke;
              let curMoves = [];
              cachedCtx.beginPath = function () { curMoves = []; return origBegin.apply(this, arguments); };
              cachedCtx.moveTo = function (x, y) { curMoves.push({ x, y }); return origMove.apply(this, arguments); };
              cachedCtx.stroke = function () {
                if (this.strokeStyle === '#8fd3ff' && this.lineWidth >= 2 && curMoves.length) {
                  chainEdgeStarts.push(...curMoves);
                }
                return origStroke.apply(this, arguments);
              };
            }
            return cachedCtx;
          }
          return origGetCtx.call(this, kind);
        };
      }
      return el;
    };
    const h2 = makeHarness(1000, 600, {});
    const mCanvas = makeLayeredGraph(20, 3, { graphId: 'swm-canvas-hover', physics: true });
    mCanvas.nodes[1].modelBadge = {
      pack: 'physics', key: 'o', kind: 'element', tone: 'o', text: 'O', fullLabel: 'Oxygen', effort: 'Medium',
    };
    h2.ctrl.update(mCanvas, { immediate: true });
    flushRaf();
    const layC = origComputeLayout(mCanvas.nodes, mCanvas.edges, 992, 'TD', 608, 'auto', 992);
    const b0 = layC.pos.get('task:n0');
    const b1 = layC.pos.get('task:n1');
    const cx0 = b0.x + b0.w / 2;
    const cx1 = b1.x + b1.w / 2;
    const hasChainCol = (cx) => chainEdgeStarts.some((pt) => Math.abs(pt.x - cx) <= 2);
    const n0El = h2.svg.querySelector('[data-node-key="task:n0"]');
    assert(n0El !== null, 'Canvas2D mounts initial focus target task:n0');

    chainEdgeStarts = [];
    h2.svg.dispatchEvent({ type: 'focusin', target: n0El });
    flushRaf();
    const tipEl2 = h2.surface.querySelector('.graph-model-tooltip');
    assert(tipEl2 && tipEl2.getAttribute('data-open') === 'true' && tipEl2.getAttribute('data-node-key') === 'task:n0', 'Canvas focusin opens task:n0 sheet');
    assert(tipEl2.querySelector('.gmt-name')?.textContent === 'Titanium', 'Canvas focusin renders task:n0 model');
    assert(hasChainCol(cx0) && !hasChainCol(cx1), 'Canvas focusin highlights only task:n0 chain');

    h2.viewport.dispatchEvent({ type: 'pointermove', pointerType: 'mouse', target: h2.svg, clientX: cx1, clientY: b1.y + b1.h / 2 });
    chainEdgeStarts = [];
    advanceClock(200);
    flushRaf();
    assert(tipEl2.getAttribute('data-node-key') === 'task:n0', 'Canvas hover keeps focused task:n0 before 250 ms');

    chainEdgeStarts = [];
    advanceClock(60);
    flushRaf();
    assert(tipEl2.getAttribute('data-open') === 'true' && tipEl2.getAttribute('data-node-key') === 'task:n1', 'Canvas 250 ms hover switches sheet to task:n1');
    assert(tipEl2.querySelector('.gmt-name')?.textContent === 'Oxygen', 'Canvas hover updates sheet body to Oxygen');
    assert(hasChainCol(cx1) && !hasChainCol(cx0), 'Canvas completed hover switches highlighted chain to task:n1');

    h2.viewport.dispatchEvent({ type: 'pointermove', pointerType: 'mouse', target: h2.svg, clientX: 995, clientY: 595 });
    chainEdgeStarts = [];
    advanceClock(160);
    flushRaf();
    assert(tipEl2.getAttribute('data-open') === 'true' && tipEl2.getAttribute('data-node-key') === 'task:n0', 'Canvas pointer leave restores focused task:n0 sheet');
    assert(tipEl2.querySelector('.gmt-name')?.textContent === 'Titanium', 'Canvas pointer leave restores Titanium sheet');
    assert(hasChainCol(cx0) && !hasChainCol(cx1), 'Canvas pointer leave restores task:n0 chain');

    chainEdgeStarts = [];
    h2.svg.dispatchEvent({ type: 'focusout', relatedTarget: null });
    flushRaf();
    assert(tipEl2.getAttribute('data-open') === 'false' && chainEdgeStarts.length === 0, 'Canvas focusout closes sheet and clears all chains');

    // Reverse order in Canvas2D: hover B (task:n1) -> leave -> focus A (task:n0) before 180 ms timeout -> blur.
    h2.viewport.dispatchEvent({ type: 'pointermove', pointerType: 'mouse', target: h2.svg, clientX: cx1, clientY: b1.y + b1.h / 2 });
    chainEdgeStarts = [];
    advanceClock(260);
    flushRaf();
    assert(tipEl2.getAttribute('data-open') === 'true' && tipEl2.getAttribute('data-node-key') === 'task:n1' && hasChainCol(cx1), 'Canvas reverse hover B opens B sheet & chain');
    h2.viewport.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse' });
    advanceClock(80);
    const n0FocusEl = h2.svg.querySelector('[data-node-key="task:n0"]');
    assert(n0FocusEl !== null, 'Canvas retains mount for focus target task:n0');
    chainEdgeStarts = [];
    h2.svg.dispatchEvent({ type: 'focusin', target: n0FocusEl });
    flushRaf();
    assert(tipEl2.getAttribute('data-open') === 'true' && tipEl2.getAttribute('data-node-key') === 'task:n0', 'Canvas focus A before timeout switches sheet immediately to A');
    assert(hasChainCol(cx0) && !hasChainCol(cx1), 'Canvas focus A clears B chain and highlights A chain');
    advanceClock(200);
    flushRaf();
    assert(tipEl2.getAttribute('data-open') === 'true' && tipEl2.getAttribute('data-node-key') === 'task:n0' && hasChainCol(cx0), 'Canvas A stays active past leave timeout');
    chainEdgeStarts = [];
    h2.svg.dispatchEvent({ type: 'focusout', relatedTarget: null });
    flushRaf();
    assert(tipEl2.getAttribute('data-open') === 'false' && chainEdgeStarts.length === 0, 'Canvas blur closes sheet without resurrecting B');

    h2.ctrl.destroy();
    document.createElement = origCreateEl;
    globalThis.setTimeout = origSetTimeout;
    globalThis.clearTimeout = origClearTimeout;
  }

  // (d) Lazy sub-elements appear when populated, and dock drawer windows at 24 tasks with paging & shared clipPath/defs.
  const hd = makeHarness(1000, 700, { preferCanvas: false });
  const dockTasks = [];
  for (let i = 0; i < 60; i++) dockTasks.push({ name: 'dt_' + i, title: 'Sub ' + i, bucket: i % 2 === 0 ? 'ok' : 'running' });
  const richModel = {
    graphId: 'swm-dock',
    nodes: [
      {
        key: 'task:parent', id: 'parent', kind: 'task', shape: 'rect', dense: true,
        title: 'Parent', subtitle: 'running', bucket: 'running', status: 'active',
        hostTag: 'remote-a', isRetry: true, genLabel: 'g2', subSwarmId: 'child-1', subSwarmBadge: '1 sub',
        witnessPips: [{ name: 'v1', state: 'approve' }],
        dock: {
          sig: 'dock-v1', bucket: 'running',
          branches: [{ swarmId: 'child-1', title: 'Child Swarm', depthLabel: 'D1', statLabel: '30/60', expanded: true, bucket: 'running', tasks: dockTasks }],
        },
      },
      { key: 'task:ghost', id: 'ghost', kind: 'task', shape: 'rect', dense: false, title: 'Old', subtitle: '', bucket: 'cancelled', status: 'cancelled', tokenLabel: '1.2k' },
    ],
    edges: [{ key: 'p->g', from: 'task:parent', to: 'task:ghost', kind: 'handoff' }],
    legend: [],
  };
  hd.ctrl.update(richModel, { immediate: true });
  const pEl = hd.svg.querySelector('[data-node-key="task:parent"]');
  const gEl = hd.svg.querySelector('[data-node-key="task:ghost"]');
  assert(pEl.querySelector('.node-host-pill') && pEl.querySelector('.node-retry-pill') && pEl.querySelector('.node-subswarm-badge') && pEl.querySelector('.node-wit-badge'), 'populated dense node lazily mounts optional sub-elements');
  assert(gEl.querySelector('.node-ghost-ring') && gEl.querySelector('.node-status-pill') && gEl.querySelector('.node-token'), 'populated ghost non-dense node lazily mounts ghost ring, status pill, and token');
  assert(hd.svg.querySelectorAll('.dock-task').length === 24, 'expanded dock drawer must window to 24 tasks, got ' + hd.svg.querySelectorAll('.dock-task').length);
  assert(hd.svg.querySelector('.dock-pager-label')?.textContent === '1–24 of 60', 'dock pager shows 1–24 of 60');
  assert(hd.svg.querySelector('.g-dock').querySelectorAll('clipPath').length === 0, 'dock task cards must reuse sharedDefs clipPath instead of local clipPaths');
  const nextBtn = hd.svg.querySelector('[data-dock-page="child-1:1"]');
  assert(nextBtn !== null, 'dock pager Next button present');
  hd.svg.dispatchEvent({ type: 'click', target: nextBtn, stopPropagation() {} });
  assert(hd.svg.querySelector('.dock-pager-label')?.textContent === '25–48 of 60', 'clicking dock Next advances to page 2');
  hd.ctrl.destroy();

  // (e) Lazy backdrop chunk loading when createLivingAsciiGrid is missing.
  const savedCreateLg = G.createLivingAsciiGrid;
  const savedChunks = N.chunks;
  delete G.createLivingAsciiGrid;
  const loadedChunks = [];
  N.chunks = {
    load: (name) => {
      loadedChunks.push(name);
      G.createLivingAsciiGrid = savedCreateLg;
      return Promise.resolve();
    },
  };
  localStorage.setItem(G.LA_STORAGE_KEY, 'off');
  const hoff = makeHarness(600, 400);
  assert(loadedChunks.length === 0, 'theme=off must not lazy-load backdrop chunk');
  hoff.ctrl.destroy();
  localStorage.setItem(G.LA_STORAGE_KEY, 'krypton');
  const hon = makeHarness(600, 400);
  assert(loadedChunks.length === 1 && loadedChunks[0] === 'backdrop', 'non-off theme lazily requests backdrop chunk when createLivingAsciiGrid is missing');
  hon.ctrl.destroy();
  G.createLivingAsciiGrid = savedCreateLg;
  N.chunks = savedChunks;
  localStorage.removeItem(G.LA_STORAGE_KEY);

  // (f) Canvas status encoding maps sealed (#df95ff), waiting (#a3afc7), and blocked (#ff9c42) without explicit colors.
  {
    const rects = [], strokes = [];
    let curDash = [];
    const recCtx = makeMock2D();
    recCtx.setLineDash = (d) => { curDash = Array.from(d || []); };
    recCtx.fillRect = (x, y, w, h) => { rects.push({ x, y, w, h, fill: recCtx.fillStyle, alpha: recCtx.globalAlpha }); };
    recCtx.stroke = () => { strokes.push({ stroke: recCtx.strokeStyle, lw: recCtx.lineWidth, dash: curDash.slice() }); };
    document.createElement = (tag) => {
      const el = origCreateEl(tag);
      if (String(tag).toLowerCase() === 'canvas') el.getContext = (k) => (k === '2d' ? recCtx : null);
      return el;
    };
    const sc = G.createCanvasGraphScene({ container: makeNode('div', true) });
    document.createElement = origCreateEl;
    const cases = [
      { key: 'n-sealed', node: { key: 'n-sealed', bucket: 'sealed', title: 'S' }, x: 10, y: 10, color: '#df95ff', alpha: 1 },
      { key: 'n-sealed-st', node: { key: 'n-sealed-st', status: 'sealed', title: 'SS' }, x: 10, y: 70, color: '#df95ff', alpha: 1 },
      { key: 'n-sealed-dense', node: { key: 'n-sealed-dense', bucket: 'sealed', dense: true, shape: 'cluster', title: 'SD' }, x: 10, y: 130, color: '#df95ff', alpha: 1, dense: true },
      { key: 'n-sealed-ovr', node: { key: 'n-sealed-ovr', bucket: 'sealed', color: '#112233', title: 'SO' }, x: 10, y: 190, color: '#112233', alpha: 1 },
      { key: 'n-waiting', node: { key: 'n-waiting', bucket: 'waiting', title: 'W' }, x: 10, y: 250, color: '#a3afc7', alpha: 1 },
      { key: 'n-blocked', node: { key: 'n-blocked', bucket: 'blocked', title: 'B' }, x: 10, y: 310, color: '#ff9c42', alpha: 1 },
      { key: 'n-superseded', node: { key: 'n-superseded', bucket: 'superseded', title: 'U' }, x: 260, y: 10, color: '#397c78', alpha: 0.56 },
      { key: 'n-pending', node: { key: 'n-pending', bucket: 'pending', title: 'P' }, x: 260, y: 70, color: '#64748b', alpha: 1 },
    ];
    const pos = new Map(cases.map((c) => [c.key, { x: c.x, y: c.y, w: 120, h: 40 }]));
    sc.setScene({
      nodes: cases.map((c) => c.node), pos,
      edges: [{ key: 's->p', from: 'n-sealed', to: 'n-pending' }, { key: 'u->p', from: 'n-superseded', to: 'n-pending' }],
    });
    sc.render({ width: 1000, height: 600, k: 1, tx: 0, ty: 0 });
    for (const c of cases) {
      const st = rects.find((r) => r.x === c.x && r.y === c.y + 2 && r.w === 3);
      assert(st && st.fill === c.color && st.alpha === c.alpha, c.key + ': want ' + c.color + '@' + c.alpha + ', got ' + JSON.stringify(st));
      if (c.dense) assert(rects.some((r) => r.x === c.x + 2 && r.y === c.y && r.h === 4 && r.fill === c.color), c.key + ': dense top bar');
    }
    assert(strokes.some((s) => s.stroke === 'rgba(199,201,220,0.48)' && s.dash.length === 0), 'sealed->pending edge stays normal solid');
    assert(strokes.some((s) => s.stroke === 'rgba(160,164,189,0.28)' && s.dash.length === 2), 'superseded->pending edge stays ghost dashed');
    rects.length = 0; strokes.length = 0;
    const updated = cases.map((c) => c.key === 'n-sealed' ? { ...c.node, bucket: 'ok' } : c.key === 'n-pending' ? { ...c.node, bucket: 'sealed' } : c.node);
    assert(sc.updateVisuals({ nodes: updated, edges: [{ key: 'p->o', from: 'n-pending', to: 'n-sealed' }, { key: 's->p', from: 'n-sealed', to: 'n-pending' }] }), 'updateVisuals');
    sc.render({ width: 1000, height: 600, k: 1, tx: 0, ty: 0 });
    assert(rects.find((r) => r.x === 10 && r.y === 12 && r.w === 3)?.fill === '#42ffc0', 'sealed -> ok');
    assert(rects.find((r) => r.x === 260 && r.y === 72 && r.w === 3)?.fill === '#df95ff', 'pending -> sealed');
    rects.length = 0; strokes.length = 0;
    const texts = [];
    recCtx.fillText = (text, x, y) => { texts.push({ text: String(text), x, y, font: recCtx.font, fill: recCtx.fillStyle }); };
    const s2Nodes = [
      {
        key: 'task:s2_ok', kind: 'task', id: 's2_ok', title: 'Ship M10', label: 'Ship M10',
        status: 'reported', bucket: 'waiting', dense: true, shape: 'rect',
        activityText: 'In review', assigneeLabel: '@w1', whyText: '', durationLabel: '2m10s',
        genNum: 2, genLabel: 'g2', isRetry: true, hostTag: 'west-1',
        witnessPips: [{ name: 'v1', state: 'approve' }, { name: 'v2', state: 'pending' }],
      },
      {
        key: 'task:s2_why', kind: 'task', id: 's2_why', title: 'Fix test', label: 'Fix test',
        status: 'rejected', bucket: 'failed', dense: true, shape: 'rect',
        activityText: 'Failed', assigneeLabel: '@w2', whyText: 'Witness dissent', durationLabel: '45s',
        genNum: 2, genLabel: 'g2', isRetry: true, hostTag: 'west-2',
        witnessPips: [{ name: 'v1', state: 'dissent' }],
      },
    ];
    const s2Pos = new Map([
      ['task:s2_ok', { x: 10, y: 10, w: 220, h: 114 }],
      ['task:s2_why', { x: 250, y: 10, w: 220, h: 114 }],
    ]);
    sc.setScene({ nodes: s2Nodes, pos: s2Pos, edges: [] });
    sc.render({ width: 1000, height: 600, k: 1, tx: 0, ty: 0 });
    assert(rects.some((r) => r.x === 13 && r.y === 95 && r.w === 215 && r.h === 27), 'Canvas2D renders Stage 2 shelf on 114px card');
    assert(rects.some((r) => r.x === 11 && r.y === 95 && r.w === 218 && r.h === 1), 'Canvas2D renders shelf divider on 114px card');
    assert(rects.some((r) => r.x === 24 && r.y === 87 && r.w === 192 && r.h === 4), 'Canvas2D renders 4px meter track on 114px card');
    assert(texts.some((t) => t.text === '@w1' && /mono/i.test(t.font)), 'Canvas2D draws @worker in mono');
    assert(texts.some((t) => t.text === '☁ west-1' && /mono/i.test(t.font)), 'Canvas2D draws remote host pill in mono');
    assert(texts.some((t) => t.text === '2m10s' && /mono/i.test(t.font)), 'Canvas2D draws elapsed in mono');
    assert(texts.some((t) => t.text === 'g2' && /mono/i.test(t.font)), 'Canvas2D draws attempt pill in mono');
    assert(texts.some((t) => t.text === '1/2' && /mono/i.test(t.font)), 'Canvas2D draws witness shield count in mono');
    assert(texts.some((t) => t.text === '↳ Witness dissent' && !/mono/i.test(t.font)), 'Canvas2D draws why-line in sans');
    assert(!texts.some((t) => t.text.includes('west-2')), 'Canvas2D hides host pill when why-line is shown');
    assert(texts.some((t) => t.text === 'Dissent' && !/mono/i.test(t.font)), 'Canvas2D draws Dissent shield in sans');
    // Stage 3 Canvas2D chain highlight uses #8fd3ff with zero node/edge dimming.
    rects.length = 0; strokes.length = 0;
    sc.setScene({
      nodes: s2Nodes, pos: s2Pos,
      edges: [{ key: 's2_ok->s2_why', from: 'task:s2_ok', to: 'task:s2_why' }],
    });
    sc.render({
      width: 1000, height: 600, k: 1, tx: 0, ty: 0,
      chainNodes: new Set(['task:s2_ok', 'task:s2_why']),
      chainEdges: new Set(['s2_ok->s2_why']),
    });
    assert(strokes.some((s) => s.stroke === '#8fd3ff' && s.lw >= 2), 'Canvas2D highlights chain edges with select_ring #8fd3ff');
    assert(strokes.some((s) => s.stroke === '#8fd3ff' && s.lw === 1.75), 'Canvas2D rings chain nodes with select_ring #8fd3ff');
    assert(!rects.some((r) => r.alpha < 1), 'Canvas2D never dims unrelated nodes');
    // Stage 9 contrast: task cards keep lifecycle stripes while using legible status inks & opaque dashed ghost surfaces.
    rects.length = 0; strokes.length = 0; texts.length = 0;
    const origFillText = recCtx.fillText;
    recCtx.fillText = (text, x, y) => { texts.push({ text: String(text), x, y, fill: recCtx.fillStyle, alpha: recCtx.globalAlpha }); };
    const s9Nodes = [
      { key: 'task:p', kind: 'task', id: 'p', title: 'Queued task', status: 'pending', bucket: 'pending', dense: true, shape: 'rect', activityText: 'Queued' },
      { key: 'task:f', kind: 'task', id: 'f', title: 'Failed task', status: 'rejected', bucket: 'failed', dense: true, shape: 'rect', activityText: 'Failed' },
      { key: 'task:u', kind: 'task', id: 'u', title: 'Old task', status: 'superseded', bucket: 'superseded', dense: true, shape: 'rect', activityText: 'Superseded' },
      { key: 'task:k', kind: 'task', id: 'k', title: 'Skip task', status: 'skipped', bucket: 'skipped', dense: true, shape: 'rect', activityText: 'Skipped' },
    ];
    const s9Pos = new Map(s9Nodes.map((n, idx) => [n.key, { x: 10 + idx * 240, y: 10, w: 220, h: 114 }]));
    sc.setScene({ nodes: s9Nodes, pos: s9Pos, edges: [] });
    sc.render({ width: 1200, height: 400, k: 1, tx: 0, ty: 0 });
    assert(!texts.some((t) => t.alpha < 1), 'Canvas2D task text never uses lowered alpha');
    assert(rects.find((r) => r.x === 10 && r.w === 3)?.fill === '#64748b', 'pending task keeps #64748b stripe');
    assert(rects.find((r) => r.x === 250 && r.w === 3)?.fill === '#ff536d', 'failed task keeps #ff536d stripe');
    assert(rects.find((r) => r.x === 490 && r.w === 3 && r.alpha === 1)?.fill === '#397c78', 'superseded task keeps opaque #397c78 stripe');
    assert(rects.find((r) => r.x === 730 && r.w === 3 && r.alpha === 1)?.fill === '#64748b', 'skipped task keeps opaque #64748b stripe');
    assert(texts.find((t) => t.text === 'Queued')?.fill === '#a0a4bd', 'pending task state ink uses #a0a4bd');
    assert(texts.find((t) => t.text === 'Failed' && t.y < 80)?.fill === '#ff97a5', 'failed task state ink uses #ff97a5');
    assert(texts.find((t) => t.text === 'Superseded')?.fill === '#70d8c4', 'superseded task state ink uses #70d8c4');
    assert(texts.find((t) => t.text === 'Skipped')?.fill === '#9599b2', 'skipped task state ink uses #9599b2');
    assert(strokes.some((s) => s.stroke === '#365c65' && s.dash.length === 2), 'superseded task uses dashed #365c65 border');
    assert(strokes.some((s) => s.stroke === '#555870' && s.dash.length === 2), 'skipped task uses dashed #555870 border');
    recCtx.fillText = origFillText;
    sc.destroy();
  }
}

// 8. Pixel area cap, #replay controller occlusion flush, dockSig volatility filtering, and in-place dock patching.
{
  const G = N._graphInternals;

  // (a) dag-canvas-layer pixel area cap <= 1,400,000 px on 4K DPR=2 and maxDpr=1 in low-power mode
  const prevDpr = globalThis.devicePixelRatio;
  globalThis.devicePixelRatio = 2;
  const hostCap = G.createCanvasGraphScene({ container: makeNode('div', true), className: 'dag-canvas-layer', maxDpr: 1.5 });
  hostCap.resize(3840, 2160, 2);
  const stCap = hostCap.getStats();
  assert(stCap.backingW * stCap.backingH > 0 && stCap.backingW * stCap.backingH <= 1400000,
    'dag-canvas-layer must cap pixel area at <=1,400,000 px on 4K, got ' + (stCap.backingW * stCap.backingH));
  G.setLowPowerMode?.(true);
  hostCap.resize(1000, 600, 3);
  assert(hostCap.getStats().backingW === 1000 && hostCap.getStats().backingH === 600,
    'low-power mode must cap dag-canvas-layer DPR at 1, got ' + hostCap.getStats().backingW + 'x' + hostCap.getStats().backingH);
  G.setLowPowerMode?.(false);
  hostCap.destroy();
  globalThis.devicePixelRatio = prevDpr;

  // (b) computeDockLayoutSig ignores volatile token/duration/stat labels and d.sig
  const dockBase = [{
    key: 't:root',
    dock: {
      sig: 'volatile-v1',
      foldedExpanded: false,
      foldedDone: [],
      branches: [{
        swarmId: 'child-a', expanded: true, loading: false, descendantCount: 1, taskCount: 2,
        tokenLabel: '1.2k', durationLabel: '5s', statLabel: '1/2',
        tasks: [
          { name: 'a1', title: 'Alpha', bucket: 'running', tokenLabel: '600', durationLabel: '3s', subtitle: 'step 1' },
          { name: 'a2', title: 'Beta', bucket: 'pending', tokenLabel: '', durationLabel: '', subtitle: '' },
        ],
      }],
    },
  }];
  const sig1 = G.computeDockLayoutSig(dockBase);
  dockBase[0].dock.sig = 'volatile-v2-changed';
  dockBase[0].dock.branches[0].tokenLabel = '48.9k';
  dockBase[0].dock.branches[0].durationLabel = '1m42s';
  dockBase[0].dock.branches[0].statLabel = '2/2';
  dockBase[0].dock.branches[0].tasks[0].tokenLabel = '42k';
  dockBase[0].dock.branches[0].tasks[0].durationLabel = '1m';
  dockBase[0].dock.branches[0].tasks[0].subtitle = 'streaming tokens...';
  dockBase[0].dock.branches[0].tasks[0].bucket = 'ok';
  const sig2 = G.computeDockLayoutSig(dockBase);
  assert(sig1 === sig2, 'computeDockLayoutSig must ignore volatile labels/d.sig: ' + sig1 + ' vs ' + sig2);

  // (c) Controller hits layoutCache and patches <g class="g-dock"> in place on token/duration ticks
  const hdDock = makeHarness(1000, 700, { preferCanvas: false });
  const mkTickModel = (tok, dur, stat, subTok, subDur) => ({
    graphId: 'swm-dock-patch',
    nodes: [{
      key: 'task:parent', id: 'parent', kind: 'task', shape: 'rect', dense: true,
      title: 'Parent', subtitle: 'running', bucket: 'running', status: 'active',
      dock: {
        sig: 'tick-' + tok + '-' + dur, bucket: 'running',
        branches: [{
          swarmId: 'child-p', title: 'Child Patch', depthLabel: 'D1',
          statLabel: stat, tokenLabel: tok, durationLabel: dur,
          expanded: true, bucket: 'running', taskCount: 1,
          tasks: [{ name: 'dt_0', title: 'Worker', bucket: 'running', tokenLabel: subTok, durationLabel: subDur, subtitle: 'work ' + tok }],
        }],
      },
    }],
    edges: [],
    legend: [],
  });
  hdDock.ctrl.update(mkTickModel('1k', '2s', '0/1', '500', '1s'), { immediate: true });
  const firstDockEl = hdDock.svg.querySelector('.g-dock');
  const missesAfterFirst = hdDock.ctrl.getPerfStats().layoutCacheMisses;
  assert(firstDockEl !== null, 'initial dock mounted');
  hdDock.ctrl.update(mkTickModel('42k', '19s', '1/1', '9.1k', '12s'), { immediate: true });
  const stAfterTick = hdDock.ctrl.getPerfStats();
  assert(stAfterTick.layoutCacheMisses === missesAfterFirst && stAfterTick.layoutCacheHits >= 1,
    'volatile dock token/duration tick must hit layoutCache cleanly: ' + JSON.stringify(stAfterTick));
  assert(hdDock.svg.querySelector('.g-dock') === firstDockEl, 'volatile dock tick must patch <g class="g-dock"> in place without attachDock rebuild');
  assert(firstDockEl.querySelector('.dock-hdr-tok')?.textContent === '42k' && firstDockEl.querySelector('.dock-task-tok')?.textContent === '9.1k',
    'patched dock DOM must display updated token labels');

  // (d) #replay modal pauses controller commits (marks dirty) and flushes when closed
  const dlgReplay = document.createElement('dialog');
  dlgReplay._attrs.id = 'replay';
  document.body.appendChild(dlgReplay);
  G.ensureDetailObserver?.();
  hdDock.ctrl.update(mkTickModel('43k', '20s', '1/1', '9.2k', '13s'), { immediate: true });
  const commitsBeforeReplay = hdDock.ctrl.getPerfStats().commits;
  dlgReplay.open = true;
  assert(N.graph.isPlanDetailOpen() === true, 'controller sees #replay open via N.graph.isPlanDetailOpen');
  hdDock.ctrl.update(mkTickModel('99k', '55s', '1/1', '19k', '50s'), { immediate: true });
  assert(hdDock.ctrl.getPerfStats().commits === commitsBeforeReplay, 'controller update while #replay open must defer commit');
  assert(firstDockEl.querySelector('.dock-hdr-tok')?.textContent !== '99k', 'DOM unchanged while #replay occluded');
  dlgReplay.open = false;
  dlgReplay.dispatchEvent({ type: 'close', target: dlgReplay });
  assert(hdDock.ctrl.getPerfStats().commits > commitsBeforeReplay, 'closing #replay must flush dirty controller state');
  assert(firstDockEl.querySelector('.dock-hdr-tok')?.textContent === '99k', 'flushed commit updates DOM after #replay close');
  dlgReplay.remove();
  hdDock.ctrl.destroy();
}

// 9. Mixed-hot sibling clustering (>=8 settled ok/pending cluster while hot stay expanded) & <=160 median crossing reduction.
{
  const G9 = N._graphInternals;
  const rootNode = { key: 'task:root', id: 'root', kind: 'task', shape: 'rect', dense: true, title: 'root', bucket: 'ok' };

  // (a) Medium fan-out (13 nodes, !isLarge, entry.hasHot=true): 10 ok + 1 running + 1 failed -> ok clusters, running/failed stay expanded.
  const mixNodes = [rootNode];
  const mixEdges = [];
  for (let i = 0; i < 12; i++) {
    const b = i === 0 ? 'running' : i === 1 ? 'failed' : 'ok';
    const k = 'task:m' + i;
    mixNodes.push({ key: k, id: 'm' + i, kind: 'task', shape: 'rect', dense: true, title: 'Worker ' + i, bucket: b });
    mixEdges.push({ key: 'root->' + k, from: 'task:root', to: k, kind: 'handoff', label: '' });
  }
  const clMix = G9.clusterGraph({ nodes: mixNodes, edges: mixEdges }, new Set());
  assert(clMix.hasCollapsed === true, '10 ok siblings with hot peers must cluster at grp.length >= 8');
  assert(clMix.nodes.some((n) => n.kind === 'cluster' && n.bucket === 'ok' && n.children?.length === 10), 'expected 10-node ok cluster');
  assert(clMix.nodes.some((n) => n.key === 'task:m0' && n.bucket === 'running'), 'active running card must stay expanded');
  assert(clMix.nodes.some((n) => n.key === 'task:m1' && n.bucket === 'failed'), 'failed card must stay expanded');

  // Verify end-to-end controller mount keeps running/failed cards mounted alongside ok cluster.
  const hMix = makeHarness(900, 600);
  hMix.ctrl.update({ graphId: 'swm-mix-13', nodes: mixNodes, edges: mixEdges }, { immediate: true });
  assert(hMix.ctrl.getPerfStats().totalNodes === 4, '13-node mixed fanout should collapse to 4 nodes (root+running+failed+cluster), got ' + hMix.ctrl.getPerfStats().totalNodes);
  assert(hMix.svg.querySelector('[data-node-key="task:m0"]') !== null, 'mounted graph keeps running card expanded');
  assert(hMix.svg.querySelector('[data-node-key="task:m1"]') !== null, 'mounted graph keeps failed card expanded');
  assert(hMix.svg.querySelectorAll('[data-kind="cluster"]').length === 1, 'mounted graph renders 1 settled cluster');
  hMix.ctrl.destroy();

  // (b) Mixed pending + running + failed (12 nodes, !isLarge): 8 pending cluster while running/failed stay expanded.
  const pendNodes = [rootNode];
  const pendEdges = [];
  for (let i = 0; i < 11; i++) {
    const b = i < 2 ? 'running' : i === 2 ? 'failed' : 'pending';
    const k = 'task:p' + i;
    pendNodes.push({ key: k, id: 'p' + i, kind: 'task', shape: 'rect', dense: true, title: 'Prep ' + i, bucket: b });
    pendEdges.push({ key: 'root->' + k, from: 'task:root', to: k, kind: 'handoff', label: '' });
  }
  const clPend = G9.clusterGraph({ nodes: pendNodes, edges: pendEdges }, new Set());
  assert(clPend.hasCollapsed === true, '8 pending siblings with hot peers must cluster at grp.length >= 8');
  assert(clPend.nodes.some((n) => n.kind === 'cluster' && n.bucket === 'pending' && n.children?.length === 8), 'expected 8-node pending cluster');
  assert(clPend.nodes.filter((n) => n.bucket === 'running').length === 2, 'active running siblings stay expanded');
  assert(clPend.nodes.filter((n) => n.bucket === 'failed').length === 1, 'failed sibling stays expanded');

  // (c) Combined settled cool (4 ok + 5 pending = 9 >= 8) + 1 running + 1 failed under root.
  const coolNodes = [rootNode];
  const coolEdges = [];
  for (let i = 0; i < 11; i++) {
    const b = i === 0 ? 'running' : i === 1 ? 'failed' : i < 6 ? 'ok' : 'pending';
    const k = 'task:c' + i;
    coolNodes.push({ key: k, id: 'c' + i, kind: 'task', shape: 'rect', dense: true, title: 'Step ' + i, bucket: b });
    coolEdges.push({ key: 'root->' + k, from: 'task:root', to: k, kind: 'handoff', label: '' });
  }
  const clCool = G9.clusterGraph({ nodes: coolNodes, edges: coolEdges }, new Set());
  assert(clCool.hasCollapsed === true, 'combined ok+pending >= 8 must cluster cleanly');
  assert(clCool.nodes.some((n) => n.kind === 'cluster' && n.children?.length === 9), 'expected combined 9-node settled/pending cluster');
  assert(clCool.nodes.some((n) => n.key === 'task:c0') && clCool.nodes.some((n) => n.key === 'task:c1'), 'running/failed stay expanded');

  // (d) 1-pass O(N log N) median crossing reduction works for layer lengths up to 160 (> 40 previous bailout).
  for (const width of [60, 160]) {
    const layNodes = [];
    const layEdges = [];
    for (let i = 0; i < width; i++) {
      layNodes.push({ key: 'a:' + i, id: 'a' + i, kind: 'task', shape: 'rect', dense: true, title: 'A' + i, bucket: 'ok' });
    }
    // Insert layer-1 nodes in reversed order connected pairwise a:(width-1-j) -> b:j so untangling eliminates all crossings.
    for (let j = width - 1; j >= 0; j--) {
      const k = 'b:' + j;
      layNodes.push({ key: k, id: 'b' + j, kind: 'task', shape: 'rect', dense: true, title: 'B' + j, bucket: 'ok' });
      layEdges.push({ key: 'a:' + j + '->' + k, from: 'a:' + j, to: k, kind: 'handoff', label: '' });
    }
    const tMed = realNow();
    const laid = origComputeLayout(layNodes, layEdges, 1400, 'TD', 800, 'auto', 1420);
    const dtMed = realNow() - tMed;
    assert(laid.layers.length === 2 && laid.layers[1].length === width, 'expected 2 layers of width ' + width);
    let inOrder = true;
    for (let i = 0; i < width; i++) {
      if (laid.layers[0][i].key !== 'a:' + i || laid.layers[1][i].key !== 'b:' + i) { inOrder = false; break; }
    }
    assert(inOrder, 'median 1-pass sort must untangle layer of width ' + width);
    assert(dtMed < 500, 'median crossing reduction for width ' + width + ' too slow: ' + dtMed + 'ms');
  }
}
`

	assets := append(appJSFamilyModules("format"), appJSFamilyModules("graph")...)
	runJSHarness(t, "graph_scale_perf", assets, true, prelude, body)
}
