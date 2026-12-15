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
    fillStyle: '', strokeStyle: '', lineWidth: 1, lineCap: 'butt',
    setTransform() {}, clearRect() {}, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
    arc() {}, arcTo() {}, roundRect() {}, closePath() {}, fill() {}, stroke() {}, save() {}, restore() {},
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

function makeHarness(w = 1000, h = 600) {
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
  const ctrl = createGraphController({ svg, viewport, emptyEl, controlsEl, legendEl, prefix: 'sc' });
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
  assert(gyroStats.active <= 24 && canvasCount <= 24, 'Gyro cap <=24 violated: active=' + gyroStats.active + ' dom=' + canvasCount);
  assert(gyroStats.active === 24, 'expected all 24 Gyro slots utilized for 48 physics nodes, got ' + gyroStats.active);
  assert(h.svg.querySelector('[data-node-key="task:n47"]')?.querySelector('.gyro-atom-canvas'), 'selected node must keep Gyro slot');
  for (let i = 0; i < 10; i++) {
    assert(h.svg.querySelector('[data-node-key="task:n' + i + '"]')?.querySelector('.gyro-atom-canvas'), 'running node n' + i + ' must keep Gyro slot');
  }
  // Non-gyro physics nodes still render static SVG badge art.
  for (let i = 0; i < 48; i++) {
    const pill = h.svg.querySelector('[data-node-key="task:n' + i + '"]')?.querySelector('.node-model-pill');
    assert(pill && pill.children.length > 0, 'node n' + i + ' model pill should have static fallback or gyro art');
  }

  // Small graph minZoom stays 0.65.
  for (let i = 0; i < 15; i++) {
    h.viewport.dispatchEvent({ type: 'wheel', ctrlKey: true, deltaY: 120, clientX: 200, clientY: 150, preventDefault() {} });
  }
  assert(Math.abs(h.ctrl.getZoom() - 0.65) < 0.001, 'small graph minZoom must stay 0.65, got ' + h.ctrl.getZoom());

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

  // Resize invalidates layout cache.
  h.setSize(900, 500);
  h.ctrl.resize();
  assert(layoutCalls === 2, 'width resize must recompute layout, got ' + layoutCalls);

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
  assert(N.gyro.getStats().active === 0, 'destroy must release all Gyro entries, got ' + N.gyro.getStats().active);
  assert(h.svg.children.length === 0, 'destroy must clear SVG');
  assert(countListeners(h.viewport) === 0 && countListeners(h.svg) === 0 && countListeners(h.controlsEl) === 0, 'destroy must remove all listeners');
}

// 3. Viewport virtualization (>48), DocumentFragment batching, rAF-throttled scroll, LOD proxy & upgrade, backdrop <=128.
{
  const h = makeHarness(1000, 600);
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

  // Defect #2 regression: mid-scroll at k>=1 with <=120 strictly visible nodes stays FULL even when mounted+overscan > 120.
  h.setSize(1440, 1100);
  h.ctrl.resize();
  h.viewport.scrollTop = 4500;
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  assert(h.ctrl.getZoom() >= 0.48, '1440x1100 viewport keeps k >= 0.48');
  assert(h.ctrl.getPerfStats().mountedNodes > 120, 'expected mounted+overscan >120 at 1440x1100 mid-scroll, got ' + h.ctrl.getPerfStats().mountedNodes);
  assert(h.ctrl.getPerfStats().useProxyLod === false, 'mounted+overscan >120 must NOT snap to proxy when strictly visible <=120');

  // VisibleNodes > 120 (strictly visible) at k >= 0.48 switches to proxy LOD.
  h.viewport.scrollTop = 0;
  h.setSize(1600, 4000);
  h.ctrl.resize();
  flushRaf();
  assert(h.ctrl.getZoom() >= 0.48, 'tall viewport keeps k >= 0.48');
  assert(h.ctrl.getPerfStats().mountedNodes > 120, 'expected >120 mounted nodes in 1600x4000 viewport, got ' + h.ctrl.getPerfStats().mountedNodes);
  assert(h.ctrl.getPerfStats().useProxyLod === true, 'strictly visibleNodes > 120 must enable proxy LOD');

  // Defect #1 regression: width round-trip (1000 -> 620 -> 1000) hits layoutCache AND restores the 1000-width spatialIndex.
  h.setSize(1000, 600);
  h.ctrl.resize();
  h.viewport.scrollTop = 0;
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  const y1000 = origComputeLayout(model1k.nodes, model1k.edges, 980, 'TD', 600, 'auto', 1000).pos.get('task:n500').y;
  const y620 = origComputeLayout(model1k.nodes, model1k.edges, 600, 'TD', 600, 'auto', 620).pos.get('task:n500').y;
  assert(Math.abs(y620 - y1000) > 2000, 'expected distinct y for n500 between 1000w and 620w: ' + y1000 + ' vs ' + y620);
  h.setSize(620, 600);
  h.ctrl.resize();
  const hitsBeforeRoundTrip = h.ctrl.getPerfStats().layoutCacheHits;
  h.setSize(1000, 600);
  h.ctrl.resize();
  assert(h.ctrl.getPerfStats().layoutCacheHits > hitsBeforeRoundTrip, 'round-trip back to 1000w must hit layoutCache');
  h.viewport.scrollTop = Math.max(0, Math.round(y1000 - 300));
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  assert(h.svg.querySelector('[data-node-key="task:n500"]') !== null, 'after 1000->620->1000 cache hit, n500 must be mounted at its 1000w coordinate');

  // Hovering an edge and scrolling it out clears data-hovering cleanly.
  const anyEdge = h.svg.querySelector('.g-edge');
  assert(anyEdge !== null, 'expected a mounted edge');
  h.svg.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: anyEdge });
  assert(h.svg.getAttribute('data-hovering') === 'true', 'hovering edge sets data-hovering');
  h.viewport.scrollTop = 0;
  h.viewport.dispatchEvent({ type: 'scroll' });
  flushRaf();
  assert(h.svg.getAttribute('data-hovering') === null, 'scrolling hovered edge out must clear data-hovering');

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
  assert(stExp.totalNodes > 380 && stExp.isVirtualized === true, 'expanded cluster must virtualize');
  assert(stExp.mountedNodes < 150, 'expanded cluster mounted window stays bounded: ' + stExp.mountedNodes);
  // Zoom out while expanded, then collapse back to <=48: vp.k must clamp back up to >=0.65.
  for (let i = 0; i < 10; i++) {
    h.viewport.dispatchEvent({ type: 'wheel', ctrlKey: true, deltaY: 120, clientX: 500, clientY: 300, preventDefault() {} });
  }
  assert(h.ctrl.getZoom() < 0.65, 'expanded >48 graph zooms below 0.65');
  const collapseBtn = makeNode('button', true);
  collapseBtn.setAttribute('data-gc', 'collapse');
  h.controlsEl.dispatchEvent({ type: 'click', target: collapseBtn, stopPropagation() {} });
  assert(h.ctrl.getPerfStats().isVirtualized === false && h.ctrl.getZoom() >= 0.65 - 0.001, 'collapsing back to <=48 must clamp zoom >= 0.65, got ' + h.ctrl.getZoom());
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
  assert(N.gyro.getStats().active === 24, 'graph fills 24 slots while overview is visible');

  // Hidden-tab Members scan must NOT evict visible graph canvases.
  const memHidden = makeNode('div', true);
  memHidden.setAttribute('class', 'subtab-panel');
  bodyEl.appendChild(memHidden);
  for (let i = 0; i < 24; i++) makeBadgeCanvas(memHidden, 'ti');
  N.gyro.scan(memHidden);
  assert(h.svg.querySelectorAll('.gyro-atom-canvas').length === 24, 'hidden panel scan must not evict visible graph canvases');
  memHidden.remove();

  // Open #plan-detail modal dialog while subtab-overview remains .active (matching 07_boot.js showDetail).
  const dlg = makeNode('dialog', true);
  dlg.setAttribute('id', 'plan-detail');
  dlg.open = true;
  bodyEl.appendChild(dlg);
  for (let i = 0; i < 24; i++) makeBadgeCanvas(dlg, 'ti');
  N.gyro.scan(dlg);
  assert(N.gyro.getStats().active === 24, 'total active stays <=24');
  assert(dlg.querySelectorAll('canvas.gyro-atom-canvas').length === 24, 'open plan-detail modal canvases must evict occluded overview graph canvases, got ' + dlg.querySelectorAll('canvas.gyro-atom-canvas').length);
  assert(h.svg.querySelectorAll('.gyro-atom-canvas').length === 0, 'evicted occluded graph canvases downgraded cleanly to static SVG');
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
  assert(N.gyro.getStats().active === 0, 'all Gyro entries cleaned up');
}
`

	assets := append(appJSFamilyModules("format"), appJSFamilyModules("graph")...)
	runJSHarness(t, "graph_scale_perf", assets, true, prelude, body)
}
