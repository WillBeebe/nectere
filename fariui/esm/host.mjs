// Shared pure-ESM frame-based DOM reconciliation host for Fari 4 surfaces
// (fari.html/1, fari.html/2, and fari.html/3). Zero globals, zero network
// calls, zero raw HTML injection, and zero application/domain logic.

const SVG_NS = 'http://www.w3.org/2000/svg';
const HAS_OWN = Object.prototype.hasOwnProperty;

const SUPPORTED_ABIS = new Set(['fari.html/1', 'fari.html/2', 'fari.html/3']);
const LANDMARK_TAGS = Object.freeze({
  main: 'main',
  nav: 'nav',
  header: 'header',
  footer: 'footer',
  section: 'section',
  article: 'article',
  aside: 'aside',
  region: 'section',
  search: 'search',
});
const ELEMENT_TAG_MAP = Object.freeze({
  group: 'div',
  status: 'div',
  slot: 'div',
  progress: 'progress',
  button: 'button',
  image: 'span',
  text: 'span',
  pre: 'pre',
  code: 'code',
  disclosure: 'details',
  link: 'a',
  form: 'form',
  label: 'label',
  select: 'select',
  table: 'table',
  thead: 'thead',
  tbody: 'tbody',
  tr: 'tr',
  th: 'th',
  td: 'td',
  dialog: 'dialog',
});
const SVG_PREFIX_TAGS = Object.freeze({
  svg_rect: 'rect',
  svg_circle: 'circle',
  svg_line: 'line',
  svg_path: 'path',
  svg_text: 'text',
  svg_g: 'g',
});
const SVG_BARE_TAGS = Object.freeze({
  rect: 'rect',
  circle: 'circle',
  line: 'line',
  path: 'path',
  text: 'text',
  g: 'g',
});
function svgChildTag(kind, inSvg) {
  if (SVG_PREFIX_TAGS[kind]) return SVG_PREFIX_TAGS[kind];
  if (inSvg && SVG_BARE_TAGS[kind]) return SVG_BARE_TAGS[kind];
  return null;
}
const SVG_ATTR_MAP = Object.freeze({
  rect: [['x', 'x'], ['y', 'y'], ['width', 'width'], ['height', 'height'], ['rx', 'rx'], ['ry', 'ry'], ['fill', 'fill'], ['stroke', 'stroke'], ['strokeWidth', 'stroke-width'], ['opacity', 'opacity']],
  circle: [['cx', 'cx'], ['cy', 'cy'], ['r', 'r'], ['fill', 'fill'], ['stroke', 'stroke'], ['strokeWidth', 'stroke-width'], ['opacity', 'opacity']],
  line: [['x1', 'x1'], ['y1', 'y1'], ['x2', 'x2'], ['y2', 'y2'], ['stroke', 'stroke'], ['strokeWidth', 'stroke-width'], ['strokeLinecap', 'stroke-linecap'], ['opacity', 'opacity']],
  path: [['fill', 'fill'], ['stroke', 'stroke'], ['strokeWidth', 'stroke-width'], ['strokeLinecap', 'stroke-linecap'], ['strokeLinejoin', 'stroke-linejoin'], ['opacity', 'opacity']],
  text: [['x', 'x'], ['y', 'y'], ['textAnchor', 'text-anchor'], ['fontSize', 'font-size'], ['fill', 'fill'], ['opacity', 'opacity']],
  g: [['fill', 'fill'], ['stroke', 'stroke'], ['strokeWidth', 'stroke-width'], ['opacity', 'opacity']],
});
const INPUT_KINDS = new Set(['search', 'text', 'date', 'range']);
const LIVE_MODES = new Set(['polite', 'assertive']);
const SORT_MODES = new Set(['none', 'ascending', 'descending']);
const SCOPE_MODES = new Set(['col', 'row']);
const ROUTE_RE = /^[a-zA-Z0-9_-]+$/;
const SVG_PATH_RE = /^[MmLlHhVvCcSsQqTtAaZz0-9., +-]+$/;
const SVG_TRANSFORM_RE = /^[a-zA-Z0-9., ()+-]+$/;
const SLOT_NAME_RE = /^[a-zA-Z0-9_-]{1,64}$/;
const CONTROL_CHAR_RE = /[\u0000-\u001f\u007f]/;

function own(obj, key) {
  return obj !== null && obj !== undefined && HAS_OWN.call(obj, key);
}

function isPlainObject(v) {
  if (!v || typeof v !== 'object' || Array.isArray(v)) return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}

function cloneIntent(intent) {
  if (typeof intent === 'string') return intent;
  return isPlainObject(intent) ? { ...intent } : intent;
}

function makeAbortController(customCtor) {
  if (typeof customCtor === 'function') return new customCtor();
  if (typeof globalThis.AbortController === 'function') return new globalThis.AbortController();
  const listeners = new Set();
  const signal = {
    aborted: false,
    addEventListener(type, fn) {
      if (type === 'abort' && typeof fn === 'function') listeners.add(fn);
    },
    removeEventListener(type, fn) {
      if (type === 'abort') listeners.delete(fn);
    },
  };
  return {
    signal,
    abort() {
      if (signal.aborted) return;
      signal.aborted = true;
      for (const fn of Array.from(listeners)) {
        try { fn(); } catch (_) {}
      }
    },
  };
}

export function isSafeRouteUrl(url) {
  if (typeof url !== 'string' || url.length === 0) return false;
  if (CONTROL_CHAR_RE.test(url) || url.trim() !== url) return false;
  if (url.startsWith('//') || url.startsWith('/\\') || url.startsWith('\\')) return false;
  if (url.startsWith('/') || url.startsWith('./') || url.startsWith('../') || url.startsWith('#') || url.startsWith('?')) {
    return true;
  }
  const match = /^([a-zA-Z][a-zA-Z0-9+.-]*):(\/\/[^/?#]+)?/.exec(url);
  if (!match || !match[2]) return false;
  const scheme = match[1].toLowerCase();
  if (scheme !== 'http' && scheme !== 'https') return false;
  if (typeof globalThis.URL === 'function') {
    try {
      const parsed = new globalThis.URL(url);
      return parsed.protocol === 'http:' || parsed.protocol === 'https:';
    } catch (_) {
      return false;
    }
  }
  return /^https?:\/\/[^\s/$.?#].[^\s]*$/i.test(url);
}

function pickProp(node, prop, attrName) {
  if (node[prop] !== undefined) return node[prop];
  if (attrName && node.attrs && own(node.attrs, attrName)) return node.attrs[attrName];
  return undefined;
}

function syncAttr(el, name, value) {
  if (value === undefined || value === null || value === false) {
    if (el.hasAttribute ? el.hasAttribute(name) : el.getAttribute(name) !== null) {
      el.removeAttribute(name);
    }
    return;
  }
  const str = value === true ? '' : String(value);
  if (el.getAttribute(name) !== str) el.setAttribute(name, str);
}

function syncClasses(el, classes) {
  const next = Array.isArray(classes) ? classes.filter(Boolean).join(' ') : '';
  if (next) {
    if (el.getAttribute('class') !== next) el.setAttribute('class', next);
  } else if (el.getAttribute('class') !== null) {
    el.removeAttribute('class');
  }
}

function syncTextChild(el, textValue, doc) {
  const str = textValue === undefined || textValue === null ? '' : String(textValue);
  const first = el.firstChild;
  if (el.childNodes.length === 1 && first && first.nodeType === 3) {
    if (first.nodeValue !== str) first.nodeValue = str;
    return;
  }
  el.replaceChildren(doc.createTextNode(str));
}

function compositeSubKey(node) {
  if (!node || typeof node !== 'object') throw new Error('Fari host: invalid surface node');
  const kind = node.kind;
  if (typeof kind !== 'string' || !kind) throw new Error('Fari host: missing node kind');
  if (kind === 'input') return `${kind}:${pickProp(node, 'inputKind', 'type') ?? node.type ?? 'text'}`;
  if (kind === 'heading') return `${kind}:${node.level ?? 1}`;
  if (kind === 'landmark') return `${kind}:${pickProp(node, 'role', 'role') ?? ''}`;
  if (kind === 'svg') return `${kind}:${node.hidden ? 'h' : 'v'}`;
  return kind;
}

function pushSlotSource(slots, src) {
  if (Array.isArray(src)) {
    for (const s of src) if (typeof s === 'number' && !slots.includes(s)) slots.push(s);
  } else if (isPlainObject(src)) {
    for (const s of Object.values(src)) if (typeof s === 'number' && !slots.includes(s)) slots.push(s);
  }
}

function resolveBindingList(node, frame) {
  const slots = [];
  if (typeof node.bindingSlot === 'number') slots.push(node.bindingSlot);
  pushSlotSource(slots, node.eventSlots);
  pushSlotSource(slots, node.bindingSlots);
  pushSlotSource(slots, node.bindings);
  if (slots.length === 0) return null;

  const byEvent = new Map();
  for (const slot of slots) {
    const b = frame.bindingFor(slot);
    if (!b) throw new Error(`Fari host: missing binding for slot ${slot}`);
    const ev = typeof b.event === 'string' && b.event ? b.event : 'activate';
    byEvent.set(ev, b);
  }
  return { slots, attrValue: slots.join(','), byEvent };
}

function validateObjectWith(primaryFn, decodeFn, label) {
  if (typeof primaryFn === 'function') {
    return val => primaryFn(val, label);
  }
  if (typeof decodeFn === 'function') {
    return val => {
      if (typeof val === 'string' || ArrayBuffer.isView(val) || val instanceof ArrayBuffer) {
        throw new Error(`Fari host: expected object for ${label}`);
      }
      return decodeFn(val);
    };
  }
  return null;
}

function resolveBindingIntent(mod, binding, rawValue) {
  const validateIntent = validateObjectWith(mod.validateIntent, mod.decodeIntent, 'intent');
  if (typeof mod.resolveBinding === 'function') {
    const resolved = rawValue === undefined ? mod.resolveBinding(binding) : mod.resolveBinding(binding, rawValue);
    return validateIntent ? validateIntent(resolved) : resolved;
  }
  if (binding.valueField && rawValue !== undefined && isPlainObject(binding.intent)) {
    const next = { ...binding.intent, [binding.valueField]: rawValue };
    return validateIntent ? validateIntent(next) : next;
  }
  return validateIntent ? validateIntent(binding.intent) : binding.intent;
}

function normalizeReadResult(raw) {
  if (isPlainObject(raw) && own(raw, 'model') && (
    own(raw, 'state') || own(raw, 'scope') || (isPlainObject(raw.model) && Object.keys(raw).length === 1)
  )) {
    return {
      model: raw.model,
      state: own(raw, 'state') ? raw.state : undefined,
      scope: own(raw, 'scope') ? raw.scope : undefined,
    };
  }
  return { model: raw, state: undefined, scope: undefined };
}

function getMachineOps(mod) {
  if (mod.machine && typeof mod.machine.update === 'function') {
    const hasMachineValidator = typeof mod.machine.validateState === 'function';
    const validateState = validateObjectWith(
      hasMachineValidator ? mod.machine.validateState : mod.validateState,
      mod.decodeState,
      'state',
    );
    return {
      initial: mod.machine.initial,
      validateState: validateState || (s => s),
      update: mod.machine.update,
      hasValidator: Boolean(validateState),
    };
  }
  if (typeof mod.update === 'function') {
    const validateState = validateObjectWith(mod.validateState, mod.decodeState, 'state');
    return {
      initial: () => (typeof mod.initialState === 'function' ? mod.initialState() : null),
      validateState: validateState || (s => s),
      update: mod.update,
      hasValidator: Boolean(validateState),
    };
  }
  return null;
}

function validateHostElement(el) {
  if (!el || typeof el.appendChild !== 'function' || typeof el.replaceChildren !== 'function' ||
      typeof el.addEventListener !== 'function' || typeof el.removeEventListener !== 'function') {
    throw new Error('Fari host: expected a valid DOM host element');
  }
}

function validateModule(mod) {
  if (!mod || typeof mod.render !== 'function') {
    throw new Error('Fari host: surface module requires render()');
  }
  if (mod.FARI_ABI !== undefined && !SUPPORTED_ABIS.has(mod.FARI_ABI)) {
    throw new Error(`Fari host: unsupported surface ABI ${String(mod.FARI_ABI)}`);
  }
  if (mod.FARI_PROFILE !== undefined) {
    const want = mod.FARI_ABI === 'fari.html/3' ? 'surface-v3' : 'dashboard-v1';
    if (mod.FARI_ABI !== undefined && mod.FARI_PROFILE !== want) {
      throw new Error(`Fari host: profile ${String(mod.FARI_PROFILE)} mismatches ABI ${String(mod.FARI_ABI)}`);
    }
  }
}

function validateFrameNodes(nodes, inSvg, frame) {
  for (const node of nodes) {
    compositeSubKey(node);
    resolveBindingList(node, frame);
    const k = node.kind;
    const svgTag = svgChildTag(k, inSvg);
    if (svgTag) {
      if (!inSvg) throw new Error(`Fari host: SVG child ${k} outside <svg>`);
      if (svgTag === 'path') {
        const d = pickProp(node, 'd', 'd');
        if (typeof d !== 'string' || !SVG_PATH_RE.test(d)) throw new Error('Fari host: invalid SVG path data');
      } else if (svgTag === 'g') {
        const tr = pickProp(node, 'transform', 'transform');
        if (tr !== undefined && (typeof tr !== 'string' || !SVG_TRANSFORM_RE.test(tr) || /url\s*\(/i.test(tr))) {
          throw new Error('Fari host: invalid SVG transform');
        }
      }
    } else if (inSvg) {
      throw new Error(`Fari host: non-SVG node ${k} inside <svg>`);
    } else if (k === 'landmark') {
      if (!LANDMARK_TAGS[pickProp(node, 'role', 'role')]) throw new Error('Fari host: unsupported landmark role');
    } else if (k === 'heading') {
      const lvl = Number(node.level);
      if (!Number.isInteger(lvl) || lvl < 1 || lvl > 6) throw new Error('Fari host: invalid heading level');
    } else if (k === 'status') {
      const live = pickProp(node, 'live', 'aria-live') ?? 'polite';
      if (!LIVE_MODES.has(live)) throw new Error(`Fari host: invalid status live mode ${String(live)}`);
    } else if (k === 'th') {
      const scope = pickProp(node, 'scope', 'scope') ?? 'col';
      if (!SCOPE_MODES.has(scope)) throw new Error(`Fari host: invalid th scope ${String(scope)}`);
      const sort = pickProp(node, 'sort', 'aria-sort');
      if (sort !== undefined && !SORT_MODES.has(sort)) throw new Error(`Fari host: invalid th sort ${String(sort)}`);
    } else if (k === 'input') {
      if (!INPUT_KINDS.has(pickProp(node, 'inputKind', 'type') ?? node.type ?? 'text')) {
        throw new Error('Fari host: unsupported input kind');
      }
    } else if (k === 'slot') {
      const sn = pickProp(node, 'slotName', 'data-fari-slot-name') ?? node.name;
      if (typeof sn !== 'string' || !SLOT_NAME_RE.test(sn)) throw new Error('Fari host: invalid slot name');
    } else if (k !== 'svg' && !ELEMENT_TAG_MAP[k] && k !== 'checkbox') {
      throw new Error(`Fari host: unsupported node kind ${String(k)}`);
    }
    if (Array.isArray(node.children) && node.children.length > 0) {
      validateFrameNodes(node.children, inSvg || k === 'svg', frame);
    }
  }
}

function validateFrame(frame) {
  if (!frame || !Array.isArray(frame.nodes) || typeof frame.bindingFor !== 'function') {
    throw new Error('Fari host: invalid render frame');
  }
  validateFrameNodes(frame.nodes, false, frame);
}

function createNodeElement(node, inSvg, doc) {
  const kind = node.kind;
  if (kind === 'svg') return doc.createElementNS(SVG_NS, 'svg');
  const svgTag = svgChildTag(kind, inSvg);
  if (svgTag) {
    if (!inSvg) throw new Error(`Fari host: SVG child ${kind} outside <svg>`);
    return doc.createElementNS(SVG_NS, svgTag);
  }
  if (inSvg) throw new Error(`Fari host: non-SVG node ${kind} inside <svg>`);
  if (kind === 'landmark') {
    const role = pickProp(node, 'role', 'role');
    const tag = LANDMARK_TAGS[role];
    if (!tag) throw new Error(`Fari host: unsupported landmark role ${String(role)}`);
    return doc.createElement(tag);
  }
  if (kind === 'heading') {
    const level = Number(node.level);
    if (!Number.isInteger(level) || level < 1 || level > 6) {
      throw new Error(`Fari host: invalid heading level ${String(node.level)}`);
    }
    return doc.createElement(`h${level}`);
  }
  if (kind === 'input') {
    const ik = pickProp(node, 'inputKind', 'type') ?? node.type ?? 'text';
    if (!INPUT_KINDS.has(ik)) throw new Error(`Fari host: unsupported input kind ${String(ik)}`);
    const inp = doc.createElement('input');
    inp.type = ik;
    syncAttr(inp, 'type', ik);
    return inp;
  }
  if (kind === 'checkbox') {
    const cb = doc.createElement('input');
    cb.type = 'checkbox';
    syncAttr(cb, 'type', 'checkbox');
    return cb;
  }
  const tag = ELEMENT_TAG_MAP[kind];
  if (!tag) throw new Error(`Fari host: unsupported node kind ${String(kind)}`);
  return doc.createElement(tag);
}

function applySvgAttrs(elNode, node, doc) {
  const kind = node.kind;
  syncClasses(elNode, node.classes);
  if (kind === 'svg') {
    for (const [prop, attr] of [
      ['width', 'width'], ['height', 'height'], ['viewBox', 'viewBox'],
      ['preserveAspectRatio', 'preserveAspectRatio'], ['fill', 'fill'],
      ['stroke', 'stroke'], ['strokeWidth', 'stroke-width'],
      ['opacity', 'opacity'], ['strokeLinecap', 'stroke-linecap'],
      ['strokeLinejoin', 'stroke-linejoin'],
    ]) {
      syncAttr(elNode, attr, pickProp(node, prop, attr));
    }
    const hidden = Boolean(pickProp(node, 'hidden', 'aria-hidden'));
    syncAttr(elNode, 'aria-hidden', hidden ? 'true' : undefined);
    syncAttr(elNode, 'focusable', hidden ? 'false' : undefined);
    syncAttr(elNode, 'aria-label', hidden ? undefined : pickProp(node, 'label', 'aria-label'));
    return;
  }
  const tag = svgChildTag(kind, true);
  if (tag === 'path') {
    const d = pickProp(node, 'd', 'd');
    if (typeof d !== 'string' || !SVG_PATH_RE.test(d)) {
      throw new Error('Fari host: invalid SVG path data');
    }
    syncAttr(elNode, 'd', d);
  } else if (tag === 'g') {
    const tr = pickProp(node, 'transform', 'transform');
    if (tr !== undefined && (typeof tr !== 'string' || !SVG_TRANSFORM_RE.test(tr) || /url\s*\(/i.test(tr))) {
      throw new Error('Fari host: invalid SVG transform');
    }
    syncAttr(elNode, 'transform', tr);
  }
  for (const [prop, attr] of SVG_ATTR_MAP[tag]) {
    syncAttr(elNode, attr, pickProp(node, prop, attr));
  }
  if (tag === 'text') syncTextChild(elNode, node.text ?? node.value ?? '', doc);
}

function reconcileSelectOptions(selectEl, options, doc) {
  const list = Array.isArray(options) ? options : [];
  const existing = Array.from(selectEl.childNodes || []).filter(n => n.tagName === 'OPTION');
  const byKey = new Map();
  const prevOcc = new Map();
  for (const optEl of existing) {
    const val = optEl.value ?? optEl.getAttribute('value') ?? '';
    const occ = prevOcc.get(val) ?? 0;
    prevOcc.set(val, occ + 1);
    byKey.set(`${val}#${occ}`, optEl);
  }
  const nextOcc = new Map();
  const targetEls = [];
  for (const item of list) {
    const val = typeof item === 'string' ? item : String(item.value ?? item.key ?? '');
    const lbl = typeof item === 'string' ? item : String(item.label ?? item.text ?? val);
    const dis = typeof item === 'string' ? false : Boolean(item.disabled);
    const occ = nextOcc.get(val) ?? 0;
    nextOcc.set(val, occ + 1);
    const ck = `${val}#${occ}`;
    let optEl = byKey.get(ck);
    if (optEl) byKey.delete(ck);
    else optEl = doc.createElement('option');
    if (optEl.value !== val) optEl.value = val;
    syncAttr(optEl, 'value', val);
    if (optEl.textContent !== lbl) syncTextChild(optEl, lbl, doc);
    optEl.disabled = dis;
    syncAttr(optEl, 'disabled', dis ? true : undefined);
    targetEls.push(optEl);
  }
  for (const dead of byKey.values()) selectEl.removeChild(dead);
  for (let i = 0; i < targetEls.length; i++) {
    const at = selectEl.childNodes[i] || null;
    if (at !== targetEls[i]) selectEl.insertBefore(targetEls[i], at);
  }
}

/**
 * Mount a compiled Fari 4 surface module (`fari.html/1`, `fari.html/2`, or
 * `fari.html/3`) into `el` with keyed DOM reconciliation, controlled inputs,
 * native dialogs, bounded SVG, safe route links, and fail-closed teardown.
 */
export function mountSurface(el, mod, opts = {}) {
  validateHostElement(el);
  validateModule(mod);

  const doc = opts.document || el.ownerDocument || globalThis.document;
  const machine = getMachineOps(mod);
  const validateIntent = validateObjectWith(mod.validateIntent, mod.decodeIntent, 'intent');
  const rafFn = opts.raf === false ? null : (
    typeof opts.raf === 'function' ? opts.raf
      : (typeof globalThis.requestAnimationFrame === 'function'
        ? globalThis.requestAnimationFrame.bind(globalThis)
        : (fn => setTimeout(fn, 0)))
  );
  const cancelRafFn = opts.raf === false ? null : (
    typeof opts.cancelRaf === 'function' ? opts.cancelRaf
      : (typeof globalThis.cancelAnimationFrame === 'function'
        ? globalThis.cancelAnimationFrame.bind(globalThis)
        : (id => clearTimeout(id)))
  );

  let active = true;
  let visible = true;
  let committing = false;
  let renderRev = 0;
  let scheduled = null;
  let pendingModel = undefined;
  let hasPendingModel = false;
  let currentModel = undefined;
  let currentSignature = null;
  let hasModel = false;
  let currentState = null;
  let currentScope = typeof opts.scope === 'function' ? String(opts.scope()) : (opts.scope ?? 'default');
  let controller = makeAbortController(opts.AbortController);
  let press = null;
  let dialogPointerTarget = null;
  let displayedEntries = [];
  let elBindings = new Map();
  let elToEntry = new Map();
  const activeSlots = new Map();
  const openDialogs = new Map();
  const disclosureState = new Map();
  const inertLinks = new WeakSet();
  const directListeners = new Map();
  let storeUnsub = null;
  let dialogFocusManaged = false;

  const reportError = (err, phase) => {
    if (typeof opts.onError === 'function') {
      try { opts.onError(err, phase); } catch (_) {}
    }
  };

  const validateStateSafe = st => {
    if (!machine) return null;
    if (st === undefined || (st === null && !machine.hasValidator)) return machine.initial();
    return typeof machine.validateState === 'function' ? machine.validateState(st) : st;
  };

  const resolveNextScope = explicitScope => {
    if (explicitScope !== undefined) return String(explicitScope);
    if (typeof opts.scope === 'function') return String(opts.scope());
    return currentScope;
  };

  function switchScopeIfNeeded(nextScope) {
    if (nextScope === currentScope) return false;
    currentScope = nextScope;
    controller.abort();
    controller = makeAbortController(opts.AbortController);
    return true;
  }

  function removeDirectListeners(nodeEl) {
    const list = directListeners.get(nodeEl);
    if (!list) return;
    for (const [type, fn] of list) {
      try { nodeEl.removeEventListener(type, fn); } catch (_) {}
    }
    directListeners.delete(nodeEl);
  }

  function addDirectListener(nodeEl, type, fn) {
    let list = directListeners.get(nodeEl);
    if (!list) {
      list = [];
      directListeners.set(nodeEl, list);
    }
    list.push([type, fn]);
    nodeEl.addEventListener(type, fn);
  }

  function cleanupSlotEl(slotEl) {
    const rec = activeSlots.get(slotEl);
    if (!rec) return;
    activeSlots.delete(slotEl);
    try {
      if (rec.cleanup) rec.cleanup();
      else if (rec.handle?.detach) rec.handle.detach();
      else if (rec.handle?.unmount) rec.handle.unmount();
      else if (rec.handle?.destroy) rec.handle.destroy();
    } catch (err) {
      reportError(err, 'slot');
    }
    try { slotEl.replaceChildren(); } catch (_) {}
  }

  function restoreDialogFocus(prev) {
    dialogFocusManaged = true;
    if (prev && prev.isConnected && typeof prev.focus === 'function' && prev !== doc?.activeElement) {
      try { prev.focus({ preventScroll: true }); } catch (_) {}
    }
  }

  function cleanupDialogEl(dlgEl) {
    const rec = openDialogs.get(dlgEl);
    if (!rec) return;
    openDialogs.delete(dlgEl);
    if (!rec.open) return;
    rec.closingProgrammatically = true;
    try {
      if (typeof dlgEl.close === 'function') {
        if (dlgEl.open) dlgEl.close();
      } else {
        dlgEl.open = false;
        dlgEl.removeAttribute('open');
      }
    } catch (_) {
    } finally {
      rec.closingProgrammatically = false;
    }
    restoreDialogFocus(rec.prevFocus);
  }

  function cleanupSubtree(entry) {
    if (!entry) return;
    if (entry.children) for (const child of entry.children) cleanupSubtree(child);
    if (entry.el) {
      cleanupSlotEl(entry.el);
      cleanupDialogEl(entry.el);
      disclosureState.delete(entry.el);
      removeDirectListeners(entry.el);
      elToEntry.delete(entry.el);
    }
  }

  function cancelScheduled() {
    if (scheduled && cancelRafFn) {
      try { cancelRafFn(scheduled.id); } catch (_) {}
    }
    scheduled = null;
  }

  function teardown(clearHost = true) {
    active = false;
    cancelScheduled();
    pendingModel = undefined;
    hasPendingModel = false;
    press = null;
    dialogPointerTarget = null;
    if (storeUnsub) {
      try { storeUnsub(); } catch (_) {}
      storeUnsub = null;
    }
    try { controller.abort(); } catch (_) {}
    for (const slotEl of Array.from(activeSlots.keys())) cleanupSlotEl(slotEl);
    for (const dlgEl of Array.from(openDialogs.keys())) cleanupDialogEl(dlgEl);
    for (const nodeEl of Array.from(directListeners.keys())) removeDirectListeners(nodeEl);
    for (const [type, fn] of rootListeners) {
      try { el.removeEventListener(type, fn); } catch (_) {}
    }
    if (clearHost) {
      try { el.replaceChildren(); } catch (_) {}
    }
    displayedEntries = [];
    elBindings.clear();
    elToEntry.clear();
    disclosureState.clear();
  }

  function failClosed(err, phase) {
    if (!active) return;
    teardown(true);
    reportError(err, phase);
  }

  function dispatchFromElement(targetEl, eventKind, rawValue) {
    if (!active || !visible || committing) return false;
    if ((eventKind === 'activate' || eventKind === 'submit' || eventKind === 'dismiss') && hasPendingModel) {
      return false;
    }
    const rec = elBindings.get(targetEl);
    if (!rec || rec.rev !== renderRev || targetEl.disabled || inertLinks.has(targetEl)) return false;
    if (typeof el.contains === 'function' && !el.contains(targetEl)) return false;
    if (targetEl.getAttribute('data-fari-rev') !== String(renderRev)) return false;
    const binding = rec.byEvent.get(eventKind);
    if (!binding || targetEl.getAttribute('data-fari-slot') !== rec.attrValue) return false;

    let intent;
    try {
      intent = resolveBindingIntent(mod, binding, rawValue);
    } catch (err) {
      reportError(err, 'intent');
      return false;
    }
    return internalDispatch(intent, {
      key: binding.key,
      slot: binding.slot,
      event: eventKind,
      rev: renderRev,
      revision: renderRev,
      target: targetEl,
    });
  }

  function internalDispatch(intent, ctx = { key: '$dispatch', slot: -1, event: 'dispatch', rev: renderRev, revision: renderRev }) {
    if (!active) return currentState;
    const validIntent = validateIntent ? validateIntent(intent) : intent;
    const cloned = cloneIntent(validIntent);
    if (opts.store && typeof opts.store.dispatch === 'function') {
      currentState = opts.store.dispatch(cloned);
      opts.onIntent?.(cloned, ctx);
      return currentState;
    }
    if (machine && typeof opts.read !== 'function') {
      currentState = machine.update(currentState, cloned);
    }
    opts.onIntent?.(cloned, ctx);
    opts.commit?.(currentState, cloned, ctx);
    return currentState;
  }

  function findBoundElement(startEl, eventKind) {
    let cur = startEl;
    while (cur && cur !== el) {
      const rec = elBindings.get(cur);
      if (rec && rec.byEvent.has(eventKind)) return cur;
      cur = cur.parentNode || null;
    }
    return null;
  }

  function onPointerDown(e) {
    const t = e.target;
    dialogPointerTarget = t || null;
    const bound = findBoundElement(t, 'activate');
    if (!bound) {
      press = null;
      return;
    }
    const b = elBindings.get(bound)?.byEvent.get('activate');
    press = b && active && visible && !hasPendingModel && !committing
      ? { target: bound, rev: renderRev, intentJSON: JSON.stringify(b.intent) }
      : false;
  }

  function onPointerCancel() {
    press = null;
    dialogPointerTarget = null;
  }

  function onKeyDown(e) {
    const t = e.target;
    if (!t) return;
    if (t.tagName === 'INPUT' && e.key === 'Enter') {
      if (elBindings.get(t)?.byEvent.has('submit')) {
        e.preventDefault?.();
        const val = t.type === 'range' ? Number(t.value) : String(t.value);
        dispatchFromElement(t, 'submit', val);
      }
      return;
    }
    if (e.key !== ' ' && e.key !== 'Enter') return;
    const bound = findBoundElement(t, 'activate');
    if (!bound) return;
    if (bound.tagName === 'TH' || bound.tagName === 'TR') {
      e.preventDefault?.();
      dispatchFromElement(bound, 'activate');
      return;
    }
    const b = elBindings.get(bound)?.byEvent.get('activate');
    press = b && active && visible && !hasPendingModel && !committing
      ? { target: bound, rev: renderRev, intentJSON: JSON.stringify(b.intent) }
      : false;
  }

  function onClick(e) {
    const started = press;
    press = null;
    const dlgStarted = dialogPointerTarget;
    dialogPointerTarget = null;
    const t = e.target;
    if (!active || !visible || !t) return;

    const summaryEl = typeof t.closest === 'function' ? t.closest('summary') : (t.tagName === 'SUMMARY' ? t : null);
    if (summaryEl?.parentNode && elToEntry.get(summaryEl.parentNode)?.node?.kind === 'disclosure') {
      const detEl = summaryEl.parentNode;
      const rec = elBindings.get(detEl);
      if (rec && (rec.byEvent.has('activate') || rec.byEvent.has('change'))) {
        e.preventDefault?.();
        if (hasPendingModel || committing) return;
        const evKind = rec.byEvent.has('activate') ? 'activate' : 'change';
        dispatchFromElement(detEl, evKind, !Boolean(elToEntry.get(detEl).node.open));
        return;
      }
    }
    if (hasPendingModel || committing) return;

    const tEntry = elToEntry.get(t);
    if (tEntry?.node?.kind === 'dialog') {
      if (tEntry.node.modal !== false && (dlgStarted === null || dlgStarted === t)) {
        dispatchFromElement(t, 'dismiss');
      }
      return;
    }

    const bound = findBoundElement(t, 'activate');
    if (!bound) return;
    const tag = bound.tagName;
    if (tag === 'INPUT' || tag === 'SELECT' || tag === 'FORM' || tag === 'DIALOG' || tag === 'DETAILS') return;
    if (started !== null && (!started || started.target !== bound || started.rev !== renderRev)) return;
    if (inertLinks.has(bound)) {
      e.preventDefault?.();
      return;
    }
    if (tag === 'A' && bound.getAttribute('target') !== '_blank' &&
        !e.metaKey && !e.ctrlKey && !e.shiftKey && !e.altKey && (e.button === undefined || e.button === 0)) {
      e.preventDefault?.();
    }
    dispatchFromElement(bound, 'activate');
  }

  function onInput(e) {
    const t = e.target;
    if (!t || !elBindings.get(t)?.byEvent.has('input')) return;
    const val = t.type === 'range' ? Number(t.value) : String(t.value);
    dispatchFromElement(t, 'input', val);
  }

  function onChange(e) {
    const t = e.target;
    if (!t || !elBindings.get(t)?.byEvent.has('change')) return;
    const val = t.type === 'checkbox' ? Boolean(t.checked)
      : (t.type === 'range' ? Number(t.value) : String(t.value));
    dispatchFromElement(t, 'change', val);
  }

  function onSubmit(e) {
    const formEl = findBoundElement(e.target, 'submit');
    if (!formEl || formEl.tagName !== 'FORM') return;
    e.preventDefault?.();
    dispatchFromElement(formEl, 'submit');
  }

  const rootListeners = [
    ['pointerdown', onPointerDown],
    ['pointercancel', onPointerCancel],
    ['keydown', onKeyDown],
    ['click', onClick],
    ['input', onInput],
    ['change', onChange],
    ['submit', onSubmit],
  ];

  function applySafeLinkAttrs(elNode, node) {
    const route = pickProp(node, 'route', 'route');
    const params = pickProp(node, 'params', 'params');
    const external = Boolean(pickProp(node, 'external', 'external'));

    syncClasses(elNode, node.classes);
    syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
    syncAttr(elNode, 'title', pickProp(node, 'title', 'title'));
    syncAttr(elNode, 'aria-current', pickProp(node, 'current', 'aria-current') ? 'page' : undefined);
    syncAttr(elNode, 'target', external ? '_blank' : undefined);
    syncAttr(elNode, 'rel', external ? 'noopener noreferrer' : undefined);

    let resolved;
    let routeErr = null;
    if (typeof route !== 'string' || !ROUTE_RE.test(route)) {
      routeErr = new Error(`Fari host: invalid link route ${String(route)}`);
    } else if (typeof opts.resolveRoute !== 'function') {
      routeErr = new Error(`Fari host: missing resolveRoute for route ${route}`);
    } else {
      try { resolved = opts.resolveRoute(route, params); } catch (err) { routeErr = err; }
    }
    if (!routeErr && !isSafeRouteUrl(resolved)) {
      routeErr = new Error(`Fari host: unsafe resolved URL for route ${route}`);
    }
    if (routeErr) {
      inertLinks.add(elNode);
      syncAttr(elNode, 'href', undefined);
      syncAttr(elNode, 'aria-disabled', 'true');
      reportError(routeErr, 'route');
    } else {
      inertLinks.delete(elNode);
      syncAttr(elNode, 'aria-disabled', undefined);
      syncAttr(elNode, 'href', resolved);
    }
  }

  function reconcileSlotMount(slotEl, node) {
    const slotName = pickProp(node, 'slotName', 'data-fari-slot-name') ?? node.name;
    if (typeof slotName !== 'string' || !SLOT_NAME_RE.test(slotName)) {
      throw new Error(`Fari host: invalid slot name ${String(slotName)}`);
    }
    const slotParam = pickProp(node, 'slotParam', 'data-fari-slot-param') ?? node.param;
    syncAttr(slotEl, 'data-fari-slot-port', slotName);
    syncAttr(slotEl, 'data-fari-slot-param', slotParam);

    const adapter = opts.slots && own(opts.slots, slotName) ? opts.slots[slotName] : undefined;
    const prev = activeSlots.get(slotEl);
    if (!adapter) {
      if (prev) cleanupSlotEl(slotEl);
      return;
    }

    const ctx = { name: slotName, param: slotParam, key: node.key, signal: controller.signal, node };
    if (prev && prev.name === slotName && prev.adapter === adapter) {
      if (prev.param === slotParam) return;
      const updateSlot = prev.handle && typeof prev.handle.update === 'function'
        ? () => prev.handle.update(ctx)
        : (typeof adapter === 'object' && adapter !== null && typeof adapter.update === 'function'
          ? () => adapter.update(ctx)
          : null);
      if (updateSlot) {
        try {
          updateSlot();
          prev.param = slotParam;
          return;
        } catch (err) {
          cleanupSlotEl(slotEl);
          reportError(err, 'slot');
          return;
        }
      }
      cleanupSlotEl(slotEl);
    } else if (prev) {
      cleanupSlotEl(slotEl);
    }

    // Mount slot isolated so slot k throwing never breaks slots 0..k-1 or k+1..n.
    let res = null;
    try {
      if (typeof adapter === 'function') {
        res = adapter(slotEl, ctx);
      } else if (typeof adapter === 'object' && adapter !== null && typeof adapter.mount === 'function') {
        res = adapter.mount(slotEl, ctx);
      } else if (isPlainObject(adapter) && adapter.module) {
        const childOpts = {
          ...adapter,
          onError: adapter.onError || ((err, ph) => reportError(err, ph === 'slot' ? 'slot' : ph)),
        };
        delete childOpts.module;
        res = mountSurface(slotEl, adapter.module, childOpts);
      } else {
        throw new Error(`Fari host: invalid slot adapter for ${slotName}`);
      }
    } catch (err) {
      try {
        if (typeof res === 'function') res();
        else if (res && typeof res.detach === 'function') res.detach();
      } catch (_) {}
      try { slotEl.replaceChildren(); } catch (_) {}
      activeSlots.delete(slotEl);
      reportError(err, 'slot');
      return;
    }

    const cleanup = typeof res === 'function' ? res : null;
    const handle = !cleanup && res && typeof res === 'object' ? res : null;
    activeSlots.set(slotEl, { name: slotName, param: slotParam, adapter, cleanup, handle });
  }

  function reconcileDialogState(dlgEl, node, dialogTracker) {
    const wantOpen = Boolean(pickProp(node, 'open', 'open'));
    const wantModal = pickProp(node, 'modal', 'modal') !== false;
    let rec = openDialogs.get(dlgEl);
    if (!rec) {
      rec = { open: false, prevFocus: null, modal: wantModal, closingProgrammatically: false };
      openDialogs.set(dlgEl, rec);
      addDirectListener(dlgEl, 'cancel', ev => {
        ev.preventDefault?.();
        dispatchFromElement(dlgEl, 'dismiss');
      });
      addDirectListener(dlgEl, 'close', () => {
        if (rec.closingProgrammatically) return;
        const wasOpen = rec.open;
        const prev = rec.prevFocus;
        rec.open = false;
        rec.prevFocus = null;
        restoreDialogFocus(prev);
        if (wasOpen) dispatchFromElement(dlgEl, 'dismiss');
      });
    }

    if (wantOpen && !rec.open) {
      const prev = doc?.activeElement || null;
      rec.prevFocus = prev && prev !== dlgEl ? prev : null;
      rec.open = true;
      rec.modal = wantModal;
      dialogTracker.opened = true;
      try {
        if (wantModal && typeof dlgEl.showModal === 'function') {
          if (!dlgEl.open) dlgEl.showModal();
        } else if (!wantModal && typeof dlgEl.show === 'function') {
          if (!dlgEl.open) dlgEl.show();
        } else {
          dlgEl.open = true;
          syncAttr(dlgEl, 'open', true);
        }
      } catch (_) {
        dlgEl.open = true;
        syncAttr(dlgEl, 'open', true);
      }
    } else if (!wantOpen && rec.open) {
      rec.open = false;
      rec.closingProgrammatically = true;
      try {
        if (typeof dlgEl.close === 'function') {
          if (dlgEl.open) dlgEl.close();
        } else {
          dlgEl.open = false;
          syncAttr(dlgEl, 'open', undefined);
        }
      } finally {
        rec.closingProgrammatically = false;
      }
      const prev = rec.prevFocus;
      rec.prevFocus = null;
      restoreDialogFocus(prev);
    }
  }

  function reconcileDisclosure(detEl, node, frame, nextBindings, dialogTracker, entryChildren) {
    const wantOpen = Boolean(pickProp(node, 'open', 'open'));
    let dState = disclosureState.get(detEl);
    if (!dState) {
      dState = { expectedOpen: wantOpen };
      disclosureState.set(detEl, dState);
      addDirectListener(detEl, 'toggle', () => {
        const curOpen = Boolean(detEl.open);
        if (curOpen === dState.expectedOpen) return;
        const rec = elBindings.get(detEl);
        const evKind = rec?.byEvent.has('activate') ? 'activate' : 'change';
        dispatchFromElement(detEl, evKind, curOpen);
      });
    }
    dState.expectedOpen = wantOpen;
    if (Boolean(detEl.open) !== wantOpen) {
      detEl.open = wantOpen;
      syncAttr(detEl, 'open', wantOpen ? true : undefined);
    }

    const summaryText = pickProp(node, 'summary', 'summary') ?? '';
    let summaryEl = detEl.firstChild && detEl.firstChild.tagName === 'SUMMARY' ? detEl.firstChild : null;
    if (!summaryEl) {
      summaryEl = doc.createElement('summary');
      detEl.insertBefore(summaryEl, detEl.firstChild || null);
    }
    syncTextChild(summaryEl, summaryText, doc);
    return reconcileChildList(detEl, entryChildren || [], node.children || [], frame, nextBindings, false, dialogTracker, 1);
  }

  function applyElementProps(elNode, node, frame, nextBindings, inSvg, dialogTracker, prevEntry) {
    const kind = node.kind;
    if (kind === 'svg' || svgChildTag(kind, inSvg)) {
      applySvgAttrs(elNode, node, doc);
      if (svgChildTag(kind, inSvg) === 'text') return [];
      return reconcileChildList(elNode, prevEntry?.children || [], node.children || [], frame, nextBindings, true, dialogTracker, 0);
    }

    syncClasses(elNode, node.classes);
    const hasKids = Array.isArray(node.children) && node.children.length > 0;

    switch (kind) {
      case 'group':
        syncAttr(elNode, 'role', 'group');
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        syncAttr(elNode, 'title', pickProp(node, 'title', 'title'));
        break;
      case 'progress':
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        syncAttr(elNode, 'max', pickProp(node, 'max', 'max'));
        syncAttr(elNode, 'value', pickProp(node, 'value', 'value'));
        return [];
      case 'button': {
        syncAttr(elNode, 'type', 'button');
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        syncAttr(elNode, 'title', pickProp(node, 'title', 'title'));
        const pressed = pickProp(node, 'pressed', 'aria-pressed');
        const expanded = pickProp(node, 'expanded', 'aria-expanded');
        syncAttr(elNode, 'aria-pressed', pressed === undefined ? undefined : String(Boolean(pressed)));
        syncAttr(elNode, 'aria-expanded', expanded === undefined ? undefined : String(Boolean(expanded)));
        const disabled = Boolean(node.disabled);
        elNode.disabled = disabled;
        syncAttr(elNode, 'disabled', disabled ? true : undefined);
        if (!hasKids) {
          syncTextChild(elNode, node.text ?? '', doc);
          return [];
        }
        break;
      }
      case 'image':
        syncAttr(elNode, 'role', 'img');
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        syncAttr(elNode, 'title', pickProp(node, 'title', 'title'));
        return [];
      case 'text':
      case 'heading':
      case 'pre':
      case 'code':
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        if (!hasKids) {
          syncTextChild(elNode, node.text ?? node.value ?? '', doc);
          return [];
        }
        break;
      case 'landmark': {
        const role = pickProp(node, 'role', 'role');
        if (role === 'region' || role === 'search') syncAttr(elNode, 'role', role);
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        break;
      }
      case 'status': {
        const live = pickProp(node, 'live', 'aria-live') ?? 'polite';
        if (!LIVE_MODES.has(live)) throw new Error(`Fari host: invalid status live mode ${String(live)}`);
        syncAttr(elNode, 'role', 'status');
        syncAttr(elNode, 'aria-live', live);
        const atomic = pickProp(node, 'atomic', 'aria-atomic');
        syncAttr(elNode, 'aria-atomic', atomic === undefined ? undefined : String(Boolean(atomic)));
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        if (!hasKids) {
          syncTextChild(elNode, node.text ?? node.value ?? '', doc);
          return [];
        }
        break;
      }
      case 'disclosure':
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        return reconcileDisclosure(elNode, node, frame, nextBindings, dialogTracker, prevEntry?.children);
      case 'link':
        applySafeLinkAttrs(elNode, node);
        if (!hasKids) {
          syncTextChild(elNode, node.text ?? '', doc);
          return [];
        }
        break;
      case 'form':
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        break;
      case 'label':
        syncAttr(elNode, 'for', pickProp(node, 'forKey', 'for') ?? node.for_key);
        if (!hasKids) {
          syncTextChild(elNode, node.text ?? node.value ?? '', doc);
          return [];
        }
        break;
      case 'input': {
        const ik = pickProp(node, 'inputKind', 'type') ?? node.type ?? 'text';
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        syncAttr(elNode, 'placeholder', pickProp(node, 'placeholder', 'placeholder'));
        // Set min/max/step BEFORE assigning value so range inputs never clamp prematurely.
        syncAttr(elNode, 'min', pickProp(node, 'min', 'min'));
        syncAttr(elNode, 'max', pickProp(node, 'max', 'max'));
        syncAttr(elNode, 'step', pickProp(node, 'step', 'step'));
        const idVal = pickProp(node, 'id', 'id');
        if (idVal !== undefined) syncAttr(elNode, 'id', idVal);
        const disabled = Boolean(node.disabled);
        elNode.disabled = disabled;
        syncAttr(elNode, 'disabled', disabled ? true : undefined);

        const nextVal = node.value === undefined || node.value === null ? '' : String(node.value);
        if (elNode.value !== nextVal) {
          const isFocused = doc && doc.activeElement === elNode && (ik === 'text' || ik === 'search');
          let selStart = null;
          let selEnd = null;
          let selDir = 'none';
          if (isFocused) {
            try {
              selStart = elNode.selectionStart;
              selEnd = elNode.selectionEnd;
              selDir = elNode.selectionDirection || 'none';
            } catch (_) {}
          }
          elNode.value = nextVal;
          syncAttr(elNode, 'value', nextVal);
          if (isFocused && typeof selStart === 'number' && typeof elNode.setSelectionRange === 'function') {
            try {
              const s = Math.min(selStart, nextVal.length);
              const e = Math.min(typeof selEnd === 'number' ? selEnd : s, nextVal.length);
              elNode.setSelectionRange(s, e, selDir);
            } catch (_) {}
          }
        }
        return [];
      }
      case 'select': {
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        const idVal = pickProp(node, 'id', 'id');
        if (idVal !== undefined) syncAttr(elNode, 'id', idVal);
        const disabled = Boolean(node.disabled);
        elNode.disabled = disabled;
        syncAttr(elNode, 'disabled', disabled ? true : undefined);
        reconcileSelectOptions(elNode, node.options, doc);
        const nextVal = node.value === undefined || node.value === null ? '' : String(node.value);
        if (elNode.value !== nextVal) elNode.value = nextVal;
        return [];
      }
      case 'checkbox': {
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        const idVal = pickProp(node, 'id', 'id');
        if (idVal !== undefined) syncAttr(elNode, 'id', idVal);
        const disabled = Boolean(node.disabled);
        elNode.disabled = disabled;
        syncAttr(elNode, 'disabled', disabled ? true : undefined);
        const nextChecked = Boolean(node.checked);
        if (elNode.checked !== nextChecked) {
          elNode.checked = nextChecked;
          syncAttr(elNode, 'checked', nextChecked ? true : undefined);
        }
        return [];
      }
      case 'table':
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        break;
      case 'thead':
      case 'tbody':
        break;
      case 'tr':
        if (resolveBindingList(node, frame)) {
          if (elNode.tabIndex !== 0) elNode.tabIndex = 0;
        } else if (elNode.hasAttribute?.('tabindex')) {
          elNode.removeAttribute('tabindex');
        }
        break;
      case 'th': {
        const scope = pickProp(node, 'scope', 'scope') ?? 'col';
        if (!SCOPE_MODES.has(scope)) throw new Error(`Fari host: invalid th scope ${String(scope)}`);
        syncAttr(elNode, 'scope', scope);
        const sort = pickProp(node, 'sort', 'aria-sort');
        if (sort !== undefined) {
          if (!SORT_MODES.has(sort)) throw new Error(`Fari host: invalid th sort ${String(sort)}`);
          syncAttr(elNode, 'aria-sort', sort);
        } else {
          syncAttr(elNode, 'aria-sort', undefined);
        }
        if (resolveBindingList(node, frame)) {
          if (elNode.tabIndex !== 0) elNode.tabIndex = 0;
        } else if (elNode.hasAttribute?.('tabindex')) {
          elNode.removeAttribute('tabindex');
        }
        if (!hasKids) {
          syncTextChild(elNode, node.text ?? '', doc);
          return [];
        }
        break;
      }
      case 'td': {
        const colspan = pickProp(node, 'colspan', 'colspan');
        syncAttr(elNode, 'colspan', colspan && Number(colspan) > 1 ? Number(colspan) : undefined);
        if (!hasKids && node.text !== undefined) {
          syncTextChild(elNode, node.text, doc);
          return [];
        }
        break;
      }
      case 'dialog': {
        syncAttr(elNode, 'aria-label', pickProp(node, 'label', 'aria-label'));
        syncAttr(elNode, 'aria-modal', pickProp(node, 'modal', 'modal') !== false ? 'true' : undefined);
        const kids = reconcileChildList(elNode, prevEntry?.children || [], node.children || [], frame, nextBindings, false, dialogTracker, 0);
        reconcileDialogState(elNode, node, dialogTracker);
        return kids;
      }
      case 'slot':
        reconcileSlotMount(elNode, node);
        return [];
      default:
        throw new Error(`Fari host: unsupported node kind ${String(kind)}`);
    }

    return reconcileChildList(elNode, prevEntry?.children || [], node.children || [], frame, nextBindings, inSvg, dialogTracker, 0);
  }

  function reconcileChildList(parentEl, prevEntries, nextNodes, frame, nextBindings, inSvg, dialogTracker, domOffset = 0) {
    const byCompKey = new Map();
    for (const prev of prevEntries) byCompKey.set(prev.compKey, prev);

    const occCounts = new Map();
    const nextEntries = [];
    const nextRev = renderRev + 1;

    for (let i = 0; i < nextNodes.length; i++) {
      const node = nextNodes[i];
      const base = String(node.key ?? '');
      const occ = occCounts.get(base) ?? 0;
      occCounts.set(base, occ + 1);
      const compKey = `${base}#${occ}\0${compositeSubKey(node)}`;

      const prev = byCompKey.get(compKey) || null;
      if (prev) byCompKey.delete(compKey);

      const nodeEl = prev ? prev.el : createNodeElement(node, inSvg, doc);
      const children = applyElementProps(nodeEl, node, frame, nextBindings, inSvg, dialogTracker, prev);

      const bindingRec = resolveBindingList(node, frame);
      if (bindingRec && !node.disabled && !inertLinks.has(nodeEl)) {
        nextBindings.set(nodeEl, { ...bindingRec, rev: nextRev });
        syncAttr(nodeEl, 'data-fari-slot', bindingRec.attrValue);
        syncAttr(nodeEl, 'data-fari-rev', String(nextRev));
      } else {
        syncAttr(nodeEl, 'data-fari-slot', undefined);
        syncAttr(nodeEl, 'data-fari-rev', undefined);
      }

      const entry = { compKey, node, el: nodeEl, children };
      elToEntry.set(nodeEl, entry);
      nextEntries.push(entry);

      const at = parentEl.childNodes[domOffset + i] || null;
      if (at !== nodeEl) parentEl.insertBefore(nodeEl, at);
    }

    for (const dead of byCompKey.values()) {
      cleanupSubtree(dead);
      if (dead.el && dead.el.parentNode === parentEl) parentEl.removeChild(dead.el);
    }
    return nextEntries;
  }

  function commitFrame(frame) {
    if (!frame || !Array.isArray(frame.nodes) || typeof frame.bindingFor !== 'function') {
      throw new Error('Fari host: invalid render frame');
    }
    const focused = doc?.activeElement || null;
    const focusInfo = focused && typeof el.contains === 'function' && el.contains(focused)
      ? {
          el: focused,
          binding: elBindings.get(focused)?.byEvent.get('activate') || null,
          compKey: elToEntry.get(focused)?.compKey || null,
        }
      : null;

    const nextBindings = new Map();
    const dialogTracker = { opened: false };
    dialogFocusManaged = false;
    displayedEntries = reconcileChildList(el, displayedEntries, frame.nodes, frame, nextBindings, false, dialogTracker, 0);
    elBindings = nextBindings;
    renderRev++;

    if (press && press.target) {
      const nextActivate = nextBindings.get(press.target)?.byEvent.get('activate');
      if (!nextActivate || press.intentJSON !== JSON.stringify(nextActivate.intent)) press = false;
      else press.rev = renderRev;
    }

    if (!dialogTracker.opened && !dialogFocusManaged && focusInfo) {
      if (typeof el.contains === 'function' && el.contains(focusInfo.el)) {
        if (doc.activeElement !== focusInfo.el && typeof focusInfo.el.focus === 'function') {
          try { focusInfo.el.focus({ preventScroll: true }); } catch (_) {}
        }
      } else {
        const boundEls = Array.from(nextBindings.keys());
        let dest = focusInfo.binding
          ? (boundEls.find(bEl => nextBindings.get(bEl).byEvent.get('activate')?.key === focusInfo.binding.key) || null)
          : null;
        if (!dest && focusInfo.compKey) {
          dest = Array.from(elToEntry.entries()).find(([, en]) => en.compKey === focusInfo.compKey)?.[0] || null;
        }
        if (!dest && focusInfo.binding && boundEls.length > 0) {
          dest = boundEls[Math.min(focusInfo.binding.slot, boundEls.length - 1)] || null;
        }
        if (!dest) dest = opts.focusFallback || null;
        if (dest && dest !== doc?.activeElement && typeof dest.focus === 'function') {
          try { dest.focus({ preventScroll: true }); } catch (_) {}
        }
      }
    }
  }

  function modelSig(v) {
    try {
      return JSON.stringify(v, (_, x) => (typeof x === 'bigint' ? x.toString() : x));
    } catch (_) {
      return null;
    }
  }

  function commitPendingModel() {
    const model = pendingModel;
    pendingModel = undefined;
    hasPendingModel = false;
    committing = true;
    try {
      const frame = mod.render(model);
      validateFrame(frame);
      commitFrame(frame);
      currentModel = model;
      currentSignature = modelSig(model);
      hasModel = true;
      return active;
    } catch (err) {
      failClosed(err, 'render');
      return false;
    } finally {
      committing = false;
    }
  }

  function scheduleRender() {
    if (!active || !visible || !hasPendingModel || scheduled) return;
    if (!rafFn) {
      commitPendingModel();
      return;
    }
    const ticket = scheduled = {};
    ticket.id = rafFn(() => {
      if (!active || !visible || ticket !== scheduled) return;
      scheduled = null;
      commitPendingModel();
    });
  }

  function flush() {
    if (!active || !visible || !hasPendingModel) return false;
    cancelScheduled();
    return commitPendingModel();
  }

  function stageModel(next, immediate = false, force = false) {
    if (!active) return false;
    let prepared = next;
    if (typeof mod.validateModel === 'function') {
      try {
        prepared = mod.validateModel(next);
      } catch (err) {
        failClosed(err, 'render');
        return false;
      }
    }
    const sig = modelSig(prepared);
    if (!force && hasModel && sig !== null && sig === currentSignature) {
      cancelScheduled();
      pendingModel = undefined;
      hasPendingModel = false;
      return true;
    }
    pendingModel = prepared;
    hasPendingModel = true;
    if (immediate || opts.immediate) return flush();
    scheduleRender();
    return active;
  }

  // Preflight initial read/model + render BEFORE mutating host element.
  let initialFrame = null;
  let initialModel = undefined;
  let hasInitialModel = false;
  let initialStateVal = opts.store ? opts.store.getSnapshot() : validateStateSafe(opts.initialState);

  if (typeof opts.read === 'function' || typeof opts.init === 'function') {
    const raw = typeof opts.read === 'function' ? opts.read() : opts.init();
    const parsed = normalizeReadResult(raw);
    if (parsed.state !== undefined) initialStateVal = validateStateSafe(parsed.state);
    switchScopeIfNeeded(resolveNextScope(parsed.scope));
    if (parsed.model !== undefined) {
      initialModel = parsed.model;
      hasInitialModel = true;
      initialFrame = mod.render(initialModel);
      validateFrame(initialFrame);
    }
  } else if (own(opts, 'initialModel') && opts.initialModel !== undefined) {
    initialModel = opts.initialModel;
    hasInitialModel = true;
    initialFrame = mod.render(initialModel);
    validateFrame(initialFrame);
  }

  currentState = initialStateVal;
  el.replaceChildren();
  for (const [type, fn] of rootListeners) el.addEventListener(type, fn);

  if (opts.store && typeof opts.store.subscribe === 'function') {
    storeUnsub = opts.store.subscribe(nextSt => {
      if (!active) return;
      currentState = nextSt;
      if (typeof opts.read === 'function') refresh();
    });
  }

  if (hasInitialModel && initialFrame) {
    committing = true;
    try {
      commitFrame(initialFrame);
      currentModel = initialModel;
      currentSignature = modelSig(initialModel);
      hasModel = true;
    } catch (err) {
      committing = false;
      teardown(true);
      throw err;
    }
    committing = false;
  }

  function refresh() {
    if (!active) return false;
    try {
      if (typeof opts.read === 'function') {
        const parsed = normalizeReadResult(opts.read());
        let nextState = currentState;
        if (parsed.state !== undefined) nextState = validateStateSafe(parsed.state);
        switchScopeIfNeeded(resolveNextScope(parsed.scope));
        currentState = nextState;
        if (parsed.model !== undefined) return stageModel(parsed.model, Boolean(opts.immediate));
        return true;
      }
      if (hasPendingModel) return flush();
      if (hasModel) return stageModel(currentModel, Boolean(opts.immediate), true);
      return true;
    } catch (err) {
      reportError(err, 'read');
      return false;
    }
  }

  function setVisible(v) {
    if (!active) return;
    visible = Boolean(v);
    if (visible) scheduleRender();
    else {
      if (press) press = false;
      cancelScheduled();
    }
  }

  return Object.freeze({
    refresh,
    setModel: next => stageModel(next, false),
    stage: next => stageModel(next, false),
    dispatch: intent => internalDispatch(intent),
    setVisible,
    flush,
    detach: () => { if (active) teardown(true); },
    state: () => (opts.store ? opts.store.getSnapshot() : currentState),
    isMounted: () => active,
  });
}

function normalizeEffects(effects, defaultPolicy, mod) {
  if (!effects) return Object.create(null);
  if (!isPlainObject(effects)) throw new Error('Fari application: invalid effects map');
  const allowedTags = mod.IntentTags && typeof mod.IntentTags === 'object' ? mod.IntentTags : null;
  const out = Object.create(null);
  for (const key of Reflect.ownKeys(effects)) {
    if (typeof key !== 'string') continue;
    if (allowedTags && !own(allowedTags, key)) {
      throw new Error(`Fari application: unknown effect handler ${key}`);
    }
    const entry = effects[key];
    if (typeof entry === 'function') {
      const pol = isPlainObject(defaultPolicy) ? (defaultPolicy[key] || 'latest') : (defaultPolicy || 'latest');
      out[key] = { run: entry, policy: pol === 'once' ? 'once' : 'latest' };
    } else if (isPlainObject(entry) && typeof entry.run === 'function') {
      const pol = entry.policy || (isPlainObject(defaultPolicy) ? defaultPolicy[key] : defaultPolicy) || 'latest';
      out[key] = { run: entry.run, policy: pol === 'once' ? 'once' : 'latest' };
    } else {
      throw new Error(`Fari application: invalid effect handler for ${key}`);
    }
  }
  return out;
}

/**
 * Mount a Fari 4 application wrapper over `mountSurface` with scope isolation,
 * per-scope `AbortController`, monotonic `effectSeq`, and `'once'` vs `'latest'`
 * effect pump semantics.
 */
export function mountApplication(el, specOrMod, maybeOpts) {
  const hasThreeArgs = maybeOpts !== undefined || (specOrMod && typeof specOrMod.render === 'function');
  const mod = hasThreeArgs ? specOrMod : (specOrMod?.module || specOrMod?.mod || specOrMod?.surface);
  const spec = hasThreeArgs ? (maybeOpts || {}) : (specOrMod || {});

  validateHostElement(el);
  validateModule(mod);
  if (typeof spec.read !== 'function' || typeof spec.commit !== 'function') {
    throw new Error('Fari application: read() and commit() are required');
  }

  const machine = getMachineOps(mod);
  const validateIntent = validateObjectWith(mod.validateIntent, mod.decodeIntent, 'intent');
  const handlers = normalizeEffects(spec.effects, spec.effectPolicy, mod);

  let active = true;
  let observedScope;
  let stagedScope;
  let scopeSeq = 0;
  let effectSeq = 0;
  let running = false;
  let controller = makeAbortController(spec.AbortController);
  let onceQueue = [];
  let pendingLatest = null;
  let failedLatest = null;
  let surface = null;

  const reportError = (err, phase) => {
    if (typeof spec.onError === 'function') {
      try { spec.onError(err, phase); } catch (_) {}
    }
  };

  function changeScope(nextScope) {
    if (nextScope === observedScope) return false;
    observedScope = nextScope;
    stagedScope = undefined;
    scopeSeq++;
    onceQueue = [];
    pendingLatest = null;
    failedLatest = null;
    controller.abort();
    controller = makeAbortController(spec.AbortController);
    return true;
  }

  function readAndValidate() {
    const data = spec.read();
    if (!data || typeof data.scope !== 'string') {
      throw new Error('Fari application: read() must return an object with string scope');
    }
    let validatedState = data.state;
    if (machine && typeof machine.validateState === 'function') {
      validatedState = machine.validateState(data.state);
    }
    changeScope(data.scope);
    return validatedState === data.state ? data : { ...data, state: validatedState };
  }

  function checkJobCurrent(job) {
    if (!active || job.signal.aborted || job.scopeSeq !== scopeSeq || observedScope !== job.scope) {
      return 'stale';
    }
    try {
      const data = spec.read();
      if (!data || typeof data.scope !== 'string') throw new Error('Fari application: invalid scope');
      if (machine && machine.hasValidator) {
        machine.validateState(data.state);
      }
      changeScope(data.scope);
      return (active && !job.signal.aborted && job.scopeSeq === scopeSeq && observedScope === job.scope) ? 'ok' : 'stale';
    } catch (err) {
      reportError(err, 'read');
      return 'read_error';
    }
  }

  async function runEffectJob(job) {
    const seq = ++effectSeq;
    running = true;
    try {
      if (checkJobCurrent(job) !== 'ok') return;
      await job.handler(job.state, job.intent, { signal: job.signal, scope: job.scope, seq });
      if (job.policy === 'latest' && failedLatest && failedLatest.intent === job.intent) {
        failedLatest = null;
      }
    } catch (err) {
      if (job.policy === 'latest' && active && !job.signal.aborted && job.scopeSeq === scopeSeq && observedScope === job.scope) {
        failedLatest = job;
      }
      if (active && !job.signal.aborted && job.scopeSeq === scopeSeq && observedScope === job.scope) {
        reportError(err, 'effect');
      }
    } finally {
      running = false;
      if (active) pump();
    }
  }

  function pump() {
    while (active && !running) {
      const isOnce = onceQueue.length > 0;
      const job = isOnce ? onceQueue[0] : pendingLatest;
      if (!job) return;
      const status = checkJobCurrent(job);
      if (status === 'read_error') {
        if (isOnce) onceQueue.shift();
        return;
      }
      if (isOnce) onceQueue.shift();
      else pendingLatest = null;
      if (status === 'stale') continue;
      void runEffectJob(job);
      return;
    }
  }

  function stageData(data, retryEffects = true) {
    if (!surface || !surface.isMounted()) return false;
    if (!surface.setModel(data.model)) return false;
    stagedScope = data.scope;
    if (retryEffects) {
      if (!pendingLatest && failedLatest && failedLatest.scopeSeq === scopeSeq && failedLatest.scope === observedScope) {
        pendingLatest = failedLatest;
        failedLatest = null;
      }
      pump();
    }
    return true;
  }

  function refresh(retryArg = true) {
    if (!active) return false;
    const retry = isPlainObject(retryArg) ? retryArg.retry !== false : retryArg !== false;
    try {
      return stageData(readAndValidate(), retry);
    } catch (err) {
      reportError(err, 'read');
      return false;
    }
  }

  function handleIntent(action, ctx) {
    if (!active) return null;
    let committedState = null;
    let dataScope;
    let validAction = action;
    try {
      const data = readAndValidate();
      if (data.scope !== stagedScope) {
        stageData(data, true);
        return data.state ?? null;
      }
      dataScope = data.scope;
      validAction = validateIntent ? validateIntent(action) : action;
      committedState = machine ? machine.update(data.state, validAction) : null;
      spec.commit(committedState, validAction, ctx);
      if (!active) return committedState;
    } catch (err) {
      reportError(err, 'commit');
      return committedState;
    }

    const handlerDef = handlers[validAction?.tag];
    let queuedJob = null;
    if (handlerDef && observedScope === dataScope && !controller.signal.aborted) {
      queuedJob = {
        handler: handlerDef.run,
        policy: handlerDef.policy,
        state: committedState,
        intent: cloneIntent(validAction),
        scope: dataScope,
        scopeSeq,
        signal: controller.signal,
      };
      if (handlerDef.policy === 'once') onceQueue.push(queuedJob);
      else {
        failedLatest = null;
        pendingLatest = queuedJob;
      }
    }

    try {
      const post = readAndValidate();
      if (post.scope === dataScope) stageData(post, false);
    } catch (err) {
      reportError(err, 'read');
    }

    if (queuedJob && active && observedScope === dataScope && !controller.signal.aborted) pump();
    return committedState;
  }

  // Preflight initial read + render BEFORE mutating host element.
  const initial = readAndValidate();
  surface = mountSurface(el, mod, {
    ...spec,
    read: undefined,
    init: undefined,
    initialModel: initial.model,
    initialState: initial.state,
    scope: () => observedScope,
    onIntent: (intent, ctx) => { handleIntent(intent, ctx); },
    commit: undefined,
    onError: (err, phase) => {
      if (phase === 'render') {
        active = false;
        onceQueue = [];
        pendingLatest = null;
        failedLatest = null;
        try { controller.abort(); } catch (_) {}
      }
      reportError(err, phase);
    },
  });
  stagedScope = initial.scope;

  return Object.freeze({
    refresh,
    setModel: next => (surface ? surface.setModel(next) : false),
    stage: next => (surface ? surface.setModel(next) : false),
    dispatch: intent => handleIntent(intent, {
      key: '$dispatch', slot: -1, event: 'dispatch', rev: 0, revision: 0,
    }),
    setVisible: v => { if (active && surface) surface.setVisible(v); },
    flush: () => (active && surface ? surface.flush() : false),
    detach: () => {
      if (!active) return;
      active = false;
      onceQueue = [];
      pendingLatest = null;
      failedLatest = null;
      try { controller.abort(); } catch (_) {}
      surface?.detach();
    },
    state: () => (surface ? surface.state() : null),
    isMounted: () => active && Boolean(surface?.isMounted()),
  });
}
