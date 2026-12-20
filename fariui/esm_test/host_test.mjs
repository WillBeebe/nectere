// Pure ESM verification suite for fariui/esm/host.mjs.
// Runs under both gjs (using the built-in faithful DOM mock when global
// document is absent) and headless Chromium/Chrome (using the real Blink DOM).

import { mountSurface, mountApplication, isSafeRouteUrl } from '../esm/host.mjs';
import * as kpiStrip from '../esm/kpi_strip.mjs';
import * as layoutToggle from '../esm/layout_toggle.mjs';
import * as exampleCard from '../esm/example_card.mjs';

const SVG_NS = 'http://www.w3.org/2000/svg';

function assert(cond, msg) {
  if (!cond) throw new Error(`Assertion failed: ${msg}`);
}

function assertThrows(fn, substr, msg) {
  let caught = null;
  try {
    fn();
  } catch (err) {
    caught = err;
  }
  assert(caught !== null, `${msg}: expected throw`);
  if (substr) {
    assert(String(caught.message || caught).includes(substr), `${msg}: expected "${substr}" in "${caught.message || caught}"`);
  }
  return caught;
}

function createMockDOMEnv() {
  const ticks = new Map();
  let nextTickId = 0;

  class MockText {
    constructor(value, ownerDocument) {
      this.nodeType = 3;
      this.nodeValue = String(value ?? '');
      this.parentNode = null;
      this.ownerDocument = ownerDocument;
    }
    get textContent() { return this.nodeValue; }
    set textContent(v) { this.nodeValue = String(v ?? ''); }
  }

  class MockElement {
    constructor(tagName, namespaceURI, ownerDocument) {
      this.nodeType = 1;
      this.tagName = namespaceURI === SVG_NS ? tagName : tagName.toUpperCase();
      this.namespaceURI = namespaceURI;
      this.ownerDocument = ownerDocument;
      this.parentNode = null;
      this.childNodes = [];
      this.attrs = new Map();
      this.listeners = new Map();
      this.disabled = false;
      this.tabIndex = -1;
      this.value = '';
      this.checked = false;
      this.open = false;
      this.selectionStart = 0;
      this.selectionEnd = 0;
      this.selectionDirection = 'none';
      this.showModalCalls = 0;
      this.showCalls = 0;
      this.closeCalls = 0;
      this._setInnerHtmlCalled = 0;
    }
    get innerHTML() { return ''; }
    set innerHTML(_v) { this._setInnerHtmlCalled++; throw new Error('innerHTML forbidden in host tests'); }
    get children() { return this.childNodes.filter(n => n.nodeType === 1); }
    get firstChild() { return this.childNodes[0] || null; }
    get isConnected() {
      let cur = this;
      while (cur) {
        if (cur === this.ownerDocument.body || cur === this.ownerDocument.documentElement) return true;
        cur = cur.parentNode;
      }
      return false;
    }
    get textContent() {
      return this.childNodes.map(c => c.textContent).join('');
    }
    set textContent(v) {
      this.replaceChildren(new MockText(v, this.ownerDocument));
    }
    setAttribute(k, v) {
      this.attrs.set(String(k), String(v));
      if (k === 'disabled') this.disabled = true;
    }
    getAttribute(k) {
      const v = this.attrs.get(String(k));
      return v === undefined ? null : v;
    }
    hasAttribute(k) {
      return this.attrs.has(String(k));
    }
    removeAttribute(k) {
      this.attrs.delete(String(k));
      if (k === 'disabled') this.disabled = false;
    }
    appendChild(child) {
      return this.insertBefore(child, null);
    }
    insertBefore(child, ref) {
      if (child.parentNode) child.parentNode.removeChild(child);
      child.parentNode = this;
      if (!ref) {
        this.childNodes.push(child);
      } else {
        const idx = this.childNodes.indexOf(ref);
        if (idx === -1) this.childNodes.push(child);
        else this.childNodes.splice(idx, 0, child);
      }
      return child;
    }
    removeChild(child) {
      const idx = this.childNodes.indexOf(child);
      if (idx === -1) throw new Error('removeChild: not a child');
      this.childNodes.splice(idx, 1);
      child.parentNode = null;
      return child;
    }
    replaceChildren(...nodes) {
      while (this.childNodes.length > 0) this.removeChild(this.childNodes[0]);
      for (const n of nodes) this.appendChild(n);
    }
    contains(other) {
      let cur = other;
      while (cur) {
        if (cur === this) return true;
        cur = cur.parentNode;
      }
      return false;
    }
    closest(selector) {
      const tag = selector.toLowerCase();
      let cur = this;
      while (cur && cur.nodeType === 1) {
        if (cur.tagName.toLowerCase() === tag) return cur;
        cur = cur.parentNode;
      }
      return null;
    }
    querySelectorAll(selector) {
      const tag = selector.toLowerCase();
      const out = [];
      const walk = node => {
        for (const c of node.children) {
          if (c.tagName.toLowerCase() === tag) out.push(c);
          walk(c);
        }
      };
      walk(this);
      return out;
    }
    querySelector(selector) {
      return this.querySelectorAll(selector)[0] || null;
    }
    addEventListener(type, fn) {
      if (!this.listeners.has(type)) this.listeners.set(type, []);
      this.listeners.get(type).push(fn);
    }
    removeEventListener(type, fn) {
      const list = this.listeners.get(type);
      if (!list) return;
      this.listeners.set(type, list.filter(f => f !== fn));
    }
    listenerCount(type) {
      if (type) return (this.listeners.get(type) || []).length;
      let total = 0;
      for (const arr of this.listeners.values()) total += arr.length;
      return total;
    }
    dispatchEvent(ev) {
      const bubbles = ev.bubbles !== undefined ? ev.bubbles : !['cancel', 'close', 'toggle'].includes(ev.type);
      const eventObj = {
        type: ev.type,
        target: this,
        currentTarget: this,
        key: ev.key,
        button: ev.button ?? 0,
        metaKey: Boolean(ev.metaKey),
        ctrlKey: Boolean(ev.ctrlKey),
        shiftKey: Boolean(ev.shiftKey),
        altKey: Boolean(ev.altKey),
        defaultPrevented: false,
        propagationStopped: false,
        preventDefault() { this.defaultPrevented = true; },
        stopPropagation() { this.propagationStopped = true; },
      };
      let cur = this;
      while (cur) {
        eventObj.currentTarget = cur;
        const fns = (cur.listeners?.get(ev.type) || []).slice();
        for (const fn of fns) fn(eventObj);
        if (!bubbles || eventObj.propagationStopped) break;
        cur = cur.parentNode;
      }
      return !eventObj.defaultPrevented;
    }
    click() {
      if (this.disabled) return;
      this.dispatchEvent({ type: 'click', bubbles: true });
    }
    focus() {
      this.ownerDocument.activeElement = this;
    }
    setSelectionRange(start, end, dir = 'none') {
      this.selectionStart = start;
      this.selectionEnd = end;
      this.selectionDirection = dir;
    }
    showModal() {
      this.showModalCalls++;
      this.open = true;
      this.setAttribute('open', '');
      const firstFocusable = this.querySelector('button') || this;
      this.ownerDocument.activeElement = firstFocusable;
    }
    show() {
      this.showCalls++;
      this.open = true;
      this.setAttribute('open', '');
    }
    close() {
      this.closeCalls++;
      this.open = false;
      this.removeAttribute('open');
    }
  }

  class MockAbortController {
    constructor() {
      const listeners = new Set();
      this.signal = {
        aborted: false,
        addEventListener(t, fn) { if (t === 'abort') listeners.add(fn); },
        removeEventListener(t, fn) { if (t === 'abort') listeners.delete(fn); },
      };
      this._listeners = listeners;
    }
    abort() {
      if (this.signal.aborted) return;
      this.signal.aborted = true;
      for (const fn of Array.from(this._listeners)) fn();
    }
  }

  const doc = {
    activeElement: null,
    documentElement: null,
    body: null,
    createElement(tag) {
      return new MockElement(tag, 'http://www.w3.org/1999/xhtml', doc);
    },
    createElementNS(ns, tag) {
      return new MockElement(tag, ns, doc);
    },
    createTextNode(v) {
      return new MockText(v, doc);
    },
  };
  doc.documentElement = new MockElement('html', 'http://www.w3.org/1999/xhtml', doc);
  doc.body = new MockElement('body', 'http://www.w3.org/1999/xhtml', doc);
  doc.documentElement.appendChild(doc.body);

  return {
    isBrowser: false,
    doc,
    AbortController: MockAbortController,
    raf(fn) {
      const id = ++nextTickId;
      ticks.set(id, fn);
      return id;
    },
    cancelRaf(id) {
      ticks.delete(id);
    },
    async flushRaf() {
      const batch = Array.from(ticks.values());
      ticks.clear();
      for (const fn of batch) fn();
    },
    async flushMicrotasks(n = 6) {
      for (let i = 0; i < n; i++) await Promise.resolve();
    },
    mountRoot() {
      const el = doc.createElement('div');
      doc.body.appendChild(el);
      return el;
    },
    cleanupRoot(el) {
      if (el.parentNode) el.parentNode.removeChild(el);
    },
  };
}

function createBrowserDOMEnv() {
  return {
    isBrowser: true,
    doc: document,
    AbortController: globalThis.AbortController,
    raf: globalThis.requestAnimationFrame.bind(globalThis),
    cancelRaf: globalThis.cancelAnimationFrame.bind(globalThis),
    async flushRaf() {
      await new Promise(resolve => globalThis.requestAnimationFrame(() => resolve()));
    },
    async flushMicrotasks(n = 6) {
      for (let i = 0; i < n; i++) await Promise.resolve();
    },
    mountRoot() {
      const el = document.createElement('div');
      document.body.appendChild(el);
      return el;
    },
    cleanupRoot(el) {
      if (el.parentNode) el.parentNode.removeChild(el);
    },
  };
}

function makeFrame(nodes, bindings) {
  return Object.freeze({
    nodes: Object.freeze(nodes),
    bindings: Object.freeze(bindings),
    bindingFor(slot) {
      return (typeof slot === 'number' && slot >= 0 && slot < bindings.length) ? bindings[slot] : undefined;
    },
  });
}

function makeV3Module({ renderFn, initialStateFn, updateFn, validateIntentFn, resolveBindingFn, intentTags }) {
  return {
    FARI_ABI: 'fari.html/3',
    FARI_PROFILE: 'surface-v3',
    IntentTags: intentTags,
    render: renderFn,
    initialState: initialStateFn,
    update: updateFn,
    validateIntent: validateIntentFn || (x => x),
    resolveBinding: resolveBindingFn || ((b, raw) => {
      if (b.valueField && raw !== undefined) return { ...b.intent, [b.valueField]: raw };
      return b.intent;
    }),
  };
}

function makeHostOpts(env, extra = {}) {
  return {
    document: env.doc,
    raf: env.raf,
    cancelRaf: env.cancelRaf,
    AbortController: env.AbortController,
    ...extra,
  };
}

function dispatchDOMEvent(env, el, type, init = {}) {
  if (env.isBrowser) {
    let ev;
    if (type === 'keydown') ev = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, ...init });
    else if (type === 'pointerdown' || type === 'pointercancel') {
      ev = new PointerEvent(type, { bubbles: true, cancelable: true, ...init });
    } else if (type === 'click') ev = new MouseEvent('click', { bubbles: true, cancelable: true, ...init });
    else if (type === 'submit' || type === 'cancel') ev = new Event(type, { bubbles: type === 'submit', cancelable: true });
    else if (type === 'toggle' || type === 'close') ev = new Event(type, { bubbles: false, cancelable: false });
    else ev = new Event(type, { bubbles: true, cancelable: true });
    return el.dispatchEvent(ev);
  }
  return el.dispatchEvent({ type, ...init });
}

export async function runHostTests() {
  const env = typeof document === 'undefined' ? createMockDOMEnv() : createBrowserDOMEnv();
  const tests = [];
  const test = (name, fn) => tests.push({ name, fn });

  test('01_stateless_fari_html_v1_kpi_strip_and_composite_keys', async () => {
    const root = env.mountRoot();
    const errors = [];
    const h = mountSurface(root, kpiStrip, makeHostOpts(env, {
      initialModel: {
        items: [
          { key: 'swarms', val: '42', caption: 'Swarms' },
          { key: 'tasks', val: '108', caption: 'Tasks' },
        ],
      },
      onError: (err, phase) => errors.push({ err, phase }),
    }));
    assert(h.isMounted(), 'mounted');
    assert(h.state() === null, 'stateless surface state is null');
    const row = root.children[0];
    assert(row.children.length === 2, '2 kpi pills');
    const firstValSpan = row.children[0].children[0];
    const firstLblSpan = row.children[0].children[1];
    assert(firstValSpan.textContent === '42' && firstLblSpan.textContent === 'Swarms', 'both same-key child spans rendered');

    h.setModel({
      items: [
        { key: 'tasks', val: '200', caption: 'Tasks' },
        { key: 'swarms', val: '99', caption: 'Swarms' },
      ],
    });
    await env.flushRaf();
    assert(row.children[1].children[0] === firstValSpan, 'reordered pill preserved exact child span');
    assert(firstValSpan.textContent === '99', 'updated text value');
    assert(errors.length === 0, 'no errors');

    // Nine items violates Window<Kpi,8>: fail-closed.
    const tooMany = Array.from({ length: 9 }, (_, i) => ({ key: `k${i}`, val: '1', caption: 'N' }));
    assert(!h.setModel({ items: tooMany }), 'invalid model rejected');
    assert(!h.isMounted(), 'detached on FariError');
    assert(root.childNodes.length === 0, 'DOM cleared on fail-closed');
    assert(errors.length === 1 && errors[0].phase === 'render', 'reported render phase');
    env.cleanupRoot(root);
  });

  test('02_stateful_fari_html_v2_layout_toggle_and_gesture_guard', async () => {
    const root = env.mountRoot();
    const intents = [];
    let layout = { tag: 'Cards' };
    const modelFor = s => ({ cards: s.tag === 'Cards', rows: s.tag === 'Rows' });

    const app = mountApplication(root, layoutToggle, makeHostOpts(env, {
      read: () => ({ state: layout, model: modelFor(layout), scope: 'showcase' }),
      commit: (next, intent) => {
        layout = next;
        intents.push(intent.tag);
      },
    }));

    const btns = root.querySelectorAll('button');
    assert(btns.length === 2, 'rendered 2 buttons');
    assert(btns[0].getAttribute('aria-pressed') === 'true', 'Cards active initially');

    // Stale slot attribute tampering must NOT redirect action.
    btns[1].setAttribute('data-fari-slot', '0');
    btns[1].click();
    assert(intents.length === 0, 'tampered slot discarded');
    btns[1].setAttribute('data-fari-slot', '1');

    // Pointerdown on Cards followed by click on Rows must be discarded by gesture guard.
    dispatchDOMEvent(env, btns[0], 'pointerdown');
    btns[1].click();
    assert(intents.length === 0, 'cross-button gesture guard rejected');

    // Legitimate click updates state and schedules coalesced rAF update.
    dispatchDOMEvent(env, btns[1], 'pointerdown');
    btns[1].click();
    assert(intents.join(',') === 'PickRows', 'PickRows committed');
    assert(layout.tag === 'Rows', 'state updated to Rows');

    // While pending model is staged before rAF, stale clicks are ignored.
    btns[0].click();
    assert(intents.length === 1, 'click ignored while pending frame');

    await env.flushRaf();
    assert(btns[1].getAttribute('aria-pressed') === 'true', 'Rows pressed after flush');
    assert(btns[0].getAttribute('aria-pressed') === 'false', 'Cards unpressed after flush');

    // Programmatic dispatch + detach.
    app.dispatch({ tag: 'PickCards' });
    await env.flushRaf();
    assert(layout.tag === 'Cards' && btns[0].getAttribute('aria-pressed') === 'true', 'dispatch updated state');

    app.detach();
    assert(!app.isMounted() && root.childNodes.length === 0, 'detached cleanly');
    btns[1].click();
    assert(intents.length === 2, 'detached button inert');
    env.cleanupRoot(root);
  });

  test('03_real_fari_v2_example_card_and_focus_preservation', async () => {
    const root = env.mountRoot();
    const fallback = env.doc.createElement('button');
    env.doc.body.appendChild(fallback);
    const intents = [];
    let state = exampleCard.initialState();
    const base = {
      swarm_id: 'swm-test-1',
      is_card: true,
      is_row: false,
      title: 'Test Swarm',
      verified_label: '3/3 verified',
      has_verified: true,
      badge_label: 'completed',
      show_badge: false,
      is_child: false,
      meta_line: 'User Prompt · 2026-12-20',
      prompt_snippet: 'Run tests across modules',
      prompt_runs: [],
      can_expand: true,
      expanded: false,
      copied: false,
      has_tasks: true,
      percent: 100,
      progress_label: '3 of 3 verified',
      dag_label: '2 layers · 1 edge',
      dag_meta: '2 agents',
      dag_summary: '2 layers, 1 edge',
      has_mini_dag: false,
      no_mini_dag: true,
      dag_viewbox: '0 0 420 92',
      dag_edge_color: '#888',
      dag_node_stroke: '#fff',
      dag_edges: [],
      dag_halos: [],
      dag_nodes: [],
      dag_has_more: false,
      dag_more_x: 0,
      dag_more_y: 0,
      dag_more_label: '-',
      model_badges: [],
      has_more_models: false,
      more_models_label: '-',
      show_team: true,
      compact_copy: 'Copy',
      row_copy: 'Copy prompt',
      expand_text: 'Expand',
    };
    const h = mountSurface(root, exampleCard, makeHostOpts(env, {
      initialModel: base,
      focusFallback: fallback,
      onIntent: intent => intents.push(intent.tag),
    }));
    const expandBtn = Array.from(root.querySelectorAll('button')).find(b => b.textContent === 'Expand');
    assert(Boolean(expandBtn), 'found Expand button');
    expandBtn.focus();
    assert(env.doc.activeElement === expandBtn, 'Expand focused');
    expandBtn.click();
    assert(intents[0] === 'ToggleExpand' && h.state().tag === 'Expanded', 'ToggleExpand transitioned');

    // Retire Expand button (can_expand: false): focus advances to nearby bound button.
    h.setModel({ ...base, can_expand: false });
    await env.flushRaf();
    assert(root.contains(env.doc.activeElement) && env.doc.activeElement !== expandBtn, 'retired button advances focus to nearby action');

    // Retire ALL buttons (is_card: false, is_row: false): focus moves to focusFallback.
    h.setModel({ ...base, can_expand: false, is_card: false, is_row: false });
    await env.flushRaf();
    assert(env.doc.activeElement === fallback, 'all actions retired moves focus to focusFallback');

    h.detach();
    env.cleanupRoot(fallback);
    env.cleanupRoot(root);
  });

  test('04_v3_semantics_landmarks_headings_pre_status_disclosure_form_table_select_checkbox', async () => {
    const root = env.mountRoot();
    const events = [];
    const mod = makeV3Module({
      intentTags: { ToggleGoal: 1, SubmitForm: 2, ChangeScope: 3, ToggleChildren: 4, SortCol: 5, PickRow: 6 },
      renderFn(m) {
        const bindings = [
          { slot: 0, key: '@disc', event: 'activate', valueField: 'open', intent: { tag: 'ToggleGoal', open: false } },
          { slot: 1, key: '@form', event: 'submit', intent: { tag: 'SubmitForm' } },
          { slot: 2, key: '@sel', event: 'change', valueField: 'scope', intent: { tag: 'ChangeScope', scope: 'all' } },
          { slot: 3, key: '@cb', event: 'change', valueField: 'checked', intent: { tag: 'ToggleChildren', checked: false } },
          { slot: 4, key: '@th', event: 'activate', intent: { tag: 'SortCol' } },
          { slot: 5, key: '@tr', event: 'activate', intent: { tag: 'PickRow' } },
        ];
        return makeFrame([
          {
            kind: 'landmark', key: '@main', role: 'main', label: 'Main region', classes: ['nx-main'],
            children: [
              { kind: 'heading', key: '@h1', level: 2, text: 'Swarm <Title>' },
              { kind: 'pre', key: '@pre', text: '<script>alert(1)</script>' },
              { kind: 'code', key: '@code', text: 'fari.html/3' },
              { kind: 'status', key: '@st', live: 'polite', atomic: true, text: 'Ready' },
              {
                kind: 'disclosure', key: '@disc', open: m.open, label: 'Goal', summary: 'GoalSpec', bindingSlot: 0,
                children: [{ kind: 'text', key: '@gtxt', text: 'Details inside' }],
              },
              {
                kind: 'form', key: '@form', label: 'Filters', bindingSlot: 1,
                children: [
                  { kind: 'label', key: '@lbl', forKey: 'scope-sel', text: 'Scope' },
                  {
                    kind: 'select', key: '@sel', id: 'scope-sel', label: 'Scope', value: m.scope, bindingSlot: 2,
                    options: [
                      { value: 'all', label: 'All' },
                      { value: 'tasks', label: 'Tasks' },
                      { value: 'locked', label: 'Locked', disabled: true },
                    ],
                  },
                  { kind: 'checkbox', key: '@cb', label: 'Include children', checked: m.children, bindingSlot: 3 },
                ],
              },
              {
                kind: 'table', key: '@tbl', label: 'Runs',
                children: [
                  {
                    kind: 'thead', key: '@th_hd',
                    children: [{
                      kind: 'tr', key: '@hdr',
                      children: [
                        { kind: 'th', key: '@th', scope: 'col', sort: m.sort, text: 'Updated', bindingSlot: 4 },
                        { kind: 'th', key: '@th2', scope: 'col', text: 'Actions' },
                      ],
                    }],
                  },
                  {
                    kind: 'tbody', key: '@tb',
                    children: [{
                      kind: 'tr', key: '@tr', bindingSlot: 5,
                      children: [
                        { kind: 'td', key: '@td1', text: '2026-12-20' },
                        { kind: 'td', key: '@td2', colspan: 1, text: 'Open' },
                      ],
                    }],
                  },
                ],
              },
            ],
          },
        ], bindings);
      },
    });

    const h = mountSurface(root, mod, makeHostOpts(env, {
      initialModel: { open: false, scope: 'all', children: false, sort: 'descending' },
      onIntent: intent => events.push(intent),
    }));

    const main = root.children[0];
    assert(main.tagName === 'MAIN' && main.getAttribute('aria-label') === 'Main region', 'landmark main');
    assert(main.querySelector('h2').textContent === 'Swarm <Title>', 'heading h2 escaped');
    assert(main.querySelector('pre').textContent === '<script>alert(1)</script>', 'pre escaped text');
    assert(main.querySelector('code').textContent === 'fari.html/3', 'code');
    const st = Array.from(main.querySelectorAll('div')).find(d => d.getAttribute('role') === 'status');
    assert(st.getAttribute('aria-live') === 'polite' && st.getAttribute('aria-atomic') === 'true', 'status attrs');
    assert(main.querySelector('label').getAttribute('for') === 'scope-sel', 'label for');

    // Disclosure click
    const summary = main.querySelector('summary');
    summary.click();
    assert(events[0].tag === 'ToggleGoal' && events[0].open === true, 'disclosure summary toggles with !open');

    // Select change
    const sel = main.querySelector('select');
    assert(sel.value === 'all' && sel.querySelectorAll('option')[2].disabled === true, 'select options reconciled');
    sel.value = 'tasks';
    dispatchDOMEvent(env, sel, 'change');
    assert(events[1].tag === 'ChangeScope' && events[1].scope === 'tasks', 'select change rawValue');

    // Checkbox change
    const cb = main.querySelector('input');
    cb.checked = true;
    dispatchDOMEvent(env, cb, 'change');
    assert(events[2].tag === 'ToggleChildren' && events[2].checked === true, 'checkbox boolean rawValue');

    // Form submit
    const form = main.querySelector('form');
    const notCanceled = dispatchDOMEvent(env, form, 'submit');
    assert(!notCanceled && events[3].tag === 'SubmitForm', 'form submit prevented default and emitted intent');

    // Table header keyboard sort + row click
    const th = main.querySelector('th');
    assert(th.getAttribute('aria-sort') === 'descending' && th.getAttribute('scope') === 'col', 'th sort & scope');
    dispatchDOMEvent(env, th, 'keydown', { key: 'Enter' });
    assert(events[4].tag === 'SortCol', 'th keyboard Enter triggers sort');
    const rows = main.querySelectorAll('tr');
    rows[1].click();
    assert(events[5].tag === 'PickRow', 'tbody tr click triggers PickRow');

    h.detach();
    env.cleanupRoot(root);
  });

  test('05_controlled_input_caret_preservation_range_and_enter_submit', async () => {
    const root = env.mountRoot();
    const intents = [];
    const mod = makeV3Module({
      intentTags: { SetQuery: 1, CommitQuery: 2, SetBright: 3 },
      renderFn(m) {
        return makeFrame([
          {
            kind: 'input', key: '@q', inputKind: 'search', label: 'Search', value: m.q, placeholder: 'Search...',
            eventSlots: { input: 0, submit: 1 },
          },
          {
            kind: 'input', key: '@b', inputKind: 'range', label: 'Brightness', min: 20, max: 200, step: 5, value: m.bright,
            eventSlots: { input: 2 },
          },
        ], [
          { slot: 0, key: '@q', event: 'input', valueField: 'q', intent: { tag: 'SetQuery', q: '' } },
          { slot: 1, key: '@q', event: 'submit', valueField: 'q', intent: { tag: 'CommitQuery', q: '' } },
          { slot: 2, key: '@b', event: 'input', valueField: 'v', intent: { tag: 'SetBright', v: 100 } },
        ]);
      },
    });

    const h = mountSurface(root, mod, makeHostOpts(env, {
      initialModel: { q: 'abcd', bright: 150 },
      onIntent: intent => intents.push(intent),
    }));

    const inputs = root.querySelectorAll('input');
    const searchEl = inputs[0];
    const rangeEl = inputs[1];
    assert(rangeEl.getAttribute('min') === '20' && rangeEl.getAttribute('max') === '200', 'range min/max set');
    assert(String(rangeEl.value) === '150', 'range value above 100 not clamped');

    rangeEl.value = '175';
    dispatchDOMEvent(env, rangeEl, 'input');
    assert(intents[0].tag === 'SetBright' && intents[0].v === 175, 'range extracts numeric rawValue');

    // Focus search input and place caret at index 2.
    searchEl.focus();
    searchEl.setSelectionRange(2, 2);
    searchEl.value = 'abXcd';
    searchEl.setSelectionRange(3, 3);
    dispatchDOMEvent(env, searchEl, 'input');
    assert(intents[1].tag === 'SetQuery' && intents[1].q === 'abXcd', 'input intent fired');

    // Same-value reconcile leaves DOM value and caret untouched.
    h.setModel({ q: 'abXcd', bright: 175 });
    await env.flushRaf();
    assert(root.querySelectorAll('input')[0] === searchEl, 'input element reused');
    assert(searchEl.selectionStart === 3 && searchEl.selectionEnd === 3, 'caret preserved on matching value');

    // Normalized value while focused preserves caret index (clamped if shortened).
    h.setModel({ q: 'ABXCD', bright: 175 });
    await env.flushRaf();
    assert(searchEl.value === 'ABXCD', 'value patched in place');
    assert(searchEl.selectionStart === 3 && searchEl.selectionEnd === 3, 'caret preserved across normalized patch');

    // Enter key triggers submit eventSlot.
    dispatchDOMEvent(env, searchEl, 'keydown', { key: 'Enter' });
    assert(intents[2].tag === 'CommitQuery' && intents[2].q === 'ABXCD', 'Enter dispatches submit binding');

    h.detach();
    env.cleanupRoot(root);
  });

  test('06_native_dialog_showModal_cancel_backdrop_and_focus_restore', async () => {
    const root = env.mountRoot();
    const intents = [];
    const mod = makeV3Module({
      intentTags: { OpenDlg: 1, CloseDlg: 2 },
      renderFn(m) {
        return makeFrame([
          { kind: 'button', key: '@open', label: 'Open modal', text: 'Open', disabled: false, bindingSlot: 0 },
          {
            kind: 'dialog', key: '@dlg', open: m.open, modal: true, label: 'Privacy notice', bindingSlot: 1,
            children: [
              { kind: 'button', key: '@ok', label: 'Done', text: 'Done', disabled: false, bindingSlot: 1 },
            ],
          },
        ], [
          { slot: 0, key: '@open', event: 'activate', intent: { tag: 'OpenDlg' } },
          { slot: 1, key: '@dlg', event: 'dismiss', intent: { tag: 'CloseDlg' } },
        ]);
      },
    });

    const h = mountSurface(root, mod, makeHostOpts(env, {
      initialModel: { open: false },
      onIntent: intent => intents.push(intent.tag),
    }));

    const openBtn = root.querySelectorAll('button')[0];
    const dlg = root.querySelector('dialog');
    openBtn.focus();
    assert(env.doc.activeElement === openBtn, 'opener focused');

    h.setModel({ open: true });
    await env.flushRaf();
    assert(dlg.open === true, 'dialog opened via showModal');
    assert(env.doc.activeElement !== openBtn, 'focus moved into modal dialog');

    // Cancel (Escape) calls preventDefault and dispatches dismiss.
    const cancelRes = dispatchDOMEvent(env, dlg, 'cancel');
    assert(cancelRes === false && intents[0] === 'CloseDlg', 'cancel prevented default and emitted CloseDlg');

    // Pointerdown inside child then click on dialog backdrop must NOT dismiss.
    const doneBtn = dlg.querySelector('button');
    dispatchDOMEvent(env, doneBtn, 'pointerdown');
    dlg.click();
    assert(intents.length === 1, 'drag-out to backdrop ignored');

    // Backdrop pointerdown + click on dialog emits dismiss.
    dispatchDOMEvent(env, dlg, 'pointerdown');
    dlg.click();
    assert(intents.length === 2 && intents[1] === 'CloseDlg', 'backdrop click emitted CloseDlg');

    // Closing dialog restores focus to opener button.
    h.setModel({ open: false });
    await env.flushRaf();
    assert(dlg.open === false, 'dialog closed');
    assert(env.doc.activeElement === openBtn, 'focus restored to opener on close');

    h.detach();
    env.cleanupRoot(root);
  });

  test('07_bounded_svg_createElementNS_and_fail_closed_validation', async () => {
    const root = env.mountRoot();
    const mod = makeV3Module({
      renderFn() {
        return makeFrame([
          {
            kind: 'svg', key: '@dag', width: 200, height: 80, viewBox: '0 0 200 80',
            preserveAspectRatio: 'xMidYMid meet', hidden: true,
            children: [
              { kind: 'svg_g', key: '@g', transform: 'translate(4 4)', children: [
                { kind: 'svg_rect', key: '@r', x: 0, y: 0, width: 10, height: 10, rx: 2, fill: '#fff' },
                { kind: 'svg_line', key: '@l', x1: 0, y1: 0, x2: 10, y2: 10, stroke: '#000', strokeWidth: 1 },
                { kind: 'svg_path', key: '@p', d: 'M0,0 L10,10 Z', fill: 'none', stroke: '#333' },
                { kind: 'svg_circle', key: '@c', cx: 10, cy: 10, r: 4, fill: '#0f0', opacity: 0.8 },
                { kind: 'svg_text', key: '@t', x: 20, y: 12, textAnchor: 'start', fontSize: 11, text: '+1' },
              ] },
            ],
          },
        ], []);
      },
    });
    const h = mountSurface(root, mod, makeHostOpts(env, { initialModel: {} }));
    const svg = root.children[0];
    assert(svg.namespaceURI === SVG_NS, 'svg uses SVG namespace');
    assert(svg.getAttribute('aria-hidden') === 'true' && svg.getAttribute('focusable') === 'false', 'hidden svg attrs');
    const path = svg.querySelector('path');
    assert(path.namespaceURI === SVG_NS && path.getAttribute('d') === 'M0,0 L10,10 Z', 'svg path created with NS');
    assert(svg.querySelector('text').textContent === '+1', 'svg_text content');
    h.detach();

    // Unsafe SVG path d rejected fail-closed before touching DOM.
    const badMod = makeV3Module({
      renderFn: () => makeFrame([
        { kind: 'svg', key: '@s', viewBox: '0 0 10 10', hidden: true, children: [{ kind: 'svg_path', key: '@p', d: 'M0 0;alert(1)' }] },
      ], []),
    });
    const sentinel = env.doc.createElement('span');
    root.appendChild(sentinel);
    assertThrows(() => mountSurface(root, badMod, makeHostOpts(env, { initialModel: {} })), 'invalid SVG path', 'unsafe svg path rejected');
    assert(root.children[0] === sentinel, 'sentinel preserved on unsafe svg preflight fail');
    env.cleanupRoot(root);
  });

  test('08_safe_link_resolveRoute_fail_closed', async () => {
    assert(isSafeRouteUrl('/examples') === true, 'relative / allowed');
    assert(isSafeRouteUrl('./a.html?x=1') === true, 'relative ./ allowed');
    assert(isSafeRouteUrl('../b') === true, 'relative ../ allowed');
    assert(isSafeRouteUrl('#sec') === true, 'hash allowed');
    assert(isSafeRouteUrl('?q=1') === true, 'query allowed');
    assert(isSafeRouteUrl('https://example.org/x') === true, 'https allowed');
    assert(isSafeRouteUrl('http://localhost:8080/a') === true, 'http allowed');
    assert(isSafeRouteUrl('//evil.com/x') === false, 'protocol-relative rejected');
    assert(isSafeRouteUrl('/\\evil.com') === false, 'backslash-slash rejected');
    assert(isSafeRouteUrl('javascript:alert(1)') === false, 'javascript: rejected');
    assert(isSafeRouteUrl('data:text/html,hi') === false, 'data: rejected');
    assert(isSafeRouteUrl('/ok\n') === false, 'control char rejected');

    const root = env.mountRoot();
    const errors = [];
    const clicks = [];
    const mod = makeV3Module({
      intentTags: { Go: 1 },
      renderFn: m => makeFrame([
        { kind: 'link', key: '@ok', route: 'visualizer', params: { id: '1' }, text: 'Open', current: true, external: false, bindingSlot: 0 },
        { kind: 'link', key: '@bad', route: m.badRoute ? 'evil' : 'examples', text: 'Target', bindingSlot: 1 },
      ], [
        { slot: 0, key: '@ok', event: 'activate', intent: { tag: 'Go' } },
        { slot: 1, key: '@bad', event: 'activate', intent: { tag: 'Go' } },
      ]),
    });

    const h = mountSurface(root, mod, makeHostOpts(env, {
      initialModel: { badRoute: true },
      resolveRoute: route => (route === 'evil' ? 'javascript:alert(1)' : `/${route}`),
      onIntent: () => clicks.push('clicked'),
      onError: (err, phase) => errors.push(phase),
    }));

    const links = root.querySelectorAll('a');
    assert(links[0].getAttribute('href') === '/visualizer' && links[0].getAttribute('aria-current') === 'page', 'safe link resolved');
    assert(!links[1].hasAttribute('href') && links[1].getAttribute('aria-disabled') === 'true', 'unsafe link inert');
    assert(errors.join(',') === 'route', 'route error reported');
    links[1].click();
    assert(clicks.length === 0, 'inert link does not dispatch activate');
    links[0].click();
    assert(clicks.length === 1, 'safe link dispatches activate');
    h.detach();
    env.cleanupRoot(root);
  });

  test('09_composite_sibling_keys_disambiguation', async () => {
    const root = env.mountRoot();
    const mod = makeV3Module({
      renderFn: m => makeFrame(m.rows.flatMap(r => [
        { kind: 'text', key: r.id, text: `${r.id}:a:${r.v}` },
        { kind: 'text', key: r.id, text: `${r.id}:b:${r.v}` },
        { kind: 'button', key: r.id, label: r.id, text: `${r.id}:btn`, disabled: false },
      ]), []),
    });
    const h = mountSurface(root, mod, makeHostOpts(env, {
      initialModel: { rows: [{ id: 'k1', v: 1 }, { id: 'k2', v: 2 }] },
    }));
    const firstK1SpanA = root.children[0];
    const firstK1SpanB = root.children[1];
    assert(firstK1SpanA !== firstK1SpanB, 'two text siblings with same key create distinct DOM nodes');
    assert(firstK1SpanA.textContent === 'k1:a:1' && firstK1SpanB.textContent === 'k1:b:1', 'distinct contents');

    h.setModel({ rows: [{ id: 'k2', v: 20 }, { id: 'k1', v: 10 }] });
    await env.flushRaf();
    assert(root.children[3] === firstK1SpanA && root.children[4] === firstK1SpanB, 'both same-key nodes moved together accurately');
    assert(firstK1SpanA.textContent === 'k1:a:10' && firstK1SpanB.textContent === 'k1:b:10', 'both updated');
    h.detach();
    env.cleanupRoot(root);
  });

  test('10_preflight_failure_partial_slot_failure_and_mid_render_teardown', async () => {
    const root = env.mountRoot();
    const sentinel = env.doc.createElement('span');
    root.appendChild(sentinel);

    // 1) Initial mount preflight failure preserves host DOM and installs 0 listeners.
    assertThrows(() => mountSurface(root, kpiStrip, makeHostOpts(env, {
      read: () => { throw new Error('preflight boom'); },
    })), 'preflight boom', 'initial read throws');
    assert(root.children[0] === sentinel, 'sentinel preserved after initial read failure');
    if (!env.isBrowser) assert(root.listenerCount() === 0, 'zero listeners attached on initial fail');

    // 2) Partial slot failure: slot k=1 throws, slots 0 and 2 still mount cleanly without leaking k=1.
    const slotEvents = [];
    const slotErrors = [];
    const slotMod = makeV3Module({
      renderFn: m => {
        if (m.crashRender) throw new Error('mid-render explosion');
        return makeFrame([
          { kind: 'slot', key: '@s0', slotName: 'slotA', slotParam: m.param },
          { kind: 'slot', key: '@s1', slotName: 'slotB', slotParam: m.param },
          { kind: 'slot', key: '@s2', slotName: 'slotC', slotParam: m.param },
        ], []);
      },
    });

    const h = mountSurface(root, slotMod, makeHostOpts(env, {
      initialModel: { param: 'v1', crashRender: false },
      slots: {
        slotA: (el, ctx) => {
          const span = env.doc.createElement('span');
          span.textContent = `A:${ctx.param}`;
          el.appendChild(span);
          slotEvents.push(`mountA:${ctx.param}`);
          return () => { slotEvents.push(`cleanA:${ctx.param}`); };
        },
        slotB: (el, ctx) => {
          const span = env.doc.createElement('span');
          span.textContent = 'partial-leak';
          el.appendChild(span);
          throw new Error('slotB failed');
        },
        slotC: el => {
          const span = env.doc.createElement('span');
          span.textContent = 'C:ok';
          el.appendChild(span);
          slotEvents.push('mountC');
          return () => {
            slotEvents.push('cleanC-threw');
            throw new Error('cleanupC error');
          };
        },
      },
      onError: (err, phase) => slotErrors.push({ msg: err.message, phase }),
    }));

    assert(h.isMounted(), 'surface mounted despite slotB failure');
    assert(root.children[0].textContent === 'A:v1', 'slotA mounted');
    assert(root.children[1].childNodes.length === 0, 'slotB rolled back cleanly');
    assert(root.children[2].textContent === 'C:ok', 'slotC mounted after slotB failed');
    assert(slotErrors.length === 1 && slotErrors[0].phase === 'slot', 'slotB error reported');

    // 3) Mid-lifecycle render failure runs all slot cleanups (isolated) and clears host.
    h.setModel({ param: 'v2', crashRender: true });
    await env.flushRaf();
    assert(!h.isMounted(), 'marked unmounted after mid-render throw');
    assert(root.childNodes.length === 0, 'host cleared fail-closed');
    assert(slotEvents.includes('cleanA:v1') && slotEvents.includes('cleanC-threw'), 'all active slot cleanups ran despite cleanC throw');
    assert(slotErrors.some(e => e.phase === 'render' && e.msg === 'mid-render explosion'), 'render error reported');
    if (!env.isBrowser) assert(root.listenerCount() === 0, 'all DOM listeners removed on fail-closed');

    // Caller recovers cleanly by re-mounting.
    const h2 = mountSurface(root, slotMod, makeHostOpts(env, {
      initialModel: { param: 'recovered', crashRender: false },
      slots: { slotA: el => { el.textContent = 'A:recovered'; } },
    }));
    assert(h2.isMounted() && root.children[0].textContent === 'A:recovered', 'clean remount after failure');
    h2.detach();
    env.cleanupRoot(root);
  });

  test('11_effect_pump_abort_scope_switch_and_once_vs_latest_policies', async () => {
    const root = env.mountRoot();
    let scope = 's1';
    let state = { tag: 'Cards' };
    let readUnavailable = false;
    const errors = [];
    const onceCalls = [];
    const latestJobs = [];
    let failNextLatest = false;
    let rejectNextOnce = false;

    const appMod = makeV3Module({
      intentTags: { CopyOnce: 1, SearchLatest: 2 },
      initialStateFn: () => ({ tag: 'Cards' }),
      updateFn: (s, e) => s,
      renderFn: () => makeFrame([
        { kind: 'button', key: '@once', label: 'Copy', text: 'Copy', disabled: false, bindingSlot: 0 },
        { kind: 'button', key: '@latest', label: 'Search', text: 'Search', disabled: false, bindingSlot: 1 },
      ], [
        { slot: 0, key: '@once', event: 'activate', intent: { tag: 'CopyOnce' } },
        { slot: 1, key: '@latest', event: 'activate', intent: { tag: 'SearchLatest' } },
      ]),
    });

    const app = mountApplication(root, {
      module: appMod,
      ...makeHostOpts(env),
      read: () => {
        if (readUnavailable) throw new Error('transient read error');
        return { state, model: {}, scope };
      },
      commit: () => {},
      effectPolicy: { CopyOnce: 'once', SearchLatest: 'latest' },
      effects: {
        CopyOnce: async (_st, _intent, ctx) => {
          onceCalls.push({ scope: ctx.scope, seq: ctx.seq });
          if (rejectNextOnce) {
            rejectNextOnce = false;
            throw new Error('once failed');
          }
        },
        SearchLatest: (_st, _intent, ctx) => {
          if (failNextLatest) {
            failNextLatest = false;
            return Promise.reject(new Error('latest failed'));
          }
          return new Promise((resolve, reject) => latestJobs.push({ resolve, reject, ctx }));
        },
      },
      onError: (err, phase) => errors.push({ msg: err.message, phase }),
    });

    const [onceBtn, latestBtn] = root.querySelectorAll('button');

    // 1) 'once' failure never auto-retries via refresh() and doesn't wedge pump.
    rejectNextOnce = true;
    onceBtn.click();
    await env.flushMicrotasks();
    assert(onceCalls.length === 1 && errors[0].phase === 'effect' && errors[0].msg === 'once failed', 'once failed reported');
    app.refresh();
    await env.flushMicrotasks();
    assert(onceCalls.length === 1, 'once never retries on refresh()');

    // 2) 'latest' coalesces multiple pending updates while running.
    latestBtn.click();
    latestBtn.click();
    latestBtn.click();
    assert(latestJobs.length === 1, 'first latest job started; two coalesced');
    latestJobs[0].resolve();
    await env.flushMicrotasks();
    assert(latestJobs.length === 2, 'coalesced pending latest ran once');
    assert(latestJobs[1].ctx.seq > latestJobs[0].ctx.seq, 'monotonic effectSeq');

    // 3) Scope switch (s1 -> s2 -> s1) aborts in-flight job and drops stale completion/rejection.
    const inflight = latestJobs[1];
    scope = 's2';
    app.refresh();
    assert(inflight.ctx.signal.aborted === true, 'scope switch aborted in-flight signal');
    scope = 's1';
    app.refresh();
    inflight.reject(new Error('stale s1 rejection'));
    await env.flushMicrotasks();
    assert(errors.length === 1, 'stale rejection dropped even after A->B->A scope switch');

    // 4) 'latest' failure does not detach DOM and retries cleanly via refresh().
    failNextLatest = true;
    latestBtn.click();
    await env.flushMicrotasks();
    assert(errors.length === 2 && errors[1].msg === 'latest failed', 'latest failure reported');
    assert(app.isMounted(), 'DOM remains mounted after effect failure');
    app.refresh();
    await env.flushMicrotasks();
    assert(latestJobs.length === 3, 'failed latest effect retried cleanly on refresh()');
    latestJobs[2].resolve();
    await env.flushMicrotasks();

    // 5) 'once' never duplicates on rAF coalesced setModel/refresh.
    onceBtn.click();
    app.setModel({});
    app.setModel({});
    await env.flushRaf();
    await env.flushMicrotasks();
    assert(onceCalls.length === 2, 'once executed strictly once across rAF coalescing');

    app.detach();
    env.cleanupRoot(root);
  });

  test('12_raf_coalescing_aba_visibility_rev_tamper_and_slot_update_rollback', async () => {
    const root = env.mountRoot();
    let renderCalls = 0;
    const clicks = [];
    const slotUpdates = [];
    const slotErrors = [];
    let throwOnUpdate = false;

    const mod = makeV3Module({
      intentTags: { Go: 1 },
      renderFn: m => {
        renderCalls++;
        return makeFrame([
          { kind: 'button', key: '@btn', label: 'Go', text: m.label, expanded: m.exp, disabled: false, bindingSlot: 0 },
          { kind: 'slot', key: '@sa', slotName: 'dynA', slotParam: m.param },
          { kind: 'slot', key: '@sb', slotName: 'okB', slotParam: 'fixed' },
        ], [
          { slot: 0, key: '@btn', event: 'activate', intent: { tag: 'Go' } },
        ]);
      },
    });

    const h = mountSurface(root, mod, makeHostOpts(env, {
      initialModel: { label: 'A', exp: false, param: 'p1' },
      onIntent: i => clicks.push(i.tag),
      slots: {
        dynA: {
          mount(el, ctx) {
            el.textContent = `dyn:${ctx.param}`;
            return {
              update(nextCtx) {
                if (throwOnUpdate) throw new Error('slot update boom');
                el.textContent = `dyn:${nextCtx.param}`;
                slotUpdates.push(nextCtx.param);
              },
              detach() {
                slotUpdates.push('detachA');
              },
            };
          },
        },
        okB: el => {
          el.textContent = 'okB';
          return () => slotUpdates.push('detachB');
        },
      },
      onError: (err, ph) => slotErrors.push({ msg: err.message, ph }),
    }));

    const btn = root.querySelector('button');
    assert(btn.getAttribute('aria-expanded') === 'false', 'aria-expanded false');
    assert(renderCalls === 1, 'initial mount rendered once');

    // A -> B -> A coalesces cleanly to zero renders and zero DOM writes.
    h.setModel({ label: 'B', exp: true, param: 'p2' });
    h.setModel({ label: 'A', exp: false, param: 'p1' });
    await env.flushRaf();
    assert(renderCalls === 1, 'A-B-A coalesced with zero extra renders');
    assert(root.querySelector('button') === btn && btn.textContent === 'A', 'DOM node untouched');

    // setVisible(false) pauses rAF commit and blocks activations; setVisible(true) commits latest.
    h.setVisible(false);
    h.setModel({ label: 'B', exp: true, param: 'p2' });
    h.setModel({ label: 'C', exp: true, param: 'p3' });
    await env.flushRaf();
    assert(btn.textContent === 'A', 'hidden surface does not commit');
    btn.click();
    assert(clicks.length === 0, 'hidden surface ignores clicks');

    h.setVisible(true);
    await env.flushRaf();
    assert(btn.textContent === 'C' && btn.getAttribute('aria-expanded') === 'true', 'visible commits newest model C');
    assert(slotUpdates.includes('p3'), 'slot updated to p3');

    // Tampered data-fari-rev blocks activation.
    const savedRev = btn.getAttribute('data-fari-rev');
    btn.setAttribute('data-fari-rev', '999');
    btn.click();
    assert(clicks.length === 0, 'tampered renderRev rejected');
    btn.setAttribute('data-fari-rev', savedRev);
    btn.click();
    assert(clicks.length === 1, 'valid renderRev activates');

    // Slot update() throw rolls back ONLY dynA without detaching okB or parent.
    throwOnUpdate = true;
    h.setModel({ label: 'C', exp: true, param: 'p4' });
    await env.flushRaf();
    assert(h.isMounted(), 'parent stays mounted on slot update failure');
    assert(root.children[1].childNodes.length === 0, 'dynA rolled back cleanly');
    assert(root.children[2].textContent === 'okB', 'sibling slot okB remains intact');
    assert(slotErrors.length === 1 && slotErrors[0].ph === 'slot', 'slot error reported');

    h.detach();
    assert(slotUpdates.includes('detachB'), 'okB cleaned up on detach');
    env.cleanupRoot(root);
  });

  test('13_non_modal_dialog_removal_and_disconnected_opener_safety', async () => {
    const root = env.mountRoot();
    const openBtn = env.doc.createElement('button');
    openBtn.textContent = 'External Opener';
    env.doc.body.appendChild(openBtn);
    openBtn.focus();

    const mod = makeV3Module({
      renderFn: m => makeFrame(m.showDlg ? [
        {
          kind: 'dialog', key: '@dlg', open: m.open, modal: false, label: 'Non-modal',
          children: [{ kind: 'text', key: '@txt', text: 'Notice' }],
        },
      ] : [], []),
    });

    const h = mountSurface(root, mod, makeHostOpts(env, {
      initialModel: { showDlg: true, open: true },
    }));
    const dlg = root.querySelector('dialog');
    assert(dlg.open === true && dlg.getAttribute('aria-modal') === null, 'non-modal dialog opened without aria-modal');

    // Removing open <dialog> via conditional branch closes it and restores opener focus.
    openBtn.focus();
    h.setModel({ showDlg: true, open: false });
    await env.flushRaf();
    assert(env.doc.activeElement === openBtn, 'focus restored');

    // Re-open, disconnect opener, then remove <dialog> via conditional branch: safe no-op on focus.
    openBtn.focus();
    h.setModel({ showDlg: true, open: true });
    await env.flushRaf();
    env.cleanupRoot(openBtn);
    h.setModel({ showDlg: false, open: false });
    await env.flushRaf();
    assert(root.querySelector('dialog') === null, 'conditional removal closed and cleaned dialog');

    h.detach();
    env.cleanupRoot(root);
  });

  test('14_transient_read_error_recovery_and_abi_guard', async () => {
    // Reject unsupported ABI fail-closed.
    const root = env.mountRoot();
    assertThrows(
      () => mountSurface(root, { FARI_ABI: 'fari.html/4', render: () => makeFrame([], []) }, makeHostOpts(env)),
      'unsupported surface ABI',
      'fari.html/4 rejected',
    );

    // Transient post-commit read() error retains 'latest' effect for same-scope refresh(), drops on scope change.
    for (const targetScope of ['s1', 's2']) {
      let unavailable = false;
      let area = 's1';
      let count = 0;
      let onceCount = 0;
      const appMod = makeV3Module({
        intentTags: { GoLatest: 1, GoOnce: 2 },
        initialStateFn: () => ({ tag: 'Idle' }),
        updateFn: s => s,
        renderFn: () => makeFrame([
          { kind: 'button', key: '@gl', label: 'Latest', text: 'Latest', disabled: false, bindingSlot: 0 },
          { kind: 'button', key: '@go', label: 'Once', text: 'Once', disabled: false, bindingSlot: 1 },
        ], [
          { slot: 0, key: '@gl', event: 'activate', intent: { tag: 'GoLatest' } },
          { slot: 1, key: '@go', event: 'activate', intent: { tag: 'GoOnce' } },
        ]),
      });
      const app = mountApplication(root, appMod, makeHostOpts(env, {
        read: () => {
          if (unavailable) throw new Error('temporarily unavailable');
          return { state: { tag: 'Idle' }, model: {}, scope: area };
        },
        commit: () => { unavailable = true; },
        effectPolicy: { GoLatest: 'latest', GoOnce: 'once' },
        effects: {
          GoLatest: () => { count++; },
          GoOnce: () => { onceCount++; },
        },
      }));

      const [glBtn, goBtn] = root.querySelectorAll('button');
      glBtn.click();
      assert(count === 0, 'deferred while read unavailable');
      unavailable = false;
      area = targetScope;
      app.refresh();
      await env.flushMicrotasks();
      assert(count === (targetScope === 's1' ? 1 : 0), `latest retry in ${targetScope}`);
      app.refresh();
      await env.flushMicrotasks();
      assert(count === (targetScope === 's1' ? 1 : 0), 'latest does not duplicate on second refresh');

      if (targetScope === 's1') {
        goBtn.click();
        assert(onceCount === 0, 'once blocked when post-commit read threw');
        unavailable = false;
        app.refresh();
        await env.flushMicrotasks();
        assert(onceCount === 0, 'once never retries on refresh()');
      }
      app.detach();
    }
    env.cleanupRoot(root);
  });

  test('15_boundary_state_intent_validation_and_slot_adapter_update', async () => {
    const root = env.mountRoot();

    // 1) Real compiled layoutToggle rejects invalid initialState in mountApplication without mutating DOM.
    assertThrows(
      () => mountApplication(root, layoutToggle, makeHostOpts(env, {
        read: () => ({ state: { tag: 'BogusState' }, model: { cards: true, rows: false }, scope: 's1' }),
        commit: () => {},
      })),
      'Layout',
      'mountApplication rejects bogus state preflight',
    );
    assert(root.childNodes.length === 0, 'mountApplication bogus preflight leaves host unmutated');

    // JSON string / TypedArray in object-only state boundary must also be rejected fail-closed.
    assertThrows(
      () => mountApplication(root, layoutToggle, makeHostOpts(env, {
        read: () => ({ state: '{"tag":"Cards"}', model: { cards: true, rows: false }, scope: 's1' }),
        commit: () => {},
      })),
      'expected object for state',
      'mountApplication rejects JSON string state',
    );
    assertThrows(
      () => mountSurface(root, layoutToggle, makeHostOpts(env, {
        initialState: { tag: 'BogusState' },
        initialModel: { cards: true, rows: false },
      })),
      'Layout',
      'mountSurface rejects bogus initialState fail-closed',
    );
    assertThrows(
      () => mountSurface(root, layoutToggle, makeHostOpts(env, {
        initialState: new Uint8Array([123, 125]),
        initialModel: { cards: true, rows: false },
      })),
      'expected object for state',
      'mountSurface rejects TypedArray state fail-closed',
    );
    assert(root.childNodes.length === 0, 'mountSurface bogus initialState leaves host unmutated');

    // 2) app.refresh() rejects corrupted state without mutating state or DOM and reports read error.
    let appState = { tag: 'Cards' };
    let appModel = { cards: true, rows: false };
    let appScope = 's1';
    const appErrors = [];
    const app = mountApplication(root, layoutToggle, makeHostOpts(env, {
      read: () => ({ state: appState, model: appModel, scope: appScope }),
      commit: next => {
        appState = next;
        appModel = { cards: next.tag === 'Cards', rows: next.tag === 'Rows' };
      },
      onError: (err, phase) => appErrors.push({ phase, msg: err.message }),
    }));
    assert(root.childNodes.length === 1, 'valid layoutToggle mounted');

    appState = { tag: 'CorruptedAfterRefresh' };
    appScope = 's2';
    assert(app.refresh() === false, 'refresh() returns false on corrupted state');
    assert(appErrors.length === 1 && appErrors[0].phase === 'read', 'refresh() reported read error');
    assert(app.state().tag === 'Cards', 'surface state preserved after failed refresh()');

    // Invalid intent / JSON string intent rejected in mountApplication & mountSurface.
    appState = { tag: 'Cards' };
    appScope = 's1';
    assert(app.refresh() === true, 'recovery refresh succeeds');
    app.dispatch({ tag: 'BogusIntent' });
    app.dispatch('{"tag":"PickRows"}');
    assert(appErrors.filter(e => e.phase === 'commit').length === 2, 'invalid and string intents rejected on commit');
    assert(appState.tag === 'Cards', 'state unchanged on invalid intents');
    app.detach();
    env.cleanupRoot(root);

    // 3) Compiled module with non-"Intent" choice name (only decodeState/decodeIntent exported, no validateState/validateIntent).
    const customChoiceErrors = [];
    const customChoiceMod = makeV3Module({
      intentTags: { Step: 1 },
      initialStateFn: () => ({ tag: 'Ready' }),
      updateFn: (s, e) => (e.tag === 'Step' ? { tag: 'Ready' } : s),
      renderFn: m => makeFrame([
        { kind: 'button', key: '@step', label: 'Step', text: 'Step', disabled: false, bindingSlot: 0 },
      ], [
        { slot: 0, key: '@step', event: 'activate', intent: m.badBinding ? { tag: 'BadStep' } : { tag: 'Step' } },
      ]),
    });
    delete customChoiceMod.validateIntent;
    customChoiceMod.decodeState = s => {
      if (!s || typeof s !== 'object' || s.tag !== 'Ready') throw new Error('expected Mode state');
      return s;
    };
    customChoiceMod.decodeIntent = e => {
      if (!e || typeof e !== 'object' || e.tag !== 'Step') throw new Error('expected Action intent');
      return e;
    };
    assertThrows(
      () => mountSurface(root, customChoiceMod, makeHostOpts(env, {
        initialState: { tag: 'BadMode' },
        initialModel: { badBinding: false },
      })),
      'expected Mode state',
      'decodeState fallback validates custom state type',
    );
    const customSurf = mountSurface(root, customChoiceMod, makeHostOpts(env, {
      initialModel: { badBinding: true },
      onError: (err, phase) => customChoiceErrors.push({ phase, msg: err.message }),
    }));
    root.querySelector('button').click();
    assert(customChoiceErrors.some(e => e.phase === 'intent' && e.msg.includes('expected Action intent')), 'decodeIntent fallback validates binding intent');
    assertThrows(() => customSurf.dispatch('{"tag":"Step"}'), 'expected object for intent', 'internalDispatch rejects JSON string with decodeIntent');
    assertThrows(() => customSurf.dispatch({ tag: 'BadStep' }), 'expected Action intent', 'internalDispatch rejects invalid object with decodeIntent');
    customSurf.detach();
    env.cleanupRoot(root);

    // 4) Object-form SlotAdapter { mount, update } calls adapter.update(ctx) without remounting, and falls back to cleanup on error.
    let mountCount = 0;
    let cleanupCount = 0;
    const updates = [];
    const slotErrs = [];
    let throwOnUpdate = false;
    const slotObjMod = makeV3Module({
      renderFn: m => makeFrame([
        { kind: 'slot', key: '@card', slotName: 'detailCard', slotParam: m.param },
      ], []),
    });
    const slotSurf = mountSurface(root, slotObjMod, makeHostOpts(env, {
      initialModel: { param: 'p1' },
      slots: {
        detailCard: {
          mount(slotEl, ctx) {
            mountCount++;
            slotEl.textContent = `mounted:${ctx.param}`;
            return () => { cleanupCount++; };
          },
          update(ctx) {
            updates.push(ctx.param);
            if (throwOnUpdate) throw new Error('adapter update boom');
          },
        },
      },
      onError: (err, phase) => slotErrs.push({ phase, msg: err.message }),
    }));
    assert(mountCount === 1 && updates.length === 0, 'slot mounted once initially');

    slotSurf.setModel({ param: 'p2' });
    await env.flushRaf();
    assert(mountCount === 1 && cleanupCount === 0, 'slot NOT torn down or remounted when adapter.update present');
    assert(updates.join(',') === 'p2', 'adapter.update invoked with new param');

    throwOnUpdate = true;
    slotSurf.setModel({ param: 'p3' });
    await env.flushRaf();
    assert(cleanupCount === 1, 'cleanup ran after adapter.update threw');
    assert(slotErrs.length === 1 && slotErrs[0].phase === 'slot', 'adapter.update throw reported in slot phase');
    assert(root.children[0].childNodes.length === 0, 'slot DOM cleared after adapter.update error');

    throwOnUpdate = false;
    slotSurf.setModel({ param: 'p4' });
    await env.flushRaf();
    assert(mountCount === 2, 'slot cleanly remounts after prior update error');
    slotSurf.detach();
    assert(cleanupCount === 2, 'cleanup ran on detach after remount');
    env.cleanupRoot(root);
  });

  let passed = 0;
  for (const t of tests) {
    await t.fn();
    passed++;
  }
  return { passed, total: tests.length };
}

const isGjsCli = typeof document === 'undefined';
if (isGjsCli) {
  runHostTests().then(res => {
    print(`PASS: ${res.passed}/${res.total} host_test.mjs tests passed (gjs)`);
  }).catch(err => {
    printerr(`FAIL: ${err && err.message ? err.message : err}\n${err && err.stack ? err.stack : ''}`);
    imports.system.exit(1);
  });
}
