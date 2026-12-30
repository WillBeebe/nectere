package server

import (
	"encoding/json"
	"html"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSoundPicker(t *testing.T) {
	runJSHarness(t, "sound-picker", []string{"assets/js/03_sound_picker.js"}, false, `
const fields={}, writes=[], changes=[];
const get=id=>fields[id] ||= {hidden:false,textContent:''};
globalThis.document={getElementById:get,hidden:false};
let stored='unknown';
globalThis.localStorage={
  getItem(k){assert(k==='nectere.soundStyle','read only sound preference');return stored},
  setItem(k,v){writes.push([k,v]);stored=v}
};
`, `
const {bind,caption}=window.__nectere.soundPicker;
const pref=get('pref-sound-style'), replayPicker=get('replay-sound-style');
const read=get('tape-read-text'), label=get('tape-read-label');
const change=(node,value)=>{node.value=value;node.onchange()};
const init=()=>bind(mode=>changes.push(mode));
read.checked=true;
assert(init()==='classic' && pref.value==='classic' && replayPicker.onchange===undefined && label.hidden && !read.checked,
  'invalid preference falls back to Classic, no private permission, no replay picker wired');
change(pref,'symphony');
assert(pref.value==='symphony' && label.hidden,'settings picker sets symphony style');
change(pref,'spoken');
assert(pref.value==='spoken' && !label.hidden && !read.checked,'Spoken makes private reading opt-in');
read.checked=true;
assert(init()==='spoken' && !read.checked && changes.join()==='symphony,spoken','restoring a style cannot enable audio');
change(pref,'unrecognized');
assert(pref.value==='spoken' && changes.length===2,'invalid option ignored');

const board=get('board-caption'), replay=get('replay-caption'), tape=get('tape-caption');
const cleared=()=>[board,replay,tape].every(n=>n.hidden && !n.textContent);
const secret='<b>private</b>';
caption('Public');
assert(board.textContent==='Public' && replay.hidden && tape.hidden,'board caption');
get('replay').open=true;
get('tape').hidden=true;
caption('Activity');
assert(replay.textContent==='Activity' && !board.textContent && tape.hidden,'replay caption replaces board');
caption(secret,true);
assert(cleared(),'private narration never enters activity');
get('replay-activity-view').hidden=true;
get('tape').hidden=false;
get('tape-player').hidden=true;
caption(secret,true);
assert(cleared(),'locked private player rejects captions');
get('tape-player').hidden=false;
caption(secret,true);
assert(!tape.hidden && tape.textContent===secret && !tape.innerHTML && board.hidden && replay.hidden,
  'private text renders literally in unlocked tape only');
caption('');
assert(cleared(),'explicit reset clears all text');
get('replay').open=false;
caption(secret,true);
assert(cleared(),'late private speech cannot enter board after close');
document.hidden=true;
caption('hidden');
assert(cleared(),'no captions in hidden tab');
assert(JSON.stringify(writes)===JSON.stringify([['nectere.soundStyle','symphony'],['nectere.soundStyle','spoken']]),
  'only chosen style names are persisted');
globalThis.localStorage={getItem(){throw Error('blocked')},setItem(){throw Error('blocked')}};
assert(init()==='classic','blocked storage defaults to Classic');
change(pref,'symphony');
assert(pref.value==='symphony' && changes.at(-1)==='symphony','styles work without storage');

// Coalesced rAF word scroll (no sync reflow on word boundary; cancelled on clear/hide).
let rafId = 0, rafCbs = new Map(), cancelled = [], scrolls = 0, layoutReads = 0;
globalThis.requestAnimationFrame = fn => { const id = ++rafId; rafCbs.set(id, fn); return id; };
globalThis.cancelAnimationFrame = id => { cancelled.push(id); rafCbs.delete(id); };
globalThis.document.hidden = false;
globalThis.document.createElement = tag => ({
  tagName: tag, textContent: '', isConnected: true,
  scrollIntoView() { scrolls++; },
});
const box = get('board-caption');
box.replaceChildren = (...kids) => { box._kids = kids; };
Object.defineProperty(box, 'scrollHeight', { get() { layoutReads++; return 200; }, configurable: true });
Object.defineProperty(box, 'clientHeight', { get() { layoutReads++; return 50; }, configurable: true });
get('replay').open = false;
const {word} = window.__nectere.soundPicker;
caption('alpha beta gamma');
word(0, 5);
word(6, 4);
word(11, 5);
assert(layoutReads === 0 && scrolls === 0 && rafCbs.size === 1, 'word boundaries coalesce into one rAF with zero sync layout read');
const [[, runRaf]] = rafCbs.entries();
rafCbs.clear();
runRaf();
assert(scrolls === 1 && layoutReads === 2, 'single rAF triggers one scroll check');
word(0, 5);
assert(rafCbs.size === 1, 'scheduled second scroll rAF');
caption('');
assert(rafCbs.size === 0 && cancelled.length >= 1, 'caption clear cancels pending scroll rAF');
caption('delta epsilon');
word(0, 5);
globalThis.document.hidden = true;
caption('delta epsilon');
assert(rafCbs.size === 0 && scrolls === 1, 'hide cancels pending scroll rAF');
`)
}

func TestCustomPickerAdapterAndCSS(t *testing.T) {
	cssRaw, err := fs.ReadFile(embeddedAssets, "assets/styles.css")
	if err != nil {
		t.Fatalf("read embedded styles.css: %v", err)
	}
	cssText := string(cssRaw)
	for _, want := range []string{
		"select.picker-native",
		".choiceTrigger",
		".picker10",
		`.picker10 [role="option"]`,
		"min-height: calc(36px * var(--ui-scale))",
		"min-height: calc(44px * var(--ui-scale))",
		`[aria-selected="true"]`,
		"var(--seg-active-bg)",
		"var(--seg-active-fg)",
		`.picker10 [role="option"].hot`,
		`html[data-forced-colors="1"]`,
		"ButtonText",
		"HighlightText",
		"pref-sound-style",
		"replay-source",
		"replay-speed",
		"tape-call",
		"tape-mix",
		"tape-timing",
		"tape-speed",
		"model-select",
		"peers-msg-to",
		"peers-msg-intent",
		"qi-select",
		"flight-trial",
	} {
		if !strings.Contains(cssText, want) {
			t.Fatalf("styles.css missing Stage 6 picker CSS rule/token %q", want)
		}
	}

	planCSSRaw, err := fs.ReadFile(embeddedAssets, "assets/plan.css")
	if err != nil {
		t.Fatalf("read embedded plan.css: %v", err)
	}
	planCSS := strings.Join(strings.Fields(string(planCSSRaw)), " ")
	if !strings.Contains(planCSS, ".replay-head form button { font-size: 22px; }") {
		t.Fatalf("plan.css must narrow 22px replay-head close button rule to .replay-head form button")
	}
	if strings.Contains(planCSS, ".replay-head button {") {
		t.Fatalf("plan.css must not retain broad .replay-head button rule that overrides #replay-source trigger")
	}

	var foundUI, foundCore bool
	for _, fam := range appJSManifest {
		if fam.name == "ui" {
			for _, mod := range fam.modules {
				if mod == "assets/js/03_picker.js" {
					foundUI = true
					break
				}
			}
		}
	}
	for _, fam := range appJSChunkManifest {
		if fam.name == "app-core.js" {
			for _, mod := range fam.modules {
				if mod == "assets/js/03_picker.js" {
					foundCore = true
					break
				}
			}
		}
	}
	if !foundUI || !foundCore {
		t.Fatalf("03_picker.js manifest registration missing: ui=%v app-core=%v", foundUI, foundCore)
	}

	prelude := `
function assert(cond, msg) { if (!cond) throw new Error('ASSERT FAILED: ' + msg); }
const idMap = new Map();
let activeEl = null;
let rectTop = 100;
let rectBottom = 134;
let rectWidth = 220;
let scrollY = 0;

function matchSimple(el, sel) {
  if (!el || el.nodeType !== 1) return false;
  sel = sel.trim();
  if (!sel) return false;
  if (sel.includes(',')) return sel.split(',').some(p => matchSimple(el, p));
  let rem = sel;
  const tagM = rem.match(/^([a-zA-Z0-9_-]+)/);
  if (tagM) {
    if (String(el.tagName || '').toLowerCase() !== tagM[1].toLowerCase()) return false;
    rem = rem.slice(tagM[0].length);
  }
  while (rem.length) {
    if (rem[0] === '#') {
      const m = rem.slice(1).match(/^([a-zA-Z0-9_-]+)/);
      if (!m || el.id !== m[1]) return false;
      rem = rem.slice(1 + m[0].length);
    } else if (rem[0] === '.') {
      const m = rem.slice(1).match(/^([a-zA-Z0-9_-]+)/);
      if (!m || !el.classList.contains(m[1])) return false;
      rem = rem.slice(1 + m[0].length);
    } else if (rem[0] === '[') {
      const end = rem.indexOf(']');
      if (end < 0) return false;
      const body = rem.slice(1, end);
      const eq = body.indexOf('=');
      if (eq < 0) {
        if (!el.hasAttribute(body)) return false;
      } else {
        const k = body.slice(0, eq).trim();
        const v = body.slice(eq + 1).trim().replace(/^["']|["']$/g, '');
        if (el.getAttribute(k) !== v) return false;
      }
      rem = rem.slice(end + 1);
    } else {
      return false;
    }
  }
  return true;
}

// Node's own Event has read-only target, currentTarget and defaultPrevented,
// which this fake DOM assigns during dispatch.
globalThis.Event = class FakeEvent {
  constructor(type, init = {}) { this.type = type; this.bubbles = !!init.bubbles; this.target = null; }
};

class FakeEventTarget {
  constructor() { this._l = new Map(); }
  addEventListener(type, fn, opts) {
    if (typeof fn !== 'function') return;
    const cap = typeof opts === 'boolean' ? opts : Boolean(opts && opts.capture);
    const list = this._l.get(type) || [];
    list.push({ fn, cap, once: Boolean(opts && opts.once) });
    this._l.set(type, list);
  }
  removeEventListener(type, fn) {
    const list = this._l.get(type);
    if (!list) return;
    this._l.set(type, list.filter(x => x.fn !== fn));
  }
  dispatchEvent(ev) {
    if (!ev || typeof ev !== 'object') ev = { type: String(ev) };
    if (ev.target == null) ev.target = this;
    ev.defaultPrevented = false;
    ev.preventDefault = () => { ev.defaultPrevented = true; };
    ev._stop = false;
    ev._stopImm = false;
    ev.stopPropagation = () => { ev._stop = true; };
    ev.stopImmediatePropagation = () => { ev._stop = true; ev._stopImm = true; };
    const path = [];
    let cur = this;
    while (cur) { path.push(cur); cur = cur.parentNode || null; }
    if (this !== globalThis.document) path.push(globalThis.document);
    if (this !== globalThis) path.push(globalThis);
    for (let i = path.length - 1; i >= 0; i--) {
      const node = path[i];
      ev.currentTarget = node;
      const list = [...(node._l?.get(ev.type) || [])];
      for (const h of list) {
        if (!h.cap) continue;
        h.fn.call(node, ev);
        if (h.once) node.removeEventListener(ev.type, h.fn);
        if (ev._stopImm) return !ev.defaultPrevented;
      }
      if (ev._stop) return !ev.defaultPrevented;
    }
    for (let i = 0; i < path.length; i++) {
      if (i > 0 && !ev.bubbles) break;
      const node = path[i];
      ev.currentTarget = node;
      const list = [...(node._l?.get(ev.type) || [])];
      for (const h of list) {
        if (h.cap) continue;
        h.fn.call(node, ev);
        if (h.once) node.removeEventListener(ev.type, h.fn);
        if (ev._stopImm) return !ev.defaultPrevented;
      }
      if (i === 0 && typeof node['on' + ev.type] === 'function') {
        node['on' + ev.type](ev);
      }
      if (ev._stop) return !ev.defaultPrevented;
    }
    return !ev.defaultPrevented;
  }
}

class FakeClassList {
  constructor(el) { this.el = el; this.set = new Set(); }
  _sync() { this.el._attrs.set('class', Array.from(this.set).join(' ')); }
  add(...names) { for (const n of names) if (n) this.set.add(n); this._sync(); }
  remove(...names) { for (const n of names) this.set.delete(n); this._sync(); }
  toggle(n, force) {
    const has = force === undefined ? !this.set.has(n) : Boolean(force);
    if (has) this.set.add(n); else this.set.delete(n);
    this._sync();
    return has;
  }
  contains(n) { return this.set.has(n); }
}

class FakeEl extends FakeEventTarget {
  constructor(tag) {
    super();
    this.tagName = String(tag).toUpperCase();
    this.nodeType = 1;
    this.children = [];
    this.parentNode = null;
    this._attrs = new Map();
    this.classList = new FakeClassList(this);
    this.style = {};
    this.dataset = new Proxy({}, {
      get: (_, p) => this._attrs.get('data-' + String(p).replace(/[A-Z]/g, m => '-' + m.toLowerCase())),
      set: (_, p, v) => { this.setAttribute('data-' + String(p).replace(/[A-Z]/g, m => '-' + m.toLowerCase()), String(v)); return true; },
    });
    this._text = '';
    this._innerHTML = '';
    this._disabled = false;
    this._hidden = false;
    this._value = '';
    this._selectedIdx = -1;
    this._selectionDirty = false;
    this.scrollTop = 0;
    this.clientHeight = 160;
    this._intrinsicScrollWidth = 140;
    this.scrollHeight = 160;
    this.offsetHeight = 140;
  }
  get scrollWidth() {
    const w = this.style && typeof this.style.width === 'string' ? this.style.width : '';
    if (w.endsWith('px')) {
      const px = parseFloat(w);
      if (Number.isFinite(px)) return Math.max(this._intrinsicScrollWidth, Math.max(0, px - 2));
    }
    return this._intrinsicScrollWidth;
  }
  set scrollWidth(v) {
    this._intrinsicScrollWidth = Number(v) || 0;
  }
  _findEnclosingSelect() {
    let cur = this;
    while (cur) {
      if (cur.tagName === 'SELECT') return cur;
      cur = cur.parentNode;
    }
    return null;
  }
  _syncSelectOptions(forceReset = false) {
    if (this.tagName !== 'SELECT') return;
    const opts = this.options;
    if (!opts.length) {
      this._selectedIdx = -1;
      this._selectionDirty = false;
      return;
    }
    if (!forceReset && this._selectedIdx >= 0 && this._selectedIdx < opts.length) return;
    if (!forceReset && this._selectionDirty) return;
    let pick = -1;
    for (let i = opts.length - 1; i >= 0; i -= 1) {
      if (opts[i].selected || opts[i].hasAttribute('selected')) { pick = i; break; }
    }
    if (pick < 0) pick = opts.findIndex((o) => !o.disabled && !(o.parentNode?.tagName === 'OPTGROUP' && o.parentNode.disabled));
    this._selectedIdx = pick;
  }
  get isConnected() {
    let cur = this;
    while (cur) {
      if (cur === docRoot) return true;
      cur = cur.parentNode;
    }
    return false;
  }
  get nextSibling() {
    if (!this.parentNode) return null;
    const i = this.parentNode.children.indexOf(this);
    return (i >= 0 && i + 1 < this.parentNode.children.length) ? this.parentNode.children[i + 1] : null;
  }
  get className() { return Array.from(this.classList.set).join(' '); }
  set className(v) {
    this.classList.set = new Set(String(v || '').split(/\s+/).filter(Boolean));
    this.classList._sync();
  }
  get id() { return this._attrs.get('id') || ''; }
  set id(v) {
    if (this._attrs.get('id')) idMap.delete(this._attrs.get('id'));
    if (v) { this._attrs.set('id', String(v)); idMap.set(String(v), this); }
    else this._attrs.delete('id');
  }
  get disabled() { return this._disabled; }
  set disabled(v) {
    this._disabled = Boolean(v);
    if (this._disabled) this._attrs.set('disabled', ''); else this._attrs.delete('disabled');
  }
  get hidden() { return this._hidden; }
  set hidden(v) {
    this._hidden = Boolean(v);
    if (this._hidden) this._attrs.set('hidden', ''); else this._attrs.delete('hidden');
  }
  get title() { return this._attrs.get('title') || ''; }
  set title(v) { if (v) this._attrs.set('title', String(v)); else this._attrs.delete('title'); }
  get open() { return this._attrs.has('open'); }
  set open(v) { if (v) this._attrs.set('open', ''); else this._attrs.delete('open'); }
  setAttribute(k, v) {
    if (k === 'id') { this.id = v; return; }
    if (k === 'class') { this.className = v; return; }
    if (k === 'disabled') this._disabled = true;
    if (k === 'hidden') this._hidden = true;
    this._attrs.set(k, String(v));
  }
  getAttribute(k) { return this._attrs.has(k) ? this._attrs.get(k) : null; }
  hasAttribute(k) { return this._attrs.has(k); }
  removeAttribute(k) {
    if (k === 'disabled') this._disabled = false;
    if (k === 'hidden') this._hidden = false;
    this._attrs.delete(k);
  }
  appendChild(c) {
    if (!c) return c;
    if (c.parentNode) c.parentNode.removeChild(c);
    c.parentNode = this;
    this.children.push(c);
    this._findEnclosingSelect()?._syncSelectOptions(false);
    return c;
  }
  insertBefore(c, ref) {
    if (!c) return c;
    if (c.parentNode) c.parentNode.removeChild(c);
    c.parentNode = this;
    const i = ref ? this.children.indexOf(ref) : -1;
    if (i >= 0) this.children.splice(i, 0, c);
    else this.children.push(c);
    this._findEnclosingSelect()?._syncSelectOptions(false);
    return c;
  }
  removeChild(c) {
    const i = this.children.indexOf(c);
    if (i >= 0) {
      this.children.splice(i, 1);
      c.parentNode = null;
      const sel = this._findEnclosingSelect();
      if (sel && sel._selectedIdx >= sel.options.length) sel._syncSelectOptions(true);
    }
    return c;
  }
  remove() { if (this.parentNode) this.parentNode.removeChild(this); }
  append(...kids) { for (const k of kids) this.appendChild(k); }
  replaceChildren(...kids) {
    for (const c of [...this.children]) this.removeChild(c);
    if (this.tagName === 'SELECT') {
      this._selectedIdx = -1;
      this._selectionDirty = false;
    }
    for (const k of kids) this.appendChild(k);
    this._findEnclosingSelect()?._syncSelectOptions(true);
  }
  contains(node) {
    let cur = node;
    while (cur) { if (cur === this) return true; cur = cur.parentNode; }
    return false;
  }
  closest(sel) {
    let cur = this;
    while (cur && cur.nodeType === 1) { if (matchSimple(cur, sel)) return cur; cur = cur.parentNode; }
    return null;
  }
  matches(sel) { return matchSimple(this, sel); }
  querySelectorAll(sel) {
    const out = [];
    const walk = (n) => {
      for (const c of n.children || []) {
        if (matchSimple(c, sel)) out.push(c);
        walk(c);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  get textContent() {
    if (this.children.length) return this.children.map(c => c.textContent).join('');
    return this._text;
  }
  set textContent(v) {
    this.children = [];
    this._text = String(v ?? '');
  }
  get innerHTML() { return this._innerHTML; }
  set innerHTML(html) {
    this._innerHTML = String(html || '');
    if (this.tagName === 'DIV' && this._innerHTML.includes('role="option"')) {
      this.children = [];
      const re = /<(div)\b([^>]*)>([\s\S]*?)<\/div>/g;
      let m;
      while ((m = re.exec(this._innerHTML))) {
        const node = document.createElement('div');
        const attrs = m[2];
        const attrRe = /([a-zA-Z0-9_-]+)(?:="([^"]*)")?/g;
        let am;
        while ((am = attrRe.exec(attrs))) {
          node.setAttribute(am[1], am[2] !== undefined ? am[2].replace(/&quot;/g, '"').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&#39;/g, "'") : '');
        }
        const inner = m[3];
        if (inner.includes('class="optionMain"')) {
          const mainM = inner.match(/class="optionMain">([\s\S]*?)<\/span>/);
          const spanMain = document.createElement('span');
          spanMain.className = 'optionMain';
          spanMain.textContent = mainM ? mainM[1].replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'") : '';
          const spanMark = document.createElement('span');
          spanMark.className = 'chosenMark';
          if (inner.includes('<svg')) spanMark.innerHTML = '<svg></svg>';
          node.appendChild(spanMain);
          node.appendChild(spanMark);
        } else {
          node.textContent = inner.replace(/<[^>]+>/g, '');
        }
        this.appendChild(node);
      }
      this.scrollHeight = Math.max(40, this.children.length * 38);
    } else if (!this._innerHTML) {
      this.children = [];
    }
  }
  get options() {
    if (this.tagName !== 'SELECT') return undefined;
    return this.querySelectorAll('option');
  }
  add(opt) { this.appendChild(opt); }
  get value() {
    if (this.tagName !== 'SELECT') return this._value;
    const opts = this.options;
    if (this._selectedIdx >= 0 && this._selectedIdx < opts.length) return opts[this._selectedIdx].value;
    return '';
  }
  set value(v) {
    const s = String(v ?? '');
    this._value = s;
    if (this.tagName === 'SELECT') {
      const idx = this.options.findIndex(o => o.value === s);
      this._selectedIdx = idx;
      this._selectionDirty = true;
    }
  }
  get selectedIndex() {
    if (this.tagName !== 'SELECT') return -1;
    const opts = this.options;
    return (this._selectedIdx >= 0 && this._selectedIdx < opts.length) ? this._selectedIdx : -1;
  }
  set selectedIndex(i) {
    const opts = this.options;
    this._selectionDirty = true;
    if (i >= 0 && i < opts.length) {
      this._selectedIdx = i;
      this._value = opts[i].value;
    } else {
      this._selectedIdx = -1;
    }
  }
  getBoundingClientRect() {
    return { top: rectTop - scrollY, bottom: rectBottom - scrollY, left: 40, right: 40 + rectWidth, width: rectWidth, height: 34 };
  }
  focus() { activeEl = this; }
  click() { this.dispatchEvent({ type: 'click', bubbles: true, target: this }); }
  scrollIntoView() {}
}

class FakeSelectElement extends FakeEl { constructor() { super('select'); } }
globalThis.HTMLSelectElement = FakeSelectElement;
class FakeOptionElement extends FakeEl {
  constructor(text = '', value = undefined) {
    super('option');
    this.textContent = text;
    this._optVal = value !== undefined ? String(value) : String(text);
  }
  get value() { return this._optVal; }
  set value(v) { this._optVal = String(v); }
}
globalThis.Option = function(text, value) { return new FakeOptionElement(text, value); };

const docRoot = new FakeEl('html');
const docBody = new FakeEl('body');
docRoot.appendChild(docBody);

const docTarget = new FakeEventTarget();
globalThis.document = Object.assign(docTarget, {
  documentElement: docRoot,
  body: docBody,
  readyState: 'complete',
  get activeElement() { return activeEl; },
  createElement(tag) { return String(tag).toLowerCase() === 'select' ? new FakeSelectElement() : (String(tag).toLowerCase() === 'option' ? new FakeOptionElement() : new FakeEl(tag)); },
  createElementNS(ns, tag) { return new FakeEl(tag); },
  getElementById(id) { return idMap.get(id) || null; },
  querySelector(sel) { return docRoot.querySelector(sel); },
  querySelectorAll(sel) { return docRoot.querySelectorAll(sel); },
});

const winListeners = new Map();
globalThis.window = globalThis;
globalThis.location = { search: '', href: 'http://localhost/', protocol: 'http:' };
globalThis.fetch = () => Promise.resolve({ ok: true, json: async () => ({}) });
globalThis.innerWidth = 1024;
globalThis.innerHeight = 768;
globalThis.addEventListener = (t, fn, c) => docTarget.addEventListener.call(globalThis, t, fn, c);
globalThis.removeEventListener = (t, fn) => docTarget.removeEventListener.call(globalThis, t, fn);
globalThis.dispatchEvent = (ev) => {
  for (const h of [...(globalThis._l?.get(ev.type) || [])]) h.fn.call(globalThis, ev);
  return true;
};
globalThis._l = winListeners;

const activeObservers = [];
globalThis.MutationObserver = class {
  constructor(cb) { this.cb = cb; activeObservers.push(this); }
  observe(target) { this.target = target; }
  disconnect() {}
  trigger() { this.cb([{ target: this.target, addedNodes: [] }]); }
};
let forcedColorsOn = false;
let forcedListener = null;
globalThis.matchMedia = (q) => ({
  matches: q.includes('forced-colors') ? forcedColorsOn : false,
  addEventListener: (_, fn) => { forcedListener = fn; },
});
globalThis.CSS = { escape: (s) => s };
globalThis.performance = { now: () => Date.now() };
globalThis.localStorage = { _m: new Map(), getItem(k) { return this._m.get(k) || null; }, setItem(k, v) { this._m.set(k, String(v)); } };
`

	script := `
const N = window.__nectere;
function mkSelect(id, cls, optsSpec, extra) {
  const s = document.createElement('select');
  if (id) s.id = id;
  if (cls) s.className = cls;
  if (extra) Object.assign(s, extra);
  for (const spec of optsSpec) {
    if (spec.group) {
      const og = document.createElement('optgroup');
      og.setAttribute('label', spec.group);
      for (const it of spec.items) {
        const o = new Option(it.label, it.value);
        if (it.disabled) o.disabled = true;
        og.appendChild(o);
      }
      s.appendChild(og);
    } else {
      const o = new Option(spec.label, spec.value);
      if (spec.disabled) o.disabled = true;
      s.appendChild(o);
    }
  }
  return s;
}

const form = document.createElement('div');
document.body.appendChild(form);
const lbl = document.createElement('label');
lbl.setAttribute('for', 'pref-sound-style');
lbl.textContent = 'Sound';
form.appendChild(lbl);

const soundOpts = [
  { group: 'Gentle', items: [{ value: 'chime', label: 'Chime' }, { value: 'bell', label: 'Bell', disabled: true }] },
  { group: 'Alert', items: [{ value: 'glitch', label: 'Glitch' }, { value: 'pulse', label: 'Pulse' }] },
];
const selSound = mkSelect('pref-sound-style', '', soundOpts);
form.appendChild(selSound);

const dlg = document.createElement('dialog');
dlg.id = 'replay';
dlg.open = true;
document.body.appendChild(dlg);
const selReplaySrc = mkSelect('replay-source', '', [{ value: 'swarm', label: 'Swarm · S1' }, { value: 'run-2', label: 'Run 2' }]);
const selReplaySpd = mkSelect('replay-speed', '', [{ value: '1', label: '1x' }, { value: '2', label: '2x' }]);
const selTapeCall = mkSelect('tape-call', '', [{ value: '', label: 'All calls' }, { value: 'c1', label: 'worker · c1' }]);
const selTapeMix = mkSelect('tape-mix', '', [{ value: 'both', label: 'Voice + foley' }]);
const selTapeTim = mkSelect('tape-timing', '', [{ value: 'wall', label: 'Wall' }]);
const selTapeSpd = mkSelect('tape-speed', '', [{ value: '1', label: '1x' }]);
const selFlight = mkSelect('', 'flight-trial', [{ value: 't1', label: 'Trial 1' }]);
dlg.append(selReplaySrc, selReplaySpd, selTapeCall, selTapeMix, selTapeTim, selTapeSpd, selFlight);

const selModel = mkSelect('', 'model-select', [{ value: 'auto', label: 'Auto' }]);
selModel.setAttribute('data-mem-model', 'w-1');
const selPeerTo = mkSelect('peers-msg-to', '', [{ value: 'all', label: 'All peers' }, { value: 'swm-2', label: 'Peer 2' }]);
const selPeerIntent = mkSelect('peers-msg-intent', '', [{ value: 'fyi', label: 'FYI' }, { value: 'handoff', label: 'Handoff' }]);
const selQI = mkSelect('', 'qi-select', [{ value: 'unresolved', label: 'Unresolved' }, { value: 'all', label: 'All' }]);
const selUnrelated = mkSelect('unrelated-select', '', [{ value: 'a', label: 'A' }]);
form.append(selModel, selPeerTo, selPeerIntent, selQI, selUnrelated);

const enhancedCount = N.picker.scan(document);
assert(enhancedCount === 12, 'expected all 12 main-UI selects enhanced, got ' + enhancedCount);
assert(N.picker.isEnhanced(selSound) && N.picker.isEnhanced(selQI) && !N.picker.isEnhanced(selUnrelated), 'select enhancement scoping');

assert(selSound.classList.contains('picker-native') && selSound.getAttribute('tabindex') === '-1' && selSound.getAttribute('aria-hidden') === 'true', 'native select hidden cleanly');
const trigSound = N.picker.getTrigger(selSound);
const trigQI = N.picker.getTrigger(selQI);
assert(trigSound.tagName === 'BUTTON' && trigSound.getAttribute('aria-haspopup') === 'listbox' && trigSound.getAttribute('aria-expanded') === 'false', 'trigger ARIA');
assert(trigSound.getAttribute('aria-label') === 'Sound: Chime', 'label[for] + selected text in aria-label: ' + trigSound.getAttribute('aria-label'));
assert(!trigQI.classList.contains('qi-select') && trigQI.getAttribute('data-picker-role') === 'qi-select', '.qi-select kept off button, uses data-picker-role');

lbl.click();
assert(activeEl === trigSound, 'clicking label[for] moves focus to trigger');

trigSound.click();
assert(N.picker.isOpen(), 'picker opens on trigger click');
assert(trigSound.getAttribute('aria-expanded') === 'true', 'aria-expanded=true when open');
const box1 = document.body.querySelector('.picker10');
assert(box1 && box1.parentNode === document.body, 'main UI picker portals to document.body');
assert(box1.id && trigSound.getAttribute('aria-controls') === box1.id, 'aria-controls matches listbox id');
assert(box1.getAttribute('role') === 'listbox', 'listbox role');
const groups = box1.querySelectorAll('.picker10-group');
assert(groups.length === 2, 'optgroup headers rendered');
const optRows = box1.querySelectorAll('[role="option"]');
assert(optRows.length === 4 && optRows[0].getAttribute('aria-selected') === 'true' && optRows[1].getAttribute('aria-disabled') === 'true', 'options + disabled aria');
assert(box1.getAttribute('aria-activedescendant') === optRows[0].id, 'initial activedescendant');

document.dispatchEvent({ type: 'keydown', key: 'ArrowDown', target: box1, bubbles: true });
assert(box1.getAttribute('aria-activedescendant') === optRows[2].id && optRows[2].classList.contains('hot'), 'ArrowDown skips disabled Bell -> Glitch');
document.dispatchEvent({ type: 'keydown', key: 'End', target: box1, bubbles: true });
assert(box1.getAttribute('aria-activedescendant') === optRows[3].id, 'End moves to last enabled option');
document.dispatchEvent({ type: 'keydown', key: 'Home', target: box1, bubbles: true });
assert(box1.getAttribute('aria-activedescendant') === optRows[0].id, 'Home moves to first enabled option');
document.dispatchEvent({ type: 'keydown', key: 'g', target: box1, bubbles: true });
assert(box1.getAttribute('aria-activedescendant') === optRows[2].id, 'type-ahead finds Glitch');
document.dispatchEvent({ type: 'keydown', key: 'Escape', target: box1, bubbles: true });
assert(!N.picker.isOpen() && selSound.value === 'chime' && activeEl === trigSound, 'Escape closes, keeps value, restores focus');

let soundChanges = 0;
selSound.addEventListener('change', () => { soundChanges++; });
trigSound.focus();
document.dispatchEvent({ type: 'keydown', key: 'ArrowDown', target: trigSound, bubbles: true });
assert(N.picker.isOpen(), 'ArrowDown on closed trigger opens picker');
const box2 = document.body.querySelector('.picker10');
document.dispatchEvent({ type: 'keydown', key: 'ArrowDown', target: box2, bubbles: true });
document.dispatchEvent({ type: 'keydown', key: ' ', target: box2, bubbles: true });
assert(!N.picker.isOpen() && selSound.value === 'glitch' && soundChanges === 1, 'Space commits option + dispatches change');
assert(trigSound.querySelector('.triggerText').textContent === 'Glitch', 'trigger text synced after commit');

trigSound.click();
const box3 = document.body.querySelector('.picker10');
box3.querySelectorAll('[role="option"]')[1].click();
assert(N.picker.isOpen() && selSound.value === 'glitch', 'disabled option ignores click');

const trigPeer = N.picker.getTrigger(selPeerIntent);
trigPeer.click();
assert(document.body.querySelectorAll('.picker10').length === 1, 'only one picker open at a time');
assert(trigSound.getAttribute('aria-expanded') === 'false', 'previous trigger collapsed');
document.dispatchEvent({ type: 'keydown', key: 'Tab', target: document.body.querySelector('.picker10'), bubbles: true });
assert(!N.picker.isOpen() && activeEl === trigPeer, 'Tab closes picker and returns focus for natural tab advance');

rectTop = 700; rectBottom = 734;
const trigReplay = N.picker.getTrigger(selReplaySrc);
trigReplay.click();
const dlgBox = dlg.querySelector('.picker10');
assert(dlgBox && dlgBox.parentNode === dlg && !document.body.children.includes(dlgBox), 'select inside dialog[open] portals into dialog top layer');
assert(parseInt(dlgBox.style.top, 10) < rectTop && parseInt(dlgBox.style.top, 10) >= 12, 'menu flips above and clamps inside viewport: top=' + dlgBox.style.top);
scrollY = 20;
window.dispatchEvent({ type: 'scroll', target: document });
assert(N.picker.isOpen(), 'scroll within viewport keeps picker open and repositions');
scrollY = 0;
dlg.dispatchEvent({ type: 'close', target: dlg });
assert(!N.picker.isOpen(), 'dialog close event closes portalled picker');

rectTop = 100; rectBottom = 134;
trigPeer.click();
const outside = document.createElement('button');
document.body.appendChild(outside);
outside.focus();
document.dispatchEvent({ type: 'pointerdown', target: outside, bubbles: true });
assert(!N.picker.isOpen() && activeEl === outside, 'outside pointerdown closes picker without stealing focus');

trigPeer.click();
N.ui.closeAllPopovers();
assert(!N.picker.isOpen(), 'N.ui.closeAllPopovers closes open picker');

selReplaySrc.replaceChildren(new Option('Run 99', 'run-99'), new Option('Run 100', 'run-100'));
selReplaySrc.value = 'run-100';
assert(N.picker.getTrigger(selReplaySrc).querySelector('.triggerText').textContent === 'Run 100', 'wrapped select.value setter syncs trigger immediately');
selReplaySpd.disabled = true;
selFlight.hidden = true;
N.picker.sync(selReplaySpd);
N.picker.sync(selFlight);
assert(N.picker.getTrigger(selReplaySpd).disabled === true && N.picker.getTrigger(selFlight).hidden === true, 'disabled/hidden synced to triggers');
assert(typeof forcedListener === 'function', 'forced-colors listener bound');
forcedListener({ matches: true });
assert(document.documentElement.getAttribute('data-forced-colors') === '1', 'forced-colors toggles root attribute');
forcedListener({ matches: false });
assert(document.documentElement.getAttribute('data-forced-colors') === null, 'forced-colors clears root attribute');

// Cleared selection (selectedIndex = -1) and stale missing value must stay unselected,
// and committing an empty-value first option from -1 must select index 0 and emit change.
const trigTapeCall = N.picker.getTrigger(selTapeCall);
selTapeCall.setAttribute('aria-label', 'Agent call');
let tapeCallChanges = 0;
selTapeCall.addEventListener('change', () => { tapeCallChanges++; });
selTapeCall.selectedIndex = -1;
assert(selTapeCall.selectedIndex === -1 && selTapeCall.value === '', 'native selectedIndex=-1 clears value');
assert(trigTapeCall.querySelector('.triggerText').textContent === '', 'cleared select displays empty trigger text');
assert(trigTapeCall.getAttribute('aria-label') === 'Agent call', 'cleared select aria-label omits stale option label');
trigTapeCall.click();
const clearedBox = dlg.querySelector('.picker10');
const clearedRows = clearedBox.querySelectorAll('[role="option"]');
assert(clearedRows.every(r => r.getAttribute('aria-selected') === 'false'), 'no option is aria-selected when selectedIndex=-1');
assert(clearedRows.every(r => !r.querySelector('.chosenMark').innerHTML), 'no checkmark when selectedIndex=-1');
clearedRows[0].click();
assert(selTapeCall.selectedIndex === 0 && selTapeCall.value === '' && tapeCallChanges === 1, 'committing empty-value option from -1 selects index 0 and fires change');
assert(trigTapeCall.querySelector('.triggerText').textContent === 'All calls', 'trigger displays All calls after committing empty-value option');

// Re-committing already-selected index 0 must not emit change.
trigTapeCall.click();
dlg.querySelector('.picker10').querySelectorAll('[role="option"]')[0].click();
assert(selTapeCall.selectedIndex === 0 && tapeCallChanges === 1, 're-committing same empty-value index does not emit change');

// Restoring a stale missing value after option rebuild clears selection to -1.
selReplaySrc.setAttribute('aria-label', 'Source');
selReplaySrc.replaceChildren(new Option('Alpha', 'a'), new Option('Beta', 'b'));
selReplaySrc.value = 'stale-missing';
const trigReplaySrc = N.picker.getTrigger(selReplaySrc);
assert(selReplaySrc.selectedIndex === -1 && selReplaySrc.value === '', 'missing value sets selectedIndex=-1');
assert(trigReplaySrc.querySelector('.triggerText').textContent === '', 'missing value clears trigger text instead of showing Alpha');
assert(trigReplaySrc.getAttribute('aria-label') === 'Source', 'missing value aria-label has no Alpha fallback');
trigReplaySrc.click();
assert(dlg.querySelector('.picker10').querySelectorAll('[role="option"]').every(r => r.getAttribute('aria-selected') === 'false'), 'missing value keeps all options aria-selected=false');
N.picker.close(false);

// Duplicate-value options compare and commit by index without collapsing back to the first match.
const selDup = mkSelect('', 'flight-trial', [
  { value: 'dup', label: 'First Dup' },
  { value: 'dup', label: 'Second Dup' },
  { value: 'other', label: 'Other' },
]);
dlg.appendChild(selDup);
N.picker.attach(selDup);
const trigDup = N.picker.getTrigger(selDup);
let dupChanges = 0;
selDup.addEventListener('change', () => { dupChanges++; });
assert(selDup.selectedIndex === 0 && trigDup.querySelector('.triggerText').textContent === 'First Dup', 'initial duplicate selection is index 0');
trigDup.click();
dlg.querySelector('.picker10').querySelectorAll('[role="option"]')[1].click();
assert(selDup.selectedIndex === 1 && selDup.value === 'dup' && dupChanges === 1, 'committing second duplicate-value option updates selectedIndex and fires change');
assert(trigDup.querySelector('.triggerText').textContent === 'Second Dup', 'trigger displays second duplicate-value label');
trigDup.click();
const dupRows = dlg.querySelector('.picker10').querySelectorAll('[role="option"]');
assert(dupRows[0].getAttribute('aria-selected') === 'false' && dupRows[1].getAttribute('aria-selected') === 'true', 'only second duplicate option is aria-selected=true');
dupRows[1].click();
assert(dupChanges === 1, 're-committing same duplicate index does not fire change');

// Shim select without numeric selectedIndex falls back to value (and returns -1 when missing).
const shimOpts = [{ value: 'k1', textContent: 'Key 1', getAttribute: () => null }, { value: 'k2', textContent: 'Key 2', getAttribute: () => null }];
const shimSel = new FakeEventTarget();
Object.assign(shimSel, {
  tagName: 'SELECT',
  id: 'shim-peer',
  classList: new FakeClassList({ _attrs: new Map() }),
  parentNode: form,
  isConnected: true,
  options: shimOpts,
  value: 'k2',
  getAttribute: () => null,
  setAttribute: () => {},
});
form.children.push(shimSel);
N.picker.attach(shimSel);
const trigShim = N.picker.getTrigger(shimSel);
assert(trigShim.querySelector('.triggerText').textContent === 'Key 2', 'shim without selectedIndex falls back to value');
shimSel.value = 'missing';
N.picker.sync(shimSel);
assert(trigShim.querySelector('.triggerText').textContent === '', 'shim with missing value displays empty text');
let shimChanges = 0;
shimSel.addEventListener('change', () => { shimChanges++; });
trigShim.click();
document.body.querySelector('.picker10').querySelectorAll('[role="option"]')[0].click();
assert(shimSel.value === 'k1' && shimChanges === 1 && trigShim.querySelector('.triggerText').textContent === 'Key 1', 'shim commits via value fallback');
shimSel.remove = () => form.removeChild(shimSel);
shimSel.remove();
trigShim.remove();

// Popup width stays stable across repeated scroll/resize repositioning (no +16px/+18px ratcheting),
// and re-measures cleanly without retaining an old assigned width when options change or ui-scale changes.
rectWidth = 140;
rectTop = 100;
rectBottom = 134;
trigPeer.click();
const stabBox = document.body.querySelector('.picker10');
assert(stabBox && stabBox.style.width === '218px', 'short 140px menu starts at 218px min width, got ' + stabBox?.style.width);
for (let i = 1; i <= 15; i += 1) {
  scrollY = i * 4;
  window.dispatchEvent({ type: 'scroll', target: document });
}
assert(stabBox.style.width === '218px', 'repeated ancestor scroll keeps popup width stable at 218px, got ' + stabBox.style.width);
globalThis.innerWidth = 180;
window.dispatchEvent({ type: 'resize' });
assert(stabBox.style.width === '156px', 'narrow viewport clamps popup width to vw - 24: ' + stabBox.style.width);
globalThis.innerWidth = 1024;
window.dispatchEvent({ type: 'resize' });
assert(stabBox.style.width === '218px', 'widening viewport restores exact 218px width, got ' + stabBox.style.width);
stabBox.scrollWidth = 340;
selPeerIntent.replaceChildren(new Option('A very wide peer intent option label', 'wide'));
N.picker.sync(selPeerIntent);
assert(stabBox.style.width === '358px', 'rebuilt wider options expand popup to 340+18=358px, got ' + stabBox.style.width);
stabBox.scrollWidth = 120;
selPeerIntent.replaceChildren(new Option('FYI', 'fyi'), new Option('Handoff', 'handoff'));
N.picker.sync(selPeerIntent);
assert(stabBox.style.width === '218px', 'rebuilt shorter options shrink popup back to 218px without retaining 358px, got ' + stabBox.style.width);
document.documentElement.setAttribute('data-ui-scale', '125');
window.dispatchEvent({ type: 'resize' });
assert(stabBox.style.width === '218px', 'ui-scale change re-measures cleanly without ratcheting, got ' + stabBox.style.width);
document.documentElement.removeAttribute('data-ui-scale');
scrollY = 0;
rectWidth = 220;
N.picker.close(false);
`

	runJSHarness(t, t.Name(), []string{
		"assets/js/00_store.js",
		"assets/js/00_store_reducers.js",
		"assets/js/00_store_selectors.js",
		"assets/js/01_format.js",
		"assets/js/03_ui.js",
		"assets/js/03_picker.js",
		"assets/js/03_ui_prefs.js",
		"assets/js/03_sound_picker.js",
	}, false, prelude, script)
}

func TestCustomPickerReplayDialogChromeLayout(t *testing.T) {
	browser := os.Getenv("NECTERE_TEST_CHROME")
	if browser == "" {
		t.Skip("set NECTERE_TEST_CHROME to run #replay dialog computed layout checks")
	}
	dir := t.TempDir()
	for _, item := range [][2]string{
		{"assets/styles.css", "styles.css"},
		{"assets/plan.css", "plan.css"},
		{"assets/aurora.css", "aurora.css"},
		{"assets/question_inbox.css", "question_inbox.css"},
		{"assets/js/03_picker.js", "03_picker.js"},
	} {
		data, err := os.ReadFile(item[0])
		if err != nil {
			t.Fatalf("read %s: %v", item[0], err)
		}
		if err := os.WriteFile(filepath.Join(dir, item[1]), data, 0600); err != nil {
			t.Fatalf("write %s: %v", item[1], err)
		}
	}
	page := `<!doctype html><html class="aurora"><head><meta charset="utf-8">
<link rel="stylesheet" href="styles.css">
<link rel="stylesheet" href="plan.css">
<link rel="stylesheet" href="aurora.css">
<link rel="stylesheet" href="question_inbox.css">
</head><body>
<span id="ref-text-sm" style="font-size:var(--text-sm)">ref</span>
<span id="ref-close-font" style="font-size:var(--close-font-size)">ref</span>
<dialog id="replay" class="plan-dialog" aria-labelledby="replay-title">
  <div class="replay-head">
    <h2 id="replay-title">Run replay</h2>
    <select id="replay-source" aria-label="Choose a replay source">
      <option value="s1">Swarm · S1</option>
      <option value="s2">Run 2</option>
      <option value="s3">Run 3</option>
      <option value="s4">Run 4</option>
      <option value="s5">Run 5</option>
      <option value="s6">Run 6</option>
      <option value="s7">Run 7</option>
      <option value="s8">Run 8</option>
    </select>
    <form method="dialog"><button id="replay-close" class="btn-ghost btn-icon" aria-label="Close replay">✕</button></form>
  </div>
  <div class="replay-toolbar">
    <select id="replay-speed" aria-label="Replay speed">
      <option value="1">1×</option>
      <option value="2">2×</option>
    </select>
  </div>
</dialog>
<script src="03_picker.js"></script>
<script>
document.addEventListener('DOMContentLoaded', () => {
  const N = window.__nectere;
  N.picker.scan(document);
  const dlg = document.getElementById('replay');
  dlg.showModal();
  const dlgRect = dlg.getBoundingClientRect();
  const srcTrig = N.picker.getTrigger(document.getElementById('replay-source'));
  const spdTrig = N.picker.getTrigger(document.getElementById('replay-speed'));
  const closeBtn = document.getElementById('replay-close');
  const textSm = getComputedStyle(document.getElementById('ref-text-sm')).fontSize;
  const closeFontRef = getComputedStyle(document.getElementById('ref-close-font')).fontSize;
  const srcFont = getComputedStyle(srcTrig).fontSize;
  const spdFont = getComputedStyle(spdTrig).fontSize;
  const closeFont = getComputedStyle(closeBtn).fontSize;
  const dlgContain = getComputedStyle(dlg).contain;

  const srcRect = srcTrig.getBoundingClientRect();
  srcTrig.click();
  const srcBox = document.querySelector('.picker10');
  const srcBoxRect = srcBox.getBoundingClientRect();
  const probeX = srcBoxRect.left + 20;
  const probeY = Math.min(window.innerHeight - 4, srcBoxRect.bottom - 10);
  const hitEl = document.elementFromPoint(probeX, probeY);
  const srcParentId = srcBox.parentNode ? srcBox.parentNode.id : '';
  const srcUnclipped = Boolean(hitEl && srcBox.contains(hitEl));
  N.picker.close(false);

  const spdRect = spdTrig.getBoundingClientRect();
  spdTrig.click();
  const spdBox = document.querySelector('.picker10');
  const spdBoxRect = spdBox.getBoundingClientRect();
  const spdWidthBefore = spdBox.style.width;
  for (let i = 0; i < 15; i += 1) window.dispatchEvent(new Event('scroll'));
  const spdWidthAfter = spdBox.style.width;
  N.picker.close(false);

  document.title = 'PICKER_REPLAY:' + JSON.stringify({
    dlgContain, dlgLeft: dlgRect.left, dlgTop: dlgRect.top, dlgBottom: dlgRect.bottom,
    textSm, closeFontRef, srcFont, spdFont, closeFont,
    srcParentId, srcTrigLeft: srcRect.left, srcTrigBottom: srcRect.bottom,
    srcBoxLeft: srcBoxRect.left, srcBoxTop: srcBoxRect.top, srcBoxBottom: srcBoxRect.bottom,
    srcUnclipped,
    spdTrigLeft: spdRect.left, spdTrigBottom: spdRect.bottom,
    spdBoxLeft: spdBoxRect.left, spdBoxTop: spdBoxRect.top,
    spdWidthBefore, spdWidthAfter,
  });
});
</script></body></html>`
	pagePath := filepath.Join(dir, "replay.html")
	if err := os.WriteFile(pagePath, []byte(page), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(browser, "--headless", "--disable-gpu", "--no-first-run", "--no-default-browser-check",
		"--window-size=1280,800", "--user-data-dir="+filepath.Join(dir, "prof"), "--dump-dom", "file://"+pagePath).CombinedOutput()
	if err != nil {
		t.Fatalf("Chrome replay picker run: %v\n%s", err, out)
	}
	raw := string(out)
	const marker = "<title>PICKER_REPLAY:"
	start := strings.Index(raw, marker)
	if start < 0 {
		t.Fatalf("missing PICKER_REPLAY marker in Chrome output:\n%s", raw)
	}
	rest := raw[start+len(marker):]
	end := strings.Index(rest, "</title>")
	if end < 0 {
		t.Fatalf("unterminated PICKER_REPLAY title in Chrome output")
	}
	var res struct {
		DlgContain    string  `json:"dlgContain"`
		DlgLeft       float64 `json:"dlgLeft"`
		DlgTop        float64 `json:"dlgTop"`
		DlgBottom     float64 `json:"dlgBottom"`
		TextSm         string  `json:"textSm"`
		CloseFontRef   string  `json:"closeFontRef"`
		SrcFont        string  `json:"srcFont"`
		SpdFont        string  `json:"spdFont"`
		CloseFont      string  `json:"closeFont"`
		SrcParentId    string  `json:"srcParentId"`
		SrcTrigLeft    float64 `json:"srcTrigLeft"`
		SrcTrigBottom  float64 `json:"srcTrigBottom"`
		SrcBoxLeft     float64 `json:"srcBoxLeft"`
		SrcBoxTop      float64 `json:"srcBoxTop"`
		SrcBoxBottom   float64 `json:"srcBoxBottom"`
		SrcUnclipped   bool    `json:"srcUnclipped"`
		SpdTrigLeft    float64 `json:"spdTrigLeft"`
		SpdTrigBottom  float64 `json:"spdTrigBottom"`
		SpdBoxLeft     float64 `json:"spdBoxLeft"`
		SpdBoxTop      float64 `json:"spdBoxTop"`
		SpdWidthBefore string  `json:"spdWidthBefore"`
		SpdWidthAfter  string  `json:"spdWidthAfter"`
	}
	if err := json.Unmarshal([]byte(html.UnescapeString(rest[:end])), &res); err != nil {
		t.Fatalf("decode PICKER_REPLAY JSON: %v", err)
	}
	if res.DlgContain != "style" {
		t.Fatalf("expected #replay contain=style, got %q", res.DlgContain)
	}
	if res.DlgLeft <= 50 || res.DlgTop <= 50 {
		t.Fatalf("expected #replay.showModal() centered in viewport, got left=%.1f top=%.1f", res.DlgLeft, res.DlgTop)
	}
	if res.SrcParentId != "replay" {
		t.Fatalf("expected #replay-source popup portalled into #replay, got %q", res.SrcParentId)
	}
	if math.Abs(res.SrcBoxTop-(res.SrcTrigBottom+6)) > 2 || math.Abs(res.SrcBoxLeft-res.SrcTrigLeft) > 2 {
		t.Fatalf("#replay-source popup misaligned (dlg=%.1f,%.1f trig=%.1f,%.1f box=%.1f,%.1f)",
			res.DlgLeft, res.DlgTop, res.SrcTrigLeft, res.SrcTrigBottom, res.SrcBoxLeft, res.SrcBoxTop)
	}
	if res.SrcBoxBottom <= res.DlgBottom+20 || !res.SrcUnclipped {
		t.Fatalf("#replay-source popup clipped or did not extend past dialog bottom (boxBottom=%.1f dlgBottom=%.1f unclipped=%v)",
			res.SrcBoxBottom, res.DlgBottom, res.SrcUnclipped)
	}
	if math.Abs(res.SpdBoxTop-(res.SpdTrigBottom+6)) > 2 || math.Abs(res.SpdBoxLeft-res.SpdTrigLeft) > 2 {
		t.Fatalf("#replay-speed popup misaligned (dlg=%.1f,%.1f trig=%.1f,%.1f box=%.1f,%.1f)",
			res.DlgLeft, res.DlgTop, res.SpdTrigLeft, res.SpdTrigBottom, res.SpdBoxLeft, res.SpdBoxTop)
	}
	if res.SrcFont != res.TextSm || res.SrcFont == "22px" {
		t.Fatalf("#replay-source trigger fontSize=%q, want var(--text-sm) %q (not 22px)", res.SrcFont, res.TextSm)
	}
	if res.SpdFont != res.TextSm {
		t.Fatalf("#replay-speed trigger fontSize=%q, want %q", res.SpdFont, res.TextSm)
	}
	if res.CloseFont != res.CloseFontRef {
		t.Fatalf("#replay close button fontSize=%q, want var(--close-font-size) %q", res.CloseFont, res.CloseFontRef)
	}
	if res.SpdWidthBefore != res.SpdWidthAfter || res.SpdWidthBefore != "218px" {
		t.Fatalf("#replay-speed popup width drifted on scroll: before=%q after=%q (want 218px)", res.SpdWidthBefore, res.SpdWidthAfter)
	}
	t.Logf("replay dialog layout OK: %+v", res)
}
