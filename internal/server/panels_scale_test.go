package server

import (
	"strings"
	"testing"
)

// scalePanelDOMHarness provides a Node/GJS-compatible lightweight DOM environment
// with innerHTML write counters, child tracking, delegated event bubbling, and
// simple CSS selector matching for scale/windowing verification.
const scalePanelDOMHarness = jsDOMShim + `
const byIdMap = {};
const docListeners = {};
const mockFocus = { el: null };

function parseAttrs(raw) {
  const attrs = {};
  const re = /([a-zA-Z0-9_:-]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+)))?/g;
  let m;
  while ((m = re.exec(raw)) !== null) {
    attrs[m[1]] = m[2] !== undefined ? m[2] : (m[3] !== undefined ? m[3] : (m[4] !== undefined ? m[4] : ''));
  }
  return attrs;
}

function makeScaleEl(tag, id, cls) {
  const listeners = {};
  const attrs = {};
  let idVal = id || '';
  let htmlVal = '';
  let textVal = '';
  const el = {
    tagName: String(tag || 'DIV').toUpperCase(),
    dataset: {},
    style: {},
    scrollTop: 0,
    scrollHeight: 0,
    clientHeight: 0,
    children: [],
    firstChild: null,
    firstElementChild: null,
    parentNode: null,
    _setHtmlCount: 0,
    listeners,
    setAttribute(k, v) {
      const val = String(v);
      attrs[k] = val;
      if (k === 'id') { el.id = val; }
      if (k.startsWith('data-')) {
        const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
        el.dataset[camel] = val;
      }
    },
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
    removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    focus() { mockFocus.el = el; globalThis.document.activeElement = el; },
    contains(other) {
      let cur = other;
      while (cur) { if (cur === el) return true; cur = cur.parentNode; }
      return false;
    },
    appendChild(child) {
      if (!child) return child;
      if (child.tagName === 'FRAGMENT') {
        for (const c of child.children) el.appendChild(c);
        return child;
      }
      child.parentNode = el;
      el.children.push(child);
      el.firstChild = el.firstElementChild = el.children[0] || null;
      return child;
    },
    insertBefore(child, ref) {
      if (!child) return child;
      child.parentNode = el;
      const idx = ref ? el.children.indexOf(ref) : -1;
      if (idx >= 0) el.children.splice(idx, 0, child);
      else el.children.push(child);
      el.firstChild = el.firstElementChild = el.children[0] || null;
      return child;
    },
    removeChild(child) {
      const idx = el.children.indexOf(child);
      if (idx >= 0) {
        el.children.splice(idx, 1);
        child.parentNode = null;
      }
      el.firstChild = el.firstElementChild = el.children[0] || null;
      return child;
    },
    matches(sel) {
      return String(sel || '').split(',').map((s) => s.trim()).filter(Boolean).some((part) => {
        const attrRe = /\[([a-zA-Z0-9_:-]+)(?:="([^"]*)")?\]/g;
        let am;
        let rem = part;
        while ((am = attrRe.exec(part)) !== null) {
          const val = el.getAttribute(am[1]);
          if (val === null) return false;
          if (am[2] !== undefined && val !== am[2]) return false;
        }
        rem = rem.replace(/\[[^\]]+\]/g, '');
        const idM = rem.match(/#([a-zA-Z0-9_-]+)/);
        if (idM && el.id !== idM[1]) return false;
        rem = rem.replace(/#[a-zA-Z0-9_-]+/g, '');
        const clsMatches = rem.match(/\.([a-zA-Z0-9_-]+)/g) || [];
        for (const cm of clsMatches) {
          if (!el.classList.contains(cm.slice(1))) return false;
        }
        rem = rem.replace(/\.[a-zA-Z0-9_-]+/g, '').trim();
        if (rem && el.tagName !== rem.toUpperCase()) return false;
        return true;
      });
    },
    closest(sel) {
      let cur = el;
      while (cur) {
        if (typeof cur.matches === 'function' && cur.matches(sel)) return cur;
        cur = cur.parentNode;
      }
      return null;
    },
    querySelectorAll(sel) {
      const out = [];
      const walk = (node) => {
        const kids = node.children || [];
        for (let i = 0; i < kids.length; i += 1) {
          const c = kids[i];
          if (c && typeof c.matches === 'function' && c.matches(sel)) out.push(c);
          if (c) walk(c);
        }
      };
      walk(el);
      return out;
    },
    querySelector(sel) {
      const found = el.querySelectorAll(sel);
      return found.length ? found[0] : null;
    },
    dispatchEvent(evt) {
      const e = { type: evt?.type || 'click', target: el, defaultPrevented: false,
        preventDefault() { e.defaultPrevented = true; }, stopPropagation() { e._stopped = true; } };
      let cur = el;
      while (cur) {
        if (e.type === 'click' && typeof cur.onclick === 'function') cur.onclick(e);
        for (const fn of (cur.listeners?.[e.type] || [])) fn(e);
        if (e._stopped) break;
        cur = cur.parentNode;
      }
    },
    click() { el.dispatchEvent({ type: 'click' }); },
  };
  el.classList = makeClassList(cls || '');
  Object.defineProperty(el, 'id', {
    get: () => idVal,
    set: (v) => {
      idVal = String(v || '');
      if (idVal) byIdMap[idVal] = el;
    },
  });
  Object.defineProperty(el, 'className', { get: () => el.classList.toString(), set: (v) => { el.classList = makeClassList(v); } });
  if (idVal) byIdMap[idVal] = el;
  el.getBoundingClientRect = () => ({ left: 10, right: 400, top: 10, bottom: 200 });
  Object.defineProperty(el, 'textContent', {
    get: () => {
      if (textVal) return textVal;
      if (el.children.length) return el.children.map((c) => c.textContent || '').join('');
      return htmlVal.replace(/<[^>]+>/g, '');
    },
    set: (v) => {
      textVal = String(v ?? '');
      htmlVal = textVal;
    },
  });
  Object.defineProperty(el, 'innerHTML', {
    get: () => htmlVal,
    set: (v) => {
      el._setHtmlCount += 1;
      htmlVal = String(v ?? '');
      textVal = '';
      el.children = [];
      if (el.tagName === 'TEMPLATE') {
        el.content = makeScaleEl('FRAGMENT', '', '');
        el.content.innerHTML = htmlVal;
        return;
      }
      // Lightweight HTML tree builder extracting top-level & nested tags cleanly
      // so querySelectorAll('.class'), querySelectorAll('option'), and delegated .click() work accurately.
      const stack = [el];
      const tagRe = /<(\/?)([a-zA-Z0-9-]+)([^>]*)>/g;
      const voidTags = { option: true, input: true, br: true, hr: true, img: true };
      let m;
      let lastIdx = 0;
      while ((m = tagRe.exec(htmlVal)) !== null) {
        const txt = htmlVal.slice(lastIdx, m.index);
        if (txt && stack.length > 1) stack[stack.length - 1]._rawTxt += txt;
        lastIdx = m.index + m[0].length;
        const isClose = m[1] === '/';
        const tagName = m[2].toLowerCase();
        if (isClose) {
          for (let s = stack.length - 1; s > 0; s -= 1) {
            if (stack[s].tagName === tagName.toUpperCase()) {
              stack.length = s;
              break;
            }
          }
          continue;
        }
        const rawAttrs = m[3] || '';
        const parsed = parseAttrs(rawAttrs);
        const child = makeScaleEl(tagName, parsed.id || '', parsed.class || '');
        child._rawTxt = '';
        for (const [k, av] of Object.entries(parsed)) child.setAttribute(k, av);
        const parent = stack[stack.length - 1];
        parent.appendChild(child);
        if (!voidTags[tagName] && !rawAttrs.trim().endsWith('/')) {
          stack.push(child);
        }
      }
      // Attach plain parsed text for inner elements when needed.
      const finalizeTxt = (node) => {
        for (const c of node.children) {
          finalizeTxt(c);
          if (c._rawTxt && !c.children.length) c.textContent = c._rawTxt;
        }
      };
      finalizeTxt(el);
    },
  });
  return el;
}

const rootDoc = {
  hidden: false,
  activeElement: null,
  hasFocus: () => true,
  getElementById: (id) => byIdMap[id] || null,
  querySelector: (sel) => {
    for (const el of Object.values(byIdMap)) {
      if (el.matches(sel)) return el;
      const hit = el.querySelector(sel);
      if (hit) return hit;
    }
    return null;
  },
  querySelectorAll: (sel) => {
    const out = [];
    for (const el of Object.values(byIdMap)) {
      if (el.matches(sel)) out.push(el);
    }
    return out;
  },
  createElement: (tag) => makeScaleEl(tag, '', ''),
  addEventListener: (ev, fn) => { (docListeners[ev] = docListeners[ev] || []).push(fn); },
};
globalThis.document = rootDoc;
globalThis.location = { search: '', pathname: '/' };
globalThis.addEventListener = () => {};
`

func TestPanelsScale_MembersAndDatalist_JSRuntime(t *testing.T) {
	prelude := scalePanelDOMHarness + `
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'],
  ['subtab-members', 'subtab-panel active'],
  ['members-toolbar', 'control-row hidden'],
  ['members-list', 'members-list'],
  ['sw-summary-peers', 'summary-stat hidden'],
]) makeScaleEl('div', id, cls);

const swToolbar = byIdMap['members-toolbar'];
const btnAll = makeScaleEl('button', '', 'seg-btn active');
btnAll.setAttribute('data-mem-state', 'all');
swToolbar.appendChild(btnAll);
const btnWorking = makeScaleEl('button', '', 'seg-btn');
btnWorking.setAttribute('data-mem-state', 'working');
swToolbar.appendChild(btnWorking);
const memFilterInput = makeScaleEl('input', 'mem-filter-text', 'compact-search');
swToolbar.appendChild(memFilterInput);

makeScaleEl('div', 'subtab-board', 'subtab-panel active');
makeScaleEl('div', 'board-facet-bar', 'board-facet-bar hidden');
makeScaleEl('div', 'board-channel-pills', 'facet-pills');
makeScaleEl('div', 'board-thread-pills', 'facet-pills hidden');
makeScaleEl('datalist', 'board-members-datalist', '');
makeScaleEl('input', 'board-filter-text', 'compact-search');
const winBar = makeScaleEl('div', 'board-window-bar', 'subtle-bar hidden');
winBar.appendChild(makeScaleEl('span', 'board-window-info', 'muted-text'));
winBar.appendChild(makeScaleEl('button', 'btn-board-show-all', 'btn-link'));
makeScaleEl('div', 'board-feed', 'board-feed');
`

	body := `
const N = window.__nectere;
const members = {
  coordinator: { name: 'coordinator', role: 'coordinator', state: 'working', model_label: 'Gemini Pro', conversation_id: 'c-coord' },
};
for (let i = 1; i <= 750; i += 1) {
  const id = String(i).padStart(4, '0');
  members['worker-' + id] = {
    name: 'worker-' + id, role: 'worker',
    state: i <= 600 ? 'working' : 'waiting',
    model_label: i % 2 === 0 ? 'Gemini Flash' : 'Gemini Pro',
    conversation_id: 'c-w-' + id,
  };
}
for (let i = 1; i <= 251; i += 1) {
  const id = String(i).padStart(4, '0');
  members['verifier-' + id] = {
    name: 'verifier-' + id, role: 'verifier',
    state: i <= 50 ? 'working' : 'waiting',
    model_label: 'Gemini Pro',
    conversation_id: 'c-v-' + id,
  };
}
const sw = {
  swarm_id: 'swm-1002', title: '1k Members', status: 'active', board_seq: 10,
  members, tasks: {}, accords: {}, attention: [],
};
N.state = { models: [], swarms: [sw], activeSwarm: sw, selectedSwarmId: 'swm-1002', activeSubTab: 'members', boardEntries: [] };
const list = byIdMap['members-list'];
list.clientHeight = 500;
list.scrollHeight = 1400;

N.swarm.renderSubTab('members');
const rows1 = list.querySelectorAll('.member-item');
assert(rows1.length > 0 && rows1.length <= 80, 'expected bounded sliding window <=80 initial member rows, got ' + rows1.length);
assert(list.querySelectorAll('.sw-virtual-spacer').length === 2, 'members list renders top and bottom .sw-virtual-spacer');
assert(btnAll.textContent.includes('1002'), 'All count reflects all 1002 members: ' + btnAll.textContent);
assert(btnWorking.textContent.includes('651'), 'Working count reflects 651 working members: ' + btnWorking.textContent);
assert(byIdMap['members-role-summary'] && byIdMap['members-role-summary'].textContent.includes('750 workers') && byIdMap['members-role-summary'].textContent.includes('251 verifiers'),
  'role summary accurately shows 750 workers and 251 verifiers');

// Signature skip on unchanged state AND unrelated board_seq bump
const setsBefore = list._setHtmlCount;
N.swarm.renderSubTab('members');
assert(list._setHtmlCount === setsBefore, 'repeat render with unchanged members must skip innerHTML rebuild');
sw.board_seq = 11;
N.swarm.renderSubTab('members');
assert(list._setHtmlCount === setsBefore, 'unrelated sw.board_seq bump must skip members innerHTML rebuild');

// Sliding-window scroll recycles rows: unloads top rows and mounts scrolled-into-view rows
list.scrollTop = 6400;
list.dispatchEvent({ type: 'scroll' });
const scrolledRows = list.querySelectorAll('.member-item');
assert(scrolledRows.length > 0 && scrolledRows.length <= 80, 'scrolled members list stays bounded <=80, got ' + scrolledRows.length);
assert(!list.innerHTML.includes('@coordinator'), 'scrolled-past top row @coordinator is unloaded');
assert(list.innerHTML.includes('@worker-0050'), 'scrolled-into-view @worker-0050 is mounted');

// Search matches across ALL 1,002 members even past initial window
memFilterInput.value = 'verifier-0250';
N.swarm.renderSubTab('members');
const matchedRows = list.querySelectorAll('.member-item');
assert(matchedRows.length === 1 && list.innerHTML.includes('@verifier-0250'), 'filter searches all 1002 members and finds @verifier-0250');
memFilterInput.value = '';
N.swarm.renderSubTab('members');
assert(list.querySelectorAll('.member-item').length === rows1.length && list.innerHTML.includes('@coordinator'), 'clearing filter resets window cleanly to top');

// #board-members-datalist cap <= 100 sorted active/matching options
N.state.activeSubTab = 'board';
N.swarm.renderSubTab('board');
const dlEl = byIdMap['board-members-datalist'];
const dlOpts = dlEl.querySelectorAll('option');
assert(dlOpts.length === 100, '#board-members-datalist capped at 100 options, got ' + dlOpts.length);
assert(dlEl.innerHTML.includes('@worker-0001') && !dlEl.innerHTML.includes('@worker-0750'), 'datalist prioritizes active/sorted head within cap');

// Matching @query surfaces member #999 within capped 100 datalist options
byIdMap['board-filter-text'].value = '@worker-0749';
N.swarm.renderSubTab('board');
assert(dlEl.querySelectorAll('option').length <= 100 && dlEl.innerHTML.includes('@worker-0749'), 'matching @worker-0749 surfaces in capped datalist');
`

	runJSHarness(t, "panels_scale_members_datalist", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, prelude, body)
}

func TestPanelsScale_BoardWindowFacetsAndCache_JSRuntime(t *testing.T) {
	prelude := scalePanelDOMHarness + `
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'],
  ['subtab-board', 'subtab-panel active'],
  ['board-facet-bar', 'board-facet-bar hidden'],
  ['board-channel-pills', 'facet-pills'],
  ['board-thread-pills', 'facet-pills hidden'],
  ['board-members-datalist', ''],
  ['board-window-bar', 'subtle-bar hidden'],
  ['board-feed', 'board-feed'],
]) makeScaleEl('div', id, cls);
makeScaleEl('button', 'btn-board-jump-latest', 'jump-latest hidden');

byIdMap['board-facet-bar'].appendChild(byIdMap['board-channel-pills']);
byIdMap['board-facet-bar'].appendChild(byIdMap['board-thread-pills']);
makeScaleEl('input', 'board-filter-text', 'compact-search');
byIdMap['board-window-bar'].appendChild(makeScaleEl('span', 'board-window-info', 'muted-text'));
byIdMap['board-window-bar'].appendChild(makeScaleEl('button', 'btn-board-show-all', 'btn-link'));
`

	body := `
const N = window.__nectere;
const entries = [];
for (let i = 1; i <= 1600; i += 1) {
  entries.push({
    seq: i,
    kind: i % 2 === 0 ? 'commitment' : 'chat',
    author: 'worker-1',
    action: 'post',
    channel: i <= 1200 ? ('task:t' + String(i).padStart(4, '0')) : ('witness:w' + String(i - 1200).padStart(4, '0')),
    thread_id: 'thr-' + String(i).padStart(4, '0'),
    text: 'Message #' + i,
    timestamp: '2026-12-15T12:00:00Z',
  });
}
const sw = { swarm_id: 'swm-board-1600', status: 'active', board_seq: 1600, members: { 'worker-1': { name: 'worker-1', state: 'working' } }, tasks: {}, accords: {} };
N.state = { models: [], swarms: [sw], activeSwarm: sw, selectedSwarmId: 'swm-board-1600', activeSubTab: 'board', boardEntries: entries };

N.swarm.renderSubTab('board');
const feed = byIdMap['board-feed'];
const chanBox = byIdMap['board-channel-pills'];
const threadBox = byIdMap['board-thread-pills'];

const renderedEntries = feed.querySelectorAll('.board-entry');
assert(renderedEntries.length > 0 && renderedEntries.length <= 80, 'initial board window renders bounded <= 80 entries, got ' + renderedEntries.length);
assert(renderedEntries[renderedEntries.length - 1].getAttribute('data-seq') === '1600',
  'board window anchors at latest seq 1600');
assert(feed.querySelectorAll('.sw-virtual-spacer').length === 2, 'board feed renders top and bottom .sw-virtual-spacer');

const chanPills = chanBox.querySelectorAll('.facet-pill');
const threadPills = threadBox.querySelectorAll('.facet-pill');
assert(chanPills.length <= 20 && threadPills.length <= 20,
  'channel and thread facet pills capped <= 20 (got ' + chanPills.length + ', ' + threadPills.length + ')');
const chanMore = chanBox.querySelector('[data-facet-expand]');
assert(chanMore && chanMore.textContent.includes('more'), 'channel facets include +N more toggle: ' + (chanMore && chanMore.textContent));

// Signature cache skips rebuild when unchanged
const feedSetsBefore = feed._setHtmlCount;
const chanSetsBefore = chanBox._setHtmlCount;
N.swarm.renderSubTab('board');
assert(feed._setHtmlCount === feedSetsBefore, 'repeat board render skips feed innerHTML rebuild');
assert(chanBox._setHtmlCount === chanSetsBefore, 'repeat board render skips channel facet rebuild');

// Clicking Load older slides window into older entries while keeping mounted rows bounded
const loadOlderBtn = byIdMap['btn-board-load-older'];
assert(loadOlderBtn && !loadOlderBtn.classList.contains('hidden'), 'Load older button is visible');
loadOlderBtn.click();
const olderEntries = feed.querySelectorAll('.board-entry');
assert(olderEntries.length > 0 && olderEntries.length <= 80, 'Load older keeps board DOM bounded <= 80, got ' + olderEntries.length);
assert(Number(olderEntries[0].getAttribute('data-seq')) < Number(renderedEntries[0].getAttribute('data-seq')),
  'Load older shifts window to earlier board seqs');

// Toggle +N more channel facets
chanBox.querySelector('[data-facet-expand]').click();
assert(chanBox.querySelectorAll('.facet-pill').length > 20, 'expanding +N more reveals all channels');
chanBox.querySelector('[data-facet-expand]').click();
assert(chanBox.querySelectorAll('.facet-pill').length <= 20, 'toggling Show fewer collapses channels back <= 20');

// Regression: Chromium programmatic scroll events from bottom-pinning must NOT disable auto-tailing,
// while user scrolling up pauses auto-tailing, and scrolling back to bottom or clicking Jump to latest resumes it.
const jumpBtn = byIdMap['btn-board-jump-latest'];
feed.clientHeight = 500;
feed.scrollHeight = 134400;
feed.scrollTop = 0;
N.swarm.resetDetailWindows();
N.state.boardAutoScroll = true;
N.swarm.renderSubTab('board');
assert(feed.scrollTop === 134400 - 500, 'initial anchored render pins scrollTop to bottom, got ' + feed.scrollTop);
// Simulate Chromium firing scroll after programmatic scrollTop assignment
feed.dispatchEvent({ type: 'scroll' });
entries.push({ seq: 1601, kind: 'chat', author: 'worker-1', action: 'post', text: 'Message #1601', timestamp: '2026-12-15T12:01:00Z' });
N.state.boardEntries = entries.slice();
feed.scrollHeight = 134484;
N.swarm.renderSubTab('board');
assert(feed.innerHTML.includes('data-seq="1601"'), 'new entry 1601 auto-tails after programmatic scroll event');
assert(feed.scrollTop === 134484 - 500, 'scrollTop stays pinned to new bottom on 1601, got ' + feed.scrollTop);
// Simulate user scrolling UP -> pauses auto-tailing and shows Jump to latest
feed.scrollTop = 10000;
feed.dispatchEvent({ type: 'scroll' });
assert(!jumpBtn.classList.contains('hidden'), 'scrolling up reveals Jump to latest button');
assert(!feed.innerHTML.includes('data-seq="1601"'), 'scrolling up unloads bottom entry 1601');
entries.push({ seq: 1602, kind: 'chat', author: 'worker-1', action: 'post', text: 'Message #1602', timestamp: '2026-12-15T12:02:00Z' });
N.state.boardEntries = entries.slice();
feed.scrollHeight = 134568;
N.swarm.renderSubTab('board');
assert(!feed.innerHTML.includes('data-seq="1602"') && feed.scrollTop === 10000, 'new entry 1602 does not hijack scrolled-up viewport');
// Simulate user scrolling back DOWN near bottom -> resumes auto-tailing
feed.scrollTop = 134568 - 500 - 10;
feed.dispatchEvent({ type: 'scroll' });
assert(jumpBtn.classList.contains('hidden'), 'scrolling back near bottom hides Jump to latest button');
entries.push({ seq: 1603, kind: 'chat', author: 'worker-1', action: 'post', text: 'Message #1603', timestamp: '2026-12-15T12:03:00Z' });
N.state.boardEntries = entries.slice();
feed.scrollHeight = 134652;
N.swarm.renderSubTab('board');
assert(feed.innerHTML.includes('data-seq="1603"') && feed.scrollTop === 134652 - 500, 'scrolling back to bottom resumes auto-tailing for 1603');
// Simulate user scrolling up then clicking Jump to latest -> restores bottom window and auto-tailing
feed.scrollTop = 5000;
feed.dispatchEvent({ type: 'scroll' });
assert(!feed.innerHTML.includes('data-seq="1603"'), 'scrolled up away from 1603');
jumpBtn.click();
assert(feed.innerHTML.includes('data-seq="1603"') && feed.scrollTop === 134652 - 500, 'Jump to latest restores bottom window and scrollTop');
entries.push({ seq: 1604, kind: 'chat', author: 'worker-1', action: 'post', text: 'Message #1604', timestamp: '2026-12-15T12:04:00Z' });
N.state.boardEntries = entries.slice();
feed.scrollHeight = 134736;
N.swarm.renderSubTab('board');
assert(feed.innerHTML.includes('data-seq="1604"'), 'Jump to latest resumes live auto-tailing for 1604');
`

	runJSHarness(t, "panels_scale_board", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, prelude, body)
}

func TestPanelsScale_SwitcherStepBarAndBlockers_JSRuntime(t *testing.T) {
	prelude := scalePanelDOMHarness + `
const pop = makeScaleEl('div', 'swarm-switcher-popover', 'popover runs-popover');
const swBar = makeScaleEl('div', 'swarm-switcher-bar', 'switcher-triage-bar');
const swList = makeScaleEl('div', 'swarm-switcher-list', 'runs-list');
pop.appendChild(swBar);
pop.appendChild(swList);
swList.clientHeight = 420;
swList.scrollHeight = 1600;

makeScaleEl('div', 'tab-swarm', 'tab-panel active');
makeScaleEl('div', 'subtab-overview', 'subtab-panel active');
makeScaleEl('div', 'sw-step-bar', 'board-step-bar');
makeScaleEl('div', 'swarm-blockers', 'blockers hidden');
`

	body := `
const N = window.__nectere;
N.graph = {
  createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {}, getOrientation: () => 'TD' }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
  extractTaskDeps: () => [],
};
const buckets801 = [];
for (let i = 0; i < 801; i += 1) {
  buckets801.push(i < 500 ? 'ok' : (i === 500 ? 'failed' : (i < 600 ? 'running' : 'pending')));
}
const swarms = [];
for (let i = 1; i <= 372; i += 1) {
  swarms.push({
    swarm_id: 'swm-' + String(i).padStart(4, '0'),
    title: 'Swarm Run #' + i,
    status: i <= 5 ? 'active' : 'completed',
    updated_at: new Date(Date.UTC(2026, 11, 15, 12, 0, 0) - i * 60000).toISOString(),
    task_count: 801,
    effective_task_count: 801,
    accepted_tasks: 500,
    failed_tasks: 1,
    active_tasks: 99,
    member_count: 1002,
    active_members: 1000,
    working_members: 99,
    task_buckets: buckets801,
  });
}
const tasks801 = {};
const taskOrder = [];
for (let i = 1; i <= 801; i += 1) {
  const tn = 't' + String(i).padStart(3, '0') + '_step';
  taskOrder.push(tn);
  tasks801[tn] = { name: tn, status: i <= 500 ? 'accepted' : (i === 501 ? 'incomplete' : 'active') };
}
const attention200 = [];
for (let i = 1; i <= 200; i += 1) {
  attention200.push({
    id: 'att-' + i, revision: 'rev-' + i, pending: true,
    kind: 'pending_permission', member_name: 'worker-' + i,
    summary: 'Approve command #' + i, detail: 'Read workspace file',
  });
}
const activeSw = {
  ...swarms[0], tasks: tasks801, task_order: taskOrder, accords: {}, members: {}, attention: attention200,
};
N.store.dispatch(N.actions.swarmsLoaded(swarms));
N.store.dispatch(N.actions.swarmDetailLoaded(activeSw));
N.swarm.bindStoreSubscriptions();

N.swarm.renderSwitcherList();
const cards1 = swList.querySelectorAll('.run-picker-item');
assert(cards1.length > 0 && cards1.length <= 60, 'switcher caps initial rows to <= 60, got ' + cards1.length);
assert(swList.querySelectorAll('.sw-virtual-spacer').length === 2, 'switcher renders top and bottom .sw-virtual-spacer');
const firstRowSegs = cards1[0].querySelectorAll('.board-step-seg');
assert(firstRowSegs.length === 48, 'switcher downsamples 801 task_buckets to <= 48 spans, got ' + firstRowSegs.length);
assert(firstRowSegs.some((s) => s.classList.contains('is-failed')), 'proportional downsampling preserves failed status');
assert(cards1[0].textContent.includes('500/801'), 'accurate 500/801 task count preserved despite bucket downsampling: ' + cards1[0].textContent);

// Switcher signature cache skips unchanged render
const listSetsBefore = swList._setHtmlCount;
N.swarm.renderSwitcherList();
assert(swList._setHtmlCount === listSetsBefore, 'repeat switcher render with unchanged data skips innerHTML rebuild');

// Sliding-window scroll recycles switcher rows without growing DOM unboundedly
swList.scrollTop = 6800;
swList.dispatchEvent({ type: 'scroll' });
const scrolledCards = swList.querySelectorAll('.run-picker-item');
assert(scrolledCards.length > 0 && scrolledCards.length <= 60, 'switcher scroll keeps DOM bounded <= 60, got ' + scrolledCards.length);
assert(!swList.innerHTML.includes('swm-0001'), 'scrolled-past top swarm swm-0001 is unloaded');
swList.scrollTop = 0;
swList.dispatchEvent({ type: 'scroll' });
assert(swList.innerHTML.includes('swm-0001'), 'scrolling back to top remounts swm-0001 (consecutive scroll events not wedged)');

// Live search finds swarm #355 across ALL 372 swarms while keeping filter input focus
const swFilter = byIdMap['switcher-filter-text'];
assert(swFilter, 'switcher search input created cleanly');
swFilter.focus();
swFilter.value = 'Run #355';
swFilter.dispatchEvent({ type: 'input' });
assert(swList.querySelectorAll('.run-picker-item').length === 1 && swList.innerHTML.includes('swm-0355'),
  'live filter searches across all 372 swarms and finds #355');
assert(rootDoc.activeElement === swFilter, 'switcher live filter preserves input focus across renders');

// Regression #1: XSS-safe escaping in empty search hint
swFilter.value = '<img src=x onerror=alert(1)>';
swFilter.dispatchEvent({ type: 'input' });
assert(!swList.innerHTML.includes('<img') && swList.innerHTML.includes('&lt;img src=x onerror=alert(1)&gt;'),
  'switcher empty hint HTML-escapes search query: ' + swList.innerHTML);
swFilter.value = '';
swFilter.dispatchEvent({ type: 'input' });

// Step bar caps at <= 64 segments on 801 tasks and skips repeat DOM updates
const stepBar = byIdMap['sw-step-bar'];
N.swarm.renderBoardHeaderBar(activeSw);
assert(stepBar.querySelectorAll('.board-step-seg').length === 64, 'step bar capped <= 64 segments on 801 tasks, got ' + stepBar.querySelectorAll('.board-step-seg').length);
const stepSetsBefore = stepBar._setHtmlCount;
N.swarm.renderBoardHeaderBar(activeSw);
assert(stepBar._setHtmlCount === stepSetsBefore, 'step bar signature cache skips repeat DOM update');

// Blockers caps to <= 15 and pages by +25 instead of expand-all
const blockersEl = byIdMap['swarm-blockers'];
N.store.dispatch(N.actions.swarmDetailLoaded({ ...activeSw, board_seq: 99 }));
assert(blockersEl.querySelectorAll('.blocker-card').length === 15, 'blockers capped <= 15 items initially, got ' + blockersEl.querySelectorAll('.blocker-card').length);
const blkMore = blockersEl.querySelector('[data-blockers-more]');
assert(blkMore && blkMore.textContent === '+25 more', 'blockers toggle pages +25 more: ' + (blkMore && blkMore.textContent));
blkMore.click();
assert(blockersEl.querySelectorAll('.blocker-card').length === 40, 'clicking +25 more pages blockers from 15 to 40, got ' + blockersEl.querySelectorAll('.blocker-card').length);
blockersEl.querySelector('[data-blockers-less]').click();
assert(blockersEl.querySelectorAll('.blocker-card').length === 15, 'Show fewer collapses blockers back to 15');

// Regression #5: attention_total (all events incl. resolved) never reports "1 of 100 blockers"
const partialAttn = [
  { id: 'p-1', revision: 'rev-1', pending: true, kind: 'pending_permission', member_name: 'w1', summary: 'Pending 1', detail: 'd' },
];
for (let i = 2; i <= 30; i += 1) {
  partialAttn.push({ id: 'r-' + i, revision: 'rev-' + i, pending: false, kind: 'pending_permission', member_name: 'w1', summary: 'Done ' + i });
}
N.store.dispatch(N.actions.swarmDetailLoaded({
  ...activeSw, swarm_id: 'swm-partial-attn', board_seq: 100, attention_total: 100, attention: partialAttn,
}));
assert(blockersEl.querySelectorAll('.blocker-card').length === 1, 'renders 1 pending blocker card');
assert(!blockersEl.textContent.includes('100 blockers') && blockersEl.textContent.includes('latest 30 of 100 attention events'),
  'blockers footer distinguishes pending blockers from attention_total: ' + blockersEl.textContent);
`

	runJSHarness(t, "panels_scale_chrome_overview_caps", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, prelude, body)
}

func TestPanelsScale_InspectorLazyHydrationAndOverviewMemo_JSRuntime(t *testing.T) {
	prelude := scalePanelDOMHarness + `
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'],
  ['subtab-overview', 'subtab-panel active'],
  ['subtab-members', 'subtab-panel active'],
  ['sw-workspace-split', 'workspace-split'],
  ['sw-inspector-panel', 'inspector-panel hidden'],
  ['sw-inspector-head', 'inspector-head'],
  ['sw-detail-title', 'inspector-title'],
  ['sw-detail-status-pill', 'pill hidden'],
  ['sw-detail-hmetrics', 'h-metrics hidden'],
  ['sw-detail-body', 'inspector-body'],
  ['btn-sw-inspector-chat', 'btn-secondary hidden'],
  ['swarm-svg', ''],
  ['swarm-graph-box', 'graph-viewport'],
  ['swarm-graph-empty', 'hidden'],
  ['sw-ov-graph-view', ''],
  ['sw-ov-list-view', 'hidden'],
  ['members-toolbar', 'control-row hidden'],
  ['members-list', 'members-list'],
  ['sw-summary-peers', 'summary-stat hidden'],
]) makeScaleEl('div', id, cls);
`

	body := `
const N = window.__nectere;
let graphUpdateCalls = 0;
let graphSetSelectedCalls = 0;
let lastGraphModel = null;
const mockGraphCtrl = {
  update(m) {
    graphUpdateCalls += 1;
    lastGraphModel = m;
    byIdMap['swarm-svg'].innerHTML = '<g class="mock-mounted"></g>';
  },
  setSelectedKey(k) {
    graphSetSelectedCalls += 1;
    if (lastGraphModel) lastGraphModel.selectedKey = k;
  },
  focusNode() {},
  resize() {},
  getOrientation: () => 'TD',
};
N.graph.createGraphController = () => mockGraphCtrl;

// Build 1,002 members + 801 tasks for overview graph model memoization and O(N) perf verification
const bigMembers = { coordinator: { name: 'coordinator', role: 'coordinator', state: 'working', conversation_id: 'c0' } };
for (let i = 1; i <= 1001; i += 1) {
  const name = 'w-' + i;
  bigMembers[name] = {
    name, role: i > 750 ? 'verifier' : 'worker', state: 'working',
    model_label: i % 3 === 0 ? 'Gemini Pro' : 'Gemini Flash',
    conversation_id: 'conv-' + i,
    brief_omitted: true,
    subscriptions_omitted: true,
  };
}
const bigTasks = {};
const bigOrder = [];
for (let i = 1; i <= 801; i += 1) {
  const tn = 'task_' + i;
  bigOrder.push(tn);
  bigTasks[tn] = {
    name: tn, status: i <= 400 ? 'accepted' : 'active',
    assignee: 'w-' + ((i % 750) + 1),
    depends_on: i > 1 ? ['task_' + (i - 1)] : [],
    purpose: 'Execute task step ' + i,
    generation: 1,
    detail_omitted: i === 1 || i === 2,
    reviews: i === 1 ? Array.from({ length: 60 }, (_, idx) => ({
      witness: 'ver-' + idx,
      dissent: idx === 50,
      assessment_omitted: true,
      assessment: idx === 50 ? 'Compact dissent #' + idx : '',
    })) : [],
  };
}
bigTasks['task_ready_full'] = {
  name: 'task_ready_full', status: 'accepted', assignee: 'w-2',
  purpose: 'Complete non-omitted task', report_summary: 'Full report', reviews: [],
};
bigOrder.push('task_ready_full');

const sw = {
  swarm_id: 'swm-memo', title: '801-task Swarm', status: 'active', board_seq: 50,
  updated_at: '2026-12-15T12:00:00Z',
  members: bigMembers, tasks: bigTasks, task_order: bigOrder, accords: {}, attention: [],
};
const sw2 = {
  swarm_id: 'swm-other', title: 'Other Swarm', status: 'active', board_seq: 1,
  members: { coordinator: { name: 'coordinator', role: 'coordinator', state: 'working' } },
  tasks: { t_other: { name: 't_other', status: 'active', assignee: 'coordinator' } },
  task_order: ['t_other'], accords: {}, attention: [],
};

// Setup deferred lazy task/member detail API mocks
const pendingTaskResolvers = {};
const pendingMemberResolvers = {};
let taskFetchCalls = 0;
let memberFetchCalls = 0;
N.api.fetchSwarmTaskDetail = (sid, tName) => new Promise((resolve) => {
  taskFetchCalls += 1;
  pendingTaskResolvers[sid + ':' + tName] = resolve;
});
N.api.fetchSwarmMemberDetail = (sid, mName) => new Promise((resolve) => {
  memberFetchCalls += 1;
  pendingMemberResolvers[sid + ':' + mName] = resolve;
});

N.state = {
  models: [{ label: 'Gemini Flash', model_enum: 'GEMINI_FLASH', bucket_id: 'flash' }],
  swarms: [sw, sw2],
  activeSwarm: sw,
  selectedSwarmId: 'swm-memo',
  overviewMode: 'graph',
  activeSubTab: 'overview',
};

// 1. Overview graph model memoization on 801 tasks & 1002 members
N.swarm.renderSubTab('overview');
assert(graphUpdateCalls === 1, 'initial render calls graph.update once');
assert(lastGraphModel && lastGraphModel.nodes.length === 802, 'graph built all 802 task nodes cleanly');
N.swarm.renderSubTab('overview');
N.swarm.renderSubTab('overview');
assert(graphUpdateCalls === 1, 'unchanged state skips rebuilding graph model & update');

N.state.selectedSwarmItem = { kind: 'task', id: 'task_ready_full' };
N.swarm.renderSubTab('overview');
assert(graphUpdateCalls === 1 && graphSetSelectedCalls >= 1, 'changing only selectedKey reuses cached graph model via setSelectedKey');

// Mutating task status triggers update
sw.board_seq = 51;
sw.tasks['task_2'].status = 'accepted';
N.swarm.renderSubTab('overview');
assert(graphUpdateCalls === 2, 'board_seq/status change rebuilds graph model');

// Regression #2: HTMLCollection-like children, subSwarmExpanded, and childSwarmCache invalidation (store mode)
Object.defineProperty(byIdMap['swarm-svg'], 'children', {
  configurable: true,
  get: () => ({ length: 1, 0: makeScaleEl('g', '', 'mock-mounted') }),
});
N.swarm.renderSubTab('overview');
assert(graphUpdateCalls === 2, 'HTMLCollection-like non-empty children hits memo cache');
Object.defineProperty(byIdMap['swarm-svg'], 'children', {
  configurable: true, writable: true, value: [],
});
byIdMap['swarm-svg'].innerHTML = '<g class="mock-mounted"></g>';
N.store.dispatch(N.actions.subSwarmExpandedSet('child-x', true));
N.swarm.renderSubTab('overview');
assert(graphUpdateCalls === 3, 'subSwarmExpanded action invalidates graph model cache');
N.store.dispatch(N.actions.childSwarmCached('child-x', {
  swarm: { swarm_id: 'child-x', status: 'active', board_seq: 7, tasks: { ct1: { status: 'active' } } },
  loading: false,
}));
N.swarm.renderSubTab('overview');
assert(graphUpdateCalls === 4, 'childSwarmCached action invalidates graph model cache cleanly');

// 2. Peers partitionWorkspacePeers filters 1,002 member conversations accurately via board header bar
N.state.wsActiveReport = {
  ws_key: '/repo',
  swarms: [{ swarm_id: 'swm-other', title: 'Other', root_swarm_id: 'swm-other' }],
  solos: [{ session_id: 's-mine', conv_id: 'conv-500' }, { session_id: 's-ext', conv_id: 'conv-unrelated' }],
  remotes: [],
};
N.swarm.renderBoardHeaderBar(sw);
N.swarm.renderBoardHeaderBar(sw);
assert(byIdMap['sw-summary-peers'].textContent === '2 peers',
  'partitionWorkspacePeers accurately excludes member conv-500 and counts 2 external peers, got: ' + byIdMap['sw-summary-peers'].textContent);

// 3. Inspector review cap + lazy task hydration + stale async race safety
const bodyEl = byIdMap['sw-detail-body'];
N.state.selectedSwarmItem = { kind: 'task', id: 'task_1' };
N.swarm.renderDetailInspector();
assert(taskFetchCalls === 1, 'triggers lazy fetchSwarmTaskDetail when detail_omitted');
assert(bodyEl.innerHTML.includes('Loading full details...'), 'immediately shows compact summary with Loading full details...');
assert(bodyEl.querySelectorAll('.stripe-card').length === 25, 'caps displayed witness reviews to <= 25 (got ' + bodyEl.querySelectorAll('.stripe-card').length + ')');
assert(bodyEl.innerHTML.includes('Dissent'), 'prioritizes blocking dissent in capped review slice');
bodyEl.querySelector('[data-rev-expand]').click();
assert(bodyEl.querySelectorAll('.stripe-card').length === 50, 'clicking +25 more pages reviews to 50, got ' + bodyEl.querySelectorAll('.stripe-card').length);
bodyEl.querySelector('[data-rev-expand]').click();
assert(bodyEl.querySelectorAll('.stripe-card').length === 60, 'second click reveals remaining 10 reviews (60 total)');
bodyEl.querySelector('[data-rev-expand]').click();
assert(bodyEl.querySelectorAll('.stripe-card').length === 25, 'Show fewer resets reviews back to 25');

// Switch to task_ready_full BEFORE task_1 resolves (stale race check!)
N.state.selectedSwarmItem = { kind: 'task', id: 'task_ready_full' };
N.swarm.renderDetailInspector();
assert(byIdMap['sw-detail-title'].textContent.includes('Ready Full'), 'inspector switched to task_ready_full');

const flushMicrotasks = async () => {
  for (let i = 0; i < 6; i += 1) await Promise.resolve();
};
runPromise((async () => {
  // Resolve stale task_1 after switching selection -> must NOT overwrite task_ready_full DOM!
  pendingTaskResolvers['swm-memo:task_1']({
    ...bigTasks['task_1'],
    detail_omitted: false,
    report_summary: 'HYDRATED_TASK1_REPORT',
  });
  await flushMicrotasks();
  assert(!bodyEl.innerHTML.includes('HYDRATED_TASK1_REPORT') && byIdMap['sw-detail-title'].textContent.includes('Ready Full'),
    'stale async resolution for task_1 must NOT clobber current task_ready_full inspector');

  // Now select task_2, trigger fetch, switch to another swarm mid-flight, then resolve task_2 -> must NOT hijack swm-other!
  N.state.selectedSwarmItem = { kind: 'task', id: 'task_2' };
  N.swarm.renderDetailInspector();
  assert(taskFetchCalls === 2, 'triggers fetch for task_2');
  N.state.activeSwarm = sw2;
  N.state.selectedSwarmItem = { kind: 'task', id: 't_other' };
  N.swarm.renderDetailInspector();
  pendingTaskResolvers['swm-memo:task_2']({ ...bigTasks['task_2'], detail_omitted: false, report_summary: 'HYDRATED_TASK2_STALE_SWARM' });
  await flushMicrotasks();
  assert(!bodyEl.innerHTML.includes('HYDRATED_TASK2_STALE_SWARM'), 'stale task_2 after swarm switch does not clobber sw2 inspector');

  // Switch back to sw and expand member detail lazily
  N.state.activeSwarm = sw;
  N.state.selectedSwarmItem = { kind: 'member', id: 'w-1' };
  N.swarm.renderDetailInspector();
  assert(memberFetchCalls === 1 && bodyEl.innerHTML.includes('Loading full details...'), 'lazy member fetch triggers for brief_omitted');
  pendingMemberResolvers['swm-memo:w-1']({
    ...bigMembers['w-1'],
    brief_omitted: false,
    subscriptions_omitted: false,
    brief: 'HYDRATED_MEMBER_BRIEF',
    subscriptions: ['task:task_1'],
  });
  await flushMicrotasks();
  assert(!bodyEl.innerHTML.includes('Loading full details...') && bodyEl.innerHTML.includes('HYDRATED_MEMBER_BRIEF'),
    'member detail inspector hydrates brief and clears loading hint');

  // Fallback gracefully when helper returns null or is unavailable
  N.api.fetchSwarmTaskDetail = async () => null;
  bigTasks['task_null'] = { name: 'task_null', status: 'accepted', detail_omitted: true, report_summary: 'Compact summary fallback' };
  N.state.selectedSwarmItem = { kind: 'task', id: 'task_null' };
  N.swarm.renderDetailInspector();
  await flushMicrotasks();
  assert(!bodyEl.innerHTML.includes('Loading full details...') && bodyEl.innerHTML.includes('Compact summary fallback'),
    'null task detail response falls back gracefully to compact summary');

  delete N.api.fetchSwarmTaskDetail;
  bigTasks['task_nohelper'] = { name: 'task_nohelper', status: 'accepted', detail_omitted: true, report_summary: 'No-helper compact fallback' };
  N.state.selectedSwarmItem = { kind: 'task', id: 'task_nohelper' };
  N.swarm.renderDetailInspector();
  assert(!bodyEl.innerHTML.includes('Loading full details...') && bodyEl.innerHTML.includes('No-helper compact fallback'),
    'missing fetchSwarmTaskDetail helper falls back cleanly without loading state');

  // Regression #4: A -> B -> A re-selection while A is still in flight still hydrates A on resolution
  let resolveA;
  N.api.fetchSwarmTaskDetail = () => new Promise((r) => { resolveA = r; });
  bigTasks['task_reselect_a'] = { name: 'task_reselect_a', status: 'accepted', detail_omitted: true, report_summary: 'Compact A' };
  bigTasks['task_reselect_b'] = { name: 'task_reselect_b', status: 'accepted', report_summary: 'Task B' };
  N.state.activeSwarm = sw;
  N.state.selectedSwarmItem = { kind: 'task', id: 'task_reselect_a' };
  N.swarm.renderDetailInspector();
  N.state.selectedSwarmItem = { kind: 'task', id: 'task_reselect_b' };
  N.swarm.renderDetailInspector();
  N.state.selectedSwarmItem = { kind: 'task', id: 'task_reselect_a' };
  N.swarm.renderDetailInspector();
  assert(bodyEl.innerHTML.includes('Loading full details...'), 'A re-selected while in flight still shows loading hint');
  resolveA({ ...bigTasks['task_reselect_a'], detail_omitted: false, report_summary: 'HYDRATED_A_AFTER_ABA' });
  await flushMicrotasks();
  assert(!bodyEl.innerHTML.includes('Loading full details...') && bodyEl.innerHTML.includes('HYDRATED_A_AFTER_ABA'),
    'A -> B -> A re-selection still renders hydrated detail cleanly on resolve');

  // Regression #3: Expanded member drawer clears Loading full details when helper returns null or rejects (w-10/w-11 in initial 80 window)
  // Set helper BEFORE dispatching memberExpandedToggled because store subscriber synchronously renders members on expand.
  N.api.fetchSwarmMemberDetail = async () => null;
  N.store.dispatch(N.actions.memberExpandedToggled('w-10', true));
  N.swarm.renderSubTab('members');
  const memList = byIdMap['members-list'];
  assert(memList.innerHTML.includes('Loading full details...'), 'expanded omitted member initially shows loading hint');
  await flushMicrotasks();
  assert(!memList.innerHTML.includes('Loading full details...'),
    'expanded member drawer clears Loading full details when fetchSwarmMemberDetail returns null');
  N.api.fetchSwarmMemberDetail = async () => { throw new Error('404'); };
  N.store.dispatch(N.actions.memberExpandedToggled('w-11', true));
  await flushMicrotasks();
  assert(!memList.innerHTML.includes('Loading full details...'),
    'expanded member drawer clears Loading full details when fetchSwarmMemberDetail rejects');
})());
`

	runJSHarness(t, "panels_scale_lazy_hydration_memo", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, prelude, body)

	// Also verify true non-store mode (no 00_store.js -> subSwarmExpanded & childSwarmCache are Map instances)
	nonStoreBody := `
const N = window.__nectere;
let updates = 0;
N.graph.createGraphController = () => ({
  update() { updates += 1; byIdMap['swarm-svg'].innerHTML = '<g class="mounted"></g>'; },
  setSelectedKey() {}, focusNode() {}, resize() {}, getOrientation: () => 'TD',
});
const sw = {
  swarm_id: 'swm-nostore', status: 'active', board_seq: 1,
  members: {}, accords: {}, attention: [], task_order: ['t1'],
  tasks: { t1: { name: 't1', status: 'active', delegated_child_swarm_id: 'c1' } },
};
N.state = { models: [], swarms: [sw], activeSwarm: sw, selectedSwarmId: 'swm-nostore', overviewMode: 'graph', activeSubTab: 'overview' };
N.swarm.renderSubTab('overview');
assert(updates === 1, 'non-store initial render calls update once');
N.swarm.renderSubTab('overview');
assert(updates === 1, 'non-store unchanged state hits memo cache');
N.state.subSwarmExpanded.set('c1', true);
N.swarm.renderSubTab('overview');
assert(updates === 2, 'non-store Map subSwarmExpanded invalidates graph model cache');
N.state.childSwarmCache.set('c1', { swarm: { swarm_id: 'c1', status: 'active', board_seq: 2, tasks: { ct: { status: 'active' } } }, loading: false });
N.swarm.renderSubTab('overview');
assert(updates === 3, 'non-store Map childSwarmCache invalidates graph model cache');
`
	runJSHarness(t, "panels_scale_nonstore_map_memo", appJSFamilyModules("format", "api", "ui", "graph", "swarm"), false, prelude, nonStoreBody)
}

func TestMemberPinReplay_JSRuntime(t *testing.T) {
	prelude := scalePanelDOMHarness + `
for (const id of [
  'tab-swarm', 'subtab-members', 'sw-inspector-panel', 'sw-detail-title', 'sw-detail-body',
  'btn-sw-inspector-chat', 'members-toolbar', 'members-list',
]) makeScaleEl('div', id, 'active');
`
	body := `
const N = window.__nectere;
const member = { name: 'worker', public_id: 'pub1', role: 'worker', state: 'working', pin_decision_omitted: true };
const sw = { swarm_id: 'sw-demo', board_seq: 1, status: 'active', members: { worker: member }, tasks: {}, attention: [] };
N.state = { activeSwarm: sw, activeSubTab: 'members', selectedSwarmItem: { kind: 'member', id: member.name } };
const body = byIdMap['sw-detail-body'];
const list = byIdMap['members-list'];
const btn = (el) => el.querySelector('[data-pin-replay]');
const status = (el) => btn(el).parentNode.querySelector('[role="status"]').textContent;
const flush = async () => { for (let i = 0; i < 6; i++) await Promise.resolve(); };
let detailCalls = 0;
const decision = {
  source_sha256: 'abcd' + '0'.repeat(56) + '1234', rule: 'classify.force_strict', outcome: 'grant',
  reason: 'Strict <pin> disables spillover.',
};
N.api.fetchSwarmMemberDetail = async () => {
  detailCalls++;
  return { name: member.name, public_id: member.public_id, pin_decision: decision };
};
runPromise((async () => {
  N.swarm.renderMembers();
  assert(detailCalls === 0 && !btn(list), 'collapsed member avoids a detail request');
  N.swarm.renderDetailInspector();
  N.state.expandedMembers.add(member.name);
  N.swarm.renderMembers();
  assert(detailCalls === 1 && !btn(body), 'pin-only omission hydrates once for both views');
  await flush();
  for (const el of [body, list]) {
    assert(el.innerHTML.includes('classify.force_strict') && el.innerHTML.includes('abcd…1234')
      && el.innerHTML.includes('Strict &lt;pin&gt;') && btn(el), 'both views show escaped policy detail');
  }
  let resolveReplay;
  let calls = 0;
  let path;
  N.api.fetch = (url) => new Promise((resolve) => { path = url; calls++; resolveReplay = resolve; });
  btn(body).click();
  btn(list).click();
  assert(calls === 1 && path === '/api/swarms/sw-demo/members/worker/pin-replay', 'shared pending replay');
  assert(btn(body).disabled && btn(list).disabled && status(body).includes('Replaying'), 'accessible pending state');
  N.swarm.renderDetailInspector();
  resolveReplay({ public_id: 'pub1', status: 'match' });
  await flush();
  assert(status(body).includes('matches') && status(list).includes('matches') && !btn(list).disabled,
    'replay result survives redraw in both views');
  for (const [result, label] of [
    ['changed', 'differs'], ['different_source', 'source changed'], ['unavailable', 'No recorded'],
    ['unknown', 'failed'], ['reject', 'failed'],
  ]) {
    N.api.fetch = async () => {
      if (result === 'reject') throw new Error('connection closed');
      return { public_id: 'pub1', status: result };
    };
    btn(list).click();
    await flush();
    assert(status(list).includes(label) && !btn(list).disabled, 'drawer status and retry for ' + result);
  }
  N.api.fetch = () => new Promise((resolve) => { resolveReplay = resolve; });
  btn(body).click();
  sw.members.worker = { ...member, pin_decision_omitted: false, pin_decision: decision, public_id: 'pub2' };
  N.swarm.renderDetailInspector();
  resolveReplay({ public_id: 'pub1', status: 'changed' });
  await flush();
  assert(!status(body), 'response for a previous enrollment never appears under its replacement');
})());
`
	runJSHarness(t, "member_pin_replay", appJSFamilyModules("format", "api", "ui", "graph", "swarm"), false, prelude, body)
}

func TestPanelsScale_Memory100xRegressions_JSRuntime(t *testing.T) {
	prelude := scalePanelDOMHarness + `
globalThis.CSS = { escape: String };
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'],
  ['subtab-overview', 'subtab-panel active'],
  ['subtab-members', 'subtab-panel active'],
  ['subtab-board', 'subtab-panel active'],
  ['subtab-proofs', 'subtab-panel active'],
  ['subtab-blackboard', 'subtab-panel active'],
  ['swarm-blockers', 'blockers hidden'],
  ['swarm-switcher-popover', 'popover runs-popover'],
  ['swarm-switcher-bar', 'switcher-triage-bar'],
  ['swarm-switcher-list', 'runs-list'],
  ['swarm-details-drawer', 'details-drawer hidden'],
  ['sw-workspace-split', 'workspace-split'],
  ['sw-inspector-panel', 'inspector-panel hidden'],
  ['sw-inspector-head', 'inspector-head'],
  ['sw-detail-title', 'inspector-title'],
  ['sw-detail-status-pill', 'pill hidden'],
  ['sw-detail-hmetrics', 'h-metrics hidden'],
  ['sw-detail-body', 'inspector-body'],
  ['btn-sw-inspector-chat', 'btn-secondary hidden'],
  ['proofs-bar', 'proofs-bar'],
  ['proofs-summary-text', 'muted-text'],
  ['btn-run-verify', 'btn-ghost'],
  ['proofs-v3-strip', 'meta-row hidden'],
  ['proofs-list', 'proofs-list'],
  ['blackboard-list', 'blackboard-list'],
  ['btn-bb-ancestors', 'btn-secondary hidden'],
  ['members-list', 'members-list'],
  ['board-feed', 'board-feed'],
  ['board-members-datalist', ''],
  ['board-channel-pills', 'facet-pills'],
  ['board-thread-pills', 'facet-pills'],
  ['swarm-hero-header', 'topic-header'],
  ['swarm-hero-actions', 'header-actions'],
  ['btn-sw-tokens', 'token-chip hidden'],
  ['sw-tokens-popover', 'popover hidden'],
]) makeScaleEl('div', id, cls);
`

	body := `
const N = window.__nectere;
N.graph = {
  createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {}, getOrientation: () => 'TD' }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
  extractTaskDeps: () => [],
};
assert(N._panelsLoaded === true, '05_swarm_panels sets N._panelsLoaded=true');
assert(N._peersLoaded === true, '05_swarm_peers sets N._peersLoaded=true');

// 1. redactPaths maxLen slices before split/regex
const hugeErr = '/home/user/repo/secret.go:10\n' + 'x'.repeat(20000);
const slicedErr = N.fmt.redactPaths(hugeErr, 64);
assert(slicedErr.length <= 64 && !slicedErr.includes('/home/user'), 'redactPaths(text, maxLen) slices and redacts: ' + slicedErr.length);

// 2. renderTokenPopover skips hidden popover and caps visible breakdown at 40 + +N more
const tokBtn = byIdMap['btn-sw-tokens'];
const tokPop = byIdMap['sw-tokens-popover'];
const breakdown65 = Array.from({ length: 65 }, (_, i) => ({
  label: 'agent-' + i, input_tokens: 1000, cache_read_tokens: 500, output_tokens: 200,
}));
const usage = { total: { input_tokens: 65000, cache_read_tokens: 32500, output_tokens: 13000, model_calls: 65 }, conversations: 65, breakdown: breakdown65 };
N.fmt.renderTokenPopover(tokBtn, tokPop, usage, 'Agent');
assert(tokPop.innerHTML === '', 'hidden #sw-tokens-popover skips DOM rendering');
tokPop.classList.remove('hidden');
N.fmt.renderTokenPopover(tokBtn, tokPop, usage, 'Agent');
assert(tokPop.querySelectorAll('.token-td-name').length === 40, 'visible token popover caps rows at 40, got ' + tokPop.querySelectorAll('.token-td-name').length);
assert(tokPop.querySelector('[data-token-more]')?.textContent === '+25 more', 'token popover shows +25 more');
tokPop.querySelector('[data-token-more]').click();
assert(tokPop.querySelectorAll('.token-td-name').length === 65, 'clicking +25 more pages next 40 rows');

// 3. mountQuestionCard fixes 2^k click-listener leak (always 1 click listener after 8 clicks)
const qSw = {
  swarm_id: 'swm-q', status: 'active', board_seq: 1, members: {}, tasks: {}, accords: {},
  attention: [{
    id: 'q1', revision: 'r1', pending: true, kind: 'pending_question', member_name: 'w1',
    questions: [{ question: 'Pick one?', options: [{ id: 'a', text: 'Alpha' }, { id: 'b', text: 'Beta' }] }],
  }],
};
N.store.dispatch(N.actions.swarmsLoaded([qSw]));
N.store.dispatch(N.actions.swarmDetailLoaded(qSw));
N.swarm.bindStoreSubscriptions();
N.store.dispatch(N.actions.swarmDetailLoaded({ ...qSw, board_seq: 2 }));
const blockersEl = byIdMap['swarm-blockers'];
const card = blockersEl.querySelector('.blocker-card');
assert(Boolean(card), 'question blocker card mounted');
assert((card.listeners.click || []).length === 1, 'initial mount attaches exactly 1 click listener, got ' + (card.listeners.click || []).length);
for (let k = 0; k < 8; k += 1) {
  const opt = card.querySelector(k % 2 === 0 ? '[data-q-opt="a"]' : '[data-q-opt="b"]');
  opt.click();
}
assert((card.listeners.click || []).length === 1, 'after 8 option clicks card still has exactly 1 click listener (no 2^k leak), got ' + (card.listeners.click || []).length);

// 4. Proofs sliding window + single-item ensureProofRawJson (LRU<=4, <=512KiB, 64KiB preview)
const proofItems = Array.from({ length: 120 }, (_, i) => ({
  name: 'task_' + i, kind: 'task_handoff', verified: true, outcome: 'completed', head: 'abc' + i,
}));
N.state.proofSwarmId = 'swm-q';
N.state.proofReport = { all_verified: true, total_checked: 120, verified_at_utc: '2026-12-17T00:00:00Z', items: proofItems };
if (N.store) N.store.dispatch(N.actions.proofsLoaded('swm-q', N.state.proofReport, { hasRaw: false }));
const proofsList = byIdMap['proofs-list'];
proofsList.clientHeight = 400;
N.swarm.renderSubTab('proofs');
const pRows = proofsList.querySelectorAll('.proof-item');
assert(pRows.length > 0 && pRows.length <= 72, 'proofs list sliding window bounds mounted items <= 72, got ' + pRows.length);
assert(proofsList.querySelectorAll('.sw-virtual-spacer').length === 2, 'proofs list renders virtual spacers');

let rawItemCalls = 0;
let wholeTreeRawCalls = 0;
N.api.verifySwarm = async (_id, o) => { if (o?.raw) wholeTreeRawCalls += 1; return { items: [] }; };
N.api.getProofItemRaw = async (_sid, idx) => {
  rawItemCalls += 1;
  return JSON.stringify({ idx, payload: 'A'.repeat(180 * 1024) });
};
N.swarm.bindEvents();
runPromise((async () => {
  // Expand item 0 via [data-proof-toggle] -> fetches single item via N.api.getProofItemRaw, never whole-tree raw:true
  const tog0 = proofsList.querySelector('[data-proof-toggle="0"]');
  assert(Boolean(tog0), 'proof toggle 0 rendered');
  tog0.click();
  for (let i = 0; i < 6; i += 1) await Promise.resolve();
  assert(rawItemCalls === 1 && wholeTreeRawCalls === 0, 'expanding proof item fetches single item via getProofItemRaw without whole-tree raw:true');
  // Re-render proofs list and verify DOM preview is truncated at <= 64 KiB + notice
  N.swarm.renderSubTab('proofs');
  const pre0 = byIdMap['proof-json-0'];
  assert(pre0 && pre0.textContent.includes('truncated at 64 KiB') && pre0.textContent.length < 70000,
    'proof DOM preview truncated at 64 KiB, got len=' + (pre0 && pre0.textContent.length));
  // Expanding items 1, 2, 3 exercises byte-capped LRU (512 KiB) without calling whole-tree raw:true
  for (const idx of [1, 2, 3]) {
    proofsList.querySelector('[data-proof-toggle="' + idx + '"]').click();
    for (let i = 0; i < 6; i += 1) await Promise.resolve();
  }
  assert(rawItemCalls === 4 && wholeTreeRawCalls === 0, 'each expanded proof fetches only its single item');
  // Re-expanding item 3 (still in 512 KiB LRU) hits cache; re-expanding item 0 (evicted) re-fetches
  proofsList.querySelector('[data-proof-toggle="3"]').click();
  proofsList.querySelector('[data-proof-toggle="3"]').click();
  for (let i = 0; i < 6; i += 1) await Promise.resolve();
  assert(rawItemCalls === 4, 'recently cached proof item 3 hits 512 KiB LRU without refetch');
  proofsList.querySelector('[data-proof-toggle="0"]').click();
  proofsList.querySelector('[data-proof-toggle="0"]').click();
  for (let i = 0; i < 6; i += 1) await Promise.resolve();
  assert(rawItemCalls === 5, 'evicted proof item 0 refetches via single-item getProofItemRaw');
  const bbList = byIdMap['blackboard-list'];
  bbList.clientHeight = 400;
  const bbEntries = Array.from({ length: 100 }, (_, i) => ({
    swarm_id: 'swm-q', id: 'bb-' + i, seq: i + 1, kind: 'contract', domain: 'd',
    title: 'Entry ' + i, body: 'Body text ' + i, author: 'w1', status: 'open', entry_sha256: 'deadbeef' + i,
    files: Array.from({ length: 35 }, (_, fi) => 'pkg/f' + fi + '.go'),
  }));
  if (N.store) N.store.dispatch(N.actions.blackboardLoaded('swm-q', bbEntries, { count: 100 }));
  else { N.state.bbSwarmId = 'swm-q'; N.state.bbEntries = bbEntries; }
  N.swarm.renderSubTab('blackboard');
  const bbRows = bbList.querySelectorAll('.bb-entry');
  assert(bbRows.length > 0 && bbRows.length <= 64, 'blackboard sliding window bounds rows <= 64, got ' + bbRows.length);
  assert(bbList.querySelectorAll('.bb-body').length === 0, 'collapsed bb-entry renders zero .bb-body DOM nodes');
  // Toggle open first bb-entry -> lazily renders .bb-body with file chips capped at 20 + +15 more
  bbRows[0].open = true;
  bbRows[0].dispatchEvent({ type: 'toggle' });
  const lazyBody = bbRows[0].querySelector('.bb-body');
  assert(Boolean(lazyBody), 'toggling bb-entry open lazily renders .bb-body');
  assert(lazyBody.querySelectorAll('.pill').length === 20, 'bb-entry caps file chips at 20, got ' + lazyBody.querySelectorAll('.pill').length);
  assert(lazyBody.querySelector('[data-bb-files-more]')?.textContent === '+15 more', 'bb-entry shows +15 more file chips');

  // 5. Detail inspector: sameDomKey guard, lazy accord hydration, 8KiB text truncation, +25 owned_paths paging, closeInspector clears DOM
  let accordDetailCalls = 0;
  N.api.getSwarmAccordDetail = async (_sid, gid) => {
    accordDetailCalls += 1;
    return {
      accord: {
        gate_id: gid, phase: 'decided', privacy: 'public', detail_omitted: false,
        purpose: 'P'.repeat(12000),
        voters: Array.from({ length: 40 }, (_, i) => 'v' + i),
        options: Array.from({ length: 30 }, (_, i) => ({ id: 'o' + i, title: 'Opt ' + i })),
        ballots: Array.from({ length: 35 }, (_, i) => ({ voter: 'v' + i, option_id: 'o0', rationale: 'R'.repeat(100) })),
        vetoes: [], released_rationales: [],
      },
    };
  };
  const swAcc = {
    ...qSw,
    accords: { g1: { gate_id: 'g1', phase: 'decided', privacy: 'public', detail_omitted: true, voters: [], options: [] } },
  };
  if (N.store) {
    N.store.dispatch(N.actions.swarmDetailLoaded(swAcc));
    N.store.dispatch(N.actions.itemSelected({ kind: 'accord', id: 'g1' }));
  } else {
    N.state.activeSwarm = swAcc;
    N.state.selectedSwarmItem = { kind: 'accord', id: 'g1' };
  }
  const inspBody = byIdMap['sw-detail-body'];
  N.swarm.renderDetailInspector();
  assert(accordDetailCalls === 1, 'omitted accord triggers lazy N.api.getSwarmAccordDetail');
  for (let i = 0; i < 6; i += 1) await Promise.resolve();
  assert(inspBody.innerHTML.includes('Showing 8 KiB'), 'huge accord purpose truncated at 8 KiB with Show more');
  assert(inspBody.innerHTML.includes('Showing 25 of 40 voters'), 'accord voters paged at +25');
  assert(inspBody.innerHTML.includes('Showing 25 of 30 options'), 'accord options paged at +25');
  assert(inspBody.innerHTML.includes('Showing 25 of 35 ballots'), 'accord ballots paged at +25');
  const inspSets = inspBody._setHtmlCount;
  N.swarm.renderDetailInspector();
  assert(inspBody._setHtmlCount === inspSets, 'inspector sameDomKey skips unchanged rebuild');
  N.swarm.closeInspector();
  assert(inspBody.innerHTML === '', 'closeInspector clears #sw-detail-body innerHTML');

  // 6. resetDetailWindows clears all 7 detail DOM containers
  N.swarm.resetDetailWindows();
  for (const id of ['members-list', 'board-feed', 'proofs-list', 'blackboard-list', 'board-members-datalist', 'board-channel-pills', 'board-thread-pills']) {
    assert(byIdMap[id].innerHTML === '', 'resetDetailWindows cleared #' + id);
  }

  // 7. Peers drawer: cap #peers-msg-to at 50, sameDomKey on #peers-overlap-banner, clear body on close
  const manySwarms = Array.from({ length: 80 }, (_, i) => ({ swarm_id: 'peer-' + i, title: 'Peer ' + i, root_swarm_id: 'peer-' + i }));
  const wsRep = { ws_key: '/repo', version: 1, bus_seq: 1, dirty_unmerged: true, swarms: manySwarms, solos: [], remotes: [] };
  if (N.store) {
    N.store.dispatch(N.actions.workspacesLoaded([wsRep], { peersAt: Date.now(), activeReport: wsRep }));
    N.store.dispatch(N.actions.workspacePeersOpenSet(true));
  } else {
    N.state.wsActiveReport = wsRep;
    N.state.wsPeersOpen = true;
  }
  const toSel = byIdMap['peers-msg-to'];
  const ovBanner = byIdMap['peers-overlap-banner'];
  const peersBody = byIdMap['peers-drawer-body'];
  assert(toSel && toSel.querySelectorAll('option').length === 50, '#peers-msg-to capped at 50 options, got ' + (toSel && toSel.querySelectorAll('option').length));
  const ovSets = ovBanner._setHtmlCount;
  N.swarm.refreshPeers?.(false);
  assert(ovBanner._setHtmlCount === ovSets, '#peers-overlap-banner guarded by sameDomKey');
  assert(peersBody.innerHTML.length > 0, 'peers drawer body populated while open');
  N.swarm.closeWorkspacePeersDrawer();
  assert(peersBody.innerHTML === '', 'closing peers drawer clears #peers-drawer-body');
  assert(wholeTreeRawCalls === 0, 'never called whole-tree verifySwarm({ raw: true })');
})());
`
	runJSHarness(t, "panels_scale_memory_100x", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, prelude, body)
}

func TestPanels_Opt6PanelsChromeCssPerf_JSRuntime(t *testing.T) {
	cssBytes, err := embeddedAssets.ReadFile("assets/styles.css")
	if err != nil {
		t.Fatalf("read styles.css: %v", err)
	}
	css := string(cssBytes)
	assertContainsAll(t, "styles.css", css,
		".svg-sprite, .svg-sprite * { animation: none !important; }",
		"dialog:not([open]) *",
		".hidden *",
		".subtab-panel:not(.active) *",
		`html:is([data-ui-paused="1"], [data-host-occluded="1"]) .g-node.state-echo .node-echo { animation: none !important; opacity: 0 !important; }`,
		`html[data-low-power="1"]`,
		"svg.glyph.is-spinning",
		".plan-dialog, #swarm-details-drawer, #sw-inspector-panel { contain: layout style paint; }",
		".tab-panel { contain: style; }",
	)
	if strings.Contains(css, "dock-ball-bounce") {
		t.Fatalf("styles.css must not retain SVG child transform animation dock-ball-bounce")
	}
	if idx := strings.Index(css, ".glyph-spinner-arc {"); idx >= 0 {
		end := idx + 120
		if end > len(css) {
			end = len(css)
		}
		if strings.Contains(css[idx:end], "arc-spin") {
			t.Fatalf(".glyph-spinner-arc must not animate arc-spin directly on SVG child path")
		}
	}
	idxBytes, err := embeddedAssets.ReadFile("assets/index.html")
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	if !strings.Contains(string(idxBytes), `class="glyph tone-info is-spinning"`) {
		t.Fatalf("index.html #swarm-loading spinner must rotate outer svg.glyph.is-spinning")
	}

	prelude := scalePanelDOMHarness + `
globalThis.CSS = { escape: String };
globalThis.innerWidth = 600;
globalThis.document.documentElement = makeScaleEl('html', '__html', '');
globalThis.document.documentElement.style = {
  _vars: {}, _writes: 0,
  setProperty(k, v) { this._writes += 1; this._vars[k] = v; },
  removeProperty(k) { this._writes += 1; delete this._vars[k]; },
};
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.matchMedia = () => ({ matches: false });
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'],
  ['subtab-overview', 'subtab-panel active'],
  ['subtab-members', 'subtab-panel active'],
  ['subtab-board', 'subtab-panel'],
  ['subtab-proofs', 'subtab-panel active'],
  ['subtab-blackboard', 'subtab-panel active'],
  ['plan-detail', 'plan-dialog'],
  ['members-toolbar', 'control-row hidden'],
  ['members-list', 'members-list'],
  ['board-feed', 'board-feed'],
  ['board-facet-bar', 'board-facet-bar hidden'],
  ['board-channel-pills', 'facet-pills'],
  ['board-thread-pills', 'facet-pills hidden'],
  ['board-members-datalist', ''],
  ['board-window-bar', 'subtle-bar hidden'],
  ['proofs-bar', 'proofs-bar'],
  ['proofs-summary-text', 'muted-text'],
  ['btn-run-verify', 'btn-ghost'],
  ['proofs-v3-strip', 'meta-row hidden'],
  ['proofs-list', 'proofs-list'],
  ['blackboard-list', 'blackboard-list'],
  ['btn-bb-ancestors', 'btn-secondary hidden'],
  ['swarm-switcher-popover', 'popover runs-popover'],
  ['swarm-switcher-bar', 'switcher-triage-bar'],
  ['swarm-switcher-list', 'runs-list'],
  ['sw-ov-graph-view', ''],
  ['sw-ov-list-view', 'hidden'],
  ['swarm-graph-box', ''],
  ['swarm-svg', ''],
  ['swarm-graph-empty', 'hidden'],
  ['workspace-graph-box', 'hidden'],
  ['freshness-btn', 'freshness-btn'],
  ['freshness-dot', 'status-dot muted'],
  ['freshness-label', 'freshness-label'],
  ['freshness-mesh-badge', 'mesh-badge hidden'],
  ['freshness-popover', 'popover'],
  ['freshness-mesh-section', 'mesh-section'],
  ['freshness-mesh-summary', 'mesh-summary'],
  ['freshness-mesh-alert', 'mesh-alert hidden'],
  ['freshness-mesh-peers', 'mesh-peers-list'],
]) makeScaleEl('div', id, cls);
byIdMap['plan-detail'].open = false;
`
	body := `
runPromise((async () => {
  const N = window.__nectere;
  const C = N._swarmInternals;
  let modalOpen = false;
  let graphUpdates = 0;
  let lineageCalls = 0;
  N.graph = {
    isPlanDetailOpen: () => modalOpen,
    createGraphController: () => ({
      update() { graphUpdates += 1; byIdMap['swarm-svg'].innerHTML = '<g/>'; },
      setSelectedKey() {}, focusNode() {}, resize() {}, clearLayers() {}, releaseTransient() {},
      clearManualOrientation() {}, getOrientation: () => 'TD',
    }),
    computeTaskRecoveryLineage: () => { lineageCalls += 1; return { supersededBy: new Map(), bypassedBy: new Map() }; },
    extractTaskDeps: () => [],
  };
  N.api.getSwarmTree = async () => ({ tree: null });
  N.api.getSwarmUsage = async () => ({ total: {} });
  N.api.getSwarmBlackboard = async () => ({ entries: [] });
  N.api.listWorkspaces = async () => ({ workspaces: [] });
  N.api.getWorkspaceEvents = async () => ({ events: [], head_seq: 0 });
  N.api.getWorkspaceGraph = async () => ({ ws_key: '/repo', swarms: [{ swarm_id: 'sw-list' }] });
  N.ui.bindStoreSubscriptions?.();

  // 1. glyphHtml adds is-spinning to outer <svg> for g-running.
  assert(N.fmt.glyphHtml('g-running', 'tone-info').includes('class="glyph tone-info is-spinning"'), 'glyphHtml adds is-spinning');
  assert(!N.fmt.glyphHtml('g-ok', 'tone-ok').includes('is-spinning'), 'glyphHtml omits is-spinning for g-ok');

  // 2. Topbar Listen board-sync gate + N.swarm.syncBoardForActiveSwarm + 304 playback sync skip.
  let listening = false;
  let playbackSyncs = 0;
  N.runPlayback = { isListening: () => listening, sync: () => { playbackSyncs += 1; } };
  byIdMap['plan-detail'].open = false;
  assert(C.isBoardPanelReachable() === false, 'board unreachable when plan-detail closed and not listening');
  listening = true;
  assert(C.isBoardPanelReachable() === true, 'board reachable when N.runPlayback.isListening() is true');
  assert(typeof N.swarm.syncBoardForActiveSwarm === 'function', 'syncBoardForActiveSwarm exposed on N.swarm');

  const sw0 = { swarm_id: 'sw-listen', title: 'Listen', status: 'active', board_seq: 3, tasks: {}, members: {}, accords: {}, attention: [] };
  N.store.dispatch(N.actions.swarmsLoaded([sw0]));
  N.store.dispatch(N.actions.swarmSelected('sw-listen', { preserveAutoFollow: false }));
  N.store.dispatch(N.actions.swarmDetailLoaded(sw0, []));
  N.store.dispatch(N.actions.boardLoaded('sw-listen', [{ seq: 3, text: 'hi' }], 3));
  N.api.currentConvId = () => '';
  N.api.setTabTitle = () => {};
  const fetched = [];
  N.api.fetch = async (url) => {
    fetched.push(url);
    if (url === '/api/swarms') return { _notModified: true };
    if (url.startsWith('/api/swarms/sw-listen?')) return { _notModified: true };
    if (url.includes('/board?')) return { entries: [{ seq: 3, text: 'hi' }, { seq: 4, text: 'yo' }], head_seq: 4 };
    return {};
  };
  listening = false;
  playbackSyncs = 0;
  await N.swarm.refresh({ priority: 'high' });
  assert(playbackSyncs === 0, '304 skips N.runPlayback.sync when not listening, got ' + playbackSyncs);
  listening = true;
  await N.swarm.refresh({ priority: 'high' });
  assert(playbackSyncs === 1, '304 calls N.runPlayback.sync when listening, got ' + playbackSyncs);
  N.store.dispatch(N.actions.swarmDetailLoaded({ ...sw0, board_seq: 4 }, []));
  await N.swarm.syncBoardForActiveSwarm();
  assert(fetched.some((u) => u.includes('/api/swarms/sw-listen/board?since=3')), 'N.swarm.syncBoardForActiveSwarm fetches delta for activeSwarm');

  // 3. applySwarmUsage deduplicates USAGE_LOADED after USAGE_CACHE_SET.
  const usagePayload = { total: { input_tokens: 42, output_tokens: 8 } };
  N.store.dispatch(N.actions.usageCacheSet('sw-listen', { key: 'k', watermark: 'w', data: usagePayload, at: 1 }));
  let usageLoadedCount = 0;
  const origDispatch = N.store.dispatch;
  N.store.dispatch = (a) => { if (a?.type === 'USAGE_LOADED') usageLoadedCount += 1; return origDispatch(a); };
  C.applySwarmUsage('sw-listen', usagePayload, false);
  assert(usageLoadedCount === 0, 'applySwarmUsage skips USAGE_LOADED when USAGE_CACHE_SET already stored same payload');
  C.applySwarmUsage('sw-listen', { total: { input_tokens: 99, output_tokens: 1 } }, false);
  assert(usageLoadedCount === 1, 'applySwarmUsage dispatches USAGE_LOADED for new payload');
  N.store.dispatch = origDispatch;

  // 4. isOverviewOccluded respects N.graph.isPlanDetailOpen() and flushes when dialog closes.
  N.swarm.bindEvents();
  assert((byIdMap['board-feed'].listeners.scroll || []).length === 0, 'bindEvents must not attach duplicate #board-feed scroll listener');
  modalOpen = true;
  assert(C.isOverviewOccluded() === true, 'isOverviewOccluded true when N.graph.isPlanDetailOpen() is true');
  const updatesBefore = graphUpdates;
  N.store.dispatch(N.actions.swarmDetailLoaded({ ...sw0, board_seq: 5, tasks: { t1: { name: 't1', status: 'active' } }, task_order: ['t1'] }, []));
  assert(graphUpdates === updatesBefore, 'overview skipped while modal open');
  modalOpen = false;
  byIdMap['plan-detail'].dispatchEvent({ type: 'close' });
  assert(graphUpdates === updatesBefore + 1, 'overview flushed when dialog closed');

  // 5. graphModelCache fast-path skips computeTaskRecoveryLineage on unchanged inputs.
  const linBefore = lineageCalls;
  N.swarm.renderSubTab('overview');
  N.swarm.renderSubTab('overview');
  assert(lineageCalls === linBefore, 'unchanged overview render hits lineage/graphModelCache without recomputing');

  // 6. renderSwarmList caps at 100 + '+N more' button and expands on click.
  const bigTasks = {};
  const bigOrder = [];
  for (let i = 0; i < 240; i += 1) {
    const n = 'task_' + i;
    bigOrder.push(n);
    bigTasks[n] = { name: n, status: 'active' };
  }
  const listSw = { ...sw0, swarm_id: 'sw-list', tasks: bigTasks, task_order: bigOrder, accords: {}, accord_order: [] };
  N.store.dispatch(N.actions.swarmDetailLoaded(listSw, [], { activate: true }));
  const listBox = byIdMap['sw-ov-list-view'];
  C.renderSwarmList(listSw);
  assert(listBox.querySelectorAll('.flat-row').length === 100, 'renderSwarmList caps at 100 tasks');
  const moreBtn = listBox.querySelector('[data-list-more="tasks"]');
  assert(moreBtn && moreBtn.textContent === '+140 more', 'renderSwarmList renders +140 more button');
  moreBtn.click();
  assert(listBox.querySelectorAll('.flat-row').length === 200, 'clicking +N more expands to 200 tasks');

  // 7. Workspace graph preserveView ignores volatile wsGraphAt.
  const preserveSeen = [];
  N.wsGraph = { render: (_box, _data, opts) => preserveSeen.push(Boolean(opts.preserveView)) };
  N.store.dispatch(N.actions.graphScopeSet('workspace'));
  N.store.dispatch(N.actions.workspaceGraphLoaded('/repo', { ws_key: '/repo', swarms: [{ swarm_id: 'sw-list' }] }, { graphAt: 1000 }));
  N.store.dispatch(N.actions.workspaceGraphLoaded('/repo', { ws_key: '/repo', swarms: [{ swarm_id: 'sw-list' }] }, { graphAt: 2000 }));
  assert(preserveSeen[preserveSeen.length - 1] === true, 'preserveView true across wsGraphAt updates: ' + JSON.stringify(preserveSeen));
  N.store.dispatch(N.actions.graphScopeSet('swarm'));

  // 8. Read-before-write on renderSwarmMembers (clientHeight read before scrollTop write).
  const mList = byIdMap['members-list'];
  const ops = [];
  let stVal = 120;
  Object.defineProperty(mList, 'scrollTop', { get: () => { ops.push('r:st'); return stVal; }, set: (v) => { ops.push('w:st'); stVal = v; } });
  Object.defineProperty(mList, 'clientHeight', { get: () => { ops.push('r:ch'); return 400; } });
  const mSw = { ...sw0, swarm_id: 'sw-rbw', members: { a: { name: 'a', role: 'worker', state: 'working' } }, tasks: {} };
  N.store.dispatch(N.actions.swarmDetailLoaded(mSw, [], { activate: true }));
  N.swarm.renderMembers();
  assert(ops.indexOf('r:ch') >= 0 && (ops.indexOf('w:st') < 0 || ops.indexOf('r:ch') < ops.indexOf('w:st')),
    'renderSwarmMembers reads clientHeight before writing scrollTop: ' + JSON.stringify(ops));

  // 9. renderFederationMesh uses <=16 single spans/peer in equalizer & charge modes; clampPopover does 0 writes when unclamped.
  N.state.federationMesh = { configured: true, count: 1, eligible_count: 1, peers: [{ peer_number: 'p1', peer_short_id: 'p1', profile_name: 'alpha', online: true, state: 'online', hello_verified: true, free_slots: 4, max_local_workers: 8, rtt_ms: 10 }] };
  N.ui.setProgressStyle('equalizer', { persist: false });
  N.ui.renderFederationMesh();
  const eqCrown = byIdMap['freshness-mesh-peers'].querySelector('.mesh-slot-crown');
  assert(eqCrown && eqCrown.querySelectorAll('span').length === 16, 'equalizer crown uses 16 single spans, got ' + eqCrown?.querySelectorAll('span').length);
  assert(byIdMap['freshness-mesh-peers'].innerHTML.includes('ms-eq-1'), 'equalizer retains ms-eq-1');
  N.ui.setProgressStyle('charge', { persist: false });
  N.ui.renderFederationMesh();
  const chCrown = byIdMap['freshness-mesh-peers'].querySelector('.mesh-slot-crown');
  assert(chCrown && chCrown.querySelectorAll('span').length === 16, 'charge crown uses 16 single spans');

  let tfWrites = 0;
  const pop = byIdMap['freshness-popover'];
  let tfVal = '';
  Object.defineProperty(pop.style, 'transform', { get: () => tfVal, set: (v) => { tfWrites += 1; tfVal = v; } });
  pop.getBoundingClientRect = () => ({ left: 20, right: 300, top: 10, bottom: 100 });
  N.ui.clampPopover(pop);
  assert(tfWrites === 0, 'clampPopover writes 0 times when inside viewport, got ' + tfWrites);

  // 10. applyPlasmaBrightnessDOM coalesces into one rAF and skips unchanged writes.
  const origRaf = globalThis.requestAnimationFrame;
  const rafQ = [];
  globalThis.requestAnimationFrame = (fn) => { rafQ.push(fn); return rafQ.length; };
  globalThis.document.documentElement.style._writes = 0;
  N.ui.applyPlasmaBrightnessDOM(110);
  N.ui.applyPlasmaBrightnessDOM(120);
  N.ui.applyPlasmaBrightnessDOM(130);
  assert(rafQ.length === 1 && globalThis.document.documentElement.style._writes === 0, 'plasma writes coalesced into 1 pending rAF');
  rafQ.shift()();
  const wAfter = globalThis.document.documentElement.style._writes;
  assert(wAfter > 0, 'flushing rAF applies plasma vars');
  N.ui.applyPlasmaBrightnessDOM(130);
  assert(rafQ.length === 0 && globalThis.document.documentElement.style._writes === wAfter, 'unchanged plasma value skips rAF and writes');
  globalThis.requestAnimationFrame = origRaf;

  // 11. 05_swarm_events selector memoization skips ws.workspaces.map & partitionWorkspacePeers on unrelated dispatch.
  let peerPartCalls = 0;
  const origPart = C.partitionWorkspacePeers;
  C.partitionWorkspacePeers = (...a) => { peerPartCalls += 1; return origPart(...a); };
  N.store.dispatch(N.actions.modelsLoaded([{ model_enum: 'M1', label: 'M1' }]));
  const partAfterFirst = peerPartCalls;
  N.store.dispatch(N.actions.modelsLoaded([{ model_enum: 'M2', label: 'M2' }]));
  assert(peerPartCalls === partAfterFirst, 'chrome selector memoized across unrelated modelsLoaded dispatch');
  C.partitionWorkspacePeers = origPart;

  // 12. Switcher list read-before-write & 05_swarm_outcome 120ms profile filter debounce.
  const swList = byIdMap['swarm-switcher-list'];
  const swOps = [];
  let swSt = 80;
  Object.defineProperty(swList, 'scrollTop', { get: () => { swOps.push('r:st'); return swSt; }, set: (v) => { swOps.push('w:st'); swSt = v; } });
  Object.defineProperty(swList, 'clientHeight', { get: () => { swOps.push('r:ch'); return 400; } });
  N.store.dispatch(N.actions.swarmsLoaded([sw0, { ...sw0, swarm_id: 'sw-2', title: 'Two' }]));
  N.swarm.renderSwitcherList();
  assert(swOps.indexOf('r:ch') >= 0 && (swOps.indexOf('w:st') < 0 || swOps.indexOf('r:ch') < swOps.indexOf('w:st')),
    'renderSwarmSwitcherList reads clientHeight before writing scrollTop: ' + JSON.stringify(swOps));
})());
`
	runJSHarness(t, "panels_opt6_perf_contracts", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, prelude, body)
}
