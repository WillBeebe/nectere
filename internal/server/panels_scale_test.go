package server

import "testing"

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
assert(rows1.length === 80, 'expected <=80 initial member rows, got ' + rows1.length);
assert(btnAll.textContent.includes('1002'), 'All count reflects all 1002 members: ' + btnAll.textContent);
assert(btnWorking.textContent.includes('651'), 'Working count reflects 651 working members: ' + btnWorking.textContent);
assert(byIdMap['members-role-summary'] && byIdMap['members-role-summary'].textContent.includes('750 workers') && byIdMap['members-role-summary'].textContent.includes('251 verifiers'),
  'role summary accurately shows 750 workers and 251 verifiers');
const moreBtn = list.querySelector('[data-members-more]');
assert(moreBtn && moreBtn.textContent.includes('922 remaining'), 'Show more shows 922 remaining: ' + (moreBtn && moreBtn.textContent));

// Signature skip on unchanged state
const setsBefore = list._setHtmlCount;
N.swarm.renderSubTab('members');
assert(list._setHtmlCount === setsBefore, 'repeat render with unchanged members must skip innerHTML rebuild');

// Click Show more (+100)
moreBtn.click();
assert(list.querySelectorAll('.member-item').length === 180, 'clicking Show more loads +100 (180 total)');
assert(list.querySelector('[data-members-more]').textContent.includes('822 remaining'), 'remaining updates to 822');

// Scroll-near-bottom autoload (+100)
list.scrollTop = list.scrollHeight - list.clientHeight - 40;
list.dispatchEvent({ type: 'scroll' });
assert(list.querySelectorAll('.member-item').length === 280, 'scroll-near-bottom autoloads +100 (280 total)');

// Search matches across ALL 1,002 members even past initial window
memFilterInput.value = 'verifier-0250';
N.swarm.renderSubTab('members');
const matchedRows = list.querySelectorAll('.member-item');
assert(matchedRows.length === 1 && list.innerHTML.includes('@verifier-0250'), 'filter searches all 1002 members and finds @verifier-0250');
memFilterInput.value = '';
N.swarm.renderSubTab('members');
assert(list.querySelectorAll('.member-item').length === 80, 'clearing filter resets window cleanly to 80');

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
assert(renderedEntries.length === 120, 'initial board window renders latest <= 120 entries, got ' + renderedEntries.length);
assert(renderedEntries[0].getAttribute('data-seq') === '1481' && renderedEntries[119].getAttribute('data-seq') === '1600',
  'board window shows latest 1481..1600 slice');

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

// Clicking Load older expands window by +120
const loadOlderBtn = byIdMap['btn-board-load-older'];
assert(loadOlderBtn && !loadOlderBtn.classList.contains('hidden'), 'Load older button is visible');
loadOlderBtn.click();
assert(feed.querySelectorAll('.board-entry').length === 240, 'Load older expands board entries to 240');

// Toggle +N more channel facets
chanBox.querySelector('[data-facet-expand]').click();
assert(chanBox.querySelectorAll('.facet-pill').length > 20, 'expanding +N more reveals all channels');
chanBox.querySelector('[data-facet-expand]').click();
assert(chanBox.querySelectorAll('.facet-pill').length <= 20, 'toggling Show fewer collapses channels back <= 20');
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
assert(cards1.length === 60, 'switcher caps initial rows to <= 60, got ' + cards1.length);
const firstRowSegs = cards1[0].querySelectorAll('.board-step-seg');
assert(firstRowSegs.length === 48, 'switcher downsamples 801 task_buckets to <= 48 spans, got ' + firstRowSegs.length);
assert(firstRowSegs.some((s) => s.classList.contains('is-failed')), 'proportional downsampling preserves failed status');
assert(cards1[0].textContent.includes('500/801'), 'accurate 500/801 task count preserved despite bucket downsampling: ' + cards1[0].textContent);

// Switcher signature cache skips unchanged render
const listSetsBefore = swList._setHtmlCount;
N.swarm.renderSwitcherList();
assert(swList._setHtmlCount === listSetsBefore, 'repeat switcher render with unchanged data skips innerHTML rebuild');

// Show more and scroll autoload on switcher
swList.querySelector('[data-switcher-more]').click();
assert(swList.querySelectorAll('.run-picker-item').length === 120, 'switcher Show more adds +60 (120 rows)');
swList.scrollTop = swList.scrollHeight - swList.clientHeight - 20;
swList.dispatchEvent({ type: 'scroll' });
assert(swList.querySelectorAll('.run-picker-item').length === 180, 'switcher scroll autoload adds +60 (180 rows)');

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

// Blockers caps to <= 15 + '+N more' toggle (triggered cleanly via store subscription)
const blockersEl = byIdMap['swarm-blockers'];
N.store.dispatch(N.actions.swarmDetailLoaded({ ...activeSw, board_seq: 99 }));
assert(blockersEl.querySelectorAll('.blocker-card').length === 15, 'blockers capped <= 15 items initially, got ' + blockersEl.querySelectorAll('.blocker-card').length);
const blkMore = blockersEl.querySelector('[data-blockers-more]');
assert(blkMore && blkMore.textContent === '+185 more', 'blockers toggle displays +185 more: ' + (blkMore && blkMore.textContent));
blkMore.click();
assert(blockersEl.querySelectorAll('.blocker-card').length === 200, 'clicking +N more reveals all 200 blockers');
blockersEl.querySelector('[data-blockers-more]').click();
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
assert(bodyEl.querySelectorAll('.stripe-card').length === 60, 'clicking +35 more reveals all 60 reviews');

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
