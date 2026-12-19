package server

import (
	"testing"
)

func TestTriagePanelsAndOverviewCTA_JSRuntime(t *testing.T) {
	prelude := `
const __domEls = new Map();
const __parseTagAttrs = (raw) => {
  const out = {};
  for (const m of String(raw || "").matchAll(/([a-zA-Z0-9_:-]+)(?:\s*=\s*"([^"]*)")?/g)) {
    out[m[1]] = m[2] === undefined ? "" : m[2];
  }
  return out;
};
const __mkEl = (tagName, id) => {
  const attrs = {};
  const ls = {};
  let html = "";
  let text = "";
  let children = [];
  const dataset = new Proxy({}, {
    get: (_t, prop) => {
      const k = "data-" + String(prop).replace(/[A-Z]/g, (c) => "-" + c.toLowerCase());
      return attrs[k];
    },
    set: (_t, prop, val) => {
      const k = "data-" + String(prop).replace(/[A-Z]/g, (c) => "-" + c.toLowerCase());
      attrs[k] = String(val);
      return true;
    },
  });
  const classSet = new Set();
  const el = {
    tagName: String(tagName || "div").toUpperCase(),
    id: id || "",
    hidden: false,
    disabled: false,
    value: "",
    open: false,
    scrollTop: 0,
    scrollLeft: 0,
    clientWidth: 960,
    clientHeight: 720,
    dataset,
    style: {},
    parentElement: null,
    onclick: null,
    onchange: null,
    classList: {
      add: (...xs) => xs.forEach((x) => classSet.add(x)),
      remove: (...xs) => xs.forEach((x) => classSet.delete(x)),
      toggle: (x, f) => {
        if (f === undefined) { classSet.has(x) ? classSet.delete(x) : classSet.add(x); }
        else if (f) classSet.add(x);
        else classSet.delete(x);
      },
      contains: (x) => classSet.has(x),
    },
    setAttribute: (k, v) => {
      attrs[k] = String(v);
      if (k === "id") el.id = String(v);
      if (k === "hidden") el.hidden = true;
      if (k === "class") {
        classSet.clear();
        for (const c of String(v).split(/\s+/).filter(Boolean)) classSet.add(c);
      }
    },
    getAttribute: (k) => (k in attrs ? attrs[k] : null),
    hasAttribute: (k) => (k in attrs),
    removeAttribute: (k) => {
      delete attrs[k];
      if (k === "hidden") el.hidden = false;
    },
    addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener: (ev, fn) => {
      if (ls[ev]) ls[ev] = ls[ev].filter((f) => f !== fn);
    },
    dispatchEvent: (ev) => {
      const type = ev && ev.type ? ev.type : String(ev || "");
      const eventObj = Object.assign({ type, target: el, currentTarget: el, preventDefault() {}, stopPropagation() {} }, typeof ev === "object" ? ev : {});
      if (type === "click" && typeof el.onclick === "function") el.onclick(eventObj);
      for (const fn of (ls[type] || [])) fn(eventObj);
    },
    click: () => { el.dispatchEvent({ type: "click" }); },
    focus: () => {},
    scrollIntoView: () => {},
    contains: (other) => other === el || children.some((c) => c === other || (c.contains && c.contains(other))),
    appendChild: (c) => { if (c) { c.parentElement = el; children.push(c); } return c; },
    append: (...cs) => { for (const c of cs) { if (c && typeof c === "object") { c.parentElement = el; children.push(c); } } },
    prepend: (...cs) => { for (const c of cs.slice().reverse()) { if (c && typeof c === "object") { c.parentElement = el; children.unshift(c); } } },
    replaceChildren: (...cs) => { children = []; for (const c of cs) { if (c && typeof c === "object") { c.parentElement = el; children.push(c); } } },
    insertBefore: (c, ref) => {
      if (!c) return c;
      c.parentElement = el;
      const idx = children.indexOf(ref);
      if (idx >= 0) children.splice(idx, 0, c);
      else children.push(c);
      return c;
    },
    removeChild: (c) => { children = children.filter((x) => x !== c); },
    remove: () => {},
    getBBox: () => ({ x: 0, y: 0, width: 120, height: 36 }),
    getComputedTextLength: () => (el.textContent || "").length * 7,
    matches: (sel) => {
      for (const part of String(sel || "").split(",").map((s) => s.trim()).filter(Boolean)) {
        const attrM = /^\[([a-zA-Z0-9_:-]+)(?:="([^"]*)")?\]$/.exec(part);
        if (attrM) {
          if (attrM[2] === undefined ? (attrM[1] in attrs) : attrs[attrM[1]] === attrM[2]) return true;
        } else if (part.startsWith("#") && el.id === part.slice(1)) {
          return true;
        } else if (part.startsWith(".") && classSet.has(part.slice(1))) {
          return true;
        } else if (el.tagName === part.toUpperCase()) {
          return true;
        }
      }
      return false;
    },
    closest: (sel) => {
      let cur = el;
      while (cur) {
        if (cur.matches && cur.matches(sel)) return cur;
        cur = cur.parentElement;
      }
      return null;
    },
    querySelectorAll: (sel) => {
      const out = [];
      const walk = (cur) => {
        for (const ch of (cur._children || [])) {
          if (ch.matches && ch.matches(sel)) out.push(ch);
          walk(ch);
        }
      };
      walk(el);
      return out;
    },
    querySelector: (sel) => el.querySelectorAll(sel)[0] || null,
    getBoundingClientRect: () => ({ top: 0, left: 0, width: 960, height: 480 }),
  };
  Object.defineProperty(el, "_children", { get: () => children });
  Object.defineProperty(el, "className", {
    get: () => Array.from(classSet).join(" "),
    set: (v) => {
      classSet.clear();
      for (const c of String(v || "").split(/\s+/).filter(Boolean)) classSet.add(c);
    },
  });
  Object.defineProperty(el, "textContent", {
    get: () => text || html.replace(/<[^>]+>/g, ""),
    set: (v) => { text = String(v == null ? "" : v); html = ""; children = []; },
  });
  Object.defineProperty(el, "innerHTML", {
    get: () => html,
    set: (v) => {
      html = String(v == null ? "" : v);
      text = "";
      children = [];
      for (const m of html.matchAll(/<(button|a)\b([^>]*)>([\s\S]*?)<\/\1>/gi)) {
        const ch = __mkEl(m[1], "");
        ch.parentElement = el;
        const pAttrs = __parseTagAttrs(m[2]);
        for (const [k, val] of Object.entries(pAttrs)) ch.setAttribute(k, val);
        if (pAttrs.id && !__domEls.has(pAttrs.id)) __domEls.set(pAttrs.id, ch);
        ch.textContent = m[3].replace(/<[^>]+>/g, "");
        children.push(ch);
      }
    },
  });
  el._triggerClickChild = (ch) => {
    const ev = { type: "click", target: ch, currentTarget: el, preventDefault() {}, stopPropagation() {} };
    if (typeof el.onclick === "function") el.onclick(ev);
    for (const fn of (ls.click || [])) fn(ev);
  };
  return el;
};
const __getEl = (id) => {
  if (!id) return null;
  if (!__domEls.has(id)) __domEls.set(id, __mkEl("div", id));
  return __domEls.get(id);
};
globalThis.window = globalThis;
globalThis.location = { search: "", pathname: "/", hash: "" };
globalThis.history = { replaceState: () => {}, pushState: () => {} };
globalThis.localStorage = { _d: {}, getItem: (k) => (k in globalThis.localStorage._d ? globalThis.localStorage._d[k] : null), setItem: (k, v) => { globalThis.localStorage._d[k] = String(v); }, removeItem: (k) => { delete globalThis.localStorage._d[k]; } };
globalThis.sessionStorage = { _d: {}, getItem: (k) => (k in globalThis.sessionStorage._d ? globalThis.sessionStorage._d[k] : null), setItem: (k, v) => { globalThis.sessionStorage._d[k] = String(v); } };
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
globalThis.cancelAnimationFrame = () => {};
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.document = {
  documentElement: __mkEl("html", ""),
  body: __mkEl("body", ""),
  head: __mkEl("head", ""),
  hidden: false,
  visibilityState: "visible",
  getElementById: (id) => __getEl(id),
  querySelector: (sel) => {
    const m = /^#([a-zA-Z0-9_-]+)$/.exec(String(sel || ""));
    if (m) return __getEl(m[1]);
    return null;
  },
  querySelectorAll: () => [],
  createElement: (tag) => __mkEl(tag, ""),
  createElementNS: (_ns, tag) => __mkEl(tag, ""),
  addEventListener: () => {},
};
`

	body := `
const N = window.__nectere || window;
const C = (N && (N._swarmInternals || N._swarmCommon || N.swarmInternal)) || {};

const seedSwarm = (sw, opts = {}) => {
  const tabEl = __getEl("tab-swarm");
  tabEl.classList.add("active");
  const ovEl = __getEl("subtab-overview");
  ovEl.hidden = false;
  ovEl.classList.remove("hidden");
  ovEl.classList.add("active");
  if (N.store && N.actions) {
    if (N.actions.uiSubtabSet) N.store.dispatch(N.actions.uiSubtabSet("overview"));
    N.store.dispatch(N.actions.swarmSelected(sw.swarm_id));
    N.store.dispatch(N.actions.swarmDetailLoaded(sw, opts.readyTasks || [], {
      effectiveStats: sw.effective_stats || opts.effectiveStats || null,
    }));
    return;
  }
  if (C.S) {
    C.S.activeSwarm = sw;
    C.S.selectedSwarmId = sw.swarm_id;
  }
};

const selectItem = (kind, id) => {
  const item = { kind, id };
  if (N.store && N.actions && N.actions.itemSelected) {
    N.store.dispatch(N.actions.itemSelected(item));
  } else if (C.S) {
    C.S.selectedSwarmItem = item;
  }
};

const currentSelectedItem = () => {
  if (N.store && typeof N.store.getState === "function") {
    return N.store.getState().selection?.selectedItem || null;
  }
  return (C.S && C.S.selectedSwarmItem) || null;
};

const renderOverview = (sw) => {
  const fn = C.renderSwarmOverview || (N.swarm && N.swarm.renderOverview);
  assert(typeof fn === "function", "missing renderSwarmOverview; N keys=" + Object.keys(N || {}).join(",") + " C keys=" + Object.keys(C || {}).join(","));
  return fn(sw);
};

const renderInspector = () => {
  const fn = (N.swarm && N.swarm.renderDetailInspector) || C.renderSwarmDetailInspector;
  assert(typeof fn === "function", "missing renderDetailInspector; N.swarm keys=" + Object.keys((N && N.swarm) || {}).join(","));
  return fn();
};

const findElWithText = (substr) => {
  for (const el of __domEls.values()) {
    if (el.innerHTML && el.innerHTML.includes(substr)) return el;
  }
  return null;
};

// 1. Inspector blocked-task links (pending_deps, gate_deps, path lease-holder + resolution_reason fallback).
const swTriage = {
  swarm_id: "swm-triage-1",
  title: "Triage Swarm",
  status: "active",
  board_seq: 10,
  task_order: ["t_up", "t_deps", "t_gate", "t_hold", "t_paths", "t_reason"],
  tasks: {
    t_up: { name: "t_up", status: "active", assignee: "w-up", purpose: "Upstream builder" },
    t_deps: {
      name: "t_deps",
      status: "waiting_deps",
      pending_deps: [{ task_name: "t_up", outcome: "accepted" }],
      resolution_reason: "Waiting on t_up",
    },
    t_gate: {
      name: "t_gate",
      status: "waiting_gate",
      gate_deps: [{ gate_id: "g_auth", required_phase: "decided" }],
    },
    t_hold: {
      name: "t_hold",
      status: "active",
      assignee: "w-hold",
      owned_paths: ["internal/server/api.go"],
    },
    t_paths: {
      name: "t_paths",
      status: "waiting_paths",
      owned_paths: ["internal/server/api.go"],
    },
    t_reason: {
      name: "t_reason",
      status: "blocked",
      resolution_reason: "Lease conflict with t_up (@w-up)",
    },
  },
  accord_order: ["g_auth"],
  accords: {
    g_auth: { gate_id: "g_auth", phase: "open", voters: ["w-up"], ballots: [] },
  },
  members: {
    "w-up": { name: "w-up", role: "worker", state: "working" },
    "w-hold": { name: "w-hold", role: "worker", state: "working" },
  },
};

seedSwarm(swTriage);
selectItem("task", "t_deps");
renderInspector();

const bodyEl = __getEl("inspector-body") && __getEl("inspector-body").innerHTML ? __getEl("inspector-body")
  : (__getEl("sw-inspector-body") && __getEl("sw-inspector-body").innerHTML ? __getEl("sw-inspector-body")
  : (__getEl("detail-body") && __getEl("detail-body").innerHTML ? __getEl("detail-body")
  : findElWithText("data-jump-task")));
assert(bodyEl && bodyEl.innerHTML.includes('data-jump-task="t_up"'), "t_deps must synthesize clickable data-jump-task=t_up; got el=" + (bodyEl && bodyEl.id) + " html=" + (bodyEl && bodyEl.innerHTML));

const depLink = bodyEl.querySelectorAll("[data-jump-task]").find((x) => x.getAttribute("data-jump-task") === "t_up");
assert(depLink, "expected dep jump link element");
bodyEl._triggerClickChild(depLink);
const selAfterDep = currentSelectedItem();
assert(selAfterDep && selAfterDep.kind === "task" && selAfterDep.id === "t_up", "clicking data-jump-task must select t_up, got: " + JSON.stringify(selAfterDep));

// Check t_gate accord link.
selectItem("task", "t_gate");
renderInspector();
const accordEl = findElWithText("data-jump-accord");
assert(accordEl && accordEl.innerHTML.includes('data-jump-accord="g_auth"'), "t_gate must synthesize data-jump-accord=g_auth");
const accLink = accordEl.querySelectorAll("[data-jump-accord]").find((x) => x.getAttribute("data-jump-accord") === "g_auth");
accordEl._triggerClickChild(accLink);
const selAfterAcc = currentSelectedItem();
assert(selAfterAcc && selAfterAcc.kind === "accord" && selAfterAcc.id === "g_auth", "clicking data-jump-accord must select g_auth, got: " + JSON.stringify(selAfterAcc));

// Check t_paths path lease-holder links (task + member).
selectItem("task", "t_paths");
renderInspector();
const pathEl = findElWithText("w-hold");
assert(pathEl && pathEl.innerHTML.includes('data-jump-task="t_hold"') && pathEl.innerHTML.includes('data-jump-member="w-hold"'), "t_paths must link lease holder task and member, got: " + (pathEl && pathEl.innerHTML));
const memLink = pathEl.querySelectorAll("[data-jump-member]").find((x) => x.getAttribute("data-jump-member") === "w-hold");
pathEl._triggerClickChild(memLink);
const selAfterMem = currentSelectedItem();
assert(selAfterMem && selAfterMem.kind === "member" && selAfterMem.id === "w-hold", "clicking data-jump-member must select member w-hold, got: " + JSON.stringify(selAfterMem));

// Check t_reason fallback parsing from resolution_reason ("Lease conflict with t_up (@w-up)").
selectItem("task", "t_reason");
renderInspector();
const reasonEl = findElWithText("Lease conflict with");
assert(reasonEl && reasonEl.innerHTML.includes('data-jump-task="t_up"') && reasonEl.innerHTML.includes('data-jump-member="w-up"'), "t_reason must synthesize links from resolution_reason, got: " + (reasonEl && reasonEl.innerHTML));

// 2. Overview CTA ranks root blockers above downstream waiting_deps victims.
const swRootFail = {
  swarm_id: "swm-root-fail",
  title: "Root Fail Swarm",
  status: "active",
  board_seq: 3,
  task_order: ["t_victim", "t_gate_wait", "t_root_fail"],
  tasks: {
    t_victim: {
      name: "t_victim",
      status: "blocked",
      created_at: "2026-12-19T01:00:00Z",
      pending_deps: [{ task_name: "t_root_fail", outcome: "accepted" }],
    },
    t_gate_wait: {
      name: "t_gate_wait",
      status: "blocked",
      created_at: "2026-12-19T01:01:00Z",
      gate_deps: [{ gate_id: "g_open", required_phase: "decided" }],
    },
    t_root_fail: {
      name: "t_root_fail",
      status: "rejected",
      created_at: "2026-12-19T01:05:00Z",
      resolution_reason: "build failed",
    },
  },
  accord_order: ["g_open"],
  accords: {
    g_open: { gate_id: "g_open", phase: "open", voters: ["w1"], ballots: [] },
  },
  members: { w1: { name: "w1", role: "worker" } },
  effective_stats: { all_task_buckets: { t_victim: "blocked", t_gate_wait: "blocked", t_root_fail: "failed" } },
};
seedSwarm(swRootFail);
renderOverview(swRootFail);
const cta = __getEl("btn-sw-contextual");
assert(!cta.hidden && !cta.classList.contains("hidden") && typeof cta.onclick === "function", "expected visible overview CTA for root failure, got hidden=" + cta.hidden + " cls=" + cta.className + " txt=" + cta.textContent);
cta.onclick();
const selRootFail = currentSelectedItem();
assert(selRootFail && selRootFail.kind === "task" && selRootFail.id === "t_root_fail", "overview CTA must pick root failure t_root_fail over earlier t_victim, got: " + JSON.stringify(selRootFail));

// Root active blocker outranks waiting_deps victim listed earlier.
const swRootActive = {
  swarm_id: "swm-root-active",
  title: "Root Active Blocker Swarm",
  status: "active",
  board_seq: 4,
  task_order: ["t_waiter", "t_active_root"],
  tasks: {
    t_waiter: {
      name: "t_waiter",
      status: "blocked",
      created_at: "2026-12-19T01:00:00Z",
      pending_deps: [{ task_name: "t_active_root", outcome: "accepted" }],
    },
    t_active_root: {
      name: "t_active_root",
      status: "active",
      assignee: "w1",
      created_at: "2026-12-19T01:02:00Z",
    },
  },
  members: { w1: { name: "w1", role: "worker", state: "working" } },
  effective_stats: { all_task_buckets: { t_waiter: "blocked", t_active_root: "running" } },
};
seedSwarm(swRootActive);
renderOverview(swRootActive);
assert(!cta.hidden && !cta.classList.contains("hidden") && typeof cta.onclick === "function", "expected visible overview CTA when root active task blocks t_waiter, cls=" + cta.className);
cta.onclick();
const selRootActive = currentSelectedItem();
assert(selRootActive && selRootActive.kind === "task" && selRootActive.id === "t_active_root", "overview CTA must pick active blocker t_active_root over earlier waiter t_waiter, got: " + JSON.stringify(selRootActive));

// Open accord ranks above waiting_gate task waiting on that accord.
const swOpenAccord = {
  swarm_id: "swm-open-accord",
  title: "Open Accord Blocker Swarm",
  status: "active",
  board_seq: 5,
  task_order: ["t_wait_gate"],
  tasks: {
    t_wait_gate: {
      name: "t_wait_gate",
      status: "blocked",
      created_at: "2026-12-19T01:00:00Z",
      gate_deps: [{ gate_id: "g_open", required_phase: "decided" }],
    },
  },
  accord_order: ["g_open"],
  accords: {
    g_open: { gate_id: "g_open", phase: "open", voters: ["w1"], ballots: [] },
  },
  members: { w1: { name: "w1", role: "worker" } },
  effective_stats: { all_task_buckets: { t_wait_gate: "blocked" } },
};
seedSwarm(swOpenAccord);
renderOverview(swOpenAccord);
assert(!cta.hidden && !cta.classList.contains("hidden") && typeof cta.onclick === "function", "expected visible overview CTA for open accord g_open, cls=" + cta.className);
cta.onclick();
const selAccord = currentSelectedItem();
assert(selAccord && selAccord.kind === "accord" && selAccord.id === "g_open", "overview CTA must select open accord g_open over waiting_gate victim, got: " + JSON.stringify(selAccord));

// Healthy active swarm hides CTA.
const swHealthy = {
  swarm_id: "swm-healthy",
  title: "Healthy Swarm",
  status: "active",
  board_seq: 1,
  task_order: ["t1"],
  tasks: { t1: { name: "t1", status: "active", assignee: "w1" } },
  members: { w1: { name: "w1", role: "worker", state: "working" } },
};
seedSwarm(swHealthy);
renderOverview(swHealthy);
assert(cta.hidden === true || cta.classList.contains("hidden"), "healthy active swarm must hide btn-sw-contextual");
`
	runJSHarness(t, t.Name(), appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, prelude, body)
}
