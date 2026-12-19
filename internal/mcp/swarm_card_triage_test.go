package mcp

import (
	"strings"
	"testing"
)

func TestSwarmCard_ComposedSizeAndProofsButton(t *testing.T) {
	res, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(swarm-card): %v", err)
	}
	if len(res.Text) >= MCPAppMaxHTMLBytes {
		t.Fatalf("composed swarm-card.html %d bytes >= MCPAppMaxHTMLBytes (%d)", len(res.Text), MCPAppMaxHTMLBytes)
	}
	for _, want := range []string{`data-act="open-proofs"`, "Open Proofs", `data-act="open-board"`} {
		if !strings.Contains(res.Text, want) {
			t.Fatalf("composed swarm-card.html missing %q", want)
		}
	}
	t.Logf("composed swarm-card.html: %d bytes (< %d)", len(res.Text), MCPAppMaxHTMLBytes)
}

func TestSwarmCard_TriagePriorityBlockerAndDeepLinks_JSRuntime(t *testing.T) {
	res, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(swarm-card): %v", err)
	}
	sStart := strings.LastIndex(res.Text, "<script>")
	sEnd := strings.LastIndex(res.Text, "</script>")
	if sStart < 0 || sEnd <= sStart {
		t.Fatalf("swarm-card.html missing <script> block")
	}
	swarmJS := res.Text[sStart+len("<script>") : sEnd]

	script := `
const assert = (cond, msg) => { if (!cond) throw new Error("ASSERT: " + msg); };
const posted = [];
const listeners = {};
const mkNode = (tagName, id) => {
  const attrs = {}, ls = {}, children = [];
  let html = "";
  const classes = new Set();
  const node = {
    tagName, id: id || "", value: "", textContent: "", hidden: false, disabled: false,
    style: {}, children, listeners: ls, clientWidth: 680, scrollLeft: 0, scrollTop: 0,
    setAttribute: (k, v) => {
      attrs[k] = String(v);
      if (k === "id") node.id = String(v);
      if (k === "class") {
        classes.clear();
        for (const c of String(v).split(/\s+/).filter(Boolean)) classes.add(c);
      }
    },
    getAttribute: (k) => (k in attrs ? attrs[k] : null),
    removeAttribute: (k) => { delete attrs[k]; },
    addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
    focus: () => {},
    scrollIntoView: () => {},
    getBoundingClientRect: () => ({ height: 340 }),
    classList: {
      add: (...xs) => xs.forEach((x) => classes.add(x)),
      remove: (...xs) => xs.forEach((x) => classes.delete(x)),
      toggle: (x, f) => { if (f === undefined) { classes.has(x) ? classes.delete(x) : classes.add(x); } else if (f) classes.add(x); else classes.delete(x); },
      contains: (x) => classes.has(x),
    },
    appendChild: (c) => { children.push(c); return c; },
    append: (...cs) => { for (const c of cs) children.push(c); },
    closest: (sel) => {
      if (sel === "[data-step-key]" && "data-step-key" in attrs) return node;
      return null;
    },
    querySelectorAll: (sel) => {
      const out = [];
      const walk = (cur) => {
        for (const ch of (cur.children || [])) {
          if (sel === "[data-key]" && ch.getAttribute && ch.getAttribute("data-key")) out.push(ch);
          else if (sel === "[data-edge-key]" && ch.getAttribute && ch.getAttribute("data-edge-key")) out.push(ch);
          else if (sel === "[data-edge-lbl-key]" && ch.getAttribute && ch.getAttribute("data-edge-lbl-key")) out.push(ch);
          else if (sel === "[data-step-key]" && ch.getAttribute && ch.getAttribute("data-step-key")) out.push(ch);
          else if (sel === '[data-act="toggle-fold"]' && ch.getAttribute && ch.getAttribute("data-act") === "toggle-fold") out.push(ch);
          else if (sel === "[data-view]" && ch.getAttribute && ch.getAttribute("data-view")) out.push(ch);
          else if (sel === '[data-act="open-board"]' && ch.getAttribute && ch.getAttribute("data-act") === "open-board") out.push(ch);
          walk(ch);
        }
      };
      walk(node);
      return out;
    },
    querySelector: (sel) => {
      if (sel === "svg.graph-svg") return children.find((c) => c.tagName === "svg") || null;
      if (sel === ".is-selected") return node.querySelectorAll("[data-key]").find((c) => c.classList.contains("is-selected")) || null;
      const m = /^\[data-act="([^"]+)"\]$/.exec(sel);
      if (m) return node._dynActs[m[1]] || null;
      return null;
    },
  };
  Object.defineProperty(node, "innerHTML", {
    get: () => html,
    set: (v) => {
      html = String(v || "");
      children.length = 0;
      node._dynActs = {};
      node._stepBtns = [];
      if (node === elMap.content) {
        if (html.includes('id="graph-viewport"')) elMap["graph-viewport"].innerHTML = "";
        if (html.includes('id="graph-inspector"')) elMap["graph-inspector"].innerHTML = "";
      }
      for (const m of html.matchAll(/<button\b([^>]*)>([\s\S]*?)<\/button>/gi)) {
        const rawAttrs = m[1] || "";
        const btn = mkNode("button");
        btn.textContent = m[2].replace(/<[^>]+>/g, "");
        const actM = /data-act="([^"]+)"/.exec(rawAttrs);
        const stepM = /data-step-key="([^"]+)"/.exec(rawAttrs);
        if (actM) {
          btn.setAttribute("data-act", actM[1]);
          node._dynActs[actM[1]] = btn;
        }
        if (stepM) {
          btn.setAttribute("data-step-key", stepM[1]);
          node._stepBtns.push(btn);
        }
      }
    },
  });
  return node;
};
const elMap = {
  content: mkNode("div", "content"),
  "graph-viewport": mkNode("div", "graph-viewport"),
  "graph-inspector": mkNode("div", "graph-inspector"),
  "btn-board": mkNode("button", "btn-board"),
  "btn-refresh": mkNode("button", "btn-refresh"),
  "btn-attach": mkNode("button", "btn-attach"),
  "action-note": mkNode("div", "action-note"),
  app: mkNode("main", "app"),
};
elMap["btn-board"].textContent = "Open";
const docAttrs = {};
const cssProps = {};
globalThis.window = globalThis;
if (typeof globalThis.URL !== "function") {
  globalThis.URL = function(raw) {
    const s = String(raw || "");
    const hi = s.indexOf("#");
    const hash = hi >= 0 ? s.slice(hi) : "";
    const noHash = hi >= 0 ? s.slice(0, hi) : s;
    const qi = noHash.indexOf("?");
    const base = qi >= 0 ? noHash.slice(0, qi) : noHash;
    const map = new Map();
    if (qi >= 0) {
      for (const kv of noHash.slice(qi + 1).split("&")) {
        if (!kv) continue;
        const eq = kv.indexOf("=");
        const k = decodeURIComponent((eq >= 0 ? kv.slice(0, eq) : kv).replace(/\+/g, " "));
        const v = decodeURIComponent((eq >= 0 ? kv.slice(eq + 1) : "").replace(/\+/g, " "));
        map.set(k, v);
      }
    }
    this.searchParams = {
      get: (k) => (map.has(String(k)) ? map.get(String(k)) : null),
      set: (k, v) => { map.set(String(k), String(v)); },
      delete: (k) => { map.delete(String(k)); },
      toString: () => Array.from(map.entries()).map(([k, v]) => encodeURIComponent(k) + "=" + encodeURIComponent(v)).join("&"),
    };
    Object.defineProperty(this, "href", {
      get: () => {
        const qs = this.searchParams.toString();
        return base + (qs ? "?" + qs : "") + hash;
      },
    });
  };
}
globalThis.parent = { postMessage: (msg) => posted.push(msg) };
globalThis.ResizeObserver = undefined;
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1;
globalThis.clearInterval = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
globalThis.addEventListener = (ev, fn) => { (listeners[ev] = listeners[ev] || []).push(fn); };
globalThis.document = {
  documentElement: {
    style: { setProperty: (k, v) => { cssProps[k] = v; } },
    setAttribute: (k, v) => { docAttrs[k] = String(v); },
    getAttribute: (k) => docAttrs[k] || null,
    clientWidth: 680,
    getBoundingClientRect: () => ({ height: 340 }),
  },
  body: { scrollHeight: 340 },
  head: { appendChild: () => {} },
  visibilityState: "visible",
  getElementById: (id) => elMap[id] || null,
  createElement: (tag) => mkNode(tag),
  createElementNS: (_ns, tag) => mkNode(tag),
};
` + swarmJS + `
const runPromise = (p) => {
  let done = false, err = null;
  p.then(() => { done = true; }, (e) => { err = e; done = true; });
  if (typeof imports !== "undefined" && imports.gi && imports.gi.GLib) {
    const ctx = imports.gi.GLib.MainContext.default();
    while (!done) ctx.iteration(true);
  }
  if (err) throw err;
};
const replyInit = () => {
  const req = posted.find((m) => m.method === "ui/initialize");
  assert(Boolean(req), "expected ui/initialize request");
  (listeners.message || []).forEach((fn) => fn({
    source: window.parent,
    data: {
      jsonrpc: "2.0",
      id: req.id,
      result: {
        hostInfo: { name: "TestHost" },
        hostCapabilities: { openLinks: {}, updateModelContext: {} },
        hostContext: { theme: "dark", displayMode: "inline", availableDisplayModes: ["inline"] },
      },
    },
  }));
};
const replyAll = (handlerFn) => {
  for (const m of posted.slice()) {
    if (m.method && m.id !== undefined && !m._replied) {
      m._replied = true;
      const r = handlerFn(m);
      if (r !== undefined) {
        (listeners.message || []).forEach((fn) => fn({
          source: window.parent,
          data: { jsonrpc: "2.0", id: m.id, result: r },
        }));
      }
    }
  }
};
const clickAndReply = async (btn) => {
  const p = btn.listeners.click[0]();
  for (let i = 0; i < 6; i++) {
    replyAll((m) => (m.method === "tools/call" || m.method === "ui/open-link") ? {} : undefined);
    await Promise.resolve();
  }
  return await p;
};
const sendToolResult = (sc) => {
  (listeners.message || []).forEach((fn) => fn({
    source: window.parent,
    data: { jsonrpc: "2.0", method: "ui/notifications/tool-result", params: { structuredContent: sc } },
  }));
};

runPromise((async () => {
  replyInit();
  await Promise.resolve();

  // Build 96 tasks + 1 open accord (97 total nodes > MAX_CARD_NODES=64).
  // Early tasks t01..t70 are active so naive slicing would drop t00 and tail failures t91..t95.
  const order = [];
  const tasks = {};
  order.push("t00");
  tasks.t00 = { name: "t00", status: "accepted", assignee: "w-dep", purpose: "Seed schema" };
  for (let i = 1; i <= 90; i++) {
    const id = "t" + String(i).padStart(2, "0");
    order.push(id);
    tasks[id] = {
      name: id,
      status: i <= 70 ? "active" : "pending",
      assignee: i <= 70 ? (i === 12 ? "w-hold" : "w1") : "",
      owned_paths: i === 12 ? ["internal/foo.go"] : undefined,
    };
  }
  order.push("t91", "t92", "t93", "t94", "t95");
  tasks.t91 = {
    name: "t91",
    status: "rejected",
    assignee: "w2",
    reviews: [{ witness: "ver-1", dissent: true, assessment: "Checksum mismatch in auth flow" }],
  };
  tasks.t92 = { name: "t92", status: "waiting_hold", hold_reason: "Paused for operator review" };
  tasks.t93 = { name: "t93", status: "waiting_gate", gate_deps: [{ gate_id: "g_tail", required_phase: "decided" }] };
  tasks.t94 = { name: "t94", status: "waiting_deps", pending_deps: [{ task_name: "t00", outcome: "attempted" }] };
  tasks.t95 = { name: "t95", status: "waiting_paths", owned_paths: ["internal/foo.go"] };

  sendToolResult({
    dashboard_url: "https://nectere.local/board",
    swarm: {
      swarm_id: "swm-96",
      title: "Large 96-Node Swarm",
      status: "active",
      task_order: order,
      tasks,
      accord_order: ["g_tail"],
      accords: { g_tail: { gate_id: "g_tail", phase: "open", voters: ["w1"], ballots: [] } },
      members: {
        w1: { name: "w1", role: "worker" },
        w2: { name: "w2", role: "worker" },
        "w-dep": { name: "w-dep", role: "worker" },
        "w-hold": { name: "w-hold", role: "worker" },
      },
    },
    ready_tasks: [],
  });

  const vp = elMap["graph-viewport"];
  const renderedKeys = new Set(vp.querySelectorAll("[data-key]").map((n) => n.getAttribute("data-key")));
  assert(renderedKeys.size === 64, "expected MAX_CARD_NODES=64 rendered nodes, got " + renderedKeys.size);
  for (const mustKeep of ["task:t91", "task:t92", "task:t93", "task:t94", "task:t95", "accord:g_tail", "task:t00"]) {
    assert(renderedKeys.has(mustKeep), "priority/neighbor node dropped by 64-node cap: " + mustKeep);
  }
  assert(vp.children.some((c) => (c.textContent || "").includes("64/97")), "expected 64/97 truncation notice");

  const nodeByKey = new Map(vp.querySelectorAll("[data-key]").map((n) => [n.getAttribute("data-key"), n]));

  // Select failed tail task t91 -> inspector renders blocker reason & getBoardArgs includes task=t91.
  nodeByKey.get("task:t91").listeners.click[0]();
  const insp = elMap["graph-inspector"];
  assert(insp.innerHTML.includes("Blocker:") && insp.innerHTML.includes("Checksum mismatch in auth flow"), "expected failed blocker reason in inspector, got: " + insp.innerHTML);

  posted.length = 0;
  await clickAndReply(elMap.content._dynActs["open-board"]);
  const linkTool1 = posted.find((m) => m.method === "tools/call" && m.params.name === "nex_dashboard_link");
  const openTaskMsg = posted.find((m) => m.method === "ui/open-link");
  assert(linkTool1 && linkTool1.params.arguments.swarm_id === "swm-96" && linkTool1.params.arguments.task === "t91" && !linkTool1.params.arguments.subtab, "nex_dashboard_link args mismatch: " + JSON.stringify(linkTool1));
  assert(openTaskMsg && openTaskMsg.params.url.includes("https://nectere.local/board"), "expected open-link fallback: " + JSON.stringify(openTaskMsg));

  // Select gate-blocked t93 -> inspector renders Accord blocker link & clicking it selects accord:g_tail.
  nodeByKey.get("task:t93").listeners.click[0]();
  assert(insp.innerHTML.includes("Accord g_tail"), "expected Accord g_tail blocker text");
  const accordBtn = insp._stepBtns.find((b) => b.getAttribute("data-step-key") === "accord:g_tail");
  assert(Boolean(accordBtn), "expected clickable data-step-key=accord:g_tail button");
  elMap.content.listeners.click[0]({ target: accordBtn });
  assert(insp.innerHTML.includes("g_tail") && insp.innerHTML.includes("open"), "clicking blocker link switches inspector to accord:g_tail");

  // Select path-blocked t95 -> inspector links holder t12 (@w-hold), and dep-blocked t94 -> links t00.
  nodeByKey.get("task:t95").listeners.click[0]();
  const holderBtn = insp._stepBtns.find((b) => b.getAttribute("data-step-key") === "task:t12");
  assert(Boolean(holderBtn) && insp.innerHTML.includes("@w-hold"), "expected path holder link task:t12 (@w-hold) in inspector: " + insp.innerHTML);
  nodeByKey.get("task:t94").listeners.click[0]();
  const depBtn = insp._stepBtns.find((b) => b.getAttribute("data-step-key") === "task:t00");
  assert(Boolean(depBtn), "expected dep link task:t00 in inspector: " + insp.innerHTML);

  // Open Proofs button passes subtab=proofs once without leaking onto later Open clicks.
  posted.length = 0;
  await clickAndReply(elMap.content._dynActs["open-proofs"]);
  const linkProofs = posted.find((m) => m.method === "tools/call" && m.params.name === "nex_dashboard_link");
  assert(linkProofs && linkProofs.params.arguments.swarm_id === "swm-96" && linkProofs.params.arguments.subtab === "proofs", "Open Proofs must pass subtab=proofs, got: " + JSON.stringify(linkProofs));

  posted.length = 0;
  await clickAndReply(elMap.content._dynActs["open-board"]);
  const linkFollow = posted.find((m) => m.method === "tools/call" && m.params.name === "nex_dashboard_link");
  assert(linkFollow && !linkFollow.params.arguments.subtab && linkFollow.params.arguments.task === "t94", "Open Proofs flag must reset after click, got: " + JSON.stringify(linkFollow));
})());
`
	runGJSTestScript(t, script)
}
