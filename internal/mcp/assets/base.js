  const PROTOCOL_VERSION = "2026-01-26";
  const AUX_PANE_URI = "sidecar://nectere/dag_runner/?view=aux";
  const PROGRESS_STYLES = ["breakout", "studio", "pulse", "equalizer", "hatch", "charge"];
  const PROGRESS_STYLE_LABELS = { breakout: "Breakout", studio: "Studio", pulse: "Pulse", equalizer: "Equalizer", hatch: "Hatch", charge: "Charge" };
  const VALID_PROGRESS_STYLES = new Set(PROGRESS_STYLES);
  const ACRONYMS = new Set(["ui","sse","mcp","api","db","wal","pr","cl","v2","v3","dag","rtt","ls","bft","vfs","sod","rpc","cpu","gpu","io","html","css","js","sql","id","url","e2e","qa","ok","ci","cd","gh","gcs","gcp"]);

  const $ = (id) => document.getElementById(id);
  const esc = (v) => String(v == null ? "" : v)
    .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  const trimText = (v, n) => {
    const s = String(v == null ? "" : v).trim();
    return (!s || n <= 0) ? "" : (s.length > n ? s.slice(0, Math.max(1, n - 1)) + "…" : s);
  };
  const shortHex = (v, n) => {
    const s = String(v || "").trim();
    return !s ? "" : (s.length > n ? s.slice(0, n) + "…" : s);
  };
  const shortMiddle = (v, head, tail) => {
    const s = String(v || "").trim().replace(/^sha256:/i, "");
    const h = head > 0 ? head : 4, tl = tail > 0 ? tail : 4;
    return (!s || s.length <= h + tl + 1) ? s : s.slice(0, h) + "…" + s.slice(-tl);
  };
  const pillHTML = (txt, cls, title) =>
    '<span class="pill' + (cls ? " " + esc(cls) : "") + '"' +
    (title ? ' title="' + esc(title) + '"' : "") + ">" + esc(txt) + "</span>";
  const extractTextFallback = (r) => (r && Array.isArray(r.content))
    ? r.content.filter((b) => b && b.type === "text" && typeof b.text === "string").map((b) => b.text).join("\n\n")
    : "";
  const normalizeProgressStyle = (raw) => {
    const s = String(raw || "").trim().toLowerCase();
    return VALID_PROGRESS_STYLES.has(s) ? s : "breakout";
  };
  const extractUIPrefs = (res) => {
    if (!res || typeof res !== "object") return null;
    const mp = res._meta && typeof res._meta === "object" ? res._meta.ui_prefs : null;
    if (mp && typeof mp === "object") return mp;
    const sp = res.structuredContent && typeof res.structuredContent === "object" ? res.structuredContent.ui_prefs : null;
    return (sp && typeof sp === "object") ? sp : null;
  };
  function humanizeTaskTitle(raw) {
    const s = String(raw || "").trim();
    if (!s) return "";
    const stripped = s.replace(/^[a-z]\d+[a-z]?[_\-\s]+/i, "");
    const base = stripped.length >= 3 ? stripped : s;
    return base.split(/[_\-\s]+/).filter(Boolean).map((w) => {
      const lo = w.toLowerCase();
      if (ACRONYMS.has(lo)) return lo === "sod" ? "SoD" : lo.toUpperCase();
      return w.charAt(0).toUpperCase() + w.slice(1);
    }).join(" ");
  }
  function ringSVGHTML(pct, opts) {
    const o = opts || {}, size = Number(o.size || 32), clamped = Math.max(0, Math.min(100, Math.round(Number(pct) || 0)));
    const sw = size <= 24 ? 2.6 : 3, r = Number(((size - sw) / 2 - 1).toFixed(2)), circ = 2 * Math.PI * r, off = circ * (1 - clamped / 100);
    const color = o.color || (clamped >= 100 ? "#22c55e" : "#4f8cff"), mid = size / 2;
    const lbl = o.label !== undefined ? o.label : (size >= 28 ? (clamped < 100 ? String(clamped) : "✓") : "");
    return '<svg width="' + size + '" height="' + size + '" viewBox="0 0 ' + size + " " + size + '" aria-hidden="true">' +
      '<circle cx="' + mid + '" cy="' + mid + '" r="' + r + '" fill="none" stroke="color-mix(in srgb, var(--color-text-secondary, var(--fb-text-secondary)) 24%, transparent)" stroke-width="' + sw + '"></circle>' +
      '<circle cx="' + mid + '" cy="' + mid + '" r="' + r + '" fill="none" stroke="' + esc(color) + '" stroke-width="' + sw + '" stroke-linecap="round" stroke-dasharray="' + circ.toFixed(1) + '" stroke-dashoffset="' + off.toFixed(1) + '" transform="rotate(-90 ' + mid + " " + mid + ')"></circle>' +
      (lbl ? '<text x="' + mid + '" y="' + (mid + 4) + '" text-anchor="middle" font-size="12" font-weight="700" fill="var(--color-text-primary, var(--fb-text-primary))" style="font-variant-numeric:tabular-nums">' + esc(lbl) + "</text>" : "") +
      "</svg>";
  }
  function renderSkinBarHTML(items, style, opts) {
    const ps = normalizeProgressStyle(style), list = Array.isArray(items) && items.length ? items : [{ cls: "" }];
    const o = opts || {}, pct = Math.max(0, Math.min(100, Math.round(Number(o.pct) || 0)));
    const innerFor = (cls, idx) => {
      const d = ((idx % 4) * 0.28).toFixed(2);
      if ((ps === "studio" || ps === "breakout") && cls === "is-running") return '<span class="ps-ball" style="animation-delay:' + d + 's;"></span>';
      if (ps === "pulse") {
        if (cls === "is-running") return '<span class="ps-orb" style="animation-delay:' + d + 's;"></span>';
        if (cls === "is-blocked" || cls === "is-failed") return '<span class="ps-pip"></span><span class="ps-pip"></span>';
      }
      if (ps === "equalizer") return '<span class="ps-eq-p3" style="animation-delay:' + d + 's;"></span><span class="ps-eq-p2" style="animation-delay:' + d + 's;"></span><span class="ps-eq-p1"></span>';
      if (ps === "charge" && cls === "is-running") return '<span class="ps-chg-1" style="animation-delay:' + d + 's;"></span><span class="ps-chg-2" style="animation-delay:' + d + 's;"></span><span class="ps-chg-3" style="animation-delay:' + d + 's;"></span>';
      return "";
    };
    return '<div class="step-bar" data-progress-style="' + esc(ps) + '" style="grid-template-columns:repeat(' + list.length + ', minmax(0, 1fr));" role="progressbar" aria-valuenow="' + pct + '" aria-valuemin="0" aria-valuemax="100">' +
      list.map((it, idx) => {
        const cls = "step-seg" + (it.cls ? " " + it.cls : "") + (it.selected ? " is-selected" : "");
        const tAttr = it.title ? ' title="' + esc(it.title) + '"' : "";
        const body = innerFor(it.cls || "", idx);
        return it.key ? '<button type="button" class="' + cls + '" data-step-key="' + esc(it.key) + '"' + tAttr + ">" + body + "</button>"
          : '<span class="' + cls + '"' + tAttr + ">" + body + "</span>";
      }).join("") + "</div>";
  }

  function mountMCPApp(opts) {
    let nextId = 1, hostName = "", hostCapabilities = {}, hostContext = {};
    let lastToolInput = null, lastToolResult = null;
    let resizeObserver = null, resizeScheduled = false, lastW = 0, lastH = 0, windowResizeRaf = 0;
    const pending = new Map();

    const contentEl = $("content");
    const setNote = (text) => { const note = $("action-note"); if (note) note.textContent = text; };
    const postRPC = (msg) => {
      if (window.parent && typeof window.parent.postMessage === "function") window.parent.postMessage(msg, "*");
    };
    const sendNotification = (method, params) => postRPC({ jsonrpc: "2.0", method, params: params || {} });

    function sendRequest(method, params) {
      const id = nextId++;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => { pending.delete(id); reject(new Error("RPC timeout: " + method)); }, 30000);
        pending.set(id, { resolve, reject, timer });
        postRPC({ jsonrpc: "2.0", id, method, params: params || {} });
      });
    }

    function applyHostContext(ctx) {
      if (!ctx || typeof ctx !== "object") return;
      const root = document.documentElement;
      if (ctx.theme === "dark" || ctx.theme === "light") {
        root.setAttribute("data-theme", ctx.theme);
        root.style.colorScheme = ctx.theme;
      }
      const vars = ctx.styles && ctx.styles.variables;
      if (vars && typeof vars === "object") {
        for (const [k, v] of Object.entries(vars)) {
          if (typeof v === "string" && v !== "") root.style.setProperty(k, v);
        }
      }
      const fontCss = ctx.styles && ctx.styles.css && ctx.styles.css.fonts;
      if (typeof fontCss === "string" && fontCss.trim() !== "") {
        let styleEl = $("__mcp-host-fonts");
        if (!styleEl) {
          styleEl = document.createElement("style");
          styleEl.id = "__mcp-host-fonts";
          document.head.appendChild(styleEl);
        }
        if (styleEl.textContent !== fontCss) styleEl.textContent = fontCss;
      }
    }

    function scheduleSizeReport() {
      if (resizeScheduled) return;
      resizeScheduled = true;
      const raf = typeof requestAnimationFrame === "function" ? requestAnimationFrame : (fn) => setTimeout(fn, 0);
      raf(() => {
        resizeScheduled = false;
        const appEl = $("app");
        const rawH = Math.ceil(
          (appEl ? (appEl.getBoundingClientRect().height || appEl.scrollHeight || 0) : 0) ||
          (document.body ? document.body.scrollHeight : 0)
        );
        const height = Math.max(150, Math.min(800, rawH || 150));
        const width = Math.ceil(window.innerWidth || document.documentElement.clientWidth || 0);
        if (height !== lastH || width !== lastW) {
          lastH = height;
          lastW = width;
          sendNotification("ui/notifications/size-changed", width > 0 ? { width, height } : { height });
        }
      });
    }

    async function attachContext(ctxPayload) {
      setNote("Attaching…");
      try {
        await sendRequest("ui/update-model-context", {
          content: [{ type: "text", text: ctxPayload.text, _meta: hostName.includes("antigravity") ? { "com.google.antigravity/ui": { label: ctxPayload.label } } : undefined }]
        });
        setNote("Attached to prompt");
      } catch (err) {
        setNote(err && err.message ? err.message : "Attach failed");
      }
    }

    let refreshInFlight = false;

    async function openBoard() {
      const note = $("board-note");
      if (note.textContent === "Opening board…") return;
      note.textContent = "Opening board…";
      try {
        await initialized;
        const args = opts.getBoardArgs ? opts.getBoardArgs(lastToolResult, lastToolInput) : {};
        let result;
        if (hostName.includes("antigravity") || hostCapabilities.experimental?.["com.google.antigravity/toggle-aux-pane"]) {
          const uri = new URL(AUX_PANE_URI);
          for (const [key, value] of Object.entries(args)) uri.searchParams.set(key === "swarm_id" ? "swarm" : key, value);
          result = await sendRequest("com.google.antigravity/toggle-aux-pane", {tabType: "sidecarView", uri: uri.href});
        } else {
          if (!hostCapabilities.openLinks) throw new Error("This host cannot open dashboard links.");
          const link = await sendRequest("tools/call", {name: "nex_dashboard_link", arguments: args});
          if (link?.isError || !link?._meta?.dashboard_url) throw new Error("Could not get a local dashboard link.");
          result = await sendRequest("ui/open-link", {url: link._meta.dashboard_url});
        }
        note.textContent = result?.isError ? "The host declined to open the dashboard." : "";
      } catch (err) {
        note.textContent = err.message || "Could not open the dashboard.";
      }
      scheduleSizeReport();
    }

    async function refresh(extraArgs) {
      if (refreshInFlight) return false;
      refreshInFlight = true;
      if (opts.onRefreshState) opts.onRefreshState(true);
      setNote("Refreshing…");
      try {
        const base = opts.getRefreshArgs ? opts.getRefreshArgs(lastToolResult, lastToolInput) : {};
        const args = extraArgs ? Object.assign({}, base || {}, extraArgs) : (base || {});
        const res = await sendRequest("tools/call", { name: opts.refreshTool, arguments: args });
        if (res) {
          lastToolResult = res;
          opts.onRenderResult(res);
        }
        setNote("");
        return true;
      } catch (err) {
        setNote(err && err.message ? err.message : "Refresh failed");
        return false;
      } finally {
        refreshInFlight = false;
        if (opts.onRefreshState) opts.onRefreshState(false);
      }
    }

    async function persistUIPrefs(patch) {
      if (!patch || typeof patch !== "object") return null;
      if (opts.onRefreshState) opts.onRefreshState(true);
      setNote("Saving preferences…");
      try {
        const base = opts.getRefreshArgs ? opts.getRefreshArgs(lastToolResult, lastToolInput) : {};
        const args = Object.assign({}, base || {}, { set_ui_prefs: patch });
        const res = await sendRequest("tools/call", { name: opts.refreshTool, arguments: args });
        if (res && !res.isError) lastToolResult = res;
        if (res && opts.onPrefsResult) opts.onPrefsResult(res);
        else if (res) opts.onRenderResult(res);
        setNote("");
        return res || null;
      } catch (err) {
        setNote(err && err.message ? err.message : "Save prefs failed");
        return null;
      } finally {
        if (opts.onRefreshState) opts.onRefreshState(false);
      }
    }


    window.addEventListener("message", (event) => {
      if (event.source && event.source !== window.parent) return;
      const msg = event.data;
      if (!msg || typeof msg !== "object" || msg.jsonrpc !== "2.0") return;
      const hasId = msg.id !== undefined && msg.id !== null;
      if (!msg.method && hasId) {
        const entry = pending.get(msg.id);
        if (!entry) return;
        clearTimeout(entry.timer);
        pending.delete(msg.id);
        if (msg.error) {
          const err = new Error(msg.error.message || "RPC error");
          err.code = msg.error.code;
          entry.reject(err);
        } else {
          entry.resolve(msg.result);
        }
        return;
      }
      if (msg.method && hasId) {
        if (msg.method === "ping" || msg.method === "ui/resource-teardown") {
          if (msg.method === "ui/resource-teardown") {
            if (opts.onTeardown) opts.onTeardown();
            if (resizeObserver) resizeObserver.disconnect();
            pending.forEach((e) => clearTimeout(e.timer));
            pending.clear();
          }
          postRPC({ jsonrpc: "2.0", id: msg.id, result: {} });
        } else {
          postRPC({ jsonrpc: "2.0", id: msg.id, error: { code: -32601, message: "Method not found: " + msg.method } });
        }
        return;
      }
      if (msg.method === "ui/notifications/host-context-changed") {
        Object.assign(hostContext, msg.params || {});
        applyHostContext(hostContext);
        scheduleSizeReport();
      } else if (msg.method === "ui/notifications/tool-input" || msg.method === "ui/notifications/tool-input-partial") {
        lastToolInput = (msg.params && msg.params.arguments) || {};
        if (!lastToolResult) opts.onRenderLoading(lastToolInput);
      } else if (msg.method === "ui/notifications/tool-result") {
        lastToolResult = msg.params || {};
        opts.onRenderResult(lastToolResult);
      } else if (msg.method === "ui/notifications/tool-cancelled") {
        setNote("Cancelled" + (msg.params && msg.params.reason ? ": " + msg.params.reason : ""));
      }
    });

    window.addEventListener("resize", () => {
      if (windowResizeRaf) return;
      const raf = typeof requestAnimationFrame === "function" ? requestAnimationFrame : (fn) => setTimeout(fn, 16);
      windowResizeRaf = raf(() => {
        windowResizeRaf = 0;
        if (opts.onResize) opts.onResize(lastToolResult);
        scheduleSizeReport();
      });
    });

    const initialized = (async function init() {
      try {
        const res = await sendRequest("ui/initialize", {
          protocolVersion: PROTOCOL_VERSION,
          appInfo: { name: opts.appName, version: opts.appVersion },
          appCapabilities: {}
        });
        hostName = String(res?.hostInfo?.name || "").toLowerCase();
        hostCapabilities = (res && res.hostCapabilities) || {};
        hostContext = (res && res.hostContext) || {};
        applyHostContext(hostContext);
        sendNotification("ui/notifications/initialized", {});
      } catch (_) {
        setNote("Host bridge offline");
      }
      if (typeof ResizeObserver === "function" && $("app")) {
        resizeObserver = new ResizeObserver(scheduleSizeReport);
        resizeObserver.observe($("app"));
      }
      scheduleSizeReport();
    })();

    return {
      contentEl,
      setNote,
      scheduleSizeReport,
      attachContext,
      openBoard,
      refresh,
      persistUIPrefs,
      isRefreshing: () => refreshInFlight,
      canAttach: () => Boolean(hostCapabilities && hostCapabilities.updateModelContext),
      getLastToolInput: () => lastToolInput,
      getLastToolResult: () => lastToolResult
    };
  }
  const persistUIPrefs = (host, patch) => host && typeof host.persistUIPrefs === "function" ? host.persistUIPrefs(patch) : Promise.resolve(null);
