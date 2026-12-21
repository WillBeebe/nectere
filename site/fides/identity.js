/* Catena 1.0 interactive identity gesture — 18 Fides (The second voice) */
/* Strict CSP compatible: zero eval, zero inline event handlers, cid-fides- prefixed IDs. */
(function () {
  "use strict";

  var SLUG = "fides";
  var NAME = "Fides";
  var WORLD_TITLE = "The second voice";
  var DESCRIPTION = "A pair of profiles frame the same space.";
  var DISCLOSURE = "Illustrative standing dialogue \u2014 not a live execution. Portable verifiable history with no opaque reputation score.";
  var INITIAL = 0;
  var OPPOSITE = 2;
  var SIG_THEME = "light";
  var IS_SLIDER = false;
  var IS_HOLD = false;
  var DEVICE_D = "M23 5Q36 7 36 18L42 27 36 29 35 38 23 38 23 49M73 5Q60 7 60 18L54 27 60 29 61 38 73 38 73 49M12 14V40M84 14V40";
  var PRODUCT_URLS = ["https://catena.fyi/", "https://comlink.fyi/", "https://nexum.fyi/", "https://fari.fyi/", "https://nectere.fyi/", "https://cogitamus.fyi/", "https://fari.fyi/memoria/", "https://eventum.fyi/", "https://speculum.fyi/", "https://vestigium.fyi/", "https://catena.fyi/legatus/", "https://catena.fyi/instantia/", "https://fabrica.fyi/", "https://pactum.fyi/", "https://catena.fyi/concordia/", "https://catena.fyi/forum/", "https://catena.fyi/conspectus/", "https://catena.fyi/extensions/", "https://fides.fyi/"];

  var TAU = Math.PI * 2;
  var sin = Math.sin, cos = Math.cos, round = Math.round, min = Math.min, max = Math.max;
  var sans = "Arial, Helvetica, sans-serif";
  var serif = "Georgia, Times New Roman, serif";
  var k = "#12151a";
  var I = 'font-style="italic"';

  function rep(n, fn) { var s = ""; for (var j = 0; j < n; j++) s += fn(j); return s; }
  function f(n) { return Math.round(n * 100) / 100; }
  function pt(x, y) { return f(x) + "," + f(y); }
  function polar(x, y, r, a) { return pt(x + r * cos(a), y + r * sin(a)); }
  function R(x, y, b, h, c, rx, e) {
    rx = rx === undefined ? 0 : rx; e = e || "";
    return '<rect x="' + f(x) + '" y="' + f(y) + '" width="' + f(b) + '" height="' + f(h) + '" rx="' + rx + '" fill="' + c + '" ' + e + '/>';
  }
  function C(x, y, r, c, s, a, e) {
    c = c === undefined ? "none" : c; s = s === undefined ? "none" : s; a = a === undefined ? 1 : a; e = e || "";
    return '<circle cx="' + f(x) + '" cy="' + f(y) + '" r="' + f(r) + '" fill="' + c + '" stroke="' + s + '" stroke-width="' + a + '" ' + e + '/>';
  }
  function P(d, c, s, a, e) {
    c = c === undefined ? "none" : c; s = s === undefined ? "none" : s; a = a === undefined ? 1 : a; e = e || "";
    return '<path d="' + d + '" fill="' + c + '" stroke="' + s + '" stroke-width="' + a + '" ' + e + '/>';
  }
  function G(b, t, e) { return '<g transform="' + (t || "") + '" ' + (e || "") + '>' + b + '</g>'; }
  function op(b, x) { return G(b, "", 'opacity="' + x + '"'); }
  function clip(id, b, inside) { return '<defs><clipPath id="' + id + '">' + b + '</clipPath></defs>' + G(inside, "", 'clip-path="url(#' + id + ')"'); }
  function tr(x, y) { return "translate(" + x + " " + y + ")"; }
  function path(n, fn) { return "M" + rep(n, function (j) { return (j ? "L" : "") + fn(j); }); }
  function star(x, y, r, r2, n, a) {
    a = a || 0;
    return P(path(n * 2, function (j) { return polar(x, y, j % 2 ? r2 : r, a + j * Math.PI / n); }) + "Z", "currentColor");
  }
  function T(s, x, y, size, clr, font, wt, anc, ls, more) {
    font = font || sans; wt = wt === undefined ? 400 : wt; anc = anc || "middle"; ls = ls === undefined ? 0 : ls; more = more || "";
    return '<text x="' + x + '" y="' + y + '" text-anchor="' + anc + '" fill="' + clr + '" font-family="' + font + '" font-size="' + size + '" font-weight="' + wt + '" letter-spacing="' + ls + '" ' + more + '>' + s + '</text>';
  }
  function sig(b) { return G(b, "", 'class="signature"'); }
  function back(c) { return R(0, 0, 800, 480, c); }
  function color(b, c) { return G(b, "", 'color="' + c + '"'); }

  function renderArt(v, uid) {
    var d = "";
    var id = uid || ("cid-" + SLUG + "-art");
    var bg = "#f2d1af", red = "#932f29", wine = "#411e27";
    d = back(bg);
    function profile(col, x, h) {
      var face = "M-55-5H171Q271 8 294 78C311 130 293 146 300 165L344 228Q350 242 329 245L304 249 312 269Q307 277 298 278L308 291 299 304Q307 349 249 342L218 338Q190 391 303 490H-55Z";
      var lines = rep(17, function (j) {
        return P("M" + (-18 + j * 9) + " -10C" + (260 + j * 3) + " 75 " + (-100 + j * 4) + " 216 " + (125 + j * 4) + " 490", "none", bg, 1.7);
      });
      return G(
        P(face, col) +
        clip(id + "head" + h, P(face, k), op(lines, 0.35)) +
        P("M216 168q42-24 75-4-43 18-75 4Z", bg) +
        C(261, 166, 8, col) +
        P("M211 146q43-21 79-1", "none", bg, 4) +
        P("M268 279q17-5 35 0", "none", bg, 2.2),
        tr(x, 0) + (h ? " scale(-1 1)" : "")
      );
    }
    d += profile(red, v === 1 ? 41 : v === 2 ? -64 : 0, 0) + profile(wine, 800 + (v === 2 ? -41 : v === 1 ? 64 : 0), 1);
    var dx = v === 1 ? 45 : v === 2 ? -45 : 0;
    d += color(star(400 + dx, 130, 29, 6, 8), wine) + sig(T("Fides", 400 + dx, 421, 84, wine, serif, 400, "middle", -5, I));
    return '<svg xmlns="http://www.w3.org/2000/svg" class="cid-art" role="img" aria-label="' + NAME + ' \u2014 ' + WORLD_TITLE + '" viewBox="0 0 800 480" width="800" height="480"><title>' + NAME + ' / ' + WORLD_TITLE + '</title><desc>' + DESCRIPTION + '</desc>' + d + '</svg>';
  }

  function renderDevice(ink) {
    var stroke = ink || (SIG_THEME === "dark" ? "#f2d1af" : "#411e27");
    return '<svg xmlns="http://www.w3.org/2000/svg" role="img" aria-label="' + NAME + ' secondary device" viewBox="0 0 96 56" width="96" height="56"><title>' + NAME + ' / secondary device</title><path d="' + DEVICE_D + '" fill="none" stroke="' + stroke + '" stroke-width="3.1" stroke-linejoin="round" stroke-linecap="round"/></svg>';
  }

  var mountCounter = 0;

  function mount(hostEl) {
    if (!hostEl || hostEl.dataset.cidMounted === "true") return null;
    hostEl.dataset.cidMounted = "true";
    mountCounter += 1;
    var uid = "cid-" + SLUG + "-art-" + mountCounter;
    var state = INITIAL;
    var held = false;
    var dragId = null;

    var stageEl = hostEl.querySelector("[data-cid-stage]");
    var controlsEl = hostEl.querySelector("[data-cid-controls]");
    var replyEl = hostEl.querySelector("[data-cid-reply]");

    if (!stageEl) {
      hostEl.textContent = "";
      stageEl = document.createElement("div");
      stageEl.className = "cid-stage" + (IS_SLIDER ? " cid-drag" : (IS_HOLD ? " cid-hold" : ""));
      stageEl.setAttribute("data-cid-stage", SLUG);
      controlsEl = document.createElement("div");
      controlsEl.className = "cid-controls";
      controlsEl.setAttribute("data-cid-controls", SLUG);
      replyEl = document.createElement("p");
      replyEl.className = "cid-reply";
      replyEl.setAttribute("data-cid-reply", SLUG);
      replyEl.setAttribute("aria-live", "polite");
      var discEl = document.createElement("p");
      discEl.className = "cid-disclosure";
      discEl.textContent = DISCLOSURE;
      hostEl.appendChild(stageEl);
      hostEl.appendChild(controlsEl);
      hostEl.appendChild(replyEl);
      hostEl.appendChild(discEl);
    }

    function computeState(v) {
      var txt = "";
      var unit = "";
      var buttons = [];
      var links = [];
      var slide = null;
      function toggle(label, newV, active) {
        buttons.push([label, function () { set(newV, true); }, active === undefined ? null : active]);
      }
      [["Coordinator", 1], ["Both", 0], ["Witness", 2]].forEach(function (pair) {
        toggle(pair[0], pair[1], pair[1] === v);
      });
      txt = [
        "Accepted with dissent. The agreement allowed both facts to be recorded. Would you work together again?",
        "\u201cThe worker delivered the build. We accepted it.\u201d",
        "\u201cI was the witness. I dissented. My objection is still part of the record.\u201d"
      ][v];
      return { txt: txt, unit: unit, buttons: buttons, links: links, slide: slide };
    }

    function render(rebuildControls) {
      var info = computeState(state);
      stageEl.innerHTML = renderArt(state, uid);
      if (replyEl) replyEl.textContent = info.txt;

      if (controlsEl && rebuildControls) {
        var prevFocus = Array.prototype.indexOf.call(controlsEl.children, document.activeElement);
        controlsEl.textContent = "";

        info.buttons.forEach(function (item) {
          var btn = document.createElement("button");
          btn.type = "button";
          btn.className = "cid-btn" + (info.buttons.length === 1 ? " cid-btn-strong" : "");
          btn.textContent = item[0];
          if (item[2] !== null) btn.setAttribute("aria-pressed", String(Boolean(item[2])));
          btn.addEventListener("click", item[1]);
          controlsEl.appendChild(btn);
        });

        info.links.forEach(function (item) {
          var a = document.createElement("a");
          a.className = "cid-btn cid-btn-link";
          a.href = item[1];
          a.textContent = item[0];
          controlsEl.appendChild(a);
        });

        var rst = document.createElement("button");
        rst.type = "button";
        rst.className = "cid-btn cid-btn-reset";
        rst.setAttribute("data-cid-reset", "true");
        rst.textContent = "Reset";
        rst.addEventListener("click", function () { set(INITIAL, true); });
        controlsEl.appendChild(rst);

        if (prevFocus >= 0 && controlsEl.children[prevFocus]) {
          controlsEl.children[prevFocus].focus({ preventScroll: true });
        }
      }

      hostEl.dispatchEvent(new CustomEvent("catena:identity-state", {
        bubbles: true,
        detail: { slug: SLUG, state: state, reply: info.txt }
      }));
    }

    function set(nextV, rebuildControls) {
      var old = state;
      if (old === nextV && !rebuildControls) return;
      state = nextV;
      render(rebuildControls !== false);
    }

    function ratio(ev) {
      var rect = stageEl.getBoundingClientRect();
      if (!rect.width) return 0.5;
      return max(0, min(1, (ev.clientX - rect.left) / rect.width));
    }

    stageEl.addEventListener("click", function (ev) {
      var t = ratio(ev);
      set(t < 0.43 ? 1 : (t > 0.57 ? 2 : 0), true);
    });

    render(true);
    return {
      getState: function () { return state; },
      setState: function (v) { set(v, true); },
      reset: function () { set(INITIAL, true); }
    };
  }

  var handlingClick = false;
  var TOGGLE_SEL = "[data-eco-theme-toggle], [data-theme-toggle], #theme-toggle";

  function resolveActivePolarity(el) {
    var world = el && el.matches && el.matches('[data-world="' + SLUG + '"]')
      ? el
      : (el && el.closest ? el.closest('[data-world="' + SLUG + '"]') : document.querySelector('[data-world="' + SLUG + '"]'));
    if (!world) return SIG_THEME;
    var mode = world.getAttribute("data-world-mode");
    if (mode === "native") return SIG_THEME;
    if (mode === "alt") return SIG_THEME === "dark" ? "light" : "dark";
    var explicit = world.getAttribute("data-theme");
    if (explicit === "dark" || explicit === "light") return explicit;
    var rootTheme = document.documentElement.getAttribute("data-theme");
    if (SIG_THEME === "dark" && rootTheme === "light") return "light";
    if (SIG_THEME === "light" && rootTheme === "dark" && document.documentElement.getAttribute("data-cid-user-theme") === "true") return "dark";
    return SIG_THEME;
  }

  function syncToggleButtons(activePolarity) {
    var buttons = document.querySelectorAll(TOGGLE_SEL);
    var isAlt = activePolarity !== SIG_THEME;
    for (var j = 0; j < buttons.length; j++) {
      buttons[j].setAttribute("aria-pressed", String(isAlt));
      buttons[j].textContent = isAlt ? "Light paper" : "Dark wine";
      buttons[j].setAttribute("aria-label", isAlt ? "Switch to light paper palette" : "Switch to dark wine palette");
    }
  }

  function refreshDevices() {
    var nodes = document.querySelectorAll('[data-cid-device="' + SLUG + '"]');
    for (var j = 0; j < nodes.length; j++) {
      var pol = resolveActivePolarity(nodes[j]);
      nodes[j].innerHTML = renderDevice(pol === "dark" ? "#f2d1af" : "#411e27");
    }
  }

  function setWorldsMode(targetTheme) {
    var worlds = document.querySelectorAll('[data-world="' + SLUG + '"]');
    for (var j = 0; j < worlds.length; j++) {
      var nextMode = targetTheme === SIG_THEME ? "native" : "alt";
      worlds[j].setAttribute("data-world-mode", nextMode);
    }
    refreshDevices();
    syncToggleButtons(targetTheme);
  }

  function boot() {
    var hosts = document.querySelectorAll('[data-cid-mount="' + SLUG + '"], #cid-' + SLUG + '-mount');
    for (var j = 0; j < hosts.length; j++) mount(hosts[j]);
    refreshDevices();
    syncToggleButtons(resolveActivePolarity(null));
  }

  // Standalone & ecosystem-aware theme toggle: reads active Fides world polarity and flips cleanly.
  document.addEventListener("click", function (ev) {
    var target = ev.target;
    if (!target || !target.closest) return;
    var btn = target.closest(TOGGLE_SEL);
    if (!btn) return;
    handlingClick = true;
    var cur = resolveActivePolarity(btn);
    var targetTheme = cur === "light" ? "dark" : "light";
    document.documentElement.setAttribute("data-theme", targetTheme);
    document.documentElement.setAttribute("data-cid-user-theme", "true");
    setWorldsMode(targetTheme);
    window.setTimeout(function () {
      handlingClick = false;
    }, 0);
  }, true);

  // Race-free D1 protection: only follow catena:theme-change once the user has explicitly toggled.
  document.addEventListener("catena:theme-change", function (ev) {
    if (handlingClick) return;
    if (document.documentElement.getAttribute("data-cid-user-theme") !== "true") return;
    var theme = ev && ev.detail && ev.detail.theme;
    if (theme === "dark" || theme === "light") {
      setWorldsMode(theme);
    } else {
      refreshDevices();
    }
  });

  window.CatenaIdentity = window.CatenaIdentity || {};
  window.CatenaIdentity[SLUG] = {
    slug: SLUG,
    name: NAME,
    initial: INITIAL,
    opposite: OPPOSITE,
    mount: mount,
    renderArt: renderArt,
    renderDevice: renderDevice,
    refreshDevices: refreshDevices
  };

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
