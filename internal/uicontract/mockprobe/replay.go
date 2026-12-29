package mockprobe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Trace represents the design-trace/v1 output schema.
type Trace struct {
	Schema       string       `json:"schema"`
	Surface      string       `json:"surface"`
	Clock        string       `json:"clock"`
	Capabilities Capabilities `json:"capabilities"`
	Frames       []Frame      `json:"frames"`
}

// Capabilities describes what the probe could measure on the target surface.
type Capabilities struct {
	Mode        string   `json:"mode"`
	Dimmed      string   `json:"dimmed"`
	CameraMoved string   `json:"camera_moved"`
	Chain       string   `json:"chain"`
	Geometry    string   `json:"geometry"`
	Notes       []string `json:"notes"`
}

// Frame represents a single action-and-observation step in the trace.
type Frame struct {
	Seq         int         `json:"seq"`
	AtMs        int64       `json:"at_ms"`
	Detail      string      `json:"detail,omitempty"`
	Observation Observation `json:"observation"`
}

// Observation holds the measured UI state at a frame.
// Pointer fields ensure unmeasurable values marshal as JSON null.
type Observation struct {
	Owner       *string `json:"owner"`
	Chain       *string `json:"chain"`
	Focus       *string `json:"focus"`
	Sheets      *int    `json:"sheets"`
	Dimmed      *bool   `json:"dimmed"`
	CameraMoved *bool   `json:"camera_moved"`
}

var headOpenRe = regexp.MustCompile(`(?i)<head(\s[^>]*)?>`)
var htmlOpenRe = regexp.MustCompile(`(?i)<html(\s[^>]*)?>`)
var extScriptSrcRe = regexp.MustCompile(`(?i)(<script\b[^>]*?\bsrc\s*=\s*)(["'])https?://[^"']*["']`)

// Replay validates inputs, launches headless Chrome with an injected virtual clock
// over a local loopback server, executes actionsJSON, and returns design-trace/v1 JSON.
func Replay(ctx context.Context, browser, mockPath string, actionsJSON []byte) ([]byte, error) {
	resolvedBrowser, err := validateBrowser(browser)
	if err != nil {
		return nil, err
	}
	mockHTML, err := validateMockPath(mockPath)
	if err != nil {
		return nil, err
	}
	actions, err := parseAndValidateActions(actionsJSON)
	if err != nil {
		return nil, err
	}

	instrumentedMock := injectVClockIntoHTML(string(mockHTML))
	actionsPayload, err := json.Marshal(actions)
	if err != nil {
		return nil, fmt.Errorf("marshal actions: %w", err)
	}

	type probeResult struct {
		body []byte
		err  error
	}
	resultCh := make(chan probeResult, 1)

	var mu sync.Mutex
	var muPaths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		muPaths = append(muPaths, r.Method+" "+r.URL.Path)
		mu.Unlock()
		switch r.URL.Path {
		case "/test-result":
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
			select {
			case resultCh <- probeResult{body: body, err: err}:
			default:
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	userDataDir, err := os.MkdirTemp("", "mockprobe-chrome-*")
	if err != nil {
		return nil, fmt.Errorf("create temp user-data-dir: %w", err)
	}
	defer os.RemoveAll(userDataDir)

	mockFile := filepath.Join(userDataDir, "mock.html")
	if err := os.WriteFile(mockFile, []byte(instrumentedMock), 0600); err != nil {
		return nil, fmt.Errorf("write mock file: %w", err)
	}
	wrapperFile := filepath.Join(userDataDir, "wrapper.html")
	wrapperHTML := buildWrapperHTML(string(actionsPayload), "file://"+mockFile, srv.URL+"/test-result")
	if err := os.WriteFile(wrapperFile, []byte(wrapperHTML), 0600); err != nil {
		return nil, fmt.Errorf("write wrapper file: %w", err)
	}

	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}

	var stderr bytes.Buffer
	cmd := exec.Command(
		resolvedBrowser,
		"--headless",
		"--no-first-run",
		"--no-default-browser-check",
		"--disable-gpu",
		"--no-proxy-server",
		"--disable-background-networking",
		"--disable-extensions",
		"--disable-default-apps",
		"--allow-file-access-from-files",
		"--window-size=1280,900",
		"--user-data-dir="+userDataDir,
		"file://"+wrapperFile,
	)
	cmd.Stderr = &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start browser: %w", err)
	}

	cmdDone := make(chan error, 1)
	go func() { cmdDone <- cmd.Wait() }()

	defer func() {
		if cmd.Process == nil {
			return
		}
		group := -cmd.Process.Pid
		_ = syscall.Kill(group, syscall.SIGTERM)
		select {
		case <-cmdDone:
		case <-time.After(3 * time.Second):
			_ = syscall.Kill(group, syscall.SIGKILL)
			<-cmdDone
		}
	}()

	select {
	case res := <-resultCh:
		if res.err != nil {
			return nil, fmt.Errorf("read probe result: %w", res.err)
		}
		var env struct {
			Error string `json:"error"`
			Trace *Trace `json:"trace"`
		}
		if err := json.Unmarshal(res.body, &env); err != nil {
			return nil, fmt.Errorf("decode probe result: %w", err)
		}
		if env.Error != "" {
			return nil, fmt.Errorf("probe error: %s", env.Error)
		}
		if env.Trace == nil {
			return nil, errors.New("probe returned empty trace")
		}
		if env.Trace.Capabilities.Notes == nil {
			env.Trace.Capabilities.Notes = []string{}
		}
		out, err := json.MarshalIndent(env.Trace, "", "  ")
		if err != nil {
			return nil, fmt.Errorf("encode trace: %w", err)
		}
		return out, nil
	case err := <-cmdDone:
		return nil, fmt.Errorf("browser exited before reporting (%v): %s", err, strings.TrimSpace(stderr.String()))
	case <-ctx.Done():
		mu.Lock()
		paths := append([]string(nil), muPaths...)
		mu.Unlock()
		return nil, fmt.Errorf("replay cancelled: %w (paths: %v, stderr: %s)", ctx.Err(), paths, strings.TrimSpace(stderr.String()))
	}
}

func injectVClockIntoHTML(html string) string {
	// Neutralize external network <script src="http(s)://..."> so offline headless
	// replay never stalls waiting on external CDNs.
	html = extScriptSrcRe.ReplaceAllString(html, `${1}${2}data:text/javascript,${2}`)
	script := "<script>" + vclockScript + "</script>"
	if loc := headOpenRe.FindStringIndex(html); loc != nil {
		return html[:loc[1]] + script + html[loc[1]:]
	}
	if loc := htmlOpenRe.FindStringIndex(html); loc != nil {
		return html[:loc[1]] + script + html[loc[1]:]
	}
	return script + html
}

func buildWrapperHTML(actionsJSON, mockURL, resultURL string) string {
	mockJSON, _ := json.Marshal(mockURL)
	resJSON, _ := json.Marshal(resultURL)
	return `<!doctype html>
<html>
<head><meta charset="utf-8"><title>mockprobe</title></head>
<body style="margin:0;padding:0;overflow:hidden">
<iframe id="mock-frame" style="width:1280px;height:900px;border:0;display:block"></iframe>
<script>
const ACTIONS = ` + actionsJSON + `;
const MOCK_URL = ` + string(mockJSON) + `;
const RESULT_URL = ` + string(resJSON) + `;
` + harnessScript + `
</script>
</body>
</html>`
}

const vclockScript = `(() => {
  const BASE_EPOCH = 1700000000000;
  let now = 0;
  let nextId = 1;
  const timers = [];

  Date.now = () => BASE_EPOCH + now;
  try {
    Object.defineProperty(window.performance, 'now', {
      value: () => now,
      configurable: true,
      writable: true
    });
  } catch (_) {
    window.performance.now = () => now;
  }

  window.setTimeout = (fn, delay, ...args) => {
    const d = Math.max(0, Number(delay) || 0);
    const id = nextId++;
    timers.push({ id, due: now + d, fn, args, interval: 0, isRaf: false });
    return id;
  };
  window.clearTimeout = (id) => {
    const idx = timers.findIndex(t => t.id === id);
    if (idx !== -1) timers.splice(idx, 1);
  };
  window.setInterval = (fn, delay, ...args) => {
    const d = Math.max(1, Number(delay) || 0);
    const id = nextId++;
    timers.push({ id, due: now + d, fn, args, interval: d, isRaf: false });
    return id;
  };
  window.clearInterval = window.clearTimeout;
  window.requestAnimationFrame = (fn) => {
    const id = nextId++;
    timers.push({ id, due: now + 16, fn, args: [], interval: 0, isRaf: true });
    return id;
  };
  window.cancelAnimationFrame = window.clearTimeout;

  // Virtualize ResizeObserver alongside requestAnimationFrame so real-wall-clock
  // VSync deliveries cannot interleave nondeterministically across MessageChannel
  // microtask checkpoints during virtual-clock replay.
  const resizeObservers = [];
  window.ResizeObserver = class {
    constructor(cb) {
      this._cb = cb;
      this._targets = new Map();
      resizeObservers.push(this);
    }
    observe(el) {
      if (el && !this._targets.has(el)) this._targets.set(el, null);
    }
    unobserve(el) { this._targets.delete(el); }
    disconnect() { this._targets.clear(); }
  };

  window.__mockVClock = {
    getNow: () => now,
    setNow: (v) => { now = v; },
    syncResizeObservers: () => {
      for (const obs of resizeObservers) {
        for (const el of obs._targets.keys()) {
          if (!el.isConnected) continue;
          const r = el.getBoundingClientRect();
          obs._targets.set(el, r.width + ':' + r.height);
        }
      }
    },
    flushResizeObservers: () => {
      let fired = false;
      for (const obs of resizeObservers.slice()) {
        if (obs._targets.size === 0) continue;
        const entries = [];
        for (const [el, prev] of Array.from(obs._targets.entries())) {
          if (!el.isConnected) continue;
          const r = el.getBoundingClientRect();
          const key = r.width + ':' + r.height;
          if (key !== prev) {
            obs._targets.set(el, key);
            entries.push({
              target: el,
              contentRect: r,
              borderBoxSize: [{ inlineSize: r.width, blockSize: r.height }],
              contentBoxSize: [{ inlineSize: r.width, blockSize: r.height }]
            });
          }
        }
        if (entries.length > 0 && typeof obs._cb === 'function') {
          fired = true;
          try { obs._cb(entries, obs); } catch (_) {}
        }
      }
      return fired;
    },
    popNextDue: (targetMs) => {
      let bestIdx = -1;
      for (let i = 0; i < timers.length; i++) {
        const t = timers[i];
        if (t.due <= targetMs) {
          if (bestIdx === -1 || t.due < timers[bestIdx].due ||
              (t.due === timers[bestIdx].due && t.id < timers[bestIdx].id)) {
            bestIdx = i;
          }
        }
      }
      if (bestIdx === -1) return null;
      const t = timers.splice(bestIdx, 1)[0];
      if (t.due > now) now = t.due;
      if (t.interval > 0) {
        timers.push({ id: t.id, due: t.due + t.interval, fn: t.fn, args: t.args, interval: t.interval, isRaf: false });
      }
      return t;
    }
  };
})();`

const harnessScript = `
(async () => {
  const frame = document.getElementById('mock-frame');
  let runSeq = 0;

  function loadFrame() {
    return new Promise((resolve, reject) => {
      const onLoad = () => {
        frame.removeEventListener('load', onLoad);
        resolve();
      };
      frame.addEventListener('load', onLoad);
      frame.src = MOCK_URL + '?run=' + (++runSeq);
    });
  }

  const mc = new MessageChannel();
  const mcWaiters = [];
  mc.port1.onmessage = () => {
    const resolve = mcWaiters.shift();
    if (resolve) resolve();
  };

  // Trigger a genuine HTML microtask checkpoint via a zero-delay MessageChannel
  // task on the outer (unpatched) window without sleeping or firing mock timers.
  function drainMicrotasks() {
    return new Promise(resolve => {
      mcWaiters.push(resolve);
      mc.port2.postMessage(0);
    });
  }

  async function advanceAndDrain(win, targetMs) {
    const vc = win.__mockVClock;
    if (!vc) throw new Error('virtual clock missing in mock frame');
    let steps = 0;
    const maxSteps = 100000;
    while (true) {
      await drainMicrotasks();
      if (vc.flushResizeObservers()) {
        if (++steps > maxSteps) {
          throw new Error('virtual clock exceeded ' + maxSteps + ' timer steps');
        }
        continue;
      }
      const t = vc.popNextDue(targetMs);
      if (!t) break;
      if (++steps > maxSteps) {
        throw new Error('virtual clock exceeded ' + maxSteps + ' timer steps');
      }
      try {
        if (t.isRaf) {
          t.fn(vc.getNow());
        } else if (typeof t.fn === 'function') {
          t.fn(...t.args);
        }
      } catch (_) {}
    }
    vc.setNow(targetMs);
  }

  async function prepareSurface(win, doc) {
    // If a multi-page mock boots on a non-graph overview with #playground hidden,
    // switch to the live graph surface before baseline capture.
    const pg = doc.getElementById('playground');
    if (pg && pg.hidden) {
      const planBtn = doc.querySelector('[data-act="page"][data-val="plan"]');
      if (planBtn) {
        planBtn.click();
        await drainMicrotasks();
        if (win.__mockVClock) win.__mockVClock.syncResizeObservers();
        await advanceAndDrain(win, 0);
      }
    }
    if (win.__mockVClock) win.__mockVClock.syncResizeObservers();
  }

  function detectUnsupportedSet(doc) {
    const set = new Set();
    const root = doc.querySelector('[data-contract-unsupported]');
    if (root) {
      for (const item of root.getAttribute('data-contract-unsupported').split(',')) {
        const s = item.trim();
        if (s) set.add(s);
      }
    }
    return set;
  }

  function resolveTopology(doc) {
    const syntheticNodes = Array.from(doc.querySelectorAll('[data-contract-node]'))
      .filter(el => !el.closest('[hidden]'));
    if (syntheticNodes.length > 0) {
      const nodeA = syntheticNodes.find(el => el.getAttribute('data-contract-node') === 'A') || null;
      const nodeB = syntheticNodes.find(el => el.getAttribute('data-contract-node') === 'B') || null;
      const sentinel = syntheticNodes.find(el => el.getAttribute('data-contract-node') === 'sentinel') || null;
      const edgeSet = new Set();
      for (const el of doc.querySelectorAll('[data-contract-edge], svg .edge, svg path.traced, svg path.highlighted, [data-contract-highlighted="true"]')) {
        if (!el.closest('[hidden]')) edgeSet.add(el);
      }
      const edgeEls = Array.from(edgeSet);
      const edgeKey = (el) => (el.getAttribute('data-contract-edge') || '').trim();
      const edgeEndpoints = (key) => {
        const parts = key.split('->');
        return parts.length === 2 ? [parts[0].trim(), parts[1].trim()] : null;
      };
      const topoEl = doc.querySelector('[data-contract-topology], [data-contract-chain-a], [data-contract-chain-b]');
      const parseChainAttr = (attr) => {
        const raw = topoEl ? topoEl.getAttribute(attr) : null;
        if (!raw) return null;
        const s = new Set();
        for (const item of raw.split(',')) {
          const trimmed = item.trim();
          if (trimmed) s.add(trimmed);
        }
        return s;
      };
      const explicitA = parseChainAttr('data-contract-chain-a');
      const explicitB = parseChainAttr('data-contract-chain-b');
      const topo = {
        kind: 'synthetic',
        nodes: syntheticNodes,
        nodeA,
        nodeB,
        sentinel,
        edgeEls,
        edgeKey,
        edgeEndpoints,
        rootKeyA: 'A',
        rootKeyB: 'B',
        expectedEdgesA: explicitA,
        expectedEdgesB: explicitB
      };
      if (!topo.expectedEdgesA) topo.expectedEdgesA = reachableEdges(topo, 'A');
      if (!topo.expectedEdgesB) topo.expectedEdgesB = reachableEdges(topo, 'B');
      return topo;
    }

    const graphRoot = doc.querySelector('#world') || doc;
    const graphNodes = Array.from(graphRoot.querySelectorAll('.cell .node[data-val]'))
      .filter(el => !el.closest('[hidden]'));
    const nodeA = graphNodes.find(el => el.getAttribute('data-val') === '0') || null;
    const nodeB = graphNodes.find(el => el.getAttribute('data-val') === '2') || null;
    const sentinel = graphNodes.find(el => el.getAttribute('data-val') === '1') || null;
    const edgeSet = new Set();
    for (const el of graphRoot.querySelectorAll('[data-edge], svg.paths path, svg.paths line, .edge, [data-contract-highlighted="true"]')) {
      if (!el.closest('[hidden]')) edgeSet.add(el);
    }
    const edgeEls = Array.from(edgeSet);
    return {
      kind: 'graph',
      nodes: graphNodes,
      nodeA,
      nodeB,
      sentinel,
      edgeEls,
      edgeKey: (el) => (el.getAttribute('data-edge') || '').trim(),
      edgeEndpoints: (key) => {
        const parts = key.split('-');
        return parts.length === 2 ? [parts[0].trim(), parts[1].trim()] : null;
      },
      rootKeyA: '0',
      rootKeyB: '2',
      // Independent historical mock topology (root 0 -> 0->3->6 = "A", root 2 -> 2->5->7 = "B").
      expectedEdgesA: new Set(['0-3', '3-6']),
      expectedEdgesB: new Set(['2-5', '5-7'])
    };
  }

  function reachableEdges(topo, rootKey) {
    const adj = new Map();
    for (const el of topo.edgeEls) {
      const key = topo.edgeKey(el);
      if (!key) continue;
      const ep = topo.edgeEndpoints(key);
      if (!ep) continue;
      const [u, v] = ep;
      if (!adj.has(u)) adj.set(u, []);
      adj.get(u).push({ key, to: v });
    }
    const out = new Set();
    const seen = new Set([rootKey]);
    const q = [rootKey];
    while (q.length > 0) {
      const curr = q.shift();
      for (const e of (adj.get(curr) || [])) {
        out.add(e.key);
        if (!seen.has(e.to)) {
          seen.add(e.to);
          q.push(e.to);
        }
      }
    }
    return out;
  }

  function isAnimatedEntranceVisible(el) {
    if (typeof el.getAnimations !== 'function') return false;
    for (const anim of el.getAnimations()) {
      if (anim.playState !== 'running' && anim.playState !== 'pending') continue;
      const effect = anim.effect;
      if (!effect || typeof effect.getKeyframes !== 'function') continue;
      const kfs = effect.getKeyframes();
      if (!kfs || kfs.length < 2) continue;
      const last = kfs[kfs.length - 1];
      if (last && last.opacity !== undefined && parseFloat(last.opacity) > 0) {
        return true;
      }
    }
    return false;
  }

  function isElementVisible(win, el, noteSet) {
    if (!el || !el.isConnected) return false;
    const cs = win.getComputedStyle(el);
    if (cs.display === 'none' || cs.visibility === 'hidden') {
      return false;
    }
    const rect = el.getBoundingClientRect();
    if (!(rect.width > 0 && rect.height > 0)) {
      return false;
    }
    if (parseFloat(cs.opacity) === 0) {
      if (isAnimatedEntranceVisible(el)) {
        if (noteSet) noteSet.add('sheet entrance animation at opacity:0 treated as visible via target keyframe opacity>0');
        return true;
      }
      return false;
    }
    return true;
  }

  function collectCamTargets(doc) {
    const targets = [];
    const seen = new Set();
    const add = (key, el) => {
      if (!el || seen.has(el) || el.closest('[hidden]')) return;
      seen.add(el);
      targets.push({ key, el });
    };
    Array.from(doc.querySelectorAll('[data-contract-camera]')).forEach((el, i) => {
      add(el.id ? 'id:' + el.id : 'contract-camera:' + i, el);
    });
    add('id:viewport', doc.getElementById('viewport'));
    add('id:world', doc.getElementById('world'));
    Array.from(doc.querySelectorAll('svg[viewBox]')).forEach((el, i) => {
      add(el.id ? 'id:' + el.id : 'svg:' + i, el);
    });
    return targets;
  }

  function captureBaseline(win, doc, topo) {
    let dimmedBase = null;
    if (topo.sentinel) {
      const sCs = win.getComputedStyle(topo.sentinel);
      const cell = topo.sentinel.closest('.cell');
      const cCs = cell ? win.getComputedStyle(cell) : null;
      dimmedBase = {
        sentinel: {
          opacity: parseFloat(sCs.opacity),
          filter: sCs.filter || 'none'
        },
        cell: cCs ? {
          opacity: parseFloat(cCs.opacity),
          filter: cCs.filter || 'none'
        } : null
      };
    }

    const camBase = new Map();
    for (const { key, el } of collectCamTargets(doc)) {
      const cs = win.getComputedStyle(el);
      camBase.set(key, {
        scrollLeft: el.scrollLeft || 0,
        scrollTop: el.scrollTop || 0,
        transform: cs.transform || 'none',
        attrTransform: el.getAttribute('transform') || '',
        viewBox: el.getAttribute('viewBox') || ''
      });
    }

    return {
      dimmedBase,
      camBase,
      winScrollX: win.scrollX || 0,
      winScrollY: win.scrollY || 0
    };
  }

  function setsEqual(a, b) {
    if (a.size !== b.size) return false;
    for (const v of a) if (!b.has(v)) return false;
    return true;
  }

  function isStrictSubset(sub, sup) {
    if (sub.size === 0 || sub.size >= sup.size) return false;
    for (const v of sub) if (!sup.has(v)) return false;
    return true;
  }

  function intersects(a, b) {
    for (const v of a) if (b.has(v)) return true;
    return false;
  }

  function hasSheetSurface(doc, topo) {
    if (doc.querySelector('[data-contract-sheet], [data-contract-sheet-host], #lens, .sheet.live, [role="tooltip"]')) {
      return true;
    }
    if (topo.kind === 'graph' && doc.querySelector('#stage.aurora #frame')) {
      return true;
    }
    return false;
  }

  function observeState(win, doc, baseline, unsupported, noteSet) {
    const topo = resolveTopology(doc);

    // 1. owner
    let owner = null;
    if (!unsupported.has('owner') && topo.nodes.length > 0) {
      const owners = topo.nodes.filter(el =>
        el.classList.contains('show') ||
        el.classList.contains('owner') ||
        el.getAttribute('data-contract-owner') === 'true'
      );
      if (owners.length === 0) owner = 'none';
      else if (owners.length > 1) owner = 'multi';
      else if (owners[0] === topo.nodeA) owner = 'A';
      else if (owners[0] === topo.nodeB) owner = 'B';
      else owner = 'other';
    }

    // 2. chain (strictly from complete highlighted edge set against independent topology)
    let chain = null;
    if (!unsupported.has('chain') && topo.edgeEls.length > 0) {
      const highlighted = new Set();
      let hasUnknownHighlight = false;
      for (const el of topo.edgeEls) {
        const isHi = el.classList.contains('traced') ||
          el.classList.contains('highlighted') ||
          el.getAttribute('data-contract-highlighted') === 'true' ||
          el.getAttribute('aria-current') === 'true';
        if (isHi) {
          const k = topo.edgeKey(el);
          if (!k) {
            hasUnknownHighlight = true;
          } else {
            highlighted.add(k);
          }
        }
      }
      const edgesA = topo.expectedEdgesA;
      const edgesB = topo.expectedEdgesB;
      if (hasUnknownHighlight) {
        chain = 'unknown';
      } else if (highlighted.size === 0) {
        chain = 'none';
      } else if (edgesA.size > 0 && setsEqual(highlighted, edgesA)) {
        chain = 'A';
      } else if (edgesB.size > 0 && setsEqual(highlighted, edgesB)) {
        chain = 'B';
      } else if ((edgesA.size > 0 && isStrictSubset(highlighted, edgesA)) ||
                 (edgesB.size > 0 && isStrictSubset(highlighted, edgesB))) {
        chain = 'partial';
      } else if (edgesA.size > 0 && edgesB.size > 0 &&
                 intersects(highlighted, edgesA) && intersects(highlighted, edgesB)) {
        chain = 'mixed';
      } else {
        chain = 'other';
      }
    }

    // 3. focus
    let focus = null;
    if (!unsupported.has('focus') && topo.nodes.length > 0) {
      const active = doc.activeElement;
      if (!active || active === doc.body || active === doc.documentElement) {
        focus = 'none';
      } else if (active === topo.nodeA) {
        focus = 'A';
      } else if (active === topo.nodeB) {
        focus = 'B';
      } else if (topo.nodes.includes(active)) {
        focus = 'other';
      } else {
        focus = 'none';
      }
    }

    // 4. sheets (distinguish unavailable null from supported-but-closed 0)
    let sheets = null;
    if (!unsupported.has('sheets') && hasSheetSurface(doc, topo)) {
      const sheetSet = new Set();
      for (const el of doc.querySelectorAll('[data-contract-sheet], #lens, .sheet.live, [role="tooltip"]')) {
        if (isElementVisible(win, el, noteSet)) {
          sheetSet.add(el);
        }
      }
      sheets = sheetSet.size;
    }

    // 5. dimmed (check computed opacity/filter + classes on both sentinel and parent .cell)
    let dimmed = null;
    if (!unsupported.has('dimmed') && topo.sentinel && baseline.dimmedBase) {
      const cell = topo.sentinel.closest('.cell');
      const checks = [{ el: topo.sentinel, base: baseline.dimmedBase.sentinel }];
      if (cell) {
        checks.push({ el: cell, base: baseline.dimmedBase.cell || { opacity: 1, filter: 'none' } });
      }
      let isDimmed = false;
      for (const { el, base } of checks) {
        const cs = win.getComputedStyle(el);
        const op = parseFloat(cs.opacity);
        const flt = cs.filter || 'none';
        if (!Number.isNaN(op) && !Number.isNaN(base.opacity) && op < base.opacity - 0.05) {
          isDimmed = true;
        }
        if (flt !== 'none' && flt !== base.filter) {
          isDimmed = true;
        }
        if (el.classList.contains('dim') || el.classList.contains('dimmed') ||
            el.classList.contains('is-dimmed') || el.classList.contains('faded') ||
            el.getAttribute('data-contract-dimmed') === 'true') {
          isDimmed = true;
        }
      }
      dimmed = isDimmed;
    }

    // 6. camera_moved (rescan mounted targets against baseline by key; emit null if
    // any baseline target can no longer be compared unless movement is positively known)
    let cameraMoved = null;
    if (!unsupported.has('camera_moved') && baseline.camBase.size > 0) {
      const camTargets = collectCamTargets(doc);
      let moved = false;
      if (Math.abs((win.scrollX || 0) - baseline.winScrollX) > 0 ||
          Math.abs((win.scrollY || 0) - baseline.winScrollY) > 0) {
        moved = true;
      }
      const matchedKeys = new Set();
      for (const { key, el } of camTargets) {
        const b = baseline.camBase.get(key);
        if (!b) continue;
        matchedKeys.add(key);
        const cs = win.getComputedStyle(el);
        if (Math.abs((el.scrollLeft || 0) - b.scrollLeft) > 0 ||
            Math.abs((el.scrollTop || 0) - b.scrollTop) > 0 ||
            (cs.transform || 'none') !== b.transform ||
            (el.getAttribute('transform') || '') !== b.attrTransform ||
            (el.getAttribute('viewBox') || '') !== b.viewBox) {
          moved = true;
        }
      }
      if (moved) {
        cameraMoved = true;
      } else if (matchedKeys.size === baseline.camBase.size) {
        cameraMoved = false;
      }
    }

    return {
      topo,
      obs: {
        owner,
        chain,
        focus,
        sheets,
        dimmed,
        camera_moved: cameraMoved
      }
    };
  }

  function applyAction(win, doc, act) {
    if (act.verb === 'observe' || act.verb === 'reset') return;
    const topo = resolveTopology(doc);
    const targetEl = act.target === 'A' ? topo.nodeA : act.target === 'B' ? topo.nodeB : null;
    if (!targetEl) {
      throw new Error('target element not found for ' + act.target);
    }
    switch (act.verb) {
      case 'pointer_enter': {
        targetEl.dispatchEvent(new win.PointerEvent('pointerover', {
          bubbles: true, cancelable: true, pointerType: 'mouse', relatedTarget: doc.body
        }));
        targetEl.dispatchEvent(new win.PointerEvent('pointerenter', {
          bubbles: false, cancelable: false, pointerType: 'mouse', relatedTarget: doc.body
        }));
        break;
      }
      case 'pointer_leave': {
        targetEl.dispatchEvent(new win.PointerEvent('pointerout', {
          bubbles: true, cancelable: true, pointerType: 'mouse', relatedTarget: doc.body
        }));
        targetEl.dispatchEvent(new win.PointerEvent('pointerleave', {
          bubbles: false, cancelable: false, pointerType: 'mouse', relatedTarget: doc.body
        }));
        break;
      }
      case 'keyboard_focus': {
        win.focus();
        try {
          targetEl.focus({ focusVisible: true, preventScroll: true });
        } catch (_) {
          targetEl.focus();
        }
        break;
      }
      case 'keyboard_blur': {
        targetEl.blur();
        break;
      }
      default:
        throw new Error('unsupported verb: ' + act.verb);
    }
  }

  await loadFrame();
  let win = frame.contentWindow;
  let doc = frame.contentDocument;
  await drainMicrotasks();
  await prepareSurface(win, doc);
  let unsupported = detectUnsupportedSet(doc);
  let initTopo = resolveTopology(doc);
  let baseline = captureBaseline(win, doc, initTopo);
  let sawEdges = initTopo.edgeEls.length > 0;
  let lastTopo = initTopo;
  const noteSet = new Set();

  const frames = [];
  for (let seq = 0; seq < ACTIONS.length; seq++) {
    const act = ACTIONS[seq];
    if (act.verb === 'reset') {
      if (seq > 0) {
        await loadFrame();
        win = frame.contentWindow;
        doc = frame.contentDocument;
        await drainMicrotasks();
        await prepareSurface(win, doc);
        unsupported = detectUnsupportedSet(doc);
        initTopo = resolveTopology(doc);
        baseline = captureBaseline(win, doc, initTopo);
        if (initTopo.edgeEls.length > 0) sawEdges = true;
      }
      await advanceAndDrain(win, act.at_ms);
    } else {
      await advanceAndDrain(win, act.at_ms);
      applyAction(win, doc, act);
      await advanceAndDrain(win, act.at_ms);
    }
    const res = observeState(win, doc, baseline, unsupported, noteSet);
    lastTopo = res.topo;
    if (res.topo.edgeEls.length > 0) sawEdges = true;
    frames.push({
      seq,
      at_ms: act.at_ms,
      observation: res.obs
    });
  }

  const capabilities = {
    mode: 'real-browser',
    dimmed: (!unsupported.has('dimmed') && lastTopo.sentinel && baseline.dimmedBase) ? 'computed-css' : 'unsupported',
    camera_moved: (!unsupported.has('camera_moved') && baseline.camBase.size > 0) ? 'transform-or-scroll' : 'unsupported',
    chain: (!unsupported.has('chain') && sawEdges) ? 'rendered-edges' : 'unsupported',
    geometry: 'real-browser',
    notes: Array.from(noteSet)
  };

  mc.port1.close();
  mc.port2.close();
  return {
    trace: {
      schema: 'design-trace/v1',
      surface: 'mock-dom',
      clock: 'virtual-ms',
      capabilities,
      frames
    }
  };
})().catch(err => ({
  error: String(err && err.message ? err.message : err)
})).then(payload => fetch(RESULT_URL, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify(payload)
}));
`
