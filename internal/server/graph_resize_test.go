package server

import (
	"context"
	"encoding/json"
	"html"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestDenseNodeTitlePositionAfterResize_JSRuntime(t *testing.T) {
	body := `
const N = window.__nectere;
const G = N._graphInternals;
assert(G && typeof G.createNodeElement === 'function', 'createNodeElement exported');
assert(typeof G.updateNodeGeometry === 'function', 'updateNodeGeometry exported');
assert(typeof G.patchNodeElement === 'function', 'patchNodeElement exported');
assert(typeof G.denseCardMetrics === 'function', 'denseCardMetrics exported');

N.state = { models: [], swarms: [], activeSwarm: null };
const badgeCache = new Map();

function makeTask(id, status, title) {
  return {
    key: 'task:' + id,
    id,
    kind: 'task',
    shape: 'rect',
    dense: true,
    bucket: status,
    status,
    title,
    subtitle: status,
    assigneeLabel: '@w-1',
    tooltip: title,
  };
}

function mountAndPatch(node, box) {
  const el = G.createNodeElement(node, box, '', null);
  G.patchNodeElement(node, el, 'breakout', false, null, badgeCache, null);
  return el;
}

function resizeAndPatch(node, el, box) {
  G.updateNodeGeometry(el, node, box);
  assert(el._refs.titleWrapSig === '', 'applyDenseCardMetrics/updateNodeGeometry clears titleWrapSig on size change for ' + node.id);
  G.patchNodeElement(node, el, 'breakout', false, null, badgeCache, null);
}

const dm118 = G.denseCardMetrics({ w: 250, h: 118 });
const dm117 = G.denseCardMetrics({ w: 250, h: 117 });
assert(dm118.padX === 14 && dm117.padX === 14, 'base padX stays 14 at h=118 and h=117');
assert(dm118.titleY === dm117.titleY, 'h=118 and h=117 share rounded titleY (' + dm118.titleY + ')');
const ghostWantX = String(dm118.padX + 32);
assert(ghostWantX === '46', 'expected ghost title x=46, got ' + ghostWantX);

// 1. All four ghost statuses keep x=46 (clearing the ghost ring at x=14) across 118 -> 117 -> 118 and width-only resize.
for (const st of ['skipped', 'bypassed', 'cancelled', 'superseded']) {
  const node = makeTask('g_' + st, st, 'Ghost ' + st);
  const el = mountAndPatch(node, { x: 0, y: 0, w: 250, h: 118 });
  const titleEl = el.querySelector('.node-title');
  const subEl = el.querySelector('.node-sub');
  const ringEl = el.querySelector('.node-ghost-ring');
  assert(el.classList.contains('is-ghost'), st + ' marked is-ghost');
  assert(ringEl && ringEl.style.display !== 'none', st + ' ghost ring visible');
  assert(String(ringEl.getAttribute('transform') || '').startsWith('translate(14,'), st + ' ghost ring anchored at padX=14');
  assert(titleEl.getAttribute('x') === '46', st + ' initial title x=46, got ' + titleEl.getAttribute('x'));
  assert(subEl.getAttribute('x') === '46', st + ' initial sub x=46, got ' + subEl.getAttribute('x'));
  const wantRingKind = st === 'superseded' ? 'superseded' : 'cancelled';
  assert(ringEl.getAttribute('data-ring-kind') === wantRingKind, st + ' ring kind ' + wantRingKind);

  // Height-only shrink 118 -> 117 (same title/width; previously kept stale x=14).
  resizeAndPatch(node, el, { x: 0, y: 0, w: 250, h: 117 });
  assert(titleEl.getAttribute('x') === '46', st + ' after 118->117 title x=46, got ' + titleEl.getAttribute('x'));
  assert(subEl.getAttribute('x') === '46', st + ' after 118->117 sub x=46, got ' + subEl.getAttribute('x'));
  assert(titleEl.getAttribute('y') === String(dm117.titleY), st + ' after 118->117 title y=' + dm117.titleY + ', got ' + titleEl.getAttribute('y'));

  // Height-only restore 117 -> 118.
  resizeAndPatch(node, el, { x: 0, y: 0, w: 250, h: 118 });
  assert(titleEl.getAttribute('x') === '46', st + ' after 117->118 title x=46, got ' + titleEl.getAttribute('x'));
  assert(subEl.getAttribute('x') === '46', st + ' after 117->118 sub x=46, got ' + subEl.getAttribute('x'));

  // Slight width change preserving the same single wrapped line.
  resizeAndPatch(node, el, { x: 0, y: 0, w: 244, h: 118 });
  assert(titleEl.getAttribute('x') === '46', st + ' after 250->244 title x=46, got ' + titleEl.getAttribute('x'));

  // Taller card height bumps padX to 16 -> ghost title shifts to 48, then returns to 46.
  resizeAndPatch(node, el, { x: 0, y: 0, w: 250, h: 138 });
  assert(titleEl.getAttribute('x') === '48', st + ' after h=138 title x=48, got ' + titleEl.getAttribute('x'));
  resizeAndPatch(node, el, { x: 0, y: 0, w: 250, h: 118 });
  assert(titleEl.getAttribute('x') === '46', st + ' after h=118 return title x=46, got ' + titleEl.getAttribute('x'));
}

// 2. Two-line wrapped ghost title preserves x=46 on title + tspans and two-line y (not dm.titleY) across 118 -> 117 -> 118.
const wrapGhost = makeTask('g_wrap', 'skipped', 'Retire legacy theme palette tokens safely');
const wrapGhostEl = mountAndPatch(wrapGhost, { x: 0, y: 0, w: 210, h: 118 });
const wgTitle = wrapGhostEl.querySelector('.node-title');
const wgLines0 = wgTitle.querySelectorAll('.node-title-line');
assert(wgLines0.length === 2, 'wrapped ghost starts as 2 lines, got ' + wgLines0.length);
const wgTwoLineY = wgTitle.getAttribute('y');
assert(Number(wgTwoLineY) < dm118.titleY, '2-line ghost title y (' + wgTwoLineY + ') sits above 1-line titleY (' + dm118.titleY + ')');
for (const h of [117, 118]) {
  resizeAndPatch(wrapGhost, wrapGhostEl, { x: 0, y: 0, w: 210, h });
  const lines = wgTitle.querySelectorAll('.node-title-line');
  assert(lines.length === 2, 'wrapped ghost stays 2 lines at h=' + h);
  assert(wgTitle.getAttribute('x') === '46', 'wrapped ghost title x=46 at h=' + h + ', got ' + wgTitle.getAttribute('x'));
  assert(wgTitle.getAttribute('y') === wgTwoLineY, 'wrapped ghost title y preserved at h=' + h + ', got ' + wgTitle.getAttribute('y'));
  assert(lines[0].getAttribute('x') === '46' && lines[1].getAttribute('x') === '46', 'wrapped ghost tspans x=46 at h=' + h);
}

// 3. Normal 1-line dense task preserves x=14 and sub x=26 across 118 -> 117 -> 118.
const norm1 = makeTask('n_one', 'running', 'Ship API');
const norm1El = mountAndPatch(norm1, { x: 0, y: 0, w: 250, h: 118 });
const n1Title = norm1El.querySelector('.node-title');
const n1Sub = norm1El.querySelector('.node-sub');
for (const h of [118, 117, 118]) {
  if (norm1El._refs.boxH !== h) resizeAndPatch(norm1, norm1El, { x: 0, y: 0, w: 250, h });
  assert(n1Title.getAttribute('x') === '14', 'normal 1-line title x=14 at h=' + h + ', got ' + n1Title.getAttribute('x'));
  assert(n1Title.getAttribute('y') === String(dm118.titleY), 'normal 1-line title y preserved at h=' + h);
  assert(n1Sub.getAttribute('x') === '26', 'normal 1-line sub x=26 at h=' + h + ', got ' + n1Sub.getAttribute('x'));
}

// 4. Normal 2-line dense task preserves 2-line y across 118 -> 117 -> 118 and reflows cleanly on width shrink/grow.
const norm2 = makeTask('n_two', 'running', 'Verify layout reflow across widths');
const norm2El = mountAndPatch(norm2, { x: 0, y: 0, w: 210, h: 118 });
const n2Title = norm2El.querySelector('.node-title');
assert(n2Title.querySelectorAll('.node-title-line').length === 2, 'normal long title wraps to 2 lines at w=210');
const n2TwoLineY = n2Title.getAttribute('y');
assert(Number(n2TwoLineY) < dm118.titleY, 'normal 2-line y sits above 1-line titleY');
resizeAndPatch(norm2, norm2El, { x: 0, y: 0, w: 210, h: 117 });
assert(n2Title.getAttribute('x') === '14' && n2Title.getAttribute('y') === n2TwoLineY, 'normal 2-line y preserved after 118->117, got ' + n2Title.getAttribute('y'));
resizeAndPatch(norm2, norm2El, { x: 0, y: 0, w: 210, h: 118 });
assert(n2Title.getAttribute('y') === n2TwoLineY, 'normal 2-line y preserved after 117->118');
resizeAndPatch(norm2, norm2El, { x: 0, y: 0, w: 320, h: 118 });
assert(n2Title.querySelectorAll('.node-title-line').length === 0, 'growing width unwraps 2-line title back to single line');
assert(n2Title.textContent === 'Verify layout reflow across widths', 'unwrapped title text intact');
assert(n2Title.getAttribute('y') === String(dm118.titleY), 'unwrapped title y returns to 1-line titleY');
resizeAndPatch(norm2, norm2El, { x: 0, y: 0, w: 180, h: 118 });
assert(n2Title.querySelectorAll('.node-title-line').length === 2, 'shrinking width re-wraps title to 2 lines');

// 5. Same-size translation does not clear titleWrapSig unnecessarily and preserves ghost x=46.
const moveGhost = makeTask('g_move', 'cancelled', 'Moved ghost');
const moveEl = mountAndPatch(moveGhost, { x: 0, y: 0, w: 250, h: 118 });
const savedSig = moveEl._refs.titleWrapSig;
assert(savedSig !== '', 'titleWrapSig populated after initial patch');
G.updateNodeGeometry(moveEl, moveGhost, { x: 24, y: 12, w: 250, h: 118 });
assert(moveEl._refs.titleWrapSig === savedSig, 'pure translation keeps cached titleWrapSig');
assert(moveEl.querySelector('.node-title').getAttribute('x') === '46', 'pure translation keeps ghost x=46');
`
	runJSHarness(t, "dense_node_title_resize", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, graphDOMShim, body)
}

func TestHeroHeaderNoOverflowChromeLayout(t *testing.T) {
	browser := os.Getenv("NECTERE_TEST_CHROME")
	if browser == "" {
		t.Skip("set NECTERE_TEST_CHROME to run responsive hero header Chrome layout checks")
	}
	dir := t.TempDir()
	for _, f := range []string{"styles.css", "plan.css", "aurora.css", "question_inbox.css"} {
		data, err := os.ReadFile(filepath.Join("assets", f))
		if err != nil {
			t.Fatalf("read assets/%s: %v", f, err)
		}
		if err := os.WriteFile(filepath.Join(dir, f), data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	innerHTML := `<!doctype html><html lang="en" data-theme="aurora"><head><meta charset="utf-8">
<link rel="stylesheet" href="styles.css">
<link rel="stylesheet" href="plan.css">
<link rel="stylesheet" href="aurora.css">
<link rel="stylesheet" href="question_inbox.css">
</head><body>
<div class="app"><main><section id="tab-swarm" class="tab-panel active">
  <div id="swarm-hero-header" class="topic-header">
    <div class="topic-header-top">
      <div id="board-actions" class="board-subtab-actions">
        <button id="btn-swarm-plan" type="button" class="btn-ghost btn-sm active" aria-pressed="true">Plan</button>
        <button id="btn-swarm-team" type="button" class="btn-ghost btn-sm">Team <span id="subtab-members-badge" class="tnum">6</span></button>
        <button id="sw-decision-cards-toggle" type="button" class="btn-ghost btn-sm">Decisions</button>
      </div>
      <div id="swarm-hero-actions" class="header-actions">
        <div id="playback-tools">
          <button id="listen-live" class="btn-ghost btn-sm" type="button"><svg viewBox="0 0 20 20" aria-hidden="true"><path d="M2 11a8 8 0 0 1 16 0"/></svg><span>Listen</span></button>
          <button id="replay-open" class="btn-ghost btn-sm" type="button"><svg viewBox="0 0 20 20" aria-hidden="true"><path d="M3 3v5h5"/></svg>Replay</button>
        </div>
        <div class="summary-meta board-metrics tnum" aria-label="Swarm progress metrics">
          <span id="sw-summary-text" class="summary-text"><span class="m-ok">1/10 · 3 skipped</span><span class="v-sep"></span><button type="button" class="m-attn m-err">1 failed</button></span>
          <span id="sw-summary-elapsed" class="summary-elapsed">50m 29s</span>
          <div class="popover-anchor"><button id="btn-sw-tokens" type="button" class="token-chip tnum hidden">184k</button></div>
        </div>
        <div id="swarm-more-anchor" class="popover-anchor">
          <button id="btn-swarm-more" type="button" class="btn-ghost btn-icon" aria-label="More swarm actions">⋯</button>
        </div>
      </div>
    </div>
  </div>
  <div id="swarm-notice-slot" class="notice-slot" data-notice-active="failed">
    <div id="swarm-failed-bar" class="inline-banner err callout callout-err" role="alert"><span class="callout-glyph" aria-hidden="true"></span><span class="callout-body">1 failed — Check legacy export</span><div class="banner-actions"><button type="button" class="btn-secondary btn-sm">Inspect</button></div></div>
  </div>
</section></main></div>
<script>
window.addEventListener('load', () => {
  const w = window.innerWidth;
  const rows = [];
  const elapsedEl = document.getElementById('sw-summary-elapsed');
  const tokBtn = document.getElementById('btn-sw-tokens');
  for (const elapsed of ['50m 29s', '12h 34m 56s']) {
    elapsedEl.textContent = elapsed;
    for (const tok of [false, true]) {
      tokBtn.classList.toggle('hidden', !tok);
      for (const sc of ['100', '125', '150']) {
        document.documentElement.setAttribute('data-ui-scale', sc);
        document.body.offsetHeight;
        const hero = document.getElementById('swarm-hero-header');
        const top = document.querySelector('.topic-header-top');
        const act = document.getElementById('swarm-hero-actions');
        const met = document.querySelector('.board-metrics');
        const anc = document.getElementById('swarm-more-anchor');
        const more = document.getElementById('btn-swarm-more');
        const notice = document.getElementById('swarm-notice-slot');
        const probe = document.getElementById('sw-summary-text');
        const uiScale = parseFloat(getComputedStyle(document.documentElement).getPropertyValue('--ui-scale')) || 1;
        const tr = top.getBoundingClientRect();
        const hr = hero.getBoundingClientRect();
        const nr = notice.getBoundingClientRect();
        const ar = anc.getBoundingClientRect();
        const mr = more.getBoundingClientRect();
        const ctrls = [
          '#btn-swarm-plan', '#btn-swarm-team', '#sw-decision-cards-toggle',
          '#listen-live', '#replay-open', '#sw-summary-text .m-ok',
          '#sw-summary-text .m-attn.m-err', '#sw-summary-elapsed', '#btn-swarm-more',
        ];
        if (tok) ctrls.push('#btn-sw-tokens');
        const boxes = [];
        let minFs = 999;
        let outOfBounds = '';
        let hiddenCtrl = '';
        for (const sel of ctrls) {
          const el = document.querySelector(sel);
          const cs = getComputedStyle(el);
          const r = el.getBoundingClientRect();
          const fs = parseFloat(cs.fontSize);
          if (fs < minFs) minFs = fs;
          if (cs.display === 'none' || cs.visibility === 'hidden' || r.width < 1 || r.height < 1) {
            hiddenCtrl = sel;
          }
          if (r.left < tr.left - 0.5 || r.right > tr.right + 0.5 || r.top < tr.top - 0.5 || r.bottom > tr.bottom + 0.5) {
            outOfBounds = sel + '(' + r.left.toFixed(1) + '..' + r.right.toFixed(1) + ' vs ' + tr.left.toFixed(1) + '..' + tr.right.toFixed(1) + ')';
          }
          boxes.push({ sel, r });
        }
        let overlap = '';
        for (let i = 0; i < boxes.length && !overlap; i++) {
          for (let j = i + 1; j < boxes.length; j++) {
            const a = boxes[i].r, b = boxes[j].r;
            const ox = Math.min(a.right, b.right) - Math.max(a.left, b.left);
            const oy = Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top);
            if (ox > 0.5 && oy > 0.5) {
              overlap = boxes[i].sel + ' vs ' + boxes[j].sel + ' (' + ox.toFixed(1) + 'x' + oy.toFixed(1) + ')';
              break;
            }
          }
        }
        const planR = document.getElementById('btn-swarm-plan').getBoundingClientRect();
        const listenR = document.getElementById('listen-live').getBoundingClientRect();
        const replayR = document.getElementById('replay-open').getBoundingClientRect();
        rows.push({
          w, sc, uiScale, elapsed, tok,
          docSW: document.documentElement.scrollWidth,
          docCW: document.documentElement.clientWidth,
          topSW: top.scrollWidth, topCW: top.clientWidth,
          actSW: act.scrollWidth, actCW: act.clientWidth,
          metSW: met.scrollWidth, metCW: met.clientWidth,
          topOvX: getComputedStyle(top).overflowX,
          actOvX: getComputedStyle(act).overflowX,
          metOvX: getComputedStyle(met).overflowX,
          ancW: ar.width, moreW: mr.width, moreH: mr.height,
          listenH: listenR.height, replayH: replayR.height,
          minFs, probeFs: parseFloat(getComputedStyle(probe).fontSize),
          planY: planR.top, listenY: listenR.top, moreY: mr.top,
          heroBottom: hr.bottom, noticeTop: nr.top, noticeH: nr.height,
          noticeSW: notice.scrollWidth, noticeCW: notice.clientWidth,
          hiddenCtrl, outOfBounds, overlap,
        });
      }
    }
  }
  parent.postMessage({ w, rows }, '*');
});
</script></body></html>`
	if err := os.WriteFile(filepath.Join(dir, "inner.html"), []byte(innerHTML), 0600); err != nil {
		t.Fatal(err)
	}

	harnessHTML := `<!doctype html><html><body style="margin:0"><div id="c"></div><script>
const widths = [400, 520, 521, 720, 721, 800, 1400];
const got = {};
window.addEventListener('message', (e) => {
  if (!e.data || !e.data.w) return;
  got[e.data.w] = e.data.rows;
  if (Object.keys(got).length === widths.length) {
    const all = [];
    for (const w of widths) all.push(...got[w]);
    const s = document.createElement('script');
    s.id = 'hdr-out'; s.type = 'application/json';
    s.textContent = JSON.stringify(all);
    document.body.appendChild(s);
  }
});
for (const w of widths) {
  const f = document.createElement('iframe');
  f.style.cssText = 'border:0;display:block;width:' + w + 'px;height:360px';
  f.src = 'inner.html?w=' + w;
  document.getElementById('c').appendChild(f);
}
</script></body></html>`
	harnessPath := filepath.Join(dir, "harness.html")
	if err := os.WriteFile(harnessPath, []byte(harnessHTML), 0600); err != nil {
		t.Fatal(err)
	}

	prof := filepath.Join(dir, "prof")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, browser,
		"--headless", "--no-first-run", "--no-default-browser-check",
		"--user-data-dir="+prof, "--window-size=1500,600",
		"--virtual-time-budget=6000", "--dump-dom",
		"file://"+harnessPath,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("Chrome hero header check failed: %v\n%s", err, out)
	}
	m := regexp.MustCompile(`<script id="hdr-out" type="application/json">([\s\S]*?)</script>`).FindSubmatch(out)
	if len(m) != 2 {
		t.Fatalf("missing hdr-out marker in Chrome output:\n%s", out)
	}
	var rows []struct {
		W          int     `json:"w"`
		SC         string  `json:"sc"`
		UIScale    float64 `json:"uiScale"`
		Elapsed    string  `json:"elapsed"`
		Tok        bool    `json:"tok"`
		DocSW      int     `json:"docSW"`
		DocCW      int     `json:"docCW"`
		TopSW      int     `json:"topSW"`
		TopCW      int     `json:"topCW"`
		ActSW      int     `json:"actSW"`
		ActCW      int     `json:"actCW"`
		MetSW      int     `json:"metSW"`
		MetCW      int     `json:"metCW"`
		TopOvX     string  `json:"topOvX"`
		ActOvX     string  `json:"actOvX"`
		MetOvX     string  `json:"metOvX"`
		AncW       float64 `json:"ancW"`
		MoreW      float64 `json:"moreW"`
		MoreH      float64 `json:"moreH"`
		ListenH    float64 `json:"listenH"`
		ReplayH    float64 `json:"replayH"`
		MinFs      float64 `json:"minFs"`
		PlanY      float64 `json:"planY"`
		ListenY    float64 `json:"listenY"`
		MoreY      float64 `json:"moreY"`
		HeroBottom float64 `json:"heroBottom"`
		NoticeTop  float64 `json:"noticeTop"`
		NoticeH    float64 `json:"noticeH"`
		NoticeSW   int     `json:"noticeSW"`
		NoticeCW   int     `json:"noticeCW"`
		HiddenCtrl string  `json:"hiddenCtrl"`
		OutBounds  string  `json:"outOfBounds"`
		Overlap    string  `json:"overlap"`
	}
	if err := json.Unmarshal([]byte(html.UnescapeString(string(m[1]))), &rows); err != nil {
		t.Fatalf("parse hdr-out: %v", err)
	}
	if len(rows) != 84 {
		t.Fatalf("expected 84 matrix rows (7 widths * 2 elapsed * 2 tok * 3 scales), got %d", len(rows))
	}
	noClip := func(ctxLabel, prop, val string) {
		t.Helper()
		if strings.EqualFold(val, "hidden") || strings.EqualFold(val, "clip") {
			t.Errorf("%s: %s=%q must not silently clip controls", ctxLabel, prop, val)
		}
	}
	for _, r := range rows {
		lbl := strings.Join([]string{
			"w=" + stringInt(r.W),
			"sc=" + r.SC,
			"elapsed=" + r.Elapsed,
			"tok=" + map[bool]string{false: "0", true: "1"}[r.Tok],
		}, " ")
		if r.DocCW != r.W {
			t.Errorf("%s: iframe docCW=%d, want %d", lbl, r.DocCW, r.W)
		}
		if r.DocSW > r.DocCW {
			t.Errorf("%s: document overflow scrollWidth=%d > clientWidth=%d", lbl, r.DocSW, r.DocCW)
		}
		if r.TopSW > r.TopCW {
			t.Errorf("%s: .topic-header-top overflow scrollWidth=%d > clientWidth=%d", lbl, r.TopSW, r.TopCW)
		}
		if r.ActSW > r.ActCW {
			t.Errorf("%s: #swarm-hero-actions overflow scrollWidth=%d > clientWidth=%d", lbl, r.ActSW, r.ActCW)
		}
		if r.MetSW > r.MetCW {
			t.Errorf("%s: .board-metrics overflow scrollWidth=%d > clientWidth=%d", lbl, r.MetSW, r.MetCW)
		}
		noClip(lbl, "top.overflowX", r.TopOvX)
		noClip(lbl, "actions.overflowX", r.ActOvX)
		noClip(lbl, "metrics.overflowX", r.MetOvX)
		if r.HiddenCtrl != "" {
			t.Errorf("%s: control hidden or collapsed: %s", lbl, r.HiddenCtrl)
		}
		if r.OutBounds != "" {
			t.Errorf("%s: control protrudes outside .topic-header-top: %s", lbl, r.OutBounds)
		}
		if r.Overlap != "" {
			t.Errorf("%s: overlapping header controls: %s", lbl, r.Overlap)
		}
		if r.MinFs < 12.0-0.01 {
			t.Errorf("%s: min font-size=%.2fpx < 12px", lbl, r.MinFs)
		}
		if r.AncW < r.MoreW-0.5 {
			t.Errorf("%s: #swarm-more-anchor shrunk below button (ancW=%.1f < moreW=%.1f)", lbl, r.AncW, r.MoreW)
		}
		wantMore := 28.0 * r.UIScale
		if r.MoreW < wantMore-0.5 || r.MoreH < wantMore-0.5 {
			t.Errorf("%s: #btn-swarm-more target shrunk to %.1fx%.1f (want >= %.1f)", lbl, r.MoreW, r.MoreH, wantMore)
		}
		wantBtnH := 28.0 * r.UIScale
		if r.W <= 720 {
			wantBtnH = 26.0 * r.UIScale
		}
		if r.ListenH < wantBtnH-0.5 || r.ReplayH < wantBtnH-0.5 {
			t.Errorf("%s: playback button height shrunk (listen=%.1f replay=%.1f want >= %.1f)", lbl, r.ListenH, r.ReplayH, wantBtnH)
		}
		if r.NoticeTop < r.HeroBottom-0.5 {
			t.Errorf("%s: #swarm-notice-slot overlaps hero header (noticeTop=%.1f < heroBottom=%.1f)", lbl, r.NoticeTop, r.HeroBottom)
		}
		wantNoticeH := 38.0 * r.UIScale
		if math.Abs(r.NoticeH-wantNoticeH) > 1.0 {
			t.Errorf("%s: fixed Stage 7 #swarm-notice-slot height=%.1f, want %.1f", lbl, r.NoticeH, wantNoticeH)
		}
		if r.NoticeSW > r.NoticeCW {
			t.Errorf("%s: #swarm-notice-slot overflow %d > %d", lbl, r.NoticeSW, r.NoticeCW)
		}
		if (r.W == 800 || r.W == 1400) && r.SC == "100" {
			if math.Abs(r.ListenY-r.PlanY) > 4 || math.Abs(r.MoreY-r.PlanY) > 4 {
				t.Errorf("%s: desktop single-row parity broken (planY=%.1f listenY=%.1f moreY=%.1f)", lbl, r.PlanY, r.ListenY, r.MoreY)
			}
		}
	}
	t.Logf("Hero header Chrome layout OK: %d matrix rows checked with 0 overflow, 0 clipping, min font >= 12px", len(rows))
}

func stringInt(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [16]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
