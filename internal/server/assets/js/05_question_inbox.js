/* All-Swarms Question Inbox and Continuity Chain panel (safe DOM APIs only). */
(function (root) {
  'use strict';

  var N = (root.__nectere = root.__nectere || {});
  if (N.questionInbox && typeof N.questionInbox.destroy === 'function') {
    return;
  }

  var POLL_INTERVAL_MS = 15000;
  var BADGE_LIMIT = 100;
  var VALID_STATUSES = ['', 'unresolved', 'answered', 'dismissed', 'superseded', 'all'];
  var STATUS_LABELS = {
    '': 'Default (open)',
    unresolved: 'Unresolved',
    answered: 'Answered',
    dismissed: 'Dismissed',
    superseded: 'Superseded',
    all: 'All statuses',
  };

  var doc = root.document;
  if (!doc) {
    return;
  }

  var state = {
    open: false,
    destroyed: false,
    tab: 'questions',
    loading: false,
    error: '',
    banner: null,
    swarmFilter: '',
    statusFilter: 'unresolved',
    includeAnswered: false,
    questions: [],
    openCount: 0,
    handoffs: [],
    waitingSwarms: [],
    immediateFollowUps: [],
    weavingFollowUps: [],
    mesh: null,
    meshError: '',
    submittingKey: '',
    lastUpdatedAt: 0,
  };

  var drafts = new Map();
  var requestIds = new Map();
  var pollTimer = null;
  var refreshController = null;
  var badgeController = null;
  var refreshSeq = 0;
  var reqCounter = 0;
  var mounted = false;
  var listeners = [];

  var els = {
    toggleBtn: null,
    badge: null,
    panel: null,
    tabQuestions: null,
    tabContinuity: null,
    refreshBtn: null,
    closeBtn: null,
    meshBar: null,
    filtersBar: null,
    swarmInput: null,
    statusSelect: null,
    includeCheck: null,
    includeLabel: null,
    banner: null,
    body: null,
  };

  function addListener(target, eventName, handler, opts) {
    if (!target || typeof target.addEventListener !== 'function') {
      return;
    }
    target.addEventListener(eventName, handler, opts);
    listeners.push({ target: target, eventName: eventName, handler: handler, opts: opts });
  }

  function el(tag, className, text) {
    var node = doc.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  function setChildren(node, children) {
    if (!node) {
      return;
    }
    if (typeof node.replaceChildren === 'function') {
      node.replaceChildren.apply(node, children);
      return;
    }
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
    for (var i = 0; i < children.length; i += 1) {
      node.appendChild(children[i]);
    }
  }

  function isHostOccluded() {
    if (doc.hidden) {
      return true;
    }
    if (N.api && typeof N.api.isHostOccluded === 'function') {
      return Boolean(N.api.isHostOccluded());
    }
    return false;
  }

  function getFallbackToken() {
    try {
      var params = new URLSearchParams(root.location ? root.location.search : '');
      return params.get('token') || '';
    } catch (_err) {
      return '';
    }
  }

  function apiGet(path, signal) {
    if (N.api && typeof N.api.fetch === 'function') {
      return N.api.fetch(path, { method: 'GET', signal: signal });
    }
    var headers = {};
    var tok = getFallbackToken();
    if (tok) {
      headers['X-Sidecar-Token'] = tok;
    }
    return root.fetch(path, { method: 'GET', headers: headers, signal: signal }).then(function (resp) {
      return resp.text().then(function (raw) {
        var parsed = null;
        if (raw) {
          try {
            parsed = JSON.parse(raw);
          } catch (_e) {
            parsed = null;
          }
        }
        if (!resp.ok) {
          var msg = (parsed && parsed.error) || raw || ('HTTP ' + resp.status);
          var err = new Error(String(msg));
          err.status = resp.status;
          err.data = parsed;
          throw err;
        }
        return parsed;
      });
    });
  }

  function apiPost(path, payload) {
    if (N.api && typeof N.api.postJson === 'function') {
      return N.api.postJson(path, payload);
    }
    var headers = { 'Content-Type': 'application/json' };
    var tok = getFallbackToken();
    if (tok) {
      headers['X-Sidecar-Token'] = tok;
    }
    return root.fetch(path, { method: 'POST', headers: headers, body: JSON.stringify(payload) }).then(function (resp) {
      return resp.text().then(function (raw) {
        var parsed = null;
        if (raw) {
          try {
            parsed = JSON.parse(raw);
          } catch (_e) {
            parsed = null;
          }
        }
        if (!resp.ok) {
          var msg = (parsed && parsed.error) || raw || ('HTTP ' + resp.status);
          var err = new Error(String(msg));
          err.status = resp.status;
          err.data = parsed;
          throw err;
        }
        return parsed;
      });
    });
  }

  function isAbortError(err) {
    return Boolean(err && (err.name === 'AbortError' || err.code === 20));
  }

  function questionKey(q) {
    return String(q && q.swarm_id ? q.swarm_id : '') + '\u0000' + String(q && q.question_id ? q.question_id : '');
  }

  function makeRequestId() {
    reqCounter += 1;
    var c = root.crypto;
    if (c && typeof c.randomUUID === 'function') {
      return 'ui:' + c.randomUUID();
    }
    return 'ui:' + String(Date.now()) + '-' + String(reqCounter);
  }

  function ensureRequestId(key) {
    var existing = requestIds.get(key);
    if (existing) {
      return existing;
    }
    var created = makeRequestId();
    requestIds.set(key, created);
    return created;
  }

  function formatTime(raw) {
    if (!raw) {
      return '';
    }
    if (N.fmt && typeof N.fmt.formatShortTime === 'function') {
      try {
        return N.fmt.formatShortTime(raw);
      } catch (_e) {
        return String(raw);
      }
    }
    var d = new Date(raw);
    if (Number.isNaN(d.getTime())) {
      return String(raw);
    }
    return d.toISOString().replace('T', ' ').slice(0, 19) + 'Z';
  }

  function shortRev(rev) {
    var s = String(rev || '').trim();
    if (s.length <= 20) {
      return s || 'none';
    }
    return s.slice(0, 18) + '..';
  }

  function statusTone(status) {
    switch (String(status || '').toLowerCase()) {
      case 'unresolved':
      case 'parked':
      case 'park_weaving':
      case 'pending':
        return 'is-warn';
      case 'answered':
      case 'completed':
      case 'resumed':
      case 'chained':
      case 'ready_to_chain':
      case 'immediate_chain':
        return 'is-ok';
      case 'blocked_upstream_failed':
      case 'blocked_invalid':
      case 'failed':
      case 'cancelled':
        return 'is-err';
      case 'waiting':
      case 'resuming':
        return 'is-info';
      default:
        return '';
    }
  }

  function cardStripeClass(status) {
    switch (String(status || '').toLowerCase()) {
      case 'unresolved':
        return 'is-unresolved';
      case 'answered':
      case 'completed':
      case 'resumed':
      case 'chained':
        return 'is-answered';
      case 'blocked_upstream_failed':
      case 'blocked_invalid':
      case 'failed':
        return 'is-blocked';
      case 'waiting':
      case 'resuming':
        return 'is-waiting';
      default:
        return 'is-dismissed';
    }
  }

  function setBanner(tone, message) {
    if (!message) {
      state.banner = null;
    } else {
      state.banner = { tone: tone || 'is-info', message: String(message) };
    }
    renderBanner();
  }

  function updateBadge() {
    if (!els.badge) {
      return;
    }
    var n = Number(state.openCount) || 0;
    if (n <= 0) {
      els.badge.textContent = '0';
      els.badge.classList.add('hidden');
      return;
    }
    els.badge.textContent = n >= BADGE_LIMIT ? (String(BADGE_LIMIT) + '+') : String(n);
    els.badge.classList.remove('hidden');
  }

  function updateTabs() {
    if (!els.tabQuestions || !els.tabContinuity) {
      return;
    }
    var isQ = state.tab === 'questions';
    els.tabQuestions.classList.toggle('is-active', isQ);
    els.tabQuestions.setAttribute('aria-selected', isQ ? 'true' : 'false');
    els.tabContinuity.classList.toggle('is-active', !isQ);
    els.tabContinuity.setAttribute('aria-selected', !isQ ? 'true' : 'false');
    if (els.statusSelect) {
      els.statusSelect.classList.toggle('hidden', !isQ);
    }
    if (els.includeLabel) {
      els.includeLabel.classList.toggle('hidden', !isQ);
    }
  }

  var QI_GLYPHS = {
    err: ['g-err', 'tone-err'],
    warn: ['g-warn', 'tone-warn'],
    ok: ['g-ok', 'tone-ok'],
    input: ['g-input', 'tone-input'],
    waiting: ['g-waiting', 'tone-waiting'],
    info: ['g-info', 'tone-info'],
    muted: ['g-info', 'tone-muted'],
  };

  function qiCalloutTone(tone) {
    if (tone === 'is-err') return 'err';
    if (tone === 'is-warn') return 'warn';
    if (tone === 'is-ok') return 'ok';
    return 'info';
  }

  function qiCardToneKey(status) {
    var stripe = cardStripeClass(status);
    if (stripe === 'is-unresolved') return 'input';
    if (stripe === 'is-blocked') return 'err';
    if (stripe === 'is-answered') return 'ok';
    if (stripe === 'is-waiting') return 'waiting';
    var stTone = statusTone(status);
    if (stTone === 'is-warn') return 'warn';
    if (stTone === 'is-ok') return 'ok';
    if (stTone === 'is-err') return 'err';
    return 'muted';
  }

  function qiCardCalloutTone(status) {
    return 'callout-' + qiCardToneKey(status);
  }

  function createCalloutGlyph(tone) {
    var g = el('span', 'callout-glyph');
    g.setAttribute('aria-hidden', 'true');
    if (typeof doc.createElementNS === 'function') {
      var pair = QI_GLYPHS[tone] || QI_GLYPHS.info;
      var svg = doc.createElementNS('http://www.w3.org/2000/svg', 'svg');
      svg.setAttribute('class', 'glyph ' + pair[1]);
      svg.setAttribute('width', '14');
      svg.setAttribute('height', '14');
      svg.setAttribute('viewBox', '0 0 12 12');
      svg.setAttribute('aria-hidden', 'true');
      var use = doc.createElementNS('http://www.w3.org/2000/svg', 'use');
      use.setAttribute('href', '#' + pair[0]);
      svg.appendChild(use);
      g.appendChild(svg);
    }
    return g;
  }

  function renderBanner() {
    if (!els.banner) {
      return;
    }
    if (!state.banner || !state.banner.message) {
      els.banner.className = 'qi-banner hidden';
      els.banner.textContent = '';
      return;
    }
    var cTone = qiCalloutTone(state.banner.tone);
    els.banner.className = 'qi-banner ' + state.banner.tone + ' callout callout-' + cTone;
    setChildren(els.banner, [createCalloutGlyph(cTone), el('span', 'callout-body', state.banner.message)]);
  }

  function renderMeshBar() {
    if (!els.meshBar) {
      return;
    }
    var parts = [];
    parts.push(el('strong', '', 'Mesh'));
    if (state.meshError) {
      parts.push(el('span', 'qi-pill is-err', 'Unavailable'));
      parts.push(el('span', '', state.meshError));
      setChildren(els.meshBar, parts);
      return;
    }
    var m = state.mesh;
    if (!m) {
      parts.push(el('span', '', 'Loading capacity...'));
      setChildren(els.meshBar, parts);
      return;
    }
    var totalNodes = Number(m.total_nodes) || 0;
    var healthyNodes = Number(m.healthy_nodes) || 0;
    var active = Number(m.total_active_workers) || 0;
    var maxW = Number(m.total_max_workers) || 0;
    var free = Number(m.total_free_slots) || 0;
    var waiting = Array.isArray(m.waiting_swarms) ? m.waiting_swarms.length : 0;
    parts.push(el('span', 'qi-pill ' + (m.saturated ? 'is-warn' : 'is-ok'), m.saturated ? 'Saturated' : (String(free) + ' free')));
    parts.push(el('span', '', 'Nodes: ' + String(healthyNodes) + '/' + String(totalNodes)));
    parts.push(el('span', '', 'Workers: ' + String(active) + '/' + String(maxW)));
    parts.push(el('span', '', 'Waiting swarms: ' + String(waiting)));
    if (m.peer_error) {
      parts.push(el('span', 'qi-pill is-warn', 'Peer lookup degraded'));
    }
    setChildren(els.meshBar, parts);
  }

  function buildQuestionCard(q) {
    var key = questionKey(q);
    var status = String(q.status || 'unresolved');
    var card = el('article', 'qi-card ' + cardStripeClass(status) + ' callout ' + qiCardCalloutTone(status));
    card.setAttribute('data-question-id', String(q.question_id || ''));
    card.setAttribute('data-swarm-id', String(q.swarm_id || ''));

    var top = el('div', 'qi-card-top');
    var metaLeft = el('div', 'qi-meta');
    metaLeft.appendChild(createCalloutGlyph(qiCardToneKey(status)));
    metaLeft.appendChild(el('span', 'qi-pill ' + statusTone(status), status));
    if (q.swarm_id) {
      metaLeft.appendChild(el('span', '', q.swarm_title ? (q.swarm_title + ' (' + q.swarm_id + ')') : q.swarm_id));
    }
    if (q.task_name) {
      metaLeft.appendChild(el('span', '', 'task: ' + q.task_name));
    }
    if (q.member_name) {
      metaLeft.appendChild(el('span', '', '@' + q.member_name));
    }
    if (q.source) {
      metaLeft.appendChild(el('span', 'qi-pill', q.source));
    }
    top.appendChild(metaLeft);

    var metaRight = el('div', 'qi-meta');
    metaRight.appendChild(el('span', 'qi-rev', 'rev ' + shortRev(q.revision)));
    var ts = formatTime(q.updated_at || q.created_at);
    if (ts) {
      metaRight.appendChild(el('span', '', ts));
    }
    top.appendChild(metaRight);
    card.appendChild(top);

    card.appendChild(el('h3', 'qi-card-title', q.summary || q.question_id || 'Untitled question'));
    if (q.prompt) {
      card.appendChild(el('p', 'qi-card-text', q.prompt));
    }
    if (Array.isArray(q.prompts) && q.prompts.length > 0) {
      var promptList = el('div', 'qi-list');
      for (var i = 0; i < q.prompts.length; i += 1) {
        var pr = q.prompts[i];
        if (pr && pr.question) {
          promptList.appendChild(el('p', 'qi-card-text', String(i + 1) + '. ' + pr.question));
        }
      }
      if (promptList.childNodes.length > 0) {
        card.appendChild(promptList);
      }
    }
    if (Array.isArray(q.dependent_follow_up_ids) && q.dependent_follow_up_ids.length > 0) {
      card.appendChild(el('div', 'qi-meta', 'Unblocks follow-ups: ' + q.dependent_follow_up_ids.join(', ')));
    }

    if (status === 'unresolved') {
      var form = el('form', 'qi-form');
      var textarea = el('textarea', 'qi-textarea');
      textarea.setAttribute('aria-label', 'Answer for ' + String(q.summary || q.question_id || 'question'));
      textarea.setAttribute('placeholder', 'Enter answer to resolve and weave dependent follow-ups...');
      textarea.setAttribute('rows', '2');
      textarea.value = drafts.get(key) || '';
      var isBusy = state.submittingKey === key;
      textarea.disabled = isBusy;
      textarea.addEventListener('input', function () {
        drafts.set(key, textarea.value);
        requestIds.delete(key + '\u0000answered');
        requestIds.delete(key + '\u0000dismissed');
      });
      form.appendChild(textarea);

      var actions = el('div', 'qi-form-actions');
      var revNote = el('span', 'qi-meta', 'Guard: expected_revision=' + shortRev(q.revision));
      actions.appendChild(revNote);

      var btnRow = el('div', 'qi-btn-row');
      var dismissBtn = el('button', 'btn-ghost btn-sm', isBusy ? 'Working...' : 'Dismiss');
      dismissBtn.type = 'button';
      dismissBtn.disabled = isBusy;
      dismissBtn.addEventListener('click', function () {
        submitResolution(q, 'dismissed', textarea.value);
      });
      btnRow.appendChild(dismissBtn);

      var submitBtn = el('button', 'btn-primary btn-sm', isBusy ? 'Submitting...' : 'Submit answer');
      submitBtn.type = 'submit';
      submitBtn.disabled = isBusy;
      btnRow.appendChild(submitBtn);

      actions.appendChild(btnRow);
      form.appendChild(actions);

      form.addEventListener('submit', function (ev) {
        ev.preventDefault();
        submitResolution(q, 'answered', textarea.value);
      });
      card.appendChild(form);
    } else if (q.answer) {
      var ansText = 'Answer: ' + q.answer;
      if (q.answered_by) {
        ansText += ' (by ' + q.answered_by + ')';
      }
      card.appendChild(el('p', 'qi-card-text', ansText));
    }

    return card;
  }

  function renderQuestionsTab() {
    var items = state.questions;
    if (state.loading && items.length === 0) {
      return [el('div', 'qi-empty', 'Loading questions...')];
    }
    if (items.length === 0) {
      var msg = state.swarmFilter ? ('No matching questions for swarm ' + state.swarmFilter + '.') : 'No matching questions.';
      return [el('div', 'qi-empty', msg)];
    }
    var list = el('div', 'qi-list');
    for (var i = 0; i < items.length; i += 1) {
      list.appendChild(buildQuestionCard(items[i]));
    }
    return [list];
  }

  function buildSection(title, count, cards, emptyText) {
    var sec = el('section', 'qi-section');
    sec.appendChild(el('h3', 'qi-section-title', title + ' (' + String(count) + ')'));
    if (cards.length === 0) {
      sec.appendChild(el('div', 'qi-empty', emptyText));
      return sec;
    }
    var list = el('div', 'qi-list');
    for (var i = 0; i < cards.length; i += 1) {
      list.appendChild(cards[i]);
    }
    sec.appendChild(list);
    return sec;
  }

  function buildFollowUpCard(view) {
    var fu = (view && view.follow_up) || {};
    var status = fu.status || fu.classification || 'pending';
    var card = el('article', 'qi-card ' + cardStripeClass(status) + ' callout ' + qiCardCalloutTone(status));
    var top = el('div', 'qi-card-top');
    var meta = el('div', 'qi-meta');
    meta.appendChild(createCalloutGlyph(qiCardToneKey(status)));
    meta.appendChild(el('span', 'qi-pill ' + statusTone(status), status));
    if (fu.classification && fu.classification !== status) {
      meta.appendChild(el('span', 'qi-pill ' + statusTone(fu.classification), fu.classification));
    }
    if (view && view.swarm_id) {
      meta.appendChild(el('span', '', 'from ' + view.swarm_id));
    }
    if (fu.chained_swarm_id) {
      meta.appendChild(el('span', '', '-> ' + fu.chained_swarm_id));
    }
    top.appendChild(meta);
    card.appendChild(top);
    card.appendChild(el('h4', 'qi-card-title', fu.title || fu.follow_up_id || 'Follow-up'));
    if (fu.goal_purpose) {
      card.appendChild(el('p', 'qi-card-text', fu.goal_purpose));
    }
    if (Array.isArray(fu.depends_on_questions) && fu.depends_on_questions.length > 0) {
      card.appendChild(el('div', 'qi-meta', 'Depends on questions: ' + fu.depends_on_questions.join(', ')));
    }
    return card;
  }

  function renderContinuityTab() {
    if (state.loading && state.handoffs.length === 0 && state.waitingSwarms.length === 0 && state.immediateFollowUps.length === 0 && state.weavingFollowUps.length === 0) {
      return [el('div', 'qi-empty', 'Loading continuity chain...')];
    }
    var nodes = [];

    var waitCards = [];
    for (var i = 0; i < state.waitingSwarms.length; i += 1) {
      var ws = state.waitingSwarms[i];
      if (!ws) {
        continue;
      }
      var wStatus = ws.status || 'waiting';
      var wCard = el('article', 'qi-card ' + cardStripeClass(wStatus) + ' callout ' + qiCardCalloutTone(wStatus));
      var wTop = el('div', 'qi-card-top');
      var wMeta = el('div', 'qi-meta');
      wMeta.appendChild(createCalloutGlyph(qiCardToneKey(wStatus)));
      wMeta.appendChild(el('span', 'qi-pill ' + statusTone(wStatus), wStatus));
      wMeta.appendChild(el('strong', '', ws.swarm_id || ''));
      wTop.appendChild(wMeta);
      var wTs = formatTime(ws.updated_at);
      if (wTs) {
        wTop.appendChild(el('span', 'qi-meta', wTs));
      }
      wCard.appendChild(wTop);
      var deps = Array.isArray(ws.wait_for_swarm_ids) ? ws.wait_for_swarm_ids : [];
      var pend = Array.isArray(ws.pending_upstream_ids) ? ws.pending_upstream_ids : [];
      var detail = 'Waiting on: ' + (deps.length > 0 ? deps.join(', ') : 'none');
      if (pend.length > 0) {
        detail += ' (pending: ' + pend.join(', ') + ')';
      }
      wCard.appendChild(el('p', 'qi-card-text', detail));
      if (ws.block_reason) {
        wCard.appendChild(el('p', 'qi-card-text', 'Blocked: ' + ws.block_reason));
      }
      waitCards.push(wCard);
    }
    nodes.push(buildSection('Waiting Swarms', waitCards.length, waitCards, 'No swarms waiting on upstream dependencies.'));

    var immCards = [];
    for (var j = 0; j < state.immediateFollowUps.length; j += 1) {
      immCards.push(buildFollowUpCard(state.immediateFollowUps[j]));
    }
    nodes.push(buildSection('Immediate Follow-Ups', immCards.length, immCards, 'No immediate follow-ups queued.'));

    var weaveCards = [];
    for (var k = 0; k < state.weavingFollowUps.length; k += 1) {
      weaveCards.push(buildFollowUpCard(state.weavingFollowUps[k]));
    }
    nodes.push(buildSection('Weaving Follow-Ups', weaveCards.length, weaveCards, 'No follow-ups parked for weaving.'));

    var handoffCards = [];
    for (var h = 0; h < state.handoffs.length; h += 1) {
      var rec = state.handoffs[h];
      if (!rec) {
        continue;
      }
      var hCard = el('article', 'qi-card ' + cardStripeClass(rec.final_status) + ' callout ' + qiCardCalloutTone(rec.final_status));
      var hTop = el('div', 'qi-card-top');
      var hMeta = el('div', 'qi-meta');
      hMeta.appendChild(createCalloutGlyph(qiCardToneKey(rec.final_status)));
      hMeta.appendChild(el('span', 'qi-pill ' + statusTone(rec.final_status), rec.final_status || 'recorded'));
      hMeta.appendChild(el('span', '', rec.swarm_id || ''));
      if (rec.parent_swarm_id) {
        hMeta.appendChild(el('span', '', 'parent: ' + rec.parent_swarm_id));
      }
      hTop.appendChild(hMeta);
      var hTs = formatTime(rec.recorded_at || rec.created_at);
      if (hTs) {
        hTop.appendChild(el('span', 'qi-meta', hTs));
      }
      hCard.appendChild(hTop);
      hCard.appendChild(el('h4', 'qi-card-title', rec.title || rec.swarm_id || 'Swarm handoff'));
      var uCount = Array.isArray(rec.unresolved_questions) ? rec.unresolved_questions.length : 0;
      var fCount = Array.isArray(rec.follow_ups) ? rec.follow_ups.length : 0;
      var rCount = Array.isArray(rec.repo_receipts) ? rec.repo_receipts.length : 0;
      hCard.appendChild(el('div', 'qi-meta', 'Rev ' + String(rec.revision || 0) + ' | Open questions: ' + String(uCount) + ' | Follow-ups: ' + String(fCount) + ' | Repos: ' + String(rCount)));
      handoffCards.push(hCard);
    }
    nodes.push(buildSection('Memoria Handoffs', handoffCards.length, handoffCards, 'No Memoria handoffs recorded.'));

    return nodes;
  }

  function renderBody() {
    if (!els.body) {
      return;
    }
    if (state.error && !state.loading && state.questions.length === 0 && state.handoffs.length === 0) {
      setChildren(els.body, [el('div', 'qi-empty', 'Failed to load: ' + state.error)]);
      return;
    }
    var children = state.tab === 'continuity' ? renderContinuityTab() : renderQuestionsTab();
    setChildren(els.body, children);
  }

  function syncFilterControls() {
    if (els.statusSelect) {
      els.statusSelect.value = state.statusFilter;
    }
    if (els.includeCheck) {
      els.includeCheck.checked = Boolean(state.includeAnswered);
    }
  }

  function renderAll() {
    updateBadge();
    syncFilterControls();
    if (!state.open || !els.panel) {
      return;
    }
    updateTabs();
    renderMeshBar();
    renderBanner();
    renderBody();
  }

  function buildQuestionsURL() {
    var params = [];
    if (state.swarmFilter) {
      params.push('swarm_id=' + encodeURIComponent(state.swarmFilter));
    }
    if (state.statusFilter && VALID_STATUSES.indexOf(state.statusFilter) >= 0) {
      params.push('status=' + encodeURIComponent(state.statusFilter));
    }
    if (state.includeAnswered) {
      params.push('include_answered=true');
    }
    return '/api/inbox/questions' + (params.length > 0 ? ('?' + params.join('&')) : '');
  }

  function buildContinuityURL() {
    if (state.swarmFilter) {
      return '/api/continuity/handoffs?swarm_id=' + encodeURIComponent(state.swarmFilter);
    }
    return '/api/continuity/handoffs';
  }

  function buildMeshURL() {
    if (state.swarmFilter) {
      return '/api/mesh/saturation?swarm_id=' + encodeURIComponent(state.swarmFilter);
    }
    return '/api/mesh/saturation';
  }

  function abortController(ctrl) {
    if (ctrl && typeof ctrl.abort === 'function') {
      try {
        ctrl.abort();
      } catch (_e) {
        // Ignore already-aborted controller.
      }
    }
  }

  function fetchBadge() {
    if (state.destroyed || isHostOccluded()) {
      return Promise.resolve();
    }
    abortController(badgeController);
    badgeController = typeof root.AbortController === 'function' ? new root.AbortController() : null;
    var sig = badgeController ? badgeController.signal : undefined;
    return apiGet('/api/inbox/questions?status=unresolved&limit=' + String(BADGE_LIMIT), sig).then(function (data) {
      if (state.destroyed || !data) {
        return;
      }
      var list = Array.isArray(data.questions) ? data.questions : [];
      state.openCount = list.length;
      updateBadge();
    }).catch(function () {
      // Badge refresh is best-effort while panel is closed.
    });
  }

  function refresh() {
    if (state.destroyed || !state.open) {
      return Promise.resolve();
    }
    refreshSeq += 1;
    var seq = refreshSeq;
    abortController(refreshController);
    refreshController = typeof root.AbortController === 'function' ? new root.AbortController() : null;
    var sig = refreshController ? refreshController.signal : undefined;

    state.loading = true;
    state.error = '';
    if (els.refreshBtn) {
      els.refreshBtn.disabled = true;
    }
    renderAll();

    var qReq = apiGet(buildQuestionsURL(), sig);
    var cReq = apiGet(buildContinuityURL(), sig);
    var mReq = apiGet(buildMeshURL(), sig).catch(function (err) {
      if (isAbortError(err)) {
        throw err;
      }
      return { _meshErr: err && err.message ? err.message : 'mesh unavailable' };
    });
    var needGlobalBadge = Boolean(state.swarmFilter || (state.statusFilter !== 'unresolved' && state.statusFilter !== ''));
    var bReq = needGlobalBadge
      ? apiGet('/api/inbox/questions?status=unresolved&limit=' + String(BADGE_LIMIT), sig).catch(function () { return null; })
      : Promise.resolve(null);

    return Promise.all([qReq, cReq, mReq, bReq]).then(function (results) {
      if (state.destroyed || seq !== refreshSeq) {
        return;
      }
      var qData = results[0] || {};
      var cData = results[1] || {};
      var mData = results[2] || null;
      var bData = results[3] || null;

      state.questions = Array.isArray(qData.questions) ? qData.questions : [];
      if (bData && Array.isArray(bData.questions)) {
        state.openCount = bData.questions.length;
      } else if (!state.swarmFilter && (state.statusFilter === 'unresolved' || state.statusFilter === '')) {
        var count = 0;
        for (var i = 0; i < state.questions.length; i += 1) {
          if (state.questions[i] && state.questions[i].status === 'unresolved') {
            count += 1;
          }
        }
        state.openCount = count;
      }
      state.handoffs = Array.isArray(cData.handoffs) ? cData.handoffs : [];
      state.waitingSwarms = Array.isArray(cData.waiting_swarms) ? cData.waiting_swarms : [];
      state.immediateFollowUps = Array.isArray(cData.immediate_follow_ups) ? cData.immediate_follow_ups : [];
      state.weavingFollowUps = Array.isArray(cData.weaving_follow_ups) ? cData.weaving_follow_ups : [];
      if (mData && mData._meshErr) {
        state.mesh = null;
        state.meshError = String(mData._meshErr);
      } else {
        state.mesh = mData;
        state.meshError = '';
      }
      state.loading = false;
      state.lastUpdatedAt = Date.now();
      if (els.refreshBtn) {
        els.refreshBtn.disabled = false;
      }
      renderAll();
    }).catch(function (err) {
      if (state.destroyed || seq !== refreshSeq || isAbortError(err)) {
        return;
      }
      state.loading = false;
      state.error = err && err.message ? String(err.message) : 'Request failed';
      setBanner('is-err', state.error);
      if (els.refreshBtn) {
        els.refreshBtn.disabled = false;
      }
      renderAll();
    });
  }

  function submitResolution(q, targetStatus, rawAnswer) {
    if (state.destroyed || !q || !q.question_id) {
      return Promise.resolve();
    }
    var answerText = String(rawAnswer || '').trim();
    if (targetStatus === 'answered' && !answerText) {
      setBanner('is-warn', 'Enter an answer before submitting.');
      return Promise.resolve();
    }
    if (!q.revision) {
      setBanner('is-err', 'Missing revision guard; refresh and try again.');
      return refresh();
    }
    var key = questionKey(q);
    if (state.submittingKey) {
      return Promise.resolve();
    }
    state.submittingKey = key;
    setBanner('is-info', targetStatus === 'dismissed' ? 'Dismissing question...' : 'Submitting answer...');
    renderBody();

    var reqKey = key + '\u0000' + targetStatus;
    var payload = {
      swarm_id: q.swarm_id || '',
      question_id: q.question_id,
      expected_revision: q.revision,
      request_id: ensureRequestId(reqKey),
      status: targetStatus,
      answer: answerText,
    };
    var url = '/api/inbox/questions/' + encodeURIComponent(q.question_id) + '/answer';
    return apiPost(url, payload).then(function (res) {
      if (state.destroyed) {
        return;
      }
      state.submittingKey = '';
      drafts.delete(key);
      requestIds.delete(key + '\u0000answered');
      requestIds.delete(key + '\u0000dismissed');
      var msg = targetStatus === 'dismissed' ? 'Question dismissed.' : 'Answer recorded.';
      if (res && res.idempotent_replay) {
        msg += ' (idempotent replay)';
      }
      if (res && Array.isArray(res.woven_swarm_ids) && res.woven_swarm_ids.length > 0) {
        msg += ' Woven into: ' + res.woven_swarm_ids.join(', ') + '.';
      }
      if (res && Array.isArray(res.continuation_swarm_ids) && res.continuation_swarm_ids.length > 0) {
        msg += ' Started: ' + res.continuation_swarm_ids.join(', ') + '.';
      }
      setBanner('is-ok', msg);
      return refresh();
    }).catch(function (err) {
      if (state.destroyed) {
        return;
      }
      state.submittingKey = '';
      if (err && err.status === 409) {
        requestIds.delete(key + '\u0000answered');
        requestIds.delete(key + '\u0000dismissed');
        setBanner('is-warn', 'Revision conflict (409): this question changed or was already answered. Refreshed latest state.');
        return refresh();
      }
      setBanner('is-err', (err && err.message) ? String(err.message) : 'Failed to submit answer.');
      renderBody();
    });
  }

  function stopPolling() {
    if (pollTimer !== null) {
      root.clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function syncPolling() {
    if (state.destroyed || !state.open || isHostOccluded()) {
      stopPolling();
      return;
    }
    if (pollTimer === null) {
      pollTimer = root.setInterval(function () {
        if (state.destroyed || !state.open || isHostOccluded() || state.submittingKey) {
          return;
        }
        var active = doc.activeElement;
        if (active && els.body && typeof els.body.contains === 'function' && els.body.contains(active) && active.tagName === 'TEXTAREA') {
          return;
        }
        refresh();
      }, POLL_INTERVAL_MS);
    }
  }

  function buildPanelSkeleton(panel) {
    var head = el('div', 'qi-head');
    var titleGroup = el('div', 'qi-title-group');
    titleGroup.appendChild(el('h2', 'qi-title', 'All-Swarms Inbox & Continuity'));
    titleGroup.appendChild(el('p', 'qi-subtitle', 'Cross-swarm human questions, Memoria handoffs, and waiting dependencies'));
    head.appendChild(titleGroup);

    var headActions = el('div', 'qi-head-actions');
    var tabs = el('div', 'qi-tabs');
    tabs.setAttribute('role', 'tablist');
    tabs.setAttribute('aria-label', 'Inbox views');
    var tabQ = el('button', 'qi-tab is-active', 'Questions');
    tabQ.type = 'button';
    tabQ.setAttribute('role', 'tab');
    tabQ.setAttribute('aria-selected', 'true');
    addListener(tabQ, 'click', function () { setTab('questions'); });
    var tabC = el('button', 'qi-tab', 'Continuity');
    tabC.type = 'button';
    tabC.setAttribute('role', 'tab');
    tabC.setAttribute('aria-selected', 'false');
    addListener(tabC, 'click', function () { setTab('continuity'); });
    tabs.appendChild(tabQ);
    tabs.appendChild(tabC);
    headActions.appendChild(tabs);

    var refreshBtn = el('button', 'btn-ghost btn-sm', 'Refresh');
    refreshBtn.type = 'button';
    addListener(refreshBtn, 'click', function () { refresh(); });
    headActions.appendChild(refreshBtn);

    var closeBtn = el('button', 'btn-ghost btn-sm', 'Close');
    closeBtn.type = 'button';
    closeBtn.setAttribute('aria-label', 'Close inbox panel');
    addListener(closeBtn, 'click', function () { close(); });
    headActions.appendChild(closeBtn);
    head.appendChild(headActions);

    var meshBar = el('div', 'qi-mesh-bar');
    meshBar.setAttribute('aria-label', 'Read-only mesh capacity');

    var filters = el('div', 'qi-filters');
    var swarmInput = el('input', 'qi-input');
    swarmInput.type = 'search';
    swarmInput.setAttribute('placeholder', 'Filter swarm_id...');
    swarmInput.setAttribute('aria-label', 'Filter by swarm ID');
    swarmInput.value = state.swarmFilter;
    addListener(swarmInput, 'change', function () {
      state.swarmFilter = String(swarmInput.value || '').trim();
      refresh();
    });
    addListener(swarmInput, 'keydown', function (ev) {
      if (ev.key === 'Enter') {
        ev.preventDefault();
        state.swarmFilter = String(swarmInput.value || '').trim();
        refresh();
      }
    });
    filters.appendChild(swarmInput);

    var statusSelect = el('select', 'qi-select');
    statusSelect.setAttribute('aria-label', 'Filter by question status');
    for (var i = 0; i < VALID_STATUSES.length; i += 1) {
      var val = VALID_STATUSES[i];
      var opt = el('option', '', STATUS_LABELS[val]);
      opt.value = val;
      if (val === state.statusFilter) {
        opt.selected = true;
      }
      statusSelect.appendChild(opt);
    }
    function isExpandedStatus(status) {
      return status === 'answered' || status === 'dismissed' || status === 'superseded' || status === 'all';
    }
    addListener(statusSelect, 'change', function () {
      state.statusFilter = statusSelect.value;
      state.includeAnswered = isExpandedStatus(state.statusFilter);
      includeCheck.checked = state.includeAnswered;
      refresh();
    });
    filters.appendChild(statusSelect);

    var includeLabel = el('label', 'qi-check');
    var includeCheck = el('input', '');
    includeCheck.type = 'checkbox';
    includeCheck.checked = state.includeAnswered;
    addListener(includeCheck, 'change', function () {
      state.includeAnswered = Boolean(includeCheck.checked);
      if (state.includeAnswered && !isExpandedStatus(state.statusFilter)) {
        state.statusFilter = 'all';
        statusSelect.value = 'all';
        N.picker?.sync?.(statusSelect);
      } else if (!state.includeAnswered && isExpandedStatus(state.statusFilter)) {
        state.statusFilter = 'unresolved';
        statusSelect.value = 'unresolved';
        N.picker?.sync?.(statusSelect);
      }
      refresh();
    });
    includeLabel.appendChild(includeCheck);
    includeLabel.appendChild(el('span', '', 'Include answered'));
    filters.appendChild(includeLabel);

    var banner = el('div', 'qi-banner hidden');
    banner.setAttribute('role', 'status');
    banner.setAttribute('aria-live', 'polite');

    var body = el('div', 'qi-body');

    setChildren(panel, [head, meshBar, filters, banner, body]);
    N.picker?.scan?.(filters);

    els.tabQuestions = tabQ;
    els.tabContinuity = tabC;
    els.refreshBtn = refreshBtn;
    els.closeBtn = closeBtn;
    els.meshBar = meshBar;
    els.filtersBar = filters;
    els.swarmInput = swarmInput;
    els.statusSelect = statusSelect;
    els.includeCheck = includeCheck;
    els.includeLabel = includeLabel;
    els.banner = banner;
    els.body = body;
  }

  function setTab(nextTab) {
    if (nextTab !== 'questions' && nextTab !== 'continuity') {
      return;
    }
    state.tab = nextTab;
    renderAll();
  }

  function open() {
    if (state.destroyed || !els.panel) {
      return;
    }
    if (N.ui && typeof N.ui.closeAllPopovers === 'function') {
      N.ui.closeAllPopovers('all-swarms-inbox');
    }
    if (!state.open) {
      state.open = true;
      els.panel.classList.remove('hidden');
      if (els.toggleBtn) {
        els.toggleBtn.setAttribute('aria-expanded', 'true');
      }
    }
    syncPolling();
    refresh();
  }

  function close() {
    if (!els.panel) {
      return;
    }
    state.open = false;
    els.panel.classList.add('hidden');
    if (els.toggleBtn) {
      els.toggleBtn.setAttribute('aria-expanded', 'false');
    }
    stopPolling();
    abortController(refreshController);
    refreshController = null;
  }

  function toggle() {
    if (state.open) {
      close();
    } else {
      open();
    }
  }

  function destroy() {
    state.destroyed = true;
    stopPolling();
    abortController(refreshController);
    abortController(badgeController);
    refreshController = null;
    badgeController = null;
    for (var i = 0; i < listeners.length; i += 1) {
      var item = listeners[i];
      item.target.removeEventListener(item.eventName, item.handler, item.opts);
    }
    listeners = [];
    drafts.clear();
    requestIds.clear();
    mounted = false;
  }

  function getState() {
    return {
      open: state.open,
      tab: state.tab,
      loading: state.loading,
      error: state.error,
      openCount: state.openCount,
      swarmFilter: state.swarmFilter,
      statusFilter: state.statusFilter,
      includeAnswered: state.includeAnswered,
      questionCount: state.questions.length,
      handoffCount: state.handoffs.length,
      waitingCount: state.waitingSwarms.length,
    };
  }

  function mount() {
    if (mounted || state.destroyed) {
      return;
    }
    els.toggleBtn = doc.getElementById('btn-inbox-toggle');
    els.badge = doc.getElementById('inbox-open-badge');
    els.panel = doc.getElementById('all-swarms-inbox');
    if (typeof doc.createElement !== 'function' || !els.panel || typeof els.panel.appendChild !== 'function') {
      return;
    }
    var probe = doc.createElement('div');
    if (!probe || typeof probe.appendChild !== 'function') {
      return;
    }
    mounted = true;
    buildPanelSkeleton(els.panel);
    if (els.toggleBtn) {
      addListener(els.toggleBtn, 'click', function (ev) {
        if (ev && typeof ev.stopPropagation === 'function') {
          ev.stopPropagation();
        }
        toggle();
      });
    }
    addListener(els.panel, 'click', function (ev) {
      if (ev && typeof ev.stopPropagation === 'function') {
        ev.stopPropagation();
      }
    });
    function hasOpenModalDialog() {
      if (N.ui && typeof N.ui.hasOpenDialog === 'function' && N.ui.hasOpenDialog()) {
        return true;
      }
      if (typeof doc.querySelector === 'function' && doc.querySelector('dialog[open]')) {
        return true;
      }
      if (typeof doc.getElementById === 'function') {
        var ids = ['confirm-dialog', 'replay', 'sw-outcome', 'nectere-transcript-dialog'];
        for (var j = 0; j < ids.length; j += 1) {
          var dlg = doc.getElementById(ids[j]);
          var openAttr = dlg && typeof dlg.getAttribute === 'function' ? dlg.getAttribute('open') : null;
          if (dlg && (dlg.open || (openAttr !== null && openAttr !== undefined))) {
            return true;
          }
        }
      }
      return false;
    }
    addListener(doc, 'keydown', function (ev) {
      if (state.open && ev && ev.key === 'Escape' && !ev.ctrlKey && !ev.metaKey && !ev.altKey && !hasOpenModalDialog()) {
        close();
      }
    });
    function onVisibilityChange() {
      if (isHostOccluded()) {
        stopPolling();
      } else if (state.open) {
        syncPolling();
        refresh();
      }
    }
    addListener(doc, 'visibilitychange', onVisibilityChange);
    addListener(root, 'nectere:host-visibility', onVisibilityChange);
    addListener(root, 'pagehide', destroy);
    addListener(root, 'beforeunload', destroy);
    fetchBadge();
  }

  N.questionInbox = {
    open: open,
    close: close,
    toggle: toggle,
    refresh: refresh,
    setTab: setTab,
    destroy: destroy,
    getState: getState,
  };
  if (!N.inbox) {
    N.inbox = N.questionInbox;
  }

  if (doc.readyState === 'loading') {
    addListener(doc, 'DOMContentLoaded', mount, { once: true });
  } else {
    mount();
  }
})(window);
