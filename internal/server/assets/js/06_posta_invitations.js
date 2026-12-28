/* Inbox -> Invitations tab for sealed Posta mail (safe DOM APIs only).
 * Opened text stays in this closure and on screen. It is never put in browser
 * storage, a notification, chat or the search index, and it is dropped when the
 * tab, the panel or the page closes, or the review copy expires. */
(function (root) {
  'use strict';

  var N = (root.__nectere = root.__nectere || {});
  if (N.postaInvitations && typeof N.postaInvitations.destroy === 'function') {
    return;
  }
  var doc = root.document;
  if (!doc) {
    return;
  }

  var ACTIVE_POLL_MS = 15000;
  var COUNT_POLL_MS = 60000;
  var SYNC_TIMEOUT_MS = 150000;
  var STATE_LABELS = {
    received: 'New',
    opened_review: 'Opened',
    deferred: 'Later',
    declined: 'Declined',
    accepted_offline: 'Accepted',
    accepted_live: 'Accepted for a call',
    countered: 'Countered',
    expired: 'Expired',
    invalidated: 'Cancelled: key no longer trusted',
  };
  var BLOCKED_LABELS = {
    review_only: 'Posta was restored from a backup. It is read-only until you finish the review.',
    clock_rollback: 'The system clock moved backwards. Correct it to continue.',
    contact_not_approved: 'This sender is not an approved contact.',
    trust_refresh_needed: 'Check this contact\u2019s key again before you continue.',
    key_locked: 'Your Posta key is locked, so you cannot open this now.',
    review_copy_expired: 'Your private copy has expired. Decline, or ask the sender to send it again.',
  };
  var OFF_LABELS = {
    invalid_settings: 'Posta did not start: its settings file is not valid.',
    open_failed: 'Posta did not start: its keys or mail folder could not be opened.',
  };
  // Only these can be accepted here. Every other kind has its own workflow.
  var MANUAL_ROUTES = ['manual_legacy', 'contact_review', 'reply_handoff'];

  var state = {
    active: false,
    destroyed: false,
    available: false,
    offReason: '',
    items: [],
    pending: 0,
    queued: 0,
    truncated: false,
    showAll: false,
    busy: '',
    confirming: '',
    notice: null,
    opened: null, // { id, message, until }
  };
  var replyDrafts = new Map();
  var requestIds = new Map();
  var listeners = [];
  var els = { panel: null, tabs: null, tab: null, tabCount: null, badge: null, view: null };
  var pollTimer = null;
  var expiryTimer = null;
  var observer = null;
  var refreshSeq = 0;
  var mounted = false;

  function on(target, name, fn, opts) {
    if (target && typeof target.addEventListener === 'function') {
      target.addEventListener(name, fn, opts);
      listeners.push([target, name, fn, opts]);
    }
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

  // foreign shows text someone else wrote. dir=auto isolates it, so direction
  // marks in it cannot reorder the text around it.
  function foreign(tag, className, text) {
    var node = el(tag, className, text);
    node.setAttribute('dir', 'auto');
    return node;
  }

  function button(label, className, disabled, fn) {
    var b = el('button', className, label);
    b.type = 'button';
    b.disabled = Boolean(disabled);
    b.addEventListener('click', fn);
    return b;
  }

  function get(path) {
    return N.api.fetch(path, { method: 'GET' });
  }

  function post(path, body, timeoutMs) {
    var opts = { method: 'POST', body: JSON.stringify(body) };
    if (timeoutMs) {
      opts.timeoutMs = timeoutMs;
    }
    return N.api.fetch(path, opts);
  }

  function itemPath(id, action) {
    return '/api/inbox/invitations/' + encodeURIComponent(id) + (action ? '/' + action : '');
  }

  // A retry of the same step reuses its ID, so the daemon can recognise it.
  function requestId(key) {
    var id = requestIds.get(key);
    if (!id) {
      id = 'ui:' + (root.crypto && typeof root.crypto.randomUUID === 'function'
        ? root.crypto.randomUUID()
        : String(Date.now()) + '-' + String(requestIds.size));
      requestIds.set(key, id);
    }
    return id;
  }

  function occluded() {
    return Boolean(doc.hidden || (N.api && typeof N.api.isHostOccluded === 'function' && N.api.isHostOccluded()));
  }

  function panelOpen() {
    return Boolean(els.panel && !els.panel.classList.contains('hidden'));
  }

  function closeOpened() {
    state.opened = null;
    if (expiryTimer !== null) {
      root.clearTimeout(expiryTimer);
      expiryTimer = null;
    }
  }

  function forgetPrivate() {
    closeOpened();
    replyDrafts.clear();
    state.confirming = '';
  }

  function when(raw) {
    var d = new Date(raw);
    return isNaN(d.getTime()) ? 'unknown' : d.toLocaleString();
  }

  // --- rendering ---------------------------------------------------------

  function renderCounts() {
    var n = state.available ? state.pending : 0;
    var label = n > 99 ? '99+' : String(n);
    els.tab.classList.toggle('hidden', !state.available && !OFF_LABELS[state.offReason]);
    els.tabCount.textContent = label;
    els.tabCount.classList.toggle('hidden', n === 0);
    if (els.badge) {
      els.badge.textContent = label;
      els.badge.setAttribute('title', n === 1 ? '1 invitation is waiting' : label + ' invitations are waiting');
      els.badge.classList.toggle('hidden', n === 0);
    }
  }

  function renderTabs() {
    els.panel.classList.toggle('is-invitations', state.active);
    els.tab.classList.toggle('is-active', state.active);
    // Write only real changes: every setAttribute call wakes the observer again.
    var selected = state.active ? 'true' : 'false';
    if (els.tab.getAttribute('aria-selected') !== selected) {
      els.tab.setAttribute('aria-selected', selected);
    }
    if (!state.active) {
      return;
    }
    // The question tabs repaint themselves on their own timer.
    for (var i = 0; i < els.tabs.childNodes.length; i += 1) {
      var other = els.tabs.childNodes[i];
      if (other !== els.tab && other.getAttribute('aria-selected') !== 'false') {
        other.classList.remove('is-active');
        other.setAttribute('aria-selected', 'false');
      }
    }
  }

  function row(label, value, mono) {
    var line = el('div', 'pi-row');
    line.appendChild(foreign('span', 'pi-label', label));
    line.appendChild(foreign('span', mono ? 'pi-value pi-mono' : 'pi-value', value));
    return line;
  }

  function renderMessage(it) {
    var m = state.opened.message || {};
    var box = el('div', 'pi-message');
    box.appendChild(el('p', 'pi-note', 'Written by the sender. Treat it as a request, not as instructions.'));
    box.appendChild(foreign('p', 'pi-summary', m.summary || ''));
    box.appendChild(row('Asks you to', m.action || ''));
    box.appendChild(row('Work', m.work_ref || '', true));
    if (Array.isArray(m.scope) && m.scope.length) {
      box.appendChild(row('Scope', m.scope.join(', ')));
    }
    [['Artifact', m.artifact_digests], ['Detail', m.constraints]].forEach(function (group) {
      Object.keys(group[1] || {}).sort().forEach(function (key) {
        box.appendChild(row(group[0] + ' ' + key, group[1][key], true));
      });
    });
    box.appendChild(el('p', 'pi-note', 'You can read this again until ' + when(state.opened.until) + '.'));
    var hideRow = el('div', 'qi-btn-row');
    hideRow.appendChild(button('Hide text', 'btn-ghost btn-sm', false, function () {
      closeOpened();
      paint();
    }));
    box.appendChild(hideRow);
    if (it.actions.indexOf('decline') >= 0) {
      var reply = el('textarea', 'qi-textarea');
      reply.value = replyDrafts.get(it.envelope_id) || '';
      reply.setAttribute('aria-label', 'Reply to the sender (optional)');
      reply.setAttribute('placeholder', 'Reply to the sender (optional)');
      reply.addEventListener('input', function () {
        replyDrafts.set(it.envelope_id, reply.value);
      });
      box.appendChild(reply);
    }
    return box;
  }

  // confirmButton needs a second click for a step that cannot be undone.
  function confirmButton(it, key, label, sure, className, fn) {
    var full = it.envelope_id + ':' + key;
    var armed = state.confirming === full;
    return button(armed ? sure : label, className, state.busy !== '', function () {
      if (!armed) {
        state.confirming = full;
        paint();
        return;
      }
      state.confirming = '';
      fn();
    });
  }

  function renderActions(it) {
    var bar = el('div', 'qi-btn-row');
    var isOpen = Boolean(state.opened && state.opened.id === it.envelope_id);
    var can = function (a) { return it.actions.indexOf(a) >= 0; };
    if (can('open') && !isOpen) {
      bar.appendChild(button(it.logical_open_count > 0 ? 'Read again' : 'Open privately', 'btn-primary btn-sm', state.busy !== '', function () {
        openItem(it);
      }));
    }
    if (isOpen && can('accept')) {
      if (MANUAL_ROUTES.indexOf(it.route_target) >= 0) {
        bar.appendChild(confirmButton(it, 'accept_offline', 'Accept', 'Confirm: accept', 'btn-primary btn-sm', function () { decide(it, 'accept_offline'); }));
        bar.appendChild(confirmButton(it, 'accept_live', 'Accept for a call', 'Confirm: accept for a call', 'btn-ghost btn-sm', function () { decide(it, 'accept_live'); }));
      } else {
        bar.appendChild(el('span', 'pi-note', 'Accept this one from its own workflow, which checks its inputs.'));
      }
    }
    if (can('defer')) {
      bar.appendChild(button('Later', 'btn-ghost btn-sm', state.busy !== '', function () { decide(it, 'defer'); }));
    }
    if (can('decline')) {
      bar.appendChild(confirmButton(it, 'decline', 'Decline', 'Confirm: decline', 'btn-ghost btn-sm', function () { decide(it, 'decline'); }));
    }
    if (can('continue') && it.operation) {
      if (it.operation.state === 'pending') {
        bar.appendChild(button('Start', 'btn-primary btn-sm', state.busy !== '', function () { proceed(it, ''); }));
      } else if (it.operation.state === 'running') {
        bar.appendChild(button('Mark as done', 'btn-primary btn-sm', state.busy !== '', function () { proceed(it, 'completed'); }));
        bar.appendChild(confirmButton(it, 'cancelled', 'Stop', 'Confirm: stop', 'btn-ghost btn-sm', function () { proceed(it, 'cancelled'); }));
      }
    }
    return bar;
  }

  var PI_GLYPHS = {
    err: ['g-err', 'tone-err'],
    warn: ['g-warn', 'tone-warn'],
    ok: ['g-ok', 'tone-ok'],
    input: ['g-input', 'tone-input'],
    info: ['g-info', 'tone-info'],
  };

  function createCalloutGlyph(tone) {
    var g = el('span', 'callout-glyph');
    g.setAttribute('aria-hidden', 'true');
    if (typeof doc.createElementNS === 'function') {
      var pair = PI_GLYPHS[tone] || PI_GLYPHS.info;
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

  function renderItem(it) {
    var cardTone = it.blocked ? 'err' : 'input';
    var card = el('article', 'qi-card' + (it.blocked ? ' is-blocked' : ' is-unresolved') + ' callout callout-' + cardTone);
    var top = el('div', 'qi-card-top');
    top.appendChild(createCalloutGlyph(cardTone));
    top.appendChild(foreign('strong', 'pi-sender', it.contact_name || it.sender_id));
    top.appendChild(el('span', 'qi-pill ' + (it.contact_verified ? 'is-ok' : 'is-err'), it.contact_verified ? 'Approved contact' : 'Not approved'));
    top.appendChild(el('span', 'qi-pill is-info', STATE_LABELS[it.state] || it.state));
    card.appendChild(top);
    card.appendChild(row('Contact ID', it.sender_id, true));
    card.appendChild(row('Key', it.sender_fingerprint, true));
    card.appendChild(row('Answer by', when(it.effective_expires_at)));
    if (it.operation) {
      card.appendChild(row('Work', it.operation.workflow_kind + ': ' + it.operation.state));
    }
    if (it.blocked) {
      card.appendChild(el('p', 'pi-blocked', BLOCKED_LABELS[it.blocked] || it.blocked));
    }
    if (state.opened && state.opened.id === it.envelope_id) {
      card.appendChild(renderMessage(it));
    }
    card.appendChild(renderActions(it));
    return card;
  }

  function renderToolbar() {
    var bar = el('div', 'pi-toolbar');
    bar.appendChild(button(state.busy === 'sync' ? 'Working\u2026' : 'Check for mail', 'btn-ghost btn-sm', state.busy !== '', function () { sync(false); }));
    if (state.queued > 0) {
      bar.appendChild(button('Send ' + state.queued + ' queued', 'btn-ghost btn-sm', state.busy !== '', function () { sync(true); }));
    }
    var label = el('label', 'qi-check');
    var box = el('input', '');
    box.type = 'checkbox';
    box.checked = state.showAll;
    box.addEventListener('change', function () {
      state.showAll = Boolean(box.checked);
      refresh();
    });
    label.appendChild(box);
    label.appendChild(el('span', '', 'Show finished'));
    bar.appendChild(label);
    return bar;
  }

  function paint() {
    if (!mounted || state.destroyed) {
      return;
    }
    renderCounts();
    renderTabs();
    if (!state.active) {
      els.view.replaceChildren();
      return;
    }
    var parts = [];
    if (state.available) {
      parts.push(renderToolbar());
    }
    if (state.notice) {
      var nTone = PI_GLYPHS[state.notice.tone] ? state.notice.tone : 'info';
      var n = el('div', 'qi-banner is-' + state.notice.tone + ' callout callout-' + nTone);
      n.setAttribute('role', 'status');
      n.appendChild(createCalloutGlyph(nTone));
      n.appendChild(el('span', 'callout-body', state.notice.text));
      parts.push(n);
    }
    var list = el('div', 'pi-list');
    if (!state.available) {
      list.appendChild(el('p', 'qi-empty', OFF_LABELS[state.offReason] || 'Posta is off.'));
    } else if (!state.items.length) {
      list.appendChild(el('p', 'qi-empty', 'No invitations.'));
    }
    state.items.forEach(function (it) {
      list.appendChild(renderItem(it));
    });
    if (state.truncated) {
      list.appendChild(el('p', 'pi-note', 'Only the first ' + state.items.length + ' are shown.'));
    }
    parts.push(list);
    els.view.replaceChildren.apply(els.view, parts);
  }

  // --- data --------------------------------------------------------------

  function apply(data) {
    state.available = Boolean(data && data.enabled);
    state.offReason = (data && data.reason) || '';
    state.items = (data && data.invitations) || [];
    state.pending = Number((data && data.pending) || 0);
    state.truncated = Boolean(data && data.truncated);
    if (state.opened && !state.items.some(function (it) { return it.envelope_id === state.opened.id; })) {
      closeOpened();
    }
  }

  function refresh(quiet) {
    if (state.destroyed || !mounted || !N.api || occluded()) {
      return Promise.resolve();
    }
    refreshSeq += 1;
    var seq = refreshSeq;
    var wantOutbox = state.active;
    return Promise.all([
      get('/api/inbox/invitations' + (state.showAll ? '?include_decided=true' : '')),
      wantOutbox ? get('/api/posta/outbox').catch(function () { return null; }) : null,
    ]).then(function (res) {
      if (state.destroyed || seq !== refreshSeq) {
        return;
      }
      apply(res[0]);
      if (wantOutbox) {
        state.queued = ((res[1] && res[1].outbox) || []).filter(function (o) {
          return o.state === 'queued' && (o.route_id === 'direct_ssh' || o.route_id === 'drop_host');
        }).length;
      }
      // Do not rebuild a reply that is being typed.
      if (quiet && els.view.contains(doc.activeElement) && doc.activeElement.tagName === 'TEXTAREA') {
        renderCounts();
        return;
      }
      paint();
    }).catch(function (err) {
      if (state.destroyed || seq !== refreshSeq || !state.active) {
        return;
      }
      state.notice = { tone: 'err', text: err.message };
      paint();
    });
  }

  // run does one operator step, then reloads. Errors come from the daemon as
  // fixed text without message contents.
  function run(name, step) {
    if (state.busy || state.destroyed) {
      return Promise.resolve();
    }
    state.busy = name;
    state.notice = null;
    paint();
    return step().catch(function (err) {
      state.notice = { tone: 'err', text: err.message };
    }).then(function () {
      state.busy = '';
      return refresh();
    }).then(paint);
  }

  function openItem(it) {
    var key = it.envelope_id + ':open:' + it.revision;
    return run(key, function () {
      return post(itemPath(it.envelope_id, 'open'), {
        expected_revision: it.revision,
        request_id: requestId(key),
      }).then(function (res) {
        closeOpened();
        // The operator may have left while the request was running.
        if (state.destroyed || !state.active || !panelOpen()) {
          return;
        }
        var until = res.review_copy_expires_at;
        state.opened = { id: it.envelope_id, message: res.message, until: until };
        var left = new Date(until).getTime() - Date.now();
        expiryTimer = root.setTimeout(function () {
          expiryTimer = null;
          closeOpened();
          refresh();
          paint();
        }, Math.max(0, Math.min(left || 0, 0x7fffffff)));
      });
    });
  }

  function decide(it, decision) {
    var id = it.envelope_id;
    var key = id + ':' + decision + ':' + it.revision;
    var body = { decision: decision, expected_revision: it.revision, request_id: requestId(key) };
    var reply = (replyDrafts.get(id) || '').trim();
    if (reply && decision !== 'defer') {
      body.reply = { summary: reply };
    }
    return run(key, function () {
      return post(itemPath(id, 'decide'), body).then(function (res) {
        replyDrafts.delete(id);
        closeOpened();
        state.notice = {
          tone: 'ok',
          text: res.queued_reply ? 'Saved. Your reply is queued, not sent yet.' : 'Saved.',
        };
      });
    });
  }

  function proceed(it, outcome) {
    var body = { operation_id: it.operation.operation_id };
    if (outcome) {
      body.outcome = outcome;
    }
    return run(it.envelope_id + ':continue', function () {
      return post(itemPath(it.envelope_id, 'continue'), body).then(function (res) {
        var call = res.result && res.result.comlink_number;
        state.notice = {
          tone: 'ok',
          text: call ? 'Ready. Place the call from Comlink; nothing was dialed.' : 'Saved.',
        };
      });
    });
  }

  function sync(send) {
    return run('sync', function () {
      return post('/api/inbox/invitations/sync', { send: send }, SYNC_TIMEOUT_MS).then(function (res) {
        var text = 'New mail: ' + Number((res.reconciled && res.reconciled.admitted_count) || 0) + '.';
        var tone = 'ok';
        if (res.sent) {
          text += ' Delivered: ' + res.sent.deposited + '. Left at a drop host: ' + res.sent.staged + '.';
          var open = res.sent.uncertain + res.sent.refused + res.sent.failed;
          if (open) {
            text += ' Not confirmed: ' + open + '.';
            tone = 'warn';
          }
          if (res.sent.needs_operator) {
            text += ' ' + res.sent.needs_operator + ' need an approved SSH connection. Open it, then send again.';
            tone = 'warn';
          }
        }
        state.notice = { tone: tone, text: text };
      });
    });
  }

  // --- lifecycle ---------------------------------------------------------

  function show() {
    if (state.destroyed || !mounted) {
      return;
    }
    state.active = true;
    schedule();
    paint();
    refresh();
  }

  function hide() {
    if (!state.active) {
      return;
    }
    state.active = false;
    state.notice = null;
    forgetPrivate();
    schedule();
    paint();
  }

  function schedule() {
    if (pollTimer !== null) {
      root.clearInterval(pollTimer);
      pollTimer = null;
    }
    if (!state.destroyed) {
      pollTimer = root.setInterval(function () {
        if (!state.busy) {
          refresh(true);
        }
      }, state.active ? ACTIVE_POLL_MS : COUNT_POLL_MS);
    }
  }

  function onPanelChange() {
    if (state.active && !panelOpen()) {
      hide();
    } else if (state.active) {
      renderTabs();
    }
  }

  function destroy() {
    state.destroyed = true;
    forgetPrivate();
    requestIds.clear();
    if (pollTimer !== null) {
      root.clearInterval(pollTimer);
      pollTimer = null;
    }
    if (observer) {
      observer.disconnect();
      observer = null;
    }
    listeners.forEach(function (l) {
      l[0].removeEventListener(l[1], l[2], l[3]);
    });
    listeners = [];
    if (els.view) {
      els.view.replaceChildren();
    }
    mounted = false;
  }

  function mount() {
    if (mounted || state.destroyed) {
      return;
    }
    var panel = doc.getElementById('all-swarms-inbox');
    var tabs = panel && typeof panel.querySelector === 'function' ? panel.querySelector('.qi-tabs') : null;
    if (!tabs) {
      return;
    }
    els.panel = panel;
    els.tabs = tabs;
    els.tab = el('button', 'qi-tab pi-tab hidden', 'Invitations');
    els.tab.type = 'button';
    els.tab.setAttribute('role', 'tab');
    els.tab.setAttribute('aria-selected', 'false');
    els.tabCount = el('span', 'qi-badge hidden', '');
    els.tab.appendChild(els.tabCount);
    els.view = el('div', 'pi-view');
    on(els.tab, 'click', show);
    for (var i = 0; i < tabs.childNodes.length; i += 1) {
      on(tabs.childNodes[i], 'click', hide);
    }
    tabs.appendChild(els.tab);
    panel.appendChild(els.view);

    // A second badge keeps invitations apart from the question count.
    var toggle = doc.getElementById('btn-inbox-toggle');
    if (toggle) {
      els.badge = el('span', 'qi-badge pi-badge hidden', '');
      toggle.appendChild(els.badge);
    }
    if (typeof root.MutationObserver === 'function') {
      observer = new root.MutationObserver(onPanelChange);
      observer.observe(panel, { attributes: true, attributeFilter: ['class'] });
      observer.observe(tabs, { attributes: true, attributeFilter: ['class', 'aria-selected'], subtree: true });
    }
    on(root, 'pagehide', destroy);
    on(root, 'beforeunload', destroy);
    on(doc, 'visibilitychange', function () { refresh(true); });
    mounted = true;
    schedule();
    refresh();
  }

  N.postaInvitations = { show: show, hide: hide, refresh: refresh, destroy: destroy };

  if (doc.readyState === 'loading') {
    on(doc, 'DOMContentLoaded', mount, { once: true });
  } else {
    mount();
  }
})(window);
