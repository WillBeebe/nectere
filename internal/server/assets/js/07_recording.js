(function (root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  const audio = N.listenAudio;
  const adaID = 'ada-agents';
  let els = Object.create(null);
  let uiCache = Object.create(null);
  const el = name => els[name] || (els[name] = document.getElementById('tape-' + name));
  const isSpeech = f => f && !f.op.startsWith('recording_');
  const empty = new Uint16Array(0);
  const tokens = f => f?.tokens || empty;
  const isLittleEndian = new Uint8Array(new Uint16Array([1]).buffer)[0] === 1;
  const utf8Decoder = typeof TextDecoder === 'function' ? new TextDecoder('utf-8') : null;
  const timeFmt = typeof Intl !== 'undefined' && typeof Intl.DateTimeFormat === 'function'
    ? new Intl.DateTimeFormat(undefined, { hour: 'numeric', minute: '2-digit', second: '2-digit' })
    : null;
  const isOccluded = () => Boolean(document.hidden || N.api?.isHostOccluded?.());

  function makeController() {
    if (typeof AbortController === 'function') return new AbortController();
    const listeners = [];
    const signal = {
      aborted: false,
      addEventListener(type, fn) { if (type === 'abort' && typeof fn === 'function') listeners.push(fn); },
      removeEventListener(type, fn) {
        const i = listeners.indexOf(fn);
        if (i >= 0) listeners.splice(i, 1);
      },
    };
    return {
      signal,
      abort() {
        if (signal.aborted) return;
        signal.aborted = true;
        for (const fn of listeners.slice()) fn();
      },
    };
  }

  function formatRowTime(ms) {
    if (!Number.isFinite(ms)) return '';
    if (timeFmt) {
      try { return timeFmt.format(ms); } catch (_) {}
    }
    return new Date(ms).toLocaleTimeString();
  }

  function decodeNFRM(buffer) {
    if (!(buffer instanceof ArrayBuffer) || buffer.byteLength < 8) {
      throw new Error('Invalid binary recording response.');
    }
    const bytes = new Uint8Array(buffer);
    if (bytes[0] !== 0x4e || bytes[1] !== 0x46 || bytes[2] !== 0x52 || bytes[3] !== 0x4d) {
      throw new Error('Invalid binary recording header.');
    }
    const view = new DataView(buffer);
    const metaLen = view.getUint32(4, true);
    if (8 + metaLen > buffer.byteLength) {
      throw new Error('Truncated binary recording metadata.');
    }
    const metaBytes = new Uint8Array(buffer, 8, metaLen);
    const metaJson = utf8Decoder
      ? utf8Decoder.decode(metaBytes)
      : String.fromCharCode.apply(null, metaBytes);
    const meta = JSON.parse(metaJson);
    let off = 8 + metaLen;
    const list = meta.frames || [];
    for (let i = 0; i < list.length; i++) {
      const f = list[i];
      const tc = f.token_count | 0;
      const byteLen = tc * 2;
      if (tc < 0 || off + byteLen > buffer.byteLength) {
        throw new Error('Truncated binary recording tokens.');
      }
      if (tc === 0) {
        f.tokens = empty;
      } else if (isLittleEndian) {
        // buffer.slice produces a fresh 0-aligned ArrayBuffer even when off is odd.
        f.tokens = new Uint16Array(buffer.slice(off, off + byteLen));
      } else {
        const arr = new Uint16Array(tc);
        for (let j = 0; j < tc; j++) arr[j] = view.getUint16(off + j * 2, true);
        f.tokens = arr;
      }
      off += byteLen;
    }
    return meta;
  }

  function request(id, action, key, after, policy, signal) {
    const opts = {
      method: 'POST', cache: 'no-store', redirect: 'error',
      body: JSON.stringify({ action, key, after, policy }),
    };
    if (signal) opts.signal = signal;
    return N.api.fetch('/api/playback/recordings/' + encodeURIComponent(id), opts);
  }

  async function requestRead(id, key, after, opts = {}) {
    const url = '/api/playback/recordings/' + encodeURIComponent(id);
    const useBin = opts.binary !== false && typeof N.api.fetchBinary === 'function';
    const payload = { action: 'read', key, after };
    if (useBin) {
      payload.format = 'bin';
      payload.lite = opts.lite !== false;
      if (opts.waitMs > 0) payload.wait_ms = opts.waitMs;
    } else if (opts.lite === false) {
      payload.lite = false;
    }
    if (opts.limit != null) payload.limit = opts.limit;
    const reqOpts = {
      method: 'POST', cache: 'no-store', redirect: 'error',
      body: JSON.stringify(payload),
    };
    if (opts.signal) reqOpts.signal = opts.signal;
    if (useBin && opts.waitMs > 0) reqOpts.timeoutMs = opts.waitMs + 15000;
    if (useBin) {
      const res = await N.api.fetchBinary(url, reqOpts);
      if (res && res.buffer instanceof ArrayBuffer) return decodeNFRM(res.buffer);
      if (res && res.data) return res.data;
      return res;
    }
    return N.api.fetch(url, reqOpts);
  }

  // Only the standalone loopback dashboard can unwrap a recording. No
  // preference, URL or browser storage is used to persist the owner's key.
  function available() {
    return root.top === root && !root.sidecar?.isHosted &&
      ['127.0.0.1', 'localhost', '[::1]'].includes(root.location?.hostname);
  }

  let sid, key, epoch = 0, checkID, nextCheck = 0, status, scopes, policy;
  const calls = new Map(), callFor = new WeakMap();
  const BODY_CACHE_MAX = 32;
  const bodyCache = new Map();
  let session = 0, sources = [], hostError = false;
  let clock, audible, base = 0, startMs = Infinity, endMs = 0, cursor = 0, pending = [], head = 0;
  let frames = [], rows = [], rowsTimeMonotonic = true, rowsByTime = null;
  let current = -1, offset = 0, playing = false, live = false;
  let pollBusy = false, actionBusy = false, pollErrors = 0, pollBackoffMs = 0;
  let lastPollHadFrames = false, lastPollFastEmpty = false;
  let pollCtrl = null, actionCtrl = null, bodyCtrl = null;
  let animation = null, timer = null, pace = 1, ending = false;
  let segmentStart = 0, nextRow = 0, waiting = false;
  let adaBtn, recordLiveBtn, eventsObserver = null;

  const VIRTUAL_THRESHOLD = 48;
  const MAX_VIRTUAL_WINDOW = 48;
  let tapeRowH = 42, tapeRowHMeasured = false, tapeViewportH = 0, tapeScrollTop = 0;
  let renderedStart = 0, renderedEnd = 0, renderedLen = 0, renderedVirtual = false;
  let topSpacer = null, botSpacer = null, botSpacerAttached = false;
  const mountedButtons = new Map();
  const buttonPool = [];

  let prevClockText, prevPosVal, prevPosMax;
  let prevSeekMax, prevSeekVal, prevSeekDis, prevCountText, prevSymKey;

  const spoken = () => audio.mode?.() === 'spoken';
  const timed = () => sid === adaID && !spoken() && el('timing').value === 'recorded';
  const phrase = f => f && isSpeech(f) ? N.handoffs.frame(f, frames, el('read-text').checked === true,
    el('mix').value === 'conversation') : '';
  const selected = () => rows[current]?.frame;

  function setText(name, val) {
    const v = val == null ? '' : String(val);
    if (uiCache['t:' + name] === v) return;
    uiCache['t:' + name] = v;
    el(name).textContent = v;
  }
  function show(name, visible) {
    const b = !!visible;
    if (uiCache['h:' + name] === b) return;
    uiCache['h:' + name] = b;
    el(name).hidden = !b;
  }
  function setDisabled(name, dis) {
    const b = !!dis;
    if (uiCache['d:' + name] === b) return;
    uiCache['d:' + name] = b;
    el(name).disabled = b;
  }
  function setAttr(name, attr, val) {
    const k = 'a:' + name + ':' + attr, v = String(val);
    if (uiCache[k] === v) return;
    uiCache[k] = v;
    el(name).setAttribute(attr, v);
  }
  const notice = msg => { setText('warning', msg); };

  function badge(id, st) {
    if (id === adaID) {
      const button = adaBtn || (adaBtn = document.getElementById('listen-ada'));
      if (!button) return;
      const activeStr = String(!!st?.active);
      if (button.dataset.active !== activeStr) button.dataset.active = activeStr;
      const title = st?.active ? 'Recording Ada agents. Open private playback' : 'Listen to or replay private Ada agent exchanges';
      if (button.title !== title) button.title = title;
      const aria = st?.active ? 'Ada agents recording' : 'Ada agents';
      if (uiCache.adaAria !== aria) {
        uiCache.adaAria = aria;
        button.setAttribute('aria-label', aria);
      }
      return;
    }
    if (id !== checkID) return;
    const b = recordLiveBtn || (recordLiveBtn = document.getElementById('record-live'));
    if (b) {
      const hide = !st?.active;
      if (b.hidden !== hide) b.hidden = hide;
    }
  }
  function observe(id) {
    if (!available() || sid || isOccluded()) return;
    if (checkID === id && Date.now() < nextCheck) return;
    if (id !== checkID) {
      checkID = id;
      badge(id);
    }
    nextCheck = Date.now() + 60000;
    const version = epoch;
    for (const target of [adaID, id]) {
      if (target) request(target, 'status').then(r => {
        if (!sid && epoch === version && !isOccluded()) badge(target, r.status);
      }).catch(() => {});
    }
  }
  function update() {
    const allowed = !!scopes, unlocked = !!key;
    const active = !!status?.active, exists = !!status?.exists;
    setText('status', !status ? 'Checking local policy…' : active ? '● Recording Fari'
      : status.full ? 'Recording full' : status.failed ? 'Incomplete recording' : exists ? 'Recording stopped'
      : allowed ? 'Ready to record' : 'Recording is off');
    setText('scope', status ? (allowed ? 'Local policy allows ' + scopes + '.' : 'Capture is disabled.')
      + (exists ? ' ' + status.count + ' records.' : '') : '');
    show('setup', !!status && !allowed && !active);
    show('key', !!status && (allowed || exists) && !unlocked);
    show('record', allowed && unlocked && !active && !hostError && !status?.failed && !status?.full);
    setText('sources', hostError ? 'Check the private ada-agents.hosts.json file before recording.'
      : sources.map(s => s.label + (active ? s.ready ? ' connected' : ' connecting…' : ' configured')).join(' · '));
    const offlineStr = String(hostError || (active && sources.some(s => !s.ready)));
    if (uiCache.sourcesOffline !== offlineStr) {
      uiCache.sourcesOffline = offlineStr;
      el('sources').dataset.offline = offlineStr;
    }
    setText('record', exists ? 'Resume recording & listen' : 'Record & listen');
    show('stop', active);
    show('lock', unlocked);
    show('delete', exists && unlocked && !active);
    show('player', exists && unlocked);
    show('filters', sid === adaID);
    show('timeline', timed() && rows.length > 0);
    setDisabled('timing', spoken());
    const timingTitle = spoken() ? 'Spoken handoffs play continuously.' : '';
    if (uiCache.timingTitle !== timingTitle) {
      uiCache.timingTitle = timingTitle;
      el('timing').title = timingTitle;
    }
    setDisabled('speed', timed() && live);
    N.picker?.sync?.(el('timing'));
    N.picker?.sync?.(el('speed'));
    show('live', active || live);
    setDisabled('record', actionBusy);
    setDisabled('key', actionBusy);
    setDisabled('delete', actionBusy);
    setDisabled('refresh', actionBusy);
    setText('play', playing ? 'Pause' : ending ? 'Replay' : 'Play');
    setDisabled('play', !rows.length);
    setAttr('live', 'aria-pressed', String(live));
    setText('live', live ? 'Live' : 'Listen live');
    setDisabled('prev', current <= 0);
    setDisabled('next', current >= rows.length - 1);
    setDisabled('verify', actionBusy || !frames.length);
  }

  function snapshot(data) {
    status = data.status;
    if (data.sources) sources = data.sources;
    badge(sid, status);
  }
  const time = ms => {
    const s = Math.floor(Math.max(0, ms)/100);
    return Math.floor(s/600) + ':' + String(Math.floor(s/10)%60).padStart(2,'0') + '.' + s%10;
  };
  // Same call can be observed from the public stream and inside a gateway.
  // Number them separately without exposing an ID in the DOM.
  function indexCall(f, dirtyCalls, newOptions) {
    if (f.op === 'recording_start') session++;
    if (!f.call || (f.op !== 'ada_agent' && f.op !== 'ada_stream')) return;
    const id = session + '\0' + f.op + '\0' + (f.origin || '') + '\0' + f.call;
    let c = calls.get(id);
    if (!c) {
      const option = document.createElement('option');
      option.value = String(calls.size + 1);
      if (newOptions) newOptions.push(option);
      else el('call').append(option);
      const source = f.op === 'ada_stream' ? 'Client stream' : f.origin || 'Local gateway';
      c = { option, label: 'Call ' + option.value + ' · ' + source, start: f.at, worker: undefined, complete: false, endAt: f.at, text: '' };
      calls.set(id, c);
    }
    if (f.kind === 'refer' && f.agent_swarm) c.worker = adaNames[f.from];
    if (f.kind === 'refer' && f.to === 'ada') c.complete = true;
    c.endAt = f.at;
    if (dirtyCalls) {
      dirtyCalls.add(c);
    } else {
      flushCallOption(c);
    }
    callFor.set(f, c);
  }
  function flushCallOption(c) {
    const dur = c.complete ? ' · Reply in ' + time(c.endAt - c.start) : ' · No final reply';
    const nextText = c.label + (c.worker ? ' · ' + c.worker : '') + dur;
    if (c.text !== nextText) {
      c.text = nextText;
      c.option.textContent = nextText;
    }
  }
  function visible(f) {
    const number = el('call').value;
    if (sid === adaID && number && callFor.get(f)?.option.value !== number) return false;
    if (!isSpeech(f)) return el('states').checked;
    if (f.op !== 'ada_agent' || el('mix').value !== 'conversation') return true;
    // Only the worker's verified reply, never its model and relay copies.
    if (f.agent_swarm && f.to === 'gateway' && f.kind === 'refer') return true;
    return f.from === 'ada' && ['part','end','cancel'].includes(f.kind);
  }
  const adaNames = {ada:'Ada', gateway:'Gateway', reader:'Reader', calculator:'Calculator'};
  const adaActions = {teach:'Open', part:'Request part', end:'Request complete', say:'Request',
    which:'Inference request', clarify:'Inference answer', refer:'Reply'};
  function describe(f) {
    if (!isSpeech(f)) return f.op === 'recording_start' ? 'Policy · ' + f.build
      : f.op === 'recording_state' ? 'State checkpoint' : 'Recording stopped · ' + f.kind;
    if (f.op === 'ada_agent' || f.op === 'ada_stream') {
      const action = f.kind === 'echo' ? (tokens(f).length ? 'Worker receipt' : 'Ready') : adaActions[f.kind] || 'Exchange';
      return (adaNames[f.from] || 'Agent') + ' → ' + (adaNames[f.to] || 'Agent') + ' · ' + action;
    }
    return (f.from || 'Nectere') + ' → ' + (f.to || 'controller') + ' · '
      + (f.op === 'nex_fari' ? 'Private ' + f.kind : f.op.replace(/_/g, ' ')) + (f.kind === 'sent' ? ' · sent' : '');
  }

  function buildRowButton(row) {
    const f = row.frame;
    if (!f._timeStr) f._timeStr = formatRowTime(f.at);
    let button = buttonPool.pop();
    if (!button) {
      button = document.createElement('button');
      button.type = 'button';
      button.className = 'tape-event';
      const stamp = document.createElement('span');
      const caption = document.createElement('span');
      const count = document.createElement('span');
      button.append(stamp, caption, count);
      button._parts = { stamp, caption, count, callLabel: null, textNode: null };
    }
    const parts = button._parts;
    button.dataset.index = row.index;
    if (row.callStart) button.dataset.callStart = '';
    else if (button.dataset.callStart !== undefined) delete button.dataset.callStart;
    if (row.index === current) button.setAttribute('aria-current', 'true');
    else button.removeAttribute('aria-current');
    if (parts.stamp.textContent !== f._timeStr) parts.stamp.textContent = f._timeStr;
    // Number each call locally. Keep its actual ID behind Reveal.
    const call = callFor.get(f);
    const desc = describe(f);
    if (call) {
      if (!parts.callLabel) {
        const label = document.createElement('small');
        label.className = 'tape-call';
        parts.callLabel = label;
      }
      if (parts.callLabel.textContent !== call.label) parts.callLabel.textContent = call.label;
      parts.caption.replaceChildren(parts.callLabel, desc);
    } else {
      parts.caption.textContent = desc;
    }
    const tlen = tokens(f).length;
    const countStr = tlen ? tlen + ' tokens' : '#' + f.sequence;
    if (parts.count.textContent !== countStr) parts.count.textContent = countStr;
    return button;
  }

  function getSpacer(isTop) {
    let sp = isTop ? topSpacer : botSpacer;
    if (!sp) {
      sp = document.createElement('div');
      sp.className = 'tape-spacer';
      sp.setAttribute('aria-hidden', 'true');
      if (isTop) topSpacer = sp;
      else botSpacer = sp;
    }
    return sp;
  }

  function renderWindow(force = false) {
    const box = el('events');
    if (!rows.length) {
      mountedButtons.clear();
      renderedStart = renderedEnd = renderedLen = 0;
      renderedVirtual = false;
      botSpacerAttached = false;
      box.replaceChildren();
      return;
    }
    if (rows.length <= VIRTUAL_THRESHOLD) {
      const nodes = [];
      mountedButtons.clear();
      for (let i = 0; i < rows.length; i++) {
        const btn = buildRowButton(rows[i]);
        mountedButtons.set(i, btn);
        nodes.push(btn);
      }
      renderedStart = 0;
      renderedEnd = rows.length;
      renderedLen = rows.length;
      renderedVirtual = false;
      botSpacerAttached = false;
      box.replaceChildren(...nodes);
      return;
    }
    const vh = tapeViewportH || (box.clientHeight > 0 ? (tapeViewportH = box.clientHeight) : 260);
    const scrollTop = tapeScrollTop;
    const visStart = Math.max(0, Math.floor(scrollTop / tapeRowH));
    const visCount = Math.max(1, Math.min(32, Math.ceil(vh / tapeRowH)));
    const visEnd = Math.min(rows.length, visStart + visCount);
    if (!force && renderedVirtual && visStart >= renderedStart && visEnd <= renderedEnd) {
      if (renderedLen !== rows.length) {
        renderedLen = rows.length;
        const botH = (rows.length - renderedEnd) * tapeRowH;
        if (botH > 0) {
          const sp = getSpacer(false);
          if (sp.style) sp.style.height = botH + 'px';
          if (!botSpacerAttached) { box.append(sp); botSpacerAttached = true; }
        }
      }
      return;
    }
    const overscan = Math.min(10, Math.floor((MAX_VIRTUAL_WINDOW - visCount) / 2));
    let start = Math.max(0, visStart - overscan);
    let end = Math.min(rows.length, visEnd + overscan);
    if (end - start > MAX_VIRTUAL_WINDOW) end = start + MAX_VIRTUAL_WINDOW;
    if (end === rows.length) start = Math.max(0, end - Math.min(MAX_VIRTUAL_WINDOW, visCount + overscan * 2));

    const prevMounted = new Map(mountedButtons);
    mountedButtons.clear();
    if (force) {
      for (const btn of prevMounted.values()) {
        if (buttonPool.length < MAX_VIRTUAL_WINDOW && btn._parts) buttonPool.push(btn);
      }
      prevMounted.clear();
    } else {
      for (const [idx, btn] of prevMounted) {
        if (idx < start || idx >= end) {
          if (buttonPool.length < MAX_VIRTUAL_WINDOW && btn._parts) buttonPool.push(btn);
          prevMounted.delete(idx);
        }
      }
    }

    const nodes = [];
    const topH = start * tapeRowH;
    if (topH > 0) {
      const sp = getSpacer(true);
      if (sp.style) sp.style.height = topH + 'px';
      nodes.push(sp);
    }
    let firstBtn = null;
    for (let i = start; i < end; i++) {
      let btn = prevMounted.get(i);
      if (btn) {
        prevMounted.delete(i);
        if (i === current) btn.setAttribute('aria-current', 'true');
        else btn.removeAttribute('aria-current');
      } else {
        btn = buildRowButton(rows[i]);
      }
      if (!firstBtn) firstBtn = btn;
      mountedButtons.set(i, btn);
      nodes.push(btn);
    }
    for (const btn of prevMounted.values()) {
      if (buttonPool.length < MAX_VIRTUAL_WINDOW && btn._parts) buttonPool.push(btn);
    }
    const botH = (rows.length - end) * tapeRowH;
    if (botH > 0) {
      const sp = getSpacer(false);
      if (sp.style) sp.style.height = botH + 'px';
      nodes.push(sp);
      botSpacerAttached = true;
    } else {
      botSpacerAttached = false;
    }
    renderedStart = start;
    renderedEnd = end;
    renderedLen = rows.length;
    renderedVirtual = true;
    box.replaceChildren(...nodes);
  }

  function ensureRowVisible(index) {
    const box = el('events');
    if (!box || index < 0 || index >= rows.length) return;
    const vh = tapeViewportH || (box.clientHeight > 0 ? (tapeViewportH = box.clientHeight) : (rows.length > VIRTUAL_THRESHOLD ? 260 : 0));
    if (!vh) return;
    const top = index * tapeRowH;
    const bottom = top + tapeRowH;
    const curTop = tapeScrollTop;
    if (top < curTop) {
      tapeScrollTop = top;
      box.scrollTop = top;
      if (rows.length > VIRTUAL_THRESHOLD) renderWindow(false);
    } else if (bottom > curTop + vh) {
      const nextTop = Math.max(0, bottom - vh);
      tapeScrollTop = nextTop;
      box.scrollTop = nextTop;
      if (rows.length > VIRTUAL_THRESHOLD) renderWindow(false);
    }
  }

  function draw(list) {
    const before = rows.length;
    for (const f of list) {
      if (!visible(f)) continue;
      const prevFrame = rows.length ? rows[rows.length - 1].frame : null;
      if (prevFrame && f.at < prevFrame.at) rowsTimeMonotonic = false;
      rowsByTime = null;
      const call = callFor.get(f);
      const callStart = Boolean(call && call !== callFor.get(prevFrame));
      rows.push({ frame: f, index: rows.length, callStart });
      measure(f);
    }
    if (rows.length === before) return;
    if (rows.length <= VIRTUAL_THRESHOLD && !renderedVirtual) {
      const nodes = [];
      for (let i = before; i < rows.length; i++) {
        const btn = buildRowButton(rows[i]);
        mountedButtons.set(i, btn);
        nodes.push(btn);
      }
      renderedStart = 0;
      renderedEnd = rows.length;
      renderedLen = rows.length;
      el('events').append(...nodes);
    } else {
      renderWindow(!renderedVirtual);
    }
  }

  function cacheBody(f, full) {
    if (!f || !full) return;
    f.payload = full.payload;
    f.config = full.config;
    f.state = full.state;
    if (full.reply_to && !f.reply_to) f.reply_to = full.reply_to;
    f.bodyLoaded = true;
    bodyCache.delete(f.sequence);
    bodyCache.set(f.sequence, f);
    while (bodyCache.size > BODY_CACHE_MAX) {
      const oldestSeq = bodyCache.keys().next().value;
      const oldF = bodyCache.get(oldestSeq);
      bodyCache.delete(oldestSeq);
      if (oldF && oldF !== f && oldF.has_body) {
        delete oldF.payload;
        delete oldF.config;
        delete oldF.state;
        oldF.bodyLoaded = false;
      }
    }
  }

  async function fetchFrameBody(f, version, signal) {
    if (!f || !f.has_body || f.bodyLoaded) return f;
    const cached = bodyCache.get(f.sequence);
    if (cached === f && f.bodyLoaded) {
      bodyCache.delete(f.sequence);
      bodyCache.set(f.sequence, f);
      return f;
    }
    const page = await requestRead(sid, key, f.sequence - 1, { limit: 1, lite: false, binary: false, signal });
    if (version !== epoch || signal?.aborted) return null;
    const full = page?.frames?.[0];
    if (full && full.sequence === f.sequence) {
      cacheBody(f, full);
    } else {
      f.bodyLoaded = true;
    }
    return f;
  }

  function inspect() {
    const f = selected(), open = el('content').open;
    if (open && f && f.has_body && !f.bodyLoaded && key && sid && !isOccluded()) {
      bodyCtrl?.abort();
      bodyCtrl = makeController();
      const version = epoch, sig = bodyCtrl.signal;
      fetchFrameBody(f, version, sig).then(loaded => {
        if (!loaded || version !== epoch || sig.aborted || selected() !== f || !el('content').open) return;
        inspect();
      }).catch(e => {
        if (version !== epoch || e?.name === 'AbortError' || sig.aborted) return;
        if (e?.status === 403 || e?.status === 401) {
          if (key) clearPrivate();
          notice(e.message || 'Could not open this recording.');
        }
      });
    }
    // Keep sensitive data out of the DOM until the operator reveals it.
    el('data').textContent = open && f ? [
      (f.has_body && !f.bodyLoaded) ? 'Loading…' : (f.payload || f.config || f.state || ''),
      f.call && 'Call ' + f.call, f.agent_swarm && 'Agent swarm ' + f.agent_swarm,
      callFor.has(f) && 'Fari ' + f.kind, f.id && 'Receipt ' + f.id,
      f.reply_to && 'Reply to ' + f.reply_to,
      f.root && 'Fari root ' + f.root, f.policy && 'Policy SHA-256 ' + f.policy,
      'Record #' + f.sequence + ' · ' + f.hash,
    ].filter(Boolean).join('\n') : '';
    progress();
  }
  function progress() {
    const seq = tokens(selected()), count = seq.length;
    const slide = el('seek');
    const maxVal = count || 1;
    if (prevSeekMax !== maxVal) { prevSeekMax = maxVal; slide.max = maxVal; }
    if (prevSeekVal !== offset) { prevSeekVal = offset; slide.value = offset; }
    const dis = !count || spoken();
    if (prevSeekDis !== dis) { prevSeekDis = dis; slide.disabled = dis; }
    const countText = count ? (spoken() ? '' : offset + ' / ') + count + ' tokens' : '';
    if (prevCountText !== countText) { prevCountText = countText; el('count').textContent = countText; }
    const strip = el('symbols');
    const isOpen = !!el('content').open;
    if (!isOpen || !count) {
      if (prevSymKey !== '') {
        prevSymKey = '';
        strip.replaceChildren();
      }
      return;
    }
    const isSpoken = spoken();
    const here = Math.min(offset, count - 1), start = Math.max(0, here - 3);
    const symKey = (isSpoken ? 's:' : 'm:') + current + ':' + here + ':' + count;
    if (prevSymKey === symKey) return;
    prevSymKey = symKey;
    const spell = a => Array.from(a, t => '<' + t + '>').join('');
    if (isSpoken) {
      strip.textContent = spell(seq.slice(0, 10)) + (count > 10 ? '…' : '');
      return;
    }
    const mark = document.createElement('mark');
    mark.textContent = '<' + seq[here] + '>';
    strip.replaceChildren(spell(seq.slice(start, here)), mark, spell(seq.slice(here+1, here+6)));
  }

  function focus(index, at = 0) {
    if (current >= 0) mountedButtons.get(current)?.removeAttribute('aria-current');
    current = index;
    nextRow = index + 1;
    offset = at;
    ending = false;
    const row = rows[index];
    if (row) {
      ensureRowVisible(index);
      if (rows.length > VIRTUAL_THRESHOLD && (index < renderedStart || index >= renderedEnd || !renderedVirtual)) {
        renderWindow(true);
      }
      mountedButtons.get(index)?.setAttribute('aria-current', 'true');
    }
    const call = callFor.get(row?.frame);
    setText('now', row ? (call ? call.label + ' · ' : '') + describe(row.frame)
      : live ? 'Waiting for new Fari…' : 'No deliveries yet');
    if (row) cursor = row.frame.at + at * audio.tokenMs(1, tokens(row.frame).length);
    showTime();
    inspect();
    update();
  }
  function pause(natural = false) {
    clock = audible = null; pending = []; head = 0;
    playing = live = false;
    root.cancelAnimationFrame(animation);
    animation = null;
    if (!natural || audio.mode?.() !== 'symphony') audio.stop();
    update();
  }
  function measure(f) {
    const n = tokens(f).length;
    startMs = Math.min(startMs, f.at);
    endMs = Math.max(endMs, f.at + n*audio.tokenMs(1,n));
  }
  function showTime() {
    const range = el('position');
    if (!rows.length) {
      if (prevPosVal !== 0) { prevPosVal = 0; range.value = 0; }
      if (prevPosMax !== 1) { prevPosMax = 1; range.max = 1; }
      if (prevClockText !== '') { prevClockText = ''; el('clock').textContent = ''; }
      return;
    }
    if (!timed()) return;
    const duration = endMs-startMs, at = Math.min(duration, Math.max(0,cursor-startMs));
    const maxVal = Math.ceil(duration) || 1;
    const val = Math.round(at);
    if (prevPosMax !== maxVal) { prevPosMax = maxVal; range.max = maxVal; }
    if (prevPosVal !== val) { prevPosVal = val; range.value = val; }
    const clockText = time(at) + ' / ' + time(duration);
    if (prevClockText !== clockText) { prevClockText = clockText; el('clock').textContent = clockText; }
  }
  // Keep authenticated chain order in the list. Different machines can
  // deliver earlier observations later, so sort a separate playback copy.
  function enqueue(batch) {
    if (!batch.length) return;
    if (!clock) base = startMs;
    const entries = batch.map(row => ({row, at:row.frame.at-base,
      tokens:tokens(row.frame), role:row.frame.from})).sort((a,b) => a.at-b.at);
    // Live playback has a small jitter buffer. A late batch slides only
    // in the monitor, never in the saved history or a later replay.
    if (clock) {
      const shift = Math.max(0, Math.max(0, clock.position() + 50*pace) - entries[0].at);
      for (const e of entries) e.at += shift;
      clock.append(entries);
    } else {
      const from = live ? entries[0].at - 300*pace : cursor-base;
      clock = audio.timeline(entries, pace, from);
      if (!clock) { pause(); notice('Audio is unavailable in this browser.'); return; }
    }
    let needSort = false;
    for (let i = 0; i < entries.length; i++) {
      const e = entries[i];
      if (pending.length > head && e.at < pending[pending.length - 1].at) needSort = true;
      pending.push(e);
    }
    if (head >= 64) {
      pending.splice(0, head);
      head = 0;
    }
    if (needSort) {
      if (head > 0) { pending.splice(0, head); head = 0; }
      pending.sort((a,b) => a.at-b.at);
    }
  }
  function locate(row, at) {
    const n = tokens(row?.frame).length;
    const i = Math.max(0, Math.min(n, Math.floor(at/audio.tokenMs(1,n))));
    if (row.index !== current) focus(row.index,i);
    else if (offset !== i) { offset = i; progress(); }
    cursor = row.frame.at + at;
    showTime();
  }
  function scheduleTick() {
    if (!playing || waiting || isOccluded()) return;
    if (timed()) {
      if (clock && (clock.position() < clock.duration() || head < pending.length)) {
        animation = root.requestAnimationFrame(tick);
      }
      return;
    }
    if (audio.pending() > 0.01 || nextRow < rows.length) {
      animation = root.requestAnimationFrame(tick);
    }
  }
  function tickTimed() {
    if (clock) {
      const now = clock.position();
      while (head < pending.length && pending[head].at <= now) audible = pending[head++];
      if (head >= 64) { pending.splice(0, head); head = 0; }
      if (audible) locate(audible.row, now-audible.at);
    }
    if ((!live || !status?.active) && (!clock || clock.position() >= clock.duration())) {
      ending = true;
      pause(true);
    } else if (live && status?.active && (!clock || clock.position() >= clock.duration())) {
      waiting = true;
      root.cancelAnimationFrame(animation);
      animation = null;
    } else {
      animation = root.requestAnimationFrame(tick);
    }
  }
  function beginTimed() {
    audible = null;
    if (live) {
      el('speed').value = '1';
      N.picker?.sync?.(el('speed'));
    }
    pace = Number(el('speed').value);
    if (!live) enqueue(rows);
    waiting = live && (!clock || clock.position() >= clock.duration());
    if (playing && !waiting) scheduleTick();
  }
  function redraw(keep) {
    pause();
    const previous = keep && selected();
    rows = [];
    rowsTimeMonotonic = true;
    rowsByTime = null;
    mountedButtons.clear();
    tapeScrollTop = 0;
    renderedStart = renderedEnd = renderedLen = 0;
    renderedVirtual = false;
    botSpacerAttached = false;
    startMs = Infinity; endMs = 0;
    el('events').replaceChildren();
    if (el('events').scrollTop !== undefined) el('events').scrollTop = 0;
    draw(frames);
    focus(rows.length ? Math.max(0, rows.findIndex(r => r.frame === previous)) : -1);
    if (!keep && timed()) { cursor = startMs; showTime(); }
  }
  function needsSpokenBody(f) {
    if (!f) return false;
    if (f.has_body && !f.bodyLoaded) return true;
    if (f.kind === 'end' && (f.op === 'ada_agent' || f.op === 'nex_fari')) {
      for (let i = f.sequence - 2; i >= 0 && i >= f.sequence - 65; --i) {
        const p = frames[i];
        if (!p || p.op === 'recording_start' || p.op === 'recording_stop') break;
        if (p.op === f.op && p.kind === 'part' && p.has_body && !p.bodyLoaded) return true;
      }
    }
    return false;
  }
  async function ensureSpokenBodies(f, version, signal) {
    if (f.has_body && !f.bodyLoaded) await fetchFrameBody(f, version, signal);
    if (version !== epoch || signal?.aborted) return;
    if (f.kind === 'end' && (f.op === 'ada_agent' || f.op === 'nex_fari')) {
      let ref = f.reply_to;
      for (let i = f.sequence - 2; i >= 0 && i >= f.sequence - 65; --i) {
        const p = frames[i];
        if (!p || p.op === 'recording_start' || p.op === 'recording_stop') break;
        if (ref && p.id && p.id !== ref) continue;
        if (p.op === f.op && p.kind === 'part' && p.has_body && !p.bodyLoaded) {
          await fetchFrameBody(p, version, signal);
          if (version !== epoch || signal?.aborted) return;
        }
        if (ref && p.id === ref) ref = p.reply_to;
        if (ref === '') break;
      }
    }
  }
  function speak(skip = false, sentence) {
    const f = selected();
    waiting = skip;
    pace = Number(el('speed').value);
    segmentStart = offset;
    if (skip) {
      animation = null;
      return;
    }
    if (spoken()) {
      if (sentence === undefined && el('read-text').checked === true && f && needsSpokenBody(f)) {
        waiting = true;
        animation = null;
        bodyCtrl?.abort();
        bodyCtrl = makeController();
        const version = epoch, sig = bodyCtrl.signal;
        ensureSpokenBodies(f, version, sig).then(() => {
          if (version !== epoch || sig.aborted || !playing || isOccluded() || selected() !== f || !spoken()) return;
          waiting = false;
          const text = phrase(f);
          if (text) audio.narrate(text, pace);
          animation = root.requestAnimationFrame(tick);
        }).catch(e => {
          if (version !== epoch || e?.name === 'AbortError' || sig.aborted) return;
          if (e?.status === 403 || e?.status === 401) {
            if (key) clearPrivate();
            notice(e.message || 'Could not open this recording.');
          }
        });
        return;
      }
      audio.narrate(sentence ?? phrase(f), pace);
    } else {
      audio.speak(tokens(f).subarray(offset), pace, f?.from);
    }
    animation = root.requestAnimationFrame(tick);
  }
  function soundChanged() {
    if (!sid) return;
    if (sid === adaID) {
      startMs = Infinity; endMs = 0;
      for (const r of rows) measure(r.frame);
      showTime();
      update();
    }
    if (spoken() && !waiting) offset = 0;
    progress();
    if (!playing) return;
    if (animation != null) root.cancelAnimationFrame(animation);
    animation = null;
    if (clock) { clock = null; pending = []; head = 0; audible = null; waiting = live; }
    if (timed()) return beginTimed();
    speak(waiting);
  }
  function tick() {
    if (!playing || isOccluded()) return;
    if (timed()) return tickTimed();
    const remaining = audio.pending();
    const length = tokens(selected()).length;
    const previous = offset;
    // A translated sentence has no symbol-by-symbol alignment. Follow
    // its handoff, leaving the token cursor to the musical modes.
    if (spoken()) offset = remaining ? segmentStart : length;
    else offset = Math.max(offset, length - Math.ceil(remaining / audio.tokenMs(pace, length - segmentStart)));
    if (previous !== offset) progress();
    if (remaining > 0.01) {
      animation = root.requestAnimationFrame(tick);
      return;
    }
    // Keep fast bursts in order. The selected receipt follows the audible
    // frame even if the next message arrived before this one finished.
    const needText = spoken() && el('read-text').checked === true;
    while (nextRow < rows.length) {
      const i = nextRow++;
      const f = rows[i].frame;
      if (needText && needsSpokenBody(f)) {
        focus(i);
        speak(false);
        return;
      }
      const sentence = spoken() ? phrase(f) : undefined;
      if (spoken() ? sentence : tokens(f).length) {
        focus(i);
        speak(false, sentence);
        return;
      }
    }
    if (!live || !status?.active) {
      ending = true;
      pause(true);
    } else {
      waiting = true;
      root.cancelAnimationFrame(animation);
      animation = null;
    }
  }
  async function play(follow) {
    if (playing && (!follow || live)) { pause(); return; }
    pause();
    const version = epoch;
    const ok = await audio.enable();
    if (version !== epoch || !key || isOccluded()) return;
    if (!ok) {notice('Audio is unavailable in this browser.'); return;}
    audio.setVolume(Number(el('volume').value) / 100);
    if (follow && el('call').value) { el('call').value = ''; redraw(false); }
    live = follow;
    playing = true;
    if (follow) focus(rows.length - 1, tokens(rows.at(-1)?.frame).length);
    else if (ending || current < 0) { focus(0); cursor = startMs; }
    if (timed()) beginTimed();
    else speak(follow);
    update();
  }

  function abortPoll() {
    clearTimeout(timer);
    timer = null;
    if (pollCtrl) {
      pollCtrl.abort();
      pollCtrl = null;
    }
    pollBusy = false;
  }
  function abortAll() {
    abortPoll();
    if (actionCtrl) {
      actionCtrl.abort();
      actionCtrl = null;
    }
    if (bodyCtrl) {
      bodyCtrl.abort();
      bodyCtrl = null;
    }
    actionBusy = false;
  }

  function clearProof() {
    N.evidence.render(el('evidence'), null);
    show('evidence', false);
  }
  function clearPrivate() {
    epoch++;
    abortAll();
    pause();
    key = null;
    pollErrors = 0;
    pollBackoffMs = 0;
    lastPollHadFrames = false;
    lastPollFastEmpty = false;
    bodyCache.clear();
    el('file').value = '';
    el('content').open = false;
    el('read-text').checked = false;
    el('states').checked = false;
    mountedButtons.clear();
    buttonPool.length = 0;
    tapeScrollTop = 0;
    renderedStart = renderedEnd = renderedLen = 0;
    renderedVirtual = false;
    botSpacerAttached = false;
    el('events').replaceChildren();
    el('events').scrollTop = 0;
    frames = []; rows = []; rowsTimeMonotonic = true; rowsByTime = null; calls.clear();
    const all = document.createElement('option');
    all.value = ''; all.textContent = 'All calls';
    el('call').replaceChildren(all);
    el('call').value = '';
    N.picker?.sync?.(el('call'));
    startMs = Infinity; endMs = session = cursor = base = 0; audible = null;
    prevSymKey = undefined;
    clearProof();
    focus(-1);
  }
  function close() {
    if (!sid) return;
    clearPrivate();
    sid = null;
    nextCheck = 0;
    status = scopes = policy = null;
    sources = []; hostError = false;
    setText('sources', '');
    notice('');
  }

  function schedule() {
    clearTimeout(timer);
    timer = null;
    if (!sid || !status?.active || isOccluded()) return;
    let delay;
    if (!key) {
      delay = 2500;
    } else if (pollErrors > 0) {
      delay = pollBackoffMs;
    } else if (live && typeof N.api.fetchBinary === 'function') {
      delay = lastPollHadFrames ? 50 : (lastPollFastEmpty ? 150 : 50);
    } else {
      delay = live ? 150 : 550;
    }
    timer = setTimeout(() => pollRefresh(), delay);
  }

  async function load(version, signal, isPoll = false) {
    let more, retries = 0, pages = 0;
    let anyIncoming = false;
    const pollStarted = isPoll ? Date.now() : 0;
    do {
      const waitMs = (isPoll && live && status?.active && frames.length > 0 && typeof N.api.fetchBinary === 'function') ? 10000 : 0;
      const page = await requestRead(sid, key, frames.length, { signal, waitMs: pages === 0 ? waitMs : 0 });
      if (version !== epoch || signal?.aborted) return;
      snapshot(page);
      const incoming = page.frames || [];
      if (incoming.length) {
        retries = 0;
        anyIncoming = true;
      }
      const dirtyCalls = new Set();
      const newOptions = [];
      for (let i = 0; i < incoming.length; i++) {
        const f = incoming[i];
        if (f.sequence !== frames.length + 1 || (frames.length && frames.at(-1).hash !== f.previous)) {
          throw Object.assign(new Error('The recording changed. Lock and reopen it.'), { _fatal: true });
        }
        if (!(f.tokens instanceof Uint16Array)) f.tokens = new Uint16Array(f.tokens || []);
        f.bodyLoaded = !f.has_body || f.payload !== undefined || f.config !== undefined || f.state !== undefined;
        frames.push(f);
        indexCall(f, dirtyCalls, newOptions);
      }
      if (newOptions.length) el('call').append(...newOptions);
      for (const c of dirtyCalls) flushCallOption(c);
      if (newOptions.length || dirtyCalls.length) N.picker?.sync?.(el('call'));
      if (incoming.length) {
        clearProof();
        const before = rows.length;
        draw(incoming);
        const added = rows.length > before;
        if (added && live && timed()) {
          enqueue(rows.slice(before));
          if (playing && waiting && clock && clock.position() < clock.duration()) {
            waiting = false;
            scheduleTick();
          }
        } else if (added && playing && !timed() && waiting && nextRow < rows.length) {
          waiting = false;
          scheduleTick();
        }
        showTime();
        if (!playing && current < 0 && rows.length) {
          focus(0);
          if (timed()) { cursor = startMs; showTime(); }
        }
      }
      // Stop drains the writer. The final delivery and stop record can
      // land between this page read and the subsequent status snapshot.
      more = page.more || status.count > frames.length;
      if (more && !incoming.length && ++retries > 1) {
        throw Object.assign(new Error('Recording history changed. Reopen it with your key.'), { _fatal: true });
      }
      if (more && (++pages & 3) === 0) {
        await new Promise(r => setTimeout(r, 0));
        if (version !== epoch || signal?.aborted || isOccluded()) return;
      }
    } while (more);
    if (isPoll) {
      lastPollHadFrames = anyIncoming;
      lastPollFastEmpty = !anyIncoming && (Date.now() - pollStarted < 500);
    }
  }

  async function doRefresh(v, signal, isPoll = false) {
    if (key && status?.active) {
      await load(v, signal, isPoll);
      if (v !== epoch || signal?.aborted || status.active) return;
    }
    const data = await request(sid, 'status', undefined, undefined, undefined, signal);
    if (v !== epoch || signal?.aborted) return;
    if (sid === adaID && !status) el('ada').open = !data.private && !data.status.exists;
    sources = data.sources || [];
    hostError = !!data.host_error;
    status = data.status;
    policy = data.policy;
    scopes = sid === adaID ? (data.private ? 'all new agent calls on connected gateways, including private model instructions' : '')
      : [data.instructions && 'instructions', data.private && 'local private exchanges'].filter(Boolean).join(' and ');
    badge(sid, status);
    if (key && status.exists) await load(v, signal, isPoll);
  }

  // Background poll never blocks explicit user actions and aborts immediately on preempt.
  async function pollRefresh() {
    if (pollBusy || actionBusy || !sid || isOccluded()) return;
    const version = epoch;
    const ctrl = pollCtrl = makeController();
    pollBusy = true;
    try {
      await doRefresh(version, ctrl.signal, true);
      if (version === epoch && !ctrl.signal.aborted) {
        pollErrors = 0;
        pollBackoffMs = 0;
      }
    } catch (e) {
      if (version !== epoch || e?.name === 'AbortError' || ctrl.signal.aborted) return;
      const isTransient = e && !e._fatal && (e.status >= 500 || e.status === 0 || e.name === 'TimeoutError' || e.name === 'TypeError');
      if (isTransient) {
        pollErrors++;
        pollBackoffMs = Math.min(10000, 300 * (1 << Math.min(5, pollErrors - 1)));
        notice(e.message || 'Retrying recording check…');
      } else {
        pollErrors = 0;
        pollBackoffMs = 0;
        if (key) clearPrivate();
        notice(e.message || 'Could not open this recording.');
      }
    } finally {
      if (pollCtrl === ctrl) pollCtrl = null;
      if (version === epoch) {
        pollBusy = false;
        update();
        schedule();
      }
    }
  }

  // All asynchronous explicit actions are bound to this selection and unlock attempt.
  // A stale response may never put a private transcript back after locking.
  async function run(fn) {
    if (actionBusy || !sid) return;
    abortPoll();
    const version = epoch;
    const ctrl = actionCtrl = makeController();
    actionBusy = true;
    pollErrors = 0;
    pollBackoffMs = 0;
    update();
    notice('');
    try { await fn(version, ctrl.signal); }
    catch (e) {
      if (version !== epoch || e?.name === 'AbortError' || ctrl.signal.aborted) return;
      if (key) clearPrivate();
      notice(e.message || 'Could not open this recording.');
    } finally {
      if (actionCtrl === ctrl) actionCtrl = null;
      if (version === epoch) { actionBusy = false; update(); schedule(); }
    }
  }

  function refresh() {
    return run((v, sig) => doRefresh(v, sig, false));
  }
  function open(id) {
    close();
    sid = id;
    const ada = sid === adaID;
    if (!ada) checkID = sid;
    show('swarm-setup', !ada);
    show('ada-setup', ada);
    show('ada', ada);
    el('ada').open = false;
    const target = /^[A-Za-z0-9_.-]+$/.test(id) ? id : 'SWARM_ID';
    setText('command', 'dag-ctl recording ' + (ada ? '--ada-agents --private' : '--swarm ' + target + ' --instructions')
      + ' --key-out "$HOME/nectere-' + target + '.key"');
    refresh();
  }
  async function chooseKey(file) {
    if (!file || !sid || !status || key || isOccluded()) return;
    // A poll or prior check can be in flight while the OS file picker is open.
    if (pollBusy || actionBusy) { abortAll(); epoch++; actionBusy = pollBusy = false; }
    await run(async (v, sig) => {
      if (file.size < 44 || file.size > 46) throw new Error('Select the key created by dag-ctl recording.');
      const raw = (await file.text()).trim();
      if (v !== epoch || sig?.aborted) return;
      if (!/^[A-Za-z0-9+/]{43}=$/.test(raw)) throw new Error('Invalid recording key file.');
      key = raw;
      el('ada').open = false;
      if (status.exists) await load(v, sig, false);
    });
  }
  function record() {
    if (!key || !scopes) return;
    run(async (v, sig) => {
      const unlocking = audio.enable();
      const data = await request(sid, 'start', key, undefined, policy, sig);
      if (v !== epoch || sig?.aborted) return;
      snapshot(data);
      if (await unlocking && v === epoch && !sig?.aborted && !isOccluded()) await play(true);
      if (v === epoch && !sig?.aborted) await load(v, sig, false);
    });
  }
  async function stop() {
    abortAll();
    const version = ++epoch;
    actionBusy = pollBusy = false;
    try {
      const data = await request(sid, 'stop');
      if (version !== epoch) return;
      status = data.status;
      badge(sid, status);
      if (live) ending = true;
      pause();
      await refresh();
    } catch (_) {if (version === epoch) notice('Stop failed. Refresh to check capture status.');}
  }
  function verify() {
    run(async (v, sig) => {
      const proof = await request(sid, 'verify', key, undefined, undefined, sig);
      if (epoch !== v || sig?.aborted) return;
      if (frames.length < proof.count) await load(v, sig, false);
      if (epoch !== v || sig?.aborted) return;
      const valid = proof.count > 0 && frames[proof.count - 1]?.hash === proof.root;
      const checkpoints = frames.slice(0, proof.count).map(f => ({
        sequence:f.sequence, hash:f.hash, at:f.at, build:f.build, config:f.policy
      }));
      show('evidence', true);
      N.evidence.render(el('evidence'), {type:'recording',id:sid,verified:valid,root:proof.root,
        partial:proof.status.failed || proof.status.full,checkpoints});
    });
  }

  function findRowAtMs(ms) {
    if (!rows.length) return null;
    let list = rows;
    if (!rowsTimeMonotonic) {
      if (!rowsByTime) rowsByTime = rows.slice().sort((a, b) => (a.frame.at - b.frame.at) || (a.index - b.index));
      list = rowsByTime;
    }
    let lo = 0, hi = list.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (list[mid].frame.at <= ms) lo = mid + 1;
      else hi = mid;
    }
    return lo > 0 ? list[lo - 1] : null;
  }

  function bind() {
    els = Object.create(null);
    uiCache = Object.create(null);
    adaBtn = recordLiveBtn = null;
    prevClockText = prevPosVal = prevPosMax = undefined;
    prevSeekMax = prevSeekVal = prevSeekDis = prevCountText = prevSymKey = undefined;
    if (eventsObserver) { eventsObserver.disconnect(); eventsObserver = null; }
    const evBox = el('events');
    if (evBox) {
      tapeScrollTop = Number(evBox.scrollTop) || 0;
      evBox.onscroll = () => {
        tapeScrollTop = Number(evBox.scrollTop) || 0;
        if (rows.length > VIRTUAL_THRESHOLD) renderWindow(false);
      };
      if (typeof ResizeObserver === 'function' && evBox.nodeType) {
        eventsObserver = new ResizeObserver(entries => {
          if (!tapeRowHMeasured) {
            const first = mountedButtons.values().next().value;
            if (first && first.offsetHeight > 0) {
              tapeRowH = first.offsetHeight;
              tapeRowHMeasured = true;
            }
          }
          const h = entries[0]?.contentRect?.height || evBox.clientHeight || 0;
          if (h > 0 && h !== tapeViewportH) {
            tapeViewportH = h;
            if (rows.length > VIRTUAL_THRESHOLD) renderWindow(true);
          }
        });
        eventsObserver.observe(evBox);
      }
      evBox.onclick = e => {
        const i = e.target.closest('button')?.dataset.index;
        if (i != null) {pause(); focus(Number(i));}
      };
    }

    el('read-text').onchange = () => {
      // A permission change interrupts the current phrase immediately.
      if (!sid || !spoken()) return;
      audio.stop();
      soundChanged();
    };
    el('key').onclick = () => el('file').click();
    el('file').onchange = e => { const file = e.target.files[0]; e.target.value = ''; chooseKey(file); };
    el('record').onclick = record;
    el('refresh').onclick = refresh;
    el('lock').onclick = () => {clearPrivate();refresh();};
    el('stop').onclick = stop;
    el('delete').onclick = () => {
      const version = epoch;
      N.ui.openConfirmDialog({
        title:'Delete this recording?', confirmLabel:'Delete recording',
        body:'This permanently erases the encrypted history for ' + (sid === adaID ? 'Ada agents' : 'this swarm') + '. The policy and key file will remain.',
        onConfirm:async dialog => {
          if (version === epoch && key) {
            abortPoll();
            await request(sid, 'delete', key);
            if (version === epoch) {clearPrivate();refresh();}
          }
          dialog.close();
        }
      });
    };
    el('verify').onclick = verify;
    el('content').ontoggle = inspect;
    el('call').onchange = () => redraw(false);
    N.picker?.scan?.(el('call')?.closest?.('dialog') || document.getElementById('replay') || document);
    el('states').onchange = el('mix').onchange = () => redraw(true);
    el('timing').onchange = () => { pause(); showTime(); };
    el('position').oninput = e => {
      if (!rows.length) return;
      pause(); ending = false;
      const ms = startMs + Number(e.target.value);
      const row = findRowAtMs(ms);
      if (row) locate(row, ms-row.frame.at);
    };
    el('speed').onchange = () => { if (playing) {audio.stop();soundChanged();} };
    el('volume').oninput = e => audio.setVolume(Number(e.target.value)/100);
    el('seek').oninput = e => {pause();focus(current,Number(e.target.value));};
    el('play').onclick = () => play(false);
    el('live').onclick = () => play(true);
    el('prev').onclick = () => {pause();focus(current-1);};
    el('next').onclick = () => {pause();focus(current+1);};
    function lock() { if (sid) {clearPrivate();notice('Playback locked. Choose your key to reopen.');} }
    document.addEventListener('visibilitychange', () => {
      if (document.hidden) lock();
      else if (sid && !isOccluded()) refresh();
    });
    root.addEventListener('nectere:host-visibility', () => {
      if (document.hidden) { lock(); return; }
      if (isOccluded()) {
        abortPoll();
        pause();
      } else if (sid) {
        refresh();
      }
    });
    root.addEventListener('pagehide', lock);
  }
  N.recording = {adaID,bind,open,close,observe,available,soundChanged,opened:()=>!!sid};
})(window);
