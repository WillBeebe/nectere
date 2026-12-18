(function (root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  const audio = N.listenAudio;
  const adaID = 'ada-agents';
  const el = name => document.getElementById('tape-' + name);
  const isSpeech = f => f && !f.op.startsWith('recording_');
  const empty = new Uint16Array(0);
  const tokens = f => f?.tokens || empty;
  const request = (id, action, key, after, policy) => N.api.fetch('/api/playback/recordings/' + encodeURIComponent(id), {
    method: 'POST', cache: 'no-store', redirect:'error', body: JSON.stringify({action, key, after, policy}),
  });
  // Only the standalone loopback dashboard can unwrap a recording. No
  // preference, URL or browser storage is used to persist the owner's key.
  function available() {
    return root.top === root && !root.sidecar?.isHosted &&
      ['127.0.0.1', 'localhost', '[::1]'].includes(root.location?.hostname);
  }
  let sid, key, epoch = 0, checkID, nextCheck = 0, status, scopes, policy;
  const calls = new Map(), callFor = new WeakMap();
  let session = 0, sources = [], hostError = false;
  let clock, audible, base = 0, startMs = Infinity, endMs = 0, cursor = 0, pending = [], head = 0;
  let frames = [], rows = [], current = -1, offset = 0, playing = false, live = false, busy = false;
  let animation, timer, pace = 1, ending = false;
  let segmentStart = 0, nextRow = 0, waiting = false;
  const spoken = () => audio.mode?.() === 'spoken';
  const timed = () => sid === adaID && !spoken() && el('timing').value === 'recorded';
  const phrase = f => f && isSpeech(f) ? N.handoffs.frame(f, frames, el('read-text').checked === true,
    el('mix').value === 'conversation') : '';
  const selected = () => rows[current]?.frame;
  const show = (name, visible) => { el(name).hidden = !visible; };
  const notice = msg => { el('warning').textContent = msg; };

  function badge(id, st) {
    if (id === adaID) {
      const button = document.getElementById('listen-ada');
      button.dataset.active = String(!!st?.active);
      button.title = st?.active ? 'Recording Ada agents. Open private playback' : 'Listen to or replay private Ada agent exchanges';
      button.setAttribute('aria-label', st?.active ? 'Ada agents recording' : 'Ada agents');
      return;
    }
    if (id !== checkID) return;
    const b = document.getElementById('record-live');
    if (b) b.hidden = !st?.active;
  }
  function observe(id) {
    if (!available() || sid) return;
    if (checkID === id && Date.now() < nextCheck) return;
    if (id !== checkID) {
      checkID = id;
      badge(id);
    }
    nextCheck = Date.now() + 15000;
    const version = epoch;
    for (const target of [adaID, id]) {
      if (target) request(target, 'status').then(r => {
        if (!sid && epoch === version) badge(target, r.status);
      }).catch(() => {});
    }
  }
  function update() {
    const allowed = !!scopes, unlocked = !!key;
    const active = !!status?.active, exists = !!status?.exists;
    el('status').textContent = !status ? 'Checking local policy…' : active ? '● Recording Fari'
      : status.full ? 'Recording full' : status.failed ? 'Incomplete recording' : exists ? 'Recording stopped'
      : allowed ? 'Ready to record' : 'Recording is off';
    el('scope').textContent = status ? (allowed ? 'Local policy allows ' + scopes + '.' : 'Capture is disabled.')
      + (exists ? ' ' + status.count + ' records.' : '') : '';
    show('setup', !!status && !allowed && !active);
    show('key', !!status && (allowed || exists) && !unlocked);
    show('record', allowed && unlocked && !active && !hostError && !status?.failed && !status?.full);
    el('sources').textContent = hostError ? 'Check the private ada-agents.hosts.json file before recording.'
      : sources.map(s => s.label + (active ? s.ready ? ' connected' : ' connecting…' : ' configured')).join(' · ');
    el('sources').dataset.offline = String(hostError || (active && sources.some(s => !s.ready)));
    el('record').textContent = exists ? 'Resume recording & listen' : 'Record & listen';
    show('stop', active);
    show('lock', unlocked);
    show('delete', exists && unlocked && !active);
    show('player', exists && unlocked);
    show('filters', sid === adaID);
    show('timeline', timed() && rows.length > 0);
    el('timing').disabled = spoken();
    el('timing').title = spoken() ? 'Spoken handoffs play continuously.' : '';
    el('speed').disabled = timed() && live;
    show('live', active || live);
    for (const name of ['record', 'key', 'delete', 'verify', 'refresh']) el(name).disabled = busy;
    el('play').textContent = playing ? 'Pause' : ending ? 'Replay' : 'Play';
    el('play').disabled = !rows.length;
    el('live').setAttribute('aria-pressed', String(live));
    el('live').textContent = live ? 'Live' : 'Listen live';
    el('prev').disabled = current <= 0;
    el('next').disabled = current >= rows.length - 1;
    el('verify').disabled = busy || !frames.length;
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
  function indexCall(f) {
    if (f.op === 'recording_start') session++;
    if (!f.call || (f.op !== 'ada_agent' && f.op !== 'ada_stream')) return;
    const id = JSON.stringify([session, f.op, f.origin, f.call]);
    let c = calls.get(id);
    if (!c) {
      const option = document.createElement('option');
      option.value = String(calls.size + 1);
      el('call').append(option);
      const source = f.op === 'ada_stream' ? 'Client stream' : f.origin || 'Local gateway';
      c = {option, label:'Call ' + option.value + ' · ' + source, start:f.at};
      calls.set(id, c);
    }
    if (f.kind === 'refer' && f.agent_swarm) c.worker = adaNames[f.from];
    if (f.kind === 'refer' && f.to === 'ada') c.complete = true;
    c.option.textContent = c.label + (c.worker ? ' · ' + c.worker : '') +
      (c.complete ? ' · Reply in ' + time(f.at-c.start) : ' · No final reply');
    callFor.set(f, c);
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
  function draw(list) {
    const fragment = document.createDocumentFragment();
    for (const f of list) {
      if (!visible(f)) continue;
      const button = document.createElement('button');
      button.type = 'button';
      button.dataset.index = rows.length;
      button.className = 'tape-event';
      const stamp = document.createElement('span');
      stamp.textContent = new Date(f.at).toLocaleTimeString();
      const caption = document.createElement('span');
      // Number each call locally. Keep its actual ID behind Reveal.
      const call = callFor.get(f);
      if (call) {
        if (call !== callFor.get(rows.at(-1)?.frame)) button.dataset.callStart = '';
        const label = document.createElement('small');
        label.className = 'tape-call';
        label.textContent = call.label;
        caption.append(label);
      }
      caption.append(describe(f));
      const count = document.createElement('span');
      count.textContent = tokens(f).length ? tokens(f).length + ' tokens' : '#' + f.sequence;
      button.append(stamp, caption, count);
      fragment.append(button);
      rows.push({frame:f, button, index:rows.length});
      measure(f);
    }
    el('events').append(fragment);
  }

  function inspect() {
    const f = selected(), open = el('content').open;
    // Keep sensitive data out of the DOM until the operator reveals it.
    el('data').textContent = open && f ? [
      f.payload || f.config || f.state || '',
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
    slide.max = count || 1;
    slide.value = offset;
    slide.disabled = !count || spoken();
    el('count').textContent = count ? (spoken() ? '' : offset + ' / ') + count + ' tokens' : '';
    const strip = el('symbols');
    if (!el('content').open || !count) {
      strip.replaceChildren();
      return;
    }
    const spell = a => Array.from(a, t => '<' + t + '>').join('');
    if (spoken()) {
      strip.textContent = spell(seq.slice(0, 10)) + (count > 10 ? '…' : '');
      return;
    }
    const here = Math.min(offset, count - 1), start = Math.max(0, here - 3);
    const mark = document.createElement('mark');
    mark.textContent = '<' + seq[here] + '>';
    strip.replaceChildren(spell(seq.slice(start, here)), mark, spell(seq.slice(here+1, here+6)));
  }

  function focus(index, at = 0) {
    rows[current]?.button.removeAttribute('aria-current');
    current = index;
    nextRow = index + 1;
    offset = at;
    ending = false;
    const row = rows[index];
    if (row) {
      row.button.setAttribute('aria-current', 'true');
      row.button.scrollIntoView({block:'nearest'});
    }
    const call = callFor.get(row?.frame);
    el('now').textContent = row ? (call ? call.label + ' · ' : '') + describe(row.frame)
      : live ? 'Waiting for new Fari…' : 'No deliveries yet';
    if (row) cursor = row.frame.at + at * audio.tokenMs(1, tokens(row.frame).length);
    showTime();
    inspect();
    update();
  }
  function pause(natural = false) {
    clock = audible = null; pending = []; head = 0;
    playing = live = false;
    root.cancelAnimationFrame(animation);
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
      range.value = 0;
      range.max = 1;
      el('clock').textContent = '';
      return;
    }
    if (!timed()) return;
    const duration = endMs-startMs, at = Math.min(duration, Math.max(0,cursor-startMs));
    range.max = Math.ceil(duration) || 1;
    range.value = Math.round(at);
    el('clock').textContent = time(at) + ' / ' + time(duration);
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
    pending = pending.slice(head).concat(entries).sort((a,b) => a.at-b.at);
    head = 0;
  }
  function locate(row, at) {
    const n = tokens(row?.frame).length;
    const i = Math.max(0, Math.min(n, Math.floor(at/audio.tokenMs(1,n))));
    if (row.index !== current) focus(row.index,i);
    else if (offset !== i) { offset = i; progress(); }
    cursor = row.frame.at + at;
    showTime();
  }
  function tickTimed() {
    if (clock) {
      const now = clock.position();
      while (pending[head]?.at <= now) audible = pending[head++];
      if (audible) locate(audible.row, now-audible.at);
    }
    if ((!live || !status.active) && (!clock || clock.position() >= clock.duration())) {
      ending = true;
      pause(true);
    } else animation = root.requestAnimationFrame(tick);
  }
  function beginTimed() {
    audible = null;
    if (live) el('speed').value = '1';
    pace = Number(el('speed').value);
    if (!live) enqueue(rows);
    if (playing) animation = root.requestAnimationFrame(tick);
  }
  function redraw(keep) {
    pause();
    const previous = keep && selected();
    rows = [];
    startMs = Infinity; endMs = 0;
    el('events').replaceChildren();
    draw(frames);
    focus(rows.length ? Math.max(0, rows.findIndex(r => r.frame === previous)) : -1);
    if (!keep && timed()) { cursor = startMs; showTime(); }
  }
  function speak(skip = false, sentence) {
    const f = selected();
    waiting = skip;
    pace = Number(el('speed').value);
    segmentStart = offset;
    if (spoken()) {
      if (!skip) audio.narrate(sentence ?? phrase(f), pace);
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
    root.cancelAnimationFrame(animation);
    if (clock) { clock = null; pending = []; head = 0; audible = null; waiting = live; }
    if (timed()) return beginTimed();
    speak(waiting);
  }
  function tick() {
    if (!playing) return;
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
    while (nextRow < rows.length) {
      const i = nextRow++;
      const sentence = spoken() ? phrase(rows[i].frame) : undefined;
      if (spoken() ? sentence : tokens(rows[i].frame).length) {
        focus(i);
        speak(false, sentence);
        return;
      }
    }
    if (!live || !status.active) {
      ending = true;
      pause(true);
    } else {
      waiting = true;
      animation = root.requestAnimationFrame(tick);
    }
  }
  async function play(follow) {
    if (playing && (!follow || live)) { pause(); return; }
    pause();
    const version = epoch;
    const ok = await audio.enable();
    if (version !== epoch || !key || document.hidden) return;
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

  function clearProof() {
    N.evidence.render(el('evidence'), null);
    show('evidence', false);
  }
  function clearPrivate() {
    epoch++;
    clearTimeout(timer);
    pause();
    busy = false;
    key = null;
    el('file').value = '';
    el('content').open = false;
    el('read-text').checked = false;
    el('states').checked = false;
    el('events').replaceChildren();
    frames = []; rows = []; calls.clear();
    const all = document.createElement('option');
    all.value = ''; all.textContent = 'All calls';
    el('call').replaceChildren(all);
    el('call').value = '';
    startMs = Infinity; endMs = session = cursor = base = 0; audible = null;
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
    el('sources').textContent = '';
    notice('');
  }

  function schedule() {
    clearTimeout(timer);
    if (sid && status?.active && !document.hidden) timer = setTimeout(() => refresh(), key ? (live ? 150 : 550) : 2500);
  }
  async function load(version) {
    let more, retries = 0;
    do {
      const page = await request(sid, 'read', key, frames.length);
      if (version !== epoch) return;
      snapshot(page);
      const incoming = page.frames || [];
      for (const f of incoming) {
        if (f.sequence !== frames.length + 1 || (frames.length && frames.at(-1).hash !== f.previous)) {
          throw new Error('The recording changed. Lock and reopen it.');
        }
        f.tokens = new Uint16Array(f.tokens || []);
        frames.push(f);
        indexCall(f);
      }
      if (incoming.length) {
        clearProof();
        const before = rows.length;
        draw(incoming);
        if (live && timed()) enqueue(rows.slice(before));
        showTime();
        if (!playing && current < 0 && rows.length) {
          focus(0);
          if (timed()) { cursor = startMs; showTime(); }
        }
      }
      // Stop drains the writer. The final delivery and stop record can
      // land between this page read and the subsequent status snapshot.
      more = page.more || status.count > frames.length;
      if (more && !incoming.length && ++retries > 1)
        throw new Error('Recording history changed. Reopen it with your key.');
    } while (more);
  }
  // All asynchronous work is bound to this selection and unlock attempt.
  // A stale response may never put a private transcript back after locking.
  async function run(fn) {
    if (busy || !sid) return;
    const version = epoch;
    busy = true;
    update();
    notice('');
    try { await fn(version); }
    catch (e) {
      if (version !== epoch) return;
      if (key) clearPrivate();
      notice(e.message || 'Could not open this recording.');
    } finally {
      if (version === epoch) {busy = false; update(); schedule();}
    }
  }
  async function refresh() {
    return run(async v => {
      if (key && status?.active) {
        await load(v);
        if (v !== epoch || status.active) return;
      }
      const data = await request(sid, 'status');
      if (v !== epoch) return;
      if (sid === adaID && !status) el('ada').open = !data.private && !data.status.exists;
      sources = data.sources || [];
      hostError = !!data.host_error;
      status = data.status;
      policy = data.policy;
      scopes = sid === adaID ? (data.private ? 'all new agent calls on connected gateways, including private model instructions' : '')
        : [data.instructions && 'instructions', data.private && 'local private exchanges'].filter(Boolean).join(' and ');
      badge(sid, status);
      if (key && status.exists) await load(v);
    });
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
    el('command').textContent = 'dag-ctl recording ' + (ada ? '--ada-agents --private' : '--swarm ' + target + ' --instructions')
      + ' --key-out "$HOME/nectere-' + target + '.key"';
    refresh();
  }
  async function chooseKey(file) {
    if (!file || !sid || !status || key || document.hidden) return;
    // A poll can start while the OS file picker is open. Its response
    // belongs to the locked view and must not consume the unlock action.
    if (busy) { epoch++; busy = false; }
    await run(async v => {
      if (file.size < 44 || file.size > 46) throw new Error('Select the key created by dag-ctl recording.');
      const raw = (await file.text()).trim();
      if (v !== epoch) return;
      if (!/^[A-Za-z0-9+/]{43}=$/.test(raw)) throw new Error('Invalid recording key file.');
      key = raw;
      el('ada').open = false;
      if (status.exists) await load(v);
    });
  }
  function record() {
    if (!key || !scopes) return;
    run(async v => {
      const unlocking = audio.enable();
      const data = await request(sid, 'start', key, undefined, policy);
      if (v !== epoch) return;
      snapshot(data);
      if (await unlocking && v === epoch && !document.hidden) await play(true);
      if (v === epoch) await load(v);
    });
  }
  async function stop() {
    const version = epoch;
    try {
      const data = await request(sid, 'stop');
      if (version !== epoch) return;
      status = data.status;
      badge(sid, status);
      if (live) ending = true;
      pause();
      // A read started before Stop can return an old status or miss the
      // final frames. Fence it, then fetch the sealed tail.
      if (busy) { epoch++; busy = false; }
      await refresh();
    } catch (_) {if (version === epoch) notice('Stop failed. Refresh to check capture status.');}
  }
  function verify() {
    run(async v => {
      const proof = await request(sid, 'verify', key);
      if (epoch !== v) return;
      if (frames.length < proof.count) await load(v);
      if (epoch !== v) return;
      const valid = proof.count > 0 && frames[proof.count - 1]?.hash === proof.root;
      const checkpoints = frames.slice(0, proof.count).map(f => ({
        sequence:f.sequence, hash:f.hash, at:f.at, build:f.build, config:f.policy
      }));
      show('evidence', true);
      N.evidence.render(el('evidence'), {type:'recording',id:sid,verified:valid,root:proof.root,
        partial:proof.status.failed || proof.status.full,checkpoints});
    });
  }
  function bind() {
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
            await request(sid, 'delete', key);
            if (version === epoch) {clearPrivate();refresh();}
          }
          dialog.close();
        }
      });
    };
    el('verify').onclick = verify;
    el('events').onclick = e => {
      const i = e.target.closest('button')?.dataset.index;
      if (i != null) {pause(); focus(Number(i));}
    };
    el('content').ontoggle = inspect;
    el('call').onchange = () => redraw(false);
    el('states').onchange = el('mix').onchange = () => redraw(true);
    el('timing').onchange = () => { pause(); showTime(); };
    el('position').oninput = e => {
      if (!rows.length) return;
      pause(); ending = false;
      const ms = startMs + Number(e.target.value);
      let row;
      for (const r of rows) if (r.frame.at <= ms && (!row || row.frame.at <= r.frame.at)) row = r;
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
      else if (sid) refresh();
    });
    root.addEventListener('pagehide', lock);
  }
  N.recording = {adaID,bind,open,close,observe,available,soundChanged,opened:()=>!!sid};
})(window);
