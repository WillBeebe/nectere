(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const { pipeline, countAt, liveFeed } = N.playbackTimeline;
  const audio = N.listenAudio;
  const el = id => document.getElementById('replay-' + id);
  function view() {
    if (!N.store) return N.state;
    const state = N.store.getState();
    const board = N.selectors.selectActiveBoard(state);
    const selectedSwarmId = N.selectors.selectActiveSwarmId(state);
    return { selectedSwarmId, activeSwarm: N.selectors.selectActiveSwarm(state),
      boardSwarmId: board?.loaded ? selectedSwarmId : '', boardEntries: board?.entries || [] };
  }
  const feed = liveFeed();
  let dialog, listen, source, score, lanes;
  let position = 0, duration = 0, count = 0, frame = null, lastTick = 0;
  let listening = false, sounding = false, live = false;
  let selection = 0, audioRequest = 0, refreshTimer, inFlight = false, dirty = false;
  let request, menuRequest, swarmId, volume = 50, lastSnapshot;

  function clock(ms) {
    const seconds = Math.floor(ms / 1000);
    const pad = n => String(n).padStart(2, '0');
    const hours = Math.floor(seconds / 3600);
    return (hours ? hours + ':' : '') + pad(Math.floor(seconds / 60) % 60) + ':' + pad(seconds % 60)
      + '.' + Math.floor(ms % 1000 / 100);
  }

  function swarmScore(v) {
    const sw = v.activeSwarm;
    return N.swarmTimeline.build(sw, v.boardSwarmId === sw.swarm_id ? v.boardEntries : []);
  }

  function make(tag, cls, text) {
    const node = document.createElement(tag);
    node.className = cls;
    if (text != null) node.textContent = text;
    return node;
  }

  // Draw once per snapshot. Only the playhead and elapsed clock move between
  // events. Faint future spans show how much of the recorded run is left.
  function draw() {
    const fragment = document.createDocumentFragment();
    lanes = new Map();
    for (const n of score.nodes) {
      const row = make('div', 'replay-row');
      const title = make('div', 'rp-name');
      const label = make('strong', '', n.name);
      label.title = n.name;
      const status = make('span', 'rp-status');
      title.append(label, status);
      const rail = make('div', 'rp-rail');
      row.append(title, rail);
      fragment.append(row);
      lanes.set(n.id, { n, row, rail, status, points: [] });
    }
    const percent = at => Math.max(0, Math.min(100, 100 * (at - score.start) / duration));
    score.events.forEach((e, i) => {
      const lane = lanes.get(e.id);
      const dot = make('button', 'rp-dot');
      dot.type = 'button';
      dot.dataset.kind = e.kind;
      dot.dataset.index = i;
      dot.title = lane.n.name + ' · ' + e.label + ' · ' + clock(e.at - score.start);
      dot.setAttribute('aria-label', dot.title);
      dot.style.left = percent(e.at) + '%';
      lane.points.push({ event: e, index: i, dot });
    });
    for (const lane of lanes.values()) {
      lane.points.forEach(({ event, dot }, i) => {
        if (!event.unknownEnd && ['running', 'waiting'].includes(event.kind)) {
          const from = percent(event.at);
          const to = percent(lane.points[i + 1]?.event.at ?? score.start + duration);
          const bar = make('i', 'rp-bar');
          bar.dataset.kind = event.kind;
          bar.style.setProperty('--left', from + '%');
          bar.style.setProperty('--right', (100 - to) + '%');
          lane.rail.append(bar);
        }
        lane.rail.append(dot);
      });
    }
    el('lanes').replaceChildren(fragment);
    el('seek').max = duration;
  }

  function paint(time, nextCount, force = false) {
    position = Math.max(0, Math.min(duration, time));
    const seek = el('seek');
    seek.value = Math.round(position);
    seek.setAttribute('aria-valuetext', clock(position));
    el('clock').textContent = clock(position) + ' / ' + clock(duration);
    el('lanes').style.setProperty('--rp-progress', (100 * position / duration) + '%');
    if (!force && count === nextCount) return;
    count = nextCount;
    const last = score.events[count - 1];
    let completed = 0, total = 0, running = 0;
    for (const { n, points, row, status } of lanes.values()) {
      let event;
      for (const p of points) {
        if (p.index < count) event = p.event;
        p.dot.classList.toggle('past', p.index < count);
        p.dot.classList.toggle('current', p.index === count - 1);
      }
      if (n.kind !== 'fari' && n.kind !== 'diagnostic') {
        total++;
        if (event?.kind === 'completed') completed++;
        if (event?.kind === 'running' && !event.unknownEnd) running++;
      }
      const label = event?.unknownEnd ? 'End unknown' : event?.kind === 'running' ? 'Running'
        : event?.label || (points.length || n.pending ? 'Pending' : 'No timestamp');
      const text = n.agent ? label + ' · ' + n.agent : label;
      if (status.textContent !== text) status.textContent = text;
      row.dataset.kind = event?.unknownEnd ? 'unknown' : event?.kind || 'pending';
      row.classList.toggle('current', last?.id === n.id);
    }
    const scroll = el('lanes');
    if (last) {
      const row = lanes.get(last.id).row;
      if (row.offsetTop < scroll.scrollTop || row.offsetTop + row.offsetHeight > scroll.scrollTop + scroll.clientHeight)
        scroll.scrollTop = row.offsetTop - scroll.clientHeight * 0.4;
    }
    el('counts').textContent = completed + ' / ' + total + ' completed · ' + running + ' running';
    el('position').textContent = count + ' / ' + score.events.length + ' events';
    el('time').textContent = last ? new Date(last.at).toLocaleTimeString() : '';
    el('time').title = last ? new Date(last.at).toISOString() : '';
    el('event').textContent = last ? lanes.get(last.id).n.name + ' · ' + last.label
      : score.events.length ? 'Start of run' : 'No recorded events yet';
    el('prev').disabled = count === 0;
    el('next').disabled = count === score.events.length;
  }

  function controls() {
    const playing = frame != null;
    el('play').textContent = playing ? 'Pause' : live || (score && position >= duration) ? 'Replay' : 'Play';
    el('live').setAttribute('aria-pressed', String(live));
    el('live').textContent = live ? 'Live' : 'Go live';
    el('live').hidden = !score || !!score.end;
    for (const key of ['play', 'speed', 'seek']) el(key).disabled = !score?.events.length;
  }

  function cue(events) {
    if (!sounding || document.hidden) return;
    events = events.filter(e => e.kind !== 'diagnostic');
    // A mass dispatch can arrive as one snapshot. Reserve a voice for the
    // operation and another for a settlement before playing routine updates.
    if (events.length > 3 && audio.mode?.() !== 'spoken') {
      const op = events.find(e => e.kind === 'fari');
      const done = events.find(e => ['completed', 'failed', 'cancelled'].includes(e.kind));
      if (op) audio.cue(op.kind, op.id, op.op);
      if (done) audio.cue(done.kind, done.id, done.op);
    }
    for (const event of events) audio.cue(event.kind, event.id, event.op);
  }

  function audioButtons() {
    listen.setAttribute('aria-pressed', String(listening));
    listen.querySelector('span').textContent = listening ? 'Listening' : 'Listen';
    el('audio').setAttribute('aria-pressed', String(sounding));
    el('audio').textContent = sounding ? 'Sound on' : 'Sound off';
  }

  async function toggleAudio(outside) {
    const token = ++audioRequest;
    if (sounding) {
      sounding = listening = false;
      lastSnapshot = null;
      audio.disable();
    } else {
      if (!Number(el('volume').value)) {
        el('volume').value = volume;
        audio.setVolume(volume / 100);
      }
      const ready = await audio.enable();
      if (audioRequest !== token) return;
      if (!ready) {
        const msg = 'Audio is unavailable in this browser.';
        if (outside) N.ui.showToast(msg);
        else el('warning').textContent = msg;
        return;
      }
      sounding = true;
      if (outside) {
        listening = true;
        feed.reset();
        lastSnapshot = null;
        sync(view());
        N.ui.showToast('Listening for new tasks, completions and Fari activity.');
      }
    }
    audioButtons();
  }

  function stop() {
    if (frame != null) root.cancelAnimationFrame(frame);
    frame = null;
    audio.stop();
    if (live) {
      if (liveRunId()) {
        selection++;
        request.abort();
        request = new AbortController();
        inFlight = dirty = false;
      }
      live = false;
      clearTimeout(refreshTimer);
      N.syncSseSwarmId?.();
    }
    controls();
  }

  function tick(now) {
    if (frame == null) return;
    // Stretch short jobs enough to see their transitions, preserving the
    // relative timing of concurrent work.
    const fitDuration = Math.max(4000, Math.min(24000, score.events.length * 700));
    const rate = el('speed').value === 'fit' ? duration / fitDuration : Number(el('speed').value);
    const at = Math.min(duration, position + Math.max(0, now - lastTick) * rate);
    lastTick = now;
    const next = countAt(score.events, score.start + at);
    if (next > count) cue(score.events.slice(count, next));
    paint(at, next);
    if (at < duration) frame = root.requestAnimationFrame(tick);
    else {
      frame = null;
      controls();
    }
  }

  function play() {
    if (!score?.events.length || document.hidden) return;
    const wasPlaying = frame != null;
    stop();
    if (wasPlaying) return;
    if (position >= duration) paint(0, 0);
    lastTick = performance.now();
    frame = root.requestAnimationFrame(tick);
    controls();
  }

  function step(n) {
    if (!score) return;
    stop();
    const event = score.events[n - 1];
    paint(event ? event.at - score.start : 0, n);
    if (event) cue([event]);
    controls();
  }

  // A replay owns a frozen snapshot. Live updates can never change a paused
  // selection or trigger a write to the scheduler.
  function load(next, follow) {
    score = next;
    const last = score.events[score.events.length - 1]?.at || score.start;
    duration = Math.max(1, last - score.start, (score.end || (follow ? Date.now() : last)) - score.start);
    if (!score.start) duration = 1;
    draw();
    live = follow && !score.end;
    paint(follow ? duration : 0, follow ? score.events.length : 0, true);
    el('note').textContent = (score.partial ? 'Partial history. Some timestamps or earlier events are missing. ' : '')
      + (source === 'swarm' ? 'Fari notes use public operation codes and task milestones.' : 'Fari notes mark scheduler transitions.')
      + ' Replay is read-only.';
    controls();
  }

  function sync(v) {
    if (!document.hidden) N.recording?.observe(v.activeSwarm?.swarm_id);
    if (!listen || document.hidden || (!dialog.open && !listening)) return;
    if (dialog.open && (source !== 'swarm' || !live)) return;
    const sw = v.activeSwarm;
    if (dialog.open && swarmId !== sw?.swarm_id) {
      stop();
      el('warning').textContent = 'The selected swarm changed. Reopen replay to follow it.';
      return;
    }
    const switching = !sw || (v.selectedSwarmId && v.selectedSwarmId !== sw.swarm_id);
    if (lastSnapshot && (switching || lastSnapshot.sw.swarm_id !== sw.swarm_id)) audio.stop();
    if (switching) {
      feed.reset();
      lastSnapshot = null;
      return;
    }
    // The task snapshot can arrive before the initial board tail. Seed
    // both together so old Fari receipts never sound as new deliveries.
    if (v.boardSwarmId !== sw.swarm_id) return;
    if (lastSnapshot?.sw === sw && lastSnapshot.entries === v.boardEntries) return;
    lastSnapshot = { sw, entries: v.boardEntries };
    const next = swarmScore(v);
    const fresh = feed.update(sw.swarm_id, next.events);
    if (dialog.open) { load(next, true); attachFlight(sw); }
    cue(fresh);
  }

  function liveRunId() { return live && source !== 'swarm' ? source : ''; }

  function refresh(id) {
    if (!liveRunId() || (id && id !== source) || document.hidden) return;
    if (inFlight) { dirty = true; return; }
    clearTimeout(refreshTimer);
    refreshTimer = setTimeout(() => fetchRun(selection, true), 100);
  }

  async function fetchRun(token, follow) {
    if (token !== selection || (follow && !liveRunId())) return;
    inFlight = true;
    try {
      const data = await N.api.fetch('/api/playback/runs/' + encodeURIComponent(source), {signal: request.signal});
      if (token !== selection || (follow && !liveRunId())) return;
      const next = pipeline(data.run);
      if (N.evidence) {
        el('evidence').hidden = !data.run.evidence;
        N.evidence.render(el('evidence'), data.run.evidence ? {type:'pipeline',id:data.run.run_id,...data.run.evidence} : null);
      }
      const fresh = feed.update(source, next.events);
      el('warning').textContent = '';
      load(next, follow);
      if (follow) cue(fresh);
      else play();
      N.syncSseSwarmId?.();
    } catch (err) {
      if (token !== selection || err.name === 'AbortError') return;
      el('warning').textContent = follow ? 'Live update failed. Retrying…' : 'Could not load this run.';
    } finally {
      if (token === selection) {
        inFlight = false;
        if (liveRunId() && !document.hidden) {
          const delay = dirty ? 100 : 3000;
          dirty = false;
          clearTimeout(refreshTimer);
          refreshTimer = setTimeout(() => fetchRun(token, true), delay);
        }
      }
    }
  }

  function attachFlight(sw) {
    if (!N.flightRecorder) return;
    const base = score;
    N.flightRecorder.reset(sw, stop, record => {
      stop();
      const at = score.start + position;
      load(N.flightRecorder.extend(base, record), false);
      paint(at - score.start, countAt(score.events, at), true);
    }, point => {
      stop();
      const i = score.events.findIndex(e => e.kind === 'diagnostic' && e.at === point.at && e.label === point.label);
      if (i >= 0) step(i+1);
      else paint(point.at - score.start, countAt(score.events, point.at), true);
      controls();
    });
  }

  function choose() {
    N.flightRecorder?.reset();
    stop();
    activityView();
    const token = ++selection;
    request?.abort();
    request = new AbortController();
    inFlight = dirty = false;
    feed.reset();
    lastSnapshot = null;
    score = null;
    source = el('source').value;
    el('views').hidden = source !== 'swarm' || !N.recording?.available();
    el('evidence').hidden = true;
    N.evidence?.render(el('evidence'),null);
    el('lanes').replaceChildren();
    for (const key of ['counts', 'time', 'position', 'clock', 'note', 'warning']) el(key).textContent = '';
    el('prev').disabled = el('next').disabled = true;
    el('event').textContent = source ? 'Loading run…' : 'No recorded runs yet';
    controls();
    if (source === 'swarm') {
      const v = view();
      if (!v.activeSwarm || swarmId !== v.activeSwarm.swarm_id) {
        el('event').textContent = 'The selected swarm changed. Reopen replay to follow it.';
        return;
      }
      load(swarmScore(v), false);
      attachFlight(v.activeSwarm);
      play();
    } else if (source && source === N.recording?.adaID) recordingView();
    else if (source) fetchRun(token, false);
  }

  function follow() {
    if (!score) return;
    if (live) return stop();
    stop();
    feed.reset();
    lastSnapshot = null;
    live = true;
    controls();
    N.syncSseSwarmId?.();
    if (source === 'swarm') {
      N.flightRecorder?.reset();
      sync(view());
    }
    else fetchRun(selection, true);
  }

  function activityView() {
    if (!N.recording) return;
    N.recording.close();
    el('activity-view').hidden = false;
    document.getElementById('tape').hidden = true;
    el('recording').setAttribute('aria-pressed','false');
    el('activity').setAttribute('aria-pressed','true');
    audio.setVolume(Number(el('volume').value)/100);
    if (!sounding) audio.disable();
  }

  function recordingView() {
    const id = source === 'swarm' ? swarmId : source === N.recording.adaID ? source : '';
    if (!id || !N.recording.available() || N.recording.opened()) return;
    stop();
    N.flightRecorder?.reset();
    el('activity-view').hidden = true;
    document.getElementById('tape').hidden = false;
    el('recording').setAttribute('aria-pressed','true');
    el('activity').setAttribute('aria-pressed','false');
    N.recording.open(id);
  }

  async function open(target = '') {
    audio.stop();
    dialog.showModal();
    const sw = view().activeSwarm;
    swarmId = sw?.swarm_id;
    const list = el('source');
    list.replaceChildren();
    if (sw) list.add(new Option('Swarm · ' + (sw.title || sw.swarm_id), 'swarm'));
    const canRecord = N.recording?.available();
    const ada = canRecord && target === N.recording.adaID;
    const addAda = () => list.add(new Option('Ada agents', N.recording.adaID));
    if (canRecord && (sw || ada)) addAda();
    if (ada) list.value = target;
    choose();
    if (target === 'swarm' && sw) recordingView();
    if (!sw && !ada) el('event').textContent = 'Loading run history…';
    // Picking Ada while history loads must not cancel the source list.
    const menu = menuRequest = new AbortController();
    let runs;
    try {
      const data = await N.api.fetch('/api/playback/runs', {signal: menu.signal});
      runs = data.runs || [];
    } catch (err) {
      if (err.name === 'AbortError') return;
    }
    if (menu !== menuRequest) return;
    for (const run of runs || []) {
      const name = run.pipeline_name || run.run_id;
      list.add(new Option(name + ' · ' + run.status + ' · ' + new Date(run.created_at).toLocaleString(), run.run_id));
    }
    // Preserve the newest run as the default when no swarm is selected.
    if (!sw && !ada) {
      if (canRecord) addAda();
      choose();
    }
    if (!runs) el('warning').textContent = 'Pipeline history is unavailable.';
  }

  function close() {
    N.flightRecorder?.reset();
    selection++;
    audioRequest++;
    menuRequest?.abort();
    menuRequest = null;
    request?.abort();
    stop();
    activityView();
    N.evidence?.render(el('evidence'),null);
    score = lanes = null;
    el('lanes').replaceChildren();
    sounding = listening;
    if (!sounding) audio.disable();
    audioButtons();
    feed.reset();
    lastSnapshot = null;
    sync(view());
  }

  function bind() {
    dialog = document.getElementById('replay');
    listen = document.getElementById('listen-live');
    if (!dialog || !listen) return;
    if (N.soundPicker) {
      const style = N.soundPicker.bind(mode => {
        audio.setMode(mode);
        N.recording?.soundChanged?.();
      });
      audio.setMode(style);
    }
    listen.onclick = () => toggleAudio(true);
    el('open').onclick = () => open();
    if (N.recording) {
      N.recording.bind();
      const ada = document.getElementById('listen-ada');
      ada.hidden = !N.recording.available();
      ada.onclick = () => open(N.recording.adaID);
      document.getElementById('record-live').onclick = () => open('swarm');
      el('recording').onclick = recordingView;
      el('activity').onclick = () => { if (N.recording.opened()) choose(); };
    }
    dialog.addEventListener('close', close);
    el('play').onclick = play;
    el('live').onclick = follow;
    el('prev').onclick = () => step(Math.max(0, count - 1));
    el('next').onclick = () => step(Math.min(score.events.length, count + 1));
    el('lanes').onclick = e => {
      const index = e.target.closest('.rp-dot')?.dataset.index;
      if (index != null) step(Number(index) + 1);
    };
    el('seek').oninput = e => {
      stop();
      const at = Number(e.target.value);
      paint(at, countAt(score.events, score.start + at));
      controls();
    };
    el('source').onchange = choose;
    el('audio').onclick = () => toggleAudio(false);
    el('volume').oninput = e => {
      const level = Number(e.target.value);
      if (level) volume = level;
      audio.setVolume(level / 100);
      if (!level && sounding) toggleAudio(false);
    };
    function hide() {
      feed.reset();
      lastSnapshot = null;
      if (dialog.open) stop();
      audio.stop();
    }
    document.addEventListener('visibilitychange', () => { if (document.hidden) hide(); });
    root.addEventListener('pagehide', hide);
    if (root.location?.hash === '#ada-agents' && N.recording?.available()) open(N.recording.adaID);
  }

  N.runPlayback = { bind, liveRunId, refresh, sync };
})(window);
