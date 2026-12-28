(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const { pipeline, countAt, liveFeed } = N.playbackTimeline;
  const audio = N.listenAudio;
  let els = Object.create(null);
  const el = id => els[id] || (els[id] = document.getElementById('replay-' + id));
  const isOccluded = () => Boolean(document.hidden || N.api?.isHostOccluded?.());
  const replayTimeFmt = typeof Intl !== 'undefined' && typeof Intl.DateTimeFormat === 'function'
    ? new Intl.DateTimeFormat(undefined, { hour: 'numeric', minute: '2-digit', second: '2-digit' })
    : null;
  const replayMenuFmt = typeof Intl !== 'undefined' && typeof Intl.DateTimeFormat === 'function'
    ? new Intl.DateTimeFormat(undefined, { dateStyle: 'short', timeStyle: 'short' })
    : null;

  function formatClockTime(ms) {
    if (!Number.isFinite(ms)) return '';
    if (replayTimeFmt) {
      try { return replayTimeFmt.format(ms); } catch (_) {}
    }
    return new Date(ms).toLocaleTimeString();
  }
  function formatMenuTime(iso) {
    const d = new Date(iso);
    if (replayMenuFmt && Number.isFinite(d.getTime())) {
      try { return replayMenuFmt.format(d); } catch (_) {}
    }
    return d.toLocaleString();
  }
  function makeController() {
    if (typeof AbortController === 'function') return new AbortController();
    const listeners = [];
    const signal = {
      aborted: false,
      addEventListener(type, fn) { if (type === 'abort' && typeof fn === 'function') listeners.push(fn); },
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
  let laneOrder = [], pointList = [], prevCurrentLane = null;
  let completedCount = 0, runningCount = 0, totalNonFari = 0;
  let position = 0, duration = 0, count = 0, frame = null, lastTick = 0;
  let listening = false, sounding = false, live = false, resumeLiveOnShow = false;
  let selection = 0, audioRequest = 0, refreshTimer = null, inFlight = false, dirty = false;
  let request, menuRequest, swarmId, volume = 50, lastSnapshot;
  let swarmDomTimer = null, pendingSwarmScore = null, pendingSwarm = null, lastSwarmDomAt = 0;
  let overlayEl = null, playheadEl = null, veilEl = null, overlayMounted = false;
  let lanesObserver = null, lanesViewH = 0, lanesScrollTop = 0, lanesHeightRaf = null, pendingFirstRow = null, rowH = 52, rowHMeasured = false;
  let wasOccluded = false;

  let prevSeekMax, prevSeekVal, prevClockAt, prevClockText, prevProgressPct = '';
  let prevCountsText, prevPosText, prevTimeText, prevTimeTitle, prevEventText, prevPrevDis, prevNextDis;
  let prevNoteText, prevPlayText, prevLivePressed, prevLiveText, prevLiveHidden, prevCtrlDis;

  function resetPaintCache() {
    prevSeekMax = prevSeekVal = prevClockAt = prevClockText = undefined;
    prevProgressPct = '';
    prevCountsText = prevPosText = prevTimeText = prevTimeTitle = prevEventText = undefined;
    prevPrevDis = prevNextDis = undefined;
  }

  function clearScoreState() {
    if (lanes) lanes.clear();
    lanes = null;
    laneOrder = [];
    pointList = [];
    prevCurrentLane = null;
    completedCount = runningCount = totalNonFari = 0;
    count = 0;
    overlayMounted = false;
    resetPaintCache();
  }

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

  function ensureOverlay(lanesEl) {
    if (!overlayEl) {
      overlayEl = make('div', 'rp-overlay');
      overlayEl.setAttribute('aria-hidden', 'true');
      const spacer = make('div', 'rp-spacer');
      const track = make('div', 'rp-track');
      veilEl = make('div', 'rp-future-veil');
      playheadEl = make('div', 'rp-playhead');
      track.append(veilEl, playheadEl);
      overlayEl.append(spacer, track);
    }
    if (!overlayMounted) {
      lanesEl.append(overlayEl);
      overlayMounted = true;
    }
  }

  function syncLanesHeight(lanesEl, measuredH) {
    if (!lanesEl) return;
    const h = measuredH > 0 ? measuredH : lanesEl.clientHeight;
    if (h > 0 && h !== lanesViewH) {
      lanesViewH = h;
      lanesEl.style?.setProperty?.('--rp-view-h', lanesViewH + 'px');
    }
  }

  function scheduleLanesHeight(lanesEl, firstRowEl) {
    if (!lanesEl) return;
    if (firstRowEl && !rowHMeasured) pendingFirstRow = firstRowEl;
    if (typeof root.requestAnimationFrame !== 'function') {
      if (!rowHMeasured && pendingFirstRow && pendingFirstRow.offsetHeight > 0) {
        rowH = pendingFirstRow.offsetHeight;
        rowHMeasured = true;
      }
      pendingFirstRow = null;
      syncLanesHeight(lanesEl);
      return;
    }
    if (lanesHeightRaf != null) return;
    lanesHeightRaf = root.requestAnimationFrame(() => {
      lanesHeightRaf = null;
      if (!rowHMeasured && pendingFirstRow && pendingFirstRow.offsetHeight > 0) {
        rowH = pendingFirstRow.offsetHeight;
        rowHMeasured = true;
      }
      pendingFirstRow = null;
      if (lanesViewH <= 0 || !lanesObserver) syncLanesHeight(lanesEl);
    });
  }

  // Keyed diff against existing lanes/dots/bars so live snapshots never tear
  // down and recreate the entire timeline DOM.
  function draw() {
    const lanesEl = el('lanes');
    if (!score?.nodes?.length) {
      clearScoreState();
      lanesEl.replaceChildren();
      if (prevSeekMax !== duration) { prevSeekMax = duration; el('seek').max = duration; }
      return;
    }
    if (!lanes) lanes = new Map();
    ensureOverlay(lanesEl);

    const eventsById = new Map();
    for (let i = 0; i < score.events.length; i++) {
      const e = score.events[i];
      let arr = eventsById.get(e.id);
      if (!arr) { arr = []; eventsById.set(e.id, arr); }
      arr.push({ event: e, index: i });
    }
    pointList = new Array(score.events.length);

    const nextIds = new Set();
    for (let i = 0; i < score.nodes.length; i++) nextIds.add(score.nodes[i].id);
    for (const [id, lane] of lanes) {
      if (!nextIds.has(id)) {
        if (prevCurrentLane === lane) prevCurrentLane = null;
        lane.row.remove?.();
        lanes.delete(id);
      }
    }

    const percent = at => Math.max(0, Math.min(100, 100 * (at - score.start) / duration));
    const newRows = [];
    let orderMatches = laneOrder.length <= score.nodes.length;
    if (orderMatches) {
      for (let i = 0; i < laneOrder.length; i++) {
        if (score.nodes[i]?.id !== laneOrder[i]) { orderMatches = false; break; }
      }
    }

    let firstRowEl = null;
    for (let ni = 0; ni < score.nodes.length; ni++) {
      const n = score.nodes[ni];
      let lane = lanes.get(n.id);
      if (!lane) {
        const row = make('div', 'replay-row');
        const title = make('div', 'rp-name');
        const label = make('strong', '', n.name);
        label.title = n.name;
        const status = make('span', 'rp-status');
        title.append(label, status);
        const rail = make('div', 'rp-rail');
        row.append(title, rail);
        lane = {
          id: n.id, n, row, labelEl: label, status, rail,
          points: [], bars: [], rowIndex: ni, activeIdx: -1,
          curKind: '', statusText: undefined, nameText: n.name,
          countedCompleted: false, countedRunning: false,
        };
        lanes.set(n.id, lane);
        newRows.push(row);
      } else {
        lane.n = n;
        lane.rowIndex = ni;
        if (lane.nameText !== n.name) {
          lane.nameText = n.name;
          lane.labelEl.textContent = n.name;
          lane.labelEl.title = n.name;
        }
      }
      if (!firstRowEl) firstRowEl = lane.row;

      const laneEvents = eventsById.get(n.id);
      const evLen = laneEvents ? laneEvents.length : 0;
      for (let k = 0; k < evLen; k++) {
        const { event: e, index: gi } = laneEvents[k];
        const leftStr = percent(e.at) + '%';
        const idxStr = String(gi);
        let pt = lane.points[k];
        if (!pt) {
          const dot = make('button', 'rp-dot');
          dot.type = 'button';
          pt = { event: e, index: gi, dot, kind: '', idxStr: '', key: '', at: -1, start: -1, left: '' };
          lane.points.push(pt);
          lane.rail.append(dot);
        } else {
          pt.event = e;
          pt.index = gi;
        }
        if (pt.kind !== e.kind) { pt.kind = e.kind; pt.dot.dataset.kind = e.kind; }
        if (pt.idxStr !== idxStr) { pt.idxStr = idxStr; pt.dot.dataset.index = idxStr; }
        if (pt.key !== e.key || pt.at !== e.at || pt.start !== score.start) {
          pt.key = e.key; pt.at = e.at; pt.start = score.start;
          const title = n.name + ' · ' + e.label + ' · ' + clock(e.at - score.start);
          pt.dot.title = title;
          pt.dot.setAttribute('aria-label', title);
        }
        if (pt.left !== leftStr) { pt.left = leftStr; pt.dot.style.left = leftStr; }
        pointList[gi] = { event: e, dot: pt.dot, lane };
      }
      if (lane.points.length > evLen) {
        for (let k = evLen; k < lane.points.length; k++) lane.points[k].dot.remove?.();
        lane.points.length = evLen;
      }

      let bi = 0;
      for (let k = 0; k < evLen; k++) {
        const e = laneEvents[k].event;
        if (e.unknownEnd || (e.kind !== 'running' && e.kind !== 'waiting')) continue;
        const from = percent(e.at);
        const to = percent(laneEvents[k + 1]?.event.at ?? score.start + duration);
        const leftStr = from + '%';
        const widthStr = Math.max(0, to - from) + '%';
        let barObj = lane.bars[bi];
        if (!barObj) {
          const bar = make('i', 'rp-bar');
          barObj = { bar, kind: '', left: '', width: '' };
          lane.bars.push(barObj);
          lane.rail.append(bar);
        }
        if (barObj.kind !== e.kind) { barObj.kind = e.kind; barObj.bar.dataset.kind = e.kind; }
        if (barObj.left !== leftStr) { barObj.left = leftStr; barObj.bar.style.left = leftStr; }
        if (barObj.width !== widthStr) { barObj.width = widthStr; barObj.bar.style.width = widthStr; }
        bi++;
      }
      if (lane.bars.length > bi) {
        for (let k = bi; k < lane.bars.length; k++) lane.bars[k].bar.remove?.();
        lane.bars.length = bi;
      }
    }

    if (orderMatches) {
      if (newRows.length) lanesEl.append(...newRows);
    } else if (typeof lanesEl.insertBefore === 'function') {
      let afterNode = null;
      for (let i = score.nodes.length - 1; i >= 0; i--) {
        const row = lanes.get(score.nodes[i].id).row;
        if (row.parentNode !== lanesEl || row.nextSibling !== afterNode) {
          lanesEl.insertBefore(row, afterNode);
        }
        afterNode = row;
      }
    } else if (newRows.length) {
      lanesEl.append(...newRows);
    }

    laneOrder = score.nodes.map(n => n.id);
    if (lanesViewH <= 0 || (!rowHMeasured && firstRowEl)) {
      scheduleLanesHeight(lanesEl, firstRowEl);
    }
    if (prevSeekMax !== duration) {
      prevSeekMax = duration;
      el('seek').max = duration;
    }
  }

  function applyLaneState(lane, event) {
    const isComp = event?.kind === 'completed';
    const isRun = event?.kind === 'running' && !event?.unknownEnd;
    if (lane.n.kind !== 'fari' && lane.n.kind !== 'diagnostic') {
      completedCount += (isComp ? 1 : 0) - (lane.countedCompleted ? 1 : 0);
      runningCount += (isRun ? 1 : 0) - (lane.countedRunning ? 1 : 0);
      lane.countedCompleted = isComp;
      lane.countedRunning = isRun;
    }
    const label = event?.unknownEnd ? 'End unknown' : event?.kind === 'running' ? 'Running'
      : event?.label || (lane.points.length || lane.n.pending ? 'Pending' : 'No timestamp');
    const text = lane.n.agent ? label + ' · ' + lane.n.agent : label;
    if (lane.statusText !== text) { lane.statusText = text; lane.status.textContent = text; }
    const kind = event?.unknownEnd ? 'unknown' : event?.kind || 'pending';
    if (lane.curKind !== kind) { lane.curKind = kind; lane.row.dataset.kind = kind; }
  }

  function paint(time, nextCount, force = false) {
    position = Math.max(0, Math.min(duration, time));
    const seek = el('seek');
    const rounded = Math.round(position);
    if (prevSeekVal !== rounded) { prevSeekVal = rounded; seek.value = rounded; }
    const clockStr = clock(position);
    if (prevClockAt !== clockStr) { prevClockAt = clockStr; seek.setAttribute('aria-valuetext', clockStr); }
    const fullClock = clockStr + ' / ' + clock(duration);
    if (prevClockText !== fullClock) { prevClockText = fullClock; el('clock').textContent = fullClock; }
    const frac = Math.max(0, Math.min(1, position / duration));
    const pct = (frac * 100).toFixed(3);
    if (prevProgressPct !== pct) {
      prevProgressPct = pct;
      if (playheadEl?.style) playheadEl.style.transform = 'translate3d(' + pct + '%, 0, 0)';
      if (veilEl?.style) veilEl.style.transform = 'scaleX(' + (1 - frac).toFixed(4) + ')';
    }
    if (!force && count === nextCount) return;

    const prevCount = count;
    count = nextCount;
    if (!lanes) return;

    if (force || Math.abs(count - prevCount) > 64) {
      completedCount = 0;
      runningCount = 0;
      totalNonFari = 0;
      for (const lane of lanes.values()) {
        lane.countedCompleted = false;
        lane.countedRunning = false;
        if (lane.n.kind !== 'fari' && lane.n.kind !== 'diagnostic') totalNonFari++;
        let event = null, activeIdx = -1;
        for (let i = 0; i < lane.points.length; i++) {
          const p = lane.points[i];
          const isPast = p.index < count;
          if (isPast) { event = p.event; activeIdx = p.index; }
          p.dot.classList.toggle('past', isPast);
          p.dot.classList.toggle('current', p.index === count - 1);
        }
        lane.activeIdx = activeIdx;
        applyLaneState(lane, event);
      }
    } else {
      if (prevCount > 0) pointList[prevCount - 1]?.dot.classList.toggle('current', false);
      if (count > prevCount) {
        for (let idx = prevCount; idx < count; idx++) {
          const entry = pointList[idx];
          if (!entry) continue;
          entry.dot.classList.toggle('past', true);
          entry.lane.activeIdx = idx;
          applyLaneState(entry.lane, entry.event);
        }
      } else if (count < prevCount) {
        const touched = new Set();
        for (let idx = count; idx < prevCount; idx++) {
          const entry = pointList[idx];
          if (!entry) continue;
          entry.dot.classList.toggle('past', false);
          touched.add(entry.lane);
        }
        for (const lane of touched) {
          let lo = 0, hi = lane.points.length;
          while (lo < hi) {
            const mid = (lo + hi) >>> 1;
            if (lane.points[mid].index < count) lo = mid + 1;
            else hi = mid;
          }
          const pt = lo > 0 ? lane.points[lo - 1] : null;
          lane.activeIdx = pt ? pt.index : -1;
          applyLaneState(lane, pt ? pt.event : null);
        }
      }
      if (count > 0) pointList[count - 1]?.dot.classList.toggle('current', true);
    }

    const last = score.events[count - 1];
    const nextCurrentLane = last ? lanes.get(last.id) : null;
    if (prevCurrentLane && prevCurrentLane !== nextCurrentLane) {
      prevCurrentLane.row.classList.toggle('current', false);
    }
    if (nextCurrentLane && (force || nextCurrentLane !== prevCurrentLane)) {
      nextCurrentLane.row.classList.toggle('current', true);
    }
    prevCurrentLane = nextCurrentLane;

    if (nextCurrentLane) {
      const scroll = el('lanes');
      const vh = lanesViewH;
      if (vh > 0) {
        const top = nextCurrentLane.rowIndex * rowH;
        const bottom = top + rowH;
        const curTop = lanesScrollTop;
        if (top < curTop || bottom > curTop + vh) {
          const target = Math.max(0, top - vh * 0.4);
          lanesScrollTop = target;
          scroll.scrollTop = target;
        }
      }
    }

    const countsText = completedCount + ' / ' + totalNonFari + ' completed · ' + runningCount + ' running';
    if (prevCountsText !== countsText) { prevCountsText = countsText; el('counts').textContent = countsText; }
    const posText = count + ' / ' + score.events.length + ' events';
    if (prevPosText !== posText) { prevPosText = posText; el('position').textContent = posText; }
    const timeText = last ? (last._timeStr || (last._timeStr = formatClockTime(last.at))) : '';
    if (prevTimeText !== timeText) { prevTimeText = timeText; el('time').textContent = timeText; }
    const timeTitle = last ? (last._isoStr || (last._isoStr = new Date(last.at).toISOString())) : '';
    if (prevTimeTitle !== timeTitle) { prevTimeTitle = timeTitle; el('time').title = timeTitle; }
    const evText = last ? (nextCurrentLane ? nextCurrentLane.n.name : last.id) + ' · ' + last.label
      : score.events.length ? 'Start of run' : 'No recorded events yet';
    if (prevEventText !== evText) { prevEventText = evText; el('event').textContent = evText; }
    const prevDis = count === 0;
    if (prevPrevDis !== prevDis) { prevPrevDis = prevDis; el('prev').disabled = prevDis; }
    const nextDis = count === score.events.length;
    if (prevNextDis !== nextDis) { prevNextDis = nextDis; el('next').disabled = nextDis; }
  }

  function controls() {
    const playing = frame != null;
    const playText = playing ? 'Pause' : live || (score && position >= duration) ? 'Replay' : 'Play';
    if (prevPlayText !== playText) { prevPlayText = playText; el('play').textContent = playText; }
    const liveStr = String(live);
    if (prevLivePressed !== liveStr) { prevLivePressed = liveStr; el('live').setAttribute('aria-pressed', liveStr); }
    const liveText = live ? 'Live' : 'Go live';
    if (prevLiveText !== liveText) { prevLiveText = liveText; el('live').textContent = liveText; }
    const liveHidden = !score || !!score.end;
    if (prevLiveHidden !== liveHidden) { prevLiveHidden = liveHidden; el('live').hidden = liveHidden; }
    const dis = !score?.events.length;
    if (prevCtrlDis !== dis) {
      prevCtrlDis = dis;
      el('play').disabled = dis;
      el('speed').disabled = dis;
      el('seek').disabled = dis;
      N.picker?.sync?.(el('speed'));
    }
  }

  function cue(events) {
    if (!sounding || !events?.length || isOccluded()) return;
    events = events.filter(e => e.kind !== 'diagnostic');
    if (!events.length) return;
    if (audio.mode?.() === 'spoken') {
      for (let i = 0; i < events.length; i++) {
        const event = events[i];
        audio.cue(event.kind, event.id, event.op);
      }
      return;
    }
    // A mass dispatch can arrive as one snapshot. Reserve a voice for the
    // operation and another for a settlement before playing routine updates,
    // without double-cueing or spinning past 3 saturated voices.
    const cued = new Set();
    let remaining = 3;
    if (events.length > 3) {
      const op = events.find(e => e.kind === 'fari');
      const done = events.find(e => e.kind === 'completed' || e.kind === 'failed' || e.kind === 'cancelled');
      if (op) { audio.cue(op.kind, op.id, op.op); cued.add(op); remaining--; }
      if (done && !cued.has(done)) { audio.cue(done.kind, done.id, done.op); cued.add(done); remaining--; }
    }
    for (let i = 0; i < events.length && remaining > 0; i++) {
      const event = events[i];
      if (cued.has(event)) continue;
      cued.add(event);
      audio.cue(event.kind, event.id, event.op);
      remaining--;
    }
  }

  function audioButtons() {
    listen.setAttribute('aria-pressed', String(listening));
    listen.querySelector('span').textContent = listening ? 'Listening' : 'Listen';
    el('audio').setAttribute('aria-pressed', String(sounding));
    el('audio').textContent = sounding ? 'Sound on' : 'Sound off';
  }

  function triggerBoardSync(sw) {
    if (!sw) return;
    const fn = N.swarm?.syncBoardForActiveSwarm || N._swarmInternals?.syncBoardForActiveSwarm;
    if (typeof fn === 'function') {
      Promise.resolve(fn(sw)).then(() => {
        if (isListening()) sync(view());
      }).catch(() => {});
    } else if (typeof N.swarm?.refresh === 'function') {
      Promise.resolve(N.swarm.refresh({ background: true, immediate: true })).catch(() => {});
    }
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
        const v = view();
        sync(v);
        if (v.activeSwarm && v.boardSwarmId !== v.activeSwarm.swarm_id) {
          triggerBoardSync(v.activeSwarm);
        }
        N.ui.showToast('Listening for new tasks, completions and Fari activity.');
      }
    }
    audioButtons();
  }

  function clearSwarmDomTimer() {
    if (swarmDomTimer) {
      clearTimeout(swarmDomTimer);
      swarmDomTimer = null;
    }
    pendingSwarmScore = null;
    pendingSwarm = null;
  }

  function stop() {
    if (frame != null) root.cancelAnimationFrame(frame);
    frame = null;
    audio.stop();
    clearSwarmDomTimer();
    if (live) {
      if (liveRunId()) {
        selection++;
        request?.abort();
        request = makeController();
        inFlight = dirty = false;
      }
      live = false;
      clearTimeout(refreshTimer);
      refreshTimer = null;
      N.syncSseSwarmId?.();
    }
    controls();
  }

  function tick(now) {
    if (frame == null || isOccluded()) return;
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
    if (!score?.events.length || isOccluded()) return;
    resumeLiveOnShow = false;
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
    resumeLiveOnShow = false;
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
    const noteText = (score.partial ? 'Partial history. Some timestamps or earlier events are missing. ' : '')
      + (source === 'swarm' ? 'Fari notes use public operation codes and task milestones.' : 'Fari notes mark scheduler transitions.')
      + ' Replay is read-only.';
    if (prevNoteText !== noteText) { prevNoteText = noteText; el('note').textContent = noteText; }
    controls();
  }

  function scheduleSwarmLoad(next, sw) {
    const now = Date.now();
    if (!score || !lastSwarmDomAt || (now - lastSwarmDomAt) >= 200) {
      clearSwarmDomTimer();
      lastSwarmDomAt = now;
      load(next, true);
      attachFlight(sw);
      return;
    }
    pendingSwarmScore = next;
    pendingSwarm = sw;
    if (!swarmDomTimer) {
      swarmDomTimer = setTimeout(() => {
        swarmDomTimer = null;
        if (!dialog?.open || source !== 'swarm' || !live || isOccluded() || !pendingSwarmScore) return;
        const latest = pendingSwarmScore;
        const latestSw = pendingSwarm;
        pendingSwarmScore = null;
        pendingSwarm = null;
        lastSwarmDomAt = Date.now();
        load(latest, true);
        attachFlight(latestSw);
      }, Math.max(16, 200 - (now - lastSwarmDomAt)));
    }
  }

  function sync(v) {
    if (!isOccluded()) N.recording?.observe(v.activeSwarm?.swarm_id);
    if (!listen || isOccluded() || (!dialog.open && !listening)) return;
    if (dialog.open && !listening && (source !== 'swarm' || !live)) return;
    const sw = v.activeSwarm;
    if (dialog.open && source === 'swarm' && live && swarmId !== sw?.swarm_id) {
      resumeLiveOnShow = false;
      stop();
      el('warning').textContent = 'The selected swarm changed. Reopen replay to follow it.';
      if (!listening) return;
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
    if (dialog.open && source === 'swarm' && live) scheduleSwarmLoad(next, sw);
    cue(fresh);
  }

  function liveRunId() { return live && source !== 'swarm' ? source : ''; }
  function isListening() { return listening || (!!dialog?.open && source === 'swarm' && live); }

  function refresh(id) {
    if (!liveRunId() || (id && id !== source) || isOccluded()) return;
    if (inFlight) { dirty = true; return; }
    clearTimeout(refreshTimer);
    refreshTimer = setTimeout(() => fetchRun(selection, true), 200);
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
        if (liveRunId() && !isOccluded()) {
          const delay = dirty ? 200 : 3000;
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
    resumeLiveOnShow = false;
    N.flightRecorder?.reset();
    stop();
    activityView();
    const token = ++selection;
    request?.abort();
    request = makeController();
    inFlight = dirty = false;
    feed.reset();
    lastSnapshot = null;
    score = null;
    clearScoreState();
    lastSwarmDomAt = 0;
    source = el('source').value;
    el('views').hidden = source !== 'swarm' || !N.recording?.available();
    el('evidence').hidden = true;
    N.evidence?.render(el('evidence'),null);
    el('lanes').replaceChildren();
    for (const key of ['counts', 'time', 'position', 'clock', 'note', 'warning']) el(key).textContent = '';
    prevNoteText = undefined;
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
    if (live) {
      resumeLiveOnShow = false;
      return stop();
    }
    resumeLiveOnShow = false;
    stop();
    feed.reset();
    lastSnapshot = null;
    lastSwarmDomAt = 0;
    live = true;
    controls();
    N.syncSseSwarmId?.();
    if (source === 'swarm') {
      N.flightRecorder?.reset();
      const v = view();
      sync(v);
      if (v.activeSwarm && v.boardSwarmId !== v.activeSwarm.swarm_id) {
        triggerBoardSync(v.activeSwarm);
      }
    } else fetchRun(selection, true);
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
    N.picker?.sync?.(list);
    choose();
    if (target === 'swarm' && sw) recordingView();
    if (!sw && !ada) el('event').textContent = 'Loading run history…';
    // Picking Ada while history loads must not cancel the source list.
    const menu = menuRequest = makeController();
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
      list.add(new Option(name + ' · ' + run.status + ' · ' + formatMenuTime(run.created_at), run.run_id));
    }
    // Preserve the newest run as the default when no swarm is selected.
    if (!sw && !ada) {
      if (canRecord) addAda();
      choose();
    }
    N.picker?.sync?.(list);
    if (!runs) el('warning').textContent = 'Pipeline history is unavailable.';
  }

  function close() {
    N.flightRecorder?.reset();
    selection++;
    audioRequest++;
    resumeLiveOnShow = false;
    menuRequest?.abort();
    menuRequest = null;
    request?.abort();
    stop();
    activityView();
    N.evidence?.render(el('evidence'),null);
    score = null;
    clearScoreState();
    lastSwarmDomAt = 0;
    el('lanes').replaceChildren();
    sounding = listening;
    if (!sounding) audio.disable();
    audioButtons();
    feed.reset();
    lastSnapshot = null;
    sync(view());
  }

  let unbindLifecycle = null;

  function bind() {
    if (unbindLifecycle) {
      unbindLifecycle();
      unbindLifecycle = null;
    }
    els = Object.create(null);
    prevNoteText = prevPlayText = prevLivePressed = prevLiveText = prevLiveHidden = prevCtrlDis = undefined;
    resetPaintCache();
    if (lanesHeightRaf != null && typeof root.cancelAnimationFrame === 'function') root.cancelAnimationFrame(lanesHeightRaf);
    lanesHeightRaf = null;
    pendingFirstRow = null;
    lanesViewH = 0;
    lanesScrollTop = 0;
    if (lanesObserver) { lanesObserver.disconnect(); lanesObserver = null; }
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
    const lanesEl = el('lanes');
    if (lanesEl) {
      if (typeof ResizeObserver === 'function' && lanesEl.nodeType) {
        lanesObserver = new ResizeObserver(entries => {
          const h = entries?.[0]?.contentRect?.height || 0;
          syncLanesHeight(lanesEl, h);
        });
        lanesObserver.observe(lanesEl);
      }
      lanesScrollTop = Number(lanesEl.scrollTop) || 0;
      lanesEl.onscroll = () => { lanesScrollTop = Number(lanesEl.scrollTop) || 0; };
      lanesEl.onclick = e => {
        const index = e.target.closest('.rp-dot')?.dataset.index;
        if (index != null) step(Number(index) + 1);
      };
    }
    el('seek').oninput = e => {
      resumeLiveOnShow = false;
      stop();
      const at = Number(e.target.value);
      paint(at, countAt(score.events, score.start + at));
      controls();
    };
    el('source').onchange = choose;
    N.picker?.scan?.(el('source')?.closest?.('dialog') || document.getElementById('replay') || document);
    el('audio').onclick = () => toggleAudio(false);
    el('volume').oninput = e => {
      const level = Number(e.target.value);
      if (level) volume = level;
      audio.setVolume(level / 100);
      if (!level && sounding) toggleAudio(false);
    };
    function hide() {
      if (dialog?.open && live) resumeLiveOnShow = true;
      feed.reset();
      lastSnapshot = null;
      if (dialog?.open) stop();
      audio.stop();
    }
    function handleVisibility() {
      const occ = isOccluded();
      if (occ === wasOccluded) return;
      wasOccluded = occ;
      if (occ) {
        hide();
      } else {
        if (dialog?.open && resumeLiveOnShow && source && !live) {
          resumeLiveOnShow = false;
          follow();
        } else if (listening) {
          sync(view());
        }
      }
    }
    const onPageHide = () => { resumeLiveOnShow = false; hide(); };
    wasOccluded = isOccluded();
    document.addEventListener('visibilitychange', handleVisibility);
    root.addEventListener('nectere:host-visibility', handleVisibility);
    root.addEventListener('pagehide', onPageHide);
    unbindLifecycle = () => {
      dialog?.removeEventListener?.('close', close);
      document.removeEventListener?.('visibilitychange', handleVisibility);
      root.removeEventListener?.('nectere:host-visibility', handleVisibility);
      root.removeEventListener?.('pagehide', onPageHide);
    };
    if (N.runPlayback) N.runPlayback._bound = true;
    if (root.location?.hash === '#ada-agents' && N.recording?.available()) open(N.recording.adaID);
  }

  N.runPlayback = { bind, liveRunId, refresh, sync, isListening };
})(window);
