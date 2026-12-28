(function () {
  'use strict';

  const SpeechRec = window.SpeechRecognition || window.webkitSpeechRecognition || null;

  const state = {
    swarmId: '',
    swarm: null,
    draftEdits: [],
    draftPreview: null,
    hudSurface: null,
    lastMetrics: {
      voiceToFrame: '—',
      frameToDag: '—',
      paintMs: '—',
      seq: '0',
      backend: 'ada.containerlabs.io',
      status: 'Ready · Select or seed a swarm',
      badge: 'fari/stream/v1 · idle',
    },
    audioCtx: null,
    micStream: null,
    micOpening: null,
    micIdleTimer: 0,
    analyser: null,
    meterBuf: null,
    meterRAF: 0,
    recorder: null,
    recording: false,
    vadEnabled: false,
    vadSpeaking: false,
    vadSilenceStart: 0,
    liveRec: null,
    liveActive: false,
    pttRec: null,
    draining: null,
    review: null,
    pttAudioStarted: false,
    pttPartInterval: 0,
    turnGen: 0,
    lastInterimSent: '',
    lastInterimAt: 0,
    partTimer: null,
    localSTT: false,
    pcmNode: null,
    pcmSink: null,
    pcmRecording: false,
    pcmChunks: [],
    pcmSamples: 0,
    pcmSumSq: 0,
    pcmLeft: 0,
    pcmAcc: 0,
    pcmGen: undefined,
    pcmSwarm: '',
    pcmLastSamples: 0,
    pcmPartInFlight: false,
    lastSeqBySwarm: {},
    lastSwarmAppliedAt: 0,
    sse: null,
  };

  const els = {
    swarmSelect: document.getElementById('swarm-select'),
    btnSeed: document.getElementById('btn-seed'),
    voiceMode: document.getElementById('voice-mode'),
    adaModel: document.getElementById('ada-model'),
    adaKey: document.getElementById('ada-key'),
    hudHost: document.getElementById('fari-hud-host'),
    dagSvg: document.getElementById('dag-svg'),
    pausedBanner: document.getElementById('paused-banner'),
    liveCaption: document.getElementById('live-caption'),
    previewBanner: document.getElementById('preview-banner'),
    btnLive: document.getElementById('btn-live'),
    review: document.getElementById('voice-review'),
    reviewDetail: document.getElementById('review-detail'),
    reviewConfirm: document.getElementById('review-confirm'),
    reviewDiscard: document.getElementById('review-discard'),
    btnPtt: document.getElementById('btn-ptt'),
    btnVad: document.getElementById('btn-vad'),
    micMeter: document.getElementById('mic-meter'),
    chkHideSup: document.getElementById('chk-hide-sup'),
    chkChime: document.getElementById('chk-chime'),
    cmdInput: document.getElementById('cmd-input'),
    btnSend: document.getElementById('btn-send'),
    btnCancel: document.getElementById('btn-cancel'),
    frameLog: document.getElementById('frame-log'),
    sseState: document.getElementById('sse-state'),
  };

  if (!SpeechRec) {
    els.voiceMode.value = 'ada_audio';
    els.btnLive.textContent = 'Live Stream (Chrome/Safari only)';
    els.btnLive.disabled = true;
  }

  function authHeaders(extra) {
    const h = Object.assign({}, extra || {});
    const k = (els.adaKey.value || '').trim();
    if (k) h['X-Ada-Api-Key'] = k;
    return h;
  }

  // --- Compiled Fari 4 HUD surface (fariui/surfaces/voicehud) ---
  async function initFariHUD() {
    try {
      const res = await fetch('/assets/fari/voice-hud.v2.json');
      if (!res.ok) return;
      const plan = await res.json();
      if (window.__nectere && window.__nectere.fariSurface) {
        state.hudSurface = window.__nectere.fariSurface.mount(els.hudHost, plan, {});
        renderHUD();
      }
    } catch (e) {
      console.warn('Fari HUD mount skipped:', e);
    }
  }

  function renderHUD() {
    if (!state.hudSurface) return;
    const m = state.lastMetrics;
    const v2fNum = parseFloat(m.voiceToFrame);
    const paintNum = parseFloat(m.paintMs);
    const dagNum = parseFloat(m.frameToDag);
    state.hudSurface.stage({
      status: String(m.status).slice(0, 64),
      frame_badge: String(m.badge).slice(0, 64),
      metrics: [
        { key: 'v2f', val: String(m.voiceToFrame).slice(0, 48), caption: 'voice→frame', hot: !isNaN(v2fNum) && v2fNum < 80 },
        { key: 'f2d', val: String(m.frameToDag).slice(0, 48), caption: 'frame→dag', hot: !isNaN(dagNum) && dagNum < 25 },
        { key: 'pnt', val: String(m.paintMs).slice(0, 48), caption: 'svg paint', hot: !isNaN(paintNum) && paintNum < 20 },
        { key: 'seq', val: '#' + String(m.seq), caption: 'fari seq', hot: false },
        { key: 'ada', val: String(m.backend).slice(0, 48), caption: 'audio backend', hot: false },
      ],
    });
  }

  // --- Fari D Dorian confirmation chime ---
  function playFariChime(kind) {
    if (!els.chkChime.checked) return;
    try {
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!state.audioCtx) state.audioCtx = new Ctx();
      const ctx = state.audioCtx;
      if (ctx.state === 'suspended') ctx.resume();
      const now = ctx.currentTime;
      const notes = kind === 'cancel' ? [293.66, 261.63]
                  : kind === 'part'   ? [349.23]
                  : [293.66, 440.0];
      notes.forEach((freq, i) => {
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = 'triangle';
        osc.frequency.setValueAtTime(freq, now + i * 0.042);
        gain.gain.setValueAtTime(0.001, now + i * 0.042);
        gain.gain.exponentialRampToValueAtTime(0.08, now + i * 0.042 + 0.007);
        gain.gain.exponentialRampToValueAtTime(0.0001, now + i * 0.042 + 0.085);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start(now + i * 0.042);
        osc.stop(now + i * 0.042 + 0.095);
      });
    } catch (_) {}
  }

  // --- Swarm loading & seeding ---
  async function loadConfig() {
    const res = await fetch('/api/voice-demo/config');
    if (!res.ok) return;
    const cfg = await res.json();
    state.localSTT = Boolean(cfg.local_stt);
    if (cfg.ada_audio_model) els.adaModel.value = cfg.ada_audio_model;
    if (state.localSTT) {
      state.lastMetrics.backend = cfg.ada_audio_model + ' · local';
      els.voiceMode.value = 'ada_audio';
      const opt = els.voiceMode.querySelector('option[value="ada_audio"]');
      if (opt) opt.textContent = 'Local speech · ' + cfg.ada_audio_model;
      els.voiceMode.disabled = true;
      els.adaModel.hidden = els.adaKey.hidden = true;
      els.btnPtt.textContent = 'Local Push-to-Talk (Space)';
      els.btnVad.textContent = state.vadEnabled ? 'Local VAD: ON' : 'Local VAD: Off';
    } else {
      state.lastMetrics.backend = cfg.ada_has_key ? 'ada.containerlabs.io ✓' : 'ada.containerlabs.io (key?)';
    }
    populateSwarms(cfg.swarms || []);
    renderHUD();
  }

  function populateSwarms(list) {
    els.swarmSelect.innerHTML = '';
    if (!list.length) {
      const opt = document.createElement('option');
      opt.value = '';
      opt.textContent = 'No swarms — click Seed Demo';
      els.swarmSelect.appendChild(opt);
      return;
    }
    list.forEach(s => {
      const opt = document.createElement('option');
      opt.value = s.swarm_id;
      opt.textContent = `${s.title || s.swarm_id} (${s.swarm_id.slice(0, 8)})`;
      els.swarmSelect.appendChild(opt);
    });
    if (!state.swarmId || !list.some(s => s.swarm_id === state.swarmId)) {
      state.swarmId = list[0].swarm_id;
    }
    els.swarmSelect.value = state.swarmId;
    fetchSwarm(state.swarmId);
  }

  async function fetchSwarm(id) {
    if (!id) return;
    const res = await fetch('/api/swarms/' + encodeURIComponent(id));
    if (!res.ok) return;
    const data = await res.json();
    state.swarm = data.swarm || data;
    state.lastMetrics.status = 'Live · ' + (state.swarm.title || id);
    renderGraph('authoritative');
    renderHUD();
  }

  async function seedDemo() {
    els.btnSeed.disabled = true;
    try {
      const res = await fetch('/api/voice-demo/seed', { method: 'POST' });
      if (!res.ok) throw new Error(await res.text());
      const data = await res.json();
      const sw = data.swarm || data;
      leaveVoiceSwarm();
      state.swarmId = sw.swarm_id;
      state.swarm = sw;
      state.draftEdits = [];
      state.draftPreview = null;
      await loadConfig();
      els.swarmSelect.value = state.swarmId;
      renderGraph('authoritative');
      playFariChime('end');
    } catch (e) {
      state.lastMetrics.status = 'Seed error: ' + e.message;
      renderHUD();
    } finally {
      els.btnSeed.disabled = false;
    }
  }

  // --- Rich Live SVG DAG renderer (sub-5ms layout + multi-op ghost overlays + Preview* ripple impact) ---
  function renderGraph(kind) {
    const t0 = performance.now();
    const svg = els.dagSvg;
    svg.innerHTML = '';
    if (!state.swarm || !state.swarm.tasks) return;

    const paused = Boolean(state.swarm.paused);
    els.pausedBanner.style.display = paused ? 'block' : 'none';

    const prev = state.draftPreview;
    if (prev && state.draftEdits.length > 0) {
      els.previewBanner.style.display = 'block';
      if (!prev.valid && prev.error) {
        els.previewBanner.className = 'err';
        els.previewBanner.textContent = '⚠ Preview rejected: ' + prev.error;
      } else {
        els.previewBanner.className = '';
        const bits = [];
        if (prev.would_affect && prev.would_affect.length) bits.push('affect: ' + prev.would_affect.join(', '));
        if (prev.would_unlock && prev.would_unlock.length) bits.push('⚡ unlock: ' + prev.would_unlock.join(', '));
        if (prev.rewired_downstream && prev.rewired_downstream.length) bits.push('⤴ rewire: ' + prev.rewired_downstream.join(', '));
        if (prev.would_bypass && prev.would_bypass.length) bits.push('⤴ bypass: ' + prev.would_bypass.join(', '));
        if (prev.swarm_paused_after !== undefined && prev.swarm_paused_after !== null) {
          bits.push(prev.swarm_paused_after ? '⏸ will pause swarm' : '▶ will resume swarm');
        }
        els.previewBanner.textContent = bits.length ? ('Preview* dry-run: ' + bits.join(' · ')) : 'Provisional <part> ready — commit to apply';
      }
    } else if (state.lastError) {
      els.previewBanner.style.display = 'block';
      els.previewBanner.className = 'err';
      els.previewBanner.textContent = '⚠ ' + state.lastError;
    } else {
      els.previewBanner.style.display = 'none';
    }

    const hideSup = els.chkHideSup && els.chkHideSup.checked;
    const tasksMap = Object.assign({}, state.swarm.tasks);
    const nodes = [];
    Object.keys(tasksMap).forEach(name => {
      const t = tasksMap[name];
      if (hideSup && t.status === 'superseded') return;
      const deps = [];
      (t.pending_deps || []).forEach(d => { if (d && d.task_name) deps.push(d.task_name); });
      (t.dependencies || []).forEach(d => { if (typeof d === 'string' && !deps.includes(d)) deps.push(d); });
      nodes.push({
        name,
        status: t.status || 'pending',
        purpose: t.purpose || '',
        costTier: t.cost_tier || '',
        readOnly: Boolean(t.read_only),
        witnesses: Array.isArray(t.required_witnesses) ? t.required_witnesses : [],
        deps,
        ghost: false,
        ghostTag: '',
        rippleTag: '',
      });
    });

    const nodeByName = name => nodes.find(n => n.name === name);
    const ghostEdges = [];
    const removedEdges = new Set();

    // Overlay ALL provisional <part> ops in multi-op batch!
    (state.draftEdits || []).forEach(draft => {
      if (!draft || !draft.op || draft.op === 'noop' || draft.op === 'cancel_draft') return;
      if (draft.op === 'add_task' && draft.task && !nodeByName(draft.task)) {
        nodes.push({
          name: draft.task, status: 'ghost', purpose: draft.purpose || 'Provisional <part>',
          costTier: draft.cost_tier || '', readOnly: Boolean(draft.read_only),
          witnesses: draft.witnesses || [], deps: draft.after || [],
          ghost: true, ghostTag: 'ADD <part>', rippleTag: '',
        });
      } else if (draft.op === 'insert_between' && draft.task && !nodeByName(draft.task)) {
        const fromDep = (draft.after || [])[0];
        const toDep = (draft.before || [])[0];
        nodes.push({
          name: draft.task, status: 'ghost', purpose: draft.purpose || 'Insert between',
          costTier: draft.cost_tier || '', readOnly: false, witnesses: [],
          deps: fromDep ? [fromDep] : [], ghost: true, ghostTag: 'INSERT <part>', rippleTag: '',
        });
        if (toDep) {
          ghostEdges.push([draft.task, toDep]);
          if (fromDep) removedEdges.add(fromDep + '->' + toDep);
        }
      } else if ((draft.op === 'split' || draft.op === 'replace') && draft.task && Array.isArray(draft.subtasks)) {
        const parent = nodeByName(draft.task);
        if (parent) parent.ghostTag = draft.op === 'replace' ? 'REPLACING…' : 'SPLITTING…';
        draft.subtasks.forEach(sub => {
          if (!nodeByName(sub)) {
            nodes.push({
              name: sub, status: 'ghost', purpose: (draft.op === 'replace' ? 'Replaces ' : 'Split from ') + draft.task,
              costTier: draft.cost_tier || '', readOnly: false, witnesses: [],
              deps: parent ? parent.deps.slice() : [], ghost: true,
              ghostTag: draft.op.toUpperCase() + ' <part>', rippleTag: '',
            });
          }
        });
      } else if ((draft.op === 'link' || draft.op === 'replace_deps') && draft.task && Array.isArray(draft.after)) {
        draft.after.forEach(dep => ghostEdges.push([dep, draft.task]));
      } else if (draft.op === 'unlink' && draft.task && Array.isArray(draft.after) && draft.after[0]) {
        removedEdges.add(draft.after[0] + '->' + draft.task);
        removedEdges.add(draft.task + '->' + draft.after[0]);
      } else if (draft.task) {
        const target = nodeByName(draft.task);
        if (target) {
          let lbl = draft.op.toUpperCase();
          if (draft.op === 'update') {
            if (draft.cost_tier) lbl = 'TIER→' + draft.cost_tier.toUpperCase();
            else if (draft.read_only !== undefined && draft.read_only !== null) lbl = draft.read_only ? 'READ_ONLY' : 'WRITABLE';
            else if (draft.witnesses && draft.witnesses.length) lbl = '+WITNESS';
          } else if (draft.cascade) {
            lbl += ' (CASCADE)';
          }
          target.ghostTag = lbl + ' <part>';
        }
      }
    });

    // Apply Nectere Preview* ripple badges onto real nodes!
    if (prev) {
      (prev.would_unlock || []).forEach(n => { const x = nodeByName(n); if (x) x.rippleTag = '⚡ UNLOCK'; });
      (prev.rewired_downstream || []).forEach(n => { const x = nodeByName(n); if (x && !x.rippleTag) x.rippleTag = '⤴ REWIRE'; });
      (prev.would_bypass || []).forEach(n => { const x = nodeByName(n); if (x && !x.rippleTag) x.rippleTag = '⤴ BYPASS'; });
    }

    // Topological layer assignment
    const byName = new Map(nodes.map(n => [n.name, n]));
    const depthMemo = new Map();
    function getDepth(name, visiting) {
      if (depthMemo.has(name)) return depthMemo.get(name);
      if (visiting.has(name)) return 0;
      visiting.add(name);
      const n = byName.get(name);
      let d = 0;
      if (n) {
        for (const dep of n.deps) {
          if (byName.has(dep)) d = Math.max(d, getDepth(dep, visiting) + 1);
        }
      }
      visiting.delete(name);
      depthMemo.set(name, d);
      return d;
    }
    const layers = new Map();
    nodes.forEach(n => {
      const d = getDepth(n.name, new Set());
      if (!layers.has(d)) layers.set(d, []);
      layers.get(d).push(n);
    });

    const sortedLayers = Array.from(layers.keys()).sort((a, b) => a - b);
    const nodeW = 192;
    const nodeH = 74;
    const colGap = 244;
    const rowGap = 104;
    const padX = 48;
    const padY = 54;

    const maxRows = Math.max(1, ...sortedLayers.map(l => layers.get(l).length));
    const totalW = Math.max(920, padX * 2 + sortedLayers.length * colGap);
    const totalH = Math.max(380, padY * 2 + maxRows * rowGap);
    svg.setAttribute('viewBox', `0 0 ${totalW} ${totalH}`);

    const pos = new Map();
    sortedLayers.forEach((layerIdx, col) => {
      const colNodes = layers.get(layerIdx).sort((a, b) => a.name.localeCompare(b.name));
      const colH = colNodes.length * rowGap;
      const startY = (totalH - colH) / 2 + (rowGap - nodeH) / 2;
      colNodes.forEach((n, row) => {
        pos.set(n.name, { x: padX + col * colGap, y: startY + row * rowGap });
      });
    });

    const ns = 'http://www.w3.org/2000/svg';
    const defs = document.createElementNS(ns, 'defs');
    defs.innerHTML = `
      <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
        <path d="M 0 1 L 10 5 L 0 9 z" fill="rgba(143,163,200,0.65)" />
      </marker>
      <marker id="arrow-ghost" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
        <path d="M 0 1 L 10 5 L 0 9 z" fill="#38e8ff" />
      </marker>
      <marker id="arrow-del" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
        <path d="M 0 1 L 10 5 L 0 9 z" fill="#fb7185" />
      </marker>`;
    svg.appendChild(defs);

    function drawEdge(fromName, toName, mode) {
      const a = pos.get(fromName);
      const b = pos.get(toName);
      if (!a || !b) return;
      const x1 = a.x + nodeW;
      const y1 = a.y + nodeH / 2;
      const x2 = b.x - 4;
      const y2 = b.y + nodeH / 2;
      const cx = (x1 + x2) / 2;
      const path = document.createElementNS(ns, 'path');
      path.setAttribute('d', `M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2} ${y2}`);
      path.setAttribute('fill', 'none');
      if (mode === 'removed') {
        path.setAttribute('stroke', '#fb7185');
        path.setAttribute('stroke-width', '2.2');
        path.setAttribute('stroke-dasharray', '4 4');
        path.setAttribute('class', 'ghost-pulse');
        path.setAttribute('marker-end', 'url(#arrow-del)');
      } else if (mode === 'ghost') {
        path.setAttribute('stroke', '#38e8ff');
        path.setAttribute('stroke-width', '2.4');
        path.setAttribute('stroke-dasharray', '6 5');
        path.setAttribute('class', 'ghost-pulse');
        path.setAttribute('marker-end', 'url(#arrow-ghost)');
      } else {
        path.setAttribute('stroke', 'rgba(143, 163, 200, 0.45)');
        path.setAttribute('stroke-width', '1.8');
        path.setAttribute('marker-end', 'url(#arrow)');
      }
      svg.appendChild(path);
    }

    nodes.forEach(n => {
      n.deps.forEach(dep => {
        const key = dep + '->' + n.name;
        const mode = removedEdges.has(key) ? 'removed' : (n.ghost ? 'ghost' : 'normal');
        drawEdge(dep, n.name, mode);
      });
    });
    ghostEdges.forEach(([a, b]) => drawEdge(a, b, 'ghost'));

    const statusStyle = {
      pending:      { fill: '#121b33', stroke: 'rgba(125,165,255,0.45)', badge: '#8fa3c8' },
      waiting_deps: { fill: '#121b33', stroke: 'rgba(125,165,255,0.50)', badge: '#8fa3c8' },
      unclaimed:    { fill: '#102235', stroke: '#38e8ff',                badge: '#38e8ff' },
      ready:        { fill: '#102235', stroke: '#38e8ff',                badge: '#38e8ff' },
      held:         { fill: '#2c2110', stroke: '#fbbf24',                badge: '#fbbf24' },
      waiting_hold: { fill: '#2c2110', stroke: '#fbbf24',                badge: '#fbbf24' },
      skipped:      { fill: '#141824', stroke: 'rgba(143,163,200,0.35)', badge: '#94a3b8' },
      cancelled:    { fill: '#2a131c', stroke: '#fb7185',                badge: '#fb7185' },
      superseded:   { fill: '#171625', stroke: 'rgba(167,139,250,0.45)', badge: '#a78bfa' },
      completed:    { fill: '#10261f', stroke: '#34d399',                badge: '#34d399' },
      accepted:     { fill: '#10261f', stroke: '#34d399',                badge: '#34d399' },
      ghost:        { fill: 'rgba(56,232,255,0.12)', stroke: '#38e8ff',  badge: '#38e8ff' },
    };

    const tierColor = {
      trivial:  '#94a3b8',
      standard: '#60a5fa',
      complex:  '#c084fc',
      critical: '#fb7185',
    };

    nodes.forEach(n => {
      const p = pos.get(n.name);
      const st = statusStyle[n.status] || statusStyle.pending;
      const g = document.createElementNS(ns, 'g');
      g.setAttribute('transform', `translate(${p.x}, ${p.y})`);
      if (n.ghost || n.ghostTag) g.setAttribute('class', 'ghost-pulse');

      if (n.purpose) {
        const tip = document.createElementNS(ns, 'title');
        tip.textContent = `${n.name} (${n.status})\n${n.purpose}`;
        g.appendChild(tip);
      }

      const strokeCol = n.ghostTag ? '#38e8ff'
                      : n.rippleTag.includes('UNLOCK') ? '#34d399'
                      : n.rippleTag ? '#a78bfa'
                      : st.stroke;

      const rect = document.createElementNS(ns, 'rect');
      rect.setAttribute('width', nodeW);
      rect.setAttribute('height', nodeH);
      rect.setAttribute('rx', '12');
      rect.setAttribute('fill', st.fill);
      rect.setAttribute('stroke', strokeCol);
      rect.setAttribute('stroke-width', n.ghost || n.ghostTag || n.rippleTag ? '2.2' : '1.5');
      if (n.ghost || n.status === 'skipped' || n.status === 'superseded') rect.setAttribute('stroke-dasharray', '6 4');
      g.appendChild(rect);

      // Node title
      const title = document.createElementNS(ns, 'text');
      title.setAttribute('x', '12');
      title.setAttribute('y', '24');
      title.setAttribute('fill', '#e8eefc');
      title.setAttribute('font-size', '13');
      title.setAttribute('font-weight', '650');
      title.setAttribute('font-family', 'ui-monospace, monospace');
      if (n.status === 'cancelled' || n.status === 'superseded') title.setAttribute('text-decoration', 'line-through');
      title.textContent = n.name.length > 20 ? n.name.slice(0, 19) + '…' : n.name;
      g.appendChild(title);

      // Status / Ghost / Ripple line
      const sub = document.createElementNS(ns, 'text');
      sub.setAttribute('x', '12');
      sub.setAttribute('y', '43');
      sub.setAttribute('fill', n.ghostTag ? '#38e8ff' : n.rippleTag ? '#34d399' : st.badge);
      sub.setAttribute('font-size', '10.5');
      sub.setAttribute('font-family', 'ui-monospace, monospace');
      sub.textContent = n.ghostTag || n.rippleTag || n.status.toUpperCase();
      g.appendChild(sub);

      // Metadata badges row (tier, RO, witnesses)
      const metaParts = [];
      if (n.costTier) metaParts.push({ text: n.costTier.toUpperCase(), color: tierColor[n.costTier] || '#94a3b8' });
      if (n.readOnly) metaParts.push({ text: 'RO', color: '#38e8ff' });
      if (n.witnesses && n.witnesses.length) metaParts.push({ text: '👁 ' + n.witnesses.join(','), color: '#fbbf24' });

      let mx = 12;
      metaParts.forEach(mp => {
        const lbl = mp.text.length > 16 ? mp.text.slice(0, 15) + '…' : mp.text;
        const txt = document.createElementNS(ns, 'text');
        txt.setAttribute('x', String(mx));
        txt.setAttribute('y', '62');
        txt.setAttribute('fill', mp.color);
        txt.setAttribute('font-size', '9.5');
        txt.setAttribute('font-weight', '650');
        txt.setAttribute('font-family', 'ui-monospace, monospace');
        txt.textContent = lbl;
        g.appendChild(txt);
        mx += lbl.length * 6.3 + 10;
      });

      svg.appendChild(g);
    });

    const paintMs = performance.now() - t0;
    state.lastMetrics.paintMs = paintMs.toFixed(1) + ' ms';
    renderHUD();

    if (state.swarmId && kind !== 'provisional') {
      fetch('/api/telemetry/graph-paint', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          swarm_id: state.swarmId,
          kind: 'authoritative',
          origin: 'selection',
          milliseconds: paintMs,
        }),
      }).catch(() => {});
    }
  }

  // --- Frame log & SSE handler ---
  function handleVoiceEvent(ev) {
    if (!ev || (state.swarmId && ev.swarm_id && ev.swarm_id !== state.swarmId)) return;
    const f = ev.frame || {};
    const t = ev.timing || {};
    const swKey = ev.swarm_id || state.swarmId || '_';
    if (f.seq && state.lastSeqBySwarm[swKey] && f.seq <= state.lastSeqBySwarm[swKey]) {
      return;
    }
    if (f.seq) state.lastSeqBySwarm[swKey] = f.seq;
    if (f.kind === 'part' && ev.transcript && (state.recording || state.vadSpeaking)) {
      showLiveCaption('🎙 "' + ev.transcript + '…"');
    }
    const edits = Array.isArray(f.edits) && f.edits.length ? f.edits : (f.edit ? [f.edit] : []);

    if (f.kind === 'part') {
      state.lastError = '';
      state.draftEdits = edits;
      state.draftPreview = ev.preview || null;
      state.lastMetrics.badge = `fari <part> #${f.seq} · ${edits.length} op${edits.length === 1 ? '' : 's'}`;
      state.lastMetrics.status = 'Provisional: ' + (ev.transcript || (edits[0] && edits[0].op) || '...');
      renderGraph('provisional');
    } else if (f.kind === 'cancel') {
      state.lastError = '';
      state.draftEdits = [];
      state.draftPreview = null;
      state.lastMetrics.badge = `fari <cancel> #${f.seq}`;
      state.lastMetrics.status = 'Cancelled provisional edit';
      renderGraph('authoritative');
      playFariChime('cancel');
    } else {
      state.lastError = ev.error || '';
      state.draftEdits = [];
      state.draftPreview = null;
      state.lastMetrics.badge = `fari <${f.kind || 'say'}> #${f.seq} · ${(f.root || '').slice(0, 8)}`;
      state.lastMetrics.status = ev.applied
        ? `Committed: ${ev.action}`
        : (ev.error ? `Rejected: ${ev.error}` : `Verified: ${ev.transcript || 'noop'}`);
      if (ev.swarm && ev.swarm.swarm) {
        state.swarm = ev.swarm.swarm;
        state.lastSwarmAppliedAt = performance.now();
        renderGraph('authoritative');
      } else if (ev.applied) {
        fetchSwarm(state.swarmId);
      } else {
        renderGraph('authoritative');
      }
      if (ev.applied) playFariChime('end');
    }

    const v2f = (t.transcribe_ms || 0) + (t.parse_ms || 0) + (t.fari_verify_ms || 0);
    state.lastMetrics.voiceToFrame = v2f.toFixed(1) + ' ms';
    state.lastMetrics.frameToDag = (t.dag_mutate_ms || t.preview_ms || 0).toFixed(1) + ' ms';
    state.lastMetrics.seq = String(f.seq || 0);
    renderHUD();

    const opsSummary = edits.map(e => e.op + (e.task ? ':' + e.task : '')).join(', ');
    const cardHtml = `
      <div class="log-top">
        <span>&lt;${f.kind || 'say'}&gt; #${f.seq || 0} · ${escapeHtml(ev.source || '')}</span>
        <span>${(t.total_server_ms || 0).toFixed(1)} ms</span>
      </div>
      <div class="log-text">${escapeHtml(ev.transcript || '(empty)')}</div>
      <div class="log-meta">ops=[${escapeHtml(opsSummary)}] · verify=${(t.fari_verify_ms || 0).toFixed(2)}ms · dag=${(t.dag_mutate_ms || 0).toFixed(2)}ms · root=${escapeHtml((f.root || '').slice(0, 10))}${ev.error ? ' · err=' + escapeHtml(ev.error) : ''}</div>
    `;
    // Update the top <part> card in place while streaming so rapid interim updates never spam the log.
    const topCard = els.frameLog.firstElementChild;
    if (f.kind === 'part' && topCard && topCard.classList.contains('part')) {
      topCard.innerHTML = cardHtml;
    } else {
      const card = document.createElement('div');
      card.className = 'log-card ' + (f.kind === 'part' ? 'part' : f.kind === 'cancel' ? 'cancel' : ev.applied ? 'applied' : '');
      card.innerHTML = cardHtml;
      els.frameLog.prepend(card);
      while (els.frameLog.children.length > 30) els.frameLog.lastChild.remove();
    }
    if (ev.error) {
      els.previewBanner.style.display = 'block';
      els.previewBanner.className = 'err';
      els.previewBanner.textContent = '⚠ ' + ev.error;
    }
  }

  function escapeHtml(s) {
    return String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  }

  function connectSSE() {
    if (state.sse) state.sse.close();
    const sse = new EventSource('/api/events');
    state.sse = sse;
    sse.onopen = () => { els.sseState.textContent = 'SSE: live'; };
    sse.onerror = () => { els.sseState.textContent = 'SSE: reconnecting…'; };
    sse.addEventListener('voice_graph', e => {
      try { handleVoiceEvent(JSON.parse(e.data)); } catch (_) {}
    });
    sse.addEventListener('swarm', e => {
      try {
        const d = JSON.parse(e.data);
        if (d.swarm_id && d.swarm_id === state.swarmId && performance.now() - state.lastSwarmAppliedAt > 250) {
          fetchSwarm(state.swarmId);
        }
      } catch (_) {}
    });
  }

  // Keep the continuation returned by our own last preview. SSE also carries
  // other clients' previews and must never choose what this client commits.
  const voiceTurns = new Map();
  const pendingVoice = new Map();
  function showReview(data, key) {
    const { stream_generation, draft_id } = data.frame;
    if (!stream_generation || !draft_id) throw new Error('Missing review continuation');
    state.review = {key, draft: {stream_generation, draft_id}};
    const details = data.frame.edits.map(edit => {
      const {op, task, source, reason, transcript, provisional, parse_ms, ...fields} = edit;
      return [op, task, ...Object.entries(fields).map(([k,v]) => k + ' = ' + JSON.stringify(v))].filter(Boolean).join(' · ');
    });
    els.reviewDetail.textContent = ['“' + data.transcript + '”', ...details, data.preview?.error].filter(Boolean).join('\n');
    els.reviewConfirm.disabled = !data.preview?.valid;
    els.review.hidden = false;
    if (state.liveRec) stopLiveStream();
  }

  function resolveReview(apply) {
    const review = state.review;
    if (!review || (apply && els.reviewConfirm.disabled)) return;
    state.review = null;
    els.review.hidden = true;
    const kind = apply ? 'end' : 'cancel';
    return sendTurn(kind, review.key, swarm => fetch(`/api/swarms/${swarm}/voice-frame`, {
      method: 'POST',
      headers: authHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({...review.draft, kind, confirm: apply, source: 'voice_review'}),
    }));
  }

  function sendTurn(kind, key, post, abortable) {
    const swarm = state.swarmId;
    if (!swarm) return;
    const inputKey = key;
    key = swarm + '/' + key;
    const turn = voiceTurns.get(key) || {};
    if (kind === 'part') {
      turn.latest = post;
      voiceTurns.set(key, turn);
    } else {
      // Cancel any in-flight slow audio <part> STT upload so <end>/<cancel> never blocks behind stale transcription.
      if (turn.partAbort) {
        try { turn.partAbort.abort(); } catch (_) {}
        turn.partAbort = null;
      }
      voiceTurns.delete(key);
    }
    // Never promote a failed preview to a standalone command. Serialize the
    // final behind the last part even if its UI generation has already ended.
    const previous = pendingVoice.get(key) || Promise.resolve();
    const pending = previous.then(async () => {
      if (kind === 'part' && turn.latest !== post) return;
      if (kind === 'part' && abortable && voiceTurns.get(key) !== turn) return;
      if (turn.failed && kind !== 'cancel') return;
      const wireKind = kind === 'end' && !turn.draft ? 'say' : kind;
      let ctrl = null;
      if (kind === 'part' && abortable && typeof AbortController !== 'undefined') {
        ctrl = new AbortController();
        turn.partAbort = ctrl;
      }
      let res;
      try {
        res = await post(encodeURIComponent(swarm), wireKind, turn.draft || {}, ctrl ? ctrl.signal : undefined);
      } catch (e) {
        if (kind === 'part' && e && e.name === 'AbortError') return;
        throw e;
      } finally {
        if (ctrl && turn.partAbort === ctrl) turn.partAbort = null;
      }
      if (!res.ok) throw new Error((await res.text()).slice(0, 100));
      const data = await res.json();
      if (kind === 'part') {
        const { stream_generation, draft_id } = data.frame;
        if (!stream_generation || !draft_id) throw new Error('Missing preview continuation');
        turn.draft = { stream_generation, draft_id };
        if (voiceTurns.get(key) !== turn) return;
      }
      if (data.review_required) {
        if (state.swarmId !== swarm || state.review) {
          await fetch(`/api/swarms/${encodeURIComponent(swarm)}/voice-frame`, {
            method: 'POST', headers: authHeaders({'Content-Type':'application/json'}),
            body: JSON.stringify({kind:'cancel', stream_generation:data.frame.stream_generation, draft_id:data.frame.draft_id}),
          });
          return;
        }
        showReview(data, inputKey);
      }
      if (state.swarmId === swarm) handleVoiceEvent(data);
    }).catch(async e => {
      turn.failed = true;
      if (turn.draft && kind !== 'cancel') {
        // A failed revision or final may have left our last preview open.
        // A stale cancellation cannot affect another client's successor.
        await fetch(`/api/swarms/${encodeURIComponent(swarm)}/voice-frame`, {
          method: 'POST',
          headers: authHeaders({ 'Content-Type': 'application/json' }),
          body: JSON.stringify({ kind: 'cancel', ...turn.draft }),
        }).catch(() => {});
      }
      if (state.swarmId !== swarm) return;
      state.lastMetrics.status = 'Voice request failed: ' + e.message;
      renderHUD();
    }).finally(() => {
      if (pendingVoice.get(key) === pending) pendingVoice.delete(key);
    });
    pendingVoice.set(key, pending);
    return pending;
  }

  function sendVoiceFrame(kind, transcript, source, gen) {
    const key = gen === undefined ? source : 'ptt/' + gen;
    return sendTurn(kind, key, (swarm, wireKind, draft) => fetch(`/api/swarms/${swarm}/voice-frame`, {
      method: 'POST',
      headers: authHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({
        ...draft,
        kind: wireKind,
        transcript,
        source,
        use_ada_llm: source === 'text_sim' && kind !== 'part',
      }),
    }));
  }

  function showLiveCaption(text) {
    if (!els.liveCaption) return;
    if (!text) {
      els.liveCaption.style.display = 'none';
      els.liveCaption.textContent = '';
    } else {
      els.liveCaption.style.display = 'block';
      els.liveCaption.textContent = text;
    }
  }

  // --- Dual-Path Mode 1: Instant Sub-100ms Live Stream (Web Speech API -> <part> Preview* -> <end> Commit + Ada LLM fallback) ---
  function startLiveStream() {
    if (!SpeechRec || state.liveActive || state.review || state.recording) return;
    const rec = new SpeechRec();
    rec.continuous = true;
    rec.interimResults = true;
    rec.lang = 'en-US';
    rec.onstart = () => {
      state.liveActive = true;
      els.btnLive.classList.add('live-stream');
      els.btnLive.textContent = '⚡ Live Voice ON (Click to Stop)';
      state.lastMetrics.status = 'Live stream active — speak any DAG edit';
      renderHUD();
    };
    rec.onresult = ev => {
      if (state.liveRec !== rec) return;
      let interim = '';
      let finalText = '';
      for (let i = ev.resultIndex; i < ev.results.length; i++) {
        const r = ev.results[i];
        const txt = (r[0] && r[0].transcript) ? r[0].transcript.trim() : '';
        if (!txt) continue;
        if (r.isFinal) finalText += (finalText ? ' ' : '') + txt;
        else interim += (interim ? ' ' : '') + txt;
      }
      if (finalText) {
        state.lastInterimSent = '';
        sendVoiceFrame('end', finalText, 'speech_rec');
      } else if (interim) {
        const now = performance.now();
        if (interim !== state.lastInterimSent && now - state.lastInterimAt > 90) {
          state.lastInterimSent = interim;
          state.lastInterimAt = now;
          sendVoiceFrame('part', interim, 'speech_rec');
        }
      }
    };
    rec.onerror = e => {
      if (e.error !== 'no-speech' && e.error !== 'aborted') {
        state.lastMetrics.status = 'Live speech error: ' + e.error;
        renderHUD();
      }
    };
    rec.onend = () => {
      if (state.liveActive) {
        // Auto-restart seamless continuous recognition.
        try { rec.start(); } catch (_) { stopLiveStream(); }
      }
    };
    state.liveRec = rec;
    try {
      rec.start();
      ensureMic(); // Also drive visual mic energy meter!
    } catch (e) {
      state.lastMetrics.status = 'Live stream failed: ' + e.message;
      renderHUD();
    }
  }

  function stopLiveStream() {
    state.liveActive = false;
    if (voiceTurns.has(state.swarmId + '/speech_rec')) sendVoiceFrame('cancel', '', 'speech_rec');
    if (state.liveRec) {
      try { state.liveRec.stop(); } catch (_) {}
      state.liveRec = null;
    }
    els.btnLive.classList.remove('live-stream');
    els.btnLive.textContent = '⚡ Live browser speech';
    state.lastMetrics.status = 'Live stream stopped';
    scheduleMicRelease();
    renderHUD();
  }

  // --- Dual-Path Mode 2: Compact 16 kbps Opus MediaRecorder -> ada.containerlabs.io Whisper ---
  function pickMimeType() {
    if (typeof MediaRecorder === 'undefined') return '';
    for (const t of ['audio/webm;codecs=opus', 'audio/webm', 'audio/mp4', 'audio/ogg;codecs=opus']) {
      if (MediaRecorder.isTypeSupported && MediaRecorder.isTypeSupported(t)) return t;
    }
    return '';
  }

  // --- Incremental 16kHz Mono PCM WAV accumulator (O(1) per callback, ~0.05ms snapshot) ---
  function pcm16kReset(rate) {
    state.pcmChunks = [];
    state.pcmSamples = 0;
    state.pcmSumSq = 0;
    state.pcmLeft = rate || 48000;
    state.pcmAcc = 0;
  }

  function pcm16kPush(floatSamples, inputRate) {
    const rate = inputRate || 48000;
    if (!state.pcmLeft) state.pcmLeft = rate;
    const maxOut = Math.ceil((floatSamples.length * 16000) / rate) + 2;
    const out = new Int16Array(maxOut);
    let n = 0;
    let left = state.pcmLeft;
    let acc = state.pcmAcc;
    let sumSq = 0;
    for (let i = 0; i < floatSamples.length; i++) {
      const v = floatSamples[i];
      let width = 16000;
      while (width > 0) {
        const overlap = left < width ? left : width;
        acc += v * overlap;
        left -= overlap;
        width -= overlap;
        if (left === 0) {
          const sample = acc / rate;
          sumSq += sample * sample;
          const clamped = sample < -1 ? -1 : sample > 1 ? 1 : sample;
          out[n++] = clamped < 0 ? Math.round(clamped * 32768) : Math.round(clamped * 32767);
          acc = 0;
          left = rate;
        }
      }
    }
    state.pcmLeft = left;
    state.pcmAcc = acc;
    if (n > 0) {
      state.pcmChunks.push(out.subarray(0, n));
      state.pcmSamples += n;
      state.pcmSumSq += sumSq;
    }
  }

  function pcm16kBuildWAV(chunks, totalSamples, sumSq) {
    if (!totalSamples || !chunks.length) return { blob: null, rms: 0, durationMs: 0 };
    const dataLen = totalSamples * 2;
    const buf = new ArrayBuffer(44 + dataLen);
    const view = new DataView(buf);
    const writeStr = (off, s) => { for (let i = 0; i < s.length; i++) view.setUint8(off + i, s.charCodeAt(i)); };
    writeStr(0, 'RIFF');
    view.setUint32(4, 36 + dataLen, true);
    writeStr(8, 'WAVEfmt ');
    view.setUint32(16, 16, true);
    view.setUint16(20, 1, true);
    view.setUint16(22, 1, true);
    view.setUint32(24, 16000, true);
    view.setUint32(28, 32000, true);
    view.setUint16(32, 2, true);
    view.setUint16(34, 16, true);
    writeStr(36, 'data');
    view.setUint32(40, dataLen, true);
    const dst = new Int16Array(buf, 44, totalSamples);
    let offset = 0;
    for (let i = 0; i < chunks.length; i++) {
      dst.set(chunks[i], offset);
      offset += chunks[i].length;
    }
    return {
      blob: new Blob([buf], { type: 'audio/wav' }),
      rms: Math.sqrt(sumSq / totalSamples),
      durationMs: (totalSamples / 16000) * 1000,
    };
  }

  function uploadAudioBlob(blob, kind, gen) {
    const targetKind = kind || 'end';
    if (!state.swarmId || !blob || blob.size < 256) {
      if (targetKind !== 'part' && gen !== undefined && voiceTurns.has(state.swarmId + '/ptt/' + gen)) {
        sendVoiceFrame('cancel', '', 'speech_rec', gen);
      }
      return Promise.resolve();
    }
    const ext = (blob.type || '').includes('wav') ? 'wav'
              : (blob.type || '').includes('mp4') ? 'm4a'
              : (blob.type || '').includes('ogg') ? 'ogg'
              : 'webm';
    const model = (els.adaModel.value || '').trim();
    if (targetKind !== 'part') {
      state.lastMetrics.status = state.localSTT
        ? `Local speech (${(blob.size / 1024).toFixed(0)} KB WAV)…`
        : `Transcribing via Ada (${(blob.size / 1024).toFixed(1)} KB)…`;
      renderHUD();
    }
    const key = gen === undefined ? 'vad' : 'ptt/' + gen;
    return sendTurn(targetKind, key, (swarm, wireKind, draft, signal) => {
      const fd = new FormData();
      fd.append('file', blob, 'utterance.' + ext);
      fd.append('kind', wireKind);
      fd.append('source', state.localSTT ? 'local_stt' : 'path_b_browser');
      if (model) fd.append('model', model);
      for (const [field, value] of Object.entries(draft)) fd.append(field, value);
      return fetch(`/api/swarms/${swarm}/voice-audio`, {
        method: 'POST',
        headers: authHeaders(),
        signal,
        body: fd,
      });
    }, true);
  }

  // Keep the input warm between nearby presses, without recording between turns.
  function releaseIdleMic() {
    if (state.recording || state.vadEnabled || state.liveRec) return;
    state.micStream?.getTracks().forEach(track => track.stop());
    state.pcmNode?.disconnect();
    state.pcmSink?.disconnect();
    state.micStream = state.analyser = state.pcmNode = state.pcmSink = null;
    cancelAnimationFrame(state.meterRAF);
    state.meterRAF = 0;
    els.micMeter.style.width = '0%';
  }

  function scheduleMicRelease() {
    clearTimeout(state.micIdleTimer);
    state.micIdleTimer = setTimeout(releaseIdleMic, 15000);
  }

  function ensureMic() {
    clearTimeout(state.micIdleTimer);
    if (state.micOpening) return state.micOpening;
    state.micOpening = openMic().finally(() => { state.micOpening = null; });
    return state.micOpening;
  }

  async function openMic() {
    let stream;
    try {
      if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
        throw new Error('Browser mic requires HTTPS or localhost');
      }
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!state.audioCtx) state.audioCtx = new Ctx();
      // Resume inside the input gesture. MediaRecorder needs only the stream.
      if (state.audioCtx.state === 'suspended') state.audioCtx.resume().catch(() => {});
      if (state.micStream?.getAudioTracks()[0]?.readyState === 'live') return true;
      stream = await navigator.mediaDevices.getUserMedia({
        audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true, autoGainControl: true },
      });
      const src = state.audioCtx.createMediaStreamSource(stream);
      const analyser = state.audioCtx.createAnalyser();
      analyser.fftSize = 512;
      src.connect(analyser);
      // Lightweight incremental 16kHz PCM tap for zero-ffmpeg local Whisper streaming.
      if (typeof state.audioCtx.createScriptProcessor === 'function') {
        const proc = state.audioCtx.createScriptProcessor(2048, 1, 1);
        const zeroGain = state.audioCtx.createGain();
        zeroGain.gain.value = 0;
        proc.onaudioprocess = e => {
          if (!state.pcmRecording) return;
          pcm16kPush(e.inputBuffer.getChannelData(0), state.audioCtx.sampleRate);
        };
        src.connect(proc);
        proc.connect(zeroGain);
        zeroGain.connect(state.audioCtx.destination);
        state.pcmNode = proc;
        state.pcmSink = zeroGain;
      }
      state.micStream = stream;
      state.analyser = analyser;
      state.meterBuf = new Uint8Array(analyser.fftSize);
      startMeterLoop();
      return true;
    } catch (e) {
      stream?.getTracks().forEach(track => track.stop());
      state.lastMetrics.status = 'Mic error: ' + e.message;
      renderHUD();
      return false;
    }
  }

  function startMeterLoop() {
    if (state.meterRAF) return;
    const tick = () => {
      state.meterRAF = requestAnimationFrame(tick);
      if (!state.analyser) return;
      state.analyser.getByteTimeDomainData(state.meterBuf);
      let sum = 0;
      for (let i = 0; i < state.meterBuf.length; i++) {
        const v = (state.meterBuf[i] - 128) / 128;
        sum += v * v;
      }
      const rms = Math.sqrt(sum / state.meterBuf.length);
      els.micMeter.style.width = Math.min(100, Math.round(rms * 420)) + '%';

      // If speech preceded Web Speech's audio capture, only the recording
      // contains the whole command. Never commit a recognized suffix alone.
      if (state.recording && state.pttRec && !state.pttAudioStarted && state.recorder && rms > 0.014) {
        useRecordedSpeech();
      }

      if (state.vadEnabled && !state.recording && !state.review) {
        const now = performance.now();
        if (rms > 0.014) {
          state.vadSilenceStart = 0;
          if (!state.vadSpeaking) {
            state.vadSpeaking = true;
            beginRecorder('vad');
          }
        } else if (state.vadSpeaking) {
          if (!state.vadSilenceStart) state.vadSilenceStart = now;
          const silenceHold = state.localSTT ? 280 : 420;
          if (now - state.vadSilenceStart > silenceHold) {
            state.vadSpeaking = false;
            state.vadSilenceStart = 0;
            finishRecorder(false);
          }
        }
      }
    };
    tick();
  }

  function clearPartInterval() {
    if (state.pttPartInterval) {
      clearInterval(state.pttPartInterval);
      state.pttPartInterval = 0;
    }
  }

  function beginRecorder(mode) {
    if (!state.micStream || state.recorder || state.pcmRecording) return;
    const gen = mode === 'ptt' ? state.turnGen : undefined;
    const swarm = state.swarmId;
    clearPartInterval();

    // Fast path when local recognition is configured: stream raw 16kHz PCM WAV (zero ffmpeg overhead!)
    if (state.localSTT && state.pcmNode && state.audioCtx) {
      pcm16kReset(state.audioCtx.sampleRate);
      state.pcmGen = gen;
      state.pcmSwarm = swarm;
      state.pcmLastSamples = 0;
      state.pcmPartInFlight = false;
      state.pcmRecording = true;

      state.pttPartInterval = setInterval(() => {
        const active = mode === 'vad' ? state.vadSpeaking : state.recording;
        if (!active || !state.pcmRecording || state.pcmPartInFlight || swarm !== state.swarmId) return;
        if (mode === 'ptt' && gen !== state.turnGen) return;
        const count = state.pcmSamples;
        if (count <= state.pcmLastSamples) return;
        const snap = pcm16kBuildWAV(state.pcmChunks.slice(), count, state.pcmSumSq);
        if (!snap.blob || snap.durationMs < 240 || snap.rms < 0.005) return;
        state.pcmLastSamples = count;
        state.pcmPartInFlight = true;
        Promise.resolve(uploadAudioBlob(snap.blob, 'part', gen)).finally(() => { state.pcmPartInFlight = false; });
      }, 210);

      state.lastMetrics.status = mode === 'vad'
        ? 'Local speech VAD streaming <part> shadows…'
        : 'Local speech 16kHz WAV — streaming <part> shadows…';
      renderHUD();
      return;
    }

    const mimeType = pickMimeType();
    const opts = { audioBitsPerSecond: 16000 };
    if (mimeType) opts.mimeType = mimeType;
    let rec;
    try {
      rec = new MediaRecorder(state.micStream, opts);
    } catch (_) {
      rec = mimeType ? new MediaRecorder(state.micStream, { mimeType }) : new MediaRecorder(state.micStream);
    }
    const chunks = [];
    let partInFlight = false;
    rec.ondataavailable = e => {
      if (!e.data || !e.data.size) return;
      chunks.push(e.data);
      // Preview as soon as two 300 ms chunks arrive. Polling can miss the
      // second chunk and delay the first preview by another full interval.
      if (state.recorder !== rec || partInFlight || state.pttRec || swarm !== state.swarmId) return;
      if (chunks.length % 2 || (mode === 'ptt' && gen !== state.turnGen)) return;
      const snap = new Blob(chunks, { type: rec.mimeType || mimeType || 'audio/webm' });
      if (snap.size < 512) return;
      partInFlight = true;
      uploadAudioBlob(snap, 'part', gen).finally(() => { partInFlight = false; });
    };
    rec.onstop = () => {
      if (state.recorder === rec) {
        // A device disconnect is not a release-to-commit gesture.
        state.recorder = null;
        if (mode === 'ptt') stopPTT(true);
        else if (voiceTurns.has(swarm + '/vad')) sendVoiceFrame('cancel', '', 'vad');
        return;
      }
      if (rec._cancelOnly) return;
      const blob = new Blob(chunks, { type: rec.mimeType || mimeType || 'audio/webm' });
      if (rec._finalSpeech) rec._finalSpeech(blob);
      else if (swarm === state.swarmId) uploadAudioBlob(blob, 'end', gen);
    };
    rec.start(300);
    state.recorder = rec;

    state.lastMetrics.status = mode === 'vad'
      ? 'Ada VAD streaming <part> shadows…'
      : 'Recording 16kbps Opus (streaming <part> shadows)…';
    renderHUD();
  }

  function finishRecorder(cancelOnly) {
    clearPartInterval();
    if (state.pcmRecording) {
      state.pcmRecording = false;
      const chunks = state.pcmChunks.slice();
      const total = state.pcmSamples;
      const sumSq = state.pcmSumSq;
      const gen = state.pcmGen;
      const swarm = state.pcmSwarm;
      pcm16kReset(state.audioCtx ? state.audioCtx.sampleRate : 48000);
      if (cancelOnly) return;
      const snap = pcm16kBuildWAV(chunks, total, sumSq);
      if (swarm === state.swarmId && snap.blob && snap.durationMs >= 120) {
        uploadAudioBlob(snap.blob, 'end', gen);
      } else {
        if (gen !== undefined && voiceTurns.has(swarm + '/ptt/' + gen)) {
          sendVoiceFrame('cancel', '', 'local_stt', gen);
        } else if (gen === undefined && voiceTurns.has(swarm + '/vad')) {
          sendVoiceFrame('cancel', '', 'vad');
        }
        state.draftEdits = [];
        state.draftPreview = null;
        renderGraph('authoritative');
      }
      return;
    }
    if (state.recorder) {
      const rec = state.recorder;
      state.recorder = null;
      rec._cancelOnly = Boolean(cancelOnly);
      if (rec.state !== 'inactive') rec.stop();
    }
  }

  function useRecordedSpeech() {
    stopPTTSpeechPreview();
    showLiveCaption('🎙 Listening · Ada Whisper');
  }

  function startPTTSpeechPreview(gen) {
    if (!SpeechRec || els.voiceMode.value === 'ada_audio') return false;
    try {
      const rec = new SpeechRec();
      rec.continuous = true;
      rec.interimResults = true;
      rec.lang = 'en-US';
      const current = () => state.pttRec === rec && gen === state.turnGen && state.recording;
      state.pttAudioStarted = false;
      rec.onaudiostart = () => {
        if (current()) state.pttAudioStarted = true;
      };
      rec.onresult = ev => {
        const drain = state.draining;
        if (!current() && drain?.rec !== rec) return;
        let combined = '';
        for (let i = 0; i < ev.results.length; i++) {
          const r = ev.results[i];
          const txt = (r[0] && r[0].transcript) ? r[0].transcript.trim() : '';
          if (txt) combined += (combined ? ' ' : '') + txt;
        }
        rec._finalText = Array.from(ev.results).every(r => r.isFinal) ? combined : '';
        if (!current() || !combined) return;
        state.pttAudioStarted = true;
        showLiveCaption('🎙 "' + combined + '…"');
        const now = performance.now();
        if (combined !== state.lastInterimSent && now - state.lastInterimAt > 65) {
          state.lastInterimSent = combined;
          state.lastInterimAt = now;
          sendVoiceFrame('part', combined, 'speech_rec', gen);
        }
      };
      rec.onerror = () => {
        rec._failed = true;
        if (state.draining?.rec === rec) state.draining.finish();
        else if (current() && state.recorder) useRecordedSpeech();
      };
      rec.onend = () => {
        if (state.draining?.rec === rec) state.draining.finish();
        else if (current() && state.recorder) useRecordedSpeech();
      };
      state.pttRec = rec;
      // Reuse the recorder's input in browsers supporting start(audioTrack).
      rec.start(state.micStream.getAudioTracks()[0]);
      return true;
    } catch (_) {
      state.pttRec = null;
      return false;
    }
  }

  function stopPTTSpeechPreview() {
    if (state.pttRec) {
      const rec = state.pttRec;
      state.pttRec = null;
      try { rec.stop(); } catch (_) {}
    }
  }

  // Stop capture at key-up, but allow Web Speech to deliver its final words.
  // Never turn an interim prefix into a command, even on timeout.
  function drainRecognition(gen) {
    const rec = state.pttRec;
    state.pttRec = null;
    let audio, ended = false;
    const drain = state.draining = {rec, finish};
    const timer = setTimeout(() => finish(), 500);
    function finish(cancel = false) {
      if (state.draining !== drain) return;
      ended = true;
      if (!cancel && !rec._finalText && audio === undefined) return;
      clearTimeout(timer);
      state.draining = null;
      if (!cancel && !rec._failed && rec._finalText) {
        sendVoiceFrame('end', rec._finalText, 'speech_rec', gen);
      } else if (!cancel && audio) {
        uploadAudioBlob(audio, 'end', gen);
      } else if (voiceTurns.has(state.swarmId + '/ptt/' + gen)) {
        sendVoiceFrame('cancel', '', 'speech_rec', gen);
      }
    }
    if (state.recorder) {
      state.recorder._finalSpeech = blob => {
        audio = blob;
        if (ended) finish();
      };
      finishRecorder(false);
    } else audio = null;
    try { rec.stop(); } catch (_) { finish(); }
  }

  async function startPTT() {
    if (state.recording || state.vadSpeaking || state.review || state.liveRec) return;
    state.draining?.finish(true);
    state.turnGen++;
    const gen = state.turnGen;
    state.recording = true;
    state.lastInterimSent = '';
    state.lastInterimAt = -Infinity;
    els.btnPtt.textContent = 'Opening microphone…';
    showLiveCaption('Opening microphone…');

    const ready = await ensureMic();
    if (!state.recording || gen !== state.turnGen) {
      if (!state.recording) releaseIdleMic();
      return;
    }
    if (!ready) {
      stopPTT();
      return;
    }
    // Capture from the first available sample, including during recognition
    // startup. A successful instant turn discards its local backup.
    try {
      beginRecorder('ptt');
    } catch (e) {
      state.lastMetrics.status = 'Recorder error: ' + e.message;
      renderHUD();
    }
    if (!state.localSTT && startPTTSpeechPreview(gen)) {
      state.lastMetrics.status = 'Listening · instant speech';
      renderHUD();
    } else if (!state.recorder && !state.pcmRecording) {
      stopPTT();
      return;
    }
    els.btnPtt.classList.add('recording');
    els.btnPtt.textContent = 'Listening… (Click or release Space to commit)';
    showLiveCaption('🎙 Listening…');
  }

  function stopPTT(cancelOnly = false) {
    if (!state.recording) return;
    state.recording = false;
    const hadRecorder = Boolean(state.recorder || state.pcmRecording);
    const commitGen = state.turnGen++;
    scheduleMicRelease();
    showLiveCaption('');
    els.btnPtt.classList.remove('recording');
    els.btnPtt.textContent = state.localSTT ? 'Local Push-to-Talk (Space)' : 'Ada Push-to-Talk (Space)';
    if (!cancelOnly && state.pttRec) {
      drainRecognition(commitGen);
    } else if (!cancelOnly && hadRecorder) {
      finishRecorder(false);
    } else {
      stopPTTSpeechPreview();
      finishRecorder(true);
      if (voiceTurns.has(state.swarmId + '/ptt/' + commitGen)) {
        sendVoiceFrame('cancel', '', 'speech_rec', commitGen);
      }
      state.draftEdits = [];
      state.draftPreview = null;
      renderGraph('authoritative');
    }
  }

  function leaveVoiceSwarm() {
    resolveReview(false);
    state.draining?.finish(true);
    clearTimeout(state.partTimer);
    clearPartInterval();
    if (state.liveActive) stopLiveStream();
    if (voiceTurns.has(state.swarmId + '/text_sim')) sendVoiceFrame('cancel', '', 'text_sim');
    if (voiceTurns.has(state.swarmId + '/vad')) sendVoiceFrame('cancel', '', 'vad');
    if (state.recording) stopPTT(true);
    else finishRecorder(true);
    scheduleMicRelease();
    els.cmdInput.value = '';
  }

  // --- Wire UI events ---
  els.reviewConfirm.addEventListener('click', () => resolveReview(true));
  els.reviewDiscard.addEventListener('click', () => resolveReview(false));
  els.btnSeed.addEventListener('click', seedDemo);
  els.swarmSelect.addEventListener('change', () => {
    leaveVoiceSwarm();
    state.swarmId = els.swarmSelect.value;
    state.draftEdits = [];
    state.draftPreview = null;
    fetchSwarm(state.swarmId);
  });
  els.chkHideSup.addEventListener('change', () => renderGraph('authoritative'));

  els.btnLive.addEventListener('click', () => {
    if (state.liveActive) stopLiveStream();
    else startLiveStream();
  });

  // Start on contact, not after the user releases the mouse or touchscreen.
  // Keep click-to-toggle and keyboard/assistive activation.
  let startedOnPress = false;
  els.btnPtt.addEventListener('pointerdown', e => {
    if (e.button !== 0 || !e.isPrimary) return;
    startedOnPress = !state.recording;
    if (startedOnPress) startPTT();
  });
  els.btnPtt.addEventListener('pointercancel', e => {
    if (!e.isPrimary || !startedOnPress) return;
    startedOnPress = false;
    stopPTT(true);
  });
  els.btnPtt.addEventListener('click', e => {
    if (startedOnPress && e.detail > 0) {
      startedOnPress = false;
      return;
    }
    if (state.recording) stopPTT();
    else startPTT();
  });
  window.addEventListener('keydown', e => {
    if (e.code === 'Escape' && state.review) {
      e.preventDefault();
      resolveReview(false);
      return;
    }
    if (e.code === 'Space' && !e.repeat && document.activeElement !== els.cmdInput && document.activeElement !== els.adaKey && document.activeElement !== els.adaModel) {
      e.preventDefault();
      startPTT();
    }
  });
  window.addEventListener('keyup', e => {
    if (e.code === 'Space' && state.recording) {
      e.preventDefault();
      stopPTT();
    }
  });

  els.btnVad.addEventListener('click', async () => {
    if (!state.vadEnabled) {
      if (!(await ensureMic())) return;
      state.vadEnabled = true;
      els.btnVad.textContent = state.localSTT ? 'Local VAD: ON' : 'Ada VAD: ON';
      els.btnVad.classList.add('recording');
      state.lastMetrics.status = state.localSTT
        ? 'Local speech VAD listening — speak any command'
        : 'Ada VAD listening (16kbps Opus) — speak a command';
      renderHUD();
    } else {
      state.vadEnabled = false;
      state.vadSpeaking = false;
      finishRecorder(false);
      scheduleMicRelease();
      els.btnVad.textContent = state.localSTT ? 'Local VAD: Off' : 'Ada VAD: Off';
      els.btnVad.classList.remove('recording');
      state.lastMetrics.status = state.localSTT ? 'Local VAD off' : 'Ada VAD off';
      renderHUD();
    }
  });

  // Live typing emits <part> provisional ghost frames + Nectere Preview*!
  els.cmdInput.addEventListener('input', () => {
    clearTimeout(state.partTimer);
    const val = els.cmdInput.value.trim();
    if (!val) {
      if (voiceTurns.has(state.swarmId + '/text_sim')) sendVoiceFrame('cancel', '', 'text_sim');
      state.draftEdits = [];
      state.draftPreview = null;
      renderGraph('authoritative');
      return;
    }
    state.partTimer = setTimeout(() => sendVoiceFrame('part', val, 'text_sim'), 80);
  });
  els.cmdInput.addEventListener('keydown', e => {
    if (e.key === 'Enter') {
      e.preventDefault();
      clearTimeout(state.partTimer);
      const val = els.cmdInput.value.trim();
      if (val) {
        sendVoiceFrame('end', val, 'text_sim');
        els.cmdInput.value = '';
      }
    } else if (e.key === 'Escape') {
      e.preventDefault();
      clearTimeout(state.partTimer);
      els.cmdInput.value = '';
      sendVoiceFrame('cancel', 'scratch that', 'text_sim');
    }
  });
  els.btnSend.addEventListener('click', () => {
    clearTimeout(state.partTimer);
    const val = els.cmdInput.value.trim();
    if (val) {
      sendVoiceFrame('end', val, 'text_sim');
      els.cmdInput.value = '';
    }
  });
  els.btnCancel.addEventListener('click', () => {
    clearTimeout(state.partTimer);
    els.cmdInput.value = '';
    sendVoiceFrame('cancel', 'scratch that', 'text_sim');
  });

  initFariHUD();
  loadConfig();
  connectSSE();
})();
