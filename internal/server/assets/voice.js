(function () {
  'use strict';

  const state = {
    swarmId: '',
    swarm: null,
    draftEdit: null,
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
    micNode: null,
    recording: false,
    vadEnabled: false,
    vadSpeaking: false,
    vadSilenceStart: 0,
    pcmChunks: [],
    pcmSampleRate: 16000,
    partTimer: null,
    sse: null,
  };

  const els = {
    swarmSelect: document.getElementById('swarm-select'),
    btnSeed: document.getElementById('btn-seed'),
    adaModel: document.getElementById('ada-model'),
    adaKey: document.getElementById('ada-key'),
    hudHost: document.getElementById('fari-hud-host'),
    dagSvg: document.getElementById('dag-svg'),
    btnPtt: document.getElementById('btn-ptt'),
    btnVad: document.getElementById('btn-vad'),
    micMeter: document.getElementById('mic-meter'),
    chkChime: document.getElementById('chk-chime'),
    cmdInput: document.getElementById('cmd-input'),
    btnSend: document.getElementById('btn-send'),
    btnCancel: document.getElementById('btn-cancel'),
    frameLog: document.getElementById('frame-log'),
    sseState: document.getElementById('sse-state'),
  };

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
    const paintNum = parseFloat(m.paintMs);
    const dagNum = parseFloat(m.frameToDag);
    state.hudSurface.stage({
      status: String(m.status).slice(0, 64),
      frame_badge: String(m.badge).slice(0, 64),
      metrics: [
        { key: 'v2f', val: String(m.voiceToFrame).slice(0, 48), caption: 'voice→frame', hot: false },
        { key: 'f2d', val: String(m.frameToDag).slice(0, 48), caption: 'frame→dag', hot: !isNaN(dagNum) && dagNum < 25 },
        { key: 'pnt', val: String(m.paintMs).slice(0, 48), caption: 'svg paint', hot: !isNaN(paintNum) && paintNum < 20 },
        { key: 'seq', val: '#' + String(m.seq), caption: 'fari seq', hot: false },
        { key: 'ada', val: String(m.backend).slice(0, 48), caption: 'audio backend', hot: false },
      ],
    });
  }

  // --- Fari D Dorian confirmation chime (20ms/note two-note cadence) ---
  function playFariChime(kind) {
    if (!els.chkChime.checked) return;
    try {
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!state.audioCtx) state.audioCtx = new Ctx();
      const ctx = state.audioCtx;
      if (ctx.state === 'suspended') ctx.resume();
      const now = ctx.currentTime;
      // D4 (293.66 Hz), F4 (349.23 Hz), A4 (440 Hz), C4 (261.63 Hz)
      const notes = kind === 'cancel' ? [293.66, 261.63]
                  : kind === 'part'   ? [349.23]
                  : [293.66, 440.0];
      notes.forEach((freq, i) => {
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = 'triangle';
        osc.frequency.setValueAtTime(freq, now + i * 0.045);
        gain.gain.setValueAtTime(0.001, now + i * 0.045);
        gain.gain.exponentialRampToValueAtTime(0.09, now + i * 0.045 + 0.008);
        gain.gain.exponentialRampToValueAtTime(0.0001, now + i * 0.045 + 0.09);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start(now + i * 0.045);
        osc.stop(now + i * 0.045 + 0.1);
      });
    } catch (_) {}
  }

  // --- Swarm loading & seeding ---
  async function loadConfig() {
    const res = await fetch('/api/voice-demo/config');
    if (!res.ok) return;
    const cfg = await res.json();
    if (cfg.ada_audio_model) els.adaModel.value = cfg.ada_audio_model;
    state.lastMetrics.backend = cfg.ada_has_key ? 'ada.containerlabs.io ✓' : 'ada.containerlabs.io (key?)';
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
      state.swarmId = sw.swarm_id;
      state.swarm = sw;
      state.draftEdit = null;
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

  // --- Live SVG DAG renderer (sub-5ms layout + provisional ghost overlays) ---
  function renderGraph(kind) {
    const t0 = performance.now();
    const svg = els.dagSvg;
    svg.innerHTML = '';
    if (!state.swarm || !state.swarm.tasks) return;

    const tasksMap = Object.assign({}, state.swarm.tasks);
    const nodes = Object.keys(tasksMap).map(name => {
      const t = tasksMap[name];
      const deps = [];
      (t.pending_deps || []).forEach(d => { if (d && d.task_name) deps.push(d.task_name); });
      (t.dependencies || []).forEach(d => { if (typeof d === 'string' && !deps.includes(d)) deps.push(d); });
      return {
        name,
        status: t.status || 'pending',
        purpose: t.purpose || '',
        deps,
        ghost: false,
        ghostTag: '',
      };
    });

    // Overlay provisional <part> ghost edits!
    const ghostEdges = [];
    const draft = state.draftEdit;
    if (draft && draft.op && draft.op !== 'noop' && draft.op !== 'cancel_draft') {
      if (draft.op === 'add_task' && draft.task && !tasksMap[draft.task]) {
        nodes.push({
          name: draft.task,
          status: 'ghost',
          purpose: draft.purpose || 'Provisional <part>',
          deps: draft.after || [],
          ghost: true,
          ghostTag: 'PROVISIONAL <part>',
        });
      } else if (draft.op === 'split' && draft.task && Array.isArray(draft.subtasks)) {
        const parent = nodes.find(n => n.name === draft.task);
        if (parent) parent.ghostTag = 'SPLITTING...';
        draft.subtasks.forEach(sub => {
          if (!tasksMap[sub]) {
            nodes.push({
              name: sub,
              status: 'ghost',
              purpose: 'Split from ' + draft.task,
              deps: parent ? parent.deps.slice() : [],
              ghost: true,
              ghostTag: 'SPLIT <part>',
            });
          }
        });
      } else if (draft.op === 'link' && draft.task && Array.isArray(draft.after)) {
        draft.after.forEach(dep => ghostEdges.push([dep, draft.task]));
      } else if (draft.task) {
        const target = nodes.find(n => n.name === draft.task);
        if (target) target.ghostTag = draft.op.toUpperCase() + ' <part>';
      }
    }

    // Topological layer assignment (Kahn / depth)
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
    const nodeW = 168;
    const nodeH = 62;
    const colGap = 220;
    const rowGap = 96;
    const padX = 48;
    const padY = 48;

    const maxRows = Math.max(1, ...sortedLayers.map(l => layers.get(l).length));
    const totalW = Math.max(880, padX * 2 + sortedLayers.length * colGap);
    const totalH = Math.max(360, padY * 2 + maxRows * rowGap);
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
      </marker>`;
    svg.appendChild(defs);

    function drawEdge(fromName, toName, isGhost) {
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
      path.setAttribute('stroke', isGhost ? '#38e8ff' : 'rgba(143, 163, 200, 0.45)');
      path.setAttribute('stroke-width', isGhost ? '2.4' : '1.8');
      if (isGhost) {
        path.setAttribute('stroke-dasharray', '6 5');
        path.setAttribute('class', 'ghost-pulse');
        path.setAttribute('marker-end', 'url(#arrow-ghost)');
      } else {
        path.setAttribute('marker-end', 'url(#arrow)');
      }
      svg.appendChild(path);
    }

    nodes.forEach(n => {
      n.deps.forEach(dep => drawEdge(dep, n.name, n.ghost));
    });
    ghostEdges.forEach(([a, b]) => drawEdge(a, b, true));

    const statusStyle = {
      pending:    { fill: '#121b33', stroke: 'rgba(125,165,255,0.45)', badge: '#8fa3c8' },
      ready:      { fill: '#121b33', stroke: '#38e8ff',                badge: '#38e8ff' },
      held:       { fill: '#282012', stroke: '#fbbf24',                badge: '#fbbf24' },
      skipped:    { fill: '#141824', stroke: 'rgba(143,163,200,0.35)', badge: '#94a3b8' },
      cancelled:  { fill: '#2a131c', stroke: '#fb7185',                badge: '#fb7185' },
      superseded: { fill: '#171625', stroke: 'rgba(167,139,250,0.45)', badge: '#a78bfa' },
      completed:  { fill: '#10261f', stroke: '#34d399',                badge: '#34d399' },
      ghost:      { fill: 'rgba(56,232,255,0.12)', stroke: '#38e8ff',  badge: '#38e8ff' },
    };

    nodes.forEach(n => {
      const p = pos.get(n.name);
      const st = statusStyle[n.status] || statusStyle.pending;
      const g = document.createElementNS(ns, 'g');
      g.setAttribute('transform', `translate(${p.x}, ${p.y})`);
      if (n.ghost || n.ghostTag) g.setAttribute('class', 'ghost-pulse');

      const rect = document.createElementNS(ns, 'rect');
      rect.setAttribute('width', nodeW);
      rect.setAttribute('height', nodeH);
      rect.setAttribute('rx', '12');
      rect.setAttribute('fill', st.fill);
      rect.setAttribute('stroke', n.ghostTag ? '#38e8ff' : st.stroke);
      rect.setAttribute('stroke-width', n.ghost || n.ghostTag ? '2.2' : '1.5');
      if (n.ghost || n.status === 'skipped') rect.setAttribute('stroke-dasharray', '6 4');
      g.appendChild(rect);

      const title = document.createElementNS(ns, 'text');
      title.setAttribute('x', '12');
      title.setAttribute('y', '25');
      title.setAttribute('fill', '#e8eefc');
      title.setAttribute('font-size', '13');
      title.setAttribute('font-weight', '650');
      title.setAttribute('font-family', 'ui-monospace, monospace');
      if (n.status === 'cancelled') title.setAttribute('text-decoration', 'line-through');
      title.textContent = n.name.length > 18 ? n.name.slice(0, 17) + '…' : n.name;
      g.appendChild(title);

      const sub = document.createElementNS(ns, 'text');
      sub.setAttribute('x', '12');
      sub.setAttribute('y', '46');
      sub.setAttribute('fill', n.ghostTag ? '#38e8ff' : st.badge);
      sub.setAttribute('font-size', '10.5');
      sub.setAttribute('font-family', 'ui-monospace, monospace');
      sub.textContent = n.ghostTag || n.status.toUpperCase();
      g.appendChild(sub);

      svg.appendChild(g);
    });

    const paintMs = performance.now() - t0;
    state.lastMetrics.paintMs = paintMs.toFixed(1) + ' ms';
    renderHUD();

    // Report paint timing to Nectere's existing graph_paint telemetry endpoint.
    if (state.swarmId) {
      fetch('/api/telemetry/graph-paint', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          swarm_id: state.swarmId,
          kind: kind === 'provisional' ? 'provisional' : 'authoritative',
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

    if (f.kind === 'part') {
      state.draftEdit = f.edit || null;
      state.lastMetrics.badge = `fari <part> #${f.seq} · ghost`;
      state.lastMetrics.status = 'Provisional: ' + (ev.transcript || (f.edit && f.edit.op) || '...');
      renderGraph('provisional');
      playFariChime('part');
    } else if (f.kind === 'cancel') {
      state.draftEdit = null;
      state.lastMetrics.badge = `fari <cancel> #${f.seq}`;
      state.lastMetrics.status = 'Cancelled provisional edit';
      renderGraph('authoritative');
      playFariChime('cancel');
    } else {
      state.draftEdit = null;
      state.lastMetrics.badge = `fari <${f.kind || 'say'}> #${f.seq} · ${(f.root || '').slice(0, 8)}`;
      state.lastMetrics.status = ev.applied
        ? `Committed: ${ev.action} (${f.edit && f.edit.task ? f.edit.task : ''})`
        : (ev.error ? `Rejected: ${ev.error}` : `Verified: ${ev.transcript || 'noop'}`);
      if (ev.swarm && ev.swarm.swarm) {
        state.swarm = ev.swarm.swarm;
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
    state.lastMetrics.frameToDag = (t.dag_mutate_ms || 0).toFixed(1) + ' ms';
    state.lastMetrics.seq = String(f.seq || 0);
    renderHUD();

    const card = document.createElement('div');
    card.className = 'log-card ' + (f.kind === 'part' ? 'part' : f.kind === 'cancel' ? 'cancel' : ev.applied ? 'applied' : '');
    card.innerHTML = `
      <div class="log-top">
        <span>&lt;${f.kind || 'say'}&gt; #${f.seq || 0} · ${ev.source || ''}</span>
        <span>${(t.total_server_ms || 0).toFixed(1)} ms</span>
      </div>
      <div class="log-text">${escapeHtml(ev.transcript || '(empty)')}</div>
      <div class="log-meta">op=${escapeHtml(f.edit ? f.edit.op : 'noop')} · verify=${(t.fari_verify_ms || 0).toFixed(2)}ms · dag=${(t.dag_mutate_ms || 0).toFixed(2)}ms · root=${escapeHtml((f.root || '').slice(0, 10))}</div>
    `;
    els.frameLog.prepend(card);
    while (els.frameLog.children.length > 40) els.frameLog.lastChild.remove();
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
        if (d.swarm_id && d.swarm_id === state.swarmId) fetchSwarm(state.swarmId);
      } catch (_) {}
    });
  }

  // --- Send text / frame ---
  async function sendVoiceFrame(kind, transcript) {
    if (!state.swarmId) return;
    const res = await fetch(`/api/swarms/${encodeURIComponent(state.swarmId)}/voice-frame`, {
      method: 'POST',
      headers: authHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({ kind, transcript, source: 'text_sim', use_ada_llm: true }),
    });
    if (res.ok) {
      const data = await res.json();
      handleVoiceEvent(data);
    }
  }

  // --- Path B: Browser Mic PCM WAV capture + energy VAD → ada.containerlabs.io ---
  function encodeWav16k(chunks, inputRate) {
    let totalLen = 0;
    for (const c of chunks) totalLen += c.length;
    const merged = new Float32Array(totalLen);
    let offset = 0;
    for (const c of chunks) { merged.set(c, offset); offset += c.length; }

    // Downsample to 16 kHz mono PCM16 for minimal upload latency.
    const ratio = inputRate / 16000;
    const outLen = Math.max(1, Math.floor(merged.length / ratio));
    const buf = new ArrayBuffer(44 + outLen * 2);
    const view = new DataView(buf);
    function writeStr(off, s) { for (let i = 0; i < s.length; i++) view.setUint8(off + i, s.charCodeAt(i)); }
    writeStr(0, 'RIFF');
    view.setUint32(4, 36 + outLen * 2, true);
    writeStr(8, 'WAVE');
    writeStr(12, 'fmt ');
    view.setUint32(16, 16, true);
    view.setUint16(20, 1, true);
    view.setUint16(22, 1, true);
    view.setUint32(24, 16000, true);
    view.setUint32(28, 32000, true);
    view.setUint16(32, 2, true);
    view.setUint16(34, 16, true);
    writeStr(36, 'data');
    view.setUint32(40, outLen * 2, true);
    for (let i = 0; i < outLen; i++) {
      const s = Math.max(-1, Math.min(1, merged[Math.floor(i * ratio)] || 0));
      view.setInt16(44 + i * 2, s < 0 ? s * 0x8000 : s * 0x7fff, true);
    }
    return new Blob([buf], { type: 'audio/wav' });
  }

  async function uploadAudioSlice(chunks, kind) {
    if (!state.swarmId || !chunks.length) return;
    const wav = encodeWav16k(chunks, state.pcmSampleRate);
    const fd = new FormData();
    fd.append('file', wav, 'utterance.wav');
    fd.append('kind', kind);
    fd.append('source', 'path_b_browser');
    const model = (els.adaModel.value || '').trim();
    if (model) fd.append('model', model);
    try {
      const res = await fetch(`/api/swarms/${encodeURIComponent(state.swarmId)}/voice-audio?use_ada_llm=1`, {
        method: 'POST',
        headers: authHeaders(),
        body: fd,
      });
      if (!res.ok) {
        const msg = await res.text();
        state.lastMetrics.status = 'Ada audio error: ' + msg.slice(0, 50);
        renderHUD();
        return;
      }
      const data = await res.json();
      handleVoiceEvent(data);
    } catch (e) {
      state.lastMetrics.status = 'Mic upload failed: ' + e.message;
      renderHUD();
    }
  }

  async function ensureMic() {
    if (state.micStream) return true;
    try {
      const stream = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true } });
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!state.audioCtx) state.audioCtx = new Ctx();
      if (state.audioCtx.state === 'suspended') await state.audioCtx.resume();
      state.pcmSampleRate = state.audioCtx.sampleRate || 48000;
      const src = state.audioCtx.createMediaStreamSource(stream);
      const proc = state.audioCtx.createScriptProcessor(1024, 1, 1);
      proc.onaudioprocess = ev => {
        const input = ev.inputBuffer.getChannelData(0);
        let sum = 0;
        for (let i = 0; i < input.length; i++) sum += input[i] * input[i];
        const rms = Math.sqrt(sum / input.length);
        els.micMeter.style.width = Math.min(100, Math.round(rms * 550)) + '%';

        if (state.recording) {
          state.pcmChunks.push(new Float32Array(input));
        } else if (state.vadEnabled) {
          const now = performance.now();
          if (rms > 0.022) {
            state.vadSpeaking = true;
            state.vadSilenceStart = 0;
            state.pcmChunks.push(new Float32Array(input));
          } else if (state.vadSpeaking) {
            state.pcmChunks.push(new Float32Array(input));
            if (!state.vadSilenceStart) state.vadSilenceStart = now;
            if (now - state.vadSilenceStart > 280) {
              const flush = state.pcmChunks;
              state.pcmChunks = [];
              state.vadSpeaking = false;
              state.vadSilenceStart = 0;
              uploadAudioSlice(flush, 'end');
            }
          }
        }
      };
      src.connect(proc);
      proc.connect(state.audioCtx.destination);
      state.micStream = stream;
      state.micNode = proc;
      return true;
    } catch (e) {
      state.lastMetrics.status = 'Mic denied: ' + e.message;
      renderHUD();
      return false;
    }
  }

  async function startPTT() {
    if (state.recording) return;
    if (!(await ensureMic())) return;
    state.pcmChunks = [];
    state.recording = true;
    els.btnPtt.classList.add('recording');
    els.btnPtt.textContent = 'Listening… (Release to Commit)';
    state.lastMetrics.status = 'Recording via browser mic → Ada…';
    renderHUD();
  }

  function stopPTT() {
    if (!state.recording) return;
    state.recording = false;
    els.btnPtt.classList.remove('recording');
    els.btnPtt.textContent = 'Hold to Speak (Space)';
    const flush = state.pcmChunks;
    state.pcmChunks = [];
    uploadAudioSlice(flush, 'end');
  }

  // --- Wire UI events ---
  els.btnSeed.addEventListener('click', seedDemo);
  els.swarmSelect.addEventListener('change', () => {
    state.swarmId = els.swarmSelect.value;
    state.draftEdit = null;
    fetchSwarm(state.swarmId);
  });

  els.btnPtt.addEventListener('pointerdown', startPTT);
  window.addEventListener('pointerup', stopPTT);
  window.addEventListener('keydown', e => {
    if (e.code === 'Space' && document.activeElement !== els.cmdInput && document.activeElement !== els.adaKey && document.activeElement !== els.adaModel) {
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
      els.btnVad.textContent = 'Hands-Free VAD: ON';
      els.btnVad.classList.add('recording');
    } else {
      state.vadEnabled = false;
      state.vadSpeaking = false;
      state.pcmChunks = [];
      els.btnVad.textContent = 'Hands-Free VAD: Off';
      els.btnVad.classList.remove('recording');
    }
  });

  // Live typing emits <part> provisional ghost frames!
  els.cmdInput.addEventListener('input', () => {
    clearTimeout(state.partTimer);
    const val = els.cmdInput.value.trim();
    if (!val) return;
    state.partTimer = setTimeout(() => sendVoiceFrame('part', val), 90);
  });
  els.cmdInput.addEventListener('keydown', e => {
    if (e.key === 'Enter') {
      e.preventDefault();
      clearTimeout(state.partTimer);
      const val = els.cmdInput.value.trim();
      if (val) {
        sendVoiceFrame('end', val);
        els.cmdInput.value = '';
      }
    } else if (e.key === 'Escape') {
      e.preventDefault();
      clearTimeout(state.partTimer);
      els.cmdInput.value = '';
      sendVoiceFrame('cancel', 'scratch that');
    }
  });
  els.btnSend.addEventListener('click', () => {
    const val = els.cmdInput.value.trim();
    if (val) {
      sendVoiceFrame('end', val);
      els.cmdInput.value = '';
    }
  });
  els.btnCancel.addEventListener('click', () => {
    els.cmdInput.value = '';
    sendVoiceFrame('cancel', 'scratch that');
  });

  initFariHUD();
  loadConfig();
  connectSSE();
})();
