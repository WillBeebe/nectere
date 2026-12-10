(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const {
    qs, trim, esc, sentenceCase, formatStatusLabel, formatShortTime,
    formatDateTime, elapsedBetween, shortModelLabel, formatModelMetaCompact,
    formatModelTooltip, resolveModelMeta, compactModelTag, resolveModelBadge, redactPaths,
    dagNodeBucket, accordBucket, glyphIdForBucket, toneForBucket,
    pillClassForBucket, glyphHtml, renderTokenPopover,
  } = N.fmt;

  let dagGraph = null;
  let milestoneRunId = '';
  let seenNodeBuckets = new Map();
  let seenRunStatus = '';
  let runPollSeq = 0;
  let runPollInFlight = false;

  function ensureGraph() {
    if (dagGraph) return dagGraph;
    dagGraph = N.graph.createGraphController({
      svg: qs('dag-svg'),
      viewport: qs('graph-scroll'),
      emptyEl: qs('dag-graph-empty'),
      controlsEl: qs('dag-graph-controls'),
      legendEl: qs('dag-graph-legend-popover'),
      prefix: 'dag',
      onSelect: (node) => {
        N.state.selectedDagItem = { kind: node.kind, id: node.id };
        dagGraph.setSelectedKey(node.key);
        renderInspector();
        renderDagList();
        requestAnimationFrame(() => dagGraph.resize());
      },
      onOpenChat: (convId) => N.api.openConversation(convId),
    });
    return dagGraph;
  }

  function currentPipelineSummary() {
    return N.state.pipelines.find((p) => p.id === N.state.selectedPipelineId) || null;
  }

  function setDagError(msg) {
    const el = qs('dag-error-banner');
    if (!el) return;
    if (msg) {
      el.textContent = redactPaths(msg);
      el.classList.remove('hidden');
    } else {
      el.classList.add('hidden');
      el.textContent = '';
    }
  }

  function updateDagTabTitle() {
    if (!qs('tab-run')?.classList.contains('active')) return;
    const r = N.state.activeRun;
    if (!r) {
      N.api.setTabTitle('Nectere · DAGs');
      return;
    }
    const label = trim(r.pipeline_name || 'Run', 18);
    N.api.setTabTitle(`Nectere · ${label} (${formatStatusLabel(r.status).toLowerCase()})`);
  }

  function emitDagMilestones(run) {
    if (!run) {
      milestoneRunId = '';
      seenNodeBuckets.clear();
      seenRunStatus = '';
      return;
    }
    const seed = milestoneRunId !== run.run_id;
    if (seed) {
      milestoneRunId = run.run_id;
      seenNodeBuckets = new Map();
      seenRunStatus = run.status;
    }
    for (const n of (run.pipeline?.nodes || [])) {
      const nr = run.nodes?.[n.id];
      const b = dagNodeBucket(nr);
      const prev = seenNodeBuckets.get(n.id);
      if (!seed && prev && prev !== b) {
        const label = n.name || n.id;
        if (b === 'failed') N.ui.announceMilestone(`Stage ${label} failed`);
        else if (b === 'blocked') N.ui.announceMilestone(`Stage ${label} ended incomplete`);
        else if (b === 'ok') N.ui.announceMilestone(`Stage ${label} completed`);
        else if (b === 'running') N.ui.announceMilestone(`Stage ${label} started`);
      }
      seenNodeBuckets.set(n.id, b);
    }
    if (!seed && seenRunStatus !== run.status && ['completed', 'failed', 'cancelled'].includes(run.status)) {
      N.ui.announceMilestone(`Pipeline ${formatStatusLabel(run.status).toLowerCase()}`);
    }
    seenRunStatus = run.status;
  }

  async function refreshRunUsage(force = false) {
    const r = N.state.activeRun;
    const btn = qs('btn-dag-tokens');
    const pop = qs('dag-tokens-popover');
    if (!r) {
      N.state.runUsage = null;
      N.state.runUsageKey = '';
      renderTokenPopover(btn, pop, null, 'Stage');
      return;
    }
    const key = `${r.run_id}:${r.status}`;
    const isTerminal = !['running', 'cancelling', 'pending'].includes(r.status);
    const ttl = isTerminal ? 600_000 : 6_000;
    if (!force && N.state.runUsageKey === key && (Date.now() - N.state.runUsageAt) < ttl) return;
    N.state.runUsageKey = key;
    N.state.runUsageAt = Date.now();
    try {
      const rep = await N.api.fetch(`/api/runs/${encodeURIComponent(r.run_id)}/usage`, { method: 'GET' });
      if (N.state.activeRun?.run_id === r.run_id) {
        N.state.runUsage = rep;
        renderTokenPopover(btn, pop, rep, 'Stage');
      }
    } catch (_) {}
  }

  async function loadPipelines() {
    try {
      const data = await N.api.fetch('/api/pipelines', { method: 'GET' });
      N.state.pipelines = data.pipelines || [];
      N.state.lastSyncAt = Date.now();
      N.ui.updateFreshnessUI();
      populatePipelineSelector();
      if (!N.state.activeRun) renderSelectedPipeline();
    } catch (err) {
      setDagError(`Unable to load pipelines: ${err.message}`);
    }
  }

  function selectPipelineById(id, prefillInputs = null) {
    N.state.selectedPipelineId = id;
    N.state.activeRun = null;
    N.state.selectedDagItem = null;
    N.state.lastDagRenderSig = '';
    N.state.dagDescExpanded = false;
    populatePipelineSelector();
    renderSelectedPipeline(prefillInputs);
    renderInspector();
    renderEvents([]);
    updateDagTabTitle();
  }

  function populatePipelineSelector() {
    const pillsEl = qs('pipeline-pills');
    const pickerWrap = qs('pipeline-picker-wrap');
    const pickerBtn = qs('btn-pipeline-picker');
    const pickerList = qs('pipeline-picker-list');
    if (!pillsEl) return;

    if (!N.state.selectedPipelineId && N.state.pipelines.length) {
      N.state.selectedPipelineId = N.state.pipelines[0].id;
    }

    const usePicker = N.state.pipelines.length > 6;
    pillsEl.classList.toggle('hidden', usePicker);
    pickerWrap?.classList.toggle('hidden', !usePicker);

    if (usePicker && pickerBtn && pickerList) {
      const cur = currentPipelineSummary();
      pickerBtn.textContent = `${cur ? cur.name : 'Choose template'} ▾`;
      pickerList.innerHTML = N.state.pipelines.map((p) => `
        <div class="run-picker-item${p.id === N.state.selectedPipelineId ? ' active' : ''}" role="button" tabindex="0" data-pipeline-id="${esc(p.id)}">
          <div class="flat-row-main">
            <div class="flat-row-title">${esc(p.name)}${p.parse_error ? ' (!)' : ''}</div>
            ${p.description ? `<div class="flat-row-sub">${esc(trim(p.description, 56))}</div>` : ''}
          </div>
        </div>
      `).join('');
      return;
    }

    pillsEl.innerHTML = N.state.pipelines.map((p) => {
      const active = p.id === N.state.selectedPipelineId;
      return `<button type="button" class="pipeline-pill${active ? ' active' : ''}" role="radio" aria-checked="${active}" data-pipeline-id="${esc(p.id)}">${esc(p.name)}${p.parse_error ? ' (!)' : ''}</button>`;
    }).join('');
  }

  async function loadRuns() {
    try {
      const resp = await N.api.fetch('/api/runs', { method: 'GET' });
      N.state.runs = resp.runs || [];
      const countEl = qs('dag-runs-count');
      if (countEl) countEl.textContent = String(N.state.runs.length);
      renderRunsPopover();
      if (!N.state.activeRun && !N.state.userExitedRun) {
        const live = N.state.runs.find((r) => r.status === 'running');
        if (live) {
          N.state.activeRun = live;
          renderActiveRun(true);
        }
      }
    } catch (_) {}
  }

  function renderRunsPopover() {
    const list = qs('dag-runs-list');
    if (!list) return;
    if (!N.state.runs.length) {
      list.innerHTML = '<p class="empty-hint" style="padding:8px;">No runs yet.</p>';
      return;
    }
    list.innerHTML = N.state.runs.map((r) => {
      const isActive = N.state.activeRun?.run_id === r.run_id;
      const bucket = r.status === 'completed' ? 'ok' : r.status === 'failed' ? 'failed' : r.status === 'running' ? 'running' : 'cancelled';
      const title = r.inputs?.topic ? trim(r.inputs.topic, 38) : r.pipeline_name;
      return `
        <div class="run-picker-item${isActive ? ' active' : ''}" role="button" tabindex="0" data-open-run="${esc(r.run_id)}">
          <div class="flat-row-lead">
            ${glyphHtml(glyphIdForBucket(bucket), toneForBucket(bucket), 12)}
            <div class="flat-row-main">
              <div class="flat-row-title">${esc(title)}</div>
              <div class="flat-row-sub tnum">${esc(r.pipeline_name)} · ${esc(formatDateTime(r.created_at).slice(0, 16))}</div>
            </div>
          </div>
          ${['failed', 'cancelled'].includes(r.status)
            ? `<button type="button" class="btn-secondary btn-sm" data-resume-run="${esc(r.run_id)}">Resume</button>`
            : `<span class="pill ${pillClassForBucket(bucket)}">${esc(formatStatusLabel(r.status))}</span>`}
        </div>
      `;
    }).join('');
  }

  function exitRunView(prefillFromRun = null) {
    const prevRun = prefillFromRun || null;
    N.state.userExitedRun = true;
    N.state.activeRun = null;
    N.state.selectedDagItem = null;
    N.state.lastDagRenderSig = '';
    N.state.runUsage = null;
    N.state.runUsageKey = '';
    renderTokenPopover(qs('btn-dag-tokens'), qs('dag-tokens-popover'), null, 'Stage');
    N.ui.closeAllPopovers();
    if (prevRun) {
      const match = N.state.pipelines.find((p) => p.name === prevRun.pipeline_name || p.id === prevRun.pipeline_name);
      if (match) N.state.selectedPipelineId = match.id;
      populatePipelineSelector();
      renderSelectedPipeline(prevRun.inputs || null);
      qs('inputs-required')?.querySelector('textarea, input')?.focus();
    } else {
      renderSelectedPipeline(null);
    }
    renderInspector();
    renderEvents([]);
    updateDagTabTitle();
  }

  function renderDagActionButtons() {
    const r = N.state.activeRun;
    const isRunning = r?.status === 'running' || r?.status === 'cancelling';
    const isResumable = Boolean(r && ['failed', 'cancelled'].includes(r.status));

    qs('btn-dag-back')?.classList.toggle('hidden', !r);
    qs('btn-cancel')?.classList.toggle('hidden', !isRunning);
    qs('btn-resume')?.classList.toggle('hidden', !isResumable);
    qs('menu-dag-rerun')?.classList.toggle('hidden', !r || isRunning);
    qs('menu-dag-coord')?.classList.toggle('hidden', !r?.coordinator_conversation_id);
  }

  function syncPipelineDesc(p) {
    const btn = qs('pipeline-desc');
    if (!btn) return;
    const desc = (p?.description || '').trim();
    if (!desc) {
      btn.classList.add('hidden');
      return;
    }
    btn.textContent = desc;
    btn.classList.remove('hidden');
    btn.style.whiteSpace = N.state.dagDescExpanded ? 'normal' : 'nowrap';
    btn.setAttribute('aria-expanded', String(N.state.dagDescExpanded));
  }

  function renderSelectedPipeline(prefillInputs = null) {
    const p = currentPipelineSummary();
    qs('dag-launcher')?.classList.remove('hidden');
    qs('dag-status-glyph')?.classList.add('hidden');
    const titleEl = qs('dag-hero-title');
    if (titleEl) {
      titleEl.textContent = p ? p.name : 'Pipelines';
      titleEl.title = p ? p.name : 'Pipelines';
    }
    syncPipelineDesc(p);
    setDagError(p?.parse_error ? `Pipeline YAML error: ${p.parse_error}` : null);

    const reqBox = qs('inputs-required');
    const optBox = qs('inputs-optional');
    const optWrap = qs('inputs-optional-wrap');
    if (reqBox && optBox && optWrap) {
      reqBox.innerHTML = '';
      optBox.innerHTML = '';
      const entries = Object.entries(p?.plan?.Pipeline?.inputs || {});
      const reqEntries = entries.filter(([, spec]) => spec.required);
      const optEntries = entries.filter(([, spec]) => !spec.required);
      const hasPrefilledOpt = Boolean(prefillInputs && optEntries.some(([k, spec]) => prefillInputs[k] && prefillInputs[k] !== (spec.default || '')));
      const tuckOptional = optEntries.length >= 2 || (optEntries.length === 1 && reqEntries.length > 0 && Boolean(optEntries[0][1].default));

      const makeField = ([key, spec], isHero) => {
        const div = document.createElement('div');
        div.className = 'field';
        const inputId = `dag-input-${key.replace(/[^a-zA-Z0-9_-]/g, '_')}`;
        const lbl = document.createElement('label');
        lbl.htmlFor = inputId;
        lbl.textContent = `${sentenceCase(key)}${spec.required ? ' *' : ''}`;
        let inp;
        if (isHero) {
          inp = document.createElement('textarea');
          inp.className = 'topic-input';
          inp.rows = 2;
          inp.addEventListener('keydown', (e) => {
            if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
              e.preventDefault();
              launchSelectedPipeline();
            }
          });
        } else {
          inp = document.createElement('input');
          inp.type = 'text';
        }
        inp.id = inputId;
        inp.dataset.inputKey = key;
        inp.required = Boolean(spec.required);
        inp.value = (prefillInputs && prefillInputs[key] !== undefined) ? prefillInputs[key] : (spec.default || '');
        inp.placeholder = spec.description || `Describe ${key}…`;
        div.appendChild(lbl);
        div.appendChild(inp);
        return div;
      };

      reqEntries.forEach((e, i) => reqBox.appendChild(makeField(e, i === 0)));
      if (tuckOptional) {
        optWrap.classList.remove('hidden');
        optWrap.open = hasPrefilledOpt;
        qs('inputs-optional-summary').textContent = `Options (${optEntries.length})`;
        optEntries.forEach((e) => optBox.appendChild(makeField(e, false)));
      } else {
        optWrap.classList.add('hidden');
        optEntries.forEach((e, i) => reqBox.appendChild(makeField(e, reqEntries.length === 0 && i === 0)));
      }
    }

    const stages = (p?.plan?.Pipeline?.nodes || []).length;
    const gates = (p?.plan?.Pipeline?.gates || []).length;
    const sumEl = qs('dag-summary-text');
    if (sumEl) {
      sumEl.textContent = stages
        ? `Preview · ${stages} stage${stages === 1 ? '' : 's'}${gates ? ` · ${gates} gate${gates === 1 ? '' : 's'}` : ''}`
        : 'No pipelines found';
    }
    qs('dag-summary-elapsed')?.classList.add('hidden');
    qs('btn-dag-contextual')?.classList.add('hidden');
    qs('dag-mode-group')?.classList.toggle('hidden', stages + gates <= 4);

    renderDagActionButtons();
    renderDagTopology(p?.plan?.Pipeline || null, null, true);
  }

  function renderActiveRun(immediate = false) {
    const r = N.state.activeRun;
    if (!r) return;

    const sig = [
      r.run_id,
      r.status,
      r.updated_at || '',
      (r.events || []).length,
      r.error || '',
      N.state.dagMode,
      N.ui?.getModelIconPack?.() || 'elements',
      Object.values(r.nodes || {}).map((n) => `${n.id}:${n.status}:${n.outcome || ''}:${n.turns || 0}:${n.model_enum || ''}:${n.model_label || ''}`).sort().join(','),
      Object.values(r.gates || {}).map((g) => `${g.id}:${g.status}:${g.winning_option || ''}`).sort().join(','),
    ].join('|');

    if (!immediate && sig === N.state.lastDagRenderSig) return;
    N.state.lastDagRenderSig = sig;

    qs('dag-launcher')?.classList.add('hidden');
    const heroText = r.inputs?.topic ? trim(r.inputs.topic, 80) : r.pipeline_name;
    const titleEl = qs('dag-hero-title');
    if (titleEl) {
      titleEl.textContent = heroText;
      titleEl.title = r.inputs?.topic || r.pipeline_name;
    }

    const runBucket = r.status === 'completed' ? 'ok' : r.status === 'failed' ? 'failed' : r.status === 'running' ? 'running' : 'cancelled';
    const glyphSlot = qs('dag-status-glyph');
    if (glyphSlot) {
      glyphSlot.innerHTML = glyphHtml(glyphIdForBucket(runBucket), toneForBucket(runBucket), 14);
      glyphSlot.classList.remove('hidden');
    }

    const nodes = r.pipeline?.nodes || [];
    const gates = r.pipeline?.gates || [];
    const done = nodes.filter((n) => dagNodeBucket(r.nodes?.[n.id]) === 'ok').length;
    const running = nodes.filter((n) => dagNodeBucket(r.nodes?.[n.id]) === 'running').length;
    const firstIssue = nodes.find((n) => ['failed', 'blocked'].includes(dagNodeBucket(r.nodes?.[n.id])));

    const parts = [formatStatusLabel(r.status)];
    if (nodes.length) parts.push(`${done}/${nodes.length} done`);
    if (running) parts.push(`${running} running`);
    if (r.pipeline_name && r.inputs?.topic) parts.push(r.pipeline_name);
    qs('dag-summary-text').textContent = parts.join(' · ');

    const elapsedEl = qs('dag-summary-elapsed');
    if (elapsedEl && r.created_at) {
      const endTs = ['running', 'cancelling', 'pending'].includes(r.status) ? '' : (r.finished_at || r.updated_at || '');
      elapsedEl.dataset.elapsedSince = r.created_at;
      elapsedEl.dataset.elapsedEnd = endTs;
      elapsedEl.textContent = elapsedBetween(r.created_at, endTs);
      elapsedEl.classList.remove('hidden');
    } else {
      elapsedEl?.classList.add('hidden');
    }

    qs('dag-mode-group')?.classList.toggle('hidden', nodes.length + gates <= 4);

    const cta = qs('btn-dag-contextual');
    if (cta) {
      if (firstIssue) {
        cta.textContent = 'Inspect failure';
        cta.className = 'btn-danger-soft btn-sm';
        cta.onclick = () => {
          N.state.selectedDagItem = { kind: 'node', id: firstIssue.id };
          const key = `node:${firstIssue.id}`;
          ensureGraph().focusNode(key);
          ensureGraph().setSelectedKey(key);
          renderInspector();
          renderDagList();
        };
      } else {
        cta.className = 'btn-secondary btn-sm hidden';
        cta.onclick = null;
      }
    }

    setDagError(r.error ? `Run error: ${r.error}` : null);
    renderDagActionButtons();
    renderDagTopology(r.pipeline, r, immediate || ['completed', 'failed', 'cancelled'].includes(r.status));
    renderInspector();
    renderEvents(r.events || []);
    refreshRunUsage(false);
    emitDagMilestones(r);
    updateDagTabTitle();
  }

  function renderDagTopology(pipeline, run, immediate) {
    const isGraph = N.state.dagMode === 'graph';
    qs('dag-graph-view')?.classList.toggle('hidden', !isGraph);
    qs('dag-list-view')?.classList.toggle('hidden', isGraph);
    if (!isGraph) {
      renderDagList();
      return;
    }

    const pNodes = pipeline?.nodes || [];
    const pGates = pipeline?.gates || [];
    const nodes = [];
    const edges = [];

    for (const n of pNodes) {
      const nr = run?.nodes?.[n.id];
      const bucket = dagNodeBucket(nr);
      const label = n.name || n.id;
      const rawModelStr = nr?.model_label || n.model || '';
      const modelMeta = resolveModelMeta(N.state.models, nr?.model_enum, rawModelStr || 'Default', nr?.bucket_id);
      const modelTxt = shortModelLabel(nr?.model_label || modelMeta?.label || n.model || 'Default');
      const modelInput = (nr?.model_enum || rawModelStr)
        ? { model_enum: nr?.model_enum || modelMeta?.model_enum || '', model_label: nr?.model_label || '', label: modelMeta?.label || '', model: n.model || '' }
        : '';
      const modelBadge = modelInput ? resolveModelBadge(modelInput, N.state.models) : null;
      const modelTag = modelBadge?.text || (modelInput ? compactModelTag(modelInput, N.state.models) : '');
      const modelTip = formatModelTooltip(modelMeta);
      let subtitle;
      if (run && nr) {
        const dur = nr.started_at ? elapsedBetween(nr.started_at, nr.finished_at || (nr.status === 'running' ? '' : run.updated_at)) : '';
        const stWord = (nr.status === 'completed' && nr.outcome && nr.outcome !== 'accepted')
          ? formatStatusLabel(nr.outcome)
          : formatStatusLabel(nr.status);
        subtitle = dur ? `${stWord} · ${dur}` : stWord;
      } else {
        subtitle = n.agent ? `${modelTxt} · ${n.agent}` : modelTxt;
      }
      nodes.push({
        key: `node:${n.id}`,
        kind: 'node',
        id: n.id,
        shape: 'rect',
        title: label,
        subtitle,
        tooltip: `${label} (${modelTxt}) — ${subtitle}${modelTip ? `\n${modelTip}` : ''}${nr?.conversation_id ? '\nDouble-click to open chat' : ''}`,
        bucket,
        convId: nr?.conversation_id || '',
        modelTag,
        modelBadge,
      });
    }

    for (const g of pGates) {
      const gr = run?.gates?.[g.id];
      const bucket = accordBucket({ phase: gr?.status || 'pending' });
      const subtitle = gr?.winning_option
        ? `Winner: ${gr.winning_option}`
        : `${(g.voters || []).length} voter${(g.voters || []).length === 1 ? '' : 's'}`;
      nodes.push({
        key: `gate:${g.id}`,
        kind: 'gate',
        id: g.id,
        shape: 'hex',
        accordType: 'public',
        title: g.id,
        subtitle,
        tooltip: `AccordGate ${g.id} — ${subtitle}`,
        bucket,
      });
    }

    let hasHandoff = false;
    let hasContinue = false;
    let hasFork = false;
    let hasGate = pGates.length > 0;

    for (const g of pGates) {
      for (const voter of (g.voters || [])) {
        edges.push({
          key: `node:${voter}->gate:${g.id}:gate`,
          from: `node:${voter}`,
          to: `gate:${g.id}`,
          kind: 'gate',
          label: 'vote',
          isBranchCondition: false,
        });
      }
    }
    for (const n of pNodes) {
      for (const dep of (n.depends_on || [])) {
        let kind = 'handoff';
        let label = '';
        let isBranch = false;
        if (n.session_mode === 'continue_session' && n.session_from === dep.node) {
          kind = 'continue';
          label = 'continue';
          hasContinue = true;
        } else if (n.session_mode === 'fork_session' && n.session_from === dep.node) {
          kind = 'fork';
          label = 'fork';
          hasFork = true;
        } else {
          hasHandoff = true;
        }
        if (dep.outcome && dep.outcome !== 'accepted') {
          label = `on ${dep.outcome}`;
          isBranch = true;
        }
        edges.push({
          key: `node:${dep.node}->node:${n.id}:${kind}`,
          from: `node:${dep.node}`,
          to: `node:${n.id}`,
          kind,
          label,
          isBranchCondition: isBranch,
        });
      }
      for (const gd of (n.gate_dependencies || [])) {
        const gid = gd.gate || gd.gate_id;
        hasGate = true;
        const opt = gd.option_id || '';
        edges.push({
          key: `gate:${gid}->node:${n.id}:gate`,
          from: `gate:${gid}`,
          to: `node:${n.id}`,
          kind: 'gate',
          label: opt || 'gate',
          isBranchCondition: Boolean(opt),
        });
      }
    }

    const legend = [];
    if (hasHandoff) legend.push({ swatch: '<span class="leg-line"></span>', label: 'Handoff' });
    if (hasContinue) legend.push({ swatch: '<span class="leg-line dash"></span>', label: 'Continue session' });
    if (hasFork) legend.push({ swatch: '<span class="leg-line dot"></span>', label: 'Fork session' });
    if (hasGate) legend.push({ swatch: '<span class="leg-hex"></span>', label: 'Accord gate' });

    const graphId = run ? `run:${run.run_id}` : `preview:${N.state.selectedPipelineId || 'none'}`;
    ensureGraph().update({
      graphId,
      nodes,
      edges,
      legend,
      selectedKey: N.state.selectedDagItem ? `${N.state.selectedDagItem.kind}:${N.state.selectedDagItem.id}` : null,
      emptyText: 'Select a pipeline to preview stages.',
    }, { immediate });
  }

  function renderDagList() {
    const box = qs('dag-list-view');
    if (!box) return;
    const run = N.state.activeRun;
    const pipeline = run?.pipeline || currentPipelineSummary()?.plan?.Pipeline;
    const pNodes = pipeline?.nodes || [];
    const pGates = pipeline?.gates || [];
    if (!pNodes.length && !pGates.length) {
      box.innerHTML = '<p class="empty-hint">No stages in this pipeline.</p>';
      return;
    }
    box.innerHTML = pNodes.map((n) => {
      const nr = run?.nodes?.[n.id];
      const bucket = dagNodeBucket(nr);
      const sel = N.state.selectedDagItem?.kind === 'node' && N.state.selectedDagItem.id === n.id;
      const modelTxt = shortModelLabel(nr?.model_label || n.model || 'Default');
      const modelMeta = resolveModelMeta(N.state.models, nr?.model_enum, nr?.model_label || n.model, nr?.bucket_id);
      const modelCompact = modelMeta ? formatModelMetaCompact(modelMeta) : '';
      const modelTip = formatModelTooltip(modelMeta);
      const modelDisplay = modelCompact ? `${modelTxt} [${modelCompact}]` : modelTxt;
      const dur = nr?.started_at ? ` · ${elapsedBetween(nr.started_at, nr.finished_at || '')}` : '';
      return `
        <div class="flat-row${sel ? ' selected' : ''}" role="button" tabindex="0" data-dag-pick-kind="node" data-dag-pick-id="${esc(n.id)}">
          <div class="flat-row-lead">
            ${glyphHtml(glyphIdForBucket(bucket), toneForBucket(bucket), 13)}
            <div class="flat-row-main">
              <div class="flat-row-title">${esc(n.name || n.id)}</div>
              <div class="flat-row-sub tnum"${modelTip ? ` title="${esc(modelTip)}"` : ''}>${esc(modelDisplay)}${esc(dur)}</div>
            </div>
          </div>
          <span class="pill ${pillClassForBucket(bucket)}">${esc(formatStatusLabel(nr?.status || 'pending'))}</span>
        </div>
      `;
    }).join('') + pGates.map((g) => {
      const gr = run?.gates?.[g.id];
      const bucket = accordBucket({ phase: gr?.status || 'pending' });
      const sel = N.state.selectedDagItem?.kind === 'gate' && N.state.selectedDagItem.id === g.id;
      return `
        <div class="flat-row${sel ? ' selected' : ''}" role="button" tabindex="0" data-dag-pick-kind="gate" data-dag-pick-id="${esc(g.id)}">
          <div class="flat-row-lead">
            ${glyphHtml(glyphIdForBucket(bucket), toneForBucket(bucket, { accord: true }), 13)}
            <div class="flat-row-main">
              <div class="flat-row-title">${esc(g.id)}</div>
              <div class="flat-row-sub tnum">${gr?.winning_option ? `Winner: ${esc(gr.winning_option)}` : `${(g.voters || []).length} voters`}</div>
            </div>
          </div>
          <span class="pill ${pillClassForBucket(bucket, { accord: true })}">${esc(formatStatusLabel(gr?.status || 'pending'))}</span>
        </div>
      `;
    }).join('');
  }

  function renderInspector() {
    const split = qs('dag-workspace-split');
    const panel = qs('dag-inspector-panel');
    const body = qs('inspector-body');
    const peekBtn = qs('btn-peek-node');
    const swarmBtn = qs('btn-open-node-swarm');
    const title = qs('inspector-title');
    const sel = N.state.selectedDagItem;

    const close = () => {
      panel?.classList.add('hidden');
      peekBtn?.classList.add('hidden');
      swarmBtn?.classList.add('hidden');
      split?.classList.remove('has-inspector');
      N.ui.syncSheetBodyPadding();
    };

    if (!sel || !panel || !body) {
      close();
      return;
    }

    const run = N.state.activeRun;
    const pipeline = run?.pipeline || currentPipelineSummary()?.plan?.Pipeline;
    panel.classList.remove('hidden');
    split?.classList.add('has-inspector');
    N.ui.syncSheetBodyPadding();

    if (sel.kind === 'gate') {
      peekBtn.classList.add('hidden');
      swarmBtn.classList.add('hidden');
      const spec = (pipeline?.gates || []).find((g) => g.id === sel.id);
      const gr = run?.gates?.[sel.id];
      title.textContent = sel.id;

      const rows = [
        ['Status', formatStatusLabel(gr?.status || 'pending')],
        ['Winner', gr?.winning_option || '—'],
        ['Voters', (spec?.voters || []).join(', ') || '—'],
        ['Options', (spec?.options || []).join(', ') || '—'],
      ];
      if (spec?.purpose) rows.push(['Purpose', spec.purpose]);
      if (gr?.error) rows.push(['Error', redactPaths(gr.error)]);

      let html = '';
      if (gr?.status === 'failed') {
        html += `
          <div class="inspector-callout">
            <span>Accord gate failed.</span>
            <button type="button" class="btn-secondary btn-sm" id="btn-dag-diagnose">Ask Antigravity to diagnose</button>
          </div>
        `;
      }
      html += '<div class="kv-grid">' + rows.map(([k, v]) =>
        `<div class="kv-k">${esc(k)}</div><div class="kv-v">${esc(String(v))}</div>`
      ).join('') + '</div>';

      if (gr?.votes?.length) {
        html += '<div class="sub-heading">Votes</div>';
        html += gr.votes.map((v) => `
          <div class="event-row">
            <div class="event-head">
              <span>${esc(v.voter)}</span>
              <span class="pill pill-info">${esc(v.option || v.choice || '')}</span>
            </div>
            ${v.rationale ? `<div class="event-detail">${esc(v.rationale)}</div>` : ''}
          </div>
        `).join('');
      }
      if (gr?.outcome_hash) {
        html += `<details class="disclosure-inline"><summary class="disclosure-link">Technical details</summary><div class="kv-grid" style="margin-top:8px;margin-bottom:0;"><div class="kv-k">Outcome hash</div><div class="kv-v mono">${esc(gr.outcome_hash)}</div></div></details>`;
      }
      body.innerHTML = html;
      qs('btn-dag-diagnose')?.addEventListener('click', () => {
        N.api.handoffToChat({
          prompt: `Diagnose failed AccordGate "${sel.id}" in pipeline "${run?.pipeline_name || 'DAG'}". Error: ${redactPaths(gr?.error || 'unknown')}.`,
          targetConvId: run?.coordinator_conversation_id || N.api.currentConvId(),
          title: `Diagnose gate ${sel.id}`,
        });
      });
      return;
    }

    const nr = run?.nodes?.[sel.id];
    const spec = (pipeline?.nodes || []).find((x) => x.id === sel.id);
    title.textContent = spec?.name || sel.id;

    if (nr?.conversation_id) {
      peekBtn.classList.remove('hidden');
      peekBtn.onclick = () => N.api.openConversation(nr.conversation_id);
    } else {
      peekBtn.classList.add('hidden');
    }

    if (nr?.nexum_swarm_id) {
      swarmBtn.classList.remove('hidden');
      swarmBtn.onclick = () => {
        N.state.selectedSwarmId = nr.nexum_swarm_id;
        N.state.autoFollowConv = false;
        N.switchTopTab('swarm');
      };
    } else {
      swarmBtn.classList.add('hidden');
    }

    const bucket = dagNodeBucket(nr);
    let callout = '';
    if (bucket === 'failed' || bucket === 'blocked') {
      callout = `
        <div class="inspector-callout${bucket === 'blocked' ? ' warn' : ''}">
          <span>${esc(redactPaths(nr?.error || nr?.assessment || `Stage ${formatStatusLabel(nr?.outcome || nr?.status).toLowerCase()}.`))}</span>
          <button type="button" class="btn-secondary btn-sm" id="btn-dag-diagnose">Ask Antigravity to diagnose</button>
        </div>
      `;
    }

    const statusVal = nr ? `${formatStatusLabel(nr.status)}${nr.outcome ? ` (${nr.outcome})` : ''}` : 'Not run yet';
    const modelDisplayRaw = nr?.model_label || spec?.model || 'Agent default';
    const modelMeta = resolveModelMeta(N.state.models, nr?.model_enum, nr?.model_label || spec?.model, nr?.bucket_id);
    const modelCompact = modelMeta ? formatModelMetaCompact(modelMeta) : '';
    const modelTip = formatModelTooltip(modelMeta);
    const modelText = modelCompact ? `${modelDisplayRaw} [${modelCompact}]` : modelDisplayRaw;
    const fallbackBadgeHtml = nr?.fallback_from_3p
      ? ` <span class="pill pill-warn" title="${esc(nr.original_model ? `Fallback from ${nr.original_model} to Google (${modelDisplayRaw})` : `Fallback from 3P to Google (${modelDisplayRaw})`)}">3P→G</span>`
      : '';
    const modelRowHtml = `<div class="kv-k">Model</div><div class="kv-v">${modelTip ? `<span title="${esc(modelTip)}">${esc(modelText)}</span>` : esc(modelText)}${fallbackBadgeHtml}</div>`;

    const primaryRows = [
      ['Status', statusVal],
      ['Agent', spec?.agent || 'Inherited session'],
    ];
    if (nr?.started_at) {
      primaryRows.push(['Duration', elapsedBetween(nr.started_at, nr.finished_at || '')]);
    }
    if (nr?.assessment && bucket !== 'failed' && bucket !== 'blocked') {
      primaryRows.push(['Assessment', redactPaths(nr.assessment)]);
    }

    const techRows = [
      ['Node ID', sel.id],
      ['Session mode', `${spec?.session_mode || 'new_session'}${spec?.session_from ? ` ← ${spec.session_from}` : ''}`],
      ['Swarm mode', spec?.swarm_mode || (spec?.swarm ? 'native' : 'none')],
      ['Activity', nr ? `${nr.turns || 0} turn(s) · ${nr.questions_answered || 0} Q&A · ${nr.permissions_solved || 0} perms` : '—'],
      ['Nexum digest', nr?.handoff_digest || '—'],
    ];

    let html = callout + '<div class="kv-grid">' +
      `<div class="kv-k">${esc(primaryRows[0][0])}</div><div class="kv-v">${esc(String(primaryRows[0][1]))}</div>` +
      modelRowHtml +
      primaryRows.slice(1).map(([k, v]) => `<div class="kv-k">${esc(k)}</div><div class="kv-v">${esc(String(v))}</div>`).join('') +
      '</div>';

    if (nr?.output) {
      html += `<div class="sub-heading">Output</div><pre class="output-pre">${esc(redactPaths(nr.output))}</pre>`;
    } else if (spec?.prompt) {
      html += `<div class="sub-heading">Prompt template</div><pre class="output-pre">${esc(spec.prompt)}</pre>`;
    }

    html += `
      <details class="disclosure-inline">
        <summary class="disclosure-link">Technical details</summary>
        <div class="kv-grid" style="margin-top:8px;margin-bottom:0;">
          ${techRows.map(([k, v]) => `<div class="kv-k">${esc(k)}</div><div class="kv-v mono">${esc(String(v))}</div>`).join('')}
        </div>
      </details>
    `;

    body.innerHTML = html;
    qs('btn-dag-diagnose')?.addEventListener('click', () => {
      const prompt = [
        `Diagnose stage "${spec?.name || sel.id}" in pipeline "${run?.pipeline_name || 'DAG'}".`,
        `- Status: ${nr?.status || 'unknown'}${nr?.outcome ? ` (${nr.outcome})` : ''}`,
        nr?.error ? `- Error: ${redactPaths(nr.error)}` : '',
        nr?.assessment ? `- Assessment: ${redactPaths(nr.assessment)}` : '',
        nr?.handoff_digest ? `- Handoff digest: ${nr.handoff_digest.slice(0, 16)}` : '',
        'Explain the failure cleanly and suggest how to fix and resume the run.',
      ].filter(Boolean).join('\n');
      N.api.handoffToChat({
        prompt,
        targetConvId: run?.coordinator_conversation_id || nr?.conversation_id || N.api.currentConvId(),
        title: `Diagnose ${spec?.name || sel.id}`,
      });
    });
  }

  function closeDagInspector() {
    if (!N.state.selectedDagItem) return false;
    N.state.selectedDagItem = null;
    ensureGraph().setSelectedKey(null);
    renderInspector();
    if (N.state.dagMode === 'list') renderDagList();
    requestAnimationFrame(() => ensureGraph().resize());
    return true;
  }

  function renderEvents(events) {
    const details = qs('dag-events-details');
    if (!details) return;
    details.classList.toggle('hidden', !events.length);
    qs('events-count').textContent = String(events.length);
    qs('events-list').innerHTML = events.slice().reverse().map((ev) => `
      <div class="event-row">
        <div class="event-head">
          <span>${esc(ev.node_id)} · ${esc(redactPaths(ev.summary))}</span>
          <span class="muted-text tnum">${esc(formatShortTime(ev.timestamp))}</span>
        </div>
        ${ev.detail ? `<div class="event-detail">${esc(redactPaths(ev.detail).slice(0, 320))}</div>` : ''}
      </div>
    `).join('');
  }

  async function launchSelectedPipeline() {
    const p = currentPipelineSummary();
    if (!p) return;
    setDagError(null);
    const inputs = {};
    let firstMissing = null;
    qs('dag-inputs-form')?.querySelectorAll('[data-input-key]').forEach((inp) => {
      const val = inp.value.trim();
      if (inp.required && !val && !firstMissing) firstMissing = inp;
      if (val !== '') inputs[inp.dataset.inputKey] = inp.value;
    });
    if (firstMissing) {
      setDagError(`Fill in "${sentenceCase(firstMissing.dataset.inputKey)}" to start.`);
      firstMissing.focus();
      return;
    }

    const btn = qs('btn-run');
    btn.disabled = true;
    btn.textContent = 'Starting…';
    try {
      const resp = await N.api.fetch('/api/runs', {
        method: 'POST',
        body: JSON.stringify({
          pipeline_id: p.id,
          inputs,
          workspace_uris: N.state.workspaceUris,
        }),
      });
      N.state.userExitedRun = false;
      N.state.activeRun = resp.run;
      N.state.selectedDagItem = null;
      N.state.lastDagRenderSig = '';
      renderActiveRun(true);
      loadRuns();
      N.ui.showToast(`Started "${p.name}".`, { variant: 'ok' });
    } catch (err) {
      setDagError(`Could not start pipeline: ${err.message}`);
    } finally {
      btn.disabled = false;
      btn.textContent = 'Run pipeline';
    }
  }

  async function pollActiveRun() {
    if (runPollInFlight) return;
    const r = N.state.activeRun;
    if (!r || !['running', 'cancelling', 'pending'].includes(r.status)) return;
    const targetRunId = r.run_id;
    const seq = ++runPollSeq;
    runPollInFlight = true;
    try {
      const resp = await N.api.fetch(`/api/runs/${encodeURIComponent(targetRunId)}`, { method: 'GET' });
      if (seq !== runPollSeq || N.state.activeRun?.run_id !== targetRunId) return;
      N.state.activeRun = resp.run;
      N.state.lastSyncAt = Date.now();
      N.state.consecutiveErrors = 0;
      N.ui.setOutage('');
      N.ui.updateFreshnessUI();
      renderActiveRun(false);
      if (['completed', 'failed', 'cancelled'].includes(resp.run.status)) {
        N.refreshHealth();
        loadRuns();
        refreshRunUsage(true);
      }
    } catch (err) {
      if (seq !== runPollSeq || err?.name === 'AbortError') return;
      N.state.consecutiveErrors += 1;
      N.ui.updateFreshnessUI();
      if (err.status !== 401 && N.state.consecutiveErrors >= 2) {
        N.ui.setOutage('Reconnecting to sidecar — showing last-known pipeline state.');
      }
    } finally {
      if (seq === runPollSeq) {
        runPollInFlight = false;
      }
    }
  }

  function bindDagEvents() {
    const onPickPipeline = (e) => {
      const item = e.target.closest('[data-pipeline-id]');
      if (!item) return;
      N.ui.closeAllPopovers();
      selectPipelineById(item.dataset.pipelineId, null);
    };
    qs('pipeline-pills')?.addEventListener('click', onPickPipeline);
    qs('pipeline-picker-list')?.addEventListener('click', onPickPipeline);
    qs('pipeline-picker-list')?.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        onPickPipeline(e);
      }
    });

    qs('pipeline-desc')?.addEventListener('click', () => {
      N.state.dagDescExpanded = !N.state.dagDescExpanded;
      syncPipelineDesc(currentPipelineSummary());
    });

    qs('btn-run')?.addEventListener('click', launchSelectedPipeline);
    qs('dag-inputs-form')?.addEventListener('submit', (e) => {
      e.preventDefault();
      launchSelectedPipeline();
    });

    qs('btn-dag-back')?.addEventListener('click', () => exitRunView(null));
    qs('btn-dag-inspector-close')?.addEventListener('click', closeDagInspector);

    qs('menu-dag-rerun')?.addEventListener('click', () => {
      const prev = N.state.activeRun;
      exitRunView(prev);
    });
    qs('menu-dag-coord')?.addEventListener('click', () => {
      N.ui.closeAllPopovers();
      N.api.openConversation(N.state.activeRun?.coordinator_conversation_id);
    });
    qs('menu-dag-edit')?.addEventListener('click', () => {
      N.ui.closeAllPopovers();
      const r = N.state.activeRun;
      const p = r
        ? N.state.pipelines.find((x) => x.name === r.pipeline_name || x.id === r.pipeline_name)
        : currentPipelineSummary();
      if (!p?.path) {
        N.ui.showToast('No YAML source file available for this pipeline.', { variant: 'warn' });
        return;
      }
      N.api.openWorkspaceFile(p.path);
    });
    qs('menu-dag-new')?.addEventListener('click', () => {
      N.ui.closeAllPopovers();
      const cur = currentPipelineSummary();
      const hint = cur ? ` Use the "${cur.name}" template as a style reference.` : '';
      N.api.handoffToChat({
        prompt: `/dag — help me author and validate a new reusable Nectere pipeline YAML for this workspace.${hint}`,
        targetConvId: N.api.currentConvId(),
        title: 'New Nectere pipeline',
      });
    });

    qs('btn-cancel')?.addEventListener('click', async () => {
      const r = N.state.activeRun;
      if (!r) return;
      const btn = qs('btn-cancel');
      btn.disabled = true;
      btn.textContent = 'Stopping…';
      try {
        await N.api.fetch(`/api/runs/${encodeURIComponent(r.run_id)}/cancel`, { method: 'POST', body: '{}' });
        N.ui.showToast('Stopping pipeline run…', { variant: 'warn' });
        await pollActiveRun();
        loadRuns();
      } catch (err) {
        setDagError(`Could not stop run: ${err.message}`);
      } finally {
        btn.disabled = false;
        btn.textContent = 'Stop run';
      }
    });

    qs('btn-resume')?.addEventListener('click', async () => {
      const r = N.state.activeRun;
      if (!r) return;
      const btn = qs('btn-resume');
      btn.disabled = true;
      btn.textContent = 'Resuming…';
      try {
        const resp = await N.api.fetch(`/api/runs/${encodeURIComponent(r.run_id)}/resume`, { method: 'POST', body: '{}' });
        N.state.userExitedRun = false;
        N.state.activeRun = resp.run;
        N.state.lastDagRenderSig = '';
        renderActiveRun(true);
        loadRuns();
        N.ui.showToast('Resumed pipeline run.', { variant: 'ok' });
      } catch (err) {
        setDagError(`Could not resume run: ${err.message}`);
      } finally {
        btn.disabled = false;
        btn.textContent = 'Resume run';
      }
    });

    qs('dag-runs-list')?.addEventListener('click', async (e) => {
      const resumeBtn = e.target.closest('[data-resume-run]');
      if (resumeBtn) {
        e.stopPropagation();
        resumeBtn.disabled = true;
        try {
          const d = await N.api.fetch(`/api/runs/${encodeURIComponent(resumeBtn.dataset.resumeRun)}/resume`, { method: 'POST', body: '{}' });
          N.state.userExitedRun = false;
          N.state.activeRun = d.run;
          N.state.selectedDagItem = null;
          N.state.lastDagRenderSig = '';
          N.ui.closeAllPopovers();
          renderActiveRun(true);
          N.ui.showToast('Resumed pipeline run.', { variant: 'ok' });
        } catch (err) {
          resumeBtn.disabled = false;
          N.ui.showToast(`Could not resume run: ${redactPaths(err.message)}`, { variant: 'err' });
        }
        return;
      }
      const row = e.target.closest('[data-open-run]');
      if (!row) return;
      try {
        const d = await N.api.fetch(`/api/runs/${encodeURIComponent(row.dataset.openRun)}`, { method: 'GET' });
        N.state.userExitedRun = false;
        N.state.activeRun = d.run;
        N.state.selectedDagItem = null;
        N.state.lastDagRenderSig = '';
        N.ui.closeAllPopovers();
        renderActiveRun(true);
      } catch (err) {
        N.ui.showToast(`Could not load run: ${redactPaths(err.message)}`, { variant: 'err' });
      }
    });

    document.querySelectorAll('[data-dag-mode]').forEach((btn) => {
      btn.addEventListener('click', () => {
        N.state.dagMode = btn.dataset.dagMode;
        document.querySelectorAll('[data-dag-mode]').forEach((b) => {
          const active = b.dataset.dagMode === N.state.dagMode;
          b.classList.toggle('active', active);
          b.setAttribute('aria-pressed', String(active));
        });
        if (N.state.activeRun) renderActiveRun(true);
        else renderSelectedPipeline();
      });
    });

    qs('dag-list-view')?.addEventListener('click', (e) => {
      const row = e.target.closest('[data-dag-pick-kind]');
      if (!row) return;
      N.state.selectedDagItem = { kind: row.dataset.dagPickKind, id: row.dataset.dagPickId };
      renderDagList();
      renderInspector();
    });
  }

  N.dag = {
    bindEvents: bindDagEvents,
    loadPipelines,
    loadRuns,
    pollActiveRun,
    closeInspector: closeDagInspector,
    updateTabTitle: updateDagTabTitle,
    onPrefsChanged: () => {
      N.state.lastDagRenderSig = '';
      if (N.state.activeRun) {
        renderActiveRun(true);
      } else if (N.state.selectedPipelineId || N.state.pipelines?.length) {
        const p = currentPipelineSummary();
        renderDagTopology(p?.plan?.Pipeline || null, null, true);
      }
    },
    reflow: () => {
      if (qs('tab-run')?.classList.contains('active') && N.state.dagMode === 'graph') {
        ensureGraph().resize();
      }
    },
  };
})(window);
