(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs, esc, sentenceCase, formatShortTime, shortWorkspaceName, redactPaths } = N.fmt;
  const { pill, btnHtml, hide, emptyHint, delegateClick } = N.dom || {};
  const C = N._swarmInternals;
  const { domKeyCache, hasStore, dispatch, isStoreSubscribed, sameDomKey, ensureUiState, view, insertBeforeFirstChild, handoff, optTag, normalizeWsKey, selectSwarm, openWorkspaceGraph } = C;
  let wsPeersInFlight = false;
  let wsPeersPending = false;
  let wsPeersReqSeq = 0;
  let wsEventsReqSeq = 0;
  const PEER_CARD_CAP = 50;
  const PEER_SELECT_CAP = 50;
  const memberConvCache = new WeakMap();

  function resolveActiveWorkspaceReport(sw, workspaces) {
    if (!sw || !Array.isArray(workspaces) || !workspaces.length) return null;
    const byMem = workspaces.find((rep) => Array.isArray(rep?.swarms) && rep.swarms.some((p) => p?.swarm_id === sw.swarm_id));
    if (byMem) return byMem;
    const vUris = view().workspaceUris || N.state?.workspaceUris || [];
    const cands = new Set([...(sw.workspace_uris || []), ...vUris].map(normalizeWsKey).filter(Boolean));
    return cands.size ? (workspaces.find((rep) => cands.has(normalizeWsKey(rep?.ws_key))) || null) : null;
  }

  function getFamilyConvSet(sw) {
    const members = sw?.members;
    const coordConv = sw?.coordinator_conversation_id || '';
    if (!members || typeof members !== 'object') {
      return coordConv ? new Set([coordConv]) : new Set();
    }
    const keys = Object.keys(members);
    let cached = memberConvCache.get(members);
    if (!cached || cached.count !== keys.length || cached.coordConv !== coordConv) {
      const set = new Set();
      if (coordConv) set.add(coordConv);
      for (let i = 0; i < keys.length; i += 1) {
        const cid = members[keys[i]]?.conversation_id;
        if (cid) set.add(cid);
      }
      cached = { count: keys.length, coordConv, set };
      memberConvCache.set(members, cached);
    }
    return cached.set;
  }

  function partitionWorkspacePeers(sw, report) {
    if (!sw || !report) return { swarms: [], solos: [], remotes: [], total: 0 };
    const myRoot = sw.lineage?.root_swarm_id || sw.swarm_id;
    const famIds = new Set([sw.swarm_id, myRoot].filter(Boolean));
    const repSwarms = report.swarms || [];
    for (let i = 0; i < repSwarms.length; i += 1) {
      const p = repSwarms[i];
      if (p?.swarm_id && (p.root_swarm_id || p.swarm_id) === myRoot) famIds.add(p.swarm_id);
    }
    const swarms = repSwarms.filter((p) => p?.swarm_id && !famIds.has(p.swarm_id));
    const repSolos = report.solos || [];
    let solos = [];
    if (repSolos.length) {
      const famConvs = getFamilyConvSet(sw);
      solos = repSolos.filter((s) => s?.session_id && !(s.conv_id && famConvs.has(s.conv_id))
        && !((String(s.label || '').indexOf('/') > 0) && famIds.has(String(s.label).split('/')[0])));
    }
    const remotes = (report.remotes || []).filter((r) => r && (r.full_session_id || r.session_id));
    return { swarms, solos, remotes, total: swarms.length + solos.length + remotes.length };
  }

  let wsPeersTab = 'peers';
  let meshSubscribedStore = null;

  // Comlink federation (mesh) state is loaded lazily by 07_boot.js. The peers
  // drawer only reads the cached slice and offers an explicit load action; it
  // never queries federation while merely rendering or on background refresh.
  function readMeshSlice() {
    if (N.store && typeof N.store.getState === 'function') return N.store.getState().mesh || {};
    const st = N.state || {};
    return { snap: st.federationMesh || null, error: st.federationError || '', updatedAt: st.federationUpdatedAt || 0 };
  }

  function readHealthData() {
    return N.store?.getState?.()?.health?.data || N.state?.health || null;
  }

  function meshSectionSig() {
    const m = readMeshSlice();
    const snap = m.snap || null;
    const health = readHealthData();
    return [
      Boolean(snap), Boolean(snap?.configured), Number(snap?.count || 0), Number(snap?.eligible_count || 0),
      String(snap?.bridge_state || ''), Number(snap?.reconnect_attempt || 0),
      String(snap?.last_error || ''), String(snap?.next_retry_at || ''),
      String(m.error || ''), Number(m.updatedAt || 0),
      health?.federation_configured ?? null,
    ];
  }

  function ensureMeshStoreSubscription() {
    if (!hasStore() || !N.store || typeof N.store.subscribe !== 'function' || meshSubscribedStore === N.store) return;
    meshSubscribedStore = N.store;
    N.store.subscribe(
      (st) => {
        const m = st?.mesh || {};
        const snap = m.snap || null;
        const fedConfigured = st?.health?.data?.federation_configured ?? null;
        return `${Boolean(snap)}|${Boolean(snap?.configured)}|${Number(snap?.count || 0)}|${Number(snap?.eligible_count || 0)}|${String(snap?.bridge_state || '')}|${Number(snap?.reconnect_attempt || 0)}|${String(snap?.last_error || '')}|${String(snap?.next_retry_at || '')}|${String(m.error || '')}|${Number(m.updatedAt || 0)}|${String(fedConfigured)}`;
      },
      () => {
        if (view().wsPeersOpen) renderWorkspacePeersDrawer(false);
      },
      Object.is
    );
  }

  function renderMeshPeersSection() {
    const m = readMeshSlice();
    const snap = m.snap || null;
    const err = String(m.error || '').trim();
    const health = readHealthData();
    if (!err && !snap?.configured && (health?.federation_configured === false || (snap && !snap.configured))) {
      return '';
    }
    const checkedAt = Number(m.updatedAt || 0);
    const when = checkedAt > 0 ? formatShortTime(checkedAt) : '';
    const canLoad = typeof N.refreshFederationPeers === 'function';
    const btn = (label, title) => (canLoad
      ? btnHtml('btn-ghost btn-sm peer-act-btn', `data-peer-load-mesh="1" title="${esc(title)}"`, label)
      : '');
    let tone = 'is-idle';
    let text = 'Comlink mesh not checked. Local work makes no peer query.';
    let action = btn('Load mesh peers', 'Query Comlink federation peers now');
    if (err) {
      tone = 'is-err';
      text = `Comlink mesh error: ${redactPaths(err)}`;
      action = btn('Retry', 'Retry the Comlink federation peer query');
    } else if (snap?.configured) {
      const total = Math.max(Number(snap.count || 0), Array.isArray(snap.peers) ? snap.peers.length : 0);
      const eligible = Number(snap.eligible_count || 0);
      const bridgeState = String(snap.bridge_state || '').trim().toLowerCase();
      const attempt = Number(snap.reconnect_attempt || 0);
      const lastErr = String(snap.last_error || '').trim();
      const nextRetryAt = String(snap.next_retry_at || '').trim();
      const peerSuffix = total > 0 ? ` · ${eligible}/${total} eligible` : '';
      const whenSuffix = when ? ` · checked ${when}` : '';
      if (bridgeState === 'connecting') {
        tone = 'is-warn';
        text = `Comlink bridge connecting…${peerSuffix}${whenSuffix}`;
        action = btn('Refresh mesh', 'Re-query Comlink federation peers');
      } else if (bridgeState === 'reconnecting') {
        const parts = [
          attempt > 0 ? `attempt ${attempt}` : '',
          lastErr ? redactPaths(lastErr) : '',
          nextRetryAt ? `next retry ${nextRetryAt}` : '',
        ].filter(Boolean);
        tone = 'is-warn';
        text = `Comlink bridge reconnecting${parts.length ? ` (${parts.join(', ')})` : ''}${peerSuffix}${whenSuffix}`;
        action = btn('Retry', 'Re-query Comlink federation peers');
      } else if (bridgeState === 'unavailable') {
        tone = 'is-err';
        text = `Comlink bridge unavailable${lastErr ? `: ${redactPaths(lastErr)}` : ''}${peerSuffix}${whenSuffix}`;
        action = btn('Retry', 'Re-query Comlink federation peers');
      } else {
        tone = (total > 0 && eligible < total) ? 'is-warn' : 'is-ok';
        text = `Comlink mesh: ${eligible}/${total} eligible${whenSuffix}`;
        action = btn('Refresh mesh', 'Re-query Comlink federation peers');
      }
    } else if (checkedAt > 0 || snap) {
      text = 'Comlink federation is not configured on this daemon.';
      action = btn('Check again', 'Re-query Comlink federation peers');
    }
    return `<div class="peers-mesh-row ${tone}" data-peers-mesh role="status">`
      + `<span class="peers-mesh-text">${esc(text)}</span>${action}</div>`;
  }

  async function loadMeshPeerDetails(force = true) {
    if (typeof N.refreshFederationPeers !== 'function') return;
    try { await N.refreshFederationPeers(force); } catch (_) {}
    if (view().wsPeersOpen) renderWorkspacePeersDrawer(true);
  }
  function setWorkspacePeersOpen(nextOpen) {
    ensureUiState();
    const v = view();
    N.ui?.closeAllPopovers?.(nextOpen ? 'swarm-peers-drawer' : null);
    if (hasStore()) {
      dispatch(N.actions.workspacePeersOpenSet(nextOpen));
      if (nextOpen && v.swarmDetailsOpen) {
        dispatch(N.actions.uiUpdated({ swarmDetailsOpen: false }));
        C.clearSwarmDetailsDrawer?.();
      }
      if (!isStoreSubscribed()) {
        renderWorkspacePeersChip();
        renderWorkspacePeersDrawer(true);
      }
    } else {
      C.S.wsPeersOpen = nextOpen;
      if (C.S.wsPeersOpen && C.S.swarmDetailsOpen) {
        C.S.swarmDetailsOpen = false;
        C.clearSwarmDetailsDrawer?.();
      }
      renderWorkspacePeersChip();
      renderWorkspacePeersDrawer(true);
    }
    if (nextOpen) {
      refreshWorkspacePeers(true);
      if (typeof requestAnimationFrame === 'function') {
        requestAnimationFrame(() => N.ui?.clampPopover?.(qs('swarm-peers-drawer')));
      }
    }
  }

  function ensureWorkspacePeersButton() {
    let btn = qs('btn-swarm-peers');
    if (btn) return btn;
    let anchor = qs('swarm-peers-anchor');
    if (!anchor) {
      const actions = document.querySelector?.('#app-topbar .topbar-right')
        || qs('swarm-hero-actions')
        || document.querySelector?.('#swarm-hero-header .header-actions')
        || qs('app-topbar');
      if (!actions) return null;
      anchor = Object.assign(document.createElement('div'), {
        id: 'swarm-peers-anchor',
        className: 'popover-anchor peers-popover-anchor',
      });
      insertBeforeFirstChild(actions, anchor, qs('freshness-anchor'), qs('btn-swarm-peek-coord'), actions.firstChild);
    }
    btn = Object.assign(document.createElement('button'), {
      id: 'btn-swarm-peers', type: 'button', className: 'btn-ghost btn-sm peers-chip tnum hidden',
    });
    btn.setAttribute('aria-expanded', 'false');
    btn.setAttribute('aria-controls', 'swarm-peers-drawer');
    btn.addEventListener('click', (e) => {
      e?.stopPropagation?.();
      ensureUiState();
      setWorkspacePeersOpen(!view().wsPeersOpen);
    });
    anchor.appendChild(btn);
    return btn;
  }

  function openWorkspacePeersDrawer() {
    ensureUiState();
    const v = view();
    if (!v.activeSwarm || v.activeSwarm.status !== 'active') return false;
    setWorkspacePeersOpen(true);
    return true;
  }

  function toggleWorkspacePeersDrawer() {
    ensureUiState();
    const v = view();
    if (!v.activeSwarm || v.activeSwarm.status !== 'active') {
      if (v.wsPeersOpen) closeWorkspacePeersDrawer();
      return false;
    }
    if (v.wsPeersOpen) return closeWorkspacePeersDrawer();
    return openWorkspacePeersDrawer();
  }

  const PEER_INTENTS = [
    ['fyi', 'FYI'], ['request_reply', 'Request reply'], ['lease_request', 'Lease request'],
    ['lease_yielded', 'Lease yielded'], ['handoff', 'Handoff'],
  ];

  function syncPeersTabUI() {
    const drawer = qs('swarm-peers-drawer');
    if (!drawer) return;
    drawer.querySelectorAll?.('[data-peers-tab]').forEach((b) => {
      const active = b.dataset?.peersTab === wsPeersTab;
      b.classList?.toggle('active', active);
      b.setAttribute?.('aria-selected', String(active));
    });
    const body = qs('peers-drawer-body');
    const form = qs('peers-composer-form');
    if (body) body.classList?.toggle('hidden', wsPeersTab === 'send');
    if (form) form.classList?.toggle('hidden', wsPeersTab !== 'send');
  }

  function ensureWorkspacePeersDrawer() {
    ensureMeshStoreSubscription();
    let drawer = qs('swarm-peers-drawer');
    if (drawer) return drawer;
    const anchor = qs('swarm-peers-anchor') || qs('swarm-details-drawer') || qs('swarm-hero-header');
    if (!anchor) return null;
    const isPopoverMount = anchor.id === 'swarm-peers-anchor';
    drawer = Object.assign(document.createElement('div'), {
      id: 'swarm-peers-drawer',
      className: isPopoverMount ? 'popover peers-drawer peers-popover hidden' : 'details-drawer peers-drawer hidden',
    });
    drawer.setAttribute('role', 'region');
    drawer.setAttribute('aria-label', 'Workspace peers');
    drawer.innerHTML = [
      '<div class="peers-hub-top">',
      '<div class="peers-drawer-head"><div class="peers-drawer-title-wrap">',
      '<span id="peers-drawer-dot" class="status-dot ok" aria-hidden="true"></span>',
      '<span id="peers-drawer-repo" class="peers-hub-repo">Workspace peers</span>',
      '<span id="peers-drawer-meta" class="muted-text mono peers-drawer-meta"></span></div>',
      '<div class="peers-drawer-head-actions">',
      '<span id="peers-drawer-status" class="pill pill-ok peers-hub-status">Disjoint</span>',
      btnHtml('peers-ws-graph-btn', 'id="btn-peers-open-ws-graph" data-open-ws-graph="portals" title="Open Workspace Graph"', '⬡ Graph ↗'),
      btnHtml('btn-ghost btn-icon peers-head-icon', 'id="btn-refresh-swarm-peers" aria-label="Refresh workspace peers" title="Refresh"', '↻'),
      btnHtml('btn-ghost btn-icon peers-head-icon', 'id="btn-close-swarm-peers" aria-label="Close workspace peers" title="Close"', '✕'),
      '</div></div>',
      '<div class="peers-tabs" role="tablist" aria-label="Workspace peers views">',
      '<button type="button" class="peers-tab-btn active" role="tab" aria-selected="true" data-peers-tab="peers" id="peers-tab-peers">Peers</button>',
      '<button type="button" class="peers-tab-btn" role="tab" aria-selected="false" data-peers-tab="bus" id="peers-tab-bus">Bus</button>',
      '<button type="button" class="peers-tab-btn" role="tab" aria-selected="false" data-peers-tab="send" id="peers-tab-send">Message</button>',
      '</div></div>',
      '<div id="peers-overlap-banner" class="peers-ov-banner hidden" role="status"></div>',
      '<div id="peers-drawer-body" class="peers-drawer-body"></div>',
      '<form id="peers-composer-form" class="peers-composer hidden" novalidate>',
      '<div class="peers-composer-row"><select id="peers-msg-to" class="peers-select" aria-label="Target workspace peer">',
      `${optTag('all', 'All peers')}</select><select id="peers-msg-intent" class="peers-select peers-select-intent" aria-label="Message intent">`,
      `${PEER_INTENTS.map(([v, l]) => optTag(v, l)).join('')}</select></div>`,
      '<div class="peers-composer-row"><input id="peers-msg-paths" type="text" class="peers-input peers-input-paths mono" ',
      'aria-label="Related file paths (optional, comma-separated)" placeholder="Paths (optional)"></div>',
      '<div class="peers-composer-row"><input id="peers-msg-text" type="text" class="peers-input peers-input-text" aria-label="Message to workspace peers" ',
      'placeholder="Coordinate edits or hand off context…"><button id="btn-peers-msg-send" type="submit" class="btn-primary btn-sm">Send</button>',
      '</div></form>',
    ].join('');
    if (isPopoverMount) anchor.appendChild(drawer);
    else if (anchor.parentNode) insertBeforeFirstChild(anchor.parentNode, drawer, anchor.nextSibling);
    drawer.addEventListener('click', (e) => {
      e?.stopPropagation?.();
      const wsGraphBtn = e?.target?.closest?.('[data-open-ws-graph]');
      if (wsGraphBtn?.dataset?.openWsGraph) {
        const layout = wsGraphBtn.dataset.openWsGraph;
        closeWorkspacePeersDrawer();
        openWorkspaceGraph(layout);
        return;
      }
      const tabBtn = e?.target?.closest?.('[data-peers-tab]');
      if (tabBtn?.dataset?.peersTab) {
        wsPeersTab = tabBtn.dataset.peersTab;
        renderWorkspacePeersDrawer(true);
        if (wsPeersTab === 'send') qs('peers-msg-text')?.focus?.();
      }
    });
    qs('btn-peers-open-ws-graph')?.addEventListener('click', (e) => {
      e?.stopPropagation?.();
      closeWorkspacePeersDrawer();
      openWorkspaceGraph('portals');
    });
    qs('btn-close-swarm-peers')?.addEventListener('click', closeWorkspacePeersDrawer);
    qs('btn-refresh-swarm-peers')?.addEventListener('click', () => refreshWorkspacePeers(true));
    delegateClick(qs('peers-drawer-body'), [
      ['[data-peer-switch-swarm]', (el) => { closeWorkspacePeersDrawer(); selectSwarm(el.dataset.peerSwitchSwarm); }],
      ['[data-peer-open-conv]', (el) => { closeWorkspacePeersDrawer(); N.api.openConversation(el.dataset.peerOpenConv); }],
      ['[data-peer-load-mesh]', () => { void loadMeshPeerDetails(true); }],
    ]);
    qs('peers-composer-form')?.addEventListener('submit', async (e) => {
      e.preventDefault();
      ensureUiState();
      const v = view();
      const rep = v.wsActiveReport || resolveActiveWorkspaceReport(v.activeSwarm, v.wsWorkspaces);
      const [textEl, pathsEl, sendBtn, formEl] = [
        qs('peers-msg-text'), qs('peers-msg-paths'), qs('btn-peers-msg-send'), qs('peers-composer-form'),
      ];
      const text = String(textEl?.value || '').trim();
      if (!rep?.ws_key) return N.ui.showToast('No active workspace room selected.', { variant: 'warn' });
      if (!text) return textEl?.focus();
      const paths = String(pathsEl?.value || '').split(',').map((p) => p.trim()).filter(Boolean);
      const payload = {
        ws_key: rep.ws_key, to: qs('peers-msg-to')?.value || 'all',
        intent: qs('peers-msg-intent')?.value || 'fyi', text, from_label: 'ui', ...(paths.length ? { paths } : {}),
      };
      if (formEl?.dataset.sending) return;
      if (formEl) formEl.dataset.sending = '1';
      if (sendBtn) sendBtn.disabled = true;
      try {
        await N.api.sendWorkspaceMessage(payload);
        if (textEl) textEl.value = '';
        if (pathsEl) pathsEl.value = '';
        wsPeersTab = 'bus';
        N.ui.showToast('Sent workspace peer message.', { variant: 'ok', durationMs: 2400 });
        await refreshWorkspacePeers(true);
      } catch (err) {
        N.ui.showToast(`Could not send peer message: ${redactPaths(err.message)}`, { variant: 'err' });
      } finally {
        if (formEl) delete formEl.dataset.sending;
        const curRep = view().wsActiveReport || resolveActiveWorkspaceReport(view().activeSwarm, view().wsWorkspaces);
        if (sendBtn) sendBtn.disabled = !curRep?.ws_key;
      }
    });
    N.picker?.scan?.(drawer);
    return drawer;
  }

  function clearWorkspacePeersDrawerBody() {
    const body = qs('peers-drawer-body');
    if (body) {
      domKeyCache?.delete(body);
      if (body.innerHTML) body.innerHTML = '';
    }
    const ovBanner = qs('peers-overlap-banner');
    if (ovBanner) {
      domKeyCache?.delete(ovBanner);
      ovBanner.classList.add('hidden');
      if (ovBanner.innerHTML) ovBanner.innerHTML = '';
    }
  }

  function closeWorkspacePeersDrawer() {
    ensureUiState();
    const v = view();
    if (!v.wsPeersOpen) {
      clearWorkspacePeersDrawerBody();
      return false;
    }
    if (hasStore()) {
      dispatch(N.actions.workspacePeersOpenSet(false));
      if (!isStoreSubscribed()) {
        hide('swarm-peers-drawer');
        qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
        renderWorkspacePeersChip();
      }
    } else {
      C.S.wsPeersOpen = false;
      hide('swarm-peers-drawer');
      qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
      renderWorkspacePeersChip();
    }
    clearWorkspacePeersDrawerBody();
    return true;
  }

  function syncMeshOpenPeersButton(active) {
    const meshOpenBtn = qs('btn-mesh-open-peers');
    if (!meshOpenBtn) return;
    meshOpenBtn.classList.toggle('hidden', !active);
    meshOpenBtn.disabled = !active;
  }

  function hideWorkspacePeersUI() {
    ensureUiState();
    if (!hasStore()) Object.assign(C.S, { wsActiveReport: null, wsPeersOpen: false });
    syncMeshOpenPeersButton(false);
    const btn = qs('btn-swarm-peers');
    if (btn) {
      btn.classList.add('hidden');
      btn.setAttribute('aria-expanded', 'false');
    }
    hide('swarm-peers-drawer');
    clearWorkspacePeersDrawerBody();
  }

  function renderPeerPathChips(items, maxVisible = 8) {
    if (!items.length) return '<span class="muted-text peers-none-inline">No leased paths</span>';
    const shown = items.slice(0, maxVisible);
    const extra = items.length - shown.length;
    return shown.map(({ path, cls, title }) => pill(`mono ${cls}`, path, title)).join('')
      + (extra > 0 ? `<span class="pill tnum">+${extra} more</span>` : '');
  }

  function renderWorkspacePeersChip() {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    const active = Boolean(sw && sw.status === 'active');
    syncMeshOpenPeersButton(active);
    const btn = ensureWorkspacePeersButton();
    if (!btn) return;
    if (!active) {
      btn.classList.add('hidden');
      btn.setAttribute('aria-expanded', 'false');
      return;
    }
    const report = v.wsActiveReport || resolveActiveWorkspaceReport(sw, v.wsWorkspaces);
    if (!hasStore()) C.S.wsActiveReport = report;
    const { total } = partitionWorkspacePeers(sw, report);
    const hasLoaded = Boolean(v.wsPeersAt);
    const hasOverlap = Boolean(report?.dirty_unmerged
      || (report?.ws_key && v.wsEventsWsKey === report.ws_key && (v.wsEvents || []).some((ev) => ev?.kind === 'overlap_notice')));
    btn.classList.toggle('hidden', !hasOverlap);
    btn.textContent = hasLoaded ? `Peers (${total}) ▾` : 'Peers ▾';
    btn.title = !hasLoaded ? 'Workspace peers — click to inspect and message'
      : `${total} active workspace peer${total === 1 ? '' : 's'} — click to inspect and message`;
    btn.setAttribute('aria-expanded', String(Boolean(v.wsPeersOpen)));
    btn.classList.toggle('active', Boolean(v.wsPeersOpen));
    btn.classList.toggle('has-overlap', hasOverlap);
  }

  function renderWorkspacePeersDrawer(force = false) {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    if (!sw || !v.wsPeersOpen) {
      hide('swarm-peers-drawer');
      clearWorkspacePeersDrawerBody();
      return;
    }
    const drawer = ensureWorkspacePeersDrawer();
    if (!drawer) return;
    drawer.classList.remove('hidden');
    const report = v.wsActiveReport || resolveActiveWorkspaceReport(sw, v.wsWorkspaces);
    const peers = partitionWorkspacePeers(sw, report);
    const events = (report && v.wsEventsWsKey === report.ws_key) ? (v.wsEvents || []) : [];
    const overlaps = events.filter((ev) => ev?.kind === 'overlap_notice').slice(-5).reverse();
    const feed = events.slice(-30).reverse();
    const hasOverlap = Boolean(overlaps.length > 0 || report?.dirty_unmerged);
    if (qs('peers-drawer-repo')) {
      qs('peers-drawer-repo').textContent = report?.ws_key ? shortWorkspaceName(report.ws_key) : 'Workspace peers';
    }
    if (qs('peers-drawer-meta')) {
      qs('peers-drawer-meta').textContent = report?.branch || '';
    }
    const dotEl = qs('peers-drawer-dot');
    if (dotEl) dotEl.className = `status-dot ${hasOverlap ? 'warn' : 'ok'}`;
    const stEl = qs('peers-drawer-status');
    if (stEl) {
      stEl.className = `pill ${hasOverlap ? 'pill-warn' : 'pill-ok'} peers-hub-status tnum`;
      stEl.textContent = overlaps.length > 0
        ? `${overlaps.length} overlap${overlaps.length === 1 ? '' : 's'}`
        : (report?.dirty_unmerged ? 'Dirty' : 'Disjoint');
    }
    if (qs('peers-tab-peers')) qs('peers-tab-peers').textContent = `Peers (${peers.total})`;
    if (qs('peers-tab-bus')) qs('peers-tab-bus').textContent = `Bus (${feed.length})`;
    syncPeersTabUI();

    const ovBanner = qs('peers-overlap-banner');
    if (ovBanner) {
      const latest = overlaps.length > 0 ? overlaps[0] : null;
      const firstPath = latest && Array.isArray(latest.paths) && latest.paths.length ? latest.paths[0] : '';
      const ovSig = latest
        ? `ov:${overlaps.length}:${latest.seq || 0}:${firstPath}:${latest.body || ''}`
        : (report?.dirty_unmerged ? 'dirty' : 'none');
      if (force || !sameDomKey(ovBanner, 'peerOverlap', ovSig)) {
        if (latest) {
          ovBanner.classList.remove('hidden');
          ovBanner.innerHTML = `<span class="peers-ov-text"><strong>Overlap:</strong> ${
            firstPath ? `<span class="mono">${esc(firstPath)}</span>` : esc(redactPaths(latest.body || 'Shared path touched by multiple peers', 512))
          }</span><span class="pill pill-warn tnum">${overlaps.length} warn</span>`
            + '<button type="button" class="peers-ov-metro-btn" data-open-ws-graph="metro">Inspect in Metro ↗</button>';
        } else if (report?.dirty_unmerged) {
          ovBanner.classList.remove('hidden');
          ovBanner.innerHTML = '<span class="peers-ov-text"><strong>Notice:</strong> Unmerged dirty paths detected across peers.</span><span class="pill pill-warn">Dirty</span>'
            + '<button type="button" class="peers-ov-metro-btn" data-open-ws-graph="metro">Inspect in Metro ↗</button>';
        } else {
          ovBanner.classList.add('hidden');
          if (ovBanner.innerHTML) ovBanner.innerHTML = '';
        }
      }
    }

    const toEl = qs('peers-msg-to');
    const opts = [
      { value: 'all', label: 'All peers' },
      ...peers.swarms.map((p) => ({ value: p.swarm_id, label: `Swarm: ${p.title || p.swarm_id}` })),
      ...peers.solos.map((s) => ({ value: s.session_id, label: `Solo: ${s.label || s.session_id}` })),
      ...peers.remotes.map((r) => ({
        value: r.full_session_id || `peer:${r.peer_prefix}:${r.session_id}`,
        label: `Remote (${r.host_label || r.peer_prefix}): ${r.title || r.session_id}`,
      })),
    ].slice(0, PEER_SELECT_CAP);
    const tSig = JSON.stringify(opts);
    if (toEl && (force || !sameDomKey(toEl, 'peerTarget', tSig))) {
      const prev = toEl.value || 'all';
      toEl.innerHTML = opts.map((o) => optTag(o.value, o.label)).join('');
      toEl.value = opts.some((o) => o.value === prev) ? prev : 'all';
      N.picker?.sync?.(toEl);
    }
    const sendBtn = qs('btn-peers-msg-send');
    if (sendBtn && (!report?.ws_key || !qs('peers-composer-form')?.dataset.sending)) sendBtn.disabled = !report?.ws_key;
    const body = qs('peers-drawer-body');
    if (!body) return;
    const bSig = JSON.stringify({
      tab: wsPeersTab,
      ws: report?.ws_key || '', ver: report?.version || 0, seq: report?.bus_seq || 0,
      evHead: v.wsEventsHeadSeq || 0, evLen: events.length, unmerged: Boolean(report?.dirty_unmerged),
      swarms: peers.swarms.map((p) => [p.swarm_id, p.title, p.branch, p.active_tasks, p.active_members]),
      solos: peers.solos.map((s) => [s.session_id, s.label, s.branch]),
      remotes: peers.remotes.map((r) => [r.full_session_id || r.session_id, r.host_label, r.branch]),
      mesh: wsPeersTab === 'peers' ? meshSectionSig() : null,
    });
    if (!force && sameDomKey(body, 'peerBody', bSig)) return;

    if (wsPeersTab === 'bus') {
      const busBadgeCls = { overlap_notice: 'pill-warn', lease_request: 'pill-info', lease_yielded: 'pill-ok', handoff: 'pill-ok' };
      const feedBody = feed.length ? `<div class="peers-feed">${feed.map((ev) => {
        const k = ev.kind || 'message';
        const intentKey = ev.intent || k;
        const sender = (ev.from_label || ev.from_session || 'peer')
          + (ev.from_host && ev.from_host !== 'local' ? `@${ev.from_host}` : '') + (ev.to_session ? ` → ${ev.to_session}` : '');
        const txt = ev.title && ev.body ? `${ev.title}: ${ev.body}` : (ev.body || ev.title || '');
        const timeStr = ev.timestamp ? formatShortTime(ev.timestamp) : '';
        return `<div class="peers-event">`
          + `<div class="peers-event-head tnum">`
          + `<span class="peers-event-left">${pill(busBadgeCls[intentKey] || busBadgeCls[k] || '', ev.intent ? sentenceCase(ev.intent) : sentenceCase(k))}`
          + `<span class="peers-event-sender">${esc(sender)}</span></span>`
          + `<span class="muted-text mono peers-event-time">#${esc(ev.seq || 0)}${timeStr ? ` · ${esc(timeStr)}` : ''}</span>`
          + `</div>`
          + `${txt ? `<div class="peers-event-body">${esc(redactPaths(txt))}</div>` : ''}`
          + `</div>`;
      }).join('')}</div>` : emptyHint('No workspace bus events yet.');
      body.innerHTML = feedBody;
    } else if (wsPeersTab === 'peers') {
      const peerCard = (toneCls, badgeCls, badgeLbl, title, actBtn, meta, rightMeta) =>
        `<div class="peer-card ${toneCls}">`
        + `<span class="peer-card-edge" aria-hidden="true"></span>`
        + `<div class="peer-card-inner">`
        + `<div class="peer-card-head"><div class="peer-card-title-row">${pill(badgeCls, badgeLbl)}`
        + `<span class="peer-card-title" title="${esc(title)}">${esc(title)}</span></div>${actBtn}</div>`
        + `<div class="peer-card-foot tnum"><span class="peer-card-meta">${esc(meta.filter(Boolean).join(' · '))}</span>`
        + `${rightMeta ? `<span class="peer-card-right mono">${esc(rightMeta)}</span>` : ''}</div>`
        + `</div></div>`;
      const cards = [
        ...peers.swarms.slice(0, PEER_CARD_CAP).map((p) => peerCard('is-swarm', 'pill-info', 'Swarm', p.title || p.swarm_id,
          btnHtml('btn-ghost btn-sm peer-act-btn', `data-peer-switch-swarm="${esc(p.swarm_id)}"`, 'View ↗'),
          [p.branch || '', p.isolated_worktree ? 'worktree' : '',
            `${p.active_tasks || 0} task${p.active_tasks === 1 ? '' : 's'}`,
            `${p.active_members || 0} agent${p.active_members === 1 ? '' : 's'}`],
          p.updated_at ? formatShortTime(p.updated_at) : '')),
        ...peers.solos.slice(0, PEER_CARD_CAP).map((s) => peerCard('is-solo', 'pill-warn', 'Solo', s.label || s.session_id,
          s.conv_id ? btnHtml('btn-ghost btn-sm peer-act-btn', `data-peer-open-conv="${esc(s.conv_id)}"`, 'Chat ↗') : '',
          [s.branch || '', s.joined_explicit ? 'joined' : 'auto-tracked'],
          s.session_id ? String(s.session_id).slice(0, 13) : '')),
        ...peers.remotes.slice(0, PEER_CARD_CAP).map((r) => peerCard('is-remote', 'pill-sealed', 'Remote', r.title || r.session_id, '',
          [r.host_label || r.peer_prefix || 'remote', r.branch || '', r.head_sha ? r.head_sha.slice(0, 8) : ''],
          r.kind || 'peer')),
      ];
      const shownPeers = Math.min(peers.swarms.length, PEER_CARD_CAP) + Math.min(peers.solos.length, PEER_CARD_CAP) + Math.min(peers.remotes.length, PEER_CARD_CAP);
      const capFoot = peers.total > shownPeers
        ? `<div class="list-window-foot"><span class="muted-text tnum">Showing ${shownPeers} of ${peers.total} workspace peers</span></div>` : '';
      body.innerHTML = (cards.length
        ? `<div class="peers-list">${cards.join('')}</div>${capFoot}`
        : emptyHint('No other active peers on this workspace.')) + renderMeshPeersSection();
    }
    requestAnimationFrame(() => N.ui?.clampPopover?.(drawer));
  }

  async function refreshWorkspaceEvents(wsKey, expectedBusSeq, force = false) {
    ensureUiState();
    if (!wsKey) return;
    const expected = Number(expectedBusSeq) || 0;
    const v0 = view();
    const needsReset = v0.wsEventsWsKey !== wsKey || expected < v0.wsEventsHeadSeq;
    if (!hasStore() && needsReset) {
      Object.assign(C.S, { wsEventsWsKey: wsKey, wsEvents: [], wsEventsHeadSeq: 0, wsEventsLoaded: false });
    }
    if (!force && !needsReset && v0.wsEventsLoaded && expected <= v0.wsEventsHeadSeq) return;
    const reqId = ++wsEventsReqSeq;
    let fetched = false;
    let replaceNext = needsReset;
    try {
      let curLoaded = !needsReset && v0.wsEventsLoaded;
      let curHead = needsReset ? 0 : v0.wsEventsHeadSeq;
      let since = curLoaded ? curHead : Math.max(0, expected - 50);
      for (let page = 0; page < 12; page++) {
        const res = await N.api.getWorkspaceEvents(wsKey, since, !curLoaded && page === 0 ? 50 : 100);
        if (reqId !== wsEventsReqSeq) return;
        fetched = true;
        const inc = Array.isArray(res?.events) ? res.events : [];
        const headSeq = Number(res?.head_seq) || 0;
        const rn = res?.next_since_seq == null ? NaN : Number(res.next_since_seq);
        const nextSince = Number.isFinite(rn) && rn >= since ? rn : (inc.length ? (Number(inc[inc.length - 1]?.seq) || since) : since);
        if (hasStore()) {
          dispatch(N.actions.workspaceEventsLoaded(wsKey, inc, nextSince, { replace: replaceNext }));
          replaceNext = false;
        } else {
          if (C.S.wsEventsWsKey !== wsKey) return;
          const seen = new Set(C.S.wsEvents.map((ev) => ev.seq));
          for (const ev of inc) {
            if (!seen.has(ev.seq)) {
              seen.add(ev.seq);
              C.S.wsEvents.push(ev);
            }
          }
          if (C.S.wsEvents.length > 200) C.S.wsEvents = C.S.wsEvents.slice(-200);
          C.S.wsEventsHeadSeq = Math.max(C.S.wsEventsHeadSeq, nextSince);
          C.S.wsEventsLoaded = true;
        }
        curLoaded = true;
        curHead = Math.max(curHead, nextSince);
        if (nextSince >= headSeq || nextSince <= since) break;
        since = nextSince;
      }
    } catch (_) {}
    finally {
      const vc = view();
      if (fetched && reqId === wsEventsReqSeq && vc.wsEventsWsKey === wsKey && !isStoreSubscribed()) {
        renderWorkspacePeersChip();
        if (vc.wsPeersOpen) renderWorkspacePeersDrawer(false);
      }
    }
  }

  async function refreshWorkspacePeers(force = false) {
    ensureUiState();
    const v0 = view();
    const sw = v0.activeSwarm;
    if (!sw || sw.status !== 'active') return hideWorkspacePeersUI();
    if (!v0.wsPeersOpen || (!force && v0.wsPeersAt && (Date.now() - v0.wsPeersAt) < 500)) {
      return !isStoreSubscribed() ? renderWorkspacePeersChip() : undefined;
    }
    if (wsPeersInFlight) {
      if (force) wsPeersPending = true;
      return;
    }
    wsPeersInFlight = true;
    const reqId = ++wsPeersReqSeq;
    try {
      const resp = await N.api.listWorkspaces(normalizeWsKey((sw.workspace_uris || [])[0] || v0.workspaceUris?.[0] || ''));
      if (reqId !== wsPeersReqSeq) return;
      const list = Array.isArray(resp?.workspaces) ? resp.workspaces : [];
      const curSw = view().activeSwarm || sw;
      const activeReport = resolveActiveWorkspaceReport(curSw, list);
      if (hasStore()) {
        dispatch(N.actions.workspacesLoaded(list, { peersAt: Date.now(), activeReport }));
      } else {
        C.S.wsWorkspaces = list;
        C.S.wsPeersAt = Date.now();
        C.S.wsActiveReport = activeReport;
        renderWorkspacePeersChip();
      }
      const vc = view();
      if (vc.wsPeersOpen) {
        if (!isStoreSubscribed()) renderWorkspacePeersDrawer(force);
        const rep = vc.wsActiveReport || activeReport;
        // An explicit open/refresh that shows remote Comlink sessions affects
        // existing remote work: load mesh peer details (throttled upstream).
        if (force && partitionWorkspacePeers(curSw, rep).remotes.length > 0) void loadMeshPeerDetails(false);
        if (rep?.ws_key) {
          await refreshWorkspaceEvents(rep.ws_key, rep.bus_seq || 0, force);
        }
      }
    } catch (_) {
      if (!isStoreSubscribed()) renderWorkspacePeersChip();
    } finally {
      wsPeersInFlight = false;
      if (wsPeersPending) {
        wsPeersPending = false;
        refreshWorkspacePeers(true);
      }
    }
  }


  Object.assign(C, {
    resolveActiveWorkspaceReport, partitionWorkspacePeers, clearWorkspacePeersDrawerBody, openWorkspacePeersDrawer, toggleWorkspacePeersDrawer, closeWorkspacePeersDrawer, hideWorkspacePeersUI, renderWorkspacePeersChip, renderWorkspacePeersDrawer, refreshWorkspacePeers,
    renderMeshPeersSection, loadMeshPeerDetails,
  });
  if (N.swarm) {
    Object.assign(N.swarm, {
      refreshPeers: refreshWorkspacePeers,
      openWorkspacePeersDrawer,
      toggleWorkspacePeersDrawer,
      closeWorkspacePeersDrawer,
    });
  }
  N._peersLoaded = true;
})(window);
